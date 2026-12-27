//! The outbox of a request to a run in another slot file.
//!
//! In slot mode, a Postgres caller defers a request to a run on another
//! shard to its outbox. A sweep delivers it, and `target_unknown` waits a
//! grace window. Each test here drives two slot files of one fleet. A
//! test plays the plugin relay with the runtime calls that the relay uses.
//! Each history replays on the core `WorkflowReplayer`.

// The `#[workflow]` macro references its input param through expansion.
#![allow(clippy::used_underscore_binding)]

use std::path::PathBuf;
use std::sync::Arc;
use std::sync::atomic::{AtomicI64, Ordering};
use std::time::Duration;

use autumn_harvest::prelude::*;
use autumn_harvest::shard::ShardRouter;
use autumn_harvest::testing::{ReplayStatus, WorkflowReplayer};
use autumn_harvest::types::{ExternalTarget, ShardId};
use autumn_harvest::{WorkflowHandlerFn, WorkflowInfo};
use autumn_harvest_sqlite::{
    AwaitAnswer, CancelAnswer, ExecutionOutcome, ExternalRequest, ExternalRequestKind,
    FleetOccupancy, InboxOp, InboxOutcome, RunState, SignalAnswer, SlotFileOccupancy,
    SqliteRuntime,
};
use jiff::{SignedDuration, Timestamp};
use serde_json::{Value, json};

const OWN: ShardId = ShardId::new(0);
const OTHER: ShardId = ShardId::new(8192);

#[workflow]
async fn waits_for_go(ctx: &WorkflowContext, _n: i64) -> Result<Value, String> {
    ctx.wait_for_signal("go").await.map_err(|e| e.to_string())
}

#[workflow]
async fn signal_reports(ctx: &WorkflowContext, target: ExecutionId) -> Result<String, String> {
    match ctx
        .signal_external_workflow(target, "go", json!({ "from": "signaller" }))
        .await
    {
        Ok(()) => Ok("delivered".to_string()),
        Err(HarvestError::ExternalSignalFailed { reason_code, .. }) => Ok(reason_code),
        Err(other) => Err(other.to_string()),
    }
}

#[workflow]
async fn cancel_reports(ctx: &WorkflowContext, target: ExecutionId) -> Result<String, String> {
    match ctx.request_cancel_external_workflow(target).await {
        Ok(()) => Ok("delivered".to_string()),
        Err(HarvestError::ExternalCancelFailed { reason_code, .. }) => Ok(reason_code),
        Err(other) => Err(other.to_string()),
    }
}

#[workflow]
async fn await_reports(ctx: &WorkflowContext, target: ExecutionId) -> Result<Value, String> {
    match ctx.await_external_workflow_value(target).await {
        Ok(v) => Ok(json!({ "ok": v })),
        Err(HarvestError::WorkflowFailed { error_type, .. }) => Ok(json!({ "failed": error_type })),
        Err(HarvestError::ExternalAwaitFailed { reason_code, .. }) => {
            Ok(json!({ "await_failed": reason_code }))
        }
        Err(other) => Err(other.to_string()),
    }
}

fn fixtures() -> Vec<WorkflowInfo> {
    vec![
        waits_for_go_info(),
        signal_reports_info(),
        cancel_reports_info(),
        await_reports_info(),
    ]
}

fn handler_of(name: &str) -> WorkflowHandlerFn {
    fixtures()
        .into_iter()
        .find(|info| info.name == name)
        .map_or_else(|| panic!("no fixture named {name}"), |info| info.handler)
}

fn router() -> ShardRouter {
    let slots = vec![OWN, OTHER];
    ShardRouter::new(slots.clone(), slots, OWN)
}

/// The two slot files of a fleet, each with its runtime.
struct Fleet {
    own: SqliteRuntime,
    other: SqliteRuntime,
    /// The clock offset of `own`, in seconds.
    skew: Arc<AtomicI64>,
    /// The directory of both files.
    dir: tempfile::TempDir,
}

/// A runtime on the file of `slot`, in slot mode beside the other file.
fn slot_runtime(path: &PathBuf, slot: ShardId, files: Vec<(ShardId, PathBuf)>) -> SqliteRuntime {
    let mut rt = SqliteRuntime::open(path).unwrap();
    for info in fixtures() {
        rt.register_workflow(&info);
    }
    rt.claim_shard(slot, &format!("slot-{:05}", slot.as_i32()))
        .unwrap();
    rt.set_shard_router(Some(router()));
    let probe = SlotFileOccupancy::new(router(), files, |_| true);
    rt.set_fleet_occupancy(Some(Arc::new(probe) as Arc<dyn FleetOccupancy>));
    rt
}

fn fleet() -> Fleet {
    let dir = tempfile::tempdir().unwrap();
    let own_path = dir.path().join("own.db");
    let other_path = dir.path().join("other.db");
    let files = vec![(OWN, own_path.clone()), (OTHER, other_path.clone())];
    let mut own = slot_runtime(&own_path, OWN, files.clone());
    let other = slot_runtime(&other_path, OTHER, files);
    let skew = Arc::new(AtomicI64::new(0));
    let clock = Arc::clone(&skew);
    own.set_clock(move || {
        Timestamp::now() + SignedDuration::from_secs(clock.load(Ordering::SeqCst))
    });
    Fleet {
        own,
        other,
        skew,
        dir,
    }
}

fn kinds(rt: &SqliteRuntime, exec: ExecutionId) -> Vec<&'static str> {
    rt.load_history(exec)
        .unwrap()
        .iter()
        .map(WorkflowEvent::type_name)
        .collect()
}

fn completed(rt: &SqliteRuntime, exec: ExecutionId) -> Value {
    match rt.outcome(exec).unwrap() {
        ExecutionOutcome::Completed(v) => v,
        other => panic!("expected a completed run, got {other:?}"),
    }
}

/// The count of rows in the outbox of the file of `rt`.
fn outbox_rows(rt: &SqliteRuntime) -> usize {
    rt.external_requests(100).unwrap().len()
}

/// The one pending request of `caller`.
fn request_of(rt: &SqliteRuntime, caller: ExecutionId) -> ExternalRequest {
    let requests: Vec<ExternalRequest> = rt
        .external_requests(100)
        .unwrap()
        .into_iter()
        .filter(|request| request.caller == caller)
        .collect();
    assert_eq!(requests.len(), 1, "one pending request: {requests:?}");
    requests.into_iter().next().unwrap()
}

/// Replay `history`, the stored history of `exec`, on the core.
async fn assert_replays(history: Vec<WorkflowEvent>, exec: ExecutionId, workflow: &str) {
    let replayer = WorkflowReplayer::new().register_fn(workflow, handler_of(workflow));
    let snapshot = serde_json::from_value(json!({
        "workflow_name": workflow,
        "execution_id": exec,
        "events": history,
        "workflow_id": exec.to_string(),
    }))
    .unwrap();
    let report = replayer.replay_from_snapshot(snapshot).await;
    assert!(
        matches!(report.status, ReplayStatus::ReplaySucceeded),
        "`{workflow}` history must replay on the core:\n{report}"
    );
}

/// Play the relay for each pending request of `fleet.own`, so each
/// history ends and replays. `awaiting` is the caller of the await.
fn play_the_relay(fleet: &mut Fleet, target: ExecutionId, awaiting: ExecutionId) {
    for request in fleet.own.external_requests(100).unwrap() {
        let outcome = match &request.kind {
            ExternalRequestKind::Signal {
                signal_id,
                signal_name,
                payload,
                ..
            } => {
                let key = request.signal_dedup_key().unwrap();
                let answer = fleet
                    .other
                    .deliver_external_signal(target, false, signal_name, payload, &key)
                    .unwrap();
                assert_eq!(answer, SignalAnswer::Delivered);
                WorkflowEvent::ExternalSignalDelivered {
                    signal_id: *signal_id,
                }
            }
            ExternalRequestKind::Cancel { cancel_id, .. } => {
                fleet.other.cancel_external_target(target).unwrap();
                WorkflowEvent::ExternalCancelDelivered {
                    cancel_id: *cancel_id,
                }
            }
            _ => continue,
        };
        assert!(
            fleet
                .own
                .resolve_external_request(&request, &outcome)
                .unwrap()
        );
    }
    let request = request_of(&fleet.own, awaiting);
    let ExternalRequestKind::Await { await_id, .. } = request.kind else {
        panic!("an await request: {request:?}");
    };
    let AwaitAnswer::Outcome(outcome) =
        fleet.other.external_await_answer(await_id, target).unwrap()
    else {
        panic!("the cancelled target answers the await");
    };
    assert!(
        fleet
            .own
            .resolve_external_request(&request, &outcome)
            .unwrap()
    );
}

/// A signal, a cancel and an await to a run in another file each record
/// their request only. Each leaves one pending row, and the caller waits
/// for the relay. Twin of the Postgres multi-shard rule of
/// `inline_delivery_allowed`.
#[tokio::test]
async fn a_signal_to_another_slot_appends_requested_and_one_pending_row_only() {
    let mut fleet = fleet();
    let target = fleet
        .other
        .start_workflow("waits_for_go", json!(0))
        .unwrap();
    fleet.other.run_until_blocked(target).await.unwrap();
    assert_eq!(target.shard(), OTHER);

    let cases = [
        ("signal_reports", "ExternalSignalRequested"),
        ("cancel_reports", "ExternalCancelRequested"),
        ("await_reports", "ExternalAwaitRequested"),
    ];
    let mut callers = Vec::new();
    for (workflow, request) in cases {
        let caller = fleet.own.start_workflow(workflow, json!(target)).unwrap();
        let state = fleet.own.run_until_blocked(caller).await.unwrap();
        assert!(
            matches!(state, RunState::WaitingDelivery),
            "{workflow}: {state:?}"
        );
        assert_eq!(kinds(&fleet.own, caller), ["WorkflowStarted", request]);
        let pending = request_of(&fleet.own, caller);
        assert_eq!(pending.seq, 1, "the delivery id names the request event");
        assert_eq!(
            pending.delivery_id(),
            format!("relay:{caller}:1"),
            "the source history fixes the delivery id"
        );
        let named = match &pending.kind {
            ExternalRequestKind::Signal { target, .. }
            | ExternalRequestKind::Cancel { target, .. } => target.clone(),
            ExternalRequestKind::Await { target, .. } => ExternalTarget::ExecutionId(*target),
            other => panic!("unexpected request {other:?}"),
        };
        assert_eq!(named, ExternalTarget::ExecutionId(target));
        // A second pass appends nothing and keeps one row.
        fleet.own.run_until_idle().await.unwrap();
        assert_eq!(kinds(&fleet.own, caller), ["WorkflowStarted", request]);
        callers.push((caller, workflow));
    }
    assert_eq!(outbox_rows(&fleet.own), 3);
    assert_eq!(
        fleet.other.load_history(target).unwrap().len(),
        1,
        "nothing reached the target"
    );

    play_the_relay(&mut fleet, target, callers[2].0);
    fleet.own.run_until_idle().await.unwrap();
    assert_eq!(outbox_rows(&fleet.own), 0);
    assert_eq!(completed(&fleet.own, callers[0].0), json!("delivered"));
    assert_eq!(completed(&fleet.own, callers[1].0), json!("delivered"));
    assert_eq!(
        completed(&fleet.own, callers[2].0),
        json!({ "failed": "target_cancelled" })
    );
    for (caller, workflow) in callers {
        assert_replays(fleet.own.load_history(caller).unwrap(), caller, workflow).await;
    }
}

/// The relay delivers in the target file. The caller file then records the
/// outcome in one transaction, which deletes the row. A second resolve of
/// the same request appends nothing. Twin of the Postgres signal outbox
/// sweep, which locks the caller, appends and wakes it.
#[tokio::test]
async fn an_outcome_resolves_the_row_in_one_source_transaction() {
    let mut fleet = fleet();
    let target = fleet
        .other
        .start_workflow("waits_for_go", json!(0))
        .unwrap();
    fleet.other.run_until_blocked(target).await.unwrap();
    let caller = fleet
        .own
        .start_workflow("signal_reports", json!(target))
        .unwrap();
    fleet.own.run_until_blocked(caller).await.unwrap();
    let request = request_of(&fleet.own, caller);
    let ExternalRequestKind::Signal {
        signal_id,
        signal_name,
        payload,
        ..
    } = request.kind.clone()
    else {
        panic!("a signal request: {request:?}");
    };

    let key = request.signal_dedup_key().unwrap();
    let answer = fleet
        .other
        .deliver_external_signal(target, false, &signal_name, &payload, &key)
        .unwrap();
    assert_eq!(answer, SignalAnswer::Delivered);
    // A retry of the same delivery stages nothing more.
    let retry = fleet
        .other
        .deliver_external_signal(target, false, &signal_name, &payload, &key)
        .unwrap();
    assert_eq!(retry, SignalAnswer::Delivered);

    let delivered = WorkflowEvent::ExternalSignalDelivered { signal_id };
    let other_id = WorkflowEvent::ExternalSignalDelivered {
        signal_id: autumn_harvest::types::ExternalSignalId::new(),
    };
    assert!(
        !fleet
            .own
            .resolve_external_request(&request, &other_id)
            .unwrap(),
        "an outcome of another request appends nothing"
    );
    assert!(
        fleet
            .own
            .resolve_external_request(&request, &delivered)
            .unwrap()
    );
    assert_eq!(outbox_rows(&fleet.own), 0, "the append deletes the row");
    assert!(
        !fleet
            .own
            .resolve_external_request(&request, &delivered)
            .unwrap(),
        "a resolved request appends nothing"
    );
    assert_eq!(
        kinds(&fleet.own, caller),
        [
            "WorkflowStarted",
            "ExternalSignalRequested",
            "ExternalSignalDelivered"
        ]
    );

    fleet.own.run_until_idle().await.unwrap();
    fleet.other.run_until_idle().await.unwrap();
    assert_eq!(completed(&fleet.own, caller), json!("delivered"));
    assert_eq!(
        completed(&fleet.other, target),
        json!({ "from": "signaller" }),
        "the target got the signal once"
    );
    assert_replays(
        fleet.own.load_history(caller).unwrap(),
        caller,
        "signal_reports",
    )
    .await;
    assert_replays(
        fleet.other.load_history(target).unwrap(),
        target,
        "waits_for_go",
    )
    .await;
}

/// With more than one file, no target in hand is not yet `target_unknown`.
/// The request waits for the grace window, as the Postgres outbox does,
/// because another file can still create the run. A target id of the own
/// slot that the file does not hold waits too.
#[tokio::test]
async fn target_unknown_waits_for_the_grace_window_with_more_than_one_slot() {
    let mut fleet = fleet();
    let grace = Duration::from_secs(5);
    let far = ExecutionId::new_for_shard(OTHER);
    let near = ExecutionId::new_for_shard(OWN);
    let mut callers = Vec::new();
    for target in [far, near] {
        let caller = fleet
            .own
            .start_workflow("signal_reports", json!(target))
            .unwrap();
        let state = fleet.own.run_until_blocked(caller).await.unwrap();
        assert!(matches!(state, RunState::WaitingDelivery), "{state:?}");
        callers.push(caller);
    }

    for caller in &callers {
        let request = request_of(&fleet.own, *caller);
        assert!(
            !fleet.own.fail_unknown_target(&request, grace).unwrap(),
            "inside the grace window the request stays pending"
        );
    }
    assert_eq!(outbox_rows(&fleet.own), 2);

    fleet.skew.store(6, Ordering::SeqCst);
    for caller in &callers {
        let request = request_of(&fleet.own, *caller);
        assert!(fleet.own.fail_unknown_target(&request, grace).unwrap());
    }
    fleet.own.run_until_idle().await.unwrap();
    for caller in callers {
        assert_eq!(completed(&fleet.own, caller), json!("target_unknown"));
        assert_replays(
            fleet.own.load_history(caller).unwrap(),
            caller,
            "signal_reports",
        )
        .await;
    }
    assert_eq!(outbox_rows(&fleet.own), 0);
}

/// The callers of `page`, in its order.
fn callers_of(page: &[ExternalRequest]) -> Vec<ExecutionId> {
    page.iter().map(|request| request.caller).collect()
}

/// Each page of the relay resumes after the page before it. A short page
/// wraps to the oldest rows. So awaits of a run that never ends cannot
/// hide a newer signal. Twin of the Postgres outbox sweep, which skips
/// each row that it has seen in the sweep.
#[tokio::test]
async fn each_relay_page_resumes_after_the_last_and_wraps_to_the_oldest() {
    const PAGE: usize = 4;
    let mut fleet = fleet();
    let target = fleet
        .other
        .start_workflow("waits_for_go", json!(0))
        .unwrap();
    fleet.other.run_until_blocked(target).await.unwrap();
    for _ in 0..=PAGE {
        let caller = fleet
            .own
            .start_workflow("await_reports", json!(target))
            .unwrap();
        fleet.own.run_until_blocked(caller).await.unwrap();
    }
    let signaller = fleet
        .own
        .start_workflow("signal_reports", json!(target))
        .unwrap();
    fleet.own.run_until_blocked(signaller).await.unwrap();
    let all = callers_of(&fleet.own.external_requests(100).unwrap());
    assert_eq!(all.len(), PAGE + 2);
    assert_eq!(all.last(), Some(&signaller), "the signal is the newest row");
    assert_eq!(
        callers_of(&fleet.own.external_requests(PAGE).unwrap()),
        all[..PAGE],
        "the plain read stays oldest first"
    );

    let first = callers_of(&fleet.own.next_external_requests(PAGE).unwrap());
    assert_eq!(first, all[..PAGE], "the first page holds the oldest rows");
    let second = callers_of(&fleet.own.next_external_requests(PAGE).unwrap());
    let wrapped: Vec<ExecutionId> = all[PAGE..]
        .iter()
        .chain(&all[..PAGE - 2])
        .copied()
        .collect();
    assert_eq!(
        second, wrapped,
        "the second page reaches the signal, then wraps"
    );
    let third = callers_of(&fleet.own.next_external_requests(PAGE).unwrap());
    assert_eq!(
        third,
        all[PAGE - 2..],
        "the third page resumes after the wrap"
    );
}

/// The ownership epoch of a fenced open in a test. It admits each commit.
struct EpochFence(u64);

impl autumn_harvest_sqlite::fence::WriteFence for EpochFence {
    fn admits(&self) -> bool {
        true
    }

    fn epoch(&self) -> Option<u64> {
        Some(self.0)
    }
}

/// A runtime on the file of `OTHER`, opened under `epoch`.
fn other_under(path: &PathBuf, epoch: u64) -> SqliteRuntime {
    let mut rt = SqliteRuntime::open_fenced(path, Arc::new(EpochFence(epoch))).unwrap();
    for info in fixtures() {
        rt.register_workflow(&info);
    }
    rt.claim_shard(OTHER, &format!("slot-{:05}", OTHER.as_i32()))
        .unwrap();
    rt.set_shard_router(Some(router()));
    rt
}

/// A signal op of the inbox to `target`.
fn inbox_signal(target: ExecutionId) -> InboxOp {
    InboxOp::Signal {
        target,
        by_id: false,
        signal_name: "go".to_owned(),
        payload: json!({ "from": "inbox" }),
        key: "relay:caller:1".to_owned(),
    }
}

/// An inbox row that the owner applies twice changes the target once. The
/// apply records its outcome in its own transaction. The second apply reads
/// that outcome and changes nothing, even after the target ended. A bare op
/// with no record answers from the state of now, so a cancel of an ended run
/// is `AlreadyTerminal` there.
#[tokio::test]
async fn an_inbox_row_applied_twice_changes_the_target_once() {
    let mut fleet = fleet();
    let target = fleet
        .other
        .start_workflow("waits_for_go", json!(0))
        .unwrap();
    fleet.other.run_until_blocked(target).await.unwrap();
    let mut signal = inbox_signal(target);

    let first = fleet.other.apply_inbox("signal-row", &signal).unwrap();
    assert!(
        matches!(first, InboxOutcome::Signal(SignalAnswer::Delivered)),
        "{first:?}"
    );
    fleet.other.run_until_idle().await.unwrap();
    assert_eq!(completed(&fleet.other, target), json!({ "from": "inbox" }));
    let again = fleet.other.apply_inbox("signal-row", &signal).unwrap();
    assert!(
        matches!(again, InboxOutcome::Signal(SignalAnswer::Delivered)),
        "the second apply returns the stored outcome: {again:?}"
    );
    let InboxOp::Signal { key, .. } = &mut signal else {
        unreachable!("a signal op");
    };
    "relay:caller:2".clone_into(key);
    let bare = fleet.other.run_inbox_op(&signal).unwrap();
    assert!(
        matches!(bare, InboxOutcome::Signal(SignalAnswer::Failed(_))),
        "a bare op of a new request reads the ended run: {bare:?}"
    );
    let received = kinds(&fleet.other, target)
        .iter()
        .filter(|kind| **kind == "SignalReceived")
        .count();
    assert_eq!(received, 1, "the target got the signal once");

    let doomed = fleet
        .other
        .start_workflow("waits_for_go", json!(1))
        .unwrap();
    fleet.other.run_until_blocked(doomed).await.unwrap();
    let cancel = InboxOp::Cancel { target: doomed };
    let first = fleet.other.apply_inbox("cancel-row", &cancel).unwrap();
    assert!(matches!(
        first,
        InboxOutcome::Cancel(CancelAnswer::Cancelled)
    ));
    let again = fleet.other.apply_inbox("cancel-row", &cancel).unwrap();
    assert!(
        matches!(again, InboxOutcome::Cancel(CancelAnswer::Cancelled)),
        "the second apply returns the stored outcome: {again:?}"
    );
    let bare = fleet.other.run_inbox_op(&cancel).unwrap();
    assert!(matches!(
        bare,
        InboxOutcome::Cancel(CancelAnswer::AlreadyTerminal)
    ));
    let cancelled = kinds(&fleet.other, doomed)
        .iter()
        .filter(|kind| **kind == "WorkflowCancelled")
        .count();
    assert_eq!(cancelled, 1, "the cancel ended the run once");

    assert_replays(
        fleet.other.load_history(target).unwrap(),
        target,
        "waits_for_go",
    )
    .await;
    assert_replays(
        fleet.other.load_history(doomed).unwrap(),
        doomed,
        "waits_for_go",
    )
    .await;
}

/// A file that a takeover restores from an older copy lacks an apply. The
/// first open under a new epoch re-applies each row that its applied set
/// lacks, once. A later open under the same epoch re-applies nothing.
#[tokio::test]
async fn a_restored_file_takes_each_lost_apply_once_under_a_new_epoch() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("other.db");
    let copy = dir.path().join("copy.db");
    let mut old = other_under(&path, 1);
    let target = old.start_workflow("waits_for_go", json!(0)).unwrap();
    old.run_until_blocked(target).await.unwrap();
    assert_eq!(
        old.inbox_reapply_epoch().unwrap(),
        Some(1),
        "a first open owes a re-apply"
    );
    assert_eq!(old.reapply_inbox(1, &[]).unwrap(), 0);
    assert_eq!(old.inbox_reapply_epoch().unwrap(), None);
    {
        let snapshot = rusqlite::Connection::open(&path).unwrap();
        snapshot
            .execute("VACUUM INTO ?1", [copy.display().to_string()])
            .unwrap();
    }
    let signal = inbox_signal(target);
    let rows = vec![("signal-row".to_owned(), signal.clone())];
    assert!(matches!(
        old.apply_inbox("signal-row", &signal).unwrap(),
        InboxOutcome::Signal(SignalAnswer::Delivered)
    ));
    drop(old);

    // The takeover restores the older copy, which lacks the apply.
    std::fs::remove_file(&path).unwrap();
    std::fs::rename(&copy, &path).unwrap();
    let mut restored = other_under(&path, 2);
    assert_eq!(restored.inbox_reapply_epoch().unwrap(), Some(2));
    assert_eq!(
        restored.reapply_inbox(2, &rows).unwrap(),
        1,
        "the lost apply"
    );
    assert_eq!(restored.inbox_reapply_epoch().unwrap(), None);
    assert_eq!(
        restored.reapply_inbox(2, &rows).unwrap(),
        0,
        "the epoch is done"
    );
    restored.run_until_idle().await.unwrap();
    assert_eq!(completed(&restored, target), json!({ "from": "inbox" }));
    drop(restored);

    let again = other_under(&path, 2);
    assert_eq!(again.inbox_reapply_epoch().unwrap(), None);
    drop(again);
    let mut later = other_under(&path, 3);
    assert_eq!(later.inbox_reapply_epoch().unwrap(), Some(3));
    assert_eq!(
        later.reapply_inbox(3, &rows).unwrap(),
        0,
        "the applied set holds the row"
    );
    let received = kinds(&later, target)
        .iter()
        .filter(|kind| **kind == "SignalReceived")
        .count();
    assert_eq!(received, 1, "the target got the signal once");
    later.run_until_idle().await.unwrap();
    assert_replays(later.load_history(target).unwrap(), target, "waits_for_go").await;
}

/// The output of `outcome`, an `ExternalAwaitResolved` outcome of an await.
fn awaited_output(outcome: &InboxOutcome) -> (autumn_harvest::types::ExternalAwaitId, Value) {
    match outcome {
        InboxOutcome::Await(AwaitAnswer::Outcome(WorkflowEvent::ExternalAwaitResolved {
            await_id,
            output,
        })) => (*await_id, output.clone()),
        other => panic!("expected a resolved await, got {other:?}"),
    }
}

/// An erasure of a run tombstones the output that the applied set of its
/// file holds for an await of that run. The row stays, so a second apply
/// of the inbox row still reads a final outcome and changes nothing.
#[tokio::test]
async fn an_erasure_tombstones_the_applied_outcome_of_an_await_of_the_run() {
    let mut fleet = fleet();
    let target = fleet
        .other
        .start_workflow("waits_for_go", json!(0))
        .unwrap();
    fleet.other.run_until_blocked(target).await.unwrap();
    fleet
        .other
        .apply_inbox("signal-row", &inbox_signal(target))
        .unwrap();
    fleet.other.run_until_idle().await.unwrap();
    assert_eq!(completed(&fleet.other, target), json!({ "from": "inbox" }));
    let op = InboxOp::Await {
        await_id: autumn_harvest::types::ExternalAwaitId::new(),
        target,
    };
    let (await_id, output) = awaited_output(&fleet.other.apply_inbox("await-row", &op).unwrap());
    assert_eq!(output, json!({ "from": "inbox" }));

    fleet.other.erase_workflow_payloads(target, "gdpr").unwrap();

    let stored = fleet
        .other
        .inbox_applied("await-row")
        .unwrap()
        .expect("the erasure keeps the applied row");
    assert_eq!(
        awaited_output(&stored),
        (await_id, json!({ "_harvest_erased": true })),
        "the applied outcome holds no output of the erased run"
    );
    let again = fleet.other.apply_inbox("await-row", &op).unwrap();
    assert!(again.is_final(), "a second apply reads a final outcome");
    assert_eq!(
        awaited_output(&again),
        (await_id, json!({ "_harvest_erased": true })),
        "a second apply returns the stored outcome"
    );
    let file = rusqlite::Connection::open(fleet.dir.path().join("other.db")).unwrap();
    let rows: i64 = file
        .query_row("SELECT count(*) FROM harvest_inbox_applied", [], |row| {
            row.get(0)
        })
        .unwrap();
    assert_eq!(rows, 2, "the signal row and the await row, once each");
}

/// A front update applies on the driver, and its record goes to the applied
/// set in a later command. An erasure of the run can run between the two.
/// The late record must then hold no update output of the erased run.
#[tokio::test]
async fn a_front_record_after_an_erasure_holds_no_update_output_of_the_run() {
    let mut fleet = fleet();
    let target = fleet
        .other
        .start_workflow("waits_for_go", json!(0))
        .unwrap();
    fleet.other.run_until_blocked(target).await.unwrap();
    fleet
        .other
        .apply_inbox("signal-row", &inbox_signal(target))
        .unwrap();
    fleet.other.run_until_idle().await.unwrap();
    let answer = |exec: ExecutionId| {
        InboxOutcome::Front(json!({
            "answer": "update",
            "exec": exec,
            "update": { "update_id": "u-1", "result": { "Ok": { "secret": "update" } } },
        }))
    };

    fleet.other.erase_workflow_payloads(target, "gdpr").unwrap();
    fleet
        .other
        .record_inbox_applied("front:late", &answer(target), Some(target))
        .unwrap();

    let stored = fleet
        .other
        .inbox_applied("front:late")
        .unwrap()
        .expect("the late record stays");
    let InboxOutcome::Front(value) = stored else {
        panic!("not a front answer: {stored:?}");
    };
    assert_eq!(
        value["update"]["result"]["Ok"],
        json!({ "_harvest_erased": true }),
        "the applied set holds the update output of the erased run"
    );
    assert_eq!(value["update"]["update_id"], "u-1");

    let kept = fleet
        .other
        .start_workflow("waits_for_go", json!(1))
        .unwrap();
    fleet
        .other
        .record_inbox_applied("front:kept", &answer(kept), Some(kept))
        .unwrap();
    let Some(InboxOutcome::Front(value)) = fleet.other.inbox_applied("front:kept").unwrap() else {
        panic!("no front answer of the kept run");
    };
    assert_eq!(
        value["update"]["result"]["Ok"],
        json!({ "secret": "update" }),
        "a run with no erasure keeps its answer"
    );
}
