//! The post-terminal undo of a tree on SQLite: the run
//! `agent_compensation` (issue #3048).
//!
//! Section 5.4 of `docs/design/DESIGN-2972-3-compensation.md` holds the
//! rules. A crate test runs these cases, because a C step needs the
//! `Confined` basis of the ledger tool of `registry_tests`. Its unit stays
//! open to the end of the run, so its token is open for a post-terminal
//! undo.

use std::sync::Arc;

use autumn_harvest::ExecutionId;
use autumn_harvest::event::WorkflowEvent;
use autumn_harvest::jiff::{SignedDuration, Timestamp};
use autumn_harvest::testing::{ReplayStatus, WorkflowReplayer};
use autumn_harvest_sqlite::{RunState, SqliteRuntime};
use serde_json::json;

use super::registry::READBACK_SECS;
use super::registry_tests::{
    COMPENSATE, Ledger, Rig, Script, answer, calls, harness, scheduled, task,
};
use super::{
    COMPENSATIONS_PER_RUN, CallRef, CompensateRequest, CompensationReport, CompensationStatus,
    OpenUndo, Settled, TreeUndoRequest, UNDO_REQUEST_TREE,
};
use crate::compensation::agent_compensation_info;
use crate::harness::AgentHarness;
use crate::sqlite;
use crate::types::{AgentReport, ToolCallRequest};

/// The ref of each call of `exec` that ran through `agent_tool_effect`, in
/// call order.
pub(super) fn refs(events: &[WorkflowEvent], exec: ExecutionId) -> Vec<CallRef> {
    events
        .iter()
        .filter_map(|event| match event {
            WorkflowEvent::ActivityScheduled { name, input, .. } if name == "agent_tool_effect" => {
                let request: ToolCallRequest =
                    serde_json::from_value(input.clone()).expect("a tool-call request");
                Some(CallRef::new(
                    exec.to_string(),
                    request.step,
                    request.call.id,
                ))
            }
            _ => None,
        })
        .collect()
}

/// Run `task` to its end. Returns the run, the refs of its calls and its
/// report.
async fn run_source(rt: &mut SqliteRuntime) -> (ExecutionId, Vec<CallRef>, AgentReport) {
    let exec = sqlite::start(rt, &task()).expect("it starts");
    let state = rt.run_until_blocked(exec).await.expect("it drives");
    let RunState::Completed(value) = state else {
        panic!("expected a completed run, got {state:?}");
    };
    let report: AgentReport = serde_json::from_value(value).expect("the report decodes");
    let events = rt.load_history(exec).expect("the history loads");
    (exec, refs(&events, exec), report)
}

/// Ask the compensation run of `root` to undo `calls`.
fn request(rt: &mut SqliteRuntime, root: ExecutionId, calls: &[&CallRef]) -> ExecutionId {
    let calls = calls.iter().map(|call| (*call).clone()).collect();
    sqlite::undo_tree(rt, root, &TreeUndoRequest::new(calls))
        .expect("the request is recorded")
        .exec_id
}

/// A time after the bound of every token of the ledger.
fn past_every_bound() -> Timestamp {
    Timestamp::now() + SignedDuration::from_hours(2)
}

/// Drive `run` past its close, and read its report.
pub(super) async fn close(rt: &mut SqliteRuntime, run: ExecutionId) -> CompensationReport {
    let state = rt
        .run_until_blocked_as_of(run, past_every_bound())
        .await
        .expect("it drives");
    let RunState::Completed(value) = state else {
        panic!("expected a closed run, got {state:?}");
    };
    serde_json::from_value(value).expect("the report decodes")
}

pub(super) fn status(report: &CompensationReport, call: &CallRef) -> CompensationStatus {
    report
        .statuses
        .iter()
        .find(|settled| settled.call == *call)
        .map_or_else(
            || panic!("no status of {call:?}: {:?}", report.statuses),
            |settled| settled.status.clone(),
        )
}

/// The run waits on the next request behind the timer of its close.
pub(super) fn assert_waits(state: &RunState) {
    assert!(
        matches!(state, RunState::WaitingSignal(name) if name == UNDO_REQUEST_TREE),
        "{state:?}"
    );
}

/// Replay `events` of the compensation run `run` strictly.
pub(super) async fn assert_replays(
    harness: AgentHarness,
    run: ExecutionId,
    events: Vec<WorkflowEvent>,
) {
    let report = WorkflowReplayer::new()
        .register(vec![agent_compensation_info()])
        .with_state(harness)
        .with_execution_id(run)
        .replay_from_events(events)
        .await;
    assert!(
        matches!(report.status, ReplayStatus::ReplaySucceeded),
        "{report}"
    );
}

/// The report of the source run names each open token. An undo of the
/// oldest call covers the suffix, newest first. The run waits to its close
/// with nothing open, closes, and replays strictly.
#[tokio::test(flavor = "multi_thread")]
async fn a_tree_undo_compensates_the_suffix_newest_first_and_replays() {
    let rig = Rig::new();
    let model = Script::new(vec![
        calls(&[("w1", "ledger", json!({}))]),
        calls(&[("w2", "ledger", json!({}))]),
        answer(),
    ]);
    let ledger = Arc::new(Ledger::default());
    let mut rt = rig.runtime(harness(&model, &ledger, &rig.db));
    let (root, refs, report) = run_source(&mut rt).await;
    let [w1, w2] = refs.try_into().expect("two calls");
    assert_eq!(
        report.open_undos,
        [OpenUndo::new(w1.step, "w1"), OpenUndo::new(w2.step, "w2")]
    );

    let run = request(&mut rt, root, &[&w1]);
    let state = rt.run_until_blocked(run).await.expect("it drives");
    assert_waits(&state);
    assert_eq!(ledger.log(), ["do:w1", "do:w2", "undo:w2", "undo:w1"]);

    let ended = close(&mut rt, run).await;
    assert_eq!(status(&ended, &w1), CompensationStatus::Restored);
    assert_eq!(status(&ended, &w2), CompensationStatus::Restored);
    assert_eq!(ended.compensations, 2);
    let events = rt.load_history(run).expect("the history loads");
    assert_eq!(scheduled(&events, COMPENSATE), 2);
    let replay = Script::new(Vec::new());
    assert_replays(harness(&replay, &ledger, &rig.db), run, events).await;
}

/// Two requests attach to one run. The admission reads both, and each
/// token compensates once, newest first.
#[tokio::test(flavor = "multi_thread")]
async fn concurrent_requests_compensate_each_token_once() {
    let rig = Rig::new();
    let model = Script::new(vec![
        calls(&[("w1", "ledger", json!({}))]),
        calls(&[("w2", "ledger", json!({}))]),
        answer(),
    ]);
    let ledger = Arc::new(Ledger::default());
    let mut rt = rig.runtime(harness(&model, &ledger, &rig.db));
    let (root, refs, _) = run_source(&mut rt).await;
    let [w1, w2] = refs.try_into().expect("two calls");

    let first = request(&mut rt, root, &[&w2]);
    let second = request(&mut rt, root, &[&w1]);
    assert_eq!(first, second, "the second request attaches");
    let state = rt.run_until_blocked(first).await.expect("it drives");
    assert_waits(&state);
    // A third request while the run waits attaches too. Each token is
    // settled, so it runs nothing.
    assert_eq!(request(&mut rt, root, &[&w1, &w2]), first);
    let _ = rt.run_until_blocked(first).await.expect("it drives");
    assert_eq!(ledger.log(), ["do:w1", "do:w2", "undo:w2", "undo:w1"]);
    let ended = close(&mut rt, first).await;
    assert_eq!(ended.compensations, 2);
}

/// A run that ends before its pass ends, such as a cancelled run, has no
/// report. A restart reads its compensate activities, so a token that it
/// settled never compensates twice (V20).
#[tokio::test(flavor = "multi_thread")]
async fn a_restart_compensates_no_token_twice() {
    let rig = Rig::new();
    let model = Script::new(vec![
        calls(&[("w1", "ledger", json!({}))]),
        calls(&[("w2", "ledger", json!({}))]),
        answer(),
    ]);
    let ledger = Arc::new(Ledger::default());
    let mut rt = rig.runtime(harness(&model, &ledger, &rig.db));
    let (root, refs, _) = run_source(&mut rt).await;
    let [w1, w2] = refs.try_into().expect("two calls");

    let first = request(&mut rt, root, &[&w2]);
    let _ = rt.run_until_blocked(first).await.expect("it drives");
    rt.cancel(first, "an operator stops the run")
        .expect("the cancel is recorded");
    let state = rt.run_until_blocked(first).await.expect("it drives");
    assert!(matches!(state, RunState::Cancelled(_)), "{state:?}");
    assert_eq!(ledger.log(), ["do:w1", "do:w2", "undo:w2"]);

    let second = request(&mut rt, root, &[&w1]);
    assert_ne!(first, second, "a request after the end starts a fresh run");
    let _ = rt.run_until_blocked(second).await.expect("it drives");
    assert_eq!(
        ledger.log(),
        ["do:w1", "do:w2", "undo:w2", "undo:w1"],
        "w2 never compensates twice"
    );
    let ended = close(&mut rt, second).await;
    assert_eq!(status(&ended, &w2), CompensationStatus::Restored);
    assert_eq!(status(&ended, &w1), CompensationStatus::Restored);
    assert_eq!(ended.compensations, 1);
}

/// The compensates of `events` with no recorded result of any kind.
fn unfinished(events: &[WorkflowEvent]) -> usize {
    let ended = |id| {
        events.iter().any(|event| {
            matches!(
                event,
                WorkflowEvent::ActivityCompleted { activity_id, .. }
                | WorkflowEvent::ActivityFailed { activity_id, .. }
                | WorkflowEvent::ActivityTimedOut { activity_id, .. } if *activity_id == id
            )
        })
    };
    events
        .iter()
        .filter(|event| {
            matches!(
                event,
                WorkflowEvent::ActivityScheduled { activity_id, name, .. }
                    if name == COMPENSATE && !ended(*activity_id)
            )
        })
        .count()
}

/// Drive the undo of `w2` until its inverse lands, and kill the worker
/// before the result is recorded. End that run with no result, then ask a
/// fresh run on a new worker for the same undo (issue #2975). Returns the
/// new runtime, the fresh run once it blocks or ends, and both refs.
async fn restart_after_a_lost_result(
    rig: &Rig,
    model: &Arc<Script>,
    ledger: &Arc<Ledger>,
) -> (SqliteRuntime, ExecutionId, CallRef, CallRef) {
    let mut rt = rig.runtime(harness(model, ledger, &rig.db));
    let (root, refs, _) = run_source(&mut rt).await;
    let [w1, w2] = refs.try_into().expect("two calls");
    let first = request(&mut rt, root, &[&w1]);
    tokio::select! {
        state = rt.run_until_blocked(first) => panic!("the inverse returned: {state:?}"),
        () = ledger.landed.notified() => {}
    }
    drop(rt);

    let mut rt = rig.runtime(harness(model, ledger, &rig.db));
    rt.terminate(first, "the run ends with no result")
        .expect("the run ends");
    let events = rt.load_history(first).expect("the history loads");
    assert_eq!(
        unfinished(&events),
        1,
        "the attempt has no result: {events:?}"
    );

    let second = request(&mut rt, root, &[&w1]);
    assert_ne!(first, second, "a request after the end starts a fresh run");
    let state = rt.run_until_blocked(second).await.expect("it drives");
    assert!(
        matches!(state, RunState::WaitingSignal(_) | RunState::Completed(_)),
        "{state:?}"
    );
    (rt, second, w1, w2)
}

/// Issue #2975 (V20). The worker dies after the inverse landed, and the run
/// ends with no recorded status. A restart gives the token `InDoubt` and
/// never runs its inverse again. The pass stops there, so the older token
/// stays open. The restart replays strictly.
#[tokio::test(flavor = "multi_thread")]
async fn a_restart_after_a_lost_result_gives_in_doubt() {
    let rig = Rig::new();
    let model = Script::new(vec![
        calls(&[("w1", "ledger", json!({}))]),
        calls(&[("w2", "ledger", json!({}))]),
        answer(),
    ]);
    let ledger = Arc::new(Ledger {
        stuck: vec!["w2"],
        ..Ledger::default()
    });
    let (rt, second, _, w2) = restart_after_a_lost_result(&rig, &model, &ledger).await;
    assert_eq!(
        ledger.log(),
        ["do:w1", "do:w2", "undo:w2"],
        "the inverse ran once"
    );
    // The restart admitted no token, so it ended at once.
    let events = rt.load_history(second).expect("the history loads");
    let ended: CompensationReport = events
        .iter()
        .find_map(|event| match event {
            WorkflowEvent::WorkflowCompleted { output } => Some(output.clone()),
            _ => None,
        })
        .map(|output| serde_json::from_value(output).expect("the report decodes"))
        .expect("the restart ended");
    assert_eq!(
        ended.statuses,
        [Settled::new(w2, CompensationStatus::InDoubt)]
    );
    assert_eq!(ended.compensations, 0);
    let replay = Script::new(Vec::new());
    assert_replays(harness(&replay, &ledger, &rig.db), second, events).await;
}

/// Issue #2975. An inverse that is idempotent under the undo key runs again
/// after a lost result, so the restart ends the pass.
#[tokio::test(flavor = "multi_thread")]
async fn a_restart_runs_an_idempotent_inverse_again() {
    let rig = Rig::new();
    let model = Script::new(vec![
        calls(&[("w1", "ledger", json!({}))]),
        calls(&[("w2", "ledger", json!({}))]),
        answer(),
    ]);
    let ledger = Arc::new(Ledger {
        stuck: vec!["w2"],
        idempotent: vec!["w2"],
        ..Ledger::default()
    });
    let (mut rt, second, w1, w2) = restart_after_a_lost_result(&rig, &model, &ledger).await;
    assert_eq!(
        ledger.log(),
        ["do:w1", "do:w2", "undo:w2", "undo:w2", "undo:w1"]
    );
    let ended = close(&mut rt, second).await;
    assert_eq!(status(&ended, &w2), CompensationStatus::Restored);
    assert_eq!(status(&ended, &w1), CompensationStatus::Restored);
}

/// An admitted token that no status settled gets `Expired` at the close
/// (issue #3033). The close runs no inverse.
#[tokio::test(flavor = "multi_thread")]
async fn the_close_expires_an_open_token() {
    let rig = Rig::new();
    let model = Script::new(vec![calls(&[("w1", "ledger", json!({}))]), answer()]);
    let ledger = Arc::new(Ledger {
        ends: vec![("w1", CompensationStatus::NeedsAuthorization)],
        ..Ledger::default()
    });
    let mut rt = rig.runtime(harness(&model, &ledger, &rig.db));
    let (root, refs, _) = run_source(&mut rt).await;
    let [w1] = refs.try_into().expect("one call");

    let run = request(&mut rt, root, &[&w1]);
    let state = rt.run_until_blocked(run).await.expect("it drives");
    assert_waits(&state);
    let ended = close(&mut rt, run).await;
    assert_eq!(status(&ended, &w1), CompensationStatus::Expired);
    assert_eq!(
        ledger.log(),
        ["do:w1", "undo:w1"],
        "the close runs no inverse"
    );
    let events = rt.load_history(run).expect("the history loads");
    let closes = scheduled(&events, "agent_compensation_close");
    assert_eq!(closes, 1);
    let replay = Script::new(Vec::new());
    assert_replays(harness(&replay, &ledger, &rig.db), run, events).await;

    // A request after the close starts a fresh run. The earlier `Expired`
    // settles the token, so it runs no inverse again.
    let again = request(&mut rt, root, &[&w1]);
    assert_ne!(again, run);
    let state = rt.run_until_blocked(again).await.expect("it drives");
    assert!(matches!(state, RunState::Completed(_)), "{state:?}");
    assert_eq!(ledger.log(), ["do:w1", "undo:w1"]);
}

/// A token whose bound passed gives `Expired` at the admission, and stops
/// the pass. The older token stays open.
#[tokio::test(flavor = "multi_thread")]
async fn an_expired_token_is_not_admitted() {
    let rig = Rig::new();
    let model = Script::new(vec![
        calls(&[("w1", "ledger", json!({}))]),
        calls(&[("w2", "ledger", json!({}))]),
        answer(),
    ]);
    let ledger = Arc::new(Ledger {
        expired: vec!["w2"],
        ..Ledger::default()
    });
    let mut rt = rig.runtime(harness(&model, &ledger, &rig.db));
    let (root, refs, _) = run_source(&mut rt).await;
    let [w1, w2] = refs.try_into().expect("two calls");

    let run = request(&mut rt, root, &[&w1]);
    let state = rt.run_until_blocked(run).await.expect("it drives");
    assert!(matches!(state, RunState::Completed(_)), "{state:?}");
    let RunState::Completed(value) = state else {
        unreachable!("the state is completed");
    };
    let ended: CompensationReport = serde_json::from_value(value).expect("it decodes");
    assert_eq!(
        ended.statuses,
        [Settled::new(w2, CompensationStatus::Expired)],
        "the pass stops at w2, and w1 has no status"
    );
    assert_eq!(ledger.log(), ["do:w1", "do:w2"], "no inverse ran");
}

/// After `COMPENSATIONS_PER_RUN` compensations the run continues as new.
/// The cut pass goes back to the queue, so the successor ends it, and no
/// token compensates twice.
#[tokio::test(flavor = "multi_thread")]
async fn the_run_continues_as_new_after_the_cap() {
    let rig = Rig::new();
    let count = usize::try_from(COMPENSATIONS_PER_RUN).expect("it fits") + 2;
    let ids: Vec<String> = (0..count).map(|at| format!("w{at}")).collect();
    // Each call writes its own row, so the loop guard sees no repeat.
    let turn: Vec<(&str, &str, serde_json::Value)> = ids
        .iter()
        .map(|id| (id.as_str(), "ledger", json!({ "row": id })))
        .collect();
    let model = Script::new(vec![calls(&turn), answer()]);
    let ledger = Arc::new(Ledger::default());
    let mut rt = rig.runtime(harness(&model, &ledger, &rig.db));
    let (root, refs, report) = run_source(&mut rt).await;
    assert_eq!(report.open_undos.len(), count);

    let first = request(&mut rt, root, &[&refs[0]]);
    let state = rt.run_until_blocked(first).await.expect("it drives");
    let RunState::ContinuedAsNew(next) = state else {
        panic!("expected a continue-as-new, got {state:?}");
    };
    let first_events = rt.load_history(first).expect("the history loads");
    assert_eq!(
        scheduled(&first_events, COMPENSATE),
        usize::try_from(COMPENSATIONS_PER_RUN).expect("it fits")
    );
    let state = rt.run_until_blocked(next).await.expect("it drives");
    assert_waits(&state);
    let ended = close(&mut rt, next).await;
    assert_eq!(ended.compensations, 2);
    let undos: Vec<String> = ledger
        .log()
        .into_iter()
        .filter(|line| line.starts_with("undo:"))
        .collect();
    let newest_first: Vec<String> = ids.iter().rev().map(|id| format!("undo:{id}")).collect();
    assert_eq!(undos, newest_first, "each token once, newest first");
    for call in &refs {
        assert_eq!(status(&ended, call), CompensationStatus::Restored);
    }
    let replay = Script::new(Vec::new());
    assert_replays(harness(&replay, &ledger, &rig.db), first, first_events).await;
}

/// Lesson a. A small result cap cuts the pass of an admission. The run
/// queues its named call again, and the next admission reads the rest of
/// the suffix. Each token compensates once, newest first.
#[tokio::test(flavor = "multi_thread")]
async fn a_pass_that_the_result_cap_cuts_goes_on_in_the_next_admission() {
    let rig = Rig::new();
    let ids: Vec<String> = (0..12).map(|at| format!("w{at}")).collect();
    let turn: Vec<(&str, &str, serde_json::Value)> = ids
        .iter()
        .map(|id| (id.as_str(), "ledger", json!({ "row": id })))
        .collect();
    let model = Script::new(vec![calls(&turn), answer()]);
    let ledger = Arc::new(Ledger::default());
    let (root, refs) = {
        let mut rt = rig.runtime(harness(&model, &ledger, &rig.db));
        let (root, refs, _) = run_source(&mut rt).await;
        (root, refs)
    };
    // The source run kept its full results. Only the compensation run
    // works under the small cap.
    let small = || harness(&model, &ledger, &rig.db).max_result_bytes(1000);
    let mut rt = rig.runtime(small());

    let run = request(&mut rt, root, &[&refs[0]]);
    let state = rt.run_until_blocked(run).await.expect("it drives");
    assert_waits(&state);
    let events = rt.load_history(run).expect("the history loads");
    let admissions = scheduled(&events, "agent_compensation_admit");
    assert!(admissions > 1, "the cap cut the pass: {admissions}");
    let undos: Vec<String> = ledger
        .log()
        .into_iter()
        .filter(|line| line.starts_with("undo:"))
        .collect();
    let newest_first: Vec<String> = ids.iter().rev().map(|id| format!("undo:{id}")).collect();
    assert_eq!(undos, newest_first, "each token once, newest first");
    let ended = close(&mut rt, run).await;
    for call in &refs {
        assert_eq!(status(&ended, call), CompensationStatus::Restored);
    }
    let events = rt.load_history(run).expect("the history loads");
    assert_replays(small(), run, events).await;
}

/// The `readback_follows` flag of each compensate that `events` schedule,
/// in order.
fn readback_flags(events: &[WorkflowEvent]) -> Vec<bool> {
    let mut flags = Vec::new();
    for event in events {
        if let WorkflowEvent::ActivityScheduled { name, input, .. } = event
            && name == COMPENSATE
        {
            let request: CompensateRequest =
                serde_json::from_value(input.clone()).expect("a compensate request");
            flags.push(request.readback_follows);
        }
    }
    flags
}

/// Issue #3042 on the post-terminal path (review fix of issue #3052). An
/// unfenced `NotLanded` keeps the remote copies, as a live undo does. The
/// run waits one readback timer and compensates the late landing before
/// it closes. The fold keeps `NotLanded`, so no pass runs the token again
/// (V20). The history replays strictly.
#[tokio::test(flavor = "multi_thread")]
async fn an_unfenced_not_landed_reads_back_before_the_close() {
    let rig = Rig::new();
    let model = Script::new(vec![calls(&[("w1", "ledger", json!({}))]), answer()]);
    let ledger = Arc::new(Ledger {
        late: vec!["w1"],
        ..Ledger::default()
    });
    let mut rt = rig.runtime(harness(&model, &ledger, &rig.db));
    let (root, refs, _) = run_source(&mut rt).await;
    let [w1] = refs.try_into().expect("one call");

    let run = request(&mut rt, root, &[&w1]);
    let state = rt.run_until_blocked(run).await.expect("it drives");
    assert!(matches!(state, RunState::WaitingTimer), "{state:?}");
    assert_eq!(ledger.log(), ["do:w1", "undo:w1"], "the readback waits");
    // The first drive fires the readback timer, inside the bound of the
    // token. The run then waits to its close, and the second drive closes
    // it.
    let readback = Timestamp::now() + SignedDuration::from_secs(READBACK_SECS.cast_signed() + 60);
    let state = rt
        .run_until_blocked_as_of(run, readback)
        .await
        .expect("it drives");
    assert_waits(&state);
    let ended = close(&mut rt, run).await;
    assert_eq!(
        ledger.log(),
        ["do:w1", "undo:w1", "undo:w1"],
        "one compensate and one readback"
    );
    let events = rt.load_history(run).expect("the history loads");
    assert_eq!(
        readback_flags(&events),
        [true, false],
        "the first compensate keeps the copies, the readback deletes them"
    );
    assert_eq!(status(&ended, &w1), CompensationStatus::NotLanded);
    assert_eq!(
        ended.readbacks,
        [Settled::new(w1, CompensationStatus::Restored)],
        "the readback restores the late landing"
    );
    assert_eq!(ended.compensations, 2);
    let replay = Script::new(Vec::new());
    assert_replays(harness(&replay, &ledger, &rig.db), run, events).await;
}

/// Issue #3042 on the post-terminal path. A fenced token that gives
/// `NotLanded` needs no readback. The run starts no readback timer, and
/// the report holds no readback.
#[tokio::test(flavor = "multi_thread")]
async fn a_fenced_not_landed_reads_nothing_back() {
    let rig = Rig::new();
    let model = Script::new(vec![calls(&[("w1", "ledger", json!({}))]), answer()]);
    let ledger = Arc::new(Ledger {
        late: vec!["w1"],
        fenced: vec!["w1"],
        ..Ledger::default()
    });
    let mut rt = rig.runtime(harness(&model, &ledger, &rig.db));
    let (root, refs, _) = run_source(&mut rt).await;
    let [w1] = refs.try_into().expect("one call");

    let run = request(&mut rt, root, &[&w1]);
    let state = rt.run_until_blocked(run).await.expect("it drives");
    assert_waits(&state);
    let ended = close(&mut rt, run).await;
    assert_eq!(ledger.log(), ["do:w1", "undo:w1"], "no readback");
    let events = rt.load_history(run).expect("the history loads");
    assert_eq!(readback_flags(&events), [true]);
    assert_eq!(status(&ended, &w1), CompensationStatus::NotLanded);
    assert!(ended.readbacks.is_empty(), "{:?}", ended.readbacks);
}
