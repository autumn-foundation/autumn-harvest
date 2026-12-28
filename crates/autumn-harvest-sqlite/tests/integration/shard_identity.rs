//! The slot identity of a Harvest file, and the ids that it mints.
//!
//! A fleet opens one Harvest file for each slot. The file stores its slot
//! and its key name in `harvest_shard_identity`. Each id that the runtime
//! mints in a claimed file encodes the slot, as a Postgres shard encodes its
//! shard. A start, an admission, a retry, a continue-as-new, a fork, a reset,
//! a rerun, a schedule fire and a `ParentShard` child each mint one.
//!
//! An unclaimed file keeps the `UNENCODED` ids of a file with no slot. This
//! mirrors `single_shard_deployment_is_unchanged` of the Postgres
//! `sharded_runtime_tests.rs`: a deployment that never opts in is unchanged.
//!
//! The context of a drive gets the shard router of the file. So a
//! non-default child placement resolves to a slot, as on a Postgres worker.
//! A child of another slot writes only a row of
//! `harvest_cross_shard_children` to the parent file. With no fleet, its
//! cycle fails closed and waits. Each new history replays on the core
//! `WorkflowReplayer`.

// A fixture workflow does not await.
#![allow(clippy::unused_async)]
#![allow(clippy::used_underscore_binding)]

use std::collections::BTreeMap;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use autumn_harvest::event::ForkEffects;
use autumn_harvest::fork_plan::WorkflowForkRequest;
use autumn_harvest::policy::{RetryPolicy, Schedule, WorkflowSchedule};
use autumn_harvest::prelude::*;
use autumn_harvest::reset_plan::{ResetSignalReapplyPolicy, WorkflowResetRequest};
use autumn_harvest::shard::{ChildPlacement, ShardRouter};
use autumn_harvest::shard_rules::{FLEET_SLOT_COUNT, fleet_slot_shards};
use autumn_harvest::telemetry::MetricsRecorder;
use autumn_harvest::testing::{ReplayStatus, WorkflowReplayer};
use autumn_harvest::types::{ParentClosePolicy, ShardId};
use autumn_harvest_sqlite::{
    Admission, ChildAnswer, ExecutionId, InboxOp, InboxOutcome, RunState, ScheduleTrigger,
    SqliteError, SqliteRerunRequest, SqliteRuntime, StartOptions,
};
use serde_json::{Value, json};

// ── Fixtures ─────────────────────────────────────────────────────────────────

/// Completes with its input.
#[workflow]
async fn slot_echo(_ctx: &WorkflowContext, input: Value) -> Result<Value, String> {
    Ok(input)
}

/// Waits for `go`, then completes with its input.
#[workflow]
async fn slot_waits(ctx: &WorkflowContext, input: Value) -> Result<Value, String> {
    let _: Value = ctx.wait_for_signal("go").await.map_err(|e| e.to_string())?;
    Ok(input)
}

/// Fails on each attempt. Its type allows two attempts with no backoff.
#[workflow(retry = RetryPolicy::fixed(2, Duration::ZERO))]
async fn slot_retried(_ctx: &WorkflowContext, _n: i64) -> Result<i64, String> {
    Err("always".to_string())
}

/// Continues as new once, then completes.
#[workflow]
async fn slot_loop(ctx: &WorkflowContext, n: i64) -> Result<i64, String> {
    if n == 0 {
        ctx.continue_as_new(json!(1))
            .await
            .map_err(|e| e.to_string())?;
    }
    Ok(n)
}

/// Spawns `slot_echo` on the parent shard and awaits it.
#[workflow]
async fn slot_parent(ctx: &WorkflowContext, n: i64) -> Result<Value, String> {
    ctx.spawn_child_workflow_raw("slot_echo", json!(n))
        .await
        .map_err(|e| e.to_string())
}

/// Spawns `slot_echo` with a `Distributed` placement. It completes with the
/// refusal text, so a test can read it.
#[workflow]
async fn slot_placed_parent(ctx: &WorkflowContext, n: i64) -> Result<Value, String> {
    match ctx
        .spawn_child_workflow_raw_placed("slot_echo", json!(n), &ChildPlacement::Distributed)
        .await
    {
        Ok(output) => Ok(json!({ "child": output })),
        Err(error) => Ok(json!({ "refused": error.to_string() })),
    }
}

/// Awaits a `slot_echo` child pinned to the first slot of the fleet, which
/// is not the slot of the file.
#[workflow]
async fn slot_pinned_parent(ctx: &WorkflowContext, n: i64) -> Result<Value, String> {
    ctx.spawn_child_workflow_raw_placed(
        "slot_echo",
        json!(n),
        &ChildPlacement::Shard(ShardId::new(0)),
    )
    .await
    .map_err(|error| error.to_string())
}

/// Awaits a child of the workflow `name`, pinned to the first slot of the
/// fleet. A failed child gives its error text as output, so a test can read it.
#[workflow]
async fn slot_pinned_awaiter(ctx: &WorkflowContext, name: String) -> Result<Value, String> {
    match ctx
        .spawn_child_workflow_raw_placed(&name, json!(1), &ChildPlacement::Shard(ShardId::new(0)))
        .await
    {
        Ok(output) => Ok(output),
        Err(error) => Ok(json!({ "child_failed": error.to_string() })),
    }
}

/// Completes with its input. Its quota key is the tenant of its input.
#[workflow(quota(key = "input.tenant", max_active_executions = 100))]
async fn slot_keyed(_ctx: &WorkflowContext, input: Value) -> Result<Value, String> {
    Ok(input)
}

/// Awaits a `slot_keyed` child with the input of the parent, pinned to the
/// first slot of the fleet.
#[workflow]
async fn slot_pinned_keyed(ctx: &WorkflowContext, input: Value) -> Result<Value, String> {
    ctx.spawn_child_workflow_raw_placed(
        "slot_keyed",
        input,
        &ChildPlacement::Shard(ShardId::new(0)),
    )
    .await
    .map_err(|error| error.to_string())
}

/// Spawns a detached `slot_waits` grandchild that its close cancels.
fn spawn_grandchild(ctx: &WorkflowContext, n: i64) -> Result<(), String> {
    ctx.spawn_child_workflow_detached_raw("slot_waits", json!(n), ParentClosePolicy::RequestCancel)
        .map(|_| ())
        .map_err(|e| e.to_string())
}

/// Spawns a detached grandchild, then completes. Its close cascades.
#[workflow]
async fn slot_detaching_echo(ctx: &WorkflowContext, n: i64) -> Result<Value, String> {
    spawn_grandchild(ctx, n)?;
    Ok(json!({ "done": n }))
}

/// Spawns a detached grandchild, then fails with a typed failure.
#[workflow]
async fn slot_detaching_failure(ctx: &WorkflowContext, n: i64) -> Result<Value, String> {
    spawn_grandchild(ctx, n)?;
    Err(
        WorkflowFailure::new("ValidationRejected", "issuer declined")
            .with_details(json!({ "code": 51 }))
            .non_retryable()
            .into_workflow_error_payload(),
    )
}

/// Spawns a detached grandchild, then waits for `go`.
#[workflow]
async fn slot_detaching_waiter(ctx: &WorkflowContext, n: i64) -> Result<Value, String> {
    spawn_grandchild(ctx, n)?;
    let _: Value = ctx.wait_for_signal("go").await.map_err(|e| e.to_string())?;
    Ok(json!({ "done": n }))
}

/// Spawns `slot_echo` with a `Distributed` placement from an update of
/// `slot_waits`. It answers the refusal text, so a test can read it.
#[update(workflow = "slot_waits")]
async fn slot_placed_update(ctx: &WorkflowContext, n: i64) -> Result<Value, String> {
    match ctx
        .spawn_child_workflow_raw_placed("slot_echo", json!(n), &ChildPlacement::Distributed)
        .await
    {
        Ok(output) => Ok(json!({ "child": output })),
        Err(error) => Ok(json!({ "refused": error.to_string() })),
    }
}

/// Returns its input.
#[activity]
async fn slot_ping(_ctx: &ActivityContext, n: i64) -> Result<i64, String> {
    Ok(n)
}

/// Runs one [`slot_ping`] task, so each run claims one task.
#[workflow]
async fn slot_pinger(ctx: &WorkflowContext, n: i64) -> Result<i64, String> {
    ctx.execute_activity(&slot_ping_info(), n)
        .await
        .map_err(|e| e.to_string())
}

/// A batch of one, so each admission starts its run at once.
#[workflow(batch(key = "input.k", max_size = 1, max_wait = "10s"))]
async fn slot_batched(_ctx: &WorkflowContext, input: Value) -> Result<Value, String> {
    Ok(input)
}

/// The slot that the tests claim. It is the second slot of a four-slot
/// fleet.
const SLOT: i32 = 4096;

/// The key name of [`SLOT`].
const KEY: &str = "slot-04096";

const fn slot() -> ShardId {
    ShardId::new(SLOT)
}

fn temp_db() -> (tempfile::TempDir, std::path::PathBuf) {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("slot.harvest.db");
    (dir, path)
}

fn infos() -> Vec<WorkflowInfo> {
    vec![
        slot_echo_info(),
        slot_waits_info(),
        slot_retried_info(),
        slot_loop_info(),
        slot_parent_info(),
        slot_placed_parent_info(),
        slot_pinned_parent_info(),
        slot_batched_info(),
        slot_pinger_info(),
        slot_pinned_awaiter_info(),
        slot_detaching_echo_info(),
        slot_detaching_failure_info(),
        slot_detaching_waiter_info(),
        slot_keyed_info(),
        slot_pinned_keyed_info(),
    ]
}

fn runtime(path: &std::path::Path) -> SqliteRuntime {
    let mut rt = SqliteRuntime::open(path).unwrap();
    for info in infos() {
        rt.register_workflow(&info);
    }
    rt.register_activity(&slot_ping_info());
    rt
}

/// A runtime on a file claimed as [`SLOT`].
fn claimed(path: &std::path::Path) -> SqliteRuntime {
    let mut rt = runtime(path);
    rt.claim_shard(slot(), KEY).unwrap();
    rt
}

/// Drives `exec` until it ends or blocks.
async fn drive(rt: &mut SqliteRuntime, exec: ExecutionId) -> RunState {
    rt.run_until_blocked(exec).await.unwrap()
}

/// The first event of `exec` that `pick` maps to an id.
fn event_id(
    rt: &SqliteRuntime,
    exec: ExecutionId,
    pick: impl Fn(&WorkflowEvent) -> Option<ExecutionId>,
) -> Option<ExecutionId> {
    rt.load_history(exec).unwrap().iter().find_map(pick)
}

fn child_of(rt: &SqliteRuntime, exec: ExecutionId) -> Option<ExecutionId> {
    event_id(rt, exec, |event| match event {
        WorkflowEvent::ChildWorkflowStarted { child_id, .. } => Some(*child_id),
        _ => None,
    })
}

fn retry_of(rt: &SqliteRuntime, exec: ExecutionId) -> Option<ExecutionId> {
    event_id(rt, exec, |event| match event {
        WorkflowEvent::WorkflowRetryScheduled { retry_exec_id, .. } => Some(*retry_exec_id),
        _ => None,
    })
}

fn successor_of(rt: &SqliteRuntime, exec: ExecutionId) -> Option<ExecutionId> {
    event_id(rt, exec, |event| match event {
        WorkflowEvent::WorkflowContinuedAsNew { new_exec_id, .. } => Some(*new_exec_id),
        _ => None,
    })
}

/// The stored business id of `exec`.
fn workflow_id(path: &std::path::Path, exec: ExecutionId) -> String {
    let raw = rusqlite::Connection::open(path).unwrap();
    raw.query_row(
        "SELECT workflow_id FROM harvest_executions WHERE exec_id = ?1",
        [exec.to_string()],
        |row| row.get(0),
    )
    .unwrap()
}

/// The number of run rows in the file at `path`.
fn run_rows(path: &std::path::Path) -> i64 {
    let raw = rusqlite::Connection::open(path).unwrap();
    raw.query_row("SELECT count(*) FROM harvest_executions", [], |row| {
        row.get(0)
    })
    .unwrap()
}

fn reset_request(event_id: i64) -> WorkflowResetRequest {
    WorkflowResetRequest {
        reset_to_event_id: Some(event_id),
        reset_point: None,
        reason: "bad deploy".to_string(),
        operator_id: "oncall".to_string(),
        signal_reapply: ResetSignalReapplyPolicy::Drop,
        allow_terminal_source: false,
    }
}

fn fork_request() -> WorkflowForkRequest {
    WorkflowForkRequest {
        reason: "what-if".to_string(),
        operator_id: "tester".to_string(),
        effects: ForkEffects::Live,
        ..WorkflowForkRequest::default()
    }
}

/// The run of each mint site, in a file at `path`. Each run is driven until
/// it ends or blocks.
struct Sites {
    start: ExecutionId,
    admission: ExecutionId,
    retry: ExecutionId,
    successor: ExecutionId,
    fork: ExecutionId,
    reset: ExecutionId,
    rerun: ExecutionId,
    schedule: ExecutionId,
    parent: ExecutionId,
    child: ExecutionId,
}

impl Sites {
    /// Each site, its run and the workflow type of the run.
    const fn all(&self) -> [(&'static str, ExecutionId, &'static str); 10] {
        [
            ("start", self.start, "slot_echo"),
            ("admission", self.admission, "slot_batched"),
            ("retry successor", self.retry, "slot_retried"),
            ("continue-as-new successor", self.successor, "slot_loop"),
            ("fork", self.fork, "slot_echo"),
            ("reset", self.reset, "slot_waits"),
            ("rerun", self.rerun, "slot_echo"),
            ("schedule fire", self.schedule, "slot_echo"),
            ("parent", self.parent, "slot_parent"),
            ("ParentShard child", self.child, "slot_echo"),
        ]
    }
}

/// Mints one run at each site of `rt`.
async fn mint_at_every_site(rt: &mut SqliteRuntime) -> Sites {
    let start = rt.start_workflow("slot_echo", json!(1)).unwrap();
    drive(rt, start).await;

    let Admission::Batched(batch) = rt
        .admit_start("slot_batched", json!({ "k": "a" }), StartOptions::new())
        .unwrap()
    else {
        panic!("a keyed start must be batched");
    };
    let admission = batch.flushed.expect("a batch of one starts its run");
    drive(rt, admission).await;

    let failed = rt.start_workflow("slot_retried", json!(0)).unwrap();
    drive(rt, failed).await;
    let retry = retry_of(rt, failed).expect("the failed run schedules a retry");
    drive(rt, retry).await;

    let looped = rt.start_workflow("slot_loop", json!(0)).unwrap();
    drive(rt, looped).await;
    let successor = successor_of(rt, looped).expect("the run continues as new");
    drive(rt, successor).await;

    let fork = rt.fork(start, fork_request()).unwrap().new_exec_id;
    drive(rt, fork).await;

    let waiting = rt.start_workflow("slot_waits", json!(2)).unwrap();
    drive(rt, waiting).await;
    let reset = rt.reset(waiting, reset_request(0)).unwrap().new_exec_id;
    drive(rt, reset).await;
    rt.send_signal(reset, "go", json!("ok")).unwrap();
    drive(rt, reset).await;

    let rerun = rt
        .rerun(start, SqliteRerunRequest::default())
        .unwrap()
        .exec_id;
    drive(rt, rerun).await;

    rt.upsert_schedule(
        &WorkflowSchedule::new("slot_echo", Schedule::Interval(Duration::from_secs(60)))
            .with_input(json!(3)),
    )
    .unwrap();
    let ScheduleTrigger::Fired {
        exec_id: schedule, ..
    } = rt.trigger_schedule("slot_echo", false, None).unwrap()
    else {
        panic!("the trigger fires");
    };
    drive(rt, schedule).await;

    let parent = rt.start_workflow("slot_parent", json!(4)).unwrap();
    rt.run_until_idle().await.unwrap();
    let child = child_of(rt, parent).expect("the parent spawns a child");

    Sites {
        start,
        admission,
        retry,
        successor,
        fork,
        reset,
        rerun,
        schedule,
        parent,
        child,
    }
}

/// Checks that `history`, of a run of `workflow`, replays on the core
/// replayer.
async fn assert_replays(site: &str, history: Vec<WorkflowEvent>, workflow: &str) {
    let info = infos()
        .into_iter()
        .find(|info| info.name == workflow)
        .expect("a fixture workflow");
    let report = WorkflowReplayer::new()
        .register_fn(info.name, info.handler)
        .replay_from_events(history)
        .await;
    assert!(
        matches!(report.status, ReplayStatus::ReplaySucceeded),
        "{site}: {report}"
    );
}

// ── Tests ────────────────────────────────────────────────────────────────────

/// Each mint site of a claimed file encodes the slot of the file.
#[tokio::test]
async fn a_slot_file_mints_ids_of_its_slot_at_every_site() {
    let (_dir, path) = temp_db();
    let mut rt = claimed(&path);
    let sites = mint_at_every_site(&mut rt).await;
    for (site, exec, _) in sites.all() {
        assert_eq!(exec.shard(), slot(), "the {site} id encodes the slot");
    }
}

/// A claimed file keeps its slot after a reopen, with no second claim.
#[tokio::test]
async fn a_reopened_slot_file_keeps_its_slot() {
    let (_dir, path) = temp_db();
    drop(claimed(&path));
    let mut rt = runtime(&path);
    let identity = rt.shard_identity().expect("the open reads the identity");
    assert_eq!(identity.slot, slot());
    assert_eq!(identity.key_name, KEY);
    let exec = rt.start_workflow("slot_echo", json!(1)).unwrap();
    assert_eq!(exec.shard(), slot());
    rt.claim_shard(slot(), KEY)
        .expect("a claim of the same identity is idempotent");
}

/// A start with no business id takes its workflow id from the plan of the
/// router. The id hashes to the slot of the file, as a Postgres start mints
/// it onto its target shard.
#[tokio::test]
async fn a_start_with_no_business_id_takes_the_planned_workflow_id() {
    let (_dir, path) = temp_db();
    let mut rt = claimed(&path);
    let slots = fleet_slot_shards(4).unwrap();
    assert!(slots.contains(&slot()));
    let router = ShardRouter::new(slots.clone(), slots.clone(), slots[0]);
    rt.set_shard_router(Some(router.clone()));
    for _ in 0..8 {
        let exec = rt.start_workflow("slot_echo", json!(1)).unwrap();
        let id = workflow_id(&path, exec);
        assert_ne!(id, exec.to_string(), "the id is not the minted exec id");
        assert_eq!(
            router.pick_for_new_workflow("slot_echo", &id),
            slot(),
            "the planned id {id} hashes to the slot of the file"
        );
    }
}

/// A fleet of all slots gives each id a small chance to land on one slot.
/// The planned id must still hash to the slot of the file. A fixed cap of
/// 10000 mints failed for about half of these starts.
#[tokio::test]
async fn a_start_on_the_full_slot_set_takes_an_id_of_its_slot() {
    let (_dir, path) = temp_db();
    let mut rt = claimed(&path);
    let slots = fleet_slot_shards(FLEET_SLOT_COUNT).unwrap();
    let router = ShardRouter::new(slots.clone(), slots, ShardId::new(0));
    rt.set_shard_router(Some(router.clone()));
    for _ in 0..4 {
        let exec = rt.start_workflow("slot_echo", json!(1)).unwrap();
        let id = workflow_id(&path, exec);
        assert_eq!(
            router.pick_for_new_workflow("slot_echo", &id),
            slot(),
            "the planned id {id} hashes to the slot of the file"
        );
    }
}

/// A file claimed as one slot refuses a claim as another slot or key, and
/// changes nothing.
#[tokio::test]
async fn a_file_claimed_as_another_slot_is_refused() {
    let (_dir, path) = temp_db();
    drop(claimed(&path));

    let mut rt = runtime(&path);
    let error = rt
        .claim_shard(ShardId::new(8192), "slot-08192")
        .unwrap_err();
    assert!(
        matches!(
            &error,
            SqliteError::ShardMismatch {
                stored_slot: SLOT,
                claimed_slot: 8192,
                ..
            }
        ),
        "{error:?}"
    );
    let error = rt.claim_shard(slot(), "tenant-acme").unwrap_err();
    assert!(
        matches!(&error, SqliteError::ShardMismatch { stored_key, claimed_key, .. }
            if stored_key == KEY && claimed_key == "tenant-acme"),
        "{error:?}"
    );
    let identity = rt.shard_identity().unwrap();
    assert_eq!((identity.slot, identity.key_name.as_str()), (slot(), KEY));
    let exec = rt.start_workflow("slot_echo", json!(1)).unwrap();
    assert_eq!(exec.shard(), slot(), "the refused claims change nothing");
}

/// A file refuses a claim of a slot that no id can encode.
#[tokio::test]
async fn a_claim_of_an_unencodable_slot_is_refused() {
    let (_dir, path) = temp_db();
    let mut rt = runtime(&path);
    for bad in [ShardId::UNENCODED, ShardId::new(-1), ShardId::new(0x1_0000)] {
        let error = rt.claim_shard(bad, "slot-bad").unwrap_err();
        assert!(
            matches!(error, SqliteError::InvalidShardSlot { .. }),
            "{bad:?}: {error:?}"
        );
    }
    assert!(rt.shard_identity().is_none());
}

/// Twin of `single_shard_deployment_is_unchanged`. A file that never claims
/// a slot mints `UNENCODED` ids at each site. A start with no business id
/// keeps its exec id as its workflow id.
#[tokio::test]
async fn an_unclaimed_file_keeps_unencoded_ids() {
    let (_dir, path) = temp_db();
    let mut rt = runtime(&path);
    assert!(rt.shard_identity().is_none());
    let sites = mint_at_every_site(&mut rt).await;
    for (site, exec, _) in sites.all() {
        assert_eq!(exec.shard(), ShardId::UNENCODED, "the {site} id");
    }
    assert_eq!(workflow_id(&path, sites.start), sites.start.to_string());
}

/// The router of the fleet, over its four slots.
fn fleet_router() -> ShardRouter {
    let slots = fleet_slot_shards(4).unwrap();
    ShardRouter::new(slots.clone(), slots, ShardId::new(0))
}

/// A probe that finds no run of a key in another file.
struct NobodyElse(ShardRouter);

impl autumn_harvest_sqlite::FleetOccupancy for NobodyElse {
    fn router(&self) -> &ShardRouter {
        &self.0
    }

    fn occupancy(
        &self,
        _scope: autumn_harvest_sqlite::ProbeScope,
        _workflow_name: &str,
        _workflow_id: &str,
    ) -> autumn_harvest::shard_rules::CrossShardOccupancy {
        autumn_harvest::shard_rules::CrossShardOccupancy::Free
    }
}

/// The cross-slot child rows of the file at `path`: each child id, its
/// target slot and its status.
fn cross_slot_rows(path: &std::path::Path) -> Vec<(String, i32, String)> {
    let raw = rusqlite::Connection::open(path).unwrap();
    let mut statement = raw
        .prepare("SELECT child_exec_id, target_shard, status FROM harvest_cross_shard_children")
        .unwrap();
    statement
        .query_map([], |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)))
        .unwrap()
        .map(Result::unwrap)
        .collect()
}

/// A child pinned to another slot writes one row to the parent file, and
/// no child run. The parent waits for the relay. The ops of the relay then
/// create the child in its own file and bring its result back once. Twin of
/// the Postgres
/// `the_parents_decision_transaction_never_touches_the_target_shard`.
#[tokio::test]
async fn a_child_of_another_slot_writes_only_its_row_to_the_parent_file() {
    let (_dir, path) = temp_db();
    let mut rt = claimed(&path);
    rt.set_shard_router(Some(fleet_router()));
    rt.set_fleet_occupancy(Some(Arc::new(NobodyElse(fleet_router()))));
    let parent = rt.start_workflow("slot_pinned_parent", json!(1)).unwrap();
    let state = drive(&mut rt, parent).await;
    assert!(matches!(state, RunState::WaitingDelivery), "{state:?}");

    let child = child_of(&rt, parent).expect("the parent records its child");
    assert_eq!(child.shard(), ShardId::new(0));
    assert_eq!(run_rows(&path), 1, "the file holds the parent only");
    assert_eq!(
        cross_slot_rows(&path),
        vec![(child.to_string(), 0, "PENDING_START".to_owned())]
    );

    // The relay creates the child in the file of its slot, and a second
    // start changes nothing.
    let row = rt.next_cross_slot_children(8).unwrap().remove(0);
    let (_target_dir, target_path) = temp_db();
    let mut target = runtime(&target_path);
    target.claim_shard(ShardId::new(0), "slot-00000").unwrap();
    let start = InboxOp::StartChild {
        target: row.child,
        parent: row.parent,
        workflow_name: row.workflow_name.clone(),
        parent_close_policy: None,
        spec: Box::new(row.spec.clone().expect("a pending row holds its spec")),
        cancel_reason: None,
    };
    for _ in 0..2 {
        let outcome = target.run_inbox_op(&start).unwrap();
        assert!(
            matches!(outcome, InboxOutcome::Child(ChildAnswer::Started)),
            "{outcome:?}"
        );
    }
    assert_eq!(run_rows(&target_path), 1, "the target file holds the child");
    rt.cross_slot_child_started(child).unwrap();

    // The child ends in its file. The parent file records its result once.
    target.run_until_idle().await.unwrap();
    let observed = target
        .run_inbox_op(&InboxOp::ObserveChild { target: child })
        .unwrap();
    let InboxOutcome::Child(ChildAnswer::Settled { state, event }) = observed else {
        panic!("the child is terminal: {observed:?}");
    };
    assert_eq!(state, "COMPLETED");
    assert!(rt.deliver_cross_slot_child(child, parent, &event).unwrap());
    assert!(!rt.deliver_cross_slot_child(child, parent, &event).unwrap());
    let state = drive(&mut rt, parent).await;
    assert!(matches!(state, RunState::Completed(_)), "{state:?}");
    assert_eq!(cross_slot_rows(&path), Vec::new());
    assert_replays(
        "parent of a cross-slot child",
        rt.load_history(parent).unwrap(),
        "slot_pinned_parent",
    )
    .await;
    assert_replays(
        "cross-slot child",
        target.load_history(child).unwrap(),
        "slot_echo",
    )
    .await;
}

/// A child pinned to another slot with a quota key over its cap fails its
/// parent at once. The parent file writes no relay row and no child start,
/// as the Postgres cross-shard spec refuses the key on the parent shard.
/// The error is the Postgres text. Twin of the Postgres
/// `a_cross_shard_child_with_an_oversized_quota_key_fails_the_parent`.
#[tokio::test]
async fn a_cross_slot_child_with_an_oversized_quota_key_fails_the_parent() {
    let (_dir, path) = temp_db();
    let mut rt = claimed(&path);
    rt.set_shard_router(Some(fleet_router()));
    rt.set_fleet_occupancy(Some(Arc::new(NobodyElse(fleet_router()))));
    let cap = autumn_harvest::quota::MAX_QUOTA_KEY_BYTES;
    let tenant = "k".repeat(usize::try_from(cap).unwrap() + 1);
    let parent = rt
        .start_workflow("slot_pinned_keyed", json!({ "tenant": tenant }))
        .unwrap();

    let state = drive(&mut rt, parent).await;

    let expected = autumn_harvest::HarvestError::PayloadTooLarge {
        kind: autumn_harvest::error::PayloadKind::QuotaKey,
        observed_bytes: cap + 1,
        cap_bytes: cap,
        workflow_type: "slot_keyed".to_owned(),
        activity_name: None,
    }
    .to_string();
    assert!(
        matches!(&state, RunState::Failed(error) if *error == expected),
        "the parent fails with {expected:?}: {state:?}"
    );
    assert_eq!(child_of(&rt, parent), None, "no child start");
    assert_eq!(cross_slot_rows(&path), Vec::new(), "no relay row");
    let history = rt.load_history(parent).unwrap();
    assert!(
        matches!(history.last(), Some(WorkflowEvent::WorkflowFailed { error, .. }) if *error == expected),
        "{history:?}"
    );
}

/// A remote verdict pins a child to another slot with a quota key over its
/// cap. Only the decider registers the child type. The frozen refusal fails
/// the parent once, with the inline error, and no relay row. Inline twin:
/// `a_cross_slot_child_with_an_oversized_quota_key_fails_the_parent`.
#[tokio::test]
async fn a_cross_slot_child_of_a_remote_verdict_with_an_oversized_quota_key_fails_as_inline() {
    let (_dir, path) = temp_db();
    let mut rt = SqliteRuntime::open(&path).unwrap();
    for info in infos().into_iter().filter(|info| info.name != "slot_keyed") {
        rt.register_workflow(&info);
    }
    rt.claim_shard(slot(), KEY).unwrap();
    rt.set_shard_router(Some(fleet_router()));
    rt.set_fleet_occupancy(Some(Arc::new(NobodyElse(fleet_router()))));
    rt.set_served_queues(Some(vec!["default".to_owned()]));
    rt.set_decision_market(true);
    let mut far = SqliteRuntime::open_in_memory().unwrap();
    for info in infos() {
        far.register_workflow(&info);
    }
    // The decider places the child, so it needs the router of the fleet.
    far.set_shard_router(Some(fleet_router()));
    far.set_worker_id("decider");
    let cap = autumn_harvest::quota::MAX_QUOTA_KEY_BYTES;
    let tenant = "k".repeat(usize::try_from(cap).unwrap() + 1);
    let parent = rt
        .start_workflow_with_options(
            "slot_pinned_keyed",
            json!({ "tenant": tenant }),
            StartOptions::new().queue("far"),
        )
        .unwrap()
        .exec_id;

    let failed = |history: &[WorkflowEvent]| {
        matches!(history.last(), Some(WorkflowEvent::WorkflowFailed { .. }))
    };
    for _ in 0..32 {
        rt.poll_once().await.unwrap();
        for decision in rt.take_remote_decisions() {
            let verdict = far.decide_remote(&decision).await;
            rt.apply_remote_decision(verdict).await.unwrap();
        }
        if failed(&rt.load_history(parent).unwrap()) {
            break;
        }
    }

    let expected = autumn_harvest::HarvestError::PayloadTooLarge {
        kind: autumn_harvest::error::PayloadKind::QuotaKey,
        observed_bytes: cap + 1,
        cap_bytes: cap,
        workflow_type: "slot_keyed".to_owned(),
        activity_name: None,
    }
    .to_string();
    let history = rt.load_history(parent).unwrap();
    assert!(
        matches!(history.last(), Some(WorkflowEvent::WorkflowFailed { error, .. }) if *error == expected),
        "the parent fails with {expected:?}: {history:?}"
    );
    assert_eq!(child_of(&rt, parent), None, "no child start");
    assert_eq!(cross_slot_rows(&path), Vec::new(), "no relay row");
    // More polls publish no decision and add no event, so no retry loops.
    for _ in 0..4 {
        rt.poll_once().await.unwrap();
        assert_eq!(rt.take_remote_decisions().len(), 0, "no decision");
    }
    let after = rt.load_history(parent).unwrap();
    let failures = after
        .iter()
        .filter(|event| matches!(event, WorkflowEvent::WorkflowFailed { .. }))
        .count();
    assert_eq!(failures, 1, "the parent fails once: {after:?}");
    assert_eq!(after.len(), history.len(), "no retry adds events");
}

/// The infos of [`infos`], with `slot_keyed` swapped for `keyed`.
fn infos_with(keyed: &WorkflowInfo) -> Vec<WorkflowInfo> {
    infos()
        .into_iter()
        .map(|info| {
            if info.name == keyed.name {
                keyed.clone()
            } else {
                info
            }
        })
        .collect()
}

/// A runtime on the file at `path`, claimed as slot 0. Its `slot_keyed`
/// is `keyed`, so its policy can differ from the policy of the parent file.
fn target_with(path: &std::path::Path, keyed: &WorkflowInfo) -> SqliteRuntime {
    let mut rt = SqliteRuntime::open(path).unwrap();
    for info in infos_with(keyed) {
        rt.register_workflow(&info);
    }
    rt.claim_shard(ShardId::new(0), "slot-00000").unwrap();
    rt
}

/// `slot_keyed` with the quota key `key` and at most `max_active` open runs
/// of a key.
fn keyed_with(key: &'static str, max_active: u32) -> WorkflowInfo {
    WorkflowInfo {
        quota: Some(autumn_harvest::quota::QuotaPolicy {
            max_active_executions: Some(max_active),
            ..autumn_harvest::quota::QuotaPolicy::new(key)
        }),
        ..slot_keyed_info()
    }
}

/// Start `slot_pinned_keyed` with `input` in a claimed parent file, and
/// return the parent file, the parent, and the start op of its child.
async fn pending_keyed_child(
    path: &std::path::Path,
    input: Value,
) -> (SqliteRuntime, ExecutionId, ExecutionId, InboxOp) {
    pending_keyed_child_with(path, input, &slot_keyed_info()).await
}

/// As [`pending_keyed_child`], with `keyed` as the `slot_keyed` policy of
/// the parent file.
async fn pending_keyed_child_with(
    path: &std::path::Path,
    input: Value,
    keyed: &WorkflowInfo,
) -> (SqliteRuntime, ExecutionId, ExecutionId, InboxOp) {
    let mut rt = SqliteRuntime::open(path).unwrap();
    for info in infos_with(keyed) {
        rt.register_workflow(&info);
    }
    rt.register_activity(&slot_ping_info());
    rt.claim_shard(slot(), KEY).unwrap();
    rt.set_shard_router(Some(fleet_router()));
    rt.set_fleet_occupancy(Some(Arc::new(NobodyElse(fleet_router()))));
    let parent = rt.start_workflow("slot_pinned_keyed", input).unwrap();
    let state = drive(&mut rt, parent).await;
    assert!(matches!(state, RunState::WaitingDelivery), "{state:?}");
    let child = child_of(&rt, parent).expect("the parent records its child");
    let row = rt.next_cross_slot_children(8).unwrap().remove(0);
    let start = InboxOp::StartChild {
        target: row.child,
        parent: row.parent,
        workflow_name: row.workflow_name,
        parent_close_policy: None,
        spec: Box::new(row.spec.expect("a pending row holds its spec")),
        cancel_reason: None,
    };
    (rt, parent, child, start)
}

/// The parent file resolves the keys and the caps of a cross-slot child,
/// as a Postgres parent shard does. The file of the child starts it with
/// them, whatever its own policy of the type. So a file whose policy reads
/// another field never refuses a key that the parent file passed. Postgres
/// twin: `a_cross_shard_child_takes_the_key_and_caps_of_its_spec`.
#[tokio::test]
async fn a_cross_slot_child_takes_the_key_and_caps_that_its_parent_file_resolved() {
    let (_dir, path) = temp_db();
    let cap = autumn_harvest::quota::MAX_QUOTA_KEY_BYTES;
    let note = "k".repeat(usize::try_from(cap).unwrap() + 1);
    let (mut rt, parent, child, start) =
        pending_keyed_child(&path, json!({ "tenant": "acme", "note": note })).await;
    let InboxOp::StartChild { spec, .. } = &start else {
        unreachable!("the helper gives a start op");
    };
    let frozen = spec
        .frozen
        .as_ref()
        .expect("the parent file freezes the admission");
    assert_eq!(frozen.quota_key.as_deref(), Some("acme"));
    assert_eq!(
        frozen.quota.and_then(|quota| quota.max_active_executions),
        Some(100),
        "the caps of the parent file travel with the key"
    );
    let (_target_dir, target_path) = temp_db();
    let mut target = target_with(&target_path, &keyed_with("input.note", 1));

    let outcome = target.run_inbox_op(&start).unwrap();
    assert!(
        matches!(outcome, InboxOutcome::Child(ChildAnswer::Started)),
        "the file of the child takes the key of the parent file: {outcome:?}"
    );
    let raw = rusqlite::Connection::open(&target_path).unwrap();
    let key: Option<String> = raw
        .query_row(
            "SELECT quota_key FROM harvest_executions WHERE exec_id = ?1",
            [child.to_string()],
            |row| row.get(0),
        )
        .unwrap();
    assert_eq!(
        key.as_deref(),
        Some("acme"),
        "the child stores the key of its parent file"
    );
    rt.cross_slot_child_started(child).unwrap();
    let state = drive(&mut rt, parent).await;
    assert!(matches!(state, RunState::WaitingDelivery), "{state:?}");
}

/// A row of an older build holds no frozen admission. The file of the child
/// then resolves the quota key with its own policy of the type. A key over
/// its cap refuses the start for good. The refusal is final: the parent
/// fails with the Postgres text, as a refusal in its own file does, and the
/// row goes. So the relay stops. Postgres twin:
/// `a_cross_shard_child_with_an_oversized_quota_key_fails_the_parent`.
#[tokio::test]
async fn a_cross_slot_child_that_its_file_refuses_for_good_fails_the_parent() {
    let (_dir, path) = temp_db();
    let cap = autumn_harvest::quota::MAX_QUOTA_KEY_BYTES;
    let note = "k".repeat(usize::try_from(cap).unwrap() + 1);
    let (mut rt, parent, child, mut start) =
        pending_keyed_child(&path, json!({ "tenant": "acme", "note": note })).await;
    if let InboxOp::StartChild { spec, .. } = &mut start {
        spec.frozen = None;
    }
    let (_target_dir, target_path) = temp_db();
    let mut target = target_with(&target_path, &keyed_with("input.note", 100));

    let expected = autumn_harvest::HarvestError::PayloadTooLarge {
        kind: autumn_harvest::error::PayloadKind::QuotaKey,
        observed_bytes: cap + 1,
        cap_bytes: cap,
        workflow_type: "slot_keyed".to_owned(),
        activity_name: None,
    }
    .to_string();
    for _ in 0..2 {
        let outcome = target.run_inbox_op(&start);
        assert!(
            matches!(&outcome, Ok(InboxOutcome::Child(ChildAnswer::Refused(text))) if *text == expected),
            "the file refuses the child for good with {expected:?}: {outcome:?}"
        );
        assert!(outcome.unwrap().is_final(), "a refusal is final");
    }
    assert_eq!(run_rows(&target_path), 0, "the target file holds no child");

    assert!(
        rt.cross_slot_child_refused(child, parent, &expected)
            .unwrap()
    );
    assert!(
        !rt.cross_slot_child_refused(child, parent, &expected)
            .unwrap(),
        "a second record fails nothing"
    );
    assert_eq!(cross_slot_rows(&path), Vec::new(), "the row goes");
    assert!(
        rt.next_cross_slot_children(8).unwrap().is_empty(),
        "the relay has nothing to retry"
    );
    let history = rt.load_history(parent).unwrap();
    assert!(
        matches!(history.last(), Some(WorkflowEvent::WorkflowFailed { error, .. }) if *error == expected),
        "the parent fails with {expected:?}: {history:?}"
    );
    let state = drive(&mut rt, parent).await;
    assert!(
        matches!(&state, RunState::Failed(error) if *error == expected),
        "{state:?}"
    );
}

/// A refusal for good changes nothing on a paused parent. The row waits its
/// backoff, and the next refusal after the resume fails the parent.
#[tokio::test]
async fn a_refused_cross_slot_child_fails_a_paused_parent_only_after_its_resume() {
    let (_dir, path) = temp_db();
    let (mut rt, parent, child, _start) =
        pending_keyed_child(&path, json!({ "tenant": "acme" })).await;
    let reason = "refused for good";
    rt.pause_workflow(parent, None, "oncall").unwrap();

    assert!(!rt.cross_slot_child_refused(child, parent, reason).unwrap());
    assert_eq!(
        cross_slot_rows(&path),
        vec![(child.to_string(), 0, "PENDING_START".to_owned())],
        "a paused parent keeps its row"
    );
    assert!(
        !matches!(
            rt.load_history(parent).unwrap().last(),
            Some(WorkflowEvent::WorkflowFailed { .. })
        ),
        "a paused parent does not fail"
    );

    rt.resume_workflow(parent, "oncall").unwrap();
    assert!(rt.cross_slot_child_refused(child, parent, reason).unwrap());
    assert_eq!(cross_slot_rows(&path), Vec::new(), "the row goes");
    let state = drive(&mut rt, parent).await;
    assert!(
        matches!(&state, RunState::Failed(error) if error == reason),
        "{state:?}"
    );
}

/// A file whose open runs fill the quota of the child now defers the start.
/// The caps come from the parent file. The deferral is not final, so the
/// parent waits and the row stays. The start then succeeds once the quota
/// has room. Postgres twin:
/// `a_cross_shard_child_over_its_quota_on_the_target_retries_with_a_backoff`.
#[tokio::test]
async fn a_cross_slot_child_over_the_quota_of_its_file_waits_and_starts_later() {
    let (_dir, path) = temp_db();
    let keyed = keyed_with("input.tenant", 1);
    let (mut rt, parent, child, start) =
        pending_keyed_child_with(&path, json!({ "tenant": "acme" }), &keyed).await;
    let (_target_dir, target_path) = temp_db();
    let mut target = target_with(&target_path, &keyed);
    let blocker = target
        .start_workflow("slot_keyed", json!({ "tenant": "acme" }))
        .unwrap();

    let outcome = target.run_inbox_op(&start).unwrap();
    let InboxOutcome::Child(ChildAnswer::Deferred(reason)) = &outcome else {
        panic!("a full quota defers the start: {outcome:?}");
    };
    assert!(!outcome.is_final(), "a deferral is not final");
    rt.cross_slot_child_failed(child, reason).unwrap();
    assert_eq!(
        cross_slot_rows(&path),
        vec![(child.to_string(), 0, "PENDING_START".to_owned())],
        "the row waits its backoff"
    );
    let state = drive(&mut rt, parent).await;
    assert!(matches!(state, RunState::WaitingDelivery), "{state:?}");

    let ended = drive(&mut target, blocker).await;
    assert!(matches!(ended, RunState::Completed(_)), "{ended:?}");
    let outcome = target.run_inbox_op(&start).unwrap();
    assert!(
        matches!(outcome, InboxOutcome::Child(ChildAnswer::Started)),
        "the start succeeds once the quota has room: {outcome:?}"
    );
    rt.cross_slot_child_started(child).unwrap();
    assert_eq!(
        cross_slot_rows(&path),
        vec![(child.to_string(), 0, "STARTED".to_owned())]
    );
}

/// A child in another slot file, and its parent, after the relay brought
/// the terminal of the child back.
struct RoundTrip {
    /// The state that the observe of the child reports.
    state: String,
    /// The parent event that the observe of the child gives.
    event: WorkflowEvent,
    /// The output of the parent.
    parent_output: Value,
}

/// Runs a parent that awaits a `child_workflow` child in another slot file.
/// `end` acts on the child in its own file once it blocks. The ops of the
/// relay then bring the terminal of the child back to the parent.
///
/// The child spawns a detached grandchild. So its close cascades, and the
/// last event of its history is `ChildWorkflowCascadeApplied`.
async fn round_trip(
    child_workflow: &str,
    end: impl FnOnce(&mut SqliteRuntime, ExecutionId),
) -> RoundTrip {
    let (_dir, path) = temp_db();
    let mut rt = claimed(&path);
    rt.set_shard_router(Some(fleet_router()));
    rt.set_fleet_occupancy(Some(Arc::new(NobodyElse(fleet_router()))));
    let parent = rt
        .start_workflow("slot_pinned_awaiter", json!(child_workflow))
        .unwrap();
    let state = drive(&mut rt, parent).await;
    assert!(matches!(state, RunState::WaitingDelivery), "{state:?}");
    let child = child_of(&rt, parent).expect("the parent records its child");

    let row = rt.next_cross_slot_children(8).unwrap().remove(0);
    let (_target_dir, target_path) = temp_db();
    let mut target = runtime(&target_path);
    target.claim_shard(ShardId::new(0), "slot-00000").unwrap();
    let start = InboxOp::StartChild {
        target: row.child,
        parent: row.parent,
        workflow_name: row.workflow_name.clone(),
        parent_close_policy: None,
        spec: Box::new(row.spec.clone().expect("a pending row holds its spec")),
        cancel_reason: None,
    };
    let started = target.run_inbox_op(&start).unwrap();
    assert!(
        matches!(started, InboxOutcome::Child(ChildAnswer::Started)),
        "{started:?}"
    );
    rt.cross_slot_child_started(child).unwrap();
    target.run_until_idle().await.unwrap();
    end(&mut target, child);
    target.run_until_idle().await.unwrap();

    // The close of the child cascades to its grandchild. So the cascade
    // event, not the terminal, is the last event of the child.
    let history = target.load_history(child).unwrap();
    let grandchild = history
        .iter()
        .find_map(|event| match event {
            WorkflowEvent::ChildWorkflowSpawnedDetached { child_id, .. } => Some(*child_id),
            _ => None,
        })
        .expect("the child spawns its grandchild");
    assert!(
        matches!(
            history.last(),
            Some(WorkflowEvent::ChildWorkflowCascadeApplied { child_id, .. }) if *child_id == grandchild
        ),
        "{history:?}"
    );
    assert_replays("cross-slot child", history, child_workflow).await;

    let observed = target
        .run_inbox_op(&InboxOp::ObserveChild { target: child })
        .unwrap();
    let InboxOutcome::Child(ChildAnswer::Settled { state, event }) = observed else {
        panic!("the child is terminal: {observed:?}");
    };
    assert!(rt.deliver_cross_slot_child(child, parent, &event).unwrap());
    let parent_state = drive(&mut rt, parent).await;
    let RunState::Completed(parent_output) = parent_state else {
        panic!("the parent completes: {parent_state:?}");
    };
    assert_replays(
        "parent of a cross-slot child",
        rt.load_history(parent).unwrap(),
        "slot_pinned_awaiter",
    )
    .await;
    RoundTrip {
        state,
        event,
        parent_output,
    }
}

/// The terminal of a child in another slot file reaches its parent when
/// the close of the child cascades to a live detached grandchild. The
/// parent gets the output of the child, as a parent in the same file does.
/// Twin of the Postgres
/// `an_awaited_cross_shard_child_with_a_live_detached_grandchild_delivers_its_output`.
#[tokio::test]
async fn an_awaited_cross_slot_child_with_a_live_detached_grandchild_delivers_its_output() {
    let trip = round_trip("slot_detaching_echo", |_, _| {}).await;
    assert_eq!(trip.state, "COMPLETED");
    assert!(
        matches!(
            &trip.event,
            WorkflowEvent::ChildWorkflowCompleted { output, .. } if *output == json!({ "done": 1 })
        ),
        "{:?}",
        trip.event
    );
    assert_eq!(trip.parent_output, json!({ "done": 1 }));
}

/// A child in another slot file that fails, and whose close cascades,
/// keeps its typed failure on the way to its parent.
#[tokio::test]
async fn a_failed_cross_slot_child_with_a_cascade_keeps_its_typed_failure() {
    let trip = round_trip("slot_detaching_failure", |_, _| {}).await;
    assert_eq!(trip.state, "FAILED");
    let WorkflowEvent::ChildWorkflowFailed {
        error,
        error_type,
        details,
        non_retryable,
        ..
    } = &trip.event
    else {
        panic!("the parent gets a failure: {:?}", trip.event);
    };
    assert_eq!(error, "issuer declined");
    assert_eq!(error_type.as_deref(), Some("ValidationRejected"));
    assert_eq!(details.as_ref(), Some(&json!({ "code": 51 })));
    assert_eq!(*non_retryable, Some(true));
}

/// A child in another slot file that a cancel ends, and whose close
/// cascades, gives its parent the cancel reason.
#[tokio::test]
async fn a_cancelled_cross_slot_child_with_a_cascade_keeps_its_reason() {
    let trip = round_trip("slot_detaching_waiter", |target, child| {
        target.cancel(child, "operator stop").unwrap();
    })
    .await;
    assert_eq!(trip.state, "CANCELLED");
    assert!(
        matches!(
            &trip.event,
            WorkflowEvent::ChildWorkflowFailed { error, .. }
                if error == "child workflow cancelled: operator stop"
        ),
        "{:?}",
        trip.event
    );
    assert_eq!(
        trip.parent_output["child_failed"]
            .as_str()
            .map(|text| text.contains("operator stop")),
        Some(true),
        "{}",
        trip.parent_output
    );
}

/// A child in another slot file that a terminate ends, and whose close
/// cascades, gives its parent the terminate reason.
#[tokio::test]
async fn a_terminated_cross_slot_child_with_a_cascade_keeps_its_reason() {
    let trip = round_trip("slot_detaching_waiter", |target, child| {
        target.terminate(child, "operator stop").unwrap();
    })
    .await;
    assert_eq!(trip.state, "TERMINATED");
    assert!(
        matches!(
            &trip.event,
            WorkflowEvent::ChildWorkflowFailed { error, .. }
                if error == "child workflow terminated: operator stop"
        ),
        "{:?}",
        trip.event
    );
}

/// An erasure of a parent cannot reach a child in another slot file. It
/// names the child as a failure, as a Postgres erasure with no pool for the
/// target shard does. It never reports the child as erased or clean.
#[tokio::test]
async fn an_erasure_names_a_child_in_another_slot_file_as_a_failure() {
    let (_dir, path) = temp_db();
    let mut rt = claimed(&path);
    rt.set_shard_router(Some(fleet_router()));
    rt.set_fleet_occupancy(Some(Arc::new(NobodyElse(fleet_router()))));
    let parent = rt.start_workflow("slot_pinned_parent", json!(1)).unwrap();
    drive(&mut rt, parent).await;
    let child = child_of(&rt, parent).expect("the parent records its child");
    rt.terminate(parent, "operator stop").unwrap();
    assert_replays(
        "terminated parent of a cross-slot child",
        rt.load_history(parent).unwrap(),
        "slot_pinned_parent",
    )
    .await;

    let outcome = rt.erase_workflow_payloads(parent, "DSR-1").unwrap();
    assert!(outcome.execution_row_scrubbed, "{outcome:?}");
    assert!(outcome.children.is_empty(), "{outcome:?}");
    let failure = outcome
        .failures
        .iter()
        .find(|failure| failure.execution_id == child.to_string())
        .unwrap_or_else(|| panic!("the child is a failure: {outcome:?}"));
    assert!(
        failure.reason.contains("child is on shard 0"),
        "{}",
        failure.reason
    );
    assert_eq!(
        cross_slot_rows(&path),
        vec![(child.to_string(), 0, "PENDING_START".to_owned())],
        "the relay still needs the row"
    );
}

/// A parent in the file of [`SLOT`], and its `slot_echo` child in the file
/// of slot 0.
struct CrossSlotPair {
    _dirs: (tempfile::TempDir, tempfile::TempDir),
    /// The path of the parent file.
    path: std::path::PathBuf,
    /// The runtime of the parent file.
    parent_file: SqliteRuntime,
    /// The runtime of the child file.
    child_file: SqliteRuntime,
    parent: ExecutionId,
    child: ExecutionId,
}

/// Start `slot_pinned_parent`, create its child in the file of slot 0, and
/// drive the child to its end.
///
/// With `deliver`, the result of the child reaches the parent, so the relay
/// deletes its row. Without it, an operator terminates the parent, and the
/// row stays.
async fn cross_slot_pair(deliver: bool) -> CrossSlotPair {
    let (dir, path) = temp_db();
    let mut rt = claimed(&path);
    rt.set_shard_router(Some(fleet_router()));
    rt.set_fleet_occupancy(Some(Arc::new(NobodyElse(fleet_router()))));
    let parent = rt.start_workflow("slot_pinned_parent", json!(7)).unwrap();
    drive(&mut rt, parent).await;
    let child = child_of(&rt, parent).expect("the parent records its child");
    let row = rt.next_cross_slot_children(8).unwrap().remove(0);
    let (target_dir, target_path) = temp_db();
    let mut target = runtime(&target_path);
    target.claim_shard(ShardId::new(0), "slot-00000").unwrap();
    let start = InboxOp::StartChild {
        target: row.child,
        parent: row.parent,
        workflow_name: row.workflow_name.clone(),
        parent_close_policy: None,
        spec: Box::new(row.spec.clone().expect("a pending row holds its spec")),
        cancel_reason: None,
    };
    target.run_inbox_op(&start).unwrap();
    rt.cross_slot_child_started(child).unwrap();
    target.run_until_idle().await.unwrap();
    if deliver {
        let observed = target
            .run_inbox_op(&InboxOp::ObserveChild { target: child })
            .unwrap();
        let InboxOutcome::Child(ChildAnswer::Settled { event, .. }) = observed else {
            panic!("the child is terminal: {observed:?}");
        };
        assert!(rt.deliver_cross_slot_child(child, parent, &event).unwrap());
        let state = drive(&mut rt, parent).await;
        assert!(matches!(state, RunState::Completed(_)), "{state:?}");
        assert_eq!(
            cross_slot_rows(&path),
            Vec::new(),
            "the claim deletes the row"
        );
    } else {
        rt.terminate(parent, "operator stop").unwrap();
        assert_eq!(cross_slot_rows(&path).len(), 1, "the row stays");
    }
    CrossSlotPair {
        _dirs: (dir, target_dir),
        path,
        parent_file: rt,
        child_file: target,
        parent,
        child,
    }
}

/// The input of the start event of `exec` in the file of `rt`.
fn started_input(rt: &SqliteRuntime, exec: ExecutionId) -> Value {
    rt.load_history(exec)
        .unwrap()
        .iter()
        .find_map(|event| match event {
            WorkflowEvent::WorkflowStarted { input, .. } => Some(input.clone()),
            _ => None,
        })
        .expect("the run has a start event")
}

/// Erase `pair.parent` in its file, then each listed child in the child
/// file, as the erase route of a fleet does. Returns the merged outcome.
fn erase_across_files(pair: &mut CrossSlotPair) -> autumn_harvest::erase::EraseOutcome {
    let (mut outcome, elsewhere) = pair
        .parent_file
        .erase_workflow_payloads_in_fleet(pair.parent, "DSR-2")
        .unwrap();
    assert_eq!(
        elsewhere
            .children
            .iter()
            .map(|entry| (entry.child.child, entry.child.target_shard))
            .collect::<Vec<_>>(),
        vec![(pair.child, 0)],
        "the erasure lists the child in the file of slot 0"
    );
    for entry in &elsewhere.children {
        let (cascade, more) = pair.child_file.erase_cross_slot_child(entry).unwrap();
        assert!(more.is_empty(), "{more:?}");
        let (erased, gone) = cascade.relay_answer(&pair.child.to_string());
        pair.parent_file
            .scrub_cross_slot_child_spec((entry.parent, entry.child.child), erased, gone)
            .unwrap();
        entry.attach(&mut outcome, cascade);
    }
    outcome
}

/// An erasure of a parent with no fleet cannot reach a child in another
/// slot file. A child whose result reached the parent has no relay row
/// left. The history of the parent still names it, so the erasure reports
/// it as a failure and never omits it.
#[tokio::test]
async fn an_erasure_without_a_fleet_names_a_delivered_cross_slot_child() {
    let mut pair = cross_slot_pair(true).await;
    let outcome = pair
        .parent_file
        .erase_workflow_payloads(pair.parent, "DSR-1")
        .unwrap();
    let failure = outcome
        .failures
        .iter()
        .find(|failure| failure.execution_id == pair.child.to_string())
        .unwrap_or_else(|| panic!("the delivered child is a failure: {outcome:?}"));
    assert!(
        failure.reason.contains("child is on shard 0"),
        "{}",
        failure.reason
    );
    assert_eq!(started_input(&pair.child_file, pair.child), json!(7));
}

/// A child in another slot file whose result reached its parent is erased
/// with its parent. The parent history is the durable link, so the delete
/// of the relay row loses no child.
#[tokio::test]
async fn an_erasure_reaches_a_delivered_cross_slot_child() {
    let mut pair = cross_slot_pair(true).await;
    let outcome = erase_across_files(&mut pair);
    assert!(outcome.failures.is_empty(), "{outcome:?}");
    assert_eq!(
        outcome
            .children
            .iter()
            .map(|child| child.execution_id.clone())
            .collect::<Vec<_>>(),
        vec![pair.child.to_string()],
        "{outcome:?}"
    );
    assert_eq!(
        started_input(&pair.child_file, pair.child),
        json!({ "_harvest_erased": true })
    );
}

/// A purge of the parent after the delivery removes its history. The purge
/// keeps the child as a link of the summary, so the erasure still lists the
/// child in its own file. Twin of the Postgres
/// `erasing_a_purged_parent_reaches_a_delivered_cross_shard_child`.
#[tokio::test]
async fn an_erasure_of_a_purged_parent_reaches_a_delivered_cross_slot_child() {
    let mut pair = cross_slot_pair(true).await;
    let policy = autumn_harvest_sqlite::PurgePolicy::new()
        .max_age(Duration::from_secs(3600))
        .summary(autumn_harvest::retention::SummaryPolicy::for_days(30));
    let purged = pair
        .parent_file
        .purge_with_as_of(
            jiff::Timestamp::now() + jiff::SignedDuration::from_hours(2),
            &policy,
        )
        .unwrap();
    assert_eq!(purged.summarized, 1, "{purged:?}");
    assert!(
        matches!(
            pair.parent_file.load_history(pair.parent),
            Err(SqliteError::ExecutionNotFound(_))
        ),
        "the purge removes the parent and its history"
    );

    let outcome = erase_across_files(&mut pair);

    assert!(outcome.summary_scrubbed, "{outcome:?}");
    assert!(outcome.failures.is_empty(), "{outcome:?}");
    assert_eq!(
        outcome
            .children
            .iter()
            .map(|child| child.execution_id.clone())
            .collect::<Vec<_>>(),
        vec![pair.child.to_string()],
        "{outcome:?}"
    );
    assert_eq!(
        started_input(&pair.child_file, pair.child),
        json!({ "_harvest_erased": true })
    );
}

/// The summary GC removes the links of the summary with it.
#[tokio::test]
async fn the_summary_gc_removes_the_child_links_of_a_summary() {
    let mut pair = cross_slot_pair(true).await;
    let policy = autumn_harvest_sqlite::PurgePolicy::new()
        .max_age(Duration::from_secs(3600))
        .summary(autumn_harvest::retention::SummaryPolicy::for_days(30));
    pair.parent_file
        .purge_with_as_of(
            jiff::Timestamp::now() + jiff::SignedDuration::from_hours(2),
            &policy,
        )
        .unwrap();
    let links = |path: &std::path::Path| -> Vec<String> {
        let conn = rusqlite::Connection::open(path).unwrap();
        let mut stmt = conn
            .prepare("SELECT child_exec_id FROM harvest_summary_child_links ORDER BY child_exec_id")
            .unwrap();
        stmt.query_map([], |r| r.get(0))
            .unwrap()
            .collect::<Result<_, _>>()
            .unwrap()
    };
    assert_eq!(links(&pair.path), vec![pair.child.to_string()]);

    rusqlite::Connection::open(&pair.path)
        .unwrap()
        .execute(
            "DELETE FROM harvest_execution_summaries WHERE exec_id = ?1",
            [pair.parent.to_string()],
        )
        .unwrap();

    assert_eq!(links(&pair.path), Vec::<String>::new());
}

/// A child in another slot file whose result never reached its parent is
/// erased with its parent too. Its relay row names it.
#[tokio::test]
async fn an_erasure_reaches_an_undelivered_cross_slot_child() {
    let mut pair = cross_slot_pair(false).await;
    let outcome = erase_across_files(&mut pair);
    assert!(outcome.failures.is_empty(), "{outcome:?}");
    assert_eq!(outcome.children.len(), 1, "{outcome:?}");
    assert_eq!(
        started_input(&pair.child_file, pair.child),
        json!({ "_harvest_erased": true })
    );
    assert_eq!(
        cross_slot_rows(&pair.path).len(),
        1,
        "the relay keeps its row"
    );
    let spec = relay_spec(&pair.path, pair.child);
    assert_eq!(
        spec["input"],
        json!({ "_harvest_erased": true }),
        "the relay copy of the input goes with the child: {spec}"
    );
    assert_eq!(spec["context_headers"], Value::Null, "{spec}");
}

/// A relay scrub reaches the file of the parent. A file that holds no run
/// of the parent is the wrong file, so the scrub there is an error, not a
/// silent `false`. The right file then tombstones the copy.
#[tokio::test]
async fn a_relay_scrub_in_a_file_without_the_parent_is_an_error() {
    let mut pair = cross_slot_pair(false).await;
    let (_, elsewhere) = pair
        .parent_file
        .erase_workflow_payloads_in_fleet(pair.parent, "DSR-9")
        .unwrap();
    let entry = &elsewhere.children[0];
    let (cascade, _) = pair.child_file.erase_cross_slot_child(entry).unwrap();
    let (erased, gone) = cascade.relay_answer(&pair.child.to_string());
    assert!(erased, "{cascade:?}");

    let wrong =
        pair.child_file
            .scrub_cross_slot_child_spec((pair.parent, pair.child), erased, gone);

    assert!(
        matches!(wrong, Err(SqliteError::ExecutionNotFound(exec)) if exec == pair.parent),
        "{wrong:?}"
    );
    assert_eq!(relay_spec(&pair.path, pair.child)["input"], json!(7));
    let right = pair
        .parent_file
        .scrub_cross_slot_child_spec((pair.parent, pair.child), erased, gone)
        .unwrap();
    assert!(right, "the file of the parent tombstones the copy");
    assert_eq!(
        relay_spec(&pair.path, pair.child)["input"],
        json!({ "_harvest_erased": true })
    );
}

/// The relay copy of the spec of `child` in the file at `path`, as stored.
fn relay_spec(path: &std::path::Path, child: ExecutionId) -> Value {
    let raw = rusqlite::Connection::open(path).unwrap();
    let spec: String = raw
        .query_row(
            "SELECT child_spec FROM harvest_cross_shard_children WHERE child_exec_id = ?1",
            [child.to_string()],
            |row| row.get(0),
        )
        .unwrap();
    serde_json::from_str(&spec).unwrap()
}

/// A lone file mints `UNENCODED` ids, and its children live in the file
/// too. Retention collected the child first. The erasure with no fleet
/// still completes, because the child was never in another file. Twin of
/// the Postgres
/// `erasing_an_unencoded_parent_needs_no_pool_for_a_collected_local_child`.
#[tokio::test]
async fn an_erasure_of_a_lone_file_needs_no_fleet_for_a_collected_child() {
    let (_dir, path) = temp_db();
    let mut rt = runtime(&path);
    let parent = rt.start_workflow("slot_parent", json!(3)).unwrap();
    let state = drive(&mut rt, parent).await;
    assert!(matches!(state, RunState::Completed(_)), "{state:?}");
    let child = child_of(&rt, parent).expect("the parent records its child");
    let raw = rusqlite::Connection::open(&path).unwrap();
    raw.busy_timeout(Duration::from_secs(5)).unwrap();
    for table in ["harvest_executions", "harvest_execution_summaries"] {
        raw.execute(
            &format!("DELETE FROM {table} WHERE exec_id = ?1"),
            [child.to_string()],
        )
        .unwrap();
    }

    let outcome = rt.erase_workflow_payloads(parent, "DSR-6").unwrap();

    assert!(outcome.failures.is_empty(), "{outcome:?}");
}

/// A reset and a fork copy the history of their source, with the start
/// event of each child, byte for byte. That child names the source as its
/// parent. So an erasure of the copy leaves the child, as it leaves the
/// source. Twin of the Postgres
/// `erasing_a_copied_history_leaves_the_child_of_its_source`.
#[tokio::test]
async fn an_erasure_of_a_copied_history_leaves_the_cross_slot_child_of_its_source() {
    let mut pair = cross_slot_pair(true).await;
    let copy = pair
        .parent_file
        .start_workflow("slot_echo", json!("copy"))
        .unwrap();
    let state = drive(&mut pair.parent_file, copy).await;
    assert!(matches!(state, RunState::Completed(_)), "{state:?}");
    let raw = rusqlite::Connection::open(&pair.path).unwrap();
    raw.busy_timeout(Duration::from_secs(5)).unwrap();
    raw.execute(
        "INSERT INTO harvest_events (exec_id, seq, event_json, recorded_at) \
         SELECT ?1, (SELECT max(seq) FROM harvest_events WHERE exec_id = ?1) + seq, \
                event_json, recorded_at \
         FROM harvest_events \
         WHERE exec_id = ?2 AND json_extract(event_json, '$.type') = 'ChildWorkflowStarted'",
        [copy.to_string(), pair.parent.to_string()],
    )
    .unwrap();
    assert_eq!(
        child_of(&pair.parent_file, copy),
        Some(pair.child),
        "the copy names the child of the source"
    );

    let (mut outcome, elsewhere) = pair
        .parent_file
        .erase_workflow_payloads_in_fleet(copy, "DSR-5")
        .unwrap();
    for entry in &elsewhere.children {
        let (cascade, more) = pair.child_file.erase_cross_slot_child(entry).unwrap();
        assert!(more.is_empty(), "{more:?}");
        entry.attach(&mut outcome, cascade);
    }

    assert!(outcome.failures.is_empty(), "{outcome:?}");
    assert!(outcome.children.is_empty(), "{outcome:?}");
    assert_eq!(
        started_input(&pair.child_file, pair.child),
        json!(7),
        "the child of the source keeps its input"
    );
}

/// A copied history names a child whose relay row belongs to the source.
/// The erasure of the copy leaves that row and its spec, so the relay can
/// still settle the child of the source.
#[tokio::test]
async fn an_erasure_of_a_copied_history_keeps_the_relay_spec_of_its_source() {
    let mut pair = cross_slot_pair(false).await;
    let copy = pair
        .parent_file
        .start_workflow("slot_echo", json!("copy"))
        .unwrap();
    let state = drive(&mut pair.parent_file, copy).await;
    assert!(matches!(state, RunState::Completed(_)), "{state:?}");
    let raw = rusqlite::Connection::open(&pair.path).unwrap();
    raw.busy_timeout(Duration::from_secs(5)).unwrap();
    raw.execute(
        "INSERT INTO harvest_events (exec_id, seq, event_json, recorded_at) \
         SELECT ?1, (SELECT max(seq) FROM harvest_events WHERE exec_id = ?1) + seq, \
                event_json, recorded_at \
         FROM harvest_events \
         WHERE exec_id = ?2 AND json_extract(event_json, '$.type') = 'ChildWorkflowStarted'",
        [copy.to_string(), pair.parent.to_string()],
    )
    .unwrap();

    let (mut outcome, elsewhere) = pair
        .parent_file
        .erase_workflow_payloads_in_fleet(copy, "DSR-7")
        .unwrap();
    for entry in &elsewhere.children {
        let (cascade, _) = pair.child_file.erase_cross_slot_child(entry).unwrap();
        let (erased, gone) = cascade.relay_answer(&entry.child.child.to_string());
        pair.parent_file
            .scrub_cross_slot_child_spec((entry.parent, entry.child.child), erased, gone)
            .unwrap();
        entry.attach(&mut outcome, cascade);
    }

    assert!(outcome.children.is_empty(), "{outcome:?}");
    assert_eq!(
        relay_spec(&pair.path, pair.child)["input"],
        json!(7),
        "the relay row of the source keeps its spec"
    );
}

/// A child that the relay has not created yet is not in its file. The
/// erasure skips it, so the caller knows to erase again later.
#[tokio::test]
async fn an_erasure_skips_a_cross_slot_child_that_its_file_does_not_hold_yet() {
    let (_dir, path) = temp_db();
    let mut rt = claimed(&path);
    rt.set_shard_router(Some(fleet_router()));
    rt.set_fleet_occupancy(Some(Arc::new(NobodyElse(fleet_router()))));
    let parent = rt.start_workflow("slot_pinned_parent", json!(1)).unwrap();
    drive(&mut rt, parent).await;
    let child = child_of(&rt, parent).expect("the parent records its child");
    rt.terminate(parent, "operator stop").unwrap();
    let (_target_dir, target_path) = temp_db();
    let mut target = runtime(&target_path);
    target.claim_shard(ShardId::new(0), "slot-00000").unwrap();

    let (mut outcome, elsewhere) = rt
        .erase_workflow_payloads_in_fleet(parent, "DSR-3")
        .unwrap();
    let entry = elsewhere.children.first().expect("the child is listed");
    let (cascade, _) = target.erase_cross_slot_child(entry).unwrap();
    entry.attach(&mut outcome, cascade);

    assert!(outcome.children.is_empty(), "{outcome:?}");
    let skip = outcome
        .skipped_children
        .iter()
        .find(|skip| skip.execution_id == child.to_string())
        .unwrap_or_else(|| panic!("the child is a skip: {outcome:?}"));
    assert_eq!(skip.state, "PENDING_START");
}

/// With no fleet, a child of another slot fails its cycle closed. The
/// parent records nothing and waits, as a Postgres worker with no pool for
/// the target shard does. Its history holds only its start, so it has no
/// decision to replay.
#[tokio::test]
async fn a_child_of_another_slot_waits_without_a_fleet() {
    let (_dir, path) = temp_db();
    let mut rt = claimed(&path);
    rt.set_shard_router(Some(fleet_router()));
    let parent = rt.start_workflow("slot_pinned_parent", json!(1)).unwrap();
    let state = drive(&mut rt, parent).await;
    assert!(
        !matches!(state, RunState::Completed(_) | RunState::Failed(_)),
        "{state:?}"
    );
    assert!(child_of(&rt, parent).is_none(), "no child starts");
    assert_eq!(run_rows(&path), 1, "the file holds the parent only");
    assert_eq!(cross_slot_rows(&path), Vec::new());
}

/// A file with no router keeps the Postgres refusal of a context with no
/// router. The parent gets the `Config` text, and the file gets no child.
#[tokio::test]
async fn a_non_default_child_placement_with_no_router_is_refused() {
    let (_dir, path) = temp_db();
    let mut rt = claimed(&path);
    let parent = rt.start_workflow("slot_placed_parent", json!(1)).unwrap();
    let state = rt.run_until_idle().await;
    assert!(state.is_ok(), "{state:?}");

    let history = rt.load_history(parent).unwrap();
    let output = history
        .iter()
        .find_map(|event| match event {
            WorkflowEvent::WorkflowCompleted { output } => Some(output.clone()),
            _ => None,
        })
        .expect("the parent completes");
    let refusal = output["refused"].as_str().unwrap_or_default();
    assert!(
        refusal.contains("requires an installed ShardRouter"),
        "{output}"
    );
    assert!(child_of(&rt, parent).is_none(), "no child starts");
    assert_eq!(run_rows(&path), 1, "the file holds the parent only");
    assert_replays(
        "refused parent",
        rt.load_history(parent).unwrap(),
        "slot_placed_parent",
    )
    .await;
}

/// An update handler gets the router of the drive, as on Postgres. So its
/// non-default placement resolves, and no refusal comes back. An update
/// commits no child on this backend, so the update does not finish, and
/// the file gets no child.
#[tokio::test]
async fn an_update_handler_keeps_the_placement_router_of_the_drive() {
    let (_dir, path) = temp_db();
    let mut rt = claimed(&path);
    rt.register_update(&slot_placed_update_info());
    rt.set_shard_router(Some(fleet_router()));
    let exec = rt.start_workflow("slot_waits", json!(1)).unwrap();
    drive(&mut rt, exec).await;

    let refused = rt.update(exec, "slot_placed_update", json!(2)).await;
    assert!(
        matches!(refused, Err(SqliteError::UpdateTimedOut { .. })),
        "{refused:?}"
    );
    assert!(child_of(&rt, exec).is_none(), "no child starts");
    assert_eq!(run_rows(&path), 1, "the file holds the run only");
    assert_eq!(cross_slot_rows(&path), Vec::new());
}

/// Each history of a claimed file replays on the core replayer.
#[tokio::test]
async fn every_slot_history_replays() {
    let (_dir, path) = temp_db();
    let mut rt = claimed(&path);
    let sites = mint_at_every_site(&mut rt).await;
    for (site, exec, workflow) in sites.all() {
        assert_replays(site, rt.load_history(exec).unwrap(), workflow).await;
    }
}

/// Counts each `record_shard_dispatched` call by its shard label.
#[derive(Default)]
struct Dispatches(Mutex<BTreeMap<u16, u64>>);

impl MetricsRecorder for Dispatches {
    fn record_shard_dispatched(&self, shard: u16) {
        *self.0.lock().unwrap().entry(shard).or_default() += 1;
    }
}

/// Each claimed task counts once, on the slot of its file. An unclaimed
/// file counts on shard 0, as the one shard of a Postgres deployment does.
/// Twin of the Postgres `a_batch_claim_counts_each_dispatched_task_on_its_shard`.
#[tokio::test]
async fn a_claim_counts_each_task_on_its_slot() {
    const PER_FILE: i64 = 6;
    let dir = tempfile::tempdir().unwrap();
    let spy = Arc::new(Dispatches::default());
    for (file, claim) in [("a", Some(4096)), ("b", Some(8192)), ("c", None)] {
        let mut rt = runtime(&dir.path().join(format!("{file}.harvest.db")));
        if let Some(raw) = claim {
            rt.claim_shard(ShardId::new(raw), &format!("slot-{raw:05}"))
                .unwrap();
        }
        rt.set_metrics(spy.clone());
        let execs: Vec<ExecutionId> = (0..PER_FILE)
            .map(|n| rt.start_workflow("slot_pinger", json!(n)).unwrap())
            .collect();
        for exec in execs {
            assert!(
                matches!(drive(&mut rt, exec).await, RunState::Completed(_)),
                "{file}"
            );
            assert_replays(file, rt.load_history(exec).unwrap(), "slot_pinger").await;
        }
    }
    let counts = spy.0.lock().unwrap().clone();
    let per_file = u64::try_from(PER_FILE).unwrap();
    assert_eq!(
        counts,
        BTreeMap::from([(0, per_file), (4096, per_file), (8192, per_file)]),
        "each claimed task counts once on its slot"
    );
}
