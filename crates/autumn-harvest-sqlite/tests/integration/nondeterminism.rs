//! The non-terminal replay-divergence block on the `SQLite` runtime.
//!
//! These tests are the twins of the Postgres `nd_block_tests.rs` suite:
//!
//! - A replay divergence blocks the run non-terminally. The history gets no
//!   `WorkflowFailed`, the run stays `RUNNING`, and the run waits a backoff.
//! - The row records the block in `nd_blocked_at`, `nd_block_reason` and
//!   `nd_block_count`, and the search attributes hold the diagnostic.
//! - A rollback to the compatible build resumes the run and clears the block.
//! - An author `Err` still fails the run, and touches no block column.
//! - Each re-block adds one to the count and doubles the backoff ceiling.
//!
//! Two runtimes on one file stand for two builds. Each one registers its own
//! body under the same workflow name. The v1 body arms a durable timer. The
//! divergent v2 body schedules an activity at the same command position.

// The `#[workflow]` macro references its input param through expansion.
#![allow(clippy::used_underscore_binding)]
// A `#[workflow]` must be `async`, even with no `.await`.
#![allow(clippy::unused_async)]

use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};

use autumn_harvest::WorkflowInfo;
use autumn_harvest::prelude::*;
use autumn_harvest::telemetry::{MetricsRecorder, WorkflowStatus};
use autumn_harvest::testing::{ReplayStatus, WorkflowReplayer};
use autumn_harvest_sqlite::{
    ActivitySpec, ExecutionFilter, ExecutionSummary, RunState, SqliteError, SqliteRuntime,
    StartOptions, Stored,
};
use jiff::{SignedDuration, Timestamp};
use serde_json::{Value, json};

/// The workflow name that every build registers.
const ND_WF: &str = "nd_wf";

/// 2026-01-01T00:00:00Z.
fn t0() -> Timestamp {
    Timestamp::from_millisecond(1_767_225_600_000).unwrap()
}

/// `t0` plus `secs` seconds.
fn at(secs: i64) -> Timestamp {
    t0() + SignedDuration::from_secs(secs)
}

/// The search attribute keys of the divergence diagnostic.
const DIAGNOSTIC_KEYS: [&str; 6] = [
    "failure_cause",
    "event_index",
    "expected",
    "actual",
    "workflow_type",
    "build_id",
];

// ── Workflow bodies ─────────────────────────────────────────────────────────

/// v1: arm a one-hour timer, then complete.
#[workflow]
async fn timer_v1(ctx: &WorkflowContext, _n: i64) -> Result<Value, String> {
    ctx.timer("t", 3600).await.map_err(|e| e.to_string())?;
    Ok(json!("v1-completed"))
}

/// v2: schedule an activity where v1 recorded the timer.
#[workflow]
async fn divergent_v2(ctx: &WorkflowContext, _n: i64) -> Result<Value, String> {
    ctx.execute_activity_raw("work", json!(1), "default")
        .await
        .map_err(|e| e.to_string())?;
    Ok(json!("v2-completed"))
}

/// v1: arm the timer, then wait for `go`.
#[workflow]
async fn timer_then_signal(ctx: &WorkflowContext, _n: i64) -> Result<Value, String> {
    ctx.timer("t", 3600).await.map_err(|e| e.to_string())?;
    let go: Value = ctx.wait_for_signal("go").await.map_err(|e| e.to_string())?;
    Ok(go)
}

/// v1: arm the timer, then continue as new. The successor completes.
#[workflow]
async fn timer_then_continue(ctx: &WorkflowContext, n: i64) -> Result<Value, String> {
    if n > 0 {
        return Ok(json!("successor-completed"));
    }
    ctx.timer("t", 3600).await.map_err(|e| e.to_string())?;
    ctx.continue_as_new(json!(1))
        .await
        .map_err(|e| e.to_string())?;
    Ok(json!("unreachable"))
}

/// v1 with a two-hour run timeout.
#[workflow(execution_timeout = "7200s")]
async fn timer_v1_bounded(ctx: &WorkflowContext, _n: i64) -> Result<Value, String> {
    ctx.timer("t", 3600).await.map_err(|e| e.to_string())?;
    Ok(json!("v1-completed"))
}

/// An author failure.
#[workflow]
async fn author_fail(ctx: &WorkflowContext, _n: i64) -> Result<Value, String> {
    let _ = ctx;
    Err("author boom".to_string())
}

/// Completes at once.
#[workflow]
async fn immediate(ctx: &WorkflowContext, _n: i64) -> Result<Value, String> {
    let _ = ctx;
    Ok(json!("done"))
}

/// Awaits the child `nd_child` and returns its output.
#[workflow]
async fn nd_parent(ctx: &WorkflowContext, _n: i64) -> Result<Value, String> {
    ctx.spawn_child_workflow_raw("nd_child", json!(0))
        .await
        .map_err(|e| e.to_string())
}

/// v1: arm the timer and run two activities in one batch.
#[workflow]
async fn trailing_v1(ctx: &WorkflowContext, _n: i64) -> Result<Value, String> {
    let (timer, a, b) = tokio::join!(
        ctx.timer("t", 3600),
        ctx.execute_activity_raw("work", json!(1), "default"),
        ctx.execute_activity_raw("work", json!(2), "default"),
    );
    timer.map_err(|e| e.to_string())?;
    a.map_err(|e| e.to_string())?;
    b.map_err(|e| e.to_string())?;
    Ok(json!("v1-completed"))
}

/// v2: the deploy deletes both activity calls and keeps the timer.
#[workflow]
async fn trailing_v2(ctx: &WorkflowContext, _n: i64) -> Result<Value, String> {
    ctx.timer("t", 3600).await.map_err(|e| e.to_string())?;
    Ok(json!("v2-completed"))
}

/// `info` registered under `name`.
fn named(name: &'static str, info: WorkflowInfo) -> WorkflowInfo {
    WorkflowInfo { name, ..info }
}

// ── Metrics ─────────────────────────────────────────────────────────────────

/// Records the calls that the block path and the terminal path make.
#[derive(Default)]
struct Spy {
    blocks: Mutex<Vec<(String, String)>>,
    detections: Mutex<Vec<String>>,
    failed_terminals: Mutex<usize>,
    signal_unhandled: Mutex<usize>,
}

impl Spy {
    fn blocks(&self) -> Vec<(String, String)> {
        self.blocks.lock().unwrap().clone()
    }

    fn detections(&self) -> usize {
        self.detections.lock().unwrap().len()
    }

    fn failed_terminals(&self) -> usize {
        *self.failed_terminals.lock().unwrap()
    }

    fn signal_unhandled(&self) -> usize {
        *self.signal_unhandled.lock().unwrap()
    }
}

impl MetricsRecorder for Spy {
    fn record_workflow_nondeterministic_block(&self, workflow_name: &str, queue: &str) {
        self.blocks
            .lock()
            .unwrap()
            .push((workflow_name.to_string(), queue.to_string()));
    }

    fn record_workflow_non_determinism(&self, workflow_name: &str, _build_id: &str) {
        self.detections
            .lock()
            .unwrap()
            .push(workflow_name.to_string());
    }

    fn record_workflow_terminal(
        &self,
        _workflow_name: &str,
        _queue: &str,
        outcome: WorkflowStatus,
    ) {
        if outcome == WorkflowStatus::Failed {
            *self.failed_terminals.lock().unwrap() += 1;
        }
    }

    fn record_signal_unhandled(&self, _workflow_name: &str, _queue: &str) {
        *self.signal_unhandled.lock().unwrap() += 1;
    }
}

// ── Helpers ─────────────────────────────────────────────────────────────────

fn temp_db() -> (tempfile::TempDir, PathBuf) {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("harvest.sqlite3");
    (dir, path)
}

/// Open a runtime on `path` with `workflows` and the `work` activity.
fn build(path: &Path, workflows: &[WorkflowInfo], spy: &Arc<Spy>) -> SqliteRuntime {
    let mut rt = SqliteRuntime::open(path).unwrap();
    for info in workflows {
        rt.register_workflow(info);
    }
    rt.register_activity_raw("work", ActivitySpec::new(1, Ok));
    rt.set_metrics(spy.clone());
    rt
}

/// The v1 build of [`ND_WF`].
fn v1(path: &Path, spy: &Arc<Spy>) -> SqliteRuntime {
    build(path, &[named(ND_WF, timer_v1_info())], spy)
}

/// The divergent v2 build of [`ND_WF`].
fn v2(path: &Path, spy: &Arc<Spy>) -> SqliteRuntime {
    build(path, &[named(ND_WF, divergent_v2_info())], spy)
}

/// The block columns, the backoff end and the search attributes of a run.
#[derive(Debug)]
struct BlockRow {
    blocked_at: Option<i64>,
    reason: Option<String>,
    count: i64,
    retry_at: Option<i64>,
    attrs: Option<Value>,
}

fn block_row(path: &Path, exec: ExecutionId) -> BlockRow {
    let raw = rusqlite::Connection::open(path).unwrap();
    raw.query_row(
        "SELECT nd_blocked_at, nd_block_reason, nd_block_count, local_retry_at, search_attrs \
         FROM harvest_executions WHERE exec_id = ?1",
        [exec.to_string()],
        |r| {
            let attrs: Option<String> = r.get(4)?;
            Ok(BlockRow {
                blocked_at: r.get(0)?,
                reason: r.get(1)?,
                count: r.get(2)?,
                retry_at: r.get(3)?,
                attrs: attrs.map(|text| serde_json::from_str(&text).unwrap()),
            })
        },
    )
    .unwrap()
}

/// The stored state of a run.
fn stored_state(path: &Path, exec: ExecutionId) -> String {
    let raw = rusqlite::Connection::open(path).unwrap();
    raw.query_row(
        "SELECT state FROM harvest_executions WHERE exec_id = ?1",
        [exec.to_string()],
        |r| r.get(0),
    )
    .unwrap()
}

/// Assert that the row holds no block and no diagnostic key.
fn assert_unblocked(row: &BlockRow) {
    assert!(
        row.blocked_at.is_none(),
        "nd_blocked_at must be NULL: {row:?}"
    );
    assert!(
        row.reason.is_none(),
        "nd_block_reason must be NULL: {row:?}"
    );
    assert_eq!(row.count, 0, "nd_block_count must be 0: {row:?}");
    if let Some(attrs) = &row.attrs {
        for key in DIAGNOSTIC_KEYS {
            assert!(
                attrs.get(key).is_none(),
                "the diagnostic key {key} must be gone: {attrs}"
            );
        }
    }
}

/// Assert that the backoff of a block at `drive` lies in `[ceiling/2, ceiling]`.
fn assert_backoff_band(row: &BlockRow, drive: Timestamp, ceiling_secs: i64) {
    let retry_at = row.retry_at.expect("a block must store its backoff end");
    let delay = retry_at - drive.as_millisecond();
    let ceiling = ceiling_secs * 1_000;
    assert!(
        (ceiling / 2..=ceiling).contains(&delay),
        "the backoff {delay} ms must lie in [{}, {ceiling}] ms",
        ceiling / 2
    );
}

/// Start [`ND_WF`] on v1 and drive it to its timer.
async fn start_on_v1(path: &Path, spy: &Arc<Spy>) -> ExecutionId {
    let mut rt = v1(path, spy);
    let exec = rt.start_workflow(ND_WF, json!(0)).unwrap();
    let state = rt.run_until_blocked_as_of(exec, t0()).await.unwrap();
    assert!(matches!(state, RunState::WaitingTimer), "{state:?}");
    exec
}

/// Drive `exec` on `rt` at `now` and expect a divergence.
async fn expect_divergence(rt: &mut SqliteRuntime, exec: ExecutionId, now: Timestamp) {
    let err = rt.run_until_blocked_as_of(exec, now).await.unwrap_err();
    assert!(
        matches!(err, SqliteError::NonDeterministic { execution_id, .. } if execution_id == exec),
        "a divergence must surface as NonDeterministic, got {err}"
    );
}

fn has_workflow_failed(history: &[WorkflowEvent]) -> bool {
    history
        .iter()
        .any(|e| matches!(e, WorkflowEvent::WorkflowFailed { .. }))
}

async fn assert_replays(info: &WorkflowInfo, history: Vec<WorkflowEvent>) {
    let report = WorkflowReplayer::new()
        .register_fn(info.name, info.handler)
        .replay_from_events(history)
        .await;
    assert!(
        matches!(report.status, ReplayStatus::ReplaySucceeded),
        "the history must replay on the core engine:\n{report}"
    );
}

// ── Tests ───────────────────────────────────────────────────────────────────

/// A divergence blocks the run. It does not fail it.
#[tokio::test]
async fn divergent_replay_blocks_instead_of_failing() {
    let (_dir, path) = temp_db();
    let spy = Arc::new(Spy::default());
    let exec = start_on_v1(&path, &spy).await;
    let before = v1(&path, &spy).load_history(exec).unwrap();

    let mut rt = v2(&path, &spy);
    expect_divergence(&mut rt, exec, at(3601)).await;

    // Non-terminal: the run stays RUNNING, and the history is unchanged.
    let after = rt.load_history(exec).unwrap();
    assert_eq!(after.len(), before.len(), "a block appends nothing");
    assert!(!has_workflow_failed(&after));
    assert_eq!(stored_state(&path, exec), "RUNNING");

    let row = block_row(&path, exec);
    assert_eq!(row.blocked_at, Some(at(3601).as_microsecond()));
    assert_eq!(row.count, 1);
    assert!(
        row.reason
            .as_deref()
            .is_some_and(|r| r.contains("non-deterministic replay")),
        "nd_block_reason must carry the divergence: {row:?}"
    );

    // The diagnostic of the divergence is in the search attributes.
    let attrs = row.attrs.clone().expect("the block stamps search_attrs");
    assert_eq!(attrs["failure_cause"], "non_determinism");
    assert_eq!(attrs["actual"], "TimerStarted");
    assert!(
        attrs["expected"]
            .as_str()
            .is_some_and(|e| e.contains("ActivityScheduled")),
        "expected must name the diverging request: {attrs}"
    );
    assert!(attrs["event_index"].is_number(), "{attrs}");
    assert_eq!(attrs["workflow_type"], ND_WF);

    // The run waits a backoff of 2.5 s to 5 s.
    assert_backoff_band(&row, at(3601), 5);

    // Both counters fire once, and no terminal counter fires.
    assert_eq!(
        spy.blocks(),
        vec![(ND_WF.to_string(), "default".to_string())]
    );
    assert_eq!(spy.detections(), 1);
    assert_eq!(spy.failed_terminals(), 0);
}

/// A drive inside the backoff runs no cycle. The run waits for the backoff.
#[tokio::test]
async fn a_blocked_run_waits_for_its_backoff() {
    let (_dir, path) = temp_db();
    let spy = Arc::new(Spy::default());
    let exec = start_on_v1(&path, &spy).await;
    let mut rt = v2(&path, &spy);
    expect_divergence(&mut rt, exec, at(3601)).await;
    let retry_at = block_row(&path, exec).retry_at.unwrap();

    // Before the backoff ends, the drive waits and the body does not run.
    let early = Timestamp::from_millisecond(retry_at - 1).unwrap();
    let state = rt.run_until_blocked_as_of(exec, early).await.unwrap();
    assert!(matches!(state, RunState::WaitingTimer), "{state:?}");
    assert_eq!(block_row(&path, exec).count, 1);
    assert_eq!(spy.detections(), 1, "the body must not run in the backoff");

    // A fleet pass inside the backoff reports no error and no progress.
    assert!(!rt.poll_once_as_of(early).await.unwrap());

    // The next wake of the file is the end of the backoff.
    assert_eq!(rt.next_wake_at().unwrap(), Some(retry_at));
}

/// A rollback resumes the run, which completes with no data loss. The
/// block and its diagnostic are gone.
#[tokio::test]
async fn blocked_execution_resumes_after_rollback() {
    let (_dir, path) = temp_db();
    let spy = Arc::new(Spy::default());
    let exec = start_on_v1(&path, &spy).await;
    expect_divergence(&mut v2(&path, &spy), exec, at(3601)).await;
    let retry_at = block_row(&path, exec).retry_at.unwrap();

    // The rollback: v1 is back. It drives once the backoff ends.
    let mut rt = v1(&path, &spy);
    let resumed = Timestamp::from_millisecond(retry_at).unwrap();
    let state = rt.run_until_blocked_as_of(exec, resumed).await.unwrap();
    assert!(
        matches!(&state, RunState::Completed(v) if *v == json!("v1-completed")),
        "{state:?}"
    );

    let history = rt.load_history(exec).unwrap();
    assert!(!has_workflow_failed(&history));
    assert!(
        history
            .iter()
            .any(|e| matches!(e, WorkflowEvent::WorkflowCompleted { .. }))
    );
    assert_unblocked(&block_row(&path, exec));
    assert_replays(&named(ND_WF, timer_v1_info()), history).await;
}

/// A recovered cycle that suspends clears the block in its own write.
#[tokio::test]
async fn a_recovered_cycle_that_suspends_clears_the_block() {
    let (_dir, path) = temp_db();
    let spy = Arc::new(Spy::default());
    let v1_info = named(ND_WF, timer_then_signal_info());
    let exec = {
        let mut rt = build(&path, std::slice::from_ref(&v1_info), &spy);
        let exec = rt.start_workflow(ND_WF, json!(0)).unwrap();
        rt.run_until_blocked_as_of(exec, t0()).await.unwrap();
        exec
    };
    expect_divergence(&mut v2(&path, &spy), exec, at(3601)).await;
    let retry_at = block_row(&path, exec).retry_at.unwrap();

    let mut rt = build(&path, std::slice::from_ref(&v1_info), &spy);
    let resumed = Timestamp::from_millisecond(retry_at).unwrap();
    let state = rt.run_until_blocked_as_of(exec, resumed).await.unwrap();
    assert!(matches!(state, RunState::WaitingSignal(_)), "{state:?}");
    assert_unblocked(&block_row(&path, exec));

    rt.send_signal_as_of(exec, "go", json!("went"), resumed)
        .unwrap();
    let state = rt.run_until_blocked_as_of(exec, resumed).await.unwrap();
    assert!(matches!(state, RunState::Completed(_)), "{state:?}");
    assert_replays(&v1_info, rt.load_history(exec).unwrap()).await;
}

/// An author `Err` still fails the run, and leaves the block columns alone.
#[tokio::test]
async fn author_error_still_fails_terminally() {
    let (_dir, path) = temp_db();
    let spy = Arc::new(Spy::default());
    let info = author_fail_info();
    let mut rt = build(&path, std::slice::from_ref(&info), &spy);
    let exec = rt.start_workflow(info.name, json!(0)).unwrap();
    let state = rt.run_until_blocked_as_of(exec, t0()).await.unwrap();
    assert!(matches!(state, RunState::Failed(_)), "{state:?}");

    let history = rt.load_history(exec).unwrap();
    assert!(has_workflow_failed(&history));
    let row = block_row(&path, exec);
    assert!(row.blocked_at.is_none() && row.reason.is_none() && row.count == 0);
    assert_eq!(spy.blocks(), Vec::new());
    assert_eq!(spy.failed_terminals(), 1);
    assert_replays(&info, history).await;
}

/// A blocked child does not notify its parent. After a rollback the child
/// completes, and so does the parent.
#[tokio::test]
async fn blocked_child_does_not_notify_parent() {
    let (_dir, path) = temp_db();
    let spy = Arc::new(Spy::default());
    let child_v1 = named("nd_child", timer_v1_info());
    let child_v2 = named("nd_child", divergent_v2_info());

    let mut rt = build(&path, &[nd_parent_info(), child_v1.clone()], &spy);
    let parent = rt.start_workflow("nd_parent", json!(0)).unwrap();
    let state = rt.run_until_blocked_as_of(parent, t0()).await.unwrap();
    assert!(matches!(state, RunState::WaitingWorkflow(_)), "{state:?}");
    let RunState::WaitingWorkflow(child) = state else {
        unreachable!()
    };
    drop(rt);

    // The divergent deploy changes the child only.
    let mut rt = build(&path, &[nd_parent_info(), child_v2], &spy);
    let err = rt
        .run_until_blocked_as_of(parent, at(3601))
        .await
        .unwrap_err();
    assert!(
        matches!(err, SqliteError::NonDeterministic { execution_id, .. } if execution_id == child),
        "the child must block: {err}"
    );
    assert_eq!(stored_state(&path, child), "RUNNING");
    assert_eq!(stored_state(&path, parent), "RUNNING");
    assert_eq!(block_row(&path, child).count, 1);
    assert_eq!(block_row(&path, parent).count, 0);
    let parent_history = rt.load_history(parent).unwrap();
    assert!(
        !parent_history
            .iter()
            .any(|e| matches!(e, WorkflowEvent::ChildWorkflowFailed { .. })),
        "a blocked child must not fail its parent"
    );
    let retry_at = block_row(&path, child).retry_at.unwrap();
    drop(rt);

    // The rollback: the child completes, then the parent.
    let mut rt = build(&path, &[nd_parent_info(), child_v1.clone()], &spy);
    let resumed = Timestamp::from_millisecond(retry_at).unwrap();
    let state = rt.run_until_blocked_as_of(parent, resumed).await.unwrap();
    assert!(
        matches!(&state, RunState::Completed(v) if *v == json!("v1-completed")),
        "{state:?}"
    );
    assert_eq!(stored_state(&path, child), "COMPLETED");
    assert_unblocked(&block_row(&path, child));
    assert_replays(&nd_parent_info(), rt.load_history(parent).unwrap()).await;
    assert_replays(&child_v1, rt.load_history(child).unwrap()).await;
}

/// A re-block adds one to the count, and the backoff ceiling doubles.
#[tokio::test]
async fn reblock_increments_count_and_grows_backoff() {
    let (_dir, path) = temp_db();
    let spy = Arc::new(Spy::default());
    let exec = start_on_v1(&path, &spy).await;
    let mut rt = v2(&path, &spy);

    expect_divergence(&mut rt, exec, at(3601)).await;
    let first = block_row(&path, exec);
    assert_eq!(first.count, 1);
    assert_backoff_band(&first, at(3601), 5);

    // The still-divergent build drives again once the backoff ends.
    let second_drive = Timestamp::from_millisecond(first.retry_at.unwrap()).unwrap();
    expect_divergence(&mut rt, exec, second_drive).await;
    let second = block_row(&path, exec);
    assert_eq!(second.count, 2);
    assert_eq!(second.blocked_at, Some(second_drive.as_microsecond()));
    assert_backoff_band(&second, second_drive, 10);

    assert_eq!(stored_state(&path, exec), "RUNNING");
    assert_eq!(spy.blocks().len(), 2);
    assert_eq!(spy.failed_terminals(), 0, "a re-block never fails the run");
}

/// A recovered cycle that continues as new clears the block first. The
/// successor does not inherit the diagnostic.
#[tokio::test]
async fn continue_as_new_successor_does_not_inherit_stale_nd_search_attrs() {
    let (_dir, path) = temp_db();
    let spy = Arc::new(Spy::default());
    let v1_info = named(ND_WF, timer_then_continue_info());
    let exec = {
        let mut rt = build(&path, std::slice::from_ref(&v1_info), &spy);
        let exec = rt.start_workflow(ND_WF, json!(0)).unwrap();
        rt.run_until_blocked_as_of(exec, t0()).await.unwrap();
        exec
    };
    expect_divergence(&mut v2(&path, &spy), exec, at(3601)).await;
    assert!(block_row(&path, exec).attrs.is_some());
    let retry_at = block_row(&path, exec).retry_at.unwrap();

    let mut rt = build(&path, std::slice::from_ref(&v1_info), &spy);
    let resumed = Timestamp::from_millisecond(retry_at).unwrap();
    let state = rt.run_until_blocked_as_of(exec, resumed).await.unwrap();
    let RunState::ContinuedAsNew(successor) = state else {
        panic!("the recovered cycle must continue as new: {state:?}");
    };
    assert_unblocked(&block_row(&path, exec));
    assert_unblocked(&block_row(&path, successor));
}

/// A completion of a run that never blocked leaves its search attributes
/// alone, even a key that the diagnostic also uses.
#[tokio::test]
async fn completion_never_touches_search_attrs_on_a_row_that_was_never_nd_blocked() {
    let (_dir, path) = temp_db();
    let spy = Arc::new(Spy::default());
    let info = immediate_info();
    let mut rt = build(&path, std::slice::from_ref(&info), &spy);
    let exec = rt.start_workflow(info.name, json!(0)).unwrap();
    // A legacy row: a business attribute under a name that the diagnostic
    // now reserves. Raw SQL writes it, as an old write would.
    rusqlite::Connection::open(&path)
        .unwrap()
        .execute(
            "UPDATE harvest_executions SET search_attrs = ?2 WHERE exec_id = ?1",
            rusqlite::params![
                exec.to_string(),
                json!({"build_id": "legacy-user-value", "tenant": "acme"}).to_string()
            ],
        )
        .unwrap();

    let state = rt.run_until_blocked_as_of(exec, t0()).await.unwrap();
    assert!(matches!(state, RunState::Completed(_)), "{state:?}");
    let attrs = block_row(&path, exec)
        .attrs
        .expect("the attributes survive");
    assert_eq!(
        attrs,
        json!({"build_id": "legacy-user-value", "tenant": "acme"})
    );
}

/// A blocked cycle never reaches the terminal step, so it records no
/// `harvest.signal.unhandled`.
#[tokio::test]
async fn nd_blocked_cycle_does_not_emit_signal_unhandled() {
    let (_dir, path) = temp_db();
    let spy = Arc::new(Spy::default());
    let exec = start_on_v1(&path, &spy).await;
    expect_divergence(&mut v2(&path, &spy), exec, at(3601)).await;

    assert_eq!(block_row(&path, exec).count, 1);
    assert_eq!(spy.blocks().len(), 1);
    assert_eq!(spy.signal_unhandled(), 0);
    assert_eq!(spy.failed_terminals(), 0);
}

/// A deploy that deletes the last two activity calls returns `Ok` with two
/// recorded commands left. The run blocks. It does not complete.
#[tokio::test]
async fn trailing_activity_drift_blocks_instead_of_completing() {
    let (_dir, path) = temp_db();
    let spy = Arc::new(Spy::default());
    let v1_info = named(ND_WF, trailing_v1_info());
    let exec = {
        let mut rt = build(&path, std::slice::from_ref(&v1_info), &spy);
        let exec = rt.start_workflow(ND_WF, json!(0)).unwrap();
        let state = rt.run_until_blocked_as_of(exec, t0()).await.unwrap();
        assert!(matches!(state, RunState::WaitingTimer), "{state:?}");
        exec
    };
    let history = v1(&path, &spy).load_history(exec).unwrap();
    let scheduled = history
        .iter()
        .filter(|e| matches!(e, WorkflowEvent::ActivityScheduled { .. }))
        .count();
    assert_eq!(scheduled, 2, "{history:?}");

    let mut rt = build(&path, &[named(ND_WF, trailing_v2_info())], &spy);
    expect_divergence(&mut rt, exec, at(3601)).await;
    assert_eq!(stored_state(&path, exec), "RUNNING");
    let after = rt.load_history(exec).unwrap();
    assert!(
        !after
            .iter()
            .any(|e| matches!(e, WorkflowEvent::WorkflowCompleted { .. })),
        "a drifted run must not complete"
    );
    let row = block_row(&path, exec);
    assert_eq!(row.count, 1);
    let attrs = row.attrs.expect("the block stamps search_attrs");
    assert_eq!(attrs["failure_cause"], "non_determinism");
    assert_eq!(spy.blocks().len(), 1);
}

/// A run timeout seals a blocked run `TIMED_OUT` and clears the block, as
/// the Postgres timeout writer does.
#[tokio::test]
async fn a_timed_out_seal_clears_the_block() {
    let (_dir, path) = temp_db();
    let spy = Arc::new(Spy::default());
    let bounded = named(ND_WF, timer_v1_bounded_info());
    let exec = {
        let mut rt = build(&path, std::slice::from_ref(&bounded), &spy);
        let exec = rt.start_workflow(ND_WF, json!(0)).unwrap();
        rt.run_until_blocked_as_of(exec, t0()).await.unwrap();
        exec
    };
    let mut rt = v2(&path, &spy);
    expect_divergence(&mut rt, exec, at(3601)).await;
    assert_eq!(block_row(&path, exec).count, 1);

    // The start anchors the deadline at the wall clock.
    let past_deadline = Timestamp::now() + SignedDuration::from_secs(7201);
    let state = rt
        .run_until_blocked_as_of(exec, past_deadline)
        .await
        .unwrap();
    assert!(matches!(state, RunState::TimedOut(_)), "{state:?}");
    assert_unblocked(&block_row(&path, exec));
}

/// A cancel and a terminate end a blocked run and keep its block columns.
/// The Postgres cancel and terminate keep them too. Each read of the marker
/// filters on a live state, so a stale marker on an ended run is not seen.
#[tokio::test]
async fn a_cancel_and_a_terminate_keep_the_stale_marker() {
    let (_dir, path) = temp_db();
    let spy = Arc::new(Spy::default());

    // A cancel in the backoff ends the run at its next drive.
    let cancelled = start_on_v1(&path, &spy).await;
    let mut rt = v2(&path, &spy);
    expect_divergence(&mut rt, cancelled, at(3601)).await;
    rt.cancel(cancelled, "operator").unwrap();
    let state = rt
        .run_until_blocked_as_of(cancelled, at(3602))
        .await
        .unwrap();
    assert!(matches!(state, RunState::Cancelled(_)), "{state:?}");
    assert_eq!(block_row(&path, cancelled).count, 1);
    assert!(!has_workflow_failed(&rt.load_history(cancelled).unwrap()));
    drop(rt);

    // A terminate ends the run at once.
    let terminated = start_on_v1(&path, &spy).await;
    let mut rt = v2(&path, &spy);
    expect_divergence(&mut rt, terminated, at(3601)).await;
    rt.terminate(terminated, "operator").unwrap();
    assert_eq!(stored_state(&path, terminated), "TERMINATED");
    assert_eq!(block_row(&path, terminated).count, 1);
}

/// The list filter `nd_blocked` keeps the `RUNNING` runs that a divergence
/// blocks, as the Postgres list filter does. A healthy run and an ended run
/// with a stale marker stay out. The summary and the describe carry the three
/// block columns.
#[tokio::test]
async fn the_list_filter_keeps_only_the_live_blocked_runs() {
    let (_dir, path) = temp_db();
    let spy = Arc::new(Spy::default());
    let blocked = start_on_v1(&path, &spy).await;
    let stale = start_on_v1(&path, &spy).await;
    let healthy = start_on_v1(&path, &spy).await;
    let mut rt = v2(&path, &spy);
    expect_divergence(&mut rt, blocked, at(3601)).await;
    expect_divergence(&mut rt, stale, at(3601)).await;
    rt.terminate(stale, "operator").unwrap();

    let page = rt
        .list_executions(&ExecutionFilter::new().nd_blocked())
        .unwrap();
    let ids: Vec<_> = page
        .executions
        .iter()
        .filter_map(ExecutionSummary::execution_id)
        .collect();
    assert_eq!(ids, vec![blocked]);
    let row = &page.executions[0];
    assert_eq!(row.nd_blocked_at, Stored::Value(at(3601)));
    assert_eq!(row.nd_block_count, Stored::Value(1));
    assert!(
        row.nd_block_reason
            .value()
            .is_some_and(|r| r.contains("non-deterministic replay")),
        "{row:?}"
    );

    let all = rt.list_executions(&ExecutionFilter::new()).unwrap();
    assert_eq!(all.executions.len(), 3);
    let clean = rt.describe(healthy).unwrap();
    assert_eq!(clean.summary.nd_blocked_at, Stored::Null);
    assert_eq!(clean.summary.nd_block_reason, Stored::Null);
    assert_eq!(clean.summary.nd_block_count, Stored::Value(0));
    let ended = rt.describe(stale).unwrap();
    assert_eq!(ended.summary.nd_block_count, Stored::Value(1));
}

/// A block counts on the queue of its run, as the Postgres worker labels it
/// with the queue of its workflow task.
#[tokio::test]
async fn a_block_names_the_queue_of_its_run() {
    let (_dir, path) = temp_db();
    let spy = Arc::new(Spy::default());
    let exec = {
        let mut rt = v1(&path, &spy);
        let exec = rt
            .start_workflow_with_options(ND_WF, json!(0), StartOptions::new().queue("bulk"))
            .unwrap()
            .exec_id;
        let state = rt.run_until_blocked_as_of(exec, t0()).await.unwrap();
        assert!(matches!(state, RunState::WaitingTimer), "{state:?}");
        exec
    };
    let mut rt = v2(&path, &spy);
    expect_divergence(&mut rt, exec, at(3601)).await;

    assert_eq!(spy.blocks(), vec![(ND_WF.to_string(), "bulk".to_string())]);
}
