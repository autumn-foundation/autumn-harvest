//! The task queue of a run on the `SQLite` backend.
//!
//! Each test mirrors a Postgres rule. A run takes its queue from its start,
//! from its schedule, or from the override of its schedule. A start with no
//! queue runs on `default`. A continue-as-new successor, a retry and a
//! child keep the queue of their run. The workflow context reports the
//! queue, as the Postgres worker reports the queue of the claimed task.
//!
//! One driver still runs every queue. So each run completes on its own.

// The `#[workflow]` macro reads the unused `_n` input through its expansion.
#![allow(clippy::used_underscore_binding)]
// A `#[workflow]` must be `async`, even when its body has no `.await`.
#![allow(clippy::unused_async)]

use std::path::Path;
use std::sync::Arc;
use std::sync::atomic::{AtomicI64, Ordering};
use std::time::Duration;

use autumn_harvest::WorkflowHandlerFn;
use autumn_harvest::policy::{Schedule, WorkflowSchedule};
use autumn_harvest::prelude::*;
use autumn_harvest::schedule_patch::WorkflowSchedulePatch;
use autumn_harvest::testing::{ReplayStatus, WorkflowReplayer};
use autumn_harvest_sqlite::{ActivitySpec, ExecutionFilter, RunState, SqliteRuntime, StartOptions};
use jiff::Timestamp;
use serde_json::{Value, json};

/// Runs `echo` on the queue of the run, with the queue as its input. So
/// the queue changes a command, and a replay on another queue diverges.
#[workflow]
async fn queued(ctx: &WorkflowContext, _n: i64) -> Result<Value, String> {
    let queue = ctx.queue_name().to_string();
    ctx.execute_activity_raw("echo", json!(queue), &queue)
        .await
        .map_err(|e| e.to_string())
}

/// Continues as new once, then runs [`queued`] in the successor.
#[workflow]
async fn queued_loop(ctx: &WorkflowContext, n: i64) -> Result<Value, String> {
    if n == 0 {
        ctx.continue_as_new(json!(1))
            .await
            .map_err(|e| e.to_string())?;
    }
    queued(ctx, n).await
}

/// Runs [`queued`] as an awaited child and returns its output.
#[workflow]
async fn queued_parent(ctx: &WorkflowContext, _n: i64) -> Result<Value, String> {
    ctx.spawn_child_workflow_raw("queued", json!(0))
        .await
        .map_err(|e| e.to_string())
}

/// 2026-01-01T00:00:00Z in epoch milliseconds.
const T0: i64 = 1_767_225_600_000;
const MINUTE: i64 = 60_000;

/// A runtime on `path` whose clock reads `clock`, with each fixture.
fn runtime_at(path: &Path, clock: &Arc<AtomicI64>) -> SqliteRuntime {
    let mut rt = SqliteRuntime::open(path).unwrap();
    let clock = clock.clone();
    rt.set_clock(move || Timestamp::from_millisecond(clock.load(Ordering::SeqCst)).unwrap());
    rt.register_workflow(&queued_info());
    rt.register_workflow(&queued_loop_info());
    rt.register_workflow(&queued_parent_info());
    rt.register_activity_raw("echo", ActivitySpec::new(1, Ok));
    rt
}

/// The stored queue of `exec`.
fn run_queue(path: &Path, exec: ExecutionId) -> String {
    let raw = rusqlite::Connection::open(path).unwrap();
    raw.query_row(
        "SELECT queue_name FROM harvest_executions WHERE exec_id = ?1",
        [exec.to_string()],
        |row| row.get(0),
    )
    .unwrap()
}

/// The queue of each task of `exec`, in `seq` order.
fn task_queues(path: &Path, exec: ExecutionId) -> Vec<String> {
    super::dispatch_support::task_column(path, exec, "queue")
        .into_iter()
        .map(Option::unwrap_or_default)
        .collect()
}

/// Assert that `history` of `name` replays on the core with `queue` as the
/// queue of its context.
async fn assert_replays_on(
    name: &str,
    handler: WorkflowHandlerFn,
    queue: &str,
    history: Vec<WorkflowEvent>,
) {
    let report = WorkflowReplayer::new()
        .with_queue_name(queue)
        .register_fn(name, handler)
        .replay_from_events(history)
        .await;
    assert!(
        matches!(report.status, ReplayStatus::ReplaySucceeded),
        "the history of {name} on {queue} must replay on the core:\n{report}"
    );
}

#[track_caller]
fn assert_completed_with(state: &RunState, want: &str) {
    assert!(
        matches!(state, RunState::Completed(v) if v == &json!(want)),
        "{state:?}"
    );
}

/// Each run of `workflow`, oldest first.
fn runs(rt: &SqliteRuntime, workflow: &str) -> Vec<ExecutionId> {
    let mut rows = rt
        .list_executions(&ExecutionFilter::new().workflow_name(workflow))
        .unwrap()
        .executions;
    rows.reverse();
    rows.iter()
        .map(|row| row.execution_id().expect("each run has an id"))
        .collect()
}

// A start with a queue stores it on the run. The context reports it, and
// the activity runs on it. A start with no queue runs on `default`, as the
// Postgres start route does with no worker queue. Each history replays.
#[tokio::test]
async fn a_start_queue_is_stored_on_the_run_and_read_by_its_context() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("q.db");
    let clock = Arc::new(AtomicI64::new(T0));
    let mut rt = runtime_at(&path, &clock);

    let fast = rt
        .start_workflow_with_options("queued", json!(0), StartOptions::new().queue("fast"))
        .unwrap()
        .exec_id;
    let plain = rt.start_workflow("queued", json!(0)).unwrap();
    assert_completed_with(&rt.run_until_blocked(fast).await.unwrap(), "fast");
    assert_completed_with(&rt.run_until_blocked(plain).await.unwrap(), "default");

    assert_eq!(run_queue(&path, fast), "fast");
    assert_eq!(run_queue(&path, plain), "default");
    assert_eq!(task_queues(&path, fast), vec!["fast"]);
    assert_eq!(task_queues(&path, plain), vec!["default"]);
    for (exec, queue) in [(fast, "fast"), (plain, "default")] {
        let history = rt.load_history(exec).unwrap();
        assert_replays_on("queued", queued_info().handler, queue, history).await;
    }
}

// A schedule with a queue starts each run on it, as the Postgres tick
// enqueues the workflow task of a fire on the schedule queue.
#[tokio::test]
async fn a_schedule_queue_name_is_stored_on_its_runs() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("q.db");
    let clock = Arc::new(AtomicI64::new(T0));
    let mut rt = runtime_at(&path, &clock);
    let schedule = WorkflowSchedule::new("queued", Schedule::Interval(Duration::from_secs(60)))
        .with_input(json!(0))
        .with_queue_name("nightly");
    rt.upsert_schedule(&schedule)
        .expect("a schedule queue is honored");

    clock.store(T0 + MINUTE, Ordering::SeqCst);
    rt.poll_once().await.unwrap();
    let fired = runs(&rt, "queued");
    assert_eq!(fired.len(), 1);
    let exec = fired[0];
    assert_completed_with(&rt.run_until_blocked(exec).await.unwrap(), "nightly");
    assert_eq!(run_queue(&path, exec), "nightly");
    assert_eq!(task_queues(&path, exec), vec!["nightly"]);
    let history = rt.load_history(exec).unwrap();
    assert_replays_on("queued", queued_info().handler, "nightly", history).await;
}

// The queue of an override wins over the code queue for the next fire. A
// cleared override gives the code queue back, as on Postgres.
#[tokio::test]
async fn an_override_queue_name_routes_the_next_run() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("q.db");
    let clock = Arc::new(AtomicI64::new(T0));
    let mut rt = runtime_at(&path, &clock);
    let schedule = WorkflowSchedule::new("queued", Schedule::Interval(Duration::from_secs(60)))
        .with_input(json!(0));
    rt.upsert_schedule(&schedule).unwrap();
    let rush = WorkflowSchedulePatch {
        queue_name: Some("rush".to_string()),
        ..WorkflowSchedulePatch::default()
    };
    let effective = rt
        .set_schedule_override("queued", &rush, "ops", Some("backlog"))
        .expect("an override queue is honored");
    assert_eq!(effective.queue_name, "rush");
    assert_eq!(
        rt.schedule_override("queued")
            .unwrap()
            .expect("the override is stored")
            .fields
            .queue_name
            .as_deref(),
        Some("rush"),
        "a read of the override gives its queue back"
    );

    clock.store(T0 + MINUTE, Ordering::SeqCst);
    rt.poll_once().await.unwrap();
    let first = runs(&rt, "queued");
    assert_eq!(first.len(), 1);
    assert_completed_with(&rt.run_until_blocked(first[0]).await.unwrap(), "rush");
    assert_eq!(run_queue(&path, first[0]), "rush");

    assert!(rt.clear_schedule_override("queued").unwrap());
    clock.store(T0 + 2 * MINUTE, Ordering::SeqCst);
    rt.poll_once().await.unwrap();
    let both = runs(&rt, "queued");
    assert_eq!(both.len(), 2);
    assert_completed_with(&rt.run_until_blocked(both[1]).await.unwrap(), "default");
    assert_eq!(run_queue(&path, both[1]), "default");
    for (exec, queue) in [(both[0], "rush"), (both[1], "default")] {
        let history = rt.load_history(exec).unwrap();
        assert_replays_on("queued", queued_info().handler, queue, history).await;
    }
}

// A continue-as-new successor keeps the queue of its run, as the Postgres
// successor copies the queue of the execution row.
#[tokio::test]
async fn a_continue_as_new_successor_keeps_the_queue() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("q.db");
    let clock = Arc::new(AtomicI64::new(T0));
    let mut rt = runtime_at(&path, &clock);
    let first = rt
        .start_workflow_with_options("queued_loop", json!(0), StartOptions::new().queue("fast"))
        .unwrap()
        .exec_id;
    let RunState::ContinuedAsNew(second) = rt.run_until_blocked(first).await.unwrap() else {
        panic!("the first run continues as new");
    };
    assert_completed_with(&rt.run_until_blocked(second).await.unwrap(), "fast");
    assert_eq!(run_queue(&path, second), "fast");
    for exec in [first, second] {
        let history = rt.load_history(exec).unwrap();
        assert_replays_on("queued_loop", queued_loop_info().handler, "fast", history).await;
    }
}

// A child runs on the queue of its parent, as the Postgres child path
// enqueues the child on the queue of the parent execution.
#[tokio::test]
async fn a_child_runs_on_the_queue_of_its_parent() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("q.db");
    let clock = Arc::new(AtomicI64::new(T0));
    let mut rt = runtime_at(&path, &clock);
    let parent = rt
        .start_workflow_with_options("queued_parent", json!(0), StartOptions::new().queue("fast"))
        .unwrap()
        .exec_id;
    rt.run_until_idle().await.unwrap();
    assert_completed_with(&rt.run_until_blocked(parent).await.unwrap(), "fast");
    let children = runs(&rt, "queued");
    assert_eq!(children.len(), 1);
    assert_eq!(run_queue(&path, children[0]), "fast");
    let history = rt.load_history(parent).unwrap();
    assert_replays_on(
        "queued_parent",
        queued_parent_info().handler,
        "fast",
        history,
    )
    .await;
    let history = rt.load_history(children[0]).unwrap();
    assert_replays_on("queued", queued_info().handler, "fast", history).await;
}

// A file from before this column gets it at open. Each stored run reads
// `default`, the Postgres column default.
#[tokio::test]
async fn an_old_file_gets_the_queue_column_at_open() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("q.db");
    let clock = Arc::new(AtomicI64::new(T0));
    let exec = {
        let mut rt = runtime_at(&path, &clock);
        rt.start_workflow("queued", json!(0)).unwrap()
    };
    let raw = rusqlite::Connection::open(&path).unwrap();
    // An old file has no ramp guard index either, and that index blocks the drop.
    raw.execute_batch(
        "DROP INDEX idx_harvest_executions_ramp_guard;
         ALTER TABLE harvest_executions DROP COLUMN queue_name",
    )
    .unwrap();
    drop(raw);

    let mut rt = runtime_at(&path, &clock);
    assert_eq!(run_queue(&path, exec), "default");
    assert_completed_with(&rt.run_until_blocked(exec).await.unwrap(), "default");
}
