//! Pause and resume of a workflow run on the `SQLite` backend.
//!
//! Each test mirrors a Postgres rule of `pause_workflow_execution` and
//! `resume_workflow_execution`. A pause appends `WorkflowExecutionPaused` and
//! moves the run to `PAUSED`. A resume appends `WorkflowExecutionResumed`,
//! moves the run back to `RUNNING`, and shifts its deadlines by the pause
//! span. Each new history replays on the core `WorkflowReplayer`.
//!
//! A paused run on this backend runs no decision cycle. Its activities and
//! timers run inside the cycle, so they wait for the resume too.

// The `#[workflow]` macro reads its input through an underscore binding.
#![allow(clippy::used_underscore_binding)]
// The `#[activity]` fixture only supplies its info. Its body never runs.
#![allow(clippy::unused_async)]

use std::sync::Arc;
use std::sync::atomic::{AtomicI64, AtomicUsize, Ordering};
use std::time::Duration;

use autumn_harvest::policy::{Schedule, WorkflowSchedule};
use autumn_harvest::prelude::*;
use autumn_harvest::testing::{ReplayStatus, WorkflowReplayer};
use autumn_harvest::{ParentClosePolicy, WorkflowHandlerFn, WorkflowIdReusePolicy};
use autumn_harvest_sqlite::{
    ActivitySpec, ExecutionFilter, ExecutionId, ExecutionOutcome, RunState, SignalWithStart,
    SqliteError, SqliteRuntime, StartOptions,
};
use jiff::Timestamp;
use serde_json::{Value, json};

// ── Fixtures ─────────────────────────────────────────────────────────────────

/// Waits for `go`, then runs `step` with the signal payload.
#[workflow]
async fn waits_then_steps(ctx: &WorkflowContext, _n: i64) -> Result<Value, String> {
    let go: Value = ctx.wait_for_signal("go").await.map_err(|e| e.to_string())?;
    ctx.execute_activity_raw("step", go, "default")
        .await
        .map_err(|e| e.to_string())
}

/// Runs `step`, then waits for `go`.
#[workflow]
async fn steps_then_waits(ctx: &WorkflowContext, n: i64) -> Result<Value, String> {
    ctx.execute_activity_raw("step", json!(n), "default")
        .await
        .map_err(|e| e.to_string())?;
    ctx.wait_for_signal("go").await.map_err(|e| e.to_string())
}

/// Returns at once when cancelled. Otherwise it waits for `go`.
#[workflow]
async fn waits_unless_cancelled(ctx: &WorkflowContext, _n: i64) -> Result<Value, String> {
    if ctx.is_cancelled() {
        return Ok(json!("stopped"));
    }
    ctx.wait_for_signal("go").await.map_err(|e| e.to_string())
}

/// Waits for `go`, with a 30 s execution timeout.
#[workflow(execution_timeout = "30s")]
async fn timed(ctx: &WorkflowContext, _n: i64) -> Result<Value, String> {
    ctx.wait_for_signal("go").await.map_err(|e| e.to_string())
}

/// Waits for `go`. The update handler echoes its input.
#[workflow]
async fn echoes(ctx: &WorkflowContext, _n: i64) -> Result<Value, String> {
    ctx.register_update_handler_no_validator("echo", |input: Value| async move { Ok(input) });
    ctx.wait_for_signal("go").await.map_err(|e| e.to_string())
}

/// Spawns `waits_then_steps` as a child and returns its output.
#[workflow]
async fn awaits_child(ctx: &WorkflowContext, _n: i64) -> Result<Value, String> {
    ctx.spawn_child_workflow_raw("waits_then_steps", json!(0))
        .await
        .map_err(|e| e.to_string())
}

/// Spawns a detached `waits_then_steps` under `Terminate`, then waits for
/// `end`. It returns the child id.
#[workflow]
async fn spawns_detached(ctx: &WorkflowContext, _n: i64) -> Result<String, String> {
    let child = ctx
        .spawn_child_workflow_detached_raw(
            "waits_then_steps",
            json!(0),
            ParentClosePolicy::Terminate,
        )
        .map_err(|e| e.to_string())?;
    let _: Value = ctx
        .wait_for_signal("end")
        .await
        .map_err(|e| e.to_string())?;
    Ok(child.to_string())
}

/// Sends `go` to the run that its input names.
#[workflow]
async fn signals_target(ctx: &WorkflowContext, target: String) -> Result<(), String> {
    let target: ExecutionId = target.parse().map_err(|_| "bad id".to_string())?;
    ctx.signal_external_workflow(target, "go", json!("external"))
        .await
        .map_err(|e| e.to_string())
}

/// Cancels the run that its input names.
#[workflow]
async fn cancels_target(ctx: &WorkflowContext, target: String) -> Result<(), String> {
    let target: ExecutionId = target.parse().map_err(|_| "bad id".to_string())?;
    ctx.request_cancel_external_workflow(target)
        .await
        .map_err(|e| e.to_string())
}

/// Awaits the run that its input names.
#[workflow]
async fn awaits_target(ctx: &WorkflowContext, target: String) -> Result<Value, String> {
    let target: ExecutionId = target.parse().map_err(|_| "bad id".to_string())?;
    ctx.await_external_workflow_value(target)
        .await
        .map_err(|e| e.to_string())
}

/// One active run per tenant.
#[workflow(quota(key = "input.tenant", max_active_executions = 1))]
async fn one_per_tenant(ctx: &WorkflowContext, _input: Value) -> Result<Value, String> {
    ctx.wait_for_signal("go").await.map_err(|e| e.to_string())
}

/// The latest run of a doc wins.
#[workflow(concurrency(key = "input.doc", limit = 1, on_conflict = "cancel_running"))]
async fn latest_doc(ctx: &WorkflowContext, input: Value) -> Result<Value, String> {
    if ctx.cancellation_reason().is_some() {
        return Ok(json!("superseded"));
    }
    let _: Value = ctx.wait_for_signal("go").await.map_err(|e| e.to_string())?;
    Ok(input)
}

/// An activity with a 60 s total deadline.
#[activity]
async fn bounded_step(_ctx: &ActivityContext, n: i64) -> Result<i64, String> {
    Ok(n)
}

/// Runs `bounded_step`, then returns its result.
#[workflow]
async fn runs_bounded(ctx: &WorkflowContext, n: i64) -> Result<i64, String> {
    ctx.execute_activity(&bounded_step_info(), n)
        .await
        .map_err(|e| e.to_string())
}

// ── Helpers ──────────────────────────────────────────────────────────────────

/// Epoch milliseconds of the start of each test clock.
const T0: i64 = 1_784_000_000_000;

fn temp_db() -> (tempfile::TempDir, std::path::PathBuf) {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("harvest.sqlite3");
    (dir, path)
}

/// Registers every fixture. `step` counts its calls.
fn register(rt: &mut SqliteRuntime, steps: &Arc<AtomicUsize>, clock: &Arc<AtomicI64>) {
    for info in [
        waits_then_steps_info(),
        waits_unless_cancelled_info(),
        steps_then_waits_info(),
        timed_info(),
        echoes_info(),
        awaits_child_info(),
        signals_target_info(),
        cancels_target_info(),
        awaits_target_info(),
        one_per_tenant_info(),
        latest_doc_info(),
        runs_bounded_info(),
    ] {
        rt.register_workflow(&info);
    }
    rt.register_workflow(&spawns_detached_info());
    let calls = Arc::clone(steps);
    rt.register_activity_raw(
        "step",
        ActivitySpec::new(1, move |input| {
            calls.fetch_add(1, Ordering::SeqCst);
            Ok(input)
        }),
    );
    let mut bounded = bounded_step_info();
    bounded.default_schedule_to_close = Some(Duration::from_secs(60));
    rt.register_activity_with_body(&bounded, Ok);
    let read = Arc::clone(clock);
    rt.set_clock(move || Timestamp::from_millisecond(read.load(Ordering::SeqCst)).unwrap());
}

struct Fixture {
    rt: SqliteRuntime,
    steps: Arc<AtomicUsize>,
    clock: Arc<AtomicI64>,
}

impl Fixture {
    fn open(path: &std::path::Path) -> Self {
        let steps = Arc::new(AtomicUsize::new(0));
        let clock = Arc::new(AtomicI64::new(T0));
        let mut rt = SqliteRuntime::open(path).unwrap();
        register(&mut rt, &steps, &clock);
        Self { rt, steps, clock }
    }

    fn at(&self, offset_ms: i64) {
        self.clock.store(T0 + offset_ms, Ordering::SeqCst);
    }

    fn now(&self) -> Timestamp {
        Timestamp::from_millisecond(self.clock.load(Ordering::SeqCst)).unwrap()
    }

    /// Starts `workflow` and drives it until it waits for `go`.
    async fn parked(&mut self, workflow: &str) -> ExecutionId {
        let exec = self.rt.start_workflow(workflow, json!(7)).unwrap();
        let state = self.rt.run_until_blocked(exec).await.unwrap();
        assert!(
            matches!(&state, RunState::WaitingSignal(name) if name == "go"),
            "the run must park on `go`, got {state:?}"
        );
        exec
    }

    fn state(&self, exec: ExecutionId) -> String {
        let row = self.rt.describe(exec).unwrap();
        row.summary.state.into_value().unwrap()
    }
}

/// The stored pause columns of `exec`, read from a raw connection.
fn pause_columns(
    path: &std::path::Path,
    exec: ExecutionId,
) -> (Option<i64>, Option<String>, Option<String>) {
    let raw = rusqlite::Connection::open(path).unwrap();
    raw.query_row(
        "SELECT paused_at, pause_reason, pause_actor FROM harvest_executions WHERE exec_id = ?1",
        [exec.to_string()],
        |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)),
    )
    .unwrap()
}

/// One column of `harvest_tasks` for the only task of `exec`.
fn task_column(path: &std::path::Path, exec: ExecutionId, column: &str) -> Option<i64> {
    let raw = rusqlite::Connection::open(path).unwrap();
    raw.query_row(
        &format!("SELECT {column} FROM harvest_tasks WHERE exec_id = ?1"),
        [exec.to_string()],
        |r| r.get(0),
    )
    .unwrap()
}

fn deadline_at(path: &std::path::Path, exec: ExecutionId) -> Option<i64> {
    let raw = rusqlite::Connection::open(path).unwrap();
    raw.query_row(
        "SELECT deadline_at FROM harvest_executions WHERE exec_id = ?1",
        [exec.to_string()],
        |r| r.get(0),
    )
    .unwrap()
}

fn event_names(rt: &SqliteRuntime, exec: ExecutionId) -> Vec<&'static str> {
    rt.load_history(exec)
        .unwrap()
        .iter()
        .map(WorkflowEvent::type_name)
        .collect()
}

fn assert_replays<'a>(
    rt: &SqliteRuntime,
    exec: ExecutionId,
    name: &'a str,
    handler: WorkflowHandlerFn,
) -> impl std::future::Future<Output = ()> + 'a {
    // Read the run now. The future then holds no runtime borrow.
    let history = rt.load_history(exec).unwrap();
    async move {
        let report = WorkflowReplayer::new()
            .register_fn(name, handler)
            .replay_from_events(history)
            .await;
        assert!(
            matches!(report.status, ReplayStatus::ReplaySucceeded),
            "the history must replay:\n{report}"
        );
    }
}

fn position(names: &[&str], name: &str) -> usize {
    names
        .iter()
        .position(|n| *n == name)
        .unwrap_or_else(|| panic!("no {name} in {names:?}"))
}

// ── Pause and resume ─────────────────────────────────────────────────────────

#[tokio::test]
async fn pause_then_resume_records_events_and_replays() {
    let (_dir, path) = temp_db();
    let mut f = Fixture::open(&path);
    let exec = f.parked("waits_then_steps").await;

    f.at(1_000);
    let paused =
        f.rt.pause_workflow(exec, Some("  incident 42  "), "ops")
            .unwrap();
    assert_eq!(paused.exec_id, exec);
    assert_eq!(paused.state, "PAUSED");
    assert_eq!(paused.reason.as_deref(), Some("incident 42"));
    assert_eq!(paused.actor, "ops");
    assert!(paused.newly_paused);
    assert_eq!(paused.paused_at, Some(f.now()));
    assert_eq!(paused.workflow_name, "waits_then_steps");
    assert_eq!(f.state(exec), "PAUSED");
    assert_eq!(
        pause_columns(&path, exec),
        (
            Some(f.now().as_microsecond()),
            Some("incident 42".to_string()),
            Some("ops".to_string())
        )
    );

    f.at(4_500);
    let resumed = f.rt.resume_workflow(exec, "ops-2").unwrap();
    assert_eq!(resumed.exec_id, exec);
    assert_eq!(resumed.state, "RUNNING");
    assert_eq!(resumed.actor, "ops-2");
    assert!(resumed.newly_resumed);
    assert!(
        (resumed.pause_duration_secs - 3.5).abs() < 1e-9,
        "{resumed:?}"
    );
    assert_eq!(f.state(exec), "RUNNING");
    assert_eq!(pause_columns(&path, exec), (None, None, None));

    f.rt.send_signal(exec, "go", json!(5)).unwrap();
    let state = f.rt.run_until_blocked(exec).await.unwrap();
    assert!(
        matches!(state, RunState::Completed(ref v) if v == 5),
        "{state:?}"
    );

    let history = f.rt.load_history(exec).unwrap();
    assert!(history.iter().any(|e| matches!(e,
        WorkflowEvent::WorkflowExecutionPaused { reason, actor, .. }
            if reason.as_deref() == Some("incident 42") && actor == "ops")));
    assert!(history.iter().any(|e| matches!(e,
        WorkflowEvent::WorkflowExecutionResumed { actor, .. } if actor == "ops-2")));
    let names = event_names(&f.rt, exec);
    assert!(
        position(&names, "WorkflowExecutionPaused") < position(&names, "WorkflowExecutionResumed")
    );
    let info = waits_then_steps_info();
    assert_replays(&f.rt, exec, info.name, info.handler).await;
}

#[tokio::test]
async fn a_paused_run_runs_no_cycle_and_buffers_signals() {
    let (_dir, path) = temp_db();
    let mut f = Fixture::open(&path);
    let exec = f.parked("waits_then_steps").await;
    f.rt.pause_workflow(exec, None, "ops").unwrap();

    f.rt.send_signal(exec, "go", json!(9)).unwrap();
    let state = f.rt.run_until_blocked(exec).await.unwrap();
    assert!(matches!(state, RunState::Paused), "{state:?}");
    f.rt.run_until_idle().await.unwrap();
    assert!(
        !f.rt.poll_once().await.unwrap(),
        "a paused run is no progress"
    );
    assert_eq!(f.steps.load(Ordering::SeqCst), 0);
    assert!(!event_names(&f.rt, exec).contains(&"SignalReceived"));

    f.rt.resume_workflow(exec, "ops").unwrap();
    let state = f.rt.run_until_blocked(exec).await.unwrap();
    assert!(
        matches!(state, RunState::Completed(ref v) if v == 9),
        "{state:?}"
    );
    let names = event_names(&f.rt, exec);
    assert!(position(&names, "WorkflowExecutionResumed") < position(&names, "SignalReceived"));
    let info = waits_then_steps_info();
    assert_replays(&f.rt, exec, info.name, info.handler).await;
}

#[tokio::test]
async fn a_paused_run_holds_its_pending_activity() {
    let (_dir, path) = temp_db();
    let mut f = Fixture::open(&path);
    let exec = f.rt.start_workflow("steps_then_waits", json!(3)).unwrap();
    f.rt.pause_workflow(exec, None, "ops").unwrap();

    let state = f.rt.run_until_blocked(exec).await.unwrap();
    assert!(matches!(state, RunState::Paused), "{state:?}");
    f.rt.run_until_idle().await.unwrap();
    assert_eq!(f.steps.load(Ordering::SeqCst), 0, "the activity is held");

    f.rt.resume_workflow(exec, "ops").unwrap();
    let state = f.rt.run_until_blocked(exec).await.unwrap();
    assert!(matches!(state, RunState::WaitingSignal(_)), "{state:?}");
    assert_eq!(f.steps.load(Ordering::SeqCst), 1);
    f.rt.send_signal(exec, "go", json!("done")).unwrap();
    let state = f.rt.run_until_blocked(exec).await.unwrap();
    assert!(matches!(state, RunState::Completed(_)), "{state:?}");
    let info = steps_then_waits_info();
    assert_replays(&f.rt, exec, info.name, info.handler).await;
}

#[tokio::test]
async fn pause_is_idempotent_and_keeps_provenance() {
    let (_dir, path) = temp_db();
    let mut f = Fixture::open(&path);
    let exec = f.parked("waits_then_steps").await;
    f.at(1_000);
    let first = f.rt.pause_workflow(exec, Some("first"), "alice").unwrap();
    f.at(2_000);
    let again = f.rt.pause_workflow(exec, Some("second"), "bob").unwrap();

    assert!(!again.newly_paused);
    assert_eq!(again.state, "PAUSED");
    assert_eq!(again.reason.as_deref(), Some("first"));
    assert_eq!(again.actor, "alice");
    assert_eq!(again.paused_at, first.paused_at);
    let pauses = event_names(&f.rt, exec)
        .into_iter()
        .filter(|n| *n == "WorkflowExecutionPaused")
        .count();
    assert_eq!(pauses, 1, "a repeat pause appends no event");
}

#[tokio::test]
async fn a_blank_reason_and_actor_take_the_postgres_defaults() {
    let (_dir, path) = temp_db();
    let mut f = Fixture::open(&path);
    let exec = f.parked("waits_then_steps").await;
    let paused = f.rt.pause_workflow(exec, Some("   "), "  ").unwrap();
    assert_eq!(paused.reason, None);
    assert_eq!(paused.actor, "anonymous");
    let resumed = f.rt.resume_workflow(exec, "").unwrap();
    assert_eq!(resumed.actor, "anonymous");
}

#[tokio::test]
async fn pause_refuses_a_terminal_run() {
    let (_dir, path) = temp_db();
    let mut f = Fixture::open(&path);
    let exec = f.parked("waits_then_steps").await;
    f.rt.terminate(exec, "stop").unwrap();
    let err = f.rt.pause_workflow(exec, None, "ops").unwrap_err();
    assert!(
        matches!(&err, SqliteError::WorkflowNotRunning { state, .. } if state == "TERMINATED"),
        "{err:?}"
    );
}

#[tokio::test]
async fn pause_refuses_a_pending_cancel() {
    let (_dir, path) = temp_db();
    let mut f = Fixture::open(&path);
    let exec = f.parked("waits_then_steps").await;
    f.rt.cancel(exec, "stop").unwrap();
    let err = f.rt.pause_workflow(exec, None, "ops").unwrap_err();
    assert!(
        matches!(err, SqliteError::PauseRefused { execution_id, .. } if execution_id == exec),
        "{err:?}"
    );
    assert_eq!(f.state(exec), "RUNNING");
    assert!(!event_names(&f.rt, exec).contains(&"WorkflowExecutionPaused"));
}

#[tokio::test]
async fn pause_and_resume_of_an_unknown_run_are_not_found() {
    let (_dir, path) = temp_db();
    let mut f = Fixture::open(&path);
    let ghost = ExecutionId::new();
    assert!(matches!(
        f.rt.pause_workflow(ghost, None, "ops"),
        Err(SqliteError::ExecutionNotFound(id)) if id == ghost
    ));
    assert!(matches!(
        f.rt.resume_workflow(ghost, "ops"),
        Err(SqliteError::ExecutionNotFound(id)) if id == ghost
    ));
}

#[tokio::test]
async fn pause_caps_the_reason_at_500_characters() {
    let (_dir, path) = temp_db();
    let mut f = Fixture::open(&path);
    let exec = f.parked("waits_then_steps").await;
    let long = "x".repeat(501);
    let err = f.rt.pause_workflow(exec, Some(&long), "ops").unwrap_err();
    assert!(
        matches!(err, SqliteError::PauseReasonTooLong { limit: 500 }),
        "{err:?}"
    );
    assert_eq!(err.to_string(), "pause reason exceeds 500 characters");
    assert_eq!(f.state(exec), "RUNNING");

    let fits = "é".repeat(500);
    let paused = f.rt.pause_workflow(exec, Some(&fits), "ops").unwrap();
    assert_eq!(paused.reason.as_deref(), Some(fits.as_str()));
}

#[tokio::test]
async fn resume_of_a_run_that_is_not_paused_is_a_noop() {
    let (_dir, path) = temp_db();
    let mut f = Fixture::open(&path);
    let exec = f.parked("waits_then_steps").await;
    let before = event_names(&f.rt, exec).len();
    let resumed = f.rt.resume_workflow(exec, "ops").unwrap();
    assert!(!resumed.newly_resumed);
    assert_eq!(resumed.state, "RUNNING");
    assert!(resumed.pause_duration_secs.abs() < f64::EPSILON);
    assert_eq!(event_names(&f.rt, exec).len(), before);

    f.rt.terminate(exec, "stop").unwrap();
    let resumed = f.rt.resume_workflow(exec, "ops").unwrap();
    assert!(!resumed.newly_resumed);
    assert_eq!(resumed.state, "TERMINATED");
}

#[tokio::test]
async fn reopen_keeps_the_pause() {
    let (_dir, path) = temp_db();
    let exec = {
        let mut f = Fixture::open(&path);
        let exec = f.parked("waits_then_steps").await;
        f.rt.pause_workflow(exec, Some("night"), "ops").unwrap();
        exec
    };
    let mut f = Fixture::open(&path);
    assert_eq!(f.state(exec), "PAUSED");
    let state = f.rt.run_until_blocked(exec).await.unwrap();
    assert!(matches!(state, RunState::Paused), "{state:?}");
    let again = f.rt.pause_workflow(exec, None, "other").unwrap();
    assert_eq!(again.reason.as_deref(), Some("night"));
    assert_eq!(again.actor, "ops");
    assert!(matches!(
        f.rt.outcome(exec).unwrap(),
        ExecutionOutcome::Running
    ));
}

// ── Deadlines across a pause ─────────────────────────────────────────────────

#[tokio::test]
async fn a_paused_run_does_not_time_out() {
    let (_dir, path) = temp_db();
    let mut f = Fixture::open(&path);
    let exec = f.parked("timed").await;
    f.rt.pause_workflow(exec, None, "ops").unwrap();

    f.at(60_000);
    let state = f.rt.run_until_blocked(exec).await.unwrap();
    assert!(matches!(state, RunState::Paused), "{state:?}");
    f.rt.send_signal(exec, "go", json!(1)).unwrap();
    assert_eq!(f.state(exec), "PAUSED");
}

#[tokio::test]
async fn resume_extends_the_deadline_by_the_pause_span() {
    let (_dir, path) = temp_db();
    let mut f = Fixture::open(&path);
    let exec = f.parked("timed").await;
    assert_eq!(deadline_at(&path, exec), Some(T0 + 30_000));

    f.at(10_000);
    f.rt.pause_workflow(exec, None, "ops").unwrap();
    f.at(70_000);
    f.rt.resume_workflow(exec, "ops").unwrap();
    assert_eq!(deadline_at(&path, exec), Some(T0 + 90_000));

    f.at(89_000);
    let state = f.rt.run_until_blocked(exec).await.unwrap();
    assert!(matches!(state, RunState::WaitingSignal(_)), "{state:?}");
    f.at(90_000);
    let state = f.rt.run_until_blocked(exec).await.unwrap();
    assert!(matches!(state, RunState::TimedOut(_)), "{state:?}");
    let info = timed_info();
    assert_replays(&f.rt, exec, info.name, info.handler).await;
}

#[tokio::test]
async fn resume_shifts_a_pending_task_by_the_pause_span() {
    let (_dir, path) = temp_db();
    let mut f = Fixture::open(&path);
    let exec = f.rt.start_workflow("runs_bounded", json!(4)).unwrap();
    // Stage a pending task with a 60 s total deadline, as a cycle does.
    {
        let raw = rusqlite::Connection::open(&path).unwrap();
        raw.execute(
            "INSERT INTO harvest_tasks (task_id, exec_id, activity_id, name, input_json, \
             queue, state, attempt, run_at, seq, scheduled_at, schedule_to_close_at, \
             schedule_to_start_at, defaults_frozen) \
             VALUES ('t1', ?1, 'a1', 'bounded_step', '4', 'default', 'PENDING', 0, ?2, 0, ?2, \
             ?3, ?4, 1)",
            rusqlite::params![exec.to_string(), T0, T0 + 60_000, T0 + 20_000],
        )
        .unwrap();
    }
    f.at(5_000);
    f.rt.pause_workflow(exec, None, "ops").unwrap();
    f.at(45_000);
    f.rt.resume_workflow(exec, "ops").unwrap();
    assert_eq!(
        task_column(&path, exec, "schedule_to_close_at"),
        Some(T0 + 100_000)
    );
    assert_eq!(
        task_column(&path, exec, "schedule_to_start_at"),
        Some(T0 + 60_000)
    );
    // The pause held the task, so its due time moves with the credit, as a
    // dispatch hold moves it. It stays at the resume, so the task stays
    // claimable.
    assert_eq!(task_column(&path, exec, "run_at"), Some(T0 + 40_000));
}

/// A workflow pause and an activity hold that overlap credit the overlap
/// twice, as two dispatch holds do. Each credit starts from where the last
/// one left the task. So the start deadline never passes the resume plus
/// the budget, in either resume order.
#[tokio::test]
async fn an_overlapping_activity_hold_stays_inside_the_start_budget() {
    for workflow_first in [true, false] {
        let (_dir, path) = temp_db();
        let mut f = Fixture::open(&path);
        let exec = f.rt.start_workflow("runs_bounded", json!(4)).unwrap();
        // A pending task with a 10 s start budget and a 600 s total deadline.
        {
            let raw = rusqlite::Connection::open(&path).unwrap();
            raw.execute(
                "INSERT INTO harvest_tasks (task_id, exec_id, activity_id, name, input_json, \
                 queue, state, attempt, run_at, seq, scheduled_at, schedule_to_close_at, \
                 schedule_to_start_at, defaults_frozen) \
                 VALUES ('t1', ?1, 'a1', 'bounded_step', '4', 'default', 'PENDING', 0, ?2, \
                 0, ?2, ?3, ?4, 1)",
                rusqlite::params![exec.to_string(), T0, T0 + 600_000, T0 + 10_000],
            )
            .unwrap();
        }
        f.at(1_000);
        f.rt.pause_workflow(exec, None, "ops").unwrap();
        f.rt.pause_activity("bounded_step", "hold", "ops").unwrap();

        f.at(21_000);
        if workflow_first {
            f.rt.resume_workflow(exec, "ops").unwrap();
        } else {
            f.rt.resume_activity("bounded_step").unwrap();
        }
        assert_eq!(
            task_column(&path, exec, "schedule_to_start_at"),
            Some(T0 + 30_000),
            "the first resume credits 20 s"
        );

        f.at(31_000);
        if workflow_first {
            f.rt.resume_activity("bounded_step").unwrap();
        } else {
            f.rt.resume_workflow(exec, "ops").unwrap();
        }
        assert_eq!(
            task_column(&path, exec, "schedule_to_start_at"),
            Some(T0 + 41_000),
            "workflow first: {workflow_first}"
        );
        assert_eq!(task_column(&path, exec, "run_at"), Some(T0 + 31_000));
    }
}

/// A task that is not due at the resume was never held. Its start budget
/// and its due time do not move. Its total deadline moves by the span.
#[tokio::test]
async fn resume_does_not_credit_a_task_that_is_not_due() {
    let (_dir, path) = temp_db();
    let mut f = Fixture::open(&path);
    let exec = f.rt.start_workflow("runs_bounded", json!(4)).unwrap();
    {
        let raw = rusqlite::Connection::open(&path).unwrap();
        raw.execute(
            "INSERT INTO harvest_tasks (task_id, exec_id, activity_id, name, input_json, \
             queue, state, attempt, run_at, seq, scheduled_at, schedule_to_close_at, \
             schedule_to_start_at, defaults_frozen) \
             VALUES ('t1', ?1, 'a1', 'bounded_step', '4', 'default', 'PENDING', 1, ?2, 0, ?3, \
             ?4, ?5, 1)",
            rusqlite::params![
                exec.to_string(),
                T0 + 100_000,
                T0,
                T0 + 600_000,
                T0 + 110_000
            ],
        )
        .unwrap();
    }
    f.at(5_000);
    f.rt.pause_workflow(exec, None, "ops").unwrap();
    f.at(45_000);
    f.rt.resume_workflow(exec, "ops").unwrap();
    assert_eq!(task_column(&path, exec, "run_at"), Some(T0 + 100_000));
    assert_eq!(
        task_column(&path, exec, "schedule_to_start_at"),
        Some(T0 + 110_000)
    );
    assert_eq!(
        task_column(&path, exec, "schedule_to_close_at"),
        Some(T0 + 640_000)
    );
}

// ── Auto-resume ──────────────────────────────────────────────────────────────

#[tokio::test]
async fn a_pause_resumes_itself_after_the_ceiling() {
    let (_dir, path) = temp_db();
    let mut f = Fixture::open(&path);
    f.rt.set_max_workflow_pause_duration(Duration::from_secs(60));
    let exec = f.parked("waits_then_steps").await;
    f.at(1_000);
    f.rt.pause_workflow(exec, None, "ops").unwrap();
    assert_eq!(f.rt.next_wake_at().unwrap(), Some(T0 + 61_000));

    f.at(60_999);
    f.rt.poll_once().await.unwrap();
    assert_eq!(f.state(exec), "PAUSED");

    f.at(61_000);
    assert!(
        f.rt.poll_once().await.unwrap(),
        "an auto-resume is progress"
    );
    assert_eq!(f.state(exec), "RUNNING");
    let history = f.rt.load_history(exec).unwrap();
    assert!(history.iter().any(|e| matches!(e,
        WorkflowEvent::WorkflowExecutionResumed { actor, .. } if actor == "auto-resume(timeout)")));
}

#[tokio::test]
async fn the_default_ceiling_is_a_day() {
    let (_dir, path) = temp_db();
    let mut f = Fixture::open(&path);
    let exec = f.parked("waits_then_steps").await;
    f.rt.pause_workflow(exec, None, "ops").unwrap();
    assert_eq!(f.rt.next_wake_at().unwrap(), Some(T0 + 86_400_000));
    f.at(86_400_000);
    let state = f.rt.run_until_blocked(exec).await.unwrap();
    assert!(matches!(state, RunState::WaitingSignal(_)), "{state:?}");
    assert_eq!(f.state(exec), "RUNNING");
}

// ── Cancel, terminate and update ─────────────────────────────────────────────

#[tokio::test]
async fn cancel_of_a_paused_run_seals_it_at_once() {
    let (_dir, path) = temp_db();
    let mut f = Fixture::open(&path);
    let exec = f.parked("waits_unless_cancelled").await;
    f.rt.pause_workflow(exec, Some("hold"), "ops").unwrap();

    f.rt.cancel(exec, "  stop  ").unwrap();
    assert_eq!(f.state(exec), "CANCELLED");
    assert_eq!(pause_columns(&path, exec), (None, None, None));
    assert!(matches!(
        f.rt.load_history(exec).unwrap().last(),
        Some(WorkflowEvent::WorkflowCancelled { reason }) if reason == "stop"
    ));
    let state = f.rt.run_until_blocked(exec).await.unwrap();
    assert!(
        matches!(state, RunState::Cancelled(ref r) if r == "stop"),
        "{state:?}"
    );
    let info = waits_unless_cancelled_info();
    assert_replays(&f.rt, exec, info.name, info.handler).await;
}

#[tokio::test]
async fn terminate_of_a_paused_run_seals_it() {
    let (_dir, path) = temp_db();
    let mut f = Fixture::open(&path);
    let exec = f.parked("waits_then_steps").await;
    f.rt.pause_workflow(exec, None, "ops").unwrap();

    f.rt.terminate(exec, "gone").unwrap();
    assert_eq!(f.state(exec), "TERMINATED");
    assert_eq!(pause_columns(&path, exec), (None, None, None));
    let state = f.rt.run_until_blocked(exec).await.unwrap();
    assert!(
        matches!(state, RunState::Terminated(ref r) if r == "gone"),
        "{state:?}"
    );
}

#[tokio::test]
async fn an_update_of_a_paused_run_is_refused() {
    let (_dir, path) = temp_db();
    let mut f = Fixture::open(&path);
    let exec = f.parked("echoes").await;
    f.rt.pause_workflow(exec, None, "ops").unwrap();
    let before = event_names(&f.rt, exec).len();

    let err = f.rt.update(exec, "echo", json!(1)).await.unwrap_err();
    assert!(
        matches!(err, SqliteError::WorkflowPaused { execution_id } if execution_id == exec),
        "{err:?}"
    );
    assert_eq!(err.to_string(), format!("workflow paused: {exec}"));
    assert_eq!(event_names(&f.rt, exec).len(), before);
}

// ── A paused run is still live ───────────────────────────────────────────────

#[tokio::test]
async fn a_paused_run_keeps_its_workflow_id() {
    let (_dir, path) = temp_db();
    let mut f = Fixture::open(&path);
    let exec =
        f.rt.start_workflow_with_options(
            "waits_then_steps",
            json!(0),
            StartOptions::new().workflow_id("order-1"),
        )
        .unwrap()
        .exec_id;
    f.rt.pause_workflow(exec, None, "ops").unwrap();

    let err =
        f.rt.start_workflow_with_options(
            "waits_then_steps",
            json!(0),
            StartOptions::new()
                .workflow_id("order-1")
                .reuse_policy(WorkflowIdReusePolicy::RejectDuplicate),
        )
        .unwrap_err();
    assert!(matches!(err, SqliteError::AlreadyExists { .. }), "{err:?}");

    let delivery =
        f.rt.send_signal_by_workflow_id("waits_then_steps", "order-1", "go", json!(2), None)
            .unwrap();
    assert_eq!(delivery.exec_id, exec);
    assert!(delivery.delivered);
}

/// Signal-with-start attaches to a paused run, as on Postgres. The signal
/// waits in the buffer, and the resume delivers it.
#[tokio::test]
async fn signal_with_start_attaches_to_a_paused_run() {
    let (_dir, path) = temp_db();
    let mut f = Fixture::open(&path);
    let exec =
        f.rt.start_workflow_with_options(
            "waits_then_steps",
            json!(0),
            StartOptions::new().workflow_id("order-3"),
        )
        .unwrap()
        .exec_id;
    f.rt.run_until_blocked(exec).await.unwrap();
    f.rt.pause_workflow(exec, None, "ops").unwrap();

    let outcome =
        f.rt.signal_with_start(SignalWithStart {
            workflow_name: "waits_then_steps",
            workflow_id: "order-3",
            input: json!(0),
            reuse_policy: WorkflowIdReusePolicy::AllowDuplicate,
            signal_name: "go",
            signal_payload: json!(4),
            idempotency_key: None,
            tenant: None,
            queue: None,
            load_shed: false,
        })
        .unwrap();
    assert_eq!(outcome.exec_id, exec);
    assert!(!outcome.started_fresh);
    assert!(outcome.signal_delivered);
    assert!(matches!(
        f.rt.run_until_blocked(exec).await.unwrap(),
        RunState::Paused
    ));

    f.rt.resume_workflow(exec, "ops").unwrap();
    let state = f.rt.run_until_blocked(exec).await.unwrap();
    assert!(
        matches!(state, RunState::Completed(ref v) if v == 4),
        "{state:?}"
    );
    let info = waits_then_steps_info();
    assert_replays(&f.rt, exec, info.name, info.handler).await;
}

#[tokio::test]
async fn terminate_if_running_replaces_a_paused_run() {
    let (_dir, path) = temp_db();
    let mut f = Fixture::open(&path);
    let options = StartOptions::new().workflow_id("order-2");
    let first =
        f.rt.start_workflow_with_options("waits_then_steps", json!(0), options.clone())
            .unwrap()
            .exec_id;
    f.rt.pause_workflow(first, None, "ops").unwrap();

    let second =
        f.rt.start_workflow_with_options(
            "waits_then_steps",
            json!(0),
            options.reuse_policy(WorkflowIdReusePolicy::TerminateIfRunning),
        )
        .unwrap()
        .exec_id;
    assert_ne!(first, second);
    assert_eq!(f.state(first), "CONTINUED_AS_NEW");
    assert_eq!(pause_columns(&path, first), (None, None, None));
    assert!(matches!(
        f.rt.load_history(first).unwrap().last(),
        Some(WorkflowEvent::WorkflowCancelled { .. })
    ));
}

#[tokio::test]
async fn a_paused_run_counts_toward_its_quota() {
    let (_dir, path) = temp_db();
    let mut f = Fixture::open(&path);
    let exec =
        f.rt.start_workflow("one_per_tenant", json!({ "tenant": "t" }))
            .unwrap();
    f.rt.pause_workflow(exec, None, "ops").unwrap();
    let err =
        f.rt.start_workflow("one_per_tenant", json!({ "tenant": "t" }))
            .unwrap_err();
    assert!(matches!(err, SqliteError::QuotaExceeded { .. }), "{err:?}");
}

#[tokio::test]
async fn a_superseded_paused_run_is_cancelled_at_once() {
    let (_dir, path) = temp_db();
    let mut f = Fixture::open(&path);
    let old =
        f.rt.start_workflow("latest_doc", json!({ "doc": "d" }))
            .unwrap();
    f.rt.run_until_blocked(old).await.unwrap();
    f.rt.pause_workflow(old, None, "ops").unwrap();

    f.rt.start_workflow("latest_doc", json!({ "doc": "d" }))
        .unwrap();
    assert_eq!(f.state(old), "CANCELLED");
    assert!(matches!(
        f.rt.load_history(old).unwrap().last(),
        Some(WorkflowEvent::WorkflowCancelled { reason })
            if reason == autumn_harvest::concurrency::SUPERSEDE_CANCEL_REASON
    ));
}

#[tokio::test]
async fn a_paused_run_counts_toward_its_schedule_limit() {
    let (_dir, path) = temp_db();
    let mut f = Fixture::open(&path);
    let exec = f.rt.start_workflow("waits_then_steps", json!(0)).unwrap();
    f.rt.pause_workflow(exec, None, "ops").unwrap();
    f.rt.upsert_schedule(&WorkflowSchedule::new(
        "waits_then_steps",
        Schedule::Interval(Duration::from_secs(60)),
    ))
    .unwrap();

    f.at(60_000);
    f.rt.poll_once().await.unwrap();
    let runs =
        f.rt.list_executions(&ExecutionFilter::new().workflow_name("waits_then_steps"))
            .unwrap()
            .executions;
    assert_eq!(
        runs.len(),
        1,
        "the slot is dropped while the paused run is live"
    );
}

#[tokio::test]
async fn a_paused_child_keeps_its_parent_waiting() {
    let (_dir, path) = temp_db();
    let mut f = Fixture::open(&path);
    let parent = f.rt.start_workflow("awaits_child", json!(0)).unwrap();
    let state = f.rt.run_until_blocked(parent).await.unwrap();
    let RunState::WaitingWorkflow(child) = state else {
        panic!("the parent must wait on its child, got {state:?}");
    };
    f.rt.pause_workflow(child, None, "ops").unwrap();

    let state = f.rt.run_until_blocked(parent).await.unwrap();
    assert!(
        matches!(state, RunState::WaitingWorkflow(id) if id == child),
        "{state:?}"
    );
    assert_eq!(f.state(parent), "RUNNING");

    f.rt.send_signal(child, "go", json!(8)).unwrap();
    f.rt.resume_workflow(child, "ops").unwrap();
    let state = f.rt.run_until_blocked(parent).await.unwrap();
    assert!(
        matches!(state, RunState::Completed(ref v) if v == 8),
        "{state:?}"
    );
    let info = waits_then_steps_info();
    assert_replays(&f.rt, child, info.name, info.handler).await;
    let info = awaits_child_info();
    assert_replays(&f.rt, parent, info.name, info.handler).await;
}

#[tokio::test]
async fn a_parent_close_cascade_reaches_a_paused_child() {
    let (_dir, path) = temp_db();
    let mut f = Fixture::open(&path);
    let parent = f.rt.start_workflow("spawns_detached", json!(0)).unwrap();
    f.rt.run_until_idle().await.unwrap();
    let child =
        f.rt.list_executions(&ExecutionFilter::new().workflow_name("waits_then_steps"))
            .unwrap()
            .executions[0]
            .execution_id()
            .unwrap();
    f.rt.pause_workflow(child, None, "ops").unwrap();

    f.rt.terminate(parent, "close").unwrap();
    assert_eq!(f.state(child), "FAILED");
    assert_eq!(pause_columns(&path, child), (None, None, None));
}

#[tokio::test]
async fn an_external_signal_reaches_a_paused_run() {
    let (_dir, path) = temp_db();
    let mut f = Fixture::open(&path);
    let target = f.parked("waits_then_steps").await;
    f.rt.pause_workflow(target, None, "ops").unwrap();

    let sender =
        f.rt.start_workflow("signals_target", json!(target.to_string()))
            .unwrap();
    let state = f.rt.run_until_blocked(sender).await.unwrap();
    assert!(matches!(state, RunState::Completed(_)), "{state:?}");
    assert!(event_names(&f.rt, sender).contains(&"ExternalSignalDelivered"));

    f.rt.resume_workflow(target, "ops").unwrap();
    let state = f.rt.run_until_blocked(target).await.unwrap();
    assert!(
        matches!(state, RunState::Completed(ref v) if v == "external"),
        "{state:?}"
    );
}

#[tokio::test]
async fn an_external_cancel_seals_a_paused_run() {
    let (_dir, path) = temp_db();
    let mut f = Fixture::open(&path);
    let target = f.parked("waits_then_steps").await;
    f.rt.pause_workflow(target, None, "ops").unwrap();

    let sender =
        f.rt.start_workflow("cancels_target", json!(target.to_string()))
            .unwrap();
    f.rt.run_until_blocked(sender).await.unwrap();
    assert_eq!(f.state(target), "CANCELLED");
    assert_eq!(pause_columns(&path, target), (None, None, None));
}

#[tokio::test]
async fn an_external_await_waits_on_a_paused_run() {
    let (_dir, path) = temp_db();
    let mut f = Fixture::open(&path);
    let target = f.parked("waits_then_steps").await;
    f.rt.pause_workflow(target, None, "ops").unwrap();

    let waiter =
        f.rt.start_workflow("awaits_target", json!(target.to_string()))
            .unwrap();
    let state = f.rt.run_until_blocked(waiter).await.unwrap();
    assert!(
        matches!(state, RunState::WaitingWorkflow(id) if id == target),
        "{state:?}"
    );
    assert!(!event_names(&f.rt, waiter).contains(&"ExternalAwaitFailed"));
}
