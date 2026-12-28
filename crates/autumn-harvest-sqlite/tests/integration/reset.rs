//! Reset of a workflow run on the `SQLite` backend.
//!
//! Each test mirrors a rule of the Postgres `reset_workflow_execution`. A
//! reset makes a new run with the same workflow id. The new run copies the
//! source events up to the reset point with the same sequence numbers, then
//! appends `WorkflowResetFork`. The source gets `WorkflowResetTerminated` as
//! its last event and ends `TERMINATED`. No stored event changes. Each new
//! history replays on the core `WorkflowReplayer`.

// The `#[workflow]` macro reads its input through an underscore binding.
#![allow(clippy::used_underscore_binding)]

use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

use autumn_harvest::prelude::*;
use autumn_harvest::reset_plan::{
    ResetPoint, ResetSignalReapplyPolicy, WorkflowResetError, WorkflowResetRequest,
};
use autumn_harvest::testing::{ReplayStatus, WorkflowReplayer};
use autumn_harvest::{ParentClosePolicy, WorkflowHandlerFn};
use autumn_harvest_sqlite::{
    ActivitySpec, ExecutionId, ExecutionOutcome, RunState, SqliteError, SqliteRuntime, StartOptions,
};
use serde_json::{Value, json};

// ── Fixtures ─────────────────────────────────────────────────────────────────

/// Runs `step` three times, then waits for `go` and returns its payload.
#[workflow]
async fn three_steps_then_waits(ctx: &WorkflowContext, n: i64) -> Result<Value, String> {
    for i in 0..3 {
        ctx.execute_activity_raw("step", json!(n + i), "default")
            .await
            .map_err(|e| e.to_string())?;
    }
    ctx.wait_for_signal("go").await.map_err(|e| e.to_string())
}

/// Waits for `go` and returns its payload.
#[workflow]
async fn waits(ctx: &WorkflowContext, _n: i64) -> Result<Value, String> {
    ctx.wait_for_signal("go").await.map_err(|e| e.to_string())
}

/// Runs `step`, then sleeps on a one-hour durable timer.
#[workflow]
async fn steps_then_naps(ctx: &WorkflowContext, n: i64) -> Result<Value, String> {
    ctx.execute_activity_raw("step", json!(n), "default")
        .await
        .map_err(|e| e.to_string())?;
    ctx.timer("nap", 3600).await.map_err(|e| e.to_string())?;
    Ok(json!("woke"))
}

/// Waits for `go`, then fails.
#[workflow]
async fn waits_then_fails(ctx: &WorkflowContext, _n: i64) -> Result<Value, String> {
    let _: Value = ctx.wait_for_signal("go").await.map_err(|e| e.to_string())?;
    Err("boom".to_string())
}

/// Takes the mutex `k`, then waits for `go`.
#[workflow]
async fn holds_the_lock(ctx: &WorkflowContext, _n: i64) -> Result<Value, String> {
    let guard = ctx.mutex("k").acquire().await.map_err(|e| e.to_string())?;
    let go: Value = ctx.wait_for_signal("go").await.map_err(|e| e.to_string())?;
    guard.release();
    Ok(go)
}

/// Spawns `waits` as an awaited child and returns its output.
#[workflow]
async fn awaits_a_child(ctx: &WorkflowContext, _n: i64) -> Result<Value, String> {
    ctx.spawn_child_workflow_raw("waits", json!(0))
        .await
        .map_err(|e| e.to_string())
}

/// Spawns `waits` as a detached child with the `Terminate` policy, then
/// waits for `go`.
#[workflow]
async fn detaches_a_child(ctx: &WorkflowContext, _n: i64) -> Result<Value, String> {
    ctx.spawn_child_workflow_detached_raw("waits", json!(0), ParentClosePolicy::Terminate)
        .map_err(|e| e.to_string())?;
    ctx.wait_for_signal("go").await.map_err(|e| e.to_string())
}

fn temp_db() -> (tempfile::TempDir, std::path::PathBuf) {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("harvest.sqlite3");
    (dir, path)
}

/// Opens a runtime with every fixture. The counter counts `step` calls.
fn runtime(path: &std::path::Path) -> (SqliteRuntime, Arc<AtomicUsize>) {
    let steps = Arc::new(AtomicUsize::new(0));
    let mut rt = SqliteRuntime::open(path).unwrap();
    rt.register_workflow(&three_steps_then_waits_info());
    rt.register_workflow(&waits_info());
    rt.register_workflow(&steps_then_naps_info());
    rt.register_workflow(&waits_then_fails_info());
    rt.register_workflow(&holds_the_lock_info());
    rt.register_workflow(&awaits_a_child_info());
    rt.register_workflow(&detaches_a_child_info());
    let counter = Arc::clone(&steps);
    rt.register_activity_raw(
        "step",
        ActivitySpec::new(1, move |input| {
            counter.fetch_add(1, Ordering::SeqCst);
            Ok(input)
        }),
    );
    (rt, steps)
}

fn request(event_id: i64) -> WorkflowResetRequest {
    WorkflowResetRequest {
        reset_to_event_id: Some(event_id),
        reset_point: None,
        reason: "bad deploy".to_string(),
        operator_id: "oncall".to_string(),
        signal_reapply: ResetSignalReapplyPolicy::Drop,
        allow_terminal_source: false,
    }
}

/// Starts `workflow` and drives it until it blocks.
async fn start_blocked(rt: &mut SqliteRuntime, workflow: &str) -> ExecutionId {
    let exec = rt.start_workflow(workflow, json!(7)).unwrap();
    let state = rt.run_until_blocked(exec).await.unwrap();
    assert!(
        matches!(state, RunState::WaitingSignal(_) | RunState::WaitingTimer),
        "the run must block, got {state:?}"
    );
    exec
}

/// The stored `event_json` rows of `exec`, in `seq` order.
fn event_rows(path: &std::path::Path, exec: ExecutionId) -> Vec<(i64, String)> {
    let raw = rusqlite::Connection::open(path).unwrap();
    let mut stmt = raw
        .prepare("SELECT seq, event_json FROM harvest_events WHERE exec_id = ?1 ORDER BY seq")
        .unwrap();
    stmt.query_map([exec.to_string()], |r| Ok((r.get(0)?, r.get(1)?)))
        .unwrap()
        .map(Result::unwrap)
        .collect()
}

/// One column of the execution row of `exec`, read raw.
fn column(path: &std::path::Path, exec: ExecutionId, name: &str) -> Option<String> {
    let raw = rusqlite::Connection::open(path).unwrap();
    raw.query_row(
        &format!("SELECT {name} FROM harvest_executions WHERE exec_id = ?1"),
        [exec.to_string()],
        |r| r.get(0),
    )
    .unwrap()
}

/// A count read from a raw connection, with `exec` bound to `?1`.
fn count(path: &std::path::Path, sql: &str, exec: ExecutionId) -> i64 {
    let raw = rusqlite::Connection::open(path).unwrap();
    raw.query_row(sql, [exec.to_string()], |r| r.get(0))
        .unwrap()
}

fn execution_count(path: &std::path::Path) -> i64 {
    let raw = rusqlite::Connection::open(path).unwrap();
    raw.query_row("SELECT COUNT(*) FROM harvest_executions", [], |r| r.get(0))
        .unwrap()
}

/// Appends `event` to the history of `exec` through a raw connection, as the
/// Postgres test appends through the store.
fn append_raw(path: &std::path::Path, exec: ExecutionId, event: &WorkflowEvent) {
    let raw = rusqlite::Connection::open(path).unwrap();
    raw.execute(
        "INSERT INTO harvest_events (exec_id, seq, event_json) VALUES \
         (?1, (SELECT MAX(seq) + 1 FROM harvest_events WHERE exec_id = ?1), ?2)",
        [exec.to_string(), serde_json::to_string(event).unwrap()],
    )
    .unwrap();
}

async fn assert_replays(history: Vec<WorkflowEvent>, name: &str, handler: WorkflowHandlerFn) {
    let report = WorkflowReplayer::new()
        .register_fn(name, handler)
        .replay_from_events(history)
        .await;
    assert!(
        matches!(report.status, ReplayStatus::ReplaySucceeded),
        "{report}"
    );
}

fn reset_error(error: SqliteError) -> WorkflowResetError {
    match error {
        SqliteError::Reset(inner) => inner,
        other => panic!("expected a reset refusal, got {other:?}"),
    }
}

// ── The fork and the seal ────────────────────────────────────────────────────

// Mirrors `reset_forks_200_event_execution_and_tears_down_source`.
#[tokio::test]
async fn a_reset_forks_the_run_and_seals_the_source() {
    let (_dir, path) = temp_db();
    let (mut rt, steps) = runtime(&path);
    let exec = start_blocked(&mut rt, "three_steps_then_waits").await;
    assert_eq!(steps.load(Ordering::SeqCst), 3);
    let source_before = event_rows(&path, exec);
    // Each step writes a schedule, a start and a completion.
    assert_eq!(source_before.len(), 10, "{source_before:?}");

    let result = rt.reset(exec, request(6)).unwrap();
    let fork = result.new_exec_id;

    assert_ne!(fork, exec);
    assert_eq!(result.reset_from_exec_id, exec);
    assert_eq!(result.reset_to_event_id, 6);
    assert_eq!(result.events_carried_over, 7);
    assert_eq!(result.source_signals_dropped, 0);
    assert_eq!(result.source_signals_buffered, 0);

    // The source keeps every row and gains one sealing event.
    let source_after = event_rows(&path, exec);
    assert_eq!(&source_after[..10], &source_before[..]);
    assert_eq!(source_after.len(), 11);
    let sealed = rt.load_history(exec).unwrap();
    assert!(
        matches!(
            sealed.last(),
            Some(WorkflowEvent::WorkflowResetTerminated { reset_to_exec_id, reason, operator_id })
                if *reset_to_exec_id == fork && reason == "bad deploy" && operator_id == "oncall"
        ),
        "{sealed:?}"
    );
    assert_eq!(column(&path, exec, "state").as_deref(), Some("TERMINATED"));
    assert_eq!(
        column(&path, exec, "error"),
        Some(format!("workflow reset to {fork}: bad deploy"))
    );
    assert_eq!(column(&path, exec, "output_json"), None);
    let closed =
        "SELECT COUNT(*) FROM harvest_executions WHERE exec_id = ?1 AND closed_at IS NOT NULL";
    assert_eq!(count(&path, closed, exec), 1);
    assert!(matches!(
        rt.outcome(exec).unwrap(),
        ExecutionOutcome::Terminated(_)
    ));

    // The fork copies the prefix byte for byte, with the same seq values.
    let fork_rows = event_rows(&path, fork);
    assert_eq!(fork_rows.len(), 8);
    assert_eq!(&fork_rows[..7], &source_before[..7]);
    let fork_history = rt.load_history(fork).unwrap();
    assert!(
        matches!(
            &fork_history[7],
            WorkflowEvent::WorkflowResetFork { reset_from_exec_id, reset_to_event_id, reason, operator_id }
                if *reset_from_exec_id == exec && *reset_to_event_id == 6
                    && reason == "bad deploy" && operator_id == "oncall"
        ),
        "{fork_history:?}"
    );
    assert_eq!(column(&path, fork, "state").as_deref(), Some("RUNNING"));
    assert_eq!(
        column(&path, fork, "workflow_id"),
        column(&path, exec, "workflow_id")
    );
    assert_eq!(
        column(&path, fork, "workflow_name").as_deref(),
        Some("three_steps_then_waits")
    );
    assert_eq!(
        column(&path, fork, "start_source").as_deref(),
        Some("reset")
    );
    assert_eq!(
        column(&path, fork, "start_source_ref"),
        Some(exec.to_string())
    );
    assert_eq!(column(&path, fork, "input_json").as_deref(), Some("7"));

    // The fork runs the third step again with the current code.
    let state = rt.run_until_blocked(fork).await.unwrap();
    assert!(
        matches!(&state, RunState::WaitingSignal(name) if name == "go"),
        "{state:?}"
    );
    assert_eq!(steps.load(Ordering::SeqCst), 4);
    rt.send_signal(fork, "go", json!("ok")).unwrap();
    let state = rt.run_until_blocked(fork).await.unwrap();
    assert!(matches!(state, RunState::Completed(_)), "{state:?}");

    assert_replays(
        rt.load_history(fork).unwrap(),
        "three_steps_then_waits",
        three_steps_then_waits_info().handler,
    )
    .await;
}

// A reset keeps the memo and the search attributes, as Postgres does.
#[tokio::test]
async fn a_reset_keeps_the_memo_and_the_search_attributes() {
    let (_dir, path) = temp_db();
    let (mut rt, _steps) = runtime(&path);
    let exec = rt
        .start_workflow_with_options(
            "waits",
            json!(1),
            StartOptions::new()
                .workflow_id("order-1")
                .memo(json!({"team": "billing"}))
                .search_attribute("tier", json!("gold")),
        )
        .unwrap()
        .exec_id;
    rt.run_until_blocked(exec).await.unwrap();

    let fork = rt.reset(exec, request(0)).unwrap().new_exec_id;

    assert_eq!(
        column(&path, fork, "workflow_id").as_deref(),
        Some("order-1")
    );
    assert_eq!(
        column(&path, fork, "memo").as_deref(),
        Some(r#"{"team":"billing"}"#)
    );
    assert_eq!(
        column(&path, fork, "search_attrs").as_deref(),
        Some(r#"{"tier":"gold"}"#)
    );
    assert_eq!(column(&path, fork, "schedule_name"), None);
    assert_eq!(column(&path, fork, "parent_exec_id"), None);
}

// Twin of `reset_strips_stale_nd_diagnostic_search_attrs_from_fork`. A
// reset is the escalation path of a run that a replay divergence blocks.
// The fork has never diverged, so it drops the six diagnostic keys. It keeps
// each other search attribute.
#[tokio::test]
async fn a_reset_strips_the_divergence_diagnostic_from_the_fork() {
    let (_dir, path) = temp_db();
    let (mut rt, _steps) = runtime(&path);
    let exec = rt
        .start_workflow_with_options(
            "waits",
            json!(1),
            StartOptions::new()
                .search_attribute("failure_cause", json!("non_determinism"))
                .search_attribute("event_index", json!(3))
                .search_attribute("expected", json!("ActivityScheduled"))
                .search_attribute("actual", json!("TimerStarted"))
                .search_attribute("workflow_type", json!("waits"))
                .search_attribute("build_id", json!("v2.0.0"))
                .search_attribute("tenant", json!("acme")),
        )
        .unwrap()
        .exec_id;
    rt.run_until_blocked(exec).await.unwrap();

    let fork = rt.reset(exec, request(0)).unwrap().new_exec_id;

    assert_eq!(
        column(&path, fork, "search_attrs").as_deref(),
        Some(r#"{"tenant":"acme"}"#)
    );
}

// A reset removes the unfired timers of the source and counts them.
#[tokio::test]
async fn a_reset_removes_the_source_timer() {
    let (_dir, path) = temp_db();
    let (mut rt, _steps) = runtime(&path);
    let exec = start_blocked(&mut rt, "steps_then_naps").await;
    let timers = "SELECT COUNT(*) FROM harvest_timers WHERE exec_id = ?1 AND fired = 0";
    assert_eq!(count(&path, timers, exec), 1);

    // Event 3 is the completion of the step, after its start.
    let result = rt.reset(exec, request(3)).unwrap();

    assert_eq!(result.source_timers_removed, 1);
    assert_eq!(count(&path, timers, exec), 0);
    let state = rt.run_until_blocked(result.new_exec_id).await.unwrap();
    assert!(matches!(state, RunState::WaitingTimer), "{state:?}");
    assert_eq!(count(&path, timers, result.new_exec_id), 1);
    let later = jiff::Timestamp::now() + jiff::SignedDuration::from_hours(2);
    let state = rt
        .run_until_blocked_as_of(result.new_exec_id, later)
        .await
        .unwrap();
    assert!(matches!(state, RunState::Completed(_)), "{state:?}");
    assert_replays(
        rt.load_history(result.new_exec_id).unwrap(),
        "steps_then_naps",
        steps_then_naps_info().handler,
    )
    .await;
}

// ── Signals ──────────────────────────────────────────────────────────────────

// Mirrors `reset_fork_completes_with_current_code_and_observes_buffered_signal`.
#[tokio::test]
async fn a_buffered_signal_reaches_the_fork() {
    let (_dir, path) = temp_db();
    let (mut rt, _steps) = runtime(&path);
    let exec = start_blocked(&mut rt, "three_steps_then_waits").await;
    rt.send_signal(exec, "go", json!({"approved": true}))
        .unwrap();

    let mut buffered = request(6);
    buffered.signal_reapply = ResetSignalReapplyPolicy::Buffer;
    let result = rt.reset(exec, buffered).unwrap();

    assert_eq!(result.source_signals_buffered, 1);
    assert_eq!(result.source_signals_dropped, 0);
    let undelivered = "SELECT COUNT(*) FROM harvest_signals WHERE exec_id = ?1 AND delivered = 0";
    assert_eq!(count(&path, undelivered, exec), 0);
    assert_eq!(count(&path, undelivered, result.new_exec_id), 1);
    let state = rt.run_until_blocked(result.new_exec_id).await.unwrap();
    assert!(
        matches!(&state, RunState::Completed(out) if *out == json!({"approved": true})),
        "{state:?}"
    );
    let fork_history = rt.load_history(result.new_exec_id).unwrap();
    let received = fork_history
        .iter()
        .filter(|e| matches!(e, WorkflowEvent::SignalReceived { .. }))
        .count();
    assert_eq!(received, 1);
    assert_replays(
        fork_history,
        "three_steps_then_waits",
        three_steps_then_waits_info().handler,
    )
    .await;
}

// With `drop`, the staged signal stays on the source, consumed, and the
// fork waits.
#[tokio::test]
async fn a_dropped_signal_never_reaches_the_fork() {
    let (_dir, path) = temp_db();
    let (mut rt, _steps) = runtime(&path);
    let exec = start_blocked(&mut rt, "three_steps_then_waits").await;
    rt.send_signal(exec, "go", json!(1)).unwrap();

    let result = rt.reset(exec, request(6)).unwrap();

    assert_eq!(result.source_signals_dropped, 1);
    assert_eq!(result.source_signals_buffered, 0);
    let all = "SELECT COUNT(*) FROM harvest_signals WHERE exec_id = ?1";
    let undelivered = "SELECT COUNT(*) FROM harvest_signals WHERE exec_id = ?1 AND delivered = 0";
    assert_eq!(count(&path, all, exec), 1);
    assert_eq!(count(&path, undelivered, exec), 0);
    assert_eq!(count(&path, all, result.new_exec_id), 0);
    let state = rt.run_until_blocked(result.new_exec_id).await.unwrap();
    assert!(
        matches!(&state, RunState::WaitingSignal(name) if name == "go"),
        "{state:?}"
    );
}

// ── Refusals ─────────────────────────────────────────────────────────────────

// Mirrors `reset_rejects_unresolved_side_effect_boundary_with_hint`.
#[tokio::test]
async fn a_reset_at_an_open_side_effect_names_the_nearest_boundaries() {
    let (_dir, path) = temp_db();
    let (mut rt, _steps) = runtime(&path);
    let exec = start_blocked(&mut rt, "waits").await;
    let activity_id = ActivityExecId::new();
    append_raw(
        &path,
        exec,
        &WorkflowEvent::ActivityScheduled {
            activity_id,
            name: "charge_card".into(),
            input: Value::Null,
            queue: "default".into(),
            result_cap: None,
        },
    );
    let executions = execution_count(&path);

    let error = reset_error(rt.reset(exec, request(1)).unwrap_err());

    let WorkflowResetError::InvalidPoint(invalid) = error else {
        panic!("expected an invalid point, got {error:?}");
    };
    assert_eq!(invalid.nearest_valid_before, Some(0));
    assert_eq!(invalid.nearest_valid_after, None);
    assert_eq!(invalid.unresolved_side_effects[0].kind, "ActivityScheduled");
    assert_eq!(
        invalid.unresolved_side_effects[0].side_effect_id,
        activity_id.to_string()
    );
    assert_eq!(event_rows(&path, exec).len(), 2);
    assert_eq!(execution_count(&path), executions);
    assert_eq!(column(&path, exec, "state").as_deref(), Some("RUNNING"));
}

// A point past the end of the history is refused with the range.
#[tokio::test]
async fn a_reset_past_the_history_is_refused() {
    let (_dir, path) = temp_db();
    let (mut rt, _steps) = runtime(&path);
    let exec = start_blocked(&mut rt, "waits").await;

    let error = reset_error(rt.reset(exec, request(5)).unwrap_err());

    assert_eq!(
        error.to_string(),
        "reset_to_event_id 5 is outside history range 0..=0"
    );
}

// Mirrors `reset_on_terminal_source_returns_conflict`.
#[tokio::test]
async fn a_terminal_source_is_refused() {
    let (_dir, path) = temp_db();
    let (mut rt, _steps) = runtime(&path);
    let exec = start_blocked(&mut rt, "waits").await;
    rt.send_signal(exec, "go", json!(1)).unwrap();
    rt.run_until_blocked(exec).await.unwrap();

    let error = reset_error(rt.reset(exec, request(0)).unwrap_err());

    assert!(
        matches!(&error, WorkflowResetError::TerminalSource { exec_id, state }
            if *exec_id == exec && state == "COMPLETED"),
        "{error:?}"
    );
    assert!(error.to_string().contains("terminal"));
    assert_eq!(execution_count(&path), 1);
}

// The opt-in that batch reset and DAG retry use admits a failed source and
// seals it `TERMINATED`. The public request refuses it.
#[tokio::test]
async fn a_failed_source_needs_the_terminal_opt_in() {
    let (_dir, path) = temp_db();
    let (mut rt, _steps) = runtime(&path);
    let exec = start_blocked(&mut rt, "waits_then_fails").await;
    rt.send_signal(exec, "go", json!(1)).unwrap();
    rt.run_until_blocked(exec).await.unwrap();
    assert_eq!(column(&path, exec, "state").as_deref(), Some("FAILED"));

    let error = reset_error(rt.reset(exec, request(0)).unwrap_err());
    assert!(
        matches!(&error, WorkflowResetError::TerminalSource { state, .. } if state == "FAILED"),
        "{error:?}"
    );

    let mut allowed = request(0);
    allowed.allow_terminal_source = true;
    let result = rt.reset(exec, allowed).unwrap();

    assert_eq!(column(&path, exec, "state").as_deref(), Some("TERMINATED"));
    assert_eq!(
        column(&path, exec, "error"),
        Some(format!(
            "workflow reset to {}: bad deploy",
            result.new_exec_id
        ))
    );
    let state = rt.run_until_blocked(result.new_exec_id).await.unwrap();
    assert!(
        matches!(&state, RunState::WaitingSignal(name) if name == "go"),
        "{state:?}"
    );
    // The sealed history still replays to its recorded failure. The reset
    // marker after it is a terminal lifecycle event, so replay skips it.
    let report = WorkflowReplayer::new()
        .register_fn("waits_then_fails", waits_then_fails_info().handler)
        .replay_from_events(rt.load_history(exec).unwrap())
        .await;
    assert!(
        matches!(&report.status, ReplayStatus::WorkflowFailed { error, .. } if error == "boom"),
        "{report}"
    );
}

// A child run is refused, as on Postgres.
#[tokio::test]
async fn a_child_run_is_refused() {
    let (_dir, path) = temp_db();
    let (mut rt, _steps) = runtime(&path);
    let parent = rt.start_workflow("awaits_a_child", json!(0)).unwrap();
    rt.run_until_idle().await.unwrap();
    let raw = rusqlite::Connection::open(&path).unwrap();
    let child: String = raw
        .query_row(
            "SELECT exec_id FROM harvest_executions WHERE parent_exec_id = ?1",
            [parent.to_string()],
            |r| r.get(0),
        )
        .unwrap();
    let child: ExecutionId = child.parse().unwrap();

    let error = reset_error(rt.reset(child, request(0)).unwrap_err());

    assert!(
        matches!(&error, WorkflowResetError::ChildWorkflow { exec_id, parent_id }
            if *exec_id == child && *parent_id == parent.as_uuid()),
        "{error:?}"
    );
}

// A run that holds a durable mutex is refused, and nothing is sealed.
#[tokio::test]
async fn a_run_that_holds_a_mutex_is_refused() {
    let (_dir, path) = temp_db();
    let (mut rt, _steps) = runtime(&path);
    let exec = start_blocked(&mut rt, "holds_the_lock").await;

    let error = reset_error(rt.reset(exec, request(0)).unwrap_err());

    assert!(
        matches!(&error, WorkflowResetError::HolderHoldsMutex { exec_id, key }
            if *exec_id == exec && key == "k"),
        "{error:?}"
    );
    assert_eq!(column(&path, exec, "state").as_deref(), Some("RUNNING"));
    assert_eq!(execution_count(&path), 1);
}

// A preview of a run that holds a durable mutex is refused, as on Postgres.
#[tokio::test]
async fn a_preview_of_a_run_that_holds_a_mutex_is_refused() {
    let (_dir, path) = temp_db();
    let (mut rt, _steps) = runtime(&path);
    let exec = start_blocked(&mut rt, "holds_the_lock").await;

    let error = reset_error(rt.preview_reset(exec, request(0)).unwrap_err());

    assert!(
        matches!(&error, WorkflowResetError::HolderHoldsMutex { exec_id, key }
            if *exec_id == exec && key == "k"),
        "{error:?}"
    );
}

// The order of the two refusals follows Postgres. A preview checks the mutex
// before the point. A reset checks the point before the mutex.
#[tokio::test]
async fn a_held_mutex_and_a_bad_point_refuse_in_the_postgres_order() {
    let (_dir, path) = temp_db();
    let (mut rt, _steps) = runtime(&path);
    let exec = start_blocked(&mut rt, "holds_the_lock").await;

    let preview = reset_error(rt.preview_reset(exec, request(999)).unwrap_err());
    let reset = reset_error(rt.reset(exec, request(999)).unwrap_err());

    assert!(
        matches!(preview, WorkflowResetError::HolderHoldsMutex { .. }),
        "{preview:?}"
    );
    assert!(
        matches!(reset, WorkflowResetError::InvalidPoint(_)),
        "{reset:?}"
    );
    assert_eq!(column(&path, exec, "state").as_deref(), Some("RUNNING"));
}

// Mirrors `reset_refuses_an_erased_source_with_no_opt_in`.
#[tokio::test]
async fn an_erased_source_is_refused() {
    let (_dir, path) = temp_db();
    let (mut rt, _steps) = runtime(&path);
    let exec = start_blocked(&mut rt, "waits").await;
    let raw = rusqlite::Connection::open(&path).unwrap();
    raw.execute(
        "UPDATE harvest_executions SET input_json = '{\"_harvest_erased\":true}' \
         WHERE exec_id = ?1",
        [exec.to_string()],
    )
    .unwrap();

    let error = reset_error(rt.reset(exec, request(0)).unwrap_err());
    assert!(
        matches!(&error, WorkflowResetError::ErasedSource { exec_id } if *exec_id == exec),
        "{error:?}"
    );
    // Mirrors `preview_refuses_an_erased_source`.
    let error = reset_error(rt.preview_reset(exec, request(0)).unwrap_err());
    assert!(
        matches!(error, WorkflowResetError::ErasedSource { .. }),
        "{error:?}"
    );
}

// An unknown run is not found.
#[tokio::test]
async fn an_unknown_run_is_not_found() {
    let (_dir, path) = temp_db();
    let (mut rt, _steps) = runtime(&path);
    let missing = ExecutionId::new();

    let error = rt.reset(missing, request(0)).unwrap_err();

    assert!(
        matches!(error, SqliteError::ExecutionNotFound(id) if id == missing),
        "{error:?}"
    );
}

// Mirrors `a_reset_that_reaches_a_history_cap_is_refused`. The source has one
// event, so it stays under a cap of two. The reset copies that event and adds
// its marker, so the new run reaches the cap. The refusal leaves the source
// running, and one more event of room admits the same reset.
#[tokio::test]
async fn a_reset_that_reaches_a_history_cap_is_refused() {
    let (_dir, path) = temp_db();
    let (mut rt, _steps) = runtime(&path);
    let exec = start_blocked(&mut rt, "waits").await;
    let before = event_rows(&path, exec);
    assert_eq!(before.len(), 1, "{before:?}");
    rt.set_history_event_hard_cap(Some(2));

    let error = reset_error(rt.reset(exec, request(0)).unwrap_err());

    assert!(
        matches!(
            error,
            WorkflowResetError::HistoryCapReached {
                measure: "events",
                observed: 2,
                cap: 2,
            }
        ),
        "{error:?}"
    );
    assert_eq!(column(&path, exec, "state").as_deref(), Some("RUNNING"));
    assert_eq!(event_rows(&path, exec), before);
    assert_eq!(execution_count(&path), 1);

    rt.set_history_event_hard_cap(Some(3));
    let result = rt.reset(exec, request(0)).unwrap();
    assert_eq!(event_rows(&path, result.new_exec_id).len(), 2);
    assert_eq!(column(&path, exec, "state").as_deref(), Some("TERMINATED"));
}

// ── Other source states ──────────────────────────────────────────────────────

// A paused run can be reset without a resume, as on Postgres. The seal
// clears its pause record.
#[tokio::test]
async fn a_paused_run_can_be_reset() {
    let (_dir, path) = temp_db();
    let (mut rt, _steps) = runtime(&path);
    let exec = start_blocked(&mut rt, "waits").await;
    rt.pause_workflow(exec, Some("look"), "ops").unwrap();

    let result = rt.reset(exec, request(0)).unwrap();

    assert_eq!(column(&path, exec, "state").as_deref(), Some("TERMINATED"));
    assert_eq!(column(&path, exec, "pause_actor"), None);
    assert_eq!(column(&path, exec, "pause_reason"), None);
    // The paused marker is past the reset point, so the fork runs at once.
    let state = rt.run_until_blocked(result.new_exec_id).await.unwrap();
    assert!(
        matches!(&state, RunState::WaitingSignal(name) if name == "go"),
        "{state:?}"
    );
}

// The seal applies the parent-close policy of a detached child, as the
// Postgres cascade does.
#[tokio::test]
async fn the_seal_applies_the_parent_close_policy() {
    let (_dir, path) = temp_db();
    let (mut rt, _steps) = runtime(&path);
    let exec = rt.start_workflow("detaches_a_child", json!(0)).unwrap();
    rt.run_until_blocked(exec).await.unwrap();
    let raw = rusqlite::Connection::open(&path).unwrap();
    let child: String = raw
        .query_row(
            "SELECT exec_id FROM harvest_executions WHERE parent_exec_id = ?1",
            [exec.to_string()],
            |r| r.get(0),
        )
        .unwrap();
    let child: ExecutionId = child.parse().unwrap();

    rt.reset(exec, request(0)).unwrap();

    assert_ne!(column(&path, child, "state").as_deref(), Some("RUNNING"));
    let sealed = rt.load_history(exec).unwrap();
    assert!(
        matches!(sealed.last(), Some(WorkflowEvent::ChildWorkflowCascadeApplied { child_id, .. }) if *child_id == child),
        "{sealed:?}"
    );
}

// A blank reason and operator take the Postgres defaults.
#[tokio::test]
async fn a_blank_reason_takes_the_default() {
    let (_dir, path) = temp_db();
    let (mut rt, _steps) = runtime(&path);
    let exec = start_blocked(&mut rt, "waits").await;
    let mut blank = request(0);
    blank.reason = "  ".to_string();
    blank.operator_id = String::new();

    let result = rt.reset(exec, blank).unwrap();

    assert_eq!(
        column(&path, exec, "error"),
        Some(format!(
            "workflow reset to {}: workflow reset requested",
            result.new_exec_id
        ))
    );
    let fork_history = rt.load_history(result.new_exec_id).unwrap();
    assert!(
        matches!(fork_history.last(), Some(WorkflowEvent::WorkflowResetFork { operator_id, .. }) if operator_id == "unknown"),
        "{fork_history:?}"
    );
}

// ── Reset points and the preview ─────────────────────────────────────────────

// `FirstActivityRun` resolves to the event before the first schedule.
// `LastWorkflowTask` resolves to the last valid boundary.
#[tokio::test]
async fn logical_reset_points_resolve_against_the_history() {
    let (_dir, path) = temp_db();
    let (mut rt, _steps) = runtime(&path);
    let first = start_blocked(&mut rt, "three_steps_then_waits").await;
    let mut by_name = request(0);
    by_name.reset_to_event_id = None;
    by_name.reset_point = Some(ResetPoint::FirstActivityRun {
        activity_name: "step".to_string(),
    });
    let result = rt.reset(first, by_name).unwrap();
    assert_eq!(result.reset_to_event_id, 0);
    assert_eq!(result.events_carried_over, 1);

    let second = start_blocked(&mut rt, "three_steps_then_waits").await;
    let mut last = request(0);
    last.reset_to_event_id = None;
    last.reset_point = Some(ResetPoint::LastWorkflowTask);
    let result = rt.reset(second, last).unwrap();
    assert_eq!(result.reset_to_event_id, 9);
    assert_eq!(event_rows(&path, result.new_exec_id).len(), 11);
}

// The preview counts the side effects of the source and writes nothing.
#[tokio::test]
async fn the_preview_counts_side_effects_and_writes_nothing() {
    let (_dir, path) = temp_db();
    let (mut rt, _steps) = runtime(&path);
    let exec = start_blocked(&mut rt, "steps_then_naps").await;
    rt.send_signal(exec, "late", json!(1)).unwrap();
    let rows = event_rows(&path, exec);
    let executions = execution_count(&path);

    let plan = rt.preview_reset(exec, request(3)).unwrap();

    assert_eq!(plan.reset_to_event_id, 3);
    assert_eq!(plan.events_carried_over, 4);
    assert_eq!(plan.source_tasks_to_cancel, 0);
    assert_eq!(plan.source_timers_to_remove, 1);
    assert_eq!(plan.source_signals_to_drop, 1);
    assert_eq!(plan.source_signals_to_buffer, 0);
    assert_eq!(event_rows(&path, exec), rows);
    assert_eq!(execution_count(&path), executions);
    assert_eq!(column(&path, exec, "state").as_deref(), Some("RUNNING"));

    let mut buffered = request(3);
    buffered.signal_reapply = ResetSignalReapplyPolicy::Buffer;
    let plan = rt.preview_reset(exec, buffered).unwrap();
    assert_eq!(plan.source_signals_to_drop, 0);
    assert_eq!(plan.source_signals_to_buffer, 1);
}

// The reset survives a reopen: the fork runs from the file alone.
#[tokio::test]
async fn the_fork_runs_after_a_reopen() {
    let (_dir, path) = temp_db();
    let fork = {
        let (mut rt, _steps) = runtime(&path);
        let exec = start_blocked(&mut rt, "three_steps_then_waits").await;
        rt.reset(exec, request(3)).unwrap().new_exec_id
    };
    let (mut rt, steps) = runtime(&path);

    let state = rt.run_until_blocked(fork).await.unwrap();

    assert!(
        matches!(&state, RunState::WaitingSignal(name) if name == "go"),
        "{state:?}"
    );
    assert_eq!(steps.load(Ordering::SeqCst), 2);
}
