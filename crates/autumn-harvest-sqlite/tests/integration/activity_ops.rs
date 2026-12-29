//! The operator retry-now and fail-now of one activity task on SQLite.
//!
//! Each retry-now test mirrors a Postgres test of `retry_now_tests.rs`. The
//! fail-now tests mirror the runtime rules that `fail_now_integration.rs`
//! checks over HTTP. A fail-now needs a `RUNNING` row. A body holds the
//! runtime while it runs, so a test marks the row `RUNNING` through a raw
//! connection, as the Postgres tests seed one.

// The `#[workflow]` macro reads its input through an underscore binding.
#![allow(clippy::used_underscore_binding)]
#![allow(clippy::unused_async)]

use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

use autumn_harvest::policy::{JitterPolicy, RetryPolicy};
use autumn_harvest::prelude::*;
use autumn_harvest_sqlite::{ActivitySpec, SqliteError, SqliteRuntime};
use serde_json::json;

use super::dispatch_support::{
    T0, TestClock, assert_completed, assert_replays, assert_waiting, count, file_runtime,
    task_column, task_states,
};

// ── Fixtures ─────────────────────────────────────────────────────────────────

/// A 60 s fixed backoff, so a failed attempt waits a minute.
#[activity(retry = RetryPolicy::fixed(3, Duration::from_secs(60)).with_jitter(JitterPolicy::None))]
async fn flaky(_ctx: &ActivityContext, n: i64) -> Result<i64, String> {
    Ok(n)
}

/// Runs `flaky` and doubles its output.
#[workflow]
async fn flaky_wf(ctx: &WorkflowContext, n: i64) -> Result<i64, String> {
    let out: i64 = ctx
        .execute_activity(&flaky_info(), n)
        .await
        .map_err(|e| e.to_string())?;
    Ok(out * 2)
}

/// Runs the `hung` activity, which a hold keeps from a claim. A failure is a
/// value, so the run completes on its own failure path.
#[workflow]
async fn hung_wf(ctx: &WorkflowContext, n: i64) -> Result<String, String> {
    match ctx.execute_activity_raw("hung", json!(n), "default").await {
        Ok(out) => Ok(format!("ok:{out}")),
        Err(e) => Ok(format!("failed:{e}")),
    }
}

/// A runtime whose `flaky` body fails on its first call only.
struct Fixture {
    rt: SqliteRuntime,
    clock: TestClock,
    path: std::path::PathBuf,
    calls: Arc<AtomicUsize>,
    _dir: tempfile::TempDir,
}

impl Fixture {
    fn new() -> Self {
        let dir = tempfile::tempdir().unwrap();
        let (mut rt, path) = file_runtime(&dir);
        let clock = TestClock::install(&mut rt, T0);
        rt.register_workflow(&flaky_wf_info());
        rt.register_workflow(&hung_wf_info());
        let calls = Arc::new(AtomicUsize::new(0));
        let body_calls = Arc::clone(&calls);
        rt.register_activity_raw(
            "flaky",
            ActivitySpec::new(3, move |input: serde_json::Value| {
                if body_calls.fetch_add(1, Ordering::SeqCst) == 0 {
                    Err("transient".to_owned())
                } else {
                    Ok(json!(input.as_i64().unwrap()))
                }
            }),
        );
        rt.register_activity_raw(
            "hung",
            ActivitySpec::new(1, |_: serde_json::Value| Ok(json!("ran"))),
        );
        // The hold keeps each `hung` task `PENDING`, so a test can mark it
        // `RUNNING` with no body in flight.
        rt.pause_activity("hung", "a test hold", "test").unwrap();
        Self {
            rt,
            clock,
            path,
            calls,
            _dir: dir,
        }
    }

    /// A `flaky_wf` run whose task waits out its 60 s backoff.
    async fn backing_off(&mut self) -> (ExecutionId, uuid::Uuid) {
        let exec = self.rt.start_workflow("flaky_wf", json!(21)).unwrap();
        let state = self.rt.run_until_blocked(exec).await.unwrap();
        assert_waiting(&state, "the failed attempt backs off");
        assert_eq!(self.run_at(exec), Some(T0 + 60_000), "a 60 s backoff");
        (exec, self.task_id(exec))
    }

    /// A `hung_wf` run whose `hung` task is `RUNNING`.
    async fn running(&mut self) -> (ExecutionId, uuid::Uuid) {
        let exec = self.rt.start_workflow("hung_wf", json!(7)).unwrap();
        self.rt.run_until_blocked(exec).await.unwrap();
        self.set_state(exec, "RUNNING");
        (exec, self.task_id(exec))
    }

    fn task_id(&self, exec: ExecutionId) -> uuid::Uuid {
        let ids = task_column(&self.path, exec, "task_id");
        ids[0].as_deref().unwrap().parse().unwrap()
    }

    fn run_at(&self, exec: ExecutionId) -> Option<i64> {
        task_column(&self.path, exec, "run_at")[0]
            .as_deref()
            .map(|raw| raw.parse().unwrap())
    }

    fn attempt(&self, exec: ExecutionId) -> String {
        task_column(&self.path, exec, "attempt")[0].clone().unwrap()
    }

    fn set_state(&self, exec: ExecutionId, state: &str) {
        let raw = rusqlite::Connection::open(&self.path).unwrap();
        raw.execute(
            "UPDATE harvest_tasks SET state = ?2 WHERE exec_id = ?1",
            [exec.to_string(), state.to_owned()],
        )
        .unwrap();
    }
}

// ── Retry-now ────────────────────────────────────────────────────────────────

#[tokio::test]
async fn backing_off_task_is_advanced_to_now() {
    let mut fx = Fixture::new();
    let (exec, task_id) = fx.backing_off().await;

    let outcome = fx.rt.retry_activity_now(exec, task_id).unwrap();
    assert!(outcome.advanced, "{outcome:?}");
    assert!(!outcome.already_eligible, "{outcome:?}");
    assert_eq!(outcome.task_id, task_id);
    assert_eq!(outcome.queue_name, "default");
    assert_eq!(outcome.scheduled_at.as_millisecond(), fx.clock.now());
    assert_eq!(fx.run_at(exec), Some(fx.clock.now()), "run_at is now");

    // The retry runs at once, with no move of the clock.
    let state = fx.rt.run_until_blocked(exec).await.unwrap();
    assert_completed(&state, &json!(42), "the forced retry completes the run");
    assert_eq!(fx.calls.load(Ordering::SeqCst), 2);
    assert_replays(
        "flaky_wf",
        flaky_wf_info().handler,
        fx.rt.load_history(exec).unwrap(),
    )
    .await;
}

#[tokio::test]
async fn attempt_counter_is_not_changed() {
    let mut fx = Fixture::new();
    let (exec, task_id) = fx.backing_off().await;
    let before = fx.attempt(exec);

    fx.rt.retry_activity_now(exec, task_id).unwrap();
    assert_eq!(fx.attempt(exec), before, "retry-now keeps the attempt");
    assert_eq!(task_states(&fx.path, exec), ["PENDING"]);
}

#[tokio::test]
async fn already_eligible_task_is_idempotent_no_op() {
    let mut fx = Fixture::new();
    let (exec, task_id) = fx.backing_off().await;
    fx.clock.advance(61_000);

    let outcome = fx.rt.retry_activity_now(exec, task_id).unwrap();
    assert!(!outcome.advanced, "{outcome:?}");
    assert!(outcome.already_eligible, "{outcome:?}");
    assert_eq!(outcome.scheduled_at.as_millisecond(), T0 + 60_000);
    assert_eq!(fx.run_at(exec), Some(T0 + 60_000), "nothing moves");
}

#[tokio::test]
async fn idempotent_second_call_also_succeeds() {
    let mut fx = Fixture::new();
    let (exec, task_id) = fx.backing_off().await;

    let first = fx.rt.retry_activity_now(exec, task_id).unwrap();
    assert!(first.advanced);
    let second = fx.rt.retry_activity_now(exec, task_id).unwrap();
    assert!(!second.advanced, "{second:?}");
    assert!(second.already_eligible, "{second:?}");
}

#[tokio::test]
async fn running_task_returns_conflict_error() {
    let mut fx = Fixture::new();
    let (exec, task_id) = fx.backing_off().await;
    fx.set_state(exec, "RUNNING");

    let error = fx.rt.retry_activity_now(exec, task_id).unwrap_err();
    match error {
        SqliteError::ActivityTaskConflict(message) => {
            assert!(message.contains("'RUNNING', not PENDING"), "{message}");
        }
        other => panic!("expected a conflict, got {other:?}"),
    }
}

#[tokio::test]
async fn unknown_task_id_returns_not_found() {
    let mut fx = Fixture::new();
    let (exec, _) = fx.backing_off().await;
    let unknown = uuid::Uuid::new_v4();

    let error = fx.rt.retry_activity_now(exec, unknown).unwrap_err();
    assert!(
        matches!(error, SqliteError::ActivityTaskNotFound { task_id, .. } if task_id == unknown),
        "{error:?}"
    );
}

#[tokio::test]
async fn task_for_different_workflow_returns_not_found() {
    let mut fx = Fixture::new();
    let (_, task_id) = fx.backing_off().await;
    let other = fx.rt.start_workflow("hung_wf", json!(1)).unwrap();

    let error = fx.rt.retry_activity_now(other, task_id).unwrap_err();
    assert!(
        matches!(error, SqliteError::ActivityTaskNotFound { execution_id, .. } if execution_id == other),
        "{error:?}"
    );
}

// ── Fail-now ─────────────────────────────────────────────────────────────────

#[tokio::test]
async fn a_running_task_is_failed_once_and_the_run_takes_its_failure_path() {
    let mut fx = Fixture::new();
    let (exec, task_id) = fx.running().await;

    let outcome = fx
        .rt
        .fail_activity_now(exec, task_id, Some("stuck on a lock"))
        .unwrap();
    assert!(outcome.forced && !outcome.already_forced, "{outcome:?}");
    assert_eq!(outcome.activity_name, "hung");
    assert_eq!(outcome.queue_name, "default");
    assert_eq!(task_states(&fx.path, exec), ["FAILED"]);

    let history = fx.rt.load_history(exec).unwrap();
    let forced: Vec<_> = history
        .iter()
        .filter_map(|event| match event {
            WorkflowEvent::ActivityFailed {
                error_type,
                non_retryable,
                attempt,
                error,
                ..
            } => Some((error_type.clone(), *non_retryable, *attempt, error.clone())),
            _ => None,
        })
        .collect();
    assert_eq!(forced.len(), 1, "{history:?}");
    let (error_type, non_retryable, attempt, error) = &forced[0];
    assert_eq!(error_type, "OperatorForceFailed");
    assert!(non_retryable);
    assert_eq!(*attempt, 1);
    assert!(error.contains("stuck on a lock"), "{error}");

    let state = fx.rt.run_until_blocked(exec).await.unwrap();
    assert!(
        matches!(&state, autumn_harvest_sqlite::RunState::Completed(v)
            if v.as_str().is_some_and(|s| s.starts_with("failed:"))),
        "the run takes its own failure path: {state:?}"
    );

    // A repeat after the run sealed is the idempotent no-op.
    let again = fx.rt.fail_activity_now(exec, task_id, None).unwrap();
    assert!(!again.forced && again.already_forced, "{again:?}");
    let history = fx.rt.load_history(exec).unwrap();
    assert_eq!(
        count(&history, |e| matches!(
            e,
            WorkflowEvent::ActivityFailed { .. }
        )),
        1,
        "a repeat writes nothing"
    );
    assert_replays("hung_wf", hung_wf_info().handler, history).await;
}

#[tokio::test]
async fn a_pending_task_conflicts() {
    let mut fx = Fixture::new();
    let exec = fx.rt.start_workflow("hung_wf", json!(7)).unwrap();
    fx.rt.run_until_blocked(exec).await.unwrap();
    let task_id = fx.task_id(exec);

    let error = fx.rt.fail_activity_now(exec, task_id, None).unwrap_err();
    match error {
        SqliteError::ActivityTaskConflict(message) => {
            assert!(message.contains("'PENDING', not RUNNING"), "{message}");
        }
        other => panic!("expected a conflict, got {other:?}"),
    }
    assert_eq!(task_states(&fx.path, exec), ["PENDING"]);
}

#[tokio::test]
async fn a_stray_running_task_of_a_terminal_run_conflicts() {
    let mut fx = Fixture::new();
    let (exec, task_id) = fx.running().await;
    fx.rt.terminate(exec, "operator stop").unwrap();
    fx.set_state(exec, "RUNNING");

    let error = fx.rt.fail_activity_now(exec, task_id, None).unwrap_err();
    match error {
        SqliteError::ActivityTaskConflict(message) => {
            assert!(message.contains("is already terminal"), "{message}");
        }
        other => panic!("expected a conflict, got {other:?}"),
    }
}

#[tokio::test]
async fn an_unknown_task_or_run_is_not_found() {
    let mut fx = Fixture::new();
    let (exec, task_id) = fx.running().await;

    let error = fx
        .rt
        .fail_activity_now(exec, uuid::Uuid::new_v4(), None)
        .unwrap_err();
    assert!(
        matches!(error, SqliteError::ActivityTaskNotFound { .. }),
        "{error:?}"
    );

    let unknown = ExecutionId::new();
    let error = fx.rt.fail_activity_now(unknown, task_id, None).unwrap_err();
    assert!(
        matches!(error, SqliteError::ExecutionNotFound(id) if id == unknown),
        "{error:?}"
    );
}
