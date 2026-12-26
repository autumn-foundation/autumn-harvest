//! The operator retry-now and fail-now of one activity task.
//!
//! Each call keeps the rules of the Postgres `force_retry_activity_now` and
//! `force_fail_activity`.

use autumn_harvest::failure::{self, IntoActivityErrorString};
use autumn_harvest::{ActivityExecId, ExecutionId, WorkflowEvent};
use jiff::Timestamp;
use rusqlite::{Connection, OptionalExtension, params};

use crate::error::{SqliteError, SqliteResult};
use crate::store;

use super::SqliteRuntime;

/// The outcome of [`SqliteRuntime::retry_activity_now`].
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[non_exhaustive]
pub struct RetryActivityNowOutcome {
    /// The task that the call named.
    pub task_id: uuid::Uuid,
    /// The queue of the task.
    pub queue_name: String,
    /// The earliest time the task may run after the call.
    pub scheduled_at: Timestamp,
    /// `true` when the call moved the task to now.
    pub advanced: bool,
    /// `true` when the task could already run, so the call changed nothing.
    pub already_eligible: bool,
}

/// The outcome of [`SqliteRuntime::fail_activity_now`].
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[non_exhaustive]
pub struct ForceFailActivityOutcome {
    /// The task that the call named.
    pub task_id: uuid::Uuid,
    /// The queue of the task.
    pub queue_name: String,
    /// The activity name of the task.
    pub activity_name: String,
    /// `true` when this call failed the task.
    pub forced: bool,
    /// `true` when an earlier call failed the task, so this call wrote
    /// nothing.
    pub already_forced: bool,
}

impl SqliteRuntime {
    /// Make a backing-off activity task ready to run now, as the Postgres
    /// `force_retry_activity_now` does.
    ///
    /// A backing-off task is a `PENDING` row whose `run_at` is in the future.
    /// The call moves `run_at` to now. It changes no other column, so the
    /// attempt count stays. It writes no event: the forced attempt records
    /// the events that a natural retry records. A task that can already run
    /// is an idempotent no-op with `already_eligible` set.
    ///
    /// A hold, a rate limit or a concurrency cap can still defer the claim.
    /// The call does not bypass them, as on Postgres.
    ///
    /// # Errors
    ///
    /// - [`SqliteError::ActivityTaskNotFound`] when `exec` has no task
    ///   `task_id`.
    /// - [`SqliteError::ActivityTaskConflict`] when the task is not
    ///   `PENDING`.
    /// - A persistence error.
    pub fn retry_activity_now(
        &mut self,
        exec: ExecutionId,
        task_id: uuid::Uuid,
    ) -> SqliteResult<RetryActivityNowOutcome> {
        let now = (self.now_fn)().as_millisecond();
        let tx = self.conn.transaction()?;
        let row = load_task(&tx, exec, task_id)?;
        if row.state != "PENDING" {
            return Err(SqliteError::ActivityTaskConflict(format!(
                "activity task {task_id} is in state '{}', not PENDING \u{2014} \
                 only backing-off (PENDING) tasks can be force-retried",
                row.state
            )));
        }
        let already_eligible = row.run_at <= now;
        if !already_eligible {
            advance_task(&tx, task_id, now)?;
        }
        tx.commit()?;
        let run_at = if already_eligible { row.run_at } else { now };
        Ok(RetryActivityNowOutcome {
            task_id,
            queue_name: row.queue,
            scheduled_at: autumn_harvest::time::from_millisecond_clamped(run_at),
            advanced: !already_eligible,
            already_eligible,
        })
    }

    /// Fail one running activity task now, as the Postgres
    /// `force_fail_activity` does.
    ///
    /// One transaction appends `ActivityFailed` with the
    /// `OperatorForceFailed` error type and marks the task `FAILED`. The
    /// failure is non-retryable, so each remaining retry is skipped. The
    /// next drive of the run reads it, and the workflow takes its own
    /// failure path. The run is not terminated.
    ///
    /// A late result of the body writes nothing. The finalize of the drain
    /// checks that the task is still `RUNNING` at its claimed attempt.
    ///
    /// A repeat call on a forced task is an idempotent no-op with
    /// `already_forced` set, even after the run ended. A pause does not
    /// block the call.
    ///
    /// A body holds the runtime while it runs. So a call through the runtime
    /// sees a `RUNNING` task only when another writer marked it.
    ///
    /// # Errors
    ///
    /// - [`SqliteError::ExecutionNotFound`] for an unknown run.
    /// - [`SqliteError::ActivityTaskNotFound`] when `exec` has no task
    ///   `task_id`.
    /// - [`SqliteError::ActivityTaskConflict`] when the run has ended, when
    ///   the task is not `RUNNING`, or when the history already holds a
    ///   terminal event of the activity.
    /// - A persistence error.
    pub fn fail_activity_now(
        &mut self,
        exec: ExecutionId,
        task_id: uuid::Uuid,
        reason: Option<&str>,
    ) -> SqliteResult<ForceFailActivityOutcome> {
        let tx = self.conn.transaction()?;
        let outcome = force_fail(&tx, exec, task_id, reason)?;
        tx.commit()?;
        Ok(outcome)
    }
}

/// The columns of one task row that a retry-now or a fail-now reads.
struct TaskRow {
    name: String,
    activity_id: String,
    queue: String,
    state: String,
    attempt: u32,
    run_at: i64,
    last_error: Option<String>,
}

/// The task `task_id` of `exec`, or [`SqliteError::ActivityTaskNotFound`].
fn load_task(conn: &Connection, exec: ExecutionId, task_id: uuid::Uuid) -> SqliteResult<TaskRow> {
    conn.prepare_cached(
        "SELECT name, activity_id, queue, state, attempt, run_at, last_error \
         FROM harvest_tasks WHERE task_id = ?1 AND exec_id = ?2",
    )?
    .query_row(params![task_id.to_string(), exec.to_string()], |row| {
        Ok(TaskRow {
            name: row.get(0)?,
            activity_id: row.get(1)?,
            queue: row.get(2)?,
            state: row.get(3)?,
            attempt: row.get(4)?,
            run_at: row.get(5)?,
            last_error: row.get(6)?,
        })
    })
    .optional()?
    .ok_or(SqliteError::ActivityTaskNotFound {
        execution_id: exec,
        task_id,
    })
}

/// Move the `PENDING` task `task_id` to `now`.
fn advance_task(conn: &Connection, task_id: uuid::Uuid, now: i64) -> SqliteResult<()> {
    conn.prepare_cached(
        "UPDATE harvest_tasks SET run_at = ?2, rate_deferred = 0 \
         WHERE task_id = ?1 AND state = 'PENDING'",
    )?
    .execute(params![task_id.to_string(), now])?;
    Ok(())
}

/// Mark the `RUNNING` task `task_id` `FAILED` with the stored `envelope`.
fn fail_task(conn: &Connection, task_id: uuid::Uuid, envelope: &str) -> SqliteResult<()> {
    conn.prepare_cached(
        "UPDATE harvest_tasks SET state = 'FAILED', last_error = ?2 \
         WHERE task_id = ?1 AND state = 'RUNNING'",
    )?
    .execute(params![task_id.to_string(), envelope])?;
    Ok(())
}

/// Whether the stored `last_error` is the envelope of an operator force-fail.
fn is_forced(state: &str, last_error: Option<&str>) -> bool {
    state == "FAILED"
        && last_error
            .and_then(failure::parse_typed_payload)
            .is_some_and(|f| f.error_type == failure::ERROR_TYPE_OPERATOR_FORCE_FAILED)
}

/// Whether `history` holds a terminal event of `activity_id`.
fn has_terminal_event(history: &[WorkflowEvent], activity_id: ActivityExecId) -> bool {
    history.iter().any(|event| {
        matches!(
            event,
            WorkflowEvent::ActivityCompleted { activity_id: id, .. }
                | WorkflowEvent::ActivityFailed { activity_id: id, .. }
                | WorkflowEvent::ActivityTimedOut { activity_id: id, .. }
                if *id == activity_id
        )
    })
}

/// Fail the `RUNNING` task `task_id` of `exec`, in the caller's transaction.
///
/// The checks run in the Postgres order. An unknown run, then an unknown
/// task, then the idempotent repeat, then the terminal run, then the task
/// state, then the history.
fn force_fail(
    conn: &Connection,
    exec: ExecutionId,
    task_id: uuid::Uuid,
    reason: Option<&str>,
) -> SqliteResult<ForceFailActivityOutcome> {
    let run_state = store::execution_state(conn, exec)?;
    let task = load_task(conn, exec, task_id)?;
    // The repeat check comes before the terminal check. A retry after a lost
    // response then stays a no-op once the woken run has ended.
    if is_forced(&task.state, task.last_error.as_deref()) {
        return Ok(ForceFailActivityOutcome {
            task_id,
            queue_name: task.queue,
            activity_name: task.name,
            forced: false,
            already_forced: true,
        });
    }
    if !crate::pause::is_live(&run_state) {
        return Err(SqliteError::ActivityTaskConflict(format!(
            "workflow execution {exec} is already terminal ({run_state}); \
             its activities cannot be force-failed"
        )));
    }
    if task.state != "RUNNING" {
        return Err(SqliteError::ActivityTaskConflict(format!(
            "activity task {task_id} is in state '{}', not RUNNING \u{2014} only \
             in-flight (RUNNING) activity tasks can be force-failed",
            task.state
        )));
    }
    let activity_id: ActivityExecId = task
        .activity_id
        .parse()
        .map_err(|_| SqliteError::corrupt("harvest_tasks.activity_id"))?;
    if has_terminal_event(&store::load_history(conn, exec)?, activity_id) {
        return Err(SqliteError::ActivityTaskConflict(format!(
            "activity '{}' (task {task_id}) already has a terminal \
             event recorded in history; refusing to append a second terminal event",
            task.name
        )));
    }
    let envelope = failure::ActivityFailure::operator_force_failed(reason).into_error_payload();
    let parsed = failure::parse_error_payload_full(&envelope);
    store::append_event(
        conn,
        exec,
        &WorkflowEvent::ActivityFailed {
            activity_id,
            error: parsed.message,
            attempt: task.attempt.saturating_add(1),
            error_type: parsed.error_type,
            non_retryable: parsed.non_retryable,
            details: parsed.details,
        },
    )?;
    fail_task(conn, task_id, &envelope)?;
    Ok(ForceFailActivityOutcome {
        task_id,
        queue_name: task.queue,
        activity_name: task.name,
        forced: true,
        already_forced: false,
    })
}

#[cfg(test)]
#[allow(clippy::used_underscore_binding, clippy::unused_async)]
mod tests {
    use std::path::{Path, PathBuf};

    use autumn_harvest::prelude::*;
    use autumn_harvest::testing::{ReplayStatus, WorkflowReplayer};
    use serde_json::json;

    use crate::runtime::{ActivitySpec, RunState, SqliteRuntime};

    /// Runs `slow`. A failure is a value, so the run completes.
    #[workflow]
    async fn slow_wf(ctx: &WorkflowContext, n: i64) -> Result<String, String> {
        match ctx.execute_activity_raw("slow", json!(n), "default").await {
            Ok(out) => Ok(format!("ok:{out}")),
            Err(e) => Ok(format!("failed:{e}")),
        }
    }

    /// Fail the running task of `path` through a second connection, as an
    /// operator call while the body runs.
    fn fail_from_outside(path: &Path) {
        let mut other = rusqlite::Connection::open(path).unwrap();
        crate::codec::install_identity(&other).unwrap();
        other
            .busy_timeout(std::time::Duration::from_secs(5))
            .unwrap();
        let tx = other.transaction().unwrap();
        let (exec, task): (String, String) = tx
            .query_row(
                "SELECT exec_id, task_id FROM harvest_tasks WHERE state = 'RUNNING'",
                [],
                |row| Ok((row.get(0)?, row.get(1)?)),
            )
            .unwrap();
        let outcome = super::force_fail(
            &tx,
            exec.parse().unwrap(),
            task.parse().unwrap(),
            Some("hung"),
        )
        .unwrap();
        assert!(outcome.forced, "{outcome:?}");
        tx.commit().unwrap();
    }

    #[tokio::test]
    async fn a_fail_now_while_the_body_runs_writes_one_terminal_event() {
        let dir = tempfile::tempdir().unwrap();
        let path: PathBuf = dir.path().join("h.db");
        let mut rt = SqliteRuntime::open(&path).unwrap();
        rt.register_workflow(&slow_wf_info());
        let body_path = path.clone();
        rt.register_activity_raw(
            "slow",
            ActivitySpec::new(3, move |_: serde_json::Value| {
                fail_from_outside(&body_path);
                Ok(json!("late"))
            }),
        );
        let exec = rt.start_workflow("slow_wf", json!(1)).unwrap();

        let state = rt.run_until_blocked(exec).await.unwrap();
        assert!(
            matches!(&state, RunState::Completed(v)
                if v.as_str().is_some_and(|s| s.starts_with("failed:"))),
            "the late result is dropped: {state:?}"
        );
        let history = rt.load_history(exec).unwrap();
        let terminal = history
            .iter()
            .filter(|event| {
                matches!(
                    event,
                    WorkflowEvent::ActivityCompleted { .. } | WorkflowEvent::ActivityFailed { .. }
                )
            })
            .count();
        assert_eq!(terminal, 1, "one terminal event: {history:?}");
        let state: String = rt
            .conn
            .query_row("SELECT state FROM harvest_tasks", [], |row| row.get(0))
            .unwrap();
        assert_eq!(state, "FAILED");

        let report = WorkflowReplayer::new()
            .register_fn("slow_wf", slow_wf_info().handler)
            .replay_from_events(history)
            .await;
        assert!(
            matches!(report.status, ReplayStatus::ReplaySucceeded),
            "{report}"
        );
    }
}
