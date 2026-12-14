//! The operator retry-now and fail-now of one activity task.
//!
//! Each call keeps the rules of the Postgres `force_retry_activity_now` and
//! `force_fail_activity`.

use autumn_harvest::ExecutionId;
use jiff::Timestamp;
use rusqlite::Connection;

use crate::error::{SqliteError, SqliteResult};

use super::SqliteRuntime;

/// The outcome of [`SqliteRuntime::retry_activity_now`].
#[derive(Debug, Clone, PartialEq, Eq)]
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
#[derive(Debug, Clone, PartialEq, Eq)]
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
    /// Make a backing-off activity task ready to run now.
    ///
    /// # Errors
    ///
    /// Returns an error.
    pub fn retry_activity_now(
        &mut self,
        _exec: ExecutionId,
        _task_id: uuid::Uuid,
    ) -> SqliteResult<RetryActivityNowOutcome> {
        Err(SqliteError::ActivityTaskConflict("retry-now".to_owned()))
    }

    /// Fail one running activity task now.
    ///
    /// # Errors
    ///
    /// Returns an error.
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

/// Fail the `RUNNING` task `task_id` of `exec`, in the caller's transaction.
fn force_fail(
    _conn: &Connection,
    _exec: ExecutionId,
    _task_id: uuid::Uuid,
    _reason: Option<&str>,
) -> SqliteResult<ForceFailActivityOutcome> {
    Err(SqliteError::ActivityTaskConflict("fail-now".to_owned()))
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
