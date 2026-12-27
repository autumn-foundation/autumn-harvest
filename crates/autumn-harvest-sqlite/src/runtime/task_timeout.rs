//! The workflow task timeout of a decision (issue #494).
//!
//! The rules come from [`autumn_harvest::workflow_task_timeout`], which the
//! Postgres worker applies too. A decision gets the effective budget of the
//! configured timeout. The budget bounds the poll of the workflow body, so
//! the drive drops a body past it. A cut writes nothing, and the run stays
//! `RUNNING`. Each cut records `harvest.workflow.task_timeout` and adds one
//! strike. At the threshold the run fails with a typed dead letter.

use std::time::Duration;

use autumn_harvest::poison_pill::ReclaimAction;
use autumn_harvest::workflow_task_timeout::{dead_letter_reason, effective_budget, on_timeout};
use autumn_harvest::{ExecutionId, WorkflowEvent};

use crate::error::{SqliteError, SqliteResult};
use crate::worker::LOCAL_ACTIVITY_START_TO_CLOSE_CAP;

use super::SqliteRuntime;
use super::outcome::RunState;

/// Await `body` within `budget`. `Err` holds the budget when the body
/// passed it, and the body is dropped. With no budget the body runs to its
/// end.
pub(super) async fn under_budget<F: std::future::Future>(
    budget: Option<Duration>,
    body: F,
) -> Result<F::Output, Duration> {
    match budget {
        Some(budget) => crate::worker::within_budget(body, budget)
            .await
            .ok_or(budget),
        None => Ok(body.await),
    }
}

/// The time with no sign of life after which a driver cuts a decision
/// that another process holds: twice the budget.
///
/// The decider cuts its own body at the budget, so a live decider posts
/// its verdict well within this window. Only a decider that cannot post,
/// such as one whose thread blocks, stays silent past it.
pub(super) const fn stall_window(budget: Duration) -> Duration {
    budget.saturating_mul(2)
}

impl SqliteRuntime {
    /// Set the workflow task timeout, as `WorkerConfig::workflow_task_timeout`
    /// does on Postgres. `Duration::ZERO` turns the budget off.
    ///
    /// The budget of a decision rises to at least the cap of one local
    /// activity attempt, as on Postgres. The default is the default of
    /// `WorkerConfig`.
    pub const fn set_workflow_task_timeout(&mut self, timeout: Duration) {
        self.workflow_task_timeout = timeout;
    }

    /// The workflow task timeout. See
    /// [`set_workflow_task_timeout`](Self::set_workflow_task_timeout).
    #[must_use]
    pub const fn workflow_task_timeout(&self) -> Duration {
        self.workflow_task_timeout
    }

    /// Set the consecutive cut decisions that fail a run, as
    /// `WorkerConfig::poison_pill_threshold` does on Postgres. `0` or less
    /// never fails a run for its cuts.
    pub const fn set_poison_pill_threshold(&mut self, threshold: i32) {
        self.poison_pill_threshold = threshold;
    }

    /// The consecutive cut decisions that fail a run. See
    /// [`set_poison_pill_threshold`](Self::set_poison_pill_threshold).
    #[must_use]
    pub const fn poison_pill_threshold(&self) -> i32 {
        self.poison_pill_threshold
    }

    /// The budget of one decision. `None` when the timeout is off.
    pub(super) const fn workflow_task_budget(&self) -> Option<Duration> {
        let budget = effective_budget(
            self.workflow_task_timeout,
            LOCAL_ACTIVITY_START_TO_CLOSE_CAP,
        );
        if budget.is_zero() { None } else { Some(budget) }
    }

    /// Clear the strikes of `exec`, because its body ended within the
    /// budget. A Postgres dispatch that is not cut clears them the same way.
    pub(super) fn clear_task_timeout_strikes(&mut self, exec: ExecutionId) {
        self.workflow_task_timeout_strikes.remove(&exec);
    }

    /// Settle a decision of `exec` that the drive cut off at `budget`.
    ///
    /// The cut adds one strike and records the metric with the name and the
    /// queue of the run. Under the threshold, the run stays `RUNNING`, and
    /// this returns [`SqliteError::WorkflowTaskTimedOut`]. At the threshold,
    /// the run fails with its dead letter, and this returns
    /// [`RunState::Failed`]. A seal that does not commit keeps the strikes.
    /// So the next cut tries the seal again, as on Postgres.
    pub(super) fn cut_decision(
        &mut self,
        exec: ExecutionId,
        (workflow_name, queue): (&str, &str),
        budget: Duration,
        now: i64,
    ) -> SqliteResult<RunState> {
        let strikes = self.count_cut(exec, (workflow_name, queue), budget);
        self.seal_cut(exec, strikes, budget, now)
    }

    /// Count one cut decision of `exec`: add one strike, and record the
    /// metric with the name and the queue of the run. Returns the strikes.
    pub(super) fn count_cut(
        &mut self,
        exec: ExecutionId,
        (workflow_name, queue): (&str, &str),
        budget: Duration,
    ) -> i32 {
        let strikes = {
            let count = self.workflow_task_timeout_strikes.entry(exec).or_insert(0);
            *count = count.saturating_add(1);
            *count
        };
        self.metrics
            .record_workflow_task_timeout(workflow_name, queue);
        tracing::warn!(
            %exec,
            strikes,
            threshold = self.poison_pill_threshold,
            timeout_secs = budget.as_secs(),
            workflow = %workflow_name,
            queue = %queue,
            "workflow task timed out; the decision was cut off"
        );
        strikes
    }

    /// Settle a counted cut of `exec` at `strikes`. Under the threshold it
    /// returns [`SqliteError::WorkflowTaskTimedOut`]. At the threshold it
    /// fails the run with its dead letter. A seal that does not commit
    /// keeps the strikes.
    pub(super) fn seal_cut(
        &mut self,
        exec: ExecutionId,
        strikes: i32,
        budget: Duration,
        now: i64,
    ) -> SqliteResult<RunState> {
        match on_timeout(strikes, self.poison_pill_threshold) {
            ReclaimAction::Requeue => Err(SqliteError::WorkflowTaskTimedOut {
                execution_id: exec,
                strikes,
                timeout_secs: budget.as_secs(),
            }),
            ReclaimAction::Quarantine => {
                let error = dead_letter_reason(strikes, budget).to_string();
                let event = WorkflowEvent::workflow_failed(error.clone());
                self.seal_failed_with_dead_letter(exec, &event, &error, now)?;
                self.workflow_task_timeout_strikes.remove(&exec);
                self.quarantined_run = Some(exec);
                Ok(RunState::Failed(error))
            }
        }
    }
}
