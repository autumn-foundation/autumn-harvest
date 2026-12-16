//! The catalogue metrics of the runtime.
//!
//! The Postgres worker records each one at a durable step. These steps are
//! the first dispatch of a run, the end of a run and each activity attempt.
//! Each armed timer and each schedule slot that starts a run are steps too.
//! This runtime records the same calls at the same steps, on the recorder
//! of [`SqliteRuntime::set_metrics`]. One writer drains every queue, so each
//! call names the `default` queue.

use std::time::Duration;

use autumn_harvest::ExecutionId;
use autumn_harvest::canary::is_canary_workflow;
use autumn_harvest::telemetry::{WorkflowStatus, emit_workflow_terminal};
use autumn_harvest::timeout_rules::TimeoutKind;

use crate::error::SqliteResult;
use crate::store;

use super::SqliteRuntime;
use super::outcome::RunState;

/// The queue of every run and every task on this backend.
pub const QUEUE: &str = "default";

/// The terminal outcome of `state`, or `None` when the run goes on.
const fn terminal_status(state: &RunState) -> Option<WorkflowStatus> {
    match state {
        RunState::Completed(_) => Some(WorkflowStatus::Completed),
        RunState::Failed(_) => Some(WorkflowStatus::Failed),
        RunState::Cancelled(_) => Some(WorkflowStatus::Cancelled),
        RunState::Terminated(_) => Some(WorkflowStatus::Terminated),
        RunState::TimedOut(_) => Some(WorkflowStatus::TimedOut),
        RunState::ContinuedAsNew(_) => Some(WorkflowStatus::ContinuedAsNew),
        _ => None,
    }
}

impl SqliteRuntime {
    /// Record `harvest.workflow.started` at the first cycle of a run.
    ///
    /// Each start path writes the start marker on the run row. A fork, a
    /// reset and an update-with-start write more than one event before the
    /// first cycle. So the history length does not show a first cycle, and
    /// the marker does.
    ///
    /// The first cycle clears the marker in its own write, before the body
    /// runs. So a cycle that rolls back, and a reopen of the file, do not
    /// count the run again. Postgres commits the attempt of its first claim
    /// before it records the start, for the same reason.
    ///
    /// A cancel in the retry backoff and a passed deadline can seal a run
    /// before its first cycle. That seal records a terminal, so it records
    /// the start first. Each run then has one start for its terminal.
    ///
    /// A canary probe clears its marker and counts nothing, as on Postgres.
    ///
    /// # Errors
    ///
    /// Returns an error if the write of the marker fails.
    pub(super) fn record_first_cycle(
        &self,
        exec: ExecutionId,
        workflow_name: &str,
        start_pending: bool,
    ) -> SqliteResult<()> {
        if start_pending
            && store::take_start_pending(&self.conn, exec)?
            && !is_canary_workflow(workflow_name)
        {
            self.metrics.record_workflow_started(workflow_name, QUEUE);
        }
        Ok(())
    }

    /// Record the timeout counter of a run that a deadline of `kind` ended.
    ///
    /// The seal of the timeout calls it once, after its commit. A chain
    /// timeout records `harvest.workflow.chain_timeout`, and a run timeout
    /// records `harvest.workflow.timeout`, as the Postgres scan does. Both
    /// end the run `TimedOut`. A canary probe records neither counter.
    pub(super) fn record_timeout(&self, workflow_name: &str, kind: TimeoutKind) {
        if is_canary_workflow(workflow_name) {
            return;
        }
        match kind {
            TimeoutKind::Chain => {
                self.metrics
                    .record_workflow_chain_timeout(workflow_name, QUEUE);
            }
            TimeoutKind::Run => self.metrics.record_workflow_timeout(workflow_name, QUEUE),
        }
    }

    /// Record the end of a run, when the cycle of an open run ends it.
    ///
    /// The cycle records `harvest.workflow.duration` and the terminal
    /// counter once, with the wall time of the cycle. Postgres records the
    /// duration of each cycle. This runtime drives a waiting run on each
    /// pass, so it records only the cycle that ends the run.
    pub(super) fn record_cycle_end(
        &self,
        workflow_name: &str,
        elapsed: Duration,
        result: &SqliteResult<RunState>,
    ) {
        let Some(status) = result.as_ref().ok().and_then(terminal_status) else {
            return;
        };
        if is_canary_workflow(workflow_name) {
            return;
        }
        self.metrics
            .record_workflow_completed(workflow_name, QUEUE, elapsed.as_secs_f64(), status);
        emit_workflow_terminal(self.metrics.as_ref(), workflow_name, QUEUE, status);
    }
}
