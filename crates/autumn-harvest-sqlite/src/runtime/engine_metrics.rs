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

use crate::error::SqliteResult;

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
    /// The stored history of a run holds only its `WorkflowStarted` until a
    /// cycle writes to it. A run that waits for a signal keeps that history
    /// over many cycles. So the runtime keeps the runs that it counted, and
    /// counts each one once. It forgets a run when its history grows or the
    /// run ends.
    ///
    /// Postgres counts the first dispatch of a run in the same way. A canary
    /// probe counts nothing, as on Postgres.
    pub(super) fn record_first_cycle(
        &mut self,
        exec: ExecutionId,
        workflow_name: &str,
        stored_events: usize,
    ) {
        if stored_events > 1 {
            self.counted_starts.remove(&exec);
            return;
        }
        if self.counted_starts.insert(exec) && !is_canary_workflow(workflow_name) {
            self.metrics.record_workflow_started(workflow_name, QUEUE);
        }
    }

    /// Record the end of a run, when the cycle of an open run ends it.
    ///
    /// The cycle records `harvest.workflow.duration` and the terminal
    /// counter once, with the wall time of the cycle. Postgres records the
    /// duration of each cycle. This runtime drives a waiting run on each
    /// pass, so it records only the cycle that ends the run.
    pub(super) fn record_cycle_end(
        &mut self,
        exec: ExecutionId,
        workflow_name: &str,
        elapsed: Duration,
        result: &SqliteResult<RunState>,
    ) {
        let Some(status) = result.as_ref().ok().and_then(terminal_status) else {
            return;
        };
        self.counted_starts.remove(&exec);
        if is_canary_workflow(workflow_name) {
            return;
        }
        self.metrics
            .record_workflow_completed(workflow_name, QUEUE, elapsed.as_secs_f64(), status);
        emit_workflow_terminal(self.metrics.as_ref(), workflow_name, QUEUE, status);
    }
}
