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
use autumn_harvest::canary::{is_canary_workflow, probe_queue};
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
    /// end the run `TimedOut`.
    ///
    /// A canary probe records neither counter. A probe past its deadline is
    /// a failed probe, so it records `harvest.canary.failure` instead, as the
    /// Postgres scan does.
    pub(super) fn record_timeout(&self, workflow_name: &str, kind: TimeoutKind) {
        if is_canary_workflow(workflow_name) {
            self.metrics
                .record_canary_failure(canary_queue(workflow_name), CANARY_SHARD);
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

    /// Record the terminal of a run that a deadline ended outside a cycle.
    ///
    /// A late signal, update, cancel or start can seal an overdue run. No
    /// cycle ends that run, so [`Self::record_cycle_end`] never sees it. A
    /// later drive reads the stored outcome and records nothing. So the seal
    /// records `harvest.workflow.terminal` here, as the Postgres scan does.
    /// The scan records no duration, so this call records none.
    ///
    /// A canary probe records no terminal, as on Postgres. Its seal records
    /// its failure in [`Self::record_timeout`].
    pub(super) fn record_sealed_terminal(&self, workflow_name: &str) {
        emit_workflow_terminal(
            self.metrics.as_ref(),
            workflow_name,
            QUEUE,
            WorkflowStatus::TimedOut,
        );
    }

    /// Record the end of a run, when the cycle of an open run ends it.
    ///
    /// The cycle records `harvest.workflow.duration` and the terminal
    /// counter once, with the wall time of the cycle. A continue-as-new
    /// also records `harvest.workflow.continue_as_new`. Postgres records the
    /// duration of each cycle. This runtime drives a waiting run on each
    /// pass, so it records only the cycle that ends the run.
    ///
    /// A canary probe records only `harvest.canary.*`, as on Postgres. A
    /// completed probe records its success and its round trip. A failed
    /// probe records a failure. A timed-out probe records its failure at the
    /// seal, in [`Self::record_timeout`]. A cancelled or terminated probe
    /// records nothing.
    pub(super) fn record_cycle_end(
        &self,
        workflow_name: &str,
        end: &CycleEnd,
        result: &SqliteResult<RunState>,
    ) {
        let Some(status) = result.as_ref().ok().and_then(terminal_status) else {
            return;
        };
        if is_canary_workflow(workflow_name) {
            let queue = canary_queue(workflow_name);
            match status {
                WorkflowStatus::Completed => {
                    self.metrics.record_canary_success(queue, CANARY_SHARD);
                    self.metrics
                        .record_canary_roundtrip(queue, CANARY_SHARD, end.roundtrip_secs());
                }
                WorkflowStatus::Failed => self.metrics.record_canary_failure(queue, CANARY_SHARD),
                _ => {}
            }
            return;
        }
        self.metrics.record_workflow_completed(
            workflow_name,
            QUEUE,
            end.elapsed.as_secs_f64(),
            status,
        );
        // A continue-as-new also counts on its own counter, as the Postgres
        // worker counts it beside the duration.
        if matches!(status, WorkflowStatus::ContinuedAsNew) {
            self.metrics.record_workflow_continue_as_new(workflow_name);
        }
        emit_workflow_terminal(self.metrics.as_ref(), workflow_name, QUEUE, status);
    }
}

/// The shard label of every canary metric. One writer serves the file, so
/// the file is shard `0`, as `GET /admin/canary` reports it.
const CANARY_SHARD: u16 = 0;

/// The `queue` label of a canary metric: the probe queue in the workflow
/// name. The writer drains every queue, so the label names the queue that
/// the probe was configured for.
fn canary_queue(workflow_name: &str) -> &str {
    probe_queue(workflow_name).unwrap_or(QUEUE)
}

/// The clocks of a cycle that may end a run.
#[derive(Debug, Clone, Copy)]
pub(super) struct CycleEnd {
    /// The wall time of the cycle.
    pub elapsed: Duration,
    /// The `WorkflowStarted` time of the run, in epoch microseconds.
    pub started_at: Option<i64>,
    /// The end of the cycle on the runtime clock, in epoch milliseconds.
    pub ended_at_ms: i64,
}

impl CycleEnd {
    /// The time from the start of the run to the end of this cycle.
    ///
    /// Postgres measures the round trip of a probe from its start to its
    /// completion. A clock skew that gives a negative time records zero,
    /// as on Postgres. A run with no start time records zero too.
    fn roundtrip_secs(&self) -> f64 {
        let Some(started) = self.started_at else {
            return 0.0;
        };
        let micros = self
            .ended_at_ms
            .saturating_mul(1_000)
            .saturating_sub(started)
            .max(0);
        Duration::from_micros(u64::try_from(micros).unwrap_or(0)).as_secs_f64()
    }
}
