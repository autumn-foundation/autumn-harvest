//! Emit helpers that skip synthetic canary runs.

use super::label_values::{ActivityStatus, WorkflowStatus};
use super::recorder::MetricsRecorder;

/// Emit the once-per-terminal-outcome business counter `harvest.workflow.terminal`
/// (issue #519), **skipping synthetic-liveness-canary probe runs** (issue #796,
/// AC8).
///
/// Every non-canary terminal transition routes its business SLO counter
/// through this single choke point. [`crate::canary::is_canary_workflow`]
/// identifies a canary probe. So a probe can never leak into
/// `harvest.workflow.terminal`, whichever terminal path it reaches. The paths
/// include worker completion/failure, execution timeout, poison-pill
/// quarantine, batch/operator cancel/terminate, history-cap and race-loser
/// cancel. The canary-skip decision lives in exactly one place — here.
///
/// A canary probe emits ONLY `harvest.canary.*`; it never contributes to
/// `harvest.workflow.terminal` or any other `harvest.workflow.*` business
/// counter. The two primary terminal sites are worker completion and
/// execution-timeout. They also emit the `harvest.canary.*` signal of the
/// probe in their canary branch. They route their non-canary terminal through
/// this helper. A canary still contributes to `harvest.activity.*`/
/// `harvest.queue.*`, which it legitimately exercises.
///
/// Generic over `M: MetricsRecorder + ?Sized` so it accepts `&dyn
/// MetricsRecorder`, `&(dyn MetricsRecorder + Send + Sync)`, and `&*Arc<dyn
/// MetricsRecorder>` uniformly.
pub fn emit_workflow_terminal<M: MetricsRecorder + ?Sized>(
    metrics: &M,
    workflow_name: &str,
    queue: &str,
    outcome: WorkflowStatus,
) {
    if crate::canary::is_canary_workflow(workflow_name) {
        return;
    }
    metrics.record_workflow_terminal(workflow_name, queue, outcome);
}

/// [`emit_workflow_terminal`] with the build of the worker that ran the task
/// (issue #1814).
///
/// It skips canary probes in the same way. `build_id` is a value from
/// [`build_id_label`](super::build_id_label).
pub fn emit_workflow_terminal_for_build<M: MetricsRecorder + ?Sized>(
    metrics: &M,
    workflow_name: &str,
    queue: &str,
    build_id: &str,
    outcome: WorkflowStatus,
) {
    if crate::canary::is_canary_workflow(workflow_name) {
        return;
    }
    metrics.record_workflow_terminal_for_build(workflow_name, queue, build_id, outcome);
}

/// Emit [`METRIC_CONCURRENCY_SUPERSEDED`](super::METRIC_CONCURRENCY_SUPERSEDED) once per superseded run (issue #811).
///
/// Callers reach this through [`crate::execution::emit_start_cancel_metrics`],
/// which walks the [`crate::execution::StartCancelledRun`] list a start returns
/// and emits this counter for every entry whose `superseded` flag is set. It
/// MUST be called only **after** the outer transaction commits. Otherwise a
/// rollback leaves a phantom count for a supersede that never became durable.
///
/// Canary probe workflows (issue #796) are excluded, mirroring
/// [`emit_workflow_terminal`], so the synthetic liveness canary can never move a
/// business-facing counter.
pub fn emit_concurrency_superseded<M: MetricsRecorder + ?Sized>(
    metrics: &M,
    superseded_workflow_names: &[String],
) {
    for workflow_name in superseded_workflow_names {
        if crate::canary::is_canary_workflow(workflow_name) {
            continue;
        }
        metrics.record_concurrency_superseded(workflow_name);
    }
}

/// Emit [`METRIC_CONCURRENCY_RESIDUAL_OVER_LIMIT`](super::METRIC_CONCURRENCY_RESIDUAL_OVER_LIMIT) for a latest-wins pass that
/// could not shed its full computed overflow (issue #1197, item 2).
///
/// Unlike [`emit_concurrency_superseded`], this is called INLINE from
/// [`crate::concurrency::supersede_running_for_key`], not deferred to a
/// post-commit point. Two facts allow that. First, it is a brand-new counter
/// with no pre-existing post-commit convention to violate. The
/// `StartCancelledRun` samples that
/// [`crate::execution::emit_start_cancel_metrics`] emits do have one. Second,
/// the condition it reports is already a rare, self-healing edge case. A nested
/// self-referential `cancel_running` trigger admission leaves a key transiently
/// over its declared limit. So an occasional phantom sample from a rolled-back
/// terminal transaction is an accepted, documented simplification. It is not
/// the residual that issue #1197 exists to close.
///
/// Canary probe workflows (issue #796) are excluded, mirroring
/// [`emit_workflow_terminal`].
pub fn emit_concurrency_residual_over_limit<M: MetricsRecorder + ?Sized>(
    metrics: &M,
    workflow_name: &str,
    gap: u64,
) {
    if crate::canary::is_canary_workflow(workflow_name) {
        return;
    }
    metrics.record_concurrency_residual_over_limit(workflow_name, gap);
}

/// Emit [`METRIC_QUOTA_SUPERSEDE_CREDIT_NOT_SHED`](super::METRIC_QUOTA_SUPERSEDE_CREDIT_NOT_SHED) for a skipped credited run.
///
/// A `cancel_running` admission's quota credit assumed `gap` runs would be
/// shed. Its real supersede pass skipped them instead (issue #1228 review,
/// P2).
///
/// Called INLINE from [`crate::execution::run_latest_wins_supersede`],
/// right after the real supersede pass returns. Same convention as
/// [`emit_concurrency_residual_over_limit`], and for the same reason: this
/// is a brand-new counter with no pre-existing post-commit convention to
/// violate. The condition it reports is itself already a rare edge case,
/// like a corrupted `parent_close_policy` or an unexpected `Config` error
/// on one candidate. An occasional phantom sample from a rolled-back
/// transaction is an accepted, documented simplification, not the gap
/// this counter exists to close.
///
/// Canary probe workflows (issue #796) are excluded, mirroring
/// [`emit_workflow_terminal`].
pub fn emit_quota_supersede_credit_not_shed<M: MetricsRecorder + ?Sized>(
    metrics: &M,
    workflow_name: &str,
    gap: u64,
) {
    if crate::canary::is_canary_workflow(workflow_name) {
        return;
    }
    metrics.record_quota_supersede_credit_not_shed(workflow_name, gap);
}

/// Record the outcome metrics of one counted activity attempt (issues #528,
/// #1814).
///
/// Each backend records each attempt through this function, so the two
/// backends cannot drift. It records the duration and the attempt counter
/// with `status`. A failed attempt passes its error type and its
/// non-retryable flag in `failure`. The duration then carries the error type,
/// and `harvest.activity.failed` records both. `build_id` is a value from
/// [`build_id_label`](super::build_id_label).
///
/// The `workflow.type` label of the failure counter is empty. A lookup of
/// the workflow type costs a read for each failure. The
/// [`MetricsRecorder`] contract allows an empty value.
pub fn emit_activity_attempt<M: MetricsRecorder + ?Sized>(
    metrics: &M,
    activity_name: &str,
    queue: &str,
    build_id: &str,
    duration_secs: f64,
    status: ActivityStatus,
    failure: Option<(&str, bool)>,
) {
    metrics.record_activity_completed_for_build(
        activity_name,
        queue,
        build_id,
        duration_secs,
        status,
        failure.map(|(error_type, _)| error_type),
    );
    metrics.record_activity_attempt_for_build(activity_name, queue, build_id, status);
    if let Some((error_type, non_retryable)) = failure {
        metrics.record_activity_failed(activity_name, "", error_type, non_retryable);
    }
}

/// Record the metrics of the losers that one or more races cancelled
/// (issues #1247, #1787).
///
/// Each backend calls this after the last fallible step of the write that
/// cancels the losers. So a rolled-back write records nothing. Each pair is
/// `(name, queue)`.
///
/// - Each cancelled child records its `cancelled` terminal through
///   [`emit_workflow_terminal`], which skips a canary probe.
/// - Each cancelled activity records one failed attempt with no duration
///   and the error type `Error`. `harvest.activity.failed` counts it as
///   non-retryable, because the loser never runs again.
pub fn emit_race_loser_metrics<M: MetricsRecorder + ?Sized>(
    metrics: &M,
    children: &[(String, String)],
    activities: &[(String, String)],
) {
    for (child_workflow_name, queue_name) in children {
        emit_workflow_terminal(
            metrics,
            child_workflow_name,
            queue_name,
            WorkflowStatus::Cancelled,
        );
    }
    for (activity_name, queue_name) in activities {
        metrics.record_activity_completed_with_error_type(
            activity_name,
            queue_name,
            0.0,
            ActivityStatus::Failed,
            Some(RACE_LOSER_ERROR_TYPE),
        );
        metrics.record_activity_failed(activity_name, "", RACE_LOSER_ERROR_TYPE, true);
        metrics.record_activity_attempt(activity_name, queue_name, ActivityStatus::Failed);
    }
}

/// The error type of the synthetic `ActivityFailed` of a race loser.
const RACE_LOSER_ERROR_TYPE: &str = "Error";

/// Emit `harvest.activity.panic` once if `result` is a contained handler
/// panic (issue #782).
///
/// A contained panic carries the typed `HandlerPanic` error type in its
/// envelope. A worker calls this once for each attempt, before any write of
/// the result, because that write can repeat (issue #1788). The Postgres
/// worker and the `SQLite` runtime share this rule.
pub fn emit_activity_panic<M: MetricsRecorder + ?Sized>(
    metrics: &M,
    activity_name: &str,
    queue_name: &str,
    result: &Result<serde_json::Value, String>,
) {
    if let Err(error) = result
        && crate::failure::parse_error_payload_full(error).error_type
            == crate::failure::ERROR_TYPE_HANDLER_PANIC
    {
        metrics.record_activity_panic(activity_name, queue_name);
    }
}

/// Emit the breaker metric of `transition`, if there is one.
///
/// A trip records `harvest.activity.circuit.tripped`, and a close records
/// `harvest.activity.circuit.closed`. The Postgres worker and the `SQLite`
/// runtime share this rule.
pub fn emit_circuit_transition<M: MetricsRecorder + ?Sized>(
    metrics: &M,
    activity_name: &str,
    transition: Option<crate::circuit_breaker::CircuitTransition>,
) {
    match transition {
        Some(crate::circuit_breaker::CircuitTransition::Tripped) => {
            metrics.record_circuit_tripped(activity_name);
        }
        Some(crate::circuit_breaker::CircuitTransition::Closed) => {
            metrics.record_circuit_closed(activity_name);
        }
        None => {}
    }
}

/// Emit the metrics of a debounced start that fired.
///
/// The fire records `harvest.workflow.debounce_fired`. The fired start skips
/// the admission gate, so it also records the exempt bypass of the
/// `debounce` producer (issue #2290). Call it once for each held start that
/// the fire started or found, after the write commits. The Postgres scanner
/// and the `SQLite` runtime share this rule.
pub fn emit_debounce_fired<M: MetricsRecorder + ?Sized>(
    metrics: &M,
    workflow_name: &str,
    queue_name: &str,
) {
    metrics.record_debounce_fired(workflow_name, queue_name);
    metrics.record_admission_bypassed(crate::admission_gate::StartProducer::Debounce.as_str());
}
