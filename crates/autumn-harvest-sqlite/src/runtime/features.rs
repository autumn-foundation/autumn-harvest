//! Command names and unsupported-feature checks.

use autumn_harvest::{ActivityInfo, WorkflowCommand};

use crate::refusal::{Refusal, first};

/// Human name for a command (for error messages). EVERY current
/// [`WorkflowCommand`] variant is named explicitly. So an unsupported command is
/// always rejected BY NAME, never as an opaque `"Unknown"` (issue #1069). The
/// match is deliberately EXHAUSTIVE (no `_` arm). A future core `WorkflowCommand`
/// variant becomes a compile error here. That forces this backend to make an
/// explicit supported/unsupported decision for it, not mislabel it `"Unknown"`.
pub(super) const fn command_name(cmd: &WorkflowCommand) -> &'static str {
    match cmd {
        WorkflowCommand::ScheduleActivity { .. } => "ScheduleActivity",
        WorkflowCommand::WaitForActivity { .. } => "WaitForActivity",
        WorkflowCommand::StartTimer { .. } => "StartTimer",
        WorkflowCommand::StartChildWorkflow { .. } => "StartChildWorkflow",
        WorkflowCommand::SpawnDetachedChildWorkflow { .. } => "SpawnDetachedChildWorkflow",
        WorkflowCommand::RecordMarker { .. } => "RecordMarker",
        WorkflowCommand::RecordSideEffect { .. } => "RecordSideEffect",
        WorkflowCommand::ScheduleExternalActivity { .. } => "ScheduleExternalActivity",
        WorkflowCommand::WaitForSignal { .. } => "WaitForSignal",
        WorkflowCommand::SignalExternalWorkflow { .. } => "SignalExternalWorkflow",
        WorkflowCommand::RequestCancelExternalWorkflow { .. } => "RequestCancelExternalWorkflow",
        WorkflowCommand::AwaitExternalWorkflow { .. } => "AwaitExternalWorkflow",
        WorkflowCommand::Complete { .. } => "Complete",
        WorkflowCommand::Fail { .. } => "Fail",
        WorkflowCommand::ContinueAsNew { .. } => "ContinueAsNew",
        WorkflowCommand::RunLocalActivity { .. } => "RunLocalActivity",
        WorkflowCommand::RecordUpdateResult { .. } => "RecordUpdateResult",
        WorkflowCommand::UpsertSearchAttributes { .. } => "UpsertSearchAttributes",
        WorkflowCommand::SetCurrentDetails { .. } => "SetCurrentDetails",
        WorkflowCommand::PublishProgress { .. } => "PublishProgress",
        WorkflowCommand::PublishDurableProgress { .. } => "PublishDurableProgress",
        WorkflowCommand::RecordLog { .. } => "RecordLog",
        WorkflowCommand::CancelRaceLosers { .. } => "CancelRaceLosers",
        WorkflowCommand::ArmTimer { .. } => "ArmTimer",
        WorkflowCommand::CancelTimer { .. } => "CancelTimer",
        WorkflowCommand::AcquireMutex { .. } => "AcquireMutex",
        WorkflowCommand::ReleaseMutex { .. } => "ReleaseMutex",
    }
}

/// Audit an [`ActivityInfo`] at
/// [`register_activity`](crate::SqliteRuntime::register_activity) for a declared,
/// dispatch-time default this v0.1 backend does not implement.
///
/// Returns the first such `(feature, hint)`, or `None` if the activity is
/// registrable.
///
/// This closes the **third** author-declared-feature ingress surface (issue
/// #1069). The first two are the `ScheduleActivity` **command** fields
/// ([`apply_schedule_activity`](super::schedule_activity::apply_schedule_activity)) and the **`WorkflowInfo`** fields
/// ([`register_workflow`](crate::SqliteRuntime::register_workflow)). A `#[activity(...)]` can declare defaults
/// the Postgres worker enforces *from `ActivityInfo` at dispatch*. The
/// `ScheduleActivity` command does NOT carry them. They are
/// `default_schedule_to_close`, `default_heartbeat_timeout`,
/// `default_schedule_to_start`, `circuit_breaker`, `rate_limit_*`,
/// `max_concurrent`, `requires`, `is_local`, and the per-activity cap raisers.
/// A name-only registration never saw them, so they were neither
/// honored nor rejected. The partition (see the crate-level "Unsupported
/// `ActivityInfo`-level features" section):
///
/// - **HONORED** by [`register_activity`], so not reported here:
///   - `default_schedule_to_close`: persisted, and enforced as a terminal
///     `ActivityTimedOut { ScheduleToClose }`.
///   - `default_retry_policy`: the whole policy, backoff and
///     `non_retryable_errors` included. The TYPED path carries it on the
///     command. The RAW path reads the registry at claim time.
///   - `default_start_to_close`: the same two paths.
///   - `default_queue`: recorded. Its routing is a gap, because one writer
///     drains every queue.
///   - `is_local`: `RunLocalActivity` runs the body inline (issue #2029).
/// - **REJECTED** (reported here): each is a dispatch-admission or cross-worker
///   semantic with no single-writer analog, or a cap raiser. A cap raiser would
///   otherwise silently apply the STRICTER global cap.
///   - `default_heartbeat_timeout`: heartbeats are stored, but no scanner times
///     out a silent attempt.
///   - `default_schedule_to_start`: no queue-wait scanner.
///   - `circuit_breaker` (#369), `rate_limit_*` (#332), `max_concurrent` (#247).
///   - `requires`: capability routing.
///   - `default_schedule_to_close` on a local activity, as on Postgres.
///   - A raised `max_input_bytes` / `max_result_bytes` (#252).
/// - **ACCEPTED, inert**: `name`, `module`, and a lone `concurrency_key` (groups a
///   cap that is not set). Also `input_schema` and `output_schema`: only the
///   schema contract reads them (issue #1994).
///
/// The chain is EXHAUSTIVE by intent: adding an execution-affecting field to core
/// `ActivityInfo` should extend this audit rather than silently pass through.
pub(super) fn unsupported_activity_feature(
    info: &ActivityInfo,
) -> Option<(&'static str, &'static str)> {
    first(ACTIVITY_REFUSALS, info).map(|r| (r.feature, r.hint))
}

/// The `ActivityInfo` refusals, most impactful first. The check reports
/// the first match.
pub(super) const ACTIVITY_REFUSALS: &[Refusal<ActivityInfo>] = &[
    Refusal::new(
        "schedule_to_close on a local activity",
        |i: &ActivityInfo| i.is_local && i.default_schedule_to_close.is_some(),
    )
    .hint(
        "A local activity runs inline in the decision cycle, so no task tracks a \
         cross-retry deadline. Postgres rejects it too. Use start_to_close.",
    ),
    Refusal::new("schedule_to_start", |i: &ActivityInfo| {
        i.default_schedule_to_start.is_some()
    })
    .hint(
        "There is no queue-wait (schedule-to-start) timeout scanner on this \
         single-writer backend, so the declared bound would never fire.",
    ),
    Refusal::new("heartbeat_timeout", |i: &ActivityInfo| {
        i.default_heartbeat_timeout.is_some()
    })
    .hint(
        "ctx.heartbeat(..) stores a checkpoint, but no scanner here times out \
         a silent attempt, so a heartbeat-timeout could never be observed. Use \
         start_to_close (honored) for a per-attempt bound, or schedule_to_close \
         (honored) for a total cross-retry deadline.",
    ),
    Refusal::new("circuit_breaker", |i: &ActivityInfo| {
        i.circuit_breaker.is_some()
    })
    .hint(
        "The per-activity circuit breaker (#369) is a dispatch-admission feature \
         with no analog on this backend.",
    ),
    Refusal::new("rate_limit", |i: &ActivityInfo| {
        i.rate_limit_rps.is_some()
            || i.rate_limit_burst.is_some()
            || i.rate_limit_key.is_some()
            || i.rate_limit_key_expr.is_some()
    })
    .hint(
        "Per-activity rate limiting (#332, per-key #699) is a dispatch-admission \
         feature backed by the shared task queue's token buckets, which the \
         single-writer backend has no analog for.",
    ),
    Refusal::new("max_concurrent", |i: &ActivityInfo| {
        i.max_concurrent.is_some()
    })
    .hint(
        "A cluster-wide per-activity concurrency cap (#247) requires the shared \
         task queue's claim-time advisory lock, absent on this backend.",
    ),
    Refusal::new("requires", |i: &ActivityInfo| i.requires.is_some()).hint(
        "Capability-based worker routing (#[activity(requires = \"…\")]) targets a \
         heterogeneous worker fleet, which this single-process backend does not have.",
    ),
    Refusal::new("max_input_bytes", |i: &ActivityInfo| {
        i.max_input_bytes.is_some()
    })
    .hint(
        "A per-activity RAISED input cap is not threaded into this backend's caps, \
         so the STRICTER global default would apply — silently REJECTING an input \
         the activity declared as acceptable. Rejected so the divergence surfaces \
         at setup rather than as a surprising runtime PayloadTooLarge.",
    ),
    Refusal::new("max_result_bytes", |i: &ActivityInfo| {
        i.max_result_bytes.is_some()
    })
    .hint(
        "A per-activity RAISED result cap is not threaded into this backend's caps, \
         so the STRICTER global default would apply — silently REJECTING a result \
         the activity declared as acceptable. Rejected so the divergence surfaces \
         at setup rather than as a surprising runtime PayloadTooLarge.",
    ),
];
