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
/// [`register_activity`](crate::SqliteRuntime::register_activity) for a declared
/// option that Postgres refuses too.
///
/// Returns the first such `(feature, hint)`, or `None` if the activity is
/// registrable.
///
/// This closes the **third** author-declared-feature ingress surface (issue
/// #1069). The first two are the `ScheduleActivity` **command** fields
/// ([`apply_schedule_activity`](super::schedule_activity::apply_schedule_activity))
/// and the **`WorkflowInfo`** fields
/// ([`register_workflow`](crate::SqliteRuntime::register_workflow)). A
/// `#[activity(...)]` declares defaults that the Postgres worker reads from
/// `ActivityInfo` at dispatch. The command does not carry them. So each one is
/// honored here or refused here, never dropped:
///
/// - **HONORED** by [`register_activity`], so not reported here:
///   - `default_schedule_to_close`: a terminal `ActivityTimedOut
///     { ScheduleToClose }`.
///   - `default_retry_policy` and `default_start_to_close`: the TYPED path
///     carries them on the command. The RAW path reads the registry at claim.
///   - `default_queue`: recorded. Its routing is a gap, because one writer
///     drains every queue.
///   - `is_local`: `RunLocalActivity` runs the body inline (issue #2029).
///   - The dispatch options: `default_heartbeat_timeout`,
///     `default_schedule_to_start`, `circuit_breaker`, `rate_limit_*`,
///     `max_concurrent` with `concurrency_key`, `requires`, and the
///     `max_input_bytes` and `max_result_bytes` caps. See
///     [`dispatch`](crate::dispatch). Registration refuses each bad value
///     that the Postgres worker refuses at start.
/// - **REFUSED** (reported here): `default_schedule_to_close` on a local
///   activity, as on Postgres.
/// - **ACCEPTED, inert**: `name`, `module`, and a lone `concurrency_key` (it
///   groups a cap that is not set). Also `input_schema` and
///   `output_schema`: only the schema contract reads them (issue #1994).
///
/// The chain is EXHAUSTIVE by intent: adding an execution-affecting field to core
/// `ActivityInfo` should extend this audit rather than silently pass through.
pub(super) fn unsupported_activity_feature(
    info: &ActivityInfo,
) -> Option<(&'static str, &'static str)> {
    first(ACTIVITY_REFUSALS, info).map(|r| (r.feature, r.hint))
}

/// The `ActivityInfo` refusals. Each one is a refusal of Postgres too.
pub(super) const ACTIVITY_REFUSALS: &[Refusal<ActivityInfo>] = &[Refusal::new(
    "schedule_to_close on a local activity",
    |i: &ActivityInfo| i.is_local && i.default_schedule_to_close.is_some(),
)
.hint(
    "A local activity runs inline in the decision cycle, so no task tracks a \
     cross-retry deadline. Postgres rejects it too. Use start_to_close.",
)];
