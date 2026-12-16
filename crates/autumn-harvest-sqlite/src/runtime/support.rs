//! Duration and span helpers.

use autumn_harvest::ExecutionId;
use autumn_harvest::executor::WorkflowExecuteSpanMeta;

use crate::error::SqliteError;

/// Convert a [`std::time::Duration`] budget to whole milliseconds, saturating a
/// pathologically-large value to [`i64::MAX`] instead of panicking/overflowing
/// (issue #1069). The schedule path uses it to persist an activity's
/// `start_to_close_override` onto the task row, on the same millisecond clock as
/// every other epoch value.
/// [`worker::drain_ready`](crate::worker::drain_ready) also uses it to resolve an
/// activity's `schedule_to_close` deadline at claim time.
pub fn duration_to_millis_saturating(d: std::time::Duration) -> i64 {
    i64::try_from(d.as_millis()).unwrap_or(i64::MAX)
}

/// Convert a positive `d` to whole milliseconds, rounded up (issue #2029).
///
/// A timeout or a backoff then never ends before its declared duration. A
/// pathologically large value saturates to [`i64::MAX`].
pub(super) fn duration_to_millis_ceil(d: std::time::Duration) -> i64 {
    i64::try_from(d.as_nanos().div_ceil(1_000_000)).unwrap_or(i64::MAX)
}

/// Build the [`WorkflowExecuteSpanMeta`] the drive path threads into the core
/// executor each cycle (issue #1069).
///
/// The `run_workflow_lending_history` entry point reads the
/// business `workflow_id` ONLY from `span_meta.workflow_id`. That is the value
/// of `ctx.info().workflow_id` (issue #698), documented for minting idempotency
/// keys. There is no dedicated parameter for it, unlike `workflow_name`, which
/// populates `ctx.info().workflow_type`. So `span_meta = None` left
/// `ctx.info().workflow_id` empty for EVERY execution. All `SQLite` runs then
/// shared one empty id, while the Postgres worker injects the real
/// `StartWorkflowParams.workflow_id`. That was a silent divergence on a
/// documented core surface.
///
/// Every other field is set to the exact value the prior `None` produced
/// (`queue ""`, build/timeout/deadline `None`, `is_replay = false`).
/// Issue #2021 adds `cancel_reason`, a pending cancel request that
/// `ctx.cancellation_reason()` reports.
///
/// `parent_execution_id` is the stored parent link of a child (issue #2026).
/// It is `None` for a top-level run. The Postgres worker sets the same value,
/// so `ctx.info().parent_execution_id` agrees on both backends. The recorded
/// span fields are inert here (no `OTel` worker/subscriber on this backend).
///
/// `now` is the clock of the cycle. A live `system_now` reads it, so a clock
/// read agrees with the timers and the activities of the cycle. A
/// `run_until_blocked_as_of` drive then keeps one clock (issue #2276).
///
/// `shard_id` is the slot of the file, or `UNENCODED` for an unclaimed file.
/// The core gives it to the context as the current shard of the run, as the
/// Postgres worker gives the shard of the row. A `ParentShard` child then
/// mints its id on it.
pub(super) fn drive_span_meta(
    workflow_name: &str,
    workflow_id: &str,
    cancel_reason: Option<String>,
    parent_execution_id: Option<ExecutionId>,
    now: i64,
    shard_id: i64,
) -> WorkflowExecuteSpanMeta {
    WorkflowExecuteSpanMeta {
        workflow_name: workflow_name.to_string(),
        workflow_id: workflow_id.to_string(),
        shard_id,
        queue_name: String::new(),
        drive_clock: Some(autumn_harvest::time::from_millisecond_clamped(now)),
        is_replay: false,
        link_traceparent: None,
        build_id: None,
        execution_timeout: None,
        deadline_at: None,
        parent_execution_id,
        // The worker passes no start source (issue #2082). The store sets the
        // column for a batch, a fork, a reset and a re-run only.
        start_provenance: autumn_harvest::types::StartProvenance::default(),
        cancellation_reason: cancel_reason,
    }
}

/// Record one execution's fleet-pass error (issue #1530).
///
/// Log every error so none is silently dropped. Keep only the first for
/// the caller. Later executions in this pass still run.
pub(super) fn record_fleet_error(
    exec: ExecutionId,
    err: SqliteError,
    first_error: &mut Option<SqliteError>,
) {
    tracing::warn!(
        execution_id = %exec,
        error = %err,
        "execution failed this decision cycle; the fleet poll continues with the rest"
    );
    first_error.get_or_insert(err);
}
