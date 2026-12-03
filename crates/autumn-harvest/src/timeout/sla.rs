//! Detection of workflow SLA breaches.

use crate::error::HarvestResult;
use crate::schema::harvest_workflow_executions_ext;
use crate::table_split::SetExt;
use diesel::ExpressionMethods;
use diesel_async::AsyncPgConnection;
use diesel_async::RunQueryDsl;
use jiff::Timestamp;
use jiff_diesel::ToDiesel;

/// Detect and mark workflow executions that have exceeded their declared soft
/// SLA budget (issue #487).
///
/// The scanner atomically flips `sla_breached = true` and sets
/// `sla_breached_at` for every unmarked, non-PAUSED execution whose
/// `sla_deadline_at` has elapsed. It measures against
/// `COALESCE(completed_at, NOW())`.
///
/// - RUNNING rows (no `completed_at`) are compared against the current time, as
///   before.
/// - Already-terminal rows (`COMPLETED` / `FAILED` / `CANCELLED` / `TIMED_OUT` /
///   `TERMINATED` / `CONTINUED_AS_NEW`) are compared against their **actual
///   terminal timestamp** (`completed_at`). A run that finished *before* its
///   deadline never breaches (no false positive). A run that crossed the
///   deadline and then went terminal within one scan interval is still caught
///   after the fact. That covers completion, failure, cancel, terminate,
///   timeout, and continue-as-new alike, with no separate per-path marker.
/// - PAUSED rows are excluded: pause suspends the SLA clock.
///
/// It emits `harvest.workflow.sla_breached{workflow, queue}` **exactly once per
/// run**.
///
/// **This function never terminates, cancels, fails, or otherwise alters the
/// lifecycle of the run.**  A breaching run that later completes still reaches
/// COMPLETED with its normal result.  No `WorkflowEvent` is appended and
/// `harvest_events` is left untouched (zero replay footprint, same posture as
/// query handlers).
///
/// Idempotency is guaranteed by the `WHERE sla_breached = false` guard combined
/// with the `RETURNING` clause: repeated scans and concurrent workers on the
/// same shard cannot double-count a breach.
///
/// # Errors
///
/// Returns [`HarvestError::Database`] on query failure.
#[cfg(feature = "db")]
pub async fn enforce_workflow_sla_breaches(
    conn: &mut AsyncPgConnection,
    metrics: &(dyn crate::telemetry::MetricsRecorder + Send + Sync),
) -> HarvestResult<usize> {
    use crate::schema::harvest_workflow_executions;
    use diesel::dsl::sql;
    use diesel::sql_types::Bool;

    let now = Timestamp::now();
    let breached: Vec<(uuid::Uuid, String, String)> =
        diesel::update(harvest_workflow_executions::table)
            // Exclude only PAUSED (pause suspends the SLA clock); RUNNING and all
            // terminal states are eligible.
            .filter(harvest_workflow_executions::state.ne("PAUSED"))
            .filter(harvest_workflow_executions_ext::sla_deadline_at.is_not_null())
            .filter(harvest_workflow_executions_ext::sla_breached.eq(false))
            // RUNNING rows compare against NOW(); terminal rows against their
            // actual completion instant, so finishing before the deadline never
            // counts as a breach.
            //
            // The second clause repeats the tail of the predicate of
            // `idx_harvest_executions_sla_deadline`. The first clause implies
            // it, but Postgres cannot prove that. Without the repeat the
            // index is never a candidate and the scan reads the whole table.
            // The clause never changes the result set: a NULL `completed_at`
            // passes, and a set one passes exactly when the first clause does.
            .filter(sql::<Bool>(
                "sla_deadline_at < COALESCE(completed_at, NOW()) \
                 AND (completed_at IS NULL OR completed_at > sla_deadline_at)",
            ))
            .set((
                SetExt(harvest_workflow_executions_ext::sla_breached.eq(true)),
                SetExt(harvest_workflow_executions_ext::sla_breached_at.eq(Some(now).to_diesel())),
            ))
            .returning((
                harvest_workflow_executions::id,
                harvest_workflow_executions::workflow_name,
                harvest_workflow_executions::queue_name,
            ))
            .get_results(conn)
            .await
            .map_err(crate::error::database_error)?;

    let count = breached.len();

    for (exec_uuid, workflow_name, queue_name) in &breached {
        tracing::warn!(
            exec_id = %exec_uuid,
            workflow_name = %workflow_name,
            queue = %queue_name,
            "soft SLA deadline exceeded — run continues to completion"
        );
        metrics.record_workflow_sla_breach(workflow_name, queue_name);
    }

    Ok(count)
}
