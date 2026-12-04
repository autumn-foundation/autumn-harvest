//! Loads of a workflow execution by id or by key.

use crate::cached_stmt::CachePreparedDsl as _;
use diesel::ExpressionMethods;
use diesel::OptionalExtension;
use diesel::QueryDsl;
use diesel::SelectableHelper;
use diesel_async::AsyncPgConnection;
use diesel_async::RunQueryDsl;

use crate::error::HarvestError;
use crate::error::HarvestResult;
use crate::error::database_error;
use crate::models::WorkflowExecution;
use crate::schema::harvest_execution_summaries;
use crate::schema::harvest_workflow_executions;
use crate::types::ExecutionId;

/// Non-locking lookup used for the `TerminateIfRunning` pre-check outside
/// any transaction.
///
/// Also used by [`crate::throttle::resolve_bypass`] to predict the
/// authoritative start path's attach-vs-create decision ahead of it.
/// Returns `None` if no non-sealed execution exists.
///
/// An observed-terminal `MIGRATED` seal no longer occupies the
/// active-uniqueness slot (issue #1317). The widened index already excludes
/// it. So a fresh start of any reuse policy succeeds against it via a plain
/// `INSERT`. This function's callers care about the reuse-policy branch
/// (`load_workflow_execution_by_key_for_update`'s ATTACH/CREATE decision).
/// That branch is never even reached for a SOLE reconciled seal, because
/// nothing conflicts with the insert.
///
/// Returning the seal as `Some` here would read as a live prior. That
/// would wrongly tell `resolve_bypass` to skip the throttle reservation
/// for what is actually a fresh admission (fresh review, P2 follow-up
/// considered and rejected). See
/// `an_allow_duplicate_start_creates_a_fresh_run_too_once_the_seal_is_reconciled`
/// and `a_reconciled_seal_alone_does_not_bypass_the_throttle_token`. Both
/// pin the fresh-create outcome this exclusion must keep agreeing with.
pub async fn try_load_by_key(
    conn: &mut AsyncPgConnection,
    workflow_name: &str,
    workflow_id: &str,
) -> HarvestResult<Option<WorkflowExecution>> {
    harvest_workflow_executions::table
        .filter(harvest_workflow_executions::workflow_name.eq(workflow_name))
        .filter(harvest_workflow_executions::workflow_id.eq(workflow_id))
        .filter(harvest_workflow_executions::state.ne_all(["CONTINUED_AS_NEW", "TERMINATED"]))
        .filter(harvest_workflow_executions::migrated_run_terminal_at.is_null())
        .select(WorkflowExecution::as_select())
        .first(conn)
        .await
        .optional()
        .map_err(database_error)
}

/// Any-state existence check keyed on `(workflow_name, workflow_id)`.
///
/// Returns `true` when a row exists in ANY state. That includes the sealed
/// `CONTINUED_AS_NEW`/`TERMINATED` states, which [`try_load_by_key`] and
/// [`try_load_active_execution_for_update`] both exclude. It also includes
/// the terminal `COMPLETED`/`FAILED`/`CANCELLED`/`TIMED_OUT` states, which the
/// active-only lock excludes.
///
/// The completion-trigger cross-shard relay (issue #618) uses this to
/// recognise a stale one-shot outbox row whose deterministic target already
/// ran. A target sealed or completed since its first start counts as
/// DELIVERED, never as a fresh (gated) admission. Read-only and unlocked. The
/// exactly-one-path-per-row invariant of the relay keeps it stable (see
/// `completion_trigger::relay_gate_checked_start`). Do NOT use this as a
/// create/attach existence lock. That is the job of
/// [`try_load_active_execution_for_update`], which must stay active-only for
/// the webhook and fresh-create paths.
pub async fn execution_exists_by_key(
    conn: &mut AsyncPgConnection,
    workflow_name: &str,
    workflow_id: &str,
) -> HarvestResult<bool> {
    diesel::select(diesel::dsl::exists(
        harvest_workflow_executions::table
            .filter(harvest_workflow_executions::workflow_name.eq(workflow_name))
            .filter(harvest_workflow_executions::workflow_id.eq(workflow_id)),
    ))
    .get_result::<bool>(conn)
    .await
    .map_err(database_error)
}

/// Does a `harvest_execution_summaries` row prove a `(workflow_name,
/// workflow_id)` execution completed and was later retention-collected?
///
/// Retention can remove a `harvest_workflow_executions` row shortly after
/// completion (`--summary-age` as low as one second). So
/// [`execution_exists_by_key`] returning `false` is not proof an execution
/// never ran. It only proves the execution is not LIVE right now.
/// Summaries are opt-in. This can also return `false` for a genuinely
/// retained execution when summaries are disabled. Callers must not treat
/// that as proof of absence either.
pub async fn execution_summary_exists_by_key(
    conn: &mut AsyncPgConnection,
    workflow_name: &str,
    workflow_id: &str,
) -> HarvestResult<bool> {
    diesel::select(diesel::dsl::exists(
        harvest_execution_summaries::table
            .filter(harvest_execution_summaries::workflow_name.eq(workflow_name))
            .filter(harvest_execution_summaries::workflow_id.eq(workflow_id)),
    ))
    .get_result::<bool>(conn)
    .await
    .map_err(database_error)
}

/// Load a workflow execution row by execution ID without locking.
pub async fn load_execution(
    conn: &mut AsyncPgConnection,
    exec_id: ExecutionId,
) -> HarvestResult<WorkflowExecution> {
    harvest_workflow_executions::table
        .find(exec_id.as_uuid())
        .select(WorkflowExecution::as_select())
        // A load by primary key has one plan. `first` adds this limit.
        .limit(1)
        .cache_prepared()
        .get_result(conn)
        .await
        .optional()
        .map_err(database_error)?
        .ok_or_else(|| HarvestError::NotFound(format!("workflow execution {exec_id}")))
}
