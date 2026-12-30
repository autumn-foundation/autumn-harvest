//! Workflow execution row reads and completed-state transitions.

use super::terminal_persist::nd_search_attrs_clear_patch;
use crate::cached_stmt::CachePreparedDsl as _;
use crate::error::{HarvestError, HarvestResult};
use crate::models::WorkflowExecution;
use crate::schema::{harvest_workflow_executions, harvest_workflow_executions_ext};
use crate::table_split::SetExt;
use crate::types::ExecutionId;
use diesel::{ExpressionMethods, OptionalExtension, QueryDsl, SelectableHelper};
use diesel_async::{AsyncPgConnection, RunQueryDsl};
use jiff_diesel::ToDiesel;

/// Loads the execution row `exec_id`.
///
/// # Errors
///
/// Returns [`HarvestError::NotFound`] when no row has this id, and a database
/// error when the query fails.
pub(super) async fn load_workflow_execution(
    conn: &AsyncPgConnection,
    exec_id: ExecutionId,
) -> HarvestResult<WorkflowExecution> {
    let mut shared = conn;
    harvest_workflow_executions::table
        .find(exec_id.as_uuid())
        .select(WorkflowExecution::as_select())
        // A load by primary key has one plan. `first` adds this limit.
        .limit(1)
        .cache_prepared()
        .get_result(&mut shared)
        .await
        .optional()
        .map_err(crate::error::database_error)?
        .ok_or_else(|| HarvestError::NotFound(format!("workflow execution {exec_id}")))
}

/// The error for a transition out of `RUNNING` that found the row in `state`.
///
/// A `CANCELLED` row gives [`HarvestError::Cancelled`] with the stored
/// `error`, or a default message when the row has none. A row that is still
/// `RUNNING` did not match the update for another reason. That case and every
/// other terminal state give [`HarvestError::Config`].
pub(super) fn terminal_execution_transition_error(
    exec_id: ExecutionId,
    state: &str,
    error: Option<&str>,
) -> HarvestError {
    match state {
        "CANCELLED" => HarvestError::Cancelled(error.map_or_else(
            || format!("workflow execution {exec_id} is cancelled"),
            ToOwned::to_owned,
        )),
        "RUNNING" => HarvestError::Config(format!(
            "workflow execution {exec_id} did not transition from RUNNING"
        )),
        state => HarvestError::Config(format!(
            "workflow execution {exec_id} is already terminal ({state})"
        )),
    }
}

/// Reads the state of row `exec_id` and returns the error for a failed
/// transition out of `RUNNING`.
///
/// The error is the return value. A missing row gives
/// [`HarvestError::NotFound`]. [`terminal_execution_transition_error`] maps
/// the other states.
///
/// # Errors
///
/// Returns a database error when the read fails.
pub(super) async fn workflow_execution_transition_error(
    conn: &mut AsyncPgConnection,
    exec_id: ExecutionId,
) -> HarvestResult<HarvestError> {
    use crate::schema::harvest_workflow_executions::dsl;

    dsl::harvest_workflow_executions
        .find(exec_id.as_uuid())
        .select((dsl::state, dsl::error))
        .first::<(String, Option<String>)>(conn)
        .await
        .optional()
        .map_err(crate::error::database_error)?
        .map_or_else(
            || {
                Ok(HarvestError::NotFound(format!(
                    "workflow execution {exec_id}"
                )))
            },
            |(state, error)| {
                Ok(terminal_execution_transition_error(
                    exec_id,
                    &state,
                    error.as_deref(),
                ))
            },
        )
}

/// The input, memo and headers a workflow retry starts with, decoded
/// (issue #1979, issue #2043).
///
/// The start path encodes them again. A value this registry cannot decode
/// returns `None`, so the run fails without a retry. A missing key must not
/// roll back the failure write. The codec error text is not logged.
pub(super) fn decode_retry_payload(
    codecs: &crate::payload_codec::PayloadCodecs,
    execution: &WorkflowExecution,
) -> Option<RetryPayload> {
    let decoded = codecs.decode_column(&execution.input).and_then(|input| {
        let memo = codecs.decode_column_opt(execution.memo.as_ref())?;
        let headers = execution
            .context_headers
            .as_ref()
            .map(|stored| codecs.decode_headers(stored))
            .transpose()?;
        Ok((input, memo, headers))
    });
    if decoded.is_err() {
        tracing::warn!(
            exec_id = %execution.id,
            "workflow retry skipped: the stored input, memo or headers could not be decoded"
        );
    }
    decoded.ok()
}

/// What [`decode_retry_payload`] returns: input, memo and headers.
type RetryPayload = (
    serde_json::Value,
    Option<serde_json::Value>,
    Option<std::collections::HashMap<String, String>>,
);

/// Seal the execution row `COMPLETED` with `output`, which is the stored
/// form. The caller encodes it with [`PayloadCodecs::encode_column`]
/// (issue #1979).
///
/// It also clears the non-determinism block marker and, when the row was
/// blocked, its `search_attrs` diagnostic.
///
/// # Errors
///
/// Returns the error of [`workflow_execution_transition_error`] when the row
/// is not `RUNNING`, and a database error when a query fails.
///
/// [`PayloadCodecs::encode_column`]: crate::payload_codec::PayloadCodecs::encode_column
pub(super) async fn update_workflow_execution_completed(
    conn: &mut AsyncPgConnection,
    exec_id: ExecutionId,
    worker_id: &str,
    output: &serde_json::Value,
) -> HarvestResult<()> {
    // Issue #603: read the block state before the update, so the
    // `search_attrs` clear below can depend on it. The read takes no lock. A
    // race against a concurrent block is harmless. The block path stamps its
    // own diagnostic. The next terminal transition, or the guarded path of
    // `clear_nd_block`, catches a missed clear.
    let was_nd_blocked = read_nd_blocked(conn, exec_id).await?;

    let updated = send_completed_update(conn, exec_id, worker_id, output).await?;

    if updated == 0 {
        return Err(workflow_execution_transition_error(conn, exec_id).await?);
    }

    // Issue #603: the column reset above clears only the marker. The
    // `search_attrs` diagnostic needs its own clear. Otherwise a blocked
    // execution that completes on a path around the `clear_nd_block` hook
    // keeps a false `failure_cause=non_determinism`.
    // Only a blocked row is cleared. An unconditional clear would delete user
    // `search_attrs` of the same name. Rows from before these keys became
    // reserved can hold them.
    if was_nd_blocked {
        crate::store::update_search_attrs(conn, exec_id, &nd_search_attrs_clear_patch()).await?;
    }

    Ok(())
}

/// Whether the row `exec_id` has a non-determinism block (issue #603). It
/// takes no lock.
///
/// # Errors
///
/// Returns a database error when the query fails.
pub(super) async fn read_nd_blocked(
    shared: &AsyncPgConnection,
    exec_id: ExecutionId,
) -> HarvestResult<bool> {
    use crate::schema::harvest_workflow_executions::dsl;
    let mut shared = shared;
    dsl::harvest_workflow_executions
        .find(exec_id.as_uuid())
        .select(dsl::nd_blocked_at.is_not_null())
        .first::<bool>(&mut shared)
        .await
        .optional()
        .map_err(crate::error::database_error)
        .map(|blocked| blocked.unwrap_or(false))
}

/// Move the row `exec_id` from `RUNNING` to `COMPLETED`. Returns the number of
/// changed rows, 0 or 1.
///
/// `output` is the stored form. See [`update_workflow_execution_completed`].
///
/// # Errors
///
/// Returns a database error when the update fails.
pub(super) async fn send_completed_update(
    shared: &AsyncPgConnection,
    exec_id: ExecutionId,
    worker_id: &str,
    output: &serde_json::Value,
) -> HarvestResult<usize> {
    use crate::schema::harvest_workflow_executions::dsl;
    let mut shared = shared;
    diesel::update(
        dsl::harvest_workflow_executions
            .find(exec_id.as_uuid())
            .filter(dsl::state.eq("RUNNING")),
    )
    .set((
        dsl::state.eq("COMPLETED"),
        dsl::output.eq(Some(output.clone())),
        dsl::error.eq(None::<String>),
        dsl::sticky_worker_id.eq(Some(worker_id.to_string())),
        dsl::completed_at.eq(Some(jiff::Timestamp::now()).to_diesel()),
        // A second ND-block reset (issue #603). Some terminal paths bypass
        // the pause-guarded persist transaction and its clear hook. They must
        // not leave a stale block marker on a closed run.
        dsl::nd_blocked_at.eq(None::<crate::time::sql::SqlTimestamp>),
        SetExt(harvest_workflow_executions_ext::nd_block_reason.eq(None::<String>)),
        dsl::nd_block_count.eq(0),
    ))
    .cache_prepared()
    .execute(&mut shared)
    .await
    .map_err(crate::error::database_error)
}
