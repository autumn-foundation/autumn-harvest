//! Enforcement of the workflow history ceiling.

use super::execution_timeout::wake_parent_for_child_timeout;
use super::queries::workflow_history_ceiling_query;
use crate::error::HarvestError;
use crate::error::HarvestResult;
use crate::event::WorkflowEvent;
use crate::execution::apply_parent_close_cascade;
use crate::schema::harvest_task_queue;
use crate::schema::harvest_workflow_executions;
use crate::store;
use crate::telemetry::MetricsRecorder;
use crate::types::ExecutionId;
use diesel::BoolExpressionMethods;
use diesel::ExpressionMethods;
use diesel::OptionalExtension;
use diesel::QueryDsl;
use diesel_async::AsyncConnection;
use diesel_async::AsyncPgConnection;
use diesel_async::RunQueryDsl;
use jiff::Timestamp;
use jiff_diesel::ToDiesel;

/// Terminate RUNNING workflow executions whose durable event count has reached
/// or exceeded the operator-configured hard ceiling (issue #493).
///
/// The ceiling is set via `HarvestBuilder::max_workflow_history_events`. No
/// new `WorkflowEvent` variant is introduced. Each affected execution receives
/// an ordinary `WorkflowFailed` event with a machine-readable error string:
/// `"history_ceiling_exceeded: event count {n} >= ceiling {c}"`. Its state
/// moves to `FAILED`. Outstanding task-queue rows are cancelled, and any
/// awaiting parent is notified.
///
/// Idempotency: the inner transaction re-checks `state = 'RUNNING'` under a
/// `FOR UPDATE` lock, so a concurrent completion or a duplicate scanner tick
/// can never double-append the failure event.
///
/// Returns the number of executions that were terminated.
///
/// # Errors
///
/// Returns the first database or persistence error encountered.
///
/// Delegates to [`enforce_workflow_history_ceiling_with_codecs`] under the
/// identity registry (issue #1243). A payload-bearing call site
/// should use the `_with_codecs` sibling instead. This wrapper keeps the
/// pre-#1243 public signature for an out-of-tree caller.
#[cfg(feature = "db")]
pub async fn enforce_workflow_history_ceiling(
    conn: &mut AsyncPgConnection,
    ceiling: u64,
    metrics: &(dyn MetricsRecorder + Send + Sync),
) -> HarvestResult<usize> {
    enforce_workflow_history_ceiling_with_codecs(
        conn,
        ceiling,
        metrics,
        &crate::store::DEFAULT_PAYLOAD_CODECS,
    )
    .await
}

/// [`enforce_workflow_history_ceiling`], encoding through `codecs` (issue #1243).
///
/// # Errors
///
/// Same as [`enforce_workflow_history_ceiling`].
#[cfg(feature = "db")]
#[allow(clippy::too_many_lines)]
pub async fn enforce_workflow_history_ceiling_with_codecs(
    conn: &mut AsyncPgConnection,
    ceiling: u64,
    metrics: &(dyn MetricsRecorder + Send + Sync),
    // Issue #1243: threaded to `apply_parent_close_cascade` below.
    codecs: &crate::payload_codec::PayloadCodecs,
) -> HarvestResult<usize> {
    use diesel::sql_types::{BigInt, Nullable, Text, Uuid as SqlUuid};

    // Find RUNNING executions whose recorded event count >= ceiling.
    // The event_count is selected inline to avoid an N+1 query pattern.
    #[derive(diesel::QueryableByName)]
    struct OversizedRow {
        #[diesel(sql_type = SqlUuid)]
        id: uuid::Uuid,
        #[diesel(sql_type = Text)]
        workflow_id: String,
        #[diesel(sql_type = Text)]
        workflow_name: String,
        #[diesel(sql_type = Text)]
        queue_name: String,
        #[diesel(sql_type = Nullable<SqlUuid>)]
        parent_id: Option<uuid::Uuid>,
        #[diesel(sql_type = Nullable<Text>)]
        parent_close_policy: Option<String>,
        #[diesel(sql_type = BigInt)]
        event_count: i64,
    }

    let ceiling_i64 = i64::try_from(ceiling).unwrap_or(i64::MAX);
    let oversized: Vec<OversizedRow> = diesel::sql_query(workflow_history_ceiling_query())
        .bind::<BigInt, _>(ceiling_i64)
        .load(conn)
        .await
        .map_err(crate::error::database_error)?;

    let count = oversized.len();

    for row in &oversized {
        let exec_id = ExecutionId::from_uuid(row.id);
        let event_count = row.event_count;

        let error_msg =
            format!("history_ceiling_exceeded: event count {event_count} >= ceiling {ceiling}");
        let fail_event = WorkflowEvent::workflow_failed(error_msg.clone());

        let parent_uuid = if row.parent_close_policy.is_none() {
            row.parent_id
        } else {
            None
        };
        let workflow_name = row.workflow_name.clone();
        let queue_name = row.queue_name.clone();

        // `wake_parent_for_child_timeout` below raises a dispatch hint
        // (issue #1429). This scanner claims one row per loop iteration,
        // the same shape as the outbox sweeps and the external-task
        // timeout scanner. Those already use `buffered_settled_in_background`
        // (issue #1429). That function hands the hint to the
        // existing non-blocking background publisher instead of awaiting
        // it inline. Reconciliation is the durability fallback regardless
        // of when the hint reaches the channel.
        let (applied, deferred_starts, closed_children, pending_cancel_metrics) =
            crate::dispatch::buffered_settled_in_background(Box::pin(conn.transaction::<(
                bool,
                Vec<crate::completion_trigger::DeferredTriggerStart>,
                Vec<(ExecutionId, String)>,
                Vec<crate::execution::StartCancelledRun>,
            ), HarvestError, _>(async |conn| {
                let fail_event = fail_event.clone();
                let error_msg = error_msg.clone();
                // Re-check state under FOR UPDATE to guard against concurrent
                // completion or a duplicate scanner tick.
                let current_state: Option<String> = harvest_workflow_executions::table
                    .find(row.id)
                    .for_update()
                    .select(harvest_workflow_executions::state)
                    .first(conn)
                    .await
                    .optional()
                    .map_err(crate::error::database_error)?;

                if current_state.as_deref() != Some("RUNNING") {
                    return Ok((false, Vec::new(), Vec::new(), Vec::new()));
                }

                store::append_single_event(conn, exec_id, fail_event).await?;

                // Transition to FAILED state.
                diesel::update(harvest_workflow_executions::table.find(row.id))
                    .set((
                        harvest_workflow_executions::state.eq("FAILED"),
                        harvest_workflow_executions::output.eq(None::<serde_json::Value>),
                        harvest_workflow_executions::error.eq(Some(error_msg.clone())),
                        harvest_workflow_executions::completed_at.eq(Some(Timestamp::now()).to_diesel()),
                    ))
                    .execute(conn)
                    .await
                    .map_err(crate::error::database_error)?;

                // Cancel outstanding task queue rows.
                diesel::update(
                    harvest_task_queue::table
                        .filter(harvest_task_queue::workflow_exec_id.eq(row.id))
                        .filter(crate::row_guard::row_guard(
                            harvest_task_queue::state
                                .eq("PENDING")
                                .or(harvest_task_queue::state.eq("RUNNING")),
                        )),
                )
                .set((
                    harvest_task_queue::state.eq("FAILED"),
                    harvest_task_queue::error.eq(Some(&error_msg)),
                    harvest_task_queue::completed_at.eq(Some(Timestamp::now()).to_diesel()),
                ))
                .execute(conn)
                .await
                .map_err(crate::error::database_error)?;

                if let Some(parent_uuid) = parent_uuid {
                    wake_parent_for_child_timeout(
                        conn,
                        ExecutionId::from_uuid(parent_uuid),
                        exec_id,
                        &error_msg,
                    )
                    .await?;
                }

                let (mut deferred, closed_children) =
                    apply_parent_close_cascade(conn, exec_id, codecs).await?;
                let mut pending_cancel_metrics = Vec::new();
                let triggers =
                    crate::completion_trigger::evaluate_triggers_for_execution_collecting_with_codecs(
                        conn,
                        exec_id,
                        crate::completion_trigger::TerminalState::Failed,
                        Some(metrics),
                        &mut pending_cancel_metrics,
                        codecs,
                    )
                    .await?;
                deferred.extend(triggers);
                Ok((true, deferred, closed_children, pending_cancel_metrics))
            })))
            .await?;

        if !applied {
            continue;
        }

        // issue #1197, item 1: emitted only now that this transaction has
        // actually committed (`applied` is true).
        crate::execution::emit_start_cancel_metrics(metrics, &pending_cancel_metrics);

        for start in deferred_starts {
            start.spawn();
        }

        tracing::warn!(
            exec_id = %exec_id,
            workflow_name = %workflow_name,
            ceiling = ceiling,
            "workflow execution terminated: history ceiling exceeded"
        );

        crate::telemetry::emit_workflow_terminal(
            metrics,
            &workflow_name,
            &queue_name,
            crate::telemetry::WorkflowStatus::Failed,
        );

        if let Err(e) = crate::execution::check_and_report_unfinished_handlers(
            conn,
            exec_id,
            &workflow_name,
            Some(metrics),
        )
        .await
        {
            tracing::error!(
                exec_id = %exec_id,
                err = %e,
                "Failed to check and report unfinished handlers on history ceiling enforcement"
            );
        }

        if let Err(e) = crate::execution::check_and_report_unfinished_handlers_batch(
            conn,
            &closed_children,
            Some(metrics),
        )
        .await
        {
            tracing::error!(
                child_count = closed_children.len(),
                err = %e,
                "Failed to check and report unfinished handlers on cascaded child executions in history ceiling"
            );
        }

        // Best-effort: count ceiling failures toward the schedule auto-pause threshold.
        // Called after the transaction commits so a counter query failure cannot
        // roll back the terminal transition.
        crate::scheduler::maybe_increment_schedule_failure_counter(
            conn,
            &row.workflow_id,
            &workflow_name,
            None, // schedule_id not available in OversizedRow
            None, // origin not available in OversizedRow; NULL treated as 'scheduled' (backward-compat)
            metrics,
        )
        .await;
    }

    Ok(count)
}
