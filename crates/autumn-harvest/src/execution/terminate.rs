//! Termination of a workflow execution.

use crate::schema::harvest_workflow_executions_ext;
use crate::table_split::SetExt;
use diesel::ExpressionMethods;
use diesel::OptionalExtension;
use diesel::QueryDsl;
use diesel::SelectableHelper;
use diesel_async::AsyncConnection;
use diesel_async::AsyncPgConnection;
use diesel_async::RunQueryDsl;
use jiff::Timestamp;
use jiff_diesel::ToDiesel;

use super::cancel::notify_awaited_parent_of_child_terminal;
use super::cascade::apply_parent_close_cascade;
use super::params::CancelledWorkflowExecution;
use super::resume::shift_sla_for_pause;
use super::unfinished_handlers::check_and_report_unfinished_handlers_batch;
use crate::completion_trigger::DeferredTriggerStart;
use crate::error::HarvestError;
use crate::error::HarvestResult;
use crate::error::database_error;
use crate::event::WorkflowEvent;
use crate::models::WorkflowExecution;
use crate::queue;
use crate::schema::harvest_workflow_executions;
use crate::store;
use crate::types::ExecutionId;

/// Hard-finalize a workflow execution to `TERMINATED` regardless of its
/// current live state.
///
/// `cancel_workflow_execution` is the graceful path: it requires the
/// execution to be `RUNNING`/`PAUSED` and the workflow body must observe
/// the cancellation cooperatively (`is_cancelled`/`check_cancellation`).
/// `terminate_workflow_execution` is the forceful operator escape hatch.
/// It seals a live run (`RUNNING`/`SUSPENDED`/`PAUSED`) in the `TERMINATED`
/// state unilaterally. Result-awaiting callers see
/// [`HarvestError::Terminated`], distinct from a cooperative `CANCELLED` and
/// from a `FAILED`. Open task rows are still failed, so workers stop work on
/// a torn-down execution.
///
/// This emits a [`WorkflowEvent::WorkflowCancelled`] (no new event variant —
/// the append-only contract is intact) and records the supplied reason on
/// the row. It is **idempotent against any already-terminal state**
/// (`COMPLETED`/`FAILED`/`CANCELLED`/`TIMED_OUT`/`CONTINUED_AS_NEW`/
/// `TERMINATED`): the call is a non-mutating no-op that appends no second
/// terminal transition.
///
/// # Errors
///
/// Returns [`HarvestError::NotFound`] when the execution does not exist
/// and [`HarvestError::Database`] for persistence failures.
#[allow(clippy::too_many_lines)]
pub async fn terminate_workflow_execution_collect(
    conn: &mut AsyncPgConnection,
    exec_id: ExecutionId,
    reason: &str,
) -> HarvestResult<(
    CancelledWorkflowExecution,
    Vec<DeferredTriggerStart>,
    Vec<(ExecutionId, String)>,
    Option<(String, String)>,
)> {
    let reason = reason.trim();
    let reason = if reason.is_empty() {
        "workflow termination requested".to_string()
    } else {
        reason.to_string()
    };

    let (cancel_result, deferred_starts, closed_children) =
        Box::pin(conn.transaction::<_, HarvestError, _>(async |conn| {
            let execution = harvest_workflow_executions::table
                .find(exec_id.as_uuid())
                .select(WorkflowExecution::as_select())
                .for_update()
                .first(conn)
                .await
                .optional()
                .map_err(database_error)?
                .ok_or_else(|| HarvestError::NotFound(format!("workflow execution {exec_id}")))?;

            // A rebalanced seal is not a terminal prior (issue #964). The run
            // is alive on another shard. An idempotent success here would tell
            // the operator, or a parent-close cascade, that the run stopped
            // when it did not. Refuse retryably, as cancel does. A seal whose
            // live copy is already observed terminal stays an idempotent no-op.
            if execution.state == "MIGRATED" && execution.migrated_run_terminal_at.is_none() {
                return Err(HarvestError::ShardUnavailable {
                    shard_id: execution.migrated_to_shard.unwrap_or(execution.shard_id),
                    reason: format!(
                        "workflow execution {exec_id} was rebalanced onto another shard \
                         (state MIGRATED); this row is a forwarding seal, not the live \
                         run, so it cannot be terminated here"
                    ),
                });
            }

            // Idempotent no-op against any already-terminal state
            // (issue #504, AC #7): never append a duplicate terminal
            // transition. `idempotent` returns the existing state with
            // `newly_cancelled = false`.
            if crate::erase::is_terminal_state(&execution.state) {
                return Ok((
                    CancelledWorkflowExecution::idempotent(exec_id, execution),
                    Vec::new(),
                    Vec::new(),
                ));
            }

            // Undecoded: this reads `next_event_id` only (see the loader's docs).
            let history = store::load_history_undecoded(conn, exec_id).await?;
            store::append_events(
                conn,
                exec_id,
                &[WorkflowEvent::WorkflowCancelled {
                    reason: reason.clone(),
                }],
                history.next_event_id,
            )
            .await?;

            let completed_at = Timestamp::now();
            // Mirror cancel/resume: if this execution was PAUSED, push
            // sla_deadline_at forward by the pause span. Then the SLA scanner
            // records no false breach for time spent paused before terminate
            // (issue #383 × #487). The scanner judges terminal rows by
            // `sla_deadline_at < COALESCE(completed_at, NOW())`. A stale
            // deadline that elapsed during the pause would count a
            // suspended-clock run as breached. Only extend a deadline that was
            // still ahead when the pause began. A deadline that elapsed while
            // RUNNING stays in the past, so its breach is still observed.
            let new_sla_deadline_at = if execution.state == "PAUSED" {
                execution
                    .sla_deadline_at
                    .map(|d| shift_sla_for_pause(d, execution.paused_at, completed_at))
            } else {
                execution.sla_deadline_at
            };

            // No state-precondition filter: operator override force-writes
            // the live run to the sealed TERMINATED state.
            diesel::update(harvest_workflow_executions::table.find(exec_id.as_uuid()))
                .set((
                    harvest_workflow_executions::state.eq("TERMINATED"),
                    harvest_workflow_executions::output.eq(None::<serde_json::Value>),
                    harvest_workflow_executions::error.eq(Some(reason.clone())),
                    harvest_workflow_executions::completed_at.eq(Some(completed_at).to_diesel()),
                    SetExt(
                        harvest_workflow_executions_ext::sla_deadline_at
                            .eq(new_sla_deadline_at.to_diesel()),
                    ),
                    // Clear active-pause metadata when terminating a paused
                    // run so it does not appear terminal-and-paused (#383).
                    harvest_workflow_executions::paused_at
                        .eq(None::<crate::time::sql::SqlTimestamp>),
                    harvest_workflow_executions::pause_reason.eq(None::<String>),
                    harvest_workflow_executions::pause_actor.eq(None::<String>),
                ))
                .execute(conn)
                .await
                .map_err(database_error)?;

            let failed_task_count = queue::fail_open_tasks_for_execution(
                conn,
                exec_id,
                &format!("workflow terminated: {reason}"),
            )
            .await?;
            // Wake a parent blocked on this child's await (#787):
            // force-terminating an awaited child out-of-band must surface
            // to the parent so it does not park forever.
            // Issue #1243: same identity-registry rationale as
            // `cancel_workflow_execution_collect` above. Neither write
            // carries a payload-bearing field. This public entry point has
            // no configured registry threaded through it.
            notify_awaited_parent_of_child_terminal(
                conn,
                exec_id,
                &execution,
                format!("child workflow terminated: {reason}"),
                &crate::store::DEFAULT_PAYLOAD_CODECS,
            )
            .await?;
            let (mut deferred, closed_children) =
                apply_parent_close_cascade(conn, exec_id, &crate::store::DEFAULT_PAYLOAD_CODECS)
                    .await?;
            // Force-terminate fires `Terminated` completion triggers, NOT
            // `Cancelled` — a force-kill is distinct from a cooperative
            // cancellation downstream (issue #504). Operators opt into
            // terminate cascades by registering `terminal_states:
            // ["Terminated"]`.
            // issue #1197, item 1: this path never threads a metrics recorder,
            // so the plain wrapper's own throwaway collector is already
            // correct here.
            // Issue #1243: same residual gap as `cancel_workflow_execution_collect`
            // — no configured registry reaches this public entry point.
            let triggers = crate::completion_trigger::evaluate_triggers_for_execution_with_codecs(
                conn,
                exec_id,
                crate::completion_trigger::TerminalState::Terminated,
                None,
                &crate::store::DEFAULT_PAYLOAD_CODECS,
            )
            .await?;
            deferred.extend(triggers);

            let prior_state = execution.state.clone();
            Ok((
                CancelledWorkflowExecution::newly_cancelled(
                    exec_id,
                    "TERMINATED",
                    reason,
                    failed_task_count,
                    execution.workflow_name.clone(),
                    execution.queue_name.clone(),
                    prior_state,
                ),
                deferred,
                closed_children,
            ))
        }))
        .await?;

    let mut deferred_checks = Vec::new();
    let mut terminate_metrics = None;
    if cancel_result.newly_cancelled {
        deferred_checks.push((exec_id, cancel_result.workflow_name.clone()));
        if matches!(
            cancel_result.prior_state.as_str(),
            "RUNNING" | "SUSPENDED" | "PAUSED"
        ) {
            terminate_metrics = Some((
                cancel_result.workflow_name.clone(),
                cancel_result.queue_name.clone(),
            ));
        }
    }
    deferred_checks.extend(closed_children);

    Ok((
        cancel_result,
        deferred_starts,
        deferred_checks,
        terminate_metrics,
    ))
}

/// Hard-finalize a workflow execution to `TERMINATED` regardless of its
/// current live state.
///
/// `cancel_workflow_execution` is the graceful path: it requires the
/// execution to be `RUNNING`/`PAUSED` and the workflow body must observe
/// the cancellation cooperatively (`is_cancelled`/`check_cancellation`).
/// `terminate_workflow_execution` is the forceful operator escape hatch.
/// It seals a live run (`RUNNING`/`SUSPENDED`/`PAUSED`) in the `TERMINATED`
/// state unilaterally. Result-awaiting callers see
/// [`HarvestError::Terminated`], distinct from a cooperative `CANCELLED` and
/// from a `FAILED`. Open task rows are still failed, so workers stop work on
/// a torn-down execution.
///
/// This emits a [`WorkflowEvent::WorkflowCancelled`] (no new event variant —
/// the append-only contract is intact) and records the supplied reason on
/// the row. It is **idempotent against any already-terminal state**
/// (`COMPLETED`/`FAILED`/`CANCELLED`/`TIMED_OUT`/`CONTINUED_AS_NEW`/
/// `TERMINATED`): the call is a non-mutating no-op that appends no second
/// terminal transition.
///
/// # Errors
///
/// Returns [`HarvestError::NotFound`] when the execution does not exist
/// and [`HarvestError::Database`] for persistence failures.
pub async fn terminate_workflow_execution(
    conn: &mut AsyncPgConnection,
    exec_id: ExecutionId,
    reason: &str,
    metrics: &(dyn crate::telemetry::MetricsRecorder + Send + Sync),
) -> HarvestResult<CancelledWorkflowExecution> {
    let (cancel_result, deferred_starts, deferred_checks, deferred_terminal) =
        terminate_workflow_execution_collect(conn, exec_id, reason).await?;

    let _ = check_and_report_unfinished_handlers_batch(conn, &deferred_checks, Some(metrics)).await;
    if let Some((workflow_name, queue_name)) = deferred_terminal {
        crate::telemetry::emit_workflow_terminal(
            metrics,
            &workflow_name,
            &queue_name,
            crate::telemetry::WorkflowStatus::Terminated,
        );
    }
    for start in deferred_starts {
        start.spawn();
    }

    Ok(cancel_result)
}

/// Whether `state` releases the `(workflow_name, workflow_id)` uniqueness
/// slot (issue #1308).
///
/// Exactly `CONTINUED_AS_NEW` and `TERMINATED` — the two states the partial
/// unique index `harvest_we_workflow_name_workflow_id_active_key` excludes.
/// An ordinary terminal run (`COMPLETED`, `FAILED`, `CANCELLED`,
/// `TIMED_OUT`) still occupies the key: `worker::resolve_successor_slot` and
/// the re-run `RejectDuplicate` check both reject on it.
///
/// This is narrower than [`crate::erase::is_terminal_state`], which governs
/// replay and delivery semantics, not uniqueness. A cross-shard occupancy
/// check must use this definition, not that one. Otherwise it disagrees with
/// the same-shard checks it stands in for.
#[must_use]
pub fn workflow_id_slot_is_released(state: &str) -> bool {
    matches!(state, "CONTINUED_AS_NEW" | "TERMINATED")
}
