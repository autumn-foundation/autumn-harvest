//! Commit and enforcement of the workflow execution timeout.

use super::classify::TimeoutKind;
use super::classify::classify_workflow_timeout;
use crate::error::HarvestError;
use crate::error::HarvestResult;
use crate::error::TimeoutType;
use crate::event::WorkflowEvent;
use crate::execution::apply_parent_close_cascade;
use crate::models::WorkflowExecution;
use crate::queue;
use crate::schema::harvest_task_queue;
use crate::schema::harvest_workflow_executions;
use crate::schema::harvest_workflow_executions_ext;
use crate::store;
use crate::table_split::SetExt;
use crate::telemetry::MetricsRecorder;
use crate::types::ExecutionId;
use diesel::BoolExpressionMethods;
use diesel::ExpressionMethods;
use diesel::OptionalExtension;
use diesel::QueryDsl;
use diesel::SelectableHelper;
use diesel_async::AsyncConnection;
use diesel_async::AsyncPgConnection;
use diesel_async::RunQueryDsl;
use jiff::Timestamp;
use jiff_diesel::ToDiesel;

/// Seal an open execution `TIMED_OUT`.
///
/// The write carries its own state predicate. Only a `RUNNING` or `PAUSED` row
/// changes, and any other state returns an error. A paused run also loses its
/// pause record, so it cannot appear both terminal and paused (issue #383).
pub(super) async fn update_workflow_execution_timed_out(
    conn: &mut AsyncPgConnection,
    exec_id: crate::types::ExecutionId,
    error: &str,
) -> HarvestResult<()> {
    use crate::schema::harvest_workflow_executions::dsl;

    // Issue #603: `worker::update_workflow_execution_completed` has the
    // rationale. Read the pre-update block state. The search_attrs clear
    // below then runs only for a blocked row, not on every timeout.
    let was_nd_blocked = dsl::harvest_workflow_executions
        .find(exec_id.as_uuid())
        .select(dsl::nd_blocked_at.is_not_null())
        .first::<bool>(conn)
        .await
        .optional()
        .map_err(crate::error::database_error)?
        .unwrap_or(false);

    let updated = diesel::update(
        dsl::harvest_workflow_executions
            .find(exec_id.as_uuid())
            .filter(dsl::state.eq_any(["RUNNING", "PAUSED"])),
    )
    .set((
        dsl::state.eq("TIMED_OUT"),
        dsl::output.eq(None::<serde_json::Value>),
        dsl::error.eq(Some(error.to_string())),
        dsl::completed_at.eq(Some(Timestamp::now()).to_diesel()),
        dsl::paused_at.eq(None::<crate::time::sql::SqlTimestamp>),
        dsl::pause_reason.eq(None::<String>),
        dsl::pause_actor.eq(None::<String>),
        // Belt-and-braces ND-block reset (issue #603). A TIMED_OUT
        // execution closes out permanently, so a stale block marker must
        // not survive on a terminal row. The two terminal writers in
        // worker.rs do the same.
        dsl::nd_blocked_at.eq(None::<crate::time::sql::SqlTimestamp>),
        SetExt(harvest_workflow_executions_ext::nd_block_reason.eq(None::<String>)),
        dsl::nd_block_count.eq(0),
    ))
    .execute(conn)
    .await
    .map_err(crate::error::database_error)?;

    if updated == 0 {
        return Err(HarvestError::NotFound(format!(
            "workflow execution {exec_id} is not RUNNING or PAUSED"
        )));
    }

    // Gated on `was_nd_blocked`. An unconditional clear here would delete
    // user search_attrs of the same name on rows created before these keys
    // became reserved.
    if was_nd_blocked {
        crate::store::update_search_attrs(
            conn,
            exec_id,
            &crate::worker::nd_search_attrs_clear_patch(),
        )
        .await?;
    }

    Ok(())
}

pub(super) async fn wake_parent_for_child_timeout(
    conn: &mut AsyncPgConnection,
    parent_exec_id: crate::types::ExecutionId,
    child_exec_id: crate::types::ExecutionId,
    error: &str,
) -> HarvestResult<()> {
    // Issue #956: a cross-shard parent is not on this connection. An append to
    // it here would fail `NotFound` and roll back the child's own timeout
    // transaction. The child would then stay non-terminal forever. The
    // cross-shard relay delivers this wake instead, from the parent's own
    // shard. `worker::wake_parent_for_child_completion`/`_failure` have the
    // same guard.
    if crate::worker::parent_is_on_another_shard(conn, parent_exec_id, child_exec_id).await? {
        tracing::debug!(
            parent_execution_id = %parent_exec_id,
            child_execution_id = %child_exec_id,
            "cross-shard child timed out; the parent wake is the relay's to deliver"
        );
        return Ok(());
    }
    // Issue #779: order any DUE child-timeout deadline BEFORE the child
    // terminal, as worker::wake_parent_for_child_completion/_failure do. An
    // over-deadline child that hits its OWN execution timeout then resolves
    // the `spawn_child_workflow_timeout` of the parent to the timeout branch
    // (None), not Err. The `TimerFired` append uses the same parent-row FOR
    // UPDATE + MAX discipline as the child terminal below (see
    // worker::materialize_due_child_timeout_deadlines).
    crate::worker::materialize_due_child_timeout_deadlines(conn, parent_exec_id).await?;
    // Use append_single_event so concurrent sibling timeout/completion paths
    // serialise around the parent execution row and cannot collide on the
    // (workflow_exec_id, event_id) unique constraint.
    let event = WorkflowEvent::child_workflow_failed(child_exec_id, error.to_string());
    store::append_single_event(conn, parent_exec_id, event).await?;
    queue::wake_workflow_task(conn, parent_exec_id).await
}

async fn commit_workflow_execution_timeout(
    conn: &mut AsyncPgConnection,
    exec_id: crate::types::ExecutionId,
    parent_uuid: Option<uuid::Uuid>,
    timeout_event: &WorkflowEvent,
    error_msg: &str,
    metrics: Option<&(dyn MetricsRecorder + Send + Sync)>,
) -> HarvestResult<(
    bool,
    Vec<crate::completion_trigger::DeferredTriggerStart>,
    Vec<(ExecutionId, String)>,
    Vec<crate::execution::StartCancelledRun>,
)> {
    // `wake_parent_for_child_timeout` below raises a dispatch hint (issue
    // #1429). The scope ties its publish to this transaction's commit, so
    // a reader never probes a parent row before it is visible.
    //
    // `enforce_workflow_execution_timeouts` calls this once per expired
    // execution in its own sweep loop (issue #1429). A
    // synchronous per-row publish (`buffered_settled`) would pay a Redis
    // round trip once per row. It would stall the sweep when the channel
    // is slow, even though Postgres already committed. Hand hints to the
    // background publisher instead, the same fix already applied to the
    // outbox sweeps in this file.
    crate::dispatch::buffered_settled_in_background(Box::pin(conn.transaction::<(
        bool,
        Vec<crate::completion_trigger::DeferredTriggerStart>,
        Vec<(ExecutionId, String)>,
        Vec<crate::execution::StartCancelledRun>,
    ), HarvestError, _>(
        async |conn| {
            let timeout_event = timeout_event.clone();
            let error_msg = error_msg.to_owned();
            // Re-check state under lock to guard against concurrent completion.
            let current_state: Option<String> = harvest_workflow_executions::table
                .find(exec_id.as_uuid())
                .for_update()
                .select(harvest_workflow_executions::state)
                .first(conn)
                .await
                .optional()
                .map_err(crate::error::database_error)?;

            match current_state.as_deref() {
                Some("RUNNING") => {}
                _ => return Ok((false, Vec::new(), Vec::new(), Vec::new())),
            }

            store::append_single_event(conn, exec_id, timeout_event).await?;
            update_workflow_execution_timed_out(conn, exec_id, &error_msg).await?;

            // Each open task did not finish before the run deadline. The claim
            // skips such a task (issue #1824), so this write is its recorded
            // outcome. The prefix lets an operator find it.
            let task_error = format!("{}: {error_msg}", crate::queue::DEADLINE_EXCEEDED_ERROR);
            let _rows = diesel::update(
                harvest_task_queue::table
                    .filter(harvest_task_queue::workflow_exec_id.eq(exec_id.as_uuid()))
                    .filter(crate::row_guard::row_guard(
                        harvest_task_queue::state
                            .eq("PENDING")
                            .or(harvest_task_queue::state.eq("RUNNING")),
                    )),
            )
            .set((
                harvest_task_queue::state.eq("FAILED"),
                harvest_task_queue::error.eq(Some(&task_error)),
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

            // Issue #1243: neither this cascade nor `timeout_event`
            // (`WorkflowExecutionTimedOut`) carries a payload-bearing field.
            // `enforce_workflow_execution_timeouts` also has no configured
            // registry threaded through its many test call sites. Identity is
            // exact here, not a shortcut.
            let (mut deferred, closed_children) =
                apply_parent_close_cascade(conn, exec_id, &crate::store::DEFAULT_PAYLOAD_CODECS)
                    .await?;
            let mut pending_cancel_metrics = Vec::new();
            // Issue #1243: same identity-registry rationale as this function's
            // `apply_parent_close_cascade` call above.
            let triggers =
                crate::completion_trigger::evaluate_triggers_for_execution_collecting_with_codecs(
                    conn,
                    exec_id,
                    crate::completion_trigger::TerminalState::TimedOut,
                    metrics,
                    &mut pending_cancel_metrics,
                    &crate::store::DEFAULT_PAYLOAD_CODECS,
                )
                .await?;
            deferred.extend(triggers);
            Ok((true, deferred, closed_children, pending_cancel_metrics))
        },
    )))
    .await
}

/// Enforce execution-level timeouts for RUNNING workflow executions whose
/// `deadline_at` has elapsed (issue #243).
///
/// For each expired execution this function:
/// 1. Appends `WorkflowEvent::WorkflowExecutionTimedOut` to the execution history.
/// 2. Transitions the execution row to `TIMED_OUT` state.
/// 3. Cancels/fails the outstanding workflow task in `harvest_task_queue`.
/// 4. Notifies the parent workflow (for awaited children) via `ChildWorkflowFailed`.
/// 5. Applies parent-close policy to any running detached children.
///
/// Returns the number of executions that were timed out.
///
/// # Errors
///
/// Returns the first database or persistence error encountered.
#[allow(clippy::too_many_lines)]
pub async fn enforce_workflow_execution_timeouts(
    conn: &mut AsyncPgConnection,
    metrics: &(dyn MetricsRecorder + Send + Sync),
) -> HarvestResult<usize> {
    let now = Timestamp::now();
    // Select rows where EITHER the per-run deadline (issue #243) OR the chain
    // deadline (issue #617) has fired. The chain cap is carried verbatim across
    // continue-as-new, so a runaway loop cannot escape it by continuing.
    let expired: Vec<WorkflowExecution> = harvest_workflow_executions::table
        .filter(harvest_workflow_executions::state.eq("RUNNING"))
        .filter(
            harvest_workflow_executions::deadline_at
                .is_not_null()
                .and(harvest_workflow_executions::deadline_at.lt(Some(now).to_diesel()))
                .or(harvest_workflow_executions_ext::chain_deadline_at
                    .is_not_null()
                    .and(
                        harvest_workflow_executions_ext::chain_deadline_at
                            .lt(Some(now).to_diesel()),
                    )),
        )
        .select(WorkflowExecution::as_select())
        .load(conn)
        .await
        .map_err(crate::error::database_error)?;

    let count = expired.len();

    for execution in &expired {
        let exec_id = ExecutionId::from_uuid(execution.id);
        // Chain deadline takes precedence when both fired (issue #617). A
        // chain-only expiry has no per-run `deadline_at`.
        let Some((deadline, timeout_kind)) =
            classify_workflow_timeout(execution.deadline_at, execution.chain_deadline_at, now)
        else {
            // The scan filter makes this unreachable. Skip the row, not the pass.
            tracing::warn!(exec_id = %exec_id, "timed-out row has no fired deadline; skipping");
            continue;
        };
        let timed_out_at = Timestamp::now();

        let timeout_event = WorkflowEvent::WorkflowExecutionTimedOut {
            deadline,
            timed_out_at,
        };
        let timeout_type = match timeout_kind {
            TimeoutKind::Chain => TimeoutType::WorkflowChain,
            TimeoutKind::Run => TimeoutType::WorkflowExecution,
        };
        let error_msg = HarvestError::Timeout {
            timeout_type,
            task_name: execution.workflow_name.clone(),
        }
        .to_string();

        let parent_uuid = if execution.parent_close_policy.is_none() {
            execution.parent_id
        } else {
            None
        };
        let workflow_name = execution.workflow_name.clone();

        // true  = timeout transition was committed
        // false = row was already non-RUNNING; cascade must not run
        let result = commit_workflow_execution_timeout(
            conn,
            exec_id,
            parent_uuid,
            &timeout_event,
            &error_msg,
            Some(metrics),
        )
        .await;

        let (timed_out_applied, deferred_starts, closed_children, pending_cancel_metrics) =
            match result {
                Ok((applied, deferred, closed, cancel_metrics)) => {
                    (applied, deferred, closed, cancel_metrics)
                }
                Err(error) => {
                    tracing::error!(
                        exec_id = %exec_id,
                        workflow_name = %workflow_name,
                        error = %error,
                        "failed to enforce workflow execution timeout"
                    );
                    return Err(error);
                }
            };

        if !timed_out_applied {
            // Row was already non-RUNNING; nothing to do.
            continue;
        }

        // issue #1197, item 1: emitted only now that
        // `commit_workflow_execution_timeout`'s transaction has actually
        // committed (`timed_out_applied` is true).
        crate::execution::emit_start_cancel_metrics(metrics, &pending_cancel_metrics);

        for start in deferred_starts {
            start.spawn();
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
                "Failed to check and report unfinished handlers on cascaded children in timeout"
            );
        }

        if let Err(e) = crate::execution::check_and_report_unfinished_handlers(
            conn,
            exec_id,
            &workflow_name,
            Some(metrics),
        )
        .await
        {
            tracing::error!(exec_id = %exec_id, err = %e, "Failed to check and report unfinished handlers");
        }

        tracing::warn!(
            exec_id = %exec_id,
            workflow_name = %workflow_name,
            deadline = %deadline,
            "workflow execution timed out"
        );

        // Synthetic liveness canary (issue #796, AC6). A probe that misses
        // terminal completion within its per-probe timeout (its execution
        // deadline) is a `harvest.canary.failure`, not a business
        // timeout/terminal. Excluded from `harvest.workflow.timeout` and
        // `harvest.workflow.terminal` (AC8). Distinct from the #512 replay
        // canary. Labels: `queue` + `shard` only.
        if crate::canary::is_canary_workflow(&workflow_name) {
            let canary_shard = u16::try_from(execution.shard_id).unwrap_or(0);
            metrics.record_canary_failure(&execution.queue_name, canary_shard);
        } else {
            // The chain-vs-run distinction lives in the two timeout counters
            // (issue #617, AC6), not in the terminal outcome — both emit
            // `WorkflowStatus::TimedOut`.
            match timeout_kind {
                TimeoutKind::Chain => {
                    metrics.record_workflow_chain_timeout(&workflow_name, &execution.queue_name);
                }
                TimeoutKind::Run => {
                    metrics.record_workflow_timeout(&workflow_name, &execution.queue_name);
                }
            }
            crate::telemetry::emit_workflow_terminal(
                metrics,
                &workflow_name,
                &execution.queue_name,
                crate::telemetry::WorkflowStatus::TimedOut,
            );
        }

        // Best-effort: count execution timeouts toward the auto-pause threshold.
        // `workflow_id` encodes the schedule UUID so the update is scoped to the
        // triggering schedule and does not cross-contaminate sibling schedules.
        crate::scheduler::maybe_increment_schedule_failure_counter(
            conn,
            &execution.workflow_id,
            &workflow_name,
            execution.schedule_id,
            execution.origin.as_deref(),
            metrics,
        )
        .await;
    }

    Ok(count)
}
