//! Cancellation of a workflow execution.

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

use super::cascade::apply_parent_close_cascade;
use super::lookup::load_execution;
use super::params::CancelledWorkflowExecution;
use super::params::DeferredCancelState;
use super::resume::shift_sla_for_pause;
use super::unfinished_handlers::check_and_report_unfinished_handlers_batch;
use crate::cancellation_scope::open_non_cancellable_blocks_after;
use crate::completion_trigger::DeferredTriggerStart;
use crate::context::WorkflowCommand;
use crate::error::HarvestError;
use crate::error::HarvestResult;
use crate::error::database_error;
use crate::event::WorkflowEvent;
use crate::models::WorkflowExecution;
use crate::queue;
use crate::schema::harvest_workflow_executions;
use crate::store;
use crate::types::ExecutionId;

/// Inline cancellation for the `TerminateIfRunning` race condition where a
/// RUNNING row appears inside the start transaction despite the pre-check.
/// Appends a `WorkflowCancelled` event, transitions to CANCELLED, and fails
/// open tasks — all within the caller's transaction.
pub(super) async fn inline_cancel(
    conn: &mut AsyncPgConnection,
    exec_id: ExecutionId,
    deferred_checks: &mut Vec<crate::execution::DeferredCheck>,
    // Issue #1243: `WorkflowCancelled.reason` is a plain string, never a
    // payload-bearing field. Every write still takes the configured registry
    // uniformly. No call site needs a payload/no-payload judgement call.
    codecs: &crate::payload_codec::PayloadCodecs,
) -> HarvestResult<Vec<DeferredTriggerStart>> {
    let reason = "terminated to start new execution";
    // Undecoded: this reads `next_event_id` only (see the loader's docs).
    let history = store::load_history_undecoded(conn, exec_id).await?;
    store::append_events_with_codecs(
        conn,
        exec_id,
        &[WorkflowEvent::WorkflowCancelled {
            reason: reason.to_string(),
        }],
        history.next_event_id,
        codecs,
    )
    .await?;
    let updated = diesel::update(harvest_workflow_executions::table.find(exec_id.as_uuid()))
        .filter(harvest_workflow_executions::state.eq_any(["RUNNING", "PAUSED"]))
        .set((
            harvest_workflow_executions::state.eq("CANCELLED"),
            harvest_workflow_executions::error.eq(Some(reason)),
            harvest_workflow_executions::completed_at.eq(Some(Timestamp::now()).to_diesel()),
            // Clear active-pause metadata when a paused prior run is sealed (#383).
            harvest_workflow_executions::paused_at.eq(None::<crate::time::sql::SqlTimestamp>),
            harvest_workflow_executions::pause_reason.eq(None::<String>),
            harvest_workflow_executions::pause_actor.eq(None::<String>),
        ))
        .execute(conn)
        .await
        .map_err(database_error)?;
    // The event above is already appended. A run that is not open must not
    // keep a cancel event that its state does not match, so roll back.
    if updated == 0 {
        return Err(HarvestError::Config(format!(
            "workflow execution {exec_id} is no longer running"
        )));
    }
    queue::fail_open_tasks_for_execution(conn, exec_id, &format!("workflow cancelled: {reason}"))
        .await?;
    let (mut deferred, closed_children) =
        Box::pin(apply_parent_close_cascade(conn, exec_id, codecs)).await?;
    // Issue #1197, item 1: this path never threads a metrics recorder. So the
    // plain wrapper's own throwaway collector is already correct here. No
    // collecting variant is needed, since there is nothing to collect.
    let triggers = crate::completion_trigger::evaluate_triggers_for_execution_with_codecs(
        conn,
        exec_id,
        crate::completion_trigger::TerminalState::Cancelled,
        None,
        codecs,
    )
    .await?;
    deferred.extend(triggers);

    let workflow_name = if let Ok(exec) = load_execution(conn, exec_id).await {
        exec.workflow_name
    } else {
        String::new()
    };
    if !workflow_name.is_empty() {
        deferred_checks.push(super::DeferredCheck::new(exec_id, workflow_name));
    }
    deferred_checks.extend(closed_children);

    Ok(deferred)
}

/// Notify an **awaited** parent that one of its children reached a terminal
/// state out-of-band (operator cancel/terminate), waking the parked parent.
///
/// When a parent blocks on `spawn_child_workflow().await`, the child's terminal
/// transition is normally propagated to the parent by the worker
/// (`wake_parent_for_child_failure`). Operator cancel/terminate seal the child
/// directly, bypassing the worker, so without this the parent parks forever.
///
/// Only **awaited** children are handled here (`parent_id` set,
/// `parent_close_policy` NULL). **Detached** children (policy set) are the
/// responsibility of the `apply_parent_close_cascade` parent→child path, so
/// this skips them. There is no `ChildWorkflowCancelled` event variant. So a
/// cancel and a terminate both surface to the parent as `ChildWorkflowFailed`
/// (the child-await resolves `Err`). That matches the worker failure path and
/// adds no new event variant.
///
/// # Shard scope (issue #956)
///
/// This appends on the **child's** connection, so it only reaches a parent that
/// lives on the child's own shard. That was universally true before cross-shard
/// child placement; it is now the common case rather than an invariant. A
/// cross-shard child's parent row is simply absent from this connection. So the
/// `parent_state` lookup below returns `None` and this function correctly does
/// nothing. The cross-shard relay (`cross_shard_child::deliver_terminal`) owes
/// the wake. It pulls the child's terminal state and appends on the *parent's*
/// shard. That handoff is by construction, not by luck. The relay polls a
/// durable row on the parent's shard and does not depend on this path having
/// run.
pub(super) async fn notify_awaited_parent_of_child_terminal(
    conn: &mut AsyncPgConnection,
    child_exec_id: ExecutionId,
    execution: &WorkflowExecution,
    error: String,
    // Issue #1243: `error` here is always the engine's own untyped reason
    // string, never a payload field. Every `append_single_event` call site
    // still takes the configured registry uniformly.
    codecs: &crate::payload_codec::PayloadCodecs,
) -> HarvestResult<()> {
    if let Some(parent_uuid) = execution.parent_id
        && execution.parent_close_policy.is_none()
    {
        let parent_exec_id = ExecutionId::from_uuid(parent_uuid);
        // Lock the parent row and skip the wake if it is already terminal (or
        // gone). An awaited child can outlive its parent, e.g. when the parent
        // hit its execution timeout while the child kept running. Appending a
        // command-consumable `ChildWorkflowFailed` after the parent's own
        // terminal event would add replay-visible history past closure. The
        // `FOR UPDATE` lock serializes against a concurrent parent termination,
        // which holds the same row lock. So this either observes the parent
        // terminal here and skips, or appends before it seals and the parent
        // consumes the event.
        let parent_state: Option<String> = harvest_workflow_executions::table
            .find(parent_exec_id.as_uuid())
            .select(harvest_workflow_executions::state)
            .for_update()
            .first(conn)
            .await
            .optional()
            .map_err(database_error)?;
        if matches!(parent_state, Some(state) if !crate::erase::is_terminal_state(&state)) {
            // Issue #779: order any DUE child-timeout deadline BEFORE the
            // child terminal (mirrors worker::wake_parent_for_child_completion/
            // _failure). So an over-deadline child that is operator-CANCELLED or
            // -TERMINATED resolves the parent's `spawn_child_workflow_timeout` to
            // the timeout branch (None), not Err. The parent row is already
            // locked FOR UPDATE above. `materialize_due_child_timeout_deadlines`
            // re-locks it (a same-transaction no-op) *before* it takes the due
            // timers FOR UPDATE. That is the unified execution-row → timer lock
            // order (see its convention comment, issue #779). So this operator
            // path and the worker-wake/child-timeout paths cannot ABBA against
            // each other on the same overdue parent. It then appends
            // `TimerFired` under the same parent-row MAX(event_id) discipline as
            // the child terminal below, so the deadline is ordered first.
            crate::worker::materialize_due_child_timeout_deadlines(conn, parent_exec_id).await?;
            store::append_single_event_with_codecs(
                conn,
                parent_exec_id,
                WorkflowEvent::child_workflow_failed(child_exec_id, error),
                codecs,
            )
            .await?;
            queue::wake_workflow_task(conn, parent_exec_id).await?;
        }
    }
    Ok(())
}

/// Cancel a running workflow execution, returning the deferred completion-trigger
/// starts to the caller **without spawning them** (and without recording the
/// terminal metric).
///
/// This is the building block for callers that run the cancellation inside a
/// larger outer transaction (the external-cancel inline persist and outbox
/// paths). The `DeferredTriggerStart`s must only be spawned *after* that outer
/// transaction commits. Otherwise trigger workflows could start for a
/// cancellation that later rolls back (issue #492). The plain
/// [`cancel_workflow_execution`] wrapper spawns them and records the metric
/// itself for the common standalone case.
///
/// # Errors
///
/// Same as [`cancel_workflow_execution`].
///
/// An open non-cancellable block defers the cancel (issue #1984). See
/// [`CancelledWorkflowExecution::deferred`].
pub async fn cancel_workflow_execution_collect(
    conn: &mut AsyncPgConnection,
    exec_id: ExecutionId,
    reason: &str,
    // issue #1197, item 2: threaded into this cancellation's own
    // completion-trigger evaluation below. A nested self-referential admission
    // recursing off of THIS cancel then sees the real caller-supplied recorder.
    // It does not fall back to the process-global one. `None` at every call
    // site that never had a recorder in scope.
    metrics: Option<&(dyn crate::telemetry::MetricsRecorder + Send + Sync)>,
) -> HarvestResult<CancelCollected> {
    cancel_workflow_execution_collect_mode(conn, exec_id, reason, metrics, true).await
}

/// The result of [`cancel_workflow_execution_collect`]: the cancel, the
/// deferred starts, the handler checks and the terminal metric labels.
pub type CancelCollected = (
    CancelledWorkflowExecution,
    Vec<DeferredTriggerStart>,
    Vec<crate::execution::DeferredCheck>,
    Option<(String, String)>,
);

/// [`cancel_workflow_execution_collect`] that an open non-cancellable block
/// does not defer (issue #1984).
///
/// For a caller that must end the run now: a start policy that replaces the
/// running execution.
///
/// # Errors
///
/// Same as [`cancel_workflow_execution`].
pub async fn cancel_workflow_execution_collect_now(
    conn: &mut AsyncPgConnection,
    exec_id: ExecutionId,
    reason: &str,
    metrics: Option<&(dyn crate::telemetry::MetricsRecorder + Send + Sync)>,
) -> HarvestResult<CancelCollected> {
    cancel_workflow_execution_collect_mode(conn, exec_id, reason, metrics, false).await
}

/// Complete a deferred cancel when no non-cancellable block is open
/// (issue #1984).
///
/// The worker calls this inside a decision transaction that closed a block.
/// Returns `None` when no cancel is pending or a block is still open.
///
/// `commands` are the commands of that decision. A child start over its quota
/// rolls them back (issue #3098). The stored history then misses the close of
/// a block whose work is done. So they count on top of the stored markers.
///
/// # Errors
///
/// Same as [`cancel_workflow_execution`].
pub async fn complete_deferred_cancel(
    conn: &mut AsyncPgConnection,
    exec_id: ExecutionId,
    commands: &[WorkflowCommand],
    metrics: Option<&(dyn crate::telemetry::MetricsRecorder + Send + Sync)>,
) -> HarvestResult<Option<CancelCollected>> {
    let history = store::load_history_undecoded(conn, exec_id).await?;
    let Some(reason) = DeferredCancelState::of(&history.events).requested else {
        return Ok(None);
    };
    if open_non_cancellable_blocks_after(&history.events, commands) > 0 {
        return Ok(None);
    }
    // The check above holds for this decision. The stored history alone can
    // still show an open block, so this cancel must not defer again.
    cancel_workflow_execution_collect_now(conn, exec_id, &reason, metrics)
        .await
        .map(Some)
}

/// Complete a deferred cancel in place of a decision that a child quota
/// refused (issue #3098).
///
/// The worker calls this after it rolled the decision back and requeued its
/// task. Without it, the run retries the refused start until the quota frees.
/// `commands` are the commands of the refused decision. The call changes
/// nothing when no cancel is pending or a non-cancellable block is open.
///
/// # Errors
///
/// Same as [`cancel_workflow_execution`].
pub async fn complete_refused_cancel(
    conn: &mut AsyncPgConnection,
    exec_id: ExecutionId,
    commands: &[WorkflowCommand],
    metrics: &(dyn crate::telemetry::MetricsRecorder + Send + Sync),
) -> HarvestResult<()> {
    if let Some(collected) =
        complete_deferred_cancel(conn, exec_id, commands, Some(metrics)).await?
    {
        finish_cancel(conn, collected, metrics).await;
    }
    Ok(())
}

/// Defer a cancel while the run has an open non-cancellable block
/// (issue #1984).
///
/// The first request is recorded as `WorkflowCancelRequested`, and a later
/// request adds nothing. State and tasks stay as they are. A paused run
/// cannot close its block, so its cancel is not deferred. Returns the reason
/// that the deferred cancel will apply, or `None` when the cancel goes ahead.
pub(super) async fn defer_cancel_for_open_block(
    conn: &mut AsyncPgConnection,
    exec_id: ExecutionId,
    state: &str,
    history: &store::EventHistory,
    reason: &str,
) -> HarvestResult<Option<String>> {
    if state != "RUNNING" {
        return Ok(None);
    }
    let pending = DeferredCancelState::of(&history.events);
    if pending.open_blocks == 0 {
        return Ok(None);
    }
    if let Some(first) = pending.requested {
        return Ok(Some(first));
    }
    store::append_events_with_codecs(
        conn,
        exec_id,
        &[WorkflowEvent::WorkflowCancelRequested {
            reason: reason.to_string(),
        }],
        history.next_event_id,
        &crate::store::DEFAULT_PAYLOAD_CODECS,
    )
    .await?;
    Ok(Some(reason.to_string()))
}

#[allow(clippy::too_many_lines)]
async fn cancel_workflow_execution_collect_mode(
    conn: &mut AsyncPgConnection,
    exec_id: ExecutionId,
    reason: &str,
    metrics: Option<&(dyn crate::telemetry::MetricsRecorder + Send + Sync)>,
    defer_for_open_blocks: bool,
) -> HarvestResult<CancelCollected> {
    let reason = reason.trim();
    let reason = if reason.is_empty() {
        "workflow cancellation requested".to_string()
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

            // Cancellation beats pause (issue #383): a PAUSED execution
            // is cancellable just like a RUNNING one; the transition to
            // CANCELLED clears the pending pause record below.
            let prior_state = execution.state.clone();
            match execution.state.as_str() {
                "RUNNING" | "PAUSED" => {}
                "CANCELLED" => {
                    return Ok((
                        CancelledWorkflowExecution::idempotent(exec_id, execution),
                        Vec::new(),
                        Vec::new(),
                    ));
                }
                // A rebalanced seal is NOT a terminal prior (issue #964). The
                // run is alive on another shard. So answering `Config("already
                // terminal")` here would be a lie with teeth. The cancel
                // outbox maps that error to `ExternalCancelDelivered`. It
                // records a delivered cancellation in the sender's history for
                // a workflow that goes on running, never retrying.
                //
                // Every caller is supposed to have resolved the residence
                // before reaching this shard, so landing here means the
                // resolution failed or was skipped. A retryable
                // `ShardUnavailable` leaves the delivery pending, which is the
                // only safe answer for a cancel that has not happened.
                state @ ("MIGRATED" | "MIGRATING") => {
                    return Err(HarvestError::ShardUnavailable {
                        shard_id: execution.migrated_to_shard.unwrap_or(execution.shard_id),
                        reason: format!(
                            "workflow execution {exec_id} was rebalanced onto another \
                             shard (state {state}); this row is a forwarding seal, not \
                             the live run, so the cancellation is left pending rather \
                             than reported as delivered"
                        ),
                    });
                }
                state => {
                    return Err(HarvestError::Config(format!(
                        "workflow execution {exec_id} is already terminal ({state})"
                    )));
                }
            }

            // Undecoded: this reads `next_event_id` and the marker names only
            // (see the loader's docs). Payload codecs never encode those.
            let history = store::load_history_undecoded(conn, exec_id).await?;

            // Issue #1984: an open non-cancellable block defers the cancel.
            if defer_for_open_blocks
                && let Some(applied) =
                    defer_cancel_for_open_block(conn, exec_id, &execution.state, &history, &reason)
                        .await?
            {
                return Ok((
                    CancelledWorkflowExecution::deferred(exec_id, execution, applied),
                    Vec::new(),
                    Vec::new(),
                ));
            }

            let deleted_pending = diesel::delete(
                crate::schema::harvest_task_queue::table
                    .filter(
                        crate::schema::harvest_task_queue::workflow_exec_id
                            .eq(Some(exec_id.as_uuid())),
                    )
                    .filter(crate::row_guard::row_guard(
                        diesel::BoolExpressionMethods::and(
                            crate::schema::harvest_task_queue::task_type.eq("workflow"),
                            crate::schema::harvest_task_queue::state.eq("PENDING"),
                        ),
                    ))
                    .filter(
                        crate::schema::harvest_task_queue::scheduled_at
                            .gt(Timestamp::now().to_diesel()),
                    ),
            )
            .execute(conn)
            .await
            .map_err(database_error)?;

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
            // Mirror resume_workflow_execution: if this execution was PAUSED,
            // push sla_deadline_at forward by the pause span. So the SLA scanner
            // does not record a false breach for time spent paused before cancel
            // (issue #383 × #487). Only extend a deadline that was still ahead
            // when the pause began. A deadline already elapsed while RUNNING
            // stays in the past, so the scanner still observes its breach.
            let new_sla_deadline_at = if prior_state == "PAUSED" {
                execution
                    .sla_deadline_at
                    .map(|d| shift_sla_for_pause(d, execution.paused_at, completed_at))
            } else {
                execution.sla_deadline_at
            };
            let updated =
                diesel::update(harvest_workflow_executions::table.find(exec_id.as_uuid()))
                    .filter(harvest_workflow_executions::state.eq_any(["RUNNING", "PAUSED"]))
                    .set((
                        harvest_workflow_executions::state.eq("CANCELLED"),
                        harvest_workflow_executions::output.eq(None::<serde_json::Value>),
                        harvest_workflow_executions::error.eq(Some(reason.clone())),
                        harvest_workflow_executions::completed_at
                            .eq(Some(completed_at).to_diesel()),
                        SetExt(
                            harvest_workflow_executions_ext::sla_deadline_at
                                .eq(new_sla_deadline_at.to_diesel()),
                        ),
                        // Cancellation wins: clear the pending pause record.
                        harvest_workflow_executions::paused_at
                            .eq(None::<crate::time::sql::SqlTimestamp>),
                        harvest_workflow_executions::pause_reason.eq(None::<String>),
                        harvest_workflow_executions::pause_actor.eq(None::<String>),
                    ))
                    .execute(conn)
                    .await
                    .map_err(database_error)?;

            if updated == 0 {
                return Err(HarvestError::Config(format!(
                    "workflow execution {exec_id} is no longer running"
                )));
            }

            let failed_task_count = queue::fail_open_tasks_for_execution(
                conn,
                exec_id,
                &format!("workflow cancelled: {reason}"),
            )
            .await?;

            let total_failed_or_deleted = deleted_pending + failed_task_count;
            // Wake a parent blocked on this child's await (#787): cancelling
            // an awaited child out-of-band must surface to the parent.
            // Issue #1243: neither write below carries a payload-bearing
            // field (a plain reason string and a cascade bookkeeping event).
            // `cancel_workflow_execution_collect` is a public entry point
            // with no configured registry threaded through its many external
            // callers. The identity registry is exact here, not a shortcut.
            notify_awaited_parent_of_child_terminal(
                conn,
                exec_id,
                &execution,
                format!("child workflow cancelled: {reason}"),
                &crate::store::DEFAULT_PAYLOAD_CODECS,
            )
            .await?;
            let (mut deferred, closed_children) =
                apply_parent_close_cascade(conn, exec_id, &crate::store::DEFAULT_PAYLOAD_CODECS)
                    .await?;
            // issue #1197, item 1: the plain wrapper's throwaway collector still
            // discards this evaluation's own supersede/cancel metrics. In the
            // common case this transaction is a nested SAVEPOINT from the
            // caller's perspective, so nothing here could safely emit
            // post-commit anyway. But `metrics`, when the caller has one, is
            // passed through rather than hardcoded to `None` (issue #1197, item
            // 2). A nested self-referential admission that this cancellation's
            // own trigger evaluation recurses into then sees the real recorder.
            // It does not fall back to the process-global one.
            // Issue #1243: a completion trigger fired here can start a new
            // workflow. Its `WorkflowStarted.input` is payload-bearing, but
            // `cancel_workflow_execution_collect` has no configured registry
            // threaded through its many external callers. See the "known
            // residual gap" note in `docs/operations/codec-key-rotation.md`.
            let triggers = crate::completion_trigger::evaluate_triggers_for_execution_with_codecs(
                conn,
                exec_id,
                crate::completion_trigger::TerminalState::Cancelled,
                metrics,
                &crate::store::DEFAULT_PAYLOAD_CODECS,
            )
            .await?;
            deferred.extend(triggers);

            Ok((
                CancelledWorkflowExecution::newly_cancelled(
                    exec_id,
                    "CANCELLED",
                    reason,
                    total_failed_or_deleted,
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
    let cancel_metrics = if cancel_result.newly_cancelled {
        deferred_checks.push(super::DeferredCheck::new(
            exec_id,
            cancel_result.workflow_name.clone(),
        ));
        Some((
            cancel_result.workflow_name.clone(),
            cancel_result.queue_name.clone(),
        ))
    } else {
        None
    };
    deferred_checks.extend(closed_children);

    Ok((
        cancel_result,
        deferred_starts,
        deferred_checks,
        cancel_metrics,
    ))
}

/// Cancel a running workflow execution.
///
/// Cancellation is a durable terminal transition. It appends a
/// `WorkflowCancelled` event, marks the execution `CANCELLED`, and fails every
/// pending or running task of the execution. Repeating the same operation
/// against an already-cancelled execution is idempotent and does not append
/// another event.
///
/// Completion-trigger / parent-close-cascade follow-up starts are spawned after
/// the cancellation transaction commits, and the terminal metric is recorded.
///
/// # Errors
///
/// Returns [`HarvestError::NotFound`] when the execution does not exist,
/// [`HarvestError::Config`] when the execution is already terminal for another
/// reason, and [`HarvestError::Database`] for persistence failures.
pub async fn cancel_workflow_execution(
    conn: &mut AsyncPgConnection,
    exec_id: ExecutionId,
    reason: &str,
    metrics: &(dyn crate::telemetry::MetricsRecorder + Send + Sync),
) -> HarvestResult<CancelledWorkflowExecution> {
    let collected = cancel_workflow_execution_collect(conn, exec_id, reason, Some(metrics)).await?;
    Ok(finish_cancel(conn, collected, metrics).await)
}

/// Run the follow-up work of a committed cancel: the handler checks, the
/// terminal metric and the deferred starts.
async fn finish_cancel(
    conn: &mut AsyncPgConnection,
    (cancel_result, deferred_starts, deferred_checks, deferred_terminal): CancelCollected,
    metrics: &(dyn crate::telemetry::MetricsRecorder + Send + Sync),
) -> CancelledWorkflowExecution {
    let _ = check_and_report_unfinished_handlers_batch(conn, &deferred_checks, Some(metrics)).await;
    if let Some((workflow_name, queue_name)) = deferred_terminal {
        crate::telemetry::emit_workflow_terminal(
            metrics,
            &workflow_name,
            &queue_name,
            crate::telemetry::WorkflowStatus::Cancelled,
        );
    }

    for start in deferred_starts {
        start.spawn();
    }

    cancel_result
}
