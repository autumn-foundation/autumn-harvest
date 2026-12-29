//! The parent-close cascade to detached children.

use diesel::ExpressionMethods;
use diesel::NullableExpressionMethods;
use diesel::OptionalExtension;
use diesel::QueryDsl;
use diesel_async::AsyncPgConnection;
use diesel_async::RunQueryDsl;
use jiff::Timestamp;
use jiff_diesel::ToDiesel;
use uuid::Uuid;

use super::cancel::defer_cancel_for_open_block;
use crate::completion_trigger::DeferredTriggerStart;
use crate::error::HarvestError;
use crate::error::HarvestResult;
use crate::error::database_error;
use crate::event::WorkflowEvent;
use crate::queue;
use crate::schema::harvest_workflow_executions;
use crate::store;
use crate::types::ExecutionId;
use crate::types::ParentClosePolicy;

/// Count running detached children that would append a parent cascade event.
pub async fn parent_close_cascade_event_count(
    conn: &mut AsyncPgConnection,
    parent_exec_id: ExecutionId,
) -> HarvestResult<u64> {
    let policies: Vec<String> = harvest_workflow_executions::table
        .filter(harvest_workflow_executions::parent_id.eq(Some(parent_exec_id.as_uuid())))
        .filter(harvest_workflow_executions::parent_close_policy.is_not_null())
        // Must mirror apply_parent_close_cascade's RUNNING|PAUSED selection so the
        // history-cap preflight count matches the events actually appended (#383).
        .filter(harvest_workflow_executions::state.eq_any(["RUNNING", "PAUSED"]))
        .select(harvest_workflow_executions::parent_close_policy.assume_not_null())
        .load::<String>(conn)
        .await
        .map_err(database_error)?;

    policies.into_iter().try_fold(0_u64, |count, policy| {
        let policy = policy
            .parse::<ParentClosePolicy>()
            .map_err(HarvestError::Config)?;
        Ok(count + u64::from(policy != ParentClosePolicy::Abandon))
    })
}

/// Apply parent-close cascade to all active detached children of `parent_exec_id`.
///
/// Queries children with `parent_close_policy IS NOT NULL AND state IN
/// ('RUNNING','PAUSED')` — a paused child is still active (issue #383).
/// - Abandon: no-op
/// - `RequestCancel`: appends `WorkflowCancelled`, transitions to CANCELLED, fails tasks
/// - `Terminate`: appends `WorkflowFailed`, transitions to FAILED, fails tasks
///
/// Appends a `ChildWorkflowCascadeApplied` event to the parent history for each
/// non-Abandon action. Idempotent: acts only on RUNNING/PAUSED children.
pub async fn apply_parent_close_cascade(
    conn: &mut AsyncPgConnection,
    parent_exec_id: ExecutionId,
    // Issue #1243: none of this cascade's own events carry a payload-bearing
    // field. Every `append_single_event` call site still takes the configured
    // registry uniformly, so no site needs a payload/no-payload judgement.
    codecs: &crate::payload_codec::PayloadCodecs,
) -> HarvestResult<(Vec<DeferredTriggerStart>, Vec<super::DeferredCheck>)> {
    use crate::store;

    let running_children = load_open_children(conn, parent_exec_id).await?;

    let mut deferred = Vec::new();
    let mut closed_children = Vec::new();

    for (child_uuid, child_workflow_name, child_queue, policy_str) in running_children {
        let child_exec_id = ExecutionId::from_uuid(child_uuid);
        let policy = policy_str.parse::<ParentClosePolicy>().map_err(|_| {
            HarvestError::InvalidParentClosePolicy {
                child_exec_id,
                raw: policy_str,
            }
        })?;

        let (action, mut child_deferred, mut child_closed) = match policy {
            ParentClosePolicy::Abandon => (None, Vec::new(), Vec::new()),
            ParentClosePolicy::RequestCancel => {
                let (success, d, c) = cascade_cancel_detached_child(
                    conn,
                    child_exec_id,
                    (&child_workflow_name, &child_queue),
                    "parent closed",
                    codecs,
                )
                .await?;
                (success.then_some("request_cancel"), d, c)
            }
            ParentClosePolicy::Terminate => {
                let (success, d, c) = cascade_terminate_detached_child(
                    conn,
                    child_exec_id,
                    (&child_workflow_name, &child_queue),
                    "ParentClosed",
                    codecs,
                )
                .await?;
                (success.then_some("terminate"), d, c)
            }
        };

        let Some(action_str) = action else {
            continue;
        };

        deferred.append(&mut child_deferred);
        closed_children.append(&mut child_closed);

        store::append_single_event_with_codecs(
            conn,
            parent_exec_id,
            crate::event::WorkflowEvent::ChildWorkflowCascadeApplied {
                child_id: child_exec_id,
                policy,
                action: action_str.to_string(),
            },
            codecs,
        )
        .await?;
    }

    Ok((deferred, closed_children))
}

/// An open child: its id, workflow name, queue and parent-close policy.
pub type OpenChild = (Uuid, String, String, String);

/// The open children of `parent_exec_id` that have a parent-close policy. It
/// takes no lock.
///
/// # Errors
///
/// Returns a database error when the query fails.
pub async fn load_open_children(
    shared: &AsyncPgConnection,
    parent_exec_id: ExecutionId,
) -> HarvestResult<Vec<OpenChild>> {
    // PAUSED is a non-terminal active state (issue #383). A paused child is
    // still an active child, so the parent-close cascade must reach it too.
    // Otherwise it could resume after the parent closed, despite a
    // RequestCancel/Terminate policy.
    let mut shared = shared;
    harvest_workflow_executions::table
        .filter(harvest_workflow_executions::parent_id.eq(Some(parent_exec_id.as_uuid())))
        .filter(harvest_workflow_executions::parent_close_policy.is_not_null())
        .filter(harvest_workflow_executions::state.eq_any(["RUNNING", "PAUSED"]))
        .select((
            harvest_workflow_executions::id,
            harvest_workflow_executions::workflow_name,
            harvest_workflow_executions::queue_name,
            harvest_workflow_executions::parent_close_policy.assume_not_null(),
        ))
        .load::<OpenChild>(&mut shared)
        .await
        .map_err(database_error)
}

async fn cascade_cancel_detached_child(
    conn: &mut AsyncPgConnection,
    exec_id: ExecutionId,
    (workflow_name, queue_name): (&str, &str),
    reason: &str,
    codecs: &crate::payload_codec::PayloadCodecs,
) -> HarvestResult<(bool, Vec<DeferredTriggerStart>, Vec<super::DeferredCheck>)> {
    let mut deferred_starts = Vec::new();
    let mut closed_executions = Vec::new();

    // Issue #1984: an open non-cancellable block defers this cancel, as it
    // does for a cross-shard child.
    let state: Option<String> = harvest_workflow_executions::table
        .find(exec_id.as_uuid())
        .select(harvest_workflow_executions::state)
        .for_update()
        .first(conn)
        .await
        .optional()
        .map_err(database_error)?;
    if let Some(state) = state {
        let history = store::load_history_undecoded(conn, exec_id).await?;
        if defer_cancel_for_open_block(conn, exec_id, &state, &history, reason)
            .await?
            .is_some()
        {
            return Ok((true, deferred_starts, closed_executions));
        }
    }

    let updated = diesel::update(harvest_workflow_executions::table.find(exec_id.as_uuid()))
        .filter(harvest_workflow_executions::state.eq_any(["RUNNING", "PAUSED"]))
        .set((
            harvest_workflow_executions::state.eq("CANCELLED"),
            harvest_workflow_executions::error.eq(Some(reason.to_string())),
            harvest_workflow_executions::completed_at.eq(Some(Timestamp::now()).to_diesel()),
            // Clear active-pause metadata when a paused child is made terminal so
            // it does not appear "terminal and still paused" in APIs/UI (#383).
            harvest_workflow_executions::paused_at.eq(None::<crate::time::sql::SqlTimestamp>),
            harvest_workflow_executions::pause_reason.eq(None::<String>),
            harvest_workflow_executions::pause_actor.eq(None::<String>),
        ))
        .execute(conn)
        .await
        .map_err(database_error)?;
    if updated == 0 {
        return Ok((false, deferred_starts, closed_executions));
    }
    closed_executions.push(super::DeferredCheck::cascade_closed(
        exec_id,
        workflow_name,
        queue_name,
        crate::telemetry::WorkflowStatus::Cancelled,
    ));

    store::append_single_event_with_codecs(
        conn,
        exec_id,
        WorkflowEvent::WorkflowCancelled {
            reason: reason.to_string(),
        },
        codecs,
    )
    .await?;
    queue::fail_open_tasks_for_execution(
        conn,
        exec_id,
        &format!("workflow cancelled by parent close: {reason}"),
    )
    .await?;
    let (mut child_deferred, mut child_closed) =
        Box::pin(apply_parent_close_cascade(conn, exec_id, codecs)).await?;
    deferred_starts.append(&mut child_deferred);
    closed_executions.append(&mut child_closed);

    // issue #1197, item 1: this cascade never threads a metrics recorder, so
    // the plain wrapper's own throwaway collector is already correct here.
    let triggers = crate::completion_trigger::evaluate_triggers_for_execution_with_codecs(
        conn,
        exec_id,
        crate::completion_trigger::TerminalState::Cancelled,
        None,
        codecs,
    )
    .await?;
    deferred_starts.extend(triggers);
    Ok((true, deferred_starts, closed_executions))
}

async fn cascade_terminate_detached_child(
    conn: &mut AsyncPgConnection,
    exec_id: ExecutionId,
    (workflow_name, queue_name): (&str, &str),
    reason: &str,
    codecs: &crate::payload_codec::PayloadCodecs,
) -> HarvestResult<(bool, Vec<DeferredTriggerStart>, Vec<super::DeferredCheck>)> {
    let mut deferred_starts = Vec::new();
    let mut closed_executions = Vec::new();

    let updated = diesel::update(harvest_workflow_executions::table.find(exec_id.as_uuid()))
        .filter(harvest_workflow_executions::state.eq_any(["RUNNING", "PAUSED"]))
        .set((
            harvest_workflow_executions::state.eq("FAILED"),
            harvest_workflow_executions::error.eq(Some(reason.to_string())),
            harvest_workflow_executions::completed_at.eq(Some(Timestamp::now()).to_diesel()),
            // Clear active-pause metadata when a paused child is made terminal so
            // it does not appear "terminal and still paused" in APIs/UI (#383).
            harvest_workflow_executions::paused_at.eq(None::<crate::time::sql::SqlTimestamp>),
            harvest_workflow_executions::pause_reason.eq(None::<String>),
            harvest_workflow_executions::pause_actor.eq(None::<String>),
        ))
        .execute(conn)
        .await
        .map_err(database_error)?;
    if updated == 0 {
        return Ok((false, deferred_starts, closed_executions));
    }
    closed_executions.push(super::DeferredCheck::cascade_closed(
        exec_id,
        workflow_name,
        queue_name,
        crate::telemetry::WorkflowStatus::Terminated,
    ));

    store::append_single_event_with_codecs(
        conn,
        exec_id,
        WorkflowEvent::workflow_failed(reason.to_string()),
        codecs,
    )
    .await?;
    queue::fail_open_tasks_for_execution(
        conn,
        exec_id,
        &format!("workflow terminated by parent close: {reason}"),
    )
    .await?;
    let (mut child_deferred, mut child_closed) =
        Box::pin(apply_parent_close_cascade(conn, exec_id, codecs)).await?;
    deferred_starts.append(&mut child_deferred);
    closed_executions.append(&mut child_closed);

    // issue #1197, item 1: this cascade never threads a metrics recorder, so
    // the plain wrapper's own throwaway collector is already correct here.
    let triggers = crate::completion_trigger::evaluate_triggers_for_execution_with_codecs(
        conn,
        exec_id,
        crate::completion_trigger::TerminalState::Failed,
        None,
        codecs,
    )
    .await?;
    deferred_starts.extend(triggers);
    Ok((true, deferred_starts, closed_executions))
}
