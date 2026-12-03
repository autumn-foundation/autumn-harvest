//! Enforcement of one workflow task timeout.

use super::classify::TimeoutReason;
use super::execution_timeout::update_workflow_execution_timed_out;
use super::execution_timeout::wake_parent_for_child_timeout;
use super::locks::TaskTimeoutDisposition;
use super::locks::lock_workflow_execution_row_and_load_history;
use super::locks::schedule_to_start_still_expired;
use super::locks::schedule_to_start_still_expired_unlocked;
use super::locks::task_timeout_disposition;
use super::locks::timeout_error;
use crate::error::HarvestError;
use crate::error::HarvestResult;
use crate::event::WorkflowEvent;
use crate::execution::apply_parent_close_cascade;
use crate::execution::check_and_report_unfinished_handlers;
use crate::execution::check_and_report_unfinished_handlers_batch;
use crate::models::TaskQueueItem;
use crate::queue;
use crate::store;
use crate::telemetry::MetricsRecorder;
use crate::types::ExecutionId;
use diesel_async::AsyncPgConnection;

// Issue #1197, item 1: the `pending_cancel_metrics` hand-off to the
// post-commit emission point pushed this just over the 100-line clippy
// threshold.
#[allow(clippy::too_many_lines)]
pub(super) async fn enforce_workflow_timeout(
    conn: &mut AsyncPgConnection,
    task: &TaskQueueItem,
    exec_id: crate::types::ExecutionId,
    reason: &TimeoutReason,
    metrics: &(dyn MetricsRecorder + Send + Sync),

    codecs: &crate::payload_codec::PayloadCodecs,
) -> HarvestResult<()> {
    // Pinned `READ COMMITTED` for the same fresh-snapshot reason as
    // `enforce_activity_timeout` — see the note there (issue #619). Without it,
    // a `repeatable read` session default lets this enforcer time out the
    // whole execution after a pause was acknowledged.
    let mut tx = conn.build_transaction().read_committed();
    // `wake_parent_for_child_timeout` below raises a dispatch hint (issue
    // #1429). The scope ties its publish to this transaction's commit.
    //
    // `enforce_timeouts_once_on_conn_shard` calls this once per timed-out
    // workflow task in its own sweep loop, the same reason
    // `enforce_activity_timeout` above switched (issue #1429).
    let enforced = crate::dispatch::buffered_settled_in_background(Box::pin(
        tx.run::<_, HarvestError, _>(async |conn| {
            // Authoritative QUEUE-pause re-check (issue #619), the exact mirror of
            // the one in `enforce_activity_timeout`. That function explains why an
            // advisory lock, not a bare re-read, is required. It also explains why
            // the lock comes BEFORE any row is touched.
            //
            // This path needs it for the same reason. `find_timed_out_tasks` does
            // not filter on `task_type`. So a PENDING **workflow** task with
            // `schedule_to_start` reaches here exactly as an activity task does.
            // The queue-pause carve-out of the scan is only a non-locking
            // snapshot. A pause that commits after that snapshot would otherwise
            // let this transaction append `WorkflowFailed` and seal the whole
            // execution `TIMED_OUT`. That is worse than the activity case, which
            // fails one task, and is the outcome AC3/AC4 forbid.
            //
            // Bailing here also skips the execution/history loads below. So the
            // advisory-lock wait cannot widen the window between the read of
            // `history.next_event_id` and the append at it. Those loads moved
            // inside this transaction for that reason.
            //
            // A `None` return, not a no-write pass, is load-bearing beyond the
            // appends. It also skips `maybe_increment_schedule_failure_counter`
            // below. So a held task never counts toward the schedule auto-pause
            // threshold (issue #360). A hold is not a schedule failure.
            if matches!(reason, TimeoutReason::ScheduleToStart) {
                // Shared mode, exactly as in `enforce_activity_timeout`. It matters
                // more here. This transaction holds the lock across
                // `append_events`, the parent-close cascade and trigger evaluation.
                // An exclusive lock would stall dispatch on an unpaused queue for
                // that entire span. See `lock_queue_for_timeout_recheck`.
                crate::queue_pause::lock_queue_for_timeout_recheck(conn, &task.queue_name).await?;
                if crate::queue_pause::queue_pause_suppresses_timeout(
                    reason,
                    crate::queue_pause::is_queue_paused(conn, &task.queue_name).await?,
                ) {
                    return Ok(None);
                }
                // Same stale-scan guard as the activity path, and it matters more
                // here. This path seals the whole execution `TIMED_OUT`, not one
                // task. A completed resume can have credited the deadline forward.
                // Acting on the stale deadline destroys the run the hold protects.
                //
                // Unlocked fast path, for the same lock-ordering reason as the
                // activity path (issue #619). The authoritative locked re-read
                // runs below, once the execution row is held.
                if !schedule_to_start_still_expired_unlocked(conn, task.id).await? {
                    return Ok(None);
                }
            }

            // Lock the execution row BEFORE any task row (issue #619). This
            // path once read the execution unlocked. It took the row lock only
            // inside `store::append_events` below. The locked `schedule_to_start`
            // re-read then came first, against the documented execution-row ->
            // task-row order. This lock also loads the history in the same
            // call, in place of a separate `store::load_history`.
            let (execution, history) =
                lock_workflow_execution_row_and_load_history(conn, exec_id, codecs).await?;
            // Authoritative deadline re-read, now correctly ordered after the
            // execution lock. See the activity path for why the unlocked check
            // above cannot be trusted on its own.
            if matches!(reason, TimeoutReason::ScheduleToStart)
                && !schedule_to_start_still_expired(conn, task.id).await?
            {
                return Ok(None);
            }
            let error = timeout_error(&execution.workflow_name, reason);
            // The task scan filters on task state only. So the owning execution
            // can already be sealed, or can be a staged shard copy. A workflow
            // task timeout seals only an open run: `RUNNING` or `PAUSED`.
            match task_timeout_disposition(&execution.state) {
                TaskTimeoutDisposition::Enforce => {}
                TaskTimeoutDisposition::FailTaskOnly => {
                    // The run is already sealed. Close the orphan task so the
                    // scan stops finding it, and keep the recorded outcome.
                    queue::fail_task(conn, task.id, &error).await?;
                    return Ok(None);
                }
                TaskTimeoutDisposition::Skip => return Ok(None),
            }
            // The engine-reserved type keeps the timeout readable after a
            // start-replace seals this row `CONTINUED_AS_NEW`.
            let workflow_event = WorkflowEvent::WorkflowFailed {
                error: error.clone(),
                error_type: Some(crate::failure::ERROR_TYPE_WORKFLOW_TASK_TIMED_OUT.to_string()),
                details: None,
                non_retryable: None,
            };

            store::append_events_with_codecs(
                conn,
                exec_id,
                &[workflow_event],
                history.next_event_id,
                codecs,
            )
            .await?;
            update_workflow_execution_timed_out(conn, exec_id, &error).await?;
            queue::fail_task(conn, task.id, &error).await?;
            let (mut deferred, closed_children) =
                apply_parent_close_cascade(conn, exec_id, codecs).await?;
            let mut pending_cancel_metrics = Vec::new();
            let triggers =
                crate::completion_trigger::evaluate_triggers_for_execution_collecting_with_codecs(
                    conn,
                    exec_id,
                    crate::completion_trigger::TerminalState::TimedOut,
                    Some(metrics),
                    &mut pending_cancel_metrics,
                    codecs,
                )
                .await?;
            deferred.extend(triggers);
            if execution.parent_close_policy.is_none()
                && let Some(parent_uuid) = execution.parent_id
            {
                wake_parent_for_child_timeout(
                    conn,
                    ExecutionId::from_uuid(parent_uuid),
                    exec_id,
                    &error,
                )
                .await?;
            }
            Ok(Some((
                execution,
                deferred,
                closed_children,
                pending_cancel_metrics,
            )))
        }),
    ))
    .await?;

    // Suppressed by a queue pause: nothing was written, so there is nothing to
    // cascade, no handler check to run, and no schedule failure to count.
    let Some((execution, deferred_starts, closed_children, pending_cancel_metrics)) = enforced
    else {
        return Ok(());
    };

    // issue #1197, item 1: emitted only now that this transaction has
    // actually committed.
    crate::execution::emit_start_cancel_metrics(metrics, &pending_cancel_metrics);

    for start in deferred_starts {
        start.spawn();
    }

    if let Err(e) =
        check_and_report_unfinished_handlers_batch(conn, &closed_children, Some(metrics)).await
    {
        tracing::error!(
            child_count = closed_children.len(),
            err = %e,
            "Failed to check and report unfinished handlers on cascaded children in workflow timeout"
        );
    }

    if let Err(e) =
        check_and_report_unfinished_handlers(conn, exec_id, &execution.workflow_name, Some(metrics))
            .await
    {
        tracing::error!(
            exec_id = %exec_id,
            err = %e,
            "Failed to check and report unfinished handlers on workflow timeout"
        );
    }

    // Best-effort: count task-level timeouts toward the schedule auto-pause threshold.
    // Called AFTER the transaction commits to avoid aborting the transition on a
    // counter query failure.
    crate::scheduler::maybe_increment_schedule_failure_counter(
        conn,
        &execution.workflow_id,
        &execution.workflow_name,
        execution.schedule_id,
        execution.origin.as_deref(),
        metrics,
    )
    .await;

    Ok(())
}
