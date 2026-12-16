//! Final writes of failed tasks and of activity completions and failures.

use super::activity_start::{
    ActivityEpoch, PendingActivity, activity_epoch_check,
    lock_workflow_execution_and_find_pending_activity, lock_workflow_execution_row_only,
    log_lease_lost,
};
use super::persist_timing::PersistTimer;
use super::retry_timing::task_attempt;
use super::terminal_persist::{persist_workflow_failure, update_workflow_execution_failed};
use super::wake_ingest::fail_task_only;
use crate::error::{HarvestError, HarvestResult};
use crate::event::WorkflowEvent;
use crate::failure::parse_error_payload_full;
use crate::models::TaskQueueItem;
use crate::types::{ActivityExecId, ExecutionId};
use crate::{queue, store};
use diesel_async::{AsyncConnection, AsyncPgConnection};

/// The history read [`fail_task_and_execution`] needs, resolved ahead of the
/// terminal write (issue #804).
///
/// Loading a workflow's history is an *awaited database read* whose cost grows
/// with the history. Between a capability-miss escalation's last evidence
/// check and its terminal write, that read opens a window that is neither small
/// nor bounded. A capable peer can go live unnoticed in it. Hoisting the read
/// into a value the committing call *consumes* makes that ordering a
/// compile-time property rather than a comment. An escalation cannot reach the
/// write without having already paid the read. So its final revalidation is the
/// last thing before the commit.
///
/// [`fail_task_and_execution`]: super::wake_ingest::fail_task_and_execution
#[derive(Debug, Clone, Copy)]
#[doc(hidden)]
pub enum PreloadedFailureHistory {
    /// The task has no owning execution; only the queue row is failed.
    NoExecution,
    /// The next event id to append the terminal `WorkflowFailed` at.
    Loaded {
        exec_id: ExecutionId,
        next_event_id: i32,
    },
    /// The history could not be read; rows are updated without an event append.
    Unavailable { exec_id: ExecutionId },
}

impl PreloadedFailureHistory {
    /// The execution this terminal write will touch, if any.
    ///
    /// Used by the escalation commit to take the execution row's lock **before**
    /// the task row's, preserving the documented `harvest_task_queue` lock order
    /// (issue #804).
    #[must_use]
    pub const fn exec_id(&self) -> Option<ExecutionId> {
        match self {
            Self::NoExecution => None,
            Self::Loaded { exec_id, .. } | Self::Unavailable { exec_id } => Some(*exec_id),
        }
    }
}

/// Read the next event id of the execution that `task` belongs to, for a
/// later terminal failure write.
///
/// A read error does not fail the call. It gives
/// [`PreloadedFailureHistory::Unavailable`] and logs a warning.
#[doc(hidden)]
pub async fn preload_failure_history(
    conn: &mut AsyncPgConnection,
    task: &TaskQueueItem,
) -> PreloadedFailureHistory {
    let Some(exec_uuid) = task.workflow_exec_id else {
        return PreloadedFailureHistory::NoExecution;
    };
    let exec_id = ExecutionId::from_uuid(exec_uuid);
    // Undecoded on purpose. This reads `next_event_id` (id arithmetic over the
    // row set) and never looks at a payload field. So it is not a replay path
    // and needs no codec. Decoding here would be worse than useless. With no
    // registry in scope, it would use the *identity* registry. A single keyed
    // envelope anywhere in the history would then fail the preload for a path
    // that only counts rows.
    match store::load_history_undecoded(conn, exec_id).await {
        Ok(h) => PreloadedFailureHistory::Loaded {
            exec_id,
            next_event_id: h.next_event_id,
        },
        Err(history_error) => {
            tracing::warn!(
                task_id = %task.id,
                workflow_exec_id = %exec_id,
                error = %history_error,
                "failed to load workflow history while persisting task failure; updating rows without event append"
            );
            PreloadedFailureHistory::Unavailable { exec_id }
        }
    }
}

/// Fail `task` and its execution terminally with `error`, under the claim that
/// `task` carries.
///
/// One transaction checks the decision fence, locks the execution row before
/// the task row, and rechecks the claim. `Loaded` appends `WorkflowFailed`
/// through `persist_workflow_failure`. `Unavailable` fails the rows with no
/// event. `NoExecution` fails the task row only. A reused activity claim is a
/// lost lease and writes nothing.
///
/// # Errors
///
/// Returns [`HarvestError::TerminalWriteClaimAmbiguous`] when the claim is not
/// confirmed, the error of the decision fence, and any append, update or
/// database error.
#[doc(hidden)]
pub async fn fail_task_and_execution_with_history(
    conn: &mut AsyncPgConnection,
    task: &TaskQueueItem,
    worker_id: &str,
    error: &str,
    preloaded: PreloadedFailureHistory,
    // Issue #1243: configured codecs, so this write encodes under the
    // same registry replay decodes with.
    codecs: &crate::payload_codec::PayloadCodecs,
) -> HarvestResult<()> {
    // Issue #1815: a terminal failure write is an outcome persist.
    let _persist = PersistTimer::start();
    let task_id = task.id;
    let crash_strikes = task.crash_strikes;
    let attempt = task.attempt;
    // Issue #1184: guard every branch's write with the same ownership recheck.
    // Wrap the whole thing in a transaction, so the check and the write(s) it
    // protects commit or roll back together. `conn.transaction` nests
    // transparently as a SAVEPOINT when the caller is already inside one, e.g.
    // the transaction of `commit_terminal_failure_if_still_claimed`. So
    // this is safe to call unconditionally, whatever the caller context.
    Box::pin(conn.transaction::<(), HarvestError, _>(async |conn| {
        // Issue #2251: the owner fence comes first.
        crate::replication::assert_decision_fence(conn).await?;
        // Issue #1184: `Unavailable`/`Loaded` both touch the execution row,
        // directly here or via `persist_workflow_failure` below. Some callers
        // open no transaction and so hold no prior lock at all. Notably, these
        // are the session-acquire/session-release paths of
        // `fail_task_and_execution` (`handle_session_acquire` and
        // `handle_session_release` in `sessions.rs`). A task-row claim
        // check FIRST there would lock the task row before the execution row.
        // That inverts the documented `harvest_task_queue` convention:
        // execution row first, see the doc comment of
        // `lock_workflow_execution_row_only`. It would open a real ABBA cycle
        // against `timeout::force_fail_activity`, which locks the SAME two rows
        // in the documented order (execution, then the specific task). Lock the
        // execution row here, before any task-row touch, so every branch below
        // is safe whatever the caller already held.
        if let Some(exec_id) = preloaded.exec_id() {
            lock_workflow_execution_row_only(conn, exec_id).await?;
        }

        // Activity rows also carry a claim epoch (issue #1789). A reused
        // claim is a lost lease, so this failure is a no-op. An unconfirmed
        // claim takes the same blameless path as the guards below.
        if task.task_type == "activity" {
            match activity_epoch_check(conn, task).await? {
                ActivityEpoch::Held => {}
                ActivityEpoch::Reused => {
                    log_lease_lost(task, "activity execution failure");
                    return Ok(());
                }
                ActivityEpoch::Unconfirmed => {
                    return Err(HarvestError::TerminalWriteClaimAmbiguous { task_id });
                }
            }
        }

        let (exec_id, next_event_id) = match preloaded {
            PreloadedFailureHistory::NoExecution => {
                if !queue::claim_still_held_for_update(
                    conn,
                    task_id,
                    worker_id,
                    crash_strikes,
                    attempt,
                )
                .await?
                {
                    return Err(HarvestError::TerminalWriteClaimAmbiguous { task_id });
                }
                return fail_task_only(conn, task_id, error).await;
            }
            PreloadedFailureHistory::Unavailable { exec_id } => {
                if !queue::claim_still_held_for_update(
                    conn,
                    task_id,
                    worker_id,
                    crash_strikes,
                    attempt,
                )
                .await?
                {
                    return Err(HarvestError::TerminalWriteClaimAmbiguous { task_id });
                }
                update_workflow_execution_failed(conn, exec_id, worker_id, error, None).await?;
                return queue::fail_task(conn, task_id, error).await;
            }
            PreloadedFailureHistory::Loaded {
                exec_id,
                next_event_id,
            } => (exec_id, next_event_id),
        };

        persist_workflow_failure(
            conn,
            task_id,
            exec_id,
            next_event_id,
            worker_id,
            crash_strikes,
            attempt,
            error,
            None,
            None,
            None,
            None,
            None,
            crate::types::Priority::default(),
            None,
            codecs,
            // `metrics: None` above -- nothing can ever be collected here.
            &mut Vec::new(),
        )
        .await
        .map(|_| ())
    }))
    .await
}

/// Append `ActivityCompleted` and complete the task row, under the claim
/// that `task` carries.
///
/// Test seam for the activity claim-epoch fence (issue #1789). Not a stable
/// API.
///
/// # Errors
///
/// Returns the error of the completion transaction. A lost claim is not an
/// error.
#[doc(hidden)]
pub async fn finalize_activity_completion(
    conn: &mut AsyncPgConnection,
    task: &TaskQueueItem,
    exec_id: ExecutionId,
    activity_id: ActivityExecId,
    output: serde_json::Value,
    offloader: Option<&crate::payload_store::PayloadOffloader>,
    // Issue #1243: the configured payload-codec registry, so this write
    // encodes under the same codecs replay decodes with.
    codecs: &crate::payload_codec::PayloadCodecs,
) -> HarvestResult<()> {
    finalize_activity_completion_write(
        conn,
        task,
        exec_id,
        activity_id,
        output,
        offloader,
        codecs,
        None,
        &[],
        None,
    )
    .await
    .map(|_| ())
}

/// [`finalize_activity_completion`], and whether the completion applied
/// (issue #1815).
///
/// It returns [`queue::ClaimWrite::LeaseLost`] when this attempt no longer
/// owns the outcome: the claim is lost, or the activity is no longer pending.
///
/// `stored` is the result writer's reference (issue #1986). When it is set,
/// history records it in place of `output`, and the transaction adds its
/// `harvest_payload_refs` row.
///
/// # Errors
///
/// Returns a codec error when the row output does not encode. Also returns
/// the non-determinism and not-found errors of [`pending_activity_id_for_task`],
/// and any append, ledger, session or database error. Nothing commits on an
/// error.
#[allow(clippy::too_many_arguments)]
pub(super) async fn finalize_activity_completion_write(
    conn: &mut AsyncPgConnection,
    task: &TaskQueueItem,
    exec_id: ExecutionId,
    activity_id: ActivityExecId,
    output: serde_json::Value,
    offloader: Option<&crate::payload_store::PayloadOffloader>,
    codecs: &crate::payload_codec::PayloadCodecs,
    stored: Option<&crate::fan_out::StoredResult>,
    // Issue #1996: written after the event, in the same transaction.
    llm_calls: &[crate::llm_ledger::LlmCall],
    // Issue #3073: stored after the LLM cost rows, in the same transaction.
    staged_writes: Option<&crate::write_ledger::StagedWrites>,
) -> HarvestResult<queue::ClaimWrite> {
    let Some(activity_name) = task.activity_name.as_deref() else {
        return Ok(queue::ClaimWrite::LeaseLost);
    };

    // The row stores the result in the column form (issue #2043). Encode it
    // before the transaction, so the execution lock and the claim lock are not
    // held across the encode. A stored-result reference stays as it is.
    let encoded_row_output = if stored.is_some() {
        None
    } else {
        Some(queue::activity_row_output(codecs, &output, false)?)
    };

    let result = Box::pin(
        conn.transaction::<queue::ClaimWrite, HarvestError, _>(async |conn| {
            // Issue #2125: the event and the wake stage once, with the stamp
            // of the event insert.
            crate::notify::coalesced(conn, async |conn| {
                let mut output = output.clone();
                let Some(PendingActivity { next_event_id, .. }) =
                    lock_workflow_execution_and_find_pending_activity(
                        conn,
                        exec_id,
                        task,
                        activity_name,
                        codecs,
                    )
                    .await?
                else {
                    return Ok(queue::ClaimWrite::LeaseLost);
                };
                // A lost lease is a no-op, not an error. The later claim owns the
                // outcome of this activity.
                let Some(claim) = queue::TaskClaim::of(task) else {
                    log_lease_lost(task, "activity completion");
                    return Ok(queue::ClaimWrite::LeaseLost);
                };
                let row_output = match (&encoded_row_output, stored) {
                    (Some(encoded), _) => encoded.clone(),
                    (None, Some(stored)) => stored.to_recorded_value(),
                    (None, None) => output.clone(),
                };
                if queue::complete_claimed_task(conn, &claim, row_output).await?
                    == queue::ClaimWrite::LeaseLost
                {
                    log_lease_lost(task, "activity completion");
                    return Ok(queue::ClaimWrite::LeaseLost);
                }
                // The blob is already in the store (issue #1986). Its reference
                // row commits with the event, so retention can delete the blob.
                if let Some(stored) = stored {
                    store::insert_payload_refs(
                        conn,
                        exec_id,
                        &[crate::payload_store::OffloadedRef {
                            blob_key: stored.key.clone(),
                            store_id: stored.store_id.clone(),
                            byte_len: stored.len,
                        }],
                    )
                    .await?;
                    output = stored.to_recorded_value();
                }
                let completion_event = WorkflowEvent::ActivityCompleted {
                    activity_id,
                    output: output.clone(),
                };
                // A stored reference is already out of line. Ordinary offload
                // would upload it again under a low threshold.
                let offloader = offloader.filter(|_| stored.is_none());
                store::append_events_offloaded_with_codecs(
                    conn,
                    exec_id,
                    &[completion_event],
                    next_event_id,
                    offloader,
                    codecs,
                )
                .await?;
                crate::llm_ledger::insert_ledger_rows(
                    conn,
                    exec_id,
                    next_event_id,
                    activity_name,
                    llm_calls,
                )
                .await?;
                // Issue #3073: the write ledger rows commit with the event.
                if let Some(staged) = staged_writes {
                    crate::write_ledger::pg::insert_staged(conn, staged.clone()).await?;
                }
                // Worker sessions (issue #606): a session member activity's
                // completion pushes the session's lease forward. So the
                // broken-session scanner's `expires_at < NOW()` check does not
                // reclaim a long-running but legitimate pipeline whose steps
                // each outlast one sticky-timeout window. `task.session_id` is
                // `None` for ordinary activities and for the reserved
                // acquire/release activities themselves. Neither is dispatched
                // through `Session::execute_activity`, so this is scoped to
                // genuine members only.
                if let Some(session_uuid) = task.session_id {
                    crate::sessions::refresh_session_lease(
                        conn,
                        crate::types::SessionId::from_uuid(session_uuid),
                    )
                    .await?;
                }
                queue::wake_workflow_task(conn, exec_id).await?;
                Ok(queue::ClaimWrite::Applied)
            })
            .await
        }),
    )
    .await;

    // Settle the dispatch hints this transaction raised (issue #1312). A
    // committed transaction publishes them, because every row they name is now
    // durable. A rolled-back transaction discards them, because it left no
    // `PENDING` row for them to name.
    crate::dispatch::settle_scope(result).await
}

/// Append `ActivityFailed` and fail the task row, under the claim that
/// `task` carries.
///
/// Test seam for the activity claim-epoch fence (issue #1789). Not a stable
/// API.
///
/// # Errors
///
/// Returns the error of the failure transaction. A lost claim is not an
/// error.
#[doc(hidden)]
pub async fn finalize_activity_failure(
    conn: &mut AsyncPgConnection,
    task: &TaskQueueItem,
    exec_id: ExecutionId,
    activity_id: ActivityExecId,
    error: &str,
    // Issue #1243: the configured payload-codec registry, so this write
    // encodes under the same codecs replay decodes with.
    codecs: &crate::payload_codec::PayloadCodecs,
) -> HarvestResult<()> {
    finalize_activity_failure_write(conn, task, exec_id, activity_id, error, codecs)
        .await
        .map(|_| ())
}

/// [`finalize_activity_failure`], and whether the failure applied (issue
/// #1815). A lost claim or an activity that is no longer pending gives
/// [`queue::ClaimWrite::LeaseLost`].
///
/// # Errors
///
/// Returns the non-determinism and not-found errors of
/// [`pending_activity_id_for_task`], and any append or database error.
/// Nothing commits on an error.
pub(super) async fn finalize_activity_failure_write(
    conn: &mut AsyncPgConnection,
    task: &TaskQueueItem,
    exec_id: ExecutionId,
    activity_id: ActivityExecId,
    error: &str,
    codecs: &crate::payload_codec::PayloadCodecs,
) -> HarvestResult<queue::ClaimWrite> {
    let Some(activity_name) = task.activity_name.as_deref() else {
        return Ok(queue::ClaimWrite::LeaseLost);
    };
    let failure = parse_error_payload_full(error);
    let failed_event = WorkflowEvent::ActivityFailed {
        activity_id,
        error: failure.message,
        attempt: task_attempt(task),
        error_type: failure.error_type,
        non_retryable: failure.non_retryable,
        details: failure.details,
    };

    // NOTE: this path deliberately does **not** insert a `harvest_dead_letters`
    // row. `dlq::replay_dead_letter` on an activity DLQ entry would re-enqueue
    // an activity task with the same `workflow_exec_id`/`activity_name`. But
    // `process_activity_task` then calls `find_pending_scheduled_activity`.
    // That excludes scheduled activities that already carry a terminal
    // `ActivityFailed` event in history. Inserting an un-replayable row would
    // silently break the DLQ contract. Workflow-level visibility is preserved
    // via the `ActivityFailed` event (carrying `error_type`, `non_retryable`,
    // `details`). The `WorkflowFailed` event that follows when the workflow
    // propagates the error preserves it too.
    let result = Box::pin(
        conn.transaction::<queue::ClaimWrite, HarvestError, _>(async |conn| {
            // Issue #2125: the event and the wake stage once, with the stamp
            // of the event insert.
            crate::notify::coalesced(conn, async |conn| {
                let error = error.to_string();
                let Some(PendingActivity { next_event_id, .. }) =
                    lock_workflow_execution_and_find_pending_activity(
                        conn,
                        exec_id,
                        task,
                        activity_name,
                        codecs,
                    )
                    .await?
                else {
                    return Ok(queue::ClaimWrite::LeaseLost);
                };
                // A lost lease is a no-op, not an error.
                let Some(claim) = queue::TaskClaim::of(task) else {
                    log_lease_lost(task, "activity failure");
                    return Ok(queue::ClaimWrite::LeaseLost);
                };
                if queue::fail_claimed_task(conn, &claim, &error).await?
                    == queue::ClaimWrite::LeaseLost
                {
                    log_lease_lost(task, "activity failure");
                    // A handler that returns Err after run_transactional
                    // committed loses its error: the workflow already saw
                    // ActivityCompleted.
                    let state = queue::task_status_for_claim(conn, &claim).await?;
                    if state.is_some_and(|(state, _, _)| state == "COMPLETED") {
                        tracing::warn!(
                            task_id = %task.id,
                            activity_name = %activity_name,
                            "activity handler returned Err but task is already COMPLETED \
                             (run_transactional committed it); the error is discarded and \
                             the workflow observes ActivityCompleted — run_transactional \
                             must be the final expression in the activity handler"
                        );
                    }
                    return Ok(queue::ClaimWrite::LeaseLost);
                }
                store::append_events_with_codecs(
                    conn,
                    exec_id,
                    &[failed_event],
                    next_event_id,
                    codecs,
                )
                .await?;
                queue::wake_workflow_task(conn, exec_id).await?;
                Ok(queue::ClaimWrite::Applied)
            })
            .await
        }),
    )
    .await;

    // Settle the dispatch hints this transaction raised (issue #1312), for the
    // same reason as `finalize_activity_completion`.
    crate::dispatch::settle_scope(result).await
}
