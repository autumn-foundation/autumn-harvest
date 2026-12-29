//! Quarantine of workflow tasks that time out.

use super::attempt_support::FINALIZE_ACQUIRE_ATTEMPTS;
use super::child_completion::wake_parent_for_child_failure;
use super::config::DbPool;
use super::replay_cache::pin_owner_tenure;
use super::suspended::fence_repend_delay;
use super::task_dispatch::{ClaimRecovery, drop_fenced_tenure};
use super::terminal_persist::{
    check_and_report_unfinished_handlers_batch_for_worker,
    check_and_report_unfinished_handlers_for_worker, update_workflow_execution_failed,
};
use crate::error::HarvestError;
use crate::event::WorkflowEvent;
use crate::execution::apply_parent_close_cascade;
use crate::schema::harvest_workflow_executions_ext;
use crate::types::ExecutionId;
use crate::{dlq, queue};
use diesel::{ExpressionMethods, OptionalExtension, QueryDsl};
use diesel_async::{AsyncConnection, AsyncPgConnection, RunQueryDsl};
use jiff_diesel::ToDiesel;

/// Look up the workflow name and queue name for timeout metric labels
/// (issue #494).
///
/// Falls back to `("unknown", "default")` on any DB or pool failure so the
/// metric is always emitted even when the execution row is gone.
pub(super) async fn workflow_task_timeout_metric_names(
    pool: &DbPool,
    exec_id: Option<uuid::Uuid>,
) -> (String, String) {
    use crate::schema::harvest_workflow_executions::dsl;

    let Some(exec_uuid) = exec_id else {
        return ("unknown".to_string(), "default".to_string());
    };
    let Ok(mut conn) = crate::pool::acquire_within_pool_bound(pool).await else {
        return ("unknown".to_string(), "default".to_string());
    };
    dsl::harvest_workflow_executions
        .find(exec_uuid)
        .select((dsl::workflow_name, dsl::queue_name))
        .first::<(String, String)>(&mut conn)
        .await
        .optional()
        .ok()
        .flatten()
        .unwrap_or_else(|| ("unknown".to_string(), "default".to_string()))
}

/// Move a timed-out workflow task to the DLQ and fail the owning execution.
///
/// Called when the consecutive in-memory timeout counter reaches
/// `poison_pill_threshold` (issue #494). Errors are logged and swallowed.
///
/// Returns `false` when the quarantine did not commit: no pool connection, or
/// the transaction rolled back. The caller then keeps the strike count, so the
/// next timeout tries the quarantine again.
///
/// The write is fenced on the claim `(worker_id, attempt)`. The acquire can
/// retry for longer than the stuck-running backstop. A peer can then hold a
/// new claim, and its run must not fail. A lost claim also returns `false`.
///
/// The terminal metric reports `build_id="none"`. The worker calls the
/// crate-private variant that reports its own build (issue #1814).
#[allow(clippy::too_many_arguments)]
pub async fn quarantine_workflow_task_timeout(
    pool: &DbPool,
    task_id: uuid::Uuid,
    exec_id_opt: Option<uuid::Uuid>,
    worker_id: &str,
    attempt: i32,
    new_strikes: i32,
    timeout_secs: u64,
    workflow_name: &str,
    queue_name: &str,
    metrics: &dyn crate::telemetry::MetricsRecorder,
    codecs: &crate::payload_codec::PayloadCodecs,
) -> bool {
    quarantine_workflow_task_timeout_outcome(
        pool,
        task_id,
        exec_id_opt,
        worker_id,
        attempt,
        "",
        new_strikes,
        timeout_secs,
        workflow_name,
        queue_name,
        metrics,
        codecs,
        None,
    )
    .await
        == ClaimRecovery::Applied
}

/// The quarantine that the worker runs, in the decision scope of the run
/// (issue #2251).
///
/// The terminal write fences the tenure of the run in `owned`, keyed by the
/// shard of the claim's pool. With owner mode on and no tenure, it writes
/// nothing and re-pends the task under its claim. A fenced tenure also
/// re-pends the task, after the worker unloads the partition from `owned`
/// and `workflow_cache`. Both return [`ClaimRecovery::ClaimLost`], because
/// the next owner decides.
///
/// Without a fence, it returns the outcome of the quarantine. That is
/// [`ClaimRecovery::Applied`] on a commit and [`ClaimRecovery::ClaimLost`]
/// when a peer holds the claim. A failed lookup or transaction gives
/// [`ClaimRecovery::Failed`].
#[doc(hidden)]
#[allow(clippy::too_many_arguments)]
pub async fn quarantine_workflow_task_timeout_owned(
    pool: &DbPool,
    task_id: uuid::Uuid,
    exec_id_opt: Option<uuid::Uuid>,
    worker_id: &str,
    attempt: i32,
    build_id: &str,
    new_strikes: i32,
    timeout_secs: u64,
    workflow_name: &str,
    queue_name: &str,
    metrics: &dyn crate::telemetry::MetricsRecorder,
    codecs: &crate::payload_codec::PayloadCodecs,
    owned: &crate::decision_owner::OwnedPartitions,
    owner_shard: crate::types::ShardId,
    workflow_cache: &tokio::sync::Mutex<crate::cache::WorkflowCache>,
) -> ClaimRecovery {
    Box::pin(crate::decision_owner::scope_decision(
        quarantine_workflow_task_timeout_outcome(
            pool,
            task_id,
            exec_id_opt,
            worker_id,
            attempt,
            build_id,
            new_strikes,
            timeout_secs,
            workflow_name,
            queue_name,
            metrics,
            codecs,
            Some(QuarantineOwner {
                owned,
                shard: owner_shard,
                workflow_cache,
            }),
        ),
    ))
    .await
}

/// The owner side of a body-timeout quarantine (issue #2251).
///
/// `owned` holds the tenures, keyed by `shard`. A fence unloads the tenure
/// and drops the cache entries of its partition from `workflow_cache`.
#[derive(Clone, Copy)]
struct QuarantineOwner<'a> {
    owned: &'a crate::decision_owner::OwnedPartitions,
    shard: crate::types::ShardId,
    workflow_cache: &'a tokio::sync::Mutex<crate::cache::WorkflowCache>,
}

/// [`quarantine_workflow_task_timeout`], which also tells a lost claim from
/// a failed write (issue #1815). It takes the build of the worker that ran the
/// task, for the `build_id` label of the terminal metric (issue #1814).
#[allow(clippy::too_many_arguments, clippy::too_many_lines)]
async fn quarantine_workflow_task_timeout_outcome(
    pool: &DbPool,
    task_id: uuid::Uuid,
    exec_id_opt: Option<uuid::Uuid>,
    worker_id: &str,
    attempt: i32,
    build_id: &str,
    new_strikes: i32,
    timeout_secs: u64,
    workflow_name: &str,
    queue_name: &str,
    metrics: &dyn crate::telemetry::MetricsRecorder,
    // Issue #1243: the configured payload-codec registry, so this write
    // encodes under the same codecs replay decodes with.
    codecs: &crate::payload_codec::PayloadCodecs,
    // Issue #2251: the owner side. The terminal write is a decision write,
    // so it fences the tenure of the run.
    owner_scope: Option<QuarantineOwner<'_>>,
) -> ClaimRecovery {
    use crate::schema::harvest_task_queue::dsl as task_dsl;
    use crate::schema::harvest_workflow_executions::dsl as exec_dsl;
    use diesel::BoolExpressionMethods;

    // Retry the acquire (issue #1788). The caller already cleared the strike
    // count. A lost quarantine would let the poison workflow run up the whole
    // threshold again, so the caller restores the count when this is false.
    let mut conn = match crate::pool::acquire_with_retries(pool, FINALIZE_ACQUIRE_ATTEMPTS).await {
        Ok(c) => c,
        Err(e) => {
            tracing::error!(
                task_id = %task_id,
                error = %e,
                "workflow task timeout quarantine: pool exhausted"
            );
            return ClaimRecovery::Failed;
        }
    };

    let reason = crate::workflow_task_timeout::dead_letter_reason(
        new_strikes,
        std::time::Duration::from_secs(timeout_secs),
    );
    let error_msg = reason.to_string();

    // A failed lookup is not a missing row (issue #1788). A session timeout
    // can cancel it. Treated as missing, the execution lookup would skip the
    // workflow's terminal transition. So report failure, and the caller keeps
    // the strike count.
    let lookup_failed = |error: &diesel::result::Error| {
        tracing::error!(
            task_id = %task_id,
            error = %error,
            "workflow task timeout quarantine: lookup failed"
        );
    };

    // Fetch the task row's input + attempt for the DLQ entry.
    let task_row = task_dsl::harvest_task_queue
        .find(task_id)
        .select((task_dsl::input, task_dsl::attempt))
        .first::<(serde_json::Value, i32)>(&mut conn)
        .await
        .optional();
    let (input, attempts) = match task_row {
        Ok(row) => row.unwrap_or((serde_json::Value::Null, 1)),
        Err(error) => {
            lookup_failed(&error);
            return ClaimRecovery::Failed;
        }
    };

    // Fetch owner/severity/parent_id from the execution row for the DLQ
    // entry and parent notification. Also record whether the execution row
    // exists. A deleted or archived row then skips the event-append path in
    // the transaction. Otherwise an FK violation would roll back the whole
    // quarantine and leave the task un-quarantined.
    let mut exec_exists = false;
    let mut parent_id_opt: Option<uuid::Uuid> = None;
    let mut parent_close_policy_opt: Option<String> = None;
    let mut workflow_id_str = String::new();
    let mut schedule_id_opt: Option<uuid::Uuid> = None;
    let mut origin_opt: Option<String> = None;
    // The canary failure metric needs the probe's shard, name, and queue
    // (issue #1816). The caller's labels can be the `unknown` and `default`
    // fallbacks.
    let mut shard_id: i32 = 0;
    let mut row_labels: Option<(String, String)> = None;
    let (owner, severity) = match exec_id_opt {
        Some(exec_uuid) => {
            let res = exec_dsl::harvest_workflow_executions
                .find(exec_uuid)
                .select((
                    exec_dsl::owner,
                    exec_dsl::severity,
                    exec_dsl::parent_id,
                    exec_dsl::parent_close_policy,
                    exec_dsl::workflow_id,
                    exec_dsl::schedule_id,
                    harvest_workflow_executions_ext::origin,
                    exec_dsl::shard_id,
                    exec_dsl::workflow_name,
                    exec_dsl::queue_name,
                ))
                .first::<(
                    Option<String>,
                    Option<String>,
                    Option<uuid::Uuid>,
                    Option<String>,
                    String,
                    Option<uuid::Uuid>,
                    Option<String>,
                    i32,
                    String,
                    String,
                )>(&mut conn)
                .await
                .optional();
            let res = match res {
                Ok(row) => row,
                Err(error) => {
                    lookup_failed(&error);
                    return ClaimRecovery::Failed;
                }
            };
            match res {
                Some((o, s, p, pcp, wid, sched_id, orig, shard, name, queue)) => {
                    exec_exists = true;
                    shard_id = shard;
                    row_labels = Some((name, queue));
                    parent_id_opt = p;
                    parent_close_policy_opt = pcp;
                    workflow_id_str = wid;
                    schedule_id_opt = sched_id;
                    origin_opt = orig;
                    (o, s)
                }
                None => (None, None),
            }
        }
        None => (None, None),
    };

    // Issue #2251: pin the tenure of the run before its terminal write. With
    // owner mode on and no tenure, another owner decides. Write nothing, and
    // re-pend the task under its claim for that owner. A claim left RUNNING
    // would wait for the stuck-task sweep.
    if let Some(owner) = owner_scope
        && exec_exists
        && let Err(error) = pin_owner_tenure(owner.owned, owner.shard, &workflow_id_str)
    {
        let pinned = match error {
            HarvestError::OwnershipLost { pinned, .. } => pinned,
            _ => crate::decision_owner::OwnerEpoch::new(0),
        };
        let claim = queue::TaskClaim::new(task_id, worker_id, attempt);
        return repend_fenced_quarantine(&mut conn, &claim, pinned).await;
    }

    let entry = crate::dlq::NewDeadLetterEntry {
        original_task_id: task_id,
        queue_name: queue_name.to_string(),
        task_type: "workflow".to_string(),
        workflow_exec_id: exec_id_opt,
        activity_name: None,
        input,
        error: error_msg.clone(),
        attempts,
        owner,
        severity,
    };

    let claim = queue::TaskClaim::new(task_id, worker_id, attempt);
    let result = Box::pin(conn.transaction::<Option<(
        Vec<crate::completion_trigger::DeferredTriggerStart>,
        Option<String>,
        Vec<crate::execution::DeferredCheck>,
        Vec<crate::execution::StartCancelledRun>,
    )>, HarvestError, _>(async |conn| {
        // Issue #2251: the owner fence comes first.
        crate::replication::assert_decision_fence(conn).await?;
        let error_msg = error_msg.clone();
        let entry = entry.clone();
        let worker_id = worker_id.to_string();
        // `fail_task` below has no fence. The row lock keeps the claim current
        // until this transaction ends.
        if let queue::ClaimLock::Lost { .. } = queue::lock_claim_for_update(conn, &claim).await? {
            return Ok(None);
        }
        dlq::dead_letter_with_codecs(conn, &entry, codecs).await?;
        queue::fail_task(conn, task_id, &error_msg).await?;

        let (deferred, queue_used, closed_children, pending_cancel_metrics) =
            if let Some(exec_uuid) = exec_id_opt {
                if exec_exists {
                    // Lock the execution row and re-check its *current* state
                    // before appending any event or mutating it further.
                    //
                    // A legitimate completion (or cancel/terminate/timeout) can
                    // commit after this workflow task's own timeout fires and
                    // before this transaction takes the lock. A
                    // `tokio::time::timeout` that races an already-durable side
                    // effect is a well-known hazard. An unconditional append
                    // would put a spurious `WorkflowFailed` event onto a run
                    // that finished some other way. Issue #605's
                    // completion-callback delivery re-reads the execution row
                    // in `evaluate_triggers_for_execution`. So it would deliver
                    // a signed callback that claims `state: failed`, with the
                    // `output`/`completed_at` of the real,
                    // concurrently-committed terminal row.
                    let current_state: Option<String> = exec_dsl::harvest_workflow_executions
                        .find(exec_uuid)
                        .select(exec_dsl::state)
                        .for_update()
                        .first(conn)
                        .await
                        .optional()
                        .map_err(crate::error::database_error)?;

                    if matches!(current_state.as_deref(), Some("RUNNING" | "PAUSED")) {
                        // Drain sibling tasks (PENDING/RUNNING) so they are not
                        // claimed and run after the workflow has been terminally
                        // failed. Mirrors the poison-pill quarantine path.
                        diesel::update(
                            task_dsl::harvest_task_queue
                                .filter(task_dsl::workflow_exec_id.eq(exec_uuid))
                                .filter(crate::row_guard::row_guard(
                                    task_dsl::state
                                        .eq("PENDING")
                                        .or(task_dsl::state.eq("RUNNING")),
                                )),
                        )
                        .set((
                            task_dsl::state.eq("FAILED"),
                            task_dsl::error.eq(Some(error_msg.clone())),
                            task_dsl::completed_at.eq(Some(jiff::Timestamp::now()).to_diesel()),
                        ))
                        .execute(conn)
                        .await
                        .map_err(crate::error::database_error)?;

                        let exec_id = ExecutionId::from_uuid(exec_uuid);
                        let history =
                            crate::store::load_history_with_codecs(conn, exec_id, codecs).await?;
                        crate::store::append_events_with_codecs(
                            conn,
                            exec_id,
                            &[WorkflowEvent::workflow_failed(error_msg.clone())],
                            history.next_event_id,
                            codecs,
                        )
                        .await?;
                        // update_workflow_execution_failed only transitions RUNNING
                        // rows; ignore errors — the DLQ entry and event append are
                        // the durable record.
                        let _ = update_workflow_execution_failed(
                            conn, exec_id, &worker_id, &error_msg, None,
                        )
                        .await;
                        // Also handle the PAUSED → FAILED transition: an operator
                        // may have paused the execution between dispatch and quarantine.
                        let _ = diesel::update(
                            exec_dsl::harvest_workflow_executions
                                .find(exec_uuid)
                                .filter(exec_dsl::state.eq("PAUSED")),
                        )
                        .set((
                            exec_dsl::state.eq("FAILED"),
                            exec_dsl::output.eq(None::<serde_json::Value>),
                            exec_dsl::error.eq(Some(error_msg.clone())),
                            exec_dsl::completed_at.eq(Some(jiff::Timestamp::now()).to_diesel()),
                        ))
                        .execute(conn)
                        .await;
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
                        // Notify the parent only for awaited children (those without
                        // a parent_close_policy). Detached children are managed by
                        // apply_parent_close_cascade above, mirroring the poison-pill
                        // and timeout paths.
                        if parent_close_policy_opt.is_none()
                            && let Some(parent_uuid) = parent_id_opt
                        {
                            let parent_exec_id = ExecutionId::from_uuid(parent_uuid);
                            let _ = wake_parent_for_child_failure(
                                conn,
                                parent_exec_id,
                                exec_id,
                                &error_msg,
                                codecs,
                            )
                            .await;
                        }
                        (
                            deferred,
                            Some(entry.queue_name.clone()),
                            closed_children,
                            pending_cancel_metrics,
                        )
                    } else {
                        // The execution already reached a different terminal
                        // state (or was deleted/archived) before this
                        // quarantine took its lock: this attempt lost the race.
                        // The timed-out task row is still failed/DLQ'd above.
                        // That part is about the task, not the workflow's own
                        // terminal outcome. But the execution, and any
                        // completion-callback delivery for it, must not be
                        // touched.
                        tracing::warn!(
                            exec_id = %exec_uuid,
                            current_state = ?current_state,
                            "workflow task timeout quarantine: execution already \
                             left RUNNING/PAUSED before the quarantine lock was \
                             acquired; skipping the WorkflowFailed transition"
                        );
                        (Vec::new(), None, Vec::new(), Vec::new())
                    }
                } else {
                    (Vec::new(), None, Vec::new(), Vec::new())
                }
            } else {
                (Vec::new(), None, Vec::new(), Vec::new())
            };

        Ok(Some((
            deferred,
            queue_used,
            closed_children,
            pending_cancel_metrics,
        )))
    }))
    .await;

    match result {
        Ok(None) => {
            tracing::warn!(
                task_id = %task_id,
                worker_id = %worker_id,
                attempt,
                "workflow task timeout quarantine: claim lost; a peer owns the task"
            );
            return ClaimRecovery::ClaimLost;
        }
        Ok(Some((deferred_starts, queue_used, closed_children, pending_cancel_metrics))) => {
            // Issue #1197, item 1: emitted only now that this transaction has
            // actually committed.
            crate::execution::emit_start_cancel_metrics(metrics, &pending_cancel_metrics);
            if let Some(q) = queue_used {
                let (workflow_name, q) = row_labels
                    .as_ref()
                    .map_or((workflow_name, q.as_str()), |(name, queue)| {
                        (name.as_str(), queue.as_str())
                    });
                crate::telemetry::emit_workflow_terminal_for_build(
                    metrics,
                    workflow_name,
                    q,
                    &crate::telemetry::build_id_label(build_id),
                    crate::telemetry::WorkflowStatus::Failed,
                );
                // The terminal above skips a canary probe. A quarantined probe
                // is a failed probe, so the canary SLI must count it.
                if crate::canary::is_canary_workflow(workflow_name) {
                    metrics.record_canary_failure(q, u16::try_from(shard_id).unwrap_or(0));
                }
                if let Some(exec_uuid) = exec_id_opt {
                    let exec_id = ExecutionId::from_uuid(exec_uuid);
                    check_and_report_unfinished_handlers_for_worker(
                        &mut conn,
                        exec_id,
                        Some(workflow_name),
                        Some(metrics),
                    )
                    .await;
                }
            }
            // Best-effort: count quarantine failures toward the schedule
            // auto-pause threshold (mirrors execution-timeout and normal failure
            // paths). Called after the transaction commits so a counter query
            // failure cannot roll back the quarantine.
            #[cfg(feature = "db")]
            if !workflow_id_str.is_empty() {
                crate::scheduler::maybe_increment_schedule_failure_counter(
                    &mut conn,
                    &workflow_id_str,
                    workflow_name,
                    schedule_id_opt,
                    origin_opt.as_deref(),
                    metrics,
                )
                .await;
            }

            check_and_report_unfinished_handlers_batch_for_worker(
                &mut conn,
                &closed_children,
                Some(metrics),
            )
            .await;

            for start in deferred_starts {
                start.spawn();
            }
        }
        // Issue #2251: a takeover fenced the pinned tenure after the pin.
        // The transaction wrote nothing. Unload the partition, as the
        // dispatcher does, and re-pend the task for the new owner.
        Err(HarvestError::OwnershipLost {
            partition, pinned, ..
        }) => {
            // With no owner side, nothing pins a tenure, so no fence fails.
            let Some(owner) = owner_scope else {
                return ClaimRecovery::Failed;
            };
            let key = crate::decision_owner::OwnerKey {
                shard: owner.shard,
                partition,
            };
            let unloaded =
                drop_fenced_tenure(owner.owned, owner.workflow_cache, metrics, key, pinned).await;
            tracing::warn!(
                task_id = %task_id,
                %key,
                %pinned,
                unloaded,
                "workflow task timeout quarantine: the owner fence failed; the partition is \
                 unloaded and the task is re-pended (issue #2251)"
            );
            return repend_fenced_quarantine(&mut conn, &claim, pinned).await;
        }
        Err(e) => {
            tracing::error!(
                task_id = %task_id,
                error = %e,
                "workflow task timeout quarantine: transaction failed"
            );
            return ClaimRecovery::Failed;
        }
    }
    ClaimRecovery::Applied
}

/// Re-pend a fenced quarantine under its claim (issue #2251).
///
/// The task is then no longer this worker's, so a done re-pend returns
/// [`ClaimRecovery::ClaimLost`]. So does a claim that a peer already holds.
/// A failed write returns [`ClaimRecovery::Failed`].
async fn repend_fenced_quarantine(
    conn: &mut AsyncPgConnection,
    claim: &queue::TaskClaim,
    pinned: crate::decision_owner::OwnerEpoch,
) -> ClaimRecovery {
    let delay = fence_repend_delay(pinned);
    match queue::requeue_claimed_workflow_task_after_fence(conn, claim, delay).await {
        Ok(_) => ClaimRecovery::ClaimLost,
        Err(error) => {
            tracing::error!(
                task_id = %claim.task_id,
                error = %error,
                "workflow task timeout quarantine: the fenced re-pend failed"
            );
            ClaimRecovery::Failed
        }
    }
}
