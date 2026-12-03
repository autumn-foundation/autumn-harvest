//! Enforcement of the external cancel outbox.

use super::delivery::ByIdVerdict;
use super::delivery::DeliveryRoute;
use super::delivery::OldestPendingIndeterminateAge;
use super::delivery::classify_by_id_outcome;
use super::delivery::resolve_delivery_route;
use super::locks::lock_workflow_execution_and_load_history;
use super::queries::external_cancel_outbox_claim_query;
use crate::cached_stmt::CachePreparedDsl as _;
use crate::error::HarvestError;
use crate::error::HarvestResult;
use crate::event::WorkflowEvent;
use crate::execution::cancel_workflow_execution_collect;
use crate::execution::check_and_report_unfinished_handlers;
use crate::execution::check_and_report_unfinished_handlers_batch;
use crate::queue;
use crate::store;
use crate::telemetry::MetricsRecorder;
use crate::types::ExecutionId;
use crate::types::ExternalTarget;
use diesel::OptionalExtension;
use diesel_async::AsyncConnection;
use diesel_async::AsyncPgConnection;
use diesel_async::RunQueryDsl;
use jiff::Timestamp;
use std::time::Duration;

/// Deferred trigger starts, unfinished-handler checks and terminal metrics from
/// one cancel delivery attempt. One out-param keeps
/// [`attempt_cancel_delivery`] under the clippy argument-count ceiling (issue
/// #751).
struct CancelDeliveryAccumulators {
    deferred_starts: Vec<crate::completion_trigger::DeferredTriggerStart>,
    deferred_checks: Vec<(ExecutionId, String)>,
    cancel_metrics: Vec<(String, String)>,
    /// This delivery ended a run that was **live** when it read it, rather
    /// than finding the goal already met (issue #1313).
    ///
    /// A cancel that changes the key's state invalidates the fan-out that
    /// chose its target. The reads are sequential, on separate databases. A
    /// run of the key can start on a shard after that shard answered.
    /// See `DeliveryRoute::CrossShard::reverify_after_cancel`.
    cancelled_live_run: bool,
}

/// Attempt one cancel delivery to `target` on `conn` (issue #751).
///
/// Shared by the same-pool and cross-pool branches of
/// `enforce_external_cancels_outbox`, so the `ExecutionId`-vs-`WorkflowId`
/// dispatch logic exists in exactly one place. It always resolves through the
/// `_collect`-style deferred path and never spawns triggers itself. The
/// caller spawns `acc.deferred_starts`/`acc.deferred_checks`/`acc.cancel_metrics`
/// once its own step transaction commits. That is correct for BOTH branches.
/// Same-pool delivery requires the deferral: the work is a savepoint nested
/// inside the still-open transaction of the caller. Cross-pool work already
/// committed on its own connection when this function returns. A few more
/// microseconds of deferral cost nothing and keep one uniform code path.
///
/// A database error is logged and reported as `None` ("leave pending, retry
/// on the next sweep"). It is not propagated. `attempt_signal_delivery` has
/// the same contract: a transient failure of one row must not abort the scan.
// Issue #1197, item 2: `metrics` is threaded through to
// `cancel_workflow_execution_collect`. The trigger evaluation of this delivery
// can recurse into a nested self-referential admission. That admission then
// sees the real recorder. That puts the argument count one over the clippy
// default ceiling. `CancelDeliveryAccumulators` is the wrong home for it:
// that struct is a per-call OUTPUT accumulator, not shared input.
#[allow(clippy::too_many_arguments)]
async fn attempt_cancel_delivery(
    conn: &mut AsyncPgConnection,
    target: &ExternalTarget,
    cancel_id: crate::types::ExternalCancelId,
    reason: &str,
    not_found_terminal: impl Fn() -> Option<WorkflowEvent>,
    acc: &mut CancelDeliveryAccumulators,
    expected_live: bool,
    metrics: &(dyn MetricsRecorder + Send + Sync),
) -> Option<WorkflowEvent> {
    match target {
        ExternalTarget::ExecutionId(target_id) => {
            match cancel_workflow_execution_collect(conn, *target_id, reason, Some(metrics)).await {
                Ok((_cancelled, deferred, checks, metrics_opt)) => {
                    acc.deferred_starts.extend(deferred);
                    acc.deferred_checks.extend(checks);
                    if let Some(m) = metrics_opt {
                        acc.cancel_metrics.push(m);
                    }
                    acc.cancelled_live_run = true;
                    Some(WorkflowEvent::ExternalCancelDelivered { cancel_id })
                }
                Err(HarvestError::NotFound(_)) => not_found_terminal(),
                Err(HarvestError::Database(e)) => {
                    tracing::error!(error = %e, "cancel outbox sweep: db error");
                    None
                }
                // The cancel landed on a shard that is not where the run lives
                // (issue #964): a forwarding seal, or a residence this node
                // cannot reach. `None` leaves the row pending for a later
                // sweep. Anything else would record `ExternalCancelDelivered`
                // in the history of the sender for a workflow that still runs.
                // It would never retry. That is the one failure mode worse
                // than a slow cancel.
                Err(HarvestError::ShardUnavailable { shard_id, reason }) => {
                    tracing::warn!(
                        shard_id,
                        reason = %reason,
                        "cancel outbox sweep: target is not on this shard; leaving pending"
                    );
                    None
                }
                // Other Err (already terminal) = no-op success.
                Err(_) => Some(WorkflowEvent::ExternalCancelDelivered { cancel_id }),
            }
        }
        ExternalTarget::WorkflowId {
            workflow_name,
            workflow_id,
        } => {
            match crate::execution::resolve_and_cancel_by_workflow_id(
                conn,
                workflow_name,
                workflow_id,
                reason,
            )
            .await
            {
                Ok(crate::execution::ByIdCancelOutcome::Cancelled {
                    deferred,
                    closed_children,
                    metrics,
                    ..
                }) => {
                    acc.deferred_starts.extend(deferred);
                    acc.deferred_checks.extend(closed_children);
                    if let Some(m) = metrics {
                        acc.cancel_metrics.push(m);
                    }
                    acc.cancelled_live_run = true;
                    Some(WorkflowEvent::ExternalCancelDelivered { cancel_id })
                }
                // Already terminal = no-op success (goal already met) —
                // UNLESS the cross-shard resolution just saw a LIVE run on this
                // shard (issue #1146). The two views disagree,
                // so the key moved shards between the reads and this
                // shard-local read cannot see where. Reporting success here
                // would durably record a cancellation that never reached the
                // run that is actually alive. Leave it pending; the next sweep
                // re-resolves globally.
                Ok(crate::execution::ByIdCancelOutcome::AlreadyTerminal) => {
                    match classify_by_id_outcome(expected_live, true, false) {
                        ByIdVerdict::LeavePending => {
                            tracing::warn!(
                                workflow_name,
                                workflow_id,
                                "by-id cancel: resolution saw a live run but the shard-local \
                                 read found it terminal; re-resolving on the next sweep"
                            );
                            None
                        }
                        ByIdVerdict::Record | ByIdVerdict::NotFoundPolicy => {
                            Some(WorkflowEvent::ExternalCancelDelivered { cancel_id })
                        }
                    }
                }
                Ok(crate::execution::ByIdCancelOutcome::NoRunFound) => {
                    match classify_by_id_outcome(expected_live, false, true) {
                        ByIdVerdict::NotFoundPolicy => not_found_terminal(),
                        ByIdVerdict::LeavePending | ByIdVerdict::Record => None,
                    }
                }
                Err(HarvestError::Database(e)) => {
                    tracing::error!(
                        error = %e,
                        "cancel outbox sweep: db error during by-id cancel delivery"
                    );
                    None
                }
                // A live successor now exists; leave pending so a later sweep
                // re-resolves and cancels the successor instead. Any other
                // error is likewise left unresolved.
                Ok(crate::execution::ByIdCancelOutcome::RacedToSuccessor) | Err(_) => None,
            }
        }
    }
}

/// Scan for `ExternalCancelRequested` events without a matching terminal event
/// and attempt cancel delivery (issue #492).
///
/// Mirrors `enforce_external_signals_outbox` but calls `cancel_workflow_execution`
/// instead of `signal::send_signal`. Already-terminal targets resolve as
/// `ExternalCancelDelivered` (no-op success); missing targets after the grace
/// window resolve as `ExternalCancelFailed { reason_code: "target_unknown" }`.
///
/// Per-step outcome: (processed, `skipped_event_id`, deferred trigger starts,
/// (`workflow_name`, `queue_name`) of targets newly cancelled, deferred
/// unfinished-update-handler checks, the shard `conn` (the caller-shard
/// connection) is bound to). The deferred starts and terminal metrics are
/// spawned or recorded only after the step transaction commits. So trigger
/// workflows never start for a cancellation that later rolls back (issue
/// #492). The trailing shard lets the post-commit loop route each deferred
/// handler check to the connection that actually owns its execution id
/// (issue #751). For a cross-shard cancellation, the target and any
/// cascade-closed children live on the TARGET shard, never on `conn`. A check
/// routed through `conn` unconditionally would silently see zero events. It
/// would never report a genuinely unfinished update handler.
type CancelStepOutcome = (
    bool,
    Option<i64>,
    Vec<crate::completion_trigger::DeferredTriggerStart>,
    Vec<(String, String)>,
    Vec<(ExecutionId, String)>,
    crate::types::ShardId,
);

#[allow(clippy::too_many_lines)]
pub async fn enforce_external_cancels_outbox(
    conn: &mut AsyncPgConnection,
    metrics: &(dyn MetricsRecorder + Send + Sync),
    unknown_target_grace_window: Duration,
    sharded_pool: &Option<crate::shard::ShardedDbPool>,
    shard_assignments: &[crate::types::ShardId],

    codecs: &crate::payload_codec::PayloadCodecs,
) -> HarvestResult<usize> {
    let mut count = 0;
    // The configured registry, NOT `PayloadCodecs::default()`. This decodes
    // stored `ExternalSignalRequested` / cancel / await rows. It also reloads
    // the history of the caller to append the terminal event. With the
    // identity registry, both raise `UnknownCodecKey` once a keyed codec is
    // configured. Every outbox row on the shard is then stranded.
    let codecs = codecs.clone();

    let shards: Vec<i32> = if shard_assignments.is_empty() {
        vec![0]
    } else {
        shard_assignments.iter().map(|s| s.as_i32()).collect()
    };

    // Resolved once, up front, for routing deferred unfinished-handler
    // checks to the correct shard's connection after each step commits
    // (issue #751 review). Mirrors the identical resolution
    // performed per-attempt inside the step transaction below.
    let outer_sharded_pool = sharded_pool.clone().or_else(|| {
        crate::shard::GLOBAL_SHARDED_POOL
            .read()
            .ok()
            .and_then(|lock| lock.clone())
    });

    // Per-sweep memo of shards that could not be inspected (issue #1146). A
    // backlog can hold hundreds of pending by-id rows. A shard that failed to
    // hand over a connection on the first row has not recovered by the last.
    // Each re-probe costs the full acquisition bound. Shared across every step
    // of this sweep, discarded when it returns.
    let uninspectable = crate::external_target_location::UninspectableShards::new();

    // Age of the oldest pending by-id row this sweep left retrying (issue
    // #1307). See `OldestPendingIndeterminateAge` for why the maximum
    // observed age at sweep end is the right answer.
    let oldest_indeterminate = OldestPendingIndeterminateAge::new();

    let mut excluded_event_ids: Vec<i64> = Vec::new();

    loop {
        let shards_clone = shards.clone();
        let codecs_clone = codecs.clone();
        let excluded_clone = excluded_event_ids.clone();

        // The terminal-event append below can raise a dispatch hint through
        // `wake_workflow_task` (issue #1429). The scope ties its publish to
        // this step transaction's commit. This loop claims one outbox row
        // per iteration. A synchronous per-row publish (`buffered_settled`)
        // would pay a Redis round trip once per row. It would stall the
        // sweep when the channel is slow (issue #1429). Hand
        // hints to the background publisher instead.
        let step_res: Result<Option<CancelStepOutcome>, HarvestError> = crate::dispatch::buffered_settled_in_background(Box::pin(conn
            .transaction::<Option<CancelStepOutcome>, HarvestError, _>(async |conn| {
                let shards = shards_clone;
                let codecs = codecs_clone;
                let excluded = excluded_clone;
                let sql = external_cancel_outbox_claim_query();

                let row_opt: Option<crate::models::HarvestEvent> = diesel::sql_query(sql)
                    .bind::<diesel::sql_types::Array<diesel::sql_types::Integer>, _>(&shards)
                    .bind::<diesel::sql_types::Array<diesel::sql_types::BigInt>, _>(&excluded)
                    .cache_prepared()
                    .get_result(conn)
                    .await
                    .optional()
                    .map_err(crate::error::database_error)?;

                let Some(row) = row_opt else {
                    return Ok(None);
                };

                let caller_exec_id = crate::types::ExecutionId::from_uuid(row.workflow_exec_id);
                // Computed once, up front. Every early return below can then
                // tell a same-shard check from a cross-shard one without a
                // second derivation (issue #751). So can the deferred
                // unfinished-handler-check routing after this step commits.
                //
                // The CURRENT residence of the caller, not the origin encoded
                // in its id (issue #964). A rebalanced caller would otherwise
                // be compared against the residence of the target. It would be
                // judged cross-pool against its own database. The delivery
                // would then take the branch that checks out a second
                // connection from the pool that drives this transaction. Read
                // off the held connection, so this resolution cannot deadlock.
                let caller_shard = crate::shard_rebalance::shard_of_held_row(conn, caller_exec_id)
                    .await
                    .unwrap_or_else(|| caller_exec_id.shard());

                let (cancel_id, target) = match codecs.decode_event(row.event_data.clone()) {
                    Ok(WorkflowEvent::ExternalCancelRequested { cancel_id, target }) => {
                        (cancel_id, target)
                    }
                    Ok(other) => {
                        tracing::error!(event = ?other, "cancel outbox sweep: query returned non-ExternalCancelRequested event");
                        return Ok(Some((false, Some(row.id), Vec::new(), Vec::new(), Vec::new(), caller_shard)));
                    }
                    Err(e) => {
                        tracing::error!(error = %e, "cancel outbox sweep: failed to decode event_data");
                        return Ok(Some((false, Some(row.id), Vec::new(), Vec::new(), Vec::new(), caller_shard)));
                    }
                };

                let age = Timestamp::now() - row.timestamp;
                let grace = jiff::SignedDuration::try_from(unknown_target_grace_window)
                    .unwrap_or(jiff::SignedDuration::MAX);
                let grace_expired = age > grace;

                // A NotFound delivery attempt only becomes a permanent
                // `target_unknown` failure once the grace window has elapsed.
                // Within the window the row stays pending for the next sweep.
                // A target can start slightly after the request, or the outbox
                // can first see it after worker downtime or a backlog. That
                // target is still cancelled, not wrongly reported unknown
                // (issue #492).
                let not_found_terminal = || {
                    grace_expired.then(|| WorkflowEvent::ExternalCancelFailed {
                        cancel_id,
                        reason_code: "target_unknown".to_string(),
                    })
                };

                let active_sharded_pool = sharded_pool
                    .clone()
                    .or_else(|| {
                        crate::shard::GLOBAL_SHARDED_POOL.read().ok()
                            .and_then(|lock| lock.clone())
                    });

                // Route to the database that actually owns the target
                // (issue #1146) — an observation for a `WorkflowId` target,
                // the encoded shard for an `ExecutionId` one. Cancel has no
                // idempotency-key concept, so `None` here (issue #1318).
                let route = resolve_delivery_route(
                    conn,
                    active_sharded_pool.as_ref(),
                    &target,
                    caller_exec_id,
                    &uninspectable,
                    metrics,
                    None,
                )
                .await;

                // Completion-trigger / cascade follow-up starts + terminal
                // metrics. For SAME-POOL delivery, they are spawned or
                // recorded only after this step transaction commits (issue
                // #492). That work runs as a nested savepoint on `conn`, so it
                // rolls back with the outer transaction. Nothing may act on it
                // before that transaction commits. `attempt_cancel_delivery`
                // uses the `_collect`-style deferred path (issue #751) for
                // both branches. CROSS-POOL delivery is handled differently
                // below; see the comment there.
                let mut acc = CancelDeliveryAccumulators {
                    deferred_starts: Vec::new(),
                    deferred_checks: Vec::new(),
                    cancel_metrics: Vec::new(),
                    cancelled_live_run: false,
                };

                let mut target_conn_opt = None;
                let mut cancel_may_assert = true;
                let mut cancel_reverify = false;
                let terminal_opt = match route {
                    DeliveryRoute::Caller {
                        expected_live,
                        may_assert_key_state,
                        reverify_after_cancel,
                    } => {
                    cancel_may_assert = may_assert_key_state;
                    cancel_reverify = reverify_after_cancel;
                    attempt_cancel_delivery(
                        conn,
                        &target,
                        cancel_id,
                        "cancelled by external request",
                        not_found_terminal,
                        &mut acc,
                        expected_live,
                        metrics,
                    )
                    .await
                    }
                    // Every expected shard answered and none holds this
                    // business key.
                    DeliveryRoute::NoRunAnywhere => not_found_terminal(),
                    // Unreachable in practice: `resolve_delivery_route` is
                    // called above with `idempotency_key: None`, and this
                    // route only arises when a key is given (issue #1318).
                    // Handled defensively rather than with `unreachable!()`
                    // so a future wiring mistake degrades to a retried row,
                    // not a panicked scanner.
                    DeliveryRoute::AlreadyDelivered => {
                        tracing::error!(
                            "cancel outbox sweep: unexpected AlreadyDelivered route -- cancel \
                             carries no idempotency key"
                        );
                        return Ok(Some((false, Some(row.id), Vec::new(), Vec::new(), Vec::new(), caller_shard)));
                    }
                    // Inconclusive — leave pending rather than record a wrong
                    // terminal in the caller's append-only history.
                    DeliveryRoute::Retry { reason, uninspected } => {
                        tracing::warn!(
                            %reason,
                            "cancel outbox sweep: by-id target resolution inconclusive; leaving row pending"
                        );
                        for shard in &uninspected {
                            metrics.record_external_by_id_indeterminate_shard(
                                crate::worker::shard_metric_label(shard.shard),
                                shard.kind.as_label(),
                            );
                        }
                        oldest_indeterminate.observe(age);
                        return Ok(Some((false, Some(row.id), Vec::new(), Vec::new(), Vec::new(), caller_shard)));
                    }
                    DeliveryRoute::CrossShard {
                        shard: target_shard,
                        expected_live,
                        may_assert_key_state,
                        reverify_after_cancel,
                    } => {
                    cancel_may_assert = may_assert_key_state;
                    cancel_reverify = reverify_after_cancel;
                    let Some(pool) = active_sharded_pool
                        .as_ref()
                        .and_then(|p| p.exact_pool_for(target_shard))
                    else {
                        tracing::warn!(
                            %target_shard,
                            "cancel outbox sweep: target shard not configured locally; skipping"
                        );
                        return Ok(Some((false, Some(row.id), Vec::new(), Vec::new(), Vec::new(), caller_shard)));
                    };

                    // Bounded for the same reason as the signal outbox above
                    // (issue #1146).
                    let mut target_conn = match crate::replication::fenced_get_within(
                        pool,
                        crate::external_target_location::peer_acquire_bound(pool),
                    )
                    .await
                    {
                        Ok(Ok(c)) => c,
                        Ok(Err(e)) => {
                            tracing::error!(error = %e, "cancel outbox sweep: failed to acquire target connection");
                            return Ok(Some((false, Some(row.id), Vec::new(), Vec::new(), Vec::new(), caller_shard)));
                        }
                        Err(_elapsed) => {
                            tracing::warn!(
                                %target_shard,
                                "cancel outbox sweep: no connection available for the target shard; leaving row pending"
                            );
                            return Ok(Some((false, Some(row.id), Vec::new(), Vec::new(), Vec::new(), caller_shard)));
                        }
                    };

                    let terminal = attempt_cancel_delivery(
                        &mut target_conn,
                        &target,
                        cancel_id,
                        "cancelled by external request",
                        not_found_terminal,
                        &mut acc,
                        expected_live,
                        metrics,
                    )
                    .await;
                    // Keep the target connection open past this branch. For
                    // cross-pool delivery, the work of `attempt_cancel_delivery`
                    // already committed on `target_conn` when it returned
                    // above. That is a real, top-level Postgres commit, unlike
                    // the same-pool savepoint. Nothing on the unrelated `conn`
                    // transaction can roll it back. So its follow-ups run
                    // immediately below on this same connection. They are not
                    // deferred past the commit of `conn` (issue #751).
                    target_conn_opt = Some(target_conn);
                    terminal
                    }
                };

                // A cancellation may act on what it found. It may only *report*
                // from an answer that is authoritative about the whole business
                // key (issue #1146). `ExternalCancelDelivered` asserts "nothing
                // is running under this key". `(workflow_name, workflow_id)`
                // uniqueness is shard-local, so two things can falsify that
                // claim. One is a shard that could not be read, which MAY hold
                // another live run. The other is a read shard that DOES hold
                // one besides the winner. A success record in either case
                // durably closes the request over a live run. The outbox never
                // looks again.
                //
                // The cancel itself stands. A cancel is idempotent, so acting
                // on the run found is pure progress. Only the terminal event is
                // withheld. The row stays pending until an authoritative answer
                // can make the assertion. That converges in both cases. The run
                // just cancelled is terminal. So a later sweep either finds the
                // shard back and reports, or cancels the next live copy. It
                // cancels one per sweep until none is left.
                //
                // The signal path deliberately does NOT do this: re-delivery is
                // not idempotent without an idempotency key, so staying pending
                // would deliver the signal twice.
                //
                // A third case withholds for the same reason, one step removed
                // (issue #1313). The fan-out that chose this target read each
                // shard on its own connection, and the reads share no snapshot.
                // A run of the key can start on a shard after that shard
                // answered. The two checks above cannot see such a run: every
                // shard answered, and the run they selected really was live.
                // The stale answer only becomes a wrong assertion once this
                // cancel makes the selected run terminal. That promotes the run
                // which started during the fan-out to current run for the key.
                // So a cancel that ends a live run leaves the assertion to a
                // LATER fan-out, one that observes the whole window this sweep
                // ran in.
                //
                // That converges exactly as the other two do. The run just
                // cancelled is terminal, so the next sweep either finds nothing
                // live and reports, or cancels the next live copy and defers
                // again. A cancel that found its target already terminal changed
                // nothing and reports at once, which is what ends the chain. A
                // deployment that starts fresh runs of one key faster than the
                // outbox cancels them defers indefinitely. The two checks above
                // already leave that deployment pending forever.
                let withheld = if cancel_may_assert {
                    (cancel_reverify && acc.cancelled_live_run).then_some(
                        "this cancel ended a live run, so its own fan-out is older than the \
                         state it asserts",
                    )
                } else {
                    Some("a shard was uninspected, or another live run exists")
                };
                let terminal_opt = match terminal_opt {
                    Some(WorkflowEvent::ExternalCancelDelivered { .. })
                        if withheld.is_some() =>
                    {
                        tracing::warn!(
                            caller_exec_id = %caller_exec_id,
                            reason = withheld.unwrap_or_default(),
                            "by-id cancel: acted on the run found, but the resolution cannot \
                             assert the state of the key; withholding the terminal and retrying"
                        );
                        // This row is also left pending (issue #1307), so the
                        // "oldest stuck row" gauge must see its age too. It is
                        // NOT counted in `by_id_indeterminate_shard`: that
                        // counter is specifically about a `Retry` from an
                        // uninspected shard. The uninspected-shard case here
                        // was already counted at resolution time, by
                        // `record_external_by_id_found_over_incomplete_fanout`.
                        oldest_indeterminate.observe(age);
                        None
                    }
                    other => other,
                };

                let CancelDeliveryAccumulators {
                    deferred_starts,
                    deferred_checks,
                    cancel_metrics,
                    cancelled_live_run: _,
                } = acc;

                // The follow-ups of a cross-pool cancellation must not wait for
                // the commit of the outer transaction on the caller side. That
                // unrelated transaction can fail, and they would be lost for
                // good. A retry then delivers again to an already-terminal
                // target. Its `AlreadyTerminal` outcome adds no checks or
                // metrics of its own. Acting on them here, while `target_conn`
                // is still open, means they can never be dropped this way
                // (issue #751).
                let (deferred_starts, deferred_checks, cancel_metrics) =
                    if let Some(mut target_conn) = target_conn_opt {
                        for start in deferred_starts {
                            start.spawn();
                        }
                        if let Err(e) = check_and_report_unfinished_handlers_batch(
                            &mut target_conn,
                            &deferred_checks,
                            Some(metrics),
                        )
                        .await
                        {
                            tracing::error!(
                                check_count = deferred_checks.len(),
                                err = %e,
                                "cancel outbox sweep: failed to check unfinished update handlers on target shard"
                            );
                        }
                        for (workflow_name, queue_name) in cancel_metrics {
                            crate::telemetry::emit_workflow_terminal(
                                metrics,
                                &workflow_name,
                                &queue_name,
                                crate::telemetry::WorkflowStatus::Cancelled,
                            );
                        }
                        (Vec::new(), Vec::new(), Vec::new())
                    } else {
                        (deferred_starts, deferred_checks, cancel_metrics)
                    };

                if let Some(terminal_event) = terminal_opt {
                    let outcome = match &terminal_event {
                        WorkflowEvent::ExternalCancelDelivered { .. } => "delivered",
                        _ => "failed",
                    };
                    let reason_code = match &terminal_event {
                        WorkflowEvent::ExternalCancelFailed { reason_code, .. } => {
                            Some(reason_code.clone())
                        }
                        _ => None,
                    };

                    let history = lock_workflow_execution_and_load_history(conn, caller_exec_id, &codecs).await?;
                    store::append_events_with_codecs(
                        conn,
                        caller_exec_id,
                        &[terminal_event],
                        history.next_event_id,
                        &codecs,
                    )
                    .await?;
                    queue::wake_workflow_task(conn, caller_exec_id).await?;
                    metrics.record_external_cancel_sent(outcome, reason_code.as_deref());
                    Ok(Some((true, None, deferred_starts, cancel_metrics, deferred_checks, caller_shard)))
                } else {
                    Ok(Some((false, Some(row.id), deferred_starts, cancel_metrics, deferred_checks, caller_shard)))
                }
            })))
            .await;

        match step_res {
            Ok(Some((
                processed,
                skipped_id,
                deferred_starts,
                cancel_metrics,
                deferred_checks,
                caller_shard,
            ))) => {
                // The step transaction has committed: now spawn trigger/cascade
                // follow-up starts and record terminal metrics for same-pool
                // cancellations (issue #492).
                for start in deferred_starts {
                    start.spawn();
                }
                // Route each deferred unfinished-handler check to the
                // connection that owns its execution id (issue #751). A
                // same-shard check reuses the already-committed `conn`
                // directly, and it must. A second connection from that same
                // pool while `conn` is still held would self-deadlock a pool
                // of size 1, as in issue #688. A cross-shard check gets a fresh
                // connection to that shard's own pool. Such checks cover
                // the target and any cascade-closed children of a cross-shard
                // cancellation, which live only on the target shard.
                //
                // "Same shard" here means "resolves to the same *physical
                // pool*", not a raw `ShardId` equality check (issue #751).
                // A legacy/pre-sharding caller execution carries
                // `ShardId::UNENCODED`. `exact_pool_for_execution` correctly
                // resolves that to the default shard's pool via its own
                // fallback. But a raw `exec_id.shard() == caller_shard`
                // comparison would treat it as cross-shard, even against an
                // *encoded* default-shard execution served by the identical
                // pool. It would take the `pool.get()` branch below. That
                // self-deadlocks under the same pool-size-1 configuration
                // that this whole routing exists to protect. `pool_for(shard)`
                // applied to `caller_shard` has its own default-shard
                // fallback. It is a faithful, `ShardId`-only stand-in for
                // `exact_pool_for_execution(caller_exec_id)`. Both consult only
                // `.shard()` internally. So the two are provably equivalent
                // without `caller_exec_id` itself here.
                //
                // The identity test must be `same_underlying_pool`, NOT
                // `std::ptr::eq` on the two `&DbPool`s (issue #1146). The pool
                // of each shard lives in its own `ShardedDbPool` map slot. So
                // pointer equality of the slots is *shard-id* equality. It
                // reports two logical shards backed by one cloned `DbPool` as
                // different pools. That is not hypothetical.
                // `ShardedDbPool::from_map` produces that colocated topology
                // for a pre-split deployment. It took exactly the branch that
                // this comment exists to avoid. Put a caller on shard 1 and a
                // target on shard 0, aliased onto one `max_size(1)` pool. The
                // `else` branch below then called an UNBOUNDED `pool.get()` on
                // the very pool whose only connection this sweep still holds.
                // It parked forever. Earlier fixes closed this trap in the
                // *resolution* path only. It was still live here, on the
                // delivery side.
                for (exec_id, workflow_name) in deferred_checks {
                    // Forwarding-aware (issue #964). These ids come back from a
                    // cancel that already ran on the CURRENT residence of the
                    // target. But an id still encodes the shard it originated
                    // on. For a rebalanced target, `exact_pool_for_execution`
                    // would hand back the origin pool. This check would then
                    // report on the frozen history of the sealed source. It
                    // would append its findings to a row that nothing reads.
                    // Resolve the residence first. A failure degrades to the
                    // un-forwarded shard, the pre-#964 behaviour.
                    let residence = match outer_sharded_pool.as_ref() {
                        Some(pool) => {
                            let entry = pool.routed_shard_for_execution(exec_id);
                            // This loop runs while `conn` is STILL CHECKED OUT.
                            // So the residence lookup must not take a second
                            // connection from the pool that lent it. That is
                            // the size-1 self-deadlock that this deferred path
                            // was restructured to avoid (issue #751). A lookup
                            // through `pool` brought it back by the back door.
                            // When the id enters on the held database, read
                            // the pointer on `conn`. Only a genuinely
                            // different database resolves through the pool.
                            let resolved: crate::types::ShardId =
                                if crate::external_target_location::same_underlying_pool(
                                    pool.pool_for(entry),
                                    pool.pool_for(caller_shard),
                                ) {
                                    crate::shard_rebalance::forward_of_held_row(conn, exec_id)
                                        .await
                                        .unwrap_or(entry)
                                } else {
                                    // `_holding` (issue #1324).
                                    // The bare hop-walk's own confirmation
                                    // checkout can land on `caller_shard`'s
                                    // pool. That is `conn`'s own pool here,
                                    // and reaching for it fresh self-deadlocks.
                                    crate::shard_rebalance::resolve_execution_shard_holding(
                                        conn,
                                        pool,
                                        exec_id,
                                        caller_shard,
                                    )
                                    .await
                                    .unwrap_or(entry)
                                };
                            Some(resolved)
                        }
                        None => None,
                    };
                    // `residence`, not `exact_pool_for_execution(exec_id)`
                    // (issue #1324). The bits-based lookup ignores the
                    // forwarding-aware resolution just above. It can report
                    // the target's stale origin pool instead. A rebalanced
                    // target then reads as cross-pool from a caller it is
                    // actually co-located with. The `else` branch below then
                    // acquires a second connection from the pool `conn`
                    // already holds one from.
                    //
                    // No isolated DB test reproduces this one directly. Any
                    // real migration that makes `residence` differ from
                    // `entry` above needs `resolve_execution_shard`'s own
                    // hop-walk. That walk checks out a connection on the
                    // destination shard regardless of this bug. Under the
                    // pool-size-1 setup that would expose this defect, the
                    // walk hits its own, pre-existing hazard first. Covered
                    // by inspection, and by the sibling fix above in
                    // `resolve_delivery_route`, which this mirrors.
                    let same_pool_as_caller = outer_sharded_pool.as_ref().is_none_or(|pool| {
                        residence
                            .and_then(|shard| pool.exact_pool_for(shard))
                            .is_some_and(|e_pool| {
                                crate::external_target_location::same_underlying_pool(
                                    e_pool,
                                    pool.pool_for(caller_shard),
                                )
                            })
                    });
                    if same_pool_as_caller {
                        if let Err(e) = check_and_report_unfinished_handlers(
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
                                "cancel outbox sweep: failed to check unfinished update handlers"
                            );
                        }
                    } else if let Some(pool) = outer_sharded_pool
                        .as_ref()
                        .zip(residence)
                        .and_then(|(p, shard)| p.exact_pool_for(shard))
                    {
                        // Bounded like the cross-shard delivery acquisitions
                        // above (issue #1323, issue #1146). This check
                        // reaches a peer pool while still holding a
                        // connection from another pool in the same process.
                        // This check is best-effort already: it logs its own
                        // errors instead of propagating them. It logs a
                        // timed-out acquisition and skips it the same way.
                        match crate::replication::fenced_get_within(
                            pool,
                            crate::external_target_location::peer_acquire_bound(pool),
                        )
                        .await
                        {
                            Ok(Ok(mut target_conn)) => {
                                if let Err(e) = check_and_report_unfinished_handlers(
                                    &mut target_conn,
                                    exec_id,
                                    &workflow_name,
                                    Some(metrics),
                                )
                                .await
                                {
                                    tracing::error!(
                                        exec_id = %exec_id,
                                        err = %e,
                                        "cancel outbox sweep: failed to check unfinished update handlers on target shard"
                                    );
                                }
                            }
                            Ok(Err(e)) => {
                                tracing::error!(
                                    exec_id = %exec_id,
                                    error = %e,
                                    "cancel outbox sweep: failed to acquire target-shard connection for unfinished-handler check"
                                );
                            }
                            Err(_elapsed) => {
                                tracing::warn!(
                                    exec_id = %exec_id,
                                    "cancel outbox sweep: no connection available for the target shard's unfinished-handler check; skipping"
                                );
                            }
                        }
                    } else {
                        tracing::warn!(
                            exec_id = %exec_id,
                            "cancel outbox sweep: target shard for unfinished-handler check not configured locally; skipping"
                        );
                    }
                }
                for (workflow_name, queue_name) in cancel_metrics {
                    crate::telemetry::emit_workflow_terminal(
                        metrics,
                        &workflow_name,
                        &queue_name,
                        crate::telemetry::WorkflowStatus::Cancelled,
                    );
                }
                if processed {
                    count += 1;
                }
                if let Some(id) = skipped_id {
                    excluded_event_ids.push(id);
                }
            }
            Ok(None) => break,
            Err(e) => {
                tracing::error!(error = %e, "cancel outbox sweep error in transaction step");
                return Err(e);
            }
        }
    }

    metrics.record_external_cancel_by_id_oldest_pending_indeterminate_age(
        oldest_indeterminate.seconds(),
    );
    Ok(count)
}
