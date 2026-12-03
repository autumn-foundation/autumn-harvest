//! Enforcement of the external signal outbox.

use super::delivery::DeliveryRoute;
use super::delivery::OldestPendingIndeterminateAge;
use super::delivery::SignalDeliveryRequest;
use super::delivery::attempt_signal_delivery;
use super::delivery::resolve_delivery_route;
use super::locks::lock_workflow_execution_and_load_history;
use super::queries::external_signal_outbox_claim_query;
use crate::cached_stmt::CachePreparedDsl as _;
use crate::error::HarvestError;
use crate::error::HarvestResult;
use crate::event::WorkflowEvent;
use crate::queue;
use crate::store;
use crate::telemetry::MetricsRecorder;
use diesel::OptionalExtension;
use diesel_async::AsyncConnection;
use diesel_async::AsyncPgConnection;
use diesel_async::RunQueryDsl;
use jiff::Timestamp;
use std::time::Duration;

/// Background outbox scanner for pending external signal requests.
///
/// It attempts same-shard and cross-shard delivery via `GLOBAL_SHARDED_POOL`.
/// It fails with `"target_unknown"` after `unknown_target_grace_window` has
/// elapsed, and wakes up the caller workflow.
///
/// # Errors
///
/// Returns the first database or persistence error encountered.
#[allow(clippy::too_many_lines)]
pub async fn enforce_external_signals_outbox(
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
        let step_res: Result<Option<(bool, Option<i64>)>, HarvestError> = crate::dispatch::buffered_settled_in_background(Box::pin(conn
            .transaction::<Option<(bool, Option<i64>)>, HarvestError, _>(async |conn| {
                let shards = shards_clone;
                let codecs = codecs_clone;
                let excluded = excluded_clone;
                let sql = external_signal_outbox_claim_query();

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

                let event = match codecs.decode_event(row.event_data.clone()) {
                    Ok(WorkflowEvent::ExternalSignalRequested {
                        signal_id,
                        target,
                        signal_name,
                        payload,
                        idempotency_key,
                    }) => (signal_id, target, signal_name, payload, idempotency_key),
                    Ok(other) => {
                        tracing::error!(event = ?other, "outbox sweep: query returned non-ExternalSignalRequested event");
                        return Ok(Some((false, Some(row.id))));
                    }
                    Err(e) => {
                        tracing::error!(error = %e, "outbox sweep: failed to decode event_data");
                        return Ok(Some((false, Some(row.id))));
                    }
                };

                let (signal_id, target, signal_name, payload, idempotency_key) = event;

                let age = Timestamp::now() - row.timestamp;
                let grace = jiff::SignedDuration::try_from(unknown_target_grace_window)
                    .unwrap_or(jiff::SignedDuration::MAX);
                let grace_expired = age > grace;

                // A NotFound delivery attempt only becomes a permanent
                // `target_unknown` failure once the grace window has elapsed.
                // Within the window the row stays pending for the next sweep.
                // A target can start slightly after the request, or the outbox
                // can first see it after worker downtime or a backlog. That
                // target is still signalled, not wrongly reported unknown.
                let not_found_terminal = || {
                    grace_expired.then(|| WorkflowEvent::ExternalSignalFailed {
                        signal_id,
                        reason_code: "target_unknown".to_string(),
                    })
                };

                // Route the delivery to the database that actually owns the
                // target (issue #1146). For a `WorkflowId` target this is an
                // observation across every expected shard, not a re-derivation
                // of the placement hash — see `resolve_delivery_route`.
                let active_sharded_pool = sharded_pool
                    .clone()
                    .or_else(|| {
                        crate::shard::GLOBAL_SHARDED_POOL.read().ok()
                            .and_then(|lock| lock.clone())
                    });

                let route = resolve_delivery_route(
                    conn,
                    active_sharded_pool.as_ref(),
                    &target,
                    caller_exec_id,
                    &uninspectable,
                    metrics,
                    idempotency_key.as_deref(),
                )
                .await;

                let terminal_opt = match route {
                    // `may_assert_key_state` is deliberately unused on the signal
                    // path. A live run found over a partial view is still real
                    // delivery. Re-delivery is not idempotent without an
                    // idempotency key, so staying pending would duplicate the
                    // signal (issue #1146).
                    // `reverify_after_cancel` is likewise unused (issue
                    // #1313). A signal reports a delivery to one run, never a
                    // claim about the whole key. A run that starts during the
                    // fan-out does not falsify that.
                    DeliveryRoute::Caller {
                        expected_live,
                        may_assert_key_state: _,
                        reverify_after_cancel: _,
                    } => {
                        attempt_signal_delivery(
                            conn,
                            SignalDeliveryRequest {
                                target: &target,
                                signal_id,
                                signal_name: &signal_name,
                                payload: payload.clone(),
                                idempotency_key: idempotency_key.as_deref(),
                                expected_live,
                                codecs: &codecs,
                            },
                            not_found_terminal,
                        )
                        .await
                    }
                    DeliveryRoute::CrossShard {
                        shard: target_shard,
                        expected_live,
                        may_assert_key_state: _,
                        reverify_after_cancel: _,
                    } => {
                        let Some(pool) = active_sharded_pool
                            .as_ref()
                            .and_then(|p| p.exact_pool_for(target_shard))
                        else {
                            tracing::warn!(
                                %target_shard,
                                "outbox sweep: target shard is not configured locally; leaving row locked/pending for other workers"
                            );
                            return Ok(Some((false, Some(row.id))));
                        };

                        // Bounded for the same reason the fan-out is (issue
                        // #1146). This is a peer pool, reached while holding a
                        // connection from another pool in the same process. One
                        // timeout checker runs per assigned shard. An unbounded
                        // wait here lets two checkers hold each other's only
                        // connection. This acquisition predates #1146 — it has
                        // always served cross-shard `ExecutionId` delivery —
                        // and was unbounded until now.
                        //
                        // The state of the pool chooses the bound; it is not
                        // fixed. The tight bound applies only when the pool is
                        // at capacity with nothing free. Only then does an
                        // acquisition wait on another task. A pool that merely
                        // has to open a connection is doing a handshake. A cold
                        // connect held to 250 ms would fail forever, not slowly.
                        // See `external_target_location::peer_acquire_bound`.
                        let mut target_conn = match crate::replication::fenced_get_within(
                            pool,
                            crate::external_target_location::peer_acquire_bound(pool),
                        )
                        .await
                        {
                            Ok(Ok(c)) => c,
                            Ok(Err(e)) => {
                                tracing::error!(error = %e, "outbox sweep: failed to acquire target connection");
                                return Ok(Some((false, Some(row.id))));
                            }
                            Err(_elapsed) => {
                                tracing::warn!(
                                    %target_shard,
                                    "outbox sweep: no connection available for the target shard; leaving row pending"
                                );
                                return Ok(Some((false, Some(row.id))));
                            }
                        };

                        attempt_signal_delivery(
                            &mut target_conn,
                            SignalDeliveryRequest {
                                target: &target,
                                signal_id,
                                signal_name: &signal_name,
                                payload: payload.clone(),
                                idempotency_key: idempotency_key.as_deref(),
                                expected_live,
                                codecs: &codecs,
                            },
                            not_found_terminal,
                        )
                        .await
                    }
                    // Every expected shard answered and none holds this
                    // business key: the same not-found policy a per-shard
                    // delivery attempt would have applied.
                    DeliveryRoute::NoRunAnywhere => not_found_terminal(),
                    // The keyed request was already fulfilled elsewhere
                    // (issue #1318): report delivered, attempt nothing.
                    DeliveryRoute::AlreadyDelivered => {
                        Some(WorkflowEvent::ExternalSignalDelivered { signal_id })
                    }
                    // Inconclusive — leave the row pending rather than write a
                    // wrong terminal into the caller's append-only history.
                    DeliveryRoute::Retry { reason, uninspected } => {
                        tracing::warn!(
                            %reason,
                            "outbox sweep: by-id target resolution inconclusive; leaving row pending"
                        );
                        for shard in &uninspected {
                            metrics.record_external_by_id_indeterminate_shard(
                                crate::worker::shard_metric_label(shard.shard),
                                shard.kind.as_label(),
                            );
                        }
                        oldest_indeterminate.observe(age);
                        return Ok(Some((false, Some(row.id))));
                    }
                };

                if let Some(terminal_event) = terminal_opt {
                    let outcome = match &terminal_event {
                        WorkflowEvent::ExternalSignalDelivered { .. } => "delivered",
                        _ => "failed",
                    };
                    let reason_code = match &terminal_event {
                        WorkflowEvent::ExternalSignalFailed {
                            reason_code, ..
                        } => Some(reason_code.clone()),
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

                    metrics.record_external_signal_sent(outcome, reason_code.as_deref());
                    Ok(Some((true, None)))
                } else {
                    Ok(Some((false, Some(row.id))))
                }
            })))
            .await;

        match step_res {
            Ok(Some((processed, skipped_id))) => {
                if processed {
                    count += 1;
                }
                if let Some(id) = skipped_id {
                    excluded_event_ids.push(id);
                }
            }
            Ok(None) => {
                break;
            }
            Err(e) => {
                tracing::error!(error = %e, "outbox sweep error in transaction step");
                return Err(e);
            }
        }
    }

    metrics.record_external_signal_by_id_oldest_pending_indeterminate_age(
        oldest_indeterminate.seconds(),
    );
    Ok(count)
}
