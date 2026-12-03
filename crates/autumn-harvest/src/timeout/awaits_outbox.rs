//! Enforcement of the external await outbox.

use super::locks::lock_workflow_execution_and_load_history;
use super::queries::external_await_outbox_claim_query;
use crate::cached_stmt::CachePreparedDsl as _;
use crate::error::HarvestError;
use crate::error::HarvestResult;
use crate::event::WorkflowEvent;
use crate::queue;
use crate::store;
use crate::types::ExternalTarget;
use diesel::OptionalExtension;
use diesel_async::AsyncConnection;
use diesel_async::AsyncPgConnection;
use diesel_async::RunQueryDsl;
use jiff::Timestamp;
use std::time::Duration;

/// Scan for `ExternalAwaitRequested` events without a matching terminal event
/// and attempt to resolve the awaited target's terminal outcome (issue #757).
///
/// Observe-only: reads the target's terminal outcome via
/// [`crate::execution::read_external_await_outcome`] and, when terminal, appends
/// `ExternalAwaitResolved`/`ExternalAwaitFailed` to the **awaiter's** own history
/// (inflated) and wakes it. A still-`RUNNING`/`PAUSED` target is left pending
/// (retried next sweep — this is how "resolves within one poll interval after
/// the target reaches terminal" is met). A `NotFound` target only becomes a
/// permanent `target_unknown` failure once the grace window has elapsed.
///
/// Per-step outcome: `(processed, skipped_event_id)`.
#[allow(clippy::too_many_lines)]
pub async fn enforce_external_awaits_outbox(
    conn: &mut AsyncPgConnection,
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
                let sql = external_await_outbox_claim_query();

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
                // The CURRENT residence of the caller (issue #964), read off the
                // held connection. The signal outbox above explains why the
                // origin encoded in the id is the wrong basis for a pool check.
                let caller_shard = crate::shard_rebalance::shard_of_held_row(conn, caller_exec_id)
                    .await
                    .unwrap_or_else(|| caller_exec_id.shard());

                let (await_id, target) = match codecs.decode_event(row.event_data.clone()) {
                    Ok(WorkflowEvent::ExternalAwaitRequested { await_id, target }) => {
                        (await_id, target)
                    }
                    Ok(other) => {
                        tracing::error!(event = ?other, "await outbox sweep: query returned non-ExternalAwaitRequested event");
                        return Ok(Some((false, Some(row.id))));
                    }
                    Err(e) => {
                        tracing::error!(error = %e, "await outbox sweep: failed to decode event_data");
                        return Ok(Some((false, Some(row.id))));
                    }
                };

                let age = Timestamp::now() - row.timestamp;
                let grace = jiff::SignedDuration::try_from(unknown_target_grace_window)
                    .unwrap_or(jiff::SignedDuration::MAX);
                let grace_expired = age > grace;

                let active_sharded_pool = sharded_pool
                    .clone()
                    .or_else(|| {
                        crate::shard::GLOBAL_SHARDED_POOL.read().ok()
                            .and_then(|lock| lock.clone())
                    });

                // Issue #964: compare RESIDENCES, not the shards the two ids
                // encode. After a rebalance, an id names where its run
                // ORIGINATED. A comparison of origins can call two connections
                // to one database "cross-pool". It then takes the branch that
                // acquires a second connection from the pool that drives this
                // transaction. The lookup reads on the held connection for that
                // same reason.
                let target_residence = match active_sharded_pool.as_ref() {
                    Some(pool) => {
                        crate::shard_rebalance::resolve_target_shard_holding(
                            conn,
                            pool,
                            &ExternalTarget::ExecutionId(target),
                            caller_shard,
                        )
                        .await
                    }
                    None => target.shard(),
                };

                let same_pool = active_sharded_pool.as_ref().is_none_or(|pool| {
                    // The caller side keeps the default-shard fallback of
                    // `pool_for`. So a legacy caller with `ShardId::UNENCODED`
                    // resolves to the pool that serves it, not to a spurious
                    // cross-pool verdict. The target side stays exact: an
                    // unknown shard must fail, not silently deliver to the
                    // default database.
                    pool.exact_pool_for(target_residence).is_some_and(|t_pool| {
                        crate::external_target_location::same_underlying_pool(
                            t_pool,
                            pool.pool_for(caller_shard),
                        )
                    })
                });

                // Map the 3-state result of the reader to the terminal event of
                // the awaiter, if any. The reader tells NotYetTerminal from
                // NotFound directly, so no separate existence probe is needed.
                // NotFound becomes a permanent `target_unknown` only once the
                // grace window elapses, as in the cancel outbox (issue #492).
                let resolve =
                    |result: crate::execution::ExternalAwaitReadResult| -> Option<WorkflowEvent> {
                        use crate::execution::{ExternalAwaitOutcome, ExternalAwaitReadResult};
                        match result {
                            ExternalAwaitReadResult::Terminal(
                                ExternalAwaitOutcome::Completed(output),
                            ) => Some(WorkflowEvent::ExternalAwaitResolved { await_id, output }),
                            ExternalAwaitReadResult::Terminal(
                                ExternalAwaitOutcome::Terminal {
                                    reason_code,
                                    message,
                                    error_type,
                                    details,
                                    non_retryable,
                                },
                            ) => Some(WorkflowEvent::ExternalAwaitFailed {
                                await_id,
                                reason_code,
                                message,
                                error_type,
                                details,
                                non_retryable,
                            }),
                            // Still running/paused → pending (retry next sweep).
                            ExternalAwaitReadResult::NotYetTerminal => None,
                            // Not found → `target_unknown` only after grace.
                            ExternalAwaitReadResult::NotFound => {
                                grace_expired.then(|| WorkflowEvent::ExternalAwaitFailed {
                                    await_id,
                                    reason_code: "target_unknown".to_string(),
                                    message: None,
                                    error_type: None,
                                    details: None,
                                    non_retryable: None,
                                })
                            }
                        }
                    };

                // Read the outcome of the target on the correct connection. A
                // transient DB read error must NOT propagate. That would abort
                // the whole `enforce_timeouts_once` sweep for this tick. It
                // would starve completion-triggers/debounce/throttle, which run
                // after this pass. Like the cancel outbox, log and leave the
                // row pending, so the sweep continues and retries next tick
                // (issue #757).
                let read_result = if same_pool {
                    match crate::execution::read_external_await_outcome_with_codecs(conn, target, &codecs).await {
                        Ok(r) => r,
                        Err(HarvestError::Database(e)) => {
                            tracing::error!(error = %e, "await outbox sweep: db error reading target; leaving pending");
                            return Ok(Some((false, Some(row.id))));
                        }
                        Err(e) => return Err(e),
                    }
                } else {
                    let Some(pool) = active_sharded_pool
                        .as_ref()
                        .and_then(|p| p.exact_pool_for(target_residence))
                    else {
                        tracing::warn!(
                            target_shard = %target_residence,
                            "await outbox sweep: target shard not configured locally; skipping"
                        );
                        return Ok(Some((false, Some(row.id))));
                    };
                    // Bounded like the cross-shard delivery acquisitions
                    // above (issue #1323, issue #1146). This read reaches a
                    // peer pool while still holding a connection from
                    // another pool in the same process. One timeout checker
                    // runs per assigned shard. See
                    // `external_target_location::peer_acquire_bound`.
                    let mut target_conn = match crate::replication::fenced_get_within(
                        pool,
                        crate::external_target_location::peer_acquire_bound(pool),
                    )
                    .await
                    {
                        Ok(Ok(c)) => c,
                        Ok(Err(e)) => {
                            tracing::error!(error = %e, "await outbox sweep: failed to acquire target connection");
                            return Ok(Some((false, Some(row.id))));
                        }
                        Err(_elapsed) => {
                            tracing::warn!(
                                target_shard = %target_residence,
                                "await outbox sweep: no connection available for the target shard; leaving pending"
                            );
                            return Ok(Some((false, Some(row.id))));
                        }
                    };
                    match crate::execution::read_external_await_outcome_with_codecs(&mut target_conn, target, &codecs)
                        .await
                    {
                        Ok(r) => r,
                        Err(HarvestError::Database(e)) => {
                            tracing::error!(error = %e, "await outbox sweep: db error reading target (remote shard); leaving pending");
                            return Ok(Some((false, Some(row.id))));
                        }
                        Err(e) => return Err(e),
                    }
                };

                let terminal_opt = resolve(read_result);

                if let Some(terminal_event) = terminal_opt {
                    // Take the awaiter row lock, the SAME serialization point
                    // that the inline path uses. Then re-check history for a
                    // terminal already recorded for this await_id (issue #757).
                    // The inline re-park path may have resolved it between the
                    // claim-time NOT EXISTS filter and this lock. If present,
                    // skip the duplicate append. The inline path owns the wake
                    // and resolution of the awaiter.
                    let history =
                        lock_workflow_execution_and_load_history(conn, caller_exec_id, &codecs).await?;
                    let already_resolved = history.events.iter().any(|e| match e {
                        WorkflowEvent::ExternalAwaitResolved { await_id: a, .. }
                        | WorkflowEvent::ExternalAwaitFailed { await_id: a, .. } => *a == await_id,
                        _ => false,
                    });
                    if already_resolved {
                        return Ok(Some((false, Some(row.id))));
                    }
                    store::append_events_with_codecs(
                        conn,
                        caller_exec_id,
                        &[terminal_event],
                        history.next_event_id,
                        &codecs,
                    )
                    .await?;
                    queue::wake_workflow_task(conn, caller_exec_id).await?;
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
            Ok(None) => break,
            Err(e) => {
                tracing::error!(error = %e, "await outbox sweep error in transaction step");
                return Err(e);
            }
        }
    }

    Ok(count)
}
