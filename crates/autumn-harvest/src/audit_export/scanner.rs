//! The export scanner: one delivery cycle per shard.

#[cfg(feature = "db")]
use super::apply::apply_outcome;
#[cfg(feature = "db")]
use super::claim::ensure_cursor_row;
use super::decisions::ExportOutcome;
use super::decisions::classify_export_outcome;
#[cfg(feature = "db")]
use super::index::notice_missing_unexported_index;
use super::runtime_config::AuditExportRuntimeConfig;
use super::runtime_config::SHARD_ACQUIRE_BOUND;
#[cfg(feature = "db")]
use super::runtime_config::disabled_tick_shards;
#[cfg(feature = "db")]
use super::runtime_config::export_disabled_after_enable;
use super::runtime_config::read_global_audit_export_config;
#[cfg(feature = "db")]
use super::runtime_config::report_export_disabled;
use super::sink::AuditBatch;
use super::sink::SinkAttempt;
#[cfg(feature = "db")]
use super::status::export_lag_seconds;
use super::wire::export_headers;
use super::wire::serialize_batch;
use jiff::Timestamp;

/// Deliver `batch`, bounded by what remains of this claim's database lease.
///
/// Never the full `config.lease` (issue #953). The lease starts running when
/// the claim commits. Claiming, serializing and signing the batch have already
/// consumed part of it. Bounding by the whole lease would let the call outlive
/// the row lease. Another exporter can then reclaim the shard and bump the
/// epoch. So this attempt's acknowledgement is refused and the batch is
/// redelivered. At sink latencies near the lease, that never converges. The
/// cursor stays put while the sink receives the same batch forever.
///
/// An already-elapsed remainder is not skipped. It is an immediate timeout,
/// classified like any other transport failure. So the cursor is held and the
/// batch retried under a fresh claim. Never a loss.
#[cfg(feature = "db")]
pub(super) async fn deliver_within_lease(
    config: &AuditExportRuntimeConfig,
    batch: &AuditBatch<'_>,
    lease_until: Timestamp,
) -> SinkAttempt {
    let remaining = std::time::Duration::try_from(lease_until - Timestamp::now())
        .unwrap_or(std::time::Duration::ZERO);
    tokio::time::timeout(remaining, config.sink.deliver(batch))
        .await
        .unwrap_or_else(|_| {
            SinkAttempt::transport_error(format!(
                "audit sink did not respond within the {}s remaining on this claim's {}s \
                 export lease",
                remaining.as_secs(),
                config.lease.as_secs()
            ))
        })
}

/// Discard a delivery whose sink was replaced while it was in flight.
///
/// `read_global_audit_export_config` clones the `Arc` at the top of a tick. A
/// second runtime that publishes a different sink does not disturb that clone.
/// So the batch reaches the OLD destination (issue #953). `apply_outcome` is
/// guarded on `claim_epoch`, which a config swap does not change. So a 2xx
/// from the old sink would advance the cursor. The records would be
/// delivered, marked delivered, and absent from the SIEM the operator actually
/// configured.
///
/// Comparing the `Arc` this attempt used against the one now installed closes
/// that window. A mismatch becomes a transport failure, so the cursor is held
/// and the batch is redelivered under the new sink. The old sink keeps its
/// copy — that is the at-least-once contract, not a leak.
///
/// A `current` of `None` also counts as swapped. Export was turned off
/// mid-flight. Advancing the cursor on the retired sink's answer would strand
/// those records.
///
/// Takes `current` rather than reading the global itself. So the decision is
/// a pure function of its inputs, the same shape as
/// [`classify_export_outcome`]. A version that read the process-wide static
/// could only be tested by mutating that static. Two tests failed on CI for
/// exactly that reason while they passed locally.
#[cfg(feature = "db")]
pub(super) fn fence_against_sink_swap(
    attempt: SinkAttempt,
    delivered_with: &std::sync::Arc<AuditExportRuntimeConfig>,
    current: Option<&std::sync::Arc<AuditExportRuntimeConfig>>,
) -> SinkAttempt {
    if current.is_some_and(|current| std::sync::Arc::ptr_eq(current, delivered_with)) {
        return attempt;
    }
    SinkAttempt::transport_error(
        "the audit sink was replaced while this batch was in flight; holding the cursor so \
         the batch is redelivered to the newly configured sink"
            .to_string(),
    )
}

/// Export one batch for one shard on one connection.
///
/// Three phases, deliberately separated: claim (transaction 1), deliver (no
/// transaction, no locks), apply (transaction 2). Returns the number of
/// records delivered.
#[cfg(feature = "db")]
#[allow(clippy::too_many_lines)]
pub(super) async fn export_once_on_conn(
    conn: &mut diesel_async::AsyncPgConnection,
    config_arc: &std::sync::Arc<AuditExportRuntimeConfig>,
    shard_id: i32,
    metrics: &(dyn crate::telemetry::MetricsRecorder + Send + Sync),
) -> crate::error::HarvestResult<usize> {
    let config = config_arc.as_ref();
    notice_missing_unexported_index(conn, shard_id).await;
    ensure_cursor_row(conn, shard_id).await?;

    let now = Timestamp::now();
    let Some(claim) = config.claim(conn, shard_id, now).await? else {
        // Nothing claimed, but the lag gauge must still be emitted. An
        // operator's "is the export keeping up?" signal must stay live
        // exactly when deliveries are NOT happening.
        emit_lag_and_observed(conn, shard_id, metrics).await;
        return Ok(0);
    };

    let first_seq = claim.records.first().map_or(0, |r| r.seq);
    let last_seq = claim.records.last().map_or(0, |r| r.seq);

    let body = match serialize_batch(&claim.records) {
        Ok(body) => body,
        Err(error) => {
            // The claimed batch cannot be serialized. Hold the cursor AND
            // write a real backoff (issue #953). A bare `release_claim` leaves
            // `next_attempt_at` in the past. The next tick then re-claims the
            // same unserializable batch at once. The shard hot-spins once per
            // poll interval, with the cursor frozen and only a log line per
            // iteration. A backoff paces the failure and surfaces it on
            // `GET /admin/audit-export`.
            tracing::error!(
                shard = shard_id,
                error = %error,
                "failed to serialize an audit export batch; holding the cursor"
            );
            let now = Timestamp::now();
            let outcome = classify_export_outcome(
                &SinkAttempt::transport_error(format!("batch serialization failed: {error}")),
                last_seq,
                claim.consecutive_failures,
                &config.backoff,
                now,
            );
            apply_outcome(conn, shard_id, claim.claim_epoch, &outcome, now).await?;
            // A serialization failure says nothing about the shard's cursor
            // and lag. Both were readable this tick, moments ago, in
            // `claim_shard`. So this tick still counts as observed
            // (issue #1268).
            emit_lag_and_observed(conn, shard_id, metrics).await;
            return Ok(0);
        }
    };

    let delivered_at = Timestamp::now();
    let headers = export_headers(
        &config.secret,
        &body,
        shard_id,
        first_seq,
        last_seq,
        delivered_at,
    );
    let batch = AuditBatch {
        shard: shard_id,
        first_seq,
        last_seq,
        records: &claim.records,
        body: &body,
        headers: &headers,
    };

    // Bound the embedder-supplied call by the claim's own lease (issue #953).
    // This closes two failures:
    //
    //   * A sink slower than the lease livelocks. The next tick's claim
    //     supersedes it before its 2xx lands. The epoch guard refuses that
    //     acknowledgement. The cursor never advances while the sink receives
    //     the same batch forever.
    //   * `fire_due_audit_exports` is awaited inline in
    //     `enforce_timeouts_once`. So an un-timed `await` on embedder code
    //     would wedge the shared scanner, and every resident sequenced after
    //     it, for as long as the sink hangs.
    //
    // A timeout is classified exactly like any other transport failure: the
    // cursor is held and the batch is retried. Never a loss.
    let attempt = deliver_within_lease(config, &batch, claim.lease_until).await;

    let attempt = fence_against_sink_swap(
        attempt,
        config_arc,
        read_global_audit_export_config().as_ref(),
    );

    let outcome = classify_export_outcome(
        &attempt,
        last_seq,
        claim.consecutive_failures,
        &config.backoff,
        Timestamp::now(),
    );

    let applied = apply_outcome(
        conn,
        shard_id,
        claim.claim_epoch,
        &outcome,
        Timestamp::now(),
    )
    .await?;

    let delivered = match &outcome {
        ExportOutcome::Advance { .. } if applied => {
            let count = claim.records.len();
            metrics
                .record_audit_exported(u16::try_from(shard_id).unwrap_or(u16::MAX), count as u64);
            count
        }
        ExportOutcome::Advance { .. } => {
            // The guarded write did not apply: this attempt's lease expired
            // and a fresher claim owns the shard, or a redrive bumped the
            // epoch. The batch was delivered (the receiver dedupes on
            // `(shard, seq)`) but this attempt must not move the cursor.
            tracing::warn!(
                shard = shard_id,
                claim_epoch = claim.claim_epoch,
                "audit export batch was acknowledged by the sink but its claim had \
                 already been superseded; the cursor was not advanced and the batch \
                 will be re-delivered (at-least-once)"
            );
            0
        }
        ExportOutcome::Backoff {
            last_status,
            last_error,
            consecutive_failures,
            ..
        } => {
            tracing::warn!(
                shard = shard_id,
                status = ?last_status,
                error = ?last_error,
                consecutive_failures,
                "audit export delivery failed; cursor held at its current position"
            );
            0
        }
    };

    emit_lag_and_observed(conn, shard_id, metrics).await;
    Ok(delivered)
}

/// Emit `harvest.audit.export_lag` and `harvest.audit.export_observed` for
/// one shard, best-effort.
///
/// **Always records `export_observed`, success or failure** (issue #1268).
/// Before this, a failed cursor read or lag query returned silently, and
/// `export_lag` simply kept its last value — commonly `0`, the caught-up
/// reading. Prometheus then saw neither a high value nor an absent series
/// while the shard went unexported: the two alerts the feature documents
/// both stayed quiet. `export_observed` going to `0` is the signal a rule can
/// alert on instead.
///
/// `export_lag` itself is untouched on failure, deliberately. A fabricated
/// reading would conflate "behind" with "unreadable". The stale value is
/// left exactly as before, and `export_observed` is the availability signal.
#[cfg(feature = "db")]
pub(super) async fn emit_lag_and_observed(
    conn: &mut diesel_async::AsyncPgConnection,
    shard_id: i32,
    metrics: &(dyn crate::telemetry::MetricsRecorder + Send + Sync),
) {
    use diesel::prelude::*;
    use diesel_async::RunQueryDsl;

    use crate::schema::harvest_audit_export_cursor::dsl as cur;

    let shard_u16 = u16::try_from(shard_id).unwrap_or(u16::MAX);

    let acked: Result<Option<i64>, _> = cur::harvest_audit_export_cursor
        .find(shard_id)
        .select(cur::last_acked_seq)
        .first(conn)
        .await
        .optional();
    let Ok(Some(acked)) = acked else {
        metrics.record_audit_export_observed(shard_u16, false);
        return;
    };

    match export_lag_seconds(conn, acked, Timestamp::now()).await {
        Ok(lag) => {
            metrics.record_audit_export_observed(shard_u16, true);
            metrics.record_audit_export_lag(shard_u16, lag);
        }
        Err(_) => metrics.record_audit_export_observed(shard_u16, false),
    }
}

/// Export due audit batches across every assigned shard.
///
/// Follows the established scanner pattern: called from
/// [`crate::timeout::enforce_timeouts_once`] on the existing
/// `spawn_timeout_checker` poll interval — no new background task is spawned
/// (AC3). Mirrors
/// [`crate::completion_callback::fire_due_completion_deliveries`]'s per-shard
/// fan-out, because audit rows live on the shard whose database recorded
/// them, and a single-connection scan would never see the others.
///
/// Returns `Ok(0)` **before any query** when no audit sink is configured (AC8).
/// It emits no metric, unless a sink was removed after it was enabled. Then it
/// reports each shard unobserved (issue #1506).
///
/// # Connection handling
///
/// `conn` is used **only** for the unsharded fallback. When a `sharded_pool` is
/// present, every assigned shard — including a lone one — is exported through
/// that shard's own pool, acquired under [`SHARD_ACQUIRE_BOUND`].
///
/// No inference that a single `shard_assignments` entry means `conn` belongs
/// to it. This is a `pub` primitive an embedder may drive by hand. Nothing
/// here can verify which database `conn` points at. A wrong guess stamps one
/// shard's audit rows under another shard's key. That silently corrupts the
/// `(shard, seq)` identity the whole feature rests on.
/// Acquiring the exact pool can at worst skip a shard, loudly. See the comment
/// in the match arm for the full reasoning and its cost.
///
/// # Claim-scan index (issue #1667)
///
/// On the unsharded fallback this primitive never builds the claim-scan index.
/// Each call reads the index catalog once, and logs the build statement hourly
/// while the index is missing. The caller sets the cost with its call cadence.
/// The dedicated export task throttles the same probe and builds the index.
///
/// # Errors
/// Returns `HarvestError` if a database query fails. A sink's transport
/// failure is never an `Err` here — it is captured as a [`SinkAttempt`] and
/// classified into a backoff write.
#[cfg(feature = "db")]
pub async fn fire_due_audit_exports(
    conn: &mut diesel_async::AsyncPgConnection,
    sharded_pool: &Option<crate::shard::ShardedDbPool>,
    shard_assignments: &[crate::types::ShardId],
    metrics: &(dyn crate::telemetry::MetricsRecorder + Send + Sync),
) -> crate::error::HarvestResult<usize> {
    let Some(config) = read_global_audit_export_config() else {
        // Issue #1506: report a disabled export instead of freezing the gauges.
        if export_disabled_after_enable() {
            let pool_default = sharded_pool.as_ref().map(|sp| sp.default_shard().as_i32());
            for shard in disabled_tick_shards(pool_default, shard_assignments) {
                report_export_disabled(metrics, u16::try_from(shard).unwrap_or(u16::MAX));
            }
        }
        return Ok(0);
    };

    let mut total = 0usize;

    match sharded_pool {
        Some(sp) if !shard_assignments.is_empty() => {
            // EVERY shard is exported through its own pool, including a single
            // assignment. An earlier revision reused the caller's `conn` when
            // `shard_assignments.len() == 1`. It inferred from that alone that
            // `conn` belonged to the named shard (issue #953).
            //
            // The inference is not sound for a `pub` primitive. Take a caller
            // that hands over a default-pool connection with a single
            // NON-default assignment, which `enforce_timeouts_once` cannot
            // detect. Its rows would be stamped in the default database under
            // another shard's key, with a cursor created there under that key.
            // The real shard would stay unexported. The receiver would dedupe
            // the mislabelled records against the true shard's sequence stream.
            //
            // That is silent cross-shard corruption of the very `(shard, seq)`
            // identity this feature exists to guarantee. Acquiring the exact
            // pool can at worst SKIP a shard, loudly and recoverably. For an
            // audit exporter a visible skip beats invisible corruption, so the
            // inference is gone.
            //
            // The cost is that a shard pool sized 1 cannot export while the
            // scanner holds its only connection. Every other per-shard
            // resident of this loop has the same limit, #605's delivery
            // included. So such a pool is not a supported configuration. The
            // skip is logged with that cause, and
            // autumn-foundation/autumn-harvest#1269 removes the constraint
            // outright by giving export its own task.
            for shard in shard_assignments {
                // A shard the scanner cannot reach is unobserved, not merely
                // silent (issue #1268). Every `continue` below must mark it
                // so before moving on. Otherwise `export_lag` is the only
                // signal left, and it just keeps its stale reading.
                let shard_u16 = u16::try_from(shard.as_i32()).unwrap_or(u16::MAX);
                let Some(pool) = sp.exact_pool_for(*shard).cloned() else {
                    metrics.record_audit_export_observed(shard_u16, false);
                    continue;
                };
                // Bounded, never a bare `pool.get()` — see `SHARD_ACQUIRE_BOUND`.
                let mut shard_conn =
                    match crate::replication::fenced_get_within(&pool, SHARD_ACQUIRE_BOUND).await {
                        Ok(Ok(c)) => c,
                        Ok(Err(e)) => {
                            tracing::error!(
                                "[audit_export] failed to get connection to shard {shard:?}: {e:?}"
                            );
                            metrics.record_audit_export_observed(shard_u16, false);
                            continue;
                        }
                        Err(_elapsed) => {
                            tracing::error!(
                                shard = shard.as_i32(),
                                bound = ?SHARD_ACQUIRE_BOUND,
                                "[audit_export] timed out acquiring a connection for this shard; \
                                 skipping it for one tick. If this repeats, the shard's pool is \
                                 saturated or too small: the scanner already holds one connection \
                                 from it, so a max_size of 1 can never yield a second"
                            );
                            metrics.record_audit_export_observed(shard_u16, false);
                            continue;
                        }
                    };
                // One shard's failure must never stop the others. An
                // unreachable shard is an availability problem. Silently
                // skipping every *later* shard's export would be a compliance
                // problem.
                match export_once_on_conn(&mut shard_conn, &config, shard.as_i32(), metrics).await {
                    Ok(n) => total += n,
                    Err(e) => {
                        tracing::error!(
                            shard = shard.as_i32(),
                            error = %e,
                            "[audit_export] shard export failed"
                        );
                        // `export_once_on_conn` returned before it could emit
                        // either gauge for this tick (issue #1268).
                        metrics.record_audit_export_observed(shard_u16, false);
                    }
                }
            }
        }
        _ => {
            // Unsharded deployment, or a pool with no assignments. Label the
            // records with the pool's own default shard, not a hardcoded `0`
            // (issue #953). Take a sharded pool whose default is not 0. It
            // would otherwise write a cursor row keyed `0` into that shard's
            // database. A worker assigned to that shard keeps the
            // correctly-keyed cursor beside it. Two independent counters would
            // then stamp `export_seq` on the same rows from different bases.
            // That breaks per-shard density and the receiver's contiguity
            // check.
            let shard = sharded_pool
                .as_ref()
                .map_or(0, |sp| sp.default_shard().as_i32());
            // Logged and swallowed for the same reason as the sharded arm
            // above. `fire_due_audit_exports` is one resident of
            // `enforce_timeouts_once`. A transient audit-export database
            // error must not abort the timeout/SLA/session residents
            // sequenced after it.
            match export_once_on_conn(conn, &config, shard, metrics).await {
                Ok(n) => total += n,
                Err(e) => {
                    tracing::error!(
                        shard,
                        error = %e,
                        "[audit_export] export failed on the default shard"
                    );
                    // See the sharded arm above (issue #1268): a propagated
                    // error means neither gauge was emitted this tick.
                    metrics.record_audit_export_observed(
                        u16::try_from(shard).unwrap_or(u16::MAX),
                        false,
                    );
                }
            }
        }
    }

    Ok(total)
}
