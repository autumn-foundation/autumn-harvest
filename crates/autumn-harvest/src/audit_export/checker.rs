//! The dedicated per-shard export task (issue #1269).

#[cfg(feature = "db")]
use super::apply::apply_outcome;
#[cfg(feature = "db")]
use super::claim::ensure_cursor_row;
use super::decisions::ExportOutcome;
use super::decisions::classify_export_outcome;
#[cfg(feature = "db")]
use super::deliver::deliver_within_lease;
#[cfg(feature = "db")]
use super::deliver::fence_against_sink_swap;
#[cfg(feature = "db")]
use super::index::spawn_unexported_index_build_if_due;
#[cfg(feature = "db")]
use super::index::until_cancelled;
use super::runtime_config::ACK_QUERY_BOUND;
use super::runtime_config::AuditExportRuntimeConfig;
use super::runtime_config::SHARD_ACQUIRE_BOUND;
use super::runtime_config::read_global_audit_export_config;
#[cfg(feature = "db")]
use super::runtime_config::report_export_disabled;
#[cfg(feature = "db")]
use super::runtime_config::split_reserve;
#[cfg(feature = "db")]
use super::scanner::emit_lag_and_observed;
use super::sink::AuditBatch;
use super::sink::SinkAttempt;
use super::wire::export_headers;
use super::wire::serialize_batch;
use jiff::Timestamp;

/// Acquire one shard's connection, bounded, for the dedicated export task.
///
/// `bound` is normally [`SHARD_ACQUIRE_BOUND`], but the post-delivery
/// reacquire passes a narrower, lease-derived bound instead (PR #1520). See
/// [`split_reserve`].
///
/// A connection-acquisition failure or timeout is logged and marks the
/// shard unobserved, then returns `None`. It is not a database error, so
/// the caller never turns it into an `Err`.
#[cfg(feature = "db")]
async fn acquire_shard_conn_for_export(
    pool: &crate::worker::DbPool,
    shard_id: i32,
    shard_u16: u16,
    metrics: &(dyn crate::telemetry::MetricsRecorder + Send + Sync),
    bound: std::time::Duration,
) -> Option<crate::replication::FencedConn> {
    // Bounded, never a bare `pool.get()` — see `SHARD_ACQUIRE_BOUND`. Under
    // the tick's fence the wait stays below a bump's lock timeout, and a
    // failed checkout drops the guards (issue #1823).
    let checkout = crate::replication::fenced_get_within(pool, bound).await;
    match checkout {
        Ok(Ok(conn)) => Some(conn),
        Ok(Err(error)) => {
            tracing::error!(
                shard = shard_id,
                error = %error,
                "[audit_export] failed to acquire a connection for the export tick"
            );
            metrics.record_audit_export_observed(shard_u16, false);
            None
        }
        Err(_elapsed) => {
            tracing::error!(
                shard = shard_id,
                bound = ?bound,
                "[audit_export] timed out acquiring a connection for the export tick; \
                 skipping it for one cycle"
            );
            metrics.record_audit_export_observed(shard_u16, false);
            None
        }
    }
}

/// Export one shard's due batch, acquiring connections from `pool` rather
/// than holding one across the whole call.
///
/// [`export_once_on_conn`](super::scanner::export_once_on_conn) holds its caller's connection from the claim
/// through the acknowledgement, network delivery included. That is fine
/// when the caller already owns the connection for other reasons — an
/// embedder driving [`fire_due_audit_exports`](super::fire_due_audit_exports) by hand.
///
/// It is wrong for [`spawn_audit_export_checker_for_shard`]'s own dedicated
/// task (PR #1520). On a `max_size(1)` shard pool, holding the connection for
/// the whole delivery would block every other user of that pool. The timeout
/// checker is one of them, for up to the claim lease. That is exactly the
/// coupling issue #1269 exists to remove.
///
/// This checks a connection out for the claim transaction, then releases it
/// before the network call. It checks one out again — not necessarily the
/// same physical connection — for the acknowledgement transaction. No
/// connection is held during delivery at all.
///
/// The delivery deadline reserves `SHARD_ACQUIRE_BOUND` plus
/// `ACK_QUERY_BOUND` off the lease, capped at half the configured lease.
/// Both the reserve and its cap come from PR #1520.
///
/// The reserve covers the second checkout and the acknowledgement query it
/// runs. Both steps are bounded, but bounded is not free. A successful
/// delivery finishing right at `lease_until` would otherwise leave no time
/// for either step. A fresher claim could then reclaim the shard. The cap
/// also keeps a configured lease as short as one second from losing its
/// entire delivery window to a fixed reserve.
///
/// [`split_reserve`] splits that same reserve between the two steps, so a
/// capped reserve shrinks both bounds together (PR #1520). Reacquiring under
/// the fixed, uncapped `SHARD_ACQUIRE_BOUND` regardless of the cap could let
/// the checkout alone consume a reserve meant to cover both steps.
///
/// `cancel` races the delivery wait, never the claim or the acknowledgement
/// (PR #1520). A shutdown mid-delivery abandons the wait and leaves the
/// claim exactly where it was, for the next attempt to redeliver. It never
/// blocks the caller's shutdown for up to the full lease.
///
/// `config_arc` is a snapshot the caller already read, not re-read here
/// (PR #1520). The caller uses that same snapshot to decide the registered
/// liveness interval. A second, separate read inside this function could
/// observe a runtime swap the caller's read missed. That would register this
/// tick's own tolerance against a lease it is not actually using.
///
/// `fence_against_sink_swap` reads the global fresh, deliberately, and runs
/// immediately before the acknowledgement write, not right after delivery
/// (PR #1520). A swap could otherwise land during the reacquire wait between
/// the two, after an earlier fence check but before a stale `Advance` outcome
/// commits.
///
/// Returns `Ok(0)` before any query when no sink is configured (AC8). It
/// reports the shard unobserved if a sink was removed after it was enabled
/// (issue #1506).
///
/// # Errors
/// Returns `HarvestError` on a genuine database failure inside a claimed
/// transaction. A sink transport failure, and a connection-acquisition
/// failure, are never an `Err` here — see [`fire_due_audit_exports`](super::fire_due_audit_exports).
#[cfg(feature = "db")]
#[allow(clippy::too_many_lines)] // claim + release + deliver + reacquire + apply is one unit
async fn export_once_via_pool(
    pool: &crate::worker::DbPool,
    shard_id: i32,
    fence_key: crate::types::ShardId,
    metrics: &(dyn crate::telemetry::MetricsRecorder + Send + Sync),
    cancel: &tokio_util::sync::CancellationToken,
    config_arc: Option<std::sync::Arc<AuditExportRuntimeConfig>>,
    index_build_dsn: Option<&str>,
) -> crate::error::HarvestResult<usize> {
    let shard_u16 = u16::try_from(shard_id).unwrap_or(u16::MAX);
    let Some(config_arc) = config_arc else {
        // Issue #1506: report a disabled export instead of freezing the gauges.
        report_export_disabled(metrics, shard_u16);
        return Ok(0);
    };
    let config = config_arc.as_ref();

    let Some(mut conn) =
        acquire_shard_conn_for_export(pool, shard_id, shard_u16, metrics, SHARD_ACQUIRE_BOUND)
            .await
    else {
        return Ok(0);
    };
    // The pre-build probes race shutdown. A stalled catalog read must not hold
    // the checker, and the claim phase below observes the same token.
    let _ = until_cancelled(
        cancel,
        spawn_unexported_index_build_if_due(
            &mut conn,
            shard_id,
            pool,
            fence_key,
            index_build_dsn,
            cancel,
        ),
    )
    .await;
    // Raced against `cancel` (PR #1520). `claim_shard`'s locked read can wait
    // indefinitely behind another session holding the cursor row. A bare await
    // here would then block graceful shutdown for as long as that lock is held.
    // That is exactly the failure mode the delivery wait below is raced
    // against. Nothing has been claimed yet at this point. Abandoning the wait
    // leaves no state to clean up: the next tick's `claim_shard` retries the
    // same locked row from scratch.
    let claim = tokio::select! {
        result = async {
            ensure_cursor_row(&mut conn, shard_id).await?;
            let now = Timestamp::now();
            config.claim(&mut conn, shard_id, now).await
        } => result?,
        () = cancel.cancelled() => {
            tracing::warn!(
                shard = shard_id,
                "[audit_export] shutdown requested while claiming a batch; discarding \
                 the connection and abandoning the wait for the next attempt to retry"
            );
            // `claim_shard` runs inside its own Diesel transaction (PR #1520).
            // Dropping this future mid-flight sends no ROLLBACK. Silently
            // returning `conn` to the pool could then hand the next checkout a
            // connection still holding an open transaction and the cursor row's
            // lock. `Object::take` detaches it from the pool instead of
            // recycling it. Dropping the raw connection then closes the socket,
            // and Postgres rolls back whatever that session still had open.
            drop(deadpool::managed::Object::take(conn.into_pooled()));
            return Ok(0);
        }
    };
    let Some(claim) = claim else {
        // Nothing claimed, but the lag gauge must still be emitted (issue
        // #1268). An operator's "is export keeping up?" signal has to stay
        // live exactly when deliveries are NOT happening.
        emit_lag_and_observed(&mut conn, shard_id, metrics).await;
        return Ok(0);
    };
    // Released before any network I/O -- the whole point of this function.
    drop(conn);

    let first_seq = claim.records.first().map_or(0, |r| r.seq);
    let last_seq = claim.records.last().map_or(0, |r| r.seq);

    let body = match serialize_batch(&claim.records) {
        Ok(body) => body,
        Err(error) => {
            // The claimed batch cannot be serialized. Hold the cursor AND write
            // a real backoff, mirroring `export_once_on_conn`'s own handling of
            // this case.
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
            let Some(mut conn) = acquire_shard_conn_for_export(
                pool,
                shard_id,
                shard_u16,
                metrics,
                SHARD_ACQUIRE_BOUND,
            )
            .await
            else {
                return Ok(0);
            };
            apply_outcome(&mut conn, shard_id, claim.claim_epoch, &outcome, now).await?;
            emit_lag_and_observed(&mut conn, shard_id, metrics).await;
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

    // The delivery deadline reserves `SHARD_ACQUIRE_BOUND` plus
    // `ACK_QUERY_BOUND` off the end of the lease. That covers the
    // post-delivery reacquire-and-acknowledge step below (PR #1520).
    // Without a reserve, a sink finishing near `lease_until` could leave that
    // step to run PAST the lease.
    //
    // A second exporter would then see the lease already expired. It would
    // reclaim the shard and bump `claim_epoch`. This attempt's
    // `apply_outcome` below would be guarded out even though the batch was
    // genuinely delivered. Under sustained near-lease latency that repeats
    // forever: delivered, but never acknowledged.
    //
    // The reserve is capped at half the configured lease (PR #1520). A
    // builder-configured lease can be as short as one second. Subtracting the
    // full, fixed reserve from a lease that short leaves no delivery window at
    // all. Every batch would then time out immediately and back off forever.
    // Capping the reserve instead shrinks the delivery window and the
    // reacquire-and-acknowledge window together on a short lease. A short lease
    // then always keeps some genuine delivery time.
    let reserve = (SHARD_ACQUIRE_BOUND + ACK_QUERY_BOUND).min(config.lease / 2);
    let delivery_deadline = claim.lease_until
        - jiff::SignedDuration::try_from(reserve).unwrap_or(jiff::SignedDuration::ZERO);

    // The reserve is split between the reacquire below and the
    // acknowledgement query that follows it (PR #1520). The split keeps their
    // uncapped proportion. A capped `reserve` can be smaller than the fixed
    // `SHARD_ACQUIRE_BOUND`.
    // Reacquiring under that fixed bound regardless could let the checkout
    // alone consume the whole capped reserve, leaving the acknowledgement
    // no margin at all. See [`split_reserve`].
    let (checkout_bound, ack_bound) = split_reserve(reserve);

    // No connection held during this await. A timeout is classified exactly
    // like any other transport failure: the cursor is held and the batch is
    // retried. Never a loss.
    //
    // Raced against `cancel` (PR #1520). A bare await here does not return
    // until the sink finishes or the delivery deadline elapses. Both worker
    // shutdown paths join every export task's handle. An in-flight delivery
    // could otherwise hold up a graceful shutdown for the whole lease. That is
    // 60s by default, longer if configured -- well past a typical deployment's
    // termination grace period.
    //
    // Cancellation drops the delivery future without recording an outcome.
    // The claim's cursor and lease are untouched. The batch is safely
    // redelivered once this shard's lease expires or the process restarts.
    let attempt = tokio::select! {
        attempt = deliver_within_lease(config, &batch, delivery_deadline) => attempt,
        () = cancel.cancelled() => {
            tracing::warn!(
                shard = shard_id,
                "[audit_export] shutdown requested mid-delivery; abandoning the wait \
                 and leaving the claim for the next attempt to redeliver"
            );
            return Ok(0);
        }
    };
    // Reacquired under `checkout_bound`, the reserve's own share for this
    // step (PR #1520). The fixed `SHARD_ACQUIRE_BOUND` above is for the claim
    // checkout only.
    let Some(mut conn) =
        acquire_shard_conn_for_export(pool, shard_id, shard_u16, metrics, checkout_bound).await
    else {
        // The batch was delivered (or the attempt failed) but the outcome
        // cannot be recorded this tick. At-least-once: the next tick that
        // can reach this shard re-claims and re-attempts, so nothing is
        // silently lost either way.
        return Ok(0);
    };

    // Fenced and classified here, immediately before the acknowledgement
    // write below, not right after delivery (PR #1520). A sink swap landing
    // during the reacquire wait just above must still be caught before a
    // stale `Advance` outcome can commit. Fencing any earlier would miss
    // exactly that swap.
    //
    // A swap landing during the acknowledgement write itself, after this
    // comparison, is not caught (PR #1520). Closing that too means holding this
    // read across the `apply_outcome` await below, so no writer can land in
    // between.
    //
    // `GLOBAL_AUDIT_EXPORT_CONFIG` is a `std::sync::RwLock`. Its read guard
    // is not `Send`, confirmed by `cargo test`, not assumed. It cannot
    // survive an await point inside a spawned, `Send`-bound task. Closing
    // the gap for real needs an async-aware lock, across every reader and
    // writer of the global -- a wider change than this fix.
    //
    // The residual window is bounded by `ack_bound`. It also requires a
    // second runtime's `build()` to land inside that window. That only
    // happens at process startup or an embedder's own rebuild, never on a
    // request path.
    let attempt = fence_against_sink_swap(
        attempt,
        &config_arc,
        read_global_audit_export_config().as_ref(),
    );
    let outcome = classify_export_outcome(
        &attempt,
        last_seq,
        claim.consecutive_failures,
        &config.backoff,
        Timestamp::now(),
    );

    // Bounded by `ack_bound`, the reserve's own share for this query
    // (PR #1520). A timeout here is treated exactly like the failed-reacquire
    // case above: the outcome cannot be recorded this tick, but nothing is
    // lost.
    let applied = match tokio::time::timeout(
        ack_bound,
        apply_outcome(
            &mut conn,
            shard_id,
            claim.claim_epoch,
            &outcome,
            Timestamp::now(),
        ),
    )
    .await
    {
        Ok(result) => result?,
        Err(_elapsed) => {
            tracing::error!(
                shard = shard_id,
                bound = ?ack_bound,
                "[audit_export] timed out acknowledging an export batch; the next tick \
                 will redeliver it"
            );
            // The shard must not still look observed after this (PR #1520).
            // Without it, `export_observed` keeps its last-good value. The
            // cursor then stalls silently behind repeated acknowledgement
            // timeouts.
            //
            // Recorded directly, not via `emit_lag_and_observed` (PR #1520).
            // That helper's own success path reports `true` whenever it can
            // read the cursor row, which it almost always can. This
            // acknowledgement is genuinely indeterminate: the write may have
            // landed on the database side after the client gave up waiting.
            // `false` is the only honest reading here, not whatever the row
            // happens to show right now.
            metrics.record_audit_export_observed(shard_u16, false);
            // Discarded, not returned to the pool (PR #1520). This mirrors the
            // claim-cancellation fix above. Dropping this future does not
            // cancel the already-dispatched `UPDATE`. A connection stuck behind
            // a locked row would otherwise be recycled anyway. Every later user
            // of a size-one shard pool would then queue behind that same
            // blocked statement.
            drop(deadpool::managed::Object::take(conn.into_pooled()));
            return Ok(0);
        }
    };

    let delivered = match &outcome {
        ExportOutcome::Advance { .. } if applied => {
            let count = claim.records.len();
            metrics.record_audit_exported(shard_u16, count as u64);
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

    emit_lag_and_observed(&mut conn, shard_id, metrics).await;
    Ok(delivered)
}

/// Spawn a dedicated background task that exports one shard's due audit
/// batches on its own cadence (issue #1269).
///
/// [`fire_due_audit_exports`](super::fire_due_audit_exports) used to run inline inside
/// `crate::timeout::enforce_timeouts_once`, sharing that loop's connection
/// and cadence. A slow or unresponsive sink then delayed every other
/// resident of that loop. Timeout enforcement, SLA checks, and session
/// cleanup all waited, for up to one claim lease. Worse, on a shard pool
/// sized for one connection, the export call's own connection request
/// competed with the checker's already-held connection. It could never
/// succeed.
///
/// This task owns its connection lifecycle end to end, through
/// [`export_once_via_pool`]. It never runs nested inside another resident's
/// checkout. That nesting is what made the old failure permanent: the
/// checker always held the pool's only connection when it tried to claim a
/// second one. Every single tick failed the same way, forever.
///
/// A `max_size(1)` shard pool now works, in the sense that matters. This
/// task never holds a connection across a network call. It never blocks
/// the timeout checker, or anything else sharing the pool, for the
/// duration of a delivery. Export is no longer permanently wedged, and a
/// slow sink no longer starves its neighbors on a one-connection pool
/// either.
///
/// Registers under [`crate::scanner_health::Scanner::AuditExport`], so a
/// wedged export task is visible to `scanner_liveness`, exactly like the
/// timeout checker and the poison-pill reclaimer.
///
/// The registered interval accounts for the configured export lease, not
/// just the poll interval (PR #1520). A single tick can legitimately run as
/// long as the lease allows. A bare poll-interval threshold would flag a
/// healthy, still-within-lease delivery as `Stale` or `Wedged`. It is
/// re-checked every tick and re-registered on an actual change (PR #1520).
/// So a later runtime that publishes a longer lease is picked up without a
/// restart of this task.
///
/// The three stages are summed, not maxed (PR #1520). One tick sleeps for
/// `interval`. It then may spend up to `SHARD_ACQUIRE_BOUND` acquiring its
/// initial connection. Only then does the lease-bounded
/// claim/delivery/acknowledge cycle start. These are three sequential stages,
/// not alternatives, so their worst cases add. The prior formula registered
/// only `interval.max(lease)`. That understated the true worst case by up to
/// `SHARD_ACQUIRE_BOUND`, plus whichever of `interval` or `lease` was not the
/// max. `scanner_liveness` grants `2 x` the registered interval before paging.
/// That grace could then be shorter than one legitimately slow tick.
///
/// Pass `shard` to attribute this instance to one shard in the liveness
/// snapshot, mirroring
/// [`crate::timeout::spawn_timeout_checker_for_shard`]. `sharded_pool`
/// resolves the shard actually stamped on exported records when `shard` is
/// `None` (the unsharded fallback). This is the same rule
/// [`fire_due_audit_exports`](super::fire_due_audit_exports) applies in its own unsharded arm.
///
/// `index_build_dsn` is the database URL of this shard (issue #1667). The
/// task opens one dedicated connection to it for the claim-scan index build,
/// so no pooled connection is held for the build. The worker passes the
/// shard's notification URL, which reaches the same database. With `None`
/// the task never builds the index and logs [`UNEXPORTED_INDEX_DDL`](super::UNEXPORTED_INDEX_DDL) for an
/// operator instead. See [`ensure_unexported_index`](super::ensure_unexported_index).
/// The worst-case wall-clock span of one audit-export checker tick.
///
/// See [`spawn_audit_export_checker_for_shard`]'s doc comment for why the
/// three stages sum rather than max. Saturating throughout: a
/// pathological configuration degrades instead of overflowing.
#[cfg(feature = "db")]
pub(super) fn audit_export_liveness_interval(
    interval: std::time::Duration,
    config: Option<&AuditExportRuntimeConfig>,
) -> std::time::Duration {
    config.map_or(interval, |config| {
        interval
            .saturating_add(SHARD_ACQUIRE_BOUND)
            .saturating_add(config.lease)
    })
}

#[must_use]
#[cfg(feature = "db")]
pub fn spawn_audit_export_checker_for_shard(
    pool: crate::worker::DbPool,
    cancel: tokio_util::sync::CancellationToken,
    interval: std::time::Duration,
    telemetry: std::sync::Arc<crate::telemetry::TelemetryConfig>,
    shard: Option<crate::types::ShardId>,
    sharded_pool: Option<&crate::shard::ShardedDbPool>,
    index_build_dsn: Option<String>,
) -> tokio::task::JoinHandle<()> {
    spawn_audit_export_checker_for_shard_with_ledger(
        pool,
        cancel,
        interval,
        telemetry,
        shard,
        sharded_pool,
        index_build_dsn,
        None,
    )
}

/// [`spawn_audit_export_checker_for_shard`], and also stream the write
/// ledger of `write_ledger` on the same shard (issue #3074).
///
/// The ledger stream runs in the same resident, after the audit pass and
/// under the same fence. It has its own cursor, its own seq and its own
/// chain, so it never touches an audit row. With no export in
/// `write_ledger`, the task sends no ledger SQL.
#[must_use]
#[cfg(feature = "db")]
#[expect(
    clippy::too_many_arguments,
    reason = "the audit checker arguments, plus the ledger config"
)]
#[allow(clippy::too_many_lines)] // the audit loop, plus one ledger pass
pub fn spawn_audit_export_checker_for_shard_with_ledger(
    pool: crate::worker::DbPool,
    cancel: tokio_util::sync::CancellationToken,
    interval: std::time::Duration,
    telemetry: std::sync::Arc<crate::telemetry::TelemetryConfig>,
    shard: Option<crate::types::ShardId>,
    sharded_pool: Option<&crate::shard::ShardedDbPool>,
    index_build_dsn: Option<String>,
    write_ledger: Option<std::sync::Arc<crate::write_ledger::WriteLedgerConfig>>,
) -> tokio::task::JoinHandle<()> {
    // The ledger pass adds its own lease to the worst tick.
    let ledger_lease = write_ledger
        .as_deref()
        .and_then(crate::write_ledger::WriteLedgerConfig::export)
        .map_or(std::time::Duration::ZERO, |export| {
            export.lease().saturating_add(SHARD_ACQUIRE_BOUND)
        });
    // See this function's doc comment: the registered threshold must cover
    // the worst legitimate tick, not just the poll cadence.
    let mut registered_interval =
        audit_export_liveness_interval(interval, read_global_audit_export_config().as_deref())
            .saturating_add(ledger_lease);
    // Issue #797: declare the loop before its first iteration so the
    // `scanner_liveness` check expects it and grants it boot grace.
    let mut owner = crate::scanner_health::register_scanner_for_shard(
        &*telemetry.metrics,
        crate::scanner_health::Scanner::AuditExport,
        registered_interval,
        shard,
    );
    let shard_id = shard.map_or_else(
        || sharded_pool.map_or(0, |sp| sp.default_shard().as_i32()),
        crate::types::ShardId::as_i32,
    );
    let shard_u16 = u16::try_from(shard_id).unwrap_or(u16::MAX);
    tokio::spawn(async move {
        loop {
            tokio::select! {
                () = cancel.cancelled() => break,
                () = tokio::time::sleep(interval) => {}
            }
            // A held shard gets no write until the resolver releases it (issue #1823).
            // The loop is still alive, so it still ticks.
            if crate::replication::shard_writes_held(shard) {
                crate::scanner_health::record_scanner_tick(&*telemetry.metrics, owner);
                continue;
            }

            // Read the config ONCE. Use this same snapshot for both the
            // registration decision below and the tick itself (PR #1520).
            // Two independent reads could observe different configs across a
            // mid-tick runtime swap. That registers this tick's tolerance
            // against a lease it is not actually using.
            let config_snapshot = read_global_audit_export_config();

            // The registered threshold must track the CURRENTLY configured
            // lease, not just the one in effect at spawn time (PR #1520). A
            // second runtime can publish a longer lease at any point
            // (`fence_against_sink_swap`'s doc comment). A stale, too-tight
            // threshold would misclassify a healthy delivery under the new
            // lease as `Stale` or `Wedged`. The check is cheap. It re-registers
            // only on an actual change.
            let desired_interval =
                audit_export_liveness_interval(interval, config_snapshot.as_deref())
                    .saturating_add(ledger_lease);
            if desired_interval != registered_interval {
                crate::scanner_health::deregister_scanner(owner);
                owner = crate::scanner_health::register_scanner_for_shard(
                    &*telemetry.metrics,
                    crate::scanner_health::Scanner::AuditExport,
                    desired_interval,
                    shard,
                );
                registered_interval = desired_interval;
            }

            // Issue #1823: the tick claims and moves the export cursor, so
            // it holds a fence barrier on its shard and every pinned shard
            // colocated there. A fenced process skips the tick. A lost
            // barrier stops it before its next write.
            let fence_key = shard.unwrap_or(crate::types::ShardId::UNENCODED);
            let fence = match crate::replication::begin_fenced_group(&pool, fence_key).await {
                Ok(guards) => guards,
                Err(error) => {
                    tracing::warn!(
                        shard = shard_id,
                        error = %error,
                        "[audit_export] tick skipped: this process is fenced"
                    );
                    crate::scanner_health::record_scanner_tick(&*telemetry.metrics, owner);
                    continue;
                }
            };
            let exported = crate::replication::run_fenced_pass(
                &fence,
                Box::pin(async {
                    let audit = export_once_via_pool(
                        &pool,
                        shard_id,
                        fence_key,
                        &*telemetry.metrics,
                        &cancel,
                        config_snapshot,
                        index_build_dsn.as_deref(),
                    )
                    .await;
                    // The ledger pass runs whatever the audit pass did, so
                    // one stream never stalls the other.
                    let ledger = write_ledger
                        .as_deref()
                        .and_then(crate::write_ledger::WriteLedgerConfig::export);
                    if let Some(export) = ledger
                        && let Err(error) = crate::write_ledger::export_once_via_pool(
                            &pool, export, shard_id, &cancel,
                        )
                        .await
                    {
                        tracing::error!(
                            shard = shard_id,
                            error = %error,
                            "[write_ledger] scheduled export tick failed"
                        );
                    }
                    audit
                }),
            )
            .await
            .and_then(|done| done);
            drop(fence);
            if let Err(error) = exported {
                tracing::error!(
                    shard = shard_id,
                    error = %error,
                    "[audit_export] scheduled export tick failed"
                );
                telemetry
                    .metrics
                    .record_audit_export_observed(shard_u16, false);
            }

            // Issue #797: unconditional end-of-iteration liveness tick, same
            // as every other spawned scanner loop.
            crate::scanner_health::record_scanner_tick(&*telemetry.metrics, owner);
            if cancel.is_cancelled() {
                break;
            }
        }
        // Issue #797: a graceful stop retires this loop from the expected
        // scanner set. A panic unwinds past this point, so a panicked loop
        // stays registered and correctly ages into `Wedged`.
        crate::scanner_health::deregister_scanner(owner);
    })
}
