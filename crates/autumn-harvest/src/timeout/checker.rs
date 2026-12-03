//! The background timeout checker tasks.

use super::DEFAULT_TIMEOUT_SCAN_BATCH_SIZE;
use super::locks::TaskScan;
use super::pass::enforce_timeouts_once_on_conn_shard;
use super::pass::scan_metric_shards;
use super::scan::TimeoutScanCursor;
use diesel_async::AsyncPgConnection;
use diesel_async::pooled_connection::deadpool::Pool;
use std::time::Duration;
use tokio_util::sync::CancellationToken;

/// Spawn a background task that periodically checks for timed-out tasks.
///
/// The checker runs every `interval` duration and enforces any timed-out tasks
/// it finds by mutating queue state and workflow history.
///
/// Stops when the cancellation token is triggered.
///
/// Equivalent to [`spawn_timeout_checker_for_shard`] with no shard attributed.
/// The shard only labels this loop in the `scanner_liveness` health check
/// (issue #797). It never affects which shards the loop enforces against;
/// `shard_assignments` decides that.
#[must_use]
#[allow(clippy::too_many_arguments)]
pub fn spawn_timeout_checker(
    pool: Pool<AsyncPgConnection>,
    cancel: CancellationToken,
    interval: Duration,
    telemetry: std::sync::Arc<crate::telemetry::TelemetryConfig>,
    unknown_target_grace_window: Duration,
    sharded_pool: Option<crate::shard::ShardedDbPool>,
    shard_assignments: Vec<crate::types::ShardId>,
    circuit_breakers: std::sync::Arc<crate::circuit_breaker::CircuitBreakerRegistry>,
    max_workflow_history_events: Option<u64>,
    session_worker_stale_secs: i64,
) -> tokio::task::JoinHandle<()> {
    spawn_timeout_checker_for_shard(
        pool,
        cancel,
        interval,
        telemetry,
        unknown_target_grace_window,
        sharded_pool,
        shard_assignments,
        circuit_breakers,
        max_workflow_history_events,
        session_worker_stale_secs,
        None,
        // Issue #948: this legacy single-shard entry point carries no codec
        // registry. It drives the sweep with an empty one, which is an
        // unconditional no-op. A deployment with key rotation reaches the
        // sweep through `spawn_timeout_checker_for_shard`. `HarvestBuilder::build`
        // wires it from `WorkerConfig::payload_codecs`.
        crate::payload_codec::PayloadCodecs::default(),
        0,
    )
}

/// [`spawn_timeout_checker`], attributing this loop instance to `shard` in the
/// `scanner_liveness` health check (issue #797).
///
/// A multi-shard worker spawns one checker per assigned shard, all registered
/// under the same `timeout` scanner label. The shard passed here lets the
/// health check say *which* loop is wedged. The metric carries no shard
/// label, so this is the only surface that can localize it.
///
/// Pass `None` for a process-wide loop or a single-shard deployment.
///
/// This loop does not take part in election and does not jitter. Every
/// caller runs every pass on a fixed cadence. For election, use
/// [`spawn_coordinated_timeout_checker_for_shard`] (issue #1795).
#[must_use]
#[allow(clippy::too_many_arguments)]
pub fn spawn_timeout_checker_for_shard(
    pool: Pool<AsyncPgConnection>,
    cancel: CancellationToken,
    interval: Duration,
    telemetry: std::sync::Arc<crate::telemetry::TelemetryConfig>,
    unknown_target_grace_window: Duration,
    sharded_pool: Option<crate::shard::ShardedDbPool>,
    shard_assignments: Vec<crate::types::ShardId>,
    circuit_breakers: std::sync::Arc<crate::circuit_breaker::CircuitBreakerRegistry>,
    max_workflow_history_events: Option<u64>,
    session_worker_stale_secs: i64,
    shard: Option<crate::types::ShardId>,
    payload_codecs: crate::payload_codec::PayloadCodecs,
    codec_rotation_batch_size: i64,
) -> tokio::task::JoinHandle<()> {
    spawn_timeout_checker_on_shard_pool(
        pool,
        cancel,
        interval,
        telemetry,
        unknown_target_grace_window,
        sharded_pool,
        shard_assignments,
        circuit_breakers,
        max_workflow_history_events,
        session_worker_stale_secs,
        shard,
        None,
        payload_codecs,
        codec_rotation_batch_size,
        crate::scanner_lease::ScannerCoordination::unelected(),
        DEFAULT_TIMEOUT_SCAN_BATCH_SIZE,
    )
}

/// [`spawn_timeout_checker_for_shard`] with scanner election (issue #1795).
///
/// With a holder in `coordination`, replicas that share a database elect
/// one checker for `shard`. Only that checker runs the pass. The others
/// stand by and take over within the lease TTL. `task_batch_size` bounds the
/// task-timeout rows that one pass reads per reason. See
/// [`crate::scanner_lease`].
///
/// `pool_shard` names the shard whose own pool `pool` is, when the caller
/// knows it. The pass then reuses its held connection for that shard. Without
/// it, a pass that also scans that shard through `sharded_pool` checks out a
/// second connection, and a pool of one connection waits forever.
///
/// The lease key is `pool_shard`, then `shard`, then shard 0.
#[must_use]
#[allow(clippy::too_many_arguments)]
pub fn spawn_coordinated_timeout_checker_for_shard(
    pool: Pool<AsyncPgConnection>,
    cancel: CancellationToken,
    interval: Duration,
    telemetry: std::sync::Arc<crate::telemetry::TelemetryConfig>,
    unknown_target_grace_window: Duration,
    sharded_pool: Option<crate::shard::ShardedDbPool>,
    shard_assignments: Vec<crate::types::ShardId>,
    circuit_breakers: std::sync::Arc<crate::circuit_breaker::CircuitBreakerRegistry>,
    max_workflow_history_events: Option<u64>,
    session_worker_stale_secs: i64,
    shard: Option<crate::types::ShardId>,
    pool_shard: Option<crate::types::ShardId>,
    payload_codecs: crate::payload_codec::PayloadCodecs,
    codec_rotation_batch_size: i64,
    coordination: crate::scanner_lease::ScannerCoordination,
    task_batch_size: u32,
) -> tokio::task::JoinHandle<()> {
    spawn_timeout_checker_on_shard_pool(
        pool,
        cancel,
        interval,
        telemetry,
        unknown_target_grace_window,
        sharded_pool,
        shard_assignments,
        circuit_breakers,
        max_workflow_history_events,
        session_worker_stale_secs,
        shard,
        pool_shard,
        payload_codecs,
        codec_rotation_batch_size,
        coordination,
        task_batch_size,
    )
}

/// Records a checker tick that got no connection (issue #1795).
///
/// The tick ran no pass, so the next pass starts a new sweep. The lease can
/// move during the gap, so the run of failed leader passes ends too.
pub(super) fn skip_tick(
    ran_last_tick: &mut bool,
    leader_failures: &mut crate::scanner_lease::LeaderFailures,
) {
    *ran_last_tick = false;
    *leader_failures = crate::scanner_lease::LeaderFailures::default();
}

/// The tick interval of a timeout checker.
///
/// A zero interval would busy-spin and time out every checkout, so every
/// checker gets the floor. Only a leased checker gets the cap, because the
/// cap keeps three of its sleeps within the lease TTL.
pub(super) fn checker_interval(interval: Duration, leased: bool) -> Duration {
    if leased {
        crate::scanner_lease::scanner_interval(interval)
    } else {
        interval.max(crate::scanner_lease::MIN_SCANNER_INTERVAL)
    }
}

/// [`spawn_timeout_checker_for_shard`] for a caller that knows `pool`'s shard.
///
/// `pool_shard` must name the shard whose own pool `pool` is. `shard` stays
/// a health-check label only. The worker passes both, because it builds
/// `pool` from `sharded_pool.pool_for(shard)` itself.
///
/// `coordination` decides which replica runs the pass (issue #1795). With a
/// holder, each tick takes or renews the `timeout` lease for this shard. Only
/// the holder runs the pass. A standby still refreshes the active codec key,
/// because `codec_rotation::FleetWriteFence` counts on every live process
/// to do that once per tick. `task_batch_size` bounds the task-timeout scans
/// of one pass. See [`crate::scanner_lease`].
#[must_use]
#[allow(clippy::too_many_arguments, clippy::too_many_lines)]
pub fn spawn_timeout_checker_on_shard_pool(
    pool: Pool<AsyncPgConnection>,
    cancel: CancellationToken,
    interval: Duration,
    telemetry: std::sync::Arc<crate::telemetry::TelemetryConfig>,
    unknown_target_grace_window: Duration,
    sharded_pool: Option<crate::shard::ShardedDbPool>,
    shard_assignments: Vec<crate::types::ShardId>,
    circuit_breakers: std::sync::Arc<crate::circuit_breaker::CircuitBreakerRegistry>,
    max_workflow_history_events: Option<u64>,
    session_worker_stale_secs: i64,
    shard: Option<crate::types::ShardId>,
    pool_shard: Option<crate::types::ShardId>,
    payload_codecs: crate::payload_codec::PayloadCodecs,
    codec_rotation_batch_size: i64,
    coordination: crate::scanner_lease::ScannerCoordination,
    task_batch_size: u32,
) -> tokio::task::JoinHandle<()> {
    use crate::scanner_lease::{ScannerLease, ScannerRole};

    let interval = checker_interval(interval, coordination.holder.is_some());
    let jitter = coordination.jitter;
    // Liveness judges the loop against its longest sleep, not its mean.
    let longest_sleep = crate::scanner_lease::max_jittered_interval(interval, jitter);
    // The lease row is per shard. `pool_shard` names the database this loop
    // scans. The health label is the fallback for a caller that has no pool
    // shard.
    let lease_shard = pool_shard
        .or(shard)
        .unwrap_or(crate::types::ShardId::new(0));
    let lease_ttl =
        crate::scanner_lease::effective_lease_ttl(coordination.lease_ttl, interval, jitter);
    // The key carries this checker's scope when the scope is not just the
    // lease shard. Checkers on one pool with different shard assignments then
    // each lead their own scope, instead of one leaving the others unscanned.
    // It also carries the routing mode, because a sharded pass and a local
    // pass do different work with one scope.
    let routing = if sharded_pool.is_some() {
        crate::scanner_lease::LeaseRouting::Sharded
    } else {
        crate::scanner_lease::LeaseRouting::Local
    };
    let lease_key = crate::scanner_lease::lease_scanner_key(
        crate::scanner_health::Scanner::Timeout,
        lease_shard,
        &shard_assignments,
        routing,
    );
    let lease = coordination
        .holder
        .map(|holder| ScannerLease::new(lease_shard, lease_key, holder, lease_ttl));
    let task_batch_size = i64::from(task_batch_size.max(1));

    // Issue #797: declare this loop and its sub-passes before the first
    // iteration. The `scanner_liveness` health check then expects them in this
    // process and grants them their boot grace window.
    //
    // `sla` and `external_outbox` are enforcement responsibilities of THIS
    // loop, not separately spawned tasks. So they are registered and ticked
    // here, not inside `enforce_timeouts_once`. That keeps all three ticks
    // genuinely unconditional. A tick inside the pass would sit behind a `?`
    // and be skipped on a transient DB error. A wedge signal must have exactly
    // one meaning: the code stopped reaching this point. It also keeps scanner
    // bookkeeping out of a `pub` primitive that an embedder may drive by hand.
    // The cost is that the three labels share one liveness fate; see the docs
    // of `Scanner`.
    let owners: Vec<crate::scanner_health::ScannerOwner> = [
        crate::scanner_health::Scanner::Timeout,
        crate::scanner_health::Scanner::Sla,
        crate::scanner_health::Scanner::ExternalOutbox,
    ]
    .into_iter()
    .map(|scanner| {
        crate::scanner_health::register_scanner_for_shard(
            &*telemetry.metrics,
            scanner,
            longest_sleep,
            shard,
        )
    })
    .collect();
    // Issue #1815: the `shard` labels of this loop's pool waits and scans.
    let metric_shards = scan_metric_shards(pool_shard, shard, &shard_assignments);
    // The tick series and the pass series carry the same shard label.
    let shard_label = owners[0].shard_label();
    // Keep the worker dispatch binding for hints (issue #1431).
    crate::dispatch::spawn_bound(async move {
        let mut cursor = TimeoutScanCursor::default();
        let mut last_role: Option<ScannerRole> = None;
        let mut leader_failures = crate::scanner_lease::LeaderFailures::default();
        let mut ran_last_tick = true;
        let mut abdicated_until: Option<tokio::time::Instant> = None;
        loop {
            // Issue #1795: a random sleep in `[1 - jitter, 1 + jitter]` of
            // the interval. The mean is the interval, so enforcement latency
            // does not change. Replica ticks stop lining up.
            let sleep = crate::scanner_lease::jittered_interval(interval, jitter, rand::random());
            tokio::select! {
                () = cancel.cancelled() => {
                    tracing::debug!("timeout checker cancelled");
                    break;
                }
                () = tokio::time::sleep(sleep) => {}
            }
            // Issue #1823: a held shard skips the tick before it takes a connection.
            // It can be an unreachable standby, so a checkout could wait on it.
            if crate::replication::shard_writes_held(pool_shard) {
                skip_tick(&mut ran_last_tick, &mut leader_failures);
                // The loop is still alive, so a skipped tick still counts.
                for owner in &owners {
                    crate::scanner_health::record_scanner_tick(&*telemetry.metrics, *owner);
                }
                continue;
            }

            // Bounded to `interval`. Unbounded pool contention here would
            // silently stretch this loop's actual period past `interval`,
            // which is exactly the assumption
            // `codec_rotation::FleetWriteFence`'s staleness window relies
            // on.
            //
            // Skipping this tick and retrying next `interval` is the same
            // posture `acquire_shard_conn` already uses for registration and
            // heartbeats. It is better than blocking the whole scanner on
            // one contested pool.
            //
            // Also selected against `cancel` (issue #1426): the `interval`
            // bound above only limits a merely-slow acquisition. Without this
            // select, a shutdown request during that wait would still queue
            // behind the full `interval` before this loop noticed it.
            let wait_started = std::time::Instant::now();
            let get_result = tokio::select! {
                () = cancel.cancelled() => {
                    tracing::debug!("timeout checker cancelled while acquiring a connection");
                    break;
                }
                result = tokio::time::timeout(interval, pool.get()) => result,
            };
            // Issue #1815: a wait that ends in an error or a timeout counts too.
            // A single-pool checker has no `pool_shard`, so it records under each
            // assigned shard. That matches the claim path and the pool gauges.
            // The scan sample of the pass uses the same labels.
            let waited = wait_started.elapsed().as_secs_f64();
            for label in &metric_shards {
                telemetry.metrics.record_db_pool_wait(*label, waited);
            }
            // The fence opens only after the checkout. A tick that waits for a
            // connection holds no barrier, so pool pressure cannot block a bump. The
            // tick runs under the barrier of this shard and each pinned shard
            // colocated with it. A fenced shard skips the tick, and a lost barrier
            // stops it.
            let Some(fence) = crate::replication::begin_shard_tick(&pool, pool_shard).await else {
                skip_tick(&mut ran_last_tick, &mut leader_failures);
                // The loop is still alive, so a skipped tick still counts.
                for owner in &owners {
                    crate::scanner_health::record_scanner_tick(&*telemetry.metrics, *owner);
                }
                continue;
            };
            match get_result {
                Ok(Ok(mut conn)) => {
                    let abdicated =
                        abdicated_until.is_some_and(|until| tokio::time::Instant::now() < until);
                    let role = match &lease {
                        None => ScannerRole::Unelected,
                        // After giving up the lease, stand by for one TTL, so
                        // another replica can take it.
                        Some(_) if abdicated => ScannerRole::Standby,
                        Some(lease) => match lease.try_acquire(&mut conn).await {
                            Ok(Some(_epoch)) => ScannerRole::Leader,
                            Ok(None) => ScannerRole::Standby,
                            Err(e) => {
                                if last_role != Some(ScannerRole::FailOpen) {
                                    tracing::warn!(
                                        error = %e,
                                        "timeout scanner lease query failed; running the pass \
                                         without election until it recovers"
                                    );
                                }
                                ScannerRole::FailOpen
                            }
                        },
                    };
                    if last_role != Some(role) {
                        tracing::info!(
                            shard = %shard_label,
                            role = role.as_str(),
                            "timeout scanner role changed"
                        );
                        last_role = Some(role);
                    }

                    if role.runs_pass() {
                        cursor.resume(ran_last_tick);
                    }
                    ran_last_tick = role.runs_pass();
                    if role.runs_pass() {
                        // Issue #1823: the pass runs under the tick's fence
                        // barrier. A lost barrier stops it before its next
                        // write.
                        let failed = match crate::replication::run_fenced_pass(
                            &fence,
                            Box::pin(async {
                                // Issue #1823: the older connection joins the pass.
                                // A lost guard then ends its backend.
                                let _member =
                                    crate::replication::join_fenced_pass(&pool, &mut conn).await;
                                enforce_timeouts_once_on_conn_shard(
                                    &mut conn,
                                    pool_shard,
                                    &metric_shards,
                                    TaskScan::Batch {
                                        cursor: &mut cursor,
                                        limit: task_batch_size,
                                    },
                                    &*telemetry.metrics,
                                    unknown_target_grace_window,
                                    &sharded_pool,
                                    &shard_assignments,
                                    Some(&circuit_breakers),
                                    max_workflow_history_events,
                                    session_worker_stale_secs,
                                    &payload_codecs,
                                    codec_rotation_batch_size,
                                )
                                .await
                            }),
                        )
                        .await
                        .and_then(|done| done)
                        {
                            Ok(enforced_count) => {
                                if enforced_count > 0 {
                                    tracing::warn!(enforced_count, "enforced timed-out tasks");
                                }
                                false
                            }
                            Err(e) => {
                                tracing::error!(error = %e, "failed to enforce timed-out tasks");
                                true
                            }
                        };
                        // A pass can fail on one replica alone, for example on
                        // a codec only that replica lacks. Before #1795,
                        // another replica's pass did the work. So a leader
                        // that keeps failing gives up the lease.
                        if leader_failures.record(role, failed)
                            && let Some(lease) = &lease
                        {
                            abdicated_until = Some(tokio::time::Instant::now() + lease_ttl);
                            tracing::warn!(
                                shard = %shard_label,
                                "timeout scanner gave up its lease after failed passes"
                            );
                            // Bounded like the shutdown release. A failure
                            // only leaves the lease to expire after its TTL.
                            match tokio::time::timeout(
                                crate::scanner_lease::LEASE_RELEASE_BOUND,
                                lease.release(&mut conn),
                            )
                            .await
                            {
                                Ok(Ok(())) => {}
                                Ok(Err(e)) => {
                                    tracing::warn!(error = %e, "timeout scanner lease release failed");
                                }
                                Err(_elapsed) => {
                                    tracing::warn!("timeout scanner lease release timed out");
                                }
                            }
                        }
                    } else {
                        // A standby tick ends any run of failed leader passes.
                        let _ = leader_failures.record(role, false);
                        if let Err(e) = crate::codec_rotation::refresh_active_codec_key(
                            &mut conn,
                            &payload_codecs,
                        )
                        .await
                        {
                            // A standby skips the pass but not this refresh.
                            // The pass runs the same refresh first on the
                            // leader.
                            tracing::warn!(error = %e, "codec key state refresh failed on a standby");
                        }
                    }

                    telemetry.metrics.record_scanner_pass(
                        crate::scanner_health::Scanner::Timeout.as_str(),
                        &shard_label,
                        role.as_str(),
                    );
                }
                Ok(Err(e)) => {
                    tracing::error!(error = %e, "failed to acquire DB connection for timeout check");
                    skip_tick(&mut ran_last_tick, &mut leader_failures);
                }
                Err(_elapsed) => {
                    tracing::error!(
                        ?interval,
                        "pool acquisition exceeded the tick interval; skipping this tick"
                    );
                    skip_tick(&mut ran_last_tick, &mut leader_failures);
                }
            }

            // Issue #797: unconditional end-of-iteration liveness tick. A
            // no-work pass, an enforcement error, and a failed connection
            // checkout all prove that the loop is alive. Only a
            // panicked, deadlocked, or permanently hung loop stops ticking.
            // A standby tick counts too: the loop is alive and ready to lead.
            for owner in &owners {
                crate::scanner_health::record_scanner_tick(&*telemetry.metrics, *owner);
            }

            if cancel.is_cancelled() {
                break;
            }
        }

        // Issue #1795: a graceful stop expires the lease at once, so a
        // standby leads on its next tick instead of after the TTL. Best
        // effort: a failure here only delays the handover to the TTL.
        //
        // The bound is fixed, not the scan interval. Worker shutdown awaits
        // each checker in turn, so a long interval would add up per shard.
        //
        // Issue #1823: the tick's fence is gone by now, so the release takes a
        // fresh one. A held or fenced shard skips it, and the lease expires
        // after its TTL. A stale release could expire a lease that the
        // promoted region holds under the same worker id.
        if let Some(lease) = &lease {
            let release = async {
                let fence = crate::replication::begin_shard_tick(&pool, pool_shard)
                    .await
                    .ok_or_else(|| "the shard is held or fenced".to_string())?;
                crate::replication::run_fenced_pass(&fence, async {
                    let mut conn = crate::replication::fenced_checkout(&pool)
                        .await
                        .map_err(|e| e.to_string())?;
                    lease.release(&mut conn).await.map_err(|e| e.to_string())
                })
                .await
                .map_err(|e| e.to_string())?
            };
            match tokio::time::timeout(crate::scanner_lease::LEASE_RELEASE_BOUND, release).await {
                Ok(Ok(())) => {}
                Ok(Err(e)) => {
                    tracing::warn!(error = %e, "timeout scanner lease release failed");
                }
                Err(_elapsed) => {
                    tracing::warn!("timeout scanner lease release timed out");
                }
            }
        }

        // Issue #797: a *graceful* stop retires this loop from the expected
        // scanner set. A worker drained while the API stays up then leaves no
        // phantom scanners that age into `Wedged`. This sits after the loop,
        // not in a guard, on purpose. A panic unwinds past this point, so a
        // panicked loop stays registered and correctly goes stale.
        for owner in owners {
            crate::scanner_health::deregister_scanner(owner);
        }
    })
}
