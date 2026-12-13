//! Background metric samplers of the worker.

use super::config::{DbPool, ScheduleGaugeKey};
use super::gauge_samplers::{
    ConcurrencyRead, GaugeShard, QueueDepthRead, RateLimitRead, compute_queue_pause_emissions,
    gauge_slots, release_gauge_slots, sorted_set,
};
use super::owner_loop::AbortOnDrop;
use crate::error::HarvestResult;
use crate::queue;
use crate::telemetry::SlotType;
use diesel_async::AsyncPgConnection;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::time::Duration;
use tokio::sync::Semaphore;
use tokio_util::sync::CancellationToken;

/// Periodically sample per-queue pending-task counts and forward them to the
/// configured [`MetricsRecorder`](crate::telemetry::MetricsRecorder).
///
/// The sampler skips work entirely when the recorder is the default no-op
/// implementation (`is_enabled() == false`), so unconfigured deployments pay no
/// DB cost. This matters because the per-tick queries are not free.
/// `bounded_queue_depths` reads up to `QUEUE_DEPTH_CAP` index entries per
/// queue. `oldest_pending_ages` runs correlated concurrency / rate-limit checks.
/// Both feed gauges that are discarded by the no-op recorder, so issuing them
/// would be pure waste (issue #501).
///
/// Stops when the cancellation token fires. Queues with zero pending rows are
/// also reported (as depth 0) so gauges reset cleanly after drains.
pub(super) fn spawn_queue_depth_sampler(
    // One pool per shard to aggregate over. Single-shard deployments pass a
    // one-element vec. Multi-shard workers pass every shard in the
    // ShardedDbPool, so the gauges reflect fleet-wide backlog and not the
    // default shard only (issue #522). Every worker aggregates the
    // same full set, so all workers emit a consistent
    // `harvest.queue.depth{queue}` value.
    pools: Vec<GaugeShard>,
    cancel: CancellationToken,
    telemetry: Arc<crate::telemetry::TelemetryConfig>,
    queues: Vec<String>,
    interval: Duration,
    circuit_breaker_activities: Vec<String>,
    election: crate::gauge_election::GaugeElection,
) -> tokio::task::JoinHandle<()> {
    tokio::spawn(async move {
        // No recorder configured: never issue the sampler SQL. The per-event
        // `record_*` calls are zero-cost, but these gauge-feeding queries are not.
        if !telemetry.metrics.is_enabled() {
            return;
        }
        let inputs = serde_json::json!({
            "queues": sorted_set(&queues),
            "circuit_breakers": sorted_set(&circuit_breaker_activities),
            "cap": crate::telemetry::QUEUE_DEPTH_CAP.get(),
        });
        let mut slots = gauge_slots(
            &election,
            crate::gauge_election::GaugeSampler::QueueDepth,
            &inputs,
            &pools,
        );
        loop {
            tokio::select! {
                () = cancel.cancelled() => break,
                () = tokio::time::sleep(interval) => {}
            }

            // Aggregate across every shard: depth is summed (total backlog),
            // oldest-pending-age is the max (the single oldest task fleet-wide).
            // The depth sum stops at `QUEUE_DEPTH_CAP`, as each shard count does
            // (issue #2356).
            let mut depth_by_queue: std::collections::HashMap<String, u64> =
                std::collections::HashMap::new();
            let mut age_by_queue: std::collections::HashMap<String, f64> =
                std::collections::HashMap::new();
            // Track whether any shard read failed this tick. A partial aggregate
            // is misleading, because a down shard looks like zero backlog. A
            // zero-fill on a total outage would clear the gauges and silence
            // autoscaling and alerts. So on ANY failure, skip the emit entirely and
            // let the gauges hold their last value (#522).
            let mut read_failed = false;
            for (shard, slot) in pools.iter().zip(slots.iter_mut()) {
                // Selected against `cancel` (issue #1426), mirroring
                // `spawn_schedule_overdue_sampler`. A cancelled acquisition
                // abandons the rest of this tick's shards, same as any
                // other read failure. The tail check below then exits the
                // loop.
                let get_result = tokio::select! {
                    () = cancel.cancelled() => None,
                    result = shard.pool.get() => Some(result),
                };
                let Some(get_result) = get_result else {
                    read_failed = true;
                    break;
                };
                let mut conn = match get_result {
                    Ok(conn) => conn,
                    Err(error) => {
                        tracing::debug!(
                            error = %error,
                            "queue depth sampler could not acquire DB connection"
                        );
                        read_failed = true;
                        continue;
                    }
                };
                // The elected worker reads the shard. The others use its row.
                let sampled = slot
                    .sample(&mut conn, &*telemetry.metrics, async |conn| {
                        let depths = queue::bounded_queue_depths(
                            conn,
                            &queues,
                            crate::telemetry::QUEUE_DEPTH_CAP,
                        )
                        .await?;
                        let ages =
                            queue::oldest_pending_ages(conn, &queues, &circuit_breaker_activities)
                                .await?;
                        Ok(QueueDepthRead { depths, ages })
                    })
                    .await;
                match sampled {
                    Ok((read, _role)) => {
                        for (queue_name, depth) in read.depths {
                            let total = depth_by_queue.entry(queue_name).or_insert(0);
                            *total = queue::add_bounded_depth(
                                *total,
                                u64::try_from(depth).unwrap_or(0),
                                crate::telemetry::QUEUE_DEPTH_CAP.get(),
                            );
                        }
                        for (queue_name, age_secs) in read.ages {
                            let age = age_by_queue.entry(queue_name).or_insert(0.0);
                            *age = age.max(age_secs);
                        }
                    }
                    Err(error) => {
                        tracing::debug!(error = %error, "queue depth sample failed");
                        read_failed = true;
                    }
                }
            }

            if read_failed {
                // Skip this tick rather than publish a partial/zeroed aggregate.
                if cancel.is_cancelled() {
                    break;
                }
                continue;
            }

            // Emit the aggregated gauges, zero-filling configured queues with no
            // rows so stale values do not linger after a queue drains. The depth
            // and age queries are scoped to `queues`, so no other queue appears.
            for queue_name in &queues {
                let depth = depth_by_queue.get(queue_name).copied().unwrap_or(0);
                telemetry.metrics.record_queue_depth(queue_name, depth);
                let age = age_by_queue.get(queue_name).copied().unwrap_or(0.0);
                telemetry
                    .metrics
                    .record_queue_oldest_pending_age(queue_name, age);
            }

            if cancel.is_cancelled() {
                break;
            }
        }
        release_gauge_slots(&mut slots, &pools).await;
    })
}

/// Periodically sample per-concurrency-key stats and emit metrics/traces.
///
/// Runs on the same cadence as the queue-depth sampler. For each key that is
/// currently active (RUNNING or PENDING tasks), it emits:
///  - `record_concurrency_key_in_flight` with the current RUNNING count
///  - A `DEBUG` trace if any tasks are pending while the cap is saturated
pub(super) fn spawn_concurrency_sampler(
    // One pool per shard to aggregate over (see `spawn_queue_depth_sampler`).
    pools: Vec<GaugeShard>,
    cancel: CancellationToken,
    telemetry: Arc<crate::telemetry::TelemetryConfig>,
    queues: Vec<String>,
    interval: Duration,
    election: crate::gauge_election::GaugeElection,
) -> tokio::task::JoinHandle<()> {
    tokio::spawn(async move {
        // No recorder configured, and no DEBUG subscriber would observe the
        // saturation trace below either: skip the sampler SQL entirely
        // (issue #1428). Unlike its three siblings, this sampler's
        // saturation trace is a metrics-independent operator signal (see
        // the doc comment above). A blanket `is_enabled()`-only guard would
        // silence it (PR #1468). That happens for a deployment with no
        // metrics recorder but with DEBUG tracing on. `tracing::enabled!`
        // keeps that deployment's sampler active, at zero extra cost for one
        // with neither configured.
        if !telemetry.metrics.is_enabled()
            && !tracing::enabled!(target: "autumn_harvest::worker", tracing::Level::DEBUG)
        {
            return;
        }
        let mut slots = gauge_slots(
            &election,
            crate::gauge_election::GaugeSampler::Concurrency,
            &serde_json::json!({ "queues": sorted_set(&queues) }),
            &pools,
        );
        loop {
            tokio::select! {
                () = cancel.cancelled() => break,
                () = tokio::time::sleep(interval) => {}
            }

            // Concurrency caps are per-shard (issue #247), so the same key can be
            // active on several shards. Aggregate in-flight and deferred counts
            // across shards per (key, task_type) for a fleet-wide view; the
            // per-shard saturation debug log still fires per shard below.
            let mut in_flight_by_key: std::collections::HashMap<String, u64> =
                std::collections::HashMap::new();
            let mut deferred_by_key: std::collections::HashMap<String, u64> =
                std::collections::HashMap::new();
            // Skip the whole tick on any shard read failure so a partial aggregate
            // does not under-report concurrency during a storage outage (#522).
            let mut read_failed = false;
            for (shard, slot) in pools.iter().zip(slots.iter_mut()) {
                // Selected against `cancel` (issue #1426), mirroring
                // `spawn_schedule_overdue_sampler`. A cancelled acquisition
                // abandons the rest of this tick's shards, same as any
                // other read failure. The tail check below then exits the
                // loop.
                let get_result = tokio::select! {
                    () = cancel.cancelled() => None,
                    result = shard.pool.get() => Some(result),
                };
                let Some(get_result) = get_result else {
                    read_failed = true;
                    break;
                };
                let mut conn = match get_result {
                    Ok(conn) => conn,
                    Err(error) => {
                        tracing::debug!(
                            error = %error,
                            "concurrency sampler could not acquire DB connection"
                        );
                        read_failed = true;
                        continue;
                    }
                };
                let sampled = slot
                    .sample(&mut conn, &*telemetry.metrics, async |conn| {
                        let stats = queue::concurrency_key_stats(conn, &queues).await?;
                        Ok(stats
                            .into_iter()
                            .map(ConcurrencyRead::from)
                            .collect::<Vec<_>>())
                    })
                    .await;
                match sampled {
                    Ok((stats, _role)) => {
                        for stat in &stats {
                            // Grouped by (key, task_type) so workflow and activity
                            // budgets for the same key do not collide on the label.
                            let metric_key = format!("{}:{}", stat.key, stat.task_type);
                            *in_flight_by_key.entry(metric_key.clone()).or_insert(0) +=
                                u64::try_from(stat.in_flight).unwrap_or(0);
                            let saturated = stat.in_flight >= i64::from(stat.max_concurrent);
                            if saturated && stat.pending > 0 {
                                tracing::debug!(
                                    concurrency_key = %stat.key,
                                    task_type = %stat.task_type,
                                    in_flight = stat.in_flight,
                                    max_concurrent = stat.max_concurrent,
                                    deferred = stat.pending,
                                    "concurrency cap saturated; pending tasks deferred until a slot frees"
                                );
                                *deferred_by_key.entry(metric_key).or_insert(0) +=
                                    u64::try_from(stat.pending).unwrap_or(0);
                            }
                        }
                    }
                    Err(error) => {
                        tracing::debug!(error = %error, "concurrency key stats sample failed");
                        read_failed = true;
                    }
                }
            }

            if read_failed {
                if cancel.is_cancelled() {
                    break;
                }
                continue;
            }

            for (metric_key, in_flight) in &in_flight_by_key {
                telemetry
                    .metrics
                    .record_concurrency_key_in_flight(metric_key, *in_flight);
            }
            for (metric_key, deferred) in &deferred_by_key {
                telemetry
                    .metrics
                    .record_concurrency_key_deferred(metric_key, *deferred);
            }

            if cancel.is_cancelled() {
                break;
            }
        }
        release_gauge_slots(&mut slots, &pools).await;
    })
}

/// Periodically sample rate limit buckets from the `harvest_rate_limit_buckets`
/// table and forward available tokens and refill rates to the configured
/// [`MetricsRecorder`](crate::telemetry::MetricsRecorder).
///
/// Stops when the cancellation token fires.
pub(super) fn spawn_rate_limit_sampler(
    // One pool per shard to aggregate over (see `spawn_queue_depth_sampler`).
    pools: Vec<GaugeShard>,
    cancel: CancellationToken,
    telemetry: Arc<crate::telemetry::TelemetryConfig>,
    interval: Duration,
    election: crate::gauge_election::GaugeElection,
) -> tokio::task::JoinHandle<()> {
    tokio::spawn(async move {
        // No recorder configured: never issue the sampler SQL (issue #1428,
        // matching `spawn_queue_depth_sampler`'s guard above).
        if !telemetry.metrics.is_enabled() {
            return;
        }
        let mut slots = gauge_slots(
            &election,
            crate::gauge_election::GaugeSampler::RateLimit,
            &serde_json::Value::Null,
            &pools,
        );
        loop {
            tokio::select! {
                () = cancel.cancelled() => break,
                () = tokio::time::sleep(interval) => {}
            }

            // Rate-limit buckets are per-shard. Aggregate per key across shards.
            // Available tokens are summed (total budget fleet-wide). The refill
            // rate is the max: it is configured identically per shard, so
            // max == any present value.
            //
            // Cardinality rule (issue #699, ADR-0001 §7): the sampler
            // query excludes unbounded per-tenant key families
            // (`dyn-rate:`/`start-throttle:`). Here `key` is a metric LABEL, so a
            // label from a caller-resolved key would create one time-series per
            // tenant. The idle-bucket GC (issue #1127) bounds the bucket TABLE, not
            // this. A bucket outlives its traffic by the idle window of the GC, and
            // a series outlives the bucket, so the rule stands.
            // Per-tenant bucket state is observable via `GET /admin/rate-limits`.
            let mut tokens_by_key: std::collections::HashMap<String, f64> =
                std::collections::HashMap::new();
            let mut refill_by_key: std::collections::HashMap<String, f64> =
                std::collections::HashMap::new();
            // Skip the whole tick on any shard read failure so a partial aggregate
            // does not under-report available tokens during a storage outage (#522).
            let mut read_failed = false;
            for (shard, slot) in pools.iter().zip(slots.iter_mut()) {
                // Selected against `cancel` (issue #1426), mirroring
                // `spawn_schedule_overdue_sampler`. A cancelled acquisition
                // abandons the rest of this tick's shards, same as any
                // other read failure. The tail check below then exits the
                // loop.
                let get_result = tokio::select! {
                    () = cancel.cancelled() => None,
                    result = shard.pool.get() => Some(result),
                };
                let Some(get_result) = get_result else {
                    read_failed = true;
                    break;
                };
                let mut conn = match get_result {
                    Ok(conn) => conn,
                    Err(error) => {
                        tracing::debug!(
                            error = %error,
                            "rate limit sampler could not acquire DB connection"
                        );
                        read_failed = true;
                        continue;
                    }
                };

                let result = slot
                    .sample(&mut conn, &*telemetry.metrics, async |conn| {
                        let buckets = queue::sample_rate_limit_buckets(conn).await?;
                        Ok(buckets
                            .into_iter()
                            .map(RateLimitRead::from)
                            .collect::<Vec<_>>())
                    })
                    .await;

                match result {
                    Ok((buckets, _role)) => {
                        for bucket in buckets {
                            *tokens_by_key.entry(bucket.key.clone()).or_insert(0.0) +=
                                bucket.estimated_tokens;
                            let slot = refill_by_key.entry(bucket.key).or_insert(0.0);
                            *slot = slot.max(bucket.refill_rate);
                        }
                    }
                    Err(error) => {
                        tracing::debug!(error = %error, "rate limit sampler query failed");
                        read_failed = true;
                    }
                }
            }

            if read_failed {
                if cancel.is_cancelled() {
                    break;
                }
                continue;
            }

            for (key, tokens) in &tokens_by_key {
                telemetry
                    .metrics
                    .record_rate_limit_tokens_available(key, *tokens);
            }
            for (key, refill_rate) in &refill_by_key {
                telemetry
                    .metrics
                    .record_rate_limit_refill_rate(key, *refill_rate);
            }

            if cancel.is_cancelled() {
                break;
            }
        }
        release_gauge_slots(&mut slots, &pools).await;
    })
}

/// Periodically sample the dead-letter queue entry count and forward it to
/// the configured [`MetricsRecorder`](crate::telemetry::MetricsRecorder).
///
/// The count is exact, and its read does not grow with the DLQ. See
/// [`crate::dlq::DLQ_DEPTH_SQL`].
///
/// Runs on the same cadence as the queue-depth sampler. A sharded deployment
/// spawns one instance per shard, each with its shard pool. A single-pool
/// deployment passes its one pool as shard 0.
///
/// Stops when the cancellation token fires.
pub(super) fn spawn_dlq_depth_sampler(
    shard: GaugeShard,
    cancel: CancellationToken,
    telemetry: Arc<crate::telemetry::TelemetryConfig>,
    interval: Duration,
    election: crate::gauge_election::GaugeElection,
) -> tokio::task::JoinHandle<()> {
    tokio::spawn(async move {
        // No recorder configured: never issue the sampler SQL (issue #1428,
        // matching `spawn_queue_depth_sampler`'s guard above).
        if !telemetry.metrics.is_enabled() {
            return;
        }
        let shard_id = u16::try_from(shard.shard.as_i32()).unwrap_or(0);
        let pool = shard.pool.clone();
        let shards = vec![shard];
        let mut slots = gauge_slots(
            &election,
            crate::gauge_election::GaugeSampler::Dlq,
            &serde_json::Value::Null,
            &shards,
        );
        loop {
            tokio::select! {
                () = cancel.cancelled() => break,
                () = tokio::time::sleep(interval) => {}
            }

            // Selected against `cancel` (issue #1426). See the comment
            // above `spawn_worker_heartbeat`'s own `pool.get()` call for
            // why an unselected acquisition here can park shutdown
            // forever.
            let get_result = tokio::select! {
                () = cancel.cancelled() => break,
                result = pool.get() => result,
            };
            let mut conn = match get_result {
                Ok(conn) => conn,
                Err(error) => {
                    tracing::debug!(
                        error = %error,
                        shard_id,
                        "dlq depth sampler could not acquire DB connection"
                    );
                    continue;
                }
            };

            let sampled = slots[0]
                .sample(&mut conn, &*telemetry.metrics, async |conn| {
                    crate::dlq::dead_letter_count(conn).await
                })
                .await;
            match sampled {
                Ok((count, _role)) => {
                    if count < 0 {
                        tracing::warn!(
                            shard_id,
                            count,
                            "dlq depth counter is negative; run harvest_dead_letter_recount()"
                        );
                    }
                    let depth = u64::try_from(count).unwrap_or(0);
                    telemetry.metrics.record_dlq_entries(shard_id, depth);
                }
                Err(error) => {
                    tracing::debug!(error = %error, "dlq depth sample failed");
                }
            }

            if cancel.is_cancelled() {
                break;
            }
        }
        release_gauge_slots(&mut slots, &shards).await;
    })
}

/// Spawn the paused-queue sampler (issue #619).
///
/// Emits the `harvest.queue.paused` gauge (`1`/`0` per queue). So an
/// operator hold is visible on a dashboard and can drive an alert if it is
/// left on too long (AC8). It iterates every shard pool, so a shard-scoped
/// pause is surfaced while the other shards keep dispatching. A queue
/// paused on *any* shard reads `1`. That is the honest fleet-wide reading
/// of "work on this queue is being held somewhere".
///
/// Zero-fill: a queue reported paused on a previous cycle but no longer
/// paused is emitted once with `false`. So the series of a resumed queue
/// drops to `0` and does not go stale at `1` forever. Skipped entirely when
/// no metrics recorder is configured — the per-shard query is not free.
#[cfg(feature = "db")]
pub(super) fn spawn_queue_pause_sampler(
    // One pool per shard to aggregate over (see spawn_queue_depth_sampler).
    pools: Vec<GaugeShard>,
    cancel: CancellationToken,
    telemetry: Arc<crate::telemetry::TelemetryConfig>,
    interval: Duration,
    election: crate::gauge_election::GaugeElection,
) -> tokio::task::JoinHandle<()> {
    tokio::spawn(async move {
        if !telemetry.metrics.is_enabled() {
            return;
        }
        let mut slots = gauge_slots(
            &election,
            crate::gauge_election::GaugeSampler::QueuePause,
            &serde_json::Value::Null,
            &pools,
        );
        // Queues reported paused on the previous cycle, so a resume can be
        // zero-filled exactly once rather than leaving a stale `1`.
        let mut previously_paused: std::collections::BTreeSet<String> =
            std::collections::BTreeSet::new();

        loop {
            tokio::select! {
                () = cancel.cancelled() => break,
                () = tokio::time::sleep(interval) => {}
            }

            let mut currently_paused: std::collections::BTreeSet<String> =
                std::collections::BTreeSet::new();
            let mut read_failed = false;

            for (shard, slot) in pools.iter().zip(slots.iter_mut()) {
                // Selected against `cancel` (issue #1426), mirroring
                // `spawn_schedule_overdue_sampler`. A cancelled acquisition
                // abandons the rest of this tick's shards, same as any
                // other read failure. The tail check below then exits the
                // loop.
                let get_result = tokio::select! {
                    () = cancel.cancelled() => None,
                    result = shard.pool.get() => Some(result),
                };
                let Some(get_result) = get_result else {
                    read_failed = true;
                    break;
                };
                let Ok(mut conn) = get_result else {
                    read_failed = true;
                    continue;
                };
                let sampled = slot
                    .sample(&mut conn, &*telemetry.metrics, async |conn| {
                        crate::queue_pause::paused_queue_names(conn).await
                    })
                    .await;
                match sampled {
                    Ok((names, _role)) => currently_paused.extend(names),
                    Err(error) => {
                        read_failed = true;
                        tracing::debug!(error = %error, "queue pause sample failed");
                    }
                }
            }

            // A shard that failed to read might hold a queue that would otherwise
            // be zero-filled. So an incomplete scan suppresses the zero-fill only.
            // It never suppresses the holds it did observe, which are true
            // regardless of the failed shard. See `compute_queue_pause_emissions`.
            let (emissions, next_previously_paused) =
                compute_queue_pause_emissions(&previously_paused, &currently_paused, read_failed);
            for (queue, paused) in emissions {
                telemetry.metrics.record_queue_paused(&queue, paused);
            }
            previously_paused = next_previously_paused;

            if cancel.is_cancelled() {
                break;
            }
        }
        release_gauge_slots(&mut slots, &pools).await;
    })
}

/// Spawn the dispatch dropped-hints gauge sampler (issue #1429).
///
/// Emits `harvest.dispatch.dropped_hints`, the running total of hints the
/// dispatch background publisher has dropped because its bounded queue was
/// full. Reads no database: [`crate::dispatch::dropped_hints`] is a plain
/// in-process counter, so this sampler runs on every build, not only under
/// the `db` feature. A dropped hint costs latency, not correctness. The row
/// stays `PENDING` and the reconcile sweep republishes it. This is a health
/// signal, not a durability one.
///
/// Under the `db` feature, the same loop also samples the notify readings
/// (issue #1796). It emits `harvest.notify.send_failures` on every tick. It
/// emits `harvest.notify.queue_usage` once a notify sender has read the queue
/// usage. Both readings are in-process and query no database.
///
/// Under the `pq-tls` feature, it also samples the TLS key exchange totals
/// of the process (issue #2920).
///
/// `pub`, not worker-private: the dispatch background publisher installs
/// unconditionally at startup (issue #1312), including in an API-only
/// process with `worker_enabled = false`. Such a process still needs this
/// sampler. A caller with no [`Worker`](super::Worker) at all
/// (`autumn-harvest-plugin`'s `HarvestRunner`) spawns it directly rather than
/// through `Worker::spawn_monitoring_tasks`, which only runs once a `Worker`
/// exists.
#[must_use]
pub fn spawn_dispatch_metrics_sampler(
    cancel: CancellationToken,
    telemetry: Arc<crate::telemetry::TelemetryConfig>,
    interval: Duration,
) -> tokio::task::JoinHandle<()> {
    tokio::spawn(async move {
        if !telemetry.metrics.is_enabled() {
            return;
        }
        #[cfg(feature = "db")]
        let mut usage_seen = false;
        loop {
            tokio::select! {
                () = cancel.cancelled() => break,
                () = tokio::time::sleep(interval) => {}
            }
            telemetry
                .metrics
                .record_dispatch_dropped_hints(crate::dispatch::dropped_hints());
            #[cfg(feature = "pq-tls")]
            {
                let kx = crate::pq_tls::kx_stats();
                telemetry.metrics.record_tls_key_exchanges(
                    kx.post_quantum,
                    kx.classical,
                    kx.refused,
                );
            }
            #[cfg(feature = "db")]
            {
                telemetry
                    .metrics
                    .record_notify_send_failures(crate::notify::send_failures());
                // After the last live sender stops, report 0, so the gauge
                // does not keep a stale high value.
                match crate::notify::queue_usage() {
                    Some(ratio) => {
                        usage_seen = true;
                        telemetry.metrics.record_notify_queue_usage(ratio);
                    }
                    None if usage_seen => telemetry.metrics.record_notify_queue_usage(0.0),
                    None => {}
                }
            }
            if cancel.is_cancelled() {
                break;
            }
        }
    })
}

/// Spawn the overdue-schedule sampler (issue #696).
///
/// Emits the `harvest.schedule.overdue` gauge (`1`/`0` per schedule). So a
/// stalled cron is detected within one cadence grace window, not
/// downstream. Examples are a scheduler loop that does not tick, a
/// `next_run_at` wedged in the past, or an HA claim that never released.
/// It runs on the worker (not the scheduler tick), so a wedged tick cannot
/// suppress its own health signal. A total scheduler outage is still
/// caught here while any worker is alive. Only a total process outage falls
/// back to the absence-of-signal alert. It iterates every shard pool
/// (`pools`), so a schedule wedged on one shard is surfaced while others
/// are healthy (AC5). Skipped entirely when no metrics recorder is
/// configured — the per-shard schedule/execution queries are not free.
#[cfg(feature = "db")]
pub(super) fn spawn_schedule_overdue_sampler(
    // One pool per shard to aggregate over (see `spawn_queue_depth_sampler`).
    pools: Vec<DbPool>,
    cancel: CancellationToken,
    telemetry: Arc<crate::telemetry::TelemetryConfig>,
    poll_interval: Duration,
) -> tokio::task::JoinHandle<()> {
    tokio::spawn(async move {
        if !telemetry.metrics.is_enabled() {
            return;
        }
        // Labels emitted on the previous pass. A series that disappears from a
        // COMPLETE pass (schedule deleted/renamed) is then zeroed instead of
        // sticking at its last value.
        let mut previous_emitted: std::collections::HashSet<ScheduleGaugeKey> =
            std::collections::HashSet::new();
        loop {
            // Sample FIRST, then sleep. An eager pass on startup emits the
            // gauge and learns the adaptive cadence immediately. A worker that
            // starts while a fast schedule is already wedged then detects it
            // within one cadence grace window, not after the initial ceiling
            // sleep.
            let now = jiff::Timestamp::now();
            // Aggregate verdicts across ALL shard pools into one (kind, name) map
            // (overdue if any shard's same-named schedule is overdue) BEFORE
            // emitting, mirroring the queue_depth precedent. This closes the
            // cross-shard last-write-wins masking window a per-pool `.set()`
            // would leave if a name transiently existed on two shards.
            let mut by_key: std::collections::BTreeMap<ScheduleGaugeKey, bool> =
                std::collections::BTreeMap::new();
            // Minimum active cadence across every shard, for the next interval.
            let mut min_cadence: Option<Duration> = None;
            // A pass is COMPLETE only when every shard was queried without error.
            // Any connection or read failure makes it PARTIAL, which gates the
            // disappeared-label cleanup (a shard's schedules are absent then, not
            // deleted).
            let mut pass_complete = true;
            for pool in &pools {
                // Selected against `cancel` (issue #1209). This pass runs
                // before the loop's own cancellation check below. An
                // exhausted shard pool here would otherwise park this task
                // past shutdown. The join in `shutdown_and_cleanup_monitors`
                // would then wait forever. A cancelled pass is incomplete,
                // same as a real acquisition failure, so the rest of this
                // loop iteration treats it identically.
                let get_result = tokio::select! {
                    () = cancel.cancelled() => None,
                    result = pool.get() => Some(result),
                };
                let Some(get_result) = get_result else {
                    pass_complete = false;
                    break;
                };
                let mut conn = match get_result {
                    Ok(conn) => conn,
                    Err(error) => {
                        pass_complete = false;
                        tracing::debug!(
                            error = %error,
                            "schedule overdue sampler could not acquire DB connection"
                        );
                        continue;
                    }
                };
                // A read failure only skips the schedules of that shard. Each schedule
                // lives on one shard, so its gauge holds its last value and is not
                // zero-filled misleadingly.
                match crate::scheduler::overdue_schedule_pass(&mut conn, now).await {
                    Ok(pass) => {
                        for s in pass.samples {
                            let entry = by_key.entry((s.kind, s.name)).or_insert(false);
                            *entry = *entry || s.overdue;
                        }
                        if let Some(step) = pass.min_cadence_step {
                            min_cadence = Some(min_cadence.map_or(step, |cur| cur.min(step)));
                        }
                    }
                    Err(error) => {
                        pass_complete = false;
                        tracing::debug!(error = %error, "schedule overdue sample failed");
                    }
                }
            }
            let current_keys: std::collections::HashSet<ScheduleGaugeKey> =
                by_key.keys().cloned().collect();
            for ((kind, name), overdue) in by_key {
                telemetry
                    .metrics
                    .record_schedule_overdue(&kind, &name, overdue);
            }
            // Zero any label that vanished from a COMPLETE pass (deleted/renamed
            // schedule). Empty on a partial pass, so a transient shard outage
            // never zeroes a genuinely-overdue schedule on the failed shard.
            for (kind, name) in
                crate::worker::labels_to_clear(&previous_emitted, &current_keys, pass_complete)
            {
                telemetry
                    .metrics
                    .record_schedule_overdue(&kind, &name, false);
            }
            // Track emitted labels. On a complete pass, prune to the current set
            // (cleared labels are now 0 and gone). On a partial pass, only grow, so a
            // label that may live on the failed shard is never dropped.
            if pass_complete {
                previous_emitted = current_keys;
            } else {
                previous_emitted.extend(current_keys);
            }

            // Adapt the next sleep to the fleet's fastest active cadence, then
            // sleep (cancellable).
            let interval = crate::worker::next_overdue_sample_interval(min_cadence, poll_interval);
            tokio::select! {
                () = cancel.cancelled() => break,
                () = tokio::time::sleep(interval) => {}
            }
        }
    })
}

/// Spawn the worker slot-occupancy sampler (issue #531).
///
/// Reads `available_permits()` of the two dispatch `Semaphore`s against the
/// *live* dispatch target, on `poll_interval`. It emits the
/// `harvest.worker.slots_in_use` / `harvest.worker.slots_available` gauges,
/// labelled by `slot_type`. This is a pure in-memory read — no DB access, no
/// new lock contention. Skipped entirely when no metrics recorder is
/// configured.
///
/// `*_slot_target` is always present (issue #548). Without a slot tuner, it
/// equals the static `max_concurrent_*` and never changes.
/// `Semaphore::available_permits()` already excludes any tuner-withheld
/// permits, because they are genuinely acquired and held, not merely
/// reserved. So `crate::slot_tuner::slot_occupancy` computes occupancy
/// directly from the live target and the raw available-permits reading. The
/// doc comment of that function says why no separate "subtract withheld"
/// step is needed.
///
/// A poll holds permits across its claim, and no task runs on them.
/// `poll_held` counts those permits. The sampler reads them as available,
/// not as in use. Without that step, a worker that only claims reads as
/// busy.
#[allow(clippy::too_many_arguments)]
pub(super) fn spawn_worker_slot_sampler(
    workflow_semaphore: Arc<Semaphore>,
    workflow_slot_target: Arc<AtomicUsize>,
    activity_semaphore: Arc<Semaphore>,
    activity_slot_target: Arc<AtomicUsize>,
    poll_held: crate::slot_tuner::PollHeldPermits,
    workflow_cache_bytes: Arc<AtomicU64>,
    cancel: CancellationToken,
    telemetry: Arc<crate::telemetry::TelemetryConfig>,
    interval: Duration,
) -> tokio::task::JoinHandle<()> {
    tokio::spawn(async move {
        // Workers that share a recorder publish the sum of their caches. The
        // guard drops with the task, so a stopped worker leaves the sum.
        let cache = super::cache_gauge::CacheGaugeGuard::join(
            Arc::clone(&telemetry.metrics),
            workflow_cache_bytes,
        );
        loop {
            tokio::select! {
                biased;
                () = cancel.cancelled() => break,
                () = tokio::time::sleep(interval) => {}
            }

            cache.sample();

            // UFCS form, so a diesel `RunQueryDsl::load` import can never
            // shadow `AtomicUsize::load` here.
            let wf_target = AtomicUsize::load(&workflow_slot_target, Ordering::Relaxed);
            let (wf_free, wf_held) = poll_held.reading(SlotType::Workflow, || {
                workflow_semaphore.available_permits()
            });
            let (wf_in_use, wf_available) =
                crate::slot_tuner::slot_occupancy(wf_target, wf_free, wf_held);
            telemetry
                .metrics
                .record_worker_slots(SlotType::Workflow, wf_in_use, wf_available);

            // Activity read is a separate snapshot; cross-type totals may reflect
            // different instants when a task is dispatched between the two reads.
            let act_target = AtomicUsize::load(&activity_slot_target, Ordering::Relaxed);
            let (act_free, act_held) = poll_held.reading(SlotType::Activity, || {
                activity_semaphore.available_permits()
            });
            let (act_in_use, act_available) =
                crate::slot_tuner::slot_occupancy(act_target, act_free, act_held);
            telemetry
                .metrics
                .record_worker_slots(SlotType::Activity, act_in_use, act_available);
        }
    })
}

/// Spawn the loop that keeps the run-default overrides current (issue #2387).
///
/// The start paths of a worker read the cache of its registry and send no
/// query. So a worker with no scheduler still needs this loop. The loop reads
/// the default pool, which holds the override table. A failed refresh keeps
/// the last snapshot, and the next period retries.
///
/// Dropping the returned guard aborts the task.
#[cfg(feature = "db")]
pub(super) fn spawn_run_defaults_refresh(
    cache: Arc<crate::run_defaults::RunDefaultsCache>,
    pool: DbPool,
) -> AbortOnDrop {
    AbortOnDrop::new(tokio::spawn(async move {
        loop {
            match pool.get().await {
                Ok(mut conn) => {
                    if let Err(error) = cache.refresh_if_stale(&mut conn).await {
                        tracing::warn!(
                            error = %error,
                            "harvest: could not refresh run-default overrides; \
                             keeping the last snapshot"
                        );
                    }
                }
                Err(error) => tracing::warn!(
                    error = %error,
                    "harvest: no connection to refresh run-default overrides"
                ),
            }
            tokio::time::sleep(crate::run_defaults::RUN_DEFAULTS_TTL).await;
        }
    }))
}

/// Spawn the cross-region DR sampler (issue #954).
///
/// One task, three jobs, all on the same cadence and all per shard:
///
/// 1. **Self-fence.** Re-check the pinned generation of this worker. On a
///    mismatch, the worker has lost write authority for that shard. Count
///    it, say so at `ERROR`, and shut the whole worker down. This runs
///    **first**, before the beat. The watermark is a write, and a worker
///    that has just been fenced must not still write to the tables of the
///    promoted primary.
/// 2. **Beat.** Write a replication watermark — a wall-clock instant stamped
///    against the current WAL position. It lets the byte position of a
///    standby translate into a measured RPO. It also keeps WAL moving on an
///    idle primary, so an idle deployment reports a live RPO and not a
///    spuriously growing one.
/// 3. **Measure.** Read the replication views and emit the RPO gauges. The
///    lag gauge is emitted **only when the RPO is actually known**. The
///    standby count is emitted always, because `0` is the "replication is
///    down" signal and a lag gauge cannot express it.
///
/// # Why the whole worker, and not just that shard
///
/// A fence means another region owns this data now. A worker that keeps
/// polling sibling shards is half-live. Its fleet membership, capability
/// evidence and session state are all still advertised. On a single-shard
/// deployment, it looks the same as a healthy one. Stopping is
/// also what makes the failover runbook's "old-region workers self-fence on
/// reconnect" a fact rather than a hope. A worker that has stopped is loudly
/// visible; a worker that is quietly claiming nothing is not.
///
/// The pin is **never** refreshed from the database. Adopting the new
/// generation would let a stale worker rejoin the fleet that just evicted
/// it. That is exactly the split-brain the epoch exists to prevent.
#[cfg(feature = "db")]
pub(super) fn spawn_replication_sampler(
    targets: Vec<(crate::types::ShardId, DbPool)>,
    cancel: CancellationToken,
    telemetry: Arc<crate::telemetry::TelemetryConfig>,
    interval: Duration,
    watermark_retain: Duration,
    slot_prefix: String,
) -> tokio::task::JoinHandle<()> {
    tokio::spawn(async move {
        loop {
            tokio::select! {
                () = cancel.cancelled() => break,
                () = tokio::time::sleep(interval) => {}
            }
            if cancel.is_cancelled() {
                break;
            }

            for (shard_id, shard_pool) in &targets {
                match sample_one_shard(
                    *shard_id,
                    shard_pool,
                    &telemetry,
                    watermark_retain,
                    interval,
                    &slot_prefix,
                    &cancel,
                )
                .await
                {
                    ShardSample::Fenced => {
                        // Shutdown skips its database writes after this. See
                        // `FenceRegistry::is_fenced_out` (issue #1823).
                        crate::replication::FenceRegistry::mark_fenced_out();
                        cancel.cancel();
                        return;
                    }
                    // Issue #1426: the loop received a cancellation signal
                    // while acquiring this shard's connection. Abandon the
                    // remaining targets this tick rather than keep probing
                    // them one by one against an already-cancelled token.
                    ShardSample::Cancelled => break,
                    ShardSample::Continue => {}
                }
            }
        }
    })
}

/// What one shard's DR sample concluded.
#[cfg(feature = "db")]
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum ShardSample {
    /// Sampled (or skipped for an unreachable pool); keep going.
    Continue,
    /// This worker has lost write authority for the shard. The caller stops
    /// the **whole** worker — see `spawn_replication_sampler`.
    Fenced,
    /// The loop received a cancellation signal while acquiring this
    /// shard's connection (issue #1426). The caller stops sampling the
    /// remaining targets this tick.
    Cancelled,
}

/// One shard's DR sample: self-fence check, watermark beat, gauges.
///
/// The ordering commentary that matters lives here, with the steps it
/// describes. That is why the function stays whole, past the line limit,
/// with the cancel-aware acquisition of issue #1426.
#[cfg(feature = "db")]
#[allow(clippy::too_many_lines)]
async fn sample_one_shard(
    shard_id: crate::types::ShardId,
    shard_pool: &DbPool,
    telemetry: &Arc<crate::telemetry::TelemetryConfig>,
    watermark_retain: Duration,
    sample_interval: Duration,
    slot_prefix: &str,
    cancel: &CancellationToken,
) -> ShardSample {
    let shard_u16 = u16::try_from(shard_id.as_i32()).unwrap_or(0);
    // Selected against `cancel` (issue #1426): an unselected `pool.get()`
    // here can park shutdown forever.
    let get_result = tokio::select! {
        () = cancel.cancelled() => None,
        result = shard_pool.get() => Some(result),
    };
    let Some(get_result) = get_result else {
        return ShardSample::Cancelled;
    };
    let Ok(mut conn) = get_result else {
        // The liveness signals of the worker itself already cover a pool that
        // cannot be reached. A DR sample is not worth a second alarm for the
        // same condition.
        return ShardSample::Continue;
    };
    // The group covers every pinned shard colocated with this one (issue
    // #1823), so a bump of a colocated peer stops this worker too.
    match crate::replication::assert_fence_group(&mut conn, shard_id).await {
        Ok(()) => {}
        Err(crate::error::HarvestError::ShardFenced {
            shard_id: fenced,
            pinned,
            current,
        }) => {
            telemetry.metrics.record_shard_fenced(shard_u16);
            tracing::error!(
                shard_id = fenced,
                pinned_generation = pinned,
                current_generation = ?current,
                "FENCED: this worker is pinned to a superseded shard generation and \
                 another region now holds write authority. Shutting down. Do NOT \
                 restart against the old region — see \
                 docs/runbooks/cross-region-failover.md"
            );
            return ShardSample::Fenced;
        }
        // A generation row this process did not pin (issue #1823). Claims
        // already fail closed. The worker stops, and a restart pins the row.
        Err(crate::error::HarvestError::Config(message)) => {
            telemetry.metrics.record_shard_fenced(shard_u16);
            tracing::error!(
                shard_id = shard_id.as_i32(),
                %message,
                "stopping: this database holds a shard row this process did not pin. \
                 Restart the process to pin it."
            );
            return ShardSample::Fenced;
        }
        Err(error) => {
            // A transient failure to *read* the fence is not a
            // fence. The claim and persist paths enforce fencing
            // structurally regardless. So the safe response here is
            // to log and retry next tick, not to take a healthy
            // fleet down on a blip.
            tracing::warn!(
                shard_id = %shard_id.as_i32(),
                error = %error,
                "DR fence re-check failed; the claim and persist gates still apply"
            );
        }
    }

    if let Err(error) = crate::replication::record_replication_heartbeat(
        &mut conn,
        shard_id,
        watermark_retain,
        sample_interval,
    )
    .await
    {
        tracing::debug!(
            shard_id = %shard_id.as_i32(),
            error = %error,
            "replication watermark write failed"
        );
    }

    match crate::replication::query_replication_status(&mut conn, shard_id, slot_prefix).await {
        Ok(crate::replication::ReplicationStatus::Unavailable { reason }) => {
            // The views could not be read — almost always a missing
            // `GRANT pg_monitor`. Emit no RPO or standby gauge. Zero
            // standbys here would page on-call with "replication is
            // down" for a configuration gap. The topology doc promises
            // that this degrades the signal, not the engine.
            // A Prometheus gauge keeps exporting its last value
            // until it is changed. So a skipped emit of the RPO and
            // standby gauges does NOT make them stale. It freezes
            // them at the last healthy reading, and the shard goes on
            // looking fine. The availability gauge below breaks that
            // freeze, and the warning says why.
            telemetry
                .metrics
                .record_replication_observable(shard_u16, false);
            tracing::warn!(
                shard_id = %shard_id.as_i32(),
                reason = %reason,
                "replication views unreadable; RPO signal unavailable for this shard \
                 (a `GRANT pg_monitor` is usually what is missing)"
            );
        }
        Ok(status) => {
            telemetry
                .metrics
                .record_replication_observable(shard_u16, true);
            // Always emitted once the views ARE readable: `0`
            // standbys is the signal that replication is down, and
            // no lag value can carry it.
            telemetry
                .metrics
                .record_replication_standbys(shard_u16, status.connected_standbys() as u64);
            if let Some(bytes) = status.max_lag_bytes() {
                telemetry
                    .metrics
                    .record_replication_lag_bytes(shard_u16, bytes);
            }
            // Emitted ONLY when known. Publishing 0.0 for "unknown"
            // would read as a perfect RPO for replication that is
            // dead — see METRIC_REPLICATION_LAG_SECONDS.
            let rpo_seconds = status.rpo_seconds();
            if let Some(seconds) = rpo_seconds {
                telemetry
                    .metrics
                    .record_replication_lag_seconds(shard_u16, seconds);
            }
            // Emitted every tick the views are readable, `known = false`
            // included (issue #954). A Prometheus gauge keeps
            // exporting its last value. Merely skipping the lag gauge above
            // when the RPO is unknown does not make the dashboard stale. It
            // instead freezes the dashboard at the last healthy reading.
            // This gauge is the signal that breaks that freeze for the
            // "views readable, RPO unmeasurable" case.
            // `record_replication_observable`'s `false` arm does not cover
            // that case.
            telemetry
                .metrics
                .record_replication_rpo_known(shard_u16, rpo_seconds.is_some());
        }
        Err(error) => {
            tracing::debug!(
                shard_id = %shard_id.as_i32(),
                error = %error,
                "replication status query failed"
            );
        }
    }

    if let Ok(Some(generation)) = crate::replication::current_generation(&mut conn, shard_id).await
    {
        telemetry
            .metrics
            .record_shard_generation(shard_u16, generation.as_i64());
    }

    ShardSample::Continue
}

/// Spawn the stranded-work sampler (issue #522).
///
/// Iterates every shard visible through the pool, not just the shards this
/// worker is assigned to. So a writable shard with queued work and no
/// covering worker is caught even when this worker is not assigned to it.
///
/// Per-queue coverage: for each shard, the sampler loads the per-queue
/// claimable pending counts. It then checks which of those queues have at
/// least one healthy active worker assigned to the shard. Tasks on queues
/// with no such worker are counted as stranded and emitted via
/// `harvest.shard.stranded_pending`.
#[cfg(feature = "db")]
#[allow(clippy::too_many_lines, clippy::too_many_arguments)]
pub(super) fn spawn_stranded_work_sampler(
    sharded_pool: crate::shard::ShardedDbPool,
    freshness_window: Duration,
    cancel: CancellationToken,
    telemetry: Arc<crate::telemetry::TelemetryConfig>,
    interval: Duration,
    // Static set of activity names with a circuit-breaker policy; these skip the
    // rate-limit gate at claim, so they stay claimable with an empty bucket.
    circuit_breaker_activities: Vec<String>,
    // Map of activity_name → required_capabilities JSON for activities that
    // declare `requires`; back-fills the eligibility gate for un-snapshotted rows.
    activity_requirements: std::collections::HashMap<String, serde_json::Value>,
    election: crate::gauge_election::GaugeElection,
) -> tokio::task::JoinHandle<()> {
    tokio::spawn(async move {
        // Iterate ALL shards so unassigned writable shards with stranded
        // work are surfaced, not just the shards this worker covers.
        let shards: Vec<GaugeShard> = sharded_pool
            .iter_shards()
            .map(|(shard_id, pool)| GaugeShard {
                shard: shard_id,
                fence: Some(shard_id),
                pool: pool.clone(),
            })
            .collect();
        // A map has no order, so the key reads it sorted.
        let requirements: std::collections::BTreeMap<&String, &serde_json::Value> =
            activity_requirements.iter().collect();
        let inputs = serde_json::json!({
            "circuit_breakers": sorted_set(&circuit_breaker_activities),
            "requirements": requirements,
            "freshness_ms": u64::try_from(freshness_window.as_millis()).unwrap_or(u64::MAX),
        });
        let mut slots = gauge_slots(
            &election,
            crate::gauge_election::GaugeSampler::StrandedWork,
            &inputs,
            &shards,
        );
        loop {
            tokio::select! {
                () = cancel.cancelled() => break,
                () = tokio::time::sleep(interval) => {}
            }
            if cancel.is_cancelled() {
                break;
            }

            for (shard, slot) in shards.iter().zip(slots.iter_mut()) {
                let shard_id = shard.shard;
                let shard_u16 = u16::try_from(shard_id.as_i32()).unwrap_or(0);
                // Selected against `cancel`: an unselected `pool.get()` here
                // can park shutdown forever. Cancellation abandons the
                // remaining shards this tick, same as the multi-pool samplers
                // above.
                let get_result = tokio::select! {
                    () = cancel.cancelled() => break,
                    result = shard.pool.get() => result,
                };
                let mut conn = match get_result {
                    Ok(conn) => conn,
                    Err(error) => {
                        tracing::debug!(
                            shard_id = %shard_id.as_i32(),
                            error = %error,
                            "stranded-work sampler could not acquire DB connection"
                        );
                        continue;
                    }
                };
                // The elected worker computes the count. The others use its row.
                let sampled = slot
                    .sample(&mut conn, &*telemetry.metrics, async |conn| {
                        stranded_pending_on_shard(
                            conn,
                            shard_id,
                            freshness_window,
                            &circuit_breaker_activities,
                            &activity_requirements,
                        )
                        .await
                    })
                    .await;
                match sampled {
                    Ok((stranded, _role)) => {
                        telemetry
                            .metrics
                            .record_shard_stranded_pending(shard_u16, stranded);
                    }
                    // A failed read skips the emit, so the gauge holds.
                    Err(error) => {
                        tracing::debug!(
                            shard_id = %shard_id.as_i32(),
                            error = %error,
                            "stranded-work sample failed"
                        );
                    }
                }
            }
        }
        release_gauge_slots(&mut slots, &shards).await;
    })
}

/// The claimable pending tasks on one shard that no covering live worker can
/// claim.
///
/// One connection runs the three reads in turn. A failed demand or worker
/// read fails the sample. A failed compatibility read falls back to an empty
/// set, so the exact-match rule still applies.
#[cfg(feature = "db")]
async fn stranded_pending_on_shard(
    conn: &mut AsyncPgConnection,
    shard_id: crate::types::ShardId,
    freshness_window: Duration,
    circuit_breaker_activities: &[String],
    activity_requirements: &std::collections::HashMap<String, serde_json::Value>,
) -> HarvestResult<u64> {
    // Claimable pending demands for this shard, grouped by
    // (queue, required_capabilities, ...) so coverage can honour the
    // same eligibility claim_task enforces.
    let mut demands =
        crate::queue::claimable_pending_demand_by_queue(conn, circuit_breaker_activities).await?;

    // Back-fill effective requirements for activity rows that did not
    // snapshot required_capabilities (legacy/manual enqueues). The
    // coverage check below then applies the same activity eligibility
    // claim_task's $6 gate enforces.
    crate::queue::apply_activity_requirements(&mut demands, activity_requirements);

    if demands.is_empty() {
        // No claimable work. A 0 resets the gauge cleanly.
        return Ok(0);
    }

    // Healthy active workers assigned to this shard. Kept whole (not
    // collapsed to queue names) so the capability check below can see
    // each worker's polled queues *and* labels.
    let filters = crate::workers::WorkerFilters {
        status: Some(crate::workers::WorkerStatus::Active.as_str().to_string()),
        shard_id: Some(shard_id.as_i32()),
        health: Some(crate::workers::WorkerHealth::Healthy),
        limit: i64::MAX,
        ..Default::default()
    };
    let covering_workers = crate::workers::list_workers(conn, &filters, freshness_window).await?;

    // Build compatibility set for this shard (build routing).
    // Used to honour the same required_build_id eligibility
    // claim_task enforces. On load failure fall back to an empty set
    // (the exact-match rule still applies).
    let compat_set = crate::build_routing::load_compat_set(conn)
        .await
        .unwrap_or_default();

    // A demand is covered when some covering worker polls its queue.
    // That worker also satisfies its required_capabilities (the
    // same Exact/In label match claim_task applies). It is
    // build-eligible for its required_build_id (the same exact or
    // compatible rule). When an unexpired sticky lease holds the
    // row, it *is* the lease owner, because only the owner can
    // claim until the lease expires. All
    // constraints are checked against the *same* worker so a task
    // needing several is not falsely covered by different workers
    // each satisfying only one. No requirement ⇒ that dimension is
    // trivially satisfied; unparseable capabilities fall back to the
    // other dimensions so the sampler never fabricates a
    // false-positive stranded signal.
    let demand_covered = |demand: &crate::queue::ClaimablePendingDemand| -> bool {
        let reqs = demand.required_capabilities.as_ref().and_then(|caps| {
            serde_json::from_value::<Vec<crate::eligibility::Requirement>>(caps.clone()).ok()
        });
        covering_workers.iter().any(|w| {
            let polls_queue = w.worker.queues.as_array().is_some_and(|qs| {
                qs.iter()
                    .any(|v| v.as_str() == Some(demand.queue_name.as_str()))
            });
            if !polls_queue {
                return false;
            }
            if demand
                .sticky_owner
                .as_deref()
                .is_some_and(|owner| owner != w.worker.worker_id)
            {
                return false;
            }
            if !compat_set.is_eligible(&w.worker.build_id, demand.required_build_id.as_deref()) {
                return false;
            }
            reqs.as_ref().is_none_or(|reqs| {
                let labels = crate::payload_codec::string_valued_labels(&w.worker.labels);
                crate::eligibility::matches_requirements(reqs, &labels)
            })
        })
    };

    // Sum pending tasks across demands no covering worker can claim.
    let stranded: u64 = demands
        .iter()
        .filter(|demand| !demand_covered(demand))
        .map(|demand| u64::try_from(demand.count).unwrap_or(0))
        .sum();
    Ok(stranded)
}

/// Spawn the bounded-pause auto-resume scanner (issue #383).
///
/// Periodically force-resumes executions paused longer than
/// `max_workflow_pause_duration` so orphaned pauses cannot accumulate. Runs at
/// the worker heartbeat cadence (background maintenance, off the hot path).
pub(super) fn spawn_pause_auto_resumer(
    pool: DbPool,
    cancel: CancellationToken,
    interval: Duration,
    max_pause_duration: Duration,
    telemetry: Arc<crate::telemetry::TelemetryConfig>,
    shard: Option<crate::types::ShardId>,
) -> tokio::task::JoinHandle<()> {
    // Issue #797: declare the loop before its first iteration so the
    // `scanner_liveness` check expects it and grants it boot grace. The shard
    // is carried so a multi-shard worker's snapshot can name WHICH shard's
    // auto-resumer wedged -- the tick counter carries no shard label.
    let owner = crate::scanner_health::register_scanner_for_shard(
        &*telemetry.metrics,
        crate::scanner_health::Scanner::PauseAutoResume,
        interval,
        shard,
    );
    // Keep the worker dispatch binding for hints (issue #1431).
    crate::dispatch::spawn_bound(async move {
        loop {
            tokio::select! {
                () = cancel.cancelled() => break,
                () = tokio::time::sleep(interval) => {}
            }
            // Issue #1823: a held shard skips the tick before it takes a connection.
            // It can be an unreachable standby, so a checkout could wait on it.
            if crate::replication::shard_writes_held(shard) {
                // The loop is still alive, so a skipped tick still counts.
                crate::scanner_health::record_scanner_tick(&*telemetry.metrics, owner);
                continue;
            }

            // Selected against `cancel` (issue #1426). See the comment
            // above `spawn_worker_heartbeat`'s own `pool.get()` call for
            // why an unselected acquisition here can park shutdown
            // forever.
            let get_result = tokio::select! {
                () = cancel.cancelled() => break,
                result = pool.get() => result,
            };
            // The fence opens only after the checkout. A tick that waits for a
            // connection holds no barrier, so pool pressure cannot block a bump. The
            // tick runs under the barrier of this shard and each pinned shard
            // colocated with it. A fenced shard skips the tick, and a lost barrier
            // stops it.
            let Some(fence) = crate::replication::begin_shard_tick(&pool, shard).await else {
                // The loop is still alive, so a skipped tick still counts.
                crate::scanner_health::record_scanner_tick(&*telemetry.metrics, owner);
                continue;
            };
            match get_result {
                Ok(mut conn) => {
                    match crate::replication::run_fenced_pass(
                        &fence,
                        Box::pin(async {
                            // Issue #1823: the older connection joins the pass.
                            // A lost guard then ends its backend.
                            let _member =
                                crate::replication::join_fenced_pass(&pool, &mut conn).await;
                            crate::execution::auto_resume_expired_pauses(
                                &mut conn,
                                max_pause_duration,
                                &*telemetry.metrics,
                            )
                            .await
                        }),
                    )
                    .await
                    .and_then(|done| done)
                    {
                        Ok(n) if n > 0 => {
                            tracing::warn!(resumed = n, "auto-resumed over-long paused executions");
                        }
                        Ok(_) => {}
                        Err(e) => {
                            tracing::error!(error = %e, "pause auto-resume scan failed");
                        }
                    }
                }
                Err(e) => {
                    tracing::error!(error = %e, "failed to acquire DB connection for pause auto-resume");
                }
            }

            // Issue #797: unconditional end-of-iteration liveness tick.
            crate::scanner_health::record_scanner_tick(&*telemetry.metrics, owner);

            if cancel.is_cancelled() {
                break;
            }
        }
        // Issue #797: a graceful stop retires this loop from the expected
        // scanner set. A panic unwinds past here, so a panicked loop stays
        // registered and correctly ages into `Wedged`.
        crate::scanner_health::deregister_scanner(owner);
    })
}

#[cfg(all(test, feature = "pq-tls"))]
mod tls_sampler_tests {
    use std::sync::{Arc, Mutex};
    use std::time::Duration;

    use tokio_util::sync::CancellationToken;

    use crate::telemetry::{MetricsRecorder, TelemetryConfig};

    /// Keeps each TLS sample of the sampler.
    #[derive(Default)]
    struct TlsSamples(Mutex<Vec<(u64, u64, u64)>>);

    impl MetricsRecorder for TlsSamples {
        fn record_tls_key_exchanges(&self, post_quantum: u64, classical: u64, refused: u64) {
            self.0
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner)
                .push((post_quantum, classical, refused));
        }
    }

    /// Issue #2920: the dispatch sampler exports the `kx_stats` totals.
    #[tokio::test]
    async fn the_dispatch_sampler_exports_the_tls_key_exchange_totals() {
        let samples = Arc::new(TlsSamples::default());
        let telemetry = Arc::new(
            TelemetryConfig::builder()
                .metrics(Arc::clone(&samples) as Arc<dyn MetricsRecorder>)
                .build(),
        );
        let cancel = CancellationToken::new();
        let handle = super::spawn_dispatch_metrics_sampler(
            cancel.clone(),
            telemetry,
            Duration::from_millis(5),
        );
        for _ in 0..200 {
            if !samples.0.lock().expect("samples").is_empty() {
                break;
            }
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        cancel.cancel();
        handle.await.expect("the sampler ends");
        let stats = crate::pq_tls::kx_stats();
        let first = samples.0.lock().expect("samples").first().copied();
        let (post_quantum, classical, refused) = first.expect("one TLS sample");
        // Another test of this binary may add an exchange between the two reads.
        assert!(post_quantum <= stats.post_quantum);
        assert!(classical <= stats.classical);
        assert!(refused <= stats.refused);
    }
}
