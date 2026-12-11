//! Database pool gauges and poller guards.

use super::config::DbPool;
use super::owner_loop::AbortOnDrop;
use std::sync::Arc;
use std::time::Duration;
use tokio_util::sync::CancellationToken;

/// Spawn the DB-pool gauge sampler (issue #1815).
///
/// Each tick reads `Pool::status()` for every `(shard, pool)` pair. That read
/// takes no connection and runs no query. A pool that two colocated shards
/// share reports under both shard labels.
///
/// Dropping the returned guard aborts the task. The task leaves the gauge
/// registry on every exit, an abort or a panic included.
pub(super) fn spawn_db_pool_sampler(
    pools: Vec<(u16, DbPool)>,
    cancel: CancellationToken,
    telemetry: Arc<crate::telemetry::TelemetryConfig>,
    interval: Duration,
) -> AbortOnDrop {
    AbortOnDrop::new(tokio::spawn(async move {
        let sampled = SampledPoolsGuard::join(Arc::clone(&telemetry.metrics), pools);
        loop {
            tokio::select! {
                biased;
                () = cancel.cancelled() => break,
                () = tokio::time::sleep(interval) => {}
            }
            sampled.sample();
        }
    }))
}

/// The pools one sampler reads, joined to the gauge registry (issue #1815).
///
/// The drop leaves the registry. So a sampler that is aborted, or that
/// panics, cannot leave its last values in the shard's sum.
struct SampledPoolsGuard {
    metrics: Arc<dyn crate::telemetry::MetricsRecorder>,
    pools: Vec<(u16, DbPool)>,
}

impl SampledPoolsGuard {
    fn join(
        metrics: Arc<dyn crate::telemetry::MetricsRecorder>,
        pools: Vec<(u16, DbPool)>,
    ) -> Self {
        for (shard, pool) in &pools {
            pool_gauge_update(&metrics, *shard, pool_identity(pool), PoolGaugeChange::Join);
        }
        Self { metrics, pools }
    }

    fn sample(&self) {
        for (shard, pool) in &self.pools {
            let (in_use, idle) = pool_occupancy(&pool.status());
            let change = PoolGaugeChange::Sample { in_use, idle };
            pool_gauge_update(&self.metrics, *shard, pool_identity(pool), change);
        }
    }
}

impl Drop for SampledPoolsGuard {
    fn drop(&mut self) {
        for (shard, pool) in &self.pools {
            let change = PoolGaugeChange::Leave;
            pool_gauge_update(&self.metrics, *shard, pool_identity(pool), change);
        }
    }
}

/// A stable identity for one pool across all its clones (issue #1815): the
/// address of its manager, which lives in the pool's shared state. A sampler
/// holds a clone, so the address is not reused while the sampler runs.
fn pool_identity(pool: &DbPool) -> usize {
    std::ptr::from_ref(pool.manager()) as usize
}

/// One pool's last sample, and how many samplers read it (issue #1815).
#[derive(Debug, Default, Clone, Copy)]
pub(super) struct SampledPool {
    samplers: usize,
    in_use: u64,
    idle: u64,
}

/// One sampler event on one pool (issue #1815).
#[derive(Debug, Clone, Copy)]
pub(super) enum PoolGaugeChange {
    /// A sampler starts to read the pool. It emits nothing.
    Join,
    /// A sampler read the pool's connection counts.
    Sample { in_use: u64, idle: u64 },
    /// A sampler stops. The last one to leave removes the pool from the sum.
    Leave,
}

/// The sampled pools behind each `(sink, shard)` gauge pair (issue #1815).
type SampledPools =
    std::collections::HashMap<(usize, u16), std::collections::HashMap<usize, SampledPool>>;

/// The DB-pool gauges, per sink and shard (issue #1815).
///
/// The gauges carry only a `shard` label. Two runtimes in one process can feed
/// one sink with separate pools for the same shard. Each would otherwise
/// overwrite the other's value. So `in_use` reports the sum over the distinct
/// pools, and a pool that two samplers read counts once. `idle` reports the
/// sum too, except that it reads 0 while any of the pools is exhausted. The
/// `harvest_db_pool_idle == 0` alert then still fires for that pool.
pub(super) static POOL_GAUGES: std::sync::LazyLock<std::sync::Mutex<SampledPools>> =
    std::sync::LazyLock::new(std::sync::Mutex::default);

/// Apply `change` and emit the shard's summed gauges (issue #1815).
///
/// The emit runs under the lock, so concurrent samplers emit in update order.
/// A join emits nothing, because it has no sample yet. When the last pool of
/// a shard leaves, the gauges read 0.
#[allow(clippy::significant_drop_tightening)]
pub(super) fn pool_gauge_update(
    metrics: &Arc<dyn crate::telemetry::MetricsRecorder>,
    shard: u16,
    pool: usize,
    change: PoolGaugeChange,
) {
    let key = (crate::telemetry::recorder_key(metrics), shard);
    let mut gauges = POOL_GAUGES
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    let pools = gauges.entry(key).or_default();
    match change {
        PoolGaugeChange::Join => {
            pools.entry(pool).or_default().samplers += 1;
            return;
        }
        PoolGaugeChange::Sample { in_use, idle } => {
            let sampled = pools.entry(pool).or_default();
            sampled.in_use = in_use;
            sampled.idle = idle;
        }
        PoolGaugeChange::Leave => {
            if let Some(sampled) = pools.get_mut(&pool) {
                sampled.samplers = sampled.samplers.saturating_sub(1);
                if sampled.samplers == 0 {
                    pools.remove(&pool);
                }
            }
        }
    }
    let in_use = pools.values().map(|p| p.in_use).sum();
    // An exhausted pool lends out connections and holds none idle. A sum with
    // a healthy pool would hide it, so the shard then reads 0 idle.
    let exhausted = pools.values().any(|p| p.in_use > 0 && p.idle == 0);
    let idle = if exhausted {
        0
    } else {
        pools.values().map(|p| p.idle).sum()
    };
    if pools.is_empty() {
        gauges.remove(&key);
    }
    metrics.record_db_pool(shard, in_use, idle);
}

/// Split a deadpool status into `(in_use, idle)` connections (issue #1815).
///
/// `size` counts open connections and `available` counts the idle ones.
/// Callers that wait are in `waiting`, not in `available`. The clamp keeps the
/// subtraction safe if a racy snapshot reads more idle than open connections.
pub(super) fn pool_occupancy(status: &deadpool::Status) -> (u64, u64) {
    let idle = status.available.min(status.size);
    let in_use = status.size - idle;
    (in_use as u64, idle as u64)
}

/// One recorder's running poll loops per queue (issue #1815). The entry holds
/// the recorder, so its address stays unique while the entry lives. The entry
/// leaves the registry when its last loop ends.
type RecorderPollers = (
    Arc<dyn crate::telemetry::MetricsRecorder>,
    std::collections::HashMap<String, u64>,
);

/// Running poll loops per queue, per metrics recorder (issue #1815).
///
/// The gauge has no worker label, and two `Worker`s in one process can share
/// one recorder. A per-worker count would let one worker's drain write 0 over
/// a peer that still polls. So workers that share a recorder share a count. A
/// runtime with its own recorder gets its own count, keyed by
/// [`crate::telemetry::recorder_key`].
pub(super) static POLLERS_BY_RECORDER: std::sync::LazyLock<
    std::sync::Mutex<std::collections::HashMap<usize, RecorderPollers>>,
> = std::sync::LazyLock::new(std::sync::Mutex::default);

/// Counts one running claim loop and keeps `harvest.worker.pollers` current
/// (issue #1815).
///
/// The guard sets the gauge when its loop starts and again when the loop
/// ends. So a drained worker reads 0 at once, with no wait for a sampler tick.
pub(super) struct PollerGuard {
    queues: Vec<String>,
    metrics: Arc<dyn crate::telemetry::MetricsRecorder>,
}

impl PollerGuard {
    /// Counts one loop on each distinct queue in `queues` and emits the counts.
    pub(super) fn new(
        queues: &[String],
        metrics: &Arc<dyn crate::telemetry::MetricsRecorder>,
    ) -> Self {
        let mut queues = queues.to_vec();
        queues.sort_unstable();
        queues.dedup();
        let guard = Self {
            queues,
            metrics: Arc::clone(metrics),
        };
        guard.adjust(true);
        guard
    }

    /// Add or remove this loop from each of its queues and emit the counts.
    ///
    /// The lock stays held while the counts go out. Two loops that start or
    /// stop together then emit in count order, so the last write is current.
    #[allow(clippy::significant_drop_tightening)]
    fn adjust(&self, start: bool) {
        let mut by_recorder = POLLERS_BY_RECORDER
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let (_, counts) = by_recorder
            .entry(crate::telemetry::recorder_key(&self.metrics))
            .or_insert_with(|| (Arc::clone(&self.metrics), std::collections::HashMap::new()));
        for queue in &self.queues {
            let count = counts.entry(queue.clone()).or_insert(0);
            *count = if start {
                count.saturating_add(1)
            } else {
                count.saturating_sub(1)
            };
            self.metrics.record_worker_pollers(queue, *count);
        }
        // A recorder with no running loop leaves the registry, so a process
        // that starts and stops many runtimes does not grow it without bound.
        counts.retain(|_, count| *count > 0);
        if counts.is_empty() {
            by_recorder.remove(&crate::telemetry::recorder_key(&self.metrics));
        }
    }
}

impl Drop for PollerGuard {
    fn drop(&mut self) {
        self.adjust(false);
    }
}
