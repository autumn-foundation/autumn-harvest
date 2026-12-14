//! The summed workflow cache gauge of each metrics sink.
//!
//! `harvest.workflow.cache_bytes` has no worker label. Two `Worker`s in one
//! process can share one recorder. Each would otherwise write its own cache
//! over the other, so an idle worker could read 0 over a full cache. So each
//! sampler publishes the sum over the caches of its sink. The key is
//! [`crate::telemetry::recorder_key`], as for the poller and pool gauges.

use std::collections::HashMap;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, LazyLock, Mutex, PoisonError};

use crate::telemetry::MetricsRecorder;

/// One cache counter, and how many samplers read it.
struct SampledCache {
    bytes: Arc<AtomicU64>,
    samplers: usize,
}

/// The caches of one sink. The entry holds the recorder, so an address key
/// stays unique while the entry lives.
type SinkCaches = (Arc<dyn MetricsRecorder>, Vec<SampledCache>);

/// The sampled caches of each sink.
static CACHE_GAUGES: LazyLock<Mutex<HashMap<usize, SinkCaches>>> = LazyLock::new(Mutex::default);

/// One sampler, joined to the caches of its sink.
///
/// The drop leaves the registry and publishes the new sum. So a stopped,
/// aborted or panicked sampler takes its bytes out of the gauge at once.
pub(super) struct CacheGaugeGuard {
    metrics: Arc<dyn MetricsRecorder>,
    bytes: Arc<AtomicU64>,
}

impl CacheGaugeGuard {
    /// Join the caches of the sink of `metrics`. A join publishes nothing.
    pub(super) fn join(metrics: Arc<dyn MetricsRecorder>, bytes: Arc<AtomicU64>) -> Self {
        let mut gauges = CACHE_GAUGES.lock().unwrap_or_else(PoisonError::into_inner);
        let (_, caches) = gauges
            .entry(crate::telemetry::recorder_key(&metrics))
            .or_insert_with(|| (Arc::clone(&metrics), Vec::new()));
        match caches.iter_mut().find(|c| Arc::ptr_eq(&c.bytes, &bytes)) {
            Some(cache) => cache.samplers += 1,
            None => caches.push(SampledCache {
                bytes: Arc::clone(&bytes),
                samplers: 1,
            }),
        }
        drop(gauges);
        Self { metrics, bytes }
    }

    /// Publish the summed bytes of the sink. A cache that two samplers read
    /// counts once.
    pub(super) fn sample(&self) {
        self.publish(false);
    }

    /// Publish the sum, after this sampler leaves when `leave` is set.
    ///
    /// The publish runs under the lock. Concurrent samplers then publish in
    /// update order, so the last write is current.
    #[allow(clippy::significant_drop_tightening)]
    fn publish(&self, leave: bool) {
        let key = crate::telemetry::recorder_key(&self.metrics);
        let mut gauges = CACHE_GAUGES.lock().unwrap_or_else(PoisonError::into_inner);
        let Some((_, caches)) = gauges.get_mut(&key) else {
            return;
        };
        if leave
            && let Some(at) = caches
                .iter()
                .position(|c| Arc::ptr_eq(&c.bytes, &self.bytes))
        {
            caches[at].samplers = caches[at].samplers.saturating_sub(1);
            if caches[at].samplers == 0 {
                caches.swap_remove(at);
            }
        }
        // The cache stores its held bytes on each change, so this read takes
        // no lock of the cache.
        let sum = caches.iter().fold(0u64, |sum, c| {
            sum.saturating_add(AtomicU64::load(&c.bytes, Ordering::Relaxed))
        });
        // A sink with no sampler leaves the registry, so a process that starts
        // and stops many runtimes does not grow it without bound.
        if caches.is_empty() {
            gauges.remove(&key);
        }
        self.metrics.record_workflow_cache_bytes(sum);
    }
}

impl Drop for CacheGaugeGuard {
    fn drop(&mut self) {
        self.publish(true);
    }
}
