//! Default values and bounds of the builder and worker settings.

use std::time::Duration;

/// Default payload cap values (issue #252).
pub const DEFAULT_MAX_ACTIVITY_INPUT_BYTES: u64 = 2 * 1024 * 1024; // 2 MiB
/// Default maximum activity result payload size.
pub const DEFAULT_MAX_ACTIVITY_RESULT_BYTES: u64 = 2 * 1024 * 1024; // 2 MiB
/// Default maximum signal payload size.
pub const DEFAULT_MAX_SIGNAL_PAYLOAD_BYTES: u64 = 256 * 1024; // 256 KiB
/// Default maximum workflow input payload size.
pub const DEFAULT_MAX_WORKFLOW_INPUT_BYTES: u64 = 2 * 1024 * 1024; // 2 MiB

/// The effective payload cap of one type: its declared cap raised against
/// the global cap.
///
/// A declared cap raises the global cap and never lowers it. The worker,
/// the decision context and the stack route of each backend use this rule.
#[must_use]
pub const fn raised_payload_cap(declared: Option<u64>, global: u64) -> u64 {
    match declared {
        Some(declared) if declared > global => declared,
        _ => global,
    }
}

/// Default maximum workflow start delay (365 days).
pub const DEFAULT_MAX_WORKFLOW_START_DELAY: Duration = Duration::from_hours(8760);
/// Default bounded-pause ceiling before auto-resume (24 hours, issue #383).
pub const DEFAULT_MAX_WORKFLOW_PAUSE_DURATION: Duration = Duration::from_hours(24);
/// Default max-wait cap for debounced workflow starts (1 hour, issue #499).
pub const DEFAULT_DEBOUNCE_MAX_WAIT: Duration = Duration::from_secs(3600);
/// Default large-payload offload threshold (issue #524): 256 KiB.
///
/// Payload-bearing fields larger than this are offloaded to the configured
/// [`PayloadStore`](crate::payload_store::PayloadStore). Only takes effect when
/// a store is registered.
pub const DEFAULT_PAYLOAD_OFFLOAD_THRESHOLD: u64 = 256 * 1024;
/// Default ceiling on an author-supplied `Retry-After` delay hint (issue #744): 15 minutes.
///
/// Bounds abuse from a misbehaving/malicious downstream without rejecting a
/// legitimate hint outright — an over-ceiling value is clamped down, never
/// an error. Configurable via [`WorkerConfig::with_retry_after_ceiling`].
pub const DEFAULT_RETRY_AFTER_CEILING: Duration = Duration::from_mins(15);

/// Default activity `start_to_close` timeout (issue #1808): 10 minutes.
pub const DEFAULT_ACTIVITY_START_TO_CLOSE: Duration = Duration::from_mins(10);

/// Default worker drain budget (issue #1813): 25 seconds.
///
/// It ends 5 seconds before the Kubernetes default
/// `terminationGracePeriodSeconds` (30 seconds). The worker can then mark
/// itself stopped before the platform sends `SIGKILL`.
pub const DEFAULT_SHUTDOWN_TIMEOUT: Duration = Duration::from_secs(25);

/// Default cap on the claims one worker runs at once: 2.
///
/// Assay #14 measured claim-loop occupancy at 0.94, which fits one claim in
/// flight. That loop capped throughput. See
/// [`WorkerConfig::with_max_concurrent_claims`].
pub const DEFAULT_MAX_CONCURRENT_CLAIMS: usize = 2;

/// Default cap on the rows that one claim statement takes: 8.
///
/// A claim loop takes its share of the free slots in one statement, up to
/// this cap. The share is the smallest share of the free permits of each
/// kind over the claim loops. A batch then rounds down to 2, 4 or 8 rows.
///
/// So the cap changes a batch only where a share reaches 8. On a small or
/// busy worker the share rarely passes 4. Its batches stay as small as at a
/// cap of 4, and its throughput is the same within noise. A worker with
/// many free slots forms batches of 8, and it is faster. The hazards that
/// grow with the cap grow only where batches of 8 form. They are the rows
/// that a claim in flight locks and the crash strikes of a batch. So are the
/// cached batch plans and the burst of one worker. A loop rounds its share
/// down to a batch size before it takes permits. So the permits that a
/// claim holds also grow only where batches of 8 form.
///
/// `docs/performance-claim-batch.md` has the paired runs of a cap of 4 and
/// a cap of 8. [`WorkerConfig::with_claim_batch_max`] sets another cap.
pub const DEFAULT_CLAIM_BATCH_MAX: u8 = 8;

/// Default interval of the database gauge samplers: 15 s (issue #2668).
///
/// Each sampler reads the database on every worker. Prometheus scrapes a
/// gauge each 15 to 60 s, so no scrape reads most samples at the poll
/// interval. See
/// [`WorkerConfig::gauge_sample_interval`].
pub const DEFAULT_GAUGE_SAMPLE_INTERVAL: Duration = Duration::from_secs(15);

/// The largest valid [`WorkerConfig::claim_slots_per_shard`]: 1024.
///
/// A claim that misses tries each slot once in one statement. This bound
/// keeps that statement short.
pub const MAX_CLAIM_SLOTS_PER_SHARD: u16 = 1024;

/// Default sticky routing window (issue #1798): 5 seconds.
///
/// A follow-up task of a suspended execution waits up to this long for the
/// worker that holds its cache. After the window, any eligible worker can
/// claim it.
pub const DEFAULT_STICKY_TIMEOUT: Duration = Duration::from_secs(5);

#[cfg(test)]
mod tests {
    use super::raised_payload_cap;

    #[test]
    fn a_declared_cap_raises_the_global_cap_and_never_lowers_it() {
        assert_eq!(raised_payload_cap(None, 10), 10);
        assert_eq!(raised_payload_cap(Some(40), 10), 40);
        assert_eq!(raised_payload_cap(Some(4), 10), 10);
        assert_eq!(raised_payload_cap(Some(10), 10), 10);
    }
}
