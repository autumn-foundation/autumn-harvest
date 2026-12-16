//! Shard metric labels and shard connection bounds.

use super::config::DbPool;
use crate::error::HarvestResult;
use std::sync::Arc;
use std::time::Duration;

#[must_use]
/// The `shard` labels of a worker's one pool when it has no sharded pool
/// (issue #1815).
///
/// Every assigned shard claims through that pool under its own label. So the
/// pool gauges report it under each label, and a shard-filtered dashboard
/// finds its pool state. A worker with no assignment uses shard 0.
pub fn single_pool_shard_labels(assignments: &[crate::types::ShardId]) -> Vec<u16> {
    let mut labels: Vec<u16> = assignments.iter().map(|s| shard_metric_label(*s)).collect();
    labels.sort_unstable();
    labels.dedup();
    if labels.is_empty() {
        labels.push(0);
    }
    labels
}

/// The `shard` labels under which a worker records its use of the pool that
/// serves `shard` (issue #1815).
///
/// A sharded pool serves one shard, so its samples carry that shard. One
/// shared pool serves every assigned shard. So its waits and its query times
/// carry each label that its gauges carry.
pub fn pool_metric_labels(
    sharded: bool,
    shard: Option<crate::types::ShardId>,
    assignments: &[crate::types::ShardId],
) -> Arc<[u16]> {
    if sharded {
        Arc::from([shard.map_or(0, shard_metric_label)])
    } else {
        single_pool_shard_labels(assignments).into()
    }
}

/// Narrow a [`ShardId`](crate::types::ShardId) to the bounded `u16` used as the
/// `shard` metric label (issue #961).
///
/// Every valid shard id fits: encodable ids are `0..=0xFFFE` and the
/// `UNENCODED` sentinel is `0xFFFF`. Only hand-written code can reach an
/// out-of-contract id. It must construct `ShardId::new(-1)` /
/// `ShardId::new(70_000)` and pass it to `ShardedDbPool::from_map`, which does
/// not range-check its keys. Such an id would otherwise merge silently into
/// the series of shard 0. That inflates shard 0, while the real shard reads as
/// flatlined, which the dashboard panel shows as *starvation*. Debug builds
/// assert. Release builds keep the pre-existing `unwrap_or(0)` convention and
/// do not panic a live poll loop.
///
/// `pub(crate)` so every metric-emitting module shares one shard-label
/// convention rather than growing its own fallback (issue #1307).
pub fn shard_metric_label(shard: crate::types::ShardId) -> u16 {
    let raw = shard.as_i32();
    debug_assert!(
        u16::try_from(raw).is_ok(),
        "shard id is outside the encodable range and would be reported as \
         shard 0 on the harvest.shard.dispatched metric",
    );
    u16::try_from(raw).unwrap_or(0)
}

/// The `shard_assignments` slice a single per-shard monitor should scan
/// (issue #961).
///
/// `spawn_monitoring_tasks` starts one timeout checker (and poison-pill
/// reclaimer, session reconciler, ...) **per assigned shard**. Each pass of
/// `enforce_timeouts_once` then calls cross-shard helpers. Each helper
/// iterates the `shard_assignments` it is handed. They are
/// `fire_due_debounced_starts`, `fire_due_throttled_starts`,
/// `fire_due_event_batches`, `fire_due_completion_deliveries`,
/// `sweep_expired_start_idempotency`, and the three external outboxes.
/// Passing every checker the **full** list makes an N-shard worker do N x N
/// pool acquisitions and table scans every poll interval. It also couples the
/// shards. `fire_due_event_batches` propagates a pool-acquisition error with
/// `?`. So one unreachable shard aborts the rest of the pass of *every*
/// healthy shard. Completion-callback delivery and the idempotency sweep run
/// after it.
///
/// Narrowing each monitor to its own shard makes the union across the N
/// monitors cover every shard exactly once, O(N) total. The failure of a shard
/// stays in its own checker. That is the correct blast radius, because that
/// checker already holds a connection from that same pool. It also removes
/// the `FOR UPDATE SKIP LOCKED` contention of N checkers racing for the same
/// rows.
///
/// The trade-off is that a wedged per-shard checker no longer has N-1 peers
/// incidentally covering its shard. That exposure already existed for the
/// checker's own-database work. `find_timed_out_tasks` has always scanned only
/// the connection's own database. Issue #797 shipped per-shard
/// `harvest.scanner.tick` liveness with a bounded `shard` label to detect it.
///
/// `None` is the single-pool fallback (no sharded pool, or no assignments).
/// There is no per-shard fan-out to narrow there. The full list passes
/// through, and the helpers take their non-sharded branch, byte-for-byte
/// unchanged.
#[must_use]
pub fn monitor_shard_scope(
    monitor_shard: Option<crate::types::ShardId>,
    all_assignments: &[crate::types::ShardId],
) -> Vec<crate::types::ShardId> {
    monitor_shard.map_or_else(|| all_assignments.to_vec(), |shard| vec![shard])
}

/// Floor for [`shard_acquire_bound`].
///
/// Generous on purpose. The bound converts an *indefinite* park into a skip.
/// So it must be comfortably longer than any healthy acquisition. A bounded
/// pool whose connections are all busy dispatching can legitimately take far
/// longer than a poll interval to hand one over. A bound that fires there
/// would starve a merely busy shard, and would not protect its peers.
pub const MIN_SHARD_ACQUIRE_BOUND: Duration = Duration::from_secs(5);

/// The per-shard pool-acquisition bound (issue #961; extended to shutdown by
/// issue #1209).
///
/// A pool with no deadpool `Timeouts` makes every `pool.get().await` an
/// **unbounded** wait. The multi-shard path visits its shards *sequentially* in
/// three places. In each, a single exhausted or unreachable pool parks the
/// one future and strands every peer shard:
///
/// * `run_multi_shard`'s startup loop (`register_in_fleet` +
///   `register_rate_limit_buckets` per shard) - a shard that never yields a
///   connection means the poll loop is never reached **at all**;
/// * `run_poll_loop_multi`, which awaits each shard's `poll_once` in turn -
///   round-robin rotation cannot help, because the loop never reaches the
///   rotation;
/// * `run_multi_shard`'s shutdown sequence calls `transition_fleet_status` on
///   every shard pool in turn, for both the Draining and the Stopped write.
///   A shard whose pool never yields a connection would otherwise park
///   process termination indefinitely (issue #1209).
///
/// Auto-resolution (issue #961) makes that the *default* shape for any
/// multi-shard pool, which is why it is bounded here.
///
/// Bounding converts the head-of-line block into "skip this shard for one
/// iteration". All three call sites already have a graceful failure branch.
/// A failed registration arms the per-shard pending flag the heartbeat task
/// retries. A failed poll simply returns `false` and rotates on. A failed
/// shutdown transition is logged and skipped, so the other shards' writes
/// and process termination still proceed. Under genuine saturation the
/// shard is retried on the next pass rather than blocking its peers
/// indefinitely.
///
/// The cost is amortized, not free. A shard whose pool stays unavailable is
/// probed again once per rotation, so the loop pays the bound each time round.
/// That degrades throughput for the remaining shards, but never strands them.
/// That property is the purpose of the bound. A cooldown that skips a known-bad
/// shard, or concurrent shard polls, would remove even that cost. Either needs
/// `poll_once` to tell "acquisition timed out" from "no work". Today it does
/// not, on purpose.
///
/// `false` - the single-shard path - returns `None`. With one shard there are
/// no peers to starve, so this floor does not apply. `None` uses the pool's
/// own bound instead (issue #1788). An unbounded wait let one stuck connection
/// stop all claims.
#[must_use]
pub const fn shard_acquire_bound(multi_shard: bool, poll_interval: Duration) -> Option<Duration> {
    if !multi_shard {
        return None;
    }
    // Never below the floor: the bound exists to stop an *indefinite* block,
    // not to police normal contention. Tests use a 50ms `poll_interval`, and a
    // latency-sensitive deployment may too. That is far below a healthy
    // acquisition from a bounded pool that is busy dispatching. Used directly,
    // it makes the bound fire constantly. It then starves a shard that merely
    // has a deep backlog.
    if poll_interval.as_nanos() > MIN_SHARD_ACQUIRE_BOUND.as_nanos() {
        Some(poll_interval)
    } else {
        Some(MIN_SHARD_ACQUIRE_BOUND)
    }
}

/// A pooled connection, acquired under a bound.
///
/// The single source of truth for the two behaviours of
/// [`shard_acquire_bound`]. So the multi-shard startup path and the poll loop
/// cannot drift on whether the wait is capped. `None` uses the pool's own
/// bound, [`crate::pool::acquire_bound`] (issue #1788).
///
/// Each caller's existing pool-failure branch handles a timeout the same way
/// as a pool error. The shard is skipped, and its graceful recovery takes
/// over: the pending-flag retry, or the next poll iteration. No peer shard is
/// affected. A timeout is [`HarvestError::PoolAcquireTimeout`], so a caller
/// can count it.
///
/// # Errors
///
/// Returns [`HarvestError::PoolAcquireTimeout`] when no connection arrives
/// within the bound, and the pool or fence error of
/// [`crate::replication::fenced_acquire`] otherwise.
///
/// [`HarvestError::PoolAcquireTimeout`]: crate::error::HarvestError::PoolAcquireTimeout
pub(super) async fn acquire_shard_conn(
    pool: &DbPool,
    acquire_bound: Option<Duration>,
) -> HarvestResult<crate::replication::FencedConn> {
    let bound = acquire_bound.unwrap_or_else(|| crate::pool::acquire_bound(pool));
    // A startup write runs under a fence (issue #1823). There the wait stays
    // below a bump's lock timeout, and a failed checkout drops the guards.
    crate::replication::fenced_acquire(pool, bound).await
}
