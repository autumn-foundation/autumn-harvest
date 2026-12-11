//! Owner groups and the owner scan of the decision owner.

use super::config::DbPool;
#[cfg(feature = "owner-disk-cache")]
use super::replay_cache::drop_disk_partitions;
#[cfg(feature = "owner-disk-cache")]
use crate::error::HarvestError;
use std::sync::Arc;
use std::time::Duration;
use tokio_util::sync::CancellationToken;

/// How often the owner loop scans its database (ADR 0009 decision 8).
const OWNER_SCAN_INTERVAL: Duration = Duration::from_secs(1);

/// The most partitions that one owner scan acquires (issue #2254).
///
/// The worker adopts each chunk before the next scan. So a takeover of
/// 256 partitions decides after 32 acquisitions, not after 256.
pub(super) const OWNER_ACQUIRE_CHUNK: usize = 32;

/// One database of a multi-shard worker (issue #2252).
#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) struct OwnerGroup<P> {
    /// The lowest claim target on the database. It keys the tenures of every
    /// target there.
    pub(super) canonical: crate::types::ShardId,
    /// The pool of the database.
    pub(super) pool: P,
    /// The claim targets on the database.
    pub(super) members: Vec<crate::types::ShardId>,
    /// The database also serves a shard that this worker does not target.
    /// Its 512 owner rows serve that shard too, so this worker must not own
    /// them (ADR 0009 decision 10).
    pub(super) split: bool,
}

/// Groups the claim `targets` by database.
///
/// `all` lists every shard of the process pool, and `same` says whether two
/// shards reach one database. A group takes the pool of its first target.
/// It is `split` when `all` holds a shard on its database that `targets`
/// does not.
pub(super) fn owner_groups<P: Clone>(
    targets: &[(crate::types::ShardId, P)],
    all: &[crate::types::ShardId],
    same: impl Fn(crate::types::ShardId, crate::types::ShardId) -> bool,
) -> Vec<OwnerGroup<P>> {
    let mut groups: Vec<OwnerGroup<P>> = Vec::new();
    for (shard, pool) in targets {
        if let Some(group) = groups.iter_mut().find(|g| same(g.canonical, *shard)) {
            group.members.push(*shard);
            group.canonical = group.canonical.min(*shard);
        } else {
            groups.push(OwnerGroup {
                canonical: *shard,
                pool: pool.clone(),
                members: vec![*shard],
                split: false,
            });
        }
    }
    for group in &mut groups {
        group.split = all
            .iter()
            .any(|shard| same(group.canonical, *shard) && !group.members.contains(shard));
    }
    groups
}

/// The owner loop of one database, as the run path holds it (issue #2252).
pub(super) struct OwnerLoopHandle {
    /// The owner loop. The scan task and the release share it.
    pub(super) state: Arc<tokio::sync::Mutex<crate::decision_owner::OwnerLoop>>,
    /// Stops the scan task after its current scan.
    pub(super) stop: CancellationToken,
    /// The scan task. A drop of the handle aborts it.
    pub(super) _task: AbortOnDrop,
}

/// One scan of an owner loop (issue #2252).
///
/// The cache entries of each dropped tenure go first. Then the entries of
/// each new partition go, before the worker adopts its tenure. So a new
/// tenure starts cold (rule R4 of ADR 0010).
///
/// After an acquisition, `woken` ends the idle wait of a claim loop. The
/// new owner then claims the waiting tasks at once (issue #2254). Returns
/// the sleep until the next scan. It is zero while free partitions remain
/// beyond the acquisition chunk.
pub(super) async fn owner_scan(
    state: &tokio::sync::Mutex<crate::decision_owner::OwnerLoop>,
    pool: &DbPool,
    cache: &tokio::sync::Mutex<crate::cache::WorkflowCache>,
    owned: &crate::decision_owner::OwnedPartitions,
    woken: &tokio::sync::Notify,
    worker_id: &str,
) -> Duration {
    // The loop lock stays held until the adoption ends. A release then
    // never runs between an acquisition and its adoption.
    let (conn, mut owner_loop) = conn_then_loop_lock(pool.get(), state).await;
    let mut conn = match conn {
        Ok(conn) => conn,
        Err(e) => {
            tracing::warn!(worker_id = %worker_id, error = %e, "owner loop: no connection");
            // Issue #2258: a partition without a live tenure keeps no disk
            // file, even when the database is out of reach.
            #[cfg(feature = "owner-disk-cache")]
            {
                let shard = owner_loop.shard();
                drop(owner_loop);
                drop_unowned_disk_partitions(cache, owned, shard).await;
            }
            return OWNER_SCAN_INTERVAL;
        }
    };
    let tick = owner_loop.tick(&mut conn).await;
    drop(conn);
    let mut next_change = None;
    let mut more = false;
    match tick {
        Ok(tick) => {
            next_change = tick.next_change;
            more = tick.more;
            evict_owner_keys(cache, &tick.dropped).await;
            let keys: Vec<_> = tick.acquired.iter().map(|(t, _)| t.key()).collect();
            evict_owner_keys(cache, &keys).await;
            let acquired = !tick.acquired.is_empty();
            for (tenure, deadline) in tick.acquired {
                owned.adopt_until(tenure, deadline);
            }
            if acquired {
                woken.notify_one();
            }
        }
        Err(e) => {
            tracing::warn!(worker_id = %worker_id, error = %e, "owner loop scan failed");
        }
    }
    #[cfg(feature = "owner-disk-cache")]
    let shard = owner_loop.shard();
    drop(owner_loop);
    // Issue #2258: a failed tick loses the keys that it already dropped. So
    // each scan compares the disk partitions with the live tenures instead.
    #[cfg(feature = "owner-disk-cache")]
    drop_unowned_disk_partitions(cache, owned, shard).await;
    // Issue #2258: the backstop for a lost evict wake.
    #[cfg(feature = "owner-disk-cache")]
    reconcile_disk_cache(cache, pool, shard, worker_id).await;
    if more {
        return Duration::ZERO;
    }
    crate::decision_owner::next_scan_wait(next_change, OWNER_SCAN_INTERVAL)
}

/// Takes a pool connection, then the owner-loop lock (issue #2252).
///
/// The scan and the release both use this order. A release that took the lock
/// first could wait for the last connection. A scan could hold that connection
/// and wait for the lock.
pub(super) async fn conn_then_loop_lock<C, S>(
    conn: impl std::future::Future<Output = C>,
    state: &tokio::sync::Mutex<S>,
) -> (C, tokio::sync::MutexGuard<'_, S>) {
    let conn = conn.await;
    (conn, state.lock().await)
}

/// Deletes the disk file of each partition of `shard` that has no live
/// tenure (issue #2258).
///
/// The scan calls this each time, also when the database is out of reach or
/// the tick fails. A partition with no live tenure can no longer decide, so
/// it may now have another owner. No write can follow: a store checks the
/// tenure under the partition lock.
#[cfg(feature = "owner-disk-cache")]
async fn drop_unowned_disk_partitions(
    cache: &tokio::sync::Mutex<crate::cache::WorkflowCache>,
    owned: &crate::decision_owner::OwnedPartitions,
    shard: crate::types::ShardId,
) {
    let disk = cache.lock().await.disk();
    let Some(disk) = disk else {
        return;
    };
    let unowned = crate::owner_disk_cache::unowned_partitions(
        &disk.cache().cached_partitions(),
        shard,
        |key| {
            matches!(
                owned.pin_for(key),
                crate::decision_owner::DecisionPin::Owned(_)
            )
        },
    );
    disk.drop_partitions(&unowned).await;
}

/// Reconciles the disk cache of `shard` when its interval is due (issue
/// #2258).
///
/// The pass purges each cached run that is not `RUNNING`. It is the backstop
/// for a lost evict wake. A failure waits for the next interval.
#[cfg(feature = "owner-disk-cache")]
async fn reconcile_disk_cache(
    cache: &tokio::sync::Mutex<crate::cache::WorkflowCache>,
    pool: &DbPool,
    shard: crate::types::ShardId,
    worker_id: &str,
) {
    let Some(disk) = cache.lock().await.disk() else {
        return;
    };
    if !disk.reconcile_due(shard) {
        return;
    }
    let result = match pool.get().await {
        Ok(mut conn) => disk.reconcile(&mut conn, Some(shard)).await,
        Err(e) => Err(HarvestError::Database(e.to_string())),
    };
    match result {
        Ok(0) => {}
        Ok(purged) => {
            tracing::info!(worker_id = %worker_id, purged, "owner disk cache: reconcile purged runs");
        }
        Err(e) => {
            tracing::warn!(worker_id = %worker_id, error = %e, "owner disk cache: reconcile failed");
        }
    }
}

/// Drops the cache entries of each partition of `keys`.
///
/// With the `owner-disk-cache` feature, it also deletes their disk files.
pub(super) async fn evict_owner_keys(
    cache: &tokio::sync::Mutex<crate::cache::WorkflowCache>,
    keys: &[crate::decision_owner::OwnerKey],
) {
    if keys.is_empty() {
        return;
    }
    let closed = cache.lock().await.evict_partitions(keys);
    // Each entry can hold a parked handler future. Drop them outside the lock.
    drop(closed);
    // Issue #2258: delete the disk file of each partition too.
    #[cfg(feature = "owner-disk-cache")]
    drop_disk_partitions(cache, keys).await;
}

/// Owns a task handle and aborts the task when dropped (issue #1552).
///
/// A bare `JoinHandle` detaches its task on drop. Cancelling the future that
/// owns the handle then leaves the task running with nothing to stop it. This
/// guard requests an abort instead. `Drop` cannot await, so the task may need
/// one more poll to stop. The graceful path calls [`AbortOnDrop::join`].
#[derive(Debug)]
pub(super) struct AbortOnDrop(tokio::task::JoinHandle<()>);

impl AbortOnDrop {
    pub(super) const fn new(handle: tokio::task::JoinHandle<()>) -> Self {
        Self(handle)
    }

    /// Waits for the task to end on its own.
    ///
    /// The handle stays in the guard while `join` waits. If the caller is
    /// cancelled during the wait, the guard still aborts the task. Aborting a
    /// finished task does nothing, so a completed `join` needs no disarming.
    pub(super) async fn join(mut self) -> Result<(), tokio::task::JoinError> {
        (&mut self.0).await
    }
}

impl Drop for AbortOnDrop {
    fn drop(&mut self) {
        self.0.abort();
    }
}
