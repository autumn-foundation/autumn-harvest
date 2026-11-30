//! Fenced startup and shutdown writes, and pool and fence checks at startup.

use super::config::{DbPool, WorkerRuntimeConfig};
use super::keeper::{KeeperFence, keeper_fence};

/// Run one startup write for `shard` under its fence barrier (issue #1823).
///
/// `None` means the write did not run, or stopped: the shard is held or
/// fenced, or the barrier was lost. The caller then retries later, under the
/// fence again. With no pin, the write runs as before.
pub(super) async fn fenced_startup_write<T>(
    pool: &DbPool,
    shard: crate::types::ShardId,
    write: impl std::future::Future<Output = T>,
) -> Option<T> {
    let fence = crate::replication::begin_shard_tick(pool, Some(shard)).await?;
    crate::replication::run_fenced_pass(&fence, Box::pin(write))
        .await
        .ok()
}

/// Whether a shutdown write must be skipped because this process lost write
/// authority (issue #1823). Another region owns the rows now, and may reuse
/// this worker id. The new region's orphan reclaim recovers the claims.
pub(super) fn skip_fenced_shutdown_write(worker_id: &str, what: &str) -> bool {
    let fenced = crate::replication::FenceRegistry::is_fenced_out();
    if fenced {
        tracing::warn!(
            worker_id,
            what,
            "skipping a shutdown write: this process lost DR write authority"
        );
    }
    fenced
}

/// Run one shutdown write under the shard's live fence (issue #1823).
///
/// The fenced-out flag alone is not enough. The sampler stops with the
/// worker, so a bump during shutdown never sets it. The guard holds the
/// barrier while the write runs, so a bump cannot commit in between.
///
/// `None` means the write was skipped. The process lost write authority, the
/// shard is held, the fence is unreadable, or the guard session ended.
pub(super) async fn fenced_shutdown_write<T>(
    pool: &DbPool,
    shard: Option<crate::types::ShardId>,
    worker_id: &str,
    what: &str,
    write: impl std::future::Future<Output = T>,
) -> Option<T> {
    if skip_fenced_shutdown_write(worker_id, what) {
        return None;
    }
    let KeeperFence::Write(fence) = keeper_fence(pool, shard, worker_id, what).await else {
        tracing::warn!(
            worker_id,
            what,
            "skipping a shutdown write: the shard fence forbids it"
        );
        return None;
    };
    crate::replication::run_fenced_pass(&fence, write)
        .await
        .ok()
}

// ---------------------------------------------------------------------------
// Tests (unit, no DB)
// ---------------------------------------------------------------------------

/// A physical shard pool this process has provisioned below what it needs.
#[derive(Debug, PartialEq, Eq)]
pub struct PoolShortfall {
    /// Every logical shard this worker polls against this one physical pool.
    /// More than one means an aliased (colocated) topology.
    pub(crate) shards: Vec<crate::types::ShardId>,
    /// The pool's configured `max_size`.
    pub(crate) max_size: usize,
    /// Connections this process needs from it: one per local scanner sharing
    /// it, plus one for a peer's cross-shard read.
    pub(crate) needed: usize,
}

/// Which of this worker's shard pools cannot serve their own scanners *and* a
/// peer's cross-shard read.
///
/// Grouped by **physical** pool, not by logical shard, and that is the whole
/// point. `ShardedDbPool::pool_for` hands back the same `DbPool` for every
/// logical shard aliased onto one database. But `spawn_monitoring_tasks`
/// spawns one timeout checker per logical *assignment*. So a colocated
/// topology puts N scanners on one pool, each holding a connection for its
/// whole pass. Counting per logical shard therefore under-counts demand by
/// exactly the aliasing factor. Shards 0 and 1 sharing a pool at
/// `max_size = 2` look fine twice over. But between them they can hold both
/// connections. A third shard's checker is then unable to probe that database
/// at all (issue #1146).
///
/// The requirement for one physical pool is therefore `local scanners + 1`, not
/// a flat 2. Identity comes from `same_underlying_pool`, the same test the
/// delivery paths use, so the warning and the routing cannot disagree about
/// what "one pool" means.
pub fn under_provisioned_shard_pools(
    shard_targets: &[(crate::types::ShardId, DbPool)],
) -> Vec<PoolShortfall> {
    let mut groups: Vec<(DbPool, Vec<crate::types::ShardId>)> = Vec::new();
    for (shard, pool) in shard_targets {
        if let Some((_, shards)) = groups
            .iter_mut()
            .find(|(known, _)| crate::external_target_location::same_underlying_pool(known, pool))
        {
            shards.push(*shard);
        } else {
            groups.push((pool.clone(), vec![*shard]));
        }
    }

    groups
        .into_iter()
        .filter_map(|(pool, shards)| {
            let max_size = pool.status().max_size;
            let needed = shards.len() + 1;
            (max_size < needed).then_some(PoolShortfall {
                shards,
                max_size,
                needed,
            })
        })
        .collect()
}

/// The `(shard, pool)` set this worker fences, and the shard that
/// [`crate::types::ShardId::UNENCODED`] execution ids resolve to.
///
/// `None` means this worker has no shard identity at all and so cannot be
/// fenced coherently — see `pin_dr_generations`.
///
/// The default shard is [`crate::shard::ShardedDbPool::default_shard`], not
/// the numerically lowest member. `ShardedDbPool::from_map` accepts any
/// member as its default, and `pool_for_execution` routes unencoded ids
/// there. With `min(shard_ids)`, `assert_fence` would query the wrong
/// shard's row against the default shard's *database*. It would find
/// nothing and fail closed. That is a permanent spurious fence on every
/// execution id minted before sharding.
#[cfg(feature = "db")]
#[must_use]
pub fn dr_fence_targets(
    config: &WorkerRuntimeConfig,
    fallback_pool: &DbPool,
) -> Option<(Vec<(crate::types::ShardId, DbPool)>, crate::types::ShardId)> {
    if let Some(sp) = config.sharded_pool.as_ref() {
        // A runner given one plain pool wraps it as shard 0. Its logical
        // assignments then all live in that one database, so pin those
        // (issue #1823).
        if sp.len() == 1
            && let Some(first) = <[crate::types::ShardId]>::first(&config.shard_assignments)
            && let Some((_, pool)) = sp.iter_shards().next()
        {
            let targets = config
                .shard_assignments
                .iter()
                .map(|shard| (*shard, pool.clone()))
                .collect();
            return Some((targets, *first));
        }
        // Shards in one physical pool group share one pool here, even when
        // `from_dsns` built a pool per DSN alias. The fence sees them as one
        // database by pool identity, so a claim checks every pin there
        // (issue #1823).
        let mut targets: Vec<(crate::types::ShardId, DbPool)> = sp
            .pool_groups()
            .into_iter()
            .flat_map(|(pool, shards)| shards.into_iter().map(|id| (id, pool.clone())))
            .collect();
        targets.sort_by_key(|(id, _)| *id);
        if targets.is_empty() {
            return None;
        }
        return Some((targets, sp.default_shard()));
    }
    // No sharded pool: this worker's single database is whichever shard its
    // assignments name. An empty list is NOT collapsed to shard 0.
    // `resolve_shard_assignments` refuses that fabrication on purpose. Here
    // it would pin a `shard_id = 0` row into a database whose logical shard
    // has another number. An operator's `harvest dr fence --shard 7=...`
    // would then bump a different row and fence nothing at all.
    //
    // Several logical shards may share this one database, and one poll loop
    // drains them all. Every one is pinned, so fencing any of them stops
    // this worker's claims and appends for it (issue #1823).
    // UFCS: diesel's blanket `RunQueryDsl::first` shadows `slice::first`.
    let shard = <[crate::types::ShardId]>::first(&config.shard_assignments).copied()?;
    let targets = config
        .shard_assignments
        .iter()
        .map(|shard| (*shard, fallback_pool.clone()))
        .collect();
    Some((targets, shard))
}
