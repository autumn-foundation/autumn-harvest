//! The lease keeper and the sweep of abandoned claims.

use super::capability_miss::worker_stale_secs;
use super::config::DbPool;
use super::dispatch_loop::LiveClaims;
use crate::error::HarvestResult;
use crate::queue;
use std::time::Duration;

/// The instant at which a drain cancels its running activities (issue #1813).
///
/// It is `join_window` before `deadline`, capped at half the drain. At least
/// half the drain then lets tasks finish on their own. The result is never
/// before `started`.
pub(super) fn drain_cancel_at(
    started: tokio::time::Instant,
    deadline: tokio::time::Instant,
    join_window: Duration,
) -> tokio::time::Instant {
    let drain = deadline.saturating_duration_since(started);
    deadline
        .checked_sub(join_window.min(drain / 2))
        .map_or(started, |at| at.max(started))
}

/// The interval the lease keeper works to (issue #1813).
///
/// It is half the stale window that orphan reclaim applies, see
/// [`worker_stale_secs`]. That window is at least one second, so the result
/// is at least 500 ms, even for a tiny configured heartbeat interval. A zero
/// interval would give a zero refresh bound and a hot retry loop.
pub(super) fn keeper_interval(heartbeat_interval: Duration) -> Duration {
    let stale_secs = u64::try_from(worker_stale_secs(heartbeat_interval)).unwrap_or(1);
    Duration::from_secs(stale_secs) / 2
}

/// The time limit for one lease refresh after a drain (issue #1813).
///
/// Orphan reclaim sees a worker as dead after two heartbeat intervals. A
/// refresh starts one interval after the last one. It must therefore end
/// within the next interval, with a margin. The pool acquire bound can be 30
/// seconds, so it cannot serve as this limit.
pub(super) fn lease_refresh_bound(heartbeat_interval: Duration) -> Duration {
    heartbeat_interval / 2
}

/// The wait before the next lease refresh after a drain (issue #1813).
///
/// A success waits half a heartbeat interval. A failure retries after
/// [`crate::pool::ZERO_WAIT_RETRY_SPACING`]. Several tries then fit inside
/// the stale window after the last success, even when each try runs to its
/// [`lease_refresh_bound`].
pub(super) fn next_lease_refresh(heartbeat_interval: Duration, refreshed: bool) -> Duration {
    if refreshed {
        heartbeat_interval / 2
    } else {
        crate::pool::ZERO_WAIT_RETRY_SPACING.min(heartbeat_interval / 2)
    }
}

/// Run the abandoned-claim sweep after the last body ends, until it succeeds
/// (issue #1813).
///
/// It skips the database when no claim is in the ended set, which is the
/// usual case. A failed try retries after half a heartbeat interval. Only
/// the first failure is logged.
pub(super) async fn final_abandoned_claim_sweep(
    pool: &DbPool,
    shard: Option<crate::types::ShardId>,
    worker_id: &str,
    claims: &LiveClaims,
    heartbeat_interval: Duration,
) {
    let bound = lease_refresh_bound(heartbeat_interval);
    let mut warned = false;
    loop {
        let pending = !claims
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .ended
            .is_empty();
        if !pending {
            return;
        }
        // Issue #1823: this task outlives the sampler, so each attempt
        // checks the fence itself.
        let fence = match keeper_fence(pool, shard, worker_id, "abandoned-claim sweep").await {
            KeeperFence::Stop => return,
            KeeperFence::Skip => None,
            KeeperFence::Write(fence) => Some(fence),
        };
        let swept = match &fence {
            Some(fence) => tokio::time::timeout(
                bound,
                crate::replication::run_fenced_pass(
                    fence,
                    Box::pin(async {
                        let mut conn = crate::replication::fenced_acquire(pool, bound).await?;
                        release_abandoned_claims(&mut conn, worker_id, claims).await
                    }),
                ),
            )
            .await
            .map(|done| done.and_then(|done| done)),
            None => Ok(Err(crate::error::HarvestError::Database(
                "the shard is held or its fence check failed".to_string(),
            ))),
        };
        drop(fence);
        if matches!(swept, Ok(Ok(_))) {
            return;
        }
        if !warned {
            warned = true;
            tracing::warn!(
                worker_id = %worker_id,
                "the final sweep of abandoned claims failed; retrying"
            );
        }
        tokio::time::sleep(next_lease_refresh(heartbeat_interval, true)).await;
    }
}

/// What a shutdown lease-keeper write may do (issue #1823).
pub(super) enum KeeperFence {
    /// Write under these guards. Empty when this process pins nothing.
    Write(Vec<crate::replication::FencePassGuard>),
    /// Skip this attempt and try again later: the shard is held, or the
    /// fence could not be read.
    Skip,
    /// Stop for good: this process lost write authority.
    Stop,
}

/// Open the fence for one lease-keeper write (issue #1823).
///
/// The keeper outlives the sampler, so it checks the fence on each write. A
/// superseded pin marks the process fenced out, and the keeper stops.
pub(super) async fn keeper_fence(
    pool: &DbPool,
    shard: Option<crate::types::ShardId>,
    worker_id: &str,
    what: &str,
) -> KeeperFence {
    if crate::replication::FenceRegistry::is_fenced_out() {
        return KeeperFence::Stop;
    }
    if crate::replication::shard_writes_held(shard) {
        return KeeperFence::Skip;
    }
    let key = shard.unwrap_or(crate::types::ShardId::UNENCODED);
    match crate::replication::begin_fenced_group(pool, key).await {
        Ok(fence) => KeeperFence::Write(fence),
        Err(
            error @ (crate::error::HarvestError::ShardFenced { .. }
            | crate::error::HarvestError::Config(_)),
        ) => {
            tracing::error!(
                worker_id,
                what,
                %error,
                "a shutdown write stops: this process lost DR write authority"
            );
            crate::replication::FenceRegistry::mark_fenced_out();
            KeeperFence::Stop
        }
        Err(error) => {
            tracing::warn!(worker_id, what, %error, "a shutdown write could not read the fence");
            KeeperFence::Skip
        }
    }
}

/// Give back each claim that this instance abandoned in the drain (issue
/// #1813).
///
/// A failed release or result write leaves such a claim `RUNNING`. Orphan
/// reclaim recovers it only when the worker lease lapses. The lease keeper
/// holds the lease, so it gives these claims back itself.
///
/// Only a claim in the ended set qualifies. Its body ended, so no handler
/// runs it. A replacement worker with the same id has another `started_at`
/// on each claim, so this never touches its claims.
pub(super) async fn release_abandoned_claims(
    conn: &mut diesel_async::AsyncPgConnection,
    worker_id: &str,
    claims: &LiveClaims,
) -> HarvestResult<usize> {
    let mut released = 0;
    for (claim, started_at) in queue::running_claims_of_worker(conn, worker_id).await? {
        let Some(started_at) = started_at else {
            continue;
        };
        let key = (claim.task_id, claim.attempt, started_at);
        let abandoned = claims
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .ended
            .contains(&key);
        if !abandoned {
            continue;
        }
        if queue::release_abandoned_claim(conn, &claim, started_at).await?
            == queue::ClaimWrite::Applied
        {
            tracing::warn!(
                task_id = %claim.task_id,
                worker_id = %worker_id,
                "the lease keeper gave back a claim that no handler holds"
            );
            released += 1;
        }
        claims
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .ended
            .remove(&key);
    }
    Ok(released)
}
