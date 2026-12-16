//! The fence guard of a pass and the pass runner.

use crate::error::HarvestResult;
use crate::types::ShardId;

use super::PASS_SCOPE;

use super::super::FenceRegistry;
use super::{
    FENCE_PASS_ABANDONED, FENCE_PASS_LOST, PASS_STOP_BOUND, PassScope, begin_fenced_group,
    begin_fenced_pass_at,
};

/// How often a fence guard pings its session (issue #1823). The ping
/// keeps an idle proxy from closing it, and finds a lost session.
pub(super) const FENCE_PASS_KEEPALIVE: std::time::Duration = std::time::Duration::from_secs(1);
/// The longest a guard waits for one keepalive ping (issue #1823). A
/// network path that drops packets gives no socket error. A ping that
/// does not return in this time counts as a lost session.
pub(super) const FENCE_PASS_PING_BOUND: std::time::Duration = std::time::Duration::from_secs(3);
/// How long a bump waits after it takes the pass lock (issue #1823).
///
/// A guard whose session ends just after a ping finds the loss at its
/// next ping. That ping starts one keepalive interval later and can wait
/// its whole bound on a path that drops packets. The pass then ends its
/// backends, for at most [`PASS_STOP_BOUND`]. One more second is slack
/// for scheduling and connection time. So the stopped pass's backends
/// end before the bump commits.
///
/// The sum is computed from those bounds, so it follows any change to
/// them.
pub(super) const BUMP_WRITER_GRACE: std::time::Duration = std::time::Duration::from_secs(
    FENCE_PASS_KEEPALIVE.as_secs()
        + FENCE_PASS_PING_BOUND.as_secs()
        + PASS_STOP_BOUND.as_secs()
        + 1,
);
/// The server ends a guard session that sends no ping for this long
/// (issue #1823). It is far above the ping interval. A process cut off
/// from the server then frees its pass locks, so a bump can commit.
pub(super) const FENCE_GUARD_IDLE_SQL: &str =
    "SET LOCAL idle_in_transaction_session_timeout = '10s'";
/// How long a pass waits to open its fence connection.
pub(super) const FENCE_PASS_CONNECT_TIMEOUT: std::time::Duration =
    std::time::Duration::from_secs(10);

/// A commit-order barrier for a pass of several writes (issue #1823).
///
/// A scheduler pass or a partition-maintenance pass writes in many
/// statements and transactions. A check before the pass is not a
/// barrier: a bump can commit between the check and a write. This guard
/// holds a transaction open on its own connection, with the shard's
/// pass lock shared and the generation checked. [`bump_generation`](super::bump_generation)
/// takes that lock exclusive, so it cannot commit while the pass runs. A
/// pass that starts after the bump sees the new generation and stops.
///
/// The guard holds no lock on `harvest_shard_generation`. A bump takes
/// that table exclusive, so a table lock would block a bump of every
/// shard on the database.
///
/// The connection is not from the pool, so the guard never starves the
/// pass of a connection. Dropping the guard closes the connection. The
/// server then ends the transaction and frees the lock, even when the
/// pass is cancelled.
pub struct FencePassGuard {
    pub(super) lost: tokio_util::sync::CancellationToken,
    pub(super) keepalive: tokio::task::JoinHandle<()>,
    /// A share of its operation's slots of [`FENCE_GUARD_SLOTS`]. The
    /// operation takes one slot per guard. The slots free when the last
    /// guard of the operation drops. It is boxed as `dyn Send`. The guard then keeps the drop
    /// behaviour it had before the slot. Callers hold a guard for a
    /// whole pass on purpose.
    #[allow(dead_code)]
    pub(super) slot: Option<Box<dyn Send + Sync>>,
}

/// How many guard connections concurrent operations may hold at once
/// (issue #1823).
///
/// A guard opens its own connection outside the pool. An admin write
/// holds one guard for each database it fences, until its handler
/// returns. Without a cap, heavy admin traffic could open sessions
/// without limit and use up the server's connections.
///
/// An operation takes one slot per guard, all at once, before it opens
/// any guard. The semaphore serves waiters in order. So no operation
/// holds some slots while it waits for more, and concurrent operations
/// cannot split the slots and stall each other. An operation waits for
/// its slots for at most [`FENCE_PASS_CONNECT_TIMEOUT`], then fails
/// closed.
///
/// An operation that guards more databases than the cap must still hold
/// one guard on each of them at once. It takes every slot, so it runs
/// alone, and it logs a warning. The process then holds one guard
/// connection per database, the most its configuration allows. Failing
/// closed instead would stop every fenced write on such a process.
pub const FENCE_GUARD_LIMIT: usize = 64;

/// The slots behind [`FENCE_GUARD_LIMIT`].
static FENCE_GUARD_SLOTS: std::sync::LazyLock<std::sync::Arc<tokio::sync::Semaphore>> =
    std::sync::LazyLock::new(|| {
        std::sync::Arc::new(tokio::sync::Semaphore::new(FENCE_GUARD_LIMIT))
    });

/// The slots of one operation, shared by its guards.
pub(super) type GuardSlot = std::sync::Arc<tokio::sync::OwnedSemaphorePermit>;

/// Take one slot of [`FENCE_GUARD_LIMIT`] per guard, all at once (issue
/// #1823). A request above the cap takes every slot.
///
/// # Errors
///
/// [`crate::error::HarvestError::Database`] when the slots do not free
/// within [`FENCE_PASS_CONNECT_TIMEOUT`].
pub(super) async fn guard_slots(guards: usize) -> HarvestResult<GuardSlot> {
    if guards > FENCE_GUARD_LIMIT {
        tracing::warn!(
            guards,
            limit = FENCE_GUARD_LIMIT,
            "a DR fence operation guards more databases than the guard cap; it takes every \
             slot and runs alone, with one guard connection per database"
        );
    }
    let wanted = u32::try_from(guards.clamp(1, FENCE_GUARD_LIMIT)).unwrap_or(1);
    let slot = tokio::time::timeout(
        FENCE_PASS_CONNECT_TIMEOUT,
        std::sync::Arc::clone(&FENCE_GUARD_SLOTS).acquire_many_owned(wanted),
    )
    .await
    .map_err(|_| {
        crate::error::HarvestError::Database(format!(
            "all {FENCE_GUARD_LIMIT} DR fence guard slots stayed busy; try again"
        ))
    })?
    .map_err(|error| crate::error::HarvestError::Database(error.to_string()))?;
    Ok(std::sync::Arc::new(slot))
}

impl FencePassGuard {
    /// Whether the guard's session has ended (issue #1823).
    ///
    /// The server then frees the pass lock, so a bump can commit. A pass
    /// checks this before it writes, and stops when it is set. A long
    /// pass uses [`run_fenced_pass`] instead. A pass already mid-write
    /// when the session ends can still race a bump, for at most one
    /// keepalive interval.
    #[must_use]
    pub fn is_lost(&self) -> bool {
        self.lost.is_cancelled()
    }
}

impl Drop for FencePassGuard {
    fn drop(&mut self) {
        // The task owns the connection. Aborting it closes the
        // connection, and the server then frees the pass lock.
        self.keepalive.abort();
    }
}

/// Run `pass` until it ends or a guard loses its session (issue #1823).
///
/// A lost session frees the pass lock, so a bump can commit. This then
/// drops `pass`, and the pass stops before its next write. With no
/// guard, the pass runs to its end. A [`fenced_checkout`](super::fenced_checkout) inside `pass`
/// that times out abandons it the same way.
///
/// A dropped pass can leave a transaction open on a pooled connection.
/// The pool discards a connection in a transaction state, so the server
/// rolls that transaction back.
///
/// Dropping `pass` does not cancel a statement the server already runs.
/// So before it drops `pass`, this ends the backend of each connection
/// that `pass` holds from [`fenced_checkout`](super::fenced_checkout) or [`fenced_acquire`](super::fenced_acquire). The
/// server then rolls back that statement and its transaction. The loss
/// is seen at the next keepalive ping, within its bound, and the ends
/// take at most one more second. A bump waits longer than all three
/// after it takes the lock ([`BUMP_WRITER_GRACE`]). So the backends end
/// before the bump commits.
///
/// Each end runs on its own connection outside the pool, so a pass that
/// holds the whole pool cannot starve it. A connection that a pass
/// checked out before it started joins through [`join_fenced_pass`](super::join_fenced_pass) or
/// [`FencedConn::join_pass`](super::FencedConn::join_pass). A connection opened from a DSN joins
/// through [`join_fenced_pass_direct`](super::join_fenced_pass_direct).
///
/// Known limit: a backend that this cannot end in time keeps running.
/// An example is a server this process cannot reach. A warning names
/// the backend. So a write that can run
/// long also asserts the fence in its own transaction. That ties the
/// barrier to the writing session. History appends and the retention
/// deletes do this.
///
/// # Errors
///
/// [`crate::error::HarvestError::Database`] when a guard loses its
/// session before `pass` ends.
pub async fn run_fenced_pass<'a, T>(
    guards: impl IntoIterator<Item = &'a FencePassGuard>,
    pass: impl std::future::Future<Output = T>,
) -> HarvestResult<T> {
    let lost: Vec<_> = guards
        .into_iter()
        .map(|guard| Box::pin(guard.lost.cancelled()))
        .collect();
    if lost.is_empty() {
        return Ok(pass.await);
    }
    let scope = PassScope {
        abandon: tokio_util::sync::CancellationToken::new(),
        backends: std::sync::Arc::default(),
    };
    let abandon = scope.abandon.clone();
    let backends = std::sync::Arc::clone(&scope.backends);
    let pass = PASS_SCOPE.scope(scope, pass);
    tokio::pin!(pass);
    let stopped = tokio::select! {
        biased;
        _ = futures::future::select_all(lost) => FENCE_PASS_LOST,
        () = abandon.cancelled() => FENCE_PASS_ABANDONED,
        output = &mut pass => return Ok(output),
    };
    // The pass is no longer polled, but it still holds its connections.
    // So their backends are still its own when this ends them.
    backends.stop().await;
    Err(crate::error::HarvestError::Database(stopped.to_string()))
}

/// Open a [`FencePassGuard`] for `shard`, or `None` when this process
/// pins no generation for it (issue #1823).
///
/// # Errors
///
/// [`crate::error::HarvestError::ShardFenced`] when the shard is at
/// another generation. [`crate::error::HarvestError::Database`] when
/// the connection or a query fails.
pub async fn begin_fenced_pass(
    pool: &crate::worker::DbPool,
    shard: ShardId,
) -> HarvestResult<Option<FencePassGuard>> {
    let Some(pinned) = FenceRegistry::expected(shard) else {
        return Ok(None);
    };
    let resolved = FenceRegistry::resolve_shard(shard).unwrap_or(shard);
    begin_fenced_pass_at(pool, resolved, pinned).await.map(Some)
}

/// Open the fence for one tick of a per-shard background loop (issue
/// #1823), or `None` to skip the tick.
///
/// A held shard skips the tick: it can be an unpromoted standby. A
/// fenced shard skips it too, and the log names the reason. Otherwise
/// the caller runs the tick under [`run_fenced_pass`] with the guards.
/// With no pin, this opens no connection.
pub async fn begin_shard_tick(
    pool: &crate::worker::DbPool,
    shard: Option<ShardId>,
) -> Option<Vec<FencePassGuard>> {
    if super::super::shard_writes_held(shard) {
        return None;
    }
    let key = shard.unwrap_or(ShardId::UNENCODED);
    match begin_fenced_group(pool, key).await {
        Ok(guards) => Some(guards),
        Err(error) => {
            tracing::warn!(
                shard_id = key.as_i32(),
                error = %error,
                "background tick skipped: this process is fenced on this shard"
            );
            None
        }
    }
}
