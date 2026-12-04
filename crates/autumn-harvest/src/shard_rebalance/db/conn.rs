//! Connections to the shard where an execution lives.

use diesel::sql_types::Uuid as SqlUuid;
use diesel_async::{AsyncPgConnection, RunQueryDsl};

use crate::error::{HarvestError, HarvestResult};
use crate::shard::ShardedDbPool;
use crate::types::{ExecutionId, ShardId};

use super::legal_hold::ForwardRow;
use super::observe::OptionalRow;
use super::target::{checkout, checkout_entry};
use crate::shard_rebalance::{MAX_FORWARD_HOPS, resolve_forward_chain};

/// Check out a connection to one specific shard, failing closed when this
/// node has no pool for it.
///
/// Exposed for the cross-residence sweeps that walk a
/// [`residence_chain`](crate::shard_rebalance::residence_chain). They already
/// hold the shard ids. They must not re-derive them through a path that can
/// fall back to the default shard.
///
/// # Errors
///
/// [`HarvestError::ShardUnavailable`] when no pool is configured for
/// `shard` on this node, or when the checkout itself fails.
pub async fn conn_for_shard(
    pool: &ShardedDbPool,
    shard: ShardId,
) -> HarvestResult<crate::replication::FencedConn> {
    checkout(pool, shard).await
}

/// A connection actually bound to the shard a caller needs, produced by
/// [`bind_to_shard`].
///
/// Resolving a live attempt's residence (issue #1596) tells a caller
/// WHICH shard it must operate on, but does not move the caller's own
/// connection there. `Held` is the connection the caller already had,
/// reused because it already lives on the target shard's physical pool.
/// `Fresh` is a connection this call checked out itself, because the
/// target shard is a genuinely different database. A caller must run
/// every follow-up query through [`ResidentConn::as_mut`]. It must never
/// go through its own original connection directly. The whole point is
/// that the two can differ.
pub enum ResidentConn<'a> {
    Held(&'a mut AsyncPgConnection),
    Fresh(Box<crate::replication::FencedConn>),
}

impl AsMut<AsyncPgConnection> for ResidentConn<'_> {
    fn as_mut(&mut self) -> &mut AsyncPgConnection {
        match self {
            Self::Held(conn) => conn,
            Self::Fresh(conn) => conn,
        }
    }
}

/// Bind to `target_shard`, the shard a resolved execution actually lives
/// on (issue #1596 follow-up review, comment 4052389744).
///
/// `resolve_live_attempt` (and its siblings) can discover, mid-walk,
/// that the execution a caller asked about now lives elsewhere. It may
/// sit on a different shard than the connection the caller already
/// holds. Returning only the resolved row left every caller still holding its ORIGINAL
/// connection. A follow-up read or write against the resolved execution
/// then silently ran against the wrong database whenever a hop had
/// moved. That is the same class of bug the retry-chain walker itself
/// was fixed for, one layer up.
///
/// Reuses `held_conn` when `target_shard` shares its physical pool with
/// `held_shard`. That is the overwhelmingly common case, and it is
/// free. Otherwise checks out a fresh connection scoped to
/// `target_shard` via [`conn_for_shard`].
///
/// # Errors
///
/// [`HarvestError::ShardUnavailable`] when `target_shard` has no pool
/// configured on this node.
pub async fn bind_to_shard<'a>(
    held_conn: &'a mut AsyncPgConnection,
    pool: &ShardedDbPool,
    held_shard: ShardId,
    target_shard: ShardId,
) -> HarvestResult<ResidentConn<'a>> {
    // The held branch makes no checkout, so the shard fence is checked
    // here for both branches (issue #1803).
    crate::shard_fence::check(target_shard)?;
    if target_shard == held_shard || pool.same_physical_pool(target_shard, held_shard) {
        return Ok(ResidentConn::Held(held_conn));
    }
    Ok(ResidentConn::Fresh(Box::new(
        conn_for_shard(pool, target_shard).await?,
    )))
}

/// Check out a connection for an execution's **live** residence.
///
/// Tolerates a deployment that registers no pool under that shard id. See
/// [`checkout_entry`] for why the live residence resolves this way and a
/// prior residence deliberately does not.
///
/// # Errors
///
/// [`HarvestError::ShardUnavailable`] when the checkout itself fails. Unlike
/// [`conn_for_shard`], an unregistered shard is not an error: it falls back
/// to the pool's default.
pub async fn conn_for_live_shard(
    pool: &ShardedDbPool,
    shard: ShardId,
) -> HarvestResult<crate::replication::FencedConn> {
    checkout_entry(pool, shard).await
}

/// The forwarding probe: "has this execution been rebalanced off this
/// shard, and if so, to where?"
///
/// One primary-key lookup against a partial index that holds only migrated
/// rows — zero rows until an operator rebalances.
pub(super) async fn read_forward(
    conn: &mut AsyncPgConnection,
    exec_id: ExecutionId,
) -> HarvestResult<Option<ShardId>> {
    // Matched on the POINTER, not on `state = 'MIGRATED'`. A sealed row can
    // legitimately be force-written to another state afterwards.
    // `terminate_workflow_execution` carries no state precondition by
    // design. An id must keep resolving across that. Otherwise an operator
    // override would silently orphan every reference to the run.
    let row: Option<ForwardRow> = diesel::sql_query(
        "SELECT migrated_to_shard AS forward FROM harvest_workflow_executions \
          WHERE id = $1 AND migrated_to_shard IS NOT NULL",
    )
    .bind::<SqlUuid, _>(exec_id.as_uuid())
    .get_result(conn)
    .await
    .optional_row()?;
    Ok(row.and_then(|r| r.forward).map(ShardId::new))
}

/// Check out a connection to the shard that **currently hosts** `exec_id`,
/// following the forwarding pointer a rebalance leaves behind.
///
/// This is the id-routed read/write path's half of the identity contract.
/// The `ExecutionId` is never re-minted. So the first checkout goes exactly
/// where it always did, and only a run that has actually moved pays for a
/// second hop.
///
/// **A single-shard deployment pays nothing at all.** With one pool there
/// is nowhere to migrate to, so the probe is skipped entirely. The returned
/// connection is byte-for-byte the one `pool_for_execution` gave before
/// issue #964. A multi-shard deployment pays one primary-key lookup
/// against a partial index that is empty until an operator rebalances.
///
/// # Errors
///
/// [`HarvestError::ShardUnavailable`] when a shard on the chain cannot be
/// reached from this node, or when the chain exceeds [`MAX_FORWARD_HOPS`].
pub async fn conn_for_execution_forwarded(
    pool: &ShardedDbPool,
    exec_id: ExecutionId,
) -> HarvestResult<crate::replication::FencedConn> {
    conn_for_execution_forwarded_with_shard(pool, exec_id)
        .await
        .map(|(conn, _)| conn)
}

/// [`conn_for_execution_forwarded`], also returning the shard the
/// connection was checked out from (issue #1317).
///
/// A caller that must attribute the connection to a shard afterwards (an audit
/// log, say) would otherwise have to re-resolve it. It would need a second call
/// such as
/// [`resolve_execution_shard`](crate::shard_rebalance::resolve_execution_shard).
/// That call checks out its own connection, and can deadlock a pool-size-one
/// shard against the one this call already holds. Returning the shard here
/// means the caller never checks out a second connection to answer that
/// question.
///
/// # Errors
///
/// Same as [`conn_for_execution_forwarded`].
pub async fn conn_for_execution_forwarded_with_shard(
    pool: &ShardedDbPool,
    exec_id: ExecutionId,
) -> HarvestResult<(crate::replication::FencedConn, ShardId)> {
    // The first hop keeps `pool_for_execution`'s default-shard fallback.
    // So every pre-#964 routing behaviour is unchanged. That includes the
    // mid-rollout cases where the pool map and the router legitimately
    // disagree.
    let origin = pool.routed_shard_for_execution(exec_id);
    // `pool_for` (issue #1317) silently substitutes the default
    // shard's pool when `origin` has none configured. The returned
    // shard must name the pool the connection actually comes from, not
    // `origin`. Otherwise a caller attributing this connection to a
    // shard (an audit log, say) mislabels every row it writes during
    // the fallback.
    let checkout_shard = if pool.exact_pool_for(origin).is_some() {
        origin
    } else {
        pool.default_shard()
    };
    // The entry hop bypasses `checkout_entry`, so it checks the shard
    // fence itself (issue #1803). The fence names `origin`, the shard
    // the authorizer hook showed the policy, as `checkout_entry` does.
    crate::shard_fence::check(origin)?;
    let mut conn = crate::replication::fenced_checkout(pool.pool_for_execution(exec_id))
        .await
        .map_err(|e| HarvestError::ShardUnavailable {
            shard_id: origin.as_i32(),
            reason: format!("pool checkout failed: {e}"),
        })?;

    if pool.len() <= 1 {
        return Ok((conn, checkout_shard));
    }

    let mut current = checkout_shard;
    for _ in 0..MAX_FORWARD_HOPS {
        let Some(next) = read_forward(&mut conn, exec_id).await? else {
            return Ok((conn, current));
        };
        // A pointer names the shard the run lives on now. The fence
        // decides on that name before any read there, also when the
        // aliasing shortcut below reuses `conn` (issue #1803).
        crate::shard_fence::check(next)?;
        // A pre-split staging rollout can alias `next` onto `current`'s
        // own physical pool (issue #1596 follow-up review, comment
        // 4054062532). An unconditional checkout here would wait on
        // that same pool for a second connection, one this call
        // itself already holds. `conn` already reads the identical
        // physical row `next` would resolve to. Aliasing means the
        // same underlying database; a fresh checkout would only read
        // that same row again. Reuse `conn` and stop here rather
        // than re-reading it for no new information.
        if next == current || pool.same_physical_pool(next, current) {
            return Ok((conn, next));
        }
        conn = checkout(pool, next).await?;
        current = next;
    }
    resolve_forward_chain(checkout_shard, |_| Some(current)).map(|_| (conn, current))
}
