//! Resolve the shard of an external target.

use diesel::sql_types::{Integer, Text, Uuid as SqlUuid};
use diesel_async::{AsyncConnection, AsyncPgConnection, RunQueryDsl};

use uuid::Uuid;

use crate::error::{HarvestError, HarvestResult, database_error};
use crate::shard::ShardedDbPool;
use crate::types::{ExecutionId, ShardId};

use super::observe::OptionalRow;
use super::resolve::resolve_execution_shard;

/// Resolve which shard an [`ExternalTarget`](crate::types::ExternalTarget)
/// currently lives on, following the forwarding pointer a rebalance leaves
/// behind.
///
/// The async, forwarding-aware companion to
/// [`ShardedDbPool::exact_pool_for_target`]. The engine's own id-routed
/// delivery paths need it: the external-signal, external-cancel and
/// external-await outboxes. They decode the raw shard bytes. Without this,
/// they would deliver to the shard a migrated run *originated* on. That is
/// not a delayed delivery but a permanent wrong answer. The sealed row
/// reads as terminal. So the sender's history records
/// `ExternalSignalFailed` with `target_terminal` for a workflow that is
/// alive and well on another shard.
///
/// **Best-effort by design.** A failure to resolve returns the
/// un-forwarded shard, which is exactly the pre-#964 behaviour. So a
/// transient error degrades to "route as before" and does not stall the
/// outbox. Single-shard deployments and `WorkflowId`-shaped targets skip
/// the lookup entirely.
pub async fn resolve_target_shard(
    pool: &ShardedDbPool,
    target: &crate::types::ExternalTarget,
    fallback_shard: ShardId,
) -> ShardId {
    let unforwarded = match target {
        crate::types::ExternalTarget::ExecutionId(id) => pool.routed_shard_for_execution(*id),
        crate::types::ExternalTarget::WorkflowId { .. } => {
            crate::shard::external_target_owning_shard(target).unwrap_or(fallback_shard)
        }
    };
    if pool.len() <= 1 {
        return unforwarded;
    }
    let exec_id = match target {
        crate::types::ExternalTarget::ExecutionId(id) => *id,
        // A business-key target hashes to a fixed shard. A rebalanced run's
        // SEAL still sits exactly there. The migration deliberately keeps
        // `MIGRATED` inside the active-uniqueness index, so the business
        // key never moves. A stop there would deliver to the seal. The
        // cancel outbox reads it as terminal and records
        // `ExternalCancelDelivered` for a workflow that keeps running. The
        // signal outbox sits on it forever. So resolve the key to its
        // execution id on the hashed shard first. Then follow that id's
        // pointer like any other.
        crate::types::ExternalTarget::WorkflowId {
            workflow_name,
            workflow_id,
        } => match resolve_business_key(pool, unforwarded, workflow_name, workflow_id).await {
            Some(id) => id,
            None => return unforwarded,
        },
    };
    resolve_execution_shard(pool, exec_id)
        .await
        .unwrap_or(unforwarded)
}

/// The execution id currently holding `(workflow_name, workflow_id)` on
/// `shard`, if any.
///
/// Best-effort, like its caller: `None` means "route as before", never an
/// error. The lookup deliberately includes `MIGRATED`/`MIGRATING`. That is
/// the whole point. The seal still holds the business key on the hashed
/// shard after the run itself has moved.
pub(super) async fn resolve_business_key(
    pool: &ShardedDbPool,
    shard: ShardId,
    workflow_name: &str,
    workflow_id: &str,
) -> Option<ExecutionId> {
    let mut conn = checkout(pool, shard).await.ok()?;
    business_key_on(&mut conn, workflow_name, workflow_id).await
}

/// [`resolve_business_key`]'s query, against a connection the caller
/// already holds.
pub(super) async fn business_key_on(
    conn: &mut AsyncPgConnection,
    workflow_name: &str,
    workflow_id: &str,
) -> Option<ExecutionId> {
    // A reconciled `MIGRATED` seal (`migrated_run_terminal_at` set) no
    // longer holds this business key here (issue #1317 review, P1
    // follow-up). It is excluded from this lookup exactly like it is
    // excluded from the active-uniqueness index. The same exclusion
    // applies to every other "is this key still occupied" predicate in
    // this file. Without the exclusion, external-target resolution
    // would keep routing through a released seal indefinitely, past
    // the point a fresh same-key run could exist elsewhere.
    let row: Option<BusinessKeyRow> = diesel::sql_query(
        "SELECT id FROM harvest_workflow_executions \
          WHERE workflow_name = $1 AND workflow_id = $2 \
            AND state IN ('RUNNING', 'PAUSED', 'MIGRATED', 'MIGRATING') \
            AND migrated_run_terminal_at IS NULL \
          ORDER BY started_at DESC LIMIT 1",
    )
    .bind::<Text, _>(workflow_name)
    .bind::<Text, _>(workflow_id)
    .get_result(conn)
    .await
    .optional_row()
    .ok()
    .flatten();
    row.map(|r| ExecutionId::from_uuid(r.id))
}

#[derive(diesel::QueryableByName)]
struct BusinessKeyRow {
    #[diesel(sql_type = SqlUuid)]
    id: Uuid,
}

/// Best-effort: repoint the execution's **origin** shard straight at the new
/// target, so a run migrated twice does not accumulate hops.
///
/// Deliberately fallible-and-ignored. Correctness comes from following the
/// chain in [`resolve_execution_shard`]; this only shortens it. A failure
/// here costs one extra hop on later lookups and nothing else, so it must
/// never fail a migration that has already committed.
///
/// With `fenced`, the update runs in a transaction that first checks the
/// DR fence of the origin shard (issue #1839). A node without write
/// authority there then skips the collapse.
pub(super) async fn collapse_forward_chain(
    pool: &ShardedDbPool,
    exec_id: ExecutionId,
    source_shard: ShardId,
    target_shard: ShardId,
    fenced: bool,
) {
    let origin = exec_id.shard();
    if origin == source_shard || origin == target_shard {
        return;
    }
    let Ok(mut conn) = checkout(pool, origin).await else {
        return;
    };
    let _ = Box::pin(conn.transaction::<(), HarvestError, _>(async |conn| {
        if fenced {
            crate::replication::assert_fence(conn, origin).await?;
        }
        diesel::sql_query(
            "UPDATE harvest_workflow_executions SET migrated_to_shard = $2 \
              WHERE id = $1 AND migrated_to_shard IS NOT NULL",
        )
        .bind::<SqlUuid, _>(exec_id.as_uuid())
        .bind::<Integer, _>(target_shard.as_i32())
        .execute(&mut *conn)
        .await
        .map_err(database_error)?;
        Ok(())
    }))
    .await;
}

/// Check out a connection for an execution's **entry point** -- the shard
/// its id hashes to, or the shard it lives on now.
///
/// Unlike [`checkout`], this falls back to the pool's default shard when no
/// pool is registered for `shard`. That is exactly the contract of
/// [`ShardedDbPool::pool_for`]. Every other read path in the engine uses it
/// to reach a run's own database. A single-pool deployment registers one
/// pool under one shard id. That is the default, and every non-sharded test
/// harness. Without the fallback, an `ExecutionId` whose shard bits name
/// anything else would be unreachable, although its row sits right there.
///
/// Safe because every query behind it is keyed by execution id. A fallback
/// that lands on the wrong database finds no row and answers `NotFound`,
/// never another run's data.
///
/// Deliberately NOT used for a shard named by a `migrated_to_shard` pointer,
/// by a migration record, or by an operator-declared retired-shard forward.
/// Each of those names one specific database. A silent fallback to the
/// default there would resolve the run to the wrong shard. On the erase
/// path, it would scrub the wrong copy.
///
/// The fence check names `shard`, not the pool the fallback reaches. The
/// authorizer hook shows the policy the shard an id routes to, and the
/// fallback is a deployment detail below that name (issue #1803).
pub(super) async fn checkout_entry(
    pool: &ShardedDbPool,
    shard: ShardId,
) -> HarvestResult<crate::replication::FencedConn> {
    crate::shard_fence::check(shard)?;
    crate::replication::fenced_checkout(pool.pool_for(shard))
        .await
        .map_err(|e| HarvestError::ShardUnavailable {
            shard_id: shard.as_i32(),
            reason: format!("pool checkout failed: {e}"),
        })
}

/// Check out a connection to exactly `shard`, with no fallback.
///
/// This is the one checkout every forwarding hop goes through, so the
/// shard fence (issue #1803) is checked here before the pool is touched.
pub(super) async fn checkout(
    pool: &ShardedDbPool,
    shard: ShardId,
) -> HarvestResult<crate::replication::FencedConn> {
    crate::shard_fence::check(shard)?;
    let shard_pool = pool
        .exact_pool_for(shard)
        .ok_or_else(|| HarvestError::ShardUnavailable {
            shard_id: shard.as_i32(),
            reason: "no database pool is configured for this shard on this node".to_string(),
        })?;
    crate::replication::fenced_checkout(shard_pool)
        .await
        .map_err(|e| HarvestError::ShardUnavailable {
            shard_id: shard.as_i32(),
            reason: format!("pool checkout failed: {e}"),
        })
}
