//! Forwarding: resolve the shard where an execution lives.

use diesel::sql_types::{Integer, Jsonb, Nullable, Uuid as SqlUuid};
use diesel_async::{AsyncPgConnection, RunQueryDsl};

use serde_json::Value;

use crate::error::{HarvestError, HarvestResult};
use crate::shard::ShardedDbPool;
use crate::types::{ExecutionId, ShardId};

use super::conn::read_forward;
use super::observe::OptionalRow;
use super::target::{business_key_on, checkout, checkout_entry, resolve_business_key};
use crate::shard_rebalance::{MAX_FORWARD_HOPS, resolve_forward_chain};

// ── Forwarding ───────────────────────────────────────────────────────────

/// Resolve where an execution physically lives, following the forwarding
/// chain a migration leaves behind.
///
/// This is the runtime half of the identity decision. The `ExecutionId` is
/// never re-minted, so its encoded shard remains the **entry point**. This
/// walk turns that entry point into the current residence. The common
/// case is an execution that never moved. For it, the walk is one indexed
/// lookup on the shard the id already pointed at.
///
/// # Errors
///
/// [`HarvestError::ShardUnavailable`] when a shard on the chain has no pool
/// here, or when the chain exceeds [`MAX_FORWARD_HOPS`].
pub async fn resolve_execution_shard(
    pool: &ShardedDbPool,
    exec_id: ExecutionId,
) -> HarvestResult<ShardId> {
    let origin = pool.routed_shard_for_execution(exec_id);
    // Did routing apply an operator-declared retired-shard forward? If so
    // `origin` is a SUCCESSOR. It names one specific database, exactly as a
    // `migrated_to_shard` pointer does. The operator has asserted that A is
    // gone and its ids now live on B. An answer from the default shard
    // instead of B reads the wrong database and returns a confident 404.
    // Tolerate a missing pool only for an id resolving to its own encoded
    // shard: the single-pool case `checkout_entry` exists for.
    let forwarded = !exec_id.shard().is_unencoded() && origin != exec_id.shard();
    // `checkout_entry` falls back to the default pool when `origin` has no
    // pool of its own (issue #1317). `entry_shard` is the shard that
    // fallback actually reads from. A resolution ending at the entry hop
    // then reports where the connection came from, not the id's decoded
    // origin. Only the entry hop can fall back -- every later hop follows a
    // stored pointer through `checkout`, which has none.
    let entry_shard = if !forwarded && pool.exact_pool_for(origin).is_none() {
        pool.default_shard()
    } else {
        origin
    };
    let mut current = origin;
    for hop in 0..MAX_FORWARD_HOPS {
        // The ORIGIN hop is tolerant (see `checkout_entry`) unless routing
        // already forwarded it. Every later hop follows a stored pointer
        // that names one specific database. It must resolve there or fail.
        let mut conn = if hop == 0 && !forwarded {
            checkout_entry(pool, current).await?
        } else {
            checkout(pool, current).await?
        };
        match read_forward(&mut conn, exec_id).await? {
            None => return Ok(if hop == 0 { entry_shard } else { current }),
            Some(next) => current = next,
        }
    }
    // Mirrors `resolve_forward_chain`'s bound and error exactly; the pure
    // function is what the unit tests pin, this is its async twin.
    resolve_forward_chain(origin, |_| Some(origin))
}

/// [`resolve_execution_shard`], for a caller already holding a connection
/// from the pool that serves `held_shard`.
///
/// The hop-walk above has no notion of an already-held connection, so a hop
/// landing on `held_shard`'s own pool still calls `checkout`, an
/// unconditional `pool.get()`. Under the documented pool-size-1
/// configuration that pool has nothing left to hand out, and the call
/// blocks forever (issue #1324). A migration's forwarding pointer is
/// usually collapsed straight to the live shard, in one hop. The walk still
/// confirms with one more read past it. That confirmation is exactly where
/// a rebalanced target lands back on the caller's own pool.
///
/// Every hop whose shard resolves to the SAME physical pool as
/// `held_shard` reads on `conn` instead of checking one out. Only a
/// genuinely different database is reached through `pool`, mirroring how
/// [`resolve_target_shard_holding`] already does this for a `WorkflowId`
/// target.
///
/// # Errors
///
/// Same as [`resolve_execution_shard`].
pub async fn resolve_execution_shard_holding(
    conn: &mut AsyncPgConnection,
    pool: &ShardedDbPool,
    exec_id: ExecutionId,
    held_shard: ShardId,
) -> HarvestResult<ShardId> {
    let held_pool = pool.pool_for(held_shard);
    let origin = pool.routed_shard_for_execution(exec_id);
    let forwarded = !exec_id.shard().is_unencoded() && origin != exec_id.shard();
    let mut current = origin;
    for hop in 0..MAX_FORWARD_HOPS {
        // A hop that reads on the held connection makes no checkout, so
        // the shard fence is checked here for every hop (issue #1803).
        crate::shard_fence::check(current)?;
        // The ORIGIN hop is tolerant (see `checkout_entry`) unless routing
        // already forwarded it, exactly like `resolve_execution_shard`.
        // Every hop after it names one specific database, and must fail
        // closed rather than fall back. So `on_held` uses `exact_pool_for`
        // there. `pool_for`'s default-shard fallback would let a
        // genuinely unconfigured forwarded hop alias onto `held_shard`'s
        // pool by coincidence. It would then read `conn`'s database in
        // its place, and report a never-inspected hop as resolved
        // (issue #1324).
        //
        // Each branch also records `actual_shard`: the shard whose database
        // this hop's read really ran against. It is not always `current`.
        // An unconfigured origin reaches a database only through a
        // default-pool fallback. That fallback sits on either side of the
        // read: `pool_for`'s here, or `checkout_entry`'s own inside the
        // "else" branch below. A resolution that ends at this hop must
        // report the shard that fallback actually used. Reporting the
        // unconfigured `current` instead hands the caller a value
        // `conn_for_shard` cannot open, even though the row was just read
        // successfully.
        let (forward, actual_shard) = if hop == 0 && !forwarded {
            if crate::external_target_location::same_underlying_pool(
                pool.pool_for(current),
                held_pool,
            ) {
                // Read on the caller's OWN held connection, so the
                // database actually reached is `held_shard`'s, whether
                // or not `current` has a configured pool of its own.
                (read_forward(conn, exec_id).await?, held_shard)
            } else {
                // A fresh checkout. Mirror `resolve_execution_shard`'s
                // own entry-hop normalization: `checkout_entry` falls
                // back to the default pool when `current` has none.
                let actual = if pool.exact_pool_for(current).is_none() {
                    pool.default_shard()
                } else {
                    current
                };
                let mut hop_conn = checkout_entry(pool, current).await?;
                (read_forward(&mut hop_conn, exec_id).await?, actual)
            }
        } else {
            let Some(shard_pool) = pool.exact_pool_for(current) else {
                return Err(HarvestError::ShardUnavailable {
                    shard_id: current.as_i32(),
                    reason: "no database pool is configured for this shard on this node"
                        .to_string(),
                });
            };
            if crate::external_target_location::same_underlying_pool(shard_pool, held_pool) {
                (read_forward(conn, exec_id).await?, current)
            } else {
                let mut hop_conn = checkout(pool, current).await?;
                (read_forward(&mut hop_conn, exec_id).await?, current)
            }
        };
        match forward {
            None => return Ok(actual_shard),
            Some(next) => current = next,
        }
    }
    resolve_forward_chain(origin, |_| Some(origin))
}

/// Every shard this execution has ever physically occupied, oldest first,
/// ending with the shard that hosts it **now**.
///
/// [`resolve_execution_shard`] answers "where do I write?", which the
/// runtime paths want. This answers "where does a copy of this run's data
/// still sit?". That is a different and strictly larger question. A
/// rebalance leaves the source copy in place, sealed, until retention
/// collects it. Some callers must reach **all** of an execution's bytes,
/// not just its live ones. GDPR payload erasure is the main one. They
/// visit this whole list, not only its last element.
///
/// **It is read from `migrated_from_shards`, not walked backwards along the
/// forwarding pointers, and that distinction is load-bearing.** The pointers
/// are deliberately *collapsed*. A completed migration best-effort rewrites
/// the origin's pointer to skip straight to the newest residence. So hops
/// do not accumulate past [`MAX_FORWARD_HOPS`]. After A → B → C, A points
/// at C and the pointer graph has no trace of B. Yet B's sealed copy still
/// holds the run's full payloads. A chain derived from the pointers would
/// report `[A, C]`. An erasure built on it would claim success without
/// touching B. Every activation appends to the durable array, and nothing
/// collapses it. So it is exact, whatever the routing layer does to the
/// pointers.
///
/// The chain is `[origin]` for every execution that has never moved. That
/// is every execution on a single-shard deployment, and all but a handful
/// anywhere else.
///
/// # Errors
///
/// [`HarvestError::ShardUnavailable`] when the live shard has no pool here
/// or the forwarding walk exceeds [`MAX_FORWARD_HOPS`].
/// [`HarvestError::Database`] when the stored residence array cannot be
/// decoded. That fails closed, because a caller that must reach every copy
/// must not get a silently-shortened list.
pub async fn residence_chain(
    pool: &ShardedDbPool,
    exec_id: ExecutionId,
) -> HarvestResult<Vec<ShardId>> {
    let live = resolve_execution_shard(pool, exec_id).await?;
    let mut conn = checkout_entry(pool, live).await?;
    // The execution row first, and the SUMMARY as the fallback. After a
    // migrated run terminates, the live shard's retention janitor deletes
    // the execution row. It keeps only a compact
    // `harvest_execution_summaries` row. The sealed source copies survive,
    // because retention deliberately never purges a `MIGRATED` row. That
    // would destroy the forwarding pointer. The absent execution row does
    // not mean "never migrated". That reading would report a clean erasure
    // over the copies that still hold the data. So demotion carries the
    // array onto the summary, and this reads it back.
    let row: Option<PriorShardsRow> = diesel::sql_query(
        "SELECT COALESCE(e.migrated_from_shards, s.migrated_from_shards) AS shards \
           FROM (SELECT $1::uuid AS id) k \
           LEFT JOIN harvest_workflow_executions e ON e.id = k.id \
           LEFT JOIN harvest_execution_summaries s ON s.execution_id = k.id \
          WHERE e.id IS NOT NULL OR s.execution_id IS NOT NULL",
    )
    .bind::<SqlUuid, _>(exec_id.as_uuid())
    .get_result(&mut *conn)
    .await
    .optional_row()?;

    let mut chain: Vec<ShardId> = match row.and_then(|r| r.shards) {
        None => Vec::new(),
        Some(value) => serde_json::from_value::<Vec<i32>>(value)
            .map_err(|e| {
                HarvestError::Database(format!(
                    "execution {exec_id} has an undecodable migrated_from_shards \
                     residence history: {e}"
                ))
            })?
            .into_iter()
            .map(ShardId::new)
            .collect(),
    };
    // De-duplicate PRESERVING THE LIVE SHARD AS THE LAST ELEMENT.
    //
    // The design supports a reverse migration (A → B → A), so a drain can
    // be undone. It stores `[A, B]` and is live on A, giving `[A, B, A]`.
    // A first-occurrence dedup would collapse that to `[A, B]`, with B in
    // the final position. Every consumer reads the last element as the
    // live residence. `erase_workflow_payloads_all_residences` would then
    // apply the terminal-state and legal-hold gates to the SEALED copy. It
    // would report that outcome as the answer. So the live shard's earlier
    // occurrence is dropped, not its final one.
    chain.retain(|shard| *shard != live);
    let mut seen = std::collections::HashSet::new();
    chain.retain(|shard| seen.insert(*shard));
    chain.push(live);
    Ok(chain)
}

#[derive(diesel::QueryableByName)]
pub(super) struct TargetInputRow {
    #[diesel(sql_type = Jsonb)]
    pub(super) input: Value,
}

#[derive(diesel::QueryableByName)]
pub(super) struct ActivationRow {
    #[diesel(sql_type = Nullable<Jsonb>)]
    pub(super) payload: Option<Value>,
}

#[derive(diesel::QueryableByName)]
struct PriorShardsRow {
    #[diesel(sql_type = Nullable<Jsonb>)]
    shards: Option<Value>,
}

/// The shard an execution **currently** lives on, read from a connection
/// that already holds it — no pool checkout of any kind.
///
/// This is the caller-side companion to [`resolve_execution_shard`]. It
/// exists because that function cannot be used here. The engine's outbox
/// sweeps run inside a transaction on the caller's own shard. They then
/// decide whether the delivery target resolves to that *same pool*. A
/// wrong answer sends them down the cross-pool branch. That branch checks
/// out a second connection from the pool already driving the transaction.
/// It self-deadlocks a pool of the supported minimum size one.
/// `ExecutionId` encodes where a run *originated*. So a rebalanced caller
/// compares its origin against the target's residence. The two disagree
/// even when both are the same database.
///
/// Resolving the caller's residence the usual way would need a checkout of
/// its own: the same deadlock, one level down. Its `shard_id` column
/// follows the run across a migration. The copy carries every column and
/// the cutover updates it. So the connection in hand already knows the
/// answer.
///
/// Returns `None` when the row is not on this connection at all. The
/// caller then falls back to the id's encoded shard, which is the pre-#964
/// behaviour.
pub async fn shard_of_held_row(
    conn: &mut AsyncPgConnection,
    exec_id: ExecutionId,
) -> Option<ShardId> {
    let row: Option<ShardIdRow> =
        diesel::sql_query("SELECT shard_id FROM harvest_workflow_executions WHERE id = $1")
            .bind::<SqlUuid, _>(exec_id.as_uuid())
            .get_result(conn)
            .await
            .optional_row()
            .ok()
            .flatten();
    row.map(|r| ShardId::new(r.shard_id))
}

#[derive(diesel::QueryableByName)]
struct ShardIdRow {
    #[diesel(sql_type = Integer)]
    shard_id: i32,
}

/// Where an execution's row on the **held** database forwards to, or
/// `None` when it has not moved.
///
/// The connection-based twin of [`resolve_execution_shard`]'s first hop.
/// It exists for a hard constraint, not for convenience. A caller inside a
/// transaction holds a connection from one of `pool`'s databases. A SECOND
/// connection from that same pool blocks forever under the documented
/// pool-size-1 configuration (issue #751). So a residence lookup made while
/// such a connection is held must read on it, not check out beside it.
///
/// One read is the whole answer. `collapse_forward_chain` rewrites an
/// origin's pointer straight to the final target. So a pointer read here
/// does not need the hop loop of [`resolve_execution_shard`]. That loop
/// covers the window before a chain is collapsed.
pub async fn forward_of_held_row(
    conn: &mut AsyncPgConnection,
    exec_id: ExecutionId,
) -> Option<ShardId> {
    read_forward(conn, exec_id).await.ok().flatten()
}

/// [`resolve_target_shard`](crate::shard_rebalance::resolve_target_shard), for
/// a caller already holding a connection from the pool that serves
/// `held_shard`.
///
/// Identical in result. The difference is where the lookups run. Each one
/// that would land on the held database runs on `conn`. A second
/// connection from the pool that lent it self-deadlocks a size-1 pool
/// (issue #751). Only a genuinely different database is reached through
/// `pool`. There a checkout cannot contend with the held connection.
pub async fn resolve_target_shard_holding(
    conn: &mut AsyncPgConnection,
    pool: &ShardedDbPool,
    target: &crate::types::ExternalTarget,
    held_shard: ShardId,
) -> ShardId {
    let unforwarded = match target {
        crate::types::ExternalTarget::ExecutionId(id) => pool.routed_shard_for_execution(*id),
        crate::types::ExternalTarget::WorkflowId { .. } => {
            crate::shard::external_target_owning_shard(target).unwrap_or(held_shard)
        }
    };
    if pool.len() <= 1 {
        return unforwarded;
    }
    // `same_underlying_pool`, NOT `std::ptr::eq` on the two `&DbPool`
    // (issue #1146). `ShardedDbPool` stores every shard's pool in its own
    // map slot. So pointer equality of the slots is really *shard-id*
    // equality, and calls two aliases of one database different. Here that
    // would be worse than cosmetic. An alias judged "not held" makes this
    // lookup check out a second connection from the very pool the caller
    // holds one from. That is the deadlock this function exists to avoid.
    let on_held = |shard: ShardId| {
        crate::external_target_location::same_underlying_pool(
            pool.pool_for(shard),
            pool.pool_for(held_shard),
        )
    };

    let exec_id = match target {
        crate::types::ExternalTarget::ExecutionId(id) => *id,
        crate::types::ExternalTarget::WorkflowId {
            workflow_name,
            workflow_id,
        } => {
            let found = if on_held(unforwarded) {
                business_key_on(conn, workflow_name, workflow_id).await
            } else {
                resolve_business_key(pool, unforwarded, workflow_name, workflow_id).await
            };
            match found {
                Some(id) => id,
                None => return unforwarded,
            }
        }
    };

    if on_held(pool.routed_shard_for_execution(exec_id)) {
        forward_of_held_row(conn, exec_id)
            .await
            .unwrap_or(unforwarded)
    } else {
        resolve_execution_shard(pool, exec_id)
            .await
            .unwrap_or(unforwarded)
    }
}
