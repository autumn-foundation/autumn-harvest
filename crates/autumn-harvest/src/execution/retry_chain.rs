//! Routing of a logical handle across the workflow retry chain (issue #843).

use crate::cached_stmt::CachePreparedDsl as _;
use diesel::ExpressionMethods;
use diesel::OptionalExtension;
use diesel::QueryDsl;
use diesel::SelectableHelper;
use diesel_async::AsyncPgConnection;
use diesel_async::RunQueryDsl;
use uuid::Uuid;

use super::cancel::cancel_workflow_execution;
use super::params::CancelledWorkflowExecution;
use super::pause::PausedWorkflowExecution;
use super::pause::ResumedWorkflowExecution;
use super::pause::pause_workflow_execution;
use super::resume::resume_workflow_execution;
use super::terminate::terminate_workflow_execution;
use crate::error::HarvestError;
use crate::error::HarvestResult;
use crate::error::database_error;
use crate::models::WorkflowExecution;
use crate::schema::harvest_workflow_executions;
use crate::shard::ShardedDbPool;
use crate::types::ExecutionId;
use crate::types::ShardId;

// ── Logical-handle routing across the workflow-level retry chain (#843) ────

/// Upper bound on how far [`resolve_live_attempt`] walks the workflow-level
/// retry chain (issue #523).
///
/// A cycle is impossible by construction, because every retry is inserted with
/// a fresh `exec_id`. So this is a defensive backstop, not a correctness
/// dependency.
/// It sits far above any realistic `max_attempts` for *workflow-level* retry,
/// where each attempt is a whole fresh execution.
///
/// The bound is **not** an enforced invariant. [`crate::policy::RetryPolicy`]
/// accepts an arbitrary `u32` `max_attempts`, and the builder's
/// `max_workflow_attempts` ceiling is optional. So a chain deeper than this is
/// expressible. Exhausting the walk is therefore treated as a pathological
/// chain and **fails closed** with [`HarvestError::RetryChainMaxDepthExceeded`].
/// It does not return the deepest row reached. That row may itself be `FAILED`
/// with a live successor beyond the bound. Returning it would silently route
/// every routed operation to a stale attempt: the exact bug issue #843 fixes.
pub const RETRY_CHAIN_MAX_DEPTH: usize = 256;

/// Bound on how many times a mutating operation is re-driven when the retry
/// chain advanced underneath it (see [`redrive_target`]).
///
/// Each re-drive strictly descends the chain, so the walk terminates well
/// before this bound. The bound exists only so a pathological database state
/// can never spin an operator request forever.
pub const RETRY_CHAIN_MAX_REDRIVES: usize = RETRY_CHAIN_MAX_DEPTH;

/// Follow the workflow-level retry chain (issue #523) from `exec_id` to the
/// **live attempt** and return it.
///
/// While the current row is `FAILED` *and* a successor with
/// `retry_of_exec_id = id` exists, advance to that successor; otherwise stop.
/// The returned execution is therefore:
///
/// * the row itself, for any non-`FAILED` state (including a live `RUNNING` or
///   `PAUSED` run, and every non-retry workflow) — a strict no-op;
/// * the row itself, for a `FAILED` run whose failure is the chain's final
///   outcome (no retry was scheduled), so post-mortem operations still target
///   it;
/// * otherwise the deepest (most recent) attempt.
///
/// **There is no window in which the chain has no execution row.** The retry
/// successor is inserted in the *same transaction* that seals the predecessor
/// `FAILED` and appends `WorkflowRetryScheduled`. So an external reader either
/// sees the predecessor still live, or sees it `FAILED` with its successor
/// already present. The successor's *task* may still be delayed (a queued
/// retry), but the row it routes to always exists.
///
/// # Errors
///
/// Returns [`HarvestError::NotFound`] when `exec_id` does not exist,
/// [`HarvestError::Database`] for query failures, and
/// [`HarvestError::RetryChainMaxDepthExceeded`] when the chain exceeds [`RETRY_CHAIN_MAX_DEPTH`]
/// (fail-closed — see that constant).
///
/// `pool`/`held_shard` name the shard `conn` is already checked out from.
/// That lets a hop which has itself been rebalanced be followed to its live
/// shard (issue #1596). See [`walk_retry_chain`] for why that residence check
/// exists.
///
/// Also returns the shard the live attempt actually lives on (issue #1596),
/// which can differ from `held_shard`. `conn` itself is not moved. A caller
/// that runs any follow-up query against the returned execution must first
/// [`crate::shard_rebalance::bind_to_shard`] using this shard. It must not
/// reuse `conn` unconditionally. Otherwise a follow-up against a live
/// attempt that hopped shards silently runs against the wrong database.
/// That is exactly the class of bug this whole primitive exists to close.
pub async fn resolve_live_attempt(
    conn: &mut AsyncPgConnection,
    pool: &ShardedDbPool,
    held_shard: ShardId,
    exec_id: ExecutionId,
) -> HarvestResult<(WorkflowExecution, ShardId)> {
    let mut chain = walk_retry_chain(conn, pool, held_shard, exec_id).await?;
    chain
        .pop()
        .ok_or_else(|| HarvestError::NotFound(format!("workflow execution {exec_id}")))
}

/// Walk the workflow-level retry chain (issue #523) from `exec_id`.
///
/// Returns every attempt in walk order: `exec_id` itself at index 0, the live
/// attempt last. A workflow that never retried yields a one-element vector.
///
/// This is the shared primitive behind [`resolve_live_attempt`] (which takes
/// the last element) and [`retry_chain_ids`]. It costs exactly the same number
/// of row loads the plain resolve already performed. The walk had to load
/// every intermediate row anyway to read its `state`.
///
/// # Residence, not just origin (issue #1596)
///
/// A retry successor is minted on its predecessor's shard. Nothing stops it
/// from being rebalanced away afterwards. Shard rebalancing (issue #964)
/// moves any quiescent execution, and a parked retry successor qualifies
/// like any other. `conn`/`held_shard` are only ever resolved for `exec_id`
/// as the CALLER understands its residence, typically its origin shard.
///
/// Reading a later hop on that same connection would find whatever row
/// physically exists there. After a rebalance, that is the origin shard's
/// sealed `MIGRATED` stub, not the live copy. `"MIGRATED" != "FAILED"`. The
/// old walk stopped right there and returned the stub as the live attempt.
/// That is silently wrong for every consumer, `load_effective_execution`
/// above all. A result waiter would poll a nonterminal seal forever. A
/// listener rebind would keep watching the wrong execution.
///
/// This holds for `exec_id` itself, the walk's seed, exactly as much as it
/// holds for a later retry hop (issue #1596 follow-up review, comment
/// 4053840606). The addressed execution can have been migrated
/// independent of any retry of its own. A caller's `conn` is typically
/// resolved for its origin shard alone, with no reason to know about a
/// migration. Reading the seed there first, before any hop check ever
/// runs, would see the same stale `MIGRATED` stub and stop the walk before
/// it starts. The seed's own residence is therefore resolved first, via
/// the same [`crate::shard_rebalance::resolve_execution_shard_holding`]
/// every later hop uses.
///
/// So every hop's residence is resolved before its state is trusted, via
/// [`crate::shard_rebalance::resolve_execution_shard_holding`]. A hop that
/// lands on the connection already in hand costs nothing extra. Only a hop
/// that has actually moved pays for a fresh checkout.
///
/// Every checkout past the seed is guarded by
/// [`crate::shard_rebalance::forwarding_hop_conflict`]. It checks both
/// `held_shard` (the caller's own connection, held for this whole call) and
/// the walk's own previous hop. This mirrors
/// [`crate::shard_rebalance::live_copy_is_terminal`]'s identical discipline.
/// Otherwise a hop landing back on either one could deadlock a
/// pool-size-one shard against a connection this call already holds open.
/// The seed's own checkout needs no such guard: it is the walk's first
/// read, so no other hop's connection is open yet to alias.
///
/// Each row is paired with the shard it was actually read from (issue #1596
/// follow-up review, comment 4052389744). That shard is not necessarily
/// `held_shard`, once a hop has moved, or even for the seed itself, once
/// its own migration is resolved. A caller that must act on a specific
/// element needs that element's own shard. [`retry_chain_ids`]'s own
/// consumers sometimes must act on an element other than the last one. Use
/// [`crate::shard_rebalance::bind_to_shard`] before running any follow-up
/// query against it. No index is guaranteed to sit on `conn`'s own shard.
///
/// # Errors
///
/// Returns [`HarvestError::NotFound`] when `exec_id` does not exist.
/// Returns [`HarvestError::Database`] for query failures. Returns
/// [`HarvestError::RetryChainMaxDepthExceeded`] when the chain exceeds
/// [`RETRY_CHAIN_MAX_DEPTH`] (see the fail-closed rationale on that
/// constant). Returns [`HarvestError::ShardUnavailable`] when a hop's live
/// shard cannot be reached from this node, or would deadlock a connection
/// already held.
pub async fn walk_retry_chain(
    conn: &mut AsyncPgConnection,
    pool: &ShardedDbPool,
    held_shard: ShardId,
    exec_id: ExecutionId,
) -> HarvestResult<Vec<(WorkflowExecution, ShardId)>> {
    // Tracks which connection is actually being read right now. It stays the
    // caller's own `conn` until a hop moves off `held_shard`, then switches
    // to this walk's own checked-out connection. Reusing `conn` for as long
    // as possible keeps the common, never-rebalanced case free of any extra
    // checkout.
    enum ActiveConn<'a> {
        Held(&'a mut AsyncPgConnection),
        Owned(Box<crate::replication::FencedConn>),
    }
    impl ActiveConn<'_> {
        fn as_mut(&mut self) -> &mut AsyncPgConnection {
            match self {
                Self::Held(conn) => conn,
                Self::Owned(conn) => conn,
            }
        }
    }

    let mut active = ActiveConn::Held(conn);
    let mut current_shard = held_shard;

    // Resolve the SEED's own residence before trusting its state, exactly
    // as every later hop already does below (issue #1596 follow-up
    // review, comment 4053840606). The addressed execution can itself
    // have been migrated, independent of any retry. Reading it on
    // `held_shard` alone would then see the origin-side `MIGRATED` seal.
    // `"MIGRATED" != "FAILED"` stops the walk immediately, before it ever
    // reaches the seed's own retry successor on its new shard.
    //
    // No [`crate::shard_rebalance::forwarding_hop_conflict`] check is
    // needed here, unlike every later hop. This is the walk's very first
    // read. `held_shard` is the only connection held so far. It is also
    // the reference point a move away from it is compared against, so
    // aliasing it is not possible yet.
    let seed_shard = crate::shard_rebalance::resolve_execution_shard_holding(
        active.as_mut(),
        pool,
        exec_id,
        held_shard,
    )
    .await?;
    if seed_shard != held_shard && !pool.same_physical_pool(seed_shard, held_shard) {
        active = ActiveConn::Owned(Box::new(
            crate::shard_rebalance::conn_for_shard(pool, seed_shard).await?,
        ));
        current_shard = seed_shard;
    }
    let mut chain = vec![(
        load_execution_row(active.as_mut(), exec_id).await?,
        current_shard,
    )];
    for _ in 0..RETRY_CHAIN_MAX_DEPTH {
        let (current_id, current_failed) = {
            #[expect(clippy::expect_used, reason = "the chain starts with one row")]
            let (current, _) = chain
                .last()
                .expect("the chain is seeded with the addressed row");
            (current.id, current.state == "FAILED")
        };
        if !current_failed {
            return Ok(chain);
        }
        // Exactly one successor can exist: `update_workflow_execution_failed`
        // filters `state = 'RUNNING'`, so only one transaction can seal a row
        // `FAILED`, and only that transaction inserts its successor. The
        // `ORDER BY` is defensive. It makes the walk total, and stable across
        // the two resolutions of a re-drive loop, even if that invariant were
        // ever broken. Without it the walk could pick arbitrarily and oscillate.
        let next: Option<Uuid> = harvest_workflow_executions::table
            .filter(harvest_workflow_executions::retry_of_exec_id.eq(Some(current_id)))
            .order((
                harvest_workflow_executions::started_at.asc(),
                harvest_workflow_executions::id.asc(),
            ))
            .select(harvest_workflow_executions::id)
            .first(active.as_mut())
            .await
            .optional()
            .map_err(database_error)?;
        let Some(next_id) = next else {
            return Ok(chain);
        };
        let next_id = ExecutionId::from_uuid(next_id);

        // Resolve where `next_id` actually lives before loading it, relative
        // to whichever connection this walk currently holds.
        let next_shard = crate::shard_rebalance::resolve_execution_shard_holding(
            active.as_mut(),
            pool,
            next_id,
            current_shard,
        )
        .await?;
        if next_shard != current_shard && !pool.same_physical_pool(next_shard, current_shard) {
            // The hop moved off the connection this walk is currently
            // reading. Refuse a checkout that would alias `held_shard` (the
            // caller's own connection, held for this entire call). Also
            // refuse one that aliases the walk's own previous hop, past the
            // very first one. Either would deadlock a pool-size-one shard
            // against a connection already checked out.
            let previous_hop = (current_shard != held_shard).then_some(current_shard);
            if let Some(err) = crate::shard_rebalance::forwarding_hop_conflict(
                pool,
                next_shard,
                previous_hop,
                held_shard,
                exec_id,
            ) {
                return Err(err);
            }
            active = ActiveConn::Owned(Box::new(
                crate::shard_rebalance::conn_for_shard(pool, next_shard).await?,
            ));
            current_shard = next_shard;
        }
        chain.push((
            load_execution_row(active.as_mut(), next_id).await?,
            current_shard,
        ));
    }
    // Unreachable for any real chain (see `RETRY_CHAIN_MAX_DEPTH`). Reaching it
    // means the chain is pathological: a cycle, or a `max_attempts` far above
    // the bound. FAIL CLOSED: the deepest row reached may itself be `FAILED`
    // with a live successor beyond the bound. Returning it would silently
    // route every signal / cancel / terminate / query / update / result to a
    // stale attempt. That is exactly the bug issue #843 exists to fix. An operator
    // seeing this error has a corrupted chain (or a `max_attempts` that needs
    // capping), not a bad request.
    tracing::error!(
        execution_id = %exec_id,
        max_depth = RETRY_CHAIN_MAX_DEPTH,
        "harvest: retry chain exceeded the maximum walk depth; refusing to route \
         to a possibly-stale attempt"
    );
    Err(HarvestError::RetryChainMaxDepthExceeded {
        exec_id,
        max_depth: RETRY_CHAIN_MAX_DEPTH,
    })
}

/// [`walk_retry_chain`], returning only the [`ExecutionId`]s, each paired
/// with the shard it was actually read from (issue #1596 follow-up review,
/// comment 4052389744).
///
/// Ordered `exec_id` first, live attempt last. A caller that must act on any
/// element other than the last needs each one's own shard. The management
/// API's search for which attempt carries a given update admission is one
/// example. No index is guaranteed to sit on `conn`'s own shard. Even index
/// 0 may have moved, if `exec_id` itself was migrated (issue #1596
/// follow-up review, comment 4053840606).
///
/// # Errors
///
/// See [`walk_retry_chain`].
pub async fn retry_chain_ids(
    conn: &mut AsyncPgConnection,
    pool: &ShardedDbPool,
    held_shard: ShardId,
    exec_id: ExecutionId,
) -> HarvestResult<Vec<(ExecutionId, ShardId)>> {
    Ok(walk_retry_chain(conn, pool, held_shard, exec_id)
        .await?
        .into_iter()
        .map(|(e, shard)| (ExecutionId::from_uuid(e.id), shard))
        .collect())
}

/// [`resolve_live_attempt`], returning only the resolved [`ExecutionId`] and
/// its shard.
///
/// # Errors
///
/// See [`resolve_live_attempt`].
pub async fn resolve_live_attempt_id(
    conn: &mut AsyncPgConnection,
    pool: &ShardedDbPool,
    held_shard: ShardId,
    exec_id: ExecutionId,
) -> HarvestResult<(ExecutionId, ShardId)> {
    resolve_live_attempt(conn, pool, held_shard, exec_id)
        .await
        .map(|(e, shard)| (ExecutionId::from_uuid(e.id), shard))
}

/// The pre-#1596 walk: every hop read on `conn` alone, with no residence
/// check. This is [`resolve_live_attempt_id_best_effort`]'s fallback when it
/// cannot recover a [`ShardedDbPool`] or a held shard for `exec_id`.
///
/// # Errors
///
/// See [`walk_retry_chain`].
async fn walk_retry_chain_on_conn_only(
    conn: &mut AsyncPgConnection,
    exec_id: ExecutionId,
) -> HarvestResult<Vec<WorkflowExecution>> {
    let mut chain = vec![load_execution_row(conn, exec_id).await?];
    for _ in 0..RETRY_CHAIN_MAX_DEPTH {
        let (current_id, current_failed) = {
            #[expect(clippy::expect_used, reason = "the chain starts with one row")]
            let current = chain
                .last()
                .expect("the chain is seeded with the addressed row");
            (current.id, current.state == "FAILED")
        };
        if !current_failed {
            return Ok(chain);
        }
        let next: Option<Uuid> = harvest_workflow_executions::table
            .filter(harvest_workflow_executions::retry_of_exec_id.eq(Some(current_id)))
            .order((
                harvest_workflow_executions::started_at.asc(),
                harvest_workflow_executions::id.asc(),
            ))
            .select(harvest_workflow_executions::id)
            .first(conn)
            .await
            .optional()
            .map_err(database_error)?;
        let Some(next_id) = next else {
            return Ok(chain);
        };
        chain.push(load_execution_row(conn, ExecutionId::from_uuid(next_id)).await?);
    }
    tracing::error!(
        execution_id = %exec_id,
        max_depth = RETRY_CHAIN_MAX_DEPTH,
        "harvest: retry chain exceeded the maximum walk depth; refusing to route \
         to a possibly-stale attempt"
    );
    Err(HarvestError::RetryChainMaxDepthExceeded {
        exec_id,
        max_depth: RETRY_CHAIN_MAX_DEPTH,
    })
}

/// A connection this call checked out itself, for a caller of
/// [`resolve_live_attempt_id_best_effort`] to use for every follow-up
/// operation against the resolved live attempt.
pub type BestEffortRebind = Box<crate::replication::FencedConn>;

/// [`resolve_live_attempt_id`], for a caller with no [`ShardedDbPool`] of its
/// own to pass in (issue #1596 review).
///
/// Signal delivery and in-process update admission are public entry points.
/// Their `conn` is supplied by application code generated at compile time by
/// `autumn-harvest-macros`. Their signature predates sharding, and cannot
/// grow a pool parameter without breaking every generated caller. This
/// recovers the pieces of context [`resolve_live_attempt_id`] needs from
/// [`crate::shard::GLOBAL_SHARDED_POOL`] and
/// [`crate::shard_rebalance::shard_of_held_row`] instead.
///
/// Also returns a connection for the caller to run every follow-up
/// operation against the resolved live attempt through (issue #1596
/// follow-up review, comment 4052389744). Resolving the id alone is not
/// enough. A hop the walk follows internally can land on a different shard
/// than `conn`. Reusing `conn` for the follow-up would then silently
/// operate on the wrong database. That is the same class of bug the
/// retry-chain walker itself was fixed for, one layer up.
///
/// The returned connection is `Some` fresh checkout exactly when the live
/// attempt's shard differs from `conn`'s own. It is `None` in every other
/// case, meaning `conn` itself is already correct. Three cases give `None`.
/// No sharded pool was ever installed: a single-shard embedder, or a test
/// harness wired with a bare connection. Or `exec_id`'s row is not on this
/// connection at all. Or the live attempt never left `conn`'s shard. The
/// first two fall back to walking on `conn` alone, exactly as this function
/// did before issue #1596. That is not a silent downgrade. With no pool to
/// move it to, a retry successor cannot have been rebalanced anywhere.
///
/// # Errors
///
/// See [`walk_retry_chain`].
pub async fn resolve_live_attempt_id_best_effort(
    conn: &mut AsyncPgConnection,
    exec_id: ExecutionId,
) -> HarvestResult<(ExecutionId, Option<BestEffortRebind>)> {
    let pool = crate::shard::GLOBAL_SHARDED_POOL
        .read()
        .ok()
        .and_then(|p| p.clone());
    let held_shard = match &pool {
        Some(_) => crate::shard_rebalance::shard_of_held_row(conn, exec_id).await,
        None => None,
    };
    let Some((pool, held_shard)) = pool.zip(held_shard) else {
        let chain = walk_retry_chain_on_conn_only(conn, exec_id).await?;
        let target = chain
            .last()
            .ok_or_else(|| HarvestError::NotFound(format!("workflow execution {exec_id}")))?
            .id;
        return Ok((ExecutionId::from_uuid(target), None));
    };
    let (target, target_shard) = resolve_live_attempt_id(conn, &pool, held_shard, exec_id).await?;
    if target_shard == held_shard || pool.same_physical_pool(target_shard, held_shard) {
        return Ok((target, None));
    }
    let fresh = crate::shard_rebalance::conn_for_shard(&pool, target_shard).await?;
    Ok((target, Some(Box::new(fresh))))
}

/// Bind to `exec_id`'s own shard for a caller with no [`ShardedDbPool`] of
/// its own (issue #1596 follow-up review, comment 4052389744).
///
/// This is the building block [`resolve_live_attempt_id_best_effort`] uses
/// for the id it resolves. It is exposed here for a caller that already has
/// an `ExecutionId` in hand. That caller only needs to make sure `conn` is
/// actually positioned on it.
///
/// `send_signal_from_resolved` is the motivating case. It can be called
/// with a `resolved` id a caller obtained independently: the management
/// API's own pool-aware resolve. So `conn` is not guaranteed to be bound to
/// it the way a fresh [`resolve_live_attempt_id_best_effort`] call would
/// guarantee for ITS OWN result.
///
/// Returns `None` when `conn` is already correct. That covers two cases:
/// no sharded pool was ever installed, or `exec_id`'s row is visible on
/// `conn` and is not itself a forwarding seal. Returns `Some` freshly
/// checked-out connection, resolved through `exec_id`'s own forwarding
/// chain, otherwise.
///
/// A row's mere presence on `conn` does not prove `conn` is correct (issue
/// #1596 follow-up review, comment 4053705972). A retry successor migrated
/// off `conn`'s shard still leaves its `MIGRATED` seal visible there. The
/// row exists, but it is not the live copy. Trusting presence alone sent
/// every follow-up query to that stale seal instead of the shard the
/// successor actually runs on now. This checks the row's forwarding
/// pointer first, and only trusts `conn` when the row is present and NOT
/// forwarding.
///
/// # Errors
///
/// [`HarvestError::ShardUnavailable`] when `exec_id`'s live shard cannot be
/// reached from this node.
pub async fn bind_to_shard_best_effort(
    conn: &mut AsyncPgConnection,
    exec_id: ExecutionId,
) -> HarvestResult<Option<BestEffortRebind>> {
    let Some(pool) = crate::shard::GLOBAL_SHARDED_POOL
        .read()
        .ok()
        .and_then(|p| p.clone())
    else {
        return Ok(None);
    };
    let held = crate::shard_rebalance::shard_of_held_row(conn, exec_id).await;
    if held.is_some()
        && crate::shard_rebalance::forward_of_held_row(conn, exec_id)
            .await
            .is_none()
    {
        return Ok(None);
    }
    let fresh = crate::shard_rebalance::conn_for_execution_forwarded(&pool, exec_id).await?;
    Ok(Some(Box::new(fresh)))
}

/// Load one execution row by id.
async fn load_execution_row(
    conn: &mut AsyncPgConnection,
    exec_id: ExecutionId,
) -> HarvestResult<WorkflowExecution> {
    harvest_workflow_executions::table
        .find(exec_id.as_uuid())
        .select(WorkflowExecution::as_select())
        // A load by primary key has one plan. `first` adds this limit.
        .limit(1)
        .cache_prepared()
        .get_result(conn)
        .await
        .optional()
        .map_err(database_error)?
        .ok_or_else(|| HarvestError::NotFound(format!("workflow execution {exec_id}")))
}

/// Pure decision helper for the mutating-operation re-drive loop (issue #843).
///
/// A mutating operation resolves the live attempt and acts on it. Only when the
/// act provably did **not** take effect does it ask whether to try again against
/// a freshly resolved target. Re-driving is correct exactly when the chain
/// advanced underneath the operation. The attempt acted on sealed `FAILED` and
/// spawned its successor between the resolution and the act.
///
/// Returning `false` when the target is unchanged makes the loop terminate. It
/// also stops a genuine error from being retried forever: an unknown id, or an
/// exhausted chain whose final outcome really is `FAILED`.
///
/// This is deliberately **never** consulted after an operation that DID take
/// effect: re-driving a delivered signal would double-deliver it.
///
/// Every redrive site below drops its current `rebind` before calling
/// [`resolve_live_attempt_id_best_effort`] again. The attempt just acted on can
/// have moved shards, so `rebind` still holds that shard's connection open. A
/// migrated attempt's retry successor is usually inserted on that SAME shard.
/// Re-resolving while the old connection is still held would then need a
/// second connection to that same pool. The documented single-connection
/// configuration cannot supply one, so the resolve blocks until checkout
/// times out instead of redriving.
#[must_use]
pub const fn redrive_target(acted_on: ExecutionId, freshly_resolved: ExecutionId) -> bool {
    acted_on.as_uuid().as_u128() != freshly_resolved.as_uuid().as_u128()
}

/// Cancel the **live attempt** of the logical run named by `exec_id` (#843).
///
/// Resolves the workflow-level retry chain (#523) and cancels the deepest
/// attempt. So a caller still holding the id returned by `start` stops the run
/// that is actually executing. It does not no-op against a sealed `FAILED`
/// predecessor. For a workflow with no retry policy this is exactly
/// [`cancel_workflow_execution`].
///
/// The same routing covers the queued-retry case. A retry whose start delay has
/// not elapsed has its delayed task row deleted by the cancel. A retry whose
/// task is already claimable is sealed `CANCELLED` before it can commit any
/// non-cancelled terminal. Both the completion and failure writers filter on
/// `state = 'RUNNING'`. So the chain cannot escape the cancel.
///
/// Race handling: the resolved attempt can seal `FAILED` between the resolution
/// and the cancel. Then the cancel fails and the chain has advanced, so the
/// operation is re-driven against the new live attempt.
///
/// # Errors
///
/// Returns [`HarvestError::NotFound`] when the execution does not exist,
/// [`HarvestError::Config`] when the resolved live attempt is already terminal
/// (an exhausted chain), and [`HarvestError::Database`] for persistence
/// failures.
///
/// `conn` is supplied by the caller. This function's signature predates
/// sharding. It is a public part of the crate's API surface. A direct
/// embedder can call it with a bare connection, so its shard is not known
/// here. [`resolve_live_attempt_id_best_effort`] (issue #1596 review;
/// follow-up review, comment 4052389744) recovers it from the row itself.
/// It binds every hop it resolves to that hop's own real shard before the
/// cancel runs against it. Resolving the id alone is not enough when the
/// live attempt has moved, because `conn` itself does not move with it.
pub async fn cancel_live_attempt(
    conn: &mut AsyncPgConnection,
    exec_id: ExecutionId,
    reason: &str,
    metrics: &(dyn crate::telemetry::MetricsRecorder + Send + Sync),
) -> HarvestResult<CancelledWorkflowExecution> {
    let (mut target, mut rebind) = resolve_live_attempt_id_best_effort(conn, exec_id).await?;
    for _ in 0..RETRY_CHAIN_MAX_REDRIVES {
        let active: &mut AsyncPgConnection = match &mut rebind {
            Some(fresh) => fresh,
            None => conn,
        };
        let result = cancel_workflow_execution(active, target, reason, metrics).await;
        match result {
            Ok(result) => return Ok(result),
            Err(error) => {
                drop(rebind.take());
                let (fresh, fresh_rebind) = resolve_live_attempt_id_best_effort(conn, exec_id)
                    .await
                    .unwrap_or((target, None));
                if !redrive_target(target, fresh) {
                    return Err(error);
                }
                target = fresh;
                rebind = fresh_rebind;
            }
        }
    }
    let active: &mut AsyncPgConnection = match &mut rebind {
        Some(fresh) => fresh,
        None => conn,
    };
    cancel_workflow_execution(active, target, reason, metrics).await
}

/// Terminate the **live attempt** of the logical run named by `exec_id` (#843).
///
/// The routed sibling of [`terminate_workflow_execution`]. Terminate is an
/// idempotent no-op against any already-terminal state. So without routing, a
/// terminate against a sealed `FAILED` predecessor would silently succeed while
/// the retry kept running. That is the sharpest failure mode this routing closes.
///
/// Terminate fails every open (`PENDING`/`RUNNING`) task row of the attempt it
/// seals, so a queued retry cannot subsequently be claimed.
///
/// Race handling: an idempotent no-op that landed on a row which has since
/// sealed `FAILED` is re-driven against the freshly resolved live attempt.
///
/// # Errors
///
/// Returns [`HarvestError::NotFound`] when the execution does not exist and
/// [`HarvestError::Database`] for persistence failures.
///
/// `conn` is supplied by the caller. This function's signature predates
/// sharding, so its shard is not known here.
/// [`resolve_live_attempt_id_best_effort`] (issue #1596 review; follow-up
/// review, comment 4052389744) recovers it from the row itself. It binds
/// every hop it resolves to that hop's own real shard before the terminate
/// runs against it.
pub async fn terminate_live_attempt(
    conn: &mut AsyncPgConnection,
    exec_id: ExecutionId,
    reason: &str,
    metrics: &(dyn crate::telemetry::MetricsRecorder + Send + Sync),
) -> HarvestResult<CancelledWorkflowExecution> {
    let (mut target, mut rebind) = resolve_live_attempt_id_best_effort(conn, exec_id).await?;
    for _ in 0..RETRY_CHAIN_MAX_REDRIVES {
        let active: &mut AsyncPgConnection = match &mut rebind {
            Some(fresh) => fresh,
            None => conn,
        };
        let result = terminate_workflow_execution(active, target, reason, metrics).await;
        match result {
            // A genuine seal, or an idempotent no-op against a row that is
            // terminal for a reason OTHER than a retryable failure, is the
            // final answer. Only a no-op against a `FAILED` row can mean the
            // chain advanced underneath us.
            Ok(result) if result.newly_cancelled || result.state != "FAILED" => {
                return Ok(result);
            }
            Ok(result) => {
                drop(rebind.take());
                let (fresh, fresh_rebind) = resolve_live_attempt_id_best_effort(conn, exec_id)
                    .await
                    .unwrap_or((target, None));
                if !redrive_target(target, fresh) {
                    return Ok(result);
                }
                target = fresh;
                rebind = fresh_rebind;
            }
            Err(error) => {
                drop(rebind.take());
                let (fresh, fresh_rebind) = resolve_live_attempt_id_best_effort(conn, exec_id)
                    .await
                    .unwrap_or((target, None));
                if !redrive_target(target, fresh) {
                    return Err(error);
                }
                target = fresh;
                rebind = fresh_rebind;
            }
        }
    }
    let active: &mut AsyncPgConnection = match &mut rebind {
        Some(fresh) => fresh,
        None => conn,
    };
    terminate_workflow_execution(active, target, reason, metrics).await
}

/// Pause the **live attempt** of the logical run named by `exec_id` (#843).
///
/// The routed sibling of [`pause_workflow_execution`]. Pause only accepts a
/// `RUNNING`/`PAUSED` execution. So without routing, an operator holding the id
/// returned by `start` would be told a retried run "is already terminal
/// (FAILED)". The operator could not reach for the reversible containment
/// lever at all, and only the destructive cancel/terminate escalation would
/// remain.
///
/// Race handling: pause errors against a terminal row, so an `Err` that
/// coincides with a chain advance is re-driven against the new live attempt.
///
/// # Errors
///
/// Returns [`HarvestError::NotFound`] when the execution does not exist,
/// [`HarvestError::Config`] when the resolved live attempt is terminal (an
/// exhausted chain), and [`HarvestError::Database`] for persistence failures.
///
/// `conn` is supplied by the caller. This function's signature predates
/// sharding, so its shard is not known here.
/// [`resolve_live_attempt_id_best_effort`] (issue #1596 review; follow-up
/// review, comment 4052389744) recovers it from the row itself. It binds
/// every hop it resolves to that hop's own real shard before the pause
/// runs against it.
pub async fn pause_live_attempt(
    conn: &mut AsyncPgConnection,
    exec_id: ExecutionId,
    reason: Option<&str>,
    actor: &str,
    metrics: &(dyn crate::telemetry::MetricsRecorder + Send + Sync),
) -> HarvestResult<PausedWorkflowExecution> {
    let (mut target, mut rebind) = resolve_live_attempt_id_best_effort(conn, exec_id).await?;
    for _ in 0..RETRY_CHAIN_MAX_REDRIVES {
        let active: &mut AsyncPgConnection = match &mut rebind {
            Some(fresh) => fresh,
            None => conn,
        };
        let result = pause_workflow_execution(active, target, reason, actor, metrics).await;
        match result {
            Ok(result) => return Ok(result),
            Err(error) => {
                drop(rebind.take());
                let (fresh, fresh_rebind) = resolve_live_attempt_id_best_effort(conn, exec_id)
                    .await
                    .unwrap_or((target, None));
                if !redrive_target(target, fresh) {
                    return Err(error);
                }
                target = fresh;
                rebind = fresh_rebind;
            }
        }
    }
    let active: &mut AsyncPgConnection = match &mut rebind {
        Some(fresh) => fresh,
        None => conn,
    };
    pause_workflow_execution(active, target, reason, actor, metrics).await
}

/// Resume the **live attempt** of the logical run named by `exec_id` (#843).
///
/// The routed sibling of [`resume_workflow_execution`]. Resume is an idempotent
/// success no-op against any non-paused execution (issue #609 AC7). So without
/// routing, a resume against a sealed `FAILED` predecessor would report success
/// while the paused retry stayed parked. That is the same silent-no-op failure
/// mode that routing closes for terminate.
///
/// Race handling: a no-op against a row that is `FAILED` is re-driven against
/// the freshly resolved live attempt. `FAILED` is the only terminal state a
/// chain advance can produce. Every other outcome is final.
///
/// # Errors
///
/// Returns [`HarvestError::NotFound`] when the execution does not exist and
/// [`HarvestError::Database`] for persistence failures.
///
/// `conn` is supplied by the caller. This function's signature predates
/// sharding, so its shard is not known here.
/// [`resolve_live_attempt_id_best_effort`] (issue #1596 review; follow-up
/// review, comment 4052389744) recovers it from the row itself. It binds
/// every hop it resolves to that hop's own real shard before the resume
/// runs against it.
pub async fn resume_live_attempt(
    conn: &mut AsyncPgConnection,
    exec_id: ExecutionId,
    actor: &str,
    metrics: &(dyn crate::telemetry::MetricsRecorder + Send + Sync),
) -> HarvestResult<ResumedWorkflowExecution> {
    let (mut target, mut rebind) = resolve_live_attempt_id_best_effort(conn, exec_id).await?;
    for _ in 0..RETRY_CHAIN_MAX_REDRIVES {
        let active: &mut AsyncPgConnection = match &mut rebind {
            Some(fresh) => fresh,
            None => conn,
        };
        let result = resume_workflow_execution(active, target, actor, metrics).await;
        match result {
            Ok(result) if result.newly_resumed || result.state != "FAILED" => {
                return Ok(result);
            }
            Ok(result) => {
                drop(rebind.take());
                let (fresh, fresh_rebind) = resolve_live_attempt_id_best_effort(conn, exec_id)
                    .await
                    .unwrap_or((target, None));
                if !redrive_target(target, fresh) {
                    return Ok(result);
                }
                target = fresh;
                rebind = fresh_rebind;
            }
            Err(error) => {
                drop(rebind.take());
                let (fresh, fresh_rebind) = resolve_live_attempt_id_best_effort(conn, exec_id)
                    .await
                    .unwrap_or((target, None));
                if !redrive_target(target, fresh) {
                    return Err(error);
                }
                target = fresh;
                rebind = fresh_rebind;
            }
        }
    }
    let active: &mut AsyncPgConnection = match &mut rebind {
        Some(fresh) => fresh,
        None => conn,
    };
    resume_workflow_execution(active, target, actor, metrics).await
}

#[cfg(test)]
mod retry_chain_routing_tests {
    use super::{RETRY_CHAIN_MAX_DEPTH, RETRY_CHAIN_MAX_REDRIVES, redrive_target};
    use crate::types::ExecutionId;

    /// Issue #843: the pure re-drive decision. A `false` for an unchanged
    /// target ends the loop of every routed operation. It also stops the
    /// endless retry of a genuine error: an unknown id, or an exhausted chain
    /// whose final outcome really is `FAILED`.
    #[test]
    fn redrive_only_when_the_target_actually_changed() {
        let a = ExecutionId::new();
        let b = ExecutionId::new();
        assert_ne!(a, b, "two fresh ids must differ");

        assert!(
            !redrive_target(a, a),
            "an unchanged target must NOT re-drive — this is the loop's termination condition"
        );
        assert!(
            redrive_target(a, b),
            "a target that advanced down the chain must re-drive"
        );
        // Direction-independent: the helper answers "did it change?", not
        // "did it advance?" — the walk itself guarantees the descent.
        assert!(redrive_target(b, a));
    }

    /// The re-drive bound must be at least the walk bound. A re-drive fires at
    /// most once per chain advance. So a lower cap would give up on a chain
    /// that the resolver still walks.
    #[test]
    fn redrive_bound_is_not_below_the_walk_bound() {
        const {
            assert!(RETRY_CHAIN_MAX_REDRIVES >= RETRY_CHAIN_MAX_DEPTH);
        }
        const {
            assert!(
                RETRY_CHAIN_MAX_DEPTH >= 64,
                "the bound must sit far above any realistic max_attempts"
            );
        }
    }
}
