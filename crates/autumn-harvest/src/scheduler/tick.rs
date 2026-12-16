//! The scheduler tick: the per-shard pass that registers and fires schedules.

use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;

use diesel_async::AsyncPgConnection;

use crate::error::{HarvestError, HarvestResult};
use crate::policy::WorkflowSchedule;
use crate::shard::{ShardRouter, ShardedDbPool};
use crate::types::{ExecutionId, ShardId};
use crate::worker::{DbPool, HandlerRegistry};

use super::buffered_drain::drain_buffered_schedule_runs;
use super::fire::tick_workflow_schedules;
use super::registration::ShardFiringDecision;
use super::registration::register_schedules_for_shard;
use super::registration::register_workflow_schedules_fenced;
use super::registration_backoff::ScheduleRegistrationBackoff;
use super::routing::peer_owned_dags;
use super::routing::pool_peers;
use super::runtime::DagCatalog;
use super::runtime::SchedulerMonitor;
#[cfg(not(feature = "unified-dag-execution"))]
use super::runtime::reject_classic_dags_without_unified_execution;

/// Run one scheduler tick: dispatch due workflow-schedule runs.
///
/// The `_dags` parameter is retained for API compatibility.
/// `unified-dag-execution` is the default, so all DAGs are registered as
/// workflow schedules and `_dags` is always an empty catalog.
///
/// # Errors
///
/// Returns [`HarvestError`] if Postgres cannot be reached.
pub async fn tick_once(
    pool: DbPool,
    registry: Arc<HandlerRegistry>,
    dags: Arc<DagCatalog>,
    workflow_schedules: Arc<Vec<WorkflowSchedule>>,
    monitor: SchedulerMonitor,
) -> HarvestResult<()> {
    tick_once_sharded(
        ShardedDbPool::single(pool),
        ShardRouter::single(),
        registry,
        dags,
        workflow_schedules,
        monitor,
    )
    .await
}

/// Run one scheduler tick across every configured shard.
///
/// Classic DAG schedules are registered only on their owning DAG shard.
/// Unified DAG workflow schedules follow the same DAG shard so automatic runs
/// remain visible to the DAG APIs and carry an encoded shard id.
///
/// # Errors
///
/// Returns [`HarvestError`] if a shard connection cannot be acquired, or if
/// firing a due schedule fails.
///
/// **A per-schedule registration failure is NOT returned** (changed in #1157).
/// One unconvergeable schedule used to abort the whole pass with `?`. That
/// hid every other schedule's registration and re-issued the identical
/// failing write every tick. Such a failure is now logged at `WARN` naming the
/// schedule and backed off per-schedule. The tick still reports `Ok`. Drive
/// alerting off those logs rather than off this return value.
pub async fn tick_once_sharded(
    pool: ShardedDbPool,
    router: ShardRouter,
    registry: Arc<HandlerRegistry>,
    dags: Arc<DagCatalog>,
    workflow_schedules: Arc<Vec<WorkflowSchedule>>,
    monitor: SchedulerMonitor,
) -> HarvestResult<()> {
    // A fresh backoff registry: one-shot callers get the pre-#1157 "always
    // attempt" behaviour. The long-running loop passes its own instance so the
    // per-schedule penalty spans ticks.
    tick_once_sharded_with_backoff(
        pool,
        router,
        registry,
        dags,
        workflow_schedules,
        monitor,
        &ScheduleRegistrationBackoff::new(),
    )
    .await
}

/// The fence a scheduler shard pass holds (issue #1823).
#[cfg(feature = "db")]
type PassFence = Vec<crate::replication::FencePassGuard>;
#[cfg(not(feature = "db"))]
type PassFence = ();

/// Run one shard pass under its fence barrier (issue #1823), or `None` when
/// the barrier is lost first. The pass then stops before its next write.
/// The guard already logged the lost session. The pool discards a
/// connection that the pass left in a transaction, so the server rolls the
/// transaction back.
#[cfg(feature = "db")]
async fn under_pass_fence<T>(
    fence: &PassFence,
    pass: impl std::future::Future<Output = T>,
) -> Option<T> {
    crate::replication::run_fenced_pass(fence, pass).await.ok()
}
#[cfg(not(feature = "db"))]
async fn under_pass_fence<T>(
    _fence: &PassFence,
    pass: impl std::future::Future<Output = T>,
) -> Option<T> {
    Some(pass.await)
}

/// The fence key of one scheduler shard pass (issue #1823). A single pool
/// names its shard through the default pin.
pub(super) const fn scheduler_fence_key(shard: ShardId, single_pool: bool) -> ShardId {
    if single_pool {
        ShardId::UNENCODED
    } else {
        shard
    }
}

/// Open the fence for one scheduler shard pass, or `None` to skip the shard
/// (issue #1823).
///
/// A single pool names its shard through the default pin. A held shard may
/// be an unpromoted standby, so it is skipped. A fenced shard belongs to
/// another region, so it is skipped and logged. Otherwise the returned
/// guard holds a commit-order barrier until the pass ends: a bump cannot
/// commit while the pass writes. See [`crate::replication::FencePassGuard`].
async fn scheduler_fence(pool: &DbPool, shard: ShardId, single_pool: bool) -> Option<PassFence> {
    let fence_key = scheduler_fence_key(shard, single_pool);
    if crate::replication::shard_writes_held(Some(fence_key)) {
        return None;
    }
    #[cfg(feature = "db")]
    {
        // The firing pass is not filtered by shard, so the pass guards every
        // pinned shard colocated on this database too.
        match crate::replication::begin_fenced_group(pool, fence_key).await {
            Ok(guards) => Some(guards),
            Err(error) => {
                tracing::error!(
                    shard_id = shard.as_i32(),
                    error = %error,
                    "scheduler skips a fenced shard; restart this process against the region \
                     that holds authority"
                );
                None
            }
        }
    }
    #[cfg(not(feature = "db"))]
    {
        let _ = pool;
        Some(())
    }
}

/// [`tick_once_sharded`], with a caller-owned per-schedule registration backoff
/// (issue #1157, defect 2).
///
/// Not part of the stable public API — exposed only so the long-running loop
/// and a cross-crate test can carry a registry across ticks. Use
/// [`tick_once_sharded`].
///
/// # Errors
///
/// Same contract as [`tick_once_sharded`]: a shard connection or a due-schedule
/// fire can fail; a per-schedule *registration* failure is logged and backed
/// off, not returned.
#[doc(hidden)]
pub async fn tick_once_sharded_with_backoff(
    pool: ShardedDbPool,
    router: ShardRouter,
    registry: Arc<HandlerRegistry>,
    dags: Arc<DagCatalog>,
    workflow_schedules: Arc<Vec<WorkflowSchedule>>,
    monitor: SchedulerMonitor,
    backoff: &ScheduleRegistrationBackoff,
) -> HarvestResult<()> {
    #[cfg(not(feature = "unified-dag-execution"))]
    reject_classic_dags_without_unified_execution(dags.as_ref())?;

    let total = dags.len() + workflow_schedules.len();
    monitor.mark_tick(total);

    let metrics = Arc::clone(&registry.telemetry().metrics);

    // issue #377: load active gates ONCE from the central gate store (default
    // pool) before iterating shards. `harvest_admission_gates` is a
    // single-shard table stored on the default shard; reading it through a
    // per-shard connection would find an empty table on every shard 1+.
    // Fail-closed on error: skip the entire tick so gates are never bypassed
    // by a DB hiccup.
    #[cfg(feature = "db")]
    let active_gates: Vec<crate::admission_gate::AdmissionGate> = {
        match pool.pool_for_execution(ExecutionId::new()).get().await {
            Ok(mut gate_conn) => {
                // Issue #2387: run-default overrides live on the same shard.
                // A failed refresh keeps the last snapshot, so it does not skip the tick.
                if let Err(e) = registry
                    .run_defaults()
                    .refresh_if_stale(&mut gate_conn)
                    .await
                {
                    tracing::warn!(
                        error = %e,
                        "harvest: could not refresh run-default overrides; \
                         keeping the last snapshot"
                    );
                }
                match crate::admission_gate::db::load_active_gates(&mut gate_conn).await {
                    Ok(gates) => gates,
                    Err(e) => {
                        tracing::warn!(
                            error = %e,
                            "harvest: could not load admission gates; \
                             skipping scheduler tick (fail-closed)"
                        );
                        return Ok(());
                    }
                }
            }
            Err(e) => {
                tracing::warn!(
                    error = %e,
                    "harvest: could not acquire gate-store connection; \
                     skipping scheduler tick (fail-closed)"
                );
                return Ok(());
            }
        }
    };
    // When the `db` feature is absent the gate table does not exist; use an
    // empty slice so the downstream functions compile without gates.
    #[cfg(not(feature = "db"))]
    let active_gates: Vec<crate::admission_gate::AdmissionGate> = Vec::new();

    let single_pool = pool.len() == 1;
    for (shard, shard_pool) in pool.iter_shards() {
        // Issue #1823: a held shard is skipped before it takes a connection.
        // It can be an unreachable standby, so a checkout could wait on it.
        if crate::replication::shard_writes_held(Some(scheduler_fence_key(shard, single_pool))) {
            continue;
        }
        let mut conn = crate::replication::fenced_checkout(shard_pool)
            .await
            .map_err(|error| HarvestError::Database(error.to_string()))?;
        // Held until this shard's pass ends. See `scheduler_fence`. It opens
        // only after the checkout, so pool pressure cannot block a bump.
        let Some(fence) = scheduler_fence(shard_pool, shard, single_pool).await else {
            continue;
        };
        let peers = pool_peers(&pool, shard);

        // The whole pass runs under the barrier. A lost barrier stops it.
        let pass = async {
            // Issue #1823: the connection predates the pass, so it joins it.
            // A lost guard then ends its backend.
            #[cfg(feature = "db")]
            let _member = crate::replication::join_fenced_pass(shard_pool, &mut conn).await;
            let pass = register_shard_pass(
                &mut conn,
                shard,
                &peers,
                dags.as_ref(),
                workflow_schedules.as_ref(),
                &router,
                backoff,
                registry.as_ref(),
            )
            .await?;
            if let Some(dags) = pass.dags {
                fire_shard_schedules(
                    &mut conn,
                    shard,
                    dags.as_ref(),
                    &pass.peer_dags,
                    registry.as_ref(),
                    &metrics,
                    &active_gates,
                )
                .await;
            }
            Ok::<Vec<String>, HarvestError>(pass.misplaced)
        };
        // Boxed: the pass is large, and inline it would bloat this future.
        let misplaced = match under_pass_fence(&fence, Box::pin(pass)).await {
            Some(result) => result?,
            None => Vec::new(),
        };
        // The move checks out a connection to another shard, then fences
        // both shards itself. The barrier drops first. So a wait on that pool
        // cannot hold off a bump, and the move never opens a guard while it
        // holds one.
        #[cfg(feature = "db")]
        drop(fence);
        if !single_pool {
            let source = (shard, shard_pool);
            carry_misplaced_overrides(&mut conn, source, &misplaced, &pool, &router).await;
        }
    }

    Ok(())
}

/// The result of [`register_shard_pass`].
struct ShardPass<'a> {
    /// The effective DAG catalog for the firing pass. `None` when the shard
    /// must not fire this tick.
    dags: Option<std::borrow::Cow<'a, DagCatalog>>,
    /// The DAG overrides that this shard holds for another shard (issue #2389).
    misplaced: Vec<String>,
    /// The DAGs that a pool peer fires (issue #2405).
    peer_dags: BTreeSet<String>,
}

impl ShardPass<'_> {
    const fn skipped() -> Self {
        Self {
            dags: None,
            misplaced: Vec::new(),
            peer_dags: BTreeSet::new(),
        }
    }
}

/// Move each DAG override that this shard holds for another shard to its new
/// owner (issue #2389). A floor of such a DAG moves too, also with no row
/// (issue #2602).
///
/// A routing change moves a DAG's schedule row to a new shard. Its override
/// must move too, or the new owner reconciles the row to the code value. The
/// move runs after this shard's pass, so an owner later in shard order
/// applies the override in the same tick. An owner earlier in shard order
/// applies it on the next tick.
///
/// `source` is this shard and its pool, and `conn` is a connection of that
/// pool. The DAGs move in one group per owner. Each group runs under the DR
/// fence of both shards. See [`carry_to_owner`]. A group whose pass stops
/// ends the backend of `conn`, so the remaining groups wait for the next
/// tick. A lock wait that times out stops its group too.
///
/// A failure is logged, and the next tick retries the move. Two shards of one
/// pool share one table, so nothing moves between them.
async fn carry_misplaced_overrides(
    conn: &mut AsyncPgConnection,
    source: (ShardId, &DbPool),
    misplaced: &[String],
    pool: &ShardedDbPool,
    router: &ShardRouter,
) {
    let (shard, _) = source;
    // Issue #2602: a floor moves to the owner too, also with no row.
    let mut names: BTreeSet<String> = misplaced.iter().cloned().collect();
    match crate::schedule_override::dag_floor_names(conn).await {
        Ok(floors) => names.extend(
            floors
                .into_iter()
                .filter(|dag_name| router.pick_for_dag(dag_name) != shard),
        ),
        Err(error) => tracing::warn!(
            error = %error,
            shard_id = shard.as_i32(),
            "harvest: could not read the override floors; the next tick retries"
        ),
    }
    let mut by_owner: BTreeMap<ShardId, Vec<&str>> = BTreeMap::new();
    for dag_name in &names {
        by_owner
            .entry(router.pick_for_dag(dag_name))
            .or_default()
            .push(dag_name);
    }
    for (owner, dag_names) in by_owner {
        if pool.same_physical_pool(shard, owner)
            || crate::replication::shard_writes_held(Some(owner))
        {
            continue;
        }
        let Some(owner_pool) = pool.exact_pool_for(owner) else {
            continue;
        };
        if !carry_to_owner(conn, source, (owner, owner_pool), &dag_names).await {
            break;
        }
    }
}

/// Move the overrides of `dag_names` from `source` to `owner`, under the DR
/// fence of both shards.
///
/// Both connections come first: `conn` is already held, and the function
/// then checks out the owner connection. Then one operation opens the guards of
/// both shards. So a wait on a pool never holds off a bump. A fenced or held
/// shard skips the group, and the next tick tries again.
///
/// Both connections join the pass. A lost guard then ends their backends, so
/// a statement in flight cannot commit after a bump. Each carry transaction
/// also asserts the fence of its own shard.
///
/// Returns `false` when the pass stopped. `conn` then has no live backend,
/// so the caller must not use it again.
async fn carry_to_owner(
    conn: &mut AsyncPgConnection,
    source: (ShardId, &DbPool),
    owner: (ShardId, &DbPool),
    dag_names: &[&str],
) -> bool {
    let ((from_shard, from_pool), (to_shard, to_pool)) = (source, owner);
    let mut to = match crate::replication::fenced_checkout(to_pool).await {
        Ok(to) => to,
        Err(error) => {
            warn_carry_skipped(from_shard, to_shard, &error);
            return true;
        }
    };
    let fence = match crate::replication::begin_fenced_groups(&[
        (from_pool, from_shard),
        (to_pool, to_shard),
    ])
    .await
    {
        Ok(guards) => guards,
        Err(error) => {
            warn_carry_skipped(from_shard, to_shard, &error);
            return true;
        }
    };
    let pass = async {
        let _from = crate::replication::join_fenced_pass(from_pool, conn).await;
        let _to = crate::replication::join_fenced_pass(to_pool, &mut to).await;
        for dag_name in dag_names {
            let moved = crate::schedule_override::carry_dag_override(
                conn, &mut to, from_shard, to_shard, dag_name,
            )
            .await;
            // A lock wait that timed out stops the group. So the guards hold
            // off a bump for one carry at most.
            let timed_out = matches!(
                &moved,
                Err(error) if crate::partition::is_lock_timeout(&error.to_string())
            );
            log_carry(dag_name, from_shard, to_shard, moved);
            if timed_out {
                break;
            }
        }
    };
    match crate::replication::run_fenced_pass(&fence, Box::pin(pass)).await {
        Ok(()) => true,
        Err(error) => {
            warn_carry_skipped(from_shard, to_shard, &error);
            false
        }
    }
}

/// Log the result of the move of one DAG override.
fn log_carry(dag_name: &str, from_shard: ShardId, to_shard: ShardId, moved: HarvestResult<bool>) {
    match moved {
        Ok(true) => tracing::info!(
            dag_name,
            from_shard = from_shard.as_i32(),
            to_shard = to_shard.as_i32(),
            "harvest: moved a DAG schedule override to the shard that now owns the DAG"
        ),
        Ok(false) => {}
        Err(error) => tracing::warn!(
            error = %error,
            dag_name,
            from_shard = from_shard.as_i32(),
            to_shard = to_shard.as_i32(),
            "harvest: could not move a DAG schedule override to its new shard; \
             the next tick retries"
        ),
    }
}

/// Log a group of override moves that did not run or did not finish.
fn warn_carry_skipped(from_shard: ShardId, to_shard: ShardId, error: &HarvestError) {
    tracing::warn!(
        error = %error,
        from_shard = from_shard.as_i32(),
        to_shard = to_shard.as_i32(),
        "harvest: DAG schedule overrides did not move to their new shard; \
         the next tick retries"
    );
}

/// Register the schedules of one shard for one pass.
///
/// `pool_peers` are the other shards on the pool of `shard` (issue #2405).
#[expect(
    clippy::too_many_arguments,
    reason = "each argument is one input of the pass"
)]
async fn register_shard_pass<'a>(
    conn: &mut AsyncPgConnection,
    shard: ShardId,
    pool_peers: &[ShardId],
    dags: &'a DagCatalog,
    workflow_schedules: &[WorkflowSchedule],
    router: &ShardRouter,
    backoff: &ScheduleRegistrationBackoff,
    registry: &HandlerRegistry,
) -> HarvestResult<ShardPass<'a>> {
    // Issue #1157: on a converged shard this pass is read-only. It takes no
    // transaction, no advisory lock and no UPDATE. Only a schedule that needs
    // a write opens a transaction and contends for the registration lock.
    // A per-schedule failure is collected and backed off. It does not abort
    // the rest of the pass.
    // Issue #2385: operator overrides win over code. Both registration
    // passes and the firing pass read the same effective values, or the
    // two registration passes would rewrite the same DAG row each tick.
    let Some((overrides, override_fence)) =
        load_shard_overrides(conn, shard, registry.payload_codecs()).await
    else {
        return Ok(ShardPass::skipped());
    };
    let misplaced = overrides
        .dag_names()
        .filter(|dag_name| router.pick_for_dag(dag_name) != shard)
        .map(str::to_owned)
        .collect();
    // `apply_to_workflow_schedules` reads the code catalog, so it runs
    // before the catalog is shadowed.
    let workflow_schedules = overrides.apply_to_workflow_schedules(workflow_schedules, dags);
    let dags = overrides.apply_to_catalog(dags);
    let fence = Some(override_fence.as_str());
    register_schedules_for_shard(conn, dags.as_ref(), router, shard, backoff, fence).await?;
    let firing = register_workflow_schedules_fenced(
        conn,
        workflow_schedules.as_ref(),
        router,
        shard,
        pool_peers,
        backoff,
        registry.payload_codecs(),
        fence,
    )
    .await?;

    // Issue #1157: neither firing pass below filters by target shard. A stale
    // row this pass could not collect fires here *and* on its new owner.
    // Stand this shard down for the tick rather than duplicate the run. The
    // owning shard still fires it exactly once. The next tick re-attempts the
    // collection.
    if firing == ShardFiringDecision::SuppressedUncollectedStaleRows {
        tracing::warn!(
            shard_id = shard.as_i32(),
            "harvest: suppressing schedule firing on this shard for this tick; \
             stale schedule rows left behind by a routing change could not be \
             collected, and firing them here would duplicate the owning shard's run"
        );
        return Ok(ShardPass {
            dags: None,
            misplaced,
            peer_dags: BTreeSet::new(),
        });
    }
    let peer_dags = peer_owned_dags(
        workflow_schedules.as_ref(),
        dags.as_ref(),
        router,
        shard,
        pool_peers,
    );
    Ok(ShardPass {
        dags: Some(dags),
        misplaced,
        peer_dags,
    })
}

/// Load the operator overrides of one shard for a scheduler pass (issue #2385).
///
/// Returns `None` when the overrides cannot be read, and the pass then skips
/// the shard. Registration with code values would undo every override for one
/// tick. Each undo recomputes `next_run_at`, so the schedule would move twice.
async fn load_shard_overrides(
    conn: &mut AsyncPgConnection,
    shard: ShardId,
    codecs: &crate::payload_codec::PayloadCodecs,
) -> Option<(crate::schedule_override::ScheduleOverrides, String)> {
    // The fingerprint is read first. A write between the two reads then only
    // makes the snapshot newer than its fence, and the pass skips its writes.
    let loaded = match crate::schedule_override::override_fingerprint(conn).await {
        Ok(fence) => crate::schedule_override::load_overrides(conn, codecs)
            .await
            .map(|overrides| (overrides, fence)),
        Err(error) => Err(error),
    };
    match loaded {
        Ok(loaded) => {
            // No payload text: the name and the shard only.
            for workflow_name in loaded.0.unreadable_inputs() {
                tracing::warn!(
                    shard_id = shard.as_i32(),
                    workflow_name,
                    "harvest: a schedule override input does not decode; this pass leaves \
                     that schedule as it is. Restore the codec key or clear the override"
                );
            }
            Some(loaded)
        }
        Err(error) => {
            tracing::warn!(
                error = %error,
                shard_id = shard.as_i32(),
                "harvest: could not read schedule overrides; skipping this shard's \
                 scheduler pass (fail-closed)"
            );
            None
        }
    }
}

/// Fire one shard's due schedules: drain buffered slots, then tick.
///
/// Each step logs its own error, so one failure does not stop the other.
async fn fire_shard_schedules(
    conn: &mut AsyncPgConnection,
    shard: ShardId,
    dags: &DagCatalog,
    peer_dags: &BTreeSet<String>,
    registry: &HandlerRegistry,
    metrics: &Arc<dyn crate::telemetry::MetricsRecorder>,
    active_gates: &[crate::admission_gate::AdmissionGate],
) {
    // Drain buffered slots BEFORE newly-due firings. Capacity freed by a
    // just-completed run then goes to the oldest pending slot, not to the
    // freshest next_run_at firing.
    #[cfg(feature = "db")]
    if let Err(error) = drain_buffered_schedule_runs(
        conn,
        shard,
        dags,
        peer_dags,
        registry,
        metrics,
        active_gates,
    )
    .await
    {
        tracing::warn!(
            error = %error,
            shard_id = shard.as_i32(),
            "harvest: buffered schedule drain error"
        );
    }

    if let Err(error) = tick_workflow_schedules(
        conn,
        shard,
        dags,
        peer_dags,
        registry,
        metrics,
        active_gates,
    )
    .await
    {
        tracing::warn!(
            error = %error,
            shard_id = shard.as_i32(),
            "harvest workflow-schedule tick error"
        );
    }
}
