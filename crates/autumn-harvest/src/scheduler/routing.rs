//! Shard routing of schedules: which shard owns a schedule and fires it.

use std::collections::BTreeSet;

use crate::policy::WorkflowSchedule;
use crate::shard::{ShardRouter, ShardedDbPool};
use crate::types::{ExecutionId, ShardId};

use super::runtime::DagCatalog;

/// Whether a shard on the same pool owns `schedule` (issue #2405).
///
/// Shards on one pool share one `harvest_schedules` table. The row of the
/// owner is then also in this shard's table. It is not stale, so this shard
/// must not delete it. Otherwise the row is gone at the end of the pass, or
/// the owner inserts it again on each tick with a new `next_run_at`. The
/// firing pass of this shard skips the row too. See [`peer_owned_dags`].
pub(super) fn pool_peer_owns(
    schedule: &WorkflowSchedule,
    router: &ShardRouter,
    pool_peers: &[ShardId],
) -> bool {
    pool_peers
        .iter()
        .any(|&peer| schedule_targets_shard(schedule, router, peer))
}

/// The DAGs that a pool peer owns and `shard` does not (issue #2405).
///
/// Their rows are in the shared table of `shard`. The firing pass of `shard`
/// skips them, so the owner fires each one with its own shard id.
///
/// The catalog is also read. A DAG with no schedule can still have a due row
/// until its owner registers it again.
pub(super) fn peer_owned_dags(
    schedules: &[WorkflowSchedule],
    dags: &DagCatalog,
    router: &ShardRouter,
    shard: ShardId,
    pool_peers: &[ShardId],
) -> BTreeSet<String> {
    let from_schedules = schedules
        .iter()
        .filter(|ws| {
            !schedule_targets_shard(ws, router, shard) && pool_peer_owns(ws, router, pool_peers)
        })
        .filter_map(|ws| ws.dag_name.clone());
    let from_catalog = dags
        .keys()
        .filter(|name| {
            let owner = router.pick_for_dag(name);
            owner != shard && pool_peers.contains(&owner)
        })
        .cloned();
    from_schedules.chain(from_catalog).collect()
}

/// Whether the firing pass skips a row of `dag_name` (issue #2405).
pub(super) fn fired_by_a_peer(dag_name: Option<&String>, peer_dags: &BTreeSet<String>) -> bool {
    dag_name.is_some_and(|name| peer_dags.contains(name))
}

/// The other shards on the pool of `shard` (issue #2405).
pub(super) fn pool_peers(pool: &ShardedDbPool, shard: ShardId) -> Vec<ShardId> {
    pool.shard_ids()
        .into_iter()
        .filter(|&peer| peer != shard && pool.same_physical_pool(peer, shard))
        .collect()
}

fn workflow_schedule_shard(schedule: &WorkflowSchedule, router: &ShardRouter) -> ShardId {
    schedule.dag_name.as_deref().map_or_else(
        || router.default_shard(),
        |dag_name| router.pick_for_dag(dag_name),
    )
}

/// Decide whether `schedule` should be registered (upserted) on `shard`
/// (issue #796).
///
/// Default (`all_writable_shards == false`): the schedule owns exactly one
/// shard. That is [`router.default_shard()`](ShardRouter::default_shard) for a
/// non-DAG schedule, and its rendezvous shard for a DAG. This returns `true`
/// only for that shard, **byte-identical** to the pre-#796
/// `workflow_schedule_shard(..) == shard` gate.
///
/// Opt-in (`all_writable_shards == true`): the schedule is registered on
/// **every writable shard**. A single dead/write-blocked shard then surfaces
/// as a failing/stale probe for that shard. That is the synthetic liveness
/// canary's per-writable-shard coverage (AC4). Distinct from the #512 replay
/// canary.
pub(super) fn schedule_targets_shard(
    schedule: &WorkflowSchedule,
    router: &ShardRouter,
    shard: ShardId,
) -> bool {
    if schedule.all_writable_shards {
        router.writable_shards().contains(&shard)
    } else {
        workflow_schedule_shard(schedule, router) == shard
    }
}

/// Decide whether a scheduled fire mints a **shard-encoded** id (issue #796).
///
/// The alternative is the default [`ExecutionId::new`], which resolves to the
/// router's default shard. The encoded one is [`ExecutionId::new_for_shard`].
///
/// The fire path sees only the persisted `harvest_schedules` row. That row
/// carries no `all_writable_shards` flag, which is a registration-time signal.
/// Issue #796 ships **no migration**. So a per-writable-shard schedule's fire
/// is recognised the same two ways the row can be:
///
/// - `is_dag` — a DAG schedule already encodes its shard (unchanged, pre-#796).
/// - [`canary::is_canary_workflow`](crate::canary::is_canary_workflow) — the
///   built-in synthetic liveness canary is registered on every writable shard.
///   Each shard's fire must land an execution ON that shard, so a
///   dead/write-blocked shard surfaces as a failing/stale probe for it (AC4).
///
/// Every other schedule keeps minting `ExecutionId::new()` (UNENCODED → default
/// shard), byte-identical to pre-#796 behaviour. A general (non-canary)
/// `all_writable_shards` schedule needs a persisted marker (a future migration)
/// for its fire to encode the shard. The canary works today because its
/// reserved name is recognised. Distinct from the #512 replay canary.
pub(super) fn scheduled_fire_encodes_shard(wf_name: &str, is_dag: bool) -> bool {
    is_dag || crate::canary::is_canary_workflow(wf_name)
}

/// Mint the `ExecutionId` for one scheduled fire on `current_shard`.
///
/// The **single** decision point for whether a fire's execution id encodes its
/// home shard (issue #961, AC4). The main dispatch loop and the
/// buffered-overlap drain (`drain_claimed_buffered_schedule`) both call this.
/// Thus the two cannot drift.
///
/// They drifted before. The drain gated on `schedule.dag_name.is_some()` alone.
/// A **canary** schedule is a non-DAG whose fire must land ON the shard it
/// probes. The drain put its buffered slot on the *default* shard instead.
/// That silently un-pinned the shard-coverage signal.
pub(super) fn scheduled_fire_exec_id(
    wf_name: &str,
    is_dag: bool,
    current_shard: ShardId,
) -> ExecutionId {
    if scheduled_fire_encodes_shard(wf_name, is_dag) {
        ExecutionId::new_for_shard(current_shard)
    } else {
        ExecutionId::new()
    }
}
