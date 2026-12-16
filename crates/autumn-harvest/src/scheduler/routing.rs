//! Shard routing of schedules: which shard owns a schedule and fires it.

use std::collections::BTreeSet;

use crate::policy::WorkflowSchedule;
use crate::shard::{ShardRouter, ShardedDbPool};
use crate::shard_rules::FireEncoding;
pub(super) use crate::shard_rules::schedule_targets_shard;
#[cfg(test)]
pub(super) use crate::shard_rules::scheduled_fire_encodes_shard;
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

/// The Postgres rule for the id of one scheduled fire on `current_shard`.
///
/// It encodes only a DAG fire and a canary fire. See
/// [`crate::shard_rules::scheduled_fire_exec_id`], the single decision point.
pub(super) fn scheduled_fire_exec_id(
    wf_name: &str,
    is_dag: bool,
    current_shard: ShardId,
) -> ExecutionId {
    crate::shard_rules::scheduled_fire_exec_id(
        wf_name,
        is_dag,
        current_shard,
        FireEncoding::DagOrCanary,
    )
}
