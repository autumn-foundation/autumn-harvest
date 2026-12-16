//! Shard rules of schedules: which shard owns a schedule, and the id of a fire.

use crate::policy::WorkflowSchedule;
use crate::shard::ShardRouter;
use crate::types::{ExecutionId, ShardId};

/// Which scheduled fires encode their shard in the execution id.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum FireEncoding {
    /// Encode only a DAG fire and a canary fire.
    DagOrCanary,
    /// Encode every fire.
    Always,
}

/// The one shard that owns `schedule` when it does not opt in to every
/// writable shard.
#[must_use]
pub const fn workflow_schedule_shard(schedule: &WorkflowSchedule, router: &ShardRouter) -> ShardId {
    let _ = schedule;
    router.default_shard()
}

/// Whether `schedule` registers on `shard`.
#[must_use]
pub const fn schedule_targets_shard(
    schedule: &WorkflowSchedule,
    router: &ShardRouter,
    shard: ShardId,
) -> bool {
    let _ = (schedule, router, shard);
    false
}

/// Whether a scheduled fire mints a shard-encoded id.
#[must_use]
pub const fn scheduled_fire_encodes_shard(wf_name: &str, is_dag: bool) -> bool {
    let _ = (wf_name, is_dag);
    false
}

/// Mint the execution id for one scheduled fire on `current_shard`.
#[must_use]
pub fn scheduled_fire_exec_id(
    wf_name: &str,
    is_dag: bool,
    current_shard: ShardId,
    encoding: FireEncoding,
) -> ExecutionId {
    let _ = (wf_name, is_dag, current_shard, encoding);
    ExecutionId::new()
}
