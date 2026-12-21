//! Shard rules of schedules: which shard owns a schedule, and the id of a fire.

use crate::policy::WorkflowSchedule;
use crate::shard::ShardRouter;
use crate::types::{ExecutionId, ShardId};

/// Which scheduled fires encode their shard in the execution id.
///
/// The Postgres scheduler passes [`Self::DagOrCanary`]. A backend that
/// resolves an unencoded id to a file other than the shard of the schedule
/// passes [`Self::Always`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum FireEncoding {
    /// Encode only a DAG fire and a canary fire. See
    /// [`scheduled_fire_encodes_shard`].
    DagOrCanary,
    /// Encode every fire.
    Always,
}

/// The one shard that owns `schedule` when it does not opt in to every
/// writable shard.
///
/// That is [`router.default_shard()`](ShardRouter::default_shard) for a
/// non-DAG schedule, and the rendezvous shard of its DAG for a DAG schedule.
#[must_use]
pub fn workflow_schedule_shard(schedule: &WorkflowSchedule, router: &ShardRouter) -> ShardId {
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
#[must_use]
pub fn schedule_targets_shard(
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
#[must_use]
pub fn scheduled_fire_encodes_shard(wf_name: &str, is_dag: bool) -> bool {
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
///
/// `encoding` names the rule of the backend. [`FireEncoding::Always`] encodes
/// every fire, whatever `wf_name` and `is_dag` say.
#[must_use]
pub fn scheduled_fire_exec_id(
    wf_name: &str,
    is_dag: bool,
    current_shard: ShardId,
    encoding: FireEncoding,
) -> ExecutionId {
    let encodes = match encoding {
        FireEncoding::Always => true,
        FireEncoding::DagOrCanary => scheduled_fire_encodes_shard(wf_name, is_dag),
    };
    if encodes {
        ExecutionId::new_for_shard(current_shard)
    } else {
        ExecutionId::new()
    }
}
