//! Backend-neutral shard rules.
//!
//! Each rule here is pure. It reads a [`crate::shard::ShardRouter`] or plain
//! values, and it sends no SQL. The Postgres backend and the SQLite backend
//! call the same rule, so the two backends cannot drift.
//!
//! The module has no `db` gate. A crate that links `autumn-harvest` without
//! the Postgres stack can still place a run as Postgres does.
//!
//! The older modules re-export each moved item. So each Postgres call site
//! keeps its path.

mod continue_as_new;
mod delivery;
mod location;
mod schedule;
mod slots;
mod start;
mod workers;

pub use continue_as_new::{
    CrossShardContinueAsNewFastPath, SuccessorSlot, classify_cross_shard_continue_as_new,
    classify_successor_slot, render_cross_shard_continue_as_new_result,
};
pub use delivery::{ByIdVerdict, classify_by_id_outcome, should_record_other_live_observed};
pub use location::{
    CrossShardOccupancy, ResolvedRun, TargetLocation, UninspectedReasonKind, UninspectedShard,
    classify_occupancy_from_candidates, external_target_owning_shard, fanout_shards,
    fanout_shards_from_parts, inline_delivery_allowed, merge_locations, select_resolved_run,
    workflow_id_slot_is_released,
};
pub use schedule::{
    FireEncoding, schedule_targets_shard, scheduled_fire_encodes_shard, scheduled_fire_exec_id,
    workflow_schedule_shard,
};
pub use slots::{FLEET_SLOT_COUNT, FleetSlotCountError, fleet_slot_shards};
pub use start::{
    MINT_CAP, MINT_TRIES_PER_SHARD, StartPlacementInput, StartShardPlan, mint_cap,
    plan_start_shard, plan_start_shard_with,
};

pub use workers::{
    shard_assignments_cover, shard_assignments_cover_from_source, worker_stale_secs,
};

#[cfg(test)]
mod tests;
