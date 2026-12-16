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

mod schedule;
mod slots;
mod start;

pub use schedule::{
    FireEncoding, schedule_targets_shard, scheduled_fire_encodes_shard, scheduled_fire_exec_id,
    workflow_schedule_shard,
};
pub use slots::{FLEET_SLOT_COUNT, FleetSlotCountError, fleet_slot_shards};
pub use start::{
    MINT_CAP, StartPlacementInput, StartShardPlan, plan_start_shard, plan_start_shard_with,
};

#[cfg(test)]
mod tests;
