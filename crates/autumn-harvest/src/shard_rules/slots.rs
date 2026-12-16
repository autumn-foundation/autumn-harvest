//! The slot set of a sharded fleet.

use crate::types::ShardId;

/// The number of slots in a fleet slot space.
pub const FLEET_SLOT_COUNT: u32 = 16_384;

/// A shard count that cannot split the fleet slot space evenly.
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
#[error("shard_count must be a power of two from 1 to {FLEET_SLOT_COUNT}, got {shard_count}")]
pub struct FleetSlotCountError {
    /// The refused shard count.
    pub shard_count: u32,
}

/// The fleet slots that hold the shards of a deployment.
///
/// # Errors
///
/// Returns [`FleetSlotCountError`] for a count that is not a power of two
/// from 1 to [`FLEET_SLOT_COUNT`].
pub const fn fleet_slot_shards(shard_count: u32) -> Result<Vec<ShardId>, FleetSlotCountError> {
    Err(FleetSlotCountError { shard_count })
}
