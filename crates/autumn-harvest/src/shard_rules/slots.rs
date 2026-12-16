//! The slot set of a sharded fleet.

use crate::types::ShardId;

/// The number of slots in a fleet slot space.
///
/// It equals the slot count of the autumn-web fleet. A shard is one slot, so
/// a slot number is also a valid [`ShardId`].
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
/// For a count `n`, the set is `{ k * FLEET_SLOT_COUNT / n : k < n }`, in
/// ascending order. The even spacing gives each ownership range of the fleet
/// its share of the shards.
///
/// A doubling of `n` keeps every old slot, because the spacing halves. So a
/// deployment can widen its shard count, and each old shard file keeps its
/// slot. A narrowing strands the files of the dropped slots.
///
/// # Errors
///
/// Returns [`FleetSlotCountError`] for a count that is not a power of two
/// from 1 to [`FLEET_SLOT_COUNT`].
pub fn fleet_slot_shards(shard_count: u32) -> Result<Vec<ShardId>, FleetSlotCountError> {
    if !shard_count.is_power_of_two() || shard_count > FLEET_SLOT_COUNT {
        return Err(FleetSlotCountError { shard_count });
    }
    let spacing = FLEET_SLOT_COUNT / shard_count;
    Ok((0..shard_count)
        .map(|k| ShardId::new(i32::try_from(k * spacing).unwrap_or(i32::MAX)))
        .collect())
}
