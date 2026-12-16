//! The slot identity of a Harvest file.
//!
//! A fleet opens one Harvest file for each slot. The file stores its slot
//! and its key name in a one-row table, `harvest_shard_identity`.

use autumn_harvest::types::ShardId;

/// The slot and the key name that a Harvest file belongs to.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ShardIdentity {
    /// The fleet slot of the file. Each id that the file mints encodes it.
    pub slot: ShardId,
    /// The fleet key name of the file.
    pub key_name: String,
}
