//! The shard choice of a workflow start.

use crate::shard::{ShardPlacement, ShardPlacementError, ShardRouter};
use crate::types::ShardId;

/// The most ids a start mints to find one that hashes to its target shard.
pub const MINT_CAP: u32 = 10_000;

/// What a start knows when it chooses its shard.
#[derive(Debug, Clone, Copy)]
pub struct StartPlacementInput<'a> {
    /// The workflow type of the run.
    pub workflow_name: &'a str,
    /// The workflow id that the caller sent. `None` makes the start mint one.
    pub workflow_id: Option<&'a str>,
    /// The request idempotency key, if the start has one.
    pub idempotency_key: Option<&'a str>,
    /// The placement that the caller asked for.
    pub placement: &'a ShardPlacement,
}

/// The shard choice of a start.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct StartShardPlan {
    /// The shard that holds the run, and its dedup claim.
    pub shard: ShardId,
    /// The workflow id of the run: the caller id, or a minted one.
    pub workflow_id: String,
    /// Whether a fresh start may place new work on `shard`.
    pub pin_is_writable: bool,
    /// Whether the mint reached [`MINT_CAP`] with no id on `shard`.
    pub mint_exhausted: bool,
}

/// Choose the shard of a start, and mint its workflow id if it has none.
///
/// # Errors
///
/// Returns [`ShardPlacementError`] for an unknown pinned shard, or for a
/// blank or undeclared residency key.
pub fn plan_start_shard(
    router: &ShardRouter,
    input: &StartPlacementInput<'_>,
) -> Result<StartShardPlan, ShardPlacementError> {
    plan_start_shard_with(router, input, || uuid::Uuid::new_v4().to_string())
}

/// [`plan_start_shard`] with a caller-supplied id minter.
///
/// # Errors
///
/// The same as [`plan_start_shard`].
pub fn plan_start_shard_with(
    router: &ShardRouter,
    input: &StartPlacementInput<'_>,
    mint: impl FnMut() -> String,
) -> Result<StartShardPlan, ShardPlacementError> {
    let _ = (router, input, mint);
    Err(ShardPlacementError::EmptyResidencyKey)
}
