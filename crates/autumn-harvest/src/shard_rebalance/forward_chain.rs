//! Forward-chain resolution over migration seals.

use crate::error::{HarvestError, HarvestResult};
use crate::types::ShardId;

// ── Forward-chain resolution ─────────────────────────────────────────────────

/// How many forwarding hops an id-routed lookup will follow before failing
/// closed.
///
/// Deliberately small. A longer chain means a cycle, which a routing call must
/// never spin on. Or it means a run migrated more often than the best-effort
/// chain collapse could keep up with. Both are operator-visible problems. A
/// longer walk would only hide them.
pub const MAX_FORWARD_HOPS: usize = 4;

/// How many phase transitions one `resume_incomplete_migrations` call will drive
/// for a single migration row before leaving it for the next call.
///
/// The phase machine is a five-step line (`PENDING → COPIED → VERIFIED →
/// COMMITTED → DONE`). So a row picked up at its very first phase settles in
/// four steps. The extra step is headroom for a step that legitimately does
/// not advance the phase. The bound abandons a row that cannot make progress,
/// rather than spin on it.
pub const MAX_RESUME_STEPS: usize = 6;

/// Follow a forwarding chain from an execution's origin shard to the shard it
/// currently lives on.
///
/// `lookup` answers "where did this shard forward this execution to?" —
/// `None` meaning "it lives here". A chain arises when a run migrates more
/// than once (A→B, then B→C) before the best-effort chain collapse rewrites
/// A's pointer straight to C. Correctness comes from following the chain,
/// performance from collapsing it.
///
/// # Errors
///
/// Returns [`HarvestError::ShardUnavailable`] when the chain exceeds
/// [`MAX_FORWARD_HOPS`]. So a cycle surfaces as a typed, retryable error, not
/// an infinite loop inside a routing call.
pub fn resolve_forward_chain(
    origin: ShardId,
    mut lookup: impl FnMut(ShardId) -> Option<ShardId>,
) -> HarvestResult<ShardId> {
    let mut current = origin;
    for _ in 0..MAX_FORWARD_HOPS {
        match lookup(current) {
            None => return Ok(current),
            Some(next) => current = next,
        }
    }
    Err(HarvestError::ShardUnavailable {
        shard_id: origin.as_i32(),
        reason: format!(
            "execution forwarding chain from shard {} exceeded {MAX_FORWARD_HOPS} hops; \
             this is a forwarding cycle or an unresolvably long migration chain",
            origin.as_i32()
        ),
    })
}
