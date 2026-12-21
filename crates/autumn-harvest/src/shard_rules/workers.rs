//! Worker shard coverage and worker liveness.

use std::time::Duration;

/// Does a worker advertising `assignments` cover `shard_id`?
///
/// **The canonical shard-membership predicate for the whole workspace.** It
/// lives in core, not beside its first plugin caller. `autumn-harvest` itself
/// has consumers, such as `apply_worker_filters` below, that cannot reach into
/// `autumn-harvest-plugin`. Every independent re-implementation of this rule
/// has so far drifted.
///
/// The rule: an **empty** assignment array means *"covers whatever shard the
/// row was read from"*, not *"covers nothing"*. A worker registers an empty
/// array in two situations that are both legitimate coverage:
///
/// * it is a legacy row written before per-shard assignments existed, and
/// * since issue #961 it is a worker with **no sharded pool**. It has no shard
///   identity to advertise. So the empty list stays, and no `0` is fabricated
///   that the process never established.
///
/// Hardcoding `shard_id == 0` instead would falsely report such a worker
/// uncovered on a non-zero-numbered single shard, since [`ShardRouter`] accepts
/// an arbitrary default shard.
///
/// A non-array value (malformed row) covers nothing — it is not a legacy shape,
/// it is corrupt.
///
/// [`ShardRouter`]: crate::shard::ShardRouter
///
/// This is the single-shard convenience form. It assumes the row was read
/// from the exact shard being asked about. That holds for every consumer
/// that queries one shard's own connection (fleet health's `by_shard`, queue
/// coverage, preflight). A cross-shard fan-out can read a row from one shard
/// while it evaluates coverage for a *different* requested shard. That
/// fan-out must use [`shard_assignments_cover_from_source`] instead. Issue
/// #1213 was a call site (`GET /workers?shard_id=`) that used this form
/// across a fan-out. It let an empty-array row registered on shard A falsely
/// cover a request for shard B.
#[must_use]
pub fn shard_assignments_cover(assignments: &serde_json::Value, shard_id: i32) -> bool {
    shard_assignments_cover_from_source(assignments, shard_id, shard_id)
}

/// Does a worker advertising `assignments`, read from `source_shard_id`,
/// cover a caller's `requested_shard_id`?
///
/// The empty-array auto/legacy shape (see [`shard_assignments_cover`]) means
/// "covers whatever shard the row was read from", so it covers the request
/// only when `source_shard_id == requested_shard_id`. A non-empty list is the
/// worker's own explicit claim. It is evaluated by membership against
/// `requested_shard_id` regardless of `source_shard_id`. A multi-shard
/// worker's row is replicated identically into every shard it is assigned to.
/// So the shard that the row happened to be read from does not change what it
/// claims (issue #1213).
#[must_use]
pub fn shard_assignments_cover_from_source(
    assignments: &serde_json::Value,
    source_shard_id: i32,
    requested_shard_id: i32,
) -> bool {
    assignments.as_array().is_some_and(|shards| {
        if shards.is_empty() {
            source_shard_id == requested_shard_id
        } else {
            shards
                .iter()
                .any(|value| value.as_i64() == Some(i64::from(requested_shard_id)))
        }
    })
}

/// How long a worker may go without a heartbeat before the fleet treats it as
/// dead.
///
/// `2 × heartbeat_interval`, with a 1 s floor for sub-second intervals and a
/// one-year cap so an absurd configured interval cannot overflow the
/// `jiff::SignedDuration` arithmetic downstream. The doubling happens *before*
/// rounding to whole seconds so a fractional interval (e.g. 1500 ms → 3 s, not
/// 2 s) keeps the documented window.
///
/// Extracted so the three subsystems that ask "is this worker alive?" cannot
/// drift apart on the answer. They are the poison-pill orphan reclaimer (#367),
/// the broken-worker-session scanner (#606), and the capability-miss fleet
/// lookup (#804).
#[must_use]
pub fn worker_stale_secs(heartbeat_interval: Duration) -> i64 {
    let doubled = heartbeat_interval.saturating_mul(2);
    i64::try_from(doubled.as_secs())
        .unwrap_or(crate::poison_pill::MAX_WORKER_STALE_SECS)
        .saturating_add(i64::from(doubled.subsec_nanos() > 0))
        .clamp(1, crate::poison_pill::MAX_WORKER_STALE_SECS)
}
