//! Cross-region disaster recovery: write-authority fencing and replication-lag
//! measurement (issue #954).
//!
//! Harvest does **not** ship replication. Stock Postgres logical (or physical)
//! replication moves the bytes to a standby region. This module supplies two
//! things stock Postgres cannot: a way to **revoke the write authority of a
//! region**, and a **measured RPO**.
//!
//! # The fence
//!
//! Each shard's database carries one `harvest_shard_generation` row: a
//! monotonic epoch for "who is allowed to write here". A worker reads the
//! generation once, at startup, and pins it for its lifetime
//! ([`FenceRegistry`]). Two structural checks then use that pinned value:
//!
//! * **Claim gate** — [`crate::queue::claim_task`] cross-joins the generation
//!   row into its candidate CTE. A worker whose pinned generation no longer
//!   matches the database selects zero candidates: it cannot claim work at
//!   all. No extra round trip; the check rides the statement that was already
//!   being issued.
//! * **Persist assert** — [`assert_fence`] takes the generation row `FOR
//!   SHARE` at the top of a persist. `FOR SHARE` is the load-bearing detail.
//!   The fence bump takes the same row exclusively. So it cannot commit while
//!   any in-flight persist holds the row. Any persist that begins after the
//!   bump commits observes the new generation and fails. That is a
//!   commit-order barrier, not a best-effort read. [`crate::queue::claim_task`]
//!   uses the same technique for the queue-pause hold.
//!
//! To promote a standby, bump the generation on the new primary. Every worker
//! still pinned to the old one then cannot claim or append. It self-fences
//! loudly with [`crate::error::HarvestError::ShardFenced`] and never forks a
//! history.
//!
//! # What this does NOT do — read this before relying on it
//!
//! Fencing is a property of **one database**. It cannot stop a worker in a
//! partitioned old region from writing to the *own*, still-running Postgres of
//! that region. Nothing on the promoted primary can reach it. The fence bites
//! at exactly two moments, which decide whether a history forks:
//!
//! 1. When a surviving old-region worker reconnects **to the promoted
//!    primary** (a DSN flip, a DNS failover, a restart) it is rejected.
//! 2. When the old region is re-seeded from the new primary for fail-back, the
//!    bumped generation arrives with the data. Every worker still pinned to the
//!    pre-failover epoch is rejected there too.
//!
//! Isolate the database of the old primary: demote it, cut it off, or take the
//! connections of its role to zero. That is a **mandatory** operator step. See
//! `docs/cross-region-dr.md` and `docs/runbooks/cross-region-failover.md`.
//!
//! # On by default where DR is configured (issue #1823)
//!
//! [`pin_process_fence`] runs at process startup. In the default
//! [`DrFencing::Auto`] mode it probes each shard database for a DR marker
//! ([`DrMarkers`]) and fences only when it finds one. A process configured
//! [`DrFencing::Disabled`] refuses to start on a DR database.
//!
//! A process that pins nothing pays one probe per shard at startup, and
//! nothing after. [`FenceRegistry::is_enabled`] reports `false`. `claim_task`
//! issues the byte-for-byte unchanged claim SQL. [`assert_fence`] issues no
//! statement at all.
//!
//! # Measured RPO
//!
//! [`query_replication_status`] reads `pg_stat_replication` and
//! `pg_replication_slots` on the primary and reduces them to the worst-case
//! numbers an operator needs at failover time. The reduction is deliberately
//! pessimistic: an empty standby set, or a standby whose `replay_lag` has not
//! yet been reported, yields `None` ("unknown"), **never** `0.0`. Reporting a
//! perfect RPO for replication that is dead is the single most dangerous thing
//! this module could do.

/// How long `bump_generation` waits for the fencing table's exclusive lock
/// before giving up.
///
/// Long enough to ride out an ordinary in-flight persist. Short enough that an
/// operator under RTO pressure gets an actionable `lock_timeout` error, not a
/// hang. While it waits, it blocks every claim and persist queued behind it.
#[cfg(feature = "db")]
const BUMP_LOCK_TIMEOUT_MS: u64 = 5_000;

/// Per-statement ceiling for `advance_sequences_after_promotion`.
///
/// Generous, because a `MAX(col)` over a large un-indexed serial column on a
/// cold standby is legitimately slow. Bounded, because this runs inside a
/// 15-minute RTO budget, and an unbounded hang looks like a wedge.
#[cfg(feature = "db")]
const PROMOTE_STATEMENT_TIMEOUT_MS: u64 = 120_000;

mod config;
#[cfg(feature = "db")]
mod db;
#[cfg(feature = "db")]
mod ident;
mod registry;
mod status;

pub use config::{
    AdminWrite, DEFAULT_DR_SLOT_PREFIX, DrConfig, DrFencing, DrMarkers, dr_config, set_dr_config,
};
#[cfg(feature = "db")]
use ident::{qualified, quote_ident};
#[cfg(any(feature = "db", test))]
use registry::HELD;
pub use registry::{
    DefaultShardConflict, FenceRegistry, ModeReservation, PinConflict, PublishConflict,
    shard_writes_held,
};
pub use status::{ReplicationStatus, ShardGeneration, SlotLag, StandbyLag, WatermarkReading};

#[cfg(feature = "db")]
pub use db::{
    CheckoutElapsed, FENCE_GUARD_LIMIT, FENCED_CHECKOUT_BOUND, FencePassGuard, FencedConn,
    PassMember, abandon_fenced_pass, advance_sequences_after_promotion,
    assert_admin_write_authority, assert_database_fence, assert_decision_fence, assert_fence,
    assert_fence_group, assert_generation_fence, begin_fenced_group, begin_fenced_groups,
    begin_fenced_pass, begin_fenced_pass_at, begin_fenced_pass_on, begin_fenced_tick,
    begin_shard_tick, bump_generation, current_generation, ensure_generation_row, fenced_acquire,
    fenced_acquire_with_retries, fenced_checkout, fenced_get_within, fenced_wait,
    freeze_generation_rows_on, join_fenced_pass, join_fenced_pass_direct, measure_rpo,
    pin_process_fence, pin_worker_fence, probe_dr_markers, query_replication_status,
    record_replication_heartbeat, resolve_held, run_fenced_pass, start_fence_covers,
};

#[cfg(test)]
pub(crate) mod tests;
