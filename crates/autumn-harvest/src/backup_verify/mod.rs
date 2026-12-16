//! Post-restore resumability verification for backup/PITR drills (issue #943).
//!
//! "It is just Postgres" is harvest's durability pitch — your DBA's existing
//! backup and point-in-time-recovery tooling applies unchanged. That pitch is
//! only *true* if the restore story is written down and mechanically
//! checkable. A database restored to time `T` comes back with in-flight
//! artifacts. They look alarming to an operator who first sees them during an
//! actual disaster:
//!
//! * `RUNNING` task rows referencing `worker_id`s that no longer exist,
//! * schedule fire claims (issue #350), worker-session leases (issue #606) and
//!   durable-mutex leases (issue #691) frozen mid-claim,
//! * `INFLIGHT` completion deliveries (issue #605) whose POST may already have
//!   been delivered after `T`,
//! * an external signal/cancel/await outbox request (issues #244/#492/#757)
//!   whose delivery was rolled back,
//! * and — in a multi-shard deployment restored to *slightly different* points
//!   in time — genuinely broken cross-shard invariants.
//!
//! Every item in the first list is **expected and self-healing**: the reclaim
//! machinery that already ships handles it. Only the last is a real problem.
//! This module encodes that distinction as a three-tier severity model
//! ([`FindingSeverity`]). A restore drill then produces an actionable verdict,
//! not a wall of scary-looking rows. And `harvest backup verify` can exit
//! non-zero on exactly the findings that mean "do not start workers".
//!
//! # Scope and safety
//!
//! **Read-only.** Nothing in this module writes. The db-gated probes issue
//! `SELECT`s only. [`verify_restore`] also pins every connection it opens into
//! a read-only Postgres session (see [`READ_ONLY_SESSION_SQL`]). So a future
//! bug *cannot* mutate the database it inspects. The guarantee is mechanical,
//! not a code-review promise.
//!
//! **Zero engine impact.** No new `WorkflowEvent` variant, no migration, no
//! change to any runtime path. Every reclaim class below is reported by
//! *replicating or reusing* the corresponding scanner's own **selection**
//! predicate; the mutating half is never called.
//!
//! # The pure/db split
//!
//! `findings`, `report` and `dsn` hold the pure vocabulary and decision
//! logic. Their tests run without Postgres. The db half is the probe layer in
//! `probes`. `options` holds the shard targets and knobs it reads.
//! `trigger_routing` routes completion-trigger fires to their target shard.
//!
//! | File | Contents |
//! |---|---|
//! | `findings.rs` | [`FindingSeverity`], [`FindingClass`], [`Finding`] |
//! | `report.rs` | [`ReplaySummary`], [`VerifyStatus`], the shard and restore reports, [`compute_skew`] |
//! | `dsn.rs` | DSN identity for the scratch guard, [`redact_dsn`] |
//! | `options.rs` | `ShardTarget`, `VerifyOptions` (db and testing) |
//! | `trigger_routing.rs` | Completion-trigger fire routing (db and testing) |
//! | `probes/` | Shard probes, the reference and fire scans, replay, cross-shard adjudication |

/// Maximum number of sample identifiers retained per [`Finding`].
///
/// A restore of a large fleet can produce thousands of rows in a single class.
/// The report is a triage artifact, not an export. So each finding keeps a
/// bounded, deterministic prefix and reports the true `count` alongside it.
pub const MAX_FINDING_SAMPLES: usize = 10;

/// Default number of non-terminal executions replayed per shard.
pub const DEFAULT_REPLAY_SAMPLE: usize = 50;

/// Upper bound on `--sample`, so one drill cannot ask for an unbounded replay.
pub const MAX_REPLAY_SAMPLE: usize = 2_000;

/// Default cap on rows scanned per coherence probe, per shard.
///
/// For the cross-shard reference scan this is a *page* size, not a ceiling:
/// that scan pages through complete owner groups until the shard is exhausted.
pub const DEFAULT_PROBE_LIMIT: i64 = 1_000;

/// Upper bound on pages the cross-shard reference scan will read per shard.
///
/// A runaway guard, not a tuning knob. At the default `probe_limit` it admits
/// a million reference events. Exceeding it raises a truncation note
/// (`Undetermined`) rather than reporting a clean prefix.
pub const MAX_REFERENCE_SCAN_PAGES: usize = 1_000;

/// Default restore-point skew (seconds) above which a multi-shard restore is
/// flagged as [`FindingClass::RestorePointSkew`].
pub const DEFAULT_MAX_SKEW_SECS: i64 = 60;

/// Default worker-heartbeat staleness threshold, in seconds — mirrors the
/// engine's own `2 x worker_heartbeat_interval` reclaim convention.
pub const DEFAULT_WORKER_STALE_SECS: i64 = 60;

/// Statement that pins a connection into a read-only Postgres session.
///
/// Issued once per connection by [`verify_restore`] immediately after
/// `establish`, *before* any probe runs. Any subsequent `INSERT`/`UPDATE`/
/// `DELETE` on that connection fails with SQLSTATE `25006`
/// (`read_only_sql_transaction`), so the read-only guarantee is enforced by
/// Postgres rather than by reviewer discipline.
///
/// This is a session *setting*, not a data mutation: it changes no row and is
/// discarded when the connection closes.
pub const READ_ONLY_SESSION_SQL: &str = "SET SESSION CHARACTERISTICS AS TRANSACTION READ ONLY";

mod dsn;
mod findings;
#[cfg(all(feature = "db", feature = "testing"))]
mod options;
#[cfg(all(feature = "db", feature = "testing"))]
mod probes;
mod report;
#[cfg(test)]
mod tests;
#[cfg(all(feature = "db", feature = "testing"))]
mod trigger_routing;

#[cfg(feature = "db")]
pub use dsn::dsn_targets_same_database;
pub use dsn::redact_dsn;
pub use findings::{Finding, FindingClass, FindingSeverity};
#[cfg(all(feature = "db", feature = "testing"))]
pub use options::{ShardTarget, VerifyOptions};
pub use report::{
    ReplaySummary, RestoreVerifyReport, ShardVerifyReport, VerifyStatus, classify_status,
    compute_skew,
};
#[cfg(all(feature = "db", feature = "testing"))]
use trigger_routing::{
    PendingTriggerFire, ResolvedFire, RoutedTriggerFires, absence_is_decisive_loss,
    route_trigger_fires,
};

/// Verify that a restored (scratch) fleet is resumable.
///
/// Connects to every supplied shard **read-only** (`SET SESSION CHARACTERISTICS
/// AS TRANSACTION READ ONLY`). Postgres itself then rejects any write with
/// SQLSTATE 25006. It probes each shard for the conditions in
/// [`FindingClass`]. It replays a bounded sample of non-terminal histories
/// through `replayer`, and cross-checks references that span shards.
///
/// Never mutates any database (AC4) and never starts a worker, a scanner, or a
/// scheduler tick — the reclaimable classes are *reported*, never applied.
#[cfg(all(feature = "db", feature = "testing"))]
pub async fn verify_restore(
    targets: &[ShardTarget],
    options: &VerifyOptions,
    replayer: &crate::testing::WorkflowReplayer,
) -> RestoreVerifyReport {
    probes::run(targets, options, replayer).await
}
