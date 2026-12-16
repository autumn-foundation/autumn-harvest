//! Streaming the management-API audit trail to an external sink (issue #953).
//!
//! # Overview
//!
//! Every mutating management-API operation writes a row to
//! `harvest_audit_log` ([`crate::audit`], issue #158). Those rows live
//! *per-shard, inside the same Postgres database they describe*. Only
//! Harvest's own API reads them. For a security/compliance team that is
//! backwards: SIEM pipelines need privileged-action logs centralized,
//! off-box, and gap-detectable.
//!
//! This module replays the durable completion-callback design (issue #605)
//! for that export. It has these parts:
//!
//! - A boxed async transport trait in core with **no HTTP client
//!   dependency** ([`AuditSink`]).
//! - A `reqwest`-based signed-webhook implementation in
//!   `autumn-harvest-plugin`.
//! - A two-transaction claim/deliver scanner that never holds a row lock
//!   across network I/O.
//! - At-least-once delivery, and an operator redrive path.
//!
//! # Determinism contract
//!
//! **No new [`crate::event::WorkflowEvent`] variant. Zero replay-determinism
//! impact.** Audit rows are operational metadata, never event history;
//! `harvest_events` is never read or written here. The exporter only *reads*
//! `harvest_audit_log` and writes its own bookkeeping
//! (`harvest_audit_log.export_seq`, `harvest_audit_export_cursor`).
//!
//! # Opt-in, but one cost is not zero
//!
//! With no sink registered, [`GLOBAL_AUDIT_EXPORT_CONFIG`] is `None`. The
//! scanner returns `Ok(0)` before it issues a single query. No cursor row is
//! ever created, and `export_seq` stays `NULL` on every audit row. No new
//! query runs and no new row exists: read behavior matches the code before
//! this module existed.
//!
//! One exception exists (issue #1506). If a live config is removed, each tick
//! still returns before any query. It then reports `export_observed = 0` for
//! each shard it serves, because the gauges would otherwise keep a healthy value.
//!
//! Write behavior matched that before issue #1667. The partial index
//! `harvest_audit_log_unexported_idx` matches every row while `export_seq` stays
//! `NULL`. It then added maintenance cost to each audit insert and served no
//! read (issue #1272). The index is now built lazily. [`ensure_unexported_index`]
//! builds it on the first export tick, and a migration drops it from databases
//! that never ran export. An unconfigured deployment pays no index maintenance
//! cost. Once export runs, the index size is bounded only while retention
//! reclaims unexported rows. See "Retention interaction" in
//! `docs/audit-export.md`. Retention can never
//! purge a decommission or reactivation record, exported or not.
//!
//! # Where the monotonic sequence comes from (and why not `BIGSERIAL`)
//!
//! AC4 requires a *strictly monotonic per-shard sequence* so a receiving SIEM
//! can detect gaps. The obvious implementation — a `BIGSERIAL` column on
//! `harvest_audit_log` — is wrong twice over:
//!
//! 1. **It would lose records.** A serial value is handed out *before* the
//!    transaction commits. So two concurrent audited operations can take
//!    sequences 5 and 6 and commit as 6, 5. A cursor of the form
//!    `WHERE seq > last_exported` that ships 6 first would then skip 5
//!    forever, which is precisely the silent loss AC2 forbids "by
//!    construction". `occurred_at` has the same defect (it is transaction
//!    *start* time, so it can even move backwards between concurrent
//!    inserts).
//! 2. **It would break under DR failover.** As
//!    `migrations/20260726000000_harvest_shard_generation/up.sql` records for
//!    issue #954, logical replication does not replicate sequence values. A
//!    promoted standby would re-issue sequence numbers it had already
//!    exported. That corrupts the receiver's `(shard, seq)` accounting.
//!
//! Instead the exporter assigns the sequence itself, under the per-shard
//! cursor row lock, to rows it can actually *see* (`export_seq IS NULL`).
//! A late-committing row is still `NULL` when the next tick runs and simply
//! receives a later sequence: skipping is not representable. The counter
//! lives in `harvest_audit_export_cursor` — ordinary replicated table data,
//! not a sequence object. Sequences come out **dense**, so a receiver can
//! check contiguity rather than merely detect gaps.
//!
//! # At-least-once, never at-most-once
//!
//! Unlike a completion callback, an audit record may **never** be dropped
//! after N attempts — the export *is* the compliance artifact. So
//! [`classify_export_outcome`] has no dead-letter arm. A failing sink backs
//! off (capped exponential) and retries forever. The cursor never advances
//! past the failure. So a batch can be delivered more than once: a process
//! death between the POST and the cursor write re-sends it. Receivers
//! deduplicate on `(shard, seq)`, exactly as #605 specifies for callbacks.
//!
//! # OTLP-logs mapping
//!
//! [`AuditExportRecord`] is deliberately flat and maps 1:1 onto an
//! OpenTelemetry log record for embedders bridging to a collector:
//!
//! | `AuditExportRecord` field | OTLP log record field |
//! |---|---|
//! | `occurred_at` | `timeObservedUnixNano` / `timeUnixNano` |
//! | `operation` | `body` (or `event.name`) |
//! | `status` | `severityText` (`"succeeded"` -> `INFO`, `"failed"` -> `ERROR`). **Lowercase on the wire** — these are `audit::STATUS_SUCCEEDED` / `STATUS_FAILED` passed through verbatim, so a receiver matching `"FAILED"` silently files every failed privileged action as `INFO` |
//! | `error_summary` | `attributes["exception.message"]` |
//! | `shard` | `attributes["harvest.audit.source_shard"]` — the database the record was read from, and half the dedup key |
//! | `seq` | `attributes["harvest.audit.seq"]` |
//! | `shard_id` | `attributes["harvest.shard.id"]` — the shard the operation itself named, which can differ from `shard` |
//! | `actor`, `target_type`, `target_id`, `route_or_command`, `request_id`, `idempotency_key`, `source` | `attributes["harvest.audit.<field>"]` |
//! | `id` | `attributes["harvest.audit.id"]` |
//! | `chain_prev`, `chain_newest_before`, `chain_hash` | `attributes["harvest.audit.chain_prev"]`, `attributes["harvest.audit.chain_newest_before"]`, `attributes["harvest.audit.chain_hash"]`, when present |
//!
//! See `docs/audit-export.md` for the full receiver contract.

#[cfg(feature = "db")]
mod apply;
mod builder_config;
#[cfg(feature = "db")]
mod checker;
#[cfg(feature = "db")]
mod claim;
mod decisions;
mod decommission;
mod deliver;
mod index;
mod redrive;
mod runtime_config;
#[cfg(feature = "db")]
mod scanner;
mod sink;
mod status;
#[cfg(test)]
mod tests;
mod wire;

pub use crate::completion_callback::{CallbackSecret, SIGNATURE_HEADER, TIMESTAMP_HEADER};
#[cfg(feature = "db")]
pub use apply::apply_outcome;
#[cfg(feature = "db")]
pub use apply::release_claim;
pub use builder_config::AuditExportBuilderConfig;
pub(crate) use builder_config::redact_webhook_url;
#[cfg(feature = "db")]
pub use checker::spawn_audit_export_checker_for_shard;
#[cfg(feature = "db")]
pub use checker::spawn_audit_export_checker_for_shard_with_ledger;
#[cfg(feature = "db")]
pub use claim::claim_shard;
#[cfg(feature = "db")]
pub use claim::claim_shard_chained;
#[cfg(feature = "db")]
pub use claim::ensure_cursor_row;
pub use decisions::ExportBackoff;
pub use decisions::ExportOutcome;
pub use decisions::RewindOutcome;
pub use decisions::classify_export_outcome;
pub use decisions::resolve_rewind;
pub use decommission::DecommissionOutcome;
pub use decommission::OP_AUDIT_EXPORT_DECOMMISSION;
pub use decommission::OP_AUDIT_EXPORT_REACTIVATE;
pub use decommission::ReactivateOutcome;
#[cfg(feature = "db")]
pub use decommission::decommission_cursor;
#[cfg(feature = "db")]
pub use decommission::decommission_cursor_locked;
#[cfg(feature = "db")]
pub use decommission::reactivate_cursor;
#[cfg(feature = "db")]
pub use decommission::reactivate_cursor_locked;
pub use deliver::ClaimedBatch;
pub use deliver::deliver_claim;
#[cfg(feature = "db")]
pub use index::INDEX_BUILD_REFUSED_RETRY;
pub use index::UNEXPORTED_INDEX_DDL;
pub use index::UNEXPORTED_INDEX_DROP_DDL;
pub use index::UNEXPORTED_INDEX_LOCK_CLASS;
pub use index::UNEXPORTED_INDEX_LOCK_OBJECT_SQL;
pub use index::UnexportedIndexOutcome;
#[cfg(feature = "db")]
pub use index::ensure_unexported_index;
#[cfg(feature = "db")]
pub use index::index_build_needs_owner;
pub use index::unexported_index_ddl_in;
pub use index::unexported_index_drop_ddl_in;
pub use redrive::OP_AUDIT_EXPORT_REDRIVE;
pub use redrive::RewindRequest;
#[cfg(feature = "db")]
pub use redrive::count_redrive_recoverable;
#[cfg(feature = "db")]
pub use redrive::redrive_recovery_counts;
#[cfg(feature = "db")]
pub use redrive::redrive_window_truncated;
#[cfg(feature = "db")]
pub use redrive::rewind_cursor;
#[cfg(feature = "db")]
pub use redrive::rewind_cursor_locked;
pub use runtime_config::ACK_QUERY_BOUND;
pub use runtime_config::AuditExportRuntimeConfig;
pub use runtime_config::DEFAULT_EXPORT_LEASE;
pub use runtime_config::GLOBAL_AUDIT_EXPORT_CONFIG;
pub use runtime_config::SHARD_ACQUIRE_BOUND;
pub use runtime_config::install_global_audit_export_config_for_direct_worker;
pub use runtime_config::is_configured;
pub use runtime_config::read_global_audit_export_config;
pub use runtime_config::runtime_chain_key;
pub use runtime_config::set_global_audit_export_config;
#[cfg(feature = "db")]
pub(crate) use runtime_config::split_reserve;
#[cfg(feature = "db")]
pub use scanner::fire_due_audit_exports;
pub use sink::AuditBatch;
pub use sink::AuditSink;
pub use sink::SinkAttempt;
pub use sink::SinkFuture;
pub use status::AuditExportShardStatus;
pub use status::EXPORT_LAG_LOOKBACK_ROWS;
pub use status::delivery_state;
#[cfg(feature = "db")]
pub use status::export_lag_seconds;
#[cfg(feature = "db")]
pub use status::export_status;
#[cfg(feature = "db")]
pub use status::pending_and_lag;
pub use wire::AuditExportRecord;
pub use wire::DEFAULT_EXPORT_BATCH_SIZE;
pub use wire::FIRST_SEQ_HEADER;
pub use wire::LAST_SEQ_HEADER;
pub use wire::MAX_EXPORT_BATCH_SIZE;
pub use wire::SHARD_HEADER;
pub use wire::export_headers;
pub use wire::serialize_batch;
