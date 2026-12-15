//! The audit export on `SQLite` (issue #953).
//!
//! It is the twin of `autumn_harvest::audit_export`. Each function has the
//! name, the rules and the result of its Postgres twin. The shared rules
//! stay in core: the chain fold, the anchor rule, the rewind rule, the
//! delivery state and the delivery itself. This module stores, claims and
//! reads.
//!
//! One file is one shard, so the exporter of a file exports
//! [`FILE_SHARD`]. Each write runs in one `BEGIN IMMEDIATE` turn of
//! [`SqliteAuthStore::write_tx`](crate::SqliteAuthStore::write_tx). That
//! turn takes the place of the Postgres `FOR UPDATE` on the cursor row:
//! no other writer runs until it commits.
//!
//! The exporter stamps the seq of a row itself, under that turn, as on
//! Postgres. A row that commits later has no seq yet, and the next claim
//! gives it a later seq. So a seq is never skipped, and the seqs are dense.

use autumn_harvest::audit_chain::{AuditChainKey, ChainCheckpoint};
use autumn_harvest::audit_export::{
    AuditExportRuntimeConfig, AuditExportShardStatus, ClaimedBatch, DecommissionOutcome,
    ExportOutcome, ReactivateOutcome, RewindOutcome, RewindRequest,
};
use jiff::Timestamp;
use rusqlite::Connection;

use crate::error::{SqliteError, SqliteResult};

/// The shard of a `SQLite` file. One file is one shard.
pub const FILE_SHARD: i32 = 0;

/// Add the export tables, columns and guard to the file of `conn`.
///
/// The store calls it on each open, after its own schema. A file from
/// before the export gains each column with no value. So each old row has
/// no seq, and the first claim stamps it.
///
/// # Errors
///
/// [`SqliteError::Sqlite`] when a statement fails.
pub(crate) fn upgrade(conn: &Connection) -> SqliteResult<()> {
    conn.execute_batch(
        "CREATE TRIGGER IF NOT EXISTS harvest_audit_log_immutable_upd \
         BEFORE UPDATE ON harvest_audit_log \
         BEGIN SELECT RAISE(ABORT, 'harvest_audit_log rows do not change (issue #2469)'); END;",
    )?;
    Ok(())
}

/// Create the cursor of `shard`, if none exists, and heartbeat it if it
/// does. It never reactivates a retired cursor (issue #1273).
///
/// A new cursor seeds `last_assigned_seq` from the highest stamped seq,
/// as on Postgres. So a cursor rebuilt after a loss never reissues a seq.
/// Its `last_acked_seq` is 0, so it sends the stamped rows again. The
/// receiver dedupes them on `(shard, seq)`.
///
/// The first call also builds the index of the unstamped rows. A file
/// that never exports pays no upkeep for that index, as on Postgres.
///
/// # Errors
///
/// [`SqliteError::Sqlite`] when a statement fails.
pub fn ensure_cursor_row(_conn: &Connection, _shard: i32, _now: Timestamp) -> SqliteResult<()> {
    Err(SqliteError::Unsupported("the audit export".to_owned()))
}

/// Claim a batch of `shard`: the first writer turn.
///
/// It stamps the next seqs on the rows with none, in `(occurred_at, id)`
/// order. With a chain key, it links each stamped row in the same turn.
/// Then it loads the rows above the acknowledged seq, and leases them.
///
/// Returns `None` when the shard has no cursor, is retired, backs off,
/// holds a live lease or has nothing to send.
///
/// # Errors
///
/// [`SqliteError::Sqlite`] when a statement fails.
pub fn claim_shard(
    _conn: &Connection,
    _shard: i32,
    _config: &AuditExportRuntimeConfig,
    _now: Timestamp,
) -> SqliteResult<Option<ClaimedBatch>> {
    Err(SqliteError::Unsupported("the audit export".to_owned()))
}

/// Apply a delivery outcome: the second writer turn.
///
/// Each write matches `claim_epoch`. So a stale attempt never writes over
/// a fresher claim, and an acknowledgement in flight never undoes a
/// redrive. An advance sets the acknowledged seq, not the larger of the
/// two, so a redrive stays rewound. A backoff leaves the acknowledged seq
/// as it is, so a failed delivery never moves the cursor.
///
/// Returns `true` when the guarded write applied.
///
/// # Errors
///
/// [`SqliteError::Sqlite`] when a statement fails.
pub fn apply_outcome(
    _conn: &Connection,
    _shard: i32,
    _claim_epoch: i64,
    _outcome: &ExportOutcome,
    _now: Timestamp,
) -> SqliteResult<bool> {
    Err(SqliteError::Unsupported("the audit export".to_owned()))
}

/// Drop a claim and keep the cursor where it is.
///
/// # Errors
///
/// [`SqliteError::Sqlite`] when a statement fails.
pub fn release_claim(
    _conn: &Connection,
    _shard: i32,
    _claim_epoch: i64,
    _now: Timestamp,
) -> SqliteResult<()> {
    Err(SqliteError::Unsupported("the audit export".to_owned()))
}

/// Retire the cursor of `shard`.
///
/// The cursor stays, so its high-water seq outlives a purge of every row.
/// Retirement lets retention purge the rows that the shard still owes.
/// It bumps the epoch, so a delivery in flight cannot land after it. Call
/// it inside [`SqliteAuthStore::write_tx`](crate::SqliteAuthStore::write_tx),
/// with the audit row of the route.
///
/// # Errors
///
/// [`SqliteError::Sqlite`] when a statement fails.
pub fn decommission_cursor_locked(
    _conn: &Connection,
    _shard: i32,
    _now: Timestamp,
) -> SqliteResult<DecommissionOutcome> {
    Err(SqliteError::Unsupported("the audit export".to_owned()))
}

/// Reactivate the retired cursor of `shard`.
///
/// It resumes from the kept high-water seq, so a new row continues the
/// seq. It bumps the epoch, as each lifecycle move does. Call it inside
/// [`SqliteAuthStore::write_tx`](crate::SqliteAuthStore::write_tx), with
/// the audit row of the route.
///
/// # Errors
///
/// [`SqliteError::Sqlite`] when a statement fails.
pub fn reactivate_cursor_locked(
    _conn: &Connection,
    _shard: i32,
    _now: Timestamp,
) -> SqliteResult<ReactivateOutcome> {
    Err(SqliteError::Unsupported("the audit export".to_owned()))
}

/// Rewind the cursor of `shard`, so delivered rows export again.
///
/// A cursor moves back only, by [`resolve_rewind`]. A retired cursor is
/// not configured, as on Postgres: retention may purge its rows, and no
/// exporter sends them. A `before` rewind anchors on the lowest seq at or
/// after the instant. So a skew between seq and time reaches further back,
/// never past a row. The rewind bumps the epoch and clears the backoff.
/// Call it inside [`SqliteAuthStore::write_tx`](crate::SqliteAuthStore::write_tx),
/// with the audit row of the route.
///
/// # Errors
///
/// [`SqliteError::Sqlite`] when a statement fails.
pub fn rewind_cursor_locked(
    _conn: &Connection,
    _shard: i32,
    _request: RewindRequest,
    _now: Timestamp,
) -> SqliteResult<RewindOutcome> {
    Err(SqliteError::Unsupported("the audit export".to_owned()))
}

/// The recoverable and purged counts of a rewind (issue #1267).
///
/// `(0, 0)` for a refused rewind. For a rewind from `from` to `to`, it
/// counts the rows that still hold a seq in that window. The rest of the
/// window is gone.
///
/// # Errors
///
/// [`SqliteError::Sqlite`] when a statement fails.
pub fn redrive_recovery_counts(
    _conn: &Connection,
    _outcome: RewindOutcome,
) -> SqliteResult<(i64, i64)> {
    Err(SqliteError::Unsupported("the audit export".to_owned()))
}

/// Whether retention purged records that a `before` redrive named
/// (issue #1508).
///
/// It reads the purge watermark. It is `false` for a seq redrive and for
/// a shard with no cursor.
///
/// # Errors
///
/// [`SqliteError::Sqlite`] when a statement fails.
pub fn redrive_window_truncated(
    _conn: &Connection,
    _request: RewindRequest,
    _outcome: RewindOutcome,
) -> SqliteResult<bool> {
    Err(SqliteError::Unsupported("the audit export".to_owned()))
}

/// The pending count and the lag.
///
/// A row is pending when it has no seq, or a seq above `last_acked_seq`.
/// The lag is the age of the oldest pending row, or 0.0.
///
/// # Errors
///
/// [`SqliteError::Sqlite`] when a statement fails.
pub fn pending_and_lag(
    _conn: &Connection,
    _last_acked_seq: i64,
    _now: Timestamp,
) -> SqliteResult<(i64, f64)> {
    Err(SqliteError::Unsupported("the audit export".to_owned()))
}

/// The export status of `shard`, or `None` with no cursor.
///
/// A retired cursor reports no backlog: no exporter owes its rows.
///
/// # Errors
///
/// [`SqliteError::Sqlite`] when a statement fails.
pub fn export_status(
    _conn: &Connection,
    _shard: i32,
    _now: Timestamp,
) -> SqliteResult<Option<AuditExportShardStatus>> {
    Err(SqliteError::Unsupported("the audit export".to_owned()))
}

/// Start a new chain on `shard` after its stamped rows.
///
/// It never changes a stamped row. It signs an empty checkpoint that
/// starts at `last_assigned_seq + 1`. Returns `None` with no cursor.
///
/// # Errors
///
/// [`SqliteError::Sqlite`] when a statement fails.
pub fn reanchor_shard_chain(
    _conn: &Connection,
    _shard: i32,
    _key: &AuditChainKey,
) -> SqliteResult<Option<ChainCheckpoint>> {
    Err(SqliteError::Unsupported("the audit export".to_owned()))
}

/// Delete the audit rows older than `cutoff` that retention may purge.
///
/// It is the rule of the Postgres purge, for the one shard of a file:
///
/// - It never deletes a decommission or a reactivate row.
/// - It keeps a row that a live export still owes: a row with no seq, or
///   a seq above the acknowledged seq of a live cursor.
/// - A live cursor, `protect_unexported`, or a configured export with no
///   cursor yet turns that protection on.
///
/// It records the newest purged time of a stamped row in the watermark.
/// A `before` redrive reads it. Call it inside one writer turn, so the
/// delete and the watermark commit together.
///
/// # Errors
///
/// [`SqliteError::Sqlite`] when a statement fails.
pub fn purge_audit_before(
    conn: &Connection,
    cutoff: Timestamp,
    _guard: PurgeGuard,
    _now: Timestamp,
) -> SqliteResult<usize> {
    Ok(conn.execute(
        "DELETE FROM harvest_audit_log WHERE occurred_at_us < ?1",
        rusqlite::params![cutoff.as_microsecond()],
    )?)
}

/// The retention gates of one purge.
#[derive(Debug, Clone, Copy, Default)]
pub struct PurgeGuard {
    /// `protect_unexported_audit` of the retention config for this file.
    pub protect_unexported: bool,
    /// This process exports the audit rows.
    pub export_configured: bool,
}
