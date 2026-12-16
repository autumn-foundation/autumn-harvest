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

use autumn_harvest::audit_chain::{
    AuditChainFold, AuditChainKey, ChainAnchor, ChainCheckpoint, ChainHash, ChainRefusal, GENESIS,
    anchor_from_checkpoint, from_bytes, to_hex,
};
use autumn_harvest::audit_export::{
    AuditExportRecord, AuditExportRuntimeConfig, AuditExportShardStatus, ClaimedBatch,
    DecommissionOutcome, ExportOutcome, MAX_EXPORT_BATCH_SIZE, OP_AUDIT_EXPORT_DECOMMISSION,
    OP_AUDIT_EXPORT_REACTIVATE, ReactivateOutcome, RewindOutcome, RewindRequest, delivery_state,
    resolve_rewind,
};
use jiff::{SignedDuration, Timestamp};
use rusqlite::{Connection, OptionalExtension as _, Row, params};
use uuid::Uuid;

use crate::error::{SqliteError, SqliteResult};

/// The shard of a `SQLite` file. One file is one shard.
pub const FILE_SHARD: i32 = 0;

/// The tables of the export. The store applies them on each open.
///
/// The cursor and the watermark have the columns of their Postgres twins.
/// Each time is in epoch microseconds.
const EXPORT_SCHEMA: &str = r"
CREATE TABLE IF NOT EXISTS harvest_audit_export_cursor (
    shard_id             INTEGER PRIMARY KEY,
    last_assigned_seq    INTEGER NOT NULL DEFAULT 0,
    last_acked_seq       INTEGER NOT NULL DEFAULT 0,
    claim_epoch          INTEGER NOT NULL DEFAULT 0,
    lease_until_us       INTEGER,
    next_attempt_at_us   INTEGER NOT NULL,
    consecutive_failures INTEGER NOT NULL DEFAULT 0,
    last_status          INTEGER,
    last_error           TEXT,
    last_delivered_at_us INTEGER,
    updated_at_us        INTEGER NOT NULL,
    retired_at_us        INTEGER,
    chain_head           BLOB,
    chain_start_seq      INTEGER,
    chain_head_seq       INTEGER,
    chain_newest_at_us   INTEGER,
    chain_mac            BLOB,
    CHECK (last_acked_seq >= 0 AND last_assigned_seq >= 0 AND consecutive_failures >= 0),
    CHECK (last_acked_seq <= last_assigned_seq)
);
CREATE TABLE IF NOT EXISTS harvest_audit_purge_watermark (
    singleton                 INTEGER PRIMARY KEY CHECK (singleton = 1),
    max_purged_occurred_at_us INTEGER NOT NULL,
    purged_records            INTEGER NOT NULL CHECK (purged_records >= 0),
    updated_at_us             INTEGER NOT NULL
);
";

/// The export columns of `harvest_audit_log`, added to an older file.
const LOG_COLUMNS: [(&str, &str); 5] = [
    ("export_seq", "INTEGER"),
    ("chain_prev", "BLOB"),
    ("chain_newest_before_us", "INTEGER"),
    ("chain_hash", "BLOB"),
    ("chain_shard", "INTEGER"),
];

/// The guard of `harvest_audit_log`, and the index of the batch read.
///
/// A row never changes, except for one stamp. The stamp sets the seq and
/// the chain columns of a row with no seq, and changes no other column.
/// So the exporter can stamp a row once, and nothing can restamp or edit
/// it. The guard of an older file refused each `UPDATE`, so the upgrade
/// drops it.
const LOG_GUARD: &str = r"
DROP TRIGGER IF EXISTS harvest_audit_log_immutable_upd;
CREATE TRIGGER IF NOT EXISTS harvest_audit_log_stamp_once_upd
    BEFORE UPDATE ON harvest_audit_log
    WHEN NOT (
        OLD.export_seq IS NULL AND NEW.export_seq IS NOT NULL
        AND OLD.chain_prev IS NULL AND OLD.chain_newest_before_us IS NULL
        AND OLD.chain_hash IS NULL AND OLD.chain_shard IS NULL
        AND NEW.id IS OLD.id AND NEW.occurred_at_us IS OLD.occurred_at_us
        AND NEW.actor IS OLD.actor AND NEW.operation IS OLD.operation
        AND NEW.target_type IS OLD.target_type AND NEW.target_id IS OLD.target_id
        AND NEW.route_or_command IS OLD.route_or_command
        AND NEW.request_id IS OLD.request_id
        AND NEW.idempotency_key IS OLD.idempotency_key
        AND NEW.status IS OLD.status AND NEW.error_summary IS OLD.error_summary
        AND NEW.shard_id IS OLD.shard_id AND NEW.source IS OLD.source
    )
BEGIN
    SELECT RAISE(ABORT, 'harvest_audit_log rows do not change, except one export stamp');
END;
CREATE INDEX IF NOT EXISTS harvest_audit_log_export_seq_idx
    ON harvest_audit_log (export_seq, occurred_at_us)
    WHERE export_seq IS NOT NULL;
";

/// The columns of one export row, in the order [`read_row`] reads them.
const ROW_COLUMNS: &str = "id, occurred_at_us, actor, operation, target_type, target_id, \
                           route_or_command, request_id, idempotency_key, status, \
                           error_summary, shard_id, source, export_seq, chain_prev, \
                           chain_newest_before_us, chain_hash, chain_shard";

/// The columns of one cursor, in the order [`read_cursor`] reads them.
const CURSOR_COLUMNS: &str = "shard_id, last_assigned_seq, last_acked_seq, claim_epoch, \
                              lease_until_us, next_attempt_at_us, consecutive_failures, \
                              last_status, last_error, last_delivered_at_us, retired_at_us, \
                              chain_head, chain_start_seq, chain_head_seq, \
                              chain_newest_at_us, chain_mac";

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
    conn.execute_batch(EXPORT_SCHEMA)?;
    for (column, ddl) in LOG_COLUMNS {
        crate::schema::add_column_if_absent(
            conn,
            "harvest_audit_log",
            column,
            &format!("ALTER TABLE harvest_audit_log ADD COLUMN {column} {ddl}"),
        )?;
    }
    conn.execute_batch(LOG_GUARD)?;
    Ok(())
}

/// One stored cursor.
#[derive(Debug, Clone)]
struct Cursor {
    shard_id: i32,
    last_assigned_seq: i64,
    last_acked_seq: i64,
    claim_epoch: i64,
    lease_until: Option<Timestamp>,
    next_attempt_at: Timestamp,
    consecutive_failures: i32,
    last_status: Option<i32>,
    last_error: Option<String>,
    last_delivered_at: Option<Timestamp>,
    retired_at: Option<Timestamp>,
    chain_head: Option<Vec<u8>>,
    chain_start_seq: Option<i64>,
    chain_head_seq: Option<i64>,
    chain_newest_at: Option<Timestamp>,
    chain_mac: Option<Vec<u8>>,
}

impl Cursor {
    /// The checkpoint and its stored MAC, when every column is set.
    fn stored_checkpoint(&self) -> Option<(ChainCheckpoint, ChainHash)> {
        Some((
            ChainCheckpoint {
                start_seq: self.chain_start_seq?,
                head_seq: self.chain_head_seq?,
                head: self.chain_head.as_deref().and_then(from_bytes)?,
                newest_at: self.chain_newest_at?,
            },
            self.chain_mac.as_deref().and_then(from_bytes)?,
        ))
    }

    /// `true` when any checkpoint column is set.
    const fn has_checkpoint_column(&self) -> bool {
        self.chain_head.is_some()
            || self.chain_start_seq.is_some()
            || self.chain_head_seq.is_some()
            || self.chain_newest_at.is_some()
            || self.chain_mac.is_some()
    }
}

/// A stored time. A value past the jiff range clamps to its end.
fn at_us(micros: i64) -> Timestamp {
    autumn_harvest::time::from_microsecond_clamped(micros)
}

fn read_cursor(conn: &Connection, shard: i32) -> SqliteResult<Option<Cursor>> {
    let cursor = conn
        .query_row(
            &format!(
                "SELECT {CURSOR_COLUMNS} FROM harvest_audit_export_cursor WHERE shard_id = ?1"
            ),
            params![shard],
            |row| {
                Ok(Cursor {
                    shard_id: row.get(0)?,
                    last_assigned_seq: row.get(1)?,
                    last_acked_seq: row.get(2)?,
                    claim_epoch: row.get(3)?,
                    lease_until: row.get::<_, Option<i64>>(4)?.map(at_us),
                    next_attempt_at: at_us(row.get(5)?),
                    consecutive_failures: row.get(6)?,
                    last_status: row.get(7)?,
                    last_error: row.get(8)?,
                    last_delivered_at: row.get::<_, Option<i64>>(9)?.map(at_us),
                    retired_at: row.get::<_, Option<i64>>(10)?.map(at_us),
                    chain_head: row.get(11)?,
                    chain_start_seq: row.get(12)?,
                    chain_head_seq: row.get(13)?,
                    chain_newest_at: row.get::<_, Option<i64>>(14)?.map(at_us),
                    chain_mac: row.get(15)?,
                })
            },
        )
        .optional()?;
    Ok(cursor)
}

/// One stored export row.
struct ExportRow {
    record: AuditExportRecord,
    chain_prev: Option<Vec<u8>>,
    chain_newest_before: Option<Timestamp>,
    chain_hash: Option<Vec<u8>>,
    chain_shard: Option<i32>,
}

/// One row of [`ROW_COLUMNS`]. `shard` is the source shard of the record.
/// A row with no seq reads with seq 0.
fn read_row(row: &Row<'_>, shard: i32) -> rusqlite::Result<SqliteResult<ExportRow>> {
    let raw_id: String = row.get(0)?;
    let Ok(id) = Uuid::parse_str(&raw_id) else {
        return Ok(Err(SqliteError::Corrupt(format!(
            "a stored audit id {raw_id:?}"
        ))));
    };
    Ok(Ok(ExportRow {
        record: AuditExportRecord {
            shard,
            seq: row.get::<_, Option<i64>>(13)?.unwrap_or(0),
            id,
            shard_id: row.get(11)?,
            occurred_at: at_us(row.get(1)?),
            actor: row.get(2)?,
            operation: row.get(3)?,
            target_type: row.get(4)?,
            target_id: row.get(5)?,
            route_or_command: row.get(6)?,
            request_id: row.get(7)?,
            idempotency_key: row.get(8)?,
            status: row.get(9)?,
            error_summary: row.get(10)?,
            source: row.get(12)?,
            chain_prev: None,
            chain_newest_before: None,
            chain_hash: None,
        },
        chain_prev: row.get(14)?,
        chain_newest_before: row.get::<_, Option<i64>>(15)?.map(at_us),
        chain_hash: row.get(16)?,
        chain_shard: row.get(17)?,
    }))
}

impl ExportRow {
    /// The record as the sink receives it.
    ///
    /// A row carries its links only when the exporter of `shard` made
    /// them, as `AuditExportRecord::from_row` does on Postgres.
    fn into_record(self) -> AuditExportRecord {
        let own = self.chain_shard == Some(self.record.shard);
        let hex = |bytes: Option<Vec<u8>>| {
            bytes
                .filter(|_| own)
                .as_deref()
                .and_then(from_bytes)
                .map(|hash| to_hex(&hash))
        };
        AuditExportRecord {
            chain_prev: hex(self.chain_prev),
            chain_newest_before: self.chain_newest_before.filter(|_| own),
            chain_hash: hex(self.chain_hash),
            ..self.record
        }
    }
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
pub fn ensure_cursor_row(conn: &Connection, shard: i32, now: Timestamp) -> SqliteResult<()> {
    conn.execute_batch(
        "CREATE INDEX IF NOT EXISTS harvest_audit_log_unexported_idx \
         ON harvest_audit_log (occurred_at_us, id) WHERE export_seq IS NULL",
    )?;
    conn.execute(SEED_CURSOR_SQL, params![shard, now.as_microsecond()])?;
    Ok(())
}

/// The upsert of [`ensure_cursor_row`]. `?1` is the shard, `?2` is now.
///
/// The exporter runs it in each writer turn, so it must not read the whole
/// log. The filter `export_seq IS NOT NULL` lets `MAX` read one entry of
/// `harvest_audit_log_export_seq_idx`. `MAX` skips a row with no seq, so
/// the filter does not change the result. SQLite also needs a `WHERE`
/// clause to parse an upsert after a `SELECT`.
const SEED_CURSOR_SQL: &str = "INSERT INTO harvest_audit_export_cursor \
       (shard_id, last_assigned_seq, next_attempt_at_us, updated_at_us) \
     SELECT ?1, COALESCE(MAX(export_seq), 0), ?2, ?2 FROM harvest_audit_log \
     WHERE export_seq IS NOT NULL \
     ON CONFLICT (shard_id) DO UPDATE SET updated_at_us = excluded.updated_at_us \
     WHERE harvest_audit_export_cursor.retired_at_us IS NULL";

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
    conn: &Connection,
    shard: i32,
    config: &AuditExportRuntimeConfig,
    now: Timestamp,
) -> SqliteResult<Option<ClaimedBatch>> {
    let batch_size = config.batch_size.clamp(1, MAX_EXPORT_BATCH_SIZE);
    let lease =
        SignedDuration::try_from(config.lease).unwrap_or_else(|_| SignedDuration::from_secs(60));
    let lease_until = now.checked_add(lease).unwrap_or(Timestamp::MAX);

    let Some(cursor) = read_cursor(conn, shard)? else {
        return Ok(None);
    };
    // A retired cursor is inert. A shard that backs off, or that a live
    // lease holds, is not due.
    if cursor.retired_at.is_some()
        || cursor.next_attempt_at > now
        || cursor.lease_until.is_some_and(|until| until > now)
    {
        return Ok(None);
    }

    let (last_assigned_seq, checkpoint) =
        stamp_unexported(conn, &cursor, batch_size, config.chain_key.as_ref())?;

    // Everything above the cursor, not merely what was just stamped. A
    // retry and a redrive both send stamped rows again, with the same
    // bytes.
    let mut stmt = conn.prepare_cached(&claimed_rows_sql())?;
    let records = stmt
        .query_map(params![cursor.last_acked_seq, batch_size], |row| {
            read_row(row, shard)
        })?
        .map(|row| row?.map(ExportRow::into_record))
        .collect::<Result<Vec<_>, _>>()?;

    if last_assigned_seq != cursor.last_assigned_seq {
        conn.execute(
            "UPDATE harvest_audit_export_cursor \
             SET last_assigned_seq = ?2, updated_at_us = ?3 WHERE shard_id = ?1",
            params![shard, last_assigned_seq, now.as_microsecond()],
        )?;
        if let Some((checkpoint, key)) = checkpoint {
            write_checkpoint(conn, shard, &checkpoint, key)?;
        }
    }

    if records.is_empty() {
        return Ok(None);
    }

    let claim_epoch = cursor.claim_epoch + 1;
    conn.execute(
        "UPDATE harvest_audit_export_cursor \
         SET claim_epoch = ?2, lease_until_us = ?3, updated_at_us = ?4 WHERE shard_id = ?1",
        params![
            shard,
            claim_epoch,
            lease_until.as_microsecond(),
            now.as_microsecond()
        ],
    )?;
    Ok(Some(ClaimedBatch {
        shard,
        claim_epoch,
        consecutive_failures: cursor.consecutive_failures,
        records,
        lease_until,
    }))
}

/// The read of the stamped rows above the acknowledged seq `?1`, at most
/// `?2` rows. It reads `harvest_audit_log_export_seq_idx`.
fn claimed_rows_sql() -> String {
    format!(
        "SELECT {ROW_COLUMNS} FROM harvest_audit_log \
         WHERE export_seq > ?1 ORDER BY export_seq LIMIT ?2"
    )
}

/// The read of at most `?1` rows with no seq, oldest first. It reads
/// `harvest_audit_log_unexported_idx`.
fn unstamped_rows_sql() -> String {
    format!(
        "SELECT {ROW_COLUMNS} FROM harvest_audit_log \
         WHERE export_seq IS NULL ORDER BY occurred_at_us, id LIMIT ?1"
    )
}

/// Stamp up to `batch_size` rows with no seq, and link them under `key`.
///
/// Returns the new high-water seq, and the checkpoint to write with its
/// key when the chain moved. A refused anchor leaves the new rows
/// unchained, as on Postgres.
fn stamp_unexported<'k>(
    conn: &Connection,
    cursor: &Cursor,
    batch_size: i64,
    key: Option<&'k AuditChainKey>,
) -> SqliteResult<(i64, Option<(ChainCheckpoint, &'k AuditChainKey)>)> {
    let shard = cursor.shard_id;
    let mut stmt = conn.prepare_cached(&unstamped_rows_sql())?;
    let fresh = stmt
        .query_map(params![batch_size], |row| read_row(row, shard))?
        .map(|row| row?)
        .collect::<Result<Vec<_>, _>>()?;
    if fresh.is_empty() {
        return Ok((cursor.last_assigned_seq, None));
    }

    let mut fold = match key {
        Some(key) => match chain_anchor(conn, cursor, key)? {
            Ok(anchor) => Some((AuditChainFold::new(key.secret(), &anchor), key)),
            Err(ChainRefusal::Checkpoint) => {
                tracing::error!(
                    shard,
                    "the audit chain checkpoint is missing or does not verify; new rows stay \
                     unchained until an operator calls reanchor_shard_chain"
                );
                None
            }
            Err(ChainRefusal::SharedDatabase) => {
                tracing::error!(
                    shard,
                    "the audit chain is off: another shard's live export cursor shares this \
                     file, so the two share the export_seq space"
                );
                None
            }
        },
        None => None,
    };

    let mut seq = cursor.last_assigned_seq;
    for row in fresh {
        seq += 1;
        let record = AuditExportRecord { seq, ..row.record };
        let id = record.id.to_string();
        match fold.as_mut() {
            Some((fold, _)) => {
                let link = fold.push(&record);
                conn.execute(
                    "UPDATE harvest_audit_log SET export_seq = ?2, chain_prev = ?3, \
                       chain_newest_before_us = ?4, chain_hash = ?5, chain_shard = ?6 \
                     WHERE id = ?1 AND export_seq IS NULL",
                    params![
                        id,
                        seq,
                        link.prev.to_vec(),
                        link.newest_before.map(Timestamp::as_microsecond),
                        link.hash.to_vec(),
                        shard
                    ],
                )?;
            }
            None => {
                conn.execute(
                    "UPDATE harvest_audit_log SET export_seq = ?2 \
                     WHERE id = ?1 AND export_seq IS NULL",
                    params![id, seq],
                )?;
            }
        }
    }
    let checkpoint = fold.and_then(|(fold, key)| fold.checkpoint().map(|c| (c, key)));
    Ok((seq, checkpoint))
}

/// The anchor for the next stamp on `cursor`, or the refusal.
///
/// It is the rule of the Postgres `chain_anchor`. It extends a checkpoint
/// that `key` accepts. It starts a new chain only when the cursor has no
/// checkpoint and no row is chained.
fn chain_anchor(
    conn: &Connection,
    cursor: &Cursor,
    key: &AuditChainKey,
) -> SqliteResult<Result<ChainAnchor, ChainRefusal>> {
    let other_live: bool = conn.query_row(
        "SELECT EXISTS (SELECT 1 FROM harvest_audit_export_cursor \
                        WHERE shard_id <> ?1 AND retired_at_us IS NULL)",
        params![cursor.shard_id],
        |row| row.get(0),
    )?;
    if other_live {
        return Ok(Err(ChainRefusal::SharedDatabase));
    }
    if let Some((checkpoint, mac)) = cursor.stored_checkpoint() {
        return Ok(anchor_from_checkpoint(
            key,
            cursor.shard_id,
            cursor.last_assigned_seq,
            &checkpoint,
            &mac,
        ));
    }
    let any_chained: bool = conn.query_row(
        "SELECT EXISTS (SELECT 1 FROM harvest_audit_log \
                        WHERE chain_hash IS NOT NULL AND export_seq <= ?1)",
        params![cursor.last_assigned_seq],
        |row| row.get(0),
    )?;
    if cursor.has_checkpoint_column() || any_chained {
        return Ok(Err(ChainRefusal::Checkpoint));
    }
    Ok(Ok(ChainAnchor::default()))
}

/// Write `checkpoint` and its MAC under the active key to the cursor.
fn write_checkpoint(
    conn: &Connection,
    shard: i32,
    checkpoint: &ChainCheckpoint,
    key: &AuditChainKey,
) -> SqliteResult<()> {
    let mac = checkpoint.mac(key.secret(), shard);
    conn.execute(
        "UPDATE harvest_audit_export_cursor SET chain_start_seq = ?2, chain_head_seq = ?3, \
           chain_head = ?4, chain_newest_at_us = ?5, chain_mac = ?6 WHERE shard_id = ?1",
        params![
            shard,
            checkpoint.start_seq,
            checkpoint.head_seq,
            checkpoint.head.to_vec(),
            checkpoint.newest_at.as_microsecond(),
            mac.to_vec()
        ],
    )?;
    Ok(())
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
    conn: &Connection,
    shard: i32,
    claim_epoch: i64,
    outcome: &ExportOutcome,
    now: Timestamp,
) -> SqliteResult<bool> {
    let now_us = now.as_microsecond();
    let updated = match outcome {
        ExportOutcome::Advance {
            through_seq,
            status,
        } => conn.execute(
            "UPDATE harvest_audit_export_cursor \
             SET last_acked_seq = ?3, lease_until_us = NULL, next_attempt_at_us = ?4, \
                 consecutive_failures = 0, last_status = ?5, last_error = NULL, \
                 last_delivered_at_us = ?4, updated_at_us = ?4 \
             WHERE shard_id = ?1 AND claim_epoch = ?2",
            params![shard, claim_epoch, through_seq, now_us, i32::from(*status)],
        )?,
        ExportOutcome::Backoff {
            next_attempt_at,
            last_status,
            last_error,
            consecutive_failures,
        } => conn.execute(
            "UPDATE harvest_audit_export_cursor \
             SET lease_until_us = NULL, next_attempt_at_us = ?3, consecutive_failures = ?4, \
                 last_status = ?5, last_error = ?6, updated_at_us = ?7 \
             WHERE shard_id = ?1 AND claim_epoch = ?2",
            params![
                shard,
                claim_epoch,
                next_attempt_at.as_microsecond(),
                consecutive_failures,
                last_status.map(i32::from),
                last_error,
                now_us
            ],
        )?,
    };
    Ok(updated > 0)
}

/// Drop a claim and keep the cursor where it is.
///
/// # Errors
///
/// [`SqliteError::Sqlite`] when a statement fails.
pub fn release_claim(
    conn: &Connection,
    shard: i32,
    claim_epoch: i64,
    now: Timestamp,
) -> SqliteResult<()> {
    conn.execute(
        "UPDATE harvest_audit_export_cursor SET lease_until_us = NULL, updated_at_us = ?3 \
         WHERE shard_id = ?1 AND claim_epoch = ?2",
        params![shard, claim_epoch, now.as_microsecond()],
    )?;
    Ok(())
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
    conn: &Connection,
    shard: i32,
    now: Timestamp,
) -> SqliteResult<DecommissionOutcome> {
    let Some(cursor) = read_cursor(conn, shard)? else {
        return Ok(DecommissionOutcome::NotConfigured);
    };
    if cursor.retired_at.is_some() {
        return Ok(DecommissionOutcome::AlreadyRetired);
    }
    conn.execute(
        "UPDATE harvest_audit_export_cursor \
         SET retired_at_us = ?2, updated_at_us = ?2, claim_epoch = ?3, lease_until_us = NULL \
         WHERE shard_id = ?1",
        params![shard, now.as_microsecond(), cursor.claim_epoch + 1],
    )?;
    Ok(DecommissionOutcome::Retired)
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
    conn: &Connection,
    shard: i32,
    now: Timestamp,
) -> SqliteResult<ReactivateOutcome> {
    let Some(cursor) = read_cursor(conn, shard)? else {
        return Ok(ReactivateOutcome::NotConfigured);
    };
    if cursor.retired_at.is_none() {
        return Ok(ReactivateOutcome::AlreadyActive);
    }
    conn.execute(
        "UPDATE harvest_audit_export_cursor \
         SET retired_at_us = NULL, updated_at_us = ?2, claim_epoch = ?3 WHERE shard_id = ?1",
        params![shard, now.as_microsecond(), cursor.claim_epoch + 1],
    )?;
    Ok(ReactivateOutcome::Reactivated)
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
    conn: &Connection,
    shard: i32,
    request: RewindRequest,
    now: Timestamp,
) -> SqliteResult<RewindOutcome> {
    let Some(cursor) = read_cursor(conn, shard)?.filter(|c| c.retired_at.is_none()) else {
        return Ok(RewindOutcome::NotConfigured);
    };
    let requested = match request {
        RewindRequest::Seq(seq) => seq,
        RewindRequest::Before(instant) => {
            let lowest: Option<i64> = conn.query_row(
                "SELECT MIN(export_seq) FROM harvest_audit_log \
                 WHERE occurred_at_us >= ?1 AND export_seq IS NOT NULL",
                params![instant.as_microsecond()],
                |row| row.get(0),
            )?;
            lowest.map_or(cursor.last_acked_seq, |seq| seq.saturating_sub(1))
        }
    };
    let outcome = resolve_rewind(cursor.last_acked_seq, requested);
    if let RewindOutcome::Rewound { to, .. } = outcome {
        conn.execute(
            "UPDATE harvest_audit_export_cursor \
             SET last_acked_seq = ?2, claim_epoch = ?3, lease_until_us = NULL, \
                 next_attempt_at_us = ?4, consecutive_failures = 0, last_error = NULL, \
                 updated_at_us = ?4 \
             WHERE shard_id = ?1",
            params![shard, to, cursor.claim_epoch + 1, now.as_microsecond()],
        )?;
    }
    Ok(outcome)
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
    conn: &Connection,
    outcome: RewindOutcome,
) -> SqliteResult<(i64, i64)> {
    let RewindOutcome::Rewound { from, to } = outcome else {
        return Ok((0, 0));
    };
    let recoverable: i64 = conn.query_row(
        "SELECT COUNT(*) FROM harvest_audit_log WHERE export_seq > ?1 AND export_seq <= ?2",
        params![to, from],
        |row| row.get(0),
    )?;
    Ok((recoverable, (from - to - recoverable).max(0)))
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
    conn: &Connection,
    request: RewindRequest,
    outcome: RewindOutcome,
) -> SqliteResult<bool> {
    let RewindRequest::Before(instant) = request else {
        return Ok(false);
    };
    if matches!(outcome, RewindOutcome::NotConfigured) {
        return Ok(false);
    }
    let truncated: bool = conn.query_row(
        "SELECT EXISTS (SELECT 1 FROM harvest_audit_purge_watermark \
                        WHERE max_purged_occurred_at_us >= ?1)",
        params![instant.as_microsecond()],
        |row| row.get(0),
    )?;
    Ok(truncated)
}

/// The age in seconds from `oldest` to `now`, or 0.0.
#[allow(clippy::cast_precision_loss)] // millisecond lag never approaches 2^53
fn lag_seconds(oldest: Option<Timestamp>, now: Timestamp) -> f64 {
    oldest.map_or(0.0, |oldest| {
        let secs = autumn_harvest::time::num_milliseconds(now - oldest) as f64 / 1000.0;
        if secs.is_finite() && secs > 0.0 {
            secs
        } else {
            0.0
        }
    })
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
    conn: &Connection,
    last_acked_seq: i64,
    now: Timestamp,
) -> SqliteResult<(i64, f64)> {
    let (pending, oldest): (i64, Option<i64>) = conn.query_row(
        "SELECT COUNT(*), MIN(occurred_at_us) FROM harvest_audit_log \
         WHERE export_seq IS NULL OR export_seq > ?1",
        params![last_acked_seq],
        |row| Ok((row.get(0)?, row.get(1)?)),
    )?;
    Ok((pending, lag_seconds(oldest.map(at_us), now)))
}

/// The export status of `shard`, or `None` with no cursor.
///
/// A retired cursor reports no backlog: no exporter owes its rows.
///
/// # Errors
///
/// [`SqliteError::Sqlite`] when a statement fails.
pub fn export_status(
    conn: &Connection,
    shard: i32,
    now: Timestamp,
) -> SqliteResult<Option<AuditExportShardStatus>> {
    let Some(cursor) = read_cursor(conn, shard)? else {
        return Ok(None);
    };
    let (pending_records, lag_seconds) = if cursor.retired_at.is_some() {
        (0, 0.0)
    } else {
        pending_and_lag(conn, cursor.last_acked_seq, now)?
    };
    Ok(Some(AuditExportShardStatus {
        shard,
        cursor_seq: cursor.last_acked_seq,
        last_assigned_seq: cursor.last_assigned_seq,
        pending_records,
        lag_seconds,
        delivery_state: delivery_state(
            cursor.lease_until,
            cursor.consecutive_failures,
            cursor.next_attempt_at,
            now,
            cursor.retired_at,
        )
        .to_owned(),
        consecutive_failures: cursor.consecutive_failures,
        last_status: cursor.last_status,
        last_error: cursor.last_error,
        last_delivered_at: cursor.last_delivered_at,
        next_attempt_at: cursor.next_attempt_at,
    }))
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
    conn: &Connection,
    shard: i32,
    key: &AuditChainKey,
) -> SqliteResult<Option<ChainCheckpoint>> {
    let Some(cursor) = read_cursor(conn, shard)? else {
        return Ok(None);
    };
    // No row in the new chain yet. The head is the genesis link, one
    // before the start. The newest time is now, a safe upper bound.
    let checkpoint = ChainCheckpoint {
        start_seq: cursor.last_assigned_seq + 1,
        head_seq: cursor.last_assigned_seq,
        head: GENESIS,
        newest_at: Timestamp::now(),
    };
    write_checkpoint(conn, shard, &checkpoint, key)?;
    Ok(Some(checkpoint))
}

/// The retention gates of one purge.
#[derive(Debug, Clone, Copy, Default)]
pub struct PurgeGuard {
    /// `protect_unexported_audit` of the retention config for this file.
    pub protect_unexported: bool,
    /// This process exports the audit rows.
    pub export_configured: bool,
}

/// Delete the audit rows older than `cutoff` that retention may purge.
///
/// It is the rule of the Postgres purge, for the one shard of a file:
///
/// - It never deletes a decommission or a reactivate row.
/// - It keeps each row that a live export still owes. Such a row has no
///   seq, or a seq above the acknowledged seq of a live cursor.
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
    guard: PurgeGuard,
    now: Timestamp,
) -> SqliteResult<usize> {
    let mut stmt = conn.prepare_cached(
        "DELETE FROM harvest_audit_log \
         WHERE occurred_at_us < ?1 \
           AND operation NOT IN (?2, ?3) \
           AND NOT ( \
                 ( \
                   EXISTS (SELECT 1 FROM harvest_audit_export_cursor WHERE retired_at_us IS NULL) \
                   OR ?4 \
                   OR (?5 AND NOT EXISTS ( \
                        SELECT 1 FROM harvest_audit_export_cursor WHERE shard_id = ?6)) \
                 ) \
                 AND ( \
                   export_seq IS NULL \
                   OR NOT EXISTS (SELECT 1 FROM harvest_audit_export_cursor WHERE shard_id = ?6) \
                   OR EXISTS ( \
                        SELECT 1 FROM harvest_audit_export_cursor c \
                        WHERE harvest_audit_log.export_seq > c.last_acked_seq \
                          AND (c.retired_at_us IS NULL OR (c.shard_id = ?6 AND ?4)) \
                   ) \
                 ) \
           ) \
         RETURNING occurred_at_us, export_seq",
    )?;
    let deleted = stmt
        .query_map(
            params![
                cutoff.as_microsecond(),
                OP_AUDIT_EXPORT_DECOMMISSION,
                OP_AUDIT_EXPORT_REACTIVATE,
                guard.protect_unexported,
                guard.export_configured,
                FILE_SHARD
            ],
            |row| Ok((row.get::<_, i64>(0)?, row.get::<_, Option<i64>>(1)?)),
        )?
        .collect::<Result<Vec<_>, _>>()?;
    let stamped = deleted.iter().filter(|(_, seq)| seq.is_some());
    let newest = stamped.clone().map(|(at, _)| *at).max();
    if let Some(newest) = newest {
        let count = i64::try_from(stamped.count()).unwrap_or(i64::MAX);
        conn.execute(
            "INSERT INTO harvest_audit_purge_watermark \
               (singleton, max_purged_occurred_at_us, purged_records, updated_at_us) \
             VALUES (1, ?1, ?2, ?3) \
             ON CONFLICT (singleton) DO UPDATE SET \
               max_purged_occurred_at_us = \
                 MAX(max_purged_occurred_at_us, excluded.max_purged_occurred_at_us), \
               purged_records = purged_records + excluded.purged_records, \
               updated_at_us = excluded.updated_at_us",
            params![newest, count, now.as_microsecond()],
        )?;
    }
    Ok(deleted.len())
}

#[cfg(test)]
mod tests {
    use jiff::Timestamp;
    use rusqlite::{Connection, params};

    use super::{
        FILE_SHARD, SEED_CURSOR_SQL, claimed_rows_sql, ensure_cursor_row, read_cursor,
        unstamped_rows_sql,
    };
    use crate::SqliteAuthStore;
    use crate::error::SqliteResult;

    /// The time `micros` after the epoch.
    fn at(micros: i64) -> Timestamp {
        Timestamp::from_microsecond(micros).expect("a time")
    }

    /// Add one audit row with `seq`, or with no seq.
    fn add_row(conn: &Connection, id: &str, seq: Option<i64>) -> SqliteResult<()> {
        conn.execute(
            "INSERT INTO harvest_audit_log \
               (id, occurred_at_us, actor, operation, target_type, route_or_command, \
                status, source, export_seq) \
             VALUES (?1, 1, 'ops', 'workflow.cancel', 'workflow', 'POST /x', \
                     'succeeded', 'api', ?2)",
            params![id, seq],
        )?;
        Ok(())
    }

    /// The detail column of each step in the plan of `sql`.
    ///
    /// Each parameter of `sql` binds 1.
    fn plan(conn: &Connection, sql: &str) -> SqliteResult<Vec<String>> {
        let mut stmt = conn.prepare(&format!("EXPLAIN QUERY PLAN {sql}"))?;
        let ones = vec![1_i64; stmt.parameter_count()];
        let steps = stmt
            .query_map(rusqlite::params_from_iter(ones), |row| {
                row.get::<_, String>(3)
            })?
            .collect::<Result<Vec<_>, _>>()?;
        Ok(steps)
    }

    /// The plan of `sql` on a store with a cursor, so with each index.
    fn plan_on_store(sql: &str) -> Vec<String> {
        let store = SqliteAuthStore::open_in_memory().expect("open");
        store
            .write_tx(|conn| {
                ensure_cursor_row(conn, FILE_SHARD, at(1))?;
                plan(conn, sql)
            })
            .expect("plan")
    }

    /// Assert that each step of `steps` on the log reads `index`.
    ///
    /// SQLite reports a full read for `MAX` as a bare `SEARCH`, not as a
    /// `SCAN`. So each step on the log must name the index.
    fn assert_each_log_step_reads(steps: &[String], index: &str) {
        let log_steps: Vec<_> = steps
            .iter()
            .filter(|step| step.contains("harvest_audit_log"))
            .collect();
        assert!(
            !log_steps.is_empty() && log_steps.iter().all(|step| step.contains(index)),
            "each step on the log must read {index}: {steps:?}"
        );
    }

    /// The seed reads the highest seq from the partial seq index.
    ///
    /// The exporter runs the seed in each writer turn. A scan of the whole
    /// log there holds the write lock for each row of a large log.
    #[test]
    fn the_cursor_seed_reads_the_highest_seq_through_the_partial_index() {
        let steps = plan_on_store(SEED_CURSOR_SQL);
        assert_each_log_step_reads(&steps, "harvest_audit_log_export_seq_idx");
        assert!(
            !steps
                .iter()
                .any(|step| step.contains("SCAN harvest_audit_log")),
            "the seed must not scan the log: {steps:?}"
        );
    }

    /// The claim reads the rows above the cursor from the seq index.
    #[test]
    fn the_claim_reads_the_rows_above_the_cursor_through_the_seq_index() {
        let steps = plan_on_store(&claimed_rows_sql());
        assert_each_log_step_reads(&steps, "harvest_audit_log_export_seq_idx");
    }

    /// The stamp reads the oldest rows with no seq from their own index.
    ///
    /// The index holds only rows with no seq, and the read stops at the
    /// batch size. So it never reads a stamped row.
    #[test]
    fn the_stamp_reads_the_unstamped_rows_through_their_own_index() {
        let steps = plan_on_store(&unstamped_rows_sql());
        assert_each_log_step_reads(&steps, "harvest_audit_log_unexported_idx");
    }

    /// A new cursor seeds from the highest stamped seq, or from 0.
    #[test]
    fn a_new_cursor_seeds_from_the_highest_stamped_seq() {
        let store = SqliteAuthStore::open_in_memory().expect("open");
        let empty = store
            .write_tx(|conn| {
                add_row(conn, "a", None)?;
                ensure_cursor_row(conn, FILE_SHARD, at(1))?;
                read_cursor(conn, FILE_SHARD)
            })
            .expect("seed")
            .expect("a cursor");
        assert_eq!(empty.last_assigned_seq, 0);

        let seeded = store
            .write_tx(|conn| {
                add_row(conn, "b", Some(7))?;
                add_row(conn, "c", Some(3))?;
                conn.execute("DELETE FROM harvest_audit_export_cursor", [])?;
                ensure_cursor_row(conn, FILE_SHARD, at(2))?;
                read_cursor(conn, FILE_SHARD)
            })
            .expect("seed")
            .expect("a cursor");
        assert_eq!(seeded.last_assigned_seq, 7);
        assert_eq!(seeded.last_acked_seq, 0);
    }

    /// An existing cursor takes a heartbeat and keeps its seq.
    #[test]
    fn an_existing_cursor_takes_a_heartbeat_only() {
        let store = SqliteAuthStore::open_in_memory().expect("open");
        let (seq, updated_at_us) = store
            .write_tx(|conn| {
                ensure_cursor_row(conn, FILE_SHARD, at(1))?;
                add_row(conn, "a", Some(9))?;
                ensure_cursor_row(conn, FILE_SHARD, at(2))?;
                let cursor = read_cursor(conn, FILE_SHARD)?.expect("a cursor");
                let updated_at_us: i64 = conn.query_row(
                    "SELECT updated_at_us FROM harvest_audit_export_cursor WHERE shard_id = ?1",
                    params![FILE_SHARD],
                    |row| row.get(0),
                )?;
                Ok((cursor.last_assigned_seq, updated_at_us))
            })
            .expect("heartbeat");
        assert_eq!(seq, 0);
        assert_eq!(updated_at_us, 2);
    }

    /// A retired cursor takes no heartbeat and stays retired.
    #[test]
    fn a_retired_cursor_stays_retired() {
        let store = SqliteAuthStore::open_in_memory().expect("open");
        let (retired, updated_at_us) = store
            .write_tx(|conn| {
                ensure_cursor_row(conn, FILE_SHARD, at(1))?;
                conn.execute(
                    "UPDATE harvest_audit_export_cursor SET retired_at_us = 1 \
                     WHERE shard_id = ?1",
                    params![FILE_SHARD],
                )?;
                ensure_cursor_row(conn, FILE_SHARD, at(2))?;
                let cursor = read_cursor(conn, FILE_SHARD)?.expect("a cursor");
                let updated_at_us: i64 = conn.query_row(
                    "SELECT updated_at_us FROM harvest_audit_export_cursor WHERE shard_id = ?1",
                    params![FILE_SHARD],
                    |row| row.get(0),
                )?;
                Ok((cursor.retired_at.is_some(), updated_at_us))
            })
            .expect("heartbeat");
        assert!(retired);
        assert_eq!(updated_at_us, 1);
    }
}
