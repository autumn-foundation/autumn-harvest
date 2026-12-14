//! The write ledger export on `SQLite` (issue #3074).
//!
//! It is the twin of `autumn_harvest::write_ledger::pg`'s export functions.
//! Each function has the name, the rules and the result of its Postgres
//! twin. The shared code of the core crate stamps the chain and delivers a
//! batch, so this module only reads and writes rows.
//!
//! - Each file is shard 0. The claim runs in one `BEGIN IMMEDIATE` writer
//!   turn, so no other writer stamps a seq at the same time.
//! - The delivery runs outside the writer turn. The apply is a second writer
//!   turn, guarded on the epoch of the claim.
//! - The claim reads the stream id from its caller. So issue #2947 can add
//!   the audit rows as a second stream with its own cursor.
//! - A cursor time is the epoch millisecond, as the schema says. The
//!   checkpoint time is cut to the millisecond before the MAC, so it reads
//!   back as it was signed.
//!
//! The export never reads or writes `harvest_audit_log`. Issue #2947 owns
//! that port.

use autumn_harvest::audit_chain::{AuditChainKey, ChainCheckpoint, ChainReport, KnownLink};
use autumn_harvest::audit_export::ExportOutcome;
use autumn_harvest::completion_callback::CallbackSecret;
use autumn_harvest::time::Timestamp;
use autumn_harvest::write_ledger::{
    LedgerChainFold, LedgerChainRefusal, LedgerChainRow, LedgerChainVerifier, LedgerClaim,
    LedgerCode, LedgerCursorChain, LedgerCursorState, WriteLedgerError, WriteLedgerExport,
    add_cursor_findings, ledger_anchor, ledger_record, reanchored_checkpoint,
};
use rusqlite::{Connection, OptionalExtension as _, Transaction, TransactionBehavior, params};

use crate::error::SqliteResult;
use crate::write_ledger::{COLUMNS, raw_row};

/// Rows that the verifier reads per query.
const VERIFY_PAGE_ROWS: i64 = 1_000;

/// The epoch millisecond of `at`.
fn millis(at: Timestamp) -> i64 {
    at.as_millisecond()
}

/// The time of an epoch millisecond column.
fn time_of(ms: i64) -> SqliteResult<Timestamp> {
    Timestamp::from_millisecond(ms).map_err(|_| WriteLedgerError::Row("cursor_time").into())
}

/// `checkpoint` with its time cut to the millisecond that the column keeps.
fn stored_checkpoint(checkpoint: &ChainCheckpoint) -> SqliteResult<ChainCheckpoint> {
    Ok(ChainCheckpoint {
        newest_at: time_of(millis(checkpoint.newest_at))?,
        ..*checkpoint
    })
}

/// The cursor columns, in the order that [`read_cursor`] reads them.
const CURSOR_COLUMNS: &str = "last_assigned_seq, last_acked_seq, claim_epoch, lease_until, \
     next_attempt_at, consecutive_failures, retired_at, chain_head, chain_start_seq, \
     chain_head_seq, chain_newest_at, chain_mac";

/// The cursor of `stream_id` on `shard`.
fn read_cursor(
    conn: &Connection,
    stream_id: &LedgerCode,
    shard: i32,
) -> SqliteResult<Option<LedgerCursorState>> {
    type Raw = (
        i64,
        i64,
        i64,
        Option<i64>,
        i64,
        i32,
        Option<i64>,
        Option<Vec<u8>>,
        Option<i64>,
        Option<i64>,
        Option<i64>,
        Option<Vec<u8>>,
    );
    let raw: Option<Raw> = conn
        .prepare_cached(&format!(
            "SELECT {CURSOR_COLUMNS} FROM harvest_write_ledger_cursor \
             WHERE stream_id = ?1 AND shard_id = ?2"
        ))?
        .query_row(params![stream_id.as_str(), shard], |r| {
            Ok((
                r.get(0)?,
                r.get(1)?,
                r.get(2)?,
                r.get(3)?,
                r.get(4)?,
                r.get(5)?,
                r.get(6)?,
                r.get(7)?,
                r.get(8)?,
                r.get(9)?,
                r.get(10)?,
                r.get(11)?,
            ))
        })
        .optional()?;
    let Some(raw) = raw else {
        return Ok(None);
    };
    Ok(Some(LedgerCursorState {
        last_assigned_seq: raw.0,
        last_acked_seq: raw.1,
        claim_epoch: raw.2,
        lease_until: raw.3.map(time_of).transpose()?,
        next_attempt_at: time_of(raw.4)?,
        consecutive_failures: raw.5,
        retired: raw.6.is_some(),
        chain: LedgerCursorChain {
            head: raw.7,
            start_seq: raw.8,
            head_seq: raw.9,
            newest_at: raw.10.map(time_of).transpose()?,
            mac: raw.11,
        },
    }))
}

/// Whether a live cursor of `stream_id` for another shard is in this file.
fn other_live_cursor(conn: &Connection, stream_id: &LedgerCode, shard: i32) -> SqliteResult<bool> {
    let present: bool = conn
        .prepare_cached(
            "SELECT EXISTS (SELECT 1 FROM harvest_write_ledger_cursor \
             WHERE stream_id = ?1 AND shard_id <> ?2 AND retired_at IS NULL)",
        )?
        .query_row(params![stream_id.as_str(), shard], |r| r.get(0))?;
    Ok(present)
}

/// Create the cursor of `stream_id` on `shard`, or heartbeat a live one.
///
/// It is the twin of `autumn_harvest::write_ledger::pg::ensure_export_cursor`.
/// A new row starts at the highest stamped seq of the file. A retired row
/// stays retired. A guard refuses an `INSERT` over a cursor row, so the
/// insert skips a stored row first.
///
/// # Errors
///
/// [`SqliteError::Sqlite`](crate::SqliteError::Sqlite) when a statement
/// fails.
pub fn ensure_export_cursor(
    conn: &Connection,
    stream_id: &LedgerCode,
    shard: i32,
    now: Timestamp,
) -> SqliteResult<()> {
    let now = millis(now);
    conn.prepare_cached(
        "INSERT INTO harvest_write_ledger_cursor \
             (stream_id, shard_id, last_assigned_seq, next_attempt_at, updated_at) \
         SELECT ?1, ?2, COALESCE((SELECT MAX(export_seq) FROM harvest_write_ledger), 0), ?3, ?3 \
         WHERE NOT EXISTS (SELECT 1 FROM harvest_write_ledger_cursor \
                           WHERE stream_id = ?1 AND shard_id = ?2)",
    )?
    .execute(params![stream_id.as_str(), shard, now])?;
    conn.prepare_cached(
        "UPDATE harvest_write_ledger_cursor SET updated_at = ?3 \
         WHERE stream_id = ?1 AND shard_id = ?2 AND retired_at IS NULL",
    )?
    .execute(params![stream_id.as_str(), shard, now])?;
    Ok(())
}

/// Stamp the unstamped rows, oldest first, up to the batch size. The caller
/// holds the writer.
fn stamp_rows(
    conn: &Connection,
    export: &WriteLedgerExport,
    stream_id: &LedgerCode,
    shard: i32,
    state: &LedgerCursorState,
) -> SqliteResult<()> {
    let key = export.chain_key();
    let refusal = if other_live_cursor(conn, stream_id, shard)? {
        Err(LedgerChainRefusal::SharedDatabase)
    } else {
        ledger_anchor(key, stream_id, shard, state.last_assigned_seq, &state.chain)
    };
    let anchor = match refusal {
        Ok(anchor) => anchor,
        Err(refusal) => {
            tracing::error!(
                shard,
                stream = stream_id.as_str(),
                ?refusal,
                "the write ledger chain refuses this claim; new rows stay unstamped until \
                 an operator re-anchors the chain"
            );
            return Ok(());
        }
    };

    let mut select = conn.prepare_cached(&format!(
        "SELECT {COLUMNS} FROM harvest_write_ledger WHERE export_seq IS NULL \
         ORDER BY occurred_at_us, exec_id, activity_id, attempt, entry_index LIMIT ?1"
    ))?;
    let raw = select.query_map([export.batch_size()], raw_row)?;
    let mut rows = Vec::new();
    for read in raw {
        let (row, stamp) = read?;
        rows.push(row.into_stored(stamp)?);
    }
    if rows.is_empty() {
        return Ok(());
    }

    let mut fold = LedgerChainFold::new(key, stream_id, shard, state.last_assigned_seq, anchor);
    let mut update = conn.prepare_cached(
        "UPDATE harvest_write_ledger SET export_seq = ?5, chain_prev = ?6, chain_hash = ?7 \
         WHERE exec_id = ?1 AND activity_id = ?2 AND attempt = ?3 AND entry_index = ?4 \
           AND export_seq IS NULL",
    )?;
    for stored in &rows {
        let link = fold.push(&stored.entry)?;
        let written = update.execute(params![
            stored.entry.execution_id.to_string(),
            stored.entry.activity_id.to_string(),
            i64::from(stored.entry.attempt),
            stored.entry_index,
            link.seq,
            link.prev.as_slice(),
            link.hash.as_slice(),
        ])?;
        if written != 1 {
            // A seq with no row would be a hole. The caller rolls back.
            return Err(WriteLedgerError::Row("stamp_count").into());
        }
    }
    if let Some(checkpoint) = fold.checkpoint() {
        write_checkpoint(conn, key, stream_id, shard, fold.last_seq(), &checkpoint)?;
    }
    Ok(())
}

/// Move the cursor to `last_assigned_seq` and write `checkpoint` under the
/// active key.
fn write_checkpoint(
    conn: &Connection,
    key: &AuditChainKey,
    stream_id: &LedgerCode,
    shard: i32,
    last_assigned_seq: i64,
    checkpoint: &ChainCheckpoint,
) -> SqliteResult<()> {
    let checkpoint = stored_checkpoint(checkpoint)?;
    let chain = LedgerCursorChain::signed(key, stream_id, shard, &checkpoint);
    conn.prepare_cached(
        "UPDATE harvest_write_ledger_cursor \
         SET last_assigned_seq = ?3, chain_start_seq = ?4, chain_head_seq = ?5, \
             chain_head = ?6, chain_newest_at = ?7, chain_mac = ?8, updated_at = ?9 \
         WHERE stream_id = ?1 AND shard_id = ?2",
    )?
    .execute(params![
        stream_id.as_str(),
        shard,
        last_assigned_seq,
        chain.start_seq,
        chain.head_seq,
        chain.head,
        chain.newest_at.map(millis),
        chain.mac,
        millis(Timestamp::now()),
    ])?;
    Ok(())
}

/// Claim a batch of `stream_id` on `shard`: the first writer turn.
///
/// It is the twin of `autumn_harvest::write_ledger::pg::claim_export_batch`.
/// It stamps a seq and a link on the unstamped rows, then loads the rows
/// above the acknowledged seq. Returns `None` when the cursor is missing,
/// retired, in backoff, leased, or has nothing to send.
///
/// # Errors
///
/// - [`SqliteError::Sqlite`](crate::SqliteError::Sqlite) when a statement
///   fails.
/// - [`SqliteError::WriteLedger`](crate::SqliteError::WriteLedger) when a
///   stored row breaks a rule, or when a stamp would leave a hole. The claim
///   then writes nothing.
pub fn claim_export_batch(
    conn: &Connection,
    export: &WriteLedgerExport,
    stream_id: &LedgerCode,
    shard: i32,
    now: Timestamp,
) -> SqliteResult<Option<LedgerClaim>> {
    let lease = jiff::SignedDuration::try_from(export.lease())
        .unwrap_or_else(|_| jiff::SignedDuration::from_secs(60));
    let lease_until = time_of(millis(now.checked_add(lease).unwrap_or(Timestamp::MAX)))?;
    let tx = Transaction::new_unchecked(conn, TransactionBehavior::Immediate)?;
    let Some(state) = read_cursor(&tx, stream_id, shard)? else {
        return Ok(None);
    };
    if !state.is_due(now) {
        return Ok(None);
    }
    stamp_rows(&tx, export, stream_id, shard, &state)?;

    let mut stmt = tx.prepare_cached(&format!(
        "SELECT {COLUMNS} FROM harvest_write_ledger WHERE export_seq > ?1 \
         ORDER BY export_seq LIMIT ?2"
    ))?;
    let raw = stmt.query_map(params![state.last_acked_seq, export.batch_size()], raw_row)?;
    let mut records = Vec::new();
    for read in raw {
        let (row, stamp) = read?;
        records.push(ledger_record(stream_id, shard, row.into_stored(stamp)?)?);
    }
    drop(stmt);
    if records.is_empty() {
        tx.commit()?;
        return Ok(None);
    }
    let claim_epoch = state.claim_epoch + 1;
    tx.prepare_cached(
        "UPDATE harvest_write_ledger_cursor \
         SET claim_epoch = ?3, lease_until = ?4, updated_at = ?5 \
         WHERE stream_id = ?1 AND shard_id = ?2",
    )?
    .execute(params![
        stream_id.as_str(),
        shard,
        claim_epoch,
        millis(lease_until),
        millis(now),
    ])?;
    tx.commit()?;
    Ok(Some(LedgerClaim {
        stream_id: stream_id.clone(),
        shard,
        claim_epoch,
        consecutive_failures: state.consecutive_failures,
        records,
        lease_until,
    }))
}

/// Apply a delivery outcome to the cursor: the second writer turn.
///
/// It is the twin of `autumn_harvest::write_ledger::pg::apply_export_outcome`.
/// Each write is guarded on `claim_epoch`. Returns `true` when it applied.
///
/// # Errors
///
/// [`SqliteError::Sqlite`](crate::SqliteError::Sqlite) when the statement
/// fails.
pub fn apply_export_outcome(
    conn: &Connection,
    stream_id: &LedgerCode,
    shard: i32,
    claim_epoch: i64,
    outcome: &ExportOutcome,
    now: Timestamp,
) -> SqliteResult<bool> {
    let now = millis(now);
    let updated = match outcome {
        ExportOutcome::Advance {
            through_seq,
            status,
        } => conn
            .prepare_cached(
                "UPDATE harvest_write_ledger_cursor \
                 SET last_acked_seq = ?4, lease_until = NULL, next_attempt_at = ?5, \
                     consecutive_failures = 0, last_status = ?6, last_error = NULL, \
                     last_delivered_at = ?5, updated_at = ?5 \
                 WHERE stream_id = ?1 AND shard_id = ?2 AND claim_epoch = ?3",
            )?
            .execute(params![
                stream_id.as_str(),
                shard,
                claim_epoch,
                through_seq,
                now,
                i32::from(*status),
            ])?,
        // A failure never moves `last_acked_seq`, so the batch goes again.
        ExportOutcome::Backoff {
            next_attempt_at,
            last_status,
            last_error,
            consecutive_failures,
        } => conn
            .prepare_cached(
                "UPDATE harvest_write_ledger_cursor \
                 SET lease_until = NULL, next_attempt_at = ?4, consecutive_failures = ?5, \
                     last_status = ?6, last_error = ?7, updated_at = ?8 \
                 WHERE stream_id = ?1 AND shard_id = ?2 AND claim_epoch = ?3",
            )?
            .execute(params![
                stream_id.as_str(),
                shard,
                claim_epoch,
                millis(*next_attempt_at),
                consecutive_failures,
                last_status.map(i32::from),
                last_error,
                now,
            ])?,
    };
    Ok(updated > 0)
}

/// Drop a claim and keep the cursor where it is.
///
/// It is the twin of `autumn_harvest::write_ledger::pg::release_export_claim`.
///
/// # Errors
///
/// [`SqliteError::Sqlite`](crate::SqliteError::Sqlite) when the statement
/// fails.
pub fn release_export_claim(
    conn: &Connection,
    stream_id: &LedgerCode,
    shard: i32,
    claim_epoch: i64,
    now: Timestamp,
) -> SqliteResult<()> {
    conn.prepare_cached(
        "UPDATE harvest_write_ledger_cursor SET lease_until = NULL, updated_at = ?4 \
         WHERE stream_id = ?1 AND shard_id = ?2 AND claim_epoch = ?3",
    )?
    .execute(params![stream_id.as_str(), shard, claim_epoch, millis(now)])?;
    Ok(())
}

/// Start a new chain of `stream_id` on `shard` after its stamped rows.
///
/// It is the twin of `autumn_harvest::write_ledger::pg::reanchor_export_chain`.
/// It never changes a stamped row. Returns the new checkpoint, or `None`
/// when the cursor is missing.
///
/// # Errors
///
/// [`SqliteError::Sqlite`](crate::SqliteError::Sqlite) when a statement
/// fails.
pub fn reanchor_export_chain(
    conn: &Connection,
    stream_id: &LedgerCode,
    shard: i32,
    key: &AuditChainKey,
) -> SqliteResult<Option<ChainCheckpoint>> {
    let tx = Transaction::new_unchecked(conn, TransactionBehavior::Immediate)?;
    let Some(state) = read_cursor(&tx, stream_id, shard)? else {
        return Ok(None);
    };
    let checkpoint = stored_checkpoint(&reanchored_checkpoint(
        state.last_assigned_seq,
        Timestamp::now(),
    ))?;
    write_checkpoint(
        &tx,
        key,
        stream_id,
        shard,
        state.last_assigned_seq,
        &checkpoint,
    )?;
    tx.commit()?;
    Ok(Some(checkpoint))
}

/// Verify the chain of `stream_id` on `shard` under any of `keys`.
///
/// It is the twin of `autumn_harvest::write_ledger::pg::verify_export_chain`,
/// with the same findings.
///
/// # Errors
///
/// [`SqliteError::Sqlite`](crate::SqliteError::Sqlite) when a query fails.
pub fn verify_export_chain(
    conn: &Connection,
    stream_id: &LedgerCode,
    shard: i32,
    keys: &[CallbackSecret],
    known_head: Option<KnownLink>,
) -> SqliteResult<ChainReport> {
    let cursor = read_cursor(conn, stream_id, shard)?;
    let bound = cursor.as_ref().map(|c| c.last_assigned_seq);
    let (checkpoint, finding) = cursor
        .as_ref()
        .map_or((None, None), |c| c.chain.verified(keys, stream_id, shard));
    let mut verifier = LedgerChainVerifier::new(keys, stream_id, shard)
        .with_start_seq(checkpoint.map(|c| c.start_seq))
        .with_known_head(known_head);
    let mut stmt = conn.prepare_cached(&format!(
        "SELECT {COLUMNS} FROM harvest_write_ledger \
         WHERE export_seq > ?1 AND export_seq <= ?2 ORDER BY export_seq LIMIT ?3"
    ))?;
    let mut after_seq = 0_i64;
    loop {
        let raw = stmt.query_map(
            params![after_seq, bound.unwrap_or(i64::MAX), VERIFY_PAGE_ROWS],
            raw_row,
        )?;
        let mut last = None;
        for read in raw {
            let (row, stamp) = read?;
            let Some(seq) = stamp.export_seq else {
                continue;
            };
            last = Some(seq);
            let prev = stamp
                .chain_prev
                .as_deref()
                .and_then(autumn_harvest::audit_chain::from_bytes);
            let hash = stamp
                .chain_hash
                .as_deref()
                .and_then(autumn_harvest::audit_chain::from_bytes);
            let stored = row.into_stored(stamp).ok();
            verifier.push(LedgerChainRow {
                seq,
                entry: stored.as_ref().map(|s| &s.entry),
                prev,
                hash,
            });
        }
        let Some(last) = last else {
            break;
        };
        after_seq = last;
    }
    let mut report = verifier.finish(checkpoint.as_ref());
    let shared_database = other_live_cursor(conn, stream_id, shard)?;
    add_cursor_findings(
        &mut report,
        checkpoint.as_ref(),
        finding,
        bound,
        shared_database,
    );
    Ok(report)
}
