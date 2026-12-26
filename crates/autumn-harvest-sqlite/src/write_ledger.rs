//! The write ledger store on `SQLite` (issue #3072, epic #2972 phase 5).
//!
//! This is the twin of `autumn_harvest::write_ledger::pg`. Each function has
//! the name, the rules and the result of its Postgres twin.
//! [`LedgerRow`](autumn_harvest::write_ledger::LedgerRow) in the core crate
//! holds the column values, so this module only binds and reads them.
//!
//! [`SqliteRuntime::open`](crate::SqliteRuntime::open) adds the tables and
//! their guards to each file (see `schema.rs`). A function checks its input
//! before it sends any SQL, so a refused batch writes no row. A batch runs
//! in a savepoint, so it commits whole inside the caller's transaction or
//! on its own.
//!
//! A payload erasure of a run calls [`destroy_key`], as the Postgres erasure
//! does. It destroys the digest key and leaves a marker.
//! [`SqliteRuntime::destroy_write_ledger_key`](crate::SqliteRuntime::destroy_write_ledger_key)
//! runs it on a runtime (issue #3075). A retention purge deletes the key row
//! with the run.
//!
//! The export stream (issue #3074) adds the claim, the apply, the re-anchor
//! and the verifier of the chain: [`claim_export_batch`] and its siblings.
//! [`SqliteRuntime::export_write_ledger_once`](crate::SqliteRuntime::export_write_ledger_once)
//! runs one delivery.

use autumn_harvest::ExecutionId;
use autumn_harvest::ledger_digest::{LedgerKey, SealedLedgerKey};
use autumn_harvest::write_ledger::{
    LedgerCode, LedgerKeyPlan, LedgerRow, LedgerRowStamp, StagedWrites, StoredLedgerEntry,
    StoredLedgerKey, WriteLedgerEntry, WriteLedgerError, plan_key, rows_of_attempt, step_name,
};
use rusqlite::{Connection, OptionalExtension as _, Row, params};
use uuid::Uuid;

use crate::error::SqliteResult;
pub use crate::write_ledger_export::{
    apply_export_outcome, claim_export_batch, ensure_export_cursor, export_due_at, file_shard,
    reanchor_export_chain, release_export_claim, retire_export_cursor, verify_export_chain,
};

/// The index of `export_seq` in [`COLUMNS`]. `chain_prev` and `chain_hash`
/// follow it.
pub(crate) const STAMP_COLUMN: usize = 26;

/// The columns of a ledger row, in [`LedgerRow`] order, then the stamp.
pub(crate) const COLUMNS: &str = "exec_id, activity_id, attempt, entry_index, step, activity_type, \
     occurred_at_us, call_exec_id, call_step, call_id, tool, outcome, unknown_cause, \
     unknown_attempt, class_scope, class_code, class_declared, class_basis, flags, residue, \
     irreversible, violations, waiver, compensation, input_digest, output_digest, \
     export_seq, chain_prev, chain_hash";

/// Insert one row unless its attempt and position are stored.
///
/// The guard refuses an `INSERT` over a stored row, so the statement skips
/// such a row before the guard sees it.
const INSERT_ROW: &str = "INSERT INTO harvest_write_ledger \
     (exec_id, activity_id, attempt, entry_index, step, activity_type, occurred_at_us, \
      call_exec_id, call_step, call_id, tool, outcome, unknown_cause, unknown_attempt, \
      class_scope, class_code, class_declared, class_basis, flags, residue, irreversible, \
      violations, waiver, compensation, input_digest, output_digest) \
     SELECT ?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11, ?12, ?13, ?14, ?15, ?16, ?17, \
            ?18, ?19, ?20, ?21, ?22, ?23, ?24, ?25, ?26 \
     WHERE NOT EXISTS (SELECT 1 FROM harvest_write_ledger \
                       WHERE exec_id = ?1 AND activity_id = ?2 AND attempt = ?3 \
                         AND entry_index = ?4)";

/// Run `body` in a savepoint: release it on success, roll it back on error.
///
/// A savepoint nests inside a transaction of the caller, and it opens one of
/// its own outside a transaction.
fn in_savepoint<T>(
    conn: &Connection,
    body: impl FnOnce(&Connection) -> SqliteResult<T>,
) -> SqliteResult<T> {
    conn.execute_batch("SAVEPOINT ledger_batch")?;
    match body(conn) {
        Ok(value) => {
            conn.execute_batch("RELEASE ledger_batch")?;
            Ok(value)
        }
        Err(err) => {
            conn.execute_batch("ROLLBACK TO ledger_batch; RELEASE ledger_batch")?;
            Err(err)
        }
    }
}

/// Store the entries of one activity attempt, in order.
///
/// It is the twin of `autumn_harvest::write_ledger::pg::insert_entries`.
/// Call it in the transaction that resolves the attempt. The position of an
/// entry in `entries` is its `entry_index`. A repeated insert of one attempt
/// adds no row. An empty slice sends no SQL.
///
/// Returns the count of rows that the call added.
///
/// # Errors
///
/// - [`SqliteError::WriteLedger`](crate::SqliteError::WriteLedger) when the
///   entries break a rule. No row is written.
/// - [`SqliteError::Sqlite`](crate::SqliteError::Sqlite) when an insert
///   fails. The savepoint then drops each row of the batch.
pub fn insert_entries(conn: &Connection, entries: &[WriteLedgerEntry]) -> SqliteResult<usize> {
    let rows = rows_of_attempt(entries)?;
    if rows.is_empty() {
        return Ok(0);
    }
    in_savepoint(conn, |conn| {
        let mut insert = conn.prepare_cached(INSERT_ROW)?;
        let mut added = 0;
        for row in &rows {
            added += insert.execute(params![
                row.execution_id.to_string(),
                row.activity_id.to_string(),
                row.attempt,
                row.entry_index,
                row.step,
                row.activity_type,
                row.occurred_at_us,
                row.call_execution_id.map(|id| id.to_string()),
                row.call_step,
                row.call_id,
                row.tool,
                row.outcome,
                row.unknown_cause,
                row.unknown_attempt,
                row.class_scope,
                row.class_code,
                row.class_declared,
                row.class_basis,
                row.flags,
                row.residue,
                row.irreversible,
                row.violations,
                row.waiver,
                row.compensation,
                row.input_digest,
                row.output_digest,
            ])?;
        }
        Ok(added)
    })
}

/// The stored entries of `execution`, in time order, then by attempt and
/// position.
///
/// It is the twin of `autumn_harvest::write_ledger::pg::entries_of`, and it
/// keeps the same order.
///
/// # Errors
///
/// - [`SqliteError::Sqlite`](crate::SqliteError::Sqlite) when the query
///   fails.
/// - [`SqliteError::WriteLedger`](crate::SqliteError::WriteLedger) when a
///   stored row breaks a rule.
pub fn entries_of(
    conn: &Connection,
    execution: ExecutionId,
) -> SqliteResult<Vec<StoredLedgerEntry>> {
    let mut stmt = conn.prepare_cached(&format!(
        "SELECT {COLUMNS} FROM harvest_write_ledger WHERE exec_id = ?1 \
         ORDER BY occurred_at_us, activity_id, attempt, entry_index"
    ))?;
    let raw = stmt.query_map([execution.to_string()], raw_row)?;
    let mut stored = Vec::new();
    for read in raw {
        let (row, stamp) = read?;
        stored.push(row.into_stored(stamp)?);
    }
    Ok(stored)
}

/// The text of a stored UUID column, parsed.
fn uuid_of(text: &str, rule: &'static str) -> Result<Uuid, WriteLedgerError> {
    Uuid::parse_str(text).map_err(|_| WriteLedgerError::Row(rule))
}

/// The column values of one read row.
///
/// A UUID or step text that does not parse fails the read with
/// [`WriteLedgerError::Row`], wrapped as a conversion error.
pub(crate) fn raw_row(row: &Row<'_>) -> rusqlite::Result<(LedgerRow, LedgerRowStamp)> {
    let convert = |index: usize, err: WriteLedgerError| {
        rusqlite::Error::FromSqlConversionFailure(index, rusqlite::types::Type::Text, Box::new(err))
    };
    let exec: String = row.get(0)?;
    let activity: String = row.get(1)?;
    let step: String = row.get(4)?;
    let call_exec: Option<String> = row.get(7)?;
    let execution_id = uuid_of(&exec, "exec_id").map_err(|e| convert(0, e))?;
    let activity_id = uuid_of(&activity, "activity_id").map_err(|e| convert(1, e))?;
    let step = step_name(&step).map_err(|e| convert(4, e))?;
    let call_execution_id = call_exec
        .map(|text| uuid_of(&text, "call_exec_id"))
        .transpose()
        .map_err(|e| convert(7, e))?;
    let mut ledger_row = LedgerRow::new(execution_id, activity_id, step);
    ledger_row.attempt = row.get(2)?;
    ledger_row.entry_index = row.get(3)?;
    ledger_row.activity_type = row.get(5)?;
    ledger_row.occurred_at_us = row.get(6)?;
    ledger_row.call_execution_id = call_execution_id;
    ledger_row.call_step = row.get(8)?;
    ledger_row.call_id = row.get(9)?;
    ledger_row.tool = row.get(10)?;
    ledger_row.outcome = row.get(11)?;
    ledger_row.unknown_cause = row.get(12)?;
    ledger_row.unknown_attempt = row.get(13)?;
    ledger_row.class_scope = row.get(14)?;
    ledger_row.class_code = row.get(15)?;
    ledger_row.class_declared = row.get(16)?;
    ledger_row.class_basis = row.get(17)?;
    ledger_row.flags = row.get(18)?;
    ledger_row.residue = row.get(19)?;
    ledger_row.irreversible = row.get(20)?;
    ledger_row.violations = row.get(21)?;
    ledger_row.waiver = row.get(22)?;
    ledger_row.compensation = row.get(23)?;
    ledger_row.input_digest = row.get(24)?;
    ledger_row.output_digest = row.get(25)?;
    let stamp = LedgerRowStamp {
        export_seq: row.get(STAMP_COLUMN)?,
        chain_prev: row.get(STAMP_COLUMN + 1)?,
        chain_hash: row.get(STAMP_COLUMN + 2)?,
    };
    Ok((ledger_row, stamp))
}

/// Store the sealed digest key of `execution`, sealed under the root
/// `root_id`.
///
/// It is the twin of `autumn_harvest::write_ledger::pg::insert_key`. A run
/// keeps its first key. Returns `false` when the run already has a key or a
/// marker of a destroyed key, so a destroyed key never comes back.
///
/// # Errors
///
/// [`SqliteError::Sqlite`](crate::SqliteError::Sqlite) when the insert
/// fails.
pub fn insert_key(
    conn: &Connection,
    execution: ExecutionId,
    root_id: &LedgerCode,
    sealed: &SealedLedgerKey,
) -> SqliteResult<bool> {
    let added = conn
        .prepare_cached(
            "INSERT INTO harvest_write_ledger_keys (exec_id, root_id, sealed_key, created_at) \
         SELECT ?1, ?2, ?3, CAST(unixepoch('subsec') * 1000 AS INTEGER) \
         WHERE NOT EXISTS (SELECT 1 FROM harvest_write_ledger_keys WHERE exec_id = ?1)",
        )?
        .execute(params![
            execution.to_string(),
            root_id.as_str(),
            sealed.as_bytes().as_slice()
        ])?;
    Ok(added == 1)
}

/// The key row of `execution`, or `None` when the run has none.
///
/// It is the twin of `autumn_harvest::write_ledger::pg::load_key`.
///
/// # Errors
///
/// - [`SqliteError::Sqlite`](crate::SqliteError::Sqlite) when the query
///   fails.
/// - [`SqliteError::WriteLedger`](crate::SqliteError::WriteLedger) when the
///   stored row breaks a rule.
pub fn load_key(
    conn: &Connection,
    execution: ExecutionId,
) -> SqliteResult<Option<StoredLedgerKey>> {
    let row: Option<(Option<String>, Option<Vec<u8>>)> = conn
        .prepare_cached(
            "SELECT root_id, sealed_key FROM harvest_write_ledger_keys WHERE exec_id = ?1",
        )?
        .query_row([execution.to_string()], |r| Ok((r.get(0)?, r.get(1)?)))
        .optional()?;
    match row {
        None => Ok(None),
        Some((root_id, sealed)) => Ok(Some(StoredLedgerKey::from_columns(root_id, sealed)?)),
    }
}

/// Destroy the digest key of `execution`, and leave a marker row.
///
/// It is the twin of `autumn_harvest::write_ledger::pg::destroy_key`. The
/// marker holds no key material. It keeps [`insert_key`] from adding a
/// fresh key for the run. No ledger row changes, so the chain still
/// verifies. A run with no key gets
/// the marker too. This backend has one writer, so no other insert runs
/// between the delete and the marker.
///
/// The delete runs with `secure_delete` on, so the freed page holds zeros
/// and not the sealed key. The root stays configured, so a copy of the
/// sealed key would unseal the key again. Some copies from before the
/// erasure still hold the sealed key: a write-ahead log frame, a replica or
/// a backup. Each one holds it until the copy expires or the root is retired.
///
/// Returns `true` when a live key was deleted.
///
/// # Errors
///
/// [`SqliteError::Sqlite`](crate::SqliteError::Sqlite) when a statement
/// fails. The savepoint then keeps the key as it was.
pub fn destroy_key(conn: &Connection, execution: ExecutionId) -> SqliteResult<bool> {
    with_secure_delete(conn, |conn| destroy_key_rows(conn, execution))
}

/// Delete every key row of `execution`, whose run row is gone, and leave no
/// marker.
///
/// It is the twin of `autumn_harvest::write_ledger::pg::delete_keys_of_run`.
/// Erasure calls it for a run that only a summary keeps. The run is gone, so
/// no later attempt can add a key, and the row needs no marker. No ledger
/// row changes. The delete runs with `secure_delete` on, as in
/// [`destroy_key`].
///
/// Returns `true` when a live key was deleted.
///
/// # Errors
///
/// [`SqliteError::Sqlite`](crate::SqliteError::Sqlite) when the delete
/// fails.
pub fn delete_keys_of_run(conn: &Connection, execution: ExecutionId) -> SqliteResult<bool> {
    let exec = execution.to_string();
    with_secure_delete(conn, |conn| {
        let live = conn
            .prepare_cached(
                "DELETE FROM harvest_write_ledger_keys \
                 WHERE exec_id = ?1 AND root_id IS NOT NULL",
            )?
            .execute([&exec])?;
        conn.prepare_cached("DELETE FROM harvest_write_ledger_keys WHERE exec_id = ?1")?
            .execute([&exec])?;
        Ok(live > 0)
    })
}

/// Run `delete` with `secure_delete` on, so a freed page holds zeros and not
/// a sealed key. The connection then gets its own setting back.
fn with_secure_delete(
    conn: &Connection,
    delete: impl FnOnce(&Connection) -> SqliteResult<bool>,
) -> SqliteResult<bool> {
    let previous: i64 = conn.query_row("PRAGMA secure_delete", [], |r| r.get(0))?;
    conn.execute_batch("PRAGMA secure_delete = ON;")?;
    let deleted = delete(conn);
    // The connection keeps its own setting for every other delete.
    let restored = conn.execute_batch(&format!("PRAGMA secure_delete = {previous};"));
    let deleted = deleted?;
    restored?;
    Ok(deleted)
}

/// The delete and the marker of [`destroy_key`], in one savepoint.
fn destroy_key_rows(conn: &Connection, execution: ExecutionId) -> SqliteResult<bool> {
    let exec = execution.to_string();
    in_savepoint(conn, |conn| {
        let deleted = conn
            .prepare_cached(
                "DELETE FROM harvest_write_ledger_keys \
                 WHERE exec_id = ?1 AND root_id IS NOT NULL",
            )?
            .execute([&exec])?;
        conn.prepare_cached(
            "INSERT INTO harvest_write_ledger_keys (exec_id, root_id, sealed_key, created_at) \
             SELECT ?1, NULL, NULL, CAST(unixepoch('subsec') * 1000 AS INTEGER) \
             WHERE NOT EXISTS (SELECT 1 FROM harvest_write_ledger_keys WHERE exec_id = ?1)",
        )?
        .execute([&exec])?;
        Ok(deleted > 0)
    })
}

/// The staged entries of an attempt that another process ran, under the
/// write ledger switch `config` of this driver.
///
/// The check of [`StagedWrites::from_wire`] runs first. An entry that names
/// another run or another attempt drops the batch with a warning, and the
/// completion still commits. A driver with the switch off stores nothing,
/// as an inline attempt of that driver stages nothing.
#[must_use]
pub fn from_remote(
    config: Option<&std::sync::Arc<autumn_harvest::write_ledger::WriteLedgerConfig>>,
    attempt: autumn_harvest::write_ledger::AttemptIdentity<'_>,
    writes: &[autumn_harvest::write_ledger::WireStagedWrite],
) -> Option<StagedWrites> {
    let config = config?;
    match StagedWrites::from_wire(std::sync::Arc::clone(config), attempt, writes) {
        Ok(staged) => staged,
        Err(error) => {
            tracing::warn!(
                %error,
                "the staged write ledger entries of a remote attempt are refused"
            );
            None
        }
    }
}

/// Store the staged entries of one attempt, with their digests (issue
/// #3073).
///
/// It is the twin of `autumn_harvest::write_ledger::pg::insert_staged`. Call
/// it in the transaction that completes the attempt, beside the LLM cost
/// ledger rows. When an entry holds a value to digest, the call loads the key
/// of the run, or creates a random one and stores it sealed. A destroyed key,
/// or a key under a retired root, leaves each digest unset.
///
/// Returns the count of rows that the call added.
///
/// # Errors
///
/// The errors of [`load_key`], [`insert_key`] and [`insert_entries`].
pub fn insert_staged(conn: &Connection, staged: StagedWrites) -> SqliteResult<usize> {
    let execution = staged.execution();
    let key = if staged.needs_key() {
        key_of(conn, &staged, execution)?
    } else {
        None
    };
    let entries = staged.into_entries(key.as_ref());
    insert_entries(conn, &entries)
}

/// The live key of `execution`, created when the run has none.
///
/// One writer holds the file, so the insert does not race. The second read
/// keeps the rule of the Postgres twin all the same.
fn key_of(
    conn: &Connection,
    staged: &StagedWrites,
    execution: ExecutionId,
) -> SqliteResult<Option<LedgerKey>> {
    let stored = load_key(conn, execution)?;
    match plan_key(staged.config(), execution, stored) {
        LedgerKeyPlan::Use(key) => Ok(Some(key)),
        LedgerKeyPlan::NoDigest(_) => Ok(None),
        LedgerKeyPlan::Create {
            key,
            root_id,
            sealed,
        } => {
            if insert_key(conn, execution, &root_id, &sealed)? {
                return Ok(Some(key));
            }
            let stored = load_key(conn, execution)?;
            match plan_key(staged.config(), execution, stored) {
                LedgerKeyPlan::Use(key) => Ok(Some(key)),
                LedgerKeyPlan::NoDigest(_) | LedgerKeyPlan::Create { .. } => Ok(None),
            }
        }
    }
}
