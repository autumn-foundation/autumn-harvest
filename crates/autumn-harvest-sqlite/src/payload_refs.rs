//! The references of each run to its payload blobs.
//!
//! `harvest_payload_refs` mirrors the Postgres table of the same name. A row
//! says that a run names a blob of the `PayloadStore`. Retention deletes a
//! blob only when no row names it, so a blob lives as long as its last run.
//!
//! Two writers add a blob on this backend. The fan-out result writer
//! uploads the result before its transaction opens. The completion event
//! and the reference row then commit together. The size offload uploads
//! each field over the threshold inside the codec function of an append.
//! The trigger `harvest_events_payload_refs_trg` then adds its reference row
//! in the same transaction. A rolled-back write leaves a blob with no row,
//! and the orphan sweep deletes it.

use std::collections::HashSet;
use std::path::Path;

use autumn_harvest::WorkflowEvent;
use autumn_harvest::payload_store::OffloadedRef;
use rusqlite::{Connection, OpenFlags, OptionalExtension, params};

use crate::ExecutionId;
use crate::error::{SqliteError, SqliteResult};

/// Record that `exec` references each of `refs`.
///
/// A duplicate `(blob_key, exec_id)` row is ignored, as on Postgres. So a
/// repeated write is safe.
///
/// # Errors
///
/// Returns [`SqliteError::Sqlite`] if an insert fails.
pub fn insert_refs(
    conn: &Connection,
    exec: ExecutionId,
    refs: &[OffloadedRef],
    now_ms: i64,
) -> SqliteResult<()> {
    let mut stmt = conn.prepare_cached(
        "INSERT OR IGNORE INTO harvest_payload_refs \
         (blob_key, exec_id, store_id, byte_len, created_at) VALUES (?1, ?2, ?3, ?4, ?5)",
    )?;
    for blob in refs {
        stmt.execute(params![
            blob.blob_key,
            exec.to_string(),
            blob.store_id,
            i64::try_from(blob.byte_len).unwrap_or(i64::MAX),
            now_ms,
        ])?;
    }
    Ok(())
}

/// The blob references of `exec`, ordered by key.
///
/// # Errors
///
/// Returns [`SqliteError::Sqlite`] if the read fails.
pub fn load_refs(conn: &Connection, exec: ExecutionId) -> SqliteResult<Vec<OffloadedRef>> {
    let mut stmt = conn.prepare_cached(
        "SELECT blob_key, store_id, byte_len FROM harvest_payload_refs \
         WHERE exec_id = ?1 ORDER BY blob_key",
    )?;
    let rows = stmt.query_map(params![exec.to_string()], offloaded_ref)?;
    Ok(rows.collect::<Result<_, _>>()?)
}

/// The distinct blob keys that the runs of `exec_ids` reference.
///
/// `exec_ids` is a JSON array of execution ids, as the purge binds it.
///
/// # Errors
///
/// Returns [`SqliteError::Sqlite`] if the read fails.
pub fn keys_of_runs(conn: &Connection, exec_ids: &str) -> SqliteResult<Vec<String>> {
    let mut stmt = conn.prepare_cached(
        "SELECT DISTINCT blob_key FROM harvest_payload_refs \
         WHERE exec_id IN (SELECT value FROM json_each(?1)) ORDER BY blob_key",
    )?;
    let rows = stmt.query_map(params![exec_ids], |row| row.get(0))?;
    Ok(rows.collect::<Result<_, _>>()?)
}

/// One reference to each of `keys` that any run holds.
///
/// # Errors
///
/// Returns [`SqliteError::Sqlite`] if the read fails.
pub fn load_refs_for_keys(conn: &Connection, keys: &[String]) -> SqliteResult<Vec<OffloadedRef>> {
    if keys.is_empty() {
        return Ok(Vec::new());
    }
    let mut stmt = conn.prepare_cached(
        "SELECT blob_key, MIN(store_id), MIN(byte_len) FROM harvest_payload_refs \
         WHERE blob_key IN (SELECT value FROM json_each(?1)) GROUP BY blob_key",
    )?;
    let rows = stmt.query_map(params![serde_json::to_string(keys)?], offloaded_ref)?;
    Ok(rows.collect::<Result<_, _>>()?)
}

/// The subset of `keys` that a reference row of any run names.
///
/// # Errors
///
/// Returns [`SqliteError::Sqlite`] if the read fails.
pub fn referenced_keys(conn: &Connection, keys: &[String]) -> SqliteResult<HashSet<String>> {
    if keys.is_empty() {
        return Ok(HashSet::new());
    }
    let mut stmt = conn.prepare_cached(
        "SELECT DISTINCT blob_key FROM harvest_payload_refs \
         WHERE blob_key IN (SELECT value FROM json_each(?1))",
    )?;
    let rows = stmt.query_map(params![serde_json::to_string(keys)?], |row| row.get(0))?;
    Ok(rows.collect::<Result<_, _>>()?)
}

/// The subset of `keys` that a reference row of the file at `path` names.
///
/// The orphan sweep and the purge release call it for each other file that
/// shares the payload store. A missing file and a file with no reference
/// table reference no blob. The open is read-only, so it never creates the
/// file and never checkpoints a replicated file.
///
/// # Errors
///
/// Returns [`SqliteError::Io`] if the existence check fails, and
/// [`SqliteError::Sqlite`] if the open or the read fails. A caller treats
/// either one as a reference to each key, so it deletes nothing.
pub fn referenced_keys_in_file(path: &Path, keys: &[String]) -> SqliteResult<HashSet<String>> {
    if keys.is_empty() {
        return Ok(HashSet::new());
    }
    let exists = path.try_exists().map_err(|source| SqliteError::Io {
        path: path.to_path_buf(),
        source,
    })?;
    if !exists {
        return Ok(HashSet::new());
    }
    let conn = Connection::open_with_flags(
        path,
        OpenFlags::SQLITE_OPEN_READ_ONLY | OpenFlags::SQLITE_OPEN_NO_MUTEX,
    )?;
    conn.busy_timeout(std::time::Duration::from_secs(5))?;
    let present: Option<i64> = conn
        .query_row(
            "SELECT 1 FROM sqlite_master WHERE type = 'table' AND name = 'harvest_payload_refs'",
            [],
            |row| row.get(0),
        )
        .optional()?;
    if present.is_none() {
        // The table arrived with the result writer, so an older file holds
        // no stored result.
        return Ok(HashSet::new());
    }
    referenced_keys(&conn, keys)
}

fn offloaded_ref(row: &rusqlite::Row<'_>) -> rusqlite::Result<OffloadedRef> {
    Ok(OffloadedRef {
        blob_key: row.get(0)?,
        store_id: row.get(1)?,
        byte_len: row.get::<_, i64>(2)?.max(0).cast_unsigned(),
    })
}

/// The blob key of each stored result that `events` records.
///
/// A result writer records a reference in `ActivityCompleted.output`. A
/// codec can hide it in the stored row, so the decoded events are read.
pub fn stored_result_keys(events: &[WorkflowEvent]) -> HashSet<String> {
    events
        .iter()
        .filter_map(autumn_harvest::fork_plan::stored_result_key)
        .collect()
}

/// One reference to each of `keys` that a run holds, for a copy from
/// `source`.
///
/// A reference of `source` comes first. A key that only another run
/// references takes that reference. A key that no run references is left
/// out, so the caller sees what it cannot copy. This mirrors the Postgres
/// `refs_for_keys` of a fork.
///
/// # Errors
///
/// Returns [`SqliteError::Sqlite`] if a read fails.
pub fn refs_for_keys(
    conn: &Connection,
    source: ExecutionId,
    keys: &HashSet<String>,
) -> SqliteResult<Vec<OffloadedRef>> {
    let mut found: Vec<OffloadedRef> = load_refs(conn, source)?
        .into_iter()
        .filter(|blob| keys.contains(&blob.blob_key))
        .collect();
    let missing: Vec<String> = keys
        .iter()
        .filter(|key| !found.iter().any(|blob| &blob.blob_key == *key))
        .cloned()
        .collect();
    found.extend(load_refs_for_keys(conn, &missing)?);
    Ok(found)
}

/// Give `new_exec` its own reference to each blob that `copied` names.
///
/// This mirrors the Postgres `share_payload_refs` of a fork and a reset.
/// The new run shares the blobs of `source`. Its own rows keep the blobs
/// alive after retention deletes `source`. A reference of `source` comes
/// first. A key that only another run references takes that reference. A
/// named blob that no run references refuses the copy, with the Postgres
/// reason.
///
/// # Errors
///
/// Returns [`SqliteError::Corrupt`] when no run references a named blob.
/// Returns [`SqliteError::Sqlite`] if a read or an insert fails.
pub fn share_named_refs(
    conn: &Connection,
    source: ExecutionId,
    new_exec: ExecutionId,
    copied: &[WorkflowEvent],
    now_ms: i64,
) -> SqliteResult<()> {
    let keys = stored_result_keys(copied);
    if keys.is_empty() {
        return Ok(());
    }
    let shared = refs_for_keys(conn, source, &keys)?;
    if let Some(key) = keys
        .iter()
        .find(|key| !shared.iter().any(|blob| &blob.blob_key == *key))
    {
        return Err(SqliteError::Corrupt(format!(
            "history of {source} is unavailable: no run references payload blob {key}, \
             so retention can delete it"
        )));
    }
    insert_refs(conn, new_exec, &shared, now_ms)
}
