//! The durable workflow output stream on `SQLite`.
//!
//! `ctx.publish_durable_progress` emits one `PublishDurableProgress` command
//! for each chunk. The cycle that emits it stores the chunk here, in its own
//! transaction. A reader resumes after the last offset that it saw.
//!
//! [`autumn_harvest::progress::plan_stream_append`] holds the rules that both
//! backends share: keep-first dedup, the monotonic offset rule and the cap
//! with its latched marker. This module only reads the stored bounds and
//! writes the plan. `INSERT OR IGNORE` on `(exec_id, stream_offset)` backs up
//! the keep-first rule.
//!
//! The store is not best effort. A failed write fails the cycle, so a
//! committed cycle holds each of its chunks and a reader sees no gap. A
//! chunk is not an event. Replay never reads it, and the history caps do not
//! count it. Chunks are plain JSON: the payload codecs do not encode them.

use autumn_harvest::context::DURABLE_STREAM_MAX_CHUNKS;
use autumn_harvest::erase::{execution_input_is_erased, is_terminal_state};
use autumn_harvest::progress::{
    DURABLE_STREAM_TRUNCATION_OFFSET, DurableStreamChunk, StoredStreamChunks, StreamAppend,
    collect_durable_stream_chunks, plan_stream_append, plan_stream_append_counted,
};
use autumn_harvest::time::from_microsecond_clamped;
use autumn_harvest::{ExecutionId, WorkflowCommand};
use jiff::Timestamp;
use rusqlite::{Connection, OptionalExtension, params};
use serde_json::Value;

use crate::error::{SqliteError, SqliteResult};

/// One stored durable stream chunk.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct StreamChunkRow {
    /// The call ordinal of the chunk, and the resume cursor.
    pub stream_offset: i64,
    /// The chunk, or the truncation marker at
    /// [`DURABLE_STREAM_TRUNCATION_OFFSET`].
    pub chunk: Value,
    /// When the chunk was stored.
    pub created_at: Timestamp,
}

/// Store the durable stream chunks of one cycle, under the cap `max_chunks`.
///
/// Inside a transaction the write runs in a savepoint, so it commits with
/// the cycle or not at all. On a bare connection it opens its own
/// `BEGIN IMMEDIATE` transaction. That takes the write lock before the read
/// of the stored bounds, so two overlapping writers run one after the other.
/// The second writer then reads the rows of the first, as the advisory lock
/// of the Postgres store makes it do.
///
/// A terminal run or an erased run takes no chunk. A reader of a terminal run
/// sends `event: end`, so a later chunk would never reach it. A stale write
/// must not restore output that an erasure destroyed. Each terminal cycle
/// writes its chunks before its outcome, so the run is still open here.
///
/// Returns the number of real chunks that this call inserted.
///
/// # Errors
///
/// Returns [`SqliteError::ExecutionNotFound`] for an unknown run, and a
/// persistence error if a statement fails. No chunk of the call stays
/// stored after an error.
pub fn append(
    conn: &Connection,
    exec: ExecutionId,
    chunks: &[DurableStreamChunk],
    max_chunks: u32,
) -> SqliteResult<usize> {
    if chunks.is_empty() {
        return Ok(0);
    }
    let own = conn.is_autocommit();
    conn.execute_batch(if own {
        "BEGIN IMMEDIATE"
    } else {
        "SAVEPOINT harvest_stream_chunks"
    })?;
    let written = append_in_tx(conn, exec, chunks, max_chunks);
    let close = match (&written, own) {
        (Ok(_), true) => "COMMIT",
        (Err(_), true) => "ROLLBACK",
        (Ok(_), false) => "RELEASE harvest_stream_chunks",
        (Err(_), false) => "ROLLBACK TO harvest_stream_chunks; RELEASE harvest_stream_chunks",
    };
    if let Err(error) = conn.execute_batch(close) {
        if own && !conn.is_autocommit() {
            // A failed `COMMIT` can leave the transaction open.
            let _ = conn.execute_batch("ROLLBACK");
        }
        return Err(written.err().unwrap_or_else(|| error.into()));
    }
    written
}

/// Store the `PublishDurableProgress` chunks of one cycle under
/// [`DURABLE_STREAM_MAX_CHUNKS`]. A cycle with no such chunk sends no
/// statement.
///
/// # Errors
///
/// Returns the error of [`append`]. It fails the cycle.
pub fn append_commands<'c>(
    conn: &Connection,
    exec: ExecutionId,
    commands: impl IntoIterator<Item = &'c WorkflowCommand>,
) -> SqliteResult<usize> {
    let chunks: Vec<DurableStreamChunk> = commands
        .into_iter()
        .flat_map(|cmd| collect_durable_stream_chunks(std::slice::from_ref(cmd)))
        .collect();
    append(conn, exec, &chunks, DURABLE_STREAM_MAX_CHUNKS)
}

/// The body of [`append`]. The caller holds the transaction.
fn append_in_tx(
    conn: &Connection,
    exec: ExecutionId,
    chunks: &[DurableStreamChunk],
    max_chunks: u32,
) -> SqliteResult<usize> {
    let id = exec.to_string();
    let run: Option<(String, String)> = conn
        .prepare_cached("SELECT state, input_json FROM harvest_executions WHERE exec_id = ?1")?
        .query_row(params![id], |row| Ok((row.get(0)?, row.get(1)?)))
        .optional()?;
    let Some((state, input)) = run else {
        return Err(SqliteError::ExecutionNotFound(exec));
    };
    let erased =
        serde_json::from_str::<Value>(&input).is_ok_and(|input| execution_input_is_erased(&input));
    if is_terminal_state(&state) || erased {
        return Ok(0);
    }

    let truncated = conn
        .prepare_cached(
            "SELECT 1 FROM harvest_stream_chunks WHERE exec_id = ?1 AND stream_offset = ?2",
        )?
        .exists(params![id, DURABLE_STREAM_TRUNCATION_OFFSET])?;
    if truncated {
        return Ok(0);
    }
    let (lowest, highest) = stored_bounds(conn, &id)?;
    let stored = StoredStreamChunks {
        lowest,
        highest,
        truncated,
    };
    let plan = match plan_stream_append(&stored, chunks, max_chunks) {
        StreamAppend::Ready(plan) => plan,
        StreamAppend::NeedsCount => {
            let count = stored_count(conn, &id)?;
            plan_stream_append_counted(&stored, count, chunks, max_chunks)
        }
    };

    let now = Timestamp::now().as_microsecond();
    let mut insert = conn.prepare_cached(
        "INSERT OR IGNORE INTO harvest_stream_chunks \
         (exec_id, stream_offset, chunk_json, created_at) VALUES (?1, ?2, ?3, ?4)",
    )?;
    let mut inserted = 0;
    for chunk in plan.insert {
        inserted += insert.execute(params![
            id,
            chunk.offset,
            serde_json::to_string(&chunk.chunk)?,
            now
        ])?;
    }
    if let Some(marker) = plan.marker {
        insert.execute(params![
            id,
            DURABLE_STREAM_TRUNCATION_OFFSET,
            serde_json::to_string(&marker)?,
            now
        ])?;
    }
    Ok(inserted)
}

/// The lowest and the highest real offset of the run of `id`.
///
/// The marker is not a real offset, so the read leaves it out. Each bound is
/// its own subquery. `SQLite` reads a lone `min` or `max` with one index seek.
/// It walks every stored chunk of the run when one query holds both.
fn stored_bounds(conn: &Connection, id: &str) -> SqliteResult<(Option<i64>, Option<i64>)> {
    Ok(conn
        .prepare_cached(
            "SELECT \
             (SELECT min(stream_offset) FROM harvest_stream_chunks \
              WHERE exec_id = ?1 AND stream_offset < ?2), \
             (SELECT max(stream_offset) FROM harvest_stream_chunks \
              WHERE exec_id = ?1 AND stream_offset < ?2)",
        )?
        .query_row(params![id, DURABLE_STREAM_TRUNCATION_OFFSET], |row| {
            Ok((row.get(0)?, row.get(1)?))
        })?)
}

/// The count of stored chunks of the run of `id`, for the cap.
///
/// The caller found no marker, so every counted row is a real chunk. The
/// read touches every stored chunk of the run, so the planner asks for it
/// only near the cap.
fn stored_count(conn: &Connection, id: &str) -> SqliteResult<u64> {
    let stored: i64 = conn
        .prepare_cached("SELECT count(*) FROM harvest_stream_chunks WHERE exec_id = ?1")?
        .query_row(params![id], |row| row.get(0))?;
    Ok(u64::try_from(stored).unwrap_or(0))
}

/// Whether the file has the chunk table.
///
/// An older file has none. A runtime adds it on open. A read-only reader
/// cannot, so its runs read as having no chunk.
fn table_exists(conn: &Connection) -> SqliteResult<bool> {
    Ok(conn
        .prepare_cached(
            "SELECT 1 FROM sqlite_master WHERE type = 'table' AND name = 'harvest_stream_chunks'",
        )?
        .exists([])?)
}

/// Load up to `limit` chunks of `exec` above `after`, in offset order.
///
/// `after` is exclusive. `None` reads from the first chunk.
///
/// # Errors
///
/// Returns a persistence error if the query fails or a row does not parse.
pub fn load_after(
    conn: &Connection,
    exec: ExecutionId,
    after: Option<i64>,
    limit: i64,
) -> SqliteResult<Vec<StreamChunkRow>> {
    if !table_exists(conn)? {
        return Ok(Vec::new());
    }
    let mut statement = conn.prepare_cached(
        "SELECT stream_offset, chunk_json, created_at FROM harvest_stream_chunks \
         WHERE exec_id = ?1 AND stream_offset > ?2 ORDER BY stream_offset LIMIT ?3",
    )?;
    let rows = statement.query_map(
        params![exec.to_string(), after.unwrap_or(i64::MIN), limit.max(0)],
        |row| {
            Ok((
                row.get::<_, i64>(0)?,
                row.get::<_, String>(1)?,
                row.get::<_, i64>(2)?,
            ))
        },
    )?;
    rows.map(|row| {
        let (stream_offset, chunk, at) = row?;
        Ok(StreamChunkRow {
            stream_offset,
            chunk: serde_json::from_str(&chunk)?,
            created_at: from_microsecond_clamped(at),
        })
    })
    .collect()
}

/// Delete every chunk of `exec`. Returns the row count.
///
/// The erasure calls it. A chunk is free-form author output, so it can hold
/// personal data.
///
/// # Errors
///
/// Returns a persistence error if the delete fails.
pub fn delete(conn: &Connection, exec: ExecutionId) -> SqliteResult<usize> {
    Ok(conn
        .prepare_cached("DELETE FROM harvest_stream_chunks WHERE exec_id = ?1")?
        .execute(params![exec.to_string()])?)
}
