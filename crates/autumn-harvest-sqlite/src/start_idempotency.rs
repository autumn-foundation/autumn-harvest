//! Start idempotency keys, the twin of the Postgres module of issue #808.
//!
//! A start can carry a request idempotency key. Two starts with one key
//! converge on one run for the retention window, 24 hours by default. The
//! scope is `(workflow_name, idempotency_key)`, whatever the workflow id.
//! So the key dedups a start whose workflow id the engine mints. The check
//! comes before the reuse policy of the workflow id, as on Postgres.
//!
//! One row of `harvest_start_idempotency` holds the run of one key. The
//! claim and the start share one transaction. So a start that fails
//! leaves no claim, and a retry starts fresh. The single writer of the
//! file serializes two starts of one key, so the second one reads the
//! claim of the first.
//!
//! The plugin routes a keyed start with no workflow id by the key, with
//! the router of the fleet. So each start of one key reaches one file.
//!
//! A claim past the window does not dedup. The next start of its key
//! writes over it. The driver deletes such claims in batches, so the table
//! does not grow for keys that never come again. A claim has no foreign
//! key to its run. A start deletes a claim whose run retention deleted,
//! and starts fresh.
//!
//! The key changes no event. Replay does not see it.

use autumn_harvest::ExecutionId;
use rusqlite::{Connection, OptionalExtension, params};

use crate::error::{SqliteError, SqliteResult};

/// What a start finds for its key.
#[derive(Debug)]
pub enum Claim {
    /// No claim inside the window. The start goes on as a fresh start.
    Free,
    /// A claim inside the window names a run that exists. The start
    /// returns that run.
    Live(ExecutionId),
    /// A claim inside the window names a run that retention deleted.
    Dangling,
}

/// The oldest `created_at` that is still inside the window.
const fn window_floor(now: i64, window_ms: i64) -> i64 {
    now.saturating_sub(window_ms)
}

/// The claim of `key` on `workflow_name` at `now`. A claim at the floor of
/// the window or before it is free, as the Postgres upsert treats it.
///
/// # Errors
///
/// Returns a read error.
pub fn claimed(
    conn: &Connection,
    workflow_name: &str,
    key: &str,
    now: i64,
    window_ms: i64,
) -> SqliteResult<Claim> {
    let row: Option<Option<String>> = conn
        .prepare_cached(
            "SELECT e.exec_id \
             FROM harvest_start_idempotency si \
             LEFT JOIN harvest_executions e ON e.exec_id = si.exec_id \
             WHERE si.workflow_name = ?1 AND si.idempotency_key = ?2 \
               AND si.created_at > ?3",
        )?
        .query_row(
            params![workflow_name, key, window_floor(now, window_ms)],
            |row| row.get(0),
        )
        .optional()?;
    Ok(match row {
        None => Claim::Free,
        Some(Some(exec_id)) => Claim::Live(
            exec_id
                .parse()
                .map_err(|_| SqliteError::corrupt("harvest_start_idempotency.exec_id"))?,
        ),
        Some(None) => Claim::Dangling,
    })
}

/// Delete the claim of `key` on `workflow_name` only while its run does
/// not exist. Postgres guards its delete the same way. A start that finds
/// a dangling claim calls it, then starts fresh.
///
/// # Errors
///
/// Returns a write error.
pub fn delete_dangling(conn: &Connection, workflow_name: &str, key: &str) -> SqliteResult<()> {
    conn.prepare_cached(
        "DELETE FROM harvest_start_idempotency \
         WHERE workflow_name = ?1 AND idempotency_key = ?2 \
           AND NOT EXISTS ( \
               SELECT 1 FROM harvest_executions e \
               WHERE e.exec_id = harvest_start_idempotency.exec_id \
           )",
    )?
    .execute(params![workflow_name, key])?;
    Ok(())
}

/// Write the claim of `key` on `workflow_name` for the run `exec` at `now`.
///
/// The start calls it after it resolves its run, in its transaction. So
/// the claim names the run that the start returns, a new run or an
/// attached one. Postgres writes the claim first and moves it to an
/// attached run after the start. The single writer makes the two orders
/// equal. A claim inside the window stays, as the Postgres upsert keeps it.
///
/// # Errors
///
/// Returns a write error.
pub fn claim(
    conn: &Connection,
    workflow_name: &str,
    key: &str,
    exec: ExecutionId,
    now: i64,
    window_ms: i64,
) -> SqliteResult<()> {
    conn.prepare_cached(
        "INSERT INTO harvest_start_idempotency \
             (workflow_name, idempotency_key, exec_id, created_at) \
         VALUES (?1, ?2, ?3, ?4) \
         ON CONFLICT (workflow_name, idempotency_key) DO UPDATE \
            SET exec_id = excluded.exec_id, created_at = excluded.created_at \
            WHERE harvest_start_idempotency.created_at <= ?5",
    )?
    .execute(params![
        workflow_name,
        key,
        exec.to_string(),
        now,
        window_floor(now, window_ms)
    ])?;
    Ok(())
}

/// Delete at most `batch` claims past the window at `now`, oldest first.
/// Returns how many it deleted. A large backlog drains over several
/// ticks, as on Postgres.
///
/// # Errors
///
/// Returns a write error.
pub fn purge_expired(
    conn: &Connection,
    now: i64,
    window_ms: i64,
    batch: i64,
) -> SqliteResult<usize> {
    let deleted = conn
        .prepare_cached(
            "DELETE FROM harvest_start_idempotency WHERE rowid IN ( \
                 SELECT rowid FROM harvest_start_idempotency \
                 WHERE created_at <= ?1 ORDER BY created_at LIMIT ?2 \
             )",
        )?
        .execute(params![window_floor(now, window_ms), batch])?;
    Ok(deleted)
}
