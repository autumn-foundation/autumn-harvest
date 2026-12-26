//! The stored rows of a workflow reset.
//!
//! [`SqliteRuntime::reset`](crate::SqliteRuntime::reset) runs these
//! statements in one transaction of the single writer. None of them changes
//! a stored event. The new run gets copies of the source events, and the
//! source gets one appended event.

use autumn_harvest::ExecutionId;
use rusqlite::{Connection, OptionalExtension, params};
use serde_json::Value;

use crate::error::{SqliteError, SqliteResult};

/// The columns of a reset source that the gates read.
#[derive(Debug)]
pub struct ResetSource {
    /// The stored state, such as `RUNNING`.
    pub state: String,
    /// The workflow type.
    pub workflow_name: String,
    /// The business workflow id. The new run keeps it.
    pub workflow_id: String,
    /// The stored input.
    pub input: Value,
    /// The parent run, if the source is a child.
    pub parent: Option<ExecutionId>,
    /// How the source started, such as `fork`. `None` is an ordinary start.
    pub start_source: Option<String>,
    /// The run that the source started from, as text.
    pub start_source_ref: Option<String>,
    /// The per-run completion-callback targets as stored JSON text. A fork
    /// and a reset copy them.
    pub completion_callbacks: Option<String>,
}

/// The gate columns of `exec`, or `None` for an unknown id.
///
/// # Errors
///
/// Returns a persistence error, or [`SqliteError::Corrupt`] for an
/// unreadable input or parent id.
pub fn source_row(conn: &Connection, exec: ExecutionId) -> SqliteResult<Option<ResetSource>> {
    let row = conn
        .prepare_cached(
            "SELECT state, workflow_name, workflow_id, harvest_decode_column(input_json), \
               parent_exec_id, \
               start_source, start_source_ref, completion_callbacks \
             FROM harvest_executions WHERE exec_id = ?1",
        )?
        .query_row(params![exec.to_string()], |r| {
            Ok((
                r.get::<_, String>(0)?,
                r.get::<_, String>(1)?,
                r.get::<_, String>(2)?,
                r.get::<_, String>(3)?,
                r.get::<_, Option<String>>(4)?,
                r.get::<_, Option<String>>(5)?,
                r.get::<_, Option<String>>(6)?,
                r.get::<_, Option<String>>(7)?,
            ))
        })
        .optional()?;
    let Some((
        state,
        workflow_name,
        workflow_id,
        input,
        parent,
        start_source,
        start_source_ref,
        completion_callbacks,
    )) = row
    else {
        return Ok(None);
    };
    let parent = parent
        .map(|p| {
            p.parse()
                .map_err(|_| SqliteError::corrupt("parent_exec_id"))
        })
        .transpose()?;
    Ok(Some(ResetSource {
        state,
        workflow_name,
        workflow_id,
        input: serde_json::from_str(&input).map_err(|_| SqliteError::corrupt("input_json"))?,
        parent,
        start_source,
        start_source_ref,
        completion_callbacks,
    }))
}

/// One ancestor in a fork lineage: its input, its start source and its
/// source reference. `None` when the row is gone.
pub type LineageLink = (Value, Option<String>, Option<String>);

/// The [`LineageLink`] of the run whose id text is `exec`.
///
/// # Errors
///
/// Returns a persistence error, or [`SqliteError::Corrupt`] for an
/// unreadable input.
pub fn lineage_link(conn: &Connection, exec: &str) -> SqliteResult<Option<LineageLink>> {
    let row = conn
        .prepare_cached(
            "SELECT harvest_decode_column(input_json), start_source, start_source_ref \
             FROM harvest_executions WHERE exec_id = ?1",
        )?
        .query_row(params![exec], |r| {
            Ok((
                r.get::<_, String>(0)?,
                r.get::<_, Option<String>>(1)?,
                r.get::<_, Option<String>>(2)?,
            ))
        })
        .optional()?;
    row.map(|(input, start_source, start_source_ref)| {
        let input = serde_json::from_str(&input).map_err(|_| SqliteError::corrupt("input_json"))?;
        Ok((input, start_source, start_source_ref))
    })
    .transpose()
}

/// The stored event rows of `exec` as `(seq, event_json)`, in `seq` order.
///
/// # Errors
///
/// Returns a persistence error.
pub fn event_rows(conn: &Connection, exec: ExecutionId) -> SqliteResult<Vec<(i64, String)>> {
    let mut stmt = conn.prepare_cached(
        "SELECT seq, event_json FROM harvest_events WHERE exec_id = ?1 ORDER BY seq",
    )?;
    let rows = stmt.query_map(params![exec.to_string()], |r| Ok((r.get(0)?, r.get(1)?)))?;
    let mut out = Vec::new();
    for row in rows {
        out.push(row?);
    }
    Ok(out)
}

/// The first mutex key that `exec` holds, if any.
///
/// # Errors
///
/// Returns a persistence error.
pub fn held_mutex(conn: &Connection, exec: ExecutionId) -> SqliteResult<Option<String>> {
    Ok(conn
        .prepare_cached(
            "SELECT lock_key FROM harvest_mutex_locks WHERE holder_exec_id = ?1 \
             ORDER BY lock_key LIMIT 1",
        )?
        .query_row(params![exec.to_string()], |r| r.get(0))
        .optional()?)
}

/// The open work of a source that a reset cancels, removes or moves.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct OpenWork {
    /// The `PENDING` and `RUNNING` activity tasks.
    pub tasks: usize,
    /// The `PENDING` external activity tokens.
    pub external: usize,
    /// The unfired timers.
    pub timers: usize,
    /// The undelivered signals.
    pub signals: usize,
}

/// Count the [`OpenWork`] of `exec`.
///
/// # Errors
///
/// Returns a persistence error.
pub fn open_work(conn: &Connection, exec: ExecutionId) -> SqliteResult<OpenWork> {
    let (tasks, external, timers, signals): (i64, i64, i64, i64) = conn
        .prepare_cached(
            "SELECT \
               (SELECT COUNT(*) FROM harvest_tasks \
                  WHERE exec_id = ?1 AND state IN ('PENDING', 'RUNNING')), \
               (SELECT COUNT(*) FROM harvest_external_tasks \
                  WHERE exec_id = ?1 AND state = 'PENDING'), \
               (SELECT COUNT(*) FROM harvest_timers WHERE exec_id = ?1 AND fired = 0), \
               (SELECT COUNT(*) FROM harvest_signals WHERE exec_id = ?1 AND delivered = 0)",
        )?
        .query_row(params![exec.to_string()], |r| {
            Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?))
        })?;
    let size = |n: i64| usize::try_from(n).unwrap_or(usize::MAX);
    Ok(OpenWork {
        tasks: size(tasks),
        external: size(external),
        timers: size(timers),
        signals: size(signals),
    })
}

/// Seal `exec` `TERMINATED` with `error`, when its state is one of
/// `sealable`. Return the number of rows changed.
///
/// The output becomes NULL and the close time is set, as on Postgres.
///
/// # Errors
///
/// Returns a persistence error.
pub fn seal_source(
    conn: &Connection,
    exec: ExecutionId,
    error: &str,
    sealable: &[&str],
    closed_at: i64,
) -> SqliteResult<usize> {
    let states = serde_json::to_string(sealable)?;
    Ok(conn
        .prepare_cached(
            "UPDATE harvest_executions SET state = 'TERMINATED', output_json = NULL, \
               error = ?2, closed_at = ?3 \
             WHERE exec_id = ?1 AND state IN (SELECT value FROM json_each(?4))",
        )?
        .execute(params![exec.to_string(), error, closed_at, states])?)
}

/// Cancel each `PENDING` or `RUNNING` activity task of `exec`. Return the
/// number of rows changed.
///
/// # Errors
///
/// Returns a persistence error.
pub fn cancel_open_tasks(conn: &Connection, exec: ExecutionId) -> SqliteResult<usize> {
    Ok(conn
        .prepare_cached(
            "UPDATE harvest_tasks SET state = 'CANCELLED' \
             WHERE exec_id = ?1 AND state IN ('PENDING', 'RUNNING')",
        )?
        .execute(params![exec.to_string()])?)
}

/// Copy the events of `from` up to `through` into `to`, with the same `seq`
/// values and the same bytes.
///
/// # Errors
///
/// Returns a persistence error.
pub fn copy_prefix(
    conn: &Connection,
    from: ExecutionId,
    to: ExecutionId,
    through: i64,
    recorded_at: i64,
) -> SqliteResult<usize> {
    Ok(conn
        .prepare_cached(
            "INSERT INTO harvest_events (exec_id, seq, event_json, recorded_at) \
             SELECT ?2, seq, event_json, ?4 FROM harvest_events \
             WHERE exec_id = ?1 AND seq <= ?3 ORDER BY seq",
        )?
        .execute(params![
            from.to_string(),
            to.to_string(),
            through,
            recorded_at
        ])?)
}

/// Append each stored `event_json` of `rows` to `exec` from `first_seq` on,
/// byte for byte.
///
/// # Errors
///
/// Returns a persistence error.
pub fn append_raw_events(
    conn: &Connection,
    exec: ExecutionId,
    first_seq: i64,
    rows: &[&str],
    recorded_at: i64,
) -> SqliteResult<()> {
    let mut stmt = conn.prepare_cached(
        "INSERT INTO harvest_events (exec_id, seq, event_json, recorded_at) \
         VALUES (?1, ?2, ?3, ?4)",
    )?;
    for (seq, json) in (first_seq..).zip(rows) {
        stmt.execute(params![exec.to_string(), seq, json, recorded_at])?;
    }
    Ok(())
}

/// Copy the fields that a reset keeps from `from` to the new run `to`, and
/// stamp its start time and provenance.
///
/// The memo, the search attributes, the concurrency and quota keys, the
/// completion-callback targets and the context headers come from the
/// source, as on Postgres. The
/// schedule does not, because a reset is an operator action, not a
/// schedule fire. The fork is a new write, so the memo takes the shared copy
/// rule of Postgres. The search attributes take the shared rule
/// [`fork_search_attrs`](autumn_harvest::reset_plan::fork_search_attrs), so
/// the fork drops a stale replay divergence diagnostic.
///
/// # Errors
///
/// Returns a persistence error.
pub fn stamp_fork_row(
    conn: &Connection,
    from: ExecutionId,
    to: ExecutionId,
    start_source: &str,
    started_at: i64,
) -> SqliteResult<()> {
    let source: Option<String> = conn
        .prepare_cached("SELECT search_attrs FROM harvest_executions WHERE exec_id = ?1")?
        .query_row(params![from.to_string()], |row| row.get(0))
        .optional()?
        .flatten();
    let source = source
        .map(|text| serde_json::from_str::<Value>(&text))
        .transpose()
        .map_err(|_| SqliteError::corrupt("search_attrs"))?;
    let search_attrs =
        autumn_harvest::reset_plan::fork_search_attrs(source).map(|attrs| attrs.to_string());
    conn.prepare_cached(
        "UPDATE harvest_executions SET \
           (memo, concurrency_key, quota_key, completion_callbacks, context_headers) = \
           (SELECT harvest_recode_column(memo), concurrency_key, quota_key, \
                   completion_callbacks, context_headers \
              FROM harvest_executions WHERE exec_id = ?1), \
           search_attrs = ?5, started_at = ?3, start_source = ?4, start_source_ref = ?1 \
         WHERE exec_id = ?2",
    )?
    .execute(params![
        from.to_string(),
        to.to_string(),
        started_at,
        start_source,
        search_attrs
    ])?;
    Ok(())
}

/// Copy the undelivered signals of `from` to `to` as new rows, in arrival
/// order. Each copy keeps its arrival time and its idempotency key. Return
/// the number of rows copied.
///
/// # Errors
///
/// Returns a persistence error.
pub fn buffer_signals(
    conn: &Connection,
    from: ExecutionId,
    to: ExecutionId,
) -> SqliteResult<usize> {
    Ok(conn
        .prepare_cached(
            "INSERT INTO harvest_signals (exec_id, name, payload_json, received_at, idempotency_key) \
             SELECT ?2, name, payload_json, received_at, idempotency_key FROM harvest_signals \
             WHERE exec_id = ?1 AND delivered = 0 ORDER BY received_at, signal_seq",
        )?
        .execute(params![from.to_string(), to.to_string()])?)
}

/// Mark each undelivered signal of `exec` delivered. Return the number of
/// rows changed.
///
/// The rows stay, so an idempotency key still dedupes a retry.
///
/// # Errors
///
/// Returns a persistence error.
pub fn consume_signals(conn: &Connection, exec: ExecutionId) -> SqliteResult<usize> {
    Ok(conn
        .prepare_cached(
            "UPDATE harvest_signals SET delivered = 1 WHERE exec_id = ?1 AND delivered = 0",
        )?
        .execute(params![exec.to_string()])?)
}
