//! The candidate read of the batch history export.
//!
//! The SQLite plugin serves `GET /admin/history/exports` from this read. The
//! read selects runs by the Postgres filters and keys. The plugin then loads
//! each history with [`SqliteReader::stored_replay_input`] and builds each
//! document with the shared export steps.
//!
//! [`SqliteReader::stored_replay_input`]: crate::SqliteReader::stored_replay_input

use jiff::Timestamp;
use rusqlite::{Connection, params};

use crate::error::SqliteResult;

/// The filters of one batch history export.
#[derive(Debug, Clone, Default)]
pub struct HistoryExportFilter {
    /// Only runs of this workflow type.
    pub workflow_name: Option<String>,
    /// Only runs in one of these states. Empty means each state.
    pub states: Vec<String>,
    /// Only runs whose newest history time is at or after this time.
    pub updated_after: Option<Timestamp>,
    /// Only runs whose newest history time is before this time.
    pub updated_before: Option<Timestamp>,
    /// At most this many runs.
    pub limit: usize,
}

/// One run that the batch history export selects.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct HistoryExportRow {
    /// The run.
    pub exec_id: autumn_harvest::ExecutionId,
    /// The workflow type of the run.
    pub workflow_name: String,
    /// The business workflow id of the run.
    pub workflow_id: String,
    /// The state of the run.
    pub state: String,
    /// The parent run, for a child run.
    pub parent: Option<autumn_harvest::ExecutionId>,
    /// The time of the newest event. A run with no event time takes its
    /// close time, then its start time, then the Unix epoch.
    pub last_history_event_at: Timestamp,
}

/// The candidate query.
///
/// The key of a run is the time of its newest event. A run with no event
/// time takes its close time, then its start time, then the Unix epoch.
/// Postgres keys a run the same way, with its row creation time last. The
/// updated window and the order both read that key, as on Postgres.
const ROWS_SQL: &str = "\
    SELECT exec_id, workflow_name, workflow_id, state, parent_exec_id, last_at \
      FROM (SELECT x.exec_id, x.workflow_name, x.workflow_id, x.state, \
                   x.parent_exec_id, \
                   COALESCE((SELECT MAX(e.recorded_at) FROM harvest_events e \
                              WHERE e.exec_id = x.exec_id), \
                            x.closed_at, x.started_at, 0) AS last_at \
              FROM harvest_executions x \
             WHERE (?1 IS NULL OR x.workflow_name = ?1) \
               AND (json_array_length(?2) = 0 \
                    OR x.state IN (SELECT value FROM json_each(?2)))) \
     WHERE (?3 IS NULL OR last_at >= ?3) \
       AND (?4 IS NULL OR last_at < ?4) \
     ORDER BY last_at DESC, exec_id DESC \
     LIMIT ?5";

/// See [`SqliteReader::history_export_rows`](crate::SqliteReader::history_export_rows).
pub fn history_export_rows(
    conn: &Connection,
    filter: &HistoryExportFilter,
) -> SqliteResult<Vec<HistoryExportRow>> {
    let states = serde_json::Value::from(filter.states.clone()).to_string();
    let limit = i64::try_from(filter.limit).unwrap_or(i64::MAX);
    let mut statement = conn.prepare_cached(ROWS_SQL)?;
    let rows = statement
        .query_map(
            params![
                filter.workflow_name,
                states,
                filter.updated_after.map(Timestamp::as_microsecond),
                filter.updated_before.map(Timestamp::as_microsecond),
                limit,
            ],
            |row| {
                Ok((
                    row.get::<_, String>(0)?,
                    row.get::<_, String>(1)?,
                    row.get::<_, String>(2)?,
                    row.get::<_, String>(3)?,
                    row.get::<_, Option<String>>(4)?,
                    row.get::<_, i64>(5)?,
                ))
            },
        )?
        .collect::<Result<Vec<_>, _>>()?;
    rows.into_iter()
        .map(
            |(exec_id, workflow_name, workflow_id, state, parent, last_at)| {
                Ok(HistoryExportRow {
                    exec_id: parse_exec(&exec_id, "exec_id")?,
                    workflow_name,
                    workflow_id,
                    state,
                    parent: parent
                        .map(|parent| parse_exec(&parent, "parent_exec_id"))
                        .transpose()?,
                    last_history_event_at: autumn_harvest::time::from_microsecond_clamped(last_at),
                })
            },
        )
        .collect()
}

/// Parse the stored run id of `column`.
fn parse_exec(text: &str, column: &'static str) -> SqliteResult<autumn_harvest::ExecutionId> {
    text.parse()
        .map_err(|_| crate::error::SqliteError::corrupt(column))
}

/// The filters of one stratified sample read.
#[derive(Debug, Clone)]
pub struct HistorySampleFilter {
    /// Only runs in one of these states. The plugin passes in-flight states
    /// only.
    pub states: Vec<String>,
    /// Only runs of this workflow type.
    pub workflow_name: Option<String>,
    /// At most this many runs of each workflow type.
    pub per_workflow: usize,
    /// The end of the start order that each type takes its runs from.
    pub order: autumn_harvest::replay_sample::SampleOrder,
    /// The budget of the whole sample. It lowers the share of each type.
    pub max_total: usize,
}

/// One run that the stratified sample read selects.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct HistorySampleRow {
    /// The run.
    pub exec_id: autumn_harvest::ExecutionId,
    /// The workflow type of the run.
    pub workflow_name: String,
    /// The business workflow id of the run.
    pub workflow_id: String,
    /// The state of the run.
    pub state: String,
    /// The parent run, for a child run.
    pub parent: Option<autumn_harvest::ExecutionId>,
    /// The start time of the run. A run with no start time takes the Unix
    /// epoch.
    pub started_at: Timestamp,
    /// The number of runs of this workflow type that match the filters.
    pub in_flight_total: u64,
}

/// See [`SqliteReader::history_sample_rows`](crate::SqliteReader::history_sample_rows).
pub fn history_sample_rows(
    _conn: &Connection,
    _filter: &HistorySampleFilter,
) -> SqliteResult<Vec<HistorySampleRow>> {
    Err(crate::error::SqliteError::corrupt("history_sample_rows"))
}
