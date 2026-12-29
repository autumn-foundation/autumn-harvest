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
#[derive(Debug, Clone, Default, serde::Serialize, serde::Deserialize)]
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
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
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
    /// The stored header cell of the run. A codec envelope stays an
    /// envelope, so an export decodes it only under its own gate.
    pub context_headers: Option<serde_json::Value>,
    /// The queue of the run.
    pub queue_name: String,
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
    SELECT exec_id, workflow_name, workflow_id, state, parent_exec_id, last_at, \
           context_headers, queue_name \
      FROM (SELECT x.exec_id, x.workflow_name, x.workflow_id, x.state, \
                   x.parent_exec_id, x.context_headers, x.queue_name, \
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
                    (row.get::<_, Option<String>>(6)?, row.get::<_, String>(7)?),
                ))
            },
        )?
        .collect::<Result<Vec<_>, _>>()?;
    rows.into_iter()
        .map(
            |(exec_id, workflow_name, workflow_id, state, parent, last_at, (headers, queue))| {
                Ok(HistoryExportRow {
                    exec_id: parse_exec(&exec_id, "exec_id")?,
                    workflow_name,
                    workflow_id,
                    state,
                    parent: parent
                        .map(|parent| parse_exec(&parent, "parent_exec_id"))
                        .transpose()?,
                    context_headers: crate::store::parse_stored_headers(headers.as_deref())?,
                    queue_name: queue,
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
#[derive(Debug, Clone, serde::Serialize, serde::Deserialize)]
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
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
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
    /// The stored header cell of the run. A codec envelope stays an
    /// envelope, so an export decodes it only under its own gate.
    pub context_headers: Option<serde_json::Value>,
    /// The queue of the run.
    pub queue_name: String,
    /// The start time of the run. A run with no start time takes the Unix
    /// epoch.
    pub started_at: Timestamp,
    /// The number of runs of this workflow type that match the filters.
    pub in_flight_total: u64,
}

/// The sample query, with `$DIR` for the direction of the start order.
///
/// `ROW_NUMBER` ranks the runs of each type, and the window `COUNT` counts
/// them in the same statement. So a type never reports fewer runs than it
/// gives. The share of each type is `MIN(per_workflow, MAX(budget / types,
/// 1))`, as on Postgres. So each type keeps one row and its count, however
/// many types share the budget.
///
/// The canary filter compares a prefix with `substr`, never with `LIKE`.
/// The prefix is full of `_`, which `LIKE` reads as a wildcard. `?5` binds
/// the core prefix, so the two backends cannot drift apart.
macro_rules! sample_sql {
    ($dir:literal) => {
        concat!(
            "WITH ranked AS ( \
                SELECT x.exec_id, x.workflow_name, x.workflow_id, x.state, \
                       x.parent_exec_id, x.context_headers, x.queue_name, \
                       COALESCE(x.started_at, 0) AS started_at, \
                       ROW_NUMBER() OVER ( \
                           PARTITION BY x.workflow_name \
                           ORDER BY COALESCE(x.started_at, 0) ",
            $dir,
            ", x.exec_id ",
            $dir,
            ") AS rn, \
                       COUNT(*) OVER (PARTITION BY x.workflow_name) AS in_flight_total \
                  FROM harvest_executions x \
                 WHERE x.state IN (SELECT value FROM json_each(?1)) \
                   AND (?2 IS NULL OR x.workflow_name = ?2) \
                   AND substr(x.workflow_name, 1, length(?5)) <> ?5), \
             type_count AS (SELECT COUNT(DISTINCT workflow_name) AS types FROM ranked) \
             SELECT exec_id, workflow_name, workflow_id, state, parent_exec_id, \
                    started_at, in_flight_total, context_headers, queue_name \
               FROM ranked, type_count \
              WHERE rn <= MIN(?3, MAX(?4 / MAX(type_count.types, 1), 1)) \
              ORDER BY workflow_name, rn"
        )
    };
}

/// The sample query that ranks the oldest start first.
const SAMPLE_OLDEST_SQL: &str = sample_sql!("ASC");

/// The sample query that ranks the newest start first.
const SAMPLE_NEWEST_SQL: &str = sample_sql!("DESC");

/// See [`SqliteReader::history_sample_rows`](crate::SqliteReader::history_sample_rows).
pub fn history_sample_rows(
    conn: &Connection,
    filter: &HistorySampleFilter,
) -> SqliteResult<Vec<HistorySampleRow>> {
    use autumn_harvest::replay_sample::SampleOrder;
    let sql = match filter.order {
        SampleOrder::Oldest => SAMPLE_OLDEST_SQL,
        SampleOrder::Newest => SAMPLE_NEWEST_SQL,
    };
    let states = serde_json::Value::from(filter.states.clone()).to_string();
    let per_workflow = i64::try_from(filter.per_workflow).unwrap_or(i64::MAX);
    let max_total = i64::try_from(filter.max_total).unwrap_or(i64::MAX);
    let mut statement = conn.prepare_cached(sql)?;
    let rows = statement
        .query_map(
            params![
                states,
                filter.workflow_name,
                per_workflow,
                max_total,
                autumn_harvest::canary::CANARY_WORKFLOW_NAME_PREFIX,
            ],
            |row| {
                Ok((
                    row.get::<_, String>(0)?,
                    row.get::<_, String>(1)?,
                    row.get::<_, String>(2)?,
                    row.get::<_, String>(3)?,
                    row.get::<_, Option<String>>(4)?,
                    row.get::<_, i64>(5)?,
                    row.get::<_, i64>(6)?,
                    (row.get::<_, Option<String>>(7)?, row.get::<_, String>(8)?),
                ))
            },
        )?
        .collect::<Result<Vec<_>, _>>()?;
    rows.into_iter()
        .map(
            |(
                exec_id,
                workflow_name,
                workflow_id,
                state,
                parent,
                started_at,
                total,
                (headers, queue),
            )| {
                Ok(HistorySampleRow {
                    exec_id: parse_exec(&exec_id, "exec_id")?,
                    workflow_name,
                    workflow_id,
                    state,
                    parent: parent
                        .map(|parent| parse_exec(&parent, "parent_exec_id"))
                        .transpose()?,
                    context_headers: crate::store::parse_stored_headers(headers.as_deref())?,
                    queue_name: queue,
                    started_at: autumn_harvest::time::from_microsecond_clamped(started_at),
                    in_flight_total: u64::try_from(total).unwrap_or(0),
                })
            },
        )
        .collect()
}
