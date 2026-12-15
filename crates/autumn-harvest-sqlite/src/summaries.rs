//! The summary tier of retention, as on Postgres.

use std::collections::BTreeMap;

use autumn_harvest::retention::SummaryQuery;
use jiff::Timestamp;
use rusqlite::Connection;
use serde_json::Value;

use crate::error::{SqliteError, SqliteResult};

/// One row of `harvest_execution_summaries`: a run that a purge removed.
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub struct SummaryRow {
    /// The id of the removed run.
    pub exec_id: String,
    /// The workflow type.
    pub workflow_name: String,
    /// The business workflow id.
    pub workflow_id: String,
    /// The terminal state.
    pub state: String,
    /// The start time of the run.
    pub started_at: Timestamp,
    /// The close time of the run.
    pub completed_at: Timestamp,
    /// The run time in milliseconds.
    pub duration_ms: Option<i64>,
    /// The search attributes of the run.
    pub search_attrs: Option<Value>,
    /// The captured result, or a typed marker.
    pub result: Option<Value>,
    /// The captured error text.
    pub error: Option<String>,
    /// The parent run of a child.
    pub parent_exec_id: Option<String>,
    /// The time of the purge that wrote the row.
    pub summarized_at: Timestamp,
}

/// See [`SqliteReader::list_summaries`](crate::SqliteReader::list_summaries).
pub fn list(
    _conn: &Connection,
    _query: &SummaryQuery,
    _limit: u32,
) -> SqliteResult<Vec<SummaryRow>> {
    Err(SqliteError::InvalidFilter("no summary table".to_owned()))
}

/// Remove the summaries past `age`.
pub fn purge_expired(
    _conn: &mut Connection,
    _now_micros: i64,
    _age: std::time::Duration,
    _dry_run: bool,
) -> SqliteResult<BTreeMap<String, u64>> {
    Err(SqliteError::InvalidFilter("no summary table".to_owned()))
}
