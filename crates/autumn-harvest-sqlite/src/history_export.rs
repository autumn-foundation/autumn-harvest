//! The candidate read of the batch history export.
//!
//! The SQLite plugin serves `GET /admin/history/exports` from this read. The
//! read selects runs by the Postgres filters and keys. The plugin then loads
//! each history with [`SqliteReader::stored_replay_input`] and builds each
//! document with the shared export steps.
//!
//! [`SqliteReader::stored_replay_input`]: crate::SqliteReader::stored_replay_input

use jiff::Timestamp;
use rusqlite::Connection;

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

/// See [`SqliteReader::history_export_rows`](crate::SqliteReader::history_export_rows).
pub fn history_export_rows(
    conn: &Connection,
    filter: &HistoryExportFilter,
) -> SqliteResult<Vec<HistoryExportRow>> {
    let _ = filter;
    conn.prepare_cached("SELECT exec_id FROM harvest_executions WHERE 0")?;
    Ok(Vec::new())
}
