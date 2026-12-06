//! Statement traces for an embedder's SQL profile.
//!
//! An embedder such as littleguy profiles each SQL statement of its own
//! stores. The connection of a runtime is private, so its statements did
//! not show. [`SqliteRuntime::observe_statements`] and
//! [`SqliteReader::observe_statements`] close that gap. Each finished
//! statement of the connection calls the observer once with a
//! [`StatementTrace`].
//!
//! The observer sees the statement text with its placeholders, never a
//! bound value. It runs on the thread of the statement, inside the
//! statement's own call into `SQLite`. So it must not block, and it must not
//! touch the runtime.
//!
//! [`SqliteRuntime::observe_statements`]: crate::SqliteRuntime::observe_statements
//! [`SqliteReader::observe_statements`]: crate::SqliteReader::observe_statements

use std::time::Duration;

use rusqlite::trace::{TraceEvent, TraceEventCodes};
use rusqlite::{Connection, StatementStatus};

use crate::error::SqliteResult;

/// One statement that a connection of the engine finished.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct StatementTrace<'a> {
    /// The statement text, with its placeholders.
    pub sql: &'a str,
    /// The time of this run, as `SQLite` measures it.
    pub took: Duration,
    /// The runs of this prepared statement, this run included. A cached
    /// statement counts up. A statement that is prepared again for each
    /// call always reports 1.
    pub runs: u64,
    /// The full-scan steps of the prepared statement over all its runs.
    pub fullscan_steps: u64,
    /// The sorts of the prepared statement over all its runs.
    pub sorts: u64,
    /// The rows that automatic indexes took, over all runs.
    pub autoindex_rows: u64,
    /// The virtual machine steps of the prepared statement over all runs.
    pub vm_steps: u64,
}

/// Reads a counter of a statement. A negative counter reads as zero.
fn counter(statement: &rusqlite::trace::StmtRef<'_>, status: StatementStatus) -> u64 {
    u64::try_from(statement.get_status(status)).unwrap_or_default()
}

/// Registers `observe` on `conn`, in place of any observer before it.
pub(crate) fn observe<F>(conn: &mut Connection, mut observe: F) -> SqliteResult<()>
where
    F: FnMut(&StatementTrace<'_>) + Send + 'static,
{
    conn.trace_v2(
        TraceEventCodes::SQLITE_TRACE_PROFILE,
        Some(move |event: TraceEvent<'_>| {
            if let TraceEvent::Profile(statement, took) = event {
                let sql = statement.sql();
                observe(&StatementTrace {
                    sql: &sql,
                    took,
                    runs: counter(&statement, StatementStatus::Run),
                    fullscan_steps: counter(&statement, StatementStatus::FullscanStep),
                    sorts: counter(&statement, StatementStatus::Sort),
                    autoindex_rows: counter(&statement, StatementStatus::AutoIndex),
                    vm_steps: counter(&statement, StatementStatus::VmStep),
                });
            }
        }),
    )?;
    Ok(())
}

/// Removes the observer of `conn`.
pub(crate) fn stop(conn: &mut Connection) -> SqliteResult<()> {
    conn.trace_v2(TraceEventCodes::empty(), None::<fn(TraceEvent<'_>)>)?;
    Ok(())
}
