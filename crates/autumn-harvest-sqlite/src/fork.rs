//! The stored rows that a fork reads.
//!
//! [`SqliteRuntime::fork`](crate::SqliteRuntime::fork) and the serving of a
//! recorded fork run these statements in the transaction of the single
//! writer.

use autumn_harvest::ExecutionId;
use rusqlite::{Connection, OptionalExtension, params};
use serde_json::Value;

use crate::error::{SqliteError, SqliteResult};

/// Whether the record source `source` exists and its input is not erased.
///
/// A source that retention deleted, or that an erasure reached, has no
/// record. A recorded fork then fails closed, as on Postgres.
///
/// # Errors
///
/// Returns a persistence error, or [`SqliteError::Corrupt`] for an
/// unreadable input.
pub fn record_is_readable(conn: &Connection, source: ExecutionId) -> SqliteResult<bool> {
    let input: Option<String> = conn
        .prepare_cached("SELECT input_json FROM harvest_executions WHERE exec_id = ?1")?
        .query_row(params![source.to_string()], |r| r.get(0))
        .optional()?;
    let Some(input) = input else {
        return Ok(false);
    };
    let input: Value =
        serde_json::from_str(&input).map_err(|_| SqliteError::corrupt("input_json"))?;
    Ok(!autumn_harvest::erase::execution_input_is_erased(&input))
}
