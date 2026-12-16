//! The run-default overrides that an operator stored.

use autumn_harvest::run_default_rules::RunDefaultChange;
use autumn_harvest::run_defaults::{RunDefaultOverride, RunDefaultsCache};
use rusqlite::Connection;

use crate::error::{SqliteError, SqliteResult};

fn unbuilt<T>() -> SqliteResult<T> {
    Err(SqliteError::Unsupported("run-default overrides".to_owned()))
}

/// Load every stored override.
///
/// # Errors
///
/// Not built yet.
pub fn load_rows(_conn: &Connection) -> SqliteResult<Vec<RunDefaultOverride>> {
    unbuilt()
}

/// Load the override of one type, if any.
///
/// # Errors
///
/// Not built yet.
pub fn get_row(
    _conn: &Connection,
    _workflow_name: &str,
) -> SqliteResult<Option<RunDefaultOverride>> {
    unbuilt()
}

/// Apply one change.
///
/// # Errors
///
/// Not built yet.
pub fn write(
    _conn: &Connection,
    _change: &RunDefaultChange<'_>,
) -> SqliteResult<Option<RunDefaultOverride>> {
    unbuilt()
}

/// Reload the workflow overrides of `cache`.
///
/// # Errors
///
/// Not built yet.
pub fn refresh(_cache: &RunDefaultsCache, _conn: &Connection) -> SqliteResult<()> {
    unbuilt()
}
