//! The stored side of payload-codec key rotation.

use jiff::Timestamp;
use rusqlite::Connection;

use crate::error::{SqliteError, SqliteResult};

fn not_ported() -> SqliteError {
    SqliteError::Unsupported("codec key rotation".to_owned())
}

/// Write `candidate` over the event row `rowid` only if it still holds
/// `original`.
///
/// # Errors
///
/// Returns [`SqliteError::Unsupported`] for now.
#[doc(hidden)]
pub fn compare_and_swap_event(
    _conn: &mut Connection,
    _rowid: i64,
    _original: &str,
    _candidate: &str,
) -> SqliteResult<bool> {
    Err(not_ported())
}

/// Persist the absolute state of a rotation pass.
///
/// # Errors
///
/// Returns [`SqliteError::Unsupported`] for now.
#[doc(hidden)]
pub fn write_cursor(
    _conn: &Connection,
    _active_key_id: &str,
    _last_event_id: i64,
    _rows_reencrypted: i64,
    _unresolved_rows: i64,
    _completed_at: Option<Timestamp>,
    _now: Timestamp,
) -> SqliteResult<bool> {
    Err(not_ported())
}
