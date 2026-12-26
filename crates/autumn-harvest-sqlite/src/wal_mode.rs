//! The switch of a connection to the WAL journal mode.
//!
//! A new file starts in the rollback journal mode. The switch to WAL first
//! reads the file, and then asks for the write lock. `SQLite` does not call
//! the busy handler for that lock upgrade. So the switch fails at once with
//! `SQLITE_BUSY` while another connection holds the write lock. Two stores
//! that open one new file at once then race, and one open fails.
//!
//! [`enter`] tries the switch again until it succeeds. The busy timeout of
//! the connection bounds the retries, as it bounds each other wait.

use std::time::{Duration, Instant};

use rusqlite::{Connection, ErrorCode};

/// The first pause between two tries.
const FIRST_PAUSE: Duration = Duration::from_millis(1);

/// The longest pause between two tries.
const MAX_PAUSE: Duration = Duration::from_millis(50);

/// Switch `conn` to the WAL journal mode.
///
/// A busy or locked database makes it try again, with a pause that doubles
/// up to [`MAX_PAUSE`]. It stops when the busy timeout of `conn` expires,
/// and returns the last error. Set the busy timeout first. An in-memory
/// database keeps its `memory` mode, and the call succeeds.
///
/// # Errors
///
/// Returns the error of the last try. Returns an error at once when the
/// database is not busy or locked.
pub fn enter(conn: &Connection) -> rusqlite::Result<()> {
    let timeout: i64 = conn.query_row("PRAGMA busy_timeout", [], |row| row.get(0))?;
    let timeout = Duration::from_millis(u64::try_from(timeout).unwrap_or(0));
    let deadline = Instant::now() + timeout;
    let mut pause = FIRST_PAUSE;
    loop {
        let error = match conn.execute_batch("PRAGMA journal_mode = WAL;") {
            Ok(()) => return Ok(()),
            Err(error) => error,
        };
        let busy = matches!(
            error.sqlite_error_code(),
            Some(ErrorCode::DatabaseBusy | ErrorCode::DatabaseLocked)
        );
        let left = deadline.saturating_duration_since(Instant::now());
        if !busy || left.is_zero() {
            return Err(error);
        }
        std::thread::sleep(pause.min(left));
        pause = (pause * 2).min(MAX_PAUSE);
    }
}
