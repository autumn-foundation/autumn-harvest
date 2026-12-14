//! The runs that this connection seals.
//!
//! A run can end outside its own cycle. A terminate, a timeout and a cancel
//! from another run are such ends. So are a cascade to a child and a start
//! that replaces its prior. Each end moves `state` from `RUNNING` or
//! `PAUSED` to a terminal state. A trigger of this connection records the
//! run, so the runtime can drop its cached history and its resident. A pause
//! and a resume are no end, so the trigger skips them.
//!
//! The table and the trigger are `TEMP`. Only this connection sees them, and
//! the file keeps no trace of them. A row that a seal writes rolls back with
//! the seal. A write of another connection changes `PRAGMA data_version`, and
//! the history cache drops every resident then.

use autumn_harvest::types::ExecutionId;
use rusqlite::Connection;

use crate::error::{SqliteError, SqliteResult};

/// The table and the trigger that record each sealed run.
pub(super) const INSTALL: &str = "
CREATE TEMP TABLE IF NOT EXISTS harvest_sealed_runs (exec_id TEXT NOT NULL);
CREATE TEMP TRIGGER IF NOT EXISTS harvest_sealed_runs_trg
AFTER UPDATE OF state ON harvest_executions
WHEN OLD.state IN ('RUNNING', 'PAUSED') AND NEW.state NOT IN ('RUNNING', 'PAUSED')
BEGIN
    INSERT INTO harvest_sealed_runs (exec_id) VALUES (NEW.exec_id);
END;";

/// Take the runs sealed since the last call.
pub(super) fn drain(conn: &Connection) -> SqliteResult<Vec<ExecutionId>> {
    let mut stmt = conn.prepare_cached("DELETE FROM temp.harvest_sealed_runs RETURNING exec_id")?;
    let rows = stmt.query_map([], |row| row.get::<_, String>(0))?;
    let mut out = Vec::new();
    for r in rows {
        out.push(r?.parse().map_err(|_| SqliteError::corrupt("exec_id"))?);
    }
    Ok(out)
}
