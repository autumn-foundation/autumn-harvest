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
///
/// Most calls find the table empty. A `DELETE` opens a write transaction on
/// the `TEMP` database even then, and SQLite builds a new page cache for it.
/// So the drain reads first, and deletes only when it read a row.
pub(super) fn drain(conn: &Connection) -> SqliteResult<Vec<ExecutionId>> {
    let mut stmt =
        conn.prepare_cached("SELECT exec_id FROM temp.harvest_sealed_runs ORDER BY rowid")?;
    let rows = stmt.query_map([], |row| row.get::<_, String>(0))?;
    let mut out = Vec::new();
    for r in rows {
        out.push(r?.parse().map_err(|_| SqliteError::corrupt("exec_id"))?);
    }
    if !out.is_empty() {
        conn.prepare_cached("DELETE FROM temp.harvest_sealed_runs")?
            .execute([])?;
    }
    Ok(out)
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A connection with the one column pair that the trigger reads.
    fn conn() -> Connection {
        let conn = Connection::open_in_memory().unwrap();
        conn.execute_batch(
            "CREATE TABLE harvest_executions (exec_id TEXT NOT NULL, state TEXT NOT NULL);",
        )
        .unwrap();
        conn.execute_batch(INSTALL).unwrap();
        conn
    }

    fn running(conn: &Connection) -> ExecutionId {
        let exec = ExecutionId::new();
        conn.execute(
            "INSERT INTO harvest_executions (exec_id, state) VALUES (?1, 'RUNNING')",
            [exec.to_string()],
        )
        .unwrap();
        exec
    }

    fn seal(conn: &Connection, exec: ExecutionId) {
        conn.execute(
            "UPDATE harvest_executions SET state = 'COMPLETED' WHERE exec_id = ?1",
            [exec.to_string()],
        )
        .unwrap();
    }

    #[test]
    fn an_empty_drain_returns_nothing() {
        let conn = conn();
        running(&conn);
        assert_eq!(drain(&conn).unwrap(), Vec::<ExecutionId>::new());
        assert_eq!(drain(&conn).unwrap(), Vec::<ExecutionId>::new());
    }

    #[test]
    fn each_seal_is_drained_once() {
        let conn = conn();
        let a = running(&conn);
        let b = running(&conn);
        let c = running(&conn);
        seal(&conn, a);
        seal(&conn, b);
        assert_eq!(drain(&conn).unwrap(), vec![a, b]);
        assert_eq!(drain(&conn).unwrap(), Vec::<ExecutionId>::new());
        seal(&conn, c);
        assert_eq!(drain(&conn).unwrap(), vec![c]);
        assert_eq!(drain(&conn).unwrap(), Vec::<ExecutionId>::new());
    }

    #[test]
    fn a_rolled_back_seal_is_not_drained() {
        let mut conn = conn();
        let exec = running(&conn);
        {
            let tx = conn.transaction().unwrap();
            seal(&tx, exec);
            drop(tx);
        }
        assert_eq!(drain(&conn).unwrap(), Vec::<ExecutionId>::new());
        seal(&conn, exec);
        assert_eq!(drain(&conn).unwrap(), vec![exec]);
    }
}
