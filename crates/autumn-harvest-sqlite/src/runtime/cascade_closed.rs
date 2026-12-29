//! The detached children that a parent-close cascade of this connection
//! closes.
//!
//! A parent-close cascade seals a live detached child in the transaction
//! that closes its parent. Postgres records the terminal counter of such a
//! child and reports its unfinished update handlers after the commit, as the
//! cross-shard cascade does. This backend keeps the same rule with a `TEMP`
//! table:
//!
//! - The cascade inserts one row for each child that it seals.
//! - The runtime drains the table after each commit, and records each row.
//! - A row rolls back with its cascade, so a rollback records nothing.

use autumn_harvest::ExecutionId;
use autumn_harvest::telemetry::WorkflowStatus;
use autumn_harvest::types::ParentClosePolicy;
use rusqlite::Connection;

use crate::error::{SqliteError, SqliteResult};

/// The table that records each child that a cascade closes.
pub(super) const INSTALL: &str = "
CREATE TEMP TABLE IF NOT EXISTS harvest_cascade_closed (
    exec_id       TEXT    NOT NULL,
    workflow_name TEXT    NOT NULL,
    queue_name    TEXT    NOT NULL,
    terminated    INTEGER NOT NULL
);";

/// One child that a cascade closed.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) struct CascadeClosed {
    /// The child run.
    pub exec: ExecutionId,
    /// The workflow type of the child.
    pub workflow_name: String,
    /// The queue of the child, the `queue` label of its terminal.
    pub queue_name: String,
    /// The terminal outcome: `Terminated` for a `terminate` policy, else
    /// `Cancelled`, as the cross-shard cascade records them.
    pub status: WorkflowStatus,
}

/// Record that a cascade closed the child `exec` with `policy`. The row
/// copies the type and the queue of the child, which label its metrics.
///
/// A connection without the table records nothing. Only the runtime
/// connection drains the table, and only it installs it.
///
/// # Errors
///
/// Returns a persistence error.
pub fn record(conn: &Connection, exec: ExecutionId, policy: ParentClosePolicy) -> SqliteResult<()> {
    if !installed(conn)? {
        return Ok(());
    }
    conn.prepare_cached(
        "INSERT INTO temp.harvest_cascade_closed \
         (exec_id, workflow_name, queue_name, terminated) \
         SELECT exec_id, workflow_name, queue_name, ?2 FROM harvest_executions \
         WHERE exec_id = ?1",
    )?
    .execute(rusqlite::params![
        exec.to_string(),
        policy == ParentClosePolicy::Terminate
    ])?;
    Ok(())
}

/// Whether this connection has the table.
fn installed(conn: &Connection) -> SqliteResult<bool> {
    Ok(conn
        .prepare_cached(
            "SELECT 1 FROM sqlite_temp_master WHERE type = 'table' \
             AND name = 'harvest_cascade_closed'",
        )?
        .exists([])?)
}

/// Take the children closed since the last call, in close order.
///
/// Most calls find the table empty. The drain reads first, and deletes only
/// when it read a row, as `sealed_runs::drain` does.
///
/// # Errors
///
/// Returns a persistence error, or [`SqliteError::Corrupt`] for a bad id.
pub(super) fn drain(conn: &Connection) -> SqliteResult<Vec<CascadeClosed>> {
    let mut stmt = conn.prepare_cached(
        "SELECT exec_id, workflow_name, queue_name, terminated \
         FROM temp.harvest_cascade_closed ORDER BY rowid",
    )?;
    let rows = stmt.query_map([], |row| {
        Ok((
            row.get::<_, String>(0)?,
            row.get::<_, String>(1)?,
            row.get::<_, String>(2)?,
            row.get::<_, bool>(3)?,
        ))
    })?;
    let mut out = Vec::new();
    for row in rows {
        let (exec, workflow_name, queue_name, terminated) = row?;
        out.push(CascadeClosed {
            exec: exec.parse().map_err(|_| SqliteError::corrupt("exec_id"))?,
            workflow_name,
            queue_name,
            status: if terminated {
                WorkflowStatus::Terminated
            } else {
                WorkflowStatus::Cancelled
            },
        });
    }
    if !out.is_empty() {
        conn.prepare_cached("DELETE FROM temp.harvest_cascade_closed")?
            .execute([])?;
    }
    Ok(out)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn conn(installed: bool) -> Connection {
        let conn = Connection::open_in_memory().unwrap();
        conn.execute_batch(
            "CREATE TABLE harvest_executions \
             (exec_id TEXT NOT NULL, workflow_name TEXT NOT NULL, queue_name TEXT NOT NULL);",
        )
        .unwrap();
        if installed {
            conn.execute_batch(INSTALL).unwrap();
        }
        conn
    }

    fn add(conn: &Connection, exec: ExecutionId, name: &str) {
        conn.execute(
            "INSERT INTO harvest_executions VALUES (?1, ?2, 'q')",
            [exec.to_string(), name.to_owned()],
        )
        .unwrap();
    }

    #[test]
    fn a_drain_returns_each_closed_child_once_with_its_outcome() {
        let conn = conn(true);
        let (a, b) = (ExecutionId::new(), ExecutionId::new());
        add(&conn, a, "child_a");
        add(&conn, b, "child_b");
        record(&conn, a, ParentClosePolicy::RequestCancel).unwrap();
        record(&conn, b, ParentClosePolicy::Terminate).unwrap();
        let drained = drain(&conn).unwrap();
        assert_eq!(
            drained
                .iter()
                .map(|c| (c.exec, c.workflow_name.as_str(), c.status))
                .collect::<Vec<_>>(),
            [
                (a, "child_a", WorkflowStatus::Cancelled),
                (b, "child_b", WorkflowStatus::Terminated)
            ]
        );
        assert_eq!(drain(&conn).unwrap(), Vec::new());
    }

    #[test]
    fn a_connection_without_the_table_records_nothing() {
        let conn = conn(false);
        let a = ExecutionId::new();
        add(&conn, a, "child_a");
        record(&conn, a, ParentClosePolicy::RequestCancel).unwrap();
    }

    #[test]
    fn a_rolled_back_cascade_records_nothing() {
        let mut conn = conn(true);
        let a = ExecutionId::new();
        add(&conn, a, "child_a");
        let tx = conn.transaction().unwrap();
        record(&tx, a, ParentClosePolicy::RequestCancel).unwrap();
        drop(tx);
        assert_eq!(drain(&conn).unwrap(), Vec::new());
    }
}
