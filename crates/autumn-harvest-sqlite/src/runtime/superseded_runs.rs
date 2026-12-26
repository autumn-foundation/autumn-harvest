//! The runs that a start of this connection supersedes or replaces.
//!
//! A start with a latest-wins concurrency key sheds the oldest open runs of
//! its key. A start under a reuse policy that replaces a live prior ends that
//! prior. Postgres counts the metrics of each such run after its start
//! commits, and counts nothing on a rollback. This backend keeps the same
//! rule with a `TEMP` table:
//!
//! - The start inserts one row for each run that it sheds or replaces.
//! - The runtime drains the table after each commit, and counts each row.
//! - A row rolls back with its start, so a rollback counts nothing.
//!
//! A paused run that a supersede sheds ends `CANCELLED` in the start
//! transaction. Postgres counts that end with the supersede, so the drain
//! counts it too. A running run ends at its next cycle, and that cycle counts
//! its end. A replaced prior ends in the start transaction, so the drain
//! counts its end. Only a supersede counts `harvest.concurrency.superseded`.

use autumn_harvest::ExecutionId;
use rusqlite::Connection;

use crate::error::{SqliteError, SqliteResult};

/// The table that records each superseded or replaced run.
pub(super) const INSTALL: &str = "
CREATE TEMP TABLE IF NOT EXISTS harvest_superseded_runs (
    exec_id       TEXT    NOT NULL,
    workflow_name TEXT    NOT NULL,
    queue_name    TEXT    NOT NULL,
    ended         INTEGER NOT NULL,
    shed          INTEGER NOT NULL
);";

/// One run that a start superseded or replaced.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) struct Superseded {
    /// The run.
    pub exec: ExecutionId,
    /// The workflow type of the run.
    pub workflow_name: String,
    /// The queue of the run, the `queue` label of its terminal.
    pub queue_name: String,
    /// Whether the start ended the run at once.
    pub ended: bool,
    /// Whether a latest-wins supersede shed the run. A replace is no
    /// supersede.
    pub shed: bool,
}

/// Record that a start superseded the run `exec`. `ended` tells whether the
/// supersede ended the run in the same transaction. The row copies the type
/// and the queue of the run, which label its metrics.
///
/// # Errors
///
/// Returns a persistence error.
pub(super) fn record(conn: &Connection, exec: ExecutionId, ended: bool) -> SqliteResult<()> {
    insert(conn, exec, ended, true)
}

/// Record that a start ended its live prior `exec` to replace it.
///
/// # Errors
///
/// Returns a persistence error.
pub(super) fn record_replaced(conn: &Connection, exec: ExecutionId) -> SqliteResult<()> {
    insert(conn, exec, true, false)
}

fn insert(conn: &Connection, exec: ExecutionId, ended: bool, shed: bool) -> SqliteResult<()> {
    conn.prepare_cached(
        "INSERT INTO temp.harvest_superseded_runs \
         (exec_id, workflow_name, queue_name, ended, shed) \
         SELECT exec_id, workflow_name, queue_name, ?2, ?3 FROM harvest_executions \
         WHERE exec_id = ?1",
    )?
    .execute(rusqlite::params![exec.to_string(), ended, shed])?;
    Ok(())
}

/// Take the runs superseded or replaced since the last call.
///
/// Most calls find the table empty. So the drain reads first, and deletes
/// only when it read a row, as the sealed run drain does.
///
/// # Errors
///
/// Returns a persistence error.
pub(super) fn drain(conn: &Connection) -> SqliteResult<Vec<Superseded>> {
    let rows: Vec<(String, String, String, bool, bool)> = conn
        .prepare_cached(
            "SELECT exec_id, workflow_name, queue_name, ended, shed \
             FROM temp.harvest_superseded_runs ORDER BY rowid",
        )?
        .query_map([], |row| {
            Ok((
                row.get(0)?,
                row.get(1)?,
                row.get(2)?,
                row.get(3)?,
                row.get(4)?,
            ))
        })?
        .collect::<Result<_, _>>()?;
    if rows.is_empty() {
        return Ok(Vec::new());
    }
    conn.prepare_cached("DELETE FROM temp.harvest_superseded_runs")?
        .execute([])?;
    rows.into_iter()
        .map(|(id, workflow_name, queue_name, ended, shed)| {
            Ok(Superseded {
                exec: id.parse().map_err(|_| SqliteError::corrupt("exec_id"))?,
                workflow_name,
                queue_name,
                ended,
                shed,
            })
        })
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A connection with the table and one run row for each of `runs`, as
    /// `(workflow_name, queue_name)`.
    fn conn(runs: &[(&str, &str)]) -> (Connection, Vec<ExecutionId>) {
        let conn = Connection::open_in_memory().unwrap();
        conn.execute_batch(INSTALL).unwrap();
        conn.execute_batch(
            "CREATE TABLE harvest_executions \
             (exec_id TEXT PRIMARY KEY, workflow_name TEXT NOT NULL, queue_name TEXT NOT NULL)",
        )
        .unwrap();
        let ids = runs
            .iter()
            .map(|(name, queue)| {
                let id = ExecutionId::new();
                conn.execute(
                    "INSERT INTO harvest_executions VALUES (?1, ?2, ?3)",
                    rusqlite::params![id.to_string(), name, queue],
                )
                .unwrap();
                id
            })
            .collect();
        (conn, ids)
    }

    fn superseded(exec: ExecutionId, (name, queue): (&str, &str), ended: bool) -> Superseded {
        Superseded {
            exec,
            workflow_name: name.to_string(),
            queue_name: queue.to_string(),
            ended,
            shed: true,
        }
    }

    #[test]
    fn each_record_is_drained_once() {
        let (conn, ids) = conn(&[("a", "default"), ("b", "bulk")]);
        assert_eq!(drain(&conn).unwrap(), Vec::<Superseded>::new());
        record(&conn, ids[0], false).unwrap();
        record(&conn, ids[1], true).unwrap();
        assert_eq!(
            drain(&conn).unwrap(),
            vec![
                superseded(ids[0], ("a", "default"), false),
                superseded(ids[1], ("b", "bulk"), true)
            ]
        );
        assert_eq!(drain(&conn).unwrap(), Vec::<Superseded>::new());
    }

    #[test]
    fn a_replaced_prior_is_ended_and_not_superseded() {
        let (conn, ids) = conn(&[("a", "default")]);
        record_replaced(&conn, ids[0]).unwrap();
        assert_eq!(
            drain(&conn).unwrap(),
            vec![Superseded {
                shed: false,
                ..superseded(ids[0], ("a", "default"), true)
            }]
        );
    }

    #[test]
    fn a_rolled_back_record_is_not_drained() {
        let (mut conn, ids) = conn(&[("a", "default")]);
        {
            let tx = conn.transaction().unwrap();
            record(&tx, ids[0], false).unwrap();
            drop(tx);
        }
        assert_eq!(drain(&conn).unwrap(), Vec::<Superseded>::new());
    }
}
