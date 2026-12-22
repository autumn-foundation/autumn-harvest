//! The runs that a start of this connection supersedes.
//!
//! A start with a latest-wins concurrency key sheds the oldest open runs of
//! its key. Postgres counts `harvest.concurrency.superseded` for each shed
//! run after its start commits, and counts nothing on a rollback. This
//! backend keeps the same rule with a `TEMP` table:
//!
//! - The supersede inserts one row for each run that it sheds.
//! - The runtime drains the table after each commit, and counts each row.
//! - A row rolls back with its start, so a rollback counts nothing.
//!
//! A paused run ends `CANCELLED` in the start transaction. Postgres counts
//! that end with the supersede, so the drain counts it too. A running run
//! ends at its next cycle, and that cycle counts its end.

use rusqlite::Connection;

use crate::error::SqliteResult;

/// The table that records each superseded run.
pub(super) const INSTALL: &str = "
CREATE TEMP TABLE IF NOT EXISTS harvest_superseded_runs (
    workflow_name TEXT    NOT NULL,
    ended         INTEGER NOT NULL
);";

/// One run that a start superseded.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) struct Superseded {
    /// The workflow type of the run.
    pub workflow_name: String,
    /// Whether the supersede ended the run at once.
    pub ended: bool,
}

/// Record that a start superseded a run of `workflow_name`. `ended` tells
/// whether the supersede ended the run in the same transaction.
///
/// # Errors
///
/// Returns a persistence error.
pub(super) fn record(conn: &Connection, workflow_name: &str, ended: bool) -> SqliteResult<()> {
    conn.prepare_cached(
        "INSERT INTO temp.harvest_superseded_runs (workflow_name, ended) VALUES (?1, ?2)",
    )?
    .execute(rusqlite::params![workflow_name, ended])?;
    Ok(())
}

/// Take the runs superseded since the last call.
///
/// Most calls find the table empty. So the drain reads first, and deletes
/// only when it read a row, as the sealed run drain does.
///
/// # Errors
///
/// Returns a persistence error.
pub(super) fn drain(conn: &Connection) -> SqliteResult<Vec<Superseded>> {
    let out: Vec<Superseded> = conn
        .prepare_cached(
            "SELECT workflow_name, ended FROM temp.harvest_superseded_runs ORDER BY rowid",
        )?
        .query_map([], |row| {
            Ok(Superseded {
                workflow_name: row.get(0)?,
                ended: row.get(1)?,
            })
        })?
        .collect::<Result<_, _>>()?;
    if !out.is_empty() {
        conn.prepare_cached("DELETE FROM temp.harvest_superseded_runs")?
            .execute([])?;
    }
    Ok(out)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn conn() -> Connection {
        let conn = Connection::open_in_memory().unwrap();
        conn.execute_batch(INSTALL).unwrap();
        conn
    }

    fn superseded(name: &str, ended: bool) -> Superseded {
        Superseded {
            workflow_name: name.to_string(),
            ended,
        }
    }

    #[test]
    fn each_record_is_drained_once() {
        let conn = conn();
        assert_eq!(drain(&conn).unwrap(), Vec::<Superseded>::new());
        record(&conn, "a", false).unwrap();
        record(&conn, "b", true).unwrap();
        assert_eq!(
            drain(&conn).unwrap(),
            vec![superseded("a", false), superseded("b", true)]
        );
        assert_eq!(drain(&conn).unwrap(), Vec::<Superseded>::new());
    }

    #[test]
    fn a_rolled_back_record_is_not_drained() {
        let mut conn = conn();
        {
            let tx = conn.transaction().unwrap();
            record(&tx, "a", false).unwrap();
            drop(tx);
        }
        assert_eq!(drain(&conn).unwrap(), Vec::<Superseded>::new());
    }
}
