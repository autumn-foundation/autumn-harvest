//! The run changes that the writer connection records for its readers.
//!
//! Postgres sends a `NOTIFY` on the events channel for each append. It
//! sends one for a triage change and one for a search attribute upsert too.
//! A reader of the execution event stream and of the change stream wakes on
//! them. `SQLite` has no `NOTIFY`, so the runtime records the same changes
//! in a table of its connection. The plugin drains the table after each
//! command and each drive pass, and gives the notes to its stream hub.

use autumn_harvest::ExecutionId;
use rusqlite::Connection;

use crate::error::{SqliteError, SqliteResult};

/// The table and the triggers that record each change.
///
/// The table is `TEMP`, so only the writer connection sees it. A note
/// rolls back with the write that made it, so a reader never wakes on a
/// change that did not commit. A triage trigger fires only on a real
/// change, as the Postgres triage does. An upsert of search attributes
/// always notifies, as on Postgres.
const INSTALL: &str = "
CREATE TEMP TABLE IF NOT EXISTS harvest_change_notes (
    exec_id TEXT NOT NULL,
    kind TEXT NOT NULL
);
CREATE TEMP TRIGGER IF NOT EXISTS harvest_change_notes_events_trg
AFTER INSERT ON harvest_events
BEGIN
    INSERT INTO harvest_change_notes (exec_id, kind) VALUES (NEW.exec_id, 'events');
END;
CREATE TEMP TRIGGER IF NOT EXISTS harvest_change_notes_triage_trg
AFTER UPDATE OF owner, severity, triage_note ON harvest_executions
WHEN OLD.owner IS NOT NEW.owner
    OR OLD.severity IS NOT NEW.severity
    OR OLD.triage_note IS NOT NEW.triage_note
BEGIN
    INSERT INTO harvest_change_notes (exec_id, kind) VALUES (NEW.exec_id, 'row');
END;
CREATE TEMP TRIGGER IF NOT EXISTS harvest_change_notes_attrs_trg
AFTER UPDATE OF search_attrs ON harvest_executions
BEGIN
    INSERT INTO harvest_change_notes (exec_id, kind) VALUES (NEW.exec_id, 'row');
END;";

/// Drop the triggers first, then the table that they write.
const UNINSTALL: &str = "
DROP TRIGGER IF EXISTS temp.harvest_change_notes_events_trg;
DROP TRIGGER IF EXISTS temp.harvest_change_notes_triage_trg;
DROP TRIGGER IF EXISTS temp.harvest_change_notes_attrs_trg;
DROP TABLE IF EXISTS temp.harvest_change_notes;";

/// Whether a runtime records the change notes. A struct with many `bool`
/// fields reads badly, so the runtime keeps this enum.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Recording {
    /// The runtime records no note. This is the default.
    Off,
    /// The triggers of [`install`] record each change.
    On,
}

/// What changed in a run.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
#[non_exhaustive]
pub enum ChangeKind {
    /// Events were appended to the history of the run.
    Events,
    /// A list column of the run row changed: a triage tag or the search
    /// attributes. Postgres sends a wake with no event for it.
    Row,
}

/// The changes of one run since the last drain.
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub struct ChangeNote {
    /// The run that changed.
    pub exec: ExecutionId,
    /// What changed.
    pub kind: ChangeKind,
    /// The number of changes: the appended events, or the row updates.
    pub count: u64,
}

impl ChangeNote {
    /// A note of `count` changes of `kind` to `exec`.
    #[must_use]
    pub const fn new(exec: ExecutionId, kind: ChangeKind, count: u64) -> Self {
        Self { exec, kind, count }
    }
}

/// Start to record the changes on `conn`.
///
/// # Errors
///
/// Returns [`SqliteError::Sqlite`](crate::SqliteError::Sqlite) when
/// `SQLite` refuses a statement.
pub(crate) fn install(conn: &Connection) -> SqliteResult<()> {
    conn.execute_batch(INSTALL)?;
    Ok(())
}

/// Stop to record the changes on `conn`, and drop the notes not drained.
///
/// # Errors
///
/// As [`install`].
pub(crate) fn uninstall(conn: &Connection) -> SqliteResult<()> {
    conn.execute_batch(UNINSTALL)?;
    Ok(())
}

/// Take the notes recorded since the last drain, oldest run first.
///
/// Most calls find the table empty. A `DELETE` opens a write transaction on
/// the `TEMP` database even then. So the drain reads first, and deletes only
/// when it read a row.
///
/// # Errors
///
/// Returns [`SqliteError::Sqlite`](crate::SqliteError::Sqlite) when the
/// read or the delete fails.
pub(crate) fn drain(conn: &Connection) -> SqliteResult<Vec<ChangeNote>> {
    let mut stmt = conn.prepare_cached(
        "SELECT exec_id, kind, count(*) FROM temp.harvest_change_notes \
         GROUP BY exec_id, kind ORDER BY min(rowid)",
    )?;
    let rows = stmt.query_map([], |row| {
        Ok((
            row.get::<_, String>(0)?,
            row.get::<_, String>(1)?,
            row.get::<_, i64>(2)?,
        ))
    })?;
    let mut out = Vec::new();
    for r in rows {
        let (exec, kind, count) = r?;
        let exec = exec.parse().map_err(|_| SqliteError::corrupt("exec_id"))?;
        let kind = match kind.as_str() {
            "events" => ChangeKind::Events,
            "row" => ChangeKind::Row,
            _ => return Err(SqliteError::corrupt("kind")),
        };
        let count = u64::try_from(count).map_err(|_| SqliteError::corrupt("count"))?;
        out.push(ChangeNote::new(exec, kind, count));
    }
    if !out.is_empty() {
        conn.prepare_cached("DELETE FROM temp.harvest_change_notes")?
            .execute([])?;
    }
    Ok(out)
}
