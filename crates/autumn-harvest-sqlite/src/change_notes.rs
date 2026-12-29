//! The run changes that the writer connection records for its readers.
//!
//! Postgres sends a `NOTIFY` on the events channel for each append. It
//! sends one for a triage change and one for a search attribute upsert too.
//! A reader of the execution event stream and of the change stream wakes on
//! them. `SQLite` has no `NOTIFY`, so the runtime records the same changes
//! in a table of its connection. The plugin drains the table after each
//! command and each drive pass, and gives the notes to its stream hub.

use autumn_harvest::ExecutionId;
use rusqlite::{Connection, OptionalExtension as _};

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

/// The new events that a reader of another process finds after its
/// cursor.
///
/// The notes above reach the writer connection only. A process that does
/// not drive the file reads the events table instead. Each read counts the
/// runs that gained an event after the cursor, as one drain counts the
/// runs that it names.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub struct EventCursorRead {
    /// The runs that gained an event after the old cursor.
    pub runs: u64,
    /// The highest event `rowid` now. The next read starts after it.
    pub cursor: i64,
    /// Whether the highest `rowid` fell below the old cursor. A `VACUUM`
    /// or a delete of the newest rows does that. The reader then cannot
    /// count the changes, so it counts one change.
    pub rewound: bool,
}

impl crate::SqliteReader {
    /// The highest event `rowid` of the file, or 0 for no event. It is the
    /// first cursor of [`runs_changed_after`](Self::runs_changed_after).
    ///
    /// # Errors
    ///
    /// Returns [`SqliteError::Sqlite`](crate::SqliteError::Sqlite) when the
    /// read fails.
    pub fn event_cursor(&self) -> SqliteResult<i64> {
        event_cursor(&self.conn)
    }

    /// The runs that gained an event after `cursor`, and the next cursor.
    ///
    /// # Errors
    ///
    /// Returns [`SqliteError::Sqlite`](crate::SqliteError::Sqlite) when the
    /// read fails.
    pub fn runs_changed_after(&self, cursor: i64) -> SqliteResult<EventCursorRead> {
        runs_changed_after(&self.conn, cursor)
    }

    /// The count of the run row changes that appended no event: a triage
    /// change or a search attribute upsert. A reader of another process
    /// compares two reads. A file that the writer did not migrate yet
    /// reads 0.
    ///
    /// # Errors
    ///
    /// Returns [`SqliteError::Sqlite`](crate::SqliteError::Sqlite) when the
    /// read fails.
    pub fn row_mark(&self) -> SqliteResult<i64> {
        row_mark(&self.conn)
    }
}

/// The count of the row changes, or 0 for a file with no count table.
fn row_mark(conn: &Connection) -> SqliteResult<i64> {
    let mut stmt = match conn.prepare_cached("SELECT seq FROM harvest_row_marks WHERE id = 1") {
        Ok(stmt) => stmt,
        Err(rusqlite::Error::SqliteFailure(_, Some(message)))
            if message.contains("no such table") =>
        {
            return Ok(0);
        }
        Err(error) => return Err(error.into()),
    };
    let seq = stmt.query_row([], |row| row.get::<_, i64>(0)).optional()?;
    Ok(seq.unwrap_or(0))
}

/// The highest event `rowid`, or 0 for no event.
fn event_cursor(conn: &Connection) -> SqliteResult<i64> {
    let mut stmt = conn.prepare_cached("SELECT COALESCE(max(rowid), 0) FROM harvest_events")?;
    Ok(stmt.query_row([], |row| row.get(0))?)
}

/// The runs with an event after `cursor`. The `rowid` range is a search on
/// the table, so a read costs the new rows only.
fn runs_changed_after(conn: &Connection, cursor: i64) -> SqliteResult<EventCursorRead> {
    let mut stmt = conn.prepare_cached(
        "SELECT count(DISTINCT exec_id), COALESCE(max(rowid), 0) FROM harvest_events \
         WHERE rowid > ?1",
    )?;
    let (runs, top) = stmt.query_row([cursor], |row| {
        Ok((row.get::<_, i64>(0)?, row.get::<_, i64>(1)?))
    })?;
    if top > 0 {
        let runs = u64::try_from(runs).map_err(|_| SqliteError::corrupt("count"))?;
        return Ok(EventCursorRead {
            runs,
            cursor: top,
            rewound: false,
        });
    }
    let now = event_cursor(conn)?;
    Ok(EventCursorRead {
        runs: 0,
        cursor: now,
        rewound: now < cursor,
    })
}
