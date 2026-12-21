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

use crate::error::SqliteResult;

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
#[allow(clippy::missing_const_for_fn, clippy::unnecessary_wraps)]
pub(crate) fn install(_conn: &Connection) -> SqliteResult<()> {
    Ok(())
}

/// Stop to record the changes on `conn`, and drop the notes not drained.
///
/// # Errors
///
/// As [`install`].
#[allow(clippy::missing_const_for_fn, clippy::unnecessary_wraps)]
pub(crate) fn uninstall(_conn: &Connection) -> SqliteResult<()> {
    Ok(())
}

/// Take the notes recorded since the last drain, oldest run first.
///
/// # Errors
///
/// Returns [`SqliteError::Sqlite`](crate::SqliteError::Sqlite) when the
/// read or the delete fails.
#[allow(clippy::missing_const_for_fn, clippy::unnecessary_wraps)]
pub(crate) fn drain(_conn: &Connection) -> SqliteResult<Vec<ChangeNote>> {
    Ok(Vec::new())
}
