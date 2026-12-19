//! The stored triage tags and legal hold of a run.
//!
//! The columns are those of the Postgres execution row. `owner`, `severity`
//! and `triage_note` hold operator tags. The four `legal_hold_*` columns
//! hold one hold. The two hold times hold epoch microseconds, as
//! `paused_at` does.
//!
//! No write here touches `harvest_events`. So a triage or hold write never
//! changes what a replay reads.

use autumn_harvest::ExecutionId;
use rusqlite::{Connection, OptionalExtension, params};

use crate::error::{SqliteError, SqliteResult};

/// The triage tags of one run: owner, severity and note.
pub type TriageRow = (Option<String>, Option<String>, Option<String>);

/// The legal hold columns of one run.
#[derive(Debug)]
pub struct HoldRow {
    /// When the hold was placed, in epoch microseconds.
    pub set_at: Option<i64>,
    /// When the hold expires, in epoch microseconds. `None` holds forever.
    pub until: Option<i64>,
    /// The reason of the hold.
    pub reason: Option<String>,
    /// Who placed the hold.
    pub actor: Option<String>,
}

/// Read the triage tags of `exec`. An unknown id is
/// [`SqliteError::ExecutionNotFound`].
pub fn triage_row(conn: &Connection, exec: ExecutionId) -> SqliteResult<TriageRow> {
    conn.prepare_cached(
        "SELECT owner, severity, triage_note FROM harvest_executions WHERE exec_id = ?1",
    )?
    .query_row(params![exec.to_string()], |r| {
        Ok((r.get(0)?, r.get(1)?, r.get(2)?))
    })
    .optional()?
    .ok_or(SqliteError::ExecutionNotFound(exec))
}

/// Store the triage tags of `exec`. Each tag is set as given, so a `None`
/// clears it.
pub fn set_triage(conn: &Connection, exec: ExecutionId, tags: &TriageRow) -> SqliteResult<()> {
    conn.prepare_cached(
        "UPDATE harvest_executions SET owner = ?2, severity = ?3, triage_note = ?4 \
         WHERE exec_id = ?1",
    )?
    .execute(params![exec.to_string(), tags.0, tags.1, tags.2])?;
    Ok(())
}

/// Read the legal hold of `exec`. An unknown id is
/// [`SqliteError::ExecutionNotFound`].
pub fn hold_row(conn: &Connection, exec: ExecutionId) -> SqliteResult<HoldRow> {
    conn.prepare_cached(
        "SELECT legal_hold_set_at, legal_hold_until, legal_hold_reason, legal_hold_actor \
         FROM harvest_executions WHERE exec_id = ?1",
    )?
    .query_row(params![exec.to_string()], |r| {
        Ok(HoldRow {
            set_at: r.get(0)?,
            until: r.get(1)?,
            reason: r.get(2)?,
            actor: r.get(3)?,
        })
    })
    .optional()?
    .ok_or(SqliteError::ExecutionNotFound(exec))
}

/// Store the legal hold `hold` on `exec`. A hold with no fields clears it.
pub fn set_hold(conn: &Connection, exec: ExecutionId, hold: &HoldRow) -> SqliteResult<()> {
    conn.prepare_cached(
        "UPDATE harvest_executions SET legal_hold_set_at = ?2, legal_hold_until = ?3, \
           legal_hold_reason = ?4, legal_hold_actor = ?5 \
         WHERE exec_id = ?1",
    )?
    .execute(params![
        exec.to_string(),
        hold.set_at,
        hold.until,
        hold.reason,
        hold.actor
    ])?;
    Ok(())
}
