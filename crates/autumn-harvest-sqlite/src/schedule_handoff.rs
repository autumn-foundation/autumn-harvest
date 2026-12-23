//! The handoff of a code schedule from one Harvest file to another.
//!
//! In slot mode the plugin moves each code schedule off the control file,
//! onto each slot file that the schedule targets. No one transaction spans
//! two files. So a durable handoff row carries the operator state between
//! them:
//!
//! ```text
//! control file, one transaction ─┬─ copy the pause and the override
//!                                │  into harvest_schedule_handoffs
//!                                └─ delete the schedule row
//! slot file, one transaction ────┬─ apply the override and the pause
//!                                └─ add a row to
//!                                   harvest_schedule_handoff_takes
//! ```
//!
//! A crash after the control transaction keeps the handoff row, so the next
//! open reads the state again. A crash before the slot transaction commits
//! leaves no take row, so the next open of the slot applies the state. Once
//! the slot transaction commits, its take row stops a second apply. So a
//! later operator change on the slot stays.
//!
//! The handoff row stays on the control file. The control file cannot see
//! each slot file, so it cannot tell when the last slot took the state. The
//! take rows make a kept handoff inert, and its target list keeps it off a
//! slot that a later widening adds.
//!
//! The owner of the control file moves each schedule and writes the mark
//! row of `harvest_schedule_handoff_marks` in one transaction. A standby
//! process sees the lock of the owner before that transaction commits. So
//! the standby reads [`state`] in one snapshot, and its slot files take
//! the moved state only once the handoff is complete:
//!
//! ```text
//! the mark row is there ───────────── complete, with each move
//! no mark row, and no row of a ────── complete: an owner of an older
//! schedule to move                    build moved each one, or none was there
//! no mark row, and a row to move ──── not complete: wait for the owner
//! ```

use autumn_harvest::schedule_patch::WorkflowSchedulePatch;
use autumn_harvest::types::ShardId;
use jiff::Timestamp;
use rusqlite::{Connection, params};

use crate::error::{SqliteError, SqliteResult};
use crate::schedule;

/// The operator override that a handoff carries.
#[derive(Debug, Clone)]
pub struct HandoffOverride {
    /// The fields that the override sets.
    pub fields: WorkflowSchedulePatch,
    /// The operator's stated reason, if any.
    pub reason: Option<String>,
    /// The actor that last changed the override.
    pub updated_by: String,
}

/// The operator state of a code schedule that left its file. See the
/// [module docs](self).
#[derive(Debug, Clone)]
pub struct ScheduleHandoff {
    /// The workflow name of the schedule.
    pub workflow_name: String,
    /// The id of this move. A take row names it, so a later move of the
    /// same name is taken again.
    pub handoff_id: String,
    /// The old row was paused.
    pub paused: bool,
    /// The reason of the pause of the old row.
    pub pause_reason: Option<String>,
    /// The override of the old row, if any.
    pub over: Option<HandoffOverride>,
    /// The slots that take the state, in ascending order.
    pub targets: Vec<ShardId>,
    /// When the old row left its file.
    pub handed_at: Timestamp,
}

/// Copy the pause and the override of `workflow_name` into a handoff row
/// for `targets`, and delete the schedule, in one transaction at `now`.
///
/// A new handoff of the name replaces the old one, with a new id.
///
/// # Errors
///
/// Returns [`SqliteError::ScheduleNotFound`] when no schedule exists, and
/// [`SqliteError::Sqlite`] when a write fails. Nothing is written then.
pub fn hand_off(
    conn: &Connection,
    workflow_name: &str,
    targets: &[ShardId],
    now: i64,
) -> SqliteResult<()> {
    let tx = conn.unchecked_transaction()?;
    hand_off_in(&tx, workflow_name, targets, now)?;
    tx.commit()?;
    Ok(())
}

/// Move each schedule of `moves` off the file, as [`hand_off`] does, then
/// mark the handoff complete, in one transaction at `now`.
///
/// Each move names a workflow and its target slots. The mark commits with
/// the moves, also when `moves` is empty. So a reader that sees the mark
/// sees each move.
///
/// # Errors
///
/// Returns [`SqliteError::ScheduleNotFound`] when a schedule of `moves`
/// does not exist, and [`SqliteError::Sqlite`] when a write fails. Nothing
/// is written then.
pub fn hand_off_all(
    conn: &Connection,
    moves: &[(String, Vec<ShardId>)],
    now: i64,
) -> SqliteResult<()> {
    let tx = conn.unchecked_transaction()?;
    for (workflow_name, targets) in moves {
        hand_off_in(&tx, workflow_name, targets, now)?;
    }
    tx.prepare_cached(
        "INSERT OR REPLACE INTO harvest_schedule_handoff_marks (id, completed_at) \
         VALUES (1, ?1)",
    )?
    .execute([now])?;
    tx.commit()?;
    Ok(())
}

/// Delete the mark of a complete handoff.
///
/// A file outside slot mode registers its code schedules again. So a later
/// return to slot mode moves them again, and a standby waits for that move.
///
/// # Errors
///
/// Returns [`SqliteError::Sqlite`] when the write fails.
pub fn clear_mark(conn: &Connection) -> SqliteResult<()> {
    conn.prepare_cached("DELETE FROM harvest_schedule_handoff_marks")?
        .execute([])?;
    Ok(())
}

/// The handoff state of a file, from one snapshot. See the
/// [module docs](self).
#[derive(Debug, Clone)]
pub struct ScheduleHandoffState {
    /// The owner of the file committed a complete handoff.
    pub marked: bool,
    /// The workflow names of the schedule rows that the file still holds.
    pub schedules: Vec<String>,
    /// Every handoff row of the file.
    pub handoffs: Vec<ScheduleHandoff>,
}

/// Read the mark, the schedule names and the handoff rows of the file in
/// one snapshot.
///
/// A table that an older file does not have reads as empty.
///
/// # Errors
///
/// Returns [`SqliteError::Corrupt`] for a stored value that does not
/// parse, and [`SqliteError::Sqlite`] when the read fails.
pub fn state(conn: &Connection) -> SqliteResult<ScheduleHandoffState> {
    let tx = conn.unchecked_transaction()?;
    let marked = has_table(&tx, "harvest_schedule_handoff_marks")?
        && tx
            .prepare_cached("SELECT EXISTS (SELECT 1 FROM harvest_schedule_handoff_marks)")?
            .query_row([], |row| row.get(0))?;
    let schedules = tx
        .prepare_cached("SELECT workflow_name FROM harvest_schedules ORDER BY workflow_name")?
        .query_map([], |row| row.get(0))?
        .collect::<Result<Vec<String>, _>>()?;
    let handoffs = if has_table(&tx, "harvest_schedule_handoffs")? {
        list(&tx)?
    } else {
        Vec::new()
    };
    tx.commit()?;
    Ok(ScheduleHandoffState {
        marked,
        schedules,
        handoffs,
    })
}

/// Whether the file holds the table `name`.
fn has_table(conn: &Connection, name: &str) -> SqliteResult<bool> {
    Ok(conn
        .prepare_cached(
            "SELECT EXISTS (SELECT 1 FROM sqlite_master WHERE type = 'table' AND name = ?1)",
        )?
        .query_row([name], |row| row.get(0))?)
}

/// The move of [`hand_off`], inside the transaction `tx`.
fn hand_off_in(
    tx: &Connection,
    workflow_name: &str,
    targets: &[ShardId],
    now: i64,
) -> SqliteResult<()> {
    let copied = tx
        .prepare_cached(
            "INSERT OR REPLACE INTO harvest_schedule_handoffs \
               (workflow_name, handoff_id, paused, pause_reason, override_fields_json, \
                override_reason, override_by, targets_json, handed_at) \
             SELECT s.workflow_name, ?2, s.paused, s.pause_reason, o.fields_json, o.reason, \
                    o.updated_by, ?3, ?4 \
             FROM harvest_schedules s \
             LEFT JOIN harvest_schedule_overrides o ON o.workflow_name = s.workflow_name \
             WHERE s.workflow_name = ?1",
        )?
        .execute(params![
            workflow_name,
            uuid::Uuid::new_v4().to_string(),
            serde_json::to_string(targets)?,
            now,
        ])?;
    if copied == 0 {
        return Err(SqliteError::ScheduleNotFound(workflow_name.to_string()));
    }
    // The copy above found the row, so the delete removes it.
    schedule::delete_in(tx, workflow_name)?;
    Ok(())
}

/// Every handoff row of the file, by workflow name.
///
/// # Errors
///
/// Returns [`SqliteError::Corrupt`] for a stored value that does not
/// parse, and [`SqliteError::Sqlite`] when the read fails.
pub fn list(conn: &Connection) -> SqliteResult<Vec<ScheduleHandoff>> {
    let mut statement = conn.prepare_cached(
        "SELECT workflow_name, handoff_id, paused, pause_reason, override_fields_json, \
           override_reason, override_by, targets_json, handed_at \
         FROM harvest_schedule_handoffs ORDER BY workflow_name",
    )?;
    let rows = statement.query_map([], |row| {
        Ok((
            ScheduleHandoff {
                workflow_name: row.get(0)?,
                handoff_id: row.get(1)?,
                paused: row.get(2)?,
                pause_reason: row.get(3)?,
                over: None,
                targets: Vec::new(),
                handed_at: Timestamp::UNIX_EPOCH,
            },
            row.get::<_, Option<String>>(4)?,
            (
                row.get::<_, Option<String>>(5)?,
                row.get::<_, Option<String>>(6)?,
            ),
            row.get::<_, String>(7)?,
            row.get::<_, i64>(8)?,
        ))
    })?;
    let mut handoffs = Vec::new();
    for row in rows {
        let (mut handoff, fields, (reason, updated_by), targets, handed_at) = row?;
        handoff.over = match fields {
            Some(fields) => Some(HandoffOverride {
                fields: schedule::override_fields(&fields, "harvest_schedule_handoffs")?,
                reason,
                updated_by: updated_by.unwrap_or_default(),
            }),
            None => None,
        };
        handoff.targets = serde_json::from_str(&targets)
            .map_err(|_| SqliteError::corrupt("harvest_schedule_handoffs.targets_json"))?;
        handoff.handed_at = Timestamp::from_millisecond(handed_at)
            .map_err(|_| SqliteError::corrupt("harvest_schedule_handoffs.handed_at"))?;
        handoffs.push(handoff);
    }
    Ok(handoffs)
}

/// Give the schedule row of `handoff` its carried state, once, at `now`.
///
/// One transaction applies the override and the pause, and adds the take
/// row. So a crash either applies both and records the take, or does
/// neither. Returns `false`, and writes nothing, when the file took this
/// handoff before.
///
/// An override that no longer validates against the code value is left
/// out, with a warning. The pause still applies, as the schedule still
/// runs.
///
/// # Errors
///
/// Returns [`SqliteError::ScheduleNotFound`] when the file holds no row of
/// the name, and [`SqliteError::Sqlite`] when a write fails. Nothing is
/// written then, so the next open tries again.
pub fn take(conn: &Connection, handoff: &ScheduleHandoff, now: i64) -> SqliteResult<bool> {
    let mut tx = conn.unchecked_transaction()?;
    let taken: bool = tx
        .prepare_cached(
            "SELECT EXISTS (SELECT 1 FROM harvest_schedule_handoff_takes WHERE handoff_id = ?1)",
        )?
        .query_row([&handoff.handoff_id], |row| row.get(0))?;
    if taken {
        return Ok(false);
    }
    let name = &handoff.workflow_name;
    // A take with no row would apply nothing and still block the next one.
    let exists: bool = tx
        .prepare_cached("SELECT EXISTS (SELECT 1 FROM harvest_schedules WHERE workflow_name = ?1)")?
        .query_row([name], |row| row.get(0))?;
    if !exists {
        return Err(SqliteError::ScheduleNotFound(name.clone()));
    }
    if let Some(over) = &handoff.over {
        let savepoint = tx.savepoint()?;
        let by = (over.updated_by.as_str(), over.reason.as_deref());
        match schedule::set_override_in(&savepoint, name, &over.fields, by, now) {
            Ok(_) => savepoint.commit()?,
            // The drop rolls the savepoint back.
            Err(error) => {
                tracing::warn!(schedule = %name, %error, "the override did not move with the schedule");
            }
        }
    }
    if handoff.paused {
        schedule::set_paused_in(&tx, name, true, handoff.pause_reason.as_deref(), now)?;
    }
    tx.prepare_cached(
        "INSERT INTO harvest_schedule_handoff_takes (handoff_id, workflow_name, taken_at) \
         VALUES (?1, ?2, ?3)",
    )?
    .execute(params![handoff.handoff_id, name, now])?;
    tx.commit()?;
    Ok(true)
}
