//! The stored pause of a run.
//!
//! A pause moves a `RUNNING` run to `PAUSED` and stores who paused it, when
//! and why. A resume moves it back and clears the three columns. Every
//! terminal write clears them too, so a run is never terminal and paused at
//! once, as on Postgres.
//!
//! `paused_at` holds epoch microseconds, as `started_at` and `closed_at` do.
//! The deadlines that a resume shifts hold epoch milliseconds.
//!
//! A pause stops the SLA clock. A resume, and a terminal write of a paused
//! run, move the SLA deadline by the pause span. Only a deadline that was
//! still ahead at the pause moves, as on Postgres. A deadline that passed
//! before the pause stays in the past, so the next scan still flags it.

use autumn_harvest::ExecutionId;
use jiff::Timestamp;
use rusqlite::{Connection, OptionalExtension, params};

use crate::error::{SqliteError, SqliteResult};

/// The state of a paused run.
pub const PAUSED_STATE: &str = "PAUSED";

/// Whether `state` names a live run. Postgres treats `RUNNING` and `PAUSED`
/// as the active states.
pub fn is_live(state: &str) -> bool {
    matches!(state, "RUNNING" | PAUSED_STATE)
}

/// The operator pause of one run, as the Vantage timeline reads it.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct PauseState {
    /// When the run was paused, if it is paused.
    pub paused_at: Option<Timestamp>,
    /// The stored pause reason.
    pub reason: Option<String>,
    /// The stored pause actor.
    pub actor: Option<String>,
}

/// The pause columns of one run, and the columns that a pause checks.
#[derive(Debug)]
pub struct PauseRow {
    /// The stored state.
    pub state: String,
    /// The workflow type.
    pub workflow_name: String,
    /// The queue of the run. The pause metrics name it.
    pub queue_name: String,
    /// The pause time in epoch microseconds.
    pub paused_at: Option<i64>,
    /// The stored pause reason.
    pub reason: Option<String>,
    /// The stored pause actor.
    pub actor: Option<String>,
    /// The reason of a pending cooperative cancel.
    pub cancel_reason: Option<String>,
}

/// Read the [`PauseRow`] of `exec`. An unknown id is
/// [`SqliteError::ExecutionNotFound`].
pub fn pause_row(conn: &Connection, exec: ExecutionId) -> SqliteResult<PauseRow> {
    conn.prepare_cached(
        "SELECT state, workflow_name, paused_at, pause_reason, pause_actor, cancel_reason, \
         queue_name FROM harvest_executions WHERE exec_id = ?1",
    )?
    .query_row(params![exec.to_string()], |r| {
        Ok(PauseRow {
            state: r.get(0)?,
            workflow_name: r.get(1)?,
            paused_at: r.get(2)?,
            reason: r.get(3)?,
            actor: r.get(4)?,
            cancel_reason: r.get(5)?,
            queue_name: r.get(6)?,
        })
    })
    .optional()?
    .ok_or(SqliteError::ExecutionNotFound(exec))
}

/// Move a `RUNNING` run to `PAUSED` with its provenance. Returns `false`
/// when the run was not `RUNNING`.
pub fn set_paused(
    conn: &Connection,
    exec: ExecutionId,
    paused_at: i64,
    reason: Option<&str>,
    actor: &str,
) -> SqliteResult<bool> {
    let updated = conn
        .prepare_cached(
            "UPDATE harvest_executions \
             SET state = 'PAUSED', paused_at = ?2, pause_reason = ?3, pause_actor = ?4 \
             WHERE exec_id = ?1 AND state = 'RUNNING'",
        )?
        .execute(params![exec.to_string(), paused_at, reason, actor])?;
    Ok(updated == 1)
}

/// Move a `PAUSED` run back to `RUNNING`, clear its provenance and push its
/// deadline `span_ms` later. Returns `false` when the run was not `PAUSED`.
///
/// The SLA deadline moves too, if it was ahead at the pause. The SET
/// expressions read the old `paused_at`. A deadline in milliseconds is ahead
/// of a pause in microseconds when it is past the whole milliseconds of the
/// pause.
///
/// Each shift saturates at `i64::MAX`, so a deadline at the end of the range
/// stays "not due", as on Postgres.
pub fn set_resumed(conn: &Connection, exec: ExecutionId, span_ms: i64) -> SqliteResult<bool> {
    let updated = conn
        .prepare_cached(
            "UPDATE harvest_executions \
             SET state = 'RUNNING', paused_at = NULL, pause_reason = NULL, pause_actor = NULL, \
                 deadline_at = MIN(deadline_at, 9223372036854775807 - ?2) + ?2, \
                 sla_deadline_at = CASE WHEN sla_deadline_at > paused_at / 1000 \
                     THEN MIN(sla_deadline_at, 9223372036854775807 - ?2) + ?2 \
                     ELSE sla_deadline_at END \
             WHERE exec_id = ?1 AND state = 'PAUSED'",
        )?
        .execute(params![exec.to_string(), span_ms])?;
    Ok(updated == 1)
}

/// Push the open deadlines of `exec` `span_ms` later, in the resume
/// transaction.
///
/// - Each `PENDING` or `RUNNING` activity task gets a later
///   `schedule_to_close_at`, as on Postgres. A task with no total deadline
///   yet keeps the span in `close_credit_ms`, and its first claim adds it.
///   Postgres sets that deadline at the schedule, so its shift covers it.
/// - Each due `PENDING` task gets the start credit of a dispatch hold. On
///   this backend the pause holds every pending task, because the cycle
///   claims them. So the credit follows the hold rules: `schedule_to_start_at`
///   and `run_at` move by `now - MAX(run_at, held_from)`. A task that is not
///   due does not move. The credit starts from the moved `run_at` of an
///   overlapping activity or queue hold. So the start deadline never passes
///   the resume plus the budget. A task with no start deadline yet keeps the
///   credit in `start_credit_ms`, and its first claim adds it.
/// - Each `PENDING` external task gets a later `deadline_at`, and so does its
///   unfired deadline timer.
///
/// A plain workflow timer keeps its time. A timer that came due in the pause
/// fires at the next cycle, as on Postgres. Each shift saturates at
/// `i64::MAX`.
pub fn shift_open_work(
    conn: &Connection,
    exec: ExecutionId,
    span_ms: i64,
    now_ms: i64,
) -> SqliteResult<()> {
    let id = exec.to_string();
    conn.prepare_cached(
        "UPDATE harvest_tasks \
         SET schedule_to_close_at = MIN(schedule_to_close_at, 9223372036854775807 - ?2) + ?2, \
             close_credit_ms = CASE WHEN defaults_frozen = 0 AND schedule_to_close_at IS NULL \
                 THEN MIN(close_credit_ms, 9223372036854775807 - ?2) + ?2 \
                 ELSE close_credit_ms END \
         WHERE exec_id = ?1 AND state IN ('PENDING', 'RUNNING')",
    )?
    .execute(params![id, span_ms])?;
    // The same credit as a dispatch hold, from the start of the pause. The
    // `scheduled_at` test reads the first schedule time, as there.
    conn.prepare_cached(
        "UPDATE harvest_tasks \
         SET schedule_to_start_at = MIN(schedule_to_start_at, 9223372036854775807 - MAX(0, \
                 ?3 - CASE WHEN scheduled_at < ?2 THEN MAX(run_at, ?2) ELSE run_at END)) \
                 + MAX(0, ?3 - CASE WHEN scheduled_at < ?2 THEN MAX(run_at, ?2) ELSE run_at END), \
             run_at = run_at + MAX(0, \
                 ?3 - CASE WHEN scheduled_at < ?2 THEN MAX(run_at, ?2) ELSE run_at END), \
             start_credit_ms = start_credit_ms + CASE \
                 WHEN defaults_frozen = 0 AND schedule_to_start_at IS NULL THEN MAX(0, \
                 ?3 - CASE WHEN scheduled_at < ?2 THEN MAX(run_at, ?2) ELSE run_at END) \
                 ELSE 0 END \
         WHERE exec_id = ?1 AND state = 'PENDING' AND run_at <= ?3",
    )?
    .execute(params![id, now_ms.saturating_sub(span_ms), now_ms])?;
    conn.prepare_cached(
        "UPDATE harvest_external_tasks \
         SET deadline_at = MIN(deadline_at, 9223372036854775807 - ?2) + ?2, updated_at = ?3 \
         WHERE exec_id = ?1 AND state = 'PENDING'",
    )?
    .execute(params![id, span_ms, now_ms])?;
    conn.prepare_cached(
        "UPDATE harvest_timers SET fire_at = MIN(fire_at, 9223372036854775807 - ?2) + ?2 \
         WHERE exec_id = ?1 AND fired = 0 AND timer_id GLOB '__external_deadline:*'",
    )?
    .execute(params![id, span_ms])?;
    Ok(())
}

/// The total deadline of one task that is in force now, see
/// [`close_deadline`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CloseDeadline {
    /// No task row has the id.
    NoTask,
    /// The run of the task is paused, so no total deadline is in force.
    Paused,
    /// The stored deadline of a task of a live run. `None` when the task
    /// has no total deadline.
    Stored(Option<i64>),
}

impl CloseDeadline {
    /// The deadline in force. A task with no row keeps `copy`, the copy
    /// that its caller read.
    #[must_use]
    pub const fn or(self, copy: Option<i64>) -> Option<i64> {
        match self {
            Self::NoTask => copy,
            Self::Paused => None,
            Self::Stored(at) => at,
        }
    }
}

/// The total deadline of the task `task_id` that is in force now.
///
/// A workflow pause stops the total clock of each open activity, as on
/// Postgres. So a task of a `PAUSED` run has no total deadline in force.
/// The start-to-close and the heartbeat timeouts do not stop. Else the
/// answer is the stored deadline. Each resume moved it by its pause span,
/// see [`shift_open_work`]. So a copy that a claim or a publish read
/// before a pause can be stale.
pub fn close_deadline(conn: &Connection, task_id: &str) -> SqliteResult<CloseDeadline> {
    let row: Option<(bool, Option<i64>)> = conn
        .prepare_cached(
            "SELECT e.state = 'PAUSED', t.schedule_to_close_at \
             FROM harvest_tasks t JOIN harvest_executions e ON e.exec_id = t.exec_id \
             WHERE t.task_id = ?1",
        )?
        .query_row(params![task_id], |row| Ok((row.get(0)?, row.get(1)?)))
        .optional()?;
    Ok(match row {
        None => CloseDeadline::NoTask,
        Some((true, _)) => CloseDeadline::Paused,
        Some((false, at)) => CloseDeadline::Stored(at),
    })
}

/// Clear the pause columns of `exec`, in the transaction of a terminal
/// write.
///
/// The terminal write stores `closed_at` first. The SLA deadline then moves
/// by the span from the pause to the close. The span rounds up to the
/// millisecond and stops at 100 years, as the span of a resume does. Without
/// the move, the scan would read the paused time as a breach. Postgres does
/// the same in cancel and terminate.
pub fn clear(conn: &Connection, exec: ExecutionId) -> SqliteResult<()> {
    conn.prepare_cached(
        "UPDATE harvest_executions \
         SET paused_at = NULL, pause_reason = NULL, pause_actor = NULL, \
             sla_deadline_at = CASE WHEN sla_deadline_at > paused_at / 1000 \
                 THEN MIN(sla_deadline_at, 9223372036854775807 - (MIN(MAX( \
                     COALESCE(closed_at, paused_at) - paused_at, 0), ?2) + 999) / 1000) \
                     + (MIN(MAX(COALESCE(closed_at, paused_at) - paused_at, 0), ?2) + 999) / 1000 \
                 ELSE sla_deadline_at END \
         WHERE exec_id = ?1 AND paused_at IS NOT NULL",
    )?
    .execute(params![exec.to_string(), MAX_SHIFT_MICROS])?;
    Ok(())
}

/// The largest SLA shift of a terminal write, in microseconds: 100 years.
/// A resume clamps its shift to the same bound.
const MAX_SHIFT_MICROS: i64 = 100 * 365 * 24 * 3600 * 1_000_000;

/// The `PAUSED` runs paused at or before `cutoff` epoch microseconds,
/// oldest id first. The auto-resume reads them.
pub fn expired(conn: &Connection, cutoff: i64) -> SqliteResult<Vec<ExecutionId>> {
    let mut stmt = conn.prepare_cached(
        "SELECT exec_id FROM harvest_executions \
         WHERE cast(state as blob) = cast('PAUSED' as blob) AND paused_at <= ?1 \
         ORDER BY exec_id",
    )?;
    let rows = stmt.query_map(params![cutoff], |row| row.get::<_, String>(0))?;
    let mut out = Vec::new();
    for r in rows {
        out.push(r?.parse().map_err(|_| SqliteError::corrupt("exec_id"))?);
    }
    Ok(out)
}
