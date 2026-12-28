//! The stored operator holds on an activity type and on a queue.
//!
//! The rules follow the Postgres `activity_pause` and `queue_pause` modules:
//!
//! - A hold is one row per name. The claim reads it, so a hold applies on
//!   the first claim after the pause, and it survives a reopen.
//! - A held task stays `PENDING` and spends no attempt. Its start budget
//!   does not apply while it is held. Its total deadline still applies, so
//!   the claim takes a held task once that deadline passes, and the drain
//!   times it out.
//! - A published task that no file admitted goes back to `PENDING` at the
//!   pause. On Postgres it is a `PENDING` row that no worker claimed. So the
//!   two rules above apply to it, and the resume credits it too.
//! - A repeat pause keeps the first row, so the first reason, actor and time
//!   survive.
//! - A resume deletes the row and credits the held time to the start budget
//!   of each due task. A resume of a name with no hold changes nothing.
//! - Neither call writes to `harvest_events`, so a held run replays as if it
//!   never waited.
//!
//! A queue hold also holds the decision cycles of each run on the queue. A
//! Postgres hold holds the workflow tasks of the queue, because its claim
//! gate has no task-type guard. Here a drive reads [`queue_held`] before it
//! runs a cycle, and the wake read skips the timers of a held run. A run
//! deadline still ends a held run, as the Postgres scan ends it. The drive
//! still runs the activity tasks of the run on a queue with no hold.

use rusqlite::{Connection, OptionalExtension, params};

use crate::error::SqliteResult;

/// Whether the task row `$t` is held by an activity hold or a queue hold.
///
/// `$t` names the task table or its alias. The claim and the wake read
/// share this text, so they cannot disagree about which task is held. Each
/// probe is a key lookup on a pause table. Both tables are empty in steady
/// state.
macro_rules! held_task_sql {
    ($t:literal) => {
        concat!(
            "(EXISTS (SELECT 1 FROM harvest_activity_pauses ap WHERE ap.activity_name = ",
            $t,
            ".name) OR EXISTS (SELECT 1 FROM harvest_queue_pauses qp WHERE qp.queue_name = ",
            $t,
            ".queue))"
        )
    };
}
pub(crate) use held_task_sql;

/// Whether an operator hold holds the queue of the run row `$r`.
///
/// `$r` names the run table or its alias. The probe is a key lookup on the
/// queue pause table, which is empty in steady state.
macro_rules! held_run_sql {
    ($r:literal) => {
        concat!(
            "EXISTS (SELECT 1 FROM harvest_queue_pauses qp WHERE qp.queue_name = ",
            $r,
            ".queue_name)"
        )
    };
}
pub(crate) use held_run_sql;

/// Whether an operator hold holds the queue `queue` now.
///
/// A drive reads it before each cycle of a run on `queue`. A held run runs
/// no cycle, as a Postgres worker claims no workflow task of a held queue.
///
/// # Errors
///
/// Returns a persistence error.
pub fn queue_held(conn: &Connection, queue: &str) -> SqliteResult<bool> {
    Ok(conn
        .prepare_cached("SELECT EXISTS (SELECT 1 FROM harvest_queue_pauses WHERE queue_name = ?1)")?
        .query_row(params![queue], |row| row.get(0))?)
}

/// What a hold names: an activity type or a queue.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Hold {
    /// A hold on each task of one activity type.
    Activity,
    /// A hold on each task of one queue.
    Queue,
}

/// One stored hold.
#[derive(Debug, Clone)]
pub struct HoldRow {
    /// The held activity type or queue.
    pub name: String,
    /// The reason of the operator.
    pub reason: String,
    /// The operator who placed the hold.
    pub paused_by: String,
    /// The time of the hold in epoch microseconds.
    pub paused_at: i64,
}

/// The `INSERT OR IGNORE` of a hold. A held name keeps its first row.
const fn insert_sql(hold: Hold) -> &'static str {
    match hold {
        Hold::Activity => {
            "INSERT OR IGNORE INTO harvest_activity_pauses \
             (activity_name, reason, paused_by, paused_at) VALUES (?1, ?2, ?3, ?4)"
        }
        Hold::Queue => {
            "INSERT OR IGNORE INTO harvest_queue_pauses \
             (queue_name, reason, paused_by, paused_at) VALUES (?1, ?2, ?3, ?4)"
        }
    }
}

/// The read of one hold by name.
const fn select_sql(hold: Hold) -> &'static str {
    match hold {
        Hold::Activity => {
            "SELECT activity_name, reason, paused_by, paused_at \
             FROM harvest_activity_pauses WHERE activity_name = ?1"
        }
        Hold::Queue => {
            "SELECT queue_name, reason, paused_by, paused_at \
             FROM harvest_queue_pauses WHERE queue_name = ?1"
        }
    }
}

/// The delete of one hold. It returns the row, because the resume echoes
/// the reason and the actor of the hold that it ends.
const fn delete_sql(hold: Hold) -> &'static str {
    match hold {
        Hold::Activity => {
            "DELETE FROM harvest_activity_pauses WHERE activity_name = ?1 \
             RETURNING activity_name, reason, paused_by, paused_at"
        }
        Hold::Queue => {
            "DELETE FROM harvest_queue_pauses WHERE queue_name = ?1 \
             RETURNING queue_name, reason, paused_by, paused_at"
        }
    }
}

/// The count of the held decision cycles of the runs on the queue `$q` at
/// `$now` epoch milliseconds.
///
/// A held Postgres workflow task is a `PENDING` row of the queue. A run of
/// this backend has no such row. So a run counts when its next drive has
/// work, as a Postgres run has a `PENDING` workflow task then:
///
/// - A first drive that has not run. A retry in its backoff waits for its
///   first drive too, as a Postgres retry waits in a scheduled task.
/// - A local activity retry in its backoff.
/// - A staged signal.
/// - A timer that is due. A timer that is not due yet has no task on
///   Postgres either.
/// - A cancel request that no event follows. The request appends no event,
///   so an event after it shows that a drive saw it.
/// - A result that a foreign append left as the newest event, such as an
///   activity, child, external or update result. A drive appends its
///   commands after the results that it reads. An update appends its
///   result at once and does not drive the run, so the drive is still due.
///
/// A run that only waits for a timer, an activity or a child counts no
/// task. A Postgres run with no workflow task counts none too. One known
/// difference stays: a drive that reads a result and adds no command leaves
/// the result as the newest event. That run counts until its next result or
/// command, while Postgres counts it no more.
macro_rules! held_runs_sql {
    ($q:literal, $now:literal) => {
        concat!(
            "(SELECT COUNT(*) FROM harvest_executions e WHERE e.queue_name = ",
            $q,
            " AND e.state = 'RUNNING' AND (e.start_pending = 1 \
             OR e.local_retry_at IS NOT NULL \
             OR EXISTS (SELECT 1 FROM harvest_signals s \
                        WHERE s.exec_id = e.exec_id AND s.delivered = 0) \
             OR EXISTS (SELECT 1 FROM harvest_timers t \
                        WHERE t.exec_id = e.exec_id AND t.fired = 0 AND t.fire_at <= ",
            $now,
            ") OR (e.cancel_reason IS NOT NULL AND NOT EXISTS (SELECT 1 FROM harvest_events v \
                        WHERE v.exec_id = e.exec_id AND v.seq >= e.cancel_from_seq)) \
             OR (SELECT json_extract(v.event_json, '$.type') FROM harvest_events v \
                 WHERE v.exec_id = e.exec_id ORDER BY v.seq DESC LIMIT 1) IN (",
            "'ActivityCompleted', 'ActivityFailed', 'ActivityTimedOut', ",
            "'ActivityCompletedExternally', 'ActivityFailedExternally', 'TimerFired', ",
            "'ChildWorkflowCompleted', 'ChildWorkflowFailed', 'ExternalSignalDelivered', ",
            "'ExternalSignalFailed', 'ExternalCancelDelivered', 'ExternalCancelFailed', ",
            "'ExternalAwaitResolved', 'ExternalAwaitFailed', 'UpdateAdmitted', ",
            "'UpdateCompleted', 'UpdateFailed')))"
        )
    };
}

/// The count of what a hold of one name holds. That is the `PENDING` tasks
/// of the name. A queue hold also counts the held decision cycles of its
/// runs. Binds: `?1` the name. A queue hold binds `?2`, the time in epoch
/// milliseconds.
const fn held_count_sql(hold: Hold) -> &'static str {
    match hold {
        Hold::Activity => {
            "SELECT COUNT(*) FROM harvest_tasks WHERE name = ?1 AND state = 'PENDING'"
        }
        Hold::Queue => concat!(
            "SELECT (SELECT COUNT(*) FROM harvest_tasks WHERE queue = ?1 AND state = 'PENDING') + ",
            held_runs_sql!("?1", "?2")
        ),
    }
}

/// The count of the held decision cycles of the runs on the queue `?1` at
/// `?2` epoch milliseconds.
const HELD_RUNS_SQL: &str = concat!("SELECT ", held_runs_sql!("?1", "?2"));

/// Every hold with its held backlog, oldest first, as on Postgres. A queue
/// hold binds `?1`, the time in epoch milliseconds.
///
/// The count is correlated, so it runs once per hold. A grouped count would
/// read the whole `PENDING` backlog of the file. That backlog is largest in
/// the incident that the operator reads this for.
const fn list_sql(hold: Hold) -> &'static str {
    match hold {
        Hold::Activity => {
            "SELECT p.activity_name, p.reason, p.paused_by, p.paused_at, \
                    (SELECT COUNT(*) FROM harvest_tasks t \
                      WHERE t.name = p.activity_name AND t.state = 'PENDING') \
             FROM harvest_activity_pauses p ORDER BY p.paused_at, p.activity_name"
        }
        Hold::Queue => concat!(
            "SELECT p.queue_name, p.reason, p.paused_by, p.paused_at, \
                    (SELECT COUNT(*) FROM harvest_tasks t \
                      WHERE t.queue = p.queue_name AND t.state = 'PENDING') + ",
            held_runs_sql!("p.queue_name", "?1"),
            " FROM harvest_queue_pauses p ORDER BY p.paused_at, p.queue_name"
        ),
    }
}

/// The resume credit of the start budget, as on Postgres.
///
/// Postgres moves `scheduled_at` of each due `PENDING` task. Its start
/// deadline is `scheduled_at` plus the budget, so the deadline moves by the
/// same amount. This backend stores the deadline itself, so it moves
/// `schedule_to_start_at`. The amount follows the two sides of Postgres:
///
/// - A task scheduled before the hold keeps the wait it had before the
///   hold. It moves by `now - MAX(run_at, paused_at)`. Its first schedule
///   time, `scheduled_at`, takes the place of the Postgres `created_at`.
/// - A task scheduled in the hold was held from its due time. It moves by
///   `now - run_at`, so its whole budget starts at the resume.
/// - A task that is not due yet was never held, so it does not move.
///
/// The amount is never negative, so a clock that steps back does not shorten
/// a budget. A `NULL` deadline stays `NULL`. The total deadline does not move,
/// because a hold does not extend it. Every due `PENDING` task counts as
/// released, as on Postgres.
///
/// A task that is not frozen yet may have no start deadline. Its budget
/// comes from the body at the first claim. So `start_credit_ms` keeps the
/// credit, and the first claim adds it to the deadline. On Postgres that
/// deadline counts from the moved `scheduled_at`.
///
/// `run_at` moves by the same amount, as the Postgres `scheduled_at` does.
/// It stays at or before the resume, so the task stays claimable. An
/// activity hold and a queue hold can overlap. Each resume then credits the
/// overlap, as on Postgres. The second credit starts from the moved
/// `run_at`, so the start deadline never passes the resume plus the budget.
/// Postgres explains why it accepts this over-credit: each exact fix
/// under-credits in one resume order.
///
/// Binds: `?1` the name, `?2` the hold time in epoch milliseconds, `?3` the
/// resume time in epoch milliseconds.
const fn credit_sql(hold: Hold) -> &'static str {
    match hold {
        Hold::Activity => {
            "UPDATE harvest_tasks \
             SET schedule_to_start_at = schedule_to_start_at + MAX(0, ?3 - CASE \
                     WHEN scheduled_at < ?2 THEN MAX(run_at, ?2) ELSE run_at END), \
                 run_at = run_at + MAX(0, ?3 - CASE \
                     WHEN scheduled_at < ?2 THEN MAX(run_at, ?2) ELSE run_at END), \
                 start_credit_ms = start_credit_ms + CASE \
                     WHEN defaults_frozen = 0 AND schedule_to_start_at IS NULL THEN MAX(0, ?3 - CASE \
                     WHEN scheduled_at < ?2 THEN MAX(run_at, ?2) ELSE run_at END) ELSE 0 END \
             WHERE name = ?1 AND state = 'PENDING' AND run_at <= ?3"
        }
        Hold::Queue => {
            "UPDATE harvest_tasks \
             SET schedule_to_start_at = schedule_to_start_at + MAX(0, ?3 - CASE \
                     WHEN scheduled_at < ?2 THEN MAX(run_at, ?2) ELSE run_at END), \
                 run_at = run_at + MAX(0, ?3 - CASE \
                     WHEN scheduled_at < ?2 THEN MAX(run_at, ?2) ELSE run_at END), \
                 start_credit_ms = start_credit_ms + CASE \
                     WHEN defaults_frozen = 0 AND schedule_to_start_at IS NULL THEN MAX(0, ?3 - CASE \
                     WHEN scheduled_at < ?2 THEN MAX(run_at, ?2) ELSE run_at END) ELSE 0 END \
             WHERE queue = ?1 AND state = 'PENDING' AND run_at <= ?3"
        }
    }
}

fn hold_row(row: &rusqlite::Row<'_>) -> rusqlite::Result<HoldRow> {
    Ok(HoldRow {
        name: row.get(0)?,
        reason: row.get(1)?,
        paused_by: row.get(2)?,
        paused_at: row.get(3)?,
    })
}

/// The count of the `PENDING` tasks that a hold on `name` holds at `now`
/// epoch milliseconds. A queue hold also counts the held decision cycles of
/// its runs, as a Postgres hold counts its `PENDING` workflow tasks.
pub fn held_count(conn: &Connection, hold: Hold, name: &str, now: i64) -> SqliteResult<i64> {
    let mut statement = conn.prepare_cached(held_count_sql(hold))?;
    Ok(match hold {
        Hold::Activity => statement.query_row(params![name], |row| row.get(0))?,
        Hold::Queue => statement.query_row(params![name, now], |row| row.get(0))?,
    })
}

/// Place a hold on `name` at `paused_at` epoch microseconds. A held name
/// keeps its first row. Returns the stored row and whether this call added
/// it.
pub fn place(
    conn: &Connection,
    hold: Hold,
    name: &str,
    reason: &str,
    paused_by: &str,
    paused_at: i64,
) -> SqliteResult<(HoldRow, bool)> {
    let added = conn
        .prepare_cached(insert_sql(hold))?
        .execute(params![name, reason, paused_by, paused_at])?
        == 1;
    let row = conn
        .prepare_cached(select_sql(hold))?
        .query_row(params![name], hold_row)?;
    Ok((row, added))
}

/// End the hold on `name` at `now` epoch milliseconds, and credit the held
/// time of its due tasks. Returns the deleted row and the count of the
/// released work, or `None` when `name` has no hold.
///
/// The count is the credited tasks. A queue hold also counts the held
/// decision cycles of its runs, as a Postgres resume counts each workflow
/// task that it releases.
pub fn release(
    conn: &Connection,
    hold: Hold,
    name: &str,
    now: i64,
) -> SqliteResult<Option<(HoldRow, i64)>> {
    let Some(row) = conn
        .prepare_cached(delete_sql(hold))?
        .query_row(params![name], hold_row)
        .optional()?
    else {
        return Ok(None);
    };
    // Floor the hold time to the millisecond. An earlier hold time credits a
    // little more, which is the safe side, as on Postgres.
    let paused_ms = row.paused_at.div_euclid(1000);
    let credited = conn
        .prepare_cached(credit_sql(hold))?
        .execute(params![name, paused_ms, now])?;
    let credited = i64::try_from(credited).unwrap_or(i64::MAX);
    let runs: i64 = match hold {
        Hold::Activity => 0,
        Hold::Queue => conn
            .prepare_cached(HELD_RUNS_SQL)?
            .query_row(params![name, now], |row| row.get(0))?,
    };
    Ok(Some((row, credited.saturating_add(runs))))
}

/// Every hold with its held backlog at `now` epoch milliseconds, oldest
/// first.
pub fn list(conn: &Connection, hold: Hold, now: i64) -> SqliteResult<Vec<(HoldRow, i64)>> {
    let mut stmt = conn.prepare_cached(list_sql(hold))?;
    let read = |row: &rusqlite::Row<'_>| Ok((hold_row(row)?, row.get(4)?));
    let rows = match hold {
        Hold::Activity => stmt.query_map([], read)?.collect::<Result<_, _>>(),
        Hold::Queue => stmt
            .query_map(params![now], read)?
            .collect::<Result<_, _>>(),
    };
    Ok(rows?)
}
