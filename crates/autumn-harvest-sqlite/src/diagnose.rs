//! The facts of one run that `GET /workflows/{id}/diagnose` reads.
//!
//! The Postgres builder reads its facts from many tables. They are the
//! execution row, the task queue, the external tasks, the child runs and the
//! timers. They also include the operator holds, the rate buckets and the
//! running counts. [`SqliteReader::diagnose_facts`]
//! reads the same facts from one file, in one read transaction. The plugin
//! maps them into the shared snapshot, and the shared finish gives the
//! verdict. So this module only reads.
//!
//! Three facts differ from Postgres, because the engines differ:
//!
//! - A backoff is a `PENDING` task with a `run_at` after the read time. This
//!   backend has no `BACKOFF` state.
//! - A run has no workflow task row. [`DiagnoseFacts::drive_due_at`] gives
//!   the time at which a drive has work for the run. The plugin reports it as
//!   a `PENDING` workflow task, so a due run never reads as lost.
//! - A claim builds a missing rate bucket again from the declared limit. So a
//!   missing bucket never refuses a task here, and only a drained bucket is
//!   saturated.

use std::collections::{BTreeMap, BTreeSet};

use autumn_harvest::stall_diagnosis::{
    ExternalHandoffFacts, NdBlockFacts, PendingChildFacts, PendingTimerFacts,
};
use autumn_harvest::time::from_microsecond_clamped;
use autumn_harvest::{ExecutionId, SessionId};
use jiff::Timestamp;
use rusqlite::{Connection, OptionalExtension};

use crate::dispatch;
use crate::dispatch_pause::Hold;
use crate::error::{SqliteError, SqliteResult};
use crate::visibility::SqliteReader;

/// The run row facts of a diagnosis.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DiagnoseRunRow {
    /// The business workflow id.
    pub workflow_id: String,
    /// The workflow type name.
    pub workflow_name: String,
    /// The state of the run.
    pub state: String,
    /// The stored failure text, still encoded.
    pub error: Option<String>,
    /// When the run reached its terminal state.
    pub closed_at: Option<Timestamp>,
    /// When an operator paused the run.
    pub paused_at: Option<Timestamp>,
    /// Who paused the run.
    pub pause_actor: Option<String>,
    /// The end of the start backoff of a retry run.
    pub start_at: Option<Timestamp>,
    /// The end of the backoff of a local activity retry, a replay
    /// divergence block or a quota refusal.
    pub local_retry_at: Option<Timestamp>,
    /// Whether no drive has started the run yet.
    pub start_pending: bool,
    /// When the run started.
    pub started_at: Option<Timestamp>,
    /// The durable replay divergence block, when the run has one.
    pub nd_block: Option<NdBlockFacts>,
    /// The task queue of the run. A driver that does not serve it hands
    /// each decision of the run to the task market.
    pub queue: String,
}

/// One open activity task row of a run.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DiagnoseTaskRow {
    /// `PENDING` or `RUNNING`.
    pub state: String,
    /// The activity type name.
    pub activity_name: String,
    /// The task queue of the row.
    pub queue: String,
    /// The attempts that the row consumed.
    pub attempt: i32,
    /// The error of the last attempt, still encoded.
    pub last_error: Option<String>,
    /// When the row becomes due. A retry backoff and a rate limit wait move
    /// it.
    pub run_at: Timestamp,
    /// The rate bucket key of the row.
    pub rate_limit_key: Option<String>,
    /// The concurrency key of the row.
    pub concurrency_key: Option<String>,
    /// The most `RUNNING` rows of the key.
    pub concurrency_cap: Option<i32>,
    /// The `requires` text of the activity.
    pub required_capabilities: Option<String>,
    /// The worker session of a session task.
    pub session_id: Option<SessionId>,
    /// The host that holds the pin of a session task.
    pub session_worker_id: Option<String>,
    /// Whether a claim parked the row, because the labels of the worker do
    /// not meet its requirements.
    pub parked: bool,
    /// Whether the row froze its options. A row that was scheduled before
    /// its activity was registered freezes them at its first claim.
    pub defaults_frozen: bool,
    /// The fence of a task that the task market holds. The file keeps such
    /// a task `RUNNING`, and only its market row says who holds it.
    pub remote: Option<crate::RemoteKey>,
}

/// Everything that a diagnosis reads from one file.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DiagnoseFacts {
    /// The run row facts.
    pub run: DiagnoseRunRow,
    /// The record time of the newest event.
    pub last_event_at: Option<Timestamp>,
    /// The open activity task rows, in due order.
    pub tasks: Vec<DiagnoseTaskRow>,
    /// The pending external handoffs.
    pub external_handoffs: Vec<ExternalHandoffFacts>,
    /// The open awaited children. A detached child is left out.
    pub children: Vec<PendingChildFacts>,
    /// The unfired timers that the body armed, earliest first.
    pub timers: Vec<PendingTimerFacts>,
    /// The arrival of the oldest signal that no cycle took yet.
    pub oldest_buffered_signal_at: Option<Timestamp>,
    /// The time at which a drive has work for the run. `None` when the run
    /// waits for something else.
    pub drive_due_at: Option<Timestamp>,
    /// The queues that an operator holds.
    pub paused_queues: BTreeSet<String>,
    /// The activity types that an operator holds.
    pub paused_activities: BTreeSet<String>,
    /// The rate keys of the open rows whose bucket holds no token.
    pub saturated_rate_limit_keys: BTreeSet<String>,
    /// The `RUNNING` rows of each concurrency key of the open rows, across
    /// every run of the file.
    pub running_by_concurrency_key: BTreeMap<String, i64>,
}

impl SqliteReader {
    /// The diagnosis facts of `exec` at `now`, in one read transaction.
    ///
    /// A terminal run reads its run row and its newest event time only, as
    /// on Postgres.
    ///
    /// # Errors
    ///
    /// Returns [`SqliteError::ExecutionNotFound`] for an unknown run, and
    /// [`SqliteError::Sqlite`] when a read fails.
    pub fn diagnose_facts(&self, exec: ExecutionId, now: Timestamp) -> SqliteResult<DiagnoseFacts> {
        // One snapshot of the file. The writer can commit between two
        // statements, and the facts would then disagree.
        let tx = self.conn.unchecked_transaction()?;
        let facts = read_facts(&tx, exec, now)?;
        tx.commit()?;
        Ok(facts)
    }
}

/// The open states of a run. Every other state is terminal.
const OPEN_STATES: [&str; 2] = ["RUNNING", "PAUSED"];

fn read_facts(conn: &Connection, exec: ExecutionId, now: Timestamp) -> SqliteResult<DiagnoseFacts> {
    let id = exec.to_string();
    let run = run_row(conn, &id)?.ok_or(SqliteError::ExecutionNotFound(exec))?;
    let mut facts = DiagnoseFacts {
        last_event_at: last_event_at(conn, &id)?,
        run,
        tasks: Vec::new(),
        external_handoffs: Vec::new(),
        children: Vec::new(),
        timers: Vec::new(),
        oldest_buffered_signal_at: None,
        drive_due_at: None,
        paused_queues: BTreeSet::new(),
        paused_activities: BTreeSet::new(),
        saturated_rate_limit_keys: BTreeSet::new(),
        running_by_concurrency_key: BTreeMap::new(),
    };
    if !OPEN_STATES.contains(&facts.run.state.as_str()) {
        return Ok(facts);
    }
    facts.tasks = open_tasks(conn, &id)?;
    facts.external_handoffs = pending_handoffs(conn, &id)?;
    facts.children = awaited_children(conn, &id)?;
    facts.timers = unfired_timers(conn, &id)?;
    facts.oldest_buffered_signal_at = oldest_buffered_signal(conn, &id)?;
    facts.drive_due_at = drive_due_at(&facts.run, facts.oldest_buffered_signal_at, now);
    facts.paused_queues = held_names(conn, Hold::Queue)?;
    facts.paused_activities = held_names(conn, Hold::Activity)?;
    let now_ms = now.as_millisecond();
    // The claim takes a token only from a `PENDING` row, so a `RUNNING` row
    // has no rate gate left.
    for key in pending_keys(&facts.tasks, |task| task.rate_limit_key.as_deref()) {
        if dispatch::stored_bucket(conn, key)?.is_some_and(|bucket| !bucket.has_token(now_ms)) {
            facts.saturated_rate_limit_keys.insert(key.to_owned());
        }
    }
    for key in pending_keys(&facts.tasks, |task| task.concurrency_key.as_deref()) {
        let running = dispatch::running_with_key(conn, key)?;
        facts
            .running_by_concurrency_key
            .insert(key.to_owned(), running);
    }
    Ok(facts)
}

/// Each distinct key that `key` reads from a `PENDING` row.
fn pending_keys<'a>(
    tasks: &'a [DiagnoseTaskRow],
    key: impl Fn(&'a DiagnoseTaskRow) -> Option<&'a str>,
) -> BTreeSet<&'a str> {
    tasks
        .iter()
        .filter(|task| task.state == "PENDING")
        .filter_map(key)
        .collect()
}

/// When a drive has work for an open run, or `None`.
///
/// A backoff gates every drive of the run until it ends, so a backoff that
/// has not ended is the drive time. Else a run that no drive started yet is
/// due at its start, and a buffered signal is due at its arrival. A backoff
/// that ended is no evidence, because a drive does not clear it.
fn drive_due_at(
    run: &DiagnoseRunRow,
    oldest_signal: Option<Timestamp>,
    now: Timestamp,
) -> Option<Timestamp> {
    if run.state != "RUNNING" {
        return None;
    }
    let backoff = [run.start_at, run.local_retry_at]
        .into_iter()
        .flatten()
        .filter(|at| *at > now)
        .max();
    if backoff.is_some() {
        return backoff;
    }
    let first_drive = run
        .start_pending
        .then(|| run.start_at.or(run.started_at).unwrap_or(now));
    [first_drive, oldest_signal].into_iter().flatten().min()
}

fn micros(value: Option<i64>) -> Option<Timestamp> {
    value.map(from_microsecond_clamped)
}

fn run_row(conn: &Connection, id: &str) -> SqliteResult<Option<DiagnoseRunRow>> {
    conn.prepare_cached(
        "SELECT workflow_id, workflow_name, state, error, closed_at, paused_at, pause_actor, \
                start_at, local_retry_at, start_pending, started_at, nd_blocked_at, \
                nd_block_reason, nd_block_count, queue_name \
         FROM harvest_executions WHERE exec_id = ?1",
    )?
    .query_row([id], |row| {
        let nd_blocked_at: Option<i64> = row.get(11)?;
        let nd_block_reason: Option<String> = row.get(12)?;
        let nd_block_count: i64 = row.get(13)?;
        Ok(DiagnoseRunRow {
            workflow_id: row.get(0)?,
            workflow_name: row.get(1)?,
            state: row.get(2)?,
            error: row.get(3)?,
            closed_at: micros(row.get(4)?),
            paused_at: micros(row.get(5)?),
            pause_actor: row.get(6)?,
            start_at: row.get::<_, Option<i64>>(7)?.map(dispatch::millis),
            local_retry_at: row.get::<_, Option<i64>>(8)?.map(dispatch::millis),
            start_pending: row.get::<_, i64>(9)? != 0,
            started_at: micros(row.get(10)?),
            nd_block: nd_blocked_at.map(|at| NdBlockFacts {
                blocked_at: from_microsecond_clamped(at),
                reason: nd_block_reason,
                block_count: i32::try_from(nd_block_count).unwrap_or(i32::MAX),
            }),
            queue: row.get(14)?,
        })
    })
    .optional()
    .map_err(Into::into)
}

fn last_event_at(conn: &Connection, id: &str) -> SqliteResult<Option<Timestamp>> {
    let newest: Option<i64> = conn
        .prepare_cached("SELECT MAX(recorded_at) FROM harvest_events WHERE exec_id = ?1")?
        .query_row([id], |row| row.get(0))?;
    Ok(micros(newest))
}

/// The open activity rows of the run, in due order, as the Postgres read
/// orders by `scheduled_at` and then by id.
fn open_tasks(conn: &Connection, id: &str) -> SqliteResult<Vec<DiagnoseTaskRow>> {
    let mut statement = conn.prepare_cached(
        "SELECT state, name, queue, attempt, last_error, run_at, rate_limit_key, \
                concurrency_key, concurrency_cap, required_capabilities, session_id, \
                session_worker_id, parked, defaults_frozen, task_id, attempt, reclaims, remote_at \
         FROM harvest_tasks WHERE exec_id = ?1 AND state IN ('PENDING', 'RUNNING') \
         ORDER BY run_at, seq, task_id",
    )?;
    let rows = statement.query_map([id], |row| {
        Ok((
            DiagnoseTaskRow {
                state: row.get(0)?,
                activity_name: row.get(1)?,
                queue: row.get(2)?,
                attempt: i32::try_from(row.get::<_, i64>(3)?).unwrap_or(i32::MAX),
                last_error: row.get(4)?,
                run_at: dispatch::millis(row.get(5)?),
                rate_limit_key: row.get(6)?,
                concurrency_key: row.get(7)?,
                concurrency_cap: row
                    .get::<_, Option<i64>>(8)?
                    .map(|cap| i32::try_from(cap).unwrap_or(i32::MAX)),
                required_capabilities: row.get(9)?,
                session_id: None,
                session_worker_id: row.get(11)?,
                parked: row.get::<_, i64>(12)? != 0,
                defaults_frozen: row.get::<_, i64>(13)? != 0,
                remote: crate::operator::remote_key(row, 14)?,
            },
            row.get::<_, Option<String>>(10)?,
        ))
    })?;
    rows.map(|row| {
        let (mut task, session) = row?;
        task.session_id = session
            .map(|text| text.parse())
            .transpose()
            .map_err(|_| SqliteError::corrupt("harvest_tasks.session_id"))?;
        Ok(task)
    })
    .collect()
}

/// The `PENDING` handoffs of the run, in the order and up to the limit of
/// the Postgres read.
fn pending_handoffs(conn: &Connection, id: &str) -> SqliteResult<Vec<ExternalHandoffFacts>> {
    let mut statement = conn.prepare_cached(
        "SELECT token, name FROM harvest_external_tasks \
         WHERE exec_id = ?1 AND state = 'PENDING' \
         ORDER BY deadline_at, updated_at DESC, token LIMIT ?2",
    )?;
    let rows = statement.query_map(rusqlite::params![id, MAX_HANDOFFS], |row| {
        Ok(ExternalHandoffFacts {
            token: row.get(0)?,
            activity_name: Some(row.get(1)?),
        })
    })?;
    rows.collect::<Result<_, _>>().map_err(Into::into)
}

/// The most handoffs that a diagnosis reads, as on Postgres.
const MAX_HANDOFFS: i64 = 500;

/// The open awaited children of the run.
///
/// A detached child keeps its parent link, but its policy column is set. It
/// never wakes its parent, so the parent never waits on it. Counting it
/// would hide the real wait of a parent, as on Postgres.
fn awaited_children(conn: &Connection, id: &str) -> SqliteResult<Vec<PendingChildFacts>> {
    let mut statement = conn.prepare_cached(
        "SELECT exec_id, state FROM harvest_executions \
         WHERE parent_exec_id = ?1 AND parent_close_policy IS NULL \
           AND state IN ('RUNNING', 'PAUSED') \
         ORDER BY exec_id",
    )?;
    let rows = statement.query_map([id], |row| {
        Ok(PendingChildFacts {
            child_exec_id: row.get(0)?,
            child_state: row.get(1)?,
        })
    })?;
    rows.collect::<Result<_, _>>().map_err(Into::into)
}

/// The unfired timers that the body armed.
///
/// The deadline of an external handoff is a timer row too, but the body
/// armed no such timer. Postgres keeps that deadline on the handoff row, so
/// the read leaves it out.
fn unfired_timers(conn: &Connection, id: &str) -> SqliteResult<Vec<PendingTimerFacts>> {
    let mut statement = conn.prepare_cached(
        "SELECT fire_at FROM harvest_timers \
         WHERE exec_id = ?1 AND fired = 0 AND timer_id NOT GLOB '__external_deadline:*' \
         ORDER BY fire_at, arm_seq",
    )?;
    let rows = statement.query_map([id], |row| {
        Ok(PendingTimerFacts {
            fires_at: dispatch::millis(row.get(0)?),
        })
    })?;
    rows.collect::<Result<_, _>>().map_err(Into::into)
}

fn oldest_buffered_signal(conn: &Connection, id: &str) -> SqliteResult<Option<Timestamp>> {
    let oldest: Option<i64> = conn
        .prepare_cached(
            "SELECT MIN(received_at) FROM harvest_signals WHERE exec_id = ?1 AND delivered = 0",
        )?
        .query_row([id], |row| row.get(0))?;
    Ok(oldest.map(dispatch::millis))
}

/// Each name that an operator holds. A claim refuses a held name on every
/// queue, so the read is not narrowed to the run.
fn held_names(conn: &Connection, hold: Hold) -> SqliteResult<BTreeSet<String>> {
    let sql = match hold {
        Hold::Queue => "SELECT queue_name FROM harvest_queue_pauses",
        Hold::Activity => "SELECT activity_name FROM harvest_activity_pauses",
    };
    let mut statement = conn.prepare_cached(sql)?;
    let rows = statement.query_map([], |row| row.get(0))?;
    rows.collect::<Result<_, _>>().map_err(Into::into)
}
