//! Worker sessions on this backend.
//!
//! A session pins a group of activities to one worker. One runtime is one
//! worker, with the id that [`SqliteRuntime::worker_id`](crate::SqliteRuntime::worker_id)
//! returns. The core records each step as an ordinary activity, so the
//! events match Postgres:
//!
//! - `__harvest_session_acquire` writes an `ACTIVE` row and completes with
//!   the worker id.
//! - A member runs only on an `ACTIVE` row of this worker with a live lease.
//!   Each admitted member pushes the lease.
//! - `__harvest_session_release` marks the row `COMPLETED`.
//! - `__harvest_session_drop_release` does the same for a dropped session.
//!   No body awaits it.
//!
//! The drain checks each session task when it claims it. Postgres runs a
//! scanner instead. The verdict for each member is the same: a member of a
//! lost host, an expired lease or a run that ended fails with
//! `SessionBroken`. A new runtime has a new worker id, as a restarted
//! Postgres worker has. So a reopen with a new id breaks each session of the
//! old process.
//!
//! [`acquire_step`] and [`member_step`] decide each step. They are pure, and
//! `formal/verus/src/session_steps.rs` proves them.

use autumn_harvest::context::{
    SESSION_ACQUIRE_ACTIVITY_NAME, SESSION_DROP_RELEASE_ACTIVITY_NAME,
    SESSION_RELEASE_ACTIVITY_NAME,
};
use autumn_harvest::failure::{
    ActivityFailure, ERROR_TYPE_SESSION_BROKEN, IntoActivityErrorString,
};
use autumn_harvest::sessions::BrokenSessionReason;
use autumn_harvest::{ExecutionId, SessionId, TimeoutType};
use rusqlite::{Connection, OptionalExtension, params};
use serde_json::Value;

use crate::error::{SqliteError, SqliteResult};
use crate::queue::{self, ClaimedTask};
use crate::worker;

/// The lease of a session, in milliseconds. It is the Postgres value.
pub const LEASE_MS: i64 = duration_ms(autumn_harvest::sessions::SESSION_MEMBER_STICKY_TIMEOUT);

/// How long an acquire with no free slot waits before it tries again.
pub const ACQUIRE_DEFER_MS: i64 = duration_ms(autumn_harvest::sessions::ACQUIRE_RETRY_BACKOFF_MIN);

/// How long a drop release waits for a live member. It is the Postgres
/// value.
pub const DROP_RELEASE_DEFER_MS: i64 = 5_000;

/// The reason a member gets when its session is not `ACTIVE` and the row
/// holds no reason. It is the Postgres text.
const NOT_ACTIVE: &str = "session is no longer ACTIVE";

const fn duration_ms(d: std::time::Duration) -> i64 {
    // The core constants are hours or milliseconds, far below `i64::MAX`
    // milliseconds.
    #[allow(clippy::cast_possible_truncation)]
    let ms = d.as_millis() as i64;
    ms
}

/// The state of a session row.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SessionState {
    /// A worker holds the session.
    Active,
    /// The host was lost, the lease expired or the run ended.
    Broken,
    /// The workflow released the session.
    Completed,
}

impl SessionState {
    /// The stored name of the state.
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Active => "ACTIVE",
            Self::Broken => "BROKEN",
            Self::Completed => "COMPLETED",
        }
    }

    fn parse(s: &str) -> SqliteResult<Self> {
        match s {
            "ACTIVE" => Ok(Self::Active),
            "BROKEN" => Ok(Self::Broken),
            "COMPLETED" => Ok(Self::Completed),
            _ => Err(SqliteError::corrupt("harvest_sessions.state")),
        }
    }
}

/// One stored session.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SessionRecord {
    /// The id that the `session:{seq}` marker records.
    pub id: SessionId,
    /// The run that opened the session.
    pub execution_id: ExecutionId,
    /// The worker that hosts the session.
    pub host_worker_id: String,
    /// The queue of the acquire.
    pub queue: String,
    /// The state of the row.
    pub state: SessionState,
    /// The acquire time, in epoch milliseconds.
    pub created_at: i64,
    /// The lease end, in epoch milliseconds.
    pub expires_at: i64,
    /// Why the session broke. `None` unless the state is `Broken`.
    pub broken_reason: Option<String>,
}

/// The worker that drains a run, as its sessions see it.
#[derive(Debug, Clone, Copy)]
pub struct SessionHost<'a> {
    /// The id that an acquire records.
    pub worker_id: &'a str,
    /// The most `ACTIVE` sessions this worker holds at once.
    pub max_sessions: u32,
}

// ── The steps ───────────────────────────────────────────────────────────────

/// What an acquire finds for its session id.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum AcquireRow {
    /// No row.
    Missing,
    /// An `ACTIVE` row of this worker.
    OwnActive,
    /// Any other row.
    Other,
}

/// What an acquire does.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum AcquireStep {
    /// Record `ActivityTimedOut { ScheduleToStart }`.
    TimeOut,
    /// Complete with this worker id. The row exists already.
    Rejoin,
    /// Fail with `SessionBroken`.
    Refuse,
    /// Write an `ACTIVE` row, then complete with this worker id.
    Grant,
    /// Wait for a slot, and spend no attempt.
    Defer,
}

/// Decide an acquire.
///
/// The deadline comes first, as on Postgres. A grant needs a free slot, so
/// a cap of `0` never grants. `formal/verus/src/session_steps.rs` proves it.
#[must_use]
pub const fn acquire_step(
    past_deadline: bool,
    row: AcquireRow,
    in_use: u32,
    cap: u32,
) -> AcquireStep {
    if past_deadline {
        AcquireStep::TimeOut
    } else {
        match row {
            AcquireRow::OwnActive => AcquireStep::Rejoin,
            AcquireRow::Other => AcquireStep::Refuse,
            AcquireRow::Missing => {
                if in_use < cap {
                    AcquireStep::Grant
                } else {
                    AcquireStep::Defer
                }
            }
        }
    }
}

/// What a member, a release or a drop release does.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum MemberStep {
    /// Run the task.
    Admit,
    /// The row is not `ACTIVE`. Fail with its stored reason.
    Refuse,
    /// Break the row: its host is not this worker.
    BreakHostLost,
    /// Break the row: its lease ended.
    BreakLeaseExpired,
}

/// Decide a session task.
///
/// `on_this_worker` holds when the row and the task pin both name this
/// worker. Only an `ACTIVE` row of this worker with a live lease admits.
/// `formal/verus/src/session_steps.rs` proves it.
#[must_use]
pub const fn member_step(active: bool, on_this_worker: bool, lease_live: bool) -> MemberStep {
    if !active {
        MemberStep::Refuse
    } else if !on_this_worker {
        MemberStep::BreakHostLost
    } else if !lease_live {
        MemberStep::BreakLeaseExpired
    } else {
        MemberStep::Admit
    }
}

// ── The store ───────────────────────────────────────────────────────────────

const SELECT_SESSION_SQL: &str = "SELECT session_id, exec_id, host_worker_id, queue, state, \
     created_at, expires_at, broken_reason FROM harvest_sessions WHERE session_id = ?1";

/// Read one session.
///
/// # Errors
///
/// Returns a database error, or [`SqliteError::Corrupt`] for a row that does
/// not parse.
pub fn read(conn: &Connection, id: SessionId) -> SqliteResult<Option<SessionRecord>> {
    let row = conn
        .prepare_cached(SELECT_SESSION_SQL)?
        .query_row(params![id.to_string()], |row| {
            Ok((
                row.get::<_, String>(0)?,
                row.get::<_, String>(1)?,
                row.get::<_, String>(2)?,
                row.get::<_, String>(3)?,
                row.get::<_, String>(4)?,
                row.get::<_, i64>(5)?,
                row.get::<_, i64>(6)?,
                row.get::<_, Option<String>>(7)?,
            ))
        })
        .optional()?;
    let Some((id, exec, host, queue, state, created_at, expires_at, broken_reason)) = row else {
        return Ok(None);
    };
    Ok(Some(SessionRecord {
        id: id
            .parse()
            .map_err(|_| SqliteError::corrupt("harvest_sessions.session_id"))?,
        execution_id: exec
            .parse()
            .map_err(|_| SqliteError::corrupt("harvest_sessions.exec_id"))?,
        host_worker_id: host,
        queue,
        state: SessionState::parse(&state)?,
        created_at,
        expires_at,
        broken_reason,
    }))
}

fn insert_active(
    conn: &Connection,
    id: SessionId,
    exec: ExecutionId,
    host: &str,
    queue: &str,
    now: i64,
) -> SqliteResult<()> {
    conn.prepare_cached(
        "INSERT INTO harvest_sessions \
         (session_id, exec_id, host_worker_id, queue, state, created_at, expires_at) \
         VALUES (?1, ?2, ?3, ?4, 'ACTIVE', ?5, ?6)",
    )?
    .execute(params![
        id.to_string(),
        exec.to_string(),
        host,
        queue,
        now,
        now.saturating_add(LEASE_MS)
    ])?;
    Ok(())
}

/// Mark an `ACTIVE` row `COMPLETED`. Any other row keeps its state.
fn mark_completed(conn: &Connection, id: SessionId, now: i64) -> SqliteResult<()> {
    conn.prepare_cached(
        "UPDATE harvest_sessions SET state = 'COMPLETED', completed_at = ?2 \
         WHERE session_id = ?1 AND state = 'ACTIVE'",
    )?
    .execute(params![id.to_string(), now])?;
    Ok(())
}

/// Mark an `ACTIVE` row `BROKEN`. Any other row keeps its state.
fn mark_broken(conn: &Connection, id: SessionId, reason: &str, now: i64) -> SqliteResult<()> {
    conn.prepare_cached(
        "UPDATE harvest_sessions SET state = 'BROKEN', broken_at = ?2, broken_reason = ?3 \
         WHERE session_id = ?1 AND state = 'ACTIVE'",
    )?
    .execute(params![id.to_string(), now, reason])?;
    Ok(())
}

/// Push the lease of an `ACTIVE` row to `now` plus [`LEASE_MS`].
///
/// # Errors
///
/// Returns a database error.
pub fn refresh_lease(conn: &Connection, id: SessionId, now: i64) -> SqliteResult<()> {
    conn.prepare_cached(
        "UPDATE harvest_sessions SET expires_at = ?2 WHERE session_id = ?1 AND state = 'ACTIVE'",
    )?
    .execute(params![id.to_string(), now.saturating_add(LEASE_MS)])?;
    Ok(())
}

/// Count the `ACTIVE` sessions of `host` whose lease is live.
///
/// A session past its lease holds no slot, as on Postgres, where the
/// scanner frees it. The read writes nothing. So a drive at a far time
/// cannot break the session of another run. That session breaks at its
/// own next claim.
fn active_sessions(conn: &Connection, host: &str, now: i64) -> SqliteResult<u32> {
    let count: i64 = conn
        .prepare_cached(
            "SELECT COUNT(*) FROM harvest_sessions \
             WHERE host_worker_id = ?1 AND state = 'ACTIVE' AND expires_at > ?2",
        )?
        .query_row(params![host, now], |row| row.get(0))?;
    Ok(u32::try_from(count).unwrap_or(u32::MAX))
}

/// Whether a task of `session` other than `task_id` is `PENDING` or
/// `RUNNING`.
///
/// A session belongs to one run, so the read names the run. The run prefix
/// of the task index then serves it.
fn has_other_live_task(
    conn: &Connection,
    exec: ExecutionId,
    session: SessionId,
    task_id: &str,
) -> SqliteResult<bool> {
    Ok(conn
        .prepare_cached(
            "SELECT EXISTS (SELECT 1 FROM harvest_tasks WHERE exec_id = ?1 \
             AND state IN ('PENDING', 'RUNNING') AND session_id = ?2 AND task_id <> ?3)",
        )?
        .query_row(
            params![exec.to_string(), session.to_string(), task_id],
            |row| row.get(0),
        )?)
}

/// Settle the sessions of a run that ends, in the caller's transaction.
///
/// Each `ACTIVE` session breaks, as the Postgres scanner breaks the session
/// of a terminal run. Each pending drop release goes, because no drive
/// claims a task of an ended run.
///
/// # Errors
///
/// Returns a database error.
pub fn end_run(conn: &Connection, exec: ExecutionId, now: i64) -> SqliteResult<()> {
    conn.prepare_cached(
        "UPDATE harvest_sessions SET state = 'BROKEN', broken_at = ?2, broken_reason = ?3 \
         WHERE exec_id = ?1 AND state = 'ACTIVE'",
    )?
    .execute(params![
        exec.to_string(),
        now,
        BrokenSessionReason::OwningWorkflowTerminal.to_string()
    ])?;
    conn.prepare_cached(
        "DELETE FROM harvest_tasks WHERE exec_id = ?1 AND state = 'PENDING' AND name = ?2",
    )?
    .execute(params![
        exec.to_string(),
        SESSION_DROP_RELEASE_ACTIVITY_NAME
    ])?;
    Ok(())
}

// ── The drain ───────────────────────────────────────────────────────────────

/// The verdict of the claim gate on a member.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Gate {
    /// Run the body.
    Admit,
    /// The gate settled the task. `true` when it appended an event.
    Settled(bool),
}

/// Whether `name` is the release of a dropped session.
fn is_drop_release(name: &str) -> bool {
    name == SESSION_DROP_RELEASE_ACTIVITY_NAME
}

/// Whether `cmd` schedules the release of a dropped session.
#[must_use]
pub fn is_drop_release_command(cmd: &autumn_harvest::WorkflowCommand) -> bool {
    matches!(cmd, autumn_harvest::WorkflowCommand::ScheduleActivity { name, .. } if is_drop_release(name))
}

/// Whether a batch holds a command that must stand alone: a mutex acquire,
/// a local activity or an external activity.
///
/// A drop release in such a batch records nothing. No body awaits it, so it
/// must not break the rule. The session drops again in the next cycle, so
/// the release comes back there. Postgres does the same.
#[must_use]
pub fn is_dedicated_batch(commands: &[autumn_harvest::WorkflowCommand]) -> bool {
    use autumn_harvest::WorkflowCommand as C;
    commands.iter().any(|c| {
        matches!(
            c,
            C::RunLocalActivity { .. }
                | C::AcquireMutex { .. }
                | C::ScheduleExternalActivity { .. }
        )
    })
}

/// The `SessionBroken` failure payload, as Postgres records it.
fn broken_payload(reason: &str) -> String {
    ActivityFailure::non_retryable(ERROR_TYPE_SESSION_BROKEN, reason).into_error_payload()
}

/// A copy of `task` that records the attempt Postgres records for a
/// refused member: the count of its earlier claims, and at least 1.
///
/// The finalize records the stored attempt plus one. A refused member runs
/// no body, so this copy takes one off first.
fn settled_attempt(task: &ClaimedTask) -> ClaimedTask {
    ClaimedTask {
        attempt: task.attempt.saturating_sub(1),
        ..task.clone()
    }
}

/// Decide a task that carries a session and settle it when it cannot run.
///
/// The row write and the terminal event share one transaction. A drop
/// release that cannot run ends with no event, as on Postgres.
fn gate(
    conn: &mut Connection,
    exec: ExecutionId,
    task: &ClaimedTask,
    session: SessionId,
    host: SessionHost<'_>,
    now: i64,
) -> SqliteResult<Gate> {
    let row = read(conn, session)?;
    let pinned_here = task.session_worker_id.as_deref() == Some(host.worker_id);
    let step = row.as_ref().map_or(MemberStep::Refuse, |r| {
        member_step(
            r.state == SessionState::Active,
            pinned_here && r.host_worker_id == host.worker_id,
            now < r.expires_at,
        )
    });
    let reason = match step {
        MemberStep::Admit => return Ok(Gate::Admit),
        MemberStep::BreakHostLost => BrokenSessionReason::HostWorkerLostHeartbeat.to_string(),
        MemberStep::BreakLeaseExpired => BrokenSessionReason::LeaseExpired.to_string(),
        MemberStep::Refuse => row
            .and_then(|r| r.broken_reason)
            .unwrap_or_else(|| NOT_ACTIVE.to_string()),
    };
    let tx = conn.transaction()?;
    mark_broken(&tx, session, &reason, now)?;
    let produced = if is_drop_release(&task.name) {
        queue::finish_task(&tx, &task.task_id)?;
        false
    } else {
        worker::finalize_within_tx(
            &tx,
            exec,
            &settled_attempt(task),
            1,
            now,
            now,
            Err(broken_payload(&reason)),
            &[],
        )?
    };
    tx.commit()?;
    Ok(Gate::Settled(produced))
}

/// Check a claimed member before its body runs.
///
/// An admitted member pushes the lease of its session. A task with no
/// session is always admitted.
///
/// # Errors
///
/// Returns a database error.
pub fn admit_member(
    conn: &mut Connection,
    exec: ExecutionId,
    task: &ClaimedTask,
    host: SessionHost<'_>,
    now: i64,
) -> SqliteResult<Gate> {
    let Some(session) = task.session_id else {
        return Ok(Gate::Admit);
    };
    let verdict = gate(conn, exec, task, session, host, now)?;
    if verdict == Gate::Admit {
        refresh_lease(conn, session, now)?;
    }
    Ok(verdict)
}

/// Run a claimed acquire, release or drop release.
///
/// Returns `true` when the run may progress, as
/// [`drain_ready`](crate::worker::drain_ready) does.
///
/// `codecs` reads the input of an acquire, as the Postgres worker reads it.
///
/// # Errors
///
/// Returns a database error, or [`SqliteError::Corrupt`] for a release that
/// does not name a session. An acquire input that is not a session id
/// returns [`SqliteError::InvalidSessionInput`], and the drive then fails
/// the run.
pub fn run_reserved(
    conn: &mut Connection,
    exec: ExecutionId,
    task: &ClaimedTask,
    host: SessionHost<'_>,
    codecs: &autumn_harvest::payload_codec::PayloadCodecs,
    now: i64,
) -> SqliteResult<bool> {
    if task.name == SESSION_ACQUIRE_ACTIVITY_NAME {
        return acquire(conn, exec, task, host, codecs, now);
    }
    debug_assert!(
        task.name == SESSION_RELEASE_ACTIVITY_NAME || is_drop_release(&task.name),
        "only a reserved session task reaches here"
    );
    let session = task
        .session_id
        .ok_or_else(|| SqliteError::corrupt("harvest_tasks.session_id"))?;
    if let Gate::Settled(produced) = gate(conn, exec, task, session, host, now)? {
        return Ok(produced);
    }
    // A dropped owner can leave a member queued or in retry. The slot stays
    // held until it ends, as on Postgres.
    if is_drop_release(&task.name) && has_other_live_task(conn, exec, session, &task.task_id)? {
        queue::defer_task(
            conn,
            &task.task_id,
            now.saturating_add(DROP_RELEASE_DEFER_MS),
        )?;
        return Ok(false);
    }
    let tx = conn.transaction()?;
    mark_completed(&tx, session, now)?;
    let produced = worker::finalize_within_tx(&tx, exec, task, 1, now, now, Ok(Value::Null), &[])?;
    tx.commit()?;
    Ok(produced)
}

/// Run a claimed acquire.
///
/// The input of the task holds the session id. The claim already decoded a
/// cell that decodes, and it left a cell that does not as stored. The
/// shared rule reads both, as on Postgres. An input that is not a session
/// id fails the run, and the task records no attempt.
fn acquire(
    conn: &mut Connection,
    exec: ExecutionId,
    task: &ClaimedTask,
    host: SessionHost<'_>,
    codecs: &autumn_harvest::payload_codec::PayloadCodecs,
    now: i64,
) -> SqliteResult<bool> {
    let session: SessionId = autumn_harvest::sessions::session_id_of_input(&task.input, codecs)
        .ok_or_else(|| SqliteError::InvalidSessionInput {
            execution_id: exec,
            reason: autumn_harvest::sessions::INVALID_ACQUIRE_INPUT.to_owned(),
        })?;
    let past_deadline = task.schedule_to_start_at.is_some_and(|at| now >= at);
    let tx = conn.transaction()?;
    let existing = read(&tx, session)?;
    let row = match &existing {
        None => AcquireRow::Missing,
        Some(r) if r.state == SessionState::Active && r.host_worker_id == host.worker_id => {
            AcquireRow::OwnActive
        }
        Some(_) => AcquireRow::Other,
    };
    let in_use = if row == AcquireRow::Missing && !past_deadline {
        active_sessions(&tx, host.worker_id, now)?
    } else {
        0
    };
    let produced = match acquire_step(past_deadline, row, in_use, host.max_sessions) {
        AcquireStep::TimeOut => {
            worker::finalize_timeout_within_tx(&tx, exec, task, TimeoutType::ScheduleToStart)?;
            true
        }
        AcquireStep::Defer => {
            let retry = now.saturating_add(ACQUIRE_DEFER_MS);
            let run_at = task.schedule_to_start_at.map_or(retry, |at| retry.min(at));
            queue::defer_task(&tx, &task.task_id, run_at)?;
            false
        }
        AcquireStep::Refuse => {
            // A row of a lost host breaks first, so its members fail too.
            if let Some(r) = &existing
                && r.state == SessionState::Active
            {
                mark_broken(
                    &tx,
                    session,
                    &BrokenSessionReason::HostWorkerLostHeartbeat.to_string(),
                    now,
                )?;
            }
            let reason = read(&tx, session)?.map_or_else(
                || NOT_ACTIVE.to_string(),
                |r| {
                    r.broken_reason.unwrap_or_else(|| {
                        format!("session state is {}, not ACTIVE", r.state.as_str())
                    })
                },
            );
            let message = format!(
                "session {session} was already broken before acquisition resolved: {reason}"
            );
            worker::finalize_within_tx(
                &tx,
                exec,
                task,
                1,
                now,
                now,
                Err(broken_payload(&message)),
                &[],
            )?
        }
        step @ (AcquireStep::Grant | AcquireStep::Rejoin) => {
            if step == AcquireStep::Grant {
                insert_active(&tx, session, exec, host.worker_id, &task.queue, now)?;
            }
            worker::finalize_within_tx(
                &tx,
                exec,
                task,
                1,
                now,
                now,
                Ok(Value::from(host.worker_id)),
                &[],
            )?
        }
    };
    tx.commit()?;
    Ok(produced)
}

#[cfg(test)]
mod tests {
    use super::*;

    const ROWS: [AcquireRow; 3] = [
        AcquireRow::Missing,
        AcquireRow::OwnActive,
        AcquireRow::Other,
    ];

    #[test]
    fn a_past_deadline_always_times_out() {
        for row in ROWS {
            for (in_use, cap) in [(0, 0), (0, 1), (5, 3)] {
                assert_eq!(acquire_step(true, row, in_use, cap), AcquireStep::TimeOut);
            }
        }
    }

    #[test]
    fn a_grant_needs_a_missing_row_and_a_free_slot() {
        for row in ROWS {
            for in_use in 0..4 {
                for cap in 0..4 {
                    let step = acquire_step(false, row, in_use, cap);
                    assert_eq!(
                        step == AcquireStep::Grant,
                        row == AcquireRow::Missing && in_use < cap,
                        "{row:?} {in_use}/{cap}"
                    );
                }
            }
        }
    }

    #[test]
    fn a_cap_of_zero_never_grants() {
        for in_use in [0, 1, u32::MAX] {
            assert_eq!(
                acquire_step(false, AcquireRow::Missing, in_use, 0),
                AcquireStep::Defer
            );
        }
    }

    #[test]
    fn an_existing_row_rejoins_or_refuses() {
        assert_eq!(
            acquire_step(false, AcquireRow::OwnActive, 9, 0),
            AcquireStep::Rejoin
        );
        assert_eq!(
            acquire_step(false, AcquireRow::Other, 0, 9),
            AcquireStep::Refuse
        );
    }

    #[test]
    fn only_an_active_local_live_session_admits() {
        for active in [false, true] {
            for here in [false, true] {
                for live in [false, true] {
                    let step = member_step(active, here, live);
                    assert_eq!(step == MemberStep::Admit, active && here && live);
                }
            }
        }
    }

    #[test]
    fn a_member_step_names_the_first_failed_check() {
        assert_eq!(member_step(false, false, false), MemberStep::Refuse);
        assert_eq!(member_step(true, false, false), MemberStep::BreakHostLost);
        assert_eq!(
            member_step(true, true, false),
            MemberStep::BreakLeaseExpired
        );
    }

    #[test]
    fn each_state_round_trips() {
        for state in [
            SessionState::Active,
            SessionState::Broken,
            SessionState::Completed,
        ] {
            assert_eq!(SessionState::parse(state.as_str()).unwrap(), state);
        }
        assert!(SessionState::parse("LOST").is_err());
    }

    #[test]
    fn the_lease_is_the_postgres_lease() {
        assert_eq!(LEASE_MS, 24 * 3_600_000);
        assert_eq!(ACQUIRE_DEFER_MS, 100);
    }
}
