//! Row locks, history loads and recheck predicates of timeout enforcement.

use super::classify::TimeoutReason;
use super::scan::TimeoutScanCursor;
use crate::cached_stmt::CachePreparedDsl as _;
use crate::error::HarvestError;
use crate::error::HarvestResult;
use crate::event::WorkflowEvent;
use crate::models::TaskQueueItem;
use crate::models::WorkflowExecution;
use crate::schema::harvest_workflow_executions;
use crate::store;
use diesel::OptionalExtension;
use diesel::QueryDsl;
use diesel::SelectableHelper;
use diesel_async::AsyncPgConnection;
use diesel_async::RunQueryDsl;
use std::collections::HashSet;

/// Which task-timeout scan one pass runs (issue #1795).
pub enum TaskScan<'a> {
    /// Every expired row. The public [`enforce_timeouts_once`] keeps this.
    All,
    /// One bounded page per reason. The spawned checker uses this.
    Batch {
        cursor: &'a mut TimeoutScanCursor,
        limit: i64,
    },
}

pub(super) fn timeout_error(task_name: &str, reason: &TimeoutReason) -> String {
    HarvestError::Timeout {
        timeout_type: reason.timeout_type(),
        task_name: task_name.to_string(),
    }
    .to_string()
}

fn find_pending_scheduled_activity(
    history: &[WorkflowEvent],
    activity_name: &str,
) -> HarvestResult<crate::types::ActivityExecId> {
    let terminal_ids = history
        .iter()
        .filter_map(|event| match event {
            WorkflowEvent::ActivityCompleted { activity_id, .. }
            | WorkflowEvent::ActivityFailed { activity_id, .. }
            | WorkflowEvent::ActivityTimedOut { activity_id, .. } => Some(*activity_id),
            _ => None,
        })
        .collect::<HashSet<_>>();

    let mut pending = None;
    for event in history {
        if let WorkflowEvent::ActivityScheduled {
            activity_id, name, ..
        } = event
            && name == activity_name
            && !terminal_ids.contains(activity_id)
        {
            if pending.is_some() {
                return Err(HarvestError::non_deterministic_simple(format!(
                    "multiple pending scheduled activities named '{activity_name}' found in history"
                )));
            }
            pending = Some(*activity_id);
        }
    }

    pending.ok_or_else(|| {
        HarvestError::NotFound(format!(
            "no pending scheduled activity '{activity_name}' in workflow history"
        ))
    })
}

fn find_pending_scheduled_activity_by_id(
    history: &[WorkflowEvent],
    requested_activity_id: crate::types::ActivityExecId,
    activity_name: &str,
) -> HarvestResult<crate::types::ActivityExecId> {
    let mut scheduled = false;
    let mut terminal = false;

    for event in history {
        match event {
            WorkflowEvent::ActivityScheduled {
                activity_id, name, ..
            } if *activity_id == requested_activity_id => {
                if name != activity_name {
                    return Err(HarvestError::non_deterministic_simple(format!(
                        "activity task id '{}' was scheduled for '{name}', not '{activity_name}'",
                        requested_activity_id.as_uuid()
                    )));
                }
                scheduled = true;
            }
            WorkflowEvent::ActivityCompleted { activity_id, .. }
            | WorkflowEvent::ActivityFailed { activity_id, .. }
            | WorkflowEvent::ActivityTimedOut { activity_id, .. }
                if *activity_id == requested_activity_id =>
            {
                terminal = true;
            }
            _ => {}
        }
    }

    if scheduled && !terminal {
        Ok(requested_activity_id)
    } else if terminal {
        Err(HarvestError::NotFound(format!(
            "activity '{activity_name}' with id '{}' already has a terminal event",
            requested_activity_id.as_uuid()
        )))
    } else {
        Err(HarvestError::NotFound(format!(
            "no scheduled activity '{activity_name}' with id '{}' in workflow history",
            requested_activity_id.as_uuid()
        )))
    }
}

/// `true` when any `ActivityScheduled` event named `activity_name` already
/// has a terminal event (`ActivityCompleted`/`ActivityFailed`/
/// `ActivityTimedOut`) recorded in `history`.
///
/// Used by the legacy-row branch of [`force_fail_activity`] (`activity_id =
/// NULL` on the task row). The name-based fallback in
/// [`pending_activity_id_for_task`] reports "no pending activity" as
/// `NotFound`. It does not tell "never scheduled" from "already terminal",
/// and only the latter is the documented `409` conflict.
pub(super) fn named_activity_has_terminal_event(
    history: &[WorkflowEvent],
    activity_name: &str,
) -> bool {
    history.iter().any(|event| {
        matches!(
            event,
            WorkflowEvent::ActivityScheduled { activity_id, name, .. }
                if name == activity_name && has_activity_terminal_event(history, *activity_id)
        )
    })
}

fn has_activity_terminal_event(
    history: &[WorkflowEvent],
    activity_id: crate::types::ActivityExecId,
) -> bool {
    history.iter().any(|event| {
        matches!(
            event,
            WorkflowEvent::ActivityCompleted { activity_id: id, .. }
                | WorkflowEvent::ActivityFailed { activity_id: id, .. }
                | WorkflowEvent::ActivityTimedOut { activity_id: id, .. }
                if *id == activity_id
        )
    })
}

/// Resolve the pending (non-terminal) `ActivityScheduled` id a task row
/// corresponds to, if any.
///
/// `pub(crate)` so [`crate::sessions::enforce_broken_sessions`] (issue #606)
/// reuses the same resolution when it fails a hard-pinned session-member
/// task. That avoids a fourth hand-rolled copy. This function and the
/// already-duplicated sibling in `worker.rs` set the precedent for this small
/// helper trio.
pub fn pending_activity_id_for_task(
    history: &[WorkflowEvent],
    task: &TaskQueueItem,
    activity_name: &str,
) -> HarvestResult<Option<crate::types::ActivityExecId>> {
    if let Some(activity_id) = task.activity_id {
        let activity_id = crate::types::ActivityExecId::from_uuid(activity_id);
        if has_activity_terminal_event(history, activity_id) {
            return Ok(None);
        }
        return find_pending_scheduled_activity_by_id(history, activity_id, activity_name)
            .map(Some);
    }

    find_pending_scheduled_activity(history, activity_name).map(Some)
}

pub async fn lock_workflow_execution_and_load_history(
    conn: &mut AsyncPgConnection,
    exec_id: crate::types::ExecutionId,
    codecs: &crate::payload_codec::PayloadCodecs,
) -> HarvestResult<store::EventHistory> {
    Ok(
        lock_workflow_execution_row_and_load_history(conn, exec_id, codecs)
            .await?
            .1,
    )
}

/// Like [`lock_workflow_execution_and_load_history`], but also returns the
/// locked execution row itself. The `SELECT ... FOR UPDATE` loads the full row
/// anyway. So a caller that needs row-current execution metadata under the
/// lock gets it without a second query. An example is
/// [`enforce_activity_timeout`]'s PAUSED re-check (issue #609 post-review
/// hardening). Mirrors `worker.rs`'s sibling of the same name.
pub(super) async fn lock_workflow_execution_row_and_load_history(
    conn: &mut AsyncPgConnection,
    exec_id: crate::types::ExecutionId,
    codecs: &crate::payload_codec::PayloadCodecs,
) -> HarvestResult<(WorkflowExecution, store::EventHistory)> {
    let execution = harvest_workflow_executions::table
        .find(exec_id.as_uuid())
        .for_update()
        .select(WorkflowExecution::as_select())
        // A load by primary key has one plan. `first` adds this limit.
        .limit(1)
        .cache_prepared()
        .get_result(conn)
        .await
        .optional()
        .map_err(crate::error::database_error)?
        .ok_or_else(|| HarvestError::NotFound(format!("workflow execution {exec_id}")))?;

    // Codec-aware, NOT `store::load_history`, for the same reason as the
    // sibling in `worker.rs`. The engine's writes encode through the configured
    // registry, so an identity read raises `UnknownCodecKey` on the first keyed
    // envelope.
    let history = store::load_history_with_codecs(conn, exec_id, codecs).await?;
    Ok((execution, history))
}

pub async fn task_state_for_update(
    conn: &mut AsyncPgConnection,
    task_id: uuid::Uuid,
) -> HarvestResult<Option<String>> {
    use crate::schema::harvest_task_queue::dsl;

    dsl::harvest_task_queue
        .find(task_id)
        .for_update()
        .select(dsl::state)
        .first(conn)
        .await
        .optional()
        .map_err(crate::error::database_error)
}

/// A task row read under its `FOR UPDATE` lock by [`enforce_activity_timeout`].
pub(super) struct LockedTask {
    pub(super) state: String,
    /// The row-current deadline. The frozen-row half of the PAUSED re-check
    /// ([`pause_suppresses_timeout_enforcement`]) and the retry deadline
    /// check (issue #1809) read it, not the scan-time snapshot.
    pub(super) schedule_to_close_at: Option<jiff::Timestamp>,
    /// The row-current poison-pill count. A timeout retry keeps it.
    pub(super) crash_strikes: i32,
    /// The row is `RUNNING` under the claim that the scan saw (issue #1809).
    pub(super) scanned_claim: bool,
    /// The handler of the scanned claim started (issue #1809).
    pub(super) handler_started: bool,
    /// The `started_at` of the `RUNNING` claim that holds the row now, when
    /// its handler started (issue #1809). A schedule-to-close timeout ends
    /// this claim, which can be later than the scanned one.
    pub(super) current_started_claim: Option<jiff::Timestamp>,
    /// How long the handler of the claim that holds the row now has run, when
    /// it started (issue #1809). The database clock measures it, because that
    /// clock also wrote the start.
    pub(super) current_handler_elapsed_secs: Option<f64>,
    /// The row-current `attempt`. With `current_started_claim`, it names the
    /// claim that holds the row now.
    pub(super) attempt: i32,
    /// The heartbeat deadline has passed on the row-current values.
    pub(super) heartbeat_expired: bool,
}

/// SQL for [`lock_task_for_timeout`].
///
/// `clock_timestamp()`, not `NOW()`: this transaction can wait on row locks,
/// and `NOW()` is frozen at its start.
const LOCK_TASK_FOR_TIMEOUT_SQL: &str = "SELECT state, schedule_to_close_at, crash_strikes, \
         worker_id, attempt, started_at, handler_started_attempt, \
         EXTRACT(EPOCH FROM clock_timestamp() - handler_started_at)::float8 \
             AS handler_elapsed_secs, \
         COALESCE(heartbeat_timeout IS NOT NULL \
             AND COALESCE(last_heartbeat_at, started_at) + heartbeat_timeout \
                 < clock_timestamp(), false) AS heartbeat_expired \
     FROM harvest_task_queue WHERE id = $1 FOR UPDATE";

#[derive(diesel::QueryableByName)]
struct LockedTaskRow {
    #[diesel(sql_type = diesel::sql_types::Text)]
    state: String,
    #[diesel(sql_type = diesel::sql_types::Nullable<diesel::sql_types::Timestamptz>)]
    #[diesel(deserialize_as = crate::time::sql::NullableTimestamp)]
    schedule_to_close_at: Option<jiff::Timestamp>,
    #[diesel(sql_type = diesel::sql_types::Integer)]
    crash_strikes: i32,
    #[diesel(sql_type = diesel::sql_types::Nullable<diesel::sql_types::Text>)]
    worker_id: Option<String>,
    #[diesel(sql_type = diesel::sql_types::Integer)]
    attempt: i32,
    #[diesel(sql_type = diesel::sql_types::Nullable<diesel::sql_types::Timestamptz>)]
    #[diesel(deserialize_as = crate::time::sql::NullableTimestamp)]
    started_at: Option<jiff::Timestamp>,
    #[diesel(sql_type = diesel::sql_types::Nullable<diesel::sql_types::Integer>)]
    handler_started_attempt: Option<i32>,
    #[diesel(sql_type = diesel::sql_types::Nullable<diesel::sql_types::Double>)]
    handler_elapsed_secs: Option<f64>,
    #[diesel(sql_type = diesel::sql_types::Bool)]
    heartbeat_expired: bool,
}

/// Locked (`FOR UPDATE`) read of a task row for [`enforce_activity_timeout`].
///
/// A claim is the pair `(worker_id, attempt)`, but a self-release before the
/// handler lets a later claim reuse the pair. `started_at` tells the two
/// claims apart, so `scanned_claim` compares all three with the scan
/// snapshot `task`.
pub(super) async fn lock_task_for_timeout(
    conn: &mut AsyncPgConnection,
    task: &TaskQueueItem,
) -> HarvestResult<Option<LockedTask>> {
    let row = diesel::sql_query(LOCK_TASK_FOR_TIMEOUT_SQL)
        .bind::<diesel::sql_types::Uuid, _>(task.id)
        .get_result::<LockedTaskRow>(conn)
        .await
        .optional()
        .map_err(crate::error::database_error)?;
    Ok(row.map(|row| {
        let running = row.state == "RUNNING";
        let scanned_claim = running
            && row.worker_id == task.worker_id
            && row.attempt == task.attempt
            && row.started_at == task.started_at;
        let current_handler_started = running && row.handler_started_attempt == Some(row.attempt);
        LockedTask {
            handler_started: scanned_claim && current_handler_started,
            scanned_claim,
            current_started_claim: row.started_at.filter(|_| current_handler_started),
            current_handler_elapsed_secs: row
                .handler_elapsed_secs
                .filter(|_| current_handler_started),
            attempt: row.attempt,
            heartbeat_expired: row.heartbeat_expired,
            crash_strikes: row.crash_strikes,
            state: row.state,
            schedule_to_close_at: row.schedule_to_close_at,
        }
    }))
}

/// The result of [`enforce_activity_timeout`]'s transaction. `None` means
/// the task moved on and the transaction changed nothing.
pub(super) type TimeoutEnforcement = Option<ActivityTimeoutOutcome>;

/// What [`enforce_activity_timeout`] did to a timed-out activity task.
#[derive(Debug, Clone, Copy)]
pub(super) struct ActivityTimeoutOutcome {
    /// The task went back to `PENDING` for a retry (issue #1809).
    pub(super) retried: bool,
    /// The handler of the timed-out attempt started (issue #1809).
    pub(super) handler_started: bool,
    /// The timed-out claim is the one the scan saw (issue #1809).
    pub(super) scanned_claim: bool,
    /// The `started_at` of the timed-out claim, when its handler started.
    /// The enforcer then counts that attempt as a failed one.
    pub(super) started_attempt: Option<jiff::Timestamp>,
    /// How long the handler of the timed-out attempt ran. The attempt
    /// duration counts from its start, as on the worker path.
    pub(super) handler_elapsed_secs: Option<f64>,
}

/// SQL for [`schedule_to_start_still_expired`], exposed for shape tests.
///
/// `FOR UPDATE` so the read serializes against the `scheduled_at` shift of
/// `resume_queue`. It uses `clock_timestamp()`, not `NOW()`. `NOW()` is frozen
/// at transaction start, before this transaction waited on the queue advisory
/// lock, so it would judge the deadline against a stale instant.
///
/// **Lock ordering (issue #619):** this locks a `harvest_task_queue` row. So it
/// may only run *after* the execution row is locked. See
/// [`schedule_to_start_still_expired_unlocked_query`] for the fast path that
/// runs before it and why the split exists.
#[cfg(feature = "db")]
#[must_use]
pub(super) const fn schedule_to_start_still_expired_query() -> &'static str {
    "SELECT COALESCE(scheduled_at + schedule_to_start < clock_timestamp(), false) AS expired \
     FROM harvest_task_queue \
     WHERE id = $1 AND schedule_to_start IS NOT NULL \
     FOR UPDATE"
}

/// SQL for [`schedule_to_start_still_expired_unlocked`], exposed for shape tests.
///
/// Byte-identical to [`schedule_to_start_still_expired_query`] minus the
/// `FOR UPDATE`, so the two can never disagree about the deadline predicate.
///
/// # Why the split exists (issue #619)
///
/// The documented `harvest_task_queue` lock order is **execution row → task
/// row**, and `resume_workflow_execution` follows it. It holds the execution
/// row `FOR UPDATE`, then shifts the task rows of this execution with a plain,
/// *waiting* `UPDATE`. Unlike its external-task sibling, that shift has no
/// `SKIP LOCKED` escape. An earlier version placed the locked re-read *before*
/// the execution lock. That inverted the order for `ScheduleToStart`.
/// Enforcement held a task row and waited on the execution row. A resume held
/// the execution row and waited on that task row. Postgres would abort one of
/// them, failing either the timeout sweep or the operator's resume.
///
/// So the authoritative locked re-read moved *after* the execution lock. This
/// unlocked variant took its place as a **fast path**. It bails out of the
/// common held-task case before the execution-row lock and history load, and
/// it takes no lock of its own. It is advisory only: a concurrent resume can
/// still commit between it and the authoritative check.
/// `worker::process_workflow_task` uses the same fast-path/authoritative split
/// for its PAUSED re-check.
#[cfg(feature = "db")]
#[must_use]
pub(super) const fn schedule_to_start_still_expired_unlocked_query() -> &'static str {
    "SELECT COALESCE(scheduled_at + schedule_to_start < clock_timestamp(), false) AS expired \
     FROM harvest_task_queue \
     WHERE id = $1 AND schedule_to_start IS NOT NULL"
}

/// Locked re-read of a task's *row-current* schedule-to-start deadline (issue
/// #619).
///
/// [`find_timed_out_tasks`] produces a snapshot. A whole pause/resume cycle can
/// complete before enforcement reaches a given row in a large batch. Resume
/// credits the held time back by shifting `scheduled_at` forward, then
/// **deletes** the pause row. The pause re-check then finds nothing to
/// suppress on. Without this re-read, enforcement uses the scan-time deadline.
/// It times the task out just after its deadline was credited. On the workflow
/// path that seals the entire execution `TIMED_OUT`, which AC3/AC4 forbid.
///
/// Returns `false` (*do not enforce*) when the row is gone, when it carries no
/// `schedule_to_start`, or when the row-current deadline is not in the past.
/// This errs in the safe direction: this scan or a later one catches a task
/// that is still expired.
///
/// # Errors
///
/// Returns [`crate::error::HarvestError::Database`] on query failure.
#[cfg(feature = "db")]
pub(super) async fn schedule_to_start_still_expired(
    conn: &mut AsyncPgConnection,
    task_id: uuid::Uuid,
) -> HarvestResult<bool> {
    use diesel_async::RunQueryDsl;

    #[derive(diesel::QueryableByName)]
    struct ExpiredRow {
        #[diesel(sql_type = diesel::sql_types::Bool)]
        expired: bool,
    }

    let row: Option<ExpiredRow> = diesel::sql_query(schedule_to_start_still_expired_query())
        .bind::<diesel::sql_types::Uuid, _>(task_id)
        .get_result(conn)
        .await
        .optional()
        .map_err(crate::error::database_error)?;
    Ok(row.is_some_and(|r| r.expired))
}

/// Non-locking fast-path twin of [`schedule_to_start_still_expired`].
///
/// Takes **no** row lock, so it is safe to run before the execution row is
/// locked. Advisory only: a resume can commit between this and the
/// authoritative locked check, so a `true` here must always be re-confirmed
/// under the execution lock. A `false` is safe to act on at once. The deadline
/// can only move *forward*, because a resume credits held time. A concurrent
/// resume cannot expire a task that this reports as un-expired.
///
/// # Errors
///
/// Returns [`crate::error::HarvestError::Database`] on query failure.
#[cfg(feature = "db")]
pub(super) async fn schedule_to_start_still_expired_unlocked(
    conn: &mut AsyncPgConnection,
    task_id: uuid::Uuid,
) -> HarvestResult<bool> {
    use diesel_async::RunQueryDsl;

    #[derive(diesel::QueryableByName)]
    struct ExpiredRow {
        #[diesel(sql_type = diesel::sql_types::Bool)]
        expired: bool,
    }

    let row: Option<ExpiredRow> =
        diesel::sql_query(schedule_to_start_still_expired_unlocked_query())
            .bind::<diesel::sql_types::Uuid, _>(task_id)
            .get_result(conn)
            .await
            .optional()
            .map_err(crate::error::database_error)?;
    Ok(row.is_some_and(|r| r.expired))
}

/// Returns the set of task states that are valid for a given timeout reason.
///
/// `enforce_activity_timeout` skips rows whose current state is not in this
/// set. That guards against double-enforcement races. Two scanner ticks can
/// race on the same row, or a worker can complete a task between the scan and
/// enforcement.
pub(super) const fn expected_task_states_for_timeout(
    reason: &TimeoutReason,
) -> &'static [&'static str] {
    match reason {
        TimeoutReason::Heartbeat | TimeoutReason::StartToClose => &["RUNNING"],
        TimeoutReason::ScheduleToStart => &["PENDING"],
        // ScheduleToClose fires for both: mid-execution (RUNNING) and queued
        // past the deadline before any worker claimed it (PENDING).
        TimeoutReason::ScheduleToClose => &["RUNNING", "PENDING"],
    }
}

/// Pure decision rule for the PAUSED re-check that the timeout enforcers run
/// under the execution row lock (issue #609). `true` means "skip enforcement
/// for this task without mutating anything". The row stays
/// `PENDING`/`RUNNING`, and no `ActivityTimedOut` is appended. The pause
/// machinery (claim-gate freeze + resume-time deadline shift) covers it.
///
/// The scan-time PAUSED exclusions protect only a non-locking snapshot. They
/// are the blanket `NOT EXISTS` of [`schedule_to_close_timeout_query`], the
/// frozen-row carve-out of [`schedule_to_start_timeout_query`], and the Diesel
/// filter of [`enforce_external_task_timeouts`]. A pause that committed after
/// the scan, or while enforcement waited on the execution row lock, was once
/// enforced anyway. That appended a timeout event mid-pause. This re-check is
/// the guarantee. It reads the state *under* the execution row lock, which
/// `pause_workflow_execution` also holds, so the two serialize.
///
/// Per-reason scoping mirrors the scan queries exactly:
/// - `ScheduleToClose`: pause suspends the cross-retry deadline clock
///   outright (issue #609, AC5) — always skip while paused.
/// - `ScheduleToStart`: stays pause-blind **except** for a row that is now
///   frozen (`schedule_to_close_at` set and elapsed). A row unfrozen at scan
///   time can become frozen before enforcement locks it: the pause commits
///   and the deadline elapses in the gap. A schedule-to-start failure
///   mid-pause would destroy exactly the state the frozen-row carve-out
///   preserves. An *unfrozen* pending row of a paused execution stays
///   claimable, because activities are not pause-gated. Its schedule-to-start
///   signal (worker capacity) stays genuine and stays enforced.
/// - `Heartbeat`/`StartToClose`: pause-blind on purpose. Dispatched work runs
///   to completion under pause (issue #383), so a hung in-flight activity of a
///   paused execution still times out on its own merits.
pub(super) fn pause_suppresses_timeout_enforcement(
    reason: &TimeoutReason,
    execution_state: &str,
    row_schedule_to_close_at: Option<jiff::Timestamp>,
    now: jiff::Timestamp,
) -> bool {
    if execution_state != "PAUSED" {
        return false;
    }
    match reason {
        TimeoutReason::ScheduleToClose => true,
        TimeoutReason::ScheduleToStart => {
            row_schedule_to_close_at.is_some_and(|deadline| deadline <= now)
        }
        TimeoutReason::Heartbeat | TimeoutReason::StartToClose => false,
    }
}

/// Pure verdict for the locked re-read of an external-task row inside the
/// per-task transaction of [`enforce_external_task_timeouts`] (issue #609).
/// `true` means "the row is still an enforceable schedule-to-close timeout":
/// it is still open (`PENDING`) and its deadline is still elapsed. `false`
/// means a concurrent writer won the race after the scan snapshot. A
/// completion or failure flipped the state, or `extend_deadline` or the
/// pause-span shift of a resume pushed `schedule_to_close_at` back into the
/// future. The scanner then skips the row entirely: no state flip, no
/// `ActivityTimedOut` event, not counted.
///
/// The locked re-read that this feeds replaces trust in the scan snapshot.
/// Older code re-verified the snapshot with filters on the claiming `UPDATE`.
/// The re-read lets the row lock come *before* the execution row lock. See
/// the lock-ordering convention comment inside
/// [`enforce_external_task_timeouts`].
pub(super) fn external_task_timeout_still_due(
    state: &str,
    schedule_to_close_at: jiff::Timestamp,
    now: jiff::Timestamp,
) -> bool {
    state == "PENDING" && schedule_to_close_at < now
}

/// What a task timeout may do to its owning execution.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum TaskTimeoutDisposition {
    /// The run is open. Enforce the timeout: a workflow task seals the run
    /// `TIMED_OUT`, and an activity task retries or records the timeout.
    Enforce,
    /// The run is already sealed. Fail the orphan task and nothing else.
    FailTaskOnly,
    /// The row is a staged shard copy. Do not touch it.
    Skip,
}

/// Classify the locked execution state for a task timeout.
///
/// `PAUSED` is open, as on the quarantine and poison-pill paths (issue
/// #383). A terminal state never changes, so a late timeout cannot rewrite
/// the recorded outcome of a run. That holds for an activity task too: its
/// timeout appends no event to a sealed history and starts no new attempt
/// (issue #1870).
pub(super) fn task_timeout_disposition(state: &str) -> TaskTimeoutDisposition {
    match state {
        "RUNNING" | "PAUSED" => TaskTimeoutDisposition::Enforce,
        s if crate::erase::is_terminal_state(s) => TaskTimeoutDisposition::FailTaskOnly,
        _ => TaskTimeoutDisposition::Skip,
    }
}
