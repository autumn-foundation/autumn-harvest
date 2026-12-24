//! Per-command persistence inside a cycle.

use std::collections::HashMap;

use autumn_harvest::{ActivityExecId, ExecutionId, TimerId, WorkflowCommand, WorkflowEvent};
use rusqlite::Connection;
use serde_json::Value;

use crate::error::{SqliteError, SqliteResult};
use crate::history_cap::HistoryCapReason;
use crate::{mutex, queue, session, store, worker};

use super::features::command_name;
use super::spec::ActivitySpec;

/// The result of [`SqliteRuntime::apply_commands`](crate::SqliteRuntime::apply_commands).
pub(super) enum Applied {
    /// The batch committed. `produced` is `true` when a durable row changed.
    /// `local` is a local activity to run after the commit (issue #2029).
    Committed {
        produced: bool,
        local: Option<worker::LocalRun>,
    },
    /// The batch reached a history cap and rolled back (issue #2023).
    CapReached(HistoryCapReason),
}

/// A command that dispatches work or waits for it. A continue-as-new drain
/// drops it (issue #2023).
pub(super) const fn is_dispatch(cmd: &WorkflowCommand) -> bool {
    matches!(
        cmd,
        WorkflowCommand::ScheduleActivity { .. }
            | WorkflowCommand::ScheduleExternalActivity { .. }
            | WorkflowCommand::StartTimer { .. }
            | WorkflowCommand::WaitForSignal { .. }
    )
}

/// Atomic dispatch pair (AC6): append `ActivityScheduled` **and** insert the
/// task-queue row on the same connection/transaction. Callers pass a
/// `rusqlite::Transaction` (via `&tx`) so a crash cannot land the event without
/// the row.
///
/// `max_attempts` carries the scheduling command's `retry_policy_override`
/// (issue #1069). `Some(n)` persists the workflow's declared/per-call retry cap
/// onto the task row. `None` leaves it NULL, so the worker falls back to the
/// registered [`ActivitySpec`] default.
///
/// `retry_policy_json` carries the WHOLE serialized `retry_policy_override`
/// (issue #1069). So the worker honors backoff timing and non-retryable
/// classification, not just the attempt cap. It is `None` on the raw path.
///
/// `start_to_close_ms` carries the scheduling command's `start_to_close_override`
/// (issue #1069). `Some(ms)` persists the per-activity start-to-close budget onto
/// the task row, and the worker enforces it as a post-execution outcome. `None`
/// leaves it NULL (no budget, prior behavior).
///
/// `schedule_to_close_at`/`defaults_frozen` carry the FROZEN total (cross-retry)
/// deadline and the resolved-defaults flag (issue #1068). They are `Some(at)` +
/// `true` when the activity was registered at schedule time; the four scalars
/// are frozen on the row. They are `None` + `false` for a late registration; the
/// worker freezes them at first claim. `run_at` is recorded as the stable
/// `scheduled_at` anchor (see [`queue::enqueue_activity`]). So the frozen
/// deadline is measured from when the activity was first scheduled.
#[allow(clippy::too_many_arguments)]
pub fn persist_scheduled_activity(
    conn: &Connection,
    exec: ExecutionId,
    activity_id: ActivityExecId,
    name: &str,
    input: &Value,
    queue_name: &str,
    run_at: i64,
    max_attempts: Option<u32>,
    retry_policy_json: Option<&str>,
    start_to_close_ms: Option<i64>,
    schedule_to_close_at: Option<i64>,
    defaults_frozen: bool,
) -> SqliteResult<String> {
    store::append_event(
        conn,
        exec,
        &WorkflowEvent::ActivityScheduled {
            activity_id,
            name: name.to_string(),
            input: input.clone(),
            queue: queue_name.to_string(),
        },
    )?;
    queue::enqueue_activity(
        conn,
        exec,
        activity_id,
        name,
        input,
        queue_name,
        run_at,
        max_attempts,
        retry_policy_json,
        start_to_close_ms,
        schedule_to_close_at,
        defaults_frozen,
    )
}

/// The absolute deadline of a timer of `duration_secs` armed at `now`, in
/// epoch milliseconds. A pathological duration saturates to an
/// effectively infinite deadline instead of overflowing.
pub(super) fn fire_at(now: i64, duration_secs: u64) -> i64 {
    i64::try_from(duration_secs)
        .ok()
        .and_then(|secs| secs.checked_mul(1000))
        .and_then(|ms| now.checked_add(ms))
        .unwrap_or(i64::MAX)
}

/// Apply one cancellable-timer command inside the caller's transaction
/// (issue #2029, #768). Returns `true` if a durable row or event changed.
///
/// - A fresh `ArmTimer` appends `TimerStarted` and inserts no row, so an
///   armed timer never fires while the body waits on something else.
/// - An await `ArmTimer` inserts the row at `now + duration`. A terminal
///   batch passes `now = None`, because the run ends.
/// - `CancelTimer` deletes the unfired row and appends `TimerCancelled`.
///
/// This is the Postgres order and event set.
pub(super) fn apply_timer_command(
    conn: &Connection,
    exec: ExecutionId,
    cmd: &WorkflowCommand,
    now: Option<i64>,
) -> SqliteResult<bool> {
    match cmd {
        WorkflowCommand::ArmTimer {
            timer_id,
            duration_secs,
            for_await: false,
        } => {
            store::append_event(
                conn,
                exec,
                &WorkflowEvent::TimerStarted {
                    timer_id: timer_id.clone(),
                    duration_secs: *duration_secs,
                },
            )?;
            Ok(true)
        }
        WorkflowCommand::ArmTimer {
            timer_id,
            duration_secs,
            for_await: true,
        } => now.map_or(Ok(false), |now| {
            queue::arm_awaited_timer(
                conn,
                exec,
                &timer_id.to_string(),
                fire_at(now, *duration_secs),
            )
        }),
        WorkflowCommand::CancelTimer { timer_id } => {
            queue::delete_pending_timer(conn, exec, &timer_id.to_string())?;
            store::append_event(
                conn,
                exec,
                &WorkflowEvent::TimerCancelled {
                    timer_id: timer_id.clone(),
                },
            )?;
            Ok(true)
        }
        _ => Ok(false),
    }
}

/// Apply one mutex command inside the caller's transaction (issue #2029,
/// #691). Returns `true` if it changed a durable row.
///
/// - A grant appends `MutexGranted`, and the next replay resumes the body. A
///   queued acquire writes no event, so it is not progress.
/// - A release that frees a lock is progress. The fleet poll then makes one
///   more pass, and a waiter gets the lock. A replayed release of an old
///   grant frees nothing.
pub(super) fn apply_mutex_command(
    conn: &Connection,
    exec: ExecutionId,
    cmd: &WorkflowCommand,
    now: i64,
) -> SqliteResult<bool> {
    match cmd {
        WorkflowCommand::AcquireMutex { key, .. } => {
            let Some(lock_seq) = mutex::acquire(conn, exec, key)? else {
                return Ok(false);
            };
            let acquired_at = autumn_harvest::time::from_millisecond_clamped(now);
            store::append_event(
                conn,
                exec,
                &WorkflowEvent::MutexGranted {
                    key: key.clone(),
                    lock_seq,
                    acquired_at,
                },
            )?;
            Ok(true)
        }
        WorkflowCommand::ReleaseMutex { key, lock_seq } => {
            mutex::release(conn, exec, key, *lock_seq)
        }
        _ => Ok(false),
    }
}

/// Record one `RunLocalActivity` inside the caller's transaction, and return
/// the run that the drive starts after the commit (issue #2029).
///
/// The `LocalActivityScheduled` event takes the command's place in history,
/// unless the context reports it as already recorded. An unregistered
/// activity rolls the cycle back, as for a regular activity.
pub(super) fn schedule_local_activity(
    conn: &Connection,
    activities: &HashMap<String, ActivitySpec>,
    exec: ExecutionId,
    cmd: &WorkflowCommand,
    remote: bool,
) -> SqliteResult<Option<worker::LocalRun>> {
    let Some(run) = local_run_of(cmd) else {
        return Ok(None);
    };
    // The deciding process of a remote cycle runs the body, so the driver
    // needs no registration of it.
    if !remote && !activities.contains_key(&run.name) {
        return Err(SqliteError::unregistered(&run.name));
    }
    if let WorkflowCommand::RunLocalActivity {
        already_scheduled: false,
        ..
    } = cmd
    {
        store::append_event(
            conn,
            exec,
            &WorkflowEvent::LocalActivityScheduled {
                activity_id: run.activity_id,
                name: run.name.clone(),
                input: run.input.clone(),
                resolved: true,
                retry_policy: run.retry_policy.clone(),
                start_to_close_nanos: run
                    .start_to_close
                    .map(|d| u64::try_from(d.as_nanos()).unwrap_or(u64::MAX)),
            },
        )?;
    }
    Ok(Some(run))
}

/// The local activity that `cmd` runs, if it is a `RunLocalActivity`.
pub(super) fn local_run_of(cmd: &WorkflowCommand) -> Option<worker::LocalRun> {
    let WorkflowCommand::RunLocalActivity {
        activity_id,
        name,
        input,
        start_to_close,
        retry_policy,
        failed_attempts,
        last_error,
        ..
    } = cmd
    else {
        return None;
    };
    Some(worker::LocalRun {
        activity_id: *activity_id,
        name: name.clone(),
        input: input.clone(),
        start_to_close: *start_to_close,
        retry_policy: retry_policy.clone(),
        failed_attempts: *failed_attempts,
        last_error: last_error.clone(),
    })
}

/// Reject a batch that mixes a solo awaitable with others (issue #2029).
///
/// The rules are the Postgres ones:
///
/// - `AcquireMutex` must be the only awaitable in its batch, so that its
///   `MutexGranted` lands at a clean replay cursor (issue #691). A timer arm
///   of either kind is bookkeeping beside it.
/// - `RunLocalActivity` resolves within the cycle, so it cannot share a
///   batch with a durable awaitable (issue #950). The first local activity of
///   a batch runs. The body emits the next one on its next cycle.
///
/// The error names the offending commands and seals the run `FAILED`.
pub(super) fn check_batch_shape(commands: &[WorkflowCommand]) -> SqliteResult<()> {
    check_external_alone(commands)?;
    // A drop release never shares a dedicated batch. The apply skips it.
    let commands: Vec<&WorkflowCommand> = commands
        .iter()
        .filter(|c| !session::is_drop_release_command(c))
        .collect();
    let count = |want: fn(&WorkflowCommand) -> bool| commands.iter().filter(|c| want(c)).count();
    let acquires = count(|c| matches!(c, WorkflowCommand::AcquireMutex { .. }));
    let locals = count(|c| matches!(c, WorkflowCommand::RunLocalActivity { .. }));
    if acquires == 0 && locals == 0 {
        return Ok(());
    }
    // An await arm is bookkeeping beside an acquire, as on Postgres. A local
    // activity still refuses it.
    let mut found: Vec<&'static str> = commands
        .iter()
        .copied()
        .filter(|c| awaits_durably(c) && (locals > 0 || !is_await_arm(c)))
        .map(command_name)
        .collect();
    found.sort_unstable();
    found.dedup();
    if acquires > 1 || (acquires > 0 && locals > 0) {
        found.push("AcquireMutex");
    }
    if acquires > 0 && locals > 0 {
        found.push("RunLocalActivity");
    }
    if found.is_empty() {
        return Ok(());
    }
    let message = if acquires > 0 {
        format!(
            "AcquireMutex — a mutex acquire must be the only awaitable in its batch; \
             found {} (issue #691). Await the acquire on its own.",
            found.join(", ")
        )
    } else {
        format!(
            "RunLocalActivity — a local activity cannot share a suspension batch with \
             durable awaitables ({}) (issue #950). Await the local activity before or \
             after the concurrent block.",
            found.join(", ")
        )
    };
    Err(SqliteError::Unsupported(message))
}

/// True for a command that waits for the next cycle after a deferred local.
///
/// A batch runs its first local activity. The body emits the next one on its
/// next cycle. A later command with a positional event waits too, so that
/// event never lands before the schedule event of that local. A race-loser
/// teardown waits with its winner marker. An update result never waits: no
/// later cycle emits it again, and replay skips its event. Postgres defers
/// the same commands.
pub(super) const fn waits_with_deferred_local(cmd: &WorkflowCommand) -> bool {
    matches!(
        cmd,
        WorkflowCommand::RecordMarker { .. }
            | WorkflowCommand::RecordSideEffect { .. }
            | WorkflowCommand::SpawnDetachedChildWorkflow { .. }
            | WorkflowCommand::RunLocalActivity { .. }
            | WorkflowCommand::CancelTimer { .. }
            | WorkflowCommand::ArmTimer { .. }
            | WorkflowCommand::CancelRaceLosers { .. }
    )
}

/// True for a timer arm of an await.
const fn is_await_arm(cmd: &WorkflowCommand) -> bool {
    matches!(
        cmd,
        WorkflowCommand::ArmTimer {
            for_await: true,
            ..
        }
    )
}

/// Refuse an external activity that shares its batch with another command
/// that is not bookkeeping.
///
/// Postgres records an external activity only as the one suspending command
/// of its batch (`extract_single_command`), and refuses any other shape. So
/// this backend refuses the same shapes.
fn check_external_alone(commands: &[WorkflowCommand]) -> SqliteResult<()> {
    let suspending: Vec<&'static str> = commands
        .iter()
        .filter(|c| !is_batch_bookkeeping(c) && !session::is_drop_release_command(c))
        .map(command_name)
        .collect();
    if suspending.len() < 2 || !suspending.contains(&"ScheduleExternalActivity") {
        return Ok(());
    }
    Err(SqliteError::Unsupported(format!(
        "ScheduleExternalActivity — an external activity must be the only awaitable in its \
         batch; found {}. Await the external activity on its own.",
        suspending.join(", ")
    )))
}

/// True for a command that the solo rule ignores. Each one records a fact,
/// arms a timer or tears down a loser, and parks nothing. Postgres ignores
/// the same commands.
const fn is_batch_bookkeeping(cmd: &WorkflowCommand) -> bool {
    matches!(
        cmd,
        WorkflowCommand::RecordMarker { .. }
            | WorkflowCommand::RecordSideEffect { .. }
            | WorkflowCommand::RecordUpdateResult { .. }
            | WorkflowCommand::UpsertSearchAttributes { .. }
            | WorkflowCommand::SetCurrentDetails { .. }
            | WorkflowCommand::PublishProgress { .. }
            | WorkflowCommand::PublishDurableProgress { .. }
            | WorkflowCommand::RecordLog { .. }
            | WorkflowCommand::SpawnDetachedChildWorkflow { .. }
            | WorkflowCommand::CancelRaceLosers { .. }
            | WorkflowCommand::ArmTimer { .. }
            | WorkflowCommand::CancelTimer { .. }
            | WorkflowCommand::ReleaseMutex { .. }
    )
}

/// True for a command that parks the body on durable work (issue #2029).
/// The Postgres batch rules of issue #950 list the same commands.
const fn awaits_durably(cmd: &WorkflowCommand) -> bool {
    matches!(
        cmd,
        WorkflowCommand::ScheduleActivity { .. }
            | WorkflowCommand::WaitForActivity { .. }
            | WorkflowCommand::StartTimer { .. }
            | WorkflowCommand::StartChildWorkflow { .. }
            | WorkflowCommand::WaitForSignal { .. }
            | WorkflowCommand::ScheduleExternalActivity { .. }
            | WorkflowCommand::AwaitExternalWorkflow { .. }
            | WorkflowCommand::ArmTimer {
                for_await: true,
                ..
            }
    )
}

/// Atomic dispatch pair (AC6): append `TimerStarted` **and** insert the
/// durable-timer row on the same connection/transaction.
pub fn persist_started_timer(
    conn: &Connection,
    exec: ExecutionId,
    timer_id: &TimerId,
    duration_secs: u64,
    fire_at: i64,
) -> SqliteResult<()> {
    store::append_event(
        conn,
        exec,
        &WorkflowEvent::TimerStarted {
            timer_id: timer_id.clone(),
            duration_secs,
        },
    )?;
    queue::enqueue_timer(conn, exec, &timer_id.to_string(), fire_at)?;
    Ok(())
}
