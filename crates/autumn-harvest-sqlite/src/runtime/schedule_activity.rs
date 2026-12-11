//! Persisting a scheduled activity.

use std::collections::HashMap;

use autumn_harvest::{ExecutionId, WorkflowCommand, WorkflowEvent};
use rusqlite::Connection;

use crate::error::{SqliteError, SqliteResult};
use crate::store;

use super::commands::persist_scheduled_activity;
use super::spec::ActivitySpec;
use super::support::duration_to_millis_saturating;

/// Apply one [`WorkflowCommand::ScheduleActivity`] inside the cycle transaction
/// (extracted from [`SqliteRuntime::apply_commands`](crate::SqliteRuntime::apply_commands)).
///
/// **Closes the dropped-command-field class (issue #1069):** every
/// author-declared field on `ScheduleActivity` is either HONORED or REJECTED
/// LOUDLY. None is silently ignored.
/// - `activity_id`/`name`/`input`/`queue`: honored and persisted onto the task
///   row. One worker drains all queues in a single process, so `queue`
///   *routing* is a no-op. It is still recorded for fidelity. This backend
///   records an empty `queue` as `default`.
/// - `retry_policy_override`: honored IN FULL (issue #1069). The WHOLE policy
///   is serialized onto the task row (`retry_policy_json`). So the worker uses
///   its `max_attempts` over the registered [`ActivitySpec`] default. It also
///   honors `initial_interval` / `backoff_coefficient` / `max_interval`
///   (backoff timing via `compute_retry_delay`). It honors
///   `non_retryable_errors` too (classification via `is_non_retryable`).
///   `None` = raw path (fallback attempt cap, immediate requeue, no policy
///   non-retryable list).
/// - `start_to_close_override`: honored. It is persisted (milliseconds), and
///   the worker enforces it as a post-execution outcome. A body exceeding its
///   budget records a terminal `ActivityTimedOut { StartToClose }`. `None` = no
///   budget (unbounded). Postgres differs here: it retries a start-to-close
///   timeout per the retry policy (issue #1809, ADR 0005). This backend does
///   not.
/// - `schedule_to_close` (the `ActivityInfo::default_schedule_to_close`, issue
///   #378) and the other three resolved defaults: FROZEN onto the row here when
///   the activity is already registered (issue #1068). It is not a command
///   field. So it resolves from the registered spec's
///   `default_schedule_to_close`, anchored to the stable schedule instant
///   (`now`). The absolute deadline is `scheduled_at + default_schedule_to_close`.
///   It persists beside the frozen retry policy / `max_attempts` /
///   `start_to_close` with `defaults_frozen = 1`. A late registration enqueues
///   the row UNFROZEN (command overrides only, `defaults_frozen = 0`). Then
///   [`worker::drain_ready`](crate::worker::drain_ready) resolves and freezes
///   the deadline and the other defaults from the spec at first claim.
///   Freezing keeps an in-flight activity's cross-retry deadline immutable
///   across a crash/reopen or a re-registration under a changed spec. This
///   mirrors the Postgres engine (terminal `ActivityTimedOut { ScheduleToClose }`
///   on the cap).
/// - `session_id`/`session_worker_id` (worker sessions, issue #606) and the
///   session-acquire-only `schedule_to_start_override`: REJECTED LOUDLY with
///   [`SqliteError::Unsupported`]. They are outside the single-writer subset.
///   Worker sessions co-locate a pipeline across workers, a notion this
///   backend lacks. A `Some` means the workflow used
///   `ctx.create_session(...)`, whose pinning this backend cannot honor.
///   Rejecting beats dropping the setting and running the activity un-pinned.
///   The `?` propagation drops the caller's uncommitted cycle transaction, so
///   no partial event/row is left behind.
///
/// Returns `true` iff a durable row was produced (a fresh schedule).
pub(super) fn apply_schedule_activity(
    conn: &Connection,
    activities: &HashMap<String, ActivitySpec>,
    exec: ExecutionId,
    history: &[WorkflowEvent],
    cmd: &WorkflowCommand,
    now: i64,
) -> SqliteResult<bool> {
    let WorkflowCommand::ScheduleActivity {
        activity_id,
        name,
        input,
        queue,
        retry_policy_override,
        start_to_close_override,
        session_id,
        session_worker_id,
        schedule_to_start_override,
        result_writer,
        // The result channel belongs to the body, not to the history.
        result_tx: _,
    } = cmd
    else {
        // Only ever called with a `ScheduleActivity` (matched at the call site).
        return Ok(false);
    };
    if session_id.is_some() || session_worker_id.is_some() {
        return Err(SqliteError::Unsupported(
            "ScheduleActivity.session_id — worker sessions (issue #606) \
             are outside the sqlite subset"
                .to_string(),
        ));
    }
    if schedule_to_start_override.is_some() {
        return Err(SqliteError::Unsupported(
            "ScheduleActivity.schedule_to_start_override — used only by the \
             session-acquire dispatch, which is outside the sqlite subset"
                .to_string(),
        ));
    }
    if *result_writer {
        return Err(SqliteError::Unsupported(
            "ScheduleActivity.result_writer — the fan-out result writer (issue #1986) \
             needs a PayloadStore, which is outside the sqlite subset"
                .to_string(),
        ));
    }
    if store::history_has_activity_scheduled(history, *activity_id) {
        return Ok(false);
    }

    // Resolve the four defaults ONCE (issue #1068). For a registered activity,
    // resolve the retry policy / `max_attempts` / `start_to_close` /
    // `schedule_to_close` deadline. The command override (typed path) wins over
    // the registered spec (raw path / declared defaults). FREEZE them onto the
    // row (`defaults_frozen = true`). A later claim reads them verbatim instead
    // of re-resolving against a mutated registry. So a crash/reopen or a
    // re-registration cannot alter an in-flight activity's contract. A late
    // registration enqueues the command overrides only (`defaults_frozen = false`).
    // The worker resolves and freezes the defaults from the spec at first claim,
    // anchored to the stable `scheduled_at` (== `now` here). `enqueue_activity`
    // records `now` as `scheduled_at`; the initial `run_at` doubles as it.
    let (max_attempts, retry_policy_json, start_to_close_ms, schedule_to_close_at, defaults_frozen) =
        if let Some(spec) = activities.get(name.as_str()) {
            // The command override (typed path) wins; otherwise the registered
            // spec's declared `default_retry_policy` (raw path). Serialize the WHOLE
            // policy so the worker honors backoff timing + `non_retryable_errors`,
            // not just the attempt cap.
            let retry_policy = retry_policy_override
                .clone()
                .or_else(|| spec.default_retry_policy.clone());
            let retry_json = retry_policy
                .as_ref()
                .map(serde_json::to_string)
                .transpose()?;
            // The attempt cap: the override's cap wins; otherwise the spec's derived
            // `max_attempts` (which `register_activity` derives from the same
            // `default_retry_policy`, so it agrees with `retry_json`).
            let max_attempts = retry_policy_override
                .as_ref()
                .map_or(spec.max_attempts, |p| p.max_attempts);
            // The per-attempt start-to-close budget: override (typed) wins, else the
            // spec's declared `default_start_to_close` (raw path).
            let start_to_close_ms = start_to_close_override
                .map(duration_to_millis_saturating)
                .or_else(|| spec.start_to_close.map(duration_to_millis_saturating));
            // The total (cross-retry) deadline: `scheduled_at (== now) +
            // default_schedule_to_close`. There is no per-call schedule_to_close
            // override, so the spec always supplies it.
            let deadline = spec
                .schedule_to_close
                .map(|d| now.saturating_add(duration_to_millis_saturating(d)));
            (
                Some(max_attempts),
                retry_json,
                start_to_close_ms,
                deadline,
                true,
            )
        } else {
            // Late registration: carry the command overrides only; the worker freezes
            // the rest from the now-present spec at claim (`defaults_frozen = false`).
            let max_attempts = retry_policy_override.as_ref().map(|p| p.max_attempts);
            let retry_json = retry_policy_override
                .as_ref()
                .map(serde_json::to_string)
                .transpose()?;
            let start_to_close_ms = start_to_close_override.map(duration_to_millis_saturating);
            (max_attempts, retry_json, start_to_close_ms, None, false)
        };

    // A DAG task with no queue sends an empty queue. Postgres records the
    // default queue of the activity, or `default`. This backend records
    // `default`, because the default queue of an activity is a listed gap.
    let queue = if queue.is_empty() { "default" } else { queue };
    persist_scheduled_activity(
        conn,
        exec,
        *activity_id,
        name,
        input,
        queue,
        now,
        max_attempts,
        retry_policy_json.as_deref(),
        start_to_close_ms,
        schedule_to_close_at,
        defaults_frozen,
    )?;
    Ok(true)
}
