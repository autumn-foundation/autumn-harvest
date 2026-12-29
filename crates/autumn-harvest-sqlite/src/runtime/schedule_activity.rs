//! Persisting a scheduled activity.

use std::collections::HashMap;

use autumn_harvest::policy::RetryPolicy;
use autumn_harvest::run_defaults::RunDefaultsCache;
use autumn_harvest::{ActivityExecId, ExecutionId, WorkflowCommand, WorkflowEvent};
use rusqlite::Connection;
use serde_json::Value;

use crate::dispatch::{self, TaskDispatch};
use crate::error::SqliteResult;
use crate::remote_decision::FrozenActivity;
use crate::{queue, store};

use super::commands::persist_scheduled_activity;
use super::spec::ActivitySpec;
use super::support::duration_to_millis_saturating;

/// The result cap that the `ActivityScheduled` event records: the effective
/// cap of a known activity, as a real result meets it. A reserved session
/// activity and an unknown activity have no frozen row, so they record none.
const fn recorded_cap(frozen: &FrozenActivity) -> u64 {
    autumn_harvest::builder::raised_payload_cap(
        frozen.max_result_bytes,
        autumn_harvest::builder::DEFAULT_MAX_ACTIVITY_RESULT_BYTES,
    )
}

/// Apply one [`WorkflowCommand::ScheduleActivity`] inside the cycle transaction
/// (extracted from [`SqliteRuntime::apply_commands`](crate::SqliteRuntime::apply_commands)).
///
/// **Closes the dropped-command-field class (issue #1069):** every
/// author-declared field on `ScheduleActivity` is either HONORED or REJECTED
/// LOUDLY. None is silently ignored.
/// - `activity_id`/`name`/`input`/`queue`: honored and persisted onto the task
///   row. A driver runs the task only when it serves the queue. A task
///   market hands the task of another queue to a process that serves it. An
///   empty `queue` takes the default queue of the activity, else `default`,
///   as on Postgres.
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
///   budget fails its attempt, which retries per the retry policy, as on
///   Postgres (issue #1809, ADR 0005). The last attempt records
///   `ActivityTimedOut { StartToClose }`. `None` = no budget (unbounded).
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
/// - `session_id`/`session_worker_id`: honored. The schedule stores them on the
///   task row. The drain runs a member only on a live session of this worker. See
///   [`session`](crate::session).
/// - `schedule_to_start_override`: honored. It wins over the declared
///   `schedule_to_start`. The schedule stores the budget and the absolute
///   start deadline on the row. A claim past it records `ActivityTimedOut
///   { ScheduleToStart }`.
/// - `result_writer`: honored. The schedule sets the flag on the row. The
///   worker then stores the result in the `PayloadStore`, and history records
///   a reference.
/// - The declared dispatch options of a registered activity: resolved onto
///   the row here. A dynamic rate limit key reads the workflow input. The
///   first schedule of a bucket key adds the bucket. See
///   [`dispatch`](crate::dispatch).
/// - The reserved session activities have no registered spec. The schedule
///   freezes their defaults: one attempt, no retry, no budget.
/// - The operator override of `overrides`: each declared value takes it
///   first, as on the Postgres worker. A command override still wins. An
///   engine activity takes no override.
///
/// - A remote cycle: the verdict carries the defaults that the deciding
///   process resolved, in `remote`. They win over the registry of this
///   runtime, as the Postgres worker that claims the workflow task
///   resolves them from its own registry. So the driver freezes the row
///   with no registration of the activity.
///
/// Returns `true` iff a durable row was produced (a fresh schedule).
#[allow(clippy::too_many_arguments)] // the cycle inputs and the remote defaults
pub(super) fn apply_schedule_activity(
    conn: &Connection,
    activities: &HashMap<String, ActivitySpec>,
    overrides: &RunDefaultsCache,
    exec: ExecutionId,
    history: &[WorkflowEvent],
    cmd: &WorkflowCommand,
    now: i64,
    remote: Option<&FrozenActivity>,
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
    if store::history_has_activity_scheduled(history, *activity_id) {
        return Ok(false);
    }

    // Resolve the defaults ONCE (issue #1068). For a registered activity,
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
    let reserved = autumn_harvest::is_reserved_session_activity_name(name);
    let frozen = match (
        reserved,
        remote,
        super::activity_spec(activities, name.as_str()),
    ) {
        (true, _, _) | (false, None, None) => None,
        (false, Some(remote), _) => Some(remote.clone()),
        (false, None, Some(spec)) => Some(frozen_activity(
            spec,
            &ScheduleCall {
                activity_id: *activity_id,
                name,
                retry_policy_override: retry_policy_override.as_ref(),
                start_to_close_override: *start_to_close_override,
            },
            overrides,
            activities,
            || store::execution_input(conn, exec),
        )?),
    };
    let (max_attempts, retry_policy_json, start_to_close_ms, schedule_to_close_at, defaults_frozen) =
        if reserved {
            (Some(1), None, None, None, true)
        } else if let Some(frozen) = &frozen {
            // The total (cross-retry) deadline: `scheduled_at (== now) +
            // schedule_to_close`. There is no per-call override of it.
            (
                Some(frozen.max_attempts),
                frozen.retry_policy_json.clone(),
                frozen.start_to_close_ms,
                frozen.schedule_to_close_ms.map(|ms| now.saturating_add(ms)),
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

    // A call with no queue sends an empty queue. It takes the default queue
    // of the activity, or `default`, as the Postgres enqueue does.
    let queue = if queue.is_empty() {
        frozen
            .as_ref()
            .and_then(|frozen| frozen.default_queue.as_deref())
            .unwrap_or("default")
    } else {
        queue
    };
    let task_id = persist_scheduled_activity(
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
        frozen.as_ref().map(recorded_cap),
    )?;
    if session_id.is_some() || session_worker_id.is_some() {
        queue::set_session_fields(conn, &task_id, *session_id, session_worker_id.as_deref())?;
    }
    // The writer flag rides on the row, as the Postgres header does. The
    // worker reads it at the claim and stores the result in the store.
    if *result_writer {
        queue::set_result_writer(conn, &task_id)?;
    }
    // A reserved session activity has no registered spec, so it stores no
    // dispatch snapshot. The bucket of a rate limit needs the declared rate.
    // The frozen defaults carry it, from the registry of this runtime or of
    // the deciding process. A late registration adds the bucket at the claim.
    stamp_dispatch(
        conn,
        frozen.as_ref().map(dispatch_of),
        frozen.as_ref().and_then(|frozen| frozen.rate_limit),
        &task_id,
        *schedule_to_start_override,
        now,
    )?;
    Ok(true)
}

/// The fields of one `ScheduleActivity` call that its defaults read.
pub(super) struct ScheduleCall<'a> {
    /// The activity of the call.
    pub(super) activity_id: ActivityExecId,
    /// The activity name.
    pub(super) name: &'a str,
    /// The retry policy of the call, if any.
    pub(super) retry_policy_override: Option<&'a RetryPolicy>,
    /// The attempt budget of the call, if any.
    pub(super) start_to_close_override: Option<std::time::Duration>,
}

/// Resolve the defaults that a schedule of `call` freezes onto its row.
///
/// The declared values of `spec` take the operator override of
/// `overrides`, as the Postgres worker resolves them. A command override
/// wins. A driver and a deciding process both call it, so a remote cycle
/// freezes the same values as a local one. `input` reads the workflow
/// input. Only a dynamic bucket key calls it.
///
/// # Errors
///
/// Returns a serialization error, or the error of `input`.
pub(super) fn frozen_activity(
    spec: &ActivitySpec,
    call: &ScheduleCall<'_>,
    overrides: &RunDefaultsCache,
    activities: &HashMap<String, ActivitySpec>,
    input: impl FnOnce() -> SqliteResult<Value>,
) -> SqliteResult<FrozenActivity> {
    let defaults = spec.schedule_defaults(call.name, overrides, activities);
    // The command override (typed path) wins; otherwise the resolved
    // `default_retry_policy` (raw path). Serialize the WHOLE policy so the
    // worker honors backoff timing + `non_retryable_errors`, not just the
    // attempt cap.
    let retry_policy = call
        .retry_policy_override
        .cloned()
        .or_else(|| defaults.retry_policy.clone());
    let retry_policy_json = retry_policy
        .as_ref()
        .map(serde_json::to_string)
        .transpose()?;
    // The attempt cap: the override's cap wins; otherwise the cap of the
    // resolved default policy, so it agrees with `retry_policy_json`.
    let max_attempts = call.retry_policy_override.map_or_else(
        || spec.attempts_under(defaults.retry_policy.as_ref()),
        |p| p.max_attempts,
    );
    // The per-attempt budget: override (typed) wins, else the resolved
    // `default_start_to_close` (raw path).
    let start_to_close_ms = call
        .start_to_close_override
        .map(duration_to_millis_saturating)
        .or_else(|| defaults.start_to_close.map(duration_to_millis_saturating));
    let dispatch = TaskDispatch::resolve(&spec.dispatch, input)?.with_defaults_of(&defaults);
    Ok(FrozenActivity {
        activity_id: call.activity_id,
        max_attempts,
        retry_policy_json,
        start_to_close_ms,
        schedule_to_close_ms: defaults
            .schedule_to_close
            .map(duration_to_millis_saturating),
        default_queue: spec.default_queue.map(ToOwned::to_owned),
        heartbeat_timeout_ms: dispatch.heartbeat_timeout_ms,
        schedule_to_start_ms: dispatch.schedule_to_start_ms,
        concurrency_key: dispatch.concurrency_key,
        concurrency_cap: dispatch.concurrency_cap,
        rate_limit_key: dispatch.rate_limit_key,
        required_capabilities: dispatch.required_capabilities,
        rate_limit: spec
            .dispatch
            .rate_limit
            .as_ref()
            .map(dispatch::RateLimit::bucket),
        max_result_bytes: dispatch.max_result_bytes,
    })
}

/// The dispatch fields of the row of `frozen`.
fn dispatch_of(frozen: &FrozenActivity) -> TaskDispatch {
    TaskDispatch {
        heartbeat_timeout_ms: frozen.heartbeat_timeout_ms,
        schedule_to_start_ms: frozen.schedule_to_start_ms,
        concurrency_key: frozen.concurrency_key.clone(),
        concurrency_cap: frozen.concurrency_cap,
        rate_limit_key: frozen.rate_limit_key.clone(),
        required_capabilities: frozen.required_capabilities.clone(),
        max_result_bytes: frozen.max_result_bytes,
    }
}

/// Store the dispatch snapshot of a new task on its row.
///
/// `dispatch` holds the frozen fields of the task, and `rate` the declared
/// rate and burst of its bucket. The command override of the start budget wins
/// over the frozen one. The first schedule of a bucket key adds the
/// bucket.
fn stamp_dispatch(
    conn: &Connection,
    dispatch: Option<TaskDispatch>,
    rate: Option<dispatch::BucketRate>,
    task_id: &str,
    schedule_to_start_override: Option<std::time::Duration>,
    now: i64,
) -> SqliteResult<()> {
    let mut dispatch = dispatch.unwrap_or_default();
    // The command override of the start budget wins over the declared one.
    if let Some(budget) = schedule_to_start_override {
        dispatch.schedule_to_start_ms = Some(duration_to_millis_saturating(budget));
    }
    if !dispatch.stores_nothing() {
        let schedule_to_start_at = dispatch
            .schedule_to_start_ms
            .map(|ms| now.saturating_add(ms));
        queue::set_dispatch_fields(conn, task_id, &dispatch, schedule_to_start_at)?;
    }
    if let (Some(key), Some(rate)) = (&dispatch.rate_limit_key, rate) {
        dispatch::ensure_bucket(conn, key, rate, now)?;
    }
    Ok(())
}
