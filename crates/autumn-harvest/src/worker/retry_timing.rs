//! Retry delays, retry seeds, duration bounds and timer lookups.

use crate::error::{HarvestError, HarvestResult};
use crate::models::{HarvestTimer, TaskQueueItem};
use crate::policy::RetryPolicy;
use crate::schema::harvest_timers;
use crate::types::{ActivityExecId, ExecutionId};
use diesel::{ExpressionMethods, QueryDsl};
use diesel_async::{AsyncPgConnection, RunQueryDsl};
use std::collections::HashMap;
use std::time::Duration;

/// The longest duration that `chrono` held: `i64::MAX` milliseconds.
///
/// jiff holds a longer one. The activity duration checks keep the old bound,
/// so a value that `chrono` refused still fails.
pub(super) const MAX_ACTIVITY_DURATION: jiff::SignedDuration =
    jiff::SignedDuration::from_millis(i64::MAX);

/// Converts `duration` to a [`jiff::SignedDuration`] within
/// [`MAX_ACTIVITY_DURATION`].
///
/// # Errors
///
/// Returns [`HarvestError::Config`], naming `field_name`, when `duration` is
/// over [`MAX_ACTIVITY_DURATION`].
pub(super) fn bounded_duration_from_std(
    duration: Duration,
    field_name: &str,
) -> HarvestResult<jiff::SignedDuration> {
    jiff::SignedDuration::try_from(duration)
        .ok()
        .filter(|duration| *duration <= MAX_ACTIVITY_DURATION)
        .ok_or_else(|| {
            HarvestError::Config(format!(
                "activity {field_name} duration exceeds the duration range"
            ))
        })
}

/// Returns `at + delay`, or the nearest instant that jiff holds.
///
/// `chrono` held dates to year 262143, so a long delay still got a fire
/// time. jiff stops at year 9999. A sum past that year saturates, so a
/// timer that never fires does not panic the worker.
pub(super) fn saturating_fire_at(
    at: jiff::Timestamp,
    delay: jiff::SignedDuration,
) -> jiff::Timestamp {
    at.checked_add(delay).unwrap_or_else(|_| {
        if delay.is_negative() {
            jiff::Timestamp::MIN
        } else {
            jiff::Timestamp::MAX
        }
    })
}

/// Resolve the effective start-to-close deadline for a WASM activity dispatch
/// (issue #965, AC1).
///
/// Mirrors the native dispatch path. A per-call `start_to_close` override
/// persisted on the task row (used by DAG / race activity calls) wins over the
/// registration default of the activity. Native scheduling resolves
/// `start_to_close_override.or(default_start_to_close)` the same way. With no
/// override on the task row (NULL column), the registration default applies.
/// When both are absent, the deadline is `None`. The mandatory
/// `max_wall_clock` ceiling (M2) of the runtime still bounds the guest.
#[cfg(feature = "wasm-activities")]
pub(super) fn wasm_effective_deadline(
    task_start_to_close: Option<jiff::SignedDuration>,
    default_start_to_close: Option<Duration>,
) -> Option<Duration> {
    task_start_to_close
        .and_then(|d| std::time::Duration::try_from(d).ok())
        .or(default_start_to_close)
}

/// Parses the retry policy stored on the task row. `None` means the row has
/// no policy.
///
/// # Errors
///
/// Returns a serialization error when the stored JSON is not a
/// [`RetryPolicy`].
pub(super) fn configured_retry_policy(task: &TaskQueueItem) -> HarvestResult<Option<RetryPolicy>> {
    task.retry_policy
        .clone()
        .map(serde_json::from_value)
        .transpose()
        .map_err(HarvestError::from)
}

/// The 1-based attempt number for event recording. A stored attempt below 1
/// reads as 1.
///
/// `timeout::force_fail_activity` (issue #765) also uses it. The forced
/// `ActivityFailed` event then gets the same `attempt` as one that the worker
/// finalizes itself.
pub fn task_attempt(task: &TaskQueueItem) -> u32 {
    u32::try_from(task.attempt.max(1)).unwrap_or(1)
}

/// The retry jitter seed of a queued activity, from its execution and
/// activity ids.
pub(super) fn retry_stream_seed(task: &TaskQueueItem) -> u64 {
    crate::policy::retry_stream_seed_from_ids(task.workflow_exec_id, task.activity_id)
}

/// Retry jitter seed for a local activity (issue #1792).
///
/// The seed comes from the execution id and the activity id. With seed `0`,
/// every local activity draws the same jitter and stays in step.
pub(super) fn local_retry_stream_seed(exec_id: ExecutionId, activity_id: ActivityExecId) -> u64 {
    crate::policy::retry_stream_seed_from_ids(Some(exec_id.as_uuid()), Some(activity_id.as_uuid()))
}

/// The policy delay before local-activity `attempt`, jittered per activity.
pub(super) fn local_policy_delay(
    policy: Option<&RetryPolicy>,
    exec_id: ExecutionId,
    activity_id: ActivityExecId,
    attempt: u32,
) -> Option<Duration> {
    policy?.next_delay_with_seed(attempt, local_retry_stream_seed(exec_id, activity_id))
}

/// PostgreSQL's bind-parameter ceiling for one statement.
pub(super) const TIMER_POSTGRES_MAX_BIND_PARAMS: usize = 65_535;

/// Columns `NewHarvestTimer` binds per row.
pub(super) const NEW_HARVEST_TIMER_COLUMNS: usize = 3;

/// Rows per multi-row `INSERT INTO harvest_timers`.
///
/// A mixed batch has no cap on its timer count. At three binds per row,
/// `TIMER_ROWS_PER_INSERT_CHUNK * NEW_HARVEST_TIMER_COLUMNS` never reaches
/// [`TIMER_POSTGRES_MAX_BIND_PARAMS`].
pub(super) const TIMER_ROWS_PER_INSERT_CHUNK: usize =
    TIMER_POSTGRES_MAX_BIND_PARAMS / NEW_HARVEST_TIMER_COLUMNS;

/// Timer ids per batched lookup.
///
/// The lookup binds one parameter per id, plus the execution id and the
/// `fired` flag. Two spare slots keep it under the ceiling.
pub(super) const TIMER_LOOKUP_ID_CHUNK: usize = TIMER_POSTGRES_MAX_BIND_PARAMS - 2;

/// Loads the un-fired `harvest_timers` rows for `timer_ids` on one execution,
/// keyed by `timer_id`, in one statement.
///
/// `harvest_timers` has no `(workflow_exec_id, timer_id)` index, so a lookup
/// scans the pending-timer index. One `eq_any` lookup per chunk scans it once,
/// not once per `StartTimer` of a mixed batch. The table has no unique index
/// either, so a duplicate un-fired row for one `timer_id` is possible in
/// principle. The earliest `fires_at` wins, with `id` as the tiebreaker, which
/// makes the choice deterministic.
///
/// # Errors
///
/// Returns a database error when a query fails.
pub(super) async fn load_unfired_timers_by_id(
    conn: &mut AsyncPgConnection,
    exec_id: uuid::Uuid,
    timer_ids: &[&str],
) -> HarvestResult<HashMap<String, HarvestTimer>> {
    let mut by_id = HashMap::with_capacity(timer_ids.len());
    if timer_ids.is_empty() {
        return Ok(by_id);
    }
    for chunk in timer_ids.chunks(TIMER_LOOKUP_ID_CHUNK) {
        let rows: Vec<HarvestTimer> = harvest_timers::table
            .filter(harvest_timers::workflow_exec_id.eq(exec_id))
            .filter(harvest_timers::timer_id.eq_any(chunk))
            .filter(harvest_timers::fired.eq(false))
            .order((harvest_timers::fires_at.asc(), harvest_timers::id.asc()))
            .load(conn)
            .await
            .map_err(crate::error::database_error)?;
        for row in rows {
            by_id.entry(row.timer_id.clone()).or_insert(row);
        }
    }
    Ok(by_id)
}

/// Read the current time from the database clock (`NOW()`).
///
/// Timer due-ness checks and the signal `received_at` column default both use
/// Postgres `NOW()`. Deadlines from this clock stay comparable to them, even
/// with worker clock skew.
///
/// `NOW()` is the start time of the current transaction. Inside a long
/// transaction, `queue::db_clock_now` reads the wall clock instead.
///
/// # Errors
///
/// Returns a database error when the query fails.
pub(super) async fn db_clock_now(conn: &mut AsyncPgConnection) -> HarvestResult<jiff::Timestamp> {
    diesel::select(crate::cached_stmt::pg_now())
        .get_result::<crate::time::sql::SqlTimestamp>(conn)
        .await
        .map(crate::time::sql::SqlTimestamp::to_jiff)
        .map_err(crate::error::database_error)
}

/// The last `LocalActivityFailed` of a run, as a resumed cycle reads it.
#[derive(Debug, Clone, Copy, PartialEq)]
pub(super) struct LastLocalFailure {
    /// Seconds since the failure, by the database clock.
    pub(super) elapsed_secs: f64,
    /// The resolved backoff that the event keeps. `None` for an event
    /// written before the field, or for an attempt with no backoff.
    pub(super) retry_delay: Option<Duration>,
}

/// Reads the last `LocalActivityFailed` of `exec_id`: the time since it,
/// by the database clock, and the backoff that it keeps.
///
/// One indexed read of the newest such event. `None` when the run has none.
///
/// # Errors
///
/// Returns a database error when the read fails.
pub(super) async fn last_local_failure(
    conn: &mut AsyncPgConnection,
    exec_id: ExecutionId,
) -> HarvestResult<Option<LastLocalFailure>> {
    use crate::schema::harvest_events;
    use diesel::OptionalExtension;
    let row: Option<(f64, Option<i64>)> = harvest_events::table
        .filter(harvest_events::workflow_exec_id.eq(exec_id.as_uuid()))
        .filter(harvest_events::event_type.eq("LocalActivityFailed"))
        .order(harvest_events::event_id.desc())
        .select((
            diesel::dsl::sql::<diesel::sql_types::Double>(
                "EXTRACT(EPOCH FROM clock_timestamp() - \"harvest_events\".\"timestamp\")::float8",
            ),
            diesel::dsl::sql::<diesel::sql_types::Nullable<diesel::sql_types::BigInt>>(
                "(\"harvest_events\".\"event_data\" -> 'data' ->> 'retry_delay_ms')::bigint",
            ),
        ))
        .first(conn)
        .await
        .optional()
        .map_err(crate::error::database_error)?;
    Ok(row.map(|(elapsed_secs, millis)| LastLocalFailure {
        elapsed_secs,
        retry_delay: millis
            .and_then(|ms| u64::try_from(ms).ok())
            .map(Duration::from_millis),
    }))
}

/// A backoff in whole milliseconds, as `LocalActivityFailed` keeps it.
/// Saturates at `u64::MAX`.
pub(super) fn delay_millis(delay: Duration) -> u64 {
    u64::try_from(delay.as_millis()).unwrap_or(u64::MAX)
}

/// The part of the backoff of a failed local attempt that is still due.
///
/// `delay` is the backoff of the attempt. `elapsed_secs` is the time since
/// its failure. `None` when no wait is due.
pub(super) fn owed_local_backoff(delay: Duration, elapsed_secs: Option<f64>) -> Option<Duration> {
    let elapsed = elapsed_secs?;
    if !elapsed.is_finite() {
        return None;
    }
    let remaining = delay.as_secs_f64() - elapsed.max(0.0);
    (remaining > 0.0).then(|| Duration::from_secs_f64(remaining.min(delay.as_secs_f64())))
}

/// Converts a whole number of seconds to a [`jiff::SignedDuration`] within
/// [`MAX_ACTIVITY_DURATION`].
///
/// # Errors
///
/// Returns [`HarvestError::Config`], naming `field_name`, when `seconds` is
/// over `i64::MAX` or the duration is over [`MAX_ACTIVITY_DURATION`].
pub fn signed_duration_from_secs(
    seconds: u64,
    field_name: &str,
) -> HarvestResult<jiff::SignedDuration> {
    let seconds = i64::try_from(seconds).map_err(|_| {
        HarvestError::Config(format!("activity {field_name} exceeds i64 seconds range"))
    })?;
    Some(jiff::SignedDuration::from_secs(seconds))
        .filter(|duration| *duration <= MAX_ACTIVITY_DURATION)
        .ok_or_else(|| {
            HarvestError::Config(format!("activity {field_name} exceeds the duration bounds"))
        })
}

/// The delay before the retry of a failed activity attempt. `None` means the
/// failure is terminal.
///
/// A non-retryable error and an exhausted attempt cap are terminal. Without a
/// policy, the task retries up to its `max_attempts` with full jitter over one
/// second. A positive `retry_after` hint in the error replaces the policy
/// delay, capped at `retry_after_ceiling`.
///
/// # Errors
///
/// Returns [`HarvestError::Config`] when the delay is over
/// [`MAX_ACTIVITY_DURATION`].
pub(super) fn next_retry_delay(
    task: &TaskQueueItem,
    error: &str,
    retry_policy: Option<&RetryPolicy>,
    retry_after_ceiling: Duration,
) -> HarvestResult<Option<jiff::SignedDuration>> {
    // Issue #744: parse the error ONCE with `classify_activity_error`. The
    // non-retryable decision AND the activity-supplied `retry_after` hint then
    // come from one parse. `failure_is_non_retryable` alone would discard the
    // recovered `ActivityFailure` and its `retry_after`.
    let (failure, non_retryable) = crate::failure::classify_activity_error(error, retry_policy);

    // AC4: non_retryable wins over retry_after unconditionally -- routes to
    // the terminal/DLQ path immediately regardless of any delay hint.
    if non_retryable {
        return Ok(None);
    }

    let seed = retry_stream_seed(task);
    let policy_delay: Option<Duration> = retry_policy.map_or_else(
        || {
            // Full jitter over the 1s fallback (issue #1792).
            (task.attempt < task.max_attempts).then(|| {
                crate::policy::full_jitter(Duration::from_secs(1), seed, task_attempt(task))
            })
        },
        |policy| policy.next_delay_with_seed(task_attempt(task), seed),
    );

    // The attempt-cap gate is authoritative, and a retry_after hint never
    // bypasses it (AC2). Once the policy/attempt-cap says "no more retries",
    // retry_after cannot resurrect the attempt.
    let Some(policy_delay) = policy_delay else {
        return Ok(None);
    };

    // AC3: a present, positive retry_after hint overrides the policy-computed
    // backoff for THIS attempt only, clamped to `[0, retry_after_ceiling]`. A
    // non-positive (<=0) or absent hint falls through to the policy delay.
    let delay = crate::policy::resolve_retry_after_hint(failure.retry_after, retry_after_ceiling)
        .unwrap_or(policy_delay);

    bounded_duration_from_std(delay, "retry delay").map(Some)
}

/// The delay before the retry of a timed-out attempt (issue #1809).
///
/// The timeout enforcer calls it for a start-to-close or heartbeat timeout.
/// The rules are those of a handler failure in [`next_retry_delay`]: the
/// attempt cap, backoff, jitter and `non_retryable_errors` apply. A timeout
/// carries no `retry_after` hint, so the ceiling is unused.
///
/// `None` means the timeout is terminal. A retry policy that does not parse
/// is terminal too. The worker fails the execution in that case, but the
/// enforcer only fails the activity, which the workflow can handle.
pub fn timeout_retry_delay(task: &TaskQueueItem, error: &str) -> Option<jiff::SignedDuration> {
    let policy = configured_retry_policy(task)
        .inspect_err(|e| {
            tracing::warn!(
                task_id = %task.id,
                error = %e,
                "retry policy does not parse; the activity timeout is terminal"
            );
        })
        .ok()?;
    next_retry_delay(task, error, policy.as_ref(), Duration::ZERO)
        .ok()
        .flatten()
}

/// Local-activity counterpart to [`next_retry_delay`] (issue #744, PR #1140).
///
/// It resolves the sleep duration for a non-terminal local-activity retry
/// attempt. For this attempt only, `ActivityFailure::retry_after` (clamped to
/// `[0, retry_after_ceiling]`) wins over the policy-computed backoff.
///
/// Local activities retry INLINE in `run_local_activity_inline`. That code path
/// is separate from the remote/task-queue retry loop of `next_retry_delay`.
/// Local activities never get a `harvest_task_queue` row. So there is no
/// `schedule_to_close`/attempt-cap re-derivation to share here.
///
/// The caller parses the failure once, with `parse_typed_payload`, for the
/// `non_retryable` check. It calls this helper only on a NON-terminal attempt.
/// There, `policy_delay` (from `local_policy_delay`) is always `Some` in
/// practice. The caller's `terminal_attempt` computation guarantees
/// `attempt < max_attempts`. `RetryPolicy::next_delay_with_seed` returns `None`
/// only when `attempt >= max_attempts`. The attempt-cap gate is therefore
/// authoritative before this helper runs. A `retry_after` hint never bypasses
/// it (AC2).
pub(super) fn local_retry_delay(
    policy_delay: Option<Duration>,
    typed: Option<&crate::failure::ActivityFailure>,
    retry_after_ceiling: Duration,
) -> Option<Duration> {
    let hint = typed.and_then(|f| f.retry_after);
    crate::policy::resolve_retry_after_hint(hint, retry_after_ceiling).or(policy_delay)
}
