//! Task kinds, schedule-to-start deadlines and the database clock.

use crate::cached_stmt::CachePreparedDsl as _;
use crate::error::HarvestResult;
use diesel_async::AsyncPgConnection;
use diesel_async::RunQueryDsl;
use jiff::SignedDuration;
use jiff::Timestamp;

/// Discriminator for the kind of task enqueued.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TaskType {
    /// A top-level workflow execution.
    Workflow,
    /// A single activity invocation within a workflow.
    Activity,
}

const IMMEDIATE_SCHEDULE_SKEW_SECS: i32 = 5;
pub(super) const IMMEDIATE_SCHEDULE_SKEW_ALLOWANCE: SignedDuration =
    SignedDuration::from_secs(IMMEDIATE_SCHEDULE_SKEW_SECS as i64);

/// Convert a retry delay to fractional seconds for `make_interval` (issue
/// #1389).
///
/// `requeue_for_retry` and its siblings compute their retry deadline as
/// `clock_timestamp() + make_interval(secs => ...)`, inside the `UPDATE`
/// statement itself. This stamps it on Postgres's own clock. `claim_task`
/// later checks that same deadline against that same clock
/// (`scheduled_at <= NOW()`).
///
/// `clock_timestamp()`, not `NOW()`: some callers run this `UPDATE` inside a
/// transaction that already did other work (a row lock, a prior write).
/// `NOW()` is frozen at that transaction's start, so it would understate the
/// elapsed backoff by however long that prior work took.
/// `clock_timestamp()` is volatile and reads the real time at execution.
///
/// A host-computed deadline (`Timestamp::now() + delay`) can already be due by the
/// time `claim_task` checks it, when the host clock trails Postgres's.
/// Computing the deadline on Postgres's own clock removes that mismatch by
/// construction, for any `delay`.
/// Microsecond precision, not millisecond (issue #1389 review). `JitterPolicy::Full`
/// picks any value between zero and the base interval, so a sub-millisecond
/// delay is a real, reachable case. Truncating to whole milliseconds would
/// round such a delay down to zero: an immediate retry instead of a short one.
#[allow(clippy::cast_precision_loss)] // microsecond delay never approaches 2^53
pub(super) fn delay_secs(delay: SignedDuration) -> f64 {
    crate::time::num_microseconds(delay).map_or_else(
        // Out of `i64` microsecond range (roughly 292,000 years): fall back
        // to millisecond precision, which cannot overflow here either way.
        || crate::time::num_milliseconds(delay) as f64 / 1000.0,
        |us| us as f64 / 1_000_000.0,
    )
}

#[derive(diesel::QueryableByName)]
struct ClockTimestampRow {
    #[diesel(sql_type = diesel::sql_types::Timestamptz)]
    #[diesel(deserialize_as = crate::time::sql::SqlTimestamp)]
    now: Timestamp,
}

/// Probe Postgres's own, live clock (issue #1389).
///
/// Uses `clock_timestamp()`, not `NOW()`, so a caller inside an open
/// transaction still gets the real current time, not that transaction's
/// frozen start time.
///
/// A caller deciding whether a retry still fits inside
/// `schedule_to_close_at` needs this. [`requeue_for_retry`] and its
/// siblings already compute their own deadline on this same clock. A
/// host-clock decision here could otherwise disagree with the deadline
/// they actually write.
///
/// # Errors
///
/// Returns [`crate::error::HarvestError::Database`] on query failure.
pub async fn db_clock_now(conn: &mut AsyncPgConnection) -> HarvestResult<Timestamp> {
    diesel::sql_query("SELECT clock_timestamp() AS now")
        .cache_prepared()
        .get_result::<ClockTimestampRow>(conn)
        .await
        .map(|row| row.now)
        .map_err(crate::error::database_error)
}

/// Compute the **DB-clock** portion of schedule-to-start latency in seconds: the
/// wait from a task's *true* eligibility to when it was claimed (`claimed_at`),
/// clamped to `0`.
///
/// True eligibility is `GREATEST(scheduled_at, created_at)`:
///
/// * `EnqueueParams::new` backdates an immediate task's `scheduled_at` to
///   `NOW() - IMMEDIATE_SCHEDULE_SKEW_ALLOWANCE` so it stays claimable under the
///   `scheduled_at <= NOW()` predicate even when host and Postgres clocks differ
///   slightly. Its real eligibility is the insert time `created_at`, the later
///   of the two. So a promptly served immediate task reports ~0. The backdating
///   drops out with no fixed-allowance subtraction.
/// * A *delayed* or *retried* task sets `scheduled_at` to an explicit future
///   instant (`>= created_at`; `requeue_for_retry` uses `NOW() + delay`). So
///   `GREATEST` selects `scheduled_at` and reports the full wait. The prior
///   fixed-allowance subtraction under-reported these by up to the allowance. It
///   could hide work over the SLO (issue #501 review).
///
/// `created_at` is `None` only for rows enqueued before the column was added; those
/// fall back to `scheduled_at` (best available) until they drain.
///
/// **Clock discipline:** `claimed_at` must be a **Postgres** timestamp, such as
/// the task's `started_at` that `claim_task` stamps. So this whole expression
/// uses one clock, and a host/Postgres skew cannot leak in. The worker then adds
/// the host-**monotonic** local wait to this value: permit acquisition and setup,
/// measured with `Instant::elapsed`. It never adds `Timestamp::now()`, which mixes the
/// host wall clock with the Postgres eligibility timestamps (issue #501 review).
#[must_use]
pub fn schedule_to_start_secs(
    scheduled_at: Timestamp,
    created_at: Option<Timestamp>,
    claimed_at: Timestamp,
) -> f64 {
    let eligible = created_at.map_or(scheduled_at, |c| scheduled_at.max(c));
    std::time::Duration::try_from((claimed_at - eligible).max(SignedDuration::ZERO))
        .unwrap_or_default()
        .as_secs_f64()
}

impl TaskType {
    /// Returns the string representation stored in the `task_type` column.
    ///
    /// Must match the DB CHECK constraint: `('workflow','activity')`.
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Workflow => "workflow",
            Self::Activity => "activity",
        }
    }
}

impl std::fmt::Display for TaskType {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(self.as_str())
    }
}
