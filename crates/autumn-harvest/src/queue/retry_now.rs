//! The forced retry of an activity.

use super::dispatch_hints::record_pending_hint;
use super::heartbeat::db_clock_stamp;
use super::task_type::db_clock_now;
use crate::error::HarvestResult;
use diesel::BoolExpressionMethods;
use diesel::ExpressionMethods;
use diesel::OptionalExtension;
use diesel::QueryDsl;
use diesel_async::AsyncPgConnection;
use diesel_async::RunQueryDsl;
use jiff::Timestamp;
use uuid::Uuid;

// ---------------------------------------------------------------------------
// force_retry_activity_now (issue #516)
// ---------------------------------------------------------------------------

/// Outcome of a [`force_retry_activity_now`] call.
#[derive(Debug, Clone)]
pub struct RetryActivityOutcome {
    /// The task-queue row PK that was (or would have been) advanced.
    pub task_id: Uuid,
    /// The queue this task belongs to.
    pub queue_name: String,
    /// The effective `scheduled_at` after the operation. When `advanced` is
    /// `true`, this is the database clock value that the update stored. It
    /// passes the `scheduled_at <= NOW()` predicate in `claim_task` on the same
    /// clock. Otherwise it is unchanged.
    pub scheduled_at: Timestamp,
    /// `true` when the task's eligibility was advanced (it was backing off);
    /// `false` when the task required no change (see `already_eligible`).
    pub advanced: bool,
    /// Only meaningful when `advanced` is `false`. `true` means the task was
    /// already claimable before this call (genuine idempotent no-op). `false`
    /// means a concurrent worker claimed the task between the SELECT and the
    /// UPDATE. The task is now `RUNNING`, so the goal of the caller (retry it)
    /// is already achieved.
    pub already_eligible: bool,
}

/// Advance a backing-off activity task to be immediately eligible for claim
/// (issue #516).
///
/// A backing-off activity is a `PENDING` `harvest_task_queue` row whose
/// `scheduled_at` is in the future (set by [`requeue_for_retry`]). This
/// function sets that timestamp to the live database clock
/// (`clock_timestamp()`, issue #1807). It also wakes an idle worker via
/// `pg_notify`, so dispatch happens within one poll interval.
///
/// # Semantics
///
/// - Only `task_type = 'activity'` rows owned by `workflow_exec_id` are
///   matched; a task belonging to a different workflow returns `NotFound`.
/// - If the row's `state != 'PENDING'` (e.g. `RUNNING`, completed, or already
///   in the DLQ), the call returns `HarvestError::Config` (→ 409 via
///   `conflict_from`).
/// - If `scheduled_at <= NOW()` the task is already eligible; the function
///   returns `Ok(RetryActivityOutcome { advanced: false, already_eligible: true })`
///   without touching the database (idempotent no-op).
/// - **The `attempt`/`max_attempts`/`error`/`crash_strikes` columns are never
///   modified.** Only `scheduled_at` is updated, so the attempt counter is
///   neither reset nor incremented — the forced run is the attempt that was
///   already scheduled.
/// - No new `WorkflowEvent` is appended; the forced attempt produces the same
///   `ActivityScheduled`/`ActivityStarted`/… events it would on natural retry.
///
/// # Caveat — rate-limit and concurrency caps
///
/// `advanced: true` means `scheduled_at` was moved to immediate eligibility; it
/// does **not** guarantee the task will be claimed on the very next poll. A
/// per-queue rate-limit bucket (`harvest_rate_limit_buckets`) or a per-key
/// concurrency cap (`concurrency_key`/`concurrency_cap`) in `claim_task` can
/// still defer the actual dispatch until capacity is available. Both of those
/// gates enforce independent admission policies that this function does not
/// bypass or inspect.
///
/// # Errors
///
/// - [`crate::error::HarvestError::NotFound`] — no activity-type task with
///   `id = task_id` and `workflow_exec_id = workflow_exec_id`.
/// - [`crate::error::HarvestError::Config`] — task exists but is not in
///   a retryable (`PENDING`) state.
/// - [`crate::error::HarvestError::Database`] — Postgres error.
pub async fn force_retry_activity_now(
    conn: &mut AsyncPgConnection,
    workflow_exec_id: Uuid,
    task_id: Uuid,
) -> HarvestResult<RetryActivityOutcome> {
    use crate::schema::harvest_task_queue::dsl;
    use diesel::SelectableHelper;

    // Load the row — must belong to this workflow and be an activity task.
    let row = dsl::harvest_task_queue
        .filter(dsl::id.eq(task_id))
        .filter(dsl::workflow_exec_id.eq(Some(workflow_exec_id)))
        .filter(dsl::task_type.eq("activity"))
        .select(crate::models::TaskQueueItem::as_select())
        .first::<crate::models::TaskQueueItem>(conn)
        .await
        .optional()
        .map_err(crate::error::database_error)?
        .ok_or_else(|| {
            crate::error::HarvestError::NotFound(format!(
                "activity task {task_id} not found for workflow {workflow_exec_id}"
            ))
        })?;

    // Only PENDING tasks are retryable; RUNNING/completed/DLQ'd → conflict.
    if row.state != "PENDING" {
        return Err(crate::error::HarvestError::Config(format!(
            "activity task {task_id} is in state '{}', not PENDING — \
             only backing-off (PENDING) tasks can be force-retried",
            row.state
        )));
    }

    let now = db_clock_now(conn).await?;

    // Already eligible — idempotent no-op, nothing to advance.
    if row.scheduled_at <= now {
        return Ok(RetryActivityOutcome {
            task_id,
            queue_name: row.queue_name,
            scheduled_at: row.scheduled_at,
            advanced: false,
            already_eligible: true,
        });
    }

    // Stamp the database clock. `claim_task` checks `scheduled_at <= NOW()` on
    // that same clock. The row is claimable as soon as the next statement
    // starts, so it needs no skew allowance (issue #1807).
    //
    // Update only if still PENDING. This guards a concurrent claim race. A
    // worker that claimed the row between the SELECT and this UPDATE has set
    // state='RUNNING'. The WHERE clause then matches 0 rows, and this returns
    // advanced=false rather than silently succeeding.
    let advanced = diesel::update(
        dsl::harvest_task_queue
            .filter(dsl::id.eq(task_id))
            .filter(crate::row_guard::row_guard(
                dsl::workflow_exec_id
                    .eq(Some(workflow_exec_id))
                    .and(dsl::state.eq("PENDING")),
            )),
    )
    .set(dsl::scheduled_at.eq(db_clock_stamp::<diesel::sql_types::Timestamptz>()))
    .returning((dsl::queue_name, dsl::scheduled_at))
    .get_result::<(String, crate::time::sql::SqlTimestamp)>(conn)
    .await
    .optional()
    .map_err(crate::error::database_error)?;

    // If 0 rows were updated a concurrent claim raced us; the task is now
    // RUNNING and the caller's goal (retry it now) is effectively achieved.
    // already_eligible=false distinguishes this from the genuine no-op above.
    let (actual_queue, actual_scheduled_at, actually_advanced) = match advanced {
        Some((q, stamped_at)) => (q, stamped_at.to_jiff(), true),
        None => (row.queue_name, row.scheduled_at, false),
    };

    if actually_advanced {
        crate::notify::notify_task_enqueued(conn, &actual_queue, task_id).await?;
        // Dispatch hint (issue #1312). Only when the row actually advanced: an
        // already-eligible row was hinted when it was first made `PENDING`.
        record_pending_hint(
            task_id,
            &actual_queue,
            actual_scheduled_at,
            row.priority,
            crate::dispatch::DispatchKind::Activity,
        );
    }

    Ok(RetryActivityOutcome {
        task_id,
        queue_name: actual_queue,
        scheduled_at: actual_scheduled_at,
        advanced: actually_advanced,
        already_eligible: false,
    })
}
