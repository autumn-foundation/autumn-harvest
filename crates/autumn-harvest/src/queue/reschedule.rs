//! Reschedule and rate-limit deferral of a task.

use super::claim_lock::TaskClaim;
use super::claim_lock::fence;
use super::dispatch_hints::record_pending_hint;
use crate::cached_stmt::CachePreparedDsl as _;
use crate::error::HarvestResult;
use diesel::AsChangeset;
use diesel::ExpressionMethods;
use diesel::OptionalExtension;
use diesel::QueryDsl;
use diesel_async::AsyncPgConnection;
use diesel_async::RunQueryDsl;
use jiff_diesel::ToDiesel;
use uuid::Uuid;

/// Shared `SET` clause for the **clean-continuation** re-pend paths
/// ([`reschedule_task`] and [`defer_rate_limited_task`]).
///
/// "Clean continuation" means the claiming worker resolved a handler. It then
/// suspended cleanly, hit a retryable error, or reached the dispatch-time
/// rate-limit gate. So it made progress without crashing. Both
/// consecutive-failure streak counters therefore reset here:
///
/// * `crash_strikes` — the poison-pill quarantine threshold measures
///   *consecutive* worker crashes (issue #367).
/// * `capability_misses` — the capability-miss redelivery budget measures
///   *consecutive* claims by workers with no handler registered (issue #804).
///   Reaching this path PROVES capability, so the streak must reset or an
///   interleaving of incapable and capable claims would falsely escalate the
///   task with `no_capable_worker:`.
///
/// `treat_none_as_null = true` for the same reason as
/// [`PendingRequeueChangeset`]: a `None` field must bind SQL `NULL` rather than
/// be silently omitted from the `SET` clause.
#[derive(AsChangeset)]
#[diesel(table_name = crate::schema::harvest_task_queue, treat_none_as_null = true)]
pub(super) struct CleanContinuationChangeset {
    state: &'static str,
    worker_id: Option<String>,
    #[diesel(serialize_as = crate::time::sql::NullableTimestamp)]
    started_at: Option<jiff::Timestamp>,
    #[diesel(serialize_as = crate::time::sql::NullableTimestamp)]
    last_heartbeat_at: Option<jiff::Timestamp>,
    pub(super) crash_strikes: i32,
    pub(super) capability_misses: i32,
    /// Issue #804: cleared alongside `capability_misses`, so that the
    /// distinct-worker set and the total counter can never disagree about
    /// whether the streak was broken.
    capability_miss_workers: Vec<String>,
    #[diesel(serialize_as = crate::time::sql::SqlTimestamp)]
    scheduled_at: jiff::Timestamp,
}

/// [`CleanContinuationChangeset`] without `crash_strikes` and `scheduled_at`,
/// for a retry-budget deferral (issue #1793). The caller sets `scheduled_at`
/// on the database clock.
#[derive(AsChangeset)]
#[diesel(table_name = crate::schema::harvest_task_queue, treat_none_as_null = true)]
pub(super) struct BudgetDeferralChangeset {
    state: &'static str,
    worker_id: Option<String>,
    #[diesel(serialize_as = crate::time::sql::NullableTimestamp)]
    started_at: Option<jiff::Timestamp>,
    #[diesel(serialize_as = crate::time::sql::NullableTimestamp)]
    last_heartbeat_at: Option<jiff::Timestamp>,
    capability_misses: i32,
    capability_miss_workers: Vec<String>,
}

impl BudgetDeferralChangeset {
    pub(super) const fn new() -> Self {
        Self {
            state: "PENDING",
            worker_id: None,
            started_at: None,
            last_heartbeat_at: None,
            capability_misses: 0,
            capability_miss_workers: Vec::new(),
        }
    }
}

impl CleanContinuationChangeset {
    pub(super) const fn new(scheduled_at: jiff::Timestamp) -> Self {
        Self {
            state: "PENDING",
            worker_id: None,
            started_at: None,
            last_heartbeat_at: None,
            crash_strikes: 0,
            capability_misses: 0,
            capability_miss_workers: Vec::new(),
            scheduled_at,
        }
    }
}

/// Reset a task to `PENDING` at an explicit timestamp.
///
/// Clears only the liveness timestamp for the failed attempt. The heartbeat
/// details payload is intentionally preserved so the retry attempt can resume
/// from the last flushed checkpoint.
///
/// Every caller passes a durable timer's own `fires_at` (issue #1402):
/// `persist_started_timer` and its mixed-signal/child-race siblings,
/// always with the exact value just written to `harvest_timers.fires_at`.
/// This is the ONE path that stamps `timer_fires_at` from `scheduled_at`.
/// That is what lets
/// [`crate::stall_diagnosis::workflow_task::is_the_missed_timer_wake`] trust the column
/// later, even after some other path drifts `scheduled_at` again without
/// changing the wake reason. See `timer_fires_at`'s column comment in the
/// schema for the full argument.
///
/// # Errors
///
/// Returns [`crate::error::HarvestError::Database`] on update failure.
pub async fn reschedule_task(
    conn: &mut AsyncPgConnection,
    task_id: Uuid,
    scheduled_at: jiff::Timestamp,
) -> HarvestResult<()> {
    use crate::schema::harvest_task_queue::dsl;

    let (queue_name, priority, task_type) = diesel::update(
        dsl::harvest_task_queue
            .find(task_id)
            .filter(crate::row_guard::row_guard(dsl::state.eq("RUNNING"))),
    )
    .set((
        CleanContinuationChangeset::new(scheduled_at),
        dsl::timer_fires_at.eq(Some(scheduled_at).to_diesel()),
    ))
    .returning((dsl::queue_name, dsl::priority, dsl::task_type))
    .cache_prepared()
    .get_result::<(String, i32, String)>(conn)
    .await
    .optional()
    .map_err(crate::error::database_error)?
    .ok_or_else(|| {
        crate::error::HarvestError::NotFound(format!("task queue item {task_id} is not running"))
    })?;

    crate::notify::notify_task_enqueued(conn, &queue_name, task_id).await?;
    // Dispatch hint (issue #1312).
    record_pending_hint(
        task_id,
        &queue_name,
        scheduled_at,
        priority,
        crate::dispatch::DispatchKind::from(task_type.as_str()),
    );

    Ok(())
}

/// Defer a `RUNNING` task back to `PENDING` for a rate-limit retry **without
/// counting it as an attempt** (issue #369).
///
/// The dispatch-time rate-limit gate for circuit-breaker activities uses it.
/// With no token available, the handler never runs. So this undoes the
/// `attempt + 1` of [`claim_task`]. Otherwise repeated deferrals would silently
/// drain the retry budget and DLQ the task before it ever ran. The rest mirrors
/// [`reschedule_task`]. It is a clean continuation: it resets the poison-pill
/// crash streak and re-notifies the queue.
///
/// This write is not fenced. The activity owner uses
/// [`defer_claimed_rate_limited_task`] instead.
///
/// # Errors
///
/// Returns [`crate::error::HarvestError::NotFound`] when the task is not
/// running, and [`crate::error::HarvestError::Database`] on update failure.
pub async fn defer_rate_limited_task(
    conn: &mut AsyncPgConnection,
    task_id: Uuid,
    scheduled_at: jiff::Timestamp,
) -> HarvestResult<()> {
    if !defer_rate_limited_task_inner(conn, task_id, None, scheduled_at).await? {
        return Err(crate::error::HarvestError::NotFound(format!(
            "task queue item {task_id} is not running"
        )));
    }
    Ok(())
}

pub(super) async fn defer_rate_limited_task_inner(
    conn: &mut AsyncPgConnection,
    task_id: Uuid,
    claim: Option<&TaskClaim>,
    scheduled_at: jiff::Timestamp,
) -> HarvestResult<bool> {
    use crate::schema::harvest_task_queue::dsl;

    let update = diesel::update(
        dsl::harvest_task_queue
            .find(task_id)
            .filter(crate::row_guard::row_guard(dsl::state.eq("RUNNING"))),
    )
    .set((
        CleanContinuationChangeset::new(scheduled_at),
        // Undo the claim-time attempt increment: a rate-limit deferral is not an
        // execution, so it must not consume the retry budget.
        dsl::attempt.eq(diesel::dsl::sql::<diesel::sql_types::Integer>(
            "GREATEST(attempt - 1, 0)",
        )),
    ))
    .into_boxed();
    let Some((queue_name, priority, task_type)) = fence(update, claim)
        .returning((dsl::queue_name, dsl::priority, dsl::task_type))
        .cache_prepared()
        .get_result::<(String, i32, String)>(conn)
        .await
        .optional()
        .map_err(crate::error::database_error)?
    else {
        return Ok(false);
    };

    announce_deferred_task(
        conn,
        task_id,
        &queue_name,
        scheduled_at,
        priority,
        &task_type,
    )
    .await?;
    Ok(true)
}

/// Notify listeners and record the dispatch hint for a row that a deferral
/// put back to `PENDING`.
pub(super) async fn announce_deferred_task(
    conn: &mut AsyncPgConnection,
    task_id: Uuid,
    queue_name: &str,
    scheduled_at: jiff::Timestamp,
    priority: i32,
    task_type: &str,
) -> HarvestResult<()> {
    crate::notify::notify_task_enqueued(conn, queue_name, task_id).await?;
    // Dispatch hint (issue #1312).
    record_pending_hint(
        task_id,
        queue_name,
        scheduled_at,
        priority,
        crate::dispatch::DispatchKind::from(task_type),
    );
    Ok(())
}
