//! Retries of activity tasks and backoff of workflow tasks.

use super::claim_lock::TaskClaim;
use super::claim_lock::fence;
use super::dispatch_hints::record_pending_hint;
use super::task_type::delay_secs;
use crate::cached_stmt::CachePreparedDsl as _;
use crate::error::HarvestResult;
use crate::schema::harvest_task_queue_ext;
use crate::table_split::SetExt;
use diesel::AsChangeset;
use diesel::BoolExpressionMethods;
use diesel::ExpressionMethods;
use diesel::OptionalExtension;
use diesel::QueryDsl;
use diesel_async::AsyncPgConnection;
use diesel_async::RunQueryDsl;
use jiff::SignedDuration;
use uuid::Uuid;

/// Shared changeset that resets a claimed task back to `PENDING` (issue #603).
/// It holds the fields common to [`requeue_for_retry`] (activity retry) and
/// [`requeue_workflow_task_with_backoff`] (every workflow-task backoff).
/// Each caller adds its own `scheduled_at`.
///
/// `treat_none_as_null = true` is required. By default, Diesel `AsChangeset`
/// reads a `None` field as "omit this column from `SET`", not "set it to
/// `NULL`". Then a requeue would silently never clear `worker_id`,
/// `started_at` and `last_heartbeat_at`. The pre-refactor code used explicit
/// `.eq(None::<T>)` per column. That form ignores this default and was correct.
#[derive(AsChangeset)]
#[diesel(table_name = crate::schema::harvest_task_queue, treat_none_as_null = true)]
pub(super) struct PendingRequeueChangeset {
    state: &'static str,
    worker_id: Option<String>,
    #[diesel(serialize_as = crate::time::sql::NullableTimestamp)]
    started_at: Option<jiff::Timestamp>,
    #[diesel(serialize_as = crate::time::sql::NullableTimestamp)]
    last_heartbeat_at: Option<jiff::Timestamp>,
    pub(super) crash_strikes: i32,
    /// Issue #804: reset on every shared pending-requeue, because reaching this
    /// path PROVES the claiming worker was capable (it resolved a handler and
    /// ran it). Keeps the counter measuring *consecutive* capability misses,
    /// the same semantics `crash_strikes` above has.
    pub(super) capability_misses: i32,
    /// Issue #804: cleared alongside `capability_misses`, so that the
    /// distinct-worker set and the total counter can never disagree about
    /// whether the streak was broken.
    capability_miss_workers: Vec<String>,
    error: Option<String>,
}

impl PendingRequeueChangeset {
    pub(super) const fn new(previous_error: String) -> Self {
        Self {
            state: "PENDING",
            worker_id: None,
            started_at: None,
            last_heartbeat_at: None,
            crash_strikes: 0,
            capability_misses: 0,
            capability_miss_workers: Vec::new(),
            error: Some(previous_error),
        }
    }
}

/// Reschedule a `RUNNING` task back to `PENDING` after a retryable failure.
///
/// Stores `previous_error` in the task row's `error` column so the next
/// dispatch can surface it via `ActivityContext::previous_failure()`.
/// The heartbeat details payload is preserved so the retry attempt can resume
/// from the last flushed checkpoint.
///
/// This write is not fenced. The activity owner uses
/// [`requeue_claimed_task_for_retry`] instead.
///
/// # Errors
///
/// Returns [`crate::error::HarvestError::NotFound`] when the task is not
/// running, and [`crate::error::HarvestError::Database`] on update failure.
pub async fn requeue_for_retry(
    conn: &mut AsyncPgConnection,
    task_id: Uuid,
    delay: SignedDuration,
    previous_error: &str,
) -> HarvestResult<()> {
    if !requeue_for_retry_inner(conn, task_id, None, delay, previous_error, 0).await? {
        return Err(crate::error::HarvestError::NotFound(format!(
            "task queue item {task_id} is not running"
        )));
    }
    Ok(())
}

pub(super) async fn requeue_for_retry_inner(
    conn: &mut AsyncPgConnection,
    task_id: Uuid,
    claim: Option<&TaskClaim>,
    delay: SignedDuration,
    previous_error: &str,
    crash_strikes: i32,
) -> HarvestResult<bool> {
    use crate::schema::harvest_task_queue::dsl;
    use diesel::dsl::sql;
    use diesel::sql_types::{Double, Timestamptz};

    let mut changeset = PendingRequeueChangeset::new(previous_error.to_string());
    changeset.crash_strikes = crash_strikes;

    let update = diesel::update(
        dsl::harvest_task_queue
            .find(task_id)
            .filter(crate::row_guard::row_guard(dsl::state.eq("RUNNING"))),
    )
    .set((
        changeset,
        dsl::scheduled_at.eq(
            sql::<Timestamptz>("clock_timestamp() + make_interval(secs => ")
                .bind::<Double, _>(delay_secs(delay))
                .sql(")"),
        ),
    ))
    .into_boxed();
    let Some((queue_name, priority, task_type, next_run)) = fence(update, claim)
        .returning((
            dsl::queue_name,
            dsl::priority,
            dsl::task_type,
            dsl::scheduled_at,
        ))
        .cache_prepared()
        .get_result::<(String, i32, String, crate::time::sql::SqlTimestamp)>(conn)
        .await
        .optional()
        .map_err(crate::error::database_error)?
    else {
        return Ok(false);
    };
    let next_run = next_run.to_jiff();

    // Dispatch hint (issue #1312). The retry is due at `next_run`, so the
    // channel parks the reference until then.
    record_pending_hint(
        task_id,
        &queue_name,
        next_run,
        priority,
        crate::dispatch::DispatchKind::from(task_type.as_str()),
    );

    // A failed send never fails this call (issue #1796). The poll loop still
    // claims the task. An error here means the transaction has already
    // failed, so the UPDATE above cannot commit and the caller must see it.
    crate::notify::notify_task_enqueued(conn, &queue_name, task_id).await?;

    Ok(true)
}

/// Finish a backoff-style workflow-task re-pend: record a dispatch hint for
/// the re-pended row, or report `NotFound` when the update touched none.
///
/// Shared by the three backoff re-pend paths that deliberately skip
/// `pg_notify` (issue #1312): [`requeue_workflow_task_for_quota_retry`],
/// [`requeue_workflow_task_nd_blocked`], and
/// [`requeue_workflow_task_after_panic`]. Each of those `UPDATE`s restricts
/// itself to a claimed (`RUNNING`) workflow row. Each returns at most one
/// `(queue_name, priority, scheduled_at)` tuple, so this only ever consumes
/// the first element.
///
/// The task stays un-claimable until `scheduled_at`
/// (`claim_task` enforces `scheduled_at <= NOW()`), so waking a poller
/// early would be pure noise. The channel instead parks a reference until
/// `next_run`, at no cost to a poller and no backlog scan once the backoff
/// elapses.
///
/// # Errors
///
/// Returns [`crate::error::HarvestError::NotFound`] when `updated` is empty:
/// the task was not a claimed (`RUNNING`) workflow task.
pub(super) fn finish_workflow_backoff_requeue(
    task_id: Uuid,
    updated: Vec<(String, i32, crate::time::sql::SqlTimestamp)>,
) -> HarvestResult<()> {
    let Some((queue_name, priority, next_run)) = updated.into_iter().next() else {
        return Err(crate::error::HarvestError::NotFound(format!(
            "task queue item {task_id} is not a running workflow task"
        )));
    };

    record_pending_hint(
        task_id,
        &queue_name,
        next_run.to_jiff(),
        priority,
        crate::dispatch::DispatchKind::Workflow,
    );

    Ok(())
}

/// Columns that release a workflow task's sticky worker affinity.
///
/// `treat_none_as_null = true` binds each `None` as SQL `NULL`. Without it,
/// Diesel omits the column from the `SET` clause.
#[derive(AsChangeset)]
#[diesel(table_name = crate::schema::harvest_task_queue, treat_none_as_null = true)]
// Field names must match the column names.
#[allow(clippy::struct_field_names)]
pub(super) struct StickyRelease {
    sticky_worker_id: Option<String>,
    // A wrapper always binds its value, so `None` inside it binds `NULL`.
    sticky_until: crate::time::sql::NullableTimestamp,
    sticky_timeout: crate::time::sql::NullablePgDuration,
}

impl StickyRelease {
    pub(super) const fn new() -> Self {
        Self {
            sticky_worker_id: None,
            sticky_until: crate::time::sql::NullableTimestamp(None),
            sticky_timeout: crate::time::sql::NullablePgDuration(None),
        }
    }
}

/// Build the `SET` clause shared by every workflow-task backoff requeue
/// (issue #1751).
///
/// This one builder holds the whole backoff decision. All three public
/// requeues use it, so a fix lands once. Four earlier fixes (issues #1389,
/// #1391, #1589, #1402) each patched one copy and missed another.
///
/// - `scheduled_at` uses Postgres `clock_timestamp()`. A host clock that runs
///   behind could otherwise bind a deadline that is already past (issue
///   #1389). The row would then be claimable at once.
/// - `wake_requested` is cleared. A wake captured mid-cycle must not cut the
///   backoff short. The next claim replays the full history and finds it.
/// - `activity_name` is cleared. A timer-and-signal race can leave a stale
///   `mixed_signal_suspension` sentinel (issues #476, #600). It would match
///   the wake-forward arm of `primary_repend_workflow_task_query`. An
///   unrelated wake would then reset `scheduled_at` to now (issues #603,
///   #1391).
/// - `timer_fires_at` is cleared. A backoff is not a timer wake, so the marker
///   must not name a stale timer when the row is due again (issue #1402).
/// - `sticky` is `Some` to release sticky affinity, `None` to keep it.
///
/// It is a macro, so each caller sees the concrete changeset type. Diesel
/// checks that type before it allows a `WHERE` clause on the update.
macro_rules! workflow_backoff_set {
    ($delay:expr, $sticky:expr) => {{
        use crate::schema::harvest_task_queue::dsl;
        use diesel::dsl::sql;
        use diesel::sql_types::{Double, Timestamptz};

        let sticky: Option<StickyRelease> = $sticky;
        (
            dsl::scheduled_at.eq(
                sql::<Timestamptz>("clock_timestamp() + make_interval(secs => ")
                    .bind::<Double, _>(delay_secs($delay))
                    .sql(")"),
            ),
            SetExt(harvest_task_queue_ext::wake_requested.eq(false)),
            dsl::activity_name.eq(None::<String>),
            dsl::timer_fires_at.eq(None::<crate::time::sql::SqlTimestamp>),
            sticky,
        )
    }};
}

/// Re-pend a `RUNNING` workflow task to `PENDING` with a backoff (issue #1751).
///
/// The one `UPDATE` behind [`requeue_workflow_task_nd_blocked`],
/// [`requeue_workflow_task_after_panic`], and
/// [`requeue_workflow_task_for_quota_retry`]. The caller picks the sticky
/// policy. See [`workflow_backoff_set!`] for the shared columns.
///
/// No `pg_notify`: the task is not claimable until `scheduled_at`, so waking
/// pollers early would be pure noise.
///
/// # Errors
///
/// Returns [`crate::error::HarvestError::NotFound`] when the task is not a
/// claimed (`RUNNING`) workflow task, and
/// [`crate::error::HarvestError::Database`] on update failure.
async fn requeue_workflow_task_with_backoff(
    conn: &mut AsyncPgConnection,
    task_id: Uuid,
    delay: SignedDuration,
    previous_error: &str,
    sticky: Option<StickyRelease>,
) -> HarvestResult<()> {
    use crate::schema::harvest_task_queue::dsl;

    let updated = diesel::update(dsl::harvest_task_queue.find(task_id).filter(
        crate::row_guard::row_guard(dsl::state.eq("RUNNING").and(dsl::task_type.eq("workflow"))),
    ))
    .set((
        PendingRequeueChangeset::new(previous_error.to_string()),
        workflow_backoff_set!(delay, sticky),
    ))
    .returning((dsl::queue_name, dsl::priority, dsl::scheduled_at))
    .get_results::<(String, i32, crate::time::sql::SqlTimestamp)>(conn)
    .await
    .map_err(crate::error::database_error)?;

    finish_workflow_backoff_requeue(task_id, updated)
}

/// Build the backoff `UPDATE` text so a no-DB test can assert its shape
/// (issue #1751). Uses the same [`workflow_backoff_set!`] as production.
#[cfg(test)]
pub(super) fn workflow_backoff_sql(
    changeset: PendingRequeueChangeset,
    delay: SignedDuration,
    sticky: Option<StickyRelease>,
) -> String {
    use crate::schema::harvest_task_queue::dsl;
    use diesel::debug_query;
    use diesel::pg::Pg;

    let query = diesel::update(dsl::harvest_task_queue.find(Uuid::nil()).filter(
        crate::row_guard::row_guard(dsl::state.eq("RUNNING").and(dsl::task_type.eq("workflow"))),
    ))
    .set((changeset, workflow_backoff_set!(delay, sticky)));
    debug_query::<Pg, _>(&query).to_string()
}

/// Re-pend a workflow task after a quota or shard-admission rejection (issues
/// #956, #1391).
///
/// This is a bounded backoff against a quota that is exhausted for now. It
/// keeps sticky affinity. A quota rejection does not show that the pinned
/// worker is faulty. The other two backoff requeues release affinity because
/// their pinned worker is the suspect (issue #1751).
///
/// Affinity is a soft preference. It ends at `sticky_until`, and nothing here
/// extends it. Any worker can claim the row after that time, so a kept pin
/// cannot starve the retry. This holds for a shard-admission rejection too.
///
/// All other columns follow [`workflow_backoff_set!`].
///
/// # Errors
///
/// Returns [`crate::error::HarvestError::NotFound`] when the task is not a
/// claimed (`RUNNING`) workflow task, and
/// [`crate::error::HarvestError::Database`] on update failure.
pub async fn requeue_workflow_task_for_quota_retry(
    conn: &mut AsyncPgConnection,
    task_id: Uuid,
    delay: SignedDuration,
    previous_error: &str,
) -> HarvestResult<()> {
    requeue_workflow_task_with_backoff(conn, task_id, delay, previous_error, None).await
}

/// Re-pend an ND-blocked workflow task with a future `scheduled_at` (issue
/// #603).
///
/// This path releases sticky affinity. The pinned worker runs the divergent
/// build, so any worker must be able to claim the retry, such as one on the
/// rolled-back build. All other columns follow [`workflow_backoff_set!`].
///
/// # Errors
///
/// Returns [`crate::error::HarvestError::NotFound`] when the task is not a
/// claimed (`RUNNING`) workflow task, and
/// [`crate::error::HarvestError::Database`] on update failure.
pub async fn requeue_workflow_task_nd_blocked(
    conn: &mut AsyncPgConnection,
    task_id: Uuid,
    delay: SignedDuration,
    reason: &str,
) -> HarvestResult<()> {
    requeue_workflow_task_with_backoff(conn, task_id, delay, reason, Some(StickyRelease::new()))
        .await
}

/// Re-pend a workflow task after a contained handler panic (issue #782).
///
/// This path releases sticky affinity, like [`requeue_workflow_task_nd_blocked`].
/// It is a separate named entry point so the panic path stays easy to find.
/// It appends no event and does not touch the execution row. The task row is
/// deferred only by `scheduled_at`. A signal or timer that arrives during the
/// backoff is handled on the next dispatch. The shared changeset resets
/// `crash_strikes`, so the poison-pill reclaimer never trips on a panic loop.
/// No `FOR UPDATE` guard is needed. The claim-layer `PAUSED` gate defers a
/// re-pended task. All other columns follow [`workflow_backoff_set!`].
///
/// # Errors
///
/// Returns [`crate::error::HarvestError::NotFound`] when the task is not a
/// claimed (`RUNNING`) workflow task, and
/// [`crate::error::HarvestError::Database`] on update failure.
pub async fn requeue_workflow_task_after_panic(
    conn: &mut AsyncPgConnection,
    task_id: Uuid,
    delay: jiff::SignedDuration,
    reason: &str,
) -> HarvestResult<()> {
    requeue_workflow_task_with_backoff(conn, task_id, delay, reason, Some(StickyRelease::new()))
        .await
}

/// Re-pend a deadlocked workflow task under its claim (issue #1797).
///
/// Writes the same columns as [`requeue_workflow_task_after_panic`]. The
/// update also requires `claim` to be current. A deadlocked cycle runs for at
/// least [`crate::executor::DEADLOCK_TIMEOUT`], so a reclaim can move the row
/// in the meantime. A stale dispatcher then writes nothing.
///
/// Returns `Ok(false)` when the claim is no longer held.
///
/// # Errors
///
/// Returns [`crate::error::HarvestError::Database`] on update failure.
pub async fn requeue_claimed_workflow_task_after_deadlock(
    conn: &mut AsyncPgConnection,
    claim: &TaskClaim,
    delay: jiff::SignedDuration,
    reason: &str,
) -> HarvestResult<bool> {
    requeue_claimed_workflow_task_with_backoff(conn, claim, delay, reason, None).await
}

/// Re-pend a panicked workflow task under its claim (issues #782, #1815).
///
/// Writes the same columns as [`requeue_workflow_task_after_panic`]. The
/// update also requires `claim` to be current. A reclaim can move the row
/// while the panicked cycle runs. A stale dispatcher then writes nothing, so
/// it cannot re-pend a peer's newer claim.
///
/// Returns `Ok(false)` when the claim is no longer held.
///
/// # Errors
///
/// Returns [`crate::error::HarvestError::Database`] on update failure.
pub async fn requeue_claimed_workflow_task_after_panic(
    conn: &mut AsyncPgConnection,
    claim: &TaskClaim,
    delay: jiff::SignedDuration,
    reason: &str,
) -> HarvestResult<bool> {
    requeue_claimed_workflow_task_with_backoff(conn, claim, delay, reason, None).await
}

/// Re-pend a workflow task whose decision lost its owner fence (issue #2251).
///
/// The decision wrote nothing. The task is due after `delay`, and the new
/// owner of the partition takes it. The update requires `claim` to be
/// current, as on the deadlock path, so a stale dispatcher writes nothing.
///
/// Returns `Ok(false)` when the claim is no longer held.
///
/// # Errors
///
/// Returns [`crate::error::HarvestError::Database`] on update failure.
pub async fn requeue_claimed_workflow_task_after_fence(
    conn: &mut AsyncPgConnection,
    claim: &TaskClaim,
    delay: jiff::SignedDuration,
) -> HarvestResult<bool> {
    requeue_claimed_workflow_task_with_backoff(
        conn,
        claim,
        delay,
        "the decision lost its owner fence (issue #2251)",
        None,
    )
    .await
}

/// Re-pend a workflow task that this worker does not own (issue #2252).
///
/// [`requeue_claimed_workflow_task_after_fence`], and the row takes
/// `partition` when it has no stamp. An owned claim may take an unstamped
/// row, because an old binary or a redriven dead letter wrote it with no
/// stamp. The owner of `partition` then takes it. An unstamped row is due
/// at once, because its owner can take it now. A stamped row keeps `delay`.
///
/// Returns `Ok(false)` when the claim is no longer held.
///
/// # Errors
///
/// Returns [`crate::error::HarvestError::Database`] on update failure.
pub async fn requeue_unowned_workflow_task(
    conn: &mut AsyncPgConnection,
    claim: &TaskClaim,
    partition: crate::decision_owner::DecisionPartition,
    delay: jiff::SignedDuration,
) -> HarvestResult<bool> {
    requeue_claimed_workflow_task_with_backoff(
        conn,
        claim,
        delay,
        "the worker does not own the decision partition (issue #2252)",
        Some(partition.as_i16()),
    )
    .await
}

/// The claim-fenced backoff re-pend behind the deadlock and panic paths.
///
/// Returns `Ok(false)` when the claim is no longer held.
async fn requeue_claimed_workflow_task_with_backoff(
    conn: &mut AsyncPgConnection,
    claim: &TaskClaim,
    delay: jiff::SignedDuration,
    reason: &str,
    // Issue #2252: the partition to stamp on an unstamped row.
    stamp: Option<i16>,
) -> HarvestResult<bool> {
    use crate::schema::harvest_task_queue::dsl;
    use diesel::dsl::sql;
    use diesel::sql_types::{Double, Nullable, SmallInt, Timestamptz};

    let changeset = PendingRequeueChangeset::new(reason.to_string());

    let update = diesel::update(dsl::harvest_task_queue.find(claim.task_id).filter(
        crate::row_guard::row_guard(dsl::state.eq("RUNNING").and(dsl::task_type.eq("workflow"))),
    ))
    .set((
        changeset,
        dsl::scheduled_at.eq(sql::<Timestamptz>(
            "clock_timestamp() + make_interval(secs => \
                 CASE WHEN decision_partition IS NULL AND ",
        )
        .bind::<Nullable<SmallInt>, _>(stamp)
        .sql(" IS NOT NULL THEN 0 ELSE ")
        .bind::<Double, _>(delay_secs(delay))
        .sql(" END)")),
        SetExt(
            harvest_task_queue_ext::decision_partition.eq(sql::<Nullable<SmallInt>>(
                "COALESCE(decision_partition, ",
            )
            .bind::<Nullable<SmallInt>, _>(stamp)
            .sql(")")),
        ),
        dsl::sticky_worker_id.eq(None::<String>),
        dsl::sticky_until.eq(None::<crate::time::sql::SqlTimestamp>),
        dsl::sticky_timeout.eq(None::<crate::time::sql::PgDuration>),
        SetExt(harvest_task_queue_ext::wake_requested.eq(false)),
        dsl::activity_name.eq(None::<String>),
        dsl::timer_fires_at.eq(None::<crate::time::sql::SqlTimestamp>),
    ))
    .into_boxed();
    let updated = fence(update, Some(claim))
        .returning((
            dsl::queue_name,
            dsl::priority,
            dsl::scheduled_at,
            dsl::workflow_exec_id,
            sql::<diesel::sql_types::Bool>("scheduled_at <= clock_timestamp()"),
        ))
        .cache_prepared()
        .get_results::<(
            String,
            i32,
            crate::time::sql::SqlTimestamp,
            Option<Uuid>,
            bool,
        )>(conn)
        .await
        .map_err(crate::error::database_error)?;
    if updated.is_empty() {
        return Ok(false);
    }
    // Issue #2255: a row that is due now wakes the owner decider of its
    // partition. A fenced owner re-pends here, and the new owner learns of
    // the row at once. A delayed row needs no wake: the scan reads its due
    // time. A slice pattern, because Diesel's `first` shadows the slice
    // method.
    if let [(_, _, _, Some(exec_id), true), ..] = updated.as_slice() {
        crate::notify::notify_owner(conn, *exec_id, false).await?;
    }
    let updated = updated
        .into_iter()
        .map(|(queue_name, priority, scheduled_at, _, _)| (queue_name, priority, scheduled_at))
        .collect();
    finish_workflow_backoff_requeue(claim.task_id, updated)?;
    Ok(true)
}
