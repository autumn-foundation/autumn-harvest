//! Completion, failure and cancellation of a task by its id.

use super::claim_lock::TaskClaim;
use super::claim_lock::fence;
use crate::cached_stmt::CachePreparedDsl as _;
use crate::error::HarvestResult;
use crate::types::ExecutionId;
use diesel::BoolExpressionMethods;
use diesel::ExpressionMethods;
use diesel::OptionalExtension;
use diesel::QueryDsl;
use diesel_async::AsyncPgConnection;
use diesel_async::RunQueryDsl;
use jiff::Timestamp;
use jiff_diesel::ToDiesel;
use uuid::Uuid;

/// Mark the task that `claim` holds as `COMPLETED` with `output`.
///
/// `claim` fences the write (issue #1992). The row must be `RUNNING` under
/// the `worker_id` and `attempt` of `claim`. The write also clears the
/// heartbeat checkpoint, so no reader sees it after the task completes.
///
/// Use this function when a lost claim is a bug, for example after
/// [`claim_still_held_for_update`] returns `true` in the same transaction.
/// Use [`complete_claimed_task`] when a lost claim is a normal outcome.
///
/// # Errors
///
/// Returns [`crate::error::HarvestError::NotFound`] when the row is not
/// `RUNNING` under `claim`, and [`crate::error::HarvestError::Database`] on
/// update failure.
pub async fn complete_task(
    conn: &mut AsyncPgConnection,
    claim: &TaskClaim,
    output: serde_json::Value,
) -> HarvestResult<()> {
    if !complete_task_inner(conn, claim, output).await? {
        return Err(crate::error::HarvestError::NotFound(format!(
            "task queue item {} is not running under this claim",
            claim.task_id
        )));
    }

    Ok(())
}

/// [`complete_task`] on a shared reference, for a pipeline. `false` means
/// that the row is not running under `claim`.
///
/// # Errors
///
/// Returns [`crate::error::HarvestError::Database`] if the update fails.
pub async fn send_complete_task(
    shared: &AsyncPgConnection,
    claim: &TaskClaim,
    output: serde_json::Value,
) -> HarvestResult<bool> {
    complete_task_inner(shared, claim, output).await
}

/// The one task completion write. It always takes a claim, so every
/// completion is fenced.
pub(super) async fn complete_task_inner(
    conn: &AsyncPgConnection,
    claim: &TaskClaim,
    output: serde_json::Value,
) -> HarvestResult<bool> {
    use crate::schema::harvest_task_queue::dsl;
    let mut shared = conn;

    let update = diesel::update(dsl::harvest_task_queue.find(claim.task_id))
        .set((
            dsl::state.eq("COMPLETED"),
            dsl::output.eq(Some(output)),
            dsl::heartbeat_details.eq(None::<serde_json::Value>),
            dsl::error.eq(None::<String>),
            dsl::completed_at.eq(Some(Timestamp::now()).to_diesel()),
        ))
        .into_boxed();
    let updated = fence(update, Some(claim))
        .cache_prepared()
        .execute(&mut shared)
        .await
        .map_err(crate::error::database_error)?;
    Ok(updated > 0)
}

/// Mark a task as failed with the given error message.
///
/// This is a terminal transition, so heartbeat checkpoint payloads are cleared.
/// Retry rescheduling uses [`requeue_for_retry`] instead and preserves the
/// payload for the next attempt.
///
/// This write is not fenced. The timeout sweeper in `timeout.rs`,
/// cancellation and operator actions use it. The activity owner uses
/// [`fail_claimed_task`] instead.
///
/// # Errors
///
/// Returns [`crate::error::HarvestError::NotFound`] when the task is not
/// pending or running, and [`crate::error::HarvestError::Database`] on update
/// failure.
pub async fn fail_task(
    conn: &mut AsyncPgConnection,
    task_id: Uuid,
    error: &str,
) -> HarvestResult<()> {
    if !fail_task_inner(conn, task_id, None, error).await? {
        return Err(crate::error::HarvestError::NotFound(format!(
            "task queue item {task_id} is not pending or running"
        )));
    }

    Ok(())
}

pub(super) async fn fail_task_inner(
    conn: &AsyncPgConnection,
    task_id: Uuid,
    claim: Option<&TaskClaim>,
    error: &str,
) -> HarvestResult<bool> {
    use crate::schema::harvest_task_queue::dsl;
    let mut shared = conn;

    let update = diesel::update(dsl::harvest_task_queue.find(task_id).filter(
        crate::row_guard::row_guard(dsl::state.eq_any(["PENDING", "RUNNING"])),
    ))
    .set((
        dsl::state.eq("FAILED"),
        dsl::error.eq(Some(error)),
        dsl::heartbeat_details.eq(None::<serde_json::Value>),
        dsl::completed_at.eq(Some(Timestamp::now()).to_diesel()),
    ))
    .into_boxed();
    let updated = fence(update, claim)
        .cache_prepared()
        .execute(&mut shared)
        .await
        .map_err(crate::error::database_error)?;
    Ok(updated > 0)
}

/// Mark all pending or running tasks for a workflow execution as failed.
///
/// This is used by workflow cancellation to drain both queued and currently
/// claimed work. Late-running workers may still finish their local future, but
/// their completion writes will fail because the queue row is no longer open.
///
/// # Errors
///
/// Returns [`HarvestError::Database`](crate::error::HarvestError::Database) on
/// update failure.
pub async fn fail_open_tasks_for_execution(
    conn: &mut AsyncPgConnection,
    exec_id: ExecutionId,
    error: &str,
) -> HarvestResult<usize> {
    use crate::schema::harvest_task_queue::dsl;

    diesel::update(
        dsl::harvest_task_queue
            .filter(dsl::workflow_exec_id.eq(Some(exec_id.as_uuid())))
            .filter(crate::row_guard::row_guard(
                dsl::state.eq_any(["PENDING", "RUNNING"]),
            )),
    )
    .set((
        dsl::state.eq("FAILED"),
        dsl::error.eq(Some(error.to_string())),
        dsl::heartbeat_details.eq(None::<serde_json::Value>),
        dsl::completed_at.eq(Some(Timestamp::now()).to_diesel()),
    ))
    .execute(conn)
    .await
    .map_err(crate::error::database_error)
}

/// Mark all pending or running task rows for a workflow execution as cancelled.
///
/// Reset uses this instead of failure so operators can distinguish work torn
/// down by a fork from work that exhausted retries or crashed.
///
/// # Errors
///
/// Returns [`HarvestError::Database`](crate::error::HarvestError::Database) on
/// update failure.
pub async fn cancel_open_tasks_for_execution(
    conn: &mut AsyncPgConnection,
    exec_id: ExecutionId,
    reason: &str,
) -> HarvestResult<usize> {
    use crate::schema::harvest_task_queue::dsl;

    diesel::update(
        dsl::harvest_task_queue
            .filter(dsl::workflow_exec_id.eq(Some(exec_id.as_uuid())))
            .filter(crate::row_guard::row_guard(
                dsl::state.eq_any(["PENDING", "RUNNING"]),
            )),
    )
    .set((
        dsl::state.eq("CANCELLED"),
        dsl::worker_id.eq(None::<String>),
        dsl::error.eq(Some(reason.to_string())),
        dsl::heartbeat_details.eq(None::<serde_json::Value>),
        dsl::completed_at.eq(Some(Timestamp::now()).to_diesel()),
    ))
    .execute(conn)
    .await
    .map_err(crate::error::database_error)
}

/// Atomically cancel a single activity task row by its `activity_id`, iff it
/// is still open (`PENDING`/`RUNNING`) — the loser-cancellation primitive for
/// `ctx.race()` (issue #600).
///
/// A loser that a recorded fork holds is already `CANCELLED` with the hold
/// mark of issue #2000. It counts as open here.
///
/// Returns `Some((activity_name, queue_name))` if a still-open row moved to
/// `CANCELLED`. The caller should then record a synthetic terminal event for
/// it, so replay never sees it as in-progress again. The caller can use the
/// returned name and queue to record activity-outcome metrics.
///
/// Returns `None` if the row was already terminal, because a genuine
/// completion raced the cancellation. The caller must **not** record a
/// synthetic terminal then. A real one already exists, or the in-flight
/// completion write is about to append it.
///
/// # Errors
///
/// Returns [`HarvestError::Database`](crate::error::HarvestError::Database) on
/// update failure.
pub async fn cancel_activity_task(
    conn: &mut AsyncPgConnection,
    activity_id: crate::types::ActivityExecId,
) -> HarvestResult<Option<(String, String)>> {
    cancel_activity_task_with_reason(
        conn,
        activity_id,
        crate::context::LoserCancelReason::RaceLoser.message(),
    )
    .await
}

/// [`cancel_activity_task`] that stores `reason` as the row's error
/// (issue #1984). A cancellation scope names itself here.
///
/// # Errors
///
/// Returns [`HarvestError::Database`](crate::error::HarvestError::Database) on
/// update failure.
pub async fn cancel_activity_task_with_reason(
    conn: &mut AsyncPgConnection,
    activity_id: crate::types::ActivityExecId,
    reason: &str,
) -> HarvestResult<Option<(String, String)>> {
    use crate::schema::harvest_task_queue::dsl;

    let cancelled = diesel::update(
        dsl::harvest_task_queue
            .filter(dsl::activity_id.eq(Some(activity_id.as_uuid())))
            .filter(
                dsl::state.eq_any(["PENDING", "RUNNING"]).or(dsl::state
                    .eq("CANCELLED")
                    .and(dsl::error.eq(Some(crate::fork::FORK_HOLD_ERROR)))),
            ),
    )
    .set((
        dsl::state.eq("CANCELLED"),
        dsl::worker_id.eq(None::<String>),
        dsl::error.eq(Some(reason.to_string())),
        dsl::heartbeat_details.eq(None::<serde_json::Value>),
        dsl::completed_at.eq(Some(Timestamp::now()).to_diesel()),
    ))
    .returning((dsl::activity_name, dsl::queue_name))
    .get_result::<(Option<String>, String)>(conn)
    .await
    .optional()
    .map_err(crate::error::database_error)?;

    Ok(cancelled.map(|(name, queue_name)| (name.unwrap_or_default(), queue_name)))
}

/// Delete the still-pending durable timer rows of a run that `timer_ids` names.
///
/// One statement serves every timer, and an empty list sends none. A replay
/// tears down the deadline of each past race again, so a decision of a long
/// run can name hundreds. An id with no pending row is a no-op, as in
/// [`delete_pending_timer`].
///
/// # Errors
///
/// Returns [`HarvestError::Database`](crate::error::HarvestError::Database) on
/// delete failure.
pub async fn delete_pending_timers(
    conn: &mut AsyncPgConnection,
    exec_id: ExecutionId,
    timer_ids: &[&str],
) -> HarvestResult<()> {
    use crate::schema::harvest_timers::dsl;

    if timer_ids.is_empty() {
        return Ok(());
    }
    diesel::delete(
        dsl::harvest_timers
            .filter(dsl::workflow_exec_id.eq(exec_id.as_uuid()))
            .filter(dsl::timer_id.eq_any(timer_ids))
            .filter(dsl::fired.eq(false)),
    )
    .execute(conn)
    .await
    .map_err(crate::error::database_error)?;

    Ok(())
}

/// Delete a single still-pending durable timer row by its `timer_id`.
///
/// The loser-cancellation primitive for a losing timer branch of `ctx.race()`
/// (issue #600). A no-op (returns `Ok(())`) if the timer has already fired
/// (`fired = true`) or does not exist.
///
/// # Errors
///
/// Returns [`HarvestError::Database`](crate::error::HarvestError::Database) on
/// delete failure.
pub async fn delete_pending_timer(
    conn: &mut AsyncPgConnection,
    exec_id: ExecutionId,
    timer_id: &crate::types::TimerId,
) -> HarvestResult<()> {
    use crate::schema::harvest_timers::dsl;

    diesel::delete(
        dsl::harvest_timers
            .filter(dsl::workflow_exec_id.eq(exec_id.as_uuid()))
            .filter(dsl::timer_id.eq(timer_id.as_str()))
            .filter(dsl::fired.eq(false)),
    )
    .execute(conn)
    .await
    .map_err(crate::error::database_error)?;

    Ok(())
}
