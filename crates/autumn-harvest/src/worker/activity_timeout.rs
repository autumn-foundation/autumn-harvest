//! Schedule-to-close deadlines and cancellation of activity tasks.

use super::activity_start::{
    claim_of_task, lock_activity_claim, lock_workflow_execution_row_and_load_history,
};
use super::config::DbPool;
use crate::error::{HarvestError, HarvestResult};
use crate::event::WorkflowEvent;
use crate::models::TaskQueueItem;
use crate::types::{ActivityExecId, ExecutionId};
use crate::{queue, store};
use diesel::{OptionalExtension, QueryDsl};
use diesel_async::{AsyncConnection, AsyncPgConnection, RunQueryDsl};
use std::time::Duration;

/// Polls the task queue row every 500 ms until `claim` is no longer current.
/// The caller then treats the activity as cancelled.
///
/// A lost claim also resolves the future (issue #1789). After an orphan
/// reclaim, the row is `RUNNING` again under a later claim. A state check
/// alone would let the stale attempt run on.
///
/// The loop retries transient DB errors silently. Only a lost claim resolves
/// the future: a state change, a later claim, or a deleted row.
///
/// Test seam for the activity claim-epoch fence (issue #1789). Not a stable
/// API.
#[doc(hidden)]
pub async fn observe_task_cancellation(pool: &DbPool, claim: &queue::TaskClaim) {
    const POLL_INTERVAL: Duration = Duration::from_millis(500);

    loop {
        tokio::time::sleep(POLL_INTERVAL).await;

        let Ok(mut conn) = crate::pool::acquire_within_pool_bound(pool).await else {
            continue;
        };

        if matches!(queue::claim_is_current(&mut conn, claim).await, Ok(false)) {
            return;
        }
    }
}

/// Returns `true` when the cross-retry wall-clock deadline would be exceeded
/// before the next retry attempt could start (issue #378).
///
/// The function is pure, so the claim-time snapshot check and the fresh
/// re-check inside the transaction (issue #609) share one decision rule. The
/// timeout enforcer uses it too (issue #1809). A `None` deadline is never
/// exceeded.
pub fn deadline_would_be_exceeded(
    deadline: Option<jiff::Timestamp>,
    now: jiff::Timestamp,
    retry_delay: jiff::SignedDuration,
) -> bool {
    // A retry past the jiff range is past every deadline that jiff can hold.
    deadline.is_some_and(|d| now.checked_add(retry_delay).map_or(true, |next| next >= d))
}

/// Returns `true` when the cross-retry wall-clock deadline would be exceeded
/// before the next retry attempt could start.
///
/// Used in the retry path to short-circuit requeue and instead emit a
/// `ScheduleToClose` timeout (issue #378). Evaluates the **claim-time task
/// snapshot**. A pause/resume cycle (issue #609) can shift the row's deadline
/// while an attempt is in flight. So a positive answer here is only a
/// candidate. [`record_schedule_to_close_activity_timeout`] re-validates
/// against the fresh row value under the execution row lock before it fails the
/// task terminally.
///
/// Reads Postgres's own clock (issue #1389), not the host's: a fall-through
/// here ends in [`queue::requeue_claimed_task_for_retry`], which stamps `scheduled_at`
/// from that same DB clock. A host-clock decision could pass this gate and
/// still write a `scheduled_at` past `schedule_to_close_at`, stranding the
/// row until a timeout scanner sweeps it. No query when the task carries no
/// deadline — the common case, and [`deadline_would_be_exceeded`] would
/// short-circuit to `false` on it regardless.
///
/// # Errors
///
/// Returns [`crate::error::HarvestError::Database`] on query failure.
pub(super) async fn schedule_to_close_deadline_exceeded(
    conn: &mut AsyncPgConnection,
    task: &TaskQueueItem,
    retry_delay: jiff::SignedDuration,
) -> HarvestResult<bool> {
    let Some(deadline) = task.schedule_to_close_at else {
        return Ok(false);
    };
    let now = queue::db_clock_now(conn).await?;
    Ok(deadline_would_be_exceeded(Some(deadline), now, retry_delay))
}

/// Non-locking read of whether the owning execution is currently `PAUSED`.
///
/// Gates the `schedule_to_close` deadline check of the retry path (issue #609,
/// AC5). A missing execution row reads as not paused.
/// Pause suspends the cross-retry deadline clock. So a failing activity of a
/// paused execution is requeued normally instead of deadline-failed. Resume
/// shifts `schedule_to_close_at` forward by the pause span, and the requeued
/// row is `PENDING`, so the shift covers it. This read is a fast-path
/// optimization only, not the guarantee. A pause that commits after this read
/// is caught by the authoritative re-check in
/// [`record_schedule_to_close_activity_timeout`]. That re-check reads the
/// execution state under the execution row lock, which serializes against
/// `pause_workflow_execution`'s own lock. So the race window this unlocked read
/// leaves open is closed there. Scoped: this extra indexed read runs only when
/// the task carries a deadline *and* that deadline check already failed.
///
/// # Errors
///
/// Returns a database error when the query fails.
pub(super) async fn owning_execution_is_paused(
    conn: &mut AsyncPgConnection,
    exec_id: ExecutionId,
) -> HarvestResult<bool> {
    use crate::schema::harvest_workflow_executions::dsl as exec_dsl;
    let state: Option<String> = exec_dsl::harvest_workflow_executions
        .find(exec_id.as_uuid())
        .select(exec_dsl::state)
        .first::<String>(conn)
        .await
        .optional()
        .map_err(crate::error::database_error)?;
    Ok(state.as_deref() == Some("PAUSED"))
}

/// Outcome of the `schedule_to_close` deadline enforcement on the retry path
/// (issue #609).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum ScheduleToCloseTimeoutOutcome {
    /// The timeout was recorded — or the task was concurrently resolved by
    /// another writer — so the caller must not requeue.
    Handled,
    /// A later claim holds the row (issue #1789), so this claim wrote nothing.
    /// The caller reports a lost lease and must not requeue. The attempt has
    /// no outcome of its own to report (issues #1809, #1815).
    ClaimLost,
    /// The row-current deadline is no longer exceeded (issue #609, AC5). A
    /// pause/resume cycle that completed while this attempt was in flight
    /// shifted `schedule_to_close_at` forward by the pause span. The claim-time
    /// snapshot is stale; the caller must fall through to a normal retry
    /// requeue instead of failing the task terminally.
    DeadlineShifted,
    /// The owning execution is `PAUSED` as observed under the execution row
    /// lock (issue #609). A pause committed after the caller's non-locking
    /// [`owning_execution_is_paused`] fast path read. Pause suspends the
    /// `schedule_to_close` clock, so the caller must fall through to a normal
    /// retry requeue. The claim gate freezes the requeued `PENDING` row, and
    /// resume shifts its deadline forward by the pause span.
    ExecutionPaused,
}

/// Pure decision rule for the re-check
/// [`record_schedule_to_close_activity_timeout`] performs under the execution
/// row lock (issue #609). `Some(outcome)` means bail
/// out without mutating anything; `None` means the deadline enforcement
/// proceeds (append `ActivityTimedOut { ScheduleToClose }` + fail the task).
///
/// Ordering matters. A concurrently-resolved task row wins over everything: the
/// caller must never requeue it. Then a `PAUSED` owning execution wins over the
/// deadline arithmetic. Pause suspends the clock even when the row-current
/// deadline is already exceeded, and the resume-time shift will push it
/// forward. Then the fresh-deadline check catches a stale claim-time snapshot
/// after a completed pause/resume cycle.
pub(super) fn schedule_to_close_recheck_outcome(
    execution_state: &str,
    task_row: Option<&(String, Option<jiff::Timestamp>)>,
    now: jiff::Timestamp,
    retry_delay: jiff::SignedDuration,
) -> Option<ScheduleToCloseTimeoutOutcome> {
    let Some((task_state, fresh_deadline)) = task_row else {
        return Some(ScheduleToCloseTimeoutOutcome::Handled);
    };
    if task_state != "RUNNING" {
        return Some(ScheduleToCloseTimeoutOutcome::Handled);
    }
    if execution_state == "PAUSED" {
        return Some(ScheduleToCloseTimeoutOutcome::ExecutionPaused);
    }
    if !deadline_would_be_exceeded(*fresh_deadline, now, retry_delay) {
        return Some(ScheduleToCloseTimeoutOutcome::DeadlineShifted);
    }
    None
}

/// Locked (`FOR UPDATE`) read of a task row's current state and
/// `schedule_to_close_at`.
///
/// The retry path's deadline decision then uses the row-current value, not the
/// claim-time snapshot.
async fn task_state_and_deadline_for_update(
    conn: &mut AsyncPgConnection,
    task_id: uuid::Uuid,
) -> HarvestResult<Option<(String, Option<jiff::Timestamp>)>> {
    use crate::schema::harvest_task_queue::dsl;

    dsl::harvest_task_queue
        .find(task_id)
        .for_update()
        .select((dsl::state, dsl::schedule_to_close_at))
        .first::<(String, Option<crate::time::sql::SqlTimestamp>)>(conn)
        .await
        .optional()
        .map(|row| {
            row.map(|(state, deadline)| {
                (state, deadline.map(crate::time::sql::SqlTimestamp::to_jiff))
            })
        })
        .map_err(crate::error::database_error)
}

/// Append `ActivityTimedOut { ScheduleToClose }` and fail the task row.
///
/// Called from the retry path when the cross-retry wall-clock deadline
/// (`schedule_to_close_at`) of the **claim-time snapshot** would be exceeded
/// before the next attempt starts.
///
/// The snapshot can be stale (issue #609). Pause added the first post-enqueue
/// mutator of `schedule_to_close_at`: `resume_workflow_execution` shifts it
/// forward by the pause span. Take an attempt claimed before (or during) a
/// pause that fails after the matching resume. It would otherwise be
/// deadline-failed against the pre-shift value. That charges paused wall-clock
/// to the activity budget, the exact outcome AC5 exists to prevent. So this
/// function re-reads the row's current deadline **inside** its transaction. The
/// transaction takes the execution row lock via
/// [`lock_workflow_execution_row_and_load_history`].
/// `resume_workflow_execution` holds the same lock while it shifts. So the read
/// observes either the pre- or post-shift value, never a torn one. When the
/// fresh deadline is no longer exceeded, it returns
/// [`ScheduleToCloseTimeoutOutcome::DeadlineShifted`] without mutating
/// anything.
///
/// The caller's `owning_execution_is_paused` gate is likewise a non-locking
/// read taken *before* this transaction opens (issue #609). A pause committing
/// in the gap is observed here as a now-`PAUSED` execution whose deadline is
/// genuinely exceeded. Deadline-failing it mid-pause would violate the
/// pause-suspends-the-clock contract. So the locked execution row is re-checked
/// for `PAUSED`; it is free, because the lock helper loads it anyway. The
/// function then returns [`ScheduleToCloseTimeoutOutcome::ExecutionPaused`]
/// without mutating anything, so the caller requeues normally. The whole decision is the pure
/// [`schedule_to_close_recheck_outcome`].
///
/// # Errors
///
/// Returns [`HarvestError::NotFound`] when `task` holds no claim, or when the
/// fail write finds the claim lost. Returns the error of
/// [`lock_workflow_execution_row_and_load_history`] when the lock or the
/// history load fails, and a database error when a query fails.
pub(super) async fn record_schedule_to_close_activity_timeout(
    conn: &mut AsyncPgConnection,
    task: &TaskQueueItem,
    exec_id: ExecutionId,
    activity_id: ActivityExecId,
    retry_delay: jiff::SignedDuration,
    // Issue #1243: the configured payload-codec registry, so this write
    // encodes under the same codecs replay decodes with.
    codecs: &crate::payload_codec::PayloadCodecs,
) -> HarvestResult<ScheduleToCloseTimeoutOutcome> {
    let error = HarvestError::Timeout {
        timeout_type: crate::error::TimeoutType::ScheduleToClose,
        task_name: task
            .activity_name
            .clone()
            .unwrap_or_else(|| task.task_type.clone()),
    }
    .to_string();

    Box::pin(
        conn.transaction::<ScheduleToCloseTimeoutOutcome, HarvestError, _>(async |conn| {
            let error = error.clone();
            let (execution, history) =
                lock_workflow_execution_row_and_load_history(conn, exec_id, codecs).await?;
            // A stale owner must not time out a later claim (issue #1789).
            if lock_activity_claim(conn, task).await? != queue::ClaimLock::Held {
                return Ok(ScheduleToCloseTimeoutOutcome::ClaimLost);
            }
            let task_row = task_state_and_deadline_for_update(conn, task.id).await?;
            // Authoritative re-check under the execution row lock. Bail without
            // mutation when the task was concurrently resolved, or the owning
            // execution was paused after the caller's non-locking fast-path
            // read. Also bail when a concurrent resume shifted the deadline
            // into the future, so this attempt still has budget.
            //
            // `db_clock_now`, not the host clock (issue #1389): a
            // `DeadlineShifted` verdict here falls through to
            // `queue::requeue_claimed_task_for_retry`, which stamps `scheduled_at` from
            // Postgres's own clock. This transaction has already done other
            // work above, so a plain `NOW()` query would also be wrong here.
            // `db_clock_now` reads `clock_timestamp()` for exactly that
            // reason.
            let now = queue::db_clock_now(conn).await?;
            if let Some(outcome) = schedule_to_close_recheck_outcome(
                &execution.state,
                task_row.as_ref(),
                now,
                retry_delay,
            ) {
                return Ok(outcome);
            }
            let timeout_event = WorkflowEvent::ActivityTimedOut {
                activity_id,
                timeout_type: crate::error::TimeoutType::ScheduleToClose,
            };
            store::append_events_with_codecs(
                conn,
                exec_id,
                &[timeout_event],
                history.next_event_id,
                codecs,
            )
            .await?;
            queue::fail_claimed_task(conn, &claim_of_task(task)?, &error)
                .await?
                .require_applied(task.id)?;
            queue::wake_workflow_task(conn, exec_id).await?;
            Ok(ScheduleToCloseTimeoutOutcome::Handled)
        }),
    )
    .await
}

/// Warn when write ledger entries were staged during a transactional
/// commit (issue #3073). `record_write` refuses an entry after the commit,
/// so only an entry that raced the commit reaches here. It has no row.
pub(super) fn warn_writes_after_commit(activity_name: &str, dropped: usize) {
    if dropped > 0 {
        tracing::warn!(
            activity = activity_name,
            dropped,
            "write ledger entries staged during the run_transactional commit are not in the \
             ledger; stage them before the commit"
        );
    }
}

/// Log the LLM calls an activity recorded after its transactional commit.
///
/// The commit already wrote the completion, so the engine drops these calls
/// (issue #1996).
pub(super) fn warn_llm_calls_after_commit(activity_name: &str, dropped: usize) {
    if dropped > 0 {
        tracing::warn!(
            activity = activity_name,
            dropped,
            "LLM calls recorded after run_transactional committed are not in the ledger; \
             record them before the commit"
        );
    }
}
