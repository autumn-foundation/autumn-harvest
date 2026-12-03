//! Enforcement of external task timeouts.

use super::classify::TimeoutReason;
use super::locks::external_task_timeout_still_due;
use super::locks::pause_suppresses_timeout_enforcement;
use crate::error::HarvestError;
use crate::error::HarvestResult;
use crate::error::TimeoutType;
use crate::event::WorkflowEvent;
use crate::models::ExternalTask;
use crate::queue;
use crate::schema::harvest_external_tasks;
use crate::schema::harvest_workflow_executions;
use crate::store;
use crate::types::ActivityExecId;
use crate::types::ExecutionId;
use diesel::ExpressionMethods;
use diesel::OptionalExtension;
use diesel::QueryDsl;
use diesel::SelectableHelper;
use diesel_async::AsyncConnection;
use diesel_async::AsyncPgConnection;
use diesel_async::RunQueryDsl;
use jiff::Timestamp;
use jiff_diesel::ToDiesel;

/// Enforce schedule-to-close timeouts for pending external activity tasks.
///
/// Scans `harvest_external_tasks` for rows that are still `PENDING` but whose
/// `schedule_to_close_at` has elapsed.  For each expired row the function:
///
/// 1. Marks the row `TIMED_OUT`.
/// 2. Appends `ActivityTimedOut { timeout_type: ScheduleToClose }` to the
///    owning workflow's event history.
/// 3. Wakes the parked workflow task so it can process the timeout.
///
/// Returns the number of external tasks that were timed out.
///
/// Pause suspends this deadline clock too (issue #609). External tasks whose
/// owning execution is `PAUSED` are excluded, like the task-queue
/// `ScheduleToClose` treatment. This scan enforces *only* the
/// `schedule_to_close_at` wall-clock deadline. External tasks have no
/// heartbeat or start-to-close reason that would argue for pause-blind
/// enforcement. So a blanket `PAUSED` exclusion is correct here. On resume,
/// `resume_workflow_execution` shifts `schedule_to_close_at` forward by the
/// clamped pause span for the still-`PENDING` external tasks of the execution
/// ([`crate::execution::shift_external_schedule_to_close_on_resume_query`]).
/// So paused wall-clock is never charged against the external deadline.
///
/// The scan filter above is a non-locking snapshot only. It does not serialize
/// with `pause_workflow_execution`, which locks only the execution row. A pause
/// that commits after the scan must still not be enforced (issue #609).
///
/// The guarantee is the per-task transaction below. It locks the external-task
/// row, then the execution row `FOR UPDATE`, and re-checks `PAUSED` under that
/// execution lock. When the pause won the race, it skips the task entirely
/// (left `PENDING`, no event). So the state flip and the event append always
/// happen under the same lock the pause path holds. The lock *order* is task
/// row first, execution row second. That matches the external-task completion
/// paths. See the lock-ordering convention comment inside the transaction
/// (issue #609).
///
/// # Errors
///
/// Returns the first database or persistence error encountered.
pub async fn enforce_external_task_timeouts(conn: &mut AsyncPgConnection) -> HarvestResult<usize> {
    let expired: Vec<ExternalTask> = harvest_external_tasks::table
        .filter(harvest_external_tasks::state.eq("PENDING"))
        .filter(harvest_external_tasks::schedule_to_close_at.lt(Timestamp::now().to_diesel()))
        .filter(diesel::dsl::not(diesel::dsl::exists(
            harvest_workflow_executions::table
                .filter(
                    harvest_workflow_executions::id.eq(harvest_external_tasks::workflow_exec_id),
                )
                .filter(harvest_workflow_executions::state.eq("PAUSED")),
        )))
        .select(ExternalTask::as_select())
        .load(conn)
        .await
        .map_err(crate::error::database_error)?;

    let mut count = 0usize;

    for task in &expired {
        let exec_id = ExecutionId::from_uuid(task.workflow_exec_id);
        let exec_uuid = task.workflow_exec_id;
        let activity_id = ActivityExecId::from_uuid(task.activity_id);
        let task_id = task.id;

        let timeout_event = WorkflowEvent::ActivityTimedOut {
            activity_id,
            timeout_type: TimeoutType::ScheduleToClose,
        };

        // `wake_workflow_task` below raises a dispatch hint (issue #1429).
        // This scanner claims one row per loop iteration, the same shape as
        // the three outbox sweeps `buffered_settled_in_background` already
        // covers. An inline `buffered_settled` awaits the dispatch
        // channel's publish call after every commit. That can cost up to
        // `DISPATCH_CALL_TIMEOUT` per row when the channel is slow (issue
        // #1429). Postgres already committed by then.
        // Reconciliation is the durability fallback regardless, so
        // `buffered_settled_in_background` hands the hint to the existing
        // non-blocking background publisher instead of awaiting it inline.
        let result = crate::dispatch::buffered_settled_in_background(Box::pin(
            conn.transaction::<bool, HarvestError, _>(async |conn| {
                // Per-table lock-ordering convention (issue #609):
                //
                //   harvest_external_tasks: task row → execution row
                //   harvest_task_queue:     execution row → task row
                //
                // The external-task completion paths in `external_task.rs`
                // (`complete_externally`/`fail_externally`/`extend_deadline`)
                // lock the task row first via `lock_task`. They then lock the
                // execution row inside `store::append_single_event`. So this
                // scanner MUST lock the task row first too. An earlier
                // revision took the execution row lock first. That was an
                // ABBA inversion against a concurrent completion. Postgres
                // detects the deadlock and aborts one of the two
                // transactions, so valid external-completion callers see
                // spurious errors.
                //
                // The task-queue enforcers (`enforce_activity_timeout`,
                // `worker::record_schedule_to_close_activity_timeout`) use
                // the *opposite*, execution-first order for
                // `harvest_task_queue` rows. That is safe because no
                // task-queue writer locks the task row and then the
                // execution row. For example, `queue::requeue_for_retry`
                // touches only the task row. One external-task writer must
                // run execution-first: the pause-span shift of resume,
                // `execution::shift_external_schedule_to_close_on_resume_query`.
                // It runs inside the execution-locked resume transaction. It
                // uses `FOR UPDATE SKIP LOCKED`, so it never waits on a task
                // row and cannot join a lock cycle.
                //
                // The locked re-read below replaces trust in the scan
                // snapshot. Older code re-verified the snapshot with filters
                // on the claiming UPDATE.
                let locked_row: Option<(String, crate::time::sql::SqlTimestamp)> =
                    harvest_external_tasks::table
                        .find(task_id)
                        .for_update()
                        .select((
                            harvest_external_tasks::state,
                            harvest_external_tasks::schedule_to_close_at,
                        ))
                        .first(conn)
                        .await
                        .optional()
                        .map_err(crate::error::database_error)?;
                let Some((task_state, deadline)) =
                    locked_row.map(|(task_state, deadline)| (task_state, deadline.to_jiff()))
                else {
                    // Row vanished after the scan (e.g. retention
                    // cascade-deleted the owning execution): skip.
                    return Ok(false);
                };
                // Guard against two races the scan snapshot cannot see:
                // 1. A complete/fail landed after the scan → state != PENDING.
                // 2. A heartbeat or the pause-span shift of a resume (issue
                //    #609) extended the deadline after the scan →
                //    schedule_to_close_at is now in the future.
                // Either way: skip — no flip, no event, not counted.
                if !external_task_timeout_still_due(&task_state, deadline, Timestamp::now()) {
                    return Ok(false);
                }

                // THEN the execution row lock. That is the same lock that
                // `pause_workflow_execution`/`resume_workflow_execution`
                // hold. So the PAUSED re-check, the external-task state flip,
                // and the event append below all serialize with the pause
                // path (issue #609). The task-first
                // reordering does not change the pause-suppression guarantee. A
                // vanished execution row (None) proceeds and surfaces as
                // `append_single_event`'s NotFound, matching the pre-existing
                // behaviour.
                let execution_state: Option<String> = harvest_workflow_executions::table
                    .find(exec_uuid)
                    .for_update()
                    .select(harvest_workflow_executions::state)
                    .first(conn)
                    .await
                    .optional()
                    .map_err(crate::error::database_error)?;
                if execution_state.as_deref().is_some_and(|state| {
                    pause_suppresses_timeout_enforcement(
                        &TimeoutReason::ScheduleToClose,
                        state,
                        None,
                        Timestamp::now(),
                    )
                }) {
                    // Pause won the race: leave the row PENDING and
                    // untouched — the resume-time deadline shift covers it.
                    return Ok(false);
                }

                // The task row is locked and verified above, so a plain
                // flip suffices — no re-filters needed.
                diesel::update(harvest_external_tasks::table.find(task_id))
                    .set((
                        harvest_external_tasks::state.eq("TIMED_OUT"),
                        harvest_external_tasks::updated_at.eq(Timestamp::now().to_diesel()),
                    ))
                    .execute(conn)
                    .await
                    .map_err(crate::error::database_error)?;

                store::append_single_event(conn, exec_id, timeout_event).await?;
                queue::wake_workflow_task(conn, exec_id).await?;
                Ok(true)
            }),
        ))
        .await;

        match result {
            Ok(true) => count += 1,
            Ok(false) => {}
            Err(error) => {
                tracing::error!(
                    task_id = %task.id,
                    exec_id = %exec_id,
                    error = %error,
                    "failed to enforce external task schedule-to-close timeout"
                );
                return Err(error);
            }
        }
    }

    Ok(count)
}
