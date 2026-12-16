//! Small reads and writes of one task row.

use crate::error::HarvestResult;
use crate::types::Priority;
use diesel::ExpressionMethods;
use diesel::OptionalExtension;
use diesel::QueryDsl;
use diesel_async::AsyncPgConnection;
use diesel_async::RunQueryDsl;
use uuid::Uuid;

/// Update the priority of a pending task via the management API.
///
/// Only tasks in `PENDING` state are eligible; already-running tasks ignore
/// the change (the running attempt keeps its original priority). The next retry
/// attempt will use the new value because it will be re-claimed using the
/// updated row. Terminal tasks (`COMPLETED`, `FAILED`, `CANCELLED`) are not
/// found by this filter and the function returns `false`.
///
/// Returns `true` when the update was applied, `false` when the task was not
/// found in an updatable state (terminal tasks return `false`).
///
/// # Errors
///
/// Returns [`crate::error::HarvestError::Database`] on query failure.
pub async fn update_task_priority(
    conn: &mut AsyncPgConnection,
    task_id: Uuid,
    priority: Priority,
) -> HarvestResult<bool> {
    use crate::schema::harvest_task_queue::dsl;

    let updated = diesel::update(dsl::harvest_task_queue.find(task_id).filter(
        crate::row_guard::row_guard(dsl::state.eq_any(["PENDING", "RUNNING"])),
    ))
    .set(dsl::priority.eq(priority.as_i32()))
    .execute(conn)
    .await
    .map_err(crate::error::database_error)?;

    Ok(updated > 0)
}

/// Returns `true` if a task with the given ID exists in the queue (regardless of state).
///
/// # Errors
///
/// Returns [`crate::error::HarvestError::Database`] on query failure.
pub async fn task_exists(conn: &mut AsyncPgConnection, task_id: Uuid) -> HarvestResult<bool> {
    use crate::schema::harvest_task_queue::dsl;

    let found: Option<Uuid> = dsl::harvest_task_queue
        .filter(dsl::id.eq(task_id))
        .select(dsl::id)
        .first::<Uuid>(conn)
        .await
        .optional()
        .map_err(crate::error::database_error)?;

    Ok(found.is_some())
}

/// Whether a task of `session_id` other than `except_task_id` can still run
/// (issue #2193).
///
/// A task can still run while it is `PENDING` or `RUNNING`. The scan keys on
/// `workflow_exec_id`, because the `session_id` index was dropped: no query
/// could use it. A session belongs to one run, so its member tasks carry the
/// run's id.
///
/// # Errors
///
/// Returns [`crate::error::HarvestError::Database`] on query failure.
pub async fn session_has_other_live_tasks(
    conn: &mut AsyncPgConnection,
    workflow_exec_id: Uuid,
    session_id: Uuid,
    except_task_id: Uuid,
) -> HarvestResult<bool> {
    use crate::schema::harvest_task_queue::dsl;

    diesel::select(diesel::dsl::exists(
        dsl::harvest_task_queue
            .filter(dsl::workflow_exec_id.eq(Some(workflow_exec_id)))
            .filter(dsl::session_id.eq(Some(session_id)))
            .filter(dsl::id.ne(except_task_id))
            .filter(crate::row_guard::row_guard(
                dsl::state.eq_any(["PENDING", "RUNNING"]),
            )),
    ))
    .get_result::<bool>(conn)
    .await
    .map_err(crate::error::database_error)
}
