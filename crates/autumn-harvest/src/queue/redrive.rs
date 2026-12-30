//! The closed task rows that a dead-letter redrive opens again (issue #3095).

use super::dispatch_hints::PendingHintRow;
use crate::dlq_model::ClosedActivityTask;
use crate::error::HarvestResult;
use crate::types::ActivityExecId;
use crate::types::ExecutionId;
use diesel::ExpressionMethods;
use diesel::PgSortExpressionMethods;
use diesel::QueryDsl;
use diesel_async::AsyncPgConnection;
use diesel_async::RunQueryDsl;
use jiff::Timestamp;
use jiff_diesel::ToDiesel;
use uuid::Uuid;

/// The `FAILED` activity rows of `exec_id`, newest first.
///
/// # Errors
///
/// Returns [`crate::error::HarvestError::Database`] on query failure.
pub async fn closed_activity_tasks(
    conn: &mut AsyncPgConnection,
    exec_id: ExecutionId,
) -> HarvestResult<Vec<ClosedActivityTask>> {
    use crate::schema::harvest_task_queue::dsl;

    let rows: Vec<(Uuid, Option<Uuid>, Option<String>)> = dsl::harvest_task_queue
        .filter(dsl::workflow_exec_id.eq(Some(exec_id.as_uuid())))
        .filter(crate::row_guard::row_guard(dsl::state.eq("FAILED")))
        .filter(dsl::task_type.eq("activity"))
        .order((dsl::completed_at.desc().nulls_last(), dsl::id.asc()))
        .select((dsl::id, dsl::activity_id, dsl::activity_name))
        .load(conn)
        .await
        .map_err(crate::error::database_error)?;
    Ok(rows
        .into_iter()
        .map(|(task_id, activity_id, activity_name)| ClosedActivityTask {
            task_id,
            activity_id: activity_id.map(ActivityExecId::from_uuid),
            activity_name: activity_name.unwrap_or_default(),
        })
        .collect())
}

/// SQL for [`reopen_closed_tasks`]. Binds: `$1` = the run. `$2` = the
/// activity rows. `$3` = whether the workflow row comes back. `$4` = the
/// due time.
///
/// - One workflow row comes back, the last that closed. An older one is the
///   row of an earlier workflow dead letter, and its redrive replaced it.
/// - `attempt` stays. A higher attempt fences a late result of the claim
///   that the seal took away. It also tells the activity that an earlier
///   attempt started.
/// - A session task keeps its pin. The state of the session is on that one
///   worker.
/// - The total deadline moves by the time that the row was closed. No worker
///   could run the task in that time.
///   It ends at the slot or now, the later one. An immediate task has a
///   backdated due time, which would cut the deadline short.
pub const fn reopen_closed_tasks_query() -> &'static str {
    concat!(
        "UPDATE harvest_task_queue AS t \
         SET state = 'PENDING', \
             worker_id = NULL, \
             started_at = NULL, \
             completed_at = NULL, \
             last_heartbeat_at = NULL, \
             error = NULL, \
             wake_requested = FALSE, \
             timer_fires_at = NULL, \
             capability_misses = 0, \
             capability_miss_workers = '{}', \
             activity_name = CASE WHEN t.task_type = 'workflow' THEN NULL \
                 ELSE t.activity_name END, \
             sticky_worker_id = CASE WHEN t.session_id IS NULL THEN NULL \
                 ELSE t.sticky_worker_id END, \
             sticky_until = CASE WHEN t.session_id IS NULL THEN NULL \
                 ELSE t.sticky_until END, \
             schedule_to_close_at = t.schedule_to_close_at + GREATEST( \
                 GREATEST($4, clock_timestamp()) - t.completed_at, INTERVAL '0'), \
             created_at = clock_timestamp(), \
             scheduled_at = $4 \
         WHERE t.workflow_exec_id = $1 AND ",
        crate::row_guard::row_guard_sql!("t.state = 'FAILED'"),
        " AND (t.id = ANY($2) OR ($3 AND t.id = ( \
             SELECT w.id FROM harvest_task_queue w \
              WHERE w.workflow_exec_id = $1 AND w.task_type = 'workflow' AND ",
        crate::row_guard::row_guard_sql!("w.state = 'FAILED'"),
        " ORDER BY w.completed_at DESC NULLS LAST, w.id LIMIT 1))) \
         RETURNING t.id, t.queue_name, t.scheduled_at, t.priority, t.task_type"
    )
}

/// Open the closed rows `activities` of a redriven run again, due at
/// `due`. With `workflow`, open its workflow row too.
///
/// The seal of a failed run closes each open row. A redrive that leaves them
/// closed stalls the run. No wake finds a workflow row. Nothing runs a
/// sibling activity that the workflow still waits for.
///
/// The workflow row runs at once rather than parks. Its replay finds what
/// the run still waits for, and parks again. So a signal or a timer that
/// arrived while the run was `FAILED` is not lost.
///
/// The caller holds the execution row lock, in the transaction of the
/// redrive.
///
/// # Errors
///
/// Returns [`crate::error::HarvestError::Database`] on query failure.
pub async fn reopen_closed_tasks(
    conn: &mut AsyncPgConnection,
    exec_id: ExecutionId,
    activities: &[Uuid],
    workflow: bool,
    due: Timestamp,
) -> HarvestResult<()> {
    if activities.is_empty() && !workflow {
        return Ok(());
    }
    let rows: Vec<PendingHintRow> = diesel::sql_query(reopen_closed_tasks_query())
        .bind::<diesel::sql_types::Uuid, _>(exec_id.as_uuid())
        .bind::<diesel::sql_types::Array<diesel::sql_types::Uuid>, _>(activities)
        .bind::<diesel::sql_types::Bool, _>(workflow)
        .bind::<diesel::sql_types::Timestamptz, _>(due.to_diesel())
        .load(conn)
        .await
        .map_err(crate::error::database_error)?;
    if crate::dispatch::hints_wanted() {
        crate::dispatch::record_hints(rows.iter().map(PendingHintRow::to_hint).collect::<Vec<_>>());
    }
    let mut queues: Vec<String> = rows.into_iter().map(|row| row.queue_name).collect();
    queues.sort();
    queues.dedup();
    crate::notify::notify_workflow_task_woken(conn, None, &queues, Uuid::nil(), exec_id.as_uuid())
        .await?;
    Ok(())
}

/// SQL for [`carry_starts`]. Binds: `$1` = the row. `$2` = the starts.
pub const fn carry_starts_query() -> &'static str {
    concat!(
        "UPDATE harvest_task_queue \
         SET attempt = attempt + $2, max_attempts = max_attempts + $2 \
         WHERE id = $1 AND ",
        crate::row_guard::row_guard_sql!("state = 'PENDING'")
    )
}

/// Count `starts` earlier starts of the activity in the new row `task_id`.
///
/// The worker counts the earlier starts of a row with no activity id from
/// the history. It reads `attempt` alone for a row with an id. So a redrive
/// that writes the id carries the starts, or a guarded write runs twice. The
/// attempt cap moves too, so the row keeps its fresh budget.
///
/// # Errors
///
/// Returns [`crate::error::HarvestError::Database`] on query failure.
pub async fn carry_starts(
    conn: &mut AsyncPgConnection,
    task_id: Uuid,
    starts: i32,
) -> HarvestResult<()> {
    diesel::sql_query(carry_starts_query())
        .bind::<diesel::sql_types::Uuid, _>(task_id)
        .bind::<diesel::sql_types::Integer, _>(starts)
        .execute(conn)
        .await
        .map_err(crate::error::database_error)?;
    Ok(())
}
