//! Detection and collection of stale DAG workflow-schedule rows on a non-owning shard.

use diesel::QueryDsl;
use diesel::{BoolExpressionMethods, ExpressionMethods};
use diesel_async::AsyncPgConnection;
use diesel_async::RunQueryDsl;

use crate::error::HarvestResult;
use crate::policy::WorkflowSchedule;

/// The rows a non-owning shard considers stale for `ws`.
///
/// Single-sourced so the convergence probe and the `DELETE` cannot drift. A
/// probe narrower than the delete leaves stale rows uncollected. A wider one
/// takes the registration lock for a delete that removes nothing.
///
/// `SqlType` is `Nullable<Bool>` because both columns are nullable. Postgres
/// treats a `NULL` predicate as false in a `WHERE` clause. This alias keeps
/// those pre-existing inline semantics.
type StaleDagRowFilter<'a> = Box<
    dyn diesel::BoxableExpression<
            crate::schema::harvest_schedules::table,
            diesel::pg::Pg,
            SqlType = diesel::sql_types::Nullable<diesel::sql_types::Bool>,
        > + 'a,
>;

fn stale_dag_row_filter<'a>(workflow_name: &'a str, dag_name: &'a str) -> StaleDagRowFilter<'a> {
    use crate::schema::harvest_schedules::dsl;

    Box::new(
        dsl::workflow_name
            .eq(workflow_name)
            .or(dsl::workflow_name.is_null())
            .and(dsl::dag_name.eq(dag_name).or(dsl::dag_name.is_null())),
    )
}

/// Does this shard actually hold a stale row for `ws`?
///
/// The convergence probe for the non-owning-shard cleanup path (issue #1157,
/// defect 3). Without it the tick issued an unconditional `DELETE` once per
/// second per DAG on **every** non-owning shard, forever. That is the storm of
/// replica-scaled write statements and table locks on a converged fleet that
/// this change removes.
///
/// # Errors
///
/// Returns [`HarvestError::Database`](crate::error::HarvestError::Database) if the probe cannot be executed.
async fn stale_dag_rows_exist(
    conn: &mut AsyncPgConnection,
    ws: &WorkflowSchedule,
) -> HarvestResult<bool> {
    use crate::schema::harvest_schedules::dsl;

    let Some(dag_name) = ws.dag_name.as_deref() else {
        return Ok(false);
    };

    let stale: i64 = dsl::harvest_schedules
        .filter(stale_dag_row_filter(&ws.workflow_name, dag_name))
        .count()
        .get_result(conn)
        .await
        .map_err(crate::error::database_error)?;
    Ok(stale > 0)
}

/// Drop this shard's stale rows for `ws`. Returns whether a `DELETE` was issued.
///
/// The probe is the write-volume fix (issue #1157, defect 3). A converged
/// shard performs one cheap `SELECT` instead of a `DELETE` statement and its
/// table lock, once per second per DAG, forever.
///
/// **Deliberately *not* behind the fleet-wide registration lock**, unlike its
/// upsert sibling. The asymmetry is load-bearing.
/// The lock stops N replicas issuing N copies of the *same converging write*.
/// Skipping is safe there because the peer holding the lock writes that very
/// row. Here it is not. A peer holds the lock while it reconciles its *own*
/// schedules, so a skip means **nobody** collects the row this tick.
/// `tick_once_sharded` then runs `tick_workflow_schedules` against the same
/// shard in the same pass, and that due query has no target-shard filter. A
/// surviving stale row then claims and fires on the shard that no longer owns
/// the schedule. It duplicates the execution the owning shard creates. So a
/// deferred delete is a correctness bug, and a deferred upsert is not.
///
/// Dropping the lock loses nothing. A duplicate `DELETE` is idempotent. With
/// the probe, a converged shard issues none at all, so the steady-state write
/// volume is zero either way. The only cost: the first tick after a routing
/// change can issue the delete once per replica assigned to the shard. That
/// happens once, not once per second.
///
/// # Errors
///
/// Returns [`HarvestError::Database`] if the probe or the delete fails.
#[doc(hidden)]
pub async fn collect_stale_dag_workflow_schedule(
    conn: &mut AsyncPgConnection,
    ws: &WorkflowSchedule,
) -> HarvestResult<bool> {
    if !stale_dag_rows_exist(conn, ws).await? {
        return Ok(false);
    }
    delete_stale_dag_workflow_schedule(conn, ws).await?;
    Ok(true)
}

async fn delete_stale_dag_workflow_schedule(
    conn: &mut AsyncPgConnection,
    ws: &WorkflowSchedule,
) -> HarvestResult<()> {
    use crate::schema::harvest_schedules::dsl;

    let Some(dag_name) = ws.dag_name.as_deref() else {
        return Ok(());
    };

    diesel::delete(
        dsl::harvest_schedules.filter(stale_dag_row_filter(&ws.workflow_name, dag_name)),
    )
    .execute(conn)
    .await
    .map_err(crate::error::database_error)?;
    Ok(())
}
