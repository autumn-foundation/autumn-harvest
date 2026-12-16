//! Discard a staged copy and read an existing seal.

use diesel::sql_types::{Integer, Nullable, Timestamptz, Uuid as SqlUuid};
use diesel_async::{AsyncPgConnection, RunQueryDsl};
use jiff::Timestamp;

use crate::error::{HarvestError, HarvestResult, database_error};
use crate::types::ExecutionId;

use super::observe::OptionalRow;
use super::stage::{StagedKeyRow, TextRow};

/// Undo a staged copy, **restoring** any forwarding seal the target shard
/// held before staging replaced it.
///
/// [`discard_staged_copy`] deletes the row outright, which is right when the
/// target never hosted this run. On a reverse migration (A → B → A) it is
/// not. There the row that staging replaced was A's own seal. Deleting it
/// leaves every id that routes to A resolving nowhere. So a staged row that
/// carries a forwarding pointer returns to `MIGRATED` in place, and is not
/// removed. Its copied history is discarded either way, because the live
/// copy on the other shard is a superset of it.
pub(super) async fn discard_staged_copy_restoring_seal(
    conn: &mut AsyncPgConnection,
    exec_id: ExecutionId,
) -> HarvestResult<()> {
    // Nothing to discard unless staging actually replaced this row
    // (issue #1317). A target that still holds its own pre-existing
    // `MIGRATED` seal, untouched, is not a staged copy. `stage_copy` can
    // fail before its target transaction commits. Deleting the history
    // and the row below would then destroy a real, untouched seal.
    let row: Option<StagedKeyRow> =
        diesel::sql_query("SELECT state FROM harvest_workflow_executions WHERE id = $1")
            .bind::<SqlUuid, _>(exec_id.as_uuid())
            .get_result(&mut *conn)
            .await
            .optional_row()?;
    // The staged-copy cleanup below applies only to a row still
    // standing in `MIGRATING`. A row already gone, or moved on to some
    // other state, has already left the active-uniqueness slot for
    // this business key on its own. `TERMINATED` is one such state: a
    // force-terminate can race this abort before cutover (issue #1596).
    // Neither case owes this function any row cleanup.
    // Both still owe the vacated-row restoration after this `if`. That
    // restoration depends only on the slot being free, not on how it
    // became free.
    if let Some(row) = row
        && row.state == "MIGRATING"
    {
        // The staged events moved the entity state row of the key to this
        // run (issue #2259). Give it back to the run that held it before.
        crate::entity_state::rebuild_without_execution(&mut *conn, exec_id).await?;
        for sql in STAGED_CHILD_DELETES.iter().copied() {
            diesel::sql_query(sql)
                .bind::<SqlUuid, _>(exec_id.as_uuid())
                .execute(&mut *conn)
                .await
                .map_err(database_error)?;
        }
        // A carried pointer is the tell: the staged row stands where
        // a seal stood, so restore the seal instead of removing the
        // row.
        let restored = diesel::sql_query(
            "UPDATE harvest_workflow_executions \
                SET state = 'MIGRATED', completed_at = COALESCE(completed_at, NOW()) \
              WHERE id = $1 AND state = 'MIGRATING' AND migrated_to_shard IS NOT NULL",
        )
        .bind::<SqlUuid, _>(exec_id.as_uuid())
        .execute(&mut *conn)
        .await
        .map_err(database_error)?;
        if restored == 0 {
            // No pointer was carried: this row is a first-time
            // staged copy, not a restored seal. Deleting it is
            // safe. The check above already confirmed the row is
            // `MIGRATING`, so this cannot match a pre-existing
            // `MIGRATED` seal (issue #1317).
            diesel::sql_query(
                "DELETE FROM harvest_workflow_executions \
                  WHERE id = $1 AND state = 'MIGRATING'",
            )
            .bind::<SqlUuid, _>(exec_id.as_uuid())
            .execute(&mut *conn)
            .await
            .map_err(database_error)?;
        }
    }

    // Restore an unrelated same-key row `stage_copy` vacated to make room
    // for this copy (issue #1317). Matched by `staging_vacated_by`, not by
    // business key (issue #1596). `staging_vacated_by` names exactly the
    // row this migration's own staging vacated, set in the same statement
    // as the vacate itself. This match needs no continuous-occupancy
    // argument to be safe.
    //
    // This runs LAST, after the `if let` above resolves the staged row.
    // That row may end up gone, sealed back to `MIGRATED`, deleted
    // outright, or left untouched in some other terminal state
    // (issue #1596). Every one of those outcomes already frees this
    // business key's slot in the active-uniqueness index once. Restoring
    // the vacated row any earlier would briefly hold two active rows for
    // the same key at once. That fails against the very index this whole
    // scheme exists to respect.
    diesel::sql_query(
        "UPDATE harvest_workflow_executions \
          SET state = staging_vacated_state, staging_vacated_state = NULL, \
              staging_vacated_by = NULL \
          WHERE staging_vacated_by = $1 AND staging_vacated_state IS NOT NULL",
    )
    .bind::<SqlUuid, _>(exec_id.as_uuid())
    .execute(&mut *conn)
    .await
    .map_err(database_error)?;

    Ok(())
}

/// Every timer of one execution, fired or not, as one JSON array.
pub const STAGED_TIMERS_SQL: &str = "SELECT COALESCE(jsonb_agg(to_jsonb(t)), '[]'::jsonb) \
     AS payload FROM harvest_timers t WHERE t.workflow_exec_id = $1";

/// Every signal of one execution, consumed or not, as one JSON array.
pub const STAGED_SIGNALS_SQL: &str = "SELECT COALESCE(jsonb_agg(to_jsonb(s)), '[]'::jsonb) \
     AS payload FROM harvest_signals s WHERE s.workflow_exec_id = $1";

/// The parked or timer-pended workflow task of one execution, as JSON.
///
/// The `state` and `worker_id` tests go through `row_guard_sql!`, so the
/// planner reads the row through the workflow task index.
pub const STAGED_TASK_SQL: &str = concat!(
    "SELECT to_jsonb(t) AS payload FROM harvest_task_queue t \
     WHERE t.workflow_exec_id = $1 AND t.task_type = 'workflow' AND ",
    crate::row_guard::row_guard_sql!(
        "(t.state = 'RUNNING' AND t.worker_id IS NULL) \
         OR (t.state = 'PENDING' AND t.scheduled_at > NOW())"
    ),
    " ORDER BY t.scheduled_at LIMIT 1"
);

/// Re-pend the parked workflow task of one execution when it has an
/// unconsumed signal.
pub const SIGNAL_REPEND_SQL: &str = concat!(
    "UPDATE harvest_task_queue t \
        SET state = 'PENDING', scheduled_at = NOW(), \
            created_at = clock_timestamp(), \
            timer_fires_at = NULL, \
            wake_requested = FALSE \
      WHERE t.workflow_exec_id = $1 AND t.task_type = 'workflow' AND ",
    crate::row_guard::row_guard_sql!(
        "t.state IN ('PENDING', 'RUNNING') AND t.worker_id IS NULL AND t.started_at IS NULL"
    ),
    " AND EXISTS (SELECT 1 FROM harvest_signals s \
                  WHERE s.workflow_exec_id = $1 AND NOT s.consumed)"
);

/// Everything a staged copy writes apart from the execution row itself.
pub const STAGED_CHILD_DELETES: &[&str] = &[
    "DELETE FROM harvest_events WHERE workflow_exec_id = $1",
    // The outbox trigger writes these rows when the staged events go in.
    "DELETE FROM harvest_external_outbox_pending WHERE workflow_exec_id = $1",
    "DELETE FROM harvest_timers WHERE workflow_exec_id = $1",
    "DELETE FROM harvest_signals WHERE workflow_exec_id = $1",
    "DELETE FROM harvest_payload_refs WHERE workflow_exec_id = $1",
    "DELETE FROM harvest_workflow_logs WHERE workflow_exec_id = $1",
    "DELETE FROM harvest_llm_ledger WHERE workflow_exec_id = $1",
    "DELETE FROM harvest_stream_chunks WHERE workflow_exec_id = $1",
    "DELETE FROM harvest_task_queue WHERE workflow_exec_id = $1",
];

/// Delete a staged (`MIGRATING`) copy from the target, or verify there is
/// nothing to delete.
///
/// Refuses loudly if the target holds a row for this id in any other
/// state. That is a live execution the copy would clobber, and the only
/// safe answer is to stop.
pub(super) async fn discard_staged_copy(
    conn: &mut AsyncPgConnection,
    exec_id: ExecutionId,
) -> HarvestResult<()> {
    let existing: Option<TextRow> =
        diesel::sql_query("SELECT state AS value FROM harvest_workflow_executions WHERE id = $1")
            .bind::<SqlUuid, _>(exec_id.as_uuid())
            .get_result(conn)
            .await
            .optional_row()?;

    match existing.and_then(|r| r.value).as_deref() {
        None => return Ok(()),
        // Either a staged copy from this or a previous attempt, or a row
        // this execution left behind when it was migrated OFF this shard
        // earlier. Acceptance of the latter makes a drain reversible.
        // Otherwise `--from B --to A` could never undo `--from A --to B`
        // over a large population, because A still holds the sealed row.
        // The fresh copy carries the same history plus everything that
        // happened since, so replacing it loses nothing.
        Some("MIGRATING" | "MIGRATED") => {}
        Some(other) => {
            return Err(HarvestError::AlreadyExists {
                existing_exec_id: exec_id,
                existing_state: format!("already present on the target shard in state {other}"),
            });
        }
    }

    // The staged copy re-projects the key. Until then, the row of the
    // key belongs to the runs that stay (issue #2259).
    crate::entity_state::rebuild_without_execution(conn, exec_id).await?;
    for sql in STAGED_CHILD_DELETES
        .iter()
        .copied()
        .chain(["DELETE FROM harvest_workflow_executions WHERE id = $1 \
           AND state IN ('MIGRATING', 'MIGRATED')"])
    {
        diesel::sql_query(sql)
            .bind::<SqlUuid, _>(exec_id.as_uuid())
            .execute(conn)
            .await
            .map_err(database_error)?;
    }
    Ok(())
}

/// The forwarding pointer a shard is currently holding for `exec_id`, if it
/// holds a sealed row for it at all.
///
/// Read **before** a staging discard on a reverse migration (A → B → A).
/// So the seal can be carried onto the staged copy and restored if the
/// migration aborts. Without it, staging onto A deletes A's `MIGRATED` row.
/// It replaces it with a `MIGRATING` row whose pointer is NULL. Every id
/// that routes to A then stops at an inert copy and does not reach live B.
/// An abort then deletes even that copy. The execution has no row on its
/// origin shard and no pointer anywhere. That is an id that resolves
/// nowhere, the one outcome this design must never produce.
///
/// Matched on the POINTER, not on `state = 'MIGRATED'` (issue #1317). A
/// prior `stage_copy` call can leave A in state `MIGRATING`, still
/// carrying this exact pointer. A resume can re-drive that record if it
/// crashed before its phase advanced past `PENDING`. Gating on `state`
/// missed that row and dropped its pointer on the next staging pass. This
/// is the same class of bug `read_forward`'s pointer-only match avoids.
pub(super) async fn existing_seal(
    conn: &mut AsyncPgConnection,
    exec_id: ExecutionId,
) -> HarvestResult<Option<(i32, Timestamp)>> {
    let row: Option<SealRow> = diesel::sql_query(
        "SELECT migrated_to_shard AS forward, migrated_at FROM harvest_workflow_executions \
          WHERE id = $1 AND migrated_to_shard IS NOT NULL",
    )
    .bind::<SqlUuid, _>(exec_id.as_uuid())
    .get_result(conn)
    .await
    .optional_row()?;
    Ok(row.and_then(|r| match (r.forward, r.migrated_at) {
        (Some(shard), Some(at)) => Some((shard, at)),
        _ => None,
    }))
}

#[derive(diesel::QueryableByName)]
struct SealRow {
    #[diesel(sql_type = Nullable<Integer>)]
    forward: Option<i32>,
    #[diesel(sql_type = Nullable<Timestamptz>)]
    #[diesel(deserialize_as = crate::time::sql::NullableTimestamp)]
    migrated_at: Option<Timestamp>,
}
