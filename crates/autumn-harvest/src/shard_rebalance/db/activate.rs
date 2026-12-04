//! Phase 4: activate the target.

use diesel::sql_types::{Jsonb, Uuid as SqlUuid};
use diesel_async::{AsyncConnection, AsyncPgConnection, RunQueryDsl};

use serde_json::Value;

use crate::error::{HarvestError, HarvestResult, database_error};
use crate::types::{ExecutionId, ShardId};

use super::discard::SIGNAL_REPEND_SQL;
use super::migrate::{MigrationDriver, MigrationOutcome, record_migration_audit};
use super::observe::OptionalRow;
use super::resolve::{ActivationRow, TargetInputRow};
use super::stage::{insert_stream_chunk_pages, read_stream_chunk_pages};

// ── Phase 4: activate the target ─────────────────────────────────────────

/// Make the target copy claimable. Idempotent, and safe to re-run after any
/// crash. The durable `COMMITTED` record on the source drives it entirely,
/// and the source is already sealed by then.
///
/// Up to four things happen in one target-shard transaction:
///
/// 1. `MIGRATING → RUNNING`.
/// 2. Any vacate marker this migration's own staging left on an unrelated
///    row is finalized (cleared), by that row's `staging_vacated_by` link.
///    Unconditional: safe on every call, including one where step 1 is a
///    no-op.
/// 3. The parked workflow task row captured at stage time is restored.
/// 4. A signal may have arrived between the cutover and now, forwarded to
///    the target through the sealed source. Then the restored task is
///    re-pended `PENDING` at `NOW()`. So the wake is delivered, and does not
///    wait for a timer that may be days out. This closes the "never lost"
///    half of the wake contract on the post-cutover side.
///
/// Steps 3 and 4 are gated on step 1 actually matching a row. An operator
/// can force-terminate the staged copy during the supported
/// `COMMITTED`-before-activation window (issue #1596). Step 1 can then
/// legitimately match zero rows against an already-`TERMINATED` row.
/// Restoring a `PENDING` task in that case would undo termination's own
/// attempt to fail every open task for the execution. `claim_task_query`
/// does not require the owning execution to be `RUNNING`, so a resurrected
/// task could then be claimed and dispatched against a terminated run.
///
/// Step 2 has no such gate (issue #1596 review, finding 2, hardened by
/// `comment_id` 4055454415 and `comment_id` 4055601106). The migration
/// concludes as `DONE` right after this transaction regardless of step
/// 1's outcome. `DONE` is terminal, so no future abort can restore a
/// marker left unfinalized here.
///
/// Returns `true` when this call moved the record to `DONE`, and `false`
/// when another driver settled it first (issue #1839).
///
/// # Errors
///
/// [`HarvestError::Database`] on failure.
pub async fn activate_target(
    source: &mut AsyncPgConnection,
    target: &mut AsyncPgConnection,
    exec_id: ExecutionId,
) -> HarvestResult<bool> {
    activate_target_inner(source, target, exec_id, None).await
}

/// How a resume step settles its record (issue #1839).
pub(super) struct Settle<'a> {
    pub(super) driver: MigrationDriver<'a>,
    pub(super) source_shard: ShardId,
    pub(super) target_shard: ShardId,
    /// The outcome that the audit row records.
    pub(super) outcome: &'a MigrationOutcome,
}

/// [`activate_target`] for a resume step (issue #1839).
///
/// The `DONE` update and the audit row commit in one source transaction.
/// So a settled record always has its audit row, and a failed audit
/// leaves the record `COMMITTED` for the next try. For the scanner, the
/// DR fence check runs inside each writing transaction, so its lock
/// holds until the write commits.
pub(super) async fn activate_target_and_settle(
    source: &mut AsyncPgConnection,
    target: &mut AsyncPgConnection,
    exec_id: ExecutionId,
    settle: &Settle<'_>,
) -> HarvestResult<bool> {
    activate_target_inner(source, target, exec_id, Some(settle)).await
}

#[allow(clippy::too_many_lines)] // One target transaction. The task and
// signal steps need `activated > 0`: splitting it would scatter that gate.
async fn activate_target_inner(
    source: &mut AsyncPgConnection,
    target: &mut AsyncPgConnection,
    exec_id: ExecutionId,
    settle: Option<&Settle<'_>>,
) -> HarvestResult<bool> {
    // Only an unattended writer checks the DR fence. An operator command
    // does not need it.
    let fenced = settle.is_some_and(|s| matches!(s.driver, MigrationDriver::Scanner))
        && crate::replication::FenceRegistry::is_enabled();
    // `staged_task`, captured verbatim at stage time and restored here.
    let staged: ActivationRow = diesel::sql_query(
        "SELECT staged_task AS payload FROM harvest_shard_migrations \
          WHERE execution_id = $1",
    )
    .bind::<SqlUuid, _>(exec_id.as_uuid())
    .get_result(source)
    .await
    .optional_row()?
    .ok_or_else(|| {
        HarvestError::Config(format!(
            "cannot activate {exec_id} on the target: no migration record exists \
             on the source shard"
        ))
    })?;
    let staged_task: Option<Value> = staged.payload;

    // Durable stream chunks stored after the copy (issue #1974). A
    // decision between verification and cutover can store chunks and park
    // with no new event, so the history guard does not see it. The source
    // is sealed now and gets no more chunks. Copy all of them: a re-run
    // can fill an offset below the target's highest one, so a high-water
    // mark is not enough. `ON CONFLICT DO NOTHING` keeps the staged copies.
    let late_chunk_pages = read_stream_chunk_pages(source, exec_id, -1).await?;

    Box::pin(target.transaction::<(), HarvestError, _>(async |conn| {
        if fenced && let Some(settle) = settle {
            crate::replication::assert_fence(conn, settle.target_shard).await?;
        }
        let staged_task = staged_task.clone();
        {
            // `migrated_from_shards` is NOT touched here. `stage_copy`
            // already stamped this row's new hop into the array, in the
            // same statement that created the `MIGRATING` copy. The
            // history is complete from the moment the row exists,
            // including for a copy force-terminated before this
            // activation ever runs. Appending again here would double
            // the entry on every ordinary migration instead of only
            // closing that gap.
            //
            // `migrated_to_shard`/`migrated_at` are CLEARED here. They are
            // normally already NULL. On a reverse migration, though, the
            // staged copy deliberately carried the target shard's own old
            // seal forward, so ids kept resolving during staging. If it
            // stays set on a now-live row, the run forwards to the shard it
            // just came from. That is a cycle. `read_forward` matches on the
            // pointer, not the state, so the live row's state would not
            // save it.
            let activated = diesel::sql_query(
                "UPDATE harvest_workflow_executions \
                    SET state = 'RUNNING', \
                        migrated_to_shard = NULL, \
                        migrated_at = NULL \
                  WHERE id = $1 AND state = 'MIGRATING'",
            )
            .bind::<SqlUuid, _>(exec_id.as_uuid())
            .execute(&mut *conn)
            .await
            .map_err(database_error)?;

            // Staging can have vacated an unrelated same-key row to free
            // the target's active-uniqueness slot for this copy (issue
            // #1317 review, P1). Activation is the point of no return
            // for that seal either way, whether it succeeds or is a
            // no-op over an already-`RUNNING` or force-terminated row.
            // The migration concludes as `DONE` right after this
            // transaction regardless. `DONE` is terminal, so no future
            // abort can restore the marker. Drop it here rather than
            // carry it forever.
            //
            // Matched by `staging_vacated_by` (issue #1596 review,
            // comment_id 4055454415, hardened by comment_id
            // 4055601106), not by business-key uniqueness. A
            // business-key match cannot tell this migration's own
            // marker apart from one a DIFFERENT migration leaves under
            // the same key. This call can also be retried arbitrarily
            // many times, including after a target-side crash between
            // the `RUNNING` transition and the source-side `DONE`
            // write. `staging_vacated_by` was set in the SAME statement
            // `stage_copy` used to vacate the row. It names that row
            // precisely, with no inference and no retry race, so this
            // is safe to run unconditionally on every call.
            diesel::sql_query(
                "UPDATE harvest_workflow_executions \
                    SET staging_vacated_state = NULL, staging_vacated_by = NULL \
                  WHERE staging_vacated_by = $1 AND staging_vacated_state IS NOT NULL",
            )
            .bind::<SqlUuid, _>(exec_id.as_uuid())
            .execute(&mut *conn)
            .await
            .map_err(database_error)?;

            // Late chunks are not gated on `activated` (issue #2128). An
            // operator can terminate the staged copy before activation.
            // A terminated copy is not erased, and its durable stream
            // reader must still see every chunk. Erasure locks the same
            // row (`load_erase_gate_row`), so this lock waits for an
            // erasure in flight. The check then reads the committed
            // input, so activation never restores erased output. A
            // missing row, or a `MIGRATED` seal that an aborted
            // migration restored, gets no copy.
            let target_input: Option<TargetInputRow> = diesel::sql_query(
                "SELECT input FROM harvest_workflow_executions \
                  WHERE id = $1 AND state <> 'MIGRATED' FOR UPDATE",
            )
            .bind::<SqlUuid, _>(exec_id.as_uuid())
            .get_result(&mut *conn)
            .await
            .optional_row()?;
            if target_input.is_some_and(|row| !crate::erase::execution_input_is_erased(&row.input))
            {
                insert_stream_chunk_pages(&mut *conn, &late_chunk_pages).await?;
            }

            // The task restore and signal re-pend below are gated on
            // `activated > 0` (issue #1596 review, finding 1). Termination is an operator override with no
            // state-precondition filter. It can seal this copy
            // `TERMINATED` before activation ever runs. The update
            // above then matches zero rows against an
            // already-terminated target. Restoring the parked task
            // unconditionally would recreate a `PENDING` row for
            // that execution. Termination already tried to fail
            // every open task of it. `claim_task_query` does not
            // require the owning execution to be `RUNNING`. A
            // resurrected task could later be claimed and
            // dispatched against a `TERMINATED` execution. An
            // idempotent retry of a genuinely successful activation
            // already has the task from the original transaction.
            // Gating here never loses legitimate work.
            if activated > 0 {
                // `jsonb_populate_record` over a NULL base turns a missing
                // key into NULL, and the column DEFAULT does not apply.
                // A row staged before a NOT NULL column existed, or by a
                // source shard without it, has no such key. So the
                // statement merges a default under the staged keys first.
                // A future NOT NULL column needs its own default here.
                if let Some(task) = staged_task {
                    diesel::sql_query(
                        "INSERT INTO harvest_task_queue \
                         SELECT * FROM jsonb_populate_record( \
                             NULL::harvest_task_queue, \
                             '{\"new_start\": false}'::jsonb || $1::jsonb) \
                         ON CONFLICT (id) DO NOTHING",
                    )
                    .bind::<Jsonb, _>(&task)
                    .execute(&mut *conn)
                    .await
                    .map_err(database_error)?;
                }

                // A wake that arrived after the cutover is a staged
                // signal row with nothing scheduled to consume it.
                // Re-pend now.
                //
                // Also stamps `created_at` and clears `timer_fires_at`
                // (issue #1402). The restored row's own `created_at`/
                // `timer_fires_at` are whatever they were at stage
                // time. They may still name a durable timer's own
                // deadline, if one armed this row before the
                // migration started. This re-pend hands the row to
                // the signal instead. Without refreshing both,
                // `stall_diagnosis` could later mistake this signal
                // wake for that timer's. That fingerprint is issue
                // #1191's `wake_source_repended_this_row`. Every
                // other repend of a workflow-type row already leaves
                // it.
                diesel::sql_query(SIGNAL_REPEND_SQL)
                    .bind::<SqlUuid, _>(exec_id.as_uuid())
                    .execute(&mut *conn)
                    .await
                    .map_err(database_error)?;
                // Issue #2253: the run arrived on this database. Its
                // owner here wakes, and drops any entry from an earlier
                // stay of the run.
                crate::notify::notify_owner(conn, exec_id.as_uuid(), true).await?;
            }
            Ok(())
        }
    }))
    .await?;

    // `staged_task` carries the parked task row, whose `input` is the run's
    // payload. Once the target holds it, a third copy on the source serves
    // no purpose. Neither `erase.rs` nor the retention janitor knows this
    // table. So the settling UPDATE clears it.
    let settled = Box::pin(source.transaction::<bool, HarvestError, _>(async |conn| {
        if fenced && let Some(settle) = settle {
            crate::replication::assert_fence(conn, settle.source_shard).await?;
        }
        let settled = diesel::sql_query(
            "UPDATE harvest_shard_migrations \
                SET phase = 'DONE', staged_task = NULL, updated_at = NOW() \
              WHERE execution_id = $1 AND phase = 'COMMITTED'",
        )
        .bind::<SqlUuid, _>(exec_id.as_uuid())
        .execute(&mut *conn)
        .await
        .map_err(database_error)?
            > 0;
        if settled && let Some(settle) = settle {
            record_migration_audit(
                conn,
                settle.driver,
                settle.source_shard,
                settle.target_shard,
                settle.outcome,
            )
            .await?;
        }
        Ok(settled)
    }))
    .await?;

    Ok(settled)
}
