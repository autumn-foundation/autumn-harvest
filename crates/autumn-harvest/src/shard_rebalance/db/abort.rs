//! Abort a pre-cutover migration.

use diesel::sql_types::{Text, Uuid as SqlUuid};
use diesel_async::{AsyncConnection, AsyncPgConnection, RunQueryDsl};

use crate::error::{HarvestError, HarvestResult, database_error};
use crate::types::{ExecutionId, ShardId};

use super::discard::discard_staged_copy_restoring_seal;
use super::record::load_migration;
use crate::shard_rebalance::MigrationPhase;

/// Abandon a pre-cutover migration, leaving the source exactly as it was.
///
/// # Errors
///
/// [`HarvestError::Database`] on failure.
pub async fn abort_migration(
    source: &mut AsyncPgConnection,
    target: &mut AsyncPgConnection,
    exec_id: ExecutionId,
    target_shard: ShardId,
    reason: &str,
) -> HarvestResult<()> {
    // Serialize against `commit_cutover` on the execution row it locks. So
    // the claim below and the seal there are mutually exclusive, not merely
    // unlikely to interleave.
    diesel::sql_query("SELECT id FROM harvest_workflow_executions WHERE id = $1 FOR UPDATE")
        .bind::<SqlUuid, _>(exec_id.as_uuid())
        .execute(&mut *source)
        .await
        .map_err(database_error)?;

    // CLAIM the abort atomically, before touching the target.
    //
    // A plain read-then-act would still race. Two operators can
    // legitimately drive the same migration: the runbook tells them to run
    // `rebalance-resume` after an interruption. A concurrent
    // `commit_cutover` could seal the source between the read and the
    // delete. The `MIGRATED` source would then forward to a copy this call
    // has just destroyed. The execution would then exist nowhere.
    //
    // So the phase transition happens FIRST, as a conditional UPDATE that
    // only a pre-cutover row matches. Only the winner may delete. The seal
    // of `commit_cutover` requires the phase to still be `VERIFIED`. So the
    // same row makes the two mutually exclusive.
    let claimed = diesel::sql_query(
        "UPDATE harvest_shard_migrations \
            SET phase = 'ABORTED', abort_reason = $2, staged_task = NULL, \
                updated_at = NOW() \
          WHERE execution_id = $1 \
            AND phase IN ('PENDING', 'COPIED', 'VERIFIED')",
    )
    .bind::<SqlUuid, _>(exec_id.as_uuid())
    .bind::<Text, _>(reason)
    .execute(source)
    .await
    .map_err(database_error)?;

    if claimed == 0 {
        // Either this exact record is already `ABORTED`, or the
        // migration is past its cutover, or there is no record at all.
        // The `ABORTED` case is most likely this call retrying one
        // whose target cleanup failed after a prior attempt's claim
        // committed (issue #1317). Only that case is ours to retry.
        let phase = load_migration(source, exec_id).await?.map(|r| r.phase);
        if phase != Some(MigrationPhase::Aborted) {
            let phase_str = phase.map_or_else(|| "absent".to_string(), |p| p.as_db().to_string());
            return Err(HarvestError::Config(format!(
                "refusing to abort the migration of {exec_id}: its record is in phase \
                 {phase_str}, not a pre-cutover phase this call may claim. Past the \
                 cutover the source is sealed and the target copy is the only live one \
                 — run the resume sweep to finish it instead."
            )));
        }
    }

    // The seal-restoring variant, because a reverse migration's target is a
    // shard this run has lived on before. The row that staging replaced
    // there was that shard's own forwarding seal. Deleting it outright
    // would leave every id routing to it resolving nowhere.
    //
    // Run unconditionally, whether this call just won the claim above or
    // is retrying one an earlier call already won (issue #1317). The
    // claim and this cleanup are two separate commits against two
    // separate databases. A target-cleanup failure (a dropped
    // connection, say) after the claim already committed must not
    // strand the record where no later call can retry it.
    // `discard_staged_copy_restoring_seal` runs in one transaction. It
    // is a no-op once the target is no longer `MIGRATING`. Repeating it
    // here is always safe, not merely safe on the first attempt.
    //
    // Gated behind a fresh lock on this exact `harvest_shard_migrations`
    // row, held open for the target call's whole duration (issue #1317).
    // The claim above can be arbitrarily old by now. It only proves ABORTED
    // was true at its own commit, and a retrying call's read of it is older
    // still. `begin_migration` can reopen this exact record in the gap,
    // running a whole new attempt through staging and cutover before this
    // line runs.
    //
    // `target` is the connection this specific call's caller already
    // resolved, to `target_shard`, before the claim above ever ran. It
    // does not move if the row reopens elsewhere. So the row's CURRENT
    // `target_shard` is what decides whether cleaning up `target` here
    // is still this call's job. Two cases:
    //
    // - The reopened attempt targets `target_shard` too. Cleaning up
    //   here would then hit that new attempt's now-live copy on the
    //   very connection this call holds. That copy is not the
    //   abandoned one this call exists to finish. Deleting or
    //   resealing it would orphan a source seal the new attempt
    //   already committed. That is the exact "sealed source, missing
    //   copy" outcome the claim above exists to prevent. Skip.
    //
    // - The reopened attempt targets a DIFFERENT shard. Its whole
    //   staging and cutover happens on a connection this call never
    //   touches. So `target` here still holds only the original,
    //   abandoned copy. The row no longer references it at all, and
    //   nothing else will ever clean it up. Finish the cleanup.
    //
    // `begin_migration`'s `INSERT ... ON CONFLICT DO UPDATE` needs this
    // same row's lock to perform its update, so it blocks behind this
    // transaction rather than racing it. On a genuine target failure,
    // this transaction rolls back and releases the lock without
    // writing anything. A later retry then finds exactly the state it
    // would have found today.
    Box::pin(source.transaction::<(), HarvestError, _>(async |conn| {
        diesel::sql_query(
            "SELECT execution_id FROM harvest_shard_migrations \
              WHERE execution_id = $1 FOR UPDATE",
        )
        .bind::<SqlUuid, _>(exec_id.as_uuid())
        .execute(&mut *conn)
        .await
        .map_err(database_error)?;

        let record = load_migration(&mut *conn, exec_id).await?;
        let ours_to_finish = record
            .is_some_and(|r| r.phase == MigrationPhase::Aborted || r.target_shard != target_shard);
        if !ours_to_finish {
            return Ok(());
        }

        Box::pin(target.transaction::<(), HarvestError, _>(async |tconn| {
            discard_staged_copy_restoring_seal(&mut *tconn, exec_id).await
        }))
        .await
    }))
    .await
}
