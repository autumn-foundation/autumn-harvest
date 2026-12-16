//! Resume incomplete migrations and stalled cutovers.

use diesel::sql_types::{BigInt, Integer};
use diesel_async::{AsyncConnection, RunQueryDsl};

use crate::error::{HarvestError, HarvestResult, database_error};
use crate::payload_codec::PayloadCodecs;
use crate::shard::ShardedDbPool;
use crate::types::ShardId;

use super::abort::abort_migration;
use super::activate::{Settle, activate_target_and_settle};
use super::cutover::{commit_cutover, cutover_decline_reason};
use super::migrate::{MigrationDriver, MigrationOutcome, record_migration_audit};
use super::observe::OptionalRow;
use super::observe::observe_quiescence;
use super::record::{
    MIGRATION_COLUMNS, MigrationRecord, MigrationRow, load_migration, record_attempt_fenced,
};
use super::stage::stage_copy;
use super::target::{checkout, collapse_forward_chain};
use super::verify::verify_target_copy;
use crate::shard_rebalance::{
    MAX_RESUME_STEPS, MigrationAction, MigrationObservation, assess_quiescence,
    next_migration_action,
};

/// Drive every unsettled migration on one shard to a **settled** phase.
///
/// This is the crash-recovery half of the design. A process that dies at
/// any point leaves a durable row whose phase says what is outstanding.
/// [`next_migration_action`] turns that into the one correct next step.
///
/// Each row is stepped repeatedly until it reaches `Retire` (i.e. `DONE` or
/// `ABORTED`). So **one call finishes the job**. It does not leave a
/// half-migrated run between phases until an operator runs the sweep
/// again. That matters most at the phase an operator is least likely to
/// notice. A crash between the cutover commit and the target's activation
/// leaves the run claimable on *neither* shard. A one-step-per-call sweep
/// would leave it that way. [`MAX_RESUME_STEPS`] bounds the step count. So
/// a row that cannot make progress is left to the next call, not spun on.
///
/// Past the cutover the only action is `ActivateTarget`, which is
/// idempotent, so re-running the whole sweep converges rather than
/// oscillates.
///
/// # Errors
///
/// [`HarvestError::Database`] on query failure. An individual row that
/// cannot be advanced records its error and does not fail the sweep.
pub async fn resume_incomplete_migrations(
    pool: &ShardedDbPool,
    source_shard: ShardId,
    limit: i64,
    actor: &str,
    codecs: &PayloadCodecs,
) -> HarvestResult<Vec<MigrationOutcome>> {
    let unsettled: Vec<MigrationRecord> = {
        let mut source = checkout(pool, source_shard).await?;
        // `attempts ASC` first (issue #1317). A record whose checkout or
        // step keeps failing accumulates attempts, below and in the step
        // failure path further down. It then sinks behind less-tried
        // records on the NEXT sweep. Without this, it would permanently
        // occupy the front of a `created_at`-only queue, starving every
        // healthy record behind it when `limit` is small.
        let rows: Vec<MigrationRow> = diesel::sql_query(format!(
            "SELECT {MIGRATION_COLUMNS} FROM harvest_shard_migrations \
              WHERE phase NOT IN ('DONE', 'ABORTED') \
              ORDER BY attempts ASC, created_at ASC LIMIT $1"
        ))
        .bind::<BigInt, _>(limit)
        .load(&mut *source)
        .await
        .map_err(database_error)?;
        rows.into_iter()
            .map(MigrationRow::into_record)
            .collect::<HarvestResult<Vec<_>>>()?
    };

    let mut outcomes = Vec::new();
    for record in unsettled {
        drive_migration(
            pool,
            record,
            MigrationDriver::Operator(actor),
            codecs,
            &mut outcomes,
        )
        .await?;
    }
    Ok(outcomes)
}

/// Step one migration record until it settles or stops making progress.
///
/// Shared by [`resume_incomplete_migrations`] and
/// [`resume_stalled_cutovers`]. Each outcome goes into `outcomes`. A
/// failed step records an attempt on the row and ends the loop.
///
/// # Errors
///
/// [`HarvestError::Database`] when the attempt, the audit row or the
/// phase re-read fails.
#[allow(clippy::too_many_lines)] // The phase machine's dispatch is one
// exhaustive `match`; extracting arms would hide which step each phase takes.
async fn drive_migration(
    pool: &ShardedDbPool,
    record: MigrationRecord,
    driver: MigrationDriver<'_>,
    codecs: &PayloadCodecs,
    outcomes: &mut Vec<MigrationOutcome>,
) -> HarvestResult<()> {
    let exec_id = record.execution_id;
    // Every scanner write on the source checks the DR fence (issue #1839).
    let source_fence = (matches!(driver, MigrationDriver::Scanner)
        && crate::replication::FenceRegistry::is_enabled())
    .then_some(record.source_shard);
    // A `?` here would exit the whole sweep on one record naming an
    // unavailable or unconfigured shard (issue #1317). That starves
    // every later record behind it, including a settled one whose own
    // target is healthy. Record the failure and move on, the same way
    // an error from a migration STEP is already handled below.
    let checked_out = async {
        let source = checkout(pool, record.source_shard).await?;
        let target = checkout(pool, record.target_shard).await?;
        Ok::<_, HarvestError>((source, target))
    }
    .await;
    let (mut source, mut target) = match checked_out {
        Ok(pair) => pair,
        Err(error) => {
            let reason =
                format!("could not check out a connection to resume this migration: {error}");
            // Best-effort: bumps `attempts`, so the `attempts ASC` order of
            // both sweeps sinks this record behind less-tried ones.
            // `record.source_shard` is usually the same pool already
            // used to read this record's own table. A fresh checkout
            // of it typically succeeds even when the record's TARGET
            // is what is actually unavailable. If this checkout also
            // fails, there is nothing to record to. The record is
            // left for the next sweep as-is.
            if let Ok(mut source) = checkout(pool, record.source_shard).await {
                let _ = record_attempt_fenced(&mut source, exec_id, &reason, source_fence).await;
            }
            outcomes.push(MigrationOutcome::Aborted {
                execution_id: exec_id,
                reason,
            });
            return Ok(());
        }
    };
    let mut phase = record.phase;

    for _ in 0..MAX_RESUME_STEPS {
        // Propagated, never swallowed. `unwrap_or(false)` here would turn a
        // pool blip into "the source is no longer quiescent". The phase
        // machine would then abort a good migration, and record a reason
        // that names a wake that never happened.
        let source_still_quiescent = if phase.is_past_cutover() {
            false
        } else {
            assess_quiescence(&observe_quiescence(&mut source, exec_id).await?).is_eligible()
        };

        let action = next_migration_action(&MigrationObservation {
            phase,
            source_still_quiescent,
        });
        if action == MigrationAction::Retire {
            break;
        }

        // The activation writes its own audit row, in the transaction
        // that settles the record (issue #1839).
        let mut audited = false;
        let stepped: HarvestResult<Option<MigrationOutcome>> = async {
            match action {
                MigrationAction::StageCopy => {
                    stage_copy(&mut source, &mut target, exec_id, record.target_shard).await?;
                    Ok(None)
                }
                MigrationAction::Verify => {
                    verify_target_copy(&mut source, &mut target, exec_id, codecs).await?;
                    Ok(None)
                }
                MigrationAction::Cutover => {
                    if commit_cutover(&mut source, exec_id, record.target_shard).await? {
                        Ok(None)
                    } else {
                        // A declined cutover has to CLEAN UP, not merely
                        // report. Without this the record stays
                        // `VERIFIED`. The target keeps its `MIGRATING`
                        // copy and that shard's uniqueness slot. The loop
                        // exits because the phase did not advance. So the
                        // command says "aborted" while nothing was undone.
                        // A second resume then has to finish the job.
                        let reason = cutover_decline_reason(&mut source, exec_id)
                            .await?
                            .to_string();
                        abort_migration(
                            &mut source,
                            &mut target,
                            exec_id,
                            record.target_shard,
                            &reason,
                        )
                        .await?;
                        Ok(Some(MigrationOutcome::Aborted {
                            execution_id: exec_id,
                            reason,
                        }))
                    }
                }
                MigrationAction::ActivateTarget => {
                    let migrated = MigrationOutcome::Migrated {
                        execution_id: exec_id,
                        fingerprint: record.verified_fingerprint.clone().unwrap_or_default(),
                    };
                    let settle = Settle {
                        driver,
                        source_shard: record.source_shard,
                        target_shard: record.target_shard,
                        outcome: &migrated,
                    };
                    // Another driver can settle the record first. Then
                    // this call did no work and reports no outcome.
                    if !activate_target_and_settle(&mut source, &mut target, exec_id, &settle)
                        .await?
                    {
                        return Ok(None);
                    }
                    audited = true;
                    let fenced = matches!(driver, MigrationDriver::Scanner)
                        && crate::replication::FenceRegistry::is_enabled();
                    collapse_forward_chain(
                        pool,
                        exec_id,
                        record.source_shard,
                        record.target_shard,
                        fenced,
                    )
                    .await;
                    Ok(Some(migrated))
                }
                MigrationAction::Abort => {
                    abort_migration(
                        &mut source,
                        &mut target,
                        exec_id,
                        record.target_shard,
                        "the execution woke up before cutover",
                    )
                    .await?;
                    Ok(Some(MigrationOutcome::Aborted {
                        execution_id: exec_id,
                        reason: "the execution woke up before cutover".to_string(),
                    }))
                }
                MigrationAction::Retire => Ok(None),
            }
        }
        .await;

        match stepped {
            Ok(Some(outcome)) => {
                // The resume path performs real cutovers and activations,
                // so it is audited exactly like the batch path. Otherwise a
                // migration that `rebalance-resume` completes would leave
                // no audit record at all.
                if !audited {
                    record_migration_audit(
                        &mut source,
                        driver,
                        record.source_shard,
                        record.target_shard,
                        &outcome,
                    )
                    .await?;
                }
                outcomes.push(outcome);
            }
            Ok(None) => {}
            Err(error) => {
                let reason = error.to_string();
                record_attempt_fenced(&mut source, exec_id, &reason, source_fence).await?;
                outcomes.push(MigrationOutcome::Aborted {
                    execution_id: exec_id,
                    reason,
                });
                // A failed step leaves the phase where it was; stop rather
                // than re-attempting it in a tight loop. The next sweep
                // picks it up, under the recorded backoff.
                break;
            }
        }

        // Re-read, do not infer. `commit_cutover` can decline (the run
        // woke). `abort_migration` can be a no-op past the cutover. So the
        // stored phase is the only honest source of what happened.
        let Some(next) = load_migration(&mut source, exec_id).await? else {
            break;
        };
        if next.phase == phase {
            // No forward progress — a declined cutover, or a step that
            // could not advance. Leave it for the next sweep.
            break;
        }
        phase = next.phase;
    }
    Ok(())
}

/// Settle the stalled migrations past the cutover on one shard (issue
/// #1839).
///
/// A crash between the cutover and the activation leaves a `COMMITTED`
/// record. The run is then claimable on neither shard. This pass finds
/// such records and activates their targets, as `rebalance-resume` does.
///
/// A record is stalled when its `updated_at` is at least `stall_after`
/// old. The value is raised to at least
/// [`crate::scanner_lease::MIN_REBALANCE_STALL_AFTER`]. The grace period
/// lets a live `harvest shard rebalance` finish its own activation first.
///
/// Records before the cutover are not touched. There the source is still
/// claimable, so no liveness gap exists. A cutover is the operator's
/// decision. A record whose target has no pool in `pool` is not touched
/// either, so a replica that can reach the target settles it.
///
/// Each statement claims one record and sets its `updated_at`. Other
/// passes then skip it for one grace period. So many replicas can run
/// this pass, and one settlement writes one audit row. The claim also
/// spaces out the retries when a target is down. A record that another
/// driver settles first gets no outcome and no audit row.
///
/// When the DR fence is enabled, the claim and the activation each check
/// it first.
///
/// # Errors
///
/// [`HarvestError::Database`] when a claim fails,
/// [`HarvestError::ShardUnavailable`] when `source_shard` has no pool, and
/// the fence error when this node may not write to `source_shard`. A
/// record that cannot be advanced records its error and does not fail
/// the pass.
pub async fn resume_stalled_cutovers(
    pool: &ShardedDbPool,
    source_shard: ShardId,
    stall_after: std::time::Duration,
    limit: i64,
) -> HarvestResult<Vec<MigrationOutcome>> {
    let stall_after = crate::scanner_lease::rebalance_stall_after(stall_after);
    let targets: Vec<i32> = pool
        .shard_ids()
        .into_iter()
        .filter(|shard| *shard != source_shard)
        .map(ShardId::as_i32)
        .collect();
    // Past the cutover the only step is the activation. It decodes no
    // payload, so the default codecs are enough.
    let codecs = PayloadCodecs::default();
    let mut outcomes = Vec::new();
    // One claim per record. A claim made for a whole batch could expire
    // while earlier records of the batch still run.
    for _ in 0..limit.max(1) {
        let Some(record) = claim_stalled_cutover(pool, source_shard, stall_after, &targets).await?
        else {
            break;
        };
        drive_migration(
            pool,
            record,
            MigrationDriver::Scanner,
            &codecs,
            &mut outcomes,
        )
        .await?;
    }
    Ok(outcomes)
}

/// Claim the oldest stalled `COMMITTED` record on `source_shard` whose
/// target is in `targets` (issue #1839).
async fn claim_stalled_cutover(
    pool: &ShardedDbPool,
    source_shard: ShardId,
    stall_after: std::time::Duration,
    targets: &[i32],
) -> HarvestResult<Option<MigrationRecord>> {
    let mut source = checkout(pool, source_shard).await?;
    let targets = targets.to_vec();
    let row: Option<MigrationRow> =
        Box::pin(source.transaction::<_, HarvestError, _>(async |conn| {
            if crate::replication::FenceRegistry::is_enabled() {
                crate::replication::assert_fence(conn, source_shard).await?;
            }
            // `SKIP LOCKED` skips a record that another pass claims now. A
            // record that another pass claimed before has a new
            // `updated_at`, so the stall filter drops it.
            diesel::sql_query(format!(
                "UPDATE harvest_shard_migrations \
                    SET updated_at = NOW() \
                  WHERE execution_id IN ( \
                        SELECT execution_id FROM harvest_shard_migrations \
                         WHERE phase = 'COMMITTED' \
                           AND updated_at <= NOW() - make_interval(secs => $1) \
                           AND target_shard = ANY($2) \
                         ORDER BY attempts ASC, created_at ASC \
                         LIMIT 1 \
                           FOR UPDATE SKIP LOCKED) \
                RETURNING {MIGRATION_COLUMNS}"
            ))
            .bind::<diesel::sql_types::Double, _>(stall_after.as_secs_f64())
            .bind::<diesel::sql_types::Array<Integer>, _>(&targets)
            .get_result(conn)
            .await
            .optional_row()
        }))
        .await?;
    row.map(MigrationRow::into_record).transpose()
}
