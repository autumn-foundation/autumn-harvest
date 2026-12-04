//! The migration drivers.

use diesel_async::AsyncPgConnection;

use serde::Serialize;

use crate::error::{HarvestError, HarvestResult};
use crate::payload_codec::PayloadCodecs;
use crate::shard::ShardedDbPool;
use crate::types::{ExecutionId, ShardId};

use super::abort::abort_migration;
use super::activate::activate_target;
use super::candidates::{MigrationScanCursor, list_migration_candidates};
use super::cutover::{commit_cutover, cutover_decline_reason};
use super::observe::observe_quiescence;
use super::record::{begin_migration, record_attempt};
use super::stage::stage_copy;
use super::target::{checkout, collapse_forward_chain};
use super::verify::verify_target_copy;
use crate::shard_rebalance::{Quiescence, QuiescenceBlocker, assess_quiescence};

// ── Drivers ──────────────────────────────────────────────────────────────

/// What one execution's migration attempt did.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
#[serde(tag = "outcome", rename_all = "snake_case")]
pub enum MigrationOutcome {
    /// The run moved and is claimable on the target.
    Migrated {
        /// The execution that moved.
        execution_id: ExecutionId,
        /// The fingerprint both copies agreed on.
        fingerprint: String,
    },
    /// The run was not quiescent, so nothing was attempted.
    Skipped {
        /// The execution that was examined.
        execution_id: ExecutionId,
        /// Why it may not move.
        blockers: Vec<QuiescenceBlocker>,
    },
    /// Almost always a pre-cutover step failed, leaving the source
    /// untouched. There is one exception (issue #1317). A batch or
    /// resume-sweep caller can also report this for an error raised
    /// strictly AFTER the cutover already sealed the source. The record
    /// is still resumable then, and reporting nothing would discard the
    /// one audit trail an operator needs. `reason` says which happened.
    /// A record in that state finishes through
    /// `resume_incomplete_migrations`, never a retry of the batch.
    Aborted {
        /// The execution that was examined.
        execution_id: ExecutionId,
        /// What went wrong, in operator-readable words.
        reason: String,
    },
    /// A dry run: this execution *would* have been migrated.
    WouldMigrate {
        /// The execution that would move.
        execution_id: ExecutionId,
    },
}

impl MigrationOutcome {
    /// The execution this outcome is about.
    #[must_use]
    pub const fn execution_id(&self) -> ExecutionId {
        match self {
            Self::Migrated { execution_id, .. }
            | Self::Skipped { execution_id, .. }
            | Self::Aborted { execution_id, .. }
            | Self::WouldMigrate { execution_id } => *execution_id,
        }
    }
}

/// The result of one `migrate up to N quiescent executions from A to B` run.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct MigrationBatchReport {
    /// The shard executions were read from.
    pub source_shard: ShardId,
    /// The shard they were written to.
    pub target_shard: ShardId,
    /// Whether this run wrote anything at all.
    pub dry_run: bool,
    /// How many executions were examined.
    pub examined: usize,
    /// Per-execution outcomes, in the order they were attempted.
    pub outcomes: Vec<MigrationOutcome>,
    /// Where the next call should resume the scan (issue #1317), if this
    /// one examined a full `scan_limit` window. Pass it as `after` on the
    /// next call so a busy shard's blocked prefix cannot make every
    /// repeated call re-examine the same rows forever. `None` when the
    /// scan came up short of its window -- there was nothing left to
    /// resume past, at least as of this call.
    pub next_scan_cursor: Option<MigrationScanCursor>,
}

impl MigrationBatchReport {
    /// How many executions actually moved (always `0` for a dry run).
    #[must_use]
    pub fn migrated(&self) -> usize {
        self.outcomes
            .iter()
            .filter(|o| matches!(o, MigrationOutcome::Migrated { .. }))
            .count()
    }

    /// How many *would* move, on a dry run.
    #[must_use]
    pub fn would_migrate(&self) -> usize {
        self.outcomes
            .iter()
            .filter(|o| matches!(o, MigrationOutcome::WouldMigrate { .. }))
            .count()
    }

    /// How many were skipped as not quiescent.
    #[must_use]
    pub fn skipped(&self) -> usize {
        self.outcomes
            .iter()
            .filter(|o| matches!(o, MigrationOutcome::Skipped { .. }))
            .count()
    }

    /// How many attempts aborted before cutover.
    #[must_use]
    pub fn aborted(&self) -> usize {
        self.outcomes
            .iter()
            .filter(|o| matches!(o, MigrationOutcome::Aborted { .. }))
            .count()
    }
}

/// Migrate one execution end to end: stage → verify → cutover → activate.
///
/// Every pre-cutover failure aborts with the source untouched. Past the cutover
/// there is no rollback, because the source is sealed. A failure there leaves
/// the durable `COMMITTED` record for
/// [`resume_incomplete_migrations`](crate::shard_rebalance::resume_incomplete_migrations).
/// It surfaces as an error and is not swallowed.
///
/// # Errors
///
/// [`HarvestError::Database`] on failure past the cutover, or
/// [`HarvestError::ShardUnavailable`] when a shard has no pool here.
pub async fn migrate_execution(
    pool: &ShardedDbPool,
    exec_id: ExecutionId,
    source_shard: ShardId,
    target_shard: ShardId,
    codecs: &PayloadCodecs,
) -> HarvestResult<MigrationOutcome> {
    if source_shard == target_shard {
        return Ok(MigrationOutcome::Aborted {
            execution_id: exec_id,
            reason: "source and target shard are the same".to_string(),
        });
    }
    // Two distinct shard ids can still address the identical physical
    // database (issue #1596), a supported pre-split staging shape.
    // Checking out both connections below would then wait on the source
    // checkout's own pool. It needs a second connection that pool cannot
    // hand out until this call returns. Reject before either checkout,
    // not just on literal id equality. A larger aliased pool is equally
    // nonsensical: staging would find the source row itself already
    // sitting in the "target" table.
    if pool.same_physical_pool(source_shard, target_shard) {
        return Ok(MigrationOutcome::Aborted {
            execution_id: exec_id,
            reason: format!(
                "source shard {source_shard} and target shard {target_shard} share a \
                 physical pool; migrating between them would stage a run into the same \
                 database that already holds it"
            ),
        });
    }

    let mut source = checkout(pool, source_shard).await?;
    let mut target = checkout(pool, target_shard).await?;

    let observation = observe_quiescence(&mut source, exec_id).await?;
    if let Quiescence::Blocked(blockers) = assess_quiescence(&observation) {
        return Ok(MigrationOutcome::Skipped {
            execution_id: exec_id,
            blockers,
        });
    }

    // A migration another operator already has in flight is a SKIP, not a
    // batch-ending error: one contended execution must not abandon the
    // hundred behind it.
    if let Err(error) = begin_migration(&mut source, exec_id, source_shard, target_shard).await {
        if matches!(error, HarvestError::AlreadyExists { .. }) {
            return Ok(MigrationOutcome::Aborted {
                execution_id: exec_id,
                reason: "a migration for this execution is already in flight".to_string(),
            });
        }
        return Err(error);
    }

    // ── Everything below the cutover is abortable with the source intact ──
    let staged = stage_copy(&mut source, &mut target, exec_id, target_shard).await;
    if let Err(error) = staged {
        let reason = error.to_string();
        record_attempt(&mut source, exec_id, &reason).await?;
        abort_migration(&mut source, &mut target, exec_id, target_shard, &reason).await?;
        return Ok(MigrationOutcome::Aborted {
            execution_id: exec_id,
            reason,
        });
    }

    let fingerprint = match verify_target_copy(&mut source, &mut target, exec_id, codecs).await {
        Ok(fingerprint) => fingerprint,
        Err(error) => {
            let reason = error.to_string();
            record_attempt(&mut source, exec_id, &reason).await?;
            abort_migration(&mut source, &mut target, exec_id, target_shard, &reason).await?;
            return Ok(MigrationOutcome::Aborted {
                execution_id: exec_id,
                reason,
            });
        }
    };

    // ── The point of no return ───────────────────────────────────────────
    //
    // A cutover that *fails* is as abortable as one that declines: nothing
    // was sealed either way. A propagated error would leave the staged
    // `MIGRATING` copy in the target's `(workflow_name, workflow_id)`
    // uniqueness slot. It would block every new run of that business key
    // on the target, with no abort reason recorded anywhere.
    let cutover = commit_cutover(&mut source, exec_id, target_shard).await;
    let reason = match cutover {
        Ok(true) => None,
        Ok(false) => Some(
            cutover_decline_reason(&mut source, exec_id)
                .await?
                .to_string(),
        ),
        Err(error) => Some(format!("the cutover failed: {error}")),
    };
    if let Some(reason) = reason {
        record_attempt(&mut source, exec_id, &reason).await?;
        abort_migration(&mut source, &mut target, exec_id, target_shard, &reason).await?;
        return Ok(MigrationOutcome::Aborted {
            execution_id: exec_id,
            reason,
        });
    }

    activate_target(&mut source, &mut target, exec_id).await?;
    collapse_forward_chain(pool, exec_id, source_shard, target_shard, false).await;

    Ok(MigrationOutcome::Migrated {
        execution_id: exec_id,
        fingerprint,
    })
}

/// Batch: migrate up to `limit` quiescent executions from `source_shard` to
/// `target_shard`.
///
/// A dry run walks **the same code path** up to (and excluding) the first
/// write. It reports `WouldMigrate` for exactly the population a real run
/// would attempt. It is deliberately not a separate estimator. An operator
/// who runs this during an incident must be able to trust that the dry
/// run and the real run agree.
///
/// # Errors
///
/// [`HarvestError::ShardUnavailable`] when either shard has no pool on this
/// node, [`HarvestError::Database`] on query failure.
pub async fn migrate_quiescent_executions(
    pool: &ShardedDbPool,
    source_shard: ShardId,
    target_shard: ShardId,
    limit: usize,
    dry_run: bool,
    actor: &str,
    codecs: &PayloadCodecs,
) -> HarvestResult<MigrationBatchReport> {
    migrate_quiescent_executions_after(
        pool,
        source_shard,
        target_shard,
        limit,
        dry_run,
        actor,
        codecs,
        None,
    )
    .await
}

/// [`migrate_quiescent_executions`], resuming the candidate scan past
/// `after` (issue #1317).
///
/// Without this, the scan always starts at the shard's oldest `RUNNING`
/// row. Pass the previous call's
/// [`MigrationBatchReport::next_scan_cursor`] to make repeated calls
/// advance monotonically. This avoids re-examining the same prefix
/// forever on a shard whose oldest rows are permanently blocked.
///
/// # Errors
///
/// Same as [`migrate_quiescent_executions`].
#[allow(clippy::too_many_arguments)]
pub async fn migrate_quiescent_executions_after(
    pool: &ShardedDbPool,
    source_shard: ShardId,
    target_shard: ShardId,
    limit: usize,
    dry_run: bool,
    actor: &str,
    codecs: &PayloadCodecs,
    after: Option<MigrationScanCursor>,
) -> HarvestResult<MigrationBatchReport> {
    if source_shard == target_shard {
        return Err(HarvestError::Config(
            "source and target shard must differ".to_string(),
        ));
    }
    // Fail fast on an unreachable target: staging every candidate and then
    // discovering the target is gone would leave a trail of aborted rows.
    // The connection itself is not wanted, only the proof it can be had.
    drop(checkout(pool, target_shard).await?);

    let scan_limit = i64::try_from(limit.saturating_mul(4).clamp(1, 10_000)).unwrap_or(10_000);
    let candidates = {
        let mut source = checkout(pool, source_shard).await?;
        // Scan wide enough that a shard whose head is busy still yields a
        // full batch, but bounded so one call cannot walk the whole shard.
        list_migration_candidates(&mut source, scan_limit, after).await?
    };

    // `fetched` is the size of the scanned window, used below only to
    // decide whether more candidates might remain past it. It is not
    // the report's `examined` count (issue #1596 follow-up review,
    // comment 4052737057). `moved >= limit` can break the loop long
    // before the window is exhausted. The report must count only the
    // candidates the loop actually reached, never the wider fetch.
    let fetched = candidates.len();
    let driver = MigrationDriver::Operator(actor);
    let mut outcomes = Vec::new();
    let mut moved = 0usize;
    // The cursor for the NEXT call must name the last candidate this one
    // actually produced an outcome for. It must not be the last row of
    // the fetched window (issue #1317 review). `moved >= limit` below
    // can break the loop before the window is exhausted. A cursor
    // taken from the window's end would then skip every unexamined row
    // in between.
    let mut last_examined: Option<MigrationScanCursor> = None;
    let mut broke_early = false;

    for candidate in candidates {
        if moved >= limit {
            broke_early = true;
            break;
        }
        last_examined = Some((candidate.created_at, candidate.execution_id));
        if !candidate.is_eligible() {
            let outcome = MigrationOutcome::Skipped {
                execution_id: candidate.execution_id,
                blockers: candidate.blockers,
            };
            if !dry_run {
                let mut source = checkout(pool, source_shard).await?;
                record_migration_audit(&mut source, driver, source_shard, target_shard, &outcome)
                    .await?;
            }
            outcomes.push(outcome);
            continue;
        }
        if dry_run {
            outcomes.push(MigrationOutcome::WouldMigrate {
                execution_id: candidate.execution_id,
            });
            moved += 1;
            continue;
        }
        // A `?` here would skip the audit write below on any error from
        // `migrate_execution` itself (issue #1317). That includes one
        // raised AFTER the cutover already sealed the source -- exactly
        // the record an operator most needs. Turn the error into an
        // auditable outcome instead of propagating it.
        let (outcome, unexpected_error) = match migrate_execution(
            pool,
            candidate.execution_id,
            source_shard,
            target_shard,
            codecs,
        )
        .await
        {
            Ok(outcome) => (outcome, false),
            Err(error) => (
                MigrationOutcome::Aborted {
                    execution_id: candidate.execution_id,
                    reason: format!(
                        "migrate_execution returned an unexpected error, which can \
                         happen after the cutover already sealed the source: {error}. \
                         Check `harvest_shard_migrations` for this execution and run \
                         the resume sweep if its phase is COMMITTED"
                    ),
                },
                true,
            ),
        };
        // An `unexpected_error` can mean the source is already sealed
        // (issue #1317). `moved` must count it. Otherwise a persistently
        // failing target lets the batch keep drawing fresh candidates
        // past `limit`, sealing far more than the operator asked for.
        if matches!(outcome, MigrationOutcome::Migrated { .. }) || unexpected_error {
            moved += 1;
        }
        // Audited HERE, per outcome, not after the loop. Otherwise a later
        // error would discard the audit record of a migration that already
        // sealed its source. That is the record an operator most needs.
        {
            let mut source = checkout(pool, source_shard).await?;
            record_migration_audit(&mut source, driver, source_shard, target_shard, &outcome)
                .await?;
        }
        outcomes.push(outcome);
    }

    // A full window means there may be more past the last row this scan
    // saw. Breaking early on `moved >= limit` means the same, even over
    // a short window (issue #1317). This checks `fetched`, the window
    // size, not the report's `examined` count below. A full window can
    // still mean few rows were examined, if the loop broke early.
    let next_scan_cursor = (broke_early
        || fetched == usize::try_from(scan_limit).unwrap_or(usize::MAX))
    .then_some(last_examined)
    .flatten();

    // Every candidate the loop reaches, without breaking first, pushes
    // exactly one outcome. This count matches the loop's own work,
    // never the wider `fetched` window (issue #1596).
    let examined = outcomes.len();

    Ok(MigrationBatchReport {
        source_shard,
        target_shard,
        dry_run,
        examined,
        outcomes,
        next_scan_cursor,
    })
}

/// Who drives a migration step. The audit row names it.
#[derive(Debug, Clone, Copy)]
pub(super) enum MigrationDriver<'a> {
    /// An operator, through `harvest shard rebalance` or
    /// `rebalance-resume`. Holds the operator's actor name.
    Operator(&'a str),
    /// The rebalance-resume scanner (issue #1839).
    ///
    /// The audit row has actor `system` and source `cli`. The audit table
    /// accepts only `api`, `cli` and `ui`, so `cli` is the nearest value,
    /// not the real origin. The `background.*` route marks the row as
    /// automatic.
    Scanner,
}

/// Write one `harvest_audit_log` row for a migration attempt.
///
/// On the **source** shard: the shard whose residents are moving, and the
/// one an operator reads `GET /audit` against when asking "who moved this
/// run?". Note the honest limit. A decommissioned shard is eventually
/// retired, and this trail goes with it. So ship audit off-box (issue
/// #953's audit export) before step 5 of the decommission runbook.
pub(super) async fn record_migration_audit(
    conn: &mut AsyncPgConnection,
    driver: MigrationDriver<'_>,
    source_shard: ShardId,
    target_shard: ShardId,
    outcome: &MigrationOutcome,
) -> HarvestResult<()> {
    // `harvest_audit_log.status` is CHECK-constrained to exactly
    // ('succeeded', 'failed'). The audit trail records whether the
    // OPERATION succeeded, not what it decided. A skip is a successful
    // evaluation that declined to move the run. So it is `succeeded`, with
    // the blockers in `error_summary`. Only an abort is a `failed` attempt.
    let (status, error_summary) = match outcome {
        MigrationOutcome::Migrated { .. } | MigrationOutcome::WouldMigrate { .. } => {
            ("succeeded", None)
        }
        MigrationOutcome::Skipped { blockers, .. } => (
            "succeeded",
            Some(
                blockers
                    .iter()
                    .map(|b| b.describe())
                    .collect::<Vec<_>>()
                    .join("; "),
            ),
        ),
        MigrationOutcome::Aborted { reason, .. } => ("failed", Some(reason.clone())),
    };
    let exec_id = outcome.execution_id().to_string();
    let (actor, operation, command) = match driver {
        MigrationDriver::Operator(actor) => (
            actor,
            crate::audit::OP_SHARD_REBALANCE_MIGRATE,
            "shard rebalance",
        ),
        MigrationDriver::Scanner => (
            "system",
            crate::audit::OP_SHARD_REBALANCE_AUTO_RESUME,
            "background.rebalance_resume_scanner",
        ),
    };
    let route = format!(
        "{command} {} -> {}",
        source_shard.as_i32(),
        target_shard.as_i32()
    );
    let record = crate::models::NewAuditRecord {
        actor,
        operation,
        target_type: "workflow_execution",
        target_id: Some(&exec_id),
        route_or_command: &route,
        request_id: None,
        idempotency_key: None,
        status,
        error_summary: error_summary.as_deref(),
        shard_id: Some(source_shard.as_i32()),
        source: crate::audit::SOURCE_CLI,
    };
    crate::audit::insert_audit(conn, &record).await?;
    Ok(())
}
