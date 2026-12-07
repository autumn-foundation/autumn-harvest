//! The retention sweeper and its occupancy scan.

use super::catalog::BoolRow;
use super::catalog::UuidRow;
use super::catalog::detect_layout;
use super::catalog::list_partitions;
use super::config::PartitionInfo;
use super::config::SweepOptions;
use super::config::SweepOutcome;
use super::constants::EXPORT_FAILED_REASON;
use super::constants::EXPORT_REQUIRED_REASON;
use super::constants::OWNED_REASON;
use super::constants::SCAN_BUDGET_REASON;
use super::constants::UNBOUNDED_REASON;
use super::create::is_statement_timeout;
use super::create::ts_literal;
use super::maintain::reborrow_progress;
use super::reclaim::DropOutcome;
use super::reclaim::delete_orphan_rows;
use super::reclaim::drop_partition;
use super::sql::exec;
use super::sql::quote_ident;
use crate::error::HarvestError;
use crate::error::HarvestResult;
use crate::error::database_error;
use diesel::sql_types::Array;
use diesel::sql_types::BigInt;
use diesel::sql_types::Timestamptz;
use diesel::sql_types::Uuid as SqlUuid;
use diesel_async::AsyncConnection;
use diesel_async::AsyncPgConnection;
use diesel_async::RunQueryDsl;
use jiff::Timestamp;
use jiff_diesel::ToDiesel;
use std::time::Duration;

/// Report what [`sweep`] would do, without dropping anything.
///
/// Read-only: it runs the same gate over the same candidates and returns the
/// same `blocked` reasons. It never takes an `ACCESS EXCLUSIVE` lock and never
/// issues DDL. This backs `harvest partition status`'s answer to "why has
/// space not come back?". The reasons live in the sweep. A status command
/// that did not evaluate them could only list partitions.
///
/// `resume_after` — see [`SweepOutcome::next_resume`] — is normally `None`
/// for a one-shot status check. Pass `None` here too.
///
/// # Errors
///
/// [`HarvestError::Database`] on a catalog failure.
#[cfg(feature = "db")]
pub async fn evaluate(
    conn: &mut AsyncPgConnection,
    now: Timestamp,
    opts: &SweepOptions,
    resume_after: Option<Timestamp>,
) -> HarvestResult<SweepOutcome> {
    sweep_inner(conn, now, opts, false, resume_after, None, None, None).await
}

/// Drop every fully-reclaimable cohort partition, oldest first.
///
/// A partition is reclaimable when **no row in it belongs to a still-existing
/// execution**. [`cohort_occupancy`] has the three tiers that decide that,
/// cheapest first. Note what this is *not*. Cohorts are append instants, so
/// an execution's events span partitions. The absence of an execution created
/// in a partition's range proves nothing on its own. An earlier iteration of
/// this module derived the cohort from the owning execution. That would make
/// the simpler predicate correct, but Postgres forbids it (see the module
/// documentation). Optimising toward the simpler predicate would delete live
/// executions' history.
///
/// The gate makes legal holds (#747) and per-type overrides (#737) work with no
/// special-casing. Each keeps its execution row alive, which keeps its rows
/// owned, which blocks the drop. No second copy of the retention policy here
/// can drift out of sync with the janitor's.
///
/// Each drop runs in its own short transaction under `lock_timeout`. A
/// partition whose lock cannot be taken in time is reported as blocked and
/// retried next tick. The append path does not queue behind the sweep.
///
/// `resume_after` continues a bounded pass where a previous one left off —
/// see [`SweepOutcome::next_resume`]. A one-shot caller (a manual `harvest
/// partition sweep`) passes `None`. A caller ticking automatically (the
/// retention runtime) persists the last outcome's `next_resume` and feeds
/// it back in. That way a permanently blocked oldest run cannot starve
/// every later partition of ever being attempted.
///
/// # Cancellation
///
/// With no transaction open on `conn`, an applying pass holds a session
/// advisory lock (issue #2009). If you cancel the pass, close the connection
/// too. A pooled connection that keeps the lock makes other sweeps on the
/// shard report [`EXPORT_BUSY_REASON`](super::EXPORT_BUSY_REASON) until its session ends. Inside a
/// Diesel transaction, the pass holds a transaction lock only, and your
/// commit or rollback releases it.
///
/// # Errors
///
/// [`HarvestError::Database`] on a catalog failure. A per-partition lock
/// timeout is *not* an error — it is reported in
/// [`SweepOutcome::blocked`].
#[cfg(feature = "db")]
pub async fn sweep(
    conn: &mut AsyncPgConnection,
    now: Timestamp,
    opts: &SweepOptions,
    resume_after: Option<Timestamp>,
) -> HarvestResult<SweepOutcome> {
    sweep_inner(conn, now, opts, true, resume_after, None, None, None).await
}

/// The same as [`sweep`], but export each partition before it drops it
/// (issue #2009).
///
/// See [`crate::partition_archive`] for the order of the steps.
///
/// # Cancellation
///
/// With no transaction open on `conn`, an applying pass holds a session
/// advisory lock (issue #2009). If you cancel the pass, close the connection
/// too. A pooled connection that keeps the lock makes other sweeps on the
/// shard report [`EXPORT_BUSY_REASON`](super::EXPORT_BUSY_REASON) until its session ends. Inside a
/// Diesel transaction, the pass holds a transaction lock only, and your
/// commit or rollback releases it.
///
/// # Errors
///
/// [`HarvestError::Database`] on a catalog failure. An export failure is
/// not an error. It goes into [`SweepOutcome::blocked`].
#[cfg(feature = "db")]
pub async fn sweep_exporting(
    conn: &mut AsyncPgConnection,
    now: Timestamp,
    opts: &SweepOptions,
    resume_after: Option<Timestamp>,
    export: &crate::partition_archive::PartitionExport,
) -> HarvestResult<SweepOutcome> {
    sweep_inner(
        conn,
        now,
        opts,
        true,
        resume_after,
        None,
        Some(export),
        None,
    )
    .await
}

/// Returns `true` when the straggler `grace` after `upper` has passed.
///
/// A grace past the `chrono` range, `i64::MAX` milliseconds, never passes,
/// as `chrono::Duration::from_std` failed for it. A due time past the jiff
/// range has not passed either, so the check cannot panic.
#[cfg(feature = "db")]
pub(super) fn straggler_grace_elapsed(upper: Timestamp, grace: Duration, now: Timestamp) -> bool {
    crate::time::from_std_bounded(grace)
        .and_then(|grace| upper.checked_add(grace).ok())
        .is_some_and(|due| due <= now)
}

/// The shared body of [`sweep`] and [`evaluate`].
///
/// One implementation so a read-only status report and the pass it predicts can
/// never disagree about which partitions are droppable or why.
///
/// `resume_after` — see [`SweepOutcome::next_resume`] — skips straight past
/// every partition up to and including the named one before evaluation
/// starts. A name no longer present (already dropped, or from a stale
/// caller) is treated the same as `None`: start from the oldest.
///
/// `catch_up_target` — see [`SweepOutcome::catch_up_target`] — is the fixed
/// horizon this pass's own progress is measured against. That applies when
/// it is part of a multi-pass catch-up cycle already in flight. `None`
/// starts (or continues, if this pass does not truncate) with no cycle
/// active.
///
/// `export`, when set, exports each droppable partition before the drop
/// (issue #2009). It also turns off the straggler `DELETE`, because no export
/// holds the rows that delete removes.
#[cfg(feature = "db")]
#[allow(clippy::too_many_arguments, clippy::too_many_lines)]
pub(super) async fn sweep_inner(
    conn: &mut AsyncPgConnection,
    now: Timestamp,
    opts: &SweepOptions,
    apply: bool,
    resume_after: Option<Timestamp>,
    catch_up_target: Option<Timestamp>,
    export: Option<&crate::partition_archive::PartitionExport>,
    mut progress: Option<&mut (dyn FnMut() + Send)>,
) -> HarvestResult<SweepOutcome> {
    let mut outcome = SweepOutcome::default();
    if !detect_layout(conn).await?.is_partitioned() {
        return Ok(outcome);
    }

    let parts = list_partitions(conn).await?;
    // Skipping was keyed on `resume_after` matching a
    // partition NAME. A truncated pass's own last attempted partition is
    // exactly as likely to have been DROPPED as blocked, though. A
    // dropped partition's name matches nothing next time, silently
    // falling back to the oldest and reopening the very starvation this
    // exists to close. Comparing by cohort upper bound instead needs no
    // partition to still exist at that instant, only the ordering the
    // sweep already relies on.
    let mut skipping = resume_after.is_some();

    let mut attempts = 0usize;
    let mut last_attempted: Option<Timestamp> = None;
    let mut reached_end = true;
    // Issue #2009: resolve the export gate once per applying pass. It can
    // hold a session lock, so every path below must reach the release.
    let gate = if apply {
        crate::partition_archive::ExportGate::resolve(conn, export).await?
    } else {
        crate::partition_archive::ExportGate::read_only(conn).await?
    };
    let mut exports = 0usize;
    let looped: HarvestResult<()> = async {
        for part in parts {
            // The DEFAULT partition is structural: dropping it would make an
            // append for an uncovered cohort fail outright. It is drained, never
            // dropped.
            if part.is_default {
                continue;
            }
            // Only cohorts entirely in the past are candidates. A partition still
            // accepting writes can always gain a row between the gate check and the
            // drop.
            let Some(upper) = part.upper else {
                outcome
                    .blocked
                    .push(format!("{} ({UNBOUNDED_REASON})", part.name));
                continue;
            };
            if skipping {
                if resume_after.is_some_and(|cursor| upper <= cursor) {
                    continue;
                }
                skipping = false;
            }
            if upper > now {
                continue;
            }

            // Checked here, after the cheap skips above, not at the top of the
            // loop. A tick can exhaust its budget on exactly the last eligible
            // partition. It must not then report `truncated` just because the
            // remaining partitions in the list are DEFAULT or still open.
            // Those cost nothing and were never going to be attempted anyway.
            if outcome.dropped.len() >= opts.max_drops || attempts >= opts.max_attempts {
                outcome.truncated = true;
                reached_end = false;
                break;
            }

            // Issue #2009: with no export possible, nothing may drop. The gate
            // check costs nothing, so it spends no budget.
            if let Some(reason) = gate.blocks_drops() {
                outcome.blocked.push(format!("{} ({reason})", part.name));
                continue;
            }

            // Counted here, not at the top of the loop. This is the gate
            // evaluation the budget exists to bound, up to a tier-3 scan under
            // `exact_scan_timeout`. A blocked partition costs exactly as much as
            // a dropped one. The cheap skips above (DEFAULT, still open,
            // unbounded) reach no such scan and do not spend the budget.
            attempts += 1;
            // A per-shard tick before this whole pass starts
            // is not bounded progress. Up to `max_attempts` partitions at
            // `exact_scan_timeout` each can still run past the liveness
            // scanner's staleness threshold before the pass returns. Ticking
            // once per attempted partition here bounds the gap between proofs
            // of life to one gate evaluation, not one whole pass.
            if let Some(cb) = &mut progress {
                cb();
            }
            // A fixed oldest-first restart every pass cannot
            // converge past a permanently blocked oldest run — see
            // `SweepOutcome::next_resume`. Recorded before the outcome of
            // THIS partition is known. A pass that ends by hitting budget on
            // the very next iteration then still resumes after this one,
            // rather than re-attempting it.
            let prev_attempted = last_attempted;
            last_attempted = Some(upper);
            if let Some(reason) =
                cohort_occupancy(conn, &EventScope::cohort(part.lower, upper), upper, opts).await?
            {
                outcome.blocked.push(format!("{} ({reason})", part.name));
                // Deliberately NOT after a scan timeout. That reason means the
                // partition was too big to prove anything about. An unbounded
                // orphan DELETE over that same partition would invert the
                // "bounded pass, retry next tick" contract of this module.
                if apply
                    && gate.allows_straggler_delete()
                    && reason != SCAN_BUDGET_REASON
                    && let Some(grace) = opts.straggler_grace
                    && straggler_grace_elapsed(upper, grace, now)
                {
                    outcome.straggler_rows_deleted += delete_orphan_rows(
                        conn,
                        part.lower,
                        upper,
                        opts.straggler_batch,
                        opts.exact_scan_timeout,
                        reborrow_progress(&mut progress),
                    )
                    .await?;
                }
                continue;
            }

            if !apply {
                // Read-only: report the partition as droppable without taking a
                // lock or issuing DDL. On a marked shard a sweep with no
                // archiver drops nothing, so the report says so (issue #2009).
                if gate.marked() {
                    outcome
                        .blocked
                        .push(format!("{} ({EXPORT_REQUIRED_REASON})", part.name));
                } else {
                    outcome.dropped.push(part.name);
                }
                continue;
            }
            let crate::partition_archive::ExportGate::Active(export) = &gate else {
                let result = drop_partition(conn, &part, upper, opts, None).await?;
                if result == DropOutcome::Dropped {
                    outcome.dropped.push(part.name);
                } else {
                    outcome
                        .blocked
                        .push(format!("{} ({})", part.name, result.reason()));
                }
                continue;
            };
            // Issue #2009: export, read back and check before the drop.
            let step = export_and_drop(
                conn,
                export,
                &part,
                upper,
                opts,
                &mut exports,
                reborrow_progress(&mut progress),
            )
            .await?;
            match step {
                ExportStep::Budget => {
                    // Not attempted after all, so the next pass resumes here.
                    last_attempted = prev_attempted;
                    outcome.truncated = true;
                    reached_end = false;
                    break;
                }
                ExportStep::Dropped(key) => {
                    outcome.exported.push(key);
                    outcome.dropped.push(part.name);
                }
                ExportStep::Blocked(reason) => {
                    outcome.blocked.push(format!("{} ({reason})", part.name));
                }
            }
        }
        Ok(())
    }
    .await;
    gate.release(conn).await;
    looped?;
    // `reached_end` is true whenever the loop ran out of partitions
    // before it ran out of budget, truncated or not. Either way there is
    // no later partition this pass left unvisited, in THIS pass's own
    // fresh query. The next pass should restart from the oldest, rather
    // than resuming forever closer to the end.
    //
    // That alone is not enough when the backlog itself
    // grows at least as fast as the budget can attempt a partition.
    // Every pass's own query then has a fresh, later partition at the
    // tail. So `reached_end` never becomes true on its own, and a
    // partition the cursor has already passed is skipped forever, even
    // once whatever blocked it clears. `target` anchors this cycle to a
    // FIXED point instead of that moving tail. The first pass to
    // truncate snapshots its own `now`. Every later pass in the same
    // cycle (the caller passes `catch_up_target` back unchanged)
    // measures against that same instant. Reaching or passing it is
    // "caught up," regardless of how much further the live backlog has
    // grown since.
    let target = catch_up_target.unwrap_or(now);
    let caught_up = reached_end || last_attempted.is_some_and(|last| last >= target);
    outcome.next_resume = if caught_up { None } else { last_attempted };
    outcome.catch_up_target = if caught_up { None } else { Some(target) };
    Ok(outcome)
}

/// What [`export_and_drop`] did with one partition.
#[cfg(feature = "db")]
enum ExportStep {
    /// The pass has no export budget left. Nothing was tried.
    Budget,
    /// The partition is gone. Its export is at this manifest key.
    Dropped(String),
    /// The partition stays, for this reason.
    Blocked(String),
}

/// Export partition `part`, or reuse an earlier export, then drop it
/// (issue #2009).
///
/// An earlier export that still reads back clean is used again. A failed
/// drop leaves its export in place for the next pass. A reused export that
/// is stale gets one new export in the same pass, so it cannot block the
/// partition forever. `exports` counts the new exports of this pass.
#[cfg(feature = "db")]
async fn export_and_drop(
    conn: &mut AsyncPgConnection,
    export: &crate::partition_archive::PartitionExport,
    part: &PartitionInfo,
    upper: Timestamp,
    opts: &SweepOptions,
    exports: &mut usize,
    mut progress: Option<&mut (dyn FnMut() + Send)>,
) -> HarvestResult<ExportStep> {
    use crate::partition_archive::{export_partition, reusable_export};
    let failed = |cause: String| ExportStep::Blocked(format!("{EXPORT_FAILED_REASON}: {cause}"));
    let reused = reusable_export(export, part, upper, reborrow_progress(&mut progress)).await;
    let fresh = reused.is_none();
    let manifest = match reused {
        Some(m) => m,
        None if *exports >= export.max_exports_per_pass => return Ok(ExportStep::Budget),
        None => {
            *exports += 1;
            match export_partition(conn, export, part, upper, reborrow_progress(&mut progress))
                .await
            {
                Ok(m) => m,
                Err(cause) => return Ok(failed(cause)),
            }
        }
    };
    let mut manifest = manifest;
    let mut result = drop_partition(conn, part, upper, opts, Some(&manifest)).await?;
    if result == DropOutcome::Changed && !fresh && *exports < export.max_exports_per_pass {
        *exports += 1;
        manifest = match export_partition(conn, export, part, upper, progress).await {
            Ok(m) => m,
            Err(cause) => return Ok(failed(cause)),
        };
        result = drop_partition(conn, part, upper, opts, Some(&manifest)).await?;
    }
    Ok(if result == DropOutcome::Dropped {
        ExportStep::Dropped(manifest.key())
    } else {
        ExportStep::Blocked(result.reason().to_string())
    })
}

/// Where an occupancy proof looks for events.
///
/// Two shapes, and the difference between them is the whole reason the drop
/// path does not stall a shard:
///
/// - [`EventScope::cohort`] reads the partitioned **parent** under a cohort
///   range predicate. That is the right shape for the unlocked gate, which
///   runs before any lock is taken and is free to touch every partition.
/// - [`EventScope::partition`] reads **one child table** directly, with no
///   predicate at all — the child's boundaries *are* the cohort. That is the
///   shape the re-check under `ACCESS EXCLUSIVE` uses, so the lock it needs is
///   the one partition's, not the parent's.
///
/// The child form also sidesteps the `MINVALUE` trap described below outright:
/// with no cohort predicate there is no lower bound to get wrong.
#[cfg(feature = "db")]
#[derive(Debug, Clone)]
pub(super) struct EventScope {
    /// `FROM` target, already quoted.
    pub(super) table: String,
    /// Predicate on `e`, ending in `AND ` when non-empty.
    pub(super) cohort_pred: String,
}

#[cfg(feature = "db")]
impl EventScope {
    /// The partitioned parent, narrowed to one cohort range.
    ///
    /// The bounds are inlined as literals, not bound as parameters, so
    /// Postgres can prune to the partitions that can match at plan time.
    ///
    /// A `MINVALUE` lower bound is **omitted, not substituted**. The legacy
    /// partition's rows carry the migration's `-infinity` cohort, which sorts
    /// BELOW every finite timestamptz. Any finite value for `MINVALUE` would
    /// make `cohort >= $lower` exclude 100% of the legacy partition's rows. A
    /// scan would then find no live owner and declare the partition
    /// reclaimable. It would DROP the entire pre-conversion history of a
    /// deployment that had just opted in, running executions and legal holds
    /// included.
    fn cohort(lower: Option<Timestamp>, upper: Timestamp) -> Self {
        use std::fmt::Write as _;
        let mut cohort_pred = String::new();
        if let Some(lower) = lower {
            let _ = write!(
                cohort_pred,
                "e.cohort >= {}::timestamptz AND ",
                ts_literal(lower)
            );
        }
        let _ = write!(
            cohort_pred,
            "e.cohort < {}::timestamptz AND ",
            ts_literal(upper)
        );
        Self {
            table: "harvest_events".to_string(),
            cohort_pred,
        }
    }

    /// One child partition, read directly.
    pub(super) fn partition(name: &str) -> Self {
        Self {
            table: quote_ident(name),
            cohort_pred: String::new(),
        }
    }
}

/// Is any row in this closed cohort still owned by a live execution?
///
/// Returns `None` when the partition is provably reclaimable. Otherwise it
/// returns `Some(reason)`, naming why it was left alone. That is the
/// operator's answer to "why has space not come back?".
///
/// Three tiers, cheapest first. Each is a *sufficient* condition for the tier
/// below to be skipped. All three answer the same question.
///
/// 1. **Nothing predates the partition** — `NOT EXISTS (… WHERE created_at <
///    upper)`. An execution cannot have appended a row before it existed. If
///    nothing predates the partition's upper bound, nothing that could own a
///    row in it survives. One index probe on `idx_harvest_we_created_at`.
///
/// 2. **Few survivors** — when tier 1 says "maybe", read back the surviving
///    old executions, bounded by [`SweepOptions::owner_probe_cap`]. If they fit
///    under the cap, ask the *narrow* question: do any of THESE executions
///    have a row in this partition? That is one index probe per execution on
///    the `(workflow_exec_id, event_id, cohort)` unique key. The cohort
///    predicate prunes it to this partition.
///
///    This tier makes the sweeper survive the common case. Tier 1's predicate
///    is a property of the whole executions table, not of this partition.
///    **One** long-lived execution makes it say "maybe" for *every* closed
///    partition, forever. Examples are a legal hold (#747), a per-type
///    override (#737), or a 60-day run. Without tier 2, every tick does a
///    full ownership scan of every partition. On a large one, that scan times
///    out every time and never reclaims anything.
///
/// 3. **Exact scan** — only when more old executions survive than the cap. A
///    semi-join proves that no row in the range has a live owner, bounded by
///    a `statement_timeout`. A timeout retains and retries. An unfinished
///    proof is not a proof.
///
/// Legal holds and per-type overrides need no special-casing in any tier. Each
/// keeps its execution row alive, which keeps its rows owned. No second copy
/// of the retention policy here can drift out of sync with the janitor's.
#[cfg(feature = "db")]
pub(super) async fn cohort_occupancy(
    conn: &mut AsyncPgConnection,
    scope: &EventScope,
    upper: Timestamp,
    opts: &SweepOptions,
) -> HarvestResult<Option<String>> {
    // ── Tier 1 ────────────────────────────────────────────────────────────
    let predates = diesel::sql_query(
        "SELECT EXISTS (
             SELECT 1 FROM harvest_workflow_executions WHERE created_at < $1
         ) AS v",
    )
    .bind::<Timestamptz, _>(upper.to_diesel())
    .get_result::<BoolRow>(conn)
    .await
    .map_err(database_error)?
    .v;
    if !predates {
        return Ok(None);
    }

    // ── Tier 2 ────────────────────────────────────────────────────────────
    let cap = i64::try_from(opts.owner_probe_cap)
        .unwrap_or(i64::MAX)
        .max(1);
    let survivors = diesel::sql_query(
        "SELECT id FROM harvest_workflow_executions WHERE created_at < $1 LIMIT $2",
    )
    .bind::<Timestamptz, _>(upper.to_diesel())
    .bind::<BigInt, _>(cap + 1)
    .load::<UuidRow>(conn)
    .await
    .map_err(database_error)?;

    if i64::try_from(survivors.len()).unwrap_or(i64::MAX) <= cap {
        let ids: Vec<uuid::Uuid> = survivors.into_iter().map(|r| r.id).collect();
        let owned = cohort_has_rows_for(conn, scope, &ids).await?;
        return Ok(owned.then(|| OWNED_REASON.to_string()));
    }

    // ── Tier 3 ────────────────────────────────────────────────────────────
    let ms = u64::try_from(opts.exact_scan_timeout.as_millis())
        .unwrap_or(u64::MAX)
        .max(1);
    let scan = Box::pin(conn.transaction::<bool, HarvestError, _>(async |conn| {
        exec(conn, &format!("SET LOCAL statement_timeout = '{ms}ms'")).await?;
        let sql = format!(
            "SELECT EXISTS (
                 SELECT 1 FROM {} e
                  WHERE {} EXISTS (
                        SELECT 1 FROM harvest_workflow_executions x
                         WHERE x.id = e.workflow_exec_id
                    )
             ) AS v",
            scope.table, scope.cohort_pred
        );
        let row = diesel::sql_query(sql).get_result::<BoolRow>(conn).await;
        Ok(row.map_err(database_error)?.v)
    }))
    .await;

    match scan {
        Ok(false) => Ok(None),
        Ok(true) => Ok(Some(OWNED_REASON.to_string())),
        // Fail safe toward RETAINING: an unfinished proof is not a proof.
        Err(HarvestError::Database(msg)) if is_statement_timeout(&msg) => {
            Ok(Some(SCAN_BUDGET_REASON.to_string()))
        }
        Err(e) => Err(e),
    }
}

/// Do any of `ids` have a row in this cohort range?
///
/// Tier 2's narrow question, and also the authoritative re-check the drop
/// transaction runs while holding `ACCESS EXCLUSIVE`. `ids` empty ⇒ `false`
/// without a query.
#[cfg(feature = "db")]
async fn cohort_has_rows_for(
    conn: &mut AsyncPgConnection,
    scope: &EventScope,
    ids: &[uuid::Uuid],
) -> HarvestResult<bool> {
    if ids.is_empty() {
        return Ok(false);
    }
    let sql = format!(
        "SELECT EXISTS (
             SELECT 1 FROM {} e
              WHERE {} e.workflow_exec_id = ANY($1)
         ) AS v",
        scope.table, scope.cohort_pred
    );
    let row = diesel::sql_query(sql)
        .bind::<Array<SqlUuid>, _>(ids.to_vec())
        .get_result::<BoolRow>(conn)
        .await;
    Ok(row.map_err(database_error)?.v)
}
