//! Partition drops and orphan row deletes of the sweeper.

use super::catalog::TextRow;
use super::config::PartitionInfo;
use super::config::SweepOptions;
use super::constants::CHANGED_REASON;
use super::constants::EXPORT_CHECK_BUDGET_REASON;
use super::constants::RECHECK_REASON;
use super::constants::SCAN_BUDGET_REASON;
use super::create::is_deadlock;
use super::create::is_lock_timeout;
use super::create::is_statement_timeout;
use super::sql::exec;
use super::sql::quote_ident;
use super::sweep::EventScope;
use super::sweep::cohort_occupancy;
use crate::error::HarvestError;
use crate::error::HarvestResult;
use crate::error::database_error;
use diesel::sql_types::BigInt;
use diesel::sql_types::Timestamptz;
use diesel_async::AsyncConnection;
use diesel_async::AsyncPgConnection;
use diesel_async::RunQueryDsl;
use jiff::Timestamp;
use jiff_diesel::ToDiesel;
use std::time::Duration;

/// How long the `DROP`'s `SHARE` → `ACCESS EXCLUSIVE` upgrade may wait, in
/// milliseconds — capped by [`SweepOptions::lock_timeout`] when that is
/// smaller.
///
/// Deliberately near zero, and deliberately not the same bound as acquiring the
/// initial `SHARE`. An exclusive *waiter* makes every later conflicting request
/// queue behind it. So each millisecond of waiting here is a millisecond of
/// stalled appends across the whole shard (see [`drop_partition`]). A
/// partition not dropped in that window is retried next tick. That costs
/// only time.
#[cfg(feature = "db")]
const DROP_UPGRADE_TIMEOUT_MS: u64 = 50;

/// Drop one partition under a bounded lock wait, re-proving it is reclaimable
/// while holding the lock.
///
/// Returns `false` (not an error) when the partition was left in place. The
/// lock was not taken in time, a concurrent writer deadlocked with the
/// attempt, or the re-check found an owner. Leaving it for the next tick is
/// the correct response to all three. Making every concurrent append wait is
/// not.
///
/// **The re-check is not belt-and-braces.** `cohort_occupancy` runs in its own
/// transaction and commits before this one starts. Between the two, a row can
/// legitimately appear in the partition:
///
/// - `drain_default` moves parked rows in with an explicit `cohort`. It is the
///   one writer that can land a row in an already-closed cohort.
/// - A transaction that *began* before the cohort boundary and inserts after
///   it stamps the previous cohort. The column default is evaluated per row,
///   but a long transaction's clock is not the sweeper's.
/// - Nothing stops a second retention runtime from running maintenance on the
///   same shard concurrently. Candidates are leased per execution, but
///   maintenance is not.
///
/// So the check is repeated under a lock that excludes every writer that
/// could land such a row. Critically, it uses **no more than that**. It takes
/// `SHARE` on the one child partition:
///
/// - `SHARE` conflicts with `ROW EXCLUSIVE`. So nothing can INSERT, UPDATE or
///   DELETE in this partition while the proof runs. That is exactly the
///   guarantee the re-check needs. Tuple routing locks the destination
///   partition. So appends to every *other* cohort are untouched, and that is
///   all of them, because this one is closed.
/// - `SHARE` does **not** conflict with `ACCESS SHARE`, so readers are
///   untouched. That is not a nicety. The insert trigger's cross-partition
///   `(workflow_exec_id, event_id)` uniqueness check reads the partitioned
///   parent, which locks every child in `ACCESS SHARE`. An exclusive lock on
///   *any* child therefore stalls *every* append on the shard, whichever
///   cohort it belongs to.
///
/// `ACCESS EXCLUSIVE`, on the parent or on the child, would be correct and
/// unusable. `lock_timeout` bounds the wait for the lock. But
/// [`SweepOptions::exact_scan_timeout`] bounds the re-check after it, at 15
/// seconds by default. A `lock_timeout` bounds *acquiring* a lock, never
/// holding one. Take a shard that reaches tier 3, with more surviving old
/// executions than `owner_probe_cap`. That is the shape this feature exists
/// for. Every append and read on the table would queue for that whole scan,
/// once per drop attempt, on every tick.
///
/// The re-check reads the child table **directly** ([`EventScope::partition`]).
/// That keeps the proof inside the relation the lock covers. It is also
/// strictly less work: no cohort predicate, no pruning, no sibling partitions.
///
/// Only the `DROP` itself takes `ACCESS EXCLUSIVE`, on the child and on the
/// parent, to update the partition descriptor. That is a catalog change:
/// metadata-only and immediate.
///
/// Taking the child's lock before the parent's inverts the order a concurrent
/// insert uses (parent, then destination child). So an append that lands in
/// *this* closed cohort at exactly the wrong moment can deadlock with the
/// drop. So can the `SHARE`-to-`ACCESS EXCLUSIVE` upgrade at the `DROP`.
/// Postgres detects both and aborts one side. If it aborts this side, the
/// partition is reported blocked and retried next tick, as for a lock timeout.
#[cfg(feature = "db")]
pub(super) async fn drop_partition(
    conn: &mut AsyncPgConnection,
    part: &PartitionInfo,
    upper: Timestamp,
    opts: &SweepOptions,
    manifest: Option<&crate::partition_archive::PartitionManifest>,
) -> HarvestResult<DropOutcome> {
    let ms = u64::try_from(opts.lock_timeout.as_millis())
        .unwrap_or(u64::MAX)
        .max(1);
    let scan_ms = u64::try_from(opts.exact_scan_timeout.as_millis())
        .unwrap_or(u64::MAX)
        .max(1);
    let name = part.name.clone();
    let opts = *opts;
    let result = Box::pin(
        conn.transaction::<DropOutcome, HarvestError, _>(async |conn| {
            exec(conn, &format!("SET LOCAL lock_timeout = '{ms}ms'")).await?;
            // Taken explicitly, before the re-check, not left to the DROP
            // afterwards. The check must run under a lock that freezes this
            // partition's contents.
            exec(
                conn,
                &format!("LOCK TABLE {} IN SHARE MODE", quote_ident(&name)),
            )
            .await?;

            // The SAME three-tier proof, re-run under the lock, not a narrower
            // one. An earlier revision bailed out whenever more executions
            // survived than `owner_probe_cap`. That is exactly when the gate had
            // used the exact scan. So every partition that needed tier 3 was
            // rejected here, forever. Reclamation stopped entirely on
            // high-volume or legal-hold-heavy shards, the deployments this
            // feature exists for.
            if cohort_occupancy(conn, &EventScope::partition(&name), upper, &opts)
                .await?
                .is_some()
            {
                return Ok(DropOutcome::Recheck);
            }

            // Issue #2009: the export ran with no lock. `SHARE` now blocks every
            // row change, so a matching checksum proves that the export holds
            // what the drop removes. The check is one statement, bounded like
            // the exact scan, so `SHARE` is held no longer than tier 3 holds it.
            if let Some(manifest) = manifest {
                let bound = format!("{scan_ms}ms");
                let (rows, checksum) = crate::partition_archive::with_local_settings(
                    conn,
                    &[("statement_timeout", &bound), ("TimeZone", "UTC")],
                    async |conn| crate::partition_archive::locked_checksum(conn, &name).await,
                )
                .await
                .map_err(|e| match e {
                    HarvestError::Database(msg) if is_statement_timeout(&msg) => {
                        HarvestError::Database(format!("{EXPORT_CHECK_TIMEOUT_TAG}: {msg}"))
                    }
                    other => other,
                })?;
                if rows != manifest.row_count || checksum != manifest.row_checksum {
                    return Ok(DropOutcome::Changed);
                }
                // The drop log row commits with the drop, or not at all.
                crate::partition_archive::record_drop(conn, manifest).await?;
            }

            // A near-zero bound on the lock UPGRADE, separate from the bound on
            // acquiring the SHARE above, because the two cost different things.
            //
            // Waiting for `SHARE` is free to bystanders. It conflicts with
            // `ROW EXCLUSIVE`, the writers to this closed cohort, and there are
            // none. It does not conflict with `ACCESS SHARE`. So a pending
            // `SHARE` request queues nobody behind it.
            //
            // The `DROP`'s upgrade to `ACCESS EXCLUSIVE` is the opposite. Postgres
            // queues a new request behind an existing *waiter* it conflicts with,
            // not merely behind held locks. Say this upgrade waits for one long
            // history query that holds `ACCESS SHARE` on this child. Every
            // append's cross-partition uniqueness probe takes `ACCESS SHARE` on
            // every child, so it queues behind the upgrade. Whatever cohort it
            // is writing. Bounding that by `lock_timeout` would stall the whole
            // shard for two seconds per drop attempt, per tick.
            //
            // So the upgrade gets one brief attempt. The partition waits for the
            // next tick, where reclamation is bounded and retried by design.
            let upgrade_ms = ms.min(DROP_UPGRADE_TIMEOUT_MS);
            exec(conn, &format!("SET LOCAL lock_timeout = '{upgrade_ms}ms'")).await?;
            exec(
                conn,
                &format!("DROP TABLE IF EXISTS {}", quote_ident(&name)),
            )
            .await?;
            Ok(DropOutcome::Dropped)
        }),
    )
    .await;
    match result {
        Ok(outcome) => Ok(outcome),
        Err(HarvestError::Database(msg)) if msg.starts_with(EXPORT_CHECK_TIMEOUT_TAG) => {
            Ok(DropOutcome::CheckBudget)
        }
        Err(HarvestError::Database(msg)) if is_lock_timeout(&msg) || is_deadlock(&msg) => {
            Ok(DropOutcome::Recheck)
        }
        Err(HarvestError::Database(msg)) if is_statement_timeout(&msg) => {
            Ok(DropOutcome::ScanBudget)
        }
        Err(e) => Err(e),
    }
}

/// Marks a `statement_timeout` in the export check, so the caller can tell
/// it from a timeout in the ownership check.
#[cfg(feature = "db")]
const EXPORT_CHECK_TIMEOUT_TAG: &str = "harvest export check timed out";

/// What one [`drop_partition`] attempt did.
#[cfg(feature = "db")]
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum DropOutcome {
    /// The partition is gone.
    Dropped,
    /// The lock timed out, or the re-check found an owner.
    Recheck,
    /// The hash under the lock does not match the export (issue #2009).
    Changed,
    /// A query under the lock ran past its `statement_timeout`.
    ScanBudget,
    /// The export check under the lock ran past its `statement_timeout`
    /// (issue #2009).
    CheckBudget,
}

#[cfg(feature = "db")]
impl DropOutcome {
    /// The blocked reason of an attempt that did not drop.
    pub(super) const fn reason(self) -> &'static str {
        match self {
            Self::Dropped | Self::Recheck => RECHECK_REASON,
            Self::Changed => CHANGED_REASON,
            Self::ScanBudget => SCAN_BUDGET_REASON,
            Self::CheckBudget => EXPORT_CHECK_BUDGET_REASON,
        }
    }
}

/// Targeted removal of orphan rows from a cohort a straggler has pinned.
///
/// The opt-in fallback issue #958 sanctions for the non-steady-state case.
/// Deletes only rows whose owning execution no longer exists, in bounded
/// batches. So a straggler pass cannot touch a live execution's history or
/// open an unbounded transaction.
///
/// Each batch runs under `statement_timeout`, exactly like the exact
/// ownership scan this fallback runs alongside — see [`cohort_occupancy`].
/// Without it, a batch on a partition where orphans are SPARSE re-scans the
/// leading owned rows every iteration before finding one to delete. That is
/// quadratic in the partition size, and otherwise runs for as long as that
/// scan takes, inside the retention tick. A timeout is "did what it could
/// this tick, retry next" — not an error. That matches every other budget
/// in this module: what was deleted before the timeout stays deleted.
#[cfg(feature = "db")]
pub(super) async fn delete_orphan_rows(
    conn: &mut AsyncPgConnection,
    lower: Option<Timestamp>,
    upper: Timestamp,
    batch: usize,
    timeout: Duration,
    mut progress: Option<&mut (dyn FnMut() + Send)>,
) -> HarvestResult<usize> {
    let batch = i64::try_from(batch).unwrap_or(i64::MAX).max(1);
    let ms = u64::try_from(timeout.as_millis())
        .unwrap_or(u64::MAX)
        .max(1);
    // Total work per partition per tick is capped, not just per statement. The
    // inner SELECT restarts from the top of the range each iteration. Orphans
    // are SPARSE in a partition that a straggler pins. There each pass
    // re-scans the leading owned rows before it finds its batch, which is
    // quadratic in the partition size. Bounded here; the next tick continues.
    let max_batches = 16;
    let mut total = 0usize;
    for _ in 0..max_batches {
        // Each batch here can run nearly `exact_scan_timeout`
        // on its own. Sixteen of them can then run past the liveness
        // scanner's staleness threshold even though this call is itself
        // bounded progress. Ticking once per batch closes that gap the same
        // way the caller already ticks once per attempted partition.
        if let Some(cb) = &mut progress {
            cb();
        }
        // Keyed on `(id, cohort)` — the partitioned table's PRIMARY KEY — and
        // NOT on `ctid`.
        //
        // A `ctid` is unique only WITHIN one physical child table. The scan of
        // the partitioned PARENT spans every partition. Matching a `ctid`
        // there deletes any row in another partition at the same physical
        // location, including events of live executions. That is silent,
        // unbounded data loss. Testing rarely shows it, because a small corpus
        // rarely reuses a `ctid` across partitions.
        //
        // `(id, cohort)` is globally unique: one sequence feeds every
        // partition, and the key carries the partition column. So the outer
        // DELETE targets exactly the rows the inner SELECT chose. It also
        // prunes to their partition instead of scanning all of them.
        //
        // The `MINVALUE` lower bound is omitted, not substituted, as in
        // `cohort_occupancy`. The legacy partition's rows carry `-infinity`,
        // which sorts below every finite timestamptz. A finite lower bind
        // would silently match none of them.
        let sql = format!(
            "DELETE FROM harvest_events
              WHERE (id, cohort) IN (
                  SELECT e.id, e.cohort FROM harvest_events e
                   WHERE {} e.cohort < $1
                     AND NOT EXISTS (
                         SELECT 1 FROM harvest_workflow_executions x
                          WHERE x.id = e.workflow_exec_id
                     )
                   LIMIT $2
              )",
            lower.map_or(String::new(), |_| "e.cohort >= $3 AND".to_string())
        );
        // `SET LOCAL` here scopes cleanly only when this
        // call opens the outer transaction itself. Diesel implements a
        // nested `.transaction()` as a `SAVEPOINT`. `RELEASE SAVEPOINT`
        // does not undo a `SET LOCAL` made inside it. Only `ROLLBACK TO
        // SAVEPOINT` does, which the error path below gets for free
        // since the closure returns `Err` there. A caller that already
        // had `conn` inside a transaction would see `statement_timeout`
        // stay pinned to `{ms}ms` for the rest of it on the success
        // path. Capture the prior value first and restore it, inside
        // this same savepoint, before returning.
        let result = Box::pin(conn.transaction::<usize, HarvestError, _>(async |conn| {
            let prior = diesel::sql_query("SELECT current_setting('statement_timeout') AS v")
                .get_result::<TextRow>(conn)
                .await
                .map_err(database_error)?
                .v;
            exec(conn, &format!("SET LOCAL statement_timeout = '{ms}ms'")).await?;
            let query = diesel::sql_query(sql)
                .bind::<Timestamptz, _>(upper.to_diesel())
                .bind::<BigInt, _>(batch);
            let deleted = if let Some(lower) = lower {
                query
                    .bind::<Timestamptz, _>(lower.to_diesel())
                    .execute(conn)
                    .await
            } else {
                query.execute(conn).await
            }
            .map_err(database_error)?;
            exec(
                conn,
                &format!(
                    "SET LOCAL statement_timeout = '{}'",
                    prior.replace('\'', "''")
                ),
            )
            .await?;
            Ok(deleted)
        }))
        .await;
        let deleted = match result {
            Ok(n) => n,
            // Fail safe toward "stop here". The rows this pass already
            // deleted in earlier batches stay deleted. The rest of this
            // partition is retried next tick — the same direction every
            // other budget in this module fails in.
            Err(HarvestError::Database(msg)) if is_statement_timeout(&msg) => break,
            Err(e) => return Err(e),
        };
        total += deleted;
        if deleted == 0 || i64::try_from(deleted).unwrap_or(i64::MAX) < batch {
            break;
        }
    }
    Ok(total)
}
