//! The terminal-task, orphan-blob and partition maintenance passes.

use std::collections::BTreeMap;
#[cfg(feature = "db")]
use std::collections::HashMap;
use std::sync::Arc;

use jiff::Timestamp;
#[cfg(feature = "db")]
use tokio_util::sync::CancellationToken;

#[cfg(feature = "db")]
use crate::shard::ShardedDbPool;
#[cfg(feature = "db")]
use crate::telemetry::MetricsRecorder;
use crate::types::ShardId;

use super::config::MAX_MAX_AGE;
use super::config::MIN_PAYLOAD_ORPHAN_GRACE;
use super::config::MIN_TERMINAL_TASK_RETENTION;
use super::config::RetentionConfig;
use super::monitor::RetentionMonitor;
use super::monitor::TerminalTaskGcOutcome;

/// One shard's persisted sweep-resume state. Carried between ticks the
/// same way `resume_cursors` itself is: local to the retention task,
/// never read back from the monitor's reported snapshot.
///
/// Review finding: `resume_after` alone lets a backlog skip a blocked
/// partition forever. That happens whenever the backlog grows at least
/// as fast as the per-tick budget can attempt one -- see
/// [`crate::partition::SweepOutcome::catch_up_target`]. `catch_up_target`,
/// once a catch-up cycle starts, anchors it to the fixed instant that
/// cycle must reach. It is threaded straight through to
/// [`crate::partition::maintain_with_progress`] alongside `resume_after`.
#[cfg(feature = "db")]
#[derive(Debug, Clone, Copy, Default)]
pub(super) struct PartitionSweepCursor {
    resume_after: Option<Timestamp>,
    catch_up_target: Option<Timestamp>,
}

/// One terminal-task janitor pass over every database (issue #1811).
///
/// The pass is best-effort per database. A failed database is reported and
/// retried next tick. Under `dry_run`, the pass is a read-only preview and
/// records no metric. A pass that fails after some batches committed still
/// reports and meters those rows. Shutdown takes effect at the next database
/// boundary, or during a connection checkout. No statement is open at either
/// point.
#[cfg(feature = "db")]
pub(super) async fn run_terminal_task_pass(
    pools: &ShardedDbPool,
    config: &RetentionConfig,
    monitor: &RetentionMonitor,
    metrics: &dyn MetricsRecorder,
    shutdown: &CancellationToken,
) {
    let Some(age) = config.terminal_task_retention() else {
        return;
    };
    // `spawn` does not call `validate`, so the pass checks the bounds itself.
    // A sub-floor age would delete rows that finished moments ago. An age out
    // of range skips the pass, and each shard reports why.
    let cutoff = (MIN_TERMINAL_TASK_RETENTION..=MAX_MAX_AGE)
        .contains(&age)
        .then(|| jiff::SignedDuration::try_from(age).ok())
        .flatten()
        .and_then(|age| Timestamp::now().checked_sub(age).ok());
    let Some(cutoff) = cutoff else {
        let error = format!(
            "terminal_task_retention of {}s is out of range ({}s to {}s); the pass is skipped",
            age.as_secs(),
            MIN_TERMINAL_TASK_RETENTION.as_secs(),
            MAX_MAX_AGE.as_secs()
        );
        tracing::warn!(error = %error, "harvest terminal-task janitor skipped");
        for shard in pools.shard_ids() {
            monitor.update_terminal_tasks(
                shard,
                TerminalTaskGcOutcome::failed(error.clone(), config.dry_run),
            );
        }
        return;
    };
    // One pass per physical database. Aliased shards share one database, and
    // `harvest_task_queue` has no shard column, so a pass per alias would
    // spend the budget once per alias.
    for (pool, shards) in pools.pool_groups() {
        if shutdown.is_cancelled() {
            return;
        }
        let mut by_state = BTreeMap::new();
        // Deadpool has no acquire timeout. Race the checkout against shutdown,
        // so a saturated pool cannot hold shutdown open. No statement is open
        // yet, so returning here abandons nothing.
        let checkout = tokio::select! {
            () = shutdown.cancelled() => return,
            result = crate::replication::fenced_checkout(pool) => result,
        };
        let result = match checkout {
            Ok(mut conn) => crate::queue::sweep_terminal_tasks_into(
                &mut conn,
                cutoff,
                config.batch_size,
                config.dry_run,
                &mut by_state,
            )
            .await
            .map_err(|err| err.to_string()),
            Err(err) => Err(err.to_string()),
        };
        // Real deletes only. A preview is a forecast.
        if !config.dry_run {
            for (state, count) in &by_state {
                metrics.record_terminal_tasks_deleted(state, *count);
            }
        }
        let outcome = match result {
            Ok(()) => TerminalTaskGcOutcome::deleted(by_state, config.dry_run),
            Err(error) => TerminalTaskGcOutcome::partial(by_state, error, config.dry_run),
        };
        if let Some(error) = &outcome.error {
            tracing::warn!(
                shards = ?shards,
                deleted = outcome.deleted,
                error = %error,
                "harvest terminal-task janitor failed"
            );
        } else if outcome.deleted > 0 {
            tracing::info!(
                shards = ?shards,
                rows = outcome.deleted,
                dry_run = config.dry_run,
                "harvest terminal-task janitor pass"
            );
        }
        // Each alias reports the one database-wide pass.
        for shard in shards {
            monitor.update_terminal_tasks(shard, outcome.clone());
        }
    }
}

/// The most store pages one tick of the orphaned-blob sweep reads (issue
/// #2123). The cursor carries a larger listing across ticks.
#[cfg(feature = "db")]
const PAYLOAD_ORPHAN_PAGES_PER_TICK: usize = 100;

/// State the retention loop keeps for the orphaned-blob sweep (issue #2123).
#[cfg(feature = "db")]
#[derive(Debug, Default)]
pub(super) struct OrphanSweepState {
    /// Where the previous tick stopped.
    cursor: Option<String>,
    /// The sweep cannot run. The loop logged why once and skips it now.
    pub(super) disabled: bool,
}

/// One orphaned-blob sweep pass (issue #2123).
///
/// The pass reads at most [`PAYLOAD_ORPHAN_PAGES_PER_TICK`] pages. A store
/// that cannot list, a missing store and a grace period out of range each
/// disable the pass. The pass logs the reason once.
#[cfg(feature = "db")]
pub(super) async fn run_orphan_blob_pass(
    pools: &ShardedDbPool,
    config: &RetentionConfig,
    offloader: Option<&Arc<crate::payload_store::PayloadOffloader>>,
    state: &mut OrphanSweepState,
    metrics: &dyn MetricsRecorder,
    shutdown: &CancellationToken,
) {
    use crate::payload_orphans::{OrphanSweep, OrphanSweepOptions, sweep_orphaned_blobs};

    let Some(grace) = config.payload_orphan_grace() else {
        return;
    };
    if state.disabled {
        return;
    }
    let Some(offloader) = offloader else {
        tracing::warn!("harvest orphan blob sweep is off: no payload store is configured");
        state.disabled = true;
        return;
    };
    if !(MIN_PAYLOAD_ORPHAN_GRACE..=MAX_MAX_AGE).contains(&grace) {
        tracing::warn!(
            grace_secs = grace.as_secs(),
            min_secs = MIN_PAYLOAD_ORPHAN_GRACE.as_secs(),
            max_secs = MAX_MAX_AGE.as_secs(),
            "harvest orphan blob sweep is off: the grace period is out of range"
        );
        state.disabled = true;
        return;
    }
    let options = OrphanSweepOptions {
        grace,
        page_budget: PAYLOAD_ORPHAN_PAGES_PER_TICK,
        dry_run: config.dry_run,
        cursor: state.cursor.take(),
        call_timeout: config.archival_timeout(),
    };
    match sweep_orphaned_blobs(offloader.store().as_ref(), pools, &options, shutdown).await {
        OrphanSweep::Unsupported => {
            tracing::warn!(
                store_id = offloader.store_id(),
                "harvest orphan blob sweep is off: the payload store cannot list"
            );
            state.disabled = true;
        }
        OrphanSweep::Swept(report) => {
            // A failed pass restarts from the top. The cursor may be stale.
            state.cursor = report.next_cursor.filter(|_| report.error.is_none());
            if !config.dry_run {
                for (outcome, count) in [
                    ("found", report.found),
                    ("deleted", report.deleted),
                    ("failed", report.failed),
                ] {
                    if count > 0 {
                        metrics.record_payload_orphans(offloader.store_id(), outcome, count);
                    }
                }
            }
            if let Some(error) = &report.error {
                tracing::warn!(error = %error, "harvest orphan blob sweep stopped early");
            }
            if report.found > 0 {
                tracing::info!(
                    found = report.found,
                    deleted = report.deleted,
                    failed = report.failed,
                    dry_run = config.dry_run,
                    "harvest orphan blob sweep pass"
                );
            }
        }
    }
}

/// Open the fence for one partition-maintenance pass, or `None` to skip the
/// shard (issue #1823).
///
/// A fenced process must not create or drop partitions on a shard another
/// region owns. The guard holds a commit-order barrier for the whole pass,
/// across its several transactions. With no pin, it opens no connection. A
/// fenced shard is reported as failed.
#[cfg(feature = "db")]
async fn partition_pass_fence(
    pools: &ShardedDbPool,
    shard: crate::types::ShardId,
    monitor_task: &RetentionMonitor,
    tick_fenced: bool,
) -> Option<Vec<crate::replication::FencePassGuard>> {
    // Inside a retention tick, the tick's barrier covers this pass. A second
    // guard here could queue behind a waiting bump and stall it.
    if tick_fenced {
        return Some(Vec::new());
    }
    // The pass changes tables that every logical shard on this database
    // shares, so it guards every pin colocated here too. A single pool names
    // its shard through the default pin, as `begin_fenced_tick` does.
    let fence_key = if pools.len() == 1 {
        crate::types::ShardId::UNENCODED
    } else {
        shard
    };
    match crate::replication::begin_fenced_group(pools.pool_for(shard), fence_key).await {
        Ok(guards) => Some(guards),
        Err(error) => {
            tracing::warn!(
                shard = %shard,
                error = %error,
                "harvest event-partition maintenance skipped: this process is fenced"
            );
            monitor_task.update_partitions(
                shard,
                crate::partition::MaintenanceOutcome::failed(error.to_string()),
            );
            None
        }
    }
}

/// One pass of engine-automated partition maintenance (issue #958, AC8):
/// `ensure_partitions`, the reclamation sweep, and the DEFAULT-partition
/// drain, for every shard.
///
/// `maintain` probes the layout first. It is a no-op on the
/// (overwhelmingly common) unpartitioned shard. A deployment that has not
/// opted in pays one cheap catalog query per call and nothing else.
///
/// Best-effort and per-shard: a shard whose maintenance fails logs and is
/// retried next call. It must never fail the caller's own work, because
/// history retention and reclamation are independent.
///
/// Called from two places. One call happens directly, the moment
/// [`RetentionRuntime::spawn`](crate::retention::RetentionRuntime::spawn)'s background task starts — see the review
/// finding at that call site for why. The other runs unconditionally on
/// every iteration of that task's own tick loop, deliberately after the
/// candidate loop there. A cohort only becomes droppable once that loop
/// has archived, summarized and deleted its executions.
#[cfg(feature = "db")]
#[allow(clippy::too_many_arguments)]
#[allow(clippy::too_many_lines)]
pub(super) async fn run_partition_maintenance_pass(
    pools: &ShardedDbPool,
    config: &RetentionConfig,
    monitor_task: &RetentionMonitor,
    resume_cursors: &mut HashMap<ShardId, PartitionSweepCursor>,
    metrics: &dyn MetricsRecorder,
    owner: crate::scanner_health::ScannerOwner,
    shutdown: &CancellationToken,
    tick_fenced: bool,
    partition_archiver: Option<&Arc<dyn crate::partition_archive::PartitionArchiver>>,
) {
    if !config.partitions.enabled {
        return;
    }
    let mut sweep_opts = config.partitions.sweep_options();
    // `dry_run` means "do not destroy data". It must NOT stop partition
    // CREATION: `ensure_partitions` and `drain_default` delete nothing.
    // Dry-run retention is a common posture during rollout. Without this,
    // such a deployment stops extending the lookahead window. After a few days,
    // every append goes to the DEFAULT partition indefinitely. Only the
    // sweep is suppressed, by giving it a zero drop budget.
    if config.dry_run {
        sweep_opts.max_drops = 0;
        sweep_opts.straggler_grace = None;
    }
    for (shard, pool) in pools.iter_shards() {
        // Checked here, between shards, never inside one. No transaction
        // is open at this point, so returning here can never abandon one
        // mid-flight the way racing this whole pass with `select!` used
        // to. The shard already in progress always finishes.
        if shutdown.is_cancelled() {
            return;
        }
        // Review finding: a single tick after this whole pass finishes
        // is not enough. Enough shards hitting the 15-second exact-scan
        // timeout on a blocked partition can make the whole pass run
        // longer than the scanner's own staleness threshold. `/admin/
        // preflight` would then see it as stale or wedged for the
        // entire pass, not just before it starts.
        //
        // Ticking once per shard here is bounded progress. Proof of
        // life, spaced no farther apart than one shard's worth of work,
        // however long the whole pass takes.
        crate::scanner_health::record_scanner_tick(metrics, owner);
        // Review finding: a saturated pool can leave this `.await`
        // waiting far longer than the shard-boundary check above
        // accounts for. Deadpool applies no acquisition timeout here.
        // No transaction is open yet, so racing it against `shutdown`
        // is exactly as safe as the shard-boundary check: returning
        // here can never abandon one mid-flight.
        let mut conn = tokio::select! {
            () = shutdown.cancelled() => return,
            result = crate::replication::fenced_checkout(pool) => match result {
                Ok(conn) => conn,
                Err(error) => {
                    // Never silent. An unreachable shard gets no lookahead
                    // partitions and no reclamation. The operator must tell
                    // that apart from "nothing to do".
                    tracing::warn!(
                        shard = %shard,
                        error = %error,
                        "harvest event-partition maintenance could not acquire a connection"
                    );
                    monitor_task.update_partitions(
                        shard,
                        crate::partition::MaintenanceOutcome::failed(error.to_string()),
                    );
                    continue;
                }
            },
        };
        // Held until this shard's pass ends, so a bump cannot commit while
        // the pass writes. See `crate::replication::FencePassGuard`.
        let Some(fence) = partition_pass_fence(pools, shard, monitor_task, tick_fenced).await
        else {
            continue;
        };
        // Review finding: a standalone probe used to run here, before
        // calling `maintain` below. That told an unpartitioned shard
        // apart from one that ran and did nothing (issue #1270 item 6).
        // It worked, but raced `maintain`'s OWN internal probe. A
        // `disable_partitioning` (or `enable_partitioning`) commit
        // landing between the two could make them disagree. This loop
        // then reported whichever one ran here, not the one the
        // maintenance pass below actually acted on. `outcome.partitioned`
        // is sourced from `maintain`'s own probe, the one that actually
        // gates its work, so branching on it below cannot disagree with
        // what just ran. `maintain` is unconditionally safe to call on
        // an unpartitioned shard: one cheap catalog query, nothing
        // else. Removing this separate probe costs nothing.
        //
        // Review finding: a fixed oldest-first sweep, restarted from
        // scratch every tick, cannot converge past a permanently blocked
        // oldest run of partitions — see
        // `crate::partition::SweepOutcome::next_resume`. Read back the
        // cursor this shard's own last pass left. A truncated pass then
        // picks up where it stopped, instead of re-spending its whole
        // budget proving the same oldest partitions blocked, tick after
        // tick.
        //
        // Review finding: kept in `resume_cursors`, a map local to this
        // task, deliberately NOT read back from the monitor's stored
        // outcome. The history-retention phase's own `monitor_task.update`
        // (elsewhere in this loop) replaces a shard's whole
        // `RetentionTickResult`. It does that with a fresh default
        // whenever a history age is configured -- the common case. That
        // wipes `partition_maintenance` back to `None` before this pass
        // ever read it.
        //
        // `scan_cursors` above solves the identical problem for history
        // retention the same way. Local state this task owns outright,
        // untouched by anything that replaces the monitor's reported
        // snapshot.
        let cursor = resume_cursors.get(&shard).copied().unwrap_or_default();
        // Review finding: a tick recorded once before this whole shard's
        // maintenance pass is not bounded progress either. A single shard
        // can spend `max_attempts` partitions at `exact_scan_timeout` each,
        // long enough on its own to cross the staleness threshold. Ticking
        // once per partition the sweep attempts closes that gap.
        let mut tick_partition = || crate::scanner_health::record_scanner_tick(metrics, owner);
        // Review finding: a single `now` shared across every shard in this
        // pass goes stale under a slow earlier shard. A shard maintained
        // late can then compute lookahead partitions against a clock that
        // is already behind. Its true current cohort then stays uncovered
        // until the next tick. Read the clock fresh, right before this
        // shard's own call.
        let now = Timestamp::now();
        // A lost fence session stops the pass. See
        // `crate::replication::run_fenced_pass`.
        let maintained = crate::replication::run_fenced_pass(&fence, async {
            // Issue #1823: the connection predates the pass, so it joins it.
            // A lost guard then ends its backend.
            let _member = crate::replication::join_fenced_pass(pool, &mut conn).await;
            // Issue #2009: with an archiver, each drop waits for a checked
            // export. The shard ID goes into each key. A dry run drops
            // nothing, so it takes no archiver. An exporting pass would
            // write the marker, and the marker outlives the dry run.
            let export = partition_archiver
                .filter(|_| !config.dry_run)
                .map(|archiver| {
                    crate::partition_archive::PartitionExport::new(
                        Arc::clone(archiver),
                        shard.as_i32(),
                    )
                    .with_io_timeout(config.archival_timeout())
                });
            crate::partition::maintain_exporting(
                &mut conn,
                now,
                config.partitions.lookahead_cohorts,
                &sweep_opts,
                cursor.resume_after,
                cursor.catch_up_target,
                export.as_ref(),
                &mut tick_partition,
            )
            .await
        })
        .await;
        // A stopped pass can leave a transaction open. Closing the
        // connection makes the server roll it back.
        let maintained = maintained.unwrap_or_else(|lost| {
            drop(deadpool::managed::Object::take(conn.into_pooled()));
            Err(lost)
        });
        match maintained {
            Ok(outcome) if outcome.partitioned == Some(false) => {
                // `outcome.partitioned` comes from `maintain`'s own
                // probe, the same one that gated its (empty) pass below
                // -- see the review finding above. A shard that reverted
                // via `harvest partition disable` (or never converted)
                // must not keep showing its last outcome from before
                // that. Its resume cursor goes with it. A later `enable`
                // starts a fresh partition set at fresh cohort instants,
                // all later than anything this stale cursor could name.
                //
                // `Ok` only ever carries `Some(_)`. `None` is reserved
                // for `MaintenanceOutcome::failed`, on the `Err` arm
                // below. So this guard leaves no other case for the
                // plain `Ok(outcome)` arm to handle but `Some(true)`.
                monitor_task.clear_partitions(shard);
                resume_cursors.remove(&shard);
            }
            Ok(outcome) => {
                // `blocked` is in the condition deliberately. The
                // steady-state failure is nothing created (the window is
                // already covered), nothing dropped, everything blocked.
                // An operator needs to see that state. A log only on
                // progress makes it the one state with no output at all.
                if !outcome.created.is_empty()
                    || !outcome.sweep.dropped.is_empty()
                    || !outcome.sweep.blocked.is_empty()
                    || outcome.drained > 0
                {
                    tracing::info!(
                        shard = %shard,
                        created = outcome.created.len(),
                        dropped = outcome.sweep.dropped.len(),
                        blocked = outcome.sweep.blocked.len(),
                        drained = outcome.drained,
                        straggler_rows = outcome.sweep.straggler_rows_deleted,
                        "harvest event-partition maintenance"
                    );
                }
                resume_cursors.insert(
                    shard,
                    PartitionSweepCursor {
                        resume_after: outcome.sweep.next_resume,
                        catch_up_target: outcome.sweep.catch_up_target,
                    },
                );
                monitor_task.update_partitions(shard, outcome);
            }
            Err(err) => {
                tracing::warn!(
                    shard = %shard,
                    error = %err,
                    "harvest event-partition maintenance failed"
                );
                // Reported, not just logged: without this a
                // permanently-failing shard is indistinguishable from one
                // that never opted in, because both show
                // `partition_maintenance: null`.
                monitor_task.update_partitions(
                    shard,
                    crate::partition::MaintenanceOutcome::failed(err.to_string()),
                );
            }
        }
    }
}
