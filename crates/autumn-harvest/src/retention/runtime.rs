//! The retention runtime, its hooks and the background loop.

use std::sync::Arc;
#[cfg(feature = "db")]
use std::{collections::HashMap, time::Instant};

#[cfg(feature = "db")]
use futures::future::join_all;
use jiff::Timestamp;
#[cfg(feature = "db")]
use tokio::sync::mpsc;
#[cfg(feature = "db")]
use tokio::task::JoinHandle;
#[cfg(feature = "db")]
use tokio_util::sync::CancellationToken;

#[cfg(feature = "db")]
use crate::prepared_loop::PreparedLoop;
#[cfg(feature = "db")]
use crate::shard::ShardedDbPool;
#[cfg(feature = "db")]
use crate::telemetry::MetricsRecorder;
use crate::types::ShardId;

use super::archiver::HistoryArchiver;
use super::audit::purge_audit_records_across_shards;
use super::config::RetentionConfig;
use super::monitor::RateLimitBucketGcOutcome;
use super::monitor::RetentionMonitor;
use super::monitor::RetentionTickResult;
use super::passes::PartitionSweepCursor;
use super::passes::run_orphan_blob_pass;
use super::passes::run_partition_maintenance_pass;
use super::passes::run_terminal_task_pass;
use super::scan::RetentionScanCursor;
use super::summaries::purge_expired_summaries;
use super::summaries::purge_expired_trigger_fires;
use super::tick::run_shard_tick;
use crate::payload_orphans::OrphanSweepState;

/// Represents the running background task that processes retention policies.
///
/// **Why does this exist?**
/// Provides a handle to control and monitor the active background retention job.
/// It encapsulates the background tokio task, the cancellation token for graceful shutdown,
/// and the channel used to force immediate retention sweeps.
#[cfg(feature = "db")]
pub struct RetentionRuntime {
    shutdown: CancellationToken,
    trigger_tx: mpsc::Sender<()>,
    handle: JoinHandle<()>,
    monitor: RetentionMonitor,
}

/// A retention janitor loop that is built but not yet running.
///
/// [`RetentionRuntime::prepare_with_hooks`] builds it. Its monitor and its
/// trigger work before the loop runs. A trigger sent before then runs at the
/// first tick.
#[cfg(feature = "db")]
#[derive(Debug)]
#[must_use = "a prepared janitor does nothing until it runs"]
pub struct PreparedRetention {
    task: PreparedLoop,
    trigger_tx: mpsc::Sender<()>,
    monitor: RetentionMonitor,
}

#[cfg(feature = "db")]
impl PreparedRetention {
    /// The monitor of this janitor.
    #[must_use]
    pub fn monitor(&self) -> RetentionMonitor {
        self.monitor.clone()
    }

    /// The channel that asks the janitor for an immediate tick.
    #[must_use]
    pub fn trigger_sender(&self) -> mpsc::Sender<()> {
        self.trigger_tx.clone()
    }

    /// Run the loop in the current task until `host` is cancelled.
    ///
    /// The loop stops at its next safe point and returns. See
    /// [`PreparedLoop::run`].
    pub async fn run(self, host: CancellationToken) {
        self.task.run(host).await;
    }

    /// Spawn the loop on a new Tokio task.
    #[must_use]
    pub fn spawn(self) -> RetentionRuntime {
        let (shutdown, handle) = self.task.spawn();
        RetentionRuntime {
            shutdown,
            trigger_tx: self.trigger_tx,
            handle,
            monitor: self.monitor,
        }
    }
}

/// The optional hooks a [`RetentionRuntime`] calls.
///
/// Start from [`RetentionHooks::default`] and add hooks with the `with_*`
/// calls. The struct is `non_exhaustive`, so a new hook is not a breaking
/// change.
#[cfg(feature = "db")]
#[derive(Clone, Default)]
#[non_exhaustive]
pub struct RetentionHooks {
    /// Gets each run's history before retention deletes the run.
    pub archiver: Option<Arc<dyn HistoryArchiver>>,
    /// Inflates offloaded payloads for the archive, and collects their blobs.
    pub offloader: Option<Arc<crate::payload_store::PayloadOffloader>>,
    /// Gets each aged event partition before the sweep drops it (issue #2009).
    pub partition_archiver: Option<Arc<dyn crate::partition_archive::PartitionArchiver>>,
}

#[cfg(feature = "db")]
impl RetentionHooks {
    /// Set the history archiver.
    #[must_use]
    pub fn with_archiver(mut self, archiver: Option<Arc<dyn HistoryArchiver>>) -> Self {
        self.archiver = archiver;
        self
    }

    /// Set the payload offloader.
    #[must_use]
    pub fn with_offloader(
        mut self,
        offloader: Option<Arc<crate::payload_store::PayloadOffloader>>,
    ) -> Self {
        self.offloader = offloader;
        self
    }

    /// Set the partition archiver (issue #2009).
    #[must_use]
    pub fn with_partition_archiver(
        mut self,
        archiver: Option<Arc<dyn crate::partition_archive::PartitionArchiver>>,
    ) -> Self {
        self.partition_archiver = archiver;
        self
    }
}

#[cfg(feature = "db")]
impl std::fmt::Debug for RetentionHooks {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("RetentionHooks")
            .field("archiver", &self.archiver.is_some())
            .field("offloader", &self.offloader.is_some())
            .field("partition_archiver", &self.partition_archiver.is_some())
            .finish()
    }
}

#[cfg(feature = "db")]
impl RetentionRuntime {
    /// Returns `None` when nothing in `config` is enabled.
    ///
    /// A config can be enabled for a reason other than a history horizon.
    /// Partition maintenance (issue #958), the idle rate-limit-bucket GC
    /// (issue #1127) and the terminal-task janitor (issue #1811) each spawn
    /// the runtime on their own. So an unset `max_age` is an ordinary,
    /// fully-supported state here. The history-retention phase is gated on
    /// `loosest_cutoff_age()` and is simply skipped.
    #[must_use]
    pub fn spawn(
        pools: ShardedDbPool,
        config: RetentionConfig,
        metrics: Arc<dyn MetricsRecorder>,
        archiver: Option<Arc<dyn HistoryArchiver>>,
        offloader: Option<Arc<crate::payload_store::PayloadOffloader>>,
    ) -> Option<Self> {
        Self::spawn_inner(
            pools,
            config,
            metrics,
            RetentionHooks::default()
                .with_archiver(archiver)
                .with_offloader(offloader),
        )
    }

    /// The same as [`Self::spawn`], with every hook in one struct.
    ///
    /// Use it to set a partition archiver (issue #2009).
    #[must_use]
    pub fn spawn_with_hooks(
        pools: ShardedDbPool,
        config: RetentionConfig,
        metrics: Arc<dyn MetricsRecorder>,
        hooks: RetentionHooks,
    ) -> Option<Self> {
        Self::spawn_inner(pools, config, metrics, hooks)
    }

    fn spawn_inner(
        pools: ShardedDbPool,
        config: RetentionConfig,
        metrics: Arc<dyn MetricsRecorder>,
        hooks: RetentionHooks,
    ) -> Option<Self> {
        Self::prepare_with_hooks(pools, config, metrics, hooks).map(PreparedRetention::spawn)
    }

    /// Build the janitor loop of [`Self::spawn_with_hooks`], but do not spawn
    /// it.
    ///
    /// Returns `None` when nothing in `config` is enabled. The caller runs the
    /// loop with [`PreparedRetention::run`], or spawns it with
    /// [`PreparedRetention::spawn`].
    #[must_use]
    #[allow(clippy::too_many_lines)]
    pub fn prepare_with_hooks(
        pools: ShardedDbPool,
        config: RetentionConfig,
        metrics: Arc<dyn MetricsRecorder>,
        hooks: RetentionHooks,
    ) -> Option<PreparedRetention> {
        let RetentionHooks {
            archiver,
            offloader,
            partition_archiver,
        } = hooks;
        // Issue #2009: an export turns the straggler delete off, because no
        // export holds the rows it removes. `try_build` refuses the pair, but
        // a direct caller can still set both.
        if partition_archiver.is_some() && config.partitions.straggler_grace_secs.is_some() {
            tracing::warn!(
                "partitions.straggler_grace_secs has no effect with a partition archiver; \
                 the sweep skips straggler deletes while it exports"
            );
        }
        if !config.enabled() {
            return None;
        }
        // Foot-gun warning (issue #752). With a BOUNDED summary horizon at or
        // below the global history horizon, the GC takes a demoted summary
        // almost at once, so tiering buys nothing. Non-fatal, because the
        // operator may want a tiny summary window. It gets a one-time startup
        // warning.
        if let (Some(summary_age), Some(max_age)) = (config.summary_age(), config.max_age())
            && summary_age <= max_age
        {
            tracing::warn!(
                summary_age_secs = summary_age.as_secs(),
                history_max_age_secs = max_age.as_secs(),
                "harvest summary-retention horizon is <= the history-retention horizon; \
                 summaries will be GC'd almost immediately after creation — set a longer \
                 summary horizon (or Unbounded) for tiering to be useful"
            );
        }
        let monitor = RetentionMonitor::new(config.clone(), pools.shard_ids().into_iter());
        let shutdown = CancellationToken::new();
        let shutdown_task = shutdown.clone();
        let monitor_task = monitor.clone();
        let (trigger_tx, mut trigger_rx) = mpsc::channel(1);
        let task = async move {
            // Issue #797: declare the loop before its first iteration so the
            // `scanner_liveness` check expects it and grants it boot grace.
            // The loop declares itself when it starts. A prepared loop that
            // never runs then leaves no entry behind.
            let owner = crate::scanner_health::register_scanner(
                metrics.as_ref(),
                crate::scanner_health::Scanner::Retention,
                config.tick_interval(),
            );
            let mut scan_cursors: HashMap<ShardId, Option<RetentionScanCursor>> = HashMap::new();
            // See `run_partition_maintenance_pass`'s review finding on
            // `resume_cursors`. Local state this task owns outright, for
            // the identical reason `scan_cursors` above is local rather
            // than read back from the monitor.
            let mut partition_resume_cursors: HashMap<ShardId, PartitionSweepCursor> =
                HashMap::new();
            // Issue #2123: local state for the orphaned-blob sweep.
            let mut orphan_sweep = OrphanSweepState::default();
            // Issue #1270 item 5: run partition maintenance immediately
            // rather than waiting a full `tick_interval` (an hour, by
            // default). A shard that restarts after being offline longer
            // than its lookahead window has no covering partition until
            // the first pass runs. Every append meanwhile lands in the
            // DEFAULT partition, whose later drain is the disruptive path
            // this module exists to avoid.
            //
            // Review finding: this used to be done by pre-loading the
            // shared trigger channel before the loop started. The very
            // first tick would then win the race against `sleep`. That
            // ran the WHOLE janitor tick on every restart. That means
            // history archival/deletion plus the audit, schedule, summary
            // and rate-limit purges, across every shard. A fleet whose
            // processes restart together turns that into a coordinated
            // scan/delete stampede. It does this even when
            // `tick_interval` was deliberately set long to avoid exactly
            // that. Calling the maintenance pass directly here, before
            // the loop and its channel even exist, gets the same
            // immediacy without touching that channel at all. So it can
            // never coalesce with, or crowd out, an operator's own
            // `run_now()`, which still gets a full tick as documented.
            //
            // Review finding: checked cooperatively, not raced with
            // `select!`. Racing this whole pass against cancellation used
            // to abort it by dropping its future at an arbitrary await
            // point. That point can land inside one of its own
            // transactions, the DEFAULT-partition drain for one. A
            // dropped future sends no ROLLBACK, so the checked-out
            // connection could return to the pool with a transaction,
            // and the locks it holds, still open.
            // `run_partition_maintenance_pass` checks `shutdown` itself,
            // between shards, where no transaction is ever open. A
            // blocked partitioned shard can still spend up to
            // `max_attempts` ownership probes at `exact_scan_timeout`
            // each -- minutes, at the defaults. The shard already in
            // progress always finishes clean. Shutdown takes effect at
            // the next shard boundary rather than waiting out every
            // remaining shard.
            //
            // Review finding: this early return must still deregister,
            // same as the graceful-stop path at the loop's own exit
            // below. Skipping it here would leave this owner in the
            // process-global liveness registry forever, aging into
            // `Wedged`. A replacement runtime could then start up
            // healthy while this registry entry keeps `/admin/preflight`
            // unhappy anyway.
            run_partition_maintenance_pass(
                &pools,
                &config,
                &monitor_task,
                &mut partition_resume_cursors,
                metrics.as_ref(),
                owner,
                &shutdown_task,
                false,
                partition_archiver.as_ref(),
            )
            .await;
            if shutdown_task.is_cancelled() {
                crate::scanner_health::deregister_scanner(owner);
                return;
            }
            // A trailing tick for the degenerate case the per-shard tick
            // inside the pass does not cover: zero configured shards. The
            // loop above never ran at all in that case. `register_scanner`
            // seeds the liveness series at registration time, not at this
            // instant. A shardless pass has no other chance to prove the
            // process is alive before the main loop's own first
            // iteration.
            crate::scanner_health::record_scanner_tick(metrics.as_ref(), owner);
            loop {
                tokio::select! {
                    () = shutdown_task.cancelled() => break,
                    () = tokio::time::sleep(config.tick_interval()) => {},
                    Some(()) = trigger_rx.recv() => {
                        while trigger_rx.try_recv().is_ok() {}
                    }
                }

                // Issue #1823: every pass of the tick deletes or updates
                // rows, so the tick holds a fence barrier on each pinned
                // shard. A fenced process skips the tick. A lost barrier
                // stops the tick before its next write.
                let tick_fence = match crate::replication::begin_fenced_tick(&pools).await {
                    Ok(guards) => guards,
                    Err(error) => {
                        tracing::warn!(
                            error = %error,
                            "harvest retention tick skipped: this process is fenced"
                        );
                        crate::scanner_health::record_scanner_tick(metrics.as_ref(), owner);
                        continue;
                    }
                };
                let tick = async {
                    // Workflow-history retention: runs when the global max_age OR
                    // any per-workflow-type override is configured (issue #737).
                    // Resolve the loosest cutoff age up front. `None` here means
                    // no retention age is configured, the common case. As a
                    // fail-safe, it also means the loosest age is unrepresentable
                    // as a `jiff::SignedDuration`. That is unreachable for validated
                    // ages: MAX_MAX_AGE ≪ the range of a jiff timestamp. In the
                    // fail-safe case the workflow-history phase is skipped this
                    // tick and everything is retained. A zero cutoff would make
                    // `loose_cutoff == now` and over-select nearly every completed
                    // row. The audit/schedule purges below still run.
                    if config
                        .loosest_cutoff_age()
                        .and_then(|age| jiff::SignedDuration::try_from(age).ok())
                        .is_some()
                    {
                        // Phase-active gate (issue #737). The `and_then(from_std)`
                        // above is the fail-safe guard from commit 34ddb62. If the
                        // loosest configured age is unrepresentable as a
                        // `jiff::SignedDuration` (unreachable for validated ages), the
                        // whole workflow-history phase is skipped this tick. It does
                        // not over-select. Compute `now` once, so the SQL predicate
                        // of every shard and each per-candidate resolution share one
                        // clock. `run_shard_tick` pushes the exact per-type cutoffs
                        // into the SELECT (PR #990). There is no single "loose
                        // cutoff" SQL bind any more.
                        let now = Timestamp::now();
                        // A single pool names its shard through the default pin,
                        // as `begin_fenced_tick` does (issue #1823).
                        let single_pool = pools.len() == 1;
                        // Each shard tick checks a released blob against
                        // every shard, so it borrows the whole pool set.
                        let all_pools = &pools;
                        let tick_futures = pools.iter_shards().map(|(shard, pool)| {
                            let pool = pool.clone();
                            let config = config.clone();
                            let metrics = Arc::clone(&metrics);
                            let archiver = archiver.clone();
                            let offloader = offloader.clone();
                            let cursor = scan_cursors.get(&shard).copied().flatten();
                            async move {
                                let started = Instant::now();
                                let fence_key = if single_pool {
                                    ShardId::UNENCODED
                                } else {
                                    shard
                                };
                                let tick = run_shard_tick(
                                    pool,
                                    shard,
                                    fence_key,
                                    now,
                                    &config,
                                    archiver,
                                    cursor,
                                    Arc::clone(&metrics),
                                    offloader,
                                    all_pools,
                                )
                                .await;
                                (shard, started, tick)
                            }
                        });

                        for (shard, started, tick) in join_all(tick_futures).await {
                            let mut result = RetentionTickResult {
                                shard: u16::try_from(shard.as_i32()).unwrap_or(0),
                                ran_at: Some(Timestamp::now()),
                                duration_ms: started.elapsed().as_millis(),
                                ..RetentionTickResult::default()
                            };
                            match tick {
                                Ok(ok) => {
                                    scan_cursors.insert(shard, ok.next_cursor);
                                    result.candidate_count = ok.candidate_count;
                                    result.deleted_count = ok.deleted_count;
                                    result.oldest_age_secs_skipped = ok.oldest_age_secs_skipped;
                                    result.deleted_by_workflow = ok.deleted_by_workflow.clone();
                                    result.summarized_count = ok.summarized_count;
                                    tracing::info!(
                                        shard = %shard,
                                        candidates = ok.candidate_count,
                                        deleted = ok.deleted_count,
                                        oldest_age_secs_skipped = ok.oldest_age_secs_skipped,
                                        duration_ms = result.duration_ms,
                                        dry_run = config.dry_run,
                                        "harvest retention tick completed"
                                    );
                                    #[allow(clippy::cast_precision_loss)]
                                    metrics.record_retention_tick(
                                        u16::try_from(shard.as_i32()).unwrap_or(0),
                                        ok.candidate_count as u64,
                                        ok.deleted_count as u64,
                                        result.duration_ms as f64 / 1000.0,
                                    );
                                    // Per-workflow-type deletion counter (issue
                                    // #737, AC8). Real deletes only. The metric
                                    // confirms ACTUAL deletion: it reads 0 for a
                                    // long-retained type until its own age. So
                                    // dry-run would-delete counts are excluded.
                                    if !config.dry_run {
                                        for (name, count) in &ok.deleted_by_workflow {
                                            metrics.record_retention_deleted(name, *count);
                                        }
                                    }
                                }
                                Err(error) => {
                                    result.last_error = Some(error.to_string());
                                    scan_cursors.insert(shard, None);
                                    tracing::warn!(shard = %shard, error = %error, "harvest retention tick failed");
                                }
                            }
                            monitor_task.update(shard, result);
                        }
                    }

                    // Engine-automated partition maintenance (issue #958, AC8).
                    // See `run_partition_maintenance_pass` — the startup call
                    // above this loop runs the identical pass immediately,
                    // outside the loop's own schedule entirely.
                    //
                    // Deliberately OUTSIDE the history-retention phase gate above.
                    // A partitioned deployment must keep its write window covered
                    // with no history-retention age configured. Otherwise an
                    // append eventually reaches an uncovered cohort.
                    //
                    // Deliberately AFTER the candidate loop: a cohort only becomes
                    // droppable once the loop has archived (#345), summarized
                    // (#752) and deleted its executions. Running it here reclaims
                    // in the SAME tick that frees the cohort rather than the next
                    // one.
                    run_partition_maintenance_pass(
                        &pools,
                        &config,
                        &monitor_task,
                        &mut partition_resume_cursors,
                        metrics.as_ref(),
                        owner,
                        &shutdown_task,
                        true,
                        partition_archiver.as_ref(),
                    )
                    .await;

                    // Purge old audit records once per tick, best-effort.
                    // Audit rows may live on any shard (workflow starts use shard-aware
                    // inserts), so iterate every shard to honour the retention window.
                    if config.audit_retention_days > 0 && !config.dry_run {
                        purge_audit_records_across_shards(&pools, &config).await;
                    }

                    // Purge old schedule decisions once per tick, best-effort.
                    if config.schedule_decision_retention_days > 0 && !config.dry_run {
                        for (_, pool) in pools.iter_shards() {
                            if let Ok(mut conn) = crate::replication::fenced_checkout(pool).await
                                && let Err(err) =
                                    crate::schedule_decision::purge_old_schedule_decisions(
                                        &mut conn,
                                        config.schedule_decision_retention_days,
                                    )
                                    .await
                            {
                                tracing::warn!(error = %err, "harvest schedule decisions purge failed");
                            }
                        }
                    }

                    // Summary GC pass (issue #752): garbage-collect execution
                    // summaries older than the summary horizon, once per tick,
                    // best-effort. Only runs for a bounded (`For(_)`) horizon —
                    // `Unbounded` keeps summaries forever. Shard-local (summaries
                    // live on the demoted execution's own shard). The
                    // `harvest.retention.summary_deleted` counter is emitted for
                    // real GC deletes only.
                    if config.summary_gc_active()
                        && !config.dry_run
                        && let Some(summary_age) = config.summary_age()
                    {
                        let now = Timestamp::now();
                        for (shard, pool) in pools.iter_shards() {
                            if let Ok(mut conn) = crate::replication::fenced_checkout(pool).await {
                                match purge_expired_summaries(
                                    &mut conn,
                                    u16::try_from(shard.as_i32()).unwrap_or(0),
                                    summary_age,
                                    config.batch_size,
                                    false,
                                    now,
                                )
                                .await
                                {
                                    Ok(counts) => {
                                        for (name, count) in counts {
                                            if count > 0 {
                                                metrics.record_summary_deleted(&name, count);
                                            }
                                        }
                                    }
                                    Err(err) => {
                                        tracing::warn!(shard = %shard, error = %err, "harvest execution-summary GC failed");
                                    }
                                }
                                // Fires expire with their target's summary
                                // (issue #1676).
                                match purge_expired_trigger_fires(
                                    &mut conn,
                                    summary_age,
                                    config.batch_size,
                                    now,
                                )
                                .await
                                {
                                    Ok(0) => {}
                                    Ok(n) => {
                                        tracing::debug!(shard = %shard, deleted = n, "harvest completion-trigger fire GC");
                                    }
                                    Err(err) => {
                                        tracing::warn!(shard = %shard, error = %err, "harvest completion-trigger fire GC failed");
                                    }
                                }
                            }
                        }
                    }

                    // Idle rate-limit bucket GC (issue #1127): collect inert
                    // per-tenant token buckets so `harvest_rate_limit_buckets`
                    // stops growing one row per caller-supplied key forever.
                    //
                    // Deliberately OUTSIDE the history-retention phase gate.
                    // *Dispatch* traffic drives bucket growth, not how long
                    // finished histories are kept. A deployment that retains
                    // history forever still has to collect buckets.
                    //
                    // Shard-local and best-effort, like the audit/schedule/
                    // summary purges above. A failed shard is reported and
                    // retried next tick; the whole tick does not fail. This
                    // reclamation is independent of everything else the janitor
                    // just did. Reported, not only logged. Otherwise
                    // `GET /admin/retention` keeps serving the count of the last
                    // successful tick. A permanently-failing shard would then look
                    // exactly like an idle one.
                    //
                    // Under `dry_run` the pass still runs, as a read-only PREVIEW:
                    // it deletes nothing and reports what it *would* collect (the
                    // same affordance `purge_expired_summaries` offers). A
                    // collector that is on by default is precisely the kind an
                    // operator wants to preview first.
                    if config.rate_limit_bucket_gc_active()
                        && let Some(window) = config.rate_limit_bucket_retention()
                        && let Ok(window) = jiff::SignedDuration::try_from(window)
                    {
                        let cutoff = Timestamp::now() - window;
                        for (shard, pool) in pools.iter_shards() {
                            let mut conn = match crate::replication::fenced_checkout(pool).await {
                                Ok(conn) => conn,
                                Err(error) => {
                                    tracing::warn!(
                                        shard = %shard,
                                        error = %error,
                                        "harvest rate-limit bucket GC could not acquire a connection"
                                    );
                                    monitor_task.update_rate_limit_buckets(
                                        shard,
                                        RateLimitBucketGcOutcome::failed(
                                            error.to_string(),
                                            config.dry_run,
                                        ),
                                    );
                                    continue;
                                }
                            };
                            match crate::queue::sweep_idle_rate_limit_buckets(
                                &mut conn,
                                cutoff,
                                config.batch_size,
                                config.dry_run,
                            )
                            .await
                            {
                                Ok(by_family) => {
                                    let total: u64 = by_family.values().sum();
                                    // Real deletes only: a preview's would-collect
                                    // counts must never move a counter an operator
                                    // reads as work actually done.
                                    if !config.dry_run {
                                        for (family, count) in &by_family {
                                            metrics
                                                .record_rate_limit_buckets_deleted(family, *count);
                                        }
                                    }
                                    if total > 0 {
                                        tracing::info!(
                                            shard = %shard,
                                            deleted = total,
                                            dry_run = config.dry_run,
                                            window_secs = window.as_secs(),
                                            "harvest idle rate-limit buckets collected"
                                        );
                                    }
                                    monitor_task.update_rate_limit_buckets(
                                        shard,
                                        RateLimitBucketGcOutcome::collected(
                                            by_family,
                                            config.dry_run,
                                        ),
                                    );
                                }
                                Err(err) => {
                                    tracing::warn!(
                                        shard = %shard,
                                        error = %err,
                                        "harvest idle rate-limit bucket GC failed"
                                    );
                                    monitor_task.update_rate_limit_buckets(
                                        shard,
                                        RateLimitBucketGcOutcome::failed(
                                            err.to_string(),
                                            config.dry_run,
                                        ),
                                    );
                                }
                            }
                            // Fairness-key state upkeep (issue #1976). It uses the
                            // same idle window. A pruned key restarts at `V` and loses
                            // at most one claim of debt. A failure only delays
                            // upkeep to the next tick.
                            match crate::fairness_keys::prune_fairness_state(
                                &mut conn,
                                None,
                                cutoff,
                                config.batch_size,
                                config.dry_run,
                            )
                            .await
                            {
                                Ok(0) => {}
                                Ok(pruned) => tracing::info!(
                                    shard = %shard,
                                    pruned,
                                    dry_run = config.dry_run,
                                    "harvest idle fairness-key state pruned"
                                ),
                                Err(err) => tracing::warn!(
                                    shard = %shard,
                                    error = %err,
                                    "harvest fairness-key state prune failed"
                                ),
                            }
                        }
                    }

                    // Terminal-task janitor (issue #1811). It is outside the
                    // history-retention gate: task rows grow with traffic, and
                    // history retention is off by default.
                    run_terminal_task_pass(
                        &pools,
                        &config,
                        &monitor_task,
                        metrics.as_ref(),
                        &shutdown_task,
                    )
                    .await;

                    // Orphaned-blob sweep (issue #2123). It is outside the
                    // history-retention gate: a rolled-back write leaks
                    // blobs whatever the history horizon is.
                    run_orphan_blob_pass(
                        &pools,
                        &config,
                        offloader.as_ref(),
                        &mut orphan_sweep,
                        metrics.as_ref(),
                        &shutdown_task,
                    )
                    .await;
                };
                if let Err(error) =
                    crate::replication::run_fenced_pass(&tick_fence, Box::pin(tick)).await
                {
                    tracing::warn!(error = %error, "harvest retention tick stopped");
                }
                drop(tick_fence);

                // Issue #797: unconditional end-of-iteration liveness tick. A
                // tick that deleted nothing still proves the janitor is alive —
                // which `harvest.retention.deleted` (work-only) cannot.
                crate::scanner_health::record_scanner_tick(metrics.as_ref(), owner);
                // See `RetentionMonitor::iterations_completed`'s field doc:
                // this is the one point in the loop that proves the whole
                // iteration, GC phases included, actually finished.
                monitor_task.record_iteration_complete();
            }
            // Issue #797: a graceful stop retires this loop from the expected
            // scanner set. A panic unwinds past here, so a panicked loop stays
            // registered and correctly ages into `Wedged`.
            crate::scanner_health::deregister_scanner(owner);
        };

        Some(PreparedRetention {
            task: PreparedLoop::new(shutdown, task),
            trigger_tx,
            monitor,
        })
    }

    /// Shares a snapshot interface allowing telemetry dashboards to safely peek at the process.
    #[must_use]
    pub fn monitor(&self) -> RetentionMonitor {
        self.monitor.clone()
    }

    /// Forces the background worker to wake up and aggressively prune immediately without waiting
    /// for the next interval loop.
    pub fn run_now(&self) {
        let _ = self.trigger_tx.try_send(());
    }

    /// Exposes a direct channel to bypass scheduling and command the worker to act right now.
    #[must_use]
    pub fn trigger_sender(&self) -> mpsc::Sender<()> {
        self.trigger_tx.clone()
    }

    /// Triggers the emergency stop sequence to abort any running operations gracefully.
    pub fn shutdown(&self) {
        self.shutdown.cancel();
    }

    /// # Errors
    ///
    /// Returns a [`tokio::task::JoinError`] if the spawned retention task panicked
    /// or was aborted.
    pub async fn join(self) -> Result<(), tokio::task::JoinError> {
        self.handle.await
    }
}
