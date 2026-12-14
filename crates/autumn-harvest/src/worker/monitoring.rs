//! Owner loops, the held resolver, monitoring tasks and the heartbeat task.

use super::capability_miss::{capability_miss_fleet_stale_secs, worker_stale_secs};
use super::config::DbPool;
use super::dispatch_loop::audit_index_build_dsn;
use super::gauge_samplers::{
    GaugeSamplerHandles, GaugeSamplerInputs, GaugeShard, spawn_gauge_samplers,
};
use super::local_activity::{effective_workflow_task_timeout, stuck_running_threshold_secs};
use super::owner_loop::{
    AbortOnDrop, OWNER_ACQUIRE_CHUNK, OwnerLoopHandle, conn_then_loop_lock, evict_owner_keys,
    owner_groups, owner_scan,
};
use super::pool_gauges::spawn_db_pool_sampler;
use super::runtime::{Worker, WorkerMonitoringHandles};
use super::samplers::{
    spawn_dispatch_metrics_sampler, spawn_pause_auto_resumer, spawn_worker_slot_sampler,
};
#[cfg(feature = "db")]
use super::samplers::{spawn_replication_sampler, spawn_schedule_overdue_sampler};
use super::shard_metrics::{monitor_shard_scope, shard_metric_label, single_pool_shard_labels};
#[cfg(feature = "db")]
use super::startup::dr_fence_targets;
use crate::error::HarvestError;
use crate::telemetry::SlotType;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize};
use std::time::Duration;
use tokio_util::sync::CancellationToken;
impl Worker {
    /// Start the owner loop of one database (issue #2252).
    ///
    /// `owner_shard` keys the tenures of the database. `refuse` keeps owner
    /// mode off for this worker there, for a split colocated group (ADR 0009
    /// decision 10). The loop scans every
    /// [`OWNER_SCAN_INTERVAL`](super::owner_loop::OWNER_SCAN_INTERVAL), or sooner
    /// when a foreign lease ends first (issue #2254). It stops at shutdown.
    /// [`Self::release_owner_partitions`] then releases its partitions after
    /// the drain.
    pub(super) fn spawn_owner_loop(
        &self,
        pool: &DbPool,
        owner_shard: crate::types::ShardId,
        refuse: bool,
    ) -> OwnerLoopHandle {
        let mut owner_loop = crate::decision_owner::OwnerLoop::new(
            owner_shard,
            &self.config.worker_id,
            crate::decision_owner::OwnerLeaseConfig::default(),
            Arc::clone(&self.decision_owner),
        )
        // Peers are judged on the fleet-wide cadence, as the capability-miss
        // lookup does. A fast local heartbeat must not make a peer look dead.
        .with_live_within(Duration::from_secs(
            u64::try_from(capability_miss_fleet_stale_secs(
                self.config.worker_heartbeat_interval,
            ))
            .unwrap_or(1),
        ))
        .with_acquire_chunk(OWNER_ACQUIRE_CHUNK);
        // A worker that cannot run a workflow task must not own partitions.
        // It still claims in the owned form, so the guard never blocks its
        // activity claims.
        if refuse || !self.can_own_partitions() {
            owner_loop.refuse();
        }
        let state = Arc::new(tokio::sync::Mutex::new(owner_loop));
        let stop = CancellationToken::new();
        let task = {
            let state = Arc::clone(&state);
            let stop = stop.clone();
            let pool = pool.clone();
            let cache = Arc::clone(&self.workflow_cache);
            let owned = Arc::clone(&self.decision_owner);
            let woken = Arc::clone(&self.owner_woken);
            let worker_id = self.config.worker_id.clone();
            AbortOnDrop::new(tokio::spawn(async move {
                loop {
                    let wait = owner_scan(&state, &pool, &cache, &owned, &woken, &worker_id).await;
                    // A zero wait is ready at once. The stop must still win.
                    tokio::select! {
                        biased;
                        () = stop.cancelled() => return,
                        () = tokio::time::sleep(wait) => {}
                    }
                }
            }))
        };
        OwnerLoopHandle {
            state,
            stop,
            _task: task,
        }
    }

    /// The labels this worker writes to `harvest_workers` (issue #2252).
    ///
    /// They are the configured labels plus
    /// [`crate::decision_owner::OWNER_HANDLERS_LABEL`]. The enable step of
    /// owner mode compares that label across the live fleet.
    pub(super) fn fleet_labels(&self) -> std::collections::HashMap<String, String> {
        let mut labels = self.config.labels.clone();
        let handlers = if self.can_own_partitions() {
            crate::decision_owner::handler_set_fingerprint(
                self.registry.workflows.keys().map(String::as_str),
                self.registry.activities.keys().map(String::as_str),
            )
        } else {
            crate::decision_owner::NO_OWNED_HANDLERS.to_string()
        };
        labels.insert(
            crate::decision_owner::OWNER_HANDLERS_LABEL.to_string(),
            handlers,
        );
        labels
    }

    /// Whether this worker can own decision partitions (issue #2252).
    ///
    /// An owner claims every workflow task of its partitions. A worker with
    /// no workflow slot or no workflow type would strand them.
    fn can_own_partitions(&self) -> bool {
        self.config.max_concurrent_workflows > 0 && !self.registry.workflows.is_empty()
    }

    /// Release every owned partition of `handle` (ADR 0009 decision 9).
    ///
    /// The worker calls this after its drain, so no decision of its own still
    /// runs. The loop lock waits for a scan in progress, and the release
    /// stops the loop for good. A failed release lapses within one TTL.
    pub(super) async fn release_owner_partitions(
        &self,
        pool: &DbPool,
        handle: &OwnerLoopHandle,
        acquire_bound: Option<Duration>,
    ) {
        handle.stop.cancel();
        let conn = async {
            match acquire_bound {
                Some(bound) => tokio::time::timeout(bound, pool.get())
                    .await
                    .map_err(|_| HarvestError::Database("owner release: pool timeout".to_string()))
                    .and_then(|r| r.map_err(|e| HarvestError::Database(e.to_string()))),
                None => pool
                    .get()
                    .await
                    .map_err(|e| HarvestError::Database(e.to_string())),
            }
        };
        let (conn, mut owner_loop) = conn_then_loop_lock(conn, &handle.state).await;
        let released = match conn {
            Ok(mut conn) => owner_loop.release_everything(&mut conn).await,
            Err(e) => Err(e),
        };
        drop(owner_loop);
        match released {
            Ok(keys) => evict_owner_keys(&self.workflow_cache, &keys).await,
            Err(e) => tracing::warn!(
                worker_id = %self.config.worker_id,
                error = %e,
                "failed to release decision partitions; their leases lapse within one TTL"
            ),
        }
    }

    /// Whether the database of `pool` serves a shard of the process pool
    /// that this worker does not target (ADR 0009 decision 10).
    ///
    /// Several assignments of one plain pool share its database, so they
    /// form one group.
    pub(super) fn single_pool_splits_a_group(&self, pool: &DbPool) -> bool {
        let Some(sharded) = self.config.sharded_pool.as_ref() else {
            return false;
        };
        let targets: Vec<(crate::types::ShardId, DbPool)> = self
            .config
            .shard_assignments
            .iter()
            .map(|shard| (*shard, pool.clone()))
            .collect();
        let assigned = &self.config.shard_assignments;
        owner_groups(&targets, &sharded.shard_ids(), |a, b| {
            a == b
                || (assigned.contains(&a) && assigned.contains(&b))
                || sharded.same_physical_pool(a, b)
        })
        .iter()
        .any(|group| group.split)
    }

    /// Start one owner loop per database of `targets` (issue #2252).
    pub(super) fn spawn_owner_loops(
        &self,
        targets: &[(crate::types::ShardId, DbPool)],
    ) -> Vec<(DbPool, OwnerLoopHandle)> {
        // `same_physical_pool` reads the DSN groups of the pool. Two pools
        // that `from_dsns` built for one database are one group there.
        let sharded = self.config.sharded_pool.as_ref();
        let all = sharded
            .map(crate::shard::ShardedDbPool::shard_ids)
            .unwrap_or_default();
        let groups = owner_groups(targets, &all, |a, b| {
            a == b || sharded.is_some_and(|pool| pool.same_physical_pool(a, b))
        });
        let mut map = std::collections::HashMap::new();
        let mut handles = Vec::with_capacity(groups.len());
        for group in groups {
            if group.split {
                tracing::error!(
                    worker_id = %self.config.worker_id,
                    shards = ?group.members.iter().map(|s| s.as_i32()).collect::<Vec<_>>(),
                    "owner mode refused on a database: this worker covers only part of its \
                     colocated shards (ADR 0009 decision 10)"
                );
            }
            for member in &group.members {
                map.insert(*member, group.canonical);
            }
            let handle = self.spawn_owner_loop(&group.pool, group.canonical, group.split);
            handles.push((group.pool, handle));
        }
        if let Ok(mut owner_shards) = self.owner_shards.write() {
            *owner_shards = map;
        }
        handles
    }

    /// Re-probe the shards this worker held at startup (issue #1823).
    ///
    /// Retries with backoff until every held shard is released. A held shard
    /// that now carries a DR marker stops the worker, so it restarts and pins.
    /// The task ends with the run, because the guard aborts it on drop.
    #[cfg(feature = "db")]
    pub(super) fn spawn_held_resolver(
        &self,
        held: Vec<(crate::types::ShardId, DbPool)>,
    ) -> Option<AbortOnDrop> {
        /// Releases this worker's remaining holds when the task ends or is
        /// aborted, so a stopped worker leaves no hold behind. A shard found
        /// to carry a DR marker leaves this list and stays held.
        struct HeldShards(Vec<(crate::types::ShardId, DbPool)>);
        impl Drop for HeldShards {
            fn drop(&mut self) {
                for (shard, _) in &self.0 {
                    crate::replication::FenceRegistry::release_held(*shard);
                }
            }
        }

        if held.is_empty() {
            return None;
        }
        let shutdown = self.shutdown.clone();
        let worker_id = self.config.worker_id.clone();
        let slot_prefix = self.config.dr.slot_prefix.clone();
        // Built before the spawn, so a task aborted before its first poll
        // still drops the guard and releases the holds.
        let mut held = HeldShards(held);
        Some(AbortOnDrop::new(tokio::spawn(async move {
            let mut delay = Duration::from_secs(1);
            loop {
                tokio::select! {
                    () = shutdown.cancelled() => return,
                    () = tokio::time::sleep(delay) => {}
                }
                if let Err(error) =
                    crate::replication::resolve_held(&mut held.0, &slot_prefix).await
                {
                    tracing::error!(
                        worker_id = %worker_id,
                        error = %error,
                        "stopping: a held shard needs a DR pin"
                    );
                    // The process must restart and pin, so the holds stay.
                    // The shard may be an unpromoted standby, so shutdown
                    // writes nothing to the database (issue #1823).
                    held.0.clear();
                    crate::replication::FenceRegistry::mark_fenced_out();
                    shutdown.cancel();
                    return;
                }
                if held.0.is_empty() {
                    return;
                }
                delay = (delay * 2).min(Duration::from_secs(10));
            }
        })))
    }

    /// This worker's DR fence targets. See [`dr_fence_targets`].
    #[cfg(feature = "db")]
    pub(super) fn dr_fence_targets(
        &self,
        fallback_pool: &DbPool,
    ) -> Option<(Vec<(crate::types::ShardId, DbPool)>, crate::types::ShardId)> {
        dr_fence_targets(&self.config, fallback_pool)
    }

    /// Start the background scanners, samplers and the slot tuner of this
    /// worker.
    ///
    /// Per-shard monitors run once per assigned shard pool, or once on `pool`
    /// without a sharded pool. A configured slot tuner starts on the first
    /// call only. A later call returns fixed slot targets instead. The
    /// returned handles own every spawned task.
    // significant_drop_tightening: `workflow_runtime`/`activity_runtime`
    // each hold withheld `OwnedSemaphorePermit`s, a "significant drop" type.
    // Each is constructed, read via `live_target_cell()`, and then moved into
    // its `TunedSlot` a few statements later for the tuner-loop spawn.
    // Clippy's suggested fix collapses construction into
    // `.live_target_cell()`. That would drop the runtime at once and release
    // its withheld permits back into the semaphore. That is exactly the bug
    // this withholding scheme exists to prevent. The lint is a false positive
    // here: both bindings genuinely have two uses.
    // `pressure_pools` (issue #548): the slot tuner's pool-pressure
    // signal must observe every pool this worker dispatches tasks against,
    // not just `pool`. On the single-shard path, `pool` is the only pool, so
    // callers pass a one-element slice with it. `run_multi_shard` passes
    // every shard's own pool, so pressure on any shard can trigger a shrink.
    // Every other sampler in this function keeps using `pool` alone, the
    // single-default-pool pattern documented below.
    #[allow(clippy::too_many_lines, clippy::significant_drop_tightening)]
    pub(super) fn spawn_monitoring_tasks(
        &self,
        pool: &DbPool,
        pressure_pools: &[DbPool],
        dr_targets: Option<Vec<(crate::types::ShardId, DbPool)>>,
    ) -> WorkerMonitoringHandles {
        // Pools the queue-depth/age, concurrency, rate-limit, and history-
        // oversized samplers aggregate over (issue #522). With a
        // ShardedDbPool, sample every shard. These fleet-wide gauges then show
        // backlog and throttling on non-default shards too. Otherwise use the
        // single default pool (legacy behavior). All workers aggregate the
        // same full set, so the gauges stay consistent across the fleet.
        //
        // Without a sharded pool, the one database keys its lease and its
        // shared sample as shard 0, and its DR fence as the worker database.
        let single = |shard: crate::types::ShardId| GaugeShard {
            shard,
            fence: None,
            pool: pool.clone(),
        };
        let sampler_pools: Vec<GaugeShard> = self.config.sharded_pool.as_ref().map_or_else(
            || vec![single(crate::types::ShardId::new(0))],
            |sp| {
                sp.iter_shards()
                    .map(|(shard, p)| GaugeShard {
                        shard,
                        fence: Some(shard),
                        pool: p.clone(),
                    })
                    .collect()
            },
        );

        // DLQ depth gauge: one sampler per shard assignment, so each shard that
        // this worker owns is reported. With no assignment, one sampler reads
        // shard 0. A sharded pool gives each sampler its shard pool (fix #5).
        let mut dlq_pools: Vec<GaugeShard> = self
            .config
            .shard_assignments
            .iter()
            .map(|shard| {
                self.config.sharded_pool.as_ref().map_or_else(
                    || single(*shard),
                    |sp| GaugeShard {
                        shard: *shard,
                        fence: Some(*shard),
                        pool: sp.pool_for(*shard).clone(),
                    },
                )
            })
            .collect();
        if dlq_pools.is_empty() {
            dlq_pools.push(single(crate::types::ShardId::new(0)));
        }
        // Every sampler that reads the database for a gauge runs on
        // `gauge_sample_interval` (issue #2668).
        let gauges = spawn_gauge_samplers(
            &self.config,
            GaugeSamplerInputs {
                pools: sampler_pools.clone(),
                dlq_pools,
                stranded: self.config.sharded_pool.clone(),
                queues: self.config.queues.clone(),
                circuit_breaker_activities: self
                    .registry
                    .circuit_breakers()
                    .tracked_activity_names()
                    .to_vec(),
                activity_requirements: self.registry.activity_requirements_json(),
                soft_threshold: self.registry.history_policy().continue_as_new_threshold(),
                // The heartbeat sets the freshness window, so the liveness
                // check agrees with the heartbeat.
                stranded_freshness: self.config.worker_heartbeat_interval.saturating_mul(2),
                election: crate::gauge_election::GaugeElection::new(
                    &self.config.scanner,
                    self.config.worker_id.clone(),
                    self.config.gauge_sample_interval,
                ),
            },
            &self.shutdown,
            self.registry.telemetry(),
        );
        let GaugeSamplerHandles {
            queue_depth: queue_depth_sampler,
            concurrency: concurrency_sampler,
            rate_limit: rate_limit_sampler,
            dlq_depth: dlq_depth_samplers,
            queue_pause,
            history_oversized: history_oversized_sampler,
            workflow_active: workflow_active_sampler,
            stranded_work: stranded_work_sampler,
        } = gauges;
        let queue_pause_sampler = Some(queue_pause);
        // Issue #1429: no database read, so this runs on every build.
        let dispatch_metrics_sampler = spawn_dispatch_metrics_sampler(
            self.shutdown.clone(),
            self.registry.telemetry().clone(),
            self.config.poll_interval,
        );
        // Poison-pill reclaimer, pause auto-resumer, and timeout checker all
        // run per shard (fix #3, issue #522). They recover orphaned tasks,
        // over-long pauses, and timed-out tasks/executions on every assigned
        // shard. With a ShardedDbPool, each shard gets its own instance.
        // Otherwise the single default pool is used.
        //
        // Each pool is paired with the `ShardId` it was resolved from (issue
        // #797). All N per-shard instances share one `Scanner` label. So the
        // liveness snapshot needs the id to name WHICH shard is unprotected
        // when one of them wedges. `None` on the single-pool fallback, where
        // there is no per-shard fan-out to disambiguate.
        #[cfg(feature = "db")]
        let shard_pools_for_monitors: Vec<(DbPool, Option<crate::types::ShardId>)> = {
            let assignments = &self.config.shard_assignments;
            match (assignments.is_empty(), self.config.sharded_pool.as_ref()) {
                (false, Some(sp)) => assignments
                    .iter()
                    .map(|s| (sp.pool_for(*s).clone(), Some(*s)))
                    .collect(),
                _ => vec![(pool.clone(), None)],
            }
        };
        #[cfg(not(feature = "db"))]
        let shard_pools_for_monitors: Vec<(DbPool, Option<crate::types::ShardId>)> =
            vec![(pool.clone(), None)];

        // Worker-stale threshold mirrors the fleet-health classifier. Three
        // users share it: the poison-pill reclaimer, the worker-session
        // broken-session scanner (issue #606, folded into
        // `enforce_timeouts_once`), and the capability-miss fleet lookup
        // (issue #804). All three use the same "is this worker's heartbeat too
        // old" liveness signal, so the computation lives in one place.
        let worker_stale_secs = worker_stale_secs(self.config.worker_heartbeat_interval);

        // Issue #1459: the poison-pill reclaimer's stuck-running backstop
        // threshold, derived from this worker's own effective workflow-task
        // budget (the same value `dispatch_task` enforces via
        // `run_under_workflow_body_budget`).
        let stuck_running_secs = stuck_running_threshold_secs(effective_workflow_task_timeout(
            self.config.workflow_task_timeout,
            self.config.max_local_activity_start_to_close,
        ));

        // One timeout checker per assigned shard. `enforce_timeouts_once` scans
        // the connection's *own* database: find_timed_out_tasks, external-task
        // timeouts, workflow-execution deadlines, SLA breaches, history
        // ceiling, broken worker sessions. A single checker on the default
        // pool would leave expired tasks/executions on the other shards stuck
        // RUNNING/PENDING forever.
        //
        // Each checker gets the full `sharded_pool`, to *route* a started
        // follow-up to its target shard. But it gets only **its own** shard in
        // the assignment list. The cross-shard helpers in each pass iterate
        // that list. The full list on all N checkers would make the pass
        // O(N^2). It would also let one unreachable shard abort every healthy
        // shard's remaining work. See `monitor_shard_scope`.
        let timeout_checkers: Vec<_> = shard_pools_for_monitors
            .iter()
            .map(|(shard_pool, shard)| {
                crate::timeout::spawn_timeout_checker_on_shard_pool(
                    shard_pool.clone(),
                    self.shutdown.clone(),
                    // Issue #1795: `None` keeps the poll-interval cadence.
                    self.config
                        .scanner
                        .timeout_interval
                        .unwrap_or(self.config.poll_interval),
                    self.registry.telemetry().clone(),
                    self.config.unknown_target_grace_window,
                    self.config.sharded_pool.clone(),
                    monitor_shard_scope(*shard, &self.config.shard_assignments),
                    self.registry.circuit_breakers(),
                    self.config.max_workflow_history_events,
                    worker_stale_secs,
                    *shard,
                    // `shard_pool` is this shard's own pool: see how
                    // `shard_pools_for_monitors` pairs them above.
                    *shard,
                    self.registry.payload_codecs().clone(),
                    self.config.codec_rotation_batch_size,
                    // Issue #1795: this worker's id is its lease holder id.
                    self.config
                        .scanner
                        .coordination(self.config.worker_id.clone()),
                    self.config.scanner.timeout_batch_size,
                )
            })
            .collect();

        let poison_pill_reclaimers: Vec<_> = shard_pools_for_monitors
            .iter()
            .map(|(shard_pool, shard)| {
                crate::poison_pill::spawn_poison_pill_reclaimer_for_shard(
                    shard_pool.clone(),
                    self.shutdown.clone(),
                    self.config.worker_heartbeat_interval,
                    self.config.poison_pill_threshold,
                    worker_stale_secs,
                    stuck_running_secs,
                    self.registry.telemetry().clone(),
                    *shard,
                    self.registry.payload_codecs().clone(),
                )
            })
            .collect();
        // Worker-session local-registry reconciler (issue #606). A session's
        // `harvest_sessions` row may live on any shard this worker touches.
        // Session identity does not self-encode a shard the way ExecutionId
        // does. So, as with the poison-pill reclaimer above, one reconciler
        // per assigned shard pool checks this worker's *entire* local registry
        // against that shard's rows. A session hosted on a different shard
        // simply matches zero rows there and is a no-op for that pool. Reuses
        // the heartbeat cadence, matching the other session-adjacent scanners
        // (the broken-session scanner shares this same interval via
        // `enforce_timeouts_once`).
        let session_slot_reconcilers: Vec<_> = shard_pools_for_monitors
            .iter()
            .map(|(shard_pool, shard)| {
                crate::sessions::spawn_session_slot_reconciler(
                    shard_pool.clone(),
                    Arc::clone(&self.session_slots_in_use),
                    self.shutdown.clone(),
                    self.config.worker_heartbeat_interval,
                    *shard,
                )
            })
            .collect();
        // `quota_key` backfill reconciler (issue #1226): one per assigned
        // shard pool, mirroring the poison-pill/session reconcilers above.
        // Each backfills `quota_key` on non-terminal executions left NULL by
        // a `QuotaPolicy` declared after those rows started, scoped to that
        // shard's own database. Reuses the heartbeat cadence rather than a
        // dedicated interval knob, matching `session_slot_reconcilers`.
        //
        // The batch size is a fixed internal constant, not a `WorkerConfig`
        // knob. `WorkerRuntimeConfig` is built as a bare struct literal at
        // dozens of call sites across the test suite, with no
        // `Default`/spread. A new required field there is disproportionate
        // churn for a value that only needs to be "bounded", not
        // operator-tunable.
        let quota_key_reconcilers: Vec<_> = shard_pools_for_monitors
            .iter()
            .map(|(shard_pool, shard)| {
                crate::quota_reconcile::spawn_quota_key_reconciler_for_shard(
                    shard_pool.clone(),
                    self.shutdown.clone(),
                    self.config.worker_heartbeat_interval,
                    crate::quota_reconcile::QUOTA_RECONCILE_DEFAULT_BATCH,
                    *shard,
                    self.registry.payload_codecs().clone(),
                )
            })
            .collect();
        let pause_auto_resumers: Vec<_> = shard_pools_for_monitors
            .iter()
            .map(|(shard_pool, shard)| {
                spawn_pause_auto_resumer(
                    shard_pool.clone(),
                    self.shutdown.clone(),
                    self.config.worker_heartbeat_interval,
                    self.config.max_workflow_pause_duration,
                    self.registry.telemetry().clone(),
                    *shard,
                )
            })
            .collect();
        // One rebalance-resume scanner per assigned shard (issue #1839). A
        // migration record lives on its source shard, and its target can be
        // any shard, so the scanner needs the whole sharded pool. Without a
        // sharded pool no migration can exist. The operator can turn it off.
        #[cfg(feature = "db")]
        let rebalance_resumers: Vec<_> = self
            .config
            .sharded_pool
            .as_ref()
            .filter(|_| self.config.scanner.rebalance_resume_enabled)
            .map(|sharded| {
                shard_pools_for_monitors
                    .iter()
                    .filter_map(|(_, shard)| *shard)
                    .map(|shard| {
                        crate::rebalance_resume::spawn_rebalance_resume_scanner(
                            sharded.clone(),
                            shard,
                            crate::rebalance_resume::RebalanceResumeConfig::from_scanner_config(
                                &self.config.scanner,
                            ),
                            self.shutdown.clone(),
                            self.registry.telemetry().clone(),
                        )
                    })
                    .collect()
            })
            .unwrap_or_default();
        #[cfg(not(feature = "db"))]
        let rebalance_resumers: Vec<tokio::task::JoinHandle<()>> = Vec::new();
        // One dedicated audit-export task per assigned shard (issue #1269).
        // Keep `fire_due_audit_exports` out of `enforce_timeouts_once`.
        // Inline there, it deadlocks a one-connection shard pool for good.
        // The task never holds its pooled connection across the network
        // delivery (`audit_export::export_once_via_pool`, PR #1520). So a
        // slow sink does not block the timeout checker for the duration of a
        // delivery either.
        let mut orphaned_audit_export_scanners: Vec<crate::scanner_health::ScannerOwner> =
            Vec::new();
        let audit_export_checkers: Vec<_> = shard_pools_for_monitors
            .iter()
            .filter_map(|(shard_pool, shard)| {
                // Unlike the other per-shard monitors above, this resolves
                // each shard's EXACT pool rather than trust `shard_pool` (a
                // soft, default-shard-falling-back lookup via
                // `ShardedDbPool::pool_for`). `fire_due_audit_exports`'s own
                // sharded arm made the same choice, for the same reason. A
                // wrong pool here would silently stamp one shard's audit
                // rows under another shard's `(shard, seq)` key. That is
                // worse than a loud, recoverable skip.
                let resolved =
                    if let (Some(s), Some(sp)) = (*shard, self.config.sharded_pool.as_ref()) {
                        let Some(exact) = sp.exact_pool_for(s) else {
                            tracing::error!(
                                shard = s.as_i32(),
                                "assigned shard has no exact pool entry in the sharded \
                             pool; skipping its dedicated audit-export task rather \
                             than risk stamping records under another shard's key"
                            );
                            // A shard with no task never reaches the checker's own
                            // `export_observed` emission or its `scanner_liveness`
                            // registration (PR #1520). Set the gauge here
                            // instead. A healthy sibling shard's series could
                            // otherwise mask this absence. It would then read as the "scanner
                            // never runs here" case the alert notes call
                            // legitimate, not the configuration failure it is.
                            let shard_u16 = u16::try_from(s.as_i32()).unwrap_or(u16::MAX);
                            self.registry
                                .telemetry()
                                .metrics
                                .record_audit_export_observed(shard_u16, false);
                            // Never ticked, so it ages straight into `Stale`
                            // then `Wedged` on the ordinary schedule --
                            // `scanner_liveness` needs no separate "missing
                            // pool" case to surface this. Kept, not dropped,
                            // so this worker's shutdown can deregister it
                            // (PR #1520). Dropped here instead, it would
                            // outlive this worker. A later, correctly
                            // configured worker in this process would then
                            // inherit a phantom failure that is not its own.
                            orphaned_audit_export_scanners.push(
                                crate::scanner_health::register_scanner_for_shard(
                                    self.registry.telemetry().metrics.as_ref(),
                                    crate::scanner_health::Scanner::AuditExport,
                                    self.config.poll_interval,
                                    Some(s),
                                ),
                            );
                            return None;
                        };
                        exact.clone()
                    } else {
                        shard_pool.clone()
                    };
                // The claim-scan index build opens its own connection
                // (issue #1667). The shard's notification URL reaches the
                // same database as its pool, by the rule the queue listener
                // applies above. See `audit_index_build_dsn`.
                let index_build_dsn = audit_index_build_dsn(
                    &self.config.shard_notification_database_urls,
                    self.config.notification_database_url.as_deref(),
                    *shard,
                )
                .map(str::to_owned);
                // The write ledger stream rides the same resident (issue
                // #3074). With no export in the config it sends no SQL.
                Some(
                    crate::audit_export::spawn_audit_export_checker_for_shard_with_ledger(
                        resolved,
                        self.shutdown.clone(),
                        self.config.poll_interval,
                        self.registry.telemetry().clone(),
                        *shard,
                        self.config.sharded_pool.as_ref(),
                        index_build_dsn,
                        self.registry.write_ledger(),
                    ),
                )
            })
            .collect();
        // Adaptive slot-tuner control loop (issue #548), spawned only when
        // `WorkerConfig::with_slot_tuner` was configured. Unlike the sampler
        // below, it is NOT gated on `metrics.is_enabled()`. It is a
        // controller with a real effect on dispatch capacity, not a pure
        // observability sampler. So it keeps running with no metrics
        // recorder installed. Only the per-tick telemetry inside the loop is
        // gated.
        //
        // ONE shared control-loop task drives both slot types (see
        // `crate::slot_tuner::spawn_slot_tuner_loop`). Pool pressure is a
        // worker-wide signal: both semaphores dispatch against the same
        // connection pool. So one sample per tick serves both decisions. Two
        // per-type loops would double the pool status-lock contention.
        //
        // `TunedSlotRuntime` owns `OwnedSemaphorePermit`s. It is built here as
        // a local, not a `Worker` field, and handed at once to the spawned
        // tuner-loop task. `spawn_monitoring_tasks` always runs before the
        // poll loop starts (see `run_with_listener` / the multi-shard `run`).
        // So no task is dispatched against the semaphore before it is
        // withheld down to the initial target here.
        //
        // `monitoring_started` guards against a second call of this function
        // on the same `Worker`. A future caller could wrap
        // `run`/`run_with_listener` in a retry loop. A second
        // `TunedSlotRuntime` over the same semaphore would race the first
        // tuner-loop task over the same withheld permits. No production call
        // site does this today. The guard turns a silent state race into a
        // loud, diagnosable log line. It does not gate the harmless, if
        // redundant, samplers spawned elsewhere in this function.
        let already_monitoring = self
            .monitoring_started
            .swap(true, std::sync::atomic::Ordering::SeqCst);
        if already_monitoring && self.config.slot_tuner.is_some() {
            tracing::error!(
                worker_id = %self.config.worker_id,
                "spawn_monitoring_tasks called more than once on the same Worker; skipping \
                 slot-tuner re-initialization to avoid racing a second TunedSlotRuntime over \
                 the same dispatch semaphore (this should never happen in normal operation)"
            );
        }
        let mut slot_tuners: Vec<tokio::task::JoinHandle<()>> = Vec::new();
        let (workflow_slot_target, activity_slot_target) =
            if !already_monitoring && let Some(tuner_cfg) = self.config.slot_tuner.clone() {
                let workflow_runtime = crate::slot_tuner::TunedSlotRuntime::new(
                    Arc::clone(&self.workflow_semaphore),
                    self.config.max_concurrent_workflows,
                    tuner_cfg.min_slots,
                    tuner_cfg.max_slots,
                );
                let activity_runtime = crate::slot_tuner::TunedSlotRuntime::new(
                    Arc::clone(&self.activity_semaphore),
                    self.config.max_concurrent_activities,
                    tuner_cfg.min_slots,
                    tuner_cfg.max_slots,
                );
                let workflow_slot_target = workflow_runtime.live_target_cell();
                let activity_slot_target = activity_runtime.live_target_cell();
                let workflow_permit_wait = self
                    .workflow_permit_wait_micros
                    .clone()
                    .unwrap_or_else(|| Arc::new(AtomicU64::new(0)));
                let activity_permit_wait = self
                    .activity_permit_wait_micros
                    .clone()
                    .unwrap_or_else(|| Arc::new(AtomicU64::new(0)));
                // Owned so the closure can move it. Sample every pool this
                // worker dispatches against (issue #548), not just
                // `pool`. So pressure on any one shard's pool can still
                // trigger a shrink for a multi-shard worker.
                let pools_for_pressure: Vec<DbPool> = if pressure_pools.is_empty() {
                    vec![pool.clone()]
                } else {
                    pressure_pools.to_vec()
                };
                slot_tuners.push(crate::slot_tuner::spawn_slot_tuner_loop(
                    crate::slot_tuner::TunedSlot {
                        runtime: workflow_runtime,
                        permit_wait_micros: workflow_permit_wait,
                        slot_type: SlotType::Workflow,
                        capacity_freed: Some(Arc::clone(&self.capacity_freed)),
                        poll_held: self.poll_held.clone(),
                    },
                    crate::slot_tuner::TunedSlot {
                        runtime: activity_runtime,
                        permit_wait_micros: activity_permit_wait,
                        slot_type: SlotType::Activity,
                        capacity_freed: Some(Arc::clone(&self.capacity_freed)),
                        poll_held: self.poll_held.clone(),
                    },
                    Arc::clone(&tuner_cfg.tuner),
                    move || {
                        let readings: Vec<crate::slot_tuner::PoolPressure> = pools_for_pressure
                            .iter()
                            .map(|p| {
                                let status = p.status();
                                crate::slot_tuner::PoolPressure {
                                    max_size: status.max_size,
                                    size: status.size,
                                    available: status.available,
                                    waiting: status.waiting,
                                }
                            })
                            .collect();
                        crate::slot_tuner::worst_pool_pressure(&readings)
                    },
                    self.shutdown.clone(),
                    self.config.poll_interval,
                    self.registry.telemetry().clone(),
                ));
                (workflow_slot_target, activity_slot_target)
            } else {
                (
                    Arc::new(AtomicUsize::new(self.workflow_permit_total)),
                    Arc::new(AtomicUsize::new(self.activity_permit_total)),
                )
            };

        // Worker slot-occupancy gauges (issue #531): an in-memory read of the
        // two dispatch semaphores against their configured maxima, on
        // `poll_interval`. It reads no table. Like stranded_work_sampler, it
        // starts only when metrics are enabled.
        let worker_slot_sampler = self.registry.telemetry().metrics.is_enabled().then(|| {
            spawn_worker_slot_sampler(
                Arc::clone(&self.workflow_semaphore),
                Arc::clone(&workflow_slot_target),
                Arc::clone(&self.activity_semaphore),
                Arc::clone(&activity_slot_target),
                self.poll_held.clone(),
                Arc::clone(&self.workflow_cache_bytes),
                self.shutdown.clone(),
                self.registry.telemetry().clone(),
                self.config.poll_interval,
            )
        });

        // DB-pool gauges (issue #1815): an in-memory read of each shard pool's
        // deadpool status. No query runs, so it shares the slot cadence.
        #[cfg(feature = "db")]
        let pool_shards: Vec<(u16, DbPool)> = self.config.sharded_pool.as_ref().map_or_else(
            || {
                single_pool_shard_labels(&self.config.shard_assignments)
                    .into_iter()
                    .map(|shard| (shard, pool.clone()))
                    .collect()
            },
            |sp| {
                sp.iter_shards()
                    .map(|(shard, p)| (shard_metric_label(shard), p.clone()))
                    .collect()
            },
        );
        #[cfg(not(feature = "db"))]
        let pool_shards: Vec<(u16, DbPool)> = vec![(0, pool.clone())];
        let db_pool_sampler = self.registry.telemetry().metrics.is_enabled().then(|| {
            spawn_db_pool_sampler(
                pool_shards,
                self.shutdown.clone(),
                self.registry.telemetry().clone(),
                self.config.poll_interval,
            )
        });

        // Cross-region DR sampler (issue #954): measured RPO + this worker's
        // periodic self-fence check. Only started when this worker is fenced
        // (issue #1823). An unfenced worker spawns nothing and pays nothing.
        //
        // Deliberately NOT gated on `metrics.is_enabled()`, unlike the samplers
        // around it: two of its three jobs are correctness, not observability.
        // The watermark beat is what makes an RPO measurable at all, and the
        // self-fence check is what stops a worker that has lost write
        // authority. Neither may be silently switched off by a deployment that
        // simply has no metrics sink.
        #[cfg(feature = "db")]
        let replication_sampler = dr_targets.map(|targets| {
            // Every deployment shape, not just sharded ones. Do not gate this
            // on `sharded_pool.is_some()`. That gate breaks the DOCUMENTED
            // single-database configuration, `.with_dr_fencing(true)` and
            // nothing else. That worker keeps the claim gate and the persist
            // assert. It has no watermark beat, so the RPO reads `unknown`
            // forever. It has no self-fence check, so a fenced worker never
            // stops. It keeps heartbeating fleet coverage and polling while it
            // silently claims nothing. This sampler's docs say that state must
            // never exist.
            // `dr_targets` is what `pin_dr_generations` fenced, so the sampler
            // watches exactly the pinned shards (issue #1823).
            spawn_replication_sampler(
                targets,
                self.shutdown.clone(),
                self.registry.telemetry().clone(),
                self.config.dr.sample_interval,
                self.config.dr.watermark_retain,
                self.config.dr.slot_prefix.clone(),
            )
        });
        #[cfg(not(feature = "db"))]
        let replication_sampler: Option<tokio::task::JoinHandle<()>> = {
            drop(dr_targets);
            None
        };

        // Overdue-schedule gauge sampler (issue #696): emits
        // `harvest.schedule.overdue` per schedule across every shard pool so a
        // stalled cron is detected within one cadence grace window. Runs on the
        // worker (not the scheduler tick) and no-ops internally when metrics are
        // disabled. Uses `sampler_pools` so single-shard and multi-shard
        // deployments both aggregate the full schedule set. The interval is
        // adaptive, with a coarse 30s ceiling for a slow/Manual fleet. It
        // adapts down toward the fastest active cadence, never below
        // `poll_interval`. So a sub-30s schedule is still detected within its
        // grace window.
        #[cfg(feature = "db")]
        let schedule_overdue_sampler = Some(spawn_schedule_overdue_sampler(
            sampler_pools.into_iter().map(|shard| shard.pool).collect(),
            self.shutdown.clone(),
            self.registry.telemetry().clone(),
            self.config.poll_interval,
        ));
        #[cfg(not(feature = "db"))]
        let schedule_overdue_sampler: Option<tokio::task::JoinHandle<()>> = None;

        WorkerMonitoringHandles {
            queue_depth_sampler,
            concurrency_sampler,
            rate_limit_sampler,
            dlq_depth_samplers,
            timeout_checkers,
            poison_pill_reclaimers,
            pause_auto_resumers,
            rebalance_resumers,
            audit_export_checkers,
            orphaned_audit_export_scanners,
            session_slot_reconcilers,
            quota_key_reconcilers,
            history_oversized_sampler,
            workflow_active_sampler,
            worker_slot_sampler,
            db_pool_sampler,
            stranded_work_sampler,
            replication_sampler,
            schedule_overdue_sampler,
            queue_pause_sampler,
            dispatch_metrics_sampler,
            slot_tuners,
            workflow_slot_target,
            activity_slot_target,
        }
    }

    /// Start the fleet heartbeat of this worker on `pool`.
    ///
    /// `workflow_slot_target` and `activity_slot_target` come from the
    /// `WorkerMonitoringHandles` of `spawn_monitoring_tasks` (issue #548). The
    /// heartbeat's in-flight count must track the dispatch semaphores'
    /// *current* tuned target, not the static `max_concurrent_*` config value.
    /// A tuner can resize away from that value at any time. An untuned worker
    /// passes an atomic fixed at the configured max.
    ///
    /// `registration_pending` is this **pool's own** flag, returned by
    /// `register_in_fleet` for this same pool. It is deliberately not a field
    /// on `Worker`, because `run_multi_shard` spawns one heartbeat per shard. A
    /// shared flag would let a shard whose registration succeeded clear the
    /// retry a *failed* shard still needs (issue #804).
    #[allow(clippy::too_many_arguments)]
    pub(super) fn spawn_heartbeat_task(
        &self,
        pool: &DbPool,
        workflow_slot_target: Arc<AtomicUsize>,
        activity_slot_target: Arc<AtomicUsize>,
        heartbeat_cancel: CancellationToken,
        registration_pending: Arc<AtomicBool>,
        held_gate: crate::types::ShardId,
        // Issue #1815: this heartbeat's slot in the worker's shard peer views.
        // The single pool uses slot 0. `run_multi_shard` gives each shard its
        // own slot.
        shard_slot: usize,
    ) -> tokio::task::JoinHandle<()> {
        // Issue #1815: the cohort key carries the handler names.
        let registered_workflows: Vec<String> = self.registry.workflows.keys().cloned().collect();
        let registered_activities: Vec<String> = self.registry.activities.keys().cloned().collect();
        // The heartbeat has a dedicated cancel token. So liveness updates
        // continue during the Draining phase and stop only after the Stopped
        // transition is written.
        let shard_ids: Vec<i32> = self
            .config
            .shard_assignments
            .iter()
            .map(|s| s.as_i32())
            .collect();
        // See the matching comment in `register_in_fleet`: advertises the
        // tuned ceiling so it can never diverge from the tuned
        // in_flight_count this heartbeat reports.
        let max_concurrency =
            i32::try_from(self.workflow_permit_total + self.activity_permit_total)
                .unwrap_or(i32::MAX);
        crate::workers::spawn_worker_heartbeat(
            pool.clone(),
            crate::workers::WorkerRegistration {
                worker_id: self.config.worker_id.clone(),
                queues: self.config.queues.clone(),
                shard_assignments: shard_ids,
                max_concurrency,
                host: crate::workers::local_hostname(),
                version: Some(env!("CARGO_PKG_VERSION").to_string()),
                build_id: self.config.build_id.clone(),
                deployment_name: self.config.deployment_name.clone(),
                labels: self.fleet_labels(),
                max_concurrent_sessions: self.config.max_concurrent_sessions,
            },
            Arc::clone(&self.workflow_semaphore),
            workflow_slot_target,
            Arc::clone(&self.activity_semaphore),
            activity_slot_target,
            self.config.worker_heartbeat_interval,
            heartbeat_cancel,
            self.shutdown.clone(),
            Arc::clone(&self.remote_drain_deadline),
            Arc::clone(&self.drain_deadline_max),
            Arc::clone(&self.session_slots_in_use),
            registration_pending,
            self.registry.payload_codecs().clone(),
            Some(held_gate),
            crate::workers::OutlierProbe {
                window: Arc::clone(&self.task_outcomes),
                metrics: Arc::clone(&self.registry.telemetry().metrics),
                config: crate::worker_outlier::OutlierConfig::default(),
                // Peers are judged on the fleet-wide cadence, as the
                // capability-miss lookup does, not on this worker's own.
                fleet_stale_secs: capability_miss_fleet_stale_secs(
                    self.config.worker_heartbeat_interval,
                ),
                cohort: crate::workers::worker_cohort(&crate::workers::CohortPolicy {
                    queues: &self.config.queues,
                    queue_weights: &self.config.queue_weights,
                    build_id: &self.config.build_id,
                    labels: &self.config.labels,
                    slots: crate::workers::SlotPolicy::of(
                        self.config.max_concurrent_workflows,
                        self.config.max_concurrent_activities,
                        self.config.slot_tuner.as_ref(),
                    ),
                    session_slots: self.config.max_concurrent_sessions,
                    priority_aging_secs: self.config.priority_aging_secs,
                    fairness_keys: self.config.fairness_keys,
                    ineligible_activities: &self.ineligible_activities,
                    shard_assignments: &self.config.shard_assignments,
                    registered_workflows: &registered_workflows,
                    registered_activities: &registered_activities,
                    circuit_breakers: &self.registry.circuit_breakers(),
                    dispatch_channel: &self.dispatch_channel_shards(),
                    retry_budgets: self.registry.retry_budgets().config(),
                    adaptive_limits: self.registry.adaptive_limits().config(),
                    outcome_window: crate::worker_outlier::window_max_age(
                        self.config.worker_heartbeat_interval,
                    ),
                    peer_stale_secs: capability_miss_fleet_stale_secs(
                        self.config.worker_heartbeat_interval,
                    ),
                    execution: crate::workers::ExecutionPolicy {
                        sticky_timeout: self.config.sticky_timeout,
                        workflow_cache_size: self.config.workflow_cache_size,
                        workflow_cache_bytes: self.config.workflow_cache_bytes,
                        resident_workflows: self.config.resident_workflows,
                        workflow_task_timeout: self.config.workflow_task_timeout,
                        max_local_activity_start_to_close: self
                            .config
                            .max_local_activity_start_to_close,
                        workflow_panic_max_attempts: self.config.workflow_panic_max_attempts,
                        poison_pill_threshold: self.config.poison_pill_threshold,
                        cancellation_grace_period: self.config.cancellation_grace_period,
                        // The resolved state, not the mode: `Auto` fences
                        // only a database with a DR marker (issue #1823).
                        // The fence is pinned before the heartbeat starts.
                        dr_fencing: crate::replication::FenceRegistry::is_enabled(),
                        claim_loops: self.config.max_concurrent_claims,
                    },
                    payload: self.registry.payload_policy(),
                }),
                codecs: Some(self.registry.payload_codecs().clone()),
                compare: true,
                slot: shard_slot,
                shard_peers: Arc::clone(&self.outlier_peers),
                process_flags: crate::workers::ProcessOutlierFlags::for_recorder(
                    &self.registry.telemetry().metrics,
                ),
            }
            // Issue #1815: enter the cohort before any task runs.
            .seeded(),
            self.poll_held.clone(),
        )
    }
}
