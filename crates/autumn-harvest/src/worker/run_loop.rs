//! The run entry points and the multi-shard poll loop.

use super::attempt_support::{may_claim_tasks, single_pool_entrypoint_rejects};
use super::config::{DbPool, NOTIFY_FLUSH_TIMEOUT};
use super::dispatch_loop::DispatchLoopState;
#[cfg(feature = "db")]
use super::dispatch_loop::multi_shard_listener_url;
use super::owner_loop::AbortOnDrop;
use super::poll::{CapacityWait, ClaimTarget, DeciderTarget, LoopLean};
use super::runtime::{SettleEnd, Worker, WorkerMonitoringHandles};
#[cfg(feature = "db")]
use super::samplers::spawn_run_defaults_refresh;
#[cfg(feature = "wasm-activities")]
use super::shard_metrics::acquire_shard_conn;
use super::shard_metrics::shard_acquire_bound;
use super::startup::{fenced_startup_write, under_provisioned_shard_pools};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;
use tokio_util::sync::CancellationToken;
impl Worker {
    /// Run the main poll loop until shutdown is requested.
    ///
    /// This is the worker's entry point. It keeps polling until shutdown is
    /// requested, checking the cancellation token between poll iterations.
    ///
    /// When the worker has a `sharded_pool` with more than one shard,
    /// it drains all assigned shards via `run_poll_loop_multi` (issue #522).
    /// Otherwise it takes the single-shard path, `run_with_listener_bound`.
    ///
    /// The worker refuses to start, and logs an error, when an assigned shard
    /// has no pool or a WASM module seed fails. It also refuses when the DR
    /// fence cannot be resolved.
    pub async fn run(&self, pool: &DbPool) {
        self.register_notify_pools(pool);
        // Bind the global dispatch channel at the run boundary (issue #1431).
        // Every hint the run raises, in the poll loop or in a maintenance
        // loop, then goes to that channel.
        let bound = self.bound_channel();
        let run = self.with_eager_starts(Box::pin(self.run_bound(pool)));
        crate::dispatch::with_bound_channel(bound, Box::pin(run)).await;
        self.flush_notify_pools(pool).await;
    }

    /// The body of [`Worker::run`], inside the dispatch binding.
    #[allow(clippy::too_many_lines)]
    async fn run_bound(&self, pool: &DbPool) {
        // Defense-in-depth: refuse to start if ANY assigned shard is missing an
        // exact pool entry (issue #522). The authoritative check runs in
        // `HarvestRunner::start` and fails the process before this task spawns.
        // This guard remains for a direct `Worker::run` caller that bypasses
        // the runner. It still fails closed and does not advertise coverage for
        // shards it cannot serve.
        #[cfg(feature = "db")]
        {
            let missing = self.missing_assigned_shard_pools();
            if !missing.is_empty() {
                tracing::error!(
                    worker_id = %self.config.worker_id,
                    missing_shards = ?missing,
                    "one or more shard_assignments are missing from the sharded_pool; refusing to \
                     start this worker rather than advertising coverage for shards it cannot \
                     serve — check your ShardedDbPool configuration"
                );
                return;
            }
        }

        // Issue #2387: the guard keeps the refresh loop alive for the run.
        #[cfg(feature = "db")]
        let _run_defaults =
            spawn_run_defaults_refresh(Arc::clone(self.registry.run_defaults()), pool.clone());

        // Resolve the set of (ShardId, DbPool) claim targets from the sharded
        // pool when available, deduplicating by ShardId.
        #[cfg(feature = "db")]
        let shard_targets: Vec<(crate::types::ShardId, DbPool)> = {
            self.config.sharded_pool.as_ref().map_or_else(
                || {
                    self.config
                        .shard_assignments
                        .iter()
                        .map(|shard| (*shard, pool.clone()))
                        .collect()
                },
                |sharded| {
                    let mut seen = std::collections::HashSet::new();
                    self.config
                        .shard_assignments
                        .iter()
                        .filter(|shard| seen.insert(*shard))
                        .map(|shard| {
                            // The missing-shard guard at run() entry ensures
                            // an exact pool entry for every assigned shard. So
                            // this never falls back to the default pool under
                            // the wrong shard label (issue #522).
                            #[expect(
                                clippy::expect_used,
                                reason = "`run` checks every shard pool first"
                            )]
                            let shard_pool = sharded
                                .exact_pool_for(*shard)
                                .expect("assigned shard pool presence verified at run() entry")
                                .clone();
                            (*shard, shard_pool)
                        })
                        .collect()
                },
            )
        };
        #[cfg(not(feature = "db"))]
        let shard_targets: Vec<(crate::types::ShardId, DbPool)> = self
            .config
            .shard_assignments
            .iter()
            .map(|shard| (*shard, pool.clone()))
            .collect();

        // More than one distinct shard target → multi-shard loop.
        // One or zero targets (or single-pool fallback) → single-shard path.
        // Computed here, ahead of the WASM seed block below. Seeding then
        // applies the same per-call-site acquisition bound the multi-shard
        // path already uses (issue #1212).
        #[cfg(feature = "db")]
        let use_multi_shard = shard_targets.len() > 1
            && self
                .config
                .sharded_pool
                .as_ref()
                .is_some_and(|sp| sp.shard_ids().len() > 1);
        #[cfg(not(feature = "db"))]
        let use_multi_shard = false;

        // Issue #965: startup-seed. Make every builder-registered WASM activity
        // module available on each shard's database before the poll loop. An
        // embedder who only calls `HarvestBuilder::wasm_activity(...)` and
        // starts the worker then gets a working WASM activity, with no manual
        // publish. This SEEDS (activate-only-if-absent). It does NOT publish. A
        // restarted older worker that embeds v1 must not flip a shard the DB has
        // already hot-swapped to v2 back to v1 (issue #965). The embedded
        // bytes are always fetchable by hash, so in-flight pinned attempts and
        // this worker can run them. They become *active* only when no active
        // version exists yet. Idempotent, and per-shard.
        //
        // Fail closed (issue #965). The worker may fail to seed its
        // advertised WASM modules on an assigned shard. The connection can be
        // unavailable, or the seed can error (transient DB, migration or
        // validation failure). Then refuse to start, and do not enter the poll
        // loop. Otherwise the worker would advertise WASM activities that
        // resolve to a non-retryable `WasmModuleUnavailable` on that shard
        // indefinitely. This mirrors the missing-shard-pool guard at `run()`
        // entry.
        //
        // Bounded on multi-shard (issue #1212).
        // This loop is sequential. One exhausted or unreachable shard pool
        // can park it forever. No shard then reaches registration or
        // polling. A bounded acquisition still fails closed on that shard.
        // It matches the existing intent. It bounds the wait instead of
        // hanging. Single-shard passes `None`, which uses the pool's own
        // bound (issue #1788). That path has no peer shard to strand.
        #[cfg(feature = "wasm-activities")]
        {
            let registrations = self.registry.wasm_module_registrations();
            if !registrations.is_empty() {
                // Mirror the poll loop's `[] => pool` shape (see `claim_pool`
                // below). With no shard explicitly assigned (the default,
                // legacy single-shard worker), `shard_targets` is empty. The
                // worker then polls and resolves against the caller's default
                // `pool`, so seed that same pool here. Otherwise no
                // builder-registered WASM module is inserted. Every WASM
                // activity then resolves to a non-retryable
                // `WasmModuleUnavailable` in the common single-shard config
                // (issue #965). With explicit shard assignments, seed each
                // shard's pool. One list keeps seeding and polling in
                // agreement.
                let seed_targets: Vec<(Option<crate::types::ShardId>, &DbPool)> =
                    if shard_targets.is_empty() {
                        vec![(None, pool)]
                    } else {
                        shard_targets
                            .iter()
                            .map(|(shard, shard_pool)| (Some(*shard), shard_pool))
                            .collect()
                    };
                let seed_acquire_bound =
                    shard_acquire_bound(use_multi_shard, self.config.poll_interval);
                for (shard, shard_pool) in seed_targets {
                    match acquire_shard_conn(shard_pool, seed_acquire_bound).await {
                        Ok(mut conn) => {
                            let policy = self
                                .registry
                                .wasm_store()
                                .and_then(|store| store.trust_policy());
                            if let Err(e) = crate::wasm_store::seed_registered_wasm_modules(
                                &mut conn,
                                registrations,
                                policy.as_deref(),
                            )
                            .await
                            {
                                tracing::error!(
                                    worker_id = %self.config.worker_id,
                                    shard = ?shard,
                                    error = %e,
                                    "failed to seed registered wasm modules; refusing to start \
                                     this worker rather than advertising wasm activities it \
                                     cannot serve on this shard"
                                );
                                return;
                            }
                        }
                        Err(e) => {
                            tracing::error!(
                                worker_id = %self.config.worker_id,
                                shard = ?shard,
                                error = %e,
                                "failed to acquire a connection to seed registered wasm modules; \
                                 refusing to start this worker rather than advertising wasm \
                                 activities it cannot serve on this shard"
                            );
                            return;
                        }
                    }
                }
            }
        }

        if use_multi_shard {
            self.run_multi_shard(shard_targets, pool).await;
        } else {
            // Single-shard fast path. When exactly one shard target resolved,
            // claim from that shard's pool, not the caller's default pool. A
            // one-process-per-shard deployment assigned to a non-default shard
            // (e.g. shard_assignments = [1]) has two different pools. The
            // default pool would strand the assigned shard's work. With no
            // assignment, fall back to the default pool (legacy behavior).
            // Match on the slice, not `.first()`. The diesel prelude's
            // query-DSL traits are in scope. Probing `.first()` on the Vec
            // sends the trait solver into overflow (E0275).
            let claim_pool = match shard_targets.as_slice() {
                [(_, shard_pool), ..] => shard_pool,
                [] => pool,
            };
            // Listen on the database that is polled. Take a
            // one-process-per-shard deployment assigned to a non-default
            // shard. The global `notification_database_url` may point at a
            // different shard. A NOTIFY on the polled shard would then never
            // wake this worker (issue #522). So prefer this shard's entry in
            // `shard_notification_database_urls`.
            //
            // The global URL pairs with the default pool. So it is a safe
            // fallback only when the claim pool *is* that default pool. That
            // holds with no `ShardedDbPool`, or when the resolved shard is the
            // pool's `default_shard()`. It also holds when the shard is absent
            // from the map, so `pool_for` falls back to the default pool. A
            // single-shard wrapper, the shape of every legacy single-shard
            // deployment, therefore keeps its global LISTEN. With real
            // multi-shard routing, the resolved pool is shard-specific. The
            // global URL may then point at a different database, where a
            // NOTIFY never wakes this worker. So an absent per-shard URL means
            // poll-only for this shard, not a wrong-database listener (issue
            // #522).
            #[cfg(feature = "db")]
            let global_safe = match (shard_targets.as_slice(), self.config.sharded_pool.as_ref()) {
                ([(shard, _), ..], Some(sp)) => {
                    *shard == sp.default_shard() || sp.exact_pool_for(*shard).is_none()
                }
                // No sharded pool, or no resolved shard: the claim pool is
                // the default pool the global URL targets.
                _ => true,
            };
            #[cfg(not(feature = "db"))]
            let global_safe = true;
            let listener_url: Option<&str> = match shard_targets.as_slice() {
                [(shard_id, _), ..] => {
                    let per_shard = self
                        .config
                        .shard_notification_database_urls
                        .iter()
                        .find(|(s, _)| s == shard_id)
                        .map(|(_, url)| url.as_str());
                    per_shard.or_else(|| {
                        global_safe
                            .then_some(self.config.notification_database_url.as_deref())
                            .flatten()
                    })
                }
                [] => self.config.notification_database_url.as_deref(),
            };
            let listener = match listener_url {
                Some(database_url) => {
                    match crate::notify::QueueListener::connect(database_url, &self.config.queues)
                        .await
                    {
                        Ok(listener) => {
                            tracing::info!(
                                worker_id = %self.config.worker_id,
                                queues = ?listener.queues(),
                                "worker LISTEN/NOTIFY listener connected"
                            );
                            Some(listener)
                        }
                        Err(error) => {
                            tracing::warn!(
                                worker_id = %self.config.worker_id,
                                error = %error,
                                "failed to start LISTEN/NOTIFY listener; falling back to polling"
                            );
                            None
                        }
                    }
                }
                None => None,
            };
            // Issue #2253: the owner wakes use the URL of the queue
            // listener, and the shard of the claim loop.
            let poll_shard = match self.config.shard_assignments.as_slice() {
                [shard, ..] => Some(*shard),
                [] => None,
            };
            let _owner_wakes = listener_url.map(|url| self.spawn_owner_wakes(url, poll_shard));
            self.run_with_listener_bound(claim_pool, listener).await;
        }
    }

    /// Build one LISTEN/NOTIFY listener per assigned shard.
    ///
    /// A shard with no listener falls back to poll-interval dispatch latency.
    /// That is correct but slower. A `NOTIFY` on the wrong database never
    /// wakes the worker. So a listener is built only from a URL that provably
    /// points at that shard's own database.
    ///
    /// The global `notification_database_url` is **never** consulted here.
    /// It is set independently of `sharded_pool`, so nothing proves that it
    /// targets the database behind a given shard. A pool override
    /// (`HarvestRunnerResources::with_sharded_pool`) can leave it pointing at
    /// the *original* `harvest_pool`. Matching on the numeric default shard id
    /// would not establish that identity. The single-shard `global_safe` gate
    /// documents the same call for real multi-shard routing. An absent
    /// per-shard URL means **poll-only** for that shard, not a listener on the
    /// wrong database (issues #522 and #961).
    ///
    /// Consequence: take a deployment that auto-widens onto the multi-shard
    /// path (issue #961) with no `shard_notification_database_urls`. It falls
    /// back to poll-interval dispatch latency on **every** shard. That is a
    /// latency cost, never a correctness one: claiming always runs against the
    /// shard's own pool. The warning below names the one-call fix.
    async fn build_shard_listeners(
        &self,
        shard_targets: &[(crate::types::ShardId, DbPool)],
    ) -> Vec<Option<crate::notify::QueueListener>> {
        if self.config.shard_notification_database_urls.is_empty() {
            tracing::warn!(
                worker_id = %self.config.worker_id,
                "harvest: multi-shard worker has no shard_notification_database_urls; \
                 every shard falls back to poll-interval dispatch latency. The global \
                 notification_database_url is deliberately not used as a fallback here \
                 because nothing proves it targets a given shard's database. Set \
                 WorkerConfig::with_shard_notification_database_urls to restore \
                 LISTEN/NOTIFY wake-ups per shard."
            );
        }

        // Bounded (issue #1212).
        // This loop is sequential. It runs before the poll loop starts.
        // An unreachable notification host can stall the TCP connect step.
        // That stall can take minutes, or run forever behind a silent
        // firewall. It then strands every assigned shard, not only this
        // one. `build_shard_listeners` runs only from the multi-shard path.
        // So the bound always applies. A timed-out connect falls back to
        // polling on that shard. A connect error already takes the same
        // fallback.
        #[expect(
            clippy::expect_used,
            reason = "`multi_shard = true` always gives a bound"
        )]
        let connect_bound = shard_acquire_bound(true, self.config.poll_interval)
            .expect("multi_shard=true always yields Some bound");

        let mut shard_listeners: Vec<Option<crate::notify::QueueListener>> = Vec::new();
        for (shard_id, _) in shard_targets {
            let listener_url =
                multi_shard_listener_url(&self.config.shard_notification_database_urls, *shard_id);
            let listener = match listener_url {
                Some(url) => {
                    match tokio::time::timeout(
                        connect_bound,
                        crate::notify::QueueListener::connect(url, &self.config.queues),
                    )
                    .await
                    {
                        Ok(Ok(l)) => {
                            tracing::info!(
                                worker_id = %self.config.worker_id,
                                shard_id = %shard_id.as_i32(),
                                "per-shard LISTEN/NOTIFY listener connected"
                            );
                            Some(l)
                        }
                        Ok(Err(error)) => {
                            tracing::warn!(
                                worker_id = %self.config.worker_id,
                                shard_id = %shard_id.as_i32(),
                                error = %error,
                                "per-shard LISTEN/NOTIFY failed; shard will fall back to polling"
                            );
                            None
                        }
                        Err(_elapsed) => {
                            tracing::warn!(
                                worker_id = %self.config.worker_id,
                                shard_id = %shard_id.as_i32(),
                                bound = ?connect_bound,
                                "per-shard LISTEN/NOTIFY connect exceeded bound; shard will \
                                 fall back to polling"
                            );
                            None
                        }
                    }
                }
                None => None,
            };
            shard_listeners.push(listener);
        }
        shard_listeners
    }

    /// Multi-shard entry point (issue #522).
    ///
    /// `run` calls this when two or more distinct shard pools are active. Each
    /// shard gets its own optional LISTEN/NOTIFY listener (from
    /// `shard_notification_database_urls`). The poll loop calls
    /// `poll_once(shard_pool)` per shard, so per-shard ACID locality holds for
    /// free. `dispatch_task` already clones the pool it receives into the
    /// spawned task.
    ///
    /// Fleet presence (register + heartbeat + status) is written to **each**
    /// assigned shard's pool. So the shard-health readiness gate (Slice B) can
    /// see a covering live worker per shard.
    #[allow(clippy::too_many_lines)]
    async fn run_multi_shard(
        &self,
        shard_targets: Vec<(crate::types::ShardId, DbPool)>,
        default_pool: &DbPool,
    ) {
        tracing::info!(
            worker_id = %self.config.worker_id,
            queues = ?self.config.queues,
            shards = ?shard_targets.iter().map(|(s, _)| s.as_i32()).collect::<Vec<_>>(),
            "worker starting (multi-shard)"
        );

        // Cross-shard reads need a connection this process does not already
        // hold. One timeout checker runs per assigned shard. It holds its own
        // shard pool's connection for the whole `enforce_timeouts_once` pass.
        // So a pool of one has nothing left for a peer's read. Two reads need
        // it. One is `workflow_id`-addressed signal/cancel resolution (issue
        // #1146). The other is cross-shard `ExecutionId` delivery (issue #492,
        // which always had this requirement). Both degrade to "peer
        // uninspected, retry next tick" while the peer's own pass runs. Both
        // are bounded, so nothing wedges. But progress then depends on a free
        // peer connection, which is not a guarantee. Two connections per shard
        // pool make it one.
        //
        // Warn rather than refuse. A single-shard process needs no peer read
        // at all. This one may not use by-id addressing. Refusing to start over
        // a capacity hint would be a far worse failure than the degradation it
        // prevents.
        for shortfall in under_provisioned_shard_pools(&shard_targets) {
            let shards: Vec<i32> = shortfall.shards.iter().map(|s| s.as_i32()).collect();
            tracing::warn!(
                worker_id = %self.config.worker_id,
                shards = ?shards,
                max_size = shortfall.max_size,
                needed = shortfall.needed,
                "shard pool is provisioned below the {} connections this process needs \
                 from it: {} of this worker's scanners run against it and each holds one \
                 for its whole pass, leaving none for a peer shard's cross-shard read. \
                 Cross-shard signal/cancel delivery will degrade to retries. See \
                 docs/sharding.md",
                shortfall.needed,
                shortfall.shards.len()
            );
        }

        // Fence FIRST: pinning must precede fleet registration and the first
        // poll, so a DR-enabled worker is never briefly unfenced (issue
        // #954). The single-shard path has the same order. Do not move this
        // after the registration loop below. A worker in that window cannot
        // claim or persist, because the claim and persist gates are
        // structural. But it can appear as a live worker in
        // `harvest_workers`. It can also mutate rate-limit buckets on a shard
        // whose generation it has not yet pinned. A later
        // `pin_dr_generations` failure then leaves those registrations
        // behind, with no heartbeat started to clean them up.
        let Ok((dr_targets, held)) = self.pin_dr_generations(default_pool).await else {
            self.shutdown.cancel();
            return;
        };
        // A fence anywhere in this process stops this worker too (issue #1823).
        crate::replication::FenceRegistry::register_worker_shutdown(&self.shutdown);
        let _held_resolver = self.spawn_held_resolver(held);

        // Register + rate-limit buckets on every shard pool. Each shard keeps
        // its OWN pending flag: a shard whose registration failed must retry
        // even when a sibling shard succeeded (issue #804).
        // Each flag is SHARED (not copied) between that shard's heartbeat task
        // and that shard's slot in the poll loop. The heartbeat retries and
        // eventually clears it. The poll loop must observe the clearing to
        // resume claiming on that shard. See `may_claim_tasks`.
        //
        // Every per-shard acquisition here is bounded (issue #961).
        // `register_shards` is sequential. An unreachable or exhausted pool on
        // ONE shard would otherwise park it forever, and the poll loop below
        // would never start at all. That would strand every healthy shard. A
        // bounded failure instead arms that shard's pending flag, which its own
        // heartbeat task retries. See `shard_acquire_bound`.
        //
        // The retry guards live as long as this run (issue #1788).
        let (registration_pending_per_shard, _bucket_retries) =
            self.register_shards(&shard_targets).await;

        // Monitoring tasks use the default pool for non-shard-specific
        // monitors. The stranded-work sampler (added in
        // spawn_monitoring_tasks) uses the full ShardedDbPool, so it observes
        // every shard. The slot tuner's pool-pressure signal also gets every
        // shard's own pool (issue #548). This multi-shard path
        // dispatches tasks against those pools. So pressure on a non-default
        // shard can still trigger a shrink, not only pressure on
        // `default_pool`.
        let shard_pools_for_pressure: Vec<DbPool> =
            shard_targets.iter().map(|(_, p)| p.clone()).collect();
        let monitors =
            self.spawn_monitoring_tasks(default_pool, &shard_pools_for_pressure, dr_targets);
        let heartbeat_cancel = CancellationToken::new();

        // Spawn one heartbeat task per shard pool so every shard's harvest_workers
        // table reflects this worker. All shards' heartbeats share the same
        // live-target atomics from the single `spawn_monitoring_tasks` call
        // above, so every shard's row reports the same tuned in-flight view.
        let heartbeat_handles: Vec<_> = shard_targets
            .iter()
            .zip(&registration_pending_per_shard)
            .enumerate()
            .map(|(index, ((shard, shard_pool), pending))| {
                AbortOnDrop::new(self.spawn_heartbeat_task(
                    shard_pool,
                    Arc::clone(&monitors.workflow_slot_target),
                    Arc::clone(&monitors.activity_slot_target),
                    heartbeat_cancel.clone(),
                    Arc::clone(pending),
                    *shard,
                    index,
                ))
            })
            .collect();

        // Issue #2252: one owner loop per database. Colocated targets share
        // its key.
        let owner_loops = self.spawn_owner_loops(&shard_targets);

        let shard_listeners = self.build_shard_listeners(&shard_targets).await;
        // Issue #2253: one owner wake task per shard with a listener URL.
        let _owner_wakes: Vec<AbortOnDrop> = shard_targets
            .iter()
            .filter_map(|(shard, _)| {
                multi_shard_listener_url(&self.config.shard_notification_database_urls, *shard)
                    .map(|url| self.spawn_owner_wakes(url, Some(*shard)))
            })
            .collect();

        // Use each assigned shard's dispatch channel, captured once by
        // `Worker::new` and held for the whole loop (issue #1429 follow-up).
        // A `None` entry here means dispatch was never
        // installed for this span; that shard then polls Postgres, same as
        // no channel at all.
        //
        // This reads `self.shard_dispatch`, not `dispatch::installed_for_shard`
        // again. See `Worker::new`'s own capture site for why re-reading
        // global state here is risky. This task starts well after that
        // validation, in exactly the gap a racing, overlapping runner's
        // own install could land in.
        let shard_dispatch: Vec<Option<crate::dispatch::InstalledDispatch>> = shard_targets
            .iter()
            .map(|(shard, _)| self.shard_dispatch.get(shard).cloned())
            .collect();

        // The followers poll Postgres where the leader would (no global
        // channel on this path).
        let more_work = tokio::sync::Notify::new();
        let acquire_bound = shard_acquire_bound(true, self.config.poll_interval);
        let claim_targets: Vec<ClaimTarget<'_>> = shard_targets
            .iter()
            .zip(&registration_pending_per_shard)
            .map(|((shard, shard_pool), pending)| ClaimTarget {
                shard: Some(*shard),
                pool: shard_pool,
                registration_pending: pending,
                acquire_bound,
                global_dispatch: false,
            })
            .collect();
        self.warn_if_claim_loops_fill_pools(&claim_targets);
        self.set_claim_targets(&claim_targets);
        // Issue #2255: one owner decider per database. The canonical target
        // of a colocated group runs it, because one scan serves the group.
        let deciders: Vec<DeciderTarget<'_>> = claim_targets
            .iter()
            .filter(|target| {
                self.owner_shard_of(target.shard)
                    == crate::decision_owner::OwnerKey::pool_shard(target.shard)
            })
            .map(|target| DeciderTarget {
                shard: target.shard,
                pool: target.pool,
                registration_pending: target.registration_pending,
                acquire_bound: target.acquire_bound,
            })
            .collect();
        tokio::join!(
            self.run_poll_loop_multi(
                shard_targets.clone(),
                shard_listeners,
                &registration_pending_per_shard,
                &shard_dispatch,
                &more_work,
            ),
            self.run_claim_followers(&claim_targets, &more_work),
            self.run_owner_deciders(&deciders),
        );

        tracing::info!(worker_id = %self.config.worker_id, "shutdown signal received (multi-shard)");

        // Bounded (issue #1209): the shutdown writes visit the shards one by
        // one, so one exhausted shard pool must not park the others' writes.
        let shutdown_acquire_bound = shard_acquire_bound(true, self.config.poll_interval);
        self.drain_releasing_sticky_pins(&shard_targets, shutdown_acquire_bound)
            .await;
        for (pool, handle) in &owner_loops {
            self.release_owner_partitions(pool, handle, shutdown_acquire_bound)
                .await;
        }

        // Stopped: mark every shard pool's worker row stopped, then cancel heartbeats.
        for (shard, shard_pool) in &shard_targets {
            self.transition_fleet_status(
                shard_pool,
                Some(*shard),
                crate::workers::WorkerStatus::Stopped,
                shutdown_acquire_bound,
            )
            .await;
        }
        heartbeat_cancel.cancel();

        for handle in heartbeat_handles {
            if let Err(error) = handle.join().await {
                tracing::warn!(
                    worker_id = %self.config.worker_id,
                    error = %error,
                    "worker heartbeat task failed during multi-shard shutdown"
                );
            }
        }
        // Reuse the cleanup path for the monitoring tasks.
        self.shutdown_and_cleanup_monitors(monitors).await;

        tracing::info!(worker_id = %self.config.worker_id, "worker stopped (multi-shard)");
    }

    /// Multi-shard poll loop (issue #522).
    ///
    /// Each iteration tries every shard in order. The first shard that yields
    /// a task causes an immediate `continue`, so the loop stays hot while
    /// there is work anywhere. When all shards are idle, it waits in
    /// `tokio::select!` on all per-shard listeners before the next full scan.
    /// A shard without a listener falls back to a `poll_interval` sleep.
    ///
    /// A Postgres claim that a peer can add to wakes one follower through
    /// `more_work`.
    /// See [`Self::run_claim_followers`].
    // significant_drop_tightening: `capacity` borrows the worker, and one
    // branch of the wait consumes it.
    #[allow(clippy::significant_drop_tightening)]
    async fn run_poll_loop_multi(
        &self,
        shard_targets: Vec<(crate::types::ShardId, DbPool)>,
        mut shard_listeners: Vec<Option<crate::notify::QueueListener>>,
        registration_pending_per_shard: &[Arc<AtomicBool>],
        shard_dispatch: &[Option<crate::dispatch::InstalledDispatch>],
        more_work: &tokio::sync::Notify,
    ) {
        let _poller = self.poller_guard();
        let n = shard_targets.len();
        // Rotating start index prevents the first shard from being permanently
        // favoured when multiple shards have work (issue #522).
        let mut start_idx = 0usize;
        // One dispatch-loop state per shard (issue #1429), inert for a shard
        // with no channel installed. Persisted across iterations, unlike
        // `shard_dispatch` itself: the reconcile cursor and the degraded-mode
        // cooldown must survive from one iteration to the next.
        let mut dispatch_states: Vec<DispatchLoopState> = shard_targets
            .iter()
            .map(|_| DispatchLoopState::new())
            .collect();
        // One lean-claim state per shard (issue #2680). A fallback on one
        // shard says nothing about the rows of the next shard.
        let mut lean = vec![LoopLean::new(); n];

        while !self.shutdown.is_cancelled() {
            let mut any_claimed = false;
            for i in 0..n {
                let idx = (start_idx + i) % n;
                // Skip a shard whose own registration is still unverified. On
                // that shard this worker is not a fleet member, so it must not
                // claim (see `may_claim_tasks`). The flag is per shard, so
                // sibling shards are unaffected.
                // Fully qualified: diesel's blanket `RunQueryDsl::load` is in
                // scope here and shadows the inherent `AtomicBool::load` through
                // the `Arc` deref.
                if !may_claim_tasks(AtomicBool::load(
                    &registration_pending_per_shard[idx],
                    Ordering::Relaxed,
                )) {
                    continue;
                }
                // Issue #1429: a shard with its own dispatch channel installed
                // reads and claims through it, exactly like the single-pool
                // loop's dispatch branch. A shard with none polls Postgres,
                // unchanged.
                let dispatched: u32 = if let Some(installed) = &shard_dispatch[idx] {
                    self.run_dispatch_iteration(
                        &shard_targets[idx].1,
                        Some(shard_targets[idx].0),
                        installed,
                        &mut dispatch_states[idx],
                        n,
                    )
                    .await
                } else {
                    let polled = self
                        .poll_once(
                            &shard_targets[idx].1,
                            shard_acquire_bound(true, self.config.poll_interval),
                            Some(shard_targets[idx].0),
                            Some(&mut lean[idx]),
                        )
                        .await;
                    if polled.wakes_peer {
                        more_work.notify_one();
                    }
                    polled.rows
                };
                if dispatched > 0 {
                    any_claimed = true;
                    // Per-shard dispatch counter (issue #961, AC5), once per
                    // dispatched task (issue #1429) rather than
                    // once per poll call. A batched dispatch-channel read may
                    // claim several leases in one `run_dispatch_iteration`
                    // call, and a batch claim of `poll_once` several rows.
                    self.record_shard_dispatched_many(shard_targets[idx].0, dispatched);
                    // Advance start past the shard that just claimed so the
                    // next hot iteration tries the next shard first.
                    start_idx = (idx + 1) % n;
                    break;
                }
            }
            if any_claimed {
                continue;
            }
            // All idle — rotate start so the next iteration begins at the next
            // shard in round-robin order regardless of which fired a NOTIFY.
            start_idx = (start_idx + 1) % n;

            // A NOTIFY polled first, and that poll was empty (issue #2422).
            match self
                .settle_if_pending(self.shard_notify(&mut shard_listeners))
                .await
            {
                SettleEnd::Skipped => {}
                SettleEnd::Cut => continue,
                SettleEnd::Slept(plan) => {
                    // Drain each listener. A short circuit would leave a
                    // NOTIFY queued for an extra poll.
                    let queued = shard_listeners
                        .iter_mut()
                        .flatten()
                        .fold(false, |any, listener| listener.take_queued() | any);
                    self.owe_settle_after_sleep(plan, queued);
                    continue;
                }
            }

            // All shards idle — poll all per-shard listeners in round-robin
            // with a short per-listener timeout (issue #522). Notifications are
            // buffered in each listener's channel so no wake-up is lost.
            // Sequential round-robin avoids borrow-checker issues with
            // select_all over &mut references while still letting any listener
            // wake the loop.
            // A full pool also wakes on a released permit (issue #1787).
            let capacity = self.capacity_wait();

            if shard_listeners.iter().all(Option::is_none) {
                if self.wait_without_listeners(capacity).await {
                    break;
                }
            } else {
                self.wait_on_shard_listeners(&mut shard_listeners, capacity)
                    .await;
            }
        }
    }

    /// Wait for one `poll_interval` when no shard has a listener. Used by
    /// [`Self::run_poll_loop_multi`].
    ///
    /// Any local wake ends the wait early. A cut settle still owes its poll
    /// here (issue #2418). Returns `true` on shutdown.
    pub(super) async fn wait_without_listeners(&self, capacity: CapacityWait<'_>) -> bool {
        tokio::select! {
            () = self.shutdown.cancelled() => true,
            () = capacity.woken() => false,
            () = self.deferral_due.notified() => false,
            () = self.decision_done.notified() => false,
            () = self.owed_poll() => false,
            () = self.owner_woken.notified() => false,
            () = tokio::time::sleep(self.config.poll_interval) => false,
        }
    }

    /// Wait on every per-shard listener in round-robin, for up to one
    /// `poll_interval`. Used by [`Self::run_poll_loop_multi`].
    ///
    /// `capacity`, a due deferral, a local decision, an owed poll and an owner
    /// wake can also end the wait (issue #1787). A NOTIFY or an owner wake
    /// marks a settle as due.
    async fn wait_on_shard_listeners(
        &self,
        shard_listeners: &mut [Option<crate::notify::QueueListener>],
        capacity: CapacityWait<'_>,
    ) {
        let poll_interval = self.config.poll_interval;
        let shutdown = &self.shutdown;
        // Poll each listener with a short cap; overall timeout = poll_interval.
        let per_check = Duration::from_millis(10).min(poll_interval);
        let deadline = tokio::time::Instant::now() + poll_interval;
        let mut notified = false;
        let capacity = capacity.woken();
        tokio::pin!(capacity);

        'notify_wait: while tokio::time::Instant::now() < deadline && !shutdown.is_cancelled() {
            // One check per round of listener slices. A released
            // permit waits at most one round.
            if futures::FutureExt::now_or_never(capacity.as_mut()).is_some() {
                break 'notify_wait;
            }
            if futures::FutureExt::now_or_never(self.deferral_due.notified()).is_some() {
                break 'notify_wait;
            }
            // Issue #2418: a local commit is visible, so it does not settle.
            if futures::FutureExt::now_or_never(self.decision_done.notified()).is_some()
                || futures::FutureExt::now_or_never(self.owed_poll()).is_some()
            {
                break 'notify_wait;
            }
            // An owner wake is a NOTIFY too, so it settles (issue #2253).
            if futures::FutureExt::now_or_never(self.owner_woken.notified()).is_some() {
                notified = true;
                break 'notify_wait;
            }
            if self.shard_listener_round(shard_listeners, per_check).await {
                notified = true;
                break 'notify_wait;
            }
            // With no listener left, nothing remains to await. The loop ends
            // and does not spin until the deadline.
            if shard_listeners.iter().all(Option::is_none) {
                break 'notify_wait;
            }
        }
        if notified {
            self.owe_settle(crate::notify::SettleState::Due);
        }
    }

    /// Wait on each shard listener in turn, for up to `per_check` each.
    ///
    /// Returns `true` at the first NOTIFY. The round removes a listener that
    /// fails or whose channel closed, and ends there. A closed channel
    /// returns at once, so a kept one would make each round spin.
    async fn shard_listener_round(
        &self,
        shard_listeners: &mut [Option<crate::notify::QueueListener>],
        per_check: Duration,
    ) -> bool {
        let mut broken_idx: Option<usize> = None;
        for (i, slot) in shard_listeners.iter_mut().enumerate() {
            if let Some(listener) = slot.as_mut() {
                match listener.wait_for_notification_outcome(per_check).await {
                    Ok(crate::notify::QueueWaitOutcome::Notification(_)) => return true,
                    Ok(crate::notify::QueueWaitOutcome::TimedOut) => {}
                    Ok(crate::notify::QueueWaitOutcome::ChannelClosed) => {
                        tracing::warn!(
                            worker_id = %self.config.worker_id,
                            shard_idx = i,
                            "LISTEN/NOTIFY channel closed for shard; removing listener"
                        );
                        broken_idx = Some(i);
                        break;
                    }
                    Err(error) => {
                        tracing::warn!(
                            worker_id = %self.config.worker_id,
                            shard_idx = i,
                            error = %error,
                            "LISTEN/NOTIFY wait failed for shard; removing listener"
                        );
                        broken_idx = Some(i);
                        break;
                    }
                }
            }
        }
        if let Some(i) = broken_idx {
            shard_listeners[i] = None;
        }
        false
    }

    /// Resolve at the first NOTIFY on a shard listener, for the cut of a
    /// settle.
    ///
    /// The wait ends after [`crate::notify::SETTLE_DELAY_MAX`] and then stays
    /// pending, because no settle lasts longer. A round removes a closed
    /// listener, so the loop does not spin. With no listener left, the
    /// future stays pending.
    pub(super) async fn shard_notify(
        &self,
        shard_listeners: &mut [Option<crate::notify::QueueListener>],
    ) {
        let until = tokio::time::Instant::now() + crate::notify::SETTLE_DELAY_MAX;
        let per_check = Duration::from_millis(10).min(self.config.poll_interval);
        while tokio::time::Instant::now() < until && shard_listeners.iter().any(Option::is_some) {
            if self.shard_listener_round(shard_listeners, per_check).await {
                return;
            }
        }
        std::future::pending::<()>().await;
    }

    /// Join every monitoring task of the multi-shard path, and log each one
    /// that failed.
    async fn shutdown_and_cleanup_monitors(&self, monitors: WorkerMonitoringHandles) {
        for handle in monitors.timeout_checkers {
            if let Err(error) = handle.await {
                tracing::warn!(error = %error, "timeout checker failed during shutdown");
            }
        }
        for handle in monitors.poison_pill_reclaimers {
            if let Err(error) = handle.await {
                tracing::warn!(error = %error, "poison-pill reclaimer failed during shutdown");
            }
        }
        for handle in monitors.session_slot_reconcilers {
            if let Err(error) = handle.await {
                tracing::warn!(error = %error, "session slot reconciler failed during shutdown");
            }
        }
        for handle in monitors.quota_key_reconcilers {
            if let Err(error) = handle.await {
                tracing::warn!(error = %error, "quota_key reconciler failed during shutdown");
            }
        }
        for handle in monitors.pause_auto_resumers {
            if let Err(error) = handle.await {
                tracing::warn!(error = %error, "pause auto-resumer failed during shutdown");
            }
        }
        for handle in monitors.rebalance_resumers {
            if let Err(error) = handle.await {
                tracing::warn!(error = %error, "rebalance-resume scanner failed during shutdown");
            }
        }
        for handle in monitors.audit_export_checkers {
            if let Err(error) = handle.await {
                tracing::warn!(error = %error, "audit-export checker failed during shutdown");
            }
        }
        for owner in monitors.orphaned_audit_export_scanners {
            crate::scanner_health::deregister_scanner(owner);
        }
        if let Err(error) = monitors.queue_depth_sampler.await {
            tracing::warn!(error = %error, "queue depth sampler failed during shutdown");
        }
        if let Err(error) = monitors.concurrency_sampler.await {
            tracing::warn!(error = %error, "concurrency sampler failed during shutdown");
        }
        if let Err(error) = monitors.rate_limit_sampler.await {
            tracing::warn!(error = %error, "rate limit sampler failed during shutdown");
        }
        for sampler in monitors.dlq_depth_samplers {
            if let Err(error) = sampler.await {
                tracing::warn!(error = %error, "dlq depth sampler failed during shutdown");
            }
        }
        if let Err(error) = monitors.history_oversized_sampler.await {
            tracing::warn!(error = %error, "history oversized sampler failed during shutdown");
        }
        if let Err(error) = monitors.workflow_active_sampler.await {
            tracing::warn!(error = %error, "active workflow sampler failed during shutdown");
        }
        if let Some(handle) = monitors.worker_slot_sampler
            && let Err(error) = handle.await
        {
            tracing::warn!(error = %error, "worker slot sampler failed during shutdown");
        }
        if let Some(handle) = monitors.db_pool_sampler
            && let Err(error) = handle.join().await
        {
            tracing::warn!(error = %error, "db pool sampler failed during shutdown");
        }
        if let Some(handle) = monitors.stranded_work_sampler
            && let Err(error) = handle.await
        {
            tracing::warn!(error = %error, "stranded-work sampler failed during shutdown");
        }
        if let Some(handle) = monitors.replication_sampler
            && let Err(error) = handle.await
        {
            tracing::warn!(error = %error, "DR replication sampler failed during shutdown");
        }
        if let Some(handle) = monitors.schedule_overdue_sampler
            && let Err(error) = handle.await
        {
            tracing::warn!(error = %error, "schedule overdue sampler failed during shutdown");
        }
        if let Some(handle) = monitors.queue_pause_sampler
            && let Err(error) = handle.await
        {
            tracing::warn!(error = %error, "queue pause sampler failed during shutdown");
        }
        if let Err(error) = monitors.dispatch_metrics_sampler.await {
            tracing::warn!(error = %error, "dispatch metrics sampler failed during shutdown");
        }
        for handle in monitors.slot_tuners {
            if let Err(error) = handle.await {
                tracing::warn!(error = %error, "slot tuner loop failed during shutdown");
            }
        }
    }

    /// Run the worker loop using a pre-connected optional listener.
    ///
    /// This lets callers separate listener startup from task polling when they
    /// need tighter control over startup sequencing.
    pub async fn run_with_listener(
        &self,
        pool: &DbPool,
        listener: Option<crate::notify::QueueListener>,
    ) {
        // A direct caller of this entry point skips `run`, so bind here too
        // (issue #1431).
        self.register_notify_pools(pool);
        // It also skips the run-default refresh loop of `run` (issue #2387).
        #[cfg(feature = "db")]
        let _run_defaults =
            spawn_run_defaults_refresh(Arc::clone(self.registry.run_defaults()), pool.clone());
        let bound = self.bound_channel();
        let run = self.with_eager_starts(Box::pin(self.run_with_listener_bound(pool, listener)));
        crate::dispatch::with_bound_channel(bound, Box::pin(run)).await;
        self.flush_notify_pools(pool).await;
    }

    /// Start the post-commit notify sender for each pool this worker writes
    /// to (issue #1796).
    fn register_notify_pools(&self, pool: &DbPool) {
        for pool in self.notify_pools(pool) {
            crate::notify::register_pool(pool);
        }
    }

    /// Send the wakes of the last writes before the runtime can stop the
    /// notify senders (issue #1796).
    async fn flush_notify_pools(&self, pool: &DbPool) {
        for pool in self.notify_pools(pool) {
            crate::notify::register_pool(pool)
                .flush(NOTIFY_FLUSH_TIMEOUT)
                .await;
        }
    }

    /// The run pool and every shard pool of this worker.
    fn notify_pools<'a>(&'a self, pool: &'a DbPool) -> impl Iterator<Item = &'a DbPool> {
        std::iter::once(pool).chain(
            self.config
                .sharded_pool
                .iter()
                .flat_map(|sharded| sharded.iter_shards().map(|(_, pool)| pool)),
        )
    }

    /// The body of [`Worker::run_with_listener`], inside the dispatch binding.
    async fn run_with_listener_bound(
        &self,
        pool: &DbPool,
        listener: Option<crate::notify::QueueListener>,
    ) {
        tracing::info!(
            worker_id = %self.config.worker_id,
            queues = ?self.config.queues,
            "worker starting"
        );

        // Fail closed on a multi-shard config reaching this single-pool
        // entrypoint (issue #961). This registers, heartbeats and polls
        // exactly `pool`. It attributes every dispatch to
        // `shard_assignments[0]`. With auto-resolved multi-shard assignments,
        // it would advertise fleet coverage for shards it never drains. That
        // suppresses the stranded-shard signals of issue #961.
        // `Worker::run` routes a genuine multi-shard config to
        // `run_multi_shard`. Its internal call reaches here only when
        // `use_multi_shard` is false. So this guard fires only for a direct
        // embedder.
        //
        // Gated on a configured `ShardedDbPool`. Without one, every assignment
        // resolves to this same `pool`. So one poll loop drains them all, and
        // the coverage is genuine. See `single_pool_entrypoint_rejects`.
        #[cfg(feature = "db")]
        let has_sharded_pool = self.config.sharded_pool.is_some();
        #[cfg(not(feature = "db"))]
        let has_sharded_pool = false;
        if single_pool_entrypoint_rejects(self.config.shard_assignments.len(), has_sharded_pool) {
            tracing::error!(
                worker_id = %self.config.worker_id,
                shard_assignments = ?self
                    .config
                    .shard_assignments
                    .iter()
                    .map(|s| s.as_i32())
                    .collect::<Vec<_>>(),
                "run_with_listener drains a single pool but this worker resolved multiple shard \
                 assignments; refusing to start rather than advertising coverage for shards it \
                 would never poll — call Worker::run for multi-shard, or pin this worker with \
                 WorkerConfig::with_shard_assignments([one_shard])"
            );
            return;
        }

        // Fence FIRST: pinning must precede fleet registration and the first
        // poll, so a DR-enabled worker is never briefly unfenced (issue #954).
        let Ok((dr_targets, held)) = self.pin_dr_generations(pool).await else {
            self.shutdown.cancel();
            return;
        };
        // A fence anywhere in this process stops this worker too (issue #1823).
        crate::replication::FenceRegistry::register_worker_shutdown(&self.shutdown);
        let _held_resolver = self.spawn_held_resolver(held);

        // A held or fenced shard gets no startup write (issue #1823). The
        // heartbeat and the bucket retry write later, under the fence.
        let held_gate = self
            .dr_fence_targets(pool)
            .map_or(crate::types::ShardId::UNENCODED, |(_, shard)| shard);
        // Register this worker in the fleet table. The returned flag arms this
        // pool's heartbeat retry when the atomic pair did not commit.
        //
        // The flag is shared (not copied) between this pool's heartbeat task and
        // its poll loop. The heartbeat retries and eventually clears it. The
        // poll loop must observe that clearing to resume claiming. See
        // `may_claim_tasks` for why an unregistered worker must not claim.
        let registration_pending = Arc::new(AtomicBool::new(
            fenced_startup_write(pool, held_gate, self.register_in_fleet(pool, None))
                .await
                .unwrap_or(true),
        ));

        // Auto-register rate limit buckets for the activities configured on this worker.
        // A registration that does not complete runs again in the background.
        let buckets_done = fenced_startup_write(
            pool,
            held_gate,
            self.register_rate_limit_buckets(pool, None),
        )
        .await
        .unwrap_or(false);
        let _bucket_retry =
            (!buckets_done).then(|| self.spawn_rate_limit_bucket_retry(pool, None, held_gate));

        let monitors = self.spawn_monitoring_tasks(pool, std::slice::from_ref(pool), dr_targets);
        let heartbeat_cancel = CancellationToken::new();
        let heartbeat_handle = AbortOnDrop::new(self.spawn_heartbeat_task(
            pool,
            Arc::clone(&monitors.workflow_slot_target),
            Arc::clone(&monitors.activity_slot_target),
            heartbeat_cancel.clone(),
            Arc::clone(&registration_pending),
            held_gate,
            0,
        ));

        // The single-shard path resolves at most one shard target, and that
        // target is always `shard_assignments[0]` (see the shard-target
        // resolution in `run`). `shard_assignments` is non-empty by
        // construction after `resolve_shard_assignments` (issue #961), so the
        // fallback is unreachable in practice and only guards a hand-built
        // `WorkerRuntimeConfig` that bypassed `Worker::new`.
        //
        // Match on the slice, not `.first()`. Diesel's query-DSL prelude is in
        // scope, and `.first()` on a `Vec` sends the trait solver into
        // overflow. The shard-target resolution in `run` documents the same
        // footgun.
        // `None` when the worker has no shard identity at all (no assignments
        // and no sharded pool) — see the emission site in `run_poll_loop`.
        let poll_shard = match self.config.shard_assignments.as_slice() {
            [shard, ..] => Some(*shard),
            [] => None,
        };
        // Issue #2252: the owner loop of this pool's database. Every
        // assignment of a single pool shares it, so one key serves them all.
        let owner_loop = self.spawn_owner_loop(
            pool,
            crate::decision_owner::OwnerKey::pool_shard(poll_shard),
            self.single_pool_splits_a_group(pool),
        );

        // Decide the dispatch span once, here, and hold it for the whole loop
        // (issue #1312). It stops a wide-span worker from using a global
        // channel. `Worker::new` can capture one next to full per-shard
        // coverage.
        let dispatch_allowed = self.dispatch_span_allowed();

        self.run_single_pool_claim_loops(
            pool,
            poll_shard,
            listener,
            &registration_pending,
            dispatch_allowed,
        )
        .await;

        tracing::info!(worker_id = %self.config.worker_id, "shutdown signal received");

        // Mark the worker Draining and release its pins while the drain
        // runs. `None`: the single-shard path has no peer to strand, so it
        // uses the pool's own bound (issue #1788). This worker claims no new
        // task now, so a wake during the drain does not re-arm a pin.
        //
        // The drain starts at once, so its deadline and cancel point count
        // from the signal. A slow pool cannot spend the grace period on
        // this bookkeeping first (issue #1813).
        let bookkeeping = async {
            self.transition_fleet_status(pool, None, crate::workers::WorkerStatus::Draining, None)
                .await;
            self.release_sticky_pins(pool, None, None).await;
        };
        tracing::info!(worker_id = %self.config.worker_id, "draining in-flight tasks");
        tokio::join!(bookkeeping, self.drain_in_flight());
        // Issue #2252: no decision of this worker runs now, so hand the
        // partitions over in one statement.
        self.release_owner_partitions(pool, &owner_loop, None).await;
        // A single pool names its shard through the default pin.
        self.keep_lease_while_handlers_run(vec![(None, pool.clone())]);

        // A decision that parked during the drain pinned its task again.
        // Release once more. A task that outlived the drain keeps its pin.
        self.release_sticky_pins(pool, None, None).await;
        self.close_workflow_cache().await;

        // All tasks complete — mark Stopped, then stop the heartbeat task.
        self.transition_fleet_status(pool, None, crate::workers::WorkerStatus::Stopped, None)
            .await;
        heartbeat_cancel.cancel();

        self.shutdown_and_cleanup(heartbeat_handle, monitors).await;

        tracing::info!(worker_id = %self.config.worker_id, "worker stopped");
    }

    /// Pin this worker's cross-region DR write-authority epoch for every shard
    /// it can reach (issues #954, #1823).
    ///
    /// Runs **before** the worker registers in the fleet or claims anything, so
    /// there is no window in which a fenced worker is unfenced.
    /// [`crate::replication::pin_process_fence`] resolves the mode. `Auto`
    /// fences when a shard database carries a DR marker. For each fenced shard
    /// it provisions the `harvest_shard_generation` row if absent and pins the
    /// epoch in force. From then on the claim gate and the persist assert
    /// compare against that pinned value.
    ///
    /// Returns the fenced `(shard, pool)` targets (`None` when the worker runs
    /// unfenced) and the shards it holds, or `Err(())` when it must not start.
    /// A held shard is one the worker could not probe. See
    /// [`crate::replication::pin_worker_fence`].
    ///
    /// # Fail closed
    ///
    /// If a shard's epoch cannot be read, or the configuration disagrees with
    /// the database, this **refuses to start the worker** rather than running
    /// unfenced. A silent downgrade to "no fencing today" is worse than a
    /// failed start. A failed start is visible, and a supervisor retries it.
    /// A silent downgrade is found only during a failover.
    #[cfg(feature = "db")]
    #[allow(clippy::type_complexity)]
    async fn pin_dr_generations(
        &self,
        fallback_pool: &DbPool,
    ) -> Result<
        (
            Option<Vec<(crate::types::ShardId, DbPool)>>,
            Vec<(crate::types::ShardId, DbPool)>,
        ),
        (),
    > {
        crate::replication::pin_worker_fence(
            self.config.dr.fencing,
            &self.config.dr.slot_prefix,
            self.dr_fence_targets(fallback_pool),
            fallback_pool,
            &self.config.shard_assignments,
        )
        .await
        .map_err(|error| {
            tracing::error!(
                worker_id = %self.config.worker_id,
                error = %error,
                "refusing to start: cross-region DR fencing could not be resolved"
            );
        })
    }
}
