//! Fleet registration, shard registration and fleet status of the worker.

use super::attempt_support::{register_static_rate_limit_buckets, retry_until_done};
use super::config::DbPool;
use super::owner_loop::AbortOnDrop;
use super::runtime::Worker;
use super::shard_metrics::{acquire_shard_conn, shard_acquire_bound};
use super::startup::{fenced_shutdown_write, fenced_startup_write};
use crate::queue;
use diesel_async::AsyncPgConnection;
use std::sync::Arc;
use std::sync::atomic::AtomicBool;
use std::time::Duration;
impl Worker {
    /// Warn and set a gauge for each served queue that has a build policy
    /// while this worker has an empty `build_id` (issue #1805).
    ///
    /// Such a worker cannot claim pinned runs. A failed policy read is
    /// logged and skipped, because the check is advisory.
    async fn flag_empty_build_policy_queues(&self, conn: &mut diesel_async::AsyncPgConnection) {
        if !self.config.build_id.is_empty() {
            return;
        }
        let policies = match crate::build_routing::list_build_policies(conn).await {
            Ok(policies) => policies,
            Err(error) => {
                tracing::warn!(error = %error, "build policy read for empty build_id check failed");
                return;
            }
        };
        for queue in crate::build_routing::empty_build_policy_queues(
            &self.config.build_id,
            &self.config.queues,
            &policies,
        ) {
            tracing::warn!(
                worker_id = %self.config.worker_id,
                queue = %queue,
                "worker has an empty build_id on a queue with a build policy; \
                 it cannot claim pinned runs"
            );
            self.registry
                .telemetry()
                .metrics
                .record_worker_empty_build_policy(&queue);
        }
    }

    /// Register or re-register this worker in the fleet table.
    ///
    /// Returns `true` when the atomic register+invalidate pair did **not**
    /// commit. The caller must then arm this pool's heartbeat retry (issue
    /// #804).
    ///
    /// The answer is returned, not stored on `Worker`, because registration
    /// is **per shard pool**. `run_multi_shard` registers against every
    /// shard. With one worker-wide flag, a shard that succeeded could clear a
    /// flag a *different* shard still needs. That shard would then advertise
    /// the old build forever. A returned value cannot be shared, by
    /// construction.
    pub(super) async fn register_in_fleet(
        &self,
        pool: &DbPool,
        acquire_bound: Option<Duration>,
    ) -> bool {
        let shard_ids: Vec<i32> = self
            .config
            .shard_assignments
            .iter()
            .map(|s| s.as_i32())
            .collect();
        // Advertise the tuned ceiling (`max_slots`), not the static config
        // value. So it never diverges from the tuned `in_flight_count` that
        // the heartbeat reports (issue #548). With no tuner, these fields
        // equal the static config values.
        let max_concurrency =
            i32::try_from(self.workflow_permit_total + self.activity_permit_total)
                .unwrap_or(i32::MAX);
        let host = crate::workers::local_hostname();
        let version = env!("CARGO_PKG_VERSION");

        // This registration may be a RESTART of the same configured worker_id
        // onto a NEW build (register_worker upserts on worker_id and refreshes
        // build_id/started_at). Capability-miss evidence stores bare IDs. So
        // the restarted, possibly now capable, instance would otherwise be
        // indistinguishable from the old incapable one. Another claimant would
        // then derive `AllLiveWorkersMissed` and terminally fail a run at
        // exactly the moment the fix arrived (issue #804).
        //
        // Publishing the worker while that cleanup fails is strictly worse than
        // not publishing it, so the two are ATOMIC. A failed invalidation rolls
        // the registration back. The heartbeat's `Ok(0)` self-heal retries the
        // pair within one interval. See
        // `register_worker_and_clear_stale_miss_evidence`.
        let registration = crate::workers::WorkerRegistration {
            worker_id: self.config.worker_id.clone(),
            queues: self.config.queues.clone(),
            shard_assignments: shard_ids,
            max_concurrency,
            host: host.clone(),
            version: Some(version.to_string()),
            build_id: self.config.build_id.clone(),
            deployment_name: self.config.deployment_name.clone(),
            labels: self.fleet_labels(),
            max_concurrent_sessions: self.config.max_concurrent_sessions,
        };
        match acquire_shard_conn(pool, acquire_bound).await {
            Ok(mut conn) => {
                match crate::workers::register_worker_and_clear_stale_miss_evidence(
                    &mut conn,
                    &registration,
                    &self.registry.payload_codecs().registered_key_ids(),
                )
                .await
                {
                    Ok(cleared) => {
                        tracing::info!(
                            worker_id = %self.config.worker_id,
                            host = %host,
                            max_concurrency,
                            cleared_capability_miss_evidence = cleared,
                            "worker registered in fleet"
                        );
                        self.flag_empty_build_policy_queues(&mut conn).await;
                        false
                    }
                    Err(error) => {
                        // Arm the heartbeat retry. The heartbeat's own `Ok(0)`
                        // re-registration only fires when the row is ABSENT. A
                        // reused `worker_id` leaves the previous row alive, and
                        // the heartbeat updates it. Without this the atomic pair
                        // would never be retried (issue #804).
                        tracing::warn!(
                            worker_id = %self.config.worker_id,
                            error = %error,
                            "failed to register worker in fleet table (registration and \
                             capability-miss cleanup are atomic, so neither landed); the \
                             heartbeat will retry"
                        );
                        true
                    }
                }
            }
            Err(error) => {
                // Also arms the retry (issue #804). Nothing was attempted. A
                // surviving row from a previous instance under a reused
                // `worker_id` still advertises the old build. It still carries
                // this id's stale capability-miss evidence. The retry exists to
                // clear exactly that state. The heartbeat's `Ok(0)` arm cannot
                // see it, because that row is present.
                tracing::warn!(
                    worker_id = %self.config.worker_id,
                    error = %error,
                    "failed to get pool connection for fleet registration; the \
                     heartbeat will retry"
                );
                true
            }
        }
    }

    /// Register this worker and its rate-limit buckets on each shard in turn.
    ///
    /// Each acquire uses the multi-shard startup bound, so a stuck shard does
    /// not block its peers. Returns each shard's fleet-registration pending
    /// flag, and a retry guard for each shard whose bucket registration did
    /// not complete (issue #1788). A dropped guard stops its retry.
    pub(super) async fn register_shards(
        &self,
        shard_targets: &[(crate::types::ShardId, DbPool)],
    ) -> (Vec<Arc<AtomicBool>>, Vec<AbortOnDrop>) {
        let startup_bound = shard_acquire_bound(true, self.config.poll_interval);
        let mut registration_pending_per_shard = Vec::with_capacity(shard_targets.len());
        let mut bucket_retries = Vec::new();
        for (shard, shard_pool) in shard_targets {
            // A held or fenced shard gets no startup write (issue #1823). Its
            // heartbeat and bucket retry write later, under the fence.
            let registration = self.register_in_fleet(shard_pool, startup_bound);
            registration_pending_per_shard.push(Arc::new(AtomicBool::new(
                fenced_startup_write(shard_pool, *shard, registration)
                    .await
                    .unwrap_or(true),
            )));
            let buckets = self.register_rate_limit_buckets(shard_pool, startup_bound);
            if !fenced_startup_write(shard_pool, *shard, buckets)
                .await
                .unwrap_or(false)
            {
                bucket_retries.push(self.spawn_rate_limit_bucket_retry(
                    shard_pool,
                    startup_bound,
                    *shard,
                ));
            }
        }
        (registration_pending_per_shard, bucket_retries)
    }

    /// Upserts the static rate-limit buckets of the activities registered on
    /// this worker.
    ///
    /// Returns `false` when a bucket may be missing: the acquire failed, or a
    /// bucket write failed. The claim gate fails closed on a missing bucket,
    /// so the caller retries (issue #1788). An invalid declaration counts as
    /// done, because a retry cannot fix it.
    pub(super) async fn register_rate_limit_buckets(
        &self,
        pool: &DbPool,
        acquire_bound: Option<Duration>,
    ) -> bool {
        register_static_rate_limit_buckets(
            pool,
            acquire_bound,
            &self.registry,
            &self.config.worker_id,
        )
        .await
    }

    /// Retry [`Self::register_rate_limit_buckets`] in the background until it
    /// completes (issue #1788).
    ///
    /// The retry runs every `worker_heartbeat_interval` and stops at shutdown.
    /// Without it, a pool outage at startup leaves a static bucket missing, and
    /// its activity never runs until the worker restarts.
    pub(super) fn spawn_rate_limit_bucket_retry(
        &self,
        pool: &DbPool,
        acquire_bound: Option<Duration>,
        held_gate: crate::types::ShardId,
    ) -> AbortOnDrop {
        let pool = pool.clone();
        let registry = Arc::clone(&self.registry);
        let worker_id = self.config.worker_id.clone();
        let interval = self.config.worker_heartbeat_interval;
        let cancel = self.shutdown.clone();
        AbortOnDrop::new(tokio::spawn(async move {
            retry_until_done(interval, cancel, || {
                let pool = pool.clone();
                let registry = Arc::clone(&registry);
                let worker_id = worker_id.clone();
                async move {
                    // A held or fenced shard gets no write (issue #1823).
                    let write = register_static_rate_limit_buckets(
                        &pool,
                        acquire_bound,
                        &registry,
                        &worker_id,
                    );
                    let done = fenced_startup_write(&pool, held_gate, write)
                        .await
                        .unwrap_or(false);
                    if done {
                        tracing::info!(
                            worker_id = %worker_id,
                            "registered the rate limit buckets on a retry"
                        );
                    }
                    done
                }
            })
            .await;
        }))
    }

    /// Release the sticky pins of this worker on one pool (issue #1798).
    ///
    /// Best effort. A failure only makes a peer wait up to one sticky window.
    pub(super) async fn release_sticky_pins(
        &self,
        pool: &DbPool,
        shard: Option<crate::types::ShardId>,
        acquire_bound: Option<Duration>,
    ) {
        let worker_id = self.config.worker_id.as_str();
        let release = async {
            match acquire_shard_conn(pool, acquire_bound).await {
                Ok(mut conn) => match queue::release_worker_sticky_pins(&mut conn, worker_id).await
                {
                    Ok(released) => {
                        tracing::debug!(worker_id, released, "released sticky pins at shutdown");
                    }
                    Err(error) => {
                        tracing::warn!(
                            worker_id,
                            error = %error,
                            "failed to release sticky pins at shutdown"
                        );
                    }
                },
                Err(error) => {
                    tracing::warn!(
                        worker_id,
                        error = %error,
                        "failed to get pool connection to release sticky pins"
                    );
                }
            }
        };
        fenced_shutdown_write(
            pool,
            shard,
            worker_id,
            "sticky-pin release",
            Box::pin(release),
        )
        .await;
    }

    /// Drain in-flight tasks of a multi-shard worker, with a sticky-pin
    /// release on every shard pool at drain start and after the drain (issue
    /// #1798).
    ///
    /// The first release stops a wake during the drain from re-arming a pin.
    /// A decision that parks during the drain pins its task again, so the
    /// second release clears that pin. A task that outlives the drain keeps
    /// its pin.
    ///
    /// The Draining writes and the first release run while the drain runs.
    /// The drain deadline and cancel point then count from the signal, and
    /// slow shard pools cannot spend the grace period first (issue #1813).
    pub(super) async fn drain_releasing_sticky_pins(
        &self,
        shard_targets: &[(crate::types::ShardId, DbPool)],
        acquire_bound: Option<Duration>,
    ) {
        let bookkeeping = async {
            for (shard, shard_pool) in shard_targets {
                self.transition_fleet_status(
                    shard_pool,
                    Some(*shard),
                    crate::workers::WorkerStatus::Draining,
                    acquire_bound,
                )
                .await;
            }
            for (shard, shard_pool) in shard_targets {
                self.release_sticky_pins(shard_pool, Some(*shard), acquire_bound)
                    .await;
            }
        };
        tracing::info!(worker_id = %self.config.worker_id, "draining in-flight tasks (multi-shard)");
        tokio::join!(bookkeeping, self.drain_in_flight());
        self.keep_lease_while_handlers_run(
            shard_targets
                .iter()
                .map(|(shard, pool)| (Some(*shard), pool.clone()))
                .collect(),
        );
        for (shard, shard_pool) in shard_targets {
            self.release_sticky_pins(shard_pool, Some(*shard), acquire_bound)
                .await;
        }
        self.close_workflow_cache().await;
    }

    /// Sets the status of this worker in the fleet table.
    ///
    /// Best effort: a failure is logged. The write runs under the live shard
    /// fence, and a process that lost DR write authority skips it.
    ///
    /// `acquire_bound` follows `shard_acquire_bound`. `None` on the
    /// single-shard path uses the pool's own bound (issue #1788). `Some(_)`
    /// applies during multi-shard shutdown. That sequence visits shards
    /// sequentially, so one exhausted shard pool must not park the others'
    /// Draining/Stopped writes (issue #1209).
    pub(super) async fn transition_fleet_status(
        &self,
        pool: &DbPool,
        shard: Option<crate::types::ShardId>,
        status: crate::workers::WorkerStatus,
        acquire_bound: Option<Duration>,
    ) {
        let update = async {
            match acquire_shard_conn(pool, acquire_bound).await {
                Ok(mut conn) => {
                    if let Err(error) =
                        crate::workers::transition_status(&mut conn, &self.config.worker_id, status)
                            .await
                    {
                        tracing::warn!(
                            worker_id = %self.config.worker_id,
                            ?status,
                            error = %error,
                            "failed to update worker fleet status"
                        );
                    }
                }
                Err(error) => {
                    tracing::warn!(
                        worker_id = %self.config.worker_id,
                        error = %error,
                        "failed to get pool connection for fleet status update"
                    );
                }
            }
        };
        fenced_shutdown_write(
            pool,
            shard,
            &self.config.worker_id,
            "fleet status update",
            Box::pin(update),
        )
        .await;
    }

    /// Emits rate-limit throttle metrics for all bound queues.
    ///
    /// The weighted and unweighted poll paths share it. A failed read emits
    /// nothing.
    pub(super) async fn emit_throttle_metrics(&self, conn: &mut AsyncPgConnection) {
        // `check_throttled_keys` returns bounded activity names, not raw bucket
        // keys. So these labels on the throttle counter are cardinality-safe
        // for dynamic per-key limits (issue #699 / ADR-0001 §7).
        if let Ok(throttled_activities) =
            queue::check_throttled_keys(conn, &self.config.queues).await
        {
            for activity in throttled_activities {
                self.registry
                    .telemetry()
                    .metrics
                    .record_rate_limit_throttled(&activity);
            }
        }
    }
}
