//! Shutdown, drain and the cleanup of a stopping worker.

use super::config::DbPool;
use super::keeper::{
    KeeperFence, drain_cancel_at, final_abandoned_claim_sweep, keeper_fence, keeper_interval,
    lease_refresh_bound, next_lease_refresh, release_abandoned_claims,
};
use super::owner_loop::AbortOnDrop;
use super::poll::LoopLean;
use super::runtime::{Worker, WorkerMonitoringHandles};
use super::startup::skip_fenced_shutdown_write;
use std::sync::Arc;
use std::time::Duration;
impl Worker {
    /// Waits for the heartbeat task and every monitoring task to end.
    ///
    /// A task that failed or panicked gets a warning and nothing more. The
    /// orphaned audit-export scanners leave the scanner health registry.
    // A long, flat run of "drain this monitor handle and warn on failure"
    // blocks, one per `WorkerMonitoringHandles` field. It is repetitive, not
    // complex. A split would only move the lines into an equally plain helper.
    #[allow(clippy::too_many_lines)]
    pub(super) async fn shutdown_and_cleanup(
        &self,
        heartbeat_handle: AbortOnDrop,
        monitors: WorkerMonitoringHandles,
    ) {
        if let Err(error) = heartbeat_handle.join().await {
            tracing::warn!(
                worker_id = %self.config.worker_id,
                error = %error,
                "worker heartbeat task failed during shutdown"
            );
        }
        for handle in monitors.timeout_checkers {
            if let Err(error) = handle.await {
                tracing::warn!(
                    worker_id = %self.config.worker_id,
                    error = %error,
                    "timeout checker task failed during shutdown"
                );
            }
        }
        for handle in monitors.poison_pill_reclaimers {
            if let Err(error) = handle.await {
                tracing::warn!(
                    worker_id = %self.config.worker_id,
                    error = %error,
                    "poison-pill reclaimer task failed during shutdown"
                );
            }
        }
        for handle in monitors.session_slot_reconcilers {
            if let Err(error) = handle.await {
                tracing::warn!(
                    worker_id = %self.config.worker_id,
                    error = %error,
                    "session slot reconciler task failed during shutdown"
                );
            }
        }
        for handle in monitors.quota_key_reconcilers {
            if let Err(error) = handle.await {
                tracing::warn!(
                    worker_id = %self.config.worker_id,
                    error = %error,
                    "quota_key reconciler task failed during shutdown"
                );
            }
        }
        for handle in monitors.pause_auto_resumers {
            if let Err(error) = handle.await {
                tracing::warn!(
                    worker_id = %self.config.worker_id,
                    error = %error,
                    "pause auto-resume scanner failed during shutdown"
                );
            }
        }
        for handle in monitors.rebalance_resumers {
            if let Err(error) = handle.await {
                tracing::warn!(
                    worker_id = %self.config.worker_id,
                    error = %error,
                    "rebalance-resume scanner failed during shutdown"
                );
            }
        }
        for handle in monitors.audit_export_checkers {
            if let Err(error) = handle.await {
                tracing::warn!(
                    worker_id = %self.config.worker_id,
                    error = %error,
                    "audit-export checker task failed during shutdown"
                );
            }
        }
        for owner in monitors.orphaned_audit_export_scanners {
            crate::scanner_health::deregister_scanner(owner);
        }
        if let Err(error) = monitors.queue_depth_sampler.await {
            tracing::warn!(
                worker_id = %self.config.worker_id,
                error = %error,
                "queue depth sampler failed during shutdown"
            );
        }
        if let Err(error) = monitors.concurrency_sampler.await {
            tracing::warn!(
                worker_id = %self.config.worker_id,
                error = %error,
                "concurrency sampler failed during shutdown"
            );
        }
        if let Err(error) = monitors.rate_limit_sampler.await {
            tracing::warn!(
                worker_id = %self.config.worker_id,
                error = %error,
                "rate limit sampler failed during shutdown"
            );
        }
        for sampler in monitors.dlq_depth_samplers {
            if let Err(error) = sampler.await {
                tracing::warn!(
                    worker_id = %self.config.worker_id,
                    error = %error,
                    "dlq depth sampler failed during shutdown"
                );
            }
        }
        if let Err(error) = monitors.history_oversized_sampler.await {
            tracing::warn!(
                worker_id = %self.config.worker_id,
                error = %error,
                "history oversized sampler failed during shutdown"
            );
        }
        if let Err(error) = monitors.workflow_active_sampler.await {
            tracing::warn!(
                worker_id = %self.config.worker_id,
                error = %error,
                "active workflow sampler failed during shutdown"
            );
        }
        if let Some(handle) = monitors.worker_slot_sampler
            && let Err(error) = handle.await
        {
            tracing::warn!(
                worker_id = %self.config.worker_id,
                error = %error,
                "worker slot sampler failed during shutdown"
            );
        }
        if let Some(handle) = monitors.db_pool_sampler
            && let Err(error) = handle.join().await
        {
            tracing::warn!(
                worker_id = %self.config.worker_id,
                error = %error,
                "db pool sampler failed during shutdown"
            );
        }
        if let Some(handle) = monitors.stranded_work_sampler
            && let Err(error) = handle.await
        {
            tracing::warn!(
                worker_id = %self.config.worker_id,
                error = %error,
                "stranded-work sampler failed during shutdown"
            );
        }
        if let Some(handle) = monitors.replication_sampler
            && let Err(error) = handle.await
        {
            tracing::warn!(
                worker_id = %self.config.worker_id,
                error = %error,
                "DR replication sampler failed during shutdown"
            );
        }
        if let Some(handle) = monitors.schedule_overdue_sampler
            && let Err(error) = handle.await
        {
            tracing::warn!(
                worker_id = %self.config.worker_id,
                error = %error,
                "schedule overdue sampler failed during shutdown"
            );
        }
        if let Some(handle) = monitors.queue_pause_sampler
            && let Err(error) = handle.await
        {
            tracing::warn!(
                worker_id = %self.config.worker_id,
                error = %error,
                "queue pause sampler failed during shutdown"
            );
        }
        for handle in monitors.slot_tuners {
            if let Err(error) = handle.await {
                tracing::warn!(
                    worker_id = %self.config.worker_id,
                    error = %error,
                    "slot tuner loop failed during shutdown"
                );
            }
        }
    }

    /// Wait for all in-flight tasks to finish (or the drain deadline expires).
    ///
    /// The drain waits until every dispatch body ends and every semaphore
    /// permit is free again.
    ///
    /// The deadline is read from `remote_drain_deadline` (set by the heartbeat
    /// task), not snapshotted once. The heartbeat task refreshes that cell on
    /// every tick while draining. An operator can extend the deadline with a
    /// second POST .../drain and a later `deadline_at`. The drain then picks
    /// it up without a worker restart.
    ///
    /// One join window before the deadline, the drain cancels running
    /// activities (issue #1813). See [`drain_cancel_at`]. A handler that
    /// returns a retryable error gives its claim back. A handler that ignores
    /// the cancel keeps its claim past the deadline. See
    /// [`Self::keep_lease_while_handlers_run`].
    pub(super) async fn drain_in_flight(&self) {
        // Uses the actual permit count behind each semaphore (issue #548).
        // That is `config.max_concurrent_*` with no slot tuner, or the
        // tuner's `max_slots` with one. A tuner shrink only *withholds*
        // permits and never reduces the semaphore's total. So a wait for the
        // full total still detects "every in-flight task has finished".
        let total_permits = self.workflow_permit_total + self.activity_permit_total;

        // Fixed fallback for local (non-remote) shutdowns: computed once so that
        // the 1-second tick in the loop cannot keep sliding it forward.
        let started = tokio::time::Instant::now();
        let local_deadline = started + self.config.shutdown_timeout;

        // Returns the current deadline: remote (refreshable) when set, otherwise
        // the fixed local_deadline computed above.
        let snapshot_deadline = || -> tokio::time::Instant {
            self.remote_drain_deadline
                .lock()
                .ok()
                .and_then(|g| *g)
                .map_or(local_deadline, tokio::time::Instant::from_std)
        };
        let cancel_at =
            |deadline| drain_cancel_at(started, deadline, self.config.cancellation_grace_period);

        let deadline = snapshot_deadline();
        let sleep = tokio::time::sleep_until(deadline);
        tokio::pin!(sleep);
        let cancel_sleep = tokio::time::sleep_until(cancel_at(deadline));
        tokio::pin!(cancel_sleep);

        // No claim loop runs now, so the tracker can close. A decision that
        // still drains can start an activity. Its token keeps the tracker
        // from an early end, and a closed tracker still takes a spawn.
        self.dispatched.tracker.close();
        let drain = async {
            // Every dispatch body has ended, including one that gives back a
            // claim with no permit (issue #1813).
            self.dispatched.tracker.wait().await;
            // Acquire ALL permits. A full acquire means every in-flight task is done.
            let _wf = self
                .workflow_semaphore
                .acquire_many(
                    u32::try_from(self.workflow_permit_total)
                        .unwrap_or(u32::MAX)
                        .min((1 << 31) - 1),
                )
                .await;
            let _act = self
                .activity_semaphore
                .acquire_many(
                    u32::try_from(self.activity_permit_total)
                        .unwrap_or(u32::MAX)
                        .min((1 << 31) - 1),
                )
                .await;
        };
        tokio::pin!(drain);

        // Poll for a refreshed deadline once per second so an extended window
        // updates the sleep timer without requiring a worker restart.
        let mut check = tokio::time::interval_at(
            tokio::time::Instant::now() + Duration::from_secs(1),
            Duration::from_secs(1),
        );

        loop {
            tokio::select! {
                biased;
                () = &mut drain => return,
                // Before the deadline arm, so a past deadline still cancels.
                () = &mut cancel_sleep, if !self.drain_cancel.is_cancelled() => {
                    tracing::info!(
                        worker_id = %self.config.worker_id,
                        "drain deadline near; cancelling running activities"
                    );
                    self.drain_cancel.cancel();
                }
                () = &mut sleep => {
                    tracing::warn!(
                        worker_id = %self.config.worker_id,
                        total_permits,
                        "shutdown timeout elapsed — some tasks may still be running; \
                         their claims stay held until each handler returns"
                    );
                    return;
                }
                _ = check.tick() => {
                    let deadline = snapshot_deadline();
                    sleep.as_mut().reset(deadline);
                    cancel_sleep.as_mut().reset(cancel_at(deadline));
                }
            }
        }
    }

    /// Keep this worker's lease alive while a drained handler still runs
    /// (issue #1813).
    ///
    /// The drain keeps the claim of a handler that ignores the cancel. Orphan
    /// reclaim judges that claim by the worker heartbeat alone. A host process
    /// can outlive `run`, as an embedded runtime does. Without this keeper, a
    /// peer would then start a second copy while the first one still runs.
    ///
    /// One keeper task for each pool refreshes `last_heartbeat_at`. A stalled
    /// shard pool therefore cannot stop the refresh of another shard. Each
    /// refresh has its own limit, from [`lease_refresh_bound`]. A failed
    /// refresh retries at once, see [`next_lease_refresh`]. A slow pool
    /// therefore cannot let the lease expire.
    ///
    /// The kept lease would also hide a claim that no body holds. So each
    /// refresh gives such claims back through [`release_abandoned_claims`].
    /// Each keeper stops when the last dispatch body ends. It also stops when
    /// the process exits, and orphan reclaim then recovers the task.
    ///
    /// The lease therefore lasts only while a claim of this instance is
    /// current. A body whose claim is lost, for example to `start_to_close`,
    /// drops its handler after the grace period, see
    /// [`observe_task_cancellation`](super::observe_task_cancellation). Two
    /// live instances with the same worker id share one lease row, so each
    /// hides the other while both run. That is true of the normal heartbeat
    /// too.
    pub(super) fn keep_lease_while_handlers_run(
        &self,
        pools: Vec<(Option<crate::types::ShardId>, DbPool)>,
    ) {
        if skip_fenced_shutdown_write(&self.config.worker_id, "shutdown lease keeper") {
            return;
        }
        let interval = keeper_interval(self.config.worker_heartbeat_interval);
        if self.dispatched.tracker.is_empty() {
            // Every body ended in the drain. One of them can still have left
            // its claim `RUNNING` after a failed write, so sweep anyway.
            for (shard, pool) in pools {
                let worker_id = self.config.worker_id.clone();
                let live_claims = Arc::clone(&self.dispatched.live);
                tokio::spawn(async move {
                    final_abandoned_claim_sweep(&pool, shard, &worker_id, &live_claims, interval)
                        .await;
                });
            }
            return;
        }
        tracing::warn!(
            worker_id = %self.config.worker_id,
            running = self.dispatched.tracker.len(),
            "drain ended with handlers still running; the worker keeps its lease until they return"
        );
        let bound = lease_refresh_bound(interval);
        // One task for each pool, so a stalled shard pool cannot stop the
        // refresh of another shard. Detached on purpose: the handlers they
        // guard are detached too.
        for (shard, pool) in pools {
            let dispatched = self.dispatched.tracker.clone();
            let worker_id = self.config.worker_id.clone();
            let live_claims = Arc::clone(&self.dispatched.live);
            let host = crate::workers::local_hostname();
            tokio::spawn(async move {
                let done = dispatched.wait();
                tokio::pin!(done);
                let mut next = tokio::time::Instant::now();
                loop {
                    tokio::select! {
                        biased;
                        () = &mut done => {
                            // The last body can end with a failed write. Its
                            // claim joins the ended set as the tracker empties.
                            // A replacement worker with the same id can keep
                            // the row fresh, so orphan reclaim may never take
                            // that claim. Sweep until it succeeds.
                            final_abandoned_claim_sweep(
                                &pool, shard, &worker_id, &live_claims, interval,
                            )
                            .await;
                            return;
                        }
                        () = tokio::time::sleep_until(next) => {
                            // Issue #1823: this task outlives the sampler, so
                            // each refresh checks the fence itself.
                            let fence = match keeper_fence(&pool, shard, &worker_id, "shutdown lease keeper").await {
                                KeeperFence::Stop => return,
                                KeeperFence::Skip => None,
                                KeeperFence::Write(fence) => Some(fence),
                            };
                            let Some(fence) = fence else {
                                next = tokio::time::Instant::now()
                                    + next_lease_refresh(interval, false);
                                continue;
                            };
                            let touched = tokio::time::timeout(bound, crate::replication::run_fenced_pass(&fence, Box::pin(async {
                                let mut conn = crate::replication::fenced_acquire(&pool, bound).await?;
                                let touched =
                                    crate::workers::touch_worker_liveness(&mut conn, &worker_id)
                                        .await?;
                                // A shutdown heartbeat does not re-register a
                                // missing row. Without one, orphan reclaim
                                // sees no worker.
                                if touched == 0 {
                                    crate::workers::restore_stopped_worker_row(
                                        &mut conn, &worker_id, &host,
                                    )
                                    .await?;
                                }
                                // The kept lease hides every claim of this
                                // worker from orphan reclaim. So give back
                                // each claim that no body holds.
                                release_abandoned_claims(&mut conn, &worker_id, &live_claims)
                                    .await
                            })))
                            .await
                            .map(|done| done.and_then(|done| done));
                            drop(fence);
                            let error = match touched {
                                Ok(Ok(_)) => None,
                                Ok(Err(error)) => Some(error.to_string()),
                                Err(_elapsed) => Some(format!("timed out after {bound:?}")),
                            };
                            next = tokio::time::Instant::now()
                                + next_lease_refresh(interval, error.is_none());
                            if let Some(error) = error {
                                tracing::warn!(
                                    worker_id = %worker_id,
                                    %error,
                                    "failed to keep the worker lease for a drained handler"
                                );
                            }
                        }
                    }
                }
            });
        }
    }

    /// Releases the cached workflows once the in-flight drain ends (issue
    /// #1798).
    ///
    /// A resident entry holds a parked handler future and its context. A
    /// caller can keep the stopped `Worker`, so the cache must not keep them.
    pub(super) async fn close_workflow_cache(&self) {
        let closed = self.workflow_cache.lock().await.close();
        drop(closed);
        // Issue #2258: a stopped worker owns no partition, so it keeps no
        // disk file.
        #[cfg(feature = "owner-disk-cache")]
        {
            let disk = self.workflow_cache.lock().await.disk();
            if let Some(disk) = disk {
                disk.close().await;
            }
        }
    }

    /// Request graceful shutdown of this worker.
    ///
    /// It only cancels the shutdown token and returns at once. It does not
    /// wait for the drain.
    pub fn shutdown(&self) {
        self.shutdown.cancel();
    }

    /// Run one poll-loop iteration and wait for the task it claims.
    ///
    /// This is a hook for the world simulation of issue #2002. It is not a
    /// stable API. It runs the Postgres path of `run_poll_loop` once, for
    /// the first assigned shard only. The simulator then runs one actor at a
    /// time, so a seed fixes the order of every claim and every decision.
    ///
    /// Call [`Self::dst_register`] first. Never call this on a worker that
    /// runs [`Self::run`]: a drain closes the same task tracker.
    ///
    /// `lean` is the lean-claim state that the simulation holds for this
    /// worker, as a claim loop holds its own. The state reads no clock and
    /// no random number, so a seed still fixes each claim. `None` sends the
    /// window form first.
    ///
    /// Returns `true` when the poll claimed a task. Returns `false` with no
    /// claim when the worker is not registered, has a slot tuner, or shuts
    /// down.
    #[doc(hidden)]
    pub async fn dst_poll_once(&self, pool: &DbPool, lean: Option<&mut LoopLean>) -> bool {
        let registered = std::sync::atomic::AtomicBool::load(
            &self.monitoring_started,
            std::sync::atomic::Ordering::SeqCst,
        );
        if !registered || self.config.slot_tuner.is_some() || self.shutdown.is_cancelled() {
            return false;
        }
        let shard = match self.config.shard_assignments.as_slice() {
            [shard, ..] => Some(*shard),
            [] => None,
        };
        // The caller holds the lean state, as a claim loop does. So a
        // simulated claim sends the form that a claim of `run` sends.
        let claimed = self.poll_once(pool, None, shard, lean).await.rows > 0;
        // A closed tracker waits for every body that it holds. It then
        // reopens, so the next poll can spawn again.
        self.dispatched.tracker.close();
        self.dispatched.tracker.wait().await;
        self.dispatched.tracker.reopen();
        claimed
    }

    /// Write this worker's liveness row, as `run` does at startup.
    ///
    /// This is a hook for the world simulation of issue #2002. It is not a
    /// stable API. Returns `true` when the row is written.
    ///
    /// The simulation starts no monitoring task. A slot tuner needs those
    /// tasks to withhold permits, so a worker with a tuner returns `false`.
    #[doc(hidden)]
    pub async fn dst_register(&self, pool: &DbPool) -> bool {
        if self.config.slot_tuner.is_some() {
            return false;
        }
        // No tuner means no permit to withhold, so dispatch may start.
        self.monitoring_started
            .store(true, std::sync::atomic::Ordering::SeqCst);
        // `register_in_fleet` returns whether a retry is pending.
        !self.register_in_fleet(pool, None).await
    }
}
