//! The poll loop and the settle of the notify channel.

use super::attempt_support::may_claim_tasks;
use super::config::DbPool;
use super::dispatch_loop::DispatchLoopState;
use super::poll::LoopLean;
use super::runtime::{LeaderListener, NotifyWait, SettleEnd, Worker};
use super::shard_metrics::shard_acquire_bound;
use std::sync::atomic::{AtomicBool, Ordering};
impl Worker {
    /// The single-pool poll loop.
    ///
    /// `dispatch_allowed` is the run-start decision of
    /// [`dispatch_allowed_for_span`](super::attempt_support::dispatch_allowed_for_span),
    /// gating the single global dispatch slot. A per-shard channel installed
    /// for `shard` overrides it (issue #1429). This loop always polls exactly one shard (or none),
    /// so a channel already scoped to that shard is unambiguous. That holds
    /// regardless of how many other shards the worker's `ShardedDbPool`
    /// has. The multi-shard loop (`run_poll_loop_multi`) has its own,
    /// per-shard dispatch branch (issue #1429). Each shard reads and claims
    /// through its own installed channel when one exists, and polls
    /// Postgres otherwise.
    ///
    /// `shard`'s per-shard channel comes from `self.shard_dispatch`, the map
    /// `Worker::new` captured once at construction. It is not a live
    /// `dispatch::installed_for_shard(shard)` read here (issue #1429
    /// follow-up). This loop runs for the whole life of the
    /// worker, well past construction. A live read here could pick up a
    /// *later*, unrelated install for `shard` — a replacement runner's own
    /// topology. It would then start reading and claiming through a Redis
    /// endpoint this worker's own database pool was never validated
    /// against.
    ///
    /// `global_dispatch_binding` binds the global fallback once too (issue
    /// #1429). A late install binds at the run
    /// boundary (issue #1431). A live `dispatch::installed()` read here
    /// could pick up a replacement runner's own global-slot install. This
    /// worker's own database pool was never validated against that
    /// channel's key space. It could then start reading
    /// references meant for a different runner, while its reconcile sweep
    /// keeps publishing this pool's own rows into the replacement's
    /// namespace.
    pub(super) async fn run_poll_loop(
        &self,
        pool: &DbPool,
        shard: Option<crate::types::ShardId>,
        mut listener: Option<crate::notify::QueueListener>,
        registration_pending: &AtomicBool,
        dispatch_allowed: bool,
        more_work: &tokio::sync::Notify,
    ) {
        let _poller = self.poller_guard();
        // Dispatch-channel state for this loop (issue #1312). Both are inert
        // when no channel is installed.
        let mut dispatch_state = DispatchLoopState::new();
        // A channel this loop refuses is logged once, not once per iteration.
        let mut dispatch_refusal_logged = false;
        // The lean-claim state of this loop (issue #2680). Each follower
        // holds its own.
        let mut lean = LoopLean::new();

        while !self.shutdown.is_cancelled() {
            // Do not claim while this pool's registration is unverified. An
            // unregistered worker is invisible to peers' capability evidence.
            // It also cannot durably hold a claim: the orphan reclaimer takes
            // it back and charges a crash strike. See `may_claim_tasks`. The
            // heartbeat task keeps retrying, so the gate lifts on its own.
            if !may_claim_tasks(registration_pending.load(Ordering::Relaxed)) {
                tokio::select! {
                    () = self.shutdown.cancelled() => break,
                    () = tokio::time::sleep(self.config.poll_interval) => {}
                }
                continue;
            }

            // Dispatch channel (issue #1312). A reference names a row; the
            // by-id claim applies the full claim predicate to it. The
            // LISTEN/NOTIFY listener below is left alone: an extra wake is
            // harmless and it keeps the fallback path warm.
            //
            // Configured queue weights (issue #515) do not apply to a
            // reference read. The channel decides delivery order, and the
            // reconcile sweep publishes in `(priority DESC, scheduled_at ASC)`
            // order, so priority is best effort under dispatch. The weighted
            // permutation still governs the `poll_once` fallback.
            //
            // Prefer a per-shard channel installed for exactly this loop's
            // one polled shard (issue #1429). `dispatch_allowed`
            // gates only the single global slot. It refuses a worker
            // spanning more than one *pool* shard, because that slot cannot
            // tell which shard a reference belongs to. A per-shard channel
            // has no such ambiguity. It is already scoped to `shard` by
            // construction. So it stays eligible even when a sibling shard
            // in the same `ShardedDbPool` this worker was never assigned
            // also has an installed channel. Without this, a worker
            // assigned to exactly one shard of a multi-shard pool silently
            // falls back to Postgres. It does so despite a matching
            // per-shard channel sitting installed and unused, while
            // `/admin/config` still reports dispatch as installed.
            let per_shard_installed =
                shard.and_then(|shard| self.shard_dispatch.get(&shard).cloned());
            let dispatch_allowed = per_shard_installed.is_some() || dispatch_allowed;
            if let Some(installed) =
                per_shard_installed.or_else(|| self.global_dispatch_binding().cloned())
            {
                if dispatch_allowed {
                    let dispatched = self
                        .run_dispatch_iteration(pool, shard, &installed, &mut dispatch_state, 1)
                        .await;
                    if dispatched > 0
                        && let Some(shard) = shard
                    {
                        self.record_shard_dispatched_many(shard, dispatched);
                    }
                    continue;
                }
                drop(installed);
                if !dispatch_refusal_logged {
                    dispatch_refusal_logged = true;
                    tracing::error!(
                        worker_id = %self.config.worker_id,
                        shard_assignments = self.config.shard_assignments.len(),
                        "a dispatch channel is installed but this worker spans more than one \
                         shard; the single-pool poll loop cannot route a reference to the \
                         right shard's pool (issue #1312). A multi-shard runtime needs a \
                         per-shard channel and the multi-shard poll loop (issue #1429). This \
                         worker claims through postgres"
                    );
                }
            }

            let polled = self
                .poll_once(
                    pool,
                    shard_acquire_bound(false, self.config.poll_interval),
                    shard,
                    Some(&mut lean),
                )
                .await;
            if polled.rows > 0 {
                // Wake one follower claim loop when it can add a claim.
                if polled.wakes_peer {
                    more_work.notify_one();
                }
                // Per-shard dispatch counter (issue #961, AC5). Emitted on the
                // single-shard path too, so `harvest.shard.dispatched` is a
                // uniform series across deployment shapes whenever the worker
                // knows which shard it is draining.
                //
                // `None` = a worker with no shard assignments and no sharded
                // pool. Its plain `DbPool` carries no shard number, so nothing
                // names the shard of the dispatch. Emitting `{shard="0"}`
                // there would fabricate an identity. It is wrong for any
                // deployment whose single shard has another number (issue
                // #961). For the same reason, the worker registers an empty
                // `shard_assignments` on that path. Such a
                // deployment has exactly one shard, so it has no split to
                // observe. Its dispatch stays visible on
                // `harvest.queue.dispatched{queue}` (issue #515).
                if let Some(shard) = shard {
                    self.record_shard_dispatched_many(shard, polled.rows);
                }
                continue;
            }

            // A NOTIFY wakes an idle wait and cuts a fresh settle.
            let mut notify = LeaderListener {
                worker: self,
                listener: listener.as_mut(),
            };
            self.idle_wait_then_settle(&mut notify).await;
        }
    }

    /// One idle wait of the single-pool leader (issues #1787, #1796).
    ///
    /// `notify` waits on the listener or the timer. It returns `true` on a
    /// NOTIFY. A released permit or a due deferral also ends the idle wait.
    ///
    /// A NOTIFY returns at once, so the leader polls first (issue #2422).
    /// The next call after an empty poll sleeps the settle delay instead of
    /// a wait. Host clocks can run ahead of the database `NOW()`. The
    /// jittered delay lets such a task become claimable. A workflow task of
    /// this worker that ends cuts it short (issue #2418). A NOTIFY cuts a
    /// fresh settle too, once. See [`Self::settle`]. A rest, or a settle that
    /// a decision end cuts, leaves the NOTIFY queued for the next wait. A
    /// dropped wait loses no NOTIFY.
    // significant_drop_tightening: `capacity` borrows the worker, and one
    // branch of the wait consumes it.
    #[allow(clippy::significant_drop_tightening)]
    pub(super) async fn idle_wait_then_settle(&self, notify: &mut impl NotifyWait) {
        // No settle lasts longer than the longest delay. A wait with no
        // NOTIFY never cuts it, so a closed channel cannot spin.
        let cut = async {
            if !notify.wait(crate::notify::SETTLE_DELAY_MAX).await {
                std::future::pending::<()>().await;
            }
        };
        match self.settle_if_pending(cut).await {
            SettleEnd::Skipped => {}
            SettleEnd::Cut => return,
            SettleEnd::Slept(plan) => {
                let queued = notify.take_queued();
                self.owe_settle_after_sleep(plan, queued);
                return;
            }
        }
        // A full pool also wakes on a released permit (issue #1787).
        let capacity = self.capacity_wait();
        let notified = tokio::select! {
            () = capacity.woken() => false,
            () = self.deferral_due.notified() => false,
            // Issue #2418: a local commit is visible, so it does not settle.
            () = self.decision_done.notified() => false,
            () = self.owed_poll() => false,
            // An owner wake is a NOTIFY too, so it settles (issue #2253).
            () = self.owner_woken.notified() => true,
            notified = notify.wait(self.config.poll_interval) => notified,
        };
        if notified {
            self.owe_settle(crate::notify::SettleState::Due);
        }
    }

    /// Set the state after a settle that slept to its end.
    ///
    /// `queued` tells whether a listener holds a NOTIFY. A stored owner wake
    /// counts too, and this takes it. See [`crate::notify::after_settle`].
    pub(super) fn owe_settle_after_sleep(
        &self,
        plan: crate::notify::SettlePlan<tokio::time::Instant>,
        queued: bool,
    ) {
        let owner = futures::FutureExt::now_or_never(self.owner_woken.notified()).is_some();
        self.owe_settle(crate::notify::after_settle(plan, queued || owner));
    }

    /// Set the settle that the leader owes.
    pub(super) fn owe_settle(&self, state: crate::notify::SettleState<tokio::time::Instant>) {
        *self
            .settle_state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner) = state;
    }

    /// Run the settle that a NOTIFY left owed, and report how it ended
    /// (issue #2422).
    ///
    /// A NOTIFY polls first. A row that the database clock stamped is
    /// claimable at once, so that poll takes it with no delay. Only an empty
    /// poll then settles, and the loop polls again after it. So a row that a
    /// host clock stamped ahead of the database still gets its margin.
    ///
    /// A settle before the first poll would make a signal to an idle worker
    /// wait 50 ms at least.
    ///
    /// `notify` resolves at a NOTIFY. It can cut a fresh settle.
    pub(super) async fn settle_if_pending(
        &self,
        notify: impl std::future::Future<Output = ()>,
    ) -> SettleEnd {
        let state = std::mem::replace(
            &mut *self
                .settle_state
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner),
            crate::notify::SettleState::Clear,
        );
        match crate::notify::take_settle(state) {
            crate::notify::SettlePlan::Skip => SettleEnd::Skipped,
            plan => {
                if self.settle(plan, notify).await {
                    SettleEnd::Slept(plan)
                } else {
                    SettleEnd::Cut
                }
            }
        }
    }

    /// Sleep the settle of `plan` (issue #2418).
    ///
    /// A fresh settle sleeps [`crate::notify::settle_delay`]. A rest sleeps
    /// to the end of the settle that a NOTIFY cut.
    ///
    /// A workflow task of this worker that ends cuts either one short. Its
    /// commit is visible, so the tasks that it schedules need no settle.
    /// The NOTIFY can name another row that is not claimable yet. So a cut
    /// settle owes one more poll at its original end.
    ///
    /// Without the cut, two claim loops drain the workflow backlog and then
    /// both go idle. Each activity committed in the settle waits for it, so
    /// the dispatch p50 rises from 13 ms to 66 ms.
    ///
    /// A NOTIFY or an owner wake cuts a fresh settle, and the rest stays
    /// owed. Without that cut, a start, a signal or a completion that lands
    /// in a settle waits for the rest of it. No NOTIFY cuts a rest. So each
    /// settle has one NOTIFY cut at most, and a fleet cannot poll once per
    /// NOTIFY.
    ///
    /// Returns `true` when the settle slept to its end, and `false` on a cut.
    pub(super) async fn settle(
        &self,
        plan: crate::notify::SettlePlan<tokio::time::Instant>,
        notify: impl std::future::Future<Output = ()>,
    ) -> bool {
        let end = match plan {
            crate::notify::SettlePlan::Rest(end) => end,
            crate::notify::SettlePlan::Skip | crate::notify::SettlePlan::Fresh => {
                tokio::time::Instant::now() + crate::notify::settle_delay()
            }
        };
        let cut = async {
            let Some(rest) = crate::notify::after_notify_cut(plan, end) else {
                return std::future::pending().await;
            };
            tokio::select! {
                () = notify => {}
                () = self.owner_woken.notified() => {}
            }
            rest
        };
        tokio::select! {
            () = tokio::time::sleep_until(end) => true,
            () = self.decision_done.notified() => {
                {
                    let mut owed = self
                        .owed_poll
                        .lock()
                        .unwrap_or_else(std::sync::PoisonError::into_inner);
                    // Keep the later end. A row due at the earlier end is
                    // still pending then, so one poll covers both.
                    *owed = Some(owed.map_or(end, |at| at.max(end)));
                }
                // A cut rest also owes a fresh settle for the NOTIFY that cut
                // it. That settle has its own jitter, so it can end before
                // `end`. The owed poll above still comes at `end`.
                self.owe_settle(crate::notify::after_settle(plan, false));
                false
            }
            rest = cut => {
                self.owe_settle(rest);
                false
            }
        }
    }

    /// Resolve at the poll that a cut settle owes, and clear it (issue
    /// #2418). Pending forever when no poll is owed.
    pub(super) async fn owed_poll(&self) {
        let at = *self
            .owed_poll
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let Some(at) = at else {
            return std::future::pending().await;
        };
        tokio::time::sleep_until(at).await;
        let mut owed = self
            .owed_poll
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        if *owed == Some(at) {
            *owed = None;
        }
    }
}
