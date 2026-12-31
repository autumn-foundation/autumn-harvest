//! Admission, capacity and claim helpers of the worker.

use super::activity_gates::{claim_exclusions, excluded_as_saturated};
use super::attempt_support::{SITE_CLAIM, may_claim_tasks};
use super::config::DbPool;
use super::decider::{DeciderEvent, DeciderState, OwnerTake};
use super::persist_timing::claim_kind;
use super::poll::{
    CapacityWait, ClaimTarget, DeciderTarget, LoopLean, OWNER_SCAN_LIMIT_MAX, PollAdmission,
    PollPermits, PollRole, Polled, claim_loops_fill_pool, follower_polls_postgres, poll_admission,
};
use super::pool_gauges::PollerGuard;
use super::runtime::Worker;
use super::shard_metrics::{acquire_shard_conn, pool_metric_labels, shard_acquire_bound};
use crate::error::HarvestResult;
use crate::models::TaskQueueItem;
use crate::queue;
use crate::telemetry::ClaimKind;
use diesel_async::AsyncPgConnection;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;
impl Worker {
    /// Whether this worker runs owner deciders at all (issue #2255).
    ///
    /// A worker with queue weights, fairness keys or priority ageing keeps
    /// the owned claim of issue #2252. Its claim loops then take workflow
    /// tasks in the weighted queue order. They apply the fairness lags of
    /// issue #1976 and the ageing boost (issue #2308). A decider ignores all
    /// three. Ageing reorders every pending row, so no bounded scan can sort
    /// it.
    pub(super) fn deciders_enabled(&self) -> bool {
        self.config.queue_weights.is_empty()
            && !self.config.fairness_keys
            && self.config.priority_aging_secs.is_none_or(|secs| secs == 0)
    }

    /// Whether an owner decider runs for the claim target `shard` (issue
    /// #2255).
    ///
    /// It runs only where an owner wake task runs. With no wake, a decider
    /// finds each row by a scan, and a scan with a take costs more than one
    /// head claim. The claim loops then keep the owned claim of #2252.
    pub(super) fn decider_runs_on(&self, shard: Option<crate::types::ShardId>) -> bool {
        self.deciders_enabled()
            && self
                .owner_wake_shards
                .read()
                .unwrap_or_else(std::sync::PoisonError::into_inner)
                .contains(&self.owner_shard_of(shard))
    }

    /// Whether an owner decider takes the workflow tasks of every claim
    /// target of this worker (issue #2255).
    fn deciders_take_every_workflow(&self) -> bool {
        let targets = self
            .claim_targets
            .read()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        !targets.is_empty()
            && targets
                .iter()
                .all(|shard| self.decider_runs_on(*shard) && self.owned_claim(*shard).is_some())
    }

    /// What a Postgres poll may claim where the owner decider runs (issue
    /// #2255): activities only.
    pub(super) fn activity_admission_now(&self) -> PollAdmission {
        poll_admission(
            0,
            Self::free_permits(&self.activity_semaphore, &self.dispatch_reserved_activity),
        )
    }

    /// What a Postgres poll may claim now. See [`poll_admission`].
    pub(super) fn poll_admission_now(&self) -> PollAdmission {
        poll_admission(
            Self::free_permits(&self.workflow_semaphore, &self.dispatch_reserved_workflow),
            Self::free_permits(&self.activity_semaphore, &self.dispatch_reserved_activity),
        )
    }

    /// Whether a released permit can unblock a claim this worker refuses
    /// (issue #1787).
    ///
    /// True when at least one pool has no free permit. The idle wait then
    /// also wakes on `capacity_freed`. A NOTIFY alone does not do it: the
    /// backlog that waits for the permit sent its NOTIFY long ago.
    ///
    /// Also true while an activity type is at its adaptive limit, or when a
    /// claim skipped such a type since the last wait (issue #1836). That
    /// backlog waits for a slot even when the pools have free permits. The
    /// slot can free between the claim and this check. The flag keeps that
    /// wake, because `Notify` stores it until the wait polls it. The attempt
    /// frees its limit slot before its dispatch permit, so the wake finds
    /// the slot free.
    ///
    /// Also true when the gate refused a kind and no wait has woken on
    /// `capacity_freed` since. A permit can free while the gated poll
    /// claims. The pools then look free here, but the backlog of the refused
    /// kind still waits. `Notify` stores the release, so the wait finds it.
    /// The flag is read after the pools, so a refusal between the two reads
    /// still counts. A refusal after both reads arms the wait through
    /// `refusal_recorded`. See [`Worker::capacity_wait`].
    pub(super) fn capacity_bound(&self) -> bool {
        let limit_refused = self.limit_refused.swap(false, Ordering::Relaxed);
        // Issue #2255: where the owner deciders take every workflow task, a
        // full workflow pool refuses no claim of a claim loop.
        let pools_full = if self.deciders_take_every_workflow() {
            self.activity_admission_now() == PollAdmission::Saturated
        } else {
            self.poll_admission_now() != PollAdmission::Any
        };
        pools_full
            || limit_refused
            || AtomicBool::load(&self.pool_refused, Ordering::Relaxed)
            || self.registry.adaptive_limits.any_saturated()
    }

    /// Take the capacity part of one idle wait (issue #1787). See
    /// [`CapacityWait`].
    ///
    /// The wait registers for a refusal before it reads `capacity_bound`.
    /// Another claim loop can record a refusal just after that read. A
    /// `Notified` future receives each `notify_waiters` call made after its
    /// creation, so that refusal still arms the wait.
    pub(super) fn capacity_wait(&self) -> CapacityWait<'_> {
        self.capacity_wait_after(|| {})
    }

    /// [`Self::capacity_wait`], with a hook that runs right after the read.
    /// A test records a refusal there. The hook moves with the read, so the
    /// test pins that the registration comes first.
    pub(super) fn capacity_wait_after(&self, after_read: impl FnOnce()) -> CapacityWait<'_> {
        let refused = self.refusal_recorded.notified();
        let bound = {
            let bound = self.capacity_bound();
            after_read();
            bound
        };
        CapacityWait {
            worker: self,
            bound,
            refused,
        }
    }

    /// An idle wait woke on `capacity_freed` (issue #1787). The next poll
    /// sees the gate and the limits again, so both refusal flags have done
    /// their work. That poll sets `limit_refused` again while a type is at
    /// its limit. A poll of another shard cannot claim the refused backlog,
    /// so no poll clears `pool_refused`.
    pub(super) fn capacity_woke(&self) {
        self.pool_refused.store(false, Ordering::Relaxed);
        self.limit_refused.store(false, Ordering::Relaxed);
    }

    /// Mark each kind the gate refuses (issue #1787). See `gate_refused`.
    pub(super) fn record_gate_refusal(&self, admission: PollAdmission) {
        use crate::queue::TaskType;
        // The `Notify` orders the flag write before the wake.
        if admission != PollAdmission::Any && !self.pool_refused.swap(true, Ordering::Relaxed) {
            self.refusal_recorded.notify_waiters();
        }
        let (workflow, activity) = match admission {
            PollAdmission::Saturated => (true, true),
            PollAdmission::Any => (false, false),
            PollAdmission::Only(TaskType::Workflow) => (false, true),
            PollAdmission::Only(TaskType::Activity) => (true, false),
        };
        if workflow {
            AtomicBool::store(&self.gate_refused.workflow, true, Ordering::Relaxed);
        }
        if activity {
            self.eager.note_backlog();
            AtomicBool::store(&self.gate_refused.activity, true, Ordering::Relaxed);
        }
    }

    /// Get a pooled connection and record the wait (issue #1815).
    ///
    /// The claim path calls this, so `harvest.db.pool.wait_duration` shows
    /// pool pressure where it costs throughput. A failed or timed-out wait is
    /// recorded too, because the caller waited for it.
    ///
    /// # Errors
    ///
    /// Returns the error of the acquire, a pool-acquire timeout included.
    pub(super) async fn acquire_timed(
        &self,
        pool: &DbPool,
        acquire_bound: Option<Duration>,
        shard: Option<crate::types::ShardId>,
    ) -> HarvestResult<crate::replication::FencedConn> {
        let started = std::time::Instant::now();
        let result = acquire_shard_conn(pool, acquire_bound).await;
        let waited = started.elapsed().as_secs_f64();
        for label in self.pool_labels(shard).iter() {
            self.registry
                .telemetry()
                .metrics
                .record_db_pool_wait(*label, waited);
        }
        result
    }

    /// The `shard` labels of the pool that serves `shard` (issue #1815). See
    /// [`pool_metric_labels`].
    pub(super) fn pool_labels(&self, shard: Option<crate::types::ShardId>) -> Arc<[u16]> {
        #[cfg(feature = "db")]
        let sharded = self.config.sharded_pool.is_some();
        #[cfg(not(feature = "db"))]
        let sharded = false;
        pool_metric_labels(sharded, shard, &self.config.shard_assignments)
    }

    /// Count this poll loop until the guard drops (issue #1815).
    pub(super) fn poller_guard(&self) -> PollerGuard {
        PollerGuard::new(&self.config.queues, &self.registry.telemetry().metrics)
    }

    /// Record one claim on `shard` that began at `started` (issues #1815
    /// and #2248). The shard labels match the pool-wait ones. The `kind`
    /// label names what the claim returned.
    pub(super) fn record_claim(
        &self,
        shard: Option<crate::types::ShardId>,
        started: std::time::Instant,
        claimed: &HarvestResult<Option<TaskQueueItem>>,
    ) {
        self.record_claim_kind(shard, started, claim_kind(claimed));
    }

    /// [`Self::record_claim`] for a claim of `kind`.
    pub(super) fn record_claim_kind(
        &self,
        shard: Option<crate::types::ShardId>,
        started: std::time::Instant,
        kind: ClaimKind,
    ) {
        let elapsed = started.elapsed().as_secs_f64();
        for label in self.pool_labels(shard).iter() {
            self.registry
                .telemetry()
                .metrics
                .record_claim_duration(kind, *label, elapsed);
        }
    }

    /// Map a slotted claim to the plain claim result. A miss records
    /// `harvest.db.claim_slot_miss` and returns `None`.
    pub(super) fn slotted(
        &self,
        shard: Option<crate::types::ShardId>,
        claimed: HarvestResult<queue::SlottedClaim>,
    ) -> Option<HarvestResult<Option<TaskQueueItem>>> {
        match claimed {
            Ok(queue::SlottedClaim::NoSlot) => {
                self.record_claim_slot_miss(shard);
                None
            }
            Ok(claim) => Some(Ok(claim.into_task())),
            Err(error) => Some(Err(error)),
        }
    }

    /// Run one claim transaction and run it again after a conflict abort.
    ///
    /// Each claim function opens and commits its own transaction. A
    /// rolled-back claim leaves its row `PENDING`, so a re-run is safe.
    /// See [`crate::tx_retry`] (issue #1822).
    ///
    /// # Errors
    ///
    /// Returns the error of the last claim attempt. That is the conflict
    /// error when the attempts run out.
    pub(super) async fn claim_with_conflict_retry<T, F>(
        &self,
        conn: &mut AsyncPgConnection,
        claim: F,
    ) -> HarvestResult<T>
    where
        for<'r> F: AsyncFnMut(&'r mut AsyncPgConnection) -> HarvestResult<T>
            + crate::tx_retry::TxAttempt<&'r mut AsyncPgConnection, HarvestResult<T>, Fut: Send>
            + Send,
        T: Send,
    {
        crate::tx_retry::run_with_conflict_retry(
            conn,
            crate::tx_retry::SITE_CLAIM,
            &*self.registry.telemetry().metrics,
            crate::tx_retry::TxRetryPolicy::DEFAULT,
            claim,
        )
        .await
    }

    /// The claim slots of each claim, or `None` when the cap is off. The
    /// slots belong to the task-queue table of the claim target.
    pub(super) fn claim_slots(&self) -> Option<queue::ClaimSlots> {
        self.config
            .claim_slots_per_shard
            .map(queue::ClaimSlots::new)
    }

    /// Record one claim on `shard` that got no claim slot. It sent no claim
    /// statement, so it adds no claim sample.
    pub(super) fn record_claim_slot_miss(&self, shard: Option<crate::types::ShardId>) {
        for label in self.pool_labels(shard).iter() {
            self.registry
                .telemetry()
                .metrics
                .record_db_claim_slot_miss(*label);
        }
    }

    /// The claim's fairness mode, from [`WorkerRuntimeConfig::fairness_keys`]
    /// (issue #1976).
    ///
    /// [`WorkerRuntimeConfig::fairness_keys`]: super::config::WorkerRuntimeConfig::fairness_keys
    pub(super) const fn claim_fairness(&self) -> queue::ClaimFairness {
        if self.config.fairness_keys {
            queue::ClaimFairness::Keys
        } else {
            queue::ClaimFairness::Off
        }
    }

    /// The shard that keys the owner tenures of claim target `shard` (issue
    /// #2252).
    pub(super) fn owner_shard_of(
        &self,
        shard: Option<crate::types::ShardId>,
    ) -> crate::types::ShardId {
        let key = crate::decision_owner::OwnerKey::pool_shard(shard);
        self.owner_shards
            .read()
            .ok()
            .and_then(|map| map.get(&key).copied())
            .unwrap_or(key)
    }

    /// The owned claim of claim target `shard`, or `None` when owner mode is
    /// off there (issue #2252).
    pub(super) fn owned_claim(
        &self,
        shard: Option<crate::types::ShardId>,
    ) -> Option<queue::OwnedClaim> {
        self.decision_owner.owned_claim(self.owner_shard_of(shard))
    }

    /// The activity names that a claim must skip: the names with unmet
    /// requirements, plus the types at their adaptive limit (issue #1836).
    pub(super) fn claim_exclusions(&self) -> std::borrow::Cow<'_, [String]> {
        let limits = &self.registry.adaptive_limits;
        // A cost hold reads its signal once per claim (autumn#1720).
        let held = self
            .registry
            .cost_hold()
            .map_or(&[][..], crate::cost_hold::CostHold::exclusions);
        // The common case reads one atomic and takes no lock.
        let saturated = if limits.any_saturated() {
            limits.saturated()
        } else {
            Vec::new()
        };
        // Only a saturated type arms the capacity wake. A freed slot ends a
        // saturation. It does not end a cost window.
        let limit_refused = !saturated.is_empty();
        let exclusions = claim_exclusions(&self.ineligible_activities, held, saturated);
        if limit_refused && !self.limit_refused.swap(true, Ordering::Relaxed) {
            self.refusal_recorded.notify_waiters();
        }
        exclusions
    }

    /// The delay before a dispatch reference that the claim skipped returns
    /// (issues #1836, autumn#1720).
    ///
    /// `None` when the claim's exclusions did not mark `activity_name`. A
    /// type that a cost signal holds waits the hold's recheck time. A
    /// saturated type waits its limit delay. A type that is both waits the
    /// longer one.
    pub(super) fn excluded_delay(
        &self,
        exclusions: &[String],
        activity_name: &str,
    ) -> Option<Duration> {
        if !excluded_as_saturated(exclusions, activity_name) {
            return None;
        }
        let saturated = self.registry.adaptive_limits.saturated_delay(activity_name);
        let held = self
            .registry
            .cost_hold()
            .filter(|hold| hold.is_deferrable(activity_name) && hold.last_state() == Some(true))
            .map(crate::cost_hold::CostHold::recheck);
        Some(match (saturated, held) {
            (Some(a), Some(b)) => a.max(b),
            (Some(delay), None) | (None, Some(delay)) => delay,
            (None, None) => crate::adaptive_limit::MIN_LIMIT_DEFER,
        })
    }

    /// Run the single-pool leader loop and its followers until shutdown.
    pub(super) async fn run_single_pool_claim_loops(
        &self,
        pool: &DbPool,
        shard: Option<crate::types::ShardId>,
        listener: Option<crate::notify::QueueListener>,
        registration_pending: &AtomicBool,
        dispatch_allowed: bool,
    ) {
        let more_work = tokio::sync::Notify::new();
        let claim_targets = [ClaimTarget {
            shard,
            pool,
            registration_pending,
            acquire_bound: shard_acquire_bound(false, self.config.poll_interval),
            global_dispatch: dispatch_allowed,
        }];
        self.warn_if_claim_loops_fill_pools(&claim_targets);
        self.set_claim_targets(&claim_targets);
        let deciders = [DeciderTarget {
            shard,
            pool,
            registration_pending,
            acquire_bound: shard_acquire_bound(false, self.config.poll_interval),
        }];
        tokio::join!(
            self.run_poll_loop(
                pool,
                shard,
                listener,
                registration_pending,
                dispatch_allowed,
                &more_work,
            ),
            self.run_claim_followers(&claim_targets, &more_work),
            self.run_owner_deciders(&deciders),
        );
    }

    /// Record the claim targets of the claim loops (issue #2255).
    pub(super) fn set_claim_targets(&self, targets: &[ClaimTarget<'_>]) {
        self.eager.set_claim_targets(targets.len());
        *self
            .claim_targets
            .write()
            .unwrap_or_else(std::sync::PoisonError::into_inner) =
            targets.iter().map(|target| target.shard).collect();
    }

    /// Warn when the claim loops alone can hold every connection of a claim
    /// pool. See [`claim_loops_fill_pool`].
    pub(super) fn warn_if_claim_loops_fill_pools(&self, targets: &[ClaimTarget<'_>]) {
        let claim_loops = self.config.max_concurrent_claims;
        for target in targets {
            let max_size = target.pool.status().max_size;
            if claim_loops_fill_pool(claim_loops, max_size) {
                tracing::warn!(
                    worker_id = %self.config.worker_id,
                    shard = ?target.shard,
                    max_concurrent_claims = claim_loops,
                    pool_max_size = max_size,
                    "the claim loops can hold every pool connection; tasks, heartbeats and \
                     persists then wait behind them. Use a larger pool or lower \
                     max_concurrent_claims"
                );
            }
        }
    }

    /// Run `max_concurrent_claims - 1` follower claim loops beside the leader.
    ///
    /// Assay #14 measured claim-loop occupancy at 0.94, which fits one claim
    /// in flight. That loop capped throughput. A follower adds a claim in
    /// flight only while a claim shows that it can help. See
    /// [`claim_wakes_peer`](super::activity_gates::claim_wakes_peer). The
    /// leader alone still guarantees progress, so a follower needs no timer
    /// and no listener. See
    /// `docs/design/DESIGN-claim-concurrency.md`.
    ///
    /// The caller joins this future with the leader. The drain therefore
    /// starts only after every claim loop returns. An eager activity start
    /// needs no loop, so a draining decision can still start one.
    pub(super) async fn run_claim_followers(
        &self,
        targets: &[ClaimTarget<'_>],
        more_work: &tokio::sync::Notify,
    ) {
        let followers = self.config.max_concurrent_claims.saturating_sub(1);
        futures::future::join_all(
            (0..followers).map(|_| self.run_claim_follower(targets, more_work)),
        )
        .await;
    }

    /// One follower claim loop.
    ///
    /// It waits for a wake. It then claims until a claim shows that one more
    /// loop cannot help, and wakes one more follower after each other claim.
    async fn run_claim_follower(
        &self,
        targets: &[ClaimTarget<'_>],
        more_work: &tokio::sync::Notify,
    ) {
        let _poller = self.poller_guard();
        let mut start = 0usize;
        // One lean-claim state per target, for this follower alone (issue
        // #2680). The state lasts over the waits between runs.
        let mut lean = vec![LoopLean::new(); targets.len()];
        loop {
            tokio::select! {
                biased;
                () = self.shutdown.cancelled() => return,
                () = more_work.notified() => {}
            }
            while !self.shutdown.is_cancelled()
                && self.follower_claim(targets, &mut start, &mut lean).await
            {
                more_work.notify_one();
            }
            // This run ended on shutdown, on an empty claim, or on a claim
            // that left few free permits. A wake stored during the run would
            // only cost one more such claim. The leader polls on, and wakes a
            // follower again when one can help.
            let _ = futures::FutureExt::now_or_never(more_work.notified());
        }
    }

    /// One follower claim attempt over `targets`, from a rotating start.
    ///
    /// A follower claims only where the leader polls Postgres. It skips a
    /// target with an unverified registration or with a dispatch channel.
    /// Returns `true` when it dispatched a task and one more claim can help.
    ///
    /// `lean` holds the lean-claim state of this follower for each target.
    async fn follower_claim(
        &self,
        targets: &[ClaimTarget<'_>],
        start: &mut usize,
        lean: &mut [LoopLean],
    ) -> bool {
        let n = targets.len();
        for i in 0..n {
            if self.shutdown.is_cancelled() {
                return false;
            }
            let idx = (*start + i) % n;
            let target = &targets[idx];
            // Fully qualified: diesel's `RunQueryDsl::load` shadows it.
            let pending = AtomicBool::load(target.registration_pending, Ordering::Relaxed);
            let per_shard_channel = target
                .shard
                .is_some_and(|shard| self.shard_dispatch.contains_key(&shard));
            // Read the global channel only where it may serve, as the leader does.
            let global_channel = target.global_dispatch && self.global_dispatch_binding().is_some();
            if !follower_polls_postgres(pending, per_shard_channel, global_channel) {
                continue;
            }
            let polled = self
                .poll_once_as(
                    PollRole::Follower,
                    target.pool,
                    target.acquire_bound,
                    target.shard,
                    lean.get_mut(idx),
                )
                .await;
            if polled.rows > 0 {
                if let Some(shard) = target.shard {
                    self.record_shard_dispatched_many(shard, polled.rows);
                }
                *start = (idx + 1) % n;
                self.hand_over_to_leader(polled);
                return polled.wakes_peer;
            }
        }
        false
    }

    /// Make the leader poll once more after a follower stops on a claim that
    /// found rows.
    ///
    /// The follower stops because few permits are free, not because the queue
    /// is empty. The leader can sit in its idle wait at that time. Its own
    /// poll saw only rows that the follower had locked, or it got no claim
    /// slot. Without this wake, the rows that are left wait for the next
    /// NOTIFY or for the poll interval.
    ///
    /// The wake is stored, so a busy leader polls once more before it waits.
    /// That poll records a refusal when a pool is full. A released permit
    /// then ends the wait. An empty claim needs no wake: the leader keeps its
    /// own timer and listener.
    pub(super) fn hand_over_to_leader(&self, polled: Polled) {
        if polled.rows > 0 && !polled.wakes_peer {
            self.decision_done.notify_one();
        }
    }

    /// Run one owner decider per owned database until shutdown (issue
    /// #2255).
    ///
    /// The caller joins this future with the claim loops. The drain then
    /// starts only after every decider returns.
    pub(super) async fn run_owner_deciders(&self, targets: &[DeciderTarget<'_>]) {
        if !self.deciders_enabled() {
            return;
        }
        futures::future::join_all(targets.iter().map(|target| self.run_owner_decider(target)))
            .await;
    }

    /// One owner decider: it takes the workflow tasks of its partitions off
    /// the claim path (issue #2255).
    ///
    /// It learns of work from two sources. An owner wake names an execution.
    /// A scan reads the pending workflow rows of its partitions by due time.
    /// The scan runs at each tenure change and after a full scan. It also
    /// runs at the next due time, at most one scan gap apart. The gap is one
    /// poll interval, or [`OWNER_SCAN_SAFETY_MIN`] while wakes are live. So
    /// a lost wake, a due timer and the backlog of a new partition all reach
    /// it.
    ///
    /// Each take is the owned by-execution claim. Takes and scans run as
    /// futures beside the loop, so a scan never stalls a take. The workflow
    /// permits bound the takes. The row serializes the decisions of one
    /// execution, so the decider never runs two at once.
    ///
    /// The decider holds execution ids only. It acknowledges nothing, so a
    /// lost hint costs latency, not work (restate#4566). With owner mode off
    /// on its database, it waits and sends no query.
    ///
    /// [`OWNER_SCAN_SAFETY_MIN`]: super::poll::OWNER_SCAN_SAFETY_MIN
    // too_many_lines: one loop arms the wakes, starts the scans and takes, and
    // waits. Split, the arming and the wait would sit apart from each other.
    #[allow(clippy::too_many_lines)]
    pub(super) async fn run_owner_decider(&self, target: &DeciderTarget<'_>) {
        use futures::StreamExt as _;
        // The run path spawns the owner wake tasks before the deciders.
        if !self.decider_runs_on(target.shard) {
            return;
        }
        let owner_shard = self.owner_shard_of(target.shard);
        let poll = self.config.poll_interval;
        let limit = self
            .config
            .max_concurrent_workflows
            .clamp(1, OWNER_SCAN_LIMIT_MAX);
        let mut events: futures::stream::FuturesUnordered<
            std::pin::Pin<Box<dyn std::future::Future<Output = DeciderEvent> + Send + '_>>,
        > = futures::stream::FuturesUnordered::new();
        let mut state = DeciderState::new(poll);
        loop {
            // Arm each wake before the reads, so a change after a read still
            // ends the wait below.
            let changed = self.decision_owner.changed();
            let pushed = self.owner_hints.pushed.notified();
            let freed = self.decider_capacity.notified();
            tokio::pin!(changed, pushed, freed);
            changed.as_mut().enable();
            pushed.as_mut().enable();
            freed.as_mut().enable();
            if self.shutdown.is_cancelled() {
                break;
            }
            let now = std::time::Instant::now();
            let pending = AtomicBool::load(target.registration_pending, Ordering::Relaxed);
            let owned = self
                .owned_claim(target.shard)
                .filter(|_| may_claim_tasks(pending) && self.decider_runs_on(target.shard));
            let mut blocked = false;
            if let Some(owned) = owned {
                state.activate(now);
                state.set_wakes_live(self.owner_wakes_live(owner_shard), now);
                for exec in self.owner_hints.take(owner_shard) {
                    state.hint(exec);
                }
                let owned = Arc::new(owned);
                if state.may_scan(now, limit) {
                    state.scanning = true;
                    let skip = state.skip(now);
                    let owned = Arc::clone(&owned);
                    events.push(Box::pin(async move {
                        DeciderEvent::Scanned(
                            self.owner_scan_once(target, &owned, &skip, limit).await,
                        )
                    }));
                }
                // Order matters only when the hints compete for permits. With
                // enough free permits, take them at once and skip the lookup.
                let free =
                    Self::free_permits(&self.workflow_semaphore, &self.dispatch_reserved_workflow);
                if state.permits_cover_all(free) {
                    state.rank_unkeyed_unranked();
                } else {
                    let execs = state.begin_keying();
                    if !execs.is_empty() {
                        events.push(Box::pin(async move {
                            let keys = self.owner_keys_once(target, &execs).await;
                            DeciderEvent::Keyed(execs, keys)
                        }));
                    }
                }
                // A lookup in flight can name a row that outranks the ready
                // ones, so no take starts until the hints have keys.
                while !state.ready.is_empty() && !state.ranking() {
                    if Self::free_permits(
                        &self.workflow_semaphore,
                        &self.dispatch_reserved_workflow,
                    ) == 0
                    {
                        blocked = true;
                        break;
                    }
                    let Some((exec, key)) = state.pop(now) else {
                        break;
                    };
                    // A take holds its permit as a poll does, so the slot
                    // readers do not count it as a task.
                    let Some(held) = PollPermits::for_owner_take(
                        &self.workflow_semaphore,
                        &self.activity_semaphore,
                        &self.poll_held,
                    ) else {
                        state.insert(exec, key);
                        blocked = true;
                        break;
                    };
                    state.in_flight.insert(exec);
                    let owned = Arc::clone(&owned);
                    events.push(Box::pin(async move {
                        DeciderEvent::Taken(exec, self.owner_take(target, exec, &owned, held).await)
                    }));
                }
                state.end_pass();
                if blocked {
                    // The slot tuner reads a refused kind as backlog (#548).
                    AtomicBool::store(&self.gate_refused.workflow, true, Ordering::Relaxed);
                }
            } else {
                // Owner mode is off here, or the registration is pending. The
                // claim loops take the workflow tasks.
                state.deactivate();
                let _ = self.owner_hints.take(owner_shard);
            }
            let wait = if state.active && !blocked && state.can_scan(limit) {
                state
                    .scan_at
                    .saturating_duration_since(std::time::Instant::now())
                    .min(poll)
            } else {
                poll
            };
            tokio::select! {
                biased;
                () = self.shutdown.cancelled() => break,
                Some(event) = events.next(), if !events.is_empty() => {
                    self.finish_decider_event(target, event, &mut state, limit);
                }
                () = changed => state.tenure_changed(),
                () = pushed => {}
                () = freed => {}
                () = tokio::time::sleep(wait) => {}
            }
        }
        // A take that already claimed its row must still dispatch it. The
        // dispatch gives the claim back at shutdown, so the row is not lost.
        while let Some(event) = events.next().await {
            self.finish_decider_event(target, event, &mut state, limit);
        }
    }

    /// One scan of the decider's partitions (issue #2255).
    async fn owner_scan_once(
        &self,
        target: &DeciderTarget<'_>,
        owned: &queue::OwnedClaim,
        skip: &[uuid::Uuid],
        limit: usize,
    ) -> HarvestResult<queue::OwnerScan> {
        let mut conn = self
            .acquire_timed(target.pool, target.acquire_bound, target.shard)
            .await?;
        queue::owner_scan(&mut conn, &self.config.queues, owned, skip, limit).await
    }

    /// The claim-order keys of hinted executions (issue #2308).
    async fn owner_keys_once(
        &self,
        target: &DeciderTarget<'_>,
        execs: &[uuid::Uuid],
    ) -> HarvestResult<Vec<queue::OwnerRow>> {
        let mut conn = self
            .acquire_timed(target.pool, target.acquire_bound, target.shard)
            .await?;
        queue::owner_keys(&mut conn, execs).await
    }

    /// One owner take of the workflow task of `exec` (issue #2255).
    ///
    /// `held` holds the one workflow permit of the take. It stays with a
    /// claimed row, and it frees when the take finds no row. Until the
    /// dispatch takes it, it counts as a permit that a poll holds.
    async fn owner_take(
        &self,
        target: &DeciderTarget<'_>,
        exec: uuid::Uuid,
        owned: &queue::OwnedClaim,
        held: PollPermits,
    ) -> OwnerTake {
        let started = std::time::Instant::now();
        let mut conn = match self
            .acquire_timed(target.pool, target.acquire_bound, target.shard)
            .await
        {
            Ok(conn) => conn,
            Err(error) => {
                if error.is_pool_acquire_timeout() {
                    self.registry
                        .telemetry()
                        .metrics
                        .record_db_pool_acquire_timeout(SITE_CLAIM);
                }
                return OwnerTake::Failed(error);
            }
        };
        let circuit_breakers = self.registry.circuit_breakers();
        let circuit_breaker_activities = circuit_breakers.tracked_activity_names();
        let exclusions = self.claim_exclusions();
        let taken = self
            .claim_with_conflict_retry(&mut conn, async |conn| {
                queue::claim_workflow_task_of_execution(
                    conn,
                    exec,
                    &self.config.queues,
                    &self.config.worker_id,
                    &self.config.build_id,
                    circuit_breaker_activities,
                    &exclusions,
                    target.shard,
                    self.claim_fairness(),
                    owned,
                )
                .await
            })
            .await;
        drop(conn);
        let kind = claim_kind(&taken);
        let elapsed = started.elapsed().as_secs_f64();
        for label in self.pool_labels(target.shard).iter() {
            self.registry
                .telemetry()
                .metrics
                .record_owner_take_duration(kind, *label, elapsed);
        }
        match taken {
            Ok(Some(task)) => OwnerTake::Taken(Box::new(task), held),
            Ok(None) => OwnerTake::Empty,
            Err(error) => OwnerTake::Failed(error),
        }
    }

    /// Apply one ended scan or take to the decider state (issue #2255).
    ///
    /// A taken row dispatches as a claimed row does. A take finds nothing
    /// when a gate refused the row, when its decision still runs, or when
    /// the row is not due yet. The decider then skips the execution in its
    /// scans, for a time that doubles with each miss. So a refused row
    /// cannot hold the head of each scan. A wake that came during the take
    /// queues the execution again at once.
    fn finish_decider_event(
        &self,
        target: &DeciderTarget<'_>,
        event: DeciderEvent,
        state: &mut DeciderState,
        limit: usize,
    ) {
        let now = std::time::Instant::now();
        match event {
            DeciderEvent::Scanned(Ok(scan)) => {
                let full = scan.due.len() >= limit;
                #[cfg(feature = "testing")]
                self.note_owner_ranked(&scan.due);
                for row in scan.due {
                    state.queue(row);
                }
                state.scanned(now, full, scan.next_due);
            }
            DeciderEvent::Scanned(Err(error)) => {
                state.scanned(now, false, None);
                if state.may_warn(now) {
                    tracing::warn!(
                        worker_id = %self.config.worker_id,
                        error = %error,
                        "owner decider scan failed"
                    );
                }
            }
            DeciderEvent::Keyed(execs, Ok(rows)) => {
                #[cfg(feature = "testing")]
                self.note_owner_ranked(&rows);
                state.keyed(&execs, Some(rows));
            }
            DeciderEvent::Keyed(execs, Err(error)) => {
                state.keyed(&execs, None);
                if state.may_warn(now) {
                    tracing::warn!(
                        worker_id = %self.config.worker_id,
                        error = %error,
                        "owner decider key lookup failed"
                    );
                }
            }
            DeciderEvent::Taken(exec, OwnerTake::Taken(task, mut held)) => {
                state.took(exec);
                tracing::debug!(
                    task_id = %task.id,
                    workflow_exec_id = %exec,
                    "owner took workflow task"
                );
                if let Some(shard) = target.shard {
                    self.record_shard_dispatched_many(shard, 1);
                }
                // The task holds the permit from here, so it is a slot in use.
                let permit = held.take(&task.task_type);
                self.dispatch_task(*task, target.pool, target.shard, None, permit, None, None);
            }
            DeciderEvent::Taken(exec, OwnerTake::Empty) => {
                state.missed(exec, now);
                self.capacity_freed.notify_one();
            }
            DeciderEvent::Taken(exec, OwnerTake::Failed(error)) => {
                state.missed(exec, now);
                self.capacity_freed.notify_one();
                if state.may_warn(now) {
                    tracing::warn!(
                        worker_id = %self.config.worker_id,
                        workflow_exec_id = %exec,
                        error = %error,
                        "owner take failed"
                    );
                }
            }
        }
    }
}
