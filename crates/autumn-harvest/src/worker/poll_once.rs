//! One poll pass, batch claims and the dispatch of one task.

use super::activity_gates::{batch_claim_kind, claim_batch_size, claim_wakes_peer};
use super::attempt_support::{SITE_CLAIM, begin_quarantine_strikes, settle_quarantine_strikes};
use super::capability_miss::capability_miss_fleet_stale_secs;
#[cfg(feature = "db")]
use super::claim_reset::reset_failed_workflow_task;
use super::claim_reset::{releases_claim_after_error, reset_timed_out_workflow_task};
use super::commands::ClaimedTaskKind;
use super::config::DbPool;
use super::dispatch_loop::{DispatchReservation, LiveClaim, UnstartedClaim};
use super::eager::{BornStarted, EagerRole};
use super::escalation::CapabilityMissPolicy;
use super::local_activity::effective_workflow_task_timeout;
use super::poll::{
    AckGatedChannel, CapacityPermit, LoopLean, PollAdmission, PollPermits, PollRole, Polled,
    decider_gate, keep_lean_skip,
};
use super::quarantine::{
    quarantine_workflow_task_timeout_owned, workflow_task_timeout_metric_names,
};
use super::runtime::Worker;
use super::task_dispatch::{
    ClaimRecovery, DeferredActivityFailure, TaskDispatchOutcome, process_task, record_failed_task,
    workflow_task_failed,
};
use crate::models::TaskQueueItem;
use crate::queue;
use crate::telemetry::ClaimKind;
use diesel_async::AsyncPgConnection;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;
impl Worker {
    /// Execute a single poll iteration.
    ///
    /// Claims one task of a kind with a free permit, or a batch, and
    /// dispatches it. Returns the number of dispatched tasks, and whether one
    /// more claim loop can help. The number is `0` when no permit is free, no
    /// task is claimable, or the claim fails. The caller then waits (issue
    /// #1787).
    ///
    /// `acquire_bound` caps the pool acquisition. `None` on the single-shard
    /// path uses the pool's own bound (issue #1788). `Some(poll_interval)`
    /// applies when one loop drains several shards in sequence, so an
    /// exhausted pool on one shard cannot park the loop and strand its peers.
    /// See `shard_acquire_bound`. A timeout increments
    /// `harvest.db.pool_acquire_timeout{site="claim"}`.
    ///
    /// `lean` is the lean-claim state of the calling claim loop for this
    /// claim target (issue #2680). Each loop holds its own state, so no two
    /// loops share one. `None` sends the window form first.
    pub(super) async fn poll_once(
        &self,
        pool: &DbPool,
        acquire_bound: Option<Duration>,
        shard: Option<crate::types::ShardId>,
        lean: Option<&mut LoopLean>,
    ) -> Polled {
        self.poll_once_as(PollRole::Leader, pool, acquire_bound, shard, lean)
            .await
    }

    /// The lean state that a poll passes to its claims: the state of its
    /// loop, or `None` when
    /// [`WorkerRuntimeConfig::claim_lean`](super::config::WorkerRuntimeConfig::claim_lean)
    /// is off.
    pub(super) fn poll_lean<'a>(&self, lean: Option<&'a mut LoopLean>) -> Option<&'a mut LoopLean> {
        lean.filter(|_| self.config.claim_lean)
    }

    /// [`Self::poll_once`] for one claim loop `role`.
    ///
    /// Only the leader runs the throttle check after an empty claim. A
    /// follower ends each run with an empty claim, so its check would repeat
    /// the leader's and count each throttled key once more.
    // significant_drop_tightening: `permits` holds `OwnedSemaphorePermit`s
    // across the claim on purpose (issue #1787). An earlier drop would let a
    // slot tuner shrink take the permit of a row this poll then claims.
    #[allow(clippy::too_many_lines, clippy::significant_drop_tightening)]
    pub(super) async fn poll_once_as(
        &self,
        role: PollRole,
        pool: &DbPool,
        acquire_bound: Option<Duration>,
        shard: Option<crate::types::ShardId>,
        lean: Option<&mut LoopLean>,
    ) -> Polled {
        let mut lean = self.poll_lean(lean);
        // Claim only against a free local permit (issue #1787). See
        // [`poll_admission`]. The read honors dispatch-channel reservations.
        // The poll then holds a real permit of each admitted kind across the
        // claim. See [`PollPermits`]. A saturated poll takes no connection.
        //
        // Issue #2255: in owner mode the owner decider takes the workflow
        // tasks. This poll then claims activities only, and takes no
        // workflow permit.
        let owned = self.owned_claim(shard);
        let decider_runs = owned.is_some() && self.decider_runs_on(shard);
        let batches = owned.is_none() || decider_runs;
        let (batch_cap, batch_rows) = if batches {
            (self.claim_batch_cap(), self.claim_batch_rows(decider_runs))
        } else {
            (1, 1)
        };
        let mut permits = PollPermits::acquire_up_to(
            if decider_runs {
                self.activity_admission_now()
            } else {
                self.poll_admission_now()
            },
            &self.workflow_semaphore,
            &self.activity_semaphore,
            batch_rows,
            &self.poll_held,
        );
        let admission = permits.admission();
        self.record_gate_refusal(if decider_runs {
            decider_gate(admission)
        } else {
            admission
        });
        let kind = match admission {
            PollAdmission::Saturated => return Polled::NOTHING,
            PollAdmission::Any => None,
            PollAdmission::Only(kind) => Some(kind),
        };

        let mut conn = match self.acquire_timed(pool, acquire_bound, shard).await {
            Ok(conn) => conn,
            Err(e) => {
                if e.is_pool_acquire_timeout() {
                    self.registry
                        .telemetry()
                        .metrics
                        .record_db_pool_acquire_timeout(SITE_CLAIM);
                }
                tracing::error!(error = %e, "failed to get connection from pool");
                return Polled::NOTHING;
            }
        };

        // Activities with a circuit breaker skip the claim-time rate-limit gate
        // and token debit entirely (issue #369). `process_activity_task`
        // enforces their rate limit at dispatch, gated on the real
        // `on_dispatch` decision. So during an outage, a `CircuitOpen`
        // short-circuit is claimed and fast-failed at full speed. A genuine
        // call still atomically reserves a token. The set is static.
        let circuit_breakers = self.registry.circuit_breakers();
        let circuit_breaker_activities = circuit_breakers.tracked_activity_names();
        let exclusions = self.claim_exclusions();
        let slots = self.claim_slots();

        // Weighted queue selection (issue #515).
        //
        // With per-queue weights configured, take a weighted-random
        // permutation of the bound queues. Try a single-queue `claim_task`
        // call for each queue in that order, and dispatch the first task
        // found. Under sustained saturation, dispatch share then tracks the
        // configured weights. Every non-zero-weight queue still makes forward
        // progress (no starvation).
        //
        // With no weights (the default), fall through to the single
        // `ANY($2)` claim call.
        if !self.config.queue_weights.is_empty() {
            let pairs = crate::queue_fairness::effective_queue_weights(
                &self.config.queues,
                &self.config.queue_weights,
            );
            let ordered = crate::queue_fairness::weighted_queue_order(&pairs, &mut rand::rng());

            for queue_name in &ordered {
                // The claim takes `&[String]`. `ordered` borrows its names
                // from `self.config.queues`, so it clones none of them up
                // front (issue #515). Building the one-element slice
                // therefore needs one owned String here, instead of
                // `std::slice::from_ref`. This only
                // allocates for a queue actually tried, not for the whole
                // permutation. A claim that succeeds on the first
                // (typically highest-weight) queue never pays for the rest.
                let single_queue = [(*queue_name).to_owned()];
                let claim_started = std::time::Instant::now();
                // Each queue of the permutation has its own skips. A keyed
                // queue then leaves the lean form of a plain queue alone.
                let skips = lean
                    .as_deref_mut()
                    .map(|lean| lean.of_queue(&self.config.queues, queue_name));
                let skip = skips.as_deref().copied();
                let claimed = self
                    .claim_with_conflict_retry(&mut conn, async |conn| {
                        let mut skip = skip;
                        let claimed = queue::claim_task_with_lean(
                            conn,
                            &single_queue,
                            &self.config.worker_id,
                            &self.config.build_id,
                            self.config.priority_aging_secs,
                            circuit_breaker_activities,
                            &exclusions,
                            shard,
                            kind,
                            self.claim_fairness(),
                            owned.as_ref(),
                            slots,
                            skip.as_mut(),
                        )
                        .await?;
                        Ok((claimed, skip))
                    })
                    .await;
                let claimed = keep_lean_skip(skips, claimed);
                // Every queue shares the slots of the shard. So a miss on one
                // queue ends the poll, and the loop tries its next target.
                let Some(claimed) = self.slotted(shard, claimed) else {
                    return Polled::NOTHING;
                };
                self.record_claim(shard, claim_started, &claimed);
                match claimed {
                    Ok(Some(task)) => {
                        tracing::debug!(
                            task_id = %task.id,
                            task_type = %task.task_type,
                            queue = %task.queue_name,
                            "claimed task (weighted)"
                        );
                        let permit = permits.take(&task.task_type);
                        self.dispatch_task(task, pool, shard, None, permit, None, None);
                        // Queue weights claim one row, so a success always
                        // wakes a peer.
                        return self.polled(1, decider_runs, batch_cap);
                    }
                    Ok(None) => {
                        // Nothing in this queue; try the next in the permutation.
                    }
                    Err(e) => {
                        // A transient DB error on one queue must not starve
                        // the rest of the permutation. Aborting the loop here
                        // would break the no-starvation guarantee stated in
                        // queue_fairness.rs.
                        tracing::warn!(error = %e, "failed to claim task from queue; trying next in permutation");
                    }
                }
            }

            // All queues tried — emit throttle metrics and report idle.
            if role == PollRole::Leader {
                self.emit_throttle_metrics(&mut conn).await;
            }
            return Polled::NOTHING;
        }

        if let Some(batch) = queue::ClaimBatch::at_most(permits.rows()) {
            return self
                .poll_batch(
                    role,
                    pool,
                    &mut conn,
                    shard,
                    kind,
                    batch,
                    batch_cap,
                    decider_runs,
                    &mut permits,
                    circuit_breaker_activities,
                    &exclusions,
                )
                .await;
        }

        // Default (unweighted) path: one `ANY($2)` claim query.
        let claim_started = std::time::Instant::now();
        // The claim gets a copy of the skips of the loop and returns the new
        // ones. A run after a conflict abort starts from the same copy.
        let skips = lean.map(|lean| &mut lean.all);
        let skip = skips.as_deref().copied();
        let claimed = self
            .claim_with_conflict_retry(&mut conn, async |conn| {
                let mut skip = skip;
                let claimed = queue::claim_task_with_lean(
                    conn,
                    &self.config.queues,
                    &self.config.worker_id,
                    &self.config.build_id,
                    self.config.priority_aging_secs,
                    circuit_breaker_activities,
                    &exclusions,
                    shard,
                    kind,
                    self.claim_fairness(),
                    owned.as_ref(),
                    slots,
                    skip.as_mut(),
                )
                .await?;
                Ok((claimed, skip))
            })
            .await;
        let claimed = keep_lean_skip(skips, claimed);
        // A slot miss returns `0` with no throttle check. The caller then
        // tries its next claim target.
        let Some(claimed) = self.slotted(shard, claimed) else {
            return Polled::NOTHING;
        };
        self.record_claim(shard, claim_started, &claimed);
        match claimed {
            Ok(Some(task)) => {
                tracing::debug!(
                    task_id = %task.id,
                    task_type = %task.task_type,
                    queue = %task.queue_name,
                    "claimed task"
                );
                // Schedule-to-start is recorded when the handler begins, in
                // `process_workflow_task` / `process_activity_task`. It is not
                // recorded here. The sample runs from task eligibility. It
                // includes the `PENDING` wait behind a saturated worker (issue
                // #1787) and the short permit wait after the claim.
                self.eager
                    .note_claim(kind, 1, 1, usize::from(task.task_type == "activity"));
                let permit = permits.take(&task.task_type);
                self.dispatch_task(task, pool, shard, None, permit, None, None);
                // The permit of the other kind goes back first, so the wake
                // rule sees it as free.
                permits.release();
                self.polled(1, decider_runs, batch_cap)
            }
            Ok(None) => {
                self.eager.note_claim(kind, 1, 0, 0);
                if role == PollRole::Leader {
                    self.emit_throttle_metrics(&mut conn).await;
                }
                Polled::NOTHING
            }
            Err(e) => {
                tracing::error!(error = %e, "failed to claim task");
                Polled::NOTHING
            }
        }
    }

    /// The result of a poll that claimed `claimed` rows.
    ///
    /// Call it after the claim gave back the permits that it did not use. See
    /// [`claim_wakes_peer`].
    fn polled(&self, claimed: usize, activities_only: bool, cap: usize) -> Polled {
        let (workflow, activity) = self.free_claim_permits(activities_only);
        Polled {
            rows: u32::try_from(claimed).unwrap_or(u32::MAX),
            wakes_peer: claim_wakes_peer(claimed, workflow.max(activity), cap),
        }
    }

    /// The free permits of each kind that a claim may use: workflow, then
    /// activity.
    fn free_claim_permits(&self, activities_only: bool) -> (usize, usize) {
        let workflow = if activities_only {
            0
        } else {
            Self::free_permits(&self.workflow_semaphore, &self.dispatch_reserved_workflow)
        };
        let activity =
            Self::free_permits(&self.activity_semaphore, &self.dispatch_reserved_activity);
        (workflow, activity)
    }

    /// The most rows of one claim of this worker: 8 at most, or `1` when each
    /// claim must take one row. The configured cap is [`claim_batch_max`].
    ///
    /// [`claim_batch_max`]: super::config::WorkerRuntimeConfig::claim_batch_max
    fn claim_batch_cap(&self) -> usize {
        let Some(max) = self.config.claim_batch_max else {
            return 1;
        };
        if self.needs_ordered_claims() {
            return 1;
        }
        queue::ClaimBatch::at_most(usize::from(max.get())).map_or(1, queue::ClaimBatch::rows)
    }

    /// Whether a setting of this worker chooses each row by a rule that needs
    /// one claim for each row.
    ///
    /// Such a worker claims no batch, and it starts no activity eagerly.
    pub(super) fn needs_ordered_claims(&self) -> bool {
        !self.config.queue_weights.is_empty()
            || self.config.fairness_keys
            || self.config.priority_aging_secs.is_some_and(|secs| secs > 0)
            || self.registry.adaptive_limits.any_policy()
            || self.registry.cost_hold().is_some()
            || !self.shard_dispatch.is_empty()
            || self.global_dispatch.get().is_some_and(Option::is_some)
    }

    /// The permits per kind that one claim may hold. It is the free permits
    /// of the scarcer kind, capped at [`Self::claim_batch_cap`]. It then
    /// rounds down to a batch size of 2, 4 or 8. It is `1` when a claim must
    /// take one row.
    ///
    /// A batch claims 2, 4 or 8 rows, so 5 free permits claim 4. The loop
    /// then takes 4 permits, not 5. A permit that no row can use stays free.
    ///
    /// With a slot tuner, the claim leaves one permit of each kind free. The
    /// tuner shrinks a pool with a free permit. When a poll holds them all,
    /// the shrink queues for one. The slot gauges then read that permit as a
    /// slot in use until the next tick.
    pub(super) fn claim_batch_rows(&self, activities_only: bool) -> usize {
        let (workflow, activity) = self.free_claim_permits(activities_only);
        let tuned = self.config.slot_tuner.is_some();
        let usable = |free: usize| if tuned && free > 1 { free - 1 } else { free };
        let rows = claim_batch_size(usable(workflow), usable(activity), self.claim_batch_cap());
        queue::ClaimBatch::at_most(rows).map_or(1, queue::ClaimBatch::rows)
    }

    /// One batch claim of [`Self::poll_once_as`]. Each claimed row takes one
    /// held permit and is dispatched.
    #[allow(clippy::too_many_arguments)]
    async fn poll_batch(
        &self,
        role: PollRole,
        pool: &DbPool,
        conn: &mut AsyncPgConnection,
        shard: Option<crate::types::ShardId>,
        kind: Option<queue::TaskType>,
        batch: queue::ClaimBatch,
        batch_cap: usize,
        activities_only: bool,
        permits: &mut PollPermits,
        circuit_breaker_activities: &[String],
        exclusions: &[String],
    ) -> Polled {
        let slots = self.claim_slots();
        let claim_started = std::time::Instant::now();
        let claimed = self
            .claim_with_conflict_retry(conn, async |conn| {
                queue::claim_task_batch_with_slots(
                    conn,
                    &self.config.queues,
                    &self.config.worker_id,
                    &self.config.build_id,
                    circuit_breaker_activities,
                    exclusions,
                    shard,
                    kind,
                    slots,
                    batch,
                )
                .await
            })
            .await;
        let claim_kind = match &claimed {
            Ok(queue::SlottedBatch::NoSlot) => {
                self.record_claim_slot_miss(shard);
                self.return_batch_permits(permits);
                return Polled::NOTHING;
            }
            Ok(queue::SlottedBatch::Claimed(tasks)) => {
                batch_claim_kind(tasks.iter().map(|task| task.task_type.as_str()))
            }
            Ok(queue::SlottedBatch::Empty) => ClaimKind::Empty,
            Err(_) => ClaimKind::Error,
        };
        self.record_claim_kind(shard, claim_started, claim_kind);
        match claimed {
            Ok(queue::SlottedBatch::Claimed(tasks)) => {
                let claimed = tasks.len();
                self.eager.note_claim(
                    kind,
                    batch.rows(),
                    claimed,
                    tasks
                        .iter()
                        .filter(|task| task.task_type == "activity")
                        .count(),
                );
                for task in tasks {
                    tracing::debug!(
                        task_id = %task.id,
                        task_type = %task.task_type,
                        queue = %task.queue_name,
                        "claimed task (batch)"
                    );
                    let permit = permits.take(&task.task_type);
                    self.dispatch_task(task, pool, shard, None, permit, None, None);
                }
                self.return_batch_permits(permits);
                self.polled(claimed, activities_only, batch_cap)
            }
            Ok(queue::SlottedBatch::Empty | queue::SlottedBatch::NoSlot) => {
                self.eager.note_claim(kind, batch.rows(), 0, 0);
                self.return_batch_permits(permits);
                if role == PollRole::Leader {
                    self.emit_throttle_metrics(conn).await;
                }
                Polled::NOTHING
            }
            Err(e) => {
                self.return_batch_permits(permits);
                tracing::error!(error = %e, "failed to claim tasks");
                Polled::NOTHING
            }
        }
    }

    /// Give back the permits that a batch claim held but did not dispatch.
    ///
    /// A batch can hold every free permit of a kind across its claim. A
    /// loop or a decider that found the pool empty meanwhile waits on a
    /// released permit, so the return wakes it. The wake goes to current
    /// waiters only. A stored wake would let the idle wait after an empty
    /// batch end at once, and the loop would poll without a pause.
    pub(super) fn return_batch_permits(&self, permits: &mut PollPermits) {
        let (workflow, activity) = permits.release();
        if workflow > 0 {
            self.decider_capacity.notify_waiters();
        }
        if workflow + activity > 0 {
            self.capacity_freed.notify_waiters();
        }
    }

    /// Spawn a bounded Tokio task for the claimed work item.
    ///
    /// `held_permit` is the pool permit the poll gate took before the claim
    /// (issue #1787). Without it, the task acquires a permit on spawn.
    ///
    /// `shard` is the shard that `pool` serves. Its label tags the activity
    /// heartbeat wait, as on the claim path (issue #1815).
    ///
    /// `reservation` holds a dispatch-channel slot until the task holds its
    /// permit (issue #1312). `acked` holds the task's hint for its own row
    /// until the batch ack of a dispatch read. A task of an unknown kind is
    /// logged and dropped.
    ///
    /// `born_started` is set for an activity that its decision started. That
    /// row was never in the queue, so it says nothing to the slot tuner. Its
    /// start is in history, so shutdown does not give its claim back. The
    /// body runs, and the drain waits for it.
    #[allow(clippy::too_many_lines, clippy::too_many_arguments)]
    pub(super) fn dispatch_task(
        &self,
        task: TaskQueueItem,
        pool: &DbPool,
        shard: Option<crate::types::ShardId>,
        reservation: Option<DispatchReservation>,
        held_permit: Option<tokio::sync::OwnedSemaphorePermit>,
        acked: Option<tokio::sync::watch::Receiver<bool>>,
        born_started: Option<BornStarted>,
    ) {
        // Debug-only tripwire (issue #548). Dispatch must never race
        // ahead of `spawn_monitoring_tasks`, which withholds a tuned
        // semaphore's permits down to the operator's initial target. A
        // dispatch before that withholding would see the full un-withheld
        // `max_slots` capacity. Both public entry points (`run`,
        // `run_with_listener`) call `spawn_monitoring_tasks` before dispatch
        // can start. So this should never fire. It catches a future ordering
        // regression loudly in tests/CI, not as silent over-provisioning in
        // production. Zero cost in release builds.
        debug_assert!(
            std::sync::atomic::AtomicBool::load(
                &self.monitoring_started,
                std::sync::atomic::Ordering::SeqCst
            ),
            "dispatch_task called before spawn_monitoring_tasks initialized the worker; \
             a tuned semaphore would not yet be withheld to its initial target"
        );
        let kind = match ClaimedTaskKind::from_db(&task.task_type) {
            Ok(kind) => kind,
            Err(error) => {
                tracing::error!(
                    task_id = %task.id,
                    task_type = %task.task_type,
                    error = %error,
                    "claimed task has invalid task_type"
                );
                return;
            }
        };
        let semaphore = match kind {
            ClaimedTaskKind::Workflow => Arc::clone(&self.workflow_semaphore),
            ClaimedTaskKind::Activity => Arc::clone(&self.activity_semaphore),
        };
        // Only populated when a slot tuner is configured (issue #548); the
        // hot dispatch path performs no extra work otherwise.
        let permit_wait_micros = match kind {
            _ if born_started.is_some() => None,
            ClaimedTaskKind::Workflow => self.workflow_permit_wait_micros.clone(),
            ClaimedTaskKind::Activity => self.activity_permit_wait_micros.clone(),
        };
        let session_slots_in_use = Arc::clone(&self.session_slots_in_use);
        let shutdown = self.shutdown.clone();
        let max_concurrent_sessions = self.config.max_concurrent_sessions;
        let capacity_freed = Arc::clone(&self.capacity_freed);
        // Issue #2255: a freed workflow permit also wakes the owner deciders.
        let decider_wake =
            matches!(kind, ClaimedTaskKind::Workflow).then(|| Arc::clone(&self.decider_capacity));
        // Issue #2418: a workflow task that ends wakes the leader too.
        let leader_wake =
            matches!(kind, ClaimedTaskKind::Workflow).then(|| Arc::clone(&self.decision_done));
        // The row waited in `PENDING` from eligibility to claim. Database
        // clocks measure this wait. The poll gate holds a backlog in
        // `PENDING`, not at the permit (issue #1787). The tuner signal below
        // adds this wait only when the gate refused this kind since its last
        // claim. Read only when a tuner is configured.
        let gate_refused = match kind {
            ClaimedTaskKind::Workflow => &self.gate_refused.workflow,
            ClaimedTaskKind::Activity => &self.gate_refused.activity,
        };
        let queue_wait = permit_wait_micros
            .as_ref()
            .filter(|_| takes_refusal(born_started.is_some(), gate_refused))
            .map(|_| {
                Duration::try_from_secs_f64(queue::schedule_to_start_secs(
                    task.scheduled_at,
                    task.created_at,
                    task.started_at.unwrap_or(task.scheduled_at),
                ))
                .unwrap_or_default()
            });

        // Per-queue dispatch counter for live split observability (issue #515).
        self.registry
            .telemetry()
            .metrics
            .record_task_dispatched(&task.queue_name);

        let pool = pool.clone();
        let pool_labels = self.pool_labels(shard);
        // Issue #2251: the owner key names the database of the claim.
        let owner_shard = self.owner_shard_of(shard);
        let registry = Arc::clone(&self.registry);
        let task_id = task.id;
        let task_type = task.task_type.clone();
        // The `crash_strikes` this dispatch claimed the row at. It is one claim
        // epoch, so a release can apply to this claim and not merely to this
        // worker. `poison_pill::requeue_orphan` changes it.
        let claim_crash_strikes = task.crash_strikes;
        // The `attempt` this dispatch claimed the row at (issue #1459): the
        // second claim epoch. `claim_task` bumps `attempt` on every claim.
        // It also catches a re-claim that `crash_strikes` alone would miss.
        // `poison_pill::requeue_stuck_task` deliberately leaves `crash_strikes`
        // untouched, since being stuck is not a crash, so it needs its own
        // discriminator. See `reset_timed_out_workflow_task`'s doc comment.
        let claim_attempt = task.attempt;
        // With `attempt`, it names this claim for the lease keeper (issue
        // #1813). See `ClaimKey`.
        let claim_started_at = task.started_at;
        let worker_id = self.config.worker_id.clone();
        let build_id = self.config.build_id.clone();
        let cancellation_grace_period = self.config.cancellation_grace_period;
        let sticky_timeout = self.config.sticky_timeout;
        let max_local_activity_start_to_close = self.config.max_local_activity_start_to_close;
        let workflow_cache = Arc::clone(&self.workflow_cache);

        // Workflow-task timeout (issue #494): only apply to workflow tasks.
        let workflow_task_timeout = match kind {
            ClaimedTaskKind::Workflow => effective_workflow_task_timeout(
                self.config.workflow_task_timeout,
                self.config.max_local_activity_start_to_close,
            ),
            ClaimedTaskKind::Activity => Duration::ZERO,
        };
        let poison_pill_threshold = self.config.poison_pill_threshold;
        let timeout_strikes = Arc::clone(&self.workflow_task_timeout_strikes);
        // Issue #782: contained-handler-panic retry budget + strike map.
        let panic_strikes = Arc::clone(&self.workflow_panic_strikes);
        let deadlock_strikes = Arc::clone(&self.workflow_deadlock_strikes);
        let workflow_panic_max_attempts = self.config.workflow_panic_max_attempts;
        // Issue #804: the redelivery budget plus the liveness window for the
        // fleet lookup. Derived here rather than threaded from
        // `spawn_monitoring_tasks` because the poll loop and the monitors are
        // independent spawn paths.
        //
        // Deliberately `capability_miss_fleet_stale_secs`, NOT the bare
        // `worker_stale_secs` the poison-pill reclaimer and broken-session
        // scanner use. Those judge rows with a window they chose. This judges
        // *peers* by a cadence they did not choose. Without
        // the floor a fast-heartbeating claimant drops a live peer on the
        // default cadence and terminally fails an execution it could have run.
        let capability_miss_policy = CapabilityMissPolicy {
            max_redeliveries: self.config.capability_miss_max_redeliveries,
            worker_stale_secs: capability_miss_fleet_stale_secs(
                self.config.worker_heartbeat_interval,
            ),
        };
        let exec_id_for_timeout = task.workflow_exec_id;
        let telemetry = Arc::clone(&self.registry);
        let decision_owner = Arc::clone(&self.decision_owner);
        let task_outcomes = Arc::clone(&self.task_outcomes);

        // Monotonic instant at which this worker received the claimed task,
        // before it takes the local concurrency permit. The schedule-to-start
        // sample adds two parts. One is the DB-clock queue wait (claim time −
        // eligibility, both Postgres timestamps). The other is this
        // host-monotonic local wait (`dispatched_at.elapsed()` = permit wait +
        // setup). So a host/Postgres clock skew never leaks into the sample
        // (issue #501).
        let dispatched_at = std::time::Instant::now();

        // The task body is bound rather than spawned directly, so it can run
        // inside a dispatch buffering scope (issue #1312).
        let drain_cancel = self.drain_cancel.clone();
        let unstarted = UnstartedClaim::of(&task, &self.registry, &self.dispatched.live);
        let quiet_wake = Arc::new(AtomicBool::new(false));
        let eager = match born_started {
            Some(born) => EagerRole::Started(born),
            None if matches!(kind, ClaimedTaskKind::Workflow) => {
                self.eager_decision(&task, &pool, shard, &quiet_wake)
            }
            None => EagerRole::None,
        };
        let task_body = async move {
            chaos_point!(WORKER_DISPATCH_BEFORE_START);
            // Acquire semaphore permit — blocks if at concurrency limit. A
            // poll-path claim already holds one (issue #1787).
            // The release wakes a saturated poll loop (issue #1787).
            let permit = CapacityPermit::new(
                if let Some(permit) = held_permit {
                    permit
                } else {
                    // Shutdown ends the wait (issue #1813).
                    let acquired = tokio::select! {
                        biased;
                        () = shutdown.cancelled() => None,
                        acquired = Arc::clone(&semaphore).acquire_owned() => Some(acquired),
                    };
                    match acquired {
                        Some(Ok(permit)) => permit,
                        Some(Err(_)) => {
                            tracing::error!(task_id = %task_id, "semaphore closed");
                            return;
                        }
                        None => {
                            unstarted.release(&pool).await;
                            return;
                        }
                    }
                },
                &capacity_freed,
            )
            .waking_deciders(decider_wake)
            .waking_leader(leader_wake)
            .unless_quiet(quiet_wake);
            // The permit is held, so the reference no longer needs a
            // reservation against it (issue #1312). The early return above
            // drops it too, so a closed semaphore cannot leak one.
            drop(reservation);
            // A task that has not started when shutdown begins gives its
            // claim back, so a peer runs it at once (issue #1813).
            if shutdown.is_cancelled() && !matches!(eager, EagerRole::Started(_)) {
                unstarted.release(&pool).await;
                return;
            }

            // Feed the adaptive slot tuner's permit-wait signal (issue #548).
            // A lock-free fetch_max so concurrent dispatches never contend;
            // the tuner loop consumes (and resets) this via `swap(0, ..)`
            // once per tick, off this hot path entirely. The signal is the
            // queue wait plus the permit wait (issue #1787).
            if let Some(acc) = &permit_wait_micros {
                let wait = dispatched_at.elapsed() + queue_wait.unwrap_or_default();
                let wait_micros = u64::try_from(wait.as_micros()).unwrap_or(u64::MAX);
                acc.fetch_max(wait_micros, Ordering::Relaxed);
            }

            // schedule-to-start latency is recorded inside `process_workflow_task`
            // / `process_activity_task` at the point the handler genuinely begins
            // — *after* the dispatch-time defer/no-op gates (rate-limit defer,
            // claimed-then-paused re-park). Recording it here, before those gates,
            // would count a rate-limit deferral as a started task and depress the
            // p99 capacity SLI during throttling (issue #501). The sample still
            // captures the local-permit wait above via `dispatched_at`.

            tracing::info!(
                task_id = %task_id,
                task_type = %task_type,
                worker_id = %worker_id,
                "executing task"
            );

            // Issue #1815: an activity failure that the claim release below
            // must settle before it counts.
            let deferred_failure = DeferredActivityFailure::default();

            // Apply per-workflow-task wall-clock budget when configured and
            // this is a workflow task with a non-zero timeout.
            if !workflow_task_timeout.is_zero() && task_type == "workflow" {
                // Issue #783: the absolute instant this dispatch is cut off at.
                // It uses the same `now` that arms the timeout below. It is
                // threaded down, so an inline local activity's reported
                // deadline never outlives the cycle.
                let workflow_task_deadline = jiff::SignedDuration::try_from(workflow_task_timeout)
                    .ok()
                    .and_then(|budget| jiff::Timestamp::now().checked_add(budget).ok());
                // Issue #804: the budget goes to `process_task`, which scopes
                // it to the decision cycle. It is not wrapped around the call.
                // A wrap here would also bound the capability-miss
                // release/escalation that follows the cycle. Take a workflow
                // that returned near its deadline and only then tripped the
                // post-handler preflight. Its blameless cleanup could be
                // cancelled. That would bank a timeout strike it did not earn.
                // At `poison_pill_threshold`, it would terminally fail an
                // execution whose body had completed.
                // Issue #2251: one decision scope covers the cycle and the
                // terminal writes that follow it in `process_task`. A fenced
                // quarantine unloads the partition from this cache.
                #[cfg(feature = "db")]
                let quarantine_cache = Arc::clone(&workflow_cache);
                let outcome = Box::pin(crate::decision_owner::scope_decision_for(
                    Arc::clone(&decision_owner),
                    process_task(
                        &pool,
                        Arc::clone(&registry),
                        task,
                        &worker_id,
                        &build_id,
                        cancellation_grace_period,
                        sticky_timeout,
                        max_local_activity_start_to_close,
                        workflow_cache,
                        dispatched_at,
                        max_concurrent_sessions,
                        &session_slots_in_use,
                        &shutdown,
                        Arc::clone(&panic_strikes),
                        workflow_panic_max_attempts,
                        Arc::clone(&deadlock_strikes),
                        workflow_task_deadline,
                        capability_miss_policy,
                        Some(workflow_task_timeout),
                        &task_outcomes,
                        &deferred_failure,
                        &pool_labels,
                        &drain_cancel,
                        owner_shard,
                        eager,
                    ),
                ))
                .await;
                // Issue #1815: a success counts now. A failure counts after
                // its claim-fenced recovery, below.
                if workflow_task_failed(&outcome) == Some(false) {
                    task_outcomes.record(false, dispatched_at.elapsed());
                }
                match outcome {
                    Ok(TaskDispatchOutcome::Completed) => {
                        // Success: clear the consecutive-timeout counter for
                        // this execution so a later transient timeout does not
                        // inherit previous strikes.
                        if let Some(exec_id) = exec_id_for_timeout {
                            timeout_strikes
                                .lock()
                                .unwrap_or_else(std::sync::PoisonError::into_inner)
                                .remove(&exec_id);
                        }
                    }
                    Ok(
                        TaskDispatchOutcome::RequeuedAfterFailure
                        | TaskDispatchOutcome::FailedTerminally,
                    ) => {
                        // Issue #1815: a deadlock or a contained panic failed
                        // the task, and the cycle already re-pended it or
                        // failed the run. It is not a timeout, so the timeout
                        // strike clears, as for a clean error.
                        if let Some(exec_id) = exec_id_for_timeout {
                            timeout_strikes
                                .lock()
                                .unwrap_or_else(std::sync::PoisonError::into_inner)
                                .remove(&exec_id);
                        }
                        record_failed_task(
                            &task_outcomes,
                            ClaimRecovery::Applied,
                            dispatched_at.elapsed(),
                        );
                    }
                    Ok(
                        TaskDispatchOutcome::ClaimLostAfterFailure | TaskDispatchOutcome::Fenced,
                    ) => {
                        // Issue #1815: the failed task's re-pend found a peer
                        // owns the claim, so the window skips it. It is not a
                        // timeout, so the timeout strike still clears. A
                        // fenced decision takes this arm too (issue #2251).
                        // It is not a timeout either.
                        if let Some(exec_id) = exec_id_for_timeout {
                            timeout_strikes
                                .lock()
                                .unwrap_or_else(std::sync::PoisonError::into_inner)
                                .remove(&exec_id);
                        }
                    }
                    Ok(TaskDispatchOutcome::Released {
                        clears_timeout_strike,
                    }) => {
                        // Issue #804: whether a capability-miss release may
                        // clear the strike map depends on where the miss was
                        // detected (see `CapabilityMissPhase`).
                        //
                        // Pre-/mid-handler: do NOT clear. This dispatch is not
                        // evidence that the workflow body stopped hanging. A
                        // clear here would let an incapable worker reset a
                        // genuinely hung execution's consecutive-timeout
                        // streak on each claim of the row. A mixed fleet would
                        // then never reach `poison_pill_threshold`. A blameless
                        // third party would silently defeat issue #494's
                        // protection.
                        //
                        // Post-handler: DO clear. The body returned its
                        // commands inside its deadline. Only persisting them
                        // found an unregistered type. So this dispatch is
                        // genuine evidence of health. Withholding it would let
                        // a healthy workflow bank strikes it did not earn.
                        if clears_timeout_strike && let Some(exec_id) = exec_id_for_timeout {
                            timeout_strikes
                                .lock()
                                .unwrap_or_else(std::sync::PoisonError::into_inner)
                                .remove(&exec_id);
                        }
                    }
                    Err(error) => {
                        // Task returned a clean error (not a timeout): clear
                        // the strike counter and log the error normally.
                        if let Some(exec_id) = exec_id_for_timeout {
                            timeout_strikes
                                .lock()
                                .unwrap_or_else(std::sync::PoisonError::into_inner)
                                .remove(&exec_id);
                        }
                        tracing::error!(
                            task_id = %task_id,
                            task_type = %task_type,
                            worker_id = %worker_id,
                            error = %error,
                            "task execution failed"
                        );
                        // Release the claim so the row stays retryable (issue
                        // #1459). A workflow task that returns an error here
                        // keeps its claim: `state` is `RUNNING` and `worker_id`
                        // is this worker. Nothing recovers that row. The
                        // in-process timeout above cannot fire, because
                        // `process_task` already returned. The orphan reclaimer
                        // skips a task that a live worker owns. So the execution
                        // wedges until this worker stops.
                        //
                        // The dominant error here is a Postgres deadlock. The
                        // parent's decision cycle and a child's terminal write
                        // contend under load. Postgres aborts one side so the
                        // other proceeds, and the aborted side must retry. An
                        // aborted transaction wrote nothing, so a retry replays
                        // the same cycle from the same history.
                        //
                        // Measured with issue #1459's recipe: four copies pinned
                        // to two CPUs, rounds alternating between builds.
                        // Without this release, 7 of 16 runs wedge. With it, 0
                        // of 16 wedge.
                        //
                        // The reset is guarded on `state = 'RUNNING' AND
                        // worker_id = <self>`, so it never disturbs a row that a
                        // reclaim or a new owner already took. The slot is
                        // dropped first, as the timeout arm does, so recovery
                        // I/O holds no concurrency permit.
                        #[cfg(feature = "db")]
                        let recovery = if task_type == "workflow" {
                            drop(permit);
                            reset_failed_workflow_task(
                                &pool,
                                task_id,
                                &worker_id,
                                claim_crash_strikes,
                                claim_attempt,
                            )
                            .await
                        } else {
                            ClaimRecovery::Applied
                        };
                        #[cfg(not(feature = "db"))]
                        let recovery = ClaimRecovery::Applied;
                        record_failed_task(&task_outcomes, recovery, dispatched_at.elapsed());
                    }
                    Ok(TaskDispatchOutcome::BodyTimedOut) => {
                        // Release the concurrency slot immediately so other
                        // tasks can be dispatched during the recovery I/O
                        // (metric DB lookup + reset/quarantine). The decision
                        // cycle was already cancelled inside `process_task`,
                        // but `permit` lives in this outer scope and would
                        // otherwise be held until the recovery awaits complete.
                        drop(permit);
                        let timeout_secs = workflow_task_timeout.as_secs();
                        let new_strikes = exec_id_for_timeout.map_or(1, |exec_id| {
                            let mut guard = timeout_strikes
                                .lock()
                                .unwrap_or_else(std::sync::PoisonError::into_inner);
                            let count = guard.entry(exec_id).or_insert(0);
                            *count += 1;
                            let result = *count;
                            drop(guard);
                            result
                        });

                        // Emit metric tagged by workflow+queue. The workflow
                        // name comes from a best-effort DB lookup. On failure,
                        // the metric still goes out with "unknown" rather than
                        // being dropped.
                        #[cfg(feature = "db")]
                        let (workflow_name_str, queue_name_str) = {
                            workflow_task_timeout_metric_names(&pool, exec_id_for_timeout).await
                        };
                        #[cfg(not(feature = "db"))]
                        let (workflow_name_str, queue_name_str) =
                            ("unknown".to_string(), "default".to_string());

                        telemetry
                            .telemetry()
                            .metrics
                            .record_workflow_task_timeout(&workflow_name_str, &queue_name_str);

                        tracing::warn!(
                            task_id = %task_id,
                            exec_id = ?exec_id_for_timeout,
                            strikes = new_strikes,
                            threshold = poison_pill_threshold,
                            timeout_secs = timeout_secs,
                            workflow = %workflow_name_str,
                            queue = %queue_name_str,
                            "workflow task timed out; concurrency slot reclaimed"
                        );

                        let decision = crate::workflow_task_timeout::on_timeout(
                            new_strikes,
                            poison_pill_threshold,
                        );

                        #[cfg(feature = "db")]
                        let recovery = match decision {
                            crate::poison_pill::ReclaimAction::Quarantine => {
                                // Clear the in-process counter before the
                                // async DB call so a concurrent reclaim
                                // does not double-quarantine.
                                if let Some(exec_id) = exec_id_for_timeout {
                                    begin_quarantine_strikes(
                                        &mut timeout_strikes
                                            .lock()
                                            .unwrap_or_else(std::sync::PoisonError::into_inner),
                                        exec_id,
                                    );
                                }
                                // Issue #2251: the terminal write fences the
                                // run's tenure.
                                let owned = Arc::clone(&decision_owner);
                                let recovery = quarantine_workflow_task_timeout_owned(
                                    &pool,
                                    task_id,
                                    exec_id_for_timeout,
                                    &worker_id,
                                    claim_attempt,
                                    &build_id,
                                    new_strikes,
                                    timeout_secs,
                                    &workflow_name_str,
                                    &queue_name_str,
                                    &*telemetry.telemetry().metrics,
                                    // Same registry this dispatch replays with:
                                    // `telemetry` is the Arc<HandlerRegistry>
                                    // captured above (issue #1243).
                                    telemetry.payload_codecs(),
                                    &owned,
                                    owner_shard,
                                    &quarantine_cache,
                                )
                                .await;
                                // No commit: put the strikes back so the next
                                // timeout quarantines at once, unless a newer
                                // dispatch touched them (issue #1788).
                                if let Some(exec_id) = exec_id_for_timeout {
                                    settle_quarantine_strikes(
                                        &mut timeout_strikes
                                            .lock()
                                            .unwrap_or_else(std::sync::PoisonError::into_inner),
                                        exec_id,
                                        recovery == ClaimRecovery::Applied,
                                        new_strikes,
                                    );
                                }
                                recovery
                            }
                            crate::poison_pill::ReclaimAction::Requeue => {
                                // Reset the task to PENDING so any worker can
                                // re-claim it on the next poll, without waiting
                                // for the orphan-reclaim staleness window.
                                reset_timed_out_workflow_task(
                                    &pool,
                                    task_id,
                                    &worker_id,
                                    claim_crash_strikes,
                                    claim_attempt,
                                )
                                .await
                            }
                        };
                        #[cfg(not(feature = "db"))]
                        let recovery = {
                            let _ = decision;
                            ClaimRecovery::Applied
                        };
                        record_failed_task(&task_outcomes, recovery, dispatched_at.elapsed());
                    }
                }
            } else {
                // No timeout configured, or not a workflow task: run unbounded.
                // Issue #2251: the decision scope, as on the timed arm.
                let outcome = Box::pin(crate::decision_owner::scope_decision_for(
                    Arc::clone(&decision_owner),
                    process_task(
                        &pool,
                        registry,
                        task,
                        &worker_id,
                        &build_id,
                        cancellation_grace_period,
                        sticky_timeout,
                        max_local_activity_start_to_close,
                        workflow_cache,
                        dispatched_at,
                        max_concurrent_sessions,
                        &session_slots_in_use,
                        &shutdown,
                        panic_strikes,
                        workflow_panic_max_attempts,
                        deadlock_strikes,
                        // No enclosing workflow-task budget on this arm, so the
                        // local per-attempt budget is the only clock (issue #783).
                        None,
                        capability_miss_policy,
                        // Same reason: this arm is the "no timeout configured, or
                        // not a workflow task" path, which was never wrapped.
                        None,
                        &task_outcomes,
                        &deferred_failure,
                        &pool_labels,
                        &drain_cancel,
                        owner_shard,
                        eager,
                    ),
                ))
                .await;
                // An activity records its own attempt in `process_activity_task`.
                // Issue #1815: a workflow success counts now. A workflow
                // failure counts after its claim-fenced recovery, below.
                let workflow_failed = if task_type == "workflow" {
                    workflow_task_failed(&outcome)
                } else {
                    None
                };
                if workflow_failed == Some(false) {
                    task_outcomes.record(false, dispatched_at.elapsed());
                }
                // Issue #1815: a re-pended or terminal failure already wrote
                // its outcome.
                if matches!(
                    outcome,
                    Ok(TaskDispatchOutcome::RequeuedAfterFailure
                        | TaskDispatchOutcome::FailedTerminally)
                ) {
                    record_failed_task(
                        &task_outcomes,
                        ClaimRecovery::Applied,
                        dispatched_at.elapsed(),
                    );
                }
                if let Err(error) = outcome {
                    tracing::error!(
                        task_id = %task_id,
                        task_type = %task_type,
                        worker_id = %worker_id,
                        error = %error,
                        "task execution failed"
                    );
                    // Release the claim here too (issue #1459, PR #1497).
                    // This arm runs when the task is not a workflow
                    // task. It also runs when `with_workflow_task_timeout` is
                    // `Duration::ZERO`. The builder documents that value as a
                    // supported way to disable the wall-clock guard. A workflow
                    // task on that path meets the same abandoned claim, so the
                    // recovery cannot live only in the timed arm.
                    //
                    // An activity task usually needs nothing here. Its
                    // `heartbeat_timeout` and `start_to_close` columns give the
                    // server-side scan in `timeout::find_timed_out_tasks` a
                    // deadline to find it by. A workflow task has no such
                    // column, which is why its claim strands. An activity with
                    // all deadlines unset strands too after a pool acquire
                    // timeout (issue #1788). See `releases_claim_after_error`.
                    #[cfg(feature = "db")]
                    let recovery = if task_type == "workflow" {
                        drop(permit);
                        reset_failed_workflow_task(
                            &pool,
                            task_id,
                            &worker_id,
                            claim_crash_strikes,
                            claim_attempt,
                        )
                        .await
                    } else if releases_claim_after_error(&task_type, &error) {
                        drop(permit);
                        reset_timed_out_workflow_task(
                            &pool,
                            task_id,
                            &worker_id,
                            claim_crash_strikes,
                            claim_attempt,
                        )
                        .await
                    } else {
                        ClaimRecovery::Applied
                    };
                    #[cfg(not(feature = "db"))]
                    let recovery = ClaimRecovery::Applied;
                    // An activity defers only an error that the release above
                    // handles. See `releases_activity_claim`.
                    if workflow_failed == Some(true) || deferred_failure.take() {
                        record_failed_task(&task_outcomes, recovery, dispatched_at.elapsed());
                    }
                }
            }
        };
        // Every publish from this task body uses this worker's bound channel,
        // not the live slot (issue #1431). Another runtime can replace the
        // slot after this worker starts. A task that a dispatch batch claimed
        // holds a hint for its own row until the batch ack. See
        // [`DISPATCH_HINT_ACK_WAIT`].
        let bound_channel = match (self.bound_channel(), acked) {
            (Some(inner), Some(acked)) => Some(Arc::new(AckGatedChannel {
                inner,
                own_row: task_id,
                acked,
            })
                as Arc<dyn crate::dispatch::TaskDispatch>),
            (channel, _) => channel,
        };
        let live = LiveClaim::new(
            &self.dispatched.live,
            claim_started_at.map(|started_at| (task_id, claim_attempt, started_at)),
            &self.shutdown,
        );
        // The tracker keeps the body's handle for the drain (issue #1813).
        self.dispatched.tracker.spawn(async move {
            let _live = live;
            // Every hint this task raises waits in the scope until the
            // transaction that raised it commits and a flush point publishes
            // it. This is the catch-all for a hint no flush point reached.
            // A hint left by a rolled-back transaction names a row that is not
            // `PENDING`. A reader probes such a row and acks the reference.
            // The settle points on the two activity-finalize transactions drop
            // those hints before they get this far.
            //
            // A deployment with no channel runs the body directly. The scope
            // would allocate a buffer and one boxed future per task for hints
            // that no hook ever raises, so the Postgres-only path skips it.
            if bound_channel.is_some() || crate::dispatch::is_installed() {
                Box::pin(crate::dispatch::with_bound_channel(bound_channel, async {
                    let ((), hints) = Box::pin(crate::dispatch::buffered(task_body)).await;
                    crate::dispatch::publish_now(hints).await;
                }))
                .await;
            } else {
                task_body.await;
            }
        });
    }
}

/// Whether this dispatch gives its queue wait to the slot tuner. It takes
/// the refusal flag of its kind when it does.
///
/// A born-started activity never waited in the queue. If it took the flag,
/// the wait of the backlog behind it would be lost, and the pool would not
/// grow.
fn takes_refusal(born_started: bool, gate_refused: &AtomicBool) -> bool {
    !born_started && AtomicBool::swap(gate_refused, false, Ordering::Relaxed)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn an_eager_start_leaves_the_backlog_signal_to_the_next_claimed_row() {
        let refused = AtomicBool::new(true);
        assert!(!takes_refusal(true, &refused), "it gives no sample");
        assert!(takes_refusal(false, &refused), "the claimed row gives it");
        assert!(!takes_refusal(false, &refused), "once for each refusal");
    }
}
