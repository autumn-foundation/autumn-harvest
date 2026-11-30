//! One dispatch iteration: lease reads, reference claims and reconciliation.

use super::config::DbPool;
use super::dispatch_loop::{
    DispatchLoopState, DispatchReservation, dispatch_batch_timeout, dispatch_call,
    dispatch_call_with_timeout, dispatch_maintenance_timeout, dispatch_read_block,
    dispatch_read_size, dispatch_read_timeout, dispatch_reconcile_publish_timeout,
};
use super::poll::{
    ClaimedReference, DISPATCH_REFUSED_WAIT, LoopLean, ReferenceDisposition, ReferenceOutcome,
    RefusedPools, dispatch_kind_admitted, dispatch_kind_within_share, next_reconcile_cursor,
    reference_outcome,
};
use super::runtime::Worker;
use super::shard_metrics::{acquire_shard_conn, shard_acquire_bound, shard_metric_label};
use crate::error::HarvestError;
use crate::queue;
use std::collections::HashSet;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;
impl Worker {
    /// Run one dispatch-channel iteration (issue #1312).
    ///
    /// Reads up to the free concurrency in references. Claims each named row
    /// with the full claim predicate. Acks or releases the reference by the
    /// outcome table in [`reference_outcome`]. Maintenance and the reconcile
    /// sweep run on their own intervals from here.
    ///
    /// Returns how many tasks were dispatched (issue #1429).
    /// A batched read can claim more than one lease in a single call. A
    /// caller that counts dispatches needs the real total, not a bool.
    ///
    /// On a channel error it enters degraded mode. The worker then drains
    /// through [`Self::drain_postgres`] until the cooldown elapses. Availability
    /// equals the Postgres path while the channel is unreachable.
    ///
    /// `shard_count` follows [`dispatch_read_block`] and [`dispatch_read_size`]
    /// (issue #1429). More than one bounds the channel read's
    /// block duration and its size. That keeps a caller round-robining
    /// several shards from parking behind one idle shard's full
    /// `poll_interval`. It also stops one busy shard from claiming every
    /// sibling's fair share of free permits. `1` (single shard) leaves both
    /// unbounded, byte-for-byte the pre-#1429 behaviour.
    ///
    /// `shard_count` also bounds `maintain` and the reconcile sweep's
    /// publish through [`dispatch_maintenance_timeout`] (issue #1429
    /// follow-up). The read bound alone left this turn's
    /// other two channel calls under the flat, single-shard-sized
    /// [`DISPATCH_CALL_TIMEOUT`]. One stalled shard's maintenance or
    /// reconcile call could then still park every sibling shard's turn
    /// behind it, for up to five seconds.
    pub(super) async fn run_dispatch_iteration(
        &self,
        pool: &DbPool,
        shard: Option<crate::types::ShardId>,
        installed: &crate::dispatch::InstalledDispatch,
        state: &mut DispatchLoopState,
        shard_count: usize,
    ) -> u32 {
        let settings = &installed.settings;
        let block_for = dispatch_read_block(shard_count, settings.poll_interval);

        // Degraded mode (issue #1312). The channel failed recently, so this
        // iteration does not touch it. A channel call that fails costs the poll
        // interval plus the call timeout, and one claim per such call is far
        // below the Postgres rate. The cooldown expires on its own, and the
        // next iteration probes the channel again.
        if state.degraded.is_degraded() {
            return self
                .drain_postgres(pool, shard, shard_count, &mut state.lean)
                .await;
        }

        // A maintenance success does not clear the degraded window. Only a
        // successful reference read does. See
        // [`DispatchDegradation::record_read_success`].
        if DispatchLoopState::due(&mut state.maintained, settings.poll_interval)
            && let Err(error) = dispatch_call_with_timeout(
                installed.channel.maintain(&self.config.queues),
                "maintenance",
                dispatch_maintenance_timeout(shard_count),
            )
            .await
        {
            self.enter_degraded(state, &error, "dispatch maintenance failed", settings);
            return self
                .drain_postgres(pool, shard, shard_count, &mut state.lean)
                .await;
        }

        if DispatchLoopState::due(&mut state.reconciled, settings.reconcile_interval)
            && !self
                .run_dispatch_reconcile(pool, installed, state, shard_count)
                .await
        {
            return self
                .drain_postgres(pool, shard, shard_count, &mut state.lean)
                .await;
        }

        // One read sized to a fair share of the free permits of each pool
        // (issue #1429). So the worker never holds more references than it
        // can start, and one shard cannot claim every sibling's share in a
        // multi-shard round-robin. The semaphores gate execution, not
        // claiming, so this is a bound and not a guarantee.
        let Some(want) = dispatch_read_size(
            self.workflow_semaphore.available_permits(),
            self.activity_semaphore.available_permits(),
            shard_count,
        ) else {
            // Both pools are full. A reference read now would sit in this
            // worker's hands until a permit frees, which keeps it from a peer
            // that has one. Wait for a permit to free, capped at one poll
            // interval (issue #1429). A bare sleep here held every claim on
            // this worker idle for the whole interval. That happened even
            // when a running task finished and freed a permit a moment
            // later. Acquiring and immediately dropping a permit only
            // detects that one is free. It never withholds it from a peer
            // or from this same call's own `dispatch_kind_admitted` check on
            // the next iteration.
            tokio::select! {
                () = self.shutdown.cancelled() => {}
                () = tokio::time::sleep(self.config.poll_interval) => {}
                Ok(permit) = self.workflow_semaphore.acquire() => { drop(permit); }
                Ok(permit) = self.activity_semaphore.acquire() => { drop(permit); }
            }
            return 0;
        };

        // The read blocks for `block_for` (contract C4 for a single shard;
        // capped by `dispatch_read_block` when round-robining several). Its
        // cap is that wait plus a call timeout scaled by queue count
        // (issue #1429), same as
        // [`dispatch_batch_timeout`]/[`dispatch_call_with_timeout`].
        // A channel read across many queues does at least one round trip
        // per queue before its own blocking phase even starts. See
        // `read_across_queues`'s doc comment. A flat call timeout sized
        // for one round trip can then fire before that pass alone
        // finishes. The Redis channel can also finish a lap after its
        // deadline, heal a missing group and requeue a surplus. The channel
        // reports its own worst-case round trips, so the cap covers them. See
        // [`dispatch_read_timeout`]. `tokio::time::timeout`
        // drops the whole future on expiry. An entry the read had already
        // claimed from an earlier queue then never reaches the channel's
        // own requeue-on-drop path. It sits pending until visibility
        // recovery, not just delayed. The shutdown arm gives a stopping
        // worker its exit without waiting out the read.
        let read_timeout = dispatch_read_timeout(
            block_for,
            installed.channel.next_round_trips(self.config.queues.len()),
        );
        let read = tokio::select! {
            () = self.shutdown.cancelled() => return 0,
            result = tokio::time::timeout(
                read_timeout,
                installed.channel.next(
                    &self.config.queues,
                    &self.config.worker_id,
                    want,
                    block_for,
                ),
            ) => result,
        };

        let leases = match read {
            Ok(Ok(leases)) => {
                state.degraded.record_read_success();
                leases
            }
            Ok(Err(error)) => {
                self.enter_degraded(state, &error, "dispatch read failed", settings);
                return self
                    .drain_postgres(pool, shard, shard_count, &mut state.lean)
                    .await;
            }
            Err(_) => {
                let error = HarvestError::Dispatch(format!(
                    "dispatch read did not answer within {read_timeout:?}"
                ));
                self.enter_degraded(state, &error, "dispatch read timed out", settings);
                return self
                    .drain_postgres(pool, shard, shard_count, &mut state.lean)
                    .await;
            }
        };

        self.dispatch_leases(pool, shard, installed, state, leases, shard_count)
            .await
    }

    /// Claim and dispatch each lease from one dispatch-channel read.
    ///
    /// Returns how many were actually dispatched (issue #1429; extracted
    /// from [`Self::run_dispatch_iteration`] to keep that function's line
    /// count under clippy's `too_many_lines` threshold).
    pub(super) async fn dispatch_leases(
        &self,
        pool: &DbPool,
        shard: Option<crate::types::ShardId>,
        installed: &crate::dispatch::InstalledDispatch,
        state: &mut DispatchLoopState,
        leases: Vec<crate::dispatch::DispatchLease>,
        shard_count: usize,
    ) -> u32 {
        let mut dispatched = 0u32;
        // Leases this iteration gives straight back with no claim attempt
        // (shutdown, or no free permit for the pool a reference needs). None
        // of these was ever claimed, so batching their disposal costs only a
        // little latency on an already-released reference, never a lost or
        // duplicated one. One `release_many` call replaces one `release` call
        // per such lease (issue #1429).
        let mut to_release: Vec<(crate::dispatch::DispatchLease, Duration)> = Vec::new();
        // Leases `consume_reference` claimed and dispatched, or found already
        // terminal. One `ack_many` call replaces one `ack` call per such
        // lease (issue #1429). A normal batch used to pay up to
        // `DISPATCH_READ_MAX` separate acknowledgement round trips, despite
        // `ack_many` already existing on the trait.
        let mut to_ack: Vec<crate::dispatch::DispatchLease> = Vec::new();
        // Opens after the batch ack. A task of this batch holds a hint for
        // its own row until then. See [`DISPATCH_HINT_ACK_WAIT`].
        let (acked_tx, acked_rx) = tokio::sync::watch::channel(false);
        // Each kind's fair share of this batch, snapshotted once per shard's
        // turn. See [`dispatch_kind_within_share`] for why the read-size
        // share is not enough on its own (issue #1429).
        let divisor = shard_count.max(1);
        let share_workflow =
            Self::free_permits(&self.workflow_semaphore, &self.dispatch_reserved_workflow)
                .div_ceil(divisor);
        let share_activity =
            Self::free_permits(&self.activity_semaphore, &self.dispatch_reserved_activity)
                .div_ceil(divisor);
        let mut claimed_workflow = 0usize;
        let mut claimed_activity = 0usize;
        let mut refused = RefusedPools::default();
        let mut leases = leases.into_iter();
        while let Some(lease) = leases.next() {
            if self.shutdown.is_cancelled() {
                // Give every remaining reference straight back so a peer
                // serves them now.
                to_release.push((lease, Duration::ZERO));
                to_release.extend(leases.map(|lease| (lease, Duration::ZERO)));
                break;
            }
            if !dispatch_kind_within_share(
                lease.kind,
                claimed_workflow,
                share_workflow,
                claimed_activity,
                share_activity,
            ) || !dispatch_kind_admitted(
                lease.kind,
                Self::free_permits(&self.workflow_semaphore, &self.dispatch_reserved_workflow),
                Self::free_permits(&self.activity_semaphore, &self.dispatch_reserved_activity),
            ) {
                // No permit for this pool, or this shard's own share of it is
                // already spent this batch. Give the reference straight
                // back, so a peer with capacity reads it on its next poll.
                refused.note(lease.kind);
                to_release.push((lease, Duration::ZERO));
                continue;
            }
            // The reservation is taken before the claim and lives until the
            // spawned task holds its permit. See [`DispatchReservation`].
            let kind = lease.kind;
            let reservation = match kind {
                Some(crate::dispatch::DispatchKind::Workflow) => {
                    Some(DispatchReservation::new(&self.dispatch_reserved_workflow))
                }
                Some(crate::dispatch::DispatchKind::Activity) => {
                    Some(DispatchReservation::new(&self.dispatch_reserved_activity))
                }
                None => None,
            };
            match self
                .consume_reference(pool, shard, installed, lease, reservation, shard_count)
                .await
            {
                ReferenceDisposition::Dispatched(lease, claimed) => {
                    self.dispatch_task(
                        claimed.task,
                        pool,
                        shard,
                        claimed.reservation,
                        None,
                        Some(acked_rx.clone()),
                    );
                    dispatched += 1;
                    // Only a reference this shard actually dispatched spends
                    // its share of the pool (issue #1429). A
                    // stale, gated, or otherwise unclaimable reference used
                    // to spend it too, before `consume_reference` ever ran.
                    // That could exhaust the share on references this shard
                    // never ran. Every later claimable lease of the same
                    // kind in this batch would then go back to
                    // `to_release`, even with ready capacity left.
                    match kind {
                        Some(crate::dispatch::DispatchKind::Workflow) => claimed_workflow += 1,
                        Some(crate::dispatch::DispatchKind::Activity) => claimed_activity += 1,
                        None => {}
                    }
                    to_ack.push(lease);
                }
                ReferenceDisposition::AlreadyTerminal(lease) => to_ack.push(lease),
                ReferenceDisposition::Retry(lease, delay) => to_release.push((lease, delay)),
                ReferenceDisposition::Handled => {}
            }
        }
        self.settle_leases(state, installed, &to_ack, &to_release, &acked_tx)
            .await;
        // A multi-shard turn that dispatched nothing returns to its round,
        // and the round waits when every shard is idle. A wait here would
        // delay the turn of a busy shard.
        if dispatched == 0 && shard_count == 1 {
            let wait = installed.settings.poll_interval.min(DISPATCH_REFUSED_WAIT);
            self.wait_for_refused_permit(refused, wait).await;
        }
        dispatched
    }

    /// Wait until a pool that refused a reference of one batch frees a
    /// permit (issue #1429). `wait` caps the wait.
    ///
    /// The batch gives such a reference straight back, so a peer with a
    /// permit can read it. The other pool can still have free permits, so
    /// the next read still runs. Without this wait, the reader read the same
    /// reference again at once and gave it back again. That loop made
    /// thousands of channel calls per second. A channel call that completes
    /// without a yield then starved the tasks of this worker.
    pub(super) async fn wait_for_refused_permit(&self, refused: RefusedPools, wait: Duration) {
        if !refused.workflow && !refused.activity {
            return;
        }
        // A refused pool can still show a free permit. A claimed task holds
        // it as a reservation until its first poll, or the permit freed
        // after the check. The reader yields, so that task can run, and the
        // next read sees the pool again.
        let shows_permit = (refused.workflow && self.workflow_semaphore.available_permits() > 0)
            || (refused.activity && self.activity_semaphore.available_permits() > 0);
        if shows_permit {
            tokio::task::yield_now().await;
            return;
        }
        tokio::select! {
            () = self.shutdown.cancelled() => {}
            () = tokio::time::sleep(wait) => {}
            Ok(permit) = self.workflow_semaphore.acquire(), if refused.workflow => drop(permit),
            Ok(permit) = self.activity_semaphore.acquire(), if refused.activity => drop(permit),
        }
    }

    /// Settle one batch of [`Self::dispatch_leases`] in one `ack_many` and one
    /// `release_many` call (issue #1429). The ack opens `acked` for the tasks
    /// of the batch. See [`DISPATCH_HINT_ACK_WAIT`].
    async fn settle_leases(
        &self,
        state: &mut DispatchLoopState,
        installed: &crate::dispatch::InstalledDispatch,
        to_ack: &[crate::dispatch::DispatchLease],
        to_release: &[(crate::dispatch::DispatchLease, Duration)],
        acked: &tokio::sync::watch::Sender<bool>,
    ) {
        // A failed batched call is still self-healing. A stuck ack costs one
        // redelivery; a stuck release costs one visibility-timeout wait. So
        // neither error changes what this call returns. But swallowing it
        // silently, with no log at all, was strictly worse than the
        // per-lease path it replaced (issue #1429). An ACL
        // may permit reads but deny writes, or one queue's key may carry
        // the wrong type. Either would then stay invisible until an
        // operator noticed the redelivery rate. `log_dispatch_error`
        // restores that visibility,
        // throttled the same way a read/maintain/reconcile failure already
        // is.
        if !to_ack.is_empty() {
            let queues: HashSet<&str> = to_ack.iter().map(|l| l.queue_name.as_str()).collect();
            // Two round trips per queue for the pipelined path
            // (`ack_many_inner`'s XACK/XDEL pipeline, then its separate
            // marker-cleanup script). Or one round trip per lease for the
            // trait's default fallback (issue #1429 follow-up) —
            // whichever this installed channel actually costs.
            let timeout = dispatch_batch_timeout(queues.len(), 2, to_ack.len());
            if let Err(error) =
                dispatch_call_with_timeout(installed.channel.ack_many(to_ack), "ack", timeout).await
            {
                self.log_dispatch_error(state, &error, "dispatch batched ack failed");
            }
        }
        // A failed ack opens the gate too. Its references come back by
        // redelivery, and the reader acks a row that is not `PENDING`.
        let _ = acked.send(true);
        if !to_release.is_empty() {
            let queues: HashSet<&str> = to_release
                .iter()
                .map(|(lease, _)| lease.queue_name.as_str())
                .collect();
            let timeout = dispatch_batch_timeout(queues.len(), 1, to_release.len());
            if let Err(error) = dispatch_call_with_timeout(
                installed.channel.release_many(to_release),
                "release",
                timeout,
            )
            .await
            {
                self.log_dispatch_error(state, &error, "dispatch batched release failed");
            }
        }
    }

    /// Permits of one pool that no claimed task has reserved yet.
    pub(super) fn free_permits(
        semaphore: &tokio::sync::Semaphore,
        reserved: &Arc<AtomicUsize>,
    ) -> usize {
        // Fully qualified: diesel's blanket `RunQueryDsl::load` is in scope here
        // and shadows the inherent `AtomicUsize::load` through the `Arc` deref.
        semaphore
            .available_permits()
            .saturating_sub(AtomicUsize::load(reserved, Ordering::Relaxed))
    }

    /// Drain the backlog through the Postgres claim path (issue #1312).
    ///
    /// This is the ordinary poll loop, one iteration of it. It claims until
    /// the backlog is empty or no permit is free, then waits one poll
    /// interval. A released permit ends that wait early (issue #1787). A degraded worker
    /// therefore claims at the Postgres rate, not at one row per failed channel
    /// call. A channel call that fails can cost the poll interval plus the call
    /// timeout. One claim per call is a throughput collapse, not a fallback.
    ///
    /// `shard_count` follows [`dispatch_read_block`] (issue #1429).
    /// The closing wait is capped the same way the channel read
    /// is. So one shard's degraded-mode fallback does not park a
    /// multi-shard round-robin behind it for a full `poll_interval`. The
    /// connection wait is bounded too, the same bound `poll_once`'s
    /// sibling branches already use. More than one also caps the drain
    /// loop itself at one claim. Unbounded draining of a large or
    /// continuously-refilled backlog on one degraded shard would otherwise
    /// starve every later shard's turn. That holds for as long as that
    /// backlog kept it busy, which the closing-wait cap alone does not
    /// prevent. `1` (single shard) keeps draining the whole backlog before
    /// its wait, unchanged.
    ///
    /// The closing wait only runs when the loop exits idle, not when a
    /// multi-shard turn exits after its one claim (issue #1429 follow-up).
    /// Waiting after a successful claim capped a
    /// continuously-backlogged shard's throughput at one claim per
    /// `dispatch_read_block`. Its current low multi-shard bound gives
    /// roughly a hundred claims per second per worker, far below the
    /// uncapped rate the pre-multi-shard fallback drained at. Returning
    /// immediately after a claim instead lets the round-robin revisit this
    /// shard on its very next turn, with no artificial pace on real work.
    ///
    /// Returns how many tasks were dispatched.
    pub(super) async fn drain_postgres(
        &self,
        pool: &DbPool,
        shard: Option<crate::types::ShardId>,
        shard_count: usize,
        lean: &mut LoopLean,
    ) -> u32 {
        let mut dispatched = 0u32;
        let mut idle = false;
        while !self.shutdown.is_cancelled() {
            let claimed = self
                .poll_once(
                    pool,
                    shard_acquire_bound(shard_count > 1, self.config.poll_interval),
                    shard,
                    Some(&mut *lean),
                )
                .await;
            if claimed == 0 {
                idle = true;
                break;
            }
            dispatched += claimed;
            if shard_count > 1 {
                break;
            }
        }
        // The wait only paces an idle poll (issue #1429 review). A
        // multi-shard turn that just claimed a row returns immediately
        // instead. The round-robin can then rotate to the next shard,
        // rather than sitting out `dispatch_read_block` with backlog
        // still waiting. Single-shard mode only ever exits this loop
        // idle, so it always waits, unchanged.
        if idle {
            let wait = dispatch_read_block(shard_count, self.config.poll_interval);
            // A full pool also wakes on a released permit (issue #1787). A
            // multi-shard turn waits at most 10 ms here, so it leaves that
            // wake to the idle wait of its round. Here it would clear the
            // flag and take the stored wake of an earlier gated shard.
            let capacity = (shard_count == 1).then(|| self.capacity_wait());
            tokio::select! {
                () = self.shutdown.cancelled() => {}
                () = async {
                    match capacity {
                        Some(capacity) => capacity.woken().await,
                        None => std::future::pending().await,
                    }
                } => {}
                () = self.deferral_due.notified() => {}
                // A multi-shard turn leaves the owner wake to the idle wait
                // of its round, as it does the capacity wake (issue #2253).
                () = async {
                    if shard_count == 1 {
                        self.owner_woken.notified().await;
                    } else {
                        std::future::pending::<()>().await;
                    }
                } => {}
                () = tokio::time::sleep(wait) => {}
            }
        }
        dispatched
    }

    /// Emit [`Metrics::record_shard_dispatched`] once per dispatched task
    /// (issue #1429).
    ///
    /// A batched dispatch-channel read can claim several leases in one
    /// `run_dispatch_iteration` call. Emitting the counter once per call
    /// regardless of the batch size under-reported by up to
    /// `DISPATCH_READ_MAX`. So the per-shard dispatch-rate dashboard no
    /// longer matched the counter's documented meaning. A no-op for `count
    /// == 0`.
    pub(super) fn record_shard_dispatched_many(&self, shard: crate::types::ShardId, count: u32) {
        let label = shard_metric_label(shard);
        for _ in 0..count {
            self.registry
                .telemetry()
                .metrics
                .record_shard_dispatched(label);
        }
    }

    /// Log a channel error and open the degraded-mode cooldown it earns.
    fn enter_degraded(
        &self,
        state: &mut DispatchLoopState,
        error: &HarvestError,
        message: &'static str,
        settings: &crate::dispatch::DispatchSettings,
    ) {
        let cooldown = state.degraded.record_failure(settings.poll_interval);
        if state.may_log_error() {
            tracing::warn!(
                worker_id = %self.config.worker_id,
                error = %error,
                cooldown_ms = cooldown.as_millis(),
                "{message}; claiming through postgres until the cooldown elapses"
            );
        }
    }

    /// Claim the row one reference names, then say what its caller still
    /// owes it.
    ///
    /// Returns the disposition [`Worker::dispatch_leases`] settles.
    ///
    /// `shard_count` follows [`dispatch_read_block`] (issue #1429).
    /// More than one bounds the pool-connection wait, the same
    /// bound `poll_once`'s sibling branches already use. So an exhausted
    /// pool on this shard cannot strand the round-robin's other shards.
    pub(super) async fn consume_reference(
        &self,
        pool: &DbPool,
        shard: Option<crate::types::ShardId>,
        installed: &crate::dispatch::InstalledDispatch,
        lease: crate::dispatch::DispatchLease,
        reservation: Option<DispatchReservation>,
        shard_count: usize,
    ) -> ReferenceDisposition {
        let mut conn = match self
            .acquire_timed(
                pool,
                shard_acquire_bound(shard_count > 1, self.config.poll_interval),
                shard,
            )
            .await
        {
            Ok(conn) => conn,
            Err(error) => {
                tracing::warn!(error = %error, "failed to get connection for a dispatch reference");
                // The pool is unavailable, not the row, so give the reference
                // straight back and let the next iteration try again.
                self.retry_reference(installed, &lease).await;
                return ReferenceDisposition::Handled;
            }
        };

        let circuit_breakers = self.registry.circuit_breakers();
        let exclusions = self.claim_exclusions();
        let claim_started = std::time::Instant::now();
        let claimed = self
            .claim_with_conflict_retry(&mut conn, async |conn| {
                queue::claim_task_by_id_with_owner(
                    conn,
                    lease.task_id,
                    &self.config.queues,
                    &self.config.worker_id,
                    &self.config.build_id,
                    self.config.priority_aging_secs,
                    circuit_breakers.tracked_activity_names(),
                    &exclusions,
                    shard,
                    self.claim_fairness(),
                    self.owned_claim(shard).as_ref(),
                )
                .await
            })
            .await;
        self.record_claim(shard, claim_started, &claimed);

        match claimed {
            Ok(Some(task)) => {
                // The claim has committed and the row is `RUNNING` under this
                // worker. A crash here leaves the reference in the channel's
                // pending list; recovery redelivers it, the row reads
                // `RUNNING`, and the redelivered reference is acked.
                //
                // The pool connection goes back before the caller's batched
                // ack. The ack is a round trip to the channel. Holding a
                // connection across it would keep one connection busy per
                // in-flight reference, for a call the database has no part
                // in (issue #1312 review).
                drop(conn);
                chaos_point!(DISPATCH_AFTER_CLAIM_BEFORE_ACK);
                tracing::debug!(
                    task_id = %task.id,
                    task_type = %task.task_type,
                    queue = %task.queue_name,
                    "claimed task (dispatch)"
                );
                ReferenceDisposition::Dispatched(
                    lease,
                    Box::new(ClaimedReference { task, reservation }),
                )
            }
            Ok(None) => {
                let probe = match queue::dispatch_probe(
                    &mut conn,
                    lease.task_id,
                    &self.config.worker_id,
                )
                .await
                {
                    Ok(probe) => probe,
                    Err(error) => {
                        tracing::warn!(error = %error, task_id = %lease.task_id, "dispatch probe failed");
                        drop(conn);
                        self.retry_reference(installed, &lease).await;
                        return ReferenceDisposition::Handled;
                    }
                };
                // The claim's own exclusions tell whether saturation caused
                // the miss. The slot may have freed since, so a type that is
                // no longer saturated retries after the shortest delay.
                // A cost hold marks its types the same way (autumn#1720).
                let saturated_delay = probe
                    .as_ref()
                    .and_then(|p| p.activity_name.as_deref())
                    .and_then(|name| self.excluded_delay(&exclusions, name));
                let outcome = reference_outcome(
                    probe.as_ref(),
                    lease.redeliveries,
                    jiff::Timestamp::now(),
                    &installed.settings,
                    saturated_delay,
                );
                // Same reason as the claimed arm: disposal is a channel round
                // trip the caller batches, so the connection goes back first.
                drop(conn);
                match outcome {
                    ReferenceOutcome::Ack => ReferenceDisposition::AlreadyTerminal(lease),
                    ReferenceOutcome::Release(delay) => ReferenceDisposition::Retry(lease, delay),
                }
            }
            Err(error) => {
                tracing::error!(error = %error, task_id = %lease.task_id, "failed to claim a dispatched task");
                drop(conn);
                self.retry_reference(installed, &lease).await;
                ReferenceDisposition::Handled
            }
        }
    }

    /// Republish one page of due `PENDING` rows for this worker's queues.
    ///
    /// This sweep is the channel's durability floor. A channel restart, a lost
    /// reference, a dropped hint, or a crash between commit and publish all
    /// converge through it.
    ///
    /// The sweep walks each queue with a keyset cursor rather than re-reading
    /// the top page (issue #1312). The sweep cannot see most claim gates, so a
    /// page of rows every worker rejects looks claimable to it. Re-reading that
    /// page would hide every claimable row below it for as long as the gate
    /// holds. See [`crate::queue::due_dispatch_hints_after_query`].
    ///
    /// Returns `false` when a channel call failed, so the caller can enter
    /// degraded mode. A database failure returns `true`: the database is not
    /// the channel, and the Postgres claim path cannot help with it.
    ///
    /// `shard_count` follows [`dispatch_read_block`] (issue #1429).
    /// More than one bounds the pool-connection wait, the same
    /// bound `poll_once`'s sibling branches already use. So an exhausted
    /// pool on this shard cannot strand the round-robin's other shards.
    async fn run_dispatch_reconcile(
        &self,
        pool: &DbPool,
        installed: &crate::dispatch::InstalledDispatch,
        state: &mut DispatchLoopState,
        shard_count: usize,
    ) -> bool {
        let mut conn = match acquire_shard_conn(
            pool,
            shard_acquire_bound(shard_count > 1, self.config.poll_interval),
        )
        .await
        {
            Ok(conn) => conn,
            Err(error) => {
                tracing::warn!(error = %error, "failed to get connection for the dispatch reconcile sweep");
                return true;
            }
        };

        let batch = installed.settings.reconcile_batch;
        let mut hints = Vec::new();
        // The cursors are applied after every queue is read, so a read failure
        // part way through leaves the walk where it was.
        let mut walked: Vec<(String, Option<crate::queue::DispatchCursor>)> = Vec::new();
        for queue in &self.config.queues {
            let after = state.reconcile_cursors.get(queue).cloned();
            let page = match queue::due_dispatch_hints_page(&mut conn, queue, batch, after.as_ref())
                .await
            {
                Ok(page) => page,
                Err(error) => {
                    tracing::warn!(error = %error, queue = %queue, "dispatch reconcile read failed");
                    return true;
                }
            };
            walked.push((
                queue.clone(),
                next_reconcile_cursor(page.hints.len(), batch, page.cursor),
            ));
            hints.extend(page.hints);
        }
        for (queue, cursor) in walked {
            match cursor {
                Some(cursor) => state.reconcile_cursors.insert(queue, cursor),
                None => state.reconcile_cursors.remove(&queue),
            };
        }

        // The throttle metrics ride on this sweep. The Postgres poll path
        // emits them from an idle `poll_once`, which the dispatch path never
        // runs. Without this the series would go dark under dispatch. The
        // sweep already holds a connection and runs once per reconcile
        // interval, so this costs one read per interval rather than one per
        // poll.
        self.emit_throttle_metrics(&mut conn).await;

        if hints.is_empty() {
            return true;
        }
        // The connection goes back before the publish: the publish is a channel
        // round trip that the database has no part in.
        drop(conn);
        if let Err(error) = dispatch_call_with_timeout(
            installed.channel.publish(&hints),
            "reconcile publish",
            dispatch_reconcile_publish_timeout(shard_count, &hints),
        )
        .await
        {
            self.enter_degraded(
                state,
                &error,
                "dispatch reconcile publish failed",
                &installed.settings,
            );
            return false;
        }
        // A publish success does not clear the degraded window either. The
        // read path owns that window, and the publish runs on the general
        // connection.
        true
    }

    /// Give a reference back after a local failure, so the next iteration
    /// retries it.
    ///
    /// The delay is one poll interval rather than the exponential backoff: the
    /// row was never judged, so this is not evidence that it is gated.
    pub(super) async fn retry_reference(
        &self,
        installed: &crate::dispatch::InstalledDispatch,
        lease: &crate::dispatch::DispatchLease,
    ) {
        let _ = dispatch_call(
            installed.channel.release(lease, self.config.poll_interval),
            "release",
        )
        .await;
    }

    /// Log a channel error at most once per [`DISPATCH_ERROR_LOG_INTERVAL`].
    ///
    /// A channel that is down fails on every iteration, so an unthrottled log
    /// would bury the rest of the worker's output.
    fn log_dispatch_error(
        &self,
        state: &mut DispatchLoopState,
        error: &HarvestError,
        message: &'static str,
    ) {
        if state.may_log_error() {
            tracing::warn!(
                worker_id = %self.config.worker_id,
                error = %error,
                "{message}"
            );
        }
    }
}
