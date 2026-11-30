//! Timeouts, degradation and live-claim state of the dispatch loop.

use super::attempt_support::FINALIZE_ACQUIRE_ATTEMPTS;
use super::config::DbPool;
use super::poll::LoopLean;
use super::registry::HandlerRegistry;
use super::startup::fenced_shutdown_write;
use crate::error::{HarvestError, HarvestResult};
use crate::models::TaskQueueItem;
use crate::queue;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::time::Duration;
use tokio::sync::Semaphore;
use tokio_util::sync::CancellationToken;

/// The pieces `Worker::new` needs to construct one dispatch semaphore,
/// whether or not an adaptive slot tuner (issue #548) is configured for it.
///
/// It holds no `TunedSlotRuntime`, on purpose. That type owns
/// `OwnedSemaphorePermit`s and is built later, in `spawn_monitoring_tasks`.
/// So `Worker` never holds significant-drop state (see the comment on
/// `Worker::workflow_permit_wait_micros`).
pub(super) struct DispatchSemaphoreParts {
    pub(super) semaphore: Arc<Semaphore>,
    /// Total permits behind `semaphore`: `configured_max` when untuned, or
    /// the tuner's `max_slots` when tuned.
    pub(super) permit_total: usize,
    /// `Some` only when a tuner is configured; the dispatch path records the
    /// longest recent permit wait here for the tuner to consume each tick.
    pub(super) permit_wait_micros: Option<Arc<AtomicU64>>,
}

/// Build one dispatch semaphore (workflow or activity), optionally sized for
/// an adaptive slot tuner (issue #548).
///
/// When `tuner_cfg` is `None`, this is
/// `Arc::new(Semaphore::new(configured_max))`, so a worker that has not opted
/// in behaves exactly as before. When `Some`, the semaphore starts with the
/// tuner's `max_slots` permits, all available. `spawn_monitoring_tasks`
/// withholds it down to the clamped initial target before the poll loop
/// starts (see `TunedSlotRuntime::new`). So no task is ever dispatched against
/// the un-withheld semaphore.
pub(super) fn build_dispatch_semaphore(
    configured_max: usize,
    tuner_cfg: Option<&crate::slot_tuner::SlotTunerConfig>,
) -> DispatchSemaphoreParts {
    tuner_cfg.map_or_else(
        || DispatchSemaphoreParts {
            semaphore: Arc::new(Semaphore::new(configured_max)),
            permit_total: configured_max,
            permit_wait_micros: None,
        },
        |cfg| DispatchSemaphoreParts {
            semaphore: Arc::new(Semaphore::new(cfg.max_slots)),
            permit_total: cfg.max_slots,
            permit_wait_micros: Some(Arc::new(AtomicU64::new(0))),
        },
    )
}

/// Resolve the LISTEN/NOTIFY URL for one shard on the multi-shard poll path.
///
/// Takes **only** the per-shard map, by design. The global
/// `notification_database_url` is set independently of `sharded_pool`, so
/// nothing shows that it targets a given shard's database. A pool override
/// (`HarvestRunnerResources::with_sharded_pool`) can leave it aimed at the
/// original `harvest_pool`. Without that argument, a wrong-database listener
/// is unrepresentable here, not guarded by a heuristic (issues #522 and
/// #961).
///
/// `None` means poll-only for this shard — a latency cost, never a correctness
/// one, since claiming always runs against the shard's own pool.
#[cfg(feature = "db")]
#[must_use]
pub(super) fn multi_shard_listener_url(
    per_shard: &[(crate::types::ShardId, String)],
    shard: crate::types::ShardId,
) -> Option<&str> {
    per_shard
        .iter()
        .find(|(s, _)| *s == shard)
        .map(|(_, url)| url.as_str())
}

/// The database URL the audit exporter uses for its claim-scan index build
/// (issue #1667).
///
/// The build runs on a dedicated connection, never a pooled one. The engine
/// holds no DSN for a pool, so the exporter reuses the LISTEN/NOTIFY URL for
/// the shard. A sharded worker uses only the per-shard entry. The global URL
/// is set apart from `sharded_pool` and can point at another database, even
/// for the default shard. An unsharded worker has one pool and uses the global
/// URL. A shard without a URL gets `None`: the exporter then logs the
/// statement for an operator and never builds.
pub(super) fn audit_index_build_dsn<'a>(
    per_shard: &'a [(crate::types::ShardId, String)],
    global: Option<&'a str>,
    shard: Option<crate::types::ShardId>,
) -> Option<&'a str> {
    shard.map_or(global, |shard| multi_shard_listener_url(per_shard, shard))
}

// Dispatch channel consume path (issue #1312).

/// Largest number of references one dispatch read asks for.
pub(super) const DISPATCH_READ_MAX: usize = 64;

/// Shortest interval between two dispatch-channel error logs.
const DISPATCH_ERROR_LOG_INTERVAL: Duration = Duration::from_secs(30);

/// Number of short releases an absent row gets before the reference is acked.
///
/// A publish can beat its own transaction's commit, so a reference may name a
/// row no reader can see yet. Three short releases cover that window; after
/// them the row genuinely does not exist and the reference is dropped.
pub(super) const DISPATCH_ABSENT_ROW_RELEASES: u32 = 3;

/// Delay for the release of a reference whose row is not visible yet.
pub(super) const DISPATCH_ABSENT_ROW_DELAY: Duration = Duration::from_millis(50);

/// Number of short releases a parked workflow row gets before its reference is
/// acked.
///
/// A `RUNNING` row with no `worker_id` is parked: a decision cycle finished and
/// left the row waiting for a wake. A producer outside a buffering scope can
/// publish a wake's hint before the wake commits. The reference can therefore
/// arrive while the re-pend is still in flight. Three short releases cover that
/// window. After them the row is parked with no wake behind it, and the
/// reference is dropped.
pub(super) const DISPATCH_PARKED_ROW_RELEASES: u32 = 3;

/// Cap on one dispatch-channel call other than a read (contract C4).
///
/// A channel that accepts a call and never answers must not stall the worker.
/// An elapsed timeout reads as a channel error, so the caller takes the same
/// path a returned error takes.
pub(super) const DISPATCH_CALL_TIMEOUT: Duration = Duration::from_secs(5);

/// Run one channel call under [`DISPATCH_CALL_TIMEOUT`].
///
/// # Errors
///
/// Returns the error of `call`, or [`HarvestError::Dispatch`] when it does
/// not answer in time.
pub(super) async fn dispatch_call<T>(
    call: impl std::future::Future<Output = HarvestResult<T>>,
    what: &'static str,
) -> HarvestResult<T> {
    dispatch_call_with_timeout(call, what, DISPATCH_CALL_TIMEOUT).await
}

/// Run one channel call under an explicit deadline, rather than the flat
/// [`DISPATCH_CALL_TIMEOUT`] (issue #1429).
///
/// A batched multi-queue call (`ack_many`, `release_many`) is one round
/// trip per distinct queue inside the channel implementation, not one
/// round trip overall. See `ack_many_inner`'s/`requeue_batch`'s own doc
/// comments for why. A flat deadline sized for a single round trip can
/// then fire partway through that loop. `tokio::time::timeout` drops the
/// whole future on expiry. A queue the loop had not yet reached is then
/// never attempted at all, not merely left for a later retry. That
/// silently breaks the "every queue is attempted" contract those two
/// document.
/// Scaling the deadline by the distinct queue count keeps a single-queue
/// call's timeout unchanged and gives a multi-queue call the same budget
/// per queue.
///
/// # Errors
///
/// Returns the error of `call`, or [`HarvestError::Dispatch`] when it does
/// not answer within `timeout`.
pub(super) async fn dispatch_call_with_timeout<T>(
    call: impl std::future::Future<Output = HarvestResult<T>>,
    what: &'static str,
    timeout: Duration,
) -> HarvestResult<T> {
    (tokio::time::timeout(timeout, call).await).unwrap_or_else(|_| {
        Err(HarvestError::Dispatch(format!(
            "dispatch {what} did not answer within {timeout:?}"
        )))
    })
}

/// The deadline for a batched multi-queue channel call (issue #1429).
/// It scales by how many distinct queues the call touches. It also
/// scales by how many sequential round trips the channel makes per queue.
/// See [`dispatch_call_with_timeout`] for why a flat deadline is not
/// enough.
///
/// `round_trips_per_queue` must match the channel call's *pipelined*
/// implementation. `ack_many_inner` does two round trips per queue: an
/// `XACK`/`XDEL` pipeline, then a separate marker-cleanup script.
/// `release_many_inner` / `requeue_batch` are one round trip per queue.
/// The dispatch read asks its channel; see [`dispatch_read_timeout`].
///
/// `lease_count` covers a different implementation entirely (issue #1429
/// follow-up). `TaskDispatch::ack_many`/`release_many`'s own
/// default falls back to one round trip per *lease*, not per queue, for a
/// channel with no batched override. A queue-scaled budget alone would
/// starve that fallback the same way a flat one starved the pipelined
/// path. A single busy queue with many leases would get only that
/// queue's round-trip allowance, however many leases it actually holds.
/// The deadline is sized for whichever cost model turns out to be true,
/// not the one this call site's installed channel happens to use. Pass
/// `0` from a call site with no lease batch, such as the dispatch read.
pub(super) fn dispatch_batch_timeout(
    distinct_queues: usize,
    round_trips_per_queue: usize,
    lease_count: usize,
) -> Duration {
    let queue_rounds = distinct_queues
        .max(1)
        .saturating_mul(round_trips_per_queue.max(1));
    DISPATCH_CALL_TIMEOUT
        .saturating_mul(u32::try_from(queue_rounds.max(lease_count)).unwrap_or(u32::MAX))
}

/// The outer deadline for a dispatch-channel read. It is the blocking wait
/// plus one call timeout per round trip that the channel reports for the
/// read ([`crate::dispatch::TaskDispatch::next_round_trips`]). The read must
/// not expire while a round trip is in flight. Expiry drops the future, and
/// an entry that the read already claimed then stays pending until
/// visibility recovery. The count comes from the channel, so only a channel
/// that needs a larger budget gets one (#1756).
pub(super) fn dispatch_read_timeout(block_for: Duration, round_trips: usize) -> Duration {
    block_for
        + DISPATCH_CALL_TIMEOUT
            .saturating_mul(u32::try_from(round_trips.max(1)).unwrap_or(u32::MAX))
}

/// Per-shard block duration for a dispatch-channel read during multi-shard
/// round-robin scanning (issue #1429).
///
/// `run_poll_loop_multi` visits shard channels sequentially in one `for`
/// loop. A read that blocks for the full configured `poll_interval` (the
/// single-shard contract, C4) therefore serializes every idle shard's turn
/// behind it. With `n` shards and work on only one, that shard could wait up
/// to `(n - 1) * poll_interval` between reads. That holds even while a free
/// permit and work were both available the whole time.
const MULTI_SHARD_DISPATCH_READ_BLOCK: Duration = Duration::from_millis(10);

/// The block duration a dispatch-channel read uses for one iteration.
///
/// `shard_count` is the number of shards the caller's round-robin visits
/// this scan. `1` (single shard) returns `poll_interval` unchanged: there is
/// no peer shard to starve, so the long-poll read stays byte-for-byte the
/// pre-#1429 behaviour (contract C4). More than one caps the block at
/// [`MULTI_SHARD_DISPATCH_READ_BLOCK`], so an idle shard's read returns
/// quickly and the round-robin keeps moving instead of parking behind it.
/// `run_poll_loop_multi`'s own "all idle" NOTIFY-listener wait already
/// supplies the poll_interval-scale sleep once no shard has work. So
/// shortening this block adds no extra round trips when every shard is
/// genuinely idle.
#[must_use]
pub(super) const fn dispatch_read_block(shard_count: usize, poll_interval: Duration) -> Duration {
    if shard_count > 1 && poll_interval.as_nanos() > MULTI_SHARD_DISPATCH_READ_BLOCK.as_nanos() {
        MULTI_SHARD_DISPATCH_READ_BLOCK
    } else {
        poll_interval
    }
}

/// Cap on `maintain`/reconcile-publish during one shard's turn in a
/// multi-shard round-robin (issue #1429 follow-up).
///
/// `run_poll_loop_multi` awaits each shard's whole turn sequentially, not
/// only its read. `dispatch_read_block` already bounds the read half, at
/// [`MULTI_SHARD_DISPATCH_READ_BLOCK`]. The flat five-second
/// [`DISPATCH_CALL_TIMEOUT`] is sized for a single-shard worker with no
/// sibling shard waiting its turn. Under it, one stalled shard's `maintain`
/// or publish call can park every other shard's turn behind it, for up to
/// five seconds. That holds whenever that shard's own maintenance or
/// reconcile interval comes due. Five hundred milliseconds
/// bounds that blast radius across a fleet of shards. It stays long
/// enough that an ordinary Redis round trip under load never spuriously
/// trips it.
pub(super) const MULTI_SHARD_DISPATCH_MAINTENANCE_TIMEOUT: Duration = Duration::from_millis(500);

/// The deadline `maintain`/reconcile-publish uses for one shard's turn.
///
/// `1` (single shard) keeps the flat [`DISPATCH_CALL_TIMEOUT`], unchanged:
/// there is no sibling shard to starve. More than one caps it at
/// [`MULTI_SHARD_DISPATCH_MAINTENANCE_TIMEOUT`], the maintenance-call
/// mirror of [`dispatch_read_block`].
#[must_use]
pub(super) const fn dispatch_maintenance_timeout(shard_count: usize) -> Duration {
    if shard_count > 1 {
        MULTI_SHARD_DISPATCH_MAINTENANCE_TIMEOUT
    } else {
        DISPATCH_CALL_TIMEOUT
    }
}

/// The deadline for the reconcile sweep's publish call (issue #1429
/// follow-up).
///
/// `run_dispatch_reconcile` collects `hints` across every configured queue
/// before it calls `publish` once. Unlike `maintain`,
/// `RedisDispatch::publish_inner` then processes those hints queue by
/// queue, one round trip per distinct queue, sequentially. That is the same
/// shape `ack_many_inner`/`requeue_batch` already document. Budgeting that
/// call with [`dispatch_maintenance_timeout`] alone sizes it for one round
/// trip. A sweep that gathered due references from several queues at once
/// could then time out partway through. By then the reconcile cursor for
/// every queue has already advanced past what this call was meant to
/// publish.
///
/// This scales [`dispatch_maintenance_timeout`]'s own per-shard-turn
/// budget by the number of distinct queues in `hints`, mirroring how
/// [`dispatch_batch_timeout`] scales the single-shard budget for
/// `ack_many`/`release_many`. A multi-shard turn keeps its tight
/// per-queue cap, rather than trading away the head-of-line-blocking
/// bound `dispatch_maintenance_timeout` exists for.
#[must_use]
pub(super) fn dispatch_reconcile_publish_timeout(
    shard_count: usize,
    hints: &[crate::dispatch::DispatchHint],
) -> Duration {
    let distinct_queues = hints
        .iter()
        .map(|hint| hint.queue_name.as_str())
        .collect::<std::collections::HashSet<_>>()
        .len()
        .max(1);
    dispatch_maintenance_timeout(shard_count)
        .saturating_mul(u32::try_from(distinct_queues).unwrap_or(u32::MAX))
}

/// How many references one read asks for (issue #1312).
///
/// The two pools have separate permits, and a workflow reference cannot start
/// on an activity permit. `None` means both pools are full: a read now would
/// hold references that nothing can start, so the caller sleeps instead.
///
/// The sum of the two is the bound, capped at [`DISPATCH_READ_MAX`]. A read
/// never asks for more than the worker can start, and it never floors to one
/// when no permit is free.
///
/// `shard_count` bounds it further to a fair share of what is free (issue
/// #1429). `run_poll_loop_multi`'s round-robin calls this once
/// per shard per scan. An uncapped read lets the first shard visited claim
/// the worker's entire free-permit budget in one call. That starves every
/// sibling shard until those tasks finish. `1` (single shard) divides by
/// one and changes nothing, so the pre-#1429 behaviour is unchanged there.
pub(super) const fn dispatch_read_size(
    free_workflow: usize,
    free_activity: usize,
    shard_count: usize,
) -> Option<usize> {
    let free = free_workflow.saturating_add(free_activity);
    if free == 0 {
        return None;
    }
    let share = free.div_ceil(if shard_count == 0 { 1 } else { shard_count });
    let bound = if DISPATCH_READ_MAX < share {
        DISPATCH_READ_MAX
    } else {
        share
    };
    if free < bound {
        Some(free)
    } else {
        Some(bound)
    }
}

/// How far back [`DispatchLoopState::new`] sets its timers, so both read as
/// elapsed against any interval a worker configures.
const DISPATCH_TIMER_START_OFFSET: Duration = Duration::from_secs(3600);

/// Ceiling for the degraded-mode cooldown (issue #1312).
///
/// The cooldown is how long a worker stays on the Postgres path before it
/// probes the channel again. The cap bounds how long a recovered channel stays
/// unused.
pub(super) const DISPATCH_DEGRADED_COOLDOWN_CAP: Duration = Duration::from_secs(30);

/// The cooldown a worker takes after `failures` consecutive channel failures.
///
/// The first failure waits one poll interval. Each further failure doubles the
/// wait, up to [`DISPATCH_DEGRADED_COOLDOWN_CAP`]. A dead channel therefore
/// costs one probe every thirty seconds rather than one per iteration.
pub(super) fn degraded_cooldown(failures: u32, poll_interval: Duration) -> Duration {
    let steps = failures.saturating_sub(1);
    let factor = 1_u32.checked_shl(steps).unwrap_or(u32::MAX);
    poll_interval
        .checked_mul(factor)
        .unwrap_or(DISPATCH_DEGRADED_COOLDOWN_CAP)
        .min(DISPATCH_DEGRADED_COOLDOWN_CAP)
}

/// The degraded-mode window of one dispatch loop (issue #1312).
///
/// A channel error puts the worker on the Postgres claim path for a cooldown.
/// The worker drains the backlog there at the Postgres rate, so a Redis outage
/// costs throughput and not availability. Without the window the worker claims
/// one row per failed read, and a read can take the poll interval plus the call
/// timeout to fail.
#[derive(Debug)]
pub(super) struct DispatchDegradation {
    /// Consecutive channel failures since the last success.
    failures: u32,
    /// When the current cooldown started, and how long it runs.
    started: Option<(std::time::Instant, Duration)>,
}

impl DispatchDegradation {
    pub(super) const fn new() -> Self {
        Self {
            failures: 0,
            started: None,
        }
    }

    /// Record a channel failure and open the cooldown it earns.
    ///
    /// Returns the cooldown, so the caller can log it.
    pub(super) fn record_failure(&mut self, poll_interval: Duration) -> Duration {
        self.failures = self.failures.saturating_add(1);
        let cooldown = degraded_cooldown(self.failures, poll_interval);
        self.started = Some((std::time::Instant::now(), cooldown));
        cooldown
    }

    /// Record a successful reference read, which closes the window.
    ///
    /// Only a read may close it. `maintain` and `publish` run on the general
    /// connection, and `next` runs on the blocking read connection. A worker
    /// whose read connection alone is unhealthy still completes maintenance
    /// and publishes. If those calls cleared the window, every hung read would
    /// open the minimum cooldown instead of the doubled one. An intermittently
    /// idle worker would then pay one failed read per cycle.
    pub(super) const fn record_read_success(&mut self) {
        self.failures = 0;
        self.started = None;
    }

    /// True while the worker must stay on the Postgres claim path.
    pub(super) fn is_degraded(&self) -> bool {
        self.started
            .is_some_and(|(at, cooldown)| at.elapsed() < cooldown)
    }
}

/// What one dispatch loop remembers between iterations.
#[derive(Debug)]
pub(super) struct DispatchLoopState {
    /// When the last maintenance pass ran.
    pub(super) maintained: std::time::Instant,
    /// When the last reconcile sweep ran.
    pub(super) reconciled: std::time::Instant,
    /// When a channel error was last logged, so a broken channel logs once per
    /// interval instead of once per iteration.
    error_logged: Option<std::time::Instant>,
    /// Where the reconcile sweep stopped in each queue.
    ///
    /// A queue with no entry starts its next sweep at the top.
    pub(super) reconcile_cursors: std::collections::HashMap<String, crate::queue::DispatchCursor>,
    /// The degraded-mode window for a failing channel.
    pub(super) degraded: DispatchDegradation,
    /// The lean-claim state of the Postgres drain of this loop (issue #2680).
    pub(super) lean: LoopLean,
}

impl DispatchLoopState {
    pub(super) fn new() -> Self {
        // Both timers start elapsed, so the first iteration maintains and
        // reconciles before it waits on the channel. A worker that starts
        // against a channel with no references still finds the standing
        // backlog immediately.
        //
        // `checked_sub` reads the timers back one hour. `Instant::now()` alone
        // is not elapsed against any real interval, so the first maintenance
        // pass and the first sweep would wait one interval each. A platform
        // whose `Instant` epoch is younger than the offset returns `None`. The
        // current instant is the correct fallback there. The first sweep is
        // then one interval late rather than never.
        let now = std::time::Instant::now();
        let past = now.checked_sub(DISPATCH_TIMER_START_OFFSET).unwrap_or(now);
        Self {
            maintained: past,
            reconciled: past,
            error_logged: None,
            reconcile_cursors: std::collections::HashMap::new(),
            degraded: DispatchDegradation::new(),
            lean: LoopLean::new(),
        }
    }

    /// True when `interval` has elapsed since `last`, which is then reset.
    pub(super) fn due(last: &mut std::time::Instant, interval: Duration) -> bool {
        if last.elapsed() >= interval {
            *last = std::time::Instant::now();
            return true;
        }
        false
    }

    /// True when a channel error may be logged now.
    pub(super) fn may_log_error(&mut self) -> bool {
        let now = std::time::Instant::now();
        match self.error_logged {
            Some(last) if now.duration_since(last) < DISPATCH_ERROR_LOG_INTERVAL => false,
            _ => {
                self.error_logged = Some(now);
                true
            }
        }
    }
}

/// One claimed task that does not hold its permit yet.
///
/// A worker dispatches a claimed task by spawning it. The spawned task is what
/// acquires the pool permit, so `available_permits` still counts that permit as
/// free for a moment. Without this reservation the next read weighs the same
/// free permit again. It then claims a second row the worker cannot start,
/// which is the outcome the per-kind gate exists to stop.
///
/// The guard is created before the claim. It moves into the spawned task, which
/// drops it as soon as it holds the permit. A claim that fails drops it at once.
/// The Postgres poll path holds a real permit instead (issue #1787). See
/// [`PollPermits`].
///
/// [`PollPermits`]: super::poll::PollPermits
#[derive(Debug)]
pub(super) struct DispatchReservation(Arc<AtomicUsize>);

impl DispatchReservation {
    /// Reserves one permit in `counter` until the guard drops.
    pub(super) fn new(counter: &Arc<AtomicUsize>) -> Self {
        counter.fetch_add(1, Ordering::Relaxed);
        Self(Arc::clone(counter))
    }
}

impl Drop for DispatchReservation {
    fn drop(&mut self) {
        self.0.fetch_sub(1, Ordering::Relaxed);
    }
}

/// One claim of this worker instance: task id, `attempt` and `started_at`.
///
/// `attempt` alone does not identify a claim. A release of an unstarted
/// claim restores it, so a later claim can reuse it. Each claim writes a new
/// `started_at` (issue #1813).
type ClaimKey = (uuid::Uuid, i32, jiff::Timestamp);

/// The claims of this worker instance (issue #1813).
#[derive(Debug, Default)]
pub(super) struct ClaimSets {
    /// The claim of each dispatch body that still runs.
    pub(super) live: std::collections::HashSet<ClaimKey>,
    /// The claim of each body that ended after shutdown began. Only these
    /// can be abandoned claims of this instance. A replacement worker with
    /// the same id never has a claim here.
    pub(super) ended: std::collections::HashSet<ClaimKey>,
    /// The claim of each live body that the drain already gave back. Such a
    /// claim never joins `ended`. Its release can restore `attempt`, so a
    /// later claim may reuse the epoch.
    pub(super) settled: std::collections::HashSet<ClaimKey>,
}

/// Mark the claim `key` as given back by its own body (issue #1813).
pub(super) fn settle_claim(claims: &LiveClaims, key: Option<ClaimKey>) {
    if let Some(key) = key {
        claims
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .settled
            .insert(key);
    }
}

/// The claims of this worker instance, shared with its dispatch bodies.
pub(super) type LiveClaims = Arc<std::sync::Mutex<ClaimSets>>;

/// The dispatch bodies of a worker (issue #1813).
#[derive(Debug, Default)]
pub(super) struct Dispatched {
    /// Every dispatch body. The drain waits for it, so a body that releases
    /// a claim with no permit still counts as in flight.
    pub(super) tracker: tokio_util::task::TaskTracker,
    /// The claims of this instance. The lease keeper gives back each claim
    /// whose body ended but whose row is still `RUNNING`.
    pub(super) live: LiveClaims,
}

/// Marks one claim live until its dispatch body ends (issue #1813).
///
/// A body that ends after shutdown began moves its claim to the ended set.
/// The set then holds only the claims of the drain, so it stays small.
pub(super) struct LiveClaim {
    claims: LiveClaims,
    /// `None` for a claim with no `started_at`. The keeper never releases
    /// such a claim.
    key: Option<ClaimKey>,
    shutdown: CancellationToken,
}

impl LiveClaim {
    /// Adds `key` to the live set. A `None` key tracks nothing.
    pub(super) fn new(
        claims: &LiveClaims,
        key: Option<ClaimKey>,
        shutdown: &CancellationToken,
    ) -> Self {
        if let Some(key) = key {
            claims
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner)
                .live
                .insert(key);
        }
        Self {
            claims: Arc::clone(claims),
            key,
            shutdown: shutdown.clone(),
        }
    }
}

impl Drop for LiveClaim {
    fn drop(&mut self) {
        let Some(key) = self.key else {
            return;
        };
        let mut claims = self
            .claims
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        claims.live.remove(&key);
        let settled = claims.settled.remove(&key);
        if self.shutdown.is_cancelled() && !settled {
            claims.ended.insert(key);
        }
    }
}

/// What a dispatch needs to give back a claim it never started (issue #1813).
pub(super) struct UnstartedClaim {
    claim: Option<queue::TaskClaim>,
    /// The bucket the claim debited a rate-limit token from, if any.
    refund_key: Option<String>,
    /// The worker's claim sets and this claim's key. A release marks the
    /// claim settled, so the lease keeper never counts it as abandoned.
    claims: LiveClaims,
    key: Option<ClaimKey>,
    /// The task's shard, from its execution id. The release runs under that
    /// shard's fence (issue #1823).
    shard: crate::types::ShardId,
}

impl UnstartedClaim {
    /// Captures what a release of `task` needs.
    ///
    /// The refund key is set only when the claim debited a rate-limit token.
    pub(super) fn of(
        task: &TaskQueueItem,
        registry: &HandlerRegistry,
        claims: &LiveClaims,
    ) -> Self {
        // A breaker-tracked activity takes no claim-time debit (issue #369).
        let debited = !task
            .activity_name
            .as_deref()
            .is_some_and(|name| registry.circuit_breakers().has_policy(name));
        Self {
            claim: queue::TaskClaim::of(task),
            refund_key: task.rate_limit_key.clone().filter(|_| debited),
            claims: Arc::clone(claims),
            key: task
                .started_at
                .map(|started_at| (task.id, task.attempt, started_at)),
            shard: task
                .workflow_exec_id
                .map_or(crate::types::ShardId::UNENCODED, |id| {
                    crate::types::ShardId::from_uuid(&id)
                }),
        }
    }

    /// Release the claim and refund its rate-limit debit.
    ///
    /// The refund does not depend on the release. A lost claim still leaves
    /// this dispatch's debit stranded. See
    /// [`refund_capability_miss_rate_limit_token`].
    ///
    /// The acquire retries as a result write does, so a short pool incident
    /// does not drop the release or the refund. The body stays live
    /// meanwhile, so the lease keeper does not release this claim too.
    ///
    /// [`refund_capability_miss_rate_limit_token`]: super::escalation::refund_capability_miss_rate_limit_token
    pub(super) async fn release(self, pool: &DbPool) {
        let Some(worker_id) = self.claim.as_ref().map(|claim| claim.worker_id.clone()) else {
            return;
        };
        let shard = Some(self.shard);
        fenced_shutdown_write(
            pool,
            shard,
            &worker_id,
            "unstarted-claim release",
            Box::pin(self.release_now(pool)),
        )
        .await;
    }

    /// [`Self::release`], once the fence allows the write.
    async fn release_now(self, pool: &DbPool) {
        let Some(claim) = self.claim else {
            return;
        };
        let mut conn =
            match crate::replication::fenced_acquire_with_retries(pool, FINALIZE_ACQUIRE_ATTEMPTS)
                .await
            {
                Ok(conn) => conn,
                Err(error) => {
                    tracing::warn!(
                        task_id = %claim.task_id,
                        %error,
                        "no connection to release a claim that never started; the lease recovers it"
                    );
                    return;
                }
            };
        match queue::release_unstarted_claim(&mut conn, &claim).await {
            Ok(queue::ClaimWrite::Applied) => {
                settle_claim(&self.claims, self.key);
                tracing::info!(
                    task_id = %claim.task_id,
                    worker_id = %claim.worker_id,
                    "shutdown released a claimed task that never started"
                );
            }
            Ok(queue::ClaimWrite::LeaseLost) => {
                settle_claim(&self.claims, self.key);
                tracing::debug!(
                    task_id = %claim.task_id,
                    "a claim that never started was already lost"
                );
            }
            Err(error) => tracing::warn!(
                task_id = %claim.task_id,
                %error,
                "failed to release a claim that never started; the lease recovers it"
            ),
        }
        if let Some(key) = self.refund_key.as_deref()
            && let Err(error) = queue::refund_rate_limit_token(&mut conn, key).await
        {
            tracing::warn!(
                task_id = %claim.task_id,
                rate_limit_key = %key,
                %error,
                "failed to refund the rate-limit token of a claim that never started"
            );
        }
    }
}
