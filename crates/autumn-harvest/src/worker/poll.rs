//! Poll admission, poll permits, capacity permits and reference outcomes.

use super::attempt_support::may_claim_tasks;
use super::config::DbPool;
use super::dispatch_loop::{
    DISPATCH_ABSENT_ROW_DELAY, DISPATCH_ABSENT_ROW_RELEASES, DISPATCH_PARKED_ROW_RELEASES,
    DispatchReservation,
};
use super::runtime::Worker;
use crate::error::HarvestResult;
use crate::models::TaskQueueItem;
use crate::queue;
use crate::telemetry::SlotType;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;
use tokio::sync::Semaphore;

/// Whether a reference of this kind may be claimed now (issue #1312).
///
/// The read is sized on the sum of both pools, and that is right. A read that
/// asked for less would leave references no peer can see. The claim is not.
/// A workflow row claimed with no free workflow permit sits `RUNNING` under
/// this worker while it waits on the local semaphore. A peer with capacity
/// cannot claim it. The reference goes back to the channel instead.
///
/// `None` is a reference of unknown type. It keeps the behaviour dispatch had
/// before the kind existed, so an entry an older build wrote still runs.
pub(super) const fn dispatch_kind_admitted(
    kind: Option<crate::dispatch::DispatchKind>,
    free_workflow: usize,
    free_activity: usize,
) -> bool {
    match kind {
        Some(crate::dispatch::DispatchKind::Workflow) => free_workflow > 0,
        Some(crate::dispatch::DispatchKind::Activity) => free_activity > 0,
        None => true,
    }
}

/// The lean-claim state of one claim loop for one claim target (issue
/// #2680).
///
/// A claim over every queue of the worker uses one [`queue::LeanSkips`]. A
/// worker with queue weights claims queue by queue, and each queue then has
/// its own. A keyed queue makes each of its lean claims fall back. With one
/// state for every queue, each lean claim of a plain queue would shorten
/// that skip. The keyed queue would then pay a wasted lean statement again.
///
/// The type is public only for [`Worker::dst_poll_once`]. It is not a
/// stable API.
#[doc(hidden)]
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct LoopLean {
    /// The skips of a claim over every queue of the worker.
    pub(super) all: queue::LeanSkips,
    /// The skips of the single-queue claims of a weighted worker. Entry `i`
    /// belongs to queue `i` of the worker config. The list grows on demand.
    queues: Vec<queue::LeanSkips>,
}

impl LoopLean {
    /// The state of a new claim loop. Its first claims send the lean form.
    #[must_use]
    pub const fn new() -> Self {
        Self {
            all: queue::LeanSkips::new(),
            queues: Vec::new(),
        }
    }

    /// The skips of the single-queue claims of queue `name`.
    ///
    /// `configured` is the queue list of the worker config. A name that the
    /// list does not hold gets the skips of the claim over every queue.
    pub(super) fn of_queue(&mut self, configured: &[String], name: &str) -> &mut queue::LeanSkips {
        let Some(at) = configured.iter().position(|queue| queue == name) else {
            return &mut self.all;
        };
        if self.queues.len() <= at {
            self.queues.resize(at + 1, queue::LeanSkips::new());
        }
        &mut self.queues[at]
    }
}

/// Stores the lean-claim skips that one claim returned (issue #2680).
///
/// A claim runs inside the conflict retry, which may run it again. So the
/// claim works on a copy of the skips of its loop and returns the new skips
/// beside its result. This function stores them in `lean`, the state of the
/// loop, and returns the result alone. A failed claim returns no skips, so
/// the loop keeps the state that it had.
pub(super) fn keep_lean_skip<T>(
    lean: Option<&mut queue::LeanSkips>,
    claimed: HarvestResult<(T, Option<queue::LeanSkips>)>,
) -> HarvestResult<T> {
    claimed.map(|(claim, skip)| {
        if let (Some(lean), Some(skip)) = (lean, skip) {
            *lean = skip;
        }
        claim
    })
}

/// Which claim loop runs a Postgres poll.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum PollRole {
    /// The poll loop. It owns the listener, the timer and the capacity wake.
    Leader,
    /// A follower claim loop. See [`Worker::run_claim_followers`].
    Follower,
}

/// The result of one Postgres poll.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) struct Polled {
    /// The rows that the poll claimed and dispatched.
    pub(super) rows: u32,
    /// Whether one more claim loop can add a useful claim now. See
    /// [`claim_wakes_peer`](super::activity_gates::claim_wakes_peer).
    pub(super) wakes_peer: bool,
}

impl Polled {
    /// A poll that dispatched nothing.
    pub(super) const NOTHING: Self = Self {
        rows: 0,
        wakes_peer: false,
    };
}

/// Whether a follower claims on one target through Postgres.
///
/// The follower claims only where the leader polls Postgres. An unverified
/// registration claims nothing (see [`may_claim_tasks`]). A per-shard
/// channel, or a global channel the loop may use, takes the claims. This
/// mirrors `run_poll_loop` and `run_poll_loop_multi`. A leader in degraded
/// dispatch mode drains Postgres alone.
pub(super) const fn follower_polls_postgres(
    registration_pending: bool,
    per_shard_channel: bool,
    usable_global_channel: bool,
) -> bool {
    may_claim_tasks(registration_pending) && !per_shard_channel && !usable_global_channel
}

/// Whether `claim_loops` in-flight claims can hold every connection of a
/// pool of `max_size`.
///
/// A task, a heartbeat and a persist then wait behind the claims.
pub(super) const fn claim_loops_fill_pool(claim_loops: usize, max_size: usize) -> bool {
    claim_loops >= max_size
}

/// One Postgres claim target of a follower claim loop.
///
/// See [`Worker::run_claim_followers`].
pub(super) struct ClaimTarget<'a> {
    /// The shard that `pool` serves. `None` on a legacy single pool.
    pub(super) shard: Option<crate::types::ShardId>,
    /// The pool the claim runs on.
    pub(super) pool: &'a DbPool,
    /// Set while this shard's registration is not verified.
    pub(super) registration_pending: &'a AtomicBool,
    /// The pool acquisition bound. See [`shard_acquire_bound`].
    ///
    /// [`shard_acquire_bound`]: super::shard_metrics::shard_acquire_bound
    pub(super) acquire_bound: Option<Duration>,
    /// Whether the global dispatch channel may serve this target. Only the
    /// single-pool loop allows it.
    pub(super) global_dispatch: bool,
}

/// One database of an owner decider (issue #2255).
///
/// The decider idles while owner mode is off there.
///
/// See [`Worker::run_owner_decider`].
pub(super) struct DeciderTarget<'a> {
    /// The claim target of `pool`. `None` on a legacy single pool.
    pub(super) shard: Option<crate::types::ShardId>,
    /// The pool the takes and scans run on.
    pub(super) pool: &'a DbPool,
    /// Set while this shard's registration is not verified.
    pub(super) registration_pending: &'a AtomicBool,
    /// The pool acquisition bound. See [`shard_acquire_bound`].
    ///
    /// [`shard_acquire_bound`]: super::shard_metrics::shard_acquire_bound
    pub(super) acquire_bound: Option<Duration>,
}

/// The most rows that one owner scan returns (issue #2255).
///
/// A scan returns up to the workflow slot count, so a backlog drain scans
/// once per batch, not once per decision.
pub(super) const OWNER_SCAN_LIMIT_MAX: usize = 64;

/// The shortest gap between two safety scans of an owner decider (issue
/// #2255).
///
/// While a listener receives the owner wakes, the wakes carry new work. The
/// scan then only catches a lost wake. So a short poll interval must not
/// scan each partition many times a second. The gap is this value or one
/// poll interval, whichever is longer. A full scan and a due row still set
/// an earlier scan. With no live listener, the scan polls.
pub(super) const OWNER_SCAN_SAFETY_MIN: Duration = Duration::from_secs(1);

/// The longest backoff of an execution whose takes find nothing (issue
/// #2255).
pub(super) const OWNER_TAKE_BACKOFF_MAX: Duration = Duration::from_secs(30);

/// How often the decider logs a failure at warn level (issue #2255).
pub(super) const OWNER_DECIDER_WARN_INTERVAL: Duration = Duration::from_secs(10);

/// What one Postgres poll may claim (issue #1787).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum PollAdmission {
    /// No pool has a free permit. The poll claims nothing.
    Saturated,
    /// Both pools have a free permit. The poll claims any kind.
    Any,
    /// Only the pool of this kind has a free permit.
    Only(crate::queue::TaskType),
}

/// Which kinds one Postgres poll may claim (issue #1787).
///
/// A claim stamps `started_at`. Start-to-close and heartbeat deadlines run
/// from `started_at`. A row claimed with no free permit waits on the local
/// semaphore and uses its timeout budget. A peer with capacity cannot claim it.
/// [`dispatch_kind_admitted`] is the same gate on the dispatch-channel path.
pub(super) const fn poll_admission(free_workflow: usize, free_activity: usize) -> PollAdmission {
    use crate::queue::TaskType;
    match (free_workflow > 0, free_activity > 0) {
        (false, false) => PollAdmission::Saturated,
        (true, true) => PollAdmission::Any,
        (true, false) => PollAdmission::Only(TaskType::Workflow),
        (false, true) => PollAdmission::Only(TaskType::Activity),
    }
}

/// The gate record of a poll that claims activities only (issue #2255).
///
/// The owner decider takes the workflow tasks, so this poll refuses no
/// workflow task. Only a missing activity permit is a refusal.
pub(super) const fn decider_gate(admission: PollAdmission) -> PollAdmission {
    match admission {
        PollAdmission::Saturated => PollAdmission::Only(crate::queue::TaskType::Workflow),
        PollAdmission::Only(crate::queue::TaskType::Activity) | PollAdmission::Any => {
            PollAdmission::Any
        }
        PollAdmission::Only(crate::queue::TaskType::Workflow) => admission,
    }
}

/// The permits one Postgres poll holds across its claim (issue #1787).
///
/// The poll takes one real permit of each kind it may claim, before the
/// claim. A batch claim takes one per row of its batch. Nothing else can take
/// a held permit. A slot tuner shrink therefore cannot leave a claimed row
/// without a permit while its timeout runs. Each claimed row's permit moves
/// into its spawned task. The other permits go back when this value drops.
///
/// An owner take holds its one workflow permit in such a value too (issue
/// #2255). So the permit of a take in flight counts as a poll permit.
///
/// No task runs on a held permit, so it is not a slot in use. `held` counts
/// the held permits for the slot readers. This value counts its permits
/// before it takes them. It takes off each permit that it hands to a task,
/// and each permit that it gave back. `Drop` takes off the rest, so a
/// cancelled poll leaves no count behind.
#[derive(Debug)]
pub(super) struct PollPermits {
    workflow: Vec<tokio::sync::OwnedSemaphorePermit>,
    activity: Vec<tokio::sync::OwnedSemaphorePermit>,
    held: crate::slot_tuner::PollHeldPermits,
}

impl PollPermits {
    /// Takes one free permit of each kind that `admission` allows.
    #[cfg(test)]
    pub(super) fn acquire(
        admission: PollAdmission,
        workflow: &Arc<Semaphore>,
        activity: &Arc<Semaphore>,
    ) -> Self {
        let held = crate::slot_tuner::PollHeldPermits::default();
        Self::acquire_up_to(admission, workflow, activity, 1, &held)
    }

    /// Takes up to `per_kind` free permits of each kind that `admission`
    /// allows. `held` counts them until this value hands them on.
    ///
    /// The count goes up by `per_kind` before the first permit is taken, and
    /// the permits that were not free come off after. So the count is never
    /// below the permits that this poll holds.
    pub(super) fn acquire_up_to(
        admission: PollAdmission,
        workflow: &Arc<Semaphore>,
        activity: &Arc<Semaphore>,
        per_kind: usize,
        held: &crate::slot_tuner::PollHeldPermits,
    ) -> Self {
        use crate::queue::TaskType;
        let take = |kind: TaskType, slot_type: SlotType, semaphore: &Arc<Semaphore>| {
            let admitted = match admission {
                PollAdmission::Saturated => false,
                PollAdmission::Any => true,
                PollAdmission::Only(only) => only == kind,
            };
            let mut permits = Vec::new();
            if !admitted {
                return permits;
            }
            held.add(slot_type, per_kind);
            while permits.len() < per_kind {
                match Arc::clone(semaphore).try_acquire_owned() {
                    Ok(permit) => permits.push(permit),
                    Err(_) => break,
                }
            }
            held.sub(slot_type, per_kind - permits.len());
            permits
        };
        Self {
            workflow: take(TaskType::Workflow, SlotType::Workflow, workflow),
            activity: take(TaskType::Activity, SlotType::Activity, activity),
            held: held.clone(),
        }
    }

    /// Takes the one workflow permit of an owner take (issue #2255). `None`
    /// when the workflow pool has no free permit.
    pub(super) fn for_owner_take(
        workflow: &Arc<Semaphore>,
        activity: &Arc<Semaphore>,
        held: &crate::slot_tuner::PollHeldPermits,
    ) -> Option<Self> {
        let only = PollAdmission::Only(crate::queue::TaskType::Workflow);
        let permits = Self::acquire_up_to(only, workflow, activity, 1, held);
        (permits.rows() == 1).then_some(permits)
    }

    /// What the held permits allow this poll to claim.
    pub(super) fn admission(&self) -> PollAdmission {
        poll_admission(
            usize::from(!self.workflow.is_empty()),
            usize::from(!self.activity.is_empty()),
        )
    }

    /// The rows this poll may claim in one statement: the fewest permits of
    /// an admitted kind. A row of either kind then has a permit.
    pub(super) fn rows(&self) -> usize {
        match (self.workflow.len(), self.activity.len()) {
            (0, held) | (held, 0) => held,
            (workflow, activity) => workflow.min(activity),
        }
    }

    /// Drops every held permit. Returns how many of each kind went back.
    ///
    /// The permits go back before the count goes down, so the count is
    /// never below the permits that this poll holds.
    pub(super) fn release(&mut self) -> (usize, usize) {
        let returned = (self.workflow.len(), self.activity.len());
        self.workflow.clear();
        self.activity.clear();
        self.held.sub(SlotType::Workflow, returned.0);
        self.held.sub(SlotType::Activity, returned.1);
        returned
    }

    /// Takes the permit for the `task_type` of a claimed row. The task then
    /// holds it, so it is a slot in use. `None` when no permit of that kind
    /// is held, or the type is unknown.
    pub(super) fn take(&mut self, task_type: &str) -> Option<tokio::sync::OwnedSemaphorePermit> {
        use crate::queue::TaskType;
        let (permit, slot_type) = if task_type == TaskType::Workflow.as_str() {
            (self.workflow.pop(), SlotType::Workflow)
        } else if task_type == TaskType::Activity.as_str() {
            (self.activity.pop(), SlotType::Activity)
        } else {
            return None;
        };
        if permit.is_some() {
            self.held.sub(slot_type, 1);
        }
        permit
    }
}

impl Drop for PollPermits {
    fn drop(&mut self) {
        self.release();
    }
}

/// A held pool permit that wakes a saturated poll loop on release (issue
/// #1787).
///
/// `Drop` returns the permit first and then notifies. A loop woken before the
/// return would read the pool as full and wait again. `notify_one` stores one
/// wake-up when no loop waits, so a release during a claim is not lost.
pub(super) struct CapacityPermit {
    permit: Option<tokio::sync::OwnedSemaphorePermit>,
    freed: Arc<tokio::sync::Notify>,
    /// Also wakes the owner deciders when a workflow permit frees (issue
    /// #2255). A claim loop then never takes their wake.
    decider: Option<Arc<tokio::sync::Notify>>,
    /// Also wakes the leader when a workflow permit frees (issue #2418).
    /// The task has committed the tasks that it schedules.
    leader: Option<Arc<tokio::sync::Notify>>,
    /// Set when the task left no row to claim. The leader then stays asleep.
    quiet: Option<Arc<AtomicBool>>,
}

impl CapacityPermit {
    /// Wraps `permit`. Its drop notifies `freed`, and wakes no decider or
    /// leader until a builder method sets one.
    pub(super) fn new(
        permit: tokio::sync::OwnedSemaphorePermit,
        freed: &Arc<tokio::sync::Notify>,
    ) -> Self {
        Self {
            permit: Some(permit),
            freed: Arc::clone(freed),
            decider: None,
            leader: None,
            quiet: None,
        }
    }

    /// This permit, which also wakes the owner deciders on release.
    pub(super) fn waking_deciders(mut self, decider: Option<Arc<tokio::sync::Notify>>) -> Self {
        self.decider = decider;
        self
    }

    /// This permit, which also wakes the leader on release (issue #2418).
    pub(super) fn waking_leader(mut self, leader: Option<Arc<tokio::sync::Notify>>) -> Self {
        self.leader = leader;
        self
    }

    /// This permit, which wakes no leader when `quiet` is set at the release.
    ///
    /// A decision that started all its activities sets it. The other wakes
    /// stay, because the free slot is real.
    pub(super) fn unless_quiet(mut self, quiet: Arc<AtomicBool>) -> Self {
        self.quiet = Some(quiet);
        self
    }
}

impl Drop for CapacityPermit {
    fn drop(&mut self) {
        drop(self.permit.take());
        self.freed.notify_one();
        if let Some(decider) = &self.decider {
            decider.notify_waiters();
        }
        // `notify_one` stores the wake while the leader polls. The leader
        // then polls once more instead of a settle.
        let quiet = self
            .quiet
            .as_ref()
            .is_some_and(|quiet| AtomicBool::load(quiet, Ordering::Relaxed));
        if let Some(leader) = &self.leader
            && !quiet
        {
            leader.notify_one();
        }
    }
}

/// The capacity part of one idle wait of a poll loop (issue #1787).
///
/// [`Worker::capacity_wait`] takes it just before the wait. A released
/// permit or a freed limit slot ends a `bound` wait. An unbound wait first
/// waits for a refusal after its snapshot. Another claim loop records one
/// when the gate holds a kind back, or when an adaptive limit holds a type
/// back. After that refusal, the wait acts like a bound wait.
pub(super) struct CapacityWait<'a> {
    pub(super) worker: &'a Worker,
    /// Whether a release alone ends the wait, with no refusal first.
    pub(super) bound: bool,
    /// Created before `bound` is read. See [`Worker::capacity_wait`].
    pub(super) refused: tokio::sync::futures::Notified<'a>,
}

impl CapacityWait<'_> {
    /// Resolves on a released permit or a freed limit slot. An unbound wait
    /// first waits for a refusal after its snapshot. The wake clears both
    /// refusal flags, and the loop then polls again.
    ///
    /// A refusal alone does not end the wait. A poll right after it would
    /// meet the same full pool or limit, so it could not claim the refused
    /// backlog. A release that `capacity_freed` stored before the refusal
    /// still ends the wait at once, as it ends a bound wait. That costs one
    /// poll.
    pub(super) async fn woken(self) {
        if !self.bound {
            self.refused.await;
        }
        self.worker.capacity_freed.notified().await;
        self.worker.capacity_woke();
    }
}

/// One flag per task kind: the poll gate refused this kind (issue #1787).
#[derive(Debug, Default)]
pub(super) struct GateRefused {
    pub(super) workflow: AtomicBool,
    pub(super) activity: AtomicBool,
}

/// Whether one more lease of `kind` fits this shard's own fair share of its
/// pool this batch (issue #1429).
///
/// [`dispatch_read_size`] bounds the whole batch to a fair share of the
/// *sum* of both pools. That alone does not stop this shard's own claims
/// from exhausting one kind's pool alone. [`dispatch_kind_admitted`] only
/// checks the live global total, with no per-shard ceiling. A shard visited
/// early in a multi-shard round-robin may have a channel that holds mostly
/// one kind. It could then claim every sibling's share of that kind before
/// their own turn comes up. Each kind therefore also gets its own
/// shard-count share (`share_workflow`, `share_activity`). This function
/// checks that share. It compares the share against how many of that kind
/// `dispatch_leases` has already claimed this batch (`claimed_workflow`,
/// `claimed_activity`), rather than against the pool's live total.
///
/// `None` is a reference of unknown type. It has no kind-specific pool to
/// exhaust, so it is always within share.
///
/// [`dispatch_read_size`]: super::dispatch_loop::dispatch_read_size
pub(super) const fn dispatch_kind_within_share(
    kind: Option<crate::dispatch::DispatchKind>,
    claimed_workflow: usize,
    share_workflow: usize,
    claimed_activity: usize,
    share_activity: usize,
) -> bool {
    match kind {
        Some(crate::dispatch::DispatchKind::Workflow) => claimed_workflow < share_workflow,
        Some(crate::dispatch::DispatchKind::Activity) => claimed_activity < share_activity,
        None => true,
    }
}

/// Where the next reconcile sweep of one queue starts (issue #1312).
///
/// A full page means rows may still sit below it, so the walk continues from
/// `last`. A short page is the end of the queue, so the walk wraps to the top.
/// Without the wrap the sweep would never see a row a later write puts above
/// the cursor.
///
/// Split out from the sweep so the wrap rule is testable without a database.
pub(super) const fn next_reconcile_cursor(
    page_len: usize,
    batch: usize,
    last: Option<crate::queue::DispatchCursor>,
) -> Option<crate::queue::DispatchCursor> {
    if page_len < batch { None } else { last }
}

/// What the worker does with one delivered reference.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum ReferenceOutcome {
    /// The row is gone or is no longer claimable; ack the reference.
    Ack,
    /// The row is still claimable but gated; release with `delay`.
    Release(Duration),
}

/// Decides what to do with a reference whose by-id claim returned `None`.
///
/// Split out from the loop so the outcome table in
/// `docs/plans/2026-09-07-redis-dispatch-worker-integration.md` is testable
/// without a database.
pub(super) fn reference_outcome(
    probe: Option<&crate::queue::DispatchProbe>,
    redeliveries: u32,
    now: jiff::Timestamp,
    settings: &crate::dispatch::DispatchSettings,
    saturated_delay: Option<Duration>,
) -> ReferenceOutcome {
    let Some(probe) = probe else {
        // Absent row. A publish can beat its own commit, so give the row a few
        // short releases before dropping the reference.
        if redeliveries < DISPATCH_ABSENT_ROW_RELEASES {
            return ReferenceOutcome::Release(DISPATCH_ABSENT_ROW_DELAY);
        }
        return ReferenceOutcome::Ack;
    };
    if !probe.is_pending() {
        // A parked workflow row is `RUNNING` with no owner. A wake for it may
        // still be in flight, so hold the reference for a few short releases
        // rather than drop it. See [`DISPATCH_PARKED_ROW_RELEASES`].
        if probe.state == "RUNNING"
            && !probe.has_worker
            && redeliveries < DISPATCH_PARKED_ROW_RELEASES
        {
            return ReferenceOutcome::Release(DISPATCH_ABSENT_ROW_DELAY);
        }
        // `RUNNING` under a worker, or terminal. Another worker holds it, or it
        // is finished.
        return ReferenceOutcome::Ack;
    }
    if probe.scheduled_at > now {
        // Not yet due. Hold the reference until the due time, so the channel
        // parks it instead of cycling it once per poll.
        let until = std::time::Duration::try_from(probe.scheduled_at - now)
            .unwrap_or(settings.release_backoff_cap);
        return ReferenceOutcome::Release(until.min(settings.release_backoff_cap));
    }
    if probe.pinned_elsewhere {
        // A live sticky pin names another worker (issue #1798). Hand the
        // reference on at once, so the owner can see it before the pin ends.
        // A growing delay here would outlast the sticky window.
        return ReferenceOutcome::Release(settings.poll_interval.min(settings.release_backoff_cap));
    }
    if let Some(delay) = saturated_delay {
        // The type is at its adaptive limit (issue #1836). A slot frees in
        // about one handler latency. The gate backoff would hold that slot
        // idle for up to the backoff cap. A freed slot cannot wake a released
        // reference, so the reference returns when a slot is likely free.
        return ReferenceOutcome::Release(delay.min(settings.release_backoff_cap));
    }
    // Due but gated: a queue pause, a concurrency cap, a rate limit, a session
    // pin, or any other claim gate. Back off so a held row does not cycle once
    // per poll interval.
    ReferenceOutcome::Release(crate::dispatch::release_delay(
        redeliveries,
        settings.poll_interval,
        settings.release_backoff_cap,
    ))
}

/// What one lease still owes the channel after
/// [`Worker::consume_reference`] decides its outcome, carrying the lease
/// back to its caller for that.
///
/// [`Worker::dispatch_leases`] collects these across a whole read.
/// It settles them in one `ack_many`/`release_many` call, instead of
/// one channel round trip per lease (issue #1429).
#[derive(Debug)]
pub(super) enum ReferenceDisposition {
    /// Claimed. The caller starts the task at once. The lease still owes an
    /// `ack`.
    Dispatched(crate::dispatch::DispatchLease, Box<ClaimedReference>),
    /// Not claimed; the row is already terminal. The lease owes an `ack`.
    AlreadyTerminal(crate::dispatch::DispatchLease),
    /// Not claimed and retryable. The lease owes a `release` after this
    /// delay.
    Retry(crate::dispatch::DispatchLease, Duration),
    /// [`Worker::retry_reference`] already disposed of this lease, on a
    /// pool or probe failure. That path is a single lease's own error
    /// recovery, not the common claim path this batches. Nothing left
    /// for the caller to settle.
    Handled,
}

/// The pools that refused a reference of one dispatch batch (issue #1429).
///
/// A pool refuses a reference when it has no free permit, or when the
/// shard's share of it is spent. See [`Worker::wait_for_refused_permit`].
#[derive(Debug, Clone, Copy, Default)]
pub(super) struct RefusedPools {
    pub(super) workflow: bool,
    pub(super) activity: bool,
}

impl RefusedPools {
    /// Notes a reference that went back with no claim attempt.
    pub(super) const fn note(&mut self, kind: Option<crate::dispatch::DispatchKind>) {
        match kind {
            Some(crate::dispatch::DispatchKind::Workflow) => self.workflow = true,
            Some(crate::dispatch::DispatchKind::Activity) => self.activity = true,
            None => {}
        }
    }
}

/// The longest wait of a single-shard reader after a batch that gave every
/// reference back (issue #1429).
///
/// A free permit of the refused pool ends the wait at once. The cap bounds
/// two costs of the wait. A reference of the other kind that arrives during
/// the wait waits up to this long. A backlog of refused references ahead of
/// a claimable one costs one wait per read. The cap is fixed, because
/// `poll_interval` can be seconds. It keeps the reader under 100 reads per
/// second while a pool is full.
pub(super) const DISPATCH_REFUSED_WAIT: Duration = Duration::from_millis(10);

/// A task that a dispatch reference claimed, before the task starts.
#[derive(Debug)]
pub(super) struct ClaimedReference {
    pub(super) task: TaskQueueItem,
    /// The slot reservation of the claim. The spawned task drops it once it
    /// holds its permit.
    pub(super) reservation: Option<DispatchReservation>,
}

/// How long a hint for the own row of a task that a dispatch batch claimed
/// waits for the batch to ack the task's reference.
///
/// A channel drops a publish for a reference that it has leased out. A task
/// can put its own row back to `PENDING` within milliseconds. An activity
/// that fails fast and retries does this. So does one that a limit defers.
/// The batch acks its references after its last claim. Without the gate, the
/// channel drops a hint that the task publishes before that ack. The row then
/// waits for the reconcile sweep. A healthy ack takes milliseconds. The bound keeps a stalled
/// channel from holding the hint for the whole batch timeout. The task never
/// waits, so it cannot hold a pooled connection that the batch needs.
const DISPATCH_HINT_ACK_WAIT: Duration = Duration::from_secs(1);

/// The channel of a task that a dispatch batch claimed.
///
/// A hint that names the task's own row goes out after the batch acks the
/// task's reference, or after [`DISPATCH_HINT_ACK_WAIT`]. Every other hint,
/// and every other call, goes straight to the inner channel.
#[derive(Debug)]
pub(super) struct AckGatedChannel {
    /// The channel that every call goes to.
    pub(super) inner: Arc<dyn crate::dispatch::TaskDispatch>,
    /// The task id of the claimed row.
    pub(super) own_row: uuid::Uuid,
    /// Becomes `true` when the batch acks the reference of the task.
    pub(super) acked: tokio::sync::watch::Receiver<bool>,
}

#[async_trait::async_trait]
impl crate::dispatch::TaskDispatch for AckGatedChannel {
    async fn publish(&self, hints: &[crate::dispatch::DispatchHint]) -> HarvestResult<()> {
        if *self.acked.borrow() || hints.iter().all(|hint| hint.task_id != self.own_row) {
            return self.inner.publish(hints).await;
        }
        // The hint for the own row waits off the task. The task may hold a
        // pooled connection here, and the batch ack may wait for one.
        let (own, others): (Vec<_>, Vec<_>) = hints
            .iter()
            .cloned()
            .partition(|hint| hint.task_id == self.own_row);
        let inner = Arc::clone(&self.inner);
        let mut acked = self.acked.clone();
        tokio::spawn(async move {
            // A dropped sender means the batch ended, so the wait ends too.
            let _ =
                tokio::time::timeout(DISPATCH_HINT_ACK_WAIT, acked.wait_for(|acked| *acked)).await;
            if let Err(error) = inner.publish(&own).await {
                tracing::warn!(
                    error = %error,
                    "dispatch publish failed; the reconcile sweep republishes this row"
                );
            }
        });
        if others.is_empty() {
            return Ok(());
        }
        self.inner.publish(&others).await
    }

    async fn next(
        &self,
        queues: &[String],
        consumer: &str,
        max: usize,
        wait: Duration,
    ) -> HarvestResult<Vec<crate::dispatch::DispatchLease>> {
        self.inner.next(queues, consumer, max, wait).await
    }

    async fn ack(&self, lease: &crate::dispatch::DispatchLease) -> HarvestResult<()> {
        self.inner.ack(lease).await
    }

    async fn release(
        &self,
        lease: &crate::dispatch::DispatchLease,
        delay: Duration,
    ) -> HarvestResult<()> {
        self.inner.release(lease, delay).await
    }

    async fn ack_many(&self, leases: &[crate::dispatch::DispatchLease]) -> HarvestResult<()> {
        self.inner.ack_many(leases).await
    }

    async fn release_many(
        &self,
        leases: &[(crate::dispatch::DispatchLease, Duration)],
    ) -> HarvestResult<()> {
        self.inner.release_many(leases).await
    }

    async fn maintain(
        &self,
        queues: &[String],
    ) -> HarvestResult<crate::dispatch::DispatchMaintenance> {
        self.inner.maintain(queues).await
    }

    fn next_round_trips(&self, queue_count: usize) -> usize {
        self.inner.next_round_trips(queue_count)
    }
}
