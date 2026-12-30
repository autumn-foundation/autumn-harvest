//! The eager start of the activities that a decision schedules.
//!
//! A decision writes an activity row as claimed and started by its own
//! worker. The worker runs the body right after the commit. The shared rule
//! is in [`crate::eager_start`]. This module holds the Postgres part: the
//! permits, the queue gate, and the owner of a row between its write and its
//! body.
//!
//! One value owns each row: an [`EagerStart`]. A row can never lose its
//! owner, because the drop of that value gives the row back:
//!
//! - Before the `COMMIT` goes out, a drop returns the permit only. The
//!   transaction did not commit, so there is no row.
//! - From the `COMMIT` on, a drop also starts [`release_start`]. It is right
//!   for a commit that failed, one that succeeded, and one whose reply was
//!   lost.
//! - The dispatch takes the row out of the value. The body then owns it.
//!
//! See `docs/design/DESIGN-eager-activity-start.md`.

use super::config::DbPool;
use super::dispatch_loop::{LiveClaim, LiveClaims, settle_claim};
use super::registry::HandlerRegistry;
use super::runtime::Worker;
use crate::context::WorkflowCommand;
use crate::eager_start::{
    PermitReserve, Refusal, StartNeeds, backlog_after, handoff_bound, worker_handoff,
};
use crate::error::{HarvestError, HarvestResult};
use crate::models::{TaskQueueItem, WorkflowExecution};
use crate::queue::{self, EnqueueParams, QueueGate, TaskClaim};
use crate::types::{ExecutionId, ShardId};
use diesel_async::{AsyncConnection as _, AsyncPgConnection};
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, PoisonError};
use std::time::{Duration, Instant};
use tokio::sync::{Notify, OwnedSemaphorePermit, Semaphore, mpsc};
use tokio_util::sync::CancellationToken;
use tokio_util::task::TaskTracker;
use tokio_util::task::task_tracker::TaskTrackerToken;

/// The first wait of [`release_start`] after a failed try. It doubles.
const RELEASE_RETRY_MIN: Duration = Duration::from_millis(100);

/// The longest wait of [`release_start`] after a failed try.
const RELEASE_RETRY_MAX: Duration = Duration::from_secs(5);

/// The failed tries of [`release_start`] after shutdown began.
///
/// The lease keeper then gives the claim back, so the drain does not wait
/// for a database that is down.
const RELEASE_TRIES_AT_SHUTDOWN: u32 = 3;

/// The hand-off after which the worker reads the claim before the body.
///
/// A cancel, a terminate or a run deadline can close the row between the
/// commit and the body. A usual hand-off is much shorter than this, so it
/// costs no round trip.
const RECHECK_AFTER: Duration = Duration::from_millis(50);

/// The parts of a [`Worker`] that its eager starts need.
///
/// The decisions of the worker share it. It holds no permit of its own.
pub(super) struct EagerStarts {
    /// The parts that never change.
    pub(super) parts: EagerParts,
    /// The databases that the claim loops claim from.
    claim_targets: AtomicUsize,
    /// The last claim shows that more activity rows wait in the queue.
    backlog: AtomicBool,
    /// Held while one decision reads the free permits and takes its own. Two
    /// decisions then never spend the same spare permits.
    grant: Mutex<()>,
    /// The way to the dispatch loop. `None` while no loop runs. Then no
    /// decision starts a row.
    outbox: Mutex<Option<Outbox>>,
}

/// Sends one committed row to the dispatch loop.
///
/// The type hides [`EagerStart`]. A [`Worker`] holds this value, and clippy
/// would else treat each `Worker` as a guard that must drop early.
type Outbox = Arc<dyn Fn(EagerStart) + Send + Sync>;

/// The fixed parts of an [`EagerStarts`].
pub(super) struct EagerParts {
    /// The worker that claims the rows.
    pub(super) worker_id: String,
    /// The build that this worker runs.
    pub(super) build_id: String,
    /// The queues that this worker serves.
    pub(super) queues: Vec<String>,
    /// The activity slots of the worker.
    pub(super) permits: Arc<Semaphore>,
    /// The permits behind `permits`.
    pub(super) permit_total: usize,
    /// The heartbeat interval of the worker. It bounds the hand-off.
    pub(super) heartbeat_interval: Duration,
    /// Wakes a claim loop that waits for a permit.
    pub(super) capacity_freed: Arc<Notify>,
    /// The claims of this worker instance.
    pub(super) claims: LiveClaims,
    /// Every dispatch body. The drain waits for it.
    pub(super) tracker: TaskTracker,
    /// The shutdown signal of the worker.
    pub(super) shutdown: CancellationToken,
    /// Counts the outcome of each row.
    pub(super) metrics: Arc<dyn crate::telemetry::MetricsRecorder>,
}

impl EagerParts {
    /// The longest hand-off of this worker.
    fn longest_handoff(&self) -> Duration {
        let stale = crate::shard_rules::worker_stale_secs(self.heartbeat_interval);
        worker_handoff(
            self.heartbeat_interval,
            Duration::from_secs(stale.unsigned_abs()),
        )
    }
}

impl std::fmt::Debug for EagerStarts {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("EagerStarts")
            .field("worker_id", &self.parts.worker_id)
            .field("backlog", &self.backlog)
            .finish_non_exhaustive()
    }
}

impl EagerStarts {
    /// The shared state of a worker with these parts.
    pub(super) const fn new(parts: EagerParts) -> Self {
        Self {
            parts,
            claim_targets: AtomicUsize::new(1),
            backlog: AtomicBool::new(false),
            grant: Mutex::new(()),
            outbox: Mutex::new(None),
        }
    }

    /// Record how many databases the claim loops claim from.
    pub(super) fn set_claim_targets(&self, targets: usize) {
        AtomicUsize::store(&self.claim_targets, targets, Ordering::Relaxed);
    }

    /// Record what one claim says about the activity backlog.
    ///
    /// See [`backlog_after`] for the rule and the arguments. A claim of
    /// workflow tasks only (`kind`) says nothing about activities. It runs
    /// while no activity slot is free, so its answer would clear the flag of
    /// [`Self::note_backlog`]. A race between two claim loops keeps the
    /// answer of either one. The next claim corrects it.
    pub(super) fn note_claim(
        &self,
        kind: Option<queue::TaskType>,
        asked: usize,
        claimed: usize,
        activities: usize,
    ) {
        if kind == Some(queue::TaskType::Workflow) {
            return;
        }
        let was = AtomicBool::load(&self.backlog, Ordering::Relaxed);
        let backlog = backlog_after(was, asked, claimed, activities);
        AtomicBool::store(&self.backlog, backlog, Ordering::Relaxed);
    }

    /// Record that a claim loop could not claim an activity row, because no
    /// slot was free.
    pub(super) fn note_backlog(&self) {
        AtomicBool::store(&self.backlog, true, Ordering::Relaxed);
    }

    /// The permits that `wanted` rows can take now.
    fn spare(&self, wanted: usize) -> usize {
        PermitReserve {
            claim_targets: AtomicUsize::load(&self.claim_targets, Ordering::Relaxed),
            total: self.parts.permit_total,
            backlog: AtomicBool::load(&self.backlog, Ordering::Relaxed),
        }
        .grant(self.parts.permits.available_permits(), wanted)
    }

    /// Take permits for up to `wanted` rows. It never waits.
    ///
    /// The permits come from [`PermitReserve::grant`]. The lock excludes the
    /// other decisions only. A claim loop can take permits between the read
    /// and the take. One decision can then use a permit of the reserve, and
    /// the loop waits for the next free one.
    fn take_permits(&self, wanted: usize) -> Vec<OwnedSemaphorePermit> {
        if self.parts.shutdown.is_cancelled() {
            return Vec::new();
        }
        let _one_at_a_time = self.grant.lock().unwrap_or_else(PoisonError::into_inner);
        std::iter::from_fn(|| Arc::clone(&self.parts.permits).try_acquire_owned().ok())
            .take(self.spare(wanted))
            .collect()
    }

    /// Whether a dispatch loop takes the started rows.
    fn is_open(&self) -> bool {
        self.outbox
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .is_some()
    }

    /// Hand a committed row to the dispatch loop.
    ///
    /// With no loop, the row drops here, and its drop gives it back.
    fn hand_over(&self, start: EagerStart) {
        let outbox = self
            .outbox
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .clone();
        if let Some(outbox) = outbox {
            outbox(start);
        }
    }
}

/// Why the rows of a decision are not started, or how many are.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum RowOutcome {
    /// The row started eagerly.
    Started,
    /// The row went to the queue.
    Queued(Refusal),
}

impl RowOutcome {
    /// The label on the `harvest.activity.eager_start` counter.
    const fn label(self) -> &'static str {
        match self {
            Self::Started => crate::eager_start::STARTED_LABEL,
            Self::Queued(refusal) => refusal.label(),
        }
    }
}

/// The eager starts of one decision.
///
/// It lives inside the budgeted future of the decision. A cancelled decision
/// drops it, and the drop settles each row. See the module doc.
pub(super) struct EagerCycle {
    starts: Arc<EagerStarts>,
    pool: DbPool,
    shard: Option<ShardId>,
    /// The claim of the workflow task. The park of an eager decision checks
    /// it.
    claim: TaskClaim,
    crash_strikes: i32,
    /// Set when the decision leaves nothing to claim. Its workflow permit
    /// then does not wake the leader.
    quiet: Arc<AtomicBool>,
    state: Mutex<CycleState>,
}

#[derive(Default)]
struct CycleState {
    /// The reply of the queue gate, with the `BEGIN` of the persist.
    gate: Option<QueueGate>,
    /// The filter before the transaction found no spare permit, so there is
    /// no gate.
    no_capacity: bool,
    /// The rows that the open transaction started.
    held: Vec<EagerStart>,
    outcomes: Vec<RowOutcome>,
    /// The decision left no row to claim.
    nothing_to_claim: bool,
}

impl std::fmt::Debug for EagerCycle {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("EagerCycle")
            .field("claim", &self.claim)
            .finish_non_exhaustive()
    }
}

/// The permits of the rows that one decision starts.
pub(super) struct Picked {
    /// One permit for each started row, in row order.
    permits: Vec<OwnedSemaphorePermit>,
    outcomes: Vec<RowOutcome>,
}

impl Picked {
    /// The number of started rows.
    pub(super) const fn rows(&self) -> usize {
        self.permits.len()
    }
}

impl EagerCycle {
    /// The claim that the park of the decision must still hold, with its
    /// crash strikes.
    pub(super) const fn park_fence(&self) -> queue::ParkFence<'_> {
        queue::ParkFence::new(&self.claim, self.crash_strikes)
    }

    /// The worker that claims the started rows.
    pub(super) fn worker_id(&self) -> &str {
        &self.starts.parts.worker_id
    }

    /// The queue whose gate this decision must read, or `None` when it can
    /// start no row.
    ///
    /// This is a cheap filter before the transaction. [`Self::pick`] decides
    /// each row. A command with a statement of its own turns the start off,
    /// so the locks of the gate never wait behind that statement.
    pub(super) fn queue_to_gate(
        &self,
        registry: &HandlerRegistry,
        commands: &[WorkflowCommand],
    ) -> Option<String> {
        let only_events = commands.iter().all(|command| {
            matches!(
                command,
                WorkflowCommand::ScheduleActivity { .. }
                    | WorkflowCommand::RecordMarker { .. }
                    | WorkflowCommand::RecordSideEffect { .. }
            )
        });
        if !only_events
            || registry.payload_offloader().is_some()
            || crate::replication::FenceRegistry::is_enabled()
            || crate::decision_owner::pinned_decision().is_some()
            || self.starts.parts.shutdown.is_cancelled()
        {
            return None;
        }
        if self.starts.spare(1) == 0 {
            self.lock().no_capacity = true;
            return None;
        }
        commands.iter().find_map(|command| {
            let WorkflowCommand::ScheduleActivity { name, queue, .. } = command else {
                return None;
            };
            let queue = if queue.is_empty() {
                registry.activity(name)?.default_queue.unwrap_or("default")
            } else {
                queue
            };
            self.serves(queue).then(|| queue.to_owned())
        })
    }

    fn serves(&self, queue: &str) -> bool {
        self.starts
            .parts
            .queues
            .iter()
            .any(|served| served == queue)
    }

    /// Keep the reply of the queue gate for [`Self::pick`].
    pub(super) fn set_gate(&self, gate: QueueGate) {
        self.lock().gate = Some(gate);
    }

    /// Choose the rows that start, put them first in `rows`, and take their
    /// permits.
    ///
    /// The other rows keep their order. `None` when no row starts. With no
    /// gate, a decision counts its rows only when permits were the reason.
    pub(super) fn pick(
        &self,
        registry: &HandlerRegistry,
        rows: &mut Vec<EnqueueParams>,
    ) -> Option<Picked> {
        let (gate, no_capacity) = {
            let mut state = self.lock();
            (state.gate.take(), state.no_capacity)
        };
        if gate.is_none() && !no_capacity {
            return None;
        }
        let mut outcomes: Vec<RowOutcome> = rows
            .iter()
            .map(|row| {
                self.refusal(registry, gate.as_ref(), row)
                    .map_or(RowOutcome::Started, RowOutcome::Queued)
            })
            .collect();
        let ready = |outcome: &RowOutcome| *outcome == RowOutcome::Started;
        let permits = self
            .starts
            .take_permits(outcomes.iter().filter(|outcome| ready(outcome)).count());
        let mut left = permits.len();
        for outcome in &mut outcomes {
            if ready(outcome) {
                if left == 0 {
                    *outcome = RowOutcome::Queued(Refusal::NoCapacity);
                } else {
                    left -= 1;
                }
            }
        }
        if permits.is_empty() {
            self.lock().outcomes = outcomes;
            return None;
        }
        let (started, queued): (Vec<_>, Vec<_>) = std::mem::take(rows)
            .into_iter()
            .zip(&outcomes)
            .partition(|(_, outcome)| ready(outcome));
        rows.extend(started.into_iter().chain(queued).map(|(row, _)| row));
        Some(Picked { permits, outcomes })
    }

    /// Why `row` goes to the queue, or `None` when it can start.
    fn refusal(
        &self,
        registry: &HandlerRegistry,
        gate: Option<&QueueGate>,
        row: &EnqueueParams,
    ) -> Option<Refusal> {
        let name = row.activity_name.as_deref().unwrap_or_default();
        #[cfg(feature = "wasm-activities")]
        let sandboxed = registry.wasm_binding(name).is_some();
        #[cfg(not(feature = "wasm-activities"))]
        let sandboxed = false;
        let std = |timeout: Option<jiff::SignedDuration>| {
            timeout.map(|timeout| Duration::try_from(timeout).unwrap_or_default())
        };
        let needs = StartNeeds {
            concurrency_key: row.concurrency_key.is_some(),
            rate_limit: row.rate_limit_key.is_some(),
            fairness_key: row.fairness_key.is_some(),
            session: row.session_id.is_some()
                || crate::context::is_reserved_session_activity_name(name),
            capabilities: row.required_capabilities.is_some(),
            circuit_breaker: registry.circuit_breakers().has_policy(name),
            sandboxed,
            other_build: row
                .required_build_id
                .as_deref()
                .is_some_and(|build| build != self.starts.parts.build_id),
            other_queue: !self.serves(&row.queue_name)
                || gate.is_some_and(|gate| gate.queue != row.queue_name),
            not_registered: registry.activity(name).is_none(),
            start_to_close: std(row.start_to_close),
            heartbeat_timeout: std(row.heartbeat_timeout),
            schedule_to_close: std(row
                .schedule_to_close_at
                .map(|at| at.duration_since(jiff::Timestamp::now()))),
        };
        let held = match gate {
            None => Some(Refusal::NoCapacity),
            Some(gate) if gate.admits(name) => None,
            Some(_) => Some(Refusal::Held),
        };
        needs.refusal().or(held)
    }

    /// Keep the rows that the open transaction started.
    ///
    /// `queued` is true when the decision also wrote a row to claim, or when
    /// a wake raced the park.
    // significant_drop_tightening: the state takes the held rows.
    #[allow(clippy::significant_drop_tightening)]
    pub(super) fn hold(
        &self,
        picked: Picked,
        rows: Vec<TaskQueueItem>,
        written: Instant,
        execution: &WorkflowExecution,
        queued: bool,
    ) {
        let held: Vec<EagerStart> = rows
            .into_iter()
            .zip(picked.permits)
            .map(|(task, permit)| EagerStart {
                row: Some(StartedRow {
                    task,
                    born: BornStarted {
                        written,
                        workflow_id: execution.workflow_id.clone(),
                        workflow_name: execution.workflow_name.clone(),
                        starts: Arc::clone(&self.starts),
                    },
                }),
                permit: Some(permit),
                pool: self.pool.clone(),
                shard: self.shard,
                starts: Arc::clone(&self.starts),
                in_doubt: false,
                _drain_waits: self.starts.parts.tracker.token(),
            })
            .collect();
        let mut state = self.lock();
        state.held = held;
        state.outcomes = picked.outcomes;
        state.nothing_to_claim = !queued;
    }

    /// Note that the transaction wrote a row to claim after [`Self::hold`].
    pub(super) fn note_queued(&self) {
        self.lock().nothing_to_claim = false;
    }

    /// Note that the `COMMIT` goes out now.
    ///
    /// From here on, a drop of a held row gives the row back.
    pub(super) fn arm(&self) {
        for start in &mut self.lock().held {
            start.in_doubt = true;
        }
    }

    /// Hand the rows to the dispatch loop, after the `COMMIT` replied.
    ///
    /// It has no `.await`, so a cancel cannot come between the reply and the
    /// hand-over.
    // significant_drop_tightening: the loop consumes the state.
    #[allow(clippy::significant_drop_tightening)]
    pub(super) fn committed(&self) {
        let state = std::mem::take(&mut *self.lock());
        for outcome in state.outcomes {
            self.starts
                .parts
                .metrics
                .record_activity_eager_start(outcome.label());
        }
        if state.held.is_empty() {
            return;
        }
        AtomicBool::store(&self.quiet, state.nothing_to_claim, Ordering::Relaxed);
        for start in state.held {
            self.starts.hand_over(start);
        }
    }

    fn lock(&self) -> std::sync::MutexGuard<'_, CycleState> {
        self.state.lock().unwrap_or_else(PoisonError::into_inner)
    }
}

/// What the body of an eager row knows from the decision that wrote it.
///
/// The start transaction of a claimed row gives the same facts.
#[derive(Debug)]
pub(super) struct BornStarted {
    /// The instant before the write of the row.
    written: Instant,
    pub(super) workflow_id: String,
    pub(super) workflow_name: String,
    /// The worker that wrote the row.
    starts: Arc<EagerStarts>,
}

/// What the hand-off of an eager row allows.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum HandOff {
    /// The body runs.
    Run,
    /// The claim is lost, so nothing is left to do.
    Lost,
    /// The body must not run. The caller gives the row back with
    /// [`BornStarted::give_back`].
    Late,
}

impl BornStarted {
    /// The time since the write of the row.
    pub(super) fn age(&self) -> Duration {
        self.written.elapsed()
    }

    /// Whether the body of `task` can run now.
    ///
    /// Past the bound a peer can hold the row. The caller then gives it back
    /// with [`Self::give_back`]. After [`RECHECK_AFTER`] it reads the claim, as
    /// the start transaction of a claimed row does.
    pub(super) async fn hand_off(&self, pool: &DbPool, task: &TaskQueueItem) -> HandOff {
        if self.is_late(task) {
            return HandOff::Late;
        }
        if self.age() <= RECHECK_AFTER {
            return HandOff::Run;
        }
        match claim_is_current(pool, task).await {
            Ok(false) => HandOff::Lost,
            // The read can take long too.
            Ok(true) if !self.is_late(task) => HandOff::Run,
            Ok(true) => HandOff::Late,
            Err(error) => {
                tracing::warn!(
                    task_id = %task.id,
                    %error,
                    "failed to check the claim of an eager activity start"
                );
                HandOff::Late
            }
        }
    }

    /// Give the row back on a task of its own.
    ///
    /// The body then ends at once and frees its activity permit. The release
    /// can wait for a database that is down, and no slot waits with it.
    pub(super) fn give_back(self, pool: &DbPool, task: &TaskQueueItem) {
        let (pool, task, starts) = (pool.clone(), task.clone(), self.starts);
        let tracker = starts.parts.tracker.clone();
        tracker.spawn(async move { settle(&pool, &task, &starts.parts).await });
    }

    /// Whether the hand-off of `task` took too long to run the body.
    fn is_late(&self, task: &TaskQueueItem) -> bool {
        let std = |timeout: Option<jiff::SignedDuration>| {
            timeout.map(|timeout| Duration::try_from(timeout).unwrap_or_default())
        };
        let total = task
            .schedule_to_close_at
            .zip(task.started_at)
            .map(|(deadline, started_at)| deadline.duration_since(started_at));
        let timeouts = [
            std(task.start_to_close),
            std(task.heartbeat_timeout),
            std(total),
        ];
        self.age() > handoff_bound(self.starts.parts.longest_handoff(), timeouts)
    }
}

/// Whether the claim of an eager row is still current.
///
/// # Errors
///
/// Returns a pool error or a database error.
async fn claim_is_current(pool: &DbPool, task: &TaskQueueItem) -> HarvestResult<bool> {
    let claim = super::activity_start::claim_of_task(task)?;
    let mut conn = crate::pool::acquire_within_pool_bound(pool).await?;
    queue::claim_is_current(&mut conn, &claim).await
}

/// An activity row that a decision started, with the facts of its body.
struct StartedRow {
    task: TaskQueueItem,
    born: BornStarted,
}

/// The one owner of an eager row, from its write to its dispatch.
///
/// See the module doc for what its drop does.
pub(super) struct EagerStart {
    /// `None` once the dispatch took the row.
    row: Option<StartedRow>,
    permit: Option<OwnedSemaphorePermit>,
    pool: DbPool,
    shard: Option<ShardId>,
    starts: Arc<EagerStarts>,
    /// The `COMMIT` went out, so the row can exist.
    in_doubt: bool,
    /// The drain waits for the row as for a running body.
    _drain_waits: TaskTrackerToken,
}

impl Drop for EagerStart {
    // significant_drop_tightening: the spawned future takes `starts`.
    #[allow(clippy::significant_drop_tightening)]
    fn drop(&mut self) {
        if let Some(permit) = self.permit.take() {
            drop(permit);
            self.starts.parts.capacity_freed.notify_one();
        }
        let Some(row) = self.row.take().filter(|_| self.in_doubt) else {
            return;
        };
        // Outside a runtime, the process ends. Orphan reclaim then takes the
        // row.
        let Ok(runtime) = tokio::runtime::Handle::try_current() else {
            return;
        };
        let pool = self.pool.clone();
        let starts = Arc::clone(&self.starts);
        let tracker = starts.parts.tracker.clone();
        tracker.spawn_on(
            async move { settle(&pool, &row.task, &starts.parts).await },
            &runtime,
        );
    }
}

/// Give back a row that no body runs, and tell the lease keeper so.
async fn settle(pool: &DbPool, task: &TaskQueueItem, parts: &EagerParts) {
    let key = task
        .started_at
        .map(|started_at| (task.id, task.attempt, started_at));
    // At shutdown, a claim that still holds its row joins the ended set. The
    // lease keeper then gives it back.
    let _live = LiveClaim::new(&parts.claims, key, &parts.shutdown);
    if release_start(pool, task, &parts.shutdown).await {
        settle_claim(&parts.claims, key);
    }
}

/// Give the claim of a started row back, so that the queue runs the next
/// attempt. Returns whether the database replied.
///
/// It first locks the execution row, which waits for the end of the decision
/// transaction. A row that is not there, or that a peer holds, stays as it
/// is. The write keeps `attempt`, as the reclaim after a worker crash does.
///
/// It tries again until the database replies. After shutdown began, it stops
/// after [`RELEASE_TRIES_AT_SHUTDOWN`] tries.
async fn release_start(pool: &DbPool, task: &TaskQueueItem, shutdown: &CancellationToken) -> bool {
    let mut wait = RELEASE_RETRY_MIN;
    let mut tries_at_shutdown = 0;
    loop {
        match try_release_start(pool, task).await {
            Ok(released) => {
                tracing::info!(
                    task_id = %task.id,
                    released = released == queue::ClaimWrite::Applied,
                    "gave back an eager activity start that did not run"
                );
                return true;
            }
            Err(error) => tracing::warn!(
                task_id = %task.id,
                %error,
                "failed to give back an eager activity start; trying again"
            ),
        }
        if shutdown.is_cancelled() {
            tries_at_shutdown += 1;
            if tries_at_shutdown >= RELEASE_TRIES_AT_SHUTDOWN {
                return false;
            }
        }
        tokio::time::sleep(wait).await;
        wait = wait.saturating_mul(2).min(RELEASE_RETRY_MAX);
    }
}

/// One try of [`release_start`].
///
/// # Errors
///
/// Returns a pool error or a database error.
async fn try_release_start(
    pool: &DbPool,
    task: &TaskQueueItem,
) -> HarvestResult<queue::ClaimWrite> {
    let (Some(claim), Some(started_at), Some(exec_uuid)) =
        (TaskClaim::of(task), task.started_at, task.workflow_exec_id)
    else {
        return Ok(queue::ClaimWrite::LeaseLost);
    };
    let mut conn = crate::pool::acquire_within_pool_bound(pool).await?;
    Box::pin(conn.transaction::<_, HarvestError, _>(async |conn| {
        super::terminal_persist::lock_execution_state(conn, exec_uuid).await?;
        // A second statement, so its snapshot is newer than the lock.
        queue::release_abandoned_claim(conn, &claim, started_at).await
    }))
    .await
}

/// The part that a dispatched task has in an eager start.
pub(super) enum EagerRole {
    /// The task is a claimed row, and no eager start applies.
    None,
    /// The task is a decision that can start its activities.
    Decision(EagerCycle),
    /// The task is an activity that its decision started.
    Started(BornStarted),
}

/// Read the queue gate of a decision, in the pipeline of its `BEGIN`.
///
/// The lock and the read are two statements, as in a claim. So the read sees
/// each pause that committed before the lock.
///
/// # Errors
///
/// Returns a database error of either statement.
pub(super) async fn send_queue_gate(
    shared: &AsyncPgConnection,
    exec_id: ExecutionId,
    queue: String,
) -> HarvestResult<QueueGate> {
    let (locked, gate) = futures::future::join(
        crate::queue_pause::try_lock_queue_for_claim(shared, &queue),
        queue::read_queue_gate(shared, &queue, exec_id),
    )
    .await;
    let (locked, state) = (locked?, gate?);
    Ok(QueueGate::new(queue, locked && state.open, state.paused))
}

impl Worker {
    /// The eager starts of the decision `task`, or [`EagerRole::None`] when
    /// this worker starts no row eagerly.
    ///
    /// `quiet` is the flag of the workflow permit of the decision.
    pub(super) fn eager_decision(
        &self,
        task: &TaskQueueItem,
        pool: &DbPool,
        shard: Option<ShardId>,
        quiet: &Arc<AtomicBool>,
    ) -> EagerRole {
        if !self.starts_eagerly() || !self.eager.is_open() {
            return EagerRole::None;
        }
        let Some(claim) = TaskClaim::of(task) else {
            return EagerRole::None;
        };
        EagerRole::Decision(EagerCycle {
            starts: Arc::clone(&self.eager),
            pool: pool.clone(),
            shard,
            claim,
            crash_strikes: task.crash_strikes,
            quiet: Arc::clone(quiet),
            state: Mutex::default(),
        })
    }

    /// Whether the settings of this worker allow an eager start.
    ///
    /// A worker whose claims must take one row at a time orders its rows by a
    /// rule that an eager start would skip.
    fn starts_eagerly(&self) -> bool {
        self.config.eager_activity_start && !self.needs_ordered_claims()
    }

    /// Run `body` and dispatch the rows that its decisions start.
    ///
    /// `body` holds the claim loops and the drain. So a row that commits
    /// during the drain still gets its body. After `body` ends, the drop of
    /// each row that is left gives it back.
    pub(super) async fn with_eager_starts(&self, body: impl std::future::Future<Output = ()>) {
        if !self.starts_eagerly() {
            return body.await;
        }
        let (outbox, mut started) = mpsc::unbounded_channel();
        // A send error returns the row, and the row drops with it.
        let outbox: Outbox = Arc::new(move |start| drop(outbox.send(start)));
        let _closes = OutboxOpen::new(&self.eager, outbox);
        tokio::pin!(body);
        loop {
            tokio::select! {
                biased;
                Some(start) = started.recv() => self.dispatch_eager(start),
                () = &mut body => return,
            }
        }
    }

    /// Spawn the body of a committed eager row.
    fn dispatch_eager(&self, mut start: EagerStart) {
        let (Some(row), Some(permit)) = (start.row.take(), start.permit.take()) else {
            return;
        };
        if let Some(shard) = start.shard {
            self.record_shard_dispatched_many(shard, 1);
        }
        self.dispatch_task(
            row.task,
            &start.pool,
            start.shard,
            None,
            Some(permit),
            None,
            Some(row.born),
        );
    }
}

/// Opens the outbox of an [`EagerStarts`] until it drops.
struct OutboxOpen<'a>(&'a EagerStarts);

impl<'a> OutboxOpen<'a> {
    fn new(starts: &'a EagerStarts, outbox: Outbox) -> Self {
        *starts.outbox.lock().unwrap_or_else(PoisonError::into_inner) = Some(outbox);
        Self(starts)
    }
}

impl Drop for OutboxOpen<'_> {
    fn drop(&mut self) {
        *self.0.outbox.lock().unwrap_or_else(PoisonError::into_inner) = None;
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn starts(permits: usize) -> EagerStarts {
        EagerStarts::new(EagerParts {
            worker_id: "worker".to_owned(),
            build_id: "build".to_owned(),
            queues: vec!["default".to_owned()],
            permits: Arc::new(Semaphore::new(permits)),
            permit_total: permits,
            heartbeat_interval: Duration::from_secs(5),
            capacity_freed: Arc::default(),
            claims: LiveClaims::default(),
            tracker: TaskTracker::new(),
            shutdown: CancellationToken::new(),
            metrics: Arc::new(crate::telemetry::NoOpMetrics),
        })
    }

    #[test]
    fn a_workflow_only_claim_keeps_the_backlog_of_a_busy_pool() {
        let starts = starts(16);
        assert_eq!(starts.spare(16), 8, "one permit stays free");
        starts.note_backlog();
        assert_eq!(starts.spare(16), 8, "a quarter stays free");
        let _busy: Vec<_> = (0..10)
            .map(|_| starts.parts.permits.clone().try_acquire_owned().unwrap())
            .collect();
        assert_eq!(starts.spare(16), 2, "4 of the 6 free permits stay");

        starts.note_claim(Some(queue::TaskType::Workflow), 1, 0, 0);
        assert_eq!(starts.spare(16), 2, "the claim could see no activity row");
        starts.note_claim(Some(queue::TaskType::Activity), 1, 0, 0);
        assert_eq!(starts.spare(16), 5, "a short activity claim ends it");
        starts.note_claim(None, 8, 8, 1);
        assert_eq!(starts.spare(16), 2, "a full claim with an activity");
        starts.note_claim(None, 8, 3, 1);
        assert_eq!(starts.spare(16), 5, "a short mixed claim ends it");
    }
}
