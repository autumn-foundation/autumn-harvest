//! Workflow executor -- runs a single workflow function through replay + live execution.
//!
//! The executor builds a [`WorkflowContext`] from the event history, polls the
//! handler until it returns or blocks, and classifies the outcome:
//!
//! - **Completed**: handler returned `Ok(output)`.
//! - **Failed**: handler returned `Err(error)`.
//! - **Suspended**: handler blocked on a parked Harvest future (issue #1797).
//! - **`TaskFailed`**: handler waited on foreign futures for
//!   [`DEADLOCK_TIMEOUT`]. The worker retries the task.
//!
//! This module is pure async logic and does NOT require the `db` feature.

use std::time::Duration;

use serde_json::Value;
use tracing::Instrument;

use crate::context::{
    SharedState, WorkflowCommand, WorkflowContext, WorkflowHistoryPolicy, empty_shared_state,
};
use crate::event::WorkflowEvent;
use crate::info::{QueryHandlerInfo, UpdateHandlerInfo, WorkflowHandlerFn};
use crate::telemetry::{
    ATTR_EXECUTION_ID, ATTR_QUEUE, ATTR_REPLAY, ATTR_SHARD_ID, ATTR_WORKFLOW_ID, MetricsRecorder,
    NoOpMetrics,
};
use crate::types::{ExecutionId, ShardId};

/// The outcome of running a workflow function through the executor.
#[derive(Debug)]
pub enum WorkflowOutcome {
    /// The workflow ran to completion and returned a value.
    Completed {
        /// The final result serialized as JSON.
        output: Value,
        /// Signals delivered into history but never consumed by the workflow
        /// at this terminal outcome, keyed by signal name → occurrence count
        /// (issue #684). The executor's terminal arms compute it from the
        /// driven matcher, the only holder of the authoritative consumed set.
        /// The worker emits `harvest.signal.unhandled` **at the same site and
        /// under the same suppressions as `record_workflow_terminal`** (#519).
        /// That site is downstream of the #603 ND-block gate and the fast-path
        /// pause discard. Empty for every non-terminal-arm construction.
        unhandled_signals: std::collections::BTreeMap<String, u64>,
    },
    /// The workflow function returned an error, or the engine detected
    /// non-determinism.
    ///
    /// Non-determinism includes a cycle that completed or suspended with a
    /// recorded command left unconsumed (issue #1791). In that case
    /// `non_deterministic_details` is `Some`.
    Failed {
        /// The string description of the error encountered.
        error: String,
        /// Structured details if the error is a non-determinism divergence.
        non_deterministic_details: Option<crate::error::NonDeterministicDetails>,
        /// `true` only when this failure is a **contained handler panic** the
        /// engine caught at the dispatch boundary (issue #782), as opposed to an
        /// author-returned `Err`. It drives the worker's non-terminal
        /// panic-retry gate. It is executor-internal and never persisted.
        /// `error` also carries the typed `HandlerPanic` envelope, but the
        /// string alone deliberately does **not** gate retry. An author who
        /// fabricates a `HandlerPanic` error-type string gets
        /// `handler_panic == false` and never enters the panic-retry loop.
        handler_panic: bool,
        /// Unconsumed delivered signals at this terminal outcome (issue #684).
        /// See [`WorkflowOutcome::Completed::unhandled_signals`]. The
        /// `Ok(Err)`, deferred-nd-reroute and skipped-command (issue #1791)
        /// terminal arms populate it. An ND-block outcome
        /// (`non_deterministic_details: Some(_)`) carries it too. The worker's
        /// #603 gate diverts that outcome before the emission site, so it is
        /// never counted.
        unhandled_signals: std::collections::BTreeMap<String, u64>,
    },
    /// The workflow suspended awaiting activity results or timer firings.
    /// The accumulated commands describe what the worker needs to schedule.
    Suspended {
        /// A list of commands representing the side effects (e.g. activities) requested.
        commands: Vec<WorkflowCommand>,
    },
    /// The cycle made no decision, so the workflow **task** failed (issue #1797).
    ///
    /// The handler waited on foreign futures for
    /// [`DEADLOCK_TIMEOUT`](crate::executor::DEADLOCK_TIMEOUT). This is
    /// retryable. The worker discards the cycle's commands, appends no event,
    /// and requeues the task. The run stays `RUNNING`.
    TaskFailed {
        /// Why the task failed.
        error: String,
    },
    /// The workflow signalled `continue_as_new`. The current execution is
    /// terminal. The worker atomically starts a fresh execution with the same
    /// `WorkflowId`, a new `ExecutionId`, and `input` as its payload.
    ContinuedAsNew {
        /// JSON payload to pass to the next iteration of the workflow.
        input: Value,
        /// Registered workflow type the successor runs as (issue #803).
        /// `None` = same type as the predecessor (today's behavior).
        new_workflow_type: Option<String>,
    },
}

/// Longest time a cycle may wait on foreign futures (issue #1797).
///
/// A foreign future is any future that is not a Harvest future, such as a
/// raw `tokio::time::sleep`. The clock starts at the first poll that does not
/// suspend. CPU time before that poll does not count.
/// A cycle that reaches the limit fails the workflow task, which the worker
/// retries. The run itself does not fail.
pub const DEADLOCK_TIMEOUT: Duration = Duration::from_secs(2);

/// Outcome of running a workflow handler future for one executor cycle with
/// panic containment (issue #782).
///
/// Every executor entry point runs the handler through
/// [`run_workflow_handler_cycle`], which wraps every poll in `catch_unwind`.
/// A handler that unwinds (panics) is therefore contained. It does not crash
/// the spawned worker task or leave its `harvest_task_queue` row `RUNNING`.
enum HandlerCycleResult {
    /// The handler returned (`Ok`/`Err`).
    Returned(Result<Value, String>),
    /// The handler is parked on a Harvest future (issue #1797).
    /// This is the normal suspension signal, not an error.
    Suspended,
    /// The handler panicked; the payload was caught and extracted to a message.
    Panicked(String),
    /// The handler was still waiting on a foreign future
    /// [`DEADLOCK_TIMEOUT`] after its first foreign wait (issue #1797).
    /// The workflow task fails and the worker retries it.
    Deadlocked,
}

/// The waker a decision cycle gives the handler (issue #1797).
///
/// It records a wake that fires while the handler is polled. Such a wake
/// means a future is ready, so the cycle polls again before it decides. A
/// `FuturesUnordered` that yields early after two self-woken children is
/// one example. Every wake is also forwarded to the runtime task.
///
/// The poll window closes and is read in one atomic step. A wake from
/// another thread after the poll ends only schedules the next outer poll.
/// It cannot change how the cycle classifies the poll that just ended.
struct CycleWaker {
    /// [`POLL_IDLE`], [`POLL_ACTIVE`] or [`POLL_WOKEN`].
    state: std::sync::atomic::AtomicU8,
    outer: std::sync::Mutex<std::task::Waker>,
}

/// No handler poll is running.
const POLL_IDLE: u8 = 0;
/// A handler poll is running and no wake has fired.
const POLL_ACTIVE: u8 = 1;
/// A wake fired while the handler poll was running.
const POLL_WOKEN: u8 = 2;

impl CycleWaker {
    fn new(outer: &std::task::Waker) -> Self {
        Self {
            state: std::sync::atomic::AtomicU8::new(POLL_IDLE),
            outer: std::sync::Mutex::new(outer.clone()),
        }
    }

    /// Open the poll window.
    fn begin_poll(&self) {
        self.state
            .store(POLL_ACTIVE, std::sync::atomic::Ordering::Release);
    }

    /// Close the poll window. Returns `true` when a wake fired inside it.
    fn end_poll(&self) -> bool {
        self.state
            .swap(POLL_IDLE, std::sync::atomic::Ordering::AcqRel)
            == POLL_WOKEN
    }

    /// Store the runtime task's current waker.
    fn set_outer(&self, outer: &std::task::Waker) {
        let mut slot = self
            .outer
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        if !slot.will_wake(outer) {
            slot.clone_from(outer);
        }
    }
}

impl futures::task::ArcWake for CycleWaker {
    fn wake_by_ref(arc_self: &std::sync::Arc<Self>) {
        // Only a wake inside the poll window counts. Any other wake fails
        // the exchange and just schedules the runtime task.
        let _ = arc_self.state.compare_exchange(
            POLL_ACTIVE,
            POLL_WOKEN,
            std::sync::atomic::Ordering::AcqRel,
            std::sync::atomic::Ordering::Acquire,
        );
        arc_self
            .outer
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .wake_by_ref();
    }
}

/// Run a workflow handler future for one executor cycle, containing any panic.
///
/// # Readiness rule (issue #1797)
///
/// The cycle polls the handler until it returns or until it is blocked.
/// After each `Poll::Pending`, the cycle checks two things in order:
///
/// 1. A wake fired synchronously during the poll: a future is ready. The
///    cycle yields to the runtime and polls again, however many times that
///    takes. A wake that tokio defers to the end of the task poll, such as
///    `tokio::task::yield_now`, is not seen here.
/// 2. Otherwise, a Harvest future is parked: the cycle suspends at once. It
///    does not check a clock.
/// 3. Otherwise, the handler waits on a foreign future. The cycle returns
///    `Pending` to the runtime and polls again when that future wakes it.
///
/// The first poll that does not suspend starts the [`DEADLOCK_TIMEOUT`]
/// clock. A cycle that has still not suspended when the clock expires is
/// deadlocked, for example a future that wakes itself forever. It fails the
/// task, not the run, and never suspends with a partial batch.
///
/// The handler runs in [`tokio::task::unconstrained`]. The coop budget left
/// by earlier work in the worker task would otherwise decide when a ready
/// tokio resource returns `Pending`. The command batch would then depend on
/// that budget. The cost: a handler that loops on always-ready resources
/// never yields, like any other busy loop.
///
/// `catch_unwind` requires `AssertUnwindSafe` because `&WorkflowContext` is not
/// `UnwindSafe`. This is sound because the context is discarded after the
/// cycle, as at the synchronous query and update dispatch sites.
async fn run_workflow_handler_cycle(
    ctx: &WorkflowContext,
    handler: WorkflowHandlerFn,
    input: Value,
) -> HandlerCycleResult {
    use futures::FutureExt as _;
    // Issue #782 (PR #1012 review): contain a panic during future *construction*.
    // The `catch_unwind` below wraps only the future's poll. A hand-written
    // handler can do synchronous work before it returns its boxed future. A
    // panic there escapes the poll-time guard.
    let handler_fut = match crate::error::catch_construct(|| handler(ctx, input)) {
        Ok(fut) => fut,
        Err(message) => return HandlerCycleResult::Panicked(message),
    };
    // Issue #691 (durable mutex): the handler future must outlive the
    // `set_suspending(true)` call in the poll loop. A `MutexGuard` held across
    // the park reads that flag in its `Drop`. If the future dropped first, the
    // guard would push a `ReleaseMutex` and free the lock under a parked
    // holder. The poll loop therefore borrows `guarded`, and `guarded` drops
    // only at the end of this function. A guard dropped mid-poll or at
    // completion still sees `suspending == false` and releases normally.
    let mut guarded = std::pin::pin!(std::panic::AssertUnwindSafe(handler_fut).catch_unwind());
    poll_handler_cycle(ctx, guarded.as_mut()).await
}

/// A handler future that owns its context, so it can outlive one cycle.
///
/// The worker keeps such a future resident between decisions (issue #1798).
/// The output is the handler result, or the payload of a contained panic.
pub(crate) type OwnedHandlerFuture = std::pin::Pin<
    Box<dyn std::future::Future<Output = std::thread::Result<Result<Value, String>>> + Send>,
>;

/// Builds an [`OwnedHandlerFuture`] for `handler` (issue #1798).
///
/// The `async move` block owns an `Arc` of the context and lends it to the
/// handler, so the future is `'static` without `unsafe` code. The handler
/// is constructed inside the first poll. A panic during construction is
/// therefore caught by the same `catch_unwind` as a panic during a poll.
pub(crate) fn owned_handler_future(
    ctx: &std::sync::Arc<WorkflowContext>,
    handler: WorkflowHandlerFn,
    input: Value,
) -> OwnedHandlerFuture {
    use futures::FutureExt as _;
    let ctx = std::sync::Arc::clone(ctx);
    Box::pin(std::panic::AssertUnwindSafe(async move { handler(&ctx, input).await }).catch_unwind())
}

/// Polls a handler future for one cycle under the readiness rule of
/// [`run_workflow_handler_cycle`].
///
/// The caller owns the future and must drop it only after this returns,
/// because a suspension sets `ctx.set_suspending(true)` here (issue #691).
async fn poll_handler_cycle<F>(
    ctx: &WorkflowContext,
    mut guarded: std::pin::Pin<&mut F>,
) -> HandlerCycleResult
where
    F: std::future::Future<Output = std::thread::Result<Result<Value, String>>> + ?Sized,
{
    use std::task::Poll;
    // Armed at the first foreign wait, so CPU time before it does not count.
    let mut deadline = std::pin::pin!(tokio::time::sleep(DEADLOCK_TIMEOUT));
    let mut deadline_armed = false;
    let mut cycle_waker: Option<(std::sync::Arc<CycleWaker>, std::task::Waker)> = None;
    let result = tokio::task::unconstrained(std::future::poll_fn(|cx| {
        let (flag, waker) = cycle_waker.get_or_insert_with(|| {
            let flag = std::sync::Arc::new(CycleWaker::new(cx.waker()));
            let waker = futures::task::waker(std::sync::Arc::clone(&flag));
            (flag, waker)
        });
        flag.set_outer(cx.waker());
        let mut handler_cx = std::task::Context::from_waker(waker);
        flag.begin_poll();
        let polled = guarded.as_mut().poll(&mut handler_cx);
        let woken = flag.end_poll();
        match polled {
            Poll::Ready(Ok(result)) => return Poll::Ready(HandlerCycleResult::Returned(result)),
            Poll::Ready(Err(panic_payload)) => {
                return Poll::Ready(HandlerCycleResult::Panicked(crate::error::panic_message(
                    panic_payload,
                )));
            }
            Poll::Pending => {}
        }
        // The wake also reached the runtime task, so returning `Pending`
        // below polls the handler again.
        if !woken && ctx.has_parked_harvest_future() {
            return Poll::Ready(HandlerCycleResult::Suspended);
        }
        // A future is ready, or only foreign futures are pending. Either way
        // a wake polls this cycle again, bounded by the deadlock timeout.
        if !deadline_armed {
            deadline_armed = true;
            deadline
                .as_mut()
                .reset(tokio::time::Instant::now() + DEADLOCK_TIMEOUT);
        }
        deadline
            .as_mut()
            .poll(cx)
            .map(|()| HandlerCycleResult::Deadlocked)
    }))
    .await;
    // A deadlocked cycle also sets the flag. The worker discards its
    // commands, so a dropped guard must not push a `ReleaseMutex` either.
    if matches!(
        result,
        HandlerCycleResult::Suspended | HandlerCycleResult::Deadlocked
    ) {
        ctx.set_suspending(true);
    }
    result
}

/// The `TaskFailed` error for a deadlocked cycle (issue #1797).
fn deadlock_error() -> String {
    format!(
        "potential deadlock detected: the workflow handler waited {DEADLOCK_TIMEOUT:?} on \
         futures that are not Harvest futures; the workflow task fails and is retried"
    )
}

/// Encode a contained workflow-handler panic message as the typed
/// `harvest_workflow_failure_v1` envelope carrying the engine-reserved
/// [`ERROR_TYPE_HANDLER_PANIC`](crate::failure::ERROR_TYPE_HANDLER_PANIC)
/// class (issue #782).
///
/// The terminal `WorkflowFailed` event and the worker's
/// `HarvestError::WorkflowFailed` carry this string. Operators and
/// result-awaiting callers can then classify a panic without parsing the
/// message. The worker's #523 exclusion guard keys on the error type.
fn encode_workflow_panic(message: String) -> String {
    use crate::failure::{ERROR_TYPE_HANDLER_PANIC, IntoWorkflowErrorString as _, WorkflowFailure};
    WorkflowFailure::new(ERROR_TYPE_HANDLER_PANIC, message)
        .non_retryable()
        .into_workflow_error_payload()
}

/// Caller-supplied metadata for the `harvest.workflow.execute` span, and context
/// inputs the executor threads into [`WorkflowContext`].
pub struct WorkflowExecuteSpanMeta {
    /// Logical workflow name (recorded as `harvest.workflow.id`).
    pub workflow_name: String,
    /// Business-level workflow identifier (e.g. `"subscription-123"`).
    /// Forwarded to [`WorkflowContext`] so [`WorkflowLogger`] can tag events.
    pub workflow_id: String,
    /// Shard identifier (recorded as `harvest.shard.id`).
    pub shard_id: i64,
    /// Task queue name (recorded as `harvest.queue`).
    pub queue_name: String,
    /// The clock of the cycle, when the runtime fixes one (issue #2276). A
    /// live `system_now` then returns it. The SQLite runtime sets it, so the
    /// clock reads of a workflow agree with its timers.
    pub drive_clock: Option<jiff::Timestamp>,
    /// Whether this cycle is a deterministic replay (recorded as `harvest.replay`).
    pub is_replay: bool,
    /// W3C traceparent linking back to the original trace, present only on
    /// replay runs and only when a prior carrier stored a link.
    pub link_traceparent: Option<String>,
    /// The worker build ID of the worker executing this workflow.
    pub build_id: Option<String>,
    /// The effective `execution_timeout` budget for this run (issue #243/#772).
    /// The [`WorkflowContext`] uses it as the deadline fallback and as the
    /// total budget for the deadline-fraction continue-as-new check. `None` when
    /// the workflow has no `execution_timeout`.
    pub execution_timeout: Option<jiff::SignedDuration>,
    /// The authoritative absolute deadline for this run (issue #772), read live
    /// from the execution row's `deadline_at` column.
    ///
    /// `ctx.deadline()` and `ctx.should_continue_as_new()` then use the
    /// **effective** deadline that the timeout scanner enforces. Pause/resume
    /// (#383) and redrive push it past `started_at + execution_timeout`.
    /// `None` = fall back to start + timeout.
    pub deadline_at: Option<jiff::Timestamp>,
    /// The execution id of the parent workflow that spawned this run, or `None`
    /// for a top-level run (issue #698). The worker populates it from the
    /// execution row's `parent_id` column so a child workflow can identify its
    /// spawner via `ctx.info()` / `ctx.parent_execution_id()`.
    pub parent_execution_id: Option<ExecutionId>,
    /// How this run started and its predecessor (issue #2082). The worker reads
    /// it from the `start_source` and `continued_from_exec_id` columns.
    pub start_provenance: crate::types::StartProvenance,
    /// A cancel request that is not yet in the history (issue #2021).
    ///
    /// The SQLite backend stores a cooperative cancel outside the event log.
    /// It appends `WorkflowCancelled` only when it seals the run. This field
    /// lets the body read the request through `ctx.cancellation_reason()`.
    /// A recorded `WorkflowCancelled` event wins. Every other caller passes `None`.
    pub cancellation_reason: Option<String>,
}

/// Classification of a bounded, read-only query-replay drive (issue #612).
///
/// A query drives the workflow handler purely in replay against recorded
/// history. It emits no commands and appends no events. The drive rebuilds the
/// context state that the registered query handlers read. This enum reports
/// where that drive stopped:
///
/// - [`ReachedTerminal`](Self::ReachedTerminal): the handler ran to `Poll::Ready`
///   (`Ok` **or** `Err`), i.e. the full history was drained and the context now
///   reflects the workflow's final reconstructed state.
/// - [`Suspended`](Self::Suspended): the handler blocked on a workflow command
///   (activity/timer/signal) before reaching `Poll::Ready`, i.e. the recorded
///   history is insufficient to reconstruct the final state (pruned/released).
/// - [`TimedOut`](Self::TimedOut): the drive exceeded the supplied deadline
///   before reaching `Poll::Ready` (a workflow spinning on replay).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum QueryReplayOutcome {
    /// The handler reached `Poll::Ready`; the context holds final state.
    ReachedTerminal,
    /// The handler suspended before completing; history is insufficient.
    Suspended,
    /// The drive exceeded the supplied deadline.
    TimedOut,
    /// The workflow handler **panicked** (unwound) during the replay drive
    /// (issue #782). The panic is contained, so the process and request
    /// survive. The reconstructed context state is untrustworthy, so a query
    /// cannot be safely served against it.
    Panicked,
}

/// Returns `true` when `cmd` is a **replay-significant** workflow command.
///
/// Such a command reflects genuine workflow progress or a suspension. A
/// pure-metadata command does not affect replay determinism.
///
/// The pure-metadata exclusions are:
/// - [`UpsertSearchAttributes`](WorkflowCommand::UpsertSearchAttributes) and
///   [`SetCurrentDetails`](WorkflowCommand::SetCurrentDetails): operator-facing
///   metadata, never part of the deterministic command stream.
/// - [`PublishProgress`](WorkflowCommand::PublishProgress): an ephemeral,
///   best-effort live-output side channel (issue #791). It appends nothing to
///   `harvest_events` and is suppressed during replay, so it is replay-neutral
///   by construction.
/// - [`RecordLog`](WorkflowCommand::RecordLog): a durable but purely
///   observational per-execution log line (issue #790). It goes to a separate
///   table, never to `harvest_events`. The same gate as the `tracing` sink
///   suppresses it during replay, so it is replay-neutral by construction.
/// - [`CancelRaceLosers`](WorkflowCommand::CancelRaceLosers): for the
///   timer+signal race shape (issue #600) it is a pure function of resolved
///   history. Recorded order fixes the winner. So every replay re-emits it
///   identically, and it carries no new information.
/// - [`ReleaseMutex`](WorkflowCommand::ReleaseMutex): a durable mutex release
///   (issue #691) is event-less bookkeeping. A dropped [`MutexGuard`] always
///   pushes exactly one release and appends nothing to `harvest_events`. Like
///   `CancelRaceLosers`, every replay re-emits it identically, because the
///   guard reconstructs from the recorded `MutexGranted` anchor. A
///   mutex-holding workflow that ends with the guard dropped must NOT be
///   flagged as "new commands emitted beyond recorded history" on the strict
///   replay path. (Issue #1175: the completing path of canary replay no
///   longer calls this function. It tolerates every command past the
///   frontier.)
/// - A drop release (issue #2193): the `ScheduleActivity` that a dropped
///   `Session` issues. A run that ends first never records it, so a replay of
///   that run must not flag it.
///
/// This is the **single source of truth** for two callers that must agree:
/// - the completion-time "new commands emitted beyond recorded history"
///   non-determinism check in [`run_workflow_with_state`]/[`run_strict_with_ctx`],
///   and
/// - the per-poll **delta** suspension discriminator of the query-replay
///   drivers ([`drive_query_replay`] / [`drive_query_replay_async`]).
///
/// In the drivers, a `Poll::Pending` cycle whose significant command count
/// *increased* is a genuine [`Suspended`](QueryReplayOutcome::Suspended)
/// (case 1). A zero-delta cycle is one of two cases:
/// - a `tokio::task::yield_now()` spin that the driver drives to the deadline
///   (case 2 → [`TimedOut`](QueryReplayOutcome::TimedOut)), or
/// - a command-less cold park such as `await_condition` that suspends at once
///   (case 3 → [`Suspended`](QueryReplayOutcome::Suspended)).
pub(crate) fn is_replay_significant_command(cmd: &WorkflowCommand) -> bool {
    // A run that ends first never records a drop release (issue #2193).
    // A replay of that run issues it as a new command.
    if matches!(
        cmd,
        WorkflowCommand::ScheduleActivity { name, .. }
            if name == crate::context::SESSION_DROP_RELEASE_ACTIVITY_NAME
    ) {
        return false;
    }
    !matches!(
        cmd,
        WorkflowCommand::UpsertSearchAttributes { .. }
            | WorkflowCommand::SetCurrentDetails { .. }
            | WorkflowCommand::PublishProgress { .. }
            | WorkflowCommand::PublishDurableProgress { .. }
            | WorkflowCommand::RecordLog { .. }
            | WorkflowCommand::CancelRaceLosers { .. }
            | WorkflowCommand::ReleaseMutex { .. }
    )
}

/// Waker used by the query-replay drivers ([`drive_query_replay`] /
/// [`drive_query_replay_async`]) to detect a self-wake — a workflow calling
/// `tokio::task::yield_now()`.
///
/// **Out of a tokio runtime** (the pure `#[test]` callers of the sync driver),
/// `yield_now` fires the wake *synchronously* during the poll. The flag is then
/// readable at once. **Inside a runtime** (the real HTTP query path),
/// `yield_now` DEFERS its wake to the scheduler queue. The flag then flips only
/// after the driver itself yields once, the `tokio::task::yield_now().await`
/// "quiet window" in [`drive_query_replay_async`].
///
/// The authoritative "genuine suspension" signal is the per-poll command
/// **delta** ([`WorkflowContext::count_commands`] over
/// [`is_replay_significant_command`]). This flag only separates the two
/// zero-delta cases: self-wake spin and command-less cold park.
struct QueryReplayWaker(std::sync::atomic::AtomicBool);

impl futures::task::ArcWake for QueryReplayWaker {
    fn wake_by_ref(arc_self: &std::sync::Arc<Self>) {
        arc_self.0.store(true, std::sync::atomic::Ordering::Release);
    }
}

/// The classification of a single [`poll_query_step`] cycle — the shared,
/// `!Send`-safe polling primitive both query-replay drivers loop over.
enum DriveStep {
    /// The handler future resolved (`Poll::Ready`): the reconstructed context now
    /// reflects the workflow's final state.
    Ready,
    /// The handler panicked (construction is contained separately by
    /// `catch_construct`); carries the extracted panic message.
    Panicked(String),
    /// `Poll::Pending` with a **positive** per-poll command delta: the handler
    /// emitted ≥1 replay-significant command on this poll, i.e. a genuine
    /// workflow suspension (case 1).
    CommandSuspension,
    /// `Poll::Pending` with a **zero** per-poll command delta.
    ///
    /// `woken == true` is a self-waking `tokio::task::yield_now()` spin (case
    /// 2): keep driving to the deadline. `woken == false` is a command-less
    /// cold park such as `await_condition` (case 3): suspend at once. In a
    /// runtime, tokio defers the `yield_now` wake. The caller must open a
    /// scheduler "quiet window" before it trusts `woken`.
    MaybeSpin { woken: bool },
}

/// Poll the query-replay handler future exactly once and classify the result
/// (issue #612).
///
/// This helper is **pure and synchronous**. It builds the `!Send`
/// [`futures::task::waker_ref`] and [`std::task::Context`] internally and drops
/// them before it returns a plain [`DriveStep`]. That is load-bearing for
/// [`drive_query_replay_async`]. Only `Send` values cross its
/// `yield_now().await`: the `Arc<QueryReplayWaker>` flag, the
/// `Pin<Box<dyn Future + Send>>` handler future, and `&WorkflowContext`.
///
/// `before_significant` is the count of replay-significant commands before
/// this poll. The returned `usize` is the count *after*. The caller threads it
/// forward. `after > before` means this poll emitted a command, which is a
/// genuine suspension.
fn poll_query_step(
    fut: std::pin::Pin<&mut (dyn std::future::Future<Output = Result<Value, String>> + Send)>,
    flag: &std::sync::Arc<QueryReplayWaker>,
    before_significant: usize,
    ctx: &WorkflowContext,
) -> (DriveStep, usize) {
    use std::sync::atomic::Ordering;
    use std::task::Poll;

    // Reset before polling so `flag` reflects only THIS poll's wake activity.
    flag.0.store(false, Ordering::Release);
    let waker = futures::task::waker_ref(flag);
    let mut poll_cx = std::task::Context::from_waker(&waker);
    // Issue #782: contain a workflow-handler panic during the read-only replay
    // drive. Without this, the panic unwinds through the plugin's query handler
    // or axum request task. The process survives, but the request fails with
    // an ungraceful 500. Query replays emit no commands and append no events,
    // so there is nothing to roll back.
    match std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| fut.poll(&mut poll_cx))) {
        Err(panic_payload) => (
            DriveStep::Panicked(crate::error::panic_message(panic_payload)),
            before_significant,
        ),
        Ok(Poll::Ready(_)) => (DriveStep::Ready, before_significant),
        Ok(Poll::Pending) => {
            let after = ctx.count_commands(is_replay_significant_command);
            if after > before_significant {
                (DriveStep::CommandSuspension, after)
            } else {
                (
                    DriveStep::MaybeSpin {
                        woken: flag.0.load(Ordering::Acquire),
                    },
                    after,
                )
            }
        }
    }
}

/// Compute the finite drive deadline for a `timeout` budget.
///
/// `checked_add` guards against a pathologically large `timeout` overflowing
/// `Instant` (which would panic on `+`). `None` means "no representable
/// deadline" → never time out (the drivers skip the deadline check).
fn query_drive_deadline(timeout: Duration) -> Option<std::time::Instant> {
    std::time::Instant::now().checked_add(timeout)
}

/// `true` when the finite `deadline` (if any) has already elapsed.
///
/// Checked BEFORE each poll, so an elapsed (or zero) deadline classifies
/// deterministically as `TimedOut` without a hang. This order is load-bearing.
/// The pure test `past_deadline_classifies_as_timed_out_deterministically`
/// passes `Duration::ZERO` and expects `TimedOut`. Poll-first would break it.
/// A zero-timeout running query therefore classifies as `TimedOut` and does not
/// serve partial state. That parity gap is left on purpose: the default
/// `query_timeout` is 5s, so it is unreachable in practice.
fn query_deadline_elapsed(deadline: Option<std::time::Instant>) -> bool {
    deadline.is_some_and(|d| std::time::Instant::now() >= d)
}

/// The boxed, `Send` handler future a query-replay drive polls.
///
/// The alias keeps [`construct_query_handler_fut`] under clippy's
/// `type_complexity` bar. It has the shape of the return type of
/// [`WorkflowHandlerFn`].
type QueryHandlerFut<'a> =
    std::pin::Pin<Box<dyn std::future::Future<Output = Result<Value, String>> + Send + 'a>>;

/// Construct the handler future for a query-replay drive, containing a
/// construction-phase panic (issue #782 / PR #1012 review).
///
/// A hand-written handler can do synchronous work before it returns its boxed
/// future, and panic there. The poll-time `catch_unwind` in [`poll_query_step`]
/// cannot reach that panic, so the construction call is wrapped too. Query
/// replays emit no commands and append no events, so there is nothing to roll
/// back.
fn construct_query_handler_fut(
    ctx: &WorkflowContext,
    handler: WorkflowHandlerFn,
    input: Value,
) -> Result<QueryHandlerFut<'_>, QueryReplayOutcome> {
    match crate::error::catch_construct(|| handler(ctx, input)) {
        Ok(fut) => Ok(fut),
        Err(message) => {
            tracing::warn!(
                panic = %message,
                "harvest: workflow handler panicked constructing the query replay drive; \
                 containing as a query error (issue #782)"
            );
            Err(QueryReplayOutcome::Panicked)
        }
    }
}

/// Terminal actions shared by both drivers when [`poll_query_step`] resolves the
/// non-spin cases; kept in one place so the sync and async loops agree.
///
/// The `Ready` / `CommandSuspension` / cold-park (`MaybeSpin { woken: false }`)
/// arms all flush push-based signal handlers before returning (issue #612, PR
/// #993). A push-based signal handler (issue #546) can see its target
/// `SignalReceived` become claimable. If no cursor-advancing call picks it up
/// this cycle, that event stays stashed. The caller's
/// `history_has_unconsumed_events()` drift check (`hydrate_ctx_for_query`) runs
/// *after* the drive returns. Without the flush, it would misclassify a
/// truthfully replayed run as 410. The flush is cursor-bound and
/// push-handler-only. So it never consumes a signal that a pull-based
/// `wait_for_signal` or an open signal-or-deadline race still waits on. It is a
/// no-op when no handlers are registered (the common case).
fn finish_query_drive(ctx: &WorkflowContext, outcome: QueryReplayOutcome) -> QueryReplayOutcome {
    ctx.flush_pending_signal_handlers();
    outcome
}

/// Drive a workflow handler future purely in replay **synchronously**, bounded by
/// `timeout`, and classify where it stopped (issue #612).
///
/// This is **read-only**: it never persists anything. The provided `ctx` must
/// already be a replay context (built via
/// [`WorkflowContext::for_replay_with_state_and_history_policy`]) with its query
/// handlers registered. Recorded events resolve synchronously via pre-sent
/// oneshot channels, so the whole history replays without I/O.
///
/// The `Ok`/`Err` return value of the workflow function is intentionally
/// ignored. A `FAILED` run still reconstructs its final internal state, which
/// is what a post-mortem query reads.
///
/// # Sync vs. async
///
/// This synchronous entry point serves the pure `#[test]` callers in
/// `query_terminal_tests.rs`, which run **out of a tokio runtime**. There
/// `tokio::task::yield_now()` fires its wake *synchronously*. The
/// [`QueryReplayWaker`] flag then shows a self-wake spin (case 2) with no
/// scheduler yield. The production caller uses [`drive_query_replay_async`].
/// It opens a scheduler "quiet window" to see tokio's *deferred* `yield_now`
/// wake inside a runtime.
///
/// Suspension is discriminated by the per-poll **command delta**
/// ([`poll_query_step`]), not waker timing:
/// - `CommandSuspension` (≥1 replay-significant command this poll) → `Suspended`.
/// - `MaybeSpin { woken: true }` (self-wake spin) → keep driving to the deadline
///   (→ `TimedOut` → 408). Re-polling still makes progress. The `Pending` of
///   `yield_now` is a one-shot that returns `Ready` on the next poll, whatever
///   its wake. The loop top re-checks the deadline, so no poll runs past
///   `query_timeout`.
/// - `MaybeSpin { woken: false }` (command-less cold park, e.g.
///   `await_condition`) → `Suspended` at once. A RUNNING query over such a park
///   then serves fast and does not burn the whole budget.
#[must_use]
pub fn drive_query_replay(
    ctx: &WorkflowContext,
    handler: WorkflowHandlerFn,
    input: Value,
    timeout: Duration,
) -> QueryReplayOutcome {
    let flag = std::sync::Arc::new(QueryReplayWaker(std::sync::atomic::AtomicBool::new(false)));
    let mut handler_fut = match construct_query_handler_fut(ctx, handler, input) {
        Ok(fut) => fut,
        Err(outcome) => return outcome,
    };

    let deadline = query_drive_deadline(timeout);
    let mut before = 0usize;
    loop {
        if query_deadline_elapsed(deadline) {
            return QueryReplayOutcome::TimedOut;
        }
        let (step, after) = poll_query_step(handler_fut.as_mut(), &flag, before, ctx);
        before = after;
        match step {
            DriveStep::Ready => {
                return finish_query_drive(ctx, QueryReplayOutcome::ReachedTerminal);
            }
            DriveStep::Panicked(message) => {
                tracing::warn!(
                    panic = %message,
                    "harvest: workflow handler panicked during query replay drive; \
                     containing as a query error (issue #782)"
                );
                return QueryReplayOutcome::Panicked;
            }
            // Case 1: a genuine workflow suspension on a durable command.
            DriveStep::CommandSuspension => {
                return finish_query_drive(ctx, QueryReplayOutcome::Suspended);
            }
            DriveStep::MaybeSpin { woken } => {
                if woken {
                    // Case 2: out-of-runtime `yield_now` fired synchronously →
                    // keep driving to the deadline. Yield the OS thread slice, so
                    // a spinning query does not pin a core for the whole budget.
                    std::thread::yield_now();
                } else {
                    // Case 3: command-less cold park (e.g. `await_condition`) →
                    // Suspended immediately.
                    return finish_query_drive(ctx, QueryReplayOutcome::Suspended);
                }
            }
        }
    }
}

/// Async twin of [`drive_query_replay`] for the single production caller
/// (`hydrate_ctx_for_query`), which awaits inside an axum request task (issue
/// #612).
///
/// The classification matches the sync driver except in the zero-command-delta
/// `MaybeSpin` case. **Inside a tokio runtime**, `tokio::task::yield_now()`
/// defers its wake to the scheduler queue. So this driver opens a **quiet
/// window**, exactly one `tokio::task::yield_now().await`, before it trusts the
/// [`QueryReplayWaker`] flag. One scheduler tick flushes the deferred wake queue:
/// - if the flag then reads set, the workflow is a self-waking spin (case 2) →
///   keep driving to the deadline (→ `TimedOut` → 408);
/// - if it stays cold, the workflow parked command-less on an external re-poll
///   that never comes during a query drive (case 3, `await_condition`) →
///   `Suspended` immediately.
///
/// A raw `tokio::time::sleep(d)` in workflow code registers a *timer* waker,
/// not the deferred queue. One `yield_now().await` does not fire it. So it also
/// classifies as case 3 → `Suspended` at once, and does not block the query for
/// `d`. That is correct, because the sleep is a determinism bug anyway.
///
/// # Send-safety
///
/// The `!Send` waker/`Context` are built and dropped inside the synchronous
/// [`poll_query_step`]. So only `Send` values live across the
/// `yield_now().await`: the `Arc<QueryReplayWaker>` flag, the
/// `Pin<Box<dyn Future + Send>>` handler future, `&WorkflowContext`, and a few
/// `Copy` scalars. The returned future is therefore `Send`, as axum requires.
#[must_use]
pub async fn drive_query_replay_async(
    ctx: &WorkflowContext,
    handler: WorkflowHandlerFn,
    input: Value,
    timeout: Duration,
) -> QueryReplayOutcome {
    let flag = std::sync::Arc::new(QueryReplayWaker(std::sync::atomic::AtomicBool::new(false)));
    let mut handler_fut = match construct_query_handler_fut(ctx, handler, input) {
        Ok(fut) => fut,
        Err(outcome) => return outcome,
    };

    let deadline = query_drive_deadline(timeout);
    let mut before = 0usize;
    loop {
        if query_deadline_elapsed(deadline) {
            return QueryReplayOutcome::TimedOut;
        }
        let (step, after) = poll_query_step(handler_fut.as_mut(), &flag, before, ctx);
        before = after;
        match step {
            DriveStep::Ready => {
                return finish_query_drive(ctx, QueryReplayOutcome::ReachedTerminal);
            }
            DriveStep::Panicked(message) => {
                tracing::warn!(
                    panic = %message,
                    "harvest: workflow handler panicked during query replay drive; \
                     containing as a query error (issue #782)"
                );
                return QueryReplayOutcome::Panicked;
            }
            // Case 1: a genuine workflow suspension on a durable command.
            DriveStep::CommandSuspension => {
                return finish_query_drive(ctx, QueryReplayOutcome::Suspended);
            }
            DriveStep::MaybeSpin { woken } => {
                if !woken {
                    // Quiet window: one scheduler tick flushes the deferred
                    // `yield_now` wake queue of tokio. The wake of an in-runtime
                    // spin then reaches the flag. Nothing `!Send` is live here.
                    // `poll_query_step` built and dropped the waker/`Context`, and
                    // the borrow of `handler_fut` ended when it returned.
                    tokio::task::yield_now().await;
                }
                if flag.0.load(std::sync::atomic::Ordering::Acquire) {
                    // Case 2: self-waking spin (`tokio::task::yield_now()` in
                    // workflow code) → keep driving to the deadline (→ 408). The
                    // `yield_now().await` above yielded the runtime this cycle,
                    // so a spinning query never starves other tasks.
                    continue;
                }
                // Case 3: command-less cold park (e.g. `await_condition`) that
                // never self-wakes during a query drive → Suspended at once. A
                // RUNNING query then serves fast and does not burn the budget.
                return finish_query_drive(ctx, QueryReplayOutcome::Suspended);
            }
        }
    }
}

/// How a query on a *terminal* execution should be answered after driving its
/// history through [`drive_query_replay`] (issue #612).
///
/// This is the pure classification the plugin's `hydrate_ctx_for_query` maps to
/// HTTP status codes: [`Serve`](Self::Serve) → 200, [`TimedOut`](Self::TimedOut)
/// → 408, [`HistoryUnavailable`](Self::HistoryUnavailable) → 410.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TerminalQueryDecision {
    /// Serve the query against the reconstructed context (HTTP 200).
    Serve,
    /// The replay exceeded the deadline (HTTP 408).
    TimedOut,
    /// The recorded history cannot be replayed to its terminal seal — it was
    /// pruned by retention or released on reset (HTTP 410).
    HistoryUnavailable,
}

/// Returns `true` when the recorded history reached its **terminal seal** (issue
/// #612).
///
/// A terminal seal is any terminal lifecycle event (`WorkflowCompleted`/
/// `WorkflowFailed`/`WorkflowCancelled`/`WorkflowContinuedAsNew`/
/// `WorkflowResetTerminated`/`WorkflowExecutionTimedOut`, plus the trailing
/// bookkeeping events [`is_terminal_lifecycle`](WorkflowEvent::is_terminal_lifecycle)
/// also classifies) present in the log.
///
/// The append-only event log always seals with the terminal event, so it sits
/// at or near the tail. The scan runs **from the end**, so a sealed history
/// short-circuits in O(1). Trailing bookkeeping events
/// (`ChildWorkflowCascadeApplied`, `WorkflowRetryScheduled`) are themselves
/// terminal-lifecycle, so a last-event-only check would also work today.
/// `rev().any()` also tolerates future non-terminal trailing bookkeeping, and
/// still avoids an O(N) scan in the common sealed case.
///
/// Only meaningful for executions whose DB row is already in a terminal state;
/// callers gate this behind that check.
#[must_use]
pub fn history_reached_terminal_seal(events: &[WorkflowEvent]) -> bool {
    events
        .iter()
        .rev()
        .any(WorkflowEvent::is_terminal_lifecycle)
}

/// Classify how to answer a query on a **terminal** execution (issue #612).
///
/// The inputs are the replay `outcome`, whether the recorded history reached
/// its terminal seal (see [`history_reached_terminal_seal`]), and
/// `has_unconsumed_history`. The last one is `true` when, after the drive, the
/// context still holds **unconsumed non-lifecycle history** (see
/// [`WorkflowContext::history_has_unconsumed_events`]).
///
/// `has_unconsumed_history` is the drift guard (PR #986 follow-up). Suppose
/// the handler settled to a servable state (`ReachedTerminal`, or a
/// `Suspended` run the engine sealed while parked). If recorded non-lifecycle
/// history still remains unmatched, the handler diverged from the history. The
/// workflow code changed since the run executed. The reconstructed state then
/// does **not** match what happened, so every `Serve` is gated on this check
/// and returns [`HistoryUnavailable`](TerminalQueryDecision::HistoryUnavailable)
/// (410) instead. The check comes from
/// [`HistoryMatcher::has_non_lifecycle_unconsumed`](crate::replay::HistoryMatcher::has_non_lifecycle_unconsumed),
/// which **excludes trailing terminal-lifecycle events**. A truthfully replayed
/// completed or sealed-while-parked run has only the terminal seal as its
/// unconsumed tail. It reports `false` and still Serves. That exclusion keeps
/// the sealed-mid-flight shapes below working.
///
/// - [`ReachedTerminal`](QueryReplayOutcome::ReachedTerminal): the context holds
///   the fully reconstructed final state → [`Serve`](TerminalQueryDecision::Serve)
///   (200), **unless** `has_unconsumed_history` (code drift) →
///   [`HistoryUnavailable`](TerminalQueryDecision::HistoryUnavailable) (410).
/// - [`TimedOut`](QueryReplayOutcome::TimedOut) →
///   [`TimedOut`](TerminalQueryDecision::TimedOut) (408): a spinning replay.
/// - [`Suspended`](QueryReplayOutcome::Suspended):
///     - if the history reached a terminal seal **and** no non-lifecycle history
///       remains unconsumed, the engine sealed the run while its function was
///       parked mid-command. The canonical shapes are `CONTINUED_AS_NEW`
///       (`continue_as_new` parks forever), `TIMED_OUT` (incomplete trailing
///       command + `WorkflowExecutionTimedOut`), and a mid-await external/hard
///       `CANCELLED`/`FAILED`. The running-path behaviour applies, so serve the
///       partial state at the recorded terminal point
///       ([`Serve`](TerminalQueryDecision::Serve), 200).
///     - otherwise the history has no terminal lifecycle event (pruned by
///       retention, released on reset, or empty). Or the drifted handler
///       stopped short on a sealed run with non-lifecycle history unconsumed.
///       Return [`HistoryUnavailable`](TerminalQueryDecision::HistoryUnavailable)
///       (410), not a misleading partial or empty answer.
#[must_use]
pub const fn classify_terminal_query(
    outcome: QueryReplayOutcome,
    history_reached_terminal_seal: bool,
    has_unconsumed_history: bool,
) -> TerminalQueryDecision {
    match outcome {
        QueryReplayOutcome::ReachedTerminal => {
            if has_unconsumed_history {
                TerminalQueryDecision::HistoryUnavailable
            } else {
                TerminalQueryDecision::Serve
            }
        }
        QueryReplayOutcome::TimedOut => TerminalQueryDecision::TimedOut,
        QueryReplayOutcome::Suspended => {
            if history_reached_terminal_seal && !has_unconsumed_history {
                TerminalQueryDecision::Serve
            } else {
                TerminalQueryDecision::HistoryUnavailable
            }
        }
        // Issue #782: a handler that panics during the replay drive leaves
        // untrustworthy state, so the context is never served. It maps to
        // `HistoryUnavailable` (410 Gone, permanent), not `TimedOut` (408,
        // retryable). A deterministic panic recurs on every retry.
        QueryReplayOutcome::Panicked => TerminalQueryDecision::HistoryUnavailable,
    }
}

/// Run a workflow function through replay and live execution.
///
/// A handler that blocks on an unresolved activity or timer returns its
/// accumulated commands as `Suspended`.
///
/// A cycle that completes or suspends with a recorded command left
/// unconsumed returns `Failed` with `non_deterministic_details` (issue #1791).
///
/// # Arguments
///
/// * `exec_id` - The execution ID for this workflow run.
/// * `history` - The event history to replay (must start with `WorkflowStarted`).
/// * `handler` - The type-erased workflow handler function.
/// * `input` - The serialized input to pass to the workflow.
pub async fn run_workflow(
    exec_id: ExecutionId,
    history: Vec<WorkflowEvent>,
    handler: WorkflowHandlerFn,
    input: Value,
) -> WorkflowOutcome {
    let (outcome, _pending, _span, _resolved_router) =
        run_workflow_with_state(exec_id, history, handler, input, empty_shared_state(), None).await;
    outcome
}

/// Run one decision cycle against a **caller-supplied** [`WorkflowContext`].
///
/// [`run_workflow`] builds the context itself from `(exec_id, history)`. That
/// leaves no way to use the builder knobs of the context. One example is
/// [`WorkflowContext::with_shard_router`] (issue #956). It resolves child
/// placement without a change to the process-global router that every test in
/// the binary shares.
///
/// Identical to [`run_workflow`] in every other respect: same readiness rule,
/// same panic containment, same outcome mapping.
pub async fn run_workflow_with_context(
    ctx: crate::context::WorkflowContext,
    handler: WorkflowHandlerFn,
    input: Value,
) -> WorkflowOutcome {
    let (outcome, _pending, _span, _resolved_router) =
        drive_workflow(ctx, handler, input, None).await;
    outcome
}

/// Register a candidate's declarative handlers onto a replay context.
///
/// Mirrors the live worker's own registration loop so the two cannot drift; see
/// [`ReplayDeclarativeHandlers`] for why replay must do this at all.
///
/// **Filters by workflow type**, exactly as the worker does. `worker.rs` narrows
/// both registries to the dispatched execution's own type before building the
/// context:
///
/// ```text
/// let wf_name = prepared.execution.workflow_name.as_str();
/// registry.query_handlers.iter().filter(|h| h.workflow == wf_name)
/// registry.update_handlers.iter().filter(|h| h.workflow == wf_name)
/// ```
///
/// A gate gets the *whole* `queries![…]` / `updates![…]` collection of the
/// candidate, with the handlers of every workflow. Unfiltered registration puts
/// the `progress` query of another workflow on this context. A workflow that
/// branches on [`WorkflowContext::list_query_names`] then sees a name the
/// promoted worker never shows it. It fails in **both** directions:
///
/// - false RED — the recorded history came from a worker that *did* filter.
///   The unfiltered replay takes the other branch and reports drift on a
///   workflow nobody changed, which blocks a good release;
/// - false GREEN — a candidate genuinely **dropped** this workflow's own
///   handler, but a same-named handler survives on another workflow. Replay
///   still sees the name and matches history. It certifies a build whose
///   promoted worker takes the other branch.
///
/// Filtering here, not at each of the three call sites, keeps the mirror at
/// one choke point that cannot be forgotten. The name is read off the context,
/// not passed again. Every entry point sets it via `.with_workflow_name(…)`. So
/// the filter value is, by construction, what `ctx.info().workflow_type`
/// reports to the workflow body.
///
/// Deliberately **not** `#[cfg(any(test, feature = "testing"))]`. One of its
/// three callers, `run_workflow_strict`, is an ungated `pub` entry point. The
/// other two, `run_workflow_strict_advancing_clock` and `run_workflow_canary`,
/// are gated on `testing`. Gating this helper broke the build under a bare
/// `--no-default-features`. It matches the gating of everything it touches: the
/// ungated [`ReplayDeclarativeHandlers`] and [`ReplayPayloadLimits`] structs,
/// and the ungated `WorkflowContext::register_declarative_{query,update}_handler`.
///
/// It also installs the candidate's shard router, when there is one. A fresh
/// child spawn with a non-default placement needs it (issue #1995).
pub(crate) fn register_declarative_handlers(
    ctx: WorkflowContext,
    handlers: ReplayDeclarativeHandlers<'_>,
) -> WorkflowContext {
    let ctx = match handlers.router {
        Some(router) => ctx.with_shard_router(router.clone()),
        None => ctx,
    };
    let wf_name = ctx.workflow_type();
    for h in handlers.queries.iter().filter(|h| h.workflow == wf_name) {
        ctx.register_declarative_query_handler(h);
    }
    for h in handlers.updates.iter().filter(|h| h.workflow == wf_name) {
        ctx.register_declarative_update_handler(h);
    }
    ctx
}

/// The candidate build's declarative `#[query]` / `#[update]` handlers, carried
/// into a replay context (issue #798).
///
/// Same class of problem as [`ReplayPayloadLimits`], and the same fix. The live
/// worker registers the declarative handlers of a workflow **before any
/// workflow code runs**. [`WorkflowContext::list_query_names`] merges the
/// declarative map into its result. A workflow that branches on which handlers
/// exist, or that dispatches a query, therefore observes them. They live in no
/// `WorkflowEvent`, so a pure-history replay cannot recover them. Both replay
/// entry points previously ran with empty declarative registries.
///
/// That is wrong in both directions. A candidate that **keeps** a registration
/// of the recorded run is the false-RED direction. Replay takes the other
/// branch and reports drift on code nobody changed, which blocks a good
/// release. A candidate that **adds or removes** one is the false-GREEN
/// direction: the branch the promoted worker takes was never exercised.
///
/// Borrowed, so a caller can pass a registry it already holds. `Copy`, so
/// threading it through the three entry points costs nothing. The
/// [`Default`] is two empty slices, which is byte-for-byte the behavior of every
/// caller that registers none.
#[derive(Debug, Clone, Copy, Default)]
pub struct ReplayDeclarativeHandlers<'a> {
    /// Declarative query handlers to register before the workflow body runs.
    pub queries: &'a [&'a crate::info::QueryHandlerInfo],
    /// Declarative update handlers to register before the workflow body runs.
    pub updates: &'a [&'a crate::info::UpdateHandlerInfo],
    /// The candidate worker's shard router. `None` leaves the context on the
    /// process-global router, as before.
    pub router: Option<&'a crate::shard::ShardRouter>,
    /// How the replayed run started (issue #2082). The row holds it, not the
    /// history, so a replay needs it to reach the same branch as the live run.
    pub start_provenance: crate::types::StartProvenance,
}

/// The **candidate** worker's payload limits, applied to a replay context.
///
/// These live in no `WorkflowEvent`, so a pure-history replay cannot recover
/// them from a fixture. The live worker supplies its own configured caps from
/// `BuiltHarvest`. Both replay entry points previously left them at the library
/// defaults. A replay gate then answered the wrong question. The caps are
/// candidate configuration, exactly like `build_id` and `history_policy`. A
/// build that changes one is precisely what a gate vets.
///
/// The cap is consulted only where a dispatch is *not* already in recorded
/// history (`HistoryMatch::NoMatch`). That is the frontier, where an in-flight
/// fixture lands. A candidate that **lowers** a cap is the false-GREEN
/// direction: replay accepts an input the promoted worker will reject with
/// `PayloadTooLarge`. A candidate that configures an **offload threshold**
/// (issue #524) is the false-RED direction. An over-threshold payload is
/// offloaded, not capped. A gate that knows the cap but not the threshold
/// reports drift that will never happen.
///
/// One value, not four loose parameters, gives the strict and canary replay
/// paths a single carry-through site, so they cannot drift apart. The same
/// reason applies to [`FixtureReplayDefaults`](crate::testing).
///
/// [`Default`] is the library defaults plus no offload threshold, which is
/// byte-for-byte the behavior of every caller that does not configure limits.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ReplayPayloadLimits {
    /// Caps activity inputs at schedule time.
    pub max_activity_input: u64,
    /// Caps signal payloads.
    pub max_signal_payload: u64,
    /// Caps child-workflow inputs and side-effect values.
    pub max_workflow_input: u64,
    /// When set, a payload larger than this is offloaded (#524) rather than
    /// capped, so the cap above is not enforced against it.
    pub offload_threshold: Option<u64>,
}

impl Default for ReplayPayloadLimits {
    fn default() -> Self {
        Self {
            max_activity_input: crate::builder::DEFAULT_MAX_ACTIVITY_INPUT_BYTES,
            max_signal_payload: crate::builder::DEFAULT_MAX_SIGNAL_PAYLOAD_BYTES,
            max_workflow_input: crate::builder::DEFAULT_MAX_WORKFLOW_INPUT_BYTES,
            offload_threshold: None,
        }
    }
}

/// Like [`run_workflow`] but runs in strict replay mode.
///
/// Uses [`WorkflowContext::for_replay_strict`] so that activity and local-activity
/// dispatch additionally compare input payloads against the recorded history,
/// returning a non-determinism error on any mismatch.  This is used by
/// [`WorkflowReplayer`](crate::testing::WorkflowReplayer) to catch
/// input-changing code changes before deployment.
#[allow(clippy::implicit_hasher, clippy::too_many_arguments)]
pub async fn run_workflow_strict(
    exec_id: ExecutionId,
    history: Vec<WorkflowEvent>,
    handler: WorkflowHandlerFn,
    input: Value,
    state: SharedState,
    context_headers: std::collections::HashMap<String, String>,
    metrics: std::sync::Arc<dyn MetricsRecorder>,
    execution_timeout: Option<jiff::SignedDuration>,
    // Issue #772: the per-execution live effective `deadline_at`, shifted by
    // pause/resume and redrive. The internal continue-as-new budget check then
    // uses the deadline that the timeout scanner enforces. `None` falls back to
    // `start + execution_timeout` (the file/JSON replay path).
    deadline_at: Option<jiff::Timestamp>,
    // Issue #698: the spawning parent's execution id. It lives in no
    // `WorkflowEvent`, so a pure-history replay cannot recover it.
    // `WorkflowReplayer::with_parent_execution_id` threads it here. A child that
    // branches command-affecting control flow on `ctx.info().parent_execution_id`
    // then replays deterministically. `None` models a top-level run.
    parent_execution_id: Option<ExecutionId>,
    // Issue #698: the logical workflow type name and the business-level
    // `workflow_id`. The snapshot / DB row already carries the type name as the
    // handler-lookup key (mechanism 1). `workflow_id` is an added field
    // (mechanism 2). Neither lives in a `WorkflowEvent` that `ctx.info()` reads.
    // The executor sets them on the live context via span_meta. So a
    // pure-history replay must apply them here. Otherwise, a workflow that
    // branches on `ctx.info().workflow_type` / `ctx.info().workflow_id`, or
    // embeds either in an activity input, false-reports non-determinism.
    // `workflow_id` is `None` for a raw-events fixture with no id.
    workflow_name: String,
    workflow_id: Option<String>,
    // Issue #798: the execution's task queue
    // (`harvest_workflow_executions.queue_name`). The live worker sets it from
    // the task row via span_meta. It lives in no `WorkflowEvent`, so a
    // pure-history replay must apply it here. Otherwise, a workflow that
    // branches on `ctx.queue_name()`, or embeds it in an activity input,
    // replays under `""` and false-reports non-determinism. `None` (a legacy
    // fixture that carries no queue) keeps the prior empty-string default.
    queue_name: Option<String>,
    // Issue #798: the build id `ctx.build_id()` reports.
    //
    // Unlike every other value threaded here, this is **not** a recorded
    // per-execution row value. The live worker supplies its *own configured*
    // `WorkerConfig::build_id` through span_meta. It never uses the recorded
    // `assigned_build_id` of the execution. So for a replay gate, the correct
    // value is the id of the **candidate** build, which the worker about to be
    // promoted reports. The caller supplies it uniformly. A fixture-sourced id
    // would replay under the *old* build and hide the candidate-only
    // divergence that the gate exists to find. `None` (the default) keeps the
    // prior behavior of reporting no build id.
    build_id: Option<String>,
    // Issue #614: the history policy of the runtime registry
    // (`registry.history_policy()`, threaded by the worker). A strict/diagnosis
    // replay of a workflow that branches on `ctx.should_continue_as_new()` then
    // stays byte-faithful to the live worker and does not use the default
    // policy. `WorkflowHistoryPolicy::default()` preserves prior behavior.
    history_policy: WorkflowHistoryPolicy,
    // Issue #798: the **candidate** worker's payload limits (see
    // [`ReplayPayloadLimits`]).
    payload_limits: ReplayPayloadLimits,
    // Issue #798: the candidate's declarative `#[query]` / `#[update]` handlers
    // (see [`ReplayDeclarativeHandlers`]).
    declarative_handlers: ReplayDeclarativeHandlers<'_>,
) -> WorkflowOutcome {
    let ctx = WorkflowContext::for_replay_strict_with_state(exec_id, history, state)
        .with_context_headers(context_headers)
        .with_execution_timeout(execution_timeout)
        .with_deadline(deadline_at)
        .with_parent_execution_id(parent_execution_id)
        .with_start_provenance(declarative_handlers.start_provenance)
        .with_workflow_name(workflow_name)
        .with_workflow_id(workflow_id.unwrap_or_default())
        .with_queue_name(queue_name.unwrap_or_default())
        .with_build_id(build_id)
        .with_history_policy(history_policy)
        .with_payload_caps(
            payload_limits.max_activity_input,
            0,
            payload_limits.max_signal_payload,
            payload_limits.max_workflow_input,
        )
        .with_payload_offload_threshold(payload_limits.offload_threshold)
        .with_metrics(metrics);

    // Mirror the live worker: register declarative handlers before any workflow
    // code runs. A body that branches on `ctx.list_query_names()` then sees the
    // registrations of the candidate, not an empty registry.
    let ctx = register_declarative_handlers(ctx, declarative_handlers);
    run_strict_with_ctx(exec_id, ctx, handler, input).await
}

/// Like [`run_workflow_strict`] but enables the advancing virtual clock (issue #526).
///
/// Used by [`WorkflowReplayer::with_advancing_timer_clock`] so that
/// `replay_check` on a [`TestRunOutcome`](crate::testing::TestRunOutcome) can
/// verify time-branching workflows without false non-determinism failures.
#[cfg(any(test, feature = "testing"))]
#[allow(clippy::implicit_hasher, clippy::too_many_arguments)]
pub(crate) async fn run_workflow_strict_advancing_clock(
    exec_id: ExecutionId,
    history: Vec<WorkflowEvent>,
    handler: WorkflowHandlerFn,
    input: Value,
    state: SharedState,
    context_headers: std::collections::HashMap<String, String>,
    metrics: std::sync::Arc<dyn MetricsRecorder>,
    execution_timeout: Option<jiff::SignedDuration>,
    // Issue #772: per-execution live effective `deadline_at` (see
    // [`run_workflow_strict`]).
    deadline_at: Option<jiff::Timestamp>,
    // Issue #698: the spawning parent's execution id (see [`run_workflow_strict`]).
    parent_execution_id: Option<ExecutionId>,
    // Issue #698: workflow type name / business `workflow_id` (see
    // [`run_workflow_strict`]).
    workflow_name: String,
    workflow_id: Option<String>,
    // Issue #798: the execution's task queue (see [`run_workflow_strict`]).
    queue_name: Option<String>,
    // Issue #798: the candidate build id (see [`run_workflow_strict`] for why
    // this is a caller-supplied value rather than one sourced from the fixture).
    build_id: Option<String>,
    // Issue #614: the runtime registry's history policy (see [`run_workflow_strict`]).
    // `WorkflowHistoryPolicy::default()` preserves prior behavior.
    history_policy: WorkflowHistoryPolicy,
    // Issue #798: the **candidate** worker's payload limits (see
    // [`ReplayPayloadLimits`]).
    payload_limits: ReplayPayloadLimits,
    // Issue #798: the candidate's declarative `#[query]` / `#[update]` handlers
    // (see [`ReplayDeclarativeHandlers`]).
    declarative_handlers: ReplayDeclarativeHandlers<'_>,
) -> WorkflowOutcome {
    let ctx = WorkflowContext::for_replay_strict_with_state(exec_id, history, state)
        .with_context_headers(context_headers)
        .with_advancing_timer_clock()
        .with_execution_timeout(execution_timeout)
        .with_deadline(deadline_at)
        .with_parent_execution_id(parent_execution_id)
        .with_start_provenance(declarative_handlers.start_provenance)
        .with_workflow_name(workflow_name)
        .with_workflow_id(workflow_id.unwrap_or_default())
        .with_queue_name(queue_name.unwrap_or_default())
        .with_build_id(build_id)
        .with_history_policy(history_policy)
        .with_payload_caps(
            payload_limits.max_activity_input,
            0,
            payload_limits.max_signal_payload,
            payload_limits.max_workflow_input,
        )
        .with_payload_offload_threshold(payload_limits.offload_threshold)
        .with_metrics(metrics);

    // Mirror the live worker: register declarative handlers before any workflow
    // code runs. A body that branches on `ctx.list_query_names()` then sees the
    // registrations of the candidate, not an empty registry.
    let ctx = register_declarative_handlers(ctx, declarative_handlers);
    run_strict_with_ctx(exec_id, ctx, handler, input).await
}

/// Inner body shared by [`run_workflow_strict`] and
/// [`run_workflow_strict_advancing_clock`].  The caller builds the context
/// (including any advancing-clock opt-in) and passes it here.
#[allow(clippy::too_many_lines)]
async fn run_strict_with_ctx(
    exec_id: ExecutionId,
    ctx: WorkflowContext,
    handler: WorkflowHandlerFn,
    input: Value,
) -> WorkflowOutcome {
    // ADR-0001 §2.1: strict mode is always a replay cycle.
    let span = tracing::info_span!(
        "harvest.workflow.execute",
        "otel.kind" = "internal",
        { ATTR_EXECUTION_ID } = %exec_id,
        { ATTR_REPLAY } = true,
    );

    async {
        // Issue #782: run the handler with panic containment. A contained panic
        // short-circuits to a typed HandlerPanic `Failed` outcome, discarding
        // the panicked cycle's commands (there are none to drain here).
        let cycle_result = match run_workflow_handler_cycle(&ctx, handler, input).await {
            HandlerCycleResult::Returned(result) => Ok(result),
            HandlerCycleResult::Suspended => Err(()),
            HandlerCycleResult::Deadlocked => {
                return WorkflowOutcome::TaskFailed {
                    error: deadlock_error(),
                };
            }
            HandlerCycleResult::Panicked(message) => {
                return WorkflowOutcome::Failed {
                    error: encode_workflow_panic(message),
                    non_deterministic_details: None,
                    handler_panic: true,
                    unhandled_signals: std::collections::BTreeMap::new(),
                };
            }
        };
        match cycle_result {
            // An infallible built-in primitive (system_now/new_uuid/random_*) may
            // have absorbed a divergence and returned a fallback value (issue #384);
            // surface it before the other completion checks.
            Ok(Ok(output)) => ctx.take_deferred_nd_error().map_or_else(
                || {
                    // Issue #546 post-ship hardening: flush each push-based signal
                    // handler whose target became claimable but that no
                    // cursor-advancing call picked up this cycle. This runs BEFORE
                    // the unconsumed-history check below. A signal that a handler
                    // would have claimed is then never taken for unconsumed history.
                    ctx.flush_pending_signal_handlers();
                    if ctx.history_has_unconsumed_events() {
                        let nd = ctx.take_nd_details().or_else(|| {
                            Some(crate::error::NonDeterministicDetails {
                                event_index: i32::try_from(ctx.replay_position()).ok(),
                                expected: Some("<end of history>".to_string()),
                                actual: Some("<workflow returned early>".to_string()),
                                workflow_type: Some(ctx.workflow_type().to_string()),
                                build_id: ctx.build_id().map(String::from),
                            })
                        });
                        WorkflowOutcome::Failed {
                            error: "non-deterministic replay: early completion mismatch: \
                                    expected <end of history>, got <workflow returned early>"
                                .to_string(),
                            non_deterministic_details: nd,
                            handler_panic: false,
                            unhandled_signals: std::collections::BTreeMap::new(),
                        }
                    } else if ctx.at_terminal_failure_frontier() || ctx.at_cancel_seal_frontier() {
                        // Issue #952: a terminal `WorkflowFailed` seals the
                        // recorded history. It stops at the failure point and
                        // has nothing to compare a post-failure command against.
                        // A build that FIXED the failing check (a raised payload
                        // cap, a now-registered handler) runs past that point and
                        // completes. That is the fix working, not drift, so the
                        // deploy gate must not report it. Drift before the
                        // failure point is still caught. Every recorded event the
                        // code REACHED was matched positionally above. This arm
                        // runs only after `history_has_unconsumed_events()` came
                        // back false, so nothing recorded was skipped either.
                        //
                        // Issue #3098: a `WorkflowCancelled` seal stops the
                        // history the same way. A cancel can end a run whose
                        // last cycle returned, but rolled back over the quota
                        // of its detached child. The replay emits that child
                        // start again, with no recorded event to compare.
                        WorkflowOutcome::Completed {
                            output,
                            unhandled_signals: std::collections::BTreeMap::new(),
                        }
                    } else if ctx
                        .drain_commands()
                        .iter()
                        .any(is_replay_significant_command)
                    {
                        // New commands emitted after history was fully consumed (e.g. a
                        // newly-added version() or side_effect() call on an old history).
                        let nd = ctx.take_nd_details().or_else(|| {
                            Some(crate::error::NonDeterministicDetails {
                                event_index: i32::try_from(ctx.replay_position()).ok(),
                                expected: Some("<no new commands>".to_string()),
                                actual: Some("<new commands emitted>".to_string()),
                                workflow_type: Some(ctx.workflow_type().to_string()),
                                build_id: ctx.build_id().map(String::from),
                            })
                        });
                        WorkflowOutcome::Failed {
                            error: "non-deterministic replay: new commands emitted beyond \
                                    recorded history"
                                .to_string(),
                            non_deterministic_details: nd,
                            handler_panic: false,
                            unhandled_signals: std::collections::BTreeMap::new(),
                        }
                    } else {
                        WorkflowOutcome::Completed {
                            output,
                            unhandled_signals: std::collections::BTreeMap::new(),
                        }
                    }
                },
                |nd| {
                    let details = ctx.take_nd_details();
                    WorkflowOutcome::Failed {
                        error: format!("non-deterministic replay: {nd}"),
                        non_deterministic_details: details,
                        handler_panic: false,
                        unhandled_signals: std::collections::BTreeMap::new(),
                    }
                },
            ),
            // A primitive may have drifted before the workflow returned Err from
            // its own logic; prefer the non-determinism error (issue #384).
            Ok(Err(error)) => {
                // See the `Ok(Ok(output))` arm above (issue #546).
                ctx.flush_pending_signal_handlers();
                let details = ctx.take_nd_details();
                ctx.take_deferred_nd_error().map_or(
                    WorkflowOutcome::Failed {
                        error,
                        non_deterministic_details: details.clone(),
                        handler_panic: false,
                        unhandled_signals: std::collections::BTreeMap::new(),
                    },
                    |nd| WorkflowOutcome::Failed {
                        error: format!("non-deterministic replay: {nd}"),
                        non_deterministic_details: details,
                        handler_panic: false,
                        unhandled_signals: std::collections::BTreeMap::new(),
                    },
                )
            }
            Err(()) => {
                // A plain-value built-in primitive (system_now/new_uuid/random_*)
                // may have recorded a divergence before the workflow parked on an
                // await point. Fail the execution now rather than suspending from
                // a non-deterministic state (issue #384).
                if let Some(nd) = ctx.take_deferred_nd_error() {
                    let details = ctx.take_nd_details();
                    return WorkflowOutcome::Failed {
                        error: format!("non-deterministic replay: {nd}"),
                        non_deterministic_details: details,
                        handler_panic: false,
                        unhandled_signals: std::collections::BTreeMap::new(),
                    };
                }
                // A park that left recorded history unconsumed is a genuine
                // divergence: the candidate build stopped short of an event the
                // recorded run produced. The canary path (`run_workflow_canary`
                // below) has the identical check.
                //
                // Issue #952 made this explicit. Strict replay used to rely on
                // `outcome_to_report` mapping EVERY `Suspended` outcome to
                // `NonDeterminismDetected`. An early park and a park at the live
                // frontier then looked the same, and both reported. Now a park on
                // a failing-tail history reports `ReplaySucceeded`. The failing
                // cycle never suspended, so parking where it failed is faithful.
                // So the early park must be separated HERE, where the matcher is
                // in scope. `outcome_to_report` sees only the event list and
                // cannot tell the two apart. The `InProgress` arms of
                // `spawn_child_workflow_raw` / `execute_local_activity_raw` /
                // the child- and signal-race twins make no inline ND decision.
                // They fall through to this park. So this is the one place that
                // catches a build which dropped a later command.
                if ctx.history_has_unconsumed_events() {
                    let nd = ctx.take_nd_details().or_else(|| {
                        Some(crate::error::NonDeterministicDetails {
                            event_index: i32::try_from(ctx.replay_position()).ok(),
                            expected: Some("<consume all history>".to_string()),
                            actual: Some("<workflow suspended early>".to_string()),
                            workflow_type: Some(ctx.workflow_type().to_string()),
                            build_id: ctx.build_id().map(String::from),
                        })
                    });
                    return WorkflowOutcome::Failed {
                        error: "non-deterministic replay: workflow suspended before all history \
                                events were replayed"
                            .to_string(),
                        non_deterministic_details: nd,
                        handler_panic: false,
                        unhandled_signals: std::collections::BTreeMap::new(),
                    };
                }
                let mut commands = ctx.drain_commands();
                if let Some(idx) = commands
                    .iter()
                    .rposition(|cmd| matches!(cmd, WorkflowCommand::ContinueAsNew { .. }))
                    && let WorkflowCommand::ContinueAsNew {
                        input,
                        new_workflow_type,
                    } = commands.swap_remove(idx)
                {
                    return WorkflowOutcome::ContinuedAsNew {
                        input,
                        new_workflow_type,
                    };
                }
                WorkflowOutcome::Suspended { commands }
            }
        }
    }
    .instrument(span)
    .await
}

/// Run a workflow function through replay canary mode.
///
/// Simulates workflow execution under strict replay, but utilizing a canary
/// context. If execution reaches the end of the recorded history and suspends,
/// it returns `WorkflowOutcome::Suspended` rather than a non-determinism error.
/// If it suspends *before* all events in history are processed, it fails.
///
/// The same frontier tolerance applies if execution instead *completes*
/// (issue #1175). A command emitted after recorded history is fully consumed
/// is forward progress, not drift. The park and return paths agree on that.
///
/// Gated like [`run_workflow_strict_advancing_clock`]. Its one caller is the
/// `testing` module, so an ungated build reports it as dead code.
#[cfg(any(test, feature = "testing"))]
#[allow(
    clippy::implicit_hasher,
    clippy::too_many_lines,
    clippy::too_many_arguments
)]
pub(crate) async fn run_workflow_canary(
    exec_id: ExecutionId,
    history: Vec<WorkflowEvent>,
    handler: WorkflowHandlerFn,
    input: Value,
    state: SharedState,
    context_headers: std::collections::HashMap<String, String>,
    metrics: std::sync::Arc<dyn MetricsRecorder>,
    execution_timeout: Option<jiff::SignedDuration>,
    // Issue #772: per-execution live effective `deadline_at` (see
    // [`run_workflow_strict`]).
    deadline_at: Option<jiff::Timestamp>,
    // Issue #698: the spawning parent's execution id (see [`run_workflow_strict`]).
    // `run_canary` reads it from the `parent_id` column of the sampled row.
    parent_execution_id: Option<ExecutionId>,
    // Issue #698: workflow type name / business `workflow_id` (see
    // [`run_workflow_strict`]). `run_canary` reads both from the sampled
    // `harvest_workflow_executions` row.
    workflow_name: String,
    workflow_id: Option<String>,
    // Issue #798: the execution's task queue (see [`run_workflow_strict`]).
    // `run_canary` reads it from the `queue_name` column of the sampled row.
    // The deploy replay canary and the in-flight replay-drift gate need it.
    queue_name: Option<String>,
    // Issue #798: the **candidate** build id (see [`run_workflow_strict`]).
    //
    // Deliberately *not* sourced from the `assigned_build_id` of the sampled
    // row. The live worker reports its own configured build. This canary and the
    // in-flight drift gate answer "what will the build I am about to promote do
    // with these histories?". The recorded build would take the historical
    // branch and report clean for candidate-only code that diverges on promotion.
    build_id: Option<String>,
    // Issue #614: the history policy of the runtime registry (see
    // [`run_workflow_strict`]).
    history_policy: WorkflowHistoryPolicy,
    // Issue #798: the **candidate** worker's payload limits (see
    // [`ReplayPayloadLimits`]).
    payload_limits: ReplayPayloadLimits,
    // Issue #798: the candidate's declarative `#[query]` / `#[update]` handlers
    // (see [`ReplayDeclarativeHandlers`]).
    declarative_handlers: ReplayDeclarativeHandlers<'_>,
) -> WorkflowOutcome {
    let ctx = WorkflowContext::for_replay_canary_with_state(exec_id, history, state)
        .with_context_headers(context_headers)
        .with_execution_timeout(execution_timeout)
        .with_deadline(deadline_at)
        .with_parent_execution_id(parent_execution_id)
        .with_start_provenance(declarative_handlers.start_provenance)
        .with_workflow_name(workflow_name)
        .with_workflow_id(workflow_id.unwrap_or_default())
        .with_queue_name(queue_name.unwrap_or_default())
        .with_build_id(build_id)
        .with_history_policy(history_policy)
        .with_payload_caps(
            payload_limits.max_activity_input,
            0,
            payload_limits.max_signal_payload,
            payload_limits.max_workflow_input,
        )
        .with_payload_offload_threshold(payload_limits.offload_threshold)
        .with_metrics(metrics);

    // Mirror the live worker: register declarative handlers before any workflow
    // code runs. A body that branches on `ctx.list_query_names()` then sees the
    // registrations of the candidate, not an empty registry.
    let ctx = register_declarative_handlers(ctx, declarative_handlers);

    let span = tracing::info_span!(
        "harvest.workflow.execute",
        "otel.kind" = "internal",
        { ATTR_EXECUTION_ID } = %exec_id,
        { ATTR_REPLAY } = true,
    );

    async {
        // Issue #782: run the handler with panic containment (see
        // `run_strict_with_ctx` for rationale). A contained panic short-circuits
        // to a typed HandlerPanic `Failed` outcome.
        let cycle_result = match run_workflow_handler_cycle(&ctx, handler, input).await {
            HandlerCycleResult::Returned(result) => Ok(result),
            HandlerCycleResult::Suspended => Err(()),
            HandlerCycleResult::Deadlocked => {
                return WorkflowOutcome::TaskFailed {
                    error: deadlock_error(),
                };
            }
            HandlerCycleResult::Panicked(message) => {
                return WorkflowOutcome::Failed {
                    error: encode_workflow_panic(message),
                    non_deterministic_details: None,
                    handler_panic: true,
                    unhandled_signals: std::collections::BTreeMap::new(),
                };
            }
        };
        match cycle_result {
            Ok(Ok(output)) => ctx.take_deferred_nd_error().map_or_else(
                || {
                    // Issue #546 post-ship hardening: flush each push-based signal
                    // handler whose target became claimable but that no
                    // cursor-advancing call picked up this cycle. This runs BEFORE
                    // the unconsumed-history check below. A signal that a handler
                    // would have claimed is then never taken for unconsumed history.
                    ctx.flush_pending_signal_handlers();
                    if ctx.history_has_unconsumed_events() {
                        let nd = ctx.take_nd_details().or_else(|| {
                            Some(crate::error::NonDeterministicDetails {
                                event_index: i32::try_from(ctx.replay_position()).ok(),
                                expected: Some("<end of history>".to_string()),
                                actual: Some("<workflow returned early>".to_string()),
                                workflow_type: Some(ctx.workflow_type().to_string()),
                                build_id: ctx.build_id().map(String::from),
                            })
                        });
                        WorkflowOutcome::Failed {
                            error: "non-deterministic replay: early completion mismatch: \
                                    expected <end of history>, got <workflow returned early>"
                                .to_string(),
                            non_deterministic_details: nd,
                            handler_panic: false,
                            unhandled_signals: std::collections::BTreeMap::new(),
                        }
                    } else {
                        // Reaching the end of the workflow function with recorded
                        // history fully consumed is always a legitimate outcome here.
                        // It is never a stricter case than the sibling suspended arm
                        // (`Err(())`) below. That arm tolerates the same frontier: it
                        // checks only `history_has_unconsumed_events()` before it
                        // returns `Suspended` with its drained commands. Two
                        // situations reach this arm:
                        //
                        // - Issue #952: history sealed by a terminal `WorkflowFailed`
                        //   (`ctx.at_terminal_failure_frontier()`). A build that FIXED
                        //   the failing check (a raised payload cap, a now-registered
                        //   handler) runs past that point and completes. That is the
                        //   fix working, not drift.
                        // - Issue #1175: a replay-significant command emitted past the
                        //   frontier, e.g. the `RecordSideEffect` from
                        //   `ctx.system_now()` / `new_uuid()` / `random_*()`. This arm
                        //   used to reject it even outside a failure tail, unlike the
                        //   suspended arm. That command is the candidate build making
                        //   forward progress, not divergence.
                        //
                        // In both cases, drift before the frontier is still caught.
                        // Every recorded event the code reached was matched
                        // positionally above. This arm runs only after
                        // `history_has_unconsumed_events()` came back false. A
                        // command that mismatches recorded history (wrong activity
                        // name, wrong order, …) resolves to `Diverged`/`NoMatch` in
                        // the matcher. It fails the cycle long before this point.
                        // `drain_commands()` is intentionally not called. No caller
                        // reads pending commands off a `Completed` canary outcome,
                        // and `ctx` is dropped with the buffer intact.
                        WorkflowOutcome::Completed {
                            output,
                            unhandled_signals: std::collections::BTreeMap::new(),
                        }
                    }
                },
                |nd| {
                    let details = ctx.take_nd_details();
                    WorkflowOutcome::Failed {
                        error: format!("non-deterministic replay: {nd}"),
                        non_deterministic_details: details,
                        handler_panic: false,
                        unhandled_signals: std::collections::BTreeMap::new(),
                    }
                },
            ),
            Ok(Err(error)) => {
                // See the `Ok(Ok(output))` arm above (issue #546).
                ctx.flush_pending_signal_handlers();
                let details = ctx.take_nd_details();
                ctx.take_deferred_nd_error().map_or(
                    WorkflowOutcome::Failed {
                        error,
                        non_deterministic_details: details.clone(),
                        handler_panic: false,
                        unhandled_signals: std::collections::BTreeMap::new(),
                    },
                    |nd| WorkflowOutcome::Failed {
                        error: format!("non-deterministic replay: {nd}"),
                        non_deterministic_details: details,
                        handler_panic: false,
                        unhandled_signals: std::collections::BTreeMap::new(),
                    },
                )
            }
            Err(()) => {
                if let Some(nd) = ctx.take_deferred_nd_error() {
                    let details = ctx.take_nd_details();
                    return WorkflowOutcome::Failed {
                        error: format!("non-deterministic replay: {nd}"),
                        non_deterministic_details: details,
                        handler_panic: false,
                        unhandled_signals: std::collections::BTreeMap::new(),
                    };
                }

                // Unconsumed history events at suspension are non-deterministic.
                if ctx.history_has_unconsumed_events() {
                    let nd = ctx.take_nd_details().or_else(|| {
                        Some(crate::error::NonDeterministicDetails {
                            event_index: i32::try_from(ctx.replay_position()).ok(),
                            expected: Some("<consume all history>".to_string()),
                            actual: Some("<workflow suspended early>".to_string()),
                            workflow_type: Some(ctx.workflow_type().to_string()),
                            build_id: ctx.build_id().map(String::from),
                        })
                    });
                    return WorkflowOutcome::Failed {
                        error: "non-deterministic replay: workflow suspended before all history events were replayed".to_string(),
                        non_deterministic_details: nd,
                        handler_panic: false,
                        unhandled_signals: std::collections::BTreeMap::new(),
                    };
                }

                let mut commands = ctx.drain_commands();
                if let Some(idx) = commands
                    .iter()
                    .rposition(|cmd| matches!(cmd, WorkflowCommand::ContinueAsNew { .. }))
                    && let WorkflowCommand::ContinueAsNew {
                        input,
                        new_workflow_type,
                    } = commands.swap_remove(idx)
                {
                    return WorkflowOutcome::ContinuedAsNew {
                        input,
                        new_workflow_type,
                    };
                }
                WorkflowOutcome::Suspended { commands }
            }
        }
    }
    .instrument(span)
    .await
}

/// Run a workflow function through replay and live execution with shared state.
///
/// Returns a 4-tuple of `(outcome, pending_commands, span_handle, resolved_router)`:
/// - `outcome`: the workflow's terminal or suspended state.
/// - `pending_commands`: commands emitted during a `Completed` or `Failed` run
///   that the worker must persist before recording the terminal event. This is
///   non-empty only when the workflow invoked `execute_admitted_update` in live
///   mode — the `RecordUpdateResult` commands must be appended to history before
///   `WorkflowCompleted`/`WorkflowFailed`. For `Suspended` outcomes the commands
///   are already carried inside the variant; this Vec will be empty.
/// - `span_handle`: the open `harvest.workflow.execute` span. The caller should
///   hold it alive while persisting producer-side side-effects (activity
///   schedules, child workflow starts) so those producer spans are nested inside
///   the executor cycle. Dropping the handle closes the span.
/// - `resolved_router`: `Some` only when this run's [`WorkflowContext`] had
///   an EXPLICIT router installed via `with_shard_router` (issue #1263
///   items 11/15/17). That is for tests and embedders running more than
///   one topology in a single process. When present, the worker's
///   persist-time cross-shard preflight uses it instead of independently
///   re-asking the process-global router. A placement is then always
///   validated against the same topology that resolved it. `None` on the
///   ordinary production path, where the persist layer keeps asking the
///   global fresh.
pub async fn run_workflow_with_state(
    exec_id: ExecutionId,
    history: Vec<WorkflowEvent>,
    handler: WorkflowHandlerFn,
    input: Value,
    state: SharedState,
    span_meta: Option<&WorkflowExecuteSpanMeta>,
) -> (
    WorkflowOutcome,
    Vec<WorkflowCommand>,
    tracing::Span,
    Option<crate::shard::ShardRouter>,
) {
    run_workflow_with_state_and_history_policy(
        exec_id,
        history,
        handler,
        input,
        state,
        WorkflowHistoryPolicy::default(),
        span_meta,
        &[],
        &[],
        std::sync::Arc::new(NoOpMetrics),
    )
    .await
}

/// Like [`run_workflow_with_state`] but enables the advancing virtual clock.
///
/// Issue #526, test harness only. The context is built with
/// [`WorkflowContext::with_advancing_timer_clock`] so that each durable timer
/// resolved from history increments `ctx.now()` by its duration.
// Its non-advancing-clock siblings also take a flat list of independent
// context knobs, not a struct. A bundle here alone would make this harness
// entry point diverge from the ones it must stay in step with.
#[cfg(any(test, feature = "testing"))]
#[allow(clippy::too_many_arguments)]
pub async fn run_workflow_with_state_advancing_clock(
    exec_id: ExecutionId,
    history: Vec<WorkflowEvent>,
    handler: WorkflowHandlerFn,
    input: Value,
    state: SharedState,
    span_meta: Option<&WorkflowExecuteSpanMeta>,
    metrics: std::sync::Arc<dyn MetricsRecorder>,
    // Issue #790: the durable-log policy, so a `WorkflowTestEnv` run can
    // exercise `ctx.log_*`'s durable sink without a database. `None` (the
    // default) reproduces a deployment with the sink disabled.
    workflow_log_policy: Option<crate::context::WorkflowLogPolicy>,
) -> (
    WorkflowOutcome,
    Vec<WorkflowCommand>,
    tracing::Span,
    Option<crate::shard::ShardRouter>,
) {
    let ctx = advancing_clock_context(
        exec_id,
        history,
        state,
        span_meta,
        metrics,
        workflow_log_policy,
    );
    drive_workflow(ctx, handler, input, span_meta).await
}

/// Builds the advancing-clock replay context that one `WorkflowTestEnv`
/// cycle runs on.
///
/// The test harness also uses it to rebuild state for a mid-run query or
/// update (issue #1991). Both paths then replay the same history the same way.
#[cfg(any(test, feature = "testing"))]
pub(crate) fn advancing_clock_context(
    exec_id: ExecutionId,
    history: Vec<WorkflowEvent>,
    state: SharedState,
    span_meta: Option<&WorkflowExecuteSpanMeta>,
    metrics: std::sync::Arc<dyn MetricsRecorder>,
    workflow_log_policy: Option<crate::context::WorkflowLogPolicy>,
) -> crate::context::WorkflowContext {
    crate::context::WorkflowContext::for_replay_with_state_and_history_policy(
        exec_id,
        history,
        state,
        WorkflowHistoryPolicy::default(),
    )
    .with_advancing_timer_clock()
    // Mirrors run_workflow_with_state_history_policy_and_caps. Harness users
    // (WorkflowTestEnv::with_workflow_name/with_queue_name) can then assert
    // metric label content (issue #801).
    .with_workflow_name(span_meta.map_or("", |m| m.workflow_name.as_str()))
    // Issue #698: mirrors the caps sibling. `ctx.info().workflow_id` then
    // reports it under a WorkflowTestEnv run that sets it on `span_meta`.
    .with_workflow_id(span_meta.map_or("", |m| m.workflow_id.as_str()))
    .with_queue_name(span_meta.map_or("", |m| m.queue_name.as_str()))
    // Issue #772: thread the execution-timeout budget so a WorkflowTestEnv run
    // can exercise deadline-aware continue-as-new.
    .with_execution_timeout(span_meta.and_then(|m| m.execution_timeout))
    // Issue #772: the effective `deadline_at`, shifted by pause/resume and
    // redrive. `ctx.deadline()` then matches the timeout scanner, not a stale
    // start+timeout recompute.
    .with_deadline(span_meta.and_then(|m| m.deadline_at))
    .with_drive_clock(span_meta.and_then(|m| m.drive_clock))
    // Issue #2021: a cancel request the history does not hold yet.
    .with_pending_cancellation(span_meta.and_then(|m| m.cancellation_reason.clone()))
    // Issue #1405: thread the row's current shard. A `ParentShard` child
    // then places on where this run actually lives, not the origin bits
    // `exec_id` encodes. Lets a WorkflowTestEnv run exercise a rebalanced
    // parent.
    .with_current_shard_id(
        span_meta
            .and_then(|m| i32::try_from(m.shard_id).ok())
            .map(ShardId::new),
    )
    // Issue #698.
    .with_parent_execution_id(span_meta.and_then(|m| m.parent_execution_id))
    .with_start_provenance(span_meta.map(|m| m.start_provenance).unwrap_or_default())
    // Issue #798: mirrors the caps sibling, so a
    // `WorkflowTestEnv::with_build_id` run can exercise a build-gated workflow.
    // Without it, `ctx.build_id()` reports `None` inside the live run.
    .with_build_id(span_meta.and_then(|m| m.build_id.clone()))
    .with_metrics(metrics)
    // Issue #790.
    .with_log_policy(workflow_log_policy)
}

/// Like [`run_workflow_with_state`] but installs explicit history guardrails,
/// workflow name, and payload size caps into the [`WorkflowContext`].
#[allow(clippy::too_many_arguments)]
pub async fn run_workflow_with_state_and_history_policy(
    exec_id: ExecutionId,
    history: Vec<WorkflowEvent>,
    handler: WorkflowHandlerFn,
    input: Value,
    state: SharedState,
    history_policy: WorkflowHistoryPolicy,
    span_meta: Option<&WorkflowExecuteSpanMeta>,
    declarative_query_handlers: &[&QueryHandlerInfo],
    declarative_update_handlers: &[&UpdateHandlerInfo],
    metrics: std::sync::Arc<dyn MetricsRecorder>,
) -> (
    WorkflowOutcome,
    Vec<WorkflowCommand>,
    tracing::Span,
    Option<crate::shard::ShardRouter>,
) {
    run_workflow_with_state_history_policy_and_caps(
        exec_id,
        history,
        handler,
        input,
        state,
        history_policy,
        span_meta,
        declarative_query_handlers,
        declarative_update_handlers,
        "",
        crate::builder::DEFAULT_MAX_ACTIVITY_INPUT_BYTES,
        crate::builder::DEFAULT_MAX_SIGNAL_PAYLOAD_BYTES,
        crate::builder::DEFAULT_MAX_WORKFLOW_INPUT_BYTES,
        crate::context::DEFAULT_CURRENT_DETAILS_CAP_BYTES,
        // Durable log sink disabled on this convenience path (issue #790).
        None,
        std::collections::HashMap::new(),
        None,
        metrics,
        None,
        None,
    )
    .await
}

/// Full executor entry point used by the worker, which injects the workflow name
/// and payload size caps configured on the `BuiltHarvest` instance.
#[allow(clippy::too_many_arguments, clippy::implicit_hasher)]
pub async fn run_workflow_with_state_history_policy_and_caps(
    exec_id: ExecutionId,
    history: Vec<WorkflowEvent>,
    handler: WorkflowHandlerFn,
    input: Value,
    state: SharedState,
    history_policy: WorkflowHistoryPolicy,
    span_meta: Option<&WorkflowExecuteSpanMeta>,
    declarative_query_handlers: &[&QueryHandlerInfo],
    declarative_update_handlers: &[&UpdateHandlerInfo],
    workflow_name: &str,
    max_activity_input_bytes: u64,
    max_signal_payload_bytes: u64,
    max_workflow_input_bytes: u64,
    max_current_details_bytes: usize,
    // Opt-in durable workflow-log sink policy (issue #790). `None` = disabled,
    // which keeps `ctx.logger()` tracing-only and byte-for-byte pre-#790.
    workflow_log_policy: Option<crate::context::WorkflowLogPolicy>,
    context_headers: std::collections::HashMap<String, String>,
    payload_offload_threshold: Option<u64>,
    metrics: std::sync::Arc<dyn MetricsRecorder>,
    default_activity_retry_policy: Option<crate::policy::RetryPolicy>,
    default_activity_start_to_close: Option<std::time::Duration>,
) -> (
    WorkflowOutcome,
    Vec<WorkflowCommand>,
    tracing::Span,
    Option<crate::shard::ShardRouter>,
) {
    let ctx = build_task_context(
        exec_id,
        history,
        state,
        history_policy,
        span_meta,
        declarative_query_handlers,
        declarative_update_handlers,
        workflow_name,
        max_activity_input_bytes,
        max_signal_payload_bytes,
        max_workflow_input_bytes,
        max_current_details_bytes,
        workflow_log_policy,
        context_headers,
        payload_offload_threshold,
        metrics,
        default_activity_retry_policy,
        default_activity_start_to_close,
        CycleRouter::Global,
    );
    drive_workflow(ctx, handler, input, span_meta).await
}

/// One decision cycle that gives its history back. See
/// [`run_workflow_lending_history`].
pub struct LentCycle {
    /// How the cycle ended.
    pub outcome: WorkflowOutcome,
    /// Commands drained with a terminal outcome. Empty for a suspension.
    pub pending: Vec<WorkflowCommand>,
    /// The open `harvest.workflow.execute` span. See [`run_workflow_with_state`].
    pub span: tracing::Span,
    /// The explicit context-local router, if any. See [`run_workflow_with_state`].
    pub router: Option<crate::shard::ShardRouter>,
    /// The history that the caller lent, unchanged. `None` when the cycle
    /// could not give it back whole. The caller then reads it again from its
    /// store.
    pub history: Option<Vec<WorkflowEvent>>,
    /// The parked workflow when the cycle stays resident, or why it does
    /// not. [`Residency::Unknown`](crate::resident::Residency::Unknown) when
    /// the caller did not ask to keep it.
    pub residency: crate::resident::Residency,
}

impl LentCycle {
    pub(crate) fn from_drive(drive: DriveResult, history: Option<Vec<WorkflowEvent>>) -> Self {
        Self {
            outcome: drive.outcome,
            pending: drive.pending,
            span: drive.span,
            router: drive.router,
            history,
            residency: drive.resident,
        }
    }
}

/// [`run_workflow_with_state_history_policy_and_caps`], for a driver that
/// needs the history again after the cycle.
///
/// The other entry point takes the history for good, so such a driver must
/// give it a deep copy on each cycle. This one lends the history: the cycle
/// reads it and returns it in [`LentCycle::history`]. The replay is the same.
/// Its one difference is internal: it copies the output of each matched
/// activity out of the history, where the other entry point moves it out.
///
/// `activity_input_caps` holds the declared input cap of each activity, by
/// name. The cap of a schedule is the larger of it and
/// `max_activity_input_bytes`.
#[allow(clippy::too_many_arguments, clippy::implicit_hasher)]
pub async fn run_workflow_lending_history(
    exec_id: ExecutionId,
    history: Vec<WorkflowEvent>,
    handler: WorkflowHandlerFn,
    input: Value,
    state: SharedState,
    history_policy: WorkflowHistoryPolicy,
    span_meta: Option<&WorkflowExecuteSpanMeta>,
    declarative_query_handlers: &[&QueryHandlerInfo],
    declarative_update_handlers: &[&UpdateHandlerInfo],
    workflow_name: &str,
    max_activity_input_bytes: u64,
    activity_input_caps: &std::collections::HashMap<String, u64>,
    max_signal_payload_bytes: u64,
    max_workflow_input_bytes: u64,
    max_current_details_bytes: usize,
    workflow_log_policy: Option<crate::context::WorkflowLogPolicy>,
    context_headers: std::collections::HashMap<String, String>,
    payload_offload_threshold: Option<u64>,
    metrics: std::sync::Arc<dyn MetricsRecorder>,
    default_activity_retry_policy: Option<crate::policy::RetryPolicy>,
    default_activity_start_to_close: Option<std::time::Duration>,
) -> LentCycle {
    lend_cycle(
        exec_id,
        history,
        handler,
        input,
        state,
        history_policy,
        span_meta,
        declarative_query_handlers,
        declarative_update_handlers,
        workflow_name,
        max_activity_input_bytes,
        activity_input_caps,
        max_signal_payload_bytes,
        max_workflow_input_bytes,
        max_current_details_bytes,
        workflow_log_policy,
        context_headers,
        payload_offload_threshold,
        metrics,
        default_activity_retry_policy,
        default_activity_start_to_close,
        false,
        CycleRouter::Global,
        None,
        None,
    )
    .await
}

/// [`run_workflow_lending_history`] that can keep a suspended cycle
/// resident.
///
/// With `keep` set, a suspension that the resident path accepts returns its
/// parked workflow in [`LentCycle::residency`]. The cycle is otherwise the
/// same. Resume the workflow with
/// [`ResidentWorkflow::resume_lending_cycle`](crate::resident::ResidentWorkflow::resume_lending_cycle).
///
/// `shard_router` places a non-default child. `None` places none, so such a
/// spawn gets the `Config` refusal of a context with no router. The context
/// never reads the process-global router, which a Postgres runtime installs
/// in the same process.
///
/// `activity_overrides` holds the operator overrides of the activity
/// defaults. A typed call resolves them, as the Postgres worker installs
/// them. `None` applies none.
///
/// `counted` is the byte count that a declined resident kept of the same
/// history (see
/// [`ResidentWorkflow::counted_prefix`](crate::resident::ResidentWorkflow::counted_prefix)).
/// The cycle then counts only the events after it.
///
/// `#[doc(hidden)]`: the `SQLite` runtime calls it. Not a stable API.
#[doc(hidden)]
#[allow(
    clippy::too_many_arguments,
    clippy::implicit_hasher,
    clippy::fn_params_excessive_bools
)]
pub async fn run_workflow_lending_history_keep(
    exec_id: ExecutionId,
    history: Vec<WorkflowEvent>,
    handler: WorkflowHandlerFn,
    input: Value,
    state: SharedState,
    history_policy: WorkflowHistoryPolicy,
    span_meta: Option<&WorkflowExecuteSpanMeta>,
    declarative_query_handlers: &[&QueryHandlerInfo],
    declarative_update_handlers: &[&UpdateHandlerInfo],
    workflow_name: &str,
    max_activity_input_bytes: u64,
    activity_input_caps: &std::collections::HashMap<String, u64>,
    max_signal_payload_bytes: u64,
    max_workflow_input_bytes: u64,
    max_current_details_bytes: usize,
    workflow_log_policy: Option<crate::context::WorkflowLogPolicy>,
    context_headers: std::collections::HashMap<String, String>,
    payload_offload_threshold: Option<u64>,
    metrics: std::sync::Arc<dyn MetricsRecorder>,
    default_activity_retry_policy: Option<crate::policy::RetryPolicy>,
    default_activity_start_to_close: Option<std::time::Duration>,
    keep: bool,
    shard_router: Option<crate::shard::ShardRouter>,
    activity_overrides: Option<std::sync::Arc<crate::run_defaults::RunDefaultsCache>>,
    counted: Option<crate::resident::CountedPrefix>,
) -> LentCycle {
    lend_cycle(
        exec_id,
        history,
        handler,
        input,
        state,
        history_policy,
        span_meta,
        declarative_query_handlers,
        declarative_update_handlers,
        workflow_name,
        max_activity_input_bytes,
        activity_input_caps,
        max_signal_payload_bytes,
        max_workflow_input_bytes,
        max_current_details_bytes,
        workflow_log_policy,
        context_headers,
        payload_offload_threshold,
        metrics,
        default_activity_retry_policy,
        default_activity_start_to_close,
        keep,
        CycleRouter::Placement(shard_router),
        activity_overrides,
        counted,
    )
    .await
}

/// Where the context of a lent cycle finds the router of a non-default child
/// placement.
pub(crate) enum CycleRouter {
    /// The process-global router, as a context with no threaded router reads.
    Global,
    /// This router, or none. The context never reads the process-global
    /// router.
    Placement(Option<crate::shard::ShardRouter>),
}

/// The body of the lent-cycle entry points.
#[allow(
    clippy::too_many_arguments,
    clippy::implicit_hasher,
    clippy::fn_params_excessive_bools
)]
async fn lend_cycle(
    exec_id: ExecutionId,
    history: Vec<WorkflowEvent>,
    handler: WorkflowHandlerFn,
    input: Value,
    state: SharedState,
    history_policy: WorkflowHistoryPolicy,
    span_meta: Option<&WorkflowExecuteSpanMeta>,
    declarative_query_handlers: &[&QueryHandlerInfo],
    declarative_update_handlers: &[&UpdateHandlerInfo],
    workflow_name: &str,
    max_activity_input_bytes: u64,
    activity_input_caps: &std::collections::HashMap<String, u64>,
    max_signal_payload_bytes: u64,
    max_workflow_input_bytes: u64,
    max_current_details_bytes: usize,
    workflow_log_policy: Option<crate::context::WorkflowLogPolicy>,
    context_headers: std::collections::HashMap<String, String>,
    payload_offload_threshold: Option<u64>,
    metrics: std::sync::Arc<dyn MetricsRecorder>,
    default_activity_retry_policy: Option<crate::policy::RetryPolicy>,
    default_activity_start_to_close: Option<std::time::Duration>,
    keep: bool,
    router: CycleRouter,
    activity_overrides: Option<std::sync::Arc<crate::run_defaults::RunDefaultsCache>>,
    counted: Option<crate::resident::CountedPrefix>,
) -> LentCycle {
    // The key holds the inputs that the parked context depends on. A resume
    // under another key declines.
    let key = keep.then(|| crate::resident::ResidentKey::new(handler, span_meta, &context_headers));
    // The keep future holds the context by value. On the heap, it adds only a
    // pointer to each caller frame in a debug build (issue #2752).
    //
    // The closure builds the context in the frame of the box. That frame ends
    // before the poll. A debug build gives a function one frame for all of
    // its locals, so each copy of the context would stay in this frame.
    let mut result = crate::frame::boxed(|| {
        let mut ctx = build_task_context(
            exec_id,
            history,
            state,
            history_policy,
            span_meta,
            declarative_query_handlers,
            declarative_update_handlers,
            workflow_name,
            max_activity_input_bytes,
            max_signal_payload_bytes,
            max_workflow_input_bytes,
            max_current_details_bytes,
            workflow_log_policy,
            context_headers,
            payload_offload_threshold,
            metrics,
            default_activity_retry_policy,
            default_activity_start_to_close,
            router,
        );
        // A declared cap of an activity raises the global input cap. It never
        // lowers it.
        for (name, bytes) in activity_input_caps {
            ctx = ctx.with_activity_input_override(name, *bytes);
        }
        // A typed call then resolves the operator override, as on a Postgres
        // worker.
        if let Some(cache) = activity_overrides {
            ctx = ctx.with_activity_overrides(cache);
        }
        ctx.lend_history_counted(counted);
        drive_workflow_keep(ctx, handler, input, span_meta, key)
    })
    .await;
    let history = result.history.take();
    LentCycle::from_drive(result, history)
}

/// The context of [`run_workflow`]: default caps, state and policy.
///
/// [`crate::resident::start`] builds the same context, so the resident tests
/// compare like with like.
#[cfg(any(test, feature = "testing"))]
pub(crate) fn default_task_context(
    exec_id: ExecutionId,
    history: Vec<WorkflowEvent>,
) -> WorkflowContext {
    build_task_context(
        exec_id,
        history,
        empty_shared_state(),
        WorkflowHistoryPolicy::default(),
        None,
        &[],
        &[],
        "",
        crate::builder::DEFAULT_MAX_ACTIVITY_INPUT_BYTES,
        crate::builder::DEFAULT_MAX_SIGNAL_PAYLOAD_BYTES,
        crate::builder::DEFAULT_MAX_WORKFLOW_INPUT_BYTES,
        crate::context::DEFAULT_CURRENT_DETAILS_CAP_BYTES,
        None,
        std::collections::HashMap::new(),
        None,
        std::sync::Arc::new(NoOpMetrics),
        None,
        None,
        CycleRouter::Global,
    )
}

/// Builds the worker's [`WorkflowContext`] for one decision.
///
/// Shared by [`run_workflow_with_state_history_policy_and_caps`] and the
/// worker's resident path (issue #1798), so both build the same context.
///
/// `router` places a non-default child. It goes on the context before the
/// declarative handlers register, so an update handler places a child with
/// the same router as the body.
#[allow(clippy::too_many_arguments, clippy::implicit_hasher)]
pub(crate) fn build_task_context(
    exec_id: ExecutionId,
    history: Vec<WorkflowEvent>,
    state: SharedState,
    history_policy: WorkflowHistoryPolicy,
    span_meta: Option<&WorkflowExecuteSpanMeta>,
    declarative_query_handlers: &[&QueryHandlerInfo],
    declarative_update_handlers: &[&UpdateHandlerInfo],
    workflow_name: &str,
    max_activity_input_bytes: u64,
    max_signal_payload_bytes: u64,
    max_workflow_input_bytes: u64,
    max_current_details_bytes: usize,
    workflow_log_policy: Option<crate::context::WorkflowLogPolicy>,
    context_headers: std::collections::HashMap<String, String>,
    payload_offload_threshold: Option<u64>,
    metrics: std::sync::Arc<dyn MetricsRecorder>,
    default_activity_retry_policy: Option<crate::policy::RetryPolicy>,
    default_activity_start_to_close: Option<std::time::Duration>,
    router: CycleRouter,
) -> WorkflowContext {
    let mut ctx = WorkflowContext::for_replay_with_state_and_history_policy(
        exec_id,
        history,
        state,
        history_policy,
    )
    .with_workflow_name(workflow_name)
    .with_workflow_id(span_meta.map_or("", |m| m.workflow_id.as_str()))
    .with_queue_name(span_meta.map_or("", |m| m.queue_name.as_str()))
    .with_build_id(span_meta.and_then(|m| m.build_id.clone()))
    .with_execution_timeout(span_meta.and_then(|m| m.execution_timeout))
    // Issue #772: the effective `deadline_at`, shifted by pause/resume and
    // redrive. `ctx.deadline()` then matches the timeout scanner, not a stale
    // start+timeout recompute.
    .with_deadline(span_meta.and_then(|m| m.deadline_at))
    .with_drive_clock(span_meta.and_then(|m| m.drive_clock))
    // Issue #1405: thread the row's current shard (`span_meta.shard_id` is
    // read live from the execution row, see worker.rs). A `ParentShard`
    // child then places where this run actually lives, not the origin bits
    // `exec_id` encodes.
    .with_current_shard_id(
        span_meta
            .and_then(|m| i32::try_from(m.shard_id).ok())
            .map(ShardId::new),
    )
    // Issue #698.
    .with_parent_execution_id(span_meta.and_then(|m| m.parent_execution_id))
    .with_start_provenance(span_meta.map(|m| m.start_provenance).unwrap_or_default())
    // Issue #2021: a cancel request the history does not hold yet.
    .with_pending_cancellation(span_meta.and_then(|m| m.cancellation_reason.clone()))
    .with_payload_caps(
        max_activity_input_bytes,
        0,
        max_signal_payload_bytes,
        max_workflow_input_bytes,
    )
    .with_current_details_cap(max_current_details_bytes)
    .with_log_policy(workflow_log_policy)
    .with_payload_offload_threshold(payload_offload_threshold)
    .with_context_headers(context_headers)
    .with_metrics(metrics)
    // Issue #620: the builder-level default activity retry/timeout floor.
    // LOCAL activities (resolved in `execute_local_activity_with_opts`) fall
    // back to it when no call-site or activity-level default is set.
    .with_activity_defaults(
        default_activity_retry_policy,
        default_activity_start_to_close,
    );
    // An update handler copies the router of the context when it registers.
    // So the router goes in first, and the handler places a child as the
    // body does.
    if let CycleRouter::Placement(router) = router {
        ctx = ctx.with_placement_router(router);
    }

    // Auto-register declarative handlers before any workflow code runs.
    // This satisfies the AC: "authors do not call ctx.register_*_handler in
    // their workflow body; the runtime guarantees registration happens first."
    for h in declarative_query_handlers {
        ctx.register_declarative_query_handler(h);
    }
    for h in declarative_update_handlers {
        ctx.register_declarative_update_handler(h);
    }
    ctx
}

/// Build the ND-block outcome for a cycle that skipped a recorded command
/// event (issue #1791).
///
/// Returns `None` when the cycle consumed every recorded command event.
/// The outcome carries ND details, so the worker ND-blocks the run (issue
/// #603) and appends no event from this cycle.
///
/// `ended` names how the cycle ended. The `expected` field holds `ended`,
/// which is what the code did. The `actual` field holds the recorded event,
/// as in the #603 runbook. Earlier ND details take priority, because that
/// divergence is the root cause.
///
/// The check counts command events only. A live history can hold a signal
/// or a result that the code has not awaited yet. These events are not drift.
fn skipped_command_outcome(
    ctx: &WorkflowContext,
    ended: &str,
    unhandled_signals: &std::collections::BTreeMap<String, u64>,
) -> Option<WorkflowOutcome> {
    let (event_index, recorded) = ctx.first_unconsumed_command_event()?;
    // An earlier divergence that the workflow swallowed is the root cause.
    // Report it instead of the skipped command, as the strict executor does.
    // The error text and the details then describe the same divergence.
    let (error, details) = ctx.take_nd_details().map_or_else(
        || {
            (
                format!(
                    "non-deterministic replay: early completion mismatch: expected \
                     {ended}, got {recorded} at event {event_index}"
                ),
                crate::error::NonDeterministicDetails {
                    event_index: i32::try_from(event_index).ok(),
                    expected: Some(ended.to_string()),
                    actual: Some(recorded.clone()),
                    workflow_type: Some(ctx.workflow_type().to_string()),
                    build_id: ctx.build_id().map(String::from),
                },
            )
        },
        |earlier| {
            (
                format!(
                    "non-deterministic replay: expected {}, got {}",
                    earlier.expected.as_deref().unwrap_or("<unknown>"),
                    earlier.actual.as_deref().unwrap_or("<unknown>"),
                ),
                earlier,
            )
        },
    );
    Some(WorkflowOutcome::Failed {
        error,
        non_deterministic_details: Some(details),
        handler_panic: false,
        unhandled_signals: unhandled_signals.clone(),
    })
}

/// The result of one executor cycle on the worker path.
pub(crate) struct DriveResult {
    /// How the cycle ended.
    pub(crate) outcome: WorkflowOutcome,
    /// Commands drained with a terminal outcome. Empty for a suspension.
    pub(crate) pending: Vec<WorkflowCommand>,
    /// The open `harvest.workflow.execute` span. See [`run_workflow_with_state`].
    pub(crate) span: tracing::Span,
    /// The explicit context-local router, if any. See [`run_workflow_with_state`].
    pub(crate) router: Option<crate::shard::ShardRouter>,
    /// The suspended workflow kept for the next decision, or why it was
    /// not kept (issue #1798, issue #2007).
    #[cfg_attr(not(any(feature = "db", feature = "testing")), allow(dead_code))]
    // Resident paths need the worker or the test harness.
    pub(crate) resident: crate::resident::Residency,
    /// `true` when admitted updates remain after the dispatch window closed
    /// (issue #2035). The worker wakes the task, so a later cycle runs them.
    #[cfg_attr(not(feature = "db"), allow(dead_code))] // Only the worker reads it.
    pub(crate) updates_deferred: bool,
    /// The history that the caller lent to the context. A resident cycle
    /// returns it with the events of its delta on top. `None` when the
    /// context was not lent its history
    /// ([`WorkflowContext::lend_history_counted`]), or could not give it back whole.
    pub(crate) history: Option<Vec<WorkflowEvent>>,
}

impl DriveResult {
    fn into_tuple(
        self,
    ) -> (
        WorkflowOutcome,
        Vec<WorkflowCommand>,
        tracing::Span,
        Option<crate::shard::ShardRouter>,
    ) {
        (self.outcome, self.pending, self.span, self.router)
    }
}

/// Core executor body: emit the `OTel` span, run the handler cycle, and return
/// the outcome.  Shared by all public entry points so the advancing-clock
/// variant (`run_workflow_with_state_advancing_clock`) does not duplicate the
/// span/cycle/drain logic. The test harness also calls it for each
/// `WorkflowTestRun` cycle.
pub(crate) async fn drive_workflow(
    ctx: WorkflowContext,
    handler: WorkflowHandlerFn,
    input: Value,
    span_meta: Option<&WorkflowExecuteSpanMeta>,
) -> (
    WorkflowOutcome,
    Vec<WorkflowCommand>,
    tracing::Span,
    Option<crate::shard::ShardRouter>,
) {
    // The keep future holds the context by value. On the heap, it adds only a
    // pointer to each caller frame in a debug build (issue #2752).
    crate::frame::boxed(|| drive_workflow_keep(ctx, handler, input, span_meta, None))
        .await
        .into_tuple()
}

/// [`drive_workflow`] that can keep a suspended cycle resident (issue #1798).
///
/// With `keep` set, a suspension that the resident path accepts returns its
/// future in [`DriveResult::resident`]. Everything else matches
/// [`drive_workflow`].
pub(crate) async fn drive_workflow_keep(
    ctx: WorkflowContext,
    handler: WorkflowHandlerFn,
    input: Value,
    span_meta: Option<&WorkflowExecuteSpanMeta>,
    keep: Option<crate::resident::ResidentKey>,
) -> DriveResult {
    let ctx = std::sync::Arc::new(ctx);
    let future = owned_handler_future(&ctx, handler, input);
    // On the heap, the cycle adds only a pointer to each caller frame in a
    // debug build (issue #2752).
    crate::frame::boxed(|| drive_cycle(ctx, future, span_meta, None, keep)).await
}

/// Runs the next cycle of a resident workflow (issue #1798).
///
/// The caller has already sent the new result to the parked future. The span
/// records `harvest.replay = false`, because the cycle replays nothing.
#[cfg_attr(not(any(feature = "db", feature = "testing")), allow(dead_code))] // Resident paths need the worker or the test harness.
pub(crate) async fn drive_resumed(
    ctx: std::sync::Arc<WorkflowContext>,
    future: OwnedHandlerFuture,
    span_meta: Option<&WorkflowExecuteSpanMeta>,
    key: crate::resident::ResidentKey,
) -> DriveResult {
    // The context keeps the clock of the cycle that parked it. A runtime
    // that fixes the clock fixes it again for this cycle.
    ctx.set_drive_clock(span_meta.and_then(|m| m.drive_clock));
    crate::frame::boxed(|| drive_cycle(ctx, future, span_meta, Some(false), Some(key))).await
}

/// Opens the `harvest.workflow.execute` span of one cycle.
///
/// `replay` overrides the `harvest.replay` value of `span_meta`.
fn execute_span(
    exec_id: ExecutionId,
    span_meta: Option<&WorkflowExecuteSpanMeta>,
    replay: Option<bool>,
) -> tracing::Span {
    // ADR-0001 §2.1: emit harvest.workflow.execute for every executor cycle.
    // harvest.replay defaults to false at span creation. Subscribers that only
    // observe on_new_span (e.g. tests) then see the correct value for callers
    // that do not supply span_meta. The worker passes span_meta to override it and to
    // populate the Empty fields (workflow.id, shard.id, queue) that only the
    // worker context knows.
    let span = tracing::info_span!(
        "harvest.workflow.execute",
        "otel.kind" = "internal",
        { ATTR_EXECUTION_ID } = %exec_id,
        { ATTR_REPLAY } = false,
        { ATTR_WORKFLOW_ID } = tracing::field::Empty,
        { ATTR_SHARD_ID } = tracing::field::Empty,
        { ATTR_QUEUE } = tracing::field::Empty,
        "link.traceparent" = tracing::field::Empty,
    );
    if let Some(meta) = span_meta {
        span.record(ATTR_REPLAY, replay.unwrap_or(meta.is_replay));
        span.record(ATTR_WORKFLOW_ID, meta.workflow_name.as_str());
        span.record(ATTR_SHARD_ID, meta.shard_id);
        span.record(ATTR_QUEUE, meta.queue_name.as_str());
        if let Some(link) = meta.link_traceparent.as_deref() {
            span.record("link.traceparent", link);
        }
    }
    span
}

/// Polls one cycle, classifies it, and keeps it resident when it can.
async fn drive_cycle(
    ctx: std::sync::Arc<WorkflowContext>,
    mut future: OwnedHandlerFuture,
    span_meta: Option<&WorkflowExecuteSpanMeta>,
    replay: Option<bool>,
    keep: Option<crate::resident::ResidentKey>,
) -> DriveResult {
    let span = execute_span(ctx.execution_id(), span_meta, replay);

    // Clone the span handle BEFORE passing ownership to .instrument().
    // The clone keeps the ref-count above zero after .instrument() exits so the
    // OTel span is not ended until the caller explicitly drops the returned handle.
    // This allows caller-side producer spans (activity.schedule,
    // child_workflow.start) to be created as children of this span even though
    // the instrumented future has already completed.
    let span_handle = span.clone();

    // Run the handler until it returns or blocks (issue #1797).
    let cycle_result = poll_handler_cycle(&ctx, future.as_mut())
        .instrument(span)
        .await;
    // Only a suspension can stay resident. Any other future drops here, right
    // after the cycle, as before issue #1798.
    let keep = keep.filter(|_| matches!(cycle_result, HandlerCycleResult::Suspended));
    let future = keep.is_some().then_some(future);
    let (mut outcome, mut pending) = span_handle.in_scope(|| classify_cycle(&ctx, cycle_result));
    // A warm cycle replays nothing, so it has no pending update. The resident
    // path declines a delta that holds `UpdateAdmitted`. A cycle that ran an
    // update is never kept resident, because `RecordUpdateResult` is not a
    // resident command. A cycle that deferred an update is never kept resident
    // either (below). Skipping the dispatch also saves a history scan on each
    // warm decision.
    let warm = replay == Some(false);
    let updates_deferred = if warm {
        false
    } else {
        crate::update::dispatch_pending_updates(&ctx, &mut outcome, &mut pending)
            .instrument(span_handle.clone())
            .await
    };
    let resident = match (future, keep) {
        // A redundant wake resumes an activity wait warm, and a warm cycle
        // skips the dispatch. A deferred update therefore needs a cold cycle
        // to run (issue #2035).
        (Some(_), Some(_)) if updates_deferred => {
            crate::resident::Residency::Missed(crate::telemetry::ResidentOutcome::Blocked)
        }
        (Some(future), Some(key)) => {
            match crate::resident::ResidentWorkflow::capture(&ctx, future, &mut outcome, key) {
                Ok(workflow) => crate::resident::Residency::Parked(workflow),
                Err(miss) => crate::resident::Residency::Missed(miss),
            }
        }
        _ => crate::resident::Residency::Unknown,
    };

    // Issue #1263 items 11/15/17: carry the EXPLICIT context-local router
    // out to the caller, if this context installed one via
    // `with_shard_router`. The worker's persist-time preflight can then
    // validate a placement against the same router that resolved it,
    // rather than independently re-asking the process-global one. `None`
    // when no context-local router was installed — the ordinary production
    // case. The persist layer then keeps asking the global fresh, exactly
    // as before this fix.
    let router = ctx.resolved_placement_router();
    // A lent history goes back to the caller. A workflow that stays resident
    // keeps its matcher with no events, and its driver lends the history
    // again for the next drive. So a run has one history, not one for the
    // driver and one for the workflow. Any other handler future is gone by
    // now, so nothing reads the matcher. A context that was not lent its
    // history returns `None`.
    let history = ctx.reclaim_history();
    DriveResult {
        outcome,
        pending,
        span: span_handle,
        router,
        resident,
        updates_deferred,
        history,
    }
}

/// Maps one cycle result to an outcome and the drained commands.
///
/// Issue #782: a contained panic short-circuits to a typed `HandlerPanic`
/// `Failed` outcome with no pending commands. The panicked cycle's commands
/// are untrustworthy and are discarded (R5), so `ctx.drain_commands()` is not
/// called on that path.
#[allow(clippy::too_many_lines)] // one linear outcome mapping
fn classify_cycle(
    ctx: &WorkflowContext,
    cycle_result: HandlerCycleResult,
) -> (WorkflowOutcome, Vec<WorkflowCommand>) {
    let cycle_result = match cycle_result {
        HandlerCycleResult::Returned(result) => Ok(result),
        HandlerCycleResult::Suspended => Err(()),
        // Issue #1797: the cycle's commands are discarded, as on a panic.
        HandlerCycleResult::Deadlocked => {
            return (
                WorkflowOutcome::TaskFailed {
                    error: deadlock_error(),
                },
                Vec::new(),
            );
        }
        HandlerCycleResult::Panicked(message) => {
            return (
                WorkflowOutcome::Failed {
                    error: encode_workflow_panic(message),
                    non_deterministic_details: None,
                    handler_panic: true,
                    unhandled_signals: std::collections::BTreeMap::new(),
                },
                Vec::new(),
            );
        }
    };

    match cycle_result {
        // Drain the commands emitted during live execution (e.g.
        // RecordUpdateResult from execute_admitted_update). The worker persists
        // them before the terminal WorkflowCompleted/WorkflowFailed event.
        Ok(Ok(output)) => {
            // Issue #546 post-ship hardening: flush each push-based signal
            // handler whose target became claimable but that no
            // cursor-advancing call picked up this cycle. Example: a workflow
            // registers a handler, then completes without awaiting an
            // activity, timer or signal.
            ctx.flush_pending_signal_handlers();
            // Issue #684: snapshot the unconsumed signals after the flush, so
            // #546 push handlers claim first. The outcome carries them out, and
            // the WORKER emits from the map. Emission moved off the pre-#603-gate
            // path of the executor (see the `unhandled_signals` docs).
            let unhandled_signals = ctx.unhandled_signals();
            // A plain-value built-in primitive (system_now/new_uuid/random_*)
            // may have absorbed a replay divergence and recorded it as a
            // deferred non-determinism error (issue #384). Surface it as a
            // failure rather than letting the workflow complete silently.
            let outcome = if let Some(nd) = ctx.take_deferred_nd_error() {
                WorkflowOutcome::Failed {
                    error: format!("non-deterministic replay: {nd}"),
                    non_deterministic_details: ctx.take_nd_details(),
                    handler_panic: false,
                    unhandled_signals,
                }
            } else {
                // Issue #1791: a return that skipped a recorded command is
                // drift, not completion.
                skipped_command_outcome(ctx, "<workflow returned early>", &unhandled_signals)
                    .unwrap_or(WorkflowOutcome::Completed {
                        output,
                        unhandled_signals,
                    })
            };
            (outcome, ctx.drain_commands())
        }
        // A primitive may have drifted before the workflow returned Err from
        // its own logic; prefer the non-determinism error (issue #384).
        Ok(Err(error)) => {
            // See the `Ok(Ok(output))` arm above (issue #546).
            ctx.flush_pending_signal_handlers();
            // Issue #684: same terminal-arm snapshot as the completed path.
            let unhandled_signals = ctx.unhandled_signals();
            let details = ctx.take_nd_details();
            let outcome = ctx.take_deferred_nd_error().map_or(
                WorkflowOutcome::Failed {
                    error,
                    non_deterministic_details: details.clone(),
                    handler_panic: false,
                    unhandled_signals: unhandled_signals.clone(),
                },
                |nd| WorkflowOutcome::Failed {
                    error: format!("non-deterministic replay: {nd}"),
                    non_deterministic_details: details,
                    handler_panic: false,
                    unhandled_signals: unhandled_signals.clone(),
                },
            );
            (outcome, ctx.drain_commands())
        }

        // The handler is parked on a Harvest future (issue #1797).
        // Drain the commands it emitted before suspending. RecordUpdateResult
        // commands emitted in this cycle are included in the commands list and
        // will be handled by the worker alongside the suspension side-effects.
        Err(()) => {
            // A plain-value built-in primitive (system_now/new_uuid/random_*)
            // may have recorded a divergence before the workflow parked on an
            // await point. Fail the execution now rather than suspending from
            // a non-deterministic state (issue #384).
            if let Some(nd) = ctx.take_deferred_nd_error() {
                let details = ctx.take_nd_details();
                return (
                    WorkflowOutcome::Failed {
                        error: format!("non-deterministic replay: {nd}"),
                        non_deterministic_details: details,
                        handler_panic: false,
                        unhandled_signals: std::collections::BTreeMap::new(),
                    },
                    ctx.drain_commands(),
                );
            }
            // Issue #1791: a park that skipped a recorded command is drift.
            // It can wait forever on an event that never comes. This runs
            // before the continue-as-new check, as on the strict path.
            if let Some(outcome) = skipped_command_outcome(
                ctx,
                "<workflow suspended early>",
                &std::collections::BTreeMap::new(),
            ) {
                return (outcome, ctx.drain_commands());
            }
            let mut commands = ctx.drain_commands();
            // ContinueAsNew is terminal: when the workflow body parks on
            // the dedicated suspension future, the latest command in the
            // drain is the ContinueAsNew the user requested. Earlier bookkeeping
            // commands (e.g. RecordMarker, side_effect) return as pending_cmds.
            // The worker can then still apply UpsertSearchAttributes patches
            // before it seals the execution.
            if let Some(idx) = commands
                .iter()
                .rposition(|cmd| matches!(cmd, WorkflowCommand::ContinueAsNew { .. }))
                && let WorkflowCommand::ContinueAsNew {
                    input,
                    new_workflow_type,
                } = commands.swap_remove(idx)
            {
                return (
                    WorkflowOutcome::ContinuedAsNew {
                        input,
                        new_workflow_type,
                    },
                    commands,
                );
            }
            (WorkflowOutcome::Suspended { commands }, vec![])
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::event::WorkflowEvent;
    use crate::types::{ActivityExecId, ExecutionId};
    use jiff::Timestamp;
    use std::pin::Pin;

    /// A trivial workflow that just returns its input.
    fn echo_workflow<'a>(
        _ctx: &'a WorkflowContext,
        input: Value,
    ) -> Pin<Box<dyn std::future::Future<Output = Result<Value, String>> + Send + 'a>> {
        Box::pin(async move { Ok(input) })
    }

    /// A workflow that always fails.
    fn failing_workflow<'a>(
        _ctx: &'a WorkflowContext,
        _input: Value,
    ) -> Pin<Box<dyn std::future::Future<Output = Result<Value, String>> + Send + 'a>> {
        Box::pin(async move { Err("something went wrong".to_string()) })
    }

    /// A workflow whose handler **panics** (unwinds) instead of returning an
    /// `Err` (issue #782 fixture).
    fn panicking_workflow<'a>(
        _ctx: &'a WorkflowContext,
        _input: Value,
    ) -> Pin<Box<dyn std::future::Future<Output = Result<Value, String>> + Send + 'a>> {
        Box::pin(async move {
            panic!("boom from workflow handler");
        })
    }

    /// A workflow whose handler panics **during future construction** (issue #782
    /// / PR #1012 review). The panic unwinds synchronously *before* the
    /// `Box::pin(...)` future exists. A hand-written `WorkflowInfo::handler` may
    /// do synchronous work before it returns its boxed future. This exercises the
    /// construction-phase `catch_construct` guard, which the poll-time
    /// `catch_unwind` cannot reach.
    fn construction_panicking_workflow<'a>(
        _ctx: &'a WorkflowContext,
        _input: Value,
    ) -> Pin<Box<dyn std::future::Future<Output = Result<Value, String>> + Send + 'a>> {
        panic!("boom during workflow future construction");
    }

    /// A workflow that returns an author `Err` whose error type *happens* to be
    /// the engine-reserved `HandlerPanic` string. This must NOT be treated as a
    /// contained panic (issue #782 false-positive guard).
    fn fake_handler_panic_error_workflow<'a>(
        _ctx: &'a WorkflowContext,
        _input: Value,
    ) -> Pin<Box<dyn std::future::Future<Output = Result<Value, String>> + Send + 'a>> {
        Box::pin(async move {
            use crate::failure::{
                ERROR_TYPE_HANDLER_PANIC, IntoWorkflowErrorString as _, WorkflowFailure,
            };
            Err(WorkflowFailure::new(ERROR_TYPE_HANDLER_PANIC, "fabricated")
                .into_workflow_error_payload())
        })
    }

    /// A workflow that captures a side-effect (drifts against history) and then
    /// returns Err from its own logic.
    fn drift_then_error_workflow<'a>(
        ctx: &'a WorkflowContext,
        _input: Value,
    ) -> Pin<Box<dyn std::future::Future<Output = Result<Value, String>> + Send + 'a>> {
        Box::pin(async move {
            let _ = ctx.system_now(); // diverges from the recorded activity event
            Err("business rule violated".to_string())
        })
    }

    /// A workflow that calls an activity (will suspend if not in history).
    fn activity_workflow<'a>(
        ctx: &'a WorkflowContext,
        input: Value,
    ) -> Pin<Box<dyn std::future::Future<Output = Result<Value, String>> + Send + 'a>> {
        Box::pin(async move {
            let result = ctx
                .execute_activity_raw("send_email", input, "default")
                .await
                .map_err(|e| e.to_string())?;
            Ok(result)
        })
    }

    #[tokio::test]
    async fn executor_replays_completed_workflow() {
        let exec_id = ExecutionId::new();
        let input = serde_json::json!({"greeting": "hello"});

        // Full history: workflow started and the echo handler completes immediately.
        let history = vec![WorkflowEvent::WorkflowStarted {
            input: input.clone(),
            timestamp: Timestamp::now(),
            last_completion_result: None,
            last_error: None,
            scheduled_time: None,
        }];

        let outcome = run_workflow(exec_id, history, echo_workflow, input.clone()).await;

        match outcome {
            WorkflowOutcome::Completed { output, .. } => {
                assert_eq!(output, input);
            }
            other => panic!("expected Completed, got {other:?}"),
        }
    }

    /// A workflow that calls two activities in sequence.
    fn two_activity_workflow<'a>(
        ctx: &'a WorkflowContext,
        input: Value,
    ) -> Pin<Box<dyn std::future::Future<Output = Result<Value, String>> + Send + 'a>> {
        Box::pin(async move {
            let first = ctx
                .execute_activity_raw("send_email", input, "default")
                .await
                .map_err(|e| e.to_string())?;
            let second = ctx
                .execute_activity_raw("log_email", first.clone(), "default")
                .await
                .map_err(|e| e.to_string())?;
            Ok(serde_json::json!([first, second]))
        })
    }

    /// Run one cycle of `handler` over `history` with the lending entry point.
    async fn lent_cycle(
        history: Vec<WorkflowEvent>,
        handler: WorkflowHandlerFn,
        input: Value,
    ) -> LentCycle {
        run_workflow_lending_history(
            ExecutionId::new(),
            history,
            handler,
            input,
            empty_shared_state(),
            WorkflowHistoryPolicy::default(),
            None,
            &[],
            &[],
            "",
            crate::builder::DEFAULT_MAX_ACTIVITY_INPUT_BYTES,
            &std::collections::HashMap::new(),
            crate::builder::DEFAULT_MAX_SIGNAL_PAYLOAD_BYTES,
            crate::builder::DEFAULT_MAX_WORKFLOW_INPUT_BYTES,
            crate::context::DEFAULT_CURRENT_DETAILS_CAP_BYTES,
            None,
            std::collections::HashMap::new(),
            None,
            std::sync::Arc::new(NoOpMetrics),
            None,
            None,
        )
        .await
    }

    /// A workflow with one typed call of `charge`.
    fn typed_charge_workflow<'a>(
        ctx: &'a WorkflowContext,
        input: Value,
    ) -> Pin<Box<dyn std::future::Future<Output = Result<Value, String>> + Send + 'a>> {
        Box::pin(async move {
            let info = crate::info::ActivityInfo {
                name: "charge",
                module: "executor_tests",
                default_retry_policy: Some(crate::policy::RetryPolicy::fixed(
                    4,
                    std::time::Duration::from_secs(1),
                )),
                default_start_to_close: Some(std::time::Duration::from_secs(30)),
                default_heartbeat_timeout: None,
                default_schedule_to_start: None,
                default_schedule_to_close: None,
                default_queue: None,
                max_concurrent: None,
                concurrency_key: None,
                is_local: false,
                max_input_bytes: None,
                max_result_bytes: None,
                rate_limit_rps: None,
                rate_limit_burst: None,
                rate_limit_key: None,
                rate_limit_key_expr: None,
                circuit_breaker: None,
                requires: None,
                handler: |_ctx, input| Box::pin(async move { Ok(input) }),
                input_schema: None,
                output_schema: None,
            };
            ctx.execute_activity::<_, Value>(&info, input)
                .await
                .map_err(|e| e.to_string())
        })
    }

    /// The kept cycle installs the operator overrides on its context. So a
    /// typed call schedules with the override, as on a Postgres worker.
    #[tokio::test]
    async fn a_kept_cycle_applies_the_activity_override_to_a_typed_call() {
        let input = serde_json::json!(1);
        let cache = std::sync::Arc::new(crate::run_defaults::RunDefaultsCache::new());
        cache.write_through_activity(
            "charge",
            crate::activity_defaults::ActivityDefaultFields {
                retry: crate::workflow_retry::RetryLimits {
                    max_attempts: Some(1),
                    ..crate::workflow_retry::RetryLimits::default()
                },
                start_to_close: Some(std::time::Duration::from_secs(90)),
                ..crate::activity_defaults::ActivityDefaultFields::default()
            },
        );
        let history = vec![WorkflowEvent::WorkflowStarted {
            input: input.clone(),
            timestamp: Timestamp::now(),
            last_completion_result: None,
            last_error: None,
            scheduled_time: None,
        }];
        let lent = run_workflow_lending_history_keep(
            ExecutionId::new(),
            history,
            typed_charge_workflow,
            input,
            empty_shared_state(),
            WorkflowHistoryPolicy::default(),
            None,
            &[],
            &[],
            "",
            crate::builder::DEFAULT_MAX_ACTIVITY_INPUT_BYTES,
            &std::collections::HashMap::new(),
            crate::builder::DEFAULT_MAX_SIGNAL_PAYLOAD_BYTES,
            crate::builder::DEFAULT_MAX_WORKFLOW_INPUT_BYTES,
            crate::context::DEFAULT_CURRENT_DETAILS_CAP_BYTES,
            None,
            std::collections::HashMap::new(),
            None,
            std::sync::Arc::new(NoOpMetrics),
            None,
            None,
            false,
            None,
            Some(cache),
            None,
        )
        .await;
        let WorkflowOutcome::Suspended { commands } = lent.outcome else {
            panic!("the cycle suspends on the activity");
        };
        assert!(
            matches!(
                &commands[0],
                WorkflowCommand::ScheduleActivity {
                    retry_policy_override: Some(policy),
                    start_to_close_override: Some(stc),
                    ..
                } if policy.max_attempts == 1 && *stc == std::time::Duration::from_secs(90)
            ),
            "the typed call takes the override: {:?}",
            commands[0]
        );
    }

    /// The writable shards of the router that an update handler resolves a
    /// child placement with, or `null` for no router.
    #[allow(clippy::needless_pass_by_value)]
    fn router_probe_update(
        ctx: std::sync::Arc<WorkflowContext>,
        _input: Value,
    ) -> crate::update::UpdateHandlerFuture {
        let shards = ctx.resolved_placement_router().map(|router| {
            router
                .writable_shards()
                .iter()
                .map(|shard| shard.as_i32())
                .collect::<Vec<_>>()
        });
        Box::pin(async move { Ok(serde_json::json!(shards)) })
    }

    /// Runs the admitted update that its input names, and returns its result.
    fn runs_its_update<'a>(
        ctx: &'a WorkflowContext,
        input: Value,
    ) -> Pin<Box<dyn std::future::Future<Output = Result<Value, String>> + Send + 'a>> {
        Box::pin(async move {
            let id: crate::types::UpdateId =
                serde_json::from_value(input).map_err(|error| error.to_string())?;
            ctx.execute_admitted_update(id, "router_probe", Value::Null)
                .await
        })
    }

    /// The update handler of a lent cycle resolves a child placement with
    /// the router of the cycle. The handlers register after the router, so
    /// they never keep the process router of a context with none.
    #[tokio::test]
    async fn a_lent_cycle_update_handler_keeps_the_placement_router() {
        let id = crate::types::UpdateId::new();
        let input = serde_json::json!(id);
        let handler = crate::info::UpdateHandlerInfo {
            name: "router_probe",
            workflow: "wf",
            module: "executor_tests",
            input_type_hint: "",
            output_type_hint: "",
            has_validator: false,
            handler: router_probe_update,
            validator: None,
            mcp: false,
            description: None,
            arg_schema: None,
            response_schema: None,
        };
        let history = vec![
            WorkflowEvent::WorkflowStarted {
                input: input.clone(),
                timestamp: Timestamp::now(),
                last_completion_result: None,
                last_error: None,
                scheduled_time: None,
            },
            WorkflowEvent::UpdateAdmitted {
                update_id: id,
                name: "router_probe".to_string(),
                input: Value::Null,
                timestamp: Timestamp::now(),
            },
        ];
        let router = crate::shard::ShardRouter::new(
            vec![ShardId::new(0), ShardId::new(1)],
            vec![ShardId::new(0), ShardId::new(1)],
            ShardId::new(0),
        );
        let lent = run_workflow_lending_history_keep(
            ExecutionId::new(),
            history,
            runs_its_update,
            input,
            empty_shared_state(),
            WorkflowHistoryPolicy::default(),
            None,
            &[],
            &[&handler],
            "wf",
            crate::builder::DEFAULT_MAX_ACTIVITY_INPUT_BYTES,
            &std::collections::HashMap::new(),
            crate::builder::DEFAULT_MAX_SIGNAL_PAYLOAD_BYTES,
            crate::builder::DEFAULT_MAX_WORKFLOW_INPUT_BYTES,
            crate::context::DEFAULT_CURRENT_DETAILS_CAP_BYTES,
            None,
            std::collections::HashMap::new(),
            None,
            std::sync::Arc::new(NoOpMetrics),
            None,
            None,
            false,
            Some(router),
            None,
            None,
        )
        .await;
        let WorkflowOutcome::Completed { output, .. } = lent.outcome else {
            panic!("the cycle completes: {:?}", lent.outcome);
        };
        assert_eq!(output, serde_json::json!([0, 1]));
    }

    /// A replay with a candidate router gives the router to its update
    /// handlers too. They never read the process router, which can be
    /// another topology.
    #[tokio::test]
    async fn a_replay_update_handler_keeps_the_candidate_router() {
        let handler = crate::info::UpdateHandlerInfo {
            name: "router_probe",
            workflow: "wf",
            module: "executor_tests",
            input_type_hint: "",
            output_type_hint: "",
            has_validator: false,
            handler: router_probe_update,
            validator: None,
            mcp: false,
            description: None,
            arg_schema: None,
            response_schema: None,
        };
        let router = crate::shard::ShardRouter::new(
            vec![ShardId::new(0), ShardId::new(1)],
            vec![ShardId::new(0), ShardId::new(1)],
            ShardId::new(0),
        );
        let ctx =
            WorkflowContext::for_replay(ExecutionId::new(), Vec::new()).with_workflow_name("wf");
        let ctx = register_declarative_handlers(
            ctx,
            ReplayDeclarativeHandlers {
                queries: &[],
                updates: &[&handler],
                router: Some(&router),
                start_provenance: crate::types::StartProvenance::default(),
            },
        );
        let result = ctx
            .invoke_update("router_probe", Value::Null)
            .expect("handler registered")
            .await;
        assert_eq!(result, Ok(serde_json::json!([0, 1])));
    }

    /// The stored form of each event. `WorkflowEvent` has no `PartialEq`.
    fn stored_form(events: &[WorkflowEvent]) -> Vec<Value> {
        events
            .iter()
            .map(|event| serde_json::to_value(event).expect("an event serializes"))
            .collect()
    }

    /// A history with one completed activity, so a second one is new.
    fn one_activity_done(input: &Value, output: &Value) -> Vec<WorkflowEvent> {
        let activity_id = crate::types::ActivityExecId::new();
        vec![
            WorkflowEvent::WorkflowStarted {
                input: input.clone(),
                timestamp: Timestamp::now(),
                last_completion_result: None,
                last_error: None,
                scheduled_time: None,
            },
            WorkflowEvent::ActivityScheduled {
                activity_id,
                name: "send_email".into(),
                input: input.clone(),
                queue: "default".into(),
                result_cap: None,
            },
            WorkflowEvent::ActivityCompleted {
                activity_id,
                output: output.clone(),
            },
        ]
    }

    /// The lending entry point replays as the owning one does, and gives the
    /// history back as it got it.
    #[tokio::test]
    async fn a_lent_cycle_matches_an_owned_cycle_and_returns_the_history() {
        let input = serde_json::json!({"to": "a@example.com"});
        let output = serde_json::json!({"email_id": "msg-001", "parts": [1, 2]});
        let history = one_activity_done(&input, &output);
        let lent_form = stored_form(&history);

        let owned = run_workflow(
            ExecutionId::new(),
            history.clone(),
            two_activity_workflow,
            input.clone(),
        )
        .await;
        let lent = lent_cycle(history, two_activity_workflow, input).await;

        let (
            WorkflowOutcome::Suspended { commands: owned },
            WorkflowOutcome::Suspended { commands },
        ) = (owned, lent.outcome)
        else {
            panic!("both cycles suspend on the second activity");
        };
        assert_eq!(commands.len(), owned.len());
        assert!(matches!(
            &commands[0],
            WorkflowCommand::ScheduleActivity { name, input, .. }
                if name == "log_email" && *input == output
        ));
        let returned = lent.history.expect("the history comes back");
        assert_eq!(stored_form(&returned), lent_form);
    }

    /// A cycle that ends the workflow gives the history back too.
    #[tokio::test]
    async fn a_lent_cycle_that_completes_returns_the_history() {
        let input = serde_json::json!({"greeting": "hello"});
        let output = serde_json::json!("sent");
        let history = one_activity_done(&input, &output);
        let lent_form = stored_form(&history);

        let lent = lent_cycle(history, activity_workflow, input).await;

        assert!(matches!(
            lent.outcome,
            WorkflowOutcome::Completed { output: got, .. } if got == output
        ));
        assert_eq!(stored_form(&lent.history.expect("the history")), lent_form);
    }

    #[tokio::test]
    async fn executor_returns_failed_for_erroring_workflow() {
        let exec_id = ExecutionId::new();
        let history = vec![WorkflowEvent::WorkflowStarted {
            input: Value::Null,
            timestamp: Timestamp::now(),
            last_completion_result: None,
            last_error: None,
            scheduled_time: None,
        }];

        let outcome = run_workflow(exec_id, history, failing_workflow, Value::Null).await;

        match outcome {
            WorkflowOutcome::Failed { error, .. } => {
                assert!(error.contains("something went wrong"));
            }
            other => panic!("expected Failed, got {other:?}"),
        }
    }

    #[tokio::test]
    async fn executor_prefers_deferred_drift_over_workflow_error() {
        // Regression (issue #384): a primitive drifts, then the workflow returns
        // Err from its own logic. The result must be non-determinism, not an
        // ordinary workflow failure.
        let exec_id = ExecutionId::new();
        let history = vec![
            WorkflowEvent::WorkflowStarted {
                input: Value::Null,
                timestamp: Timestamp::now(),
                last_completion_result: None,
                last_error: None,
                scheduled_time: None,
            },
            // The workflow calls system_now() here, but history recorded an
            // activity — a genuine divergence.
            WorkflowEvent::ActivityScheduled {
                activity_id: ActivityExecId::new(),
                name: "some_activity".into(),
                input: Value::Null,
                queue: "default".into(),
                result_cap: None,
            },
        ];

        let outcome = run_workflow(exec_id, history, drift_then_error_workflow, Value::Null).await;

        match outcome {
            WorkflowOutcome::Failed { error, .. } => {
                assert!(
                    error.contains("non-deterministic replay"),
                    "drift must win over the workflow's own error: {error}"
                );
                assert!(
                    !error.contains("business rule violated"),
                    "the workflow's Err must not mask the drift: {error}"
                );
            }
            other => panic!("expected Failed(non-determinism), got {other:?}"),
        }
    }

    #[tokio::test]
    async fn author_error_produces_failed_without_nd_details() {
        // AC3 pin (issue #603): an Err(...) from the workflow body must carry NO
        // NonDeterministicDetails. That tells the worker the failure is a
        // legitimate author decision and must stay terminal.
        let exec_id = ExecutionId::new();
        let history = vec![WorkflowEvent::WorkflowStarted {
            input: Value::Null,
            timestamp: Timestamp::now(),
            last_completion_result: None,
            last_error: None,
            scheduled_time: None,
        }];

        let outcome = run_workflow(exec_id, history, failing_workflow, Value::Null).await;

        match outcome {
            WorkflowOutcome::Failed {
                non_deterministic_details,
                ..
            } => {
                assert!(
                    non_deterministic_details.is_none(),
                    "an author Err must not be classified as engine non-determinism"
                );
            }
            other => panic!("expected Failed, got {other:?}"),
        }
    }

    // -----------------------------------------------------------------------
    // Contained handler-panic conversion (issue #782)
    // -----------------------------------------------------------------------

    #[tokio::test]
    async fn panicking_workflow_produces_failed_with_handler_panic_flag() {
        // AC2 core (issue #782): a workflow handler panic is caught and returned
        // as WorkflowOutcome::Failed { handler_panic: true, .. } carrying the
        // typed HandlerPanic envelope with the extracted panic message.
        let exec_id = ExecutionId::new();
        let history = vec![WorkflowEvent::WorkflowStarted {
            input: Value::Null,
            timestamp: Timestamp::now(),
            last_completion_result: None,
            last_error: None,
            scheduled_time: None,
        }];

        let outcome = run_workflow(exec_id, history, panicking_workflow, Value::Null).await;

        match outcome {
            WorkflowOutcome::Failed {
                error,
                non_deterministic_details,
                handler_panic,
                ..
            } => {
                assert!(
                    handler_panic,
                    "a caught panic must set handler_panic = true"
                );
                assert!(
                    non_deterministic_details.is_none(),
                    "a handler panic is not an engine non-determinism divergence"
                );
                let decoded = crate::failure::decode_workflow_failure(&error);
                assert_eq!(
                    decoded.error_type.as_deref(),
                    Some(crate::failure::ERROR_TYPE_HANDLER_PANIC),
                    "the contained panic must carry the reserved HandlerPanic error type"
                );
                assert_eq!(decoded.message, "boom from workflow handler");
            }
            other => panic!("expected Failed, got {other:?}"),
        }
    }

    #[tokio::test]
    async fn construction_phase_panicking_workflow_is_contained_as_handler_panic() {
        // Issue #782 / PR #1012 review: a handler that panics while
        // *constructing* its future must be contained like a poll-phase panic.
        // The poll-time `catch_unwind` cannot cover it, so the construction call
        // itself is wrapped.
        let exec_id = ExecutionId::new();
        let history = vec![WorkflowEvent::WorkflowStarted {
            input: Value::Null,
            timestamp: Timestamp::now(),
            last_completion_result: None,
            last_error: None,
            scheduled_time: None,
        }];

        let outcome = run_workflow(
            exec_id,
            history,
            construction_panicking_workflow,
            Value::Null,
        )
        .await;

        match outcome {
            WorkflowOutcome::Failed {
                error,
                non_deterministic_details,
                handler_panic,
                ..
            } => {
                assert!(
                    handler_panic,
                    "a construction-phase panic must set handler_panic = true"
                );
                assert!(
                    non_deterministic_details.is_none(),
                    "a construction-phase panic is not an engine non-determinism divergence"
                );
                let decoded = crate::failure::decode_workflow_failure(&error);
                assert_eq!(
                    decoded.error_type.as_deref(),
                    Some(crate::failure::ERROR_TYPE_HANDLER_PANIC),
                    "the contained construction panic must carry the reserved HandlerPanic error type"
                );
                assert_eq!(decoded.message, "boom during workflow future construction");
            }
            other => panic!("expected Failed, got {other:?}"),
        }
    }

    #[tokio::test]
    async fn author_error_produces_failed_without_handler_panic_flag() {
        // AC3 pin (issue #782): a workflow body's own Err(...) must NOT set the
        // handler_panic flag, so the worker never routes it into the
        // panic-retry loop.
        let exec_id = ExecutionId::new();
        let history = vec![WorkflowEvent::WorkflowStarted {
            input: Value::Null,
            timestamp: Timestamp::now(),
            last_completion_result: None,
            last_error: None,
            scheduled_time: None,
        }];

        let outcome = run_workflow(exec_id, history, failing_workflow, Value::Null).await;

        match outcome {
            WorkflowOutcome::Failed { handler_panic, .. } => {
                assert!(
                    !handler_panic,
                    "an author Err must not be classified as a contained handler panic"
                );
            }
            other => panic!("expected Failed, got {other:?}"),
        }
    }

    #[tokio::test]
    async fn fabricated_handler_panic_error_type_does_not_set_handler_panic_flag() {
        // AC3 false-positive guard (issue #782 / Q11): an author who returns
        // Err(WorkflowFailure::new("HandlerPanic", ...)) reaches the normal
        // Ok(Err(_)) arm with handler_panic = false. The error-type string can
        // never manufacture a panic-retry.
        let exec_id = ExecutionId::new();
        let history = vec![WorkflowEvent::WorkflowStarted {
            input: Value::Null,
            timestamp: Timestamp::now(),
            last_completion_result: None,
            last_error: None,
            scheduled_time: None,
        }];

        let outcome = run_workflow(
            exec_id,
            history,
            fake_handler_panic_error_workflow,
            Value::Null,
        )
        .await;

        match outcome {
            WorkflowOutcome::Failed { handler_panic, .. } => {
                assert!(
                    !handler_panic,
                    "a fabricated HandlerPanic error string must not set the caught-panic flag"
                );
            }
            other => panic!("expected Failed, got {other:?}"),
        }
    }

    #[tokio::test]
    async fn engine_divergence_produces_failed_with_nd_details() {
        // AC3 pin (issue #603): an engine-detected replay divergence must carry
        // structured NonDeterministicDetails so the worker can block the
        // execution non-terminally instead of failing it.
        let exec_id = ExecutionId::new();
        // History recorded a timer, but the workflow schedules an activity —
        // a genuine divergence surfaced by the fallible match path.
        let history = vec![
            WorkflowEvent::WorkflowStarted {
                input: Value::Null,
                timestamp: Timestamp::now(),
                last_completion_result: None,
                last_error: None,
                scheduled_time: None,
            },
            WorkflowEvent::TimerStarted {
                timer_id: crate::types::TimerId::new("t1"),
                duration_secs: 60,
            },
        ];

        let outcome = run_workflow(exec_id, history, activity_workflow, Value::Null).await;

        match outcome {
            WorkflowOutcome::Failed {
                error,
                non_deterministic_details,
                ..
            } => {
                assert!(
                    error.contains("non-deterministic replay"),
                    "unexpected error: {error}"
                );
                let details = non_deterministic_details
                    .expect("engine divergence must carry NonDeterministicDetails");
                // `expected` carries what the code requested this cycle;
                // `actual` carries what the recorded history holds.
                assert_eq!(
                    details.expected.as_deref(),
                    Some("ActivityScheduled(send_email)")
                );
                assert_eq!(details.actual.as_deref(), Some("TimerStarted"));
                assert!(details.event_index.is_some());
            }
            other => panic!("expected Failed(non-determinism), got {other:?}"),
        }
    }

    // ── Issue #1791: unconsumed recorded commands on the live path ──────

    /// A workflow that waits for the `go` signal, then completes.
    fn signal_wait_workflow<'a>(
        ctx: &'a WorkflowContext,
        _input: Value,
    ) -> Pin<Box<dyn std::future::Future<Output = Result<Value, String>> + Send + 'a>> {
        Box::pin(async move { ctx.wait_for_signal("go").await.map_err(|e| e.to_string()) })
    }

    fn started() -> WorkflowEvent {
        WorkflowEvent::WorkflowStarted {
            input: Value::Null,
            timestamp: Timestamp::now(),
            last_completion_result: None,
            last_error: None,
            scheduled_time: None,
        }
    }

    fn scheduled_send_email() -> WorkflowEvent {
        WorkflowEvent::ActivityScheduled {
            activity_id: ActivityExecId::new(),
            name: "send_email".to_string(),
            input: Value::Null,
            queue: "default".to_string(),
            result_cap: None,
        }
    }

    /// Unwrap the ND details of a `Failed` outcome, or panic.
    fn nd_details(outcome: WorkflowOutcome) -> crate::error::NonDeterministicDetails {
        match outcome {
            WorkflowOutcome::Failed {
                error,
                non_deterministic_details: Some(details),
                handler_panic: false,
                ..
            } => {
                assert!(error.contains("non-deterministic replay"), "{error}");
                details
            }
            other => panic!("expected an ND failure, got {other:?}"),
        }
    }

    #[tokio::test]
    async fn completion_that_skips_a_recorded_activity_is_an_nd_failure() {
        let history = vec![started(), scheduled_send_email()];
        let outcome = run_workflow(ExecutionId::new(), history, echo_workflow, Value::Null).await;
        let details = nd_details(outcome);
        assert_eq!(
            details.expected.as_deref(),
            Some("<workflow returned early>")
        );
        assert_eq!(
            details.actual.as_deref(),
            Some("ActivityScheduled(send_email)")
        );
        assert_eq!(details.event_index, Some(1));
    }

    /// Swallows the activity result, including an ND error, then completes.
    fn swallowing_activity_workflow<'a>(
        ctx: &'a WorkflowContext,
        input: Value,
    ) -> Pin<Box<dyn std::future::Future<Output = Result<Value, String>> + Send + 'a>> {
        Box::pin(async move {
            let _ = ctx
                .execute_activity_raw("send_email", input, "default")
                .await;
            Ok(Value::Null)
        })
    }

    #[tokio::test]
    async fn an_earlier_swallowed_divergence_takes_priority_over_the_skipped_command() {
        // The activity call diverges against the recorded timer. The workflow
        // swallows that error and returns, so the timer stays unconsumed.
        let history = vec![
            started(),
            WorkflowEvent::TimerStarted {
                timer_id: crate::types::TimerId::new("t1"),
                duration_secs: 60,
            },
        ];
        let outcome = run_workflow(
            ExecutionId::new(),
            history,
            swallowing_activity_workflow,
            Value::Null,
        )
        .await;
        let WorkflowOutcome::Failed {
            error,
            non_deterministic_details: Some(details),
            ..
        } = outcome
        else {
            panic!("expected an ND failure, got {outcome:?}");
        };
        assert_eq!(
            details.expected.as_deref(),
            Some("ActivityScheduled(send_email)")
        );
        assert_eq!(details.actual.as_deref(), Some("TimerStarted"));
        assert_eq!(
            error,
            "non-deterministic replay: expected ActivityScheduled(send_email), got TimerStarted",
            "the error text must describe the same divergence as the details"
        );
    }

    #[tokio::test]
    async fn suspension_that_skips_a_recorded_timer_is_an_nd_failure() {
        let history = vec![
            started(),
            WorkflowEvent::TimerStarted {
                timer_id: crate::types::TimerId::new("t1"),
                duration_secs: 60,
            },
            WorkflowEvent::TimerFired {
                timer_id: crate::types::TimerId::new("t1"),
            },
        ];
        let outcome = run_workflow(
            ExecutionId::new(),
            history,
            signal_wait_workflow,
            Value::Null,
        )
        .await;
        let details = nd_details(outcome);
        assert_eq!(
            details.expected.as_deref(),
            Some("<workflow suspended early>")
        );
        assert_eq!(details.actual.as_deref(), Some("TimerStarted(t1)"));
        assert_eq!(details.event_index, Some(1));
    }

    /// Awaits one external activity, then completes.
    fn external_activity_workflow<'a>(
        ctx: &'a WorkflowContext,
        _input: Value,
    ) -> Pin<Box<dyn std::future::Future<Output = Result<Value, String>> + Send + 'a>> {
        Box::pin(async move {
            ctx.execute_activity_external("approve", Value::Null, "default", 60)
                .await
                .map_err(|e| e.to_string())
        })
    }

    #[tokio::test]
    async fn signal_wake_while_awaiting_an_external_activity_still_suspends() {
        // A signal wakes the run while the external activity is pending. The
        // worker then writes a duplicate `ActivityAwaitingExternal`. The
        // duplicate is not drift, so the cycle must park.
        let activity_id = ActivityExecId::new();
        let token = crate::types::ExternalActivityToken::new();
        let awaiting = WorkflowEvent::ActivityAwaitingExternal {
            activity_id,
            token,
            name: "approve".to_string(),
            input: Value::Null,
            queue: "default".to_string(),
            schedule_to_close_secs: 60,
        };
        let history = vec![
            started(),
            awaiting.clone(),
            WorkflowEvent::SignalReceived {
                signal_name: "nudge".to_string(),
                payload: Value::Null,
            },
            awaiting,
        ];
        let outcome = run_workflow(
            ExecutionId::new(),
            history,
            external_activity_workflow,
            Value::Null,
        )
        .await;
        assert!(
            matches!(outcome, WorkflowOutcome::Suspended { .. }),
            "{outcome:?}"
        );
    }

    #[tokio::test]
    async fn completion_that_skips_a_stashed_external_signal_is_an_nd_failure() {
        // The drive drains the request into the external stash. The guard
        // must still see it.
        let signal_id = crate::types::ExternalSignalId::new();
        let history = vec![
            started(),
            WorkflowEvent::ExternalSignalRequested {
                signal_id,
                target: crate::types::ExternalTarget::ExecutionId(ExecutionId::new()),
                signal_name: "poke".to_string(),
                payload: Value::Null,
                idempotency_key: None,
            },
            WorkflowEvent::ExternalSignalDelivered { signal_id },
        ];
        let outcome = run_workflow(ExecutionId::new(), history, echo_workflow, Value::Null).await;
        let details = nd_details(outcome);
        assert_eq!(details.actual.as_deref(), Some("ExternalSignalRequested"));
        assert_eq!(details.event_index, Some(1));
    }

    #[tokio::test]
    async fn suspension_with_only_a_pending_signal_still_suspends() {
        // A signal that the code has not awaited yet is not drift.
        let history = vec![
            started(),
            WorkflowEvent::SignalReceived {
                signal_name: "other".to_string(),
                payload: Value::Null,
            },
        ];
        let outcome = run_workflow(
            ExecutionId::new(),
            history,
            signal_wait_workflow,
            Value::Null,
        )
        .await;
        assert!(
            matches!(outcome, WorkflowOutcome::Suspended { .. }),
            "{outcome:?}"
        );
    }

    #[tokio::test]
    async fn author_error_that_skips_a_recorded_activity_still_fails_terminally() {
        // The guard skips the author `Err` arm, as the strict executor does.
        // A fail-fast join that returns `Err` does not poll every branch.
        let history = vec![started(), scheduled_send_email()];
        let outcome =
            run_workflow(ExecutionId::new(), history, failing_workflow, Value::Null).await;
        assert!(
            matches!(
                outcome,
                WorkflowOutcome::Failed {
                    non_deterministic_details: None,
                    ..
                }
            ),
            "{outcome:?}"
        );
    }

    #[tokio::test]
    async fn executor_suspends_on_new_activity() {
        let exec_id = ExecutionId::new();
        let input = serde_json::json!({"to": "alice@example.com"});

        // History has only WorkflowStarted -- no activity events.
        // The workflow will call execute_activity_raw which will emit a
        // ScheduleActivity command and block on the oneshot.
        let history = vec![WorkflowEvent::WorkflowStarted {
            input: input.clone(),
            timestamp: Timestamp::now(),
            last_completion_result: None,
            last_error: None,
            scheduled_time: None,
        }];

        let outcome = run_workflow(exec_id, history, activity_workflow, input).await;

        match outcome {
            WorkflowOutcome::Suspended { commands } => {
                assert_eq!(commands.len(), 1, "expected exactly one command");
                assert!(
                    matches!(&commands[0], WorkflowCommand::ScheduleActivity { name, .. } if name == "send_email"),
                    "expected ScheduleActivity command for send_email"
                );
            }
            other => panic!("expected Suspended, got {other:?}"),
        }
    }

    /// A workflow that triggers `continue_as_new` mid-flight.
    fn continue_as_new_workflow<'a>(
        ctx: &'a WorkflowContext,
        input: Value,
    ) -> Pin<Box<dyn std::future::Future<Output = Result<Value, String>> + Send + 'a>> {
        Box::pin(async move {
            // The future returned by continue_as_new never resolves on its
            // own. It holds a park token, so the executor suspends, drains
            // the command and surfaces it as ContinuedAsNew.
            let _ = ctx
                .continue_as_new(serde_json::json!({"prev": input}))
                .await;
            unreachable!("continue_as_new must not resolve");
        })
    }

    #[tokio::test]
    async fn executor_returns_continued_as_new_when_command_drained() {
        let exec_id = ExecutionId::new();
        let history = vec![WorkflowEvent::WorkflowStarted {
            input: Value::Null,
            timestamp: Timestamp::now(),
            last_completion_result: None,
            last_error: None,
            scheduled_time: None,
        }];

        let outcome = run_workflow(
            exec_id,
            history,
            continue_as_new_workflow,
            serde_json::json!("v1"),
        )
        .await;

        match outcome {
            WorkflowOutcome::ContinuedAsNew { input, .. } => {
                assert_eq!(input, serde_json::json!({"prev": "v1"}));
            }
            other => panic!("expected ContinuedAsNew, got {other:?}"),
        }
    }

    #[tokio::test]
    async fn executor_replays_activity_from_history() {
        let exec_id = ExecutionId::new();
        let activity_id = ActivityExecId::new();
        let input = serde_json::json!({"to": "alice@example.com"});
        let activity_output = serde_json::json!({"email_id": "msg-001"});

        // Full history with completed activity -- replay should complete.
        let history = vec![
            WorkflowEvent::WorkflowStarted {
                input: input.clone(),
                timestamp: Timestamp::now(),
                last_completion_result: None,
                last_error: None,
                scheduled_time: None,
            },
            WorkflowEvent::ActivityScheduled {
                activity_id,
                name: "send_email".into(),
                input: input.clone(),
                queue: "default".into(),
                result_cap: None,
            },
            WorkflowEvent::ActivityCompleted {
                activity_id,
                output: activity_output.clone(),
            },
        ];

        let outcome = run_workflow(exec_id, history, activity_workflow, input).await;

        match outcome {
            WorkflowOutcome::Completed { output, .. } => {
                assert_eq!(output, activity_output);
            }
            other => panic!("expected Completed, got {other:?}"),
        }
    }

    /// A workflow that reacts to a `cancel` signal via a push-based handler
    /// (issue #546) instead of a hand-coded `wait_for_signal` interleave.
    ///
    /// Dispatch waits for the next history-consulting call (see the doc comment
    /// of `register_and_dispatch_signal_handler`). So this reads the
    /// handler-mutated flag *after* a trivial deterministic primitive call, not
    /// on the next line. `ctx.system_now()` is cheap and replay-safe. Like any
    /// other `match_history`-routed call, it triggers the pump. A real workflow
    /// would usually have an activity, timer or loop in between instead.
    fn signal_handler_workflow<'a>(
        ctx: &'a WorkflowContext,
        _input: Value,
    ) -> Pin<Box<dyn std::future::Future<Output = Result<Value, String>> + Send + 'a>> {
        Box::pin(async move {
            let cancelled = std::sync::Arc::new(std::sync::Mutex::new(false));
            let c = cancelled.clone();
            ctx.register_signal_handler_raw("cancel", move |_payload| {
                *c.lock().unwrap() = true;
            });
            let _ = ctx.system_now();
            Ok(serde_json::json!({"cancelled": *cancelled.lock().unwrap()}))
        })
    }

    #[tokio::test]
    async fn executor_dispatches_signal_handler_end_to_end() {
        // The full production path: run_workflow drives the workflow function
        // as the worker would. A signal is in history before the handler is
        // registered.
        let exec_id = ExecutionId::new();
        let history = vec![
            WorkflowEvent::WorkflowStarted {
                input: Value::Null,
                timestamp: Timestamp::now(),
                last_completion_result: None,
                last_error: None,
                scheduled_time: None,
            },
            WorkflowEvent::SignalReceived {
                signal_name: "cancel".into(),
                payload: serde_json::json!({"reason": "user_requested"}),
            },
        ];

        let outcome = run_workflow(exec_id, history, signal_handler_workflow, Value::Null).await;

        match outcome {
            WorkflowOutcome::Completed { output, .. } => {
                assert_eq!(output, serde_json::json!({"cancelled": true}));
            }
            other => panic!("expected Completed, got {other:?}"),
        }
    }

    #[tokio::test]
    async fn executor_signal_handler_workflow_completes_with_no_signal_recorded() {
        let exec_id = ExecutionId::new();
        let history = vec![WorkflowEvent::WorkflowStarted {
            input: Value::Null,
            timestamp: Timestamp::now(),
            last_completion_result: None,
            last_error: None,
            scheduled_time: None,
        }];

        let outcome = run_workflow(exec_id, history, signal_handler_workflow, Value::Null).await;

        match outcome {
            WorkflowOutcome::Completed { output, .. } => {
                assert_eq!(output, serde_json::json!({"cancelled": false}));
            }
            other => panic!("expected Completed, got {other:?}"),
        }
    }

    // ── signal.unhandled plumb-through via drive_workflow (issue #684) ─────
    //
    // The executor NO LONGER emits harvest.signal.unhandled. It computes the
    // unconsumed-signal map at the terminal frontier and carries it out on the
    // Completed/Failed outcome. The worker emits from it, like the
    // record_workflow_terminal of #519. These tests prove three things:
    // (a) the terminal outcomes carry the map, (b) Suspended does not, and
    // (c) the executor itself emits NOTHING. A recorder passed in sees zero
    // samples.

    /// Recording double: fails the test if the executor ever emits a sample.
    #[derive(Default)]
    struct UnhandledSignalRecorder {
        samples: std::sync::Mutex<Vec<(String, String)>>,
    }

    impl MetricsRecorder for UnhandledSignalRecorder {
        fn record_signal_unhandled(&self, workflow_name: &str, queue: &str) {
            self.samples
                .lock()
                .unwrap()
                .push((workflow_name.to_owned(), queue.to_owned()));
        }
    }

    fn span_meta(workflow_name: &str, queue_name: &str) -> WorkflowExecuteSpanMeta {
        WorkflowExecuteSpanMeta {
            workflow_name: workflow_name.to_owned(),
            workflow_id: String::new(),
            shard_id: 0,
            queue_name: queue_name.to_owned(),
            drive_clock: None,
            is_replay: false,
            link_traceparent: None,
            build_id: None,
            execution_timeout: None,
            deadline_at: None,
            parent_execution_id: None,
            start_provenance: crate::types::StartProvenance::default(),
            cancellation_reason: None,
        }
    }

    // ── Cancellation seam (issue #2021) ───────────────────────────────────

    /// Returns the reason `ctx.cancellation_reason()` reports.
    fn reports_cancellation<'a>(
        ctx: &'a WorkflowContext,
        _input: Value,
    ) -> Pin<Box<dyn std::future::Future<Output = Result<Value, String>> + Send + 'a>> {
        Box::pin(async move { Ok(serde_json::json!(ctx.cancellation_reason())) })
    }

    async fn reported_cancellation(
        history: Vec<WorkflowEvent>,
        seam: Option<&str>,
        meta: bool,
    ) -> Value {
        let mut span_meta = span_meta("wf", "q");
        span_meta.cancellation_reason = seam.map(str::to_owned);
        let (outcome, _, _, _) = run_workflow_with_state_and_history_policy(
            ExecutionId::new(),
            history,
            reports_cancellation,
            Value::Null,
            empty_shared_state(),
            WorkflowHistoryPolicy::default(),
            meta.then_some(&span_meta),
            &[],
            &[],
            std::sync::Arc::new(crate::telemetry::NoOpMetrics),
        )
        .await;
        match outcome {
            WorkflowOutcome::Completed { output, .. } => output,
            other => panic!("expected Completed, got {other:?}"),
        }
    }

    fn started_only() -> Vec<WorkflowEvent> {
        started_then_late_signal()[..1].to_vec()
    }

    #[tokio::test]
    async fn the_span_meta_reason_reaches_the_context() {
        let reason = reported_cancellation(started_only(), Some("stop"), true).await;
        assert_eq!(reason, serde_json::json!("stop"));
    }

    #[tokio::test]
    async fn no_span_meta_reason_keeps_the_context_uncancelled() {
        assert_eq!(
            reported_cancellation(started_only(), None, true).await,
            Value::Null
        );
        assert_eq!(
            reported_cancellation(started_only(), None, false).await,
            Value::Null
        );
    }

    #[tokio::test]
    async fn the_advancing_clock_path_also_reads_the_span_meta_reason() {
        let mut meta = span_meta("wf", "q");
        meta.cancellation_reason = Some("stop".into());
        let (outcome, _, _, _) = run_workflow_with_state_advancing_clock(
            ExecutionId::new(),
            started_only(),
            reports_cancellation,
            Value::Null,
            empty_shared_state(),
            Some(&meta),
            std::sync::Arc::new(crate::telemetry::NoOpMetrics),
            None,
        )
        .await;
        assert!(
            matches!(outcome, WorkflowOutcome::Completed { ref output, .. } if *output == serde_json::json!("stop")),
            "{outcome:?}"
        );
    }

    #[tokio::test]
    async fn a_recorded_cancel_wins_over_the_span_meta_reason() {
        let mut history = started_only();
        history.push(WorkflowEvent::WorkflowCancelled {
            reason: "recorded".into(),
        });
        let reason = reported_cancellation(history.clone(), Some("seam"), true).await;
        assert_eq!(reason, serde_json::json!("recorded"));
        let reason = reported_cancellation(history, None, true).await;
        assert_eq!(reason, serde_json::json!("recorded"));
    }

    fn started_then_late_signal() -> Vec<WorkflowEvent> {
        vec![
            WorkflowEvent::WorkflowStarted {
                input: Value::Null,
                timestamp: Timestamp::now(),
                last_completion_result: None,
                last_error: None,
                scheduled_time: None,
            },
            WorkflowEvent::SignalReceived {
                signal_name: "late_signal".into(),
                payload: Value::Null,
            },
        ]
    }

    #[tokio::test]
    async fn completed_outcome_carries_unhandled_signals_and_executor_does_not_emit() {
        // A workflow completes with a delivered SignalReceived never consumed.
        // Its Completed outcome CARRIES the unconsumed map. The executor emits
        // NOTHING itself; the worker emits from the carried map.
        let recorder = std::sync::Arc::new(UnhandledSignalRecorder::default());
        let meta = span_meta("notif", "q");
        let (outcome, _cmds, _span, _resolved_router) = run_workflow_with_state_advancing_clock(
            ExecutionId::new(),
            started_then_late_signal(),
            echo_workflow,
            Value::Null,
            empty_shared_state(),
            Some(&meta),
            recorder.clone(),
            None,
        )
        .await;
        match outcome {
            WorkflowOutcome::Completed {
                unhandled_signals, ..
            } => {
                assert_eq!(unhandled_signals.get("late_signal"), Some(&1));
                assert_eq!(unhandled_signals.len(), 1);
            }
            other => panic!("expected Completed, got {other:?}"),
        }
        assert!(
            recorder.samples.lock().unwrap().is_empty(),
            "the executor must NOT emit harvest.signal.unhandled — the worker does"
        );
    }

    #[tokio::test]
    async fn failed_outcome_carries_unhandled_signals() {
        // A workflow that FAILS while leaving a signal unconsumed still carries
        // the unconsumed map (a failed run with leftover signals is legitimately
        // "unhandled").
        let recorder = std::sync::Arc::new(UnhandledSignalRecorder::default());
        let meta = span_meta("notif", "q");
        let (outcome, _cmds, _span, _resolved_router) = run_workflow_with_state_advancing_clock(
            ExecutionId::new(),
            started_then_late_signal(),
            failing_workflow,
            Value::Null,
            empty_shared_state(),
            Some(&meta),
            recorder.clone(),
            None,
        )
        .await;
        match outcome {
            WorkflowOutcome::Failed {
                unhandled_signals, ..
            } => assert_eq!(unhandled_signals.get("late_signal"), Some(&1)),
            other => panic!("expected Failed, got {other:?}"),
        }
        assert!(recorder.samples.lock().unwrap().is_empty());
    }

    #[tokio::test]
    async fn suspended_outcome_carries_no_unhandled_signals() {
        // Suspended is not a terminal arm — it has no unhandled_signals field,
        // and the executor emits nothing.
        let recorder = std::sync::Arc::new(UnhandledSignalRecorder::default());
        let meta = span_meta("notif", "q");
        let (outcome, _cmds, _span, _resolved_router) = run_workflow_with_state_advancing_clock(
            ExecutionId::new(),
            started_then_late_signal(),
            activity_workflow, // suspends on send_email (not in history)
            Value::Null,
            empty_shared_state(),
            Some(&meta),
            recorder.clone(),
            None,
        )
        .await;
        assert!(matches!(outcome, WorkflowOutcome::Suspended { .. }));
        assert!(
            recorder.samples.lock().unwrap().is_empty(),
            "a suspended workflow must not emit or carry harvest.signal.unhandled"
        );
    }

    // ── Issue #1797: deterministic suspension readiness ─────────────────

    /// Waits `delay_ms` on a foreign tokio timer, then schedules one activity.
    /// The timer is not a Harvest future, so the executor must wait for it.
    fn foreign_delay_then_activity_workflow<'a>(
        ctx: &'a WorkflowContext,
        input: Value,
    ) -> Pin<Box<dyn std::future::Future<Output = Result<Value, String>> + Send + 'a>> {
        Box::pin(async move {
            let delay_ms = input["delay_ms"].as_u64().unwrap_or(0);
            tokio::time::sleep(Duration::from_millis(delay_ms)).await;
            ctx.execute_activity_raw("send_email", input, "default")
                .await
                .map_err(|e| e.to_string())
        })
    }

    /// Yields to the runtime many times, then schedules one activity.
    /// This is the hot-swap trampoline shape that C9 warns about.
    fn yielding_then_activity_workflow<'a>(
        ctx: &'a WorkflowContext,
        input: Value,
    ) -> Pin<Box<dyn std::future::Future<Output = Result<Value, String>> + Send + 'a>> {
        Box::pin(async move {
            for _ in 0..1_000 {
                tokio::task::yield_now().await;
            }
            ctx.execute_activity_raw("send_email", input, "default")
                .await
                .map_err(|e| e.to_string())
        })
    }

    /// Parks on a condition that never becomes true. No command is pushed.
    fn false_condition_workflow<'a>(
        ctx: &'a WorkflowContext,
        _input: Value,
    ) -> Pin<Box<dyn std::future::Future<Output = Result<Value, String>> + Send + 'a>> {
        Box::pin(async move {
            ctx.await_condition(|| false)
                .await
                .map_err(|e| e.to_string())?;
            Ok(Value::Null)
        })
    }

    /// Parks on a new durable timer.
    fn timer_workflow<'a>(
        ctx: &'a WorkflowContext,
        _input: Value,
    ) -> Pin<Box<dyn std::future::Future<Output = Result<Value, String>> + Send + 'a>> {
        Box::pin(async move {
            ctx.timer("wait", 5).await.map_err(|e| e.to_string())?;
            Ok(Value::Null)
        })
    }

    /// Parks on a new durable mutex acquire.
    fn mutex_workflow<'a>(
        ctx: &'a WorkflowContext,
        _input: Value,
    ) -> Pin<Box<dyn std::future::Future<Output = Result<Value, String>> + Send + 'a>> {
        Box::pin(async move {
            let _guard = ctx.mutex("k").acquire().await.map_err(|e| e.to_string())?;
            Ok(Value::Null)
        })
    }

    /// Returns `true` when `outcome` is a one-command `send_email` suspension.
    fn is_send_email_suspension(outcome: &WorkflowOutcome) -> bool {
        matches!(
            outcome,
            WorkflowOutcome::Suspended { commands }
                if commands.len() == 1
                    && matches!(
                        &commands[0],
                        WorkflowCommand::ScheduleActivity { name, .. } if name == "send_email"
                    )
        )
    }

    /// Returns `Pending` once and wakes itself during that poll, as
    /// `futures::FuturesUnordered` sees a child that yields.
    struct SelfWakeOnce(bool);

    impl std::future::Future for SelfWakeOnce {
        type Output = Result<Value, String>;

        fn poll(
            mut self: Pin<&mut Self>,
            cx: &mut std::task::Context<'_>,
        ) -> std::task::Poll<Self::Output> {
            if self.0 {
                return std::task::Poll::Ready(Ok(Value::Null));
            }
            self.0 = true;
            cx.waker().wake_by_ref();
            std::task::Poll::Pending
        }
    }

    /// Parks one activity, then lets two children wake themselves, then
    /// schedules two more activities, all in one `FuturesUnordered`.
    /// After two self-wakes, `FuturesUnordered` returns `Pending` before it
    /// polls the last two activities.
    fn early_yield_fan_out_workflow<'a>(
        ctx: &'a WorkflowContext,
        _input: Value,
    ) -> Pin<Box<dyn std::future::Future<Output = Result<Value, String>> + Send + 'a>> {
        Box::pin(async move {
            use futures::StreamExt as _;
            type Branch<'b> =
                Pin<Box<dyn std::future::Future<Output = Result<Value, String>> + Send + 'b>>;
            let activity = |name: &'static str| -> Branch<'a> {
                Box::pin(async move {
                    ctx.execute_activity_raw(name, Value::Null, "default")
                        .await
                        .map_err(|e| e.to_string())
                })
            };
            let mut branches = futures::stream::FuturesUnordered::<Branch<'a>>::new();
            branches.push(activity("a0"));
            branches.push(Box::pin(SelfWakeOnce(false)));
            branches.push(Box::pin(SelfWakeOnce(false)));
            branches.push(activity("a1"));
            branches.push(activity("a2"));
            while let Some(result) = branches.next().await {
                result?;
            }
            Ok(Value::Null)
        })
    }

    /// A wake during the poll means a future is ready, so the cycle must
    /// poll again before it asks whether it is suspended. Otherwise a
    /// combinator that yields early leaves siblings undispatched.
    #[tokio::test]
    async fn a_wake_during_the_poll_is_polled_again_before_suspending() {
        let outcome = run_workflow(
            ExecutionId::new(),
            vec![started()],
            early_yield_fan_out_workflow,
            Value::Null,
        )
        .await;
        let WorkflowOutcome::Suspended { commands } = outcome else {
            panic!("expected a suspension, got {outcome:?}");
        };
        let names: Vec<&str> = commands
            .iter()
            .filter_map(|c| match c {
                WorkflowCommand::ScheduleActivity { name, .. } => Some(name.as_str()),
                _ => None,
            })
            .collect();
        assert_eq!(names, ["a0", "a1", "a2"], "every branch must be dispatched");
    }

    /// Wakes itself on every poll and never resolves.
    struct SpinForever;

    impl std::future::Future for SpinForever {
        type Output = ();

        fn poll(self: Pin<&mut Self>, cx: &mut std::task::Context<'_>) -> std::task::Poll<()> {
            cx.waker().wake_by_ref();
            std::task::Poll::Pending
        }
    }

    /// Races a durable timer against a future that only wakes itself.
    fn timer_or_spin_workflow<'a>(
        ctx: &'a WorkflowContext,
        _input: Value,
    ) -> Pin<Box<dyn std::future::Future<Output = Result<Value, String>> + Send + 'a>> {
        Box::pin(async move {
            tokio::select! {
                biased;
                fired = ctx.timer("deadline", 60) => {
                    fired.map_err(|e| e.to_string())?;
                    Ok(serde_json::json!("timer"))
                }
                () = SpinForever => Ok(serde_json::json!("spin")),
            }
        })
    }

    /// Parks one activity, then runs 300 self-woken children, then
    /// schedules a second activity, all in one `FuturesUnordered`.
    fn long_early_yield_fan_out_workflow<'a>(
        ctx: &'a WorkflowContext,
        _input: Value,
    ) -> Pin<Box<dyn std::future::Future<Output = Result<Value, String>> + Send + 'a>> {
        Box::pin(async move {
            use futures::StreamExt as _;
            type Branch<'b> =
                Pin<Box<dyn std::future::Future<Output = Result<Value, String>> + Send + 'b>>;
            let activity = |name: &'static str| -> Branch<'a> {
                Box::pin(async move {
                    ctx.execute_activity_raw(name, Value::Null, "default")
                        .await
                        .map_err(|e| e.to_string())
                })
            };
            let mut branches = futures::stream::FuturesUnordered::<Branch<'a>>::new();
            branches.push(activity("first"));
            for _ in 0..300 {
                branches.push(Box::pin(SelfWakeOnce(false)));
            }
            branches.push(activity("last"));
            while let Some(result) = branches.next().await {
                result?;
            }
            Ok(Value::Null)
        })
    }

    /// A long but finite run of ready futures beside a parked Harvest future
    /// must run to the end. No fixed poll count may cut the batch short.
    #[tokio::test(start_paused = true)]
    async fn a_long_finite_run_of_ready_futures_is_polled_to_the_end() {
        let outcome = run_workflow(
            ExecutionId::new(),
            vec![started()],
            long_early_yield_fan_out_workflow,
            Value::Null,
        )
        .await;
        let WorkflowOutcome::Suspended { commands } = &outcome else {
            panic!("expected a suspension, got {outcome:?}");
        };
        let names: Vec<&str> = commands
            .iter()
            .filter_map(|c| match c {
                WorkflowCommand::ScheduleActivity { name, .. } => Some(name.as_str()),
                _ => None,
            })
            .collect();
        assert_eq!(names, ["first", "last"], "every branch must be dispatched");
    }

    /// A future that wakes itself forever never lets the cycle settle, even
    /// beside a parked Harvest future. That is a deadlock: the task fails and
    /// is retried. The cycle never suspends with a partial batch. Real time:
    /// a paused clock never advances while the runtime is busy.
    #[tokio::test]
    async fn a_self_waking_future_beside_a_park_fails_the_task() {
        let outcome = run_workflow(
            ExecutionId::new(),
            vec![started()],
            timer_or_spin_workflow,
            Value::Null,
        )
        .await;
        assert!(
            matches!(outcome, WorkflowOutcome::TaskFailed { .. }),
            "got {outcome:?}"
        );
    }

    /// AC RED 1: the outcome must not depend on how long a step takes.
    /// A 150 ms step used to lose the race with the 100 ms suspension
    /// timer and suspend with zero commands. A 50 ms step did not.
    #[tokio::test(start_paused = true)]
    async fn suspension_outcome_does_not_depend_on_step_duration() {
        for delay_ms in [50_u64, 150, 1_500] {
            let outcome = run_workflow(
                ExecutionId::new(),
                vec![started()],
                foreign_delay_then_activity_workflow,
                serde_json::json!({ "delay_ms": delay_ms }),
            )
            .await;
            assert!(
                is_send_email_suspension(&outcome),
                "a {delay_ms} ms step must still suspend on send_email, got {outcome:?}"
            );
        }
    }

    /// AC RED 2: a foreign await that outlives the deadlock timeout fails
    /// the workflow task, which the worker retries. It must not end the run,
    /// and it must not suspend with a partial command set.
    #[tokio::test(start_paused = true)]
    async fn foreign_await_past_the_deadlock_timeout_fails_the_task_not_the_run() {
        let outcome = run_workflow(
            ExecutionId::new(),
            vec![started()],
            foreign_delay_then_activity_workflow,
            serde_json::json!({ "delay_ms": 3_000 }),
        )
        .await;
        match outcome {
            WorkflowOutcome::TaskFailed { error } => assert!(
                error.contains("potential deadlock detected"),
                "unexpected task failure: {error}"
            ),
            other => panic!("a deadlocked cycle must fail the task, got {other:?}"),
        }
    }

    /// Parks on a renewable timer. `ArmTimer` has no result channel, so only
    /// the park token keeps this cycle parked.
    fn renewable_timer_workflow<'a>(
        ctx: &'a WorkflowContext,
        _input: Value,
    ) -> Pin<Box<dyn std::future::Future<Output = Result<Value, String>> + Send + 'a>> {
        Box::pin(async move {
            ctx.start_timer("renewable", 5)
                .await_fire()
                .await
                .map_err(|e| e.to_string())?;
            Ok(Value::Null)
        })
    }

    /// Races an activity against a timer.
    fn race_workflow<'a>(
        ctx: &'a WorkflowContext,
        _input: Value,
    ) -> Pin<Box<dyn std::future::Future<Output = Result<Value, String>> + Send + 'a>> {
        Box::pin(async move {
            ctx.race()
                .activity_raw("send_email", Value::Null, "default")
                .timer(Duration::from_secs(5))
                .run()
                .await
                .map_err(|e| e.to_string())?;
            Ok(Value::Null)
        })
    }

    /// Parks on a false condition with a timeout timer.
    fn condition_timeout_workflow<'a>(
        ctx: &'a WorkflowContext,
        _input: Value,
    ) -> Pin<Box<dyn std::future::Future<Output = Result<Value, String>> + Send + 'a>> {
        Box::pin(async move {
            ctx.await_condition_timeout("condition", 5, || false)
                .await
                .map_err(|e| e.to_string())?;
            Ok(Value::Null)
        })
    }

    /// Parks on a local activity.
    fn local_activity_workflow<'a>(
        ctx: &'a WorkflowContext,
        _input: Value,
    ) -> Pin<Box<dyn std::future::Future<Output = Result<Value, String>> + Send + 'a>> {
        Box::pin(async move {
            ctx.execute_local_activity_raw("local", Value::Null, None, None)
                .await
                .map_err(|e| e.to_string())
        })
    }

    /// Parks on a child workflow.
    fn child_workflow<'a>(
        ctx: &'a WorkflowContext,
        _input: Value,
    ) -> Pin<Box<dyn std::future::Future<Output = Result<Value, String>> + Send + 'a>> {
        Box::pin(async move {
            ctx.spawn_child_workflow_raw("child", Value::Null)
                .await
                .map_err(|e| e.to_string())
        })
    }

    /// Parks on an external workflow's result.
    fn external_await_workflow<'a>(
        ctx: &'a WorkflowContext,
        _input: Value,
    ) -> Pin<Box<dyn std::future::Future<Output = Result<Value, String>> + Send + 'a>> {
        Box::pin(async move {
            ctx.await_external_workflow_value(ExecutionId::new())
                .await
                .map_err(|e| e.to_string())
        })
    }

    /// The variant names of a suspension's commands, or of the outcome.
    fn outcome_shape(outcome: &WorkflowOutcome) -> Vec<String> {
        match outcome {
            WorkflowOutcome::Suspended { commands } => commands
                .iter()
                .map(|c| {
                    let debug = format!("{c:?}");
                    debug
                        .split([' ', '(', '{'])
                        .next()
                        .unwrap_or_default()
                        .to_string()
                })
                .collect(),
            other => vec![
                format!("{other:?}")
                    .split([' ', '(', '{'])
                    .next()
                    .unwrap_or_default()
                    .to_string(),
            ],
        }
    }

    /// Every Harvest park kind suspends at once with its own command. The
    /// paused clock must not move, because the executor no longer waits on a
    /// timer to decide.
    #[tokio::test(start_paused = true)]
    async fn harvest_parks_suspend_without_waiting_on_the_clock() {
        let cases: [(&str, WorkflowHandlerFn, &[&str]); 12] = [
            ("activity", activity_workflow, &["ScheduleActivity"]),
            ("timer", timer_workflow, &["StartTimer"]),
            ("signal", signal_wait_workflow, &["WaitForSignal"]),
            ("mutex", mutex_workflow, &["AcquireMutex"]),
            ("condition", false_condition_workflow, &[]),
            (
                "continue_as_new",
                continue_as_new_workflow,
                &["ContinuedAsNew"],
            ),
            (
                "renewable_timer",
                renewable_timer_workflow,
                &["ArmTimer", "ArmTimer"],
            ),
            (
                "race",
                race_workflow,
                &["RecordMarker", "ScheduleActivity", "StartTimer"],
            ),
            (
                "condition_timeout",
                condition_timeout_workflow,
                &["StartTimer"],
            ),
            (
                "local_activity",
                local_activity_workflow,
                &["RunLocalActivity"],
            ),
            ("child", child_workflow, &["StartChildWorkflow"]),
            (
                "external_await",
                external_await_workflow,
                &["AwaitExternalWorkflow"],
            ),
        ];
        for (name, handler, expected) in cases {
            let started_at = tokio::time::Instant::now();
            let outcome =
                run_workflow(ExecutionId::new(), vec![started()], handler, Value::Null).await;
            assert_eq!(
                started_at.elapsed(),
                Duration::ZERO,
                "{name}: the executor waited on the clock before it suspended"
            );
            assert_eq!(outcome_shape(&outcome), expected, "{name}: got {outcome:?}");
        }
    }

    /// Races a 60 s durable timer against a foreign step of `delay_ms`.
    /// The timer is a Harvest future, so it parks before the step ends.
    fn timer_or_foreign_step_workflow<'a>(
        ctx: &'a WorkflowContext,
        input: Value,
    ) -> Pin<Box<dyn std::future::Future<Output = Result<Value, String>> + Send + 'a>> {
        Box::pin(async move {
            let delay_ms = input["delay_ms"].as_u64().unwrap_or(0);
            let timer = ctx.timer("deadline", 60);
            let step = tokio::time::sleep(Duration::from_millis(delay_ms));
            tokio::pin!(timer, step);
            tokio::select! {
                biased;
                fired = &mut timer => {
                    fired.map_err(|e| e.to_string())?;
                    Ok(serde_json::json!("timer"))
                }
                () = &mut step => Ok(serde_json::json!("step")),
            }
        })
    }

    /// AC RED 1, Harvest side: a parked Harvest future decides the cycle,
    /// not the duration of a foreign step beside it. The old timer gave
    /// `Completed("step")` at 50 ms and a suspension at 150 ms.
    #[tokio::test(start_paused = true)]
    async fn a_parked_harvest_future_decides_the_cycle_not_the_step_duration() {
        for delay_ms in [50_u64, 150, 1_500] {
            let outcome = run_workflow(
                ExecutionId::new(),
                vec![started()],
                timer_or_foreign_step_workflow,
                serde_json::json!({ "delay_ms": delay_ms }),
            )
            .await;
            assert_eq!(
                outcome_shape(&outcome),
                ["StartTimer"],
                "{delay_ms} ms: got {outcome:?}"
            );
        }
    }

    /// Polls a condition and an activity once each, drops both, waits on a
    /// foreign step, then schedules `send_email`.
    fn dropped_parks_workflow<'a>(
        ctx: &'a WorkflowContext,
        _input: Value,
    ) -> Pin<Box<dyn std::future::Future<Output = Result<Value, String>> + Send + 'a>> {
        Box::pin(async move {
            let mut condition = ctx.await_condition(|| false);
            assert!(futures::poll!(&mut condition).is_pending());
            drop(condition);
            let mut dropped = Box::pin(ctx.execute_activity_raw("dropped", Value::Null, "default"));
            assert!(futures::poll!(dropped.as_mut()).is_pending());
            drop(dropped);
            tokio::time::sleep(Duration::from_millis(150)).await;
            ctx.execute_activity_raw("send_email", Value::Null, "default")
                .await
                .map_err(|e| e.to_string())
        })
    }

    /// A dropped Harvest future must not keep the cycle parked. A leaked
    /// park token or an open channel would suspend at the foreign step.
    #[tokio::test(start_paused = true)]
    async fn a_dropped_harvest_future_does_not_keep_the_cycle_parked() {
        let outcome = run_workflow(
            ExecutionId::new(),
            vec![started()],
            dropped_parks_workflow,
            Value::Null,
        )
        .await;
        let WorkflowOutcome::Suspended { commands } = &outcome else {
            panic!("expected a suspension, got {outcome:?}");
        };
        let names: Vec<&str> = commands
            .iter()
            .filter_map(|c| match c {
                WorkflowCommand::ScheduleActivity { name, .. } => Some(name.as_str()),
                _ => None,
            })
            .collect();
        assert_eq!(names, ["dropped", "send_email"], "got {outcome:?}");
    }

    /// History with a started run and one acquired session on `gpu`.
    fn open_session_events() -> Vec<WorkflowEvent> {
        let acquire_id = ActivityExecId::new();
        vec![
            started(),
            WorkflowEvent::MarkerRecorded {
                name: "session:1".into(),
                details: Value::from(uuid::Uuid::new_v4().to_string()),
            },
            WorkflowEvent::ActivityScheduled {
                activity_id: acquire_id,
                name: crate::context::SESSION_ACQUIRE_ACTIVITY_NAME.into(),
                input: Value::Null,
                queue: "gpu".into(),
                result_cap: None,
            },
            WorkflowEvent::ActivityCompleted {
                activity_id: acquire_id,
                output: serde_json::json!("worker-1"),
            },
        ]
    }

    /// Opens the session, drops it, then schedules `next`.
    fn drop_session_then_step_workflow<'a>(
        ctx: &'a WorkflowContext,
        _input: Value,
    ) -> Pin<Box<dyn std::future::Future<Output = Result<Value, String>> + Send + 'a>> {
        Box::pin(async move {
            let session = ctx
                .create_session(crate::context::SessionOptions::new("gpu"))
                .await
                .map_err(|e| e.to_string())?;
            drop(session);
            ctx.execute_activity_raw("next", Value::Null, "default")
                .await
                .map_err(|e| e.to_string())
        })
    }

    /// Opens the session, then waits on a member activity with it live.
    fn hold_session_across_park_workflow<'a>(
        ctx: &'a WorkflowContext,
        _input: Value,
    ) -> Pin<Box<dyn std::future::Future<Output = Result<Value, String>> + Send + 'a>> {
        Box::pin(async move {
            let session = ctx
                .create_session(crate::context::SessionOptions::new("gpu"))
                .await
                .map_err(|e| e.to_string())?;
            session
                .execute_activity_raw("member", Value::Null, "gpu")
                .await
                .map_err(|e| e.to_string())
        })
    }

    fn scheduled_names(outcome: &WorkflowOutcome) -> Vec<&str> {
        let WorkflowOutcome::Suspended { commands } = outcome else {
            panic!("expected a suspension, got {outcome:?}");
        };
        commands
            .iter()
            .filter_map(|c| match c {
                WorkflowCommand::ScheduleActivity { name, .. } => Some(name.as_str()),
                _ => None,
            })
            .collect()
    }

    /// Issue #2193: a session that the body drops mid-run is released in the
    /// same cycle that parks.
    #[tokio::test]
    async fn a_session_dropped_before_a_park_is_released() {
        let outcome = run_workflow(
            ExecutionId::new(),
            open_session_events(),
            drop_session_then_step_workflow,
            Value::Null,
        )
        .await;
        assert_eq!(
            scheduled_names(&outcome),
            [crate::context::SESSION_DROP_RELEASE_ACTIVITY_NAME, "next"]
        );
    }

    /// Opens two sessions, drops both, then schedules `next`.
    fn drop_two_sessions_then_step_workflow<'a>(
        ctx: &'a WorkflowContext,
        _input: Value,
    ) -> Pin<Box<dyn std::future::Future<Output = Result<Value, String>> + Send + 'a>> {
        Box::pin(async move {
            let first = ctx
                .create_session(crate::context::SessionOptions::new("gpu"))
                .await
                .map_err(|e| e.to_string())?;
            let second = ctx
                .create_session(crate::context::SessionOptions::new("gpu"))
                .await
                .map_err(|e| e.to_string())?;
            drop(first);
            drop(second);
            ctx.execute_activity_raw("next", Value::Null, "default")
                .await
                .map_err(|e| e.to_string())
        })
    }

    /// Issue #2193: each dropped session gets its own release.
    #[tokio::test]
    async fn two_sessions_dropped_in_one_cycle_get_two_releases() {
        let mut events = open_session_events();
        let second_acquire = ActivityExecId::new();
        events.push(WorkflowEvent::MarkerRecorded {
            name: "session:2".into(),
            details: Value::from(uuid::Uuid::new_v4().to_string()),
        });
        events.push(WorkflowEvent::ActivityScheduled {
            activity_id: second_acquire,
            name: crate::context::SESSION_ACQUIRE_ACTIVITY_NAME.into(),
            input: Value::Null,
            queue: "gpu".into(),
            result_cap: None,
        });
        events.push(WorkflowEvent::ActivityCompleted {
            activity_id: second_acquire,
            output: serde_json::json!("worker-1"),
        });
        let outcome = run_workflow(
            ExecutionId::new(),
            events,
            drop_two_sessions_then_step_workflow,
            Value::Null,
        )
        .await;
        let release = crate::context::SESSION_DROP_RELEASE_ACTIVITY_NAME;
        assert_eq!(scheduled_names(&outcome), [release, release, "next"]);
    }

    /// Issue #2193: the executor drops the handler future at each park. That
    /// drop must not release a session that the body still holds.
    #[tokio::test]
    async fn a_session_held_across_a_park_is_not_released() {
        let outcome = run_workflow(
            ExecutionId::new(),
            open_session_events(),
            hold_session_across_park_workflow,
            Value::Null,
        )
        .await;
        assert_eq!(scheduled_names(&outcome), ["member"]);
    }

    /// Issue #2193: a completed run never records the release, so replay must
    /// not count it as a new command.
    #[test]
    fn a_drop_release_is_not_a_replay_significant_command() {
        let (result_tx, _rx) = tokio::sync::oneshot::channel();
        let release = WorkflowCommand::ScheduleActivity {
            activity_id: ActivityExecId::new(),
            name: crate::context::SESSION_DROP_RELEASE_ACTIVITY_NAME.to_string(),
            input: Value::Null,
            queue: "gpu".to_string(),
            retry_policy_override: None,
            start_to_close_override: None,
            session_id: None,
            session_worker_id: None,
            schedule_to_start_override: None,
            result_writer: false,
            result_tx,
        };
        assert!(!is_replay_significant_command(&release));
    }

    /// Waits on a foreign step, then panics.
    fn panic_after_foreign_wait_workflow<'a>(
        _ctx: &'a WorkflowContext,
        _input: Value,
    ) -> Pin<Box<dyn std::future::Future<Output = Result<Value, String>> + Send + 'a>> {
        Box::pin(async move {
            tokio::time::sleep(Duration::from_millis(150)).await;
            panic!("boom after a foreign wait");
        })
    }

    /// A panic after a foreign wait is contained as a panic (issue #782).
    /// The old timer suspended first and never saw the panic.
    #[tokio::test(start_paused = true)]
    async fn a_panic_after_a_foreign_wait_is_contained_not_suspended() {
        let outcome = run_workflow(
            ExecutionId::new(),
            vec![started()],
            panic_after_foreign_wait_workflow,
            Value::Null,
        )
        .await;
        match outcome {
            WorkflowOutcome::Failed {
                error,
                handler_panic: true,
                ..
            } => assert!(error.contains("boom after a foreign wait"), "{error}"),
            other => panic!("expected a contained panic, got {other:?}"),
        }
    }

    /// Parks activity `a`, burns the coop budget on ready oneshots, then
    /// schedules activity `b`.
    fn coop_budget_workflow<'a>(
        ctx: &'a WorkflowContext,
        _input: Value,
    ) -> Pin<Box<dyn std::future::Future<Output = Result<Value, String>> + Send + 'a>> {
        Box::pin(async move {
            let a = ctx.execute_activity_raw("a", Value::Null, "default");
            let b = async {
                for _ in 0..1_000 {
                    let (tx, rx) = tokio::sync::oneshot::channel::<()>();
                    tx.send(()).map_err(|()| "send failed".to_string())?;
                    rx.await.map_err(|e| e.to_string())?;
                }
                ctx.execute_activity_raw("b", Value::Null, "default")
                    .await
                    .map_err(|e| e.to_string())
            };
            let (a, b) = tokio::join!(a, b);
            a.map_err(|e| e.to_string())?;
            b
        })
    }

    /// The coop budget must not decide the command batch. Without
    /// `unconstrained`, a budget-forced `Pending` on a ready oneshot would
    /// suspend while `a` is parked, before `b` is scheduled.
    #[tokio::test]
    async fn coop_budget_exhaustion_does_not_suspend_early() {
        let outcome = run_workflow(
            ExecutionId::new(),
            vec![started()],
            coop_budget_workflow,
            Value::Null,
        )
        .await;
        assert_eq!(
            outcome_shape(&outcome),
            ["ScheduleActivity", "ScheduleActivity"],
            "got {outcome:?}"
        );
    }

    /// Records a side effect, then waits past the deadlock timeout.
    fn side_effect_then_deadlock_workflow<'a>(
        ctx: &'a WorkflowContext,
        _input: Value,
    ) -> Pin<Box<dyn std::future::Future<Output = Result<Value, String>> + Send + 'a>> {
        Box::pin(async move {
            let _: u32 = ctx
                .side_effect("attempt", || 1)
                .map_err(|e| e.to_string())?;
            tokio::time::sleep(Duration::from_secs(3)).await;
            Ok(Value::Null)
        })
    }

    /// A deadlocked cycle returns no commands, so the worker persists none.
    #[tokio::test(start_paused = true)]
    async fn a_deadlocked_cycle_discards_its_commands() {
        let (outcome, pending, _span, _router) = run_workflow_with_state(
            ExecutionId::new(),
            vec![started()],
            side_effect_then_deadlock_workflow,
            Value::Null,
            empty_shared_state(),
            None,
        )
        .await;
        assert!(
            matches!(outcome, WorkflowOutcome::TaskFailed { .. }),
            "got {outcome:?}"
        );
        assert_eq!(pending.len(), 0, "a deadlocked cycle must drop {pending:?}");
    }

    /// Spends longer than the deadlock timeout on CPU, then waits briefly on
    /// a foreign step, then schedules `send_email`.
    fn cpu_then_short_foreign_wait_workflow<'a>(
        ctx: &'a WorkflowContext,
        _input: Value,
    ) -> Pin<Box<dyn std::future::Future<Output = Result<Value, String>> + Send + 'a>> {
        Box::pin(async move {
            std::thread::sleep(DEADLOCK_TIMEOUT + Duration::from_millis(100));
            tokio::time::sleep(Duration::from_millis(10)).await;
            ctx.execute_activity_raw("send_email", Value::Null, "default")
                .await
                .map_err(|e| e.to_string())
        })
    }

    /// The deadlock clock starts at the first foreign wait. CPU time before
    /// it, such as a long replay, does not count.
    #[tokio::test]
    async fn cpu_time_before_the_first_foreign_wait_does_not_count() {
        let outcome = run_workflow(
            ExecutionId::new(),
            vec![started()],
            cpu_then_short_foreign_wait_workflow,
            Value::Null,
        )
        .await;
        assert!(is_send_email_suspension(&outcome), "got {outcome:?}");
    }

    /// AC benchmark: one single-step suspension decides in under 100 ms of
    /// real time. The old floor was the 100 ms suspension timer itself.
    /// The median of several runs keeps one slow run from failing the test.
    #[tokio::test]
    async fn single_step_suspension_decides_in_under_100_ms() {
        let mut samples = Vec::new();
        for _ in 0..9 {
            let started_at = std::time::Instant::now();
            let outcome = run_workflow(
                ExecutionId::new(),
                vec![started()],
                activity_workflow,
                Value::Null,
            )
            .await;
            samples.push(started_at.elapsed());
            assert!(is_send_email_suspension(&outcome), "got {outcome:?}");
        }
        samples.sort();
        let median = samples[samples.len() / 2];
        assert!(
            median < Duration::from_millis(100),
            "median single-step decision latency is {median:?}"
        );
    }

    /// A yield between steps is not a suspension (hot-swap C9). The cycle
    /// must run past the yields and suspend on the activity command.
    #[tokio::test]
    async fn yields_before_a_park_do_not_suspend_early() {
        let outcome = run_workflow(
            ExecutionId::new(),
            vec![started()],
            yielding_then_activity_workflow,
            Value::Null,
        )
        .await;
        assert!(is_send_email_suspension(&outcome), "got {outcome:?}");
    }
}
