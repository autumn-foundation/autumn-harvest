//! The fact snapshots that the classifier reads.

use super::blocked_on::BlockingCircuitPhase;
use jiff::Timestamp;

/// Everything the classifier needs to know about one pending activity task row.
///
/// Deliberately owns its strings so the classifier stays a pure function over a
/// snapshot and never borrows a live database row.
///
/// The four independent booleans are not a state machine. Each names a
/// *separate* impediment, and several can hold at once. A queue can be paused
/// while a breaker is open and a bucket is empty. The classifier ranks them.
/// An enum would destroy the information that the precedence ladder consumes.
#[expect(
    clippy::struct_excessive_bools,
    reason = "each bool names a separate impediment that can co-occur; the precedence ladder ranks them"
)]
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PendingActivityFacts {
    /// The activity's registered name, where the task row carries one.
    pub activity_name: Option<String>,
    /// The task queue this activity was enqueued on.
    pub queue: String,
    /// The task row's state. The engine's own CHECK constraint admits only
    /// `PENDING`, `RUNNING`, `COMPLETED`, `FAILED` and `CANCELLED`; the caller
    /// loads the two non-terminal ones. Retry backoff is NOT a distinct state —
    /// it is `PENDING` with a future `scheduled_at`.
    pub task_state: String,
    /// The task row's attempt counter.
    pub attempt: i32,
    /// The most recent failure text recorded on the task row, if any.
    pub last_error: Option<String>,
    /// The task's `scheduled_at`: when it becomes claimable.
    pub scheduled_at: Timestamp,
    /// The rate-limit bucket key, where one applies.
    pub rate_limit_key: Option<String>,
    /// The per-key concurrency key, where one applies.
    pub concurrency_key: Option<String>,
    /// `true` when an operator has paused this task's queue (issue #619).
    pub queue_paused: bool,
    /// `true` when an operator has paused this task's **activity type**
    /// (issue #807). Independent of [`Self::queue_paused`]: either holds the
    /// row on its own, and both can hold it at once.
    pub activity_paused: bool,
    /// `true` when at least one worker could *claim* this row right now.
    ///
    /// The claim question, so it is the right one for a `PENDING` row and the
    /// wrong one for a held row -- see [`Self::claimant_is_live`].
    pub has_live_worker: bool,
    /// For a *held* row: is the worker that already claimed it still alive?
    ///
    /// Claim eligibility is **not** the right question here.
    /// `Worker::run` marks a worker `Draining` *before* awaiting
    /// `drain_in_flight`. A draining worker claims nothing new but still
    /// finishes the work it holds. So a held row on it progresses for the
    /// whole drain window. Liveness therefore means `Active` **or** `Draining`
    /// with a fresh heartbeat. The row's recorded claimant names the worker,
    /// not queue coverage.
    ///
    /// `None` when no claimant can be identified: an unheld row, or a held row
    /// with no recorded `worker_id`. The classifier then falls back to
    /// [`Self::has_live_worker`], the behaviour before this field existed.
    pub claimant_is_live: Option<bool>,
    /// The activity's breaker phase, when it is blocking dispatch.
    pub circuit_phase: Option<BlockingCircuitPhase>,
    /// When a half-open probe becomes admissible, if that is knowable.
    pub circuit_cooldown_until: Option<Timestamp>,
    /// **Authoritative**: `true` when an operator explicitly forced this
    /// breaker open, sourced from `CircuitSnapshot::forced_open` directly.
    /// Meaningful only when `circuit_phase` is `Some(Open)`; always `false`
    /// otherwise. Must NOT be inferred from `circuit_cooldown_until.is_none()`.
    /// An organically-tripped breaker with an unrepresentable cooldown ALSO
    /// reports no `circuit_cooldown_until`. By that field alone it is
    /// indistinguishable from a forced-open one (issue #1193).
    pub circuit_forced_open: bool,
    /// `true` when the rate-limit bucket has fewer than one token.
    ///
    /// Transient: the bucket refills. Distinct from
    /// [`Self::rate_limit_bucket_missing`], which never does.
    pub rate_limit_saturated: bool,
    /// `true` when the rate-limit bucket row does not exist at all.
    ///
    /// `claim_task`'s gate is `EXISTS(bucket WHERE ... >= 1.0)`, so this is a
    /// permanent refusal rather than a transient one.
    pub rate_limit_bucket_missing: bool,
    /// `true` when the per-key concurrency cap is fully in use.
    pub concurrency_saturated: bool,
}

/// A pending external-handoff activity (issue #92).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ExternalHandoffFacts {
    /// The completion token issued to the external system.
    pub token: String,
    /// The handed-off activity's name.
    pub activity_name: Option<String>,
}

/// A non-terminal child workflow.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PendingChildFacts {
    /// The child's execution id.
    pub child_exec_id: String,
    /// The child's current state.
    pub child_state: String,
}

/// An awaited-but-unfulfilled signal (issue #615's replayed wait set).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AwaitedSignalFacts {
    /// The awaited signal's name.
    pub signal_name: String,
    /// When the wait began, where recorded history can date it.
    pub since: Option<Timestamp>,
}

/// The engine's recorded nondeterminism block (issue #603).
///
/// Read straight off `harvest_workflow_executions`. It is a *recorded fact*,
/// not an inference from row shape. So it outranks every side-table cause.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct NdBlockFacts {
    /// `nd_blocked_at` — when the engine first blocked this run.
    pub blocked_at: Timestamp,
    /// `nd_block_reason` — the recorded divergence.
    pub reason: Option<String>,
    /// `nd_block_count` — how many times the block has re-fired.
    pub block_count: i32,
}

/// An unfired durable timer.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PendingTimerFacts {
    /// When the timer is due to fire.
    pub fires_at: Timestamp,
}

/// The run's OWN workflow task row (`task_type = 'workflow'`).
///
/// Every non-terminal execution has exactly one. It is the decision cycle
/// itself, so the classifier reads it only as a fallback. That happens when no
/// activity, timer, child, handoff, or awaited signal produced a cause. It
/// separates a run that is *executing or awaiting dispatch* from the lost
/// task that [`BlockedOn::NoPendingWork`](super::BlockedOn::NoPendingWork) reports.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct WorkflowTaskFacts {
    /// The row's `state` (`PENDING`, `RUNNING`, ...).
    pub state: String,
    /// `true` when `worker_id IS NOT NULL` — a worker holds the claim and the
    /// handler is executing right now. A *parked* row is `RUNNING` with a NULL
    /// worker, so this is what separates executing from parked.
    pub has_worker: bool,
    /// The task queue the decision cycle is dispatched on.
    pub queue_name: String,
    /// When the row becomes claimable.
    pub scheduled_at: Timestamp,
    /// `true` when an operator has paused `queue_name` (issue #619).
    pub queue_paused: bool,
    /// `true` when at least one worker could *claim* this row right now.
    pub has_live_worker: bool,
    /// For a *claimed* row: is the worker holding it still alive?
    ///
    /// Same distinction as [`PendingActivityFacts::claimant_is_live`]: a
    /// decision cycle executing on a worker that has begun graceful shutdown is
    /// progressing, even though that worker claims nothing new. `None` falls
    /// back to [`Self::has_live_worker`].
    pub claimant_is_live: Option<bool>,
    /// The row's `created_at` (issue #1191). `None` for a pre-`#501`
    /// legacy row that predates the column.
    ///
    /// Three writers touch this column on a workflow task row: `queue`'s
    /// `primary_repend_workflow_task_query` and
    /// `release_suspended_workflow_claim_query`, plus
    /// `shard_rebalance::activate_target`'s signal re-pend. All three set
    /// `created_at = clock_timestamp()` in the same statement that resets
    /// `scheduled_at` for a fresh dispatch attempt. Every other production
    /// write path, `queue::reschedule_task` included, leaves it alone. So
    /// `created_at` proves something timestamp proximity to an armed
    /// timer's `fires_at` cannot: whether one of THOSE THREE write paths
    /// produced the row's current shape. See
    /// [`wake_source_repended_this_row`](super::workflow_task::wake_source_repended_this_row).
    pub created_at: Option<Timestamp>,
    /// The `fires_at` of the durable timer this row is currently armed for
    /// (issue #1402). `None` when no timer owns this row.
    ///
    /// Set only by `queue::reschedule_task`, from the identical value it
    /// writes to `scheduled_at`. Unlike `scheduled_at`, this column
    /// survives a later same-reason drift. Three kinds of drift leave it
    /// alone on purpose: a queue-pause resume credit
    /// (`queue_pause::resume_shift_scheduled_at_query`), an orphan reclaim
    /// (`poison_pill::requeue_orphan_stmt`), and a capability-miss release
    /// (`queue::release_task_for_capability_miss_query`). Each can move
    /// `scheduled_at` an unbounded distance from `fires_at` without
    /// changing WHY the row is due. This field is how
    /// [`is_the_missed_timer_wake`](super::workflow_task::is_the_missed_timer_wake) tells that drift apart from a
    /// coincidence.
    ///
    /// Cleared to `None` by every path that hands the row to a genuinely
    /// different wake reason. `queue`'s `primary_repend_workflow_task_query`
    /// and `release_suspended_workflow_claim_query` clear it when a
    /// signal, a child, or an external handoff resolves.
    /// `shard_rebalance::activate_target`'s signal re-pend clears it too.
    /// So do the three backoff retries:
    /// `requeue_workflow_task_for_quota_retry`,
    /// `requeue_workflow_task_nd_blocked`, and
    /// `requeue_workflow_task_after_panic`. None of those retries owes its
    /// `scheduled_at` to the originally-armed timer either. The first two
    /// clearers also stamp `created_at` fresh; see
    /// [`wake_source_repended_this_row`](super::workflow_task::wake_source_repended_this_row) for that fingerprint.
    pub timer_fires_at: Option<Timestamp>,
}

/// A durable wait that replay named but no side table of this endpoint shows.
///
/// Examples are an `await_condition` park, a mutex acquire, an admitted
/// update, or a parked external-workflow operation.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ReplayWaitFacts {
    /// The awaitable kind replay reported.
    pub wait_kind: String,
    /// The awaitable's label, where replay names one.
    pub name: Option<String>,
    /// When the wait began, where recorded history can date it.
    pub since: Option<Timestamp>,
}

/// The complete, already-gathered fact set for one execution.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct DiagnosisInputs {
    /// `true` when the execution has reached a terminal state.
    pub is_terminal: bool,
    /// `true` when the execution is `PAUSED` (issue #383).
    pub is_paused: bool,
    /// Who requested the pause, where recorded.
    pub pause_actor: Option<String>,
    /// When the pause took effect.
    pub paused_since: Option<Timestamp>,
    /// Every pending activity task row for this execution.
    pub activities: Vec<PendingActivityFacts>,
    /// Every pending external handoff for this execution.
    pub external_handoffs: Vec<ExternalHandoffFacts>,
    /// Every non-terminal child workflow.
    pub children: Vec<PendingChildFacts>,
    /// Every awaited-but-unfulfilled signal.
    pub awaited_signals: Vec<AwaitedSignalFacts>,
    /// Every unfired durable timer.
    pub timers: Vec<PendingTimerFacts>,
    /// Durable waits replay named that leave no side-table row. Consulted only
    /// below every side-table cause, so it can only ever replace a false
    /// [`BlockedOn::NoPendingWork`](super::BlockedOn::NoPendingWork).
    pub replay_waits: Vec<ReplayWaitFacts>,
    /// The run's own workflow task row, where one was loaded. `None` leaves the
    /// classifier's pre-issue-#1188 behaviour exactly as it was.
    pub workflow_task: Option<WorkflowTaskFacts>,
    /// The engine's recorded nondeterminism block (issue #603), where one is
    /// stamped. `None` leaves the ladder byte-identical.
    pub nd_block: Option<NdBlockFacts>,
}
