//! Quiescence: the facts and the pure predicate.

// ── Quiescence ───────────────────────────────────────────────────────────────

/// Everything the quiescence decision needs, gathered explicitly.
///
/// The predicate is a pure function over this struct, not a SQL `WHERE`
/// clause, so every branch is unit-testable without Postgres. That matters
/// more here than almost anywhere else in the engine. The first draft of the
/// predicate said "no task rows at all". It would have refused every
/// timer-parked workflow, which is the entire population this feature exists
/// to move.
///
/// Each bool is an independent fact, and several can hold at once. The
/// predicate names every blocker, so an enum would lose information.
#[allow(clippy::struct_excessive_bools)]
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct QuiescenceObservation {
    /// `harvest_workflow_executions.state`.
    pub state: String,
    /// The execution's parent, if any. A child's terminal appends to its
    /// parent's history in a shard-local transaction, so a child may not move
    /// away from its parent.
    pub parent_id: Option<crate::types::ExecutionId>,
    /// Whether the execution was started by a schedule
    /// (`harvest_workflow_executions.schedule_id IS NOT NULL`). A schedule's
    /// overlap enforcement is shard-local, so its runs may not move away from
    /// it — see [`QuiescenceBlocker::ScheduleAttributed`].
    pub schedule_attributed: bool,
    /// Whether the execution is a fork of another run
    /// (`harvest_workflow_executions.start_source = 'fork'`, issue #2000). See
    /// [`QuiescenceBlocker::ForkLineage`].
    pub fork_lineage: bool,
    /// Workflow task rows a worker currently holds
    /// (`state = 'RUNNING' AND worker_id IS NOT NULL`).
    pub claimed_workflow_tasks: i64,
    /// Workflow task rows dispatchable right now
    /// (`state = 'PENDING' AND scheduled_at <= NOW()`).
    pub due_pending_tasks: i64,
    /// Workflow task rows in a *parked* shape: either the signal-park
    /// (`RUNNING` with no worker) or the timer-park (`PENDING` scheduled in the
    /// future). This is the migratable shape — it is **copied**, not refused.
    pub parked_workflow_tasks: i64,
    /// The durable "a wake raced the park" flag on any live workflow task row.
    pub wake_requested: bool,
    /// Non-terminal activity / non-workflow task rows.
    pub live_activity_tasks: i64,
    /// Staged signals not yet folded into history.
    pub unconsumed_signals: i64,
    /// Completion-callback deliveries currently in flight.
    pub inflight_completion_deliveries: i64,
    /// `ACTIVE` worker sessions, whose state lives on exactly one worker.
    pub active_sessions: i64,
    /// Non-terminal external (human-in-the-loop) tasks.
    pub live_external_tasks: i64,
    /// Non-terminal children on this shard.
    pub live_children: i64,
    /// Live forks on this shard whose fork lineage holds this execution
    /// (issue #2000). See [`QuiescenceBlocker::LiveFork`].
    pub live_forks: i64,
    /// In-flight `harvest_cross_shard_children` rows parented by this execution.
    pub cross_shard_child_rows: i64,
    /// Durable mutex keys this execution currently **holds**
    /// (`harvest_mutex_locks.holder_exec_id`, issue #691).
    pub held_mutex_locks: i64,
    /// Durable mutex keys this execution is **queued for**
    /// (`harvest_mutex_waiters.waiter_exec_id`, issue #691).
    pub queued_mutex_waiters: i64,
    /// Dead-letter rows attributed to this execution.
    pub dead_letter_rows: i64,
    /// Whether the run is currently parked by the replay non-determinism block
    /// (`nd_blocked_at IS NOT NULL`), which carries a pending re-dispatch.
    pub nd_blocked: bool,
}

/// Why an execution may not be migrated. One variant per fact, so a dry-run can
/// explain itself completely instead of an operator clearing one blocker at a
/// time and re-running forever.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, serde::Serialize)]
#[serde(rename_all = "snake_case")]
pub enum QuiescenceBlocker {
    /// The execution is not in `RUNNING` — terminal, or already mid-migration.
    NotRunning,
    /// The execution has a parent; only roots migrate (see the module docs).
    NotARoot,
    /// A worker is mid-cycle on this execution.
    ClaimedWorkflowTask,
    /// A wake is dispatchable right now.
    DuePendingTask,
    /// A wake raced the park and is recorded on the task row.
    WakeRequested,
    /// More than one workflow task row exists, which the engine's own
    /// invariants say cannot happen — refuse rather than copy an ambiguous set.
    AmbiguousParkedTaskSet,
    /// In-flight activity work, which is out of scope by design.
    LiveActivityTask,
    /// A staged signal has not been folded into history yet.
    UnconsumedSignal,
    /// An outbound completion delivery is in flight.
    InflightCompletionDelivery,
    /// A worker session is open.
    ActiveSession,
    /// A non-terminal external task is outstanding.
    LiveExternalTask,
    /// A non-terminal child lives on this shard.
    LiveChild,
    /// An in-flight cross-shard child lifecycle row is parented here.
    CrossShardChildRow,
    /// The execution holds a durable mutex lock. The lock row is shard-local
    /// and keyed by the holder. If the holder moves away, an execution that
    /// no longer lives here holds the key. Every waiter on it then blocks
    /// forever.
    HoldsMutexLock,
    /// The execution is queued for a durable mutex lock. The grant wakes the
    /// waiter on **this** shard. So the grant of a migrated waiter would reach
    /// a sealed row. That is a lost wake, which the quiescence bar exists to
    /// prevent.
    QueuedForMutex,
    /// A dead-letter row is attributed to this execution. Redriving it enqueues
    /// a task on this shard, which after a migration would target a sealed row.
    HasDeadLetterRow,
    /// The run is parked by the replay non-determinism block.
    NonDeterminismBlocked,
    /// The execution was started by a **schedule**, whose overlap policy is
    /// enforced shard-locally.
    ///
    /// A schedule row does not move with its runs. Its tick counts
    /// `RUNNING`/`PAUSED` executions on **its own** shard to honour
    /// `max_active_runs`, and its `CancelOther`/`TerminateOther` overlap
    /// policies cancel priors with the same shard-local query. After a
    /// migration the local row reads `MIGRATED`. The scheduler then stops
    /// counting the still-running copy and stops cancelling it. So the
    /// schedule silently exceeds its own cap, or starts a run without
    /// terminating the prior it was told to replace.
    ///
    /// Out of scope by design, like in-flight activity work and held mutexes.
    /// Making it safe means teaching schedule overlap enforcement to see
    /// forwarded residences, which is a change to the scheduler rather than to
    /// this feature.
    ScheduleAttributed,
    /// The execution is a fork of another run (issue #2000). A recorded fork
    /// reads its source, and a new fork walks the fork lineage, on the shard
    /// of the fork. Only the fork moves in a migration, so on the target both
    /// lookups would miss. Every recorded result would then fail closed, and
    /// an erased ancestor would go unseen. A fork therefore stays with its
    /// lineage.
    ForkLineage,
    /// The fork lineage of a live fork holds the execution (issue #2000). A
    /// recorded fork reads the outcomes of its source on its own shard. A
    /// migrated source records its later outcomes on the target, so the fork
    /// would not see them and would fail closed. A reset of a fork reads the
    /// source of the fork it resets. So every run in the lineage stays until
    /// each live fork is terminal.
    ///
    /// A `FAILED` fork with a dead letter counts as live, because a redrive
    /// can reopen it (issue #2122).
    LiveFork,
}

impl QuiescenceBlocker {
    /// A short operator-readable explanation, for dry-run output.
    #[must_use]
    pub const fn describe(self) -> &'static str {
        match self {
            Self::NotRunning => "the execution is not RUNNING",
            Self::NotARoot => "the execution has a parent; only root executions migrate",
            Self::ClaimedWorkflowTask => "a worker is currently running a workflow task",
            Self::DuePendingTask => "a workflow task is dispatchable right now",
            Self::WakeRequested => "a wake is recorded but not yet delivered",
            Self::AmbiguousParkedTaskSet => "more than one workflow task row exists",
            Self::LiveActivityTask => "an activity task is in flight",
            Self::UnconsumedSignal => "a staged signal has not been folded into history",
            Self::InflightCompletionDelivery => "a completion-callback delivery is in flight",
            Self::ActiveSession => "a worker session is open",
            Self::ScheduleAttributed => {
                "the execution belongs to a schedule, whose overlap enforcement is shard-local"
            }
            Self::LiveExternalTask => "an external task is outstanding",
            Self::LiveChild => "a non-terminal child workflow lives on this shard",
            Self::CrossShardChildRow => "an in-flight cross-shard child is parented here",
            Self::HoldsMutexLock => "the execution holds a durable mutex lock",
            Self::QueuedForMutex => "the execution is queued for a durable mutex lock",
            Self::HasDeadLetterRow => {
                "a dead-letter row is attributed to this execution; redrive or discard it first"
            }
            Self::NonDeterminismBlocked => "the run is blocked on a replay non-determinism",
            Self::ForkLineage => {
                "the execution is a fork, which reads its source and lineage on this shard"
            }
            Self::LiveFork => "a live fork on this shard has this execution in its fork lineage",
        }
    }
}

/// The verdict of [`assess_quiescence`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Quiescence {
    /// Parked with nothing in flight: safe to migrate.
    Eligible,
    /// Every reason it may not move, in a stable order.
    Blocked(Vec<QuiescenceBlocker>),
}

impl Quiescence {
    /// Is this execution migratable?
    #[must_use]
    pub const fn is_eligible(&self) -> bool {
        matches!(self, Self::Eligible)
    }

    /// The blockers, or an empty slice when eligible.
    #[must_use]
    pub fn blockers(&self) -> &[QuiescenceBlocker] {
        match self {
            Self::Eligible => &[],
            Self::Blocked(blockers) => blockers,
        }
    }
}

/// Decide whether one execution is quiescent enough to migrate.
///
/// Pure and total. A real migration evaluates it **twice**: once to select
/// candidates, and again inside the cutover statement's own `WHERE` clause
/// against the same facts. Due to the second evaluation, a wake that arrives
/// mid-migration aborts cleanly and is not lost.
#[must_use]
pub fn assess_quiescence(obs: &QuiescenceObservation) -> Quiescence {
    let mut blockers = Vec::new();

    if obs.state != "RUNNING" {
        blockers.push(QuiescenceBlocker::NotRunning);
    }
    if obs.parent_id.is_some() {
        blockers.push(QuiescenceBlocker::NotARoot);
    }
    if obs.schedule_attributed {
        blockers.push(QuiescenceBlocker::ScheduleAttributed);
    }
    if obs.fork_lineage {
        blockers.push(QuiescenceBlocker::ForkLineage);
    }
    if obs.claimed_workflow_tasks > 0 {
        blockers.push(QuiescenceBlocker::ClaimedWorkflowTask);
    }
    if obs.due_pending_tasks > 0 {
        blockers.push(QuiescenceBlocker::DuePendingTask);
    }
    if obs.parked_workflow_tasks > 1 {
        blockers.push(QuiescenceBlocker::AmbiguousParkedTaskSet);
    }
    if obs.wake_requested {
        blockers.push(QuiescenceBlocker::WakeRequested);
    }
    if obs.live_activity_tasks > 0 {
        blockers.push(QuiescenceBlocker::LiveActivityTask);
    }
    if obs.unconsumed_signals > 0 {
        blockers.push(QuiescenceBlocker::UnconsumedSignal);
    }
    if obs.inflight_completion_deliveries > 0 {
        blockers.push(QuiescenceBlocker::InflightCompletionDelivery);
    }
    if obs.active_sessions > 0 {
        blockers.push(QuiescenceBlocker::ActiveSession);
    }
    if obs.live_external_tasks > 0 {
        blockers.push(QuiescenceBlocker::LiveExternalTask);
    }
    if obs.live_children > 0 {
        blockers.push(QuiescenceBlocker::LiveChild);
    }
    if obs.live_forks > 0 {
        blockers.push(QuiescenceBlocker::LiveFork);
    }
    if obs.cross_shard_child_rows > 0 {
        blockers.push(QuiescenceBlocker::CrossShardChildRow);
    }
    if obs.held_mutex_locks > 0 {
        blockers.push(QuiescenceBlocker::HoldsMutexLock);
    }
    if obs.queued_mutex_waiters > 0 {
        blockers.push(QuiescenceBlocker::QueuedForMutex);
    }
    if obs.dead_letter_rows > 0 {
        blockers.push(QuiescenceBlocker::HasDeadLetterRow);
    }
    if obs.nd_blocked {
        blockers.push(QuiescenceBlocker::NonDeterminismBlocked);
    }

    if blockers.is_empty() {
        Quiescence::Eligible
    } else {
        Quiescence::Blocked(blockers)
    }
}
