//! Bounded label values that the recorder methods take: terminal statuses,
//! slot types, tuner decisions, database operations, claim kinds, persist
//! phases and activity pause actions.

#[cfg(feature = "db")]
use std::sync::Arc;

#[cfg(feature = "db")]
use super::recorder::MetricsRecorder;

/// Terminal outcome of a workflow execution, reported to [`MetricsRecorder`](super::MetricsRecorder).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum WorkflowStatus {
    /// Handler returned `Ok(..)`.
    Completed,
    /// Handler returned `Err(..)`.
    Failed,
    /// Handler suspended awaiting activity results or timer firings; this run
    /// of the executor did not complete the workflow.
    ///
    /// **Not a terminal state.** Used only for the per-cycle
    /// `harvest.workflow.duration` histogram. Must never be passed to
    /// [`MetricsRecorder::record_workflow_terminal`](super::MetricsRecorder::record_workflow_terminal).
    Suspended,
    /// Handler signalled `continue_as_new`: the current run is sealed and a
    /// fresh execution with the same `WorkflowId` is started in its place.
    ///
    /// Counted by `harvest.workflow.terminal{outcome="continued_as_new"}` but
    /// **excluded from the success-rate denominator**
    /// (`completed + failed + cancelled + timed_out`) because the logical
    /// workflow continues in a new execution.
    ContinuedAsNew,
    /// Gracefully cancelled via `cancel_workflow_execution`.
    Cancelled,
    /// Execution deadline (`deadline_at`) elapsed before the workflow completed.
    TimedOut,
    /// Force-killed via `terminate_workflow_execution` (operator override).
    Terminated,
}

impl WorkflowStatus {
    /// Stable string representation, suitable for metric tag values.
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Completed => "completed",
            Self::Failed => "failed",
            Self::Suspended => "suspended",
            Self::ContinuedAsNew => "continued_as_new",
            Self::Cancelled => "cancelled",
            Self::TimedOut => "timed_out",
            Self::Terminated => "terminated",
        }
    }
}

/// Terminal outcome of an activity invocation.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ActivityStatus {
    /// Handler returned `Ok(..)`.
    Completed,
    /// Handler returned `Err(..)` (includes retries).
    Failed,
}

impl ActivityStatus {
    /// Stable string representation, suitable for metric tag values.
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Completed => "completed",
            Self::Failed => "failed",
        }
    }
}

/// A worker dispatch-slot pool, used as the bounded `slot_type` label on the
/// worker slot-occupancy gauges (issue #531).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SlotType {
    /// The `max_concurrent_workflows` semaphore pool.
    Workflow,
    /// The `max_concurrent_activities` semaphore pool.
    Activity,
}

impl SlotType {
    /// Stable string representation, suitable for metric tag values.
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Workflow => "workflow",
            Self::Activity => "activity",
        }
    }
}

/// The decision an adaptive slot tuner made on one control-loop tick (issue
/// #548), used as the bounded `decision` label on
/// [`METRIC_WORKER_TUNER_DECISIONS`](super::METRIC_WORKER_TUNER_DECISIONS).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TunerDecision {
    /// The live target was increased.
    Grow,
    /// The live target was decreased.
    Shrink,
    /// The live target was left unchanged (including a grow/shrink request
    /// fully absorbed by the `[min_slots, max_slots]` band clamp).
    Hold,
}

impl TunerDecision {
    /// Stable string representation, suitable for metric tag values.
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Grow => "grow",
            Self::Shrink => "shrink",
            Self::Hold => "hold",
        }
    }
}

/// A key for the sink one metrics recorder writes to (issue #1815).
///
/// It is [`MetricsRecorder::sink_key`](super::MetricsRecorder::sink_key) when the recorder names its sink, else
/// the address of the recorder's shared allocation. An aggregate that feeds an
/// unlabelled gauge, such as the poller count, is kept per key. Workers that
/// feed one sink then share the aggregate, and a runtime with its own sink
/// stays apart. A holder of an address key must also hold a clone of the
/// `Arc`, so the address is not reused.
#[cfg(feature = "db")]
#[must_use]
pub fn recorder_key(metrics: &Arc<dyn MetricsRecorder>) -> usize {
    metrics
        .sink_key()
        .unwrap_or_else(|| Arc::as_ptr(metrics).cast::<()>() as usize)
}

/// A timed database operation (issue #1815), used as the bounded `op` label on
/// [`METRIC_DB_QUERY_DURATION`](super::METRIC_DB_QUERY_DURATION).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum DbOp {
    /// One task claim on the poll path.
    Claim,
    /// The commit of one workflow-task outcome.
    Persist,
    /// One timeout-scanner pass on one shard.
    Scan,
    /// One activity heartbeat write.
    Heartbeat,
}

impl DbOp {
    /// Every op, in a stable order.
    pub const ALL: [Self; 4] = [Self::Claim, Self::Persist, Self::Scan, Self::Heartbeat];

    /// Stable string representation, suitable for metric tag values.
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Claim => "claim",
            Self::Persist => "persist",
            Self::Scan => "scan",
            Self::Heartbeat => "heartbeat",
        }
    }
}

/// The `op` label of an owner take on [`METRIC_DB_QUERY_DURATION`](super::METRIC_DB_QUERY_DURATION) (issue
/// #2255). See [`MetricsRecorder::record_owner_take_duration`](super::MetricsRecorder::record_owner_take_duration).
pub const DB_OP_TAKE: &str = "take";

/// What one claim returned (issue #2248), used as the bounded `kind` label of
/// a `claim` sample on [`METRIC_DB_QUERY_DURATION`](super::METRIC_DB_QUERY_DURATION).
///
/// Workflow and activity tasks share one table and one claim statement. The
/// label shows the latency of each kind apart.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ClaimKind {
    /// The claim returned a workflow task.
    Workflow,
    /// The claim returned an activity task.
    Activity,
    /// The claim found no task. A claim by id of a row that another worker
    /// took also reads as empty.
    Empty,
    /// The claim failed.
    Error,
}

impl ClaimKind {
    /// Every kind, in a stable order.
    pub const ALL: [Self; 4] = [Self::Workflow, Self::Activity, Self::Empty, Self::Error];

    /// Stable string representation, suitable for metric tag values.
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Workflow => "workflow",
            Self::Activity => "activity",
            Self::Empty => "empty",
            Self::Error => "error",
        }
    }
}

/// One phase of a decision persist (issue #2248), used as the bounded `phase`
/// label on [`METRIC_DB_PERSIST_PHASE_DURATION`](super::METRIC_DB_PERSIST_PHASE_DURATION).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PersistPhase {
    /// The DR generation check and the owner fence.
    Fence,
    /// The inserts into `harvest_events`.
    Events,
    /// The inserts into `harvest_task_queue`.
    Tasks,
    /// The stage of the post-commit wakes, the in-transaction fallback, and
    /// the progress wakes of a stream.
    Notify,
    /// The `COMMIT` or `ROLLBACK` statement.
    Commit,
    /// The rest of the transaction: `BEGIN`, row locks, updates and reads.
    Other,
}

impl PersistPhase {
    /// Every phase, in a stable order.
    pub const ALL: [Self; 6] = [
        Self::Fence,
        Self::Events,
        Self::Tasks,
        Self::Notify,
        Self::Commit,
        Self::Other,
    ];

    /// The phases that a timer measures inside the transaction body.
    // Only the persist path of the `db` feature reads it.
    #[cfg_attr(not(feature = "db"), allow(dead_code))]
    pub(crate) const TIMED: [Self; 4] = [Self::Fence, Self::Events, Self::Tasks, Self::Notify];

    /// Stable string representation, suitable for metric tag values.
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Fence => "fence",
            Self::Events => "events",
            Self::Tasks => "tasks",
            Self::Notify => "notify",
            Self::Commit => "commit",
            Self::Other => "other",
        }
    }

    /// The index of a timed phase in [`Self::TIMED`]. `None` for the
    /// commit and the rest.
    #[must_use]
    #[cfg_attr(not(feature = "db"), allow(dead_code))]
    pub(crate) const fn timed_index(self) -> Option<usize> {
        match self {
            Self::Fence => Some(0),
            Self::Events => Some(1),
            Self::Tasks => Some(2),
            Self::Notify => Some(3),
            Self::Commit | Self::Other => None,
        }
    }
}

/// Split one persist of `total` seconds into its phases (issue #2248).
///
/// `timed` holds the sums of [`PersistPhase::TIMED`], in that order.
/// `commit` is the time after the transaction body. `other` is the rest of
/// `total`. Clock reads can make the parts exceed `total` by a little, so
/// `other` is never below zero.
#[must_use]
#[cfg_attr(not(feature = "db"), allow(dead_code))]
pub fn persist_phase_breakdown(
    total: f64,
    timed: [f64; PersistPhase::TIMED.len()],
    commit: f64,
) -> [(PersistPhase, f64); 6] {
    let measured: f64 = timed.iter().sum::<f64>() + commit;
    [
        (PersistPhase::Fence, timed[0]),
        (PersistPhase::Events, timed[1]),
        (PersistPhase::Tasks, timed[2]),
        (PersistPhase::Notify, timed[3]),
        (PersistPhase::Commit, commit),
        (PersistPhase::Other, (total - measured).max(0.0)),
    ]
}

/// The operator action taken on an activity-type pause (issue #807), used as
/// the bounded `action` label on [`METRIC_ACTIVITY_PAUSE_ACTIONS`](super::METRIC_ACTIVITY_PAUSE_ACTIONS).
///
/// Exists so the label can never be a free string. The two values are the only
/// two mutations that `activity_pause` exposes. So the type system bounds the
/// cardinality, not a convention. [`TunerDecision`] and [`SlotType`] exist for
/// the same reason.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ActivityPauseAction {
    /// Dispatch for the activity type was held.
    Pause,
    /// A previously held activity type was released.
    Resume,
}

impl ActivityPauseAction {
    /// Stable string representation, suitable for metric tag values.
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Pause => "pause",
            Self::Resume => "resume",
        }
    }
}
