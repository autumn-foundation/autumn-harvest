//! Pure planners of a workflow reset.
//!
//! The types and the boundary rules here read only an event history. They
//! send no SQL, so every backend shares them. The Postgres reset in
//! `reset.rs` and the `SQLite` reset both call them.

use std::collections::BTreeMap;
use std::fmt;

use serde::{Deserialize, Serialize};
use uuid::Uuid;

use crate::error::HarvestError;
use crate::event::WorkflowEvent;
use crate::types::ExecutionId;

/// How undelivered source signals are handled during reset.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum ResetSignalReapplyPolicy {
    /// Discard undelivered source signals.
    #[default]
    Drop,
    /// Re-enqueue undelivered source signals onto the fork as fresh rows. Each
    /// row keeps its source `received_at`, so the fork reads them in time order.
    Buffer,
}

impl ResetSignalReapplyPolicy {
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Drop => "drop",
            Self::Buffer => "buffer",
        }
    }
}

impl Serialize for ResetSignalReapplyPolicy {
    fn serialize<S>(&self, serializer: S) -> Result<S::Ok, S::Error>
    where
        S: serde::Serializer,
    {
        serializer.serialize_str(self.as_str())
    }
}

impl<'de> Deserialize<'de> for ResetSignalReapplyPolicy {
    fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
    where
        D: serde::Deserializer<'de>,
    {
        let raw = Option::<String>::deserialize(deserializer)?;
        match raw.as_deref().unwrap_or("drop") {
            "drop" => Ok(Self::Drop),
            "buffer" => Ok(Self::Buffer),
            other => Err(serde::de::Error::custom(format!(
                "unknown signal_reapply '{other}'; expected 'drop' or 'buffer'"
            ))),
        }
    }
}

/// Logical anchor for resolving a reset boundary per-execution (issue #538).
///
/// `EventId` preserves the existing raw-id path. The other variants resolve
/// against the live event history of the execution at reset time. So one
/// `ResetPoint` produces the correct, possibly different, event id for every
/// execution in a batch.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum ResetPoint {
    /// Raw event id — today's behavior, preserved for backward compatibility.
    EventId { event_id: i64 },
    /// Fork just before the **first** `ActivityScheduled` event whose `name`
    /// matches `activity_name`. Resolved id = (first-schedule-index − 1).
    FirstActivityRun { activity_name: String },
    /// Fork at the **most-recent** clean decision boundary (highest index where
    /// `boundary_validity` returns `true`). Index 0 (`WorkflowStarted`) is
    /// always valid and acts as the floor.
    LastWorkflowTask,
}

/// Machine-readable reason an individual execution was skipped during batch reset.
///
/// Skips are not errors: every candidate execution appears in the batch
/// response with either `outcome = reset` or `outcome = skipped` plus this
/// reason. The batch never silently drops an execution.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum ResetSkipReason {
    /// `FirstActivityRun` found no `ActivityScheduled` event with that name.
    NoMatchingActivity { activity_name: String },
    /// The execution has a `WorkflowContinuedAsNew` in its history; CAN chains
    /// are out of scope for v1 batch reset.
    ContinueAsNew,
    /// The resolved event id is not a valid decision boundary (unresolved side
    /// effects at that point).
    InvalidBoundary {
        resolved_event_id: i64,
        nearest_valid_before: Option<i64>,
        nearest_valid_after: Option<i64>,
    },
    /// The execution is in a terminal state that is never admissible for batch
    /// reset (`COMPLETED` or `TERMINATED`).
    TerminalSource { state: String },
    /// The execution is a child workflow. Batch reset skips child workflows
    /// in v1; reset the root parent directly.
    ChildWorkflow,
    /// The execution has no history at all (no `WorkflowStarted` event).
    EmptyHistory,
    /// The execution's payloads were PII-erased (issue #495). A fork would
    /// resume on tombstones, so no fork path accepts it (issue #1999).
    ErasedSource,
    /// A database error, or a fork-time refusal that has no typed skip reason,
    /// such as a held durable mutex. `message` names the cause. Read it before
    /// a retry, because a fork-time refusal does not clear by itself.
    InfrastructureError { message: String },
}

/// Per-execution outcome in a batch reset response.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum BatchResetOutcome {
    /// The execution was forked at the resolved boundary.
    Reset,
    /// The execution was skipped (not an error); see `skip_reason`.
    Skipped,
    /// Dry-run: the boundary was resolved but no fork was created.
    Previewed,
}

/// One item in the `POST /workflows/batch_reset` response.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct BatchResetItem {
    pub exec_id: String,
    pub outcome: BatchResetOutcome,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub resolved_event_id: Option<i64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub new_exec_id: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub skip_reason: Option<ResetSkipReason>,
}

/// Resolve a logical `ResetPoint` to a raw `reset_to_event_id` for one execution.
///
/// This is a **pure function** — it only reads `events` and performs no I/O.
/// The batch handler calls it on the already-loaded event history for each
/// candidate execution.
///
/// # Errors
///
/// Returns `Err(ResetSkipReason)` when the point cannot be resolved for this
/// history. The batch handler records these as `outcome = skipped`; the single
/// reset path maps them to a `WorkflowResetError`.
pub fn resolve_reset_point(
    events: &[WorkflowEvent],
    point: &ResetPoint,
) -> Result<i64, ResetSkipReason> {
    if events.is_empty() {
        return Err(ResetSkipReason::EmptyHistory);
    }

    match point {
        ResetPoint::EventId { event_id } => Ok(*event_id),

        ResetPoint::FirstActivityRun { activity_name } => {
            // CAN histories are out of scope; detect them before searching.
            if events
                .iter()
                .any(|e| matches!(e, WorkflowEvent::WorkflowContinuedAsNew { .. }))
            {
                return Err(ResetSkipReason::ContinueAsNew);
            }
            let idx = events
                .iter()
                .position(|e| match e {
                    WorkflowEvent::ActivityScheduled { name, .. } => name == activity_name,
                    _ => false,
                })
                .ok_or_else(|| ResetSkipReason::NoMatchingActivity {
                    activity_name: activity_name.clone(),
                })?;
            // Carry over everything *before* the schedule: resolved id = idx - 1.
            // idx == 0 is impossible in a well-formed history (WorkflowStarted is
            // always first), but saturating_sub is correct and safe here.
            Ok(i64::try_from(idx).unwrap_or(0).saturating_sub(1))
        }

        ResetPoint::LastWorkflowTask => {
            if events
                .iter()
                .any(|e| matches!(e, WorkflowEvent::WorkflowContinuedAsNew { .. }))
            {
                return Err(ResetSkipReason::ContinueAsNew);
            }
            // Walk the full history and pick the highest valid decision boundary,
            // skipping terminal and operational lifecycle events. A terminal event
            // (WorkflowFailed, WorkflowCancelled, WorkflowExecutionTimedOut,
            // WorkflowCompleted) in the fork history makes the replayer terminate
            // there. It does not re-run the workflow body.
            let last = events.len().saturating_sub(1);
            let (valid, _) = boundary_validity(events, last);
            let highest =
                valid
                    .iter()
                    .zip(events.iter())
                    .enumerate()
                    .rev()
                    .find_map(|(idx, (ok, event))| {
                        if !ok {
                            return None;
                        }
                        // Exclude terminal and post-terminal tail events. In the fork
                        // history they make replay terminate immediately or execute
                        // stale lifecycle side effects. Replay must re-run the
                        // workflow body from a clean boundary.
                        //
                        // * WorkflowFailed / WorkflowCancelled / WorkflowCompleted /
                        //   WorkflowExecutionTimedOut — direct terminal events.
                        // * WorkflowRetryScheduled — appended *after* WorkflowFailed
                        //   on sealed runs; carrying it into a fork puts WorkflowFailed
                        //   inside the forked history, which terminates replay.
                        // * ChildWorkflowCascadeApplied — post-terminal operational
                        //   tail emitted when the parent close cascade fires; including
                        //   it would re-trigger the cascade on replay.
                        // * DecisionCommitted — the boundary after the terminal of
                        //   the last decision (issue #1833). It is never a reset point.
                        if matches!(
                            event,
                            WorkflowEvent::WorkflowCompleted { .. }
                                | WorkflowEvent::WorkflowFailed { .. }
                                | WorkflowEvent::WorkflowCancelled { .. }
                                | WorkflowEvent::WorkflowExecutionTimedOut { .. }
                                | WorkflowEvent::WorkflowRetryScheduled { .. }
                                | WorkflowEvent::ChildWorkflowCascadeApplied { .. }
                                | WorkflowEvent::DecisionCommitted { .. }
                        ) {
                            return None;
                        }
                        Some(idx)
                    });
            let idx = highest.ok_or(ResetSkipReason::EmptyHistory)?;
            Ok(i64::try_from(idx).unwrap_or(0))
        }
    }
}

/// Request body for resetting one workflow execution.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct WorkflowResetRequest {
    /// Raw event id to fork at. `None` means unspecified (backward-compatible
    /// default for requests that only supply `reset_point`). When both are
    /// `None` the API layer returns a 400 before this struct reaches the engine.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub reset_to_event_id: Option<i64>,
    /// Optional logical reset anchor (issue #538). When `Some`, the anchor
    /// resolves against the event history *before* `validate_reset_point`.
    /// So the caller does not need the per-execution raw event id.
    /// When `None`, `reset_to_event_id` is used directly (backward-compatible).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub reset_point: Option<ResetPoint>,
    pub reason: String,
    pub operator_id: String,
    #[serde(default)]
    pub signal_reapply: ResetSignalReapplyPolicy,
    /// When `true`, the source execution may be in a terminal failure state
    /// (`FAILED`, `CANCELLED`, `TIMED_OUT`) instead of `RUNNING`. The DAG
    /// retry-from-failed-node operator surface (issue #366) uses this opt-in.
    /// It forks a *failed* DAG run, the common case there. `COMPLETED` and
    /// `TERMINATED` sources are always rejected.
    ///
    /// **Not settable from the wire.** This field is `#[serde(skip)]`. The
    /// public `POST /workflows/{id}/reset` endpoint deserializes this struct
    /// directly, so it can never enable it. The request body always yields
    /// `false`, which keeps the strict `RUNNING`-only contract of that
    /// endpoint. Only in-process callers (the DAG retry handler) set it via
    /// struct construction.
    #[serde(skip)]
    pub allow_terminal_source: bool,
}

impl WorkflowResetRequest {
    /// The request with a trimmed reason and operator. A blank reason or
    /// operator takes the Postgres default.
    #[must_use]
    pub fn normalized(mut self) -> Self {
        self.reason = non_empty_or(self.reason.trim(), "workflow reset requested");
        self.operator_id = non_empty_or(self.operator_id.trim(), "unknown");
        self
    }
}

fn non_empty_or(value: &str, fallback: &str) -> String {
    if value.is_empty() {
        fallback.to_string()
    } else {
        value.to_string()
    }
}

/// A side effect that is still unresolved at a proposed reset boundary.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ResetUnresolvedSideEffect {
    pub kind: String,
    pub side_effect_id: String,
    pub name: Option<String>,
    pub scheduled_event_id: i64,
}

/// Valid reset-boundary plan, also used as dry-run output after DB counts are attached.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ResetPlan {
    pub reset_to_event_id: i64,
    pub events_carried_over: usize,
    pub unresolved_side_effects: Vec<ResetUnresolvedSideEffect>,
    pub nearest_valid_before: Option<i64>,
    pub nearest_valid_after: Option<i64>,
    pub source_tasks_to_cancel: usize,
    pub source_timers_to_remove: usize,
    pub source_signals_to_drop: usize,
    pub source_signals_to_buffer: usize,
}

impl ResetPlan {
    const fn valid(reset_to_event_id: i64, events_carried_over: usize) -> Self {
        Self {
            reset_to_event_id,
            events_carried_over,
            unresolved_side_effects: Vec::new(),
            nearest_valid_before: Some(reset_to_event_id),
            nearest_valid_after: Some(reset_to_event_id),
            source_tasks_to_cancel: 0,
            source_timers_to_remove: 0,
            source_signals_to_drop: 0,
            source_signals_to_buffer: 0,
        }
    }
}

/// Invalid reset-boundary details surfaced by the management API as `400`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ResetInvalidPoint {
    pub message: String,
    pub reset_to_event_id: i64,
    pub last_event_id: i64,
    pub unresolved_side_effects: Vec<ResetUnresolvedSideEffect>,
    pub nearest_valid_before: Option<i64>,
    pub nearest_valid_after: Option<i64>,
}

impl fmt::Display for ResetInvalidPoint {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.message)
    }
}

impl std::error::Error for ResetInvalidPoint {}

/// Result of a committed workflow reset.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ResetResult {
    pub new_exec_id: ExecutionId,
    pub reset_from_exec_id: ExecutionId,
    pub reset_to_event_id: i64,
    pub events_carried_over: usize,
    pub source_tasks_cancelled: usize,
    pub source_timers_removed: usize,
    pub source_signals_dropped: usize,
    pub source_signals_buffered: usize,
}

/// Errors specific to the reset workflow.
#[derive(Debug, thiserror::Error)]
pub enum WorkflowResetError {
    #[error(transparent)]
    InvalidPoint(#[from] ResetInvalidPoint),
    #[error("workflow execution {exec_id} is terminal ({state})")]
    TerminalSource { exec_id: ExecutionId, state: String },
    #[error("workflow execution {exec_id} is a child workflow; reset the root parent in v1")]
    ChildWorkflow {
        exec_id: ExecutionId,
        parent_id: Uuid,
    },
    #[error("continue-as-new histories cannot be reset in v1")]
    ContinueAsNew,
    /// The source execution currently holds a durable mutex (issue #691).
    ///
    /// A reset forks a fresh execution and seals the source `TERMINATED`. If the
    /// source still holds a mutex, the fork can phantom-inherit the grant. Its
    /// replayed history carries the `MutexGranted` event without a live lock
    /// row. Or the lock of the source stays un-released and its waiters
    /// stranded. The reset is rejected, not the event silently stripped. The
    /// operator lets the critical section finish and retries. Cancel or
    /// terminate also works: the terminal sweep releases the lock.
    #[error(
        "workflow execution {exec_id} holds durable mutex '{key}'; release it before resetting"
    )]
    HolderHoldsMutex { exec_id: ExecutionId, key: String },
    /// The source execution's payloads were PII-erased (issue #495).
    ///
    /// Every fork path raises it, with no opt-out (issue #1999). The reset
    /// raises it under the fork's own `FOR UPDATE` row lock, before it copies
    /// an event. So the fork never copies events that an erasure tombstoned
    /// after a pre-flight check.
    #[error(
        "workflow execution {exec_id} had its payloads erased; its recorded outputs are \
         tombstones, so a fork would resume on unreadable state"
    )]
    ErasedSource { exec_id: ExecutionId },
    /// The source is a fork (issue #2000), and its lineage cannot be proven
    /// free of erasure. An ancestor is gone or sealed by a shard migration, or
    /// the lineage is too deep to walk. A reset makes another descendant of
    /// that lineage, so it fails closed, as a fork does.
    #[error("the fork lineage of workflow execution {exec_id} cannot be checked: {reason}")]
    ForkLineage {
        exec_id: ExecutionId,
        reason: String,
    },
    /// A reset would store a history at or past a worker history cap. Each
    /// reset adds a marker, and a reset of a fork (issue #2000) also copies its
    /// overrides again. The new run could not run one workflow task, so the
    /// reset is refused and the source is not sealed.
    #[error("the reset would store {observed} history {measure}, which reaches the cap of {cap}")]
    HistoryCapReached {
        /// The capped measure: `events` or `bytes`.
        measure: &'static str,
        /// The prospective value of the measure.
        observed: u64,
        /// The cap.
        cap: u64,
    },
    /// An underlying storage or database error occurred during the reset operation.
    #[error(transparent)]
    Harvest(#[from] HarvestError),
}

/// Validate that `reset_to_event_id` lands on a decision boundary.
///
/// The history slice is assumed to be ordered by `event_id` and contiguous,
/// which is the invariant maintained by `harvest_events`.
///
/// # Errors
///
/// Returns [`ResetInvalidPoint`] when the target is out of range, the history
/// contains `WorkflowContinuedAsNew`, or unresolved side effects are open at the
/// requested boundary.
pub fn validate_reset_point(
    events: &[WorkflowEvent],
    reset_to_event_id: i64,
) -> Result<ResetPlan, ResetInvalidPoint> {
    let last_event_id = i64::try_from(events.len())
        .ok()
        .and_then(|len| len.checked_sub(1))
        .unwrap_or(-1);

    if events
        .iter()
        .any(|event| matches!(event, WorkflowEvent::WorkflowContinuedAsNew { .. }))
    {
        return Err(ResetInvalidPoint {
            message: "continue-as-new histories cannot be reset in v1".to_string(),
            reset_to_event_id,
            last_event_id,
            unresolved_side_effects: Vec::new(),
            nearest_valid_before: nearest_valid_boundary(events, last_event_id, true),
            nearest_valid_after: None,
        });
    }

    if reset_to_event_id < 0 || reset_to_event_id > last_event_id {
        return Err(ResetInvalidPoint {
            message: format!(
                "reset_to_event_id {reset_to_event_id} is outside history range 0..={last_event_id}"
            ),
            reset_to_event_id,
            last_event_id,
            unresolved_side_effects: Vec::new(),
            nearest_valid_before: nearest_valid_boundary(events, last_event_id, true),
            nearest_valid_after: None,
        });
    }

    let target = usize::try_from(reset_to_event_id).map_err(|_| ResetInvalidPoint {
        message: format!("reset_to_event_id {reset_to_event_id} cannot be represented"),
        reset_to_event_id,
        last_event_id,
        unresolved_side_effects: Vec::new(),
        nearest_valid_before: None,
        nearest_valid_after: None,
    })?;

    let (valid_boundaries, unresolved_at_target) = boundary_validity(events, target);
    if valid_boundaries[target] {
        return Ok(ResetPlan::valid(reset_to_event_id, target + 1));
    }

    let nearest_valid_before = valid_boundaries
        .iter()
        .take(target)
        .enumerate()
        .rev()
        .find_map(|(idx, valid)| valid.then_some(i64::try_from(idx).unwrap_or(i64::MAX)));
    let nearest_valid_after = valid_boundaries
        .iter()
        .enumerate()
        .skip(target + 1)
        .find_map(|(idx, valid)| valid.then_some(i64::try_from(idx).unwrap_or(i64::MAX)));

    Err(ResetInvalidPoint {
        message: format!(
            "event {reset_to_event_id} is not a valid reset boundary; {} side effect(s) are unresolved",
            unresolved_at_target.len()
        ),
        reset_to_event_id,
        last_event_id,
        unresolved_side_effects: unresolved_at_target,
        nearest_valid_before,
        nearest_valid_after,
    })
}

fn nearest_valid_boundary(
    events: &[WorkflowEvent],
    start_event_id: i64,
    search_before: bool,
) -> Option<i64> {
    if events.is_empty() {
        return None;
    }
    let start = usize::try_from(start_event_id).ok()?;
    let (valid, _) = boundary_validity(events, start.min(events.len() - 1));
    if search_before {
        valid
            .iter()
            .take(start.saturating_add(1))
            .enumerate()
            .rev()
            .find_map(|(idx, ok)| ok.then_some(i64::try_from(idx).unwrap_or(i64::MAX)))
    } else {
        valid
            .iter()
            .enumerate()
            .skip(start)
            .find_map(|(idx, ok)| ok.then_some(i64::try_from(idx).unwrap_or(i64::MAX)))
    }
}

fn boundary_validity(
    events: &[WorkflowEvent],
    target: usize,
) -> (Vec<bool>, Vec<ResetUnresolvedSideEffect>) {
    let mut pending = BTreeMap::<String, ResetUnresolvedSideEffect>::new();
    let mut valid = Vec::with_capacity(events.len());
    let mut unresolved_at_target = Vec::new();

    for (idx, event) in events.iter().enumerate() {
        let event_id = i64::try_from(idx).unwrap_or(i64::MAX);
        apply_event_to_pending(event_id, event, &mut pending);
        let boundary_is_valid = idx == 0 && matches!(event, WorkflowEvent::WorkflowStarted { .. })
            || pending.is_empty();
        valid.push(boundary_is_valid);
        if idx == target {
            unresolved_at_target = pending.values().cloned().collect();
        }
    }

    (valid, unresolved_at_target)
}

#[allow(clippy::too_many_lines)]
fn apply_event_to_pending(
    event_id: i64,
    event: &WorkflowEvent,
    pending: &mut BTreeMap<String, ResetUnresolvedSideEffect>,
) {
    match event {
        WorkflowEvent::ActivityScheduled {
            activity_id, name, ..
        } => insert_pending(
            pending,
            "ActivityScheduled",
            activity_id.to_string(),
            Some(name.clone()),
            event_id,
        ),
        WorkflowEvent::ActivityCompleted { activity_id, .. }
        | WorkflowEvent::ActivityFailed { activity_id, .. }
        | WorkflowEvent::ActivityTimedOut { activity_id, .. } => {
            remove_pending(pending, "ActivityScheduled", &activity_id.to_string());
            remove_pending(
                pending,
                "ActivityAwaitingExternal",
                &activity_id.to_string(),
            );
        }
        WorkflowEvent::TimerStarted { timer_id, .. } => insert_pending(
            pending,
            "TimerStarted",
            timer_id.to_string(),
            Some(timer_id.to_string()),
            event_id,
        ),
        // A `TimerFired` resolves the pending arm. The `TimerCancelled` of a
        // cancellable timer (issue #768, from `cancel_timer()`/`reset()`)
        // resolves it the same way. The `TimerStarted` then no longer represents
        // an unresolved side effect. Without a close on the cancel, a reset point
        // after a cancel/reset counts the cancelled arming as pending. Reset
        // validation then rejects or mis-plans the fork.
        WorkflowEvent::TimerFired { timer_id } | WorkflowEvent::TimerCancelled { timer_id } => {
            remove_pending(pending, "TimerStarted", &timer_id.to_string());
        }
        WorkflowEvent::ChildWorkflowStarted {
            child_id,
            workflow_name,
            ..
        } => insert_pending(
            pending,
            "ChildWorkflowStarted",
            child_id.to_string(),
            Some(workflow_name.clone()),
            event_id,
        ),
        WorkflowEvent::ChildWorkflowSpawnedDetached {
            child_id,
            workflow_name,
            ..
        } => insert_pending(
            pending,
            "ChildWorkflowSpawnedDetached",
            child_id.to_string(),
            Some(workflow_name.clone()),
            event_id,
        ),
        WorkflowEvent::ChildWorkflowCompleted { child_id, .. }
        | WorkflowEvent::ChildWorkflowFailed { child_id, .. } => {
            remove_pending(pending, "ChildWorkflowStarted", &child_id.to_string());
        }
        WorkflowEvent::LocalActivityScheduled {
            activity_id, name, ..
        } => insert_pending(
            pending,
            "LocalActivityScheduled",
            activity_id.to_string(),
            Some(name.clone()),
            event_id,
        ),
        // LocalActivityFailed is an intermediate event (the worker may still retry),
        // so it must NOT close the pending entry. Only a true terminal event —
        // LocalActivityCompleted (success) or LocalActivityExhausted (retries
        // exhausted) — closes the entry. A close on LocalActivityFailed alone
        // lets an operator reset between intermediate attempts. The fork history
        // then drops the terminal marker. It can re-execute the local activity
        // or lose the exhausted-marker guarantee.
        WorkflowEvent::LocalActivityCompleted { activity_id, .. }
        | WorkflowEvent::LocalActivityExhausted { activity_id, .. } => {
            remove_pending(pending, "LocalActivityScheduled", &activity_id.to_string());
        }
        WorkflowEvent::ActivityAwaitingExternal {
            activity_id, name, ..
        } => insert_pending(
            pending,
            "ActivityAwaitingExternal",
            activity_id.to_string(),
            Some(name.clone()),
            event_id,
        ),
        WorkflowEvent::ActivityCompletedExternally { activity_id, .. }
        | WorkflowEvent::ActivityFailedExternally { activity_id, .. } => {
            remove_pending(
                pending,
                "ActivityAwaitingExternal",
                &activity_id.to_string(),
            );
        }
        WorkflowEvent::UpdateAdmitted {
            update_id, name, ..
        } => insert_pending(
            pending,
            "UpdateAdmitted",
            update_id.to_string(),
            Some(name.clone()),
            event_id,
        ),
        WorkflowEvent::UpdateCompleted { update_id, .. }
        | WorkflowEvent::UpdateFailed { update_id, .. } => {
            remove_pending(pending, "UpdateAdmitted", &update_id.to_string());
        }
        WorkflowEvent::ExternalSignalRequested {
            signal_id,
            signal_name,
            ..
        } => insert_pending(
            pending,
            "ExternalSignalRequested",
            signal_id.to_string(),
            Some(signal_name.clone()),
            event_id,
        ),
        WorkflowEvent::ExternalSignalDelivered { signal_id }
        | WorkflowEvent::ExternalSignalFailed { signal_id, .. } => {
            remove_pending(pending, "ExternalSignalRequested", &signal_id.to_string());
        }
        WorkflowEvent::ExternalCancelRequested { cancel_id, .. } => insert_pending(
            pending,
            "ExternalCancelRequested",
            cancel_id.to_string(),
            None,
            event_id,
        ),
        WorkflowEvent::ExternalCancelDelivered { cancel_id }
        | WorkflowEvent::ExternalCancelFailed { cancel_id, .. } => {
            remove_pending(pending, "ExternalCancelRequested", &cancel_id.to_string());
        }
        _ => {}
    }
}

fn insert_pending(
    pending: &mut BTreeMap<String, ResetUnresolvedSideEffect>,
    kind: &str,
    side_effect_id: String,
    name: Option<String>,
    scheduled_event_id: i64,
) {
    pending.insert(
        pending_key(kind, &side_effect_id),
        ResetUnresolvedSideEffect {
            kind: kind.to_string(),
            side_effect_id,
            name,
            scheduled_event_id,
        },
    );
}

fn remove_pending(pending: &mut BTreeMap<String, ResetUnresolvedSideEffect>, kind: &str, id: &str) {
    pending.remove(&pending_key(kind, id));
}

fn pending_key(kind: &str, id: &str) -> String {
    format!("{kind}:{id}")
}

/// Map a `ResetSkipReason` (batch path) to a `WorkflowResetError` (single path).
///
/// The single-execution reset/preview endpoints treat skip reasons as hard
/// errors; the batch endpoint uses the raw `ResetSkipReason` directly.
#[must_use]
pub fn skip_reason_to_error(exec_id: ExecutionId, reason: ResetSkipReason) -> WorkflowResetError {
    match reason {
        ResetSkipReason::ContinueAsNew => WorkflowResetError::ContinueAsNew,
        ResetSkipReason::TerminalSource { state } => {
            WorkflowResetError::TerminalSource { exec_id, state }
        }
        ResetSkipReason::ChildWorkflow => WorkflowResetError::ChildWorkflow {
            exec_id,
            parent_id: uuid::Uuid::nil(),
        },
        ResetSkipReason::NoMatchingActivity { activity_name } => {
            WorkflowResetError::InvalidPoint(ResetInvalidPoint {
                message: format!("no ActivityScheduled event found for activity '{activity_name}'"),
                reset_to_event_id: -1,
                last_event_id: -1,
                unresolved_side_effects: Vec::new(),
                nearest_valid_before: None,
                nearest_valid_after: None,
            })
        }
        ResetSkipReason::EmptyHistory => WorkflowResetError::InvalidPoint(ResetInvalidPoint {
            message: "execution has no recorded history".to_string(),
            reset_to_event_id: -1,
            last_event_id: -1,
            unresolved_side_effects: Vec::new(),
            nearest_valid_before: None,
            nearest_valid_after: None,
        }),
        ResetSkipReason::InvalidBoundary {
            resolved_event_id,
            nearest_valid_before,
            nearest_valid_after,
        } => WorkflowResetError::InvalidPoint(ResetInvalidPoint {
            message: format!("event {resolved_event_id} is not a valid reset boundary"),
            reset_to_event_id: resolved_event_id,
            last_event_id: resolved_event_id,
            unresolved_side_effects: Vec::new(),
            nearest_valid_before,
            nearest_valid_after,
        }),
        ResetSkipReason::ErasedSource => WorkflowResetError::ErasedSource { exec_id },
        ResetSkipReason::InfrastructureError { message } => {
            WorkflowResetError::InvalidPoint(ResetInvalidPoint {
                message,
                reset_to_event_id: -1,
                last_event_id: -1,
                unresolved_side_effects: Vec::new(),
                nearest_valid_before: None,
                nearest_valid_after: None,
            })
        }
    }
}

/// Map a failed batch fork to the skip reason of its item.
///
/// An erasure can commit after the batch resolve and before the fork lock.
/// The fork then refuses, and the item keeps the typed `ErasedSource`
/// reason (issue #1999). Any other failure is an `InfrastructureError`.
#[must_use]
pub fn batch_skip_reason(error: &WorkflowResetError) -> ResetSkipReason {
    match error {
        WorkflowResetError::ErasedSource { .. } => ResetSkipReason::ErasedSource,
        other => ResetSkipReason::InfrastructureError {
            message: format!("reset failed: {other}"),
        },
    }
}

/// The search attributes of a fork, made from the search attributes of its
/// source.
///
/// The fork drops each replay divergence key of
/// [`DIVERGENCE_SEARCH_ATTRS`](crate::rerun_plan::DIVERGENCE_SEARCH_ATTRS).
/// A reset is the escalation path of a run that a divergence blocks. So the
/// source can still carry the diagnostic. The fork has never diverged, so it
/// must not show a stale block reason. Every other key stays.
///
/// A source with no search attributes gives a fork with none. A value that
/// is not an object holds no such key, so it stays as it is. Each backend
/// calls this one rule when it writes a reset or fork row.
#[must_use]
pub fn fork_search_attrs(source: Option<serde_json::Value>) -> Option<serde_json::Value> {
    match source {
        Some(serde_json::Value::Object(mut attrs)) => {
            for key in crate::rerun_plan::DIVERGENCE_SEARCH_ATTRS {
                attrs.remove(key);
            }
            Some(serde_json::Value::Object(attrs))
        }
        other => other,
    }
}

#[cfg(test)]
mod fork_search_attrs_tests {
    use super::fork_search_attrs;
    use serde_json::json;

    /// The six divergence keys go, and every other key stays.
    #[test]
    fn the_fork_drops_each_divergence_key() {
        let source = json!({
            "failure_cause": "non_determinism",
            "event_index": 3,
            "expected": "ActivityScheduled",
            "actual": "TimerStarted",
            "workflow_type": "wf",
            "build_id": "v2",
            "tenant": "acme",
        });
        assert_eq!(
            fork_search_attrs(Some(source)),
            Some(json!({ "tenant": "acme" }))
        );
    }

    /// No attributes stay none. A source of only divergence keys gives an
    /// empty object, as the Postgres search-attrs merge does.
    #[test]
    fn an_absent_or_emptied_source_keeps_its_shape() {
        assert_eq!(fork_search_attrs(None), None);
        assert_eq!(
            fork_search_attrs(Some(json!({ "failure_cause": "non_determinism" }))),
            Some(json!({}))
        );
    }

    /// A value that is not an object holds no key, so it stays as it is.
    #[test]
    fn a_value_that_is_not_an_object_stays() {
        assert_eq!(fork_search_attrs(Some(json!(["a"]))), Some(json!(["a"])));
        assert_eq!(fork_search_attrs(Some(json!("x"))), Some(json!("x")));
    }
}
