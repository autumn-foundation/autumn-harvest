//! The match results, marker names and reserved side effect names.

use serde_json::Value;

use crate::error::TimeoutType;
use crate::types::{
    ActivityExecId, ExecutionId, ExternalActivityToken, ExternalAwaitId, ExternalCancelId,
    ExternalSignalId,
};

/// Result of matching a workflow command against the event history.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum HistoryMatch {
    /// History contains a completed result for this command.
    Matched {
        /// The JSON result value returned by the matched event.
        output: Value,
    },
    /// History contains a failure for this command.
    Failed {
        /// Human-readable failure message.
        error: String,
        /// Attempt number for the failed action.
        attempt: u32,
        /// Stable, low-cardinality error-type class recorded with the failure
        /// (issue #227 / #369), e.g. `"CircuitOpen"`. `"Error"` for legacy
        /// `Err(String)` failures. Carried so the consumer can build a typed
        /// [`HarvestError::ActivityFailed`](crate::error::HarvestError::ActivityFailed) without parsing the message.
        error_type: String,
        /// Optional structured details recorded with a typed failure (e.g.
        /// `retry_after_secs` / `forced` for `CircuitOpen`). `None` otherwise.
        details: Option<Value>,
        /// Non-retryable flag recorded with a typed failure (issue #767). `true`
        /// only for a genuine typed `ActivityFailed`/`ChildWorkflowFailed` that
        /// marked itself permanent; `false` for legacy / untyped failures.
        non_retryable: bool,
    },
    /// History contains a timeout for this command.
    TimedOut {
        /// The type of timeout that occurred.
        timeout_type: TimeoutType,
    },
    /// Cursor is past the end of history — this is a new command.
    ActivityInProgress {
        /// The activity execution ID already recorded in history.
        activity_id: ActivityExecId,
    },
    NoMatch,
    /// The command does not match what was recorded at this position,
    /// indicating non-determinism in the workflow code.
    Diverged {
        /// What the history matcher expected to find based on recorded events.
        expected: String,
        /// What the workflow actually requested.
        actual: String,
        /// The event index where the divergence occurred.
        event_index: Option<i32>,
    },
    /// History shows an external activity was scheduled but no terminal event
    /// (completed/failed/timed-out) exists yet. The workflow should re-emit the
    /// schedule command with the same token and activity ID, which is idempotent
    /// at the worker level. It then suspends until the external completion arrives.
    AwaitingExternalCompletion {
        /// The activity execution ID already recorded in history.
        activity_id: ActivityExecId,
        /// The token already recorded in history. Must be reused to stay idempotent.
        token: ExternalActivityToken,
    },
    /// History shows a child workflow was started but no terminal event
    /// (completed/failed) exists yet. This occurs when the parent wakes after
    /// one of several parallel children completes while others still run.
    /// The workflow should re-emit a `StartChildWorkflow` command with the
    /// **existing** `child_id` from history, which is idempotent at the worker
    /// level. It then suspends until the child's terminal event arrives.
    ChildInProgress {
        /// The child execution ID already recorded in history. Must be reused.
        child_id: ExecutionId,
    },
    /// History has a `LocalActivityScheduled` event but no `LocalActivityCompleted`
    /// event yet.  This covers two cases:
    ///
    /// 1. **Crash before first run** — the worker appended `LocalActivityScheduled`
    ///    then crashed before executing the handler. `failed_attempts` is 0.
    ///
    /// 2. **Crash between retries** — the worker recorded one or more
    ///    `LocalActivityFailed` events and then crashed before the next attempt.
    ///    `failed_attempts` reflects how many failures are already durable.
    ///
    ///    This case is also returned when all retry attempts have already been
    ///    recorded (`failed_attempts >= max_attempts`). In that situation the
    ///    worker compares `failed_attempts` against its retry policy and returns
    ///    `last_error` immediately without executing the handler.
    ///
    /// The caller must re-execute the local activity using the **same**
    /// `activity_id` so that the derived idempotency key is unchanged across
    /// the crash.
    LocalActivityInProgress {
        /// The `ActivityExecId` already recorded in history. Must be reused.
        activity_id: ActivityExecId,
        /// How many `LocalActivityFailed` events are already durable for this
        /// invocation. The worker starts its retry loop from `failed_attempts + 1`.
        failed_attempts: u32,
        /// Error from the last recorded `LocalActivityFailed`, if any.
        /// Returned by the worker when `failed_attempts >= max_attempts`.
        last_error: Option<String>,
    },
    /// History has an `ExternalSignalRequested` event but no terminal event
    /// (`ExternalSignalDelivered` or `ExternalSignalFailed`) yet.
    ///
    /// This occurs when the worker crashed after appending the request event
    /// but before recording the delivery outcome. The caller must re-attempt
    /// delivery with the **same** `signal_id` and the **same** `payload`, so
    /// the idempotency key does not change. The caller must NOT append a second
    /// `ExternalSignalRequested` event.
    ExternalSignalInProgress {
        /// The `ExternalSignalId` already recorded in history. Must be reused.
        signal_id: ExternalSignalId,
        /// The payload stored in the durable `ExternalSignalRequested` event.
        /// The worker must re-send this exact payload, not the current argument
        /// value. The workflow code can change the payload expression between
        /// crash and recovery, and the target must still receive consistent data.
        payload: serde_json::Value,
        /// Idempotency key recorded in the durable `ExternalSignalRequested`
        /// event, re-sent verbatim so re-delivery dedups against the target's
        /// partial unique index. `None` for older events / unkeyed sends.
        idempotency_key: Option<String>,
    },
    /// History contains an `ExternalSignalFailed` terminal event for a
    /// `signal_external_workflow` call.  Carries the original `signal_id` from
    /// history so the replayed error matches the durable event exactly.
    ExternalSignalFailed {
        /// The `ExternalSignalId` recorded in the originating `ExternalSignalRequested` event.
        signal_id: ExternalSignalId,
        /// The machine-readable reason code from history.
        reason_code: String,
    },
    /// History contains a `ChildWorkflowSpawnedDetached` event for a detached
    /// spawn.  Carries the `child_id` recorded in that event so the workflow
    /// function gets back the same [`ExecutionId`] it got on the first run.
    DetachedChildSpawned {
        /// The `ExecutionId` recorded in the `ChildWorkflowSpawnedDetached` event.
        child_id: ExecutionId,
    },
    /// History has an `ExternalCancelRequested` event but no terminal event yet.
    ///
    /// Crash-recovery path — mirrors `ExternalSignalInProgress`.
    ExternalCancelInProgress {
        /// The `ExternalCancelId` already recorded in history. Must be reused.
        cancel_id: ExternalCancelId,
    },
    /// History contains an `ExternalCancelFailed` terminal event for a
    /// `request_cancel_external_workflow` call.
    ExternalCancelFailed {
        /// The `ExternalCancelId` recorded in the originating event.
        cancel_id: ExternalCancelId,
        /// The machine-readable reason code from history.
        reason_code: String,
    },
    /// History has an `ExternalAwaitRequested` event but no terminal event yet
    /// (issue #757).
    ///
    /// Crash-recovery / still-pending path — mirrors `ExternalCancelInProgress`.
    /// The caller re-dispatches with the recorded `await_id` (idempotent) and
    /// suspends until the outbox appends a terminal to its own history.
    ExternalAwaitInProgress {
        /// The `ExternalAwaitId` already recorded in history. Must be reused.
        await_id: ExternalAwaitId,
    },
    /// History contains an `ExternalAwaitFailed` terminal event for an
    /// `await_external_workflow` call (issue #757). Carries the target's typed
    /// terminal cause so the replayed error matches the durable event exactly.
    ExternalAwaitFailed {
        /// The `ExternalAwaitId` recorded in the originating event.
        await_id: ExternalAwaitId,
        /// The machine-readable reason code from history.
        reason_code: String,
        /// Human-readable failure message from the target's terminal cause.
        message: Option<String>,
        /// Stable error-type name from a typed target failure.
        error_type: Option<String>,
        /// Structured details from a typed target failure.
        details: Option<Value>,
        /// Advisory non-retryable flag from a typed target failure.
        non_retryable: Option<bool>,
    },
}

/// Result of matching a signal-vs-timer race against the event history
/// (issue #476: `WorkflowContext::receive_signal_timeout`).
///
/// The race is resolved **deterministically by recorded history order**.
/// Whichever of `SignalReceived` or `TimerFired` appears first in history
/// wins on every replay. Wall-clock timing on the replaying worker does not
/// matter.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum SignalOrTimerMatch {
    /// The signal was recorded before the deadline timer fired (or before the
    /// timer was ever started). Carries the recorded signal payload.
    SignalWon {
        /// The JSON payload from the winning `SignalReceived` event.
        payload: Value,
    },
    /// The deadline timer fired before the signal arrived. No signal payload
    /// is consumed — a later delivery remains observable by a subsequent
    /// signal wait.
    TimerWon,
    /// `TimerStarted` is recorded but neither `TimerFired` nor a matching
    /// `SignalReceived` exists yet. The caller should re-emit the race
    /// commands (the worker dedupes the durable timer row by `timer_id`)
    /// and suspend again.
    InProgress,
    /// Cursor is past the end of history — this is the first live execution
    /// of the race.
    NoMatch,
    /// The recorded history does not match the requested race, indicating
    /// non-determinism in the workflow code.
    Diverged {
        /// What the history matcher expected to find based on recorded events.
        expected: String,
        /// What the workflow actually requested.
        actual: String,
        /// The event index where the divergence occurred.
        event_index: Option<i32>,
    },
}

/// Result of observing a child-workflow-vs-deadline race against recorded
/// history (issue #779: `ctx.execute_child_workflow_timeout`).
///
/// The race composes the existing
/// `ChildWorkflowStarted`/`ChildWorkflowCompleted`/`ChildWorkflowFailed` and
/// `TimerStarted`/`TimerFired` events — no new event variant. The winner is the
/// resolution event that appears **first in recorded history**. So the outcome
/// is deterministic across replays. Wall-clock timing on the replaying worker
/// does not matter.
// `serde_json::Value` fields (`output`, `details`) are `PartialEq` but not `Eq`,
// so `Eq` cannot be derived; silence the false-positive lint suggestion.
#[allow(clippy::derive_partial_eq_without_eq)]
#[derive(Debug, Clone, PartialEq)]
pub enum ChildOrTimerMatch {
    /// The child workflow completed before the deadline timer fired. Carries the
    /// recorded child output.
    ChildCompleted {
        /// The JSON output from the winning `ChildWorkflowCompleted` event.
        output: Value,
    },
    /// The child workflow failed before the deadline timer fired. Carries the
    /// child's typed failure fields (issue #767); a legacy / untyped child
    /// failure decodes to the `"Error"` sentinel with no details and
    /// `non_retryable = false`.
    ChildFailed {
        /// Human-readable failure message from `ChildWorkflowFailed`.
        error: String,
        /// Stable error-type name; `"Error"` for a legacy / untyped failure.
        error_type: String,
        /// Structured details from a typed failure, if any.
        details: Option<Value>,
        /// Advisory non-retryable classification hint.
        non_retryable: bool,
    },
    /// The deadline timer fired before the child terminated. It carries the
    /// losing child's `ExecutionId`, so the caller can durably request-cancel
    /// it. `child_already_terminal` is `true` iff history already holds the
    /// loser child's terminal. The caller then suppresses re-pushing
    /// `CancelRaceLosers`.
    TimerFired {
        /// The `ExecutionId` of the losing child workflow.
        child_id: ExecutionId,
        /// Whether the loser child's terminal is already recorded.
        child_already_terminal: bool,
    },
    /// `ChildWorkflowStarted` and `TimerStarted` are both recorded but neither a
    /// child terminal nor `TimerFired` exists yet. The caller re-emits the race
    /// commands (the worker dedupes the child by `child_id` and the timer row by
    /// `timer_id`) and suspends again. Carries the recorded `child_id` so the
    /// re-emitted `StartChildWorkflow` reuses it.
    InProgress {
        /// The `ExecutionId` recorded in `ChildWorkflowStarted`.
        child_id: ExecutionId,
    },
    /// Cursor is past the end of history — this is the first live execution of
    /// the race.
    NoMatch,
    /// The recorded history does not match the requested race, indicating
    /// non-determinism in the workflow code.
    Diverged {
        /// What the history matcher expected to find based on recorded events.
        expected: String,
        /// What the workflow actually requested.
        actual: String,
        /// The event index where the divergence occurred.
        event_index: Option<i32>,
    },
}

/// Result of observing a cancellable durable timer's outcome against recorded
/// history (issue #768: `TimerHandle::await_fire`).
///
/// The fire-vs-cancel outcome is resolved **deterministically by recorded
/// history order**. Whichever of `TimerFired` or `TimerCancelled` for the timer
/// id appears first in history wins on every replay. Wall-clock timing on the
/// replaying worker does not matter.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum TimerFireMatch {
    /// A `TimerFired` for the id was recorded before any `TimerCancelled`.
    Fired,
    /// A `TimerCancelled` for the id was recorded before any `TimerFired`.
    Cancelled,
    /// The timer is armed, but history records neither a fire nor a cancel yet.
    /// Or the cursor is past the end of history (first live await). The caller
    /// re-arms (idempotently) and suspends again.
    NoMatch,
}

/// One step of the shared crossable-set discipline for the cancellable-timer
/// forward scans (issue #768).
///
/// See [`HistoryMatcher::timer_scan_cross_or_stop`](super::HistoryMatcher::timer_scan_cross_or_stop).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum TimerScanStep {
    /// The event at the scan position is genuinely transparent / interleavable —
    /// the scan may cross it (advancing the scan cursor).
    Cross,
    /// The event at the scan position is an UNCONSUMED command-ordering point the
    /// timer scan must not cross — stop the scan.
    Stop,
}

/// Result of matching a `patched()` call against recorded history (issue #687).
///
/// A deliberate three-state result, not a bare `bool`. The caller
/// ([`crate::context::WorkflowContext::patched`]) must tell three cases apart.
/// On a recorded marker, it returns `true` and consumes nothing new. On the
/// live frontier, it returns `true` AND records a fresh `patch:{id}` marker.
/// On pre-patch replay, it returns `false` and records nothing. One boolean for
/// the first two cases would force the caller to re-derive the live-vs-replay
/// distinction after the fact. The `match_version` trick "return max and let
/// the caller re-check `is_replaying()`" papers over that ambiguity.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PatchMarkerMatch {
    /// A `patch:{id}` (or interop `version:{id}`) marker was consumed at the
    /// cursor. Or the id was previously deprecated, and the memo says history
    /// had a marker. The caller takes the new branch.
    Recorded,
    /// Replaying, but no marker for this id at this position — pre-patch
    /// history; the caller must take the old branch. The cursor is not
    /// advanced, so the actual recorded event still matches the next command.
    Absent,
    /// Past recorded history — live frontier. The caller records a fresh
    /// `patch:{id}` marker and takes the new branch.
    NewlyPatched,
}

/// Result of matching a durable-mutex acquire against recorded history
/// (issue #691).
///
/// A [`WorkflowEvent::MutexGranted`](crate::event::WorkflowEvent::MutexGranted) is the replay anchor for
/// `ctx.mutex(key).acquire()`. It is appended at a clean resume cursor when the
/// lock is granted, so the matcher is strictly positional (mirrors
/// [`HistoryMatcher::match_timer_arm`](super::HistoryMatcher::match_timer_arm)). Release is event-less bookkeeping, so
/// no forward-scan skip-list needs updating.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum MutexGrantMatch {
    /// A `MutexGranted` for the key was recorded at the cursor and consumed. The
    /// caller rebuilds the held-lock guard using `lock_seq`.
    Granted {
        /// The fencing token recorded with the grant.
        lock_seq: i64,
        /// The wall-clock instant the lock was granted.
        acquired_at: jiff::Timestamp,
    },
    /// The cursor is past end of history (first live acquire) — the caller
    /// suspends on an `AcquireMutex` command.
    NoMatch,
    /// A different event / key is at the cursor — non-deterministic divergence.
    Diverged {
        /// What the workflow expected (`MutexGranted(key)`).
        expected: String,
        /// What was actually recorded at the cursor.
        actual: String,
        /// Index of the diverging event, if representable.
        event_index: Option<i32>,
    },
}

/// Outcome of a *tolerant* deadline-branch clock read (issue #772).
///
/// Used ONLY by `should_continue_as_new`'s internal deadline check
/// ([`crate::context::WorkflowContext::deadline_clock_read`]) — never by the
/// public `system_now()`/`time_until_deadline()`, which stay strict.
///
/// The critical difference from
/// [`match_side_effect_event`](super::HistoryMatcher::match_side_effect_event): a
/// cursor holding a *non-`Now`* recorded event resolves to
/// [`SideEffectNowMatch::NotRecorded`] (cursor left untouched, no divergence)
/// rather than [`HistoryMatch::Diverged`].
///
/// This lets a workflow resume gracefully under a new binary when it
/// declares an `execution_timeout` and calls `should_continue_as_new()` at the
/// top of a run. That holds even when its recorded history predates #772 and
/// so carries no `SideEffectRecorded{Now}` at that position. The deadline
/// branch then degrades to history-count-only for the pre-upgrade recorded
/// portion. It does not record a non-determinism error and nd-block the run
/// (issue #603).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SideEffectNowMatch {
    /// The cursor held the probe's own sentinel-named
    /// `SideEffectRecorded { kind: Now, name: Some(DEADLINE_PROBE_SIDE_EFFECT_NAME) }`;
    /// its recorded millis value was consumed and the cursor advanced (identical
    /// to strict replay).
    Matched {
        /// The recorded wall-clock instant, as Unix milliseconds.
        millis: i64,
    },
    /// The cursor held some *other* recorded event. It is either an old-history
    /// migration (the `should_continue_as_new()` call site recorded no probe
    /// clock read here) or an author-side `system_now()` `Now` (`name: None`).
    /// That `Now` belongs to the workflow's own code, not the probe. The cursor
    /// is left untouched and no divergence is raised. The caller degrades the
    /// deadline branch to "unavailable". This is fail-safe by construction. It
    /// can never emit a wrong command and never steals a user `Now`. Any
    /// genuine control-flow divergence still nd-errors at the next real command.
    NotRecorded,
    /// The cursor is at the live frontier (past the end of recorded history).
    /// The caller records a fresh sentinel-named `Now` side-effect (like
    /// `system_now()`, but under `DEADLINE_PROBE_SIDE_EFFECT_NAME`) and returns
    /// the captured instant.
    Frontier,
}

/// Reserved side-effect name for the engine-internal deadline-branch clock read
/// (issue #772).
///
/// The `should_continue_as_new()` deadline check records its wall-clock read as
/// a `SideEffectRecorded { kind: Now, name: Some(this) }`. So
/// [`match_side_effect_now_tolerant`](super::HistoryMatcher::match_side_effect_now_tolerant)
/// can tell the probe's own `Now` apart from an author-side `ctx.system_now()`
/// (recorded as `{ kind: Now, name: None }`). It follows the `__harvest_*` /
/// `__signal_timeout:` reserved-name convention. Author code never records a
/// `Now` under this name.
pub const DEADLINE_PROBE_SIDE_EFFECT_NAME: &str = "__harvest_deadline_probe";

/// Reserved side-effect name for a live `should_continue_as_new()` history-size
/// decision (issue #2080).
///
/// Each call records its answer, `true` or `false`. A replay reads the record at
/// the same position, so the answer is the same however large the loaded
/// history has grown.
pub const CONTINUE_AS_NEW_SIDE_EFFECT_NAME: &str = "__harvest_continue_as_new";

/// The replayed state of a `should_continue_as_new()` history-size decision.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ContinueAsNewMatch {
    /// The cursor holds a recorded `true` decision, or a checkpoint from a
    /// history that predates the record. The answer is `true`.
    True,
    /// The cursor holds a recorded `false` decision, or other events from a
    /// history that predates the record. The answer is `false`.
    False,
    /// The cursor is past the recorded history. The caller decides live.
    Frontier,
}

/// The replayed state of a keyed-entity snapshot (issue #2259).
///
/// `V` is what the caller read from the recorded value. The public
/// [`HistoryMatcher::match_entity_snapshot`](super::HistoryMatcher::match_entity_snapshot)
/// reads a copy of it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum EntitySnapshotMatch<V = Value> {
    /// The cursor held a snapshot of the expected name. It was consumed.
    Matched {
        /// What the caller read from the recorded snapshot value.
        value: V,
    },
    /// The cursor held another event. The history predates issue #2259, so
    /// this position records no snapshot. The cursor is left in place.
    NotRecorded,
    /// The cursor held a snapshot of another name. The cursor is left in
    /// place.
    Diverged {
        /// The name of the recorded snapshot.
        actual: String,
    },
    /// The cursor is past the recorded history. The caller records live.
    Frontier,
}

/// Marker name recorded by `ctx.patched(patch_id)` (issue #687).
pub fn patch_marker_name(patch_id: &str) -> String {
    format!("patch:{patch_id}")
}

/// Marker name recorded by `ctx.version(change_id, ..)` — also consumed by the
/// patch primitives for `version()` → `patched()` interop (issue #687).
pub fn version_marker_name(change_id: &str) -> String {
    format!("version:{change_id}")
}

/// Result of matching a saga compensation dedup marker against recorded
/// history (issue #801).
///
/// Mirrors [`PatchMarkerMatch`]'s tolerant shape, minus the patch-specific
/// deprecation memo, `version:` interop and same-cycle latch. None of those
/// apply here. A fourth state lets the caller
/// ([`crate::context::WorkflowContext::observe_saga_unwind_start`] /
/// [`observe_saga_unwind_failed`](crate::context::WorkflowContext::observe_saga_unwind_failed))
/// resolve the whole unwind's disposition **once**. That keeps the
/// compensated/failed counter pair coherent (invariant: `failed ≤
/// compensated`, per unwind):
///
/// - "the marker was recorded" → stay silent.
/// - "live frontier" → record a fresh marker AND emit (the exactly-once
///   point).
/// - "drained-signal frontier" → a recorded position whose only remaining
///   events were trailing un-awaited signals. The caller decides whether to
///   record, keyed to the unwind's disposition.
/// - "pre-#801 marker-less history" → stay silent, touch nothing.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SagaMarkerMatch {
    /// A saga marker with this exact name was consumed at the cursor. Or the
    /// tolerant scan found it past only command-less `WorkflowCancelled`
    /// lifecycle events / trailing signals and consumed it out of order. The
    /// unwind was already counted on a previous cycle. The caller emits
    /// nothing.
    Recorded,
    /// Replaying, but no marker with this name at this position — a pre-#801
    /// history (or an unwind entered with unconsumed non-transparent events
    /// at the cursor). The cursor is not advanced, so the recorded event
    /// still matches the next command; the caller records nothing and emits
    /// nothing.
    Absent,
    /// Past recorded history, the first live execution of this unwind. Or only
    /// command-less `WorkflowCancelled` lifecycle events separate the cursor
    /// from the frontier. That is the cancel-and-compensate pattern. The
    /// cancellation event has no workflow-command counterpart and never leaves
    /// the cursor, so it must not hide the frontier from a metrics-only marker.
    /// The caller records a fresh marker and emits the counter exactly here.
    /// The exception is a `WorkflowReplayer` strict/canary probe context. The
    /// matcher cannot tell the engine's genuinely-live cancel-and-compensate
    /// cycle from a probe's read of a pre-#801 marker-less *terminal* cancelled
    /// history. The two histories are byte-identical. So the caller also gates
    /// this arm on `WorkflowContext::is_replay_probe` (PR #973).
    LiveFrontier,
    /// Replaying pre-drain, but after stashing trailing un-awaited signal
    /// events the cursor is past the end of recorded history. This is a
    /// drained-signal frontier. Canonically, it is a signal-with-start run whose
    /// unwind begins before the staged signal is awaited. Or it is a duplicate
    /// webhook signal ingested at the final unwind cycle's wake.
    ///
    /// Recording a marker here is replay-consistent: the marker lands past
    /// the drained signals, exactly where the next cycle's drain re-finds it.
    /// But the **caller** decides whether to record, keyed to the unwind's
    /// disposition. `observe_saga_unwind_start` stays conservative, for parity
    /// with `ctx.patched()`'s signal-with-start caveat (the whole unwind is
    /// uncounted). `observe_saga_unwind_failed` records here for a **counted**
    /// unwind, so a trailing duplicate signal can never suppress the
    /// page-severity failure counter.
    DrainedSignalFrontier,
}

/// Marker name recorded at unwind start by `Saga`'s compensation
/// instrumentation (issue #801). `seq` is the per-context saga sequence
/// number, deterministic per call site across replays.
pub fn saga_compensated_marker_name(seq: u32) -> String {
    format!("saga_compensated:{seq}")
}

/// Marker name recorded when a saga unwind finishes with at least one
/// compensation error (issue #801).
pub fn saga_compensation_failed_marker_name(seq: u32) -> String {
    format!("saga_compensation_failed:{seq}")
}
