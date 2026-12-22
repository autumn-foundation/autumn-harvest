//! The commands that a workflow run records for the worker.

use super::logger::WorkflowLogLevel;
use crate::types::{
    ActivityExecId, ExecutionId, ExternalActivityToken, ExternalAwaitId, ExternalCancelId,
    ExternalSignalId, ExternalTarget, SessionId, TimerId,
};
use serde_json::Value;
use tokio::sync::oneshot;

// ---------------------------------------------------------------------------
// WorkflowCommand -- commands emitted during live execution
// ---------------------------------------------------------------------------

/// Why a [`WorkflowCommand::CancelRaceLosers`] cancels its operations.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub enum LoserCancelReason {
    /// A sibling branch of a race won.
    RaceLoser,
    /// The cancellation scope that started the operations was cancelled
    /// (issue #1984).
    ScopeCancelled,
}

impl LoserCancelReason {
    /// The error text of the synthetic terminal that the worker records.
    #[must_use]
    pub const fn message(self) -> &'static str {
        match self {
            Self::RaceLoser => "lost race to a sibling branch",
            Self::ScopeCancelled => "cancelled by its cancellation scope",
        }
    }
}

/// A command emitted by the workflow coroutine during live (non-replay) execution.
///
/// The worker drains these after the coroutine suspends, then schedules real
/// side-effects (activity dispatch, timer registration, etc.).
pub enum WorkflowCommand {
    /// Schedule an activity for execution on a task queue.
    ScheduleActivity {
        /// The unique execution ID of the activity.
        activity_id: ActivityExecId,
        /// The name of the activity to execute.
        name: String,
        /// The input payload for the activity.
        input: Value,
        /// The queue to schedule the activity on.
        queue: String,
        /// Optional retry policy override (e.g. from a DAG task definition).
        /// When `Some`, overrides the activity's registered default.
        retry_policy_override: Option<crate::policy::RetryPolicy>,
        /// Optional start-to-close timeout override from a DAG task definition.
        start_to_close_override: Option<std::time::Duration>,
        /// Worker session this activity belongs to (issue #606). `Some` when
        /// dispatched through `Session::execute_activity` or as the internal
        /// session-acquire/release activities; `None` for an ordinary
        /// activity. Never affects behavior when `None` — zero change for
        /// existing dispatch.
        session_id: Option<SessionId>,
        /// The session's host worker id, resolved from the session-acquire
        /// activity's recorded output (issue #606). When `Some`, the worker
        /// hard-pins this task's `sticky_worker_id` so it can never fail over
        /// to a different worker, even after the ordinary sticky lease
        /// expires. `None` for a non-session activity.
        session_worker_id: Option<String>,
        /// Per-call `schedule_to_start` override (issue #606). Used
        /// exclusively by the internal `__harvest_session_acquire` dispatch
        /// to bound session acquisition by `SessionOptions::acquisition_timeout`
        /// without adding a schedule-to-start override to the public
        /// `execute_activity` surface. `None` for every ordinary activity
        /// dispatch, which continues to use the activity's registered
        /// `default_schedule_to_start`.
        schedule_to_start_override: Option<std::time::Duration>,
        /// Write the result through the `PayloadStore` (issue #1986).
        ///
        /// When `true`, the worker records a `StoredResult` reference, not
        /// the value. Only a fan-out with `write_results` sets it.
        result_writer: bool,
        /// The worker sends the result back through this channel.
        result_tx: oneshot::Sender<Result<Value, String>>,
    },
    /// Park while an already-scheduled activity is still running.
    WaitForActivity {
        /// The existing activity execution ID from history.
        activity_id: ActivityExecId,
        /// The parked coroutine waits on this channel. The open channel tells
        /// the executor that the cycle is suspended (issue #1797). The worker
        /// then re-parks durably.
        result_tx: oneshot::Sender<Result<Value, String>>,
    },
    /// Start a durable timer.
    StartTimer {
        /// The unique ID of the timer.
        timer_id: TimerId,
        /// The duration to wait before firing the timer, in seconds.
        duration_secs: u64,
        /// Fires when the timer completes.
        result_tx: oneshot::Sender<()>,
    },
    /// Start a child workflow execution.
    StartChildWorkflow {
        /// The unique execution ID of the child workflow.
        child_id: ExecutionId,
        /// The name of the workflow to execute.
        workflow_name: String,
        /// The input payload for the child workflow.
        input: Value,
        /// The worker sends the terminal child result back through this channel.
        result_tx: oneshot::Sender<Result<Value, String>>,
    },
    /// Record an opaque marker (used by version gates, side-effect-free notes).
    RecordMarker {
        /// The name of the marker.
        name: String,
        /// Optional details or payload associated with the marker.
        details: Value,
    },
    /// Record a deterministic side-effect value (issue #384).
    ///
    /// Emitted by the `WorkflowContext` deterministic primitives — `system_now()`,
    /// `new_uuid()`, `random_*()`, and `side_effect()` — when running live (past
    /// end of history). The worker persists this as a
    /// [`WorkflowEvent::SideEffectRecorded`] so subsequent replays return the
    /// recorded value. Like [`Self::RecordMarker`] it is a bookkeeping command:
    /// it carries no result channel and never drives a suspension.
    RecordSideEffect {
        /// Which built-in helper produced the value.
        kind: crate::event::SideEffectKind,
        /// Author-supplied dedup key for `side_effect()`; `None` for built-ins.
        name: Option<String>,
        /// The recorded JSON value.
        value: Value,
    },
    /// Schedule an activity that completes externally via a task token.
    ScheduleExternalActivity {
        /// The unique execution ID of the activity.
        activity_id: ActivityExecId,
        /// The opaque task token the external system uses to deliver a result.
        token: ExternalActivityToken,
        /// The name of the activity to execute.
        name: String,
        /// The input payload for the activity.
        input: Value,
        /// The queue to schedule the activity on.
        queue: String,
        /// Maximum seconds before the activity times out.
        schedule_to_close_secs: u64,
        /// The worker sends the result through this channel if it arrives in
        /// the same execution cycle. That is rare. Normally the channel drops,
        /// and the workflow runs again when the external completion arrives.
        result_tx: oneshot::Sender<Result<Value, String>>,
    },
    /// Suspend until a named signal is delivered.
    WaitForSignal {
        /// The name of the signal to wait for.
        signal_name: String,
        /// The worker sends the signal payload back through this channel.
        result_tx: oneshot::Sender<Value>,
    },
    /// The workflow function returned `Ok(output)`.
    Complete {
        /// The final output payload of the workflow.
        output: Value,
    },
    /// The workflow function returned `Err(error)`.
    Fail {
        /// The string representation of the error that caused the failure.
        error: String,
    },
    /// Atomically end the current execution and start a fresh one with the
    /// same `WorkflowId` (logical identity) but a new `ExecutionId` and a
    /// fresh event history.
    ///
    /// The future that [`WorkflowContext::continue_as_new`] returns never
    /// resolves. The worker drains this command after the executor suspends
    /// the cycle. It treats the command as terminal, even if the workflow
    /// function later returns.
    ContinueAsNew {
        /// Input passed to the next iteration of the workflow.
        input: Value,
        /// Registered workflow type the successor runs as (issue #803).
        /// `None` = same type as the predecessor (today's behavior).
        new_workflow_type: Option<String>,
    },
    /// Run a local activity inline on the workflow worker (never enqueued).
    ///
    /// The worker runs the named handler directly in the workflow dispatch
    /// loop. It records `LocalActivityScheduled` in `harvest_events`, then one
    /// `LocalActivityFailed` per failed retry attempt. It ends with
    /// `LocalActivityCompleted` or a terminal `LocalActivityFailed`. No row is
    /// ever written to `harvest_task_queue`.
    RunLocalActivity {
        /// The unique execution ID for this local activity invocation.
        activity_id: ActivityExecId,
        /// The name of the registered activity handler (looked up by the worker).
        name: String,
        /// JSON input for the handler.
        input: Value,
        /// Optional per-attempt start-to-close timeout as a full
        /// [`std::time::Duration`] (issue #620). `None` defers to the worker's
        /// `max_local_activity_start_to_close` cap. The type is a `Duration`,
        /// not seconds or milliseconds, so no sub-millisecond floor is truncated.
        /// The worker builds the per-attempt timeout as
        /// `start_to_close.min(cap)` and feeds it straight to
        /// `tokio::time::timeout`.
        start_to_close: Option<std::time::Duration>,
        /// Optional retry policy. `None` = no retries (fail immediately).
        retry_policy: Option<crate::policy::RetryPolicy>,
        /// The worker sends the final result (success or exhausted retries) here.
        result_tx: oneshot::Sender<Result<Value, String>>,
        /// `true` when the `LocalActivityScheduled` event is already in history
        /// (worker crashed after appending it but before recording a terminal
        /// event). The worker must **not** append a second scheduled event.
        already_scheduled: bool,
        /// Number of `LocalActivityFailed` events already recorded in history.
        /// The worker starts its retry loop from `failed_attempts + 1`.
        /// When `failed_attempts >= max_attempts`, the worker returns `last_error`
        /// immediately without executing the handler.
        failed_attempts: u32,
        /// Error from the last recorded `LocalActivityFailed`, used when
        /// `failed_attempts >= max_attempts` to return the correct error.
        last_error: Option<String>,
    },
    /// Record a terminal result for an admitted update.
    ///
    /// [`WorkflowContext::execute_admitted_update`] pushes this in live mode.
    /// The worker then appends `UpdateCompleted` or `UpdateFailed` to the
    /// event history before it persists any other side effect of the cycle.
    RecordUpdateResult {
        /// The update whose result is being recorded.
        update_id: crate::types::UpdateId,
        /// `Ok(value)` on success; `Err(reason)` when the handler returned an error.
        result: Result<Value, String>,
    },
    /// Merge-patch the workflow execution's `search_attrs` column.
    ///
    /// `Some(value)` entries overwrite the keyed attribute; `None` entries
    /// remove the key entirely. Keys absent from the patch are left untouched.
    /// This command is suppressed during replay so the DB write is idempotent
    /// across worker restarts.
    UpsertSearchAttributes {
        /// Per-key merge patch: `Some(v)` → set/overwrite, `None` → remove.
        patch: std::collections::HashMap<String, Option<Value>>,
    },
    /// Overwrite the `current_details` column on the execution row (issue #473).
    ///
    /// Emitted by [`WorkflowContext::set_current_details`] during live execution.
    /// Suppressed during replay so the DB write is idempotent across worker
    /// restarts. Last-write-wins: the worker takes the **last** `SetCurrentDetails`
    /// command from the drained list and persists only that value.
    /// No `WorkflowEvent` is appended — zero footprint in `harvest_events`.
    ///
    /// `explicit_clear` (issue #593) comes from the **caller's raw,
    /// pre-truncation** input. It is `true` only when the workflow author
    /// called `set_current_details("")`. It is *not* derived from
    /// `value.is_empty()`. A non-empty input can truncate to an empty string
    /// when `current_details_cap` is `0`, or smaller than the first UTF-8
    /// character of the input. That is a capacity artifact, not a clear the
    /// author intended, and it must not silently erase an existing breadcrumb.
    SetCurrentDetails {
        /// The human-readable status string, already capped by the context.
        value: String,
        /// `true` iff the author's original (pre-cap) input was the empty
        /// string -- the only condition that should clear the column.
        explicit_clear: bool,
    },
    /// Publish an ephemeral, ordered progress chunk (issue #791).
    ///
    /// Emitted by [`WorkflowContext::publish_progress`] during live execution
    /// (suppressed during replay). Pure **bookkeeping**: it carries no result
    /// channel, never drives a suspension shape, and — unlike every other
    /// command — appends **nothing** to `harvest_events`. The worker fires a
    /// best-effort `pg_notify` per chunk on the per-execution progress
    /// channel, so any live SSE subscriber receives it. Chunks are never
    /// recorded or replayed, so their content MAY be non-deterministic.
    PublishProgress {
        /// Monotonic, epoch-prefixed sequence number (see
        /// [`encode_progress_seq`]). Strictly increasing over the execution's
        /// lifetime so a reconnecting subscriber can detect gaps.
        seq: u64,
        /// The chunk payload (already serialized to JSON and size-capped; an
        /// oversize chunk is a `{"_harvest_progress_truncated": true, ..}`
        /// marker).
        chunk: Value,
    },
    /// Store one durable output-stream chunk (issue #1974).
    ///
    /// Emitted by [`WorkflowContext::publish_durable_progress`] during live
    /// execution only. Bookkeeping: no result channel, no suspension shape and
    /// no `harvest_events` row. The worker writes it to
    /// `harvest_stream_chunks` in the persist transaction.
    PublishDurableProgress {
        /// The 0-based call ordinal. A re-drive gets the same offset again,
        /// so the store keeps the first copy.
        offset: u64,
        /// The chunk, already size-capped like a best-effort chunk.
        chunk: Value,
    },
    /// Persist one author-emitted log line to the durable per-execution log
    /// store (issue #790).
    ///
    /// [`WorkflowLogger`] emits this during live execution only, and only when
    /// a [`WorkflowLogPolicy`] is configured. Replay suppresses it, exactly
    /// like the `tracing` sink it accompanies. The sink is opt-in, so with it
    /// disabled this command is never pushed.
    ///
    /// Pure **bookkeeping**: no result channel, never drives a suspension
    /// shape, and appends **nothing** to `harvest_events`. The worker writes it
    /// to the separate `harvest_workflow_logs` table at persist time.
    ///
    /// Logs are **observational only**: they carry no determinism guarantee and
    /// must never be read back into workflow logic.
    RecordLog {
        /// Deterministic logical-position identity (see
        /// [`encode_progress_seq`]). It is also the total emission order and
        /// the exactly-once dedup key. A re-driven position mints the same
        /// `seq` again, and the durable INSERT resolves it with
        /// `ON CONFLICT DO NOTHING`.
        seq: u64,
        /// Severity, as emitted through the `ctx.log_*` entry point.
        level: WorkflowLogLevel,
        /// The author's message, already truncated to the policy's per-line
        /// byte cap on a UTF-8 character boundary.
        message: String,
    },
    /// Spawn a child workflow in detached mode and return its `ExecutionId`
    /// immediately without suspending the parent.
    ///
    /// The worker resolves this command by:
    /// 1. Inserting a new execution row for the child with the recorded
    ///    `parent_close_policy` column set.
    /// 2. Enqueueing the child's first workflow task.
    /// 3. Appending `ChildWorkflowSpawnedDetached` to the **parent's** event
    ///    history so replay can return the same `child_id`.
    ///
    /// Unlike `StartChildWorkflow`, there is no `result_tx` channel — the
    /// parent never suspends waiting for the child's terminal result.
    SpawnDetachedChildWorkflow {
        /// The execution ID of the child. Generated by the context, recorded in
        /// `ChildWorkflowSpawnedDetached`, and returned to the caller.
        child_id: ExecutionId,
        /// Name of the child workflow handler.
        workflow_name: String,
        /// JSON input for the child.
        input: Value,
        /// Policy applied to this child when the parent reaches a terminal state.
        parent_close_policy: crate::types::ParentClosePolicy,
    },

    /// Deliver a named signal to another running workflow by execution ID.
    ///
    /// The worker resolves this command by:
    /// 1. Appending `ExternalSignalRequested` to the caller's history (unless
    ///    `already_requested == true`, which indicates a crash-recovery cycle).
    /// 2. Inserting a row in `harvest_signals` (same-shard) or writing to the
    ///    outbox table (cross-shard).
    /// 3. Appending `ExternalSignalDelivered` or `ExternalSignalFailed { reason_code }`.
    /// 4. Sending the outcome through `result_tx`.
    SignalExternalWorkflow {
        /// Correlation ID shared across all three history events.
        signal_id: ExternalSignalId,
        /// Target workflow execution to signal — either a specific
        /// [`ExecutionId`] or a `(workflow_name, workflow_id)` business key
        /// resolved to the current run at delivery time (issue #751).
        target: ExternalTarget,
        /// Signal channel name on the receiver.
        signal_name: String,
        /// JSON payload to deliver.
        payload: Value,
        /// Outcome channel: `Ok(())` on delivery, `Err(reason_code)` on failure.
        result_tx: oneshot::Sender<Result<(), String>>,
        /// When `true`, `ExternalSignalRequested` is already in history and must
        /// not be appended again (crash-recovery path).
        already_requested: bool,
        /// Optional exactly-once delivery key, persisted in the
        /// `ExternalSignalRequested` event to dedup the target's signal insert.
        idempotency_key: Option<String>,
    },
    /// Request cancellation of a sibling workflow execution (issue #492).
    RequestCancelExternalWorkflow {
        /// Correlation ID shared across all three history events.
        cancel_id: ExternalCancelId,
        /// Target workflow execution to cancel — either a specific
        /// [`ExecutionId`] or a `(workflow_name, workflow_id)` business key
        /// resolved to the current run at delivery time (issue #751).
        target: ExternalTarget,
        /// Outcome channel: `Ok(())` on delivery (including already-terminal),
        /// `Err(reason_code)` on failure (target unknown after grace window).
        result_tx: oneshot::Sender<Result<(), String>>,
        /// When `true`, `ExternalCancelRequested` is already in history and must
        /// not be appended again (crash-recovery path).
        already_requested: bool,
    },
    /// Durably await the terminal outcome of a sibling workflow execution
    /// (issue #757).
    ///
    /// Observe-only — never affects the target's lifecycle. The command suspends
    /// the caller; the worker appends `ExternalAwaitRequested` (and, when the
    /// target is already terminal and same-shard, the terminal outcome inline).
    /// The resolved value/error is carried in the appended
    /// `ExternalAwaitResolved`/`ExternalAwaitFailed` event, not the channel — on
    /// the resumed drive `match_external_await` returns the recorded outcome.
    AwaitExternalWorkflow {
        /// Correlation ID shared across all three history events.
        await_id: ExternalAwaitId,
        /// Target workflow execution to await.
        target: ExecutionId,
        /// Outcome channel used only as a suspension signal (the value is
        /// recovered from the appended terminal event, not this channel).
        result_tx: oneshot::Sender<Result<(), String>>,
        /// When `true`, `ExternalAwaitRequested` is already in history and must
        /// not be appended again (crash-recovery / re-park path).
        already_requested: bool,
    },
    /// Durably cancel the losing branches of a resolved `ctx.race()` (issue #600).
    ///
    /// Pushed once per race, in the same drained batch as the race's winner
    /// marker (`RecordMarker { name: "race_winner:{seq}", .. }"`). Bookkeeping:
    /// carries no result channel and never drives a suspension shape by
    /// itself — every suspension/terminal persist path treats it as
    /// bookkeeping alongside `RecordMarker`/`RecordSideEffect`/etc.
    ///
    /// The worker resolves it in the *same* transaction that persists the
    /// winner marker, so a crash between the two can never leak a row:
    /// - `activities`: it moves each still-open task row to `CANCELLED` in one
    ///   step. It appends a synthetic `ActivityFailed { error: "lost race to a
    ///   sibling branch", .. }` for it, with no new `WorkflowEvent` variant.
    ///   So every future replay resolves that branch to a terminal instead of
    ///   looping forever on `ActivityInProgress`. It leaves alone an activity
    ///   that is already terminal because a real completion raced the cancel.
    /// - `children`: it cancels through `cancel_workflow_execution_collect`
    ///   (issue #492). That primitive appends the terminal event to the
    ///   parent's history and is idempotent against an already-terminal child.
    /// - `timers`: it deletes the still-pending `harvest_timers` row.
    ///
    /// A cancellation scope (issue #1984) pushes the same command for its
    /// members. `reason` selects the text of the synthetic terminals.
    CancelRaceLosers {
        /// Why the operations are cancelled.
        reason: LoserCancelReason,
        /// Activity execution IDs of losing activity branches still open
        /// (`PENDING`/`RUNNING`) at race-resolution time.
        activities: Vec<ActivityExecId>,
        /// Execution IDs of losing child-workflow branches to cancel.
        children: Vec<ExecutionId>,
        /// Timer IDs of losing timer branches to remove from `harvest_timers`.
        timers: Vec<TimerId>,
    },

    /// Arm (or re-arm) an author-controlled durable timer (issue #768).
    ///
    /// Bookkeeping command — carries no result channel and never drives a
    /// suspension shape.
    ///
    /// Two roles, distinguished by `for_await`:
    ///
    /// - `for_await = false` (a **fresh arm**): pushed by
    ///   [`WorkflowContext::start_timer`] and the re-arm half of
    ///   `TimerHandle::reset`. The worker records a [`WorkflowEvent::TimerStarted`]
    ///   at this command's position, for positional replay of the arm. It does
    ///   **not** insert a `harvest_timers` row. A cancellable timer becomes
    ///   fire-eligible only when it is *awaited*. So an armed timer that is not
    ///   awaited never fires while the workflow waits on something else.
    /// - `for_await = true` (a **re-arm for firing**): pushed by
    ///   `await_timer_fire` when the workflow suspends on the timer's outcome.
    ///   The worker upserts the `harvest_timers` row
    ///   (`fires_at = db_clock_now + duration_secs`). It records **no** event,
    ///   because the fresh arm already recorded `TimerStarted`. It reschedules
    ///   the parked workflow task to the armed `fires_at`. This is the only path
    ///   that makes a cancellable timer fire-eligible. So its deadline starts
    ///   when it is awaited.
    ArmTimer {
        /// Stable id of the timer being armed.
        timer_id: TimerId,
        /// Duration in seconds from arm time until the timer fires.
        duration_secs: u64,
        /// `true` when `await_timer_fire` pushes it: insert the durable row so
        /// the timer fires, and emit no event. `false` for a fresh
        /// `start_timer`/`reset` arm: emit `TimerStarted`, and insert no row.
        for_await: bool,
    },

    /// Cancel an author-controlled durable timer (issue #768).
    ///
    /// Bookkeeping command. Pushed by [`WorkflowContext::cancel_timer`],
    /// `TimerHandle::cancel`, and the cancel half of `TimerHandle::reset`. The
    /// worker deletes the pending `harvest_timers` row (via
    /// [`crate::queue::delete_pending_timer`], which filters `fired = false` so a
    /// fire that already committed is left intact) and appends a
    /// [`WorkflowEvent::TimerCancelled`]. Because the row is deleted before it can
    /// be selected as due, no `TimerFired` is ever produced for a cancelled timer.
    CancelTimer {
        /// Stable id of the timer being cancelled.
        timer_id: TimerId,
    },

    /// Acquire a durable mutex, suspending the workflow until it holds the lock
    /// (issue #691).
    ///
    /// A SOLO suspension command mirroring [`WaitForSignal`](Self::WaitForSignal):
    /// pushed by [`MutexHandle::acquire`] on the first live call (or a re-park).
    /// The `result_tx` is only a suspension signal. The resumed drive recovers
    /// the granted `lock_seq` from the appended [`WorkflowEvent::MutexGranted`]
    /// event, never from this channel. Its batch MUST NOT contain any
    /// activity, timer, child or signal command. The `MutexGranted` anchor then
    /// lands at a clean resume cursor. The positional replay matcher needs no
    /// change to its forward-scan skip list. The worker park wiring lands in a
    /// later milestone.
    AcquireMutex {
        /// The lock key to acquire.
        key: String,
        /// Suspension-signal channel (the granted `lock_seq` is recovered from
        /// the `MutexGranted` event, not this channel).
        result_tx: oneshot::Sender<i64>,
    },

    /// Release a durable mutex the workflow holds (issue #691).
    ///
    /// EVENT-LESS bookkeeping (mirrors
    /// [`SetCurrentDetails`](Self::SetCurrentDetails)): pushed by the
    /// [`MutexGuard`]'s `Drop` / `release`. `lock_seq` is the fencing token from
    /// the grant. The worker's release matches `(holder_exec_id, lock_seq)`.
    /// So the release of a stale holder, reclaimed and then resumed, is a
    /// harmless 0-row no-op. The worker release wiring lands in a later
    /// milestone.
    ReleaseMutex {
        /// The lock key to release.
        key: String,
        /// The fencing token minted for this grant.
        lock_seq: i64,
    },
}

impl WorkflowCommand {
    /// Returns `true` when a parked Harvest future still waits on this
    /// command's result channel (issue #1797).
    ///
    /// The worker sends results only after the cycle drains, so an open
    /// channel means the handler is parked here. The match is exhaustive on
    /// purpose: a new variant must decide whether it parks.
    pub(crate) fn awaits_result(&self) -> bool {
        match self {
            Self::ScheduleActivity { result_tx, .. }
            | Self::WaitForActivity { result_tx, .. }
            | Self::StartChildWorkflow { result_tx, .. }
            | Self::ScheduleExternalActivity { result_tx, .. }
            | Self::RunLocalActivity { result_tx, .. } => !result_tx.is_closed(),
            Self::StartTimer { result_tx, .. } => !result_tx.is_closed(),
            Self::WaitForSignal { result_tx, .. } => !result_tx.is_closed(),
            Self::SignalExternalWorkflow { result_tx, .. }
            | Self::RequestCancelExternalWorkflow { result_tx, .. }
            | Self::AwaitExternalWorkflow { result_tx, .. } => !result_tx.is_closed(),
            Self::AcquireMutex { result_tx, .. } => !result_tx.is_closed(),
            Self::RecordMarker { .. }
            | Self::RecordSideEffect { .. }
            | Self::Complete { .. }
            | Self::Fail { .. }
            | Self::ContinueAsNew { .. }
            | Self::RecordUpdateResult { .. }
            | Self::UpsertSearchAttributes { .. }
            | Self::SetCurrentDetails { .. }
            | Self::PublishProgress { .. }
            | Self::PublishDurableProgress { .. }
            | Self::RecordLog { .. }
            | Self::SpawnDetachedChildWorkflow { .. }
            | Self::CancelRaceLosers { .. }
            | Self::ArmTimer { .. }
            | Self::CancelTimer { .. }
            | Self::ReleaseMutex { .. } => false,
        }
    }

    /// Returns `true` for a command that parks no wait in a suspension batch.
    ///
    /// Each one records a fact, arms or cancels a timer, spawns a detached
    /// child, releases a mutex or tears down a race loser. The shared
    /// pre-suspension steps of the worker persist it on every path. So every
    /// suspension-shape predicate of the worker skips it.
    ///
    /// The SQLite runtime skips the same set, so its solo rule calls this
    /// method too. It is public for that crate only, and hidden from the docs.
    ///
    /// The match is exhaustive on purpose: a new variant must decide whether
    /// it is bookkeeping.
    #[doc(hidden)]
    #[must_use]
    pub const fn is_batch_bookkeeping(&self) -> bool {
        match self {
            Self::RecordMarker { .. }
            | Self::RecordSideEffect { .. }
            | Self::RecordUpdateResult { .. }
            | Self::UpsertSearchAttributes { .. }
            | Self::SetCurrentDetails { .. }
            | Self::PublishProgress { .. }
            | Self::PublishDurableProgress { .. }
            | Self::RecordLog { .. }
            | Self::SpawnDetachedChildWorkflow { .. }
            | Self::CancelRaceLosers { .. }
            | Self::ArmTimer { .. }
            | Self::CancelTimer { .. }
            | Self::ReleaseMutex { .. } => true,
            Self::ScheduleActivity { .. }
            | Self::WaitForActivity { .. }
            | Self::StartTimer { .. }
            | Self::StartChildWorkflow { .. }
            | Self::ScheduleExternalActivity { .. }
            | Self::WaitForSignal { .. }
            | Self::Complete { .. }
            | Self::Fail { .. }
            | Self::ContinueAsNew { .. }
            | Self::RunLocalActivity { .. }
            | Self::SignalExternalWorkflow { .. }
            | Self::RequestCancelExternalWorkflow { .. }
            | Self::AwaitExternalWorkflow { .. }
            | Self::AcquireMutex { .. } => false,
        }
    }
}

// Manual Debug because oneshot::Sender is not Debug.
impl std::fmt::Debug for WorkflowCommand {
    #[allow(clippy::too_many_lines)]
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::ScheduleActivity {
                activity_id,
                name,
                queue,
                ..
            } => f
                .debug_struct("ScheduleActivity")
                .field("activity_id", activity_id)
                .field("name", name)
                .field("queue", queue)
                .finish_non_exhaustive(),
            Self::WaitForActivity { activity_id, .. } => f
                .debug_struct("WaitForActivity")
                .field("activity_id", activity_id)
                .finish_non_exhaustive(),
            Self::StartTimer {
                timer_id,
                duration_secs,
                ..
            } => f
                .debug_struct("StartTimer")
                .field("timer_id", timer_id)
                .field("duration_secs", duration_secs)
                .finish_non_exhaustive(),
            Self::StartChildWorkflow {
                child_id,
                workflow_name,
                ..
            } => f
                .debug_struct("StartChildWorkflow")
                .field("child_id", child_id)
                .field("workflow_name", workflow_name)
                .finish_non_exhaustive(),
            Self::RecordMarker { name, details } => f
                .debug_struct("RecordMarker")
                .field("name", name)
                .field("details", details)
                .finish(),
            Self::RecordSideEffect { kind, name, value } => f
                .debug_struct("RecordSideEffect")
                .field("kind", kind)
                .field("name", name)
                .field("value", value)
                .finish(),
            Self::ScheduleExternalActivity {
                activity_id,
                token,
                name,
                queue,
                schedule_to_close_secs,
                ..
            } => f
                .debug_struct("ScheduleExternalActivity")
                .field("activity_id", activity_id)
                .field("token", token)
                .field("name", name)
                .field("queue", queue)
                .field("schedule_to_close_secs", schedule_to_close_secs)
                .finish_non_exhaustive(),
            Self::WaitForSignal { signal_name, .. } => f
                .debug_struct("WaitForSignal")
                .field("signal_name", signal_name)
                .finish_non_exhaustive(),
            Self::Complete { output } => {
                f.debug_struct("Complete").field("output", output).finish()
            }
            Self::Fail { error } => f.debug_struct("Fail").field("error", error).finish(),
            Self::ContinueAsNew {
                input,
                new_workflow_type,
            } => f
                .debug_struct("ContinueAsNew")
                .field("input", input)
                .field("new_workflow_type", new_workflow_type)
                .finish(),
            Self::RunLocalActivity {
                activity_id,
                name,
                start_to_close,
                ..
            } => f
                .debug_struct("RunLocalActivity")
                .field("activity_id", activity_id)
                .field("name", name)
                .field("start_to_close", start_to_close)
                .finish_non_exhaustive(),
            Self::UpsertSearchAttributes { patch } => f
                .debug_struct("UpsertSearchAttributes")
                .field("keys", &patch.keys())
                .finish(),
            Self::SetCurrentDetails {
                value,
                explicit_clear,
            } => f
                .debug_struct("SetCurrentDetails")
                .field("value", value)
                .field("explicit_clear", explicit_clear)
                .finish(),
            Self::PublishProgress { seq, chunk } => f
                .debug_struct("PublishProgress")
                .field("seq", seq)
                .field("chunk", chunk)
                .finish(),
            Self::PublishDurableProgress { offset, chunk } => f
                .debug_struct("PublishDurableProgress")
                .field("offset", offset)
                .field("chunk", chunk)
                .finish(),
            Self::RecordLog {
                seq,
                level,
                message,
            } => f
                .debug_struct("RecordLog")
                .field("seq", seq)
                .field("level", level)
                .field("message", message)
                .finish(),
            Self::RecordUpdateResult { update_id, result } => f
                .debug_struct("RecordUpdateResult")
                .field("update_id", update_id)
                .field(
                    "result",
                    &result.as_ref().map(|_| "<output>").map_err(String::as_str),
                )
                .finish(),
            Self::SignalExternalWorkflow {
                signal_id,
                target,
                signal_name,
                already_requested,
                ..
            } => f
                .debug_struct("SignalExternalWorkflow")
                .field("signal_id", signal_id)
                .field("target", target)
                .field("signal_name", signal_name)
                .field("already_requested", already_requested)
                .finish_non_exhaustive(),
            Self::RequestCancelExternalWorkflow {
                cancel_id,
                target,
                already_requested,
                ..
            } => f
                .debug_struct("RequestCancelExternalWorkflow")
                .field("cancel_id", cancel_id)
                .field("target", target)
                .field("already_requested", already_requested)
                .finish_non_exhaustive(),
            Self::AwaitExternalWorkflow {
                await_id,
                target,
                already_requested,
                ..
            } => f
                .debug_struct("AwaitExternalWorkflow")
                .field("await_id", await_id)
                .field("target", target)
                .field("already_requested", already_requested)
                .finish_non_exhaustive(),
            Self::CancelRaceLosers {
                reason,
                activities,
                children,
                timers,
            } => f
                .debug_struct("CancelRaceLosers")
                .field("reason", reason)
                .field("activities", activities)
                .field("children", children)
                .field("timers", timers)
                .finish(),
            Self::SpawnDetachedChildWorkflow {
                child_id,
                workflow_name,
                parent_close_policy,
                ..
            } => f
                .debug_struct("SpawnDetachedChildWorkflow")
                .field("child_id", child_id)
                .field("workflow_name", workflow_name)
                .field("parent_close_policy", parent_close_policy)
                .finish_non_exhaustive(),
            Self::ArmTimer {
                timer_id,
                duration_secs,
                for_await,
            } => f
                .debug_struct("ArmTimer")
                .field("timer_id", timer_id)
                .field("duration_secs", duration_secs)
                .field("for_await", for_await)
                .finish(),
            Self::CancelTimer { timer_id } => f
                .debug_struct("CancelTimer")
                .field("timer_id", timer_id)
                .finish(),
            Self::AcquireMutex { key, .. } => f
                .debug_struct("AcquireMutex")
                .field("key", key)
                .finish_non_exhaustive(),
            Self::ReleaseMutex { key, lock_seq } => f
                .debug_struct("ReleaseMutex")
                .field("key", key)
                .field("lock_seq", lock_seq)
                .finish(),
        }
    }
}
