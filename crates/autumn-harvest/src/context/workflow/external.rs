//! Signal, cancel and await of an external workflow.

use crate::context::WorkflowContext;
use crate::context::command::WorkflowCommand;
use crate::error::{HarvestError, HarvestResult, PayloadKind};
use crate::types::{
    ExecutionId, ExternalAwaitId, ExternalCancelId, ExternalSignalId, ExternalTarget,
};
use serde_json::Value;
use tokio::sync::oneshot;

impl WorkflowContext {
    // ── Cross-workflow signal dispatch ────────────────────────────────────

    /// Send a named signal with a typed payload to another running workflow.
    ///
    /// This is the deterministic, replay-safe primitive for saga choreography.
    /// Unlike a management API call from inside an activity, this method
    /// leaves a durable audit trail in `harvest_events`. On replay it returns
    /// the recorded outcome and issues no side effects again.
    ///
    /// # Determinism contract
    ///
    /// - **First live call**: appends `ExternalSignalRequested` to the caller's
    ///   history, attempts delivery, then appends `ExternalSignalDelivered` or
    ///   `ExternalSignalFailed { reason_code }`.
    /// - **Replay**: returns the recorded outcome directly from history.
    /// - **Crash recovery**: if `ExternalSignalRequested` is in history but no
    ///   terminal event follows, the worker re-attempts delivery and appends the
    ///   terminal event.
    ///
    /// # Cross-shard delivery
    ///
    /// When `target.shard()` differs from the caller's shard, the worker uses
    /// the outbox pattern (no cross-shard transaction). Delivery is at-least-once
    /// from the caller's perspective.
    ///
    /// # Errors
    ///
    /// - [`HarvestError::ExternalSignalFailed`] with `reason_code = "target_terminal"`
    ///   if the target workflow is already in a terminal state.
    /// - [`HarvestError::ExternalSignalFailed`] with `reason_code = "target_unknown"`
    ///   if no execution with `target` is found within the grace window.
    /// - [`HarvestError::NonDeterministic`] if the history at this position does
    ///   not match the requested target/signal combination.
    /// - [`HarvestError::Cancelled`] if the result channel is dropped before the
    ///   worker resolves this command.
    /// - [`HarvestError::Serialization`] if `payload` cannot be serialized to JSON.
    ///
    /// # Panics
    ///
    /// Panics if the internal matcher or commands mutex is poisoned.
    pub async fn signal_external_workflow<P: serde::Serialize>(
        &self,
        target: ExecutionId,
        signal_name: &str,
        payload: P,
    ) -> HarvestResult<()> {
        self.signal_external_workflow_with_idempotency(target, signal_name, payload, None)
            .await
    }

    /// Send a named signal to another workflow with an opt-in exactly-once
    /// delivery key.
    ///
    /// When `idempotency_key` is `Some`, `uq_harvest_signals_idem` dedupes the
    /// target's delivery insert. So the cross-shard outbox and any
    /// crash-recovery re-delivery land at most one `SignalReceived` event.
    /// The `ExternalSignalRequested` event persists the key, and replay and
    /// recovery reuse it verbatim. `None` is legacy at-least-once.
    ///
    /// # Errors
    ///
    /// Same as [`signal_external_workflow`](Self::signal_external_workflow).
    ///
    /// # Panics
    ///
    /// Panics if the internal matcher or commands mutex is poisoned.
    pub async fn signal_external_workflow_with_idempotency<P: serde::Serialize>(
        &self,
        target: ExecutionId,
        signal_name: &str,
        payload: P,
        idempotency_key: impl Into<Option<String>>,
    ) -> HarvestResult<()> {
        self.signal_external_target(target.into(), signal_name, payload, idempotency_key.into())
            .await
    }

    /// `workflow_id`-targeted counterpart of
    /// [`signal_external_workflow`](Self::signal_external_workflow) (issue
    /// #751): send a named signal to another workflow addressed by its
    /// `(workflow_name, workflow_id)` business key rather than a specific
    /// `ExecutionId`.
    ///
    /// # Resolution
    ///
    /// The target resolves to the **current run** of `(workflow_name,
    /// workflow_id)` at delivery time — the latest non-terminal execution, or
    /// (if none is running) `HarvestError::ExternalSignalFailed { reason_code:
    /// "not_running" }`. Resolution runs fresh on every delivery attempt, not
    /// only at the first live call. So a target that continues-as-new between
    /// the request and delivery is followed to its successor. Delivery never
    /// goes to, or fails against, the sealed predecessor.
    ///
    /// # Shard resolution (issue #1146)
    ///
    /// Delivery finds the shard that owns `(workflow_name, workflow_id)` by
    /// **observation**, not by prediction. It fans out across every shard the
    /// deployment expects and merges the per-shard answers. The
    /// `external_target_location` module does this. It is `db`-gated, so this
    /// doc does not link it.
    ///
    /// So any placement is addressable by business key. That includes a target
    /// with an explicit shard pin (`ShardPlacement::Shard`/`ShardPlacement::ResidencyKey`,
    /// issue #697), which can live on a shard the routing hash never computes.
    /// It also includes a target left on a shard since drained out of
    /// `writable_shards`. Both previously resolved to the wrong shard and
    /// reported `target_unknown` for a running target.
    ///
    /// A shard that cannot be inspected (no pool configured in this process,
    /// or unreachable) never counts as "the target is not there". The delivery
    /// attempt is retried instead. So a shard outage cannot become a permanent
    /// `target_unknown` in this workflow's history. The cost is one query per
    /// shard per delivery attempt, or two when a shard holds no active run of
    /// the key. A single-shard deployment skips the fan-out and is unchanged.
    ///
    /// One user-visible consequence in a **multi-shard** deployment: a by-id
    /// signal or cancel is never delivered inside the caller's own decision
    /// transaction any more. It is handed to the background outbox, so delivery
    /// completes up to one scanner poll interval later. `ExecutionId`-addressed
    /// delivery and every single-shard deployment keep the inline path.
    ///
    /// # Errors
    ///
    /// - [`HarvestError::ExternalSignalFailed`] with `reason_code =
    ///   "self_signal"` when `(workflow_name, workflow_id)` matches this
    ///   execution's own business key (compared by key, not `ExecutionId`, so
    ///   this still catches self-targeting after a continue-as-new).
    /// - [`HarvestError::ExternalSignalFailed`] with `reason_code =
    ///   "not_running"` when the current run for this business key is already
    ///   terminal.
    /// - [`HarvestError::ExternalSignalFailed`] with `reason_code =
    ///   "target_unknown"` if no run has ever existed for this business key
    ///   within the grace window.
    /// - Same as [`signal_external_workflow`](Self::signal_external_workflow)
    ///   otherwise.
    ///
    /// # Panics
    ///
    /// Panics if the internal matcher or commands mutex is poisoned.
    pub async fn signal_external_workflow_by_id<P: serde::Serialize>(
        &self,
        workflow_name: &str,
        workflow_id: &str,
        signal_name: &str,
        payload: P,
    ) -> HarvestResult<()> {
        self.signal_external_workflow_by_id_with_idempotency(
            workflow_name,
            workflow_id,
            signal_name,
            payload,
            None,
        )
        .await
    }

    /// `workflow_id`-targeted counterpart of
    /// [`signal_external_workflow_with_idempotency`](Self::signal_external_workflow_with_idempotency)
    /// (issue #751). See [`signal_external_workflow_by_id`](Self::signal_external_workflow_by_id)
    /// for the resolution semantics.
    ///
    /// # Errors
    ///
    /// Same as [`signal_external_workflow_by_id`](Self::signal_external_workflow_by_id).
    ///
    /// # Panics
    ///
    /// Panics if the internal matcher or commands mutex is poisoned.
    pub async fn signal_external_workflow_by_id_with_idempotency<P: serde::Serialize>(
        &self,
        workflow_name: &str,
        workflow_id: &str,
        signal_name: &str,
        payload: P,
        idempotency_key: impl Into<Option<String>>,
    ) -> HarvestResult<()> {
        // Self-targeting is always an immediate, deterministic error (same
        // rationale as `request_cancel_external_workflow`'s self-cancel
        // check). This path records no history, so `signal_id` is a stable
        // sentinel (nil UUID), not a fresh v4. Otherwise a workflow that
        // surfaces the error would diverge on replay. Compared by
        // BUSINESS KEY (not `ExecutionId`) so a workflow that has since
        // continued-as-new under the same `(workflow_name, workflow_id)`
        // still recognises the target as itself.
        if workflow_name == self.workflow_type() && workflow_id == self.workflow_id() {
            return Err(HarvestError::ExternalSignalFailed {
                signal_id: ExternalSignalId::from_uuid(uuid::Uuid::nil()),
                target: ExternalTarget::from_workflow_id(workflow_name, workflow_id),
                signal_name: signal_name.to_string(),
                reason_code: "self_signal".to_string(),
            });
        }
        self.signal_external_target(
            ExternalTarget::from_workflow_id(workflow_name, workflow_id),
            signal_name,
            payload,
            idempotency_key.into(),
        )
        .await
    }

    /// Shared implementation for `signal_external_workflow*` and
    /// `signal_external_workflow_by_id*` on a resolved [`ExternalTarget`]
    /// (issue #751).
    async fn signal_external_target<P: serde::Serialize>(
        &self,
        target: ExternalTarget,
        signal_name: &str,
        payload: P,
        idempotency_key: Option<String>,
    ) -> HarvestResult<()> {
        use crate::replay::HistoryMatch;

        self.reject_in_cancellable_scope("ctx.signal_external_workflow")?;
        let history_match = self.match_history(|m| m.match_external_signal(&target, signal_name));

        match history_match {
            HistoryMatch::Matched { .. } => Ok(()),

            HistoryMatch::ExternalSignalFailed {
                signal_id,
                reason_code,
            } => Err(HarvestError::ExternalSignalFailed {
                signal_id,
                target,
                signal_name: signal_name.to_string(),
                reason_code,
            }),

            HistoryMatch::Diverged {
                expected,
                actual,
                event_index,
            } => Err(self.nd_error(
                format!("external signal mismatch: expected {expected}, got {actual}"),
                event_index,
                Some(expected),
                Some(actual),
            )),

            // Crash-recovery: ExternalSignalRequested is already durable. Re-attempt
            // delivery with the recorded payload. So the target receives the same data
            // even if the payload expression changed between the crash and recovery.
            HistoryMatch::ExternalSignalInProgress {
                signal_id,
                payload: recorded_payload,
                idempotency_key: recorded_idempotency_key,
            } => {
                // Reuse the recorded key, not the current argument. Then a code
                // change to the key expression cannot diverge an in-flight
                // delivery that the outbox may resolve.
                self.dispatch_signal_command(
                    target,
                    signal_name,
                    recorded_payload,
                    signal_id,
                    true,
                    recorded_idempotency_key,
                )
                .await
            }

            // First live call: generate a new signal_id and dispatch.
            HistoryMatch::NoMatch => {
                let payload_json = serde_json::to_value(&payload)?;
                self.check_payload_depth(PayloadKind::SignalPayload, None, &payload_json)?;
                self.check_strict_replay_no_match(&format!(
                    "ExternalSignalRequested(target={target}, signal={signal_name})"
                ))?;
                // Issue #1985: a broken promise signal is the sender's bug.
                // Refuse it here, before a request is recorded. The outbox
                // would otherwise report it as a target state, such as
                // `not_running`.
                crate::durable_promise::settlement_idempotency_key(
                    signal_name,
                    &payload_json,
                    idempotency_key.as_deref(),
                )?;
                let observed = serde_json::to_string(&payload_json).map_or(0, |s| s.len() as u64);
                if self.payload_max_signal > 0 && observed > self.payload_max_signal {
                    return Err(HarvestError::PayloadTooLarge {
                        kind: crate::error::PayloadKind::SignalPayload,
                        observed_bytes: observed,
                        cap_bytes: self.payload_max_signal,
                        workflow_type: self.workflow_name.clone(),
                        activity_name: None,
                    });
                }
                self.dispatch_signal_command(
                    target,
                    signal_name,
                    payload_json,
                    ExternalSignalId::new(),
                    false,
                    idempotency_key,
                )
                .await
            }

            HistoryMatch::Failed { .. }
            | HistoryMatch::ActivityInProgress { .. }
            | HistoryMatch::AwaitingExternalCompletion { .. }
            | HistoryMatch::ChildInProgress { .. }
            | HistoryMatch::LocalActivityInProgress { .. }
            | HistoryMatch::TimedOut { .. }
            | HistoryMatch::ExternalCancelInProgress { .. }
            | HistoryMatch::ExternalCancelFailed { .. }
            | HistoryMatch::ExternalAwaitInProgress { .. }
            | HistoryMatch::ExternalAwaitFailed { .. }
            | HistoryMatch::DetachedChildSpawned { .. } => {
                unreachable!(
                    "match_external_signal never returns Failed, ActivityInProgress, \
                     AwaitingExternalCompletion, ChildInProgress, LocalActivityInProgress, \
                     TimedOut, or DetachedChildSpawned"
                )
            }
        }
    }

    /// Push a `SignalExternalWorkflow` command and await its resolution.
    ///
    /// Shared by the crash-recovery (`already_requested = true`) and first-call
    /// (`already_requested = false`) dispatch paths.
    async fn dispatch_signal_command<P: serde::Serialize>(
        &self,
        target: ExternalTarget,
        signal_name: &str,
        payload: P,
        signal_id: ExternalSignalId,
        already_requested: bool,
        idempotency_key: Option<String>,
    ) -> HarvestResult<()> {
        let payload_json = serde_json::to_value(&payload)?;
        let (tx, rx) = oneshot::channel();
        self.push_command(WorkflowCommand::SignalExternalWorkflow {
            signal_id,
            target: target.clone(),
            signal_name: signal_name.to_string(),
            payload: payload_json,
            result_tx: tx,
            already_requested,
            idempotency_key,
        });
        match rx.await {
            Ok(Ok(())) => Ok(()),
            Ok(Err(reason_code)) => Err(HarvestError::ExternalSignalFailed {
                signal_id,
                target,
                signal_name: signal_name.to_string(),
                reason_code,
            }),
            Err(_) => Err(HarvestError::Cancelled(format!(
                "signal '{signal_name}' to {target}: result channel dropped"
            ))),
        }
    }

    /// Request cancellation of a sibling workflow execution (issue #492).
    ///
    /// Deterministic, replay-safe primitive. On the first live call the worker
    /// appends `ExternalCancelRequested`, attempts to cancel the target via
    /// `execution::cancel_workflow_execution`, and appends either
    /// `ExternalCancelDelivered` or `ExternalCancelFailed`. On replay the recorded
    /// outcome is returned immediately without re-contacting the target.
    ///
    /// # Cancel semantics vs signal
    ///
    /// Unlike `signal_external_workflow`, an already-terminal target is a
    /// **no-op success** (`ExternalCancelDelivered`): the goal (target not running)
    /// is already met. Only a target that cannot be found within the grace window
    /// resolves as `ExternalCancelFailed { reason_code: "target_unknown" }`.
    ///
    /// # Self-cancel
    ///
    /// Passing `self.exec_id()` as `target` returns `HarvestError::ExternalCancelFailed`
    /// with `reason_code = "self_cancel"` immediately (deterministic, same every replay).
    ///
    /// # Errors
    ///
    /// - [`HarvestError::ExternalCancelFailed`] with `reason_code = "self_cancel"` when
    ///   `target == self.exec_id()`.
    /// - [`HarvestError::ExternalCancelFailed`] with `reason_code = "target_unknown"`
    ///   if no execution with `target` is found within the grace window.
    /// - [`HarvestError::NonDeterministic`] if the history at this position does not
    ///   match the requested target.
    /// - [`HarvestError::Cancelled`] if the result channel is dropped before the worker
    ///   resolves this command.
    ///
    /// # Panics
    ///
    /// Panics if the internal matcher or commands mutex is poisoned.
    pub async fn request_cancel_external_workflow(&self, target: ExecutionId) -> HarvestResult<()> {
        // Self-cancel is always an immediate deterministic error. This path records
        // no history, so the `cancel_id` is a stable sentinel (nil UUID), not a
        // fresh v4. Otherwise a workflow that surfaces the error (e.g.
        // `e.to_string()` into its output) would diverge on replay.
        if target == self.exec_id {
            return Err(HarvestError::ExternalCancelFailed {
                cancel_id: ExternalCancelId::from_uuid(uuid::Uuid::nil()),
                target: ExternalTarget::ExecutionId(target),
                reason_code: "self_cancel".to_string(),
            });
        }

        self.request_cancel_external_target(target.into()).await
    }

    /// `workflow_id`-targeted counterpart of
    /// [`request_cancel_external_workflow`](Self::request_cancel_external_workflow)
    /// (issue #751): request cancellation of another workflow addressed by
    /// its `(workflow_name, workflow_id)` business key rather than a specific
    /// `ExecutionId`.
    ///
    /// # Resolution
    ///
    /// The target resolves to the **current run** of `(workflow_name,
    /// workflow_id)` at delivery time — the latest non-terminal execution.
    /// Resolution runs fresh on every delivery attempt, not only at the first
    /// live call. So a target that continues-as-new between the request and
    /// delivery is followed to its successor, and *that* run is cancelled.
    /// Delivery never goes to, or reports a spurious success against, the
    /// already-sealed predecessor.
    ///
    /// # Shard resolution (issue #1146)
    ///
    /// Identical to
    /// [`signal_external_workflow_by_id`](Self::signal_external_workflow_by_id).
    /// Delivery fans out across every expected shard to find the owner. It
    /// does not re-derive the placement hash. So an explicitly pinned target
    /// (issue #697) or one on a drained shard is addressable by business key.
    /// A shard that cannot be inspected leads to a retry, not `target_unknown`.
    ///
    /// # Cancel semantics vs signal
    ///
    /// As with [`request_cancel_external_workflow`](Self::request_cancel_external_workflow),
    /// a terminal current run is a **no-op success** (`ExternalCancelDelivered`).
    /// The goal, nothing running under this business key, is already met.
    ///
    /// # Errors
    ///
    /// - [`HarvestError::ExternalCancelFailed`] with `reason_code =
    ///   "self_cancel"` when `(workflow_name, workflow_id)` matches this
    ///   execution's own business key (compared by key, not `ExecutionId`, so
    ///   this still catches self-targeting after a continue-as-new).
    /// - [`HarvestError::ExternalCancelFailed`] with `reason_code =
    ///   "target_unknown"` if no run has ever existed for this business key
    ///   within the grace window.
    /// - [`HarvestError::NonDeterministic`] if the history at this position
    ///   does not match the requested target.
    /// - [`HarvestError::Cancelled`] if the result channel is dropped before
    ///   the worker resolves this command.
    ///
    /// # Panics
    ///
    /// Panics if the internal matcher or commands mutex is poisoned.
    pub async fn request_cancel_external_workflow_by_id(
        &self,
        workflow_name: &str,
        workflow_id: &str,
    ) -> HarvestResult<()> {
        // Self-cancel by business key -- see the identical rationale on
        // `request_cancel_external_workflow`'s `ExecutionId` self-check.
        // Compared by BUSINESS KEY (not `ExecutionId`) so a workflow that has
        // since continued-as-new under the same `(workflow_name,
        // workflow_id)` still recognises the target as itself.
        if workflow_name == self.workflow_type() && workflow_id == self.workflow_id() {
            return Err(HarvestError::ExternalCancelFailed {
                cancel_id: ExternalCancelId::from_uuid(uuid::Uuid::nil()),
                target: ExternalTarget::from_workflow_id(workflow_name, workflow_id),
                reason_code: "self_cancel".to_string(),
            });
        }

        self.request_cancel_external_target(ExternalTarget::from_workflow_id(
            workflow_name,
            workflow_id,
        ))
        .await
    }

    /// Shared implementation for `request_cancel_external_workflow` and
    /// `request_cancel_external_workflow_by_id` on a resolved
    /// [`ExternalTarget`] (issue #751).
    async fn request_cancel_external_target(&self, target: ExternalTarget) -> HarvestResult<()> {
        use crate::replay::HistoryMatch;

        self.reject_in_cancellable_scope("ctx.request_cancel_external_workflow")?;
        let history_match = self.match_history(|m| m.match_external_cancel(&target));

        match history_match {
            HistoryMatch::Matched { .. } => Ok(()),

            HistoryMatch::ExternalCancelFailed {
                cancel_id,
                reason_code,
            } => Err(HarvestError::ExternalCancelFailed {
                cancel_id,
                target,
                reason_code,
            }),

            HistoryMatch::Diverged {
                expected,
                actual,
                event_index,
            } => Err(self.nd_error(
                format!("external cancel mismatch: expected {expected}, got {actual}"),
                event_index,
                Some(expected),
                Some(actual),
            )),

            // Crash-recovery: ExternalCancelRequested is already durable; re-attempt delivery.
            HistoryMatch::ExternalCancelInProgress { cancel_id } => {
                self.dispatch_cancel_command(target, cancel_id, true).await
            }

            // First live call: generate a new cancel_id and dispatch.
            HistoryMatch::NoMatch => {
                self.check_strict_replay_no_match(&format!(
                    "ExternalCancelRequested(target={target})"
                ))?;
                self.dispatch_cancel_command(target, ExternalCancelId::new(), false)
                    .await
            }

            HistoryMatch::Failed { .. }
            | HistoryMatch::ActivityInProgress { .. }
            | HistoryMatch::AwaitingExternalCompletion { .. }
            | HistoryMatch::ChildInProgress { .. }
            | HistoryMatch::LocalActivityInProgress { .. }
            | HistoryMatch::TimedOut { .. }
            | HistoryMatch::DetachedChildSpawned { .. }
            | HistoryMatch::ExternalSignalInProgress { .. }
            | HistoryMatch::ExternalSignalFailed { .. }
            | HistoryMatch::ExternalAwaitInProgress { .. }
            | HistoryMatch::ExternalAwaitFailed { .. } => {
                unreachable!(
                    "match_external_cancel never returns Failed, ActivityInProgress, \
                     AwaitingExternalCompletion, ChildInProgress, LocalActivityInProgress, \
                     TimedOut, DetachedChildSpawned, ExternalSignalInProgress, ExternalSignalFailed, \
                     ExternalAwaitInProgress, or ExternalAwaitFailed"
                )
            }
        }
    }

    /// Push a `RequestCancelExternalWorkflow` command and await its resolution.
    ///
    /// Shared by the crash-recovery (`already_requested = true`) and first-call
    /// (`already_requested = false`) dispatch paths.
    async fn dispatch_cancel_command(
        &self,
        target: ExternalTarget,
        cancel_id: ExternalCancelId,
        already_requested: bool,
    ) -> HarvestResult<()> {
        let (tx, rx) = oneshot::channel();
        self.push_command(WorkflowCommand::RequestCancelExternalWorkflow {
            cancel_id,
            target: target.clone(),
            result_tx: tx,
            already_requested,
        });
        match rx.await {
            Ok(Ok(())) => Ok(()),
            Ok(Err(reason_code)) => Err(HarvestError::ExternalCancelFailed {
                cancel_id,
                target,
                reason_code,
            }),
            Err(_) => Err(HarvestError::Cancelled(format!(
                "cancel of {target}: result channel dropped"
            ))),
        }
    }

    // ── External workflow await (issue #757) ─────────────────────────────────

    /// Durably await the terminal outcome of an arbitrary sibling workflow
    /// execution by `ExecutionId` (issue #757), deserializing its output into
    /// `T`.
    ///
    /// Blocks (durably, via replay) until `target` reaches a terminal state:
    /// - Target `COMPLETED` → resolves with the deserialized output.
    /// - Target `FAILED`/`TIMED_OUT`/`CANCELLED`/`TERMINATED` → returns
    ///   [`HarvestError::WorkflowFailed`] carrying the target's terminal cause
    ///   (a typed, author-branchable value via `err.workflow_error_type()` /
    ///   `err.workflow_details()` / `err.is_workflow_non_retryable()`).
    /// - Target `RUNNING`/`PAUSED` → the caller parks and resolves within one
    ///   outbox poll interval after the target reaches any terminal state.
    ///
    /// Await is **observe-only**: it never establishes parent/child linkage,
    /// never cancels the target, and never triggers any lifecycle effect on it.
    ///
    /// # Errors
    ///
    /// - [`HarvestError::ExternalAwaitFailed`] with `reason_code = "self_await"`
    ///   when `target == self.exec_id()`.
    /// - [`HarvestError::ExternalAwaitFailed`] with `reason_code =
    ///   "target_unknown"` if no execution with `target` is found within the
    ///   grace window.
    /// - [`HarvestError::WorkflowFailed`] when the target reached a
    ///   non-`COMPLETED` terminal state.
    /// - [`HarvestError::Serialization`] if the target's output cannot be
    ///   deserialized into `T`.
    /// - [`HarvestError::NonDeterministic`] if the history at this position does
    ///   not match the requested target.
    ///
    /// # Panics
    ///
    /// Panics if the internal matcher or commands mutex is poisoned.
    pub async fn await_external_workflow<T>(&self, target: ExecutionId) -> HarvestResult<T>
    where
        T: serde::de::DeserializeOwned,
    {
        let output = self.await_external_workflow_value(target).await?;
        serde_json::from_value(output).map_err(HarvestError::from)
    }

    /// Untyped sibling of [`await_external_workflow`](Self::await_external_workflow):
    /// returns the target's raw terminal output as a [`serde_json::Value`] on
    /// success (issue #757).
    ///
    /// # Errors
    ///
    /// See [`await_external_workflow`](Self::await_external_workflow).
    ///
    /// # Panics
    ///
    /// Panics if the internal matcher or commands mutex is poisoned.
    pub async fn await_external_workflow_value(&self, target: ExecutionId) -> HarvestResult<Value> {
        use crate::replay::HistoryMatch;

        // Self-await is always an immediate deterministic error. This path
        // records no history, so the `await_id` is a stable sentinel (nil UUID),
        // not a fresh v4. Otherwise a workflow that surfaces the error into its
        // output would diverge on replay. Self-cancel does the same.
        if target == self.exec_id {
            return Err(HarvestError::ExternalAwaitFailed {
                await_id: ExternalAwaitId::from_uuid(uuid::Uuid::nil()),
                target,
                reason_code: "self_await".to_string(),
            });
        }

        self.reject_in_cancellable_scope("ctx.await_external_workflow")?;
        let history_match = self.match_history(|m| m.match_external_await(target));

        match history_match {
            HistoryMatch::Matched { output } => Ok(output),

            HistoryMatch::ExternalAwaitFailed {
                await_id,
                reason_code,
                message,
                error_type,
                details,
                non_retryable,
            } => Err(Self::build_await_error(
                target,
                await_id,
                reason_code,
                message,
                error_type,
                details,
                non_retryable,
            )),

            HistoryMatch::Diverged {
                expected,
                actual,
                event_index,
            } => Err(self.nd_error(
                format!("external await mismatch: expected {expected}, got {actual}"),
                event_index,
                Some(expected),
                Some(actual),
            )),

            // Crash-recovery / still-pending: ExternalAwaitRequested is already
            // durable; re-dispatch (re-park) with the recorded await_id.
            HistoryMatch::ExternalAwaitInProgress { await_id } => {
                self.dispatch_await_command(target, await_id, true).await
            }

            // First live call: generate a new await_id and dispatch.
            HistoryMatch::NoMatch => {
                self.check_strict_replay_no_match(&format!(
                    "ExternalAwaitRequested(target={target})"
                ))?;
                self.dispatch_await_command(target, ExternalAwaitId::new(), false)
                    .await
            }

            HistoryMatch::Failed { .. }
            | HistoryMatch::ActivityInProgress { .. }
            | HistoryMatch::AwaitingExternalCompletion { .. }
            | HistoryMatch::ChildInProgress { .. }
            | HistoryMatch::LocalActivityInProgress { .. }
            | HistoryMatch::TimedOut { .. }
            | HistoryMatch::DetachedChildSpawned { .. }
            | HistoryMatch::ExternalSignalInProgress { .. }
            | HistoryMatch::ExternalSignalFailed { .. }
            | HistoryMatch::ExternalCancelInProgress { .. }
            | HistoryMatch::ExternalCancelFailed { .. } => {
                unreachable!(
                    "match_external_await never returns Failed, ActivityInProgress, \
                     AwaitingExternalCompletion, ChildInProgress, LocalActivityInProgress, \
                     TimedOut, DetachedChildSpawned, ExternalSignal*, or ExternalCancel*"
                )
            }
        }
    }

    /// Build the caller-facing error for an `ExternalAwaitFailed` history match.
    ///
    /// A **transport** failure (`self_await`/`target_unknown`) surfaces as
    /// [`HarvestError::ExternalAwaitFailed`]. A target in a non-`COMPLETED`
    /// terminal state surfaces as a typed [`HarvestError::WorkflowFailed`]
    /// with the target's own terminal cause. A failed child has the SAME
    /// shape (issue #767).
    fn build_await_error(
        target: ExecutionId,
        await_id: ExternalAwaitId,
        reason_code: String,
        message: Option<String>,
        error_type: Option<String>,
        details: Option<Value>,
        non_retryable: Option<bool>,
    ) -> HarvestError {
        match reason_code.as_str() {
            "self_await" | "target_unknown" => HarvestError::ExternalAwaitFailed {
                await_id,
                target,
                reason_code,
            },
            _ => HarvestError::WorkflowFailed {
                name: format!("external-workflow:{target}"),
                reason: message.unwrap_or_else(|| reason_code.clone()),
                error_type,
                details,
                non_retryable,
            },
        }
    }

    /// Push an `AwaitExternalWorkflow` command and await its resolution.
    ///
    /// Shared by the crash-recovery (`already_requested = true`) and first-call
    /// (`already_requested = false`) dispatch paths. The resumed drive reads
    /// the resolved value from the appended terminal event. This channel is
    /// only a suspension signal, so a dropped channel re-parks and does not error.
    async fn dispatch_await_command(
        &self,
        target: ExecutionId,
        await_id: ExternalAwaitId,
        already_requested: bool,
    ) -> HarvestResult<Value> {
        let (tx, rx) = oneshot::channel();
        self.push_command(WorkflowCommand::AwaitExternalWorkflow {
            await_id,
            target,
            result_tx: tx,
            already_requested,
        });
        // Suspension. The `result_tx` sender stays inside the pushed command
        // until the executor extracts it, so `rx` stays Pending. The executor
        // drops this future at its suspension timeout and re-drives from
        // history. There `match_external_await` recovers the recorded terminal
        // outcome, and this method never reaches `dispatch_await_command`.
        // The appended `ExternalAwaitResolved`/`ExternalAwaitFailed` event
        // carries the value. This channel only carries `Result<(), String>`.
        // So the code past `rx.await` is unreachable in production. Parking
        // forever is a guard: a spuriously-dropped sender re-parks and never
        // resolves with a bogus value.
        let _ = rx.await;
        self.park_forever::<HarvestResult<Value>>().await
    }
}
