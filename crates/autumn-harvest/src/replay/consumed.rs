//! Consumed sets, lifecycle filters and the stashes of crossed events.

use serde_json::Value;

use super::HistoryMatcher;
use super::external_stash::{
    StashedAwaitTerminal, StashedCancelTerminal, StashedExternalAwait, StashedExternalCancel,
    StashedExternalSignal, StashedSignalTerminal,
};
use super::scan_set::ConsumedView;
use crate::activity_scan_index::{ActivityScanIndex, ExternalKey, ExternalTerminalIndex};
use crate::event::WorkflowEvent;
use crate::types::{ExecutionId, ExternalAwaitId, ExternalCancelId, ExternalSignalId};

impl HistoryMatcher {
    /// Returns `true` for operator pause/resume lifecycle events (issue #383),
    /// which are transparent no-ops for command-dispatch replay.
    pub(super) const fn is_pause_lifecycle_event(event: &WorkflowEvent) -> bool {
        matches!(
            event,
            WorkflowEvent::WorkflowExecutionPaused { .. }
                | WorkflowEvent::WorkflowExecutionResumed { .. }
        )
    }

    /// Returns `true` for the DLQ redrive reactivation event (issue #510).
    ///
    /// It reopens a `FAILED` run. Together with the `WorkflowFailed` it
    /// supersedes, it is a transparent no-op for command-dispatch replay.
    pub(super) const fn is_redrive_lifecycle_event(event: &WorkflowEvent) -> bool {
        matches!(event, WorkflowEvent::WorkflowRedriven { .. })
    }

    /// Whether command-dispatch replay passes over the event at `index`: a
    /// pause pair, post-terminal bookkeeping, or a record that a redrive
    /// superseded. The fuzz harness skips the superseded records when it
    /// mirrors a history (issue #1835).
    #[cfg(feature = "fuzzing")]
    pub(crate) fn is_transparent(&self, index: usize) -> bool {
        self.transparent_events.contains(&index)
    }

    /// Returns `true` if the event at `index` has already been consumed out-of-order.
    pub(super) fn is_consumed(&self, index: usize) -> bool {
        ConsumedView {
            out_of_order: &self.consumed_out_of_order_events,
            signals: &self.consumed_signal_events,
            transparent: &self.transparent_events,
        }
        .contains(index)
    }

    /// The scan index and the consumed sets, borrowed apart (issue #2338).
    ///
    /// A scan reads the index with a consumed test. A move of the index out
    /// of the matcher would copy it twice and build an empty one, on each
    /// indexed scan. This split borrow costs nothing.
    pub(super) const fn index_and_consumed(
        &mut self,
    ) -> (&mut ActivityScanIndex, ConsumedView<'_>) {
        (
            &mut self.activity_scan_index,
            ConsumedView {
                out_of_order: &self.consumed_out_of_order_events,
                signals: &self.consumed_signal_events,
                transparent: &self.transparent_events,
            },
        )
    }

    /// The external terminal index and the consumed sets, borrowed apart
    /// (issue #2346).
    pub(super) fn external_index_and_consumed(
        &mut self,
    ) -> (&mut ExternalTerminalIndex, ConsumedView<'_>) {
        (
            &mut self.external.index,
            ConsumedView {
                out_of_order: &self.consumed_out_of_order_events,
                signals: &self.consumed_signal_events,
                transparent: &self.transparent_events,
            },
        )
    }

    fn stash_signal(&mut self, cursor: usize, signal_name: String, payload: Value) {
        self.consumed_signal_events.insert(cursor);
        // Carry the source event index so the late-race exemption (issue
        // #476) can follow the exact losing event into the stash.
        self.pending_signals.push(signal_name, payload, cursor);
    }

    fn stash_external_signal_request(
        &mut self,
        cursor: usize,
        signal_id: ExternalSignalId,
        target: crate::types::ExternalTarget,
        signal_name: String,
        payload: Value,
        idempotency_key: Option<String>,
    ) {
        self.external.signals.push_back(StashedExternalSignal {
            signal_id,
            target,
            signal_name,
            payload,
            idempotency_key,
            terminal: None,
        });
        self.external
            .memo
            .new_keys
            .push(ExternalKey::Signal(signal_id));
        self.consumed_signal_events.insert(cursor);
    }

    fn stash_external_signal_terminal(
        &mut self,
        cursor: usize,
        signal_id: ExternalSignalId,
        terminal: StashedSignalTerminal,
    ) {
        if let Some(pending) = self.external.signals.first_mut(signal_id, |_| true) {
            pending.terminal = Some(terminal);
        }
        self.consumed_signal_events.insert(cursor);
    }

    fn stash_external_cancel_request(
        &mut self,
        cursor: usize,
        cancel_id: ExternalCancelId,
        target: crate::types::ExternalTarget,
    ) {
        self.external.cancels.push_back(StashedExternalCancel {
            cancel_id,
            target,
            terminal: None,
        });
        self.external
            .memo
            .new_keys
            .push(ExternalKey::Cancel(cancel_id));
        self.consumed_signal_events.insert(cursor);
    }

    fn stash_external_cancel_terminal(
        &mut self,
        cursor: usize,
        cancel_id: ExternalCancelId,
        terminal: StashedCancelTerminal,
    ) {
        if let Some(pending) = self.external.cancels.first_mut(cancel_id, |_| true) {
            pending.terminal = Some(terminal);
        }
        self.consumed_signal_events.insert(cursor);
    }

    fn stash_external_await_request(
        &mut self,
        cursor: usize,
        await_id: ExternalAwaitId,
        target: ExecutionId,
    ) {
        self.external.awaits.push_back(StashedExternalAwait {
            await_id,
            target,
            terminal: None,
        });
        self.external
            .memo
            .new_keys
            .push(ExternalKey::Await(await_id));
        self.consumed_signal_events.insert(cursor);
    }

    fn stash_external_await_terminal(
        &mut self,
        cursor: usize,
        await_id: ExternalAwaitId,
        terminal: StashedAwaitTerminal,
    ) {
        if let Some(pending) = self.external.awaits.first_mut(await_id, |_| true) {
            pending.terminal = Some(terminal);
        }
        self.consumed_signal_events.insert(cursor);
    }

    /// Stashes a "transparent" external-primitive event at `cursor`, so the
    /// owning primitive's own matcher can find it later.
    ///
    /// The event is a plain
    /// signal or an `ExternalSignal`/`ExternalCancel`/`ExternalAwait` triplet
    /// member. It also marks the event consumed (issue #492, issue #757). Then
    /// the calling scan does not treat it as its own terminal or as an
    /// unconsumed ordering point.
    ///
    /// This only mutates stash/consumed-event state. It does not touch a
    /// cursor or return a value. Callers keep full control of their own
    /// control flow (loop-continue, an early `return`, or a `TimerScanStep`).
    /// They call this only for the subset of the 10 variants below that their
    /// own scan treats as transparent. For example, `match_external_signal`
    /// excludes `ExternalSignalRequested`/`Delivered`/`Failed`, since those are
    /// its own subject there. Panics (via the final `unreachable!`) if the
    /// event at `cursor` is not one of the 10 handled variants. Each call
    /// site's own match arm pattern guarantees that this never happens.
    pub(super) fn stash_transparent_external_event(&mut self, cursor: usize) {
        match &self.events[cursor] {
            WorkflowEvent::SignalReceived {
                signal_name,
                payload,
            } => {
                let signal_name = signal_name.clone();
                let payload = payload.clone();
                self.stash_signal(cursor, signal_name, payload);
            }
            WorkflowEvent::ExternalSignalRequested {
                signal_id,
                target,
                signal_name,
                payload,
                idempotency_key,
            } => {
                self.stash_external_signal_request(
                    cursor,
                    *signal_id,
                    target.clone(),
                    signal_name.clone(),
                    payload.clone(),
                    idempotency_key.clone(),
                );
            }
            WorkflowEvent::ExternalSignalDelivered { signal_id } => {
                self.stash_external_signal_terminal(
                    cursor,
                    *signal_id,
                    StashedSignalTerminal::Delivered,
                );
            }
            WorkflowEvent::ExternalSignalFailed {
                signal_id,
                reason_code,
            } => {
                self.stash_external_signal_terminal(
                    cursor,
                    *signal_id,
                    StashedSignalTerminal::Failed(reason_code.clone()),
                );
            }
            WorkflowEvent::ExternalCancelRequested { cancel_id, target } => {
                self.stash_external_cancel_request(cursor, *cancel_id, target.clone());
            }
            WorkflowEvent::ExternalCancelDelivered { cancel_id } => {
                self.stash_external_cancel_terminal(
                    cursor,
                    *cancel_id,
                    StashedCancelTerminal::Delivered,
                );
            }
            WorkflowEvent::ExternalCancelFailed {
                cancel_id,
                reason_code,
            } => {
                self.stash_external_cancel_terminal(
                    cursor,
                    *cancel_id,
                    StashedCancelTerminal::Failed(reason_code.clone()),
                );
            }
            WorkflowEvent::ExternalAwaitRequested { await_id, target } => {
                self.stash_external_await_request(cursor, *await_id, *target);
            }
            WorkflowEvent::ExternalAwaitResolved { await_id, output } => {
                self.stash_external_await_terminal(
                    cursor,
                    *await_id,
                    StashedAwaitTerminal::Resolved(output.clone()),
                );
            }
            WorkflowEvent::ExternalAwaitFailed {
                await_id,
                reason_code,
                message,
                error_type,
                details,
                non_retryable,
            } => {
                self.stash_external_await_terminal(
                    cursor,
                    *await_id,
                    StashedAwaitTerminal::Failed {
                        reason_code: reason_code.clone(),
                        message: message.clone(),
                        error_type: error_type.clone(),
                        details: details.clone(),
                        non_retryable: *non_retryable,
                    },
                );
            }
            other => unreachable!(
                "stash_transparent_external_event called for a non-transparent event: {other:?}"
            ),
        }
    }

    /// Returns `true` for events transparent to main workflow command replay.
    ///
    /// Update events are transparent to the main workflow replay sequence.
    /// Activity/timer/signal/child-workflow matching skips them, and the
    /// `match_update` / `drain_admitted_updates` APIs consume them.
    /// `WorkflowResetFork` is informational and likewise has no workflow
    /// command counterpart. So are the two fork events of issue #2000.
    pub(super) const fn is_update_event(event: &WorkflowEvent) -> bool {
        matches!(
            event,
            WorkflowEvent::UpdateAdmitted { .. }
                | WorkflowEvent::UpdateCompleted { .. }
                | WorkflowEvent::UpdateFailed { .. }
                | WorkflowEvent::WorkflowResetFork { .. }
                | WorkflowEvent::WorkflowForked { .. }
                | WorkflowEvent::ForkActivityResultOverridden { .. }
        )
    }

    /// Format the `actual` field for a [`HistoryMatch::Diverged`](super::HistoryMatch::Diverged) result.
    ///
    /// When the unexpected event is a `MarkerRecorded`, its name is included.
    /// Then the replayer's `classify_kind` can recognise
    /// `"MarkerRecorded(version:…)"` and return
    /// [`crate::testing::NonDeterminismKind::VersionMarkerMismatch`] instead of
    /// the generic command-level mismatch kind.
    pub(super) fn actual_event_name(event: &WorkflowEvent) -> String {
        match event {
            WorkflowEvent::MarkerRecorded { name, .. } => format!("MarkerRecorded({name})"),
            WorkflowEvent::SideEffectRecorded { kind, name, .. } => name.as_ref().map_or_else(
                || format!("SideEffectRecorded({})", kind.as_str()),
                |n| format!("SideEffectRecorded({}:{n})", kind.as_str()),
            ),
            other => other.type_name().to_string(),
        }
    }
}
