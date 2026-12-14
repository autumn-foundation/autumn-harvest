//! External activity, signal, cancel and await matching.

use super::HistoryMatcher;
use super::external_stash::{
    ExternalStash, StashedAwaitTerminal, StashedCancelTerminal, StashedExternalSignal,
    StashedSignalTerminal,
};
use super::matches::HistoryMatch;
use crate::event::WorkflowEvent;
use crate::types::ExecutionId;

impl HistoryMatcher {
    /// Match an `execute_activity_external` command against history.
    ///
    /// Expects `ActivityAwaitingExternal { name }` at the current cursor, then
    /// scans forward for a terminal event (`ActivityCompletedExternally`,
    /// `ActivityFailedExternally`, or `ActivityTimedOut`) with the same
    /// `activity_id`. `ActivityExternalDeadlineExtended` events are skipped.
    /// The scan also crosses a marker, a side effect, a timer event and a
    /// detached spawn. The cursor then rewinds to the first one crossed.
    ///
    /// Returns:
    /// - [`HistoryMatch::Matched`] when the external system completed the activity
    /// - [`HistoryMatch::Failed`] when the external system failed the activity
    /// - [`HistoryMatch::TimedOut`] when the schedule-to-close clock expired
    /// - [`HistoryMatch::AwaitingExternalCompletion`] when scheduled but no terminal yet
    /// - [`HistoryMatch::NoMatch`] when past end of history (first-time scheduling)
    /// - [`HistoryMatch::Diverged`] when history has a different event at this position
    #[allow(clippy::too_many_lines)]
    pub fn match_external_activity(&mut self, activity_name: &str) -> HistoryMatch {
        if !self.prepare_match() {
            return HistoryMatch::NoMatch;
        }

        let WorkflowEvent::ActivityAwaitingExternal {
            activity_id,
            token,
            name: recorded_name,
            ..
        } = &self.events[self.cursor]
        else {
            return HistoryMatch::Diverged {
                expected: format!("ActivityAwaitingExternal({activity_name})"),
                actual: Self::actual_event_name(&self.events[self.cursor]),

                event_index: i32::try_from(self.cursor).ok(),
            };
        };

        if recorded_name != activity_name {
            return HistoryMatch::Diverged {
                expected: format!("ActivityAwaitingExternal({activity_name})"),
                actual: format!("ActivityAwaitingExternal({recorded_name})"),

                event_index: i32::try_from(self.cursor).ok(),
            };
        }

        let activity_id = *activity_id;
        let token = *token;

        // Advance past the ActivityAwaitingExternal event.
        self.cursor += 1;
        let mut scan_cursor = self.cursor;
        let mut first_interleaved_command = None;

        while scan_cursor < self.events.len() {
            if self.is_consumed(scan_cursor) {
                scan_cursor += 1;
                continue;
            }

            match &self.events[scan_cursor] {
                WorkflowEvent::ActivityCompletedExternally {
                    activity_id: id,
                    output,
                    ..
                } if *id == activity_id => {
                    let result = HistoryMatch::Matched {
                        output: output.clone(),
                    };
                    return self.settle_terminal(scan_cursor, first_interleaved_command, result);
                }
                WorkflowEvent::ActivityFailedExternally {
                    activity_id: id,
                    error,
                    ..
                } if *id == activity_id => {
                    let result = HistoryMatch::Failed {
                        error: error.clone(),
                        attempt: 1,
                        error_type: "Error".to_string(),
                        details: None,
                        non_retryable: false,
                    };
                    return self.settle_terminal(scan_cursor, first_interleaved_command, result);
                }
                WorkflowEvent::ActivityTimedOut {
                    activity_id: id,
                    timeout_type,
                } if *id == activity_id => {
                    let result = HistoryMatch::TimedOut {
                        timeout_type: timeout_type.clone(),
                    };
                    return self.settle_terminal(scan_cursor, first_interleaved_command, result);
                }
                // Deadline-extended events are informational; skip them.
                WorkflowEvent::ActivityExternalDeadlineExtended {
                    activity_id: id, ..
                } if *id == activity_id => {
                    scan_cursor += 1;
                }
                // Signals can arrive while an external activity is pending.
                WorkflowEvent::SignalReceived { .. } => {
                    self.stash_transparent_external_event(scan_cursor);
                    scan_cursor += 1;
                }
                // A second ActivityAwaitingExternal for the same activity can
                // appear when a signal wakes a workflow still awaiting external
                // completion. The worker re-runs
                // persist_scheduled_external_activity, but record_external_task
                // is idempotent (ON CONFLICT DO NOTHING). Skip the duplicate.
                //
                // Consume the duplicate too. No other call claims it, and the
                // end-of-cycle drift guard would otherwise report it as a
                // skipped call while the activity is still pending (#1791).
                WorkflowEvent::ActivityAwaitingExternal {
                    activity_id: id, ..
                } if *id == activity_id => {
                    self.consumed_out_of_order_events.insert(scan_cursor);
                    scan_cursor += 1;
                }
                // A bookkeeping command of the same batch, or a sibling timer,
                // can record an event before the result. The scan crosses it,
                // and the cursor rewinds to it, so its own matcher reads it.
                WorkflowEvent::ChildWorkflowSpawnedDetached { .. }
                | WorkflowEvent::MarkerRecorded { .. }
                | WorkflowEvent::SideEffectRecorded { .. }
                | WorkflowEvent::TimerStarted { .. }
                | WorkflowEvent::TimerCancelled { .. }
                | WorkflowEvent::TimerFired { .. } => {
                    first_interleaved_command.get_or_insert(scan_cursor);
                    scan_cursor += 1;
                }
                // Update events are transparent to the external activity scan.
                ev if Self::is_update_event(ev) => {
                    scan_cursor += 1;
                }
                // ExternalSignal event triplets can be interleaved when the
                // workflow sends a concurrent external signal while awaiting
                // external activity completion (e.g. tokio::join! with
                // signal_external_workflow), and ExternalCancel/ExternalAwait
                // triplets are likewise transparent here (issue #492, issue
                // #757). Stash them so their own matchers can find them after
                // the activity resolves, rather than breaking the scan
                // prematurely.
                WorkflowEvent::ExternalSignalRequested { .. }
                | WorkflowEvent::ExternalSignalDelivered { .. }
                | WorkflowEvent::ExternalSignalFailed { .. }
                | WorkflowEvent::ExternalCancelRequested { .. }
                | WorkflowEvent::ExternalCancelDelivered { .. }
                | WorkflowEvent::ExternalCancelFailed { .. }
                | WorkflowEvent::ExternalAwaitRequested { .. }
                | WorkflowEvent::ExternalAwaitResolved { .. }
                | WorkflowEvent::ExternalAwaitFailed { .. } => {
                    self.stash_transparent_external_event(scan_cursor);
                    scan_cursor += 1;
                }
                _ => break,
            }
        }

        // Awaiting event exists in history but no terminal found yet.
        if let Some(command_cursor) = first_interleaved_command {
            self.cursor = command_cursor;
            self.advance_to_next_unconsumed_event();
        }
        HistoryMatch::AwaitingExternalCompletion { activity_id, token }
    }

    /// Match a `signal_external_workflow` command against history.
    ///
    /// Expects `ExternalSignalRequested { target, signal_name }` at the current
    /// cursor, then scans forward for `ExternalSignalDelivered` or
    /// `ExternalSignalFailed` with the same `signal_id`.
    ///
    /// Returns:
    /// - [`HistoryMatch::Matched`] (output = `null`) when the signal was delivered
    /// - [`HistoryMatch::ExternalSignalFailed`] when `ExternalSignalFailed` is found in history
    /// - [`HistoryMatch::ExternalSignalInProgress`] when `ExternalSignalRequested`
    ///   exists but no terminal event yet (crash recovery path)
    /// - [`HistoryMatch::NoMatch`] when past end of history (first-time call)
    /// - [`HistoryMatch::Diverged`] when a different event is at this position
    #[allow(clippy::too_many_lines)]
    pub fn match_external_signal(
        &mut self,
        target: &crate::types::ExternalTarget,
        signal_name: &str,
    ) -> HistoryMatch {
        // Helper: drain a matching entry from the stash and return its result.
        let try_stash = |pending: &mut ExternalStash<StashedExternalSignal>| {
            let stashed =
                pending.remove_first(|p| p.target == *target && p.signal_name == signal_name)?;
            Some(match stashed.terminal {
                Some(StashedSignalTerminal::Delivered) => HistoryMatch::Matched {
                    output: serde_json::Value::Null,
                },
                Some(StashedSignalTerminal::Failed(reason_code)) => {
                    HistoryMatch::ExternalSignalFailed {
                        signal_id: stashed.signal_id,
                        reason_code,
                    }
                }
                None => HistoryMatch::ExternalSignalInProgress {
                    signal_id: stashed.signal_id,
                    payload: stashed.payload,
                    idempotency_key: stashed.idempotency_key,
                },
            })
        };

        // prepare_match calls drain_early_signals which eagerly stashes any
        // ExternalSignal events sitting at the current cursor. This ensures
        // terminal events at the current cursor are paired with their start
        // events before we check the stash.
        // Track the stash size so we can distinguish "no history at all"
        // from "history had a different signal here" after the drain.
        let stash_size_before = self.external.signals.len();
        let has_history = self.prepare_match();

        // Check the stash. It now includes any newly drained events from the
        // current cursor position, and events stashed by prior prepare_match
        // calls.
        //
        // Note: stash-based matching is position-independent. If two concurrent
        // signal_external calls share a drain batch, swapping their call order in
        // the workflow code is not detected as non-determinism. This is an
        // accepted trade-off: concurrent signals have no authoritative ordering
        // in history. Sequential calls (each in their own execution cycle) always
        // reach cursor-based matching below and DO detect reordering.
        if let Some(result) = try_stash(&mut self.external.signals) {
            return result;
        }
        if !has_history {
            // If prepare_match drained ExternalSignal events (stash grew) and
            // none matched, history recorded a *different* signal at this
            // position. Report non-determinism instead of silently issuing a
            // new live signal.
            if self.external.signals.len() > stash_size_before {
                let actual = &self.external.signals[stash_size_before];
                return HistoryMatch::Diverged {
                    expected: format!(
                        "ExternalSignalRequested(target={target}, signal={signal_name})"
                    ),
                    actual: format!(
                        "ExternalSignalRequested(target={}, signal={})",
                        actual.target, actual.signal_name
                    ),

                    event_index: i32::try_from(self.cursor).ok(),
                };
            }
            return HistoryMatch::NoMatch;
        }

        // Cursor-based path: the ExternalSignalRequested event is ahead of the
        // current position and was not yet reached by drain_early_signals.
        // Sequential signal_external calls (not concurrent) always arrive here,
        // preserving ordering guarantees — a swapped call order returns Diverged.
        let result = match &self.events[self.cursor] {
            WorkflowEvent::ExternalSignalRequested {
                signal_id,
                target: recorded_target,
                signal_name: recorded_name,
                payload: recorded_payload,
                idempotency_key: recorded_idempotency_key,
            } => {
                if *recorded_target != *target {
                    return HistoryMatch::Diverged {
                        expected: format!(
                            "ExternalSignalRequested(target={target}, signal={signal_name})"
                        ),
                        actual: format!(
                            "ExternalSignalRequested(target={recorded_target}, signal={recorded_name})"
                        ),

                        event_index: i32::try_from(self.cursor).ok(),
                    };
                }
                if recorded_name != signal_name {
                    return HistoryMatch::Diverged {
                        expected: format!(
                            "ExternalSignalRequested(target={target}, signal={signal_name})"
                        ),
                        actual: format!(
                            "ExternalSignalRequested(target={target}, signal={recorded_name})"
                        ),

                        event_index: i32::try_from(self.cursor).ok(),
                    };
                }
                Ok((
                    *signal_id,
                    recorded_payload.clone(),
                    recorded_idempotency_key.clone(),
                ))
            }
            other => Err(HistoryMatch::Diverged {
                expected: format!("ExternalSignalRequested(target={target}, signal={signal_name})"),
                actual: Self::actual_event_name(other),

                event_index: i32::try_from(self.cursor).ok(),
            }),
        };

        let (signal_id, recorded_payload, recorded_idempotency_key) = match result {
            Ok(triple) => triple,
            Err(diverged) => return diverged,
        };

        // Advance past the ExternalSignalRequested event.
        self.cursor += 1;
        let mut scan_cursor = self.cursor;
        let mut first_interleaved_command = None;

        while scan_cursor < self.events.len() {
            if self.is_consumed(scan_cursor) {
                scan_cursor += 1;
                continue;
            }

            match &self.events[scan_cursor] {
                WorkflowEvent::ExternalSignalDelivered { signal_id: id } if *id == signal_id => {
                    let result = HistoryMatch::Matched {
                        output: serde_json::Value::Null,
                    };
                    return self.settle_terminal(scan_cursor, first_interleaved_command, result);
                }
                WorkflowEvent::ExternalSignalFailed {
                    signal_id: id,
                    reason_code,
                } if *id == signal_id => {
                    let reason_code = reason_code.clone();
                    let result = HistoryMatch::ExternalSignalFailed {
                        signal_id,
                        reason_code,
                    };
                    return self.settle_terminal(scan_cursor, first_interleaved_command, result);
                }
                // Signals can arrive while the external signal delivery is
                // in-flight, and ExternalCancel/ExternalAwait triplets are
                // likewise transparent to the signal forward scan (issue #492,
                // issue #757). ExternalSignal* itself is this function's own
                // subject, matched above — not part of this transparent set.
                WorkflowEvent::SignalReceived { .. }
                | WorkflowEvent::ExternalCancelRequested { .. }
                | WorkflowEvent::ExternalCancelDelivered { .. }
                | WorkflowEvent::ExternalCancelFailed { .. }
                | WorkflowEvent::ExternalAwaitRequested { .. }
                | WorkflowEvent::ExternalAwaitResolved { .. }
                | WorkflowEvent::ExternalAwaitFailed { .. } => {
                    self.stash_transparent_external_event(scan_cursor);
                    scan_cursor += 1;
                }
                // Update events are transparent to the external signal scan.
                ev if Self::is_update_event(ev) => {
                    scan_cursor += 1;
                }
                WorkflowEvent::ChildWorkflowSpawnedDetached { .. } => {
                    first_interleaved_command.get_or_insert(scan_cursor);
                    scan_cursor += 1;
                }
                _ => break,
            }
        }

        // ExternalSignalRequested found in history but no terminal event yet.
        // Worker crashed between recording the request and the delivery outcome.
        // Return the durable payload so the caller re-sends exactly what was
        // originally recorded, regardless of any code changes since the crash.
        if let Some(command_cursor) = first_interleaved_command {
            self.cursor = command_cursor;
            self.advance_to_next_unconsumed_event();
        }
        HistoryMatch::ExternalSignalInProgress {
            signal_id,
            payload: recorded_payload,
            idempotency_key: recorded_idempotency_key,
        }
    }

    /// Match `request_cancel_external_workflow(target)` against history (issue #492).
    ///
    /// Mirrors `match_external_signal` but keyed on `target` only (no `signal_name`/`payload`).
    ///
    /// Returns:
    /// - `Matched { output: Value::Null }` when `ExternalCancelDelivered` is in history
    ///   *or* when the target was already terminal (no-op success per cancel semantics).
    /// - `ExternalCancelFailed { cancel_id, reason_code }` when history shows the cancel failed.
    /// - `ExternalCancelInProgress { cancel_id }` when only `ExternalCancelRequested` is recorded
    ///   (crash recovery: re-dispatch with the recorded `cancel_id`).
    /// - `Diverged` when the history event mismatches the expected target.
    /// - `NoMatch` when there is no history at or beyond the cursor.
    #[allow(clippy::too_many_lines)]
    pub fn match_external_cancel(&mut self, target: &crate::types::ExternalTarget) -> HistoryMatch {
        // prepare_match calls drain_early_signals which eagerly stashes any
        // ExternalCancel events sitting at the current cursor. Call it first so
        // the stash check below sees freshly drained events, mirroring
        // match_external_signal's ordering (issue #492).
        let stash_size_before = self.external.cancels.len();
        let has_history = self.prepare_match();

        // Check the stash (which now includes any newly drained events).
        if let Some(stashed) = self.external.cancels.remove_first(|s| s.target == *target) {
            return match stashed.terminal {
                Some(StashedCancelTerminal::Delivered) => HistoryMatch::Matched {
                    output: serde_json::Value::Null,
                },
                Some(StashedCancelTerminal::Failed(reason_code)) => {
                    HistoryMatch::ExternalCancelFailed {
                        cancel_id: stashed.cancel_id,
                        reason_code,
                    }
                }
                None => HistoryMatch::ExternalCancelInProgress {
                    cancel_id: stashed.cancel_id,
                },
            };
        }

        if !has_history {
            // History recorded a *different* cancel at this position.
            if self.external.cancels.len() > stash_size_before {
                let actual = &self.external.cancels[stash_size_before];
                return HistoryMatch::Diverged {
                    expected: format!("ExternalCancelRequested(target={target})"),
                    actual: format!("ExternalCancelRequested(target={})", actual.target),
                    event_index: i32::try_from(self.cursor).ok(),
                };
            }
            return HistoryMatch::NoMatch;
        }

        // Cursor-based path: the ExternalCancelRequested event is at or ahead of cursor.
        let WorkflowEvent::ExternalCancelRequested {
            cancel_id,
            target: recorded_target,
        } = &self.events[self.cursor]
        else {
            return HistoryMatch::Diverged {
                expected: format!("ExternalCancelRequested(target={target})"),
                actual: Self::actual_event_name(&self.events[self.cursor]),
                event_index: i32::try_from(self.cursor).ok(),
            };
        };

        if *recorded_target != *target {
            return HistoryMatch::Diverged {
                expected: format!("ExternalCancelRequested(target={target})"),
                actual: format!("ExternalCancelRequested(target={recorded_target})"),
                event_index: i32::try_from(self.cursor).ok(),
            };
        }

        let cancel_id = *cancel_id;
        // Advance past ExternalCancelRequested (mirrors match_external_signal line 1651).
        self.cursor += 1;
        let mut scan_cursor = self.cursor;
        let mut first_interleaved_command = None;

        while scan_cursor < self.events.len() {
            if self.is_consumed(scan_cursor) {
                scan_cursor += 1;
                continue;
            }

            match &self.events[scan_cursor] {
                // Terminal events for this cancel — use settle_terminal to handle
                // out-of-order consumption correctly.
                WorkflowEvent::ExternalCancelDelivered { cancel_id: id } if *id == cancel_id => {
                    let result = HistoryMatch::Matched {
                        output: serde_json::Value::Null,
                    };
                    return self.settle_terminal(scan_cursor, first_interleaved_command, result);
                }
                WorkflowEvent::ExternalCancelFailed {
                    cancel_id: id,
                    reason_code,
                } if *id == cancel_id => {
                    let rc = reason_code.clone();
                    let result = HistoryMatch::ExternalCancelFailed {
                        cancel_id,
                        reason_code: rc,
                    };
                    return self.settle_terminal(scan_cursor, first_interleaved_command, result);
                }

                // Interleaved lifecycle / update events — skip transparently.
                WorkflowEvent::WorkflowStarted { .. }
                | WorkflowEvent::UpdateAdmitted { .. }
                | WorkflowEvent::UpdateCompleted { .. }
                | WorkflowEvent::UpdateFailed { .. }
                | WorkflowEvent::WorkflowExecutionPaused { .. }
                | WorkflowEvent::WorkflowExecutionResumed { .. } => {
                    scan_cursor += 1;
                }

                // Signals and the other external events can arrive while the
                // cancel is in flight. Stash them, so that their own matchers
                // find them later (issue #492, issue #757). Without the stash,
                // the cursor jumps past a signal when the cancel settles, and
                // the signal is lost.
                ev if Self::is_transparent_external_event(ev) => {
                    self.stash_transparent_external_event(scan_cursor);
                    scan_cursor += 1;
                }

                // Interleaved commands — note the position but keep scanning for
                // the terminal event.
                WorkflowEvent::ActivityScheduled { .. }
                | WorkflowEvent::ActivityCompleted { .. }
                | WorkflowEvent::ActivityFailed { .. }
                | WorkflowEvent::ActivityTimedOut { .. }
                | WorkflowEvent::LocalActivityScheduled { .. }
                | WorkflowEvent::LocalActivityCompleted { .. }
                | WorkflowEvent::LocalActivityFailed { .. }
                | WorkflowEvent::TimerStarted { .. }
                | WorkflowEvent::TimerFired { .. }
                // Cancellable-timer cancel (issue #768): interleavable like the
                // other timer-lifecycle events already listed here (rewind
                // without consuming so `match_timer_cancel` claims it later).
                | WorkflowEvent::TimerCancelled { .. }
                | WorkflowEvent::ChildWorkflowStarted { .. }
                | WorkflowEvent::ChildWorkflowCompleted { .. }
                | WorkflowEvent::ChildWorkflowFailed { .. }
                | WorkflowEvent::ChildWorkflowSpawnedDetached { .. }
                | WorkflowEvent::MarkerRecorded { .. }
                | WorkflowEvent::SideEffectRecorded { .. } => {
                    if first_interleaved_command.is_none() {
                        first_interleaved_command = Some(scan_cursor);
                    }
                    scan_cursor += 1;
                }

                _ => break,
            }
        }

        // ExternalCancelRequested found in history but no terminal event yet.
        if let Some(command_cursor) = first_interleaved_command {
            self.cursor = command_cursor;
            self.advance_to_next_unconsumed_event();
        }
        HistoryMatch::ExternalCancelInProgress { cancel_id }
    }

    /// Match `await_external_workflow(target)` against history (issue #757).
    ///
    /// Mirrors `match_external_cancel` but keyed on the awaited `target`. It
    /// carries the target's terminal cause (output on success, typed failure
    /// otherwise), frozen into the awaiter's own history.
    ///
    /// Returns:
    /// - `Matched { output }` when `ExternalAwaitResolved` is in history (target
    ///   reached `COMPLETED`) — carries the recorded output value.
    /// - `ExternalAwaitFailed { .. }` when history shows the await failed
    ///   (target reached a non-`COMPLETED` terminal state, or unknown).
    /// - `ExternalAwaitInProgress { await_id }` when only `ExternalAwaitRequested`
    ///   is recorded (crash recovery / still-pending: re-dispatch with the
    ///   recorded `await_id`).
    /// - `Diverged` when the history event mismatches the expected target.
    /// - `NoMatch` when there is no history at or beyond the cursor.
    #[allow(clippy::too_many_lines)]
    pub fn match_external_await(&mut self, target: ExecutionId) -> HistoryMatch {
        // prepare_match drains any ExternalAwait events sitting at the current
        // cursor into the stash first (mirrors match_external_cancel).
        let stash_size_before = self.external.awaits.len();
        let has_history = self.prepare_match();

        // Check the stash (which now includes any newly drained events).
        if let Some(stashed) = self.external.awaits.remove_first(|s| s.target == target) {
            return match stashed.terminal {
                Some(StashedAwaitTerminal::Resolved(output)) => HistoryMatch::Matched { output },
                Some(StashedAwaitTerminal::Failed {
                    reason_code,
                    message,
                    error_type,
                    details,
                    non_retryable,
                }) => HistoryMatch::ExternalAwaitFailed {
                    await_id: stashed.await_id,
                    reason_code,
                    message,
                    error_type,
                    details,
                    non_retryable,
                },
                None => HistoryMatch::ExternalAwaitInProgress {
                    await_id: stashed.await_id,
                },
            };
        }

        if !has_history {
            // History recorded a *different* await at this position.
            if self.external.awaits.len() > stash_size_before {
                let actual = &self.external.awaits[stash_size_before];
                return HistoryMatch::Diverged {
                    expected: format!("ExternalAwaitRequested(target={target})"),
                    actual: format!("ExternalAwaitRequested(target={})", actual.target),
                    event_index: i32::try_from(self.cursor).ok(),
                };
            }
            return HistoryMatch::NoMatch;
        }

        // Cursor-based path: the ExternalAwaitRequested event is at or ahead of cursor.
        let WorkflowEvent::ExternalAwaitRequested {
            await_id,
            target: recorded_target,
        } = &self.events[self.cursor]
        else {
            return HistoryMatch::Diverged {
                expected: format!("ExternalAwaitRequested(target={target})"),
                actual: Self::actual_event_name(&self.events[self.cursor]),
                event_index: i32::try_from(self.cursor).ok(),
            };
        };

        if *recorded_target != target {
            return HistoryMatch::Diverged {
                expected: format!("ExternalAwaitRequested(target={target})"),
                actual: format!("ExternalAwaitRequested(target={recorded_target})"),
                event_index: i32::try_from(self.cursor).ok(),
            };
        }

        let await_id = *await_id;
        // Advance past ExternalAwaitRequested.
        self.cursor += 1;
        let mut scan_cursor = self.cursor;
        let mut first_interleaved_command = None;

        while scan_cursor < self.events.len() {
            if self.is_consumed(scan_cursor) {
                scan_cursor += 1;
                continue;
            }

            match &self.events[scan_cursor] {
                // Terminal events for this await — settle_terminal handles
                // out-of-order consumption correctly.
                WorkflowEvent::ExternalAwaitResolved {
                    await_id: id,
                    output,
                } if *id == await_id => {
                    let result = HistoryMatch::Matched {
                        output: output.clone(),
                    };
                    return self.settle_terminal(scan_cursor, first_interleaved_command, result);
                }
                WorkflowEvent::ExternalAwaitFailed {
                    await_id: id,
                    reason_code,
                    message,
                    error_type,
                    details,
                    non_retryable,
                } if *id == await_id => {
                    let result = HistoryMatch::ExternalAwaitFailed {
                        await_id,
                        reason_code: reason_code.clone(),
                        message: message.clone(),
                        error_type: error_type.clone(),
                        details: details.clone(),
                        non_retryable: *non_retryable,
                    };
                    return self.settle_terminal(scan_cursor, first_interleaved_command, result);
                }

                // Interleaved lifecycle / update events — skip transparently.
                WorkflowEvent::WorkflowStarted { .. }
                | WorkflowEvent::UpdateAdmitted { .. }
                | WorkflowEvent::UpdateCompleted { .. }
                | WorkflowEvent::UpdateFailed { .. }
                | WorkflowEvent::WorkflowExecutionPaused { .. }
                | WorkflowEvent::WorkflowExecutionResumed { .. } => {
                    scan_cursor += 1;
                }

                // Signals and the other external events can arrive while the
                // await is in flight. Stash them, so that their own matchers
                // find them later (issue #492, issue #757). Without the stash,
                // the cursor jumps past a signal when the await settles, and
                // the signal is lost.
                ev if Self::is_transparent_external_event(ev) => {
                    self.stash_transparent_external_event(scan_cursor);
                    scan_cursor += 1;
                }

                // Interleaved commands — note the position but keep scanning for
                // the terminal event.
                WorkflowEvent::ActivityScheduled { .. }
                | WorkflowEvent::ActivityCompleted { .. }
                | WorkflowEvent::ActivityFailed { .. }
                | WorkflowEvent::ActivityTimedOut { .. }
                | WorkflowEvent::LocalActivityScheduled { .. }
                | WorkflowEvent::LocalActivityCompleted { .. }
                | WorkflowEvent::LocalActivityFailed { .. }
                | WorkflowEvent::TimerStarted { .. }
                | WorkflowEvent::TimerFired { .. }
                | WorkflowEvent::TimerCancelled { .. }
                | WorkflowEvent::ChildWorkflowStarted { .. }
                | WorkflowEvent::ChildWorkflowCompleted { .. }
                | WorkflowEvent::ChildWorkflowFailed { .. }
                | WorkflowEvent::ChildWorkflowSpawnedDetached { .. }
                | WorkflowEvent::MarkerRecorded { .. }
                | WorkflowEvent::SideEffectRecorded { .. } => {
                    if first_interleaved_command.is_none() {
                        first_interleaved_command = Some(scan_cursor);
                    }
                    scan_cursor += 1;
                }

                _ => break,
            }
        }

        // ExternalAwaitRequested found in history but no terminal event yet.
        if let Some(command_cursor) = first_interleaved_command {
            self.cursor = command_cursor;
            self.advance_to_next_unconsumed_event();
        }
        HistoryMatch::ExternalAwaitInProgress { await_id }
    }
}
