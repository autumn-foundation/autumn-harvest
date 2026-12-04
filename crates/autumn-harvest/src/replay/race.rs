//! The signal or timer race.

use super::HistoryMatcher;
use super::matches::SignalOrTimerMatch;
use crate::event::WorkflowEvent;

impl HistoryMatcher {
    /// Match a signal-vs-deadline race against history (issue #476).
    ///
    /// The race composes the existing `TimerStarted`/`TimerFired` and
    /// `SignalReceived` events — no new event variant. The winner is the
    /// resolution event that appears **first in recorded history**:
    ///
    /// - A `SignalReceived { signal_name }` before `TimerFired { timer_id }`
    ///   (or a signal that was stashed/recorded before the race even started)
    ///   → [`SignalOrTimerMatch::SignalWon`]. A stray `TimerFired` for the
    ///   race's timer that lands later in history is marked consumed so
    ///   subsequent matches do not diverge against it.
    /// - A `TimerFired { timer_id }` before any matching signal
    ///   → [`SignalOrTimerMatch::TimerWon`]. A matching signal recorded
    ///   *after* the fire is **not** consumed: it stays observable by a
    ///   subsequent signal wait.
    ///
    /// Non-matching signals and external-signal triplets encountered during
    /// the scan are stashed exactly like in [`Self::match_timer_strict`].
    #[allow(clippy::too_many_lines)]
    pub fn match_signal_or_timer(
        &mut self,
        signal_name: &str,
        timer_id: &str,
        expected_duration: Option<u64>,
    ) -> SignalOrTimerMatch {
        let replaying = self.prepare_match();

        // A signal stashed by an earlier scan, or drained by prepare_match
        // just now, can precede this race point. Such a signal arrived before
        // the race started. The signal wins, and the matching live run never
        // started the timer. Stashed signals recorded at or after the race
        // point must NOT short-circuit here. History order decides, so they
        // compete at their recorded index during the scan below.
        let race_pos = self.cursor;
        let early = self
            .pending_signals
            .of_name(signal_name)
            .find(|(_, entry)| entry.index < race_pos)
            .map(|(push, _)| push);
        if let Some(push) = early
            && let Some(entry) = self.pending_signals.remove(push)
        {
            return SignalOrTimerMatch::SignalWon {
                payload: entry.payload,
            };
        }

        if !replaying {
            return SignalOrTimerMatch::NoMatch;
        }

        let WorkflowEvent::TimerStarted {
            timer_id: recorded_id,
            duration_secs: recorded_duration,
        } = &self.events[self.cursor]
        else {
            return SignalOrTimerMatch::Diverged {
                expected: format!("TimerStarted({timer_id})"),
                actual: Self::actual_event_name(&self.events[self.cursor]),

                event_index: i32::try_from(self.cursor).ok(),
            };
        };

        if recorded_id.as_str() != timer_id {
            return SignalOrTimerMatch::Diverged {
                expected: format!("TimerStarted({timer_id})"),
                actual: format!("TimerStarted({recorded_id})"),

                event_index: i32::try_from(self.cursor).ok(),
            };
        }

        if let Some(expected) = expected_duration
            && *recorded_duration != expected
        {
            return SignalOrTimerMatch::Diverged {
                expected: format!("TimerStarted({timer_id}, duration={expected}s)"),
                actual: format!("TimerStarted({recorded_id}, duration={recorded_duration}s)"),

                event_index: i32::try_from(self.cursor).ok(),
            };
        }

        // Advance past TimerStarted, then scan for the first resolution event.
        self.cursor += 1;
        let mut scan_cursor = self.cursor;
        let mut first_interleaved_command = None;

        while scan_cursor < self.events.len() {
            if self.is_consumed(scan_cursor) {
                // A matching signal stashed by a sibling scan (consumed but
                // still undelivered in the pending buffer) competes at its
                // recorded position. If it precedes the race's TimerFired in
                // history, the signal branch wins.
                if let Some(payload) = self.take_stashed_signal_at(scan_cursor, signal_name) {
                    self.settle_race_signal_won(scan_cursor, first_interleaved_command, timer_id);
                    return SignalOrTimerMatch::SignalWon { payload };
                }
                scan_cursor += 1;
                continue;
            }

            match &self.events[scan_cursor] {
                WorkflowEvent::SignalReceived {
                    signal_name: recorded_name,
                    payload,
                } if recorded_name == signal_name => {
                    let payload = payload.clone();
                    self.settle_race_signal_won(scan_cursor, first_interleaved_command, timer_id);
                    return SignalOrTimerMatch::SignalWon { payload };
                }

                WorkflowEvent::TimerFired { timer_id: id } if id.as_str() == timer_id => {
                    // The first matching signal recorded after this fire is
                    // the exact event that lost the race. It stays deliverable
                    // to a later signal wait. If the timeout branch
                    // intentionally ignores it, the completed history must
                    // still pass the strict unconsumed check. Each race claims
                    // a distinct loser, so skip indices already claimed.
                    let loser_index = (scan_cursor + 1..self.events.len()).find(|idx| {
                        !self.late_race_signal_events.contains(idx)
                            && matches!(
                                &self.events[*idx],
                                WorkflowEvent::SignalReceived { signal_name: n, .. } if n == signal_name
                            )
                    });
                    if let Some(idx) = loser_index {
                        self.late_race_signal_events.insert(idx);
                    }
                    if let Some(command_cursor) = first_interleaved_command {
                        self.consumed_out_of_order_events.insert(scan_cursor);
                        self.cursor = command_cursor;
                    } else {
                        self.cursor = scan_cursor + 1;
                    }
                    self.advance_to_next_unconsumed_event();
                    return SignalOrTimerMatch::TimerWon;
                }

                // Other signals can arrive while the race is pending; stash
                // them for later signal waits and continue scanning.
                WorkflowEvent::SignalReceived { .. } => {
                    self.stash_transparent_external_event(scan_cursor);
                    scan_cursor += 1;
                }

                ev if Self::is_update_event(ev) => {
                    scan_cursor += 1;
                }

                // Concurrent commands (tokio::join! siblings) can interleave
                // with the pending race. Keep the first one as the next replay
                // cursor, as scan_activity_terminal does. Scan past it so a
                // resolution event recorded later is still found.
                WorkflowEvent::ChildWorkflowStarted { .. }
                | WorkflowEvent::ChildWorkflowSpawnedDetached { .. }
                | WorkflowEvent::ActivityScheduled { .. }
                | WorkflowEvent::LocalActivityScheduled { .. }
                | WorkflowEvent::MarkerRecorded { .. }
                | WorkflowEvent::SideEffectRecorded { .. }
                | WorkflowEvent::TimerStarted { .. }
                // A cancellable-timer cancel (issue #768) interleaved with the
                // race is an interleaved command. Rewind to it after the race
                // settles, so its own claimer can re-scan. Skipping past it
                // would make it unreachable.
                | WorkflowEvent::TimerCancelled { .. } => {
                    first_interleaved_command.get_or_insert(scan_cursor);
                    scan_cursor += 1;
                }

                // Progress and terminal events of those concurrent siblings
                // (and fires of foreign timers) are transparent to the race
                // scan. Their own matchers consume them after the rewind.
                WorkflowEvent::ActivityStarted { .. }
                | WorkflowEvent::ActivityHeartbeat { .. }
                | WorkflowEvent::ActivityCompleted { .. }
                | WorkflowEvent::ActivityFailed { .. }
                | WorkflowEvent::ActivityTimedOut { .. }
                | WorkflowEvent::LocalActivityCompleted { .. }
                | WorkflowEvent::LocalActivityFailed { .. }
                | WorkflowEvent::ChildWorkflowCompleted { .. }
                | WorkflowEvent::ChildWorkflowFailed { .. }
                | WorkflowEvent::TimerFired { .. } => {
                    scan_cursor += 1;
                }

                // ExternalSignal event triplets can be interleaved with the
                // pending race, and ExternalCancel/ExternalAwait triplets are
                // likewise transparent to signal-or-timer race scans (issue
                // #492, issue #757). Stash them for their own matchers.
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

        // Timer started but neither resolution event is recorded yet. Rewind
        // to the first interleaved command so a concurrent sibling's matcher
        // still finds its own events.
        if let Some(command_cursor) = first_interleaved_command {
            self.cursor = command_cursor;
            self.advance_to_next_unconsumed_event();
        }
        SignalOrTimerMatch::InProgress
    }
}
