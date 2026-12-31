//! Early signals and the stashed external terminals.

use std::ops::Range;

use super::HistoryMatcher;
use super::external_stash::{StashedAwaitTerminal, StashedCancelTerminal, StashedSignalTerminal};
use super::matches::HistoryMatch;
use super::scan_set::scan_budget;
use crate::activity_scan_index::{ExternalKey, ScanRole};
use crate::event::WorkflowEvent;
use crate::types::{ActivityExecId, ExternalAwaitId};

impl HistoryMatcher {
    /// Drain any `SignalReceived` and update events at the current cursor.
    ///
    /// Signals can be ingested into history at any point (when the worker
    /// picks up a task). So they may appear before an `ActivityScheduled`,
    /// `TimerStarted`, or `ChildWorkflowStarted` event, even though the
    /// workflow code calls `wait_for_signal` only later. This helper buffers
    /// those early signals, so the normal matcher methods do not mis-report
    /// them as non-determinism.
    ///
    /// Update events (`UpdateAdmitted`, `UpdateCompleted`, `UpdateFailed`) are
    /// also transparent to the main workflow replay sequence. This method
    /// consumes them, so they do not cause spurious `Diverged` results in
    /// `prepare_match`.
    #[allow(clippy::too_many_lines)]
    pub(super) fn drain_early_signals(&mut self) {
        while self.cursor < self.events.len() {
            match &self.events[self.cursor] {
                // Drain signals, and ExternalSignal/ExternalCancel/ExternalAwait
                // event pairs (issue #492, issue #757). Their own primitives
                // then match them wherever they fall in history relative to
                // ActivityScheduled / TimerStarted events (mixed batches).
                ev if Self::is_transparent_external_event(ev) => {
                    self.stash_transparent_external_event(self.cursor);
                    self.cursor += 1;
                    self.advance_to_next_unconsumed_event();
                }
                ev if Self::is_update_event(ev) => {
                    // Consume the update event so it does not block the cursor.
                    self.consumed_signal_events.insert(self.cursor);
                    self.cursor += 1;
                    self.advance_to_next_unconsumed_event();
                }
                _ => break,
            }
        }
    }

    /// Scan remaining unconsumed history events to resolve and consume
    /// terminal events (delivered or failed) for any in-progress stashed signals.
    /// This ensures we resolve signals that are finished but blocked by subsequent
    /// un-fired timers or un-executed activities (mixed batch).
    ///
    /// A stashed await is resolved the same way (issue #2026). Its terminal
    /// lands later than its request, often past a sibling's child or activity
    /// events, as in `join!(await_external_workflow, spawn_child_workflow)`.
    /// Without this scan the stashed await stays in progress and parks forever.
    ///
    /// The scan skips a terminal that an earlier scan left unmatched, unless a
    /// new stash entry has its key (issue #2346). [`ExternalScanMemo`](super::external_stash::ExternalScanMemo) holds
    /// that state.
    pub(super) fn scan_ahead_for_external_signal_terminals(&mut self) {
        #[cfg(test)]
        if super::activity_scan_tests::oracle_on() {
            return super::activity_scan_tests::oracle_scan_ahead(self);
        }
        if self.external.signals.is_empty()
            && self.external.cancels.is_empty()
            && self.external.awaits.is_empty()
        {
            self.external.memo.clear();
            return;
        }

        // Only an external terminal can change the stash. Inside the covered
        // range, only a terminal of a new key can match (issue #2346). So the
        // scan reads the new keys there, and every terminal outside it.
        let len = self.events.len();
        let from = self.cursor.min(len);
        let covered = &self.external.memo.covered;
        let lo = covered.start.clamp(from, len);
        let hi = covered.end.clamp(lo, len);
        if lo == from && hi == len && self.external.memo.new_keys.is_empty() {
            return;
        }
        self.external.memo.covered = from..len;
        // A build tests each event once, so the scan needs no walk.
        self.external.index.extend(&self.events);
        // The three ranges run in position order. So the terminals of one key
        // resolve in history order, as in the walk. The terminals of two keys
        // never touch the same entry.
        self.resolve_external_terminals(None, from..lo);
        // The loop reads the list in place, so the list keeps its capacity.
        let mut next = 0;
        while let Some(&key) = self.external.memo.new_keys.get(next) {
            self.resolve_external_terminals(Some(key), lo..hi);
            next += 1;
        }
        self.external.memo.new_keys.clear();
        self.resolve_external_terminals(None, hi..len);
    }

    /// Resolves the unconsumed external terminals inside `range`, in history
    /// order (issue #2346). With a key, it reads the terminals of that key
    /// only.
    fn resolve_external_terminals(&mut self, key: Option<ExternalKey>, range: Range<usize>) {
        let mut next = range.start;
        while next < range.end {
            let (index, consumed) = self.external_index_and_consumed();
            let is_consumed = |p| consumed.contains(p);
            let found = match key {
                Some(key) => index.first_of(key, next, is_consumed),
                None => index.first(next, is_consumed),
            };
            // The filter ends the pass at the end of the range. The range ends
            // at or before the visible length, so the filter also drops a
            // position that a cut view hides.
            let Some(at) = found.filter(|&p| p < range.end) else {
                return;
            };
            self.resolve_stashed_terminal(at);
            next = at + 1;
        }
    }

    /// Resolves the stashed entry that the unconsumed event at `at`
    /// terminates, and consumes the event.
    ///
    /// Any other event is a no-op. A signal or cancel terminal resolves the
    /// first entry with its id, even one that has a terminal. An await
    /// terminal resolves the first open entry with its id only.
    fn resolve_stashed_terminal(&mut self, at: usize) {
        match &self.events[at] {
            WorkflowEvent::ExternalSignalDelivered { signal_id } => {
                let id = *signal_id;
                if let Some(p) = self.external.signals.first_mut(id, |_| true) {
                    p.terminal = Some(StashedSignalTerminal::Delivered);
                    self.consumed_signal_events.insert(at);
                }
            }
            WorkflowEvent::ExternalSignalFailed {
                signal_id,
                reason_code,
            } => {
                let id = *signal_id;
                let code = reason_code.clone();
                if let Some(p) = self.external.signals.first_mut(id, |_| true) {
                    p.terminal = Some(StashedSignalTerminal::Failed(code));
                    self.consumed_signal_events.insert(at);
                }
            }
            WorkflowEvent::ExternalCancelDelivered { cancel_id } => {
                let id = *cancel_id;
                if let Some(p) = self.external.cancels.first_mut(id, |_| true) {
                    p.terminal = Some(StashedCancelTerminal::Delivered);
                    self.consumed_signal_events.insert(at);
                }
            }
            WorkflowEvent::ExternalCancelFailed {
                cancel_id,
                reason_code,
            } => {
                let id = *cancel_id;
                let code = reason_code.clone();
                if let Some(p) = self.external.cancels.first_mut(id, |_| true) {
                    p.terminal = Some(StashedCancelTerminal::Failed(code));
                    self.consumed_signal_events.insert(at);
                }
            }
            event => {
                if let Some((id, terminal)) = Self::await_terminal_of(event)
                    && let Some(p) = self.external.awaits.first_mut(id, |p| p.terminal.is_none())
                {
                    p.terminal = Some(terminal);
                    self.consumed_signal_events.insert(at);
                }
            }
        }
    }

    /// The await id and stash terminal of an `ExternalAwaitResolved` or
    /// `ExternalAwaitFailed` event, or `None` for any other event.
    pub(super) fn await_terminal_of(
        event: &WorkflowEvent,
    ) -> Option<(ExternalAwaitId, StashedAwaitTerminal)> {
        match event {
            WorkflowEvent::ExternalAwaitResolved { await_id, output } => {
                Some((*await_id, StashedAwaitTerminal::Resolved(output.clone())))
            }
            WorkflowEvent::ExternalAwaitFailed {
                await_id,
                reason_code,
                message,
                error_type,
                details,
                non_retryable,
            } => Some((
                *await_id,
                StashedAwaitTerminal::Failed {
                    reason_code: reason_code.clone(),
                    message: message.clone(),
                    error_type: error_type.clone(),
                    details: details.clone(),
                    non_retryable: *non_retryable,
                },
            )),
            _ => None,
        }
    }

    /// Advance the cursor after a terminal event, respecting any interleaved
    /// command that needs to remain at the cursor for later replay.
    ///
    /// If `first_interleaved_command` is set, the terminal event is marked
    /// consumed and the cursor is rewound so the matching command API can pick
    /// it up. Otherwise the cursor advances past the terminal event normally.
    pub(super) fn settle_terminal(
        &mut self,
        terminal_cursor: usize,
        first_interleaved_command: Option<usize>,
        result: HistoryMatch,
    ) -> HistoryMatch {
        if let Some(command_cursor) = first_interleaved_command {
            self.consumed_out_of_order_events.insert(terminal_cursor);
            // Also mark any ActivityStarted/Heartbeat events for the settled
            // activity that appear between the interleaved command and the
            // terminal. Otherwise the cursor rewinds to the interleaved command
            // and the marker/fan-out branch is replayed, but those progress
            // events remain unconsumed. The next workflow command match then
            // diverges against them.
            let activity_id = match &self.events[terminal_cursor] {
                WorkflowEvent::ActivityCompleted { activity_id, .. }
                | WorkflowEvent::ActivityFailed { activity_id, .. }
                | WorkflowEvent::ActivityTimedOut { activity_id, .. } => Some(*activity_id),
                _ => None,
            };
            if let Some(aid) = activity_id {
                self.consume_activity_progress(aid, command_cursor..terminal_cursor);
            }
            self.cursor = command_cursor;
        } else {
            self.cursor = terminal_cursor + 1;
        }
        self.advance_to_next_unconsumed_event();
        result
    }

    /// Consumes the start and heartbeat events of `activity_id` in `range`.
    ///
    /// For a long range, it reads the activity scan index and does not walk
    /// the range (issue #2330).
    pub(super) fn consume_activity_progress(
        &mut self,
        activity_id: ActivityExecId,
        range: Range<usize>,
    ) {
        if range.len() <= scan_budget() || !self.activity_scan_index.is_built() {
            self.activity_scan_index.note_walk(range.len());
            for idx in range {
                #[cfg(test)]
                crate::activity_scan_index::steps::count();
                if Self::activity_scan_role(&self.events[idx]) == ScanRole::Progress(activity_id) {
                    self.consumed_out_of_order_events.insert(idx);
                }
            }
        } else {
            self.activity_scan_index
                .extend(&self.events, Self::activity_scan_role);
            for &idx in self.activity_scan_index.progress(activity_id, range) {
                self.consumed_out_of_order_events.insert(idx);
            }
        }
    }
}
