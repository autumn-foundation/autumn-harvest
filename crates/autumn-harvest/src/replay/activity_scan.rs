//! The activity and local activity terminal scans.

use super::HistoryMatcher;
use super::matches::HistoryMatch;
use super::scan_set::LINEAR_SCAN_BUDGET;
use crate::activity_scan_index::{ScanRole, ScanTarget};
use crate::event::WorkflowEvent;
use crate::types::ActivityExecId;

impl HistoryMatcher {
    /// The role of `event` in a terminal scan (issues #2330 and #2338).
    ///
    /// The activity and timer scans walk events with these roles. Once a
    /// scan leaves the walk, it reads only the positions that the scan index
    /// holds, and the index sorts each event with this function. The signal
    /// scan reads the same barrier and interleaved lists (issue #2349). Each arm
    /// keeps one rule of the plain walks that the scans replaced. The
    /// differential test `the_indexed_scan_matches_the_oracle` checks the
    /// scans against those walks.
    #[inline]
    pub(super) const fn activity_scan_role(event: &WorkflowEvent) -> ScanRole<'_> {
        match event {
            // Other activities may be scheduled and complete while this
            // activity is still running. Keep their scheduled event as the
            // next replay cursor, but scan past it to find this activity's
            // terminal event. A second schedule of the scanned activity
            // itself stops the scan.
            WorkflowEvent::ActivityScheduled { activity_id, .. } => {
                ScanRole::Scheduled(*activity_id)
            }
            WorkflowEvent::ActivityCompleted { activity_id, .. }
            | WorkflowEvent::ActivityFailed { activity_id, .. }
            | WorkflowEvent::ActivityTimedOut { activity_id, .. } => {
                ScanRole::Terminal(*activity_id)
            }
            // Skip heartbeats and started events. A settle consumes those
            // of its own activity.
            WorkflowEvent::ActivityStarted { activity_id, .. }
            | WorkflowEvent::ActivityHeartbeat { activity_id, .. } => {
                ScanRole::Progress(*activity_id)
            }
            // Child workflows can run concurrently with activities.
            // Preserve replay by scanning past interleaved child starts.
            //
            // Fan-out markers (and any other MarkerRecorded) can be
            // interleaved when a fan-out runs concurrently with this
            // activity (e.g. via tokio::join!). Track as an interleaved
            // command so the cursor returns to it after matching the
            // terminal event. Deterministic side-effect captures (issue
            // #384) are cursor-ordered like markers and treated the same. A
            // cancellable-timer arm/cancel (issue #768) is likewise an
            // interleaved command. An example is a concurrent
            // `start_timer()`/`handle.cancel()`/`reset()`, where a reset emits
            // both. The rewind keeps it at the cursor for its own claimer
            // (`match_timer_arm` / `match_timer_cancel`) to re-scan.
            // `TimerStarted` is included for symmetry with `TimerCancelled`,
            // so a `reset`'s `[TimerCancelled, TimerStarted]` pair does not
            // break the scan mid-way (`match_signal_or_timer` tolerates both
            // too).
            //
            // The timer scan reads these roles too (issue #2338). If it
            // stepped over the cancel only, it would stop at the paired
            // re-arm and return `NoMatch`. Strict replay then fails, and a
            // worker can park again a timer that already fired (issue #768).
            WorkflowEvent::ChildWorkflowStarted { .. }
            | WorkflowEvent::ChildWorkflowSpawnedDetached { .. }
            | WorkflowEvent::MarkerRecorded { .. }
            | WorkflowEvent::SideEffectRecorded { .. }
            | WorkflowEvent::TimerStarted { .. }
            | WorkflowEvent::TimerCancelled { .. }
            | WorkflowEvent::LocalActivityScheduled { .. } => ScanRole::Interleaved,
            // Progress/terminal events of concurrent siblings from a mixed
            // suspension batch are transparent to this activity's terminal scan.
            // Examples are a sibling timer's fire, a child workflow's terminal,
            // or a local activity's terminal. An expired timer can fire before
            // this activity's terminal, as in
            // `tokio::join!(activity, ctx.timer(...))`. Cross them
            // NON-CONSUMINGLY, leaving each for its own matcher to claim after
            // the rewind (issue #1071 manifestation #2). Keep this
            // sibling-terminal set in sync with `match_signal_or_timer`'s (issue
            // #1071).
            //
            // A timer scan stops at its own fire only. A foreign fire belongs
            // to the scan of its own timer, so this scan must not consume it.
            // That keeps a reversed fire order replayable (issue #1071,
            // manifestation #4).
            WorkflowEvent::TimerFired { timer_id } => ScanRole::Fired(timer_id),
            WorkflowEvent::ChildWorkflowCompleted { child_id, .. }
            | WorkflowEvent::ChildWorkflowFailed { child_id, .. } => {
                ScanRole::ChildTerminal(*child_id)
            }
            WorkflowEvent::LocalActivityCompleted { .. }
            | WorkflowEvent::LocalActivityFailed { .. } => ScanRole::Pass,
            // Update events are transparent to the activity and timer scans.
            ev if Self::is_update_event(ev) => ScanRole::Pass,
            // The external stash scan resolves these terminals (issue
            // #2338). The activity and timer scans stash them, as transparent
            // barriers.
            WorkflowEvent::ExternalSignalDelivered { .. }
            | WorkflowEvent::ExternalSignalFailed { .. }
            | WorkflowEvent::ExternalCancelDelivered { .. }
            | WorkflowEvent::ExternalCancelFailed { .. }
            | WorkflowEvent::ExternalAwaitResolved { .. }
            | WorkflowEvent::ExternalAwaitFailed { .. } => ScanRole::ExternalTerminal,
            // Signals, and ExternalSignal/ExternalCancel/ExternalAwait event
            // triplets, can be interleaved with an in-flight activity (e.g.
            // tokio::join!(signal, activity)). Stash them so their own
            // matchers can find them later (issue #492, issue #757).
            //
            // Any other event type is unexpected mid-activity
            _ => ScanRole::Barrier,
        }
    }

    /// Scans for the terminal event of `activity_id` from `scan_cursor`.
    ///
    /// The scan steps over the events of other activities, progress events,
    /// interleaved commands and passed events, as
    /// [`Self::activity_scan_role`] sorts them. It stashes each signal and
    /// external event on its way, in history order. It stops at any other
    /// barrier, at a second schedule of the activity, or at the end. Then
    /// the cursor goes back to the first interleaved command, if any.
    ///
    /// In a wide fan-out, the scan leaves its walk and reads the activity
    /// scan index, not each event (issue #2330). A replay of a fan-out of N
    /// activities then costs about O(N log N), not O(N²).
    pub(super) fn scan_activity_terminal(
        &mut self,
        activity_id: ActivityExecId,
        scan_cursor: usize,
    ) -> HistoryMatch {
        let (terminal, first_interleaved_command) =
            self.find_scan_stop(ScanTarget::Activity(activity_id), scan_cursor);
        let Some(terminal_cursor) = terminal else {
            return self.rewind_open_activity(activity_id, first_interleaved_command);
        };
        let lent = self.lent_len.is_some();
        let result = match &mut self.events[terminal_cursor] {
            // Take the recorded output. Do not clone it. `settle_terminal`
            // reads only `activity_id` from this event. No other production
            // code reads the `output` of a matched `ActivityCompleted`. A
            // clone of a `Value` is a deep copy, so it is waste. See
            // `docs/performance-replay.md`.
            //
            // A lent matcher must give each event back whole, so it copies
            // the output. See [`Self::lend_events`].
            WorkflowEvent::ActivityCompleted { output, .. } => HistoryMatch::Matched {
                output: if lent {
                    output.clone()
                } else {
                    std::mem::take(output)
                },
            },
            WorkflowEvent::ActivityFailed {
                error,
                attempt,
                error_type,
                details,
                non_retryable,
                ..
            } => HistoryMatch::Failed {
                error: error.clone(),
                attempt: *attempt,
                error_type: error_type.clone(),
                details: details.clone(),
                non_retryable: *non_retryable,
            },
            WorkflowEvent::ActivityTimedOut { timeout_type, .. } => HistoryMatch::TimedOut {
                timeout_type: timeout_type.clone(),
            },
            // A second schedule of the activity stops the scan.
            _ => return self.rewind_open_activity(activity_id, first_interleaved_command),
        };
        self.settle_terminal(terminal_cursor, first_interleaved_command, result)
    }

    /// Finds the stop of a scan for `target` from `from`.
    ///
    /// The stop is the first unconsumed event that [`ScanTarget::stops_at`]
    /// accepts. For an activity, it is a schedule or a terminal event. For a
    /// timer, it is a fire. The result is `None` when a barrier or the end
    /// comes first. The second value is the first interleaved command
    /// before that point. The scan stashes each signal and external event
    /// before that point.
    ///
    /// The scan walks events one by one until [`Self::leaves_walk`] says to
    /// move. Most terminals are near their start, so most scans end on the
    /// walk and build no index. A scan in a wide fan-out continues on the
    /// scan index.
    #[inline]
    pub(super) fn find_scan_stop(
        &mut self,
        target: ScanTarget<'_>,
        from: usize,
    ) -> (Option<usize>, Option<usize>) {
        // Each arm gives the walk its own copy with a fixed target. The stop
        // test then compiles to a direct match, as in the old walk.
        match target {
            ScanTarget::Activity(id) => {
                self.walk_to_stop(target, from, |role| ScanTarget::Activity(id).stops_at(role))
            }
            ScanTarget::Timer(id) => {
                self.walk_to_stop(target, from, |role| ScanTarget::Timer(id).stops_at(role))
            }
        }
    }

    /// The walk of [`Self::find_scan_stop`]. `stops` is the stop test of
    /// `target`.
    #[inline]
    fn walk_to_stop(
        &mut self,
        target: ScanTarget<'_>,
        from: usize,
        stops: impl Fn(ScanRole<'_>) -> bool,
    ) -> (Option<usize>, Option<usize>) {
        let len = self.events.len();
        let mut first_interleaved = None;
        // `Some(stop)` once the walk ends the scan.
        let mut ended = None;
        let mut at = from;
        while at < len {
            if self.leaves_walk(at - from, first_interleaved.is_some()) {
                break;
            }
            if !self.is_consumed(at) {
                match Self::activity_scan_role(&self.events[at]) {
                    role if stops(role) => {
                        ended = Some(Some(at));
                        break;
                    }
                    ScanRole::Scheduled(_) | ScanRole::Interleaved => {
                        first_interleaved.get_or_insert(at);
                    }
                    ScanRole::ExternalTerminal => self.stash_transparent_external_event(at),
                    ScanRole::Barrier if Self::is_transparent_external_event(&self.events[at]) => {
                        self.stash_transparent_external_event(at);
                    }
                    ScanRole::Barrier => {
                        ended = Some(None);
                        break;
                    }
                    ScanRole::Terminal(_)
                    | ScanRole::Progress(_)
                    | ScanRole::Fired(_)
                    | ScanRole::ChildTerminal(_)
                    | ScanRole::Pass => {}
                }
            }
            at += 1;
        }
        self.activity_scan_index.note_walk(at - from);
        if let Some(stop) = ended {
            return (stop, first_interleaved);
        }
        if at == len {
            return (None, first_interleaved);
        }
        self.activity_scan_index
            .extend(&self.events, Self::activity_scan_role);
        self.find_indexed_terminal(target, at, first_interleaved)
    }

    /// Whether a scan that walked `walked` events moves to the index.
    ///
    /// The scan needs an interleaved command first. With none, the cursor
    /// moves past every walked event after the scan. So no later scan walks
    /// them again, and the walk stays linear over the replay.
    ///
    /// The scan also needs the index to pay off. Until the index exists,
    /// the walks of this matcher must cost more than a build would. A small
    /// fan-out then builds no index, and a large one builds it once.
    #[allow(
        clippy::missing_const_for_fn,
        reason = "a test build reads a thread-local override"
    )]
    pub(super) fn leaves_walk(&self, walked: usize, interleaved: bool) -> bool {
        #[cfg(test)]
        if let Some(budget) = super::activity_scan_tests::budget_override() {
            return walked >= budget;
        }
        interleaved
            && walked >= LINEAR_SCAN_BUDGET
            && self.activity_scan_index.pays_off(self.events.len())
    }

    /// Continues [`Self::find_scan_stop`] from `from` on the scan index.
    ///
    /// Each step jumps to the next unconsumed barrier before the stop. A
    /// stash consumes a barrier only, so the stop stays the same.
    fn find_indexed_terminal(
        &mut self,
        target: ScanTarget<'_>,
        mut from: usize,
        mut first_interleaved: Option<usize>,
    ) -> (Option<usize>, Option<usize>) {
        // A cut view hides the tail, so no position at or past `len` counts.
        let len = self.events.len();
        let (index, consumed) = self.index_and_consumed();
        let stop = index
            .first_stop(target, from, |p| consumed.contains(p))
            .filter(|&p| p < len);
        let end = stop.unwrap_or(len);
        loop {
            let (index, consumed) = self.index_and_consumed();
            let barrier = index
                .first_barrier(from, |p| consumed.contains(p))
                .filter(|&p| p < end);
            if first_interleaved.is_none() {
                let limit = barrier.unwrap_or(end);
                first_interleaved = index
                    .first_interleaved(from, |p| consumed.contains(p))
                    .filter(|&p| p < limit);
            }
            match barrier {
                Some(at) if Self::is_transparent_external_event(&self.events[at]) => {
                    self.stash_transparent_external_event(at);
                    from = at + 1;
                }
                Some(_) => return (None, first_interleaved),
                None => return (stop, first_interleaved),
            }
        }
    }

    /// Ends a scan that found no terminal event.
    ///
    /// The activity was scheduled but never finished, so the history is
    /// incomplete. The cursor goes back to the first interleaved command, if
    /// any.
    ///
    /// The scan consumes the progress events of the activity, as a settle
    /// does. The next command of the run can be new. Without this, it meets
    /// the start event at the cursor and diverges. An eager start writes that
    /// event with the schedule, so each later decision has one.
    fn rewind_open_activity(
        &mut self,
        activity_id: ActivityExecId,
        first_interleaved_command: Option<usize>,
    ) -> HistoryMatch {
        if let Some(command_cursor) = first_interleaved_command {
            self.cursor = command_cursor;
        }
        self.consume_activity_progress(activity_id, self.cursor..self.events.len());
        self.advance_to_next_unconsumed_event();
        HistoryMatch::ActivityInProgress { activity_id }
    }

    #[allow(clippy::too_many_lines)]
    pub(super) fn scan_local_activity_terminal(
        &mut self,
        activity_id: ActivityExecId,
        mut scan_cursor: usize,
    ) -> HistoryMatch {
        let mut failed_attempts: u32 = 0;
        let mut last_error: Option<String> = None;
        let mut first_interleaved_command = None;

        while scan_cursor < self.events.len() {
            if self.is_consumed(scan_cursor) {
                scan_cursor += 1;
                continue;
            }

            match &self.events[scan_cursor] {
                WorkflowEvent::LocalActivityCompleted {
                    activity_id: id,
                    output,
                } if *id == activity_id => {
                    let result = HistoryMatch::Matched {
                        output: output.clone(),
                    };
                    return self.settle_terminal(scan_cursor, first_interleaved_command, result);
                }
                // Terminal: all retries exhausted. This event is always
                // authoritative regardless of the current retry policy.
                WorkflowEvent::LocalActivityExhausted {
                    activity_id: id,
                    error,
                    attempt,
                } if *id == activity_id => {
                    // Local activities carry no typed failure payload and may
                    // not declare a circuit breaker. So the error type is the
                    // legacy "Error" fallback with no structured details.
                    let result = HistoryMatch::Failed {
                        error: error.clone(),
                        attempt: *attempt,
                        error_type: "Error".to_string(),
                        details: None,
                        non_retryable: false,
                    };
                    return self.settle_terminal(scan_cursor, first_interleaved_command, result);
                }
                WorkflowEvent::LocalActivityFailed {
                    activity_id: id,
                    error,
                    attempt: _,
                    retry_delay_ms: _,
                } if *id == activity_id => {
                    failed_attempts += 1;
                    last_error = Some(error.clone());
                    // No other call claims it. A rewind to an interleaved
                    // command would else leave it for the next new command.
                    self.consumed_out_of_order_events.insert(scan_cursor);
                    scan_cursor += 1;
                }
                WorkflowEvent::ChildWorkflowSpawnedDetached { .. } => {
                    first_interleaved_command.get_or_insert(scan_cursor);
                    scan_cursor += 1;
                }
                // Signals can be ingested while a local activity is retrying.
                // A crash recovery case can write signal events first (the
                // RunLocalActivity + SignalExternalWorkflow mixed batch). Then
                // ExternalSignal events sit before the local activity's terminal
                // event. ExternalCancel/ExternalAwait triplets are likewise
                // transparent here (issue #492, issue #757). Stash them all so
                // their own matchers can find them later.
                ev if Self::is_transparent_external_event(ev) => {
                    self.stash_transparent_external_event(scan_cursor);
                    scan_cursor += 1;
                }
                ev if Self::is_update_event(ev) => {
                    scan_cursor += 1;
                }
                // Fan-out markers and deterministic side-effect captures (issue
                // #384) can be interleaved during concurrent execution. A
                // cancellable-timer arm/cancel (issue #768) is likewise
                // interleavable here (mirrors `scan_activity_terminal`). An
                // example is a concurrent `start_timer()`/`handle.cancel()`/`reset()`,
                // where a reset emits both `[TimerCancelled, TimerStarted]`.
                // Rewind without consuming, so `match_timer_arm` /
                // `match_timer_cancel` claim each later.
                WorkflowEvent::MarkerRecorded { .. }
                | WorkflowEvent::SideEffectRecorded { .. }
                | WorkflowEvent::TimerStarted { .. }
                | WorkflowEvent::TimerCancelled { .. } => {
                    first_interleaved_command.get_or_insert(scan_cursor);
                    scan_cursor += 1;
                }
                _ => break,
            }
        }

        // No LocalActivityCompleted or LocalActivityExhausted found. The worker
        // either crashed before the first attempt or between retry attempts.
        // Return InProgress so the worker can resume from the right attempt.
        if let Some(command_cursor) = first_interleaved_command {
            self.cursor = command_cursor;
            self.advance_to_next_unconsumed_event();
        } else if failed_attempts > 0 {
            // Advance the cursor past the recorded failure events so the next
            // match picks up from the right position on the next worker call.
            self.cursor = scan_cursor;
            self.advance_to_next_unconsumed_event();
        }
        HistoryMatch::LocalActivityInProgress {
            activity_id,
            failed_attempts,
            last_error,
        }
    }
}
