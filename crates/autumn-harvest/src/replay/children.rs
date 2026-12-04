//! Child workflow matching and the child or timer race.

use serde_json::Value;

use super::HistoryMatcher;
use super::matches::{ChildOrTimerMatch, HistoryMatch};
use crate::event::WorkflowEvent;
use crate::types::{ActivityExecId, ExecutionId, ParentClosePolicy};

impl HistoryMatcher {
    /// Match a child workflow command against history.
    ///
    /// Expects `ChildWorkflowStarted { workflow_name }` at cursor, then scans for
    /// a terminal `ChildWorkflowCompleted` or `ChildWorkflowFailed` with the same
    /// `child_id`.
    pub fn match_child_workflow(&mut self, workflow_name: &str, input: &Value) -> HistoryMatch {
        if !self.prepare_match() {
            return HistoryMatch::NoMatch;
        }

        let start_cursor = self.cursor;
        let WorkflowEvent::ChildWorkflowStarted {
            child_id,
            workflow_name: recorded_name,
            input: recorded_input,
        } = &self.events[self.cursor]
        else {
            return HistoryMatch::Diverged {
                expected: format!("ChildWorkflowStarted({workflow_name})"),
                actual: Self::actual_event_name(&self.events[self.cursor]),

                event_index: i32::try_from(self.cursor).ok(),
            };
        };
        let child_id = *child_id;

        if recorded_name != workflow_name {
            return HistoryMatch::Diverged {
                expected: format!("ChildWorkflowStarted({workflow_name})"),
                actual: format!("ChildWorkflowStarted({recorded_name})"),

                event_index: i32::try_from(self.cursor).ok(),
            };
        }
        if recorded_input != input {
            return HistoryMatch::Diverged {
                expected: format!("ChildWorkflowInput({input})"),
                actual: format!("ChildWorkflowInput({recorded_input})"),

                event_index: i32::try_from(self.cursor).ok(),
            };
        }

        let terminal = self.find_child_terminal(child_id, self.cursor + 1);
        if let Some(scan_cursor) = terminal {
            match &self.events[scan_cursor] {
                WorkflowEvent::ChildWorkflowCompleted {
                    child_id: id,
                    output,
                } if *id == child_id => {
                    let output = output.clone();
                    self.consumed_out_of_order_events.insert(scan_cursor);
                    self.cursor = start_cursor + 1;
                    self.advance_to_next_unconsumed_event();
                    return HistoryMatch::Matched { output };
                }
                WorkflowEvent::ChildWorkflowFailed {
                    child_id: id,
                    error,
                    error_type,
                    details,
                    non_retryable,
                } if *id == child_id => {
                    // Carry the child's typed failure fields (issue #767) through
                    // to the parent's `HistoryMatch::Failed`. A legacy / untyped
                    // child failure decodes to the `"Error"` sentinel with no
                    // details and `non_retryable = false`.
                    let error = error.clone();
                    let error_type = error_type.clone().unwrap_or_else(|| "Error".to_string());
                    let details = details.clone();
                    let non_retryable = non_retryable.unwrap_or(false);
                    self.consumed_out_of_order_events.insert(scan_cursor);
                    self.cursor = start_cursor + 1;
                    self.advance_to_next_unconsumed_event();
                    return HistoryMatch::Failed {
                        error,
                        attempt: 1,
                        error_type,
                        details,
                        non_retryable,
                    };
                }
                _ => unreachable!("`find_child_terminal` returns a terminal of the child"),
            }
        }

        // The start event was found and name+input matched, but the terminal
        // has not arrived yet.  This is the normal state when the parent wakes
        // after one of several parallel children completes while this child is
        // still running.  Return ChildInProgress so the caller can re-emit a
        // StartChildWorkflow command with the existing child_id rather than
        // treating the incomplete history as a non-determinism error.
        self.cursor = start_cursor + 1;
        self.advance_to_next_unconsumed_event();
        HistoryMatch::ChildInProgress { child_id }
    }

    /// The first terminal event of `child_id` at or after `from`.
    ///
    /// The scan does not skip a consumed terminal. The old scan did not skip
    /// one either, so replay semantics stay the same. It walks events one by
    /// one, and in a wide fan-out it moves to the scan index (issue #2338).
    /// A child fan-out then costs about O(N log N), not O(N²).
    fn find_child_terminal(&mut self, child_id: ExecutionId, from: usize) -> Option<usize> {
        let len = self.events.len();
        let mut at = from;
        // The cursor goes back to the start after the scan, so a later scan
        // walks these events again. The scan therefore needs no interleaved
        // command to leave its walk.
        while at < len && !self.leaves_walk(at - from, true) {
            // The scaling test counts these steps. Keep the count.
            #[cfg(test)]
            crate::activity_scan_index::steps::count();
            if let WorkflowEvent::ChildWorkflowCompleted { child_id: id, .. }
            | WorkflowEvent::ChildWorkflowFailed { child_id: id, .. } = &self.events[at]
                && *id == child_id
            {
                self.activity_scan_index.note_walk(at - from);
                return Some(at);
            }
            at += 1;
        }
        self.activity_scan_index.note_walk(at - from);
        if at >= len {
            return None;
        }
        self.activity_scan_index
            .extend(&self.events, Self::activity_scan_role);
        // A cut view hides the tail, so no position at or past `len` counts.
        self.activity_scan_index
            .first_child_terminal(child_id, at)
            .filter(|&p| p < len)
    }

    /// Settle a child-vs-deadline race won by the child (issue #779).
    ///
    /// Marks the winning child terminal consumed (it is matched out of order).
    /// If the race's deadline `TimerFired` was recorded after the child won, it
    /// strays that event. Then a later match does not diverge against it, and
    /// the strict unconsumed check passes. Last, it advances the cursor.
    /// Mirrors [`Self::settle_race_signal_won`] with the winner role swapped
    /// from a signal to a child terminal.
    fn settle_race_child_won(
        &mut self,
        terminal_pos: usize,
        resume_pos: usize,
        first_interleaved_command: Option<usize>,
        timer_id: &str,
    ) {
        self.consumed_out_of_order_events.insert(terminal_pos);
        let mut fired_scan = terminal_pos + 1;
        while fired_scan < self.events.len() {
            if !self.is_consumed(fired_scan)
                && let WorkflowEvent::TimerFired { timer_id: id } = &self.events[fired_scan]
                && id.as_str() == timer_id
            {
                self.consumed_out_of_order_events.insert(fired_scan);
                break;
            }
            fired_scan += 1;
        }
        // Intentional divergence from `settle_race_signal_won`, which resumes at
        // `signal_pos + 1` (just past the winning signal). Here the child/timer
        // start pair was matched positionally. So the cursor rewinds to
        // `resume_pos`, the first event after the started pair. Then
        // `advance_to_next_unconsumed_event` skips the just-consumed winning
        // terminal (marked above) plus any consumed interleaved events. Verified
        // equivalent: the winning terminal is `consumed_out_of_order_events`, so
        // both forms land the cursor at the same next-unconsumed event.
        self.cursor = first_interleaved_command.unwrap_or(resume_pos);
        self.advance_to_next_unconsumed_event();
    }

    /// Scan forward from `from` for the losing child's terminal
    /// (`ChildWorkflowCompleted`/`ChildWorkflowFailed` with `child_id`) after a
    /// deadline timer won the race (issue #779). Marks it consumed (a losing
    /// child terminal is deliverable to nobody, so it must be transparent to
    /// [`Self::has_non_lifecycle_unconsumed`]) and returns whether it was found.
    fn consume_loser_child_terminal(&mut self, from: usize, child_id: ExecutionId) -> bool {
        let mut scan = from;
        while scan < self.events.len() {
            if !self.is_consumed(scan)
                && matches!(
                    &self.events[scan],
                    WorkflowEvent::ChildWorkflowCompleted { child_id: id, .. }
                        | WorkflowEvent::ChildWorkflowFailed { child_id: id, .. }
                        if *id == child_id
                )
            {
                self.consumed_out_of_order_events.insert(scan);
                return true;
            }
            scan += 1;
        }
        false
    }

    /// Consumes the in-flight loser events of a `ctx.race()` (issue #600).
    ///
    /// A race records its winner on the first resolving cycle (the else branch
    /// of `WorkflowContext::settle_race`). This call then advances the matcher
    /// cursor past the loser events. So a follow-on positional command in the
    /// SAME decision cycle lands cleanly (issue #1126).
    ///
    /// The winner's own `match_activity` already consumed its terminal (and
    /// its own `ActivityStarted`). The loser branches resolved as
    /// `ActivityInProgress` this cycle. Their synthetic `ActivityFailed` (from
    /// the pending `CancelRaceLosers` command) is appended only at *persist*
    /// time, so this cycle's matcher cannot see it. So their in-flight
    /// `ActivityStarted` / `ActivityHeartbeat` stay unconsumed, straddling the
    /// cursor. So, defensively, does a losing child's `ChildWorkflowStarted`.
    /// Without consuming them, the next positional `match_*` call diverges on
    /// the leftover event -> nd-block.
    ///
    /// Consumes ONLY events of the given loser ids. So it is safe under
    /// `futures::join!(race1, race2)` interleaving: a sibling race's events
    /// stay untouched. Called ONLY on the first winner-recording cycle. Later
    /// replays take `settle_race`'s `peek_u64_marker` branch, where each loser
    /// resolves via its recorded terminal. Everything is then already
    /// positioned correctly, so this is never invoked then.
    pub(crate) fn consume_race_loser_frontier(
        &mut self,
        loser_activity_ids: &[ActivityExecId],
        loser_child_ids: &[ExecutionId],
    ) {
        if loser_activity_ids.is_empty() && loser_child_ids.is_empty() {
            return;
        }
        let mut scan = self.cursor;
        while scan < self.events.len() {
            if !self.is_consumed(scan) {
                match &self.events[scan] {
                    WorkflowEvent::ActivityStarted { activity_id, .. }
                    | WorkflowEvent::ActivityHeartbeat { activity_id, .. }
                        if loser_activity_ids.contains(activity_id) =>
                    {
                        self.consumed_out_of_order_events.insert(scan);
                    }
                    // Defensive: a losing CHILD branch resolves as
                    // `ChildInProgress`. Its `match_child_workflow` already
                    // advances the cursor PAST the child's own
                    // `ChildWorkflowStarted`. A child has no separate started
                    // event to strand the way an activity does. So in practice
                    // this arm is unreachable today. It stays so a future
                    // child-race shape that leaves a child's start unconsumed
                    // gets the same in-cycle consume, not an nd-block.
                    WorkflowEvent::ChildWorkflowStarted { child_id, .. }
                        if loser_child_ids.contains(child_id) =>
                    {
                        self.consumed_out_of_order_events.insert(scan);
                    }
                    _ => {}
                }
            }
            scan += 1;
        }
        self.advance_to_next_unconsumed_event();
    }

    /// Read-only peek: does a recorded `ChildWorkflowStarted` already sit at the
    /// cursor a [`Self::match_child_or_timer`] call would land on (issue #779)?
    ///
    /// [`crate::context::WorkflowContext::spawn_child_workflow_timeout`] calls
    /// it *before* `match_child_or_timer`. It decides whether this call is a
    /// **fresh dispatch** (no recorded child-timeout start yet), so the
    /// payload-cap pre-check can run first. This mirrors the fan-out's
    /// [`peek_fan_out_count`](crate::context::WorkflowContext) marker peek. A
    /// live over-cap call never dispatches the child, so no child/timer events
    /// are recorded. On replay of that history, the matcher would otherwise see
    /// the next real event (`WorkflowFailed`, or a caught-and-continued
    /// activity) at the cursor. It would report a spurious non-determinism
    /// instead of reproducing the same `PayloadTooLarge`. Gating the cap check
    /// to a fresh dispatch also keeps an already-recorded child (under-cap at
    /// record time) from being re-judged against a possibly-changed cap.
    ///
    /// It never mutates the cursor and never consumes anything.
    /// `match_child_or_timer` remains the sole authority for resolving the race.
    /// The skip set mirrors [`Self::drain_early_signals`]. So the peek agrees
    /// with where the real match lands, even when signals or update events
    /// precede the recorded child start.
    ///
    /// The recorded start is **fingerprinted by `expected_timer_id`**. That is
    /// the call's `__child_timeout:{seq}:{name}` deadline timer. It is unique
    /// per call site, because `seq` is a burned per-context counter. A caught
    /// over-cap call records **nothing**. Without the fingerprint, it would peek
    /// the *next* child-timeout call's `ChildWorkflowStarted` at the cursor. It
    /// would wrongly conclude it was already dispatched and skip its own
    /// payload-cap re-check. It would then diverge (spurious non-determinism)
    /// instead of reproducing the same `PayloadTooLarge`. The fan-out's
    /// seq-keyed `fan_out:{seq}` marker peek works the same way. It keeps a
    /// caught call from being miscredited the *following* call's marker (issue
    /// #779).
    #[must_use]
    pub(crate) fn peek_child_start_at_cursor(&self, expected_timer_id: &str) -> bool {
        // Advance `cursor` past consumed indices and the leading run of
        // early-drainable signal / external-signal / external-cancel / update
        // events. `prepare_match` -> `drain_early_signals` does exactly the
        // same before it reads the structural event at the cursor. Returns
        // `false` when the history end is reached without a structural event.
        let skip_to_structural = |cursor: &mut usize| -> bool {
            while *cursor < self.events.len() {
                let ev = &self.events[*cursor];
                if self.is_consumed(*cursor)
                    || matches!(
                        ev,
                        WorkflowEvent::SignalReceived { .. }
                            | WorkflowEvent::ExternalSignalRequested { .. }
                            | WorkflowEvent::ExternalSignalDelivered { .. }
                            | WorkflowEvent::ExternalSignalFailed { .. }
                            | WorkflowEvent::ExternalCancelRequested { .. }
                            | WorkflowEvent::ExternalCancelDelivered { .. }
                            | WorkflowEvent::ExternalCancelFailed { .. }
                            | WorkflowEvent::ExternalAwaitRequested { .. }
                            | WorkflowEvent::ExternalAwaitResolved { .. }
                            | WorkflowEvent::ExternalAwaitFailed { .. }
                    )
                    || Self::is_update_event(ev)
                {
                    *cursor += 1;
                    continue;
                }
                return true;
            }
            false
        };

        let mut cursor = self.cursor;
        if !skip_to_structural(&mut cursor) {
            return false;
        }
        // The structural event at the cursor must be a ChildWorkflowStarted...
        if !matches!(
            self.events[cursor],
            WorkflowEvent::ChildWorkflowStarted { .. }
        ) {
            return false;
        }
        // ...immediately followed by THIS call's deadline TimerStarted. The worker
        // persists the `[ChildWorkflowStarted, TimerStarted]` pair adjacently in
        // one transaction, so the fingerprint check lands on the correct pair.
        cursor += 1;
        if !skip_to_structural(&mut cursor) {
            return false;
        }
        matches!(
            &self.events[cursor],
            WorkflowEvent::TimerStarted { timer_id, .. } if timer_id.as_str() == expected_timer_id
        )
    }

    /// Match a child-workflow-vs-deadline race against history (issue #779).
    ///
    /// Mirrors [`Self::match_signal_or_timer`] with the winner/loser roles
    /// swapped: a child terminal (`ChildWorkflowCompleted`/`ChildWorkflowFailed`)
    /// is the winner and `TimerFired` is the loser, or vice versa. The race
    /// composes the existing child-workflow and timer events — no new event
    /// variant. The winner is the resolution event that appears **first in
    /// recorded history**.
    ///
    /// Positional invariant: the worker persists `ChildWorkflowStarted`
    /// immediately followed by `TimerStarted` in one transaction. So both are
    /// matched positionally (Diverge on mismatch) before the forward scan for
    /// the first resolution event. Interleaved concurrent-sibling events are
    /// stashed / rewound exactly as in [`Self::match_signal_or_timer`].
    #[allow(clippy::too_many_lines)]
    pub fn match_child_or_timer(
        &mut self,
        workflow_name: &str,
        input: &Value,
        timer_id: &str,
        expected_duration: Option<u64>,
    ) -> ChildOrTimerMatch {
        if !self.prepare_match() {
            return ChildOrTimerMatch::NoMatch;
        }

        let child_pos = self.cursor;
        let WorkflowEvent::ChildWorkflowStarted {
            child_id,
            workflow_name: recorded_name,
            input: recorded_input,
        } = &self.events[self.cursor]
        else {
            return ChildOrTimerMatch::Diverged {
                expected: format!("ChildWorkflowStarted({workflow_name})"),
                actual: Self::actual_event_name(&self.events[self.cursor]),
                event_index: i32::try_from(self.cursor).ok(),
            };
        };
        let child_id = *child_id;
        if recorded_name != workflow_name {
            return ChildOrTimerMatch::Diverged {
                expected: format!("ChildWorkflowStarted({workflow_name})"),
                actual: format!("ChildWorkflowStarted({recorded_name})"),
                event_index: i32::try_from(self.cursor).ok(),
            };
        }
        if recorded_input != input {
            return ChildOrTimerMatch::Diverged {
                expected: format!("ChildWorkflowInput({input})"),
                actual: format!("ChildWorkflowInput({recorded_input})"),
                event_index: i32::try_from(self.cursor).ok(),
            };
        }

        // The deadline timer must be recorded immediately after the child start
        // (both appended in one worker transaction).
        let timer_pos = child_pos + 1;
        let Some(WorkflowEvent::TimerStarted {
            timer_id: recorded_id,
            duration_secs: recorded_duration,
        }) = self.events.get(timer_pos)
        else {
            let actual = self
                .events
                .get(timer_pos)
                .map_or_else(|| "<end of history>".to_string(), Self::actual_event_name);
            return ChildOrTimerMatch::Diverged {
                expected: format!("TimerStarted({timer_id})"),
                actual,
                event_index: i32::try_from(timer_pos).ok(),
            };
        };
        if recorded_id.as_str() != timer_id {
            return ChildOrTimerMatch::Diverged {
                expected: format!("TimerStarted({timer_id})"),
                actual: format!("TimerStarted({recorded_id})"),
                event_index: i32::try_from(timer_pos).ok(),
            };
        }
        if let Some(expected) = expected_duration
            && *recorded_duration != expected
        {
            return ChildOrTimerMatch::Diverged {
                expected: format!("TimerStarted({timer_id}, duration={expected}s)"),
                actual: format!("TimerStarted({recorded_id}, duration={recorded_duration}s)"),
                event_index: i32::try_from(timer_pos).ok(),
            };
        }

        // Advance past the started pair, then scan for the first resolution.
        let resume_pos = timer_pos + 1;
        let mut scan_cursor = resume_pos;
        let mut first_interleaved_command = None;

        while scan_cursor < self.events.len() {
            if self.is_consumed(scan_cursor) {
                scan_cursor += 1;
                continue;
            }

            match &self.events[scan_cursor] {
                // Child wins: its terminal was recorded before the deadline fired.
                WorkflowEvent::ChildWorkflowCompleted {
                    child_id: id,
                    output,
                } if *id == child_id => {
                    let output = output.clone();
                    self.settle_race_child_won(
                        scan_cursor,
                        resume_pos,
                        first_interleaved_command,
                        timer_id,
                    );
                    return ChildOrTimerMatch::ChildCompleted { output };
                }
                WorkflowEvent::ChildWorkflowFailed {
                    child_id: id,
                    error,
                    error_type,
                    details,
                    non_retryable,
                } if *id == child_id => {
                    // Carry the child's typed failure fields (issue #767); a
                    // legacy / untyped child failure decodes to the `"Error"`
                    // sentinel — identical to `match_child_workflow`.
                    let error = error.clone();
                    let error_type = error_type.clone().unwrap_or_else(|| "Error".to_string());
                    let details = details.clone();
                    let non_retryable = non_retryable.unwrap_or(false);
                    self.settle_race_child_won(
                        scan_cursor,
                        resume_pos,
                        first_interleaved_command,
                        timer_id,
                    );
                    return ChildOrTimerMatch::ChildFailed {
                        error,
                        error_type,
                        details,
                        non_retryable,
                    };
                }

                // Timer wins: the deadline fired before the child terminated.
                WorkflowEvent::TimerFired { timer_id: id } if id.as_str() == timer_id => {
                    // A loser child terminal recorded after the fire (the
                    // synthetic `ChildWorkflowFailed` from the race-loser
                    // cancellation) is deliverable to nobody. So consume it and
                    // report `child_already_terminal`. Then the caller pushes
                    // `CancelRaceLosers` only on the one live cycle the child is
                    // still running.
                    let child_already_terminal =
                        self.consume_loser_child_terminal(scan_cursor + 1, child_id);
                    if let Some(command_cursor) = first_interleaved_command {
                        self.consumed_out_of_order_events.insert(scan_cursor);
                        self.cursor = command_cursor;
                    } else {
                        self.cursor = scan_cursor + 1;
                    }
                    self.advance_to_next_unconsumed_event();
                    return ChildOrTimerMatch::TimerFired {
                        child_id,
                        child_already_terminal,
                    };
                }

                // Concurrent sibling commands (tokio::join!) can interleave with
                // the pending race. Keep the first as the next replay cursor and
                // scan past it so a resolution recorded later is still found.
                WorkflowEvent::ChildWorkflowStarted { .. }
                | WorkflowEvent::ChildWorkflowSpawnedDetached { .. }
                | WorkflowEvent::ActivityScheduled { .. }
                | WorkflowEvent::LocalActivityScheduled { .. }
                | WorkflowEvent::MarkerRecorded { .. }
                | WorkflowEvent::SideEffectRecorded { .. }
                | WorkflowEvent::TimerStarted { .. }
                | WorkflowEvent::TimerCancelled { .. } => {
                    first_interleaved_command.get_or_insert(scan_cursor);
                    scan_cursor += 1;
                }

                // Signals arriving while the race is pending are stashed for
                // later signal waits.
                WorkflowEvent::SignalReceived { .. } => {
                    self.stash_transparent_external_event(scan_cursor);
                    scan_cursor += 1;
                }

                ev if Self::is_update_event(ev) => {
                    scan_cursor += 1;
                }

                // Progress and terminal events of concurrent siblings (foreign
                // timer fires, terminals of other children) are transparent to
                // the race scan. Their own matchers consume them after a rewind.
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

                // ExternalSignal event triplets can be interleaved, and
                // ExternalCancel/ExternalAwait triplets are likewise
                // transparent to the race scan (issue #492, issue #757).
                // Stash them for their own matchers.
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

        // Both started but neither resolution event is recorded yet. Rewind to
        // the first interleaved command so a concurrent sibling's matcher still
        // finds its own events.
        self.cursor = first_interleaved_command.unwrap_or(resume_pos);
        self.advance_to_next_unconsumed_event();
        ChildOrTimerMatch::InProgress { child_id }
    }

    /// Match a detached child workflow spawn against history.
    ///
    /// Expects `ChildWorkflowSpawnedDetached { workflow_name, input,
    /// parent_close_policy }` at the current cursor position. Returns the
    /// recorded `child_id` so the workflow function gets back the same
    /// [`ExecutionId`] across replay cycles.
    ///
    /// Returns:
    /// - `DetachedChildSpawned { child_id }` when the event matches
    /// - `NoMatch` when the cursor is past the end of history (new live spawn)
    /// - `Diverged` when the event at cursor is not the expected spawn event
    pub fn match_detached_child_spawn(
        &mut self,
        workflow_name: &str,
        input: &Value,
        parent_close_policy: ParentClosePolicy,
    ) -> HistoryMatch {
        if !self.prepare_match() {
            return HistoryMatch::NoMatch;
        }

        match &self.events[self.cursor] {
            WorkflowEvent::ChildWorkflowSpawnedDetached {
                child_id,
                workflow_name: recorded_name,
                input: recorded_input,
                parent_close_policy: recorded_policy,
            } => {
                if recorded_name != workflow_name {
                    return HistoryMatch::Diverged {
                        expected: format!("ChildWorkflowSpawnedDetached({workflow_name})"),
                        actual: format!("ChildWorkflowSpawnedDetached({recorded_name})"),

                        event_index: i32::try_from(self.cursor).ok(),
                    };
                }
                if recorded_input != input {
                    return HistoryMatch::Diverged {
                        expected: format!("DetachedChildWorkflowInput({input})"),
                        actual: format!("DetachedChildWorkflowInput({recorded_input})"),

                        event_index: i32::try_from(self.cursor).ok(),
                    };
                }
                if *recorded_policy != parent_close_policy {
                    return HistoryMatch::Diverged {
                        expected: format!(
                            "DetachedChildWorkflowPolicy({})",
                            parent_close_policy.as_str()
                        ),
                        actual: format!(
                            "DetachedChildWorkflowPolicy({})",
                            recorded_policy.as_str()
                        ),

                        event_index: i32::try_from(self.cursor).ok(),
                    };
                }
                let child_id = *child_id;
                self.cursor += 1;
                self.advance_to_next_unconsumed_event();
                HistoryMatch::DetachedChildSpawned { child_id }
            }
            other => HistoryMatch::Diverged {
                expected: format!("ChildWorkflowSpawnedDetached({workflow_name})"),
                actual: Self::actual_event_name(other),

                event_index: i32::try_from(self.cursor).ok(),
            },
        }
    }
}
