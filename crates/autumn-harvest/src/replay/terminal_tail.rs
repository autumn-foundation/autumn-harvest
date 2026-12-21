//! The terminal failure tail, abandoned dispatches and race reservations.

use std::collections::{HashMap, HashSet};

use super::HistoryMatcher;
use super::scan_set::EventIndexSet;
use crate::event::WorkflowEvent;
use crate::types::{ActivityExecId, ExecutionId};

impl HistoryMatcher {
    /// Index of the first event of this history's **terminal-failure tail**, or
    /// `None` if it has none (issue #952).
    ///
    /// Walks backwards from the end over events that carry no workflow command
    /// and that the workflow function never consumes. Those are operator
    /// pause/resume (#383) and post-terminal bookkeeping after a terminal event.
    /// Examples are `WorkflowRetryScheduled` from a workflow-level retry (#523)
    /// and `ChildWorkflowCascadeApplied` from a parent-close cascade (#347). It
    /// also skips a decision boundary (#1833), which follows the terminal of
    /// the last decision. If the first event it lands on is a `WorkflowFailed`,
    /// that index opens the tail.
    ///
    /// A `WorkflowRedriven` (#510) is deliberately **not** skipped: a redriven
    /// run is reopened, not failing, and keeps the narrower redrive-anchored
    /// transparency instead.
    ///
    /// Public so [`crate::testing`] can ask the same question of a snapshot's
    /// events without building a matcher — one definition, two callers.
    #[must_use]
    pub fn terminal_failure_tail_start(events: &[WorkflowEvent]) -> Option<usize> {
        let mut idx = events.len();
        while idx > 0 {
            idx -= 1;
            let event = &events[idx];
            if Self::is_command_free_bookkeeping(event) {
                continue;
            }
            // `idx > 0` guard: a history whose FIRST event is the terminal
            // failure is not a run that failed after doing something. It is a
            // truncated or corrupt export, because a real run always opens with
            // `WorkflowStarted`. Excusing everything a candidate build does
            // against such a fixture would let a malformed export pass the gate
            // unconditionally. So it keeps the pre-#952 strict treatment.
            return (idx > 0 && matches!(event, WorkflowEvent::WorkflowFailed { .. }))
                .then_some(idx);
        }
        None
    }

    /// Events that carry no workflow command and that replay never consumes:
    /// pause and resume (#383), post-terminal bookkeeping, decision
    /// boundaries (#1833) and deferred cancels (#1984).
    pub(super) const fn is_command_free_bookkeeping(event: &WorkflowEvent) -> bool {
        Self::is_pause_lifecycle_event(event)
            || Self::is_post_terminal_bookkeeping(event)
            || event.is_decision_boundary()
            // A deferred cancel (issue #1984) lands at any position and no
            // workflow command matches it.
            || matches!(event, WorkflowEvent::WorkflowCancelRequested { .. })
    }

    /// Events appended **after** a run's terminal event as durable bookkeeping.
    /// They have no workflow-command counterpart and are never consumed by the
    /// workflow function, so they cannot end a terminal-failure tail.
    const fn is_post_terminal_bookkeeping(event: &WorkflowEvent) -> bool {
        matches!(
            event,
            WorkflowEvent::WorkflowRetryScheduled { .. }
                | WorkflowEvent::ChildWorkflowCascadeApplied { .. }
        )
    }

    /// Indices of the **abandoned-dispatch records** a failing cycle wrote
    /// (issue #952).
    ///
    /// Each is an `ActivityFailed` / `ChildWorkflowFailed` carrying
    /// [`crate::event::ABANDONED_DISPATCH_REASON`], plus the preceding
    /// `ActivityScheduled` / `ChildWorkflowStarted` for the same id.
    ///
    /// `events` is the **prefix of history the caller wants scanned**: everything
    /// before the last `WorkflowRedriven` (see [`Self::new`]). So the returned
    /// indices are always valid indices into the full history too.
    ///
    /// The reason constant is the engine's own reserved marker. It is the same
    /// device as the `__signal_timeout:{seq}:{name}` timer ids (#476) and the
    /// `fan_out:{n}` markers (#601). A child terminal's `error` carries the
    /// CHILD's own author string. So for a child, the reason is matched together
    /// with the exact shape the engine writes (untyped, non-retryable). Then an
    /// author message that happens to collide keeps its genuine terminal.
    ///
    /// An activity author can also quote the reason AND match the shape (issue
    /// #1265): `ActivityFailure::non_retryable` reproduces both. The
    /// synthetic path never dispatches. It never writes `ActivityStarted` or
    /// `ActivityHeartbeat` for the id. A real attempt does. This is a
    /// structural check, not another field-value guess. A candidate activity
    /// with either event earlier in `events` keeps its genuine terminal
    /// instead of being marked transparent. History is chronological, so one
    /// forward scan sees a real start before its own first-attempt failure.
    ///
    /// See also [`Self::superseded_cycle_tail_indices`], called right after
    /// this function in [`Self::new`] (issue #1262). It covers the same
    /// failing cycle's other records: a marker, a side effect, a detached
    /// spawn, a timer arm or cancel. This function does not cover those.
    pub(super) fn abandoned_dispatch_indices(events: &[WorkflowEvent]) -> Vec<usize> {
        let mut started_activities: HashSet<ActivityExecId> = HashSet::new();
        let mut abandoned_activities: HashSet<ActivityExecId> = HashSet::new();
        let mut abandoned_children: HashSet<ExecutionId> = HashSet::new();
        let mut indices: Vec<usize> = Vec::new();
        for (i, event) in events.iter().enumerate() {
            match event {
                WorkflowEvent::ActivityStarted { activity_id, .. }
                | WorkflowEvent::ActivityHeartbeat { activity_id, .. } => {
                    started_activities.insert(*activity_id);
                }
                // An activity's `error` is the ACTIVITY author's own message,
                // exactly as a child's is. So the reason string alone is not
                // proof that the engine wrote this event. Pair it with the full
                // shape `abandoned_dispatch_events` writes: first attempt,
                // untyped `"Error"` class, non-retryable, no structured details.
                // Then a genuine activity failure that happens to return this
                // message keeps its real terminal. A redriven run does not
                // re-dispatch it and repeat its side effects. A real
                // `ActivityStarted` / `ActivityHeartbeat` for this id is the same
                // guard, checked structurally instead of by field value (issue
                // #1265).
                WorkflowEvent::ActivityFailed {
                    activity_id,
                    error,
                    attempt: 1,
                    error_type,
                    non_retryable: true,
                    details: None,
                } if error == crate::event::ABANDONED_DISPATCH_REASON
                    && error_type == "Error"
                    && !started_activities.contains(activity_id) =>
                {
                    abandoned_activities.insert(*activity_id);
                    indices.push(i);
                }
                // A child's `error` is normally the CHILD's own author-produced
                // string, so the reason alone is not proof the engine wrote this
                // event. Pair it with the exact shape the engine writes: untyped
                // and non-retryable. Then a child that coincidentally returns the
                // same message keeps its genuine terminal.
                WorkflowEvent::ChildWorkflowFailed {
                    child_id,
                    error,
                    error_type: None,
                    details: None,
                    non_retryable: Some(true),
                } if error == crate::event::ABANDONED_DISPATCH_REASON => {
                    abandoned_children.insert(*child_id);
                    indices.push(i);
                }
                _ => {}
            }
        }
        if indices.is_empty() {
            return indices;
        }
        for (i, event) in events.iter().enumerate() {
            match event {
                WorkflowEvent::ActivityScheduled { activity_id, .. }
                    if abandoned_activities.contains(activity_id) =>
                {
                    indices.push(i);
                }
                WorkflowEvent::ChildWorkflowStarted { child_id, .. }
                    if abandoned_children.contains(child_id) =>
                {
                    indices.push(i);
                }
                _ => {}
            }
        }
        indices
    }

    /// Indices of a superseded failing cycle's remaining pre-terminal
    /// records (issue #1262).
    ///
    /// [`Self::abandoned_dispatch_indices`] already covers the abandoned
    /// dispatch pairs. This function covers the rest. `worker::terminal_command_policy`
    /// classifies these as `PreTerminalEvent`: a record a failing cycle
    /// writes plainly, at its own command-emission position. It has no
    /// synthetic terminal and no completion to pair it with. Today that
    /// set is `MarkerRecorded`, `SideEffectRecorded`,
    /// `ChildWorkflowSpawnedDetached`, `TimerStarted`, and
    /// `TimerCancelled`.
    ///
    /// A decision cycle's events are contiguous. No durable wait settles
    /// mid-cycle. A wait settles only between cycles. So this walks
    /// backward from `events.len()` (the caller passes the pre-redrive
    /// prefix) and swallows a run of these events. It skips an index the
    /// caller already marked transparent, such as the terminal
    /// `WorkflowFailed` or an abandoned pair.
    ///
    /// The walk cannot cross into an earlier cycle unless that cycle's own
    /// wait already resolved. It stops at the first event that is not
    /// already transparent and not one of the kinds above. A settled
    /// completion, such as `ActivityCompleted` or `TimerFired` from an
    /// earlier arm, marks the boundary of that earlier, non-superseded
    /// cycle. Its own markers must stay positionally matchable. If the
    /// walk swallows one of those, it silently breaks `ctx.version()` and
    /// `ctx.patched()` determinism for a cycle the redrive never touched
    /// (issues #687 and #603).
    ///
    /// The function fails closed. An event that is neither already
    /// transparent nor one of the recognized kinds stops the walk at
    /// once. The function does not guess at an event kind it does not
    /// recognize; it leaves that event opaque.
    pub(super) fn superseded_cycle_tail_indices(
        events: &[WorkflowEvent],
        transparent_events: &EventIndexSet,
    ) -> Vec<usize> {
        let mut indices = Vec::new();
        let mut idx = events.len();
        while idx > 0 {
            idx -= 1;
            if transparent_events.contains(&idx) {
                continue;
            }
            match events[idx] {
                WorkflowEvent::MarkerRecorded { .. }
                | WorkflowEvent::SideEffectRecorded { .. }
                | WorkflowEvent::ChildWorkflowSpawnedDetached { .. }
                | WorkflowEvent::TimerStarted { .. }
                | WorkflowEvent::TimerCancelled { .. } => {
                    indices.push(idx);
                }
                _ => break,
            }
        }
        indices
    }

    /// Whether this history ends in a terminal failure (issue #952).
    #[must_use]
    pub const fn has_terminal_failure_tail(&self) -> bool {
        self.terminal_failure_tail.is_some()
    }

    /// Whether the cursor has consumed every pre-terminal event of a history
    /// that ends in a terminal failure — the **failing frontier** (issue #952).
    ///
    /// Past this point the recorded history says only "the run failed here". So
    /// a new command, an early return, or a park is not a divergence, because
    /// nothing is left to compare against. Callers use it to suppress
    /// strict-replay divergence reporting. It never skips a *positional* match
    /// against a real recorded event.
    #[must_use]
    pub fn at_terminal_failure_frontier(&self) -> bool {
        self.has_terminal_failure_tail() && !self.is_replaying()
    }

    /// Index of the `WorkflowCancelled` seal that ends `events`, if any.
    ///
    /// A cancel seals a run while its body waits on a signal, a timer or an
    /// activity. Postgres seals the run at once, and SQLite seals a body that
    /// does not check for the cancel. Neither records an event for the wait.
    /// So no command follows the last recorded command.
    ///
    /// Only command-free bookkeeping may follow the seal. A seal at index 0 is
    /// a truncated export, not a cancelled run, so it keeps strict treatment.
    #[must_use]
    pub fn cancel_seal_start(events: &[WorkflowEvent]) -> Option<usize> {
        let seal = events
            .iter()
            .rposition(|event| !Self::is_command_free_bookkeeping(event))?;
        (seal > 0 && matches!(events[seal], WorkflowEvent::WorkflowCancelled { .. }))
            .then_some(seal)
    }

    /// Hides the `WorkflowCancelled` seal of this history from command
    /// matching.
    ///
    /// Only a replay probe calls it. The seal and the bookkeeping after it
    /// become transparent, as the tail of a failed run does. So a body that
    /// waits at the seal meets the end of history, as it did when the run
    /// stopped. Every event before the seal still matches positionally.
    pub fn hide_cancel_seal(&mut self) {
        if let Some(seal) = Self::cancel_seal_start(&self.events) {
            for index in seal..self.events.len() {
                self.transparent_events.insert(index);
            }
            self.cancel_seal_hidden = true;
        }
    }

    /// Whether this matcher hides a `WorkflowCancelled` seal.
    #[must_use]
    pub const fn has_hidden_cancel_seal(&self) -> bool {
        self.cancel_seal_hidden
    }

    /// Whether the cursor has consumed every event before a hidden
    /// `WorkflowCancelled` seal.
    ///
    /// The body then sits where the cancel stopped the run. A park or a new
    /// command there is not a divergence, because no recorded event is left
    /// to compare it against.
    #[must_use]
    pub fn at_cancel_seal_frontier(&self) -> bool {
        self.cancel_seal_hidden && !self.is_replaying()
    }

    /// Returns whether the most recent cancellable-timer forward scan STOPPED at
    /// an unconsumed command-bearing event (issue #768).
    ///
    /// Meaningful only immediately after a [`Self::match_timer_cancel`] /
    /// [`Self::match_timer_or_cancel`] call that returned `NoMatch`. `true`
    /// means the scan was **blocked**: a divergence, because the
    /// cancel/await/fire is being emitted before a command history recorded
    /// first. `false` means the scan reached the live frontier (a legitimate new
    /// live append).
    #[must_use]
    pub const fn timer_scan_stopped_at_command(&self) -> bool {
        self.timer_scan_stopped_at_command
    }

    /// Extracts the signal name from a signal-or-deadline race timer ID.
    ///
    /// The ID follows issue #476's `__signal_timeout:{seq}:{signal_name}`
    /// convention. Returns `None` if `timer_id` is not one of these internal
    /// race timers.
    pub(super) fn signal_timeout_race_name(timer_id: &str) -> Option<&str> {
        timer_id
            .strip_prefix("__signal_timeout:")?
            .split_once(':')
            .map(|(_seq, name)| name)
    }

    /// One-time index build (issue #546).
    ///
    /// It marks exactly which `SignalReceived` indices are reserved for an
    /// open signal-or-deadline race (issue #476) for their name. See
    /// [`Self::race_reserved_signal_events`] for the full rationale.
    pub(super) fn build_race_reserved_signal_events(events: &[WorkflowEvent]) -> HashSet<usize> {
        let mut race_reserved_signal_events: HashSet<usize> = HashSet::new();
        // signal_name -> currently-open race timer_ids for that name.
        let mut open_race_timers: HashMap<&str, Vec<&str>> = HashMap::new();

        for (idx, event) in events.iter().enumerate() {
            match event {
                WorkflowEvent::SignalReceived { signal_name, .. } => {
                    if let Some(timers) = open_race_timers.get_mut(signal_name.as_str())
                        && !timers.is_empty()
                    {
                        race_reserved_signal_events.insert(idx);
                        // This signal resolves the OLDEST still-open race for
                        // this name. Its `match_signal_or_timer` scan started
                        // first in code-execution order, so it is the first to
                        // consume an available occurrence. `open_race_timers`
                        // is in TimerStarted encounter order. Remove only
                        // that ONE race. With concurrent same-name races (two
                        // overlapping `receive_signal_timeout` calls), a later
                        // race still needs its OWN future occurrence. Closing
                        // every open race here would let a push handler steal
                        // it (PR #890).
                        timers.remove(0);
                    }
                }
                WorkflowEvent::TimerStarted { timer_id, .. } => {
                    if let Some(name) = Self::signal_timeout_race_name(timer_id.as_str()) {
                        open_race_timers
                            .entry(name)
                            .or_default()
                            .push(timer_id.as_str());
                    }
                }
                WorkflowEvent::TimerFired { timer_id } => {
                    if let Some(name) = Self::signal_timeout_race_name(timer_id.as_str())
                        && let Some(timers) = open_race_timers.get_mut(name)
                    {
                        timers.retain(|id| *id != timer_id.as_str());
                    }
                }
                _ => {}
            }
        }

        race_reserved_signal_events
    }
}
