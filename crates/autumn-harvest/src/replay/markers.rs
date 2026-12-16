//! Saga, fan-out, u64, session and named markers.

use serde_json::Value;

use super::HistoryMatcher;
use super::matches::{HistoryMatch, SagaMarkerMatch};
use crate::event::WorkflowEvent;

impl HistoryMatcher {
    // ── Saga compensation markers (issue #801) ────────────────────────────

    /// Match a saga compensation dedup marker (`saga_compensated:{seq}` or
    /// `saga_compensation_failed:{seq}`) against recorded history.
    ///
    /// Clones [`Self::match_patch_marker`]'s tolerant scan discipline. That
    /// mechanism exists precisely to retrofit markers into an existing API
    /// without breaking already-recorded histories. It adds two saga-specific
    /// tolerances: a distinguishable drained-signal frontier, and transparency
    /// to command-less `WorkflowCancelled` lifecycle events.
    ///
    /// 1. Past the end of cursor-based history →
    ///    [`SagaMarkerMatch::LiveFrontier`]. The caller records a fresh
    ///    marker and emits the counter (the exactly-once point).
    /// 2. After draining early signal events, if only stashed signal events
    ///    remained → [`SagaMarkerMatch::DrainedSignalFrontier`]. This is a
    ///    recorded position. The caller decides whether to record, keyed to the
    ///    unwind's disposition (see the variant docs).
    /// 3. A `MarkerRecorded` at the cursor with exactly `marker_name` →
    ///    consume it, return [`SagaMarkerMatch::Recorded`].
    /// 4. Otherwise, a bounded non-destructive lookahead skips
    ///    `WorkflowCancelled` lifecycle events. Those have no workflow-command
    ///    counterpart, and no other matcher consumes them. Otherwise they would
    ///    permanently hide the frontier from the cancel-and-compensate
    ///    pattern. The lookahead also skips any `SignalReceived` recorded
    ///    behind them, which `drain_early_signals` cannot reach. Then:
    ///    - exactly `marker_name` found → consume it **out-of-order** and
    ///      return [`SagaMarkerMatch::Recorded`]. This mirrors
    ///      [`Self::deprecate_patch`]'s mechanism. The cursor is untouched, so
    ///      every other match is unaffected.
    ///    - the frontier reached past only cancellation events →
    ///      [`SagaMarkerMatch::LiveFrontier`] (countable: the
    ///      cancel-and-compensate unwind IS the live frontier).
    ///    - the frontier reached but a trailing signal was skipped →
    ///      [`SagaMarkerMatch::DrainedSignalFrontier`] (same conservative
    ///      treatment as arm 2).
    ///    - any other event → [`SagaMarkerMatch::Absent`], cursor untouched.
    ///      This is the backward-compat arm. A pre-#801 history mid-unwind
    ///      holds the first compensation's `ActivityScheduled` here. A
    ///      full-history replay of a terminal run holds its terminal event.
    ///      Both must proceed unharmed: no divergence, no emission, no
    ///      marker.
    pub fn match_saga_marker(&mut self, marker_name: &str) -> SagaMarkerMatch {
        self.advance_to_next_unconsumed_event();

        // Check BEFORE draining: if already past cursor-based history, this
        // is a genuinely new unwind → the caller records a fresh marker.
        if !self.is_replaying() {
            return SagaMarkerMatch::LiveFrontier;
        }

        // Now safe to drain ExternalSignal events that may precede this
        // marker in a mixed batch.
        self.drain_early_signals();

        // After draining: if the cursor is past the end, only stashed signal
        // events were the remaining history. Report the drained-signal
        // frontier, and let the caller resolve it against the unwind's
        // disposition.
        if !self.is_replaying() {
            return SagaMarkerMatch::DrainedSignalFrontier;
        }

        // Fast path: the marker sits exactly at the cursor — consume it in
        // place (identical cursor-advance semantics to match_patch_marker).
        if let WorkflowEvent::MarkerRecorded { name, .. } = &self.events[self.cursor]
            && *name == marker_name
        {
            self.cursor += 1;
            self.advance_to_next_unconsumed_event();
            return SagaMarkerMatch::Recorded;
        }

        // Tolerant lookahead past command-less cancellation lifecycle events
        // (and signals recorded behind them). Non-destructive except for the
        // exact-marker hit, which is consumed out-of-order.
        let mut scan = self.cursor;
        let mut skipped_signal = false;
        while scan < self.events.len() {
            if self.is_consumed(scan) {
                scan += 1;
                continue;
            }
            match &self.events[scan] {
                // A command-less `WorkflowCancelled`, or a cancellable-timer
                // arm/cancel (issue #768) interleaved in a compensation cycle, is
                // transparent to the saga marker scan. A `reset()` records
                // `[TimerCancelled, TimerStarted]`, so BOTH are skipped for
                // symmetry. Stopping on the re-arm would wrongly return `Absent`
                // (issue #768). Left unconsumed so `match_timer_cancel`
                // / `match_timer_arm` claim them later.
                WorkflowEvent::WorkflowCancelled { .. }
                | WorkflowEvent::TimerCancelled { .. }
                | WorkflowEvent::TimerStarted { .. } => {
                    scan += 1;
                }
                WorkflowEvent::SignalReceived { .. } => {
                    skipped_signal = true;
                    scan += 1;
                }
                WorkflowEvent::MarkerRecorded { name, .. } if *name == marker_name => {
                    self.consumed_out_of_order_events.insert(scan);
                    return SagaMarkerMatch::Recorded;
                }
                // Any other event — pre-#801 history mid-unwind, a terminal
                // event of a fully-recorded run, or an unwind entered with
                // unconsumed events at the cursor. Do not touch anything.
                _ => return SagaMarkerMatch::Absent,
            }
        }
        if skipped_signal {
            SagaMarkerMatch::DrainedSignalFrontier
        } else {
            // Only cancellation events separate the cursor from the
            // frontier — the cancel-and-compensate pattern's live unwind.
            SagaMarkerMatch::LiveFrontier
        }
    }

    // ── Fan-out / parallel activities (issue #359) ───────────────────────────

    /// Match the count marker for a fan-out group against history.
    ///
    /// On the **first live execution** (past end of history) returns
    /// [`HistoryMatch::NoMatch`] so the caller can emit a `RecordMarker`
    /// command for replay.
    ///
    /// During **replay** expects a `MarkerRecorded { name: "fan_out:{seq}", … }`
    /// event at the current cursor. Returns:
    ///
    /// - [`HistoryMatch::Matched`] — marker found and recorded count equals `count`.
    /// - [`HistoryMatch::Diverged`] — recorded count differs from `count`
    ///   (non-deterministic collection resize detected), or a different event
    ///   type was at this cursor position.
    /// - [`HistoryMatch::NoMatch`] — past end of history (live execution).
    pub fn match_fan_out_marker(&mut self, seq: u32, count: usize) -> HistoryMatch {
        let marker_name = format!("fan_out:{seq}");
        if !self.prepare_match() {
            return HistoryMatch::NoMatch;
        }

        match &self.events[self.cursor] {
            WorkflowEvent::MarkerRecorded { name, details } if *name == marker_name => {
                let recorded_count = details
                    .as_u64()
                    .and_then(|n| usize::try_from(n).ok())
                    .unwrap_or(0);
                if recorded_count == count {
                    self.cursor += 1;
                    self.advance_to_next_unconsumed_event();
                    HistoryMatch::Matched {
                        output: serde_json::json!(count),
                    }
                } else {
                    HistoryMatch::Diverged {
                        expected: format!("fan_out:{seq}(count={recorded_count})"),
                        actual: format!("fan_out:{seq}(count={count})"),

                        event_index: i32::try_from(self.cursor).ok(),
                    }
                }
            }
            other => HistoryMatch::Diverged {
                expected: format!("MarkerRecorded({marker_name})"),
                actual: Self::actual_event_name(other),

                event_index: i32::try_from(self.cursor).ok(),
            },
        }
    }

    /// Match a `MarkerRecorded` event carrying a single `u64` payload at the
    /// current cursor position, keyed by an arbitrary caller-supplied name.
    ///
    /// Generalizes [`Self::match_fan_out_marker`]'s count-verification shape
    /// for any `u64`-valued marker. `WorkflowContext::race` (issue #600) uses
    /// it to record and verify the race's branch count (the "open" marker) and
    /// its winning branch index (the "winner" marker). This mirrors the fan-out
    /// marker idiom without a new event variant.
    ///
    /// Returns:
    /// - [`HistoryMatch::Matched`] — marker found and recorded value equals `expected`.
    /// - [`HistoryMatch::Diverged`] — recorded value differs from `expected`,
    ///   or a different event type was at this cursor position.
    /// - [`HistoryMatch::NoMatch`] — past end of history (live execution).
    pub fn match_u64_marker(&mut self, marker_name: &str, expected: u64) -> HistoryMatch {
        if !self.prepare_match() {
            return HistoryMatch::NoMatch;
        }

        match &self.events[self.cursor] {
            WorkflowEvent::MarkerRecorded { name, details } if name == marker_name => {
                let recorded = details.as_u64();
                if recorded == Some(expected) {
                    self.cursor += 1;
                    self.advance_to_next_unconsumed_event();
                    HistoryMatch::Matched {
                        output: serde_json::json!(expected),
                    }
                } else {
                    HistoryMatch::Diverged {
                        expected: format!("MarkerRecorded({marker_name}, {expected})"),
                        actual: format!("MarkerRecorded({marker_name}, {recorded:?})"),

                        event_index: i32::try_from(self.cursor).ok(),
                    }
                }
            }
            other => HistoryMatch::Diverged {
                expected: format!("MarkerRecorded({marker_name})"),
                actual: Self::actual_event_name(other),

                event_index: i32::try_from(self.cursor).ok(),
            },
        }
    }

    // ── Worker sessions (issue #606) ─────────────────────────────────────────

    /// Match (or discover) a worker-session identity marker at the current
    /// cursor position.
    ///
    /// A worker session's identity ([`crate::types::SessionId`]) is a
    /// randomly generated UUID, recorded once via `MarkerRecorded { name:
    /// "session:{seq}", details: <uuid string> }` on the session's first live
    /// dispatch. [`Self::match_fan_out_marker`] *verifies* a caller-supplied
    /// value against the recording. Here no independently derivable "expected"
    /// value exists, because the UUID exists only because it was recorded. So
    /// this method *discovers* the previously recorded id instead of comparing
    /// it to one. This mirrors [`Self::peek_u64_marker`]'s discovery role, but
    /// at a fixed cursor position. Sessions are opened sequentially, not raced
    /// concurrently, so no interleave tolerance is needed.
    ///
    /// Returns:
    /// - [`HistoryMatch::Matched`] — marker found; `output` carries the
    ///   recorded `SessionId` as a JSON string.
    /// - [`HistoryMatch::Diverged`] — a different event, a marker with the
    ///   wrong name, or a non-UUID payload is at this cursor position.
    /// - [`HistoryMatch::NoMatch`] — past end of history (live execution):
    ///   the caller should generate a fresh `SessionId` and record it.
    pub fn match_session_marker(&mut self, seq: u32) -> HistoryMatch {
        let marker_name = format!("session:{seq}");
        if !self.prepare_match() {
            return HistoryMatch::NoMatch;
        }

        match &self.events[self.cursor] {
            WorkflowEvent::MarkerRecorded { name, details } if *name == marker_name => {
                let recorded = details.as_str().and_then(|s| s.parse::<uuid::Uuid>().ok());
                match recorded {
                    Some(uuid) => {
                        self.cursor += 1;
                        self.advance_to_next_unconsumed_event();
                        HistoryMatch::Matched {
                            output: serde_json::json!(uuid.to_string()),
                        }
                    }
                    None => HistoryMatch::Diverged {
                        expected: format!("MarkerRecorded({marker_name}, <uuid>)"),
                        actual: format!("MarkerRecorded({marker_name}, {details:?})"),

                        event_index: i32::try_from(self.cursor).ok(),
                    },
                }
            }
            other => HistoryMatch::Diverged {
                expected: format!("MarkerRecorded({marker_name})"),
                actual: Self::actual_event_name(other),

                event_index: i32::try_from(self.cursor).ok(),
            },
        }
    }

    /// The details of an unconsumed marker at or after the cursor.
    ///
    /// A pure read: the cursor does not move.
    pub(crate) fn unconsumed_marker_details(&self, marker_name: &str) -> Option<Value> {
        self.events
            .iter()
            .enumerate()
            .skip(self.cursor)
            .find_map(|(i, e)| match e {
                WorkflowEvent::MarkerRecorded { name, details }
                    if name == marker_name && !self.is_consumed(i) =>
                {
                    Some(details.clone())
                }
                _ => None,
            })
    }

    /// Consume the marker `marker_name` and return its index and details.
    ///
    /// The scan tolerates the same interleaved sibling events as
    /// [`Self::peek_u64_marker`]. Returns `None` at the live frontier or when
    /// another event blocks the scan.
    pub(crate) fn take_marker(&mut self, marker_name: &str) -> Option<(usize, Value)> {
        if !self.prepare_match() {
            return None;
        }
        let mut scan_cursor = self.cursor;
        let mut first_interleaved_command = None;
        while scan_cursor < self.events.len() {
            if self.is_consumed(scan_cursor) {
                scan_cursor += 1;
                continue;
            }
            match &self.events[scan_cursor] {
                WorkflowEvent::MarkerRecorded { name, details } if name == marker_name => {
                    let details = details.clone();
                    if let Some(command_cursor) = first_interleaved_command {
                        self.consumed_out_of_order_events.insert(scan_cursor);
                        self.cursor = command_cursor;
                    } else {
                        self.cursor = scan_cursor + 1;
                    }
                    self.advance_to_next_unconsumed_event();
                    return Some((scan_cursor, details));
                }
                // Other writers append between the horizon and the marker: a
                // completion, a late external result, a signal. The marker
                // name is unique, so the scan steps over such an event. The
                // cursor returns to the first stepped-over event, so nothing
                // is lost. A command event stops the scan: the replayed body
                // did not issue a command that the recorded run issued, and
                // that is drift.
                event if !event.is_terminal_lifecycle() && !Self::is_command_event(event) => {
                    first_interleaved_command.get_or_insert(scan_cursor);
                    scan_cursor += 1;
                }
                _ => break,
            }
        }
        if let Some(command_cursor) = first_interleaved_command {
            self.cursor = command_cursor;
            self.advance_to_next_unconsumed_event();
        }
        None
    }

    /// Consume the events of a cancelled scope's members (issue #1984).
    ///
    /// Activity and child ids are unique, so each of their events is
    /// consumed wherever it is. A timer id can be used again later, so a
    /// `TimerFired` is consumed only inside `timer_window`.
    pub(crate) fn consume_scope_members(
        &mut self,
        members: &crate::cancellation_scope::ScopeMembers,
        timer_window: std::ops::Range<usize>,
    ) {
        for index in 0..self.events.len() {
            if self.is_consumed(index) {
                continue;
            }
            let member = match &self.events[index] {
                WorkflowEvent::ActivityScheduled { activity_id, .. }
                | WorkflowEvent::ActivityStarted { activity_id, .. }
                | WorkflowEvent::ActivityHeartbeat { activity_id, .. }
                | WorkflowEvent::ActivityCompleted { activity_id, .. }
                | WorkflowEvent::ActivityFailed { activity_id, .. }
                | WorkflowEvent::ActivityTimedOut { activity_id, .. }
                | WorkflowEvent::ActivityAwaitingExternal { activity_id, .. }
                | WorkflowEvent::ActivityCompletedExternally { activity_id, .. }
                | WorkflowEvent::ActivityFailedExternally { activity_id, .. }
                | WorkflowEvent::ActivityExternalDeadlineExtended { activity_id, .. } => {
                    members.activities.contains(activity_id)
                }
                WorkflowEvent::ChildWorkflowStarted { child_id, .. }
                | WorkflowEvent::ChildWorkflowCompleted { child_id, .. }
                | WorkflowEvent::ChildWorkflowFailed { child_id, .. } => {
                    members.children.contains(child_id)
                }
                WorkflowEvent::TimerFired { timer_id } => {
                    timer_window.contains(&index) && members.timers.contains(timer_id)
                }
                _ => false,
            };
            if member {
                self.consumed_out_of_order_events.insert(index);
            }
        }
        self.advance_to_next_unconsumed_event();
    }

    /// Whether an unconsumed `MarkerRecorded { name }` exists anywhere at or
    /// after the current cursor (issue #950).
    ///
    /// A **pure read**: unlike [`Self::peek_u64_marker`], it consumes nothing
    /// and never moves the cursor. So it is safe to call mid-decision, for
    /// example between a race's branch checks. There a consuming peek would
    /// steal the marker from the settling step that owns it.
    #[must_use]
    pub fn has_unconsumed_marker(&self, marker_name: &str) -> bool {
        self.events
            .iter()
            .enumerate()
            .skip(self.cursor)
            .any(|(i, e)| {
                !self.is_consumed(i)
                    && matches!(e, WorkflowEvent::MarkerRecorded { name, .. } if name == marker_name)
            })
    }

    /// Non-destructively check whether a `u64`-valued `MarkerRecorded` event
    /// named `marker_name` exists ahead in history.
    ///
    /// If so, return its value and consume it.
    ///
    /// Unlike [`Self::match_u64_marker`], this takes no expected value. So it
    /// can *discover* a previously recorded decision (for example
    /// `WorkflowContext::race`'s winner marker), not only verify one the
    /// caller already knows.
    ///
    /// **Interleave-tolerant** (mirrors [`Self::scan_activity_terminal`]'s
    /// forward scan). Two `ctx.race()` calls can be driven concurrently via
    /// `futures::join!`, or a race alongside a fan-out / side-effect /
    /// child-workflow race. Then a sibling primitive's own marker or branch
    /// events can legitimately sit between the cursor and this marker's true
    /// recorded position. For example, race #2's `race:2` open marker and
    /// branch schedules can land between race #1's own branch schedules and
    /// its `race_winner:1` marker. The scan passes over those tolerated event
    /// kinds (tracked, not consumed) instead of treating them as an immediate
    /// miss. On a match, the cursor rewinds to the first such tolerated event
    /// (like [`Self::settle_terminal`]), so a sibling's own later scan still
    /// finds it. A genuine miss is an exhausted scan, or an event outside the
    /// tolerated set. On a miss the cursor stays unchanged if nothing was
    /// skipped. Otherwise it parks at the first tolerated event. Both cases
    /// are safe to call speculatively.
    pub fn peek_u64_marker(&mut self, marker_name: &str) -> Option<u64> {
        if !self.prepare_match() {
            return None;
        }
        let mut scan_cursor = self.cursor;
        let mut first_interleaved_command = None;
        while scan_cursor < self.events.len() {
            if self.is_consumed(scan_cursor) {
                scan_cursor += 1;
                continue;
            }
            match &self.events[scan_cursor] {
                WorkflowEvent::MarkerRecorded { name, details } if name == marker_name => {
                    let value = details.as_u64();
                    if let Some(command_cursor) = first_interleaved_command {
                        self.consumed_out_of_order_events.insert(scan_cursor);
                        self.cursor = command_cursor;
                    } else {
                        self.cursor = scan_cursor + 1;
                    }
                    self.advance_to_next_unconsumed_event();
                    return value;
                }
                // Events a sibling ctx.race()/fan-out/side-effect/child-race
                // branch, driven concurrently via futures::join!, can
                // legitimately interleave with this marker's true position.
                WorkflowEvent::MarkerRecorded { .. }
                | WorkflowEvent::SideEffectRecorded { .. }
                | WorkflowEvent::ActivityScheduled { .. }
                | WorkflowEvent::ActivityStarted { .. }
                | WorkflowEvent::ActivityHeartbeat { .. }
                | WorkflowEvent::ActivityCompleted { .. }
                | WorkflowEvent::ActivityFailed { .. }
                | WorkflowEvent::ActivityTimedOut { .. }
                | WorkflowEvent::ChildWorkflowStarted { .. }
                | WorkflowEvent::ChildWorkflowSpawnedDetached { .. }
                | WorkflowEvent::ChildWorkflowCompleted { .. }
                | WorkflowEvent::ChildWorkflowFailed { .. }
                | WorkflowEvent::TimerStarted { .. }
                | WorkflowEvent::TimerFired { .. }
                // Cancellable-timer cancel (issue #768): a concurrent
                // `cancel_timer()`/`reset()` can interleave with this marker's
                // true position, like the other timer-lifecycle events above.
                | WorkflowEvent::TimerCancelled { .. } => {
                    first_interleaved_command.get_or_insert(scan_cursor);
                    scan_cursor += 1;
                }
                // Anything else (signals, external-signal/cancel triplets,
                // update events, terminal lifecycle events, ...) is outside
                // the tolerated set for this scan. Stop rather than silently
                // skip past something that might matter.
                _ => break,
            }
        }
        if let Some(command_cursor) = first_interleaved_command {
            self.cursor = command_cursor;
            self.advance_to_next_unconsumed_event();
        }
        None
    }

    /// Match a named `MarkerRecorded` event at the current cursor position.
    ///
    /// Used by `WorkflowContext::dag_skip_marker` to record the condition-skip
    /// decision deterministically so replay always selects the identical branch.
    ///
    /// Returns:
    /// - [`HistoryMatch::Matched`] — the event at cursor is `MarkerRecorded`
    ///   with the exact `name`, `expected_task` (in `details.task`), and
    ///   matching `expected_upstreams` (in `details.upstreams`, when present).
    /// - [`HistoryMatch::Diverged`] — a non-determinism violation. The cursor
    ///   holds a different event, or a marker with a different name or task
    ///   name. For new-format markers, a different upstream set also diverges.
    /// - [`HistoryMatch::NoMatch`] — past end of history (live execution).
    ///
    /// **Backward compatibility:** old markers without an `upstreams` field
    /// (written before this field was introduced) pass the upstream check
    /// unconditionally. So in-flight executions do not break on upgrade.
    pub fn match_named_marker(
        &mut self,
        marker_name: &str,
        expected_task: &str,
        expected_upstreams: &[usize],
    ) -> HistoryMatch {
        if !self.prepare_match() {
            return HistoryMatch::NoMatch;
        }
        match &self.events[self.cursor] {
            WorkflowEvent::MarkerRecorded { name, details } if name == marker_name => {
                let recorded_task = details.get("task").and_then(|v| v.as_str()).unwrap_or("");
                if recorded_task != expected_task {
                    return HistoryMatch::Diverged {
                        expected: format!("MarkerRecorded({marker_name}, task={expected_task})"),
                        actual: format!("MarkerRecorded({marker_name}, task={recorded_task})"),
                        event_index: i32::try_from(self.cursor).ok(),
                    };
                }
                // Validate upstream fingerprint only when the stored marker has the
                // field (new-format markers); old markers without it pass through so
                // in-flight executions survive an upgrade.
                if let Some(arr) = details.get("upstreams").and_then(|v| v.as_array()) {
                    let recorded_upstreams: Vec<usize> = arr
                        .iter()
                        .filter_map(|v| v.as_u64().and_then(|n| usize::try_from(n).ok()))
                        .collect();
                    if recorded_upstreams != expected_upstreams {
                        return HistoryMatch::Diverged {
                            expected: format!(
                                "MarkerRecorded({marker_name}, task={expected_task}, upstreams={expected_upstreams:?})"
                            ),
                            actual: format!(
                                "MarkerRecorded({marker_name}, task={recorded_task}, upstreams={recorded_upstreams:?})"
                            ),
                            event_index: i32::try_from(self.cursor).ok(),
                        };
                    }
                }
                self.cursor += 1;
                self.advance_to_next_unconsumed_event();
                HistoryMatch::Matched {
                    output: serde_json::Value::Null,
                }
            }
            other => HistoryMatch::Diverged {
                expected: format!("MarkerRecorded({marker_name})"),
                actual: Self::actual_event_name(other),
                event_index: i32::try_from(self.cursor).ok(),
            },
        }
    }
}
