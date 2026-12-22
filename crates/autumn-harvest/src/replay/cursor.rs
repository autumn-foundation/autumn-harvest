//! Replay state queries and the cursor advance.

use std::collections::HashSet;

use super::HistoryMatcher;
use crate::event::WorkflowEvent;
use crate::types::ActivityExecId;

impl HistoryMatcher {
    /// Whether [`Self::prepare_match`] would report replay, without moving
    /// the cursor or filling a stash (issue #1974).
    ///
    /// It skips the same events as `prepare_match`: consumed events, and the
    /// signal, external and update events that `drain_early_signals` takes.
    /// A caller that only asks "is this call live?" uses it, so the answer
    /// cannot change what later code sees from [`Self::is_replaying`].
    #[must_use]
    pub(crate) fn would_replay_after_prepare(&self) -> bool {
        self.events
            .iter()
            .enumerate()
            .skip(self.cursor)
            .any(|(index, event)| {
                !self.is_consumed(index)
                    && !Self::is_transparent_external_event(event)
                    && !Self::is_update_event(event)
            })
    }

    /// The events that `drain_early_signals` moves to a stash: signals and
    /// the external signal, cancel and await events.
    ///
    /// Every forward scan that stashes these events reads its set from this
    /// predicate. A new transparent family goes here and in
    /// `stash_transparent_external_event`, and no scan keeps its own list.
    pub(super) const fn is_transparent_external_event(event: &WorkflowEvent) -> bool {
        matches!(
            event,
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
    }

    /// Advances the cursor past already-consumed events.
    ///
    /// It drains any signals
    /// (and update/external-signal/external-cancel events) at the current
    /// cursor into their pending stashes. It also resolves any external
    /// signal/cancel terminals visible further ahead. Returns whether the
    /// matcher is still replaying afterward.
    ///
    /// `pub(crate)` so [`WorkflowContext`](crate::context::WorkflowContext)'s
    /// signal-handler pump (issue #546) can trigger the same cursor-bound
    /// sweep `Self::claim_pending_signal` relies on, without duplicating this
    /// logic.
    pub(crate) fn prepare_match(&mut self) -> bool {
        self.advance_to_next_unconsumed_event();
        self.drain_early_signals();
        self.scan_ahead_for_external_signal_terminals();
        self.is_replaying()
    }

    /// Returns `true` if the cursor is still within the recorded history
    /// (cursor-based check only, does not inspect the early-drain stash).
    ///
    /// Used internally by `prepare_match` and other cursor-advancing methods.
    /// For the user-visible `ctx.is_replaying()` check, use
    /// [`has_buffered_history`](Self::has_buffered_history) instead.
    #[must_use]
    pub fn is_replaying(&self) -> bool {
        let mut cursor = self.cursor;
        while self.is_consumed(cursor) {
            cursor += 1;
        }
        cursor < self.events.len()
    }

    /// Returns `true` if there is any un-replayed history — either cursor-based
    /// events or signals/external-signals buffered in the early-drain stash.
    ///
    /// This answers the question "is there any recorded history not yet consumed?"
    /// and is used internally (e.g., by `history_has_unconsumed_events`). It is
    /// intentionally more conservative than the user-visible `ctx.is_replaying()`
    /// check, which uses the cursor-based [`is_replaying`](Self::is_replaying).
    ///
    /// The distinction matters for metrics suppression. `drain_early_signals`
    /// drained the `pending_signals` in the stash from the event stream ahead of
    /// the cursor. But the workflow's current code position is at the live
    /// frontier. Using this method for `ctx.is_replaying()` would incorrectly
    /// suppress metrics emitted between an activity completion and a
    /// `wait_for_signal` call.
    #[must_use]
    pub fn has_buffered_history(&self) -> bool {
        self.is_replaying()
            || !self.pending_signals.is_empty()
            || !self.external.signals.is_empty()
            || !self.external.cancels.is_empty()
            || !self.external.awaits.is_empty()
    }

    /// Whether history holds a drop release for `session` (issue #2193).
    ///
    /// This scans history. A field would grow every workflow future that
    /// embeds the matcher past the large-future lint limit.
    #[must_use]
    pub(crate) fn has_drop_release(&self, session: crate::types::SessionId) -> bool {
        let wanted = session.to_string();
        self.events.iter().any(|event| {
            matches!(
                event,
                WorkflowEvent::ActivityScheduled { name, input, .. }
                    if name == crate::context::SESSION_DROP_RELEASE_ACTIVITY_NAME
                        && input.as_str() == Some(wanted.as_str())
            )
        })
    }

    /// Indices of the records of each drop release in `events` (issue #2193).
    ///
    /// A record is the `ActivityScheduled` event of the reserved name and every
    /// later event with the same activity id.
    pub(crate) fn drop_release_indices(events: &[WorkflowEvent]) -> Vec<usize> {
        let mut releases: HashSet<ActivityExecId> = HashSet::new();
        let mut indices = Vec::new();
        for (i, event) in events.iter().enumerate() {
            match event {
                WorkflowEvent::ActivityScheduled {
                    activity_id, name, ..
                } if name == crate::context::SESSION_DROP_RELEASE_ACTIVITY_NAME => {
                    releases.insert(*activity_id);
                    indices.push(i);
                }
                WorkflowEvent::ActivityStarted { activity_id, .. }
                | WorkflowEvent::ActivityHeartbeat { activity_id, .. }
                | WorkflowEvent::ActivityCompleted { activity_id, .. }
                | WorkflowEvent::ActivityFailed { activity_id, .. }
                | WorkflowEvent::ActivityTimedOut { activity_id, .. }
                    if releases.contains(activity_id) =>
                {
                    indices.push(i);
                }
                _ => {}
            }
        }
        indices
    }

    /// Number of events loaded into this replay matcher.
    #[must_use]
    pub fn event_count(&self) -> u64 {
        u64::try_from(self.events.len()).unwrap_or(u64::MAX)
    }

    /// Serialized JSON bytes of the events loaded into this matcher.
    ///
    /// It estimates the stored history size. The store can encode or offload
    /// a payload, so the stored size can differ (issue #1975).
    ///
    /// A lent matcher keeps the count of the events that it counted. A
    /// resident decision appends its new events to them, so it counts only
    /// the new events. Without this, each cycle of an entity serializes the
    /// whole history again, and a run of N ops costs O(N²). See
    /// `docs/performance-entity-history-bytes.md`.
    #[must_use]
    pub(crate) fn loaded_bytes(&mut self) -> u64 {
        if self.lent_len.is_none() {
            self.lent_prefix_bytes = None;
            return json_bytes(&self.events);
        }
        let (counted, prefix) = self
            .lent_prefix_bytes
            .filter(|(count, _)| *count <= self.events.len())
            .unwrap_or((0, 0));
        let bytes = prefix + json_bytes(&self.events[counted..]);
        self.lent_prefix_bytes = Some((self.events.len(), bytes));
        bytes
    }

    /// Whether a later match can make [`Self::loaded_bytes`] smaller.
    ///
    /// An owned matcher moves the output of a matched activity out of its
    /// event. A count after that match misses the output. So a caller that
    /// needs the stored size counts before the match. A lent matcher never
    /// changes an event, so its caller can count later, or not at all.
    #[must_use]
    pub(crate) fn loaded_bytes_can_shrink(&self) -> bool {
        self.lent_len.is_none()
            && self
                .events
                .iter()
                .any(|event| matches!(event, WorkflowEvent::ActivityCompleted { .. }))
    }

    /// The kept byte count of a history that this matcher gave back.
    ///
    /// Returns `(count, bytes)` only while the matcher holds none of its
    /// events and `delta_start` events came back. A driver that resumes the
    /// matcher lends the same first `delta_start` events again. So the count
    /// stays true for each matcher of that history.
    #[must_use]
    pub(crate) fn released_prefix_bytes(&self, delta_start: usize) -> Option<(usize, u64)> {
        if self.released_len != Some(delta_start) {
            return None;
        }
        self.lent_prefix_bytes
            .filter(|(count, _)| *count <= delta_start)
    }

    /// Take the byte count of the first events of a lent history.
    ///
    /// A driver passes the count that another matcher of the same history
    /// kept (see [`Self::released_prefix_bytes`]). [`Self::loaded_bytes`]
    /// then counts only the events after it. An owned matcher, or a count of
    /// more events than the matcher holds, keeps no count.
    pub(crate) const fn seed_prefix_bytes(&mut self, prefix: (usize, u64)) {
        if self.lent_len.is_some() && prefix.0 <= self.events.len() {
            self.lent_prefix_bytes = Some(prefix);
        }
    }

    /// Returns `true` if unconsumed events other than terminal lifecycle events
    /// remain, or if buffered signals were never delivered via `wait_for_signal`.
    ///
    /// The terminal lifecycle events are `WorkflowCompleted`, `WorkflowFailed`,
    /// `WorkflowCancelled` and `WorkflowContinuedAsNew`.
    ///
    /// The strict and canary executors use this check. The worker path uses
    /// the narrower [`first_unconsumed_command_event`](Self::first_unconsumed_command_event)
    /// (issue #1791).
    ///
    /// Used by [`crate::context::WorkflowContext::history_has_unconsumed_events`] to avoid
    /// false non-determinism reports when replaying full histories that include
    /// a terminal event appended after workflow completion.
    ///
    /// The pending-signal check is necessary because early `SignalReceived`
    /// events are moved into `consumed_signal_events` when buffered, so they
    /// are invisible to the cursor-based check.  If new code removes a
    /// `wait_for_signal` call, the buffered signal would be silently ignored
    /// without this additional check.
    #[must_use]
    pub fn has_non_lifecycle_unconsumed(&self) -> bool {
        // The exact SignalReceived events that lost a signal-or-deadline race
        // (issue #476) are excused: the timeout branch may intentionally never
        // consume them. Any other unconsumed signal still flags. That includes a
        // second same-name delivery when a later wait consumed the loser. The
        // exemption travels with the losing event, not the name.
        //
        // The start and heartbeats of an open activity are excused too. An
        // activity in a retry backoff has a start and no terminal event. So
        // does an activity that ran when the run ended. A settle consumes the
        // progress events of its activity, so no settled activity leaves one
        // here. The schedule of an activity comes before its progress events.
        // So the walk below meets an unconsumed schedule first, and a drifted
        // activity still flags.
        let mut cursor = self.cursor;
        while cursor < self.events.len() {
            if !self.is_consumed(cursor)
                && !self.events[cursor].is_terminal_lifecycle()
                && !Self::is_update_event(&self.events[cursor])
                && !Self::is_activity_progress(&self.events[cursor])
                && !self.late_race_signal_events.contains(&cursor)
            {
                return true;
            }
            cursor += 1;
        }
        // Signals buffered early (via drain_early_signals) that were never
        // consumed by wait_for_signal represent unconsumed history, except
        // for the exact events excused by a lost race. A signal that a
        // payload predicate rejected is excused too (issue #1985).
        if self.pending_signals.iter().any(|entry| {
            !self.late_race_signal_events.contains(&entry.index)
                && !self.predicate_rejected_signal_events.contains(&entry.index)
        }) {
            return true;
        }
        // External signals drained early that were never consumed by
        // signal_external_workflow represent unconsumed history.
        if !self.external.signals.is_empty() {
            return true;
        }
        // External cancels drained early that were never consumed by
        // request_cancel_external_workflow represent unconsumed history.
        if !self.external.cancels.is_empty() {
            return true;
        }
        // External awaits drained early that were never consumed by
        // await_external_workflow represent unconsumed history (issue #757).
        !self.external.awaits.is_empty()
    }

    /// Returns `true` for the start and heartbeat events of an activity.
    const fn is_activity_progress(event: &WorkflowEvent) -> bool {
        matches!(
            event,
            WorkflowEvent::ActivityStarted { .. } | WorkflowEvent::ActivityHeartbeat { .. }
        )
    }

    /// Returns `true` for the command events that the end-of-cycle drift
    /// check counts (issue #1791).
    ///
    /// Each event anchors a workflow call that replay re-issues at the same
    /// position. Most are written from a workflow command. `MutexGranted` is
    /// written when a parked `acquire()` gets its lock. A deterministic replay
    /// consumes each of them. Signals, results and lifecycle events come from
    /// outside the workflow code and are not in this set.
    pub(super) const fn is_command_event(event: &WorkflowEvent) -> bool {
        matches!(
            event,
            WorkflowEvent::ActivityScheduled { .. }
                | WorkflowEvent::LocalActivityScheduled { .. }
                | WorkflowEvent::TimerStarted { .. }
                | WorkflowEvent::TimerCancelled { .. }
                | WorkflowEvent::ChildWorkflowStarted { .. }
                | WorkflowEvent::ChildWorkflowSpawnedDetached { .. }
                | WorkflowEvent::MarkerRecorded { .. }
                | WorkflowEvent::SideEffectRecorded { .. }
                | WorkflowEvent::ExternalSignalRequested { .. }
                | WorkflowEvent::ExternalCancelRequested { .. }
                | WorkflowEvent::ExternalAwaitRequested { .. }
                | WorkflowEvent::ActivityAwaitingExternal { .. }
                | WorkflowEvent::MutexGranted { .. }
        )
    }

    /// Returns the first recorded command event that the replay did not
    /// consume, as `(event_index, event_name)` (issue #1791).
    ///
    /// The live executor calls this at the end of a cycle. A hit means the
    /// code no longer issues a command that the recorded run issued.
    ///
    /// This check is narrower than
    /// [`has_non_lifecycle_unconsumed`](Self::has_non_lifecycle_unconsumed).
    /// A live history can hold a signal or a result, such as `TimerFired`,
    /// that the code has not awaited yet. Those events are not drift on the
    /// live path.
    #[must_use]
    pub fn first_unconsumed_command_event(&self) -> Option<(usize, String)> {
        let at_or_after_cursor = (self.cursor..self.events.len())
            .find(|&index| !self.is_consumed(index) && Self::is_command_event(&self.events[index]));
        // A request drained early into an external stash is marked consumed.
        // It is still drift if no command claimed it from the stash. With all
        // stashes empty, no event can match, so the history scan is skipped.
        // A warm cycle then stays O(1) in history length (issue #1798).
        let any_stashed = !(self.external.signals.is_empty()
            && self.external.cancels.is_empty()
            && self.external.awaits.is_empty());
        let stashed = self
            .events
            .iter()
            .enumerate()
            .take(if any_stashed { self.events.len() } else { 0 })
            .filter(|(_, event)| self.is_unclaimed_stashed_request(event))
            .map(|(index, _)| index);
        at_or_after_cursor
            .into_iter()
            .chain(stashed)
            .min()
            .map(|index| (index, Self::command_event_name(&self.events[index])))
    }

    /// Names a command event for an ND diagnostic, in the format the
    /// `Diverged` arms use, for example `ActivityScheduled(send_email)`.
    fn command_event_name(event: &WorkflowEvent) -> String {
        match event {
            WorkflowEvent::ActivityScheduled { name, .. } => format!("ActivityScheduled({name})"),
            WorkflowEvent::LocalActivityScheduled { name, .. } => {
                format!("LocalActivityScheduled({name})")
            }
            WorkflowEvent::TimerStarted { timer_id, .. } => format!("TimerStarted({timer_id})"),
            WorkflowEvent::TimerCancelled { timer_id } => format!("TimerCancelled({timer_id})"),
            WorkflowEvent::ChildWorkflowStarted { workflow_name, .. } => {
                format!("ChildWorkflowStarted({workflow_name})")
            }
            WorkflowEvent::ChildWorkflowSpawnedDetached { workflow_name, .. } => {
                format!("ChildWorkflowSpawnedDetached({workflow_name})")
            }
            WorkflowEvent::ActivityAwaitingExternal { name, .. } => {
                format!("ActivityAwaitingExternal({name})")
            }
            WorkflowEvent::MutexGranted { key, .. } => format!("MutexGranted({key})"),
            other => Self::actual_event_name(other),
        }
    }

    /// Returns `true` if `event` is an `External*Requested` event that is
    /// still in an external stash.
    fn is_unclaimed_stashed_request(&self, event: &WorkflowEvent) -> bool {
        match event {
            WorkflowEvent::ExternalSignalRequested { signal_id, .. } => {
                self.external.signals.contains(*signal_id)
            }
            WorkflowEvent::ExternalCancelRequested { cancel_id, .. } => {
                self.external.cancels.contains(*cancel_id)
            }
            WorkflowEvent::ExternalAwaitRequested { await_id, .. } => {
                self.external.awaits.contains(*await_id)
            }
            _ => false,
        }
    }

    /// End-of-drive count of genuinely-unconsumed `SignalReceived` events,
    /// keyed by signal name (issue #684).
    ///
    /// Mirrors [`Self::has_non_lifecycle_unconsumed`]'s two sources, restricted
    /// to `SignalReceived` and grouped by name. The first source is the cursor
    /// scan for still-in-history `SignalReceived` events. The second is the
    /// `pending_signals` buffer: signals a `prepare_match` sweep drained early
    /// that no `wait_for_signal`/push handler consumed. Signals excused by a
    /// lost signal-or-deadline race (issue #476, `late_race_signal_events`)
    /// are excluded, exactly as they are from the boolean check. A signal that
    /// a wait consumes or a push handler claims is in `consumed_signal_events`
    /// and removed from `pending_signals`. So it never appears in either source.
    ///
    /// Read-only (`&self`): the caller is expected to have already driven the
    /// matcher to the terminal frontier.
    #[must_use]
    pub fn unconsumed_signals_by_name(&self) -> std::collections::BTreeMap<String, u64> {
        let mut counts: std::collections::BTreeMap<String, u64> = std::collections::BTreeMap::new();

        // Source 1: SignalReceived events still at/after the cursor that were
        // never consumed and are not excused by a lost race.
        let mut cursor = self.cursor;
        while cursor < self.events.len() {
            if let WorkflowEvent::SignalReceived { signal_name, .. } = &self.events[cursor]
                && !self.is_consumed(cursor)
                && !self.late_race_signal_events.contains(&cursor)
            {
                *counts.entry(signal_name.clone()).or_insert(0) += 1;
            }
            cursor += 1;
        }

        // Source 2: signals drained early into pending_signals (index < cursor)
        // that were never consumed, minus the exact lost-race exemptions.
        for entry in self.pending_signals.iter() {
            if !self.late_race_signal_events.contains(&entry.index) {
                *counts.entry(entry.name.clone()).or_insert(0) += 1;
            }
        }

        counts
    }

    /// Current cursor position in the event list.
    #[must_use]
    pub const fn position(&self) -> usize {
        self.cursor
    }

    /// Count unconsumed `ActivityScheduled` events at or after the current
    /// cursor, stopping early once `cap` is reached.
    ///
    /// **Read-only**: does *not* mutate the cursor or any consumed-set. It is
    /// safe to call as a pure inspection before deciding how to dispatch.
    ///
    /// The windowed activity fan-out (issue #750) uses it to size the
    /// already-scheduled prefix `[0..s)`. That prefix must be *resumed* as one
    /// homogeneous batch before any fresh remainder is dispatched. The call
    /// comes right after the fan-out's count marker is consumed. So the cursor
    /// sits on the fan-out's first `ActivityScheduled`. The next `s` unconsumed
    /// `ActivityScheduled` events are exactly its own already-dispatched slots.
    /// They form a contiguous prefix, since the fan-out dispatches strictly in
    /// input order. `cap` is the fan-out's own slot count. It bounds the scan.
    /// It also prevents counting a *later*, unrelated activity that a
    /// fully-completed fan-out's continuation may have already scheduled into
    /// history.
    #[must_use]
    pub(crate) fn count_pending_scheduled_activities(&self, cap: usize) -> usize {
        let mut n = 0;
        let mut cursor = self.cursor;
        while cursor < self.events.len() && n < cap {
            if !self.is_consumed(cursor)
                && matches!(self.events[cursor], WorkflowEvent::ActivityScheduled { .. })
            {
                n += 1;
            }
            cursor += 1;
        }
        n
    }

    /// The ids of the unconsumed `ActivityScheduled` events at or after the
    /// cursor, at most `cap` of them (issue #1986).
    ///
    /// Read-only. Like
    /// [`count_pending_scheduled_activities`](Self::count_pending_scheduled_activities),
    /// but it returns the ids, so a fan-out that stops can consume the start
    /// events of its slots that still run.
    #[must_use]
    pub(crate) fn pending_scheduled_activity_ids(&self, cap: usize) -> Vec<ActivityExecId> {
        let mut ids = Vec::new();
        let mut cursor = self.cursor;
        while cursor < self.events.len() && ids.len() < cap {
            if !self.is_consumed(cursor)
                && let WorkflowEvent::ActivityScheduled { activity_id, .. } = &self.events[cursor]
            {
                ids.push(*activity_id);
            }
            cursor += 1;
        }
        ids
    }

    /// The `u64` value of the first unconsumed marker named `name` at or
    /// after the cursor (issue #1986).
    ///
    /// Read-only. A fan-out that stopped on its tolerance records a stop
    /// marker. The marker comes after the slots in history, but replay must
    /// know the slot count before it reaches the marker.
    #[must_use]
    pub(crate) fn peek_u64_marker_ahead(&self, name: &str) -> Option<u64> {
        (self.cursor..self.events.len())
            .filter(|&i| !self.is_consumed(i))
            .find_map(|i| match &self.events[i] {
                WorkflowEvent::MarkerRecorded {
                    name: recorded,
                    details,
                } if recorded == name => details.as_u64(),
                _ => None,
            })
    }

    /// Total number of events in history.
    #[must_use]
    pub const fn len(&self) -> usize {
        self.events.len()
    }

    /// Returns true if history has no events.
    #[must_use]
    pub const fn is_empty(&self) -> bool {
        self.events.is_empty()
    }

    /// Advance the cursor by one, skipping the current event.
    ///
    /// Use this to skip lifecycle events like `WorkflowStarted` that
    /// do not correspond to a workflow command.
    pub fn advance(&mut self) {
        if self.cursor < self.events.len() {
            self.cursor += 1;
            self.advance_to_next_unconsumed_event();
        }
    }

    pub(super) fn advance_to_next_unconsumed_event(&mut self) {
        while self.cursor < self.events.len() && self.is_consumed(self.cursor) {
            self.cursor += 1;
        }
    }
}

/// The sum of the serialized JSON bytes of `events`.
fn json_bytes(events: &[WorkflowEvent]) -> u64 {
    events.iter().map(crate::cache::json_len).sum()
}
