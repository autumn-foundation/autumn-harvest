//! The constructor of `HistoryMatcher`, event lending and signal probes.

use std::collections::{HashMap, HashSet};

use super::HistoryMatcher;
use super::external_stash::ExternalCalls;
use super::scan_set::EventIndexSet;
use crate::activity_scan_index::ActivityScanIndex;
use crate::event::WorkflowEvent;
use crate::signal_stash::SignalStash;

impl HistoryMatcher {
    /// Create a new matcher from a list of recorded events.
    #[must_use]
    pub fn new(events: Vec<WorkflowEvent>) -> Self {
        // Pre-mark pause/resume events as consumed so they are transparent to
        // every cursor-based scan (issue #383). They carry no workflow command,
        // so settling them up front keeps the matcher's scan loops unchanged.
        //
        // Post-terminal bookkeeping gets the same treatment (issue #1262).
        // A workflow-level retry's `WorkflowRetryScheduled` (#523) and a
        // parent-close cascade's `ChildWorkflowCascadeApplied` (#347)
        // carry no workflow command. The workflow function never consumes
        // either. Both are always transparent, not only while searching
        // for a redrive's superseded terminal. Left opaque, a
        // retried-then-redriven run's cursor gets stuck on the
        // bookkeeping event itself, before it ever reaches the marker or
        // dispatch behind it.
        //
        // A decision boundary (issue #1833) is transparent too. It carries
        // no command, so replay must read a history the same way with or
        // without boundaries.
        let mut transparent_events: EventIndexSet = events
            .iter()
            .enumerate()
            .filter(|(_, e)| Self::is_command_free_bookkeeping(e))
            .map(|(i, _)| i)
            .collect();
        // DLQ redrive (issue #510): a `WorkflowRedriven` event reopens a run that
        // was sealed `FAILED` at quarantine time. Mark the redrive event AND the
        // superseded terminal `WorkflowFailed` it sits behind as transparent.
        // Then command dispatch advances the cursor past the reopened terminal.
        // It does not diverge when the re-enqueued task re-issues the failed
        // command.
        //
        // This is **redrive-anchored**: only a `WorkflowFailed` immediately
        // preceding a `WorkflowRedriven` (skipping already-transparent events) is
        // made transparent. A bare trailing `WorkflowFailed` with no following
        // redrive stays non-transparent. It is a genuinely failed run, and its
        // replay (queries, the replayer harness) must be unaffected.
        let mut last_redrive: Option<usize> = None;
        for (i, event) in events.iter().enumerate() {
            if Self::is_redrive_lifecycle_event(event) {
                last_redrive = Some(i);
                transparent_events.insert(i);
                // Scan backward to the nearest WorkflowFailed. Skip events
                // already settled transparent: an interleaved pause pair, or
                // post-terminal bookkeeping (already marked transparent
                // above) appended AFTER the terminal. Without that skip a
                // retried-then-redriven run would leave its superseded
                // terminal opaque and diverge against it.
                let mut j = i;
                while j > 0 {
                    j -= 1;
                    if transparent_events.contains(&j) {
                        continue;
                    }
                    if matches!(events[j], WorkflowEvent::WorkflowFailed { .. }) {
                        transparent_events.insert(j);
                    }
                    break;
                }
            }
        }
        // Issue #952 x #510: a redrive REOPENS a run that a failing cycle sealed.
        // That cycle recorded the awaited work it abandoned (see
        // `crate::event::ABANDONED_DISPATCH_REASON`). Those records keep the
        // audit trail honest about a run that is over. They must never become
        // history the reopened run replays. Otherwise the redriven cycle would
        // read back "this activity/child failed". It could then never re-issue
        // the dispatch the operator redrove it to complete. Mark each abandoned
        // pair transparent, so the reopened run emits it live, exactly as it did
        // before #952 recorded anything at all.
        //
        // Bounded by the LAST redrive (issue #952): only a cycle a
        // redrive actually superseded is re-opened work. A run that was
        // redriven and then failed AGAIN wrote fresh abandoned pairs after that
        // redrive. Those belong to the terminal-failure tail's own cycle and
        // stay opaque. So a replay resolves them from their synthetic terminal
        // and re-derives the failure path the recorded run took. It does not
        // park on a dispatch that never resolves.
        if let Some(redrive_idx) = last_redrive {
            for i in Self::abandoned_dispatch_indices(&events[..redrive_idx]) {
                transparent_events.insert(i);
            }
            // Issue #1262: an abandoned pair is not the only record a
            // failing cycle writes before its terminal `WorkflowFailed`.
            // The cycle can also record a `MarkerRecorded` or
            // `SideEffectRecorded` event after the dispatch a redrive
            // wants to re-issue — for example a `ctx.version()` call.
            // Left opaque, that record blocks the cursor. A re-issued
            // dispatch compares against it positionally and reports
            // `Diverged` instead of appending live. Swallow the rest of
            // that same superseded cycle's tail too.
            //
            // The quarantine of an activity supersedes no cycle (issue
            // #3095). A committed cycle wrote the tail, and the run goes on
            // from it. To swallow it hides a timer that the run waits for.
            let quarantined = matches!(
                events[redrive_idx],
                WorkflowEvent::WorkflowRedriven {
                    activity_quarantine: true,
                    ..
                }
            );
            if !quarantined {
                for i in
                    Self::superseded_cycle_tail_indices(&events[..redrive_idx], &transparent_events)
                {
                    transparent_events.insert(i);
                }
            }
        }
        // Terminal-failure tail (issue #952): a run sealed FAILED can never
        // grow another event. So everything from its terminal event onward is
        // transparent to command-dispatch replay. This mirrors how the
        // pause/resume and redrive events above are pre-marked consumed.
        let terminal_failure_tail = Self::terminal_failure_tail_start(&events);
        if let Some(start) = terminal_failure_tail {
            for i in start..events.len() {
                transparent_events.insert(i);
            }
        }
        let race_reserved_signal_events = Self::build_race_reserved_signal_events(&events);
        // A drop release has no awaiter (issue #2193). Its records never
        // shift a positional match.
        transparent_events.extend(Self::drop_release_indices(&events));

        Self {
            events,
            cursor: 0,
            consumed_out_of_order_events: EventIndexSet::default(),
            consumed_signal_events: EventIndexSet::default(),
            pending_signals: SignalStash::default(),
            external: Box::new(ExternalCalls::new()),
            transparent_events,
            late_race_signal_events: HashSet::new(),
            race_reserved_signal_events,
            deprecated_patches: HashMap::new(),
            patch_ids_recorded_this_cycle: HashSet::new(),
            timer_scan_stopped_at_command: false,
            terminal_failure_tail,
            cancel_seal_hidden: false,
            frontier_probed_signals: HashSet::new(),
            predicate_rejected_signal_events: HashSet::new(),
            activity_scan_index: ActivityScanIndex::default(),
            update_results: std::cell::RefCell::default(),
            race_indexes: Box::default(),
            lent_len: None,
            released_len: None,
            lent_prefix_bytes: None,
        }
    }

    /// Keep each event whole, so that [`Self::reclaim_events`] can give the
    /// history back to the caller.
    ///
    /// A driver needs the history again after the cycle. Without this, it
    /// gives the matcher a deep copy and keeps the original. A lent matcher
    /// copies the output of a matched activity and leaves the event as it
    /// was. That copy is the only one that the cycle needs: the workflow owns
    /// the output that it gets.
    pub(crate) const fn lend_events(&mut self) {
        self.lent_len = Some(self.events.len());
        // The events may have changed while the matcher owned them.
        self.lent_prefix_bytes = None;
    }

    /// Take the lent events back, unchanged.
    ///
    /// Returns `None` when the matcher was not lent its events, or when it
    /// does not hold exactly the events that it got. A cloning resident
    /// append ([`Self::append_consumed`]) and an open view cut
    /// ([`Self::cut_view`]) both change the count. The caller then reads the
    /// history again from its store.
    ///
    /// The matcher holds no event after a successful call. A workflow that
    /// stays resident keeps such a matcher until [`Self::restore_events`].
    /// Its positions and its consumed sets stay as they are, so nothing may
    /// read it in between.
    pub(crate) fn reclaim_events(&mut self) -> Option<Vec<WorkflowEvent>> {
        let lent = self.lent_len.take()?;
        if self.events.len() != lent {
            // The matcher now owns its events, so it can change them.
            self.lent_prefix_bytes = None;
            return None;
        }
        self.released_len = Some(lent);
        Some(std::mem::take(&mut self.events))
    }

    /// True while the matcher holds none of its events, after
    /// [`Self::reclaim_events`].
    #[cfg(any(test, feature = "testing"))]
    pub(crate) const fn events_released(&self) -> bool {
        self.released_len.is_some()
    }

    /// Lend the events again to a matcher that gave them back.
    ///
    /// A resident workflow and its driver share one history this way. The
    /// driver holds it between two decisions and lends it for each drive.
    /// `events` must be the events that the matcher gave back, so their count
    /// must match. A cached history of another length means that the driver
    /// and the workflow no longer agree.
    ///
    /// # Errors
    ///
    /// Returns `events` unchanged when the matcher did not give its events
    /// back, or gave back another number of them.
    pub(crate) fn restore_events(
        &mut self,
        events: Vec<WorkflowEvent>,
    ) -> Result<(), Vec<WorkflowEvent>> {
        if self.released_len != Some(events.len()) || !self.events.is_empty() {
            return Err(events);
        }
        self.released_len = None;
        self.lent_len = Some(events.len());
        self.events = events;
        Ok(())
    }

    /// Appends events that a resident workflow consumed live (issue #1798).
    ///
    /// A warm decision sends the new result to the parked future instead of
    /// replaying it. The matcher still records the events as consumed and
    /// moves its cursor past them. Its position, event count and history
    /// scans then match a cold replay of the full history.
    pub(crate) fn append_consumed(&mut self, events: &[WorkflowEvent]) {
        for event in events {
            self.consumed_out_of_order_events.insert(self.events.len());
            self.events.push(event.clone());
        }
        self.cursor = self.events.len();
    }

    /// [`Self::append_consumed`] for a matcher that was lent its events. It
    /// takes the new events and makes no copy of them. They join the lent
    /// events, so [`Self::reclaim_events`] gives them back too.
    pub(crate) fn append_consumed_owned(&mut self, events: Vec<WorkflowEvent>) {
        for event in events {
            self.consumed_out_of_order_events.insert(self.events.len());
            self.events.push(event);
        }
        self.cursor = self.events.len();
        if self.lent_len.is_some() {
            self.lent_len = Some(self.events.len());
        }
    }

    /// Whether a non-blocking claim probed `signal_name` with a scan window
    /// that reached the end of history (issue #1798).
    #[must_use]
    pub(crate) fn signal_probed_at_frontier(&self, signal_name: &str) -> bool {
        self.frontier_probed_signals.contains(signal_name)
    }

    /// Records a non-blocking probe of `signal_name` when no unconsumed
    /// command event bounds its scan window (issue #1798).
    pub(super) fn note_signal_probe(&mut self, signal_name: &str) {
        let bounded = (self.cursor..self.events.len())
            .any(|index| !self.is_consumed(index) && Self::is_command_event(&self.events[index]));
        if !bounded {
            self.frontier_probed_signals.insert(signal_name.to_string());
        }
    }

    /// Records that a payload-matching wait parked on `signal_name` (issue
    /// #1985).
    ///
    /// A warm resume sends any same-name payload to the parked future and
    /// does not run the predicate. The name is therefore treated as probed,
    /// so `ResidentWorkflow::capture` declines.
    pub(crate) fn note_predicate_signal_wait(&mut self, signal_name: &str) {
        self.frontier_probed_signals.insert(signal_name.to_string());
    }
}
