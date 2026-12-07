//! Timer and mutex grant matching.

use serde_json::Value;

use super::HistoryMatcher;
use super::matches::{HistoryMatch, MutexGrantMatch, TimerFireMatch, TimerScanStep};
use crate::activity_scan_index::ScanTarget;
use crate::event::WorkflowEvent;

impl HistoryMatcher {
    /// Peek forward to determine if `TimerStarted` for the requested ID is the next active deterministic event in history.
    #[must_use]
    pub fn is_timer_started_next(&self, timer_id: &str) -> bool {
        let mut idx = self.cursor;
        while idx < self.events.len() {
            if self.is_consumed(idx) {
                idx += 1;
                continue;
            }
            match &self.events[idx] {
                WorkflowEvent::SignalReceived { .. } => {
                    idx += 1;
                }
                ev if Self::is_update_event(ev) => {
                    idx += 1;
                }
                WorkflowEvent::ExternalSignalRequested { .. }
                | WorkflowEvent::ExternalSignalDelivered { .. }
                | WorkflowEvent::ExternalSignalFailed { .. }
                | WorkflowEvent::ExternalCancelRequested { .. }
                | WorkflowEvent::ExternalCancelDelivered { .. }
                | WorkflowEvent::ExternalCancelFailed { .. }
                // External await event triplets are transparent here (issue #757).
                | WorkflowEvent::ExternalAwaitRequested { .. }
                | WorkflowEvent::ExternalAwaitResolved { .. }
                | WorkflowEvent::ExternalAwaitFailed { .. }
                | WorkflowEvent::ChildWorkflowSpawnedDetached { .. }
                // A cancellable-timer cancel (issue #768) is transparent here.
                | WorkflowEvent::TimerCancelled { .. } => {
                    idx += 1;
                }
                WorkflowEvent::TimerStarted { timer_id: id, .. } => {
                    return id.as_str() == timer_id;
                }
                _ => return false,
            }
        }
        false
    }

    /// Pure, read-only scan: does recorded history contain **any**
    /// `TimerStarted` event for `timer_id`?
    ///
    /// Used by `wait_for_signal_timeout`'s signal-win branch (issue #476). It
    /// decides whether a durable deadline-timer row was ever armed and so
    /// needs a `CancelRaceLosers` teardown. A signal can arrive *before* the
    /// race starts on the live run. Then `match_signal_or_timer` short-circuits
    /// to `SignalWon` without ever recording a `TimerStarted`. No timer row
    /// exists, so no teardown must be emitted. Does not touch the cursor or any
    /// consumption state.
    #[must_use]
    pub fn history_contains_timer_started(&self, timer_id: &str) -> bool {
        self.events.iter().any(|ev| {
            matches!(
                ev,
                WorkflowEvent::TimerStarted { timer_id: id, .. } if id.as_str() == timer_id
            )
        })
    }

    /// Match a timer command against history.
    ///
    /// Expects `TimerStarted { timer_id }` at cursor, then scans for
    /// `TimerFired` with the same `timer_id`.
    pub fn match_timer(&mut self, timer_id: &str) -> HistoryMatch {
        self.match_timer_strict(timer_id, None)
    }

    /// Match a timer command against history, strictly checking duration if provided.
    #[allow(clippy::too_many_lines)]
    pub fn match_timer_strict(
        &mut self,
        timer_id: &str,
        expected_duration: Option<u64>,
    ) -> HistoryMatch {
        if !self.prepare_match() {
            return HistoryMatch::NoMatch;
        }

        let WorkflowEvent::TimerStarted {
            timer_id: recorded_id,
            duration_secs: recorded_duration,
        } = &self.events[self.cursor]
        else {
            return HistoryMatch::Diverged {
                expected: format!("TimerStarted({timer_id})"),
                actual: Self::actual_event_name(&self.events[self.cursor]),

                event_index: i32::try_from(self.cursor).ok(),
            };
        };

        if recorded_id.as_str() != timer_id {
            return HistoryMatch::Diverged {
                expected: format!("TimerStarted({timer_id})"),
                actual: format!("TimerStarted({recorded_id})"),

                event_index: i32::try_from(self.cursor).ok(),
            };
        }

        if let Some(expected) = expected_duration
            && *recorded_duration != expected
        {
            return HistoryMatch::Diverged {
                expected: format!("TimerStarted({timer_id}, duration={expected}s)"),
                actual: format!("TimerStarted({recorded_id}, duration={recorded_duration}s)"),

                event_index: i32::try_from(self.cursor).ok(),
            };
        }

        // Advance past TimerStarted
        self.cursor += 1;

        // The timer scan has the same rules as the activity scan. Only the
        // stop differs: the fire of this timer, not an activity event. The
        // scan steps over a foreign fire and skips a consumed fire. It
        // stashes signals and external events. The first interleaved sibling
        // command becomes the rewind cursor. For example,
        // `join!(ctx.timer(..), ctx.execute_activity(..))` records the timer
        // command first. `settle_terminal` rewinds to the sibling, so each
        // sibling matcher scans again in program order (issues #768 and
        // #1071). A timer fan-out reads the scan index, so its replay is not
        // O(N²) (issue #2338).
        let (fire, first_interleaved_command) =
            self.find_scan_stop(ScanTarget::Timer(timer_id), self.cursor);
        if let Some(fire) = fire {
            let result = HistoryMatch::Matched {
                output: Value::Null,
            };
            return self.settle_terminal(fire, first_interleaved_command, result);
        }

        // Timer was started but never fired — incomplete history.
        //
        // The scan can cross interleaved sibling commands, but it moves no
        // cursor. So no rewind is necessary here. Only `settle_terminal` moves
        // `self.cursor`, on a match. On no match, the cursor stays just after
        // this timer's `TimerStarted`. The suspending `ctx.timer` then parks
        // again, and each interleaved sibling stays for its own matcher, in
        // program order.
        HistoryMatch::NoMatch
    }

    // ── Cancellable / renewable durable timers (issue #768) ──────────────────

    /// Match the *arm* of an author-controlled durable timer against history.
    ///
    /// Positional (like a marker): expects `TimerStarted { timer_id,
    /// duration_secs }` at the current cursor, consumes it, and returns
    /// [`HistoryMatch::Matched`]. Unlike [`Self::match_timer_strict`] it does
    /// **not** scan for a `TimerFired` — arming is non-suspending; the fire is
    /// observed later via [`Self::match_timer_or_cancel`].
    ///
    /// Returns [`HistoryMatch::NoMatch`] when the cursor is past end (first live
    /// arm) and [`HistoryMatch::Diverged`] when a different event / id / duration
    /// is at the cursor.
    pub fn match_timer_arm(&mut self, timer_id: &str, expected_duration: u64) -> HistoryMatch {
        if !self.prepare_match() {
            return HistoryMatch::NoMatch;
        }

        let WorkflowEvent::TimerStarted {
            timer_id: recorded_id,
            duration_secs: recorded_duration,
        } = &self.events[self.cursor]
        else {
            return HistoryMatch::Diverged {
                expected: format!("TimerStarted({timer_id})"),
                actual: Self::actual_event_name(&self.events[self.cursor]),
                event_index: i32::try_from(self.cursor).ok(),
            };
        };

        if recorded_id.as_str() != timer_id {
            return HistoryMatch::Diverged {
                expected: format!("TimerStarted({timer_id})"),
                actual: format!("TimerStarted({recorded_id})"),
                event_index: i32::try_from(self.cursor).ok(),
            };
        }

        if *recorded_duration != expected_duration {
            return HistoryMatch::Diverged {
                expected: format!("TimerStarted({timer_id}, duration={expected_duration}s)"),
                actual: format!("TimerStarted({timer_id}, duration={recorded_duration}s)"),
                event_index: i32::try_from(self.cursor).ok(),
            };
        }

        self.cursor += 1;
        self.advance_to_next_unconsumed_event();
        HistoryMatch::Matched {
            output: Value::Null,
        }
    }

    // ── Durable mutex (issue #691) ───────────────────────────────────────────

    /// Match a durable-mutex acquire against history (issue #691).
    ///
    /// Positional, like a marker or [`Self::match_timer_arm`]. It expects a
    /// [`WorkflowEvent::MutexGranted`] with the matching `key` at the current
    /// cursor and consumes it. It returns [`MutexGrantMatch::Granted`] carrying
    /// the recorded `lock_seq`/`acquired_at`. Acquire is a SOLO suspension: its
    /// `MutexGranted` anchor always lands at a clean resume cursor. So no forward
    /// scan and no other-scan skip-list changes are needed.
    ///
    /// Returns [`MutexGrantMatch::NoMatch`] when the cursor is past end. That is
    /// the first live acquire, and the caller suspends on an `AcquireMutex`
    /// command. Returns [`MutexGrantMatch::Diverged`] when a different event /
    /// key is at the cursor.
    pub fn match_mutex_granted(&mut self, key: &str) -> MutexGrantMatch {
        if !self.prepare_match() {
            return MutexGrantMatch::NoMatch;
        }

        let WorkflowEvent::MutexGranted {
            key: recorded_key,
            lock_seq,
            acquired_at,
        } = &self.events[self.cursor]
        else {
            return MutexGrantMatch::Diverged {
                expected: format!("MutexGranted({key})"),
                actual: Self::actual_event_name(&self.events[self.cursor]),
                event_index: i32::try_from(self.cursor).ok(),
            };
        };

        if recorded_key.as_str() != key {
            return MutexGrantMatch::Diverged {
                expected: format!("MutexGranted({key})"),
                actual: format!("MutexGranted({recorded_key})"),
                event_index: i32::try_from(self.cursor).ok(),
            };
        }

        let lock_seq = *lock_seq;
        let acquired_at = *acquired_at;
        self.cursor += 1;
        self.advance_to_next_unconsumed_event();
        MutexGrantMatch::Granted {
            lock_seq,
            acquired_at,
        }
    }

    /// Match the *cancel* of an author-controlled durable timer against history.
    ///
    /// Forward-scans from the cursor for the first unconsumed
    /// `TimerCancelled { timer_id }`, claiming it out of order (marks it
    /// consumed) and returning [`HistoryMatch::Matched`].
    ///
    /// Returns [`HistoryMatch::NoMatch`] when no such event exists. That is a
    /// live cancel, and the caller emits a `CancelTimer` command. In strict
    /// replay the caller surfaces the divergence via
    /// [`crate::context::WorkflowContext::check_strict_replay_no_match`].
    ///
    /// # Soundness — the scan STOPS at intervening commands
    ///
    /// The forward scan is deliberately **not** a "skip everything until the
    /// cancel" loop. It shares [`Self::timer_scan_cross_or_stop`]'s
    /// crossable-set discipline **exactly** with [`Self::match_timer_or_cancel`].
    /// It may cross only two kinds of event:
    ///
    /// - (a) already-`is_consumed` events. The workflow ran other operations
    ///   (an activity, a side effect) BEFORE the cancel. Their own `match_*`
    ///   calls consumed those events in program order.
    /// - (b) a small allowlist of genuinely transparent / interleavable events.
    ///   These are markers, side effects, detached-child spawns, sibling
    ///   `reset()` arm/cancel interleaving, stashed signals &
    ///   external-signal/cancel triplets, and update events.
    ///
    /// It STOPS (returns [`HistoryMatch::NoMatch`]) at any UNCONSUMED
    /// command-bearing event NOT on that allowlist. Consider a code change that
    /// moves the `cancel_timer` BEFORE an activity recorded first. Without the
    /// stop, it could claim the trailing `TimerCancelled` across the unconsumed
    /// `ActivityScheduled`. It would then pass strict replay despite a real
    /// command-order change. The stop closes that false negative, as the same
    /// stop does in `match_timer_or_cancel`.
    pub fn match_timer_cancel(&mut self, timer_id: &str) -> HistoryMatch {
        // Reset the blocked-scan flag on entry. The callers read it after a
        // NoMatch return. It tells a blocked scan (divergence) from a genuine
        // live-frontier NoMatch (issue #768).
        self.timer_scan_stopped_at_command = false;
        if !self.prepare_match() {
            return HistoryMatch::NoMatch;
        }
        let mut scan = self.cursor;
        while scan < self.events.len() {
            if self.is_consumed(scan) {
                scan += 1;
                continue;
            }
            // The cancel for THIS timer — claim it out of order.
            if let WorkflowEvent::TimerCancelled { timer_id: id } = &self.events[scan]
                && id.as_str() == timer_id
            {
                self.consumed_out_of_order_events.insert(scan);
                self.advance_to_next_unconsumed_event();
                return HistoryMatch::Matched {
                    output: Value::Null,
                };
            }
            // Any other unconsumed event: cross it if transparent/interleavable,
            // otherwise STOP (a command-ordering point the cancel claim must not
            // cross).
            match self.timer_scan_cross_or_stop(scan, timer_id) {
                TimerScanStep::Cross => scan += 1,
                TimerScanStep::Stop => {
                    self.timer_scan_stopped_at_command = true;
                    break;
                }
            }
        }
        HistoryMatch::NoMatch
    }

    /// One step of the shared crossable-set discipline for the cancellable-timer
    /// forward scans ([`Self::match_timer_or_cancel`] / [`Self::match_timer_cancel`],
    /// issue #768). The caller has already handled its own timer-specific
    /// *target* event(s) and the `is_consumed` skip. This decides what to do
    /// with any OTHER unconsumed event at `scan`.
    ///
    /// Returns [`TimerScanStep::Cross`] for the genuinely transparent /
    /// interleavable classes. It performs the same stashing side effects that
    /// the two callers used inline. The classes are:
    ///
    /// - bookkeeping markers & side effects;
    /// - fire-and-forget detached child spawns;
    /// - a **foreign-id** sibling `reset()`'s
    ///   `[TimerCancelled(x), TimerStarted(x)]` arm/cancel interleaving;
    /// - a **foreign-id** sibling's `TimerFired` (a concurrent `await_fire`
    ///   sibling's own outcome, issue #768);
    /// - stashed signals, external signal/cancel triplets, and update events.
    ///
    /// Returns [`TimerScanStep::Stop`] for any other command-bearing event
    /// (`ActivityScheduled`/`Completed`/`Failed`, an attached `ChildWorkflow*`,
    /// `LocalActivity*`, ...). A timer outcome/cancel claim is NOT allowed to
    /// cross a real command-ordering point. Otherwise a code change that moved
    /// the await/cancel BEFORE such a command would silently pass strict
    /// replay. Factoring this into one shared helper keeps the two scans'
    /// crossable sets provably identical.
    ///
    /// # Same-id `TimerStarted`/`TimerCancelled` is an ANCHOR, not transparent
    ///
    /// The scan is id-aware. An UNCONSUMED **same-id** `TimerStarted` (or
    /// `TimerCancelled`) is this timer's own command-ordering anchor: the arm
    /// that must precede its cancel/fire. So the scan STOPS at it. Only a
    /// **foreign** (different-id) sibling timer's arm/cancel lifecycle is
    /// transparent. Consider strict replay of
    /// `start_timer("idle"); cancel_timer("idle")` with the two lines reordered
    /// to `cancel_timer("idle"); start_timer("idle")`. Without this rule,
    /// `match_timer_cancel("idle")` would skip the unconsumed same-id
    /// `TimerStarted` and claim the later `TimerCancelled`. Then `start_timer`
    /// would consume the start, and a real command-order change would pass.
    #[allow(clippy::too_many_lines)]
    fn timer_scan_cross_or_stop(&mut self, scan: usize, timer_id: &str) -> TimerScanStep {
        match &self.events[scan] {
            // Bookkeeping / fire-and-forget — always cross.
            WorkflowEvent::MarkerRecorded { .. }
            | WorkflowEvent::SideEffectRecorded { .. }
            | WorkflowEvent::ChildWorkflowSpawnedDetached { .. } => TimerScanStep::Cross,
            // A FOREIGN sibling timer's arm/cancel/fire interleaving is
            // transparent. An UNCONSUMED SAME-id `TimerStarted`/`TimerCancelled`
            // is this id's own command-ordering anchor and falls through to
            // `_ => Stop` below. The caller claims this id's own fire/cancel
            // *targets* BEFORE this call. So a same-id one that reaches here is a
            // genuine unconsumed ordering point the scan must not cross.
            //
            // A FOREIGN `TimerFired` is a concurrent-await sibling's own outcome
            // (issue #768). With `tokio::join!(slow.await_fire(),
            // fast.await_fire())` both rows are armed. The worker planner wakes
            // at the minimum deadline, so `fast` may fire first. On replay the
            // `slow` branch is polled first. Its outcome scan must CROSS the
            // unconsumed `TimerFired(fast)` NON-CONSUMINGLY, leaving it for
            // `fast`'s own `match_timer_or_cancel` to claim. It must not treat it
            // as an unrelated command and diverge. A sibling timer fire is a
            // legitimate interleaving, not a command-ordering point.
            WorkflowEvent::TimerStarted { timer_id: id, .. }
            | WorkflowEvent::TimerCancelled { timer_id: id }
            | WorkflowEvent::TimerFired { timer_id: id }
                if id.as_str() != timer_id =>
            {
                TimerScanStep::Cross
            }
            // Signals can arrive while a timer is armed. ExternalSignal /
            // ExternalCancel / ExternalAwait triplets can interleave with an
            // in-flight timer too (issue #492, issue #757). Stash them for
            // their own matchers and cross.
            WorkflowEvent::SignalReceived { .. }
            | WorkflowEvent::ExternalSignalRequested { .. }
            | WorkflowEvent::ExternalSignalDelivered { .. }
            | WorkflowEvent::ExternalSignalFailed { .. }
            | WorkflowEvent::ExternalCancelRequested { .. }
            | WorkflowEvent::ExternalCancelDelivered { .. }
            | WorkflowEvent::ExternalCancelFailed { .. }
            | WorkflowEvent::ExternalAwaitRequested { .. }
            | WorkflowEvent::ExternalAwaitResolved { .. }
            | WorkflowEvent::ExternalAwaitFailed { .. } => {
                self.stash_transparent_external_event(scan);
                TimerScanStep::Cross
            }
            // Update events are transparent to the timer scan.
            e if Self::is_update_event(e) => TimerScanStep::Cross,
            // Any other UNCONSUMED command-bearing event is a real ordering point
            // the timer scan is NOT allowed to cross.
            _ => TimerScanStep::Stop,
        }
    }

    /// Observe a cancellable durable timer's outcome (issue #768).
    ///
    /// Forward-scans from the cursor for the **first** unconsumed
    /// `TimerFired { timer_id }` or `TimerCancelled { timer_id }`. Whichever
    /// appears first in history decides the outcome (`Fired` vs `Cancelled`).
    /// That gives a genuine fire-vs-cancel race a deterministic recorded-order
    /// resolution. Claims the winning event (marks it consumed).
    ///
    /// Returns [`TimerFireMatch::NoMatch`] when neither is recorded yet (the
    /// timer is armed but unresolved, or the cursor is past end): the caller
    /// re-arms idempotently and suspends.
    ///
    /// # Soundness — the scan STOPS at intervening commands (issue #768)
    ///
    /// The forward scan is deliberately **not** a "skip everything until the
    /// outcome" loop. It may cross only two kinds of event:
    ///
    /// - (a) already-`is_consumed` events. This is the legitimate case where
    ///   the workflow ran other operations (an activity, a side effect) BEFORE
    ///   awaiting the timer. Their own `match_*` calls consumed those events in
    ///   program order.
    /// - (b) a small allowlist of genuinely transparent / interleavable events.
    ///   It mirrors [`Self::match_timer_strict`]'s transparent set. That set
    ///   holds markers, side effects, detached-child spawns and the reset
    ///   `TimerCancelled`/`TimerStarted` interleaving. It also holds stashed
    ///   signals & external-signal/cancel triplets, update events, and a
    ///   foreign sibling's `TimerFired`.
    ///
    /// It STOPS (returns [`TimerFireMatch::NoMatch`]) at any UNCONSUMED
    /// command-bearing event NOT on that allowlist
    /// (`ActivityScheduled`/`Completed`/`Failed`, attached `ChildWorkflow*`,
    /// `LocalActivity*`, ...). Consider a code change that awaits the timer
    /// BEFORE such a command. Without the stop, the scan would claim the
    /// trailing `TimerFired` across the unrelated command. It would then pass
    /// strict replay despite a real command-order change. Stopping surfaces it
    /// as a non-determinism divergence instead. The crossable set is shared
    /// verbatim with [`Self::match_timer_cancel`] via
    /// [`Self::timer_scan_cross_or_stop`].
    pub fn match_timer_or_cancel(&mut self, timer_id: &str) -> TimerFireMatch {
        // Reset the blocked-scan flag on entry (see `match_timer_cancel`, issue
        // #768).
        self.timer_scan_stopped_at_command = false;
        if !self.prepare_match() {
            return TimerFireMatch::NoMatch;
        }
        let mut scan = self.cursor;
        while scan < self.events.len() {
            if self.is_consumed(scan) {
                scan += 1;
                continue;
            }
            // The resolving outcome for THIS timer — claim it (recorded-order
            // fire-vs-cancel resolution). A foreign `TimerFired` (a concurrent
            // `await_fire` sibling's outcome) is delegated to the shared
            // crossable-set helper below. That helper CROSSES it non-consumingly,
            // so the sibling's own scan claims it. A genuine command-bearing
            // event STOPS the scan there.
            match &self.events[scan] {
                WorkflowEvent::TimerFired { timer_id: id } if id.as_str() == timer_id => {
                    self.consumed_out_of_order_events.insert(scan);
                    self.advance_to_next_unconsumed_event();
                    return TimerFireMatch::Fired;
                }
                WorkflowEvent::TimerCancelled { timer_id: id } if id.as_str() == timer_id => {
                    self.consumed_out_of_order_events.insert(scan);
                    self.advance_to_next_unconsumed_event();
                    return TimerFireMatch::Cancelled;
                }
                _ => {}
            }
            // Any other unconsumed event: cross it if transparent/interleavable,
            // otherwise STOP. Otherwise a code change that awaited the timer
            // BEFORE such a command would silently claim a future TimerFired
            // across it. It would then pass strict replay (issue #768). The
            // crossable set is shared verbatim with `match_timer_cancel`.
            match self.timer_scan_cross_or_stop(scan, timer_id) {
                TimerScanStep::Cross => scan += 1,
                TimerScanStep::Stop => {
                    self.timer_scan_stopped_at_command = true;
                    break;
                }
            }
        }
        TimerFireMatch::NoMatch
    }
}
