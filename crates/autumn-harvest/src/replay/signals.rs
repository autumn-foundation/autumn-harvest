//! Signal matching and pending signal claims.

use serde_json::Value;
use std::collections::HashSet;

use super::matches::HistoryMatch;
use super::{HistoryMatcher, SignalPredicate};
use crate::event::WorkflowEvent;

impl HistoryMatcher {
    /// Match a signal wait command against history.
    ///
    /// Expects `SignalReceived { signal_name }` at the current cursor.
    ///
    /// # Known limitation (issue #1071 / #768 finding 5.1)
    ///
    /// The forward scan of this method (and of `match_timer_strict` /
    /// `scan_activity_terminal`) crosses an interleaved sibling's `TimerFired`
    /// NON-CONSUMINGLY when the awaited signal wins. That advances the cursor
    /// PAST the fire. That fire can belong to a **cancellable timer** (issue
    /// #768: `ctx.start_timer(...)` + `TimerHandle::await_fire()`) composed with
    /// this plain signal wait in the SAME suspension batch. An example is
    /// `join!(ctx.wait_for_signal("go"), handle.await_fire())`, where history
    /// records the cancellable timer's `TimerFired` BEFORE the signal. Then the
    /// signal-win strands that fire BEHIND the cursor. `await_fire` resolves via
    /// `match_timer_or_cancel`, whose outcome scan only moves FORWARD from the
    /// cursor. So it misses the behind-cursor fire and cannot resolve, and
    /// strict `WorkflowReplayer` replay diverges. On a live worker this
    /// self-heals (the arm re-fires), but the composition is unsupported. Use
    /// `ctx.receive_signal_timeout` (issue #476) for a signal-or-deadline
    /// shape. Pinned by
    /// `known_limitation_signal_wait_composed_with_cancellable_await_fire_diverges_on_reversed_order`.
    #[allow(clippy::too_many_lines)]
    pub fn match_signal(&mut self, signal_name: &str) -> HistoryMatch {
        self.match_signal_inner(signal_name, None, None)
    }

    /// [`match_signal`](Self::match_signal) that takes only a payload for
    /// which `predicate` is `true` (issue #1985).
    ///
    /// A same-name signal that fails the predicate stays buffered for a later
    /// wait. Its event index is excused from the unconsumed-history check.
    /// The scan then continues. The predicate must be a pure function of the
    /// payload, or replay can take a different event.
    pub fn match_signal_where(
        &mut self,
        signal_name: &str,
        predicate: &dyn Fn(&Value) -> bool,
    ) -> HistoryMatch {
        self.match_signal_inner(signal_name, None, Some(&|_, payload| predicate(payload)))
    }

    /// [`match_signal_where`](Self::match_signal_where) with the verdict
    /// already taken: a signal matches only if its event index is in
    /// `accepted` (issue #1985).
    ///
    /// `WorkflowContext` runs the author predicate over
    /// [`signal_candidates`](Self::signal_candidates) with no lock held. A
    /// predicate that calls back into the context then cannot deadlock on
    /// the matcher lock, and a panic in it cannot poison the lock.
    pub(crate) fn match_signal_accepting(
        &mut self,
        signal_name: &str,
        accepted: &HashSet<usize>,
    ) -> HistoryMatch {
        self.match_signal_inner(
            signal_name,
            None,
            Some(&|index, _| accepted.contains(&index)),
        )
    }

    /// [`match_signal`](Self::match_signal) for a **race branch** (issue #950).
    ///
    /// Identical scanning, with one difference: an interleaved event this scan
    /// does not recognise never diverges. The scan crosses it as a sibling
    /// command and continues. Reaching the end of history without the signal
    /// returns [`HistoryMatch::NoMatch`], not a divergence.
    ///
    /// `match_signal`'s divergence-on-stray-event behaviour exists for a *solo*
    /// `wait_for_signal`. Say the workflow expected a signal at this cursor and
    /// history holds something else. That is a real code/history disagreement.
    /// Parking on a signal that never arrives would hang the workflow forever
    /// (issue #768). Inside a `ctx.race()` neither premise holds. Sibling
    /// branches legitimately record their own dispatch and terminal events
    /// around this one. That is the whole point of a mixed batch. A signal
    /// branch that simply lost the race has **no recorded event at all**. That
    /// is the normal outcome, not a divergence. A race branch also cannot hang
    /// the workflow on a never-arriving signal. Some other branch resolves it,
    /// and the `race_winner:{seq}` marker fixes the outcome for every later
    /// replay.
    /// `settle_marker` is this race's own `race_winner:{seq}` marker name. It
    /// **bounds** the scan. A `SignalReceived` recorded at or after that marker
    /// was delivered once the race had already resolved. So it cannot be this
    /// branch's resolution. It belongs to a later waiter. Without the bound, a
    /// *losing* signal branch would scan to end-of-history and silently consume
    /// that signal. The real `ctx.wait_for_signal` that owns it would then stay
    /// parked on a signal already delivered.
    pub fn match_race_signal(&mut self, signal_name: &str, settle_marker: &str) -> HistoryMatch {
        self.match_signal_inner(signal_name, Some(settle_marker), None)
    }

    /// Is the event at `index` the marker `name`?
    ///
    /// A race can settle on its first poll from a signal that arrived before
    /// it opened. It then arms no other branch, so its winner marker follows
    /// its open marker. On replay, a timer, activity or child branch meets
    /// that marker where its own start event would be.
    pub(crate) fn is_marker_at(&self, index: Option<i32>, name: &str) -> bool {
        index
            .and_then(|index| usize::try_from(index).ok())
            .and_then(|index| self.events.get(index))
            .is_some_and(|event| {
                matches!(
                    event,
                    WorkflowEvent::MarkerRecorded { name: recorded, .. } if recorded == name
                )
            })
    }

    /// `tolerate_interleaved` carries the race's settlement-marker name when the
    /// caller is a `ctx.race()` branch, and is `None` for a solo
    /// `wait_for_signal`.
    ///
    /// `predicate` is `None` for a plain wait. For a payload-matching wait
    /// (issue #1985), a same-name signal must also satisfy it. It takes the
    /// event index and the payload.
    ///
    /// The scan walks events one by one. [`Self::signal_scan_step`] holds the
    /// rule for each event. In a wide fan-out, a wait that is not a race
    /// branch leaves the walk by the rule of [`Self::leaves_walk`]. It then
    /// continues on the scan index (issue #2349). A race branch keeps the
    /// walk. It must stop at its own settle marker, and the index has no
    /// lookup by marker name.
    fn match_signal_inner(
        &mut self,
        signal_name: &str,
        tolerate_interleaved: Option<&str>,
        predicate: Option<SignalPredicate<'_>>,
    ) -> HistoryMatch {
        if let Some(output) = self.claim_buffered_signal(signal_name, predicate) {
            return HistoryMatch::Matched { output };
        }

        self.advance_to_next_unconsumed_event();
        if !self.is_replaying() {
            return HistoryMatch::NoMatch;
        }

        let from = self.cursor;
        let len = self.events.len();
        // `first_interleaved_command` is the rewind target. On a win, the
        // cursor returns to the first sibling command crossed, so its own
        // matcher claims each one in program order. It is NOT a verdict. A
        // crossed command may belong to a sibling branch of this decision (a
        // #950 mixed batch, which parks). Or it may be stray (issue #768, which
        // must nd-block). This scan runs too early to tell. See the
        // sibling-command arm of `signal_scan_step` for why that verdict is
        // deferred to the end of the cycle.
        let mut first_interleaved_command = None;
        let mut at = from;
        while at < len {
            if tolerate_interleaved.is_none()
                && self.leaves_walk(at - from, first_interleaved_command.is_some())
            {
                self.activity_scan_index.note_walk(at - from);
                self.activity_scan_index
                    .extend(&self.events, Self::activity_scan_role);
                return self.match_indexed_signal(
                    signal_name,
                    predicate,
                    at,
                    first_interleaved_command,
                );
            }
            if !self.is_consumed(at)
                && let Some(result) = self.signal_scan_step(
                    at,
                    signal_name,
                    tolerate_interleaved,
                    predicate,
                    &mut first_interleaved_command,
                )
            {
                self.activity_scan_index.note_walk(at - from);
                return result;
            }
            at += 1;
        }
        self.activity_scan_index.note_walk(at - from);

        // The signal scan reached the end of history without finding the
        // signal: the awaited signal has not arrived yet, so this wait parks.
        // The indexed scan ends the same way.
        //
        // Any interleaved command crossed on the way was crossed
        // NON-CONSUMINGLY, so it is left for its own claimer. Examples are a
        // sibling's `ActivityScheduled`/`ChildWorkflowStarted`, or a
        // `TimerStarted`/`TimerCancelled`/detached spawn. That is what makes
        // returning `NoMatch` here safe for BOTH readings of a crossed command:
        //
        //   * A sibling branch of this decision claims it later in the same
        //     cycle (the #950 mixed batch). The frontier is then clean when the
        //     body suspends, and the park is correct.
        //   * Nothing claims it (a stray left by code that no longer runs,
        //     issue #768). It is still unconsumed at suspend. The
        //     end-of-cycle drift guard in `executor.rs` then fails the cycle.
        //     The run does not park forever on a signal that never arrives.
        //     Strict and canary replay use `history_has_unconsumed_events()`.
        //     The worker path uses `first_unconsumed_command_event()` (issue
        //     #1791). The #603 gate then ND-blocks the run.
        //
        // Deciding that here instead would mean guessing, since this scan runs
        // before the sibling branches of the same decision are polled. A guess
        // here is exactly how an advertised `join!(wait_for_signal, ctx.timer)`
        // came to be nd-blocked on its first wake (PR #1245).
        HistoryMatch::NoMatch
    }

    /// The rule of the signal scan for the unconsumed event at `at` (issue
    /// #2349).
    ///
    /// It returns the result of the wait, or `None` to continue. The walk of
    /// [`Self::match_signal_inner`] calls it for each unconsumed event.
    /// [`Self::match_indexed_signal`] calls it for each barrier only. For any
    /// other event, it at most sets `first_interleaved_command`.
    #[inline(always)]
    #[allow(
        clippy::too_many_lines,
        clippy::inline_always,
        reason = "one arm per event class; callgrind: a call costs about 60 instructions on each wait"
    )]
    pub(super) fn signal_scan_step(
        &mut self,
        at: usize,
        signal_name: &str,
        tolerate_interleaved: Option<&str>,
        predicate: Option<SignalPredicate<'_>>,
        first_interleaved_command: &mut Option<usize>,
    ) -> Option<HistoryMatch> {
        match &self.events[at] {
            WorkflowEvent::SignalReceived {
                signal_name: recorded_name,
                payload,
            } if recorded_name == signal_name
                && predicate.is_some_and(|accepts| !accepts(at, payload)) =>
            {
                // A payload-matching wait rejects this payload (issue
                // #1985). Buffer it for a later wait and keep scanning.
                self.predicate_rejected_signal_events.insert(at);
                self.stash_transparent_external_event(at);
                None
            }
            WorkflowEvent::SignalReceived {
                signal_name: recorded_name,
                payload,
            } if recorded_name == signal_name => {
                let output = payload.clone();
                self.consumed_signal_events.insert(at);
                self.cursor = first_interleaved_command.unwrap_or_else(|| at.saturating_add(1));
                self.advance_to_next_unconsumed_event();

                Some(HistoryMatch::Matched { output })
            }
            WorkflowEvent::SignalReceived { .. } => {
                self.stash_transparent_external_event(at);
                None
            }
            ev if Self::is_update_event(ev) => {
                // Update events are transparent to signal scanning.
                None
            }
            // A reserved deadline timer (issue #476's
            // `__signal_timeout:{seq}:{name}` convention) for THIS awaited
            // signal. It is a spent deadline from this wait's own
            // signal-or-deadline composition, recorded earlier in the batch.
            // The plain signal ultimately won AFTER the deadline event. Cross it
            // WITHOUT setting `first_interleaved_command`; its paired
            // `TimerFired` crosses via the arm below. Then the scan finds the
            // awaited signal recorded after the spent deadline. On the win, the
            // reserved events end up behind the cursor and never flag early
            // completion (issue #1071 manifestation #3).
            //
            // The guard is scoped to THIS signal's OWN name. Take a reserved
            // deadline for a DIFFERENT signal name, for example while this scan
            // matches `wait_for_signal("a")` and a concurrent
            // `receive_signal_timeout("b", …)` armed `__signal_timeout:N:b`. It
            // belongs to that sibling race's own `match_signal_or_timer("b")`.
            // That call re-anchors positionally on its `TimerStarted`. Crossing
            // a FOREIGN reserved timer WITHOUT rewind here would advance the
            // cursor past the sibling's reserved events. Its later poll could
            // then no longer find its own `TimerStarted`. The result is a false
            // EarlyCompletion or a re-armed spent timer (PR #1084). So a
            // foreign-name reserved timer falls through to the generic
            // `TimerStarted` rewind arm below, as a genuine user `ctx.timer`
            // sibling does. That arm sets `first_interleaved_command`, so the
            // sibling race / `match_timer_strict` re-matches after the win.
            //
            // NOTE (issue #1071): this arm assumes the SAME-name reserved
            // deadline is SPENT: the signal won after the deadline event was
            // recorded. It does not disambiguate a same-name race still OPEN at
            // this cursor that races THIS plain wait for the same signal. An
            // example is a plain `wait_for_signal("go")` interleaved with a
            // still-open `receive_signal_timeout("go", …)` in the same batch.
            // That composition is an unsupported/exotic shape.
            WorkflowEvent::TimerStarted { timer_id, .. }
                if Self::signal_timeout_race_name(timer_id.as_str()) == Some(signal_name) =>
            {
                None
            }
            // Issue #950: a race branch's scan stops at its OWN settlement
            // marker. This arm MUST precede the generic sibling-command arm
            // below, which also matches `MarkerRecorded`. Otherwise that arm
            // would swallow the bound. A losing signal branch would then scan
            // past the resolved race and consume a signal that belongs to a
            // later `ctx.wait_for_signal`.
            WorkflowEvent::MarkerRecorded { name, .. }
                if tolerate_interleaved == Some(name.as_str()) =>
            {
                Some(HistoryMatch::NoMatch)
            }
            // An interleaved sibling COMMAND. Cross it as an interleaved command
            // and keep scanning for the awaited signal. On a win the scan rewinds
            // to it, so its own matcher claims it in program order.
            //
            // Two histories put a command here and they are NOT
            // distinguishable at this point:
            //
            //   * a sibling branch of THIS decision (issue #950) —
            //     `join!(ctx.wait_for_signal(..), ctx.timer(..))` or
            //     `join!(ctx.wait_for_signal(..), ctx.execute_activity(..))`.
            //     `join!` polls the signal first. So the batch records the
            //     sibling's `TimerStarted`/`ActivityScheduled` and nothing for
            //     the signal wait. On the next drive this scan starts ON that
            //     event, and the sibling's own `match_timer_strict` /
            //     `scan_activity_terminal` claims it later in the same cycle.
            //     The correct outcome is a park.
            //   * a STRAY command left by code that no longer runs (issue #768,
            //     and the `[TimerCancelled, TimerStarted]` pair a
            //     same-cycle `reset()` records). Nothing claims it, and
            //     parking would wait forever on a signal that never arrives.
            //
            // What separates them is not the event. It is whether anything in
            // this decision claims it. This scan cannot know that, because it
            // runs BEFORE the sibling branches are polled. So it crosses
            // everything NON-CONSUMINGLY. Each event stays claimable exactly
            // once by `match_timer_cancel` / `match_timer_arm` / etc. The
            // end-of-cycle drift guard in `executor.rs` gives the verdict.
            // Strict and canary replay use
            // `history_has_unconsumed_events()`. The worker path uses
            // `first_unconsumed_command_event()` (issue #1791).
            //
            // The issue #768 stray-command protection is preserved in OUTCOME,
            // pinned by
            // `interleaved_sibling_signal_stray_timer_started_still_diverges`
            // — while the mixed batch parks, pinned by
            // `mixed_join_signal_timer_and_activity_parks_after_the_activity_resolves`.
            // Deciding here instead is what left an advertised mixed
            // composition nd-blocked on its first wake (PR #1245). The same
            // choice is already made for `wait_for_signal_timeout`'s
            // strict-`Suspended` arm.
            //
            // This completes the "full mixed-batch parity for the signal
            // wait" that issue #1071 scoped out. The sets mirror
            // `activity_scan_role`, which the activity and timer scans
            // share (issue #2338). Keep them in sync.
            WorkflowEvent::ActivityScheduled { .. }
            | WorkflowEvent::ChildWorkflowStarted { .. }
            | WorkflowEvent::LocalActivityScheduled { .. }
            | WorkflowEvent::MarkerRecorded { .. }
            | WorkflowEvent::SideEffectRecorded { .. }
            | WorkflowEvent::ChildWorkflowSpawnedDetached { .. }
            | WorkflowEvent::TimerCancelled { .. }
            | WorkflowEvent::TimerStarted { .. } => {
                first_interleaved_command.get_or_insert(at);
                None
            }
            // Progress and terminal events of those concurrent siblings are
            // transparent to this scan. So is a foreign timer's fire: a sibling
            // deadline that fired before the awaited signal arrived. An example
            // is a concurrent `receive_signal_timeout`/`ctx.timer` in the same
            // batch whose `TimerFired` is recorded ahead of the delivered
            // `SignalReceived` (issue #1071 manifestation #3). Cross them
            // NON-CONSUMINGLY, leaving each for its own matcher to claim, and
            // keep scanning for the awaited signal. `activity_scan_role` gives
            // the activity and timer scans the same treatment. Keep the two
            // sets in sync (issues #1071, #950 and #2338).
            //
            // Crossing non-consumingly keeps the issue #768 stray-command
            // protection intact without a scan-time guess. Take a lone stale
            // `TimerFired`, or any other event here, that no branch of this
            // decision claims. It is still unconsumed at suspend and nd-blocks
            // there.
            WorkflowEvent::ActivityStarted { .. }
            | WorkflowEvent::ActivityHeartbeat { .. }
            | WorkflowEvent::ActivityCompleted { .. }
            | WorkflowEvent::ActivityFailed { .. }
            | WorkflowEvent::ActivityTimedOut { .. }
            | WorkflowEvent::ChildWorkflowCompleted { .. }
            | WorkflowEvent::ChildWorkflowFailed { .. }
            | WorkflowEvent::LocalActivityCompleted { .. }
            | WorkflowEvent::LocalActivityFailed { .. }
            | WorkflowEvent::TimerFired { .. } => None,
            // ExternalSignal event triplets can appear before SignalReceived
            // when a mixed batch wrote signal events first, for example
            // tokio::join!(wait_for_signal, signal_external).
            // ExternalCancel/ExternalAwait triplets are likewise transparent
            // here (issue #492, issue #757). Stash them for their own matchers.
            WorkflowEvent::ExternalSignalRequested { .. }
            | WorkflowEvent::ExternalSignalDelivered { .. }
            | WorkflowEvent::ExternalSignalFailed { .. }
            | WorkflowEvent::ExternalCancelRequested { .. }
            | WorkflowEvent::ExternalCancelDelivered { .. }
            | WorkflowEvent::ExternalCancelFailed { .. }
            | WorkflowEvent::ExternalAwaitRequested { .. }
            | WorkflowEvent::ExternalAwaitResolved { .. }
            | WorkflowEvent::ExternalAwaitFailed { .. } => {
                self.stash_transparent_external_event(at);
                None
            }
            other => {
                // Issue #950: inside a race, an unrecognised event is a
                // sibling branch's own command/terminal, not a divergence. Cross
                // it as an interleaved command, so a later win rewinds the
                // cursor to it for its own claimer. Keep scanning, bounded by
                // the race's own settlement marker.
                //
                // Checked BEFORE the `is_some()` early-return below. That
                // guard makes the SOLO wait stop after one crossed event. This
                // arm SETS `first_interleaved_command`. So ordering it second
                // would let a race branch cross exactly one event and then bail.
                // The normal shape is two events (`ActivityScheduled` +
                // `ActivityStarted`) before the signal.
                // The settlement-marker bound is applied by its own arm
                // above, ahead of the sibling-command arm.
                if tolerate_interleaved.is_some() {
                    first_interleaved_command.get_or_insert(at);
                    return None;
                }
                if first_interleaved_command.is_some() {
                    return Some(HistoryMatch::NoMatch);
                }
                Some(HistoryMatch::Diverged {
                    expected: format!("SignalReceived({signal_name})"),
                    actual: Self::actual_event_name(other),

                    event_index: i32::try_from(self.cursor).ok(),
                })
            }
        }
    }

    /// Continues the signal scan of [`Self::match_signal_inner`] from `from`
    /// on the scan index (issue #2349).
    ///
    /// The scan visits each unconsumed barrier in history order, and runs
    /// [`Self::signal_scan_step`] on it. Between two barriers, it looks up
    /// the first interleaved command once. Every other event is a step for
    /// the walk too. So the scan ends with the result, cursor and stash of
    /// the walk.
    fn match_indexed_signal(
        &mut self,
        signal_name: &str,
        predicate: Option<SignalPredicate<'_>>,
        mut from: usize,
        mut first_interleaved_command: Option<usize>,
    ) -> HistoryMatch {
        // A cut view hides the tail, so no position at or past `len` counts.
        let len = self.events.len();
        loop {
            let (index, consumed) = self.index_and_consumed();
            let barrier = index
                .first_barrier(from, |p| consumed.contains(p))
                .filter(|&p| p < len);
            if first_interleaved_command.is_none() {
                let limit = barrier.unwrap_or(len);
                first_interleaved_command = self.first_signal_interleaved(signal_name, from, limit);
            }
            let Some(at) = barrier else {
                // The end of history. The wait parks, as at the end of the
                // walk.
                return HistoryMatch::NoMatch;
            };
            if let Some(result) = self.signal_scan_step(
                at,
                signal_name,
                None,
                predicate,
                &mut first_interleaved_command,
            ) {
                return result;
            }
            from = at + 1;
        }
    }

    /// The first unconsumed command in `from..limit` that the signal scan of
    /// `signal_name` crosses as an interleaved command (issue #2349).
    ///
    /// The index files every `TimerStarted` as interleaved. The signal scan
    /// steps over a deadline timer of its own signal, so the lookup skips that
    /// timer and asks again.
    fn first_signal_interleaved(
        &mut self,
        signal_name: &str,
        mut from: usize,
        limit: usize,
    ) -> Option<usize> {
        loop {
            let (index, consumed) = self.index_and_consumed();
            let at = index
                .first_interleaved(from, |p| consumed.contains(p))
                .filter(|&p| p < limit)?;
            match &self.events[at] {
                WorkflowEvent::TimerStarted { timer_id, .. }
                    if Self::signal_timeout_race_name(timer_id.as_str()) == Some(signal_name) =>
                {
                    from = at + 1;
                }
                _ => return Some(at),
            }
        }
    }

    /// Cursor-bound claim for push-based signal handler dispatch (issue #546).
    ///
    /// Unlike [`match_signal`](Self::match_signal), which resolves a single
    /// pull-based wait at the current cursor position, this claims **every**
    /// unclaimed payload. It takes each currently-stashed
    /// `SignalReceived { signal_name }` that nothing else claimed yet, in
    /// ascending event order. "Currently stashed" is the key constraint. This
    /// method calls [`prepare_match`](Self::prepare_match), the same
    /// cursor-advancing, signal-draining sweep every other `match_*` method
    /// opens with. It then inspects only `pending_signals`. It never reaches
    /// ahead of wherever the workflow's own code-driven cursor progression has
    /// carried the matcher so far.
    ///
    /// This is deliberate and is the fix for a real production bug (issue
    /// #546). An earlier version of this method also indexed and claimed
    /// *every* recorded `SignalReceived` for `name`, regardless of cursor
    /// position. A handler registered at the top of a workflow function could
    /// then fire on a signal recorded *after* an activity or timer. The
    /// workflow had not reached that activity or timer yet in this replay
    /// cycle. That silently reordered observable side effects relative to
    /// history. `prepare_match`'s `drain_early_signals` sweep halts at the
    /// first non-transparent event (an `ActivityScheduled`, `TimerStarted`,
    /// etc. not yet consumed). So a signal recorded after such an event stays
    /// invisible here. It appears once the workflow body's own `match_*` call
    /// for that event advances the cursor past it. This exactly mirrors
    /// `wait_for_signal`'s own history-order contract.
    ///
    /// Claiming marks the returned event indices consumed. So a later
    /// `wait_for_signal`/`receive_signal` call for the same name does not see
    /// them again, and vice versa. The two consumption styles never
    /// double-deliver a single `SignalReceived` event. Calling this again
    /// immediately (with no intervening cursor advancement) for the same
    /// `signal_name` returns an empty `Vec`.
    ///
    /// An event reserved for an open signal-or-deadline race for the same
    /// name (see [`Self::race_reserved_signal_events`]) is never claimed
    /// here, regardless of call order. A push handler must not silently steal
    /// the signal that a concurrent `receive_signal_timeout` /
    /// `wait_for_signal_timeout` race waits to resolve on. In practice the
    /// race's own unconsumed `TimerStarted` already blocks the cursor from
    /// reaching that signal at all (see the field doc). So this is a second,
    /// independent layer of protection, not the only one.
    ///
    /// Returns `(event_index, payload)` pairs, not just payloads. A caller
    /// that dispatches to *multiple* differently-named handlers in one pump
    /// (as [`WorkflowContext`](crate::context::WorkflowContext) does) can then
    /// sort by index. It then dispatches in true historical order across
    /// handler names, not just within one name.
    pub(crate) fn claim_pending_signal(&mut self, signal_name: &str) -> Vec<(usize, Value)> {
        self.prepare_match();
        self.note_signal_probe(signal_name);

        let reserved = &self.race_reserved_signal_events;
        let matched = self
            .pending_signals
            .take_of_name(signal_name, |entry| !reserved.contains(&entry.index));
        // `stash_signal` already put every stashed entry's index in
        // `consumed_signal_events` at stash time. Re-asserting it here makes
        // the no-double-delivery invariant explicit at the point of use. The
        // reader need not trace it back to the stash call site.
        for entry in &matched {
            self.consumed_signal_events.insert(entry.index);
        }
        matched
            .into_iter()
            .map(|entry| (entry.index, entry.payload))
            .collect()
    }

    /// Cursor-bound claim of the **single oldest** buffered signal for
    /// non-blocking drain (issue #775).
    ///
    /// This is the single-occurrence sibling of
    /// [`claim_pending_signal`](Self::claim_pending_signal) and the matcher
    /// engine for [`WorkflowContext::try_receive_signal`](crate::context::WorkflowContext::try_receive_signal).
    /// Like `match_signal`'s fast path, it removes exactly one entry from
    /// `pending_signals`. But it adds the same two guards `claim_pending_signal`
    /// carries. First, it runs [`prepare_match`](Self::prepare_match), the
    /// cursor-advancing, signal-draining sweep every `match_*` method opens
    /// with. So a signal recorded at, but not yet drained to, the current
    /// cursor is visible. Second, it skips any event reserved for an open
    /// signal-or-deadline race (see [`Self::race_reserved_signal_events`]).
    ///
    /// It inspects only `pending_signals` after `prepare_match`. So it can
    /// never reach ahead of the workflow's own code-driven cursor position. A
    /// signal recorded *after* an unconsumed activity/timer is invisible until
    /// the workflow's own `match_*` call for that event advances the cursor
    /// past it. It **never** falls through to a suspension. A `None` return
    /// means "nothing buffered right now", not "park until a signal arrives".
    ///
    /// The claimed event's index is marked consumed, so a later
    /// `match_signal`/`claim_pending_signal` call for the same name (and vice
    /// versa) will not re-deliver it.
    pub(crate) fn try_claim_pending_signal(&mut self, signal_name: &str) -> Option<Value> {
        self.prepare_match();
        self.note_signal_probe(signal_name);
        let (push, _) = self
            .pending_signals
            .of_name(signal_name)
            .find(|(_, entry)| !self.race_reserved_signal_events.contains(&entry.index))?;
        let entry = self.pending_signals.remove(push)?;
        // Already inserted by `stash_signal`, but re-asserting here makes the
        // no-double-delivery invariant explicit at the point of use (mirrors
        // `claim_pending_signal`).
        self.consumed_signal_events.insert(entry.index);
        Some(entry.payload)
    }

    /// Takes the stashed `signal_name` signal of event `at`, if any (issue
    /// #2349).
    ///
    /// A stash entry names its own `SignalReceived` event. So only a signal
    /// event of that name can have an entry. Any other event needs no search.
    pub(super) fn take_stashed_signal_at(&mut self, at: usize, signal_name: &str) -> Option<Value> {
        if !matches!(
            &self.events[at],
            WorkflowEvent::SignalReceived { signal_name: name, .. } if name == signal_name
        ) {
            return None;
        }
        let (push, _) = self
            .pending_signals
            .of_name(signal_name)
            .find(|(_, entry)| entry.index == at)?;
        self.pending_signals.remove(push).map(|entry| entry.payload)
    }

    /// Settle the bookkeeping for a signal-branch win of a signal-or-deadline
    /// race (issue #476).
    ///
    /// It consumes the winning `SignalReceived` event. It
    /// consumes the stray `TimerFired` of the race timer if history already
    /// records it. If the timer fires only after this replay cycle, the next
    /// full replay re-runs the same scan and consumes it then. Last, it settles
    /// the cursor on the first interleaved sibling command, or just past the
    /// winning signal.
    pub(super) fn settle_race_signal_won(
        &mut self,
        signal_pos: usize,
        first_interleaved_command: Option<usize>,
        timer_id: &str,
    ) {
        self.consumed_signal_events.insert(signal_pos);
        let mut fired_scan = signal_pos + 1;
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
        self.cursor = first_interleaved_command.unwrap_or_else(|| signal_pos.saturating_add(1));
        self.advance_to_next_unconsumed_event();
    }
}
