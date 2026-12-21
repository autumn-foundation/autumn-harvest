//! History matching and the strict replay checks.

use crate::context::WorkflowContext;
use crate::context::state::SignalPumpHold;
use crate::error::{HarvestError, HarvestResult, NonDeterministicDetails};
use crate::replay::HistoryMatcher;
use crate::signal_handler::invoke_signal_handler;
use serde_json::Value;

impl WorkflowContext {
    // ── Internal Helpers ──────────────────────────────────────────────────

    pub(in crate::context) fn nd_error(
        &self,
        reason: String,
        event_index: Option<i32>,
        expected: Option<String>,
        actual: Option<String>,
    ) -> HarvestError {
        let details = NonDeterministicDetails {
            event_index,
            expected: expected.clone(),
            actual: actual.clone(),
            workflow_type: Some(self.workflow_name.clone()),
            build_id: self.build_id.clone(),
        };
        if let Ok(mut slot) = self.nd_details.lock() {
            slot.get_or_insert(details);
        }
        HarvestError::non_deterministic(
            reason,
            event_index,
            expected,
            actual,
            Some(self.workflow_name.clone()),
            self.build_id.clone(),
        )
    }

    /// Is a `NoMatch` at this point a strict-replay divergence?
    ///
    /// `false` under the **canary frontier exception**. An in-flight fixture
    /// (issue #798) has legitimately consumed all of its recorded history. The
    /// next command there is the candidate build making forward progress, not
    /// drift. Outside canary mode, in a *completed*-history strict replay
    /// (`verify_dir`, issue #251), running past the end is a real
    /// early-completion mismatch and stays an error.
    ///
    /// Two forms share this predicate. One is the returning form,
    /// [`check_strict_replay_no_match`](Self::check_strict_replay_no_match).
    /// The other is the deferred form of the built-in side-effect capture
    /// paths. Those record a deferred nd error and do not return `Err`. Their
    /// callers (`system_now`, `new_uuid`, `random_range`, …) return a plain
    /// value, not a `Result`. With one predicate, the exception never drifts
    /// between the two forms (issue #798).
    ///
    /// The `&&` short-circuit keeps the original behaviour exactly. Outside
    /// strict replay the matcher is never locked, so the non-strict path gets
    /// no `pump_signal_handlers` side effect.
    pub(super) fn strict_replay_no_match_is_divergence(&self) -> bool {
        // Issue #1984: a replayed scope cancel cuts history at its horizon.
        // The live cycle parked there, so a no-match there is not drift.
        if self.replays_a_scope_cancel() {
            return false;
        }
        // A replay probe hides a `WorkflowCancelled` seal. Once every event
        // before it is consumed, the body sits where the cancel stopped the
        // run. A no-match there is not drift either. Only a strict replay
        // hides a seal, so the live path never locks the matcher here.
        if self.strict_replay && self.at_cancel_seal_frontier() {
            return false;
        }
        self.strict_replay
            && !(self.canary_mode && self.match_history(|m| m.position() >= m.len()))
            // Issue #952: the FAILING-FRONTIER exception. A history sealed by a
            // terminal `WorkflowFailed` is truncated by construction. The
            // commands of the failing cycle never became events, and no event
            // can be appended to the sealed run. So once every pre-terminal
            // event is consumed, nothing is left to compare a new command
            // against. The `NoMatch` of the transparent tail then means "the
            // run is failing", not drift. Divergence BEFORE that point is still
            // fully reported, because every recorded event is still matched
            // positionally.
            && !self.at_terminal_failure_frontier()
    }

    /// Whether the matcher sits at the **failing frontier** of a history sealed
    /// by a terminal `WorkflowFailed` (issue #952) — see
    /// [`crate::replay::HistoryMatcher::at_terminal_failure_frontier`].
    ///
    /// Locks the matcher directly, not through `match_history`. So this read
    /// triggers no `pump_signal_handlers` post-hook. It is a question ABOUT
    /// the cursor, never a step of it.
    pub(crate) fn at_terminal_failure_frontier(&self) -> bool {
        self.matcher
            .lock()
            .expect("matcher lock poisoned")
            .at_terminal_failure_frontier()
    }

    /// Whether the matcher sits at a hidden `WorkflowCancelled` seal — see
    /// [`crate::replay::HistoryMatcher::at_cancel_seal_frontier`].
    ///
    /// It locks the matcher directly, as
    /// [`Self::at_terminal_failure_frontier`] does.
    pub(crate) fn at_cancel_seal_frontier(&self) -> bool {
        self.matcher
            .lock()
            .expect("matcher lock poisoned")
            .at_cancel_seal_frontier()
    }

    pub(in crate::context) fn check_strict_replay_no_match(
        &self,
        actual_event: &str,
    ) -> HarvestResult<()> {
        if self.strict_replay_no_match_is_divergence() {
            return Err(self.nd_error(
                format!("early completion mismatch: expected <end of history>, got {actual_event}"),
                self.match_history(|m| i32::try_from(m.position()).ok()),
                None,
                None,
            ));
        }
        Ok(())
    }

    /// [`check_strict_replay_no_match`](Self::check_strict_replay_no_match) for a
    /// signal wait (issue #950).
    ///
    /// The generic check treats "the cursor is at end of history" as the canary
    /// frontier. That is the wrong question for a signal wait inside a MIXED
    /// suspension batch. `join!(ctx.wait_for_signal(..), ctx.execute_activity(..))`
    /// records only the sibling's events. The deploy canary can sample the
    /// parked execution while the sibling's `ActivityScheduled` and
    /// `ActivityCompleted` are still unconsumed ahead of the cursor. The signal
    /// branch then has nothing to match. A healthy in-flight park would be
    /// reported as a false non-determinism and block a deploy.
    ///
    /// The frontier question that actually holds for a signal wait is whether
    /// any matching signal remains available at all. Mirrors the #779 fix, which
    /// exempted the child-timeout race's `InProgress` arm for the same reason.
    ///
    /// For a payload-matching wait (issue #1985), only a signal whose event
    /// index is in `accepted` counts as available.
    pub(super) fn check_strict_replay_signal_no_match(
        &self,
        signal_name: &str,
        accepted: Option<&std::collections::HashSet<usize>>,
    ) -> HarvestResult<()> {
        if self.canary_mode
            && !self.match_history(|m| {
                accepted.map_or_else(
                    || m.has_unconsumed_signal(signal_name),
                    |set| m.has_unconsumed_signal_accepting(signal_name, set),
                )
            })
        {
            return Ok(());
        }
        self.check_strict_replay_no_match(&format!("WaitForSignal({signal_name})"))
    }

    pub(in crate::context) fn match_history<F, R>(&self, f: F) -> R
    where
        F: FnOnce(&mut HistoryMatcher) -> R,
    {
        // Every public history read and every command match passes here. In
        // a speculative cycle each one counts as a position read (issue
        // #2008).
        self.note_position_read();
        let result = {
            let mut matcher = self.matcher.lock().expect("matcher lock poisoned");
            f(&mut matcher)
        };
        self.pump_signal_handlers();
        result
    }

    /// Dispatches every push-based signal handler whose target signal has
    /// newly become claimable (issue #546 post-ship hardening).
    ///
    /// Runs after every [`match_history`](Self::match_history) call. So a
    /// handler fires exactly when the workflow's own code-driven cursor
    /// passes its recorded position, never ahead of it. An eager,
    /// cursor-independent full-history scan (the original
    /// `drain_signal_events`) can dispatch a handler too early. It can fire
    /// for a signal recorded *after* an activity or timer that the workflow
    /// has not reached yet in this replay cycle. That silently reorders
    /// observable side effects relative to history.
    /// [`HistoryMatcher::claim_pending_signal`] only inspects signals already
    /// drained into `pending_signals`. The same cursor-bound sweep
    /// (`prepare_match`) opens every other `match_*` call and drains them.
    /// So the claim never reaches ahead of the point where the workflow's
    /// code has driven the matcher.
    ///
    /// Claims across all registered handler names are collected and sorted
    /// by event index *before* any dispatch. So two handlers with different
    /// names fire in true historical order relative to each other, not only
    /// within one name. That is why registration itself does not dispatch
    /// inline (see
    /// [`register_and_dispatch_signal_handler`](Self::register_and_dispatch_signal_handler)).
    /// A pump from a single registration call sees only the handlers
    /// registered so far, not the ones that register on the next line.
    fn pump_signal_handlers(&self) {
        // A signal-phase hold is in force (issue #1252). A caller is part way
        // through a sequence of matcher calls. Its own branches have first
        // claim on the signals now in `pending_signals`. A claim here would
        // give a handler a signal that its rightful waiter never saw. The
        // holder pumps once on release, so nothing is dropped. The claim only
        // waits for the end of that sequence.
        if self
            .signal_pump_hold
            .load(std::sync::atomic::Ordering::Relaxed)
            > 0
        {
            return;
        }

        let names = self
            .signal_registry
            .lock()
            .expect("signal_registry lock poisoned")
            .list_names();
        if names.is_empty() {
            return;
        }

        let mut claims: Vec<(usize, String, Value)> = Vec::new();
        {
            let mut matcher = self.matcher.lock().expect("matcher lock poisoned");
            for name in &names {
                for (idx, payload) in matcher.claim_pending_signal(name) {
                    claims.push((idx, name.clone(), payload));
                }
            }
        }
        if claims.is_empty() {
            return;
        }
        claims.sort_by_key(|(idx, ..)| *idx);

        for (_, name, payload) in claims {
            let handler = self
                .signal_registry
                .lock()
                .expect("signal_registry lock poisoned")
                .get(&name);
            if let Some(handler) = handler {
                invoke_signal_handler(&handler, &name, payload);
            }
        }
    }

    /// Forces one [`pump_signal_handlers`](Self::pump_signal_handlers) sweep
    /// via [`match_history`](Self::match_history)'s post-hook.
    ///
    /// Every other trigger for the pump is a byproduct of another
    /// cursor-advancing call (an activity, timer or signal match). Take a cycle
    /// that registers a handler and then touches history no more before it
    /// completes. Without this call, it never flushes a signal that is already
    /// recorded and claimable. The executor calls this once per cycle, right
    /// after the handler function returns. On the strict and canary replay
    /// paths, it calls this *before* the `history_has_unconsumed_events()`
    /// check. So a signal that a registered handler was going to claim is
    /// never taken for unconsumed history (issue #546). A no-op when no
    /// handlers are registered, the most common case.
    pub(crate) fn flush_pending_signal_handlers(&self) {
        self.match_history(|_| ());
    }

    /// Suspends [`pump_signal_handlers`](Self::pump_signal_handlers) until the
    /// returned guard drops (issue #1252).
    ///
    /// A caller needs this when its *own* matcher calls stand between a
    /// recorded signal and its rightful consumer. Today that is the signal
    /// phase of `race_impl`. Drop the guard and call
    /// [`flush_pending_signal_handlers`](Self::flush_pending_signal_handlers)
    /// to dispatch whatever the phase left unclaimed.
    pub(super) fn hold_signal_pump(&self) -> SignalPumpHold<'_> {
        self.signal_pump_hold
            .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        SignalPumpHold { ctx: self }
    }

    pub(crate) fn is_timer_started_next(&self, timer_id: &str) -> bool {
        let matcher = self.matcher.lock().expect("matcher lock poisoned");
        matcher.is_timer_started_next(timer_id)
    }

    /// Backs the `debug_assert!` on the `Matched` arm of `continue_as_new_impl`
    /// (issue #803). That arm pushes the successor type from the live
    /// argument. This checks that it still equals what history recorded.
    pub(crate) fn recorded_continue_as_new_type_matches(&self, expected: Option<&str>) -> bool {
        let matcher = self.matcher.lock().expect("matcher lock poisoned");
        matcher.recorded_continue_as_new_type_matches(expected)
    }

    /// Returns `true` if there are unconsumed recorded history events that are
    /// not terminal lifecycle events (`WorkflowCompleted`, `WorkflowFailed`,
    /// `WorkflowCancelled`).
    ///
    /// Used by `run_workflow_strict` to detect early-completion non-determinism.
    /// Terminal lifecycle events are excluded because they are appended by the
    /// executor after the workflow returns and are never consumed by workflow
    /// commands.
    ///
    /// The worker path uses the narrower `first_unconsumed_command_event`
    /// (issue #1791).
    pub fn history_has_unconsumed_events(&self) -> bool {
        self.match_history(|m| m.has_non_lifecycle_unconsumed())
    }

    /// Returns the first recorded command event that this cycle did not
    /// consume, as `(event_index, event_name)` (issue #1791).
    ///
    /// See [`crate::replay::HistoryMatcher::first_unconsumed_command_event`].
    /// The read locks the matcher directly, so it runs no signal-handler
    /// pump. A pump here could dispatch a signal handler after the cycle
    /// ends. The read does not move the cursor.
    ///
    /// The `SQLite` query replay uses it to refuse a drifted running run
    /// (issue #2022), as the drive does.
    ///
    /// # Panics
    ///
    /// Panics if the internal matcher mutex is poisoned.
    #[must_use]
    pub fn first_unconsumed_command_event(&self) -> Option<(usize, String)> {
        self.matcher
            .lock()
            .expect("matcher lock poisoned")
            .first_unconsumed_command_event()
    }

    /// Delivered signals this workflow left unconsumed at the current frontier,
    /// keyed by signal name → occurrence count (issue #684).
    ///
    /// Read-only snapshot of the driven matcher's authoritative consumed-set.
    /// The executor's terminal arms (`drive_workflow`) call it. That consumed
    /// set exists only there. They call it **after**
    /// [`flush_pending_signal_handlers`](Self::flush_pending_signal_handlers),
    /// so issue #546 push handlers get their final claim first. The terminal
    /// [`WorkflowOutcome`] carries the returned map out. The **worker** emits
    /// `harvest.signal.unhandled` from it, at the same site and under the same
    /// suppressions as `record_workflow_terminal` (#519).
    ///
    /// Emission does **not** happen here on purpose. The executor runs
    /// upstream of the #603 ND-block gate and the fast-path pause discard. So
    /// an ND-blocked or paused-then-discarded cycle would over-count. In the
    /// worker, beside `record_workflow_terminal`, emission follows the same
    /// suppression rules as #519.
    pub(crate) fn unhandled_signals(&self) -> std::collections::BTreeMap<String, u64> {
        let matcher = self.matcher.lock().expect("matcher lock poisoned");
        matcher.unconsumed_signals_by_name()
    }
}
