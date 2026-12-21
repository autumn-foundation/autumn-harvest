//! History size, replay position and continue-as-new hints.

use crate::context::WorkflowContext;
use crate::context::command::WorkflowCommand;
use crate::context::park::EntitySnapshot;
use crate::error::{HarvestResult, NonDeterministicDetails};
use crate::replay::HistoryMatcher;
use jiff::Timestamp;
use serde_json::Value;

impl WorkflowContext {
    /// Retrieve and clear the structured non-determinism details.
    #[must_use]
    pub fn take_nd_details(&self) -> Option<NonDeterministicDetails> {
        self.nd_details.lock().ok().and_then(|mut slot| slot.take())
    }

    /// The current cursor position in the history events during replay.
    #[must_use]
    pub fn replay_position(&self) -> usize {
        self.note_position_read();
        self.match_history(|m| m.position())
    }

    /// Number of events currently loaded in this workflow execution history.
    ///
    /// The count is the size of the history loaded for this task. It is not the
    /// position the code has reached, and it grows from task to task. A replay
    /// can read a larger value than the live run read at the same code
    /// position. Do not branch workflow commands on it. Use
    /// [`should_continue_as_new`](Self::should_continue_as_new), which records
    /// its answer (issue #2080).
    ///
    /// **Note:** this routes through [`match_history`](Self::match_history), so
    /// its `pump_signal_handlers` post-hook runs. A call here can dispatch a
    /// newly-claimable push signal handler (issue #546). That is fine for
    /// author code that reads history in its normal flow. For a purely
    /// read-only event count with no dispatch side effect, lock the matcher
    /// directly, as [`info`](Self::info) does.
    #[must_use]
    pub fn history_event_count(&self) -> u64 {
        self.match_history(|matcher| matcher.event_count())
    }

    /// Returns `true` when the workflow should checkpoint via `continue_as_new`.
    ///
    /// Two independent triggers, either of which is sufficient:
    ///
    /// 1. **History size** — [`Self::history_event_count`] exceeds the configured
    ///    soft continue-as-new threshold. The engine reads the count only at the
    ///    live frontier. It records the answer (issue #2080).
    /// 2. **Deadline fraction** (issue #772) — the run has consumed at least
    ///    [`WorkflowHistoryPolicy::continue_as_new_deadline_fraction`] of its
    ///    `execution_timeout` budget. This lets a **long-lived, low-event**
    ///    workflow checkpoint *before* the hard `execution_timeout` (issue #243)
    ///    kills it, though its history never nears the event threshold. Unlike
    ///    the public [`deadline`](Self::deadline) accessor, this check measures
    ///    against the **live effective deadline** the timeout scanner enforces.
    ///    That is the `deadline_at` that pause, resume and redrive shift. So a
    ///    healthy run that was paused for a long time does **not** checkpoint
    ///    the moment it resumes.
    ///
    /// **Contract:** when this returns `true`, the workflow **must** call
    /// `continue_as_new` and stop running. That makes the live-deadline read
    /// replay-safe. A `true` decision ends the current run. So no later replay
    /// evaluates the branch again against a differently shifted deadline (see
    /// [`with_deadline`](Self::with_deadline)).
    ///
    /// ## Replay determinism
    ///
    /// The loaded event count grows from task to task. The history-size
    /// trigger therefore never reads it on replay. Each live call records its
    /// answer as a side effect, and a replay reads it back at the same
    /// position. A loop that calls this method once per iteration replays
    /// clean under any threshold.
    ///
    /// A history from before issue #2080 has no record. A checkpoint event at
    /// the cursor reads as `true`. Any other event reads as `false`.
    ///
    /// The deadline check consults the replay-safe recorded clock via a
    /// **tolerant** read ([`deadline_clock_read`](Self::deadline_clock_read)),
    /// so its answer is deterministic across replays and workers. A workflow
    /// with **no** `execution_timeout` records no deadline side-effect (AC4).
    /// The two triggers combine without short-circuiting the deadline check. So
    /// a workflow with a timeout reads the deadline clock whatever the
    /// event-count branch says. The recorded side-effect stream then stays a
    /// pure function of the recorded history at the cursor. It does not depend
    /// on the event count, which varies by task.
    ///
    /// **Cross-version safety (issue #772/#603):** unlike the public
    /// [`system_now`](Self::system_now), the deadline clock read is *tolerant*.
    /// Take an in-flight execution whose history predates #772. It carries no
    /// `SideEffectRecorded{Now}` at this call site, but it does **not**
    /// nd-block. For the recorded part from before the upgrade, the deadline
    /// branch falls back to the history count only. The run gets the feature
    /// once it executes live past its frontier.
    #[must_use]
    pub fn should_continue_as_new(&self) -> bool {
        let by_events = self.history_size_trigger();
        // Evaluate the deadline branch unconditionally (bound before the `||`)
        // so the tolerant clock read it performs is not gated by the
        // event-count trigger.
        let by_deadline = self.deadline_fraction_reached();
        by_events || by_deadline
    }

    /// The history-size trigger of [`should_continue_as_new`](Self::should_continue_as_new)
    /// (issue #2080).
    ///
    /// The loaded event count grows from task to task, so a replay cannot
    /// rederive a live answer from it. At the live frontier this reads the
    /// count and records the answer as a side effect. A replay reads that
    /// record at the same position.
    fn history_size_trigger(&self) -> bool {
        match self.match_history(HistoryMatcher::match_continue_as_new_decision) {
            crate::replay::ContinueAsNewMatch::True => true,
            crate::replay::ContinueAsNewMatch::False => false,
            crate::replay::ContinueAsNewMatch::Frontier => {
                // Issue #1984: a cancelled scope captured the answer of its
                // cancelling cycle. The replay of the scope body reads it, as
                // the other recorded decisions do.
                let due = self
                    .captured_or_drift(self.captured_scope_record(
                        crate::event::SideEffectKind::Custom,
                        Some(crate::replay::CONTINUE_AS_NEW_SIDE_EFFECT_NAME),
                    ))
                    .and_then(|value| {
                        let due = value.as_bool();
                        if due.is_none() {
                            self.record_deferred_nd(
                                "side-effect drift mismatch: the continue-as-new decision that \
                                 a scope cancel recorded is not a boolean"
                                    .to_string(),
                            );
                        }
                        due
                    })
                    .unwrap_or_else(|| self.history_size_exceeded());
                self.push_command(WorkflowCommand::RecordSideEffect {
                    kind: crate::event::SideEffectKind::Custom,
                    name: Some(crate::replay::CONTINUE_AS_NEW_SIDE_EFFECT_NAME.to_string()),
                    value: serde_json::Value::Bool(due),
                });
                due
            }
        }
    }

    /// Record or replay one keyed-entity state snapshot (issue #2259).
    ///
    /// `live` builds the live snapshot. A replay returns the recorded one and
    /// does not call `live`, so a replayed op builds no snapshot that it then
    /// drops. A history from before issue #2259 has no snapshot at this
    /// position, so the call records nothing.
    ///
    /// `recorded` reads a recorded snapshot in place, under the matcher lock.
    /// So a replay that decodes the snapshot does not copy it first.
    ///
    /// A live value past the depth cap or the side-effect cap is not stored.
    /// The call records `omitted(reason)` in its place, so the history stays
    /// loadable. A cancelled scope replays the value it captured.
    ///
    /// # Errors
    ///
    /// A non-determinism error when a cancelled scope captured another record
    /// here.
    pub(crate) fn record_entity_snapshot<R>(
        &self,
        name: &str,
        live: impl FnOnce() -> HarvestResult<Value>,
        omitted: impl FnOnce(&'static str) -> Value,
        recorded: impl Fn(&Value) -> R,
    ) -> HarvestResult<EntitySnapshot<R>> {
        // `recorded` runs user decode code under the matcher lock. A panic
        // there must not poison the lock, because the executor reclaims the
        // history after a handler panic. So the panic is caught inside the
        // lock and resumed after the guard drops.
        let read = |value: &Value| {
            std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| recorded(value)))
        };
        match self.match_history(|m| m.read_entity_snapshot(name, read)) {
            crate::replay::EntitySnapshotMatch::Matched { value } => match value {
                Ok(value) => Ok(EntitySnapshot::Recorded(value)),
                Err(panic) => std::panic::resume_unwind(panic),
            },
            // These arms record nothing. They still build the live value, so a
            // state that does not serialize fails here as it did before.
            crate::replay::EntitySnapshotMatch::NotRecorded => {
                live()?;
                Ok(EntitySnapshot::Absent)
            }
            crate::replay::EntitySnapshotMatch::Diverged { actual } => {
                live()?;
                self.record_deferred_nd(format!(
                    "side-effect drift mismatch: expected SideEffectRecorded(entity_state:{name}), \
                     got SideEffectRecorded(entity_state:{actual})"
                ));
                Ok(EntitySnapshot::Absent)
            }
            crate::replay::EntitySnapshotMatch::Frontier => {
                let kind = crate::event::SideEffectKind::EntityState;
                let (stored, snapshot) = match self.captured_scope_record(kind, Some(name)) {
                    crate::cancellation_scope::Captured::NotReplaying => {
                        let value = live()?;
                        let size =
                            serde_json::to_string(&value).map_or(u64::MAX, |s| s.len() as u64);
                        let stored = if crate::payload_depth::nests_past_cap(&value) {
                            omitted("too_deep")
                        } else if size > self.payload_max_side_effect {
                            omitted("too_large")
                        } else {
                            value
                        };
                        (stored.clone(), EntitySnapshot::Live(stored))
                    }
                    // A captured value replays as recorded, as a recorded one does.
                    crate::cancellation_scope::Captured::Value(value) => {
                        let snapshot = EntitySnapshot::Recorded(recorded(&value));
                        (value, snapshot)
                    }
                    crate::cancellation_scope::Captured::Drift(drift) => {
                        return Err(self.scope_nd_error(
                            format!("non-deterministic replay: {drift}"),
                            format!("SideEffectRecorded(entity_state:{name})"),
                        ));
                    }
                };
                self.push_command(WorkflowCommand::RecordSideEffect {
                    kind,
                    name: Some(name.to_string()),
                    value: stored,
                });
                Ok(snapshot)
            }
        }
    }

    /// Record a non-determinism error that the executor reports after the
    /// cycle. The entity loop calls it when a recorded snapshot does not
    /// decode.
    pub(crate) fn record_entity_drift(&self, msg: String) {
        self.record_deferred_nd(msg);
    }

    fn history_size_exceeded(&self) -> bool {
        self.history_event_count() > self.history_policy.continue_as_new_threshold()
    }

    /// Like [`should_continue_as_new`](Self::should_continue_as_new), but it
    /// records no history-size decision. A replay can read a different answer.
    /// Use it only when the caller records its own decision, as the entity
    /// loop does. The deadline clock read still happens, so a replay consumes
    /// the same events.
    pub(crate) fn continue_as_new_hint(&self) -> bool {
        let by_events = self.history_size_exceeded();
        let by_deadline = self.deadline_fraction_reached();
        by_events || by_deadline
    }

    /// Returns `true` when the run has consumed at least the configured fraction
    /// of its `execution_timeout` budget (issue #772).
    ///
    /// Returns `false`, and records **no** side-effect, in these cases: no
    /// `execution_timeout`, a non-positive budget, an overflowing deadline, or
    /// no deadline signal for the recorded history. The last is a pre-#772
    /// history (see [`deadline_clock_read`](Self::deadline_clock_read)).
    /// Otherwise it reads the replay-safe recorded clock. It records at most
    /// one `Now` side-effect, at the live frontier. A deadline already in the
    /// past (negative remaining) trips.
    #[allow(clippy::cast_precision_loss)]
    fn deadline_fraction_reached(&self) -> bool {
        let Some(total) = self.execution_timeout else {
            return false;
        };
        let total_ms = crate::time::num_milliseconds(total);
        if total_ms <= 0 {
            return false;
        }
        // Resolve the pure *live effective* deadline first. An overflowing
        // deadline then returns *before* the clock read is consumed or recorded.
        // This reads the `deadline_at` that pause, resume and redrive shift,
        // which the timeout scanner enforces. It does NOT read the replay-stable
        // nominal `deadline()` of the public accessor. So a long pause never
        // makes a healthy run continue-as-new at once on resume.
        let Some(deadline) = self.effective_deadline_live() else {
            return false;
        };
        // Tolerant clock read: `None` => the deadline signal is unavailable for
        // this recorded history (e.g. a pre-#772 history) => degrade to
        // history-count-only rather than diverge.
        let Some(now) = self.deadline_clock_read() else {
            return false;
        };
        let remaining = deadline - now;
        let fraction = self.history_policy.continue_as_new_deadline_fraction();
        // Trip once at least `fraction` of the budget is consumed, i.e. the
        // remaining time is at most `(1 - fraction)` of the total. Negative
        // remaining (past the deadline) trips.
        (crate::time::num_milliseconds(remaining) as f64) <= (1.0 - fraction) * (total_ms as f64)
    }

    /// The frontier wall-clock instant (millis) the deadline probe records.
    ///
    /// In the test harness with the advancing virtual clock enabled
    /// ([`with_advancing_timer_clock`](Self::with_advancing_timer_clock)), this
    /// reads the ADVANCING clock (`start_time + elapsed`, like
    /// [`now`](Self::now)). So a live test run that uses up its deadline budget
    /// through durable timers can exercise the deadline-aware continue-as-new
    /// branch (issue #772). Production builds compile out the virtual-clock arm,
    /// and this is `Timestamp::now()`. The #384 host-wall-clock behavior of the
    /// deadline probe does not change.
    fn deadline_frontier_now_millis(&self) -> i64 {
        #[cfg(any(test, feature = "testing"))]
        if let Some(ref atomic) = self.timer_clock_elapsed_secs {
            let elapsed = atomic.load(std::sync::atomic::Ordering::Relaxed);
            let delta = jiff::SignedDuration::from_secs(
                i64::try_from(elapsed)
                    .unwrap_or(i64::MAX / 1000)
                    .min(i64::MAX / 1000),
            );
            return crate::time::checked_add_chrono_range(self.start_time, delta)
                .unwrap_or(Timestamp::MAX)
                .as_millisecond();
        }
        Timestamp::now().as_millisecond()
    }

    /// Tolerant deadline-branch wall-clock read (issue #772).
    ///
    /// Returns the wall-clock instant at this point in the workflow. Returns
    /// `None` when the deadline signal is unavailable for the recorded history.
    /// That is a pre-#772 history whose `should_continue_as_new()` call site
    /// recorded no `system_now` clock read.
    ///
    /// The probe records and matches its clock read under a reserved sentinel
    /// name
    /// ([`DEADLINE_PROBE_SIDE_EFFECT_NAME`](crate::replay::DEADLINE_PROBE_SIDE_EFFECT_NAME)).
    /// So it is never confused with an author-side
    /// [`system_now`](Self::system_now) read (recorded with `name: None`) at the
    /// same cursor position.
    ///
    /// Semantics (peeking the matcher cursor via
    /// [`HistoryMatcher::match_side_effect_now_tolerant`]):
    ///
    /// - **Live frontier**: record a fresh sentinel-named `SideEffectRecorded{Now}`
    ///   and push the `RecordSideEffect` command, then return `Some(instant)`.
    ///   That is like [`system_now`](Self::system_now), but under the reserved
    ///   probe name.
    /// - **Cursor holds the probe's own sentinel-named `SideEffectRecorded{Now}`**:
    ///   consume it and return `Some(recorded_value)`, identical to strict replay.
    /// - **Cursor holds any OTHER recorded event**, such as an old-history
    ///   migration or a user `system_now()` Now of author code: return `None`.
    ///   Do NOT consume the cursor, and do NOT diverge.
    ///
    /// This read is tolerant on purpose. The strict `system_now()` /
    /// `time_until_deadline()` of public author code is not. A direct call to
    /// those is *new* author code under normal versioning rules.
    ///
    /// It is **replay-safe by construction**. A NEW execution behaves as in
    /// strict mode: it records live at the frontier and matches on replay. For
    /// an OLD in-flight execution recorded before #772, the outcome is a pure,
    /// stable function of the event at the current cursor. A non-`Now` event
    /// always resolves to `None`, so the deadline branch stays off for the
    /// recorded part. Once the run executes live past its pre-upgrade frontier,
    /// it records `Now`s normally and gets the deadline feature. All future
    /// replays stay deterministic.
    ///
    /// The only "masking" is this. A real control-flow reordering can land a
    /// deadline clock read on a recorded non-`Now` event. That gives a missed
    /// checkpoint *suggestion*, not an nd-block. It is fail-safe: it never
    /// produces a wrong command. Any real control-flow divergence still
    /// nd-errors at the next real command mismatch.
    fn deadline_clock_read(&self) -> Option<Timestamp> {
        match self.match_history(HistoryMatcher::match_side_effect_now_tolerant) {
            crate::replay::SideEffectNowMatch::Matched { millis } => {
                Some(Timestamp::from_millisecond(millis).unwrap_or(self.start_time))
            }
            crate::replay::SideEffectNowMatch::NotRecorded => None,
            crate::replay::SideEffectNowMatch::Frontier => {
                // Read the frontier wall clock. In the test harness with the
                // advancing virtual clock enabled (issue #526/#772), this reads
                // the context's ADVANCING clock (`start_time + elapsed`). So a
                // workflow that sleeps past its deadline fraction through
                // durable timers trips the deadline continue-as-new branch under
                // test. In production, with no virtual clock, this is
                // `Timestamp::now()` as before. The #384 host-wall-clock contract of
                // `system_now` does not change. This internal probe is the only
                // reader of the virtual clock.
                let millis = self
                    .captured_or_drift(self.captured_scope_record(
                        crate::event::SideEffectKind::Now,
                        Some(crate::replay::DEADLINE_PROBE_SIDE_EFFECT_NAME),
                    ))
                    .and_then(|value| {
                        let millis = value.as_i64();
                        if millis.is_none() {
                            self.record_deferred_nd(
                                "side-effect drift mismatch: the deadline clock that a scope \
                                 cancel recorded is not a millisecond count"
                                    .to_string(),
                            );
                        }
                        millis
                    })
                    .unwrap_or_else(|| self.deadline_frontier_now_millis());
                // Record the fresh clock read as `system_now` does at its
                // `NoMatch` (frontier) branch: append the value and push the
                // `RecordSideEffect` bookkeeping command. Use the reserved
                // deadline-probe name. A later tolerant read then matches the
                // probe's own `Now`, never an author-side `system_now()` Now
                // (issue #772). Unlike `system_now`, this records no deferred
                // strict-replay non-determinism. The engine-internal deadline
                // read reaches the frontier on a fresh execution or a live
                // continuation. That is expected, not an author determinism bug.
                let value = serde_json::to_value(millis)
                    .expect("i64 millis must serialise to a JSON value");
                self.push_command(WorkflowCommand::RecordSideEffect {
                    kind: crate::event::SideEffectKind::Now,
                    name: Some(crate::replay::DEADLINE_PROBE_SIDE_EFFECT_NAME.to_string()),
                    value,
                });
                Some(Timestamp::from_millisecond(millis).unwrap_or(self.start_time))
            }
        }
    }

    /// Returns `true` if the context is currently replaying recorded history
    /// (i.e. the matcher cursor has not yet reached the end).
    ///
    /// During replay, operations should not have external side effects, such as
    /// sending an email or writing to a file. The workflow code runs many times
    /// as it recovers state. Check this flag to skip logging or local
    /// non-deterministic side-effects during recovery.
    ///
    /// Observability-only: use it to gate side effects, never to derive workflow
    /// commands. Branching command-affecting logic on it records different
    /// commands live vs replay and triggers non-determinism (see
    /// [`WorkflowExecutionInfo::is_replaying`]).
    ///
    /// ## Examples
    ///
    /// ```rust
    /// use autumn_harvest::context::WorkflowContext;
    ///
    /// # fn example(ctx: &WorkflowContext) {
    /// if !ctx.is_replaying() {
    ///     println!("Executing step 1 live!");
    /// }
    /// # }
    /// ```
    ///
    /// # Panics
    ///
    /// Panics if the internal matcher mutex is poisoned.
    #[must_use]
    pub fn is_replaying(&self) -> bool {
        self.replay_suppresses_side_effects()
    }

    /// The single "this cycle must not re-fire side effects" predicate.
    /// It is the cursor-based replay check, plus (issue #952) a run already
    /// sealed by a terminal `WorkflowFailed`.
    ///
    /// A sealed run is finished history. So a re-execution of it is always a
    /// replay, for example a post-mortem query replay (#612) or the
    /// `WorkflowReplayer`. The transparent terminal-failure tail still makes
    /// the cursor-based check report "past history". Without this predicate,
    /// every replay-suppressed side effect re-fires on a sealed run. Examples
    /// are the #379 logger, #532 business metrics, `set_current_details`,
    /// search-attribute patches and #791 progress chunks. A `version()` gate
    /// would also try to grow a history that can never accept another event.
    ///
    /// Every suppression guard in this file routes through here. That includes
    /// the ones that lock the matcher directly instead of calling
    /// [`Self::is_replaying`], so the two spellings can never drift.
    pub(crate) fn replay_suppresses_side_effects(&self) -> bool {
        // A speculative cycle may be dropped, so it fires no side effect.
        if self.note_position_read() {
            return true;
        }
        // Issue #1984: the side effects of a replayed cancel already fired.
        if self.replays_a_scope_cancel() {
            return true;
        }
        let matcher = self.matcher.lock().expect("matcher lock poisoned");
        matcher.is_replaying()
            || matcher.has_terminal_failure_tail()
            || matcher.has_hidden_cancel_seal()
    }

    /// Whether a scope body re-runs the cycle of a recorded cancel (issue
    /// #1984). The matcher stops at the cancel horizon, so the body sees a
    /// live frontier, but the live cycle already fired its side effects.
    pub(crate) fn replays_a_scope_cancel(&self) -> bool {
        let stack = self.scope_stack.lock().expect("scope stack lock poisoned");
        crate::cancellation_scope::replays_a_cancel(&stack)
    }

    /// Replay gate of [`publish_durable_progress`](Self::publish_durable_progress)
    /// (issue #1974).
    ///
    /// The raw cursor check of [`Self::replay_suppresses_side_effects`] counts
    /// a signal or an update that waits at the cursor as history to replay.
    /// Code before the matching `wait_for_signal` then looks replayed, also
    /// on its first run, and its chunks are never stored. A best-effort side
    /// effect can accept that loss. A durable chunk cannot.
    ///
    /// So this gate asks whether `prepare_match` would still report replay.
    /// It skips the same signal and update events, but it only reads the
    /// matcher. It moves no cursor and fills no stash. Thus later code sees
    /// the same `ctx.is_replaying()` value with or without a durable call.
    ///
    /// A speculative resident cycle (issue #2008) can see another replay
    /// position than a cold replay. The gate then counts as a position read
    /// and stores nothing. The resume declines, and a cold replay stores the
    /// chunk at the same offset.
    pub(crate) fn durable_replay_suppresses(&self) -> bool {
        if self.note_position_read() {
            return true;
        }
        // Issue #1984: a replayed cancel withdraws the chunk again, so the
        // chunk is not serialized. The offset is claimed before this check.
        if self.replays_a_scope_cancel() {
            return true;
        }
        let matcher = self.matcher.lock().expect("matcher lock poisoned");
        matcher.would_replay_after_prepare()
            || matcher.has_terminal_failure_tail()
            || matcher.has_hidden_cancel_seal()
    }

    /// Cursor-only "is there recorded history left to consume?" — the
    /// live-frontier question, which (unlike [`Self::is_replaying`]) answers
    /// `false` inside a transparent terminal-failure tail (issue #952).
    ///
    /// Used only where the question really is "did the matcher run off the end
    /// of recorded history?", never as a replay-suppression guard.
    pub(super) fn at_history_frontier(&self) -> bool {
        self.note_position_read();
        !self
            .matcher
            .lock()
            .expect("matcher lock poisoned")
            .is_replaying()
    }
}
