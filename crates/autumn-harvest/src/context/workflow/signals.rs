//! Signal receipt and signal waits.

use crate::context::WorkflowContext;
use crate::context::await_futures::{
    AwaitConditionFut, AwaitConditionTimeoutFut, SignalOrTimerRaceFut,
};
use crate::context::command::{LoserCancelReason, WorkflowCommand};
use crate::context::park::ParkToken;
use crate::error::{HarvestError, HarvestResult};
use crate::replay::HistoryMatch;
use crate::types::TimerId;
use serde_json::Value;
use tokio::sync::oneshot;

impl WorkflowContext {
    /// Wait for a signal and deserialize its payload into `O`.
    ///
    /// This is the typed alternative to [`wait_for_signal`](Self::wait_for_signal).
    ///
    /// See also the non-blocking siblings
    /// [`try_receive_signal`](Self::try_receive_signal) /
    /// [`drain_signals`](Self::drain_signals) for the aggregator pattern (block
    /// once, then sweep up the rest without extra tasks).
    ///
    /// # Errors
    ///
    /// Returns [`HarvestError::Serialization`] if the signal payload cannot be
    /// deserialized. Propagates all errors from
    /// [`wait_for_signal`](Self::wait_for_signal).
    pub async fn receive_signal<O>(&self, signal_name: &str) -> HarvestResult<O>
    where
        O: serde::de::DeserializeOwned,
    {
        let raw = self.wait_for_signal(signal_name).await?;
        Ok(serde_json::from_value(raw)?)
    }

    // ── Non-blocking signal drain (issue #775) ────────────────────────────

    /// Non-blocking receive of the oldest buffered, not-yet-consumed signal of
    /// `signal_name`, deserialized into `O`.
    ///
    /// Returns `Ok(Some(payload))` for the oldest matching `SignalReceived`
    /// event already recorded in history (FIFO recorded-history order), or
    /// `Ok(None)` when none is currently buffered. **Never suspends** — unlike
    /// [`receive_signal`](Self::receive_signal), it does not push a
    /// `WaitForSignal` command, so it can never park the workflow. This is the
    /// building block for the aggregator / entity-workflow pattern: block once
    /// with `receive_signal`, then sweep up the rest without extra tasks.
    ///
    /// # Determinism and ordering
    ///
    /// Take a signal recorded *after* an activity/timer/child-workflow that the
    /// workflow has not yet reached in this replay cycle. It stays invisible
    /// until the workflow's own call for that event advances history past it.
    /// That mirrors `wait_for_signal`'s history-order contract exactly. The
    /// claimed event is marked consumed. So a later
    /// [`receive_signal`](Self::receive_signal),
    /// [`wait_for_signal`](Self::wait_for_signal), or push signal handler (issue
    /// #546) for the same name never sees it again. There is no double delivery
    /// in either direction. This call never resolves a signal reserved for an
    /// in-flight [`receive_signal_timeout`](Self::receive_signal_timeout) /
    /// [`wait_for_signal_timeout`](Self::wait_for_signal_timeout) race (issue
    /// #476). So a drain can never silently flip an **open** race's outcome. A
    /// signal that already *lost* a resolved `TimerWon` race is fair game, as
    /// with `wait_for_signal`. History order is authoritative, consistent with
    /// [`match_signal_or_timer`](crate::replay::HistoryMatcher::match_signal_or_timer).
    ///
    /// # Interaction with push signal handlers
    ///
    /// This routes through `match_history`, whose `pump_signal_handlers`
    /// post-hook runs *after* the call. Say you also register a push signal
    /// handler (issue #546) for the same name. Then the post-hook of a single
    /// `try_receive_signal` call dispatches the *remaining* buffered same-name
    /// signals to that handler. Do not mix a manual drain and a push handler on one
    /// signal name. Pick one consumption style per name.
    ///
    /// # Performance
    ///
    /// A loop of `try_receive_signal` calls is O(N²) — each call removes from
    /// the front of the pending-signal `VecDeque`. To consume a whole buffered
    /// burst, prefer a single [`drain_signals`](Self::drain_signals) /
    /// [`drain_signals_raw`](Self::drain_signals_raw) call.
    ///
    /// # Errors
    ///
    /// Returns [`HarvestError::Serialization`] if the buffered payload cannot be
    /// deserialized into `O`.
    ///
    /// # Panics
    ///
    /// Panics if the internal replay matcher mutex is poisoned.
    pub fn try_receive_signal<O>(&self, signal_name: &str) -> HarvestResult<Option<O>>
    where
        O: serde::de::DeserializeOwned,
    {
        match self.try_wait_for_signal(signal_name)? {
            Some(raw) => Ok(Some(serde_json::from_value(raw)?)),
            None => Ok(None),
        }
    }

    /// Non-blocking consume of **all** currently-buffered, not-yet-consumed
    /// signals of `signal_name`, each deserialized into `O`, in FIFO
    /// recorded-history order.
    ///
    /// Returns an empty `Vec` when none is buffered. **Never suspends.** This is
    /// the batch form of [`try_receive_signal`](Self::try_receive_signal). It
    /// collects the whole burst of same-name signals in one workflow task. One
    /// blocking `receive_signal` per signal costs O(N) tasks and O(N²) replay.
    /// See [`try_receive_signal`](Self::try_receive_signal) for
    /// the full determinism, no-double-delivery, and race-safety contract; they
    /// share it exactly.
    ///
    /// # Errors
    ///
    /// Fail-fast: returns [`HarvestError::Serialization`] on the **first**
    /// buffered payload that cannot be deserialized into `O`. By then, earlier
    /// payloads in the same drain are already consumed from history. So treat
    /// a deserialization error as a hard workflow error. Do not retry the
    /// drain and expect the bad payload to reappear. A poison payload
    /// therefore discards every **good** signal in the same batch. Use the
    /// per-slot [`drain_signals_collect`](Self::drain_signals_collect) if a
    /// single undeserializable payload must not lose its good siblings. Use
    /// the untyped [`drain_signals_raw`](Self::drain_signals_raw) if payloads
    /// are heterogeneous.
    ///
    /// # Panics
    ///
    /// Panics if the internal replay matcher mutex is poisoned.
    pub fn drain_signals<O>(&self, signal_name: &str) -> HarvestResult<Vec<O>>
    where
        O: serde::de::DeserializeOwned,
    {
        self.drain_signals_raw(signal_name)?
            .into_iter()
            .map(|raw| serde_json::from_value(raw).map_err(HarvestError::from))
            .collect()
    }

    /// Non-blocking, poison-tolerant consume of **all** currently-buffered,
    /// not-yet-consumed signals of `signal_name`, each independently
    /// deserialized into `O`, in FIFO recorded-history order.
    ///
    /// Returns a per-slot `Result<O, String>` — `Ok(payload)` for a signal that
    /// deserialized, `Err(error_string)` for one that did not. This differs
    /// from the fail-fast [`drain_signals`](Self::drain_signals). A single bad
    /// payload mid-batch **never discards its good siblings**. Every buffered
    /// signal is consumed once (via [`drain_signals_raw`](Self::drain_signals_raw))
    /// and reported in its own slot. This mirrors the fan-out fail-fast/collect
    /// pair ([`execute_activity_fan_out`](Self::execute_activity_fan_out) /
    /// [`execute_activity_fan_out_collect`](Self::execute_activity_fan_out_collect)).
    ///
    /// **Never suspends.** See [`try_receive_signal`](Self::try_receive_signal)
    /// for the full determinism, no-double-delivery, and race-safety contract;
    /// they share it exactly.
    ///
    /// # Errors
    ///
    /// Returns an outer `Err` only if the untyped drain itself fails, which is
    /// infallible in practice. A payload that cannot be deserialized surfaces
    /// as a per-slot `Err(String)`, never an outer error.
    ///
    /// # Panics
    ///
    /// Panics if the internal replay matcher mutex is poisoned.
    pub fn drain_signals_collect<O>(
        &self,
        signal_name: &str,
    ) -> HarvestResult<Vec<Result<O, String>>>
    where
        O: serde::de::DeserializeOwned,
    {
        Ok(self
            .drain_signals_raw(signal_name)?
            .into_iter()
            .map(|raw| serde_json::from_value(raw).map_err(|e: serde_json::Error| e.to_string()))
            .collect())
    }

    /// Untyped sibling of [`try_receive_signal`](Self::try_receive_signal):
    /// non-blocking receive of the oldest buffered signal of `signal_name` as a
    /// raw [`serde_json::Value`].
    ///
    /// Returns `Ok(Some(payload))` (oldest buffered) or `Ok(None)`. **Never
    /// suspends.** See [`try_receive_signal`](Self::try_receive_signal) for the
    /// full determinism, no-double-delivery, and race-safety contract.
    ///
    /// # Errors
    ///
    /// Infallible in practice — the `HarvestResult` wrapper mirrors the typed
    /// sibling's signature so the two compose uniformly.
    ///
    /// # Panics
    ///
    /// Panics if the internal replay matcher mutex is poisoned.
    pub fn try_wait_for_signal(&self, signal_name: &str) -> HarvestResult<Option<Value>> {
        Ok(self.match_history(|m| m.try_claim_pending_signal(signal_name)))
    }

    /// Untyped sibling of [`drain_signals`](Self::drain_signals): non-blocking
    /// consume of **all** currently-buffered signals of `signal_name` as raw
    /// [`serde_json::Value`]s, in FIFO recorded-history order.
    ///
    /// Returns an empty `Vec` when none is buffered. **Never suspends.** See
    /// [`try_receive_signal`](Self::try_receive_signal) for the full
    /// determinism, no-double-delivery, and race-safety contract.
    ///
    /// # Errors
    ///
    /// Infallible in practice — the `HarvestResult` wrapper mirrors
    /// [`drain_signals`](Self::drain_signals)'s signature so the two compose
    /// uniformly.
    ///
    /// # Panics
    ///
    /// Panics if the internal replay matcher mutex is poisoned.
    pub fn drain_signals_raw(&self, signal_name: &str) -> HarvestResult<Vec<Value>> {
        let claimed = self.match_history(|m| m.claim_pending_signal(signal_name));
        Ok(claimed.into_iter().map(|(_idx, payload)| payload).collect())
    }

    /// Block until a predicate over workflow local state evaluates to true.
    pub fn await_condition<F>(&self, predicate: F) -> AwaitConditionFut<F>
    where
        F: FnMut() -> bool + Unpin,
    {
        AwaitConditionFut {
            predicate,
            park: ParkToken::new(&self.parks),
        }
    }

    /// Block until a predicate over workflow local state evaluates to true, or the timeout expires.
    pub fn await_condition_timeout<'a, F>(
        &'a self,
        timer_id: &'a str,
        duration_secs: u64,
        predicate: F,
    ) -> AwaitConditionTimeoutFut<'a, F>
    where
        F: FnMut() -> bool + Unpin,
    {
        let timer_fut = self.timer(timer_id, duration_secs);
        AwaitConditionTimeoutFut {
            context: self,
            timer_id: timer_id.to_string(),
            predicate,
            timer_fut: Box::pin(timer_fut),
        }
    }

    /// Wait for the next delivered signal with the given name.
    ///
    /// See also the non-blocking siblings
    /// [`try_wait_for_signal`](Self::try_wait_for_signal) /
    /// [`drain_signals_raw`](Self::drain_signals_raw) for the aggregator pattern
    /// (block once, then sweep up the rest without extra tasks).
    ///
    /// # Errors
    ///
    /// Returns [`HarvestError::NonDeterministic`] if replay history diverges from
    /// the requested signal wait, or [`HarvestError::Cancelled`] if the workflow
    /// task is dropped before a live signal arrives.
    ///
    /// # Panics
    ///
    /// Panics if the internal replay matcher mutex is poisoned.
    pub async fn wait_for_signal(&self, signal_name: &str) -> HarvestResult<Value> {
        match self.begin_signal_wait(signal_name, None)? {
            Ok(payload) => Ok(payload),
            Err(rx) => Self::finish_signal_wait(signal_name, rx).await,
        }
    }

    /// Wait for the first `signal_name` signal whose payload satisfies
    /// `predicate` (issue #1985).
    ///
    /// This is the payload-matching event wait, like Cloudflare
    /// `step.waitForEvent`. A same-name signal that fails the predicate is
    /// not consumed. It stays buffered, and a later wait for that name can
    /// take it. Signals keep their recorded order.
    /// The buffer belongs to the current run. Continue-as-new does not move
    /// a rejected signal to the next run.
    ///
    /// # Determinism contract
    ///
    /// `predicate` must be a pure function of the payload. Replay runs it
    /// again over the recorded `SignalReceived` events. A changed predicate
    /// can take a different event, and replay then reports drift.
    ///
    /// Do not register a push signal handler for the same name. The handler
    /// claims every buffered signal of that name.
    ///
    /// ```rust,no_run
    /// # async fn example(ctx: &autumn_harvest::WorkflowContext) -> autumn_harvest::HarvestResult<()> {
    /// let order = ctx
    ///     .wait_for_signal_matching("order", |p| p["id"] == 42)
    ///     .await?;
    /// # let _ = order;
    /// # Ok(())
    /// # }
    /// ```
    ///
    /// # Errors
    ///
    /// Same as [`wait_for_signal`](Self::wait_for_signal).
    ///
    /// # Panics
    ///
    /// Panics if the internal matcher or commands mutex is poisoned.
    pub async fn wait_for_signal_matching<F>(
        &self,
        signal_name: &str,
        predicate: F,
    ) -> HarvestResult<Value>
    where
        F: Fn(&Value) -> bool + Send,
    {
        match self.begin_signal_wait(signal_name, Some(&predicate))? {
            Ok(payload) => Ok(payload),
            Err(rx) => Self::finish_signal_wait(signal_name, rx).await,
        }
    }

    /// Typed form of [`wait_for_signal_matching`](Self::wait_for_signal_matching)
    /// (issue #1985).
    ///
    /// A payload that does not decode into `O` is a non-match. It stays
    /// buffered, as a payload that fails `predicate` does.
    ///
    /// # Errors
    ///
    /// Returns [`HarvestError::Serialization`] if the matched payload cannot
    /// be decoded. Propagates all errors from
    /// [`wait_for_signal`](Self::wait_for_signal).
    ///
    /// # Panics
    ///
    /// Panics if the internal matcher or commands mutex is poisoned.
    pub async fn receive_signal_matching<O, F>(
        &self,
        signal_name: &str,
        predicate: F,
    ) -> HarvestResult<O>
    where
        O: serde::de::DeserializeOwned,
        F: Fn(&O) -> bool + Send,
    {
        let raw = self
            .wait_for_signal_matching(signal_name, move |payload| {
                serde_json::from_value::<O>(payload.clone()).is_ok_and(|typed| predicate(&typed))
            })
            .await?;
        Ok(serde_json::from_value(raw)?)
    }

    /// Matches a signal wait against history (issue #1985).
    ///
    /// Returns `Ok(Ok(payload))` for a recorded match. Returns `Ok(Err(rx))`
    /// after it pushes `WaitForSignal`. The caller then awaits `rx`. The
    /// predicate is not held across the await, so it needs no `Sync` bound.
    ///
    /// The predicate runs with no matcher lock held. It may call back into
    /// the context, and a panic in it does not poison the matcher lock.
    #[allow(clippy::type_complexity)]
    fn begin_signal_wait(
        &self,
        signal_name: &str,
        predicate: Option<&dyn Fn(&Value) -> bool>,
    ) -> HarvestResult<Result<Value, oneshot::Receiver<Value>>> {
        // Candidates are in match order. The predicate stops at the first
        // accepted payload, so it never sees a later signal. Each candidate is
        // cloned under the lock and tested after the lock is released. The
        // cursor resumes each lookup, so the scan stays linear.
        let accepted: Option<std::collections::HashSet<usize>> = predicate.map(|accepts| {
            let mut cursor = crate::replay::SignalCandidateCursor::default();
            std::iter::from_fn(|| {
                let (next, index, payload) = self
                    .matcher
                    .lock()
                    .expect("matcher lock poisoned")
                    .next_signal_candidate(signal_name, cursor)?;
                cursor = next;
                Some((index, payload))
            })
            .find(|(_, payload)| accepts(payload))
            .map(|(index, _)| index)
            .into_iter()
            .collect()
        });
        let history_match = self.match_history(|m| match &accepted {
            Some(set) => {
                let found = m.match_signal_accepting(signal_name, set);
                if matches!(found, HistoryMatch::NoMatch) {
                    m.note_predicate_signal_wait(signal_name);
                }
                found
            }
            None => m.match_signal(signal_name),
        });

        match history_match {
            HistoryMatch::Matched { output } => Ok(Ok(output)),
            HistoryMatch::Diverged {
                expected,
                actual,
                event_index,
            } => Err(self.nd_error(
                format!("signal mismatch: expected {expected}, got {actual}"),
                event_index,
                Some(expected),
                Some(actual),
            )),
            HistoryMatch::Failed { .. }
            | HistoryMatch::TimedOut { .. }
            | HistoryMatch::ActivityInProgress { .. }
            | HistoryMatch::AwaitingExternalCompletion { .. }
            | HistoryMatch::ChildInProgress { .. }
            | HistoryMatch::LocalActivityInProgress { .. }
            | HistoryMatch::ExternalSignalInProgress { .. }
            | HistoryMatch::ExternalSignalFailed { .. }
            | HistoryMatch::ExternalCancelInProgress { .. }
            | HistoryMatch::ExternalCancelFailed { .. }
            | HistoryMatch::ExternalAwaitInProgress { .. }
            | HistoryMatch::ExternalAwaitFailed { .. }
            | HistoryMatch::DetachedChildSpawned { .. } => {
                let actual = format!("{history_match:?}");
                Err(self.nd_error(
                    "signal history contains unexpected failure".to_string(),
                    self.match_history(|m| i32::try_from(m.position()).ok()),
                    Some("WaitForSignal".to_string()),
                    Some(actual),
                ))
            }
            HistoryMatch::NoMatch => {
                self.check_strict_replay_signal_no_match(signal_name, accepted.as_ref())?;

                let (tx, rx) = oneshot::channel();
                self.push_command(WorkflowCommand::WaitForSignal {
                    signal_name: signal_name.to_string(),
                    result_tx: tx,
                });
                Ok(Err(rx))
            }
        }
    }

    /// Awaits the result channel of a parked signal wait.
    async fn finish_signal_wait(
        signal_name: &str,
        rx: oneshot::Receiver<Value>,
    ) -> HarvestResult<Value> {
        rx.await.map_err(|_| {
            HarvestError::Cancelled(format!(
                "signal '{signal_name}' cancelled: result channel dropped"
            ))
        })
    }

    /// Wait for a named signal, but give up after `timeout` and return `None`.
    ///
    /// This is the durable signal-or-deadline primitive for human-in-the-loop
    /// and callback-driven flows (issue #476): approval gates, payment
    /// confirmations, webhook callbacks with an SLA. Resolves to
    /// `Ok(Some(payload))` when the signal arrives before the deadline and
    /// `Ok(None)` when the durable timer fires first.
    ///
    /// # Determinism contract
    ///
    /// The race composes the existing `TimerStarted`/`TimerFired` and
    /// `SignalReceived` events — no new event variant. The winner is decided
    /// by **recorded history order**. Whichever of `SignalReceived` or
    /// `TimerFired` appears first in history wins on every replay, whatever
    /// the wall-clock timing on the replaying worker. A history containing both
    /// events always replays to the same branch.
    ///
    /// If the timer wins, no signal payload is consumed: a later delivery of
    /// that signal remains observable by a subsequent `receive_signal*` /
    /// `wait_for_signal*` call.
    ///
    /// `timeout` is rounded **up** to whole seconds (durable timers are
    /// second-granular).
    ///
    /// # Deadline-timer teardown on signal-win
    ///
    /// When the signal wins, a `CancelRaceLosers` bookkeeping command
    /// proactively tears down the still-armed deadline timer. It durably
    /// deletes the `__signal_timeout:{seq}` row from `harvest_timers`. That is
    /// issue #476 parity with the child-timeout twin,
    /// `spawn_child_workflow_timeout`. An unfired timer row (`fired = false`)
    /// would otherwise pin the completed workflow forever.
    /// `retention::should_skip_candidate` blocks retention on any pending
    /// timer. The completed run's task is terminal, so no later claim ever
    /// fires it.
    ///
    /// # Deadline-ordering asymmetry vs the child-timeout twin
    ///
    /// `spawn_child_workflow_timeout` needs
    /// `worker::materialize_due_child_timeout_deadlines`. There a child
    /// terminal can be appended to the parent history *out-of-band* before an
    /// overdue `TimerFired`. The signal race needs no such
    /// deadline-materialization. A `SignalReceived` event is **never**
    /// appended out-of-band. `send_signal` only queues a `harvest_signals` row
    /// (with a DB-clock `received_at`) and wakes the task. The
    /// `SignalReceived` event is materialized **solely** at the target
    /// workflow's own claim time, by `worker::ingest_due_timers_and_signals`.
    /// That function atomically interleaves due timers and pending signals by
    /// DB clock (`received_at < fires_at` ⇒ signal-first, ties ⇒ timer). So a
    /// signal that arrived at or after the deadline is always recorded *after*
    /// the `TimerFired` in the same atomic ingest. The over-deadline reorder
    /// hazard is structurally unreachable here. See
    /// `signal_timeout_timeout_branch_with_ignored_late_signal_replays_succeeded`,
    /// which pins the late-signal-loses contract.
    ///
    /// # Known limitation — panic / hard-cap before the teardown is persisted
    ///
    /// The signal-win teardown is a `CancelRaceLosers` bookkeeping command. It
    /// is durably applied when that decision cycle's commands persist. So the
    /// "no leaked timer" guarantee holds for every *normal* resolution. It does
    /// **not** hold when the workflow function **panics** after the signal-win
    /// branch. The issue #782 panic-containment contract deliberately discards
    /// a panicked cycle's entire command buffer as untrustworthy. It does so on
    /// both the retry and the terminal path. Say a panic recurs until the
    /// panic-retry budget is exhausted. That seals the workflow with the
    /// deadline timer row un-deleted.
    /// Similarly, the workflow can hit its event-history hard cap on the same
    /// cycle that the signal-win resolves. The hard-cap seal
    /// (`fail_workflow_for_history_cap`) then bypasses the pending-command
    /// persist path and drops the `CancelRaceLosers` cleanup. Both are the
    /// same broad, pre-existing "terminal-seal / panicked-cycle drops pending
    /// commands" class. The child-timeout twin and the #601 fan-out limitation
    /// share it. It is not signal-timeout-specific and is out of scope for a
    /// local fix.
    ///
    /// # Errors
    ///
    /// Returns [`HarvestError::NonDeterministic`] if replay history diverges
    /// from the requested race, or [`HarvestError::Cancelled`] if the workflow
    /// task is dropped before a live resolution arrives.
    ///
    /// # Panics
    ///
    /// Panics if the internal matcher or commands mutex is poisoned.
    pub async fn wait_for_signal_timeout(
        &self,
        signal_name: &str,
        timeout: std::time::Duration,
    ) -> HarvestResult<Option<Value>> {
        self.wait_for_signal_timeout_with_timer_id(signal_name, timeout)
            .await
            .map(|(value, _timer_id)| value)
    }

    /// Same race as [`Self::wait_for_signal_timeout`], but also returns the
    /// deterministic durable timer ID the race armed.
    ///
    /// [`Self::race_timer_signal_impl`] (issue #600) uses the ID to cancel the
    /// losing timer branch when the signal wins. It does not re-derive the ID,
    /// so the private `signal_timeout_seq` counter increments only once.
    pub(super) async fn wait_for_signal_timeout_with_timer_id(
        &self,
        signal_name: &str,
        timeout: std::time::Duration,
    ) -> HarvestResult<(Option<Value>, String)> {
        use crate::replay::SignalOrTimerMatch;

        // The counter increments on every call, live and replay alike. So the
        // Nth race in workflow code carries the ID of the Nth recorded race timer.
        let seq = {
            let mut seq = self
                .signal_timeout_seq
                .lock()
                .expect("signal_timeout_seq lock poisoned");
            *seq += 1;
            *seq
        };
        let timer_id = format!("__signal_timeout:{seq}:{signal_name}");
        // Round up so a sub-second timeout still arms a durable timer
        // (saturating: Duration::MAX must not overflow u64 seconds).
        let duration_secs = timeout
            .as_secs()
            .saturating_add(u64::from(timeout.subsec_nanos() > 0));

        let history_match = self.match_history(|m| {
            m.match_signal_or_timer(signal_name, &timer_id, Some(duration_secs))
        });

        let result = match history_match {
            SignalOrTimerMatch::SignalWon { payload } => {
                // Signal wins. Tear down the still-armed deadline timer.
                // `CancelRaceLosers` deletes the `__signal_timeout:{seq}` row
                // via `queue::delete_pending_timer`. The child-timeout twin
                // (`spawn_child_workflow_timeout`) does the same.
                // `race_timer_signal_impl` delegates this teardown here.
                //
                // An unfired `harvest_timers` row (`fired = false`) would pin
                // the terminal workflow forever. `retention::should_skip_candidate`
                // blocks retention on any pending timer. The completed run's task
                // is terminal, so no later claim fires it. The row could also
                // surface a stray `TimerFired` on an unrelated later wake.
                //
                // The delete appends NO event. So it is strict-replay-safe to
                // push it on every replay cycle, and there is no marker to gate on.
                //
                // Gate on whether recorded history ever armed the deadline
                // timer. A signal that arrived *before* the race started makes
                // `match_signal_or_timer` return `SignalWon` with no `TimerStarted`.
                // No `harvest_timers` row exists then, so a teardown is spurious,
                // if idempotent.
                // The child-timeout twin has no such case: one mixed batch
                // always arms its child and timer together.
                if self.match_history(|m| m.history_contains_timer_started(&timer_id)) {
                    self.push_command(WorkflowCommand::CancelRaceLosers {
                        reason: LoserCancelReason::RaceLoser,
                        activities: Vec::new(),
                        children: Vec::new(),
                        timers: vec![TimerId::new(&timer_id)],
                    });
                }
                Some(payload)
            }
            SignalOrTimerMatch::TimerWon => {
                // Advance the virtual clock (same coupling as timer() above).
                // Signal-won path advances nothing — no TimerStarted event recorded.
                #[cfg(any(test, feature = "testing"))]
                self.advance_timer_clock(duration_secs);
                None
            }
            SignalOrTimerMatch::Diverged {
                expected,
                actual,
                event_index,
            } => {
                return Err(self.nd_error(
                    format!("signal-or-timeout mismatch: expected {expected}, got {actual}"),
                    event_index,
                    Some(expected),
                    Some(actual),
                ));
            }
            outcome @ (SignalOrTimerMatch::NoMatch | SignalOrTimerMatch::InProgress) => {
                // NoMatch is a first live run (or, under strict replay, an early-
                // completion mismatch caught by `check_strict_replay_no_match`).
                // InProgress makes NO inline non-determinism decision (issue
                // #1048). `match_signal_or_timer` rewinds the matcher cursor to a
                // concurrent bookkeeping sibling's unconsumed event. That sibling's
                // own matcher then consumes it. An inline
                // `has_non_lifecycle_unconsumed` check would read that transient
                // cursor and fire a poll-order-dependent false positive. An
                // example is a healthy parked race joined with an allowlisted
                // sibling: `tokio::join!(wait_for_signal_timeout(...),
                // async { ctx.side_effect(...) })`.
                //
                // Instead it falls through to re-park, which suspends. The
                // executor's end-of-cycle check (`history_has_unconsumed_events`)
                // then decides. It runs once AFTER the whole `tokio::join!` is
                // polled and every sibling matcher consumed its rewound event.
                // The child-timeout twin does the same.
                //
                // A genuine `Diverged` never reaches this arm, because it always
                // errors. The report layer maps a non-canary strict `Suspended` to
                // non-determinism. So a parked race under strict replay still errors.
                if matches!(outcome, SignalOrTimerMatch::NoMatch) {
                    self.check_strict_replay_no_match(&format!(
                        "SignalOrTimer({signal_name}, {timer_id})"
                    ))?;
                }

                // First live run (NoMatch) or re-park after a spurious wake
                // (InProgress). Start or refresh the durable timer, and register
                // the signal wait. The worker dedupes the timer row by timer_id,
                // so re-emitting is safe. The first recorded event resolves the
                // race on the next replay.
                let (timer_tx, timer_rx) = oneshot::channel();
                let (signal_tx, signal_rx) = oneshot::channel();
                self.push_command(WorkflowCommand::StartTimer {
                    timer_id: TimerId::new(&timer_id),
                    duration_secs,
                    result_tx: timer_tx,
                });
                self.push_command(WorkflowCommand::WaitForSignal {
                    signal_name: signal_name.to_string(),
                    result_tx: signal_tx,
                });

                SignalOrTimerRaceFut {
                    signal_name: signal_name.to_string(),
                    signal_rx,
                    timer_rx,
                    signal_gone: false,
                    timer_gone: false,
                }
                .await?
            }
        };
        Ok((result, timer_id))
    }

    /// Wait for a signal with a deadline and deserialize its payload into `O`.
    ///
    /// This is the typed alternative to
    /// [`wait_for_signal_timeout`](Self::wait_for_signal_timeout), mirroring
    /// the existing [`receive_signal`](Self::receive_signal) /
    /// [`wait_for_signal`](Self::wait_for_signal) pairing. Resolves to
    /// `Ok(Some(payload))` when the signal arrives before the deadline and
    /// `Ok(None)` when the deadline fires first.
    ///
    /// ```rust,ignore
    /// // Await approval, else auto-reject after 24 hours:
    /// match ctx.receive_signal_timeout::<Decision>("approval", Duration::from_secs(86_400)).await? {
    ///     Some(decision) => apply(decision),
    ///     None => auto_reject(),
    /// }
    /// ```
    ///
    /// # Errors
    ///
    /// Returns [`HarvestError::Serialization`] if the signal payload cannot be
    /// deserialized. Propagates all errors from
    /// [`wait_for_signal_timeout`](Self::wait_for_signal_timeout).
    pub async fn receive_signal_timeout<O>(
        &self,
        signal_name: &str,
        timeout: std::time::Duration,
    ) -> HarvestResult<Option<O>>
    where
        O: serde::de::DeserializeOwned,
    {
        match self.wait_for_signal_timeout(signal_name, timeout).await? {
            Some(raw) => Ok(Some(serde_json::from_value(raw)?)),
            None => Ok(None),
        }
    }
}
