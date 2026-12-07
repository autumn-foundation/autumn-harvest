//! Durable timers and their scope bookkeeping.

use crate::context::WorkflowContext;
use crate::context::business_day::{
    BUSINESS_DAY_SIDE_EFFECT_PREFIX, FrozenBusinessDay, ResolvedBusinessDay,
};
use crate::context::command::WorkflowCommand;
use crate::context::timer::{
    TimerHandle, TimerLogicalState, TimerOutcome, TimerUndo, remaining_secs_until,
};
use crate::error::{HarvestError, HarvestResult};
use crate::replay::{HistoryMatch, TimerFireMatch};
use crate::types::TimerId;
use jiff::Timestamp;
use serde_json::Value;
use tokio::sync::oneshot;

impl WorkflowContext {
    // ── Timer ─────────────────────────────────────────────────────────

    /// Start a durable timer that suspends the workflow for `duration_secs`.
    ///
    /// During **replay**, returns immediately if the timer already fired.
    /// During **live execution**, emits a `StartTimer` command and suspends.
    ///
    /// # Errors
    ///
    /// - [`HarvestError::NonDeterministic`] if the timer at this history
    ///   position does not match `timer_id`.
    /// - [`HarvestError::Cancelled`] if the oneshot sender was dropped.
    ///
    /// # Panics
    ///
    /// Panics if the internal matcher or commands mutex is poisoned.
    pub async fn timer(&self, timer_id: &str, duration_secs: u64) -> HarvestResult<()> {
        // Reject a same-id collision between the cancellable `start_timer` API and
        // the classic `ctx.timer`/`sleep_until` API in one workflow task (issue
        // #768). A LIVE, un-cancelled cancellable timer can hold `timer_id`
        // (`start_timer`/`reset_timer` with no intervening `cancel`). Then a
        // classic `ctx.timer` for the same id lands a `StartTimer(id)` in the
        // same suspension batch as the arm's `ArmTimer(id)`. The persist plan
        // then silently drops the arm's `TimerStarted`. The live history records
        // only one event for two logically distinct timer calls, and replay
        // corrupts. Fail fast with a clear, deterministic error instead. A
        // cancellable timer that was already `cancel()`ed (state `Cancelled`,
        // not `Armed`) is dead, so classically reusing its id is allowed (the
        // cancel-then-classic pattern). Reusing one id across the two timer APIs
        // in the same task is API misuse — use distinct ids.
        if self.timer_logically_armed(timer_id).is_some() {
            return Err(HarvestError::Config(format!(
                "timer id '{timer_id}' is used for both a cancellable start_timer/reset_timer \
                 and a classic ctx.timer/sleep_until in the same workflow task — use distinct \
                 timer ids across the two APIs (or cancel the cancellable timer before reusing \
                 its id classically)"
            )));
        }
        // Record this id as belonging to the classic timer API this task
        // (issue #768). This set makes the two-API namespace disjointness
        // BIDIRECTIONAL and order-independent. A later cancellable
        // `start_timer(id)` reads it and rejects the collision. That is the
        // reverse of the `Armed`-state check above. `cancel_timer` and
        // `reset_timer` read it, so they never delete a classic timer's
        // durable row. It runs on live and replay alike (deterministic
        // program order), so the decision is replay-stable.
        self.record_classic_timer_id(timer_id);
        let history_match =
            self.match_history(|m| m.match_timer_strict(timer_id, Some(duration_secs)));

        match history_match {
            HistoryMatch::Matched { .. } => {
                // Advance the virtual clock so ctx.now() reflects elapsed time.
                // TestRunOutcome::final_now() independently sums TimerStarted
                // duration_secs from the recorded history — both must stay in sync.
                #[cfg(any(test, feature = "testing"))]
                self.advance_timer_clock(duration_secs);
                Ok(())
            }

            HistoryMatch::Diverged {
                expected,
                actual,
                event_index,
            } => Err(self.nd_error(
                format!("timer mismatch: expected {expected}, got {actual}"),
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
                unreachable!("timers do not fail or time out in history matching")
            }

            HistoryMatch::NoMatch => {
                self.check_strict_replay_no_match(&format!("TimerStarted({timer_id})"))?;

                let (tx, rx) = oneshot::channel();
                self.push_command(WorkflowCommand::StartTimer {
                    timer_id: TimerId::new(timer_id),
                    duration_secs,
                    result_tx: tx,
                });

                rx.await.map_err(|_| {
                    HarvestError::Cancelled(format!(
                        "timer '{timer_id}' cancelled: result channel dropped"
                    ))
                })
            }
        }
    }

    /// Durably wait until an absolute instant, then resolve.
    ///
    /// This is the absolute-deadline companion to [`WorkflowContext::timer`] (a
    /// relative, whole-second wait). It is the blessed, replay-safe form of the
    /// hand-rolled `ctx.timer(id, (deadline - ctx.system_now()).as_secs() as u64)`
    /// pattern, with both foot-guns closed inside the engine:
    ///
    /// - **Replay-determinism:** the current wall clock is captured once via the
    ///   deterministic [`WorkflowContext::system_now`]. It is frozen into history
    ///   as a `SideEffectRecorded` event, an existing variant: no new event
    ///   variant, no migration. Every replay recomputes the identical remaining
    ///   duration from that frozen instant. So the wait resolves at the same
    ///   instant on every worker, whatever the replaying worker's wall clock.
    ///   `jiff::Timestamp::now()` here would silently break replay (guardrail
    ///   HVG001). `sleep_until` removes that path entirely.
    /// - **Past deadline:** a `deadline` at or before the captured "now" clamps
    ///   the remaining duration to zero. It fires on the next poll, never as a
    ///   wrapped multi-year sleep.
    ///
    /// **Sub-second precision:** deadlines are honored to the engine's
    /// whole-second timer granularity. A sub-second remainder is rounded **up**.
    /// So the wait never fires *early due to truncation*. The round-up holds in
    /// the captured frame (`now + ceil(deadline - now) >= deadline`).
    ///
    /// **Clock frame — absolute honoring is subject to worker↔database skew.** Like
    /// every [`WorkflowContext::timer`], the durable timer's absolute fire
    /// instant is anchored to the Postgres clock (`fires_at = db_now + remaining`).
    /// `remaining` is computed against the captured *worker* wall clock.
    /// Sub-second **absolute** precision therefore assumes NTP-synced worker and
    /// database clocks. A worker running ahead of the database can fire
    /// slightly early in DB-clock terms. The skew is normally well below the
    /// whole-second timer granularity. The round-up eliminates truncation-induced
    /// early fires, not clock skew — matching the hand-rolled `ctx.timer(id,
    /// (deadline - system_now()).as_secs())` pattern this method replaces.
    ///
    /// The timer lowers onto the existing `TimerStarted`/`TimerFired` events and
    /// the existing suspension/`match_timer` path. A `sleep_until` timer is
    /// byte-identical to a `ctx.timer` timer of the same computed duration. Like
    /// `ctx.timer`, exactly one timer suspends per call. It cannot share a
    /// suspension batch with activity/child-workflow/signal commands.
    ///
    /// # Usage notes
    ///
    /// - **Derive `deadline` from deterministic state**: a workflow input, a
    ///   prior activity output, or `ctx.system_now()`. Never derive it from
    ///   `jiff::Timestamp::now()` directly. That is the non-deterministic path this
    ///   method replaces.
    /// - **Prefer [`WorkflowContext::timer`] for a purely *relative* wait** (e.g. "wait
    ///   30s"). `sleep_until` captures `system_now()` to convert an absolute instant
    ///   into a relative duration; if you already have the duration, `ctx.timer` skips
    ///   that redundant `SideEffectRecorded` capture.
    /// - **In [`crate::testing::WorkflowTestEnv`]**, the internal `system_now()`
    ///   reads the *real* wall clock, not the virtual `ctx.now()`. So a
    ///   `ctx.now()` read after the wait aligns with `deadline` only when the
    ///   env's virtual clock is set close to real "now".
    /// - **`timer_id` dedups by id** in `harvest_timers` (a re-park with the same id
    ///   reuses the row); avoid the engine-reserved `__`-prefixed id namespace, exactly
    ///   as with [`WorkflowContext::timer`].
    ///
    /// # Errors
    ///
    /// - [`HarvestError::NonDeterministic`] if the timer at this history position
    ///   does not match (a non-deterministic author-supplied `deadline` surfaces as
    ///   ordinary timer non-determinism, not a panic).
    /// - [`HarvestError::Cancelled`] if the oneshot sender was dropped.
    ///
    /// # Panics
    ///
    /// Panics if the internal matcher or commands mutex is poisoned.
    ///
    /// # Examples
    /// ```ignore
    /// // Send a renewal reminder 24h before an absolute expiry instant:
    /// ctx.sleep_until("renewal-reminder", expiry - jiff::SignedDuration::from_hours(24)).await?;
    /// ```
    pub async fn sleep_until(&self, timer_id: &str, deadline: Timestamp) -> HarvestResult<()> {
        let now = self.system_now();
        let remaining_secs = remaining_secs_until(deadline, now);
        self.timer(timer_id, remaining_secs).await
    }

    // ── Business-day timers (issue #806) ──────────────────────────────────

    /// The wall-clock instant a business-day resolution is anchored on.
    ///
    /// Production reads the real clock. Under the test harness, with the
    /// advancing virtual clock enabled, it reads that clock instead. So
    /// business-day tests are hermetic across all seven weekdays, whatever
    /// day CI happens to run.
    ///
    /// Mirrors [`Self::deadline_frontier_now_millis`]'s precedent (issue #772).
    /// The value is captured **inside** the freeze closure and never escapes as
    /// its own event, so a failed resolution leaves no orphaned anchor behind.
    fn business_day_anchor(&self) -> Timestamp {
        #[cfg(any(test, feature = "testing"))]
        if self.timer_clock_elapsed_secs.is_some() {
            return self.now();
        }
        Timestamp::now()
    }

    /// Resolve and **freeze** a business-day deadline, without arming a timer.
    ///
    /// Records exactly one `SideEffectRecorded` event named
    /// `__harvest_business_day:{seq}:{id}` carrying the anchor, the resolved deadline,
    /// the calendar name, and the dates stepped over. On replay the recorded
    /// value is returned verbatim and the resolution is **never re-run**, so an
    /// operator calendar edit can never move an already-resolved deadline.
    ///
    /// Business days are computed on **UTC dates** and the deadline preserves
    /// the anchor's UTC time-of-day; Saturday and Sunday are always non-business
    /// days. See [`Self::timer_business_days`] for the full semantics.
    ///
    /// `id` scopes the freeze to this call site. One `id` reused for two
    /// distinct call sites still replays correctly, because side effects match
    /// in command order. But it produces worse drift diagnostics, so prefer a
    /// distinct `id` per call site.
    ///
    /// # Errors
    ///
    /// **Prologue** errors record nothing. They are pure functions of the
    /// arguments and this execution's own state. So they fire identically on
    /// every worker and every replay. Fix the *call* and redeploy; no
    /// per-execution reset is necessary:
    ///
    /// - [`HarvestError::Config`] when `n` exceeds
    ///   [`MAX_BUSINESS_DAYS`](crate::MAX_BUSINESS_DAYS), or when `id` collides
    ///   with a live cancellable [`Self::start_timer`] handle.
    ///
    /// **Frozen** errors are recorded into history and replay identically
    /// forever; recover with a workflow reset:
    ///
    /// - [`HarvestError::NotFound`] when `calendar` is unavailable on this
    ///   worker — either no [`BusinessCalendars`](crate::BusinessCalendars)
    ///   snapshot is registered, or the name is not in the registered snapshot.
    /// - [`HarvestError::Config`] when the calendar cannot cover the requested
    ///   span (see [`BusinessCalendars::with_calendar_covering`](crate::BusinessCalendars::with_calendar_covering)).
    ///
    /// Calendar availability is **worker-local deployment state**, so it is
    /// frozen and not returned early. An early return looks retryable but is
    /// not. A workflow that propagates the error is sealed terminally. A
    /// workflow that catches it and records anything afterwards diverges on
    /// replay once the calendar is registered. Register calendars **before**
    /// deploying workflows that name them.
    ///
    /// # Panics
    ///
    /// Panics if the internal matcher or commands mutex is poisoned.
    pub fn business_days_from_now(
        &self,
        id: &str,
        n: u32,
        calendar: &str,
    ) -> HarvestResult<Timestamp> {
        Ok(self.freeze_business_day(id, n, calendar, false)?.deadline)
    }

    /// Arm a durable timer that fires `n` business days from now.
    ///
    /// The one-call answer to "escalate this ticket after 2 business days".
    /// It steps over weekends and the named calendar's holidays. The resolved
    /// instant is frozen, so it survives replay, worker failover, and any
    /// later operator edit to the calendar.
    ///
    /// Returns the resolved fire instant.
    ///
    /// # Semantics
    ///
    /// - **Weekends are always non-business days**, whatever the calendar is
    ///   named — the named calendar contributes *holidays*. (This deliberately
    ///   differs from the scheduler's `"weekends-off"` naming convention; see
    ///   [`crate::is_business_day`].)
    /// - **UTC dates, anchor time-of-day.** Business days are counted on UTC
    ///   dates and the deadline preserves the anchor's UTC time-of-day. This
    ///   matches the `DATE`-typed calendar exclusions and is DST-free.
    ///   *Known limitation:* a deployment whose business hours straddle UTC
    ///   midnight is off by one business day near that boundary. A per-call
    ///   timezone is a named follow-up.
    /// - **`n = 0` rolls forward**: fires at the anchor when the anchor's UTC
    ///   date is a business day. Otherwise it fires at the next business date,
    ///   same time-of-day. It never fires "one business day later".
    /// - **Coverage horizon.** A calendar registered with a *declared* horizon
    ///   only answers for dates it covers. `with_calendar_covering` and the
    ///   shipped built-ins declare one. A resolution needing a later date is
    ///   *rejected*, never silently answered weekends-only. The shipped
    ///   built-ins declare
    ///   [`BusinessCalendars::BUILTIN_COVERAGE_END`](crate::BusinessCalendars::BUILTIN_COVERAGE_END)
    ///   (**2026-12-31**). A calendar registered with plain `with_calendar` has
    ///   no declared horizon and is never rejected on coverage grounds.
    ///
    /// # Determinism
    ///
    /// The resolution runs **once**, on the first live execution, from an anchor
    /// captured inside the freeze — never a fresh `Timestamp::now()` on replay. The
    /// existing `SideEffectRecorded` event (issue #384) records it. The
    /// existing `TimerStarted` event carries the wait. So there is **no new
    /// `WorkflowEvent` variant and no migration**.
    ///
    /// # Composition
    ///
    /// Sequential composition is supported (arm one, await it, arm the next).
    /// A race of a business-day timer against `receive_signal_timeout` in a
    /// single suspension is **not** supported. The engine allows exactly one
    /// `StartTimer` per suspension batch and rejects the mixed batch loudly.
    ///
    /// Registration is one builder call:
    /// `HarvestBuilder::state(BusinessCalendars::builtin())`.
    ///
    /// # Errors
    ///
    /// As [`Self::business_days_from_now`], plus
    /// [`HarvestError::NonDeterministic`] if the timer at this history position
    /// does not match, and [`HarvestError::Cancelled`] if the oneshot sender was
    /// dropped.
    ///
    /// # Panics
    ///
    /// Panics if the internal matcher or commands mutex is poisoned.
    ///
    /// # Examples
    /// ```ignore
    /// // Escalate an unacknowledged ticket after two business days:
    /// ctx.timer_business_days("sla-escalation", 2, "us-federal-holidays").await?;
    /// ```
    pub async fn timer_business_days(
        &self,
        timer_id: &str,
        n: u32,
        calendar: &str,
    ) -> HarvestResult<Timestamp> {
        let frozen = self.freeze_business_day(timer_id, n, calendar, true)?;
        let remaining_secs = remaining_secs_until(frozen.deadline, frozen.anchor);
        self.timer(timer_id, remaining_secs).await?;
        Ok(frozen.deadline)
    }

    /// Shared prologue + freeze for the two business-day entry points.
    ///
    /// **DO NOT REORDER.** Every validation that is *not* a deterministic
    /// function of the frozen record must run BEFORE the `side_effect` call, so
    /// a rejected call records **zero** commands. A validation below the freeze
    /// would leave an orphaned `SideEffectRecorded` in history. Nothing would
    /// consume it on the next replay cycle (issue #806 C1/C2).
    fn freeze_business_day(
        &self,
        id: &str,
        n: u32,
        calendar: &str,
        arms_timer: bool,
    ) -> HarvestResult<ResolvedBusinessDay> {
        // (1) Bound `n` before anything else: a typo'd `u32::MAX` must be a loud
        //     rejection, not a multi-million-iteration stall inside the 100 ms
        //     suspension budget.
        if n > crate::calendar::MAX_BUSINESS_DAYS {
            return Err(HarvestError::Config(format!(
                "timer_business_days: n = {n} exceeds MAX_BUSINESS_DAYS ({})",
                crate::calendar::MAX_BUSINESS_DAYS
            )));
        }
        // (2) Claim the timer-id namespace before the freeze, so a collision with
        //     the cancellable `start_timer` API cannot record an orphaned freeze.
        //
        //     Only for the timer-arming entry point. `business_days_from_now`
        //     arms no timer. It records only `__harvest_business_day:{seq}:{id}`,
        //     a namespace disjoint from `harvest_timers`. A rejection here would
        //     force an author to rename an id for no reason, citing three APIs
        //     the call never touches.
        if arms_timer && self.timer_logically_armed(id).is_some() {
            return Err(HarvestError::Config(format!(
                "timer id '{id}' is used for both a cancellable start_timer/reset_timer \
                 and a classic ctx.timer/sleep_until/timer_business_days in the same \
                 workflow task — use distinct timer ids across the two APIs"
            )));
        }
        // (3) Freeze. EVERY outcome that depends on worker-local deployment
        //     state is resolved INSIDE the closure and frozen. That includes
        //     "no snapshot registered" and "calendar name not in the snapshot".
        //
        //     This split is the load-bearing invariant, and it is not a stylistic
        //     choice (issue #806). The rule is:
        //
        //       * A check that is a pure function of (code, history, arguments)
        //         may be a PROLOGUE error. It records nothing. It is
        //         deterministic, so it fires identically on every worker and
        //         every replay. `n > MAX_BUSINESS_DAYS` and the timer-id
        //         collision above qualify.
        //       * A check that depends on WORKER-LOCAL deployment state must be
        //         FROZEN. An early return from it looks retryable but is not.
        //         The two workers disagree, so the recording worker and the
        //         replaying worker take different branches.
        //
        //     Concretely, an earlier cut returned early here on a missing
        //     snapshot or an unknown calendar name. The theory was that
        //     recording nothing made the call "retryable after a redeploy".
        //     It does not:
        //
        //       * If the workflow propagates the error, `process_workflow_task`
        //         treats an author `Err` as a TERMINAL failure. The run is
        //         sealed FAILED and a redeploy cannot revive it.
        //       * Say the workflow CATCHES the error and records anything after
        //         it (an activity, a timer, a completion). The corrected
        //         deployment replays down the other branch. It emits this side
        //         effect where history holds that recorded command. That is a
        //         replay divergence. Issue #603 turns it into a non-terminal
        //         block that clears only by rolling BACK the fix.
        //
        //     Freezing instead makes both shapes replay-stable: the recorded
        //     outcome answers on every later cycle, so a caught error keeps taking
        //     the same branch forever. The cost is honest and documented. A
        //     config error frozen into an in-flight run needs a workflow reset,
        //     because the run has already committed to its fallback path. The
        //     strictly better answer is a capability-miss release that re-pends
        //     the task without recording (the issue #804 pattern). That needs a
        //     new outcome channel through the executor and worker. It is tracked
        //     as a follow-up and kept out of this slice.
        //
        //     Freezing also makes replay and deploy-canary contexts safe by
        //     construction. They carry empty shared state by design.
        //     `side_effect`'s matched arm never invokes the closure, so replay
        //     never consults the snapshot at all.
        //
        //     The name carries a per-invocation sequence number. So a loop that
        //     reuses one timer id freezes each iteration under its own name.
        //     That keeps drift diagnostics readable. It also stops a different
        //     call site that reuses the id from matching silently.
        let freeze_name = format!(
            "{BUSINESS_DAY_SIDE_EFFECT_PREFIX}{}:{id}",
            self.next_business_day_seq()
        );
        let snapshot = self.state::<crate::calendar::BusinessCalendars>();
        // The registered names are WORKER-LOCAL, so they are a diagnostic only.
        // The live path logs them. They never enter the frozen record or its
        // replayed message, which must be identical on every worker.
        let registered: Option<Vec<String>> = snapshot.map(|c| {
            let mut names: Vec<String> = c.names().map(ToString::to_string).collect();
            names.sort();
            names
        });
        // The anchor is captured INSIDE the closure. So a later failure cannot
        // orphan a separate `Now` event. Replay never invokes the closure. That
        // makes an operator calendar edit structurally unable to move an armed
        // deadline.
        let holidays = snapshot.and_then(|c| c.get(calendar).cloned());
        let coverage_end = snapshot.and_then(|c| c.coverage_end(calendar));
        let calendar_owned = calendar.to_string();
        let frozen: FrozenBusinessDay = self.side_effect(&freeze_name, move || {
            let anchor = self.business_day_anchor();
            let Some(holidays) = holidays else {
                tracing::warn!(
                    calendar = %calendar_owned,
                    registered = ?registered,
                    "business calendar is unavailable on this worker; freezing an \
                     UnknownCalendar outcome. Register the calendar via \
                     `HarvestBuilder::state(BusinessCalendars::..)` before deploying \
                     workflows that name it — executions that already froze this \
                     outcome need a workflow reset, a redeploy alone will not move them"
                );
                return FrozenBusinessDay::unknown_calendar(anchor, calendar_owned);
            };
            match crate::calendar::add_business_days_bounded(anchor, n, &holidays, coverage_end) {
                Ok(res) => FrozenBusinessDay::resolved(anchor, calendar_owned, &res, coverage_end),
                Err(rejection) => FrozenBusinessDay::rejected(anchor, calendar_owned, rejection),
            }
        })?;
        frozen.into_result()
    }

    // ── Cancellable / renewable durable timers (issue #768) ───────────────

    /// Arm an author-controlled durable timer and return a [`TimerHandle`] to
    /// cancel, reset, or await it.
    ///
    /// [`WorkflowContext::timer`] suspends until the timer fires. `start_timer`
    /// is **non-suspending**: it records the timer via a bookkeeping command
    /// and returns immediately. The workflow can keep running and later
    /// `cancel()`, `reset(..)`, or `await_fire()` it. This is the primitive
    /// for idle-session timeouts and sliding-window debounces. There, a
    /// cancel or renewal of a pending timer must not leave an orphaned firing
    /// (issue #768).
    ///
    /// # Deadline is measured from `await_fire`, not from `start_timer`
    ///
    /// Arming records only the `TimerStarted` event. The durable
    /// `harvest_timers` row makes the timer fire-eligible. It is inserted when
    /// the timer is **awaited** ([`TimerHandle::await_fire`]), with
    /// `fires_at = now + duration` at that instant. So an armed-but-unawaited
    /// timer never fires while the workflow is parked on some other wait (an
    /// activity, a signal, a child workflow). That matches the "observed only
    /// at `await_fire()`" contract. It suits every intended use, because
    /// idle-timeout, debounce and lease patterns always await or reset the
    /// timer. For a deadline anchored to `start_timer` time, capture
    /// `ctx.system_now()` at arm time and pass the residual to
    /// [`WorkflowContext::sleep_until`].
    ///
    /// # Determinism
    ///
    /// The single `TimerStarted` event is recorded on the first live execution
    /// and consumed positionally on replay. Arming adds no new `WorkflowEvent`
    /// variant. A reuse of an id that is still armed is a
    /// **duration-preserving idempotent no-op**. The returned handle carries
    /// the duration recorded by the ORIGINAL arm. Any `duration_secs` passed to
    /// the duplicate call is ignored. No second `TimerStarted` or reset event
    /// is recorded. So honouring a different duration would silently change
    /// the live deadline while history records the original, a
    /// live-vs-replay divergence. To change an active timer's duration, call
    /// [`TimerHandle::reset`] (or [`WorkflowContext::reset_timer`]), which records
    /// a `TimerCancelled` + fresh `TimerStarted`. Avoid the engine-reserved
    /// `__`-prefixed id namespace.
    ///
    /// # Disjoint id namespaces
    ///
    /// A given `timer_id` belongs to at most ONE timer API per run. That is the
    /// cancellable API (`start_timer`/`cancel_timer`/`reset_timer`) or the
    /// classic API ([`WorkflowContext::timer`]/[`WorkflowContext::sleep_until`]),
    /// never both, in either registration order. A classic timer's id reused
    /// here records a deterministic non-determinism error. The reverse, a
    /// classic `ctx.timer` that reuses a live cancellable arm's id, returns
    /// [`HarvestError::Config`]. Use distinct ids across the two APIs. As a
    /// corollary, `cancel_timer`/`reset_timer` only ever affect cancellable timers
    /// and can never delete a classic timer's durable row (issue #768).
    ///
    /// # Panics
    ///
    /// Panics if `timer_id` is empty, or if the internal matcher/commands mutex
    /// is poisoned.
    pub fn start_timer(&self, timer_id: &str, duration_secs: u64) -> TimerHandle<'_> {
        assert!(
            !timer_id.is_empty(),
            "start_timer: timer_id must be non-empty"
        );
        // Cross-API namespace collision, classic-first (issue #768). A classic
        // `ctx.timer`/`sleep_until` already uses the id this task. Arming a
        // cancellable timer on it lands an `ArmTimer` in a batch that carries (or
        // will carry) a `StartTimer` for the same id. That collision corrupts
        // history. Reject deterministically via a deferred nd error (→ #603
        // nd-block). `start_timer` returns a handle, not a `Result`. So this is
        // the analogue of the `Config` rejection that `ctx.timer` gives for the
        // reverse order. Record NO arm command / logical state so no collision
        // reaches the persist plan. A given id belongs to at most one timer API.
        if self.classic_timer_id_used(timer_id) {
            self.record_deferred_nd(format!(
                "timer id '{timer_id}' is used for both a classic ctx.timer/sleep_until and a \
                 cancellable start_timer in the same workflow task — use distinct timer ids \
                 across the two timer APIs (issue #768)"
            ));
            return TimerHandle {
                context: self,
                timer_id: timer_id.to_string(),
                duration_secs,
            };
        }
        // Idempotent no-op for an id that is ALREADY logically armed with no
        // intervening `cancel`/`reset`. A fresh arm records exactly one
        // `TimerStarted`, so the live cycle must record no second one. Replay
        // must therefore NOT re-run the positional `match_timer_arm`. There is
        // no second `TimerStarted` at the cursor. So it would diverge against
        // the next real event, a timer mismatch for history this worker itself
        // wrote. A prior `cancel_timer` clears the Armed state and `reset_timer`
        // re-sets it, so a subsequent `start_timer` matches/records again
        // (issue #768).
        // The handle preserves the RECORDED duration (from the original arm),
        // NOT the new `duration_secs` arg. The durable row and the virtual clock
        // must stay consistent with the single recorded `TimerStarted`. A
        // duration change must go through `reset` (issue #768).
        if let Some(armed_duration) = self.timer_logically_armed(timer_id) {
            return TimerHandle {
                context: self,
                timer_id: timer_id.to_string(),
                duration_secs: armed_duration,
            };
        }
        match self.match_history(|m| m.match_timer_arm(timer_id, duration_secs)) {
            // Live: record the arm.
            HistoryMatch::NoMatch => {
                self.push_command(WorkflowCommand::ArmTimer {
                    timer_id: TimerId::new(timer_id),
                    duration_secs,
                    for_await: false,
                });
            }
            HistoryMatch::Diverged {
                expected, actual, ..
            } => {
                self.record_deferred_nd(format!(
                    "timer mismatch: expected {expected}, got {actual}"
                ));
            }
            // Replay (Matched — TimerStarted already recorded/consumed) or any
            // other variant: nothing to emit.
            _ => {}
        }
        self.set_timer_logical_state(
            timer_id,
            TimerLogicalState::Armed {
                duration_secs,
                anchor_secs: self.arm_clock_anchor_secs(),
            },
        );
        TimerHandle {
            context: self,
            timer_id: timer_id.to_string(),
            duration_secs,
        }
    }

    /// Record the logical lifecycle of an author-controlled durable timer
    /// (issue #768). Runs identically on the live frontier and on replay, since
    /// it is driven purely by the workflow's own `start_timer`/`cancel_timer`/
    /// `reset_timer` calls in program order.
    fn set_timer_logical_state(&self, timer_id: &str, state: TimerLogicalState) {
        let armed = matches!(state, TimerLogicalState::Armed { .. });
        self.cancellable_timer_state
            .lock()
            .expect("cancellable_timer_state lock poisoned")
            .insert(timer_id.to_string(), state);
        // Issue #1984: a scope cancel also cancels the timers that its body arms.
        if armed {
            let epoch = *self
                .timer_arm_epochs
                .lock()
                .expect("timer_arm_epochs lock poisoned")
                .entry(timer_id.to_string())
                .and_modify(|epoch| *epoch += 1)
                .or_insert(1);
            let stack = self.scope_stack.lock().expect("scope stack lock poisoned");
            crate::cancellation_scope::note_armed_timer(&stack, timer_id, epoch);
        }
    }

    /// Clear the logical lifecycle entry for `timer_id` (issue #768).
    ///
    /// Called when an awaited fire is CONSUMED. A sliding-window / idle-session
    /// loop can call `start_timer(id, ..)` again with the same id. That call is
    /// then a FRESH arm, which records a new `TimerStarted` with the new
    /// duration. It is not a duplicate active arm of the now-fired arming.
    /// The `Cancelled` state is deliberately NOT
    /// cleared. A bare re-await must stay `Cancelled`. A genuine reuse goes
    /// through `start_timer`, which overwrites the entry to `Armed`.
    fn clear_timer_logical_state(&self, timer_id: &str) {
        self.cancellable_timer_state
            .lock()
            .expect("cancellable_timer_state lock poisoned")
            .remove(timer_id);
    }

    /// The value that a cancelled scope recorded here, on replay (issue #1984).
    pub(super) fn captured_scope_record(
        &self,
        kind: crate::event::SideEffectKind,
        name: Option<&str>,
    ) -> crate::cancellation_scope::Captured {
        let stack = self.scope_stack.lock().expect("scope stack lock poisoned");
        crate::cancellation_scope::take_captured_side_effect(&stack, kind, name)
    }

    /// The marker details that a cancelled scope recorded here, on replay
    /// (issue #1984).
    pub(super) fn captured_scope_marker(&self, name: &str) -> crate::cancellation_scope::Captured {
        let stack = self.scope_stack.lock().expect("scope stack lock poisoned");
        crate::cancellation_scope::take_captured_marker(&stack, name)
    }

    /// The captured value, if any. Drift is deferred non-determinism, and the
    /// primitive then runs as usual until the task fails.
    pub(super) fn captured_or_drift(
        &self,
        captured: crate::cancellation_scope::Captured,
    ) -> Option<Value> {
        match captured {
            crate::cancellation_scope::Captured::NotReplaying => None,
            crate::cancellation_scope::Captured::Value(value) => Some(value),
            crate::cancellation_scope::Captured::Drift(drift) => {
                self.record_deferred_nd(format!("non-deterministic replay: {drift}"));
                None
            }
        }
    }

    /// Record the state of `timer_id` before a scope body changes it.
    pub(super) fn journal_timer_undo(&self, scopes: Vec<u32>, timer_id: String) {
        let state = self
            .cancellable_timer_state
            .lock()
            .expect("cancellable_timer_state lock poisoned")
            .get(&timer_id)
            .copied();
        let epoch = self
            .timer_arm_epochs
            .lock()
            .expect("timer_arm_epochs lock poisoned")
            .get(&timer_id)
            .copied();
        self.timer_undo
            .lock()
            .expect("timer_undo lock poisoned")
            .push(TimerUndo {
                scopes,
                timer_id,
                state,
                epoch,
            });
    }

    /// Restore the timer state that the withdrawn commands of scope `seq`
    /// changed (issue #1984).
    ///
    /// A withdrawn `CancelTimer` or arm never reaches the worker, so its
    /// durable row is unchanged. Replay holds the same commands, so it
    /// restores the same entries. The newest entry is restored first.
    pub(crate) fn undo_scope_timer_mutations(&self, seq: u32) {
        let undone: Vec<TimerUndo> = {
            let mut journal = self.timer_undo.lock().expect("timer_undo lock poisoned");
            let (undone, kept) = std::mem::take(&mut *journal)
                .into_iter()
                .partition(|entry| entry.scopes.contains(&seq));
            *journal = kept;
            undone
        };
        for entry in undone.into_iter().rev() {
            {
                let mut states = self
                    .cancellable_timer_state
                    .lock()
                    .expect("cancellable_timer_state lock poisoned");
                match entry.state {
                    Some(state) => states.insert(entry.timer_id.clone(), state),
                    None => states.remove(&entry.timer_id),
                };
            }
            let undone = {
                let mut epochs = self
                    .timer_arm_epochs
                    .lock()
                    .expect("timer_arm_epochs lock poisoned");
                let undone = epochs.get(&entry.timer_id).copied();
                match entry.epoch {
                    Some(epoch) => epochs.insert(entry.timer_id.clone(), epoch),
                    None => epochs.remove(&entry.timer_id),
                };
                undone
            };
            if let Some(undone) = undone.filter(|epoch| Some(*epoch) != entry.epoch) {
                crate::cancellation_scope::rewind_armed_timer(
                    &self.live_scopes.lock().expect("live scopes lock poisoned"),
                    seq,
                    &entry.timer_id,
                    undone,
                    entry.epoch,
                );
            }
        }
    }

    /// Mark each armed cancellable timer in `timer_ids` as cancelled (issue #1984).
    ///
    /// A scope cancel deletes the durable rows of its member timers. A later
    /// await or re-arm of the same id must not treat the timer as still armed.
    /// Live and replay call this with the same recorded list.
    pub(crate) fn mark_scope_timers_cancelled(&self, timer_ids: &[TimerId]) {
        let mut state = self
            .cancellable_timer_state
            .lock()
            .expect("cancellable_timer_state lock poisoned");
        for timer_id in timer_ids {
            if let Some(entry) = state.get_mut(timer_id.as_str())
                && matches!(entry, TimerLogicalState::Armed { .. })
            {
                *entry = TimerLogicalState::Cancelled;
            }
        }
    }

    /// Mark each recorded arm cancelled while it is still the current arm (issue #1984).
    ///
    /// A later arm of the same id has a new epoch, so a scope cancel leaves it.
    pub(crate) fn mark_scope_arms_cancelled(&self, arms: &[(TimerId, u64)]) {
        let current = self.current_scope_arms(arms);
        self.mark_scope_timers_cancelled(&current);
    }

    /// The current arm epoch of the handle timer `timer_id` (issue #1984).
    pub(crate) fn timer_arm_epoch(&self, timer_id: &TimerId) -> Option<u64> {
        self.timer_arm_epochs
            .lock()
            .expect("timer_arm_epochs lock poisoned")
            .get(timer_id.as_str())
            .copied()
    }

    /// The timers in `arms` whose recorded arm is still the current arm (issue #1984).
    pub(crate) fn current_scope_arms(&self, arms: &[(TimerId, u64)]) -> Vec<TimerId> {
        let epochs = self
            .timer_arm_epochs
            .lock()
            .expect("timer_arm_epochs lock poisoned");
        arms.iter()
            .filter(|(id, epoch)| epochs.get(id.as_str()) == Some(epoch))
            .map(|(id, _)| id.clone())
            .collect()
    }

    /// Whether the workflow logically cancelled `timer_id` this task without a
    /// subsequent re-arm. Consulted by [`Self::await_timer_fire`] only when
    /// recorded history holds no resolving event.
    fn timer_logically_cancelled(&self, timer_id: &str) -> bool {
        matches!(
            self.cancellable_timer_state
                .lock()
                .expect("cancellable_timer_state lock poisoned")
                .get(timer_id),
            Some(TimerLogicalState::Cancelled)
        )
    }

    /// The armed duration (in seconds) the workflow logically holds for
    /// `timer_id` this task, or `None` when the id is not currently armed.
    /// An armed id had a `start_timer`/`reset_timer` and no later
    /// `cancel_timer`.
    /// [`Self::start_timer`] consults it, so a duplicate arm of an already-armed
    /// id is a true idempotent no-op. The durable row is deduped, so re-running
    /// the positional history match would diverge. The returned handle keeps
    /// the ORIGINAL recorded duration (issue #768).
    fn timer_logically_armed(&self, timer_id: &str) -> Option<u64> {
        match self
            .cancellable_timer_state
            .lock()
            .expect("cancellable_timer_state lock poisoned")
            .get(timer_id)
        {
            Some(TimerLogicalState::Armed { duration_secs, .. }) => Some(*duration_secs),
            _ => None,
        }
    }

    /// The virtual-clock anchor (elapsed seconds at arm time) the workflow
    /// logically holds for `timer_id` this task, or `None` when not currently
    /// armed. Test-harness virtual clock only (issue #768).
    #[cfg(any(test, feature = "testing"))]
    fn timer_logical_arm_anchor(&self, timer_id: &str) -> Option<u64> {
        match self
            .cancellable_timer_state
            .lock()
            .expect("cancellable_timer_state lock poisoned")
            .get(timer_id)
        {
            Some(TimerLogicalState::Armed { anchor_secs, .. }) => Some(*anchor_secs),
            _ => None,
        }
    }

    /// The virtual-clock elapsed seconds to anchor a cancellable timer's deadline
    /// (issue #768). Returns the current advancing-clock
    /// elapsed under the test harness, and 0 in production (no virtual clock).
    /// The 0 is harmless, because the anchor feeds only the test-harness clock.
    fn arm_clock_anchor_secs(&self) -> u64 {
        #[cfg(any(test, feature = "testing"))]
        {
            self.timer_clock_elapsed_secs
                .as_ref()
                .map_or(0, |a| a.load(std::sync::atomic::Ordering::Relaxed))
        }
        #[cfg(not(any(test, feature = "testing")))]
        {
            0
        }
    }

    /// Record that `timer_id` is used by the classic `ctx.timer`/`sleep_until`
    /// API this task (issue #768). Runs deterministically on
    /// both the live frontier and replay (driven by the workflow's own call
    /// order), so the resulting cross-API collision decision is replay-stable.
    pub(in crate::context) fn record_classic_timer_id(&self, timer_id: &str) {
        self.classic_timer_ids
            .lock()
            .expect("classic_timer_ids lock poisoned")
            .insert(timer_id.to_string());
    }

    /// Whether `timer_id` is currently used by the classic `ctx.timer`/`sleep_until`
    /// API this task (issue #768). Consulted by
    /// [`Self::start_timer`] (classic-first collision) and [`Self::cancel_timer`]/
    /// [`Self::reset_timer`] (never touch a classic timer's durable row).
    fn classic_timer_id_used(&self, timer_id: &str) -> bool {
        self.classic_timer_ids
            .lock()
            .expect("classic_timer_ids lock poisoned")
            .contains(timer_id)
    }

    /// Cancel an author-controlled durable timer by id.
    ///
    /// Deletes the pending durable timer row and records a `TimerCancelled`
    /// event, so no `TimerFired` is ever produced for it. Recorded-history order
    /// resolves a genuine fire-vs-cancel race. Non-suspending and idempotent.
    /// The two APIs use disjoint ids. A cancel that targets a CLASSIC
    /// `ctx.timer`/`sleep_until` id is a pure no-op that records nothing. So
    /// cancel can never delete a classic timer's durable row (issue #768). A
    /// cancel of a genuinely cancellable id is recorded. A reordered `cancel`
    /// before its `start_timer` is still detected as non-determinism.
    ///
    /// # Errors
    ///
    /// Currently infallible; returns `Ok(())`. Returns a `Result` for forward
    /// compatibility and symmetry with [`TimerHandle::cancel`].
    ///
    /// # Panics
    ///
    /// Panics if `timer_id` is empty, or the internal matcher/commands mutex is
    /// poisoned.
    pub fn cancel_timer(&self, timer_id: &str) -> HarvestResult<()> {
        assert!(
            !timer_id.is_empty(),
            "cancel_timer: timer_id must be non-empty"
        );
        // Never touch a CLASSIC timer's durable row (issue #768). The id can belong
        // to the classic `ctx.timer`/`sleep_until` API this task. For example, a
        // signal handler calls `cancel_timer("deadline")` while the main body is
        // parked in `ctx.timer("deadline")`. Then cancel is a pure NO-OP and pushes
        // NO `CancelTimer`. The worker-side `delete_pending_timer` of that command
        // would delete the classic timer's durable row and hang its waiter. A cancel
        // of a genuinely cancellable id (not classic) flows through the divergence
        // detection below unchanged. So a reordered `cancel` before its
        // `start_timer` is still caught as non-determinism (it is NOT swallowed).
        // The guard is on the CLASSIC-id set, not on `Armed`, precisely to avoid
        // weakening that reorder detection. Deterministic: `classic_timer_ids` is
        // populated by the same program-order `ctx.timer` calls live and on replay.
        if self.classic_timer_id_used(timer_id) {
            return Ok(());
        }
        // On replay the `TimerCancelled` is already recorded and was consumed
        // (Matched), so there is nothing to do. Otherwise (NoMatch) the scan
        // did one of two things. It reached the live frontier: a genuine LIVE
        // cancel, so record it. Or it was BLOCKED at an unconsumed command
        // before the recorded `TimerCancelled`. Then the cancel was moved
        // earlier in the code (issue #768).
        // A blocked scan is a non-determinism divergence in BOTH strict
        // `WorkflowReplayer` mode AND normal worker replay. Under strict,
        // `check_strict_replay_no_match` surfaces it immediately.
        // `timer_scan_stopped_at_command` tells blocked from frontier. So a
        // normal worker replay records a deferred nd error (→ #603 nd-block).
        // It does not silently append a new `CancelTimer` and extend history
        // past a command it has not replayed.
        let (matched, blocked) = self.match_history(|m| {
            let r = m.match_timer_cancel(timer_id);
            (
                matches!(r, HistoryMatch::Matched { .. }),
                m.timer_scan_stopped_at_command(),
            )
        });
        if !matched {
            self.check_strict_replay_no_match(&format!("TimerCancelled({timer_id})"))?;
            if blocked {
                self.record_deferred_nd(format!(
                    "non-deterministic replay: cancel_timer({timer_id}) emitted before a \
                     command recorded earlier in history"
                ));
                return Ok(());
            }
            self.push_command(WorkflowCommand::CancelTimer {
                timer_id: TimerId::new(timer_id),
            });
        }
        self.set_timer_logical_state(timer_id, TimerLogicalState::Cancelled);
        Ok(())
    }

    /// Reset (re-arm) an author-controlled durable timer to a fresh duration.
    ///
    /// Records a `TimerCancelled` for the current arming, then a fresh
    /// `TimerStarted`. That is intentionally O(1) history per reset (two
    /// events) with **zero** orphaned firings. That is the whole point of the
    /// primitive. A sliding window that resets on every event never leaves a
    /// stale timer that could fire late.
    ///
    /// # Errors
    ///
    /// Currently infallible; returns `Ok(())` for forward compatibility.
    ///
    /// # Panics
    ///
    /// Panics if `timer_id` is empty, or the internal matcher/commands mutex is
    /// poisoned.
    pub fn reset_timer(&self, timer_id: &str, duration_secs: u64) -> HarvestResult<()> {
        assert!(
            !timer_id.is_empty(),
            "reset_timer: timer_id must be non-empty"
        );
        // Never touch a classic timer's durable row via reset (issue #768).
        // If the id belongs to the classic `ctx.timer`/
        // `sleep_until` API this task, reset is a NO-OP. Its `CancelTimer`
        // would otherwise delete the classic timer's durable row (via the
        // worker's `delete_pending_timer`) and hang the classic waiter. A
        // cancellable id (state `Armed` or `Cancelled`) is re-armed normally
        // below.
        if self.classic_timer_id_used(timer_id) {
            return Ok(());
        }
        // Cancel the current arming. Matched → already recorded/consumed on
        // replay (nothing to do). NoMatch → a live reset at the frontier, so
        // record the cancel. Or NoMatch → a BLOCKED scan (issue #768). The
        // reset was then moved before an unconsumed command, where the cancel
        // scan stopped.
        // A blocked scan is a divergence in normal worker replay too, not only
        // in strict `WorkflowReplayer` mode. Nd-block via the deferred path.
        // Do not append a `CancelTimer` past an unreplayed command.
        let (matched, blocked) = self.match_history(|m| {
            let r = m.match_timer_cancel(timer_id);
            (
                matches!(r, HistoryMatch::Matched { .. }),
                m.timer_scan_stopped_at_command(),
            )
        });
        if !matched {
            self.check_strict_replay_no_match(&format!("TimerCancelled({timer_id})"))?;
            if blocked {
                self.record_deferred_nd(format!(
                    "non-deterministic replay: reset_timer({timer_id}) emitted before a \
                     command recorded earlier in history"
                ));
                return Ok(());
            }
            self.push_command(WorkflowCommand::CancelTimer {
                timer_id: TimerId::new(timer_id),
            });
        }
        // Arm afresh.
        match self.match_history(|m| m.match_timer_arm(timer_id, duration_secs)) {
            HistoryMatch::NoMatch => {
                self.push_command(WorkflowCommand::ArmTimer {
                    timer_id: TimerId::new(timer_id),
                    duration_secs,
                    for_await: false,
                });
            }
            HistoryMatch::Diverged {
                expected, actual, ..
            } => {
                self.record_deferred_nd(format!(
                    "timer mismatch: expected {expected}, got {actual}"
                ));
            }
            // Replay (Matched) or any other variant: nothing to emit.
            _ => {}
        }
        // A reset re-arms: the fresh arming supersedes any prior cancel so a
        // following `await_fire` waits/fires normally (never resolves Cancelled
        // from a pre-reset cancel). The fresh anchor is the current virtual-clock
        // elapsed, because the deadline restarts here. That keeps `ctx.now()`
        // consistent with the reconstruction in `final_now` (issue #768).
        self.set_timer_logical_state(
            timer_id,
            TimerLogicalState::Armed {
                duration_secs,
                anchor_secs: self.arm_clock_anchor_secs(),
            },
        );
        Ok(())
    }

    /// Suspend until an armed timer fires or is cancelled, returning which.
    ///
    /// Resolves to [`TimerOutcome::Fired`] when the durable timer elapses. It
    /// resolves to [`TimerOutcome::Cancelled`] when a `TimerCancelled` for the
    /// id precedes any `TimerFired` in recorded history. That is the
    /// deterministic recorded-order resolution of a fire-vs-cancel race. The
    /// first live await inserts the timer's durable `harvest_timers` row. That
    /// is the ONE path that makes a cancellable timer fire-eligible:
    /// `start_timer`/`reset` record only the arm event, never a row. The
    /// workflow then parks until the timer fires. The
    /// deadline is therefore measured from when the timer is **awaited**, not from
    /// `start_timer`.
    ///
    /// # Errors
    ///
    /// Returns [`HarvestError::NonDeterministic`] via the deferred-error path
    /// only through the arming call; the await itself resolves cleanly to a
    /// [`TimerOutcome`].
    ///
    /// # Panics
    ///
    /// Panics if the internal matcher/commands mutex is poisoned.
    pub(in crate::context) async fn await_timer_fire(
        &self,
        timer_id: &str,
        duration_secs: u64,
    ) -> HarvestResult<TimerOutcome> {
        loop {
            // Use the CURRENT armed duration from the logical state map. That
            // authoritative value also produced the recorded `TimerStarted`.
            // Do NOT use the awaiting handle's cached `duration_secs`. A reset through
            // `ctx.reset_timer(id, ..)` or another handle updates the state map's
            // `Armed(dur)` without touching this handle's cached field. The
            // cached value would arm the live deadline / advance the virtual
            // clock for a duration history never recorded (issue #768). The
            // `Cancelled` state resolves in the NoMatch arm below before this
            // value is consulted. The param is a belt-and-braces fallback for
            // the (unreachable via `start_timer`) no-entry case.
            let armed_duration = self
                .timer_logically_armed(timer_id)
                .unwrap_or(duration_secs);
            let (fire_match, blocked) = self.match_history(|m| {
                let r = m.match_timer_or_cancel(timer_id);
                (r, m.timer_scan_stopped_at_command())
            });
            match fire_match {
                TimerFireMatch::Fired => {
                    // Advance the virtual clock so ctx.now() reflects elapsed time.
                    // Advance to this timer's DEADLINE (`arm_anchor + duration`) via
                    // a monotonic `fetch_max`, NOT by summing the duration (issue
                    // #768). Concurrently-armed timers (one `await_fire` batch /
                    // overlapping arm windows) share an anchor. So after they all
                    // fire, the workflow observes the MAX deadline. That matches
                    // production, where all deadlines in one batch start at the
                    // same instant. Sequential timers (each armed
                    // after the previous fired) have a later anchor, so they still
                    // sum. Stays consistent with `TestRunOutcome::final_now`, which
                    // reconstructs the same MAX-of-deadlines model from history.
                    #[cfg(any(test, feature = "testing"))]
                    {
                        let anchor = self
                            .timer_logical_arm_anchor(timer_id)
                            .unwrap_or_else(|| self.arm_clock_anchor_secs());
                        self.advance_timer_clock_to(anchor.saturating_add(armed_duration));
                    }
                    // Clear the Armed logical state. A subsequent
                    // start_timer(id, ..) can reuse this id (a sliding-window /
                    // idle-session LOOP: arm; await→Fired; arm again, possibly
                    // with a new duration). It then records a FRESH TimerStarted
                    // and is not swallowed as a duplicate active arm of this
                    // now-fired arming (issue #768). Runs in all builds
                    // (production replay + live), not just the test clock advance.
                    self.clear_timer_logical_state(timer_id);
                    return Ok(TimerOutcome::Fired);
                }
                TimerFireMatch::Cancelled => return Ok(TimerOutcome::Cancelled),
                TimerFireMatch::NoMatch => {
                    // History holds no resolving event. The workflow may have
                    // logically cancelled this timer earlier in the same task:
                    // a same-cycle `cancel(); await_fire()`, live or on replay of
                    // the equivalent history. Then resolve Cancelled and do not
                    // re-arm. A fresh ArmTimer would re-create the durable row
                    // that the cancel just tore down. The "cancelled" timer
                    // would then fire later (an AC2/AC3 violation). A `reset`
                    // between the cancel and the await flips the state back to
                    // Armed, so it falls through and waits/fires normally.
                    if self.timer_logically_cancelled(timer_id) {
                        return Ok(TimerOutcome::Cancelled);
                    }
                    self.check_strict_replay_no_match(&format!("TimerFired({timer_id})"))?;
                    // A BLOCKED scan means the await was moved before a
                    // command that history recorded first. In that scan
                    // `match_timer_or_cancel` stopped at an unconsumed command,
                    // with the recorded `TimerFired`/`TimerCancelled` still ahead.
                    // That is a non-determinism divergence in NORMAL worker
                    // replay too, not only in strict
                    // `WorkflowReplayer` mode (issue #768). Record a deferred nd
                    // (→ #603 nd-block) and return an error. Re-arming and parking
                    // would insert a durable timer row and extend history past an
                    // unreplayed command. (In strict mode
                    // the `check_strict_replay_no_match` above already returned.)
                    if blocked {
                        let msg = format!(
                            "non-deterministic replay: await of timer {timer_id} emitted \
                             before a command recorded earlier in history"
                        );
                        self.record_deferred_nd(msg.clone());
                        return Err(self.nd_error(
                            msg,
                            i32::try_from(self.match_history(|m| m.position())).ok(),
                            None,
                            None,
                        ));
                    }
                    // Re-arm for firing (`for_await = true`). This is the ONE
                    // path that makes a cancellable timer fire-eligible. The
                    // worker inserts the durable `harvest_timers` row here. The
                    // fresh `start_timer`/`reset` arm deliberately inserted none.
                    // The worker reschedules the parked task to the armed
                    // deadline and records NO event. The fresh arm already
                    // recorded the arm's `TimerStarted`. Consequently a
                    // cancellable timer's deadline is measured from when it is
                    // AWAITED, not from `start_timer`.
                    self.push_command(WorkflowCommand::ArmTimer {
                        timer_id: TimerId::new(timer_id),
                        duration_secs: armed_duration,
                        for_await: true,
                    });
                    // Park: the armed timer wakes the task on fire (or a cancel
                    // recorded earlier is observed on the next cycle).
                    self.park_until_dropped().await?;
                }
            }
        }
    }
}
