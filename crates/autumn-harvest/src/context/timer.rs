//! Timer handles, timer state and the reserved timer id prefixes.

use super::WorkflowContext;
use crate::error::HarvestResult;
use jiff::Timestamp;

// ---------------------------------------------------------------------------
// Cancellable / renewable durable timers (issue #768)
// ---------------------------------------------------------------------------

/// The observed outcome of an author-controlled durable timer awaited via
/// [`TimerHandle::await_fire`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TimerOutcome {
    /// The durable timer elapsed and fired.
    Fired,
    /// The timer was cancelled (or reset) before it fired.
    Cancelled,
}

/// The handle timer state before a timer command that a scope body pushes
/// (issue #1984).
#[derive(Debug)]
pub(super) struct TimerUndo {
    /// The cancellable scopes around the push, innermost last.
    pub(super) scopes: Vec<u32>,
    pub(super) timer_id: String,
    pub(super) state: Option<TimerLogicalState>,
    pub(super) epoch: Option<u64>,
}

/// The per-context *logical* lifecycle of an author-controlled durable timer
/// (issue #768). [`WorkflowContext`] tracks it per `timer_id`. So a same-task
/// `cancel(); await_fire()`, or a replay of the same history, resolves
/// [`TimerOutcome::Cancelled`] without re-arming the timer.
///
/// The state is *logical*: a pure function of the calls the workflow made
/// this task. Live and replay runs compute it identically, so it is
/// deterministic. It does **not** override the recorded fire-vs-cancel race.
/// `await_timer_fire` always checks recorded history first
/// (`match_timer_or_cancel`). It uses this state only when history holds no
/// resolving event yet.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum TimerLogicalState {
    /// The timer is armed (or has been re-armed by `reset`) and awaiting a fire.
    ///
    /// Carries the duration recorded by the arm's `TimerStarted`. A duplicate
    /// **active** `start_timer(id, new_dur)` then returns a handle with the
    /// RECORDED duration, not a divergent `new_dur`. The arm records no second
    /// `TimerStarted`. So a handle that honours `new_dur` would arm the durable
    /// row, and advance the virtual clock, for a deadline history never
    /// recorded. That is a live-vs-replay divergence. A real duration change
    /// must go through `reset`, which records `TimerCancelled` and a fresh
    /// `TimerStarted` (issue #768).
    ///
    /// `anchor_secs` is the virtual-clock elapsed (in seconds) at the instant the
    /// timer was armed. Only the test harness uses it. The harness advances
    /// `ctx.now()` to the timer's *deadline* (`anchor + duration`) and does not
    /// sum durations (issue #768). Concurrently-armed timers share an anchor.
    /// So after they all fire, the workflow observes the MAX deadline, not the
    /// sum. Production starts all deadlines at one instant.
    /// Always 0 in production builds (no virtual clock).
    Armed {
        duration_secs: u64,
        // Read only by the test-harness virtual clock; write-only in production.
        #[cfg_attr(not(any(test, feature = "testing")), allow(dead_code))]
        anchor_secs: u64,
    },
    /// The timer was cancelled this task and must not be re-armed by a
    /// subsequent `await_fire`.
    Cancelled,
}

/// A handle to an author-controlled durable timer armed by
/// [`WorkflowContext::start_timer`] (issue #768).
///
/// Lets the workflow cancel, reset (re-arm to a fresh duration), or await the
/// timer's outcome without leaving orphaned firings. Borrows the
/// [`WorkflowContext`] for the timer's lifetime.
#[must_use = "a started timer handle should be cancelled, reset, or awaited"]
pub struct TimerHandle<'a> {
    pub(super) context: &'a WorkflowContext,
    pub(super) timer_id: String,
    pub(super) duration_secs: u64,
}

impl TimerHandle<'_> {
    /// The stable id of this timer.
    #[must_use]
    pub fn timer_id(&self) -> &str {
        &self.timer_id
    }

    /// The current armed duration in seconds (updated by [`Self::reset`]).
    #[must_use]
    pub const fn duration_secs(&self) -> u64 {
        self.duration_secs
    }

    /// Cancel this timer so it never fires.
    ///
    /// # Errors
    ///
    /// See [`WorkflowContext::cancel_timer`].
    pub fn cancel(&self) -> HarvestResult<()> {
        self.context.cancel_timer(&self.timer_id)
    }

    /// Reset (re-arm) this timer to a fresh duration measured from now.
    ///
    /// # Errors
    ///
    /// See [`WorkflowContext::reset_timer`].
    pub fn reset(&mut self, duration_secs: u64) -> HarvestResult<()> {
        self.duration_secs = duration_secs;
        self.context.reset_timer(&self.timer_id, duration_secs)
    }

    /// Suspend until this timer fires or is cancelled.
    ///
    /// # Errors
    ///
    /// See [`WorkflowContext::await_timer_fire`].
    pub async fn await_fire(&self) -> HarvestResult<TimerOutcome> {
        self.context
            .await_timer_fire(&self.timer_id, self.duration_secs)
            .await
    }
}

/// Reserved timer-id prefix for the child-workflow-timeout race (issue #779).
///
/// [`WorkflowContext::spawn_child_workflow_timeout`] derives its deadline
/// timer id as `{CHILD_TIMEOUT_TIMER_PREFIX}{seq}:{workflow_name}` from the
/// per-context `child_timeout_seq` counter. The worker's
/// `extract_child_timeout_race` extractor requires this exact prefix. So a
/// hand-rolled `futures::join!(spawn_child_workflow(..), timer(..))` batch,
/// with one plain child and one ordinary timer, is NOT taken for the
/// child-timeout primitive. That primitive's child-win teardown deletes the
/// deadline row.
///
/// Since issue #950, the generalized mixed path persists such a batch, and it
/// does not fail loud. That matches its semantics. A `join!` is a wait-**all**,
/// so the workflow awaits the ordinary timer too. There is no "child won,
/// deadline abandoned" case to tear down. The wait-**first** form is
/// `ctx.race().child_workflow(..).timer(..)`. Its timer branch carries the
/// distinct [`RACE_TIMER_PREFIX`] id, and that race's own `CancelRaceLosers`
/// tears it down. So the prefix check still matters. It stops an ordinary
/// timer from inheriting, by accident, the teardown of the child-timeout
/// primitive and its `Ok(None)` timeout semantics.
pub const CHILD_TIMEOUT_TIMER_PREFIX: &str = "__child_timeout:";

/// Reserved timer-id prefix for a [`RaceBuilder`] timer branch (issue #950).
///
/// A `ctx.race()` timer branch derives its durable timer id as
/// `{RACE_TIMER_PREFIX}{seq}:{index}`: the race's own sequence number plus the
/// branch's position in the builder chain. Both are deterministic. So every
/// replay derives the identical id, and the recorded `TimerStarted` always
/// matches. The worker's new-vs-existing row check then makes a re-park
/// idempotent. A re-park happens when the workflow wakes on a sibling branch
/// while this timer is still pending.
///
/// The reserved prefix keeps race timers out of the user timer-id namespace,
/// like [`CHILD_TIMEOUT_TIMER_PREFIX`] (#779) and the
/// `__signal_timeout:{seq}:{name}` convention of #476. It is DISTINCT from
/// both on purpose. So `extract_child_timeout_race` never takes a
/// `race().child_workflow(..).timer(..)` batch for the
/// `spawn_child_workflow_timeout` primitive. That batch takes the generalized
/// mixed path, where this race's own `CancelRaceLosers` tears down a losing
/// timer.
const RACE_TIMER_PREFIX: &str = "__race:";

/// The deterministic durable timer id for race `seq`'s branch `index`.
pub(super) fn race_timer_id(seq: u32, index: usize) -> String {
    format!("{RACE_TIMER_PREFIX}{seq}:{index}")
}

/// Saturating `Duration` → milliseconds conversion for error reporting
/// (a multi-year timeout would otherwise overflow `u64` millis on `as_millis`).
pub(super) fn duration_to_millis_saturating(d: std::time::Duration) -> u64 {
    u64::try_from(d.as_millis()).unwrap_or(u64::MAX)
}

/// Whole seconds from `now` until `deadline`, for `sleep_until`.
///
/// - A past-or-equal deadline clamps to `0` and never wraps into a multi-year
///   sleep. The durable timer then fires on the next poll.
/// - Any positive sub-second remainder rounds **up** to the next whole second,
///   to the nanosecond, like `wait_for_signal_timeout`. Harvest timers have
///   whole-second granularity, so the wait never resolves *before* the
///   deadline.
/// - A defensive fallback saturates to `u64::MAX` for a delta whose whole
///   seconds overflow `i64`→`u64`. No valid `Timestamp` pair can reach it,
///   because the jiff range caps the delta far below that. If it
///   is hit, the worker's `signed_duration_from_secs` gives a `Config` error
///   at persist, like an overflowing `ctx.timer` duration.
pub(super) fn remaining_secs_until(deadline: Timestamp, now: Timestamp) -> u64 {
    let delta = deadline.duration_since(now);
    if delta <= jiff::SignedDuration::ZERO {
        return 0;
    }
    let secs = delta.as_secs();
    let round_up = i64::from(delta.subsec_nanos() > 0);
    u64::try_from(secs.saturating_add(round_up)).unwrap_or(u64::MAX)
}
