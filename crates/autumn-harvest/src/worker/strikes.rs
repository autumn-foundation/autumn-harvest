//! Backoff and strike accounting for non-determinism, deadlocks and panics.

use super::retry_timing::retry_stream_seed;
use crate::error::{HarvestError, HarvestResult};
use crate::models::TaskQueueItem;
use std::time::Duration;

// ---------------------------------------------------------------------------
// Non-terminal replay-non-determinism block (issue #603)
// ---------------------------------------------------------------------------

/// Base delay before the first blocked re-dispatch (issue #603).
const ND_BLOCK_BACKOFF_BASE_SECS: u64 = 5;

/// Ceiling on the blocked re-dispatch delay (issue #603). Equal jitter puts the
/// delay at the cap in `[150s, 300s]` (issue #1792). A permanently diverging
/// history thus re-dispatches at most once per 150s, so a blocked cohort can
/// never hot-loop worker slots. Retries are otherwise unbounded. The block is
/// rate-limited, not attempt-capped, so a rollback at any later time still
/// resumes the execution. These are the Temporal workflow-task-retry semantics
/// (see `docs/runbooks/nondeterminism-block.md`).
const ND_BLOCK_BACKOFF_CAP_SECS: u64 = 300;

/// Capped exponential backoff for blocked re-dispatches: `5s * 2^count`,
/// capped at 300s (issue #603).
///
/// `block_count` is the execution's `nd_block_count` *before* this block is
/// recorded. The first block thus has a 5s ceiling. The seventh and later
/// blocks have the full 300s cap. [`nd_block_backoff_jittered`] picks the real
/// delay in `[ceiling/2, ceiling]`. Thin wrapper over the shared
/// [`crate::policy::compute_retry_delay`]. Its `attempt` is 1-based, so
/// `block_count` (0-based) maps to `block_count + 1`. Negative counts clamp to
/// attempt 1. The DB column cannot hold one, so that clamp is defensive.
pub(super) fn nd_block_backoff(block_count: i32) -> Duration {
    crate::policy::compute_retry_delay(
        Duration::from_secs(ND_BLOCK_BACKOFF_BASE_SECS),
        2.0,
        Duration::from_secs(ND_BLOCK_BACKOFF_CAP_SECS),
        count_to_attempt(block_count),
    )
}

/// Map a 0-based count to the 1-based `attempt` of `compute_retry_delay`.
///
/// A negative count maps to attempt 1.
pub(super) fn count_to_attempt(count: i32) -> u32 {
    u32::try_from(count.max(0))
        .unwrap_or(u32::MAX)
        .saturating_add(1)
}

/// [`nd_block_backoff`] with Equal jitter, in `[base/2, base]` (issue #1792).
///
/// When one bad deploy blocks many executions, they must not re-dispatch
/// together. The block loop has no attempt cap. Equal jitter keeps half the
/// backoff as a floor, so the loop cannot become a hot loop.
pub(super) fn nd_block_backoff_jittered(block_count: i32, task: &TaskQueueItem) -> Duration {
    crate::policy::equal_jitter(
        nd_block_backoff(block_count),
        retry_stream_seed(task),
        count_to_attempt(block_count),
    )
}

// ---------------------------------------------------------------------------
// Contained workflow handler-panic retry (issue #782)
// ---------------------------------------------------------------------------

/// Consecutive deadlocked workflow tasks per execution (issue #1797).
///
/// The count sets the retry backoff only. A retry often runs on another
/// worker, so this worker may never see the outcome that would clear an
/// entry. An entry older than [`DEADLOCK_STRIKE_TTL`] therefore counts as
/// reset, and [`Self::record`] prunes such entries.
#[derive(Debug, Default)]
pub(super) struct DeadlockStrikes(
    std::sync::Mutex<std::collections::HashMap<uuid::Uuid, (u32, std::time::Instant)>>,
);

/// Age after which a deadlock strike no longer counts: twice the backoff cap.
pub(super) const DEADLOCK_STRIKE_TTL: Duration =
    Duration::from_secs(2 * DEADLOCK_RETRY_BACKOFF_CAP_SECS);

impl DeadlockStrikes {
    /// Count one more deadlock for `exec_id` and return the new count.
    pub(super) fn record(&self, exec_id: uuid::Uuid) -> u32 {
        self.record_at(exec_id, std::time::Instant::now())
    }

    /// [`Self::record`] at a given instant, so that tests can age entries.
    pub(super) fn record_at(&self, exec_id: uuid::Uuid, now: std::time::Instant) -> u32 {
        let mut map = self
            .0
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        map.retain(|_, (_, seen)| now.duration_since(*seen) < DEADLOCK_STRIKE_TTL);
        let entry = map.entry(exec_id).or_insert((0, now));
        entry.0 = entry.0.saturating_add(1);
        entry.1 = now;
        let count = entry.0;
        drop(map);
        count
    }

    /// Forget the strikes of `exec_id`.
    pub(super) fn clear(&self, exec_id: uuid::Uuid) {
        self.0
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .remove(&exec_id);
    }
}

/// Base delay before a deadlocked workflow task runs again (issue #1797).
const DEADLOCK_RETRY_BACKOFF_BASE_SECS: u64 = 5;

/// Ceiling on the deadlock retry delay (issue #1797).
///
/// Retries never stop, because a deadlock never fails the run. Each attempt
/// holds a slot for up to [`crate::executor::DEADLOCK_TIMEOUT`]. The cap
/// keeps a workflow that always deadlocks from crowding out healthy work.
const DEADLOCK_RETRY_BACKOFF_CAP_SECS: u64 = 300;

/// Capped exponential backoff for a deadlock retry: `5s * 2^(n-1)`, capped at
/// 300 s (issue #1797). `strikes` is 1-based and counts this deadlock.
pub(super) fn deadlock_retry_backoff(strikes: u32) -> Duration {
    crate::policy::compute_retry_delay(
        Duration::from_secs(DEADLOCK_RETRY_BACKOFF_BASE_SECS),
        2.0,
        Duration::from_secs(DEADLOCK_RETRY_BACKOFF_CAP_SECS),
        strikes.max(1),
    )
}

/// Base delay before the first panic re-dispatch (issue #782). Equal jitter
/// keeps a floor of half this base (issue #1792). The floor (>0) prevents a
/// fast, deterministic panic from hot-looping worker slots while the operator
/// hotfixes-and-redeploys.
const PANIC_RETRY_BACKOFF_BASE_SECS: u64 = 1;

/// Ceiling on the panic re-dispatch delay (issue #782). The panic budget is
/// small (default 3), so this cap is only reached with a deliberately-raised
/// `workflow_panic_max_attempts`.
const PANIC_RETRY_BACKOFF_CAP_SECS: u64 = 30;

/// Capped exponential backoff for a workflow panic re-dispatch: `1s * 2^(n-1)`,
/// capped at 30s (issue #782).
///
/// `strikes` is the panic-strike count **after** this cycle's increment (1-based),
/// so the first re-dispatch (`strikes == 1`) has the base delay as its ceiling.
/// [`panic_retry_backoff_jittered`] picks the real delay. Thin wrapper
/// over the shared [`crate::policy::compute_retry_delay`] (`attempt` is 1-based
/// there), so `strikes` maps directly to `attempt`; a `0` is clamped to `1`.
pub(super) fn panic_retry_backoff(strikes: u32) -> Duration {
    crate::policy::compute_retry_delay(
        Duration::from_secs(PANIC_RETRY_BACKOFF_BASE_SECS),
        2.0,
        Duration::from_secs(PANIC_RETRY_BACKOFF_CAP_SECS),
        strikes.max(1),
    )
}

/// [`panic_retry_backoff`] with Equal jitter, in `[base/2, base]` (issue #1792).
///
/// Half the backoff is a floor. The floor stops a fast, deterministic panic
/// from causing a hot loop.
pub(super) fn panic_retry_backoff_jittered(strikes: u32, task: &TaskQueueItem) -> Duration {
    crate::policy::equal_jitter(
        panic_retry_backoff(strikes),
        retry_stream_seed(task),
        strikes.max(1),
    )
}

/// Whether a contained workflow panic should be re-dispatched or failed
/// terminally (issue #782). Pure decision, mirroring the poison-pill
/// `quarantine_decision` shape.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum PanicRetryDecision {
    /// Re-dispatch the workflow task with backoff (non-terminal).
    Requeue,
    /// Fail the run terminally with a typed `HandlerPanic` error.
    Terminal,
}

/// Decide retry-vs-terminal for a contained workflow panic given the
/// **post-increment** strike count and the configured budget (issue #782).
///
/// - `max == 0` disables panic-retry entirely: the first panic is terminal.
/// - Otherwise a strike **below** the budget re-dispatches; reaching the budget
///   (`strikes >= max`) fails terminally. With the default `max == 3`, panics
///   1 and 2 re-dispatch and panic 3 is terminal. So there are exactly `max`
///   panic *entries* in total, of which `max - 1` are re-dispatches.
pub(super) const fn panic_retry_decision(
    strikes_after_increment: u32,
    max: u32,
) -> PanicRetryDecision {
    if max == 0 || strikes_after_increment >= max {
        PanicRetryDecision::Terminal
    } else {
        PanicRetryDecision::Requeue
    }
}

/// Increment (and return) the consecutive-panic strike count for `exec_id`
/// (issue #782). The mutex guard is scoped to this function so it is never held
/// across an `.await` or a DB call in the caller.
pub(super) fn increment_panic_strike(
    strikes: &std::sync::Mutex<std::collections::HashMap<uuid::Uuid, u32>>,
    exec_id: uuid::Uuid,
) -> u32 {
    let mut guard = strikes
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    let count = guard.entry(exec_id).or_insert(0);
    *count = count.saturating_add(1);
    let result = *count;
    // Explicit early drop mirrors the sibling `workflow_task_timeout_strikes`
    // pattern and satisfies clippy::significant_drop_tightening (the guard must
    // outlive the `entry`/increment borrow, so it cannot be inlined).
    drop(guard);
    result
}

/// Clear the consecutive-panic strike entry for `exec_id` (issue #782), so a
/// non-panic cycle resets the count and the map does not grow unbounded. The
/// guard is scoped to this function.
pub(super) fn clear_panic_strike(
    strikes: &std::sync::Mutex<std::collections::HashMap<uuid::Uuid, u32>>,
    exec_id: uuid::Uuid,
) {
    strikes
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
        .remove(&exec_id);
}

/// Would a failure carrying `error` clear the issue #782 consecutive-panic
/// strike for its execution?
///
/// `true` for an ordinary error, which terminally fails the execution: the entry
/// must go or the map leaks one `u32` per such execution.
///
/// `false` for a **pre-/mid-handler** capability miss (issue #804), which is
/// *non-terminal*. `fail_execution_on_error` passes it through un-failed, so the
/// dispatch path can release the task for a capable peer. Clearing there would
/// let a worker that alternates between panicking on the body and missing an
/// unregistered local activity reset `workflow_panic_max_attempts` forever.
/// The phase rule is owned by
/// [`CapabilityMissPhase::clears_panic_strike`], so this predicate never
/// re-derives it.
pub(super) const fn failure_clears_panic_strike(error: &HarvestError) -> bool {
    match error.capability_miss_phase() {
        Some(phase) => phase.clears_panic_strike(),
        None => true,
    }
}

/// Apply [`failure_clears_panic_strike`] to `result`, mutating the strike map.
///
/// Extracted from `fail_workflow_execution_clearing_strikes` so both the
/// decision *and* its effect on the map are unit-testable without a database
/// connection.
pub(super) fn apply_panic_strike_clear_for_failure<T>(
    strikes: &std::sync::Mutex<std::collections::HashMap<uuid::Uuid, u32>>,
    exec_id: uuid::Uuid,
    result: &HarvestResult<T>,
) {
    if let Err(error) = result
        && failure_clears_panic_strike(error)
    {
        clear_panic_strike(strikes, exec_id);
    }
}

/// Clear the issue #782 panic strike when a capability miss **escalated**
/// (issue #804).
///
/// [`failure_clears_panic_strike`] deliberately preserves the strike for a
/// pre-/mid-handler miss, because that miss normally *releases* the task and the
/// execution keeps running. Escalation is the other outcome: it
/// routes through `fail_task_and_execution`, so the execution is terminally
/// failed and no later cycle for it exists. Preserving the entry there leaks one
/// map slot per such execution for the worker's lifetime. The ordinary-error
/// arm of `apply_panic_strike_clear_for_failure` exists to prevent the same
/// leak.
///
/// **The discriminator is the re-raised typed error**, and that is load-bearing.
/// `escalate_capability_miss` re-raises `HandlerNotRegistered` only *after*
/// `fail_task_and_execution` returned `Ok`. The release arm never returns that
/// variant at all. So this shape means "escalated **and** the terminal write
/// landed", and nothing else. A failed terminal write propagates as its
/// own error variant, leaves the row stranded `RUNNING`, and keeps the strike.
/// That row is re-claimed and re-driven later, which is exactly the case the
/// release-time strike preservation is for.
///
/// `workflow_exec_id` is `None` only for a task with no owning execution, which
/// has no key in this map.
pub(super) fn clear_panic_strike_on_capability_miss_escalation<T>(
    strikes: &std::sync::Mutex<std::collections::HashMap<uuid::Uuid, u32>>,
    workflow_exec_id: Option<uuid::Uuid>,
    outcome: &HarvestResult<T>,
) {
    if let Some(exec_id) = workflow_exec_id
        && outcome
            .as_ref()
            .err()
            .is_some_and(|error| error.handler_not_registered().is_some())
    {
        clear_panic_strike(strikes, exec_id);
    }
}

/// Encode a contained **activity** handler-panic message as the typed
/// `harvest_activity_failure_v1` envelope carrying the engine-reserved
/// [`ERROR_TYPE_HANDLER_PANIC`](crate::failure::ERROR_TYPE_HANDLER_PANIC)
/// class (issue #782).
///
/// The failure is **retryable**. A caught activity panic follows the same path
/// as `Err(String)` and honours the activity's retry policy. So it flows
/// through the existing `Err` branch of `handle_activity_result`. On
/// exhaustion, it dead-letters as ordinary retry-exhaustion, not a poison-pill.
pub(super) fn handler_panic_activity_envelope(message: String) -> String {
    use crate::failure::{ERROR_TYPE_HANDLER_PANIC, IntoActivityErrorString as _};
    crate::failure::ActivityFailure::retryable(ERROR_TYPE_HANDLER_PANIC, message)
        .into_error_payload()
}
