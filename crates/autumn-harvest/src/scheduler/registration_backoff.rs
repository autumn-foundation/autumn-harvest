//! The registration advisory lock and the per-schedule registration backoff.

use std::collections::HashMap;
use std::sync::Mutex;
use std::time::Duration;

use jiff::Timestamp;

/// Delay applied after a schedule's first failed registration (issue #1157).
pub(super) const REGISTRATION_BACKOFF_BASE: Duration = Duration::from_secs(2);

/// Ceiling on the per-schedule registration backoff (issue #1157).
///
/// A schedule that cannot converge is retried at most this often instead of
/// re-issuing the identical failing write on every 1 Hz tick. Kept modest so an
/// operator repair is picked up promptly; a success clears the penalty outright.
pub(super) const REGISTRATION_BACKOFF_CAP: Duration = Duration::from_secs(300);

/// The advisory-lock key guarding a schedule-registration pass (issue #1157).
///
/// Advisory locks are database-scoped and each shard is its own database, so a
/// single constant naturally yields one reconciler per shard per fleet.
pub const REGISTRATION_LOCK_KEY: &str = "harvest:schedule_registration:v1";

/// The statement taking the registration advisory lock.
///
/// Exposed so a test can hold the lock from a peer connection and observe the
/// pass skip. Uses the **one-argument** `hashtext` form: the two-argument
/// keyspace is reserved to `queue_pause` by a guard test in that module.
#[must_use]
pub const fn registration_lock_stmt() -> &'static str {
    "SELECT pg_try_advisory_xact_lock(hashtext($1)::int8) AS acquired"
}

/// Delay before a schedule that has failed registration `failures` times in a
/// row is retried. Capped exponential; `0` failures means "no penalty".
pub(super) fn registration_backoff_delay(failures: u32) -> Duration {
    if failures == 0 {
        return Duration::ZERO;
    }
    // 2^(failures-1), saturating well before the shift would overflow.
    let shift = failures.saturating_sub(1).min(32);
    let multiplier = 1_u64.checked_shl(shift).unwrap_or(u64::MAX);
    REGISTRATION_BACKOFF_BASE
        .saturating_mul(u32::try_from(multiplier).unwrap_or(u32::MAX))
        .min(REGISTRATION_BACKOFF_CAP)
}

#[derive(Debug, Clone, Copy)]
struct RegistrationBackoffEntry {
    failures: u32,
    retry_at: Timestamp,
}

/// Per-schedule registration backoff (issue #1157, defect 2).
///
/// The reconciler used to re-issue an identical failing write once per second
/// forever, with no memory of the previous failure. This holds, per schedule
/// key, the count of consecutive registration failures and the next attempt
/// time. An unconvergeable schedule quiesces to one attempt per
/// [`REGISTRATION_BACKOFF_CAP`] instead of 3600/hour. Every other schedule
/// keeps reconciling at full rate.
///
/// Owned by [`SchedulerRuntime`] so the state spans ticks. One-shot callers of
/// [`tick_once_sharded`] get a fresh instance, which is behaviourally identical
/// to the pre-#1157 "always attempt" path.
///
/// # Contract
///
/// Two properties operators need, neither of which this type provides:
///
/// - **Not durable.** The state is an in-process map. A restart or redeploy
///   resets every penalty, so a permanently-broken schedule resumes at full
///   1 Hz until it fails enough times again. Backoff bounds a *running*
///   process's write volume; it is not a persistent circuit breaker.
/// - **Per-process, not fleet-wide.** N scheduler replicas each keep their own
///   registry, so the fleet-wide *attempt* rate for a broken schedule is
///   N/[`REGISTRATION_BACKOFF_CAP`]. (The registration advisory lock bounds
///   concurrent *writes*, not attempts — `should_attempt` is consulted before
///   the lock is ever taken.)
///
/// Not part of the stable public API: exposed only so a test in another crate
/// can own a registry across ticks, mirroring the `claim_and_fire_workflow_schedule`
/// seam.
#[doc(hidden)]
#[derive(Debug, Default)]
pub struct ScheduleRegistrationBackoff {
    entries: Mutex<HashMap<String, RegistrationBackoffEntry>>,
}

impl ScheduleRegistrationBackoff {
    /// A backoff registry with no recorded failures.
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    fn lock(&self) -> std::sync::MutexGuard<'_, HashMap<String, RegistrationBackoffEntry>> {
        self.entries
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
    }

    /// Whether `key` may be attempted at `now`.
    #[must_use]
    pub fn should_attempt(&self, key: &str, now: Timestamp) -> bool {
        self.lock()
            .get(key)
            .is_none_or(|entry| now >= entry.retry_at)
    }

    /// Record a failed registration for `key`, escalating its delay.
    pub fn record_failure(&self, key: &str, now: Timestamp) {
        let mut entries = self.lock();
        let entry = entries
            .entry(key.to_string())
            .or_insert(RegistrationBackoffEntry {
                failures: 0,
                retry_at: now,
            });
        entry.failures = entry.failures.saturating_add(1);
        let delay = jiff::SignedDuration::try_from(registration_backoff_delay(entry.failures))
            .unwrap_or_else(|_| jiff::SignedDuration::from_secs(300));
        entry.retry_at = now.checked_add(delay).unwrap_or(jiff::Timestamp::MAX);
        drop(entries);
    }

    /// Clear any penalty on `key` — the schedule converged.
    pub fn record_success(&self, key: &str) {
        self.lock().remove(key);
    }

    /// Number of consecutive failures recorded for `key`.
    #[must_use]
    pub fn failure_count(&self, key: &str) -> u32 {
        self.lock().get(key).map_or(0, |entry| entry.failures)
    }
}
