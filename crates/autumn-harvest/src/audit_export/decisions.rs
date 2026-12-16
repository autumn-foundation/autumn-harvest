//! Pure retry and cursor decisions.

use super::sink::SinkAttempt;
use jiff::Timestamp;

/// Capped exponential backoff for a failing sink.
///
/// Not [`crate::policy::RetryPolicy`]: that type has a `max_attempts` ceiling
/// that eventually gives up and dead-letters. That must never happen to an
/// audit record. Only the backoff math is shared (via
/// [`crate::policy::compute_retry_delay`]), so the two cannot drift.
#[derive(Debug, Clone, PartialEq)]
pub struct ExportBackoff {
    /// Delay after the first failure.
    pub initial_interval: std::time::Duration,
    /// Multiplier applied per consecutive failure.
    pub backoff_coefficient: f64,
    /// Hard ceiling on the delay, so a long sink outage still retries on a
    /// predictable cadence (and recovers promptly when the sink returns).
    pub max_interval: std::time::Duration,
}

impl Default for ExportBackoff {
    /// 1s -> 2s -> 4s ... capped at 60s.
    ///
    /// The cap bounds recovery time after an outage. The success metric asks
    /// for zero gaps after a 10-minute sink outage. A 60-second ceiling adds
    /// at most one minute of lag once the sink returns.
    fn default() -> Self {
        Self {
            initial_interval: std::time::Duration::from_secs(1),
            backoff_coefficient: 2.0,
            max_interval: std::time::Duration::from_secs(60),
        }
    }
}

/// What the scanner should write after one delivery attempt.
///
/// Note the absence of a dead-letter arm — see the module docs.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ExportOutcome {
    /// 2xx — advance the shard's cursor to `through_seq` and clear the error
    /// state.
    Advance { through_seq: i64, status: u16 },
    /// Anything else — **hold the cursor exactly where it is** and retry at
    /// `next_attempt_at`.
    Backoff {
        next_attempt_at: Timestamp,
        last_status: Option<u16>,
        last_error: Option<String>,
        consecutive_failures: i32,
    },
}

/// Decide what to write after one delivery attempt.
///
/// Pure, so a unit test pins the "never advance past a failure" invariant
/// (AC2). It needs no database and no broken sink.
///
/// `consecutive_failures` is the count *before* this attempt; the returned
/// [`ExportOutcome::Backoff`] carries the incremented value (saturating).
#[must_use]
pub fn classify_export_outcome(
    attempt: &SinkAttempt,
    through_seq: i64,
    consecutive_failures: i32,
    backoff: &ExportBackoff,
    now: Timestamp,
) -> ExportOutcome {
    if let Some(status) = attempt.status
        && attempt.is_success()
    {
        return ExportOutcome::Advance {
            through_seq,
            status,
        };
    }

    // `compute_retry_delay` treats `attempt` as 1-based and exponentiates on
    // `attempt - 1`, so the first failure (0 prior failures) must map to 1.
    let failures = consecutive_failures.saturating_add(1);
    let delay = crate::policy::compute_retry_delay(
        backoff.initial_interval,
        backoff.backoff_coefficient,
        backoff.max_interval,
        u32::try_from(failures).unwrap_or(u32::MAX),
    );
    let delay = jiff::SignedDuration::try_from(delay).unwrap_or_else(|_| {
        jiff::SignedDuration::try_from(backoff.max_interval)
            .unwrap_or_else(|_| jiff::SignedDuration::from_secs(60))
    });
    // A delay past the jiff range saturates and does not panic.
    let next_attempt_at = now.checked_add(delay).unwrap_or(Timestamp::MAX);

    ExportOutcome::Backoff {
        next_attempt_at,
        last_status: attempt.status,
        last_error: attempt.transport_error.clone(),
        consecutive_failures: failures,
    }
}

/// Result of resolving an operator's redrive request against the live
/// cursor.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RewindOutcome {
    /// The cursor moves backwards from `from` to `to`; every record with
    /// `seq > to` re-exports.
    ///
    /// Not every record in `(to, from]` is guaranteed to still exist. Retention
    /// can purge part of that window first — see
    /// [`count_redrive_recoverable`](super::count_redrive_recoverable) (issue #1267).
    Rewound { from: i64, to: i64 },
    /// Nothing to do — the request did not move the cursor backwards.
    NoOp { cursor: i64, requested: i64 },
    /// No cursor exists for this shard: audit export has never run here, so
    /// there is nothing to rewind. Returned only by the database-backed
    /// [`rewind_cursor`](super::rewind_cursor); [`resolve_rewind`] is pure over an existing cursor.
    NotConfigured,
}

/// Resolve a redrive request. **A cursor may only ever move backwards.**
///
/// Moving it forward would mark records delivered that never were. That is
/// the exact gap this feature exists to make impossible. So a forward request
/// is refused outright, not clamped and applied. The caller reports the
/// refusal to the operator instead of silently doing nothing useful.
///
/// A negative request is clamped to `0` (re-export everything still
/// retained), not rejected. `0` is its only sane reading. A negative cursor
/// would violate the table's `CHECK (last_acked_seq >= 0)`.
#[must_use]
pub const fn resolve_rewind(current_acked: i64, requested: i64) -> RewindOutcome {
    let target = if requested < 0 { 0 } else { requested };
    if target >= current_acked {
        return RewindOutcome::NoOp {
            cursor: current_acked,
            requested,
        };
    }
    RewindOutcome::Rewound {
        from: current_acked,
        to: target,
    }
}
