//! Pure deadline helpers of an activity attempt (issue #783).

use jiff::Timestamp;

// ---------------------------------------------------------------------------
// Activity run metadata: pure deadline helpers (issue #783)
// ---------------------------------------------------------------------------

/// The absolute instant at which the engine will kill the current activity
/// attempt, or `None` when the attempt is genuinely unbounded (issue #783).
///
/// This is the **earlier** of the two *static* clocks that can terminate a
/// `RUNNING` activity row:
///
/// * the per-attempt `start_to_close` budget — `started_at + start_to_close`,
///   byte-for-byte the predicate `timeout::start_to_close_timeout_query`
///   enforces; and
/// * the cross-retry `schedule_to_close_at` wall-clock deadline (issue #378),
///   whose scanner (`timeout::schedule_to_close_timeout_query`) matches
///   `state IN ('RUNNING', 'PENDING')` and therefore kills an in-flight
///   attempt too.
///
/// Both inputs NULL-propagate exactly as the SQL of the scanners does. A row
/// with no `started_at` (or no `start_to_close`) never times out on
/// start-to-close, so that clock contributes no deadline. This must
/// **never** fall back to `scheduled_at`. The schedule-to-start *metric* does
/// that. Here it would report a deadline that the enforcer does not honour.
///
/// Over-reporting is the destructive direction. An activity that believes it
/// has more budget keeps working and is killed mid-flight. It loses
/// everything since its last checkpoint. Under-reporting costs only one
/// avoidable retry.
///
/// # The heartbeat clock is deliberately excluded
///
/// A third scanner predicate also matches `state = 'RUNNING'`:
/// `COALESCE(last_heartbeat_at, started_at) + heartbeat_timeout < NOW()`. It is
/// **not** folded in here, for two reasons:
///
/// * it is *dynamic*. Every flushed `ctx.heartbeat(..)` pushes it forward, so
///   no single instant exists to freeze at claim time. Consider folding in
///   the worst case (`started_at + heartbeat_timeout`). A *correctly
///   heartbeating* activity with a short `heartbeat_timeout` would then
///   believe it is permanently out of budget. An `is_expiring_within` guard
///   would yield on every attempt, and the activity would never progress.
///   That failure is strictly worse than the one it would prevent; and
/// * "heartbeat-timeout remaining time" is explicitly out of scope for issue
///   #783.
///
/// The practical consequence: with `heartbeat_timeout < start_to_close`, the
/// heartbeat scanner can kill an activity *before*
/// [`ActivityContext::deadline`]. So it must actually heartbeat, not rely on
/// [`ActivityContext::is_expiring_within`] alone.
/// [`ActivityContext::heartbeat_timeout`] exposes the configured value for an
/// author who wants to compute that clock themselves.
///
/// The only non-test caller is the `db`-gated worker dispatch path, so the
/// no-`db` build sees it as dead code (same treatment as
/// [`ActivityContext::new_local_activity`]).
#[cfg_attr(not(feature = "db"), allow(dead_code))]
pub fn attempt_deadline(
    started_at: Option<Timestamp>,
    start_to_close: Option<jiff::SignedDuration>,
    schedule_to_close_at: Option<Timestamp>,
) -> Option<Timestamp> {
    let per_attempt = started_at
        .zip(start_to_close)
        .and_then(|(started, budget)| started.checked_add(budget).ok());
    match (per_attempt, schedule_to_close_at) {
        (Some(a), Some(b)) => Some(a.min(b)),
        (Some(only), None) | (None, Some(only)) => Some(only),
        (None, None) => None,
    }
}

/// Time left before `deadline` as of `now`, **saturating at zero** (issue
/// #783). `None` when the attempt is unbounded.
///
/// The conversion to `std::time::Duration` fails only for a negative
/// duration. A positive one cannot overflow `u64` seconds within the range
/// of `jiff`. So
/// `unwrap_or(ZERO)` saturates an elapsed deadline, as AC2 requires. It never
/// mis-reports a far-future deadline as zero.
pub(super) fn time_remaining_from(
    deadline: Option<Timestamp>,
    now: Timestamp,
) -> Option<std::time::Duration> {
    let deadline = deadline?;
    Some(std::time::Duration::try_from(deadline - now).unwrap_or(std::time::Duration::ZERO))
}

/// Whether an activity should stop and checkpoint: `true` iff the attempt has a
/// known deadline **and** strictly less than `reserve` remains (issue #783).
///
/// An unbounded attempt returns `false`. That case is the whole reason this
/// helper exists. `Option`'s `Ord` orders `None` **before** `Some(_)`. So the
/// natural-looking `ctx.time_remaining() < Some(reserve)` is `true` for an
/// unbounded activity. It spins in a bail-checkpoint-retry loop that never
/// makes progress.
pub(super) fn should_checkpoint(
    remaining: Option<std::time::Duration>,
    reserve: std::time::Duration,
) -> bool {
    remaining.is_some_and(|left| left < reserve)
}

#[cfg(test)]
mod activity_deadline_helper_tests {
    use super::{attempt_deadline, should_checkpoint, time_remaining_from};
    use jiff::{SignedDuration, Timestamp};
    use std::time::Duration;

    fn at(secs: i64) -> jiff::Timestamp {
        Timestamp::new(1_700_000_000 + secs, 0).expect("valid timestamp")
    }

    #[test]
    fn attempt_deadline_is_started_at_plus_start_to_close() {
        assert_eq!(
            attempt_deadline(Some(at(0)), Some(SignedDuration::from_secs(30)), None),
            Some(at(30))
        );
    }

    /// TRAP 1: the scanner's SQL NULL-propagates, so a row with no `started_at`
    /// is never start-to-close-timed-out. Falling back to `scheduled_at` (as
    /// the schedule-to-start *metric* does) would disagree with the enforcer.
    #[test]
    fn attempt_deadline_is_none_without_started_at() {
        assert_eq!(
            attempt_deadline(None, Some(SignedDuration::from_secs(30)), None),
            None
        );
    }

    #[test]
    fn attempt_deadline_is_none_without_start_to_close() {
        assert_eq!(attempt_deadline(Some(at(0)), None, None), None);
    }

    #[test]
    fn attempt_deadline_is_none_when_both_absent() {
        assert_eq!(attempt_deadline(None, None, None), None);
    }

    /// `schedule_to_close_at` (issue #378) also kills a RUNNING activity, so
    /// the reported deadline must be the EARLIER of the two clocks. Reporting
    /// only `start_to_close` would over-report remaining time — the
    /// destructive direction (the activity keeps working and is killed).
    #[test]
    fn attempt_deadline_takes_the_earlier_of_start_to_close_and_schedule_to_close() {
        // schedule_to_close is earlier -> it wins.
        assert_eq!(
            attempt_deadline(
                Some(at(0)),
                Some(SignedDuration::from_secs(300)),
                Some(at(60))
            ),
            Some(at(60))
        );
        // start_to_close is earlier -> it wins.
        assert_eq!(
            attempt_deadline(
                Some(at(0)),
                Some(SignedDuration::from_secs(30)),
                Some(at(600))
            ),
            Some(at(30))
        );
    }

    /// A cross-retry deadline binds even when this attempt has no
    /// `start_to_close` of its own.
    #[test]
    fn attempt_deadline_uses_schedule_to_close_alone() {
        assert_eq!(
            attempt_deadline(Some(at(0)), None, Some(at(90))),
            Some(at(90))
        );
        assert_eq!(attempt_deadline(None, None, Some(at(90))), Some(at(90)));
    }

    #[test]
    fn attempt_deadline_overflow_saturates_to_none() {
        assert_eq!(
            attempt_deadline(
                Some(jiff::Timestamp::MAX),
                Some(SignedDuration::from_secs(1)),
                None
            ),
            None
        );
    }

    #[test]
    fn time_remaining_from_is_none_when_unbounded() {
        assert_eq!(time_remaining_from(None, at(0)), None);
    }

    #[test]
    fn time_remaining_from_reports_the_gap() {
        assert_eq!(
            time_remaining_from(Some(at(30)), at(10)),
            Some(Duration::from_secs(20))
        );
    }

    /// AC2: `time_remaining()` is never negative.
    #[test]
    fn time_remaining_from_saturates_at_zero_past_the_deadline() {
        assert_eq!(
            time_remaining_from(Some(at(10)), at(600)),
            Some(Duration::ZERO)
        );
        assert_eq!(
            time_remaining_from(Some(at(10)), at(10)),
            Some(Duration::ZERO)
        );
    }

    /// Misuse guard: `Option: Ord` makes `None < Some(_)`, so a naive
    /// `ctx.time_remaining() < Some(reserve)` is TRUE for an unbounded
    /// activity — an infinite bail loop. `should_checkpoint` returns `false`.
    #[test]
    fn should_checkpoint_is_false_when_unbounded() {
        assert!(!should_checkpoint(None, Duration::from_secs(5)));
        // Demonstrate the trap the helper exists to avoid.
        assert!(None::<Duration> < Some(Duration::from_secs(5)));
    }

    #[test]
    fn should_checkpoint_is_true_below_the_reserve() {
        assert!(should_checkpoint(
            Some(Duration::from_secs(1)),
            Duration::from_secs(5)
        ));
        assert!(should_checkpoint(
            Some(Duration::ZERO),
            Duration::from_secs(5)
        ));
    }

    #[test]
    fn should_checkpoint_boundary_is_strict() {
        // Exactly at the reserve is NOT yet expiring.
        assert!(!should_checkpoint(
            Some(Duration::from_secs(5)),
            Duration::from_secs(5)
        ));
        assert!(!should_checkpoint(
            Some(Duration::from_secs(6)),
            Duration::from_secs(5)
        ));
    }
}
