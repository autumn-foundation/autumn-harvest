//! The pure pacing rules of a token bucket (issue #945).
//!
//! The module needs no database, so each backend applies the same rules.
//! Postgres renders the accrual in SQL with `queue::token_accrual_expr`.
//! The SQLite backend calls [`BucketPacing::available`]. Both split the
//! accrual at the end of an operator override.

use jiff::Timestamp;

/// The resolved effective rate-limit parameters for one bucket at a point in
/// time (issue #945).
///
/// The *pure* (no-DB) counterpart to `queue::effective_available_tokens_expr`,
/// used by the override-management HTTP handlers to report `override_active`
/// and the effective values without a second query round-trip.
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct EffectiveRateLimit {
    /// The refill rate actually in effect: the override's, if active, else
    /// the declared baseline.
    pub refill_rate: f64,
    /// The burst actually in effect: the override's, if active, else the
    /// declared baseline.
    pub burst: f64,
    /// Whether a TTL'd override is currently in effect (`override_expires_at`
    /// is set and strictly after `now`). An override expiring at exactly
    /// `now` is NOT active -- matches the SQL `> NOW()` boundary rendered by
    /// `queue::effective_refill_rate_expr`/`queue::effective_burst_expr`.
    pub override_active: bool,
}

/// Resolve the effective refill rate/burst for a bucket, mirroring the SQL
/// `COALESCE(CASE WHEN override_expires_at > NOW() THEN override_x ELSE NULL
/// END, x)` formula in pure Rust (issue #945).
///
/// Each field falls back to the baseline independently. An override of only
/// `refill_rate` or only `burst` leaves the other at its baseline.
#[must_use]
pub fn resolve_effective_rate_limit(
    refill_rate: f64,
    burst: f64,
    override_refill_rate: Option<f64>,
    override_burst: Option<f64>,
    override_expires_at: Option<Timestamp>,
    now: Timestamp,
) -> EffectiveRateLimit {
    let override_active = override_expires_at.is_some_and(|expires| expires > now);
    EffectiveRateLimit {
        refill_rate: if override_active {
            override_refill_rate.unwrap_or(refill_rate)
        } else {
            refill_rate
        },
        burst: if override_active {
            override_burst.unwrap_or(burst)
        } else {
            burst
        },
        override_active,
    }
}

/// Detects cross-shard pacing disagreement in resolved
/// [`EffectiveRateLimit`] snapshots for one key (issue #945).
///
/// `true` when shards disagree on whether an override is active. Also `true`
/// when every reachable shard agrees "active" but the resolved
/// `refill_rate`/`burst` differ.
///
/// The raw `override_refill_rate`/`override_burst` columns are not enough.
/// A partial fan-out of `POST /admin/rate-limits/{key}` (issue #332) can
/// leave shards with diverged baselines. Two shards with identical override
/// columns then enforce different pacing when an omitted override field
/// falls back to the diverged baseline of each shard. The resolved [`EffectiveRateLimit`] is the
/// value each shard enforces, so comparing it closes that gap by construction.
#[must_use]
pub fn pacing_shards_disagree(effective: &[EffectiveRateLimit]) -> bool {
    let any_active = effective.iter().any(|e| e.override_active);
    let any_inactive = effective.iter().any(|e| !e.override_active);
    if any_active && any_inactive {
        return true;
    }
    let active: Vec<&EffectiveRateLimit> = effective.iter().filter(|e| e.override_active).collect();
    // Exact f64 comparison. Both sides are copies of persisted DB values with
    // no arithmetic, so no imprecision exists. An epsilon would hide drift,
    // and an operator wants every divergence flagged.
    #[allow(clippy::float_cmp)]
    let disagrees = |a: &EffectiveRateLimit, b: &EffectiveRateLimit| {
        a.refill_rate != b.refill_rate || a.burst != b.burst
    };
    active
        .split_first()
        .is_some_and(|(first, rest)| rest.iter().any(|e| disagrees(first, e)))
}

/// The stored pacing of one bucket: its declared rate and burst, and an
/// operator override.
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct BucketPacing {
    /// The declared refill rate, in tokens per second.
    pub refill_rate: f64,
    /// The declared burst.
    pub burst: f64,
    /// The refill rate of the override, if one was set.
    pub override_refill_rate: Option<f64>,
    /// The burst of the override, if one was set.
    pub override_burst: Option<f64>,
    /// The end of the override. `None` when there is none.
    pub override_expires_at: Option<Timestamp>,
}

impl BucketPacing {
    /// The rate and burst in effect at `now`.
    #[must_use]
    pub fn effective(&self, now: Timestamp) -> EffectiveRateLimit {
        resolve_effective_rate_limit(
            self.refill_rate,
            self.burst,
            self.override_refill_rate,
            self.override_burst,
            self.override_expires_at,
            now,
        )
    }

    /// The tokens that the bucket accrues from `last_refilled_at` to `now`.
    ///
    /// It is the pure form of the Postgres `queue::token_accrual_expr`.
    /// Segment 1 runs at the override rate up to the earlier of `now` and the
    /// end of the override. Segment 2 runs at the declared rate after that
    /// boundary. With no override, the boundary is `last_refilled_at`, so
    /// segment 1 is empty.
    #[must_use]
    pub fn accrued(&self, last_refilled_at: Timestamp, now: Timestamp) -> f64 {
        let boundary = self.override_expires_at.unwrap_or(last_refilled_at);
        let first_end = boundary.min(now);
        let second_start = boundary.max(last_refilled_at);
        let first = seconds_between(last_refilled_at, first_end)
            * self.override_refill_rate.unwrap_or(self.refill_rate);
        let second = seconds_between(second_start, now) * self.refill_rate;
        first + second
    }

    /// The balance at `now` of a bucket that held `tokens` at
    /// `last_refilled_at`. The effective burst at `now` caps it.
    ///
    /// It is the pure form of the Postgres
    /// `queue::effective_available_tokens_expr`.
    #[must_use]
    pub fn available(&self, tokens: f64, last_refilled_at: Timestamp, now: Timestamp) -> f64 {
        self.effective(now)
            .burst
            .min(tokens + self.accrued(last_refilled_at, now))
    }
}

/// The seconds from `from` to `to`, or 0 when `to` is not later.
fn seconds_between(from: Timestamp, to: Timestamp) -> f64 {
    #[allow(clippy::cast_precision_loss)] // a span of microseconds
    let micros = to
        .as_microsecond()
        .saturating_sub(from.as_microsecond())
        .max(0) as f64;
    micros / 1_000_000.0
}

#[cfg(test)]
mod tests {
    use super::*;

    fn at(secs: i64) -> Timestamp {
        Timestamp::from_second(1_700_000_000 + secs).unwrap()
    }

    fn pacing(expires: Option<i64>) -> BucketPacing {
        BucketPacing {
            refill_rate: 1.0,
            burst: 1_000.0,
            override_refill_rate: Some(0.0),
            override_burst: Some(1_000.0),
            override_expires_at: expires.map(at),
        }
    }

    #[test]
    fn with_no_override_the_accrual_is_flat() {
        let flat = BucketPacing {
            override_refill_rate: None,
            override_burst: None,
            ..pacing(None)
        };
        assert!((flat.accrued(at(0), at(10)) - 10.0).abs() < 1e-9);
        assert!((flat.available(995.0, at(0), at(10)) - 1_000.0).abs() < 1e-9);
    }

    #[test]
    fn an_override_that_ends_mid_interval_accrues_piecewise() {
        let paused = pacing(Some(864_000));
        let accrued = paused.accrued(at(0), at(864_001));
        assert!((accrued - 1.0).abs() < 1e-9, "{accrued}");
    }

    #[test]
    fn a_live_override_accrues_at_its_own_rate() {
        let fast = BucketPacing {
            override_refill_rate: Some(10.0),
            ..pacing(Some(100))
        };
        assert!((fast.accrued(at(0), at(5)) - 50.0).abs() < 1e-9);
        assert!(fast.effective(at(5)).override_active);
        assert!(
            !fast.effective(at(100)).override_active,
            "the end is exclusive"
        );
    }

    #[test]
    fn an_override_that_ended_before_the_refill_adds_nothing() {
        let old = pacing(Some(-10));
        assert!((old.accrued(at(0), at(3)) - 3.0).abs() < 1e-9);
    }
}
