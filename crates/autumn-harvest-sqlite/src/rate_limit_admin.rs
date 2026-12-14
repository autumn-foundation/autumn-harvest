//! The operator writes and reads of the token buckets, as on Postgres.

use jiff::Timestamp;

/// One token bucket, as `GET /admin/rate-limits` lists it.
#[derive(Debug, Clone, PartialEq)]
pub struct RateLimitBucketRow {
    /// The bucket key.
    pub key: String,
    /// The declared refill rate, in tokens per second.
    pub refill_rate: f64,
    /// The declared burst.
    pub burst: f64,
    /// The stored balance at `last_refilled_at`.
    pub tokens: f64,
    /// The time of the stored balance.
    pub last_refilled_at: Timestamp,
    /// The time that the bucket was created.
    pub created_at: Timestamp,
    /// The time of the last operator or config write.
    pub updated_at: Timestamp,
    /// The refill rate of the operator override, if one was set.
    pub override_refill_rate: Option<f64>,
    /// The burst of the operator override, if one was set.
    pub override_burst: Option<f64>,
    /// The end of the operator override.
    pub override_expires_at: Option<Timestamp>,
    /// The time of the last permanent operator baseline.
    pub baseline_set_at: Option<Timestamp>,
    /// The time that a registration last touched the bucket.
    pub last_registered_at: Option<Timestamp>,
}

/// An operator override of the pacing of one bucket.
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct RatePacing {
    /// The refill rate in tokens per second. `None` keeps the declared rate.
    pub refill_rate: Option<f64>,
    /// The burst. `None` keeps the declared burst.
    pub burst: Option<f64>,
    /// The end of the override.
    pub expires_at: Timestamp,
}
