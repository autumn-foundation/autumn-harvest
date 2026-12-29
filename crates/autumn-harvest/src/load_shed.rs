//! Automatic load shedding driven by backlog age (issue #1794).
//!
//! A [`LoadShedder`] holds one hysteresis state per configured queue. A
//! sampler feeds it the age of the oldest claimable `PENDING` task. The start
//! primitive asks it whether to shed a fresh admission.
//!
//! `docs/operations/load-shedding.md` is the specification. It states the trip
//! and clear conditions and the exemption rules.

use std::collections::{BTreeMap, HashMap};
use std::fmt;
use std::sync::{PoisonError, RwLock};
use std::time::{Duration, Instant};

/// The default time between two samples.
pub const DEFAULT_SAMPLE_INTERVAL: Duration = Duration::from_secs(5);

/// The shortest accepted time between two samples.
pub const MIN_SAMPLE_INTERVAL: Duration = Duration::from_secs(1);

/// The longest accepted time between two samples.
///
/// The sampler timers add the interval, or a small multiple of it, to the
/// current instant. An unbounded interval overflows that sum and panics the
/// sampler task. One hour keeps every such deadline finite. It is also far
/// above any useful cadence, because the gate ignores a state older than
/// [`STALE_AFTER_SAMPLES`] intervals.
pub const MAX_SAMPLE_INTERVAL: Duration = Duration::from_hours(1);

/// The sampler read bound, in sample intervals.
///
/// A pool read that runs longer than this counts as a failed sample.
pub const READ_TIMEOUT_SAMPLES: u32 = 2;

/// The sampler audit bound, in sample intervals.
///
/// The audit writes of one sample share one timeout of this length.
pub const AUDIT_TIMEOUT_SAMPLES: u32 = 1;

/// The gate ignores a state older than this many sample intervals.
///
/// The gate then admits starts. It fails open, so a dead sampler cannot keep a
/// queue shed.
///
/// The value is a budget. A sample records its state when its read ends. The
/// audit writes then run for at most [`AUDIT_TIMEOUT_SAMPLES`] intervals. The
/// next tick is overdue by then, so it fires at once. The next read runs for
/// at most [`READ_TIMEOUT_SAMPLES`] intervals before it records a new state.
/// The gap between two states is therefore at most the sum of the two bounds,
/// plus the scheduling time of the next tick. One more interval covers that
/// scheduling time. The gate must not find the state stale inside this gap.
/// A stale state fails open, and the next sample then trips again with
/// another slow audit cycle. That is a gap in the shedding during the
/// saturation the gate exists to handle.
/// `stale_after_leaves_one_interval_of_slack` pins the budget.
pub const STALE_AFTER_SAMPLES: u32 = READ_TIMEOUT_SAMPLES + AUDIT_TIMEOUT_SAMPLES + 1;

// ── LoadShedPolicy ────────────────────────────────────────────────────────────

/// The trip and clear thresholds for one queue.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct LoadShedPolicy {
    trip_age: Duration,
    clear_age: Duration,
    retry_after: Duration,
}

/// Why a [`LoadShedPolicy`] is invalid.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum LoadShedPolicyError {
    /// `clear_age` is zero. A queue with a backlog never reaches age zero.
    ZeroClearAge,
    /// `clear_age` is not below `trip_age`, so there is no hysteresis band.
    ClearNotBelowTrip {
        /// The rejected trip threshold.
        trip_age: Duration,
        /// The rejected clear threshold.
        clear_age: Duration,
    },
    /// `retry_after` is zero.
    ZeroRetryAfter,
}

impl fmt::Display for LoadShedPolicyError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::ZeroClearAge => write!(f, "load shed clear_age must be greater than zero"),
            Self::ClearNotBelowTrip {
                trip_age,
                clear_age,
            } => write!(
                f,
                "load shed clear_age ({clear_age:?}) must be less than trip_age ({trip_age:?})"
            ),
            Self::ZeroRetryAfter => write!(f, "load shed retry_after must be greater than zero"),
        }
    }
}

impl std::error::Error for LoadShedPolicyError {}

impl LoadShedPolicy {
    /// Make a policy.
    ///
    /// A queue trips at `age >= trip_age` and clears at `age <= clear_age`.
    /// A shed caller gets `retry_after` in the `Retry-After` header.
    ///
    /// # Errors
    ///
    /// Returns [`LoadShedPolicyError`] unless `0 < clear_age < trip_age` and
    /// `retry_after > 0`.
    pub fn new(
        trip_age: Duration,
        clear_age: Duration,
        retry_after: Duration,
    ) -> Result<Self, LoadShedPolicyError> {
        if clear_age.is_zero() {
            return Err(LoadShedPolicyError::ZeroClearAge);
        }
        if clear_age >= trip_age {
            return Err(LoadShedPolicyError::ClearNotBelowTrip {
                trip_age,
                clear_age,
            });
        }
        if retry_after.is_zero() {
            return Err(LoadShedPolicyError::ZeroRetryAfter);
        }
        Ok(Self {
            trip_age,
            clear_age,
            retry_after,
        })
    }

    /// The age at which the queue trips.
    #[must_use]
    pub const fn trip_age(&self) -> Duration {
        self.trip_age
    }

    /// The age at which a shedding queue clears.
    #[must_use]
    pub const fn clear_age(&self) -> Duration {
        self.clear_age
    }

    /// The configured retry delay.
    #[must_use]
    pub const fn retry_after(&self) -> Duration {
        self.retry_after
    }

    /// The `Retry-After` value in whole seconds, rounded up, at least 1.
    #[must_use]
    pub fn retry_after_secs(&self) -> u64 {
        let whole = self.retry_after.as_secs();
        let rounded = if self.retry_after.subsec_nanos() > 0 {
            whole.saturating_add(1)
        } else {
            whole
        };
        rounded.max(1)
    }

    /// The next state after one sample of `age_secs`.
    ///
    /// This is the hysteresis rule. Between the two thresholds the state does
    /// not change.
    #[must_use]
    pub fn next_shedding(&self, shedding: bool, age_secs: f64) -> bool {
        if shedding {
            age_secs > self.clear_age.as_secs_f64()
        } else {
            age_secs >= self.trip_age.as_secs_f64()
        }
    }
}

// ── LoadShedConfig ────────────────────────────────────────────────────────────

/// The per-queue policies and the sample interval.
///
/// An empty config turns load shedding off. No sampler runs then.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LoadShedConfig {
    sample_interval: Duration,
    policies: BTreeMap<String, LoadShedPolicy>,
}

impl Default for LoadShedConfig {
    fn default() -> Self {
        Self::new()
    }
}

impl LoadShedConfig {
    /// An empty config with [`DEFAULT_SAMPLE_INTERVAL`].
    #[must_use]
    pub const fn new() -> Self {
        Self {
            sample_interval: DEFAULT_SAMPLE_INTERVAL,
            policies: BTreeMap::new(),
        }
    }

    /// Set the sample interval.
    ///
    /// The setter clamps the value to the range from [`MIN_SAMPLE_INTERVAL`]
    /// to [`MAX_SAMPLE_INTERVAL`]. A value below the minimum becomes the
    /// minimum. A value above the maximum becomes the maximum. The upper
    /// bound keeps every sampler timer deadline finite. Each sample runs one
    /// query per shard pool.
    #[must_use]
    pub fn with_sample_interval(mut self, interval: Duration) -> Self {
        self.sample_interval = interval.clamp(MIN_SAMPLE_INTERVAL, MAX_SAMPLE_INTERVAL);
        self
    }

    /// Add or replace the policy for `queue`.
    #[must_use]
    pub fn queue(mut self, queue: impl Into<String>, policy: LoadShedPolicy) -> Self {
        self.policies.insert(queue.into(), policy);
        self
    }

    /// Whether at least one queue has a policy.
    #[must_use]
    pub fn is_enabled(&self) -> bool {
        !self.policies.is_empty()
    }

    /// The time between two samples.
    ///
    /// The value is always inside [`MIN_SAMPLE_INTERVAL`] and
    /// [`MAX_SAMPLE_INTERVAL`].
    #[must_use]
    pub const fn sample_interval(&self) -> Duration {
        self.sample_interval
    }

    /// The longest time the sampler waits for the pool reads of one sample.
    ///
    /// This is [`READ_TIMEOUT_SAMPLES`] sample intervals.
    #[must_use]
    pub const fn read_timeout(&self) -> Duration {
        self.sample_interval.saturating_mul(READ_TIMEOUT_SAMPLES)
    }

    /// The longest time the sampler waits for the audit writes of one sample.
    ///
    /// This is [`AUDIT_TIMEOUT_SAMPLES`] sample intervals.
    #[must_use]
    pub const fn audit_timeout(&self) -> Duration {
        self.sample_interval.saturating_mul(AUDIT_TIMEOUT_SAMPLES)
    }

    /// The age after which the gate ignores a state.
    ///
    /// This is [`STALE_AFTER_SAMPLES`] sample intervals. It exceeds the sum of
    /// [`Self::read_timeout`] and [`Self::audit_timeout`] by one interval. The
    /// interval bound keeps the product below four hours, so a timer deadline
    /// built from it cannot overflow.
    #[must_use]
    pub const fn stale_after(&self) -> Duration {
        self.sample_interval.saturating_mul(STALE_AFTER_SAMPLES)
    }

    /// The policy for `queue`, if any.
    #[must_use]
    pub fn policy(&self, queue: &str) -> Option<&LoadShedPolicy> {
        self.policies.get(queue)
    }

    /// The configured queue names, in order.
    #[must_use]
    pub fn queues(&self) -> Vec<String> {
        self.policies.keys().cloned().collect()
    }
}

// ── LoadShedder ───────────────────────────────────────────────────────────────

/// A state change that one sample caused.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ShedTransition {
    /// The queue started to shed.
    Tripped,
    /// The queue stopped shedding.
    Cleared,
}

/// The reason to shed one start.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ShedDecision {
    /// The shed queue.
    pub queue: String,
    /// The last sampled age of the oldest claimable task, in whole seconds.
    pub oldest_pending_age_secs: u64,
    /// The `Retry-After` value in whole seconds.
    pub retry_after_secs: u64,
}

#[derive(Debug, Clone, Copy)]
struct QueueState {
    shedding: bool,
    age_secs: f64,
    observed_at: Instant,
}

#[derive(Debug, Default)]
struct Inner {
    config: LoadShedConfig,
    states: HashMap<String, QueueState>,
}

/// The per-queue shed state of one process.
///
/// The process-global [`crate::admission_gate::AdmissionGateCache`] owns one.
/// Each replica samples the same database. A replica that starts during an
/// incident admits starts until its own samples reach `trip_age`.
#[derive(Debug, Default)]
pub struct LoadShedder {
    inner: RwLock<Inner>,
}

impl LoadShedder {
    /// A shedder with no policy. It never sheds.
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    /// Replace the config and forget every queue state.
    pub fn configure(&self, config: LoadShedConfig) {
        let mut inner = self.inner.write().unwrap_or_else(PoisonError::into_inner);
        inner.config = config;
        inner.states.clear();
    }

    /// A copy of the current config.
    #[must_use]
    pub fn config(&self) -> LoadShedConfig {
        self.inner
            .read()
            .unwrap_or_else(PoisonError::into_inner)
            .config
            .clone()
    }

    /// Record one sample for `queue` taken at `now`.
    ///
    /// Returns the transition the sample caused, if any. The shedder ignores a
    /// queue with no policy.
    ///
    /// A stale shedding state counts as admitting, because the gate failed open.
    /// The next sample must reach `trip_age` to shed again, and that is a new
    /// trip. A sample below `trip_age` reports the clear that closes the trip.
    pub fn observe(&self, queue: &str, age_secs: f64, now: Instant) -> Option<ShedTransition> {
        let (recorded, effective, shedding) = {
            let mut inner = self.inner.write().unwrap_or_else(PoisonError::into_inner);
            let policy = *inner.config.policy(queue)?;
            let stale_after = inner.config.stale_after();
            let prior = inner.states.get(queue).copied();
            let recorded = prior.is_some_and(|p| p.shedding);
            let effective = prior.is_some_and(|p| {
                p.shedding && now.saturating_duration_since(p.observed_at) <= stale_after
            });
            let shedding = policy.next_shedding(effective, age_secs);
            inner.states.insert(
                queue.to_owned(),
                QueueState {
                    shedding,
                    age_secs,
                    observed_at: now,
                },
            );
            drop(inner);
            (recorded, effective, shedding)
        };
        match (recorded, effective, shedding) {
            (_, false, true) => Some(ShedTransition::Tripped),
            (true, _, false) => Some(ShedTransition::Cleared),
            _ => None,
        }
    }

    /// Whether `queue` sheds at `now`.
    ///
    /// Returns `None` for a queue with no policy, an admitting queue, or a
    /// state older than [`LoadShedConfig::stale_after`].
    #[must_use]
    pub fn check(&self, queue: &str, now: Instant) -> Option<ShedDecision> {
        let (policy, state, stale_after) = {
            let inner = self.inner.read().unwrap_or_else(PoisonError::into_inner);
            let policy = *inner.config.policy(queue)?;
            let state = *inner.states.get(queue)?;
            let stale_after = inner.config.stale_after();
            drop(inner);
            (policy, state, stale_after)
        };
        let fresh = now.saturating_duration_since(state.observed_at) <= stale_after;
        (state.shedding && fresh).then(|| ShedDecision {
            queue: queue.to_owned(),
            oldest_pending_age_secs: whole_secs(state.age_secs),
            retry_after_secs: policy.retry_after_secs(),
        })
    }
}

// ── Sampler ───────────────────────────────────────────────────────────────────

/// Take one sample for every configured queue and apply it to `shedder`.
///
/// The sample reads [`crate::queue::oldest_pending_ages`] on every pool and
/// keeps the maximum age per queue. A configured queue with no claimable task
/// has age 0. Each trip or clear writes one audit row to `audit_pool`.
///
/// Returns `false` when a pool read fails or runs longer than
/// [`LoadShedConfig::read_timeout`], two sample intervals. No state changes
/// then, so a partial read cannot clear a shedding queue. The active gauge is
/// still written, so it shows 0 once a stale state fails open.
///
/// A complete read updates every queue at once, with no await in between.
/// The audit writes run after that, so a slow audit write cannot leave a
/// partial sample behind. They run concurrently under one timeout of
/// [`LoadShedConfig::audit_timeout`], one sample interval. A sample therefore
/// ends within three intervals, whatever the number of transitions.
///
/// The state carries the instant at which the read ended. The next state
/// lands at most one audit bound, one tick schedule and one read bound later.
/// [`LoadShedConfig::stale_after`] is one interval longer than the two bounds
/// together, so the gate holds the state through that whole gap.
#[cfg(feature = "db")]
pub async fn sample_once(
    shedder: &LoadShedder,
    pools: &[crate::worker::DbPool],
    audit_pool: &crate::worker::DbPool,
    metrics: Option<&dyn crate::telemetry::MetricsRecorder>,
    circuit_breaker_activities: &[String],
) -> bool {
    let config = shedder.config();
    if !config.is_enabled() {
        return true;
    }
    let queues = config.queues();
    // The interval is at most `MAX_SAMPLE_INTERVAL`, so this deadline is finite.
    let read = tokio::time::timeout(
        config.read_timeout(),
        read_ages(pools, &queues, circuit_breaker_activities),
    )
    .await;
    let Ok(Some(ages)) = read else {
        if read.is_err() {
            tracing::warn!("load shed sample timed out; shed state unchanged");
        }
        record_active(shedder, &queues, metrics, Instant::now());
        return false;
    };

    let transitions = apply_sample(shedder, &queues, &ages, metrics, Instant::now());
    let writes = transitions.iter().map(|(queue, transition, age_secs)| {
        record_transition(audit_pool, queue, *transition, *age_secs)
    });
    if tokio::time::timeout(config.audit_timeout(), futures::future::join_all(writes))
        .await
        .is_err()
    {
        tracing::warn!("load shed audit writes timed out");
    }
    true
}

/// Read the maximum oldest-pending age per queue across `pools`.
///
/// The pools are read concurrently, so one slow shard sets the sample time.
/// Returns `None` when any pool read fails.
#[cfg(feature = "db")]
async fn read_ages(
    pools: &[crate::worker::DbPool],
    queues: &[String],
    circuit_breaker_activities: &[String],
) -> Option<HashMap<String, f64>> {
    let reads = pools
        .iter()
        .map(|pool| read_pool_ages(pool, queues, circuit_breaker_activities));
    let mut ages: HashMap<String, f64> = HashMap::new();
    for rows in futures::future::join_all(reads).await {
        for (queue, age_secs) in rows? {
            let slot = ages.entry(queue).or_insert(0.0);
            *slot = slot.max(age_secs);
        }
    }
    Some(ages)
}

/// Read the oldest-pending age per queue on one pool.
#[cfg(feature = "db")]
async fn read_pool_ages(
    pool: &crate::worker::DbPool,
    queues: &[String],
    circuit_breaker_activities: &[String],
) -> Option<Vec<(String, f64)>> {
    let mut conn = match crate::replication::fenced_checkout(pool).await {
        Ok(conn) => conn,
        Err(error) => {
            tracing::warn!(error = %error, "load shed sample could not get a connection");
            return None;
        }
    };
    match crate::queue::oldest_pending_ages(&mut conn, queues, circuit_breaker_activities).await {
        Ok(rows) => Some(rows),
        Err(error) => {
            tracing::warn!(error = %error, "load shed sample query failed");
            None
        }
    }
}

/// Apply one complete sample to `shedder` at `now`.
///
/// `ages` holds the maximum oldest-pending age per queue over every shard or
/// file. A configured queue with no entry has age 0. Every queue changes at
/// once, and the active gauge is written after that.
///
/// Returns each transition, with its queue and its age. Both backends call
/// this function, so they apply a sample by the same rule.
pub fn apply_sample<S: std::hash::BuildHasher>(
    shedder: &LoadShedder,
    queues: &[String],
    ages: &HashMap<String, f64, S>,
    metrics: Option<&dyn crate::telemetry::MetricsRecorder>,
    now: Instant,
) -> Vec<(String, ShedTransition, f64)> {
    let transitions = queues
        .iter()
        .filter_map(|queue| {
            let age_secs = ages.get(queue).copied().unwrap_or(0.0);
            shedder
                .observe(queue, age_secs, now)
                .map(|transition| (queue.clone(), transition, age_secs))
        })
        .collect();
    record_active(shedder, queues, metrics, now);
    transitions
}

/// Write the active gauge for every configured queue.
///
/// A sampler calls this function after a failed read too. The gauge then
/// shows 0 once a stale state fails open.
pub fn record_active(
    shedder: &LoadShedder,
    queues: &[String],
    metrics: Option<&dyn crate::telemetry::MetricsRecorder>,
    now: Instant,
) {
    if let Some(m) = metrics {
        for queue in queues {
            m.record_load_shed_active(queue, shedder.check(queue, now).is_some());
        }
    }
}

/// Log one transition and write its audit row.
///
/// The audit write is best effort. A failed write logs a warning and does not
/// undo the transition.
#[cfg(feature = "db")]
async fn record_transition(
    audit_pool: &crate::worker::DbPool,
    queue: &str,
    transition: ShedTransition,
    age_secs: f64,
) {
    log_transition(queue, transition, age_secs);
    let operation = audit_operation(transition);
    let summary = audit_summary(age_secs);
    let record = crate::models::NewAuditRecord {
        actor: AUDIT_ACTOR,
        operation,
        target_type: crate::audit::TARGET_QUEUE,
        target_id: Some(queue),
        route_or_command: AUDIT_ROUTE,
        request_id: None,
        idempotency_key: None,
        status: crate::audit::STATUS_SUCCEEDED,
        error_summary: Some(&summary),
        shard_id: None,
        // The table accepts only `api`, `cli` and `ui`. The sampler runs in
        // the API process, and the actor and route mark it as automatic.
        source: crate::audit::SOURCE_API,
    };
    let result = match crate::replication::fenced_checkout(audit_pool).await {
        Ok(mut conn) => crate::audit::insert_audit(&mut conn, &record)
            .await
            .map_err(|e| e.to_string()),
        Err(error) => Err(error.to_string()),
    };
    if let Err(error) = result {
        tracing::warn!(queue, operation, error = %error, "load shed audit write failed");
    }
}

/// Log one transition: a warning for a trip, an info line for a clear.
pub fn log_transition(queue: &str, transition: ShedTransition, age_secs: f64) {
    let age = whole_secs(age_secs);
    match transition {
        ShedTransition::Tripped => {
            tracing::warn!(queue, oldest_pending_age_secs = age, "load shed tripped");
        }
        ShedTransition::Cleared => {
            tracing::info!(queue, oldest_pending_age_secs = age, "load shed cleared");
        }
    }
}

/// The audit operation of a trip or clear row.
#[cfg(feature = "db")]
#[must_use]
pub const fn audit_operation(transition: ShedTransition) -> &'static str {
    match transition {
        ShedTransition::Tripped => crate::audit::OP_LOAD_SHED_TRIP,
        ShedTransition::Cleared => crate::audit::OP_LOAD_SHED_CLEAR,
    }
}

/// The `error_summary` of a trip or clear row.
#[must_use]
pub fn audit_summary(age_secs: f64) -> String {
    format!("oldest pending age {}s", whole_secs(age_secs))
}

/// The audit actor of a trip or clear row.
pub const AUDIT_ACTOR: &str = "system";

/// The audit route of a trip or clear row.
pub const AUDIT_ROUTE: &str = "background.load_shed_sampler";

/// `age_secs` as whole seconds, rounded down. Negative and NaN become 0.
#[allow(clippy::cast_possible_truncation, clippy::cast_sign_loss)]
const fn whole_secs(age_secs: f64) -> u64 {
    // The `as` cast saturates, and NaN becomes 0.
    age_secs.max(0.0) as u64
}

#[cfg(test)]
mod tests {
    use super::*;

    const fn secs(n: u64) -> Duration {
        Duration::from_secs(n)
    }

    fn policy() -> LoadShedPolicy {
        LoadShedPolicy::new(secs(60), secs(10), secs(7)).expect("valid policy")
    }

    fn shedder() -> LoadShedder {
        let shedder = LoadShedder::new();
        shedder.configure(LoadShedConfig::new().queue("q", policy()));
        shedder
    }

    #[test]
    fn policy_rejects_clear_not_below_trip() {
        assert_eq!(
            LoadShedPolicy::new(secs(10), secs(10), secs(1)),
            Err(LoadShedPolicyError::ClearNotBelowTrip {
                trip_age: secs(10),
                clear_age: secs(10),
            })
        );
        assert!(LoadShedPolicy::new(secs(10), secs(20), secs(1)).is_err());
    }

    #[test]
    fn policy_rejects_zero_values() {
        assert_eq!(
            LoadShedPolicy::new(secs(10), Duration::ZERO, secs(1)),
            Err(LoadShedPolicyError::ZeroClearAge)
        );
        assert_eq!(
            LoadShedPolicy::new(secs(10), secs(5), Duration::ZERO),
            Err(LoadShedPolicyError::ZeroRetryAfter)
        );
    }

    #[test]
    fn retry_after_rounds_up_to_whole_seconds() {
        let p = LoadShedPolicy::new(secs(10), secs(5), Duration::from_millis(1_200)).unwrap();
        assert_eq!(p.retry_after_secs(), 2);
        let p = LoadShedPolicy::new(secs(10), secs(5), Duration::from_millis(1)).unwrap();
        assert_eq!(p.retry_after_secs(), 1);
        assert_eq!(policy().retry_after_secs(), 7);
    }

    #[test]
    fn next_shedding_applies_hysteresis() {
        let p = policy();
        // Admitting: trips at the trip threshold, not below it.
        assert!(!p.next_shedding(false, 59.9));
        assert!(p.next_shedding(false, 60.0));
        // Shedding: holds inside the band, clears at the clear threshold.
        assert!(p.next_shedding(true, 30.0));
        assert!(p.next_shedding(true, 10.1));
        assert!(!p.next_shedding(true, 10.0));
        // Admitting inside the band stays admitting.
        assert!(!p.next_shedding(false, 30.0));
    }

    #[test]
    fn observe_reports_trip_and_clear_once() {
        let s = shedder();
        let t0 = Instant::now();
        assert_eq!(s.observe("q", 5.0, t0), None);
        assert_eq!(s.observe("q", 61.0, t0), Some(ShedTransition::Tripped));
        assert_eq!(s.observe("q", 90.0, t0), None);
        assert_eq!(s.observe("q", 30.0, t0), None);
        assert_eq!(s.observe("q", 2.0, t0), Some(ShedTransition::Cleared));
        assert_eq!(s.observe("q", 2.0, t0), None);
    }

    #[test]
    fn check_sheds_only_a_tripped_queue() {
        let s = shedder();
        let t0 = Instant::now();
        assert_eq!(s.check("q", t0), None, "no sample yet");
        s.observe("q", 61.4, t0);
        assert_eq!(
            s.check("q", t0),
            Some(ShedDecision {
                queue: "q".to_owned(),
                oldest_pending_age_secs: 61,
                retry_after_secs: 7,
            })
        );
        s.observe("q", 30.0, t0);
        assert!(s.check("q", t0).is_some(), "inside the band it holds");
        s.observe("q", 0.0, t0);
        assert_eq!(s.check("q", t0), None, "cleared");
    }

    #[test]
    fn unconfigured_queue_is_never_shed() {
        let s = shedder();
        let t0 = Instant::now();
        assert_eq!(s.observe("other", 1_000.0, t0), None);
        assert_eq!(s.check("other", t0), None);
    }

    #[test]
    fn stale_state_fails_open() {
        let s = shedder();
        let t0 = Instant::now();
        s.observe("q", 61.0, t0);
        let stale_after = s.config().stale_after();
        assert!(
            s.check("q", t0 + stale_after).is_some(),
            "at the bound it holds"
        );
        assert_eq!(
            s.check("q", t0 + stale_after + Duration::from_millis(1)),
            None,
            "past the bound it admits"
        );
    }

    #[test]
    fn stale_shedding_state_needs_a_new_trip() {
        let s = shedder();
        let t0 = Instant::now();
        s.observe("q", 61.0, t0);
        let late = t0 + s.config().stale_after() + Duration::from_secs(1);
        // Inside the band after a stale gap: the gate stays open and closes the trip.
        assert_eq!(s.observe("q", 30.0, late), Some(ShedTransition::Cleared));
        assert_eq!(s.check("q", late), None);
        // A later trip is a new trip.
        assert_eq!(s.observe("q", 61.0, late), Some(ShedTransition::Tripped));
    }

    #[test]
    fn stale_shedding_state_over_trip_age_trips_again() {
        let s = shedder();
        let t0 = Instant::now();
        s.observe("q", 61.0, t0);
        let late = t0 + s.config().stale_after() + Duration::from_secs(1);
        assert_eq!(s.observe("q", 90.0, late), Some(ShedTransition::Tripped));
        assert!(s.check("q", late).is_some());
    }

    #[test]
    fn sample_interval_above_max_clamps_to_max() {
        let c = LoadShedConfig::new().with_sample_interval(Duration::MAX);
        assert_eq!(c.sample_interval(), MAX_SAMPLE_INTERVAL);
        assert_eq!(c.stale_after(), MAX_SAMPLE_INTERVAL * STALE_AFTER_SAMPLES);
    }

    #[test]
    fn sample_interval_at_max_is_accepted() {
        let c = LoadShedConfig::new().with_sample_interval(MAX_SAMPLE_INTERVAL);
        assert_eq!(c.sample_interval(), MAX_SAMPLE_INTERVAL);
        let just_above = MAX_SAMPLE_INTERVAL + Duration::from_nanos(1);
        let c = LoadShedConfig::new().with_sample_interval(just_above);
        assert_eq!(c.sample_interval(), MAX_SAMPLE_INTERVAL);
    }

    /// The sampler adds the interval and its multiples to the clock. Every
    /// such sum must stay finite for the largest accepted interval.
    #[test]
    fn bounded_multiples_never_overflow_a_deadline() {
        let c = LoadShedConfig::new().with_sample_interval(Duration::MAX);
        let now = Instant::now();
        assert!(now.checked_add(c.sample_interval()).is_some());
        assert!(now.checked_add(c.read_timeout()).is_some());
        assert!(now.checked_add(c.audit_timeout()).is_some());
        assert!(now.checked_add(c.stale_after()).is_some());
        assert!(c.stale_after() < Duration::MAX);
    }

    /// `Duration::MAX` reaches the real tokio timers through the clamp. The
    /// interval must tick and the timeouts must resolve without a panic.
    #[tokio::test(start_paused = true)]
    async fn sampler_timers_accept_a_clamped_max_interval() {
        let c = LoadShedConfig::new()
            .with_sample_interval(Duration::MAX)
            .queue("q", policy());
        assert!(c.is_enabled());
        let mut ticks = tokio::time::interval(c.sample_interval());
        ticks.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
        ticks.tick().await;
        ticks.tick().await;
        let read = tokio::time::timeout(c.read_timeout(), std::future::ready(1)).await;
        assert_eq!(read, Ok(1));
        let write = tokio::time::timeout(c.audit_timeout(), std::future::ready(2)).await;
        assert_eq!(write, Ok(2));
        let stale = tokio::time::timeout(c.stale_after(), std::future::ready(3)).await;
        assert_eq!(stale, Ok(3));
    }

    /// The two sampler bounds and one interval of scheduling slack must fit
    /// inside the staleness bound. Without the slack a full audit batch and a
    /// full read make the gate fail open mid-incident and trip again.
    #[test]
    fn stale_after_leaves_one_interval_of_slack() {
        for interval in [
            MIN_SAMPLE_INTERVAL,
            DEFAULT_SAMPLE_INTERVAL,
            Duration::from_millis(7_300),
            MAX_SAMPLE_INTERVAL,
        ] {
            let c = LoadShedConfig::new().with_sample_interval(interval);
            let bounds = c.read_timeout() + c.audit_timeout();
            assert!(
                c.stale_after() >= bounds + c.sample_interval(),
                "{interval:?}: read {:?} + audit {:?} leaves {:?} before stale_after {:?}",
                c.read_timeout(),
                c.audit_timeout(),
                c.stale_after().saturating_sub(bounds),
                c.stale_after()
            );
        }
    }

    /// The worst-case sampler timeline. The audit batch of a trip takes its
    /// full bound. The next tick is overdue, so it fires at once. The next
    /// read takes its full bound. The runtime adds a little scheduling delay.
    /// The state must still be fresh when that read records its sample.
    #[tokio::test(start_paused = true)]
    async fn full_audit_then_full_read_keeps_the_state_fresh() {
        let s = shedder();
        let c = s.config();
        let mut ticks = tokio::time::interval(c.sample_interval());
        ticks.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
        ticks.tick().await;

        // Sample 1: the read ends just inside its bound, then the queue trips.
        let almost_full_read = c.read_timeout().saturating_sub(Duration::from_millis(1));
        tokio::time::sleep(almost_full_read).await;
        let observed = tokio::time::Instant::now().into_std();
        assert_eq!(
            s.observe("q", 61.0, observed),
            Some(ShedTransition::Tripped)
        );
        // The audit batch uses its whole bound.
        tokio::time::sleep(c.audit_timeout()).await;

        // Sample 2: the tick is overdue and returns at once.
        let before = tokio::time::Instant::now();
        ticks.tick().await;
        assert_eq!(
            tokio::time::Instant::now(),
            before,
            "an overdue tick fires at once"
        );
        // The runtime schedules the task a little late. The read then uses
        // its whole bound.
        tokio::time::sleep(Duration::from_millis(50)).await;
        tokio::time::sleep(almost_full_read).await;
        let now = tokio::time::Instant::now().into_std();
        assert!(
            s.check("q", now).is_some(),
            "the gate must hold through the audit and read bounds"
        );
        assert_eq!(
            s.observe("q", 90.0, now),
            None,
            "a fresh shedding state does not trip again"
        );

        // A whole interval of scheduling delay is still inside the budget.
        let late = observed + c.audit_timeout() + c.read_timeout() + c.sample_interval();
        assert!(s.check("q", late).is_some());
        assert_eq!(s.observe("q", 90.0, late), None);
    }

    #[test]
    fn nan_age_never_trips() {
        let s = shedder();
        assert_eq!(s.observe("q", f64::NAN, Instant::now()), None);
        assert_eq!(whole_secs(f64::NAN), 0);
        assert_eq!(whole_secs(-3.0), 0);
    }

    #[test]
    fn configure_resets_state() {
        let s = shedder();
        let t0 = Instant::now();
        s.observe("q", 61.0, t0);
        s.configure(LoadShedConfig::new().queue("q", policy()));
        assert_eq!(s.check("q", t0), None);
    }

    #[test]
    fn config_reports_enabled_queues() {
        assert!(!LoadShedConfig::new().is_enabled());
        let c = LoadShedConfig::new()
            .with_sample_interval(Duration::from_millis(10))
            .queue("b", policy())
            .queue("a", policy());
        assert!(c.is_enabled());
        assert_eq!(c.queues(), vec!["a".to_owned(), "b".to_owned()]);
        assert_eq!(c.sample_interval(), MIN_SAMPLE_INTERVAL);
        assert_eq!(c.stale_after(), MIN_SAMPLE_INTERVAL * STALE_AFTER_SAMPLES);
    }
}
