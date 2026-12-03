//! Limit tape: replay a dependency capacity timeline through a real adaptive
//! limit.
//!
//! An [`AdaptiveLimitPolicy`] caps the in-flight attempts of one activity
//! type. The cap follows the handler latency and the retryable failures. Its
//! module proves one fixed point: against a dependency whose latency grows
//! above a knee, the cap settles near `tolerance * knee + QUEUE_SIZE`.
//!
//! Real dependencies do not keep one knee. A database loses a replica. A
//! vendor halves a rate limit. A cache goes cold, so every call is slower. The
//! fixed point says where the cap ends. It does not say how long the cap
//! takes to get there. It also does not say how many attempts fail on the
//! way.
//!
//! This module answers one question for an operator: what would this policy
//! do against this capacity timeline?
//!
//! ## Model
//!
//! - A tape is a list of phases. Each phase starts at an offset and holds
//!   until the next one starts.
//! - In a phase, the dependency answers in `base` while the concurrency is at
//!   or below `knee`. Above the knee, latency grows in proportion to the
//!   concurrency, as for a fixed pool of `knee` servers.
//! - A phase can fail every attempt that starts above its knee. That models a
//!   hard capacity, such as a connection pool or a rate limit.
//! - Demand never runs out. The worker holds `slots` task slots and starts an
//!   attempt whenever the cap and a slot allow it.
//! - The phase at the start of an attempt sets its latency and its outcome.
//!   The attempt counts in that phase.
//!
//! The replay drives the production [`AdaptiveLimitRegistry`], not a copy of
//! its rules. So the tape shows the real windows, the real probes and the
//! real backoff. The model has no noise, so a replay is reproducible.
//!
//! ## Example
//!
//! ```rust
//! use std::time::Duration;
//! use autumn_harvest::policy::AdaptiveLimitPolicy;
//! use autumn_harvest_cli::limit_tape::{Phase, replay};
//!
//! let ms = Duration::from_millis;
//! let policy = AdaptiveLimitPolicy::new(1, 200);
//! // The dependency serves 40 calls at once, then loses three quarters of it.
//! let phases = [Phase::new(ms(0), ms(10), 40), Phase::new(ms(20_000), ms(10), 10)];
//! let report = replay(policy, 500, &phases, ms(40_000)).unwrap();
//! assert_eq!(report.phases.len(), 2);
//! // The cap follows the knee down.
//! assert!(report.phases[0].cap_at_end > report.phases[1].cap_at_end);
//! assert!(report.phases[1].reached_band_after.is_some());
//! ```
//!
//! The module is pure. It sends no SQL, and it does not read the clock.

use std::cmp::Reverse;
use std::collections::BinaryHeap;
use std::sync::Arc;
use std::time::Duration;

use autumn_harvest::adaptive_limit::{
    Acquire, AdaptiveLimitConfig, AdaptiveLimitRegistry, LimitPermit, QUEUE_SIZE, SampleOutcome,
};
use autumn_harvest::policy::AdaptiveLimitPolicy;

/// The activity name under which the replay registers its one policy.
const TAPE_ACTIVITY: &str = "limit_tape";

/// The most attempts that one replay starts. A long tape against a fast
/// dependency stops here and sets [`LimitTapeReport::truncated`].
pub const MAX_ATTEMPTS: u64 = 2_000_000;

/// Extra caps above the fixed point that still count as settled.
const BAND_SLACK: f64 = 2.0;

/// One capacity phase of the dependency.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Phase {
    /// The phase start, from the start of the tape.
    pub from: Duration,
    /// The latency of one call at or below the knee.
    pub base: Duration,
    /// The concurrency above which latency grows.
    pub knee: u32,
    /// Fail every attempt that starts above the knee.
    pub fail_above_knee: bool,
}

impl Phase {
    /// Construct a phase that starts at `from`, answers in `base` and
    /// queues above `knee`.
    #[must_use]
    pub const fn new(from: Duration, base: Duration, knee: u32) -> Self {
        Self {
            from,
            base,
            knee,
            fail_above_knee: false,
        }
    }

    /// The same phase, but every attempt above the knee fails.
    #[must_use]
    pub const fn failing_above_knee(mut self) -> Self {
        self.fail_above_knee = true;
        self
    }

    /// The latency of one attempt that starts with `in_flight` attempts in
    /// flight, itself included.
    fn latency(&self, in_flight: u32) -> Duration {
        let load = (f64::from(in_flight) / f64::from(self.knee)).max(1.0);
        self.base.mul_f64(load)
    }
}

/// Why a tape cannot replay.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
#[non_exhaustive]
pub enum TapeError {
    /// The tape has no phase.
    #[error("the tape has no phase")]
    NoPhases,
    /// The first phase does not start at zero.
    #[error("the first phase starts at {0:?}, not at zero")]
    LateStart(Duration),
    /// A phase starts at or before the phase in front of it.
    #[error("phase {0} does not start after the phase in front of it")]
    Unsorted(usize),
    /// A phase has a zero knee.
    #[error("phase {0} has a zero knee")]
    ZeroKnee(usize),
    /// A phase has a zero base latency. Time would not move.
    #[error("phase {0} has a zero base latency")]
    ZeroBase(usize),
    /// The worker has no task slot.
    #[error("the worker has no task slot")]
    ZeroSlots,
}

/// One change of the cap.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct CapStep {
    /// The time of the change, from the start of the tape.
    pub at: Duration,
    /// The cap after the change.
    pub cap: u32,
}

/// What the limit did in one phase.
#[derive(Debug, Clone, PartialEq)]
pub struct PhaseReport {
    /// The phase start.
    pub from: Duration,
    /// The phase end: the next phase start, or the tape end.
    pub to: Duration,
    /// The knee of the phase.
    pub knee: u32,
    /// The cap at which the gradient rule settles against this knee:
    /// `tolerance * knee + QUEUE_SIZE`, clamped to the policy bounds.
    pub fixed_point: f64,
    /// Attempts that started in the phase and answered.
    pub answered: u64,
    /// Attempts that started in the phase and failed as overload.
    pub overloaded: u64,
    /// The mean latency of the answered attempts.
    pub mean_latency: Option<Duration>,
    /// The highest concurrency at the start of an attempt.
    pub peak_concurrency: u32,
    /// The lowest cap in the phase.
    pub min_cap: u32,
    /// The highest cap in the phase.
    pub max_cap: u32,
    /// The cap when the phase ended. A probe can drop it for one window,
    /// so prefer [`Self::settled_cap`] to judge the phase.
    pub cap_at_end: u32,
    /// The cap that held for the longest time in the phase. Probes hold
    /// their low cap for one short window, so they do not mask it.
    pub settled_cap: u32,
    /// The time from the phase start until the cap first entered the band
    /// from the knee to the fixed point plus two. `None` when it never did.
    pub reached_band_after: Option<Duration>,
}

impl PhaseReport {
    /// Answers per second of the phase.
    #[must_use]
    pub fn goodput(&self) -> f64 {
        let secs = self.to.saturating_sub(self.from).as_secs_f64();
        if secs == 0.0 {
            return 0.0;
        }
        #[allow(clippy::cast_precision_loss)]
        let answered = self.answered as f64;
        answered / secs
    }

    /// The share of the started attempts that failed as overload.
    #[must_use]
    pub fn overload_share(&self) -> f64 {
        let total = self.answered + self.overloaded;
        if total == 0 {
            return 0.0;
        }
        #[allow(clippy::cast_precision_loss)]
        let share = self.overloaded as f64 / total as f64;
        share
    }
}

/// The result of one replay.
#[derive(Debug, Clone, PartialEq)]
pub struct LimitTapeReport {
    /// One report for each phase, in tape order.
    pub phases: Vec<PhaseReport>,
    /// Each change of the cap, in time order. The first step is the cap
    /// of the new limiter at zero.
    pub steps: Vec<CapStep>,
    /// The replay stopped at [`MAX_ATTEMPTS`] before the tape end.
    pub truncated: bool,
    /// The end of the simulated time. It is the tape end, or the last
    /// completion of a truncated replay. Phase reports stop here.
    pub horizon: Duration,
}

impl LimitTapeReport {
    /// The cap at `at`.
    #[must_use]
    pub fn cap_at(&self, at: Duration) -> Option<u32> {
        let idx = self.steps.partition_point(|s| s.at <= at);
        idx.checked_sub(1).map(|i| self.steps[i].cap)
    }

    /// Attempts that failed as overload, over all phases.
    #[must_use]
    pub fn overloaded(&self) -> u64 {
        self.phases.iter().map(|p| p.overloaded).sum()
    }

    /// Attempts that answered, over all phases.
    #[must_use]
    pub fn answered(&self) -> u64 {
        self.phases.iter().map(|p| p.answered).sum()
    }
}

/// Counts of one phase while the replay runs.
#[derive(Debug, Default, Clone, Copy)]
struct Tally {
    answered: u64,
    overloaded: u64,
    latency_sum: Duration,
    peak_concurrency: u32,
}

/// One attempt in flight.
struct Running {
    permit: LimitPermit,
    latency: Duration,
    outcome: SampleOutcome,
}

/// Replay `phases` until `until` through a limit with `policy`, for a worker
/// with `slots` task slots.
///
/// Attempts still in flight at `until` give no sample and do not count.
///
/// # Errors
///
/// Returns a [`TapeError`] for a tape with no phase or a late first phase.
/// It also refuses unsorted phases, a zero knee, a zero base and zero
/// `slots`.
pub fn replay(
    policy: AdaptiveLimitPolicy,
    slots: u32,
    phases: &[Phase],
    until: Duration,
) -> Result<LimitTapeReport, TapeError> {
    validate(slots, phases)?;
    let policy = policy.sanitized();
    let registry = Arc::new(AdaptiveLimitRegistry::new(
        AdaptiveLimitConfig::disabled().with_activity(TAPE_ACTIVITY, Some(policy)),
    ));
    let mut tallies = vec![Tally::default(); phases.len()];
    let mut steps: Vec<CapStep> = Vec::new();
    let mut due: BinaryHeap<Reverse<(Duration, usize)>> = BinaryHeap::new();
    let mut running: Vec<Option<Running>> = Vec::new();
    let mut free: Vec<usize> = Vec::new();
    let mut in_flight: u32 = 0;
    let mut attempts: u64 = 0;
    let mut now = Duration::ZERO;
    let mut truncated = false;
    loop {
        while in_flight < slots && now < until {
            if attempts >= MAX_ATTEMPTS {
                truncated = true;
                break;
            }
            let Acquire::Acquired(permit) = registry.try_acquire(TAPE_ACTIVITY) else {
                break;
            };
            attempts += 1;
            in_flight += 1;
            let n = cap_snapshot(&registry).map_or(in_flight, |s| s.1);
            record_cap(&mut steps, &registry, now);
            let idx = phase_index(phases, now);
            let phase = &phases[idx];
            let tally = &mut tallies[idx];
            tally.peak_concurrency = tally.peak_concurrency.max(n);
            let latency = phase.latency(n);
            let outcome = if phase.fail_above_knee && n > phase.knee {
                SampleOutcome::Overloaded
            } else {
                SampleOutcome::Answered
            };
            let attempt = Running {
                permit,
                latency,
                outcome,
            };
            let slot = if let Some(slot) = free.pop() {
                running[slot] = Some(attempt);
                slot
            } else {
                running.push(Some(attempt));
                running.len() - 1
            };
            due.push(Reverse((now.saturating_add(latency), slot)));
        }
        let Some(Reverse((at, slot))) = due.pop() else {
            break;
        };
        if at > until {
            break;
        }
        now = at;
        let Some(attempt) = running[slot].take() else {
            continue;
        };
        free.push(slot);
        in_flight -= 1;
        let started = now.saturating_sub(attempt.latency);
        let tally = &mut tallies[phase_index(phases, started)];
        if attempt.outcome == SampleOutcome::Overloaded {
            tally.overloaded += 1;
        } else {
            tally.answered += 1;
            tally.latency_sum = tally.latency_sum.saturating_add(attempt.latency);
        }
        attempt.permit.complete(attempt.latency, attempt.outcome);
        record_cap(&mut steps, &registry, now);
    }
    // A truncated replay simulated nothing after its last completion.
    let horizon = if truncated { now } else { until };
    let report = LimitTapeReport {
        phases: Vec::new(),
        steps,
        truncated,
        horizon,
    };
    let reports = phases
        .iter()
        .enumerate()
        .map(|(i, phase)| {
            let to = phases
                .get(i + 1)
                .map_or(horizon, |next| next.from.min(horizon));
            phase_report(&report, &policy, phase, to, tallies[i])
        })
        .collect();
    Ok(LimitTapeReport {
        phases: reports,
        ..report
    })
}

/// Replay one tape for each policy in `policies`, in order.
///
/// # Errors
///
/// Returns the first [`TapeError`]. Every policy sees the same tape, so a
/// tape that fails fails for the first policy.
pub fn sweep(
    policies: &[AdaptiveLimitPolicy],
    slots: u32,
    phases: &[Phase],
    until: Duration,
) -> Result<Vec<LimitTapeReport>, TapeError> {
    policies
        .iter()
        .map(|policy| replay(*policy, slots, phases, until))
        .collect()
}

/// The cap at which the gradient rule settles against `knee`, clamped to
/// the policy bounds.
#[must_use]
pub fn fixed_point(policy: &AdaptiveLimitPolicy, knee: u32) -> f64 {
    policy
        .tolerance
        .mul_add(f64::from(knee), QUEUE_SIZE)
        .clamp(f64::from(policy.min_limit), f64::from(policy.max_limit))
}

fn validate(slots: u32, phases: &[Phase]) -> Result<(), TapeError> {
    if slots == 0 {
        return Err(TapeError::ZeroSlots);
    }
    let first = phases.first().ok_or(TapeError::NoPhases)?;
    if !first.from.is_zero() {
        return Err(TapeError::LateStart(first.from));
    }
    for (i, phase) in phases.iter().enumerate() {
        if phase.knee == 0 {
            return Err(TapeError::ZeroKnee(i));
        }
        if phase.base.is_zero() {
            return Err(TapeError::ZeroBase(i));
        }
        if i > 0 && phase.from <= phases[i - 1].from {
            return Err(TapeError::Unsorted(i));
        }
    }
    Ok(())
}

/// The index of the phase that holds at `at`. The first phase starts at
/// zero, so one always holds.
fn phase_index(phases: &[Phase], at: Duration) -> usize {
    phases.partition_point(|p| p.from <= at).saturating_sub(1)
}

/// The cap and the in-flight count of the tape activity.
fn cap_snapshot(registry: &AdaptiveLimitRegistry) -> Option<(u32, u32)> {
    registry
        .snapshot(TAPE_ACTIVITY)
        .map(|s| (s.limit, s.in_flight))
}

/// Add a step when the cap differs from the last step.
fn record_cap(steps: &mut Vec<CapStep>, registry: &AdaptiveLimitRegistry, at: Duration) {
    let Some((cap, _)) = cap_snapshot(registry) else {
        return;
    };
    if steps.last().is_none_or(|last| last.cap != cap) {
        steps.push(CapStep { at, cap });
    }
}

fn phase_report(
    report: &LimitTapeReport,
    policy: &AdaptiveLimitPolicy,
    phase: &Phase,
    to: Duration,
    tally: Tally,
) -> PhaseReport {
    let fixed = fixed_point(policy, phase.knee);
    if phase.from >= to {
        return unvisited(phase, to, fixed);
    }
    let lo = phase.knee.clamp(policy.min_limit, policy.max_limit);
    // The fixed point is finite and inside the policy bounds.
    #[allow(clippy::cast_possible_truncation, clippy::cast_sign_loss)]
    let hi = ((fixed + BAND_SLACK).floor() as u32).clamp(lo, policy.max_limit);
    let start_cap = report.cap_at(phase.from);
    let inside: Vec<CapStep> = report
        .steps
        .iter()
        .filter(|s| s.at > phase.from && s.at < to)
        .copied()
        .collect();
    let caps = || start_cap.into_iter().chain(inside.iter().map(|s| s.cap));
    let in_band = |cap: u32| (lo..=hi).contains(&cap);
    let reached_band_after = if start_cap.is_some_and(in_band) {
        Some(Duration::ZERO)
    } else {
        inside
            .iter()
            .find(|s| in_band(s.cap))
            .map(|s| s.at.saturating_sub(phase.from))
    };
    let mean_latency = u32::try_from(tally.answered)
        .ok()
        .filter(|n| *n > 0)
        .map(|n| tally.latency_sum / n);
    PhaseReport {
        from: phase.from,
        to,
        knee: phase.knee,
        fixed_point: fixed,
        answered: tally.answered,
        overloaded: tally.overloaded,
        mean_latency,
        peak_concurrency: tally.peak_concurrency,
        min_cap: caps().min().unwrap_or(0),
        max_cap: caps().max().unwrap_or(0),
        cap_at_end: report
            .cap_at(to.saturating_sub(Duration::from_nanos(1)))
            .unwrap_or(0),
        settled_cap: settled_cap(start_cap, &inside, phase.from, to),
        reached_band_after,
    }
}

/// The report of a phase that starts at or after the simulated horizon.
/// No cap held in it, so every cap field is zero.
const fn unvisited(phase: &Phase, to: Duration, fixed_point: f64) -> PhaseReport {
    PhaseReport {
        from: phase.from,
        to,
        knee: phase.knee,
        fixed_point,
        answered: 0,
        overloaded: 0,
        mean_latency: None,
        peak_concurrency: 0,
        min_cap: 0,
        max_cap: 0,
        cap_at_end: 0,
        settled_cap: 0,
        reached_band_after: None,
    }
}

/// The cap that held for the longest time between `from` and `to`. A tie
/// goes to the higher cap.
fn settled_cap(start_cap: Option<u32>, inside: &[CapStep], from: Duration, to: Duration) -> u32 {
    let Some(start_cap) = start_cap else {
        return inside.first().map_or(0, |s| s.cap);
    };
    let mut held: std::collections::BTreeMap<u32, Duration> = std::collections::BTreeMap::new();
    let mut cap = start_cap;
    let mut since = from;
    for step in inside {
        *held.entry(cap).or_default() += step.at.saturating_sub(since);
        cap = step.cap;
        since = step.at;
    }
    *held.entry(cap).or_default() += to.saturating_sub(since);
    held.into_iter()
        .max_by_key(|(cap, time)| (*time, *cap))
        .map_or(start_cap, |(cap, _)| cap)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn ms(n: u64) -> Duration {
        Duration::from_millis(n)
    }

    fn policy() -> AdaptiveLimitPolicy {
        AdaptiveLimitPolicy::new(1, 200)
    }

    #[test]
    fn a_steady_dependency_settles_inside_the_band() {
        let phases = [Phase::new(ms(0), ms(10), 40)];
        let report = replay(policy(), 500, &phases, ms(30_000)).unwrap();
        let phase = &report.phases[0];
        assert!(!report.truncated);
        assert_eq!(phase.overloaded, 0);
        assert!(phase.reached_band_after.is_some(), "{phase:?}");
        assert!(
            phase.settled_cap >= 40 && f64::from(phase.settled_cap) <= phase.fixed_point + 2.0,
            "{phase:?}"
        );
        // Each probe drops the cap for one short window.
        assert_eq!(phase.min_cap, 4);
        // The limit never lets the cap run to the ceiling.
        assert!(phase.max_cap < 100, "{phase:?}");
    }

    #[test]
    fn the_cap_follows_a_capacity_loss_down() {
        let phases = [
            Phase::new(ms(0), ms(10), 40),
            Phase::new(ms(30_000), ms(10), 10),
        ];
        let report = replay(policy(), 500, &phases, ms(60_000)).unwrap();
        let (before, after) = (&report.phases[0], &report.phases[1]);
        assert!(before.settled_cap > after.settled_cap, "{report:?}");
        let reacted = after.reached_band_after.expect("cap reaches the new band");
        assert!(reacted < ms(30_000), "{after:?}");
        assert!(f64::from(after.settled_cap) <= after.fixed_point + 2.0);
    }

    #[test]
    fn the_cap_follows_a_capacity_gain_up() {
        let phases = [
            Phase::new(ms(0), ms(10), 10),
            Phase::new(ms(30_000), ms(10), 60),
        ];
        let report = replay(policy(), 500, &phases, ms(90_000)).unwrap();
        let (before, after) = (&report.phases[0], &report.phases[1]);
        assert!(after.settled_cap > before.settled_cap, "{report:?}");
        assert!(after.reached_band_after.is_some(), "{after:?}");
        assert!(after.goodput() > before.goodput());
    }

    #[test]
    fn a_hard_capacity_costs_overloads_and_holds_the_cap_near_the_knee() {
        let phases = [Phase::new(ms(0), ms(10), 20).failing_above_knee()];
        let report = replay(policy(), 500, &phases, ms(30_000)).unwrap();
        let phase = &report.phases[0];
        assert!(phase.overloaded > 0, "{phase:?}");
        assert!(phase.settled_cap <= 22, "{phase:?}");
    }

    /// One failure in a window of 21 is under the default 5 % threshold, so
    /// the cap rides one or two above a hard knee. A zero threshold cuts on
    /// the first failure and loses fewer attempts.
    #[test]
    fn a_zero_error_threshold_loses_fewer_attempts_to_a_hard_capacity() {
        let phases = [Phase::new(ms(0), ms(10), 20).failing_above_knee()];
        let strict = AdaptiveLimitPolicy {
            error_threshold: 0.0,
            ..policy()
        };
        let reports = sweep(&[policy(), strict], 500, &phases, ms(30_000)).unwrap();
        let (default, strict) = (&reports[0].phases[0], &reports[1].phases[0]);
        assert!(
            strict.overload_share() < default.overload_share(),
            "{default:?} {strict:?}"
        );
        assert!(
            strict.answered >= default.answered,
            "{default:?} {strict:?}"
        );
    }

    #[test]
    fn the_worker_slots_bound_the_concurrency() {
        let phases = [Phase::new(ms(0), ms(10), 40)];
        let report = replay(policy(), 6, &phases, ms(10_000)).unwrap();
        let phase = &report.phases[0];
        assert!(phase.peak_concurrency <= 6, "{phase:?}");
        // Below the knee, every answer takes the base latency.
        assert_eq!(phase.mean_latency, Some(ms(10)));
    }

    #[test]
    fn a_replay_is_reproducible() {
        let phases = [
            Phase::new(ms(0), ms(7), 25),
            Phase::new(ms(5_000), ms(13), 8).failing_above_knee(),
        ];
        let a = replay(policy(), 300, &phases, ms(12_000)).unwrap();
        let b = replay(policy(), 300, &phases, ms(12_000)).unwrap();
        assert_eq!(a, b);
    }

    #[test]
    fn the_first_step_is_the_probe_cap_at_zero() {
        let phases = [Phase::new(ms(0), ms(10), 40)];
        let report = replay(policy(), 500, &phases, ms(1_000)).unwrap();
        assert_eq!(report.steps[0], CapStep { at: ms(0), cap: 4 });
        assert_eq!(report.cap_at(ms(0)), Some(4));
        // Steps are in time order and each one changes the cap.
        for pair in report.steps.windows(2) {
            assert!(pair[0].at <= pair[1].at);
            assert_ne!(pair[0].cap, pair[1].cap);
        }
    }

    #[test]
    fn attempts_still_in_flight_at_the_end_do_not_count() {
        // One attempt takes longer than the tape.
        let phases = [Phase::new(ms(0), ms(500), 1)];
        let report = replay(policy(), 1, &phases, ms(400)).unwrap();
        assert_eq!(report.answered(), 0);
        assert_eq!(report.overloaded(), 0);
        assert_eq!(report.phases[0].mean_latency, None);
        assert!((report.phases[0].goodput()).abs() < f64::EPSILON);
    }

    #[test]
    fn a_phase_past_the_tape_end_is_empty() {
        let phases = [
            Phase::new(ms(0), ms(10), 4),
            Phase::new(ms(5_000), ms(10), 4),
        ];
        let report = replay(policy(), 10, &phases, ms(1_000)).unwrap();
        let late = &report.phases[1];
        assert_eq!(late.to, ms(1_000));
        assert_eq!(late.answered, 0);
        assert!((late.goodput()).abs() < f64::EPSILON);
        assert_eq!(late.settled_cap, 0);
        assert_eq!(late.reached_band_after, None);
    }

    #[test]
    fn a_long_tape_stops_at_the_attempt_bound() {
        let phases = [Phase::new(ms(0), Duration::from_micros(1), 200)];
        let report = replay(policy(), 200, &phases, Duration::from_secs(3_600)).unwrap();
        assert!(report.truncated);
        assert!(report.answered() <= MAX_ATTEMPTS);
        assert!(report.horizon < Duration::from_secs(3_600));
        // Goodput counts only the simulated time, not the requested hour.
        assert_eq!(report.phases[0].to, report.horizon);
        assert!(report.phases[0].goodput() > 100_000.0, "{report:?}");
    }

    #[test]
    fn a_truncated_replay_leaves_later_phases_unvisited() {
        let us = Duration::from_micros;
        let phases = [
            Phase::new(ms(0), us(1), 200),
            Phase::new(Duration::from_mins(30), ms(10), 10),
        ];
        let report = replay(policy(), 200, &phases, Duration::from_secs(3_600)).unwrap();
        assert!(report.truncated);
        let late = &report.phases[1];
        assert_eq!(late.answered, 0);
        assert_eq!(late.settled_cap, 0);
        assert_eq!(late.cap_at_end, 0);
        assert_eq!(late.reached_band_after, None);
    }

    #[test]
    fn a_bad_tape_is_refused() {
        let ok = Phase::new(ms(0), ms(10), 4);
        let until = ms(100);
        assert_eq!(replay(policy(), 1, &[], until), Err(TapeError::NoPhases));
        assert_eq!(replay(policy(), 0, &[ok], until), Err(TapeError::ZeroSlots));
        assert_eq!(
            replay(policy(), 1, &[Phase::new(ms(5), ms(10), 4)], until),
            Err(TapeError::LateStart(ms(5)))
        );
        assert_eq!(
            replay(policy(), 1, &[Phase::new(ms(0), ms(10), 0)], until),
            Err(TapeError::ZeroKnee(0))
        );
        assert_eq!(
            replay(policy(), 1, &[Phase::new(ms(0), ms(0), 4)], until),
            Err(TapeError::ZeroBase(0))
        );
        assert_eq!(
            replay(policy(), 1, &[ok, Phase::new(ms(0), ms(10), 4)], until),
            Err(TapeError::Unsorted(1))
        );
    }

    #[test]
    fn a_sweep_replays_each_policy_on_one_tape() {
        let phases = [Phase::new(ms(0), ms(10), 40)];
        let tight = AdaptiveLimitPolicy {
            tolerance: 1.0,
            ..policy()
        };
        let loose = AdaptiveLimitPolicy {
            tolerance: 2.0,
            ..policy()
        };
        let reports = sweep(&[tight, loose], 500, &phases, ms(30_000)).unwrap();
        assert_eq!(reports.len(), 2);
        // A looser tolerance accepts more queueing, so it settles higher.
        assert!(reports[1].phases[0].settled_cap > reports[0].phases[0].settled_cap);
        assert!(reports[1].phases[0].fixed_point > reports[0].phases[0].fixed_point);
    }

    #[test]
    fn the_fixed_point_is_clamped_to_the_policy_bounds() {
        let narrow = AdaptiveLimitPolicy::new(1, 10);
        assert!((fixed_point(&narrow, 40) - 10.0).abs() < f64::EPSILON);
        assert!((fixed_point(&policy(), 40) - 54.0).abs() < f64::EPSILON);
    }

    #[test]
    fn the_settled_cap_is_the_cap_held_longest() {
        let steps = [
            CapStep { at: ms(10), cap: 4 },
            CapStep {
                at: ms(12),
                cap: 30,
            },
            CapStep {
                at: ms(90),
                cap: 31,
            },
        ];
        assert_eq!(settled_cap(Some(20), &steps, ms(0), ms(100)), 30);
        assert_eq!(settled_cap(Some(20), &[], ms(0), ms(100)), 20);
        assert_eq!(settled_cap(None, &steps, ms(0), ms(100)), 4);
        assert_eq!(settled_cap(None, &[], ms(0), ms(100)), 0);
    }

    /// A slower dependency with the same knee keeps its cap. Latency, not
    /// the cap, carries the loss, so goodput drops with the base latency.
    #[test]
    fn a_slower_dependency_keeps_its_cap_and_loses_goodput() {
        let phases = [
            Phase::new(ms(0), ms(10), 40),
            Phase::new(ms(30_000), ms(40), 40),
        ];
        let report = replay(policy(), 500, &phases, ms(90_000)).unwrap();
        let (fast, slow) = (&report.phases[0], &report.phases[1]);
        assert!(
            fast.settled_cap.abs_diff(slow.settled_cap) <= 1,
            "{report:?}"
        );
        assert!(slow.goodput() < fast.goodput() / 3.0, "{report:?}");
    }
}
