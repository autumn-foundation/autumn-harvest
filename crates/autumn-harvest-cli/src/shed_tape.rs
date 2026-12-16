//! Shed tape: replay a backlog-age trace through a real load shedder.
//!
//! A [`LoadShedPolicy`] has a trip age and a clear age. The band between them
//! is the hysteresis that stops a queue from flapping. A narrow band reacts
//! fast but can trip and clear on every noisy sample. A wide band holds the
//! gate shut long after the backlog drains. The sample interval matters too.
//! A gate fails open when its last sample is older than
//! [`LoadShedConfig::stale_after`], so a slow or dead sampler leaks starts
//! into a saturated queue.
//!
//! This module answers one question for an operator: what would this policy
//! have done to this trace of backlog ages and start requests?
//!
//! ## Model
//!
//! - A tape is a list of backlog samples and a list of start times.
//! - Each sample carries the age of the oldest claimable task at its time.
//! - A start asks the gate at its time. A sample at the same time lands first.
//! - Samples at the same time land in their tape order. So the last one
//!   decides the gate.
//! - An offset past [`TAPE_HORIZON`] saturates to it, as in the debounce
//!   tape. Far samples keep the order of their raw offsets.
//!
//! The replay drives the production [`LoadShedder`], not a copy of its rules.
//! So the tape shows the real hysteresis, the real stale bound and the real
//! fail-open behavior.
//!
//! ## Example
//!
//! ```rust
//! use std::time::Duration;
//! use autumn_harvest::load_shed::LoadShedPolicy;
//! use autumn_harvest_cli::shed_tape::{EpisodeEnd, periodic_samples, replay};
//!
//! let s = Duration::from_secs;
//! let policy = LoadShedPolicy::new(s(60), s(20), s(5)).unwrap();
//! let ages = [s(0), s(70), s(90), s(40), s(10), s(0)];
//! let samples = periodic_samples(s(5), &ages);
//! let starts = [s(2), s(7), s(12), s(17), s(22), s(27)];
//! let report = replay(policy, s(5), &samples, &starts);
//! // The sample at 5 s trips the gate. The sample at 20 s clears it.
//! assert_eq!(report.episodes.len(), 1);
//! assert_eq!(report.episodes[0].tripped_at, s(5));
//! assert_eq!(report.episodes[0].ended_at, Some(s(20)));
//! assert_eq!(report.episodes[0].end, EpisodeEnd::Cleared);
//! // The starts at 7 s, 12 s and 17 s are shed.
//! assert_eq!(report.shed(), 3);
//! ```
//!
//! The module is pure. It sends no SQL, and its results do not depend on the
//! clock. It reads the clock once, only to anchor the tape offsets.
//!
//! [`TAPE_HORIZON`]: crate::tape_clock::TAPE_HORIZON

use std::time::Duration;

use autumn_harvest::load_shed::{LoadShedConfig, LoadShedPolicy, LoadShedder, ShedTransition};

use crate::tape_clock::TapeClock;

/// The queue name under which the replay registers its one policy.
const TAPE_QUEUE: &str = "shed_tape";

/// One backlog sample of the tape.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Sample {
    /// The sample time, from the start of the tape.
    pub at: Duration,
    /// The age of the oldest claimable task at that time.
    pub age: Duration,
}

impl Sample {
    /// Construct a sample of `age` taken at `at`.
    #[must_use]
    pub const fn new(at: Duration, age: Duration) -> Self {
        Self { at, age }
    }
}

/// How a shed episode ended.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum EpisodeEnd {
    /// A fresh sample at or below the clear age stopped the shedding.
    Cleared,
    /// The last sample went stale, so the gate failed open.
    FailedOpen,
    /// The tape ended while the last sample still sheds.
    Open,
}

/// One period in which the gate shed starts.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Episode {
    /// The time of the sample that tripped the gate.
    pub tripped_at: Duration,
    /// The time at which the gate stopped shedding.
    ///
    /// A fail-open episode ends at its last sample plus the stale bound. It
    /// is `None` when the episode is still open at the end of the tape.
    pub ended_at: Option<Duration>,
    /// How the episode ended.
    pub end: EpisodeEnd,
    /// The largest sampled age inside the episode.
    pub peak_age: Duration,
}

impl Episode {
    /// The shedding time of a closed episode, or `None` for an open one.
    #[must_use]
    pub fn duration(&self) -> Option<Duration> {
        self.ended_at.map(|end| end.saturating_sub(self.tripped_at))
    }
}

/// What the gate did with one start of the tape.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct StartStep {
    /// The start time, from the start of the tape.
    pub at: Duration,
    /// `true` when the gate shed the start.
    pub shed: bool,
    /// `true` when the gate admitted the start only because it failed open.
    ///
    /// The last sample still sheds, but it is older than the stale bound.
    pub leaked: bool,
}

/// The result of one replay.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ShedReport {
    /// The policy that the replay used.
    pub policy: LoadShedPolicy,
    /// The sample interval after the config clamp.
    pub sample_interval: Duration,
    /// The age after which the gate ignores a sample.
    pub stale_after: Duration,
    /// Each shed episode in time order.
    pub episodes: Vec<Episode>,
    /// Each start in time order.
    pub starts: Vec<StartStep>,
}

impl ShedReport {
    /// The number of times that the gate tripped.
    #[must_use]
    pub const fn trips(&self) -> usize {
        self.episodes.len()
    }

    /// The starts that the gate shed.
    #[must_use]
    pub fn shed(&self) -> usize {
        self.starts.iter().filter(|s| s.shed).count()
    }

    /// The starts that the gate admitted.
    #[must_use]
    pub fn admitted(&self) -> usize {
        self.starts.len() - self.shed()
    }

    /// The starts that the gate admitted only because it failed open.
    #[must_use]
    pub fn leaked(&self) -> usize {
        self.starts.iter().filter(|s| s.leaked).count()
    }

    /// The total shedding time of the closed episodes.
    #[must_use]
    pub fn shedding_time(&self) -> Duration {
        self.episodes.iter().filter_map(Episode::duration).sum()
    }
}

/// Replay `samples` and `starts` through one gate with `policy`.
///
/// The `sample_interval` sets the stale bound. The replay clamps it as
/// [`LoadShedConfig::with_sample_interval`] does. The samples and the starts
/// may come in any order. The replay sorts them by offset. Samples at
/// the same offset keep their order on the tape. The report holds each offset
/// after the clamp to the tape horizon.
#[must_use]
pub fn replay(
    policy: LoadShedPolicy,
    sample_interval: Duration,
    samples: &[Sample],
    starts: &[Duration],
) -> ShedReport {
    let config = LoadShedConfig::new()
        .with_sample_interval(sample_interval)
        .queue(TAPE_QUEUE, policy);
    let stale_after = config.stale_after();
    let mut report = ShedReport {
        policy,
        sample_interval: config.sample_interval(),
        stale_after,
        episodes: Vec::new(),
        starts: Vec::with_capacity(starts.len()),
    };
    let shedder = LoadShedder::new();
    shedder.configure(config);
    let clock = TapeClock::new();
    let mut tracker = Tracker {
        shedder,
        clock,
        stale_after,
        open: None,
        last_sample: None,
        episodes: Vec::new(),
    };

    // Sort by the raw offset before the clamp. So far samples keep their time
    // order. A stable sort keeps the tape order of samples at one offset.
    let mut samples = samples.to_vec();
    samples.sort_by_key(|s| s.at);
    for sample in &mut samples {
        sample.at = clock.clamp(sample.at);
    }
    let mut starts: Vec<Duration> = starts.iter().map(|&at| clock.clamp(at)).collect();
    starts.sort_unstable();

    let mut next = samples.into_iter().peekable();
    for at in starts {
        while let Some(sample) = next.next_if(|s| s.at <= at) {
            tracker.apply(sample);
        }
        let shed = tracker
            .shedder
            .check(TAPE_QUEUE, tracker.clock.instant(at))
            .is_some();
        report.starts.push(StartStep {
            at,
            shed,
            leaked: !shed && tracker.open.is_some(),
        });
    }
    next.for_each(|sample| tracker.apply(sample));
    let tape_end = report.starts.last().map(|step| step.at);
    report.episodes = tracker.finish(tape_end);
    report
}

/// The replay state between two tape events.
struct Tracker {
    shedder: LoadShedder,
    clock: TapeClock,
    stale_after: Duration,
    /// The episode that the last sample left open, if any.
    open: Option<Episode>,
    last_sample: Option<Duration>,
    episodes: Vec<Episode>,
}

impl Tracker {
    /// Feed one sample to the shedder and track the episode it opens or closes.
    fn apply(&mut self, sample: Sample) {
        let now = self.clock.instant(sample.at);
        match self
            .shedder
            .observe(TAPE_QUEUE, sample.age.as_secs_f64(), now)
        {
            Some(ShedTransition::Tripped) => {
                // A trip over an open episode means that the old state went stale.
                self.close(sample.at);
                self.open = Some(Episode {
                    tripped_at: sample.at,
                    ended_at: None,
                    end: EpisodeEnd::Open,
                    peak_age: sample.age,
                });
            }
            Some(ShedTransition::Cleared) => self.close(sample.at),
            None => {
                if let Some(episode) = self.open.as_mut() {
                    episode.peak_age = episode.peak_age.max(sample.age);
                }
            }
        }
        self.last_sample = Some(sample.at);
    }

    /// Close the open episode at the sample time `at`.
    ///
    /// The gate stops shedding when the last sample goes stale. So an episode
    /// whose last sample is older than the stale bound ends at that bound.
    fn close(&mut self, at: Duration) {
        let Some(mut episode) = self.open.take() else {
            return;
        };
        let stale_at = self
            .last_sample
            .map_or(at, |last| last.saturating_add(self.stale_after));
        (episode.ended_at, episode.end) = if at > stale_at {
            (Some(stale_at), EpisodeEnd::FailedOpen)
        } else {
            (Some(at), EpisodeEnd::Cleared)
        };
        self.episodes.push(episode);
    }

    /// The episodes in time order, with any open episode last.
    ///
    /// A start after the stale bound of the last sample sees a failed-open
    /// gate. So the open episode then ends at that bound, with no new sample.
    fn finish(mut self, tape_end: Option<Duration>) -> Vec<Episode> {
        let stale_at = self
            .last_sample
            .map(|last| last.saturating_add(self.stale_after));
        if let (Some(end), Some(stale_at)) = (tape_end, stale_at)
            && end > stale_at
        {
            self.close(end);
        }
        self.episodes.extend(self.open);
        self.episodes
    }
}

/// Replay one tape once for each policy in `policies`.
///
/// An operator can compare the trips, the shed starts and the leaks of each
/// candidate band against one real backlog trace.
#[must_use]
pub fn sweep(
    policies: &[LoadShedPolicy],
    sample_interval: Duration,
    samples: &[Sample],
    starts: &[Duration],
) -> Vec<ShedReport> {
    policies
        .iter()
        .map(|&policy| replay(policy, sample_interval, samples, starts))
        .collect()
}

/// One sample for each age in `ages`, one each `every`, from time zero.
#[must_use]
pub fn periodic_samples(every: Duration, ages: &[Duration]) -> Vec<Sample> {
    std::iter::successors(Some(Duration::ZERO), |&t| t.checked_add(every))
        .zip(ages)
        .map(|(at, &age)| Sample::new(at, age))
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::tape_clock::TapeClock;

    fn s(n: u64) -> Duration {
        Duration::from_secs(n)
    }

    fn policy(trip: u64, clear: u64) -> LoadShedPolicy {
        LoadShedPolicy::new(s(trip), s(clear), s(5)).expect("valid policy")
    }

    fn ages(values: &[u64]) -> Vec<Duration> {
        values.iter().map(|&v| s(v)).collect()
    }

    /// One start each second from zero up to, but not including, `end`.
    fn every_second(end: u64) -> Vec<Duration> {
        (0..end).map(s).collect()
    }

    #[test]
    fn an_empty_tape_reports_nothing() {
        let report = replay(policy(60, 20), s(5), &[], &[]);
        assert_eq!(report.trips(), 0);
        assert_eq!(report.starts, Vec::<StartStep>::new());
        assert_eq!(report.shedding_time(), Duration::ZERO);
    }

    #[test]
    fn a_backlog_spike_trips_sheds_and_clears() {
        let samples = periodic_samples(s(5), &ages(&[0, 70, 90, 40, 10, 0]));
        let report = replay(policy(60, 20), s(5), &samples, &every_second(30));
        assert_eq!(report.trips(), 1);
        let episode = report.episodes[0];
        assert_eq!(episode.tripped_at, s(5));
        assert_eq!(episode.ended_at, Some(s(20)));
        assert_eq!(episode.end, EpisodeEnd::Cleared);
        assert_eq!(episode.peak_age, s(90));
        // Starts at 5 s through 19 s are shed.
        assert_eq!(report.shed(), 15);
        assert_eq!(report.admitted(), 15);
        assert_eq!(report.leaked(), 0);
        assert_eq!(report.shedding_time(), s(15));
    }

    #[test]
    fn the_band_holds_the_state() {
        // 40 s sits inside the band. It does not trip an admitting gate.
        let calm = replay(
            policy(60, 20),
            s(5),
            &periodic_samples(s(5), &ages(&[40, 40])),
            &[],
        );
        assert_eq!(calm.trips(), 0);
        // It does not clear a shedding gate either.
        let held = replay(
            policy(60, 20),
            s(5),
            &periodic_samples(s(5), &ages(&[60, 40, 40, 20])),
            &[],
        );
        assert_eq!(held.episodes[0].ended_at, Some(s(15)));
    }

    #[test]
    fn the_thresholds_are_inclusive() {
        let report = replay(
            policy(60, 20),
            s(5),
            &periodic_samples(s(5), &ages(&[60, 21, 20])),
            &[],
        );
        assert_eq!(report.episodes[0].tripped_at, Duration::ZERO);
        assert_eq!(report.episodes[0].ended_at, Some(s(10)));
    }

    #[test]
    fn a_narrow_band_flaps_and_a_wide_band_does_not() {
        let noisy = ages(&[50, 62, 57, 63, 56, 61, 58, 64, 30, 10]);
        let samples = periodic_samples(s(5), &noisy);
        let reports = sweep(&[policy(60, 58), policy(60, 20)], s(5), &samples, &[]);
        assert_eq!(reports[0].trips(), 4);
        assert_eq!(reports[1].trips(), 1);
        assert_eq!(reports[1].episodes[0].ended_at, Some(s(45)));
        assert_eq!(reports[1].episodes[0].peak_age, s(64));
    }

    #[test]
    fn a_sample_gap_fails_open_and_leaks_starts() {
        // The interval is 5 s, so a sample goes stale after 20 s.
        let samples = [
            Sample::new(Duration::ZERO, s(90)),
            Sample::new(s(30), s(90)),
        ];
        let report = replay(policy(60, 20), s(5), &samples, &every_second(35));
        assert_eq!(report.stale_after, s(20));
        assert_eq!(report.trips(), 2);
        let first = report.episodes[0];
        assert_eq!(first.end, EpisodeEnd::FailedOpen);
        assert_eq!(first.ended_at, Some(s(20)));
        // Starts at 21 s through 29 s pass the stale gate.
        assert_eq!(report.leaked(), 9);
        assert_eq!(report.episodes[1].tripped_at, s(30));
        assert_eq!(report.episodes[1].end, EpisodeEnd::Open);
        assert_eq!(report.episodes[1].ended_at, None);
        assert_eq!(report.shedding_time(), s(20));
    }

    #[test]
    fn a_late_low_sample_reports_a_fail_open_end() {
        let samples = [Sample::new(Duration::ZERO, s(90)), Sample::new(s(60), s(0))];
        let report = replay(policy(60, 20), s(5), &samples, &[]);
        assert_eq!(report.episodes[0].end, EpisodeEnd::FailedOpen);
        assert_eq!(report.episodes[0].ended_at, Some(s(20)));
    }

    #[test]
    fn a_start_past_the_last_stale_bound_closes_the_episode() {
        let samples = [Sample::new(Duration::ZERO, s(90))];
        let report = replay(policy(60, 20), s(5), &samples, &[s(10), s(30)]);
        assert_eq!(report.leaked(), 1);
        assert_eq!(report.episodes[0].end, EpisodeEnd::FailedOpen);
        assert_eq!(report.episodes[0].ended_at, Some(s(20)));
        assert_eq!(report.shedding_time(), s(20));
        // A start inside the stale bound leaves the episode open.
        let fresh = replay(policy(60, 20), s(5), &samples, &[s(20)]);
        assert_eq!(fresh.episodes[0].end, EpisodeEnd::Open);
    }

    #[test]
    fn a_start_at_a_tripping_sample_is_shed() {
        let samples = [Sample::new(s(10), s(60))];
        let report = replay(policy(60, 20), s(5), &samples, &[s(9), s(10)]);
        assert!(!report.starts[0].shed);
        assert!(report.starts[1].shed);
    }

    #[test]
    fn unsorted_input_replays_in_time_order() {
        let mut samples = periodic_samples(s(5), &ages(&[0, 70, 90, 40, 10, 0]));
        samples.reverse();
        let mut starts = every_second(30);
        starts.reverse();
        let report = replay(policy(60, 20), s(5), &samples, &starts);
        assert!(report.starts.windows(2).all(|w| w[0].at <= w[1].at));
        assert_eq!(report.episodes[0].tripped_at, s(5));
        assert_eq!(report.shed(), 15);
    }

    #[test]
    fn the_interval_is_clamped_like_the_config() {
        let report = replay(policy(60, 20), Duration::from_millis(10), &[], &[]);
        assert_eq!(report.sample_interval, s(1));
        assert_eq!(report.stale_after, s(4));
    }

    #[test]
    fn samples_at_one_offset_keep_their_tape_order() {
        let high = Sample::new(s(10), s(15));
        let low = Sample::new(s(10), s(0));
        // The last sample at an offset decides the gate.
        let cleared = replay(policy(15, 4), s(5), &[high, low], &[s(10)]);
        assert_eq!(
            cleared.episodes,
            vec![Episode {
                tripped_at: s(10),
                ended_at: Some(s(10)),
                end: EpisodeEnd::Cleared,
                peak_age: s(15),
            }]
        );
        assert!(!cleared.starts[0].shed);
        let open = replay(policy(15, 4), s(5), &[low, high], &[s(10)]);
        assert_eq!(open.episodes[0].end, EpisodeEnd::Open);
        assert!(open.starts[0].shed);
    }

    #[test]
    fn far_offsets_saturate_at_the_horizon() {
        let samples = [
            Sample::new(Duration::MAX, s(90)),
            Sample::new(Duration::ZERO, s(90)),
        ];
        let horizon = TapeClock::new().horizon();
        let starts = [Duration::MAX, horizon + s(1), s(1)];
        let report = replay(policy(60, 20), s(5), &samples, &starts);
        let at: Vec<Duration> = report.starts.iter().map(|step| step.at).collect();
        assert_eq!(at, vec![s(1), horizon, horizon]);
        // The far sample is stale. It trips a new episode at the horizon.
        assert_eq!(report.trips(), 2);
        assert_eq!(report.episodes[0].end, EpisodeEnd::FailedOpen);
        assert_eq!(report.episodes[0].ended_at, Some(s(20)));
        assert_eq!(report.episodes[1].tripped_at, horizon);
        assert_eq!(report.episodes[1].end, EpisodeEnd::Open);
        assert_eq!(report.shed(), 3);
    }

    #[test]
    fn far_samples_keep_their_raw_order() {
        let horizon = TapeClock::new().horizon();
        let quiet = Sample::new(horizon + s(1), s(0));
        let busy = Sample::new(horizon + s(2), s(90));
        let forward = replay(policy(60, 20), s(5), &[quiet, busy], &[Duration::MAX]);
        let backward = replay(policy(60, 20), s(5), &[busy, quiet], &[Duration::MAX]);
        assert_eq!(forward, backward);
        // The busy sample is later on the raw tape, so it decides the gate.
        assert!(forward.starts[0].shed);
    }

    #[test]
    fn periodic_samples_handles_edges() {
        assert_eq!(periodic_samples(s(5), &[]), Vec::<Sample>::new());
        let samples = periodic_samples(s(5), &ages(&[1, 2]));
        assert_eq!(
            samples,
            vec![Sample::new(s(0), s(1)), Sample::new(s(5), s(2))]
        );
    }
}
