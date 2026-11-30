//! Shed tape: replay a backlog-age trace through a real load shedder.
//!
//! A [`LoadShedPolicy`] has two thresholds. A low `trip_age` protects the
//! queue early but refuses callers during a short spike. A wide hysteresis
//! band stops flapping but keeps a drained queue shut. The sampler can also
//! miss samples, and a stale state fails open. The docs state these rules.
//! This module shows what they do to one real trace.
//!
//! ## Model
//!
//! - A tape is a list of age samples and a list of start requests.
//! - Each sample is the age of the oldest claimable task at one offset. A
//!   gap between two samples is a sampler that did not record a state.
//! - At one offset, a sample lands before a start. The gate then reads the
//!   state that the sample recorded.
//!
//! The replay drives the production [`LoadShedder`], not a copy of its rules.
//! So the tape shows the real hysteresis and the real stale fail open.
//!
//! ## Example
//!
//! ```rust
//! use std::time::Duration;
//! use autumn_harvest::load_shed::LoadShedPolicy;
//! use autumn_harvest_cli::shed_tape::{EpisodeEnd, Sample, replay};
//!
//! let s = Duration::from_secs;
//! let policy = LoadShedPolicy::new(s(60), s(10), s(5)).unwrap();
//! // The backlog ages to 90 s, then drains.
//! let ages = [0, 30, 60, 90, 40, 10, 0];
//! let samples: Vec<Sample> = ages
//!     .iter()
//!     .enumerate()
//!     .map(|(i, age)| Sample::new(s(5 * i as u64), s(*age)))
//!     .collect();
//! let starts: Vec<Duration> = (0..35).map(s).collect();
//! let report = replay(policy, s(5), &samples, &starts);
//! let episode = &report.episodes[0];
//! assert_eq!(episode.tripped_at, s(10));
//! assert_eq!(episode.ended_at, Some(s(25)));
//! assert_eq!(episode.end, EpisodeEnd::Cleared);
//! assert_eq!(episode.peak_age, s(90));
//! // Starts from 10 s to 24 s are shed.
//! assert_eq!(report.starts_shed, 15);
//! ```
//!
//! The module is pure. It sends no SQL, and its results do not depend on the
//! clock. It reads the clock once, only to anchor the tape offsets.

use std::time::{Duration, Instant};

use autumn_harvest::load_shed::{LoadShedConfig, LoadShedPolicy, LoadShedder, ShedTransition};

/// The queue name under which the replay registers its one policy.
const TAPE_QUEUE: &str = "shed_tape";

/// One sampler reading on the tape.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Sample {
    /// The offset of the reading from the start of the tape.
    pub at: Duration,
    /// The age of the oldest claimable task at that offset.
    pub age: Duration,
}

impl Sample {
    /// Builds a sample of `age` at offset `at`.
    #[must_use]
    pub const fn new(at: Duration, age: Duration) -> Self {
        Self { at, age }
    }
}

/// How a shed episode ended.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum EpisodeEnd {
    /// A sample at or below `clear_age` cleared the queue.
    Cleared,
    /// No sample arrived in time, so the stale state failed open.
    FailedOpen,
    /// The queue still sheds at the end of the tape.
    Open,
}

/// One period in which the gate sheds starts.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Episode {
    /// The offset of the sample that tripped the queue.
    pub tripped_at: Duration,
    /// The offset after which the gate admits starts again.
    ///
    /// A cleared episode ends at its clearing sample. A failed-open episode
    /// ends at the last fresh instant of its last state. An open episode has
    /// no end.
    pub ended_at: Option<Duration>,
    /// The cause of the end.
    pub end: EpisodeEnd,
    /// The highest sampled age inside the episode.
    pub peak_age: Duration,
}

impl Episode {
    /// The time the episode sheds, up to `tape_end` for an open episode.
    #[must_use]
    pub fn duration(&self, tape_end: Duration) -> Duration {
        self.ended_at
            .unwrap_or(tape_end)
            .saturating_sub(self.tripped_at)
    }
}

/// The result of one replay.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ShedReport {
    /// The policy of the replay.
    pub policy: LoadShedPolicy,
    /// The shed episodes, in tape order.
    pub episodes: Vec<Episode>,
    /// The number of starts that the gate refused.
    pub starts_shed: usize,
    /// The number of starts that the gate admitted.
    pub starts_admitted: usize,
    /// The last offset on the tape, over samples and starts.
    pub tape_end: Duration,
}

impl ShedReport {
    /// The number of trips.
    #[must_use]
    pub const fn trips(&self) -> usize {
        self.episodes.len()
    }

    /// The number of episodes that a sampler gap ended.
    #[must_use]
    pub fn failed_open(&self) -> usize {
        self.episodes
            .iter()
            .filter(|e| e.end == EpisodeEnd::FailedOpen)
            .count()
    }

    /// The total time the gate sheds, over every episode.
    #[must_use]
    pub fn shed_time(&self) -> Duration {
        self.episodes
            .iter()
            .map(|e| e.duration(self.tape_end))
            .sum()
    }

    /// The fraction of starts that the gate refused, or `None` with no start.
    #[must_use]
    pub fn shed_ratio(&self) -> Option<f64> {
        let total = self.starts_shed + self.starts_admitted;
        #[expect(
            clippy::cast_precision_loss,
            reason = "a start count stays far below 2^52"
        )]
        (total > 0).then(|| self.starts_shed as f64 / total as f64)
    }
}

/// Replays `samples` and `starts` through one shedder with `policy`.
///
/// `sample_interval` sets the stale bound, as in [`LoadShedConfig`]. The
/// config clamps it to its accepted range. Unsorted input is sorted first.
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
    let shedder = LoadShedder::new();
    shedder.configure(config);

    let mut samples = samples.to_vec();
    samples.sort_by_key(|s| s.at);
    let mut starts = starts.to_vec();
    starts.sort_unstable();
    let tape_end = samples
        .last()
        .map(|s| s.at)
        .into_iter()
        .chain(starts.last().copied())
        .max()
        .unwrap_or_default();

    let anchor = Instant::now();
    let mut tape = Tape::default();
    let mut next_start = starts.iter().peekable();
    for sample in &samples {
        while let Some(at) = next_start.next_if(|at| **at < sample.at) {
            tape.gate(&shedder, anchor, *at);
        }
        tape.expire(sample.at, stale_after);
        let transition = shedder.observe(TAPE_QUEUE, sample.age.as_secs_f64(), anchor + sample.at);
        tape.apply(*sample, transition);
    }
    for at in next_start {
        tape.gate(&shedder, anchor, *at);
    }
    tape.expire(tape_end, stale_after);

    ShedReport {
        policy,
        episodes: tape.episodes,
        starts_shed: tape.shed,
        starts_admitted: tape.admitted,
        tape_end,
    }
}

/// Replays one tape for each policy in `policies`, in order.
#[must_use]
pub fn sweep(
    policies: &[LoadShedPolicy],
    sample_interval: Duration,
    samples: &[Sample],
    starts: &[Duration],
) -> Vec<ShedReport> {
    policies
        .iter()
        .map(|policy| replay(*policy, sample_interval, samples, starts))
        .collect()
}

/// The running state of one replay.
#[derive(Debug, Default)]
struct Tape {
    episodes: Vec<Episode>,
    last_sample: Option<Duration>,
    shed: usize,
    admitted: usize,
}

impl Tape {
    /// The episode that still sheds, if any.
    fn open(&mut self) -> Option<&mut Episode> {
        self.episodes
            .last_mut()
            .filter(|e| e.end == EpisodeEnd::Open)
    }

    /// Asks the gate about one start at `at`.
    fn gate(&mut self, shedder: &LoadShedder, anchor: Instant, at: Duration) {
        if shedder.check(TAPE_QUEUE, anchor + at).is_some() {
            self.shed += 1;
        } else {
            self.admitted += 1;
        }
    }

    /// Closes the open episode if its state is stale at `now`.
    ///
    /// The gate holds a state while its age is at most `stale_after`. So the
    /// episode ends at the last sample plus `stale_after`.
    fn expire(&mut self, now: Duration, stale_after: Duration) {
        let Some(last) = self.last_sample else {
            return;
        };
        let fresh_until = last.saturating_add(stale_after);
        if now <= fresh_until {
            return;
        }
        if let Some(episode) = self.open() {
            episode.ended_at = Some(fresh_until);
            episode.end = EpisodeEnd::FailedOpen;
        }
    }

    /// Records one sample and the transition that it caused.
    fn apply(&mut self, sample: Sample, transition: Option<ShedTransition>) {
        self.last_sample = Some(sample.at);
        match transition {
            Some(ShedTransition::Tripped) => self.episodes.push(Episode {
                tripped_at: sample.at,
                ended_at: None,
                end: EpisodeEnd::Open,
                peak_age: sample.age,
            }),
            Some(ShedTransition::Cleared) => {
                if let Some(episode) = self.open() {
                    episode.ended_at = Some(sample.at);
                    episode.end = EpisodeEnd::Cleared;
                }
            }
            None => {
                if let Some(episode) = self.open() {
                    episode.peak_age = episode.peak_age.max(sample.age);
                }
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn s(n: u64) -> Duration {
        Duration::from_secs(n)
    }

    fn policy(trip: u64, clear: u64) -> LoadShedPolicy {
        LoadShedPolicy::new(s(trip), s(clear), s(5)).expect("valid policy")
    }

    /// One sample every `step` seconds from offset zero.
    fn trace(step: u64, ages: &[u64]) -> Vec<Sample> {
        ages.iter()
            .zip((0..).map(|i| s(i * step)))
            .map(|(age, at)| Sample::new(at, s(*age)))
            .collect()
    }

    fn every_second(end: u64) -> Vec<Duration> {
        (0..end).map(s).collect()
    }

    #[test]
    fn an_empty_tape_reports_nothing() {
        let report = replay(policy(60, 10), s(5), &[], &[]);
        assert_eq!(report.trips(), 0);
        assert_eq!(report.tape_end, Duration::ZERO);
        assert_eq!(report.shed_ratio(), None);
        assert_eq!(report.shed_time(), Duration::ZERO);
    }

    #[test]
    fn a_young_backlog_never_trips() {
        let samples = trace(5, &[0, 20, 59, 30, 0]);
        let report = replay(policy(60, 10), s(5), &samples, &every_second(25));
        assert_eq!(report.trips(), 0);
        assert_eq!(report.starts_shed, 0);
        assert_eq!(report.starts_admitted, 25);
        assert_eq!(report.shed_ratio(), Some(0.0));
    }

    #[test]
    fn the_trip_sample_itself_sheds_a_start_at_the_same_offset() {
        let samples = trace(5, &[0, 60]);
        let report = replay(policy(60, 10), s(5), &samples, &[s(5)]);
        assert_eq!(report.starts_shed, 1);
        assert_eq!(report.episodes[0].tripped_at, s(5));
    }

    #[test]
    fn hysteresis_holds_the_gate_shut_between_the_thresholds() {
        // The age falls under trip_age at 15 s but stays above clear_age.
        let samples = trace(5, &[0, 70, 80, 50, 30, 11, 10]);
        let report = replay(policy(60, 10), s(5), &samples, &[]);
        assert_eq!(report.trips(), 1);
        let episode = report.episodes[0];
        assert_eq!(episode.tripped_at, s(5));
        assert_eq!(episode.ended_at, Some(s(30)));
        assert_eq!(episode.end, EpisodeEnd::Cleared);
        assert_eq!(episode.peak_age, s(80));
        assert_eq!(report.shed_time(), s(25));
    }

    #[test]
    fn a_narrow_band_flaps_where_a_wide_band_holds() {
        let ages = [0, 61, 55, 61, 55, 61, 55, 0];
        let samples = trace(5, &ages);
        let reports = sweep(&[policy(60, 56), policy(60, 10)], s(5), &samples, &[]);
        assert_eq!(reports[0].trips(), 3);
        assert_eq!(reports[1].trips(), 1);
        assert_eq!(reports[1].episodes[0].ended_at, Some(s(35)));
    }

    #[test]
    fn a_sampler_gap_fails_open_at_the_stale_bound() {
        // The interval is 5 s, so a state stays fresh for 20 s.
        let samples = vec![Sample::new(s(0), s(90)), Sample::new(s(60), s(90))];
        let starts = [s(20), s(21), s(59)];
        let report = replay(policy(60, 10), s(5), &samples, &starts);
        assert_eq!(report.trips(), 2);
        let first = report.episodes[0];
        assert_eq!(first.end, EpisodeEnd::FailedOpen);
        assert_eq!(first.ended_at, Some(s(20)));
        assert_eq!(report.failed_open(), 1);
        // The start at 20 s still sees a fresh state. Later ones do not.
        assert_eq!(report.starts_shed, 1);
        assert_eq!(report.starts_admitted, 2);
        assert_eq!(report.episodes[1].tripped_at, s(60));
        assert_eq!(report.episodes[1].end, EpisodeEnd::Open);
    }

    #[test]
    fn a_gap_fails_open_at_the_end_of_the_tape() {
        let samples = vec![Sample::new(s(0), s(90))];
        let report = replay(policy(60, 10), s(5), &samples, &every_second(30));
        assert_eq!(report.episodes[0].end, EpisodeEnd::FailedOpen);
        assert_eq!(report.starts_shed, 21);
        assert_eq!(report.starts_admitted, 9);
    }

    #[test]
    fn a_shedding_queue_at_the_tape_end_stays_open() {
        let samples = trace(5, &[0, 70, 80]);
        let report = replay(policy(60, 10), s(5), &samples, &[]);
        let episode = report.episodes[0];
        assert_eq!(episode.end, EpisodeEnd::Open);
        assert_eq!(episode.ended_at, None);
        assert_eq!(report.shed_time(), s(5));
    }

    #[test]
    fn the_config_clamps_a_tiny_sample_interval() {
        // A zero interval clamps to 1 s, so a state stays fresh for 4 s.
        let samples = vec![Sample::new(s(0), s(90))];
        let report = replay(policy(60, 10), Duration::ZERO, &samples, &every_second(10));
        assert_eq!(report.episodes[0].ended_at, Some(s(4)));
        assert_eq!(report.starts_shed, 5);
    }

    #[test]
    fn unsorted_input_replays_in_tape_order() {
        let mut samples = trace(5, &[0, 70, 80, 0]);
        samples.reverse();
        let mut starts = every_second(20);
        starts.reverse();
        let sorted = replay(
            policy(60, 10),
            s(5),
            &trace(5, &[0, 70, 80, 0]),
            &every_second(20),
        );
        let shuffled = replay(policy(60, 10), s(5), &samples, &starts);
        assert_eq!(sorted, shuffled);
        assert_eq!(shuffled.starts_shed, 10);
    }

    #[test]
    fn the_shed_ratio_counts_refused_starts() {
        let samples = trace(10, &[0, 70, 0]);
        let report = replay(policy(60, 10), s(5), &samples, &every_second(20));
        assert_eq!(report.starts_shed, 10);
        assert_eq!(report.shed_ratio(), Some(0.5));
    }
}
