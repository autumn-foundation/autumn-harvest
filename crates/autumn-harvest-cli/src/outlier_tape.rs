//! Outlier tape: replay a fleet task trace through the real gray-failure check.
//!
//! The worker outlier check (issue #1815) flags a worker that fails or slows
//! down while its peers stay healthy. Each worker keeps a rolling
//! [`TaskOutcomeWindow`], and each heartbeat compares the window with the
//! peer median through [`detect_outliers`]. The thresholds trade speed for
//! noise. A low `min_samples` flags a sick worker sooner. It can also flag a
//! healthy worker on a few unlucky tasks. A long window holds a healed worker
//! in the flagged state for longer.
//!
//! This module answers one question for an operator: what would this config
//! have flagged in this trace of task outcomes, and when?
//!
//! ## Model
//!
//! - A tape is a list of task outcomes. Each one names its worker, its end
//!   time, its result and its latency.
//! - A worker joins the fleet with its first outcome. It stays in the fleet
//!   to the end of the tape.
//! - A check runs at each heartbeat, from one interval after the start of
//!   the tape. The last check is the first heartbeat at or after the last
//!   outcome. An outcome at the time of a check lands before the check.
//!
//! The replay drives the production window and the production check, not a
//! copy of their rules. So the tape shows the real eviction by age and by
//! capacity, the real `min_samples` gate and the real peer medians.
//!
//! ## Example
//!
//! ```rust
//! use std::time::Duration;
//! use autumn_harvest::worker_outlier::OutlierDimension;
//! use autumn_harvest_cli::outlier_tape::{TapeConfig, TaskOutcome, replay};
//!
//! let ms = Duration::from_millis;
//! let mut tape = Vec::new();
//! for i in 0..30 {
//!     let at = ms(100 * i);
//!     tape.push(TaskOutcome::new("w-1", at, false, ms(20)));
//!     tape.push(TaskOutcome::new("w-2", at, false, ms(20)));
//!     // From 1 s on, w-3 fails every task.
//!     tape.push(TaskOutcome::new("w-3", at, i >= 10, ms(20)));
//! }
//! let report = replay(&tape, &TapeConfig::default());
//! assert_eq!(report.flagged_workers(), vec!["w-3"]);
//! let episode = &report.episodes[0];
//! assert_eq!(episode.dimensions, vec![OutlierDimension::FailureRatio]);
//! assert!(episode.cleared_at.is_none());
//! ```
//!
//! The module is pure. It sends no SQL, and its results do not depend on the
//! clock. It reads the clock once, only to anchor the tape offsets.

use std::collections::BTreeMap;
use std::time::{Duration, Instant};

use autumn_harvest::worker_outlier::{
    DEFAULT_WINDOW_CAPACITY, OutlierConfig, OutlierDimension, TaskOutcomeWindow, WorkerTaskStats,
    detect_outliers, window_max_age,
};

/// The shortest heartbeat interval of a replay. A zero interval would never
/// advance the check clock.
const MIN_HEARTBEAT: Duration = Duration::from_millis(1);

/// One task outcome of the tape.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TaskOutcome {
    /// The worker that ran the task.
    pub worker_id: String,
    /// The time at which the task ended, from the start of the tape.
    pub at: Duration,
    /// `true` when the task failed.
    pub failed: bool,
    /// The task latency.
    pub latency: Duration,
}

impl TaskOutcome {
    /// Construct the outcome of one task on `worker_id` that ends at `at`.
    #[must_use]
    pub fn new(
        worker_id: impl Into<String>,
        at: Duration,
        failed: bool,
        latency: Duration,
    ) -> Self {
        Self {
            worker_id: worker_id.into(),
            at,
            failed,
            latency,
        }
    }
}

/// The knobs of one replay.
#[derive(Debug, Clone, PartialEq)]
pub struct TapeConfig {
    /// The heartbeat interval. A check runs at each heartbeat.
    pub heartbeat: Duration,
    /// The most samples that one worker window keeps.
    pub window_capacity: usize,
    /// The oldest sample that one worker window keeps.
    pub window_max_age: Duration,
    /// The thresholds of the check.
    pub outlier: OutlierConfig,
}

impl TapeConfig {
    /// The production window of a worker that heartbeats every `heartbeat`.
    #[must_use]
    pub fn for_heartbeat(heartbeat: Duration, outlier: OutlierConfig) -> Self {
        Self {
            heartbeat,
            window_capacity: DEFAULT_WINDOW_CAPACITY,
            window_max_age: window_max_age(heartbeat),
            outlier,
        }
    }
}

impl Default for TapeConfig {
    /// A 10 s heartbeat with the production window and thresholds.
    fn default() -> Self {
        Self::for_heartbeat(Duration::from_secs(10), OutlierConfig::default())
    }
}

/// One period in which the check flagged one worker.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct OutlierEpisode {
    /// The flagged worker.
    pub worker_id: String,
    /// The time of the first check that flagged the worker.
    pub flagged_at: Duration,
    /// The time of the first check that no longer flagged the worker.
    ///
    /// It is `None` when the worker is still flagged at the end of the tape.
    pub cleared_at: Option<Duration>,
    /// Each dimension that any check of the episode flagged, in the order of
    /// [`OutlierDimension::ALL`].
    pub dimensions: Vec<OutlierDimension>,
    /// The number of checks that flagged the worker.
    pub checks: u32,
    /// The worker stats at the first flagging check.
    pub first_stats: WorkerTaskStats,
}

/// The result of one replay.
#[derive(Debug, Clone, PartialEq)]
pub struct OutlierTapeReport {
    /// The config that the replay used, after the heartbeat clamp.
    pub config: TapeConfig,
    /// The time of each check, in order.
    pub checks: Vec<Duration>,
    /// Each episode, ordered by flag time, then by worker id.
    pub episodes: Vec<OutlierEpisode>,
}

impl OutlierTapeReport {
    /// Each worker that the check flagged at least once, sorted and unique.
    #[must_use]
    pub fn flagged_workers(&self) -> Vec<&str> {
        let mut workers: Vec<&str> = self.episodes.iter().map(|e| e.worker_id.as_str()).collect();
        workers.sort_unstable();
        workers.dedup();
        workers
    }

    /// The time at which the check first flagged `worker_id`, if it did.
    #[must_use]
    pub fn first_flag(&self, worker_id: &str) -> Option<Duration> {
        self.episodes
            .iter()
            .filter(|e| e.worker_id == worker_id)
            .map(|e| e.flagged_at)
            .min()
    }

    /// The time from `onset` to the first flag of `worker_id` at or after
    /// `onset`. It is `None` when the check never flagged it after `onset`.
    ///
    /// Use it with the known start of a fault to read the detection delay.
    #[must_use]
    pub fn detection_delay(&self, worker_id: &str, onset: Duration) -> Option<Duration> {
        self.episodes
            .iter()
            .filter(|e| e.worker_id == worker_id && e.flagged_at >= onset)
            .map(|e| e.flagged_at.saturating_sub(onset))
            .min()
    }

    /// The number of episodes. One worker can have several.
    #[must_use]
    pub const fn flags(&self) -> usize {
        self.episodes.len()
    }
}

/// Replay `tape` through the production window and check under `config`.
///
/// The tape does not need to be sorted. A zero heartbeat becomes 1 ms.
#[must_use]
pub fn replay(tape: &[TaskOutcome], config: &TapeConfig) -> OutlierTapeReport {
    let mut config = config.clone();
    config.heartbeat = config.heartbeat.max(MIN_HEARTBEAT);
    let mut ordered: Vec<&TaskOutcome> = tape.iter().collect();
    ordered.sort_by_key(|o| o.at);

    let anchor = Instant::now();
    let mut windows: BTreeMap<&str, TaskOutcomeWindow> = BTreeMap::new();
    let mut open: BTreeMap<String, OutlierEpisode> = BTreeMap::new();
    let mut episodes = Vec::new();
    let mut checks = Vec::new();
    let mut next = 0;
    let end = ordered.last().map(|o| o.at);
    let mut check = config.heartbeat;

    while let Some(end) = end {
        while let Some(outcome) = ordered.get(next).filter(|o| o.at <= check) {
            windows
                .entry(outcome.worker_id.as_str())
                .or_insert_with(|| {
                    TaskOutcomeWindow::new(config.window_capacity, config.window_max_age)
                })
                .record_at(anchor + outcome.at, outcome.failed, outcome.latency);
            next += 1;
        }
        let fleet: Vec<(String, WorkerTaskStats)> = windows
            .iter()
            .map(|(id, window)| ((*id).to_owned(), window.snapshot_at(anchor + check)))
            .collect();
        let flagged = detect_outliers(&fleet, &config.outlier);
        apply_check(check, &flagged, &mut open, &mut episodes);
        checks.push(check);
        if check >= end {
            break;
        }
        check = check.saturating_add(config.heartbeat);
    }

    episodes.extend(open.into_values());
    episodes.sort_by(|a, b| {
        a.flagged_at
            .cmp(&b.flagged_at)
            .then_with(|| a.worker_id.cmp(&b.worker_id))
    });
    OutlierTapeReport {
        config,
        checks,
        episodes,
    }
}

/// Open, extend or close the episodes after the check at `at`.
fn apply_check(
    at: Duration,
    flagged: &[autumn_harvest::worker_outlier::WorkerOutlier],
    open: &mut BTreeMap<String, OutlierEpisode>,
    closed: &mut Vec<OutlierEpisode>,
) {
    let cleared: Vec<String> = open
        .keys()
        .filter(|id| !flagged.iter().any(|f| &f.worker_id == *id))
        .cloned()
        .collect();
    for id in cleared {
        if let Some(mut episode) = open.remove(&id) {
            episode.cleared_at = Some(at);
            closed.push(episode);
        }
    }
    for outlier in flagged {
        let episode = open
            .entry(outlier.worker_id.clone())
            .or_insert_with(|| OutlierEpisode {
                worker_id: outlier.worker_id.clone(),
                flagged_at: at,
                cleared_at: None,
                dimensions: Vec::new(),
                checks: 0,
                first_stats: outlier.stats,
            });
        episode.checks += 1;
        episode.dimensions = OutlierDimension::ALL
            .into_iter()
            .filter(|d| episode.dimensions.contains(d) || outlier.dimensions.contains(d))
            .collect();
    }
}

/// Replay one tape for each config in `outliers`, with the window of `base`.
///
/// An operator can then compare the thresholds on one real trace.
#[must_use]
pub fn sweep(
    tape: &[TaskOutcome],
    base: &TapeConfig,
    outliers: &[OutlierConfig],
) -> Vec<OutlierTapeReport> {
    outliers
        .iter()
        .map(|outlier| {
            let config = TapeConfig {
                outlier: outlier.clone(),
                ..base.clone()
            };
            replay(tape, &config)
        })
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    fn ms(n: u64) -> Duration {
        Duration::from_millis(n)
    }

    fn s(n: u64) -> Duration {
        Duration::from_secs(n)
    }

    /// Each worker in `workers` ends one task every 100 ms for `seconds`.
    /// `sick` decides, from the worker and the time, whether the task fails
    /// and how long it takes.
    fn fleet(
        workers: &[&str],
        seconds: u64,
        sick: impl Fn(&str, Duration) -> (bool, Duration),
    ) -> Vec<TaskOutcome> {
        let mut tape = Vec::new();
        for i in 0..seconds * 10 {
            let at = ms(100 * i);
            for worker in workers {
                let (failed, latency) = sick(worker, at);
                tape.push(TaskOutcome::new(*worker, at, failed, latency));
            }
        }
        tape
    }

    fn config(heartbeat: u64, max_age: u64) -> TapeConfig {
        TapeConfig {
            heartbeat: s(heartbeat),
            window_capacity: DEFAULT_WINDOW_CAPACITY,
            window_max_age: s(max_age),
            outlier: OutlierConfig::default(),
        }
    }

    #[test]
    fn an_empty_tape_reports_nothing() {
        let report = replay(&[], &TapeConfig::default());
        assert_eq!(report.checks, Vec::<Duration>::new());
        assert_eq!(report.episodes, Vec::new());
        assert_eq!(report.flagged_workers(), Vec::<&str>::new());
    }

    #[test]
    fn a_healthy_fleet_flags_no_worker() {
        let tape = fleet(&["a", "b", "c"], 60, |_, _| (false, ms(30)));
        let report = replay(&tape, &config(5, 30));
        assert_eq!(report.flags(), 0);
        assert_eq!(report.checks.first(), Some(&s(5)));
        assert_eq!(report.checks.last(), Some(&s(60)));
    }

    #[test]
    fn a_fleet_wide_fault_flags_no_worker() {
        let tape = fleet(&["a", "b", "c"], 60, |_, at| (at >= s(10), ms(30)));
        assert_eq!(replay(&tape, &config(5, 30)).flags(), 0);
    }

    #[test]
    fn a_failing_worker_is_flagged_and_clears_after_it_heals() {
        // c fails every task from 10 s to 20 s.
        let tape = fleet(&["a", "b", "c"], 80, |w, at| {
            (w == "c" && at >= s(10) && at < s(20), ms(30))
        });
        let report = replay(&tape, &config(5, 30));
        assert_eq!(report.flagged_workers(), vec!["c"]);
        assert_eq!(report.flags(), 1);
        let episode = &report.episodes[0];
        assert_eq!(episode.dimensions, vec![OutlierDimension::FailureRatio]);
        assert_eq!(episode.flagged_at, s(15));
        assert_eq!(report.detection_delay("c", s(10)), Some(s(5)));
        // The ratio falls below 20 % once enough healthy samples land, or the
        // bad samples age out of the 30 s window.
        let cleared = episode.cleared_at.expect("the episode clears");
        assert!(cleared > s(20) && cleared <= s(50), "{cleared:?}");
        assert!(episode.first_stats.failures > 0);
    }

    #[test]
    fn a_slow_worker_is_flagged_on_latency() {
        let tape = fleet(&["a", "b", "c"], 30, |w, at| {
            let slow = w == "b" && at >= s(10);
            (false, if slow { ms(900) } else { ms(30) })
        });
        let report = replay(&tape, &config(5, 300));
        assert_eq!(report.flagged_workers(), vec!["b"]);
        assert_eq!(
            report.episodes[0].dimensions,
            vec![OutlierDimension::LatencyP99]
        );
        assert_eq!(report.episodes[0].cleared_at, None);
    }

    #[test]
    fn a_long_window_holds_a_healed_worker_longer() {
        let tape = fleet(&["a", "b", "c"], 200, |w, at| {
            (w == "c" && at >= s(10) && at < s(20), ms(30))
        });
        let short = replay(&tape, &config(5, 30));
        let long = replay(&tape, &config(5, 300));
        let cleared = |r: &OutlierTapeReport| r.episodes[0].cleared_at.unwrap_or(Duration::MAX);
        assert!(cleared(&short) < cleared(&long));
    }

    #[test]
    fn min_samples_gates_the_first_flag() {
        // c fails every task from the start, at one task per 100 ms.
        let tape = fleet(&["a", "b", "c"], 20, |w, _| (w == "c", ms(30)));
        let eager = OutlierConfig {
            min_samples: 5,
            ..OutlierConfig::default()
        };
        let patient = OutlierConfig {
            min_samples: 150,
            ..OutlierConfig::default()
        };
        let reports = sweep(&tape, &config(1, 300), &[eager, patient]);
        assert_eq!(reports[0].first_flag("c"), Some(s(1)));
        assert_eq!(reports[1].first_flag("c"), Some(s(15)));
    }

    #[test]
    fn too_few_peers_flags_no_worker() {
        let tape = fleet(&["a", "b"], 30, |w, _| (w == "b", ms(30)));
        assert_eq!(replay(&tape, &config(5, 300)).flags(), 0);
    }

    #[test]
    fn a_flapping_worker_has_several_episodes() {
        // c fails in two bursts with a long healthy gap between them.
        let tape = fleet(&["a", "b", "c"], 120, |w, at| {
            let burst = (at >= s(10) && at < s(20)) || (at >= s(80) && at < s(90));
            (w == "c" && burst, ms(30))
        });
        let report = replay(&tape, &config(5, 20));
        assert_eq!(report.flags(), 2);
        assert_eq!(report.first_flag("c"), Some(s(15)));
        assert_eq!(report.detection_delay("c", s(80)), Some(s(5)));
        assert_eq!(report.detection_delay("c", s(121)), None);
    }

    #[test]
    fn unsorted_input_replays_in_time_order() {
        let tape = fleet(&["a", "b", "c"], 40, |w, at| {
            (w == "c" && at >= s(10), ms(30))
        });
        let mut reversed = tape.clone();
        reversed.reverse();
        let cfg = config(5, 30);
        assert_eq!(replay(&tape, &cfg), replay(&reversed, &cfg));
    }

    #[test]
    fn a_zero_heartbeat_is_clamped() {
        let tape = [TaskOutcome::new("a", ms(3), false, ms(1))];
        let report = replay(&tape, &config(0, 30));
        assert_eq!(report.config.heartbeat, MIN_HEARTBEAT);
        assert_eq!(report.checks, vec![ms(1), ms(2), ms(3)]);
    }

    #[test]
    fn the_last_check_covers_the_last_outcome() {
        let tape = [TaskOutcome::new("a", ms(10_001), false, ms(1))];
        let report = replay(&tape, &TapeConfig::default());
        assert_eq!(report.checks, vec![s(10), s(20)]);
    }

    #[test]
    fn the_default_config_mirrors_production() {
        let cfg = TapeConfig::default();
        assert_eq!(cfg.window_capacity, DEFAULT_WINDOW_CAPACITY);
        assert_eq!(cfg.window_max_age, window_max_age(s(10)));
        assert_eq!(cfg.outlier, OutlierConfig::default());
    }
}
