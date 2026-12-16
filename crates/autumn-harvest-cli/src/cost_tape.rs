//! Cost tape: replay a cost-signal trace through a real cost hold.
//!
//! A [`CostHold`] holds deferrable activity types while a cost signal is
//! high, such as grid carbon intensity or a power price. Two questions decide
//! whether a threshold is any good, and nothing answers them before deploy:
//!
//! - How much cost does the hold move out of the expensive windows?
//! - How many held tasks does it lose? A `schedule_to_start` timer keeps
//!   running during a hold, so a window longer than the deadline fails the
//!   task. A signal that never falls strands a task with no deadline.
//!
//! This module answers both for one trace of signal values and one trace of
//! task arrivals. [`replay`] runs one threshold. [`sweep`] runs a list of
//! thresholds, and [`best`] picks the one that saves the most and loses no
//! task.
//!
//! ## Model
//!
//! - A tape is a list of signal samples and a list of task arrivals.
//! - A sample holds its value until the next sample. A sample at the same
//!   time as an arrival lands first.
//! - The signal is high while its value is above the threshold. It is also
//!   high before the first sample. That matches `[cost] defer_threshold` of
//!   the autumn plugin, which holds work until the first value arrives.
//! - A worker claims a held task at its arrival, then once every `poll`. The
//!   first claim that sees a low signal runs the task. A `poll` of zero
//!   claims at the exact instant that the signal falls.
//! - A task runs in no time, so its cost is the signal value at its claim.
//! - A held task whose wait would exceed `schedule_to_start` times out at
//!   its deadline. A wait equal to the deadline runs.
//! - A task of a type that the hold does not cover runs at its arrival.
//!
//! The replay asks the production [`CostHold`] for each claim, through
//! [`CostHold::is_deferrable`] and [`CostHold::holds`]. So the tape shows the
//! real type match of the worker. The threshold rule above is the only part
//! that the tape restates.
//!
//! ## Example
//!
//! ```rust
//! use std::time::Duration;
//! use autumn_harvest_cli::cost_tape::{CostTape, Outcome, Task, periodic_samples, replay};
//!
//! let hour = Duration::from_secs(3600);
//! // Grid carbon intensity in g/kWh, one sample each hour.
//! let samples = periodic_samples(hour, &[520.0, 480.0, 310.0, 290.0]);
//! let tasks = [Task::new(Duration::ZERO, "train_model")];
//! let tape = CostTape::new(400.0, ["train_model"]);
//! let report = replay(&tape, &samples, &tasks).unwrap();
//! // The task waits two hours and runs at 310 g/kWh, not at 520 g/kWh.
//! assert_eq!(report.steps[0].outcome, Outcome::Ran { at: 2 * hour, cost: Some(310.0) });
//! assert_eq!(report.avoided_cost(), 210.0);
//! ```
//!
//! The module is pure. It sends no SQL and reads no clock.

use std::sync::{Arc, Mutex, PoisonError};
use std::time::Duration;

use autumn_harvest::cost_hold::CostHold;

/// One signal sample of the tape.
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct SignalSample {
    /// The sample time, from the start of the tape.
    pub at: Duration,
    /// The signal value from that time until the next sample.
    pub value: f64,
}

impl SignalSample {
    /// Construct a sample of `value` taken at `at`.
    #[must_use]
    pub const fn new(at: Duration, value: f64) -> Self {
        Self { at, value }
    }
}

/// One task arrival of the tape.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Task {
    /// The time at which the task becomes claimable.
    pub at: Duration,
    /// The activity type name of the task.
    pub activity: String,
}

impl Task {
    /// Construct a task of `activity` that arrives at `at`.
    #[must_use]
    pub fn new(at: Duration, activity: impl Into<String>) -> Self {
        Self {
            at,
            activity: activity.into(),
        }
    }
}

/// The settings of one replay.
#[derive(Debug, Clone)]
pub struct CostTape {
    /// The signal is high while its value is above this threshold.
    pub threshold: f64,
    /// The activity types that the hold covers.
    pub activities: Vec<String>,
    /// The time between two claims of one held task.
    pub poll: Duration,
    /// The start deadline of a held task, if any.
    pub schedule_to_start: Option<Duration>,
}

impl CostTape {
    /// Hold `activities` above `threshold`, with a zero poll and no deadline.
    #[must_use]
    pub fn new<I, S>(threshold: f64, activities: I) -> Self
    where
        I: IntoIterator<Item = S>,
        S: Into<String>,
    {
        Self {
            threshold,
            activities: activities.into_iter().map(Into::into).collect(),
            poll: Duration::ZERO,
            schedule_to_start: None,
        }
    }

    /// Claim a held task once every `poll`.
    #[must_use]
    pub const fn with_poll(mut self, poll: Duration) -> Self {
        self.poll = poll;
        self
    }

    /// Fail a held task whose wait exceeds `deadline`.
    #[must_use]
    pub const fn with_schedule_to_start(mut self, deadline: Duration) -> Self {
        self.schedule_to_start = Some(deadline);
        self
    }

    /// The same settings with another threshold.
    #[must_use]
    pub fn at_threshold(&self, threshold: f64) -> Self {
        Self {
            threshold,
            ..self.clone()
        }
    }
}

/// What happened to one task.
#[derive(Debug, Clone, Copy, PartialEq)]
pub enum Outcome {
    /// The task ran at `at`. Its cost is the signal value at that time, or
    /// `None` before the first sample.
    Ran {
        /// The claim time.
        at: Duration,
        /// The signal value at the claim time.
        cost: Option<f64>,
    },
    /// The `schedule_to_start` timer fired at `at` while the hold held it.
    TimedOut {
        /// The deadline of the task.
        at: Duration,
    },
    /// The signal never fell after the arrival, so the task never ran.
    ///
    /// Only a task with no `schedule_to_start` ends here. With a deadline,
    /// the timeout scanner still expires the task, so it times out.
    Stranded,
}

/// One task of the replay.
#[derive(Debug, Clone, PartialEq)]
pub struct TaskStep {
    /// The arrival time of the task.
    pub arrived: Duration,
    /// The activity type name of the task.
    pub activity: String,
    /// `true` when the hold covers the type of the task.
    pub deferrable: bool,
    /// The signal value at the arrival. A task with no hold would pay it.
    pub arrival_cost: Option<f64>,
    /// What happened to the task.
    pub outcome: Outcome,
}

impl TaskStep {
    /// The wait from the arrival to the claim, for a task that ran.
    #[must_use]
    pub const fn wait(&self) -> Option<Duration> {
        match self.outcome {
            Outcome::Ran { at, .. } => Some(at.saturating_sub(self.arrived)),
            Outcome::TimedOut { .. } | Outcome::Stranded => None,
        }
    }

    /// The cost at the arrival and the cost at the claim.
    ///
    /// It is `None` unless the task ran and both values are known.
    fn priced(&self) -> Option<(f64, f64)> {
        match self.outcome {
            Outcome::Ran {
                cost: Some(run), ..
            } => self.arrival_cost.map(|arrival| (arrival, run)),
            _ => None,
        }
    }
}

/// One period in which the signal is high.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct HoldWindow {
    /// The time at which the signal rose.
    pub start: Duration,
    /// The time at which the signal fell, or `None` at the end of the tape.
    pub end: Option<Duration>,
}

impl HoldWindow {
    /// The length of a closed window, or `None` for an open one.
    #[must_use]
    pub fn duration(&self) -> Option<Duration> {
        self.end.map(|end| end.saturating_sub(self.start))
    }
}

/// The result of one replay.
#[derive(Debug, Clone, PartialEq)]
pub struct CostReport {
    /// The threshold that the replay used.
    pub threshold: f64,
    /// Each high window of the signal in time order.
    pub windows: Vec<HoldWindow>,
    /// Each task in arrival order.
    pub steps: Vec<TaskStep>,
}

impl CostReport {
    /// The tasks that ran.
    #[must_use]
    pub fn ran(&self) -> usize {
        self.count(|o| matches!(o, Outcome::Ran { .. }))
    }

    /// The held tasks that `schedule_to_start` failed.
    #[must_use]
    pub fn timed_out(&self) -> usize {
        self.count(|o| matches!(o, Outcome::TimedOut { .. }))
    }

    /// The held tasks that never ran.
    #[must_use]
    pub fn stranded(&self) -> usize {
        self.count(|o| matches!(o, Outcome::Stranded))
    }

    /// The tasks that the hold lost: timed out or stranded.
    #[must_use]
    pub fn lost(&self) -> usize {
        self.steps.len() - self.ran()
    }

    /// The tasks that ran later than their arrival.
    #[must_use]
    pub fn deferred(&self) -> usize {
        self.steps
            .iter()
            .filter(|step| step.wait().is_some_and(|wait| !wait.is_zero()))
            .count()
    }

    /// The longest wait of a task that ran.
    #[must_use]
    pub fn max_wait(&self) -> Duration {
        self.steps
            .iter()
            .filter_map(TaskStep::wait)
            .max()
            .unwrap_or_default()
    }

    /// The longest closed high window. An open window does not count.
    #[must_use]
    pub fn longest_window(&self) -> Duration {
        self.windows
            .iter()
            .filter_map(HoldWindow::duration)
            .max()
            .unwrap_or_default()
    }

    /// The summed arrival cost of each task that ran with a known cost.
    ///
    /// It is what those tasks would pay with no hold.
    #[must_use]
    pub fn baseline_cost(&self) -> f64 {
        self.steps
            .iter()
            .filter_map(TaskStep::priced)
            .map(|(arrival, _)| arrival)
            .sum()
    }

    /// The summed claim cost of the same tasks as [`Self::baseline_cost`].
    #[must_use]
    pub fn held_cost(&self) -> f64 {
        self.steps
            .iter()
            .filter_map(TaskStep::priced)
            .map(|(_, run)| run)
            .sum()
    }

    /// The cost that the hold moved out of the expensive windows.
    #[must_use]
    pub fn avoided_cost(&self) -> f64 {
        self.baseline_cost() - self.held_cost()
    }

    /// The avoided cost as a share of the baseline, or zero for a zero
    /// baseline.
    #[must_use]
    pub fn saving(&self) -> f64 {
        let baseline = self.baseline_cost();
        if baseline == 0.0 {
            0.0
        } else {
            self.avoided_cost() / baseline
        }
    }

    fn count(&self, pick: impl Fn(&Outcome) -> bool) -> usize {
        self.steps.iter().filter(|step| pick(&step.outcome)).count()
    }
}

/// Why a replay refused its input.
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
pub enum CostTapeError {
    /// The threshold is NaN or infinite.
    #[error("the threshold must be a finite number")]
    NonFiniteThreshold,
    /// A sample value is NaN or infinite.
    #[error("the sample at {at:?} has a value that is not a finite number")]
    NonFiniteSample {
        /// The time of the sample.
        at: Duration,
    },
}

/// Replay `samples` and `tasks` through one hold with `tape`.
///
/// The samples and the tasks may come in any order. The replay sorts them
/// first. Two samples at one time keep the later one in the input.
///
/// # Errors
///
/// Returns [`CostTapeError`] for a threshold or a sample value that is not a
/// finite number.
pub fn replay(
    tape: &CostTape,
    samples: &[SignalSample],
    tasks: &[Task],
) -> Result<CostReport, CostTapeError> {
    if !tape.threshold.is_finite() {
        return Err(CostTapeError::NonFiniteThreshold);
    }
    if let Some(bad) = samples.iter().find(|s| !s.value.is_finite()) {
        return Err(CostTapeError::NonFiniteSample { at: bad.at });
    }
    let signal = Signal::new(tape.threshold, samples);
    let current = Arc::new(Mutex::new(None::<f64>));
    let source = Arc::clone(&current);
    let threshold = tape.threshold;
    let hold = CostHold::new(
        move || {
            let value = *source.lock().unwrap_or_else(PoisonError::into_inner);
            value.is_none_or(|v| v > threshold)
        },
        tape.activities.iter().cloned(),
    );
    let mut ordered: Vec<&Task> = tasks.iter().collect();
    ordered.sort_by_key(|task| task.at);
    let steps = ordered
        .into_iter()
        .map(|task| {
            let deferrable = hold.is_deferrable(&task.activity);
            let arrival_cost = signal.value_at(task.at);
            let outcome = if deferrable {
                claim(tape, &signal, &hold, &current, task.at)
            } else {
                Outcome::Ran {
                    at: task.at,
                    cost: arrival_cost,
                }
            };
            TaskStep {
                arrived: task.at,
                activity: task.activity.clone(),
                deferrable,
                arrival_cost,
                outcome,
            }
        })
        .collect();
    Ok(CostReport {
        threshold: tape.threshold,
        windows: signal.windows(),
        steps,
    })
}

/// Replay one tape for each threshold in `thresholds`, in input order.
///
/// # Errors
///
/// Returns the first [`CostTapeError`] of any replay.
pub fn sweep(
    tape: &CostTape,
    thresholds: &[f64],
    samples: &[SignalSample],
    tasks: &[Task],
) -> Result<Vec<CostReport>, CostTapeError> {
    thresholds
        .iter()
        .map(|&threshold| replay(&tape.at_threshold(threshold), samples, tasks))
        .collect()
}

/// The report that avoids the most cost and loses no task.
///
/// A tie keeps the first report. It is `None` when every report loses a task.
#[must_use]
pub fn best(reports: &[CostReport]) -> Option<&CostReport> {
    reports.iter().filter(|report| report.lost() == 0).fold(
        None,
        |best: Option<&CostReport>, report| match best {
            Some(kept) if kept.avoided_cost() >= report.avoided_cost() => Some(kept),
            _ => Some(report),
        },
    )
}

/// Build samples of `values`, one every `every`, from time zero.
#[must_use]
pub fn periodic_samples(every: Duration, values: &[f64]) -> Vec<SignalSample> {
    let mut at = Duration::ZERO;
    values
        .iter()
        .map(|&value| {
            let sample = SignalSample::new(at, value);
            at = at.saturating_add(every);
            sample
        })
        .collect()
}

/// Find the claim of one held task that arrives at `arrived`.
///
/// Each loop moves past at least one high sample, so the loop ends.
fn claim(
    tape: &CostTape,
    signal: &Signal,
    hold: &CostHold,
    current: &Mutex<Option<f64>>,
    arrived: Duration,
) -> Outcome {
    let mut at = arrived;
    loop {
        let value = signal.value_at(at);
        *current.lock().unwrap_or_else(PoisonError::into_inner) = value;
        let wait = at.saturating_sub(arrived);
        if let Some(deadline) = tape.schedule_to_start
            && wait > deadline
        {
            return Outcome::TimedOut {
                at: arrived.saturating_add(deadline),
            };
        }
        if !hold.holds() {
            return Outcome::Ran { at, cost: value };
        }
        let Some(fall) = signal.next_low_after(at) else {
            return tape
                .schedule_to_start
                .map_or(Outcome::Stranded, |deadline| Outcome::TimedOut {
                    at: arrived.saturating_add(deadline),
                });
        };
        at = next_poll(arrived, fall, tape.poll);
    }
}

/// The first claim at or after `fall` on the poll grid that starts at
/// `arrived`.
fn next_poll(arrived: Duration, fall: Duration, poll: Duration) -> Duration {
    if poll.is_zero() {
        return fall;
    }
    let gap = fall.saturating_sub(arrived).as_nanos();
    let step = poll.as_nanos();
    let polls = gap.div_ceil(step);
    let offset = polls.saturating_mul(step);
    let offset = u64::try_from(offset).map_or(Duration::MAX, Duration::from_nanos);
    arrived.saturating_add(offset)
}

/// The sorted signal trace with the threshold applied.
struct Signal {
    /// Sorted by time, one sample for each time.
    samples: Vec<SignalSample>,
    /// For each sample index, the index of the first low sample at or after
    /// it.
    next_low: Vec<Option<usize>>,
    threshold: f64,
}

impl Signal {
    fn new(threshold: f64, samples: &[SignalSample]) -> Self {
        let mut sorted = samples.to_vec();
        sorted.sort_by_key(|sample| sample.at);
        let mut samples: Vec<SignalSample> = Vec::with_capacity(sorted.len());
        for sample in sorted {
            match samples.last_mut() {
                Some(last) if last.at == sample.at => *last = sample,
                _ => samples.push(sample),
            }
        }
        let mut next_low = vec![None; samples.len()];
        let mut later = None;
        for (index, sample) in samples.iter().enumerate().rev() {
            if sample.value <= threshold {
                later = Some(index);
            }
            next_low[index] = later;
        }
        Self {
            samples,
            next_low,
            threshold,
        }
    }

    /// The value at `at`, or `None` before the first sample.
    fn value_at(&self, at: Duration) -> Option<f64> {
        let index = self.samples.partition_point(|s| s.at <= at);
        index.checked_sub(1).map(|i| self.samples[i].value)
    }

    /// The time of the first low sample after `at`.
    fn next_low_after(&self, at: Duration) -> Option<Duration> {
        let index = self.samples.partition_point(|s| s.at <= at);
        self.next_low
            .get(index)
            .copied()
            .flatten()
            .map(|i| self.samples[i].at)
    }

    /// Each high window, with the time before the first sample as high.
    fn windows(&self) -> Vec<HoldWindow> {
        let mut windows = Vec::new();
        let mut open = self
            .samples
            .first()
            .is_none_or(|s| !s.at.is_zero())
            .then_some(Duration::ZERO);
        for sample in &self.samples {
            let high = sample.value > self.threshold;
            match (open, high) {
                (None, true) => open = Some(sample.at),
                (Some(start), false) => {
                    windows.push(HoldWindow {
                        start,
                        end: Some(sample.at),
                    });
                    open = None;
                }
                _ => {}
            }
        }
        if let Some(start) = open {
            windows.push(HoldWindow { start, end: None });
        }
        windows
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const HOUR: Duration = Duration::from_secs(3600);

    fn h(n: u64) -> Duration {
        HOUR * u32::try_from(n).expect("small test value")
    }

    fn train(at: Duration) -> Task {
        Task::new(at, "train_model")
    }

    fn tape(threshold: f64) -> CostTape {
        CostTape::new(threshold, ["train_model"])
    }

    fn ran(at: Duration, cost: f64) -> Outcome {
        Outcome::Ran {
            at,
            cost: Some(cost),
        }
    }

    #[test]
    fn an_empty_tape_reports_nothing() {
        let report = replay(&tape(400.0), &[], &[]).expect("finite input");
        assert_eq!(report.steps, Vec::<TaskStep>::new());
        assert_eq!(
            report.windows,
            vec![HoldWindow {
                start: Duration::ZERO,
                end: None
            }]
        );
        assert_eq!(report.saving(), 0.0);
        assert_eq!(best(std::slice::from_ref(&report)), Some(&report));
    }

    #[test]
    fn a_held_task_waits_for_the_signal_to_fall() {
        let samples = periodic_samples(HOUR, &[520.0, 480.0, 310.0, 290.0]);
        let report = replay(&tape(400.0), &samples, &[train(h(0))]).expect("finite input");
        let step = &report.steps[0];
        assert!(step.deferrable);
        assert_eq!(step.arrival_cost, Some(520.0));
        assert_eq!(step.outcome, ran(h(2), 310.0));
        assert_eq!(step.wait(), Some(h(2)));
        assert_eq!(report.deferred(), 1);
        assert_eq!(report.baseline_cost(), 520.0);
        assert_eq!(report.held_cost(), 310.0);
        assert_eq!(report.avoided_cost(), 210.0);
        assert!((report.saving() - 210.0 / 520.0).abs() < 1e-12);
    }

    #[test]
    fn a_task_of_another_type_runs_at_once() {
        let samples = periodic_samples(HOUR, &[520.0, 310.0]);
        let tasks = [Task::new(h(0), "charge_card")];
        let report = replay(&tape(400.0), &samples, &tasks).expect("finite input");
        assert!(!report.steps[0].deferrable);
        assert_eq!(report.steps[0].outcome, ran(h(0), 520.0));
        assert_eq!(report.deferred(), 0);
        assert_eq!(report.avoided_cost(), 0.0);
    }

    #[test]
    fn the_threshold_is_exclusive() {
        let samples = periodic_samples(HOUR, &[400.0]);
        let report = replay(&tape(400.0), &samples, &[train(h(0))]).expect("finite input");
        assert_eq!(report.steps[0].outcome, ran(h(0), 400.0));
        assert_eq!(report.windows, Vec::<HoldWindow>::new());
    }

    #[test]
    fn the_signal_is_high_before_the_first_sample() {
        let samples = [SignalSample::new(h(3), 100.0)];
        let tasks = [train(h(1)), Task::new(h(1), "charge_card")];
        let report = replay(&tape(400.0), &samples, &tasks).expect("finite input");
        assert_eq!(report.steps[0].outcome, ran(h(3), 100.0));
        assert_eq!(report.steps[0].arrival_cost, None);
        assert_eq!(
            report.steps[1].outcome,
            Outcome::Ran {
                at: h(1),
                cost: None
            }
        );
        assert_eq!(report.baseline_cost(), 0.0);
        assert_eq!(
            report.windows,
            vec![HoldWindow {
                start: h(0),
                end: Some(h(3))
            }]
        );
    }

    #[test]
    fn a_window_longer_than_the_deadline_fails_the_task() {
        let samples = periodic_samples(HOUR, &[520.0, 480.0, 470.0, 310.0]);
        let strict = tape(400.0).with_schedule_to_start(h(2));
        let report = replay(&strict, &samples, &[train(h(0))]).expect("finite input");
        assert_eq!(report.steps[0].outcome, Outcome::TimedOut { at: h(2) });
        assert_eq!(report.timed_out(), 1);
        assert_eq!(report.lost(), 1);
        assert_eq!(report.max_wait(), Duration::ZERO);
        assert_eq!(report.baseline_cost(), 0.0);
    }

    #[test]
    fn a_wait_equal_to_the_deadline_runs() {
        let samples = periodic_samples(HOUR, &[520.0, 480.0, 310.0]);
        let exact = tape(400.0).with_schedule_to_start(h(2));
        let report = replay(&exact, &samples, &[train(h(0))]).expect("finite input");
        assert_eq!(report.steps[0].outcome, ran(h(2), 310.0));
    }

    #[test]
    fn a_signal_that_never_falls_strands_the_task() {
        let samples = periodic_samples(HOUR, &[520.0, 300.0, 480.0, 470.0]);
        let report = replay(&tape(400.0), &samples, &[train(h(2))]).expect("finite input");
        assert_eq!(report.steps[0].outcome, Outcome::Stranded);
        assert_eq!(report.stranded(), 1);
        assert_eq!(
            report.windows,
            vec![
                HoldWindow {
                    start: h(0),
                    end: Some(h(1))
                },
                HoldWindow {
                    start: h(2),
                    end: None
                },
            ]
        );
        assert_eq!(report.longest_window(), h(1));
    }

    #[test]
    fn a_signal_that_never_falls_times_out_a_task_with_a_deadline() {
        let samples = periodic_samples(HOUR, &[520.0]);
        let strict = tape(400.0).with_schedule_to_start(h(2));
        let report = replay(&strict, &samples, &[train(h(1))]).expect("finite input");
        assert_eq!(report.steps[0].outcome, Outcome::TimedOut { at: h(3) });
        assert_eq!(report.stranded(), 0);
        assert_eq!(report.timed_out(), 1);
    }

    #[test]
    fn the_poll_grid_delays_the_claim() {
        let minute = Duration::from_secs(60);
        let samples = [
            SignalSample::new(Duration::ZERO, 520.0),
            SignalSample::new(minute * 7, 310.0),
        ];
        let polled = tape(400.0).with_poll(minute * 5);
        let report = replay(&polled, &samples, &[train(Duration::ZERO)]).expect("finite input");
        assert_eq!(report.steps[0].outcome, ran(minute * 10, 310.0));
    }

    #[test]
    fn a_poll_that_lands_in_the_next_window_keeps_waiting() {
        let minute = Duration::from_secs(60);
        let samples = [
            SignalSample::new(Duration::ZERO, 520.0),
            SignalSample::new(minute * 7, 310.0),
            SignalSample::new(minute * 8, 530.0),
            SignalSample::new(minute * 12, 290.0),
        ];
        let polled = tape(400.0).with_poll(minute * 5);
        let report = replay(&polled, &samples, &[train(Duration::ZERO)]).expect("finite input");
        assert_eq!(report.steps[0].outcome, ran(minute * 15, 290.0));
    }

    #[test]
    fn a_sweep_picks_the_threshold_that_saves_most_and_loses_nothing() {
        let samples = periodic_samples(HOUR, &[500.0, 450.0, 350.0, 250.0, 600.0]);
        let tasks = [train(h(0)), train(h(1))];
        let strict = tape(0.0).with_schedule_to_start(h(2));
        let reports =
            sweep(&strict, &[1000.0, 400.0, 300.0], &samples, &tasks).expect("finite input");
        assert_eq!(reports[0].avoided_cost(), 0.0);
        assert_eq!(reports[1].avoided_cost(), 150.0 + 100.0);
        assert_eq!(reports[2].lost(), 1);
        let pick = best(&reports).expect("one threshold loses nothing");
        assert_eq!(pick.threshold, 400.0);
    }

    #[test]
    fn best_is_none_when_every_threshold_loses_a_task() {
        let samples = periodic_samples(HOUR, &[500.0]);
        let reports =
            sweep(&tape(0.0), &[100.0, 200.0], &samples, &[train(h(0))]).expect("finite input");
        assert_eq!(best(&reports), None);
    }

    #[test]
    fn unsorted_input_replays_in_time_order() {
        let samples = [
            SignalSample::new(h(2), 310.0),
            SignalSample::new(h(0), 520.0),
            SignalSample::new(h(0), 530.0),
        ];
        let tasks = [train(h(1)), train(h(0))];
        let report = replay(&tape(400.0), &samples, &tasks).expect("finite input");
        assert_eq!(report.steps[0].arrived, h(0));
        assert_eq!(report.steps[0].arrival_cost, Some(530.0));
        assert_eq!(report.steps[1].arrived, h(1));
        assert_eq!(report.max_wait(), h(2));
    }

    #[test]
    fn a_non_finite_input_is_refused() {
        let nan = [SignalSample::new(h(1), f64::NAN)];
        assert_eq!(
            replay(&tape(400.0), &nan, &[]),
            Err(CostTapeError::NonFiniteSample { at: h(1) })
        );
        assert_eq!(
            replay(&tape(f64::INFINITY), &[], &[]),
            Err(CostTapeError::NonFiniteThreshold)
        );
    }

    #[test]
    fn periodic_samples_handles_edges() {
        assert_eq!(periodic_samples(HOUR, &[]), Vec::<SignalSample>::new());
        let samples = periodic_samples(Duration::MAX, &[1.0, 2.0, 3.0]);
        assert_eq!(samples[1].at, Duration::MAX);
        assert_eq!(samples[2].at, Duration::MAX);
    }

    #[test]
    fn next_poll_saturates() {
        assert_eq!(next_poll(h(1), Duration::MAX, HOUR), Duration::MAX);
        assert_eq!(next_poll(h(1), h(1), HOUR), h(1));
    }
}
