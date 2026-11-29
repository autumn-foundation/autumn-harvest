//! Debounce tape: replay a trigger log through a real debounce policy.
//!
//! A [`DebouncePolicy`] has two knobs, and each one trades a cost against
//! another. A long window collapses more triggers into one run. It also makes
//! the first trigger of a burst wait longer. A short `max_wait` bounds that
//! wait, but a key that never goes quiet then fires again and again.
//! Nothing in the engine shows that trade before a policy ships.
//! This module answers it from a recorded trigger log.
//!
//! ## Model
//!
//! - A tape is a list of triggers. Each trigger has an offset from the start
//!   of the tape and a workflow input.
//! - The key of a trigger comes from [`resolve_debounce_key`]. A trigger with
//!   no key skips the debounce gate and starts its own run at once.
//! - The first trigger of a key opens a pending row. Its deadlines come from
//!   [`admission_deadlines`].
//! - A later trigger joins the row when it arrives before the fire deadline.
//!   The new deadline comes from [`compute_fire_deadline`].
//! - A trigger at or after the deadline opens a new row. The old row fires at
//!   its deadline.
//! - The poller fires a row exactly at its deadline. A real poller adds up to
//!   one poll interval to each delay.
//!
//! The replay calls the production deadline functions, not a copy of their
//! rules. So the tape shows the real trailing edge and the real cap.
//!
//! ## Example
//!
//! ```rust
//! use std::time::Duration;
//! use autumn_harvest::debounce::DebouncePolicy;
//! use autumn_harvest_cli::debounce_tape::{Trigger, replay};
//! use serde_json::json;
//!
//! let s = Duration::from_secs;
//! let policy = DebouncePolicy {
//!     key_expr: "input.user_id",
//!     window: s(30),
//!     max_wait: Some(s(300)),
//! };
//! // A user saves five times, ten seconds apart.
//! let tape: Vec<Trigger> = (0..5)
//!     .map(|i| Trigger::new(s(10 * i), json!({ "user_id": "u1" })))
//!     .collect();
//! let report = replay(&policy, &tape);
//! assert_eq!(report.runs.len(), 1);
//! assert_eq!(report.runs[0].triggers, 5);
//! // The last save is at 40 s, so the run starts at 70 s.
//! assert_eq!(report.runs[0].fires_at, s(70));
//! assert_eq!(report.worst_delay(), Some(s(70)));
//! ```
//!
//! The module is pure. It sends no SQL, and it never reads the clock. It adds
//! no event, no migration and no query.

use std::collections::HashMap;
use std::time::Duration;

use autumn_harvest::builder::DEFAULT_DEBOUNCE_MAX_WAIT;
use autumn_harvest::debounce::{
    DebouncePolicy, admission_deadlines, compute_fire_deadline, resolve_debounce_key,
};
use jiff::Timestamp;

/// One start request on the tape.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Trigger {
    /// The offset of the request from the start of the tape.
    pub at: Duration,
    /// The workflow input of the request. The debounce key comes from it.
    pub input: serde_json::Value,
}

impl Trigger {
    /// Builds a trigger at `at` with the workflow input `input`.
    #[must_use]
    pub const fn new(at: Duration, input: serde_json::Value) -> Self {
        Self { at, input }
    }
}

/// One workflow run that the tape starts.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TapeRun {
    /// The debounce key of the run. `None` marks a trigger with no key.
    pub key: Option<String>,
    /// The offset of the first trigger that the run collapses.
    pub first_seen: Duration,
    /// The offset of the last trigger. Its input is the input of the run.
    pub last_seen: Duration,
    /// The offset at which the run starts.
    pub fires_at: Duration,
    /// The number of triggers that the run collapses.
    pub triggers: usize,
    /// True when `max_wait` fired the run before the trailing edge.
    pub capped: bool,
}

impl TapeRun {
    /// The time from the first trigger to the start of the run.
    #[must_use]
    pub const fn delay(&self) -> Duration {
        self.fires_at.saturating_sub(self.first_seen)
    }
}

/// The result of one replay.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TapeReport {
    /// The window that the replay used.
    pub window: Duration,
    /// The cap that the replay used, after the default is applied.
    pub max_wait: Duration,
    /// The number of triggers on the tape.
    pub triggers: usize,
    /// The runs, in start order.
    pub runs: Vec<TapeRun>,
}

impl TapeReport {
    /// The number of triggers that join an earlier trigger instead of
    /// starting a run.
    #[must_use]
    pub const fn collapsed(&self) -> usize {
        self.triggers - self.runs.len()
    }

    /// The longest time from a first trigger to the start of its run.
    #[must_use]
    pub fn worst_delay(&self) -> Option<Duration> {
        self.runs.iter().map(TapeRun::delay).max()
    }

    /// The number of runs that `max_wait` fired before the trailing edge.
    #[must_use]
    pub fn capped_runs(&self) -> usize {
        self.runs.iter().filter(|run| run.capped).count()
    }
}

/// One row of a window sweep.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SweepRow {
    /// The window of this row.
    pub window: Duration,
    /// The number of runs that the tape starts.
    pub runs: usize,
    /// The number of triggers that join an earlier trigger.
    pub collapsed: usize,
    /// The longest time from a first trigger to the start of its run.
    pub worst_delay: Option<Duration>,
    /// The number of runs that `max_wait` fired before the trailing edge.
    pub capped_runs: usize,
}

/// A pending debounce row of one key.
struct OpenRow {
    first_seen: Duration,
    last_seen: Duration,
    fire_at: Timestamp,
    triggers: usize,
}

/// Replays `tape` through `policy`.
///
/// The order of `tape` does not matter. Triggers at the same offset keep their
/// order on the tape. A policy with no `max_wait` uses
/// [`DEFAULT_DEBOUNCE_MAX_WAIT`], as a worker with the default config does.
#[must_use]
pub fn replay(policy: &DebouncePolicy, tape: &[Trigger]) -> TapeReport {
    let window = policy.window;
    let max_wait = policy.max_wait.unwrap_or(DEFAULT_DEBOUNCE_MAX_WAIT);

    let mut order: Vec<&Trigger> = tape.iter().collect();
    order.sort_by_key(|trigger| trigger.at);

    let mut open: HashMap<String, OpenRow> = HashMap::new();
    let mut runs = Vec::new();
    for trigger in order {
        let now = to_timestamp(trigger.at);
        let Some(key) = resolve_debounce_key(policy.key_expr, &trigger.input) else {
            runs.push(TapeRun {
                key: None,
                first_seen: trigger.at,
                last_seen: trigger.at,
                fires_at: trigger.at,
                triggers: 1,
                capped: false,
            });
            continue;
        };
        if let Some(row) = open.get_mut(&key)
            && now < row.fire_at
        {
            let first_seen = to_timestamp(row.first_seen);
            row.fire_at = compute_fire_deadline(now, window, first_seen, max_wait);
            row.last_seen = trigger.at;
            row.triggers += 1;
            continue;
        }
        if let Some(fired) = open.remove(&key) {
            runs.push(close(key.clone(), &fired, window));
        }
        let (fire_at, _cap) = admission_deadlines(now, window, max_wait);
        open.insert(
            key,
            OpenRow {
                first_seen: trigger.at,
                last_seen: trigger.at,
                fire_at,
                triggers: 1,
            },
        );
    }
    runs.extend(open.into_iter().map(|(key, row)| close(key, &row, window)));
    runs.sort_by(|a, b| {
        (a.fires_at, a.first_seen, &a.key).cmp(&(b.fires_at, b.first_seen, &b.key))
    });

    TapeReport {
        window,
        max_wait,
        triggers: tape.len(),
        runs,
    }
}

/// Replays `tape` once for each window in `windows`.
///
/// Each replay keeps the key and the `max_wait` of `policy`. The rows keep
/// the order of `windows`.
#[must_use]
pub fn sweep(policy: &DebouncePolicy, windows: &[Duration], tape: &[Trigger]) -> Vec<SweepRow> {
    windows
        .iter()
        .map(|&window| {
            let report = replay(&DebouncePolicy { window, ..*policy }, tape);
            SweepRow {
                window,
                runs: report.runs.len(),
                collapsed: report.collapsed(),
                worst_delay: report.worst_delay(),
                capped_runs: report.capped_runs(),
            }
        })
        .collect()
}

/// Turns a fired row into a run.
fn close(key: String, row: &OpenRow, window: Duration) -> TapeRun {
    let fires_at = to_offset(row.fire_at);
    let trailing_edge = row.last_seen.checked_add(window);
    TapeRun {
        key: Some(key),
        first_seen: row.first_seen,
        last_seen: row.last_seen,
        fires_at,
        triggers: row.triggers,
        capped: trailing_edge.is_none_or(|edge| fires_at < edge),
    }
}

/// Maps a tape offset to the instant that the deadline functions read.
///
/// The tape starts at the Unix epoch. An offset past the range that the
/// engine holds saturates to the last instant.
fn to_timestamp(offset: Duration) -> Timestamp {
    autumn_harvest::time::from_std_bounded(offset)
        .and_then(|span| {
            autumn_harvest::time::checked_add_chrono_range(Timestamp::UNIX_EPOCH, span)
        })
        .unwrap_or(Timestamp::MAX)
}

/// Maps an instant from the deadline functions back to a tape offset.
fn to_offset(at: Timestamp) -> Duration {
    Duration::try_from(at.duration_since(Timestamp::UNIX_EPOCH)).unwrap_or(Duration::ZERO)
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    const fn s(secs: u64) -> Duration {
        Duration::from_secs(secs)
    }

    fn policy(window: u64, max_wait: Option<u64>) -> DebouncePolicy {
        DebouncePolicy {
            key_expr: "input.user_id",
            window: s(window),
            max_wait: max_wait.map(s),
        }
    }

    fn user(at: u64, id: &str) -> Trigger {
        Trigger::new(s(at), json!({ "user_id": id }))
    }

    #[test]
    fn an_empty_tape_starts_no_run() {
        let report = replay(&policy(30, None), &[]);
        assert_eq!(report.runs, Vec::new());
        assert_eq!(report.collapsed(), 0);
        assert_eq!(report.worst_delay(), None);
    }

    #[test]
    fn a_burst_inside_the_window_collapses_into_one_run() {
        let tape: Vec<Trigger> = (0..5).map(|i| user(i * 10, "u1")).collect();
        let report = replay(&policy(30, Some(300)), &tape);
        assert_eq!(report.runs.len(), 1);
        let run = &report.runs[0];
        assert_eq!(run.triggers, 5);
        assert_eq!(run.last_seen, s(40));
        assert_eq!(run.fires_at, s(70));
        assert!(!run.capped);
        assert_eq!(report.collapsed(), 4);
    }

    #[test]
    fn a_quiet_gap_longer_than_the_window_starts_a_second_run() {
        let tape = [user(0, "u1"), user(31, "u1")];
        let report = replay(&policy(30, None), &tape);
        let fires: Vec<Duration> = report.runs.iter().map(|run| run.fires_at).collect();
        assert_eq!(fires, vec![s(30), s(61)]);
    }

    #[test]
    fn a_trigger_at_the_deadline_opens_a_new_row() {
        let tape = [user(0, "u1"), user(30, "u1")];
        let report = replay(&policy(30, None), &tape);
        assert_eq!(report.runs.len(), 2);
        assert_eq!(report.runs[0].fires_at, s(30));
        assert_eq!(report.runs[1].fires_at, s(60));
    }

    #[test]
    fn max_wait_caps_a_key_that_never_goes_quiet() {
        let tape: Vec<Trigger> = (0..=100).map(|i| user(i * 5, "u1")).collect();
        let report = replay(&policy(30, Some(120)), &tape);
        // A row opens at 0 s and is capped at 120 s. The trigger at 120 s
        // opens the next row, and so on, until the last row ends quietly.
        let fires: Vec<Duration> = report.runs.iter().map(|run| run.fires_at).collect();
        assert_eq!(fires, vec![s(120), s(240), s(360), s(480), s(530)]);
        assert_eq!(report.capped_runs(), 4);
        assert!(!report.runs[4].capped);
        assert_eq!(report.worst_delay(), Some(s(120)));
    }

    #[test]
    fn no_max_wait_uses_the_worker_default() {
        let report = replay(&policy(30, None), &[user(0, "u1")]);
        assert_eq!(report.max_wait, DEFAULT_DEBOUNCE_MAX_WAIT);
    }

    #[test]
    fn keys_debounce_independently() {
        let tape = [user(0, "a"), user(10, "b"), user(20, "a")];
        let report = replay(&policy(30, None), &tape);
        let runs: Vec<(Option<&str>, Duration, usize)> = report
            .runs
            .iter()
            .map(|run| (run.key.as_deref(), run.fires_at, run.triggers))
            .collect();
        assert_eq!(runs, vec![(Some("b"), s(40), 1), (Some("a"), s(50), 2)]);
    }

    #[test]
    fn a_trigger_with_no_key_starts_at_once() {
        let tape = [
            user(0, "u1"),
            Trigger::new(s(5), json!({ "other": 1 })),
            Trigger::new(s(6), json!({ "user_id": null })),
        ];
        let report = replay(&policy(30, None), &tape);
        let keyless: Vec<Duration> = report
            .runs
            .iter()
            .filter(|run| run.key.is_none())
            .map(|run| run.fires_at)
            .collect();
        assert_eq!(keyless, vec![s(5), s(6)]);
        assert_eq!(report.collapsed(), 0);
    }

    #[test]
    fn a_numeric_key_groups_like_the_engine() {
        let tape = [
            Trigger::new(s(0), json!({ "user_id": 7 })),
            Trigger::new(s(1), json!({ "user_id": 7 })),
        ];
        let report = replay(&policy(30, None), &tape);
        assert_eq!(report.runs.len(), 1);
        assert_eq!(report.runs[0].key.as_deref(), Some("7"));
    }

    #[test]
    fn the_order_of_the_tape_does_not_matter() {
        let sorted: Vec<Trigger> = (0..6).map(|i| user(i * 20, "u1")).collect();
        let mut shuffled = sorted.clone();
        shuffled.reverse();
        let policy = policy(25, Some(60));
        assert_eq!(replay(&policy, &sorted), replay(&policy, &shuffled));
    }

    #[test]
    fn a_zero_window_starts_one_run_per_trigger() {
        let tape = [user(0, "u1"), user(0, "u1"), user(1, "u1")];
        let report = replay(&policy(0, None), &tape);
        assert_eq!(report.runs.len(), 3);
        assert_eq!(report.worst_delay(), Some(Duration::ZERO));
    }

    #[test]
    fn a_sweep_trades_runs_against_delay() {
        // Bursts of three saves, ten seconds apart, every two minutes.
        let tape: Vec<Trigger> = (0..4)
            .flat_map(|burst| (0..3).map(move |i| user(burst * 120 + i * 10, "u1")))
            .collect();
        let windows = [s(5), s(15), s(200)];
        let rows = sweep(&policy(30, Some(600)), &windows, &tape);
        let summary: Vec<(usize, Option<Duration>)> =
            rows.iter().map(|row| (row.runs, row.worst_delay)).collect();
        assert_eq!(
            summary,
            vec![(12, Some(s(5))), (4, Some(s(35))), (1, Some(s(580)))]
        );
        assert!(rows.iter().all(|row| row.capped_runs == 0));
        assert_eq!(rows[1].collapsed, 8);
    }
}
