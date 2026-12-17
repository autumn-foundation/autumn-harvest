//! The replay canary types and its pure steps.
//!
//! Each backend loads its own sample of running runs. These steps then pick
//! the sample and fold the replay reports. So both backends answer with one
//! report. None of this needs a database, so a SQLite build has it too.

use std::collections::HashMap;

use crate::types::ExecutionId;

use super::{NonDeterminismKind, ReplayReport, ReplayStatus};

/// The most runs that one canary samples. A larger `sample_size` takes this
/// value.
pub const REPLAY_CANARY_MAX_SAMPLE: usize = 1000;

/// Options for running the pre-deploy replay canary.
#[derive(Debug, Clone, serde::Serialize, serde::Deserialize)]
#[serde(default)]
pub struct ReplayCanaryOptions {
    /// Maximum number of running workflow executions to sample.
    pub sample_size: usize,
    /// Optional filter to limit samples to a specific workflow type.
    pub workflow_name: Option<String>,
    /// Optional filter to limit samples to a specific task queue.
    pub queue_name: Option<String>,
}

impl ReplayCanaryOptions {
    /// The sample size, clamped to [`REPLAY_CANARY_MAX_SAMPLE`].
    #[must_use]
    pub fn effective_sample_size(&self) -> usize {
        self.sample_size.min(REPLAY_CANARY_MAX_SAMPLE)
    }
}

impl Default for ReplayCanaryOptions {
    fn default() -> Self {
        Self {
            sample_size: 500,
            workflow_name: None,
            queue_name: None,
        }
    }
}

/// The overall pass/fail verdict of the replay canary.
#[derive(Debug, Clone, Copy, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum CanaryVerdict {
    /// All sampled executions successfully replayed without non-determinism.
    Pass,
    /// One or more executions failed to replay.
    Fail,
}

/// Detailed information about a failed replay canary execution.
#[derive(Debug, Clone, serde::Serialize, serde::Deserialize)]
pub struct CanaryFailureDetail {
    /// The ID of the failed execution.
    pub execution_id: ExecutionId,
    /// The workflow type name.
    pub workflow_name: String,
    /// The kind of non-determinism detected (or None if it was a general execution failure).
    pub kind: Option<NonDeterminismKind>,
    /// Expected command string.
    pub expected: Option<String>,
    /// Actual command string.
    pub actual: Option<String>,
    /// Index of the event where the failure occurred.
    pub event_index: Option<usize>,
    /// The error message.
    pub error: String,
}

/// Aggregated counts by workflow type.
#[derive(Debug, Clone, serde::Serialize, serde::Deserialize)]
pub struct CanaryTypeSummary {
    /// Number of runs sampled of this type.
    pub sampled: usize,
    /// Number of runs of this type that replayed successfully.
    pub replay_succeeded: usize,
    /// Number of runs of this type that failed to replay.
    pub replay_failed: usize,
}

/// Complete report returned by the replay canary.
#[derive(Debug, Clone, serde::Serialize, serde::Deserialize)]
pub struct ReplayCanaryReport {
    /// Overall verdict (pass if 100% of samples succeed).
    pub verdict: CanaryVerdict,
    /// Total number of executions sampled across shards.
    pub sampled: usize,
    /// Number of executions that replayed successfully.
    pub replay_succeeded: usize,
    /// Number of executions that failed to replay.
    pub replay_failed: usize,
    /// Failure details (empty on Pass).
    pub details: Vec<CanaryFailureDetail>,
    /// Aggregated summary by workflow type.
    pub summary_by_type: HashMap<String, CanaryTypeSummary>,
    /// Whether more running executions were available than the sample size.
    pub truncated: bool,
}

/// The workflow names that the canary leaves out of its sample.
///
/// A name in `skipped` with no handler is left out. A classic DAG run is
/// such a run: no handler can replay it, so it is not a divergence. A name
/// with a handler is always sampled.
pub fn canary_skipped_names(
    skipped: impl IntoIterator<Item = String>,
    has_handler: impl Fn(&str) -> bool,
) -> Vec<String> {
    let mut names: Vec<String> = skipped
        .into_iter()
        .filter(|name| !has_handler(name))
        .collect();
    names.sort_unstable();
    names.dedup();
    names
}

/// Sort `rows` newest first, then keep the first `sample_size` rows.
///
/// `key` gives the creation time and the id of a row. A tie on the time
/// sorts by the id, descending. The flag is `true` when rows were dropped.
/// A loader reads one row more than the sample on each shard, so a single
/// shard can set the flag too.
pub fn select_canary_sample<T>(
    mut rows: Vec<T>,
    sample_size: usize,
    key: impl Fn(&T) -> (jiff::Timestamp, uuid::Uuid),
) -> (Vec<T>, bool) {
    rows.sort_by_key(|row| std::cmp::Reverse(key(row)));
    let truncated = rows.len() > sample_size;
    rows.truncate(sample_size);
    (rows, truncated)
}

/// The report of a sample that could not load. The replay of the sample
/// then fails with this error.
#[must_use]
pub fn canary_loading_failure(exec: ExecutionId, error: impl std::fmt::Display) -> ReplayReport {
    ReplayReport {
        execution_id: exec,
        events_replayed: 0,
        status: ReplayStatus::WorkflowFailed {
            error: format!("canary loading failure: {error}"),
            event_index: 0,
        },
        mismatched_command_summary: None,
        reproduced_failure: None,
    }
}

/// Fold the replay report of each sampled run into one canary report.
///
/// Each item is the workflow name, the run and its report, in sample order.
/// One failed replay makes the verdict `fail`.
pub fn fold_canary_reports(
    results: impl IntoIterator<Item = (String, ExecutionId, ReplayReport)>,
    truncated: bool,
) -> ReplayCanaryReport {
    let mut sampled = 0;
    let mut replay_succeeded = 0;
    let mut replay_failed = 0;
    let mut details = Vec::new();
    let mut summary_by_type = HashMap::new();

    for (wf_name, exec_id, report) in results {
        sampled += 1;
        let type_summary =
            summary_by_type
                .entry(wf_name.clone())
                .or_insert_with(|| CanaryTypeSummary {
                    sampled: 0,
                    replay_succeeded: 0,
                    replay_failed: 0,
                });
        type_summary.sampled += 1;

        match report.status {
            ReplayStatus::ReplaySucceeded => {
                replay_succeeded += 1;
                type_summary.replay_succeeded += 1;
            }
            ReplayStatus::NonDeterminismDetected {
                kind,
                expected,
                actual,
                event_index,
            } => {
                replay_failed += 1;
                type_summary.replay_failed += 1;
                let error = report
                    .mismatched_command_summary
                    .clone()
                    .unwrap_or_else(|| format!("Non-determinism detected: {kind:?}"));
                details.push(CanaryFailureDetail {
                    execution_id: exec_id,
                    workflow_name: wf_name,
                    kind: Some(kind),
                    expected: Some(expected),
                    actual: Some(actual),
                    event_index: Some(event_index),
                    error,
                });
            }
            ReplayStatus::WorkflowFailed { error, event_index } => {
                replay_failed += 1;
                type_summary.replay_failed += 1;
                details.push(CanaryFailureDetail {
                    execution_id: exec_id,
                    workflow_name: wf_name,
                    kind: None,
                    expected: None,
                    actual: None,
                    event_index: Some(event_index),
                    error,
                });
            }
        }
    }

    let verdict = if replay_failed > 0 {
        CanaryVerdict::Fail
    } else {
        CanaryVerdict::Pass
    };

    ReplayCanaryReport {
        verdict,
        sampled,
        replay_succeeded,
        replay_failed,
        details,
        summary_by_type,
        truncated,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::testing::{CanaryVerdict, NonDeterminismKind, ReplayCanaryOptions, ReplayStatus};

    fn at(second: i64) -> jiff::Timestamp {
        jiff::Timestamp::from_second(second).unwrap()
    }

    fn id(last: u8) -> uuid::Uuid {
        uuid::Uuid::from_u128(u128::from(last))
    }

    #[test]
    fn the_selector_sorts_newest_first_and_breaks_a_tie_by_id() {
        let rows = vec![
            (at(1), id(1)),
            (at(3), id(2)),
            (at(3), id(9)),
            (at(2), id(4)),
        ];

        let (picked, truncated) = select_canary_sample(rows, 10, |row| *row);

        assert_eq!(
            picked,
            vec![
                (at(3), id(9)),
                (at(3), id(2)),
                (at(2), id(4)),
                (at(1), id(1))
            ]
        );
        assert!(!truncated);
    }

    #[test]
    fn the_selector_truncates_and_sets_the_flag() {
        let rows = vec![(at(1), id(1)), (at(3), id(3)), (at(2), id(2))];

        let (picked, truncated) = select_canary_sample(rows, 2, |row| *row);

        assert_eq!(picked, vec![(at(3), id(3)), (at(2), id(2))]);
        assert!(truncated);
    }

    #[test]
    fn a_sample_of_exactly_the_size_is_not_truncated() {
        let rows = vec![(at(1), id(1)), (at(2), id(2))];

        let (picked, truncated) = select_canary_sample(rows, 2, |row| *row);

        assert_eq!(picked.len(), 2);
        assert!(!truncated);
    }

    #[test]
    fn the_sample_size_clamps_to_the_cap() {
        let options = ReplayCanaryOptions {
            sample_size: 5000,
            ..ReplayCanaryOptions::default()
        };
        assert_eq!(options.effective_sample_size(), REPLAY_CANARY_MAX_SAMPLE);
        assert_eq!(ReplayCanaryOptions::default().effective_sample_size(), 500);
    }

    fn report(exec: ExecutionId, status: ReplayStatus, summary: Option<&str>) -> ReplayReport {
        ReplayReport {
            execution_id: exec,
            events_replayed: 2,
            status,
            mismatched_command_summary: summary.map(ToOwned::to_owned),
            reproduced_failure: None,
        }
    }

    #[test]
    fn the_fold_counts_each_outcome_by_type() {
        let clean = ExecutionId::new();
        let diverged = ExecutionId::new();
        let failed = ExecutionId::new();
        let results = vec![
            (
                "billing".to_owned(),
                clean,
                report(clean, ReplayStatus::ReplaySucceeded, None),
            ),
            (
                "billing".to_owned(),
                diverged,
                report(
                    diverged,
                    ReplayStatus::NonDeterminismDetected {
                        kind: NonDeterminismKind::ActivityScheduleMismatch,
                        expected: "ActivityScheduled(a)".to_owned(),
                        actual: "ActivityScheduled(b)".to_owned(),
                        event_index: 1,
                    },
                    Some("expected a, got b"),
                ),
            ),
            (
                "onboarding".to_owned(),
                failed,
                report(
                    failed,
                    ReplayStatus::WorkflowFailed {
                        error: "boom".to_owned(),
                        event_index: 0,
                    },
                    None,
                ),
            ),
        ];

        let folded = fold_canary_reports(results, true);

        assert_eq!(folded.verdict, CanaryVerdict::Fail);
        assert_eq!(folded.sampled, 3);
        assert_eq!(folded.replay_succeeded, 1);
        assert_eq!(folded.replay_failed, 2);
        assert!(folded.truncated);
        assert_eq!(folded.details.len(), 2);
        assert_eq!(folded.details[0].execution_id, diverged);
        assert_eq!(
            folded.details[0].kind,
            Some(NonDeterminismKind::ActivityScheduleMismatch)
        );
        assert_eq!(folded.details[0].error, "expected a, got b");
        assert_eq!(folded.details[1].execution_id, failed);
        assert_eq!(folded.details[1].kind, None);
        assert_eq!(folded.details[1].error, "boom");
        let billing = &folded.summary_by_type["billing"];
        assert_eq!(
            (
                billing.sampled,
                billing.replay_succeeded,
                billing.replay_failed
            ),
            (2, 1, 1)
        );
        let onboarding = &folded.summary_by_type["onboarding"];
        assert_eq!(
            (
                onboarding.sampled,
                onboarding.replay_succeeded,
                onboarding.replay_failed
            ),
            (1, 0, 1)
        );
    }

    #[test]
    fn a_divergence_without_a_summary_names_its_kind() {
        let exec = ExecutionId::new();
        let status = ReplayStatus::NonDeterminismDetected {
            kind: NonDeterminismKind::ActivityScheduleMismatch,
            expected: String::new(),
            actual: String::new(),
            event_index: 1,
        };
        let folded = fold_canary_reports(
            vec![("billing".to_owned(), exec, report(exec, status, None))],
            false,
        );
        assert_eq!(
            folded.details[0].error,
            "Non-determinism detected: ActivityScheduleMismatch"
        );
    }

    #[test]
    fn an_empty_sample_passes() {
        let folded = fold_canary_reports(Vec::new(), false);
        assert_eq!(folded.verdict, CanaryVerdict::Pass);
        assert_eq!(folded.sampled, 0);
        assert!(folded.details.is_empty());
        assert!(folded.summary_by_type.is_empty());
        assert!(!folded.truncated);
    }
}
