//! The pure steps of the replay canary.
//!
//! Each backend loads its own sample of running runs. These steps then pick
//! the sample and fold the replay reports. So both backends answer with one
//! report.

use crate::types::ExecutionId;

use super::{ReplayCanaryReport, ReplayReport};

/// The most runs that one canary samples. A larger `sample_size` takes this
/// value.
pub const REPLAY_CANARY_MAX_SAMPLE: usize = 1000;

/// Sort `rows` newest first, then keep the first `sample_size` rows.
///
/// `key` gives the creation time and the id of a row. A tie on the time
/// sorts by the id, descending. The flag is `true` when rows were dropped.
pub fn select_canary_sample<T>(
    rows: Vec<T>,
    sample_size: usize,
    key: impl Fn(&T) -> (jiff::Timestamp, uuid::Uuid),
) -> (Vec<T>, bool) {
    let _ = (sample_size, key);
    (rows, false)
}

/// Fold the replay report of each sampled run into one canary report.
///
/// Each item is the workflow name, the run and its report, in sample order.
pub fn fold_canary_reports(
    results: impl IntoIterator<Item = (String, ExecutionId, ReplayReport)>,
    truncated: bool,
) -> ReplayCanaryReport {
    let _ = results.into_iter().count();
    ReplayCanaryReport {
        verdict: super::CanaryVerdict::Pass,
        sampled: 0,
        replay_succeeded: 0,
        replay_failed: 0,
        details: Vec::new(),
        summary_by_type: std::collections::HashMap::new(),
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
