//! Characterization tests of the batch bookkeeping set.
//!
//! A bookkeeping command records a fact, arms or cancels a timer, spawns a
//! detached child or tears down a race loser. None of them parks a wait. Each suspension-shape predicate of the worker skips
//! them. Each test below puts one command of every variant beside the shape
//! that a predicate accepts, and pins the verdict of the predicate.
//!
//! The expected sets are written by hand. They do not come from the code
//! under test, so a change of the set fails here.

use super::commands::{
    only_bookkeeping_commands, should_handle_mutex_acquire, should_requeue_signal_wait,
};
use super::extract::{
    extract_all_activity_waits, extract_all_scheduled_activities,
    extract_all_started_child_workflows, extract_child_timeout_race,
    extract_single_schedule_external_activity, extract_started_timer_for_suspension,
};
use super::tests::terminal_policy_cases;
use crate::context::WorkflowCommand;

/// The variants that every suspension-shape predicate skips.
const BOOKKEEPING: [&str; 13] = [
    "RecordMarker",
    "RecordSideEffect",
    "RecordUpdateResult",
    "UpsertSearchAttributes",
    "SetCurrentDetails",
    "PublishProgress",
    "PublishDurableProgress",
    "RecordLog",
    "SpawnDetachedChildWorkflow",
    "CancelRaceLosers",
    "ArmTimer",
    "CancelTimer",
    "ReleaseMutex",
];

/// The variants that a signal-wait suspension parks on.
const SIGNAL_WAITS: [&str; 4] = [
    "WaitForSignal",
    "SignalExternalWorkflow",
    "RequestCancelExternalWorkflow",
    "AwaitExternalWorkflow",
];

/// The bookkeeping that a child-timeout race tolerates. The race excludes
/// timer arms, timer cancels and detached spawns on purpose. Its extractor
/// documents why.
const CHILD_TIMEOUT_RACE_BOOKKEEPING: [&str; 10] = [
    "RecordMarker",
    "RecordSideEffect",
    "RecordUpdateResult",
    "UpsertSearchAttributes",
    "SetCurrentDetails",
    "PublishProgress",
    "PublishDurableProgress",
    "RecordLog",
    "CancelRaceLosers",
    "ReleaseMutex",
];

/// Every variant label, one per `WorkflowCommand` variant.
fn labels() -> Vec<&'static str> {
    terminal_policy_cases()
        .into_iter()
        .map(|(label, _, _)| label)
        .collect()
}

/// A new command of the variant that `label` names.
fn command(label: &str) -> WorkflowCommand {
    terminal_policy_cases()
        .into_iter()
        .find(|(l, _, _)| *l == label)
        .map_or_else(|| panic!("no audit case for {label}"), |(_, cmd, _)| cmd)
}

/// A child-workflow timer with the reserved child-timeout prefix.
fn child_timeout_timer() -> WorkflowCommand {
    WorkflowCommand::StartTimer {
        timer_id: crate::types::TimerId::new(format!(
            "{}race",
            crate::context::CHILD_TIMEOUT_TIMER_PREFIX
        )),
        duration_secs: 5,
        result_tx: tokio::sync::oneshot::channel::<()>().0,
    }
}

#[test]
fn the_audit_table_names_every_bookkeeping_and_wait_variant() {
    let all = labels();
    for label in BOOKKEEPING.iter().chain(SIGNAL_WAITS.iter()) {
        assert!(all.contains(label), "{label} is not in the audit table");
    }
}

#[test]
fn only_bookkeeping_commands_accepts_exactly_the_bookkeeping_set() {
    for label in labels() {
        assert_eq!(
            only_bookkeeping_commands(&[command(label)]),
            BOOKKEEPING.contains(&label),
            "{label}"
        );
    }
}

#[test]
fn a_signal_wait_tolerates_bookkeeping_and_other_waits_only() {
    for label in labels() {
        let batch = [command("WaitForSignal"), command(label)];
        let expected = BOOKKEEPING.contains(&label) || SIGNAL_WAITS.contains(&label);
        assert_eq!(should_requeue_signal_wait(&batch), expected, "{label}");
    }
}

#[test]
fn a_mutex_acquire_tolerates_bookkeeping_only() {
    for label in labels() {
        let batch = [command("AcquireMutex"), command(label)];
        assert_eq!(
            should_handle_mutex_acquire(&batch),
            BOOKKEEPING.contains(&label),
            "{label}"
        );
    }
}

#[test]
fn an_activity_schedule_batch_tolerates_bookkeeping_only() {
    for label in labels() {
        let batch = [command("ScheduleActivity"), command(label)];
        let expected = BOOKKEEPING.contains(&label) || label == "ScheduleActivity";
        assert_eq!(
            extract_all_scheduled_activities(&batch).is_some(),
            expected,
            "{label}"
        );
    }
}

#[test]
fn an_activity_wait_batch_tolerates_bookkeeping_only() {
    for label in labels() {
        let batch = [command("WaitForActivity"), command(label)];
        let expected = BOOKKEEPING.contains(&label) || label == "WaitForActivity";
        assert_eq!(
            extract_all_activity_waits(&batch).is_some(),
            expected,
            "{label}"
        );
    }
}

#[test]
fn a_single_timer_tolerates_bookkeeping_and_signal_waits() {
    for label in labels() {
        let batch = [command("StartTimer"), command(label)];
        let expected = BOOKKEEPING.contains(&label) || SIGNAL_WAITS.contains(&label);
        assert_eq!(
            extract_started_timer_for_suspension(&batch).is_some(),
            expected,
            "{label}"
        );
    }
}

#[test]
fn a_child_start_batch_tolerates_bookkeeping_only() {
    for label in labels() {
        let batch = [command("StartChildWorkflow"), command(label)];
        let expected = BOOKKEEPING.contains(&label) || label == "StartChildWorkflow";
        assert_eq!(
            extract_all_started_child_workflows(&batch).is_some(),
            expected,
            "{label}"
        );
    }
}

#[test]
fn a_single_external_activity_tolerates_bookkeeping_only() {
    for label in labels() {
        let batch = [command("ScheduleExternalActivity"), command(label)];
        assert_eq!(
            extract_single_schedule_external_activity(&batch).is_some(),
            BOOKKEEPING.contains(&label),
            "{label}"
        );
    }
}

#[test]
fn a_child_timeout_race_tolerates_its_narrower_set_only() {
    for label in labels() {
        let batch = [
            command("StartChildWorkflow"),
            child_timeout_timer(),
            command(label),
        ];
        assert_eq!(
            extract_child_timeout_race(&batch).is_some(),
            CHILD_TIMEOUT_RACE_BOOKKEEPING.contains(&label),
            "{label}"
        );
    }
}

#[test]
fn a_timer_arm_for_an_await_is_bookkeeping_to_every_predicate() {
    let arm = || WorkflowCommand::ArmTimer {
        timer_id: crate::types::TimerId::new("await"),
        duration_secs: 5,
        for_await: true,
    };
    assert!(only_bookkeeping_commands(&[arm()]));
    assert!(should_requeue_signal_wait(&[
        command("WaitForSignal"),
        arm()
    ]));
    assert!(should_handle_mutex_acquire(&[
        command("AcquireMutex"),
        arm()
    ]));
    assert!(extract_all_scheduled_activities(&[command("ScheduleActivity"), arm()]).is_some());
}
