//! The shared rules of the pause, manual trigger and fire attempt metrics.
//!
//! Both backends call these rules, so a label value or a gate has one copy.
//! The Postgres routes and scanners call them, and so does the `SQLite`
//! runtime.

use super::label_values::ActivityPauseAction;
use super::names_control::UNREGISTERED_ACTIVITY_NAME;
use super::recorder::MetricsRecorder;

/// The `outcome` of a manual trigger that started a run.
pub const MANUAL_TRIGGER_FIRED: &str = "fired";
/// The `outcome` of a manual trigger that the overlap policy skipped.
pub const MANUAL_TRIGGER_SKIPPED_OVERLAP: &str = "skipped_overlap";
/// The `outcome` of a manual trigger of a paused schedule without `force`.
pub const MANUAL_TRIGGER_REJECTED_PAUSED: &str = "rejected_paused";
/// The `outcome` of a manual trigger of a schedule past its `end_at` or at
/// its `max_runs`.
pub const MANUAL_TRIGGER_REJECTED_EXHAUSTED: &str = "rejected_exhausted";
/// The `outcome` of a throttled manual trigger whose input passes the cap.
pub const MANUAL_TRIGGER_REJECTED_OVERSIZED_INPUT: &str = "rejected_oversized_input";
/// The `outcome` of a manual trigger that the start throttle holds.
pub const MANUAL_TRIGGER_DEFERRED: &str = "deferred";
/// The `outcome` of a manual trigger whose start failed.
pub const MANUAL_TRIGGER_START_FAILED: &str = "start_failed";

/// The `outcome` of a fire attempt that took the due slot.
pub const FIRE_ATTEMPT_CLAIMED: &str = "claimed";
/// The `outcome` of a fire attempt whose slot a peer replica holds.
pub const FIRE_ATTEMPT_LOST_RACE: &str = "lost_race";

/// Record `harvest.workflow.paused` for a pause that changed the run.
///
/// A repeat pause changes nothing, so it records nothing. An operator retry
/// after a lost response then does not read as a second pause.
pub fn emit_workflow_paused<M: MetricsRecorder + ?Sized>(
    metrics: &M,
    newly_paused: bool,
    workflow_name: &str,
    queue: &str,
) {
    if newly_paused {
        metrics.record_workflow_paused(workflow_name, queue);
    }
}

/// Record `harvest.workflow.pause_duration` for a resume that changed the
/// run.
///
/// A no-op resume records no sample. A zero sample would skew the
/// percentiles of the histogram.
pub fn emit_workflow_resumed<M: MetricsRecorder + ?Sized>(
    metrics: &M,
    newly_resumed: bool,
    workflow_name: &str,
    queue: &str,
    pause_duration_secs: f64,
) {
    if newly_resumed {
        metrics.record_workflow_pause_duration(workflow_name, queue, pause_duration_secs);
    }
}

/// Record `harvest_activity_pause_actions_total` for a call that changed
/// the hold of an activity type.
///
/// `changed_state` is the `newly_paused` or `newly_resumed` field of the
/// answer. A repeat call changes nothing, so it records nothing.
///
/// The pause routes accept an unregistered name, so an operator can hold an
/// activity before its fleet rolls out. That name is caller text with no
/// bound on its cardinality. So an unregistered name records under
/// [`UNREGISTERED_ACTIVITY_NAME`]. The durable row and the read routes keep
/// the raw name.
pub fn emit_activity_pause_action<M: MetricsRecorder + ?Sized>(
    metrics: &M,
    activity_name: &str,
    registered: bool,
    action: ActivityPauseAction,
    changed_state: bool,
) {
    if !changed_state {
        return;
    }
    let label = if registered {
        activity_name
    } else {
        UNREGISTERED_ACTIVITY_NAME
    };
    metrics.record_activity_pause_action(label, action);
}

#[cfg(test)]
mod tests {
    use std::sync::Mutex;

    use super::*;

    #[derive(Default)]
    struct Spy(Mutex<Vec<String>>);

    impl Spy {
        fn calls(&self) -> Vec<String> {
            self.0.lock().expect("lock").clone()
        }
    }

    impl MetricsRecorder for Spy {
        fn record_workflow_paused(&self, workflow_name: &str, queue: &str) {
            self.0
                .lock()
                .expect("lock")
                .push(format!("paused {workflow_name} {queue}"));
        }

        fn record_workflow_pause_duration(
            &self,
            workflow_name: &str,
            queue: &str,
            duration_secs: f64,
        ) {
            self.0
                .lock()
                .expect("lock")
                .push(format!("resumed {workflow_name} {queue} {duration_secs}"));
        }

        fn record_activity_pause_action(&self, activity_name: &str, action: ActivityPauseAction) {
            self.0
                .lock()
                .expect("lock")
                .push(format!("activity {activity_name} {}", action.as_str()));
        }
    }

    #[test]
    fn only_a_change_of_the_run_records() {
        let spy = Spy::default();
        emit_workflow_paused(&spy, false, "wf", "q");
        emit_workflow_resumed(&spy, false, "wf", "q", 0.0);
        emit_workflow_paused(&spy, true, "wf", "q");
        emit_workflow_resumed(&spy, true, "wf", "q", 2.5);
        assert_eq!(spy.calls(), ["paused wf q", "resumed wf q 2.5"]);
    }

    #[test]
    fn an_unregistered_activity_records_under_the_sentinel() {
        let spy = Spy::default();
        emit_activity_pause_action(&spy, "mail", true, ActivityPauseAction::Pause, false);
        emit_activity_pause_action(&spy, "mail", true, ActivityPauseAction::Pause, true);
        emit_activity_pause_action(&spy, "t-42", false, ActivityPauseAction::Resume, true);
        assert_eq!(
            spy.calls(),
            [
                "activity mail pause".to_owned(),
                format!("activity {UNREGISTERED_ACTIVITY_NAME} resume"),
            ]
        );
    }
}
