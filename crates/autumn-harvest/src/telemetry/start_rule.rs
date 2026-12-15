//! The history rule of the start metric `harvest.workflow.started`.
//!
//! The rule reads only the event list, so it needs no database.

use crate::event::WorkflowEvent;

/// Whether a run already scheduled work in its own history.
///
/// The worker records `harvest.workflow.started` on the first dispatch of a
/// run. A scheduling event shows that an earlier dispatch already ran its
/// decision, so the worker does not count the run again.
#[must_use]
pub fn scheduled_work_since_run_start(events: &[WorkflowEvent]) -> bool {
    events.iter().any(is_scheduling_event)
}

/// Whether `event` records work that a decision of the run scheduled.
const fn is_scheduling_event(event: &WorkflowEvent) -> bool {
    matches!(
        event,
        WorkflowEvent::ActivityScheduled { .. }
            | WorkflowEvent::TimerStarted { .. }
            | WorkflowEvent::ChildWorkflowStarted { .. }
            | WorkflowEvent::LocalActivityScheduled { .. }
            | WorkflowEvent::ActivityAwaitingExternal { .. }
            | WorkflowEvent::MarkerRecorded { .. }
    )
}

#[cfg(test)]
mod tests {
    use super::scheduled_work_since_run_start;
    use crate::event::{ForkEffects, WorkflowEvent};
    use crate::types::{ActivityExecId, ExecutionId, ShardId, TimerId};
    use serde_json::json;

    fn started() -> WorkflowEvent {
        WorkflowEvent::workflow_started(json!({}), jiff::Timestamp::now())
    }

    fn scheduled(id: ActivityExecId) -> WorkflowEvent {
        WorkflowEvent::ActivityScheduled {
            activity_id: id,
            name: "step".to_owned(),
            input: json!(1),
            queue: "default".to_owned(),
        }
    }

    fn completed(id: ActivityExecId) -> WorkflowEvent {
        WorkflowEvent::ActivityCompleted {
            activity_id: id,
            output: json!(2),
        }
    }

    fn timer() -> WorkflowEvent {
        WorkflowEvent::TimerStarted {
            timer_id: TimerId::new("wait"),
            duration_secs: 1,
        }
    }

    fn source() -> ExecutionId {
        ExecutionId::new_for_shard(ShardId::new(0))
    }

    fn forked() -> WorkflowEvent {
        WorkflowEvent::WorkflowForked {
            forked_from_exec_id: source(),
            fork_event_id: 2,
            effects: ForkEffects::Recorded,
            reason: "what-if".to_owned(),
            operator_id: "tester".to_owned(),
        }
    }

    fn reset() -> WorkflowEvent {
        WorkflowEvent::WorkflowResetFork {
            reset_from_exec_id: source(),
            reset_to_event_id: 2,
            reason: "bad deploy".to_owned(),
            operator_id: "oncall".to_owned(),
        }
    }

    /// A history with one completed activity, as a source run records it.
    fn carried() -> Vec<WorkflowEvent> {
        let id = ActivityExecId::new();
        vec![started(), scheduled(id), completed(id)]
    }

    #[test]
    fn a_fresh_start_has_scheduled_nothing() {
        assert!(!scheduled_work_since_run_start(&[started()]));
    }

    #[test]
    fn a_plain_run_with_a_scheduled_activity_has_scheduled_work() {
        assert!(scheduled_work_since_run_start(&carried()));
    }

    #[test]
    fn a_plain_run_with_a_started_timer_has_scheduled_work() {
        assert!(scheduled_work_since_run_start(&[started(), timer()]));
    }

    #[test]
    fn a_fork_has_scheduled_nothing_until_it_schedules_after_its_marker() {
        let mut events = carried();
        events.push(forked());
        assert!(
            !scheduled_work_since_run_start(&events),
            "the carried activity is work of the source, not of the fork"
        );
        events.push(timer());
        assert!(scheduled_work_since_run_start(&events));
    }

    #[test]
    fn a_reset_has_scheduled_nothing_until_it_schedules_after_its_marker() {
        let mut events = carried();
        events.push(reset());
        assert!(
            !scheduled_work_since_run_start(&events),
            "the carried activity is work of the source, not of the reset run"
        );
        events.push(scheduled(ActivityExecId::new()));
        assert!(scheduled_work_since_run_start(&events));
    }

    /// A reset of a fork carries the fork marker and the work after it. Only
    /// the last marker ends the carried prefix of the new run.
    #[test]
    fn a_reset_of_a_fork_reads_only_the_events_after_its_last_marker() {
        let mut events = carried();
        events.push(forked());
        events.push(timer());
        events.push(reset());
        events.push(forked());
        assert!(!scheduled_work_since_run_start(&events));
        events.push(timer());
        assert!(scheduled_work_since_run_start(&events));
    }

    /// A signal after the marker is not work that a decision scheduled.
    #[test]
    fn a_signal_after_the_marker_is_not_scheduled_work() {
        let mut events = carried();
        events.push(forked());
        events.push(WorkflowEvent::SignalReceived {
            signal_name: "go".to_owned(),
            payload: json!(null),
        });
        assert!(!scheduled_work_since_run_start(&events));
    }
}
