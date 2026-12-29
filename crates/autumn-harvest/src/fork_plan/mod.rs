//! Pure fork helpers that read only an event history.
//!
//! They send no SQL, so every backend shares them. The Postgres fork in
//! `fork.rs`, and the `SQLite` fork and reset, call them.
//!
//! - [`request`] holds the request, the result, the errors and the checks of
//!   a fork against its source history.
//! - [`resolve`] decides how a fork serves each activity that it schedules,
//!   and which commands a recorded fork refuses.

pub mod request;
pub mod resolve;

pub use request::*;
pub use resolve::*;

use crate::event::{ForkEffects, WorkflowEvent};
use crate::types::ExecutionId;

/// The source and the effects mode of the fork whose history is `events`.
///
/// The *last* marker counts. A fork of a fork carries the marker of its
/// source in its prefix, and its own marker comes after that one.
#[must_use]
pub fn fork_marker(events: &[WorkflowEvent]) -> Option<(ExecutionId, ForkEffects)> {
    events.iter().rev().find_map(|event| match event {
        WorkflowEvent::WorkflowForked {
            forked_from_exec_id,
            effects,
            ..
        } => Some((*forked_from_exec_id, *effects)),
        _ => None,
    })
}

/// The indices of the overrides that belong to the last marker in `events`.
///
/// Only an override after the last marker counts. An override that a fork of
/// a fork carries in its prefix belongs to the earlier fork. A reset of a
/// fork copies these overrides after its own marker.
#[must_use]
pub fn own_override_indices(events: &[WorkflowEvent]) -> Vec<usize> {
    let Some(marker) = events
        .iter()
        .rposition(|event| matches!(event, WorkflowEvent::WorkflowForked { .. }))
    else {
        return Vec::new();
    };
    (marker..events.len())
        .filter(|&index| {
            matches!(
                events[index],
                WorkflowEvent::ForkActivityResultOverridden { .. }
            )
        })
        .collect()
}

/// Event builders that the fork unit tests share.
#[cfg(test)]
pub(crate) mod test_events {
    use serde_json::{Value, json};

    use super::{ERROR_TYPE_FORK_EFFECT_UNAVAILABLE, ForkResolution};
    use crate::event::{ForkEffects, WorkflowEvent};
    use crate::types::{ActivityExecId, ExecutionId};

    pub fn started(input: Value) -> WorkflowEvent {
        WorkflowEvent::WorkflowStarted {
            input,
            timestamp: jiff::Timestamp::now(),
            last_completion_result: None,
            last_error: None,
            scheduled_time: None,
        }
    }

    pub fn scheduled(id: ActivityExecId, name: &str, input: Value) -> WorkflowEvent {
        WorkflowEvent::ActivityScheduled {
            activity_id: id,
            name: name.to_string(),
            input,
            queue: "default".to_string(),
            result_cap: None,
        }
    }

    pub fn completed(id: ActivityExecId, output: Value) -> WorkflowEvent {
        WorkflowEvent::ActivityCompleted {
            activity_id: id,
            output,
        }
    }

    pub fn marker(effects: ForkEffects) -> WorkflowEvent {
        WorkflowEvent::WorkflowForked {
            forked_from_exec_id: ExecutionId::new(),
            fork_event_id: 0,
            effects,
            reason: "test".to_string(),
            operator_id: "test".to_string(),
        }
    }

    /// A source that charged twice and completed.
    pub fn source() -> (Vec<WorkflowEvent>, ActivityExecId, ActivityExecId) {
        let first = ActivityExecId::new();
        let second = ActivityExecId::new();
        let events = vec![
            started(json!({})),
            scheduled(first, "charge", json!({ "n": 1 })),
            completed(first, json!("ch-1")),
            scheduled(second, "charge", json!({ "n": 2 })),
            completed(second, json!("ch-2")),
            WorkflowEvent::WorkflowCompleted {
                output: json!("done"),
            },
        ];
        (events, first, second)
    }

    pub fn output_of(resolution: ForkResolution) -> Value {
        match resolution {
            ForkResolution::Serve(WorkflowEvent::ActivityCompleted { output, .. }) => output,
            other => panic!("expected ActivityCompleted, got {other:?}"),
        }
    }

    pub fn is_unavailable(resolution: &ForkResolution) -> bool {
        matches!(
            resolution,
            ForkResolution::Serve(WorkflowEvent::ActivityFailed { error_type, non_retryable: true, .. })
                if error_type == ERROR_TYPE_FORK_EFFECT_UNAVAILABLE
        )
    }
}
