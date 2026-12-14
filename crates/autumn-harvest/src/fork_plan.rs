//! Pure fork helpers that read only an event history.
//!
//! They send no SQL, so every backend shares them. The Postgres fork in
//! `fork.rs` and the `SQLite` reset both call them.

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
