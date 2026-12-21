//! Counters and tokens for the harvest futures that park a run.

use serde_json::Value;
use std::sync::Arc;

/// Counts the Harvest futures that wait with no result channel (issue #1797).
///
/// Most Harvest futures wait on a oneshot whose sender is in the command
/// buffer, and the executor sees those there. A forever park or a false
/// `await_condition` has no channel, so it holds a [`ParkToken`] instead.
#[derive(Clone, Debug, Default)]
pub struct ParkCounter(Arc<std::sync::atomic::AtomicUsize>);

impl ParkCounter {
    /// Returns `true` when at least one token holds a park.
    pub(super) fn is_held(&self) -> bool {
        self.0.load(std::sync::atomic::Ordering::Acquire) > 0
    }
}

/// Marks one Harvest future as parked while it waits (issue #1797).
///
/// The mark is released when the future resolves or is dropped. A dropped
/// future therefore never keeps a cycle suspended.
#[derive(Debug)]
pub(super) struct ParkToken {
    counter: ParkCounter,
    held: bool,
}

impl ParkToken {
    pub(super) fn new(counter: &ParkCounter) -> Self {
        Self {
            counter: counter.clone(),
            held: false,
        }
    }

    pub(super) fn hold(&mut self) {
        if !self.held {
            self.held = true;
            self.counter
                .0
                .fetch_add(1, std::sync::atomic::Ordering::AcqRel);
        }
    }

    pub(super) fn release(&mut self) {
        if self.held {
            self.held = false;
            self.counter
                .0
                .fetch_sub(1, std::sync::atomic::Ordering::AcqRel);
        }
    }
}

impl Drop for ParkToken {
    fn drop(&mut self) {
        self.release();
    }
}

/// The result of [`WorkflowContext::record_entity_snapshot`] (issue #2259).
///
/// `R` is what the caller read from a recorded snapshot.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum EntitySnapshot<R = Value> {
    /// A replay read this recorded snapshot.
    Recorded(R),
    /// The live run recorded this snapshot.
    Live(Value),
    /// The history predates snapshots at this position. Nothing is recorded.
    Absent,
}
