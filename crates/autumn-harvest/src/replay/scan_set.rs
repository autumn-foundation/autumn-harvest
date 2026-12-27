//! Event index sets, the consumed view and the scan budget.

use std::collections::HashSet;
use std::hash::{BuildHasherDefault, Hasher};

/// Hasher for event indices.
///
/// An event index is a position in the recorded history, not attacker-chosen
/// data, so the default `SipHash` `DoS` resistance buys nothing here. The
/// activity scan calls [`HistoryMatcher::is_consumed`](super::HistoryMatcher::is_consumed) once per scanned event,
/// so hashing cost multiplies with the width of a fan-out. A multiplicative
/// hash spreads sequential indices over the table.
#[derive(Default)]
pub(super) struct EventIndexHasher(u64);

impl Hasher for EventIndexHasher {
    fn finish(&self) -> u64 {
        self.0
    }

    fn write(&mut self, bytes: &[u8]) {
        for byte in bytes {
            self.write_u64(u64::from(*byte));
        }
    }

    fn write_u64(&mut self, value: u64) {
        self.0 = (self.0 ^ value).wrapping_mul(0x9E37_79B9_7F4A_7C15);
    }

    fn write_usize(&mut self, value: usize) {
        self.write_u64(value as u64);
    }
}

/// A set of event indices, hashed with [`EventIndexHasher`].
pub(super) type EventIndexSet = HashSet<usize, BuildHasherDefault<EventIndexHasher>>;

/// The consumed sets of a matcher, borrowed apart from its scan index.
pub(super) struct ConsumedView<'m> {
    pub(super) out_of_order: &'m EventIndexSet,
    pub(super) signals: &'m EventIndexSet,
    pub(super) transparent: &'m EventIndexSet,
}

impl ConsumedView<'_> {
    /// Whether a scan treats the event at `index` as consumed.
    ///
    /// Every scan calls this once per event. Without the hint, a new caller
    /// made the compiler emit a call: +0.8% `Ir` on a cold signal replay
    /// (`docs/performance-race-settle.md`).
    #[inline]
    pub(super) fn contains(&self, index: usize) -> bool {
        #[cfg(test)]
        crate::activity_scan_index::steps::count();
        self.out_of_order.contains(&index)
            || self.signals.contains(&index)
            || self.transparent.contains(&index)
    }
}

/// Returns `hit`. A test build counts one scan step for each stash entry
/// that a search visits (issue #2346).
#[inline]
#[allow(
    clippy::missing_const_for_fn,
    reason = "a test build counts the probe in a thread-local"
)]
pub(super) fn stash_probe(hit: bool) -> bool {
    #[cfg(test)]
    crate::activity_scan_index::steps::count();
    hit
}

/// The fewest events that an activity terminal scan walks one by one before
/// it can move to the activity scan index (issue #2330).
///
/// A settle walks a range up to this length too. It reads the index for a
/// longer range, once the index exists.
pub(super) const LINEAR_SCAN_BUDGET: usize = 4;

/// The walk budget of an activity scan or settle.
///
/// A test can lower it.
#[allow(
    clippy::missing_const_for_fn,
    reason = "a test build reads a thread-local override"
)]
pub(super) fn scan_budget() -> usize {
    #[cfg(test)]
    if let Some(budget) = super::activity_scan_tests::budget_override() {
        return budget;
    }
    LINEAR_SCAN_BUDGET
}
