//! The stashes of external signals, cancels and awaits.

use serde_json::Value;
use std::collections::{HashMap, VecDeque};
use std::hash::Hash;
use std::ops::Range;

use super::scan_set::stash_probe;
use crate::activity_scan_index::{ExternalKey, ExternalTerminalIndex};
use crate::types::{ExecutionId, ExternalAwaitId, ExternalCancelId, ExternalSignalId};

/// Terminal outcome for an early-drained external signal.
#[derive(Debug, Clone)]
pub(super) enum StashedSignalTerminal {
    Delivered,
    Failed(String),
}

/// An `ExternalSignalRequested` event that was drained early by
/// [`HistoryMatcher::drain_early_signals`](super::HistoryMatcher::drain_early_signals) before the cursor reached the
/// normal matching position.  Stored so that [`HistoryMatcher::match_external_signal`](super::HistoryMatcher::match_external_signal)
/// can return the correct result regardless of where in history the signal
/// pair falls relative to other durable events.
#[derive(Debug, Clone)]
pub(super) struct StashedExternalSignal {
    pub(super) signal_id: ExternalSignalId,
    pub(super) target: crate::types::ExternalTarget,
    pub(super) signal_name: String,
    /// Durable payload from the recorded `ExternalSignalRequested` event.
    /// Carried through so that crash-recovery re-dispatch uses the same
    /// payload that was originally sent, not whatever the workflow currently
    /// passes as an argument.
    pub(super) payload: serde_json::Value,
    /// Durable idempotency key from the recorded `ExternalSignalRequested`
    /// event, reused verbatim on crash-recovery re-dispatch.
    pub(super) idempotency_key: Option<String>,
    pub(super) terminal: Option<StashedSignalTerminal>,
}

/// Terminal outcome for an early-drained external cancel.
#[derive(Debug, Clone)]
pub(super) enum StashedCancelTerminal {
    Delivered,
    Failed(String),
}

/// An `ExternalCancelRequested` event that was drained early (mirrors
/// `StashedExternalSignal` for the cancel primitive, issue #492).
#[derive(Debug, Clone)]
pub(super) struct StashedExternalCancel {
    pub(super) cancel_id: ExternalCancelId,
    pub(super) target: crate::types::ExternalTarget,
    pub(super) terminal: Option<StashedCancelTerminal>,
}

/// Terminal outcome for an early-drained external await (issue #757).
#[derive(Debug, Clone)]
pub(super) enum StashedAwaitTerminal {
    /// Target reached `COMPLETED` — carries the recorded output value.
    Resolved(Value),
    /// Target reached a non-`COMPLETED` terminal state (or was unknown) —
    /// carries the recorded reason code + typed failure fields.
    Failed {
        reason_code: String,
        message: Option<String>,
        error_type: Option<String>,
        details: Option<Value>,
        non_retryable: Option<bool>,
    },
}

/// An `ExternalAwaitRequested` event that was drained early (mirrors
/// `StashedExternalCancel` for the await primitive, issue #757).
#[derive(Debug, Clone)]
pub(super) struct StashedExternalAwait {
    pub(super) await_id: ExternalAwaitId,
    pub(super) target: ExecutionId,
    pub(super) terminal: Option<StashedAwaitTerminal>,
}

/// The range that the external stash scan settled, and the keys stashed
/// since then (issue #2346).
///
/// A terminal changes the stash only when its key has an eligible entry. A
/// signal or cancel entry is always eligible. An await entry is eligible
/// while it is open. From one scan with work to the next, no unconsumed
/// terminal inside `covered` matches an eligible entry, unless its key is in
/// `new_keys`.
///
/// The changes between two scans keep that rule. A push notes its key. A
/// remove, or a new terminal on an entry, can only make an entry ineligible.
/// A consumed event stays consumed. A cursor move and a view change do not
/// change `covered`, and the scan compares the two at its start. So inside
/// `covered`, a scan reads the new keys only. `docs/design/DESIGN-2346.md`
/// gives the full argument.
#[derive(Debug)]
pub(super) struct ExternalScanMemo {
    /// The positions that the rule covers.
    pub(super) covered: Range<usize>,
    /// The keys of the entries that the matcher stashed since the last scan
    /// with work. A key can repeat.
    pub(super) new_keys: Vec<ExternalKey>,
}

impl ExternalScanMemo {
    /// The memo of an empty stash. No terminal can match, so the rule covers
    /// every position.
    const fn new() -> Self {
        Self {
            covered: 0..usize::MAX,
            new_keys: Vec::new(),
        }
    }

    /// Resets the memo for an empty stash. It keeps the capacity of the key
    /// list.
    pub(super) fn clear(&mut self) {
        self.covered = 0..usize::MAX;
        self.new_keys.clear();
    }
}

/// A stash entry with an id. A terminal event finds its entry by that id.
pub(super) trait StashEntry {
    type Id: Copy + Eq + Hash;

    fn id(&self) -> Self::Id;
}

impl StashEntry for StashedExternalSignal {
    type Id = ExternalSignalId;

    fn id(&self) -> ExternalSignalId {
        self.signal_id
    }
}

impl StashEntry for StashedExternalCancel {
    type Id = ExternalCancelId;

    fn id(&self) -> ExternalCancelId {
        self.cancel_id
    }
}

impl StashEntry for StashedExternalAwait {
    type Id = ExternalAwaitId;

    fn id(&self) -> ExternalAwaitId {
        self.await_id
    }
}

/// The first entry of one id in an [`ExternalStash`], and the number of
/// entries with that id.
#[derive(Debug, Clone, Copy)]
struct IdEntries {
    /// The push number of the first entry.
    first: u64,
    count: usize,
}

/// The stashed calls of one external kind, in push order (issue #2346).
///
/// A terminal event finds the first entry of its id. A linear search costs
/// O(n), so a fan-out of n calls cost O(n²). A map from each id to its first
/// entry makes the search cost O(1) for a fan-out in order, and O(log n)
/// otherwise. A workflow gives each call a new id. A history with a repeated
/// id still replays. A search for that id walks every entry after the first
/// entry of the id, so it costs up to the number of later entries.
///
/// A remove from the front costs O(1). A fan-out matches its entries in
/// push order, so it removes them from the front.
pub(super) struct ExternalStash<T: StashEntry> {
    /// Each entry with its push number. The numbers grow, so the deque stays
    /// sorted by them.
    entries: VecDeque<(u64, T)>,
    /// The push number of the next entry.
    next: u64,
    /// The first entry and the entry count of each id in the stash.
    ids: HashMap<T::Id, IdEntries>,
}

impl<T: StashEntry> ExternalStash<T> {
    pub(super) fn new() -> Self {
        Self {
            entries: VecDeque::new(),
            next: 0,
            ids: HashMap::new(),
        }
    }

    pub(super) fn len(&self) -> usize {
        self.entries.len()
    }

    pub(super) fn is_empty(&self) -> bool {
        self.entries.is_empty()
    }

    /// Adds `entry` at the end.
    pub(super) fn push_back(&mut self, entry: T) {
        let push = self.next;
        self.next += 1;
        self.ids
            .entry(entry.id())
            .and_modify(|ids| ids.count += 1)
            .or_insert(IdEntries {
                first: push,
                count: 1,
            });
        self.entries.push_back((push, entry));
    }

    /// Whether an entry with `id` is in the stash.
    pub(super) fn contains(&self, id: T::Id) -> bool {
        stash_probe(true);
        self.ids.contains_key(&id)
    }

    /// The position of the entry with push number `push`.
    ///
    /// While every remove takes the front entry, the push numbers have no
    /// gaps, so the first guess is right. A remove anywhere else leaves a
    /// gap, and a binary search then finds the entry.
    fn position(&self, push: u64) -> Option<usize> {
        stash_probe(true);
        let front = self.entries.front()?.0;
        let guess = usize::try_from(push.checked_sub(front)?).ok()?;
        if self.entries.get(guess).is_some_and(|(at, _)| *at == push) {
            return Some(guess);
        }
        self.entries
            .binary_search_by(|(at, _)| {
                stash_probe(true);
                at.cmp(&push)
            })
            .ok()
    }

    /// The first entry with `id` that `accept` takes.
    pub(super) fn first_mut(&mut self, id: T::Id, accept: impl Fn(&T) -> bool) -> Option<&mut T> {
        let ids = *self.ids.get(&id)?;
        let start = self.position(ids.first)?;
        let at = if ids.count == 1 {
            accept(&self.entries[start].1).then_some(start)?
        } else {
            // A repeated id walks every later entry, of any id.
            (start..self.entries.len()).find(|&at| {
                let entry = &self.entries[at].1;
                stash_probe(entry.id() == id && accept(entry))
            })?
        };
        Some(&mut self.entries[at].1)
    }

    /// Removes and returns the first entry that `accept` takes.
    pub(super) fn remove_first(&mut self, accept: impl Fn(&T) -> bool) -> Option<T> {
        let at = self
            .entries
            .iter()
            .position(|(_, entry)| stash_probe(accept(entry)))?;
        let (push, entry) = self.entries.remove(at)?;
        let id = entry.id();
        let next_of_id = || {
            self.entries
                .range(at..)
                .find(|(_, other)| stash_probe(other.id() == id))
                .map(|(other, _)| *other)
        };
        match self.ids.get(&id).copied() {
            Some(ids) if ids.count > 1 => {
                let first = if ids.first == push {
                    next_of_id()
                } else {
                    Some(ids.first)
                };
                match first {
                    Some(first) => {
                        self.ids.insert(
                            id,
                            IdEntries {
                                first,
                                count: ids.count - 1,
                            },
                        );
                    }
                    None => {
                        self.ids.remove(&id);
                    }
                }
            }
            _ => {
                self.ids.remove(&id);
            }
        }
        Some(entry)
    }

    /// The entries in push order, for a test that reads or sets a terminal.
    #[cfg(test)]
    pub(super) fn iter_mut(&mut self) -> impl Iterator<Item = &mut T> {
        self.entries.iter_mut().map(|(_, entry)| entry)
    }
}

impl<T: StashEntry> std::ops::Index<usize> for ExternalStash<T> {
    type Output = T;

    fn index(&self, index: usize) -> &T {
        &self.entries[index].1
    }
}

/// Prints the entries only. The push numbers and the id map follow from
/// them, and the map has no fixed order.
impl<T: StashEntry + std::fmt::Debug> std::fmt::Debug for ExternalStash<T> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_list()
            .entries(self.entries.iter().map(|(_, entry)| entry))
            .finish()
    }
}

/// The early-drained external calls of a matcher, and the state of their
/// scan.
///
/// A `WorkflowContext` holds its matcher inline, and some workflow futures
/// hold a context. The box keeps that matcher small, so those futures stay
/// under the `clippy::large_futures` limit (issue #2346).
#[derive(Debug)]
pub(super) struct ExternalCalls {
    /// External signals drained before their natural cursor position, e.g.
    /// when signal events appear before `ActivityScheduled` or `TimerStarted`
    /// events in a mixed-batch history.
    ///
    /// Push onto the three stashes only through a `stash_external_*_request`
    /// helper. The helper notes the key in `memo`. A push without the note
    /// makes the external scan skip a terminal (issue #2346).
    pub(super) signals: ExternalStash<StashedExternalSignal>,
    /// External cancels drained before their natural cursor position (issue #492).
    pub(super) cancels: ExternalStash<StashedExternalCancel>,
    /// External awaits drained before their natural cursor position (issue #757).
    pub(super) awaits: ExternalStash<StashedExternalAwait>,
    /// The range that the external stash scan settled, and the keys stashed
    /// since then (issue #2346).
    pub(super) memo: ExternalScanMemo,
    /// The external terminal events. The first external stash scan with
    /// work builds it (issue #2346).
    pub(super) index: ExternalTerminalIndex,
}

impl ExternalCalls {
    pub(super) fn new() -> Self {
        Self {
            signals: ExternalStash::new(),
            cancels: ExternalStash::new(),
            awaits: ExternalStash::new(),
            memo: ExternalScanMemo::new(),
            index: ExternalTerminalIndex::default(),
        }
    }
}
