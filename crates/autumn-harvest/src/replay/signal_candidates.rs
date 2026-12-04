//! Unconsumed signal queries and payload-matching candidates.

use serde_json::Value;
use std::collections::HashSet;

use super::{HistoryMatcher, SignalCandidateCursor, SignalPredicate};
use crate::event::WorkflowEvent;

impl HistoryMatcher {
    /// Whether any unclaimed `SignalReceived { signal_name }` remains (issue
    /// #950).
    ///
    /// The signal may be already stashed in `pending_signals`, or still
    /// unconsumed at or after the current cursor.
    ///
    /// A **pure read**: consumes nothing and never moves the cursor. The
    /// strict/canary replay frontier test for a signal wait uses it. There,
    /// "cursor at end of history" is the wrong question. A mixed suspension
    /// batch legitimately leaves a SIBLING branch's events unconsumed ahead of
    /// the cursor, while the signal wait itself has nothing to match. A healthy
    /// in-flight park differs from a real divergence by one fact: whether a
    /// matching signal is still available anywhere.
    #[must_use]
    pub fn has_unconsumed_signal(&self, signal_name: &str) -> bool {
        if self.pending_signals.contains_name(signal_name) {
            return true;
        }
        self.events
            .iter()
            .enumerate()
            .skip(self.cursor)
            .any(|(i, e)| {
                !self.is_consumed(i)
                    && matches!(
                        e,
                        WorkflowEvent::SignalReceived { signal_name: n, .. } if n == signal_name
                    )
            })
    }

    /// [`has_unconsumed_signal`](Self::has_unconsumed_signal) for a
    /// payload-matching wait (issue #1985).
    ///
    /// Only a same-name signal whose payload satisfies `predicate` counts. A
    /// pure read: it consumes nothing and never moves the cursor.
    #[must_use]
    pub fn has_unconsumed_signal_where(
        &self,
        signal_name: &str,
        predicate: &dyn Fn(&Value) -> bool,
    ) -> bool {
        self.signal_candidate_iter(signal_name)
            .any(|(_, payload)| predicate(payload))
    }

    /// [`has_unconsumed_signal`](Self::has_unconsumed_signal) for a verdict
    /// taken by [`match_signal_accepting`](Self::match_signal_accepting)'s
    /// caller (issue #1985). A pure read.
    pub(crate) fn has_unconsumed_signal_accepting(
        &self,
        signal_name: &str,
        accepted: &HashSet<usize>,
    ) -> bool {
        self.signal_candidate_iter(signal_name)
            .any(|(index, _)| accepted.contains(&index))
    }

    /// Every unclaimed `signal_name` signal, as `(event index, payload)`
    /// (issue #1985).
    ///
    /// This is the buffered signals, then the unconsumed `SignalReceived`
    /// events at or after the cursor. That is the order in which
    /// [`match_signal_where`](Self::match_signal_where) examines them. A
    /// payload-matching wait runs its predicate over this list. A pure read.
    #[must_use]
    pub fn signal_candidates(&self, signal_name: &str) -> Vec<(usize, Value)> {
        self.signal_candidate_iter(signal_name)
            .map(|(index, payload)| (index, payload.clone()))
            .collect()
    }

    /// The next candidate of [`signal_candidates`](Self::signal_candidates)
    /// at or after `from`, with the cursor for the lookup after it
    /// (issue #1985).
    ///
    /// It clones one payload and resumes where `from` stopped. A
    /// payload-matching wait takes candidates one at a time, so it stops
    /// cloning at the first payload that its predicate accepts. A pure read.
    #[must_use]
    pub(crate) fn next_signal_candidate(
        &self,
        signal_name: &str,
        from: SignalCandidateCursor,
    ) -> Option<(SignalCandidateCursor, usize, Value)> {
        let event_start = match from {
            SignalCandidateCursor::Buffered(from) => {
                let buffered = self.pending_signals.of_name_from(signal_name, from).next();
                if let Some((push, entry)) = buffered {
                    return Some((
                        SignalCandidateCursor::Buffered(push + 1),
                        entry.index,
                        entry.payload.clone(),
                    ));
                }
                self.cursor
            }
            SignalCandidateCursor::Recorded(event) => event.max(self.cursor),
        };
        self.events
            .iter()
            .enumerate()
            .skip(event_start)
            .find_map(|(index, event)| match event {
                WorkflowEvent::SignalReceived {
                    signal_name: name,
                    payload,
                } if name == signal_name && !self.is_consumed(index) => Some((
                    SignalCandidateCursor::Recorded(index + 1),
                    index,
                    payload.clone(),
                )),
                _ => None,
            })
    }

    /// The candidates of [`signal_candidates`](Self::signal_candidates),
    /// borrowed and in the same order. It clones nothing.
    fn signal_candidate_iter<'s>(
        &'s self,
        signal_name: &'s str,
    ) -> impl Iterator<Item = (usize, &'s Value)> + 's {
        let buffered = self
            .pending_signals
            .of_name(signal_name)
            .map(|(_, entry)| (entry.index, &entry.payload));
        let recorded =
            self.events
                .iter()
                .enumerate()
                .skip(self.cursor)
                .filter_map(move |(index, event)| match event {
                    WorkflowEvent::SignalReceived {
                        signal_name: name,
                        payload,
                    } if name == signal_name && !self.is_consumed(index) => Some((index, payload)),
                    _ => None,
                });
        buffered.chain(recorded)
    }

    /// Takes the payload of the first buffered `signal_name` signal that
    /// `predicate` accepts (issue #1985).
    ///
    /// With no predicate this is the first buffered signal of that name. Each
    /// same-name payload that the predicate rejects is recorded in
    /// `predicate_rejected_signal_events`. The search reads the entries of
    /// one name only (issue #2349).
    pub(super) fn claim_buffered_signal(
        &mut self,
        signal_name: &str,
        predicate: Option<SignalPredicate<'_>>,
    ) -> Option<Value> {
        if self.pending_signals.is_empty() {
            return None;
        }
        let mut claimed = None;
        for (push, entry) in self.pending_signals.of_name(signal_name) {
            match predicate {
                Some(accepts) if !accepts(entry.index, &entry.payload) => {
                    self.predicate_rejected_signal_events.insert(entry.index);
                }
                _ => {
                    claimed = Some(push);
                    break;
                }
            }
        }
        self.pending_signals
            .remove(claimed?)
            .map(|entry| entry.payload)
    }
}
