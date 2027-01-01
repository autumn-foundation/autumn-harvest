//! Update handler bookkeeping and update results.

use serde_json::Value;
use std::collections::HashSet;

use super::matches::HistoryMatch;
use super::{HistoryMatcher, update_result_id};
use crate::event::WorkflowEvent;
use crate::types::UpdateId;

impl HistoryMatcher {
    /// Returns the update ids admitted but not yet completed or failed, up to
    /// the specified event index.
    ///
    /// `unfinished_update_handlers_at_index`, `unfinished_update_handler_count_at_index`
    /// and `all_handlers_finished_at_index` each reshape this one scan.
    fn active_update_handlers_at_index(&self, index: usize) -> HashSet<UpdateId> {
        let events_slice = &self.events[..index];
        let has_updates = events_slice
            .iter()
            .any(|event| matches!(event, WorkflowEvent::UpdateAdmitted { .. }));
        if !has_updates {
            return HashSet::new();
        }

        let mut active = HashSet::new();
        for event in events_slice {
            match event {
                WorkflowEvent::UpdateAdmitted { update_id, .. } => {
                    active.insert(*update_id);
                }
                WorkflowEvent::UpdateCompleted { update_id, .. }
                | WorkflowEvent::UpdateFailed { update_id, .. } => {
                    active.remove(update_id);
                }
                _ => {}
            }
        }
        active
    }

    /// Returns the IDs of all updates that were admitted but have not completed or failed
    /// up to the specified event index.
    #[must_use]
    pub fn unfinished_update_handlers_at_index(&self, index: usize) -> Vec<UpdateId> {
        self.active_update_handlers_at_index(index)
            .into_iter()
            .collect()
    }

    /// Returns the IDs of all updates that were admitted but have not completed or failed.
    #[must_use]
    pub fn unfinished_update_handlers(&self) -> Vec<UpdateId> {
        self.unfinished_update_handlers_at_index(self.cursor)
    }

    /// Returns the IDs of all updates that were admitted but have not completed or failed in the full history.
    #[must_use]
    pub fn unfinished_update_handlers_at_end(&self) -> Vec<UpdateId> {
        self.unfinished_update_handlers_at_index(self.events.len())
    }

    /// Returns the number of unfinished update handlers up to the specified index.
    #[must_use]
    pub fn unfinished_update_handler_count_at_index(&self, index: usize) -> usize {
        self.active_update_handlers_at_index(index).len()
    }

    /// Returns the number of unfinished update handlers.
    #[must_use]
    pub fn unfinished_update_handler_count(&self) -> usize {
        self.unfinished_update_handler_count_at_index(self.cursor)
    }

    /// Returns the number of unfinished update handlers in the full history.
    #[must_use]
    pub fn unfinished_update_handler_count_at_end(&self) -> usize {
        self.unfinished_update_handler_count_at_index(self.events.len())
    }

    /// Returns `true` if all admitted update handlers have completed or failed up to the specified index.
    #[must_use]
    pub fn all_handlers_finished_at_index(&self, index: usize) -> bool {
        self.active_update_handlers_at_index(index).is_empty()
    }

    /// Returns `true` if all admitted update handlers have completed or failed.
    #[must_use]
    pub fn all_handlers_finished(&self) -> bool {
        self.all_handlers_finished_at_index(self.cursor)
    }

    /// Returns `true` if all admitted update handlers have completed or failed in the full history.
    #[must_use]
    pub fn all_handlers_finished_at_end(&self) -> bool {
        self.all_handlers_finished_at_index(self.events.len())
    }

    // ── Update primitive (issue #140) ─────────────────────────────────────

    /// Look up the recorded result for a specific update by `update_id`.
    ///
    /// Unlike the cursor-based activity/timer/signal matching methods, this
    /// performs a full-history scan keyed by `update_id`. It does **not**
    /// advance the cursor — update events are managed independently of the
    /// main workflow replay sequence.
    ///
    /// Returns:
    /// - [`HistoryMatch::Matched`] if `UpdateCompleted` with the given ID is found.
    /// - [`HistoryMatch::Failed`] if `UpdateFailed` with the given ID is found.
    /// - [`HistoryMatch::NoMatch`] if only `UpdateAdmitted` exists (in-flight) or
    ///   if the ID is entirely unknown.
    #[must_use]
    pub fn match_update(&self, update_id: UpdateId) -> HistoryMatch {
        let mut index = self.update_results.borrow_mut();
        // A cut view hides a tail. The index then holds positions that are
        // not visible, so the lookup scans instead.
        if index.indexed <= self.events.len() {
            if index.walked >= self.events.len() {
                index.built = true;
            }
            if index.built {
                for (position, event) in self.events.iter().enumerate().skip(index.indexed) {
                    if let Some(id) = update_result_id(event) {
                        index.first.entry(id).or_insert(position);
                    }
                }
                index.indexed = self.events.len();
                return index
                    .first
                    .get(&update_id)
                    .map_or(HistoryMatch::NoMatch, |&at| {
                        Self::update_result(&self.events[at], update_id)
                    });
            }
        }
        let (result, walked) = Self::scan_update(&self.events, update_id);
        index.walked += walked;
        result
    }

    /// One lookup per loaded history: polling never reuses a replay index.
    #[cfg(any(feature = "db", test))]
    pub(crate) fn match_update_once(events: &[WorkflowEvent], update_id: UpdateId) -> HistoryMatch {
        Self::scan_update(events, update_id).0
    }

    /// Return the first terminal result and the number of events inspected.
    fn scan_update(events: &[WorkflowEvent], update_id: UpdateId) -> (HistoryMatch, usize) {
        for (at, event) in events.iter().enumerate() {
            if update_result_id(event) == Some(update_id) {
                return (Self::update_result(event, update_id), at + 1);
            }
        }
        (HistoryMatch::NoMatch, events.len())
    }

    /// The match for the result event of `update_id`.
    fn update_result(event: &WorkflowEvent, update_id: UpdateId) -> HistoryMatch {
        match event {
            WorkflowEvent::UpdateCompleted { output, .. } => HistoryMatch::Matched {
                output: output.clone(),
            },
            WorkflowEvent::UpdateFailed { error, .. } => HistoryMatch::Failed {
                error: error.clone(),
                attempt: 1,
                error_type: "Error".to_string(),
                details: None,
                non_retryable: false,
            },
            _ => {
                debug_assert_eq!(update_result_id(event), Some(update_id));
                HistoryMatch::NoMatch
            }
        }
    }

    /// Return all `UpdateAdmitted` events that do not have a paired
    /// `UpdateCompleted` or `UpdateFailed` event in history.
    ///
    /// The worker calls this on restart to discover in-flight updates that
    /// must be re-dispatched to their registered handlers.
    ///
    /// Returns a `Vec` of `(update_id, handler_name, input)` tuples.
    #[must_use]
    pub fn drain_admitted_updates(&self) -> Vec<(UpdateId, String, Value)> {
        // Collect IDs of completed/failed updates.
        let mut resolved: std::collections::HashSet<UpdateId> = std::collections::HashSet::new();
        for event in &self.events {
            match event {
                WorkflowEvent::UpdateCompleted { update_id, .. }
                | WorkflowEvent::UpdateFailed { update_id, .. } => {
                    resolved.insert(*update_id);
                }
                _ => {}
            }
        }

        // Return admitted updates that are not yet resolved.
        self.events
            .iter()
            .filter_map(|event| {
                if let WorkflowEvent::UpdateAdmitted {
                    update_id,
                    name,
                    input,
                    ..
                } = event
                    && !resolved.contains(update_id)
                {
                    return Some((*update_id, name.clone(), input.clone()));
                }
                None
            })
            .collect()
    }
}
