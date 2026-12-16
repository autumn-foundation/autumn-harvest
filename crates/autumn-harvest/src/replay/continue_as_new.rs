//! Continue-as-new matching.

use serde_json::Value;

use super::HistoryMatcher;
use super::matches::HistoryMatch;
use crate::event::WorkflowEvent;

impl HistoryMatcher {
    /// Match a continue-as-new command against history.
    ///
    /// Expects `WorkflowContinuedAsNew { input, new_workflow_type }` at the
    /// current cursor.
    ///
    /// Both the input **and** the successor type are part of the recorded
    /// command (issue #803). A code change can redirect a continuation to a
    /// different workflow type, or add/remove the cross-type call entirely.
    /// That surfaces as non-determinism, not as a silent fork of the chain into
    /// a different phase on replay. `None` (same type) and `Some(t)` are
    /// distinct recorded intents and never compare equal.
    pub fn match_continue_as_new(
        &mut self,
        input: &Value,
        new_workflow_type: Option<&str>,
    ) -> HistoryMatch {
        if !self.prepare_match() {
            return HistoryMatch::NoMatch;
        }

        let WorkflowEvent::WorkflowContinuedAsNew {
            input: recorded_input,
            new_workflow_type: recorded_type,
            ..
        } = &self.events[self.cursor]
        else {
            return HistoryMatch::Diverged {
                expected: format!("WorkflowContinuedAsNew({input})"),
                actual: Self::actual_event_name(&self.events[self.cursor]),

                event_index: i32::try_from(self.cursor).ok(),
            };
        };

        if recorded_type.as_deref() != new_workflow_type {
            return HistoryMatch::Diverged {
                expected: format!(
                    "WorkflowContinuedAsNewType({})",
                    new_workflow_type.unwrap_or("<same type>")
                ),
                actual: format!(
                    "WorkflowContinuedAsNewType({})",
                    recorded_type.as_deref().unwrap_or("<same type>")
                ),

                event_index: i32::try_from(self.cursor).ok(),
            };
        }

        if recorded_input != input {
            return HistoryMatch::Diverged {
                expected: format!("WorkflowContinuedAsNewInput({input})"),
                actual: format!("WorkflowContinuedAsNewInput({recorded_input})"),

                event_index: i32::try_from(self.cursor).ok(),
            };
        }

        let output = recorded_input.clone();
        self.cursor += 1;
        self.advance_to_next_unconsumed_event();
        HistoryMatch::Matched { output }
    }

    /// Whether the recorded continue-as-new target type equals `expected`
    /// (issue #803).
    ///
    /// It scans back from the cursor, so it can be consulted *after*
    /// [`Self::match_continue_as_new`] has advanced past the event. It exists
    /// solely to back a `debug_assert!` on the `Matched` arm. There the
    /// successor type comes from the live argument, not from history. A
    /// history with no recorded continuation reports `true` (there is nothing
    /// to contradict).
    ///
    /// It reads the last continuation before the cursor, which is the one
    /// just matched. A malformed history can hold two continuations. The
    /// fuzz target found that reading the first one then fired the assert on
    /// a correct match (issue #1835).
    pub(crate) fn recorded_continue_as_new_type_matches(&self, expected: Option<&str>) -> bool {
        let end = self.cursor.min(self.events.len());
        self.events[..end]
            .iter()
            .rev()
            .find_map(|e| match e {
                WorkflowEvent::WorkflowContinuedAsNew {
                    new_workflow_type, ..
                } => Some(new_workflow_type.as_deref() == expected),
                _ => None,
            })
            .unwrap_or(true)
    }
}
