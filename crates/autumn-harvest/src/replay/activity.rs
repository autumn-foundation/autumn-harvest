//! Activity and local activity matching.

use serde_json::Value;

use super::matches::HistoryMatch;
use super::{HistoryMatcher, LocalActivityResolution};
use crate::event::WorkflowEvent;
use crate::types::ActivityExecId;

impl HistoryMatcher {
    /// Match an `execute_activity` command against history.
    ///
    /// Expects `ActivityScheduled { name, result_cap: None }` at the current cursor position,
    /// then scans forward for `ActivityCompleted` or `ActivityFailed` with
    /// the same `activity_id`, skipping heartbeat and started events.
    ///
    /// Returns:
    /// - [`HistoryMatch::Matched`] if a completed result is found
    /// - [`HistoryMatch::Failed`] if a failure is found
    /// - [`HistoryMatch::TimedOut`] if a timeout is found
    /// - [`HistoryMatch::NoMatch`] if past end of history
    /// - [`HistoryMatch::Diverged`] if the event at cursor is not the expected activity
    #[allow(clippy::too_many_lines)]
    pub fn match_activity(&mut self, activity_name: &str) -> HistoryMatch {
        if !self.prepare_match() {
            return HistoryMatch::NoMatch;
        }

        // Expect ActivityScheduled at cursor
        let WorkflowEvent::ActivityScheduled {
            activity_id,
            name: recorded_name,
            ..
        } = &self.events[self.cursor]
        else {
            return HistoryMatch::Diverged {
                expected: format!("ActivityScheduled({activity_name})"),
                actual: Self::actual_event_name(&self.events[self.cursor]),

                event_index: i32::try_from(self.cursor).ok(),
            };
        };
        let activity_id = *activity_id;

        // Verify activity name matches
        if recorded_name != activity_name {
            return HistoryMatch::Diverged {
                expected: format!("ActivityScheduled({activity_name})"),
                actual: format!("ActivityScheduled({recorded_name})"),

                event_index: i32::try_from(self.cursor).ok(),
            };
        }

        // Advance past the Scheduled event
        self.cursor += 1;
        self.scan_activity_terminal(activity_id, self.cursor)
    }

    /// Like [`match_activity`](Self::match_activity) but also verifies the input payload.
    ///
    /// Used by the [`WorkflowReplayer`](crate::testing::WorkflowReplayer) to detect
    /// non-determinism caused by changing an activity's input arguments across deployments.
    #[allow(clippy::too_many_lines)]
    pub fn match_activity_strict(&mut self, activity_name: &str, input: &Value) -> HistoryMatch {
        if !self.prepare_match() {
            return HistoryMatch::NoMatch;
        }

        // Extract fields as owned values so the immutable borrow ends before cursor mutation.
        let result = match &self.events[self.cursor] {
            WorkflowEvent::ActivityScheduled {
                activity_id,
                name: recorded_name,
                input: recorded_input,
                ..
            } => {
                if recorded_name != activity_name {
                    return HistoryMatch::Diverged {
                        expected: format!("ActivityScheduled({activity_name})"),
                        actual: format!("ActivityScheduled({recorded_name})"),

                        event_index: i32::try_from(self.cursor).ok(),
                    };
                }
                if recorded_input != input {
                    return HistoryMatch::Diverged {
                        expected: format!(
                            "ActivityScheduled({activity_name}, input={recorded_input})"
                        ),
                        actual: format!("ActivityScheduled({activity_name}, input={input})"),

                        event_index: i32::try_from(self.cursor).ok(),
                    };
                }
                Ok(*activity_id)
            }
            other => Err(HistoryMatch::Diverged {
                expected: format!("ActivityScheduled({activity_name})"),
                actual: Self::actual_event_name(other),

                event_index: i32::try_from(self.cursor).ok(),
            }),
        };
        let activity_id = match result {
            Ok(id) => id,
            Err(diverged) => return diverged,
        };

        self.cursor += 1;
        self.scan_activity_terminal(activity_id, self.cursor)
    }

    /// Match a local activity command against history.
    ///
    /// Expects `LocalActivityScheduled { name }` at the current cursor, then
    /// scans forward for `LocalActivityCompleted` (returns [`HistoryMatch::Matched`])
    /// or exhausts `LocalActivityFailed` events and returns the last failure
    /// (returns [`HistoryMatch::Failed`]).
    ///
    /// Intermediate `LocalActivityFailed` events (when the handler was retried
    /// inline) are skipped; only the final outcome is surfaced to the workflow.
    ///
    /// Returns:
    /// - [`HistoryMatch::Matched`] if the activity eventually succeeded
    /// - [`HistoryMatch::Failed`] if retries were exhausted (last recorded failure)
    /// - [`HistoryMatch::NoMatch`] if past end of history (first-time execution)
    /// - [`HistoryMatch::Diverged`] if history has a different event at this position
    pub fn match_local_activity(&mut self, activity_name: &str) -> HistoryMatch {
        if !self.prepare_match() {
            return HistoryMatch::NoMatch;
        }

        let WorkflowEvent::LocalActivityScheduled {
            activity_id,
            name: recorded_name,
            ..
        } = &self.events[self.cursor]
        else {
            return HistoryMatch::Diverged {
                expected: format!("LocalActivityScheduled({activity_name})"),
                actual: Self::actual_event_name(&self.events[self.cursor]),

                event_index: i32::try_from(self.cursor).ok(),
            };
        };
        let activity_id = *activity_id;

        if recorded_name != activity_name {
            return HistoryMatch::Diverged {
                expected: format!("LocalActivityScheduled({activity_name})"),
                actual: format!("LocalActivityScheduled({recorded_name})"),

                event_index: i32::try_from(self.cursor).ok(),
            };
        }

        // Advance past LocalActivityScheduled
        self.cursor += 1;
        self.scan_local_activity_terminal(activity_id, self.cursor)
    }

    /// Like [`match_local_activity`](Self::match_local_activity) but also verifies the input payload.
    ///
    /// Used by the [`WorkflowReplayer`](crate::testing::WorkflowReplayer) in strict replay mode.
    pub fn match_local_activity_strict(
        &mut self,
        activity_name: &str,
        input: &Value,
    ) -> HistoryMatch {
        if !self.prepare_match() {
            return HistoryMatch::NoMatch;
        }

        let result = match &self.events[self.cursor] {
            WorkflowEvent::LocalActivityScheduled {
                activity_id,
                name: recorded_name,
                input: recorded_input,
                // Issue #620: the recorded resolved retry policy is not part of
                // strict-replay matching (name + input only), so ignore it here.
                ..
            } => {
                if recorded_name != activity_name {
                    return HistoryMatch::Diverged {
                        expected: format!("LocalActivityScheduled({activity_name})"),
                        actual: format!("LocalActivityScheduled({recorded_name})"),

                        event_index: i32::try_from(self.cursor).ok(),
                    };
                }
                if recorded_input != input {
                    return HistoryMatch::Diverged {
                        expected: format!(
                            "LocalActivityScheduled({activity_name}, input={recorded_input})"
                        ),
                        actual: format!("LocalActivityScheduled({activity_name}, input={input})"),

                        event_index: i32::try_from(self.cursor).ok(),
                    };
                }
                Ok(*activity_id)
            }
            other => Err(HistoryMatch::Diverged {
                expected: format!("LocalActivityScheduled({activity_name})"),
                actual: Self::actual_event_name(other),

                event_index: i32::try_from(self.cursor).ok(),
            }),
        };
        let activity_id = match result {
            Ok(id) => id,
            Err(diverged) => return diverged,
        };

        self.cursor += 1;
        match self.scan_local_activity_terminal(activity_id, self.cursor) {
            HistoryMatch::LocalActivityInProgress {
                failed_attempts: 0, ..
            } => HistoryMatch::NoMatch,
            other => other,
        }
    }

    /// The frozen resolution (retry policy + `start_to_close`) a local activity
    /// was scheduled with at first-schedule time (issue #620, AC8).
    /// Read-only, cursor-independent: scans recorded history for the
    /// `LocalActivityScheduled` event carrying `activity_id` and clones its
    /// three additive fields in one pass.
    ///
    /// `resolved` is the disambiguation marker. It is `true` for a #620+ event,
    /// whose frozen `retry_policy`/`start_to_close_nanos` are authoritative on
    /// recovery even when `None` ("explicitly resolved to no floor"). It is
    /// `false` for a pre-#620 legacy event: all three fields are absent, so the
    /// marker deserializes to `false`. The crash-recovery path in
    /// [`WorkflowContext::execute_local_activity_raw`](crate::context::WorkflowContext::execute_local_activity_raw)
    /// treats that as "re-derive from the live defaults" for backward
    /// compatibility. A missing `activity_id` (no matching scheduled event)
    /// reports the same unresolved default.
    #[must_use]
    pub(crate) fn recorded_local_activity_resolution(
        &self,
        activity_id: ActivityExecId,
    ) -> LocalActivityResolution {
        self.events
            .iter()
            .find_map(|ev| match ev {
                WorkflowEvent::LocalActivityScheduled {
                    activity_id: recorded_id,
                    resolved,
                    retry_policy,
                    start_to_close_nanos,
                    ..
                } if *recorded_id == activity_id => Some(LocalActivityResolution {
                    resolved: *resolved,
                    retry_policy: retry_policy.clone(),
                    start_to_close_nanos: *start_to_close_nanos,
                }),
                _ => None,
            })
            .unwrap_or_default()
    }
}
