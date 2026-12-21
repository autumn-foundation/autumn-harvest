//! Side effects, entity snapshots and the continue-as-new decision.

use serde_json::Value;

use super::HistoryMatcher;
use super::matches::{
    CONTINUE_AS_NEW_SIDE_EFFECT_NAME, ContinueAsNewMatch, DEADLINE_PROBE_SIDE_EFFECT_NAME,
    EntitySnapshotMatch, HistoryMatch, SideEffectNowMatch,
};
use crate::event::{SideEffectKind, WorkflowEvent};

impl HistoryMatcher {
    /// Match a version gate against history.
    ///
    /// Looks for a `MarkerRecorded { name: "version:{change_id}" }` at
    /// the current cursor position.
    ///
    /// Returns:
    /// - The recorded version if a matching marker is found
    /// - `min_version` if no marker exists (old workflow before versioning)
    /// - `max_version` if past end of history (new code path)
    #[must_use]
    pub fn match_side_effect(&mut self, side_effect_id: &str) -> HistoryMatch {
        self.match_side_effect_event(SideEffectKind::Custom, Some(side_effect_id))
    }

    /// Match a deterministic side-effect capture against history (issue #384).
    ///
    /// All of the `WorkflowContext` deterministic primitives lower onto a single
    /// [`WorkflowEvent::SideEffectRecorded`] variant: `system_now()`,
    /// `new_uuid()`, `random_*()`, and `side_effect()`. Each matches through
    /// this method in command (cursor) order. The recorded `value` is returned
    /// via [`HistoryMatch::Matched`].
    ///
    /// `kind` distinguishes the built-in helper; `name` is `Some` only for the
    /// author-named `side_effect()` path. A mismatch in either the `kind` or the
    /// `name` at the current cursor surfaces as [`HistoryMatch::Diverged`] with
    /// the same diagnostic quality as the activity-mismatch path.
    ///
    /// **Backward compatibility:** the pre-#384 `side_effect()` implementation
    /// lowered onto `MarkerRecorded { name: "side_effect:{id}" }`. For the
    /// `Custom` + named case this method also accepts that legacy marker so
    /// in-flight executions recorded under the old engine replay unchanged.
    ///
    /// Uses `prepare_match` so `drain_early_signals` skips `ExternalSignal`
    /// events that may have been written before this capture in a mixed batch.
    #[must_use]
    pub fn match_side_effect_event(
        &mut self,
        kind: SideEffectKind,
        name: Option<&str>,
    ) -> HistoryMatch {
        if !self.prepare_match() {
            return HistoryMatch::NoMatch;
        }

        match &self.events[self.cursor] {
            WorkflowEvent::SideEffectRecorded {
                kind: recorded_kind,
                name: recorded_name,
                value,
            } if *recorded_kind == kind && recorded_name.as_deref() == name => {
                let output = value.clone();
                self.cursor += 1;
                self.advance_to_next_unconsumed_event();
                HistoryMatch::Matched { output }
            }
            WorkflowEvent::MarkerRecorded {
                name: marker_name,
                details,
            } if kind == SideEffectKind::Custom
                // Legacy marker: the old `side_effect()` recorded `side_effect:{id}`.
                && name.is_some_and(|n| marker_name.strip_prefix("side_effect:") == Some(n)) =>
            {
                let output = details.clone();
                self.cursor += 1;
                self.advance_to_next_unconsumed_event();
                HistoryMatch::Matched { output }
            }
            other => HistoryMatch::Diverged {
                expected: name.map_or_else(
                    || format!("SideEffectRecorded({})", kind.as_str()),
                    |n| format!("SideEffectRecorded({}:{n})", kind.as_str()),
                ),
                actual: Self::actual_event_name(other),

                event_index: i32::try_from(self.cursor).ok(),
            },
        }
    }

    /// Tolerant deadline-branch wall-clock read (issue #772).
    ///
    /// Peeks the cursor for the deadline probe's own recorded clock read, a
    /// `SideEffectRecorded { kind: Now, name: Some(DEADLINE_PROBE_SIDE_EFFECT_NAME) }`.
    /// It resolves to one of three states; see [`SideEffectNowMatch`] for the
    /// full rationale. Unlike the strict
    /// [`match_side_effect_event`](Self::match_side_effect_event), a cursor
    /// holding any *other* recorded event resolves to
    /// [`SideEffectNowMatch::NotRecorded`] (cursor untouched, no divergence)
    /// rather than [`HistoryMatch::Diverged`].
    ///
    /// **Reserved-name gating (migration safety).** The probe matches ONLY its
    /// own sentinel-named `Now`. A `SideEffectRecorded { kind: Now, name: None }`
    /// at the cursor is an author-side
    /// [`system_now`](crate::context::WorkflowContext::system_now) read. It is
    /// a real value that the workflow's own code consumes. So it resolves to
    /// `NotRecorded` (cursor untouched), and the probe never steals it. This
    /// lets a pre-#772 history replay cleanly on upgrade when its
    /// `should_continue_as_new()` check sits immediately before a
    /// `ctx.system_now()`/`sleep_until()` call. The deadline branch degrades to
    /// history-count-only for the pre-upgrade recorded portion. The user's own
    /// `Now` is matched by its own strict read.
    ///
    /// Uses the same [`prepare_match`](Self::prepare_match) preamble as the
    /// strict matcher, so it lands on exactly the same cursor position. The
    /// only difference is the non-diverging treatment of a non-probe event.
    #[must_use]
    pub fn match_side_effect_now_tolerant(&mut self) -> SideEffectNowMatch {
        if !self.prepare_match() {
            // Past the end of recorded history — the live frontier.
            return SideEffectNowMatch::Frontier;
        }
        match &self.events[self.cursor] {
            WorkflowEvent::SideEffectRecorded {
                kind: SideEffectKind::Now,
                name: Some(name),
                value,
            } if name == DEADLINE_PROBE_SIDE_EFFECT_NAME => {
                // Recorded `Now` values are always a JSON integer (millis). A
                // malformed value is treated as "unavailable" rather than
                // diverging (fail-safe; practically unreachable).
                match value.as_i64() {
                    Some(millis) => {
                        self.cursor += 1;
                        self.advance_to_next_unconsumed_event();
                        SideEffectNowMatch::Matched { millis }
                    }
                    None => SideEffectNowMatch::NotRecorded,
                }
            }
            // This covers any other recorded event, including a user
            // `system_now()` Now (`{ kind: Now, name: None }`) or a
            // differently-named `Now`. Do NOT consume the cursor, and do NOT
            // diverge. The deadline branch degrades to history-count-only for
            // the recorded portion of a pre-#772 history. A user `Now` is left
            // for its own strict read to consume.
            _ => SideEffectNowMatch::NotRecorded,
        }
    }

    /// Replay a keyed-entity state snapshot named `name` (issue #2259).
    ///
    /// The matcher is tolerant, as the deadline probe is. A history from
    /// before issue #2259 has another event here, so the call reads
    /// [`EntitySnapshotMatch::NotRecorded`] and leaves the cursor in place.
    /// The next real command still finds a true divergence.
    ///
    /// Only [`SideEffectKind::EntityState`] matches. A `Custom` side effect
    /// with the same name is user data.
    #[must_use]
    pub fn match_entity_snapshot(&mut self, name: &str) -> EntitySnapshotMatch {
        self.read_entity_snapshot(name, Value::clone)
    }

    /// Match a keyed-entity snapshot as
    /// [`match_entity_snapshot`](Self::match_entity_snapshot) does, and read
    /// the recorded value in place.
    ///
    /// `read` runs only in the `Matched` arm, on the value in the history.
    /// So a caller that decodes the snapshot makes no copy of it first.
    pub(crate) fn read_entity_snapshot<V>(
        &mut self,
        name: &str,
        read: impl FnOnce(&Value) -> V,
    ) -> EntitySnapshotMatch<V> {
        if !self.prepare_match() {
            return EntitySnapshotMatch::Frontier;
        }
        match &self.events[self.cursor] {
            WorkflowEvent::SideEffectRecorded {
                kind: SideEffectKind::EntityState,
                name: recorded,
                value,
            } => {
                if recorded.as_deref() != Some(name) {
                    return EntitySnapshotMatch::Diverged {
                        actual: recorded.clone().unwrap_or_default(),
                    };
                }
                let value = read(value);
                self.cursor += 1;
                self.advance_to_next_unconsumed_event();
                EntitySnapshotMatch::Matched { value }
            }
            _ => EntitySnapshotMatch::NotRecorded,
        }
    }

    /// Replay a `should_continue_as_new()` history-size decision (issue #2080).
    ///
    /// Reads the cursor, never the loaded event count, so the answer does not
    /// change when the loaded history grows.
    ///
    /// - A recorded decision is consumed and gives its value.
    /// - A `WorkflowContinuedAsNew` event is a checkpoint from a history that
    ///   predates the record. It is left in place and reads as `true`. A
    ///   deadline probe clock read before it does not change that.
    /// - Any other event is a history that predates the record. It reads as
    ///   `false`, with the cursor untouched.
    /// - A cursor past the end is the live frontier.
    #[must_use]
    pub fn match_continue_as_new_decision(&mut self) -> ContinueAsNewMatch {
        if !self.prepare_match() {
            return ContinueAsNewMatch::Frontier;
        }
        match &self.events[self.cursor] {
            WorkflowEvent::SideEffectRecorded {
                kind: SideEffectKind::Custom,
                name: Some(name),
                value: Value::Bool(decision),
            } if name == CONTINUE_AS_NEW_SIDE_EFFECT_NAME => {
                let decision = *decision;
                self.cursor += 1;
                self.advance_to_next_unconsumed_event();
                if decision {
                    ContinueAsNewMatch::True
                } else {
                    ContinueAsNewMatch::False
                }
            }
            WorkflowEvent::WorkflowContinuedAsNew { .. } => ContinueAsNewMatch::True,
            // A legacy run with an execution timeout reads its deadline clock
            // before the checkpoint. Look past that one event.
            probe if Self::is_deadline_probe_event(probe) => {
                let mut next = self.cursor + 1;
                while self.is_consumed(next) {
                    next += 1;
                }
                match self.events.get(next) {
                    Some(WorkflowEvent::WorkflowContinuedAsNew { .. }) => ContinueAsNewMatch::True,
                    _ => ContinueAsNewMatch::False,
                }
            }
            _ => ContinueAsNewMatch::False,
        }
    }

    fn is_deadline_probe_event(event: &WorkflowEvent) -> bool {
        matches!(
            event,
            WorkflowEvent::SideEffectRecorded {
                kind: SideEffectKind::Now,
                name: Some(name),
                ..
            } if name == DEADLINE_PROBE_SIDE_EFFECT_NAME
        )
    }
}
