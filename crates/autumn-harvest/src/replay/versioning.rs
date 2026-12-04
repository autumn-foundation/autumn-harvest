//! Version gates and patch markers.

use super::HistoryMatcher;
use super::matches::{PatchMarkerMatch, patch_marker_name, version_marker_name};
use crate::event::WorkflowEvent;

impl HistoryMatcher {
    /// Whether a `version` gate here is past history, as
    /// [`Self::match_version`] decides it (issue #1984).
    pub(crate) fn version_gate_is_live(&mut self) -> bool {
        self.advance_to_next_unconsumed_event();
        !self.is_replaying()
    }

    /// Versioning mechanism for safe workflow code changes.
    ///
    /// Checks the recorded history for a version marker. If the marker is present
    /// in history, returns the recorded version. If not in history (first execution
    /// or unversioned branch), records `max_version` as a marker and returns it.
    ///
    /// This ensures that existing non-deterministic executions continue correctly,
    /// while new executions start on the new `max_version` path.
    pub fn match_version(&mut self, change_id: &str, min_version: u32, max_version: u32) -> u32 {
        self.advance_to_next_unconsumed_event();
        let marker_name = format!("version:{change_id}");

        // Check BEFORE draining: if already past cursor-based history, this is
        // a genuinely new code path → record max_version. The context then
        // pushes a `version:{change_id}` marker command. So latch the id for a
        // same-cycle `deprecate_patch` (issue #687 interop; see
        // `patch_ids_recorded_this_cycle`).
        if !self.is_replaying() {
            self.patch_ids_recorded_this_cycle
                .insert(change_id.to_string());
            return max_version;
        }

        // Now safe to drain ExternalSignal events that may precede this marker
        // in a mixed batch (e.g. tokio::join!(ctx.version(...), signal_external)).
        self.drain_early_signals();

        // After draining: if the cursor is past end, only stashed ExternalSignal
        // events were the remaining history. This is an unversioned position.
        // Return min_version so existing executions stay on the old branch.
        // Do not record a new marker and jump to max_version.
        if !self.is_replaying() {
            return min_version;
        }

        match &self.events[self.cursor] {
            WorkflowEvent::MarkerRecorded { name, details } if *name == marker_name => {
                let version = details
                    .as_u64()
                    .and_then(|v| u32::try_from(v).ok())
                    .unwrap_or(min_version);
                self.cursor += 1;
                self.advance_to_next_unconsumed_event();
                version
            }
            // No marker at current position — old workflow that did not have
            // this version gate. Do not advance the cursor.
            _ => min_version,
        }
    }

    // ── Patch markers (issue #687) ────────────────────────────────────────

    /// Match a `patched(patch_id)` call against recorded history.
    ///
    /// Mirrors [`Self::match_version`]'s scan discipline exactly. But it
    /// returns the three-state [`PatchMarkerMatch`] instead of a numeric
    /// version, so the caller never has to re-derive live-vs-replay after the
    /// fact:
    ///
    /// 1. If `patch_id` was previously deprecated (see
    ///    [`Self::deprecate_patch`]), the memoized presence is returned
    ///    immediately, WITHOUT touching the cursor. That is
    ///    [`PatchMarkerMatch::Recorded`] if history had a marker, and
    ///    [`PatchMarkerMatch::Absent`] otherwise. This keeps a residual
    ///    `patched(id)` call after `deprecate_patch(id)` deterministic.
    /// 2. Past the end of cursor-based history →
    ///    [`PatchMarkerMatch::NewlyPatched`] (live frontier: the caller
    ///    records a fresh marker).
    /// 3. After draining early signal events, if only stashed signal events
    ///    remained → [`PatchMarkerMatch::Absent`]. This is a recorded
    ///    position: the old branch applies, and nothing is recorded.
    /// 4. A `MarkerRecorded` at the cursor named `patch:{id}` **or**
    ///    `version:{id}` → consume it, return [`PatchMarkerMatch::Recorded`].
    ///    The `version:{id}` case is interop. A run that recorded a version
    ///    marker under the old `ctx.version()` API counts as patched. Presence
    ///    alone decides, regardless of the recorded number. `version()` only
    ///    ever records a marker when it returned `max` on live execution.
    /// 5. Anything else at the cursor → [`PatchMarkerMatch::Absent`], cursor
    ///    untouched.
    pub fn match_patch_marker(&mut self, patch_id: &str) -> PatchMarkerMatch {
        if let Some(&present) = self.deprecated_patches.get(patch_id) {
            return if present {
                PatchMarkerMatch::Recorded
            } else {
                PatchMarkerMatch::Absent
            };
        }

        self.advance_to_next_unconsumed_event();

        // Check BEFORE draining: if already past cursor-based history, this is
        // a genuinely new code path → the caller records a fresh marker.
        // Latch the id so a same-cycle `deprecate_patch` sees the marker even
        // though it exists only as a pending command, not in history yet.
        if !self.is_replaying() {
            self.patch_ids_recorded_this_cycle
                .insert(patch_id.to_string());
            return PatchMarkerMatch::NewlyPatched;
        }

        // Now safe to drain ExternalSignal events that may precede this marker
        // in a mixed batch (e.g. tokio::join!(ctx.patched(...), signal_external)).
        self.drain_early_signals();

        // After draining: if the cursor is past the end, only stashed signal
        // events were the remaining history. This is an unpatched recorded
        // position. Take the old branch instead of recording a new marker.
        if !self.is_replaying() {
            return PatchMarkerMatch::Absent;
        }

        let patch_name = patch_marker_name(patch_id);
        let version_name = version_marker_name(patch_id);
        match &self.events[self.cursor] {
            WorkflowEvent::MarkerRecorded { name, .. }
                if *name == patch_name || *name == version_name =>
            {
                self.cursor += 1;
                self.advance_to_next_unconsumed_event();
                PatchMarkerMatch::Recorded
            }
            // No marker at the current position — pre-patch history.
            // Do not advance the cursor.
            _ => PatchMarkerMatch::Absent,
        }
    }

    /// The number of non-cancellable blocks that the history leaves open
    /// (issue #1984).
    pub(crate) fn open_non_cancellable_blocks(&self) -> usize {
        crate::cancellation_scope::open_non_cancellable_blocks(&self.events)
    }

    /// Whether this replay cycle deprecated the gate `patch_id` (issue #1984).
    pub(crate) fn patch_is_deprecated(&self, patch_id: &str) -> bool {
        self.deprecated_patches.contains_key(patch_id)
    }

    /// Deprecate a patch id (issue #687).
    ///
    /// Every recorded `patch:{id}` / `version:{id}` marker becomes transparent
    /// to all later scans. The call also memoizes whether any such marker was
    /// present.
    ///
    /// Positional matching cannot apply here. A phase-1 run recorded the
    /// marker at the old `patched()` call position. Phase-2 code calls
    /// `deprecate_patch(id)` at a different, usually earlier, position. So the
    /// marker must become transparent wherever it sits, or it would trip the
    /// next `match_*` call as a divergence. The full-history scan marks each
    /// matching marker's index consumed. It uses the same consumed-index set
    /// that every scan loop already consults through [`Self::is_consumed`].
    ///
    /// Returns whether a marker was found (memoized, so the call is
    /// idempotent). The memo also drives [`Self::match_patch_marker`], so a
    /// residual `patched(id)` call stays deterministic. On a NEW execution
    /// (empty history) the memo is `false`. So a residual `patched(id)` treats
    /// post-deprecation runs as unpatched. That is the documented footgun, and
    /// its fix is to delete the residual call.
    pub fn deprecate_patch(&mut self, patch_id: &str) -> bool {
        if let Some(&present) = self.deprecated_patches.get(patch_id) {
            return present;
        }

        let patch_name = patch_marker_name(patch_id);
        let version_name = version_marker_name(patch_id);
        // A marker recorded earlier in this SAME cycle (by `patched()` or
        // `version()` on the live frontier) is not in history yet. It is a
        // pending `RecordMarker` command. But it counts as present. Otherwise
        // the live cycle's memo would disagree with every replay cycle's (the
        // sandwich flip, issue #687).
        let mut present = self.patch_ids_recorded_this_cycle.contains(patch_id);
        for (idx, event) in self.events.iter().enumerate() {
            if let WorkflowEvent::MarkerRecorded { name, .. } = event
                && (*name == patch_name || *name == version_name)
            {
                present = true;
                self.consumed_out_of_order_events.insert(idx);
            }
        }
        self.deprecated_patches
            .insert(patch_id.to_string(), present);
        present
    }
}
