//! Replay engine for deterministic workflow re-execution.
//!
//! The [`HistoryMatcher`] walks through previously recorded [`WorkflowEvent`]s
//! during replay, matching each workflow command against history to return
//! already-computed results instead of re-executing side effects.
//!
//! This is the core of the durable execution model. When a workflow function
//! calls `execute_activity("send_email", ...)`, the matcher looks in history
//! for a completed result of that activity. If one exists, the matcher returns
//! it directly and avoids a duplicate side effect.

use serde_json::Value;
use std::collections::{HashMap, HashSet};

use crate::activity_scan_index::ActivityScanIndex;
use crate::event::WorkflowEvent;
use crate::signal_stash::{SignalStash, StashedSignal};
use crate::types::UpdateId;
mod activity;
mod activity_scan;
#[cfg(test)]
mod activity_scan_tests;
mod children;
mod consumed;
mod continue_as_new;
mod cursor;
mod external;
mod external_stash;
#[cfg(test)]
mod external_stash_tests;
mod external_terminals;
mod markers;
mod matches;
mod new;
mod race;
mod race_index;
#[cfg(test)]
mod scan_fanout_tests;
mod scan_set;
mod side_effects;
mod signal_candidates;
mod signals;
mod terminal_tail;
#[cfg(test)]
mod tests;
mod timers;
mod updates;
mod versioning;
mod view;

pub use matches::{
    CONTINUE_AS_NEW_SIDE_EFFECT_NAME, ChildOrTimerMatch, ContinueAsNewMatch,
    DEADLINE_PROBE_SIDE_EFFECT_NAME, EntitySnapshotMatch, HistoryMatch, MutexGrantMatch,
    PatchMarkerMatch, SagaMarkerMatch, SideEffectNowMatch, SignalOrTimerMatch, TimerFireMatch,
};
pub(crate) use matches::{
    patch_marker_name, saga_compensated_marker_name, saga_compensation_failed_marker_name,
    version_marker_name,
};

use external_stash::ExternalCalls;
use scan_set::EventIndexSet;

/// The frozen resolution recorded on a `LocalActivityScheduled` event
/// (issue #620, AC8). Returned by
/// [`HistoryMatcher::recorded_local_activity_resolution`].
///
/// `Default` yields the "unresolved legacy" shape (`resolved == false`, both
/// frozen fields `None`). So a pre-#620 event or an absent `activity_id` falls
/// back to live re-derivation on crash recovery.
#[derive(Debug, Clone, Default)]
pub(crate) struct LocalActivityResolution {
    /// `true` for a #620+ event whose frozen fields below are authoritative
    /// (even when `None`); `false` for a legacy event → re-derive live.
    pub(crate) resolved: bool,
    /// The frozen fully-resolved retry policy, or `None`.
    pub(crate) retry_policy: Option<crate::policy::RetryPolicy>,
    /// The frozen fully-resolved `start_to_close` in nanoseconds (full
    /// `Duration` precision), or `None`.
    pub(crate) start_to_close_nanos: Option<u64>,
}

/// The events and stashed signals that [`HistoryMatcher::cut_view`] hides
/// (issue #1984).
pub(crate) struct ViewCut {
    tail: Vec<WorkflowEvent>,
    hidden_signals: Vec<StashedSignal>,
    cursor: usize,
}

/// Walks through recorded workflow events during replay, matching
/// commands against what was previously recorded.
///
/// The cursor advances through events sequentially. During replay
/// (`is_replaying() == true`), each workflow command must match the
/// corresponding event in history. Once the cursor reaches the end
/// of history, new commands produce [`HistoryMatch::NoMatch`] and
/// will be executed for real.
pub struct HistoryMatcher {
    events: Vec<WorkflowEvent>,
    cursor: usize,
    consumed_out_of_order_events: EventIndexSet,
    consumed_signal_events: EventIndexSet,
    /// The signals that a scan crossed before their wait ran, in push order
    /// (issue #2349).
    pending_signals: SignalStash,
    /// The external signals, cancels and awaits drained before their natural
    /// cursor position, and the state of their scan.
    external: Box<ExternalCalls>,
    /// Indices of events that are transparent to command-dispatch replay and
    /// therefore pre-marked consumed (issue #383: `WorkflowExecutionPaused` /
    /// `WorkflowExecutionResumed`). These are pure operator-lifecycle no-ops:
    /// they have no workflow-command counterpart and must never flag
    /// non-determinism, so every scan loop skips them via [`Self::is_consumed`].
    transparent_events: EventIndexSet,
    /// Event indices of the exact `SignalReceived` events that lost a
    /// signal-or-deadline race (issue #476). For each race whose `TimerFired`
    /// precedes a matching signal, the **first** such signal event is the
    /// loser. A late loser is normal in production on the timeout branch, and
    /// the workflow may intentionally never consume it. So
    /// [`Self::has_non_lifecycle_unconsumed`] must not report that specific
    /// event as early-completion non-determinism. Any other unconsumed signal
    /// still flags. Examples are a second same-name delivery, or a loser whose
    /// exemption is spent because a later wait consumed it. The excused signal
    /// stays deliverable to any later signal wait. The exemption only
    /// suppresses the completed-history check, never consumption.
    late_race_signal_events: HashSet<usize>,
    /// `SignalReceived` event indices inside a still-open signal-or-deadline
    /// race window (issue #476) for their signal name. That is, a
    /// `TimerStarted { timer_id: "__signal_timeout:{seq}:{name}" }` precedes the
    /// index, and no matching `TimerFired` is recorded yet at or before it.
    /// These are reserved for `Self::match_signal_or_timer`'s own resolution.
    /// `Self::claim_pending_signal` must never claim them (issue #546). Doing so
    /// would silently flip the race outcome to `TimerWon`, even though the
    /// signal arrived first. A signal recorded *after* its race's `TimerFired`
    /// is an ordinary "late loser", because the race already resolved
    /// `TimerWon`. It is not reserved. It stays fair game for a push handler,
    /// exactly as it stays fair game for a later plain signal wait.
    ///
    /// In practice a push handler can never reach a signal still inside an
    /// open race window anyway. The race's own `TimerStarted` is not one of the
    /// "transparent" events that `Self::drain_early_signals` skips over. So it
    /// hard-blocks the cursor until `Self::match_signal_or_timer` itself
    /// consumes it. This set keeps the guarantee explicit and independently
    /// verified, not an implicit consequence of that scan-ordering detail.
    race_reserved_signal_events: HashSet<usize>,
    /// Deprecated patch ids (issue #687), memoizing whether a `patch:{id}` /
    /// `version:{id}` marker was present anywhere in this history.
    /// [`Self::deprecate_patch`] fills it and marks every such marker consumed.
    /// Positional matching cannot apply here. Phase-2 code calls
    /// `deprecate_patch` at a different, usually earlier, position than the
    /// phase-1 `patched()` call that recorded the marker. So the marker must
    /// become transparent wherever it sits, or it would trip the next `match_*`
    /// as a divergence. The memo keeps a *residual* `patched(id)` call after
    /// `deprecate_patch(id)` deterministic on both live and replay passes. It
    /// returns `true` for phase-1 histories. It returns `false` for phase-0
    /// histories AND for new executions started post-deprecation.
    deprecated_patches: HashMap<String, bool>,
    /// Patch/version ids whose marker was recorded on the **live frontier of
    /// this very cycle** (issue #687). A
    /// [`Self::match_patch_marker`] `NewlyPatched` result or a
    /// [`Self::match_version`] live-frontier `max_version` result means the
    /// context is about to push a `RecordMarker` command. That command exists
    /// only as a pending command, invisible to [`Self::deprecate_patch`]'s
    /// full-history scan. Without this latch, a same-cycle
    /// `patched(id)` → `deprecate_patch(id)` → `patched(id)` sandwich would
    /// memoize `false` live and `true` on every replay pass. That is a
    /// live/replay branch flip and a permanent nd-block (issue #603).
    /// `deprecate_patch` ORs this set into its presence computation, so the
    /// live cycle agrees with every replay cycle.
    patch_ids_recorded_this_cycle: HashSet<String>,
    /// Whether the MOST RECENT cancellable-timer forward scan
    /// ([`Self::match_timer_cancel`] / [`Self::match_timer_or_cancel`], issue
    /// #768) STOPPED at an unconsumed command-bearing event
    /// ([`TimerScanStep::Stop`](matches::TimerScanStep::Stop)). The alternatives are claiming its target or
    /// running off the end of history. Both scans reset this to `false` on
    /// entry (after `prepare_match`) and set it `true` on the `Stop` break.
    ///
    /// A `NoMatch` return paired with this flag `true` means the scan was
    /// **blocked**. A same-id `TimerCancelled`/`TimerFired` (or a genuinely new
    /// cancel/await) is being emitted BEFORE a command history recorded first.
    /// That is a real non-determinism divergence. It differs from a genuine
    /// live-frontier `NoMatch`, where the scan ran off the end and the cursor is
    /// at the frontier. That case is a legitimate new live append.
    /// [`Self::timer_scan_stopped_at_command`] exposes the flag to
    /// `cancel_timer`/`reset_timer`/`await_timer_fire`. They treat a blocked scan
    /// as a divergence in NORMAL worker replay too, not only under strict
    /// `WorkflowReplayer` mode (issue #768).
    timer_scan_stopped_at_command: bool,
    /// Index of the first event of a **terminal-failure tail** (issue #952), or
    /// `None` when this history does not end in a failure.
    ///
    /// A failing decision cycle's history is truncated by construction. The
    /// commands the cycle issued never became events, and no further event can
    /// ever be appended to the sealed run. So [`Self::new`] makes a trailing
    /// terminal `WorkflowFailed` transparent, together with any post-terminal
    /// bookkeeping appended after it. Every `match_*` at that cursor answers
    /// `NoMatch` ("the run is failing") instead of `Diverged`. Once every
    /// pre-terminal event is consumed, the cursor is at the **failing
    /// frontier** ([`Self::at_terminal_failure_frontier`]). There the
    /// strict-replay layers above stop reporting divergence.
    ///
    /// This is deliberately failure-only. A `WorkflowCompleted`/`WorkflowCancelled`
    /// history is verified in full. A `WorkflowFailed` that a `WorkflowRedriven`
    /// (#510) *reopens* is not a tail. That case keeps its own redrive-anchored
    /// transparency rule.
    terminal_failure_tail: Option<usize>,
    /// Whether a replay probe hid the `WorkflowCancelled` seal of this
    /// history (see [`Self::hide_cancel_seal`]).
    ///
    /// A cancel seals a run while its body waits. The body records no event
    /// for the wait, so the seal follows its last command. Once the cursor
    /// consumes every event before the seal, the body sits where the run
    /// stopped. A park there is not a divergence.
    cancel_seal_hidden: bool,
    /// Signal names that a non-blocking claim probed while no unconsumed
    /// command event bounded its scan (issue #1798).
    ///
    /// Such a probe sees every signal recorded up to the end of history. A
    /// cold replay of a longer history lets the same probe see later signals
    /// too. A resident workflow therefore must not resume a wait for one of
    /// these names, because the probe could read the new signal differently.
    frontier_probed_signals: HashSet<String>,
    /// `SignalReceived` event indices that a payload predicate examined and
    /// rejected (issue #1985).
    ///
    /// Such a signal stays deliverable to a later wait. The predicate looked
    /// at it, so [`Self::has_non_lifecycle_unconsumed`] does not report it as
    /// drift. A signal that no code examined still flags. The exemption
    /// travels with the event index, as `late_race_signal_events` does.
    predicate_rejected_signal_events: HashSet<usize>,
    /// The positions that the activity terminal scan reads (issue #2330).
    /// The first scan that leaves its walk builds it. Each later use adds
    /// the new events.
    activity_scan_index: ActivityScanIndex,
    /// The recorded result of each update.
    /// [`Self::match_update`] takes `&self`, so the index sits in a cell.
    update_results: std::cell::RefCell<UpdateResultIndex>,
    /// The timer and signal positions that a settled deadline race reads.
    race_indexes: Box<race_index::RaceIndexes>,
    /// The number of events that the caller lent, if it wants them back
    /// (see [`Self::lend_events`]). `None` means that the matcher owns its
    /// events and can move a payload out of them.
    lent_len: Option<usize>,
    /// The number of events that [`Self::reclaim_events`] gave back, while
    /// the matcher holds none of them. A resident workflow keeps such a
    /// matcher between two decisions (issue #1798), and
    /// [`Self::restore_events`] fills it again.
    released_len: Option<usize>,
    /// The JSON bytes of the first events of a lent history, as
    /// `(count, bytes)`. [`Self::loaded_bytes`] then counts only the events
    /// after them.
    ///
    /// Only a lent matcher keeps it. A lent matcher keeps each event whole,
    /// so a count of its first events stays true. An owned matcher can move
    /// an activity output out of an event, which changes its bytes.
    lent_prefix_bytes: Option<(usize, u64)>,
}

/// The first `UpdateCompleted` or `UpdateFailed` position of each update.
///
/// A scan per lookup costs the history length each time. So N updates cost
/// N times that length. The index is built once and then answers in constant
/// time. It stays off until the scans have walked as many events as the
/// history holds. A matcher that serves one lookup then builds nothing.
///
/// Events only grow at the end (`append_consumed`) or lose and regain one
/// tail (`cut_view`). So a recorded position stays valid. A lookup checks
/// the event at that position, and falls back to a scan if it differs.
#[derive(Debug, Default)]
struct UpdateResultIndex {
    /// The length of the history prefix that the index holds.
    indexed: usize,
    /// Whether the index is in use.
    built: bool,
    /// The events that unindexed lookups walked.
    walked: usize,
    first: HashMap<UpdateId, usize>,
}

/// The update that a result event settles.
const fn update_result_id(event: &WorkflowEvent) -> Option<UpdateId> {
    match event {
        WorkflowEvent::UpdateCompleted { update_id, .. }
        | WorkflowEvent::UpdateFailed { update_id, .. } => Some(*update_id),
        _ => None,
    }
}

/// A signal predicate over `(event index, payload)` (issue #1985).
type SignalPredicate<'a> = &'a dyn Fn(usize, &Value) -> bool;

/// Where a payload-matching wait resumes its candidate scan (issue #1985).
///
/// Buffered signals come first, then the recorded events. Each lookup starts
/// where the last one stopped, so a scan over N candidates stays linear.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum SignalCandidateCursor {
    /// The next push number in `pending_signals` (issue #2349).
    ///
    /// A push number stays with its entry. So a remove between two lookups
    /// skips no entry. A push can give every entry a new number, so the
    /// stash must not take a push between two lookups.
    Buffered(usize),
    /// The next event index.
    Recorded(usize),
}

impl Default for SignalCandidateCursor {
    fn default() -> Self {
        Self::Buffered(0)
    }
}
