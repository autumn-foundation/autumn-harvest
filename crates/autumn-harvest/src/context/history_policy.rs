//! Shared state, history caps and the history policy of a workflow run.

use crate::error::{HarvestError, HarvestResult};
use serde_json::Value;
use std::any::{Any, TypeId};
use std::collections::HashMap;
use std::sync::Arc;

/// Runtime map of typed shared state registered on the harvest builder.
pub type SharedStateMap = HashMap<TypeId, Box<dyn Any + Send + Sync>>;

/// Shared reference to the registered typed state map.
pub type SharedState = Arc<SharedStateMap>;

/// Create an empty shared-state map.
#[must_use]
pub fn empty_shared_state() -> SharedState {
    Arc::new(HashMap::new())
}

/// Default soft history-size threshold for recommending `continue_as_new`.
pub const DEFAULT_HISTORY_CONTINUE_AS_NEW_THRESHOLD: u64 = 10_000;

/// Default hard cap on durable history events per run (issue #1804).
///
/// A run that reaches this count fails and moves to the DLQ with
/// `HistoryCapExceeded`. Temporal terminates at 51,200 events.
pub const DEFAULT_HISTORY_EVENT_HARD_CAP: u64 = 50_000;

/// Default hard cap on stored history bytes per run (issue #1804): 50 MiB.
///
/// The worker measures `pg_column_size(event_data)`, the same measure as the
/// tenant `max_history_bytes` quota. A run that reaches the cap fails and moves
/// to the DLQ with `HistoryBytesCapExceeded`.
pub const DEFAULT_HISTORY_BYTE_HARD_CAP: u64 = 50 * 1024 * 1024;

/// Default deadline-fraction trigger for [`WorkflowContext::should_continue_as_new`]
/// (issue #772).
///
/// The fraction of a workflow's `execution_timeout` budget that must be consumed
/// before a deadline-driven checkpoint is recommended. `0.8` means the workflow
/// is advised to `continue_as_new` once it is within the final 20% of its
/// deadline.
pub const DEFAULT_CONTINUE_AS_NEW_DEADLINE_FRACTION: f64 = 0.8;

/// Default fraction of [`WorkflowHistoryPolicy::event_hard_cap`] at which the
/// operator early-warning soft threshold fires (issue #704).
///
/// `0.2048` warns a still-running execution at 20.48% of the hard cap. Under
/// the default cap that is 10,240 events, the same as Temporal's warning
/// point (issue #1804). The gap gives an operator time to act before the cap
/// fails the run.
///
/// The warning sits above the default `continue_as_new` threshold of 10,000.
/// [`WorkflowContext::should_continue_as_new`] turns true only past that
/// threshold. A warning at exactly 10,000 would page every run that rotates
/// on the advisory. The 240-event margin covers the rotating decision.
pub const DEFAULT_HISTORY_BLOAT_WARN_FRACTION: f64 = 0.2048;

/// Upper clamp for [`WorkflowContext::with_history_bloat_warn_fraction`]
/// (issue #704, PR #1139).
///
/// The clamp is **strictly below `1.0`**, unlike the similar
/// [`DEFAULT_CONTINUE_AS_NEW_DEADLINE_FRACTION`] knob, which clamps to
/// `[0.0, 1.0]`. In `worker.rs`, the hard-cap force-fail check runs *before*
/// the warn-fraction crossing check on the same decision cycle. It returns
/// early as soon as `current_history_event_count >= cap`. A fraction of `1.0`
/// needs exactly that condition to fire. So a configured `1.0` always loses
/// that race, and the counter never fires. That silently disables the counter
/// like `0.0` does, but without the documented contract of `0.0`.
///
/// This ceiling alone does **not** keep the warn threshold below the hard cap.
/// At this ceiling, `ceil(cap * fraction)` can equal `cap` for any `cap` below
/// 1000. For cap 100, `ceil(100 * 0.999) = ceil(99.9) = 100 == cap`. The
/// warning would then fire on the same decision cycle as the hard cap.
/// [`history_bloat_warn_threshold`] holds the real below-`cap` guarantee. It
/// clamps the threshold to `cap - 1` for any `fraction`. That clamp keeps the
/// signal working for every `(cap, fraction)` pair the public builder API can
/// build. This constant's `< 1.0` ceiling stays as a second, independent
/// safety margin. It is also a sound API choice on its own: a fraction of
/// exactly `1.0` is a confusing "wait for the entire cap" configuration.
pub const MAX_HISTORY_BLOAT_WARN_FRACTION: f64 = 0.999;

/// The event count at which the history-bloat warning fires (issue #704).
///
/// Returns `None` when `fraction <= 0.0`, the disabled sentinel. Otherwise
/// the threshold is `ceil(cap * fraction)`, clamped to `cap - 1`.
///
/// The ceiling rounds up, not down. For cap 10 and fraction 0.75 the product
/// is 7.5. A truncating cast warns at 7 events, which is 70% of the cap. The
/// warning must fire at or past the configured fraction, so it fires at 8.
///
/// The clamp keeps at least one event of warning room below the hard cap.
/// [`MAX_HISTORY_BLOAT_WARN_FRACTION`] limits `fraction` alone and cannot see
/// `cap`. For cap 100, `ceil(100 * 0.999)` is 100, which equals the cap. The
/// warning would then fire in the same decision as the hard cap, with no time
/// to act. Only a clamp that sees both values prevents that, for every
/// `(cap, fraction)` pair the public API can build.
#[must_use]
#[allow(
    clippy::cast_precision_loss,
    clippy::cast_possible_truncation,
    clippy::cast_sign_loss
)]
pub fn history_bloat_warn_threshold(cap: u64, fraction: f64) -> Option<u64> {
    if fraction <= 0.0 {
        return None;
    }
    let raw_threshold = (cap as f64 * fraction).ceil() as u64;
    Some(raw_threshold.min(cap.saturating_sub(1)))
}

/// Default maximum byte length for the `current_details` string (issue #473).
/// Values longer than this cap are truncated to this length on the byte boundary.
pub const DEFAULT_CURRENT_DETAILS_CAP_BYTES: usize = 1024;

/// Maximum serialized byte length of a single [`publish_progress`] chunk
/// (issue #791).
///
/// Postgres `NOTIFY` has a hard **8000-byte** payload limit. Progress chunks
/// are wrapped in a `{"seq":..,"chunk":..}` envelope
/// ([`ProgressNotifyPayload`](crate::notify::ProgressNotifyPayload)). The
/// envelope adds a small, bounded prefix (`{"seq":<=20 digits,"chunk":}`, about
/// 40 bytes). So the cap on chunk content is **below** 8000, which leaves room
/// for the envelope. A chunk whose serialized JSON exceeds this cap is
/// **replaced** with a truncation marker
/// (`{"_harvest_progress_truncated": true, "bytes": <original_len>}`). It is
/// not dropped, so the ordered `seq` slot survives. The SSE client then learns
/// that content was cut.
///
/// [`publish_progress`]: WorkflowContext::publish_progress
pub const PROGRESS_CHUNK_MAX_BYTES: usize = 7000;

/// Per-execution cap on stored durable stream chunks (issue #1974).
///
/// The store drops chunks above the cap and stores one terminal marker. The
/// context queues at most `cap + 1` commands in one cycle, so the store can
/// see the overflow.
pub const DURABLE_STREAM_MAX_CHUNKS: u32 = 10_000;

/// Serialize a progress chunk and apply [`PROGRESS_CHUNK_MAX_BYTES`].
///
/// An oversize chunk becomes a truncation marker. The chunk slot stays, and
/// the client sees that the content was cut (issues #791 and #1974).
pub(super) fn cap_progress_chunk(chunk: &impl serde::Serialize) -> HarvestResult<Value> {
    let value = serde_json::to_value(chunk).map_err(HarvestError::Serialization)?;
    let serialized_len = serde_json::to_vec(&value).map_or(usize::MAX, |v| v.len());
    if serialized_len > PROGRESS_CHUNK_MAX_BYTES {
        return Ok(serde_json::json!({
            "_harvest_progress_truncated": true,
            "bytes": serialized_len,
        }));
    }
    Ok(value)
}

/// Bits reserved for the per-cycle local index in a progress `seq` (issue #791).
///
/// A progress `seq` is `(epoch << PROGRESS_SEQ_LOCAL_BITS) | local_index`.
/// `epoch` is the loaded-history length at the start of the current decision
/// cycle. It strictly grows across cycles, so `seq` is monotonic over the whole
/// execution. `local_index` is a 0-based counter within one cycle. The low 24
/// bits hold about 16.7M chunks per cycle before `local_index` saturates.
const PROGRESS_SEQ_LOCAL_BITS: u32 = 24;

/// Mask isolating the per-cycle local-index bits of a progress `seq` (issue #791).
pub(super) const PROGRESS_SEQ_LOCAL_MASK: u64 = (1u64 << PROGRESS_SEQ_LOCAL_BITS) - 1;

/// Stride between successive epochs in a progress `seq` (`= 1 << PROGRESS_SEQ_LOCAL_BITS`).
const PROGRESS_SEQ_LOCAL_STRIDE: u64 = 1u64 << PROGRESS_SEQ_LOCAL_BITS;

/// Encode a monotonic, epoch-prefixed progress `seq` (issue #791).
///
/// `epoch` (the loaded-history length at the cycle's start) goes in the high
/// bits. `local_index` (0-based within the cycle) goes in the low
/// [`PROGRESS_SEQ_LOCAL_BITS`] bits.
///
/// `seq` is a **logical-position identity**. For a chunk to fire LIVE in a
/// later cycle, the workflow must reach a live position PAST the previous
/// frontier. That requires the loaded history (`epoch`) to grow. So a later
/// live cycle's `seq` strictly exceeds every earlier one. A reconnecting SSE
/// client detects gaps by forward jumps.
///
/// A same-position re-drive (spurious wake or rolled-back retry) loads the
/// same history and runs the same publish order. So `seq` is **deterministic
/// on a crash-retry of the same cycle**: the same `epoch` and order give the
/// same `seq`. Redelivery is then idempotent and can dedupe by `seq`.
///
/// `local_index` is clamped to [`PROGRESS_SEQ_LOCAL_MASK`], so it never spills
/// into the epoch bits. The epoch shift saturates, so a very long history
/// cannot overflow `u64`.
#[must_use]
pub(super) const fn encode_progress_seq(epoch: u64, local_index: u64) -> u64 {
    let clamped_local = if local_index > PROGRESS_SEQ_LOCAL_MASK {
        PROGRESS_SEQ_LOCAL_MASK
    } else {
        local_index
    };
    epoch.saturating_mul(PROGRESS_SEQ_LOCAL_STRIDE) | clamped_local
}

/// Replay-safe history guardrails made available to workflow code.
///
/// `PartialEq` (but not `Eq`) because
/// [`continue_as_new_deadline_fraction`](Self::continue_as_new_deadline_fraction)
/// is an `f64`.
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct WorkflowHistoryPolicy {
    continue_as_new_threshold: u64,
    event_hard_cap: Option<u64>,
    /// Hard cap on stored history bytes (issue #1804). `None` is unlimited.
    byte_hard_cap: Option<u64>,
    /// Fraction of `execution_timeout` consumed at which
    /// [`WorkflowContext::should_continue_as_new`] additionally recommends a
    /// checkpoint (issue #772). Clamped into `[0.0, 1.0]`.
    continue_as_new_deadline_fraction: f64,
    /// Fraction of [`event_hard_cap`](Self::event_hard_cap) at which the
    /// operator early-warning soft threshold fires (issue #704). Only the
    /// guarded [`Self::with_history_bloat_warn_fraction`] sets this private
    /// field. It clamps the value into `[0.0, MAX_HISTORY_BLOAT_WARN_FRACTION]`
    /// (see that constant). `0.0` disables the signal (AC4). `NAN` becomes
    /// [`DEFAULT_HISTORY_BLOAT_WARN_FRACTION`].
    history_bloat_warn_fraction: f64,
    /// Whether each decision appends a `DecisionCommitted` boundary
    /// (issue #1833). Defaults to `false`.
    decision_boundaries: bool,
}

impl Default for WorkflowHistoryPolicy {
    fn default() -> Self {
        Self {
            continue_as_new_threshold: DEFAULT_HISTORY_CONTINUE_AS_NEW_THRESHOLD,
            event_hard_cap: Some(DEFAULT_HISTORY_EVENT_HARD_CAP),
            byte_hard_cap: Some(DEFAULT_HISTORY_BYTE_HARD_CAP),
            continue_as_new_deadline_fraction: DEFAULT_CONTINUE_AS_NEW_DEADLINE_FRACTION,
            history_bloat_warn_fraction: DEFAULT_HISTORY_BLOAT_WARN_FRACTION,
            decision_boundaries: false,
        }
    }
}

impl WorkflowHistoryPolicy {
    /// Soft threshold used by [`WorkflowContext::should_continue_as_new`].
    #[must_use]
    pub const fn continue_as_new_threshold(self) -> u64 {
        self.continue_as_new_threshold
    }

    /// Hard cap that moves an execution to the DLQ when reached. Defaults to
    /// [`DEFAULT_HISTORY_EVENT_HARD_CAP`]; `None` is unlimited.
    #[must_use]
    pub const fn event_hard_cap(self) -> Option<u64> {
        self.event_hard_cap
    }

    /// Fraction of the `execution_timeout` budget at which
    /// [`WorkflowContext::should_continue_as_new`] additionally recommends a
    /// deadline-driven `continue_as_new` (issue #772). Defaults to
    /// [`DEFAULT_CONTINUE_AS_NEW_DEADLINE_FRACTION`].
    #[must_use]
    pub const fn continue_as_new_deadline_fraction(self) -> f64 {
        self.continue_as_new_deadline_fraction
    }

    /// Override the soft continue-as-new threshold.
    #[must_use]
    pub const fn with_continue_as_new_threshold(mut self, threshold: u64) -> Self {
        self.continue_as_new_threshold = threshold;
        self
    }

    /// Override the event hard cap.
    #[must_use]
    pub const fn with_event_hard_cap(mut self, cap: u64) -> Self {
        self.event_hard_cap = Some(cap);
        self
    }

    /// Remove the event hard cap (issue #1804). This also turns off the
    /// history-bloat warning, because the warning is a fraction of the cap.
    #[must_use]
    pub const fn without_event_hard_cap(mut self) -> Self {
        self.event_hard_cap = None;
        self
    }

    /// Hard cap on stored history bytes (issue #1804). Defaults to
    /// [`DEFAULT_HISTORY_BYTE_HARD_CAP`]; `None` is unlimited.
    #[must_use]
    pub const fn byte_hard_cap(self) -> Option<u64> {
        self.byte_hard_cap
    }

    /// Override the stored-history byte cap (issue #1804).
    #[must_use]
    pub const fn with_byte_hard_cap(mut self, cap: u64) -> Self {
        self.byte_hard_cap = Some(cap);
        self
    }

    /// Remove the stored-history byte cap (issue #1804).
    #[must_use]
    pub const fn without_byte_hard_cap(mut self) -> Self {
        self.byte_hard_cap = None;
        self
    }

    /// Override the deadline fraction (issue #772). The value is **clamped**
    /// into `[0.0, 1.0]`. A fraction outside that range has no meaning. A value
    /// ≤ 0 recommends a checkpoint at once, and ≥ 1 never recommends one
    /// before the hard timeout.
    #[must_use]
    pub const fn with_continue_as_new_deadline_fraction(mut self, fraction: f64) -> Self {
        self.continue_as_new_deadline_fraction = fraction.clamp(0.0, 1.0);
        self
    }

    /// Fraction of [`event_hard_cap`](Self::event_hard_cap) at which the
    /// operator early-warning soft threshold fires (issue #704). Defaults to
    /// [`DEFAULT_HISTORY_BLOAT_WARN_FRACTION`].
    #[must_use]
    pub const fn history_bloat_warn_fraction(self) -> f64 {
        self.history_bloat_warn_fraction
    }

    /// Whether each decision appends a
    /// [`DecisionCommitted`](crate::event::WorkflowEvent::DecisionCommitted)
    /// boundary (issue #1833). Defaults to `false`.
    #[must_use]
    pub const fn decision_boundaries(self) -> bool {
        self.decision_boundaries
    }

    /// Turn decision boundaries on or off (issue #1833).
    ///
    /// A process older than this release cannot decode a boundary. An old
    /// worker fails the execution that holds one. So boundaries are off by
    /// default, as the rolling-deploy contract requires. Turn them on when
    /// no older process runs.
    #[must_use]
    pub const fn with_decision_boundaries(mut self, enabled: bool) -> Self {
        self.decision_boundaries = enabled;
        self
    }

    /// The events that a decision reserves for its boundary: 1 when the
    /// decision `appends` events and boundaries are on, else 0 (issue #1833).
    ///
    /// The history-size gauge of a terminal decision adds this value. A
    /// terminal decision always writes its boundary when boundaries are on.
    /// The Postgres worker and the `SQLite` runtime share this rule.
    #[must_use]
    pub const fn decision_boundary_reserve(self, appends: bool) -> u64 {
        if appends && self.decision_boundaries {
            1
        } else {
            0
        }
    }

    /// The event count at which the history-bloat warning fires (issue
    /// #1804). `None` when the event cap is unlimited or the fraction is
    /// `0.0`. See [`history_bloat_warn_threshold`].
    #[must_use]
    pub fn history_bloat_warn_threshold(self) -> Option<u64> {
        self.event_hard_cap
            .and_then(|cap| history_bloat_warn_threshold(cap, self.history_bloat_warn_fraction))
    }

    /// Override the history-bloat soft-warning fraction (issue #704). The
    /// value is **clamped** into `[0.0, MAX_HISTORY_BLOAT_WARN_FRACTION]`
    /// (strictly below `1.0`; that constant's doc comment says why).
    /// `0.0` disables the signal (AC4). A naive threshold of `cap * 0.0 == 0`
    /// would instead fire on the first recorded event, which is never the
    /// intent.
    ///
    /// `f64::NAN` becomes [`DEFAULT_HISTORY_BLOAT_WARN_FRACTION`] (PR #1139).
    /// `f64::clamp` leaves `NAN` as it is, because both of its comparisons
    /// against `NAN` are `false`. A stored `NAN` makes every later
    /// `cap as f64 * NAN` compute `NAN`, which casts to `0`. That trips the
    /// soft threshold on the first suspended cycle of *every* execution, for
    /// any history size. The documented default is a safer fallback than
    /// `0.0` for a corrupt config value. The signal then acts as if
    /// unconfigured, and it does not silently go dark.
    #[must_use]
    pub const fn with_history_bloat_warn_fraction(mut self, fraction: f64) -> Self {
        self.history_bloat_warn_fraction = if fraction.is_nan() {
            DEFAULT_HISTORY_BLOAT_WARN_FRACTION
        } else {
            fraction.clamp(0.0, MAX_HISTORY_BLOAT_WARN_FRACTION)
        };
        self
    }
}
