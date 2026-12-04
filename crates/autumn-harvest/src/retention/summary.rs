//! The summary-tier policy and the payload caps of a summary.

use std::time::Duration;

use serde::Serialize;

/// Default byte cap for an opt-in captured summary payload (issue #752).
///
/// A typed `_harvest_omitted` marker replaces a larger `result`/`error`
/// value. This keeps each summary row small (~< 1 KiB target for the common
/// case).
pub const DEFAULT_SUMMARY_PAYLOAD_CAP: usize = 4096;

/// JSON key inserted into a summary `result` when the real payload was omitted
/// (offloaded or over the byte cap) — issue #752.
///
/// Distinct from the erasure tombstone (`_harvest_erased`) and the offload
/// envelope (`_harvest_offload_envelope`) so the three are never confused.
pub const OMITTED_MARKER_KEY: &str = "_harvest_omitted";

// ── Summary (tiered) retention config (issue #752) ─────────────────────────────

/// How long summarized (demoted) execution rows are retained (issue #752).
///
/// Decoupled from the history retention horizon: a deployment may keep
/// summaries far longer than full histories, or forever.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum SummaryRetention {
    /// Retain summaries for the given duration (`completed_at`-based), then GC.
    For(Duration),
    /// Never GC summaries — keep them forever.
    Unbounded,
}

/// Tiered/summary retention policy (issue #752).
///
/// When set on [`RetentionConfig`](crate::retention::RetentionConfig), the history-retention janitor demotes each
/// hard-deleted terminal execution into a compact `harvest_execution_summaries`
/// row. The same transaction as the delete writes it. Captured
/// `result`/`error` payloads are opt-in and byte-bounded.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
pub struct SummaryPolicy {
    /// Summary retention horizon (own GC pass; `Unbounded` = keep forever).
    pub retention: SummaryRetention,
    /// Whether to capture the run's `result`/`error` payload into the summary.
    /// Defaults to `false` (identity + timing + search-attrs only).
    pub capture_payload: bool,
    /// Byte cap for a captured payload; oversized values become a typed
    /// `_harvest_omitted` marker. Defaults to [`DEFAULT_SUMMARY_PAYLOAD_CAP`].
    pub max_payload_bytes: usize,
}

impl SummaryPolicy {
    /// Retain summaries for `days` days (payload capture off by default).
    #[must_use]
    pub const fn for_days(days: u64) -> Self {
        Self {
            // `saturating_mul` guards a huge `days` value from overflowing the
            // seconds product; the validated horizon range clamps it anyway.
            retention: SummaryRetention::For(Duration::from_secs(days.saturating_mul(86_400))),
            capture_payload: false,
            max_payload_bytes: DEFAULT_SUMMARY_PAYLOAD_CAP,
        }
    }

    /// Retain summaries for the given duration (payload capture off by default).
    #[must_use]
    pub const fn for_duration(retention: Duration) -> Self {
        Self {
            retention: SummaryRetention::For(retention),
            capture_payload: false,
            max_payload_bytes: DEFAULT_SUMMARY_PAYLOAD_CAP,
        }
    }

    /// Keep summaries forever (payload capture off by default).
    #[must_use]
    pub const fn unbounded() -> Self {
        Self {
            retention: SummaryRetention::Unbounded,
            capture_payload: false,
            max_payload_bytes: DEFAULT_SUMMARY_PAYLOAD_CAP,
        }
    }

    /// Opt into capturing the run's `result`/`error` payload (byte-bounded).
    #[must_use]
    pub const fn with_payload_capture(mut self) -> Self {
        self.capture_payload = true;
        self
    }

    /// Override the captured-payload byte cap.
    #[must_use]
    pub const fn with_max_payload_bytes(mut self, max_payload_bytes: usize) -> Self {
        self.max_payload_bytes = max_payload_bytes;
        self
    }

    /// The summary GC horizon as a [`Duration`], or `None` for `Unbounded`.
    #[must_use]
    pub const fn retention_age(&self) -> Option<Duration> {
        match self.retention {
            SummaryRetention::For(age) => Some(age),
            SummaryRetention::Unbounded => None,
        }
    }

    /// Whether captured payloads are enabled for this policy.
    #[must_use]
    pub const fn capture_payload(&self) -> bool {
        self.capture_payload
    }

    /// The captured-payload byte cap.
    #[must_use]
    pub const fn max_payload_bytes(&self) -> usize {
        self.max_payload_bytes
    }
}

/// Returns the typed "omitted" marker value for a summary `result` field
/// (issue #752): `{"_harvest_omitted": true, "reason": "...", "bytes": N?}`.
///
/// Used instead of silently truncating an oversized payload or storing an
/// offload reference envelope (whose blob may be GC'd, #524).
#[must_use]
pub fn omitted_marker(reason: &str, bytes: Option<usize>) -> serde_json::Value {
    let mut obj = serde_json::Map::new();
    obj.insert(
        OMITTED_MARKER_KEY.to_string(),
        serde_json::Value::Bool(true),
    );
    obj.insert(
        "reason".to_string(),
        serde_json::Value::String(reason.to_string()),
    );
    if let Some(bytes) = bytes {
        obj.insert("bytes".to_string(), serde_json::Value::Number(bytes.into()));
    }
    serde_json::Value::Object(obj)
}

/// Compute the `result` column value for a summary from a run's `output`
/// (issue #752).
///
/// - `None` output → `None` (nothing captured).
/// - An offload reference envelope (issue #524) → `omitted_marker("offloaded")`
///   — **never** store the envelope, since its blob may be GC'd out from under
///   the summary.
/// - An `output` whose serialized bytes exceed `cap` →
///   `omitted_marker("too_large", Some(len))` (valid JSON, never a silent
///   truncation).
/// - Otherwise the value **verbatim** (codec-encoded form preserved, matching
///   the history-export Full policy — the summary is not decoded/redacted here).
///
/// The `capture_payload` opt-in is applied at the call site (a policy with
/// capture disabled passes `None`, so the column stays NULL).
#[must_use]
pub fn cap_result_payload(
    output: Option<serde_json::Value>,
    cap: usize,
) -> Option<serde_json::Value> {
    let output = output?;
    // Never store an offload reference envelope — the blob may be GC'd (#524).
    //
    // Offload detection relies on the offloader storing a ROOT envelope
    // (`extract_offload_ref` inspects the top-level value; `search_attrs` is
    // never offloadable). A future nested-envelope offload change MUST recurse
    // this check. Otherwise a summary can reference a blob that the GC of #524
    // later reclaims, which leaves a dangling summary→blob reference.
    if crate::payload_store::extract_offload_ref(&output).is_some() {
        return Some(omitted_marker("offloaded", None));
    }
    // Fail SAFE on a (near-impossible) serialize failure of a parsed JSONB
    // value. Emit an omitted marker, not an unmeasured verbatim payload, like
    // the oversized-payload path below.
    let len = match serde_json::to_vec(&output) {
        Ok(bytes) => bytes.len(),
        Err(_) => return Some(omitted_marker("too_large", None)),
    };
    if len > cap {
        return Some(omitted_marker("too_large", Some(len)));
    }
    // Common case: under cap — move the owned value into the return, no clone.
    Some(output)
}

/// Compute the `error` column value for a summary from a run's `error` text
/// (issue #752).
///
/// Oversized text becomes a typed marker string rather than a silent
/// UTF-8-boundary truncation. `None` in → `None` out. Capture opt-in is applied
/// at the call site.
#[must_use]
pub fn cap_error_text(error: Option<&str>, cap: usize) -> Option<String> {
    let error = error?;
    if error.len() > cap {
        return Some(format!("[omitted: too_large, {} bytes]", error.len()));
    }
    Some(error.to_string())
}
