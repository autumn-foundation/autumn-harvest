//! The engine counters that agent workflow code emits (issue #3009).
//!
//! The agent crate counts the reversibility load of each run tree. It emits
//! the counts through [`AgentReversibilityMetrics`] once at the end of the
//! tree. Each label value is a `&'static str` from a closed enum, so the
//! series stay bounded (ADR-0001 section 7).

use super::recorder::MetricsRecorder;

/// A replay-safe handle for the `harvest.agent.reversibility.*` counters.
///
/// Get it from
/// [`WorkflowContext::agent_reversibility_metrics`](crate::context::WorkflowContext::agent_reversibility_metrics).
/// The handle sends nothing when the cycle replays or when telemetry is off.
/// It also drops a zero count.
///
/// The replay check is the durable one of `publish_durable_progress`. The
/// raw check of `ctx.metrics()` counts a signal that waits at the cursor as
/// replay. A busy durable agent would then lose the emit at the end of an
/// op.
pub struct AgentReversibilityMetrics<'a> {
    recorder: Option<&'a dyn MetricsRecorder>,
}

impl<'a> AgentReversibilityMetrics<'a> {
    /// Create a handle. `suppressed` drops every sample.
    pub(crate) fn new(recorder: &'a dyn MetricsRecorder, suppressed: bool) -> Self {
        Self {
            recorder: (!suppressed).then_some(recorder),
        }
    }

    /// Whether the handle sends samples. It is `false` on replay and with
    /// telemetry off.
    #[must_use]
    pub const fn is_live(&self) -> bool {
        self.recorder.is_some()
    }

    /// Add `count` calls of one cell and basis to
    /// [`METRIC_AGENT_REVERSIBILITY_CALLS`](super::METRIC_AGENT_REVERSIBILITY_CALLS).
    pub fn calls(
        &self,
        mode: &'static str,
        scope: &'static str,
        class: &'static str,
        basis: &'static str,
        count: u64,
    ) {
        if let Some(recorder) = self.recorder.filter(|_| count > 0) {
            recorder.record_agent_reversibility_calls(mode, scope, class, basis, count);
        }
    }

    /// Add `count` would-be Asks of one gate cell to
    /// [`METRIC_AGENT_REVERSIBILITY_WOULD_ASK`](super::METRIC_AGENT_REVERSIBILITY_WOULD_ASK).
    pub fn would_ask(
        &self,
        mode: &'static str,
        scope: &'static str,
        class: &'static str,
        count: u64,
    ) {
        if let Some(recorder) = self.recorder.filter(|_| count > 0) {
            recorder.record_agent_reversibility_would_ask(mode, scope, class, count);
        }
    }

    /// Add `count` would-be Denies of one gate cell to
    /// [`METRIC_AGENT_REVERSIBILITY_WOULD_DENY`](super::METRIC_AGENT_REVERSIBILITY_WOULD_DENY).
    pub fn would_deny(
        &self,
        mode: &'static str,
        scope: &'static str,
        class: &'static str,
        count: u64,
    ) {
        if let Some(recorder) = self.recorder.filter(|_| count > 0) {
            recorder.record_agent_reversibility_would_deny(mode, scope, class, count);
        }
    }

    /// Add `count` events of one `kind` to
    /// [`METRIC_AGENT_REVERSIBILITY_EVENTS`](super::METRIC_AGENT_REVERSIBILITY_EVENTS).
    pub fn event(&self, mode: &'static str, kind: &'static str, count: u64) {
        if let Some(recorder) = self.recorder.filter(|_| count > 0) {
            recorder.record_agent_reversibility_event(mode, kind, count);
        }
    }

    /// Add `count` unknown outcomes of one cause to
    /// [`METRIC_AGENT_REVERSIBILITY_UNKNOWN_OUTCOMES`](super::METRIC_AGENT_REVERSIBILITY_UNKNOWN_OUTCOMES)
    /// (issue #3028).
    pub fn unknown_outcomes(&self, mode: &'static str, reason: &'static str, count: u64) {
        if let Some(recorder) = self.recorder.filter(|_| count > 0) {
            recorder.record_agent_reversibility_unknown_outcomes(mode, reason, count);
        }
    }
}
