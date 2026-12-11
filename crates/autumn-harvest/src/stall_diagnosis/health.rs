//! The triage-level verdict of one execution.

use serde::{Deserialize, Serialize};

/// Triage-level verdict for a single execution.
///
/// See the module docs for the mapping rationale.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
#[non_exhaustive]
pub enum ExecutionHealth {
    /// Progressing, or blocked on something that clears without intervention.
    Healthy,
    /// Needs a human: nothing will move this run forward on its own.
    Stalled,
    /// Waiting on a party outside the engine (a signal, an external handoff, or
    /// an operator pause). Expected — not a page.
    BlockedExternal,
    /// The execution already reached a terminal state.
    Terminal,
    /// **Will move forward without a human, but not toward success.** Issue
    /// #1193's third case, distinct from both neighbors on purpose:
    ///
    /// - Not [`Self::Healthy`], because no dispatch of the blocking activity
    ///   runs until the condition clears. By default each one waits in
    ///   `PENDING` (issue #1809). In fail-fast mode each one fails
    ///   **non-retryably** (issue #369's `ActivityFailure::circuit_open`), and
    ///   the activity heads for a terminal `ActivityFailed`. An
    ///   operator reading `healthy` here would not know to expect that.
    ///   `NonRetryableFailure` is terminal for the *activity*, not the whole
    ///   run. The workflow keeps running. It can catch the failure, retry it
    ///   at the workflow level, or fail the run, with no operator.
    /// - Not [`Self::Stalled`], because no human action clears it faster than
    ///   the running timer. An organically-tripped circuit breaker
    ///   (`cooldown_until: Some(..)`) admits a recovery probe on its own
    ///   cooldown. An operator-forced one (`cooldown_until: None`) stays
    ///   [`Self::Stalled`] and needs `force-close`.
    ///
    /// Currently reached only by [`BlockedOn::ActivityCircuitOpen`](super::BlockedOn::ActivityCircuitOpen) in the
    /// `Open` phase with a `cooldown_until`. See [`BlockedOn::health`](super::BlockedOn::health) for the
    /// full rationale and the three-way phase split.
    Degraded,
}

impl ExecutionHealth {
    /// Stable, low-cardinality wire string.
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Healthy => "healthy",
            Self::Stalled => "stalled",
            Self::BlockedExternal => "blocked_external",
            Self::Terminal => "terminal",
            Self::Degraded => "degraded",
        }
    }
}
