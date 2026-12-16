//! Bounded outcome and reason labels of sessions, webhooks, resident
//! workflows and connectors.

/// Bounded outcome classification for a worker-session acquisition attempt
/// (issue #606).
///
/// Every value maps 1:1 to a distinct `create_session` result, so the set is
/// closed by construction.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SessionAcquisitionOutcome {
    /// A worker with a free session slot claimed the acquire task before the
    /// caller's `acquisition_timeout` elapsed.
    Acquired,
    /// No worker had a free slot within `acquisition_timeout`; surfaced to
    /// the caller as `HarvestError::SessionAcquireTimeout`.
    TimedOut,
    /// The session was reclaimed as broken (host died/drained or its lease
    /// expired) before or during acquisition; surfaced as
    /// `HarvestError::SessionBroken`.
    Broken,
}

impl SessionAcquisitionOutcome {
    /// Stable lower-case outcome string used as the `outcome` metric label.
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Acquired => "acquired",
            Self::TimedOut => "timed_out",
            Self::Broken => "broken",
        }
    }
}

impl std::fmt::Display for SessionAcquisitionOutcome {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(self.as_str())
    }
}

/// Metric label: the registered `#[webhook(path = ...)]` binding path
/// (issue #344). Bounded cardinality: only registered webhook bindings ever
/// appear, fixed at `HarvestPlugin::build` time.
pub const METRIC_LABEL_PATH: &str = "path";

/// Bounded outcome classification for an inbound webhook request (issue #344).
///
/// Every value maps 1:1 to an HTTP status class that the receiver route
/// returns. So the set is closed by construction, and no user input ever
/// becomes an outcome string.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum WebhookOutcome {
    /// A fresh workflow execution (or signal) was dispatched (`202`).
    Accepted,
    /// A redelivery of an already-dispatched event was recognized and
    /// short-circuited without a duplicate dispatch (`200`, or a `409` from
    /// autumn-web's own replay-protection layer).
    IdempotentReplay,
    /// autumn-web's `SignedWebhook` extractor rejected the request
    /// (signature mismatch, stale timestamp, missing/malformed header).
    VerifyFailed,
    /// The verified body was not valid JSON, or the mapping function
    /// deserialize/reject step failed.
    ParseFailed,
    /// A `SignalsWithStart` target resolved no delivery ID to use as the
    /// signal's idempotency key.
    MissingIdempotency,
    /// Any other internal failure (e.g. the harvest runtime is not yet
    /// started, or the dispatch call itself failed).
    InternalError,
}

impl WebhookOutcome {
    /// Stable lower-case outcome string used as the `outcome` metric label
    /// and the JSON `error_code` field.
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Accepted => "accepted",
            Self::IdempotentReplay => "idempotent_replay",
            Self::VerifyFailed => "verify_failed",
            Self::ParseFailed => "parse_failed",
            Self::MissingIdempotency => "missing_idempotency",
            Self::InternalError => "internal_error",
        }
    }
}

impl std::fmt::Display for WebhookOutcome {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(self.as_str())
    }
}

/// The result of one workflow decision for the resident path (issue #2007).
///
/// It is the `outcome` label of [`METRIC_WORKFLOW_RESIDENT`](super::METRIC_WORKFLOW_RESIDENT). The set is
/// closed, so the label cardinality is bounded (ADR-0001 §7). Each value
/// other than [`Self::Hit`] names why the decision replayed history.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
#[non_exhaustive]
pub enum ResidentOutcome {
    /// The decision resumed the resident workflow.
    Hit,
    /// The worker held no resident state for the run, for example after a
    /// cache miss or on the first decision.
    Cold,
    /// The resident workflow did not resume. The delta, the context inputs
    /// or the warm cycle failed a check. See `resident::ResumeDeclined`.
    Declined,
    /// The last suspension awaited more than one command, in a shape that
    /// the resident path does not cover.
    MultiAwait,
    /// The last suspension was inside `ctx.race()`.
    Race,
    /// The last suspension held or acquired a durable mutex.
    Mutex,
    /// The workflow runs in a hot-swap module, which binds around one drive.
    HotSwap,
    /// Another context state blocked the capture, such as a park token, a
    /// push signal handler, unread history or a deferred update.
    Blocked,
    /// The last suspension had a command that the resident path does not
    /// cover, such as a child workflow or a local activity.
    Unsupported,
}

impl ResidentOutcome {
    /// Every value, in label order.
    pub const ALL: [Self; 9] = [
        Self::Hit,
        Self::Cold,
        Self::Declined,
        Self::MultiAwait,
        Self::Race,
        Self::Mutex,
        Self::HotSwap,
        Self::Blocked,
        Self::Unsupported,
    ];

    /// The stable `outcome` label value.
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Hit => "hit",
            Self::Cold => "cold",
            Self::Declined => "declined",
            Self::MultiAwait => "multi_await",
            Self::Race => "race",
            Self::Mutex => "mutex",
            Self::HotSwap => "hot_swap",
            Self::Blocked => "blocked",
            Self::Unsupported => "unsupported",
        }
    }
}

impl std::fmt::Display for ResidentOutcome {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(self.as_str())
    }
}

/// Bounded terminal outcomes for one message consumed by a broker event-source
/// connector (issue #944), used as the `outcome` label on
/// [`METRIC_CONNECTOR_DISPATCHED`](super::METRIC_CONNECTOR_DISPATCHED).
///
/// Closed set: adding a variant is an additive change, but the set must stay
/// small so the metric's cardinality is bounded by construction (ADR-0001 §7).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ConnectorOutcome {
    /// The message durably started a workflow or delivered a signal.
    Dispatched,
    /// The message was recognized as a redelivery of an already-dispatched
    /// message. Nothing new was committed. The original dispatch is durable,
    /// so the message is safe to acknowledge.
    IdempotentReplay,
    /// The target workflow carries a throttle/debounce/batch policy and the
    /// admission was durably parked (an HTTP `202`-equivalent). The start is
    /// recorded and will fire on the owning scanner's schedule, so this is a
    /// success from the connector's point of view.
    Deferred,
    /// The message was routed to a dead-letter destination (see
    /// [`METRIC_CONNECTOR_POISONED`](super::METRIC_CONNECTOR_POISONED) for the reason breakdown).
    DeadLettered,
    /// A transient harvest-side failure left the message unacknowledged for
    /// broker-native redelivery.
    Retried,
}

impl ConnectorOutcome {
    /// Stable lower-case outcome string used as the `outcome` metric label.
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Dispatched => "dispatched",
            Self::IdempotentReplay => "idempotent_replay",
            Self::Deferred => "deferred",
            Self::DeadLettered => "dead_lettered",
            Self::Retried => "retried",
        }
    }
}

impl std::fmt::Display for ConnectorOutcome {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(self.as_str())
    }
}

/// Bounded reasons a connector message was routed to a dead-letter
/// destination (issue #944), used as the `reason` label on
/// [`METRIC_CONNECTOR_POISONED`](super::METRIC_CONNECTOR_POISONED).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PoisonReason {
    /// The raw message body could not be decoded into the shape the binding's
    /// mapping function expects. Deterministic — retrying can never help, so
    /// this dead-letters on the first occurrence.
    Malformed,
    /// The mapping function ran but rejected the message, `threshold`
    /// consecutive times.
    MappingRejected,
    /// The dispatch target refused the message deterministically (a `4xx`
    /// from the start / signal-with-start path, e.g. published-schema
    /// validation). Deterministic — dead-letters on the first occurrence.
    TargetRejected,
}

impl PoisonReason {
    /// Stable lower-case reason string used as the `reason` metric label and
    /// persisted on the dead-letter record.
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Malformed => "malformed",
            Self::MappingRejected => "mapping_rejected",
            Self::TargetRejected => "target_rejected",
        }
    }
}

impl std::fmt::Display for PoisonReason {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(self.as_str())
    }
}
