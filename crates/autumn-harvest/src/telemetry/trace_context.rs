//! The W3C trace context carrier and the propagator hook.

use serde::Deserialize;
use serde::Serialize;
use std::any::Any;

/// W3C Trace Context carrier serialised alongside queued tasks.
///
/// The fields mirror the two HTTP headers defined by the
/// [W3C Trace Context specification](https://www.w3.org/TR/trace-context/):
/// `traceparent` (required to join a trace) and `tracestate` (optional
/// vendor-specific extensions). Storing them as JSONB keeps the schema
/// flexible if the spec gains additional headers.
///
/// The two extra fields (`is_replay`, `link_traceparent`) implement the replay
/// semantics of `docs/adr/0001-otel-trace-contract.md`. Replay spans must NOT
/// inherit the original trace as a parent, because it may have long expired.
/// They SHOULD carry the original `traceparent` as an OpenTelemetry span
/// *link*. Operators can then navigate from a replay span to the original
/// trace in their APM tool.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct TraceContextCarrier {
    /// The W3C `traceparent` header for the *parent* span.
    ///
    /// During replay this field is `None` — the replay span roots itself and
    /// links to [`link_traceparent`] instead.
    ///
    /// [`link_traceparent`]: TraceContextCarrier::link_traceparent
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub traceparent: Option<String>,

    /// The optional W3C `tracestate` header.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub tracestate: Option<String>,

    /// When `true`, the worker must emit the span with attribute
    /// `harvest.replay = true` and must NOT restore `traceparent` as the
    /// parent context. Instead, it should create a new root span and attach a
    /// span *link* pointing at [`TraceContextCarrier::link_traceparent`].
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub is_replay: bool,

    /// The original `traceparent` preserved for use as a span *link*.
    ///
    /// Only populated when `is_replay == true`. Enables APM navigation from a
    /// replay-emitted span back to the original (possibly expired) trace root.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub link_traceparent: Option<String>,
}

impl TraceContextCarrier {
    /// Build a carrier from a raw `traceparent` header value.
    #[must_use]
    pub fn from_traceparent(traceparent: impl Into<String>) -> Self {
        Self {
            traceparent: Some(traceparent.into()),
            tracestate: None,
            is_replay: false,
            link_traceparent: None,
        }
    }

    /// Convert this carrier into a replay carrier.
    ///
    /// Per the OpenTelemetry trace contract ADR (`docs/adr/0001-otel-trace-contract.md`):
    /// - `traceparent` is cleared so the replay span becomes a new root.
    /// - `link_traceparent` is set to the original `traceparent` so the worker
    ///   can attach a span *link* for APM navigation.
    /// - `is_replay` is set to `true` so workers know to emit
    ///   `harvest.replay = true` and skip parent context installation.
    #[must_use]
    pub fn into_replay_context(self) -> Self {
        Self {
            link_traceparent: self.traceparent.or(self.link_traceparent),
            traceparent: None,
            tracestate: None,
            is_replay: true,
        }
    }

    /// Returns `true` when no context fields are set (ignoring the replay flag).
    #[must_use]
    pub const fn is_empty(&self) -> bool {
        self.traceparent.is_none()
            && self.tracestate.is_none()
            && self.link_traceparent.is_none()
            && !self.is_replay
    }

    /// Serialise to a JSONB-compatible [`serde_json::Value`] suitable for
    /// writing to `harvest_task_queue.trace_context`. Returns `None` for an
    /// empty carrier so empty rows stay `NULL`.
    #[must_use]
    pub fn to_json(&self) -> Option<serde_json::Value> {
        if self.is_empty() {
            return None;
        }
        serde_json::to_value(self).ok()
    }

    /// Parse a carrier from the `trace_context` column payload.
    ///
    /// Malformed payloads yield `None` rather than erroring so a corrupt row
    /// never sinks a worker — the task is simply processed without a parent
    /// span.
    #[must_use]
    pub fn from_json(value: &serde_json::Value) -> Option<Self> {
        let carrier: Self = serde_json::from_value(value.clone()).ok()?;
        if carrier.is_empty() {
            None
        } else {
            Some(carrier)
        }
    }
}

/// Bridge between the current tracing context and the [`TraceContextCarrier`]
/// stored on tasks.
///
/// Applications implement this once against their chosen OpenTelemetry SDK
/// (for example, using `opentelemetry::global::get_text_map_propagator`). The
/// harvest runtime calls [`capture`](Self::capture) at enqueue time to snapshot
/// the active span. It calls [`install`](Self::install) when a task is claimed.
/// The handler span of the worker then becomes a child of the original
/// producer trace.
///
/// Implementations must be cheap enough to call on every enqueue and dispatch.
pub trait TraceContextPropagator: Send + Sync {
    /// Capture the current trace context so it can travel with a queued task.
    ///
    /// Returning [`None`] means "no context to carry"; the carrier column on
    /// the task will be left `NULL`.
    fn capture(&self) -> Option<TraceContextCarrier>;

    /// Install `carrier` as the parent context for subsequent spans on this
    /// thread / task.
    ///
    /// Returns an opaque guard that restores the prior context when dropped.
    /// Implementations that do not support scoped restoration may return a
    /// dummy guard.
    ///
    /// The guard is `'static`, so callers can hold it across `.await` points.
    /// An implementation that references propagator-owned state should clone
    /// an `Arc` into the guard, not borrow from `self`.
    fn install(&self, carrier: &TraceContextCarrier) -> Box<dyn Any + Send>;
}

/// Propagator that never captures context — the default when no telemetry is
/// configured.
#[derive(Debug, Default, Clone, Copy)]
pub struct NoOpPropagator;

impl TraceContextPropagator for NoOpPropagator {
    fn capture(&self) -> Option<TraceContextCarrier> {
        None
    }

    fn install(&self, _carrier: &TraceContextCarrier) -> Box<dyn Any + Send> {
        Box::new(())
    }
}
