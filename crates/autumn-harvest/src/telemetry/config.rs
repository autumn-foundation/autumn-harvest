//! The telemetry bundle injected into the runtime.

use super::recorder::MetricsRecorder;
use super::recorder::NoOpMetrics;
use super::trace_context::NoOpPropagator;
use super::trace_context::TraceContextCarrier;
use super::trace_context::TraceContextPropagator;
use std::any::Any;
use std::sync::Arc;

/// Bundle of telemetry dependencies injected into the harvest runtime.
///
/// Use [`TelemetryConfig::builder`] for the common case; applications that
/// need to drive telemetry manually in tests can construct the struct literal
/// directly.
#[derive(Clone)]
pub struct TelemetryConfig {
    /// Human-readable service name stamped onto emitted spans. Defaults to
    /// `"autumn-harvest"`.
    pub service_name: Arc<str>,

    /// How the runtime exchanges trace context with the application's
    /// `OTel` setup. Defaults to [`NoOpPropagator`].
    pub propagator: Arc<dyn TraceContextPropagator>,

    /// Where per-event metrics are recorded. Defaults to [`NoOpMetrics`].
    pub metrics: Arc<dyn MetricsRecorder>,
}

impl std::fmt::Debug for TelemetryConfig {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("TelemetryConfig")
            .field("service_name", &self.service_name)
            .field("propagator", &std::any::type_name_of_val(&*self.propagator))
            .field("metrics", &std::any::type_name_of_val(&*self.metrics))
            .finish()
    }
}

impl Default for TelemetryConfig {
    fn default() -> Self {
        Self {
            service_name: Arc::from("autumn-harvest"),
            propagator: Arc::new(NoOpPropagator),
            metrics: Arc::new(NoOpMetrics),
        }
    }
}

impl TelemetryConfig {
    /// Start a fluent builder pre-populated with safe no-op defaults.
    #[must_use]
    pub fn builder() -> TelemetryConfigBuilder {
        TelemetryConfigBuilder::default()
    }

    /// Capture the current trace context via the configured propagator.
    #[must_use]
    pub fn capture_trace_context(&self) -> Option<TraceContextCarrier> {
        self.propagator.capture()
    }

    /// Install `carrier` as the parent context for subsequent spans. The
    /// returned guard restores the prior context when dropped.
    #[must_use]
    pub fn install_trace_context(&self, carrier: &TraceContextCarrier) -> Box<dyn Any + Send> {
        self.propagator.install(carrier)
    }
}

/// Fluent builder for [`TelemetryConfig`].
#[derive(Default)]
pub struct TelemetryConfigBuilder {
    service_name: Option<Arc<str>>,
    propagator: Option<Arc<dyn TraceContextPropagator>>,
    metrics: Option<Arc<dyn MetricsRecorder>>,
}

impl TelemetryConfigBuilder {
    /// Override the service name stamped onto spans.
    #[must_use]
    pub fn service_name(mut self, name: impl Into<Arc<str>>) -> Self {
        self.service_name = Some(name.into());
        self
    }

    /// Register a custom [`TraceContextPropagator`].
    #[must_use]
    pub fn propagator(mut self, propagator: Arc<dyn TraceContextPropagator>) -> Self {
        self.propagator = Some(propagator);
        self
    }

    /// Register a custom [`MetricsRecorder`].
    #[must_use]
    pub fn metrics(mut self, metrics: Arc<dyn MetricsRecorder>) -> Self {
        self.metrics = Some(metrics);
        self
    }

    /// Finalize into a [`TelemetryConfig`], filling unset fields with the
    /// safe defaults.
    #[must_use]
    pub fn build(self) -> TelemetryConfig {
        TelemetryConfig {
            service_name: self
                .service_name
                .unwrap_or_else(|| Arc::from("autumn-harvest")),
            propagator: self.propagator.unwrap_or_else(|| Arc::new(NoOpPropagator)),
            metrics: self.metrics.unwrap_or_else(|| Arc::new(NoOpMetrics)),
        }
    }
}
