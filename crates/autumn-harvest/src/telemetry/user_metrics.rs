//! Custom (user) metric names, their validation and the replay-safe
//! `UserMetrics` handle (issue #532).

use super::attributes::ATTR_EXECUTION_ID;
use super::attributes::ATTR_WORKFLOW_ID;
use super::recorder::MetricsRecorder;

/// Required prefix for all user-emitted custom metric names.
///
/// A call like `ctx.metrics().counter("orders_processed", 1, &[])` emits a
/// metric named `"harvest.user.orders_processed"`. The prefix is applied
/// automatically by [`UserMetrics`]; callers supply only the suffix.
///
/// Names already starting with `"harvest."` are rejected to prevent collision
/// with engine-internal metrics (see [`validate_user_metric`]).
pub const USER_METRIC_PREFIX: &str = "harvest.user.";

/// Maximum byte length of the user-supplied metric name suffix.
pub const MAX_USER_METRIC_NAME_LEN: usize = 200;

/// Maximum number of key-value labels allowed per custom metric call.
///
/// Matches the practical label-count limit recommended by ADR-0001 §7.
pub const MAX_USER_METRIC_LABELS: usize = 16;

/// High-cardinality label keys that are rejected by [`validate_user_metric`].
///
/// Per ADR-0001 §7, execution/activity identifiers must never appear on
/// metrics because they would create an unbounded label cardinality.
/// Both dotted and underscore-separated forms are listed to block both
/// the OpenTelemetry convention (`execution.id`) and the Prometheus convention
/// (`execution_id`) from being used as label keys.
pub const FORBIDDEN_USER_LABEL_KEYS: &[&str] = &[
    // Dotted forms (OpenTelemetry naming convention)
    "execution.id",
    "activity.id",
    "workflow.id",
    ATTR_EXECUTION_ID, // = "harvest.execution.id"
    ATTR_WORKFLOW_ID,  // = "harvest.workflow.id"
    "harvest.activity.id",
    // Prometheus underscore forms
    "execution_id",
    "activity_id",
    "workflow_id",
    // Non-namespaced high-cardinality keys
    "idempotency_key",
    "run_id",
];

/// Validation error returned by [`validate_user_metric`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum UserMetricError {
    /// The name is empty.
    EmptyName,
    /// The name starts with `"harvest."`, which is reserved for engine metrics.
    ReservedPrefix,
    /// The name exceeds [`MAX_USER_METRIC_NAME_LEN`] bytes.
    NameTooLong,
    /// More than [`MAX_USER_METRIC_LABELS`] labels were supplied.
    TooManyLabels,
    /// A label key is empty.
    EmptyLabelKey,
    /// A label key is in the high-cardinality denylist ([`FORBIDDEN_USER_LABEL_KEYS`]).
    ForbiddenLabelKey(String),
}

impl std::fmt::Display for UserMetricError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::EmptyName => write!(f, "custom metric name must not be empty"),
            Self::ReservedPrefix => write!(
                f,
                "custom metric name must not start with \"harvest.\"; \
                 that prefix is reserved for engine metrics"
            ),
            Self::NameTooLong => write!(
                f,
                "custom metric name exceeds {MAX_USER_METRIC_NAME_LEN} bytes"
            ),
            Self::TooManyLabels => write!(
                f,
                "custom metric has more than {MAX_USER_METRIC_LABELS} labels"
            ),
            Self::EmptyLabelKey => write!(f, "custom metric label key must not be empty"),
            Self::ForbiddenLabelKey(key) => write!(
                f,
                "label key \"{key}\" is forbidden on custom metrics (ADR-0001 §7 \
                 cardinality rule); use a low-cardinality label instead"
            ),
        }
    }
}

impl std::error::Error for UserMetricError {}

/// Validate a user-supplied custom metric name and label set.
///
/// Called automatically by [`UserMetrics`]; you only need to call this
/// directly when building a custom [`MetricsRecorder`] that pre-validates
/// names at registration time.
///
/// # Errors
///
/// Returns `Err(UserMetricError::*)` for any of the following:
/// - empty or over-long name suffix
/// - name starting with `"harvest."` (reserved engine prefix)
/// - more than [`MAX_USER_METRIC_LABELS`] labels
/// - empty or forbidden label key
pub fn validate_user_metric(name: &str, labels: &[(&str, &str)]) -> Result<(), UserMetricError> {
    if name.is_empty() {
        return Err(UserMetricError::EmptyName);
    }
    if name.starts_with("harvest.") {
        return Err(UserMetricError::ReservedPrefix);
    }
    if name.len() > MAX_USER_METRIC_NAME_LEN {
        return Err(UserMetricError::NameTooLong);
    }
    if labels.len() > MAX_USER_METRIC_LABELS {
        return Err(UserMetricError::TooManyLabels);
    }
    for (key, _) in labels {
        if key.is_empty() {
            return Err(UserMetricError::EmptyLabelKey);
        }
        if FORBIDDEN_USER_LABEL_KEYS.contains(key) {
            return Err(UserMetricError::ForbiddenLabelKey((*key).to_string()));
        }
    }
    Ok(())
}

/// Replay-safe custom-metrics handle exposed by `ctx.metrics()`.
///
/// Obtained from [`WorkflowContext::metrics`](crate::context::WorkflowContext::metrics)
/// or [`ActivityContext::metrics`](crate::context::ActivityContext::metrics).
/// All method calls are **zero-cost no-ops** when the configured
/// [`MetricsRecorder`] is [`NoOpMetrics`](super::NoOpMetrics) or when the workflow is replaying.
///
/// ## Namespacing
///
/// The `name` argument is the **suffix** only.  A full metric name is
/// assembled as `"harvest.user.{name}"` so custom metrics are clearly
/// separated from engine metrics in your backend.
///
/// ```text
/// ctx.metrics().counter("orders_processed", 1, &[("tier", "gold")])
/// // → emits "harvest.user.orders_processed" with label tier=gold
/// ```
///
/// ## Replay safety (workflow metrics only)
///
/// When called from a `#[workflow]` body, metric emission is **suppressed
/// during deterministic replay** (`ctx.is_replaying() == true`).  A counter
/// incremented once in workflow logic therefore increments the backend exactly
/// once regardless of how many replay cycles the executor runs.
///
/// ## Activity retries
///
/// When called from a `#[activity]` body, metrics are **not** suppressed —
/// every actual invocation emits.  Each retry is a separate execution, so a
/// counter inside an activity body increments once per attempt.  Document
/// retry semantics in your metrics if downstream consumers care.
///
/// ## Label cardinality
///
/// Per ADR-0001 §7, label keys must be low-cardinality.  The following keys
/// are **always rejected** (logged as warnings, metric is dropped):
/// `execution.id`, `activity.id`, `workflow.id`, `harvest.execution.id`,
/// `harvest.activity.id`, `idempotency_key`, `run_id`.  At most
/// [`MAX_USER_METRIC_LABELS`] labels are accepted per call.
pub struct UserMetrics<'a> {
    recorder: &'a dyn MetricsRecorder,
    suppressed: bool,
}

impl<'a> UserMetrics<'a> {
    /// Create a new handle.
    ///
    /// `suppressed` should be `true` when `WorkflowContext::is_replaying()` is
    /// true; always `false` for `ActivityContext`.
    #[must_use]
    pub(crate) fn new(recorder: &'a dyn MetricsRecorder, suppressed: bool) -> Self {
        Self {
            recorder,
            suppressed,
        }
    }

    /// Emit a custom counter increment.
    ///
    /// Suppressed during workflow replay and when telemetry is disabled.
    /// Logs a `tracing::warn!` and drops the call on label-validation failure.
    pub fn counter(&self, name: &str, value: u64, labels: &[(&str, &str)]) {
        if self.suppressed || !self.recorder.is_enabled() {
            return;
        }
        if let Err(e) = validate_user_metric(name, labels) {
            tracing::warn!(metric_name = name, error = %e, "custom metric rejected");
            return;
        }
        let full_name = format!("{USER_METRIC_PREFIX}{name}");
        self.recorder.record_user_counter(&full_name, value, labels);
    }

    /// Emit a custom gauge observation.
    ///
    /// Suppressed during workflow replay and when telemetry is disabled.
    /// Logs a `tracing::warn!` and drops the call on label-validation failure.
    pub fn gauge(&self, name: &str, value: f64, labels: &[(&str, &str)]) {
        if self.suppressed || !self.recorder.is_enabled() {
            return;
        }
        if let Err(e) = validate_user_metric(name, labels) {
            tracing::warn!(metric_name = name, error = %e, "custom metric rejected");
            return;
        }
        let full_name = format!("{USER_METRIC_PREFIX}{name}");
        self.recorder.record_user_gauge(&full_name, value, labels);
    }

    /// Emit a custom histogram sample.
    ///
    /// Suppressed during workflow replay and when telemetry is disabled.
    /// Logs a `tracing::warn!` and drops the call on label-validation failure.
    pub fn histogram(&self, name: &str, value: f64, labels: &[(&str, &str)]) {
        if self.suppressed || !self.recorder.is_enabled() {
            return;
        }
        if let Err(e) = validate_user_metric(name, labels) {
            tracing::warn!(metric_name = name, error = %e, "custom metric rejected");
            return;
        }
        let full_name = format!("{USER_METRIC_PREFIX}{name}");
        self.recorder
            .record_user_histogram(&full_name, value, labels);
    }
}
