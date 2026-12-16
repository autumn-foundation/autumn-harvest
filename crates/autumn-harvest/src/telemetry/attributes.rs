//! Span attribute names of the OpenTelemetry trace contract.
//!
//! `docs/adr/0001-otel-trace-contract.md` defines each name.

/// OpenTelemetry span attribute: the logical workflow name (e.g. `"onboarding"`).
pub const ATTR_WORKFLOW_ID: &str = "harvest.workflow.id";

/// OpenTelemetry span attribute: the unique execution UUID.
pub const ATTR_EXECUTION_ID: &str = "harvest.execution.id";

/// OpenTelemetry span attribute: the shard number that owns this execution.
pub const ATTR_SHARD_ID: &str = "harvest.shard.id";

/// OpenTelemetry span attribute: the activity function name (e.g. `"send_email"`).
pub const ATTR_ACTIVITY_NAME: &str = "harvest.activity.name";

/// OpenTelemetry span attribute: the 1-based attempt number for this activity invocation.
pub const ATTR_ATTEMPT: &str = "harvest.attempt";

/// OpenTelemetry span attribute: the task queue name the work item was pulled from.
pub const ATTR_QUEUE: &str = "harvest.queue";

/// OpenTelemetry span attribute for replay-mode spans.
///
/// Set to `true` when the span is emitted during deterministic replay rather
/// than live execution. Consumers must treat such spans as reconstructed
/// history, not live causality.
pub const ATTR_REPLAY: &str = "harvest.replay";
