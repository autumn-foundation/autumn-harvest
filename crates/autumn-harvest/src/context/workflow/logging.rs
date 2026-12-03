//! The workflow logger accessors.

use crate::context::WorkflowContext;
use crate::context::logger::WorkflowLogger;

impl WorkflowContext {
    // ── Replay-safe logging (issue #379) ──────────────────────────────

    /// Return a replay-aware logger scoped to this workflow execution.
    ///
    /// The logger suppresses all output when [`Self::is_replaying`] is `true`.
    /// So each log statement fires at most once per workflow execution, however
    /// many replay cycles the executor performs.
    ///
    /// Every event emitted carries `workflow_id`, `execution_id`,
    /// `workflow_type`, and `replay = false` as structured fields, enabling
    /// log correlation in Loki / Elastic / OpenTelemetry backends.
    ///
    /// # Example
    ///
    /// ```rust,no_run
    /// # use autumn_harvest::context::WorkflowContext;
    /// # fn example(ctx: &WorkflowContext) {
    /// ctx.logger().info("payment started");
    /// ctx.logger().warn("retrying payment");
    /// ctx.logger().error("payment failed");
    /// # }
    /// ```
    #[must_use]
    pub const fn logger(&self) -> WorkflowLogger<'_> {
        WorkflowLogger { ctx: self }
    }

    /// Emit an INFO-level log event, suppressed during replay.
    ///
    /// Equivalent to `ctx.logger().info(message)`.
    pub fn log_info(&self, message: &str) {
        self.logger().info(message);
    }

    /// Emit a WARN-level log event, suppressed during replay.
    ///
    /// Equivalent to `ctx.logger().warn(message)`.
    pub fn log_warn(&self, message: &str) {
        self.logger().warn(message);
    }

    /// Emit an ERROR-level log event, suppressed during replay.
    ///
    /// Equivalent to `ctx.logger().error(message)`.
    pub fn log_error(&self, message: &str) {
        self.logger().error(message);
    }
}
