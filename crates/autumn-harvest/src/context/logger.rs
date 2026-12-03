//! The replay-aware workflow logger and its policy.

use super::WorkflowContext;
use super::command::WorkflowCommand;

// ---------------------------------------------------------------------------
// WorkflowLogger  (issue #379)
// ---------------------------------------------------------------------------

/// Severity of a workflow log line (issue #379 levels; issue #790 wire form).
///
/// Deliberately exactly the three levels the [`WorkflowLogger`] entry points
/// already expose — #790 reuses them as-is and adds none.
///
/// [`as_str`](Self::as_str) is the **wire form**. The durable sink stores it in
/// `harvest_workflow_logs.level`, and the `?level=` filter of the read route
/// matches it. So it is a stability contract.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, serde::Serialize, serde::Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum WorkflowLogLevel {
    /// Informational progress.
    Info,
    /// A recoverable anomaly worth an operator's attention.
    Warn,
    /// A failure the author wants surfaced during triage.
    Error,
}

impl WorkflowLogLevel {
    /// The stored/wire representation (`"info"` / `"warn"` / `"error"`).
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Info => "info",
            Self::Warn => "warn",
            Self::Error => "error",
        }
    }

    /// Parse a wire/query-parameter level, case-insensitively.
    ///
    /// Returns `None` for an unrecognized level. A caller can then reject it
    /// explicitly with a `400`, and not silently fall back to a default that
    /// returns the wrong rows.
    #[must_use]
    pub fn from_wire(raw: &str) -> Option<Self> {
        match raw.trim().to_ascii_lowercase().as_str() {
            "info" => Some(Self::Info),
            "warn" => Some(Self::Warn),
            "error" => Some(Self::Error),
            _ => None,
        }
    }
}

/// Default per-execution durable log-line cap (issue #790).
///
/// Chosen to match the issue's own read-latency target ("≤ 1,000 lines"), so a
/// run that stays inside the documented budget is never truncated.
pub const DEFAULT_WORKFLOW_LOG_MAX_LINES: u32 = 1_000;

/// Default per-line message byte cap (issue #790).
pub const DEFAULT_WORKFLOW_LOG_MAX_MESSAGE_BYTES: usize = 4_096;

/// Opt-in durable-log-sink policy (issue #790).
///
/// Attach one with [`HarvestBuilder::workflow_log_persistence`] to persist the
/// lines a workflow emits through [`WorkflowContext::logger`] /
/// [`WorkflowContext::log_info`] & friends into the per-execution
/// `harvest_workflow_logs` table, readable via
/// `GET /api/harvest/workflows/{id}/logs`.
///
/// **The sink is off by default.** With no policy configured the logger is
/// tracing-only and pushes no command at all, so existing workflows are
/// byte-for-byte unaffected.
///
/// [`HarvestBuilder::workflow_log_persistence`]: crate::builder::HarvestBuilder::workflow_log_persistence
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct WorkflowLogPolicy {
    max_lines: u32,
    max_message_bytes: usize,
}

impl Default for WorkflowLogPolicy {
    fn default() -> Self {
        Self {
            max_lines: DEFAULT_WORKFLOW_LOG_MAX_LINES,
            max_message_bytes: DEFAULT_WORKFLOW_LOG_MAX_MESSAGE_BYTES,
        }
    }
}

impl WorkflowLogPolicy {
    /// A policy with the documented defaults (1,000 lines, 4 KiB per line).
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    /// Override the per-execution line cap.
    ///
    /// Once an execution reaches this many stored lines, further lines are
    /// **dropped (drop-newest)**. One terminal truncation marker is recorded,
    /// so the loss is visible and not silent. A cap of `0` is clamped to `1`,
    /// so the truncation marker itself always has room.
    #[must_use]
    pub const fn with_max_lines(mut self, max_lines: u32) -> Self {
        self.max_lines = if max_lines == 0 { 1 } else { max_lines };
        self
    }

    /// Override the per-line message byte cap (UTF-8-boundary truncation).
    ///
    /// A cap of `0` is clamped to `1`, like [`Self::with_max_lines`]. Without
    /// the clamp, every line is stored as an empty string. That is silent
    /// loss that still uses the per-execution budget. A caller may also write
    /// `0` and expect "unlimited". To disable the sink, omit
    /// `workflow_log_persistence`.
    #[must_use]
    pub const fn with_max_message_bytes(mut self, max_message_bytes: usize) -> Self {
        self.max_message_bytes = if max_message_bytes == 0 {
            1
        } else {
            max_message_bytes
        };
        self
    }

    /// The per-execution line cap.
    #[must_use]
    pub const fn max_lines(self) -> u32 {
        self.max_lines
    }

    /// The per-line message byte cap.
    #[must_use]
    pub const fn max_message_bytes(self) -> usize {
        self.max_message_bytes
    }
}

/// Replay-aware logger scoped to a single workflow execution.
///
/// Obtained via [`WorkflowContext::logger`]. It suppresses all `tracing`
/// events while the executor replays recorded history
/// (`is_replaying() == true`). So each `log_*` call fires at most once per
/// execution, for any number of replay cycles.
///
/// Every emitted event carries the following structured fields:
/// - `workflow_id` — the business-level workflow identifier
/// - `execution_id` — the unique run UUID
/// - `workflow_type` — the registered workflow function name
/// - `replay = false` — confirms the event was not emitted during replay
pub struct WorkflowLogger<'ctx> {
    pub(super) ctx: &'ctx WorkflowContext,
}

impl WorkflowLogger<'_> {
    /// Emit an INFO-level event. No-op when `ctx.is_replaying()` is `true`.
    pub fn info(&self, message: &str) {
        self.emit(WorkflowLogLevel::Info, message);
    }

    /// Emit a WARN-level event. No-op when `ctx.is_replaying()` is `true`.
    pub fn warn(&self, message: &str) {
        self.emit(WorkflowLogLevel::Warn, message);
    }

    /// Emit an ERROR-level event. No-op when `ctx.is_replaying()` is `true`.
    pub fn error(&self, message: &str) {
        self.emit(WorkflowLogLevel::Error, message);
    }

    /// Shared emission path for all three levels.
    ///
    /// Two independent sinks, in order:
    ///
    /// 1. **`tracing`** (issue #379) — always, and byte-for-byte as before:
    ///    same target, same four structured fields, same message rendering.
    /// 2. **The durable per-execution sink** (issue #790) — *only* when a
    ///    [`WorkflowLogPolicy`] is configured. It pushes a replay-suppressed
    ///    bookkeeping [`WorkflowCommand::RecordLog`] that the worker writes to
    ///    `harvest_workflow_logs` at persist time. With no policy, nothing is
    ///    pushed and the command stream is unchanged from pre-#790.
    ///
    /// Replay suppression covers both sinks. The early return below is the
    /// *only* emission gate. So the durable write inherits the #379 property:
    /// a line reaches `tracing` at most once per execution.
    ///
    /// The durable `seq` is claimed *before* that gate, on every call, a
    /// suppressed one included.
    /// [`log_call_ordinal`](WorkflowContext::log_call_ordinal) explains why
    /// the ordinal, not the history epoch, makes the AC2 exactly-once dedup an
    /// identity.
    fn emit(&self, level: WorkflowLogLevel, message: &str) {
        // Claim this call's ordinal FIRST, unconditionally. A replay-suppressed
        // call must still use its slot. Otherwise every later line in the cycle
        // shifts down and collides with the stored row of a different line.
        let ordinal = self
            .ctx
            .log_call_ordinal
            .fetch_add(1, std::sync::atomic::Ordering::Relaxed);

        // Lock the matcher directly, NOT through `match_history`. This read
        // then never triggers the `pump_signal_handlers` post-hook, as in
        // `publish_progress` and `info()`. `is_replaying()` locks the same way,
        // so this behaves like the guard before #790.
        if self.ctx.replay_suppresses_side_effects() {
            return;
        }

        // Sink 1: tracing (unchanged from issue #379).
        match level {
            WorkflowLogLevel::Info => tracing::info!(
                target: "autumn_harvest::context",
                workflow_id = self.ctx.workflow_id(),
                execution_id = %self.ctx.execution_id(),
                workflow_type = self.ctx.workflow_type(),
                replay = false,
                "{message}"
            ),
            WorkflowLogLevel::Warn => tracing::warn!(
                target: "autumn_harvest::context",
                workflow_id = self.ctx.workflow_id(),
                execution_id = %self.ctx.execution_id(),
                workflow_type = self.ctx.workflow_type(),
                replay = false,
                "{message}"
            ),
            WorkflowLogLevel::Error => tracing::error!(
                target: "autumn_harvest::context",
                workflow_id = self.ctx.workflow_id(),
                execution_id = %self.ctx.execution_id(),
                workflow_type = self.ctx.workflow_type(),
                replay = false,
                "{message}"
            ),
        }

        // Sink 2: the durable per-execution store (issue #790) — opt-in.
        let Some(policy) = self.ctx.log_policy else {
            return;
        };

        // Bound the in-memory queue at `max_lines + 1` (issue #790).
        // Otherwise only the database write enforces `max_lines`. A workflow
        // that logs in a large loop without suspending then retains one capped
        // `String` per call for the whole decision cycle. That can be hundreds
        // of thousands of strings, despite the advertised 1,000-line cap.
        // The check runs BEFORE the truncate below, so the allocation is
        // genuinely avoided, not merely dropped later.
        //
        // The `+ 1` is load-bearing: see `log_commands_queued`. Queuing exactly
        // `max_lines` would make the store's `admit == lines.len()` and the
        // truncation marker would never fire, turning AC4's visible overflow
        // into silent loss.
        //
        // A call over the bound queues nothing, so it does not count. The
        // counter then equals the queued `RecordLog` commands, and a scope
        // cancel that withdraws them gives back the whole budget (#1984).
        let queued = &self.ctx.log_commands_queued;
        if queued.load(std::sync::atomic::Ordering::Relaxed) > u64::from(policy.max_lines()) {
            return;
        }
        queued.fetch_add(1, std::sync::atomic::Ordering::Relaxed);

        let capped = truncate_on_char_boundary(message, policy.max_message_bytes);
        // `seq` IS the call ordinal: a deterministic identity for this logical
        // line. A re-drive (spurious wake, rolled-back cycle, pause/resume)
        // runs the body again from the top. The same line then claims the same
        // ordinal, and the durable INSERT dedups it on `(workflow_exec_id, seq)`.
        // That makes AC2 hold where replay suppression alone cannot, because a
        // re-drive is not a replay.
        self.ctx.push_command(WorkflowCommand::RecordLog {
            seq: ordinal,
            level,
            message: capped,
        });
    }
}

/// Truncate `input` to at most `max_bytes`, landing on a UTF-8 character
/// boundary (never splitting a codepoint).
///
/// Shared by the durable log sink; mirrors the inline walk in
/// [`WorkflowContext::set_current_details`] (`floor_char_boundary` is still
/// unstable, tracking rust#93743).
fn truncate_on_char_boundary(input: &str, max_bytes: usize) -> String {
    if input.len() <= max_bytes {
        return input.to_string();
    }
    let mut boundary = max_bytes;
    while boundary > 0 && !input.is_char_boundary(boundary) {
        boundary -= 1;
    }
    input[..boundary].to_string()
}
