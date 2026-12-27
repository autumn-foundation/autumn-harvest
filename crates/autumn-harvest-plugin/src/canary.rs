//! Built-in synthetic liveness canary registration (issue #796).
//!
//! Registers a throwaway workflow (one per configured probe queue) and its
//! reserved activity. It schedules the workflow on an aggressive interval. So
//! the *live* `start → dispatch → activity → durable-timer → complete`
//! execution path runs continuously. A wedged pipeline then surfaces within
//! one probe interval, before any customer workflow misses its SLA. Examples
//! are workers that poll but never complete, a stalled scheduler tick and a
//! write-blocked shard. No operator-authored workflow code is needed.
//!
//! **Distinct from the #512 replay canary.** The replay canary validates *code
//! changes* by replaying in-flight histories against new workflow code. This
//! synthetic liveness canary validates *the running pipeline* by actively
//! executing a real throwaway workflow end to end. The two share only the word
//! "canary".
//!
//! The reserved names and predicates live in the core crate
//! ([`autumn_harvest::canary`]). This plugin module owns the *registration*
//! and the opt-in [`CanaryConfig`]. Registration builds the workflow/activity
//! `Info`, the per-writable-shard schedule and the aggressive self-cleaning
//! retention.

use std::collections::{BTreeMap, BTreeSet};
use std::future::Future;
use std::pin::Pin;
use std::time::Duration;

use autumn_harvest::policy::MAX_INTERVAL_PERIOD;
use autumn_harvest::prelude::*;
use autumn_harvest::worker::DbPool;
use diesel::sql_types::{Nullable, Text, Timestamptz};
use diesel_async::{AsyncPgConnection, RunQueryDsl};
use futures::future::join_all;
use jiff::Timestamp;
use serde::Serialize;

use crate::api::HarvestApiState;
use crate::shard_fanout::{self, FanoutStatus, ShardObservation, UnavailableShard};

/// Upper bound on any derived (or user-supplied) retention age.
///
/// It stays safely below the core `RetentionConfig` validator's 10-year
/// ceiling. So a pathologically large probe interval never fails `try_build()`
/// (issue #796, AC9). Realistic canary intervals are seconds-to-minutes; this
/// clamp is purely defensive.
const MAX_DERIVED_RETENTION: Duration = Duration::from_hours(87600);

/// One hour — the floor for the aggressive self-cleaning retention window, and
/// the fallback when the derived staleness-based value would be smaller
/// (issue #796, AC9). The floor must exceed the staleness window so a
/// `GET /admin/canary` read can always see the last recorded success.
const RETENTION_FLOOR: Duration = Duration::from_hours(1);

/// Minimum wall-clock a *healthy* probe needs to reach terminal completion.
///
/// The probe runs one dispatched activity and a full `ctx.timer("probe", 1)`.
/// That whole-second durable timer arms **after** the activity completes. Two
/// workflow-task wakeups and the activity dispatch add to it. So the cost is
/// strictly greater than 1s. A `per_probe_timeout` at or below it would
/// deterministically time out a healthy pipeline. It would then report a
/// permanent `harvest.canary.failure` (issue #796, AC6). `PROBE_MIN_RUNTIME`
/// is a safe floor above that cost. `per_probe_timeout` never goes below it.
const PROBE_MIN_RUNTIME: Duration = Duration::from_secs(5);

/// Minimum probe interval (issue #796, AC6).
///
/// A valid probe needs `per_probe_timeout` in
/// `[PROBE_MIN_RUNTIME, interval - 1s]`. The upper bound makes a wedged probe
/// time out before the next tick (AC6, non-blocking). The lower bound keeps a
/// healthy probe from false-failing. That band is only
/// non-empty when `interval >= PROBE_MIN_RUNTIME + 1s`; this adds a little margin
/// above that hard minimum. Intervals below this are clamped up with a warning.
/// They do not silently produce a false-failing probe.
const MIN_CANARY_INTERVAL: Duration = Duration::from_secs(10);

/// Opt-in configuration for the built-in synthetic liveness canary (issue #796).
///
/// Passed to [`crate::plugin::HarvestPlugin::synthetic_canary`]. Absent (the
/// plugin default), the canary is entirely off and the runtime is byte-for-byte
/// identical (AC1).
#[derive(Clone, Debug)]
pub struct CanaryConfig {
    /// How often each queue's probe fires. Must be comfortably larger than the
    /// probe's own minimum runtime (`PROBE_MIN_RUNTIME`, a dispatched activity +
    /// a 1s durable timer + task wakeups). The hard minimum is
    /// [`MIN_CANARY_INTERVAL`] (intervals below it are clamped up with a
    /// warning); **30s is recommended**. See [`Self::new`].
    interval: Duration,
    /// Probe queues. Defaults to `["default"]`.
    ///
    /// Each queue gets one canary workflow and schedule. So a single wedged
    /// worker pool is distinguishable from "some queue is draining" (AC3).
    queues: Vec<String>,
    /// Per-probe execution timeout (`execution_timeout` → `deadline_at`). A
    /// wedged probe times out before the next tick, so probes never block
    /// (AC6). Always kept in `[PROBE_MIN_RUNTIME, interval - 1s]`. The lower
    /// bound keeps a healthy probe from false-failing. Defaults to ~half the
    /// interval, clamped into that band.
    per_probe_timeout: Duration,
    /// Window after which a missing success is considered stale (AC7). `None`
    /// resolves to `2 × interval` via [`Self::effective_staleness_window`].
    staleness_window: Option<Duration>,
    /// How long a completed canary run's history is retained before the
    /// janitor self-cleans it (AC9). `None` resolves via
    /// [`Self::effective_retention`] to a value that always exceeds the
    /// staleness window.
    retention: Option<Duration>,
}

impl CanaryConfig {
    /// Create a canary config firing every `interval`, probing the `"default"`
    /// queue, with a derived per-probe timeout in
    /// `[PROBE_MIN_RUNTIME, interval - 1s]`, and `None` (auto)
    /// staleness/retention.
    ///
    /// `interval` below [`MIN_CANARY_INTERVAL`] is **clamped up** with a
    /// warning. A too-small interval would derive a `per_probe_timeout` at or
    /// below the probe's own minimum runtime. That would false-fail a healthy
    /// pipeline (issue #796, AC6). **30s is recommended.**
    /// A fractional `interval` rounds up to the next whole second (issue #1967).
    /// An `interval` above [`MAX_INTERVAL_PERIOD`] is **clamped down** (with a
    /// warning), so the interval schedule validates (issue #2048).
    #[must_use]
    pub fn new(interval: Duration) -> Self {
        // An interval schedule takes whole seconds only (issue #1967). Round a
        // fraction up, so the probe keeps its timeout band.
        let interval = if interval.subsec_nanos() == 0 {
            interval
        } else {
            Duration::from_secs(interval.as_secs().saturating_add(1))
        };
        let interval = if interval < MIN_CANARY_INTERVAL {
            tracing::warn!(
                requested_secs = interval.as_secs(),
                min_secs = MIN_CANARY_INTERVAL.as_secs(),
                "synthetic liveness canary interval below the minimum; clamping up so a \
                 healthy probe cannot false-fail its per-probe timeout (issue #796)"
            );
            MIN_CANARY_INTERVAL
        } else {
            interval
        };
        let interval = if interval > MAX_INTERVAL_PERIOD {
            tracing::warn!(
                requested_secs = interval.as_secs(),
                max_secs = MAX_INTERVAL_PERIOD.as_secs(),
                "synthetic liveness canary interval above the maximum; clamping down so the \
                 interval schedule validates (issue #2048)"
            );
            MAX_INTERVAL_PERIOD
        } else {
            interval
        };
        Self {
            interval,
            queues: vec!["default".to_string()],
            per_probe_timeout: Self::derive_per_probe_timeout(interval),
            staleness_window: None,
            retention: None,
        }
    }

    /// Clamp a per-probe timeout into the valid band `[PROBE_MIN_RUNTIME,
    /// interval - 1s]`.
    ///
    /// The upper bound makes a wedged probe time out before the next tick
    /// (AC6). The lower bound keeps a healthy probe from false-failing.
    /// `interval` is always `>= MIN_CANARY_INTERVAL`
    /// (clamped in [`Self::new`]), so `interval - 1s >= PROBE_MIN_RUNTIME` and
    /// the band is never empty.
    fn clamp_per_probe_timeout(interval: Duration, timeout: Duration) -> Duration {
        let max = interval
            .saturating_sub(Duration::from_secs(1))
            .max(PROBE_MIN_RUNTIME);
        timeout.clamp(PROBE_MIN_RUNTIME, max)
    }

    /// Derive a per-probe timeout at ~half the interval, clamped into the valid
    /// `[PROBE_MIN_RUNTIME, interval - 1s]` band (AC6).
    fn derive_per_probe_timeout(interval: Duration) -> Duration {
        Self::clamp_per_probe_timeout(interval, interval / 2)
    }

    /// Replace the probe queue set (AC3).
    #[must_use]
    pub fn with_queues(mut self, queues: Vec<String>) -> Self {
        self.queues = queues;
        self
    }

    /// Add a single probe queue.
    #[must_use]
    pub fn with_queue(mut self, queue: String) -> Self {
        self.queues.push(queue);
        self
    }

    /// Override the per-probe execution timeout (AC6).
    ///
    /// Clamped into `[PROBE_MIN_RUNTIME, interval - 1s]`, with a warning when
    /// out of range. A value `< PROBE_MIN_RUNTIME` (e.g. `0`) would false-fail
    /// a healthy probe. A value at or above the interval would let a wedged
    /// probe block the next tick (AC6).
    #[must_use]
    pub fn with_per_probe_timeout(mut self, timeout: Duration) -> Self {
        let clamped = Self::clamp_per_probe_timeout(self.interval, timeout);
        if clamped != timeout {
            tracing::warn!(
                requested_secs = timeout.as_secs(),
                clamped_secs = clamped.as_secs(),
                interval_secs = self.interval.as_secs(),
                "synthetic liveness canary per-probe timeout out of range; clamped into \
                 [probe-min-runtime, interval - 1s] (issue #796)"
            );
        }
        self.per_probe_timeout = clamped;
        self
    }

    /// Override the staleness window (AC7). Default: `2 × interval`.
    #[must_use]
    pub const fn with_staleness_window(mut self, window: Duration) -> Self {
        self.staleness_window = Some(window);
        self
    }

    /// Override the canary-history retention window (AC9). Clamped to a sane
    /// range at read time so it can never fail `try_build()`.
    #[must_use]
    pub const fn with_retention(mut self, retention: Duration) -> Self {
        self.retention = Some(retention);
        self
    }

    /// The configured probe interval.
    #[must_use]
    pub const fn interval(&self) -> Duration {
        self.interval
    }

    /// The configured probe queues.
    #[must_use]
    pub fn queues(&self) -> &[String] {
        &self.queues
    }

    /// The configured per-probe execution timeout.
    #[must_use]
    pub const fn per_probe_timeout(&self) -> Duration {
        self.per_probe_timeout
    }

    /// The effective staleness window: the override if set, else `2 × interval`
    /// (AC7).
    #[must_use]
    pub fn effective_staleness_window(&self) -> Duration {
        self.staleness_window
            .unwrap_or_else(|| self.interval.saturating_mul(2))
    }

    /// The effective canary-history retention window (AC9).
    ///
    /// **Floored at `max(2 × staleness_window, 1h)` in every config path**,
    /// an explicit [`Self::with_retention`] override included. So a
    /// `GET /admin/canary` read can always still see the last recorded success.
    /// At or below the staleness window, the janitor could prune each success
    /// row before the staleness check reads it. That gives a **false-positive
    /// stale alert on a perfectly healthy pipeline**, the worst failure mode for
    /// a liveness tool. An explicit override below the floor is raised with a
    /// warning, not honoured verbatim. The result is clamped to
    /// `[1s, MAX_DERIVED_RETENTION]`. So it always stays within the core
    /// `RetentionConfig` validator's bounds and never fails `try_build()`.
    #[must_use]
    pub fn effective_retention(&self) -> Duration {
        let staleness = self.effective_staleness_window();
        // Retention MUST exceed staleness so the success row outlives the
        // freshness check that reads it (issue #796, AC9). Floor at 2× staleness
        // (or 1h, whichever is larger) in ALL paths.
        let floor = staleness.saturating_mul(2).max(RETENTION_FLOOR);
        let raw = self.retention.unwrap_or(floor);
        let floored = raw.max(floor);
        if let Some(explicit) = self.retention
            && floored != explicit
        {
            tracing::warn!(
                requested_secs = explicit.as_secs(),
                floored_secs = floored.as_secs(),
                staleness_window_secs = staleness.as_secs(),
                "synthetic liveness canary retention below the staleness-derived floor; \
                 raised so a GET /admin/canary read can always see the last recorded \
                 success (issue #796, AC9)"
            );
        }
        floored.clamp(Duration::from_secs(1), MAX_DERIVED_RETENTION)
    }
}

/// Handler for the built-in synthetic liveness canary workflow (issue #796).
///
/// Exercises the full live execution path. It dispatches one **non-local**
/// activity on the probe's target queue (the claim/dispatch/complete path).
/// It then waits on a short **durable** timer (the scheduler/timer path), then
/// completes. It matches [`autumn_harvest::WorkflowHandlerFn`] exactly. So a
/// hand-built [`WorkflowInfo`] stores it directly, with the per-queue probe
/// name as `name`. The `#[workflow]` macro cannot express that name, because
/// it derives the name from the function identifier.
fn canary_workflow_handler(
    ctx: &WorkflowContext,
    input: serde_json::Value,
) -> Pin<Box<dyn Future<Output = Result<serde_json::Value, String>> + Send + '_>> {
    Box::pin(async move {
        let queue = input
            .get("queue")
            .and_then(serde_json::Value::as_str)
            .unwrap_or("default")
            .to_string();

        // AC2: a real DISPATCHED (non-local) activity on the probe's queue.
        ctx.execute_activity_raw(
            autumn_harvest::canary::CANARY_ACTIVITY_NAME,
            serde_json::json!({}),
            &queue,
        )
        .await
        .map_err(|e| e.to_string())?;

        // AC2: a short DURABLE timer (whole-second granularity).
        ctx.timer("probe", 1).await.map_err(|e| e.to_string())?;

        Ok(serde_json::Value::Null)
    })
}

/// Handler for the built-in synthetic liveness canary activity (issue #796).
///
/// Trivial by design — its only job is to prove the dispatch path works end to
/// end. Unlike the reserved worker-session internal activities (issue #606),
/// whose handlers are never invoked, this handler is *actually executed* on
/// every probe. Matches [`autumn_harvest::ActivityHandlerFn`] exactly.
fn canary_activity_handler(
    _ctx: &ActivityContext,
    _input: serde_json::Value,
) -> Pin<Box<dyn Future<Output = Result<serde_json::Value, String>> + Send + '_>> {
    Box::pin(async move { Ok(serde_json::json!({ "ok": true })) })
}

/// Build the [`WorkflowInfo`] for a per-queue synthetic liveness canary
/// workflow (issue #796).
///
/// The name is dynamic (`{PREFIX}__{queue}`), unlike a `#[workflow]` macro
/// name. So the `Info` is hand-built, and the runtime `String` name is
/// `Box::leak`ed into the required `&'static str` field. The number of canary
/// workflows is bounded (one per configured probe queue, registered once at
/// startup), so this bounded leak mirrors the MCP tool-route precedent.
///
/// `per_probe_timeout` is stamped as `execution_timeout` (AC6) so a wedged
/// probe times out rather than blocking the next tick.
#[must_use]
pub fn canary_workflow_info(workflow_name: String, per_probe_timeout: Duration) -> WorkflowInfo {
    let name: &'static str = Box::leak(workflow_name.into_boxed_str());
    WorkflowInfo {
        mcp_hints: autumn_harvest::McpHints::DEFAULT,
        declared_activities: None,
        declared_children: None,
        name,
        module: "autumn_harvest_plugin::canary",
        handler: canary_workflow_handler,
        execution_timeout: Some(per_probe_timeout),
        // Synthetic liveness canary carries no chain-scoped cap (issue #617).
        chain_execution_timeout: None,
        sla: None,
        concurrency: None,
        debounce: None,
        batch: None,
        throttle: None,
        // The canary is a reserved, non-user-facing probe workflow -- not
        // registered via `#[workflow(quota(...))]` -- so it carries no
        // per-tenant quota (issue #946). It also is not resolved through any
        // `#[workflow(concurrency(...))]`-style tenant key. So a quota has
        // nothing to key off, even if one were desired.
        quota: None,
        max_input_bytes: None,
        owner: None,
        runbook_url: None,
        severity: None,
        description: Some("Built-in synthetic liveness canary probe (issue #796)."),
        input_schema: None,
        output_schema: None,
        error_schema: None,
        retry_policy: None,
        mcp: false,
    }
}

/// Build the [`ActivityInfo`] for the built-in synthetic liveness canary
/// activity (issue #796).
///
/// `is_local = false` is load-bearing: AC2 requires a genuinely **dispatched**
/// activity so the claim/dispatch/complete path is exercised, not an inline
/// local activity.
#[must_use]
pub fn canary_activity_info() -> ActivityInfo {
    ActivityInfo {
        name: autumn_harvest::canary::CANARY_ACTIVITY_NAME,
        module: "autumn_harvest_plugin::canary",
        default_retry_policy: None,
        default_start_to_close: Some(Duration::from_secs(10)),
        default_heartbeat_timeout: None,
        default_schedule_to_start: None,
        default_queue: None,
        max_concurrent: None,
        concurrency_key: None,
        default_schedule_to_close: None,
        is_local: false,
        max_input_bytes: None,
        max_result_bytes: None,
        rate_limit_rps: None,
        rate_limit_burst: None,
        rate_limit_key: None,
        rate_limit_key_expr: None,
        circuit_breaker: None,
        requires: None,
        handler: canary_activity_handler,
        input_schema: None,
        output_schema: None,
    }
}

/// Register the built-in synthetic liveness canary onto a [`HarvestBuilder`]
/// (issue #796).
///
/// Pure and unit-testable — it mutates and returns the builder without starting
/// a runtime. For each configured probe queue it:
///
/// - registers the reserved canary activity (once, for all queues);
/// - registers a per-queue probe workflow named `{PREFIX}__{queue}`;
/// - schedules the probe on `cfg.interval()` across **every writable shard**
///   (AC4). [`OverlapPolicy::Skip`] keeps probes from piling up (AC6). A
///   per-run `execution_timeout` times out a wedged probe (AC6).
/// - registers an aggressive self-cleaning retention override for the probe
///   workflow (AC9). An overrides-only [`RetentionConfig`] still runs the
///   janitor and resolves the override age via `effective_max_age`. So the
///   canary's own history is purged shortly after each run, even with no
///   global retention `max_age`.
///
/// **Some worker in the fleet built from this builder MUST poll the probed
/// queue.** The canary tests the liveness of that fleet. It deliberately does
/// **not** force the local worker to poll the probe queue. A probe queue that
/// only a dedicated remote fleet serves (e.g. `gpu-heavy`) must be measured on
/// *that* fleet. Auto-adding it to the local worker's queue set would make the
/// local worker claim that fleet's real customer tasks. It could then report a
/// false "healthy": the probe would prove that the *local* worker drains the
/// queue, not the intended fleet. If no worker in the fleet polls the probe
/// queue, the probe simply times out. That correctly flags "this queue has no
/// live pollers", a real liveness failure. The builder's default worker
/// already polls the `"default"` queue, so the default config needs no extra
/// wiring. Any other probe queue needs a worker configured to drain it, local
/// via [`WorkerConfig::with_queues`] or a separate process.
#[must_use]
pub fn register_canary(builder: HarvestBuilder, cfg: &CanaryConfig) -> HarvestBuilder {
    register_canary_on(builder, cfg, ProbeSchedule::PerWritableShard)
}

/// The probe schedule that a backend can store.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ProbeSchedule {
    /// One fire on each writable shard, on the probe queue. Postgres stores
    /// this shape.
    PerWritableShard,
    /// One fire on the file that stores the schedule, on the probe queue.
    /// The task market sends the decision of the probe run to a process
    /// that serves that queue. A Postgres worker of the queue claims it so.
    SingleWriter,
}

/// [`register_canary`] with the probe schedule of a backend.
///
/// The probe workflows, the activity and the retention overrides are the
/// same on each backend. Only the schedule shape differs. A SQLite file
/// stores both shapes, and each one fires once per slot on one file. Each
/// shape starts the probe run on the probe queue. The probe input names the
/// queue too, so the probe dispatches its activity there.
#[must_use]
pub fn register_canary_on(
    mut builder: HarvestBuilder,
    cfg: &CanaryConfig,
    schedule: ProbeSchedule,
) -> HarvestBuilder {
    use autumn_harvest::canary::CANARY_WORKFLOW_NAME_PREFIX;

    // Register the reserved canary activity once (shared by every queue's probe).
    builder = builder.activities(vec![canary_activity_info()]);

    let per_probe_timeout = cfg.per_probe_timeout();
    let retention_age = cfg.effective_retention();

    // Dedupe queues (a user may double-add via with_queue) while preserving
    // order, so we never register two probes for the same queue.
    let mut seen: Vec<String> = Vec::new();
    let mut wf_names: Vec<String> = Vec::new();
    for queue in cfg.queues() {
        if seen.iter().any(|q| q == queue) {
            continue;
        }
        seen.push(queue.clone());

        let wf_name = format!("{CANARY_WORKFLOW_NAME_PREFIX}__{queue}");

        builder = builder.workflows(vec![canary_workflow_info(
            wf_name.clone(),
            per_probe_timeout,
        )]);

        // Deliberately do NOT force the local worker to poll `queue`. The
        // worker in the fleet under test that drains that queue must run the
        // probe (see the fn-level doc).

        // Schedule the probe so that it never piles up (AC6), with a per-run
        // deadline (AC6). The input carries the queue so the probe workflow
        // dispatches its activity there. Each shape starts the probe run on
        // the probe queue, so a worker of that queue decides it. On Postgres
        // the schedule fires on every writable shard (AC4). A SQLite file is
        // one writable shard, so each shape fires once there.
        let mut ws = WorkflowSchedule::new(wf_name.clone(), Schedule::Interval(cfg.interval()))
            .with_overlap_policy(OverlapPolicy::Skip)
            .with_execution_timeout(per_probe_timeout)
            .with_input(serde_json::json!({ "queue": queue }))
            .with_queue_name(queue.clone());
        if schedule == ProbeSchedule::PerWritableShard {
            ws = ws.with_all_writable_shards();
        }
        builder = builder.workflow_schedule(ws);

        wf_names.push(wf_name);
    }

    // Aggressive self-cleaning retention override per canary workflow (AC9).
    let mut retention = builder.retention_config().clone();
    for wf_name in wf_names {
        retention = retention.with_workflow_override(wf_name, retention_age);
    }
    builder = builder.retention(retention);

    builder
}

// ── `GET /admin/canary` read model (issue #796) ─────────────────────────────
//
// This is the OBSERVE side of the synthetic liveness canary. Per `(queue,
// shard)`, it reconstructs the freshness of the built-in probe from the canary
// executions that the scheduler fires. It never starts a probe and never
// mutates anything. The schedule and workflow registered above do the probing.
// This endpoint only reports the last-success age. An operator or a staleness
// alert reads it. It tells "the pipeline is live" from "queue X on shard Y has
// not completed a probe in far too long".
//
// Distinct from the #512 replay canary, whose `/admin/workflows/replay-canary`
// route validates *code changes* by replaying histories. This endpoint reports
// the *running pipeline*'s liveness.

/// Cross-shard completeness of a `GET /admin/canary` snapshot.
///
/// A type alias onto the shared [`FanoutStatus`] so the
/// complete/partial/unavailable derivation rule lives in exactly one place,
/// alongside `workflow_count`'s and `schedule_runs`' reports.
pub type CanaryReportStatus = FanoutStatus;

/// Terminal states counted as a canary *failure* (a completed-but-not-succeeded
/// probe). `RUNNING`/`SUSPENDED`/`PAUSED` are in-flight and counted as neither.
const CANARY_FAILURE_STATES: &[&str] = &["FAILED", "TIMED_OUT", "CANCELLED", "TERMINATED"];

/// One raw canary execution row read from a single shard.
///
/// Deliberately minimal — only the columns the freshness merge needs. Payloads
/// are never read (a canary probe carries none of interest).
#[derive(Debug, Clone)]
pub struct CanaryRow {
    /// The probe's target queue (`harvest_workflow_executions.queue_name`).
    pub queue_name: String,
    /// Terminal or in-flight state string.
    pub state: String,
    /// When the probe run started.
    pub started_at: Timestamp,
    /// When the probe run reached a terminal state (`NULL` while in flight).
    pub completed_at: Option<Timestamp>,
}

/// Freshness of one `(queue, shard)` synthetic-liveness probe (issue #796).
#[derive(Debug, Clone, Serialize)]
pub struct CanaryProbeStatus {
    /// The probe's target queue.
    pub queue: String,
    /// The shard this probe ran on.
    pub shard: i32,
    /// `completed_at` of the most recent COMPLETED probe run.
    ///
    /// It is `None` if no probe on this `(queue, shard)` ever completed. An
    /// empty or write-blocked shard reports `None` here and `stale: true`
    /// (AC4/AC7).
    pub last_success_at: Option<Timestamp>,
    /// Seconds since [`Self::last_success_at`] as of the snapshot, or `None`
    /// when there has been no success.
    pub age_of_last_success_secs: Option<i64>,
    /// Wall-clock `completed_at - started_at` of the most recent COMPLETED probe
    /// (its round-trip latency), or `None` when there has been no success.
    pub last_roundtrip_ms: Option<i64>,
    /// Count of COMPLETED probe runs in the retained (rolling) window.
    pub success_count: i64,
    /// Count of terminal non-completed probe runs (`FAILED`/`TIMED_OUT`/
    /// `CANCELLED`/`TERMINATED`) in the retained window.
    pub failure_count: i64,
    /// `true` when the last success is older than the staleness window (or there
    /// has been no success at all) — the alertable liveness signal (AC7).
    pub stale: bool,
}

/// The full `GET /admin/canary` freshness report (issue #796).
#[derive(Debug, Clone, Serialize)]
pub struct CanaryReport {
    /// Cross-shard completeness of this snapshot.
    pub status: CanaryReportStatus,
    /// When the snapshot was assembled.
    pub as_of: Timestamp,
    /// The staleness window (seconds) each probe's freshness was judged against.
    pub staleness_window_secs: i64,
    /// Per-`(queue, shard)` probe freshness, sorted by `(queue, shard)`.
    pub probes: Vec<CanaryProbeStatus>,
    /// Shards that could not be queried, named with a reason. Never silently
    /// dropped; drives `status = partial`/`unavailable`.
    pub unavailable_shards: Vec<UnavailableShard>,
}

impl CanaryReport {
    /// An empty, complete report — used when the canary is disabled (no config
    /// mirrored onto the runtime). The endpoint still answers `200`, it just
    /// reports nothing (AC1: disabled ⇒ no probes).
    pub(crate) const fn empty(as_of: Timestamp) -> Self {
        Self {
            status: FanoutStatus::Complete,
            as_of,
            staleness_window_secs: 0,
            probes: Vec::new(),
            unavailable_shards: Vec::new(),
        }
    }
}

/// Merge per-shard canary observations into the freshness report (pure, no DB).
///
/// The probe grid is `expected` (the configured queues × the router's writable
/// shards) **unioned** with the `(queue, shard)` pairs found in the data. So a
/// queue recently removed from config still surfaces its stale leftover rows.
/// A configured `(queue, shard)` with zero rows still surfaces as a probe with
/// `last_success_at: None, stale: true` (AC4).
///
/// For a reachable shard, each probe reads that shard's rows for its queue.
/// `last_success` is the newest COMPLETED row (`last_success_at`,
/// `last_roundtrip_ms`, `age`). `success_count` counts COMPLETED rows, and
/// `failure_count` counts terminal rows that did not complete.
/// `stale` is true when there is no success or the last success is older than
/// `staleness_window`. Canary history is retention-bounded (AC9). So counting
/// all present rows *is* the rolling window.
///
/// For an unreachable shard, every expected probe on it is stale with
/// `last_success_at: None`. The shard is named in `unavailable_shards`. So a
/// write-blocked shard is never mistaken for healthy (AC7). `status` drops to
/// `partial`/`unavailable`, and the call never fails wholesale.
#[must_use]
pub fn build_canary_report(
    expected: &[(String, i32)],
    observations: &[ShardObservation<CanaryRow>],
    staleness_window: Duration,
    now: Timestamp,
) -> CanaryReport {
    let (inspected, unavailable_shards) = shard_fanout::summarize_shard_errors(observations);

    // Rows from every reachable shard (a shard with `error: None` was inspected,
    // even if it returned zero rows). A shard with an error is absent from this
    // map. So an expected probe on it falls through to `stale_probe` below.
    // This map is the authoritative "was this shard inspected" signal.
    let mut rows_by_shard: BTreeMap<i32, &Vec<CanaryRow>> = BTreeMap::new();
    for observation in observations {
        if observation.error.is_none() {
            rows_by_shard.insert(observation.shard_id, &observation.rows);
        }
    }

    // Grid = expected ∪ observed (surface stale leftovers on shards/queues that
    // are no longer configured but still have canary rows).
    let mut grid: BTreeSet<(String, i32)> = expected.iter().cloned().collect();
    for (shard, rows) in &rows_by_shard {
        for row in *rows {
            grid.insert((row.queue_name.clone(), *shard));
        }
    }

    let window_secs = i64::try_from(staleness_window.as_secs()).unwrap_or(i64::MAX);

    let mut probes: Vec<CanaryProbeStatus> = grid
        .into_iter()
        .map(|(queue, shard)| {
            // An unreachable shard, or one never inspected (e.g. a writable
            // shard with no pool wired up yet), is absent from `rows_by_shard`.
            // No data means stale.
            let Some(rows) = rows_by_shard.get(&shard) else {
                return stale_probe(queue, shard);
            };

            let mut success_count = 0i64;
            let mut failure_count = 0i64;
            let mut last_success: Option<&CanaryRow> = None;
            for row in rows.iter().filter(|r| r.queue_name == queue) {
                if row.state == "COMPLETED" {
                    success_count += 1;
                    if let Some(completed) = row.completed_at {
                        let newer = last_success
                            .and_then(|prev| prev.completed_at)
                            .is_none_or(|prev_completed| completed > prev_completed);
                        if newer {
                            last_success = Some(row);
                        }
                    }
                } else if CANARY_FAILURE_STATES.contains(&row.state.as_str()) {
                    failure_count += 1;
                }
            }

            let (last_success_at, age, latency) = match last_success
                .and_then(|r| r.completed_at.map(|completed| (completed, r.started_at)))
            {
                Some((completed, started)) => {
                    let age = shard_fanout::age_secs(now, completed);
                    let latency =
                        autumn_harvest::time::num_milliseconds(completed.duration_since(started))
                            .max(0);
                    (Some(completed), Some(age), Some(latency))
                }
                None => (None, None, None),
            };

            let stale = age.is_none_or(|a| a > window_secs);
            CanaryProbeStatus {
                queue,
                shard,
                last_success_at,
                age_of_last_success_secs: age,
                last_roundtrip_ms: latency,
                success_count,
                failure_count,
                stale,
            }
        })
        .collect();

    probes.sort_by(|a, b| a.queue.cmp(&b.queue).then_with(|| a.shard.cmp(&b.shard)));

    CanaryReport {
        status: FanoutStatus::from_counts(inspected, unavailable_shards.len()),
        as_of: now,
        staleness_window_secs: window_secs,
        probes,
        unavailable_shards,
    }
}

/// A probe with no observed success — used for an unreachable or un-inspected
/// `(queue, shard)`.
const fn stale_probe(queue: String, shard: i32) -> CanaryProbeStatus {
    CanaryProbeStatus {
        queue,
        shard,
        last_success_at: None,
        age_of_last_success_secs: None,
        last_roundtrip_ms: None,
        success_count: 0,
        failure_count: 0,
        stale: true,
    }
}

/// Per-shard canary rows read from the DB (`QueryableByName`).
#[derive(Debug, diesel::QueryableByName)]
struct CanaryRowDb {
    #[diesel(sql_type = Text)]
    queue_name: String,
    #[diesel(sql_type = Text)]
    state: String,
    #[diesel(sql_type = Timestamptz)]
    #[diesel(deserialize_as = autumn_harvest::time::sql::SqlTimestamp)]
    started_at: Timestamp,
    #[diesel(sql_type = Nullable<Timestamptz>)]
    #[diesel(deserialize_as = autumn_harvest::time::sql::NullableTimestamp)]
    completed_at: Option<Timestamp>,
}

/// Bounded upper limit on canary rows read per shard.
///
/// Canary history is aggressively retention-bounded (AC9). So a healthy shard
/// holds only a handful of recent probe runs. This cap is a defensive ceiling.
/// A mis-configured (never-cleaned) shard then never returns an unbounded row
/// set to the freshness merge. Ordered newest-first so the most recent success
/// is always within the window.
const CANARY_ROW_CAP: i64 = 500;

/// Load this shard's canary execution rows (issue #796).
///
/// Selects only rows whose `workflow_name` carries the reserved canary prefix.
///
/// The predicate is `starts_with`, which matches the fleet-count exclusion
/// seam byte-for-byte. A `LIKE` would not do: its `_` wildcards would
/// over-match the underscore-laden prefix.
async fn load_canary_rows(conn: &mut AsyncPgConnection) -> Result<Vec<CanaryRow>, String> {
    let rows: Vec<CanaryRowDb> = diesel::sql_query(autumn_harvest::canary::CANARY_ROWS_SQL)
        .bind::<diesel::sql_types::BigInt, _>(CANARY_ROW_CAP)
        .load(conn)
        .await
        .map_err(|e| e.to_string())?;

    Ok(rows
        .into_iter()
        .map(|r| CanaryRow {
            queue_name: r.queue_name,
            state: r.state,
            started_at: r.started_at,
            completed_at: r.completed_at,
        })
        .collect())
}

/// Query one shard for its canary rows (issue #796).
///
/// Returns a [`ShardObservation`] rather than propagating errors. So a single
/// unreachable shard never fails the whole fan-out. The merge folds it into
/// `unavailable_shards` and a `partial`/`unavailable` status instead.
async fn observe_canary_shard(shard_id: i32, pool: Option<DbPool>) -> ShardObservation<CanaryRow> {
    let mut conn = match shard_fanout::acquire_shard_conn(shard_id, pool).await {
        Ok(conn) => conn,
        Err(observation) => return observation,
    };
    match load_canary_rows(&mut conn).await {
        Ok(rows) => ShardObservation {
            shard_id,
            rows,
            error: None,
        },
        Err(e) => ShardObservation {
            shard_id,
            rows: Vec::new(),
            error: Some(e),
        },
    }
}

/// Build the synthetic-liveness-canary freshness report for `GET /admin/canary`
/// (issue #796).
///
/// The probe grid is the configured queues × the router's **writable** shards
/// (AC4). Every writable shard must run its own probe loop. So a write-blocked
/// shard with zero completed rows surfaces as a stale probe, not silently
/// absent. The fan-out set unions that writable-shard grid with
/// [`shard_fanout::expected_shards`] (pools + readable + default). So it still
/// inspects a shard mid-rollout, or one with stale leftover probes for a
/// de-configured queue. All shards are queried concurrently (`join_all`).
///
/// Never fails outright: an unreachable shard surfaces as `status:
/// partial`/`unavailable` with a named `unavailable_shards` entry. A disabled
/// canary (no config mirrored onto the runtime) returns an empty `complete`
/// report. The endpoint still works; it just reports nothing (AC1).
pub async fn build_canary_report_from_shards(api_state: &HarvestApiState) -> CanaryReport {
    let now = Timestamp::now();

    let Some(cfg) = api_state.canary_config() else {
        return CanaryReport::empty(now);
    };
    let staleness_window = cfg.effective_staleness_window();

    // The router's writable shards drive the AC4 grid. A single-shard (or
    // not-yet-started) router falls back to its default shard.
    let writable: Vec<i32> = api_state.runtime().ok().map_or_else(
        || vec![0],
        |runtime| {
            let router = runtime.router();
            let shards: Vec<i32> = router
                .writable_shards()
                .iter()
                .map(|s| s.as_i32())
                .collect();
            if shards.is_empty() {
                vec![router.default_shard().as_i32()]
            } else {
                shards
            }
        },
    );

    let mut expected: Vec<(String, i32)> = Vec::new();
    for queue in cfg.queues() {
        for shard in &writable {
            expected.push((queue.clone(), *shard));
        }
    }

    // Fan-out set = expected_shards (pools + readable + default) ∪ writable.
    // So every writable shard is inspected even with no pool wired up yet
    // (reported unavailable). Any leftover-probe shard is included too.
    let pools = shard_fanout::pools_by_shard(api_state);
    let mut fanout: BTreeSet<i32> = shard_fanout::expected_shards(api_state, &pools);
    fanout.extend(writable.iter().copied());

    let observations = fanout
        .iter()
        .map(|shard_id| observe_canary_shard(*shard_id, pools.get(shard_id).cloned()))
        .collect::<Vec<_>>();
    let observations = join_all(observations).await;

    build_canary_report(&expected, &observations, staleness_window, now)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn canary_workflow_info_uses_the_given_name_and_timeout() {
        let info = canary_workflow_info(
            "__harvest_canary_probe__default".to_string(),
            Duration::from_secs(15),
        );
        assert_eq!(info.name, "__harvest_canary_probe__default");
        assert!(autumn_harvest::canary::is_canary_workflow(info.name));
        assert_eq!(info.execution_timeout, Some(Duration::from_secs(15)));
        assert!(!info.mcp);
        assert!(info.concurrency.is_none());
    }

    #[test]
    fn canary_activity_info_is_dispatched_not_local() {
        let info = canary_activity_info();
        assert_eq!(info.name, autumn_harvest::canary::CANARY_ACTIVITY_NAME);
        // AC2: must be a dispatched activity, never a local (inline) one.
        assert!(!info.is_local);
        assert_eq!(info.default_start_to_close, Some(Duration::from_secs(10)));
    }

    #[test]
    fn config_defaults() {
        let cfg = CanaryConfig::new(Duration::from_secs(30));
        // AC3: default probes the "default" queue.
        assert_eq!(cfg.queues(), &["default".to_string()]);
        assert_eq!(cfg.interval(), Duration::from_secs(30));
        // AC6: per-probe timeout in [PROBE_MIN_RUNTIME, interval - 1s].
        assert_eq!(cfg.per_probe_timeout(), Duration::from_secs(15));
        assert!(cfg.per_probe_timeout() < cfg.interval());
        assert!(cfg.per_probe_timeout() >= PROBE_MIN_RUNTIME);
        // AC7: default staleness window is 2 × interval.
        assert_eq!(cfg.effective_staleness_window(), Duration::from_secs(60));
        // AC9: retention floor must EXCEED the staleness window.
        assert!(cfg.effective_retention() > cfg.effective_staleness_window());
    }

    #[test]
    fn tiny_interval_is_clamped_up_and_yields_a_healthy_per_probe_timeout() {
        // A 2s interval is below MIN_CANARY_INTERVAL, so it is clamped up. The
        // derived per-probe timeout then lands in [PROBE_MIN_RUNTIME,
        // interval - 1s]. At or below the probe's own minimum runtime, it would
        // false-fail a healthy pipeline (AC6).
        let cfg = CanaryConfig::new(Duration::from_secs(2));
        assert_eq!(cfg.interval(), MIN_CANARY_INTERVAL);
        assert!(cfg.per_probe_timeout() >= PROBE_MIN_RUNTIME);
        assert!(cfg.per_probe_timeout() < cfg.interval());
        assert!(
            cfg.per_probe_timeout()
                <= cfg
                    .interval()
                    .checked_sub(Duration::from_secs(1))
                    .expect("interval is clamped >= MIN_CANARY_INTERVAL")
        );
    }

    #[test]
    fn recommended_interval_yields_a_sensible_per_probe_timeout() {
        // 30s (the recommended interval) yields ~half the interval, well within
        // [PROBE_MIN_RUNTIME, interval - 1s] and strictly below the interval.
        let cfg = CanaryConfig::new(Duration::from_secs(30));
        assert_eq!(cfg.per_probe_timeout(), Duration::from_secs(15));
        assert!(cfg.per_probe_timeout() < Duration::from_secs(30));
        assert!(cfg.per_probe_timeout() >= PROBE_MIN_RUNTIME);
    }

    #[test]
    fn with_per_probe_timeout_clamps_out_of_range_values() {
        // Zero (would false-fail every probe) is floored to PROBE_MIN_RUNTIME.
        let cfg = CanaryConfig::new(Duration::from_secs(30)).with_per_probe_timeout(Duration::ZERO);
        assert_eq!(cfg.per_probe_timeout(), PROBE_MIN_RUNTIME);
        // A value at/above the interval (would let a wedged probe block the next
        // tick) is clamped strictly below the interval.
        let cfg = CanaryConfig::new(Duration::from_secs(30))
            .with_per_probe_timeout(Duration::from_secs(30));
        assert!(cfg.per_probe_timeout() < Duration::from_secs(30));
        assert_eq!(cfg.per_probe_timeout(), Duration::from_secs(29));
        // An in-range value is preserved verbatim.
        let cfg = CanaryConfig::new(Duration::from_secs(30))
            .with_per_probe_timeout(Duration::from_secs(12));
        assert_eq!(cfg.per_probe_timeout(), Duration::from_secs(12));
    }

    #[test]
    fn config_builders_override_defaults() {
        let cfg = CanaryConfig::new(Duration::from_secs(10))
            .with_queues(vec!["email".to_string(), "sms".to_string()])
            .with_queue("priority".to_string())
            .with_per_probe_timeout(Duration::from_secs(6))
            .with_staleness_window(Duration::from_secs(120))
            .with_retention(Duration::from_secs(7200));
        assert_eq!(cfg.queues(), &["email", "sms", "priority"]);
        // 6s is within [PROBE_MIN_RUNTIME=5s, interval-1s=9s] for interval=10s.
        assert_eq!(cfg.per_probe_timeout(), Duration::from_secs(6));
        assert_eq!(cfg.effective_staleness_window(), Duration::from_secs(120));
        assert_eq!(cfg.effective_retention(), Duration::from_secs(7200));
    }

    #[test]
    fn effective_retention_is_clamped_within_validator_bounds() {
        // A huge interval would derive a retention above the 10-year ceiling;
        // it must clamp so try_build() cannot fail (AC9).
        let cfg = CanaryConfig::new(MAX_DERIVED_RETENTION);
        assert!(cfg.effective_retention() <= MAX_DERIVED_RETENTION);
        assert!(cfg.effective_retention() >= Duration::from_secs(1));
        // An explicit zero retention is raised above the staleness window (AC9).
        let cfg = CanaryConfig::new(Duration::from_secs(30)).with_retention(Duration::ZERO);
        assert!(cfg.effective_retention() >= Duration::from_secs(1));
        assert!(cfg.effective_retention() > cfg.effective_staleness_window());
    }

    #[test]
    fn explicit_retention_below_staleness_is_floored_above_staleness() {
        // AC9: with an explicit retention below the staleness window, the
        // janitor could prune the last success before the freshness check reads
        // it. That gives a false-positive stale alert on a healthy pipeline. The
        // explicit-override path must floor it above the staleness window.
        let cfg = CanaryConfig::new(Duration::from_secs(30))
            .with_staleness_window(Duration::from_secs(3600))
            .with_retention(Duration::from_secs(60));
        assert_eq!(cfg.effective_staleness_window(), Duration::from_secs(3600));
        assert!(
            cfg.effective_retention() > cfg.effective_staleness_window(),
            "explicit retention below staleness must be floored above it, got {:?}",
            cfg.effective_retention()
        );
        // At least 2× the staleness window.
        assert!(cfg.effective_retention() >= Duration::from_secs(7200));
    }

    fn canary_schedule<'a>(
        builder: &'a HarvestBuilder,
        wf_name: &str,
    ) -> &'a autumn_harvest::WorkflowSchedule {
        builder
            .workflow_schedules()
            .iter()
            .find(|s| s.workflow_name == wf_name)
            .unwrap_or_else(|| panic!("expected a schedule for {wf_name}"))
    }

    #[test]
    fn a_fractional_canary_interval_still_builds() {
        // Issue #1967: an interval schedule takes whole seconds only.
        let cfg = CanaryConfig::new(Duration::from_millis(90_500));
        assert_eq!(cfg.interval(), Duration::from_secs(91));
        let built = register_canary(HarvestBuilder::default(), &cfg).try_build();
        assert!(built.is_ok(), "got: {:?}", built.err());
    }

    #[test]
    fn a_huge_canary_interval_still_builds() {
        // Issue #2048: an interval schedule has a longest period.
        let cfg = CanaryConfig::new(Duration::from_secs(4_000_000_000));
        assert_eq!(cfg.interval(), autumn_harvest::policy::MAX_INTERVAL_PERIOD);
        let built = register_canary(HarvestBuilder::default(), &cfg).try_build();
        assert!(built.is_ok(), "got: {:?}", built.err());
    }

    #[test]
    fn register_canary_single_queue() {
        let cfg = CanaryConfig::new(Duration::from_secs(30));
        let builder = register_canary(HarvestBuilder::default(), &cfg);

        // Exactly one canary workflow, named for the default queue.
        let canary_wfs: Vec<&str> = builder
            .workflow_infos()
            .iter()
            .map(|w| w.name)
            .filter(|n| autumn_harvest::canary::is_canary_workflow(n))
            .collect();
        assert_eq!(canary_wfs, vec!["__harvest_canary_probe__default"]);

        // The reserved activity is registered exactly once.
        let activity_count = builder
            .activity_infos()
            .iter()
            .filter(|a| a.name == autumn_harvest::canary::CANARY_ACTIVITY_NAME)
            .count();
        assert_eq!(activity_count, 1);

        // Exactly one schedule, per-writable-shard, Skip overlap, timeout,
        // queue routed.
        let canary_sched_count = builder
            .workflow_schedules()
            .iter()
            .filter(|s| autumn_harvest::canary::is_canary_workflow(&s.workflow_name))
            .count();
        assert_eq!(canary_sched_count, 1);
        let s = canary_schedule(&builder, "__harvest_canary_probe__default");
        assert!(s.all_writable_shards, "AC4: per-writable-shard coverage");
        assert!(matches!(s.overlap_policy, OverlapPolicy::Skip), "AC6");
        assert_eq!(s.execution_timeout, Some(cfg.per_probe_timeout()));
        assert_eq!(s.queue_name, "default");

        // register_canary does NOT force the local worker to poll the probe
        // queue: the fleet-under-test is responsible for draining it. The
        // builder's default worker already polls "default", and register_canary
        // leaves the worker queue set untouched.
        assert_eq!(
            builder.worker_config().queues,
            vec!["default".to_string()],
            "register_canary must not mutate the worker queue set"
        );

        // A retention override exists for the canary workflow (AC9).
        assert!(
            builder
                .retention_config()
                .workflow_overrides()
                .contains_key("__harvest_canary_probe__default")
        );
    }

    #[test]
    fn register_canary_multi_queue() {
        let cfg = CanaryConfig::new(Duration::from_secs(30))
            .with_queues(vec!["default".to_string(), "email".to_string()]);
        let builder = register_canary(HarvestBuilder::default(), &cfg);

        let mut canary_wfs: Vec<&str> = builder
            .workflow_infos()
            .iter()
            .map(|w| w.name)
            .filter(|n| autumn_harvest::canary::is_canary_workflow(n))
            .collect();
        canary_wfs.sort_unstable();
        assert_eq!(
            canary_wfs,
            vec![
                "__harvest_canary_probe__default",
                "__harvest_canary_probe__email"
            ]
        );

        // Two schedules, one per queue, each per-writable-shard.
        let canary_scheds: Vec<&autumn_harvest::WorkflowSchedule> = builder
            .workflow_schedules()
            .iter()
            .filter(|s| autumn_harvest::canary::is_canary_workflow(&s.workflow_name))
            .collect();
        assert_eq!(canary_scheds.len(), 2);
        assert!(canary_scheds.iter().all(|s| s.all_writable_shards));

        // register_canary does NOT auto-add a non-default probe queue to the
        // local worker. A probe of "email" tests whichever fleet drains "email",
        // not the local worker. The default worker set stays untouched. So
        // "email" is absent unless the operator wired a worker for it.
        assert!(
            !builder.worker_config().queues.iter().any(|q| q == "email"),
            "register_canary must not force the local worker to poll a probe queue"
        );

        let overrides = builder.retention_config().workflow_overrides();
        assert!(overrides.contains_key("__harvest_canary_probe__default"));
        assert!(overrides.contains_key("__harvest_canary_probe__email"));

        // The activity is still registered exactly once across queues.
        let activity_count = builder
            .activity_infos()
            .iter()
            .filter(|a| a.name == autumn_harvest::canary::CANARY_ACTIVITY_NAME)
            .count();
        assert_eq!(activity_count, 1);
    }

    #[test]
    fn register_canary_dedupes_repeated_queues() {
        // A user double-adding the same queue must not register two probes.
        let cfg = CanaryConfig::new(Duration::from_secs(30))
            .with_queues(vec!["default".to_string()])
            .with_queue("default".to_string());
        let builder = register_canary(HarvestBuilder::default(), &cfg);
        let canary_scheds = builder
            .workflow_schedules()
            .iter()
            .filter(|s| autumn_harvest::canary::is_canary_workflow(&s.workflow_name))
            .count();
        assert_eq!(canary_scheds, 1);
    }

    #[test]
    fn register_canary_output_passes_try_build() {
        // The registered canary must produce a buildable configuration. The
        // schedule and the retention override each name a registered workflow.
        // The retention age is within validator bounds. This confirms the AC9
        // self-clean mechanism end to end.
        let cfg = CanaryConfig::new(Duration::from_secs(30))
            .with_queues(vec!["default".to_string(), "email".to_string()]);
        let builder = register_canary(HarvestBuilder::default(), &cfg);
        let built = builder.try_build();
        assert!(
            built.is_ok(),
            "register_canary output must build: {built:?}"
        );
    }

    /// The SQLite shape keeps one fire per probe, on the probe queue. The
    /// input names the probe queue too, and the rest of the registration is
    /// the Postgres one.
    #[test]
    fn register_canary_single_writer_shape() {
        let cfg = CanaryConfig::new(Duration::from_secs(30))
            .with_queues(vec!["default".to_string(), "email".to_string()]);
        let builder =
            register_canary_on(HarvestBuilder::default(), &cfg, ProbeSchedule::SingleWriter);
        for queue in ["default", "email"] {
            let name = format!("__harvest_canary_probe__{queue}");
            let s = canary_schedule(&builder, &name);
            assert!(!s.all_writable_shards, "{name}");
            assert_eq!(s.queue_name, queue, "{name}");
            assert!(matches!(s.overlap_policy, OverlapPolicy::Skip), "{name}");
            assert_eq!(s.execution_timeout, Some(cfg.per_probe_timeout()));
            assert_eq!(s.schedule, Schedule::Interval(cfg.interval()));
            assert_eq!(s.input, serde_json::json!({ "queue": queue }));
            assert!(
                builder
                    .retention_config()
                    .workflow_overrides()
                    .contains_key(name.as_str())
            );
        }
        let activity_count = builder
            .activity_infos()
            .iter()
            .filter(|a| a.name == autumn_harvest::canary::CANARY_ACTIVITY_NAME)
            .count();
        assert_eq!(activity_count, 1);
        let built = builder.try_build();
        assert!(built.is_ok(), "got: {:?}", built.err());
    }

    /// The Postgres shape is the output of [`register_canary`].
    #[test]
    fn register_canary_per_writable_shard_shape_is_the_postgres_one() {
        let cfg = CanaryConfig::new(Duration::from_secs(30));
        let builder = register_canary_on(
            HarvestBuilder::default(),
            &cfg,
            ProbeSchedule::PerWritableShard,
        );
        let s = canary_schedule(&builder, "__harvest_canary_probe__default");
        assert!(s.all_writable_shards);
        assert_eq!(s.queue_name, "default");
    }

    /// A SQLite runtime stores each schedule of the SQLite shape. It also
    /// stores the Postgres shape, which asks for every writable shard. One
    /// file is one writable shard, so it stores one row of that schedule.
    #[cfg(feature = "sqlite")]
    #[test]
    fn the_single_writer_schedule_opens_on_a_sqlite_runtime() {
        let cfg = CanaryConfig::new(Duration::from_secs(30))
            .with_queues(vec!["default".to_string(), "email".to_string()]);
        let builder =
            register_canary_on(HarvestBuilder::default(), &cfg, ProbeSchedule::SingleWriter);
        let mut rt = autumn_harvest_sqlite::SqliteRuntime::open_in_memory().unwrap();
        for info in builder.workflow_infos() {
            rt.register_workflow(info);
        }
        for schedule in builder.workflow_schedules() {
            rt.upsert_schedule(schedule).unwrap();
        }
        let postgres = register_canary(HarvestBuilder::default(), &cfg);
        let shape = &postgres.workflow_schedules()[0];
        assert!(shape.all_writable_shards);
        rt.upsert_schedule(shape).unwrap();
        let rows = rt.list_schedules().unwrap();
        assert_eq!(rows.len(), 2, "one row for each probe");
        let row = rows
            .iter()
            .find(|row| row.workflow_name == shape.workflow_name)
            .expect("the row of the Postgres shape");
        assert_eq!(row.config.queue_name, shape.queue_name);
    }

    /// The runs that one slot of the probe schedules of `builder` starts on
    /// one SQLite file, with the stored schedule of `name`.
    #[cfg(feature = "sqlite")]
    async fn one_slot_on_a_file(
        builder: &HarvestBuilder,
        name: &str,
    ) -> (
        Vec<autumn_harvest_sqlite::ExecutionSummary>,
        autumn_harvest_sqlite::ScheduleSummary,
    ) {
        use std::sync::Arc;
        use std::sync::atomic::{AtomicI64, Ordering};

        let clock = Arc::new(AtomicI64::new(1_700_000_040_000));
        let mut rt = autumn_harvest_sqlite::SqliteRuntime::open_in_memory().unwrap();
        let now = Arc::clone(&clock);
        rt.set_clock(move || Timestamp::from_millisecond(now.load(Ordering::SeqCst)).unwrap());
        for info in builder.workflow_infos() {
            rt.register_workflow(info);
        }
        for info in builder.activity_infos() {
            rt.register_activity(info);
        }
        for schedule in builder.workflow_schedules() {
            rt.upsert_schedule(schedule).unwrap();
        }
        let find = |rt: &autumn_harvest_sqlite::SqliteRuntime| {
            rt.list_schedules()
                .unwrap()
                .into_iter()
                .find(|row| row.workflow_name == name)
                .unwrap_or_else(|| panic!("a stored schedule for {name}"))
        };
        let due = find(&rt).next_run_at.expect("a due slot");
        clock.store(due.as_millisecond(), Ordering::SeqCst);
        rt.poll_once().await.unwrap();
        let runs = rt
            .list_executions(&autumn_harvest_sqlite::ExecutionFilter::new().workflow_name(name))
            .unwrap()
            .executions;
        let stored = find(&rt);
        (runs, stored)
    }

    /// A SQLite runtime stores the Postgres shape, which asks for every
    /// writable shard. One file is one writable shard, so the schedule
    /// fires once per slot, as the SQLite shape does. Each shape stores the
    /// probe queue, and its run starts on that queue.
    #[cfg(feature = "sqlite")]
    #[tokio::test]
    async fn each_probe_shape_fires_once_on_a_sqlite_file() {
        let cfg = CanaryConfig::new(Duration::from_secs(30))
            .with_queues(vec!["default".to_string(), "email".to_string()]);
        let name = "__harvest_canary_probe__email";
        let single =
            register_canary_on(HarvestBuilder::default(), &cfg, ProbeSchedule::SingleWriter);
        let postgres = register_canary(HarvestBuilder::default(), &cfg);
        assert!(canary_schedule(&postgres, name).all_writable_shards);

        let (single_runs, single_row) = one_slot_on_a_file(&single, name).await;
        let (postgres_runs, postgres_row) = one_slot_on_a_file(&postgres, name).await;
        assert_eq!(single_runs.len(), 1, "one fire of the SQLite shape");
        assert_eq!(postgres_runs.len(), 1, "one fire of the Postgres shape");
        for row in [&single_row, &postgres_row] {
            assert_eq!(row.input, serde_json::json!({ "queue": "email" }));
            assert!(matches!(row.overlap_policy, OverlapPolicy::Skip));
        }
        assert_eq!(single_row.config.queue_name, "email");
        assert_eq!(postgres_row.config.queue_name, "email");
        for run in single_runs.iter().chain(&postgres_runs) {
            assert_eq!(run.queue_name.value().map(String::as_str), Some("email"));
        }
    }

    // ── build_canary_report (pure read-model, no DB) ─────────────────────────

    use jiff::Timestamp;

    fn at(seconds: i64) -> Timestamp {
        Timestamp::new(seconds, 0).unwrap()
    }

    fn row(queue: &str, state: &str, started: i64, completed: Option<i64>) -> CanaryRow {
        CanaryRow {
            queue_name: queue.to_string(),
            state: state.to_string(),
            started_at: at(started),
            completed_at: completed.map(at),
        }
    }

    fn obs(
        shard_id: i32,
        rows: Vec<CanaryRow>,
        error: Option<&str>,
    ) -> ShardObservation<CanaryRow> {
        ShardObservation {
            shard_id,
            rows,
            error: error.map(ToOwned::to_owned),
        }
    }

    fn probe<'a>(report: &'a CanaryReport, queue: &str, shard: i32) -> &'a CanaryProbeStatus {
        report
            .probes
            .iter()
            .find(|p| p.queue == queue && p.shard == shard)
            .unwrap_or_else(|| panic!("expected a probe for ({queue}, {shard})"))
    }

    #[test]
    fn healthy_probe_is_not_stale_with_latency_and_counts() {
        // Newest COMPLETED probe finished at t=1000 (started 999 → 1000ms
        // roundtrip); observed at t=1010 with a 60s window ⇒ fresh.
        let now = at(1010);
        let rows = vec![
            row("default", "COMPLETED", 990, Some(991)),
            row("default", "COMPLETED", 999, Some(1000)),
        ];
        let report = build_canary_report(
            &[("default".to_string(), 0)],
            &[obs(0, rows, None)],
            Duration::from_secs(60),
            now,
        );
        assert_eq!(report.status, CanaryReportStatus::Complete);
        assert_eq!(report.staleness_window_secs, 60);
        assert_eq!(report.probes.len(), 1);
        let p = probe(&report, "default", 0);
        assert!(!p.stale);
        assert_eq!(p.last_success_at, Some(at(1000)));
        assert_eq!(p.age_of_last_success_secs, Some(10));
        assert_eq!(p.last_roundtrip_ms, Some(1000));
        assert_eq!(p.success_count, 2);
        assert_eq!(p.failure_count, 0);
    }

    #[test]
    fn old_success_is_stale() {
        // Last success at t=100; observed at t=1000 with a 60s window ⇒ stale.
        let now = at(1000);
        let rows = vec![row("default", "COMPLETED", 99, Some(100))];
        let report = build_canary_report(
            &[("default".to_string(), 0)],
            &[obs(0, rows, None)],
            Duration::from_secs(60),
            now,
        );
        let p = probe(&report, "default", 0);
        assert!(p.stale);
        assert_eq!(p.age_of_last_success_secs, Some(900));
        assert_eq!(p.success_count, 1);
    }

    #[test]
    fn never_succeeded_probe_is_stale_with_no_success_and_failure_count() {
        // Only FAILED/TIMED_OUT rows ⇒ stale, no last success, failure_count > 0.
        let now = at(1000);
        let rows = vec![
            row("default", "FAILED", 10, Some(11)),
            row("default", "TIMED_OUT", 20, Some(21)),
        ];
        let report = build_canary_report(
            &[("default".to_string(), 0)],
            &[obs(0, rows, None)],
            Duration::from_secs(60),
            now,
        );
        let p = probe(&report, "default", 0);
        assert!(p.stale);
        assert!(p.last_success_at.is_none());
        assert!(p.age_of_last_success_secs.is_none());
        assert!(p.last_roundtrip_ms.is_none());
        assert_eq!(p.success_count, 0);
        assert_eq!(p.failure_count, 2);
    }

    #[test]
    fn expected_shard_with_zero_rows_is_present_and_stale() {
        // AC4: a configured (queue, shard) with NO rows at all must still appear
        // as a stale probe, not vanish. An example is a write-blocked shard that
        // never completed a probe.
        let now = at(1000);
        let report = build_canary_report(
            &[("default".to_string(), 0)],
            &[obs(0, Vec::new(), None)],
            Duration::from_secs(60),
            now,
        );
        assert_eq!(report.status, CanaryReportStatus::Complete);
        assert_eq!(report.probes.len(), 1);
        let p = probe(&report, "default", 0);
        assert!(p.stale, "AC4: empty shard probe must be stale");
        assert!(p.last_success_at.is_none());
        assert_eq!(p.success_count, 0);
        assert_eq!(p.failure_count, 0);
    }

    #[test]
    fn unreachable_shard_probes_are_stale_and_shard_is_named_partial() {
        // AC7: an unreachable shard's expected probes are stale AND the shard is
        // named in unavailable_shards AND status is partial (one shard OK).
        let now = at(1000);
        let report = build_canary_report(
            &[("default".to_string(), 0), ("default".to_string(), 1)],
            &[
                obs(0, vec![row("default", "COMPLETED", 999, Some(1000))], None),
                obs(1, Vec::new(), Some("connection refused")),
            ],
            Duration::from_secs(60),
            now,
        );
        assert_eq!(report.status, CanaryReportStatus::Partial);
        // Shard 0 is fresh, shard 1 (unreachable) is stale.
        assert!(!probe(&report, "default", 0).stale);
        let down = probe(&report, "default", 1);
        assert!(down.stale);
        assert!(down.last_success_at.is_none());
        // Shard 1 is named, never silently dropped.
        assert_eq!(report.unavailable_shards.len(), 1);
        assert_eq!(report.unavailable_shards[0].shard_id, 1);
        assert_eq!(report.unavailable_shards[0].reason, "connection refused");
    }

    #[test]
    fn all_shards_unavailable_is_unavailable_not_a_hard_failure() {
        let now = at(1000);
        let report = build_canary_report(
            &[("default".to_string(), 0)],
            &[obs(0, Vec::new(), Some("pool missing"))],
            Duration::from_secs(60),
            now,
        );
        assert_eq!(report.status, CanaryReportStatus::Unavailable);
        assert_eq!(report.probes.len(), 1);
        assert!(probe(&report, "default", 0).stale);
        assert_eq!(report.unavailable_shards.len(), 1);
    }

    #[test]
    fn mixed_queues_and_shards_grid_with_leftover_row() {
        // Grid = expected (default×{0,1}, email×{0,1}) ∪ observed. Shard 0 has a
        // fresh `default` probe plus a leftover `legacy` queue row (de-configured
        // but still present); shard 1 has a stale `email` probe. All appear.
        let now = at(1000);
        let report = build_canary_report(
            &[
                ("default".to_string(), 0),
                ("default".to_string(), 1),
                ("email".to_string(), 0),
                ("email".to_string(), 1),
            ],
            &[
                obs(
                    0,
                    vec![
                        row("default", "COMPLETED", 999, Some(1000)),
                        row("legacy", "COMPLETED", 500, Some(501)),
                    ],
                    None,
                ),
                obs(1, vec![row("email", "COMPLETED", 100, Some(101))], None),
            ],
            Duration::from_secs(60),
            now,
        );
        assert_eq!(report.status, CanaryReportStatus::Complete);
        // default/0 fresh; default/1 empty→stale; email/0 empty→stale; email/1 old→stale.
        assert!(!probe(&report, "default", 0).stale);
        assert!(probe(&report, "default", 1).stale);
        assert!(probe(&report, "email", 0).stale);
        assert!(probe(&report, "email", 1).stale);
        // The de-configured `legacy` leftover surfaces (observed ∪ expected).
        let legacy = probe(&report, "legacy", 0);
        assert!(legacy.stale, "leftover is old (age 499 > 60s window)");
        assert_eq!(legacy.success_count, 1);
        let order: Vec<(&str, i32)> = report
            .probes
            .iter()
            .map(|p| (p.queue.as_str(), p.shard))
            .collect();
        let mut sorted = order.clone();
        sorted.sort_unstable();
        assert_eq!(order, sorted);
    }

    #[test]
    fn report_status_serializes_snake_case() {
        let report = CanaryReport::empty(at(0));
        let value = serde_json::to_value(&report).unwrap();
        assert_eq!(value["status"], serde_json::json!("complete"));
        assert_eq!(
            value["probes"].as_array().unwrap().as_slice(),
            [] as [serde_json::Value; 0]
        );
        assert_eq!(value["staleness_window_secs"], serde_json::json!(0));
    }
}
