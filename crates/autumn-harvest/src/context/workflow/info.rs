//! Run identity, clocks, headers and metrics of a workflow run.

use crate::context::WorkflowContext;
use crate::types::{ExecutionId, StartSource};
use jiff::Timestamp;
use std::collections::HashMap;

/// A read-only, replay-safe snapshot of a workflow run's system metadata
/// (issue #698).
///
/// Returned by [`WorkflowContext::info`]. Every field comes from
/// already-recorded state: the `WorkflowStarted` event and the execution row
/// the executor already loads. So reading it appends **no** `harvest_events`
/// and emits **no** [`WorkflowCommand`].
///
/// All fields are replay-safe: the same recorded history gives identical
/// values across workers and replay passes. They are safe to log, embed in a
/// run-scoped idempotency key, branch on, or put in an activity input.
/// [`is_replaying`](Self::is_replaying) is the **one exception**. It is the
/// replay indicator itself, so it is **not** byte-identical live-vs-replay
/// (see its field doc). Do not branch command-affecting logic on
/// `is_replaying` or put it in an activity input.
///
/// This is the workflow-side counterpart of the `execution.id` span attribute
/// (ADR-0001) and the management-API `{exec_id}` path key. The
/// [`execution_id`](Self::execution_id) here is the exact identifier an
/// operator pages on.
///
/// # Field census — replay-safety (issue #698)
///
/// Every field is classified into exactly one category, and each `(a)` field is
/// threaded through **all** replay paths (JSON/export/DB-canary/query/live). See
/// the PR body for the full per-path table.
///
/// - `execution_id` → **(a)** threaded — the constructor `exec_id` arg on every path.
/// - `workflow_id` → **(a)** threaded — added field on `HistorySnapshot` /
///   `HistoryExportDocument` (mechanism 2); applied via `with_workflow_id`.
/// - `workflow_type` → **(a)** threaded — the already-carried `workflow_name`
///   (handler key / row column, mechanism 1); applied via `with_workflow_name`.
/// - `start_time` → **(b)** by construction — extracted from the `WorkflowStarted`
///   event in `for_replay`; reproduced with no threading.
/// - `history_event_count` → **(b)** by construction — the matcher cursor position.
/// - `is_replaying` → **(c)** observability-only — the replay indicator itself
///   (carved out of the branch-safe guarantee below).
/// - `parent_execution_id` → **(a)** threaded — the row `parent_id` column.
/// - `start_source`, `continued_from` → **(a)** threaded — the row `start_source`
///   and `continued_from_exec_id` columns (issue #2082).
///
/// ```rust,ignore
/// #[workflow]
/// async fn checkout(ctx: &WorkflowContext, cart: Cart) -> Result<(), String> {
///     let info = ctx.info();
///     tracing::info!(execution_id = %info.execution_id, "starting checkout");
///     let key = format!("charge-{}", info.execution_id); // run-scoped idempotency key
///     // ...
///     Ok(())
/// }
/// ```
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub struct WorkflowExecutionInfo {
    /// The system-generated execution (run) id.
    ///
    /// The management API path (`/api/harvest/workflows/{execution_id}/...`),
    /// the DLQ, reset/pause/cancel, and the ADR-0001 `execution.id` span
    /// attribute all key on it. Round-trips through [`ExecutionId`]'s
    /// `Display`/`FromStr`.
    pub execution_id: ExecutionId,
    /// The business-level workflow identifier set at start (e.g.
    /// `"subscription-123"`). Empty when not set (bare test contexts).
    pub workflow_id: String,
    /// The logical workflow type name (the `#[workflow]` function name). Empty
    /// when not set (update/query handler contexts).
    pub workflow_type: String,
    /// The `WorkflowStarted` timestamp — the deterministic run start instant,
    /// frozen in history. **Not** the advancing virtual clock ([`now`] moves
    /// under the test harness; this does not).
    ///
    /// [`now`]: WorkflowContext::now
    pub start_time: Timestamp,
    /// The number of history events consumed up to the current point (the
    /// matcher's cursor position).
    ///
    /// It is replay-stable across workers and replay passes. It is a pure
    /// function of how far the workflow's own code has advanced through
    /// history at the call site. It is **not** the total loaded history
    /// snapshot length, which grows across workflow tasks. It is **not** fit
    /// for continue-as-new history-size decisions. Use
    /// [`WorkflowContext::should_continue_as_new`] for that.
    pub history_event_count: u64,
    /// Whether the executor is currently replaying recorded history.
    ///
    /// **Observability-only.** Unlike the other fields, it differs on purpose
    /// between two runs of one code position. It is `false` at the frontier of
    /// the initial live execution and `true` on replay. It *is* the replay
    /// indicator, so it is **not** byte-identical live-vs-replay. Do **not**
    /// branch command-affecting logic on it or put it in an activity input.
    /// Do not derive workflow commands from it in any other way. The live run
    /// and the replay then record different commands, which is
    /// non-determinism. It is still identical between two *replay* passes of
    /// the same history.
    pub is_replaying: bool,
    /// The execution id of the parent workflow that spawned this run, or `None`
    /// for a top-level run ("no parent").
    pub parent_execution_id: Option<ExecutionId>,
    /// How this run started (issue #2082). [`StartSource::Unknown`] when the
    /// source is not recorded, as for a run from before the column existed.
    /// A continue-as-new successor reports [`StartSource::ContinueAsNew`].
    pub start_source: StartSource,
    /// The run that continued as new into this one, or `None` (issue #2082).
    /// It is `Some` for a continue-as-new or cross-type continuation successor.
    /// A workflow retry of a successor reports `None`.
    pub continued_from: Option<ExecutionId>,
}

impl WorkflowContext {
    // ── Accessors ─────────────────────────────────────────────────────

    /// The task queue this workflow execution runs on.
    ///
    /// Set by the executor from `WorkflowExecuteSpanMeta.queue_name` (the
    /// counterpart of [`with_queue_name`](Self::with_queue_name)); empty for
    /// bare `new_test()` contexts that never went through the executor.
    #[must_use]
    pub fn queue_name(&self) -> &str {
        &self.queue_name
    }

    /// Deterministic "wall clock" — returns the `WorkflowStarted` timestamp
    /// so that all replays produce the same result.
    ///
    /// In the test harness with the advancing clock enabled (issue #526), each
    /// durable timer that fires from history advances this by its duration. So
    /// time-aware logic can be unit-tested without a real database.
    #[must_use]
    pub fn now(&self) -> Timestamp {
        #[cfg(any(test, feature = "testing"))]
        if let Some(ref atomic) = self.timer_clock_elapsed_secs {
            let elapsed = atomic.load(std::sync::atomic::Ordering::Relaxed);
            let delta = jiff::SignedDuration::from_secs(
                i64::try_from(elapsed)
                    .unwrap_or(i64::MAX / 1000)
                    .min(i64::MAX / 1000),
            );
            // A far timer saturates, so a "wait forever" timer never panics.
            return crate::time::checked_add_chrono_range(self.start_time, delta)
                .unwrap_or(Timestamp::MAX);
        }
        self.start_time
    }

    /// The **nominal** absolute wall-clock deadline this run must finish by, or
    /// `None` when the workflow has no `execution_timeout` (issue #772).
    ///
    /// This is the recorded `WorkflowStarted` timestamp ([`now`](Self::now) with
    /// no advancing clock) plus the effective `execution_timeout` (issue #243).
    /// It is a **replay-STABLE** value from immutable inputs only. `start_time`
    /// is fixed in `WorkflowStarted`. `execution_timeout` is a fixed row value
    /// that pause/resume (#383) does **not** change. Pause shifts the separate
    /// `deadline_at` column, never `execution_timeout`.
    ///
    /// It records no event. It returns the **same value on every replay cycle
    /// and every worker**. So author code may branch on it, embed it in an
    /// activity or child input, or depend on it in any other way. A pause or
    /// resume that shifts the live `deadline_at` of the row causes no
    /// divergence.
    ///
    /// This deadline **does not reflect pause extensions**. A paused/resumed
    /// or redriven run has its live hard deadline (`deadline_at`, which the
    /// timeout scanner enforces) pushed past `start_time + execution_timeout`.
    /// The engine's internal continue-as-new budget check
    /// ([`should_continue_as_new`](Self::should_continue_as_new)) *does* see
    /// that shift, because it reads the live effective deadline. The public
    /// accessor does not, on purpose. Author code needs a replay-stable value.
    ///
    /// `None` is returned when there is no `execution_timeout`, or when the
    /// computation would overflow the representable range.
    #[must_use]
    pub fn deadline(&self) -> Option<Timestamp> {
        self.execution_timeout
            .and_then(|budget| self.start_time.checked_add(budget).ok())
    }

    /// The **live effective** absolute wall-clock deadline the timeout scanner
    /// enforces for this run (issue #772) — internal only.
    ///
    /// Prefers the authoritative absolute `deadline_at` from the execution row
    /// ([`with_deadline`](Self::with_deadline)) when present. Pause/resume (#383)
    /// and redrive push it **forward** past `start_time + execution_timeout`.
    /// Falls back to the nominal `start_time + execution_timeout` only when no
    /// absolute deadline was passed. The replayer and test-env paths, which
    /// carry just the timeout, take that fallback.
    ///
    /// Only the internal continue-as-new budget check
    /// ([`deadline_fraction_reached`](Self::deadline_fraction_reached)) uses
    /// this. The public [`deadline`](Self::deadline) accessor never does, so
    /// author code always sees the replay-stable nominal deadline. The live
    /// read is still replay-safe, because pause and redrive only move
    /// `deadline_at` **forward**. A live `true` ends the run through
    /// `continue_as_new`, so no divergent replay follows. A later replay
    /// computes a live `false` against an equal-or-larger deadline. That is a
    /// smaller consumed fraction, so it stays `false`.
    pub(super) fn effective_deadline_live(&self) -> Option<Timestamp> {
        if let Some(deadline_at) = self.deadline_at {
            return Some(deadline_at);
        }
        self.execution_timeout
            .and_then(|budget| self.start_time.checked_add(budget).ok())
    }

    /// Time remaining until the **nominal** execution
    /// [`deadline`](Self::deadline), or `None` when the workflow has no
    /// `execution_timeout` (issue #772).
    ///
    /// Measured against the replay-stable nominal `deadline()`, so it does
    /// **not** reflect pause/resume extensions (see [`deadline`](Self::deadline)).
    /// The clock is the replay-safe recorded wall clock
    /// ([`system_now`](Self::system_now), issue #384), **never**
    /// `jiff::Timestamp::now()`. So it is deterministic across replays. A negative
    /// duration means the nominal deadline has already passed.
    ///
    /// A workflow with no deadline records **no** side-effect. The pure
    /// [`deadline`](Self::deadline) check runs first. `system_now` records a
    /// `SideEffectRecorded` event, and it runs only when a deadline exists.
    ///
    /// # Differs from the activity-side sibling
    ///
    /// [`ActivityContext::time_remaining`] returns a [`std::time::Duration`]
    /// that **saturates at zero** past its deadline. It measures against the
    /// live-enforced *attempt* deadline, not this replay-stable nominal *run*
    /// deadline. They are not interchangeable.
    ///
    /// # Panics
    ///
    /// Panics if the internal matcher or commands mutex is poisoned (via
    /// [`system_now`](Self::system_now)).
    #[must_use]
    pub fn time_until_deadline(&self) -> Option<jiff::SignedDuration> {
        // Check the pure deadline first so a no-deadline workflow never records
        // a `system_now` side-effect (AC4).
        let deadline = self.deadline()?;
        Some(deadline - self.system_now())
    }

    /// The nominal scheduled fire-time (logical slot) this run is responsible for,
    /// or `None` for manual / ad-hoc API starts and pre-#508 histories (issue #508).
    ///
    /// This is the **pre-jitter logical slot** (`scheduled_for`), NOT the
    /// `effective_fire_time` (post-jitter) and NOT the execution start wall-clock
    /// (use [`now()`](Self::now) for that). It is frozen into the `WorkflowStarted`
    /// event at start time and replays deterministically to the identical value.
    ///
    /// Use this to implement time-aware logic in scheduled / backfilled workflows
    /// without hand-plumbing dates through the static workflow input:
    ///
    /// ```rust,ignore
    /// #[workflow]
    /// async fn daily_aggregation(ctx: &WorkflowContext, _: ()) -> Result<(), String> {
    ///     let date = ctx.scheduled_time()
    ///         .unwrap_or_else(|| ctx.now())  // fallback for manual triggers
    ///         .date_naive();
    ///     // ... aggregate data for `date` ...
    ///     Ok(())
    /// }
    /// ```
    #[must_use]
    pub const fn scheduled_time(&self) -> Option<Timestamp> {
        self.scheduled_time
    }

    /// The unique execution (run) ID for this workflow.
    #[must_use]
    pub const fn execution_id(&self) -> ExecutionId {
        self.exec_id
    }

    /// The business-level workflow identifier set at workflow start.
    ///
    /// Returns an empty string when the context was created without an explicit
    /// workflow ID (e.g. in unit tests via [`Self::new_test`]).
    #[must_use]
    pub fn workflow_id(&self) -> &str {
        &self.workflow_id
    }

    /// The logical workflow type name (the function name decorated with `#[workflow]`).
    ///
    /// Returns an empty string when not explicitly set (update handler contexts).
    #[must_use]
    pub fn workflow_type(&self) -> &str {
        &self.workflow_name
    }

    /// The worker build ID of the worker executing this workflow.
    #[must_use]
    pub fn build_id(&self) -> Option<&str> {
        self.build_id.as_deref()
    }

    /// The deterministic run start instant — the `WorkflowStarted` timestamp
    /// frozen in history (issue #698).
    ///
    /// This is the **raw** start time. Unlike [`now`](Self::now), the advancing
    /// virtual clock of the test harness (issue #526) does **not** move it. So
    /// it is safe to compare across replay cycles and workers.
    #[must_use]
    pub const fn start_time(&self) -> Timestamp {
        self.start_time
    }

    /// The execution id of the parent workflow that spawned this run, or `None`
    /// for a top-level run (issue #698).
    #[must_use]
    pub const fn parent_execution_id(&self) -> Option<ExecutionId> {
        self.parent_execution_id
    }

    /// How this run started (issue #2082).
    #[must_use]
    pub const fn start_source(&self) -> StartSource {
        self.start_provenance.source
    }

    /// The run that continued as new into this one, or `None` (issue #2082).
    #[must_use]
    pub const fn continued_from(&self) -> Option<ExecutionId> {
        self.start_provenance.continued_from
    }

    /// A read-only, replay-safe snapshot of this run's system metadata
    /// (issue #698).
    ///
    /// Bundles [`execution_id`](Self::execution_id),
    /// [`workflow_id`](Self::workflow_id), [`workflow_type`](Self::workflow_type),
    /// [`start_time`](Self::start_time),
    /// [`history_event_count`](Self::history_event_count),
    /// [`is_replaying`](Self::is_replaying), and
    /// [`parent_execution_id`](Self::parent_execution_id) into one
    /// [`WorkflowExecutionInfo`]. It is the single source of truth built from the
    /// existing accessors, so it stays consistent with each of them.
    ///
    /// Every field comes from already-recorded state. So calling `info()`
    /// appends **no** `harvest_events` and emits **no** [`WorkflowCommand`],
    /// like a query handler. All fields return byte-identical values on every
    /// replay pass and every worker. The **exception** is
    /// [`is_replaying`](Self::is_replaying). It is observability-only and
    /// differs live-vs-replay on purpose. Its field doc says not to branch
    /// command-affecting logic on it or put it in an activity input. Use
    /// `info()` for logging, run-scoped idempotency keys
    /// (`format!("charge-{}", ctx.info().execution_id)`), and parent-aware
    /// child logic.
    ///
    /// # Panics
    ///
    /// Panics if the internal history matcher mutex is poisoned (via
    /// [`history_event_count`](Self::history_event_count) /
    /// [`is_replaying`](Self::is_replaying)).
    #[must_use]
    pub fn info(&self) -> WorkflowExecutionInfo {
        // `info()` reads `history_event_count` and `is_replaying` by locking the
        // matcher directly. The reads skip the `pump_signal_handlers` post-hook of
        // [`match_history`](Self::match_history) on purpose. `info()` is a
        // read-only snapshot (the issue #698 AC5 zero-footprint contract). It
        // must never dispatch a push signal handler (issue #546), claim a
        // reachable `SignalReceived`, advance the cursor, push a command, or
        // append an event. The public
        // [`history_event_count`](Self::history_event_count) accessor *does*
        // run that post-hook, so it cannot be reused here.
        //
        // `history_event_count` here is the matcher's **consumed cursor
        // position** (`matcher.position()`). It is NOT the total loaded history
        // snapshot length (`matcher.event_count()`). The total grows across
        // workflow tasks. A run replayed on task 2 loads a larger history than
        // it did live on task 1. With the total, `info()` would return a
        // different value live vs replay at the same code position. That breaks
        // the issue #698 AC3 replay-stability contract. The cursor position is
        // a pure function of how far the workflow's own code has consumed
        // history at the call site. So it is byte-identical across replay
        // passes and workers. The public
        // [`history_event_count`](Self::history_event_count) accessor stays the
        // total. [`should_continue_as_new`](Self::should_continue_as_new) needs
        // the whole-history size for its checkpoint decision.
        // Issue #952: `is_replaying` here must agree with `ctx.is_replaying()`
        // at the same position, so it carries the sealed-run clause too.
        let is_replaying = self.replay_suppresses_side_effects();
        let history_event_count = {
            let matcher = self.matcher.lock().expect("matcher lock poisoned");
            u64::try_from(matcher.position()).unwrap_or(u64::MAX)
        };
        WorkflowExecutionInfo {
            execution_id: self.execution_id(),
            workflow_id: self.workflow_id().to_string(),
            workflow_type: self.workflow_type().to_string(),
            start_time: self.start_time(),
            history_event_count,
            is_replaying,
            parent_execution_id: self.parent_execution_id(),
            start_source: self.start_source(),
            continued_from: self.continued_from(),
        }
    }

    /// Returns `true` if all admitted update handlers have completed or failed.
    ///
    /// # Panics
    ///
    /// Panics if the internal history matcher lock is poisoned.
    #[must_use]
    pub fn all_handlers_finished(&self) -> bool {
        self.matcher
            .lock()
            .expect("matcher lock poisoned")
            .all_handlers_finished()
    }

    /// Returns the number of admitted update handlers that have not completed or failed.
    ///
    /// # Panics
    ///
    /// Panics if the internal history matcher lock is poisoned.
    #[must_use]
    pub fn unfinished_update_handler_count(&self) -> usize {
        self.matcher
            .lock()
            .expect("matcher lock poisoned")
            .unfinished_update_handler_count()
    }

    // ── Last-completion-result carryover (issue #488) ─────────────────────────

    /// Returns the deserialized output of the most recent prior COMPLETED run of the same
    /// scheduled workflow.
    ///
    /// Returns `None` on the first run, when no prior run has succeeded, or for a
    /// manual (non-scheduled) start.
    ///
    /// The value is frozen into the `WorkflowStarted` event at start time, so replay
    /// always returns the same result regardless of which worker processes the task.
    ///
    /// # Limitations
    /// - A prior COMPLETED run whose output serializes to JSON `null` (e.g. a workflow
    ///   returning `()` or `Option::None`) is reported here as `None`. That looks the
    ///   same as "no prior run". Incremental/cursor jobs, the intended use case, return
    ///   a structured cursor, never `null`. So this does not affect them.
    /// - Carryover assumes **non-overlapping** execution (the default
    ///   `max_active_runs = 1` / `OverlapPolicy::Skip`). The carryover source is the
    ///   highest *earlier* slot that has reached a terminal state. With
    ///   `max_active_runs > 1`, a later slot can start while an earlier slot is still
    ///   RUNNING. The later run then sees the most recent *terminal* earlier slot. It
    ///   may process the range of the in-flight slot again. Use
    ///   `max_active_runs = 1` for cursor-style incremental jobs.
    ///
    /// # Errors
    /// Returns `HarvestError::Deserialize` if the stored JSON cannot be deserialized into `T`.
    pub fn last_completion_result<T>(&self) -> crate::error::HarvestResult<Option<T>>
    where
        T: serde::de::DeserializeOwned,
    {
        self.last_completion_result.as_ref().map_or_else(
            || Ok(None),
            |v| {
                serde_json::from_value(v.clone())
                    .map(Some)
                    .map_err(Into::into)
            },
        )
    }

    /// Returns the error message from the most recent terminal run of the same schedule
    /// when it ended `FAILED` or `TIMED_OUT`.
    ///
    /// Returns `None` when that run completed successfully, or for a manual
    /// (non-scheduled) start.
    ///
    /// Mirrors Temporal's `GetLastError()` cron primitive. Use this together with
    /// [`last_completion_result`](Self::last_completion_result) to implement the
    /// "did we recover from a failure?" branch in incremental jobs.
    #[must_use]
    pub fn last_error(&self) -> Option<String> {
        self.last_error.clone()
    }

    // ── Context headers (issue #481) ──────────────────────────────────────────

    /// Attach ambient context headers to this workflow context (builder-style).
    ///
    /// Headers are fixed at workflow-start time and propagated automatically to
    /// all activity and child-workflow dispatches without touching input types.
    /// Typically called by the framework after loading the execution row; author
    /// code reads headers via [`header`](Self::header) / [`headers`](Self::headers).
    #[must_use]
    pub fn with_context_headers(mut self, headers: HashMap<String, String>) -> Self {
        self.context_headers = std::sync::Arc::new(headers);
        self
    }

    // ── Custom metrics (issue #532) ───────────────────────────────────────────

    /// Attach a metrics recorder to this context (builder-style, called by the worker).
    ///
    /// The worker passes `registry.telemetry().metrics.clone()` here so that
    /// `ctx.metrics()` forwards to the same backend as engine metrics.
    /// Tests may inject a counting recorder via this method to assert emission counts.
    #[must_use]
    pub fn with_metrics(
        mut self,
        metrics: std::sync::Arc<dyn crate::telemetry::MetricsRecorder>,
    ) -> Self {
        self.metrics = metrics;
        self
    }

    /// Obtain a **replay-safe** custom-metrics handle for this workflow execution.
    ///
    /// Calls on the returned [`UserMetrics`](crate::telemetry::UserMetrics) handle
    /// are **suppressed** while the workflow replays recorded history
    /// (`is_replaying() == true`). So a counter inside workflow logic increments
    /// the backend **exactly once** per logical occurrence, for any number of
    /// replay cycles.
    ///
    /// ```rust,ignore
    /// #[workflow]
    /// async fn process_order(ctx: &WorkflowContext, order: Order) -> Result<(), String> {
    ///     ctx.metrics().counter("orders_accepted", 1, &[("tier", &order.tier)]);
    ///     ctx.execute_activity(&charge_card_info(), order.amount).await?;
    ///     ctx.metrics().counter("orders_completed", 1, &[("tier", &order.tier)]);
    ///     Ok(())
    /// }
    /// ```
    #[must_use]
    pub fn metrics(&self) -> crate::telemetry::UserMetrics<'_> {
        crate::telemetry::UserMetrics::new(&*self.metrics, self.is_replaying())
    }

    /// Obtain the handle for the agent reversibility counters (issue #3009).
    ///
    /// The agent crate emits them once at the end of each run tree. The
    /// handle sends nothing while the cycle replays. Its check is the
    /// durable one of
    /// [`publish_durable_progress`](Self::publish_durable_progress), so a
    /// signal that waits at the cursor does not count as replay. With
    /// telemetry off it reads no replay position.
    ///
    /// # Panics
    ///
    /// Panics if the internal matcher mutex is poisoned.
    #[must_use]
    pub fn agent_reversibility_metrics(&self) -> crate::telemetry::AgentReversibilityMetrics<'_> {
        let suppressed = !self.metrics.is_enabled() || self.durable_replay_suppresses();
        crate::telemetry::AgentReversibilityMetrics::new(&*self.metrics, suppressed)
    }

    /// Return the value of the named context header, or `None` if not set.
    ///
    /// Returns `None` (never panics) when `key` was never attached, including
    /// for executions that were started before this feature was deployed.
    #[must_use]
    pub fn header(&self, key: &str) -> Option<&str> {
        self.context_headers.get(key).map(String::as_str)
    }

    /// Return the full context header map for this execution.
    ///
    /// The map is empty for executions started before this feature shipped.
    #[must_use]
    pub fn headers(&self) -> &HashMap<String, String> {
        &self.context_headers
    }
}
