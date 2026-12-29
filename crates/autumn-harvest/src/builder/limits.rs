//! History, payload, start and load limits of the builder.

use std::time::Duration;

use crate::batch_start::BatchStartConfig;

use super::HarvestBuilder;

impl HarvestBuilder {
    /// Override the soft history-size threshold used by
    /// [`crate::context::WorkflowContext::should_continue_as_new`].
    #[must_use]
    pub const fn history_continue_as_new_threshold(mut self, threshold: u64) -> Self {
        self.history_policy = self
            .history_policy
            .with_continue_as_new_threshold(threshold);
        self
    }

    /// Override the deadline fraction used by
    /// [`crate::context::WorkflowContext::should_continue_as_new`] for
    /// deadline-aware continue-as-new (issue #772). Clamped into `[0.0, 1.0]`.
    ///
    /// Defaults to
    /// [`DEFAULT_CONTINUE_AS_NEW_DEADLINE_FRACTION`](crate::context::DEFAULT_CONTINUE_AS_NEW_DEADLINE_FRACTION)
    /// (`0.8`).
    #[must_use]
    pub const fn history_continue_as_new_deadline_fraction(mut self, fraction: f64) -> Self {
        self.history_policy = self
            .history_policy
            .with_continue_as_new_deadline_fraction(fraction);
        self
    }

    /// Override the hard cap on durable history events per run.
    ///
    /// Defaults to
    /// [`DEFAULT_HISTORY_EVENT_HARD_CAP`](crate::context::DEFAULT_HISTORY_EVENT_HARD_CAP)
    /// (50,000) since issue #1804. A run that reaches the cap fails and moves
    /// to the DLQ with `HistoryCapExceeded`.
    #[must_use]
    pub const fn history_event_hard_cap(mut self, cap: u64) -> Self {
        self.history_policy = self.history_policy.with_event_hard_cap(cap);
        self
    }

    /// Remove the history event hard cap (issue #1804).
    ///
    /// This also turns off the history-bloat warning, because the warning
    /// is a fraction of the cap.
    #[must_use]
    pub const fn history_event_hard_cap_unlimited(mut self) -> Self {
        self.history_policy = self.history_policy.without_event_hard_cap();
        self
    }

    /// Override the hard cap on stored history bytes per run (issue #1804).
    ///
    /// Defaults to
    /// [`DEFAULT_HISTORY_BYTE_HARD_CAP`](crate::context::DEFAULT_HISTORY_BYTE_HARD_CAP)
    /// (50 MiB). The worker sums `pg_column_size(event_data)` once per
    /// decision. A run that reaches the cap fails and moves to the DLQ with
    /// `HistoryBytesCapExceeded`.
    #[must_use]
    pub const fn history_byte_hard_cap(mut self, cap: u64) -> Self {
        self.history_policy = self.history_policy.with_byte_hard_cap(cap);
        self
    }

    /// Remove the stored-history byte cap (issue #1804).
    #[must_use]
    pub const fn history_byte_hard_cap_unlimited(mut self) -> Self {
        self.history_policy = self.history_policy.without_byte_hard_cap();
        self
    }

    /// Override the fraction of [`history_event_hard_cap`](Self::history_event_hard_cap)
    /// at which the operator early-warning soft threshold fires (issue #704).
    /// Clamped into `[0.0, 1.0]`; `0.0` disables the signal entirely (AC4).
    ///
    /// The signal is off when the event cap is unlimited. With no cap there
    /// is nothing to warn about approaching.
    ///
    /// Defaults to
    /// [`DEFAULT_HISTORY_BLOAT_WARN_FRACTION`](crate::context::DEFAULT_HISTORY_BLOAT_WARN_FRACTION)
    /// (`0.2048`, so 10,240 events under the default cap).
    #[must_use]
    pub const fn history_bloat_warn_fraction(mut self, fraction: f64) -> Self {
        self.history_policy = self
            .history_policy
            .with_history_bloat_warn_fraction(fraction);
        self
    }

    /// Record a `DecisionCommitted` boundary after each decision (issue #1833).
    ///
    /// Off by default. A worker older than this release fails an execution
    /// whose history holds a boundary. Pass `true` only when no older
    /// process runs. See `docs/decision-boundaries.md`.
    #[must_use]
    pub const fn record_decision_boundaries(mut self, enabled: bool) -> Self {
        self.history_policy = self.history_policy.with_decision_boundaries(enabled);
        self
    }

    /// Set a server-side hard ceiling on the number of durable events a RUNNING
    /// workflow execution may accumulate (issue #493).
    ///
    /// The background timeout scanner terminates an execution whose event
    /// count reaches `ceiling`. It records `WorkflowFailed` with an error
    /// reason of the form
    /// `"history_ceiling_exceeded: event count {n} >= ceiling {c}"`.
    ///
    /// `None` (the default) means no ceiling is enforced.
    ///
    /// The ceiling MUST be strictly greater than `history_continue_as_new_threshold`
    /// (default 10,000). A misconfiguration is caught by [`Self::try_build`].
    #[must_use]
    pub const fn max_workflow_history_events(mut self, ceiling: Option<u64>) -> Self {
        self.max_workflow_history_events = ceiling;
        self
    }

    /// Set a server-side ceiling on `execution_timeout` for all workflows (issue #243).
    ///
    /// When set, any `start_workflow` call that provides an `execution_timeout`
    /// larger than this ceiling is rejected. This acts as a defense against client
    /// bugs that accidentally request absurdly long deadlines.
    ///
    /// `None` (the default) means no ceiling is enforced — per-workflow defaults
    /// and per-call overrides are accepted as-is.
    ///
    /// ## Examples
    ///
    /// ```rust
    /// use autumn_harvest::builder::HarvestBuilder;
    /// use std::time::Duration;
    ///
    /// let built = HarvestBuilder::new()
    ///     .max_workflow_execution_timeout(Duration::from_secs(86_400)) // 24h ceiling
    ///     .build();
    ///
    /// assert_eq!(built.max_workflow_execution_timeout, Some(Duration::from_secs(86_400)));
    /// ```
    #[must_use]
    pub const fn max_workflow_execution_timeout(mut self, ceiling: Duration) -> Self {
        self.max_workflow_execution_timeout = Some(ceiling);
        self
    }

    /// Set a server-side ceiling on the chain-scoped lifetime cap (issue #617).
    ///
    /// This ceiling caps any workflow-declared `chain_execution_timeout`. On a
    /// start it ALSO acts as a fleet-wide default. A started workflow that
    /// declares no chain cap inherits it as its chain deadline. A child is
    /// different. The ceiling caps the declared chain cap of an awaited
    /// child, but a child type with no cap stays uncapped. A detached child
    /// gets no chain cap. `None` (the default) means no fleet-wide chain cap.
    #[must_use]
    pub const fn max_workflow_chain_timeout(mut self, ceiling: Duration) -> Self {
        self.max_workflow_chain_timeout = Some(ceiling);
        self
    }

    /// The configured ceiling on `execution_timeout`, or `None` if unset.
    ///
    /// Read-only pre-build accessor. A backend that never builds the
    /// Postgres registry reads it here.
    #[must_use]
    pub const fn max_workflow_execution_timeout_config(&self) -> Option<Duration> {
        self.max_workflow_execution_timeout
    }

    /// The configured ceiling on the chain-scoped lifetime cap, or `None` if
    /// unset.
    ///
    /// Read-only pre-build accessor. A backend that never builds the
    /// Postgres registry reads it here.
    #[must_use]
    pub const fn max_workflow_chain_timeout_config(&self) -> Option<Duration> {
        self.max_workflow_chain_timeout
    }

    /// Set a server-side ceiling on workflow retry attempts (issue #523).
    ///
    /// When set, `retry_policy.max_attempts` is clamped to `min(max_attempts, ceiling)`.
    /// `None` (the default) means no ceiling is enforced.
    #[must_use]
    pub const fn max_workflow_attempts(mut self, ceiling: u32) -> Self {
        self.max_workflow_attempts = Some(ceiling);
        self
    }

    /// The configured ceiling on workflow retry attempts, or `None` if unset.
    ///
    /// Read-only pre-build accessor. A backend that never builds the
    /// Postgres registry reads it here.
    #[must_use]
    pub const fn max_workflow_attempts_config(&self) -> Option<u32> {
        self.max_workflow_attempts
    }

    /// Set the retention window for request-scoped start idempotency keys
    /// (issue #808).
    ///
    /// A repeated `idempotency_key` on `POST /workflows/{name}/start` inside
    /// this window returns the same execution as a no-op. After the window,
    /// the key is reusable. Defaults to
    /// [`crate::start_idempotency::DEFAULT_START_IDEMPOTENCY_WINDOW`] (24h).
    #[must_use]
    pub const fn start_idempotency_window(mut self, window: Duration) -> Self {
        self.start_idempotency_window = Some(window);
        self
    }

    /// The configured start-idempotency retention window, or `None` if unset
    /// (the default 24h applies at build time).
    ///
    /// Read-only pre-build accessor (issue #695).
    #[must_use]
    pub const fn start_idempotency_window_config(&self) -> Option<Duration> {
        self.start_idempotency_window
    }

    /// Override the ceiling on the `[from, to]` window accepted by
    /// `GET /admin/usage` (issue #596).
    ///
    /// Defaults to 90 days (`crate::usage::default_usage_window_ceiling()`).
    #[must_use]
    pub const fn usage_window_ceiling(mut self, ceiling: Duration) -> Self {
        self.usage_window_ceiling = Some(ceiling);
        self
    }

    /// Override the cap on distinct groups `GET /admin/usage` will return
    /// before failing loudly with `413` (issue #596).
    ///
    /// Defaults to 10,000 (`crate::usage::default_usage_max_groups()`). A
    /// chargeback report must never silently drop the data of a low-volume
    /// tenant. So the cap gives a hard error that names the ceiling, not a
    /// silent top-N rollup.
    #[must_use]
    pub const fn usage_max_groups(mut self, cap: usize) -> Self {
        self.usage_max_groups = Some(cap);
        self
    }

    /// The usage window ceiling that [`build`](Self::build) resolves: the
    /// configured value, or the 90-day default.
    #[must_use]
    pub fn resolved_usage_window_ceiling(&self) -> Duration {
        self.usage_window_ceiling
            .unwrap_or_else(crate::usage::default_usage_window_ceiling)
    }

    /// The usage group cap that [`build`](Self::build) resolves: the
    /// configured value, or the default.
    #[must_use]
    pub fn resolved_usage_max_groups(&self) -> usize {
        self.usage_max_groups
            .unwrap_or_else(crate::usage::default_usage_max_groups)
    }

    /// The payload caps that `GET /admin/config` reports, as
    /// [`build`](Self::build) resolves them.
    ///
    /// A backend that never calls `build` reads its config section here.
    #[must_use]
    pub fn payload_caps_view(&self) -> crate::effective_config::PayloadCapsView {
        crate::effective_config::PayloadCapsView::new(
            self.max_activity_input_bytes,
            self.max_activity_result_bytes,
            self.max_signal_payload_bytes,
            self.max_workflow_input_bytes,
            self.max_current_details_bytes,
            self.max_workflow_execution_timeout,
            self.max_workflow_attempts,
            self.max_workflow_history_events
                .or(self.worker_config.max_workflow_history_events),
            self.resolved_usage_window_ceiling(),
            self.resolved_usage_max_groups(),
            self.payload_store.is_some(),
            if self.payload_store.is_some() {
                self.payload_offload_threshold
            } else {
                0
            },
        )
    }

    /// Set the global maximum byte length for activity input payloads (issue #252).
    ///
    /// Default: 2 MiB. Per-activity overrides declared via
    /// `#[activity(max_input_bytes = "…")]` raise (never lower) this ceiling for
    /// a specific activity.
    #[must_use]
    pub const fn max_activity_input_bytes(mut self, bytes: u64) -> Self {
        self.max_activity_input_bytes = bytes;
        self
    }

    /// Set the global maximum byte length for activity result payloads (issue #252).
    ///
    /// Default: 2 MiB. Per-activity overrides declared via
    /// `#[activity(max_result_bytes = "…")]` raise (never lower) this ceiling for
    /// a specific activity.
    #[must_use]
    pub const fn max_activity_result_bytes(mut self, bytes: u64) -> Self {
        self.max_activity_result_bytes = bytes;
        self
    }

    /// Set the global maximum byte length for signal payloads (issue #252).
    ///
    /// Default: 256 KiB. Enforcement happens at the management-API
    /// signal-send boundary before any `SignalReceived` event is appended.
    #[must_use]
    pub const fn max_signal_payload_bytes(mut self, bytes: u64) -> Self {
        self.max_signal_payload_bytes = bytes;
        self
    }

    /// Set the global maximum byte length for workflow start input payloads
    /// (issue #252).
    ///
    /// Default: 2 MiB. Enforcement happens at `start_workflow` time before the
    /// `WorkflowStarted` event or `harvest_workflow_executions` row is inserted.
    /// Per-workflow-type overrides declared via `#[workflow(max_input_bytes = "…")]`
    /// raise (never lower) this ceiling for a specific workflow type.
    #[must_use]
    pub const fn max_workflow_input_bytes(mut self, bytes: u64) -> Self {
        self.max_workflow_input_bytes = bytes;
        self
    }

    /// Set the global maximum byte length for `current_details` strings set via
    /// `ctx.set_current_details(...)` (issue #473).
    ///
    /// Values longer than the cap are silently truncated to the nearest valid
    /// UTF-8 character boundary at or before the cap. The truncation happens
    /// identically on the live and replay paths so it cannot itself cause a
    /// non-determinism divergence.
    ///
    /// Default: 1 KiB.
    #[must_use]
    pub const fn with_current_details_cap(mut self, cap_bytes: usize) -> Self {
        self.max_current_details_bytes = cap_bytes;
        self
    }

    /// Enable the **opt-in** durable per-execution workflow-log sink (issue #790).
    ///
    /// With a policy installed, a workflow also persists the lines it emits
    /// through [`ctx.logger()`](crate::context::WorkflowContext::logger),
    /// `ctx.log_info`, `ctx.log_warn` and `ctx.log_error` (issue #379). They go
    /// to the per-execution `harvest_workflow_logs` table. Read them through
    /// `GET /api/harvest/workflows/{id}/logs` or the Vantage UI Logs panel. So
    /// triage of a failed run needs no external log aggregation.
    ///
    /// **Off by default, and additive.** Without this call `ctx.logger()`
    /// behaves exactly as before: `tracing`-only, no command pushed, no write.
    /// The `tracing` sink is unchanged either way — this *adds* a sink, it does
    /// not replace one.
    ///
    /// Log lines are **observational only**. They are not part of the event
    /// history and carry no determinism guarantee. Never read them back into
    /// workflow logic.
    ///
    /// ```rust,no_run
    /// # use autumn_harvest::builder::HarvestBuilder;
    /// # use autumn_harvest::context::WorkflowLogPolicy;
    /// # let builder = HarvestBuilder::new();
    /// // Defaults: 1,000 lines per execution, 4 KiB per line.
    /// let builder = builder.workflow_log_persistence(WorkflowLogPolicy::new());
    /// ```
    #[must_use]
    pub const fn workflow_log_persistence(
        mut self,
        policy: crate::context::WorkflowLogPolicy,
    ) -> Self {
        self.workflow_log_policy = Some(policy);
        self
    }

    /// Set the global maximum allowed start delay for a workflow (issue #322).
    ///
    /// Default: 365 days.
    #[must_use]
    pub const fn max_workflow_start_delay(mut self, delay: Duration) -> Self {
        self.max_workflow_start_delay = Some(delay);
        self
    }

    /// Set the grace window before cross-workflow signaling fails for unknown target (issue #330).
    ///
    /// Default: 5 seconds.
    #[must_use]
    pub const fn unknown_target_grace_window(mut self, window: Duration) -> Self {
        self.unknown_target_grace_window = Some(window);
        self
    }

    /// Override the hard caps for `POST /workflows/batch_start` (issue #357).
    ///
    /// Defaults: `max_items_per_batch = 1000`, `max_total_bytes = 10 MiB`.
    /// Both limits are checked before any execution row is inserted; exceeding
    /// either returns `413 Payload Too Large`.
    #[must_use]
    pub const fn batch_start_config(mut self, config: BatchStartConfig) -> Self {
        self.batch_start_config = config;
        self
    }

    /// Turn on automatic load shedding for the queues in `config` (issue #1794).
    ///
    /// A queue with an old backlog then refuses new starts with `429` and
    /// `Retry-After`. See `docs/operations/load-shedding.md`. The default
    /// config is empty, so no queue sheds and no sampler runs.
    #[must_use]
    pub fn load_shed(mut self, config: crate::load_shed::LoadShedConfig) -> Self {
        self.load_shed = config;
        self
    }

    /// The load shed config of [`Self::load_shed`]. The SQLite plugin reads
    /// it at its start. The default config is empty and sheds no queue.
    #[must_use]
    pub fn load_shed_config(&self) -> crate::load_shed::LoadShedConfig {
        self.load_shed.clone()
    }

    /// Turn on the build ramp guard (issue #1814).
    ///
    /// The guard aborts a build ramp when the target build fails or ND-blocks
    /// more runs than the base build. See
    /// `docs/operations/build-ramp-guard.md`. The default config is disabled.
    /// The plugin boot spawns the guard loop. A bare builder only stores the
    /// config, so call `ramp_guard::run_ramp_guard` without the plugin.
    #[must_use]
    pub const fn ramp_guard(mut self, config: crate::ramp_guard::RampGuardConfig) -> Self {
        self.ramp_guard = config;
        self
    }

    /// The build ramp guard config. The SQLite plugin reads it at boot.
    #[must_use]
    pub const fn ramp_guard_config(&self) -> crate::ramp_guard::RampGuardConfig {
        self.ramp_guard
    }

    /// Number of registered workflows (used in tests and diagnostics).
    #[must_use]
    pub const fn workflow_count(&self) -> usize {
        self.workflows.len()
    }

    /// Number of registered activities.
    #[must_use]
    pub const fn activity_count(&self) -> usize {
        self.activities.len()
    }

    /// Number of registered DAG definitions.
    #[must_use]
    pub const fn dag_count(&self) -> usize {
        self.dags.len()
    }

    /// Number of registered workflow schedules.
    #[must_use]
    pub const fn workflow_schedule_count(&self) -> usize {
        self.workflow_schedules.len()
    }
}
