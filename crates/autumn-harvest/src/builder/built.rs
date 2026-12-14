//! The accessors of `BuiltHarvest` and its split into worker parts.

use std::any::{Any, TypeId};
use std::sync::Arc;
use std::time::Duration;

#[cfg(feature = "db")]
use crate::context::SharedStateMap;
use crate::context::WorkflowHistoryPolicy;
use crate::info::{DagInfo, QueryHandlerInfo, SignalHandlerInfo, UpdateHandlerInfo, WorkflowInfo};
use crate::payload_codec::PayloadCodecs;
use crate::policy::WorkflowSchedule;
use crate::retention::RetentionConfig;
use crate::telemetry::TelemetryConfig;

use super::BuiltHarvest;
use super::worker_config::WorkerConfig;

impl BuiltHarvest {
    /// Declarative completion triggers registered on the builder.
    #[must_use]
    pub fn completion_triggers(&self) -> &[crate::completion_trigger::CompletionTrigger] {
        &self.completion_triggers
    }

    #[must_use]
    pub const fn payload_codecs(&self) -> &PayloadCodecs {
        &self.payload_codecs
    }

    /// The `(activity_name, module_bytes, signature)` WASM module registrations
    /// to publish at worker startup (issue #965). Empty when no WASM activity is
    /// registered.
    #[cfg(feature = "wasm-activities")]
    #[must_use]
    pub fn wasm_module_registrations(&self) -> &[(String, Vec<u8>, Option<String>)] {
        &self.wasm_module_registrations
    }

    /// The shared WASM module store, if a WASM activity is registered
    /// (issue #965).
    #[cfg(feature = "wasm-activities")]
    #[must_use]
    pub const fn wasm_store(&self) -> Option<&Arc<crate::wasm_activities::WasmModuleStore>> {
        self.wasm_store.as_ref()
    }

    /// The configured large-payload offloader, if a [`PayloadStore`] is
    /// registered (issue #524).
    ///
    /// [`PayloadStore`]: crate::payload_store::PayloadStore
    #[must_use]
    pub const fn payload_offloader(&self) -> Option<&Arc<crate::payload_store::PayloadOffloader>> {
        self.payload_offloader.as_ref()
    }

    /// The configured activity execution interceptor chain (issue #680), in
    /// registration order (index 0 = outermost).
    #[must_use]
    pub fn activity_interceptors(&self) -> &[Arc<dyn crate::interceptor::ActivityInterceptor>] {
        &self.activity_interceptors
    }

    /// History-size guardrails applied to workflow contexts and workers.
    #[must_use]
    pub const fn history_policy(&self) -> WorkflowHistoryPolicy {
        self.history_policy
    }

    /// Number of registered workflows.
    #[must_use]
    pub const fn workflow_count(&self) -> usize {
        self.workflows.len()
    }

    /// Number of registered activities.
    #[must_use]
    pub const fn activity_count(&self) -> usize {
        self.activities.len()
    }

    /// Number of registered DAGs.
    #[must_use]
    pub const fn dag_count(&self) -> usize {
        self.dags.len()
    }

    /// Number of registered workflow schedules.
    #[must_use]
    pub const fn workflow_schedule_count(&self) -> usize {
        self.workflow_schedules.len()
    }

    /// Registered workflow schedules.
    #[must_use]
    pub fn workflow_schedules(&self) -> &[WorkflowSchedule] {
        &self.workflow_schedules
    }

    /// Access typed shared state registered on the builder.
    #[must_use]
    pub fn state<T: Any + Send + Sync>(&self) -> Option<&T> {
        self.state.get(&TypeId::of::<T>())?.downcast_ref::<T>()
    }

    /// Worker configuration carried through the build step.
    #[must_use]
    pub const fn worker_config(&self) -> &WorkerConfig {
        &self.worker_config
    }

    /// Server-side ceiling on execution timeouts (issue #243).
    ///
    /// `None` means no ceiling is enforced; the per-workflow default and
    /// per-call override are accepted as-is.
    #[must_use]
    pub const fn max_workflow_execution_timeout_ceiling(&self) -> Option<Duration> {
        self.max_workflow_execution_timeout
    }

    /// Server-side ceiling on the chain-scoped lifetime cap, doubling as a
    /// fleet-wide chain default (issue #617). `None` = no chain cap fleet-wide.
    #[must_use]
    pub const fn max_workflow_chain_timeout_ceiling(&self) -> Option<Duration> {
        self.max_workflow_chain_timeout
    }

    /// Registered DAG metadata.
    #[must_use]
    pub fn dags(&self) -> &[DagInfo] {
        &self.dags
    }

    /// Registered workflow metadata.
    ///
    /// The boot-time orphaned-workflow-type gate (issue #700 AC4) reads the
    /// registered names here. It runs **before** `HarvestRunner::start` spawns
    /// the worker poll loop. So the gate can refuse boot before any worker
    /// claims and terminally fails an orphaned-type execution.
    #[must_use]
    pub fn workflow_infos(&self) -> &[WorkflowInfo] {
        &self.workflows
    }

    /// Declarative query handlers collected via `.queries(queries![…])`.
    #[must_use]
    pub fn query_handlers(&self) -> &[QueryHandlerInfo] {
        &self.query_handlers
    }

    /// Declarative update handlers collected via `.updates(updates![…])`.
    #[must_use]
    pub fn update_handlers(&self) -> &[UpdateHandlerInfo] {
        &self.update_handlers
    }

    /// Declarative signal handler metadata collected via `.signals(signals![…])`
    /// (issue #610).
    #[must_use]
    pub fn signal_handlers(&self) -> &[SignalHandlerInfo] {
        &self.signal_handlers
    }

    /// Returns all signal handler infos for the named workflow (issue #610).
    #[must_use]
    pub fn signal_handlers_for(&self, workflow_name: &str) -> Vec<&SignalHandlerInfo> {
        self.signal_handlers
            .iter()
            .filter(|h| h.workflow == workflow_name)
            .collect()
    }

    /// Returns all query handler infos for the named workflow.
    #[must_use]
    pub fn query_handlers_for(&self, workflow_name: &str) -> Vec<&QueryHandlerInfo> {
        self.query_handlers
            .iter()
            .filter(|h| h.workflow == workflow_name)
            .collect()
    }

    /// Returns all update handler infos for the named workflow.
    #[must_use]
    pub fn update_handlers_for(&self, workflow_name: &str) -> Vec<&UpdateHandlerInfo> {
        self.update_handlers
            .iter()
            .filter(|h| h.workflow == workflow_name)
            .collect()
    }

    /// Telemetry configuration (spans propagator + metrics recorder).
    #[must_use]
    pub const fn telemetry(&self) -> &Arc<TelemetryConfig> {
        &self.telemetry
    }

    /// Retention janitor configuration.
    #[must_use]
    pub const fn retention(&self) -> &RetentionConfig {
        &self.retention
    }

    /// Get the registered pre-retention history archiver hook.
    #[must_use]
    pub fn history_archiver(&self) -> Option<&Arc<dyn crate::retention::HistoryArchiver>> {
        self.history_archiver.as_ref()
    }

    /// Get the registered partition archiver (issue #2009).
    #[must_use]
    pub fn partition_archiver(
        &self,
    ) -> Option<&Arc<dyn crate::partition_archive::PartitionArchiver>> {
        self.partition_archiver.as_ref()
    }

    /// Resolved builder-wide completion-callback configuration (issue #605).
    #[must_use]
    pub const fn completion_callback_config(
        &self,
    ) -> &crate::completion_callback::CompletionCallbackBuilderConfig {
        &self.completion_callback_config
    }

    /// The write ledger switch, or `None` when it is off (issue #3073).
    ///
    /// The `SQLite` plugin reads it into its runtime, so both backends run
    /// the same switch.
    #[must_use]
    pub fn write_ledger(&self) -> Option<Arc<crate::write_ledger::WriteLedgerConfig>> {
        self.write_ledger.clone()
    }

    /// Resolved builder-wide audit-export configuration (issue #953).
    #[must_use]
    pub const fn audit_export_config(&self) -> &crate::audit_export::AuditExportBuilderConfig {
        &self.audit_export_config
    }

    /// Suppress the process-global audit-export install that
    /// [`Self::into_worker_parts`] and [`Self::into_worker_parts_with_extra_state`]
    /// otherwise perform (issue #953).
    ///
    /// For a caller that publishes the config itself **after** its whole build
    /// has succeeded, as the plugin runner does. The conversion happens
    /// partway through a still-fallible build. The live scanner of a runtime
    /// already in this process can tick inside that window. It would ship
    /// audit records to a sink that never came into service. A webhook-only
    /// build, where the direct-worker path installs `None`, would stop
    /// exporting instead. A later repair cannot un-send those records, so the
    /// write is suppressed rather than compensated.
    ///
    /// A caller that sets this **must** install the config itself, or audit
    /// export silently never starts.
    #[must_use]
    pub const fn deferring_audit_export_install(mut self) -> Self {
        self.defer_audit_export_install = true;
        self
    }

    /// Override the audit log retention window after the build step.
    ///
    /// Use this to apply a runtime-configured value (e.g. from `HarvestApiState`)
    /// without rebuilding the entire harvest configuration.
    pub const fn set_audit_retention_days(&mut self, days: i64) {
        self.retention.audit_retention_days = days;
    }

    /// Convert the built harvest registration into worker-ready parts.
    ///
    /// Clone-class note: the three `install_global_*_for_direct_worker` and
    /// `set_purge_window_secs` calls, and the registry-builder chain below,
    /// repeat verbatim in [`Self::into_worker_parts_with_extra_state`].
    /// Apply any change to either block to both functions.
    ///
    /// Two instances only. Three separate features (issue #605, issue
    /// #808, issue #953) each added one new install call here. Each
    /// landed in both copies in the same change. No copy has ever shipped
    /// the call alone. The merge bar (rule of three, or a missed-fix) is
    /// not met yet, so the duplication stays.
    #[cfg(feature = "db")]
    #[must_use]
    pub fn into_worker_parts(
        self,
    ) -> (
        crate::worker::HandlerRegistry,
        Vec<DagInfo>,
        Vec<WorkflowSchedule>,
        WorkerConfig,
    ) {
        // Issue #921: `autumn-harvest-plugin`'s runner is the only
        // installer of `GLOBAL_CALLBACK_CONFIG` this crate ships. A direct
        // (non-plugin) core embedder using this method never routes through
        // it, so completion-callback config would otherwise be silently
        // inert. See `install_global_callback_config_for_direct_worker`.
        crate::completion_callback::install_global_callback_config_for_direct_worker(
            &self.completion_callback_config,
        );
        // Same reasoning for audit export (issue #953). A direct core embedder
        // never routes through the plugin runner. Without this, an
        // `audit_export_sink(...)` registration would silently never deliver.
        // Only an embedder-supplied sink can be installed here. Core ships no
        // HTTP client, so `audit_export_webhook(...)` alone cannot deliver on
        // this path. It is reported rather than ignored.
        if !self.defer_audit_export_install {
            crate::audit_export::install_global_audit_export_config_for_direct_worker(
                &self.audit_export_config,
            );
        }
        // Issue #808: the start-idempotency expiry sweep
        // (`enforce_timeouts_once` -> `sweep_expired_start_idempotency`) reads
        // its retention window from a process-global static. This mirrors the
        // callback-config pattern above. `Plugin::build` installs it. A
        // standalone `HarvestRunner` worker funnels through this method (via
        // `into_worker_parts_with_extra_state`) and never calls `Plugin::build`.
        // In a split web/worker deployment, its sweep would use the DEFAULT 24h
        // window. The web app's reserve would honor a custom
        // `start_idempotency_window`. The sweep would delete a claim that the
        // reserve still considers live, and a same-key retry would create a
        // second execution. So every worker installs the configured window.
        crate::start_idempotency::set_purge_window_secs(self.start_idempotency_window);
        #[cfg_attr(not(feature = "wasm-activities"), allow(unused_mut))]
        let mut registry = crate::worker::HandlerRegistry::with_state_and_telemetry(
            self.workflows,
            self.activities,
            Arc::new(self.state),
            self.telemetry,
        )
        .with_handler_infos(
            self.query_handlers,
            self.update_handlers,
            self.signal_handlers,
        )
        .with_history_policy(self.history_policy)
        .with_payload_caps(
            self.max_activity_input_bytes,
            self.max_workflow_input_bytes,
            self.max_activity_result_bytes,
            self.max_signal_payload_bytes,
        )
        .with_current_details_cap(self.max_current_details_bytes)
        .with_workflow_log_policy(self.workflow_log_policy)
        .with_max_workflow_attempts_ceiling(self.max_workflow_attempts)
        .with_max_workflow_chain_timeout(self.max_workflow_chain_timeout)
        // Issue #743 (PR #1141): the scheduler tick, buffered-drain and manual
        // DAG trigger paths have no `api_state`. The registry carries the
        // fleet-wide execution_timeout ceiling, so they apply the SAME ceiling
        // as manual/HTTP starts.
        .with_max_workflow_execution_timeout(self.max_workflow_execution_timeout)
        // Issue #803: the core continue-as-new path rejects a cross-type
        // continuation into an auto-registered unified DAG. The worker cannot
        // call the plugin's `is_registered_dag`, so it needs these names.
        .with_dag_workflow_names(
            self.dags
                .iter()
                .filter(|d| d.workflow_handler.is_some())
                .map(|d| d.name.to_string()),
        )
        .with_payload_offloader(self.payload_offloader.clone())
        .with_payload_codecs(self.payload_codecs.clone())
        .with_write_ledger(self.write_ledger.clone())
        .with_activity_interceptors(self.activity_interceptors.clone())
        .with_activity_defaults(
            self.worker_config.default_activity_retry_policy.clone(),
            self.worker_config.default_activity_start_to_close,
        )
        .with_retry_after_ceiling(self.worker_config.retry_after_ceiling)
        .with_retry_budget(self.worker_config.retry_budget.clone())
        .with_adaptive_limit(self.worker_config.adaptive_limit.clone())
        .with_cost_hold(self.worker_config.cost_hold.clone())
        .with_owner_disk_cache(
            self.worker_config.owner_disk_cache.clone(),
            self.worker_config.owner_disk_cache_min_events,
        )
        .with_owner_entity_sql(self.worker_config.owner_entity_sql);
        #[cfg(feature = "wasm-activities")]
        if let Some(store) = self.wasm_store {
            registry = registry.with_wasm_activities(
                store,
                self.wasm_bindings,
                self.wasm_module_registrations,
            );
        }
        (
            registry,
            self.dags,
            self.workflow_schedules,
            self.worker_config,
        )
    }

    /// Convert the built harvest registration into worker-ready parts while
    /// injecting additional typed runtime state.
    ///
    /// Clone-class note: the three `install_global_*_for_direct_worker` and
    /// `set_purge_window_secs` calls, and the registry-builder chain below,
    /// repeat verbatim in [`Self::into_worker_parts`]. Apply any change to
    /// either block to both functions. Two instances only, so the merge
    /// bar is not met yet. See the note on `into_worker_parts`.
    #[cfg(feature = "db")]
    #[must_use]
    pub fn into_worker_parts_with_extra_state(
        mut self,
        extra_state: SharedStateMap,
    ) -> (
        crate::worker::HandlerRegistry,
        Vec<DagInfo>,
        Vec<WorkflowSchedule>,
        WorkerConfig,
    ) {
        // See the identical calls in `into_worker_parts` above. The standalone
        // `HarvestRunner` worker funnels through this method (runner.rs). So
        // the sweep window installed here closes the split web/worker dedup gap.
        crate::completion_callback::install_global_callback_config_for_direct_worker(
            &self.completion_callback_config,
        );
        // Same reasoning for audit export (issue #953). A direct core embedder
        // never routes through the plugin runner. Without this, an
        // `audit_export_sink(...)` registration would silently never deliver.
        // Only an embedder-supplied sink can be installed here. Core ships no
        // HTTP client, so `audit_export_webhook(...)` alone cannot deliver on
        // this path. It is reported rather than ignored.
        if !self.defer_audit_export_install {
            crate::audit_export::install_global_audit_export_config_for_direct_worker(
                &self.audit_export_config,
            );
        }
        crate::start_idempotency::set_purge_window_secs(self.start_idempotency_window);
        self.state.extend(extra_state);
        #[cfg_attr(not(feature = "wasm-activities"), allow(unused_mut))]
        let mut registry = crate::worker::HandlerRegistry::with_state_and_telemetry(
            self.workflows,
            self.activities,
            Arc::new(self.state),
            self.telemetry,
        )
        .with_handler_infos(
            self.query_handlers,
            self.update_handlers,
            self.signal_handlers,
        )
        .with_history_policy(self.history_policy)
        .with_payload_caps(
            self.max_activity_input_bytes,
            self.max_workflow_input_bytes,
            self.max_activity_result_bytes,
            self.max_signal_payload_bytes,
        )
        .with_current_details_cap(self.max_current_details_bytes)
        .with_workflow_log_policy(self.workflow_log_policy)
        .with_max_workflow_attempts_ceiling(self.max_workflow_attempts)
        .with_max_workflow_chain_timeout(self.max_workflow_chain_timeout)
        // Issue #743 (PR #1141): the scheduler tick, buffered-drain and manual
        // DAG trigger paths have no `api_state`. The registry carries the
        // fleet-wide execution_timeout ceiling, so they apply the SAME ceiling
        // as manual/HTTP starts.
        .with_max_workflow_execution_timeout(self.max_workflow_execution_timeout)
        // Issue #803: the core continue-as-new path rejects a cross-type
        // continuation into an auto-registered unified DAG. The worker cannot
        // call the plugin's `is_registered_dag`, so it needs these names.
        .with_dag_workflow_names(
            self.dags
                .iter()
                .filter(|d| d.workflow_handler.is_some())
                .map(|d| d.name.to_string()),
        )
        .with_payload_offloader(self.payload_offloader.clone())
        .with_payload_codecs(self.payload_codecs.clone())
        .with_write_ledger(self.write_ledger.clone())
        .with_activity_interceptors(self.activity_interceptors.clone())
        .with_activity_defaults(
            self.worker_config.default_activity_retry_policy.clone(),
            self.worker_config.default_activity_start_to_close,
        )
        .with_retry_after_ceiling(self.worker_config.retry_after_ceiling)
        .with_retry_budget(self.worker_config.retry_budget.clone())
        .with_adaptive_limit(self.worker_config.adaptive_limit.clone())
        .with_cost_hold(self.worker_config.cost_hold.clone())
        .with_owner_disk_cache(
            self.worker_config.owner_disk_cache.clone(),
            self.worker_config.owner_disk_cache_min_events,
        )
        .with_owner_entity_sql(self.worker_config.owner_entity_sql);
        #[cfg(feature = "wasm-activities")]
        if let Some(store) = self.wasm_store {
            registry = registry.with_wasm_activities(
                store,
                self.wasm_bindings,
                self.wasm_module_registrations,
            );
        }
        (
            registry,
            self.dags,
            self.workflow_schedules,
            self.worker_config,
        )
    }
}
