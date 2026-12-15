//! The `Default` and `Debug` impls of the builder and its built set.

use crate::batch_start::BatchStartConfig;

use super::defaults::{
    DEFAULT_MAX_ACTIVITY_INPUT_BYTES, DEFAULT_MAX_ACTIVITY_RESULT_BYTES,
    DEFAULT_MAX_SIGNAL_PAYLOAD_BYTES, DEFAULT_MAX_WORKFLOW_INPUT_BYTES,
    DEFAULT_PAYLOAD_OFFLOAD_THRESHOLD,
};
use super::worker_config::WorkerConfig;
use super::{BuiltHarvest, HarvestBuilder};

impl Default for HarvestBuilder {
    fn default() -> Self {
        Self {
            workflows: Vec::new(),
            activities: Vec::new(),
            dags: Vec::new(),
            workflow_schedules: Vec::new(),
            auto_registered_dag_workflows: Vec::new(),
            query_handlers: Vec::new(),
            update_handlers: Vec::new(),
            signal_handlers: Vec::new(),
            worker_config: WorkerConfig::default(),
            state: std::collections::HashMap::new(),
            telemetry: None,
            retention: crate::retention::RetentionConfig::default(),
            history_archiver: None,
            partition_archiver: None,
            activity_interceptors: Vec::new(),
            payload_codecs: crate::payload_codec::PayloadCodecs::default(),
            payload_store: None,
            payload_offload_threshold: DEFAULT_PAYLOAD_OFFLOAD_THRESHOLD,
            history_policy: crate::context::WorkflowHistoryPolicy::default(),
            max_workflow_execution_timeout: None,
            max_workflow_chain_timeout: None,
            max_workflow_history_events: None,
            max_activity_input_bytes: DEFAULT_MAX_ACTIVITY_INPUT_BYTES,
            max_activity_result_bytes: DEFAULT_MAX_ACTIVITY_RESULT_BYTES,
            max_signal_payload_bytes: DEFAULT_MAX_SIGNAL_PAYLOAD_BYTES,
            max_workflow_input_bytes: DEFAULT_MAX_WORKFLOW_INPUT_BYTES,
            max_current_details_bytes: crate::context::DEFAULT_CURRENT_DETAILS_CAP_BYTES,
            workflow_log_policy: None,
            max_workflow_start_delay: None,
            unknown_target_grace_window: None,
            batch_start_config: BatchStartConfig::default(),
            load_shed: crate::load_shed::LoadShedConfig::new(),
            ramp_guard: crate::ramp_guard::RampGuardConfig::default(),
            completion_triggers: Vec::new(),
            max_workflow_attempts: None,
            usage_window_ceiling: None,
            usage_max_groups: None,
            completion_callback_config:
                crate::completion_callback::CompletionCallbackBuilderConfig::default(),
            audit_export_config: crate::audit_export::AuditExportBuilderConfig::default(),
            write_ledger: None,
            start_idempotency_window: None,
            #[cfg(feature = "wasm-activities")]
            wasm_bindings: std::collections::HashMap::new(),
            #[cfg(feature = "wasm-activities")]
            wasm_store: None,
            #[cfg(feature = "wasm-activities")]
            wasm_module_registrations: Vec::new(),
            #[cfg(feature = "wasm-activities")]
            wasm_trust: crate::wasm_signing::WasmTrustConfig::default(),
        }
    }
}

impl std::fmt::Debug for HarvestBuilder {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("HarvestBuilder")
            .field("workflow_count", &self.workflows.len())
            .field("activity_count", &self.activities.len())
            .field("dag_count", &self.dags.len())
            .field("workflow_schedule_count", &self.workflow_schedules.len())
            .field(
                "auto_registered_dag_workflow_count",
                &self.auto_registered_dag_workflows.len(),
            )
            .field("query_handler_count", &self.query_handlers.len())
            .field("update_handler_count", &self.update_handlers.len())
            .field("signal_handler_count", &self.signal_handlers.len())
            .field("worker_config", &self.worker_config)
            .field("state_count", &self.state.len())
            .field("telemetry_configured", &self.telemetry.is_some())
            .field("retention", &self.retention)
            .field("payload_codecs", &"configured")
            .field("history_policy", &self.history_policy)
            .field(
                "max_workflow_execution_timeout",
                &self.max_workflow_execution_timeout,
            )
            .field(
                "max_workflow_chain_timeout",
                &self.max_workflow_chain_timeout,
            )
            .field(
                "max_workflow_history_events",
                &self.max_workflow_history_events,
            )
            .field("max_activity_input_bytes", &self.max_activity_input_bytes)
            .field("max_activity_result_bytes", &self.max_activity_result_bytes)
            .field("max_signal_payload_bytes", &self.max_signal_payload_bytes)
            .field("max_workflow_input_bytes", &self.max_workflow_input_bytes)
            .field("max_workflow_start_delay", &self.max_workflow_start_delay)
            .field(
                "unknown_target_grace_window",
                &self.unknown_target_grace_window,
            )
            .field("batch_start_config", &self.batch_start_config)
            .field("load_shed", &self.load_shed)
            .field("ramp_guard", &self.ramp_guard)
            .field("max_workflow_attempts", &self.max_workflow_attempts)
            .field("usage_window_ceiling", &self.usage_window_ceiling)
            .field("usage_max_groups", &self.usage_max_groups)
            .field(
                "completion_callback_default_target_count",
                &self.completion_callback_config.default_targets.len(),
            )
            .field(
                "audit_export_enabled",
                &self.audit_export_config.is_enabled(),
            )
            .field("write_ledger_enabled", &self.write_ledger.is_some())
            .finish_non_exhaustive()
    }
}

impl std::fmt::Debug for BuiltHarvest {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("BuiltHarvest")
            .field("workflow_count", &self.workflows.len())
            .field("activity_count", &self.activities.len())
            .field("dag_count", &self.dags.len())
            .field("workflow_schedule_count", &self.workflow_schedules.len())
            .field("query_handler_count", &self.query_handlers.len())
            .field("update_handler_count", &self.update_handlers.len())
            .field("signal_handler_count", &self.signal_handlers.len())
            .field("worker_config", &self.worker_config)
            .field("state_count", &self.state.len())
            .field("telemetry", &self.telemetry)
            .field("retention", &self.retention)
            .field("payload_codecs", &"configured")
            .field("history_policy", &self.history_policy)
            .field(
                "max_workflow_execution_timeout",
                &self.max_workflow_execution_timeout,
            )
            .field(
                "max_workflow_chain_timeout",
                &self.max_workflow_chain_timeout,
            )
            .field(
                "max_workflow_history_events",
                &self.max_workflow_history_events,
            )
            .field("max_activity_input_bytes", &self.max_activity_input_bytes)
            .field("max_activity_result_bytes", &self.max_activity_result_bytes)
            .field("max_signal_payload_bytes", &self.max_signal_payload_bytes)
            .field("max_workflow_input_bytes", &self.max_workflow_input_bytes)
            .field("max_current_details_bytes", &self.max_current_details_bytes)
            .field("workflow_log_policy", &self.workflow_log_policy)
            .field("max_workflow_start_delay", &self.max_workflow_start_delay)
            .field(
                "unknown_target_grace_window",
                &self.unknown_target_grace_window,
            )
            .field("batch_start_config", &self.batch_start_config)
            .field("load_shed", &self.load_shed)
            .field("ramp_guard", &self.ramp_guard)
            .field("max_workflow_attempts", &self.max_workflow_attempts)
            .field("usage_window_ceiling", &self.usage_window_ceiling)
            .field("usage_max_groups", &self.usage_max_groups)
            .field(
                "completion_callback_default_target_count",
                &self.completion_callback_config.default_targets.len(),
            )
            .field(
                "audit_export_enabled",
                &self.audit_export_config.is_enabled(),
            )
            .field("write_ledger_enabled", &self.write_ledger.is_some())
            .finish_non_exhaustive()
    }
}
