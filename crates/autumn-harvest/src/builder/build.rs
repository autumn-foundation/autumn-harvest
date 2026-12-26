//! `HarvestBuilder::build` and `try_build`, with the history cap warnings.

use std::sync::Arc;

use crate::context::WorkflowHistoryPolicy;

use super::error::HarvestBuilderError;
#[cfg(feature = "db")]
use super::validate_activities::warn_if_heartbeat_outruns_fleet_liveness;
use super::validate_activities::{
    activities_without_timeout, validate_activity_rate_limits, validate_concurrency_keys,
    validate_local_activity_timeouts, warn_on_activities_without_timeout,
};
#[cfg(feature = "wasm-activities")]
use super::validate_activities::{
    install_wasm_trust_policy, validate_wasm_activity_name_collisions,
};
use super::validate_dags::{
    validate_classic_dags_have_no_compensators, validate_classic_dags_have_no_signal_gates,
    validate_completion_triggers, validate_dag_definitions_compile, validate_dag_schedules,
    validate_dag_workflow_name_collisions, validate_dags_do_not_use_local_activities,
};
use super::validate_workflows::{
    validate_all_writable_shards, validate_retention_overrides,
    validate_workflow_concurrency_limits, validate_workflow_duration_fields,
    validate_workflow_schedules, validate_workflow_throttle_policies,
};
use super::{BuiltHarvest, HarvestBuilder};

/// Log a warning when a history cap undercuts the soft `continue_as_new`
/// threshold (issue #1804).
///
/// A cap at or below the threshold fails runs before `should_continue_as_new`
/// turns true. A warning point at or below the threshold pages healthy runs.
/// These are warnings, not errors: a small cap is a valid choice in tests.
fn warn_if_history_cap_preempts_continue_as_new(policy: WorkflowHistoryPolicy) {
    if history_cap_preempts_continue_as_new(policy) {
        tracing::warn!(
            event_hard_cap = ?policy.event_hard_cap(),
            continue_as_new_threshold = policy.continue_as_new_threshold(),
            "history_event_hard_cap is at or below history_continue_as_new_threshold; \
             runs fail at the cap before should_continue_as_new turns true"
        );
    } else if history_warning_precedes_continue_as_new(policy) {
        tracing::warn!(
            history_bloat_warn_threshold = ?policy.history_bloat_warn_threshold(),
            continue_as_new_threshold = policy.continue_as_new_threshold(),
            "the history-bloat warning fires at or below history_continue_as_new_threshold; \
             healthy runs warn before should_continue_as_new turns true"
        );
    }
}

/// `true` when the history-bloat warning fires at or below the soft threshold
/// (issue #1804).
///
/// A tie counts. `should_continue_as_new` turns true only past the threshold,
/// so a warning at the threshold pages a run that has not yet been told to
/// rotate. Under the defaults the warning sits at 10,240, above 10,000.
pub(super) fn history_warning_precedes_continue_as_new(policy: WorkflowHistoryPolicy) -> bool {
    policy
        .history_bloat_warn_threshold()
        .is_some_and(|threshold| threshold <= policy.continue_as_new_threshold())
}

/// `true` when the event hard cap fires before the soft threshold can.
pub(super) fn history_cap_preempts_continue_as_new(policy: WorkflowHistoryPolicy) -> bool {
    policy
        .event_hard_cap()
        .is_some_and(|cap| cap <= policy.continue_as_new_threshold())
}

impl HarvestBuilder {
    /// The audit webhook URL, when the write ledger sink posts to it too
    /// (issue #3074).
    ///
    /// Two streams on one URL would reach one receiver that dedupes on the
    /// seq. The ledger seq and the audit seq each start at 1, so a receiver
    /// that ignores the stream header would drop records of one stream.
    fn ledger_sink_shares_the_audit_webhook(&self) -> Option<&str> {
        let audit = self.audit_export_config.webhook_url.as_deref()?;
        let ledger = self
            .write_ledger
            .as_deref()
            .and_then(crate::write_ledger::WriteLedgerConfig::export)?;
        (ledger.sink().endpoint() == Some(audit)).then_some(audit)
    }

    /// The audit export options of this builder.
    #[must_use]
    pub const fn audit_export_config(&self) -> &crate::audit_export::AuditExportBuilderConfig {
        &self.audit_export_config
    }

    /// Check the duration fields of each workflow, as [`Self::try_build`]
    /// does.
    ///
    /// A backend that never calls `try_build` calls this instead, so a
    /// duration past [`super::MAX_WORKFLOW_DURATION`] fails its start too.
    ///
    /// # Errors
    ///
    /// Returns [`HarvestBuilderError::UnrepresentableWorkflowDuration`] for
    /// the first field past the ceiling.
    pub fn validate_workflow_durations(&self) -> Result<(), HarvestBuilderError> {
        validate_workflow_duration_fields(&self.workflows)
    }

    /// Refuse a plain workflow schedule with `all_writable_shards`, as
    /// [`Self::try_build`] does.
    ///
    /// A backend that never calls `try_build` calls this instead. So the
    /// same schedule fails its start on each backend.
    ///
    /// # Errors
    ///
    /// Returns [`HarvestBuilderError::AllWritableShardsUnsupported`] for the
    /// first such schedule.
    pub fn validate_all_writable_shards(&self) -> Result<(), HarvestBuilderError> {
        self.workflow_schedules
            .iter()
            .try_for_each(validate_all_writable_shards)
    }

    /// Check that each completion trigger names registered workflows, as
    /// [`Self::try_build`] does.
    ///
    /// A backend that never calls `try_build` calls this instead, so an
    /// unknown source or target fails its start too.
    ///
    /// # Errors
    ///
    /// Returns the [`HarvestBuilderError`] that `try_build` returns for the
    /// first trigger with an unknown workflow.
    pub fn validate_completion_triggers(&self) -> Result<(), HarvestBuilderError> {
        validate_completion_triggers(
            &self.completion_triggers,
            &self.workflows,
            &self.auto_registered_dag_workflows,
        )
    }

    /// Check the `audit_export_*` options, as [`Self::try_build`] does.
    ///
    /// A backend that never calls `try_build` calls this instead, so a bad
    /// sink fails its start too.
    ///
    /// # Errors
    ///
    /// Returns the [`HarvestBuilderError`] that `try_build` returns for the
    /// same options.
    pub fn validate_audit_export(&self) -> Result<(), HarvestBuilderError> {
        if let Err((url, rejection)) = self.audit_export_config.validate_webhook_url() {
            return Err(HarvestBuilderError::AuditSinkRejected { url, rejection });
        }
        if self.audit_export_config.webhook_is_missing_a_secret() {
            return Err(HarvestBuilderError::AuditSinkSecretMissing);
        }
        if let Some(key) = self
            .audit_export_config
            .chain_key
            .iter()
            .chain(&self.audit_export_config.chain_accept_keys)
            .find(|key| key.as_bytes().len() < crate::audit_chain::MIN_CHAIN_KEY_BYTES)
        {
            return Err(HarvestBuilderError::AuditChainKeyTooShort {
                len: key.as_bytes().len(),
                min: crate::audit_chain::MIN_CHAIN_KEY_BYTES,
            });
        }
        if let Some(url) = self.ledger_sink_shares_the_audit_webhook() {
            return Err(HarvestBuilderError::LedgerSinkSharesAuditWebhook {
                url: crate::audit_export::redact_webhook_url(url),
            });
        }
        Ok(())
    }

    /// Finalize the builder into a reusable harvest registration set.
    ///
    /// # Panics
    ///
    /// Panics when retention settings are invalid. Prefer [`Self::try_build`]
    /// if you want startup errors instead.
    #[must_use]
    #[expect(
        clippy::expect_used,
        reason = "documented panic: `try_build` returns the error"
    )]
    pub fn build(self) -> BuiltHarvest {
        self.try_build()
            .expect("HarvestBuilder::build failed validation")
    }

    /// Finalize the builder into a reusable harvest registration set.
    ///
    /// # Errors
    ///
    /// Returns [`HarvestBuilderError`] on invalid retention settings. It also
    /// fails when activities that share a `concurrency_key` declare different
    /// `max_concurrent` values. It fails when a [`WorkflowSchedule`] names a
    /// workflow that is not registered on this builder.
    #[allow(clippy::too_many_lines)]
    pub fn try_build(self) -> Result<BuiltHarvest, HarvestBuilderError> {
        self.retention
            .validate()
            .map_err(HarvestBuilderError::InvalidRetention)?;
        // Issue #2009: a straggler delete removes orphan rows that no export
        // holds, so the pair would lose history with an archiver set.
        if self.partition_archiver.is_some()
            && self.retention.partitions.straggler_grace_secs.is_some()
        {
            return Err(HarvestBuilderError::InvalidRetention(
                "partitions.straggler_grace_secs cannot be set with a partition archiver: \
                 a straggler delete removes rows that no export holds"
                    .to_string(),
            ));
        }
        validate_retention_overrides(
            &self.retention,
            &self.workflows,
            &self.auto_registered_dag_workflows,
        )?;

        if self.worker_config.worker_heartbeat_interval.is_zero() {
            return Err(HarvestBuilderError::InvalidWorkerConfig(
                "worker_heartbeat_interval must be greater than zero".to_string(),
            ));
        }
        if self.worker_config.gauge_sample_interval.is_zero() {
            return Err(HarvestBuilderError::InvalidWorkerConfig(
                "gauge_sample_interval must be greater than zero".to_string(),
            ));
        }
        // Issue #804: surface a cadence the fleet-wide
        // capability-miss liveness window cannot vouch for. Never rejects — an
        // already-deployed slow fleet must keep booting.
        #[cfg(feature = "db")]
        warn_if_heartbeat_outruns_fleet_liveness(self.worker_config.worker_heartbeat_interval);

        validate_concurrency_keys(&self.activities)?;
        validate_workflow_concurrency_limits(&self.workflows)?;
        validate_workflow_throttle_policies(&self.workflows)?;
        validate_workflow_duration_fields(&self.workflows)?;
        validate_dag_workflow_name_collisions(
            &self.workflows,
            &self.auto_registered_dag_workflows,
        )?;
        validate_workflow_schedules(
            &self.workflow_schedules,
            &self.workflows,
            &self.auto_registered_dag_workflows,
        )?;
        validate_completion_triggers(
            &self.completion_triggers,
            &self.workflows,
            &self.auto_registered_dag_workflows,
        )?;
        validate_local_activity_timeouts(
            &self.activities,
            self.worker_config.max_local_activity_start_to_close,
        )?;
        validate_dag_definitions_compile(&self.dags)?;
        validate_dags_do_not_use_local_activities(&self.dags, &self.activities)?;
        validate_classic_dags_have_no_signal_gates(&self.dags)?;
        validate_classic_dags_have_no_compensators(&self.dags)?;
        validate_dag_schedules(&self.dags)?;
        validate_activity_rate_limits(&self.activities)?;
        if let Some(hold) = &self.worker_config.cost_hold {
            hold.validate(&self.activities)
                .map_err(HarvestBuilderError::InvalidWorkerConfig)?;
        }
        #[cfg(feature = "wasm-activities")]
        validate_wasm_activity_name_collisions(&self.wasm_bindings, &self.activities)?;
        #[cfg(feature = "wasm-activities")]
        install_wasm_trust_policy(
            &self.wasm_trust,
            &self.wasm_module_registrations,
            self.wasm_store.as_deref(),
        )?;
        if let Err((url, rejection)) = self.completion_callback_config.validate_default_targets() {
            return Err(HarvestBuilderError::CallbackTargetRejected { url, rejection });
        }
        self.validate_audit_export()?;

        warn_if_history_cap_preempts_continue_as_new(self.history_policy);

        if let Some(ceiling) = self.max_workflow_history_events {
            let threshold = self.history_policy.continue_as_new_threshold();
            if ceiling <= threshold {
                return Err(HarvestBuilderError::HistoryCeilingBelowSoftThreshold {
                    ceiling,
                    threshold,
                });
            }
        }

        // Issue #1808: warn about each activity type that has no timeout.
        // A WASM guest has a runtime wall-clock ceiling. Skip WASM activity types.
        let unbounded = activities_without_timeout(&self.activities);
        #[cfg(feature = "wasm-activities")]
        let unbounded: Vec<&str> = unbounded
            .into_iter()
            .filter(|name| !self.wasm_bindings.contains_key(*name))
            .collect();
        warn_on_activities_without_timeout(
            &unbounded,
            self.worker_config.default_activity_start_to_close,
        );

        let usage_window_ceiling = self.resolved_usage_window_ceiling();
        let usage_max_groups = self.resolved_usage_max_groups();
        let mut worker_config = self.worker_config;
        let max_workflow_start_delay = self
            .max_workflow_start_delay
            .unwrap_or(worker_config.max_workflow_start_delay);
        worker_config.max_workflow_start_delay = max_workflow_start_delay;

        let unknown_target_grace_window = self
            .unknown_target_grace_window
            .unwrap_or(worker_config.unknown_target_grace_window);
        worker_config.unknown_target_grace_window = unknown_target_grace_window;

        let telemetry_arc = Arc::new(self.telemetry.unwrap_or_default());
        let payload_offloader = self.payload_store.clone().map(|store| {
            Arc::new(crate::payload_store::PayloadOffloader::new(
                store,
                self.payload_offload_threshold,
                telemetry_arc.metrics.clone(),
            ))
        });
        Ok(BuiltHarvest {
            defer_audit_export_install: false,
            workflows: self.workflows,
            activities: self.activities,
            dags: self.dags,
            workflow_schedules: self.workflow_schedules,
            query_handlers: self.query_handlers,
            update_handlers: self.update_handlers,
            signal_handlers: self.signal_handlers,
            worker_config,
            state: self.state,
            telemetry: telemetry_arc,
            retention: self.retention,
            history_archiver: self.history_archiver,
            partition_archiver: self.partition_archiver,
            activity_interceptors: self.activity_interceptors,
            payload_codecs: self.payload_codecs.clone(),
            payload_offloader,
            history_policy: self.history_policy,
            max_workflow_execution_timeout: self.max_workflow_execution_timeout,
            max_workflow_chain_timeout: self.max_workflow_chain_timeout,
            max_workflow_history_events: self.max_workflow_history_events,
            max_activity_input_bytes: self.max_activity_input_bytes,
            max_activity_result_bytes: self.max_activity_result_bytes,
            max_signal_payload_bytes: self.max_signal_payload_bytes,
            max_workflow_input_bytes: self.max_workflow_input_bytes,
            max_current_details_bytes: self.max_current_details_bytes,
            workflow_log_policy: self.workflow_log_policy,
            max_workflow_start_delay,
            unknown_target_grace_window,
            batch_start_config: self.batch_start_config,
            load_shed: self.load_shed,
            ramp_guard: self.ramp_guard,
            completion_triggers: self.completion_triggers,
            max_workflow_attempts: self.max_workflow_attempts,
            usage_window_ceiling,
            usage_max_groups,
            completion_callback_config: self.completion_callback_config,
            audit_export_config: self.audit_export_config,
            write_ledger: self.write_ledger,
            start_idempotency_window: self
                .start_idempotency_window
                .unwrap_or(crate::start_idempotency::DEFAULT_START_IDEMPOTENCY_WINDOW),
            #[cfg(feature = "wasm-activities")]
            wasm_bindings: self.wasm_bindings,
            #[cfg(feature = "wasm-activities")]
            wasm_store: self.wasm_store,
            #[cfg(feature = "wasm-activities")]
            wasm_module_registrations: self.wasm_module_registrations,
        })
    }
}
