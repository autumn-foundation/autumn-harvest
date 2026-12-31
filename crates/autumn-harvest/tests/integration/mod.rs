#![allow(dead_code)]

#[cfg(feature = "db")]
mod active_workflow_gauge_tests;
#[cfg(feature = "db")]
mod activity_cap_override_db_tests;
#[cfg(feature = "db")]
mod activity_claim_epoch_tests;
mod activity_default_floor_tests;
#[cfg(feature = "testing")]
mod activity_default_override_db_tests;
#[cfg(feature = "db")]
mod activity_default_timeout_tests;
#[cfg(feature = "db")]
mod activity_earlier_starts_db_tests;
#[cfg(feature = "db")]
mod activity_enqueue_batch_perf;
mod activity_failure_tests;
#[cfg(feature = "db")]
mod activity_history_read_tests;
#[cfg(feature = "db")]
mod activity_info_tests;
mod activity_interceptor_tests;
mod activity_outcome_metrics_tests;
#[cfg(feature = "db")]
mod activity_pause_tests;
mod activity_progress_db_tests;
mod activity_side_effect_schema_tests;
#[cfg(feature = "db")]
mod activity_timeout_retry_tests;
mod adaptive_limit_tests;
mod admission_gate_authoritative_tests;
mod admission_gate_tests;
mod agent_code_journal_docs;
mod alert_pack_docs;
#[cfg(feature = "db")]
mod append_only_guard_tests;
mod assay_rerun_docs;
#[cfg(feature = "atomicity-spike")]
mod atomicity_spike_tests;
#[cfg(feature = "db")]
mod audit_chain_tests;
mod audit_export_docs;
#[cfg(feature = "db")]
mod audit_export_tests;
#[cfg(feature = "db")]
mod audit_log_unexported_idx_write_cost_perf;
mod audit_tests;
#[cfg(feature = "db")]
mod auto_heartbeat_tests;
mod awaitables_tests;
#[cfg(all(feature = "db", feature = "testing"))]
mod backup_verify_refs_batch_perf;
#[cfg(all(feature = "db", feature = "testing"))]
mod backup_verify_retention_batch_perf;
#[cfg(all(feature = "db", feature = "testing"))]
mod backup_verify_tests;
#[cfg(feature = "db")]
mod batch_executor_pool_exhaustion_tests;
mod benchmarks_docs;
#[cfg(feature = "db")]
mod broken_session_scan_perf;
#[cfg(feature = "db")]
mod build_reachability_fanout_perf;
#[cfg(feature = "db")]
mod build_routing_tests;
#[cfg(feature = "testing")]
mod business_day_replay_tests;
#[cfg(feature = "db")]
mod business_day_timer_tests;
mod cache_delta_load_tests;
#[cfg(feature = "db")]
mod cached_stmt_db_tests;
mod calendars_docs;
#[cfg(feature = "db")]
mod canary_tests;
mod cancellation_scope_tests;
mod cancellation_tests;
#[cfg(all(feature = "db", feature = "testing"))]
mod cancelled_wait_replay_db_tests;
#[cfg(feature = "db")]
mod capability_miss_tests;
mod capacity_bench_support;
mod capacity_docs;
#[cfg(feature = "db")]
mod census_scan_index_tests;
#[cfg(feature = "db")]
mod chain_timeout_tests;
mod chaos_catalogue_drift;
mod chaos_docs;
#[cfg(feature = "chaos")]
mod chaos_tests;
mod chaos_watchdog;
#[cfg(feature = "db")]
mod child_fanout_batch_perf;
mod child_fanout_tests;
mod child_policy_tests;
#[cfg(all(feature = "db", feature = "testing"))]
mod child_quota_cancel_db_tests;
#[cfg(feature = "db")]
mod child_timeout_tests;
mod ci_nextest_archive;
mod ci_run_coverage;
mod circuit_breaker_wiring_tests;
#[cfg(feature = "db")]
mod claim_batch_db_tests;
#[cfg(feature = "db")]
mod claim_batched_tests;
mod claim_bench_support;
#[cfg(feature = "db")]
mod claim_budget_tests;
#[cfg(feature = "db")]
mod claim_concurrency_tests;
#[cfg(feature = "db")]
mod claim_continuation_priority_tests;
#[cfg(feature = "db")]
mod claim_recheck_pipeline_db_tests;
#[cfg(feature = "db")]
mod claim_run_deadline_tests;
#[cfg(feature = "db")]
mod claim_seek_tests;
#[cfg(feature = "db")]
mod claim_slot_tests;
#[cfg(feature = "db")]
mod codec_column_coverage_tests;
#[cfg(all(feature = "db", feature = "testing"))]
mod codec_rotation_db_tests;
#[cfg(feature = "db")]
mod cold_history_read_tests;
#[cfg(feature = "db")]
mod completion_callback_outcome_batch_perf;
mod completion_callback_tests;
#[cfg(feature = "db")]
mod completion_trigger_outbox_queue_perf;
mod concurrency_key_tests;
#[cfg(feature = "db")]
mod concurrency_live_index_perf;
#[cfg(feature = "db")]
mod concurrency_live_index_tests;
mod concurrency_model_ci;
#[cfg(feature = "db")]
mod concurrency_override_db_tests;
mod concurrency_override_guard;
mod concurrency_supersede_tests;
mod contention_adaptive_atomicity_docs;
mod context_headers_tests;
#[cfg(feature = "db")]
mod cost_hold_tests;
mod coverage_nightly_wiring;
mod cross_region_dr_docs;
#[cfg(feature = "db")]
mod cross_region_dr_tests;
mod cross_shard_child_context_tests;
mod cross_shard_child_placement_unit;
#[cfg(feature = "db")]
mod cross_shard_children_tests;
#[cfg(feature = "db")]
mod cross_type_continue_as_new_tests;
mod cross_workflow_await_tests;
mod cross_workflow_cancel_tests;
#[cfg(feature = "db")]
mod cross_workflow_signal_tests;
#[cfg(feature = "db")]
mod ctx_info_tests;
mod dag_builder;
mod dag_compensation_tests;
mod dag_execution_timeout_tests;
mod dag_input_binding_tests;
mod dag_mapping_tests;
mod dag_signal_gate_tests;
#[cfg(all(feature = "testing", feature = "unified-dag-execution"))]
mod dag_unified_tests;
mod dashboard_pack_docs;
mod dead_letter_parity_tests;
mod debounce_tests;
#[cfg(feature = "debugger")]
mod debugger_tests;
#[cfg(all(feature = "db", feature = "testing"))]
mod decision_boundary_db_tests;
#[cfg(feature = "testing")]
mod decision_boundary_replay_tests;
mod decision_owner_claim_tests;
mod decision_owner_db_tests;
mod decision_owner_docs;
#[cfg(feature = "db")]
mod decision_owner_lock_modes_db_tests;
mod decision_owner_sim_db_tests;
mod decision_owner_worker_tests;
mod declarative_update_tests;
#[cfg(feature = "db")]
mod deep_backlog_fixture_tests;
#[cfg(feature = "db")]
mod deep_backlog_support;
mod delayed_start_tests;
mod det_check_tests;
mod determinism_static_analysis_docs;
mod dispatch_tests;
mod dlq_depth_counter_tests;
mod docs_guard_support;
mod drain_release_tests;
#[cfg(feature = "db")]
mod dst_differential_tests;
mod dst_world_tests;
mod durable_stream_tests;
mod e2e_bench_cell_timeout_tests;
mod e2e_bench_support;
#[cfg(feature = "db")]
mod eager_activity_start_db_tests;
#[cfg(feature = "db")]
mod entity_state_db_tests;
mod entity_tests;
mod erasure_dead_letter_db_tests;
mod erasure_hook_db_tests;
mod erasure_task_queue_db_tests;
mod erasure_trigger_target_db_tests;
#[cfg(feature = "db")]
mod event_batch_fire_scan_perf;
mod event_batch_tests;
mod event_partitioning_tests;
mod executor_span_tests;
#[cfg(feature = "testing")]
mod external_completion_tests;
mod external_outbox_pending_tests;
mod external_outbox_scan_tests;
mod fairness_key_tests;
mod fairness_key_worker_tests;
#[cfg(feature = "db")]
mod fanout_result_writer_db_tests;
mod fanout_tests;
mod fanout_tolerance_tests;
mod force_fail_tests;
mod fork_start_metric_tests;
mod fork_tests;
mod formal_models_coverage;
mod formal_trace_coverage;
mod fresh_db;
mod fuzz_nightly_wiring;
mod gauge_election_db_tests;
mod group_commit_db_tests;
mod guardrail_catalog_tests;
mod havoc_reentrancy;
mod havoc_tests;
mod history_ceiling_claim_tests;
mod history_checker;
#[cfg(feature = "db")]
mod history_crash_tests;
#[cfg(feature = "db")]
mod history_default_caps_tests;
mod host_clock_skew_tests;
mod hot_code_swap_docs;
#[cfg(all(feature = "hot-code-swap", feature = "testing"))]
mod hot_code_swap_tests;
#[cfg(feature = "testing")]
mod idempotency_tests;
mod integration_e2e;
#[cfg(feature = "db")]
mod keyed_claim_running_counts_tests;
#[cfg(feature = "db")]
mod late_signal_completion_tests;
#[cfg(feature = "db")]
mod lean_claim_db_tests;
#[cfg(feature = "db")]
mod legal_hold_tests;
#[cfg(feature = "db")]
mod lifecycle_model_props;
mod lineage_store_tests;
mod llm_budget_tests;
#[cfg(all(feature = "db", feature = "testing"))]
mod llm_ledger_tests;
#[cfg(feature = "db")]
mod llm_spend_tenant_window_perf;
mod local_attempt_settle_tests;
mod lock_order_docs;
mod lost_claim_attempt_metrics_tests;
mod macros_activity;
mod macros_collect;
#[cfg(feature = "testing")]
mod macros_compile_fail;
mod macros_dag;
#[cfg(feature = "testing")]
mod macros_query_handlers;
mod macros_webhook;
mod macros_workflow;
#[cfg(feature = "db")]
mod mesh_spend_window_perf;
mod metrics_coverage;
mod metrics_integration;
mod metrics_rs_adapter;
#[cfg(feature = "db")]
mod migrate_tests;
mod migrating_from_temporal_docs;
mod migration_hygiene;
mod migration_lock_safety;
#[cfg(feature = "db")]
mod mixed_suspension_tests;
#[cfg(feature = "db")]
mod mixed_suspension_timer_batch_perf;
#[cfg(feature = "db")]
mod mutex_lease_reclaim_perf;
#[cfg(feature = "db")]
mod mutex_terminal_sweep_db_tests;
#[cfg(feature = "db")]
mod mutex_tests;
#[cfg(feature = "db")]
mod mutex_waiter_holder_scan_perf;
mod nd_block_tests;
#[cfg(feature = "db")]
mod notify_post_commit_tests;
#[cfg(feature = "db")]
mod notify_stage_probe_tests;
mod otel_semconv_docs;
mod otel_workflow_semconv_docs;
mod owner_decider_tests;
mod owner_disk_cache_db_tests;
mod owner_entity_sql_db_tests;
mod owner_failover_tests;
mod owner_wake_db_tests;
mod owner_wake_worker_tests;
mod panic_containment_tests;
#[cfg(feature = "db")]
mod parent_close_cascade_unfinished_handlers_perf;
mod partition_archive_tests;
mod partitioned_events_docs;
mod pause_tests;
#[cfg(feature = "testing")]
mod payload_cap_tests;
#[cfg(feature = "db")]
mod payload_depth_tests;
#[cfg(feature = "db")]
mod payload_offload_db_tests;
#[cfg(feature = "testing")]
mod payload_offload_replay_tests;
mod payload_orphan_sweep_tests;
mod performance_docs;
#[cfg(feature = "db")]
mod pg_stats_snapshot;
#[cfg(feature = "db")]
mod pg_timeouts_tests;
#[cfg(feature = "db")]
mod poison_pill_reclaim_perf;
mod poison_pill_tests;
#[cfg(feature = "db")]
mod poll_capacity_gate_tests;
mod priority_tests;
#[cfg(feature = "testing")]
mod publish_progress_tests;
mod query_deadlock;
mod query_terminal_tests;
mod query_tests;
#[cfg(feature = "db")]
mod queue_age_gauge_perf;
#[cfg(feature = "db")]
mod queue_depth_bound_tests;
mod queue_fairness_tests;
mod queue_pause_success_metric_tests;
mod queue_pause_tests;
mod quota_enforcement_tests;
mod quota_history_bytes_perf_tests;
mod quota_lock_ordering_tests;
#[cfg(feature = "db")]
mod quota_override_db_tests;
mod quota_override_guard;
mod quota_reconcile_candidate_bound_tests;
mod quota_reconcile_candidate_scan_perf_tests;
mod quota_reconcile_tests;
mod quota_supersede_ordering_tests;
#[cfg(feature = "db")]
mod ramp_guard_tests;
mod rate_limit_bucket_gc_tests;
mod rate_limit_key_tests;
#[cfg(feature = "db")]
mod rebalance_markers_db_tests;
mod redrive_activity_resume_db_tests;
mod redrive_tests;
mod redundant_prefix_index_tests;
mod release_pr_ci;
#[cfg(all(feature = "testing", feature = "db"))]
mod remote_task_db_tests;
#[cfg(feature = "testing")]
mod remote_task_tests;
#[cfg(all(feature = "testing", feature = "db"))]
mod replay_canary_tests;
#[cfg(feature = "testing")]
mod replay_drift_tests;
#[cfg(feature = "fuzzing")]
mod replay_fuzz_seeds;
mod replay_positioning_docs;
mod replay_tests;
#[cfg(feature = "testing")]
mod replay_verifier_tests;
#[cfg(all(feature = "testing", feature = "db"))]
mod replayer_integration_tests;
#[cfg(feature = "testing")]
mod replayer_tests;
#[cfg(feature = "db")]
mod resident_hit_rate_db_tests;
#[cfg(feature = "db")]
mod resident_outcome_tests;
mod retention_archive_codec_tests;
mod retention_candidate_scan_index_tests;
mod retention_overrides_tests;
mod retention_reclaim_support;
mod retention_summary_tests;
mod retry_after_tests;
mod retry_budget_tests;
mod retry_chain_routing_tests;
mod retry_clock_skew_tests;
mod retry_now_tests;
#[cfg(feature = "db")]
mod retry_override_db_tests;
mod retry_override_guard;
#[cfg(feature = "db")]
mod round_trip_pipeline_db_tests;
#[cfg(feature = "db")]
mod row_guard_plan_db_tests;
mod run_defaults_chain_guard;
#[cfg(feature = "db")]
mod run_defaults_chain_tests;
#[cfg(feature = "db")]
mod run_defaults_db_tests;
#[cfg(feature = "db")]
mod run_defaults_start_paths_tests;
mod run_defaults_timeout_guard;
mod runtime_parameter_inventory_docs;
mod safety_report_docs;
mod saga_tests;
mod sandbox_activities_docs;
mod scanner_lease_tests;
mod scanner_liveness_tests;
mod scanner_tick_db_tests;
mod schedule_decisions;
mod schedule_fields_parity_tests;
mod schedule_override_db_tests;
mod schedule_override_parity_tests;
mod schedule_override_reshard_db_tests;
mod schedule_runs_tests;
mod schedule_to_close_tests;
mod schedule_update_tests;
#[cfg(all(feature = "testing", feature = "db"))]
mod scheduled_time_tests;
mod scheduler_auto_pause_tests;
mod scheduler_bounded_runs_tests;
#[cfg(all(feature = "testing", feature = "db"))]
mod scheduler_carryover_tests;
mod scheduler_catchup_tests;
#[cfg(feature = "db")]
mod scheduler_ha_tests;
#[cfg(feature = "db")]
mod scheduler_overdue_pass_perf;
#[cfg(feature = "db")]
mod scheduler_overdue_tests;
#[cfg(feature = "db")]
mod scheduler_registration_pass_perf;
#[cfg(feature = "db")]
mod scheduler_registration_tests;
#[cfg(feature = "db")]
mod seal_metrics_tests;
mod security;
#[cfg(feature = "db")]
mod shard_database_sweep_tests;
#[cfg(feature = "db")]
mod shard_placement_by_id_tests;
#[cfg(all(feature = "db", feature = "testing"))]
mod shard_rebalance_db_tests;
mod shard_rebalance_unit;
#[cfg(feature = "db")]
mod sharded_runtime_tests;
mod sharding_unit;
mod signal_tests;
#[cfg(feature = "db")]
mod signal_with_start_tests;
mod sla_breach_tests;
mod sla_parity_tests;
mod slo_pack_docs;
mod slot_tuner_tests;
#[cfg(all(feature = "db", feature = "testing"))]
mod small_primitives_db_tests;
#[cfg(feature = "testing")]
mod small_primitives_tests;
mod speculative_execution_docs;
mod sqlite_feasibility_docs;
mod sqlite_portable_activity_tests;
mod standalone_activity_docs;
#[cfg(feature = "db")]
mod standalone_activity_overhead_perf;
mod standalone_activity_support;
#[cfg(feature = "db")]
mod start_duplicate_codec_failure_tests;
#[cfg(feature = "db")]
mod start_idempotency_tests;
#[cfg(feature = "db")]
mod start_pipeline_db_tests;
#[cfg(feature = "db")]
mod start_source_tests;
#[cfg(feature = "db")]
mod sticky_default_tests;
mod sticky_routing_tests;
#[cfg(feature = "db")]
mod stored_dag_store_db_tests;
#[cfg(feature = "db")]
mod stream_append_count_perf;
mod supply_chain_ci;
#[cfg(feature = "db")]
mod table_split_db_tests;
mod telemetry_span_tests;
#[cfg(feature = "db")]
mod tenant_cell_isolation_tests;
mod tenant_isolation_docs;
#[cfg(feature = "db")]
mod tenant_propagation_tests;
#[cfg(feature = "db")]
mod terminal_task_gc_tests;
#[cfg(feature = "db")]
mod terminal_write_ownership_tests;
#[cfg(feature = "db")]
mod test_postgres;
#[cfg(feature = "db")]
mod throttle_bucket_prelock_batch_perf;
#[cfg(feature = "db")]
mod throttle_due_scan_perf;
#[cfg(feature = "db")]
mod throttle_tests;
#[cfg(feature = "db")]
mod throwaway_db;
#[cfg(feature = "db")]
mod timeout_refill_shared_page_perf;
#[cfg(feature = "db")]
mod timer_pending_exec_lookup_perf;
#[cfg(all(feature = "db", feature = "pq-tls", feature = "testing"))]
mod tls_policy_db_tests;
// The recorder is used by the chaos suite only. Its unit tests run in
// every build, so the exporter is checked on each PR (issue #2003).
#[cfg_attr(not(feature = "chaos"), allow(dead_code))]
mod tla_trace;
#[cfg(feature = "db")]
mod transactional_activity_tests;
#[cfg(feature = "db")]
mod transactional_start_tests;
#[cfg(feature = "db")]
mod triage_tests;
#[cfg(feature = "db")]
mod tx_conflict_retry_tests;
mod typed_snapshot_docs;
mod typed_snapshot_spike_tests;
#[cfg(feature = "db")]
mod typed_stub_deferred_admission_tests;
#[cfg(feature = "db")]
mod typed_stubs_tests;
mod typed_workflow_failure_tests;
mod updt_with_start_tests;
#[cfg(all(feature = "db", feature = "testing"))]
mod upgrade_check_db_tests;
#[cfg(feature = "testing")]
mod upgrade_check_tests;
mod usage_report_activity_lookback_tests;
mod verus_proofs_coverage;
#[cfg(feature = "wasm-activities")]
mod wasm_activities_tests;
mod webhook_trigger_tests;
#[cfg(feature = "db")]
mod with_start_shared_tests;
#[cfg(feature = "db")]
mod worker_sampler_cadence_perf;
#[cfg(feature = "db")]
mod worker_saturation_metrics_tests;
mod worker_session_tests;
#[cfg(feature = "db")]
mod worker_task_stats_prune_perf;
mod workflow_backoff_requeue_tests;
#[cfg(feature = "db")]
mod workflow_handle_tests;
#[cfg(feature = "db")]
mod workflow_id_targeted_tests;
mod workflow_log_counts_tests;
mod workflow_logger_tests;
mod workflow_logs_tests;
mod workflow_mutation_tests;
#[cfg(feature = "db")]
mod workflow_pause_claim_recheck_tests;
#[cfg(feature = "db")]
mod workflow_reachability_samples_tests;
mod workflow_retry_tests;
mod workflow_schedule_override_db_tests;
mod workflow_schema_contract_tests;
mod workflow_sim_ingest_tests;
#[cfg(feature = "testing")]
mod workflow_sim_tests;
mod workflow_task_key_gate_db_tests;
mod workflow_task_timeout_tests;
#[cfg(feature = "testing")]
mod workflow_test_env_mid_run_tests;
#[cfg(feature = "testing")]
mod workflow_test_env_tests;
#[cfg(feature = "db")]
mod write_ledger_export_db_tests;
mod xtask_bin;
