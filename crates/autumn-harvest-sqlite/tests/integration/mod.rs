#![allow(dead_code)]

// Single integration-test binary for `autumn-harvest-sqlite`. Cargo compiles
// every top-level `tests/*.rs` into its own binary, each a full crate+deps link.
// One `[[test]]` target with the per-area files as `mod`s cuts CI compile time
// and disk. It mirrors the core crate's `tests/integration/mod.rs` convention.

mod activity_context;
mod activity_info_features;
mod activity_start_to_close;
mod admission;
mod append_only_guard;
mod atomicity;
mod cancel_terminate;
mod cancellable_timers;
mod composition;
mod continue_as_new;
mod cross_backend;
mod dag_workflows;
mod docs_start_contract;
mod drive_clock_refresh;
mod durability;
mod entity_checkpoint_request;
mod entity_state_projection;
mod execution_timeout;
mod external_activities;
mod fleet_fault_isolation;
mod freeze_activity_defaults;
mod history_caps;
mod history_page;
mod llm_ledger;
mod local_activities;
mod next_wake_at;
mod operator_reads;
mod overlay_log;
mod overlay_log_connector;
mod payload_caps;
mod payload_depth;
mod portable_activity;
mod portable_fixture;
mod race_activities;
mod race_buffered_signal;
mod race_fairness;
mod reopen_consistency;
mod retention;
mod retention_policy;
mod retry_policy_and_failure_fidelity;
mod reuse_policy;
mod review_fixes;
mod review_fixes_48d54b2;
mod runtime_robustness;
mod schedule_admin;
mod schedule_override_fixture;
mod schedule_overrides;
mod schedules;
mod schema_checks;
mod shared_state;
mod signal_ingest;
mod signal_timeout;
mod signal_with_start;
mod single_writer_lock;
mod statement_reuse;
mod subsecond_timer;
mod unknown_execution_id;
mod unsupported_terminal;
mod updates;
mod visibility;
mod worker_session_edges;
mod worker_sessions;
mod workflow_info_features;
mod workflow_mutex;
mod workflow_payload_depth;
mod workflow_queries;
mod workflow_retry;
