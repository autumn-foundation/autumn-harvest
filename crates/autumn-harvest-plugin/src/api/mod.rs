//! Axum management routes for Harvest workflows and DAGs.
//!
//! Each file holds one route group with its request and response bodies
//! and its helpers. `router` mounts every route. `auth` holds the admin
//! and mutation gates. `contract` holds the route and field tables of the
//! API contract. `state` holds the runtime handles that each route reads.
#![allow(clippy::literal_string_with_formatting_args)]

mod activity_ops;
mod activity_pause;
mod admin_status;
mod agent_answers;
mod agent_compensation;
mod audit_export;
mod audit_list;
mod auth;
mod awaitables;
mod backfill;
mod batch_ops;
mod batch_reset;
mod batch_start;
mod build_routing;
mod by_id;
mod calendars;
mod change_stream;
mod children;
mod circuits;
mod completion_triggers;
mod concurrency;
mod contract;
mod dag_retry;
mod dags;
mod db_access;
mod decode;
mod diagnose;
mod dlq;
mod dlq_bulk;
mod durable_stream;
mod eligibility;
mod errors;
mod event_stream;
mod external_activities;
mod external_handoffs;
mod fairness;
mod gates;
mod health;
mod history_export;
mod history_export_load;
mod lifecycle;
mod list_filters;
pub(crate) mod list_keys;
mod list_query;
mod metrics;
pub(crate) mod open_children;
mod parsing;
mod progress_stream;
mod queue_pause;
mod quotas;
mod rate_limits;
mod reserved_names;
mod reset_fork;
mod retention_replay;
mod router;
mod run_chain;
mod schedule_bodies;
mod schedule_candidate;
mod schedule_create;
mod schedule_herd;
mod schedule_pause_delete;
mod schedule_preview;
mod schedule_trigger;
mod schedule_update;
mod schedules;
mod shard_loads;
mod signal_query;
mod signal_with_start;
mod stack;
mod stalled_bloat;
mod start;
mod start_support;
mod state;
#[cfg(test)]
mod tests;
mod throttle_pacing;
mod timeline_logs;
mod tokens;
mod triage;
mod update_with_start;
mod updates;
pub(crate) mod workers;
mod workflow_bodies;
mod workflow_detail;
mod workflow_list;
mod workflow_read;

#[cfg(feature = "sqlite")]
pub(crate) use activity_ops::{
    REDRIVE_DELIVERY_ROUTE, delivery_rows, redrive_answer, redrive_audit, unknown_delivery,
};
#[cfg(feature = "sqlite")]
pub(crate) use activity_pause::{
    ActivityCatalogEntry, PauseActivityRequest, ResumeActivityRequest, activity_missing_error,
    activity_pause_audit_context, local_activity_pause_refusal, merge_activity_catalog_rows,
    resolve_activity_pause_reason, resolve_pause_operator_label,
    summarise_activity_pause_provenance, summarise_activity_resume_provenance,
};
#[cfg(feature = "sqlite")]
pub(crate) use admin_status::{EffectiveConfigResponse, codec_rotation_report};
pub use agent_answers::{ANSWER_KIND_MISMATCH, UNDECODABLE_ANSWER};
pub(crate) use agent_answers::{AnswerCaller, ExecutionAnswer, answer_execution};
#[cfg(feature = "sqlite")]
pub(crate) use agent_answers::{
    INVALID_IDEMPOTENCY_KEY, audited_route, bad_answer, decode_answer_payload, refuse_answer_kind,
};
pub use agent_compensation::INVALID_UNDO_REQUEST;
#[cfg(feature = "sqlite")]
pub(crate) use agent_compensation::{
    bad_tree_request, compensation_input, decode_tree_request, not_a_root,
};
pub(crate) use audit_list::audit_context;
#[cfg(feature = "sqlite")]
pub(crate) use audit_list::parse_audit_datetime;
pub use audit_list::run_batch_executor_once;
pub(crate) use auth::{
    AdminAuthLayers, RouteMatchers, apply_admin_auth_layers, build_route_matchers,
    classified_route, classify_route, execution_id_in_path, has_answer_form_access,
    has_harvest_admin_access, match_route, read_only_forbidden_response, require_harvest_admin,
    require_mutation_auth_by_method, requires_admin_scope,
};
pub use auth::{StandaloneAdminAuth, enforce_read_only_class, enforce_read_only_mcp_mutation};
#[cfg(feature = "sqlite")]
pub(crate) use auth::{apply_admin_auth_layers_with, auth_admin_routes};
#[cfg(feature = "webhooks")]
pub(crate) use auth::{enforce_dr_fence, run_dr_fenced};
pub(crate) use awaitables::{WorkflowAwaitablesResponse, build_awaitables_report};
#[cfg(feature = "sqlite")]
pub(crate) use awaitables::{classify_replayed_wait_set, enrich_activity_deadlines};
#[cfg(feature = "sqlite")]
pub(crate) use backfill::{BackfillShardFailure, parse_schedule_expr_with_tz};
pub(crate) use backfill::{
    ScheduleBackfillRequest, ScheduleBackfillResponse, schedule_backfill_inner,
};
#[cfg(feature = "sqlite")]
pub(crate) use batch_ops::{
    BATCH_DRY_RUN_SAMPLE_CAP, BatchOperationPreview, ListBatchOperationsQuery, ShardPreviewOutcome,
    SubmitBatchOperationRequest, SubmitBatchOperationResponse, fold_batch_shard_previews,
};
pub(crate) use build_routing::derived_ramp_id;
#[cfg(feature = "sqlite")]
pub(crate) use build_routing::fan_out_ramp_id;
pub(crate) use by_id::HEADER_EXECUTION_ID;
pub(crate) use children::encode_workflow_list_cursor_raw;
#[cfg(feature = "sqlite")]
pub(crate) use children::{
    encode_workflow_children_cursor, parse_lineage_query, parse_workflow_children_filters,
};
pub(crate) use children::{
    sort_workflow_child_rows, workflow_child_is_after_cursor, workflow_child_matches_filters,
};
pub use completion_triggers::CreateCompletionTriggerRequest;
#[cfg(feature = "sqlite")]
pub(crate) use completion_triggers::with_unrestored;
#[cfg(feature = "sqlite")]
pub(crate) use concurrency::{
    admin_concurrency_limits, concurrency_overrides, effective_admin_on_conflict,
};
pub use contract::{
    management_api_request_fields, management_api_response_fields, management_api_routes,
};
pub(crate) use dag_retry::{DagRetryFailure, retry_dag_run_inner};
#[cfg(feature = "mcp")]
pub(crate) use dags::trigger_dag_run_inner;
pub(crate) use db_access::{
    PoolConn, acquire_conn, db_conn_for_execution, db_conn_for_shard, load_execution,
};
#[cfg(feature = "mcp")]
pub(crate) use db_access::{db_conn_for_execution_with_shard, resolve_shard_best_effort};
#[cfg(feature = "sqlite")]
pub(crate) use decode::{
    RunPayloadFields, decode_run_payload_fields, decode_workflow_result_fields, sse_frame_data,
};
pub(crate) use decode::{
    audit_decoded_read, decode_error_field, decode_graph_history, decode_workflow_execution_fields,
    extension_session, read_path_decoder,
};
pub(crate) use dlq::is_form_urlencoded;
#[cfg(feature = "sqlite")]
pub(crate) use dlq::{
    DlqBulkSelector, ParsedBulkDlqRequest, RedriveApiBody, dlq_bulk_empty_filter_response,
    dlq_bulk_flash, dlq_form_redirect, parse_bulk_dlq_request, parse_bulk_replay_request,
};
#[cfg(feature = "sqlite")]
pub(crate) use dlq_bulk::{fan_out_rows, fan_out_spread_secs};
pub use eligibility::{
    EligibilityShardError, EligibilitySummary, EligibleWorkerInfo, IneligibleWorkerInfo,
    QueueEligibilityResponse, ShardEligibilityResponse, TaskEligibilityResponse,
};
#[cfg(feature = "sqlite")]
pub(crate) use eligibility::{
    EligibilityTask, EligibilityWorker, ShardFacts, assess_shard, merge_shards,
};
pub(crate) use eligibility::{
    OperatorPauseHolds, sort_reason_codes, task_intrinsic_impediment_reasons,
    task_is_activity_paused,
};
pub(crate) use errors::map_error;
#[cfg(feature = "sqlite")]
pub(crate) use errors::quota_exceeded_body;
#[cfg(feature = "sqlite")]
pub(crate) use external_activities::parse_external_token;
#[cfg(feature = "sqlite")]
pub(crate) use external_handoffs::{
    fanout_handoff_detail, fanout_handoff_list, parse_external_handoff_query,
};
#[cfg(feature = "sqlite")]
pub(crate) use fairness::merge_paused_queue_rows;
#[cfg(feature = "sqlite")]
pub(crate) use fairness::{SetFairnessWeightRequest, fairness_weight_audit_context};
#[cfg(feature = "sqlite")]
pub(crate) use history_export::{
    parse_history_batch_export_query, parse_history_export_query, parse_history_sample_export_query,
};
#[cfg(feature = "mcp")]
pub(crate) use lifecycle::cancel_workflow;
pub(crate) use lifecycle::metrics_recorder_or_noop;
#[cfg(feature = "sqlite")]
pub(crate) use list_filters::DeadLetterListQuery;
#[cfg(test)]
pub(crate) use list_filters::WorkflowChildrenCursor;
pub use list_filters::WorkflowListPage;
pub(crate) use list_filters::{
    CmpOp, KNOWN_WORKFLOW_STATES, SearchAttrPredicate, WorkflowChildrenFilters, WorkflowFilters,
};
#[cfg(feature = "sqlite")]
pub(crate) use list_filters::{
    DEFAULT_WORKFLOW_LIMIT, MAX_WORKFLOW_LIMIT, WorkflowChildResponse, WorkflowChildrenResponse,
    WorkflowSortOrder,
};
pub use list_query::explain_workflow_list;
#[cfg(feature = "sqlite")]
pub(crate) use list_query::fanout_list_json;
pub(crate) use list_query::{
    load_workflows, load_workflows_from_shards, resolve_expected_shard_pools,
};
#[cfg(feature = "sqlite")]
pub(crate) use metrics::format_prometheus_metrics;
pub(crate) use parsing::parse_execution_id;
#[cfg(feature = "sqlite")]
pub(crate) use parsing::parse_uuid;
#[cfg(feature = "sqlite")]
pub(crate) use parsing::{
    parse_reuse_policy, parse_workflow_result_wait_query, truncate_operator_reason,
};
#[cfg(feature = "sqlite")]
pub(crate) use queue_pause::{
    PauseQueueRequest, ResumeQueueRequest, held_holds_audit_reason, queue_pause_audit_context,
    resume_released_audit_reason, summarise_pause_provenance, summarise_resume_provenance,
};
#[cfg(feature = "sqlite")]
pub(crate) use quotas::{
    cached_quota_overrides, merge_quota_rows, quota_overrides_or_cache, quota_workflow_types,
};
#[cfg(feature = "sqlite")]
pub(crate) use rate_limits::{
    PacingOverrideResponse, RateLimitBucketView, RateLimitPacingOverrideRequest,
    SetRateLimitRequest, pacing_override_expiry, pacing_override_reply,
};
pub use reserved_names::{
    AGENT_ANSWER_KEY_PREFIX, AnswerRouteForm, RESERVED_SIGNAL_NAMESPACE, RESERVED_WORKFLOW_TYPE,
    RefusalAudit, ReservedSignal, ReservedWorkflowType, agent_answer_idempotency_key,
    agent_answer_key_message, answer_route, audit_refusal, is_agent_answer_key,
    refuse_reserved_signal, refuse_reserved_workflow_type, reject_agent_answer_key,
    reserved_binding_signal,
};
#[cfg(feature = "sqlite")]
pub(crate) use reset_fork::fork_error_response;
#[cfg(feature = "sqlite")]
pub(crate) use reset_fork::reset_error_response;
#[cfg(feature = "sqlite")]
pub(crate) use retention_replay::replay_canary_audit;
pub use router::harvest_api_router;
#[cfg(feature = "stored-dags")]
pub(crate) use router::pg_schedule_create;
#[cfg(feature = "sqlite")]
pub(crate) use router::{agent_routes, stored_dag_routes};
#[cfg(feature = "sqlite")]
pub(crate) use run_chain::MAX_LEGACY_CANDIDATES;
#[cfg(any(test, feature = "sqlite"))]
pub(crate) use schedule_bodies::ScheduleKind;
pub(crate) use schedule_bodies::deserialize_tristate;
#[cfg(feature = "sqlite")]
pub(crate) use schedule_bodies::{
    CreateWorkflowScheduleRequest, UpdateWorkflowScheduleRequest, requested_jitter,
};
pub(crate) use schedule_candidate::compute_schedule_preview_for;
#[cfg(feature = "sqlite")]
pub(crate) use schedule_candidate::{
    candidate_calendar_not_found, preview_calendar, schedule_preview_from_row, validate_candidate,
};
#[cfg(feature = "sqlite")]
pub(crate) use schedule_create::check_override_fields;
pub(crate) use schedule_create::create_workflow_schedule_json;
#[cfg(feature = "sqlite")]
pub(crate) use schedule_herd::{ScheduleHerdQuery, build_herd_report};
#[cfg(test)]
pub(crate) use schedule_preview::ScheduleFirePreviewEntry;
pub(crate) use schedule_preview::SchedulePreview;
#[cfg(feature = "sqlite")]
pub(crate) use schedule_preview::{
    CandidateSchedulePreviewRequest, SchedulePreviewQuery, parse_from_param,
};
#[cfg(feature = "sqlite")]
pub(crate) use schedules::build_schedule_fanout;
#[cfg(any(test, feature = "sqlite"))]
pub(crate) use schedules::schedule_remaining_runs;
#[cfg(feature = "sqlite")]
pub(crate) use schedules::validate_run_filters;
pub(crate) use schedules::{
    effective_fire_time, load_schedule_runs, remaining_runs_budget, resolve_schedule_with_shard,
};
#[cfg(feature = "mcp")]
pub(crate) use signal_query::signal_workflow;
#[cfg(feature = "sqlite")]
pub(crate) use signal_query::{WorkflowTypeHandlers, workflow_type_handlers};
#[cfg(any(feature = "webhooks", feature = "connectors"))]
pub(crate) use signal_with_start::signal_with_start_workflow;
#[cfg(any(feature = "webhooks", feature = "mcp", feature = "connectors"))]
pub(crate) use start::start_workflow;
pub(crate) use start_support::clamp_info_default_sla;
#[cfg(feature = "sqlite")]
pub(crate) use start_support::{
    extract_start_idempotency_header_key, reject_empty_workflow_id,
    reject_reserved_idempotency_key, validate_start_idempotency_key,
};
pub use state::{ActorExtractorFn, HarvestApiRuntime, HarvestApiState, HarvestRetentionRuntime};
#[cfg(feature = "sqlite")]
pub(crate) use timeline_logs::{
    WorkflowLogLineResponse, WorkflowLogsResponse, parse_workflow_logs_query,
};
#[cfg(feature = "sqlite")]
pub(crate) use triage::{
    EraseWorkflowPayloadsRequest, SetLegalHoldRequest, TriageWorkflowRequest,
    TriageWorkflowResponse, triage_diff_summary,
};
#[cfg(feature = "sqlite")]
pub(crate) use update_with_start::UPDATE_ID_NAMESPACE;
pub use updates::poll_update_result;
#[cfg(feature = "mcp")]
pub(crate) use updates::{AdmitUpdateQuery, AdmitUpdateRequest, admit_update};
#[cfg(feature = "sqlite")]
pub(crate) use updates::{
    get_terminal_workflow_state, refined_terminal_state, stored_update_response,
};
pub(crate) use workers::dedup_workers_by_freshest;
#[cfg(feature = "sqlite")]
pub(crate) use workflow_bodies::DagPatchRequest;
pub(crate) use workflow_bodies::DagRetryResponse;
#[cfg(feature = "sqlite")]
pub(crate) use workflow_bodies::PauseWorkflowRequest;
#[cfg(feature = "sqlite")]
pub(crate) use workflow_bodies::ReplayDeadLetterResponse;
#[cfg(any(feature = "webhooks", feature = "connectors"))]
pub(crate) use workflow_bodies::SignalWithStartRequest;
#[cfg(any(feature = "webhooks", feature = "mcp", feature = "connectors"))]
pub(crate) use workflow_bodies::StartWorkflowRequest;
#[cfg(feature = "mcp")]
pub(crate) use workflow_bodies::{CancelWorkflowRequest, DagTriggerRequest, SignalQuery};
#[cfg(feature = "sqlite")]
pub(crate) use workflow_bodies::{CompletionDeliveryResponse, RedriveCompletionDeliveryResponse};
#[cfg(feature = "sqlite")]
pub(crate) use workflow_bodies::{DagRetryRequest, ResetWorkflowQuery, ResetWorkflowResponse};
#[cfg(feature = "sqlite")]
pub(crate) use workflow_bodies::{RerunWorkflowRequest, RerunWorkflowResponse};
#[cfg(feature = "sqlite")]
pub(crate) use workflow_detail::{
    BufferedSignal, LastFailure, PendingActivity, PendingChildWorkflow, PendingTimer,
    WorkflowStackResponse, apply_checkpoint_response_budget, apply_input_response_budget,
    fold_pending_local_activities, latest_failures_by_activity, project_heartbeat_details,
};
pub(crate) use workflow_detail::{
    ExternalHandoffShardCoverage, checkpoint_budget_decisions, heartbeat_details_truncation,
    is_terminal_state,
};
pub use workflow_detail::{StallReason, StalledWorkflowRow};
#[cfg(feature = "sqlite")]
pub(crate) use workflow_list::parse_summary_filters;
pub use workflow_list::{SummaryListItem, SummaryListPage};
pub(crate) use workflow_read::fetch_archived_history;
#[cfg(feature = "sqlite")]
pub(crate) use workflow_read::load_shed_response;
#[cfg(feature = "mcp")]
pub(crate) use workflow_read::resolve_terminal_workflow_execution;
#[cfg(feature = "sqlite")]
pub(crate) use workflow_read::{
    DEFAULT_HISTORY_PAGE, parse_workflow_history_query, workflow_result_pending_response,
};
