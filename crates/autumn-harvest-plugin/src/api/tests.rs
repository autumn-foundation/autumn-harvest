//! Unit tests of the management API.

use super::activity_pause::{
    ActivityCatalogEntry, activity_missing_error, local_activity_pause_refusal,
    merge_activity_catalog_rows, summarise_activity_pause_provenance,
};
use super::auth::{
    classify_route, execution_id_in_path, has_answer_form_access, has_harvest_readonly_access,
    normalize_route_template, requires_admin_scope, route_class_matchers,
};
use super::backfill::{
    BackfillPriorPrecheck, BackfillRunningCountCheck, backfill_max_active,
    classify_backfill_prior_count, classify_backfill_running_count,
    clear_stale_max_runs_exhaustion_stmt, parse_schedule_expr_with_tz,
    rearm_backfill_next_run_stmt, reserve_backfill_budget_slot_stmt,
    transition_backfill_exhausted_stmt,
};
use super::batch_ops::{ShardPreviewOutcome, fold_batch_shard_previews};
use super::build_routing::fan_out_ramp_id;
use super::children::{
    encode_workflow_list_cursor_raw, parse_workflow_children_cursor,
    parse_workflow_children_filters, parse_workflow_cursor, workflow_child_status_label,
};
use super::completion_triggers::{CreateCompletionTriggerRequest, decode_trigger_condition};
use super::concurrency::{admin_concurrency_limits, effective_admin_on_conflict};
use super::contract::{
    management_api_request_fields, management_api_response_fields, management_api_routes,
};
use super::dag_retry::{DagRetryFailure, dag_retry_reset_error_response};
use super::decode::{
    decode_gate, decode_workflow_execution_fields, graph_history_needs_inflation,
    inflate_and_decode_events, sse_frame_data,
};
use super::diagnose::{
    TaskClaimRequirements, circuit_cooldown_until, contributing_reasons_for,
    decode_surfaced_activity_error, eligible_worker_ids,
    every_eligible_worker_is_on_the_local_build, local_build_id_from_workers,
    local_circuit_snapshot_is_authoritative, rate_limit_gate_applies, registry_fallback_binds,
    resolve_required_capabilities, task_has_eligible_worker,
};
use super::dlq::validate_bulk_min_attempts;
use super::durable_stream::durable_stream_cursor;
use super::eligibility::sort_reason_codes;
use super::external_handoffs::parse_external_handoff_filters;
use super::fairness::merge_paused_queue_rows;
use super::gates::reconcile_gate_cache_after_mutation;
use super::history_export::{
    parse_history_batch_export_query, parse_history_export_query,
    parse_history_sample_export_query, terminal_workflow_states,
};
use super::history_export_load::{
    export_history_candidate, history_export_candidates_sql, history_sample_candidates_sql,
};
use super::lifecycle::{conflict_from, rerun_workflow};
use super::list_filters::{
    CmpOp, DEFAULT_WORKFLOW_LIMIT, HistoryExportCandidate, HistoryExportQuery,
    HistorySampleCandidate, HistorySampleExportQuery, MAX_EXTERNAL_HANDOFF_LIMIT,
    MAX_WORKFLOW_CHILDREN_LIMIT, MAX_WORKFLOW_LIMIT, SearchAttrPredicate, WorkflowSortOrder,
};
use super::list_query::{
    build_workflow_fanout_page, exclude_canary_from_list, resolve_expected_shard_pools,
};
use super::metrics::format_prometheus_metrics;
use super::parsing::{
    parse_conflict_policy, parse_reuse_policy, parse_shard_placement,
    parse_workflow_result_wait_query,
};
use super::queue_pause::{
    PauseQueueRequest, ResumeQueueRequest, held_holds_audit_reason, queue_pause_audit_context,
    resume_released_audit_reason, summarise_pause_provenance, summarise_resume_provenance,
};
use super::quotas::{QuotaOverrideView, quota_limit_fields};
use super::reset_fork::reset_error_response;
use super::retention_replay::normalize_running_build_id;
use super::schedule_bodies::{
    CreateWorkflowScheduleRequest, ScheduleEntry, ScheduleKind, UpdateWorkflowScheduleRequest,
    requested_jitter,
};
use super::schedule_create::{resolve_schedule_deadline_secs, schedule_entry_from_row};
use super::schedule_herd::build_herd_report;
use super::schedule_preview::{
    CandidateSchedulePreviewRequest, ScheduleFirePreviewEntry, SchedulePreviewQuery,
    build_preview_entry, empty_preview_response, parse_from_param,
    truncate_preview_entries_by_bounds,
};
use super::schedules::{
    ScheduleExistenceOutcome, add_jitter_offset, build_schedule_fanout, effective_fire_time,
    observe_schedule_runs_shard, remaining_runs_budget, resolve_not_found_outcome,
};
use super::shard_loads::build_dead_letter_fanout;
use super::signal_query::signal_workflow;
use super::stalled_bloat::{build_history_bloat_fanout, build_stalled_fanout};
use super::state::{HarvestApiRuntime, HarvestApiState, HarvestRetentionRuntime};
use super::update_with_start::UPDATE_ID_NAMESPACE;
use super::updates::{AdmitUpdateQuery, AdmitUpdateRequest, admit_update};
use super::workers::{
    dedup_worker_sources_by_freshest, dedup_workers_by_freshest, merge_drain_responses,
    parse_worker_filters_api, tally_by_shard,
};
use super::workflow_bodies::SignalQuery;
use super::workflow_detail::{
    LastFailure, PendingActivity, PendingLocalActivity, StalledWorkflowRow,
    apply_checkpoint_response_budget, apply_input_response_budget, checkpoint_budget_decisions,
    heartbeat_details_truncation, latest_failures_by_activity, project_heartbeat_details,
};
use super::workflow_list::{coerce_scalar, parse_search_attr_filter, parse_workflow_filters};
use super::workflow_read::{
    get_workflow_result, last_known_on_not_found, respond_with_workflow_result,
    workflow_result_pending_response, workflow_result_response,
};
use crate::history_bundle::{
    HistoryBatchExportWork, HistoryExportFailure, HistorySampleExportWork, SampleByteBudget,
    SampleCandidate, build_sample_manifest, shard_population, stratify_sample_rows,
};
use crate::schedule_runs;
use crate::shard_fanout::{self, FanoutStatus, ShardObservation, collect_fanout_rows};
use crate::state::HarvestDbPool;
use autumn_harvest::audit::{
    HEADER_IDEMPOTENCY_KEY, OP_WORKFLOW_RERUN, RouteClass, deny_readonly_mutation,
};
use autumn_harvest::batch::BatchTargetSample;
use autumn_harvest::completion_trigger::TriggerCondition;
use autumn_harvest::error::HarvestError;
use autumn_harvest::history_export::{HistoryExportDocument, HistoryPayloadPolicy};
use autumn_harvest::models::{DeadLetter, HarvestSchedule, WorkflowExecution};
use autumn_harvest::payload_codec::{LossyDecodeOutcome, PayloadCodecs};
use autumn_harvest::policy::Schedule;
use autumn_harvest::scheduler::{DagCatalog, SchedulerMonitor, legacy_scheduled_workflow_id};
use autumn_harvest::shard::{ShardPlacement, ShardRouter};
use autumn_harvest::types::{
    ExecutionId, Priority, ShardId, WorkflowIdConflictPolicy, WorkflowIdReusePolicy,
};
use autumn_harvest::worker::HandlerRegistry;
use autumn_harvest::workers::{WorkerFilters, WorkerRow};
use autumn_harvest::{WorkflowEvent, WorkflowResult};
use autumn_web::error::AutumnError;
use autumn_web::reexports::axum;
use autumn_web::session::Session;
use axum::extract::{Path, Query};
use axum::http::StatusCode;
use axum::{Extension, Json};
use diesel::{ExpressionMethods, QueryDsl};
use diesel_async::RunQueryDsl;
use jiff_diesel::ToDiesel;
use serde_json::Value;
use std::collections::BTreeMap;
use std::sync::Arc;

// ── Durable stream resume cursor ──────────────────────────

fn last_event_id(value: &str) -> axum::http::HeaderMap {
    let mut headers = axum::http::HeaderMap::new();
    headers.insert(
        "last-event-id",
        axum::http::HeaderValue::from_str(value).expect("header value"),
    );
    headers
}

#[test]
fn durable_stream_cursor_reads_the_query_then_the_header() {
    let none = axum::http::HeaderMap::new();
    assert_eq!(durable_stream_cursor(None, &none).ok(), Some(None));
    assert_eq!(
        durable_stream_cursor(None, &last_event_id(" 41 ")).ok(),
        Some(Some(41))
    );
    assert_eq!(
        durable_stream_cursor(Some(7), &last_event_id("41")).ok(),
        Some(Some(7)),
        "the query parameter wins over the header"
    );
    assert_eq!(
        durable_stream_cursor(Some(u64::MAX), &none).ok(),
        Some(Some(i64::MAX)),
        "an offset above i64::MAX clamps, so the reader gets nothing more"
    );
}

#[test]
fn durable_stream_cursor_rejects_a_malformed_header() {
    for bad in ["abc", "-1", "1.5", ""] {
        assert!(
            durable_stream_cursor(None, &last_event_id(bad)).is_err(),
            "{bad:?} must be a 400"
        );
    }
}

// ── One ramp id per keyed build-routing fan-out ────────────

const PAYLOAD: &[Option<&str>] = &[Some("canary-v2"), Some("25")];

/// A reused key with a changed payload gets a new id. An exact retry
/// keeps its id.
#[test]
fn a_keyed_ramp_id_depends_on_the_payload() {
    let headers = idempotency_headers("deploy-42");
    let id = |payload: &[Option<&str>]| {
        fan_out_ramp_id(&headers, "ramp", "default", payload).expect("id")
    };
    assert_eq!(id(PAYLOAD), id(PAYLOAD));
    assert_ne!(id(PAYLOAD), id(&[Some("canary-v2"), Some("50")]));
    assert_ne!(id(&[Some("b"), None]), id(&[Some("b"), Some("")]));
}

fn idempotency_headers(key: &str) -> axum::http::HeaderMap {
    let mut headers = axum::http::HeaderMap::new();
    headers.insert(
        HEADER_IDEMPOTENCY_KEY,
        axum::http::HeaderValue::from_str(key).expect("header value"),
    );
    headers
}

/// A retry with the same key gets the same ramp id, so a partial
/// fan-out and its retry write one id on every shard.
#[test]
fn a_keyed_fan_out_gets_the_same_ramp_id_on_retry() {
    let headers = idempotency_headers("deploy-42");
    let first = fan_out_ramp_id(&headers, "ramp", "default", PAYLOAD).expect("id");
    let retry = fan_out_ramp_id(&headers, "ramp", "default", PAYLOAD).expect("id");
    assert_eq!(first, retry);
}

/// The id depends on the key, the queue and the route.
#[test]
fn a_keyed_ramp_id_depends_on_key_queue_and_route() {
    let headers = idempotency_headers("deploy-42");
    let base = fan_out_ramp_id(&headers, "ramp", "default", PAYLOAD).expect("id");
    let other_key = fan_out_ramp_id(
        &idempotency_headers("deploy-43"),
        "ramp",
        "default",
        PAYLOAD,
    )
    .expect("id");
    let other_queue = fan_out_ramp_id(&headers, "ramp", "billing", PAYLOAD).expect("id");
    let other_route = fan_out_ramp_id(&headers, "policy", "default", PAYLOAD).expect("id");
    assert_ne!(base, other_key);
    assert_ne!(base, other_queue);
    assert_ne!(base, other_route);
}

/// A request with no key gets a new id each time.
#[test]
fn an_unkeyed_fan_out_gets_a_new_ramp_id() {
    let headers = axum::http::HeaderMap::new();
    let first = fan_out_ramp_id(&headers, "ramp", "default", PAYLOAD).expect("id");
    let second = fan_out_ramp_id(&headers, "ramp", "default", PAYLOAD).expect("id");
    assert_ne!(first, second);
}

/// An empty key is a client error, as on the start route.
#[test]
fn an_empty_idempotency_key_is_rejected() {
    let result = fan_out_ramp_id(&idempotency_headers("  "), "ramp", "default", PAYLOAD);
    assert_eq!(
        result.expect_err("an empty key is a 400").status(),
        axum::http::StatusCode::BAD_REQUEST
    );
}

/// `limits` takes the override only for a type with an admission cap. `override.applies` says
/// whether it changes anything.
#[test]
fn quota_limit_fields_report_effective_code_and_override() {
    use autumn_harvest::quota::{QuotaLimits, QuotaPolicy};

    let stored = QuotaOverrideView {
        limits: QuotaLimits {
            max_active_executions: Some(1),
            ..QuotaLimits::default()
        },
        reason: Some("INC-1".to_string()),
        updated_by: Some("ops".to_string()),
        updated_at: None,
    };
    let code = QuotaPolicy::new("tenant").with_max_active_executions(5);
    let fields = quota_limit_fields(Some(code), Some(&stored));
    assert_eq!(fields["limits"]["max_active_executions"], 1);
    assert_eq!(fields["code_limits"]["max_active_executions"], 5);
    assert_eq!(fields["override"]["max_active_executions"], 1);
    assert_eq!(fields["override"]["reason"], "INC-1");
    assert_eq!(fields["override"]["applies"], true);

    let capless = QuotaPolicy::new("tenant");
    let fields = quota_limit_fields(Some(capless), Some(&stored));
    assert_eq!(fields["limits"]["max_active_executions"], Value::Null);
    assert_eq!(fields["override"]["applies"], false);

    let fields = quota_limit_fields(Some(code), None);
    assert_eq!(fields["limits"], fields["code_limits"]);
    assert_eq!(fields["override"], Value::Null);
}

// ── Activity concurrency groups always defer ────────────────

/// Latest-wins is a *workflow-start* admission control. The supersede runs inside
/// `start_or_load_workflow_execution_collect` and sheds workflow *executions*. An activity task
/// with a concurrency key is gated only at claim time and always defers. So the declared
/// `cancel_running` of its workflow, on the `task_type = "activity"` admin row, advertises a
/// strategy nothing enforces. Only a `workflow` group of a type with a policy reports limits. A
/// latest-wins type reports its code limit as effective.
#[test]
fn admin_reports_limits_for_workflow_rows_with_a_policy_only() {
    use autumn_harvest::concurrency::{ConcurrencyOnConflict, ConcurrencyPolicy};

    let defer = Some(ConcurrencyPolicy::new("input.k", 2));
    let view = admin_concurrency_limits("workflow", defer, Some(5)).expect("limits");
    assert_eq!(
        (view.code_limit, view.override_limit, view.effective_limit),
        (2, Some(5), 5)
    );
    assert_eq!(admin_concurrency_limits("activity", defer, Some(5)), None);
    assert_eq!(admin_concurrency_limits("workflow", None, Some(5)), None);
    let latest = Some(
        ConcurrencyPolicy::new("input.k", 2).with_on_conflict(ConcurrencyOnConflict::CancelRunning),
    );
    let view = admin_concurrency_limits("workflow", latest, Some(5)).expect("limits");
    assert_eq!(view.effective_limit, 2);
}

#[test]
fn admin_reports_defer_for_activity_rows_regardless_of_workflow_policy() {
    use autumn_harvest::concurrency::ConcurrencyOnConflict;

    // A workflow row reports whatever the workflow declares.
    assert_eq!(
        effective_admin_on_conflict("workflow", ConcurrencyOnConflict::CancelRunning),
        ConcurrencyOnConflict::CancelRunning,
    );
    assert_eq!(
        effective_admin_on_conflict("workflow", ConcurrencyOnConflict::Defer),
        ConcurrencyOnConflict::Defer,
    );

    // An activity row always reports defer -- that is what is enforced.
    assert_eq!(
        effective_admin_on_conflict("activity", ConcurrencyOnConflict::CancelRunning),
        ConcurrencyOnConflict::Defer,
        "an activity concurrency group cannot latest-wins; reporting the \
             owning workflow's cancel_running would advertise an unenforced strategy",
    );
    assert_eq!(
        effective_admin_on_conflict("activity", ConcurrencyOnConflict::Defer),
        ConcurrencyOnConflict::Defer,
    );

    // Defensive: an unrecognised task_type is not a workflow start either.
    assert_eq!(
        effective_admin_on_conflict("something_else", ConcurrencyOnConflict::CancelRunning),
        ConcurrencyOnConflict::Defer,
    );
}
use autumn_harvest::workers::WorkerHealth;
use testcontainers::ContainerAsync;
use testcontainers::ImageExt;
use testcontainers_modules::postgres::Postgres;
use testcontainers_modules::testcontainers::runners::AsyncRunner;

// ── running build id for the in-process replay gates (pure, no DB) ──

/// The deploy canary and replay-diagnosis endpoints run *inside* the
/// deployed candidate. So they replay under the configured build id of this
/// process, not the recorded `assigned_build_id` of the execution.
///
/// A runtime with no config snapshot, or with the empty default build id
/// (no build routing), must resolve to `None`. Then `ctx.build_id()` matches
/// what the live worker reports, not an empty string no worker reports.
#[test]
fn running_build_id_treats_absent_and_empty_config_as_none() {
    assert_eq!(
        normalize_running_build_id(None),
        None,
        "a runtime booted without the effective-config seam must resolve to None"
    );
    assert_eq!(
        normalize_running_build_id(Some(String::new())),
        None,
        "an empty configured build id must resolve to None, not Some(\"\")"
    );
    assert_eq!(
        normalize_running_build_id(Some("v2".to_string())),
        Some("v2".to_string()),
        "the configured build id must reach the in-process replay gates"
    );
}

// ── per-shard pause provenance merge (pure, no DB) ────────────────
fn paused_row(
    queue: &str,
    reason: &str,
    actor: &str,
    secs_ago: i64,
    scope: Option<i32>,
    held: i64,
) -> ::autumn_harvest::queue_pause::PausedQueue {
    ::autumn_harvest::queue_pause::PausedQueue {
        queue_name: queue.to_string(),
        reason: reason.to_string(),
        paused_by: actor.to_string(),
        paused_at: jiff::Timestamp::now() - jiff::SignedDuration::from_secs(secs_ago),
        scope_shard_id: scope,
        held_task_count: held,
    }
}

/// The ordinary fleet-wide hold: one entry, counts summed, every shard
/// listed, and `provenance_uniform` true even though each shard stamped its
/// own `paused_at`.
#[test]
fn merge_paused_queues_collapses_a_uniform_fleet_wide_hold() {
    let merged = merge_paused_queue_rows(
        vec![
            (
                0,
                paused_row("payments", "stripe outage", "alice", 30, None, 4),
            ),
            (
                1,
                paused_row("payments", "stripe outage", "alice", 29, None, 6),
            ),
        ],
        &[0, 1],
    );
    assert_eq!(merged.len(), 1, "one hold must read as one entry");
    let e = &merged[0];
    assert_eq!(e["queue_name"], "payments");
    assert_eq!(e["reason"], "stripe outage");
    assert_eq!(e["held_task_count"], 10, "held counts must be summed");
    assert_eq!(
        e["provenance_uniform"], true,
        "per-shard paused_at always differs (each shard stamps its own \
             NOW()), so it must not make a healthy fleet-wide hold look divergent"
    );
    assert_eq!(e["shards"].as_array().expect("shards").len(), 2);
}

/// Divergent provenance must not be silently dropped.
///
/// The idempotency rule produces this state: a re-pause keeps the ORIGINAL
/// reason and actor. So a fleet-wide hold over an existing shard-scoped hold
/// leaves that shard with a different story. One of them alone would give
/// the operator a reason and scope that are false for part of the fleet.
#[test]
fn merge_paused_queues_preserves_divergent_per_shard_provenance() {
    let merged = merge_paused_queue_rows(
        vec![
            // Later fleet-wide hold on shard 1...
            (
                1,
                paused_row("payments", "fleet-wide freeze", "bob", 10, None, 2),
            ),
            // ...over an OLDER shard-scoped hold on shard 0, whose provenance
            // the idempotent re-pause deliberately preserved.
            (
                0,
                paused_row("payments", "shard-0 provider down", "alice", 90, Some(0), 5),
            ),
        ],
        &[0, 1],
    );
    assert_eq!(merged.len(), 1);
    let e = &merged[0];
    assert_eq!(
        e["provenance_uniform"], false,
        "the shards disagree, and a single boolean is what lets a script \
             notice that in one field"
    );
    assert_eq!(
        e["reason"], "shard-0 provider down",
        "the top-level summary must be the EARLIEST hold -- a deterministic \
             rule, not whichever shard the fan-out happened to reach first"
    );
    assert_eq!(e["scope_shard_id"], 0);
    assert_eq!(e["held_task_count"], 7);

    let shards = e["shards"].as_array().expect("shards");
    assert_eq!(shards.len(), 2);
    assert_eq!(shards[0]["shard_id"], 0, "shards must be ordered by id");
    assert_eq!(shards[0]["reason"], "shard-0 provider down");
    assert_eq!(shards[0]["scope_shard_id"], 0);
    assert_eq!(shards[1]["shard_id"], 1);
    assert_eq!(
        shards[1]["reason"], "fleet-wide freeze",
        "each shard's own reason must survive the merge"
    );
    assert_eq!(shards[1]["held_task_count"], 2);
}

fn pause_outcome(
    reason: &str,
    actor: &str,
    secs_ago: i64,
    scope: Option<i32>,
    held: i64,
) -> ::autumn_harvest::queue_pause::PauseOutcome {
    ::autumn_harvest::queue_pause::PauseOutcome {
        queue_name: "payments".to_string(),
        newly_paused: false,
        reason: reason.to_string(),
        paused_by: actor.to_string(),
        paused_at: jiff::Timestamp::now() - jiff::SignedDuration::from_secs(secs_ago),
        scope_shard_id: scope,
        held_task_count: held,
    }
}

fn resume_outcome(
    reason: Option<&str>,
    actor: Option<&str>,
    duration_secs: i64,
    released: i64,
) -> ::autumn_harvest::queue_pause::ResumeOutcome {
    ::autumn_harvest::queue_pause::ResumeOutcome {
        queue_name: "payments".to_string(),
        newly_resumed: reason.is_some(),
        released_task_count: released,
        paused_duration_secs: duration_secs,
        released_reason: reason.map(str::to_string),
        released_paused_by: actor.map(str::to_string),
    }
}

/// The PAUSE response must not label a fleet-wide `held_task_count` with one shard's story.
///
/// A re-pause preserves each shard's ORIGINAL provenance, so a fleet-wide
/// request landing over a pre-existing scoped hold leaves the shards
/// disagreeing. Keeping the first success would report shard 0's reason,
/// actor and scope next to a total that is true for neither shard alone.
#[test]
fn pause_summary_is_earliest_and_keeps_every_shards_provenance() {
    let per_shard = vec![
        // Fan-out order deliberately puts the LATER hold first, so a
        // first-success pick would produce a different answer.
        (1, pause_outcome("fleet-wide freeze", "bob", 10, None, 2)),
        (
            0,
            pause_outcome("shard-0 provider down", "alice", 90, Some(0), 5),
        ),
    ];
    let p = summarise_pause_provenance(&per_shard).expect("a shard applied the hold");

    assert!(!p.uniform, "the shards disagree on reason, actor and scope");
    assert_eq!(
        p.effective.reason, "shard-0 provider down",
        "the summary must be the EARLIEST hold -- deterministic, not \
             whichever shard the fan-out reached first"
    );
    assert_eq!(p.effective.paused_by, "alice");
    assert_eq!(p.effective.scope_shard_id, Some(0));

    assert_eq!(p.shards.len(), 2);
    assert_eq!(p.shards[0]["shard_id"], 1);
    assert_eq!(
        p.shards[0]["reason"], "fleet-wide freeze",
        "the shard the summary did NOT pick must still be recoverable"
    );
    assert_eq!(p.shards[1]["shard_id"], 0);
    assert_eq!(p.shards[1]["reason"], "shard-0 provider down");
}

/// A healthy fleet-wide hold is uniform even though each shard stamps its
/// own `NOW()` -- the same rule the list endpoint and the banner use.
#[test]
fn pause_summary_is_uniform_when_only_paused_at_differs() {
    let per_shard = vec![
        (0, pause_outcome("stripe outage", "alice", 3, None, 2)),
        (1, pause_outcome("stripe outage", "alice", 1, None, 5)),
    ];
    let p = summarise_pause_provenance(&per_shard).expect("hold applied");
    assert!(p.uniform, "per-shard NOW() skew is not a divergence");
    assert_eq!(p.effective.paused_at, per_shard[0].1.paused_at);
}

/// Every target shard failed: no provenance to report.
#[test]
fn pause_summary_is_none_when_no_shard_applied() {
    assert!(summarise_pause_provenance(&[]).is_none());
}

/// A fleet-wide RESUME deletes every pause row, so provenance dropped here is gone for good.
///
/// Shards paused independently can carry different reasons and operators.
/// An operator closing an incident needs all of them. The summary must
/// describe the same shard as `paused_duration_secs`.
#[test]
fn resume_summary_keeps_every_shards_released_provenance() {
    let per_shard = vec![
        (0, resume_outcome(Some("sendgrid down"), Some("bob"), 30, 2)),
        (
            1,
            resume_outcome(Some("stripe outage"), Some("alice"), 900, 5),
        ),
    ];
    let p = summarise_resume_provenance(&per_shard);

    assert!(!p.uniform(), "the two shards released different incidents");
    assert_eq!(
        p.released_reason.as_deref(),
        Some("stripe outage"),
        "the summary must describe the LONGEST hold -- the same shard \
             paused_duration_secs reports, so the two are coherent"
    );
    assert_eq!(p.released_paused_by.as_deref(), Some("alice"));

    assert_eq!(p.shards.len(), 2);
    assert_eq!(
        p.shards[0]["released_reason"], "sendgrid down",
        "the shard the summary did NOT pick must still be recoverable -- \
             its pause row is already deleted"
    );
    assert_eq!(p.shards[0]["released_paused_by"], "bob");
    assert_eq!(p.shards[1]["released_reason"], "stripe outage");
}

/// Shards that were not paused carry no provenance, so they must not drag
/// the summary or falsely flag divergence.
#[test]
fn resume_summary_ignores_shards_that_were_not_paused() {
    let per_shard = vec![
        (0, resume_outcome(None, None, 0, 0)),
        (
            1,
            resume_outcome(Some("stripe outage"), Some("alice"), 60, 4),
        ),
    ];
    let p = summarise_resume_provenance(&per_shard);
    assert!(p.uniform(), "one released hold cannot disagree with itself");
    assert_eq!(p.released_reason.as_deref(), Some("stripe outage"));
    assert_eq!(p.shards.len(), 2, "every shard is still reported");
    assert_eq!(p.shards[0]["newly_resumed"], false);
}

/// A fleet-wide no-op (nothing was paused) is trivially uniform.
#[test]
fn resume_summary_of_a_full_noop_is_uniform_and_empty() {
    let p = summarise_resume_provenance(&[
        (0, resume_outcome(None, None, 0, 0)),
        (1, resume_outcome(None, None, 0, 0)),
    ]);
    assert!(p.uniform());
    assert!(p.released_reason.is_none());
    assert!(p.released_paused_by.is_none());
    assert_eq!(p.shards.len(), 2);
}

/// Two independently-held queues stay two entries, keyed by queue name.
#[test]
fn merge_paused_queues_keeps_distinct_queues_separate() {
    let merged = merge_paused_queue_rows(
        vec![
            (0, paused_row("email", "sendgrid down", "carol", 5, None, 1)),
            (
                0,
                paused_row("payments", "stripe outage", "alice", 5, None, 2),
            ),
        ],
        &[0],
    );
    assert_eq!(merged.len(), 2);
    assert_eq!(merged[0]["queue_name"], "email");
    assert_eq!(merged[1]["queue_name"], "payments");
}

#[test]
fn merge_paused_queues_is_empty_when_nothing_is_held() {
    assert_eq!(
        merge_paused_queue_rows(Vec::new(), &[0]),
        [] as [serde_json::Value; 0]
    );
}

/// `effective_scope` must come from the shards that hold the queue, not from the stored
/// `scope_shard_id`.
///
/// A fleet-wide pause that reached only some shards writes
/// `scope_shard_id = NULL` on the shards it reached and **no row** on the
/// rest. So the stored intent is byte-identical to a complete hold, while
/// the missed shards keep dispatching.
#[test]
fn effective_scope_reflects_real_coverage_not_stored_intent() {
    // One of two expected shards holds it: intent says fleet, reality does not.
    let partial = merge_paused_queue_rows(
        vec![(
            0,
            paused_row("payments", "stripe outage", "alice", 30, None, 4),
        )],
        &[0, 1],
    );
    assert_eq!(
        partial[0]["effective_scope"], "partial_fleet",
        "a partially-applied fleet-wide hold must be reported as such"
    );
    assert_eq!(
        partial[0]["scope_shard_id"],
        serde_json::Value::Null,
        "the recorded intent is still reported verbatim"
    );

    // Both expected shards hold it: the same intent now really is fleet-wide.
    let complete = merge_paused_queue_rows(
        vec![
            (
                0,
                paused_row("payments", "stripe outage", "alice", 30, None, 4),
            ),
            (
                1,
                paused_row("payments", "stripe outage", "alice", 29, None, 6),
            ),
        ],
        &[0, 1],
    );
    assert_eq!(complete[0]["effective_scope"], "fleet");

    // A deliberately shard-scoped hold is not "partially applied".
    let scoped = merge_paused_queue_rows(
        vec![(
            0,
            paused_row("payments", "shard-0 only", "alice", 30, Some(0), 4),
        )],
        &[0, 1],
    );
    assert_eq!(scoped[0]["effective_scope"], "shard");
}

fn paused_activity_row(
    activity: &str,
    reason: &str,
    actor: &str,
    secs_ago: i64,
    scope: Option<i32>,
    held: i64,
) -> ::autumn_harvest::activity_pause::PausedActivity {
    ::autumn_harvest::activity_pause::PausedActivity {
        activity_name: activity.to_string(),
        reason: reason.to_string(),
        paused_by: actor.to_string(),
        paused_at: jiff::Timestamp::now() - jiff::SignedDuration::from_secs(secs_ago),
        scope_shard_id: scope,
        held_task_count: held,
    }
}

/// A single-activity read must not assert nonexistence while a shard is unaccounted for.
///
/// The routes accept **unregistered** names on purpose. A management node need not register every
/// activity the fleet runs. Take a name that is not in this catalogue, with no pause row on the
/// shards that answered. A live hold can still sit on the shard that did not answer. A `404` there
/// tells an operator the hold does not exist while it holds work. The `(workflow_name,
/// workflow_id)` resolver has the same rule: fail closed rather than risk a false 404.
#[test]
fn single_activity_read_fails_closed_while_a_shard_is_unaccounted_for() {
    let down = vec![shard_fanout::UnavailableShard {
        shard_id: 1,
        reason: "connect timeout".to_string(),
    }];

    // Every shard answered: the negative is real, so 404 is the honest answer.
    let complete = activity_missing_error("charge_card", shard_fanout::FanoutStatus::Complete, &[]);
    assert_eq!(
        complete.status(),
        axum::http::StatusCode::NOT_FOUND,
        "a fully-observed miss is a genuine 404"
    );

    // A shard is missing: the hold may be there, so the read must not deny it.
    for status in [
        shard_fanout::FanoutStatus::Partial,
        shard_fanout::FanoutStatus::Unavailable,
    ] {
        let err = activity_missing_error("charge_card", status, &down);
        assert_eq!(
            err.status(),
            axum::http::StatusCode::SERVICE_UNAVAILABLE,
            "{status:?}: an unobserved shard must not be reported as absence"
        );
        assert!(
            format!("{err:?}").contains('1'),
            "{status:?}: the unreachable shard must be named so the operator \
                 knows where to re-check: {err:?}"
        );
    }
}

/// A pause must be REFUSED for an activity registered `local = true`, and
/// still ALLOWED for an unregistered name.
///
/// A local activity runs inline on the workflow worker and never takes a `harvest_task_queue` row.
/// So the claim-path gate of this feature can never hold one. Without the refusal, the pause route
/// writes its rows and answers `ok: true` / `newly_paused: true`. In an incident, the one call that
/// stops a broken dependency would report containment while each new invocation keeps running. The
/// read model labels it a no-op, but nobody re-reads a mutation that said it worked.
///
/// The unregistered arm is the load-bearing half of this test. These routes
/// accept names this management node does not register on purpose. That is
/// the remote, unregistered case the 404-vs-503 read rule also preserves. A
/// blanket "must be registered" check would break the pause of a real
/// remote activity, the primary use of the feature.
#[test]
fn a_pause_is_refused_for_a_registered_local_activity_but_not_a_remote_one() {
    let catalog = std::collections::BTreeMap::from([
        (
            "compute_checksum".to_string(),
            ActivityCatalogEntry {
                queue_name: "default",
                is_local: true,
            },
        ),
        (
            "charge_card".to_string(),
            ActivityCatalogEntry {
                queue_name: "payments",
                is_local: false,
            },
        ),
    ]);

    let refusal = local_activity_pause_refusal(&catalog, "compute_checksum")
        .expect("a registered local activity must be refused");
    assert!(
        refusal.contains("compute_checksum") && refusal.contains("local"),
        "the refusal must name the activity and why it cannot be held: {refusal}"
    );
    assert!(
        refusal.contains("queue"),
        "and must point at the containment that does work: {refusal}"
    );

    assert!(
        local_activity_pause_refusal(&catalog, "charge_card").is_none(),
        "an ordinary dispatched activity is pausable"
    );
    assert!(
        local_activity_pause_refusal(&catalog, "remote_unregistered").is_none(),
        "an unregistered name may be a genuinely remote activity this node \
             does not register -- refusing it would break the feature's main use"
    );
}

/// The activity read model must report real coverage, for the same reason as its queue-level
/// sibling.
///
/// A fleet-wide activity pause that reached only some shards returns 207 at
/// mutation time. But the rows it *did* write are byte-identical to a
/// complete hold (`scope_shard_id = NULL`), and the missed shards hold no
/// row. A later read that reaches every shard then has a `complete` status
/// and rows that agree. Without a check of the holding shards against the
/// expected set, `GET /activities` shows a clean fleet-wide hold. Part of
/// the fleet still dispatches the activity an operator believes is stopped.
#[test]
fn activity_effective_scope_reflects_real_coverage_not_stored_intent() {
    let catalog = std::collections::BTreeMap::from([(
        "charge_card".to_string(),
        ActivityCatalogEntry {
            queue_name: "payments",
            is_local: false,
        },
    )]);

    // One of two expected shards holds it: intent says fleet, reality does not.
    let partial = merge_activity_catalog_rows(
        &catalog,
        vec![(
            0,
            paused_activity_row("charge_card", "stripe outage", "alice", 30, None, 4),
        )],
        &[0, 1],
    );
    assert_eq!(
        partial[0]["effective_scope"], "partial_fleet",
        "a partially-applied fleet-wide hold must be reported as such"
    );
    assert_eq!(
        partial[0]["scope_shard_id"],
        serde_json::Value::Null,
        "the recorded intent is still reported verbatim"
    );

    // Both expected shards hold it: the same intent really is fleet-wide.
    let complete = merge_activity_catalog_rows(
        &catalog,
        vec![
            (
                0,
                paused_activity_row("charge_card", "stripe outage", "alice", 30, None, 4),
            ),
            (
                1,
                paused_activity_row("charge_card", "stripe outage", "alice", 29, None, 6),
            ),
        ],
        &[0, 1],
    );
    assert_eq!(complete[0]["effective_scope"], "fleet");

    // A deliberately shard-scoped hold is not "partially applied".
    let scoped = merge_activity_catalog_rows(
        &catalog,
        vec![(
            0,
            paused_activity_row("charge_card", "shard-0 only", "alice", 30, Some(0), 4),
        )],
        &[0, 1],
    );
    assert_eq!(scoped[0]["effective_scope"], "shard");

    // An activity that is not held at all has no coverage to report.
    let unheld = merge_activity_catalog_rows(&catalog, Vec::new(), &[0, 1]);
    assert_eq!(unheld[0]["paused"], serde_json::json!(false));
    assert_eq!(
        unheld[0]["effective_scope"],
        serde_json::Value::Null,
        "no hold means no coverage, mirroring the other null provenance fields"
    );
}

/// The operator's reason must reach the durable audit row. Its only other home,
/// `harvest_queue_pauses`, is `DELETE`d on resume. A post-incident review could then see *who*
/// paused a queue but never *why*.
#[test]
fn pause_audit_context_carries_the_reason_on_full_success() {
    let ctx = queue_pause_audit_context(Some("stripe outage"), None)
        .expect("a fully successful pause must still record its reason");
    assert_eq!(ctx, "reason: stripe outage");
}

/// The reason and any partial-failure text are both preserved, and stay
/// distinguishable — `status` remains the outcome discriminator.
#[test]
fn pause_audit_context_labels_reason_and_failures_separately() {
    let ctx = queue_pause_audit_context(Some("stripe outage"), Some("shard 1: no pool"))
        .expect("both contributions present");
    assert_eq!(ctx, "reason: stripe outage | failures: shard 1: no pool");

    // Failure-only (a resume that released nothing) keeps one labelled
    // contribution.
    assert_eq!(
        queue_pause_audit_context(None, Some("shard 1: no pool")).as_deref(),
        Some("failures: shard 1: no pool")
    );
    // Nothing to say stays None rather than writing an empty string.
    assert!(queue_pause_audit_context(None, None).is_none());
    assert!(queue_pause_audit_context(Some("   "), Some("")).is_none());
}

/// A resume deletes the pause row, so the audit row must capture what it
/// released.
#[test]
fn resume_audit_reason_records_the_released_hold() {
    let uniform = summarise_resume_provenance(&[(
        0,
        resume_outcome(Some("stripe outage"), Some("alice"), 60, 4),
    )]);
    assert_eq!(
        resume_released_audit_reason(&uniform).as_deref(),
        Some("released hold by alice: stripe outage"),
        "a single released hold keeps the plain single-line form -- a shard \
             list would be noise when every released shard tells one story"
    );

    let divergent = summarise_resume_provenance(&[
        (
            0,
            resume_outcome(Some("shard-0 hold"), Some("alice"), 900, 1),
        ),
        (1, resume_outcome(Some("fleet freeze"), Some("bob"), 60, 2)),
    ]);
    let rendered = resume_released_audit_reason(&divergent).expect("a hold was released");
    assert!(
        rendered.contains("shard-0 hold") && rendered.contains("alice"),
        "the longest hold must lead; got {rendered}"
    );
    assert!(
        rendered.contains("2 holds"),
        "a divergent release must say so rather than presenting one shard's \
             reason as the fleet's; got {rendered}"
    );

    // Releasing nothing records nothing.
    let noop = summarise_resume_provenance(&[(0, resume_outcome(None, None, 0, 0))]);
    assert!(resume_released_audit_reason(&noop).is_none());
}

/// EVERY released reason must survive in the durable audit row, not just
/// the longest hold's.
///
/// `resume_queue` has already `DELETE`d every pause row when this renders. The per-shard detail
/// goes only to the transient HTTP response body. So an audit row with one shard's story and a
/// generic "shards disagreed" marker loses the *why* of the other shards for good.
#[test]
fn resume_audit_reason_preserves_every_released_hold() {
    let provenance = summarise_resume_provenance(&[
        (
            0,
            resume_outcome(Some("stripe outage"), Some("alice"), 900, 1),
        ),
        (1, resume_outcome(Some("pg failover"), Some("bob"), 60, 2)),
        (
            2,
            resume_outcome(Some("stripe outage"), Some("alice"), 120, 3),
        ),
    ]);
    let rendered = resume_released_audit_reason(&provenance).expect("holds were released");

    // Both incidents and both operators -- nothing discarded.
    for fragment in ["stripe outage", "alice", "pg failover", "bob"] {
        assert!(
            rendered.contains(fragment),
            "'{fragment}' is unrecoverable anywhere else once the pause row \
                 is deleted; got {rendered}"
        );
    }

    // Attribution: which shards each distinct hold covered. Shards sharing
    // one story collapse into a single entry so the common fleet-wide case
    // stays short.
    assert!(
        rendered.contains("shards 0,2"),
        "the two shards sharing one incident must collapse into one entry; \
             got {rendered}"
    );
    assert!(rendered.contains("shard 1"), "got {rendered}");
    assert_eq!(
        rendered.matches("stripe outage").count(),
        1,
        "the shared reason must not be repeated per shard; got {rendered}"
    );

    // The longest hold still leads, so the audit row stays coherent with the
    // response's top-level released_reason and paused_duration_secs.
    let stripe = rendered.find("stripe outage").expect("present");
    let pg = rendered.find("pg failover").expect("present");
    assert!(stripe < pg, "the longest hold must lead; got {rendered}");
}

/// A hold whose operator is unknown must still contribute its reason -- the
/// missing name must not drop the whole entry.
#[test]
fn resume_audit_reason_renders_a_hold_with_no_operator() {
    let provenance = summarise_resume_provenance(&[
        (
            0,
            resume_outcome(Some("stripe outage"), Some("alice"), 900, 1),
        ),
        (1, resume_outcome(Some("orphaned hold"), None, 60, 2)),
    ]);
    let rendered = resume_released_audit_reason(&provenance).expect("holds were released");
    assert!(rendered.contains("orphaned hold"), "got {rendered}");
    assert!(
        rendered.contains("unknown"),
        "an absent operator renders as 'unknown', not an empty gap; got {rendered}"
    );
}

fn activity_pause_outcome(
    reason: &str,
    actor: &str,
    secs_ago: i64,
    held: i64,
) -> ::autumn_harvest::activity_pause::ActivityPauseOutcome {
    ::autumn_harvest::activity_pause::ActivityPauseOutcome {
        activity_name: "charge_card".to_string(),
        newly_paused: false,
        reason: reason.to_string(),
        paused_by: actor.to_string(),
        paused_at: jiff::Timestamp::now() - jiff::SignedDuration::from_secs(secs_ago),
        scope_shard_id: None,
        held_task_count: held,
    }
}

/// The pause audit row must record the hold IN EFFECT, not the reason the request carried.
///
/// `pause_activity` / `pause_queue` keep each shard's ORIGINAL provenance on
/// an idempotent re-pause. A second pause could then write an audit row with
/// a reason in effect on no shard. The starkest case omits the reason, which
/// resolves to the default. The response body reports the effective
/// provenance for this reason. The durable row must tell the same story as
/// the response the operator just read.
#[test]
fn pause_audit_reason_records_the_effective_hold_not_the_request() {
    // Both features, because the bug and the fix are identical and the two
    // audit trails must never drift on the same question.
    let queue_shards = [(0, pause_outcome("stripe outage", "alice", 900, None, 4))];
    let queue = summarise_pause_provenance(&queue_shards).expect("a shard applied the hold");
    assert_eq!(
        held_holds_audit_reason(&queue.held_groups).as_deref(),
        Some("hold by alice: stripe outage"),
        "a uniform fleet-wide hold keeps the plain single-line form"
    );

    let activity_shards = [(0, activity_pause_outcome("stripe outage", "alice", 900, 4))];
    let activity =
        summarise_activity_pause_provenance(&activity_shards).expect("a shard applied the hold");
    assert_eq!(
        held_holds_audit_reason(&activity.held_groups).as_deref(),
        Some("hold by alice: stripe outage"),
        "the per-activity hold must render byte-identically to the queue \
             sibling for a byte-identical situation"
    );
}

/// EVERY reason that holds some part of the fleet must survive in the durable row, not just the
/// earliest one.
///
/// This is the retry-a-partial-fleet case. The first attempt reached shard 0
/// and stamped its reason there. The retry reaches shard 1 and stamps a
/// different one, while shard 0 keeps the original. The request's reason
/// alone hides shard 0's, and the earliest alone hides shard 1's. The resume
/// `DELETE`s both rows, so a reason dropped here is unrecoverable.
#[test]
fn pause_audit_reason_preserves_every_divergent_shard_reason() {
    let per_shard = [
        (0, activity_pause_outcome("stripe outage", "alice", 900, 1)),
        (
            1,
            activity_pause_outcome("retry: fleet freeze", "bob", 60, 2),
        ),
        (2, activity_pause_outcome("stripe outage", "alice", 300, 3)),
    ];
    let provenance =
        summarise_activity_pause_provenance(&per_shard).expect("shards applied the hold");
    let rendered = held_holds_audit_reason(&provenance.held_groups).expect("a hold is in effect");

    for fragment in ["stripe outage", "alice", "retry: fleet freeze", "bob"] {
        assert!(
            rendered.contains(fragment),
            "'{fragment}' is unrecoverable once the pause row is deleted; got {rendered}"
        );
    }

    // Shards sharing one story collapse, so the row grows with the number of
    // distinct holds (operator-authored, small) not the shard count.
    assert!(
        rendered.contains("shards 0,2"),
        "the two shards sharing one incident must collapse into one entry; got {rendered}"
    );
    assert!(rendered.contains("shard 1"), "got {rendered}");
    assert_eq!(
        rendered.matches("stripe outage").count(),
        1,
        "the shared reason must not be repeated per shard; got {rendered}"
    );

    // The EARLIEST hold leads, matching the response's top-level `reason`
    // and `paused_at`, so the row and the response stay coherent.
    let stripe = rendered.find("stripe outage").expect("present");
    let freeze = rendered.find("retry: fleet freeze").expect("present");
    assert!(
        stripe < freeze,
        "the earliest hold must lead, matching the response summary; got {rendered}"
    );
}

/// A typo in a queue-control body must be REJECTED, not silently widened.
///
/// Serde ignores unknown fields by default, so `{"shard": 1}` on the resume
/// route would deserialize to `shard_id: None` — which this feature reads as
/// the *fleet-wide* default. A one-character typo would therefore release
/// every shard's hold mid-outage while reporting success, the exact quiet-
/// and-dangerous direction the `207`/`effective_scope` work exists to close.
#[test]
fn a_typo_in_a_queue_control_body_is_rejected_not_widened_to_fleet_wide() {
    // A one-character typo: `shard` instead of `shard_id`.
    let typo = serde_json::json!({ "shard": 1 });
    assert!(
        serde_json::from_value::<ResumeQueueRequest>(typo).is_err(),
        "a resume body with an unknown field must be rejected — accepting it \
             silently promotes a shard-scoped release to fleet-wide"
    );
    assert!(
        serde_json::from_value::<PauseQueueRequest>(serde_json::json!({
            "reason": "outage",
            "shard": 1,
        }))
        .is_err(),
        "a pause body with an unknown field must be rejected symmetrically"
    );

    // The legitimate shapes still parse, including the shard-scoped one the
    // typo was reaching for and the empty resume body (fleet-wide default).
    let scoped: ResumeQueueRequest =
        serde_json::from_value(serde_json::json!({ "shard_id": 1 })).expect("valid");
    assert_eq!(scoped.shard_id, Some(1));
    let fleet: ResumeQueueRequest = serde_json::from_value(serde_json::json!({})).expect("valid");
    assert_eq!(fleet.shard_id, None);
    let paused: PauseQueueRequest = serde_json::from_value(serde_json::json!({
        "reason": "stripe outage",
        "shard_id": 0,
    }))
    .expect("valid");
    assert_eq!(paused.reason, "stripe outage");
    assert_eq!(paused.shard_id, Some(0));
}

/// `queue_paused` keeps its documented first position in the FINAL response.
///
/// `task_intrinsic_impediment_reasons` pushes it first. But both
/// eligibility merges collapse reasons through a `HashSet` and re-sort, and
/// `concurrency_saturated` sorts before `queue_paused`. The helper's doc
/// comment and `harvest-alerts.md` both promise the deliberate hold first.
/// So the order has to survive the merge, not just the helper.
#[test]
fn queue_paused_stays_first_through_the_reason_code_merge() {
    let mut merged = vec![
        "sticky_owned_by_other_worker".to_string(),
        "concurrency_saturated".to_string(),
        "queue_paused".to_string(),
        "circuit_open".to_string(),
    ];
    sort_reason_codes(&mut merged);
    assert_eq!(
        merged,
        vec![
            "queue_paused".to_string(),
            "circuit_open".to_string(),
            "concurrency_saturated".to_string(),
            "sticky_owned_by_other_worker".to_string(),
        ],
        "the operator's own deliberate hold must lead, with the rest \
             alphabetical so the array stays stable across polls"
    );

    // Without a hold the order is the plain alphabetical sort.
    let mut no_hold = vec![
        "rate_limit_exhausted".to_string(),
        "concurrency_saturated".to_string(),
    ];
    sort_reason_codes(&mut no_hold);
    assert_eq!(
        no_hold,
        vec![
            "concurrency_saturated".to_string(),
            "rate_limit_exhausted".to_string(),
        ]
    );

    // Idempotent, and a lone hold is untouched.
    let mut single = vec!["queue_paused".to_string()];
    sort_reason_codes(&mut single);
    sort_reason_codes(&mut single);
    assert_eq!(single, vec!["queue_paused".to_string()]);

    let mut empty: Vec<String> = Vec::new();
    sort_reason_codes(&mut empty);
    assert_eq!(empty, [] as [std::string::String; 0]);

    // The activity-level hold leads too. A task held by BOTH reports them in a fixed order, not the
    // order the HashSet merge yields.
    let mut both = vec![
        "concurrency_saturated".to_string(),
        "queue_paused".to_string(),
        "worker_draining".to_string(),
        "activity_paused".to_string(),
    ];
    sort_reason_codes(&mut both);
    assert_eq!(
        both,
        vec![
            "activity_paused".to_string(),
            "queue_paused".to_string(),
            "concurrency_saturated".to_string(),
            "worker_draining".to_string(),
        ],
        "both deliberate holds lead, alphabetical within the group and \
             within the remainder, so the array is stable across polls"
    );
}

fn pairs(values: &[(&str, &str)]) -> Vec<(String, String)> {
    values
        .iter()
        .map(|(k, v)| ((*k).to_string(), (*v).to_string()))
        .collect()
}

// ── dry-run preview cross-shard fold (pure, no DB) ────────────────
fn sample_rows(n: usize) -> Vec<BatchTargetSample> {
    (0..n)
        .map(|i| BatchTargetSample {
            execution_id: format!("e{i}"),
            workflow_name: "wf".to_string(),
            state: "RUNNING".to_string(),
        })
        .collect()
}

#[test]
fn fold_sums_counts_across_shards() {
    let outcomes = vec![
        ShardPreviewOutcome::Counted {
            shard_id: 0,
            count: 30,
            sample_rows: sample_rows(30),
        },
        ShardPreviewOutcome::Counted {
            shard_id: 1,
            count: 12,
            sample_rows: sample_rows(12),
        },
    ];
    let f = fold_batch_shard_previews(outcomes, 100);
    assert_eq!(f.matched_count, 42, "counts sum across shards");
    assert_eq!(f.per_shard.len(), 2);
    let per_sum: usize = f.per_shard.iter().map(|s| s.matched_count).sum();
    assert_eq!(per_sum, 42, "per_shard counts sum to matched_count");
    assert_eq!(f.status, "complete");
    assert!(f.unavailable_shards.is_empty());
    assert!(!f.sample_truncated, "42 matched / 42 sampled -> false");
    assert_eq!(f.sample.len(), 42);
}

#[test]
fn fold_sample_cap_is_global_not_per_shard() {
    // Two shards each with >100 matches AND 100 sample rows each: the
    // GLOBAL sample cap is 100, not 100/shard. (The fold enforces the cap
    // defensively even when the handler's per-shard limiting is bypassed.)
    let outcomes = vec![
        ShardPreviewOutcome::Counted {
            shard_id: 0,
            count: 150,
            sample_rows: sample_rows(100),
        },
        ShardPreviewOutcome::Counted {
            shard_id: 1,
            count: 200,
            sample_rows: sample_rows(100),
        },
    ];
    let f = fold_batch_shard_previews(outcomes, 100);
    assert_eq!(f.matched_count, 350);
    assert_eq!(f.sample.len(), 100, "global cap of 100, not 200");
    assert!(f.sample_truncated);
}

#[test]
fn fold_sample_truncated_boundary() {
    // Exactly cap matched and cap sampled -> NOT truncated.
    let at_cap = vec![ShardPreviewOutcome::Counted {
        shard_id: 0,
        count: 100,
        sample_rows: sample_rows(100),
    }];
    let f = fold_batch_shard_previews(at_cap, 100);
    assert_eq!(f.matched_count, 100);
    assert_eq!(f.sample.len(), 100);
    assert!(!f.sample_truncated, "100 matched / 100 sampled -> false");

    // One over cap -> truncated.
    let over = vec![ShardPreviewOutcome::Counted {
        shard_id: 0,
        count: 101,
        sample_rows: sample_rows(100),
    }];
    let f = fold_batch_shard_previews(over, 100);
    assert_eq!(f.matched_count, 101);
    assert_eq!(f.sample.len(), 100);
    assert!(f.sample_truncated, "101 matched / 100 sampled -> true");
}

#[test]
fn fold_partial_shard_excludes_and_names_unavailable() {
    let outcomes = vec![
        ShardPreviewOutcome::Counted {
            shard_id: 0,
            count: 20,
            sample_rows: sample_rows(20),
        },
        ShardPreviewOutcome::Unavailable {
            shard_id: 1,
            reason: "connection unavailable: boom".to_string(),
        },
    ];
    let f = fold_batch_shard_previews(outcomes, 100);
    assert_eq!(f.status, "partial");
    assert_eq!(
        f.matched_count, 20,
        "matched_count is a lower bound excluding the unavailable shard"
    );
    assert_eq!(f.unavailable_shards.len(), 1);
    assert_eq!(f.unavailable_shards[0].shard_id, 1);
    assert!(
        f.unavailable_shards[0]
            .reason
            .contains("connection unavailable")
    );
    // per_shard lists only the reachable shard.
    assert_eq!(f.per_shard.len(), 1);
    assert_eq!(f.per_shard[0].shard_id, 0);
}

// The extracted DagRetryFailure carries enough to render a human-readable UI flash for every
// failure the retry inner produces.
#[test]
fn dag_retry_failure_human_message_maps_all_variants() {
    use crate::dag_retry::DagRetryResolveError;
    use autumn_harvest::reset::WorkflowResetError;

    let variants = vec![
        DagRetryFailure::BadRequest("`reason` and `operator_id` are required".to_string()),
        DagRetryFailure::NotFound("DAG 'x' is not registered".to_string()),
        DagRetryFailure::StateConflict("DAG run succeeded".to_string()),
        DagRetryFailure::Resolve(DagRetryResolveError::EmptyFromNodes),
        DagRetryFailure::Resolve(DagRetryResolveError::UnknownNodes {
            unknown: vec!["nope".to_string()],
            declared: vec!["step_a".to_string()],
        }),
        DagRetryFailure::Reset(WorkflowResetError::ContinueAsNew),
        DagRetryFailure::AuditFailed {
            message: "audit insert failed: boom".to_string(),
            new_exec_id: "new-run-abc".to_string(),
        },
        DagRetryFailure::Other(AutumnError::bad_request_msg("malformed execution id")),
    ];
    for variant in &variants {
        let message = variant.human_message();
        assert!(
            !message.trim().is_empty(),
            "human_message must be non-empty for {variant:?}"
        );
    }
}

/// Read the `message` of a reset error response.
async fn reset_error_message(response: axum::response::Response) -> (StatusCode, String) {
    let status = response.status();
    let bytes = axum::body::to_bytes(response.into_body(), usize::MAX)
        .await
        .expect("response body must be readable");
    let body: serde_json::Value = serde_json::from_slice(&bytes).expect("JSON body");
    (
        status,
        body["message"].as_str().unwrap_or_default().to_string(),
    )
}

/// Every fork refuses an erased source. The shared reset `409` names no DAG. DAG retry keeps its
/// own advice for the race window.
#[tokio::test]
async fn erased_source_409_is_generic_for_reset_and_specific_for_dag_retry() {
    use autumn_harvest::reset::WorkflowResetError;
    use autumn_harvest::types::{ExecutionId, ShardId};

    let exec_id = ExecutionId::new_for_shard(ShardId::new(0));

    let (status, message) =
        reset_error_message(reset_error_response(WorkflowResetError::ErasedSource {
            exec_id,
        }))
        .await;
    assert_eq!(status, StatusCode::CONFLICT);
    assert!(message.contains("erased"), "message: {message}");
    assert!(message.contains("fresh run"), "message: {message}");
    assert!(!message.contains("DAG"), "message: {message}");

    let (status, message) = reset_error_message(dag_retry_reset_error_response(
        WorkflowResetError::ErasedSource { exec_id },
    ))
    .await;
    assert_eq!(status, StatusCode::CONFLICT);
    assert!(message.contains("erased"), "message: {message}");
    assert!(message.contains("fresh DAG run"), "message: {message}");
}

/// The bulk DLQ `min_attempts` guard: `>= 1` is accepted. `0` and negatives match every
/// 1-based-attempt row, so they are rejected. A malformed request then cannot slip past the
/// empty-filter safety guard.
#[test]
fn validate_bulk_min_attempts_rejects_non_positive() {
    assert_eq!(validate_bulk_min_attempts(1).unwrap(), 1);
    assert_eq!(validate_bulk_min_attempts(3).unwrap(), 3);
    assert!(validate_bulk_min_attempts(0).is_err());
    assert!(validate_bulk_min_attempts(-1).is_err());
    assert!(validate_bulk_min_attempts(i32::MIN).is_err());
}

/// A narrow, NON-fleet (queue-scoped) gate on `gated-q`. A start on another
/// queue does NOT match it. That proves `check()` blocks a non-matching
/// start only through fail-closed, never because the gate matched.
fn queue_gate() -> autumn_harvest::AdmissionGate {
    autumn_harvest::AdmissionGate {
        id: autumn_harvest::admission_gate::AdmissionGateId(uuid::Uuid::new_v4()),
        scope: autumn_harvest::admission_gate::GateScope::Queue("gated-q".to_string()),
        reason: "reload-fail-incident".to_string(),
        message: None,
        created_by: "test".to_string(),
        created_at: jiff::Timestamp::now(),
        expires_at: None,
    }
}

/// After a create's post-mutation full reload FAILS, `reconcile_gate_cache_after_mutation` arms
/// fail-closed. So `check()` (the API / fresh-admission path, retryable) blocks EVERY start,
/// including one that does not match the local write-through delta of this replica. That protects
/// against a missing other-replica gate while the gate table is unreadable. The write-through is
/// retained: `check_cached` (completion triggers, non-retryable) ignores the fail-closed flag and
/// still honours the delta, so no in-flight work is permanently dropped. A successful reload
/// recovers.
#[test]
fn reconcile_gate_cache_fails_closed_on_create_reload_error_keeps_check_cached_delta() {
    use autumn_harvest::admission_gate::sentinel_gate_id;
    use autumn_harvest::{AdmissionGate, AdmissionGateCache};

    // Baseline with the write-through delta only and NO fail-closed: check()
    // reads the initialized snapshot and ADMITS a non-matching start.
    // Fail-closed closes that leak.
    let leak = AdmissionGateCache::new();
    leak.refresh(vec![]); // initialized, empty
    leak.apply_created(queue_gate()); // delta only, no set_fail_closed
    assert!(
        leak.check("other_wf", "ungated-q", 0, None).is_none(),
        "precondition (round-21 leak): delta applied but fail-closed NOT armed → \
             check() admits a start that does not match the local gate"
    );

    // Reconcile with a reload FAILURE arms fail-closed.
    let g = queue_gate();
    let gid = g.id.0;
    let cache = AdmissionGateCache::new();
    cache.refresh(vec![]); // initialized, empty
    cache.apply_created(g); // handler's write-through delta (create path)
    let ret = reconcile_gate_cache_after_mutation(
        &cache,
        "create",
        Err::<Vec<AdmissionGate>, _>(autumn_harvest::error::HarvestError::Config(
            "simulated gate-table read error".to_string(),
        )),
    );
    assert_eq!(ret, None, "a reload failure returns None (no metric count)");

    // check() now fails closed → the synthetic sentinel block for a start that
    // does NOT match the delta (missing-other-replica-gate protection).
    let blocked = cache.check("other_wf", "ungated-q", 0, None);
    assert!(
        blocked
            .as_ref()
            .is_some_and(|(id, _, _)| *id == sentinel_gate_id()),
        "check() must fail closed (sentinel) after a failed create reload, even for \
             a non-matching start: {blocked:?}"
    );

    // check_cached() ignores fail-closed and honours the delta: the just-created
    // gate MATCHES (real id, not the sentinel), and a non-matching start proceeds.
    let matched = cache.check_cached("wf", "gated-q", 0, None);
    assert!(
        matched.as_ref().is_some_and(|(id, _, _)| *id == gid),
        "check_cached must match the just-created gate under fail-closed: {matched:?}"
    );
    assert!(
        cache
            .check_cached("other_wf", "ungated-q", 0, None)
            .is_none(),
        "check_cached must let a non-matching start proceed (no permanent block)"
    );

    // Recovery: a SUCCESSFUL reload re-arms initialized and clears fail-closed.
    let recovered = reconcile_gate_cache_after_mutation(
        &cache,
        "create",
        Ok::<_, autumn_harvest::error::HarvestError>(vec![queue_gate()]),
    );
    assert_eq!(
        recovered,
        Some(1),
        "a successful reload returns the active-gate count"
    );
    assert!(
        cache.check("other_wf", "ungated-q", 0, None).is_none(),
        "a successful reload recovers check() from fail-closed"
    );
}

/// On the LIFT path, a failed post-mutation reload also arms fail-closed. `check()` briefly
/// OVER-BLOCKS, even the just-lifted target. That is the correct conservative behaviour for a
/// safety control during a gate-table outage. The write-through delta already removed the gate from
/// `check_cached`, so in-flight continuation is unaffected (no durable false-block).
#[test]
fn reconcile_gate_cache_lift_fails_closed_but_check_cached_drops_the_lifted_gate() {
    use autumn_harvest::admission_gate::sentinel_gate_id;
    use autumn_harvest::{AdmissionGate, AdmissionGateCache};

    let g = queue_gate();
    let gid = g.id.0;
    let cache = AdmissionGateCache::new();
    cache.refresh(vec![g]); // initialized, gate present
    cache.apply_lifted(gid); // handler's write-through delta (lift path)
    let ret = reconcile_gate_cache_after_mutation(
        &cache,
        "lift",
        Err::<Vec<AdmissionGate>, _>(autumn_harvest::error::HarvestError::Config(
            "simulated gate-table read error".to_string(),
        )),
    );
    assert_eq!(ret, None);

    // check() fails closed (conservative over-block: the just-lifted target's
    // matching start is re-blocked via the sentinel until a refresh recovers).
    let blocked = cache.check("wf", "gated-q", 0, None);
    assert!(
        blocked
            .as_ref()
            .is_some_and(|(id, _, _)| *id == sentinel_gate_id()),
        "check() fails closed after a failed lift reload: {blocked:?}"
    );

    // check_cached() honours the delta: the lifted gate no longer matches, so an
    // in-flight completion-trigger start proceeds (no durable false-block).
    assert!(
        cache.check_cached("wf", "gated-q", 0, None).is_none(),
        "check_cached must not match a just-lifted gate (in-flight continuation unaffected)"
    );
}

/// A not-found schedule is an authoritative 404 only when every expected shard was checked. If an
/// expected shard could not be checked (unreachable, per-shard lookup error, or no configured
/// pool), the row's existence is indeterminate. That is a 503, never a lying 404.
#[test]
fn resolve_not_found_outcome_maps_reachability_to_404_or_503() {
    assert_eq!(
        resolve_not_found_outcome(false),
        ScheduleExistenceOutcome::NotFound,
        "all expected shards checked, none had the row → authoritative 404"
    );
    assert_eq!(
        resolve_not_found_outcome(true),
        ScheduleExistenceOutcome::Indeterminate,
        "an expected shard could not be checked → 503 indeterminate"
    );
}

/// A router-known but poolless expected shard (mid shard-add rollout) must become an *unavailable*
/// run observation, never a silent omission. Then the `build_runs_response` status reads
/// `partial`/`unavailable`, not a false `complete`. No DB needed: the `None`-pool arm returns
/// synchronously without a pool.
#[tokio::test]
async fn observe_schedule_runs_shard_poolless_shard_is_unavailable_not_complete() {
    let query = autumn_harvest::ScheduleRunQuery {
        states: Vec::new(),
        origins: Vec::new(),
        since: None,
        until: None,
        cursor: None,
        limit: 21,
    };

    let obs = observe_schedule_runs_shard(
        7,
        None, // router-known shard, no pool wired up yet
        uuid::Uuid::new_v4(),
        &query,
        None,
        None,
    )
    .await;

    assert_eq!(obs.shard_id, 7);
    assert!(
        obs.error.is_some(),
        "a poolless expected shard must be an unavailable observation, not skipped"
    );
    assert_eq!(obs.runs, [] as [autumn_harvest::ScheduleRunRow; 0]);
    assert_eq!(
        obs.summary,
        [] as [autumn_harvest::ScheduleRunStateCount; 0]
    );

    // The unavailable observation, combined with a healthy inspected shard,
    // must drive the report status to `partial` — never `complete`.
    let inspected = schedule_runs::ShardRunsObservation {
        shard_id: 0,
        runs: Vec::new(),
        summary: Vec::new(),
        error: None,
    };
    let resp =
        schedule_runs::build_runs_response(uuid::Uuid::new_v4(), None, 20, vec![inspected, obs]);
    assert_eq!(
        resp.status,
        schedule_runs::RunsReportStatus::Partial,
        "one inspected + one unavailable expected shard → partial, not complete"
    );
}

/// A typo'd field name on the PATCH body must be a deserialization error
/// (`deny_unknown_fields`), never a silent all-`None` no-op body. The
/// handler maps this rejection to a 400 with a failed audit row.
#[test]
fn update_schedule_request_rejects_unknown_fields() {
    let err = serde_json::from_value::<UpdateWorkflowScheduleRequest>(serde_json::json!({
        "scheduleexpr": "interval:30"
    }))
    .expect_err("a typo'd field name must be rejected");
    assert!(
        err.to_string().contains("unknown field"),
        "error must name the unknown field: {err}"
    );
}

/// `deny_unknown_fields` must not break the tri-state
/// (`deserialize_with = deserialize_tristate`) fields: absent = outer
/// `None`, explicit JSON `null` = `Some(None)`, value = `Some(Some(v))`.
#[test]
fn update_schedule_request_tristate_fields_survive_deny_unknown_fields() {
    let absent: UpdateWorkflowScheduleRequest =
        serde_json::from_value(serde_json::json!({})).expect("empty body must parse");
    assert!(absent.end_at.is_none());
    assert!(absent.max_runs.is_none());
    assert!(absent.calendar.is_none());
    assert!(absent.retry_policy.is_none());

    let cleared: UpdateWorkflowScheduleRequest = serde_json::from_value(serde_json::json!({
        "end_at": null,
        "max_runs": null,
        "calendar": null,
        "catchup_policy": null,
        "consecutive_failure_limit": null,
        "retry_policy": null,
    }))
    .expect("explicit nulls must parse");
    assert_eq!(cleared.end_at, Some(None));
    assert_eq!(cleared.max_runs, Some(None));
    assert_eq!(cleared.calendar, Some(None));
    assert_eq!(cleared.catchup_policy, Some(None));
    assert_eq!(cleared.consecutive_failure_limit, Some(None));
    assert!(matches!(cleared.retry_policy, Some(None)));

    let set: UpdateWorkflowScheduleRequest = serde_json::from_value(serde_json::json!({
        "max_runs": 7,
        "calendar": "us-holidays",
        "workflow_name": "still_parses_for_targeted_400",
    }))
    .expect("values must parse");
    assert_eq!(set.max_runs, Some(Some(7)));
    assert_eq!(set.calendar, Some(Some("us-holidays".to_string())));
    assert_eq!(
        set.workflow_name.as_deref(),
        Some("still_parses_for_targeted_400"),
        "workflow_name must remain a declared field so its targeted 400 still fires"
    );
}

#[test]
fn merge_drain_responses_aggregates_across_shards() {
    use autumn_harvest::workers::{DrainOutcome, DrainResponse};

    let mk = |outcome: DrainOutcome, in_flight: i32, shards: Vec<i32>| DrainResponse {
        worker_id: "w1".to_string(),
        outcome,
        in_flight_count: in_flight,
        drain_deadline_at: None,
        shard_ids: shards,
        unavailable_shards: vec![],
    };

    // Shard 0 was already draining; shard 1's row was still Active and got
    // newly accepted. The aggregate must report Accepted (the stronger
    // signal), the larger in-flight count, and the union of shard ids.
    let merged = merge_drain_responses(
        mk(DrainOutcome::AlreadyDraining, 2, vec![0]),
        mk(DrainOutcome::Accepted, 5, vec![1]),
    );
    assert_eq!(merged.outcome, DrainOutcome::Accepted);
    assert_eq!(merged.in_flight_count, 5);
    let mut shards = merged.shard_ids;
    shards.sort_unstable();
    assert_eq!(shards, vec![0, 1]);

    // Ordering of the merge must not change the result.
    let merged_rev = merge_drain_responses(
        mk(DrainOutcome::Accepted, 5, vec![1]),
        mk(DrainOutcome::AlreadyDraining, 2, vec![0]),
    );
    assert_eq!(merged_rev.outcome, DrainOutcome::Accepted);
    assert_eq!(merged_rev.in_flight_count, 5);

    // A clean Accepted outranks a StaleWorker row.
    assert_eq!(
        merge_drain_responses(
            mk(DrainOutcome::StaleWorker, 0, vec![0]),
            mk(DrainOutcome::Accepted, 1, vec![1]),
        )
        .outcome,
        DrainOutcome::Accepted
    );
}

#[test]
fn dedup_workers_by_freshest_keeps_latest_heartbeat() {
    use autumn_harvest::models::HarvestWorker;
    use autumn_harvest::workers::WorkerHealth;

    let now = jiff::Timestamp::now();
    let mk = |hb: jiff::Timestamp, health: WorkerHealth| WorkerRow {
        worker: HarvestWorker {
            worker_id: "w1".to_string(),
            started_at: now,
            last_heartbeat_at: hb,
            queues: serde_json::json!(["default"]),
            shard_assignments: serde_json::json!([0, 1]),
            max_concurrency: 10,
            in_flight_count: 0,
            host: "localhost".to_string(),
            version: None,
            status: "Active".to_string(),
            drain_deadline_at: None,
            build_id: String::new(),
            deployment_name: None,
            labels: serde_json::json!({}),
            max_concurrent_sessions: 0,
            in_use_sessions: 0,
        },
        health,
        active_task_ids: vec![],
    };

    // Shard 0's copy (read first, lowest shard) is stale; shard 1's copy is
    // fresh. The dedup must keep the fresh snapshot, not the first-seen one.
    let stale = mk(
        now - jiff::SignedDuration::from_hours(1),
        WorkerHealth::Stale,
    );
    let fresh = mk(now, WorkerHealth::Healthy);
    let deduped = dedup_workers_by_freshest(vec![stale, fresh]);
    assert_eq!(deduped.len(), 1);
    assert_eq!(deduped[0].health, WorkerHealth::Healthy);
    assert_eq!(deduped[0].worker.last_heartbeat_at, now);

    // Order-independent: fresh first, stale second → still keeps fresh.
    let stale2 = mk(
        now - jiff::SignedDuration::from_hours(1),
        WorkerHealth::Stale,
    );
    let fresh2 = mk(now, WorkerHealth::Healthy);
    let deduped_rev = dedup_workers_by_freshest(vec![fresh2, stale2]);
    assert_eq!(deduped_rev.len(), 1);
    assert_eq!(deduped_rev[0].health, WorkerHealth::Healthy);
}

// ── `by_shard` must count an empty-assignment worker under the shard its row was read from
// ─────────────────────────────────────

/// Build a minimal `WorkerRow` for `by_shard` merge-layer tests.
fn worker_row_for_shard_test(
    worker_id: &str,
    hb: jiff::Timestamp,
    shard_assignments: serde_json::Value,
) -> WorkerRow {
    use autumn_harvest::models::HarvestWorker;
    use autumn_harvest::workers::WorkerHealth;

    WorkerRow {
        worker: HarvestWorker {
            worker_id: worker_id.to_string(),
            started_at: hb,
            last_heartbeat_at: hb,
            queues: serde_json::json!(["default"]),
            shard_assignments,
            max_concurrency: 10,
            in_flight_count: 0,
            host: "localhost".to_string(),
            version: None,
            status: "Active".to_string(),
            drain_deadline_at: None,
            build_id: String::new(),
            deployment_name: None,
            labels: serde_json::json!({}),
            max_concurrent_sessions: 0,
            in_use_sessions: 0,
        },
        health: WorkerHealth::Healthy,
        active_task_ids: vec![],
    }
}

#[test]
fn dedup_worker_sources_by_freshest_keeps_the_freshest_rows_source_shard() {
    let now = jiff::Timestamp::now();
    let stale_on_shard_0 = (
        0,
        worker_row_for_shard_test(
            "w1",
            now - jiff::SignedDuration::from_hours(1),
            serde_json::json!([]),
        ),
    );
    let fresh_on_shard_1 = (
        1,
        worker_row_for_shard_test("w1", now, serde_json::json!([])),
    );

    let deduped =
        dedup_worker_sources_by_freshest(vec![stale_on_shard_0, fresh_on_shard_1.clone()]);
    assert_eq!(deduped.len(), 1);
    assert_eq!(deduped[0].0, 1, "must keep the freshest row's source shard");

    // Order-independent.
    let stale_on_shard_0 = (
        0,
        worker_row_for_shard_test(
            "w1",
            now - jiff::SignedDuration::from_hours(1),
            serde_json::json!([]),
        ),
    );
    let deduped_rev = dedup_worker_sources_by_freshest(vec![fresh_on_shard_1, stale_on_shard_0]);
    assert_eq!(deduped_rev.len(), 1);
    assert_eq!(deduped_rev[0].0, 1);
}

#[test]
fn tally_by_shard_attributes_an_empty_assignment_worker_to_its_source_shard() {
    let now = jiff::Timestamp::now();
    let rows = vec![(
        7,
        worker_row_for_shard_test("auto", now, serde_json::json!([])),
    )];
    let by_shard = tally_by_shard(&rows);
    assert_eq!(by_shard.get(&7), Some(&1));
    assert_eq!(by_shard.len(), 1, "must not fabricate any other bucket");
}

#[test]
fn tally_by_shard_attributes_a_non_empty_assignment_worker_literally() {
    let now = jiff::Timestamp::now();
    // Source shard (3) is irrelevant once the list is non-empty: the
    // worker's explicit claim wins.
    let rows = vec![(
        3,
        worker_row_for_shard_test("narrow", now, serde_json::json!([1, 5])),
    )];
    let by_shard = tally_by_shard(&rows);
    assert_eq!(by_shard.get(&1), Some(&1));
    assert_eq!(by_shard.get(&5), Some(&1));
    assert_eq!(
        by_shard.get(&3),
        None,
        "the source shard itself must not gain a phantom count"
    );
    assert_eq!(by_shard.len(), 2);
}

#[test]
fn tally_by_shard_attributes_a_malformed_assignment_to_nothing() {
    let now = jiff::Timestamp::now();
    let rows = vec![(
        2,
        worker_row_for_shard_test("corrupt", now, serde_json::json!("not-an-array")),
    )];
    let by_shard = tally_by_shard(&rows);
    assert!(
        by_shard.is_empty(),
        "a malformed shard_assignments value must not be attributed anywhere: {by_shard:?}"
    );
}

#[test]
fn tally_by_shard_does_not_double_count_a_multi_shard_worker_across_the_fanout() {
    let now = jiff::Timestamp::now();
    // The same worker_id shows up once per assigned shard (replicated row),
    // as it would after the fan-out but before dedup collapses it to one.
    // Dedup must run first so the literal `[1, 3]` claim is counted once
    // per shard, not once per replica.
    let replicas = vec![
        (
            1,
            worker_row_for_shard_test("multi", now, serde_json::json!([1, 3])),
        ),
        (
            3,
            worker_row_for_shard_test("multi", now, serde_json::json!([1, 3])),
        ),
    ];
    let deduped = dedup_worker_sources_by_freshest(replicas);
    let by_shard = tally_by_shard(&deduped);
    assert_eq!(by_shard.get(&1), Some(&1));
    assert_eq!(by_shard.get(&3), Some(&1));
    assert_eq!(by_shard.len(), 2);
}

#[test]
fn heartbeat_details_truncation_borrow_decisions() {
    // Absent payload.
    assert_eq!(heartbeat_details_truncation(None, 1024), (false, None));
    // Within cap.
    let small = serde_json::json!({"processed": 4500, "total": 10000});
    let (truncated, bytes) = heartbeat_details_truncation(Some(&small), 1024);
    assert!(!truncated);
    assert_eq!(
        bytes,
        Some(serde_json::to_string(&small).unwrap().len() as u64)
    );
    // Over cap.
    let big = serde_json::json!({"blob": "x".repeat(100)});
    let (truncated, bytes) = heartbeat_details_truncation(Some(&big), 16);
    assert!(truncated);
    assert!(bytes.unwrap() > 16);
    // Zero cap is uncapped.
    assert!(!heartbeat_details_truncation(Some(&big), 0).0);
}

#[test]
fn project_heartbeat_details_none_is_absent() {
    let (payload, truncated, bytes) = project_heartbeat_details(None, 1024);
    assert!(payload.is_none());
    assert!(!truncated);
    assert!(bytes.is_none());
}

#[test]
fn project_heartbeat_details_under_cap_is_verbatim() {
    let stored = serde_json::json!({"processed": 4500, "total": 10000});
    let (payload, truncated, bytes) = project_heartbeat_details(Some(stored.clone()), 1024);
    assert_eq!(payload, Some(stored.clone()));
    assert!(!truncated);
    let expected = serde_json::to_string(&stored).unwrap().len() as u64;
    assert_eq!(bytes, Some(expected));
}

#[test]
fn project_heartbeat_details_over_cap_is_truncated() {
    let stored = serde_json::json!({"blob": "x".repeat(100)});
    let observed = serde_json::to_string(&stored).unwrap().len() as u64;
    let (payload, truncated, bytes) = project_heartbeat_details(Some(stored), 16);
    assert!(payload.is_none(), "over-cap payload must be withheld");
    assert!(truncated);
    assert_eq!(bytes, Some(observed));
    assert!(bytes.unwrap() > 16);
}

#[test]
fn project_heartbeat_details_zero_cap_is_uncapped() {
    let stored = serde_json::json!({"blob": "x".repeat(10_000)});
    let (payload, truncated, bytes) = project_heartbeat_details(Some(stored.clone()), 0);
    assert_eq!(payload, Some(stored));
    assert!(!truncated, "cap of 0 means uncapped passthrough");
    assert!(bytes.is_some());
}

fn pending_with_checkpoint(bytes: Option<u64>) -> PendingActivity {
    PendingActivity {
        activity_exec_id: "a".to_string(),
        activity_name: "act".to_string(),
        queue: "default".to_string(),
        scheduled_at: jiff::Timestamp::now(),
        attempt: 0,
        max_attempts: 1,
        task_status: "RUNNING".to_string(),
        input: None,
        input_truncated: None,
        input_omitted_for_budget: None,
        input_bytes: None,
        claimed_by_worker_id: None,
        last_heartbeat_at: None,
        heartbeat_details: bytes.map(|_| serde_json::json!({"k": "v"})),
        heartbeat_details_truncated: false,
        heartbeat_details_omitted_for_budget: false,
        heartbeat_details_bytes: bytes,
        next_retry_at: None,
        schedule_to_start_deadline: None,
        start_to_close_deadline: None,
        heartbeat_deadline: None,
        last_failure: None,
    }
}

/// A decode-active pending activity with an included decoded input of the
/// given size. `None` means no input surfaced, such as an external-handoff
/// row or an input already withheld by its own cap.
fn pending_with_input(bytes: Option<u64>) -> PendingActivity {
    PendingActivity {
        input: bytes.map(|_| serde_json::json!({"card": "4242"})),
        input_truncated: Some(false),
        input_omitted_for_budget: Some(false),
        input_bytes: bytes,
        ..pending_with_checkpoint(None)
    }
}

#[test]
fn input_budget_zero_is_disabled() {
    let mut items = vec![pending_with_input(Some(100)); 5];
    let withheld = apply_input_response_budget(&mut items, 0);
    assert!(!withheld);
    assert!(items.iter().all(|i| i.input.is_some()));
}

#[test]
fn input_budget_withholds_past_total_in_order() {
    // Budget 250: the first two (100+100) fit, and the third goes over and is withheld. The
    // checkpoint budget applies the same policy, here for decoded inputs.
    let mut items = vec![pending_with_input(Some(100)); 3];
    let withheld = apply_input_response_budget(&mut items, 250);
    assert!(withheld);
    assert!(items[0].input.is_some(), "small inputs pass through");
    assert!(items[1].input.is_some());
    assert!(items[2].input.is_none(), "over-budget input is withheld");
    assert_eq!(items[2].input_omitted_for_budget, Some(true));
    // Size is still reported for the withheld entry, and it is not marked
    // as individually truncated.
    assert_eq!(items[2].input_bytes, Some(100));
    assert_eq!(items[2].input_truncated, Some(false));
}

#[test]
fn input_budget_always_keeps_first_even_if_oversized() {
    // A single input larger than the whole budget still shows. A raised
    // per-activity input cap then keeps full visibility, like the first-kept
    // rule of the checkpoint budget.
    let mut items = vec![
        pending_with_input(Some(10_000)),
        pending_with_input(Some(10)),
    ];
    let withheld = apply_input_response_budget(&mut items, 1000);
    assert!(items[0].input.is_some(), "first is always kept");
    assert_eq!(items[0].input_omitted_for_budget, Some(false));
    assert!(items[1].input.is_none());
    assert!(withheld);
}

#[test]
fn input_budget_skips_absent_inputs() {
    // Entries with no included input (external handoffs, per-field
    // truncations) do not consume budget.
    let mut items = vec![
        pending_with_input(None),
        pending_with_input(Some(100)),
        pending_with_input(Some(100)),
    ];
    let withheld = apply_input_response_budget(&mut items, 250);
    assert!(!withheld, "200 bytes of input fit within 250");
    assert!(items[1].input.is_some());
    assert!(items[2].input.is_some());
}

#[test]
fn checkpoint_budget_zero_is_disabled() {
    let mut items = vec![pending_with_checkpoint(Some(100)); 5];
    let withheld = apply_checkpoint_response_budget(&mut items, 0);
    assert!(!withheld);
    assert!(items.iter().all(|i| i.heartbeat_details.is_some()));
}

#[test]
fn checkpoint_budget_keeps_items_within_total() {
    let mut items = vec![pending_with_checkpoint(Some(100)); 3];
    let withheld = apply_checkpoint_response_budget(&mut items, 1000);
    assert!(!withheld);
    assert!(items.iter().all(|i| i.heartbeat_details.is_some()));
    assert!(
        items
            .iter()
            .all(|i| !i.heartbeat_details_omitted_for_budget)
    );
}

#[test]
fn checkpoint_budget_withholds_past_total_in_order() {
    // Budget 250: first two (100+100) fit; third pushes over and is withheld.
    let mut items = vec![pending_with_checkpoint(Some(100)); 3];
    let withheld = apply_checkpoint_response_budget(&mut items, 250);
    assert!(withheld);
    assert!(items[0].heartbeat_details.is_some());
    assert!(items[1].heartbeat_details.is_some());
    assert!(items[2].heartbeat_details.is_none());
    assert!(items[2].heartbeat_details_omitted_for_budget);
    // Size is still reported for the withheld entry, and it is not marked as
    // individually truncated.
    assert_eq!(items[2].heartbeat_details_bytes, Some(100));
    assert!(!items[2].heartbeat_details_truncated);
}

#[test]
fn checkpoint_budget_always_keeps_first_even_if_oversized() {
    // A single checkpoint larger than the whole budget is still shown so a raised per-activity cap
    // keeps full visibility.
    let mut items = vec![
        pending_with_checkpoint(Some(10_000)),
        pending_with_checkpoint(Some(10)),
    ];
    let withheld = apply_checkpoint_response_budget(&mut items, 1000);
    assert!(items[0].heartbeat_details.is_some(), "first is always kept");
    assert!(!items[0].heartbeat_details_omitted_for_budget);
    assert!(items[1].heartbeat_details.is_none());
    assert!(withheld);
}

#[test]
fn checkpoint_budget_skips_absent_payloads() {
    // Entries with no included payload do not consume budget.
    let mut items = vec![
        pending_with_checkpoint(None),
        pending_with_checkpoint(Some(100)),
        pending_with_checkpoint(Some(100)),
    ];
    let withheld = apply_checkpoint_response_budget(&mut items, 250);
    assert!(!withheld, "200 bytes of payload fit within 250");
    assert!(items[1].heartbeat_details.is_some());
    assert!(items[2].heartbeat_details.is_some());
}

#[test]
fn checkpoint_budget_decisions_core() {
    // Disabled.
    assert_eq!(
        checkpoint_budget_decisions(&[Some(100), Some(100)], 0),
        vec![false, false]
    );
    // Within budget.
    assert_eq!(
        checkpoint_budget_decisions(&[Some(100), Some(100)], 1000),
        vec![false, false]
    );
    // Over budget: third withheld; first two fit.
    assert_eq!(
        checkpoint_budget_decisions(&[Some(100), Some(100), Some(100)], 250),
        vec![false, false, true]
    );
    // First always kept even if oversized; rest withheld.
    assert_eq!(
        checkpoint_budget_decisions(&[Some(10_000), Some(10)], 1000),
        vec![false, true]
    );
    // None entries (absent / individually truncated) never count or omit.
    assert_eq!(
        checkpoint_budget_decisions(&[None, Some(100), None, Some(200)], 250),
        vec![false, false, false, true]
    );
}

#[test]
fn dag_registration_marker_is_separate_from_workflow_registry() {
    let registry = Arc::new(HandlerRegistry::new(
        vec![autumn_harvest::WorkflowInfo {
            mcp_hints: autumn_harvest::McpHints::DEFAULT,
            quota: None,
            declared_activities: None,
            declared_children: None,
            mcp: false,
            name: "workflow_only",
            module: "tests",
            handler: |_ctx, input| Box::pin(async move { Ok(input) }),
            execution_timeout: None,
            chain_execution_timeout: None,
            concurrency: None,

            debounce: None,
            batch: None,
            throttle: None,
            max_input_bytes: None,
            sla: None,
            owner: None,
            runbook_url: None,
            severity: None,
            description: None,
            input_schema: None,
            output_schema: None,
            error_schema: None,
            retry_policy: None,
        }],
        vec![],
    ));
    let runtime = HarvestApiRuntime::new(
        registry,
        Arc::new(DagCatalog::default()),
        Arc::new(Vec::new()),
        None,
        Vec::new(),
        SchedulerMonitor::offline(),
        HarvestRetentionRuntime::disabled(autumn_harvest::RetentionConfig::default()),
        ShardRouter::single(),
    );

    assert!(!runtime.is_registered_dag("workflow_only"));

    let runtime = runtime.with_registered_dag_names(["workflow_only".to_string()]);
    assert!(runtime.is_registered_dag("workflow_only"));
}

#[test]
fn bulk_dlq_filter_is_empty_when_only_limit_set() {
    let filter: autumn_harvest::dlq::BulkDlqFilter =
        serde_json::from_str(r#"{"limit": 100}"#).unwrap();
    assert!(
        filter.is_empty(),
        "filter with only limit should be considered empty"
    );
}

#[test]
fn bulk_dlq_filter_is_not_empty_when_activity_name_set() {
    let filter: autumn_harvest::dlq::BulkDlqFilter =
        serde_json::from_str(r#"{"activity_name": "send_email"}"#).unwrap();
    assert!(!filter.is_empty());
}

#[test]
fn bulk_dlq_filter_effective_limit_defaults_to_100() {
    let filter: autumn_harvest::dlq::BulkDlqFilter =
        serde_json::from_str(r#"{"activity_name": "foo"}"#).unwrap();
    assert_eq!(filter.effective_limit(), 100);
}

#[test]
fn bulk_dlq_filter_effective_limit_hard_capped_at_1000() {
    let filter: autumn_harvest::dlq::BulkDlqFilter =
        serde_json::from_str(r#"{"activity_name": "foo", "limit": 9999}"#).unwrap();
    assert_eq!(filter.effective_limit(), 1000);
}

#[test]
fn parse_workflow_filters_defaults_to_empty_filters_with_default_limit() {
    let filters = parse_workflow_filters(&[]).expect("no params should parse");
    assert_eq!(filters.limit, DEFAULT_WORKFLOW_LIMIT);
    assert_eq!(filters.states, [] as [std::string::String; 0]);
    assert!(filters.workflow_name.is_none());
    assert_eq!(filters.search_attrs, [] as [serde_json::Value; 0]);
}

#[test]
fn parse_workflow_filters_accepts_comma_and_repeated_states() {
    let filters = parse_workflow_filters(&pairs(&[
        ("state", "RUNNING,FAILED"),
        ("state", "TIMED_OUT"),
    ]))
    .expect("multi-state should parse");
    assert_eq!(
        filters.states,
        vec![
            "RUNNING".to_string(),
            "FAILED".to_string(),
            "TIMED_OUT".to_string(),
        ]
    );
}

#[test]
fn parse_workflow_filters_rejects_unknown_state() {
    let err = parse_workflow_filters(&pairs(&[("state", "BOGUS")]))
        .expect_err("unknown state must error");
    assert!(err.to_string().contains("unknown workflow state"));
}

#[test]
fn parse_workflow_filters_builds_search_attr_predicates() {
    let filters = parse_workflow_filters(&pairs(&[
        ("search_attr", "tenant:acme"),
        ("search_attr", "customer_id:42"),
    ]))
    .expect("search_attr pairs should parse");
    assert_eq!(filters.search_attrs.len(), 2);
    assert_eq!(filters.search_attrs[0]["tenant"], "acme");
    assert_eq!(filters.search_attrs[1]["customer_id"], "42");
}

#[test]
fn parse_workflow_filters_rejects_search_attr_without_separator() {
    let err = parse_workflow_filters(&pairs(&[("search_attr", "tenant")]))
        .expect_err("missing separator must error");
    assert!(err.to_string().contains("invalid search_attr"));
}

#[test]
fn parse_workflow_filters_rejects_search_attr_with_empty_key() {
    let err = parse_workflow_filters(&pairs(&[("search_attr", ":acme")]))
        .expect_err("empty key must error");
    assert!(err.to_string().contains("missing a key"));
}

#[test]
fn parse_workflow_filters_clamps_limit_to_documented_range() {
    let filters =
        parse_workflow_filters(&pairs(&[("limit", "9001")])).expect("oversize limit should clamp");
    assert_eq!(filters.limit, MAX_WORKFLOW_LIMIT);

    let filters =
        parse_workflow_filters(&pairs(&[("limit", "0")])).expect("zero limit should clamp");
    assert_eq!(filters.limit, 1);
}

#[test]
fn parse_workflow_filters_rejects_non_numeric_limit() {
    let err = parse_workflow_filters(&pairs(&[("limit", "abc")]))
        .expect_err("non-numeric limit must error");
    assert!(err.to_string().contains("invalid limit"));
}

// ── Typed comparison & set predicates ───────────────────────

#[test]
fn coerce_scalar_keeps_every_digit_of_a_number() {
    for raw in [
        "12345678901234567890123",
        "18446744073709551616",
        "1.00000000000000000001",
    ] {
        assert_eq!(coerce_scalar(raw).to_string(), raw);
    }
    assert_eq!(coerce_scalar("+5").to_string(), "5");
    assert_eq!(coerce_scalar(".5").to_string(), "0.5");
    assert_eq!(coerce_scalar("inf"), serde_json::json!("inf"));
}

#[test]
fn legacy_search_attr_filter_keeps_every_digit() {
    let big = "12345678901234567890123";
    match parse_search_attr_filter(&format!("a:eq:{big}")).unwrap() {
        SearchAttrPredicate::Eq { value, .. } => assert_eq!(value.to_string(), big),
        other => panic!("expected eq, got {other:?}"),
    }
    match parse_search_attr_filter(&format!("a:ne:{big}")).unwrap() {
        SearchAttrPredicate::Ne { value, .. } => assert_eq!(value.to_string(), big),
        other => panic!("expected ne, got {other:?}"),
    }
    match parse_search_attr_filter(&format!("a:in:{big},2,x")).unwrap() {
        SearchAttrPredicate::In { values, .. } => {
            let texts: Vec<String> = values.iter().map(ToString::to_string).collect();
            assert_eq!(texts, [big, "2", "\"x\""]);
        }
        other => panic!("expected in, got {other:?}"),
    }
}

#[test]
fn coerce_scalar_never_builds_invalid_json() {
    // A second `+` is not a number, so the token stays a string.
    assert_eq!(coerce_scalar("++5"), serde_json::json!("++5"));
    assert_eq!(coerce_scalar("+-5"), serde_json::json!("+-5"));
    // A very long number stays a string and costs no more memory.
    let long = "1".repeat(2000);
    assert_eq!(coerce_scalar(&long), serde_json::json!(long));
}

#[test]
fn coerce_scalar_infers_number_bool_and_string() {
    assert_eq!(coerce_scalar("42"), serde_json::json!(42));
    assert_eq!(coerce_scalar("-7"), serde_json::json!(-7));
    assert_eq!(coerce_scalar("3.5"), serde_json::json!(3.5));
    assert_eq!(coerce_scalar("true"), serde_json::json!(true));
    assert_eq!(coerce_scalar("false"), serde_json::json!(false));
    assert_eq!(coerce_scalar("blocked"), serde_json::json!("blocked"));
    // "True" is not an exact bool literal -> string.
    assert_eq!(coerce_scalar("True"), serde_json::json!("True"));
}

#[test]
fn parse_search_attr_filter_eq_coerces_value() {
    match parse_search_attr_filter("amount:eq:100").expect("eq parses") {
        SearchAttrPredicate::Eq { key, value } => {
            assert_eq!(key, "amount");
            assert_eq!(value, serde_json::json!(100));
        }
        other => panic!("expected Eq, got {other:?}"),
    }
}

#[test]
fn parse_search_attr_filter_ne_coerces_value() {
    match parse_search_attr_filter("phase:ne:blocked").expect("ne parses") {
        SearchAttrPredicate::Ne { key, value } => {
            assert_eq!(key, "phase");
            assert_eq!(value, serde_json::json!("blocked"));
        }
        other => panic!("expected Ne, got {other:?}"),
    }
}

#[test]
fn parse_search_attr_filter_comparison_ops_require_numbers() {
    for (raw, op) in [
        ("amount:gt:9", CmpOp::Gt),
        ("amount:gte:9", CmpOp::Gte),
        ("amount:lt:9", CmpOp::Lt),
        ("amount:lte:9", CmpOp::Lte),
    ] {
        match parse_search_attr_filter(raw).expect("cmp parses") {
            SearchAttrPredicate::Cmp {
                key,
                op: got,
                value,
            } => {
                assert_eq!(key, "amount");
                assert_eq!(got, op);
                // Stored as the validated numeric *text*, not an f64 — so precision is preserved
                // for the SQL cast.
                assert_eq!(value, "9");
            }
            other => panic!("expected Cmp, got {other:?}"),
        }
    }
}

#[test]
fn parse_search_attr_filter_comparison_preserves_large_integer_precision() {
    // 2^53 + 1 — not exactly representable as f64. The predicate must keep
    // the exact text so the `::numeric` SQL cast compares precisely.
    match parse_search_attr_filter("amount:gt:9007199254740993").expect("cmp parses") {
        SearchAttrPredicate::Cmp { value, .. } => {
            assert_eq!(value, "9007199254740993");
        }
        other => panic!("expected Cmp, got {other:?}"),
    }
}

#[test]
fn parse_search_attr_filter_eq_ne_trim_whitespace_before_coercion() {
    // Surrounding whitespace must not flip the inferred type: a trimmed numeric value coerces to a
    // number, not a string.
    match parse_search_attr_filter("amount:eq: 100").expect("eq parses") {
        SearchAttrPredicate::Eq { value, .. } => {
            assert_eq!(value, serde_json::json!(100));
        }
        other => panic!("expected Eq, got {other:?}"),
    }
    match parse_search_attr_filter("phase:ne: blocked ").expect("ne parses") {
        SearchAttrPredicate::Ne { value, .. } => {
            assert_eq!(value, serde_json::json!("blocked"));
        }
        other => panic!("expected Ne, got {other:?}"),
    }
}

#[test]
fn parse_search_attr_filter_rejects_non_numeric_comparison_value() {
    let err =
        parse_search_attr_filter("amount:gt:lots").expect_err("non-numeric gt value must error");
    let msg = err.to_string();
    assert!(msg.contains("gt"), "message should name the op: {msg}");
    assert!(
        msg.contains("numeric"),
        "message should mention numeric: {msg}"
    );
}

#[test]
fn parse_search_attr_filter_in_splits_and_coerces() {
    match parse_search_attr_filter("phase:in:blocked,awaiting_approval").expect("in parses") {
        SearchAttrPredicate::In { key, values } => {
            assert_eq!(key, "phase");
            assert_eq!(
                values,
                vec![
                    serde_json::json!("blocked"),
                    serde_json::json!("awaiting_approval"),
                ]
            );
        }
        other => panic!("expected In, got {other:?}"),
    }
}

#[test]
fn parse_search_attr_filter_in_coerces_numeric_set() {
    match parse_search_attr_filter("retry_count:in:1,2,3").expect("numeric in parses") {
        SearchAttrPredicate::In { values, .. } => {
            assert_eq!(
                values,
                vec![
                    serde_json::json!(1),
                    serde_json::json!(2),
                    serde_json::json!(3),
                ]
            );
        }
        other => panic!("expected In, got {other:?}"),
    }
}

#[test]
fn parse_search_attr_filter_exists_takes_no_value() {
    match parse_search_attr_filter("phase:exists").expect("exists parses") {
        SearchAttrPredicate::Exists { key } => assert_eq!(key, "phase"),
        other => panic!("expected Exists, got {other:?}"),
    }
}

#[test]
fn parse_search_attr_filter_rejects_value_on_exists() {
    let err =
        parse_search_attr_filter("phase:exists:oops").expect_err("exists with value must error");
    assert!(err.to_string().contains("exists"));
}

#[test]
fn parse_search_attr_filter_rejects_unknown_op() {
    let err = parse_search_attr_filter("amount:between:1").expect_err("unknown op must error");
    let msg = err.to_string();
    assert!(
        msg.contains("between") || msg.contains("operator"),
        "msg: {msg}"
    );
}

#[test]
fn parse_search_attr_filter_rejects_nested_path_key() {
    let err = parse_search_attr_filter("a.b:eq:1").expect_err("nested path key must error");
    let msg = err.to_string();
    assert!(
        msg.contains("nested") || msg.contains("top-level"),
        "msg: {msg}"
    );
}

#[test]
fn parse_search_attr_filter_rejects_empty_key() {
    let err = parse_search_attr_filter(":eq:1").expect_err("empty key must error");
    assert!(err.to_string().contains("key"));
}

#[test]
fn parse_search_attr_filter_rejects_missing_value_for_eq() {
    let err = parse_search_attr_filter("amount:eq").expect_err("eq without value must error");
    assert!(err.to_string().contains("value") || err.to_string().contains("eq"));
}

#[test]
fn parse_search_attr_filter_value_may_contain_colon() {
    // RFC 3339 timestamps contain ':'; the value is the splitn(3) remainder.
    match parse_search_attr_filter("ts:eq:2026-01-01T00:00:00Z").expect("colon value parses") {
        SearchAttrPredicate::Eq { key, value } => {
            assert_eq!(key, "ts");
            assert_eq!(value, serde_json::json!("2026-01-01T00:00:00Z"));
        }
        other => panic!("expected Eq, got {other:?}"),
    }
}

#[test]
fn parse_workflow_filters_collects_search_attr_filter_predicates() {
    let filters = parse_workflow_filters(&pairs(&[
        ("search_attr_filter", "amount:gt:10000"),
        ("search_attr_filter", "phase:in:blocked,awaiting_approval"),
    ]))
    .expect("predicates parse");
    assert_eq!(filters.search_attr_predicates.len(), 2);
    assert!(matches!(
        filters.search_attr_predicates[0],
        SearchAttrPredicate::Cmp { op: CmpOp::Gt, .. }
    ));
    assert!(matches!(
        filters.search_attr_predicates[1],
        SearchAttrPredicate::In { .. }
    ));
}

#[test]
fn parse_workflow_filters_legacy_search_attr_is_unchanged_string_containment() {
    // Legacy shorthand: the value is always a JSON string,
    // not coerced to a number.
    let filters = parse_workflow_filters(&pairs(&[("search_attr", "customer_id:42")]))
        .expect("legacy search_attr parses");
    assert_eq!(filters.search_attrs.len(), 1);
    assert_eq!(
        filters.search_attrs[0]["customer_id"],
        serde_json::json!("42")
    );
    assert!(filters.search_attr_predicates.is_empty());
}

#[test]
fn parse_workflow_filters_propagates_search_attr_filter_errors() {
    let err = parse_workflow_filters(&pairs(&[("search_attr_filter", "amount:gt:nope")]))
        .expect_err("bad predicate must propagate 400");
    assert!(err.to_string().contains("numeric"));
}

#[test]
fn parse_external_handoff_filters_accepts_all_filters() {
    let filters = parse_external_handoff_filters(&pairs(&[
        ("state", "pending,failed"),
        ("workflow_name", "billing_checkout"),
        ("execution_id", "00000000-0000-0000-0000-000000000001"),
        ("activity_name", "manager_approval"),
        ("token", "11111111-1111-4111-8111-111111111111"),
        ("shard_id", "2"),
        ("due_before", "2026-05-08T12:00:00Z"),
        ("updated_before", "2026-05-08T13:00:00Z"),
        ("limit", "9001"),
    ]))
    .expect("handoff filters should parse");

    assert_eq!(filters.states, vec!["PENDING", "FAILED"]);
    assert_eq!(filters.workflow_name.as_deref(), Some("billing_checkout"));
    assert!(filters.execution_id.is_some());
    assert_eq!(filters.activity_name.as_deref(), Some("manager_approval"));
    assert!(filters.token.is_some());
    assert_eq!(filters.shard_id, Some(2));
    assert!(filters.due_before.is_some());
    assert!(filters.updated_before.is_some());
    assert_eq!(filters.limit, MAX_EXTERNAL_HANDOFF_LIMIT);
}

#[test]
fn parse_external_handoff_filters_rejects_unknown_state() {
    let err = parse_external_handoff_filters(&pairs(&[("state", "zombie")]))
        .expect_err("unknown handoff state must error");
    assert!(err.to_string().contains("unknown external handoff state"));
}

#[test]
fn parse_workflow_filters_ignores_unknown_query_keys() {
    let filters = parse_workflow_filters(&pairs(&[("ignored", "value")]))
        .expect("unknown keys should be skipped");
    assert_eq!(filters.states, [] as [std::string::String; 0]);
    assert!(filters.workflow_name.is_none());
}

#[test]
fn parse_workflow_filters_parses_sla_breached_flag() {
    // Absent → false.
    let absent = parse_workflow_filters(&pairs(&[])).expect("empty filters parse");
    assert!(!absent.sla_breached);

    // Explicit true (case-insensitive).
    let on = parse_workflow_filters(&pairs(&[("sla_breached", "TRUE")]))
        .expect("sla_breached=true parses");
    assert!(on.sla_breached);

    // Explicit false.
    let off = parse_workflow_filters(&pairs(&[("sla_breached", "false")]))
        .expect("sla_breached=false parses");
    assert!(!off.sla_breached);

    // Any non-"true" value is treated as false, never an error.
    let other = parse_workflow_filters(&pairs(&[("sla_breached", "1")]))
        .expect("sla_breached=1 parses without error");
    assert!(!other.sla_breached);
}

#[test]
fn parse_workflow_filters_parses_nd_blocked_flag() {
    // Absent → false.
    let absent = parse_workflow_filters(&pairs(&[])).expect("empty filters parse");
    assert!(!absent.nd_blocked);

    // Explicit true (case-insensitive).
    let on =
        parse_workflow_filters(&pairs(&[("nd_blocked", "TRUE")])).expect("nd_blocked=true parses");
    assert!(on.nd_blocked);

    // Explicit false.
    let off = parse_workflow_filters(&pairs(&[("nd_blocked", "false")]))
        .expect("nd_blocked=false parses");
    assert!(!off.nd_blocked);

    // Any non-"true" value is treated as false, never an error.
    let other = parse_workflow_filters(&pairs(&[("nd_blocked", "1")]))
        .expect("nd_blocked=1 parses without error");
    assert!(!other.nd_blocked);
}

#[test]
fn parse_workflow_filters_parses_legal_hold_flag() {
    // Absent → false.
    let absent = parse_workflow_filters(&pairs(&[])).expect("empty filters parse");
    assert!(!absent.legal_hold);

    // Explicit true (case-insensitive).
    let on =
        parse_workflow_filters(&pairs(&[("legal_hold", "TRUE")])).expect("legal_hold=true parses");
    assert!(on.legal_hold);

    // Explicit false and any non-"true" value → false, never an error.
    let off = parse_workflow_filters(&pairs(&[("legal_hold", "false")]))
        .expect("legal_hold=false parses");
    assert!(!off.legal_hold);
    let other = parse_workflow_filters(&pairs(&[("legal_hold", "1")]))
        .expect("legal_hold=1 parses without error");
    assert!(!other.legal_hold);
}

#[test]
fn parse_workflow_filters_parses_start_source() {
    // Absent → None.
    let absent = parse_workflow_filters(&pairs(&[])).expect("empty filters parse");
    assert!(absent.start_source.is_none());

    // A known variant (case-insensitive, trimmed) is accepted verbatim.
    let known = parse_workflow_filters(&pairs(&[("start_source", " Schedule ")]))
        .expect("start_source=schedule parses");
    assert_eq!(known.start_source.as_deref(), Some("schedule"));

    // The literal "unknown" is accepted (matches NULL / pre-upgrade rows).
    let unknown = parse_workflow_filters(&pairs(&[("start_source", "unknown")]))
        .expect("start_source=unknown parses");
    assert_eq!(unknown.start_source.as_deref(), Some("unknown"));

    // A blank / whitespace-only value is treated as absent (no filter),
    // matching the state/workflow_name/owner siblings — never a 400.
    let blank = parse_workflow_filters(&pairs(&[("start_source", "   ")]))
        .expect("blank start_source parses as absent");
    assert!(blank.start_source.is_none());
    let empty = parse_workflow_filters(&pairs(&[("start_source", "")]))
        .expect("empty start_source parses as absent");
    assert!(empty.start_source.is_none());

    // An unrecognized value is a 400, never a silent empty filter.
    let err = parse_workflow_filters(&pairs(&[("start_source", "bogus")]))
        .expect_err("start_source=bogus must be rejected");
    assert!(
        format!("{err:?}").contains("invalid start_source"),
        "error should name the invalid start_source: {err:?}"
    );
}

#[test]
fn parse_workflow_children_filters_accepts_statuses_limit_and_depth() {
    let filters = parse_workflow_children_filters(&pairs(&[
        ("status", "Failed,Running"),
        ("status", "TimedOut"),
        ("workflow_name", "billing_child"),
        ("limit", "9001"),
        ("depth", "2"),
    ]))
    .expect("children filters should parse");

    assert_eq!(
        filters.statuses,
        vec![
            "FAILED".to_string(),
            "RUNNING".to_string(),
            "TIMED_OUT".to_string(),
        ]
    );
    assert_eq!(filters.workflow_name.as_deref(), Some("billing_child"));
    assert_eq!(filters.limit, MAX_WORKFLOW_CHILDREN_LIMIT);
    assert_eq!(filters.max_depth, 2);
}

#[test]
fn parse_workflow_children_filters_accepts_continued_as_new() {
    let filters = parse_workflow_children_filters(&pairs(&[("status", "ContinuedAsNew")]))
        .expect("ContinuedAsNew is a valid workflow execution state");

    assert_eq!(filters.statuses, vec!["CONTINUED_AS_NEW".to_string()]);
}

#[test]
fn parse_workflow_children_filters_accepts_paused() {
    // PAUSED is a non-terminal active state: it must be a valid child-status filter so operators
    // can narrow children to paused runs.
    let filters = parse_workflow_children_filters(&pairs(&[("status", "Paused")]))
        .expect("Paused is a valid workflow execution state");

    assert_eq!(filters.statuses, vec!["PAUSED".to_string()]);
    assert_eq!(workflow_child_status_label("PAUSED"), "Paused");
}

#[test]
fn parse_workflow_children_filters_rejects_depth_above_cap() {
    let err = parse_workflow_children_filters(&pairs(&[("depth", "6")]))
        .expect_err("depth above cap must error");
    assert!(err.to_string().contains("exceeds maximum"));
}

#[test]
fn parse_workflow_children_filters_rejects_unknown_status() {
    let err = parse_workflow_children_filters(&pairs(&[("status", "Zombie")]))
        .expect_err("unknown child status must error");
    assert!(err.to_string().contains("unknown workflow child status"));
}

#[test]
fn backfill_prior_precheck_treats_zero_as_no_prior_run() {
    assert_eq!(
        classify_backfill_prior_count(Ok(0)),
        BackfillPriorPrecheck::NoPriorRun
    );
}

#[test]
fn backfill_prior_precheck_treats_positive_count_as_existing_run() {
    assert_eq!(
        classify_backfill_prior_count(Ok(1)),
        BackfillPriorPrecheck::PriorRunExists
    );
}

#[test]
fn backfill_prior_precheck_treats_count_error_as_failure() {
    let decision =
        classify_backfill_prior_count(Err(diesel::result::Error::RollbackErrorOnCommit {
            rollback_error: Box::new(diesel::result::Error::NotFound),
            commit_error: Box::new(diesel::result::Error::NotFound),
        }));

    assert!(
        matches!(decision, BackfillPriorPrecheck::PrecheckFailed(_)),
        "count errors must not be interpreted as no prior run: {decision:?}"
    );
}

#[test]
fn backfill_running_count_keeps_successful_counts() {
    assert_eq!(
        classify_backfill_running_count(Ok(7)),
        BackfillRunningCountCheck::Count(7)
    );
}

#[test]
fn backfill_running_count_treats_query_error_as_failure() {
    let decision =
        classify_backfill_running_count(Err(diesel::result::Error::RollbackErrorOnCommit {
            rollback_error: Box::new(diesel::result::Error::NotFound),
            commit_error: Box::new(diesel::result::Error::NotFound),
        }));

    assert!(
        matches!(decision, BackfillRunningCountCheck::CountFailed(_)),
        "running-count errors must not be used as zero before dispatch: {decision:?}"
    );
}

#[test]
fn parse_reuse_policy_none_defaults_to_allow_duplicate() {
    assert_eq!(
        parse_reuse_policy(None).unwrap(),
        WorkflowIdReusePolicy::AllowDuplicate
    );
}

#[test]
fn parse_reuse_policy_empty_string_defaults_to_allow_duplicate() {
    assert_eq!(
        parse_reuse_policy(Some("")).unwrap(),
        WorkflowIdReusePolicy::AllowDuplicate
    );
}

#[test]
fn parse_reuse_policy_accepts_all_known_values() {
    use WorkflowIdReusePolicy::*;
    let cases = [
        ("allow_duplicate", AllowDuplicate),
        ("reject_duplicate", RejectDuplicate),
        ("allow_duplicate_failed_only", AllowDuplicateFailedOnly),
        ("terminate_if_running", TerminateIfRunning),
    ];
    for (input, expected) in cases {
        assert_eq!(
            parse_reuse_policy(Some(input)).unwrap(),
            expected,
            "failed for '{input}'"
        );
    }
}

#[test]
fn parse_reuse_policy_unknown_value_returns_400_error() {
    let err = parse_reuse_policy(Some("bogus_policy")).expect_err("unknown value must error");
    let msg = err.to_string();
    assert!(
        msg.contains("bogus_policy"),
        "offending value must be echoed in error: {msg}"
    );
    assert!(
        msg.contains("unknown reuse_policy"),
        "error must mention unknown reuse_policy: {msg}"
    );
}

#[test]
fn parse_reuse_policy_unknown_value_is_not_silent_fallback() {
    // Ensure "allow_DUPLICATE" (wrong case) is rejected, not silently coerced.
    assert!(
        parse_reuse_policy(Some("allow_DUPLICATE")).is_err(),
        "wrong case must not silently fall back"
    );
}

// -- conflict_policy parsing --

#[test]
fn parse_conflict_policy_none_and_empty_and_unspecified_default_to_unspecified() {
    for raw in [None, Some(""), Some("unspecified")] {
        assert_eq!(
            parse_conflict_policy(raw).unwrap(),
            WorkflowIdConflictPolicy::Unspecified,
            "failed for {raw:?}"
        );
    }
}

#[test]
fn parse_conflict_policy_accepts_all_known_values() {
    use WorkflowIdConflictPolicy::{Fail, TerminateExisting, Unspecified, UseExisting};
    let cases = [
        ("unspecified", Unspecified),
        ("fail", Fail),
        ("use_existing", UseExisting),
        ("terminate_existing", TerminateExisting),
    ];
    for (input, expected) in cases {
        assert_eq!(
            parse_conflict_policy(Some(input)).unwrap(),
            expected,
            "failed for '{input}'"
        );
    }
}

#[test]
fn parse_conflict_policy_unknown_value_returns_400_error() {
    let err = parse_conflict_policy(Some("bogus_conflict")).expect_err("unknown value must error");
    let msg = err.to_string();
    assert!(
        msg.contains("bogus_conflict"),
        "offending value must be echoed in error: {msg}"
    );
    assert!(
        msg.contains("unknown conflict_policy"),
        "error must mention unknown conflict_policy: {msg}"
    );
}

// -- conflict_from precision --

#[test]
fn conflict_from_maps_already_terminal_config_to_409() {
    let err = HarvestError::Config(
        "workflow execution 00000000-0000-4000-8000-000000000001 is already terminal \
             (COMPLETED)"
            .to_string(),
    );
    assert_eq!(
        conflict_from(err).status(),
        axum::http::StatusCode::CONFLICT
    );
}

#[test]
fn conflict_from_excludes_the_retry_chain_max_depth_guard() {
    // `resolve_live_attempt_id`'s retry-chain max-depth guard is surfaced on the cancel/pause
    // live-attempt-routing call path via its own typed variant, not `Config`. It must NOT be
    // reported as a 409 resource-state conflict. It is an operational/corrupted-chain failure, not
    // "the workflow already finished."
    let err = HarvestError::RetryChainMaxDepthExceeded {
        exec_id: ExecutionId::new_for_shard(ShardId::new(0)),
        max_depth: 256,
    };
    assert_ne!(
        conflict_from(err).status(),
        axum::http::StatusCode::CONFLICT
    );
}

#[test]
fn conflict_from_excludes_an_invalid_parent_close_policy() {
    // `apply_parent_close_cascade`'s parse of a corrupted stored `parent_close_policy` column is
    // reached from the same cancel/terminate transaction as a genuine "already terminal" conflict.
    // It can fire even on a still-`RUNNING` parent. It must NOT be reported as a 409 resource-state
    // conflict. It is a data-integrity fault, not proof the workflow already finished.
    let err = HarvestError::InvalidParentClosePolicy {
        child_exec_id: ExecutionId::new_for_shard(ShardId::new(0)),
        raw: "not-a-real-policy".to_string(),
    };
    assert_ne!(
        conflict_from(err).status(),
        axum::http::StatusCode::CONFLICT
    );
}

#[test]
fn conflict_from_still_maps_other_state_conflicts_to_409() {
    // Callers besides cancel/pause/rerun route their own distinct state-conflict messages through
    // this same helper as `Config`. One example: `POST /admin/build-routing/ramp` without a base
    // policy. `conflict_from` must default every `Config` to 409, excluding only
    // `RetryChainMaxDepthExceeded` above.
    let err = HarvestError::Config(
        "cannot set a build ramp for queue 'no-base-policy': no base build policy is \
             configured"
            .to_string(),
    );
    assert_eq!(
        conflict_from(err).status(),
        axum::http::StatusCode::CONFLICT
    );
}

#[test]
fn conflict_from_config_is_not_spoofable_by_interpolated_text() {
    // A message-content match on `Config` is spoofable. Caller-controlled text can land inside an
    // unrelated conflict, e.g. a queue name containing "exceeds the maximum walk depth". The
    // retry-chain guard is excluded by its own typed variant, not by inspecting message text. A
    // `Config` conflict carrying that exact phrase still maps to 409. The classification does not
    // read the message at all.
    let err = HarvestError::Config(
        "cannot set a build ramp for queue 'exceeds the maximum walk depth of 256': no base \
             build policy is configured"
            .to_string(),
    );
    assert_eq!(
        conflict_from(err).status(),
        axum::http::StatusCode::CONFLICT
    );
}

#[test]
fn parse_conflict_policy_unknown_value_is_not_silent_fallback() {
    // Wrong-case must be rejected, not silently coerced to Unspecified.
    assert!(
        parse_conflict_policy(Some("USE_EXISTING")).is_err(),
        "wrong case must not silently fall back"
    );
}

// -- Worker filter parsing via API wrapper --

#[test]
fn parse_worker_filters_api_defaults_when_no_params() {
    let f = parse_worker_filters_api(&[]).expect("empty params should succeed");
    assert_eq!(f.limit, WorkerFilters::DEFAULT_LIMIT);
    assert!(f.queue.is_none());
    assert!(f.shard_id.is_none());
    assert!(f.status.is_none());
    assert!(f.health.is_none());
}

#[test]
fn parse_worker_filters_api_accepts_queue_filter() {
    let f = parse_worker_filters_api(&pairs(&[("queue", "email-workers")])).unwrap();
    assert_eq!(f.queue.as_deref(), Some("email-workers"));
}

#[test]
fn parse_worker_filters_api_accepts_all_status_values() {
    for status in ["Active", "Draining", "Stopped"] {
        let f = parse_worker_filters_api(&pairs(&[("status", status)])).unwrap();
        assert_eq!(f.status.as_deref(), Some(status), "failed for {status}");
    }
}

#[test]
fn parse_worker_filters_api_rejects_unknown_status_with_400() {
    let err = parse_worker_filters_api(&pairs(&[("status", "zombie")])).unwrap_err();
    assert!(err.to_string().contains("unknown status"), "error: {err}");
}

#[test]
fn parse_worker_filters_api_accepts_health_healthy_and_stale() {
    let f = parse_worker_filters_api(&pairs(&[("health", "healthy")])).unwrap();
    assert_eq!(f.health, Some(WorkerHealth::Healthy));

    let f = parse_worker_filters_api(&pairs(&[("health", "stale")])).unwrap();
    assert_eq!(f.health, Some(WorkerHealth::Stale));
}

#[test]
fn parse_worker_filters_api_rejects_unknown_health_with_400() {
    let err = parse_worker_filters_api(&pairs(&[("health", "unknown")])).unwrap_err();
    assert!(err.to_string().contains("unknown health"), "error: {err}");
}

#[test]
fn parse_worker_filters_api_accepts_shard_id() {
    let f = parse_worker_filters_api(&pairs(&[("shard_id", "2")])).unwrap();
    assert_eq!(f.shard_id, Some(2));
}

#[test]
fn parse_worker_filters_api_rejects_non_integer_shard_id() {
    let err = parse_worker_filters_api(&pairs(&[("shard_id", "bad")])).unwrap_err();
    assert!(err.to_string().contains("invalid shard_id"), "error: {err}");
}

#[test]
fn parse_worker_filters_api_clamps_limit() {
    let f = parse_worker_filters_api(&pairs(&[("limit", "99999")])).unwrap();
    assert_eq!(f.limit, WorkerFilters::MAX_LIMIT);

    let f = parse_worker_filters_api(&pairs(&[("limit", "0")])).unwrap();
    assert_eq!(f.limit, 1);
}

#[test]
fn harvest_api_state_stale_threshold_defaults_to_10s() {
    let state = HarvestApiState::new();
    assert_eq!(
        state.worker_stale_threshold(),
        std::time::Duration::from_secs(10)
    );
}

#[test]
fn harvest_api_state_stale_threshold_can_be_overridden() {
    let state = HarvestApiState::new();
    state.set_worker_stale_threshold(std::time::Duration::from_secs(20));
    assert_eq!(
        state.worker_stale_threshold(),
        std::time::Duration::from_secs(20)
    );
}

// Only `NotFound` with a known row returns that row.
#[test]
fn last_known_on_not_found_swallows_only_not_found_1821() {
    let last = stub_workflow_execution();
    let id = last.id;
    let kept = last_known_on_not_found(HarvestError::NotFound("gone".into()), Some(last.clone()));
    assert_eq!(kept.ok().map(|e| e.id), Some(id));
    assert!(last_known_on_not_found(HarvestError::NotFound("gone".into()), None).is_err());
    assert!(last_known_on_not_found(HarvestError::Config("x".into()), Some(last)).is_err());
}

// Stored update ids depend on these exact namespace bytes.
#[test]
fn update_id_namespace_keeps_its_bytes_1821() {
    assert_eq!(
        UPDATE_ID_NAMESPACE.to_string(),
        "6ba7b810-9dad-11d1-80b4-00c04fd430c8"
    );
}

// One poisoned state cell must not fail every later request.
#[test]
fn harvest_api_state_survives_a_poisoned_cell_1821() {
    let state = HarvestApiState::new();
    let cell = Arc::clone(&state.worker_stale_threshold);
    let joined = std::thread::spawn(move || {
        let _held = cell.lock();
        panic!("poison the api state cell");
    })
    .join();
    assert!(joined.is_err(), "the poisoner thread must panic");
    assert!(state.worker_stale_threshold.is_poisoned());

    state.set_worker_stale_threshold(std::time::Duration::from_secs(20));
    assert_eq!(
        state.worker_stale_threshold(),
        std::time::Duration::from_secs(20)
    );
}

// -- Drain: default deadline from shutdown timeout

#[test]
fn harvest_api_state_shutdown_timeout_defaults_to_the_worker_default() {
    let state = HarvestApiState::new();
    assert_eq!(
        state.worker_shutdown_timeout(),
        autumn_harvest::builder::DEFAULT_SHUTDOWN_TIMEOUT
    );
}

#[test]
fn harvest_api_state_shutdown_timeout_can_be_overridden() {
    let state = HarvestApiState::new();
    state.set_worker_shutdown_timeout(std::time::Duration::from_secs(60));
    assert_eq!(
        state.worker_shutdown_timeout(),
        std::time::Duration::from_secs(60)
    );
}

#[test]
fn workflow_result_wait_query_defaults_to_zero() {
    let wait = parse_workflow_result_wait_query(&[], std::time::Duration::from_secs(30)).unwrap();
    assert_eq!(wait, std::time::Duration::ZERO);
}

#[test]
fn workflow_result_wait_query_accepts_ms_and_caps_to_configured_max() {
    let wait = parse_workflow_result_wait_query(
        &pairs(&[("wait", "250ms")]),
        std::time::Duration::from_secs(30),
    )
    .unwrap();
    assert_eq!(wait, std::time::Duration::from_millis(250));

    let wait = parse_workflow_result_wait_query(
        &pairs(&[("wait", "45s")]),
        std::time::Duration::from_secs(2),
    )
    .unwrap();
    assert_eq!(wait, std::time::Duration::from_secs(2));
}

#[test]
fn workflow_result_wait_query_rejects_invalid_duration() {
    let error = parse_workflow_result_wait_query(
        &pairs(&[("wait", "forever")]),
        std::time::Duration::from_secs(30),
    )
    .expect_err("invalid wait duration must fail");

    assert!(
        error.to_string().contains("invalid wait"),
        "unexpected error: {error}"
    );
}

#[test]
fn workflow_result_pending_response_is_204_with_retry_after() {
    let response = workflow_result_pending_response();

    assert_eq!(response.status(), StatusCode::NO_CONTENT);
    assert_eq!(
        response.headers().get(axum::http::header::RETRY_AFTER),
        Some(&axum::http::HeaderValue::from_static("1"))
    );
}

#[test]
fn workflow_result_response_returns_204_for_running_snapshot() {
    let response = workflow_result_response(WorkflowResult::running());

    assert_eq!(response.status(), StatusCode::NO_CONTENT);
}

#[tokio::test]
async fn workflow_result_immediate_snapshot_does_not_require_listener_config() {
    let Some((database_url, _container)) = setup_workflow_result_database().await else {
        return;
    };
    let exec_id = ExecutionId::new();
    let mut conn = <diesel_async::AsyncPgConnection as diesel_async::AsyncConnection>::establish(
        &database_url,
    )
    .await
    .expect("failed to connect to workflow result database");
    autumn_harvest::start_or_load_workflow_execution_with_metrics(
        &mut conn,
        autumn_harvest::StartWorkflowParams {
            workflow_name: "snapshot_listenerless",
            workflow_id: "snapshot-listenerless-1",
            exec_id,
            input: serde_json::json!({ "ok": true }).into(),
            parent_id: None,
            queue_name: "default",
            execution_timeout: None,
            memo: None,
            search_attrs: None,
            reuse_policy: WorkflowIdReusePolicy::AllowDuplicate,
            conflict_policy: autumn_harvest::types::WorkflowIdConflictPolicy::Unspecified,
            trace_context: None,
            max_execution_timeout_ceiling: None,
            chain_execution_timeout: None,
            max_workflow_chain_timeout_ceiling: None,
            inherited_chain_deadline_at: None,
            concurrency_key: None,
            concurrency_limit: None,
            concurrency_on_conflict: autumn_harvest::concurrency::ConcurrencyOnConflict::Defer,
            priority: Priority::default(),
            max_workflow_input_bytes: 0,
            start_at: None,
            delay: None,
            max_workflow_start_delay: None,
            owner: None,
            runbook_url: None,
            severity: None,
            context_headers: None,

            sla: None,
            schedule_id: None,
            scheduled_for: None,
            workflow_attempt: 1,
            workflow_retry_policy: None,
            workflow_retry_source: autumn_harvest::workflow_retry::RetryPolicySource::Type,
            retry_of_exec_id: None,
            max_workflow_attempts_ceiling: None,
            origin: None,
            completion_callbacks: None,
            start_source: autumn_harvest::StartSource::Api,
            start_source_ref: None,
            started_by: None,
            fairness_key: None,
            tenant: None,
        },
        None,
        None,
    )
    .await
    .expect("workflow execution should be seeded");

    let state = HarvestApiState::new();
    state.install_storage_pool(crate::state::HarvestDbPool::single(
        workflow_result_test_pool(&database_url),
    ));

    let response = get_workflow_result(
        Extension(state),
        Path(exec_id.to_string()),
        axum::extract::RawQuery(None),
        axum::http::HeaderMap::new(),
        None,
    )
    .await;

    assert_eq!(response.status(), StatusCode::NO_CONTENT);
}

/// `start_harvest_runtime` in `Plugin::build` calls `install_storage_pool` before
/// an `.await` that yields (the boot-time admission-gate load). It calls `install(runtime)` only
/// after that. So a request can reach `admit_update` with a working storage pool while
/// `api_state.runtime()` still errors. This test builds that state (storage pool installed, runtime
/// never installed). It asserts that `admit_update` fails closed and does not skip the validator
/// check.
#[tokio::test]
#[allow(clippy::too_many_lines)]
async fn admit_update_fails_closed_when_storage_pool_ready_but_runtime_not_installed() {
    let Some((database_url, _container)) = setup_workflow_result_database().await else {
        return;
    };
    let exec_id = ExecutionId::new();
    let mut conn = <diesel_async::AsyncPgConnection as diesel_async::AsyncConnection>::establish(
        &database_url,
    )
    .await
    .expect("failed to connect to admit_update test database");
    autumn_harvest::start_or_load_workflow_execution_with_metrics(
        &mut conn,
        autumn_harvest::StartWorkflowParams {
            workflow_name: "admit_update_no_runtime",
            workflow_id: "admit-update-no-runtime-1",
            exec_id,
            input: serde_json::json!({ "ok": true }).into(),
            parent_id: None,
            queue_name: "default",
            execution_timeout: None,
            memo: None,
            search_attrs: None,
            reuse_policy: WorkflowIdReusePolicy::AllowDuplicate,
            conflict_policy: autumn_harvest::types::WorkflowIdConflictPolicy::Unspecified,
            trace_context: None,
            max_execution_timeout_ceiling: None,
            chain_execution_timeout: None,
            max_workflow_chain_timeout_ceiling: None,
            inherited_chain_deadline_at: None,
            concurrency_key: None,
            concurrency_limit: None,
            concurrency_on_conflict: autumn_harvest::concurrency::ConcurrencyOnConflict::Defer,
            priority: Priority::default(),
            max_workflow_input_bytes: 0,
            start_at: None,
            delay: None,
            max_workflow_start_delay: None,
            owner: None,
            runbook_url: None,
            severity: None,
            context_headers: None,

            sla: None,
            schedule_id: None,
            scheduled_for: None,
            workflow_attempt: 1,
            workflow_retry_policy: None,
            workflow_retry_source: autumn_harvest::workflow_retry::RetryPolicySource::Type,
            retry_of_exec_id: None,
            max_workflow_attempts_ceiling: None,
            origin: None,
            completion_callbacks: None,
            start_source: autumn_harvest::StartSource::Api,
            start_source_ref: None,
            started_by: None,
            fairness_key: None,
            tenant: None,
        },
        None,
        None,
    )
    .await
    .expect("workflow execution should be seeded");

    // Deliberately install ONLY the storage pool -- never call
    // `state.install(runtime)` -- to reproduce the plugin-startup
    // window described above.
    let state = HarvestApiState::new();
    state.install_storage_pool(crate::state::HarvestDbPool::single(
        workflow_result_test_pool(&database_url),
    ));

    let response = admit_update(
        Extension(state),
        Path((exec_id.to_string(), "some_update".to_string())),
        Query(AdmitUpdateQuery {
            wait: None,
            timeout_secs: None,
        }),
        Json(AdmitUpdateRequest {
            input: serde_json::json!({}),
        }),
    )
    .await;

    assert_eq!(
        response.status(),
        StatusCode::BAD_REQUEST,
        "admit_update must fail closed when the runtime isn't installed yet, not silently \
             admit"
    );
    let body = axum::body::to_bytes(response.into_body(), usize::MAX)
        .await
        .expect("response body must be readable");
    let body_text = String::from_utf8_lossy(&body);
    assert!(
        body_text.contains("harvest runtime is not started"),
        "expected the runtime-not-started error, got: {body_text}"
    );

    // And the update must NOT have been durably admitted -- no
    // UpdateAdmitted event should exist for this execution.
    let history = autumn_harvest::store::load_history_undecoded(&mut conn, exec_id)
        .await
        .expect("history should load");
    assert!(
        !history.events.iter().any(|e| matches!(
            e,
            autumn_harvest::event::WorkflowEvent::UpdateAdmitted { .. }
        )),
        "the update must not have been durably admitted while the runtime was unavailable"
    );
}

/// The plain signal-send route (`POST /workflows/{id}/signal/{name}`) gates its
/// payload schema validation and payload cap on `api_state.runtime`. During plugin startup (storage
/// pool installed, `install(runtime)` not complete), `runtime` errors. An `if let Ok(runtime)`
/// guard would skip both checks. `send_signal_idempotent` would then durably enqueue an
/// unvalidated, uncapped payload. This test builds that state and asserts that `signal_workflow`
/// fails closed, like `admit_update` above.
#[tokio::test]
#[allow(clippy::too_many_lines)] // The required conflict_policy field puts this literal-heavy test at 101 lines
async fn signal_workflow_fails_closed_when_storage_pool_ready_but_runtime_not_installed() {
    #[derive(diesel::QueryableByName)]
    struct CountRow {
        #[diesel(sql_type = diesel::sql_types::BigInt)]
        n: i64,
    }
    let Some((database_url, _container)) = setup_workflow_result_database().await else {
        return;
    };
    let exec_id = ExecutionId::new();
    let mut conn = <diesel_async::AsyncPgConnection as diesel_async::AsyncConnection>::establish(
        &database_url,
    )
    .await
    .expect("failed to connect to signal_workflow test database");
    autumn_harvest::start_or_load_workflow_execution_with_metrics(
        &mut conn,
        autumn_harvest::StartWorkflowParams {
            workflow_name: "signal_no_runtime",
            workflow_id: "signal-no-runtime-1",
            exec_id,
            input: serde_json::json!({ "ok": true }).into(),
            parent_id: None,
            queue_name: "default",
            execution_timeout: None,
            memo: None,
            search_attrs: None,
            reuse_policy: WorkflowIdReusePolicy::AllowDuplicate,
            conflict_policy: autumn_harvest::types::WorkflowIdConflictPolicy::Unspecified,
            trace_context: None,
            max_execution_timeout_ceiling: None,
            chain_execution_timeout: None,
            max_workflow_chain_timeout_ceiling: None,
            inherited_chain_deadline_at: None,
            concurrency_key: None,
            concurrency_limit: None,
            concurrency_on_conflict: autumn_harvest::concurrency::ConcurrencyOnConflict::Defer,
            priority: Priority::default(),
            max_workflow_input_bytes: 0,
            start_at: None,
            delay: None,
            max_workflow_start_delay: None,
            owner: None,
            runbook_url: None,
            severity: None,
            context_headers: None,

            sla: None,
            schedule_id: None,
            scheduled_for: None,
            workflow_attempt: 1,
            workflow_retry_policy: None,
            workflow_retry_source: autumn_harvest::workflow_retry::RetryPolicySource::Type,
            retry_of_exec_id: None,
            max_workflow_attempts_ceiling: None,
            origin: None,
            completion_callbacks: None,
            start_source: autumn_harvest::StartSource::Api,
            start_source_ref: None,
            started_by: None,
            fairness_key: None,
            tenant: None,
        },
        None,
        None,
    )
    .await
    .expect("workflow execution should be seeded");

    // Deliberately install ONLY the storage pool -- never call
    // `state.install(runtime)` -- to reproduce the plugin-startup window.
    let state = HarvestApiState::new();
    state.install_storage_pool(crate::state::HarvestDbPool::single(
        workflow_result_test_pool(&database_url),
    ));

    let response = signal_workflow(
        Extension(state),
        Path((exec_id.to_string(), "some_signal".to_string())),
        Query(SignalQuery::default()),
        axum::http::HeaderMap::new(),
        Json(serde_json::json!({ "payload": true })),
    )
    .await;

    assert_eq!(
        response.status(),
        StatusCode::BAD_REQUEST,
        "signal_workflow must fail closed when the runtime isn't installed yet, not silently \
             enqueue an unvalidated payload"
    );
    let body = axum::body::to_bytes(response.into_body(), usize::MAX)
        .await
        .expect("response body must be readable");
    let body_text = String::from_utf8_lossy(&body);
    assert!(
        body_text.contains("harvest runtime is not started"),
        "expected the runtime-not-started error, got: {body_text}"
    );

    // The signal must NOT be durably enqueued: no `harvest_signals` row may
    // exist for this execution. This is the load-bearing check that the
    // handler did not fall through to `send_signal_idempotent`. Without the
    // fail-closed guard, the handler inserts a signal row here and returns
    // 202, not the 400 asserted above.
    let rows: Vec<CountRow> =
        diesel::sql_query("SELECT COUNT(*) AS n FROM harvest_signals WHERE workflow_exec_id = $1")
            .bind::<diesel::sql_types::Uuid, _>(exec_id.as_uuid())
            .load(&mut conn)
            .await
            .expect("signal count query should run");
    // `rows.as_slice()` avoids the diesel `RunQueryDsl::first`
    // method-resolution ambiguity a bare `rows.first()` triggers on a `Vec`
    // of query rows.
    let signal_count = match rows.as_slice() {
        [first, ..] => first.n,
        [] => 0,
    };
    assert_eq!(
        signal_count, 0,
        "the signal must not have been durably enqueued while the runtime was unavailable"
    );
}

/// In the plugin-startup boot window, the storage pool exists but `install(runtime)` has not
/// finished. The runtime lookup of `rerun_workflow` fails there, and it must still write the failed
/// `workflow.rerun` audit row. Every other rejection path in this handler audits through the
/// caller's own connection. This test reproduces that state and asserts the audit row.
#[tokio::test]
#[allow(clippy::too_many_lines)] // matches the sibling boot-window tests above
async fn rerun_workflow_audits_failure_when_runtime_not_installed() {
    #[derive(diesel::QueryableByName)]
    struct AuditRow {
        #[diesel(sql_type = diesel::sql_types::Text)]
        status: String,
    }
    let Some((database_url, _container)) = setup_workflow_result_database().await else {
        return;
    };
    let exec_id = ExecutionId::new();
    let mut conn = <diesel_async::AsyncPgConnection as diesel_async::AsyncConnection>::establish(
        &database_url,
    )
    .await
    .expect("failed to connect to rerun_workflow test database");
    autumn_harvest::start_or_load_workflow_execution_with_metrics(
        &mut conn,
        autumn_harvest::StartWorkflowParams {
            workflow_name: "rerun_no_runtime",
            workflow_id: "rerun-no-runtime-1",
            exec_id,
            input: serde_json::json!({ "ok": true }).into(),
            parent_id: None,
            queue_name: "default",
            execution_timeout: None,
            memo: None,
            search_attrs: None,
            reuse_policy: WorkflowIdReusePolicy::AllowDuplicate,
            conflict_policy: autumn_harvest::types::WorkflowIdConflictPolicy::Unspecified,
            trace_context: None,
            max_execution_timeout_ceiling: None,
            chain_execution_timeout: None,
            max_workflow_chain_timeout_ceiling: None,
            inherited_chain_deadline_at: None,
            concurrency_key: None,
            concurrency_limit: None,
            concurrency_on_conflict: autumn_harvest::concurrency::ConcurrencyOnConflict::Defer,
            priority: Priority::default(),
            max_workflow_input_bytes: 0,
            start_at: None,
            delay: None,
            max_workflow_start_delay: None,
            owner: None,
            runbook_url: None,
            severity: None,
            context_headers: None,

            sla: None,
            schedule_id: None,
            scheduled_for: None,
            workflow_attempt: 1,
            workflow_retry_policy: None,
            workflow_retry_source: autumn_harvest::workflow_retry::RetryPolicySource::Type,
            retry_of_exec_id: None,
            max_workflow_attempts_ceiling: None,
            origin: None,
            completion_callbacks: None,
            start_source: autumn_harvest::StartSource::Api,
            start_source_ref: None,
            started_by: None,
            fairness_key: None,
            tenant: None,
        },
        None,
        None,
    )
    .await
    .expect("workflow execution should be seeded");

    // Deliberately install ONLY the storage pool -- never call
    // `state.install(runtime)` -- to reproduce the plugin-startup window.
    let state = HarvestApiState::new();
    state.install_storage_pool(crate::state::HarvestDbPool::single(
        workflow_result_test_pool(&database_url),
    ));

    let response = rerun_workflow(
        Extension(state),
        Path(exec_id.to_string()),
        axum::http::HeaderMap::new(),
        axum::body::Bytes::new(),
    )
    .await;

    assert_eq!(
        response.status(),
        StatusCode::BAD_REQUEST,
        "rerun_workflow must fail closed when the runtime isn't installed yet"
    );
    let body = axum::body::to_bytes(response.into_body(), usize::MAX)
        .await
        .expect("response body must be readable");
    let body_text = String::from_utf8_lossy(&body);
    assert!(
        body_text.contains("harvest runtime is not started"),
        "expected the runtime-not-started error, got: {body_text}"
    );

    // This rejection must write a failed `workflow.rerun` audit row, like each other rejection
    // path in the handler. An early return before `audit_rerun_failure_on` would skip it.
    let rows: Vec<AuditRow> = diesel::sql_query(
        "SELECT status FROM harvest_audit_log WHERE operation = $1 AND target_id = $2",
    )
    .bind::<diesel::sql_types::Text, _>(OP_WORKFLOW_RERUN)
    .bind::<diesel::sql_types::Text, _>(exec_id.to_string())
    .load(&mut conn)
    .await
    .expect("audit query should run");
    assert_eq!(
        rows.len(),
        1,
        "expected exactly one workflow.rerun audit row for this rejection, got {}",
        rows.len()
    );
    assert_eq!(rows[0].status, "failed");
}

fn workflow_result_test_pool(database_url: &str) -> autumn_harvest::worker::DbPool {
    let manager = diesel_async::pooled_connection::AsyncDieselConnectionManager::<
        diesel_async::AsyncPgConnection,
    >::new(database_url);
    deadpool::managed::Pool::builder(manager)
        .max_size(4)
        .build()
        .expect("failed to build workflow result test pool")
}

async fn setup_workflow_result_database() -> Option<(String, ContainerAsync<Postgres>)> {
    let container = match Postgres::default().with_tag("16").start().await {
        Ok(container) => container,
        Err(error) => {
            eprintln!(
                "skipping workflow result listenerless snapshot test; Postgres container unavailable: {error}"
            );
            return None;
        }
    };
    let host = container
        .get_host()
        .await
        .expect("failed to get container host");
    let port = container
        .get_host_port_ipv4(5432)
        .await
        .expect("failed to get container port");
    let database_url = format!("postgres://postgres:postgres@{host}:{port}/postgres");
    autumn_web::migrate::run_pending(&database_url, autumn_harvest::MIGRATIONS)
        .expect("failed to run Harvest migrations");
    Some((database_url, container))
}

// ── The exported deadline is re-read, never trusted ───────────────

/// Candidate discovery and the per-candidate history fetch are separate round-trips. `deadline_at`
/// moves between them when a `PAUSED` execution resumes (shifts it forward by the pause span). A
/// fixture with the stale, *earlier* value reports less remaining budget than the live worker saw.
/// So `should_continue_as_new()` can fire in replay and emit a `ContinueAsNew` that the recorded
/// history cannot contain. That false divergence blocks an unchanged candidate build.
///
/// This drives the export with a candidate whose deadline is wrong on
/// purpose. The exported document must carry the *current* value of the
/// row. That holds only if the export re-reads it and does not trust the
/// discovery-time copy.
#[tokio::test]
async fn the_exported_deadline_is_re_read_not_taken_from_the_stale_candidate() {
    let Some((database_url, _container)) = setup_workflow_result_database().await else {
        return;
    };
    let pool = workflow_result_test_pool(&database_url);
    let mut conn = pool.get().await.expect("conn");

    let exec_id = ExecutionId::new_for_shard(ShardId::new(0));
    // Unique per run: the active-uniqueness index spans
    // (workflow_name, workflow_id) and this row is left RUNNING.
    let workflow_id = format!("deadline-{exec_id}");
    // Whole seconds: Postgres `timestamptz` has microsecond precision. A
    // nanosecond `jiff::Timestamp::now()` would not round-trip exactly, and the
    // comparison below would fail on precision, not on staleness.
    let started_at = jiff::Timestamp::from_second(
        (jiff::Timestamp::now() - jiff::SignedDuration::from_hours(2)).as_second(),
    )
    .expect("valid timestamp");
    // The value a resume left behind: an hour further out than discovery saw.
    let fresh_deadline = started_at + jiff::SignedDuration::from_hours(3);
    let fresh_timeout = jiff::SignedDuration::from_hours(3);

    diesel::sql_query(
        "INSERT INTO harvest_workflow_executions \
             (id, workflow_name, workflow_id, run_id, shard_id, state, input, \
              queue_name, started_at, execution_timeout, deadline_at, workflow_attempt) \
             VALUES ($1, 'deadline_wf', $5, gen_random_uuid(), 0, 'RUNNING', \
                     '{}'::jsonb, 'default', $2, $3, $4, 1)",
    )
    .bind::<diesel::sql_types::Uuid, _>(exec_id.as_uuid())
    .bind::<diesel::sql_types::Timestamptz, _>(started_at.to_diesel())
    .bind::<diesel::sql_types::Interval, _>(autumn_harvest::time::sql::PgDuration(fresh_timeout))
    .bind::<diesel::sql_types::Timestamptz, _>(fresh_deadline.to_diesel())
    .bind::<diesel::sql_types::Text, _>(workflow_id.clone())
    .execute(&mut conn)
    .await
    .expect("insert execution");

    autumn_harvest::store::append_events(
        &mut conn,
        exec_id,
        &[autumn_harvest::WorkflowEvent::workflow_started(
            serde_json::json!({}),
            started_at,
        )],
        1,
    )
    .await
    .expect("append history");

    // What discovery captured *before* the resume: an hour too early.
    let stale_deadline = fresh_deadline - jiff::SignedDuration::from_hours(1);
    let candidate = HistoryExportCandidate {
        id: exec_id.as_uuid(),
        workflow_name: "deadline_wf".to_string(),
        workflow_id: workflow_id.clone(),
        shard_id: 0,
        state: "RUNNING".to_string(),
        last_history_event_at: started_at,
        execution_timeout: Some(fresh_timeout),
        deadline_at: Some(stale_deadline),
        parent_id: None,
        context_headers: None,
        start_source: None,
        continued_from_exec_id: None,
        queue_name: "default".to_string(),
    };

    let mut work = HistoryBatchExportWork::default();
    let mut outcome = LossyDecodeOutcome::default();
    export_history_candidate(
        &HarvestDbPool::single(pool.clone()),
        &candidate,
        &HistoryExportQuery {
            payload_policy: autumn_harvest::HistoryPayloadPolicy::Full,
            max_bytes: autumn_harvest::DEFAULT_HISTORY_EXPORT_MAX_BYTES,
        },
        &mut work,
        None,
        &mut outcome,
    )
    .await;

    assert!(
        work.failures.is_empty(),
        "export must succeed: {:?}",
        work.failures
    );
    assert_eq!(work.exports.len(), 1, "exactly one document expected");
    // Indexed rather than `.first()`: `use super::*` pulls diesel's
    // `FirstDsl` into scope and it wins method resolution on a `Vec`.
    let document = &work.exports[0];
    assert_eq!(
        document.deadline_at,
        Some(fresh_deadline),
        "the fixture must carry the row's CURRENT deadline; carrying the stale \
             discovery-time value makes should_continue_as_new() fire in replay and \
             falsely blocks an unchanged candidate"
    );
    assert_ne!(
        document.deadline_at,
        Some(stale_deadline),
        "the stale candidate value must not survive into the fixture"
    );
}

#[test]
fn parse_history_export_query_defaults_to_redacted_policy_and_size_limit() {
    let query = parse_history_export_query(&[]).expect("empty history export query");

    assert_eq!(
        query.payload_policy,
        autumn_harvest::HistoryPayloadPolicy::Redacted
    );
    assert_eq!(
        query.max_bytes,
        autumn_harvest::DEFAULT_HISTORY_EXPORT_MAX_BYTES
    );
}

#[test]
fn parse_history_export_query_accepts_full_policy_and_limit() {
    let query = parse_history_export_query(&pairs(&[
        ("payload_policy", "full"),
        ("max_bytes", "1048576"),
    ]))
    .expect("full payload query should parse");

    assert_eq!(
        query.payload_policy,
        autumn_harvest::HistoryPayloadPolicy::Full
    );
    assert_eq!(query.max_bytes, 1_048_576);
}

#[test]
fn parse_history_export_query_rejects_unknown_policy() {
    let error = parse_history_export_query(&pairs(&[("payload_policy", "leaky")]))
        .expect_err("unknown payload policy must fail");

    assert!(
        error.to_string().contains("unknown payload_policy"),
        "unexpected error: {error}"
    );
}

#[test]
fn parse_history_batch_export_query_maps_state_group_to_states() {
    let query = parse_history_batch_export_query(&pairs(&[
        ("workflow_name", "billing_checkout"),
        ("state_group", "terminal"),
        ("updated_after", "2026-05-01T00:00:00Z"),
        ("updated_before", "2026-05-08T00:00:00Z"),
        ("shard_id", "2"),
        ("limit", "1000"),
    ]))
    .expect("batch export query should parse");

    assert_eq!(query.workflow_name.as_deref(), Some("billing_checkout"));
    assert_eq!(query.states, terminal_workflow_states());
    assert!(query.updated_after.is_some());
    assert!(query.updated_before.is_some());
    assert_eq!(query.shard_id, Some(2));
    assert_eq!(query.limit, 1000);
}

fn test_history_export_candidate(
    id: uuid::Uuid,
    shard_id: i32,
    last_history_event_at: jiff::Timestamp,
) -> HistoryExportCandidate {
    HistoryExportCandidate {
        id,
        workflow_name: "billing_checkout".to_string(),
        workflow_id: "billing_checkout-1".to_string(),
        shard_id,
        state: "COMPLETED".to_string(),
        last_history_event_at,
        execution_timeout: None,
        deadline_at: None,
        parent_id: None,
        context_headers: None,
        start_source: None,
        continued_from_exec_id: None,
        queue_name: "default".to_string(),
    }
}

#[test]
fn sort_history_export_candidates_orders_globally_before_limit() {
    let base = "2026-05-08T00:00:00Z"
        .parse::<jiff::Timestamp>()
        .expect("valid timestamp");
    let older_shard0 =
        uuid::Uuid::parse_str("00000000-0000-4000-8000-000000000001").expect("valid uuid");
    let newer_shard0 =
        uuid::Uuid::parse_str("00000000-0000-4000-8000-000000000002").expect("valid uuid");
    let newest_shard1 =
        uuid::Uuid::parse_str("00000000-0000-4000-8000-000000000003").expect("valid uuid");
    let candidates = vec![
        test_history_export_candidate(older_shard0, 0, base),
        test_history_export_candidate(newer_shard0, 0, base + jiff::SignedDuration::from_mins(1)),
        test_history_export_candidate(newest_shard1, 1, base + jiff::SignedDuration::from_mins(2)),
    ];

    let mut candidates: Vec<crate::history_bundle::ExportCandidate> =
        candidates.into_iter().map(Into::into).collect();
    crate::history_bundle::sort_candidates(&mut candidates);
    let selected = candidates
        .into_iter()
        .take(2)
        .map(|candidate| candidate.run.execution_id.as_uuid())
        .collect::<Vec<_>>();

    assert_eq!(selected, vec![newest_shard1, newer_shard0]);
}

#[test]
fn history_export_candidate_query_filters_updated_window_by_latest_event_timestamp() {
    let sql = history_export_candidates_sql();

    assert!(sql.contains("MAX(e.timestamp)"));
    assert!(sql.contains("HAVING"));
    assert!(
        !sql.contains("COALESCE(completed_at, started_at, created_at) >="),
        "updated windows must not be based only on workflow row timestamps"
    );
}

// ── Stratified in-flight sample export ───────────────────────

fn sample_row(
    workflow_name: &str,
    seq: u128,
    started_at: jiff::Timestamp,
    in_flight_total: i64,
) -> SampleCandidate {
    HistorySampleCandidate {
        id: uuid::Uuid::from_u128(seq),
        workflow_name: workflow_name.to_string(),
        workflow_id: format!("{workflow_name}-{seq}"),
        shard_id: 0,
        state: "RUNNING".to_string(),
        started_at,
        execution_timeout: None,
        deadline_at: None,
        parent_id: None,
        context_headers: None,
        start_source: None,
        continued_from_exec_id: None,
        queue_name: "default".to_string(),
        in_flight_total,
    }
    .into()
}

fn sample_base() -> jiff::Timestamp {
    "2026-05-08T00:00:00Z"
        .parse::<jiff::Timestamp>()
        .expect("valid timestamp")
}

/// The per-type cap applies **per workflow name**. So a noisy type can never crowd a quiet one out
/// of the sample, which a plain global `LIMIT` does.
#[test]
fn stratify_sample_rows_caps_each_workflow_type_independently() {
    let base = sample_base();
    let mut rows = Vec::new();
    for index in 0..5u128 {
        rows.push(sample_row(
            "noisy",
            index,
            base + jiff::SignedDuration::from_secs(i64::try_from(index).expect("fits")),
            5,
        ));
    }
    rows.push(sample_row(
        "quiet",
        100,
        base + jiff::SignedDuration::from_hours(1),
        1,
    ));

    stratify_sample_rows(
        &mut rows,
        2,
        autumn_harvest::replay_sample::SampleOrder::Oldest,
    );

    assert_eq!(rows.len(), 3, "2 noisy + 1 quiet");
    assert_eq!(
        rows.iter()
            .filter(|row| row.run.workflow_name == "noisy")
            .count(),
        2
    );
    assert_eq!(
        rows.iter()
            .filter(|row| row.run.workflow_name == "quiet")
            .count(),
        1,
        "the quiet type must survive the noisy type's volume"
    );
}

/// The cap is re-applied **globally** after the cross-shard union, so two shards each returning
/// their own top-N cannot yield 2N.
#[test]
fn stratify_sample_rows_reapplies_the_cap_across_the_shard_union() {
    let base = sample_base();
    let mut rows = vec![
        // Shard 0's own top-3.
        sample_row("wf", 1, base, 3),
        sample_row("wf", 2, base + jiff::SignedDuration::from_secs(2), 3),
        sample_row("wf", 3, base + jiff::SignedDuration::from_secs(4), 3),
        // Shard 1's own top-3, interleaved in time.
        sample_row("wf", 4, base + jiff::SignedDuration::from_secs(1), 3),
        sample_row("wf", 5, base + jiff::SignedDuration::from_secs(3), 3),
        sample_row("wf", 6, base + jiff::SignedDuration::from_secs(5), 3),
    ];

    stratify_sample_rows(
        &mut rows,
        3,
        autumn_harvest::replay_sample::SampleOrder::Oldest,
    );

    assert_eq!(rows.len(), 3, "the union must be re-truncated to the cap");
    // Oldest-first across the union, not shard-0-first.
    assert_eq!(
        rows.iter()
            .map(|row| row.run.execution_id.as_uuid().as_u128())
            .collect::<Vec<_>>(),
        vec![1, 4, 2]
    );
}

#[test]
fn stratify_sample_rows_honours_newest_order() {
    let base = sample_base();
    let mut rows = vec![
        sample_row("wf", 1, base, 3),
        sample_row("wf", 2, base + jiff::SignedDuration::from_secs(2), 3),
        sample_row("wf", 3, base + jiff::SignedDuration::from_secs(4), 3),
    ];

    stratify_sample_rows(
        &mut rows,
        2,
        autumn_harvest::replay_sample::SampleOrder::Newest,
    );

    assert_eq!(
        rows.iter()
            .map(|row| row.run.execution_id.as_uuid().as_u128())
            .collect::<Vec<_>>(),
        vec![3, 2]
    );
}

/// The global `MAX_SAMPLE_TOTAL` budget must be spread across workflow
/// types, not consumed alphabetically by whichever types sort first.
///
/// Rows arrive sorted by `workflow_name`. A naive running `total` guard
/// gives the whole budget to the alphabetically earliest types. The rest get
/// **zero** fixtures, while the manifest still reports `complete` (its
/// status is shard-derived) and the gate exits `0`. That is a silent false
/// pass: a release certified against a fleet the gate never looked at. The
/// per-type stratification prevents this "noisy type crowds out the quiet
/// ones" failure; here it is on the alphabetical axis.
#[test]
fn stratify_sample_rows_spreads_the_global_cap_across_every_type() {
    let base = sample_base();
    let per_workflow = 50usize;
    // 60 types x 50 in flight = 3000 candidates against a 2000 budget, so
    // the global cap genuinely binds.
    let type_count = 60usize;
    let mut rows = Vec::new();
    for type_index in 0..type_count {
        for row_index in 0..per_workflow {
            let id = u128::try_from(type_index * 1000 + row_index).expect("fits");
            rows.push(sample_row(
                &format!("wf_type_{type_index:02}"),
                id,
                base + jiff::SignedDuration::from_secs(i64::try_from(row_index).expect("fits")),
                i64::try_from(per_workflow).expect("fits"),
            ));
        }
    }

    stratify_sample_rows(
        &mut rows,
        per_workflow,
        autumn_harvest::replay_sample::SampleOrder::Oldest,
    );

    let mut sampled_per_type: std::collections::BTreeMap<String, usize> =
        std::collections::BTreeMap::new();
    for row in &rows {
        *sampled_per_type
            .entry(row.run.workflow_name.clone())
            .or_insert(0) += 1;
    }

    assert!(
        rows.len() <= autumn_harvest::replay_sample::MAX_SAMPLE_TOTAL,
        "the global cap must still hold: {} rows",
        rows.len()
    );
    assert_eq!(
        sampled_per_type.len(),
        type_count,
        "every in-flight workflow type must get at least one fixture, or the \
             gate is blind to it while reporting a clean run: {:?}",
        sampled_per_type
            .iter()
            .filter(|(_, count)| **count == 0)
            .collect::<Vec<_>>()
    );
    let smallest = sampled_per_type.values().copied().min().unwrap_or(0);
    assert!(
        smallest > 0,
        "no type may be starved to zero coverage: {sampled_per_type:?}"
    );
}

/// When the global cap does **not** bind, per-type sampling is unchanged.
#[test]
fn stratify_sample_rows_leaves_the_per_type_cap_alone_under_the_global_budget() {
    let base = sample_base();
    let mut rows = Vec::new();
    for type_index in 0..3u128 {
        for row_index in 0..10u128 {
            rows.push(sample_row(
                &format!("wf_{type_index}"),
                type_index * 100 + row_index,
                base + jiff::SignedDuration::from_secs(i64::try_from(row_index).expect("fits")),
                10,
            ));
        }
    }

    stratify_sample_rows(
        &mut rows,
        4,
        autumn_harvest::replay_sample::SampleOrder::Oldest,
    );

    assert_eq!(rows.len(), 12, "3 types x the per-type cap of 4");
}

/// The window `COUNT(*)` is constant within a workflow-name partition. So the population is read
/// once per name, with the part beyond the cap that the shard did not return.
#[test]
fn shard_population_reports_the_full_partition_count_per_type() {
    let base = sample_base();
    let rows = vec![
        sample_row("alpha", 1, base, 40),
        sample_row("alpha", 2, base + jiff::SignedDuration::from_secs(1), 40),
        sample_row("beta", 3, base, 2),
    ];

    let population = shard_population(&rows);
    assert_eq!(population.len(), 2);
    let alpha = population
        .iter()
        .find(|entry| entry.workflow_name == "alpha")
        .expect("alpha");
    assert_eq!(alpha.in_flight_total, 40, "not the 2 rows returned");
    assert_eq!(
        alpha.sampled, 0,
        "sampled is filled in from the documents actually exported"
    );
    let beta = population
        .iter()
        .find(|entry| entry.workflow_name == "beta")
        .expect("beta");
    assert_eq!(beta.in_flight_total, 2);
}

#[test]
fn shard_population_of_no_rows_is_empty() {
    assert_eq!(
        shard_population(&[]),
        [] as [autumn_harvest::replay_sample::SampleWorkflowCoverage; 0]
    );
}

/// Two logical shards can share one physical database. This repo scopes for
/// that topology everywhere else (`COUNT_WHERE_CLAUSE`,
/// `schedule_run_state_summary` and `non_terminal_counts_by_workflow_name`
/// all carry `WHERE shard_id = $N`).
///
/// Without the predicate, the cross-shard fan-out runs the same statement twice against the same
/// rows. That corrupts the manifest in both directions. `in_flight_total` doubles, so the
/// denominator the manifest exists to state honestly becomes a lie. Each execution is sampled twice, which
/// halves real per-type coverage while the count looks unchanged.
#[test]
fn history_sample_sql_scopes_to_one_logical_shard() {
    for order in [
        autumn_harvest::replay_sample::SampleOrder::Oldest,
        autumn_harvest::replay_sample::SampleOrder::Newest,
    ] {
        let sql = history_sample_candidates_sql(order);
        assert!(
            sql.contains("w.shard_id = $4::INT4"),
            "a shard-scoped fan-out must filter by shard, or two logical \
                 shards sharing a database double-count: {sql}"
        );
    }
}

/// The built-in liveness canary is engine-internal. No user gate binary registers
/// `__harvest_canary_probe*`. A sampled canary lands in `blocked` and pins the gate at exit 2
/// forever when the canary is enabled.
///
/// `starts_with`, not `LIKE '…%'`. The prefix has many underscores, and `_`
/// is a single-character wildcard in `LIKE`, so a `LIKE` form over-matches
/// real workflow names. Mirrors `execution::COUNT_WHERE_CLAUSE`.
#[test]
fn history_sample_sql_excludes_the_liveness_canary() {
    for order in [
        autumn_harvest::replay_sample::SampleOrder::Oldest,
        autumn_harvest::replay_sample::SampleOrder::Newest,
    ] {
        let sql = history_sample_candidates_sql(order);
        assert!(
            sql.contains("NOT starts_with(w.workflow_name, '__harvest_canary_probe')"),
            "engine-internal canary probes must never enter a user gate \
                 bundle: {sql}"
        );
        assert!(
            !sql.contains("LIKE '__harvest_canary_probe"),
            "LIKE would over-match: `_` is a wildcard: {sql}"
        );
    }
}

/// Discovery must not materialize a superset the stratifier will discard.
///
/// `rn <= $3` bounds each *type*, but nothing bounds the number of types. So
/// the returned set is `types × per_workflow`. At 2,000 types and
/// `per_workflow = 500`, that is a million rows per shard. Each is decoded
/// into owned strings and `context_headers` JSON, and `stratify_sample_rows`
/// keeps 2,000 of them. On a shared management API, a routine authenticated
/// CI export becomes a memory-exhaustion vector.
///
/// So the statement must apply the same *effective* per-type share that
/// the global budget allows. `GREATEST(…, 1)` is the load-bearing half.
/// Without the floor, a deployment with more types than `MAX_SAMPLE_TOTAL`
/// gets an integer-divided limit of zero. The export then returns nothing:
/// no candidates *and* no per-type population census. `zero_coverage_types`
/// and the coverage denominator read that census.
#[test]
fn history_sample_sql_bounds_discovery_by_the_effective_per_type_share() {
    for order in [
        autumn_harvest::replay_sample::SampleOrder::Oldest,
        autumn_harvest::replay_sample::SampleOrder::Newest,
    ] {
        let sql = history_sample_candidates_sql(order);
        assert!(
            sql.contains("LEAST($3, GREATEST($5 / GREATEST(type_count.types, 1), 1))"),
            "discovery must bound rows by the effective per-type share, or a \
                 many-type deployment materializes `types * per_workflow` rows to \
                 keep MAX_SAMPLE_TOTAL: {sql}"
        );
        assert!(
            !sql.contains("WHERE rn <= $3\n"),
            "the unbounded per-type limit must be gone, not merely joined: {sql}"
        );
        assert!(
            sql.contains("SELECT DISTINCT workflow_name FROM ranked"),
            "the type count must be taken over the *unfiltered* ranked set, or \
                 the share is computed from an already-truncated population: {sql}"
        );
    }
}

/// The bound is correct only if it is at least as generous as what the
/// global stratifier keeps. Otherwise a shard withholds rows the union
/// needed and silently shrinks real coverage.
///
/// A shard sees at most the types the union sees, so `MAX / types_shard >=
/// MAX / types_union`. The per-shard share is never smaller than the global
/// one. This pins that arithmetic rather than trusting the prose.
#[test]
fn the_per_shard_share_is_never_smaller_than_the_global_share() {
    let max = autumn_harvest::replay_sample::MAX_SAMPLE_TOTAL;
    let share = |types: usize| max.checked_div(types).map_or(max, |s| s.max(1));
    for types_union in [1usize, 2, 41, 500, 2_000, 5_000] {
        for types_shard in 1..=types_union {
            assert!(
                share(types_shard) >= share(types_union),
                "shard share must be >= global share: {types_shard} vs {types_union}"
            );
        }
    }
    // Every type keeps at least one row. So the population census (the
    // manifest's `in_flight_total` and `zero_coverage_types`) survives even
    // when types outnumber the whole budget.
    assert_eq!(share(max * 3), 1);
}

/// The literal above must track the constant it mirrors, or the exclusion
/// silently stops matching when the prefix changes.
#[test]
fn the_canary_exclusion_literal_matches_the_canary_prefix_constant() {
    assert_eq!(
        autumn_harvest::canary::CANARY_WORKFLOW_NAME_PREFIX,
        "__harvest_canary_probe",
        "update the SQL literal in both HISTORY_SAMPLE_CANDIDATES_*_SQL"
    );
}

fn sample_query() -> HistorySampleExportQuery {
    HistorySampleExportQuery {
        payload_policy: HistoryPayloadPolicy::Full,
        max_bytes: 1_000_000,
        workflow_name: None,
        states: vec!["RUNNING".to_string()],
        per_workflow: 50,
        order: autumn_harvest::replay_sample::SampleOrder::Oldest,
        shard_id: None,
    }
}

/// The load-bearing half of the coverage record. A type whose **entire** sample failed to export
/// must still appear in the manifest, for example when each candidate exceeds the size ceiling.
/// It shows `sampled: 0` and its **real** `in_flight_total`.
///
/// This pins the worst failure mode a coverage record can have. If
/// `per_workflow` dropped such a type, the manifest would read as if the
/// type had nothing in flight. An operator would see a clean gate and no
/// row, and conclude the type was covered. `sampled: 0, in_flight_total: 40`
/// is the honest answer: "forty of these are running and this gate verified
/// none of them."
#[test]
fn a_type_whose_whole_sample_failed_to_export_still_reports_its_population() {
    let base = sample_base();
    // Both types are in flight and were sampled, but the export step
    // produced nothing at all (e.g. every candidate exceeded `max_bytes`).
    // `exports` stays empty; `failures` is what the route reports separately.
    let work = HistorySampleExportWork {
        per_shard_population: vec![shard_population(&[
            sample_row("exported_fine", 1, base, 3),
            sample_row("all_exports_failed", 2, base, 40),
        ])],
        ..Default::default()
    };
    assert!(work.batch.exports.is_empty());

    let manifest = build_sample_manifest(&sample_query(), &work);

    let failed = manifest
        .per_workflow
        .iter()
        .find(|entry| entry.workflow_name == "all_exports_failed")
        .expect(
            "a type whose exports all failed must NOT be dropped from the \
                 manifest — a missing row reads as 'nothing in flight'",
        );
    assert_eq!(failed.sampled, 0);
    assert_eq!(
        failed.in_flight_total, 40,
        "the population is the truth even when the sample is empty"
    );

    assert_eq!(manifest.sampled_total, 0);
    assert_eq!(
        manifest.in_flight_total, 43,
        "the denominator sums every type's real population"
    );
    assert!(
        manifest.is_truncated(),
        "0 sampled of 43 in flight is the definition of truncated"
    );
}

/// The aggregate byte budget must actually stop the export loop.
///
/// `MAX_SAMPLE_TOTAL` bounds the fixture count. But `max_bytes` is
/// per-document and the caller can raise it. Without an aggregate bound, a
/// routine authenticated CI export on a shared service can accumulate ~20 GiB
/// before the management API serializes one response.
#[test]
fn sample_byte_budget_stops_the_export_when_exhausted() {
    let cap = autumn_harvest::replay_sample::MAX_SAMPLE_RESPONSE_BYTES;
    let mut budget = SampleByteBudget::default();
    assert!(
        !budget.exhausted(),
        "a fresh budget must admit the first fetch"
    );

    budget.charge_attempt(Some(cap - 1));
    assert!(
        !budget.exhausted(),
        "one byte under the budget must still admit a fetch"
    );

    budget.charge_attempt(Some(1));
    assert!(budget.exhausted(), "reaching the budget must stop the loop");
}

/// A candidate that produced no document must not be charged for one.
///
/// A failed export (over `max_bytes`, unreadable shard) records a failure,
/// not a document. A charge for it would shrink the budget for histories
/// never retained, and cut the sample short for nothing.
#[test]
fn sample_byte_budget_charges_only_retained_documents() {
    let cap = autumn_harvest::replay_sample::MAX_SAMPLE_RESPONSE_BYTES;
    let mut budget = SampleByteBudget::default();

    // Park the budget one byte short of exhaustion, so a single wrongly
    // charged attempt would visibly close it.
    budget.charge_attempt(Some(cap - 1));
    assert!(!budget.exhausted());

    // Every candidate here FAILED (over `max_bytes`, unreadable shard), so
    // no document was retained. Charging any of them would end the export
    // early and silently shrink the sample.
    for _ in 0..1_000 {
        budget.charge_attempt(None);
    }
    assert!(
        !budget.exhausted(),
        "failed candidates retain no bytes and must not consume the budget"
    );

    // Control: a genuinely retained document still charges.
    budget.charge_attempt(Some(1));
    assert!(budget.exhausted());
}

/// A pathological `max_bytes` must not wrap the running total back under
/// the budget and reopen an exhausted export.
#[test]
fn sample_byte_budget_saturates_rather_than_wrapping() {
    let mut budget = SampleByteBudget::default();
    budget.charge_attempt(Some(usize::MAX));
    budget.charge_attempt(Some(usize::MAX));
    assert!(budget.exhausted(), "saturating add must stay exhausted");
}

/// The aggregate budget is checked *before* a fetch. So peak retained bytes
/// are the budget plus at most one document. That is a bound only if one
/// document is itself bounded, and `max_bytes` is caller-supplied.
///
/// Without a ceiling, the budget starts at zero, so the first candidate is
/// always fetched and retained whatever its size. One multi-gigabyte history
/// then exhausts the management API despite `MAX_SAMPLE_RESPONSE_BYTES`. A
/// request for one document larger than the whole response budget is also
/// incoherent, because it can never fit that budget. So the edge rejects it,
/// rather than accepting it and failing after the load.
#[test]
fn sample_max_bytes_above_the_response_budget_is_rejected() {
    let cap = autumn_harvest::replay_sample::MAX_SAMPLE_RESPONSE_BYTES;

    let err =
        parse_history_sample_export_query(&[("max_bytes".to_string(), (cap + 1).to_string())])
            .expect_err("a single document larger than the whole response budget must be rejected");
    let rendered = format!("{err:?}");
    assert!(
        rendered.contains("max_bytes"),
        "the rejection must name the offending parameter: {rendered}"
    );
    assert!(
        rendered.contains(&cap.to_string()),
        "the rejection must name the ceiling so the operator can act on it: {rendered}"
    );

    // Exactly at the ceiling stays legal: it is the largest coherent request.
    let at_cap = parse_history_sample_export_query(&[("max_bytes".to_string(), cap.to_string())])
        .expect("max_bytes exactly at the response budget must be accepted");
    assert_eq!(at_cap.max_bytes, cap);
}

/// The rejection names the single export route that exists. No route
/// `GET /admin/history/export` exists, so an operator who follows the old
/// text gets a `404`.
#[test]
fn the_sample_max_bytes_rejection_names_the_single_export_route() {
    let cap = autumn_harvest::replay_sample::MAX_SAMPLE_RESPONSE_BYTES;
    let err =
        parse_history_sample_export_query(&[("max_bytes".to_string(), (cap + 1).to_string())])
            .expect_err("over the response budget");
    let rendered = format!("{err:?}");
    assert!(
        rendered.contains("GET /workflows/{id}/history/export"),
        "{rendered}"
    );
    assert!(
        !rendered.contains("GET /admin/history/export "),
        "{rendered}"
    );
}

/// The bound the ceiling buys, as an invariant, not one example. Every
/// query this parser accepts caps one document at or below the aggregate
/// budget. So peak retained bytes stay under `budget + one document`, 2x the
/// budget, whatever the caller sends.
#[test]
fn every_accepted_sample_query_bounds_one_document_by_the_response_budget() {
    let cap = autumn_harvest::replay_sample::MAX_SAMPLE_RESPONSE_BYTES;
    for candidate in [
        "1",
        "1024",
        &(cap - 1).to_string(),
        &cap.to_string(),
        &(cap + 1).to_string(),
        &usize::MAX.to_string(),
    ] {
        if let Ok(query) =
            parse_history_sample_export_query(&[("max_bytes".to_string(), candidate.to_string())])
        {
            assert!(
                query.max_bytes <= cap,
                "accepted max_bytes '{candidate}' must not exceed the response budget"
            );
        }
    }
}

/// The manifest must carry the size-truncation flag. Then a bundle cut short
/// by the byte budget cannot read back as the full sample requested.
/// `is_truncated()` alone cannot say this. It reports the *intended*
/// truncation of sampling `per_workflow` out of a larger population.
#[test]
fn manifest_reports_a_size_truncated_export() {
    let base = sample_base();
    let work = HistorySampleExportWork {
        per_shard_population: vec![shard_population(&[sample_row("wf", 1, base, 3)])],
        truncated_by_size: true,
        ..Default::default()
    };

    let manifest = build_sample_manifest(&sample_query(), &work);

    assert!(
        manifest.truncated_by_size,
        "an export stopped by the byte budget must say so"
    );

    // Control: the default path must not claim a size truncation.
    let untruncated = HistorySampleExportWork {
        per_shard_population: vec![shard_population(&[sample_row("wf", 1, base, 3)])],
        ..Default::default()
    };
    assert!(!build_sample_manifest(&sample_query(), &untruncated).truncated_by_size);
}

/// A candidate the sample selected but the export could not fetch (over
/// `max_bytes`, unreadable shard) must reach the manifest as a count.
///
/// No other manifest field can express this shortfall. The failed candidate
/// produces no document, so `sampled_total` counts only survivors and
/// agrees *exactly* with the bundle's fixture count. Without this count, the
/// gate replays a subset biased against the largest histories and exits `0`.
#[test]
fn manifest_reports_candidates_the_export_dropped() {
    let base = sample_base();
    let mut work = HistorySampleExportWork {
        per_shard_population: vec![shard_population(&[sample_row("wf", 1, base, 3)])],
        ..Default::default()
    };
    work.batch.failures.push(HistoryExportFailure {
        execution_id: Some(uuid::Uuid::from_u128(1).to_string()),
        shard_id: 0,
        reason: "history exceeds max_bytes".to_string(),
        actual_bytes: Some(20_000_000),
        max_bytes: Some(10_000_000),
    });

    let manifest = build_sample_manifest(&sample_query(), &work);

    assert_eq!(
        manifest.export_failures, 1,
        "a dropped candidate must be counted on the manifest"
    );
    assert!(
        manifest.is_incomplete_export(),
        "the gate reads this predicate, so it must follow from the count"
    );

    // Control: a clean export claims no shortfall.
    let clean = HistorySampleExportWork {
        per_shard_population: vec![shard_population(&[sample_row("wf", 1, base, 3)])],
        ..Default::default()
    };
    assert_eq!(
        build_sample_manifest(&sample_query(), &clean).export_failures,
        0
    );
    assert!(!build_sample_manifest(&sample_query(), &clean).is_incomplete_export());
}

/// A shard that dies **after** discovery selected a candidate must be
/// recorded as a dropped candidate, not merely an unhealthy shard.
///
/// The two signals gate differently, and that is the point. The shard note only flips `status` to
/// `partial`. The replay gate honours that only under the opt-in `require_complete_coverage(true)`.
/// The failure entry makes `export_failures > 0`, which blocks the gate unconditionally (exit 2).
///
/// With only the shard note, a bundle with at least one survivor would replay
/// clean and exit `0`. It would silently omit selected executions: a biased
/// subset presented as a passing gate. A DB test cannot inject the
/// reacquire race that triggers this, so the decision is pinned here.
#[test]
fn a_candidate_dropped_after_selection_is_counted_as_an_export_failure() {
    let base = sample_base();
    let exec_id = ExecutionId::from_uuid(uuid::Uuid::from_u128(7));
    let mut work = HistorySampleExportWork {
        per_shard_population: vec![shard_population(&[sample_row("wf", 1, base, 3)])],
        ..Default::default()
    };

    work.batch
        .note_dropped_candidate(0, &exec_id, "pool timed out");

    assert_eq!(
        work.batch.unavailable_shards.len(),
        1,
        "the shard is genuinely unhealthy and must still be reported"
    );
    assert_eq!(
        work.batch.failures.len(),
        1,
        "a selected-but-unexported candidate is a dropped candidate, not just \
             an unhealthy shard"
    );
    assert_eq!(
        work.batch.failures[0].execution_id.as_deref(),
        Some(exec_id.to_string().as_str()),
        "the operator needs the execution id to know what was dropped"
    );

    let manifest = build_sample_manifest(&sample_query(), &work);
    assert_eq!(manifest.export_failures, 1);
    assert!(
        manifest.is_incomplete_export(),
        "this is the predicate the gate blocks on, unconditionally: {manifest:?}"
    );
}

/// The control: `note_unavailable` alone, the correct call for each
/// *pre*-selection failure, must NOT fabricate a dropped candidate.
///
/// Six of the seven `note_unavailable` call sites fail before any candidate
/// is selected. Counting those as export failures would block the gate for
/// a shard that never owed the bundle a row.
#[test]
fn an_unavailable_shard_before_selection_is_not_an_export_failure() {
    let base = sample_base();
    let mut work = HistorySampleExportWork {
        per_shard_population: vec![shard_population(&[sample_row("wf", 1, base, 3)])],
        ..Default::default()
    };

    work.batch.note_unavailable(1, "pool timed out".to_string());

    assert_eq!(work.batch.unavailable_shards.len(), 1);
    assert!(
        work.batch.failures.is_empty(),
        "no candidate was selected from this shard, so none was dropped"
    );
    let manifest = build_sample_manifest(&sample_query(), &work);
    assert_eq!(manifest.export_failures, 0);
    assert!(!manifest.is_incomplete_export());
}

/// The complement: `sampled` counts the documents actually exported, per
/// type, not the rows the query returned. Without this, a partial export
/// failure would inflate `sampled` and the manifest would overstate the
/// gate's coverage.
#[test]
fn sampled_counts_exported_documents_per_type_not_candidate_rows() {
    let base = sample_base();
    let work = HistorySampleExportWork {
        per_shard_population: vec![shard_population(&[
            sample_row("alpha", 1, base, 9),
            sample_row("beta", 2, base, 4),
        ])],
        batch: HistoryBatchExportWork {
            exports: vec![
                sample_export_document("alpha", 1),
                sample_export_document("alpha", 2),
                sample_export_document("beta", 3),
            ],
            ..Default::default()
        },
        ..Default::default()
    };

    let manifest = build_sample_manifest(&sample_query(), &work);
    let by_name: std::collections::BTreeMap<&str, &_> = manifest
        .per_workflow
        .iter()
        .map(|entry| (entry.workflow_name.as_str(), entry))
        .collect();

    assert_eq!(by_name["alpha"].sampled, 2);
    assert_eq!(by_name["alpha"].in_flight_total, 9);
    assert_eq!(by_name["beta"].sampled, 1);
    assert_eq!(by_name["beta"].in_flight_total, 4);
    assert_eq!(manifest.sampled_total, 3);
    assert_eq!(manifest.in_flight_total, 13);
}

fn sample_export_document(workflow_name: &str, seq: u128) -> HistoryExportDocument {
    HistoryExportDocument {
        schema: "harvest.history.export".to_string(),
        version: 1,
        workflow_name: workflow_name.to_string(),
        workflow_id: None,
        queue_name: None,
        execution_id: autumn_harvest::ExecutionId::from_uuid(uuid::Uuid::from_u128(seq)),
        shard_id: 0,
        exported_at: sample_base(),
        event_count: 0,
        status: autumn_harvest::history_export::HistoryExportStatus {
            state: "RUNNING".to_string(),
            terminal: false,
        },
        payload_policy: HistoryPayloadPolicy::Full,
        size_limit: autumn_harvest::history_export::HistoryExportSizeLimit {
            max_bytes: 1_000_000,
            actual_bytes: 128,
            truncated: false,
            truncation_behavior: "reject".to_string(),
        },
        events: Vec::new(),
        context_headers: None,
        execution_timeout: None,
        deadline_at: None,
        start_provenance: None,
        parent_execution_id: None,
        tenant: None,
    }
}

/// The stratification window is what makes the sample per-type; a plain
/// `LIMIT` would silently regress it to a global top-N.
#[test]
fn history_sample_sql_stratifies_and_counts_the_population() {
    for order in [
        autumn_harvest::replay_sample::SampleOrder::Oldest,
        autumn_harvest::replay_sample::SampleOrder::Newest,
    ] {
        let sql = history_sample_candidates_sql(order);
        assert!(
            sql.contains("ROW_NUMBER() OVER (\n            PARTITION BY w.workflow_name"),
            "the sample must be stratified per workflow type"
        );
        assert!(
            sql.contains("COUNT(*) OVER (PARTITION BY w.workflow_name) AS in_flight_total"),
            "the population must be computed in the same statement as the sample"
        );
        assert!(
            sql.contains("w.state = ANY($1::TEXT[])"),
            "states must be bound, never interpolated"
        );
        assert!(
            !sql.contains("harvest_events"),
            "the sample must not join the event log"
        );
    }
    assert!(
        history_sample_candidates_sql(autumn_harvest::replay_sample::SampleOrder::Oldest)
            .contains("ORDER BY w.started_at ASC")
    );
    assert!(
        history_sample_candidates_sql(autumn_harvest::replay_sample::SampleOrder::Newest)
            .contains("ORDER BY w.started_at DESC")
    );
}

#[test]
fn history_sample_query_defaults_to_the_in_flight_states() {
    let query = parse_history_sample_export_query(&[]).expect("defaults parse");
    assert_eq!(
        query.states,
        vec!["PAUSED".to_string(), "RUNNING".to_string()]
    );
    assert_eq!(
        query.per_workflow,
        autumn_harvest::replay_sample::DEFAULT_PER_WORKFLOW_SAMPLE
    );
    assert_eq!(query.payload_policy, HistoryPayloadPolicy::Redacted);
    assert_eq!(
        query.order,
        autumn_harvest::replay_sample::SampleOrder::Oldest
    );
}

#[test]
fn history_sample_query_rejects_terminal_and_unknown_states() {
    for bad in ["COMPLETED", "FAILED", "NOT_A_STATE"] {
        assert!(
            parse_history_sample_export_query(&[("states".to_string(), bad.to_string())]).is_err(),
            "'{bad}' must be rejected, never silently dropped"
        );
    }
}

#[test]
fn history_sample_query_clamps_per_workflow() {
    let query =
        parse_history_sample_export_query(&[("per_workflow".to_string(), "1000000".to_string())])
            .expect("clamped, not rejected");
    assert_eq!(
        query.per_workflow,
        autumn_harvest::replay_sample::MAX_PER_WORKFLOW_SAMPLE
    );
}

// ── Timezone-aware schedule API ───────────────────────────────────────────

#[test]
fn parse_schedule_expr_with_tz_utc_produces_cron_variant() {
    use autumn_harvest::policy::Schedule;
    let result =
        parse_schedule_expr_with_tz("0 9 * * 1-5", "UTC").expect("valid cron+UTC should parse");
    assert!(
        matches!(result, Schedule::Cron(_)),
        "UTC timezone must produce Schedule::Cron, not CronInTimezone: {result:?}"
    );
}

#[test]
fn parse_schedule_expr_with_tz_non_utc_produces_cron_in_timezone_variant() {
    use autumn_harvest::policy::Schedule;
    let result = parse_schedule_expr_with_tz("0 9 * * 1-5", "America/Los_Angeles")
        .expect("valid cron+timezone should parse");
    assert!(
        matches!(&result, Schedule::CronInTimezone { tz, .. } if tz == "America/Los_Angeles"),
        "non-UTC timezone must produce Schedule::CronInTimezone: {result:?}"
    );
}

#[test]
fn parse_schedule_expr_with_tz_unknown_timezone_is_rejected() {
    let result = parse_schedule_expr_with_tz("0 9 * * *", "Not/ATimezone");
    assert!(
        result.is_err(),
        "unknown timezone must be rejected with an error, got: {result:?}"
    );
    let err = result.unwrap_err();
    assert!(
        err.contains("Not/ATimezone"),
        "error should name the bad timezone: {err}"
    );
}

#[test]
fn parse_schedule_expr_with_tz_cron_tz_prefix_round_trips() {
    use autumn_harvest::policy::Schedule;
    // Simulate GET returning the canonical cron_tz: form, then POST-ing it back.
    let canonical = "cron_tz:America/Los_Angeles:0 9 * * 1-5";
    let result = parse_schedule_expr_with_tz(canonical, "UTC")
        .expect("cron_tz: prefixed expr must parse regardless of timezone param");
    assert!(
        matches!(&result, Schedule::CronInTimezone { tz, expr }
            if tz == "America/Los_Angeles" && expr == "0 9 * * 1-5"),
        "embedded timezone must be preserved: {result:?}"
    );
}

#[test]
fn parse_schedule_expr_with_tz_cron_tz_prefix_malformed_is_rejected() {
    let result = parse_schedule_expr_with_tz("cron_tz:MissingColonExpr", "UTC");
    assert!(
        result.is_err(),
        "malformed cron_tz: must be rejected: {result:?}"
    );
}

#[test]
fn parse_schedule_expr_with_tz_interval_over_the_cap_is_rejected() {
    // Adding this period to a timestamp overflows.
    let err = parse_schedule_expr_with_tz("interval:9000000000000000", "UTC")
        .expect_err("a period over the cap must be rejected");
    assert!(err.contains("must not exceed"), "{err}");
    let cap = autumn_harvest::policy::MAX_INTERVAL_PERIOD.as_secs();
    let at_cap = parse_schedule_expr_with_tz(&format!("interval:{cap}"), "UTC");
    assert!(at_cap.is_ok(), "the cap itself must parse: {at_cap:?}");
}

#[test]
fn create_workflow_schedule_request_timezone_defaults_to_utc() {
    let json = r#"{"workflow_name":"my_wf","schedule_expr":"0 9 * * *"}"#;
    let req: CreateWorkflowScheduleRequest =
        serde_json::from_str(json).expect("should deserialize");
    assert_eq!(req.timezone, "UTC", "missing timezone must default to UTC");
}

#[test]
fn create_workflow_schedule_request_timezone_round_trips() {
    let json =
        r#"{"workflow_name":"my_wf","schedule_expr":"0 9 * * *","timezone":"Europe/London"}"#;
    let req: CreateWorkflowScheduleRequest =
        serde_json::from_str(json).expect("should deserialize");
    assert_eq!(req.timezone, "Europe/London");
}

#[test]
fn schedule_entry_timezone_field_is_serialized() {
    let entry = ScheduleEntry {
        id: uuid::Uuid::nil(),
        kind: ScheduleKind::Workflow,
        name: "test".to_string(),
        schedule_expr: Some("cron:0 9 * * *".to_string()),
        timezone: "Asia/Tokyo".to_string(),
        is_paused: false,
        paused_at: None,
        paused_by: None,
        pause_reason: None,
        next_run_at: None,
        last_run_at: None,
        max_active_runs: 1,
        catchup: false,
        last_backfill: None,
        workflow_input: None,
        jitter_secs: 0,
        effective_fire_time: None,
        overlap_policy: "skip".to_string(),
        buffered_count: 0,
        buffer_all_max: 100,
        calendar_name: None,
        skip_policy: "skip".to_string(),
        consecutive_failure_limit: None,
        consecutive_failure_count: 0,
        auto_paused_at: None,
        end_at: None,
        max_runs: None,
        runs_started: 0,
        remaining_runs: None,
        exhausted_at: None,
        exhausted_reason: None,
        catchup_policy_effective: "skip_all".to_string(),
        catchup_window_secs: None,
        catchup_dropped_last_recovery: 0,
        last_catchup_at: None,
        retry_policy: None,
        overdue: false,
        overdue_by_secs: None,
        execution_timeout_secs: None,
        sla_secs: None,
    };
    let json = serde_json::to_string(&entry).expect("serialize");
    assert!(
        json.contains("\"timezone\":\"Asia/Tokyo\""),
        "timezone field must be present in JSON: {json}"
    );
}

// ── Schedule next-fires preview API ─────────────────────────

#[test]
fn schedule_preview_query_accepts_from_parameter() {
    let q: SchedulePreviewQuery =
        serde_json::from_str(r#"{"count": 5, "from": "2026-06-01T09:00:00Z"}"#)
            .expect("should deserialize");
    assert_eq!(q.count, 5);
    assert_eq!(q.from.as_deref(), Some("2026-06-01T09:00:00Z"));
}

#[test]
fn schedule_preview_query_from_defaults_to_none() {
    let q: SchedulePreviewQuery =
        serde_json::from_str(r#"{"count": 10}"#).expect("should deserialize");
    assert!(q.from.is_none(), "missing `from` must default to None");
}

#[test]
fn parse_from_param_accepts_valid_timestamp() {
    let result = parse_from_param(Some("2026-06-01T09:00:00Z"));
    assert!(result.is_ok(), "valid RFC3339 must parse successfully");
}

#[test]
fn parse_from_param_rejects_far_future_year() {
    let result = parse_from_param(Some("9001-01-01T00:00:00Z"));
    assert!(
        result.is_err(),
        "year 9001 must be rejected to prevent DateTime overflow in schedule expansion"
    );
    assert!(
        result.unwrap_err().contains("year must be"),
        "error message must mention the year limit"
    );
}

#[test]
fn parse_from_param_rejects_a_signed_year() {
    assert!(parse_from_param(Some("-009999-01-02T01:59:59Z")).is_err());
    assert!(parse_from_param(Some("+002026-06-01T09:00:00Z")).is_err());
}

#[test]
fn parse_from_param_accepts_year_9000() {
    let result = parse_from_param(Some("9000-12-31T23:59:59Z"));
    assert!(
        result.is_ok(),
        "year 9000 is the boundary and must be accepted"
    );
}

#[test]
fn candidate_schedule_preview_request_parses_minimal() {
    let json = r#"{"schedule_expr":"0 9 * * 1-5"}"#;
    let req: CandidateSchedulePreviewRequest =
        serde_json::from_str(json).expect("should deserialize minimal body");
    assert_eq!(req.schedule_expr, "0 9 * * 1-5");
    assert_eq!(req.timezone, "UTC");
    assert_eq!(req.jitter_secs, None);
    assert_eq!(req.overlap_policy, "skip");
    assert_eq!(req.count, 10);
    assert!(req.from.is_none());
}

/// An omitted `jitter_secs` gets the cron default; an explicit 0 opts out.
#[test]
fn requested_jitter_defaults_only_when_omitted() {
    let cron = Schedule::Cron("0 9 * * *".to_string());
    assert_eq!(
        requested_jitter(None, &cron),
        autumn_harvest::policy::DEFAULT_CRON_JITTER
    );
    assert_eq!(requested_jitter(Some(0), &cron), std::time::Duration::ZERO);
    assert_eq!(
        requested_jitter(Some(300), &cron),
        std::time::Duration::from_secs(300)
    );
    let seconds = Schedule::Cron("*/5 * * * * *".to_string());
    assert_eq!(requested_jitter(None, &seconds), std::time::Duration::ZERO);
}

#[test]
fn candidate_schedule_preview_request_parses_full_body() {
    let json = r#"{
            "schedule_expr": "0 9 * * 1-5",
            "timezone": "America/Los_Angeles",
            "jitter_secs": 300,
            "overlap_policy": "cancel_other",
            "count": 20,
            "from": "2026-06-01T09:00:00Z",
            "paused": true
        }"#;
    let req: CandidateSchedulePreviewRequest =
        serde_json::from_str(json).expect("should deserialize full body");
    assert_eq!(req.timezone, "America/Los_Angeles");
    assert_eq!(req.jitter_secs, Some(300));
    assert_eq!(req.overlap_policy, "cancel_other");
    assert_eq!(req.count, 20);
    assert_eq!(req.from.as_deref(), Some("2026-06-01T09:00:00Z"));
    assert!(req.paused);
}

#[test]
fn build_preview_entry_reason_is_cron_without_jitter() {
    use autumn_harvest::calendar::ScheduleFirePreview;
    let fire = autumn_harvest::time::utc_ymd_hms(2026, 6, 1, 9, 0, 0).unwrap();
    let preview = ScheduleFirePreview {
        scheduled_at: fire,
        effective_at: Some(fire),
        reason: "Fired".to_string(),
    };
    // pre_jitter_base = Some(fire) — no calendar adjustment, no jitter.
    let entry = build_preview_entry(&preview, Some(fire), 0, "UTC", "skip");
    assert_eq!(entry.reason, "cron", "no-jitter reason must be 'cron'");
    assert!(entry.jitter_earliest_at.is_none());
    assert!(entry.jitter_latest_at.is_none());
}

#[test]
fn build_preview_entry_reason_is_cron_plus_jitter_with_jitter() {
    use autumn_harvest::calendar::ScheduleFirePreview;
    let fire = autumn_harvest::time::utc_ymd_hms(2026, 6, 1, 9, 0, 0).unwrap();
    let effective = fire + jiff::SignedDuration::from_secs(120);
    let preview = ScheduleFirePreview {
        scheduled_at: fire,
        effective_at: Some(effective), // post-jitter effective_at
        reason: "Fired".to_string(),
    };
    // pre_jitter_base = Some(fire) — calendar-adjusted base BEFORE jitter.
    let entry = build_preview_entry(&preview, Some(fire), 300, "UTC", "skip");
    assert_eq!(
        entry.reason, "cron+jitter",
        "jitter reason must be 'cron+jitter'"
    );
    assert!(
        entry.jitter_earliest_at.is_some(),
        "must have jitter_earliest_at"
    );
    assert!(
        entry.jitter_latest_at.is_some(),
        "must have jitter_latest_at"
    );
    assert_eq!(
        entry.jitter_earliest_at.unwrap(),
        fire,
        "jitter_earliest_at must equal pre-jitter base"
    );
    assert_eq!(
        entry.jitter_latest_at.unwrap(),
        fire + jiff::SignedDuration::from_secs(300),
        "jitter_latest_at must equal pre_jitter_base + jitter_secs"
    );
}

#[test]
fn build_preview_entry_jitter_bounds_use_deferred_date_not_original() {
    use autumn_harvest::calendar::ScheduleFirePreview;
    // Simulates a July 4 holiday deferred to July 5 with jitter applied.
    let original = autumn_harvest::time::utc_ymd_hms(2026, 7, 4, 9, 0, 0).unwrap();
    let deferred_base = autumn_harvest::time::utc_ymd_hms(2026, 7, 5, 9, 0, 0).unwrap();
    let deferred_jittered = deferred_base + jiff::SignedDuration::from_secs(42);
    let preview = ScheduleFirePreview {
        scheduled_at: original,
        effective_at: Some(deferred_jittered), // calendar-adjusted + jitter
        reason: "DeferredFrom:2026-07-04".to_string(),
    };
    // pre_jitter_base = Some(deferred_base) — calendar-adjusted BEFORE jitter.
    let entry = build_preview_entry(&preview, Some(deferred_base), 300, "UTC", "skip");
    assert_eq!(
        entry.jitter_earliest_at.unwrap(),
        deferred_base,
        "jitter_earliest_at must be the deferred date, not the original excluded date"
    );
    assert_eq!(
        entry.jitter_latest_at.unwrap(),
        deferred_base + jiff::SignedDuration::from_secs(300),
        "jitter_latest_at must be deferred_base + jitter_secs"
    );
}

#[test]
fn build_preview_entry_reason_is_skipped_calendar_excluded() {
    use autumn_harvest::calendar::ScheduleFirePreview;
    let fire = autumn_harvest::time::utc_ymd_hms(2026, 7, 4, 9, 0, 0).unwrap();
    let preview = ScheduleFirePreview {
        scheduled_at: fire,
        effective_at: None,
        reason: "SkippedByCalendar:us-holidays".to_string(),
    };
    // pre_jitter_base = None — suppressed entries have no base.
    let entry = build_preview_entry(&preview, None, 0, "UTC", "skip");
    assert_eq!(
        entry.reason, "skipped:calendar-excluded",
        "calendar-suppressed reason must be 'skipped:calendar-excluded'"
    );
    assert!(entry.effective_at.is_none());
}

#[test]
fn build_preview_entry_reason_is_deferred_calendar() {
    use autumn_harvest::calendar::ScheduleFirePreview;
    let fire = autumn_harvest::time::utc_ymd_hms(2026, 7, 4, 9, 0, 0).unwrap();
    let deferred = autumn_harvest::time::utc_ymd_hms(2026, 7, 5, 9, 0, 0).unwrap();
    let preview = ScheduleFirePreview {
        scheduled_at: fire,
        effective_at: Some(deferred),
        reason: "DeferredFrom:2026-07-04".to_string(),
    };
    let entry = build_preview_entry(&preview, Some(deferred), 0, "UTC", "skip");
    assert_eq!(
        entry.reason, "deferred:calendar",
        "calendar-deferred reason must be 'deferred:calendar'"
    );
}

#[test]
fn build_preview_entry_would_skip_true_when_overlap_is_skip() {
    use autumn_harvest::calendar::ScheduleFirePreview;
    let fire = autumn_harvest::time::utc_ymd_hms(2026, 6, 1, 9, 0, 0).unwrap();
    let preview = ScheduleFirePreview {
        scheduled_at: fire,
        effective_at: Some(fire),
        reason: "Fired".to_string(),
    };
    let entry = build_preview_entry(&preview, Some(fire), 0, "UTC", "skip");
    assert!(
        entry.would_skip_if_active,
        "skip overlap policy must set would_skip_if_active=true"
    );
}

#[test]
fn build_preview_entry_would_skip_false_when_overlap_is_cancel_other() {
    use autumn_harvest::calendar::ScheduleFirePreview;
    let fire = autumn_harvest::time::utc_ymd_hms(2026, 6, 1, 9, 0, 0).unwrap();
    let preview = ScheduleFirePreview {
        scheduled_at: fire,
        effective_at: Some(fire),
        reason: "Fired".to_string(),
    };
    let entry = build_preview_entry(&preview, Some(fire), 0, "UTC", "cancel_other");
    assert!(
        !entry.would_skip_if_active,
        "cancel_other overlap policy must set would_skip_if_active=false"
    );
}

#[test]
fn build_preview_entry_would_skip_false_when_suppressed_by_calendar() {
    use autumn_harvest::calendar::ScheduleFirePreview;
    let fire = autumn_harvest::time::utc_ymd_hms(2026, 7, 4, 9, 0, 0).unwrap();
    let preview = ScheduleFirePreview {
        scheduled_at: fire,
        effective_at: None, // suppressed
        reason: "SkippedByCalendar:us-holidays".to_string(),
    };
    // Even with skip policy, a suppressed entry cannot be skipped-if-active.
    let entry = build_preview_entry(&preview, None, 0, "UTC", "skip");
    assert!(
        !entry.would_skip_if_active,
        "suppressed entries (effective_at=None) must not set would_skip_if_active"
    );
}

#[test]
fn build_preview_entry_would_skip_true_when_max_active_runs_is_zero() {
    use autumn_harvest::calendar::ScheduleFirePreview;
    let fire = autumn_harvest::time::utc_ymd_hms(2026, 6, 1, 9, 0, 0).unwrap();
    let preview = ScheduleFirePreview {
        scheduled_at: fire,
        effective_at: Some(fire),
        reason: "Fired".to_string(),
    };
    // max_active_runs = 0 means the scheduler's running >= max_active_runs check is
    // always true, so every firing is dropped. The advisory must fire.
    let entry = build_preview_entry(&preview, Some(fire), 0, "UTC", "skip");
    assert!(
        entry.would_skip_if_active,
        "max_active_runs=0 with skip policy must set would_skip_if_active=true"
    );
}

#[test]
fn build_preview_entry_jitter_latest_at_is_none_for_oversized_jitter() {
    use autumn_harvest::calendar::ScheduleFirePreview;
    let fire = autumn_harvest::time::utc_ymd_hms(2026, 6, 1, 9, 0, 0).unwrap();
    let preview = ScheduleFirePreview {
        scheduled_at: fire,
        effective_at: Some(fire),
        reason: "Fired".to_string(),
    };
    // i64::MAX seconds overflows the jitter bound. It must not panic.
    let entry = build_preview_entry(&preview, Some(fire), i64::MAX, "UTC", "skip");
    assert!(
        entry.jitter_earliest_at.is_some(),
        "jitter_earliest_at must still be present"
    );
    assert!(
        entry.jitter_latest_at.is_none(),
        "jitter_latest_at must be None when jitter_secs overflows DateTime"
    );
}

// ── Shared remaining-run-budget derivation ─────────────

#[test]
fn remaining_runs_budget_subtracts_runs_started() {
    assert_eq!(remaining_runs_budget(5, 3), 2);
}

#[test]
fn remaining_runs_budget_clamps_to_zero_when_runs_started_exceeds_max() {
    // Defensive clamp: the live scheduler increments runs_started only under
    // a budget-checked guard, so it should never exceed max_runs. But a stale
    // read must not report a negative remaining budget.
    assert_eq!(remaining_runs_budget(3, 5), 0);
}

// ── Backfill atomic-reservation budget decision ──────────────

#[test]
fn transition_backfill_exhausted_generates_the_live_row_guarded_update() {
    // Shape-check the exhaustion transition UPDATE without a DB. It must read max_runs/runs_started
    // FROM THE ROW, not from a request-start snapshot. It guards on `max_runs IS NOT NULL AND
    // max_runs > 0 AND runs_started >= max_runs` plus exhausted_at IS NULL, and sets
    // exhausted_at/exhausted_reason. The live `transition_backfill_exhausted_if_reached` runs the
    // SAME macro, so an edit to the guard or the SET clause there breaks this test.
    let at = jiff::Timestamp::now();
    let stmt = transition_backfill_exhausted_stmt!(uuid::Uuid::nil(), at);
    let sql = diesel::debug_query::<diesel::pg::Pg, _>(&stmt).to_string();
    assert!(
        sql.contains("max_runs IS NOT NULL AND max_runs > 0 AND runs_started >= max_runs"),
        "must evaluate the live-row at-cap predicate, got: {sql}"
    );
    assert!(
        sql.contains(r#""harvest_schedules"."exhausted_at" IS NULL"#),
        "must guard on exhausted_at IS NULL (no double-exhaust), got: {sql}"
    );
    assert!(
        sql.contains(r#"SET "exhausted_at" = $"#),
        "must set exhausted_at, got: {sql}"
    );
    assert!(
        sql.contains(r#""exhausted_reason" = $"#),
        "must set exhausted_reason, got: {sql}"
    );
}

#[test]
fn reserve_backfill_budget_slot_generates_the_guarded_conditional_update() {
    // Shape-check the atomic reservation UPDATE without a DB. It must increment runs_started and
    // guard on exhausted_at IS NULL and the max_runs budget. It must RETURN the post-increment
    // runs_started, so the caller can decide exhaustion. The live `reserve_backfill_budget_slot`
    // runs the SAME macro, so an edit to the guard, the increment or the RETURNING clause there
    // breaks this test.
    let at = jiff::Timestamp::now();
    let stmt = reserve_backfill_budget_slot_stmt!(uuid::Uuid::nil(), at);
    let sql = diesel::debug_query::<diesel::pg::Pg, _>(&stmt).to_string();
    assert!(
        sql.contains(r#""runs_started" = ("harvest_schedules"."runs_started" + $1)"#),
        "must increment runs_started, got: {sql}"
    );
    assert!(
        sql.contains("AND (max_runs IS NULL OR max_runs <= 0 OR runs_started < max_runs)"),
        "must carry the parenthesized budget guard treating max_runs <= 0 as unlimited (issue #2423), got: {sql}"
    );
    assert!(
        sql.contains(r#""harvest_schedules"."exhausted_at" IS NULL"#),
        "must guard on exhausted_at IS NULL, got: {sql}"
    );
    assert!(
        sql.contains(r#"RETURNING "harvest_schedules"."runs_started""#),
        "must return the post-increment runs_started, got: {sql}"
    );
}

#[test]
fn clear_stale_max_runs_exhaustion_generates_the_guarded_clear_update() {
    // Shape-check the release-path clear UPDATE without a DB. It must guard on exhausted_reason =
    // 'max_runs_exhausted', so an end_at exhaustion never comes back. It also guards on
    // exhausted_at IS NOT NULL and the below-cap predicate, and must NULL
    // exhausted_at/exhausted_reason. The live `release_backfill_budget_slot` runs the SAME macro,
    // so an edit to the guard or the SET clause there breaks this test.
    let at = jiff::Timestamp::now();
    let stmt = clear_stale_max_runs_exhaustion_stmt!(uuid::Uuid::nil(), at);
    let sql = diesel::debug_query::<diesel::pg::Pg, _>(&stmt).to_string();
    assert!(
        sql.contains(r#""harvest_schedules"."exhausted_reason" = $"#),
        "must guard on exhausted_reason = 'max_runs_exhausted', got: {sql}"
    );
    assert!(
        sql.contains(r#""harvest_schedules"."exhausted_at" IS NOT NULL"#),
        "must guard on exhausted_at IS NOT NULL, got: {sql}"
    );
    assert!(
        sql.contains("AND (max_runs IS NULL OR max_runs <= 0 OR runs_started < max_runs)"),
        "must guard on the parenthesized below-cap predicate (issue #2423), got: {sql}"
    );
    assert!(
        sql.contains(r#"SET "exhausted_at" = $"#),
        "must set exhausted_at (to NULL), got: {sql}"
    );
    assert!(
        sql.contains(r#""exhausted_reason" = $"#),
        "must set exhausted_reason (to NULL), got: {sql}"
    );
}

#[test]
fn rearm_backfill_next_run_generates_the_guarded_rearm_update() {
    // Shape-check the release-path re-arm UPDATE without a DB. After the clear un-exhausts a
    // max_runs_exhausted row, it re-arms next_run_at only when that is NULL and the row is
    // un-exhausted (exhausted_at IS NULL). It must SET next_run_at. The live
    // `release_backfill_budget_slot` runs the SAME macro, so an edit to the guard or the SET clause
    // there breaks this test.
    let at = jiff::Timestamp::now();
    let next = at + jiff::SignedDuration::from_secs(120);
    let stmt = rearm_backfill_next_run_stmt!(uuid::Uuid::nil(), next, at);
    let sql = diesel::debug_query::<diesel::pg::Pg, _>(&stmt).to_string();
    assert!(
        sql.contains(r#""harvest_schedules"."exhausted_at" IS NULL"#),
        "must only re-arm a row we just un-exhausted (exhausted_at IS NULL), got: {sql}"
    );
    assert!(
        sql.contains(r#""harvest_schedules"."next_run_at" IS NULL"#),
        "must guard on next_run_at IS NULL so the common case is a no-op, got: {sql}"
    );
    assert!(
        sql.contains(r#"SET "next_run_at" = $"#),
        "must set next_run_at to the re-arm target, got: {sql}"
    );
}

// ── Preview bound truncation (end_at / remaining-run budget) ──

fn preview_entry_at(fire: jiff::Timestamp, fires: bool) -> ScheduleFirePreviewEntry {
    use autumn_harvest::calendar::ScheduleFirePreview;
    let raw = ScheduleFirePreview {
        scheduled_at: fire,
        effective_at: if fires { Some(fire) } else { None },
        reason: if fires {
            "Fired".to_string()
        } else {
            "SkippedByCalendar:test".to_string()
        },
    };
    build_preview_entry(&raw, raw.effective_at, 0, "UTC", "skip")
}

/// Minimal `HarvestSchedule` fixture for `empty_preview_response` tests. Callers
/// override only the fields they care about via struct-update syntax.
fn test_harvest_schedule() -> autumn_harvest::models::HarvestSchedule {
    let now = jiff::Timestamp::now();
    autumn_harvest::models::HarvestSchedule {
        id: uuid::Uuid::nil(),
        dag_name: None,
        schedule_expr: Some("invalid cron".to_string()),
        timezone: "UTC".to_string(),
        catchup: false,
        max_active_runs: 1,
        is_paused: false,
        last_run_at: None,
        next_run_at: None,
        created_at: now,
        updated_at: now,
        workflow_name: Some("test_workflow".to_string()),
        workflow_input: None,
        queue_name: Some("default".to_string()),
        paused_at: None,
        paused_by: None,
        pause_reason: None,
        jitter_secs: 0,
        overlap_policy: "skip".to_string(),
        buffered_runs: serde_json::Value::Array(vec![]),
        buffer_all_max: 100,
        calendar_name: None,
        skip_policy: "skip".to_string(),
        fire_claim_token: None,
        fire_claimed_until: None,
        consecutive_failure_limit: None,
        consecutive_failure_count: 0,
        auto_paused_at: None,
        end_at: None,
        max_runs: None,
        runs_started: 0,
        exhausted_at: None,
        exhausted_reason: None,
        catchup_policy: None,
        catchup_window_secs: None,
        last_catchup_dropped: 0,
        last_catchup_at: None,
        retry_policy: None,
    }
}

/// A schedule row named `name` on `expr`, with the id `n`.
fn herd_row(n: u128, name: &str, expr: &str) -> autumn_harvest::models::HarvestSchedule {
    autumn_harvest::models::HarvestSchedule {
        id: uuid::Uuid::from_u128(n),
        workflow_name: Some(name.to_string()),
        schedule_expr: Some(expr.to_string()),
        ..test_harvest_schedule()
    }
}

fn herd_epoch() -> jiff::Timestamp {
    jiff::Timestamp::from_second(0).unwrap()
}

#[test]
fn the_herd_report_names_the_schedules_that_fire_together() {
    let rows = [
        herd_row(1, "billing", "cron:0 * * * *"),
        herd_row(2, "etl", "cron:0 * * * *"),
        herd_row(3, "digest", "cron:17 * * * *"),
    ];
    let report = build_herd_report(&rows, herd_epoch(), herd_epoch(), 3, 60, 2, 50);
    assert_eq!(report.fires, 9);
    assert_eq!(report.spot_count, 3);
    let names: Vec<&str> = report.spots[0]
        .schedules
        .iter()
        .map(|s| s.name.as_str())
        .collect();
    assert_eq!(names, ["billing", "etl"]);
    assert_eq!(report.spots[0].size, 2);
    let offenders: Vec<(&str, usize)> = report
        .offenders
        .iter()
        .map(|o| (o.name.as_str(), o.spots))
        .collect();
    assert_eq!(offenders, [("billing", 3), ("etl", 3)]);
    assert_eq!(report.status, FanoutStatus::Complete);
}

#[test]
fn the_herd_report_skips_schedules_the_scheduler_never_fires() {
    let rows = [
        herd_row(1, "live", "cron:0 * * * *"),
        autumn_harvest::models::HarvestSchedule {
            is_paused: true,
            ..herd_row(2, "paused", "cron:0 * * * *")
        },
        autumn_harvest::models::HarvestSchedule {
            exhausted_at: Some(herd_epoch()),
            ..herd_row(3, "exhausted", "cron:0 * * * *")
        },
        autumn_harvest::models::HarvestSchedule {
            max_runs: Some(1),
            runs_started: 1,
            ..herd_row(4, "spent", "cron:0 * * * *")
        },
        herd_row(5, "broken", "not a schedule"),
        herd_row(6, "every", "interval:3600"),
    ];
    let report = build_herd_report(&rows, herd_epoch(), herd_epoch(), 1, 60, 2, 50);
    assert_eq!(report.spot_count, 0, "only one schedule is live");
    let inactive: Vec<&str> = report.inactive.iter().map(|s| s.name.as_str()).collect();
    assert_eq!(inactive, ["paused", "exhausted", "spent", "broken"]);
    let unanchored: Vec<&str> = report.unanchored.iter().map(|s| s.name.as_str()).collect();
    assert_eq!(unanchored, ["every"]);
}

#[test]
fn the_herd_report_stops_a_schedule_at_its_run_budget_and_end() {
    let budgeted = [
        autumn_harvest::models::HarvestSchedule {
            max_runs: Some(1),
            ..herd_row(1, "once-a", "cron:0 * * * *")
        },
        autumn_harvest::models::HarvestSchedule {
            max_runs: Some(3),
            runs_started: 2,
            ..herd_row(2, "once-b", "cron:0 * * * *")
        },
    ];
    let report = build_herd_report(&budgeted, herd_epoch(), herd_epoch(), 24, 60, 2, 50);
    assert_eq!(report.fires, 2, "each schedule has one run left");
    assert_eq!(report.spot_count, 1);

    let ending = [
        herd_row(1, "a", "cron:0 * * * *"),
        autumn_harvest::models::HarvestSchedule {
            end_at: Some(herd_epoch() + jiff::SignedDuration::from_hours(2)),
            ..herd_row(2, "b", "cron:0 * * * *")
        },
    ];
    let report = build_herd_report(&ending, herd_epoch(), herd_epoch(), 24, 60, 2, 50);
    assert_eq!(report.fires, 24 + 2, "b fires at 00:00 and 01:00 only");
    assert_eq!(report.spot_count, 2);
}

#[test]
fn the_herd_report_spends_the_budget_on_slots_before_the_window() {
    let tomorrow = herd_epoch() + jiff::SignedDuration::from_hours(24);
    let row = |n: u128, max_runs: i32| autumn_harvest::models::HarvestSchedule {
        max_runs: Some(max_runs),
        next_run_at: Some(herd_epoch()),
        ..herd_row(n, &format!("s{n}"), "cron:0 * * * *")
    };
    let spent = build_herd_report(
        &[row(1, 1), row(2, 1)],
        herd_epoch(),
        tomorrow,
        24,
        60,
        2,
        50,
    );
    assert_eq!(spent.fires, 0, "both runs happen before the window");
    assert_eq!(spent.spot_count, 0);

    let left = build_herd_report(
        &[row(1, 30), row(2, 30)],
        herd_epoch(),
        tomorrow,
        24,
        60,
        2,
        50,
    );
    assert_eq!(
        left.fires,
        2 * 6,
        "24 of the 30 runs come before the window"
    );
    assert_eq!(left.spot_count, 6);
}

#[test]
fn the_herd_report_does_not_project_a_budget_too_far_ahead() {
    let far = herd_epoch() + autumn_harvest::time::days(2);
    let dense = autumn_harvest::models::HarvestSchedule {
        max_runs: Some(2_000_000_000),
        next_run_at: Some(herd_epoch()),
        ..herd_row(1, "dense", "cron:* * * * * *")
    };
    let plain = herd_row(2, "plain", "cron:0 * * * *");
    let report = build_herd_report(&[dense, plain], herd_epoch(), far, 1, 60, 2, 50);
    let truncated: Vec<&str> = report.truncated.iter().map(|s| s.name.as_str()).collect();
    assert_eq!(
        truncated,
        ["dense"],
        "two days of seconds pass the walk cap"
    );
    assert_eq!(report.fires, 1, "only the plain schedule is forecast");
}

#[test]
fn the_herd_report_does_not_guess_the_budget_of_an_overdue_schedule() {
    let now = herd_epoch() + jiff::SignedDuration::from_hours(10);
    let overdue = autumn_harvest::models::HarvestSchedule {
        max_runs: Some(3),
        next_run_at: Some(herd_epoch()),
        ..herd_row(1, "overdue", "cron:0 * * * *")
    };
    let unlimited = autumn_harvest::models::HarvestSchedule {
        next_run_at: Some(herd_epoch()),
        ..herd_row(2, "unlimited", "cron:0 * * * *")
    };
    let report = build_herd_report(&[overdue, unlimited], now, now, 3, 60, 2, 50);
    let truncated: Vec<&str> = report.truncated.iter().map(|s| s.name.as_str()).collect();
    assert_eq!(
        truncated,
        ["overdue"],
        "its catch-up policy sets its budget"
    );
    assert_eq!(report.fires, 3, "the unlimited schedule is still forecast");
}

#[test]
fn the_herd_report_counts_a_jittered_start_inside_the_window() {
    let rows: Vec<_> = (1..=2)
        .map(|n| autumn_harvest::models::HarvestSchedule {
            jitter_secs: 3_600,
            ..herd_row(n, &format!("s{n}"), "cron:0 * * * *")
        })
        .collect();
    // Start the window one second after the 00:00 slot. Each slot starts
    // somewhere in the hour after it, by its own jitter.
    let from = herd_epoch() + jiff::SignedDuration::from_secs(1);
    let starts: Vec<_> = rows
        .iter()
        .map(|row| effective_fire_time(row.id, Some(herd_epoch()), row.jitter_secs).unwrap())
        .collect();
    assert!(
        starts.iter().all(|&start| start >= from),
        "the fixture needs a start in the window"
    );
    let report = build_herd_report(&rows, herd_epoch(), from, 1, 60, 2, 50);
    assert_eq!(report.fires, 2, "both 00:00 slots start inside the hour");
}

#[test]
fn the_herd_lookback_does_not_spend_a_budget_on_processed_slots() {
    let now = herd_epoch() + jiff::SignedDuration::from_mins(630);
    let eleven = herd_epoch() + jiff::SignedDuration::from_hours(11);
    let once = |n: u128| autumn_harvest::models::HarvestSchedule {
        max_runs: Some(1),
        next_run_at: Some(eleven),
        ..herd_row(n, &format!("once{n}"), "cron:0 * * * *")
    };
    // A wide jitter on another schedule makes the walk start at 09:30.
    let wide = autumn_harvest::models::HarvestSchedule {
        jitter_secs: 3_600,
        ..herd_row(3, "wide", "cron:0 0 1 1 *")
    };
    let report = build_herd_report(&[once(1), once(2), wide], now, now, 2, 60, 2, 50);
    assert_eq!(
        report.fires, 2,
        "each budget is spent at 11:00, not at 10:00"
    );
    assert_eq!(report.spots[0].at, eleven);
}

#[test]
fn the_herd_report_does_not_project_jitter_that_crosses_a_slot() {
    // An every-minute schedule with an hour of jitter starts most runs
    // after its next slot. The scheduler then skips slots by its policy.
    let crossing = autumn_harvest::models::HarvestSchedule {
        jitter_secs: 3_600,
        ..herd_row(1, "crossing", "cron:* * * * *")
    };
    let hourly = herd_row(2, "hourly", "cron:0 * * * *");
    let report = build_herd_report(
        &[crossing, hourly],
        herd_epoch(),
        herd_epoch(),
        2,
        60,
        2,
        50,
    );
    let truncated: Vec<&str> = report.truncated.iter().map(|s| s.name.as_str()).collect();
    assert_eq!(truncated, ["crossing"]);
    assert_eq!(report.fires, 2, "only the hourly schedule is forecast");

    // A jitter that stays inside the period is still forecast.
    let narrow = autumn_harvest::models::HarvestSchedule {
        jitter_secs: 600,
        ..herd_row(3, "narrow", "cron:0 * * * *")
    };
    let report = build_herd_report(&[narrow], herd_epoch(), herd_epoch(), 2, 60, 2, 50);
    assert_eq!(report.truncated, []);
    assert_eq!(report.fires, 2);
}

#[test]
fn the_herd_report_drops_a_fire_that_jitter_pushes_past_the_end() {
    let end_at = herd_epoch() + jiff::SignedDuration::from_secs(1);
    let row = autumn_harvest::models::HarvestSchedule {
        jitter_secs: 3_600,
        end_at: Some(end_at),
        ..herd_row(1, "late", "cron:0 * * * *")
    };
    let fire = effective_fire_time(row.id, Some(herd_epoch()), row.jitter_secs).unwrap();
    assert!(fire >= end_at, "the fixture needs jitter past the end");
    let report = build_herd_report(&[row], herd_epoch(), herd_epoch(), 24, 60, 2, 50);
    assert_eq!(report.fires, 0, "the scheduler never dispatches this slot");
}

#[test]
fn a_jittered_fire_time_at_the_end_of_the_range_saturates() {
    let row = herd_row(1, "far", "cron:0 * * * *");
    let fire = effective_fire_time(row.id, Some(jiff::Timestamp::MAX), 3_600);
    assert_eq!(fire, Some(jiff::Timestamp::MAX));
    let one_second = std::time::Duration::from_secs(1);
    assert_eq!(
        add_jitter_offset(jiff::Timestamp::MAX, one_second),
        Some(jiff::Timestamp::MAX)
    );
    let late = jiff::Timestamp::MAX - jiff::SignedDuration::from_secs(10);
    let year = std::time::Duration::from_hours(8_760);
    assert_eq!(add_jitter_offset(late, year), Some(jiff::Timestamp::MAX));
    let near = herd_epoch() + jiff::SignedDuration::from_secs(1);
    assert_eq!(add_jitter_offset(herd_epoch(), one_second), Some(near));
}

#[test]
fn the_legacy_backfill_id_keeps_the_chrono_split_before_the_epoch() {
    let half_before = jiff::Timestamp::new(0, -500_000_000).expect("in range");
    assert_eq!(
        legacy_scheduled_workflow_id("wf", half_before),
        "sched:wf:-1.500000"
    );
    let earlier = jiff::Timestamp::new(-1, -750_000_000).expect("in range");
    assert_eq!(
        legacy_scheduled_workflow_id("wf", earlier),
        "sched:wf:-2.250000"
    );
    let whole = jiff::Timestamp::new(-60, 0).expect("in range");
    assert_eq!(legacy_scheduled_workflow_id("wf", whole), "sched:wf:-60");
}

#[test]
fn the_herd_report_applies_the_jitter_of_each_schedule() {
    let jittered: Vec<_> = (0..8)
        .map(|n| autumn_harvest::models::HarvestSchedule {
            jitter_secs: 3_600,
            ..herd_row(n, &format!("s{n}"), "cron:0 * * * *")
        })
        .collect();
    let plain: Vec<_> = (0..8)
        .map(|n| herd_row(n, &format!("s{n}"), "cron:0 * * * *"))
        .collect();
    let spread = build_herd_report(&jittered, herd_epoch(), herd_epoch(), 1, 60, 8, 50);
    let herd = build_herd_report(&plain, herd_epoch(), herd_epoch(), 1, 60, 8, 50);
    assert_eq!(herd.spot_count, 1, "eight schedules on one minute");
    assert_eq!(spread.spot_count, 0, "an hour of jitter spreads them");
    assert_eq!(spread.fires, 8);
}

#[test]
fn the_herd_report_clamps_its_parameters() {
    let rows: Vec<_> = (0..3)
        .map(|n| herd_row(n, &format!("s{n}"), "cron:0 * * * *"))
        .collect();
    let report = build_herd_report(&rows, herd_epoch(), herd_epoch(), 10_000, 0, 0, 0);
    assert_eq!(
        report.until - report.from,
        jiff::SignedDuration::from_hours(744)
    );
    assert_eq!(report.bucket_secs, 1);
    assert_eq!(report.min_herd, 2);
    assert_eq!(report.spot_count, 744);
    assert_eq!(report.spots.len(), 1, "the limit floor is one spot");
}

#[test]
fn backfill_capacity_is_unbounded_only_for_allow_all() {
    for (policy, expected) in [
        ("skip", 2),
        ("buffer_all", 2),
        ("cancel_other", 2),
        ("allow_all", i64::MAX),
    ] {
        let schedule = autumn_harvest::models::HarvestSchedule {
            max_active_runs: 2,
            overlap_policy: policy.to_string(),
            ..test_harvest_schedule()
        };
        assert_eq!(backfill_max_active(&schedule), expected, "{policy}");
    }
}

#[test]
fn empty_preview_response_surfaces_pause_reason_when_paused() {
    let schedule = autumn_harvest::models::HarvestSchedule {
        is_paused: true,
        pause_reason: Some("operator hold".to_string()),
        ..test_harvest_schedule()
    };
    let from = autumn_harvest::time::utc_ymd_hms(2026, 6, 1, 0, 0, 0).unwrap();
    let response = empty_preview_response(&schedule, None, from, 10);
    assert!(response.is_paused);
    assert_eq!(response.pause_reason.as_deref(), Some("operator hold"));
    // The serialized shape is the API contract, so assert on it too.
    let json = serde_json::to_value(&response).expect("preview serializes");
    assert_eq!(json["is_paused"], serde_json::json!(true));
    assert_eq!(json["pause_reason"], serde_json::json!("operator hold"));
}

#[test]
fn empty_preview_response_hides_stale_pause_reason_when_not_paused() {
    // A legacy pause path (e.g. PATCH /dags/{dag_name}) can clear `is_paused`
    // without clearing `pause_reason`, leaving a stale non-null reason on an
    // active schedule's row. `empty_preview_response` must not leak it.
    let schedule = autumn_harvest::models::HarvestSchedule {
        is_paused: false,
        pause_reason: Some("stale reason from a prior pause".to_string()),
        ..test_harvest_schedule()
    };
    let from = autumn_harvest::time::utc_ymd_hms(2026, 6, 1, 0, 0, 0).unwrap();
    let response = empty_preview_response(&schedule, None, from, 10);
    let response = serde_json::to_value(&response).expect("preview serializes");
    assert_eq!(response["is_paused"], serde_json::json!(false));
    assert_eq!(
        response["pause_reason"],
        serde_json::Value::Null,
        "pause_reason must not be surfaced for a schedule that is not paused, \
             even if the DB row has a stale value"
    );
}

#[test]
fn truncate_preview_entries_no_bounds_passes_through_unchanged() {
    let fire = autumn_harvest::time::utc_ymd_hms(2026, 6, 1, 9, 0, 0).unwrap();
    let entries = vec![preview_entry_at(fire, true), preview_entry_at(fire, true)];
    let out = truncate_preview_entries_by_bounds(entries, None, None);
    assert_eq!(out.len(), 2, "no bounds must not truncate anything");
}

#[test]
fn truncate_preview_entries_drops_entries_at_or_after_end_at() {
    let t0 = autumn_harvest::time::utc_ymd_hms(2026, 6, 1, 9, 0, 0).unwrap();
    let t1 = t0 + jiff::SignedDuration::from_hours(1);
    let t2 = t0 + jiff::SignedDuration::from_hours(2);
    let entries = vec![
        preview_entry_at(t0, true),
        preview_entry_at(t1, true),
        preview_entry_at(t2, true),
    ];
    // end_at == t1: t1 is >= end_at so it (and everything after) is dropped.
    let out = truncate_preview_entries_by_bounds(entries, Some(t1), None);
    assert_eq!(
        out.len(),
        1,
        "only the entry strictly before end_at must survive"
    );
    assert_eq!(out[0].scheduled_at, t0);
}

#[test]
fn truncate_preview_entries_stops_after_remaining_budget_is_exhausted() {
    let t0 = autumn_harvest::time::utc_ymd_hms(2026, 6, 1, 9, 0, 0).unwrap();
    let t1 = t0 + jiff::SignedDuration::from_hours(1);
    let t2 = t0 + jiff::SignedDuration::from_hours(2);
    let entries = vec![
        preview_entry_at(t0, true),
        preview_entry_at(t1, true),
        preview_entry_at(t2, true),
    ];
    let out = truncate_preview_entries_by_bounds(entries, None, Some(2));
    assert_eq!(
        out.len(),
        2,
        "only the first `remaining` actually-firing entries survive"
    );
}

#[test]
fn truncate_preview_entries_calendar_skipped_entries_do_not_consume_budget() {
    let t0 = autumn_harvest::time::utc_ymd_hms(2026, 6, 1, 9, 0, 0).unwrap();
    let t1 = t0 + jiff::SignedDuration::from_hours(1);
    let t2 = t0 + jiff::SignedDuration::from_hours(2);
    let entries = vec![
        preview_entry_at(t0, true),
        preview_entry_at(t1, false), // calendar-suppressed — must not consume budget
        preview_entry_at(t2, true),
    ];
    let out = truncate_preview_entries_by_bounds(entries, None, Some(2));
    assert_eq!(
        out.len(),
        3,
        "a calendar-skipped entry between two budgeted fires must survive and not \
             itself be counted against the budget"
    );
}

#[test]
fn truncate_preview_entries_would_skip_if_active_entries_still_consume_budget() {
    // Pins the deliberate worst-case approximation. The preview cannot see
    // future concurrency. So an entry flagged `would_skip_if_active` (the
    // overlap policy could drop it at dispatch) still consumes budget here.
    // See the doc comment on `truncate_preview_entries_by_bounds`.
    let t0 = autumn_harvest::time::utc_ymd_hms(2026, 6, 1, 9, 0, 0).unwrap();
    let t1 = t0 + jiff::SignedDuration::from_hours(1);
    let entries = vec![preview_entry_at(t0, true), preview_entry_at(t1, true)];
    assert!(
        entries.iter().all(|e| e.would_skip_if_active),
        "preview_entry_at uses overlap_policy \"skip\", so every firing entry \
             must be flagged would_skip_if_active"
    );
    let out = truncate_preview_entries_by_bounds(entries, None, Some(1));
    assert_eq!(
        out.len(),
        1,
        "a would_skip_if_active entry still consumes one unit of budget — the \
             truncation is a conservative worst case, not an optimistic forecast"
    );
}

#[test]
fn truncate_preview_entries_zero_budget_yields_no_entries() {
    let t0 = autumn_harvest::time::utc_ymd_hms(2026, 6, 1, 9, 0, 0).unwrap();
    let entries = vec![preview_entry_at(t0, true)];
    let out = truncate_preview_entries_by_bounds(entries, None, Some(0));
    assert!(
        out.is_empty(),
        "zero remaining budget must suppress all future fires"
    );
}

#[test]
fn truncate_preview_entries_calendar_skipped_entry_after_budget_exhausted_is_dropped() {
    // A calendar-suppressed entry (effective_at.is_none())
    // consumes no budget. But it must not slip past the budget-exhausted
    // cutoff once a prior entry spent the last unit. The schedule is
    // terminal at that point, skipped or not.
    let t0 = autumn_harvest::time::utc_ymd_hms(2026, 6, 1, 9, 0, 0).unwrap();
    let t1 = t0 + jiff::SignedDuration::from_hours(1);
    let t2 = t0 + jiff::SignedDuration::from_hours(2);
    let entries = vec![
        preview_entry_at(t0, true),  // consumes the only unit of budget
        preview_entry_at(t1, false), // calendar-suppressed — must NOT survive
        preview_entry_at(t2, true),
    ];
    let out = truncate_preview_entries_by_bounds(entries, None, Some(1));
    assert_eq!(
        out.len(),
        1,
        "once the budget hits zero, no further entries (fired or skipped) may \
             be shown, even calendar-suppressed ones"
    );
    assert_eq!(out[0].scheduled_at, t0);
}

#[test]
fn management_api_routes_includes_post_schedule_preview() {
    let routes = management_api_routes();
    assert!(
        routes.contains(&("POST", "/admin/schedules/preview")),
        "POST /admin/schedules/preview must be listed in management_api_routes; found: {routes:?}"
    );
}

#[test]
fn management_api_response_fields_includes_post_schedule_preview() {
    let fields = management_api_response_fields();
    assert!(
        fields
            .iter()
            .any(|(m, p, _)| *m == "POST" && *p == "/admin/schedules/preview"),
        "POST /admin/schedules/preview must be listed in management_api_response_fields"
    );
}

// ── Candidate preview handler validation ──────────

#[test]
fn candidate_request_invalid_skip_policy_fails_deserialization_gracefully() {
    // The struct accepts any string (validated at handler time), so
    // deserialization itself must succeed — handler rejects the bad value.
    let json = r#"{"schedule_expr":"0 9 * * *","skip_policy":"never"}"#;
    let req: CandidateSchedulePreviewRequest =
        serde_json::from_str(json).expect("struct accepts any string for skip_policy");
    assert_eq!(req.skip_policy, "never");
}

#[test]
fn candidate_request_invalid_overlap_policy_fails_deserialization_gracefully() {
    let json = r#"{"schedule_expr":"0 9 * * *","overlap_policy":"unknown"}"#;
    let req: CandidateSchedulePreviewRequest =
        serde_json::from_str(json).expect("struct accepts any string for overlap_policy");
    assert_eq!(req.overlap_policy, "unknown");
}

#[test]
fn candidate_request_large_jitter_u64_parses_into_struct() {
    // u64::MAX is representable in JSON and should parse into the struct;
    // the handler rejects it via validate_jitter (not a parse error).
    let json = format!(
        r#"{{"schedule_expr":"0 9 * * *","jitter_secs":{}}}"#,
        u64::MAX
    );
    let req: CandidateSchedulePreviewRequest =
        serde_json::from_str(&json).expect("u64::MAX must parse into the struct");
    assert_eq!(req.jitter_secs, Some(u64::MAX));
}

#[test]
fn parse_schedule_error_timezone_field_attributed_correctly() {
    // "Not/ATimezone" error message from validate_schedule contains "timezone".
    let result = parse_schedule_expr_with_tz("0 9 * * *", "Not/ATimezone");
    let err = result.unwrap_err();
    let field = if err.to_lowercase().contains("timezone") || err.to_lowercase().contains("tz") {
        "timezone"
    } else {
        "schedule_expr"
    };
    assert_eq!(
        field, "timezone",
        "timezone parse error must be attributed to 'timezone' field, not 'schedule_expr': {err}"
    );
}

#[test]
fn parse_schedule_error_bad_cron_attributed_to_schedule_expr() {
    let result = parse_schedule_expr_with_tz("not a cron", "UTC");
    let err = result.unwrap_err();
    let field = if err.to_lowercase().contains("timezone") || err.to_lowercase().contains("tz") {
        "timezone"
    } else {
        "schedule_expr"
    };
    assert_eq!(
        field, "schedule_expr",
        "cron parse error must be attributed to 'schedule_expr': {err}"
    );
}

// ── Registered workflow schema endpoint tests ─────────────────

fn make_schema_registry() -> Arc<HandlerRegistry> {
    fn my_input_schema() -> serde_json::Value {
        serde_json::json!({
            "type": "object",
            "properties": {
                "user_id": {"type": "integer"},
                "email": {"type": "string"}
            },
            "required": ["user_id", "email"]
        })
    }

    Arc::new(HandlerRegistry::new(
        vec![
            autumn_harvest::WorkflowInfo {
                mcp_hints: autumn_harvest::McpHints::DEFAULT,
                quota: None,
                declared_activities: None,
                declared_children: None,
                mcp: false,
                name: "schema_wf",
                module: "tests",
                handler: |_ctx, input| Box::pin(async move { Ok(input) }),
                execution_timeout: None,
                chain_execution_timeout: None,
                concurrency: None,

                debounce: None,
                batch: None,
                throttle: None,
                max_input_bytes: None,
                sla: None,
                owner: None,
                runbook_url: None,
                severity: None,
                description: Some("A workflow with an input schema"),
                input_schema: Some(my_input_schema),
                output_schema: None,
                error_schema: None,
                retry_policy: None,
            },
            autumn_harvest::WorkflowInfo {
                mcp_hints: autumn_harvest::McpHints::DEFAULT,
                quota: None,
                declared_activities: None,
                declared_children: None,
                mcp: false,
                name: "no_schema_wf",
                module: "tests",
                handler: |_ctx, input| Box::pin(async move { Ok(input) }),
                execution_timeout: None,
                chain_execution_timeout: None,
                concurrency: None,

                debounce: None,
                batch: None,
                throttle: None,
                max_input_bytes: None,
                sla: None,
                owner: None,
                runbook_url: None,
                severity: None,
                description: None,
                input_schema: None,
                output_schema: None,
                error_schema: None,
                retry_policy: None,
            },
        ],
        vec![],
    ))
}

#[test]
fn registered_workflow_record_from_info_includes_schema() {
    let registry = make_schema_registry();
    let info = registry.workflows.get("schema_wf").unwrap();
    let record = autumn_harvest::info::RegisteredWorkflowRecord::from_info(info);

    assert_eq!(record.name, "schema_wf");
    assert_eq!(
        record.description.as_deref(),
        Some("A workflow with an input schema")
    );
    assert!(
        record.input_schema.is_some(),
        "input_schema must be present"
    );
    assert_eq!(
        record.input_schema.as_ref().unwrap()["type"],
        "object",
        "schema type must be 'object'"
    );
    assert!(record.output_schema.is_none());
    assert!(record.error_schema.is_none());
}

#[test]
fn registered_workflow_record_from_info_nulls_for_no_schema() {
    let registry = make_schema_registry();
    let info = registry.workflows.get("no_schema_wf").unwrap();
    let record = autumn_harvest::info::RegisteredWorkflowRecord::from_info(info);

    assert_eq!(record.name, "no_schema_wf");
    assert!(record.description.is_none());
    assert!(record.input_schema.is_none());
    assert!(record.output_schema.is_none());
    assert!(record.error_schema.is_none());

    // Serialized JSON: input_schema / output_schema / error_schema are `null`
    let json = serde_json::to_value(&record).unwrap();
    assert!(json["input_schema"].is_null());
    assert!(json["output_schema"].is_null());
    assert!(json["error_schema"].is_null());
    // description is omitted (skip_serializing_if)
    assert!(
        json.get("description")
            .is_none_or(serde_json::Value::is_null)
    );
}

#[test]
fn validate_input_rejects_missing_required_field() {
    let registry = make_schema_registry();
    let info = registry.workflows.get("schema_wf").unwrap();

    // Missing "email"
    let bad_input = serde_json::json!({"user_id": 42});
    let err = info.validate_input(&bad_input).unwrap_err();
    assert!(!err.is_empty(), "should have at least one violation");
    let found = err
        .iter()
        .any(|v| v.field_path.as_deref().is_some_and(|p| p.contains("email")));
    assert!(found, "violation must reference the 'email' field path");
}

#[test]
fn validate_input_accepts_valid_input() {
    let registry = make_schema_registry();
    let info = registry.workflows.get("schema_wf").unwrap();

    let good = serde_json::json!({"user_id": 1, "email": "a@b.com"});
    assert!(
        info.validate_input(&good).is_ok(),
        "valid input must pass schema validation"
    );
}

#[test]
fn validate_input_passes_through_when_no_schema() {
    let registry = make_schema_registry();
    let info = registry.workflows.get("no_schema_wf").unwrap();

    let any = serde_json::json!({"totally": "arbitrary"});
    assert!(
        info.validate_input(&any).is_ok(),
        "no-schema workflow must accept any input"
    );
}

#[test]
fn schema_violation_serialises_with_field_path() {
    let v = autumn_harvest::info::SchemaViolation {
        message: "missing required field 'name'".to_string(),
        field_path: Some("/name".to_string()),
    };
    let json = serde_json::to_value(&v).unwrap();
    assert_eq!(json["message"], "missing required field 'name'");
    assert_eq!(json["field_path"], "/name");
}

// ── update-with-start route registration ────────────────────

#[test]
fn management_api_routes_includes_post_update_with_start() {
    let routes = management_api_routes();
    assert!(
        routes.contains(&("POST", "/workflows/{workflow_name}/update-with-start")),
        "POST /workflows/{{workflow_name}}/update-with-start must be listed in management_api_routes; found: {routes:?}"
    );
}

#[test]
fn management_api_request_fields_includes_update_with_start() {
    let fields = management_api_request_fields();
    let entry = fields
        .iter()
        .find(|(m, p, _)| *m == "POST" && *p == "/workflows/{workflow_name}/update-with-start");
    assert!(
        entry.is_some(),
        "POST /workflows/{{workflow_name}}/update-with-start must be in management_api_request_fields"
    );
    let (_, _, body_fields) = entry.unwrap();
    let body = body_fields.expect("update-with-start must have a structured body");
    assert!(
        body.contains(&"workflow_id"),
        "must include workflow_id field"
    );
    assert!(
        body.contains(&"update_name"),
        "must include update_name field"
    );
    assert!(
        body.contains(&"update_args"),
        "must include update_args field"
    );
    assert!(
        body.contains(&"start_input"),
        "must include start_input field"
    );
}

#[test]
fn management_api_response_fields_includes_update_with_start() {
    let fields = management_api_response_fields();
    assert!(
        fields
            .iter()
            .any(|(m, p, _)| *m == "POST" && *p == "/workflows/{workflow_name}/update-with-start"),
        "POST /workflows/{{workflow_name}}/update-with-start must be in management_api_response_fields"
    );
}

// ── Cursor pagination + time-range filters ──────────────────

#[test]
fn parse_workflow_filters_parses_started_after() {
    let filters = parse_workflow_filters(&pairs(&[("started_after", "2026-01-01T00:00:00Z")]))
        .expect("valid RFC 3339 started_after should parse");
    assert!(filters.started_after.is_some());
}

#[test]
fn parse_workflow_filters_parses_started_before() {
    let filters = parse_workflow_filters(&pairs(&[("started_before", "2026-06-18T12:00:00Z")]))
        .expect("valid RFC 3339 started_before should parse");
    assert!(filters.started_before.is_some());
}

#[test]
fn parse_workflow_filters_rejects_invalid_started_after() {
    let err = parse_workflow_filters(&pairs(&[("started_after", "not-a-date")]))
        .expect_err("invalid started_after must error");
    assert!(
        err.to_string().contains("invalid started_after"),
        "expected helpful error, got: {err}"
    );
}

#[test]
fn parse_workflow_filters_rejects_invalid_started_before() {
    let err = parse_workflow_filters(&pairs(&[("started_before", "yesterday")]))
        .expect_err("invalid started_before must error");
    assert!(err.to_string().contains("invalid started_before"));
}

#[test]
fn parse_workflow_filters_parses_exec_id_prefix() {
    let filters = parse_workflow_filters(&pairs(&[("exec_id_prefix", "abc123")]))
        .expect("exec_id_prefix should parse");
    assert_eq!(filters.exec_id_prefix.as_deref(), Some("abc123"));
}

#[test]
fn parse_workflow_filters_parses_order_desc() {
    let filters =
        parse_workflow_filters(&pairs(&[("order", "desc")])).expect("order=desc should parse");
    assert!(matches!(filters.order, WorkflowSortOrder::Desc));
    assert!(filters.paginated, "order param must set paginated=true");
}

#[test]
fn parse_workflow_filters_parses_order_asc() {
    let filters =
        parse_workflow_filters(&pairs(&[("order", "asc")])).expect("order=asc should parse");
    assert!(matches!(filters.order, WorkflowSortOrder::Asc));
    assert!(filters.paginated, "order param must set paginated=true");
}

#[test]
fn parse_workflow_filters_parses_order_case_insensitive() {
    let filters = parse_workflow_filters(&pairs(&[("order", "DESC")]))
        .expect("order=DESC (uppercase) should parse");
    assert!(matches!(filters.order, WorkflowSortOrder::Desc));
}

#[test]
fn parse_workflow_filters_rejects_unknown_order() {
    let err = parse_workflow_filters(&pairs(&[("order", "newest_first")]))
        .expect_err("unknown order value must error");
    assert!(err.to_string().contains("invalid order"));
}

#[test]
fn parse_workflow_filters_parses_page_size() {
    let filters =
        parse_workflow_filters(&pairs(&[("page_size", "25")])).expect("page_size should parse");
    assert_eq!(filters.limit, 25);
    assert!(filters.paginated, "page_size param must set paginated=true");
}

#[test]
fn parse_workflow_filters_clamps_page_size_to_max() {
    let filters = parse_workflow_filters(&pairs(&[("page_size", "9999")]))
        .expect("oversize page_size should clamp");
    assert_eq!(filters.limit, MAX_WORKFLOW_LIMIT);
}

#[test]
fn parse_workflow_filters_rejects_invalid_page_size() {
    let err = parse_workflow_filters(&pairs(&[("page_size", "big")]))
        .expect_err("non-numeric page_size must error");
    assert!(err.to_string().contains("invalid page_size"));
}

#[test]
fn parse_workflow_filters_page_size_wins_over_limit_regardless_of_order() {
    // page_size before limit.
    let a = parse_workflow_filters(&pairs(&[("page_size", "25"), ("limit", "200")]))
        .expect("should parse");
    assert_eq!(a.limit, 25, "page_size must override limit");
    // limit before page_size — page_size must still win.
    let b = parse_workflow_filters(&pairs(&[("limit", "200"), ("page_size", "25")]))
        .expect("should parse");
    assert_eq!(
        b.limit, 25,
        "page_size must override limit regardless of order"
    );
}

#[test]
fn parse_workflow_filters_cursor_sets_paginated() {
    // This does not test the cursor body (the round-trip test does that),
    // just that a `cursor` param flips the paginated flag.
    let encoded = encode_workflow_list_cursor_raw(
        &"2026-06-18T10:00:00Z".parse::<jiff::Timestamp>().unwrap(),
        &uuid::Uuid::nil(),
    );
    let filters =
        parse_workflow_filters(&pairs(&[("cursor", &encoded)])).expect("valid cursor should parse");
    assert!(filters.paginated, "cursor param must set paginated=true");
    assert!(filters.cursor.is_some());
}

#[test]
fn parse_workflow_filters_cursor_roundtrips() {
    let created_at = "2026-06-18T10:00:00.123456Z"
        .parse::<jiff::Timestamp>()
        .unwrap();
    let exec_id = uuid::Uuid::parse_str("550e8400-e29b-41d4-a716-446655440000").unwrap();

    let encoded = encode_workflow_list_cursor_raw(&created_at, &exec_id);
    let decoded = parse_workflow_cursor(&encoded).expect("cursor must round-trip");
    assert_eq!(decoded.created_at, created_at);
    assert_eq!(decoded.exec_id, exec_id);
}

#[test]
fn parse_workflow_cursor_rejects_malformed() {
    let err = parse_workflow_cursor("not-valid").expect_err("malformed cursor must error");
    assert!(err.to_string().contains("invalid cursor"));
}

#[test]
fn parse_workflow_cursor_rejects_bad_timestamp() {
    let err = parse_workflow_cursor("not-a-date|550e8400-e29b-41d4-a716-446655440000")
        .expect_err("bad timestamp must error");
    assert!(err.to_string().contains("invalid cursor"));
}

/// A cursor reads every instant that `parse_from_rfc3339` read.
#[test]
fn cursor_parsers_read_the_chrono_rfc3339_grammar() {
    let id = "550e8400-e29b-41d4-a716-446655440000";
    let expected: jiff::Timestamp = "2026-01-01T00:00:00.123456789Z".parse().unwrap();
    let ten_digits = format!("2026-01-01T00:00:00.1234567891Z|{id}");
    assert_eq!(
        parse_workflow_cursor(&ten_digits).unwrap().created_at,
        expected
    );
    assert_eq!(
        parse_workflow_children_cursor(&ten_digits)
            .unwrap()
            .started_at,
        expected
    );
    let sentinel = format!("9999-12-31T23:59:59Z|{id}");
    assert_eq!(
        parse_workflow_cursor(&sentinel).unwrap().created_at,
        jiff::Timestamp::MAX
    );
    let minus_sign = format!("2026-01-01T00:00:00\u{2212}05:00|{id}");
    assert_eq!(
        parse_workflow_children_cursor(&minus_sign)
            .unwrap()
            .started_at,
        "2026-01-01T05:00:00Z".parse::<jiff::Timestamp>().unwrap()
    );
}

#[test]
fn parse_workflow_cursor_rejects_bad_uuid() {
    let err =
        parse_workflow_cursor("2026-06-18T10:00:00Z|not-a-uuid").expect_err("bad uuid must error");
    assert!(err.to_string().contains("invalid cursor"));
}

#[test]
fn parse_workflow_filters_without_pagination_params_not_paginated() {
    // Legacy callers — only limit/state/search_attr — must NOT set paginated.
    let filters = parse_workflow_filters(&pairs(&[
        ("limit", "10"),
        ("state", "RUNNING"),
        ("search_attr", "tenant:acme"),
    ]))
    .expect("legacy params must parse");
    assert!(
        !filters.paginated,
        "no pagination params → paginated must be false"
    );
}

// ── Synthetic liveness canary list exclusion ───────────

#[test]
fn exclude_canary_from_list_hides_canaries_by_default() {
    // No workflow_name filter → canary rows are hidden.
    assert!(exclude_canary_from_list(None));
    // An ordinary workflow_name filter → canary rows stay hidden.
    assert!(exclude_canary_from_list(Some("onboarding")));
}

#[test]
fn exclude_canary_from_list_includes_canaries_when_explicitly_filtered() {
    // Explicitly filtering to a canary workflow name opts back in.
    assert!(!exclude_canary_from_list(Some(
        "__harvest_canary_probe__default"
    )));
    assert!(!exclude_canary_from_list(Some(
        "__harvest_canary_probe__email"
    )));
}

// ── Read-path payload decoding ──────────────────────────────

#[test]
fn decode_gate_requires_flag_and_admin() {
    // Truth table: the decoder is obtainable only when the deployment-level opt-in flag
    // is set AND the request has harvest-admin access. Any refactor flipping either leg is a
    // security regression.
    assert!(decode_gate(true, true), "flag on + admin ⇒ decode");
    assert!(
        !decode_gate(true, false),
        "flag on + non-admin ⇒ NEVER decode (ungated describe routes)"
    );
    assert!(
        !decode_gate(false, true),
        "flag off ⇒ byte-identical responses even for admins"
    );
    assert!(!decode_gate(false, false));
}

#[test]
fn api_state_decode_payloads_on_read_defaults_off() {
    // The opt-in must default off by construction: a fresh
    // HarvestApiState (standalone runner, or plugin without the flag)
    // never decodes.
    let state = HarvestApiState::new();
    assert!(
        !state.decode_payloads_on_read(),
        "decode_payloads_on_read must default to false (issue #608 AC1)"
    );
    state.set_decode_payloads_on_read(true);
    assert!(state.decode_payloads_on_read());
    state.set_decode_payloads_on_read(false);
    assert!(!state.decode_payloads_on_read());
}

// ── Read-only operator role ─────────────────────────────────

fn session_with(pairs: &[(&str, &str)]) -> Session {
    let mut data = std::collections::HashMap::new();
    for (k, v) in pairs {
        data.insert((*k).to_string(), (*v).to_string());
    }
    Session::new_for_test("harvest-test-session".to_string(), data)
}

#[tokio::test]
async fn readonly_access_recognizes_readonly_markers_and_rejects_admin() {
    // No session ⇒ full access (not readonly-restricted).
    assert!(!has_harvest_readonly_access(None).await);

    // Every read-only role value + flag marker ⇒ readonly.
    for role in [
        "harvest_readonly",
        "harvest_operator",
        "operator",
        "readonly",
        "read_only",
    ] {
        assert!(
            has_harvest_readonly_access(Some(session_with(&[("role", role)]))).await,
            "role={role} must be recognized as read-only"
        );
    }
    for flag in ["is_harvest_readonly", "is_harvest_operator"] {
        assert!(
            has_harvest_readonly_access(Some(session_with(&[(flag, "true")]))).await,
            "flag {flag}=true must be recognized as read-only"
        );
        assert!(
            has_harvest_readonly_access(Some(session_with(&[(flag, "1")]))).await,
            "flag {flag}=1 must be recognized as read-only"
        );
    }

    // Admin marker present ⇒ NOT readonly-restricted (admin wins),
    // even if a read-only marker is also present.
    for admin in [("role", "admin"), ("role", "harvest_admin")] {
        assert!(!has_harvest_readonly_access(Some(session_with(&[admin]))).await);
    }
    for flag in ["is_harvest_admin", "is_admin"] {
        assert!(!has_harvest_readonly_access(Some(session_with(&[(flag, "true")]))).await);
    }
    assert!(
        !has_harvest_readonly_access(Some(session_with(&[
            ("role", "harvest_readonly"),
            ("is_harvest_admin", "true"),
        ])))
        .await,
        "admin marker must win over a concurrent read-only marker"
    );

    // No relevant marker ⇒ full access (not readonly-restricted).
    assert!(!has_harvest_readonly_access(Some(session_with(&[("user_id", "u1")]))).await);
}

#[tokio::test]
async fn readonly_access_normalizes_marker_case_and_truthy_spellings() {
    // A case-mismatched read-only marker must still be recognized —
    // failing to would fail OPEN (an embedder intending restriction
    // silently grants admin). Mixed-case / padded role values.
    for role in [
        "ReadOnly",
        "READONLY",
        "Read_Only",
        "  harvest_readonly  ",
        "Harvest_Operator",
        "OPERATOR",
    ] {
        assert!(
            has_harvest_readonly_access(Some(session_with(&[("role", role)]))).await,
            "case/whitespace-variant role={role:?} must be recognized as read-only"
        );
    }
    // Broader truthy spellings, case-insensitive.
    for truthy in ["TRUE", "True", "yes", "YES", "On", "1", " true "] {
        assert!(
            has_harvest_readonly_access(Some(session_with(&[("is_harvest_readonly", truthy)])))
                .await,
            "is_harvest_readonly={truthy:?} must be truthy"
        );
    }
    // A mis-cased ADMIN marker must still win over a read-only marker
    // (admin ⊇ read-only), so admin case-mismatch never restricts.
    assert!(
        !has_harvest_readonly_access(Some(session_with(&[
            ("role", "harvest_readonly"),
            ("is_harvest_admin", "TRUE"),
        ])))
        .await,
        "mis-cased admin flag must still win over a concurrent read-only marker"
    );
    assert!(
        !has_harvest_readonly_access(Some(session_with(&[("role", "Harvest_Admin")]))).await,
        "mis-cased admin role must not be treated as read-only"
    );
}

#[test]
fn classify_route_matches_class_and_precedence() {
    use axum::http::Method;

    // Static-beats-param precedence: /workflows/count is ReadOnly and must
    // NOT be captured by the /workflows/{id} ReadOnly matcher. Both read, but
    // the precedence is load-bearing: a mutation like /workflows/batch_start
    // is never mistaken for /workflows/{id}.
    assert_eq!(
        classify_route(&Method::POST, "/workflows/batch_start"),
        RouteClass::Mutating,
        "static POST /workflows/batch_start must not match a param route"
    );
    // Per-method divergence on the same path.
    assert_eq!(
        classify_route(&Method::GET, "/admin/schedules/abc-123"),
        RouteClass::ReadOnly
    );
    assert_eq!(
        classify_route(&Method::DELETE, "/admin/schedules/abc-123"),
        RouteClass::Mutating
    );
    assert_eq!(
        classify_route(&Method::PATCH, "/admin/schedules/abc-123"),
        RouteClass::Mutating
    );
    // Concrete param path resolves to the templated route's class.
    assert_eq!(
        classify_route(&Method::GET, "/workflows/exec-uuid"),
        RouteClass::ReadOnly
    );
    assert_eq!(
        classify_route(&Method::POST, "/workflows/exec-uuid/cancel"),
        RouteClass::Mutating
    );
    // ReadOnly POST-for-body routes: keyed on class, never the verb.
    assert_eq!(
        classify_route(&Method::POST, "/workflows/exec-uuid/query/progress"),
        RouteClass::ReadOnly
    );
    assert_eq!(
        classify_route(&Method::POST, "/admin/build-routing/retire"),
        RouteClass::ReadOnly
    );
    assert_eq!(
        classify_route(&Method::POST, "/admin/schedules/preview"),
        RouteClass::ReadOnly
    );
    // PublicSafe.
    assert_eq!(
        classify_route(&Method::GET, "/health"),
        RouteClass::PublicSafe
    );
    // Newly-classified mutations.
    assert_eq!(
        classify_route(&Method::POST, "/admin/circuits/act/force-open"),
        RouteClass::Mutating
    );
    assert_eq!(
        classify_route(&Method::DELETE, "/calendars/business"),
        RouteClass::Mutating
    );
    // by-id 4-segment mutation vs 2-segment stub (ReadOnly).
    assert_eq!(
        classify_route(&Method::POST, "/workflows/by-id/wf/wid/cancel"),
        RouteClass::Mutating
    );
    assert_eq!(
        classify_route(&Method::POST, "/workflows/by-id/wf"),
        RouteClass::ReadOnly
    );
}

#[test]
fn classify_route_head_inherits_get_class() {
    use axum::http::Method;
    // HEAD is served by axum through the GET handler. So it inherits the
    // read class of the GET route and does not fail closed to Mutating. A
    // read-only principal must be able to HEAD-probe readable resources.
    assert_eq!(
        classify_route(&Method::HEAD, "/health"),
        RouteClass::PublicSafe
    );
    assert_eq!(
        classify_route(&Method::HEAD, "/workflows/exec-uuid"),
        RouteClass::ReadOnly
    );
    assert_eq!(
        classify_route(&Method::HEAD, "/admin/schedules/abc-123"),
        RouteClass::ReadOnly,
        "HEAD must map to the GET class even where DELETE/PATCH are Mutating"
    );
    // A HEAD of a path with no GET route still fails closed.
    assert_eq!(
        classify_route(&Method::HEAD, "/totally/unknown/route"),
        RouteClass::Mutating
    );
    // deny_readonly_mutation must permit HEAD of a read route.
    assert!(!deny_readonly_mutation(
        true,
        classify_route(&Method::HEAD, "/workflows/exec-uuid")
    ));
}

#[test]
fn classify_route_fails_closed_on_unknown() {
    use axum::http::Method;
    // Unmatched path ⇒ Mutating (fail closed).
    assert_eq!(
        classify_route(&Method::GET, "/totally/unknown/route"),
        RouteClass::Mutating
    );
    // Unknown method for an existing path ⇒ Mutating (fail closed).
    assert_eq!(
        classify_route(&Method::PUT, "/workflows/exec-uuid"),
        RouteClass::Mutating
    );
    // The /ui sub-router is unclassified ⇒ Mutating (fail closed).
    assert_eq!(
        classify_route(&Method::GET, "/ui/workflows"),
        RouteClass::Mutating
    );
}

#[test]
fn route_class_matchers_build_without_conflict() {
    // Building the matchers panics on any matchit insert conflict. So
    // resolving them proves that the whole CLASSIFIED_ROUTES set registers
    // and parses. Positional param normalization avoids name-conflict panics,
    // and every template splits into a known method.
    let matchers = route_class_matchers();
    assert!(!matchers.is_empty());
    assert!(matchers.contains_key(&axum::http::Method::GET));
    assert!(matchers.contains_key(&axum::http::Method::POST));
    assert!(matchers.contains_key(&axum::http::Method::DELETE));
}

#[test]
fn requires_admin_scope_matches_only_token_management() {
    let id = "0b7e6a52-4a3c-4f62-9d55-1f6a1c0a7e11";
    assert!(requires_admin_scope(
        &axum::http::Method::POST,
        "/admin/tokens"
    ));
    assert!(requires_admin_scope(
        &axum::http::Method::DELETE,
        &format!("/admin/tokens/{id}")
    ));
    assert!(!requires_admin_scope(
        &axum::http::Method::GET,
        "/admin/tokens"
    ));
    // Any mutation under a token prefix is admin-only, listed or not.
    assert!(requires_admin_scope(
        &axum::http::Method::POST,
        "/admin/tokens/"
    ));
    assert!(requires_admin_scope(
        &axum::http::Method::POST,
        &format!("/admin/tokens/{id}/rotate")
    ));
    assert!(requires_admin_scope(&axum::http::Method::PUT, "/modules/x"));
    assert!(!requires_admin_scope(
        &axum::http::Method::GET,
        "/modules/x"
    ));
    assert!(!requires_admin_scope(
        &axum::http::Method::POST,
        "/admin/tokensx"
    ));
    assert!(!requires_admin_scope(
        &axum::http::Method::POST,
        "/workflows/x/cancel"
    ));
}

#[test]
fn requires_admin_scope_matches_the_agent_answer_routes() {
    // Issue #2972: an answer route needs the answer grant. The generic signal
    // routes stay open to a `mutate` caller.
    let post = axum::http::Method::POST;
    for kind in ["approval", "authorization", "demotion", "reconcile", "undo"] {
        assert!(requires_admin_scope(
            &post,
            &format!("/workflows/x/agent-answers/{kind}/tool_approval%3A0%3A0%3Ac1")
        ));
        assert!(requires_admin_scope(
            &post,
            &format!("/workflows/by-id/agent/a%2Fb/agent-answers/{kind}/n")
        ));
    }
    // No answer route accepts `undo_request:`, so no route has that segment.
    assert!(!requires_admin_scope(
        &post,
        "/workflows/x/agent-answers/undo_request/n"
    ));
    assert!(!requires_admin_scope(
        &post,
        "/workflows/x/signal/tool_approval:0:0:c1"
    ));
    assert!(!requires_admin_scope(
        &post,
        "/workflows/by-id/agent/a/signal/tool_approval:0:0:c1"
    ));
    // Issue #3049: the post-terminal undo route needs the same grant.
    assert!(requires_admin_scope(
        &post,
        "/workflows/x/agent-compensation"
    ));
    assert!(!requires_admin_scope(
        &axum::http::Method::GET,
        "/workflows/x/agent-compensation"
    ));
}

#[test]
fn requires_admin_scope_matches_the_vantage_answer_form() {
    // Issue #2972: Vantage is nested at `/ui` inside the auth layers. The
    // answer form needs the answer grant, as the API answer routes do.
    let post = axum::http::Method::POST;
    for kind in ["approval", "authorization", "anything"] {
        assert!(requires_admin_scope(
            &post,
            &format!("/ui/workflows/x/agent-answers/{kind}")
        ));
    }
    assert!(!requires_admin_scope(
        &axum::http::Method::GET,
        "/ui/workflows/x/agent-answers/approval"
    ));
    assert!(!requires_admin_scope(&post, "/ui/workflows/x/signal"));
    assert!(!requires_admin_scope(&post, "/ui/workflows/x/cancel"));
}

#[tokio::test]
async fn the_answer_form_admits_an_admin_token_only() {
    // Issue #2972: the handler checks the grant again. A token passes on
    // its scope alone, whatever the session holds.
    use crate::api_token::TokenScope;
    let state = HarvestApiState::new();
    state.set_admin_auth_boundary(true);
    assert!(has_answer_form_access(&state, Some(TokenScope::Admin), None).await);
    for scope in [TokenScope::Mutate, TokenScope::Read] {
        assert!(!has_answer_form_access(&state, Some(scope), None).await);
    }
    // With no token, the admin check of the session decides.
    assert!(has_answer_form_access(&state, None, None).await);
    state.set_admin_auth_boundary(false);
    assert!(!has_answer_form_access(&state, None, None).await);
}

#[test]
fn execution_id_in_path_decodes_only_execution_params() {
    use autumn_harvest::types::{ExecutionId, ShardId};
    // Only execution-id positions yield a shard.
    let exec = ExecutionId::new_for_shard(ShardId::new(7));
    for path in [
        format!("/workflows/{exec}"),
        format!("/workflows/{exec}/cancel"),
        format!("/executions/{exec}/events/stream"),
        format!("/dags/nightly/runs/{exec}"),
        // Percent-encoded, as a client may send it.
        format!(
            "/workflows/%{:02X}{}/cancel",
            exec.to_string().as_bytes()[0],
            &exec.to_string()[1..]
        ),
        format!("/ui/workflows/{exec}/cancel"),
        format!("/ui/dags/nightly/runs/{exec}/retry"),
    ] {
        let method = if path.ends_with("/cancel") || path.ends_with("/retry") {
            axum::http::Method::POST
        } else {
            axum::http::Method::GET
        };
        assert_eq!(execution_id_in_path(&method, &path), Some(exec), "{path}");
    }
    for (method, path) in [
        (axum::http::Method::DELETE, format!("/admin/tokens/{exec}")),
        (axum::http::Method::DELETE, format!("/admin/gates/{exec}")),
        (axum::http::Method::POST, format!("/workflows/{exec}/start")),
        (axum::http::Method::GET, "/workflows/not-a-uuid".to_string()),
        (axum::http::Method::GET, "/workflows".to_string()),
        (
            axum::http::Method::POST,
            format!("/ui/schedules/{exec}/pause"),
        ),
        (axum::http::Method::GET, "/ui/workflows".to_string()),
    ] {
        assert_eq!(execution_id_in_path(&method, &path), None, "{path}");
    }
}

#[test]
fn normalize_route_template_rewrites_params_positionally() {
    assert_eq!(normalize_route_template("/health"), "/health");
    assert_eq!(
        normalize_route_template("/workflows/{id}"),
        "/workflows/{p0}"
    );
    assert_eq!(
        normalize_route_template("/workflows/{workflow_name}/start"),
        "/workflows/{p0}/start"
    );
    // Distinct positional names within one route (matchit forbids dup names).
    assert_eq!(
        normalize_route_template(
            "/workflows/by-id/{workflow_name}/{workflow_id}/query/{query_name}"
        ),
        "/workflows/by-id/{p0}/{p1}/query/{p2}"
    );
}

/// A literal trailing slash must survive normalization as a distinct template, or its `matchit`
/// insert collides with the no-slash sibling (`route_class_matchers_build_without_conflict` catches
/// this).
#[test]
fn normalize_route_template_preserves_a_trailing_slash() {
    assert_eq!(
        normalize_route_template("/workflows/by-id/{workflow_name}/"),
        "/workflows/by-id/{p0}/"
    );
    assert_ne!(
        normalize_route_template("/workflows/by-id/{workflow_name}/"),
        normalize_route_template("/workflows/by-id/{workflow_name}")
    );
}

#[test]
fn sse_frame_data_decodes_envelope_when_decoder_active_and_is_identity_when_none() {
    use autumn_harvest::payload_codec::{CodecError, PayloadCodec, PayloadCodecs};

    #[derive(Debug)]
    struct ReverseCodec;
    impl PayloadCodec for ReverseCodec {
        fn codec_id(&self) -> &'static str {
            "reverse"
        }
        fn encode(&self, raw: &[u8]) -> Result<Vec<u8>, CodecError> {
            let mut v = raw.to_vec();
            v.reverse();
            Ok(v)
        }
        fn decode(&self, encoded: &[u8]) -> Result<Vec<u8>, CodecError> {
            let mut v = encoded.to_vec();
            v.reverse();
            Ok(v)
        }
    }

    // Build an envelope-bearing serialized event exactly the shape the
    // SSE producer reads from harvest_events.event_data.
    let mut codecs = PayloadCodecs::default();
    codecs.set_default(Arc::new(ReverseCodec));
    let event = autumn_harvest::WorkflowEvent::WorkflowCompleted {
        output: serde_json::json!({"answer": 42}),
    };
    let event_data = codecs.encode_event(&event).expect("encode event");
    assert_eq!(
        event_data["data"]["output"]["_harvest_codec_envelope"], 1,
        "fixture sanity: the stored frame carries a codec envelope"
    );

    // Decoder inactive (flag off or non-admin): the frame is the raw inner
    // `data` object, envelope included.
    let raw_frame = sse_frame_data(&event_data, None);
    let raw: serde_json::Value = serde_json::from_str(&raw_frame).expect("frame is JSON");
    assert_eq!(
        raw["output"]["_harvest_codec_envelope"], 1,
        "with no decoder the frame must carry the stored ciphertext"
    );

    // Decoder active: the frame's payload fields are decoded in place.
    let decoded_frame = sse_frame_data(&event_data, Some(&codecs));
    let decoded: serde_json::Value = serde_json::from_str(&decoded_frame).expect("frame is JSON");
    assert_eq!(decoded["output"], serde_json::json!({"answer": 42}));
    assert!(
        !decoded_frame.contains("_harvest_codec_envelope"),
        "decoded frame must not leak the envelope: {decoded_frame}"
    );
}

// ── The run-graph readers must see DECODED payloads ────────
//
// `dag_retry::is_compensation_dispatch` reads `ActivityScheduled.input`, a
// payload-bearing field. On a codec-encrypting or payload-offloading
// deployment, a raw history hands it an opaque envelope. The predicate then
// returns `false`, and the compensator reads back as a forward node. The
// exclusion exists to close exactly that defect.

/// Build a codec registry whose default is the byte-reversal test codec, so
/// `encode_event` produces the real `_harvest_codec_envelope` shape.
fn reversing_codecs() -> autumn_harvest::payload_codec::PayloadCodecs {
    let mut codecs = autumn_harvest::payload_codec::PayloadCodecs::default();
    codecs.set_default(Arc::new(ReverseReadPathCodec));
    codecs
}

/// A compensation dispatch exactly as `unwind_dag_compensations` records it.
fn compensation_dispatch_event() -> autumn_harvest::WorkflowEvent {
    autumn_harvest::WorkflowEvent::ActivityScheduled {
        activity_id: autumn_harvest::types::ActivityExecId::new(),
        name: "undo_a".to_string(),
        input: serde_json::json!({
            "dag_compensate": "a",
            "input": serde_json::Value::Null,
            "output": serde_json::Value::Null,
        }),
        queue: "default".to_string(),
    }
}

/// The forward dispatch of node `a`, which is what makes the compensation envelope's
/// `dag_compensate` corroborate (the corroboration is *dispatch*, not completion).
fn forward_dispatch_event(name: &str) -> autumn_harvest::WorkflowEvent {
    autumn_harvest::WorkflowEvent::ActivityScheduled {
        activity_id: autumn_harvest::types::ActivityExecId::new(),
        name: name.to_string(),
        input: serde_json::json!({"payload": "ordinary user input"}),
        queue: "default".to_string(),
    }
}

#[test]
fn graph_history_needs_inflation_detects_opaque_payload_fields() {
    // A plain history needs no inflation pass at all — the default deployment (identity codecs, no
    // payload store) must skip the pass.
    let clean = vec![forward_dispatch_event("a"), compensation_dispatch_event()];
    assert!(
        !graph_history_needs_inflation(&clean),
        "a history with no envelope must skip the inflate/decode pass entirely"
    );

    // A codec-encoded `ActivityScheduled.input` must trigger it.
    let codecs = reversing_codecs();
    let encoded_value = codecs
        .encode_event(&compensation_dispatch_event())
        .expect("encode");
    assert_eq!(
        encoded_value["data"]["input"]["_harvest_codec_envelope"], 1,
        "fixture sanity: the stored event carries a codec envelope on `input`"
    );
    let encoded: autumn_harvest::WorkflowEvent =
        serde_json::from_value(encoded_value).expect("re-deserialize stored shape");
    assert!(
        graph_history_needs_inflation(&[encoded]),
        "an opaque ActivityScheduled.input must trigger the inflate/decode pass"
    );

    // A `MarkerRecorded.details` envelope must trigger it too: the run
    // graph's `dag_skip` fingerprint validation reads that field.
    let opaque_marker = autumn_harvest::WorkflowEvent::MarkerRecorded {
        name: "dag_skip:2".to_string(),
        details: serde_json::json!({
            "_harvest_offload_envelope": 1,
            "store_id": "s3",
            "key": "blob-1",
            "len": 4096,
            "checksum": "deadbeef",
        }),
    };
    assert!(
        graph_history_needs_inflation(&[opaque_marker]),
        "an opaque MarkerRecorded.details must trigger the inflate/decode pass"
    );
}

/// An offload reference that survives the pass must FAIL the retry, not silently pass through as an
/// opaque payload.
///
/// The reachable shape is a *configuration removal*. A deployment with a `PayloadStore` offloaded
/// an oversized compensation envelope. The store was then unregistered, or failed to construct at
/// boot. On the next read `offloader` is `None`, so the inflate pass is skipped. `decode_event`
/// returns the reference verbatim, and nothing else rejects it, because it is not a codec envelope.
/// The signal-2 guard then looks for `dag_compensate` inside `{"_harvest_offload_envelope": 1,...}`
/// and finds nothing. So a run that fully rolled back reads as retryable.
#[tokio::test]
async fn a_residual_offload_reference_fails_closed_when_no_store_is_configured() {
    use autumn_harvest::WorkflowEvent;

    // The stored shape: an `ActivityScheduled.input` that is an offload
    // reference rather than the real compensation envelope.
    let mut value = serde_json::to_value(compensation_dispatch_event()).expect("ser");
    value["data"]["input"] = serde_json::json!({
        "_harvest_offload_envelope": 1,
        "store_id": "s3-main",
        "key": "blob-abc",
        "len": 4096,
        "checksum": "deadbeef",
    });
    let stored: WorkflowEvent = serde_json::from_value(value).expect("re-deser");

    let codecs = autumn_harvest::payload_codec::PayloadCodecs::default();
    let err = inflate_and_decode_events(&[stored], &codecs, None)
        .await
        .expect_err(
            "a history still carrying an offload reference must fail closed: with no store \
                 configured the compensation envelope is unreadable, and degrading to the raw \
                 reference would let an already-rolled-back run be retried",
        );
    let msg = err.to_string();
    assert!(
        msg.contains("offload") && msg.contains("s3-main"),
        "the error must name the offload reference and the store it points at, so an \
             operator can restore the right configuration; got: {msg}"
    );
}

/// The default deployment has no payload store and no offloaded payloads. It must skip the
/// surviving-reference check.
#[tokio::test]
async fn a_plain_history_still_passes_with_no_store_configured() {
    let codecs = autumn_harvest::payload_codec::PayloadCodecs::default();
    let decoded = inflate_and_decode_events(
        &[forward_dispatch_event("a"), compensation_dispatch_event()],
        &codecs,
        None,
    )
    .await
    .expect("a history with no offload reference must pass untouched");
    assert_eq!(decoded.len(), 2, "every event must survive the pass");
}

#[tokio::test]
async fn a_codec_encoded_compensation_dispatch_is_only_recognised_after_decoding() {
    use autumn_harvest::WorkflowEvent;

    let codecs = reversing_codecs();
    let plain = [forward_dispatch_event("a"), compensation_dispatch_event()];

    // The stored shape: exactly what `load_history_with_timestamps` hands a
    // run-graph reader on a codec-encrypting deployment.
    let stored: Vec<WorkflowEvent> = plain
        .iter()
        .map(|e| serde_json::from_value(codecs.encode_event(e).expect("encode")).expect("re-deser"))
        .collect();

    // Without the pass, the predicate cannot see through the envelope, so the compensator reads as
    // an ordinary forward dispatch.
    let stored_dispatched = crate::dag_retry::dispatched_activity_names(&stored);
    let WorkflowEvent::ActivityScheduled { input, .. } = &stored[1] else {
        panic!("fixture");
    };
    assert!(
        !crate::dag_retry::is_compensation_dispatch(input, &stored_dispatched),
        "fixture sanity: on the RAW stored history the envelope is opaque, which is \
             precisely why the caller must decode before applying the filter"
    );

    // After the caller's in-memory pass, the predicate sees the real envelope and excludes the
    // compensator.
    let decoded = inflate_and_decode_events(&stored, &codecs, None)
        .await
        .expect("decode must succeed with the codec registered");
    let decoded_dispatched = crate::dag_retry::dispatched_activity_names(&decoded);
    let WorkflowEvent::ActivityScheduled { input, .. } = &decoded[1] else {
        panic!("fixture");
    };
    assert!(
        crate::dag_retry::is_compensation_dispatch(input, &decoded_dispatched),
        "after decoding, the compensation envelope must be recognised so the run graph \
             excludes it from a same-named forward node"
    );

    // And the ordinary forward dispatch is untouched by the pass.
    // (`WorkflowEvent` has no `PartialEq`; compare the serialized form.)
    assert_eq!(
        serde_json::to_value(&decoded[0]).expect("ser"),
        serde_json::to_value(&plain[0]).expect("ser"),
        "the forward dispatch round-trips through the pass unchanged"
    );
}

/// Byte-reversal test codec + envelope fixtures shared by the unit tests below (the SSE frame test
/// above keeps its own local copy).
#[derive(Debug)]
struct ReverseReadPathCodec;

impl autumn_harvest::payload_codec::PayloadCodec for ReverseReadPathCodec {
    fn codec_id(&self) -> &'static str {
        "reverse"
    }
    fn encode(&self, raw: &[u8]) -> Result<Vec<u8>, autumn_harvest::payload_codec::CodecError> {
        let mut v = raw.to_vec();
        v.reverse();
        Ok(v)
    }
    fn decode(&self, encoded: &[u8]) -> Result<Vec<u8>, autumn_harvest::payload_codec::CodecError> {
        let mut v = encoded.to_vec();
        v.reverse();
        Ok(v)
    }
}

// ── Decode exactly what is surfaced ──────────────
//
// The per-row activity facts carry `last_error` RAW so a LOSING row's
// encrypted error is never decrypted and never written to the
// `payload.decode_read` audit row. Only the winning verdict's error is
// decoded, and only when a decoder is active.

/// Wrap `plaintext` the way a codec-encrypting deployment stores an
/// encoded TEXT error: the serialized form of a codec envelope around a
/// JSON string. Built through the public `encode_event` seam (encoding a
/// string-valued payload field) so the fixture can never drift from the
/// engine's real envelope shape.
fn encoded_error_envelope(plaintext: &str) -> String {
    let codecs = reversing_codecs();
    let event = autumn_harvest::WorkflowEvent::WorkflowCompleted {
        output: serde_json::Value::String(plaintext.to_string()),
    };
    let event_data = codecs.encode_event(&event).expect("encode event");
    let envelope = &event_data["data"]["output"];
    assert_eq!(
        envelope["_harvest_codec_envelope"], 1,
        "fixture sanity: the encoded field must carry a codec envelope"
    );
    serde_json::to_string(envelope).expect("serialize envelope")
}

/// Build a live `WorkerRow` for the eligibility tests below.
fn eligibility_worker(
    worker_id: &str,
    queues: &[&str],
    build_id: &str,
    labels: serde_json::Value,
) -> WorkerRow {
    eligibility_worker_with_status(worker_id, queues, build_id, labels, "Active")
}

/// The same, with an explicit fleet status so the drain case is testable.
fn eligibility_worker_with_status(
    worker_id: &str,
    queues: &[&str],
    build_id: &str,
    labels: serde_json::Value,
    status: &str,
) -> WorkerRow {
    use autumn_harvest::models::HarvestWorker;
    use autumn_harvest::workers::WorkerHealth;

    let now = jiff::Timestamp::now();
    WorkerRow {
        worker: HarvestWorker {
            worker_id: worker_id.to_string(),
            started_at: now,
            last_heartbeat_at: now,
            queues: serde_json::json!(queues),
            shard_assignments: serde_json::json!([0]),
            max_concurrency: 10,
            in_flight_count: 0,
            host: "localhost".to_string(),
            version: None,
            status: status.to_string(),
            drain_deadline_at: None,
            build_id: build_id.to_string(),
            deployment_name: None,
            labels,
            max_concurrent_sessions: 0,
            in_use_sessions: 0,
        },
        health: WorkerHealth::Healthy,
        active_task_ids: vec![],
    }
}

/// The common case: a queue name and no other claim requirement.
fn claim_reqs(queue: &str) -> TaskClaimRequirements<'_> {
    TaskClaimRequirements {
        queue_name: queue,
        ..TaskClaimRequirements::default()
    }
}

#[test]
fn eligibility_requires_the_task_build_not_just_the_queue() {
    use autumn_harvest::build_routing::BuildCompatibilitySet;

    let compat = BuildCompatibilitySet::default();
    let workers = vec![eligibility_worker(
        "w-old",
        &["default"],
        "build-1",
        serde_json::json!({}),
    )];

    // No build requirement -> the queue poller is enough.
    assert!(task_has_eligible_worker(
        &workers,
        0,
        claim_reqs("default"),
        &compat,
        ""
    ));
    // Same build -> eligible.
    assert!(task_has_eligible_worker(
        &workers,
        0,
        TaskClaimRequirements {
            required_build_id: Some("build-1"),
            ..claim_reqs("default")
        },
        &compat,
        ""
    ));
    // A build the only queue poller does NOT run and is not declared
    // compatible with: the task is unclaimable even though the queue is
    // covered.
    assert!(!task_has_eligible_worker(
        &workers,
        0,
        TaskClaimRequirements {
            required_build_id: Some("build-2"),
            ..claim_reqs("default")
        },
        &compat,
        ""
    ));
}

#[test]
fn eligibility_honours_declared_build_compatibility() {
    use autumn_harvest::build_routing::BuildCompatibilitySet;

    // `build-2` is declared able to process work assigned `build-1`.
    let mut compat = BuildCompatibilitySet::new();
    compat.add_declaration("build-2", "build-1");
    let workers = vec![eligibility_worker(
        "w-new",
        &["default"],
        "build-2",
        serde_json::json!({}),
    )];

    assert!(task_has_eligible_worker(
        &workers,
        0,
        TaskClaimRequirements {
            required_build_id: Some("build-1"),
            ..claim_reqs("default")
        },
        &compat,
        ""
    ));
    // An empty-build worker cannot claim a pinned task.
    let legacy = vec![eligibility_worker(
        "w-legacy",
        &["default"],
        "",
        serde_json::json!({}),
    )];
    assert!(!task_has_eligible_worker(
        &legacy,
        0,
        TaskClaimRequirements {
            required_build_id: Some("build-9"),
            ..claim_reqs("default")
        },
        &compat,
        ""
    ));
}

#[test]
fn eligibility_requires_the_task_capabilities() {
    use autumn_harvest::build_routing::BuildCompatibilitySet;

    let compat = BuildCompatibilitySet::default();
    let gpu_req = serde_json::json!([{"Exact": {"key": "gpu", "value": "true"}}]);
    let cpu_only = vec![eligibility_worker(
        "w-cpu",
        &["default"],
        "",
        serde_json::json!({"gpu": "false"}),
    )];
    let gpu = vec![eligibility_worker(
        "w-gpu",
        &["default"],
        "",
        serde_json::json!({"gpu": "true"}),
    )];

    assert!(!task_has_eligible_worker(
        &cpu_only,
        0,
        TaskClaimRequirements {
            required_capabilities: Some(&gpu_req),
            ..claim_reqs("default")
        },
        &compat,
        ""
    ));
    assert!(task_has_eligible_worker(
        &gpu,
        0,
        TaskClaimRequirements {
            required_capabilities: Some(&gpu_req),
            ..claim_reqs("default")
        },
        &compat,
        ""
    ));
}

#[test]
fn eligibility_checks_every_dimension_against_the_same_worker() {
    use autumn_harvest::build_routing::BuildCompatibilitySet;

    let compat = BuildCompatibilitySet::default();
    let gpu_req = serde_json::json!([{"Exact": {"key": "gpu", "value": "true"}}]);
    // One worker satisfies the build, a DIFFERENT one satisfies the label.
    // Neither can claim the task, so the split fleet is not coverage.
    let split = vec![
        eligibility_worker("w-build", &["default"], "build-2", serde_json::json!({})),
        eligibility_worker(
            "w-gpu",
            &["default"],
            "build-1",
            serde_json::json!({"gpu": "true"}),
        ),
    ];
    assert!(!task_has_eligible_worker(
        &split,
        0,
        TaskClaimRequirements {
            required_build_id: Some("build-2"),
            required_capabilities: Some(&gpu_req),
            ..claim_reqs("default")
        },
        &compat,
        ""
    ));

    // The same worker satisfying both IS coverage.
    let both = vec![eligibility_worker(
        "w-both",
        &["default"],
        "build-2",
        serde_json::json!({"gpu": "true"}),
    )];
    assert!(task_has_eligible_worker(
        &both,
        0,
        TaskClaimRequirements {
            required_build_id: Some("build-2"),
            required_capabilities: Some(&gpu_req),
            ..claim_reqs("default")
        },
        &compat,
        ""
    ));
}

#[test]
fn eligibility_falls_back_to_other_dimensions_on_unparseable_capabilities() {
    use autumn_harvest::build_routing::BuildCompatibilitySet;

    let compat = BuildCompatibilitySet::default();
    let garbage = serde_json::json!({"not": "a requirement list"});
    let workers = vec![eligibility_worker(
        "w",
        &["default"],
        "",
        serde_json::json!({}),
    )];

    // Never fabricate a stall from a value this endpoint cannot read: the
    // capability dimension is skipped, the others still apply.
    assert!(task_has_eligible_worker(
        &workers,
        0,
        TaskClaimRequirements {
            required_capabilities: Some(&garbage),
            ..claim_reqs("default")
        },
        &compat,
        ""
    ));
    assert!(!task_has_eligible_worker(
        &workers,
        0,
        TaskClaimRequirements {
            required_capabilities: Some(&garbage),
            ..claim_reqs("other-queue")
        },
        &compat,
        ""
    ));
}

#[test]
fn eligibility_session_member_requires_its_pinned_host() {
    use autumn_harvest::build_routing::BuildCompatibilitySet;

    let compat = BuildCompatibilitySet::default();
    // A peer covers the queue, but the session's pinned host is gone.
    let peer_only = vec![eligibility_worker(
        "w-peer",
        &["gpu"],
        "",
        serde_json::json!({}),
    )];
    assert!(
        !task_has_eligible_worker(
            &peer_only,
            0,
            TaskClaimRequirements {
                is_session_member: true,
                sticky_worker_id: Some("w-host"),
                ..claim_reqs("gpu")
            },
            &compat,
            ""
        ),
        "a session member is claimable ONLY by its pinned host; a peer that \
             covers the queue can never claim it, so this is a genuine stall"
    );

    // The pinned host itself is live -> claimable.
    let with_host = vec![
        eligibility_worker("w-peer", &["gpu"], "", serde_json::json!({})),
        eligibility_worker("w-host", &["gpu"], "", serde_json::json!({})),
    ];
    assert!(task_has_eligible_worker(
        &with_host,
        0,
        TaskClaimRequirements {
            is_session_member: true,
            sticky_worker_id: Some("w-host"),
            ..claim_reqs("gpu")
        },
        &compat,
        ""
    ));
}

#[test]
fn eligibility_session_member_without_a_recorded_host_is_unclaimable() {
    use autumn_harvest::build_routing::BuildCompatibilitySet;

    let compat = BuildCompatibilitySet::default();
    let workers = vec![eligibility_worker("w", &["gpu"], "", serde_json::json!({}))];

    // `sticky_worker_id = $1` can never hold against a NULL column.
    assert!(!task_has_eligible_worker(
        &workers,
        0,
        TaskClaimRequirements {
            is_session_member: true,
            sticky_worker_id: None,
            ..claim_reqs("gpu")
        },
        &compat,
        ""
    ));
}

#[test]
fn eligibility_session_pin_still_applies_build_and_capabilities() {
    use autumn_harvest::build_routing::BuildCompatibilitySet;

    let compat = BuildCompatibilitySet::default();
    // The pinned host is live and polls the queue but runs the wrong build.
    // No OTHER worker may stand in for it, so the task is unclaimable.
    let workers = vec![
        eligibility_worker("w-host", &["gpu"], "build-1", serde_json::json!({})),
        eligibility_worker("w-peer", &["gpu"], "build-2", serde_json::json!({})),
    ];
    assert!(!task_has_eligible_worker(
        &workers,
        0,
        TaskClaimRequirements {
            required_build_id: Some("build-2"),
            is_session_member: true,
            sticky_worker_id: Some("w-host"),
            ..claim_reqs("gpu")
        },
        &compat,
        ""
    ));
}

#[test]
fn eligibility_ignores_an_ordinary_sticky_lease() {
    use autumn_harvest::build_routing::BuildCompatibilitySet;

    let compat = BuildCompatibilitySet::default();
    // Sticky owner recorded but NOT a session member. The lease self-heals
    // at `sticky_until`, so any eligible poller counts and this is not a
    // stall (see the doc comment of `task_has_eligible_worker`).
    let peer_only = vec![eligibility_worker(
        "w-peer",
        &["default"],
        "",
        serde_json::json!({}),
    )];
    assert!(task_has_eligible_worker(
        &peer_only,
        0,
        TaskClaimRequirements {
            sticky_worker_id: Some("w-gone"),
            ..claim_reqs("default")
        },
        &compat,
        ""
    ));
}

#[test]
fn eligibility_excludes_draining_workers() {
    use autumn_harvest::build_routing::BuildCompatibilitySet;

    let compat = BuildCompatibilitySet::default();
    // `Worker::run` leaves its poll loop BEFORE it moves to `Draining`. So a
    // draining worker claims no new task for the whole drain window, though
    // queue coverage still counts it.
    let draining = vec![eligibility_worker_with_status(
        "w-draining",
        &["default"],
        "",
        serde_json::json!({}),
        "Draining",
    )];
    assert!(!task_has_eligible_worker(
        &draining,
        0,
        claim_reqs("default"),
        &compat,
        ""
    ));

    // The same worker while still `Active` IS coverage.
    let active = vec![eligibility_worker(
        "w-active",
        &["default"],
        "",
        serde_json::json!({}),
    )];
    assert!(task_has_eligible_worker(
        &active,
        0,
        claim_reqs("default"),
        &compat,
        ""
    ));
}

#[test]
fn only_the_surfaced_activity_error_is_decoded() {
    use autumn_harvest::stall_diagnosis::BlockedOn;

    let codecs = reversing_codecs();
    let encoded = encoded_error_envelope("card declined");

    // The winning verdict's error IS decoded, and the outcome is non-empty
    // so the caller's `payload.decode_read` audit row is written.
    let mut winner = BlockedOn::ActivityRetrying {
        activity_name: Some("charge_card".to_string()),
        attempt: 3,
        last_error: Some(encoded),
        next_attempt_at: None,
    };
    let outcome = decode_surfaced_activity_error(&mut winner, Some(&codecs));
    assert!(outcome.touched(), "a surfaced error must be audited");
    let BlockedOn::ActivityRetrying {
        last_error: Some(decoded),
        ..
    } = &winner
    else {
        panic!("verdict shape changed: {winner:?}");
    };
    assert_eq!(decoded, "card declined");
    assert!(
        !decoded.contains("_harvest_codec_envelope"),
        "the surfaced error must not leak the envelope: {decoded}"
    );
}

#[test]
fn a_losing_rows_error_is_never_decoded_or_audited() {
    use autumn_harvest::stall_diagnosis::BlockedOn;

    let codecs = reversing_codecs();
    // The fan-out case: a retrying row loses precedence to a paused-queue row, so its error never
    // reaches the caller.
    let mut winner = BlockedOn::ActivityQueuePaused {
        queue: "payments".to_string(),
        activity_name: Some("charge_card".to_string()),
    };
    let outcome = decode_surfaced_activity_error(&mut winner, Some(&codecs));
    assert!(
        !outcome.touched(),
        "an unsurfaced error must not write a decode audit row"
    );
}

#[test]
fn decode_is_a_noop_without_an_active_decoder() {
    use autumn_harvest::stall_diagnosis::BlockedOn;

    let encoded = encoded_error_envelope("card declined");
    let mut winner = BlockedOn::ActivityRetrying {
        activity_name: None,
        attempt: 1,
        last_error: Some(encoded.clone()),
        next_attempt_at: None,
    };
    let outcome = decode_surfaced_activity_error(&mut winner, None);
    assert!(!outcome.touched());
    let BlockedOn::ActivityRetrying {
        last_error: Some(unchanged),
        ..
    } = &winner
    else {
        panic!("verdict shape changed: {winner:?}");
    };
    assert_eq!(
        unchanged, &encoded,
        "with no decoder the stored bytes must be returned verbatim"
    );
}

#[test]
fn a_retrying_verdict_without_an_error_is_a_noop() {
    use autumn_harvest::stall_diagnosis::BlockedOn;

    let codecs = reversing_codecs();
    let mut winner = BlockedOn::ActivityRetrying {
        activity_name: None,
        attempt: 1,
        last_error: None,
        next_attempt_at: None,
    };
    let outcome = decode_surfaced_activity_error(&mut winner, Some(&codecs));
    assert!(!outcome.touched());
}

fn read_path_test_codecs() -> PayloadCodecs {
    let mut codecs = PayloadCodecs::default();
    codecs.set_default(Arc::new(ReverseReadPathCodec));
    codecs
}

/// Builds a well-formed `reverse` codec envelope for `plain` by
/// round-tripping through the public `encode_event` (no base64 dep needed
/// in this crate).
fn read_path_envelope(plain: &serde_json::Value) -> serde_json::Value {
    let event = autumn_harvest::WorkflowEvent::WorkflowCompleted {
        output: plain.clone(),
    };
    let encoded = read_path_test_codecs()
        .encode_event(&event)
        .expect("encode event");
    let envelope = encoded["data"]["output"].clone();
    assert_eq!(
        envelope["_harvest_codec_envelope"], 1,
        "fixture sanity: read_path_envelope must produce a codec envelope"
    );
    envelope
}

fn stub_workflow_execution() -> WorkflowExecution {
    WorkflowExecution {
        migrated_to_shard: None,
        migrated_at: None,
        quota_key: None,
        id: uuid::Uuid::new_v4(),
        workflow_name: "decode-wf".to_string(),
        workflow_id: "wf-1".to_string(),
        run_id: uuid::Uuid::new_v4(),
        shard_id: 0,
        state: "RUNNING".to_string(),
        input: serde_json::json!(null),
        output: None,
        error: None,
        parent_id: None,
        sticky_worker_id: None,
        queue_name: "default".to_string(),
        started_at: jiff::Timestamp::now(),
        completed_at: None,
        execution_timeout: None,
        deadline_at: None,
        chain_execution_timeout: None,
        chain_deadline_at: None,
        memo: None,
        search_attrs: None,
        created_at: jiff::Timestamp::now(),
        assigned_build_id: None,
        parent_close_policy: None,
        owner: None,
        runbook_url: None,
        severity: None,
        paused_at: None,
        pause_reason: None,
        pause_actor: None,
        current_details: None,
        context_headers: None,
        sla: None,
        sla_deadline_at: None,
        sla_breached: false,
        sla_breached_at: None,
        schedule_id: None,
        scheduled_for: None,
        workflow_attempt: 1,
        workflow_retry_policy: None,
        retry_of_exec_id: None,
        origin: None,
        nd_blocked_at: None,
        nd_block_reason: None,
        nd_block_count: 0,
        completion_callbacks: None,
        continued_from_exec_id: None,
        first_exec_id: None,
        legal_hold_set_at: None,
        legal_hold_until: None,
        legal_hold_reason: None,
        legal_hold_actor: None,
        start_source: None,
        start_source_ref: None,
        started_by: None,
        history_bloat_warned_at: None,
        triage_note: None,
        migrated_run_terminal_at: None,
        rebalance: autumn_harvest::models::RebalanceMarkers::default(),
        tenant: None,
    }
}

#[test]
fn decode_workflow_execution_fields_decodes_all_payload_fields() {
    // The hand-maintained field census of the describe surface: `input`,
    // `output`, `memo`, `search_attrs` (JSONB) and `error` (TEXT). A
    // field silently dropped from decode_workflow_execution_fields would
    // fail the corresponding assertion here.
    let codecs = read_path_test_codecs();
    let mut execution = stub_workflow_execution();
    execution.input = read_path_envelope(&serde_json::json!({"user": "pii-input"}));
    execution.output = Some(read_path_envelope(
        &serde_json::json!({"receipt": "pii-output"}),
    ));
    execution.memo = Some(read_path_envelope(&serde_json::json!({"note": "pii-memo"})));
    execution.search_attrs = Some(read_path_envelope(
        &serde_json::json!({"tenant": "pii-attrs"}),
    ));
    execution.error = Some(
        serde_json::to_string(&read_path_envelope(&serde_json::json!("pii-error")))
            .expect("serialize envelope"),
    );

    let outcome = decode_workflow_execution_fields(&mut execution, &codecs);

    assert_eq!(execution.input, serde_json::json!({"user": "pii-input"}));
    assert_eq!(
        execution.output,
        Some(serde_json::json!({"receipt": "pii-output"}))
    );
    assert_eq!(
        execution.memo,
        Some(serde_json::json!({"note": "pii-memo"}))
    );
    assert_eq!(
        execution.search_attrs,
        Some(serde_json::json!({"tenant": "pii-attrs"}))
    );
    assert_eq!(execution.error.as_deref(), Some("pii-error"));
    assert_eq!(
        outcome,
        LossyDecodeOutcome {
            decoded: 5,
            failed: 0
        }
    );
}

#[test]
fn decode_workflow_execution_fields_counts_failures_per_field() {
    let codecs = read_path_test_codecs();
    let mut execution = stub_workflow_execution();
    execution.input = read_path_envelope(&serde_json::json!({"ok": true}));
    execution.output = Some(serde_json::json!({
        "_harvest_codec_envelope": 1,
        "codec_id": "kms-rotated-away",
        "data": "e30=",
    }));

    let outcome = decode_workflow_execution_fields(&mut execution, &codecs);

    assert_eq!(execution.input, serde_json::json!({"ok": true}));
    let output = execution.output.expect("output present");
    assert!(
        output
            .get(autumn_harvest::payload_codec::UNDECODABLE_MARKER_KEY)
            .is_some(),
        "an undecodable field degrades to the typed marker: {output}"
    );
    assert_eq!(
        outcome,
        LossyDecodeOutcome {
            decoded: 1,
            failed: 1
        }
    );
}

#[test]
fn pending_activity_input_field_is_omitted_when_none() {
    // The flag-off shape of /stack hangs on this serde contract. `input: None` (flag off or
    // non-admin) must not emit the key.
    let off = pending_with_checkpoint(None);
    assert!(off.input.is_none(), "fixture sanity: input starts None");
    let off_json = serde_json::to_string(&off).expect("serialize");
    assert!(
        !off_json.contains("\"input\""),
        "flag-off PendingActivity JSON must omit the input key entirely: {off_json}"
    );
    // The input-budget companion fields share the same contract: absent (None) with decoding off.
    for key in ["input_truncated", "input_omitted_for_budget", "input_bytes"] {
        assert!(
            !off_json.contains(key),
            "flag-off PendingActivity JSON must omit `{key}`: {off_json}"
        );
    }

    let on = PendingActivity {
        input: Some(serde_json::json!({"card": "4242"})),
        input_truncated: Some(false),
        input_omitted_for_budget: Some(false),
        input_bytes: Some(16),
        ..off
    };
    let on_json = serde_json::to_string(&on).expect("serialize");
    assert!(
        on_json.contains("\"input\":{\"card\":\"4242\"}"),
        "decode-active PendingActivity JSON must carry the input: {on_json}"
    );
    assert!(
        on_json.contains("\"input_truncated\":false")
            && on_json.contains("\"input_omitted_for_budget\":false")
            && on_json.contains("\"input_bytes\":16"),
        "decode-active PendingActivity JSON must carry the input-budget \
             companion fields: {on_json}"
    );
}

// ── Last_failure on PendingActivity / PendingLocalActivity ──────────

#[test]
fn latest_failures_by_activity_keeps_latest_per_activity() {
    use autumn_harvest::types::ActivityExecId;
    let act_a = ActivityExecId::new();
    let act_b = ActivityExecId::new();
    let t0 = jiff::Timestamp::now();
    let t1 = t0 + jiff::SignedDuration::from_secs(5);
    let t2 = t0 + jiff::SignedDuration::from_secs(9);

    // Only `LocalActivityFailed` events feed the map. Regular activity
    // failures come from the task-row `error` column at the join site,
    // because a retryable regular failure appends no event.
    let events = vec![
        (
            10_i64,
            WorkflowEvent::LocalActivityFailed {
                activity_id: act_a,
                error: "attempt 2 failed".to_string(),
                attempt: 2,
            },
            t0,
        ),
        (
            20_i64,
            WorkflowEvent::LocalActivityFailed {
                activity_id: act_a,
                error: "attempt 3 failed".to_string(),
                attempt: 3,
            },
            t1,
        ),
        (
            30_i64,
            WorkflowEvent::LocalActivityFailed {
                activity_id: act_b,
                error: "local boom".to_string(),
                attempt: 1,
            },
            t2,
        ),
    ];

    let map = latest_failures_by_activity(&events);
    assert_eq!(map.len(), 2, "one entry per distinct activity_id");

    // the LATEST recorded failure (highest event_id) wins for act_a.
    let a = map.get(&act_a.as_uuid()).expect("act_a present");
    assert_eq!(a.attempt, 3);
    assert_eq!(a.error, "attempt 3 failed");
    // LocalActivityFailed defaults: error_type="Error", non_retryable=false,
    // details=None (the event carries none of those fields); failed_at is
    // the event timestamp.
    assert_eq!(a.error_type, "Error");
    assert!(!a.non_retryable);
    assert_eq!(a.failed_at, Some(t1));
    assert!(a.details.is_none());

    let b = map.get(&act_b.as_uuid()).expect("act_b present");
    assert_eq!(b.attempt, 1);
    assert_eq!(b.error, "local boom");
    assert_eq!(b.error_type, "Error");
    assert!(!b.non_retryable);
    assert_eq!(b.failed_at, Some(t2));
    assert!(b.details.is_none());
}

#[test]
fn latest_failures_by_activity_ignores_out_of_order_lower_event_ids() {
    use autumn_harvest::types::ActivityExecId;
    let act = ActivityExecId::new();
    let t0 = jiff::Timestamp::now();
    // Deliberately present the higher event_id first, then a lower one, to
    // prove the map keys off the highest event_id, not iteration order.
    let events = vec![
        (
            99_i64,
            WorkflowEvent::LocalActivityFailed {
                activity_id: act,
                error: "latest".to_string(),
                attempt: 4,
            },
            t0,
        ),
        (
            5_i64,
            WorkflowEvent::LocalActivityFailed {
                activity_id: act,
                error: "stale".to_string(),
                attempt: 1,
            },
            t0,
        ),
    ];
    let map = latest_failures_by_activity(&events);
    assert_eq!(map.get(&act.as_uuid()).unwrap().attempt, 4);
    assert_eq!(map.get(&act.as_uuid()).unwrap().error, "latest");
}

#[test]
fn latest_failures_by_activity_ignores_non_local_failed_events() {
    use autumn_harvest::types::ActivityExecId;
    let act = ActivityExecId::new();
    let t0 = jiff::Timestamp::now();
    // A regular ActivityFailed event must NOT feed the local map. The
    // regular path reads the task row, because a retryable regular failure
    // appends no event. An event-sourced map would miss that failure.
    let events = vec![(
        10_i64,
        WorkflowEvent::ActivityFailed {
            activity_id: act,
            error: "terminal regular failure".to_string(),
            attempt: 3,
            error_type: "DownstreamError".to_string(),
            non_retryable: true,
            details: Some(serde_json::json!({"status": 503})),
        },
        t0,
    )];
    let map = latest_failures_by_activity(&events);
    assert!(
        map.is_empty(),
        "ActivityFailed events must not contribute to the local failure map"
    );
}

#[test]
fn pending_activity_last_failure_field_is_omitted_when_none() {
    // A never-failed pending activity omits `last_failure` entirely, so the healthy-run response
    // has no such key.
    let off = pending_with_checkpoint(None);
    assert!(off.last_failure.is_none(), "fixture sanity");
    let off_json = serde_json::to_string(&off).expect("serialize");
    assert!(
        !off_json.contains("last_failure"),
        "flag-off PendingActivity JSON must omit the last_failure key: {off_json}"
    );

    // Regular (task-row) path shape: failed_at=None and details=None, so BOTH are omitted; the
    // remaining keys are present.
    let on = PendingActivity {
        last_failure: Some(LastFailure {
            error_type: "Error".to_string(),
            error: "connection refused".to_string(),
            attempt: 3,
            non_retryable: false,
            failed_at: None,
            details: None,
        }),
        ..off
    };
    let on_json = serde_json::to_string(&on).expect("serialize");
    assert!(
        on_json.contains("\"last_failure\""),
        "populated PendingActivity JSON must carry last_failure: {on_json}"
    );
    for key in ["error_type", "\"error\"", "attempt", "non_retryable"] {
        assert!(
            on_json.contains(key),
            "last_failure must carry `{key}`: {on_json}"
        );
    }
    // failed_at=None (the regular task-row path) omits the key, mirroring
    // the details omission below.
    assert!(
        !on_json.contains("failed_at"),
        "last_failure with failed_at=None must omit the failed_at key: {on_json}"
    );
    // Quote-anchor the key so this does not spuriously match the unrelated
    // `heartbeat_details` field on PendingActivity. The assertion is that
    // the `last_failure` object itself carries no `"details"` key.
    assert!(
        !on_json.contains("\"details\""),
        "last_failure with details=None must omit the details key: {on_json}"
    );

    // Event-sourced (local) path shape: failed_at=Some is present.
    let on_failed_at = PendingActivity {
        last_failure: Some(LastFailure {
            error_type: "Error".to_string(),
            error: "local boom".to_string(),
            attempt: 2,
            non_retryable: false,
            failed_at: Some(jiff::Timestamp::now()),
            details: None,
        }),
        ..pending_with_checkpoint(None)
    };
    let failed_at_json = serde_json::to_string(&on_failed_at).expect("serialize");
    assert!(
        failed_at_json.contains("failed_at"),
        "last_failure with failed_at=Some must carry the failed_at key: {failed_at_json}"
    );

    // With details=Some, the details key is present.
    let on_details = PendingActivity {
        last_failure: Some(LastFailure {
            error_type: "DownstreamError".to_string(),
            error: "503".to_string(),
            attempt: 2,
            non_retryable: true,
            failed_at: Some(jiff::Timestamp::now()),
            details: Some(serde_json::json!({"status": 503})),
        }),
        ..pending_with_checkpoint(None)
    };
    let details_json = serde_json::to_string(&on_details).expect("serialize");
    assert!(
        details_json.contains("\"details\":{\"status\":503}"),
        "last_failure with details=Some must carry the details value: {details_json}"
    );
}

#[test]
fn pending_local_activity_last_failure_field_is_omitted_when_none() {
    let base = PendingLocalActivity {
        activity_exec_id: "la".to_string(),
        activity_name: "checksum".to_string(),
        scheduled_at: jiff::Timestamp::now(),
        attempt: 1,
        max_attempts: 3,
        task_status: "PENDING".to_string(),
        last_heartbeat_at: None,
        next_retry_at: None,
        start_to_close_deadline: None,
        heartbeat_deadline: None,
        last_failure: None,
    };
    let off_json = serde_json::to_string(&base).expect("serialize");
    assert!(
        !off_json.contains("last_failure"),
        "flag-off PendingLocalActivity JSON must omit last_failure: {off_json}"
    );

    let on = PendingLocalActivity {
        attempt: 2,
        last_failure: Some(LastFailure {
            error_type: "Error".to_string(),
            error: "local boom".to_string(),
            attempt: 2,
            non_retryable: false,
            failed_at: Some(jiff::Timestamp::now()),
            details: None,
        }),
        ..base
    };
    let on_json = serde_json::to_string(&on).expect("serialize");
    assert!(
        on_json.contains("\"last_failure\"") && on_json.contains("local boom"),
        "populated PendingLocalActivity JSON must carry last_failure: {on_json}"
    );
    // Event-sourced local path carries failed_at.
    assert!(
        on_json.contains("failed_at"),
        "local last_failure must carry failed_at: {on_json}"
    );
}

#[tokio::test]
async fn respond_with_workflow_result_decodes_output_and_error_fields() {
    use autumn_harvest::WorkflowResultState;

    let codecs = read_path_test_codecs();
    // No storage pool installed: audit_decoded_read early-returns, so the
    // decode legs are testable without a database.
    let api_state = HarvestApiState::new();
    let headers = axum::http::HeaderMap::new();
    let exec_id = ExecutionId::new();

    let completed = WorkflowResult {
        state: WorkflowResultState::Completed,
        output: Some(read_path_envelope(&serde_json::json!({"answer": 42}))),
        error: None,
        completed_at: Some(jiff::Timestamp::now()),
    };

    // Active decoder: the JSONB output is decoded on the response copy.
    let response = respond_with_workflow_result(
        &api_state,
        &headers,
        exec_id,
        completed.clone(),
        Some(&codecs),
    )
    .await;
    assert_eq!(response.status(), StatusCode::OK);
    let body = axum::body::to_bytes(response.into_body(), usize::MAX)
        .await
        .expect("read body");
    let json_body: serde_json::Value = serde_json::from_slice(&body).expect("body is JSON");
    assert_eq!(json_body["output"], serde_json::json!({"answer": 42}));
    assert!(
        !String::from_utf8_lossy(&body).contains("_harvest_codec_envelope"),
        "decoded result must not leak the envelope"
    );

    // None decoder: passthrough — the stored envelope survives verbatim.
    let response =
        respond_with_workflow_result(&api_state, &headers, exec_id, completed, None).await;
    assert_eq!(response.status(), StatusCode::OK);
    let body = axum::body::to_bytes(response.into_body(), usize::MAX)
        .await
        .expect("read body");
    assert!(
        String::from_utf8_lossy(&body).contains("_harvest_codec_envelope"),
        "with no decoder the stored ciphertext must pass through"
    );

    // TEXT error leg: a stringified envelope decodes to the plain string.
    let failed = WorkflowResult {
        state: WorkflowResultState::Failed,
        output: None,
        error: Some(
            serde_json::to_string(&read_path_envelope(&serde_json::json!("boom")))
                .expect("serialize envelope"),
        ),
        completed_at: Some(jiff::Timestamp::now()),
    };
    let response =
        respond_with_workflow_result(&api_state, &headers, exec_id, failed, Some(&codecs)).await;
    assert_eq!(response.status(), StatusCode::OK);
    let body = axum::body::to_bytes(response.into_body(), usize::MAX)
        .await
        .expect("read body");
    let json_body: serde_json::Value = serde_json::from_slice(&body).expect("body is JSON");
    assert_eq!(
        json_body["error"], "boom",
        "TEXT error must decode via decode_error_string_lossy: {json_body}"
    );
}

/// The optional `condition` field of the registration request. It rides the request as raw JSON, so
/// a bad condition never trips the axum Json extractor into a 422 plain-text rejection. The handler
/// decodes it with `decode_trigger_condition`. That gives a 400 for unknown operators, over-cap
/// trees and malformed paths alike. A body without the field still deserializes (`None`).
#[test]
fn create_completion_trigger_request_condition_serde() {
    // A body with no condition key gives `None`, which decodes to no guard.
    let legacy: CreateCompletionTriggerRequest = serde_json::from_value(serde_json::json!({
        "source_workflow_name": "a",
        "target_workflow_name": "b",
    }))
    .unwrap();
    assert!(legacy.condition.is_none());
    assert!(
        decode_trigger_condition(legacy.condition)
            .unwrap()
            .is_none()
    );

    // Well-formed condition decodes through the handler helper.
    let ok: CreateCompletionTriggerRequest = serde_json::from_value(serde_json::json!({
        "source_workflow_name": "a",
        "target_workflow_name": "b",
        "condition": {
            "type": "GreaterThan",
            "data": {"path": "amount", "value": 1000}
        },
    }))
    .unwrap();
    let decoded = decode_trigger_condition(ok.condition).unwrap();
    assert!(matches!(
        decoded,
        Some(TriggerCondition::GreaterThan { ref path, .. }) if path == "amount"
    ));

    // Unknown operator: the REQUEST still deserializes, and the handler
    // decode rejects it (400, never silently dropped). The raw-JSON field
    // keeps the Json extractor out of the decision. A typed field here would
    // surface as the axum 422 with a plain-text body.
    let bad: CreateCompletionTriggerRequest = serde_json::from_value(serde_json::json!({
        "source_workflow_name": "a",
        "target_workflow_name": "b",
        "condition": {"type": "Regex", "data": {"path": "a", "value": ".*"}},
    }))
    .unwrap();
    let err = decode_trigger_condition(bad.condition).unwrap_err();
    assert!(err.contains("unknown variant `Regex`"), "{err}");

    // Over-cap conditions deserialize fine but fail the helper's
    // validate() leg. (The end-to-end 400 for an over-cap body is proven
    // by `completion_triggers_integration.rs::test_condition_registration_rejects_invalid_with_400`.)
    let mut over_deep = serde_json::json!({"type": "Exists", "data": {"path": "a"}});
    for _ in 0..autumn_harvest::MAX_CONDITION_DEPTH {
        over_deep = serde_json::json!({"type": "All", "data": [over_deep]});
    }
    assert!(decode_trigger_condition(Some(over_deep)).is_err());

    // Malformed dotted path → rejected by the same helper.
    let malformed = serde_json::json!({"type": "Exists", "data": {"path": "a..b"}});
    assert!(decode_trigger_condition(Some(malformed)).is_err());
}

#[test]
fn format_prometheus_metrics_formats_correctly() {
    let signals = vec![
        autumn_harvest::queue::QueueScalingSignal {
            queue: "default".to_string(),
            backlog: 10,
            in_flight: 5,
            scheduled: 2,
            active_workers: 3,
        },
        autumn_harvest::queue::QueueScalingSignal {
            queue: "emails_\"escaped\"_\\test".to_string(),
            backlog: 100,
            in_flight: 20,
            scheduled: 50,
            active_workers: 10,
        },
    ];

    let out = format_prometheus_metrics(&signals);

    assert!(out.contains("# HELP harvest_queue_backlog Count of pending tasks ready for execution (scheduled_at <= NOW)"));
    assert!(out.contains("# TYPE harvest_queue_backlog gauge"));
    assert!(out.contains("harvest_queue_backlog{queue=\"default\"} 10"));
    assert!(out.contains("harvest_queue_backlog{queue=\"emails_\\\"escaped\\\"_\\\\test\"} 100"));

    assert!(out.contains("# HELP harvest_queue_in_flight Count of currently executing tasks"));
    assert!(out.contains("# TYPE harvest_queue_in_flight gauge"));
    assert!(out.contains("harvest_queue_in_flight{queue=\"default\"} 5"));
    assert!(out.contains("harvest_queue_in_flight{queue=\"emails_\\\"escaped\\\"_\\\\test\"} 20"));

    assert!(out.contains(
        "# HELP harvest_queue_scheduled Count of future-scheduled tasks (scheduled_at > NOW)"
    ));
    assert!(out.contains("# TYPE harvest_queue_scheduled gauge"));
    assert!(out.contains("harvest_queue_scheduled{queue=\"default\"} 2"));
    assert!(out.contains("harvest_queue_scheduled{queue=\"emails_\\\"escaped\\\"_\\\\test\"} 50"));

    assert!(out.contains("# HELP harvest_queue_active_workers Count of healthy, non-draining worker processes polling this queue"));
    assert!(out.contains("# TYPE harvest_queue_active_workers gauge"));
    assert!(out.contains("harvest_queue_active_workers{queue=\"default\"} 3"));
    assert!(
        out.contains("harvest_queue_active_workers{queue=\"emails_\\\"escaped\\\"_\\\\test\"} 10")
    );
}

// ── Cross-shard fan-out pool resolution + merge during shard degradation
// ──────────────────────────────────────────────────────

/// A `WorkflowExecution` stub with a deterministic id + `created_at`.
fn exec_at(id_byte: u8, created_at: jiff::Timestamp) -> WorkflowExecution {
    let mut e = stub_workflow_execution();
    e.id = uuid::Uuid::from_bytes([id_byte; 16]);
    e.created_at = created_at;
    e
}

fn dl_at(id_byte: u8, failed_at: jiff::Timestamp) -> DeadLetter {
    DeadLetter {
        id: uuid::Uuid::from_bytes([id_byte; 16]),
        original_task_id: uuid::Uuid::nil(),
        queue_name: "default".to_string(),
        task_type: "activity".to_string(),
        workflow_exec_id: None,
        activity_name: None,
        input: serde_json::json!({}),
        error: "boom".to_string(),
        attempts: 3,
        failed_at,
        owner: None,
        severity: None,
        workflow_name: None,
        quota_key: None,
    }
}

fn sched_named(
    id_byte: u8,
    dag_name: Option<&str>,
    workflow_name: Option<&str>,
) -> HarvestSchedule {
    let now = jiff::Timestamp::now();
    HarvestSchedule {
        id: uuid::Uuid::from_bytes([id_byte; 16]),
        dag_name: dag_name.map(ToOwned::to_owned),
        schedule_expr: Some("@hourly".to_string()),
        timezone: "UTC".to_string(),
        catchup: false,
        max_active_runs: 1,
        is_paused: false,
        last_run_at: None,
        next_run_at: None,
        created_at: now,
        updated_at: now,
        workflow_name: workflow_name.map(ToOwned::to_owned),
        workflow_input: None,
        queue_name: None,
        paused_at: None,
        paused_by: None,
        pause_reason: None,
        jitter_secs: 0,
        overlap_policy: "skip".to_string(),
        buffered_runs: serde_json::json!([]),
        buffer_all_max: 0,
        calendar_name: None,
        skip_policy: "skip".to_string(),
        fire_claim_token: None,
        fire_claimed_until: None,
        consecutive_failure_limit: None,
        consecutive_failure_count: 0,
        auto_paused_at: None,
        end_at: None,
        max_runs: None,
        runs_started: 0,
        exhausted_at: None,
        exhausted_reason: None,
        catchup_policy: None,
        catchup_window_secs: None,
        last_catchup_dropped: 0,
        last_catchup_at: None,
        retry_policy: None,
    }
}

#[test]
fn resolve_expected_shard_pools_flags_poolless_shard_not_default_fallback() {
    // Mid a shard-add rollout, `expected_shards` surfaces shard 1 but this process has no pool for
    // it. Resolution MUST return None for shard 1 — NOT the default shard's pool (which
    // `ShardedDbPool::pool_for` would return). A default fallback would query the wrong DB,
    // duplicate default-shard rows, and let `status` falsely read `complete`. The pool never
    // connects; `.build()` is lazy.
    let live_shard_pool = workflow_result_test_pool("postgres://harvest:harvest@127.0.0.1:1/never");
    let mut pools = BTreeMap::new();
    pools.insert(0, live_shard_pool);
    let expected: std::collections::BTreeSet<i32> = [0, 1].into_iter().collect();

    let resolved = resolve_expected_shard_pools(&expected, &pools);
    assert_eq!(resolved.len(), 2);
    let shard0 = resolved
        .iter()
        .find(|(s, _)| *s == 0)
        .expect("shard 0 present");
    assert!(shard0.1.is_some(), "shard 0 has a configured pool");
    let shard1 = resolved
        .iter()
        .find(|(s, _)| *s == 1)
        .expect("shard 1 present");
    assert!(
        shard1.1.is_none(),
        "poolless shard 1 must resolve to None, never a default-fallback pool"
    );

    // Folded through collect_fanout_rows the way observe_shards does, the
    // poolless shard yields a `partial` verdict naming shard 1 — never a
    // silent `complete`.
    let obs: Vec<ShardObservation<i64>> = vec![
        ShardObservation {
            shard_id: 0,
            rows: vec![1],
            error: None,
        },
        ShardObservation {
            shard_id: 1,
            rows: Vec::new(),
            error: Some("shard 1 has no configured storage pool".to_string()),
        },
    ];
    let merged = collect_fanout_rows(obs);
    assert_eq!(merged.status, FanoutStatus::Partial);
    assert_eq!(merged.unavailable_shards.len(), 1);
    assert_eq!(merged.unavailable_shards[0].shard_id, 1);
}

#[test]
fn build_workflow_fanout_page_paginates_during_degradation() {
    // shard 0 returns 3 rows (> limit 2); shard 1 is down.
    let t = jiff::Timestamp::now();
    let obs = vec![
        ShardObservation {
            shard_id: 0,
            rows: vec![
                exec_at(3, t),                                       // newest
                exec_at(1, t - jiff::SignedDuration::from_secs(20)), // oldest
                exec_at(2, t - jiff::SignedDuration::from_secs(10)),
            ],
            error: None,
        },
        ShardObservation::<WorkflowExecution> {
            shard_id: 1,
            rows: Vec::new(),
            error: Some("connection refused".to_string()),
        },
    ];
    let page = build_workflow_fanout_page(obs, WorkflowSortOrder::Desc, 2, true);
    // (a) desc order by created_at (newest first), (b) truncated to limit.
    assert_eq!(page.executions.len(), 2, "truncated to limit=2");
    assert_eq!(page.executions[0].created_at, t, "newest first");
    assert!(page.executions[0].created_at >= page.executions[1].created_at);
    // (c) next_cursor present because a further page exists (3 > 2).
    assert!(page.next_cursor.is_some());
    // (d) partial + shard 1 named.
    assert_eq!(page.status, FanoutStatus::Partial);
    assert_eq!(page.unavailable_shards.len(), 1);
    assert_eq!(page.unavailable_shards[0].shard_id, 1);
}

#[test]
fn a_staging_pair_collapses_to_the_live_row_by_default() {
    // The default per-shard predicate excludes `MIGRATED` but not `MIGRATING`. A mid-migration
    // execution can therefore reach this merge step twice under the SAME id -- the source's live
    // row and the target's staged copy. The default listing must show it once, as the live row.
    let t = jiff::Timestamp::now();
    let mut live = exec_at(1, t);
    live.state = "RUNNING".to_string();
    let mut staged = exec_at(1, t);
    staged.state = "MIGRATING".to_string();
    let obs = vec![ShardObservation {
        shard_id: 0,
        rows: vec![live, staged],
        error: None,
    }];
    let page = build_workflow_fanout_page(obs, WorkflowSortOrder::Desc, 10, true);
    assert_eq!(page.executions.len(), 1, "the pair collapses to one row");
    assert_eq!(page.executions[0].state, "RUNNING", "the live row wins");
}

#[test]
fn an_orphaned_migrating_copy_stays_visible_with_no_live_counterpart() {
    // If the process crashes between `commit_cutover` and `activate_target`, the source has already
    // sealed to `MIGRATED` (excluded upstream). The target is the SOLE surviving copy, still
    // `MIGRATING`. It must not also be dropped here, or the execution becomes invisible for as long
    // as that window lasts.
    let t = jiff::Timestamp::now();
    let mut staged = exec_at(1, t);
    staged.state = "MIGRATING".to_string();
    let obs = vec![ShardObservation {
        shard_id: 0,
        rows: vec![staged],
        error: None,
    }];
    let page = build_workflow_fanout_page(obs, WorkflowSortOrder::Desc, 10, true);
    assert_eq!(page.executions.len(), 1, "the sole copy must stay visible");
    assert_eq!(page.executions[0].state, "MIGRATING");
}

#[test]
fn an_explicit_state_filter_skips_the_staging_dedupe() {
    // The dedupe is scoped to the default listing. An operator who explicitly asked for both states
    // wants to see both rows. This mirrors the diagnostic `state=MIGRATED` escape hatch already
    // preserved for the sealed-source case.
    let t = jiff::Timestamp::now();
    let mut live = exec_at(1, t);
    live.state = "RUNNING".to_string();
    let mut staged = exec_at(1, t);
    staged.state = "MIGRATING".to_string();
    let obs = vec![ShardObservation {
        shard_id: 0,
        rows: vec![live, staged],
        error: None,
    }];
    let page = build_workflow_fanout_page(obs, WorkflowSortOrder::Desc, 10, false);
    assert_eq!(
        page.executions.len(),
        2,
        "an explicit filter must see both rows"
    );
}

#[test]
fn build_stalled_fanout_truncates_and_names_down_shard_during_degradation() {
    let t = jiff::Timestamp::now();
    let mut r_old = StalledWorkflowRow::from(exec_at(1, t));
    r_old.last_event_at = Some(t - jiff::SignedDuration::from_secs(30)); // oldest stall
    let mut r_mid = StalledWorkflowRow::from(exec_at(2, t));
    r_mid.last_event_at = Some(t - jiff::SignedDuration::from_secs(20));
    let mut r_new = StalledWorkflowRow::from(exec_at(3, t));
    r_new.last_event_at = Some(t - jiff::SignedDuration::from_secs(10));
    let obs = vec![
        ShardObservation {
            shard_id: 0,
            rows: vec![r_new, r_old, r_mid],
            error: None,
        },
        ShardObservation::<StalledWorkflowRow> {
            shard_id: 1,
            rows: Vec::new(),
            error: Some("down".to_string()),
        },
    ];
    let page = build_stalled_fanout(obs, 2);
    // (a) oldest-stall-first, (b) truncated to limit=2.
    assert_eq!(page.rows.len(), 2);
    assert_eq!(
        page.rows[0].last_event_at,
        Some(t - jiff::SignedDuration::from_secs(30))
    );
    assert!(page.rows[0].last_event_at <= page.rows[1].last_event_at);
    // (d) partial + shard 1 named.
    assert_eq!(page.status, FanoutStatus::Partial);
    assert_eq!(page.unavailable_shards.len(), 1);
    assert_eq!(page.unavailable_shards[0].shard_id, 1);
}

#[test]
fn build_history_bloat_fanout_sorts_by_count_descending_and_names_down_shard() {
    let t = jiff::Timestamp::now();
    let mut r_small = StalledWorkflowRow::from(exec_at(1, t));
    r_small.history_event_count = Some(50);
    let mut r_huge = StalledWorkflowRow::from(exec_at(2, t));
    r_huge.history_event_count = Some(9_000);
    let mut r_mid = StalledWorkflowRow::from(exec_at(3, t));
    r_mid.history_event_count = Some(500);
    let obs = vec![
        ShardObservation {
            shard_id: 0,
            rows: vec![r_small, r_huge, r_mid],
            error: None,
        },
        ShardObservation::<StalledWorkflowRow> {
            shard_id: 1,
            rows: Vec::new(),
            error: Some("down".to_string()),
        },
    ];
    let page = build_history_bloat_fanout(obs, 2);
    // (a) largest-history-first, (b) truncated to limit=2.
    assert_eq!(page.rows.len(), 2);
    assert_eq!(page.rows[0].history_event_count, Some(9_000));
    assert_eq!(page.rows[1].history_event_count, Some(500));
    // (d) partial + shard 1 named.
    assert_eq!(page.status, FanoutStatus::Partial);
    assert_eq!(page.unavailable_shards.len(), 1);
    assert_eq!(page.unavailable_shards[0].shard_id, 1);
}

#[test]
fn build_history_bloat_fanout_ties_break_on_execution_id() {
    let t = jiff::Timestamp::now();
    // Two rows with the identical count but different ids — the merge must
    // be deterministic across repeated calls, not left to sort stability.
    let mut r_a = StalledWorkflowRow::from(exec_at(9, t));
    r_a.history_event_count = Some(100);
    let mut r_b = StalledWorkflowRow::from(exec_at(1, t));
    r_b.history_event_count = Some(100);
    let obs = vec![ShardObservation {
        shard_id: 0,
        rows: vec![r_a, r_b],
        error: None,
    }];
    let page = build_history_bloat_fanout(obs, 10);
    assert_eq!(page.rows.len(), 2);
    // Tied on count -> lower execution id sorts first.
    assert!(page.rows[0].execution.id < page.rows[1].execution.id);
}

#[test]
fn build_dead_letter_fanout_truncates_and_names_down_shard_during_degradation() {
    let t = jiff::Timestamp::now();
    let obs = vec![
        ShardObservation {
            shard_id: 0,
            rows: vec![
                dl_at(1, t - jiff::SignedDuration::from_secs(20)),
                dl_at(3, t), // newest
                dl_at(2, t - jiff::SignedDuration::from_secs(10)),
            ],
            error: None,
        },
        ShardObservation::<DeadLetter> {
            shard_id: 1,
            rows: Vec::new(),
            error: Some("down".to_string()),
        },
    ];
    let page = build_dead_letter_fanout(obs, 2);
    // (a) newest-first (failed_at desc), (b) truncated to limit=2.
    assert_eq!(page.rows.len(), 2);
    assert_eq!(page.rows[0].failed_at, t, "newest first");
    assert!(page.rows[0].failed_at >= page.rows[1].failed_at);
    // (d) partial + shard 1 named.
    assert_eq!(page.status, FanoutStatus::Partial);
    assert_eq!(page.unavailable_shards.len(), 1);
    assert_eq!(page.unavailable_shards[0].shard_id, 1);
}

#[test]
fn build_schedule_fanout_sorts_and_names_down_shard_during_degradation() {
    // Reachable shard 0's rows still sort by effective name; shard 1 down.
    let obs = vec![
        ShardObservation {
            shard_id: 0,
            rows: vec![
                sched_named(3, Some("zeta"), None),
                sched_named(1, Some("alpha"), None),
                sched_named(2, None, Some("mid")),
            ],
            error: None,
        },
        ShardObservation::<HarvestSchedule> {
            shard_id: 1,
            rows: Vec::new(),
            error: Some("down".to_string()),
        },
    ];
    let page = build_schedule_fanout(obs);
    // (a) sorted ascending by effective name (dag_name or workflow_name).
    let names: Vec<String> = page
        .rows
        .iter()
        .map(|s| {
            s.dag_name
                .clone()
                .or_else(|| s.workflow_name.clone())
                .unwrap_or_default()
        })
        .collect();
    assert_eq!(names, vec!["alpha", "mid", "zeta"]);
    // (d) partial + shard 1 named (no truncation for schedules).
    assert_eq!(page.status, FanoutStatus::Partial);
    assert_eq!(page.unavailable_shards.len(), 1);
    assert_eq!(page.unavailable_shards[0].shard_id, 1);
}

// ── Explicit shard placement parsing (pure, no DB) ──────────

#[test]
fn placement_defaults_to_auto_when_neither_field_is_supplied() {
    // Omitting both fields gives automatic placement.
    let placement = parse_shard_placement(None, None).expect("no placement is valid");
    assert_eq!(placement, ShardPlacement::Auto);
    assert!(placement.is_auto());
}

#[test]
fn placement_parses_an_explicit_shard_id() {
    assert_eq!(
        parse_shard_placement(Some(3), None).expect("shard 3 parses"),
        ShardPlacement::Shard(ShardId::new(3))
    );
}

#[test]
fn placement_parses_a_residency_key() {
    assert_eq!(
        parse_shard_placement(None, Some("eu")).expect("eu parses"),
        ShardPlacement::residency_key("eu")
    );
}

#[test]
fn placement_rejects_supplying_both_fields() {
    // Two placement sources are ambiguous; never silently prefer one.
    let err = parse_shard_placement(Some(1), Some("eu")).expect_err("both is ambiguous");
    let msg = format!("{err:?}");
    assert!(
        msg.contains("shard_id") && msg.contains("residency_key"),
        "message must name both fields: {msg}"
    );
}

#[test]
fn placement_rejects_a_negative_shard_id() {
    // Shard numbers are non-negative; a negative value is unparseable
    // rather than a silent re-hash.
    let err = parse_shard_placement(Some(-1), None).expect_err("negative is invalid");
    assert!(
        format!("{err:?}").contains("shard_id"),
        "message must name the field: {err:?}"
    );
}

#[test]
fn placement_rejects_the_unencoded_sentinel_shard_id() {
    // 0xFFFF is the routing sentinel, never a placeable shard.
    let err = parse_shard_placement(Some(0xFFFF), None).expect_err("sentinel is invalid");
    assert!(
        format!("{err:?}").contains("shard_id"),
        "message must name the field: {err:?}"
    );
}

#[test]
fn placement_rejects_a_blank_residency_key() {
    for blank in ["", "   "] {
        let err = parse_shard_placement(None, Some(blank)).expect_err("blank keys are unparseable");
        assert!(
            format!("{err:?}").contains("residency_key"),
            "message must name the field: {err:?}"
        );
    }
}

// ── DAG-level execution_timeout/sla -- schedule API surfacing, pure (no DB):
// resolve_schedule_deadline_secs directly. ──────────────────

fn deadline_info_fixture(
    name: &'static str,
    execution_timeout: Option<std::time::Duration>,
    sla: Option<std::time::Duration>,
) -> autumn_harvest::WorkflowInfo {
    autumn_harvest::WorkflowInfo {
        mcp_hints: autumn_harvest::McpHints::DEFAULT,
        quota: None,
        declared_activities: None,
        declared_children: None,
        mcp: false,
        name,
        module: "tests",
        handler: |_ctx, input| Box::pin(async move { Ok(input) }),
        execution_timeout,
        chain_execution_timeout: None,
        concurrency: None,
        debounce: None,
        batch: None,
        throttle: None,
        max_input_bytes: None,
        sla,
        owner: None,
        runbook_url: None,
        severity: None,
        description: None,
        input_schema: None,
        output_schema: None,
        error_schema: None,
        retry_policy: None,
    }
}

#[test]
fn resolve_schedule_deadline_secs_returns_none_none_with_no_registry() {
    // A schedule read with no runtime installed, or with a workflow unknown
    // to the registry, must resolve to (None, None). It must never panic or
    // guess a stale value.
    assert_eq!(
        resolve_schedule_deadline_secs(None, "anything"),
        (None, None)
    );
}

#[test]
fn resolve_schedule_deadline_secs_returns_none_none_for_an_unregistered_name() {
    let registry =
        HandlerRegistry::new(vec![deadline_info_fixture("known_wf", None, None)], vec![]);
    assert_eq!(
        resolve_schedule_deadline_secs(Some(&registry), "unknown_wf"),
        (None, None)
    );
}

#[test]
fn resolve_schedule_deadline_secs_propagates_declared_values_verbatim() {
    let registry = HandlerRegistry::new(
        vec![deadline_info_fixture(
            "deadline_wf",
            Some(std::time::Duration::from_hours(4)),
            Some(std::time::Duration::from_hours(3)),
        )],
        vec![],
    );
    assert_eq!(
        resolve_schedule_deadline_secs(Some(&registry), "deadline_wf"),
        (Some(14_400), Some(10_800)),
        "a declared 4h execution_timeout / 3h sla (sla < timeout) must read back unclamped"
    );
}

#[test]
fn resolve_schedule_deadline_secs_clamps_sla_to_execution_timeout() {
    // Read side of the SLA clamp. With sla (10h) > execution_timeout (1h), the read must resolve
    // CLAMPED to the 1h ceiling. `clamp_info_default_sla` applies the same clamp at start time.
    let registry = HandlerRegistry::new(
        vec![deadline_info_fixture(
            "clamp_wf",
            Some(std::time::Duration::from_secs(3600)),
            Some(std::time::Duration::from_hours(10)),
        )],
        vec![],
    );
    assert_eq!(
        resolve_schedule_deadline_secs(Some(&registry), "clamp_wf"),
        (Some(3_600), Some(3_600)),
        "sla must be clamped down to execution_timeout, never the raw declared 36000"
    );
}

#[test]
fn resolve_schedule_deadline_secs_leaves_undeclared_fields_none() {
    // A workflow declaring neither attribute resolves to (None, None).
    let registry =
        HandlerRegistry::new(vec![deadline_info_fixture("plain_wf", None, None)], vec![]);
    assert_eq!(
        resolve_schedule_deadline_secs(Some(&registry), "plain_wf"),
        (None, None)
    );
}

#[test]
fn resolve_schedule_deadline_secs_applies_fleet_wide_ceiling() {
    // Reporting the RAW declared execution_timeout/sla would be wrong. With a fleet-wide
    // `max_workflow_execution_timeout` ceiling, that disagrees with what a real fire sets on
    // deadline_at/sla_deadline_at. The advertised timeout AND the sla (clamped against the CEILED
    // timeout, not the raw one) must show the 1h ceiling, never the raw 10h/8h declarations.
    let registry = HandlerRegistry::new(
        vec![deadline_info_fixture(
            "ceiling_wf",
            Some(std::time::Duration::from_hours(10)),
            Some(std::time::Duration::from_hours(8)),
        )],
        vec![],
    )
    .with_max_workflow_execution_timeout(Some(std::time::Duration::from_secs(3600)));
    assert_eq!(
        resolve_schedule_deadline_secs(Some(&registry), "ceiling_wf"),
        (Some(3_600), Some(3_600)),
        "the ceiling must cap the advertised execution_timeout AND the sla \
             clamp must be computed against the CEILED value, not the raw 10h/8h"
    );
}

#[test]
fn resolve_schedule_deadline_secs_ceiling_never_widens_a_smaller_declared_value() {
    // The ceiling only CAPS -- it must never widen a value the workflow
    // declared smaller than the fleet-wide ceiling.
    let registry = HandlerRegistry::new(
        vec![deadline_info_fixture(
            "small_wf",
            Some(std::time::Duration::from_mins(30)),
            None,
        )],
        vec![],
    )
    .with_max_workflow_execution_timeout(Some(std::time::Duration::from_secs(3600)));
    assert_eq!(
        resolve_schedule_deadline_secs(Some(&registry), "small_wf"),
        (Some(1_800), None),
        "a 30m declared timeout under a 1h ceiling must read back as 30m, not widened to 1h"
    );
}

#[test]
fn schedule_entry_from_row_resolves_execution_timeout_and_sla_for_a_dag_schedule() {
    // The tests above use only plain-workflow schedules. The `name` of a `kind: "dag"` row resolves
    // to `s.dag_name` (see the `(kind, name)` derivation in `schedule_entry_from_row`).
    // `HarvestBuilder::dags(...)` registers the shadow `WorkflowInfo` of a unified DAG under that
    // SAME name in `registry.workflows` (`DagInfo::as_workflow_info()`). So
    // `resolve_schedule_deadline_secs` must resolve `kind: "dag"` schedules like plain-workflow
    // ones, with one lookup for both kinds.
    let registry = HandlerRegistry::new(
        vec![deadline_info_fixture(
            "nightly_reconciliation",
            Some(std::time::Duration::from_hours(4)),
            Some(std::time::Duration::from_hours(3)),
        )],
        vec![],
    );
    let schedule = sched_named(1, Some("nightly_reconciliation"), None);

    let entry = schedule_entry_from_row(schedule, None, false, None, Some(&registry));

    assert_eq!(
        entry.kind,
        ScheduleKind::Dag,
        "a dag_name-bearing row must resolve to ScheduleKind::Dag"
    );
    assert_eq!(entry.name, "nightly_reconciliation");
    assert_eq!(
        entry.execution_timeout_secs,
        Some(14_400),
        "a kind:dag schedule must resolve execution_timeout via the DAG's shadow \
             WorkflowInfo, registered under the DAG's own name"
    );
    assert_eq!(entry.sla_secs, Some(10_800));
}

// ── Stall diagnosis — derivation helpers ──────────────────

#[test]
fn circuit_cooldown_until_derives_an_absolute_deadline() {
    let now = jiff::Timestamp::now();
    let at = circuit_cooldown_until(now, 30.0).expect("30s is representable");
    assert_eq!((at - now).as_secs(), 30);
}

#[test]
fn circuit_cooldown_until_degrades_on_unrepresentable_input() {
    // A missing `cooldown_until` is already the documented shape for a
    // force-opened breaker, so degrading is never a lie. But it must never
    // panic or wrap.
    let now = jiff::Timestamp::now();
    for bad in [f64::NAN, f64::INFINITY, f64::NEG_INFINITY, -1.0, 1e30] {
        assert!(
            circuit_cooldown_until(now, bad).is_none(),
            "{bad} must not yield a cooldown"
        );
    }
    // Zero is representable and simply means "probe now".
    assert_eq!(circuit_cooldown_until(now, 0.0), Some(now));
}

#[test]
fn contributing_reasons_union_across_rows_not_just_the_winner() {
    use autumn_harvest::stall_diagnosis::PendingActivityFacts;
    // Slot A: paused queue (the highest-ranked verdict, so `blocked_on`
    // names it). Slot B: no live poller. The `no_live_worker` condition
    // holds and MUST still be surfaced — that is the endpoint's whole
    // "100% of the time it holds" guarantee.
    let base = |queue: &str| PendingActivityFacts {
        activity_name: Some("send_email".to_string()),
        queue: queue.to_string(),
        task_state: "PENDING".to_string(),
        claimant_is_live: None,
        attempt: 1,
        last_error: None,
        scheduled_at: jiff::Timestamp::now() - jiff::SignedDuration::from_secs(10),
        rate_limit_key: None,
        concurrency_key: None,
        queue_paused: false,
        activity_paused: false,
        has_live_worker: true,
        circuit_phase: None,
        circuit_cooldown_until: None,
        circuit_forced_open: false,
        rate_limit_saturated: false,
        rate_limit_bucket_missing: false,
        concurrency_saturated: false,
    };
    let mut a = base("paused-q");
    a.queue_paused = true;
    let mut b = base("dead-q");
    b.has_live_worker = false;

    let reasons = contributing_reasons_for(&[a, b], jiff::Timestamp::now());
    assert!(
        reasons.iter().any(|r| r == "queue_paused"),
        "expected queue_paused in {reasons:?}"
    );
    assert!(
        reasons.iter().any(|r| r == "no_live_worker"),
        "a lower-ranked sibling's cause must not be hidden behind the winner: {reasons:?}"
    );
}

#[test]
fn contributing_reasons_skip_claim_gates_for_a_claimed_row() {
    use autumn_harvest::stall_diagnosis::PendingActivityFacts;
    // A row a live worker already holds is running; reporting `queue_paused`
    // next to `health: healthy` would be self-contradictory.
    let facts = PendingActivityFacts {
        activity_name: Some("send_email".to_string()),
        queue: "email".to_string(),
        task_state: "RUNNING".to_string(),
        claimant_is_live: None,
        attempt: 1,
        last_error: None,
        scheduled_at: jiff::Timestamp::now() - jiff::SignedDuration::from_secs(10),
        rate_limit_key: None,
        concurrency_key: None,
        queue_paused: true,
        activity_paused: false,
        has_live_worker: true,
        circuit_phase: None,
        circuit_cooldown_until: None,
        circuit_forced_open: false,
        rate_limit_saturated: false,
        rate_limit_bucket_missing: false,
        concurrency_saturated: false,
    };
    assert_eq!(
        contributing_reasons_for(&[facts], jiff::Timestamp::now()),
        [] as [std::string::String; 0]
    );
}

#[test]
fn contributing_reasons_report_an_orphaned_claimed_row() {
    use autumn_harvest::stall_diagnosis::PendingActivityFacts;
    // The converse: a claimed row whose fleet is gone is an orphan. Worker liveness is not a
    // claim-time gate, so it holds for a claimed row too.
    let facts = PendingActivityFacts {
        activity_name: Some("send_email".to_string()),
        queue: "email".to_string(),
        task_state: "RUNNING".to_string(),
        claimant_is_live: None,
        attempt: 1,
        last_error: None,
        scheduled_at: jiff::Timestamp::now() - jiff::SignedDuration::from_secs(10),
        rate_limit_key: None,
        concurrency_key: None,
        queue_paused: false,
        activity_paused: false,
        has_live_worker: false,
        circuit_phase: None,
        circuit_cooldown_until: None,
        circuit_forced_open: false,
        rate_limit_saturated: false,
        rate_limit_bucket_missing: false,
        concurrency_saturated: false,
    };
    assert_eq!(
        contributing_reasons_for(&[facts], jiff::Timestamp::now()),
        vec!["no_live_worker".to_string()]
    );
}

#[test]
fn contributing_reasons_use_claimant_liveness_for_a_held_row() {
    use autumn_harvest::stall_diagnosis::PendingActivityFacts;
    // A row held by its own claimant, which has begun graceful shutdown. It
    // is `Draining`, so it claims nothing new but IS finishing this row.
    // Queue-level claim eligibility is false, but the claimant is alive and
    // the classifier reports `healthy_in_progress`. So `no_live_worker` must
    // NOT appear, or the reason codes would contradict the headline verdict.
    let facts = PendingActivityFacts {
        activity_name: Some("send_email".to_string()),
        queue: "email".to_string(),
        task_state: "RUNNING".to_string(),
        claimant_is_live: Some(true),
        attempt: 1,
        last_error: None,
        scheduled_at: jiff::Timestamp::now() - jiff::SignedDuration::from_secs(10),
        rate_limit_key: None,
        concurrency_key: None,
        queue_paused: false,
        activity_paused: false,
        // Nothing *Active* covers the queue, so a PENDING row here would
        // genuinely be `no_live_worker`.
        has_live_worker: false,
        circuit_phase: None,
        circuit_cooldown_until: None,
        circuit_forced_open: false,
        rate_limit_saturated: false,
        rate_limit_bucket_missing: false,
        concurrency_saturated: false,
    };
    assert!(
        contributing_reasons_for(&[facts], jiff::Timestamp::now()).is_empty(),
        "a held row whose own claimant is alive is progressing; \
             reporting no_live_worker would contradict `healthy_in_progress`"
    );
}

#[test]
fn contributing_reasons_report_an_orphan_even_when_an_active_peer_covers_the_queue() {
    use autumn_harvest::stall_diagnosis::PendingActivityFacts;
    // The mirror image: the recorded claimant is gone (a poison-pill orphan) while a healthy Active
    // peer still covers the queue. A peer cannot pick up an already-claimed row, so the classifier
    // reports `activity_no_worker` and the reason code must be present.
    let facts = PendingActivityFacts {
        activity_name: Some("send_email".to_string()),
        queue: "email".to_string(),
        task_state: "RUNNING".to_string(),
        claimant_is_live: Some(false),
        attempt: 1,
        last_error: None,
        scheduled_at: jiff::Timestamp::now() - jiff::SignedDuration::from_secs(10),
        rate_limit_key: None,
        concurrency_key: None,
        queue_paused: false,
        activity_paused: false,
        // An Active peer covers the queue, so claim eligibility is true.
        has_live_worker: true,
        circuit_phase: None,
        circuit_cooldown_until: None,
        circuit_forced_open: false,
        rate_limit_saturated: false,
        rate_limit_bucket_missing: false,
        concurrency_saturated: false,
    };
    assert_eq!(
        contributing_reasons_for(&[facts], jiff::Timestamp::now()),
        vec!["no_live_worker".to_string()],
        "an orphan held by a dead claimant must surface no_live_worker even \
             when a live Active peer covers the queue"
    );
}

#[test]
fn contributing_reasons_omit_circuit_open_once_the_organic_cooldown_clears_by_dispatch() {
    use autumn_harvest::stall_diagnosis::{BlockingCircuitPhase, PendingActivityFacts};
    // The headline verdict already skips `circuit_open` for an organic trip whose cooldown clears
    // by the row's own effective dispatch instant. The reason codes must agree, or the response
    // contradicts its documented "currently holds" contract.
    let now = jiff::Timestamp::now();
    let facts = PendingActivityFacts {
        activity_name: Some("charge_card".to_string()),
        queue: "billing".to_string(),
        task_state: "PENDING".to_string(),
        claimant_is_live: None,
        attempt: 1,
        last_error: Some("boom".to_string()),
        scheduled_at: now - jiff::SignedDuration::from_secs(10),
        rate_limit_key: None,
        concurrency_key: None,
        queue_paused: false,
        activity_paused: false,
        has_live_worker: true,
        circuit_phase: Some(BlockingCircuitPhase::Open),
        circuit_cooldown_until: Some(now - jiff::SignedDuration::from_secs(1)),
        circuit_forced_open: false,
        rate_limit_saturated: false,
        rate_limit_bucket_missing: false,
        concurrency_saturated: false,
    };
    let reasons = contributing_reasons_for(&[facts], now);
    assert!(
        !reasons.iter().any(|r| r == "circuit_open"),
        "an already-cleared organic cooldown must not contribute circuit_open: {reasons:?}"
    );
}

#[test]
fn contributing_reasons_still_report_circuit_open_before_the_organic_cooldown_clears() {
    use autumn_harvest::stall_diagnosis::{BlockingCircuitPhase, PendingActivityFacts};
    // The converse case: a cooldown that has not yet reached the
    // effective dispatch instant still fast-fails dispatch, so
    // `circuit_open` must still be reported.
    let now = jiff::Timestamp::now();
    let facts = PendingActivityFacts {
        activity_name: Some("charge_card".to_string()),
        queue: "billing".to_string(),
        task_state: "PENDING".to_string(),
        claimant_is_live: None,
        attempt: 1,
        last_error: Some("boom".to_string()),
        scheduled_at: now - jiff::SignedDuration::from_secs(10),
        rate_limit_key: None,
        concurrency_key: None,
        queue_paused: false,
        activity_paused: false,
        has_live_worker: true,
        circuit_phase: Some(BlockingCircuitPhase::Open),
        circuit_cooldown_until: Some(now + jiff::SignedDuration::from_secs(60)),
        circuit_forced_open: false,
        rate_limit_saturated: false,
        rate_limit_bucket_missing: false,
        concurrency_saturated: false,
    };
    let reasons = contributing_reasons_for(&[facts], now);
    assert!(
        reasons.iter().any(|r| r == "circuit_open"),
        "a still-cooling-down organic trip must contribute circuit_open: {reasons:?}"
    );
}

#[test]
fn contributing_reasons_report_circuit_open_for_a_forced_open_breaker_regardless_of_cooldown() {
    use autumn_harvest::stall_diagnosis::{BlockingCircuitPhase, PendingActivityFacts};
    // A forced-open breaker never admits a probe on a timer; only
    // `force-close` clears it. A stray `cooldown_until` must not exempt
    // it the way an organic trip's does.
    let now = jiff::Timestamp::now();
    let facts = PendingActivityFacts {
        activity_name: Some("charge_card".to_string()),
        queue: "billing".to_string(),
        task_state: "PENDING".to_string(),
        claimant_is_live: None,
        attempt: 1,
        last_error: Some("boom".to_string()),
        scheduled_at: now - jiff::SignedDuration::from_secs(10),
        rate_limit_key: None,
        concurrency_key: None,
        queue_paused: false,
        activity_paused: false,
        has_live_worker: true,
        circuit_phase: Some(BlockingCircuitPhase::Open),
        circuit_cooldown_until: Some(now - jiff::SignedDuration::from_secs(1)),
        circuit_forced_open: true,
        rate_limit_saturated: false,
        rate_limit_bucket_missing: false,
        concurrency_saturated: false,
    };
    let reasons = contributing_reasons_for(&[facts], now);
    assert!(
        reasons.iter().any(|r| r == "circuit_open"),
        "a forced-open breaker must still contribute circuit_open: {reasons:?}"
    );
}

#[test]
fn effective_capabilities_backfill_registered_requirements_for_an_unsnapshotted_row() {
    // A legacy or manually enqueued activity row carries NULL
    // `required_capabilities`, but `claim_task`'s ineligible-activities
    // gate ($6) still enforces the REGISTERED handler's `requires`. The
    // row's absent snapshot must not be read as "no requirements".
    let registered: std::collections::HashMap<String, serde_json::Value> =
        std::collections::HashMap::from([(
            "gated".to_string(),
            serde_json::json!([{"Exact": {"key": "gpu", "value": "true"}}]),
        )]);

    let resolved = resolve_required_capabilities(None, Some("gated"), &registered);
    assert_eq!(
        resolved.requirements,
        registered.get("gated"),
        "a NULL snapshot must resolve to the registered requirements"
    );
    assert!(
        resolved.from_registry_fallback,
        "and must report that they came from THIS process's registry"
    );
}

#[test]
fn effective_capabilities_prefer_the_rows_own_snapshot() {
    // A snapshot is what the row was enqueued with; the registry may have
    // changed since. `claim_task` gates on the snapshot when present
    // (`required_capabilities IS NOT NULL` short-circuits $6), so the
    // snapshot must win and the registry must never override it.
    let snapshot = serde_json::json!([{"Exact": {"key": "region", "value": "eu"}}]);
    let registered: std::collections::HashMap<String, serde_json::Value> =
        std::collections::HashMap::from([(
            "gated".to_string(),
            serde_json::json!([{"Exact": {"key": "gpu", "value": "true"}}]),
        )]);

    let resolved = resolve_required_capabilities(Some(&snapshot), Some("gated"), &registered);
    assert_eq!(resolved.requirements, Some(&snapshot));
    assert!(
        !resolved.from_registry_fallback,
        "a snapshotted requirement is row-side, so it gates every build"
    );
}

#[test]
fn effective_capabilities_are_none_when_neither_source_has_any() {
    let registered: std::collections::HashMap<String, serde_json::Value> =
        std::collections::HashMap::new();
    for resolved in [
        resolve_required_capabilities(None, Some("ungated"), &registered),
        resolve_required_capabilities(None, None, &registered),
    ] {
        assert!(resolved.requirements.is_none());
        assert!(!resolved.from_registry_fallback);
    }
}

/// The circuit registry is **in-process** (`circuit_breaker.rs`), and each
/// worker process builds its own (`HandlerRegistry::new`). So a local
/// snapshot describes only the local worker's breaker. It answers for a task
/// ONLY when the local worker is the sole worker that could claim it.
/// Otherwise a peer replica with a closed breaker can still dispatch it. A
/// fleet-wide stall report would then be a false positive on the flagship
/// verdict.
#[test]
fn local_circuit_snapshot_is_authoritative_only_for_a_sole_local_eligible_worker() {
    // The local worker is the sole eligible worker, so its breaker is the one dispatch consults.
    assert!(local_circuit_snapshot_is_authoritative(
        &["w-local"],
        Some("w-local")
    ));

    // A peer is also eligible. Its breaker may be closed, so the local snapshot cannot support a
    // fleet-wide verdict.
    assert!(!local_circuit_snapshot_is_authoritative(
        &["w-local", "w-peer"],
        Some("w-local")
    ));

    // The sole eligible worker is a different worker, so the local breaker does not apply to this
    // task.
    assert!(!local_circuit_snapshot_is_authoritative(
        &["w-peer"],
        Some("w-local")
    ));

    // No worker runs in this process (an API-only replica). Nothing drives the local registry, so
    // it describes no dispatcher.
    assert!(!local_circuit_snapshot_is_authoritative(&["w-peer"], None));

    // No eligible worker at all -- `activity_no_worker` outranks the
    // breaker anyway, but the predicate must not claim authority.
    assert!(!local_circuit_snapshot_is_authoritative(
        &[],
        Some("w-local")
    ));
}

#[test]
fn eligible_worker_ids_lists_every_worker_that_can_claim() {
    // Two pollers cover the queue; a third covers a different queue.
    let workers = vec![
        eligibility_worker("w-a", &["payments"], "", serde_json::json!({})),
        eligibility_worker("w-b", &["payments"], "", serde_json::json!({})),
        eligibility_worker("w-other", &["reports"], "", serde_json::json!({})),
    ];
    let compat = autumn_harvest::build_routing::BuildCompatibilitySet::new();
    let reqs = TaskClaimRequirements {
        queue_name: "payments",
        ..TaskClaimRequirements::default()
    };

    let ids = eligible_worker_ids(&workers, 0, reqs, &compat, "");
    assert_eq!(ids, vec!["w-a", "w-b"]);

    // The boolean helper stays exactly "the set is non-empty", so every
    // existing eligibility guarantee is preserved by construction.
    assert_eq!(
        task_has_eligible_worker(&workers, 0, reqs, &compat, ""),
        !ids.is_empty()
    );
}

#[test]
fn unsnapshotted_row_with_registered_requirements_has_no_eligible_worker() {
    // The behavioural composition: an unsnapshotted row whose registered
    // activity demands `gpu=true` is NOT claimable by a live poller with
    // `gpu=false`. So the endpoint must not read it as healthy.
    let registered: std::collections::HashMap<String, serde_json::Value> =
        std::collections::HashMap::from([(
            "gated".to_string(),
            serde_json::json!([{"Exact": {"key": "gpu", "value": "true"}}]),
        )]);
    let workers = vec![eligibility_worker(
        "w-cpu",
        &["payments"],
        "",
        serde_json::json!({"gpu": "false"}),
    )];
    let compat = autumn_harvest::build_routing::BuildCompatibilitySet::new();
    let resolved = resolve_required_capabilities(None, Some("gated"), &registered);

    assert!(
        !task_has_eligible_worker(
            &workers,
            0,
            TaskClaimRequirements {
                queue_name: "payments",
                required_capabilities: resolved.requirements,
                capabilities_from_registry_fallback: resolved.from_registry_fallback,
                ..TaskClaimRequirements::default()
            },
            &compat,
            "",
        ),
        "an unsnapshotted row must still be gated by the registered requirements"
    );

    // The control: a worker that DOES advertise the label is coverage.
    let workers = vec![eligibility_worker(
        "w-gpu",
        &["payments"],
        "",
        serde_json::json!({"gpu": "true"}),
    )];
    assert!(task_has_eligible_worker(
        &workers,
        0,
        TaskClaimRequirements {
            queue_name: "payments",
            required_capabilities: resolved.requirements,
            capabilities_from_registry_fallback: resolved.from_registry_fallback,
            ..TaskClaimRequirements::default()
        },
        &compat,
        "",
    ));
}
#[test]
fn registry_fallback_binds_only_to_a_worker_on_the_local_build() {
    // Same build -- the local registry genuinely describes that worker's
    // handler, so its `requires` is what `claim_task` will enforce.
    assert!(registry_fallback_binds("build-x", "build-x"));

    // The default, no-build-routing deployment: no worker (nor this process)
    // advertises a build identity. So they count as one build, and the
    // fallback binds.
    assert!(registry_fallback_binds("", ""));

    // Rolling deploy: the worker runs a DIFFERENT build, whose handler may declare no requirement
    // at all. Nothing shows what that build requires, so the fallback must not reject the worker.
    assert!(!registry_fallback_binds("build-old", "build-new"));

    // One side unidentified is still not evidence of a shared build.
    assert!(!registry_fallback_binds("build-old", ""));
    assert!(!registry_fallback_binds("", "build-new"));
}

#[test]
fn local_build_id_reads_the_local_workers_advertised_build() {
    let workers = vec![
        eligibility_worker("w-peer", &["payments"], "build-old", serde_json::json!({})),
        eligibility_worker("w-local", &["payments"], "build-new", serde_json::json!({})),
    ];

    assert_eq!(
        local_build_id_from_workers(&workers, Some("w-local")),
        "build-new",
    );

    // A co-located worker with no row yet, and an API-only replica, both
    // leave the local build unidentified. `registry_fallback_binds` reads
    // that as "no build identity configured".
    assert_eq!(local_build_id_from_workers(&workers, Some("w-missing")), "");
    assert_eq!(local_build_id_from_workers(&workers, None), "");
}

#[test]
fn registry_fallback_does_not_gate_a_worker_on_a_different_build() {
    // Rolling deploy. THIS replica runs `build-new`, whose `gated` handler
    // declares `requires = gpu=true`. `build-old` enqueued the row, and its
    // handler declared nothing, so the snapshot is NULL. `claim_task` admits
    // the old worker, which builds its `ineligible_activities` from its OWN
    // registry. That registry has no requirement for `gated`. Diagnosis must
    // not reject it on this replica's requirement and report a false
    // `activity_no_worker`.
    let registered: std::collections::HashMap<String, serde_json::Value> =
        std::collections::HashMap::from([(
            "gated".to_string(),
            serde_json::json!([{"Exact": {"key": "gpu", "value": "true"}}]),
        )]);
    let compat = autumn_harvest::build_routing::BuildCompatibilitySet::new();
    let resolved = resolve_required_capabilities(None, Some("gated"), &registered);
    assert!(
        resolved.from_registry_fallback,
        "a NULL snapshot resolved from the registry IS a fallback"
    );

    let old_build = vec![eligibility_worker(
        "w-old",
        &["payments"],
        "build-old",
        serde_json::json!({}),
    )];
    assert_eq!(
        eligible_worker_ids(
            &old_build,
            0,
            TaskClaimRequirements {
                queue_name: "payments",
                required_capabilities: resolved.requirements,
                capabilities_from_registry_fallback: resolved.from_registry_fallback,
                ..TaskClaimRequirements::default()
            },
            &compat,
            "build-new",
        ),
        vec!["w-old"],
        "a worker on another build must not be rejected on OUR registry's requirement"
    );

    // Control 1 -- the registry fallback still applies. A worker on the SAME build is still gated
    // by the fallback, because the local registry does describe its handler.
    let same_build = vec![eligibility_worker(
        "w-new",
        &["payments"],
        "build-new",
        serde_json::json!({"gpu": "false"}),
    )];
    assert!(
        eligible_worker_ids(
            &same_build,
            0,
            TaskClaimRequirements {
                queue_name: "payments",
                required_capabilities: resolved.requirements,
                capabilities_from_registry_fallback: resolved.from_registry_fallback,
                ..TaskClaimRequirements::default()
            },
            &compat,
            "build-new",
        )
        .is_empty(),
        "the fallback must still gate a worker running the build it came from"
    );

    // Control 2: `claim_task` enforces a requirement on the ROW's own
    // snapshot server-side, whatever the worker's build. So it gates every
    // build.
    let snapshot = serde_json::json!([{"Exact": {"key": "gpu", "value": "true"}}]);
    let snapshotted = resolve_required_capabilities(Some(&snapshot), Some("gated"), &registered);
    assert!(!snapshotted.from_registry_fallback);
    assert!(
        eligible_worker_ids(
            &old_build,
            0,
            TaskClaimRequirements {
                queue_name: "payments",
                required_capabilities: snapshotted.requirements,
                capabilities_from_registry_fallback: snapshotted.from_registry_fallback,
                ..TaskClaimRequirements::default()
            },
            &compat,
            "build-new",
        )
        .is_empty(),
        "a snapshotted requirement is row-side and gates every build"
    );
}

// ── Build-scope the rate-limit bypass ──────────────────────

/// Build the `worker_build_ids` map `rate_limit_gate_applies` and
/// `every_eligible_worker_is_on_the_local_build` expect, exactly as
/// `build_diagnosis_report` builds it once from `live_workers`.
fn build_ids(workers: &[WorkerRow]) -> std::collections::HashMap<&str, &str> {
    workers
        .iter()
        .map(|w| (w.worker.worker_id.as_str(), w.worker.build_id.as_str()))
        .collect()
}

#[test]
fn every_eligible_worker_is_on_the_local_build_requires_unanimous_agreement() {
    let workers = vec![
        eligibility_worker("w-local", &["payments"], "build-new", serde_json::json!({})),
        eligibility_worker("w-peer", &["payments"], "build-new", serde_json::json!({})),
        eligibility_worker("w-old", &["payments"], "build-old", serde_json::json!({})),
    ];
    let ids = build_ids(&workers);

    // Every eligible worker shares the local build.
    assert!(every_eligible_worker_is_on_the_local_build(
        &["w-local", "w-peer"],
        &ids,
        "build-new",
    ));

    // One eligible worker is on a different build -- unanimity breaks, so
    // the local fact cannot be trusted for the whole set.
    assert!(!every_eligible_worker_is_on_the_local_build(
        &["w-local", "w-old"],
        &ids,
        "build-new",
    ));

    // The default, no-build-routing deployment: no worker (nor this process) advertises a build
    // identity. So it behaves exactly like a single-build fleet.
    let no_build_routing = vec![
        eligibility_worker("w-a", &["payments"], "", serde_json::json!({})),
        eligibility_worker("w-b", &["payments"], "", serde_json::json!({})),
    ];
    assert!(every_eligible_worker_is_on_the_local_build(
        &["w-a", "w-b"],
        &build_ids(&no_build_routing),
        "",
    ));

    // Vacuously TRUE for no eligible workers. With no candidate worker, there is no OTHER build to
    // disagree with. `contributing_reason_codes` still needs a genuine rate-limit fact to survive,
    // even when `activity_no_worker` wins the headline verdict.
    assert!(every_eligible_worker_is_on_the_local_build(
        &[],
        &ids,
        "build-new",
    ));

    // An eligible id absent from the map is treated as build-unknown, not
    // build-matching. Structurally that should not happen, because
    // eligible_ids always derives from the same worker slice as the map.
    // But the lookup must default safely.
    assert!(!every_eligible_worker_is_on_the_local_build(
        &["w-ghost"],
        &ids,
        "build-new",
    ));
}

/// A task whose activity is breaker-tracked locally, but whose only eligible worker is on another
/// build, must not get that local fact. The local tracked/untracked fact is unreliable off-build,
/// so the gate does not apply. Per the endpoint's direction-of-safety rule, it is not reported as a
/// rate-limit block either.
///
/// Note the short-circuit: `rate_limit_gate_applies` returns `false` here on `!locally_tracked`
/// alone, without a check of build agreement. There is no cross-process breaker registry to
/// consult. So a build mismatch on this side cannot become a positive detection. It can only be
/// kept from being masked by a build check that would wrongly vouch for it. The residual
/// false-negative risk is accepted, like the fleet-wide breaker outage that
/// `local_circuit_snapshot_is_authoritative` already declines to detect.
#[test]
fn rate_limit_gate_does_not_apply_when_tracked_locally_but_eligible_peer_differs_build() {
    let workers = vec![eligibility_worker(
        "w-peer",
        &["payments"],
        "build-old",
        serde_json::json!({}),
    )];
    assert!(!rate_limit_gate_applies(
        /* locally_tracked */ true,
        &["w-peer"],
        &build_ids(&workers),
        "build-new",
    ));
}

/// A task whose activity is NOT breaker-tracked locally, with its only eligible worker on another
/// build. The bucket must not be its verdict either. The build of that peer may track the breaker.
/// Its real gate is then dispatch-time, not this bucket. A report of `activity_rate_limited` /
/// `activity_rate_limit_bucket_missing` would be a false positive on a `stalled` verdict, the worse
/// direction.
#[test]
fn rate_limit_gate_does_not_apply_when_untracked_locally_but_eligible_peer_differs_build() {
    let workers = vec![eligibility_worker(
        "w-peer",
        &["payments"],
        "build-old",
        serde_json::json!({}),
    )];
    assert!(!rate_limit_gate_applies(
        /* locally_tracked */ false,
        &["w-peer"],
        &build_ids(&workers),
        "build-new",
    ));
}

/// A single-build fleet uses the plain rule: the gate applies iff the activity is not locally
/// tracked. So does a deployment with no build ids, where each worker and this process advertise
/// `""`.
#[test]
fn rate_limit_gate_applies_exactly_as_before_on_a_single_build_fleet() {
    let workers = vec![
        eligibility_worker("w-local", &["payments"], "build-x", serde_json::json!({})),
        eligibility_worker("w-peer", &["payments"], "build-x", serde_json::json!({})),
    ];
    let ids = build_ids(&workers);

    assert!(
        rate_limit_gate_applies(false, &["w-local", "w-peer"], &ids, "build-x"),
        "untracked locally, same build everywhere: the bucket is the accurate impediment"
    );
    assert!(
        !rate_limit_gate_applies(true, &["w-local", "w-peer"], &ids, "build-x"),
        "tracked locally, same build everywhere: the breaker gates it at dispatch"
    );

    // No build routing configured at all (every advertised build is "").
    let no_build_routing = vec![eligibility_worker(
        "w-peer",
        &["payments"],
        "",
        serde_json::json!({}),
    )];
    let no_build_ids = build_ids(&no_build_routing);
    assert!(rate_limit_gate_applies(
        false,
        &["w-peer"],
        &no_build_ids,
        ""
    ));
    assert!(!rate_limit_gate_applies(
        true,
        &["w-peer"],
        &no_build_ids,
        ""
    ));
}
