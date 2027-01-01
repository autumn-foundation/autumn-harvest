//! The router that mounts every management route.

use super::activity_ops::{
    fail_activity_now, list_completion_deliveries, redrive_completion_delivery, retry_activity_now,
};
use super::activity_pause::{
    get_activity_handler, list_activities_handler, pause_activity_handler, resume_activity_handler,
};
use super::admin_status::{
    admin_canary, admin_status, codec_rotation_status, effective_config, preflight, queue_coverage,
    shards_health, version_gate_retirement_check, version_usage, workflow_types_reachability,
};
use super::agent_answers::{
    answer_approval, answer_approval_by_id, answer_authorization, answer_authorization_by_id,
    answer_demotion, answer_demotion_by_id, answer_reconcile, answer_reconcile_by_id, answer_undo,
    answer_undo_by_id,
};
use super::agent_compensation::start_compensation;
use super::audit_export::{
    audit_export_decommission_handler, audit_export_reactivate_handler,
    audit_export_redrive_handler, audit_export_status_handler,
};
use super::audit_list::list_audit_records;
use super::auth::{require_classified_mutation_auth, require_harvest_admin};
use super::awaitables::get_workflow_awaitables;
use super::backfill::schedule_backfill;
use super::batch_ops::{get_batch_operation, list_batch_operations, submit_batch_operation};
use super::batch_reset::batch_reset_workflows;
use super::batch_start::batch_start_workflows;
use super::build_routing::{
    clear_build_ramp_handler, declare_compat_handler, list_build_compat_handler,
    list_build_routing_handler, retire_build_handler, revoke_compat_handler,
    set_build_policy_handler, set_build_ramp_handler,
};
use super::by_id::{
    by_id_missing_workflow_id, cancel_workflow_by_id, get_workflow_by_id,
    get_workflow_by_id_trailing_slash, get_workflow_result_by_id, get_workflow_stack_by_id,
    list_workflow_children_by_id, pause_workflow_by_id, query_workflow_by_id,
    query_workflow_post_by_id, resume_workflow_by_id, signal_workflow_by_id,
};
use super::calendars::{
    create_calendar_handler, delete_calendar_handler, get_calendar_handler, list_calendars_handler,
    update_calendar_exclusions_handler,
};
use super::change_stream::stream_workflow_changes;
use super::children::{get_workflow_tree, list_workflow_children};
use super::circuits::{
    force_close_circuit, force_open_circuit, get_circuit, list_circuits, queues_scaling_signal,
};
use super::completion_triggers::{create_completion_trigger, list_completion_triggers};
use super::concurrency::{concurrency_status, debounce_status, start_throttle_status};
use super::dag_retry::retry_dag_run;
use super::dags::{get_dag_run_graph, list_dag_runs, list_dags, patch_dag, trigger_dag_run};
use super::diagnose::get_workflow_diagnose;
use super::dlq::{aggregate_dead_letters, list_dead_letters, replay_dead_letter};
use super::dlq_bulk::{
    bulk_discard_dead_letters_handler, bulk_replay_dead_letters_handler,
    redrive_dead_letters_handler,
};
use super::durable_stream::stream_workflow_progress_durable;
use super::eligibility::{get_queue_eligibility, get_task_eligibility};
use super::event_stream::stream_execution_events;
use super::external_activities::{
    complete_external_activity, fail_external_activity, heartbeat_external_activity,
};
use super::external_handoffs::{get_external_handoff, list_external_handoffs};
use super::fairness::{
    clear_fairness_weight_handler, get_queue_fairness_handler, set_fairness_weight_handler,
};
use super::gates::{create_gate_handler, lift_gate_handler, list_gates_handler};
use super::health::{health, health_live, health_ready};
use super::history_export::{
    export_workflow_histories, export_workflow_history, export_workflow_history_sample,
};
use super::lifecycle::{
    cancel_workflow, pause_workflow, rerun_workflow, resume_workflow, terminate_workflow,
};
use super::metrics::{patch_task_priority, prometheus_metrics};
use super::progress_stream::stream_workflow_progress;
use super::queue_pause::{list_paused_queues_handler, pause_queue_handler, resume_queue_handler};
use super::quotas::list_quotas_handler;
use super::rate_limits::{
    clear_rate_limit_pacing_override, list_rate_limits, set_rate_limit,
    set_rate_limit_pacing_override,
};
use super::reset_fork::{fork_workflow, reset_workflow};
use super::retention_replay::{
    replay_diagnosis, retention_run_now, retention_status, run_replay_canary_handler,
};
use super::run_chain::get_run_chain;
use super::schedule_candidate::preview_candidate_schedule_handler;
use super::schedule_create::create_workflow_schedule;
use super::schedule_herd::schedule_herd_handler;
use super::schedule_pause_delete::delete_schedule;
use super::schedule_preview::preview_schedule_firings_handler;
use super::schedule_trigger::trigger_schedule_now;
use super::schedule_update::{pause_schedule, resume_schedule, update_schedule_handler};
use super::schedules::{
    get_schedule, get_schedule_decisions, list_fleet_decisions, list_schedule_runs_handler,
    list_schedules,
};
use super::signal_query::{
    list_workflow_queries, list_workflow_type_handlers, query_workflow, query_workflow_post,
    signal_workflow,
};
use super::signal_with_start::signal_with_start_workflow;
use super::stack::get_workflow_stack;
use super::start::start_workflow;
use super::state::HarvestApiState;
use super::throttle_pacing::{
    clear_start_throttle_pacing_override, get_start_throttle_pacing_override,
    pending_event_batches, set_start_throttle_pacing_override,
};
use super::timeline_logs::{get_workflow_logs, get_workflow_timeline};
use super::tokens::{create_token_handler, list_tokens_handler, revoke_token_handler};
use super::triage::{
    annotate_workflow_handler, erase_workflow_payloads_handler, release_legal_hold_handler,
    set_legal_hold_handler,
};
use super::update_with_start::update_with_start_workflow;
use super::updates::{admit_update, get_update_result};
use super::workers::{
    drain_preview_handler, get_worker_handler, list_workers_handler, request_drain_handler,
    worker_pinned_executions_handler, workers_health,
};
use super::workflow_list::{
    count_workflows, get_registered_workflow_interface, get_registered_workflow_schema,
    list_registered_workflows, list_workflow_summaries, list_workflows, usage_report,
};
use super::workflow_read::{
    get_archived_workflow_history, get_workflow, get_workflow_history, get_workflow_result,
};
use autumn_harvest::batch_start::BATCH_START_BODY_HARD_LIMIT;
use autumn_web::reexports::axum;
#[cfg(test)]
use axum::http::StatusCode;
use axum::middleware;
use axum::routing::{delete, get, patch, post, put};
use axum::{Extension, Router};

#[allow(clippy::too_many_lines)]
pub fn harvest_api_router(api_state: HarvestApiState) -> Router<()> {
    let require_admin = middleware::from_fn_with_state(api_state.clone(), require_harvest_admin);
    // Outside `dev`, this gate refuses a mutating call with no credential. A declared boundary, a
    // scoped token, an admin session or the opt-out admits it.
    let require_mutation_auth =
        middleware::from_fn_with_state(api_state.clone(), require_classified_mutation_auth);
    // The Vantage dead-letter page's bulk-action forms submit here directly (a relative
    // `../dead-letters/replay` / `../dead-letters/discard` action from `/ui/dead-letters`),
    // carrying the operator's session cookie. Every row's per-entry "Replay" and "Discard" button
    // posts to these same two bulk routes with a single `dead_letter_id` field, so they cover the
    // whole page. `POST /dead-letters/{id}/replay` and `POST /dlq/redrive` are separate, bodyless
    // API-only operations no Vantage form ever targets, so they stay ungated here. The rest of this
    // router is out of scope too. It is the documented, headerless `curl`-and-CLI management API
    // (see `docs/runbooks/`), not a surface Vantage renders an HTML `<form>` against.
    let same_origin = middleware::from_fn(crate::same_origin::require_same_origin);

    Router::new()
        .route("/workflows", get(list_workflows))
        .route(
            "/batches/pending",
            get(pending_event_batches).route_layer(require_admin.clone()),
        )
        // Static /workflows/batch_start must be registered before any /workflows/{param}
        // routes so axum does not capture the literal segment as a path parameter.
        // The body limit is raised to the configured max_total_bytes ceiling so
        // Axum does not reject valid large batches before the handler can check.
        .route(
            "/workflows/batch_start",
            post(batch_start_workflows)
                .route_layer(require_admin.clone())
                // Replace the 2 MiB default of Axum with the hard ceiling. Bodies
                // stay bounded before buffering, and operators can still raise
                // BatchStartConfig.max_total_bytes up to 100 MiB. The handler
                // enforces the configured cap via api_state.batch_start_max_bytes().
                .layer(axum::extract::DefaultBodyLimit::max(
                    usize::try_from(BATCH_START_BODY_HARD_LIMIT).unwrap_or(usize::MAX),
                )),
        )
        // Static /workflows/batch_reset must be registered before any /workflows/{param} routes so
        // axum does not capture "batch_reset" as a path parameter.
        .route(
            "/workflows/batch_reset",
            post(batch_reset_workflows).route_layer(require_admin.clone()),
        )
        // Static /workflows/registered must be registered before any /workflows/{param} routes so
        // axum does not capture "registered" as a path param.
        .route("/workflows/registered", get(list_registered_workflows))
        .route(
            "/workflows/registered/{name}/schema",
            get(get_registered_workflow_schema),
        )
        // Static /workflows/registered/{name}/interface — enumerate a workflow type's published
        // signal/query/update interaction schemas. Registered alongside the other
        // /workflows/registered/* routes, before any /workflows/{param} route so axum does not
        // capture "registered".
        .route(
            "/workflows/registered/{name}/interface",
            get(get_registered_workflow_interface),
        )
        // Static /workflows/count must be registered before any /workflows/{param} routes so axum
        // does not capture "count" as a path param.
        .route("/workflows/count", get(count_workflows))
        // Static /workflows/summaries must be registered before any /workflows/{param} routes so
        // axum does not capture "summaries" as a path param. Admin-guarded (summaries can carry
        // retained payloads).
        .route(
            "/workflows/summaries",
            get(list_workflow_summaries).route_layer(require_admin.clone()),
        )
        // Business-id ("latest run") route variants. The literal `by-id` segment is distinct from
        // `{id}`. These routes sit with the other static /workflows/* routes, before
        // /workflows/{id}, so the block stays contiguous and free of collisions. Each delegates to
        // the exec-id handler after resolving (workflow_name, workflow_id). Admin posture + audit
        // classification mirror the exec-id counterparts exactly. A name-only (3-segment) by-id
        // path is missing the required {workflow_id} and must be rejected with a literal 400, not a
        // route-not-found 404. Distinct trie depth from the 4-segment by-id routes below and the
        // 2-segment /workflows/{id}, so no collision.
        .route(
            "/workflows/by-id/{workflow_name}",
            get(by_id_missing_workflow_id).post(by_id_missing_workflow_id),
        )
        .route(
            "/workflows/by-id/{workflow_name}/{workflow_id}",
            get(get_workflow_by_id),
        )
        // Empty-workflow_id guard: the literal trailing-slash shape of the base route above.
        // `matchit` will not bind an empty FINAL segment to `{workflow_id}`. Without this
        // registration the request never reaches a handler at all. It would 404 at the router
        // instead -- a structural failure, not the 400 every sibling by-id route gives for an empty
        // id. Distinct literal template from both the 3-segment name-only guard and the 4-segment
        // param route, so no collision.
        .route(
            "/workflows/by-id/{workflow_name}/",
            get(get_workflow_by_id_trailing_slash),
        )
        .route(
            "/workflows/by-id/{workflow_name}/{workflow_id}/result",
            get(get_workflow_result_by_id),
        )
        .route(
            "/workflows/by-id/{workflow_name}/{workflow_id}/stack",
            get(get_workflow_stack_by_id),
        )
        .route(
            "/workflows/by-id/{workflow_name}/{workflow_id}/children",
            get(list_workflow_children_by_id),
        )
        .route(
            "/workflows/by-id/{workflow_name}/{workflow_id}/signal/{signal_name}",
            post(signal_workflow_by_id),
        )
        .route(
            "/workflows/by-id/{workflow_name}/{workflow_id}/agent-answers/approval/{signal_name}",
            post(answer_approval_by_id).route_layer(require_admin.clone()),
        )
        .route(
            "/workflows/by-id/{workflow_name}/{workflow_id}/agent-answers/authorization/{signal_name}",
            post(answer_authorization_by_id).route_layer(require_admin.clone()),
        )
        .route(
            "/workflows/by-id/{workflow_name}/{workflow_id}/agent-answers/demotion/{signal_name}",
            post(answer_demotion_by_id).route_layer(require_admin.clone()),
        )
        .route(
            "/workflows/by-id/{workflow_name}/{workflow_id}/agent-answers/reconcile/{signal_name}",
            post(answer_reconcile_by_id).route_layer(require_admin.clone()),
        )
        .route(
            "/workflows/by-id/{workflow_name}/{workflow_id}/agent-answers/undo/{signal_name}",
            post(answer_undo_by_id).route_layer(require_admin.clone()),
        )
        .route(
            "/workflows/by-id/{workflow_name}/{workflow_id}/query/{query_name}",
            get(query_workflow_by_id).post(query_workflow_post_by_id),
        )
        .route(
            "/workflows/by-id/{workflow_name}/{workflow_id}/cancel",
            post(cancel_workflow_by_id).route_layer(require_admin.clone()),
        )
        .route(
            "/workflows/by-id/{workflow_name}/{workflow_id}/pause",
            post(pause_workflow_by_id).route_layer(require_admin.clone()),
        )
        .route(
            "/workflows/by-id/{workflow_name}/{workflow_id}/resume",
            post(resume_workflow_by_id).route_layer(require_admin.clone()),
        )
        .route(
            "/workflows/{id}/history/export",
            get(export_workflow_history),
        )
        .route("/workflows/{id}/history", get(get_workflow_history))
        // Archived history read-back. Admin only: the archive can hold a full history of a pruned
        // run.
        .route(
            "/workflows/{id}/archived-history",
            get(get_archived_workflow_history).route_layer(require_admin.clone()),
        )
        .route("/workflows/{id}", get(get_workflow))
        .route("/workflows/{id}/result", get(get_workflow_result))
        .route("/workflows/{id}/children", get(list_workflow_children))
        // Recursive cross-shard lineage tree. Deliberately NOT admin-gated. It returns the same
        // class of execution-row data as `/children`, which already traverses depth across shards.
        // A gate here would be an inconsistency, not a hardening.
        .route("/workflows/{id}/tree", get(get_workflow_tree))
        .route("/workflows/{id}/stack", get(get_workflow_stack))
        .route("/workflows/{id}/timeline", get(get_workflow_timeline))
        // Durable per-execution author log lines: admin-gated (log messages are free-form author
        // text), read-only.
        .route(
            "/workflows/{id}/logs",
            get(get_workflow_logs).route_layer(require_admin.clone()),
        )
        // Open-awaitables diagnostic: admin-gated (the eligibility endpoints' posture), read-only
        // replay projection of what the execution is currently parked on.
        .route(
            "/workflows/{id}/awaitables",
            get(get_workflow_awaitables).route_layer(require_admin.clone()),
        )
        // Per-execution stall diagnosis: admin-gated, as are the eligibility and awaitables triage
        // endpoints. The response names queue, rate-limit and concurrency keys, and fleet coverage
        // state.
        .route(
            "/workflows/{id}/diagnose",
            get(get_workflow_diagnose).route_layer(require_admin.clone()),
        )
        .route("/workflows/{id}/run-chain", get(get_run_chain))
        // Single-execution replay diagnosis: admin-gated, read-only. POST, not GET, because it
        // drives a replay of the workflow handler. It is still classified ReadOnly
        // (`RouteClass::ReadOnly`, `read_only: true`, `post_for_body_only`), because it appends no
        // events and writes nothing.
        .route(
            "/workflows/{id}/replay-diagnosis",
            post(replay_diagnosis).route_layer(require_admin.clone()),
        )
        // Ephemeral workflow progress SSE stream. Deliberately NOT admin-gated — an app's end-users
        // stream their own workflows. It inherits the general management API auth middleware
        // (api_with_auth) like the other non-admin `/workflows/{id}/…` read routes.
        .route("/workflows/{id}/stream", get(stream_workflow_progress))
        // Durable, resumable output stream. Same auth posture as `/stream`: not admin-gated.
        .route(
            "/workflows/{id}/stream/durable",
            get(stream_workflow_progress_durable),
        )
        .route("/workflows/{workflow_name}/start", post(start_workflow))
        .route(
            "/workflows/{workflow_name}/signal-with-start",
            post(signal_with_start_workflow),
        )
        .route(
            "/workflows/{workflow_name}/update-with-start",
            post(update_with_start_workflow),
        )
        .route(
            "/workflows/{id}/cancel",
            post(cancel_workflow).route_layer(require_admin.clone()),
        )
        .route(
            "/workflows/{id}/terminate",
            post(terminate_workflow).route_layer(require_admin.clone()),
        )
        .route(
            "/workflows/{id}/rerun",
            post(rerun_workflow).route_layer(require_admin.clone()),
        )
        // A fork starts a new run. A live fork runs effects for real, so the route is admin-only,
        // as rerun is.
        .route(
            "/workflows/{id}/fork",
            post(fork_workflow).route_layer(require_admin.clone()),
        )
        .route(
            "/workflows/{id}/erase-payloads",
            post(erase_workflow_payloads_handler).route_layer(require_admin.clone()),
        )
        .route(
            "/workflows/{id}/legal-hold",
            post(set_legal_hold_handler).route_layer(require_admin.clone()),
        )
        .route(
            "/workflows/{id}/legal-hold/release",
            post(release_legal_hold_handler).route_layer(require_admin.clone()),
        )
        .route(
            "/workflows/{id}/activities/{activity_exec_id}/retry-now",
            post(retry_activity_now).route_layer(require_admin.clone()),
        )
        .route(
            "/workflows/{id}/activities/{activity_exec_id}/fail-now",
            post(fail_activity_now).route_layer(require_admin.clone()),
        )
        .route(
            "/workflows/{id}/completion-deliveries",
            get(list_completion_deliveries).route_layer(require_admin.clone()),
        )
        .route(
            "/workflows/{id}/completion-deliveries/{delivery_id}/redrive",
            post(redrive_completion_delivery).route_layer(require_admin.clone()),
        )
        .route(
            "/workflows/{id}/pause",
            post(pause_workflow).route_layer(require_admin.clone()),
        )
        .route(
            "/workflows/{id}/resume",
            post(resume_workflow).route_layer(require_admin.clone()),
        )
        .route(
            "/workflows/{id}/triage",
            patch(annotate_workflow_handler).route_layer(require_admin.clone()),
        )
        .route("/workflows/{id}/reset", post(reset_workflow))
        .route(
            "/workflows/{id}/signal/{signal_name}",
            post(signal_workflow),
        )
        // The agent answer routes (issue #2972). Each needs the answer grant.
        .route(
            "/workflows/{id}/agent-answers/approval/{signal_name}",
            post(answer_approval).route_layer(require_admin.clone()),
        )
        .route(
            "/workflows/{id}/agent-answers/authorization/{signal_name}",
            post(answer_authorization).route_layer(require_admin.clone()),
        )
        .route(
            "/workflows/{id}/agent-answers/demotion/{signal_name}",
            post(answer_demotion).route_layer(require_admin.clone()),
        )
        .route(
            "/workflows/{id}/agent-answers/reconcile/{signal_name}",
            post(answer_reconcile).route_layer(require_admin.clone()),
        )
        .route(
            "/workflows/{id}/agent-answers/undo/{signal_name}",
            post(answer_undo).route_layer(require_admin.clone()),
        )
        .route(
            "/workflows/{id}/agent-compensation",
            post(start_compensation).route_layer(require_admin.clone()),
        )
        .route(
            "/workflows/{id}/query/{query_name}",
            get(query_workflow).post(query_workflow_post),
        )
        .route("/workflows/{id}/queries", get(list_workflow_queries))
        // Handler discovery: enumerate declarative queries and updates for a type.
        .route(
            "/workflows/types/{workflow_name}/handlers",
            get(list_workflow_type_handlers),
        )
        // Update primitive: synchronous request/response into a running workflow.
        .route("/workflows/{id}/update/{update_name}", post(admit_update))
        .route(
            "/workflows/{id}/update/{update_id}/result",
            get(get_update_result),
        )
        .route("/dags", get(list_dags))
        .route("/dags/{dag_name}/runs", get(list_dag_runs))
        // Auth parity with `POST /workflows/{id}/reset`. The DAG retry endpoint is a DAG-scoped
        // reset on the same internals. So it has the same posture as the reset route, with no
        // separate admin layer.
        .route(
            "/dags/{dag_name}/runs/{run_exec_id}/retry",
            post(retry_dag_run),
        )
        // DAG run graph view: read-only and admin-guarded. The sibling `/dags/*` read routes, such
        // as GET /dags/{dag_name}/runs, carry no `require_admin` layer. They rely only on the
        // optional `api_with_auth` boundary of the embedder.
        .route(
            "/dags/{dag_name}/runs/{run_exec_id}",
            get(get_dag_run_graph).route_layer(require_admin.clone()),
        )
        .route("/dags/{dag_name}/trigger", post(trigger_dag_run))
        .route("/dags/{dag_name}", patch(patch_dag))
        .route(
            "/dead-letters",
            get(list_dead_letters).route_layer(require_admin.clone()),
        )
        .route(
            "/dead-letters/aggregate",
            get(aggregate_dead_letters).route_layer(require_admin.clone()),
        )
        .route(
            "/dead-letters/replay",
            post(bulk_replay_dead_letters_handler)
                .route_layer(require_admin.clone())
                .route_layer(same_origin.clone()),
        )
        .route(
            "/dead-letters/discard",
            post(bulk_discard_dead_letters_handler)
                .route_layer(require_admin.clone())
                .route_layer(same_origin),
        )
        .route(
            "/dead-letters/{id}/replay",
            post(replay_dead_letter).route_layer(require_admin.clone()),
        )
        .route(
            "/dlq/redrive",
            post(redrive_dead_letters_handler).route_layer(require_admin.clone()),
        )
        .route("/health", get(health))
        // Kubernetes probes. PublicSafe, like `/health`.
        .route("/health/live", get(health_live))
        .route("/health/ready", get(health_ready))
        // No admin gate: a client generator fetches this before it holds any
        // credential. An embedder's own auth middleware still gates it.
        .route("/openapi.json", get(crate::openapi::get_openapi_document))
        .route(
            "/admin/preflight",
            get(preflight).route_layer(require_admin.clone()),
        )
        .route(
            "/admin/shards/health",
            get(shards_health).route_layer(require_admin.clone()),
        )
        .route(
            "/admin/queue-coverage",
            get(queue_coverage).route_layer(require_admin.clone()),
        )
        .route(
            "/admin/status",
            get(admin_status).route_layer(require_admin.clone()),
        )
        .route(
            "/admin/config",
            get(effective_config).route_layer(require_admin.clone()),
        )
        .route(
            // Every operator override, of schedules and run defaults.
            "/admin/overrides",
            get(crate::overrides_api::get_overrides).route_layer(require_admin.clone()),
        )
        .route(
            "/admin/canary",
            get(admin_canary).route_layer(require_admin.clone()),
        )
        .route(
            // Payload-codec key rotation progress. Admin-gated, read-only. The response carries
            // operator-chosen KEY IDS and per-key row counts — never key material, never payload
            // content. See docs/api-contract.json.
            "/admin/codec/rotation",
            get(codec_rotation_status).route_layer(require_admin.clone()),
        )
        .route(
            "/admin/version-gates/usage",
            get(version_usage).route_layer(require_admin.clone()),
        )
        .route(
            "/admin/version-gates/retirement-check",
            get(version_gate_retirement_check).route_layer(require_admin.clone()),
        )
        .route(
            "/admin/workflow-types/reachability",
            get(workflow_types_reachability).route_layer(require_admin.clone()),
        )
        .route(
            // Run-default overrides of a workflow type.
            "/admin/workflow-types/{workflow_name}/run-defaults",
            get(crate::run_defaults_api::get_run_defaults)
                .patch(crate::run_defaults_api::patch_run_defaults)
                .route_layer(require_admin.clone()),
        )
        .route(
            // Default overrides of an activity type.
            "/admin/activity-types/{activity_name}/defaults",
            get(crate::activity_defaults_api::get_activity_defaults)
                .patch(crate::activity_defaults_api::patch_activity_defaults)
                .route_layer(require_admin.clone()),
        )
        // The agent profile, refine policy and sampling policy routes.
        .merge(agent_routes(&api_state))
        // The stored DAG versions (issue #3269).
        .merge(stored_dag_routes(
            &api_state,
            pg_schedule_create(&api_state),
        ))
        .route(
            // The TLS key exchange policy of the fleet (issue #2920).
            "/admin/tls/key-exchange-policy",
            get(crate::tls_policy_api::get_tls_policy)
                .put(crate::tls_policy_api::put_tls_policy)
                .delete(crate::tls_policy_api::delete_tls_policy)
                .route_layer(require_admin.clone()),
        )
        .route(
            "/admin/retention",
            get(retention_status).route_layer(require_admin.clone()),
        )
        .route(
            "/admin/retention/run-now",
            post(retention_run_now).route_layer(require_admin.clone()),
        )
        .route(
            "/admin/workflows/replay-canary",
            post(run_replay_canary_handler).route_layer(require_admin.clone()),
        )
        .route(
            "/admin/concurrency",
            get(concurrency_status).route_layer(require_admin.clone()),
        )
        .route(
            "/admin/usage",
            // Historical per-tenant and per-workflow usage report. Admin-gated for the same reason
            // as /admin/concurrency and /admin/debounce. Group keys come from user- or
            // tenant-derived search_attrs fields. Without the gate, an unauthenticated caller could
            // enumerate tenant consumption across the fleet.
            get(usage_report).route_layer(require_admin.clone()),
        )
        .route(
            "/admin/debounce",
            // Admin-gated: the response includes raw debounce_key values, which
            // resolve from user/tenant-derived fields (e.g. input.user_id). Without
            // this layer a non-admin caller could enumerate pending tenant keys
            // across shards. Parity with other sensitive management reads.
            get(debounce_status).route_layer(require_admin.clone()),
        )
        .route(
            "/admin/start-throttle",
            // Admin-gated: the response includes raw throttle_key values, which resolve from
            // user/tenant-derived fields. Parity with /admin/debounce and /admin/concurrency.
            get(start_throttle_status).route_layer(require_admin.clone()),
        )
        // Audit-record export to an external SIEM sink. Read-only status; admin-gated like every
        // other compliance-adjacent read.
        .route(
            "/admin/audit-export",
            get(audit_export_status_handler).route_layer(require_admin.clone()),
        )
        // Rewind a shard's export cursor after sink-side data loss. Mutating
        // and audited (`audit_export.redrive`).
        .route(
            "/admin/audit-export/redrive",
            post(audit_export_redrive_handler).route_layer(require_admin.clone()),
        )
        // Retire / reactivate a shard's export cursor. Both mutating and audited.
        .route(
            "/admin/audit-export/decommission",
            post(audit_export_decommission_handler).route_layer(require_admin.clone()),
        )
        .route(
            "/admin/audit-export/reactivate",
            post(audit_export_reactivate_handler).route_layer(require_admin.clone()),
        )
        .route(
            "/admin/quotas",
            // Admin-gated: the response includes raw quota_key values, which resolve from
            // user/tenant-derived fields. Parity with /admin/concurrency, /admin/debounce, and
            // /admin/start-throttle.
            get(list_quotas_handler).route_layer(require_admin.clone()),
        )
        .route(
            "/admin/rate-limits",
            get(list_rate_limits).route_layer(require_admin.clone()),
        )
        .route(
            "/admin/rate-limits/{key}",
            post(set_rate_limit).route_layer(require_admin.clone()),
        )
        // TTL runtime pacing overrides, distinct from the permanent `/admin/rate-limits/{key}`
        // route above. They overlay a *declared* per-activity rate limit or workflow-start throttle
        // with a temporary quota change. It expires by itself, so a forgotten downstream-outage
        // mitigation cannot linger.
        .route(
            "/admin/rate-limits/{activity_name}/override",
            post(set_rate_limit_pacing_override).route_layer(require_admin.clone()),
        )
        .route(
            "/admin/rate-limits/{activity_name}/override",
            delete(clear_rate_limit_pacing_override).route_layer(require_admin.clone()),
        )
        .route(
            "/admin/start-throttle/{workflow_name}/override",
            post(set_start_throttle_pacing_override).route_layer(require_admin.clone()),
        )
        .route(
            "/admin/start-throttle/{workflow_name}/override",
            delete(clear_start_throttle_pacing_override).route_layer(require_admin.clone()),
        )
        // Read-only companion to the SET/DELETE routes above. It shows an active override even when
        // the workflow has no deferred-start backlog. The backlog-driven `/admin/start-throttle`
        // listing cannot.
        .route(
            "/admin/start-throttle/{workflow_name}/override",
            get(get_start_throttle_pacing_override).route_layer(require_admin.clone()),
        )
        .route(
            "/admin/circuits",
            get(list_circuits).route_layer(require_admin.clone()),
        )
        .route(
            "/admin/circuits/{activity_name}",
            get(get_circuit).route_layer(require_admin.clone()),
        )
        .route(
            "/admin/circuits/{activity_name}/force-open",
            post(force_open_circuit).route_layer(require_admin.clone()),
        )
        .route(
            "/admin/circuits/{activity_name}/force-close",
            post(force_close_circuit).route_layer(require_admin.clone()),
        )
        .route("/admin/queues/scaling", get(queues_scaling_signal))
        // Task-queue pause/resume: hold dispatch on a named queue during a scoped downstream
        // outage. GET is read-only; the two mutations are admin-gated (they change what the whole
        // fleet claims).
        .route("/admin/queues/paused", get(list_paused_queues_handler))
        .route(
            "/admin/queues/{queue_name}/pause",
            post(pause_queue_handler).route_layer(require_admin.clone()),
        )
        .route(
            "/admin/queues/{queue_name}/resume",
            post(resume_queue_handler).route_layer(require_admin.clone()),
        )
        // Fairness key weights. All three are admin-gated. The read shows tenant keys, and the
        // writes change what the fleet claims.
        .route(
            "/admin/queues/{queue_name}/fairness",
            get(get_queue_fairness_handler).route_layer(require_admin.clone()),
        )
        .route(
            "/admin/queues/{queue_name}/fairness/{fairness_key}",
            post(set_fairness_weight_handler)
                .delete(clear_fairness_weight_handler)
                .route_layer(require_admin.clone()),
        )
        // Per-activity-type pause/resume, the surgical sibling of the queue hold above. It stops
        // dispatch of ONE broken activity and leaves the healthy work on its queue alone. All four
        // are admin-gated. The two mutations are a fleet-wide dispatch kill switch. The two reads
        // expose operator-authored hold reasons and the shape of the registered activity catalogue.
        .route(
            "/activities",
            get(list_activities_handler).route_layer(require_admin.clone()),
        )
        .route(
            "/activities/{activity_name}",
            get(get_activity_handler).route_layer(require_admin.clone()),
        )
        .route(
            "/activities/{activity_name}/pause",
            post(pause_activity_handler).route_layer(require_admin.clone()),
        )
        .route(
            "/activities/{activity_name}/resume",
            post(resume_activity_handler).route_layer(require_admin.clone()),
        )
        .route("/admin/metrics", get(prometheus_metrics))
        .route("/admin/history/exports", get(export_workflow_histories))
        // Stratified in-flight sample export for the replay-drift gate. Admin-gated: it returns
        // workflow histories in bulk, including payloads under `payload_policy=full`. The older
        // `/admin/history/exports` sibling carries no admin gate.
        .route(
            "/admin/history/export-sample",
            get(export_workflow_history_sample).route_layer(require_admin.clone()),
        )
        .route("/admin/external-handoffs", get(list_external_handoffs))
        .route(
            "/admin/external-handoffs/{token}",
            get(get_external_handoff),
        )
        // Completion triggers management: list & create completion triggers.
        .route("/admin/completion-triggers", get(list_completion_triggers))
        .route(
            "/admin/completion-triggers",
            post(create_completion_trigger).route_layer(require_admin.clone()),
        )
        // Schedule management: unified list + workflow-schedule CRUD. Schedule backfill: bounded
        // missed-run recovery.
        .route("/admin/schedules", get(list_schedules))
        .route("/admin/schedules/workflow", post(create_workflow_schedule))
        .route("/admin/schedules/{id}", get(get_schedule))
        .route("/admin/schedules/{id}/pause", post(pause_schedule))
        .route("/admin/schedules/{id}/resume", post(resume_schedule))
        .route("/admin/schedules/{id}/backfill", post(schedule_backfill))
        .route(
            "/admin/schedules/{id}/trigger",
            post(trigger_schedule_now).route_layer(require_admin.clone()),
        )
        .route("/admin/schedules/{id}", delete(delete_schedule))
        // In-place partial schedule update.
        .route("/admin/schedules/{id}", patch(update_schedule_handler))
        .route(
            "/admin/schedules/{id}/runs",
            get(list_schedule_runs_handler).route_layer(require_admin.clone()),
        )
        .route("/admin/schedules/decisions", get(list_fleet_decisions))
        .route(
            "/admin/schedules/{id}/decisions",
            get(get_schedule_decisions),
        )
        .route(
            "/admin/schedules/{id}/preview",
            get(preview_schedule_firings_handler),
        )
        .route(
            "/admin/schedules/preview",
            post(preview_candidate_schedule_handler),
        )
        .route("/admin/schedules/herd", get(schedule_herd_handler))
        // Calendar management: named exclusion sets for business-day aware scheduling.
        .route("/calendars", get(list_calendars_handler))
        .route(
            "/calendars",
            post(create_calendar_handler).route_layer(require_admin.clone()),
        )
        .route("/calendars/{name}", get(get_calendar_handler))
        .route(
            "/calendars/{name}",
            put(update_calendar_exclusions_handler).route_layer(require_admin.clone()),
        )
        .route(
            "/calendars/{name}",
            delete(delete_calendar_handler).route_layer(require_admin.clone()),
        )
        // External activity completion: async task-token API.
        .route(
            "/activities/external/{token}/complete",
            post(complete_external_activity),
        )
        .route(
            "/activities/external/{token}/fail",
            post(fail_external_activity),
        )
        .route(
            "/activities/external/{token}/heartbeat",
            post(heartbeat_external_activity),
        )
        // Worker fleet observability + remote drain. Static paths (/workers/health,
        // /workers/drain-preview) must be registered before /workers/{worker_id} so axum does not
        // capture the literal segments as the worker_id path parameter.
        .route("/workers/health", get(workers_health))
        .route("/workers/drain-preview", get(drain_preview_handler))
        .route("/workers", get(list_workers_handler))
        .route("/workers/{worker_id}", get(get_worker_handler))
        .route("/workers/{worker_id}/drain", post(request_drain_handler))
        .route(
            "/workers/{worker_id}/pinned",
            get(worker_pinned_executions_handler),
        )
        // Batch operations: fleet-wide cancel, terminate and signal. An incident commander need not
        // script a loop over GET /workflows.
        .route("/batch-operations", get(list_batch_operations))
        .route(
            "/batch-operations",
            post(submit_batch_operation).route_layer(require_admin.clone()),
        )
        .route("/batch-operations/{id}", get(get_batch_operation))
        // Task priority management: PATCH /tasks/{id} lets operators re-prioritize a stuck pending
        // task without restarting the workflow. Already-running tasks ignore the change; the next
        // retry attempt uses the updated priority.
        .route(
            "/tasks/{id}",
            patch(patch_task_priority).route_layer(require_admin.clone()),
        )
        // Audit trail: read-only endpoint to query management API mutations. See
        // `audit::ALL_MUTATION_ROUTES` for covered paths.
        .route("/admin/audit", get(list_audit_records))
        // SSE execution event stream: live workflow event tail. Gated behind the same mgmt auth
        // provider as other management routes.
        .route(
            "/executions/{exec_id}/events/stream",
            get(stream_execution_events).route_layer(require_admin.clone()),
        )
        // Live list signal. Admin-gated.
        .route(
            "/workflows/changes/stream",
            get(stream_workflow_changes).route_layer(require_admin.clone()),
        )
        // Build routing management: expose build policies, compatibility declarations, and
        // cross-shard reachability. Mutating routes are admin-gated; the read route is open to any
        // authenticated operator (same posture as GET /workers).
        .route("/admin/build-routing", get(list_build_routing_handler))
        .route(
            "/admin/build-routing/policies",
            post(set_build_policy_handler).route_layer(require_admin.clone()),
        )
        .route(
            "/admin/build-routing/compat",
            get(list_build_compat_handler),
        )
        .route(
            "/admin/build-routing/compat",
            post(declare_compat_handler).route_layer(require_admin.clone()),
        )
        .route(
            "/admin/build-routing/compat/{build_id}/{compat_with}",
            delete(revoke_compat_handler).route_layer(require_admin.clone()),
        )
        .route(
            "/admin/build-routing/retire",
            post(retire_build_handler).route_layer(require_admin.clone()),
        )
        // Percentage build ramp: ramp a slice of new starts to a second build for a canary rollout.
        // Mutating routes are admin-gated; the current ramp state is surfaced on the existing read
        // route above.
        .route(
            "/admin/build-routing/ramp",
            post(set_build_ramp_handler).route_layer(require_admin.clone()),
        )
        .route(
            "/admin/build-routing/ramp/{queue_name}",
            delete(clear_build_ramp_handler).route_layer(require_admin.clone()),
        )
        // Admission gates: incident-response switch to halt new workflow starts fleet-wide or for a
        // scoped subset of work. GET is read-only; POST/DELETE require admin access.
        .route("/admin/gates", get(list_gates_handler))
        .route(
            "/admin/gates",
            post(create_gate_handler).route_layer(require_admin.clone()),
        )
        .route(
            "/admin/gates/{id}",
            delete(lift_gate_handler).route_layer(require_admin.clone()),
        )
        // Scoped API tokens: admin-gated lifecycle. The collection route is registered before the
        // `/{id}` sibling so axum does not capture "tokens" as a path param.
        .route(
            "/admin/tokens",
            get(list_tokens_handler).route_layer(require_admin.clone()),
        )
        .route(
            "/admin/tokens",
            post(create_token_handler).route_layer(require_admin.clone()),
        )
        .route(
            "/admin/tokens/{id}",
            delete(revoke_token_handler).route_layer(require_admin.clone()),
        )
        // Stuck-task triage eligibility explainer
        .route(
            "/admin/queues/{queue_name}/eligibility",
            get(get_queue_eligibility).route_layer(require_admin.clone()),
        )
        .route(
            "/admin/tasks/{id}/eligibility",
            get(get_task_eligibility).route_layer(require_admin),
        )
        // A route layer runs on a matched route only, so an unknown path
        // still answers 404. It wraps every per-route layer above.
        .route_layer(require_mutation_auth)
        // A raw mount binds the tenant too. A mount through `apply_admin_auth_layers` runs the
        // outer copy first, and this copy then skips.
        .layer(middleware::from_fn_with_state(
            api_state.clone(),
            crate::tenant::enforce_tenant_binding_once,
        ))
        .layer(Extension(api_state))
}

/// The agent profile, refine policy and sampling policy routes, behind the
/// admin gate.
///
/// The Postgres router and the SQLite control router both mount them. The
/// SQLite tenant routes do not, because the stores are global to the app.
pub fn agent_routes(api_state: &HarvestApiState) -> Router<()> {
    let require_admin = middleware::from_fn_with_state(api_state.clone(), require_harvest_admin);
    Router::new()
        // Agent profile overlays. Not in `ADMIN_SCOPE_ROUTES`, so the `mutate` scope reaches the
        // two writes.
        .route(
            "/agents/{kind}/profile",
            get(crate::agent_profile_api::get_active).route_layer(require_admin.clone()),
        )
        .route(
            "/agents/{kind}/profile/versions",
            get(crate::agent_profile_api::list_versions).route_layer(require_admin.clone()),
        )
        .route(
            "/agents/{kind}/profile/versions/{version}",
            get(crate::agent_profile_api::get_version).route_layer(require_admin.clone()),
        )
        .route(
            "/agents/{kind}/profile/diff",
            get(crate::agent_profile_api::diff_versions).route_layer(require_admin.clone()),
        )
        .route(
            "/agents/{kind}/profile/activate",
            post(crate::agent_profile_api::activate).route_layer(require_admin.clone()),
        )
        .route(
            "/agents/{kind}/profile/rollback",
            post(crate::agent_profile_api::rollback).route_layer(require_admin.clone()),
        )
        // The refine policy of an agent kind. The set and the reset are mutating, so only the
        // operator role reaches them.
        .route(
            "/agents/{kind}/profile/policy",
            get(crate::agent_profile_api::get_policy)
                .put(crate::agent_profile_api::set_policy)
                .route_layer(require_admin.clone()),
        )
        .route(
            "/agents/{kind}/profile/policy/reset",
            post(crate::agent_profile_api::reset_policy).route_layer(require_admin.clone()),
        )
        .route(
            "/agents/{kind}/profile/policy/changes",
            get(crate::agent_profile_api::list_policy_changes).route_layer(require_admin.clone()),
        )
        .route(
            // The sampling policy of an agent kind.
            "/admin/agents/{kind}/sampling-policy",
            get(crate::sampling_policy_api::get_sampling_policy)
                .put(crate::sampling_policy_api::put_sampling_policy)
                .delete(crate::sampling_policy_api::delete_sampling_policy)
                .route_layer(require_admin),
        )
}

/// The Postgres create path of `POST /admin/schedules/workflow`, for the
/// stored DAG writes and the Vantage schedule form.
pub fn pg_schedule_create(api_state: &HarvestApiState) -> crate::stored_dag_api::ScheduleCreate {
    let state = api_state.clone();
    std::sync::Arc::new(move |headers, body| {
        Box::pin(super::create_workflow_schedule_json(
            state.clone(),
            headers,
            body,
        ))
    })
}

/// The stored DAG routes (issue #3269), behind the admin gate.
///
/// The Postgres router and the SQLite control router both mount them. The
/// three writes are in `ADMIN_SCOPE_ROUTES`, so only an `admin` token
/// reaches them.
pub fn stored_dag_routes(
    api_state: &HarvestApiState,
    schedule: crate::stored_dag_api::ScheduleCreate,
) -> Router<()> {
    use crate::stored_dag_api as dags;
    let require_admin = middleware::from_fn_with_state(api_state.clone(), require_harvest_admin);
    Router::new()
        .route(
            "/stored-dags",
            get(dags::list_active)
                .post(dags::publish)
                .route_layer(require_admin.clone()),
        )
        .route(
            "/stored-dags/check",
            post(dags::check).route_layer(require_admin.clone()),
        )
        .route(
            "/stored-dags/{name}",
            get(dags::versions).route_layer(require_admin.clone()),
        )
        .route(
            "/stored-dags/{name}/versions/{hash}",
            get(dags::version).route_layer(require_admin.clone()),
        )
        .route(
            "/stored-dags/{name}/activations",
            get(dags::activations).route_layer(require_admin.clone()),
        )
        .route(
            "/stored-dags/{name}/activate",
            post(dags::activate).route_layer(require_admin.clone()),
        )
        .route(
            "/stored-dags/{name}/rollback",
            post(dags::rollback).route_layer(require_admin),
        )
        .layer(axum::Extension(schedule))
}

#[cfg(test)]
mod mutation_gate_tests {
    use super::*;
    use tower::ServiceExt as _;

    async fn start_status(with_token: bool) -> StatusCode {
        let api_state = HarvestApiState::new();
        api_state.set_deployment_profile("prod");
        let mut request = axum::http::Request::builder()
            .method("POST")
            .uri("/workflows/w/start")
            .header("content-type", "application/json")
            .body(axum::body::Body::from("{}"))
            .unwrap();
        if with_token {
            request
                .extensions_mut()
                .insert(crate::api_token::TokenPrincipal {
                    id: uuid::Uuid::nil(),
                    scope: crate::api_token::TokenScope::Mutate,
                    tenant: None,
                });
        }
        harvest_api_router(api_state)
            .oneshot(request)
            .await
            .unwrap()
            .status()
    }

    /// A verified scoped token passes the gate on a route with no admin gate. The token layer sets
    /// `TokenPrincipal` in production.
    #[tokio::test]
    async fn a_verified_token_passes_the_mutation_gate() {
        assert_eq!(start_status(false).await, StatusCode::UNAUTHORIZED);
        let status = start_status(true).await;
        assert_ne!(status, StatusCode::UNAUTHORIZED);
        assert_ne!(status, StatusCode::FORBIDDEN);
    }
}
