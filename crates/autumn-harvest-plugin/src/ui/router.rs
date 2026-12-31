//! The dashboard router and its index redirect.

use super::build_routing::build_routing_declare_compat_ui;
use super::build_routing::build_routing_retire_ui;
use super::build_routing::build_routing_revoke_compat_ui;
use super::build_routing::build_routing_set_policy_ui;
use super::build_routing::list_build_routing_ui;
use super::dag::dag_detail_ui;
use super::dag::dag_retry_commit_ui;
use super::dag::dag_retry_confirm_ui;
use super::dag::list_dags_ui;
use super::dead_letters::list_dead_letters_ui;
use super::gates::lift_gate_ui;
use super::gates::list_gates_ui;
use super::schedule_actions::list_schedules_ui;
use super::schedule_actions::schedule_bulk_pause_ui;
use super::schedule_actions::schedule_bulk_resume_ui;
use super::schedule_actions::schedule_delete_ui;
use super::schedule_actions::schedule_pause_ui;
use super::schedule_actions::schedule_resume_ui;
use super::schedule_actions::schedule_trigger_now_ui;
use super::schedule_backfill::schedule_backfill_form_ui;
use super::schedule_backfill::schedule_backfill_ui;
use super::schedule_drilldown::schedule_preview_ui;
use super::schedule_drilldown::schedule_runs_ui;
use super::timeline::workflow_timeline_ui;
use super::workers::list_workers_ui;
use super::workflow_actions::answer_workflow_ui;
use super::workflow_actions::cancel_workflow_ui;
use super::workflow_actions::pause_workflow_ui;
use super::workflow_actions::reset_workflow_ui;
use super::workflow_actions::resume_workflow_ui;
use super::workflow_actions::signal_workflow_ui;
use super::workflow_actions::terminate_workflow_ui;
use super::workflow_actions::trigger_update_ui;
use super::workflow_detail::archived_history_ui;
use super::workflow_detail::workflow_detail_ui;
use super::workflow_list::list_workflows_ui;
use super::workflow_list::live_script;
use crate::api::HarvestApiState;
use crate::api::require_harvest_admin;
use autumn_web::reexports::axum;
use axum::Extension;
use axum::Router;
use axum::middleware;
use axum::routing::get;
use axum::routing::post;

/// Build the Vantage dashboard router.
pub fn harvest_ui_router(api_state: HarvestApiState) -> Router<()> {
    let require_admin = middleware::from_fn_with_state(api_state.clone(), require_harvest_admin);

    Router::new()
        .route("/", get(index))
        .route("/dags", get(list_dags_ui))
        .route("/dags/{dag_name}", get(dag_detail_ui))
        // issue #957: DAG-run-graph retry flow (dry-run confirm → admin commit).
        // Both routes reach one audited mutation via `retry_dag_run_inner`, so
        // the UI adds no unaudited path. Both are admin-gated to match the
        // API's admin-auth posture.
        .route(
            "/dags/{dag_name}/runs/{run_exec_id}/retry",
            get(dag_retry_confirm_ui)
                .post(dag_retry_commit_ui)
                .route_layer(require_admin.clone()),
        )
        .route("/workflows", get(list_workflows_ui))
        // Issue #1982: the live-refresh script of the list and detail pages.
        .route("/assets/live.js", get(live_script))
        .route("/workflows/{id}", get(workflow_detail_ui))
        // issue #960: standalone execution timeline / Gantt view (read-only,
        // non-admin — parity with the #739 API and the detail page).
        .route("/workflows/{id}/timeline", get(workflow_timeline_ui))
        // Issue #1983: archived history of a pruned run. Admin only, like the
        // API route.
        .route(
            "/workflows/{id}/archived-history",
            get(archived_history_ui).route_layer(require_admin.clone()),
        )
        .route("/workflows/{id}/cancel", post(cancel_workflow_ui))
        .route(
            "/workflows/{id}/terminate",
            post(terminate_workflow_ui).route_layer(require_admin.clone()),
        )
        .route("/workflows/{id}/pause", post(pause_workflow_ui))
        .route("/workflows/{id}/resume", post(resume_workflow_ui))
        .route("/workflows/{id}/signal", post(signal_workflow_ui))
        // Issue #2972: the answer form of an agent wait. Admin only, as the
        // API answer routes are.
        .route(
            "/workflows/{id}/agent-answers/{kind}",
            post(answer_workflow_ui).route_layer(require_admin.clone()),
        )
        .route("/workflows/{id}/reset", post(reset_workflow_ui))
        .route("/workflows/{id}/trigger-update", post(trigger_update_ui))
        .route("/workers", get(list_workers_ui))
        .route(
            "/dead-letters",
            get(list_dead_letters_ui).route_layer(require_admin.clone()),
        )
        .route("/build-routing", get(list_build_routing_ui))
        .route(
            "/build-routing/set-policy",
            post(build_routing_set_policy_ui).route_layer(require_admin.clone()),
        )
        .route(
            "/build-routing/declare-compat",
            post(build_routing_declare_compat_ui).route_layer(require_admin.clone()),
        )
        .route(
            "/build-routing/revoke-compat",
            post(build_routing_revoke_compat_ui).route_layer(require_admin.clone()),
        )
        .route(
            "/build-routing/retire",
            post(build_routing_retire_ui).route_layer(require_admin.clone()),
        )
        .route("/schedules", get(list_schedules_ui))
        .route("/schedules/bulk-pause", post(schedule_bulk_pause_ui))
        .route("/schedules/bulk-resume", post(schedule_bulk_resume_ui))
        .route("/schedules/{id}/pause", post(schedule_pause_ui))
        .route("/schedules/{id}/resume", post(schedule_resume_ui))
        .route("/schedules/{id}/delete", post(schedule_delete_ui))
        .route("/schedules/{id}/trigger-now", post(schedule_trigger_now_ui))
        // issue #951: schedule drill-downs. Each is a presentation slice over an
        // already-shipped endpoint, with that endpoint's admin-auth posture.
        // `GET /admin/schedules/{id}/runs` is the one admin-gated schedule read
        // route, so the run history is gated here too. Preview and backfill
        // are not gated, matching their ungated API routes.
        .route("/schedules/{id}/preview", get(schedule_preview_ui))
        .route(
            "/schedules/{id}/runs",
            get(schedule_runs_ui).route_layer(require_admin.clone()),
        )
        .route(
            "/schedules/{id}/backfill",
            get(schedule_backfill_form_ui).post(schedule_backfill_ui),
        )
        // issue #377: admission gates UI page and one-click lift (lift requires admin)
        .route("/admin/gates", get(list_gates_ui))
        .route(
            "/admin/gates/{id}/lift",
            post(lift_gate_ui).route_layer(require_admin),
        )
        .merge(stored_dag_pages(&api_state))
        // Issue #1802: outside `dev`, this gate refuses a form post with no
        // credential. A declared boundary, a scoped token, an admin session or
        // the opt-out admits it. The gate passes `GET`, `HEAD` and `OPTIONS`.
        .route_layer(middleware::from_fn_with_state(
            api_state.clone(),
            crate::api::require_mutation_auth_by_method,
        ))
        .layer(Extension(api_state))
        // issue #1278: reject a cross-site POST before it reaches any
        // handler or admin check. The guard then covers every mutation
        // uniformly, admin-gated and ungated alike. The outermost `.layer()`
        // call runs first, ahead of the per-route `require_admin` above.
        .layer(axum::middleware::from_fn(
            crate::same_origin::require_same_origin,
        ))
}

/// The stored DAG pages, when the `stored-dags` feature is on.
fn stored_dag_pages(api_state: &HarvestApiState) -> Router<()> {
    #[cfg(feature = "stored-dags")]
    {
        let state = api_state.clone();
        let schedule: super::stored_dags::ScheduleCreate =
            std::sync::Arc::new(move |headers, body| {
                Box::pin(crate::api::create_workflow_schedule_json(
                    state.clone(),
                    headers,
                    body,
                ))
            });
        super::stored_dags::routes(api_state, "", schedule)
    }
    #[cfg(not(feature = "stored-dags"))]
    {
        let _ = api_state;
        Router::new()
    }
}

async fn index() -> axum::response::Redirect {
    axum::response::Redirect::to("workflows")
}
