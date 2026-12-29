//! The Vantage pages that the SQLite backend serves through the shared
//! render functions of the Postgres pages.
//!
//! - `ui/schedules`: the schedule list, its filters, the bulk pause and
//!   resume, and the pause, resume, delete, trigger-now and preview of one
//!   schedule.
//! - `ui/dags`: the DAG list, the detail page with its run graph, and the
//!   retry confirm and commit.
//! - `ui/workflows/{id}/timeline`: the Gantt chart of one run.
//! - The action forms of the run page: cancel, terminate, pause, resume,
//!   signal, reset, update and agent answer.
//! - `ui/dead-letters`: the dead-letter list and its summary view.
//! - `ui/workers`: the worker fleet and the paused queue banner.
//! - `ui/schedules/{id}/runs` and `ui/schedules/{id}/backfill`: the run
//!   history and the backfill form of one schedule.
//! - `ui/admin/gates`: the admission gates and their lift form.
//! - `ui/assets/live.js`: the live refresh script of the Postgres pages.
//! - `ui/build-routing`: the build policies, the reachability and the
//!   compat pairs, with the set policy, declare, revoke and retire forms.
//!
//! Each page reads and writes through the SQLite handles. Each page renders
//! with the Postgres render function, so the two backends show one page.
//! A route that names a run or a schedule reads the file that holds it.
//! A list reads each file of the fleet.

mod actions;
mod build_routing;
mod dags;
mod dead_letters;
pub(super) use dead_letters::{UiDeadLetter, ui_dead_letters};
mod gates;
mod run_forms;
mod schedule_drilldowns;
mod schedules;
mod timeline;
mod workers;

use autumn_harvest::models::WorkflowExecution;
use autumn_harvest_sqlite::{ExecutionDescription, ExecutionSummary, PauseState};
use autumn_web::error::AutumnError;
use autumn_web::reexports::axum;
use axum::Router;
use axum::middleware;
use axum::routing::{any, get, post};
use serde_json::Value;

use super::api::ApiState;
use crate::api::HarvestApiState;

/// The routes of these pages, relative to the API mount.
///
/// The admin gates follow the Postgres router. The DAG retry, the
/// terminate form and the gate lift need an admin. So do the answer form,
/// the schedule run history and the dead-letter list. So do the four build
/// routing forms.
pub(super) fn routes(flags: &HarvestApiState) -> Router<ApiState> {
    let admin = middleware::from_fn_with_state(flags.clone(), crate::api::require_harvest_admin);
    Router::new()
        .route("/ui/schedules", get(schedules::list))
        .route("/ui/schedules/bulk-pause", post(schedules::bulk_pause))
        .route("/ui/schedules/bulk-resume", post(schedules::bulk_resume))
        .route("/ui/schedules/{id}/pause", post(schedules::pause))
        .route("/ui/schedules/{id}/resume", post(schedules::resume))
        .route("/ui/schedules/{id}/delete", post(schedules::delete))
        .route(
            "/ui/schedules/{id}/trigger-now",
            post(schedules::trigger_now),
        )
        .route("/ui/schedules/{id}/preview", get(schedules::preview))
        .route("/ui/dags", get(dags::list))
        .route("/ui/dags/{dag_name}", get(dags::detail))
        .route(
            "/ui/dags/{dag_name}/runs/{run_exec_id}/retry",
            get(dags::retry_confirm)
                .post(dags::retry_commit)
                .route_layer(admin.clone()),
        )
        .route("/ui/workflows/{id}/timeline", get(timeline::page))
        .route("/ui/workflows/{id}/cancel", post(actions::cancel))
        .route("/ui/workflows/{id}/reset", post(run_forms::reset))
        .route(
            "/ui/workflows/{id}/trigger-update",
            post(run_forms::trigger_update),
        )
        .route(
            "/ui/workflows/{id}/agent-answers/{kind}",
            post(run_forms::answer).route_layer(admin.clone()),
        )
        .route(
            "/ui/workflows/{id}/terminate",
            post(actions::terminate).route_layer(admin.clone()),
        )
        .route("/ui/workflows/{id}/pause", post(actions::pause))
        .route("/ui/workflows/{id}/resume", post(actions::resume))
        .route("/ui/workflows/{id}/signal", post(actions::signal))
        .route(
            "/ui/schedules/{id}/runs",
            get(schedule_drilldowns::runs).route_layer(admin.clone()),
        )
        .route(
            "/ui/schedules/{id}/backfill",
            get(schedule_drilldowns::backfill_form).post(schedule_drilldowns::backfill),
        )
        .route("/ui/workers", get(workers::list))
        .route("/ui/assets/live.js", get(crate::ui::live_script))
        .route("/ui/admin/gates", get(gates::list))
        .route(
            "/ui/admin/gates/{id}/lift",
            post(gates::lift).route_layer(admin.clone()),
        )
        .route("/ui/build-routing", get(build_routing::page))
        .route(
            "/ui/build-routing/set-policy",
            post(build_routing::set_policy).route_layer(admin.clone()),
        )
        .route(
            "/ui/build-routing/declare-compat",
            post(build_routing::declare_compat).route_layer(admin.clone()),
        )
        .route(
            "/ui/build-routing/revoke-compat",
            post(build_routing::revoke_compat).route_layer(admin.clone()),
        )
        .route(
            "/ui/build-routing/retire",
            post(build_routing::retire).route_layer(admin.clone()),
        )
        .route(
            "/ui/dead-letters",
            get(dead_letters::list).route_layer(admin),
        )
        // Postgres serves no page below the dead-letter list. So a path
        // there is a `404`, not the `501` of a route that is not ported.
        .route("/ui/dead-letters/{*rest}", any(not_found))
}

/// The answer to a path that Postgres does not serve either.
async fn not_found() -> axum::http::StatusCode {
    axum::http::StatusCode::NOT_FOUND
}

/// A run in the Postgres row shape, from its describe and its pause state.
///
/// The shared pages read a `WorkflowExecution`. The JSON of the run routes
/// has the Postgres field names, so the adapter starts from it. It fills
/// each field that this backend does not store with its Postgres default.
fn execution_of(
    description: &ExecutionDescription,
    pause: Option<&PauseState>,
) -> Result<WorkflowExecution, AutumnError> {
    let mut value = super::api::execution_json(description);
    if let (Value::Object(fields), Some(pause)) = (&mut value, pause) {
        let at = pause
            .paused_at
            .map_or(Value::Null, |at| Value::String(at.to_string()));
        fields.insert("paused_at".into(), at);
        fields.insert("pause_reason".into(), pause.reason.clone().into());
        fields.insert("pause_actor".into(), pause.actor.clone().into());
    }
    row_of(value)
}

/// A run of a listing in the Postgres row shape.
fn summary_execution(summary: &ExecutionSummary) -> Result<WorkflowExecution, AutumnError> {
    row_of(super::api::summary_json(summary))
}

/// The Postgres row of the run JSON `value`.
///
/// A run that has not started takes the epoch as its start, as the JSON
/// timeline does. The run id is the execution id, and the shard is the
/// shard of the id.
fn row_of(mut value: Value) -> Result<WorkflowExecution, AutumnError> {
    if let Value::Object(fields) = &mut value {
        let epoch = Value::String(jiff::Timestamp::UNIX_EPOCH.to_string());
        let started = fields
            .get("started_at")
            .filter(|at| !at.is_null())
            .cloned()
            .unwrap_or(epoch);
        let id = fields.get("id").cloned().unwrap_or(Value::Null);
        let shard = id
            .as_str()
            .and_then(|id| id.parse::<autumn_harvest::ExecutionId>().ok())
            .map_or(0, |exec| exec.shard().as_i32());
        fields.insert("started_at".into(), started.clone());
        fields.entry("created_at").or_insert(started);
        fields.entry("run_id").or_insert(id);
        fields.insert("shard_id".into(), shard.into());
        if fields.get("queue_name").is_none_or(Value::is_null) {
            fields.insert("queue_name".into(), Value::String(String::new()));
        }
        fields.entry("input").or_insert(Value::Null);
        fields.entry("sla_breached").or_insert(Value::Bool(false));
        fields.entry("workflow_attempt").or_insert(Value::from(1));
        fields.entry("nd_block_count").or_insert(Value::from(0));
    }
    serde_json::from_value(value)
        .map_err(|error| AutumnError::internal_server_error_msg(error.to_string()))
}
