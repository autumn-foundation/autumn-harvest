//! The DAG routes on SQLite (issue #2934).
//!
//! A unified DAG runs as a workflow execution on both backends. The driver
//! registers each `#[dag]` with `SqliteRuntime::register_dag`, so the walker,
//! the replay and the schedule are those of Postgres. These routes keep the
//! Postgres paths, status codes and field names of `api/dags.rs`:
//!
//! - `GET /dags`: each registered DAG, with its schedule row when it has one.
//! - `GET /dags/{dag_name}/runs`: every run of the DAG, newest first.
//! - `GET /dags/{dag_name}/runs/{run_exec_id}`: the annotated run graph.
//! - `POST /dags/{dag_name}/trigger`: one run now, under the trigger rules of
//!   `trigger_unified_dag`. It writes one audit row.
//!
//! `PATCH /dags/{dag_name}` and the retry of a run answer `501` and name
//! their issues, because they need DAG schedule overrides (#2940) and reset
//! (#2939).

use autumn_harvest::ExecutionId;
use autumn_harvest::audit::{OP_DAG_TRIGGER, TARGET_DAG};
use autumn_harvest_sqlite::{
    ExecutionFilter, HistoryFilter, PagedEvent, SqliteError, SqliteReader, Stored,
};
use autumn_web::error::AutumnError;
use autumn_web::reexports::axum;
use axum::Json;
use axum::Router;
use axum::body::Bytes;
use axum::extract::{Path, State};
use axum::http::{HeaderMap, StatusCode};
use axum::middleware;
use axum::response::{IntoResponse, Response};
use axum::routing::{any, get, post};
use jiff::Timestamp;
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};

use super::api::{ApiState, map_error, parse_exec, summary_json};
use super::ops::{Audit, audit, expr_of};
use super::{HarvestSqlite, HarvestSqliteError};

/// The issue of DAG schedule overrides on SQLite.
const OVERRIDE_ISSUE: u32 = 2940;

/// The issue of reset, which a DAG run retry needs.
const RESET_ISSUE: u32 = 2939;

/// The DAG routes. The #1802 gate of the caller covers the trigger.
///
/// The run graph is an admin read, as on Postgres (`api/router.rs`). The
/// list and the run list carry no admin layer there, so none here either.
pub fn routes(flags: &crate::api::HarvestApiState) -> Router<ApiState> {
    let admin = middleware::from_fn_with_state(flags.clone(), crate::api::require_harvest_admin);
    Router::new()
        .route("/dags", get(list))
        .route(
            "/dags/{dag_name}",
            any(|| async { not_ported_issue(OVERRIDE_ISSUE) }),
        )
        .route("/dags/{dag_name}/runs", get(runs))
        .route(
            "/dags/{dag_name}/runs/{run_exec_id}",
            get(run_graph).route_layer(admin),
        )
        .route(
            "/dags/{dag_name}/runs/{run_exec_id}/retry",
            any(|| async { not_ported_issue(RESET_ISSUE) }),
        )
        .route("/dags/{dag_name}/trigger", post(trigger))
}

/// A `501` that names the issue of the missing port.
fn not_ported_issue(issue: u32) -> Response {
    (
        StatusCode::NOT_IMPLEMENTED,
        Json(json!({
            "error": "not available on the SQLite backend yet",
            "backend": "sqlite",
            "issue": format!("https://github.com/autumn-foundation/autumn-harvest/issues/{issue}"),
        })),
    )
        .into_response()
}

/// `{dag_name}`. A named field lets a tenant route add `{tenant}`.
#[derive(Deserialize)]
struct DagParams {
    dag_name: String,
}

/// `{dag_name}` and `{run_exec_id}`, by name, for the same reason.
#[derive(Deserialize)]
struct RunParams {
    dag_name: String,
    run_exec_id: String,
}

/// One DAG in the Postgres `DagSummary` shape.
#[derive(Debug, Serialize)]
struct DagSummary {
    name: String,
    schedule_expr: Option<String>,
    is_paused: bool,
    next_run_at: Option<Timestamp>,
    max_active_runs: i32,
    catchup: bool,
    task_count: usize,
}

/// The node count of `dag`. A graph that does not build counts zero, as
/// `RegisteredDag::task_count` does on Postgres.
fn task_count(dag: &autumn_harvest::DagInfo) -> usize {
    dag.build_definition()
        .map_or(0, |definition| definition.tasks().len())
}

/// The registered DAG `name`, or a `404`.
fn registered(handle: &HarvestSqlite, name: &str) -> Result<autumn_harvest::DagInfo, AutumnError> {
    handle
        .catalog()
        .dags
        .iter()
        .find(|dag| dag.name == name)
        .cloned()
        .ok_or_else(|| AutumnError::not_found_msg(format!("DAG '{name}' is not registered")))
}

/// `GET /dags`: each registered DAG, sorted by name.
///
/// A DAG with a schedule row reports the row. A DAG without one reports its
/// code values, as on Postgres. One file is one shard, so the list is
/// complete and is a plain array.
async fn list(State(state): State<ApiState>) -> Result<Json<Value>, AutumnError> {
    let handle = state.handle()?;
    let rows = handle
        .read(autumn_harvest_sqlite::SqliteReader::list_schedules)
        .await
        .map_err(map_error)?;
    let mut dags: Vec<DagSummary> = handle
        .catalog()
        .dags
        .iter()
        .map(|dag| {
            let row = rows.iter().find(|row| row.workflow_name == dag.name);
            DagSummary {
                name: dag.name.to_owned(),
                schedule_expr: row.map_or_else(
                    || dag.schedule.as_ref().map(|s| expr_of(s).0),
                    |row| Some(expr_of(&row.schedule).0),
                ),
                is_paused: row.is_some_and(|row| row.paused),
                next_run_at: row.and_then(|row| row.next_run_at),
                max_active_runs: i32::try_from(
                    row.map_or(dag.max_active_runs, |row| row.max_active_runs),
                )
                .unwrap_or(i32::MAX),
                // Catch-up is off on SQLite until #2940.
                catchup: false,
                task_count: task_count(dag),
            }
        })
        .collect();
    dags.sort_by(|a, b| a.name.cmp(&b.name));
    serde_json::to_value(dags)
        .map(Json)
        .map_err(|error| AutumnError::internal_server_error_msg(error.to_string()))
}

/// `GET /dags/{dag_name}/runs`: every run of the DAG, newest first.
async fn runs(
    State(state): State<ApiState>,
    Path(DagParams { dag_name }): Path<DagParams>,
) -> Result<Json<Value>, AutumnError> {
    let handle = state.handle()?;
    registered(&handle, &dag_name)?;
    let mut rows = Vec::new();
    let mut filter = ExecutionFilter::new().workflow_name(dag_name);
    loop {
        let page = handle.list(filter.clone()).await.map_err(map_error)?;
        rows.extend(page.executions.iter().map(summary_json));
        let Some(next) = page.next else {
            break;
        };
        filter.before = Some(next);
    }
    Ok(Json(Value::Array(rows)))
}

/// `GET /dags/{dag_name}/runs/{run_exec_id}`: the run graph.
///
/// It reads the definition of the DAG and the history of the run, as on
/// Postgres. A run of another workflow is a `404`.
async fn run_graph(
    State(state): State<ApiState>,
    Path(RunParams {
        dag_name,
        run_exec_id,
    }): Path<RunParams>,
) -> Result<Response, AutumnError> {
    let handle = state.handle()?;
    let dag = registered(&handle, &dag_name)?;
    let definition = dag
        .build_definition()
        .map_err(|error| AutumnError::internal_server_error_msg(error.to_string()))?;
    let exec = parse_exec(&run_exec_id)?;
    let description = handle.describe(exec).await.map_err(map_error)?;
    let summary = &description.summary;
    if summary.workflow_name.value().map(String::as_str) != Some(dag_name.as_str()) {
        return Err(AutumnError::not_found_msg(format!(
            "execution {exec} is not a run of DAG '{dag_name}'"
        )));
    }
    let state_text = summary.state.value().cloned().unwrap_or_default();
    let started_at = summary.started_at.value().copied().unwrap_or_default();
    let finished_at = match &summary.closed_at {
        Stored::Value(at) => Some(*at),
        _ => None,
    };
    let events = timestamped_history(&handle, exec, started_at).await?;
    let nodes = crate::dag_graph::build_run_graph(&definition, &events, &state_text);
    let response = crate::dag_graph::DagRunGraphResponse {
        run_exec_id: exec.to_string(),
        dag_name,
        state: state_text,
        started_at,
        finished_at,
        nodes,
    };
    Ok((StatusCode::OK, Json(response)).into_response())
}

/// The whole history of `exec`, each event with its append time.
///
/// An event written before #2489 has no time. It takes `fallback`, the
/// start of the run.
async fn timestamped_history(
    handle: &HarvestSqlite,
    exec: ExecutionId,
    fallback: Timestamp,
) -> Result<Vec<(Timestamp, autumn_harvest::WorkflowEvent)>, AutumnError> {
    let events = handle
        .read(move |reader| all_history(reader, exec))
        .await
        .map_err(map_error)?;
    Ok(events
        .into_iter()
        .map(|paged| (paged.recorded_at.unwrap_or(fallback), paged.event))
        .collect())
}

/// Every event of `exec`, page by page.
///
/// The next page starts at `page.next`. That cursor is the `id` of an
/// event, which is one more than its `event_id`. A cursor from `event_id`
/// reads the last event of each page twice.
fn all_history(reader: &SqliteReader, exec: ExecutionId) -> Result<Vec<PagedEvent>, SqliteError> {
    let mut events = Vec::new();
    let mut after = None;
    loop {
        let page = reader.history_page(exec, &HistoryFilter::new().after(after).limit(u32::MAX))?;
        events.extend(page.events);
        match page.next {
            Some(next) => after = Some(next),
            None => return Ok(events),
        }
    }
}

/// The body of `POST /dags/{dag_name}/trigger`, as on Postgres.
#[derive(Debug, Default, Deserialize)]
struct TriggerBody {
    #[serde(default)]
    conf: Option<Value>,
}

/// The route template of the DAG trigger route.
// `{dag_name}` is an axum path in an audit label, not a format argument.
#[allow(clippy::literal_string_with_formatting_args)]
const TRIGGER_ROUTE: &str = "POST /dags/{dag_name}/trigger";

/// `POST /dags/{dag_name}/trigger`: one run now. It answers `201` with the
/// Postgres start body. A paused schedule or a full run limit is a `409`.
///
/// A DAG run is a run of the type `dag_name`. So a reserved type gets `403`
/// before any other check, as on Postgres (issue #2972).
async fn trigger(
    State(state): State<ApiState>,
    Path(DagParams { dag_name }): Path<DagParams>,
    headers: HeaderMap,
    body: Bytes,
) -> Result<Response, AutumnError> {
    let caller = super::api::Caller::of(&headers, &state);
    let route = super::api::audit_route(&state, TRIGGER_ROUTE);
    let refusal = crate::api::RefusalAudit {
        target_type: TARGET_DAG,
        ..caller.refusal(OP_DAG_TRIGGER, Some(&dag_name), &route)
    };
    if let Some(response) =
        crate::api::refuse_reserved_workflow_type(&state.flags, &dag_name, &refusal).await
    {
        return Ok(response);
    }
    let conf = if body.is_empty() {
        None
    } else {
        serde_json::from_slice::<TriggerBody>(&body)
            .map_err(|error| AutumnError::bad_request_msg(format!("invalid body: {error}")))?
            .conf
    };
    trigger_reply(&state, dag_name, &headers, conf, TRIGGER_ROUTE).await
}

/// Trigger a run of `dag_name`, write its audit row and answer the Postgres
/// start body.
///
/// The trigger route and the MCP `start_{dag}` tool share it, so both apply
/// the same trigger rules. `route` names the origin in the audit row.
async fn trigger_reply(
    state: &ApiState,
    dag_name: String,
    headers: &HeaderMap,
    conf: Option<Value>,
    route: &'static str,
) -> Result<Response, AutumnError> {
    let outcome = trigger_inner(state, &dag_name, conf).await;
    let row = Audit {
        operation: OP_DAG_TRIGGER,
        target_type: TARGET_DAG,
        target_id: Some(&dag_name),
        route,
    };
    let error = outcome.as_ref().err().map(ToString::to_string);
    audit(state, headers, &row, error).await;
    outcome
}

async fn trigger_inner(
    state: &ApiState,
    dag_name: &str,
    conf: Option<Value>,
) -> Result<Response, AutumnError> {
    let handle = state.handle()?;
    registered(&handle, dag_name)?;
    let name = dag_name.to_owned();
    let exec = handle
        .run(move |runtime| runtime.trigger_dag(&name, conf))
        .await
        .map_err(map_error)?
        .map_err(trigger_error)?;
    let description = handle.describe(exec).await.map_err(map_error)?;
    let text = |field: &Stored<String>| field.value().cloned().unwrap_or_default();
    Ok((
        StatusCode::CREATED,
        Json(json!({
            "execution_id": exec.to_string(),
            "workflow_name": dag_name,
            "workflow_id": text(&description.summary.workflow_id),
            "state": text(&description.summary.state),
        })),
    )
        .into_response())
}

/// The Postgres status of a refused trigger.
fn trigger_error(error: SqliteError) -> AutumnError {
    map_error(HarvestSqliteError::from(error))
}

/// The DAG start of the SQLite MCP mount (`start_{dag}`).
#[cfg(feature = "mcp")]
///
/// The body is the DAG `conf`. A `null` body sets none, as on Postgres.
pub async fn start_tool(
    handle: HarvestSqlite,
    flags: &crate::api::HarvestApiState,
    dag_name: &str,
    headers: HeaderMap,
    body: Value,
) -> Response {
    let state = super::mcp::api_state(handle, flags);
    let conf = if body.is_null() { None } else { Some(body) };
    trigger_reply(
        &state,
        dag_name.to_owned(),
        &headers,
        conf,
        "MCP tool: start_{dag}",
    )
    .await
    .into_response()
}

#[cfg(test)]
mod tests {
    // The `#[workflow]` and `#[activity]` macros need an `async fn`.
    #![allow(clippy::unused_async)]

    use super::*;
    use autumn_harvest::prelude::*;
    use autumn_harvest_sqlite::{MAX_HISTORY_PAGE, RunState, SqliteRuntime};

    #[activity]
    async fn hist_step(_ctx: &ActivityContext, n: i64) -> Result<i64, String> {
        Ok(n)
    }

    /// Runs `n` activities in turn, so its history spans many pages.
    #[workflow]
    async fn long_history(ctx: &WorkflowContext, n: i64) -> Result<i64, String> {
        let mut total = 0;
        for _ in 0..n {
            let step: i64 = ctx
                .execute_activity(&hist_step_info(), 1)
                .await
                .map_err(|error| error.to_string())?;
            total += step;
        }
        Ok(total)
    }

    #[tokio::test]
    async fn a_history_over_one_page_reads_each_event_once() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("h.db");
        let mut runtime = SqliteRuntime::open(&path).unwrap();
        runtime.register_activity(&hist_step_info());
        runtime.register_workflow(&long_history_info());
        let exec = runtime
            .start_workflow("long_history", serde_json::json!(600))
            .unwrap();
        let state = runtime.run_until_blocked(exec).await.unwrap();
        assert!(matches!(state, RunState::Completed(_)), "{state:?}");
        let reader = SqliteReader::open(&path).unwrap();

        let events = all_history(&reader, exec).unwrap();

        assert!(events.len() > MAX_HISTORY_PAGE as usize, "{}", events.len());
        let ids: Vec<i64> = events.iter().map(|paged| paged.event_id).collect();
        let expected: Vec<i64> = (0..).take(ids.len()).collect();
        assert_eq!(ids, expected, "each event once, in order");
    }
}
