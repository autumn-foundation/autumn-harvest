//! The handler routes on SQLite: the by-id query and cancel, the handler
//! lists, the update result and update-with-start.
//!
//! Each route keeps its Postgres path, status codes and body:
//!
//! - `GET` and `POST /workflows/by-id/{workflow_name}/{workflow_id}/query/{query_name}`.
//! - `POST /workflows/by-id/{workflow_name}/{workflow_id}/cancel`. It needs
//!   harvest admin, as on Postgres.
//! - `GET /workflows/{id}/queries` and
//!   `GET /workflows/types/{workflow_name}/handlers`.
//! - `GET /workflows/{id}/update/{update_id}/result`.
//! - `POST /workflows/{workflow_name}/update-with-start`.
//!
//! An update runs in the request on this backend. So an update-with-start
//! answers with the update result, as the Postgres default `completed`
//! wait does. A history that a native update writes never holds an
//! admission with no result. The result route still answers one, because a
//! stored history can hold one.

// An audit route label such as `POST /workflows/{id}/cancel` names an axum
// path parameter, not a format argument.
#![allow(clippy::literal_string_with_formatting_args)]

use autumn_harvest::audit::{OP_WORKFLOW_CANCEL, OP_WORKFLOW_UPDATE_WITH_START};
use autumn_harvest::{ExecutionId, UpdateId, WorkflowEvent};
use autumn_harvest_sqlite::{SqliteError, UpdateWithStartOutcome};
use autumn_web::error::AutumnError;
use autumn_web::reexports::axum;
use autumn_web::session::Session;
use axum::Json;
use axum::Router;
use axum::body::Bytes;
use axum::extract::{Path, State};
use axum::http::{HeaderMap, StatusCode};
use axum::middleware;
use axum::response::{IntoResponse, Response};
use axum::routing::{get, post};
use serde::Deserialize;
use serde_json::{Value, json};

use super::HarvestSqliteError;
use super::api::{
    ApiState, Caller, audit_route, by_id_response, cancel_exec, map_error, optional_body,
    parse_exec, refuse_unsupported, resolve_key, stop_reason, update_refusal, write_error,
};
use super::driver::{MAX_RETRY_HOPS, UpdateWithStartParams};
use super::pause::resolve_audited;
use super::write_audit::{PlainVerb, WriteAudit, plain_workflow_refusal, update_with_start_row};
use crate::api::HarvestApiState;

const CANCEL_BY_ID_ROUTE: &str = "POST /workflows/by-id/{workflow_name}/{workflow_id}/cancel";
const UPDATE_WITH_START_ROUTE: &str = "POST /workflows/{workflow_name}/update-with-start";

/// The handler routes. The by-id cancel needs harvest admin, as on
/// Postgres.
pub fn routes(flags: &HarvestApiState) -> Router<ApiState> {
    let admin = middleware::from_fn_with_state(flags.clone(), crate::api::require_harvest_admin);
    Router::new()
        .route(
            "/workflows/by-id/{workflow_name}/{workflow_id}/query/{query_name}",
            get(query_by_id_get).post(query_by_id_post),
        )
        .route(
            "/workflows/by-id/{workflow_name}/{workflow_id}/cancel",
            post(cancel_by_id).route_layer(admin),
        )
        .route("/workflows/{id}/queries", get(list_queries))
        .route(
            "/workflows/types/{workflow_name}/handlers",
            get(list_type_handlers),
        )
        .route(
            "/workflows/{id}/update/{update_id}/result",
            get(update_result),
        )
        .route(
            "/workflows/{workflow_name}/update-with-start",
            post(update_with_start),
        )
}

// ── Path segments ────────────────────────────────────────────────────────────

#[derive(Deserialize)]
struct IdParams {
    id: String,
}

#[derive(Deserialize)]
struct NameParams {
    workflow_name: String,
}

#[derive(Deserialize)]
struct ByIdParams {
    workflow_name: String,
    workflow_id: String,
}

#[derive(Deserialize)]
struct ByIdQueryParams {
    workflow_name: String,
    workflow_id: String,
    query_name: String,
}

#[derive(Deserialize)]
struct UpdateResultParams {
    id: String,
    update_id: String,
}

// ── By-id query and cancel ───────────────────────────────────────────────────

/// The body of a query `POST`, as on Postgres.
#[derive(Debug, Default, Deserialize)]
struct QueryArgs {
    #[serde(default)]
    args: Value,
}

/// `GET /workflows/by-id/{workflow_name}/{workflow_id}/query/{query_name}`.
///
/// It resolves the key, then runs the query of the execution route. The
/// answer wraps the result with the resolved run, and each answer names it
/// in `X-Harvest-Execution-Id`.
async fn query_by_id_get(
    State(state): State<ApiState>,
    Path(params): Path<ByIdQueryParams>,
) -> Result<Response, AutumnError> {
    query_by_id(&state, params, Ok(Value::Null)).await
}

/// `POST /workflows/by-id/{workflow_name}/{workflow_id}/query/{query_name}`,
/// with the `args` of the body.
async fn query_by_id_post(
    State(state): State<ApiState>,
    Path(params): Path<ByIdQueryParams>,
    body: Bytes,
) -> Result<Response, AutumnError> {
    let args = optional_body::<QueryArgs>(&body).map(|QueryArgs { args }| args);
    query_by_id(&state, params, args).await
}

/// Resolve the key, then answer the query. A bad body is refused after the
/// resolution, so its answer names the run too, as on Postgres.
async fn query_by_id(
    state: &ApiState,
    params: ByIdQueryParams,
    args: Result<Value, AutumnError>,
) -> Result<Response, AutumnError> {
    let handle = state.handle()?;
    let exec = resolve_key(&handle, &params.workflow_name, &params.workflow_id).await?;
    let out = match args {
        Ok(args) => query_answer(state, exec, &params.query_name, args).await,
        Err(error) => Err(error),
    };
    Ok(by_id_response(out, exec))
}

/// The by-id query body: `execution_id` and `result`.
async fn query_answer(
    state: &ApiState,
    exec: ExecutionId,
    query_name: &str,
    args: Value,
) -> Result<Json<Value>, AutumnError> {
    let result = state
        .handle()?
        .query(exec, query_name, args)
        .await
        .map_err(map_error)?;
    Ok(Json(json!({
        "execution_id": exec.to_string(),
        "result": result,
    })))
}

/// `POST /workflows/by-id/{workflow_name}/{workflow_id}/cancel`.
///
/// It reads the body, resolves the key, then delegates to the execution
/// route. A failed resolution writes one failed audit row, as on Postgres.
/// The delegate writes the row of the cancel on the execution route. Each
/// answer of the delegate names the resolved run in
/// `X-Harvest-Execution-Id`.
async fn cancel_by_id(
    State(state): State<ApiState>,
    Path(ByIdParams {
        workflow_name,
        workflow_id,
    }): Path<ByIdParams>,
    headers: HeaderMap,
    body: Bytes,
) -> Result<Response, AutumnError> {
    let reason = stop_reason(&body)?;
    let exec = resolve_audited(
        &state,
        &headers,
        OP_WORKFLOW_CANCEL,
        CANCEL_BY_ID_ROUTE,
        (&workflow_name, &workflow_id),
    )
    .await?;
    let out = cancel_exec(&state, &headers, exec, reason.as_deref()).await;
    Ok(by_id_response(out, exec))
}

// ── Handler lists ────────────────────────────────────────────────────────────

/// `GET /workflows/{id}/queries`: the query handler names of the live
/// attempt, sorted. The list holds the names that the body registers and
/// the declarative handlers, as on Postgres.
async fn list_queries(
    State(state): State<ApiState>,
    Path(IdParams { id }): Path<IdParams>,
) -> Result<Json<Vec<String>>, AutumnError> {
    let exec = parse_exec(&id)?;
    let names = state.handle()?.query_names(exec).await.map_err(map_error)?;
    Ok(Json(names))
}

/// `GET /workflows/types/{workflow_name}/handlers`: the declared query and
/// update handlers of a workflow type. An unknown type lists none, with
/// `200`, as on Postgres.
async fn list_type_handlers(
    State(state): State<ApiState>,
    Path(NameParams { workflow_name }): Path<NameParams>,
) -> Result<Json<crate::api::WorkflowTypeHandlers>, AutumnError> {
    let handle = state.handle()?;
    let catalog = handle.catalog();
    Ok(Json(crate::api::workflow_type_handlers(
        workflow_name,
        &catalog.queries,
        &catalog.updates,
    )))
}

// ── The update result ────────────────────────────────────────────────────────

/// `GET /workflows/{id}/update/{update_id}/result`.
///
/// An update is admitted to the live attempt of the retry chain. Each
/// admission lives on one attempt, so the read searches the chain for it,
/// deepest first, as on Postgres. A result is `200`, and a failure is `409`.
/// An admission with no result is `202` on a live run, and an orphaned
/// `409` on a terminal one. No admission is `404`.
async fn update_result(
    State(state): State<ApiState>,
    Path(UpdateResultParams { id, update_id }): Path<UpdateResultParams>,
) -> Result<Response, AutumnError> {
    let exec = parse_exec(&id)?;
    let parsed: UpdateId = update_id
        .parse()
        .map_err(|_| AutumnError::bad_request_msg(format!("invalid update id '{update_id}'")))?;
    let found = state
        .handle()?
        .read(move |reader| admitting_attempt(reader, exec, parsed))
        .await
        .map_err(map_error)?;
    let Some((events, stored_state)) = found else {
        return Err(AutumnError::not_found_msg(format!("update {update_id}")));
    };
    let terminal = crate::api::get_terminal_workflow_state(&events);
    let terminal = crate::api::refined_terminal_state(terminal, &stored_state);
    Ok(crate::api::stored_update_response(parsed, events, terminal))
}

/// The history and the state of the attempt of the retry chain of `exec`
/// that admitted `update_id`, deepest first. `None` when no attempt holds
/// the admission.
fn admitting_attempt(
    reader: &autumn_harvest_sqlite::SqliteReader,
    exec: ExecutionId,
    update_id: UpdateId,
) -> Result<Option<(Vec<WorkflowEvent>, String)>, SqliteError> {
    let state_of = |exec| -> Result<String, SqliteError> {
        Ok(reader
            .describe(exec)?
            .summary
            .state
            .into_value()
            .unwrap_or_default())
    };
    let mut chain = vec![(exec, state_of(exec)?)];
    while chain.len() <= MAX_RETRY_HOPS {
        let (current, state) = &chain[chain.len() - 1];
        if state != "FAILED" {
            break;
        }
        let Some(next) = reader.successor(*current)? else {
            break;
        };
        match state_of(next) {
            Ok(state) => chain.push((next, state)),
            Err(SqliteError::ExecutionNotFound(_)) => break,
            Err(error) => return Err(error),
        }
    }
    for (attempt, state) in chain.into_iter().rev() {
        let events = reader.load_history(attempt)?;
        let admitted = events.iter().any(|event| {
            matches!(event, WorkflowEvent::UpdateAdmitted { update_id: id, .. } if *id == update_id)
        });
        if admitted {
            return Ok(Some((events, state)));
        }
    }
    Ok(None)
}

// ── Update-with-start ────────────────────────────────────────────────────────

/// The body of `POST /workflows/{workflow_name}/update-with-start`. It has
/// the fields of the Postgres body.
#[derive(Debug, Deserialize)]
struct SqliteUpdateWithStartBody {
    workflow_id: String,
    #[serde(default)]
    start_input: Option<Value>,
    update_name: String,
    #[serde(default)]
    update_args: Option<Value>,
    #[serde(default)]
    queue: Option<String>,
    #[serde(default)]
    memo: Option<Value>,
    #[serde(default)]
    search_attrs: Option<Value>,
    #[serde(default)]
    execution_timeout_secs: Option<i64>,
    #[serde(default)]
    id_reuse_policy: Option<String>,
    #[serde(default)]
    idempotency_key: Option<String>,
    #[serde(default)]
    wait_for_stage: Option<String>,
    #[serde(default)]
    timeout_secs: Option<u64>,
}

/// `POST /workflows/{workflow_name}/update-with-start`.
///
/// The checks run in the Postgres order. A reserved workflow type is `403`
/// first. Then `terminate_if_running` needs harvest admin, an unknown type
/// is `404`, and a DAG is `400`. A keyed retry then answers its first
/// admission before any check that only a fresh start meets.
///
/// The handler runs in the request, so the answer carries its result: `201`
/// for a fresh run, `200` for an attach. A failed handler is `409` with the
/// ids, and the error in `result`.
///
/// A field that this backend cannot honour is refused by name. An update
/// completes in the request, so `wait_for_stage` takes `completed` only,
/// and `timeout_secs` has nothing to wait for.
///
/// Each outcome after the reserved check writes the Postgres
/// `workflow.update_with_start` row.
async fn update_with_start(
    State(state): State<ApiState>,
    Path(NameParams { workflow_name }): Path<NameParams>,
    session: Option<axum::Extension<Session>>,
    headers: HeaderMap,
    Json(body): Json<SqliteUpdateWithStartBody>,
) -> Result<Response, AutumnError> {
    let caller = Caller::of(&headers, &state);
    let route = audit_route(&state, UPDATE_WITH_START_ROUTE);
    let refusal = crate::api::RefusalAudit {
        idempotency_key: body.idempotency_key.as_deref(),
        ..caller.refusal(OP_WORKFLOW_UPDATE_WITH_START, Some(&workflow_name), &route)
    };
    if let Some(response) =
        crate::api::refuse_reserved_workflow_type(&state.flags, &workflow_name, &refusal).await
    {
        return Ok(response);
    }
    let audit = WriteAudit {
        operation: OP_WORKFLOW_UPDATE_WITH_START,
        route: UPDATE_WITH_START_ROUTE,
        key: body.idempotency_key.as_deref(),
    };
    if body.id_reuse_policy.as_deref() == Some("terminate_if_running")
        && !crate::api::has_harvest_admin_access(
            &state.flags,
            session.map(|axum::Extension(session)| session),
        )
        .await
    {
        let summary = "unauthorized: terminate_if_running requires admin access";
        audit
            .refuse(&state, &headers, &workflow_name, summary)
            .await;
        return Err(AutumnError::unauthorized_msg("authentication required"));
    }
    refuse_unsupported(&[
        ("memo", body.memo.is_some()),
        ("search_attrs", body.search_attrs.is_some()),
        (
            "execution_timeout_secs",
            body.execution_timeout_secs.is_some(),
        ),
        (
            "wait_for_stage",
            body.wait_for_stage
                .as_deref()
                .is_some_and(|stage| stage != "completed"),
        ),
        ("timeout_secs", body.timeout_secs.is_some()),
    ])?;
    let handle = state.handle()?;
    if let Some((summary, error)) =
        plain_workflow_refusal(&handle, &workflow_name, PlainVerb::UpdateWithStart)
    {
        audit
            .refuse(&state, &headers, &workflow_name, summary)
            .await;
        return Err(error);
    }
    let reuse_policy = match crate::api::parse_reuse_policy(body.id_reuse_policy.as_deref()) {
        Ok(policy) => policy,
        Err(error) => {
            let summary = "invalid id_reuse_policy";
            audit
                .refuse(&state, &headers, &workflow_name, summary)
                .await;
            return Err(error);
        }
    };
    // The id of a keyed call derives from its key, so a retry finds its
    // first admission. The Postgres route derives it the same way.
    let update_id = body
        .idempotency_key
        .as_deref()
        .map_or_else(UpdateId::new, |key| {
            UpdateId::from_uuid(uuid::Uuid::new_v5(
                &crate::api::UPDATE_ID_NAMESPACE,
                key.as_bytes(),
            ))
        });
    let request = UpdateWithStartParams {
        workflow_name: workflow_name.clone(),
        workflow_id: body.workflow_id.clone(),
        input: body.start_input.unwrap_or(Value::Null),
        reuse_policy,
        update_name: body.update_name,
        update_input: body.update_args.unwrap_or(Value::Null),
        update_id,
        idempotency_key: body.idempotency_key.clone(),
        queue: body.queue,
        // An API create sheds on load, as on Postgres.
        load_shed: true,
    };
    // This backend never stores a run with a blank id, so no keyed retry
    // can need one.
    if let Err(response) = crate::api::reject_empty_workflow_id(Some(&request.workflow_id)) {
        let summary = "empty workflow_id";
        audit
            .refuse(&state, &headers, &workflow_name, summary)
            .await;
        return Ok(response);
    }
    let result = handle.update_with_start(request).await;
    let row = update_with_start_row(&workflow_name, &result);
    audit.write(&state, &headers, &row).await?;
    Ok(match result {
        Ok(outcome) => update_with_start_reply(&workflow_name, &body.workflow_id, &outcome),
        Err(error) => update_with_start_error(&workflow_name, update_id, error),
    })
}

/// The Postgres answer of an update-with-start that admitted its update.
fn update_with_start_reply(
    workflow_name: &str,
    workflow_id: &str,
    outcome: &UpdateWithStartOutcome,
) -> Response {
    let status = if outcome.started_fresh {
        StatusCode::CREATED
    } else {
        StatusCode::OK
    };
    let update_id = outcome.update_id.to_string();
    let (status, result) = match &outcome.result {
        Some(Ok(output)) => (status, output.clone()),
        Some(Err(error)) => (
            StatusCode::CONFLICT,
            json!({ "update_id": update_id, "error": error }),
        ),
        // A keyed retry whose admission has no result. A terminal run
        // orphans it, as the Postgres poll answers.
        None if autumn_harvest::erase::is_terminal_state(&outcome.state) => (
            StatusCode::CONFLICT,
            json!({
                "update_id": update_id,
                "error_type": "update_orphaned",
                "workflow_state": outcome.state,
                "error": format!("update orphaned: workflow is in {} state", outcome.state),
            }),
        ),
        None => (
            StatusCode::GATEWAY_TIMEOUT,
            json!({ "update_id": update_id, "message": "update did not complete" }),
        ),
    };
    (
        status,
        Json(json!({
            "execution_id": outcome.exec_id.to_string(),
            "workflow_name": workflow_name,
            "workflow_id": workflow_id,
            "state": outcome.state,
            "started_fresh": outcome.started_fresh,
            "update_id": update_id,
            "result": result,
        })),
    )
        .into_response()
}

/// A refused update-with-start as its Postgres answer.
fn update_with_start_error(
    workflow_name: &str,
    update_id: UpdateId,
    error: HarvestSqliteError,
) -> Response {
    let HarvestSqliteError::Sqlite(error) = error else {
        return write_error(error);
    };
    let error = match update_refusal(error, update_id) {
        Ok(response) => return response,
        Err(error) => error,
    };
    match error {
        SqliteError::WorkflowPaused { execution_id } => (
            StatusCode::CONFLICT,
            Json(json!({
                "error": "workflow is paused",
                "execution_id": execution_id.to_string(),
            })),
        )
            .into_response(),
        SqliteError::DeferrableStart {
            feature: "debounce",
            ..
        } => AutumnError::bad_request_msg(format!(
            "workflow '{workflow_name}' has a debounce policy; a fresh start must use \
             POST /workflows/{workflow_name}/start (update-with-start can only attach an \
             update to an existing run for a debounced workflow)"
        ))
        .into_response(),
        other => write_error(HarvestSqliteError::Sqlite(other)),
    }
}
