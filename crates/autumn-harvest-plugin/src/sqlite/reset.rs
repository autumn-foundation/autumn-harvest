//! The reset and DAG run retry routes on SQLite.
//!
//! Each route keeps its Postgres path, status codes, body and audit row:
//!
//! - `POST /workflows/{id}/reset`, with `?dry_run=true` for a plan.
//! - `POST /dags/{dag_name}/runs/{run_exec_id}/retry`.
//!
//! The runtime resets the run in one transaction of the single writer. The
//! Postgres error mappers build each refusal, so the two backends cannot
//! drift on a status or a message.
//!
//! The audit store is apart from the Harvest file. So an audit row follows
//! the reset, best effort. Postgres writes the row in the reset transaction
//! and answers `503` when that write fails.

// An audit route label such as `POST /workflows/{id}/reset` names an axum
// path parameter, not a format argument.
#![allow(clippy::literal_string_with_formatting_args)]

use autumn_harvest::audit::{OP_DAG_RETRY, OP_WORKFLOW_RESET, TARGET_DAG, TARGET_WORKFLOW};
use autumn_harvest::reset_plan::{ResetResult, ResetSignalReapplyPolicy, WorkflowResetRequest};
use autumn_harvest::{ExecutionId, erase};
use autumn_harvest_sqlite::SqliteError;
use autumn_web::error::AutumnError;
use autumn_web::reexports::axum;
use axum::Json;
use axum::Router;
use axum::extract::{Path, Query, State};
use axum::http::{HeaderMap, StatusCode};
use axum::response::{IntoResponse, Response};
use axum::routing::post;
use serde::Deserialize;
use serde_json::json;

use super::api::{ApiState, map_error, parse_exec};
use super::ops::{Audit, AuditOutcome, audit_outcome};
use super::{HarvestSqlite, HarvestSqliteError};
use crate::api::{
    DagRetryFailure, DagRetryRequest, DagRetryResponse, ResetWorkflowQuery, ResetWorkflowResponse,
    reset_error_response,
};

const RESET_ROUTE: &str = "POST /workflows/{id}/reset";
const DAG_RETRY_ROUTE: &str = "POST /dags/{dag_name}/runs/{run_exec_id}/retry";

/// The Postgres status of a failed reset call.
fn reset_failure(error: HarvestSqliteError) -> Response {
    match error {
        HarvestSqliteError::Sqlite(SqliteError::Reset(refusal)) => reset_error_response(refusal),
        other => map_error(other).into_response(),
    }
}

/// The audit summary of a failed reset. A refusal reads as its `Debug`
/// form, as on Postgres.
fn failure_summary(error: &HarvestSqliteError) -> String {
    match error {
        HarvestSqliteError::Sqlite(SqliteError::Reset(refusal)) => format!("{refusal:?}"),
        other => other.to_string(),
    }
}

/// Run a reset call on the driver. A storage error and a refusal are both
/// the error.
async fn on_driver<T: Send + 'static>(
    handle: &HarvestSqlite,
    job: impl FnOnce(&mut autumn_harvest_sqlite::SqliteRuntime) -> Result<T, SqliteError>
    + Send
    + 'static,
) -> Result<T, HarvestSqliteError> {
    Ok(handle.run(job).await??)
}

/// One audit row of a reset or a retry.
async fn audit_reset(
    state: &ApiState,
    headers: &HeaderMap,
    row: &Audit<'_>,
    outcome: AuditOutcome<'_>,
) {
    audit_outcome(state, headers, row, &outcome).await;
}

/// The reset route. It has no admin layer, as on Postgres. The #1802 gate
/// of the caller covers it.
pub fn routes() -> Router<ApiState> {
    Router::new().route("/workflows/{id}/reset", post(reset_workflow))
}

// ── POST /workflows/{id}/reset ───────────────────────────────────────────────

#[derive(Deserialize)]
pub(super) struct IdParams {
    id: String,
}

/// `POST /workflows/{id}/reset`.
///
/// A body with no anchor is a `400`, so a body such as `{"reason": ".."}`
/// never resets to event `0` by accident. A dry run returns the plan and
/// writes no audit row. A reset answers `201`.
async fn reset_workflow(
    State(state): State<ApiState>,
    Path(IdParams { id }): Path<IdParams>,
    Query(query): Query<ResetWorkflowQuery>,
    headers: HeaderMap,
    Json(request): Json<WorkflowResetRequest>,
) -> Response {
    let exec = match parse_exec(&id) {
        Ok(exec) => exec,
        Err(error) => {
            let row = reset_row(&id);
            let outcome = failed(Some("malformed execution id"));
            audit_reset(&state, &headers, &row, outcome).await;
            return error.into_response();
        }
    };
    if request.reset_to_event_id.is_none() && request.reset_point.is_none() {
        return (
            StatusCode::BAD_REQUEST,
            Json(json!({
                "error": "one of reset_to_event_id or reset_point must be provided"
            })),
        )
            .into_response();
    }
    let handle = match state.handle() {
        Ok(handle) => handle,
        Err(error) => return error.into_response(),
    };
    if query.dry_run {
        return match on_driver(&handle, move |rt| rt.preview_reset(exec, request)).await {
            Ok(plan) => (StatusCode::OK, Json(plan)).into_response(),
            Err(error) => reset_failure(error),
        };
    }
    let target = exec.to_string();
    let row = reset_row(&target);
    match on_driver(&handle, move |rt| rt.reset(exec, request)).await {
        Ok(result) => {
            audit_reset(&state, &headers, &row, succeeded()).await;
            (
                StatusCode::CREATED,
                Json(ResetWorkflowResponse::from(result)),
            )
                .into_response()
        }
        Err(error) => {
            let summary = failure_summary(&error);
            audit_reset(&state, &headers, &row, failed(Some(&summary))).await;
            reset_failure(error)
        }
    }
}

const fn reset_row(target: &str) -> Audit<'_> {
    Audit {
        operation: OP_WORKFLOW_RESET,
        target_type: TARGET_WORKFLOW,
        target_id: Some(target),
        route: RESET_ROUTE,
    }
}

fn succeeded<'a>() -> AuditOutcome<'a> {
    AuditOutcome {
        status: autumn_harvest::audit::STATUS_SUCCEEDED,
        ..AuditOutcome::default()
    }
}

fn failed(summary: Option<&str>) -> AuditOutcome<'_> {
    AuditOutcome {
        status: autumn_harvest::audit::STATUS_FAILED,
        summary,
        ..AuditOutcome::default()
    }
}

// ── POST /dags/{dag_name}/runs/{run_exec_id}/retry ───────────────────────────

#[derive(Deserialize)]
pub(super) struct RunParams {
    dag_name: String,
    run_exec_id: String,
}

/// `POST /dags/{dag_name}/runs/{run_exec_id}/retry`.
///
/// A retry resets a failed DAG run to the cut before the named nodes, as
/// `retry_dag_run_inner` does on Postgres. A dry run answers `200` with the
/// plan. A retry answers `201` with the new run.
pub(super) async fn retry_dag_run(
    State(state): State<ApiState>,
    Path(RunParams {
        dag_name,
        run_exec_id,
    }): Path<RunParams>,
    headers: HeaderMap,
    Json(request): Json<DagRetryRequest>,
) -> Response {
    match retry_inner(&state, &dag_name, &run_exec_id, &headers, request).await {
        Ok(response) => {
            let status = if response.dry_run {
                StatusCode::OK
            } else {
                StatusCode::CREATED
            };
            (status, Json(response)).into_response()
        }
        Err(failure) => failure.into_http_response(),
    }
}

/// The source checks of a DAG run retry, in the Postgres order.
///
/// Only a `FAILED`, `CANCELLED` or `TIMED_OUT` run retries. A run whose
/// input is erased does not, because its carried node outputs are
/// tombstones.
fn check_retry_source(
    description: &autumn_harvest_sqlite::ExecutionDescription,
    exec: ExecutionId,
    dag_name: &str,
) -> Result<(), DagRetryFailure> {
    let summary = &description.summary;
    if summary.workflow_name.value().map(String::as_str) != Some(dag_name) {
        return Err(DagRetryFailure::NotFound(format!(
            "execution {exec} is not a run of DAG '{dag_name}'"
        )));
    }
    match summary.state.value().map_or("", String::as_str) {
        "FAILED" | "CANCELLED" | "TIMED_OUT" => {}
        "COMPLETED" => {
            return Err(DagRetryFailure::StateConflict(
                "DAG run succeeded; use the schedule trigger-now / start endpoint for a fresh run"
                    .to_string(),
            ));
        }
        "RUNNING" | "SUSPENDED" => {
            return Err(DagRetryFailure::StateConflict(
                "DAG run is still running; cancel it first, then retry".to_string(),
            ));
        }
        other => {
            return Err(DagRetryFailure::StateConflict(format!(
                "DAG run is in state {other}; cannot retry"
            )));
        }
    }
    let erased = description
        .input_json
        .value()
        .and_then(|input| serde_json::from_str(input).ok())
        .is_some_and(|input| erase::execution_input_is_erased(&input));
    if erased {
        return Err(DagRetryFailure::StateConflict(
            "DAG run's payloads were erased (issue #495), so whether it already compensated \
             cannot be determined and its carried-over node outputs are tombstones; retrying \
             would resume on unreadable state — start a fresh DAG run instead"
                .to_string(),
        ));
    }
    Ok(())
}

/// The flow of a DAG run retry. Only the reset call writes an audit row, as
/// on Postgres.
async fn retry_inner(
    state: &ApiState,
    dag_name: &str,
    run_exec_id: &str,
    headers: &HeaderMap,
    request: DagRetryRequest,
) -> Result<DagRetryResponse, DagRetryFailure> {
    let DagRetryRequest {
        from_nodes,
        reason,
        operator_id,
        dry_run,
    } = request;
    if reason.trim().is_empty() || operator_id.trim().is_empty() {
        return Err(DagRetryFailure::BadRequest(
            "`reason` and `operator_id` are required".to_string(),
        ));
    }
    let handle = state.handle().map_err(DagRetryFailure::Other)?;
    let Some(dag) = handle
        .catalog()
        .dags
        .iter()
        .find(|dag| dag.name == dag_name)
        .cloned()
    else {
        return Err(DagRetryFailure::NotFound(format!(
            "DAG '{dag_name}' is not registered"
        )));
    };
    let definition = dag.build_definition().map_err(|error| {
        DagRetryFailure::Other(AutumnError::internal_server_error_msg(error.to_string()))
    })?;
    let exec = parse_exec(run_exec_id).map_err(DagRetryFailure::Other)?;
    let other = |error: HarvestSqliteError| DagRetryFailure::Other(map_error(error));
    let description = handle.describe(exec).await.map_err(other)?;
    check_retry_source(&description, exec, dag_name)?;
    let events = handle.history(exec).await.map_err(other)?;
    let plan = crate::dag_retry::resolve_retry_plan(&definition, &events, &from_nodes)
        .map_err(DagRetryFailure::Resolve)?;
    let reset = WorkflowResetRequest {
        reset_to_event_id: Some(plan.reset_to_event_id),
        reset_point: None,
        reason: format!(
            "{} | dag_retry: nodes=[{}]",
            reason.trim(),
            from_nodes.join(",")
        ),
        operator_id: operator_id.trim().to_string(),
        signal_reapply: ResetSignalReapplyPolicy::default(),
        allow_terminal_source: true,
    };
    if dry_run {
        on_driver(&handle, move |rt| rt.preview_reset(exec, reset))
            .await
            .map_err(retry_failure)?;
        return Ok(retry_response(dag_name, exec, plan, None));
    }
    // `operator_id` names the actor of an anonymous call, as on Postgres.
    let (header_actor, _, _) = crate::api::audit_context(headers, &state.flags);
    let actor = (header_actor == "anonymous").then(|| operator_id.trim().to_string());
    let row = Audit {
        operation: OP_DAG_RETRY,
        target_type: TARGET_DAG,
        target_id: Some(dag_name),
        route: DAG_RETRY_ROUTE,
    };
    // One file is one shard, so the row names shard `0`, as each hold row
    // of this backend does.
    let shard_id = Some(0);
    match on_driver(&handle, move |rt| rt.reset(exec, reset)).await {
        Ok(result) => {
            let outcome = AuditOutcome {
                shard_id,
                actor: actor.as_deref(),
                ..succeeded()
            };
            audit_reset(state, headers, &row, outcome).await;
            Ok(retry_response(dag_name, exec, plan, Some(&result)))
        }
        Err(error) => {
            let summary = failure_summary(&error);
            let outcome = AuditOutcome {
                shard_id,
                actor: actor.as_deref(),
                ..failed(Some(&summary))
            };
            audit_reset(state, headers, &row, outcome).await;
            Err(retry_failure(error))
        }
    }
}

/// The DAG retry failure of a failed reset call.
fn retry_failure(error: HarvestSqliteError) -> DagRetryFailure {
    match error {
        HarvestSqliteError::Sqlite(SqliteError::Reset(refusal)) => DagRetryFailure::Reset(refusal),
        other => DagRetryFailure::Other(map_error(other)),
    }
}

/// The answer of a DAG retry. A dry run has no `result`, so it names no new
/// run and takes the event id of the plan.
fn retry_response(
    dag_name: &str,
    exec: ExecutionId,
    plan: crate::dag_retry::DagRetryPlan,
    result: Option<&ResetResult>,
) -> DagRetryResponse {
    DagRetryResponse {
        dry_run: result.is_none(),
        dag_name: dag_name.to_string(),
        source_run_exec_id: exec.to_string(),
        reset_to_event_id: result.map_or(plan.reset_to_event_id, |r| r.reset_to_event_id),
        nodes_to_re_execute: plan.nodes_to_re_execute,
        nodes_carried_over: plan.nodes_carried_over,
        new_run_exec_id: result.map(|r| r.new_exec_id.to_string()),
        events_carried_over: result.map(|r| r.events_carried_over),
    }
}
