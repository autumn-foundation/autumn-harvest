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
use serde::{Deserialize, Serialize};
use serde_json::json;

use super::api::{ApiState, map_error, parse_exec};
use super::forwarded::{Refused, on_driver};
use super::front::Forward;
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
        let write = ResetRun::plan(exec, request, ResetForm::Workflow);
        return match settle(&handle, write, ResetForm::Workflow).await {
            Ok(ResetAnswer::Plan(plan)) => (StatusCode::OK, Json(plan)).into_response(),
            Ok(ResetAnswer::Reset(result)) => (StatusCode::OK, Json(result)).into_response(),
            Err(refused) => refused.1,
        };
    }
    let target = exec.to_string();
    let row = reset_row(&target);
    let write = ResetRun::reset(exec, request, ResetForm::Workflow);
    match settle(&handle, write, ResetForm::Workflow).await {
        Ok(ResetAnswer::Reset(result)) => {
            audit_reset(&state, &headers, &row, succeeded()).await;
            (
                StatusCode::CREATED,
                Json(ResetWorkflowResponse::from(result)),
            )
                .into_response()
        }
        Ok(ResetAnswer::Plan(plan)) => (StatusCode::OK, Json(plan)).into_response(),
        Err(refused) => {
            let (summary, response) = *refused;
            audit_reset(&state, &headers, &row, failed(Some(&summary))).await;
            response
        }
    }
}

/// Reset `exec` for the reset form of the run page. Return the new run, or
/// the refusal as its audit summary and its JSON answer.
pub(super) async fn reset_from_form(
    handle: &HarvestSqlite,
    exec: ExecutionId,
    request: WorkflowResetRequest,
) -> Result<ExecutionId, Box<(String, Response)>> {
    let write = ResetRun::reset(exec, request, ResetForm::Workflow);
    match settle(handle, write, ResetForm::Workflow).await? {
        ResetAnswer::Reset(result) => Ok(result.new_exec_id),
        ResetAnswer::Plan(_) => Err(Box::new((
            "the reset returned a plan".to_owned(),
            StatusCode::INTERNAL_SERVER_ERROR.into_response(),
        ))),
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
    let surface = RetrySurface {
        route: DAG_RETRY_ROUTE,
        source: None,
    };
    match retry_inner(&state, &dag_name, &run_exec_id, &headers, request, surface).await {
        Ok(response) => {
            let status = if response.dry_run {
                StatusCode::OK
            } else {
                StatusCode::CREATED
            };
            (status, Json(response)).into_response()
        }
        Err(failure) => match *failure {
            RetryFailure::Failure(failure) => failure.into_http_response(),
            RetryFailure::Answer(_, response) => response,
        },
    }
}

/// A failed DAG run retry: a refusal of the route, or the audit summary and
/// the answer that the driver of the file rendered.
pub(super) enum RetryFailure {
    Failure(DagRetryFailure),
    Answer(String, Response),
}

impl RetryFailure {
    /// The failure in the shape that the Vantage retry page reads.
    ///
    /// A rendered answer keeps its status and its summary.
    pub(super) fn into_failure(self) -> DagRetryFailure {
        match self {
            Self::Failure(failure) => failure,
            Self::Answer(summary, response) => DagRetryFailure::Other(
                AutumnError::bad_request_msg(summary).with_status(response.status()),
            ),
        }
    }
}

/// The audit route and source of one retry caller. The Vantage page names
/// its own route and the source `ui`, as on Postgres.
#[derive(Debug, Clone, Copy)]
pub(super) struct RetrySurface<'a> {
    pub(super) route: &'a str,
    pub(super) source: Option<&'a str>,
}

impl From<DagRetryFailure> for Box<RetryFailure> {
    fn from(failure: DagRetryFailure) -> Self {
        Self::new(RetryFailure::Failure(failure))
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
pub(super) async fn retry_inner(
    state: &ApiState,
    dag_name: &str,
    run_exec_id: &str,
    headers: &HeaderMap,
    request: DagRetryRequest,
    surface: RetrySurface<'_>,
) -> Result<DagRetryResponse, Box<RetryFailure>> {
    let DagRetryRequest {
        from_nodes,
        reason,
        operator_id,
        dry_run,
    } = request;
    if reason.trim().is_empty() || operator_id.trim().is_empty() {
        return Err(DagRetryFailure::BadRequest(
            "`reason` and `operator_id` are required".to_string(),
        )
        .into());
    }
    let handle = state.handle().map_err(DagRetryFailure::Other)?;
    let Some(dag) = handle
        .catalog()
        .dags
        .iter()
        .find(|dag| dag.name == dag_name)
        .cloned()
    else {
        return Err(
            DagRetryFailure::NotFound(format!("DAG '{dag_name}' is not registered")).into(),
        );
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
        let write = ResetRun::plan(exec, reset, ResetForm::DagRetry);
        settle(&handle, write, ResetForm::DagRetry)
            .await
            .map_err(|refused| {
                let (summary, response) = *refused;
                Box::new(RetryFailure::Answer(summary, response))
            })?;
        return Ok(retry_response(dag_name, exec, plan, None));
    }
    // `operator_id` names the actor of an anonymous call, as on Postgres.
    let (header_actor, _, _) = crate::api::audit_context(headers, &state.flags);
    let actor = (header_actor == "anonymous").then(|| operator_id.trim().to_string());
    let row = Audit {
        operation: OP_DAG_RETRY,
        target_type: TARGET_DAG,
        target_id: Some(dag_name),
        route: surface.route,
    };
    // One file is one shard, so the row names shard `0`, as each hold row
    // of this backend does.
    let shard_id = Some(0);
    let write = ResetRun::reset(exec, reset, ResetForm::DagRetry);
    match settle(&handle, write, ResetForm::DagRetry).await {
        Ok(ResetAnswer::Plan(_)) => Err(DagRetryFailure::Other(
            AutumnError::internal_server_error_msg("the driver answered a plan to a reset"),
        )
        .into()),
        Ok(ResetAnswer::Reset(result)) => {
            let outcome = AuditOutcome {
                shard_id,
                actor: actor.as_deref(),
                source: surface.source,
                ..succeeded()
            };
            audit_reset(state, headers, &row, outcome).await;
            Ok(retry_response(dag_name, exec, plan, Some(&result)))
        }
        Err(refused) => {
            let (summary, response) = *refused;
            let outcome = AuditOutcome {
                shard_id,
                actor: actor.as_deref(),
                source: surface.source,
                ..failed(Some(&summary))
            };
            audit_reset(state, headers, &row, outcome).await;
            Err(Box::new(RetryFailure::Answer(summary, response)))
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

// ── Forwarded writes ─────────────────────────────────────────────────────────

/// The route that renders a refused reset.
#[derive(Debug, Clone, Copy, Serialize, Deserialize)]
pub enum ResetForm {
    /// `POST /workflows/{id}/reset`.
    Workflow,
    /// `POST /dags/{dag_name}/runs/{run_exec_id}/retry`.
    DagRetry,
}

impl ResetForm {
    /// The audit summary and the answer of the failed reset call `error`.
    fn refusal(self, error: HarvestSqliteError) -> (String, Response) {
        let summary = failure_summary(&error);
        let response = match self {
            Self::Workflow => reset_failure(error),
            Self::DagRetry => retry_failure(error).into_http_response(),
        };
        (summary, response)
    }
}

/// What a reset call gave.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub enum ResetAnswer {
    /// The plan of a dry run, in its JSON form.
    Plan(serde_json::Value),
    /// The new run of a reset.
    Reset(ResetResult),
}

/// A reset of a run, or its plan. A plan seals an overdue run, so it
/// writes too. The driver of the file renders a refusal for `form`.
///
/// The request keeps `allow_terminal_source` off the wire, so a body can
/// never set it. Only a DAG retry sets it, and the op carries it apart.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ResetRun {
    pub exec: ExecutionId,
    pub request: WorkflowResetRequest,
    pub allow_terminal_source: bool,
    pub plan_only: bool,
    pub form: ResetForm,
}

impl ResetRun {
    const fn plan(exec: ExecutionId, request: WorkflowResetRequest, form: ResetForm) -> Self {
        Self {
            exec,
            allow_terminal_source: request.allow_terminal_source,
            request,
            plan_only: true,
            form,
        }
    }

    const fn reset(exec: ExecutionId, request: WorkflowResetRequest, form: ResetForm) -> Self {
        Self {
            exec,
            allow_terminal_source: request.allow_terminal_source,
            request,
            plan_only: false,
            form,
        }
    }
}

impl Forward for ResetRun {
    type Output = Result<ResetAnswer, Refused>;

    fn exec(&self) -> Option<ExecutionId> {
        Some(self.exec)
    }

    fn output_exec(output: &Self::Output) -> Option<ExecutionId> {
        match output {
            Ok(ResetAnswer::Reset(result)) => Some(result.new_exec_id),
            _ => None,
        }
    }

    async fn apply(self, file: &HarvestSqlite) -> Result<Self::Output, HarvestSqliteError> {
        let Self {
            exec,
            mut request,
            allow_terminal_source,
            plan_only,
            form,
        } = self;
        request.allow_terminal_source = allow_terminal_source;
        let answer = if plan_only {
            on_driver(file, move |rt| rt.preview_reset(exec, request))
                .await
                .and_then(|plan| {
                    serde_json::to_value(plan).map_err(|error| HarvestSqliteError::Remote {
                        status: 500,
                        message: format!("a reset plan has no JSON form: {error}"),
                    })
                })
                .map(ResetAnswer::Plan)
        } else {
            on_driver(file, move |rt| rt.reset(exec, request))
                .await
                .map(ResetAnswer::Reset)
        };
        Ok(match answer {
            Ok(answer) => Ok(answer),
            Err(error) => Err(Refused::render(form.refusal(error)).await),
        })
    }
}

/// Run the reset call `write` on the driver of the file of `handle`. A
/// refusal is its audit summary and its answer. A front renders a refusal
/// of the inbox for `form`.
async fn settle(
    handle: &HarvestSqlite,
    write: ResetRun,
    form: ResetForm,
) -> Result<ResetAnswer, Box<(String, Response)>> {
    match handle.forward(write).await {
        Ok(Ok(answer)) => Ok(answer),
        Ok(Err(refused)) => Err(Box::new(refused.into_parts())),
        Err(error) => Err(Box::new(form.refusal(error))),
    }
}
