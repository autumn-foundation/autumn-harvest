//! The fork and rerun routes on SQLite.
//!
//! Each route keeps its Postgres path, status codes, body and audit row:
//!
//! - `POST /workflows/{id}/fork` copies a history prefix of a run to a new
//!   run, and leaves the source as it was.
//! - `POST /workflows/{id}/rerun` starts a new run from the recorded start
//!   parameters of a finished run.
//!
//! Both routes need harvest admin, as on Postgres. The runtime runs each
//! call in one transaction of the single writer. The Postgres bodies and
//! error mappers build each answer, so the two backends cannot drift on a
//! status or a message.
//!
//! The audit store is apart from the Harvest file. So an audit row follows
//! the call, best effort. Postgres writes the fork row in the fork
//! transaction. It answers `500` when the success row of a rerun fails.

// An audit route label such as `POST /workflows/{id}/fork` names an axum
// path parameter, not a format argument.
#![allow(clippy::literal_string_with_formatting_args)]

use autumn_harvest::ExecutionId;
use autumn_harvest::audit::{OP_WORKFLOW_FORK, OP_WORKFLOW_RERUN, TARGET_WORKFLOW};
use autumn_harvest::completion_callback::CallbackTargetsError;
use autumn_harvest::error::HarvestError;
use autumn_harvest::fork_plan::request::WorkflowForkRequest;
use autumn_harvest::fork_plan::{ForkResult, WorkflowForkError, unchecked_key_refusal};
use autumn_harvest::rerun_plan::{RerunOutcome, override_held_refusal, override_unchecked_refusal};
use autumn_harvest::types::ShardId;
use autumn_harvest_sqlite::{SqliteError, SqliteRerunRequest};
use autumn_web::error::AutumnError;
use autumn_web::reexports::axum;
use axum::Json;
use axum::Router;
use axum::body::Bytes;
use axum::extract::rejection::JsonRejection;
use axum::extract::{Path, State};
use axum::http::{HeaderMap, StatusCode};
use axum::middleware;
use axum::response::{IntoResponse, Response};
use axum::routing::post;
use serde::{Deserialize, Serialize};
use serde_json::json;

use super::api::{ApiState, map_error, parse_exec, rejected_callback_target, write_error};
use super::fleet::HarvestFleet;
use super::forwarded::{Refused, on_driver};
use super::front::Forward;
use super::ops::{Audit, AuditOutcome, audit_outcome};
use super::slots::OtherHolder;
use super::{HarvestSqlite, HarvestSqliteError};
use crate::api::{
    HarvestApiState, RESERVED_WORKFLOW_TYPE, RerunWorkflowRequest, RerunWorkflowResponse,
    ReservedWorkflowType, fork_error_response, reject_empty_workflow_id,
};

const FORK_ROUTE: &str = "POST /workflows/{id}/fork";
const RERUN_ROUTE: &str = "POST /workflows/{id}/rerun";

/// The fork and rerun routes. Each one needs harvest admin, as on Postgres.
pub fn routes(flags: &HarvestApiState) -> Router<ApiState> {
    let admin = middleware::from_fn_with_state(flags.clone(), crate::api::require_harvest_admin);
    Router::new()
        .route(
            "/workflows/{id}/fork",
            post(fork_workflow).route_layer(admin.clone()),
        )
        .route(
            "/workflows/{id}/rerun",
            post(rerun_workflow).route_layer(admin),
        )
}

#[derive(Deserialize)]
pub(super) struct IdParams {
    id: String,
}

/// The Postgres not-found error of an unknown source.
fn not_found(exec: ExecutionId) -> HarvestError {
    HarvestError::NotFound(format!("workflow execution {exec}"))
}

/// The audit row of one call: its operation, its route and its target.
struct Trail<'a> {
    state: &'a ApiState,
    headers: &'a HeaderMap,
    operation: &'static str,
    route: &'static str,
}

impl Trail<'_> {
    /// Write one audit row of `outcome` on `target`.
    async fn record(&self, target: &str, outcome: AuditOutcome<'_>) {
        let row = Audit {
            operation: self.operation,
            target_type: TARGET_WORKFLOW,
            target_id: Some(target),
            route: self.route,
        };
        audit_outcome(self.state, self.headers, &row, &outcome).await;
    }

    /// Write one `failed` row with `summary` on `target`, then answer
    /// `response`.
    async fn refuse(&self, target: &str, summary: &str, response: Response) -> Response {
        let outcome = AuditOutcome {
            status: autumn_harvest::audit::STATUS_FAILED,
            summary: Some(summary),
            ..AuditOutcome::default()
        };
        self.record(target, outcome).await;
        response
    }
}

// ── POST /workflows/{id}/fork ────────────────────────────────────────────────

/// The audit summary and the Postgres answer of a failed fork call.
///
/// A refusal reads as the Postgres fork error. An unknown source is the
/// Postgres `NotFound` error.
fn fork_failure(exec: ExecutionId, error: HarvestSqliteError) -> (String, Response) {
    let refusal = match error {
        HarvestSqliteError::Sqlite(SqliteError::StoredCallbackTargets { exec_id, error }) => {
            return stored_targets_refusal(exec_id, error, "a live fork cannot send them");
        }
        HarvestSqliteError::Sqlite(SqliteError::Fork(refusal)) => *refusal,
        HarvestSqliteError::Sqlite(SqliteError::ExecutionNotFound(_)) => {
            WorkflowForkError::Harvest(not_found(exec))
        }
        // A fork is a fresh admission, so a gate answers as on Postgres.
        HarvestSqliteError::Sqlite(SqliteError::AdmissionBlocked { gate_id, reason }) => {
            WorkflowForkError::Harvest(HarvestError::AdmissionBlocked { gate_id, reason })
        }
        error @ HarvestSqliteError::Sqlite(SqliteError::LoadShed { .. }) => {
            return shed_refusal(&error);
        }
        other => return (other.to_string(), map_error(other).into_response()),
    };
    (refusal.to_string(), fork_error_response(refusal))
}

/// The audit summary and the whole Postgres `429` of a shed fork or rerun.
///
/// The owner of a forwarded fork or rerun renders the refusal with no
/// request of its own. So the route layer of the front cannot add the body
/// and `Retry-After` there. This answer carries both.
fn shed_refusal(error: &HarvestSqliteError) -> (String, Response) {
    let HarvestSqliteError::Sqlite(SqliteError::LoadShed {
        queue,
        oldest_pending_age_secs,
        retry_after_secs,
    }) = error
    else {
        return (
            error.to_string(),
            StatusCode::INTERNAL_SERVER_ERROR.into_response(),
        );
    };
    (
        error.to_string(),
        crate::api::load_shed_response(queue, *oldest_pending_age_secs, *retry_after_secs),
    )
}

/// The audit summary and the Postgres answer of a live fork or a rerun
/// that refused the stored callback targets of its source.
///
/// A value that does not decode is `400`, and `consequence` ends its text,
/// as on Postgres. A refused target is the `422` of the start route.
fn stored_targets_refusal(
    exec: ExecutionId,
    error: CallbackTargetsError,
    consequence: &str,
) -> (String, Response) {
    match error {
        CallbackTargetsError::Malformed(message) => (
            "malformed stored completion_callbacks".to_owned(),
            AutumnError::bad_request_msg(format!(
                "source execution {exec} has an unparseable stored completion_callbacks \
                 value ({message}); {consequence}"
            ))
            .into_response(),
        ),
        CallbackTargetsError::Rejected { url, rejection } => (
            "completion callback target no longer admissible".to_owned(),
            rejected_callback_target(&url, &rejection),
        ),
    }
}

/// What the other slot files hold for the caller-chosen key `key` of a new
/// run from the source `exec`, of `workflow_name` under `source_id`.
///
/// The new run lands on the file of its source, whose runtime checks the
/// key itself. So this checks only the other files, as the Postgres fork
/// and rerun fan out over the other shards. The source key, a blank key and
/// an app with no slot mode check nothing here. The runtime answers them.
async fn other_slot_holder(
    state: &ApiState,
    exec: ExecutionId,
    workflow_name: &str,
    source_id: &str,
    key: &str,
) -> OtherHolder {
    if key == source_id || key.trim().is_empty() {
        return OtherHolder::Free;
    }
    let (Some(fleet), Some(control)) = (state.fleet.get(), state.handle.get()) else {
        return OtherHolder::Free;
    };
    super::slots::other_holder(fleet, &control, exec, workflow_name, key).await
}

/// The hash slot of the key `key`, as Postgres names the hash shard of the
/// key in its refusal. The slot of `exec` without slot mode.
fn hash_slot(state: &ApiState, exec: ExecutionId, workflow_name: &str, key: &str) -> ShardId {
    state
        .fleet
        .get()
        .and_then(HarvestFleet::slot_placement)
        .map_or_else(
            || exec.shard(),
            |(router, _)| router.pick_for_new_workflow(workflow_name, key),
        )
}

/// `POST /workflows/{id}/fork`.
///
/// The fork defaults to recorded effects, so it never runs an effect again
/// unless the body sets `"effects": "live"`. Each outcome writes one
/// `workflow.fork` audit row. A live fork sends the completion callbacks of
/// its source, so the runtime checks them first, as the Postgres route
/// does.
async fn fork_workflow(
    State(state): State<ApiState>,
    Path(IdParams { id }): Path<IdParams>,
    headers: HeaderMap,
    request: Result<Json<WorkflowForkRequest>, JsonRejection>,
) -> Response {
    let trail = Trail {
        state: &state,
        headers: &headers,
        operation: OP_WORKFLOW_FORK,
        route: FORK_ROUTE,
    };
    let exec = match parse_exec(&id) {
        Ok(exec) => exec,
        Err(error) => {
            let response = error.into_response();
            return trail.refuse(&id, "malformed execution id", response).await;
        }
    };
    let target = exec.to_string();
    let request = match request {
        Ok(Json(request)) => request,
        Err(rejection) => {
            let summary = format!("invalid request body: {}", rejection.body_text());
            return trail
                .refuse(&target, &summary, rejection.into_response())
                .await;
        }
    };
    let handle = match state.handle() {
        Ok(handle) => handle,
        Err(error) => {
            let summary = error.to_string();
            return trail.refuse(&target, &summary, error.into_response()).await;
        }
    };
    // A fork starts a new run of the source type. So a reserved source type
    // gets `403`. A missing source is left to the fork, which answers `404`.
    // A caller-chosen key is checked in the other slot files. The fork raises
    // that refusal after its own checks, in the Postgres order.
    let mut other_files = None;
    match handle.describe(exec).await {
        Ok(description) => {
            let name = description.summary.workflow_name.value().cloned();
            if let Some(refusal) = name.as_deref().and_then(ReservedWorkflowType::check) {
                let response = refusal.response();
                return trail
                    .refuse(&target, RESERVED_WORKFLOW_TYPE, response)
                    .await;
            }
            let source_id = description.summary.workflow_id.value().cloned();
            if let (Some(name), Some(source_id), Some(key)) =
                (name, source_id, request.workflow_id.as_deref())
            {
                other_files =
                    match other_slot_holder(&state, exec, &name, &source_id, key).await {
                        OtherHolder::Free => None,
                        OtherHolder::Held(_) => Some(KeyRefusal::InUse {
                            workflow_id: key.to_owned(),
                        }),
                        OtherHolder::Unchecked(files) => Some(KeyRefusal::of(
                            unchecked_key_refusal(key, hash_slot(&state, exec, &name, key), &files),
                        )),
                    };
            }
        }
        Err(HarvestSqliteError::Sqlite(SqliteError::ExecutionNotFound(_))) => {}
        Err(error) => {
            let summary = error.to_string();
            let response = map_error(error).into_response();
            return trail.refuse(&target, &summary, response).await;
        }
    }
    let write = ForkRun {
        exec,
        request,
        other_files,
    };
    let refusal = match handle.forward(write).await {
        Ok(Ok(result)) => {
            let outcome = AuditOutcome {
                status: autumn_harvest::audit::STATUS_SUCCEEDED,
                ..AuditOutcome::default()
            };
            trail.record(&target, outcome).await;
            return (StatusCode::CREATED, Json::<ForkResult>(result)).into_response();
        }
        Ok(Err(refused)) => refused.into_parts(),
        Err(error) => fork_failure(exec, error),
    };
    let (summary, response) = refusal;
    trail.refuse(&target, &summary, response).await
}

// ── POST /workflows/{id}/rerun ───────────────────────────────────────────────

/// The audit summary and the Postgres answer of a failed rerun call.
///
/// A source refusal is `409` with the Postgres text. A start that a policy
/// holds is the Postgres `400`. Another start error takes the answer of the
/// start route, as Postgres does.
fn rerun_failure(exec: ExecutionId, error: HarvestSqliteError) -> (String, Response) {
    match error {
        HarvestSqliteError::Sqlite(SqliteError::LoadShed { .. }) => shed_refusal(&error),
        HarvestSqliteError::Sqlite(SqliteError::StoredCallbackTargets { exec_id, error }) => {
            stored_targets_refusal(exec_id, error, "re-run cannot faithfully clone it")
        }
        // Postgres raises a refusal as a configuration error. So its audit
        // row carries the display text of that error.
        HarvestSqliteError::Sqlite(SqliteError::Rerun(text)) => {
            let summary = HarvestError::Config(text.clone()).to_string();
            let response = AutumnError::bad_request_msg(text)
                .with_status(StatusCode::CONFLICT)
                .into_response();
            (summary, response)
        }
        HarvestSqliteError::Sqlite(SqliteError::ExecutionNotFound(_)) => {
            let error = not_found(exec);
            (
                error.to_string(),
                crate::api::map_error(error).into_response(),
            )
        }
        HarvestSqliteError::Sqlite(SqliteError::DeferrableStart { workflow, feature }) => {
            let response = AutumnError::bad_request_msg(format!(
                "workflow '{workflow}' carries a {feature} policy, which defers the start and \
                 returns no execution id; re-run cannot honour its contract. Start it \
                 explicitly via POST /workflows/{workflow}/start instead."
            ))
            .into_response();
            (
                format!("workflow carries a {feature} policy; re-run is unsupported"),
                response,
            )
        }
        HarvestSqliteError::Sqlite(SqliteError::AlreadyExists { .. }) => (
            "target workflow_id already exists".to_owned(),
            write_error(error),
        ),
        // The Postgres audit row names the gate only.
        HarvestSqliteError::Sqlite(SqliteError::AdmissionBlocked { gate_id, .. }) => (
            format!("admission blocked by gate {gate_id}"),
            write_error(error),
        ),
        other => (other.to_string(), write_error(other)),
    }
}

/// The checks of the route before the runtime call. They keep the Postgres
/// order: a reserved type, a registered type, a DAG, then an input override
/// that breaks the schema.
///
/// Returns the audit summary and the answer of a refusal.
fn route_refusal(
    handle: &HarvestSqlite,
    workflow_name: &str,
    input_override: Option<&serde_json::Value>,
) -> Option<(&'static str, Response)> {
    if let Some(refusal) = ReservedWorkflowType::check(workflow_name) {
        return Some((RESERVED_WORKFLOW_TYPE, refusal.response()));
    }
    let is_dag = handle
        .catalog()
        .dags
        .iter()
        .any(|dag| dag.name == workflow_name);
    let registered = handle
        .workflow_names()
        .iter()
        .any(|name| name == workflow_name);
    if !registered && !is_dag {
        let response = AutumnError::not_found_msg(format!(
            "workflow type '{workflow_name}' is not registered on this node"
        ))
        .into_response();
        return Some(("workflow type not registered", response));
    }
    if is_dag {
        let response = AutumnError::bad_request_msg(format!(
            "workflow '{workflow_name}' is a registered DAG; use POST /dags/{workflow_name}/trigger \
             or the DAG retry route instead"
        ))
        .into_response();
        return Some((
            "registered DAG cannot be re-run via workflow route",
            response,
        ));
    }
    // The route checks an override, never the clone. A run that started
    // under an older schema stays re-runnable, as on Postgres.
    if let Some(input) = input_override
        && let Err(violations) = handle.validate_input(workflow_name, input)
    {
        let response = (
            StatusCode::BAD_REQUEST,
            Json(json!({
                "error": "input validation failed",
                "violations": violations,
            })),
        )
            .into_response();
        return Some(("input validation failed", response));
    }
    None
}

/// `POST /workflows/{id}/rerun`.
///
/// The body is optional, so the handler reads raw bytes. An absent `input`
/// clones the source input. An explicit `null` is a real override. A rerun
/// answers `201` with the new run, and never echoes the input. Each outcome
/// writes one `workflow.rerun` audit row on the source id.
async fn rerun_workflow(
    State(state): State<ApiState>,
    Path(IdParams { id }): Path<IdParams>,
    headers: HeaderMap,
    body: Bytes,
) -> Response {
    let trail = Trail {
        state: &state,
        headers: &headers,
        operation: OP_WORKFLOW_RERUN,
        route: RERUN_ROUTE,
    };
    let exec = match parse_exec(&id) {
        Ok(exec) => exec,
        Err(error) => {
            let response = error.into_response();
            return trail.refuse(&id, "malformed execution id", response).await;
        }
    };
    let target = exec.to_string();
    let request: RerunWorkflowRequest = if body.is_empty() {
        RerunWorkflowRequest::default()
    } else {
        match serde_json::from_slice(&body) {
            Ok(request) => request,
            Err(error) => {
                let response = AutumnError::bad_request_msg(format!("invalid JSON body: {error}"))
                    .into_response();
                return trail.refuse(&target, "malformed JSON body", response).await;
            }
        }
    };
    if let Err(response) = reject_empty_workflow_id(request.workflow_id.as_deref()) {
        return trail
            .refuse(&target, "empty workflow_id override", response)
            .await;
    }
    let handle = match state.handle() {
        Ok(handle) => handle,
        Err(error) => return error.into_response(),
    };
    let description = match handle.describe(exec).await {
        Ok(description) => description,
        Err(error) => {
            let (summary, response) = rerun_failure(exec, error);
            return trail.refuse(&target, &summary, response).await;
        }
    };
    let workflow_name = description.summary.workflow_name.value().cloned();
    let input_override = request.input_override();
    let refusal = route_refusal(
        &handle,
        workflow_name.as_deref().unwrap_or_default(),
        input_override.as_ref(),
    );
    if let Some((summary, response)) = refusal {
        return trail.refuse(&target, summary, response).await;
    }
    let source_id = description.summary.workflow_id.value().cloned();
    let other_files_refusal = if let (Some(name), Some(source_id), Some(key)) = (
        workflow_name.as_deref(),
        source_id,
        request.workflow_id.as_deref(),
    ) {
        match other_slot_holder(&state, exec, name, &source_id, key).await {
            OtherHolder::Free => None,
            OtherHolder::Held(holder) => Some(override_held_refusal(key, holder.shard())),
            OtherHolder::Unchecked(files) => Some(override_unchecked_refusal(
                key,
                hash_slot(&state, exec, name, key),
                &files,
            )),
        }
    } else {
        None
    };
    let write = RerunRun {
        exec,
        input_override: input_override.map(|value| Overridden { value }),
        workflow_id_override: request.workflow_id,
        other_files_refusal,
    };
    let result = match handle.forward(write).await {
        Ok(Ok(outcome)) => Ok(outcome),
        Ok(Err(refused)) => Err(refused.into_parts()),
        Err(error) => Err(rerun_failure(exec, error)),
    };
    match result {
        Ok(outcome) => {
            let detail = format!("reran from state {}", outcome.source_prior_state);
            // The row names the shard of the file of the source run.
            let row = AuditOutcome {
                status: autumn_harvest::audit::STATUS_SUCCEEDED,
                summary: Some(&detail),
                shard_id: Some(super::fanout::request_shard(&state)),
                ..AuditOutcome::default()
            };
            trail.record(&target, row).await;
            (StatusCode::CREATED, Json(rerun_response(outcome))).into_response()
        }
        Err((summary, response)) => trail.refuse(&target, &summary, response).await,
    }
}

/// The Postgres `201` body of a rerun.
fn rerun_response(outcome: RerunOutcome) -> RerunWorkflowResponse {
    RerunWorkflowResponse {
        ok: true,
        execution_id: outcome.exec_id.to_string(),
        workflow_name: outcome.workflow_name,
        workflow_id: outcome.workflow_id,
        state: outcome.state,
        reran_from: outcome.reran_from.to_string(),
        source_prior_state: outcome.source_prior_state,
    }
}

// ── Forwarded writes ─────────────────────────────────────────────────────────

/// The refusal of a caller key that another slot file holds, or that the
/// route could not check there.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub enum KeyRefusal {
    InUse { workflow_id: String },
    Refused { message: String },
}

impl KeyRefusal {
    /// The wire form of the fork refusal `error`.
    fn of(error: WorkflowForkError) -> Self {
        match error {
            WorkflowForkError::WorkflowIdInUse { workflow_id } => Self::InUse { workflow_id },
            WorkflowForkError::ShardRefused { message } => Self::Refused { message },
            other => Self::Refused {
                message: other.to_string(),
            },
        }
    }

    /// The fork refusal of this wire form.
    fn into_error(self) -> WorkflowForkError {
        match self {
            Self::InUse { workflow_id } => WorkflowForkError::WorkflowIdInUse { workflow_id },
            Self::Refused { message } => WorkflowForkError::ShardRefused { message },
        }
    }
}

/// A fork of a run. The driver of the file of the source runs it.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ForkRun {
    pub exec: ExecutionId,
    pub request: WorkflowForkRequest,
    pub other_files: Option<KeyRefusal>,
}

impl Forward for ForkRun {
    type Output = Result<ForkResult, Refused>;

    fn exec(&self) -> Option<ExecutionId> {
        Some(self.exec)
    }

    fn output_exec(output: &Self::Output) -> Option<ExecutionId> {
        output.as_ref().ok().map(|result| result.new_exec_id)
    }

    /// The input of the fork, and the output of each activity override.
    fn payload(&self) -> Vec<String> {
        let overrides = (0..self.request.activity_overrides.len())
            .map(|index| format!("/write/request/activity_overrides/{index}/output"));
        std::iter::once("/write/request/input".to_owned())
            .chain(overrides)
            .collect()
    }

    async fn apply(self, file: &HarvestSqlite) -> Result<Self::Output, HarvestSqliteError> {
        let Self {
            exec,
            request,
            other_files,
        } = self;
        let other_files = other_files.map(KeyRefusal::into_error);
        match on_driver(file, move |rt| rt.fork_in_fleet(exec, request, other_files)).await {
            Ok(result) => Ok(Ok(result)),
            Err(error) => Ok(Err(Refused::render(fork_failure(exec, error)).await)),
        }
    }
}

/// An input override of a rerun. A JSON `null` is a real override, so the
/// value has a field of its own.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Overridden {
    pub value: serde_json::Value,
}

/// A rerun of a finished run. The driver of the file of the source runs it.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct RerunRun {
    pub exec: ExecutionId,
    pub input_override: Option<Overridden>,
    pub workflow_id_override: Option<String>,
    pub other_files_refusal: Option<String>,
}

impl Forward for RerunRun {
    type Output = Result<RerunOutcome, Refused>;

    const PAYLOAD: &'static [&'static str] = &["/write/input_override/value"];

    fn exec(&self) -> Option<ExecutionId> {
        Some(self.exec)
    }

    fn output_exec(output: &Self::Output) -> Option<ExecutionId> {
        output.as_ref().ok().map(|outcome| outcome.exec_id)
    }

    async fn apply(self, file: &HarvestSqlite) -> Result<Self::Output, HarvestSqliteError> {
        let Self {
            exec,
            input_override,
            workflow_id_override,
            other_files_refusal,
        } = self;
        let rerun = SqliteRerunRequest {
            input_override: input_override.map(|overridden| overridden.value),
            workflow_id_override,
            other_files_refusal,
        };
        match on_driver(file, move |rt| rt.rerun(exec, rerun)).await {
            Ok(outcome) => Ok(Ok(outcome)),
            Err(error) => Ok(Err(Refused::render(rerun_failure(exec, error)).await)),
        }
    }
}

#[cfg(test)]
mod load_shed_tests {
    use autumn_harvest::ExecutionId;
    use autumn_harvest_sqlite::SqliteError;
    use autumn_web::reexports::axum;

    use super::{HarvestSqliteError, fork_failure, rerun_failure};

    fn shed() -> HarvestSqliteError {
        HarvestSqliteError::Sqlite(SqliteError::LoadShed {
            queue: "default".to_owned(),
            oldest_pending_age_secs: 120,
            retry_after_secs: 7,
        })
    }

    /// The owner of a forwarded fork or rerun renders the refusal with no
    /// request of its own. So a shed refusal renders the whole Postgres
    /// `429` there, with its body and `Retry-After`.
    #[tokio::test]
    async fn a_shed_fork_and_rerun_render_the_whole_load_shed_answer() {
        let exec = ExecutionId::new();
        for (what, (summary, response)) in [
            ("fork", fork_failure(exec, shed())),
            ("rerun", rerun_failure(exec, shed())),
        ] {
            assert_eq!(summary, shed().to_string(), "{what}");
            assert_eq!(response.status().as_u16(), 429, "{what}");
            assert_eq!(
                response
                    .headers()
                    .get(axum::http::header::RETRY_AFTER)
                    .and_then(|value| value.to_str().ok()),
                Some("7"),
                "{what}"
            );
            let bytes = axum::body::to_bytes(response.into_body(), usize::MAX)
                .await
                .expect("a body");
            let body: serde_json::Value = serde_json::from_slice(&bytes).expect("JSON");
            assert_eq!(body["error"], "load shed", "{what}");
            assert_eq!(body["retry_after_secs"], 7, "{what}");
        }
    }
}
