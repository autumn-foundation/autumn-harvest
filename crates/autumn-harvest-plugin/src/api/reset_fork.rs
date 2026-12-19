//! Workflow reset and fork routes.

use super::audit_list::audit_context;
use super::db_access::{acquire_conn, db_conn_for_execution, db_conn_for_execution_exact};
use super::errors::map_error;
use super::parsing::parse_execution_id;
use super::reserved_names::{RESERVED_WORKFLOW_TYPE, ReservedWorkflowType};
use super::state::HarvestApiState;
use super::workflow_bodies::{ResetErrorResponse, ResetWorkflowQuery, ResetWorkflowResponse};
use autumn_harvest::audit::{
    self, OP_WORKFLOW_FORK, OP_WORKFLOW_RESET, STATUS_FAILED, STATUS_SUCCEEDED, TARGET_WORKFLOW,
};
use autumn_harvest::error::HarvestError;
use autumn_harvest::fork::{ForkEffects, WorkflowForkError, fork_workflow_execution_audited};
use autumn_harvest::fork_plan::request::WorkflowForkRequest;
use autumn_harvest::models::NewAuditRecord;
use autumn_harvest::reset::{
    ResetInvalidPoint, WorkflowResetError, preview_workflow_reset, reset_workflow_execution,
};
use autumn_harvest::reset_plan::WorkflowResetRequest;
use autumn_harvest::schema::{harvest_workflow_executions, harvest_workflow_executions_ext};
use autumn_harvest::types::ExecutionId;
use autumn_web::error::AutumnError;
use autumn_web::reexports::axum;
use axum::extract::rejection::JsonRejection;
use axum::extract::{Path, Query};
use axum::http::StatusCode;
use axum::{Extension, Json};
use diesel::{OptionalExtension, QueryDsl};
use diesel_async::{AsyncPgConnection, RunQueryDsl};
use serde_json::Value;

pub(super) async fn reset_workflow(
    Extension(api_state): Extension<HarvestApiState>,
    Path(id): Path<String>,
    Query(query): Query<ResetWorkflowQuery>,
    headers: axum::http::HeaderMap,
    Json(request): Json<WorkflowResetRequest>,
) -> axum::response::Response {
    use axum::response::IntoResponse as _;

    let (actor, source, request_id) = audit_context(&headers, &api_state);
    let route = "POST /workflows/{id}/reset";

    let exec_id = match parse_execution_id(&id) {
        Ok(eid) => eid,
        Err(e) => {
            if let Ok(pool) = api_state.storage_pool()
                && let Ok(mut conn) = acquire_conn(pool.default_pool()).await
            {
                let ar = NewAuditRecord {
                    actor: &actor,
                    operation: OP_WORKFLOW_RESET,
                    target_type: TARGET_WORKFLOW,
                    target_id: Some(id.as_str()),
                    route_or_command: route,
                    request_id: request_id.as_deref(),
                    idempotency_key: None,
                    status: STATUS_FAILED,
                    error_summary: Some("malformed execution id"),
                    shard_id: None,
                    source: &source,
                };
                let _ = audit::insert_audit(&mut conn, &ar).await;
            }
            return e.into_response();
        }
    };
    // Validate that the caller specified at least one reset anchor.  With both
    // fields defaulting to None/absent, a body such as {"reason":"…"} would
    // silently resolve to event 0 (WorkflowStarted) — an unintentional
    // destructive operation.  The explicit value `reset_to_event_id: 0` is
    // intentional (fork at WorkflowStarted) and is accepted; only the
    // all-absent case is rejected here.
    if request.reset_to_event_id.is_none() && request.reset_point.is_none() {
        return (
            StatusCode::BAD_REQUEST,
            Json(serde_json::json!({
                "error": "one of reset_to_event_id or reset_point must be provided"
            })),
        )
            .into_response();
    }

    let mut conn = match db_conn_for_execution(&api_state, exec_id).await {
        Ok(conn) => conn,
        Err(e) => return e.into_response(),
    };

    // Dry-run previews are read-only: no audit record needed.
    if query.dry_run {
        return match preview_workflow_reset(&mut conn, exec_id, request).await {
            Ok(plan) => (axum::http::StatusCode::OK, Json(plan)).into_response(),
            Err(error) => reset_error_response(error),
        };
    }

    let exec_id_str = exec_id.to_string();
    let runtime = api_state.runtime().ok();
    let registry = runtime.as_ref().map(|r| r.registry().as_ref());

    match reset_workflow_execution(&mut conn, exec_id, request, registry).await {
        Ok(result) => {
            let new_exec_id_str = result.new_exec_id.to_string();
            let ar = NewAuditRecord {
                actor: &actor,
                operation: OP_WORKFLOW_RESET,
                target_type: TARGET_WORKFLOW,
                target_id: Some(exec_id_str.as_str()),
                route_or_command: route,
                request_id: request_id.as_deref(),
                idempotency_key: None,
                status: STATUS_SUCCEEDED,
                error_summary: None,
                shard_id: None,
                source: &source,
            };
            if let Err(audit_err) = audit::insert_audit(&mut conn, &ar).await {
                tracing::error!(error = %audit_err, new_exec_id = %new_exec_id_str, "audit insert failed for workflow.reset");
                return AutumnError::service_unavailable_msg(format!(
                    "audit insert failed: {audit_err}"
                ))
                .into_response();
            }
            (
                axum::http::StatusCode::CREATED,
                Json(ResetWorkflowResponse::from(result)),
            )
                .into_response()
        }
        Err(error) => {
            let err_str = format!("{error:?}");
            let ar = NewAuditRecord {
                actor: &actor,
                operation: OP_WORKFLOW_RESET,
                target_type: TARGET_WORKFLOW,
                target_id: Some(exec_id_str.as_str()),
                route_or_command: route,
                request_id: request_id.as_deref(),
                idempotency_key: None,
                status: STATUS_FAILED,
                error_summary: Some(err_str.as_str()),
                shard_id: None,
                source: &source,
            };
            let _ = audit::insert_audit(&mut conn, &ar).await;
            reset_error_response(error)
        }
    }
}

/// `POST /workflows/{id}/fork` — non-destructive fork of a run.
///
/// The source stays unchanged. The fork defaults to recorded effects, so it
/// never runs an effect for real unless the body sets `"effects": "live"`.
/// Each outcome writes one `workflow.fork` audit row.
pub(super) async fn fork_workflow(
    Extension(api_state): Extension<HarvestApiState>,
    Path(id): Path<String>,
    headers: axum::http::HeaderMap,
    request: Result<Json<WorkflowForkRequest>, JsonRejection>,
) -> axum::response::Response {
    use axum::response::IntoResponse as _;

    let context = audit_context(&headers, &api_state);
    // Before the source shard resolves, a refusal is audited on the default
    // shard, as for a reset.

    let exec_id = match parse_execution_id(&id) {
        Ok(eid) => eid,
        Err(e) => {
            let _ =
                audit_fork_on_default(&api_state, &context, &id, Some("malformed execution id"))
                    .await;
            return e.into_response();
        }
    };
    let exec_id_str = exec_id.to_string();
    // The handler unwraps the body itself, so a rejected body is audited too.
    // The response keeps the status of the extractor.
    let request = match request {
        Ok(Json(request)) => request,
        Err(rejection) => {
            let failure = format!("invalid request body: {}", rejection.body_text());
            let _ = audit_fork_on_default(&api_state, &context, &exec_id_str, Some(&failure)).await;
            return rejection.into_response();
        }
    };
    // Fail closed in the boot window. With no runtime there are no payload
    // codecs, so an override would land in plaintext.
    let runtime = match api_state.runtime() {
        Ok(runtime) => runtime,
        Err(e) => {
            let failure = e.to_string();
            let _ = audit_fork_on_default(&api_state, &context, &exec_id_str, Some(&failure)).await;
            return map_error(e).into_response();
        }
    };
    // The exact resolver never stands the default shard in for the source
    // shard. A source shard that this node has no pool for answers `503`, not a
    // false `404` from the wrong database.
    let mut conn = match db_conn_for_execution_exact(&api_state, exec_id).await {
        Ok(Some(conn)) => conn,
        Ok(None) => {
            let error = HarvestError::NotFound(format!("workflow execution {exec_id_str}"));
            let failure = error.to_string();
            let _ = audit_fork_on_default(&api_state, &context, &exec_id_str, Some(&failure)).await;
            return map_error(error).into_response();
        }
        Err(e) => {
            let failure = e.to_string();
            let _ = audit_fork_on_default(&api_state, &context, &exec_id_str, Some(&failure)).await;
            return e.into_response();
        }
    };
    if let Some(response) = reject_reserved_fork_source(&mut conn, &context, exec_id).await {
        return response;
    }
    if request.effects == ForkEffects::Live
        && let Some(response) =
            reject_inadmissible_fork_callbacks(&api_state, &mut conn, &context, exec_id).await
    {
        return response;
    }
    // The fork commits on the source shard, with its success audit row in
    // the same transaction. A fork leaves its source as it was, so a retry
    // makes another fork. So a failed audit insert must roll the fork back,
    // not report a retryable error for a fork that exists.
    let result = fork_workflow_execution_audited(
        &mut conn,
        exec_id,
        request,
        Some(runtime.registry().as_ref()),
        &fork_audit_record(&context, &exec_id_str, None),
    )
    .await;

    match result {
        Ok(result) => (axum::http::StatusCode::CREATED, Json(result)).into_response(),
        Err(error) => {
            let failure = error.to_string();
            let _ = audit_fork(&mut conn, &context, &exec_id_str, Some(&failure)).await;
            fork_error_response(error)
        }
    }
}

/// Refuse a fork of a run of a reserved workflow type (issue #2972).
///
/// A fork starts a new run of the source type, and the caller can override
/// its input. Only an engine call starts a reserved type. So the route
/// refuses it with `403` and one failed `workflow.fork` audit row.
///
/// Returns the refusal response, or `None` when the fork can go on. A
/// missing source is left to the fork, which refuses it with `404`.
async fn reject_reserved_fork_source(
    conn: &mut AsyncPgConnection,
    context: &(String, String, Option<String>),
    exec_id: ExecutionId,
) -> Option<axum::response::Response> {
    use axum::response::IntoResponse as _;

    let exec_id_str = exec_id.to_string();
    let workflow_name: Option<String> = match harvest_workflow_executions::table
        .find(exec_id.as_uuid())
        .select(harvest_workflow_executions::workflow_name)
        .first(conn)
        .await
        .optional()
    {
        Ok(workflow_name) => workflow_name,
        Err(e) => {
            let error = autumn_harvest::error::database_error(e);
            let failure = error.to_string();
            let _ = audit_fork(conn, context, &exec_id_str, Some(&failure)).await;
            return Some(map_error(error).into_response());
        }
    };
    let refusal = ReservedWorkflowType::check(&workflow_name?)?;
    let _ = audit_fork(conn, context, &exec_id_str, Some(RESERVED_WORKFLOW_TYPE)).await;
    Some(refusal.response())
}

/// Refuse a live fork whose inherited callback targets fail the SSRF policy.
///
/// A live fork sends the completion callbacks of its source. The terminal
/// path checks each target against the current policy and skips a rejected
/// one in silence. So the route checks the targets first and refuses the fork
/// with `422`, as a rerun does. The targets are fixed at start, so the check
/// before the fork transaction sees the targets that the fork copies.
///
/// Returns the refusal response, or `None` when the fork can go on.
async fn reject_inadmissible_fork_callbacks(
    api_state: &HarvestApiState,
    conn: &mut AsyncPgConnection,
    context: &(String, String, Option<String>),
    exec_id: ExecutionId,
) -> Option<axum::response::Response> {
    use axum::response::IntoResponse as _;

    let exec_id_str = exec_id.to_string();
    // A missing source is left to the fork, which refuses it with `404`.
    let stored: Option<Option<Value>> = match harvest_workflow_executions::table
        .find(exec_id.as_uuid())
        .select(harvest_workflow_executions_ext::completion_callbacks)
        .first(conn)
        .await
        .optional()
    {
        Ok(stored) => stored,
        Err(e) => {
            let error = autumn_harvest::error::database_error(e);
            let failure = error.to_string();
            let _ = audit_fork(conn, context, &exec_id_str, Some(&failure)).await;
            return Some(map_error(error).into_response());
        }
    };
    // A source with no callback targets has nothing to check.
    let raw = stored.flatten()?;
    let targets: Vec<autumn_harvest::completion_callback::CallbackTarget> =
        match serde_json::from_value(raw) {
            Ok(targets) => targets,
            Err(e) => {
                let failure = "malformed stored completion_callbacks";
                let _ = audit_fork(conn, context, &exec_id_str, Some(failure)).await;
                return Some(
                    AutumnError::bad_request_msg(format!(
                        "source execution {exec_id} has an unparseable stored \
                     completion_callbacks value ({e}); a live fork cannot send them"
                    ))
                    .into_response(),
                );
            }
        };
    let policy = api_state.completion_callback_ssrf_policy();
    for target in &targets {
        if let Err(rejection) =
            autumn_harvest::completion_callback::validate_target_url(&target.url, &policy)
        {
            let failure = "completion callback target no longer admissible";
            let _ = audit_fork(conn, context, &exec_id_str, Some(failure)).await;
            return Some(
                (
                    StatusCode::UNPROCESSABLE_ENTITY,
                    Json(serde_json::json!({
                        "error": "completion callback target rejected",
                        "url": target.url,
                        "rejection": rejection,
                    })),
                )
                    .into_response(),
            );
        }
    }
    None
}

/// Write one `workflow.fork` audit row on the default shard.
async fn audit_fork_on_default(
    api_state: &HarvestApiState,
    context: &(String, String, Option<String>),
    target_id: &str,
    failure: Option<&str>,
) -> Result<(), String> {
    let pool = api_state.storage_pool().map_err(|e| e.to_string())?;
    let mut conn = acquire_conn(pool.default_pool())
        .await
        .map_err(|e| e.to_string())?;
    audit_fork(&mut conn, context, target_id, failure).await
}

/// Write one `workflow.fork` audit row on `conn`.
///
/// `failure` is the error summary of a refused fork, or `None` on success.
async fn audit_fork(
    conn: &mut AsyncPgConnection,
    context: &(String, String, Option<String>),
    target_id: &str,
    failure: Option<&str>,
) -> Result<(), String> {
    audit::insert_audit(conn, &fork_audit_record(context, target_id, failure))
        .await
        .map(|_| ())
        .map_err(|e| e.to_string())
}

/// The `workflow.fork` audit row of one request.
fn fork_audit_record<'a>(
    (actor, source, request_id): &'a (String, String, Option<String>),
    target_id: &'a str,
    failure: Option<&'a str>,
) -> NewAuditRecord<'a> {
    NewAuditRecord {
        actor,
        operation: OP_WORKFLOW_FORK,
        target_type: TARGET_WORKFLOW,
        target_id: Some(target_id),
        route_or_command: "POST /workflows/{id}/fork",
        request_id: request_id.as_deref(),
        idempotency_key: None,
        status: if failure.is_some() {
            STATUS_FAILED
        } else {
            STATUS_SUCCEEDED
        },
        error_summary: failure,
        shard_id: None,
        source,
    }
}

pub fn fork_error_response(error: WorkflowForkError) -> axum::response::Response {
    use axum::response::IntoResponse as _;

    let status = match error {
        WorkflowForkError::InvalidPoint(invalid) => return reset_invalid_point_response(invalid),
        // A fork is a fresh admission, so a gate answers as it does for a start or a rerun.
        WorkflowForkError::Harvest(HarvestError::AdmissionBlocked { gate_id, reason }) => {
            return (
                axum::http::StatusCode::SERVICE_UNAVAILABLE,
                Json(serde_json::json!({
                    "error": "admission blocked",
                    "gate_id": gate_id,
                    "reason": reason,
                })),
            )
                .into_response();
        }
        WorkflowForkError::Harvest(error) => return map_error(error).into_response(),
        WorkflowForkError::ContinueAsNew | WorkflowForkError::InvalidOverride { .. } => {
            axum::http::StatusCode::BAD_REQUEST
        }
        // As for a rerun: the fork would fail on every worker.
        WorkflowForkError::WorkflowNotRegistered { .. } => axum::http::StatusCode::NOT_FOUND,
        WorkflowForkError::ErasedSource { .. }
        | WorkflowForkError::UnservableEffect { .. }
        | WorkflowForkError::CarriedMutex { .. }
        | WorkflowForkError::WorkflowIdInUse { .. }
        | WorkflowForkError::LineageTooDeep { .. }
        | WorkflowForkError::LineageGap { .. }
        | WorkflowForkError::LineageMalformed { .. }
        | WorkflowForkError::HistoryCapReached { .. }
        | WorkflowForkError::ShardRefused { .. } => axum::http::StatusCode::CONFLICT,
    };
    (
        status,
        Json(ResetErrorResponse {
            message: error.to_string(),
        }),
    )
        .into_response()
}

pub fn reset_error_response(error: WorkflowResetError) -> axum::response::Response {
    use axum::response::IntoResponse as _;

    match error {
        WorkflowResetError::InvalidPoint(invalid) => reset_invalid_point_response(invalid),
        WorkflowResetError::TerminalSource { exec_id, state } => (
            axum::http::StatusCode::CONFLICT,
            Json(ResetErrorResponse {
                message: format!("workflow execution {exec_id} is terminal ({state})"),
            }),
        )
            .into_response(),
        WorkflowResetError::ChildWorkflow { exec_id, parent_id } => (
            axum::http::StatusCode::BAD_REQUEST,
            Json(ResetErrorResponse {
                message: format!(
                    "workflow execution {exec_id} is a child workflow of {parent_id}; reset the root parent in v1"
                ),
            }),
        )
            .into_response(),
        WorkflowResetError::ContinueAsNew => (
            axum::http::StatusCode::BAD_REQUEST,
            Json(ResetErrorResponse {
                message: "continue-as-new histories cannot be reset in v1".to_string(),
            }),
        )
            .into_response(),
        WorkflowResetError::HolderHoldsMutex { exec_id, key } => (
            axum::http::StatusCode::CONFLICT,
            Json(ResetErrorResponse {
                message: format!(
                    "workflow execution {exec_id} holds durable mutex '{key}'; release it before resetting"
                ),
            }),
        )
            .into_response(),
        // Every fork refuses an erased source. DAG retry maps this case to its own message in
        // `dag_retry_reset_error_response`.
        WorkflowResetError::ErasedSource { exec_id } => (
            axum::http::StatusCode::CONFLICT,
            Json(ResetErrorResponse {
                message: format!(
                    "workflow execution {exec_id} had its payloads erased (issue #495); a fork \
                     would resume on tombstones, so start a fresh run instead"
                ),
            }),
        )
            .into_response(),
        // A reset of a fork that could never run one task.
        WorkflowResetError::HistoryCapReached { .. } => (
            axum::http::StatusCode::CONFLICT,
            Json(ResetErrorResponse {
                message: format!("{error}; reset at an earlier point"),
            }),
        )
            .into_response(),
        // A reset of a fork walks its lineage as a fork does.
        WorkflowResetError::ForkLineage { exec_id, reason } => (
            axum::http::StatusCode::CONFLICT,
            Json(ResetErrorResponse {
                message: format!(
                    "the fork lineage of workflow execution {exec_id} cannot be checked for \
                     erasure ({reason}); start a fresh run instead"
                ),
            }),
        )
            .into_response(),
        WorkflowResetError::Harvest(error) => map_error(error).into_response(),
    }
}

fn reset_invalid_point_response(invalid: ResetInvalidPoint) -> axum::response::Response {
    use axum::response::IntoResponse as _;

    (axum::http::StatusCode::BAD_REQUEST, Json(invalid)).into_response()
}
