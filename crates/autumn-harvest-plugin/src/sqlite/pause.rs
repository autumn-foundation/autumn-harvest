//! The pause routes on SQLite.
//!
//! Each route keeps its Postgres path, status codes, body and audit row:
//!
//! - `POST /workflows/{id}/pause` and `/resume`, and their by-id forms.
//! - `POST /activities/{activity_name}/pause` and `/resume`.
//! - `POST /admin/queues/{queue_name}/pause` and `/resume`.
//! - `GET /admin/queues/paused`.
//!
//! The writes need harvest admin, as on Postgres. The list does not.
//!
//! Each file is one shard, as `super::fanout` names it. A queue or
//! activity hold reaches each file, so a slot-mode hold names each slot and
//! the control file. A write that misses a file answers `207`, as a Postgres
//! hold that misses a shard does. The provenance and audit helpers of the
//! Postgres routes build each answer, so the two backends cannot drift on a
//! field that an operator reads.
//!
//! A queue hold holds the activity tasks of the queue. It also holds the
//! decision cycles of each run on it, as a Postgres hold holds its workflow
//! tasks.
//!
//! One rule differs, because a file stores no shard scope. A queue pause
//! with a `shard_id` holds the queue in the file of that shard and stores no
//! scope. So `scope_shard_id` reads `null`.

// An audit route label such as `POST /workflows/{id}/pause` names an axum
// path parameter, not a format argument.
#![allow(clippy::literal_string_with_formatting_args)]

use autumn_harvest::audit::{
    OP_ACTIVITY_PAUSE, OP_ACTIVITY_RESUME, OP_QUEUE_PAUSE, OP_QUEUE_RESUME, OP_WORKFLOW_PAUSE,
    OP_WORKFLOW_RESUME, STATUS_FAILED, STATUS_SUCCEEDED, TARGET_ACTIVITY, TARGET_QUEUE,
    TARGET_WORKFLOW,
};
use autumn_harvest::execution::MAX_PAUSE_REASON_LEN;
use autumn_harvest::telemetry::{ActivityPauseAction, emit_activity_pause_action};
use autumn_harvest::{ExecutionId, HarvestError};
use autumn_web::error::AutumnError;
use autumn_web::reexports::axum;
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
use super::api::{ApiState, by_id_response, map_error, parse_exec, resolve_key};
use super::fanout::{Applied, FanOut, apply_each};
use super::ops::{Audit, audit, audit_row};
use crate::api::{
    HarvestApiState, PauseActivityRequest, PauseQueueRequest, PauseWorkflowRequest,
    ResumeActivityRequest, ResumeQueueRequest,
};

const PAUSE_ROUTE: &str = "POST /workflows/{id}/pause";
const RESUME_ROUTE: &str = "POST /workflows/{id}/resume";
const PAUSE_BY_ID_ROUTE: &str = "POST /workflows/by-id/{workflow_name}/{workflow_id}/pause";
const RESUME_BY_ID_ROUTE: &str = "POST /workflows/by-id/{workflow_name}/{workflow_id}/resume";
const ACTIVITY_PAUSE_ROUTE: &str = "POST /activities/{activity_name}/pause";
const ACTIVITY_RESUME_ROUTE: &str = "POST /activities/{activity_name}/resume";
const QUEUE_PAUSE_ROUTE: &str = "POST /admin/queues/{queue_name}/pause";
const QUEUE_RESUME_ROUTE: &str = "POST /admin/queues/{queue_name}/resume";

/// The pause routes. The writes need harvest admin, as on Postgres.
pub fn routes(flags: &HarvestApiState) -> Router<ApiState> {
    let admin = middleware::from_fn_with_state(flags.clone(), crate::api::require_harvest_admin);
    Router::new()
        .route(
            "/workflows/{id}/pause",
            post(pause_workflow).route_layer(admin.clone()),
        )
        .route(
            "/workflows/{id}/resume",
            post(resume_workflow).route_layer(admin.clone()),
        )
        .route(
            "/workflows/by-id/{workflow_name}/{workflow_id}/pause",
            post(pause_workflow_by_id).route_layer(admin.clone()),
        )
        .route(
            "/workflows/by-id/{workflow_name}/{workflow_id}/resume",
            post(resume_workflow_by_id).route_layer(admin.clone()),
        )
        .route(
            "/activities/{activity_name}/pause",
            post(pause_activity).route_layer(admin.clone()),
        )
        .route(
            "/activities/{activity_name}/resume",
            post(resume_activity).route_layer(admin.clone()),
        )
        .route("/admin/queues/paused", get(list_paused_queues))
        .route(
            "/admin/queues/{queue_name}/pause",
            post(pause_queue).route_layer(admin.clone()),
        )
        .route(
            "/admin/queues/{queue_name}/resume",
            post(resume_queue).route_layer(admin),
        )
}

// ── Path segments ────────────────────────────────────────────────────────────

#[derive(Deserialize)]
struct IdParams {
    id: String,
}

#[derive(Deserialize)]
struct ByIdParams {
    workflow_name: String,
    workflow_id: String,
}

#[derive(Deserialize)]
struct ActivityParams {
    activity_name: String,
}

#[derive(Deserialize)]
struct QueueParams {
    queue_name: String,
}

// ── Workflow pause and resume ────────────────────────────────────────────────

/// `POST /workflows/{id}/pause`.
///
/// The body is optional, as on Postgres. A reason over the cap is a `400`
/// before the call, so each `409` is a real state conflict.
async fn pause_workflow(
    State(state): State<ApiState>,
    Path(IdParams { id }): Path<IdParams>,
    headers: HeaderMap,
    request: Option<Json<PauseWorkflowRequest>>,
) -> Result<Response, AutumnError> {
    let exec = parse_exec(&id)?;
    pause_exec(&state, &headers, exec, request).await
}

/// `POST /workflows/{id}/resume`. A run that is not paused answers `200`
/// with `newly_resumed: false`, as on Postgres.
async fn resume_workflow(
    State(state): State<ApiState>,
    Path(IdParams { id }): Path<IdParams>,
    headers: HeaderMap,
) -> Result<Response, AutumnError> {
    let exec = parse_exec(&id)?;
    resume_exec(&state, &headers, exec).await
}

/// `POST /workflows/by-id/{workflow_name}/{workflow_id}/pause`.
///
/// It resolves the key, then delegates to the execution route. Each answer
/// names the resolved run in `X-Harvest-Execution-Id`. A failed resolution
/// writes one failed audit row, as on Postgres.
async fn pause_workflow_by_id(
    State(state): State<ApiState>,
    Path(ByIdParams {
        workflow_name,
        workflow_id,
    }): Path<ByIdParams>,
    headers: HeaderMap,
    request: Option<Json<PauseWorkflowRequest>>,
) -> Result<Response, AutumnError> {
    let exec = resolve_audited(
        &state,
        &headers,
        OP_WORKFLOW_PAUSE,
        PAUSE_BY_ID_ROUTE,
        (&workflow_name, &workflow_id),
    )
    .await?;
    let out = pause_exec(&state, &headers, exec, request).await;
    Ok(by_id_response(out, exec))
}

/// `POST /workflows/by-id/{workflow_name}/{workflow_id}/resume`.
async fn resume_workflow_by_id(
    State(state): State<ApiState>,
    Path(ByIdParams {
        workflow_name,
        workflow_id,
    }): Path<ByIdParams>,
    headers: HeaderMap,
) -> Result<Response, AutumnError> {
    let exec = resolve_audited(
        &state,
        &headers,
        OP_WORKFLOW_RESUME,
        RESUME_BY_ID_ROUTE,
        (&workflow_name, &workflow_id),
    )
    .await?;
    let out = resume_exec(&state, &headers, exec).await;
    Ok(by_id_response(out, exec))
}

/// Resolve a business key. A failure writes one failed audit row on the
/// `name/id` target, as the Postgres by-id routes do.
pub(super) async fn resolve_audited(
    state: &ApiState,
    headers: &HeaderMap,
    operation: &str,
    route: &str,
    (workflow_name, workflow_id): (&str, &str),
) -> Result<ExecutionId, AutumnError> {
    let resolved = resolve_key(&state.handle()?, workflow_name, workflow_id).await;
    if resolved.is_err() {
        let target = format!("{workflow_name}/{workflow_id}");
        let row = Audit {
            operation,
            target_type: TARGET_WORKFLOW,
            target_id: Some(&target),
            route,
        };
        let summary = Some("business-id resolution failed");
        audit_row(state, headers, &row, STATUS_FAILED, summary, None).await;
    }
    resolved
}

/// Pause `exec` and answer the Postgres `PauseWorkflowResponse`.
///
/// The handle hands the call to the live retry of a failed run. The audit
/// row names the run that the call paused.
async fn pause_exec(
    state: &ApiState,
    headers: &HeaderMap,
    exec: ExecutionId,
    request: Option<Json<PauseWorkflowRequest>>,
) -> Result<Response, AutumnError> {
    let reason = request.and_then(|Json(body)| body.reason);
    if reason
        .as_deref()
        .is_some_and(|reason| reason.chars().count() > MAX_PAUSE_REASON_LEN)
    {
        return Err(AutumnError::bad_request_msg(format!(
            "pause reason exceeds {MAX_PAUSE_REASON_LEN} characters"
        )));
    }
    let handle = state.handle()?;
    let (actor, _, _) = crate::api::audit_context(headers, &state.flags);
    let result = handle.pause_workflow(exec, reason.as_deref(), &actor).await;
    let target = result
        .as_ref()
        .map_or_else(|_| exec.to_string(), |paused| paused.exec_id.to_string());
    let row = Audit {
        operation: OP_WORKFLOW_PAUSE,
        target_type: TARGET_WORKFLOW,
        target_id: Some(&target),
        route: PAUSE_ROUTE,
    };
    audit(
        state,
        headers,
        &row,
        result.as_ref().err().map(ToString::to_string),
    )
    .await;
    let paused = result.map_err(map_error)?;
    let body = json!({
        "ok": true,
        "execution_id": paused.exec_id.to_string(),
        "state": paused.state,
        "reason": paused.reason,
        "actor": paused.actor,
        "newly_paused": paused.newly_paused,
        "paused_at": paused.paused_at,
    });
    Ok((StatusCode::OK, Json(body)).into_response())
}

/// Resume `exec` and answer the Postgres `ResumeWorkflowResponse`.
async fn resume_exec(
    state: &ApiState,
    headers: &HeaderMap,
    exec: ExecutionId,
) -> Result<Response, AutumnError> {
    let handle = state.handle()?;
    let (actor, _, _) = crate::api::audit_context(headers, &state.flags);
    let result = handle.resume_workflow(exec, &actor).await;
    let target = result
        .as_ref()
        .map_or_else(|_| exec.to_string(), |resumed| resumed.exec_id.to_string());
    let row = Audit {
        operation: OP_WORKFLOW_RESUME,
        target_type: TARGET_WORKFLOW,
        target_id: Some(&target),
        route: RESUME_ROUTE,
    };
    audit(
        state,
        headers,
        &row,
        result.as_ref().err().map(ToString::to_string),
    )
    .await;
    let resumed = result.map_err(map_error)?;
    let body = json!({
        "ok": true,
        "execution_id": resumed.exec_id.to_string(),
        "state": resumed.state,
        "actor": resumed.actor,
        "pause_duration_secs": resumed.pause_duration_secs,
        "newly_resumed": resumed.newly_resumed,
    });
    Ok((StatusCode::OK, Json(body)).into_response())
}

// ── Holds ────────────────────────────────────────────────────────────────────

/// One hold route: its operation, its target type and its route label.
struct HoldRoute {
    operation: &'static str,
    target_type: &'static str,
    route: &'static str,
}

impl HoldRoute {
    /// Audit a refused call on the raw `name`, and answer `error`. Each
    /// refusal leaves a row, as on Postgres.
    async fn reject(
        &self,
        state: &ApiState,
        headers: &HeaderMap,
        name: &str,
        error: AutumnError,
        summary: &str,
    ) -> Response {
        self.audit(state, headers, name, STATUS_FAILED, Some(summary), None)
            .await;
        error.into_response()
    }

    /// Write one audit row on the target `name`.
    async fn audit(
        &self,
        state: &ApiState,
        headers: &HeaderMap,
        name: &str,
        status: &str,
        summary: Option<&str>,
        shard_id: Option<i32>,
    ) {
        let row = Audit {
            operation: self.operation,
            target_type: self.target_type,
            target_id: Some(name),
            route: self.route,
        };
        audit_row(state, headers, &row, status, summary, shard_id).await;
    }
}

const QUEUE_PAUSE: HoldRoute = HoldRoute {
    operation: OP_QUEUE_PAUSE,
    target_type: TARGET_QUEUE,
    route: QUEUE_PAUSE_ROUTE,
};
const QUEUE_RESUME: HoldRoute = HoldRoute {
    operation: OP_QUEUE_RESUME,
    target_type: TARGET_QUEUE,
    route: QUEUE_RESUME_ROUTE,
};
const ACTIVITY_PAUSE: HoldRoute = HoldRoute {
    operation: OP_ACTIVITY_PAUSE,
    target_type: TARGET_ACTIVITY,
    route: ACTIVITY_PAUSE_ROUTE,
};
const ACTIVITY_RESUME: HoldRoute = HoldRoute {
    operation: OP_ACTIVITY_RESUME,
    target_type: TARGET_ACTIVITY,
    route: ACTIVITY_RESUME_ROUTE,
};

/// The canonical name that `validated` gives, or the audited Postgres
/// refusal.
// The refusal is a full response, as in the Postgres sibling helpers.
#[allow(clippy::result_large_err)]
async fn checked_name(
    state: &ApiState,
    headers: &HeaderMap,
    hold: &HoldRoute,
    raw: &str,
    validated: Result<String, HarvestError>,
) -> Result<String, Response> {
    match validated {
        Ok(name) => Ok(name),
        Err(error) => {
            let summary = error.to_string();
            let refusal = crate::api::map_error(error);
            Err(hold.reject(state, headers, raw, refusal, &summary).await)
        }
    }
}

/// The files of a queue call: the file of its shard scope, or every file.
/// A shard that no file serves is the Postgres `400`, audited.
// The refusal is a full response, as in the Postgres sibling helpers.
#[allow(clippy::result_large_err)]
async fn queue_targets<'a>(
    state: &'a ApiState,
    headers: &HeaderMap,
    hold: &HoldRoute,
    raw: &str,
    shard_id: Option<i32>,
) -> Result<FanOut<'a>, Response> {
    match super::fanout::write_targets(state, shard_id) {
        Ok(targets) => Ok(targets),
        Err(error) => {
            let summary = format!("{error:?}");
            Err(hold.reject(state, headers, raw, error, &summary).await)
        }
    }
}

/// The answer to a hold write that no file took.
///
/// One file keeps the answer of its error. Several files give the Postgres
/// `500` of a write that failed on every shard.
fn hold_write_failure<T>(applied: Applied<T>, feature: &str, summary: &str) -> Response {
    let targets = applied.targets;
    match applied.failed.into_iter().next() {
        Some((_, error)) if targets == 1 => hold_failure(feature, error, summary),
        _ => AutumnError::internal_server_error_msg(format!("{feature} failed: {summary}"))
            .into_response(),
    }
}

/// The status, `ok` and `status` of a hold answer, as on Postgres. A write
/// that missed a file is a `207`, so an operator never reads it as done.
const fn hold_status(partial: Option<&str>) -> (StatusCode, bool, &'static str) {
    if partial.is_some() {
        (StatusCode::MULTI_STATUS, false, "partial")
    } else {
        (StatusCode::OK, true, "complete")
    }
}

/// The answer of a hold write, with the failures of a partial write.
fn hold_answer(mut body: Value, partial: Option<String>) -> Response {
    let (status_code, ok, status) = hold_status(partial.as_deref());
    if let Some(map) = body.as_object_mut() {
        map.insert("ok".to_owned(), json!(ok));
        map.insert("status".to_owned(), json!(status));
        if let Some(partial) = partial {
            map.insert("partial_failures".to_owned(), Value::String(partial));
        }
    }
    (status_code, Json(body)).into_response()
}

/// The audit status of a hold write that some file took.
const fn audit_status(partial: Option<&str>) -> &'static str {
    if partial.is_some() {
        STATUS_FAILED
    } else {
        STATUS_SUCCEEDED
    }
}

/// The answer to a hold call that the backend could not run.
///
/// A storage failure is the Postgres `500` of a call that failed on every
/// shard. A stopped driver keeps the `503` of every other route.
fn hold_failure(feature: &str, error: HarvestSqliteError, summary: &str) -> Response {
    match error {
        // A store error of the driver reaches a front as a remote `500`.
        HarvestSqliteError::Sqlite(_) | HarvestSqliteError::Remote { status: 500, .. } => {
            AutumnError::internal_server_error_msg(format!("{feature} failed: {summary}"))
                .into_response()
        }
        other => map_error(other).into_response(),
    }
}

/// A body that a hold route reads: empty, or one JSON object.
fn parse_body<T: Default + for<'de> Deserialize<'de>>(body: &Bytes) -> Result<T, String> {
    if body.is_empty() {
        return Ok(T::default());
    }
    serde_json::from_slice(body).map_err(|error| format!("invalid request body: {error}"))
}

/// `POST /admin/queues/{queue_name}/pause`.
///
/// The body needs a reason and refuses an unknown field. A repeat pause is
/// a `200` that keeps the first provenance. Each call writes one audit row.
/// The hold reaches each file of its scope, as the Postgres hold reaches
/// each shard.
async fn pause_queue(
    State(state): State<ApiState>,
    Path(QueueParams { queue_name }): Path<QueueParams>,
    headers: HeaderMap,
    body: Bytes,
) -> Response {
    let hold = &QUEUE_PAUSE;
    let request: PauseQueueRequest = match serde_json::from_slice(&body) {
        Ok(request) => request,
        Err(error) => {
            let summary = format!("invalid request body: {error}");
            let refusal = AutumnError::bad_request_msg(summary.clone());
            return hold
                .reject(&state, &headers, &queue_name, refusal, &summary)
                .await;
        }
    };
    if request.reason.trim().is_empty() {
        let summary = "a queue pause requires a non-empty reason";
        let refusal = AutumnError::bad_request_msg(summary);
        return hold
            .reject(&state, &headers, &queue_name, refusal, summary)
            .await;
    }
    let reason = crate::api::truncate_operator_reason(request.reason.trim());
    let validated = autumn_harvest::queue_pause::validate_queue_name(&queue_name);
    let canonical = match checked_name(&state, &headers, hold, &queue_name, validated).await {
        Ok(canonical) => canonical,
        Err(response) => return response,
    };
    let targets = match queue_targets(&state, &headers, hold, &queue_name, request.shard_id).await {
        Ok(targets) => targets,
        Err(response) => return response,
    };
    let (actor, _, _) = crate::api::audit_context(&headers, &state.flags);
    let (queue, why, who) = (&canonical, &reason, &actor);
    let applied = apply_each(targets, |_, handle| async move {
        handle.pause_queue(queue, why, who).await
    })
    .await;
    let Some(provenance) = crate::api::summarise_pause_provenance(&applied.per_shard) else {
        let summary = applied.summary();
        let context = crate::api::queue_pause_audit_context(Some(&reason), Some(&summary));
        hold.audit(
            &state,
            &headers,
            &canonical,
            STATUS_FAILED,
            context.as_deref(),
            request.shard_id,
        )
        .await;
        return hold_write_failure(applied, "queue pause", &summary);
    };
    let partial = applied.partial();
    // The audit row names the hold in effect, not the request. A repeat
    // pause keeps the first reason, so the request reason holds nothing.
    let context = crate::api::queue_pause_audit_context(
        crate::api::held_holds_audit_reason(&provenance.held_groups).as_deref(),
        partial.as_deref(),
    );
    hold.audit(
        &state,
        &headers,
        &canonical,
        audit_status(partial.as_deref()),
        context.as_deref(),
        request.shard_id,
    )
    .await;
    let newly_paused = applied.per_shard.iter().any(|(_, o)| o.newly_paused);
    let held_task_count: i64 = applied
        .per_shard
        .iter()
        .map(|(_, o)| o.held_task_count)
        .sum();
    let effective = provenance.effective;
    let body = json!({
        "queue_name": canonical,
        "newly_paused": newly_paused,
        "reason": effective.reason,
        "paused_by": effective.paused_by,
        "paused_at": effective.paused_at,
        "scope_shard_id": effective.scope_shard_id,
        "held_task_count": held_task_count,
        "provenance_uniform": provenance.uniform,
        "shards": provenance.shards,
    });
    hold_answer(body, partial)
}

/// `POST /admin/queues/{queue_name}/resume`.
///
/// The body is optional and refuses an unknown field, so a typo never
/// releases a hold. A resume of a queue with no hold is a `200` no-op. The
/// release reaches each file of its scope.
async fn resume_queue(
    State(state): State<ApiState>,
    Path(QueueParams { queue_name }): Path<QueueParams>,
    headers: HeaderMap,
    body: Bytes,
) -> Response {
    let hold = &QUEUE_RESUME;
    let request: ResumeQueueRequest = match parse_body(&body) {
        Ok(request) => request,
        Err(summary) => {
            let refusal = AutumnError::bad_request_msg(summary.clone());
            return hold
                .reject(&state, &headers, &queue_name, refusal, &summary)
                .await;
        }
    };
    let validated = autumn_harvest::queue_pause::validate_queue_name(&queue_name);
    let canonical = match checked_name(&state, &headers, hold, &queue_name, validated).await {
        Ok(canonical) => canonical,
        Err(response) => return response,
    };
    let targets = match queue_targets(&state, &headers, hold, &queue_name, request.shard_id).await {
        Ok(targets) => targets,
        Err(response) => return response,
    };
    let (actor, _, _) = crate::api::audit_context(&headers, &state.flags);
    let (queue, who) = (&canonical, &actor);
    let applied = apply_each(targets, |_, handle| async move {
        handle.resume_queue(queue, who).await
    })
    .await;
    let provenance = crate::api::summarise_resume_provenance(&applied.per_shard);
    if applied.per_shard.is_empty() {
        let summary = applied.summary();
        let context = crate::api::queue_pause_audit_context(None, Some(&summary));
        hold.audit(
            &state,
            &headers,
            &canonical,
            STATUS_FAILED,
            context.as_deref(),
            request.shard_id,
        )
        .await;
        return hold_write_failure(applied, "queue resume", &summary);
    }
    let partial = applied.partial();
    // The resume deletes the hold, so this row keeps what it released.
    let context = crate::api::queue_pause_audit_context(
        crate::api::resume_released_audit_reason(&provenance).as_deref(),
        partial.as_deref(),
    );
    hold.audit(
        &state,
        &headers,
        &canonical,
        audit_status(partial.as_deref()),
        context.as_deref(),
        request.shard_id,
    )
    .await;
    let outcomes = applied.per_shard.iter().map(|(_, outcome)| outcome);
    let body = json!({
        "queue_name": canonical,
        "newly_resumed": outcomes.clone().any(|o| o.newly_resumed),
        "released_task_count": outcomes.clone().map(|o| o.released_task_count).sum::<i64>(),
        "paused_duration_secs": outcomes.map(|o| o.paused_duration_secs).max().unwrap_or(0),
        "released_reason": provenance.released_reason,
        "released_paused_by": provenance.released_paused_by,
        "provenance_uniform": provenance.uniform(),
        "shards": provenance.shards,
    });
    hold_answer(body, partial)
}

/// The paused queues of one file, as a read-only front op. The owner of a
/// slot of another host answers it through the inbox.
#[derive(Debug, Clone, serde::Serialize, serde::Deserialize)]
pub struct ReadPausedQueues {
    /// The shard of the file, which each row names.
    shard: i32,
}

impl ReadPausedQueues {
    /// The read of the file of `shard`.
    pub(super) const fn of(shard: i32) -> Self {
        Self { shard }
    }
}

impl super::front::Forward for ReadPausedQueues {
    type Output = Vec<(i32, autumn_harvest::queue_pause::PausedQueue)>;
    const READ: bool = true;

    /// A missing slot file holds no pause.
    fn absent(&self) -> Result<Self::Output, HarvestSqliteError> {
        Ok(Vec::new())
    }

    async fn apply(self, file: &super::HarvestSqlite) -> Result<Self::Output, HarvestSqliteError> {
        let shard = self.shard;
        let rows = file.list_paused_queues().await?;
        Ok(rows.into_iter().map(|row| (shard, row)).collect())
    }
}

/// `GET /admin/queues/paused`. The entries take the Postgres merge of the
/// rows of each file. A file that cannot be read makes the list `partial`.
async fn list_paused_queues(State(state): State<ApiState>) -> Result<Json<Value>, AutumnError> {
    // A slot of another host answers through its owner. A file that still
    // fails is an unavailable shard.
    let observations =
        super::fanout::observe_owned(&state, |shard| ReadPausedQueues { shard }).await;
    let collected = crate::shard_fanout::collect_fanout_rows(observations);
    let expected = super::fanout::expected(&state);
    Ok(Json(json!({
        "paused_queues": crate::api::merge_paused_queue_rows(collected.rows, &expected),
        "status": collected.status,
        "unavailable_shards": collected.unavailable_shards,
    })))
}

/// `POST /activities/{activity_name}/pause`.
///
/// The body is optional. A missing reason takes the Postgres default. A
/// body `actor` labels the hold, and the audit row keeps the caller. A
/// registered local activity takes no task, so its pause is a `400`. The
/// hold reaches each file.
async fn pause_activity(
    State(state): State<ApiState>,
    Path(ActivityParams { activity_name }): Path<ActivityParams>,
    headers: HeaderMap,
    body: Bytes,
) -> Response {
    let hold = &ACTIVITY_PAUSE;
    let request: PauseActivityRequest = match parse_body(&body) {
        Ok(request) => request,
        Err(summary) => {
            let refusal = AutumnError::bad_request_msg(summary.clone());
            return hold
                .reject(&state, &headers, &activity_name, refusal, &summary)
                .await;
        }
    };
    let reason = crate::api::resolve_activity_pause_reason(request.reason.as_deref());
    let validated = autumn_harvest::activity_pause::validate_activity_name(&activity_name);
    let canonical = match checked_name(&state, &headers, hold, &activity_name, validated).await {
        Ok(canonical) => canonical,
        Err(response) => return response,
    };
    let handle = match state.handle() {
        Ok(handle) => handle,
        Err(error) => return error.into_response(),
    };
    if let Some(summary) =
        crate::api::local_activity_pause_refusal(&handle.catalog().activities, &canonical)
    {
        let refusal = AutumnError::bad_request_msg(summary.clone());
        return hold
            .reject(&state, &headers, &canonical, refusal, &summary)
            .await;
    }
    let (actor, _, _) = crate::api::audit_context(&headers, &state.flags);
    let (paused_by, on_behalf_of) =
        crate::api::resolve_pause_operator_label(request.actor.as_deref(), &actor);
    let targets = super::fanout::files(&state, true);
    let (name, why, who) = (&canonical, &reason, &paused_by);
    let applied = apply_each(targets, |_, handle| async move {
        handle.pause_activity(name, why, who).await
    })
    .await;
    let Some(provenance) = crate::api::summarise_activity_pause_provenance(&applied.per_shard)
    else {
        let summary = applied.summary();
        let context = crate::api::activity_pause_audit_context(
            Some(&reason),
            on_behalf_of.as_deref(),
            Some(&summary),
        );
        hold.audit(
            &state,
            &headers,
            &canonical,
            STATUS_FAILED,
            context.as_deref(),
            None,
        )
        .await;
        return hold_write_failure(applied, "activity pause", &summary);
    };
    let partial = applied.partial();
    let context = crate::api::activity_pause_audit_context(
        crate::api::held_holds_audit_reason(&provenance.held_groups).as_deref(),
        on_behalf_of.as_deref(),
        partial.as_deref(),
    );
    hold.audit(
        &state,
        &headers,
        &canonical,
        audit_status(partial.as_deref()),
        context.as_deref(),
        None,
    )
    .await;
    let newly_paused = applied.per_shard.iter().any(|(_, o)| o.newly_paused);
    record_hold_change(&state, &canonical, ActivityPauseAction::Pause, newly_paused);
    let held_task_count: i64 = applied
        .per_shard
        .iter()
        .map(|(_, o)| o.held_task_count)
        .sum();
    let effective = provenance.effective;
    let body = json!({
        "activity_name": canonical,
        "newly_paused": newly_paused,
        "reason": effective.reason,
        "paused_by": effective.paused_by,
        "paused_at": effective.paused_at,
        "scope_shard_id": effective.scope_shard_id,
        "held_task_count": held_task_count,
        "provenance_uniform": provenance.uniform,
        "shards": provenance.shards,
    });
    hold_answer(body, partial)
}

/// `POST /activities/{activity_name}/resume`.
///
/// The body must be empty or `{}`. A resume stores no provenance, so a
/// field would be dropped. A resume of a type with no hold is a `200`
/// no-op. The release reaches each file.
async fn resume_activity(
    State(state): State<ApiState>,
    Path(ActivityParams { activity_name }): Path<ActivityParams>,
    headers: HeaderMap,
    body: Bytes,
) -> Response {
    let hold = &ACTIVITY_RESUME;
    if let Err(summary) = parse_body::<ResumeActivityRequest>(&body) {
        let refusal = AutumnError::bad_request_msg(summary.clone());
        return hold
            .reject(&state, &headers, &activity_name, refusal, &summary)
            .await;
    }
    let validated = autumn_harvest::activity_pause::validate_activity_name(&activity_name);
    let canonical = match checked_name(&state, &headers, hold, &activity_name, validated).await {
        Ok(canonical) => canonical,
        Err(response) => return response,
    };
    let targets = super::fanout::files(&state, true);
    let name = &canonical;
    let applied = apply_each(targets, |_, handle| async move {
        handle.resume_activity(name).await
    })
    .await;
    if applied.per_shard.is_empty() {
        let summary = applied.summary();
        let context = crate::api::activity_pause_audit_context(None, None, Some(&summary));
        hold.audit(
            &state,
            &headers,
            &canonical,
            STATUS_FAILED,
            context.as_deref(),
            None,
        )
        .await;
        return hold_write_failure(applied, "activity resume", &summary);
    }
    let partial = applied.partial();
    let provenance = crate::api::summarise_activity_resume_provenance(&applied.per_shard);
    let context = crate::api::activity_pause_audit_context(
        provenance.released_audit_reason().as_deref(),
        None,
        partial.as_deref(),
    );
    hold.audit(
        &state,
        &headers,
        &canonical,
        audit_status(partial.as_deref()),
        context.as_deref(),
        None,
    )
    .await;
    let outcomes = applied.per_shard.iter().map(|(_, outcome)| outcome);
    let newly_resumed = outcomes.clone().any(|o| o.newly_resumed);
    record_hold_change(
        &state,
        &canonical,
        ActivityPauseAction::Resume,
        newly_resumed,
    );
    let body = json!({
        "activity_name": canonical,
        "newly_resumed": newly_resumed,
        "released_task_count": outcomes.clone().map(|o| o.released_task_count).sum::<i64>(),
        "paused_duration_secs": outcomes.map(|o| o.paused_duration_secs).max().unwrap_or(0),
        "released_reason": provenance.released_reason,
        "released_paused_by": provenance.released_paused_by,
        "provenance_uniform": provenance.uniform(),
        "shards": provenance.shards,
    });
    hold_answer(body, partial)
}

/// Record `harvest_activity_pause_actions_total` for a hold change, as the
/// Postgres route does.
///
/// `changed_state` is any file that changed its hold, as the answer
/// reports it. The shared rule buckets an unregistered name. With no handle
/// the route records nothing, so the metric never fails a hold.
fn record_hold_change(
    state: &ApiState,
    activity_name: &str,
    action: ActivityPauseAction,
    changed_state: bool,
) {
    if let Ok(handle) = state.handle() {
        let catalog = handle.catalog();
        emit_activity_pause_action(
            catalog.metrics.as_ref(),
            activity_name,
            catalog.activities.contains_key(activity_name),
            action,
            changed_state,
        );
    }
}

#[cfg(test)]
mod tests;
