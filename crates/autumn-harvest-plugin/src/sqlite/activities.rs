//! The activity routes on SQLite.
//!
//! Each route keeps its Postgres path, status codes, body and audit row:
//!
//! - `GET /activities` and `GET /activities/{activity_name}`.
//! - `POST /activities/external/{token}/complete`, `/fail` and `/heartbeat`.
//! - `GET /admin/external-handoffs` and `GET /admin/external-handoffs/{token}`.
//! - `POST /workflows/{id}/activities/{activity_exec_id}/retry-now` and
//!   `/fail-now`.
//!
//! The activity reads, retry-now and fail-now need harvest admin, as on
//! Postgres. The token routes and the handoff reads do not.
//!
//! Each file is one shard, as `super::fanout` names it. The activity list
//! and the handoff reads read every file and name the shard of each row.
//! The Postgres helpers build each body, so the two backends cannot drift
//! on a field that an operator reads.
//!
//! The driver runs one command or one activity body at a time. So a
//! fail-now waits until a body in flight returns. It cannot stop a hung
//! body, as a Postgres fail-now from another process can.

// An audit route label such as `POST /workflows/{id}/fail-now` names an
// axum path parameter, not a format argument.
#![allow(clippy::literal_string_with_formatting_args)]

use autumn_harvest::ExecutionId;
use autumn_harvest::audit::{
    OP_ACTIVITY_FAIL_NOW, OP_ACTIVITY_RETRY_NOW, OP_EXTERNAL_ACTIVITY_COMPLETE,
    OP_EXTERNAL_ACTIVITY_FAIL, TARGET_ACTIVITY, TARGET_EXTERNAL_ACTIVITY,
};
use autumn_harvest::external_task::{ExternalHandoffFilters, ExternalHandoffRow};
use autumn_harvest::failure::ERROR_TYPE_OPERATOR_FORCE_FAILED;
use autumn_harvest_sqlite::{
    ExternalHandoff, ExternalHandoffFilter, ExternalTaskState, SqliteError,
};
use autumn_web::error::AutumnError;
use autumn_web::reexports::axum;
use axum::body::Bytes;
use axum::extract::{Path, RawQuery, State};
use axum::http::{HeaderMap, StatusCode};
use axum::middleware;
use axum::routing::{get, post};
use axum::{Json, Router};
use serde::Deserialize;
use serde_json::{Value, json};

use super::HarvestSqliteError;
use super::api::{ApiState, map_error, parse_exec};
use super::forwarded::{BeatExternal, FailActivityNow, RetryActivityNow, Settle, SettleExternal};
use super::ops::{Audit, audit};
use crate::api::HarvestApiState;

const RETRY_NOW_ROUTE: &str = "POST /workflows/{id}/activities/{activity_exec_id}/retry-now";
const FAIL_NOW_ROUTE: &str = "POST /workflows/{id}/activities/{activity_exec_id}/fail-now";
const COMPLETE_ROUTE: &str = "POST /activities/external/{token}/complete";
const FAIL_ROUTE: &str = "POST /activities/external/{token}/fail";

/// The activity routes. The activity reads, retry-now and fail-now need
/// harvest admin, as on Postgres.
pub fn routes(flags: &HarvestApiState) -> Router<ApiState> {
    let admin = middleware::from_fn_with_state(flags.clone(), crate::api::require_harvest_admin);
    Router::new()
        .route(
            "/activities",
            get(list_activities).route_layer(admin.clone()),
        )
        .route(
            "/activities/{activity_name}",
            get(get_activity).route_layer(admin.clone()),
        )
        .route(
            "/workflows/{id}/activities/{activity_exec_id}/retry-now",
            post(retry_now).route_layer(admin.clone()),
        )
        .route(
            "/workflows/{id}/activities/{activity_exec_id}/fail-now",
            post(fail_now).route_layer(admin),
        )
        .route("/activities/external/{token}/complete", post(complete))
        .route("/activities/external/{token}/fail", post(fail))
        .route("/activities/external/{token}/heartbeat", post(heartbeat))
        .route("/admin/external-handoffs", get(list_handoffs))
        .route("/admin/external-handoffs/{token}", get(get_handoff))
}

// ── Request bodies ───────────────────────────────────────────────────────────

/// The `{activity_name}` segment. A tenant route adds the tenant to the
/// path, so a bare `Path<String>` would refuse it.
#[derive(Deserialize)]
struct SqliteActivityNameParams {
    activity_name: String,
}

/// The `{token}` segment of an external handoff route. It ignores the
/// tenant segment of a tenant route.
#[derive(Deserialize)]
struct SqliteTokenParams {
    token: String,
}

#[derive(Deserialize)]
struct ActivityTaskParams {
    id: String,
    activity_exec_id: String,
}

/// The body of `POST /activities/external/{token}/complete`.
#[derive(Deserialize)]
struct SqliteCompleteExternalRequest {
    output: Option<Value>,
}

/// The body of `POST /activities/external/{token}/fail`.
#[derive(Deserialize)]
struct SqliteFailExternalRequest {
    error: String,
    #[serde(default)]
    retryable: bool,
}

/// The body of `POST /activities/external/{token}/heartbeat`.
#[derive(Deserialize)]
struct SqliteHeartbeatExternalRequest {
    /// The seconds from now to the new deadline. The default is the window
    /// that the handoff recorded.
    extend_by_secs: Option<u64>,
}

/// The optional body of `POST /workflows/{id}/activities/{activity_exec_id}/fail-now`.
#[derive(Default, Deserialize)]
struct SqliteFailActivityNowRequest {
    #[serde(default)]
    reason: Option<String>,
}

// ── Activity reads ───────────────────────────────────────────────────────────

/// The activity holds of each file, by the shard of the file.
async fn hold_rows(
    state: &ApiState,
) -> crate::shard_fanout::FanoutRows<(i32, autumn_harvest::activity_pause::PausedActivity)> {
    let observations = super::fanout::observe(state, |shard, handle| async move {
        let rows = handle
            .read(autumn_harvest_sqlite::SqliteReader::list_paused_activities)
            .await?;
        Ok::<_, HarvestSqliteError>(rows.into_iter().map(|row| (shard, row)).collect())
    })
    .await;
    crate::shard_fanout::collect_fanout_rows(observations)
}

/// `GET /activities`: each registered or held activity type.
///
/// The Postgres merge builds each entry, so a healthy activity reads
/// `paused: false` and a held name that is not registered still shows. A
/// file that cannot be read makes the list `partial`.
async fn list_activities(State(state): State<ApiState>) -> Result<Json<Value>, AutumnError> {
    let catalog = state.handle()?.catalog().activities.clone();
    let collected = hold_rows(&state).await;
    let expected = super::fanout::expected(&state);
    Ok(Json(json!({
        "activities": crate::api::merge_activity_catalog_rows(&catalog, collected.rows, &expected),
        "status": collected.status,
        "unavailable_shards": collected.unavailable_shards,
    })))
}

/// `GET /activities/{activity_name}`: one activity type.
///
/// A padded name is a `400`, as on the pause routes. A name that is neither
/// registered nor held is a `404`.
async fn get_activity(
    State(state): State<ApiState>,
    Path(SqliteActivityNameParams { activity_name }): Path<SqliteActivityNameParams>,
) -> Result<Json<Value>, AutumnError> {
    let activity_name = autumn_harvest::activity_pause::validate_activity_name(&activity_name)
        .map_err(|error| AutumnError::bad_request_msg(error.to_string()))?;
    let catalog: std::collections::BTreeMap<_, _> = state
        .handle()?
        .catalog()
        .activities
        .get(&activity_name)
        .map(|found| (activity_name.clone(), *found))
        .into_iter()
        .collect();
    let collected = hold_rows(&state).await;
    let rows: Vec<_> = collected
        .rows
        .into_iter()
        .filter(|(_, row)| row.activity_name == activity_name)
        .collect();
    let expected = super::fanout::expected(&state);
    let mut merged = crate::api::merge_activity_catalog_rows(&catalog, rows, &expected);
    let Some(activity) = merged.pop() else {
        return Err(crate::api::activity_missing_error(
            &activity_name,
            collected.status,
            &collected.unavailable_shards,
        ));
    };
    Ok(Json(json!({
        "activity": activity,
        "status": collected.status,
        "unavailable_shards": collected.unavailable_shards,
    })))
}

// ── Retry-now and fail-now ───────────────────────────────────────────────────

/// The run and the task of an activity route, or the refusal.
///
/// A malformed run id keeps the Postgres refusal. A malformed task id is a
/// `404`, as on Postgres. Each refusal adds a failed audit row.
async fn activity_target(
    state: &ApiState,
    headers: &HeaderMap,
    operation: &'static str,
    route: &'static str,
    params: &ActivityTaskParams,
) -> Result<(ExecutionId, uuid::Uuid), AutumnError> {
    let refusal = |target| Audit {
        operation,
        target_type: TARGET_ACTIVITY,
        target_id: Some(target),
        route,
    };
    let exec = match parse_exec(&params.id) {
        Ok(exec) => exec,
        Err(error) => {
            let summary = Some("malformed execution id".to_owned());
            audit(state, headers, &refusal(&params.id), summary).await;
            return Err(error);
        }
    };
    let Ok(task_id) = uuid::Uuid::parse_str(&params.activity_exec_id) else {
        let summary = Some("malformed activity_exec_id".to_owned());
        audit(state, headers, &refusal(&params.activity_exec_id), summary).await;
        return Err(AutumnError::not_found_msg(format!(
            "unknown activity_exec_id: {}",
            params.activity_exec_id
        )));
    };
    Ok((exec, task_id))
}

/// `POST /workflows/{id}/activities/{activity_exec_id}/retry-now`.
///
/// A backing-off task becomes claimable now, with its attempt kept. A task
/// that is already claimable is a no-op `202`. Any other state is a `409`.
async fn retry_now(
    State(state): State<ApiState>,
    Path(params): Path<ActivityTaskParams>,
    headers: HeaderMap,
) -> Result<(StatusCode, Json<Value>), AutumnError> {
    let (exec, task_id) = activity_target(
        &state,
        &headers,
        OP_ACTIVITY_RETRY_NOW,
        RETRY_NOW_ROUTE,
        &params,
    )
    .await?;
    let result = state
        .handle()?
        .forward(RetryActivityNow {
            exec,
            task: task_id,
        })
        .await;
    let row = Audit {
        operation: OP_ACTIVITY_RETRY_NOW,
        target_type: TARGET_ACTIVITY,
        target_id: Some(&params.activity_exec_id),
        route: RETRY_NOW_ROUTE,
    };
    audit(
        &state,
        &headers,
        &row,
        result.as_ref().err().map(ToString::to_string),
    )
    .await;
    let outcome = result.map_err(map_error)?;
    let mut body = json!({
        "ok": true,
        "execution_id": exec.to_string(),
        "activity_exec_id": params.activity_exec_id,
        "queue": outcome.queue_name,
        "advanced": outcome.advanced,
        "already_eligible": outcome.already_eligible,
    });
    if outcome.advanced {
        body["next_retry_at"] = json!(outcome.scheduled_at);
    }
    Ok((StatusCode::ACCEPTED, Json(body)))
}

/// `POST /workflows/{id}/activities/{activity_exec_id}/fail-now`.
///
/// A `RUNNING` task fails once, with a non-retryable `OperatorForceFailed`
/// error. A repeat is a no-op `202`. Any other state is a `409`.
async fn fail_now(
    State(state): State<ApiState>,
    Path(params): Path<ActivityTaskParams>,
    headers: HeaderMap,
    body: Bytes,
) -> Result<(StatusCode, Json<Value>), AutumnError> {
    let request: SqliteFailActivityNowRequest = if body.is_empty() {
        SqliteFailActivityNowRequest::default()
    } else {
        serde_json::from_slice(&body)
            .map_err(|e| AutumnError::bad_request_msg(format!("invalid JSON body: {e}")))?
    };
    let reason = request
        .reason
        .as_deref()
        .map(crate::api::truncate_operator_reason);
    let (exec, task_id) = activity_target(
        &state,
        &headers,
        OP_ACTIVITY_FAIL_NOW,
        FAIL_NOW_ROUTE,
        &params,
    )
    .await?;
    let result = state
        .handle()?
        .forward(FailActivityNow {
            exec,
            task: task_id,
            reason,
        })
        .await;
    let row = Audit {
        operation: OP_ACTIVITY_FAIL_NOW,
        target_type: TARGET_ACTIVITY,
        target_id: Some(&params.activity_exec_id),
        route: FAIL_NOW_ROUTE,
    };
    audit(
        &state,
        &headers,
        &row,
        result.as_ref().err().map(ToString::to_string),
    )
    .await;
    let outcome = result.map_err(map_error)?;
    Ok((
        StatusCode::ACCEPTED,
        Json(json!({
            "ok": true,
            "execution_id": exec.to_string(),
            "activity_exec_id": params.activity_exec_id,
            "activity_name": outcome.activity_name,
            "queue": outcome.queue_name,
            "forced": outcome.forced,
            "already_forced": outcome.already_forced,
            "error_type": ERROR_TYPE_OPERATOR_FORCE_FAILED,
        })),
    ))
}

// ── External tokens ──────────────────────────────────────────────────────────

/// The ack of a token route, in the Postgres shape.
fn ack(
    newly_resolved: bool,
    status: &str,
    current_state: Option<ExternalTaskState>,
) -> Json<Value> {
    Json(json!({
        "ok": true,
        "newly_resolved": newly_resolved,
        "status": status,
        "current_state": current_state.map_or("UNKNOWN", ExternalTaskState::as_str),
    }))
}

/// A refusal of a token route. An unknown token is a `404` with the
/// Postgres text.
fn token_error(error: HarvestSqliteError) -> AutumnError {
    match error {
        HarvestSqliteError::Sqlite(SqliteError::ExternalTaskNotFound(token)) => {
            AutumnError::not_found_msg(format!("external task token {token}"))
        }
        other => map_error(other),
    }
}

/// Settle the token of `raw` with `settle`, write the audit row, and answer
/// the Postgres ack. `done` is the status of a call that settles the token.
async fn settle_token(
    state: &ApiState,
    headers: &HeaderMap,
    (operation, route): (&'static str, &'static str),
    raw: &str,
    done: &'static str,
    settle: Settle,
) -> Result<Json<Value>, AutumnError> {
    let row = Audit {
        operation,
        target_type: TARGET_EXTERNAL_ACTIVITY,
        target_id: Some(raw),
        route,
    };
    let token = match crate::api::parse_external_token(raw) {
        Ok(token) => token,
        Err(error) => {
            audit(
                state,
                headers,
                &row,
                Some("malformed external token".to_owned()),
            )
            .await;
            return Err(error);
        }
    };
    let result = state
        .handle()?
        .forward(SettleExternal { token, settle })
        .await;
    audit(
        state,
        headers,
        &row,
        result.as_ref().err().map(ToString::to_string),
    )
    .await;
    let settled = result.map_err(token_error)?;
    let status = if settled.done {
        done
    } else {
        "already_terminal"
    };
    Ok(ack(settled.done, status, settled.state()))
}

/// `POST /activities/external/{token}/complete`.
///
/// A repeat or a late call answers `already_terminal` with the stored
/// state. Each call adds an audit row.
async fn complete(
    State(state): State<ApiState>,
    Path(SqliteTokenParams { token }): Path<SqliteTokenParams>,
    headers: HeaderMap,
    Json(request): Json<SqliteCompleteExternalRequest>,
) -> Result<Json<Value>, AutumnError> {
    let output = request.output.unwrap_or(Value::Null);
    settle_token(
        &state,
        &headers,
        (OP_EXTERNAL_ACTIVITY_COMPLETE, COMPLETE_ROUTE),
        &token,
        "completed",
        Settle::Complete { output },
    )
    .await
}

/// `POST /activities/external/{token}/fail`. The answers match
/// [`complete`].
async fn fail(
    State(state): State<ApiState>,
    Path(SqliteTokenParams { token }): Path<SqliteTokenParams>,
    headers: HeaderMap,
    Json(request): Json<SqliteFailExternalRequest>,
) -> Result<Json<Value>, AutumnError> {
    settle_token(
        &state,
        &headers,
        (OP_EXTERNAL_ACTIVITY_FAIL, FAIL_ROUTE),
        &token,
        "failed",
        Settle::Fail {
            error: request.error,
            retryable: request.retryable,
        },
    )
    .await
}

/// `POST /activities/external/{token}/heartbeat`.
///
/// A heartbeat with no `extend_by_secs` moves the deadline by the window
/// that the handoff recorded. A settled token answers `already_terminal`.
/// A heartbeat writes no audit row, as on Postgres.
async fn heartbeat(
    State(state): State<ApiState>,
    Path(SqliteTokenParams { token: raw }): Path<SqliteTokenParams>,
    Json(request): Json<SqliteHeartbeatExternalRequest>,
) -> Result<Json<Value>, AutumnError> {
    let token = crate::api::parse_external_token(&raw)?;
    let beat = state
        .handle()?
        .forward(BeatExternal {
            token,
            extend_by: request.extend_by_secs,
        })
        .await
        .map_err(token_error)?;
    Ok(beat.terminal().map_or_else(
        || ack(false, "extended", Some(ExternalTaskState::Pending)),
        |current| ack(false, "already_terminal", Some(current)),
    ))
}

// ── Handoff reads ────────────────────────────────────────────────────────────

/// The operator row of one handoff, on the shard of its file. It carries
/// no payload.
fn operator_row(handoff: ExternalHandoff, shard_id: i32) -> ExternalHandoffRow {
    ExternalHandoffRow {
        token: handoff.token,
        workflow_exec_id: handoff.execution_id,
        workflow_id: handoff.workflow_id,
        workflow_name: handoff.workflow_name,
        activity_id: handoff.activity_id,
        activity_name: handoff.activity_name,
        state: handoff.state.as_str().to_owned(),
        created_at: handoff.created_at,
        updated_at: handoff.updated_at,
        deadline_at: handoff.deadline_at,
        shard_id,
    }
}

/// The SQLite filter of the parsed Postgres filters.
fn sqlite_filter(filters: &ExternalHandoffFilters) -> Result<ExternalHandoffFilter, AutumnError> {
    let limit = u32::try_from(filters.limit).unwrap_or(u32::MAX);
    let mut filter = ExternalHandoffFilter::new().limit(limit);
    for name in &filters.states {
        let state = ExternalTaskState::from_name(name).ok_or_else(|| {
            AutumnError::bad_request_msg(format!("unknown external handoff state '{name}'"))
        })?;
        filter = filter.state(state);
    }
    if let Some(name) = &filters.workflow_name {
        filter = filter.workflow_name(name.clone());
    }
    if let Some(name) = &filters.activity_name {
        filter = filter.activity_name(name.clone());
    }
    if let Some(exec) = filters.execution_id {
        filter = filter.execution_id(exec);
    }
    if let Some(token) = filters.token {
        filter = filter.token(token);
    }
    if let Some(at) = filters.due_before {
        filter = filter.due_before(at);
    }
    if let Some(at) = filters.updated_before {
        filter = filter.updated_before(at);
    }
    Ok(filter)
}

/// The operator rows that `filter` selects, read from each file.
async fn handoff_rows(
    state: &ApiState,
    filter: ExternalHandoffFilter,
) -> Vec<crate::shard_fanout::ShardObservation<ExternalHandoffRow>> {
    super::fanout::observe(state, |shard, handle| {
        let filter = filter.clone();
        async move {
            let rows = handle
                .read(move |reader| reader.stored_external_handoffs(&filter))
                .await?;
            Ok::<_, HarvestSqliteError>(
                rows.into_iter()
                    .map(|row| operator_row(row, shard))
                    .collect(),
            )
        }
    })
    .await
}

/// `GET /admin/external-handoffs`.
///
/// The query keys, the order and the body are the Postgres ones. Each file
/// is one shard. A filter on a shard that no file serves names that shard
/// as unavailable.
async fn list_handoffs(
    State(state): State<ApiState>,
    RawQuery(raw_query): RawQuery,
) -> Result<Json<Value>, AutumnError> {
    let filters = crate::api::parse_external_handoff_query(raw_query.as_deref())?;
    let observations = handoff_rows(&state, sqlite_filter(&filters)?).await;
    Ok(Json(crate::api::fanout_handoff_list(
        observations,
        &filters,
    )))
}

/// `GET /admin/external-handoffs/{token}`. An unknown token is a `404`.
async fn get_handoff(
    State(state): State<ApiState>,
    Path(SqliteTokenParams { token: raw }): Path<SqliteTokenParams>,
) -> Result<Json<Value>, AutumnError> {
    let token = crate::api::parse_external_token(&raw)?;
    let filter = ExternalHandoffFilter::new().token(token).limit(1);
    let observations = handoff_rows(&state, filter).await;
    crate::api::fanout_handoff_detail(observations, token).map(Json)
}
