//! External activity complete, fail and heartbeat routes.

use super::audit_list::audit_context;
use super::db_access::acquire_conn;
use super::errors::map_error;
use super::state::HarvestApiState;
use autumn_harvest::audit::{
    self, OP_EXTERNAL_ACTIVITY_COMPLETE, OP_EXTERNAL_ACTIVITY_FAIL, STATUS_FAILED,
    STATUS_SUCCEEDED, TARGET_EXTERNAL_ACTIVITY,
};
use autumn_harvest::error::HarvestResult;
use autumn_harvest::external_task;
use autumn_harvest::models::NewAuditRecord;
use autumn_harvest::types::ExternalActivityToken;
use autumn_web::error::AutumnError;
use autumn_web::reexports::axum;
use axum::extract::Path;
use axum::{Extension, Json};
use serde::{Deserialize, Serialize};
use serde_json::Value;

// ── External activity completion (issue #92) ──────────────────────────────────

#[derive(Debug, Deserialize)]
pub(super) struct CompleteExternalActivityRequest {
    output: Option<Value>,
}

#[derive(Debug, Deserialize)]
pub(super) struct FailExternalActivityRequest {
    error: String,
    #[serde(default)]
    retryable: bool,
}

#[derive(Debug, Deserialize)]
pub(super) struct HeartbeatExternalActivityRequest {
    /// How many seconds to extend the schedule-to-close deadline from now.
    /// Defaults to the original `schedule_to_close_secs` if omitted.
    extend_by_secs: Option<u64>,
}

#[derive(Debug, Serialize)]
pub(super) struct ExternalActivityAck {
    ok: bool,
    newly_resolved: bool,
    status: String,
    current_state: String,
}

pub(super) async fn complete_external_activity(
    Extension(api_state): Extension<HarvestApiState>,
    Path(token_str): Path<String>,
    headers: axum::http::HeaderMap,
    Json(request): Json<CompleteExternalActivityRequest>,
) -> Result<Json<ExternalActivityAck>, AutumnError> {
    let (actor, source, request_id) = audit_context(&headers, &api_state);
    let route = "POST /activities/external/{token}/complete";

    let token = match parse_external_token(&token_str) {
        Ok(t) => t,
        Err(e) => {
            if let Ok(pool) = api_state.storage_pool()
                && let Ok(mut conn) = acquire_conn(pool.default_pool()).await
            {
                let ar = NewAuditRecord {
                    actor: &actor,
                    operation: OP_EXTERNAL_ACTIVITY_COMPLETE,
                    target_type: TARGET_EXTERNAL_ACTIVITY,
                    target_id: Some(token_str.as_str()),
                    route_or_command: route,
                    request_id: request_id.as_deref(),
                    idempotency_key: None,
                    status: STATUS_FAILED,
                    error_summary: Some("malformed external token"),
                    shard_id: None,
                    source: &source,
                };
                let _ = audit::insert_audit(&mut conn, &ar).await;
            }
            return Err(e);
        }
    };
    let output = request.output.unwrap_or(Value::Null);
    let codecs = api_state.payload_codecs();

    let complete_result = resolve_external_on_shards(&api_state, token, |conn, tok| {
        let out = output.clone();
        let codecs = codecs.clone();
        Box::pin(async move {
            external_task::complete_externally_with_codecs(conn, tok, out, &codecs).await
        })
    })
    .await;

    let pool = api_state.storage_pool().map_err(map_error)?;
    if complete_result.is_ok() {
        let mut conn = acquire_conn(pool.default_pool()).await?;
        let ar = NewAuditRecord {
            actor: &actor,
            operation: OP_EXTERNAL_ACTIVITY_COMPLETE,
            target_type: TARGET_EXTERNAL_ACTIVITY,
            target_id: Some(token_str.as_str()),
            route_or_command: route,
            request_id: request_id.as_deref(),
            idempotency_key: None,
            status: STATUS_SUCCEEDED,
            error_summary: None,
            shard_id: None,
            source: &source,
        };
        audit::insert_audit(&mut conn, &ar)
            .await
            .map_err(map_error)?;
    } else if let Err(ref e) = complete_result {
        let err_str = e.to_string();
        if let Ok(mut conn) = acquire_conn(pool.default_pool()).await {
            let ar = NewAuditRecord {
                actor: &actor,
                operation: OP_EXTERNAL_ACTIVITY_COMPLETE,
                target_type: TARGET_EXTERNAL_ACTIVITY,
                target_id: Some(token_str.as_str()),
                route_or_command: route,
                request_id: request_id.as_deref(),
                idempotency_key: None,
                status: STATUS_FAILED,
                error_summary: Some(err_str.as_str()),
                shard_id: None,
                source: &source,
            };
            let _ = audit::insert_audit(&mut conn, &ar).await;
        }
    }

    let (newly_resolved, current_state) = complete_result?;
    Ok(Json(ExternalActivityAck {
        ok: true,
        newly_resolved,
        status: if newly_resolved {
            "completed"
        } else {
            "already_terminal"
        }
        .to_string(),
        current_state,
    }))
}

pub(super) async fn fail_external_activity(
    Extension(api_state): Extension<HarvestApiState>,
    Path(token_str): Path<String>,
    headers: axum::http::HeaderMap,
    Json(request): Json<FailExternalActivityRequest>,
) -> Result<Json<ExternalActivityAck>, AutumnError> {
    let (actor, source, request_id) = audit_context(&headers, &api_state);
    let route = "POST /activities/external/{token}/fail";

    let token = match parse_external_token(&token_str) {
        Ok(t) => t,
        Err(e) => {
            if let Ok(pool) = api_state.storage_pool()
                && let Ok(mut conn) = acquire_conn(pool.default_pool()).await
            {
                let ar = NewAuditRecord {
                    actor: &actor,
                    operation: OP_EXTERNAL_ACTIVITY_FAIL,
                    target_type: TARGET_EXTERNAL_ACTIVITY,
                    target_id: Some(token_str.as_str()),
                    route_or_command: route,
                    request_id: request_id.as_deref(),
                    idempotency_key: None,
                    status: STATUS_FAILED,
                    error_summary: Some("malformed external token"),
                    shard_id: None,
                    source: &source,
                };
                let _ = audit::insert_audit(&mut conn, &ar).await;
            }
            return Err(e);
        }
    };

    let fail_result = resolve_external_on_shards(&api_state, token, |conn, tok| {
        let err = request.error.clone();
        let retryable = request.retryable;
        Box::pin(async move { external_task::fail_externally(conn, tok, err, retryable).await })
    })
    .await;

    let pool = api_state.storage_pool().map_err(map_error)?;
    if fail_result.is_ok() {
        let mut conn = acquire_conn(pool.default_pool()).await?;
        let ar = NewAuditRecord {
            actor: &actor,
            operation: OP_EXTERNAL_ACTIVITY_FAIL,
            target_type: TARGET_EXTERNAL_ACTIVITY,
            target_id: Some(token_str.as_str()),
            route_or_command: route,
            request_id: request_id.as_deref(),
            idempotency_key: None,
            status: STATUS_SUCCEEDED,
            error_summary: None,
            shard_id: None,
            source: &source,
        };
        audit::insert_audit(&mut conn, &ar)
            .await
            .map_err(map_error)?;
    } else if let Err(ref e) = fail_result {
        let err_str = e.to_string();
        if let Ok(mut conn) = acquire_conn(pool.default_pool()).await {
            let ar = NewAuditRecord {
                actor: &actor,
                operation: OP_EXTERNAL_ACTIVITY_FAIL,
                target_type: TARGET_EXTERNAL_ACTIVITY,
                target_id: Some(token_str.as_str()),
                route_or_command: route,
                request_id: request_id.as_deref(),
                idempotency_key: None,
                status: STATUS_FAILED,
                error_summary: Some(err_str.as_str()),
                shard_id: None,
                source: &source,
            };
            let _ = audit::insert_audit(&mut conn, &ar).await;
        }
    }

    let (newly_resolved, current_state) = fail_result?;
    Ok(Json(ExternalActivityAck {
        ok: true,
        newly_resolved,
        status: if newly_resolved {
            "failed"
        } else {
            "already_terminal"
        }
        .to_string(),
        current_state,
    }))
}

pub(super) async fn heartbeat_external_activity(
    Extension(api_state): Extension<HarvestApiState>,
    Path(token_str): Path<String>,
    Json(request): Json<HeartbeatExternalActivityRequest>,
) -> Result<Json<ExternalActivityAck>, AutumnError> {
    let token = parse_external_token(&token_str)?;
    let pool = api_state.storage_pool().map_err(map_error)?;

    for (_shard, shard_pool) in pool.iter_shards() {
        let mut conn = acquire_conn(shard_pool).await?;
        if let Some(task) = external_task::find_by_token(&mut conn, token)
            .await
            .map_err(map_error)?
        {
            if task.state != "PENDING" {
                return Ok(Json(ExternalActivityAck {
                    ok: true,
                    newly_resolved: false,
                    status: "already_terminal".to_string(),
                    current_state: task.state,
                }));
            }
            // Default to the original duration. An omitted `extend_by_secs` then
            // resets the deadline by the same window each time, however many
            // heartbeats have fired.
            let original_secs = u64::try_from(task.schedule_to_close_secs).unwrap_or(1);
            let extend_by = request.extend_by_secs.unwrap_or(original_secs);
            external_task::extend_deadline(&mut conn, token, extend_by)
                .await
                .map_err(map_error)?;
            return Ok(Json(ExternalActivityAck {
                ok: true,
                newly_resolved: false,
                status: "extended".to_string(),
                current_state: "PENDING".to_string(),
            }));
        }
    }

    Err(AutumnError::not_found_msg(format!(
        "external task token {token_str}"
    )))
}

pub(super) fn parse_external_token(raw: &str) -> Result<ExternalActivityToken, AutumnError> {
    raw.parse::<ExternalActivityToken>()
        .map_err(|_| AutumnError::bad_request_msg(format!("invalid external task token '{raw}'")))
}

/// Scan all shards for the external task identified by `token`, then invoke
/// `action` on the shard that owns it.  Returns `true` if the state transition
/// happened, plus the current durable handoff state.
async fn resolve_external_on_shards<F>(
    api_state: &HarvestApiState,
    token: ExternalActivityToken,
    action: F,
) -> Result<(bool, String), AutumnError>
where
    F: for<'c> Fn(
        &'c mut diesel_async::AsyncPgConnection,
        ExternalActivityToken,
    ) -> std::pin::Pin<
        Box<dyn std::future::Future<Output = HarvestResult<bool>> + Send + 'c>,
    >,
{
    let pool = api_state.storage_pool().map_err(map_error)?;

    for (_shard, shard_pool) in pool.iter_shards() {
        let mut conn = acquire_conn(shard_pool).await?;
        if external_task::find_by_token(&mut conn, token)
            .await
            .map_err(map_error)?
            .is_some()
        {
            let result = action(&mut conn, token).await.map_err(map_error)?;
            let current_state = external_task::find_by_token(&mut conn, token)
                .await
                .map_err(map_error)?
                .map_or_else(|| "UNKNOWN".to_string(), |task| task.state);
            return Ok((result, current_state));
        }
    }

    Err(AutumnError::not_found_msg(format!(
        "external task token {token}"
    )))
}
