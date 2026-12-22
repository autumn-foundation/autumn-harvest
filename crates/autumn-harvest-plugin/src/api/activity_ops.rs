//! Activity retry-now and fail-now routes, and completion delivery routes.

use super::audit_list::audit_context;
use super::db_access::{acquire_conn, db_conn_for_execution};
use super::errors::map_error;
use super::lifecycle::conflict_from;
use super::parsing::{parse_execution_id, truncate_operator_reason};
use super::state::HarvestApiState;
use super::workflow_bodies::{
    CompletionDeliveryResponse, FailActivityNowRequest, FailActivityNowResponse,
    RedriveCompletionDeliveryResponse, RetryActivityNowResponse,
};
use autumn_harvest::audit::{
    self, OP_ACTIVITY_FAIL_NOW, OP_ACTIVITY_RETRY_NOW, OP_CALLBACK_REDRIVE, STATUS_FAILED,
    STATUS_SUCCEEDED, TARGET_ACTIVITY, TARGET_CALLBACK_DELIVERY,
};
use autumn_harvest::completion_callback::{DeliveryRedriveOutcome, DeliveryView};
use autumn_harvest::queue;
use autumn_web::error::AutumnError;
use autumn_web::reexports::axum;
use axum::extract::Path;
use axum::{Extension, Json};

/// `POST /workflows/{id}/activities/{activity_exec_id}/retry-now` — skip
/// remaining backoff for a PENDING activity and make it immediately eligible
/// for claiming. Admin-guarded. Returns 202 Accepted with `advanced: true`
/// when the task was advanced, `advanced: false` when it was already eligible
/// (idempotent no-op). Returns 404 for unknown task IDs or wrong workflow,
/// 409 for tasks in a non-PENDING state (e.g. RUNNING).
///
/// Note: local activities run inline on the workflow worker and have no
/// `harvest_task_queue` row — `retry-now` does not apply to them.
pub(super) async fn retry_activity_now(
    Extension(api_state): Extension<HarvestApiState>,
    Path((id, activity_exec_id)): Path<(String, String)>,
    headers: axum::http::HeaderMap,
) -> Result<(axum::http::StatusCode, Json<RetryActivityNowResponse>), AutumnError> {
    use autumn_harvest::models::NewAuditRecord;

    let (actor, source, request_id) = audit_context(&headers, &api_state);
    let route = "POST /workflows/{id}/activities/{activity_exec_id}/retry-now";

    let exec_id = match parse_execution_id(&id) {
        Ok(eid) => eid,
        Err(e) => {
            if let Ok(pool) = api_state.storage_pool()
                && let Ok(mut conn) = acquire_conn(pool.default_pool()).await
            {
                let ar = NewAuditRecord {
                    actor: &actor,
                    operation: OP_ACTIVITY_RETRY_NOW,
                    target_type: TARGET_ACTIVITY,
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
            return Err(e);
        }
    };

    let Ok(task_id) = uuid::Uuid::parse_str(&activity_exec_id) else {
        // Write a STATUS_FAILED audit record (symmetric with the malformed `id`
        // path above) so operators can see the rejected call in the audit log.
        if let Ok(pool) = api_state.storage_pool()
            && let Ok(mut audit_conn) = acquire_conn(pool.default_pool()).await
        {
            let ar = NewAuditRecord {
                actor: &actor,
                operation: OP_ACTIVITY_RETRY_NOW,
                target_type: TARGET_ACTIVITY,
                target_id: Some(activity_exec_id.as_str()),
                route_or_command: route,
                request_id: request_id.as_deref(),
                idempotency_key: None,
                status: STATUS_FAILED,
                error_summary: Some("malformed activity_exec_id"),
                shard_id: None,
                source: &source,
            };
            let _ = audit::insert_audit(&mut audit_conn, &ar).await;
        }
        return Err(AutumnError::not_found_msg(format!(
            "unknown activity_exec_id: {activity_exec_id}"
        )));
    };

    let mut conn = db_conn_for_execution(&api_state, exec_id).await?;
    let exec_id_str = exec_id.to_string();

    let result = queue::force_retry_activity_now(&mut conn, exec_id.as_uuid(), task_id).await;

    let (status, error_summary) = match &result {
        Ok(_) => (STATUS_SUCCEEDED, None),
        Err(e) => (STATUS_FAILED, Some(e.to_string())),
    };
    let ar = NewAuditRecord {
        actor: &actor,
        operation: OP_ACTIVITY_RETRY_NOW,
        target_type: TARGET_ACTIVITY,
        target_id: Some(activity_exec_id.as_str()),
        route_or_command: route,
        request_id: request_id.as_deref(),
        idempotency_key: None,
        status,
        error_summary: error_summary.as_deref(),
        shard_id: None,
        source: &source,
    };
    let _ = audit::insert_audit(&mut conn, &ar).await;

    match result {
        Ok(outcome) => {
            // next_retry_at is the new scheduled_at only when the task was
            // actually advanced (it will be ≈ now, backdated by the skew
            // allowance). Omit it for both no-op cases (already eligible or
            // concurrent claim). Callers then tell the three outcomes apart
            // by (advanced, already_eligible).
            //   (true,  _)     → task was advanced, now immediately eligible.
            //   (false, true)  → was already eligible, no change needed.
            //   (false, false) → concurrent worker claimed it; it is RUNNING.
            let next_retry_at = outcome.advanced.then_some(outcome.scheduled_at);
            Ok((
                axum::http::StatusCode::ACCEPTED,
                Json(RetryActivityNowResponse {
                    ok: true,
                    execution_id: exec_id_str,
                    activity_exec_id,
                    queue: outcome.queue_name,
                    next_retry_at,
                    advanced: outcome.advanced,
                    already_eligible: outcome.already_eligible,
                }),
            ))
        }
        Err(e) => Err(conflict_from(e)),
    }
}

/// `POST /workflows/{id}/activities/{activity_exec_id}/fail-now` — force-fail exactly one hung
/// in-flight (RUNNING) activity task. Admin-guarded.
///
/// Appends `ActivityFailed` with the `OperatorForceFailed` error type and no
/// new event variant. It skips every remaining retry. It wakes the parked
/// workflow task, so the workflow takes its own failure or compensation path.
/// The workflow is not terminated.
///
/// Returns 202 with `forced: true` when this call force-failed the task. An
/// idempotent repeat returns `forced: false, already_forced: true`, even after
/// the run sealed. The idempotent short-circuit wins over the terminal guard,
/// so a lost-response retry never gets 409.
///
/// Returns 404 for an unknown task ID or the wrong workflow. Returns 409 for a
/// task that cannot be force-failed: not RUNNING, already failed, a workflow
/// task, or an unforced task of a terminal execution. A sealed run's
/// history must never grow another `ActivityFailed`.
///
/// The optional `reason` is truncated to 500 chars at this boundary (see
/// `truncate_operator_reason`) before it is durably recorded.
///
/// Note: local activities run inline on the workflow worker and have no
/// `harvest_task_queue` row — `fail-now` does not apply to them (404).
#[allow(clippy::too_many_lines)]
pub(super) async fn fail_activity_now(
    Extension(api_state): Extension<HarvestApiState>,
    Path((id, activity_exec_id)): Path<(String, String)>,
    headers: axum::http::HeaderMap,
    // Optional body ({"reason": "…"}), read as raw bytes like
    // `terminate_workflow`. An empty body force-fails with the default
    // reason, not a 422 from the extractor. A malformed non-empty body is
    // rejected.
    body: axum::body::Bytes,
) -> Result<(axum::http::StatusCode, Json<FailActivityNowResponse>), AutumnError> {
    use autumn_harvest::models::NewAuditRecord;

    let (actor, source, request_id) = audit_context(&headers, &api_state);
    let route = "POST /workflows/{id}/activities/{activity_exec_id}/fail-now";

    let request: FailActivityNowRequest = if body.is_empty() {
        FailActivityNowRequest::default()
    } else {
        serde_json::from_slice(&body)
            .map_err(|e| AutumnError::bad_request_msg(format!("invalid JSON body: {e}")))?
    };
    // Truncate the reason at the API boundary. It is written durably into the
    // forced event's message, `details.reason` and the task-row envelope.
    let reason = request.reason.as_deref().map(truncate_operator_reason);

    let exec_id = match parse_execution_id(&id) {
        Ok(eid) => eid,
        Err(e) => {
            if let Ok(pool) = api_state.storage_pool()
                && let Ok(mut conn) = acquire_conn(pool.default_pool()).await
            {
                let ar = NewAuditRecord {
                    actor: &actor,
                    operation: OP_ACTIVITY_FAIL_NOW,
                    target_type: TARGET_ACTIVITY,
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
            return Err(e);
        }
    };

    let Ok(task_id) = uuid::Uuid::parse_str(&activity_exec_id) else {
        // Write a STATUS_FAILED audit record (symmetric with the malformed `id`
        // path above) so operators can see the rejected call in the audit log.
        if let Ok(pool) = api_state.storage_pool()
            && let Ok(mut audit_conn) = acquire_conn(pool.default_pool()).await
        {
            let ar = NewAuditRecord {
                actor: &actor,
                operation: OP_ACTIVITY_FAIL_NOW,
                target_type: TARGET_ACTIVITY,
                target_id: Some(activity_exec_id.as_str()),
                route_or_command: route,
                request_id: request_id.as_deref(),
                idempotency_key: None,
                status: STATUS_FAILED,
                error_summary: Some("malformed activity_exec_id"),
                shard_id: None,
                source: &source,
            };
            let _ = audit::insert_audit(&mut audit_conn, &ar).await;
        }
        return Err(AutumnError::not_found_msg(format!(
            "unknown activity_exec_id: {activity_exec_id}"
        )));
    };

    let mut conn = db_conn_for_execution(&api_state, exec_id).await?;
    let exec_id_str = exec_id.to_string();

    let result = autumn_harvest::timeout::force_fail_activity(
        &mut conn,
        exec_id.as_uuid(),
        task_id,
        reason.as_deref(),
        &api_state.payload_codecs(),
    )
    .await;

    let (status, error_summary) = match &result {
        Ok(_) => (STATUS_SUCCEEDED, None),
        Err(e) => (STATUS_FAILED, Some(e.to_string())),
    };
    let ar = NewAuditRecord {
        actor: &actor,
        operation: OP_ACTIVITY_FAIL_NOW,
        target_type: TARGET_ACTIVITY,
        target_id: Some(activity_exec_id.as_str()),
        route_or_command: route,
        request_id: request_id.as_deref(),
        idempotency_key: None,
        status,
        error_summary: error_summary.as_deref(),
        shard_id: None,
        source: &source,
    };
    let _ = audit::insert_audit(&mut conn, &ar).await;

    match result {
        Ok(outcome) => Ok((
            axum::http::StatusCode::ACCEPTED,
            Json(FailActivityNowResponse {
                ok: true,
                execution_id: exec_id_str,
                activity_exec_id,
                activity_name: outcome.activity_name,
                queue: outcome.queue_name,
                forced: outcome.forced,
                already_forced: outcome.already_forced,
                error_type: autumn_harvest::failure::ERROR_TYPE_OPERATOR_FORCE_FAILED,
            }),
        )),
        Err(e) => Err(conflict_from(e)),
    }
}

/// `GET /workflows/{id}/completion-deliveries` — list pending, failed and delivered
/// completion-callback deliveries for an execution. Read-only, with no audit record, like `GET
/// /dead-letters`.
pub(super) async fn list_completion_deliveries(
    Extension(api_state): Extension<HarvestApiState>,
    Path(id): Path<String>,
) -> Result<Json<Vec<CompletionDeliveryResponse>>, AutumnError> {
    let exec_id = parse_execution_id(&id)?;
    let mut conn = db_conn_for_execution(&api_state, exec_id).await?;

    let rows =
        autumn_harvest::completion_callback::list_deliveries_for_execution(&mut conn, exec_id)
            .await
            .map_err(map_error)?;

    Ok(Json(delivery_rows(rows.into_iter().map(
        autumn_harvest::completion_callback::DeliveryView::from,
    ))))
}

/// The list body of the delivery views `views`. Both backends build it.
pub fn delivery_rows(
    views: impl IntoIterator<Item = DeliveryView>,
) -> Vec<CompletionDeliveryResponse> {
    views.into_iter().map(Into::into).collect()
}

/// The audit label of the redrive route.
pub const REDRIVE_DELIVERY_ROUTE: &str =
    "POST /workflows/{id}/completion-deliveries/{delivery_id}/redrive";

/// The `404` of a delivery that the run does not have. A delivery id that
/// does not parse gets it too.
pub fn unknown_delivery(delivery_id: &str) -> AutumnError {
    AutumnError::not_found_msg(format!("unknown delivery_id: {delivery_id}"))
}

/// The audit status and summary of a redrive outcome.
///
/// Only a redrive succeeds. An unknown delivery and a delivery that is not
/// `FAILED` change nothing, so their rows fail with the reason. Both
/// backends write the same row.
pub fn redrive_audit(
    outcome: &DeliveryRedriveOutcome,
    delivery_id: &str,
) -> (&'static str, Option<String>) {
    match outcome {
        DeliveryRedriveOutcome::Redriven => (STATUS_SUCCEEDED, None),
        DeliveryRedriveOutcome::NotFound => (
            STATUS_FAILED,
            Some(format!("unknown delivery_id: {delivery_id}")),
        ),
        DeliveryRedriveOutcome::NotFailed { current_state } => (
            STATUS_FAILED,
            Some(format!(
                "completion delivery {delivery_id} is {current_state}, not FAILED"
            )),
        ),
    }
}

/// The answer of a redrive outcome. Both backends build it.
///
/// # Errors
///
/// Returns the `404` of an unknown delivery.
pub fn redrive_answer(
    outcome: DeliveryRedriveOutcome,
    execution_id: String,
    delivery_id: String,
) -> Result<
    (
        axum::http::StatusCode,
        Json<RedriveCompletionDeliveryResponse>,
    ),
    AutumnError,
> {
    match outcome {
        DeliveryRedriveOutcome::Redriven => Ok((
            axum::http::StatusCode::ACCEPTED,
            Json(RedriveCompletionDeliveryResponse {
                ok: true,
                execution_id,
                delivery_id,
                outcome: "redriven",
                current_state: None,
            }),
        )),
        DeliveryRedriveOutcome::NotFound => Err(unknown_delivery(&delivery_id)),
        DeliveryRedriveOutcome::NotFailed { current_state } => Ok((
            axum::http::StatusCode::OK,
            Json(RedriveCompletionDeliveryResponse {
                ok: false,
                execution_id,
                delivery_id,
                outcome: "not_failed",
                current_state: Some(current_state),
            }),
        )),
    }
}

/// `POST /workflows/{id}/completion-deliveries/{delivery_id}/redrive` — manually redrive a
/// dead-lettered completion-callback delivery after the receiver is fixed. Admin-guarded.
/// Self-contained: resets only the `harvest_completion_deliveries` row (same `delivery_id`, fresh
/// retry budget) and clears its `harvest_dead_letters` entry; never touches
/// `harvest_workflow_executions`. Idempotent-shaped: redriving a delivery that is not currently
/// `FAILED` returns `200` with `outcome: "not_failed"` rather than erroring.
///
/// The audit row records the real outcome. A `404` and a `not_failed` answer each write a
/// failed row, because nothing was redriven.
pub(super) async fn redrive_completion_delivery(
    Extension(api_state): Extension<HarvestApiState>,
    Path((id, delivery_id)): Path<(String, String)>,
    headers: axum::http::HeaderMap,
) -> Result<
    (
        axum::http::StatusCode,
        Json<RedriveCompletionDeliveryResponse>,
    ),
    AutumnError,
> {
    use autumn_harvest::models::NewAuditRecord;

    let (actor, source, request_id) = audit_context(&headers, &api_state);

    let exec_id = parse_execution_id(&id)?;
    let Ok(delivery_uuid) = uuid::Uuid::parse_str(&delivery_id) else {
        return Err(unknown_delivery(&delivery_id));
    };

    let mut conn = db_conn_for_execution(&api_state, exec_id).await?;
    let exec_id_str = exec_id.to_string();

    let result =
        autumn_harvest::completion_callback::redrive_delivery(&mut conn, exec_id, delivery_uuid)
            .await;

    let (status, error_summary) = match &result {
        Ok(outcome) => redrive_audit(outcome, &delivery_id),
        Err(e) => (STATUS_FAILED, Some(e.to_string())),
    };
    let ar = NewAuditRecord {
        actor: &actor,
        operation: OP_CALLBACK_REDRIVE,
        target_type: TARGET_CALLBACK_DELIVERY,
        target_id: Some(delivery_id.as_str()),
        route_or_command: REDRIVE_DELIVERY_ROUTE,
        request_id: request_id.as_deref(),
        idempotency_key: None,
        status,
        error_summary: error_summary.as_deref(),
        shard_id: None,
        source: &source,
    };
    let _ = audit::insert_audit(&mut conn, &ar).await;

    redrive_answer(result.map_err(map_error)?, exec_id_str, delivery_id)
}
