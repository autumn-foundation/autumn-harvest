//! Circuit breaker and queue scaling routes.

use super::audit_list::audit_context;
use super::errors::map_error;
use super::metrics::{format_prometheus_metrics, get_aggregated_scaling_signals};
use super::state::HarvestApiState;
use autumn_harvest::audit::{
    self, OP_CIRCUIT_FORCE_CLOSE, OP_CIRCUIT_FORCE_OPEN, STATUS_SUCCEEDED, TARGET_CIRCUIT,
};
use autumn_harvest::models::NewAuditRecord;
use autumn_web::error::AutumnError;
use autumn_web::reexports::axum;
use axum::extract::{Path, Query};
use axum::http::StatusCode;
use axum::response::IntoResponse;
use axum::{Extension, Json};
use serde::Deserialize;

// ── Circuit Breaker Management (issue #369) ─────────────────────────────────

/// `GET /admin/circuits` — current state of every activity circuit breaker.
///
/// Reflects the in-process, per-shard breaker state observed by this runtime's
/// worker (closed/open/half-open, last-trip timestamp, rolling failure count,
/// and time-until-probe). Activities without a declared
/// [`CircuitBreakerPolicy`](autumn_harvest::policy::CircuitBreakerPolicy) are
/// omitted.
pub(super) async fn list_circuits(
    Extension(api_state): Extension<HarvestApiState>,
) -> Result<Json<Vec<autumn_harvest::circuit_breaker::CircuitSnapshot>>, AutumnError> {
    let runtime = api_state.runtime().map_err(map_error)?;
    let breakers = runtime.registry().circuit_breakers();
    Ok(Json(breakers.list(std::time::Instant::now())))
}

/// `GET /admin/circuits/{activity_name}` — state of a single breaker.
///
/// Returns `404` when the activity has no circuit-breaker policy.
pub(super) async fn get_circuit(
    Extension(api_state): Extension<HarvestApiState>,
    Path(activity_name): Path<String>,
) -> Result<Json<autumn_harvest::circuit_breaker::CircuitSnapshot>, AutumnError> {
    let runtime = api_state.runtime().map_err(map_error)?;
    let breakers = runtime.registry().circuit_breakers();
    breakers
        .snapshot(&activity_name, std::time::Instant::now())
        .map(Json)
        .ok_or_else(|| {
            AutumnError::not_found_msg(format!(
                "no circuit breaker configured for activity '{activity_name}'"
            ))
        })
}

/// `POST /admin/circuits/{activity_name}/force-open` — operator pins the breaker
/// open for manual incident response. Returns `404` when the activity has no
/// circuit-breaker policy.
pub(super) async fn force_open_circuit(
    Extension(api_state): Extension<HarvestApiState>,
    headers: axum::http::HeaderMap,
    Path(activity_name): Path<String>,
) -> Result<Json<autumn_harvest::circuit_breaker::CircuitSnapshot>, AutumnError> {
    force_circuit(&api_state, &headers, &activity_name, true).await
}

/// `POST /admin/circuits/{activity_name}/force-close` — operator clears any pin
/// and resets the breaker to closed so normal tracking resumes. Returns `404`
/// when the activity has no circuit-breaker policy.
pub(super) async fn force_close_circuit(
    Extension(api_state): Extension<HarvestApiState>,
    headers: axum::http::HeaderMap,
    Path(activity_name): Path<String>,
) -> Result<Json<autumn_harvest::circuit_breaker::CircuitSnapshot>, AutumnError> {
    force_circuit(&api_state, &headers, &activity_name, false).await
}

async fn force_circuit(
    api_state: &HarvestApiState,
    headers: &axum::http::HeaderMap,
    activity_name: &str,
    open: bool,
) -> Result<Json<autumn_harvest::circuit_breaker::CircuitSnapshot>, AutumnError> {
    let runtime = api_state.runtime().map_err(map_error)?;
    let breakers = runtime.registry().circuit_breakers();
    if !breakers.has_policy(activity_name) {
        return Err(AutumnError::not_found_msg(format!(
            "no circuit breaker configured for activity '{activity_name}'"
        )));
    }
    let now = std::time::Instant::now();
    if open {
        breakers.force_open(activity_name, now);
    } else {
        breakers.force_close(activity_name);
    }

    // Audit the manual action (best-effort): circuit state itself is in-process,
    // but the operator decision belongs in the audit trail (#158).
    let (actor, source, request_id) = audit_context(headers, api_state);
    let (operation, route) = if open {
        (
            OP_CIRCUIT_FORCE_OPEN,
            "POST /admin/circuits/{activity_name}/force-open",
        )
    } else {
        (
            OP_CIRCUIT_FORCE_CLOSE,
            "POST /admin/circuits/{activity_name}/force-close",
        )
    };
    if let Ok(pool) = api_state.storage_pool()
        && let Ok(mut conn) =
            autumn_harvest::replication::fenced_checkout(pool.default_pool()).await
    {
        let ar = NewAuditRecord {
            actor: &actor,
            operation,
            target_type: TARGET_CIRCUIT,
            target_id: Some(activity_name),
            route_or_command: route,
            request_id: request_id.as_deref(),
            idempotency_key: None,
            status: STATUS_SUCCEEDED,
            error_summary: None,
            shard_id: None,
            source: &source,
        };
        let _ = audit::insert_audit(&mut conn, &ar).await;
    }

    breakers
        .snapshot(activity_name, now)
        .map(Json)
        .ok_or_else(|| {
            AutumnError::not_found_msg(format!(
                "no circuit breaker configured for activity '{activity_name}'"
            ))
        })
}

// ---------------------------------------------------------------------------
// Worker-pool scaling signal and Prometheus metrics (KEDA/HPA autoscalers)
// ---------------------------------------------------------------------------

#[derive(Debug, Deserialize)]
pub(super) struct ScalingQuery {
    format: Option<String>,
}

pub(super) async fn queues_scaling_signal(
    Extension(api_state): Extension<HarvestApiState>,
    Query(query): Query<ScalingQuery>,
) -> Result<axum::response::Response, AutumnError> {
    let signals = get_aggregated_scaling_signals(&api_state).await?;

    if query.format.as_deref() == Some("prometheus") {
        let body = format_prometheus_metrics(&signals);
        return Ok((
            StatusCode::OK,
            [("content-type", "text/plain; version=0.0.4; charset=utf-8")],
            body,
        )
            .into_response());
    }

    Ok(Json(signals).into_response())
}
