//! The circuit breaker admin routes on SQLite.
//!
//! Each route keeps its Postgres path, status codes and body. Every route
//! needs harvest admin, as on Postgres. The breakers live in the runtime of
//! the Harvest file, and the drain of that runtime reads them. So a force
//! holds the next claim of the activity.

// An audit route label names an axum path parameter, not a format argument.
#![allow(clippy::literal_string_with_formatting_args)]

use autumn_harvest::audit::{OP_CIRCUIT_FORCE_CLOSE, OP_CIRCUIT_FORCE_OPEN, TARGET_CIRCUIT};
use autumn_harvest::circuit_breaker::{CircuitBreakerRegistry, CircuitSnapshot};
use autumn_web::error::AutumnError;
use autumn_web::reexports::axum;
use axum::Json;
use axum::Router;
use axum::extract::{Path, State};
use axum::http::HeaderMap;
use axum::middleware;
use axum::routing::{get, post};
use serde::Deserialize;

use super::api::{ApiState, map_error};
use super::ops::{Audit, audit};
use crate::api::HarvestApiState;

/// The circuit breaker admin routes.
pub fn routes(flags: &HarvestApiState) -> Router<ApiState> {
    let admin = middleware::from_fn_with_state(flags.clone(), crate::api::require_harvest_admin);
    Router::new()
        .route("/admin/circuits", get(list).route_layer(admin.clone()))
        .route(
            "/admin/circuits/{activity_name}",
            get(one).route_layer(admin.clone()),
        )
        .route(
            "/admin/circuits/{activity_name}/force-open",
            post(force_open).route_layer(admin.clone()),
        )
        .route(
            "/admin/circuits/{activity_name}/force-close",
            post(force_close).route_layer(admin),
        )
}

/// The path of a circuit route. A tenant route adds the tenant, so a bare
/// `Path<String>` would refuse it.
#[derive(Deserialize)]
struct ActivityParams {
    activity_name: String,
}

/// The Postgres `404` of an activity with no breaker.
fn no_breaker(activity_name: &str) -> AutumnError {
    AutumnError::not_found_msg(format!(
        "no circuit breaker configured for activity '{activity_name}'"
    ))
}

/// The breakers of the runtime of the request. A registration can build a
/// new registry, so each request reads it again.
///
/// The breakers live in the memory of the process that drives the file. A
/// front process has none to read. So it refuses the read, and names the
/// worker that the registry shows as the driver of the file.
async fn breakers(state: &ApiState) -> Result<std::sync::Arc<CircuitBreakerRegistry>, AutumnError> {
    let handle = state.handle()?;
    if handle.is_front() {
        let driver = super::workers::driver_of(state, handle.path()).await;
        let holder = driver.map_or_else(
            || "no live process of this volume drives the file".to_owned(),
            |driver| format!("worker {} drives the file", driver.worker_id),
        );
        return Err(AutumnError::service_unavailable_msg(format!(
            "the circuit breakers of this Harvest file live in the memory of the process that \
             drives it, and {holder}; read them on that process"
        )));
    }
    handle
        .run(|runtime| runtime.circuit_breakers())
        .await
        .map_err(map_error)
}

/// `GET /admin/circuits`.
async fn list(State(state): State<ApiState>) -> Result<Json<Vec<CircuitSnapshot>>, AutumnError> {
    let breakers = breakers(&state).await?;
    Ok(Json(breakers.list(std::time::Instant::now())))
}

/// `GET /admin/circuits/{activity_name}`.
async fn one(
    State(state): State<ApiState>,
    Path(ActivityParams { activity_name }): Path<ActivityParams>,
) -> Result<Json<CircuitSnapshot>, AutumnError> {
    let breakers = breakers(&state).await?;
    breakers
        .snapshot(&activity_name, std::time::Instant::now())
        .map(Json)
        .ok_or_else(|| no_breaker(&activity_name))
}

/// `POST /admin/circuits/{activity_name}/force-open`.
async fn force_open(
    State(state): State<ApiState>,
    headers: HeaderMap,
    Path(ActivityParams { activity_name }): Path<ActivityParams>,
) -> Result<Json<CircuitSnapshot>, AutumnError> {
    force(&state, &headers, activity_name, true).await
}

/// `POST /admin/circuits/{activity_name}/force-close`.
async fn force_close(
    State(state): State<ApiState>,
    headers: HeaderMap,
    Path(ActivityParams { activity_name }): Path<ActivityParams>,
) -> Result<Json<CircuitSnapshot>, AutumnError> {
    force(&state, &headers, activity_name, false).await
}

/// Force the breaker, then audit the change. An activity with no breaker is
/// a `404` with no audit row, as on Postgres.
async fn force(
    state: &ApiState,
    headers: &HeaderMap,
    activity_name: String,
    open: bool,
) -> Result<Json<CircuitSnapshot>, AutumnError> {
    let name = activity_name.clone();
    let snapshot = state
        .handle()?
        .run(move |runtime| runtime.force_circuit(&name, open))
        .await
        .map_err(map_error)?
        .ok_or_else(|| no_breaker(&activity_name))?;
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
    let row = Audit {
        operation,
        target_type: TARGET_CIRCUIT,
        target_id: Some(&activity_name),
        route,
    };
    audit(state, headers, &row, None).await;
    Ok(Json(snapshot))
}
