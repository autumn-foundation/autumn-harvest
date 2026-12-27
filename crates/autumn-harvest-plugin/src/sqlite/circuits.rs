//! The circuit breaker admin routes on SQLite.
//!
//! Each route keeps its Postgres path, status codes and body. Every route
//! needs harvest admin, as on Postgres. The breakers live in the runtime of
//! the Harvest file, and the drain of that runtime reads them. So a force
//! holds the next claim of the activity. In slot mode each runtime of one
//! process shares one registry, as the shards of a Postgres worker do. So
//! a force on the control file holds each slot file of that process.

// An audit route label names an axum path parameter, not a format argument.
#![allow(clippy::literal_string_with_formatting_args)]

use autumn_harvest::audit::{OP_CIRCUIT_FORCE_CLOSE, OP_CIRCUIT_FORCE_OPEN, TARGET_CIRCUIT};
use autumn_web::error::AutumnError;
use autumn_web::reexports::axum;
use axum::Json;
use axum::Router;
use axum::extract::{Path, State};
use axum::http::HeaderMap;
use axum::middleware;
use axum::routing::{get, post};
use serde::Deserialize;
use serde_json::Value;

use super::api::{ApiState, map_error};
use super::forwarded::{ForceCircuit, ReadCircuits};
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

/// The snapshots of the breakers of the file of the request: one breaker,
/// or each one.
///
/// The breakers live in the memory of the process that drives the file. A
/// front reads them through that process, so each process answers with
/// the phases of the driver. A registration can build a new registry, so
/// each request reads it again.
async fn snapshots(state: &ApiState, activity: Option<String>) -> Result<Vec<Value>, AutumnError> {
    state
        .handle()?
        .forward(ReadCircuits { activity })
        .await
        .map_err(map_error)
}

/// `GET /admin/circuits`.
async fn list(State(state): State<ApiState>) -> Result<Json<Vec<Value>>, AutumnError> {
    snapshots(&state, None).await.map(Json)
}

/// `GET /admin/circuits/{activity_name}`.
async fn one(
    State(state): State<ApiState>,
    Path(ActivityParams { activity_name }): Path<ActivityParams>,
) -> Result<Json<Value>, AutumnError> {
    snapshots(&state, Some(activity_name.clone()))
        .await?
        .pop()
        .map(Json)
        .ok_or_else(|| no_breaker(&activity_name))
}

/// Force the breaker of `activity` in the serving `breakers` of this
/// process. `None` when the activity declares no breaker.
fn force_serving(
    breakers: &autumn_harvest::circuit_breaker::CircuitBreakerRegistry,
    activity: &str,
    open: bool,
) -> Option<Value> {
    if !breakers.has_policy(activity) {
        return None;
    }
    let now = std::time::Instant::now();
    if open {
        breakers.force_open(activity, now);
    } else {
        breakers.force_close(activity);
    }
    breakers
        .snapshot(activity, now)
        .and_then(|snapshot| serde_json::to_value(snapshot).ok())
}

/// `POST /admin/circuits/{activity_name}/force-open`.
async fn force_open(
    State(state): State<ApiState>,
    headers: HeaderMap,
    Path(ActivityParams { activity_name }): Path<ActivityParams>,
) -> Result<Json<Value>, AutumnError> {
    force(&state, &headers, activity_name, true).await
}

/// `POST /admin/circuits/{activity_name}/force-close`.
async fn force_close(
    State(state): State<ApiState>,
    headers: HeaderMap,
    Path(ActivityParams { activity_name }): Path<ActivityParams>,
) -> Result<Json<Value>, AutumnError> {
    force(&state, &headers, activity_name, false).await
}

/// Force the breaker, then audit the change. An activity with no breaker is
/// a `404` with no audit row, as on Postgres.
///
/// The force reaches the driver of the file, and the serving loops of this
/// process. A remote call of the task market asks the breakers of the
/// process that serves it, so a force on that process holds its calls. A
/// serving process that drives no file forces its own breakers only.
async fn force(
    state: &ApiState,
    headers: &HeaderMap,
    activity_name: String,
    open: bool,
) -> Result<Json<Value>, AutumnError> {
    let write = ForceCircuit {
        activity: activity_name.clone(),
        open,
    };
    let local = state
        .serving_breakers
        .get()
        .and_then(|breakers| force_serving(breakers, &activity_name, open));
    let forwarded = match state.handle() {
        Ok(handle) => handle.forward(write).await.map_err(map_error)?,
        Err(error) if local.is_none() => return Err(error),
        Err(_) => None,
    };
    let snapshot = forwarded
        .or(local)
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
