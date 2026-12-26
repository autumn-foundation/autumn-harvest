//! The admission gate admin routes on SQLite.
//!
//! Each route keeps its Postgres path, status codes and body. The list is
//! open to each caller, as on Postgres. A create and a lift need harvest
//! admin. Each start producer of the runtime reads the gates in its start
//! transaction.
//!
//! A fleet app keeps its gates on the control database, which each host
//! shares, as Postgres keeps them on the default shard. So a route of any
//! host creates, lifts and lists the same gates. A write that the control
//! database refuses answers `503`, and no host applies it. One file, or a
//! request of one tenant file, keeps the gates in the Harvest file.

// An audit route label names an axum path parameter, not a format argument.
#![allow(clippy::literal_string_with_formatting_args)]

use std::sync::Arc;

use autumn_harvest::admission_gate::{AdmissionGate, AdmissionGateView, GateScope};
use autumn_harvest::audit::{OP_GATE_CREATE, OP_GATE_LIFT, TARGET_GATE};
use autumn_harvest_sqlite::{FleetGateStore, SqliteError, admission_producer_contract};
use autumn_web::error::AutumnError;
use autumn_web::reexports::axum;
use axum::Json;
use axum::Router;
use axum::extract::{Path, State};
use axum::http::{HeaderMap, StatusCode};
use axum::middleware;
use axum::response::{IntoResponse, Response};
use axum::routing::{delete, get, post};
use serde::Deserialize;
use serde_json::json;

use super::HarvestSqliteError;
use super::api::{ApiState, map_error};
use super::forwarded::{CreateGate, LiftGate};
use super::ops::{Audit, audit};
use crate::api::HarvestApiState;

/// The route label of a create.
const CREATE_ROUTE: &str = "POST /admin/gates";

/// The route label of a lift.
const LIFT_ROUTE: &str = "DELETE /admin/gates/{id}";

/// The admission gate routes.
pub fn routes(flags: &HarvestApiState) -> Router<ApiState> {
    let admin = middleware::from_fn_with_state(flags.clone(), crate::api::require_harvest_admin);
    Router::new()
        .route(
            "/admin/gates",
            get(list).merge(post(create).route_layer(admin.clone())),
        )
        .route("/admin/gates/{id}", delete(lift).route_layer(admin))
}

/// The body of `POST /admin/gates`, as on Postgres.
#[derive(Debug, Deserialize)]
pub(super) struct SqliteCreateGateRequest {
    scope_kind: String,
    scope_value: Option<String>,
    reason: String,
    message: Option<String>,
    #[serde(
        default,
        deserialize_with = "autumn_harvest::time::parse::de::optional"
    )]
    expires_at: Option<jiff::Timestamp>,
}

/// The path of a lift. A tenant route adds the tenant, so a bare
/// `Path<Uuid>` would refuse it.
#[derive(Deserialize)]
struct GateParams {
    id: uuid::Uuid,
}

/// The flat Postgres `400` body.
fn bad_request(message: &str) -> Response {
    (StatusCode::BAD_REQUEST, Json(json!({ "error": message }))).into_response()
}

/// The gate store of the fleet, for a request that names no file.
///
/// One file has no such store, and an app with an in-memory control
/// database has none either. A request of one tenant file gets `None` too, because
/// that file keeps its own gates.
fn fleet_store(state: &ApiState) -> Option<Arc<FleetGateStore>> {
    if super::api::request_file().is_some() {
        return None;
    }
    state.gates.get().cloned()
}

/// Run `job` on the gate store of the fleet, off the async workers.
///
/// A refusal of the gate rules keeps its error. Any other error means that
/// the control database did not answer, so it becomes a `503`.
async fn on_store<T: Send + 'static>(
    store: Arc<FleetGateStore>,
    job: impl FnOnce(&FleetGateStore) -> Result<T, SqliteError> + Send + 'static,
) -> Result<T, HarvestSqliteError> {
    let answer = tokio::task::spawn_blocking(move || job(&store))
        .await
        .map_err(|error| unanswered(&error))?;
    answer.map_err(|error| match error {
        SqliteError::InvalidGate(_) | SqliteError::GateLimitReached { .. } => {
            HarvestSqliteError::Sqlite(error)
        }
        other => unanswered(&other),
    })
}

/// The `503` of a gate store that did not answer.
fn unanswered(error: &dyn std::fmt::Display) -> HarvestSqliteError {
    HarvestSqliteError::Remote {
        status: StatusCode::SERVICE_UNAVAILABLE.as_u16(),
        message: format!(
            "the admission gate store of the control database did not answer: {error}"
        ),
    }
}

/// The gates that are not lifted, oldest first: those of the fleet store,
/// else those of the file of the request.
///
/// # Errors
///
/// Returns the HTTP form of a store or a file that does not answer.
pub(super) async fn listed_gates(state: &ApiState) -> Result<Vec<AdmissionGate>, AutumnError> {
    match fleet_store(state) {
        Some(store) => on_store(store, FleetGateStore::gates).await,
        None => {
            state
                .handle()?
                .read(autumn_harvest_sqlite::SqliteReader::admission_gates)
                .await
        }
    }
    .map_err(map_error)
}

/// Lift the gate `id` in the fleet store, else in the file of the request.
/// The answer says whether a live gate was lifted.
///
/// # Errors
///
/// Returns the error of a store or a file that does not answer.
pub(super) async fn lift_gate(
    state: &ApiState,
    id: uuid::Uuid,
    actor: String,
) -> Result<bool, AutumnError> {
    match fleet_store(state) {
        Some(store) => on_store(store, move |store| store.lift_gate(id, &actor)).await,
        None => state.handle()?.forward(LiftGate { id, actor }).await,
    }
    .map_err(map_error)
}

/// `GET /admin/gates`: the gates that are not lifted, and the producer
/// contract of this backend.
async fn list(State(state): State<ApiState>) -> Result<Response, AutumnError> {
    let gates = listed_gates(&state).await?;
    let views: Vec<AdmissionGateView> = gates.into_iter().map(AdmissionGateView::from).collect();
    let body = json!({ "gates": views, "producers": admission_producer_contract() });
    Ok((StatusCode::OK, Json(body)).into_response())
}

/// `POST /admin/gates`. A refused create writes a `failed` audit row, as on
/// Postgres. A refused scope writes none.
async fn create(
    State(state): State<ApiState>,
    headers: HeaderMap,
    Json(body): Json<SqliteCreateGateRequest>,
) -> Result<Response, AutumnError> {
    if body.scope_kind == "fleet" && body.scope_value.is_some() {
        return Ok(bad_request(
            "scope_kind 'fleet' must not include a scope_value",
        ));
    }
    let Some(scope) = GateScope::from_db(&body.scope_kind, body.scope_value.as_deref()) else {
        return Ok(bad_request(&format!(
            "unknown scope_kind '{}'",
            body.scope_kind
        )));
    };
    let (actor, _, _) = crate::api::audit_context(&headers, &state.flags);
    let created = if let Some(store) = fleet_store(&state) {
        let SqliteCreateGateRequest {
            reason,
            message,
            expires_at,
            ..
        } = body;
        on_store(store, move |store| {
            store.create_gate(&scope, &reason, message.as_deref(), &actor, expires_at)
        })
        .await
        .map(AdmissionGateView::from)
    } else {
        let write = CreateGate {
            scope_kind: body.scope_kind,
            scope_value: body.scope_value,
            reason: body.reason,
            message: body.message,
            actor,
            expires_at: body.expires_at,
        };
        state.handle()?.forward(write).await
    };
    match created {
        Ok(gate) => {
            let id = gate.id.to_string();
            let row = Audit {
                operation: OP_GATE_CREATE,
                target_type: TARGET_GATE,
                target_id: Some(&id),
                route: CREATE_ROUTE,
            };
            audit(&state, &headers, &row, None).await;
            Ok((StatusCode::CREATED, Json(gate)).into_response())
        }
        Err(error) => {
            let row = Audit {
                operation: OP_GATE_CREATE,
                target_type: TARGET_GATE,
                target_id: None,
                route: CREATE_ROUTE,
            };
            audit(&state, &headers, &row, Some(error.to_string())).await;
            // A refusal is the flat Postgres body: `400`, or `429` at the cap.
            let status = match &error {
                HarvestSqliteError::Sqlite(SqliteError::InvalidGate(_)) => StatusCode::BAD_REQUEST,
                HarvestSqliteError::Sqlite(SqliteError::GateLimitReached { .. }) => {
                    StatusCode::TOO_MANY_REQUESTS
                }
                _ => return Err(map_error(error)),
            };
            let body = json!({ "error": error.to_string() });
            Ok((status, Json(body)).into_response())
        }
    }
}

/// `DELETE /admin/gates/{id}`. A lift of an unknown or lifted gate answers
/// `{"lifted": false}` with no audit row, as on Postgres.
async fn lift(
    State(state): State<ApiState>,
    headers: HeaderMap,
    Path(GateParams { id }): Path<GateParams>,
) -> Result<Response, AutumnError> {
    let (actor, _, _) = crate::api::audit_context(&headers, &state.flags);
    let lifted = lift_gate(&state, id, actor).await?;
    if lifted {
        let id = id.to_string();
        let row = Audit {
            operation: OP_GATE_LIFT,
            target_type: TARGET_GATE,
            target_id: Some(&id),
            route: LIFT_ROUTE,
        };
        audit(&state, &headers, &row, None).await;
    }
    Ok((StatusCode::OK, Json(json!({ "lifted": lifted }))).into_response())
}
