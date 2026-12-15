//! The admission gate admin routes on SQLite.
//!
//! Each route keeps its Postgres path, status codes and body. The list is
//! open to each caller, as on Postgres. A create and a lift need harvest
//! admin. The gates live in the Harvest file, and each start producer of the
//! runtime reads them in its start transaction.

// An audit route label names an axum path parameter, not a format argument.
#![allow(clippy::literal_string_with_formatting_args)]

use autumn_harvest::admission_gate::{AdmissionGateView, GateScope};
use autumn_harvest::audit::{OP_GATE_CREATE, OP_GATE_LIFT, TARGET_GATE};
use autumn_harvest_sqlite::{SqliteError, admission_producer_contract};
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

/// `GET /admin/gates`: the gates that are not lifted, and the producer
/// contract of this backend.
async fn list(State(state): State<ApiState>) -> Result<Response, AutumnError> {
    let gates = state
        .handle()?
        .run(|runtime| runtime.admission_gates())
        .await
        .and_then(|read| read.map_err(HarvestSqliteError::Sqlite))
        .map_err(map_error)?;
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
    let created = state
        .handle()?
        .run(move |runtime| {
            runtime.create_admission_gate(
                &scope,
                &body.reason,
                body.message.as_deref(),
                &actor,
                body.expires_at,
            )
        })
        .await
        .and_then(|made| made.map_err(HarvestSqliteError::Sqlite));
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
            Ok((StatusCode::CREATED, Json(AdmissionGateView::from(gate))).into_response())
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
    let lifted = state
        .handle()?
        .run(move |runtime| runtime.lift_admission_gate(id, &actor))
        .await
        .and_then(|lift| lift.map_err(HarvestSqliteError::Sqlite))
        .map_err(map_error)?;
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
