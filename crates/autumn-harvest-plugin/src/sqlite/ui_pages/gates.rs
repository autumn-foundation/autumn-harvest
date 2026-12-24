//! `GET ui/admin/gates` and its lift form.
//!
//! The page renders with the Postgres render function. The gates live in
//! the Harvest file of the request, as the JSON routes read and write them.
//! The lift form lifts through the same forwarded write as
//! `DELETE /admin/gates/{id}`. It then goes back to the list, as on
//! Postgres.

use autumn_harvest::admission_gate::AdmissionGate;
use autumn_harvest::audit::{OP_GATE_LIFT, SOURCE_UI, STATUS_SUCCEEDED, TARGET_GATE};
use autumn_harvest::models::AdmissionGateRow;
use autumn_harvest_sqlite::SqliteReader;
use autumn_web::error::AutumnError;
use autumn_web::reexports::axum;
use axum::extract::{Path, State};
use axum::http::HeaderMap;
use axum::response::Redirect;
use maud::Markup;
use serde::Deserialize;

use super::super::api::{ApiState, map_error};
use super::super::forwarded::LiftGate;
use super::super::ops::{Audit, AuditOutcome, audit_outcome};

/// The actor of a lift from the page, as on Postgres.
const UI_ACTOR: &str = "ui";

/// The path of a lift. A tenant route adds the tenant, so a bare
/// `Path<Uuid>` would refuse it.
#[derive(Deserialize)]
pub(super) struct GateParams {
    id: uuid::Uuid,
}

/// The Postgres row of a gate that is not lifted.
fn row_of(gate: AdmissionGate) -> AdmissionGateRow {
    AdmissionGateRow {
        id: gate.id.0,
        scope_kind: gate.scope.kind_str().to_owned(),
        scope_value: gate.scope.value_str(),
        reason: gate.reason,
        message: gate.message,
        created_by: gate.created_by,
        created_at: gate.created_at,
        expires_at: gate.expires_at,
        lifted_at: None,
        lifted_by: None,
    }
}

/// `GET ui/admin/gates`: the gates that are not lifted, oldest first.
pub(super) async fn list(State(state): State<ApiState>) -> Result<Markup, AutumnError> {
    let gates = state
        .handle()?
        .read(SqliteReader::admission_gates)
        .await
        .map_err(map_error)?;
    let rows: Vec<AdmissionGateRow> = gates.into_iter().map(row_of).collect();
    Ok(crate::ui::render_gates_page(&rows))
}

/// `POST ui/admin/gates/{id}/lift`. Admin only.
///
/// A lift that changes a gate writes one audit row with the actor and the
/// source `ui`. A lift of an unknown or lifted gate, or a failed write,
/// writes none. Each outcome goes back to the list, as on Postgres.
pub(super) async fn lift(
    State(state): State<ApiState>,
    headers: HeaderMap,
    Path(GateParams { id }): Path<GateParams>,
) -> Redirect {
    let back = Redirect::to(crate::ui::GATE_LIST_FROM_LIFT);
    let Ok(handle) = state.handle() else {
        return back;
    };
    let write = LiftGate {
        id,
        actor: UI_ACTOR.to_owned(),
    };
    if matches!(handle.forward(write).await, Ok(true)) {
        let id = id.to_string();
        let row = Audit {
            operation: OP_GATE_LIFT,
            target_type: TARGET_GATE,
            target_id: Some(&id),
            route: crate::ui::GATE_LIFT_UI_ROUTE,
        };
        let outcome = AuditOutcome {
            status: STATUS_SUCCEEDED,
            summary: None,
            shard_id: None,
            idempotency_key: None,
            actor: Some(UI_ACTOR),
            source: Some(SOURCE_UI),
        };
        audit_outcome(&state, &headers, &row, &outcome).await;
    }
    back
}
