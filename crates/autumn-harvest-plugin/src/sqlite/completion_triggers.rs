//! The completion trigger routes on SQLite.
//!
//! Each route keeps its Postgres path, status codes and body. The list is
//! open to each caller, as on Postgres. A create needs harvest admin.
//! Neither route writes an audit row, as on Postgres. The core decode
//! refuses a request with the Postgres reason, in the Postgres order. The
//! triggers live in the Harvest file, and the terminal transaction of each
//! source run reads them.

use autumn_harvest::completion_trigger::{
    CompletionTrigger, CompletionTriggerRequest, CompletionTriggerView, TriggerRequestError,
};
use autumn_harvest_sqlite::SqliteError;
use autumn_web::error::AutumnError;
use autumn_web::reexports::axum;
use axum::extract::State;
use axum::http::StatusCode;
use axum::middleware;
use axum::response::{IntoResponse, Response};
use axum::routing::{get, post};
use axum::{Json, Router};

use super::HarvestSqliteError;
use super::api::{ApiState, map_error};
use crate::api::{CreateCompletionTriggerRequest, HarvestApiState, ReservedWorkflowType};

/// The completion trigger routes.
pub fn routes(flags: &HarvestApiState) -> Router<ApiState> {
    let admin = middleware::from_fn_with_state(flags.clone(), crate::api::require_harvest_admin);
    Router::new().route(
        "/admin/completion-triggers",
        get(list).merge(post(create).route_layer(admin)),
    )
}

/// `GET /admin/completion-triggers`: each trigger of the file, the oldest
/// first. The reader serves it, so a front process lists the triggers that
/// the driver of the file stores.
async fn list(
    State(state): State<ApiState>,
) -> Result<Json<Vec<CompletionTriggerView>>, AutumnError> {
    let triggers = state
        .handle()?
        .read(autumn_harvest_sqlite::SqliteReader::completion_triggers)
        .await
        .map_err(map_error)?;
    Ok(Json(triggers))
}

/// `POST /admin/completion-triggers`: create or replace a trigger.
///
/// A reserved target is a `403` before any other check. An unknown source
/// or target is a `404`, and a guard that does not decode is a `400`. The
/// id of a static trigger is a `409`. A new or replaced row is a `201`.
async fn create(
    State(state): State<ApiState>,
    Json(request): Json<CreateCompletionTriggerRequest>,
) -> Result<Response, AutumnError> {
    if let Some(refusal) = ReservedWorkflowType::check(&request.target_workflow_name) {
        return Ok(refusal.response());
    }
    let handle = state.handle()?;
    let registration = match CompletionTriggerRequest::from(request).decode(
        |name| ReservedWorkflowType::check(name).is_some(),
        |name| handle.workflow_info(name).is_some(),
    ) {
        Ok(registration) => registration,
        Err(TriggerRequestError::ReservedTarget(workflow_name)) => {
            return Ok(ReservedWorkflowType { workflow_name }.response());
        }
        Err(
            error @ (TriggerRequestError::SourceNotRegistered(_)
            | TriggerRequestError::TargetNotRegistered(_)),
        ) => return Err(AutumnError::not_found_msg(error.to_string())),
        Err(error @ TriggerRequestError::InvalidCondition(_)) => {
            return Err(AutumnError::bad_request_msg(error.to_string()));
        }
        Err(error @ TriggerRequestError::StaticTrigger(_)) => {
            return Err(AutumnError::conflict_msg(error.to_string()));
        }
    };
    registration
        .columns()
        .map_err(|(column, e)| AutumnError::bad_request_msg(format!("invalid {column}: {e}")))?;
    let trigger = CompletionTrigger::from(registration);
    let stored = handle
        .run(move |runtime| runtime.put_completion_trigger(&trigger))
        .await
        .and_then(|put| put.map_err(HarvestSqliteError::Sqlite));
    match stored {
        Ok(view) => Ok((StatusCode::CREATED, Json(view)).into_response()),
        Err(HarvestSqliteError::Sqlite(SqliteError::StaticCompletionTrigger(id))) => Err(
            AutumnError::conflict_msg(TriggerRequestError::StaticTrigger(id).to_string()),
        ),
        Err(error) => Err(map_error(error)),
    }
}
