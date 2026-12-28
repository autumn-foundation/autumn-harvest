//! `PATCH /tasks/{id}` on SQLite: set the priority of one task.
//!
//! The route keeps the Postgres path, body, status codes and audit row. It
//! needs harvest admin. A task lives in one Harvest file, so the write
//! goes to each file, as the Postgres route tries each shard. A `PENDING`
//! or a `RUNNING` task changes, and the answer has `updated: true`. A
//! running task keeps its claim, and its next attempt claims with the new
//! value. A task that waits in the task market takes the new value there
//! too. A task in a terminal state answers `updated: false`. No task is a
//! `404`. Only a change writes an audit row, as on Postgres.

use autumn_harvest::audit::{OP_TASK_REPRIORITIZE, STATUS_SUCCEEDED, TARGET_TASK};
use autumn_harvest::types::Priority;
use autumn_harvest_sqlite::TaskPriorityWrite;
use autumn_web::error::AutumnError;
use autumn_web::reexports::axum;
use axum::extract::rejection::JsonRejection;
use axum::extract::{Path, State};
use axum::http::{HeaderMap, StatusCode};
use axum::middleware;
use axum::response::{IntoResponse, Response};
use axum::routing::patch;
use axum::{Json, Router};
use serde::Deserialize;
use serde_json::json;

use super::api::ApiState;
use super::fanout::write_every_file;
use super::ops::{Audit, audit_row};

/// The audit label of the route.
const ROUTE: &str = "PATCH /tasks/{id}";

/// The body of the route, as on Postgres.
#[derive(Debug, Deserialize)]
struct PatchTaskPriority {
    priority: Priority,
}

/// The route. See the module docs for the admin gate.
pub fn routes(flags: &crate::api::HarvestApiState) -> Router<ApiState> {
    let admin = middleware::from_fn_with_state(flags.clone(), crate::api::require_harvest_admin);
    Router::new().route("/tasks/{id}", patch(patch_task_priority).route_layer(admin))
}

/// `PATCH /tasks/{id}`. A bad id or body is a `400`. A failed file is a
/// `500` unless another file holds the task.
async fn patch_task_priority(
    State(state): State<ApiState>,
    Path(raw_id): Path<String>,
    headers: HeaderMap,
    body: Result<Json<PatchTaskPriority>, JsonRejection>,
) -> Response {
    let Ok(task_id) = raw_id.parse::<uuid::Uuid>() else {
        return AutumnError::bad_request_msg(format!("invalid task id '{raw_id}'")).into_response();
    };
    let priority = match body {
        Ok(Json(body)) => body.priority,
        Err(rejection) => return rejection.into_response(),
    };
    let task_id = task_id.to_string();
    let id = &task_id;
    let applied = write_every_file(&state, false, |_, handle| async move {
        handle.set_task_priority(id, priority).await
    })
    .await;
    let mut write = TaskPriorityWrite::Missing;
    for (_, outcome) in &applied.per_shard {
        write = match (write, *outcome) {
            (_, TaskPriorityWrite::Updated) | (TaskPriorityWrite::Updated, _) => {
                TaskPriorityWrite::Updated
            }
            (_, TaskPriorityWrite::Terminal) | (TaskPriorityWrite::Terminal, _) => {
                TaskPriorityWrite::Terminal
            }
            _ => TaskPriorityWrite::Missing,
        };
    }
    if let Some(workers) = state.workers.get()
        && write == TaskPriorityWrite::Updated
        && let Err(error) =
            super::market::claim_state::set_waiting_priority(workers, id, priority.as_i32()).await
    {
        tracing::warn!(%error, task_id = %id, "the task market kept the old priority");
    }
    match write {
        TaskPriorityWrite::Updated => {
            let row = Audit {
                operation: OP_TASK_REPRIORITIZE,
                target_type: TARGET_TASK,
                target_id: Some(id),
                route: ROUTE,
            };
            audit_row(&state, &headers, &row, STATUS_SUCCEEDED, None, None).await;
            answer(id, priority, true)
        }
        TaskPriorityWrite::Terminal => answer(id, priority, false),
        TaskPriorityWrite::Missing if applied.failed.is_empty() => {
            AutumnError::not_found_msg(format!("task {id}")).into_response()
        }
        TaskPriorityWrite::Missing => {
            let failures: Vec<String> = applied
                .failed
                .iter()
                .map(|(shard, error)| format!("shard {shard}: {error}"))
                .collect();
            AutumnError::internal_server_error_msg(format!(
                "task priority write failed: {}",
                failures.join("; ")
            ))
            .into_response()
        }
    }
}

/// The Postgres answer of a write.
fn answer(task_id: &str, priority: Priority, updated: bool) -> Response {
    (
        StatusCode::OK,
        Json(json!({
            "task_id": task_id,
            "priority": priority.to_string(),
            "updated": updated,
        })),
    )
        .into_response()
}
