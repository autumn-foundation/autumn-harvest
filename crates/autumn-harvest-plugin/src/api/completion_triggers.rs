//! Completion trigger routes.

use super::db_access::acquire_conn;
use super::errors::map_error;
use super::reserved_names::ReservedWorkflowType;
use super::state::HarvestApiState;
use autumn_harvest::completion_trigger::{
    CompletionTriggerRequest, CompletionTriggerView, InputMapping, TerminalState,
    TriggerRequestError,
};
use autumn_harvest::error::database_error;
use autumn_harvest::models::{CompletionTriggerDb, NewCompletionTriggerDb};
use autumn_web::error::AutumnError;
use autumn_web::reexports::axum;
use axum::http::StatusCode;
use axum::{Extension, Json};
use diesel::{ExpressionMethods, QueryDsl, SelectableHelper};
use diesel_async::RunQueryDsl;
use jiff_diesel::ToDiesel;
use serde::{Deserialize, Serialize};

#[derive(Debug, Deserialize, Serialize)]
pub struct CreateCompletionTriggerRequest {
    pub id: Option<uuid::Uuid>,
    pub source_workflow_name: String,
    pub terminal_states: Option<Vec<TerminalState>>,
    pub target_workflow_name: String,
    pub input_mapping: Option<InputMapping>,
    pub queue_name: Option<String>,
    /// Optional output guard, carried as raw JSON and decoded explicitly by the handler
    /// (`decode_trigger_condition`). As a `TriggerCondition`, an unknown operator would reach
    /// axum's `Json` extractor. That rejects data-shape errors with a **422** and a plain-text
    /// body. The handler-level decode gives the documented `400` JSON error for unknown operators,
    /// over-cap trees and malformed paths. `None` = unconditional (legacy behavior).
    #[serde(default)]
    pub condition: Option<serde_json::Value>,
}

impl From<CreateCompletionTriggerRequest> for CompletionTriggerRequest {
    fn from(request: CreateCompletionTriggerRequest) -> Self {
        Self {
            id: request.id,
            source_workflow_name: request.source_workflow_name,
            terminal_states: request.terminal_states,
            target_workflow_name: request.target_workflow_name,
            input_mapping: request.input_mapping,
            queue_name: request.queue_name,
            condition: request.condition,
        }
    }
}

pub(super) async fn list_completion_triggers(
    Extension(api_state): Extension<HarvestApiState>,
) -> Result<Json<Vec<CompletionTriggerView>>, AutumnError> {
    use autumn_harvest::schema::harvest_completion_triggers::dsl as triggers_dsl;

    let pool = api_state.storage_pool().map_err(map_error)?;
    let runtime = api_state.runtime().map_err(map_error)?;
    let mut conn = acquire_conn(pool.pool_for(runtime.router().default_shard())).await?;

    let rows = triggers_dsl::harvest_completion_triggers
        .order(triggers_dsl::created_at.asc())
        .select(CompletionTriggerDb::as_select())
        .load(&mut conn)
        .await
        .map_err(database_error)
        .map_err(map_error)?;

    Ok(Json(
        rows.into_iter().map(CompletionTriggerView::from).collect(),
    ))
}

/// `POST /admin/completion-triggers` — create or replace a completion trigger.
///
/// The trigger starts a run of `target_workflow_name` when a source run
/// ends. So a reserved target type gets `403` before any other check (issue
/// #2972). This route has no audit operation, so the refusal writes no row.
#[allow(clippy::too_many_lines)]
pub(super) async fn create_completion_trigger(
    Extension(api_state): Extension<HarvestApiState>,
    Json(request): Json<CreateCompletionTriggerRequest>,
) -> Result<axum::response::Response, AutumnError> {
    use autumn_harvest::schema::harvest_completion_triggers::dsl as triggers_dsl;
    use axum::response::IntoResponse as _;
    use diesel::prelude::*;
    use diesel_async::RunQueryDsl;

    if let Some(refusal) = ReservedWorkflowType::check(&request.target_workflow_name) {
        return Ok(refusal.response());
    }

    let runtime = api_state.runtime().map_err(map_error)?;
    // Core holds the defaults and the checks, so the SQLite route refuses a
    // request with the same reason. Output-guard decode + boundedness validation: reject at
    // registration with a 400 JSON error, never silently drop. Decoding
    // happens here (not in the Json extractor) so an unknown operator gets
    // the documented 400 rather than axum's 422 plain-text rejection.
    let registration = match CompletionTriggerRequest::from(request).decode(
        |name| ReservedWorkflowType::check(name).is_some(),
        |name| runtime.registry.workflows.contains_key(name),
    ) {
        Ok(registration) => registration,
        Err(TriggerRequestError::ReservedTarget(workflow_name)) => {
            return Ok(ReservedWorkflowType { workflow_name }.response());
        }
        Err(
            e @ (TriggerRequestError::SourceNotRegistered(_)
            | TriggerRequestError::TargetNotRegistered(_)),
        ) => return Err(AutumnError::not_found_msg(e.to_string())),
        Err(e @ TriggerRequestError::InvalidCondition(_)) => {
            return Err(AutumnError::bad_request_msg(e.to_string()));
        }
    };
    let trigger_id = registration.id;
    let columns = registration
        .columns()
        .map_err(|(column, e)| AutumnError::bad_request_msg(format!("invalid {column}: {e}")))?;

    let new_row = NewCompletionTriggerDb {
        id: trigger_id,
        source_workflow_name: registration.source_workflow_name,
        terminal_states: columns.terminal_states,
        target_workflow_name: registration.target_workflow_name,
        input_mapping: columns.input_mapping,
        queue_name: registration.queue_name,
        is_static: false,
        condition: columns.condition,
    };

    let pool = api_state.storage_pool().map_err(map_error)?;

    // Read the existing trigger definitions from every shard, so a failure can restore them.
    let mut original_states = std::collections::HashMap::new();
    for (shard, shard_pool) in pool.iter_shards() {
        let mut conn = acquire_conn(shard_pool).await?;
        let existing = triggers_dsl::harvest_completion_triggers
            .filter(triggers_dsl::id.eq(trigger_id))
            .select(CompletionTriggerDb::as_select())
            .first::<CompletionTriggerDb>(&mut conn)
            .await
            .optional()
            .map_err(database_error)
            .map_err(map_error)?;
        original_states.insert(shard, existing);
    }

    let mut inserted_row = None;
    let mut completed_shards = Vec::new();

    for (shard, shard_pool) in pool.iter_shards() {
        let mut conn = match acquire_conn(shard_pool).await {
            Ok(c) => c,
            Err(e) => {
                for rolled_shard in completed_shards {
                    let rolled_pool = pool.pool_for(rolled_shard);
                    if let Ok(mut rollback_conn) = acquire_conn(rolled_pool).await {
                        if let Some(Some(old_row)) = original_states.get(&rolled_shard) {
                            let _ = diesel::update(
                                autumn_harvest::schema::harvest_completion_triggers::table
                                    .filter(triggers_dsl::id.eq(trigger_id)),
                            )
                            .set((
                                triggers_dsl::source_workflow_name
                                    .eq(&old_row.source_workflow_name),
                                triggers_dsl::terminal_states.eq(&old_row.terminal_states),
                                triggers_dsl::target_workflow_name
                                    .eq(&old_row.target_workflow_name),
                                triggers_dsl::input_mapping.eq(&old_row.input_mapping),
                                triggers_dsl::queue_name.eq(&old_row.queue_name),
                                triggers_dsl::is_static.eq(old_row.is_static),
                                triggers_dsl::created_at.eq(old_row.created_at.to_diesel()),
                                triggers_dsl::updated_at.eq(old_row.updated_at.to_diesel()),
                                triggers_dsl::condition.eq(&old_row.condition),
                            ))
                            .execute(&mut rollback_conn)
                            .await;
                        } else {
                            let _ = diesel::delete(
                                autumn_harvest::schema::harvest_completion_triggers::table
                                    .filter(triggers_dsl::id.eq(trigger_id)),
                            )
                            .execute(&mut rollback_conn)
                            .await;
                        }
                    }
                }
                return Err(e);
            }
        };

        let row =
            match diesel::insert_into(autumn_harvest::schema::harvest_completion_triggers::table)
                .values(&new_row)
                .on_conflict(triggers_dsl::id)
                .do_update()
                .set((
                    triggers_dsl::source_workflow_name.eq(&new_row.source_workflow_name),
                    triggers_dsl::terminal_states.eq(&new_row.terminal_states),
                    triggers_dsl::target_workflow_name.eq(&new_row.target_workflow_name),
                    triggers_dsl::input_mapping.eq(&new_row.input_mapping),
                    triggers_dsl::queue_name.eq(&new_row.queue_name),
                    triggers_dsl::condition.eq(&new_row.condition),
                    triggers_dsl::updated_at.eq(jiff::Timestamp::now().to_diesel()),
                ))
                .get_result::<CompletionTriggerDb>(&mut conn)
                .await
            {
                Ok(r) => r,
                Err(e) => {
                    for rolled_shard in completed_shards {
                        let rolled_pool = pool.pool_for(rolled_shard);
                        if let Ok(mut rollback_conn) = acquire_conn(rolled_pool).await {
                            if let Some(Some(old_row)) = original_states.get(&rolled_shard) {
                                let _ = diesel::update(
                                    autumn_harvest::schema::harvest_completion_triggers::table
                                        .filter(triggers_dsl::id.eq(trigger_id)),
                                )
                                .set((
                                    triggers_dsl::source_workflow_name
                                        .eq(&old_row.source_workflow_name),
                                    triggers_dsl::terminal_states.eq(&old_row.terminal_states),
                                    triggers_dsl::target_workflow_name
                                        .eq(&old_row.target_workflow_name),
                                    triggers_dsl::input_mapping.eq(&old_row.input_mapping),
                                    triggers_dsl::queue_name.eq(&old_row.queue_name),
                                    triggers_dsl::is_static.eq(old_row.is_static),
                                    triggers_dsl::created_at.eq(old_row.created_at.to_diesel()),
                                    triggers_dsl::updated_at.eq(old_row.updated_at.to_diesel()),
                                    triggers_dsl::condition.eq(&old_row.condition),
                                ))
                                .execute(&mut rollback_conn)
                                .await;
                            } else {
                                let _ = diesel::delete(
                                    autumn_harvest::schema::harvest_completion_triggers::table
                                        .filter(triggers_dsl::id.eq(trigger_id)),
                                )
                                .execute(&mut rollback_conn)
                                .await;
                            }
                        }
                    }
                    return Err(map_error(database_error(e)));
                }
            };

        inserted_row = Some(row);
        completed_shards.push(shard);
    }

    let inserted_row = inserted_row
        .ok_or_else(|| AutumnError::internal_server_error_msg("no database shards configured"))?;

    Ok((
        StatusCode::CREATED,
        Json(CompletionTriggerView::from(inserted_row)),
    )
        .into_response())
}
