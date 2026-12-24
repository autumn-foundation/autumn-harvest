//! Completion trigger routes.

use super::db_access::acquire_conn;
use super::errors::map_error;
use super::reserved_names::ReservedWorkflowType;
use super::state::HarvestApiState;
use crate::HarvestDbPool;
use autumn_harvest::completion_trigger::{
    CompletionTriggerRequest, CompletionTriggerView, InputMapping, TerminalState,
    TriggerRequestError,
};
use autumn_harvest::error::database_error;
use autumn_harvest::models::{CompletionTriggerDb, NewCompletionTriggerDb};
use autumn_harvest::types::ShardId;
use autumn_web::error::AutumnError;
use autumn_web::reexports::axum;
use axum::http::StatusCode;
use axum::{Extension, Json};
use diesel::{ExpressionMethods, QueryDsl, SelectableHelper};
use diesel_async::RunQueryDsl;
use jiff_diesel::ToDiesel;
use serde::{Deserialize, Serialize};
use std::collections::HashMap;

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
        Err(e @ TriggerRequestError::StaticTrigger(_)) => {
            return Err(AutumnError::conflict_msg(e.to_string()));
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
    let mut original_states = HashMap::new();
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

    // The builder owns a static trigger. The next boot sync overwrites or
    // deletes a route change, so the route refuses the id with `409`.
    let static_refusal =
        || AutumnError::conflict_msg(TriggerRequestError::StaticTrigger(trigger_id).to_string());
    if original_states
        .values()
        .any(|row| row.as_ref().is_some_and(|row| row.is_static))
    {
        return Err(static_refusal());
    }

    let mut inserted_row = None;
    let mut completed_shards = Vec::new();

    for (shard, shard_pool) in pool.iter_shards() {
        let mut conn = match acquire_conn(shard_pool).await {
            Ok(c) => c,
            Err(e) => {
                let unrestored =
                    restore_shards(&pool, &completed_shards, &original_states, trigger_id).await;
                return Err(with_unrestored(e, trigger_id, &unrestored));
            }
        };

        // The filter keeps a static row that a boot sync wrote after the
        // read above. The upsert then returns no row.
        let upsert =
            diesel::insert_into(autumn_harvest::schema::harvest_completion_triggers::table)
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
                ));
        let upsert = diesel::query_dsl::methods::FilterDsl::filter(
            upsert,
            triggers_dsl::is_static.eq(false),
        );
        let row = match upsert
            .get_result::<CompletionTriggerDb>(&mut conn)
            .await
            .optional()
        {
            Ok(Some(r)) => r,
            Ok(None) => {
                let unrestored =
                    restore_shards(&pool, &completed_shards, &original_states, trigger_id).await;
                return Err(with_unrestored(static_refusal(), trigger_id, &unrestored));
            }
            Err(e) => {
                let unrestored =
                    restore_shards(&pool, &completed_shards, &original_states, trigger_id).await;
                let error = map_error(database_error(e));
                return Err(with_unrestored(error, trigger_id, &unrestored));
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

/// Restore the trigger rows of `completed` to `original`, after a failed
/// write on a later shard.
///
/// A shard whose row did not exist loses the new row. The restore is best
/// effort. A failed restore leaves that shard with the new row. So each
/// failure is logged at error level, and the function returns the shards
/// that it could not restore.
async fn restore_shards(
    pool: &HarvestDbPool,
    completed: &[ShardId],
    original: &HashMap<ShardId, Option<CompletionTriggerDb>>,
    trigger_id: uuid::Uuid,
) -> Vec<ShardId> {
    let mut unrestored = Vec::new();
    for shard in completed {
        let old_row = original.get(shard).and_then(Option::as_ref);
        if let Err(error) = restore_shard(pool, *shard, old_row, trigger_id).await {
            tracing::error!(
                %trigger_id,
                %shard,
                %error,
                "completion trigger restore failed; the shard keeps the new row"
            );
            unrestored.push(*shard);
        }
    }
    unrestored
}

/// Restore the trigger row of one shard to `old_row`, or delete it when
/// `old_row` is `None`.
async fn restore_shard(
    pool: &HarvestDbPool,
    shard: ShardId,
    old_row: Option<&CompletionTriggerDb>,
    trigger_id: uuid::Uuid,
) -> Result<(), String> {
    use autumn_harvest::schema::harvest_completion_triggers::dsl as triggers_dsl;

    let mut conn = acquire_conn(pool.pool_for(shard))
        .await
        .map_err(|error| error.message())?;
    let target = autumn_harvest::schema::harvest_completion_triggers::table
        .filter(triggers_dsl::id.eq(trigger_id));
    let written = if let Some(old_row) = old_row {
        diesel::update(target)
            .set((
                triggers_dsl::source_workflow_name.eq(&old_row.source_workflow_name),
                triggers_dsl::terminal_states.eq(&old_row.terminal_states),
                triggers_dsl::target_workflow_name.eq(&old_row.target_workflow_name),
                triggers_dsl::input_mapping.eq(&old_row.input_mapping),
                triggers_dsl::queue_name.eq(&old_row.queue_name),
                triggers_dsl::is_static.eq(old_row.is_static),
                triggers_dsl::created_at.eq(old_row.created_at.to_diesel()),
                triggers_dsl::updated_at.eq(old_row.updated_at.to_diesel()),
                triggers_dsl::condition.eq(&old_row.condition),
            ))
            .execute(&mut conn)
            .await
    } else {
        diesel::delete(target).execute(&mut conn).await
    };
    written.map(drop).map_err(|error| error.to_string())
}

/// Name the shards that a failed restore left with the new row.
///
/// The error keeps its status. An empty list returns the error unchanged.
/// The SQLite route names its files with the same message.
pub fn with_unrestored<S: std::fmt::Display>(
    error: AutumnError,
    trigger_id: uuid::Uuid,
    unrestored: &[S],
) -> AutumnError {
    if unrestored.is_empty() {
        return error;
    }
    let shards = unrestored
        .iter()
        .map(ToString::to_string)
        .collect::<Vec<_>>()
        .join(", ");
    AutumnError::internal_server_error_msg(format!(
        "{}; the restore of completion trigger {trigger_id} failed, unrestored shards: [{shards}]",
        error.message()
    ))
    .with_status(error.status())
}
