//! Schedule pause and delete, and their audit helpers.

use super::audit_list::audit_context;
use super::db_access::acquire_conn;
use super::errors::map_error;
use super::parsing::parse_uuid;
use super::state::HarvestApiState;
use super::workflow_bodies::BasicAck;
use crate::state::HarvestDbPool;
use autumn_harvest::audit::{
    self, OP_BATCH_SUBMIT, OP_SCHEDULE_DELETE, OP_SCHEDULE_PAUSE, OP_SCHEDULE_RESUME,
    STATUS_FAILED, STATUS_SUCCEEDED, TARGET_BATCH, TARGET_DEAD_LETTER, TARGET_SCHEDULE,
};
use autumn_harvest::error::database_error;
use autumn_harvest::models::NewAuditRecord;
use autumn_web::error::AutumnError;
use autumn_web::reexports::axum;
use axum::extract::Path;
use axum::{Extension, Json};
use diesel::{
    BoolExpressionMethods, ExpressionMethods, OptionalExtension, QueryDsl, SelectableHelper,
};
use diesel_async::RunQueryDsl;
use jiff_diesel::ToDiesel;
use serde::{Deserialize, Serialize};

#[allow(clippy::too_many_lines)]
pub(super) async fn set_schedule_paused(
    api_state: &HarvestApiState,
    id_str: &str,
    paused: bool,
    reason: Option<&str>,
    headers: &axum::http::HeaderMap,
) -> Result<Json<BasicAck>, AutumnError> {
    use autumn_harvest::schema::harvest_schedules::dsl;

    let (actor, source, request_id) = audit_context(headers, api_state);
    let operation = if paused {
        OP_SCHEDULE_PAUSE
    } else {
        OP_SCHEDULE_RESUME
    };
    let route = if paused {
        "POST /admin/schedules/{id}/pause"
    } else {
        "POST /admin/schedules/{id}/resume"
    };

    let id = match parse_uuid(id_str, "schedule id") {
        Ok(u) => u,
        Err(e) => {
            if let Ok(pool) = api_state.storage_pool()
                && let Ok(mut conn) = acquire_conn(pool.default_pool()).await
            {
                let ar = NewAuditRecord {
                    actor: &actor,
                    operation,
                    target_type: TARGET_SCHEDULE,
                    target_id: Some(id_str),
                    route_or_command: route,
                    request_id: request_id.as_deref(),
                    idempotency_key: None,
                    status: STATUS_FAILED,
                    error_summary: Some("malformed schedule id"),
                    shard_id: None,
                    source: &source,
                };
                let _ = audit::insert_audit(&mut conn, &ar).await;
            }
            return Err(e);
        }
    };
    let pool = api_state.storage_pool().map_err(map_error)?;
    let id_str_owned = id.to_string();
    let now = jiff::Timestamp::now();

    let mut found_count = 0usize;
    for (_shard, shard_pool) in pool.iter_shards() {
        let mut conn = acquire_conn(shard_pool).await?;

        // Atomic conditional UPDATE: only applies when `is_paused` differs from
        // the requested state. The `filter(dsl::is_paused.ne(paused))` predicate
        // puts the idempotency check inside the UPDATE. So no SELECT-then-UPDATE
        // race lets two concurrent requests both overwrite paused_at/paused_by.
        let rows_updated: usize = if paused {
            // Pause: set metadata only on the transition false → true.
            diesel::update(
                dsl::harvest_schedules
                    .find(id)
                    .filter(dsl::is_paused.ne(true)),
            )
            .set((
                dsl::is_paused.eq(true),
                dsl::paused_at.eq(Some(now).to_diesel()),
                dsl::paused_by.eq(Some(actor.as_str())),
                dsl::pause_reason.eq(reason),
                dsl::updated_at.eq(now.to_diesel()),
            ))
            .execute(&mut conn)
            .await
            .map_err(database_error)
            .map_err(map_error)?
        } else {
            // Resume: clear manual-pause metadata AND auto-pause state (issue #360).
            // Reset consecutive_failure_count to 0 so the counter starts fresh
            // and does not immediately re-trigger auto-pause on the next tick.
            // The filter matches `is_paused = true OR auto_paused_at IS NOT NULL`
            // so an auto-paused schedule can be resumed even when `is_paused = false`,
            // while a fully-active schedule receives no unnecessary UPDATE.
            diesel::update(
                dsl::harvest_schedules.find(id).filter(
                    dsl::is_paused
                        .ne(false)
                        .or(dsl::auto_paused_at.is_not_null()),
                ),
            )
            .set((
                dsl::is_paused.eq(false),
                dsl::paused_at.eq(None::<jiff_diesel::Timestamp>),
                dsl::paused_by.eq(None::<&str>),
                dsl::pause_reason.eq(None::<&str>),
                dsl::auto_paused_at.eq(None::<jiff_diesel::Timestamp>),
                dsl::consecutive_failure_count.eq(0),
                dsl::updated_at.eq(now.to_diesel()),
            ))
            .execute(&mut conn)
            .await
            .map_err(database_error)
            .map_err(map_error)?
        };

        if rows_updated == 0 {
            // Either not on this shard, or already in the requested state.
            // Distinguish the two with a cheap existence check.
            let exists: bool = diesel::select(diesel::dsl::exists(dsl::harvest_schedules.find(id)))
                .get_result(&mut conn)
                .await
                .map_err(database_error)
                .map_err(map_error)?;

            if !exists {
                continue; // not on this shard — try the next one
            }
            // Already in the requested state: idempotent no-op.
        }
        found_count += 1;

        let ar = NewAuditRecord {
            actor: &actor,
            operation,
            target_type: TARGET_SCHEDULE,
            target_id: Some(id_str_owned.as_str()),
            route_or_command: route,
            request_id: request_id.as_deref(),
            idempotency_key: None,
            status: STATUS_SUCCEEDED,
            error_summary: None,
            shard_id: None,
            source: &source,
        };
        audit::insert_audit(&mut conn, &ar)
            .await
            .map_err(map_error)?;
        break;
    }

    if found_count == 0 {
        if let Ok(mut conn) = acquire_conn(pool.default_pool()).await {
            let ar = NewAuditRecord {
                actor: &actor,
                operation,
                target_type: TARGET_SCHEDULE,
                target_id: Some(id_str_owned.as_str()),
                route_or_command: route,
                request_id: request_id.as_deref(),
                idempotency_key: None,
                status: STATUS_FAILED,
                error_summary: Some("schedule not found"),
                shard_id: None,
                source: &source,
            };
            let _ = audit::insert_audit(&mut conn, &ar).await;
        }
        return Err(AutumnError::not_found_msg(format!("schedule {id}")));
    }
    Ok(Json(BasicAck { ok: true }))
}

pub(super) async fn batch_submit_audit_failed(
    api_state: &HarvestApiState,
    actor: &str,
    source: &str,
    request_id: Option<&str>,
    idempotency_key: Option<&str>,
    error_summary: &str,
) {
    let Ok(pool) = api_state.storage_pool() else {
        return;
    };
    let Ok(mut conn) = acquire_conn(pool.default_pool()).await else {
        return;
    };
    let ar = NewAuditRecord {
        actor,
        operation: OP_BATCH_SUBMIT,
        target_type: TARGET_BATCH,
        target_id: None,
        route_or_command: "POST /batch-operations",
        request_id,
        idempotency_key,
        status: STATUS_FAILED,
        error_summary: Some(error_summary),
        shard_id: None,
        source,
    };
    let _ = audit::insert_audit(&mut conn, &ar).await;
}

pub(super) async fn dlq_bulk_audit_reject_empty_filter(
    api_state: &HarvestApiState,
    actor: &str,
    source: &str,
    request_id: Option<&str>,
    operation: &'static str,
    route: &'static str,
) {
    let Ok(pool) = api_state.storage_pool() else {
        return;
    };
    let Ok(mut conn) = acquire_conn(pool.default_pool()).await else {
        return;
    };
    let ar = NewAuditRecord {
        actor,
        operation,
        target_type: TARGET_DEAD_LETTER,
        target_id: None,
        route_or_command: route,
        request_id,
        idempotency_key: None,
        status: STATUS_FAILED,
        error_summary: Some("empty bulk filter"),
        shard_id: None,
        source,
    };
    let _ = audit::insert_audit(&mut conn, &ar).await;
}

async fn schedule_delete_audit_failed(
    pool: &HarvestDbPool,
    actor: &str,
    source: &str,
    request_id: Option<&str>,
    id_str: &str,
    error_summary: &'static str,
) {
    if let Ok(mut conn) = acquire_conn(pool.default_pool()).await {
        let ar = NewAuditRecord {
            actor,
            operation: OP_SCHEDULE_DELETE,
            target_type: TARGET_SCHEDULE,
            target_id: Some(id_str),
            route_or_command: "DELETE /admin/schedules/{id}",
            request_id,
            idempotency_key: None,
            status: STATUS_FAILED,
            error_summary: Some(error_summary),
            shard_id: None,
            source,
        };
        let _ = audit::insert_audit(&mut conn, &ar).await;
    }
}

#[allow(clippy::too_many_lines)]
pub(super) async fn delete_schedule(
    Extension(api_state): Extension<HarvestApiState>,
    Path(id): Path<String>,
    headers: axum::http::HeaderMap,
) -> Result<Json<BasicAck>, AutumnError> {
    use autumn_harvest::models::HarvestSchedule;
    use autumn_harvest::schema::harvest_schedules::dsl;

    let (actor, source, request_id) = audit_context(&headers, &api_state);
    let route = "DELETE /admin/schedules/{id}";
    let pool = api_state.storage_pool().map_err(map_error)?;

    let id = match parse_uuid(&id, "schedule id") {
        Ok(u) => u,
        Err(e) => {
            schedule_delete_audit_failed(
                &pool,
                &actor,
                &source,
                request_id.as_deref(),
                &id,
                "malformed schedule id",
            )
            .await;
            return Err(e);
        }
    };
    let id_str = id.to_string();

    let mut deleted_count = 0usize;
    for (_shard, shard_pool) in pool.iter_shards() {
        let mut conn = acquire_conn(shard_pool).await?;
        let row: Option<HarvestSchedule> = dsl::harvest_schedules
            .find(id)
            .select(HarvestSchedule::as_select())
            .first(&mut conn)
            .await
            .optional()
            .map_err(database_error)
            .map_err(map_error)?;
        let Some(row) = row else {
            continue;
        };
        if row.dag_name.is_some() {
            schedule_delete_audit_failed(
                &pool,
                &actor,
                &source,
                request_id.as_deref(),
                &id_str,
                "dag-managed schedule cannot be deleted via API",
            )
            .await;
            return Err(AutumnError::bad_request_msg(format!(
                "schedule {id} is managed by the DAG catalog and cannot be deleted via API; \
                 remove the DAG definition to stop scheduling"
            )));
        }
        if let Some(ref wf_name) = row.workflow_name {
            let runtime = api_state.runtime().map_err(map_error)?;
            let is_code_managed = runtime
                .workflow_schedules()
                .iter()
                .any(|ws| ws.workflow_name == *wf_name);
            if is_code_managed {
                schedule_delete_audit_failed(
                    &pool,
                    &actor,
                    &source,
                    request_id.as_deref(),
                    &id_str,
                    "code-managed schedule cannot be deleted via API",
                )
                .await;
                return Err(AutumnError::bad_request_msg(format!(
                    "schedule {id} is managed by the in-process workflow schedule catalog \
                     and cannot be deleted via API; it will be re-created on the next \
                     scheduler tick"
                )));
            }
        }
        let n = diesel::delete(dsl::harvest_schedules.find(id))
            .execute(&mut conn)
            .await
            .map_err(database_error)
            .map_err(map_error)?;
        deleted_count += n;
        if deleted_count > 0 {
            let ar = NewAuditRecord {
                actor: &actor,
                operation: OP_SCHEDULE_DELETE,
                target_type: TARGET_SCHEDULE,
                target_id: Some(id_str.as_str()),
                route_or_command: route,
                request_id: request_id.as_deref(),
                idempotency_key: None,
                status: STATUS_SUCCEEDED,
                error_summary: None,
                shard_id: None,
                source: &source,
            };
            audit::insert_audit(&mut conn, &ar)
                .await
                .map_err(map_error)?;
            break;
        }
    }

    if deleted_count == 0 {
        schedule_delete_audit_failed(
            &pool,
            &actor,
            &source,
            request_id.as_deref(),
            &id_str,
            "schedule not found",
        )
        .await;
        return Err(AutumnError::not_found_msg(format!("schedule {id}")));
    }
    Ok(Json(BasicAck { ok: true }))
}

// ── Schedule trigger-now (issue #343) ─────────────────────────────────────────

/// Optional request body for `POST /admin/schedules/{id}/trigger`.
#[derive(Debug, Default, Deserialize)]
pub(super) struct ScheduleTriggerRequest {
    /// Free-text reason recorded in the audit trail.
    #[serde(default)]
    pub(super) reason: Option<String>,
    /// Optional override of the schedule's configured overlap policy.
    #[serde(default)]
    pub(super) overlap_policy: Option<String>,
}

/// Query parameters for `POST /admin/schedules/{id}/trigger`.
#[derive(Debug, Default, Deserialize)]
pub(super) struct TriggerScheduleQuery {
    /// If `true`, trigger even if the schedule is paused.
    #[serde(default)]
    pub(super) force: bool,
}

/// Response for `POST /admin/schedules/{id}/trigger`.
#[derive(Debug, Serialize)]
pub(super) struct ScheduleTriggerResponse {
    /// Present when an execution was actually started; absent when skipped by overlap policy.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(super) execution_id: Option<uuid::Uuid>,
    pub(super) workflow_id: String,
    pub(super) triggered_at: jiff::Timestamp,
    /// `"fired"` when a new execution was started, `"skipped_overlap"` when the
    /// effective overlap policy suppressed the run.
    pub(super) outcome: String,
}
