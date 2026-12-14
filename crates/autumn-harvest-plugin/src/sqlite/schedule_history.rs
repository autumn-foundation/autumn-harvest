//! The schedule decision routes on SQLite.
//!
//! Each route keeps its Postgres path, query keys and body. One file is one
//! shard, so each row names shard `0`. A schedule `{id}` is the UUID that
//! its workflow name fixes, as on the other schedule routes.

use autumn_harvest::models::ScheduleDecision;
use autumn_harvest_sqlite::DecisionFilter;
use autumn_web::error::AutumnError;
use autumn_web::reexports::axum;
use axum::Json;
use axum::Router;
use axum::extract::{Path, Query, State};
use axum::routing::get;
use serde::Deserialize;

use super::api::{ApiState, map_error};
use super::ops::schedule_id;

/// The decision routes.
pub fn routes() -> Router<ApiState> {
    Router::new()
        .route("/admin/schedules/decisions", get(fleet_decisions))
        .route("/admin/schedules/{id}/decisions", get(schedule_decisions))
}

/// The query of `GET /admin/schedules/decisions`, as on Postgres.
#[derive(Debug, Deserialize)]
struct SqliteFleetDecisionsQuery {
    schedule_name: Option<String>,
    since: Option<String>,
    decision: Option<String>,
    reason: Option<String>,
    limit: Option<i64>,
}

/// The query of `GET /admin/schedules/{id}/decisions`, as on Postgres.
#[derive(Debug, Deserialize)]
struct SqliteDecisionsQuery {
    since: Option<String>,
    decision: Option<String>,
    reason: Option<String>,
    limit: Option<i64>,
}

/// The filter of a decision query. The limit is 50 by default, and
/// between 1 and 500, as on Postgres.
fn filter_of(
    since: Option<&str>,
    decision: Option<String>,
    reason: Option<String>,
    limit: Option<i64>,
) -> Result<DecisionFilter, AutumnError> {
    let limit = u32::try_from(limit.unwrap_or(50).clamp(1, 500)).unwrap_or(50);
    let mut filter = DecisionFilter::new().limit(limit);
    if let Some(raw) = since {
        filter = filter.since(crate::api::parse_audit_datetime(raw)?);
    }
    if let Some(decision) = decision {
        filter = filter.decision(decision);
    }
    if let Some(reason) = reason {
        filter = filter.reason(reason);
    }
    Ok(filter)
}

/// One decision in the Postgres `ScheduleDecision` shape.
///
/// The SQLite row id is an integer. Its UUID carries that integer in the
/// low 64 bits, so the ids keep their order.
fn decision_of(row: autumn_harvest_sqlite::ScheduleDecision) -> ScheduleDecision {
    ScheduleDecision {
        id: uuid::Uuid::from_u64_pair(0, row.id.cast_unsigned()),
        schedule_id: Some(schedule_id(&row.schedule_name)),
        schedule_name: row.schedule_name,
        target_kind: row.target_kind,
        decision: row.decision,
        reason_code: row.reason_code,
        detail: row.detail,
        occurred_at: row.occurred_at,
        next_fire_at: row.next_fire_at,
        shard_id: 0,
    }
}

/// Read the decisions that `filter` keeps.
async fn read(
    state: &ApiState,
    filter: DecisionFilter,
) -> Result<Vec<ScheduleDecision>, AutumnError> {
    let rows = state
        .handle()?
        .read(move |reader| reader.list_schedule_decisions(&filter))
        .await
        .map_err(map_error)?;
    Ok(rows.into_iter().map(decision_of).collect())
}

/// `GET /admin/schedules/decisions`: the decisions of every schedule.
async fn fleet_decisions(
    State(state): State<ApiState>,
    Query(query): Query<SqliteFleetDecisionsQuery>,
) -> Result<Json<Vec<ScheduleDecision>>, AutumnError> {
    let mut filter = filter_of(
        query.since.as_deref(),
        query.decision,
        query.reason,
        query.limit,
    )?;
    if let Some(name) = query.schedule_name {
        filter = filter.schedule_name(name);
    }
    read(&state, filter).await.map(Json)
}

/// `GET /admin/schedules/{id}/decisions`: the decisions of one schedule.
///
/// An unknown id has no decisions, so it lists none, as on Postgres.
async fn schedule_decisions(
    State(state): State<ApiState>,
    Path(id): Path<String>,
    Query(query): Query<SqliteDecisionsQuery>,
) -> Result<Json<Vec<ScheduleDecision>>, AutumnError> {
    let id = crate::api::parse_uuid(&id, "schedule id")?;
    let filter = filter_of(
        query.since.as_deref(),
        query.decision,
        query.reason,
        query.limit,
    )?;
    let schedules = state
        .handle()?
        .read(autumn_harvest_sqlite::SqliteReader::list_schedules)
        .await
        .map_err(map_error)?;
    let Some(name) = schedules
        .into_iter()
        .map(|row| row.workflow_name)
        .find(|name| schedule_id(name) == id)
    else {
        return Ok(Json(Vec::new()));
    };
    read(&state, filter.schedule_name(name)).await.map(Json)
}
