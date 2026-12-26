//! The schedule decision and run history routes on SQLite.
//!
//! Each route keeps its Postgres path, query keys and body. Each file is
//! one shard, and each decision names the shard of its file. A schedule
//! `{id}` is the UUID that its workflow name fixes, as on the other
//! schedule routes. The run history merges its one shard with the Postgres
//! merge.

use autumn_harvest::models::ScheduleDecision;
use autumn_harvest_sqlite::DecisionFilter;
use autumn_web::error::AutumnError;
use autumn_web::reexports::axum;
use axum::Json;
use axum::Router;
use axum::extract::{Path, Query, RawQuery, State};
use axum::middleware;
use axum::routing::get;
use serde::Deserialize;

use super::api::{ApiState, map_error};
use super::reads::IdParams;
use autumn_harvest_sqlite::schedule_id_on;

/// The decision and run history routes. The run history needs harvest
/// admin, as on Postgres.
pub fn routes(flags: &crate::api::HarvestApiState) -> Router<ApiState> {
    let admin = middleware::from_fn_with_state(flags.clone(), crate::api::require_harvest_admin);
    Router::new()
        .route("/admin/schedules/decisions", get(fleet_decisions))
        .route("/admin/schedules/{id}/decisions", get(schedule_decisions))
        .route(
            "/admin/schedules/{id}/runs",
            get(schedule_runs).route_layer(admin),
        )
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

/// The limit of a decision query: 50 by default, and between 1 and 500,
/// as on Postgres.
fn limit_of(limit: Option<i64>) -> u32 {
    u32::try_from(limit.unwrap_or(50).clamp(1, 500)).unwrap_or(50)
}

/// The filter of a decision query, with the limit of [`limit_of`].
fn filter_of(
    since: Option<&str>,
    decision: Option<String>,
    reason: Option<String>,
    limit: Option<i64>,
) -> Result<DecisionFilter, AutumnError> {
    let mut filter = DecisionFilter::new().limit(limit_of(limit));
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

/// The `i16` shard id of the file `shard`.
///
/// A slot shard fits the `i16` of the Postgres column. The control shard
/// `0xFFFF` does not fit, so it keeps its 16 bits and reads as `-1`.
fn column_shard(shard: i32) -> i16 {
    u16::try_from(shard).map_or(-1, u16::cast_signed)
}

/// One decision of the file `shard` in the Postgres `ScheduleDecision`
/// shape.
///
/// The SQLite row id is an integer. Its UUID carries that integer in the
/// low 64 bits, so the ids of one file keep their order. The high 64 bits
/// carry the shard, so two files never give one id. A lone file is shard
/// `0`, so its ids are the integers.
pub(super) fn decision_of(
    row: autumn_harvest_sqlite::ScheduleDecision,
    slot: Option<autumn_harvest::types::ShardId>,
    shard: i32,
) -> ScheduleDecision {
    let shard_id = column_shard(shard);
    ScheduleDecision {
        id: uuid::Uuid::from_u64_pair(u64::from(shard_id.cast_unsigned()), row.id.cast_unsigned()),
        schedule_id: Some(schedule_id_on(&row.schedule_name, slot)),
        schedule_name: row.schedule_name,
        target_kind: row.target_kind,
        decision: row.decision,
        reason_code: row.reason_code,
        detail: row.detail,
        occurred_at: row.occurred_at,
        next_fire_at: row.next_fire_at,
        shard_id,
    }
}

/// Read the decisions that `filter` keeps from each file of the request,
/// newest first, and keep `limit` of them, as the Postgres merge does.
///
/// A file that cannot be read fails the read, as an unreachable Postgres
/// shard does. The fleet route reads every file. A route of one schedule
/// reads the file that holds it.
async fn read(
    state: &ApiState,
    filter: DecisionFilter,
    limit: u32,
) -> Result<Vec<ScheduleDecision>, AutumnError> {
    let rows = super::fanout::gather(state, |shard, handle| {
        let filter = filter.clone();
        async move {
            let slot = handle.schedule_slot();
            let rows = handle
                .read(move |reader| reader.list_schedule_decisions(&filter))
                .await
                .map_err(map_error)?;
            Ok(rows
                .into_iter()
                .map(|row| decision_of(row, slot, shard))
                .collect())
        }
    })
    .await?;
    let merged = crate::shard_fanout::FanoutRows {
        rows,
        status: crate::shard_fanout::FanoutStatus::Complete,
        unavailable_shards: Vec::new(),
    };
    Ok(
        crate::shard_fanout::newest_first(merged, i64::from(limit), |row| {
            (row.occurred_at, row.id)
        })
        .rows,
    )
}

/// `GET /admin/schedules/decisions`: the decisions of every schedule.
async fn fleet_decisions(
    State(state): State<ApiState>,
    Query(query): Query<SqliteFleetDecisionsQuery>,
) -> Result<Json<Vec<ScheduleDecision>>, AutumnError> {
    let limit = limit_of(query.limit);
    let mut filter = filter_of(
        query.since.as_deref(),
        query.decision,
        query.reason,
        query.limit,
    )?;
    if let Some(name) = query.schedule_name {
        filter = filter.schedule_name(name);
    }
    read(&state, filter, limit).await.map(Json)
}

/// `GET /admin/schedules/{id}/decisions`: the decisions of one schedule.
///
/// An unknown id has no decisions, so it lists none, as on Postgres.
async fn schedule_decisions(
    State(state): State<ApiState>,
    Path(IdParams { id }): Path<IdParams>,
    Query(query): Query<SqliteDecisionsQuery>,
) -> Result<Json<Vec<ScheduleDecision>>, AutumnError> {
    let id = crate::api::parse_uuid(&id, "schedule id")?;
    let limit = limit_of(query.limit);
    let filter = filter_of(
        query.since.as_deref(),
        query.decision,
        query.reason,
        query.limit,
    )?;
    let handle = state.handle()?;
    let schedules = handle
        .read(autumn_harvest_sqlite::SqliteReader::list_schedules)
        .await
        .map_err(map_error)?;
    let Some(name) = schedules
        .into_iter()
        .map(|row| row.workflow_name)
        .find(|name| handle.schedule_id(name) == id)
    else {
        return Ok(Json(Vec::new()));
    };
    read(&state, filter.schedule_name(name), limit)
        .await
        .map(Json)
}

/// One run in the Postgres `ScheduleRunRow` shape.
fn run_of(run: autumn_harvest_sqlite::ScheduleRun) -> autumn_harvest::ScheduleRunRow {
    autumn_harvest::ScheduleRunRow {
        execution_id: run.execution_id.as_uuid(),
        nominal_fire_time: run.nominal_fire_time,
        started_at: run.started_at,
        completed_at: run.completed_at,
        state: run.state,
        origin: run.origin,
        error: run.error,
    }
}

/// `GET /admin/schedules/{id}/runs`: the runs of one schedule, newest slot
/// first, in the Postgres shape.
///
/// It checks the query in the Postgres order. A bad query is a `400`, and
/// an unknown schedule is a `404`. A DAG schedule lists the runs of its DAG.
async fn schedule_runs(
    State(state): State<ApiState>,
    Path(IdParams { id }): Path<IdParams>,
    RawQuery(raw): RawQuery,
) -> Result<Json<crate::schedule_runs::ScheduleRunsResponse>, AutumnError> {
    let pairs = crate::strict_query::decode_or_autumn_error(raw.as_deref())?;
    let id = crate::api::parse_uuid(&id, "schedule id")?;
    let params =
        crate::schedule_runs::ScheduleRunsParams::from_query_pairs(&pairs, jiff::Timestamp::now())
            .map_err(AutumnError::bad_request_msg)?;
    runs_response(&state, id, params).await.map(Json)
}

/// One page of the runs of the schedule `id`, in the Postgres shape. The
/// JSON route and the run history page read it.
///
/// A bad filter is a `400`, and an unknown schedule is a `404`.
pub(super) async fn runs_response(
    state: &ApiState,
    id: uuid::Uuid,
    params: crate::schedule_runs::ScheduleRunsParams,
) -> Result<crate::schedule_runs::ScheduleRunsResponse, AutumnError> {
    crate::api::validate_run_filters(&params)?;
    let handle = state.handle()?;
    let row = handle
        .read(autumn_harvest_sqlite::SqliteReader::list_schedules)
        .await
        .map_err(map_error)?
        .into_iter()
        .find(|row| handle.schedule_id(&row.workflow_name) == id)
        .ok_or_else(|| AutumnError::not_found_msg(format!("schedule {id}")))?;
    let name = row.dag_name.clone().unwrap_or(row.workflow_name);
    // The page asks for one more row, as the Postgres fan-out does.
    let mut filter = autumn_harvest_sqlite::ScheduleRunFilter::new(params.limit.saturating_add(1))
        .states(params.states.clone())
        .origins(params.origins.clone());
    if let Some(since) = params.since {
        filter = filter.since(since);
    }
    if let Some(until) = params.until {
        filter = filter.until(until);
    }
    if let Some((key, run)) = params.cursor {
        filter = filter.cursor(key, autumn_harvest::ExecutionId::from_uuid(run));
    }
    let (since, until) = (params.since, params.until);
    let (runs, summary) = handle
        .read(move |reader| {
            let runs = reader.schedule_runs(&name, &filter)?;
            let summary = reader.schedule_run_summary(&name, since, until)?;
            Ok((runs, summary))
        })
        .await
        .map_err(map_error)?;
    let observation = crate::schedule_runs::ShardRunsObservation {
        shard_id: 0,
        runs: runs.into_iter().map(run_of).collect(),
        summary: summary
            .into_iter()
            .map(|count| autumn_harvest::ScheduleRunStateCount {
                state: count.state,
                count: count.count,
            })
            .collect(),
        error: None,
    };
    Ok(crate::schedule_runs::build_runs_response(
        id,
        row.next_run_at,
        params.limit,
        vec![observation],
    ))
}
