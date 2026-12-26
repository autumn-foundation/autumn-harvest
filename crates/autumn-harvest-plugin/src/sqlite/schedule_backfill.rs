//! The schedule backfill route on SQLite.
//!
//! `POST /admin/schedules/{id}/backfill` keeps the Postgres body, response
//! and refusals. The route plans the slots with the Postgres planner, so the
//! two backends plan the same window. The runtime then starts each slot
//! through the run budget, the run limit and the start throttle. One driver
//! job runs the checks, the plan and the dispatch, so no fire interleaves.

// An audit route label names an axum path parameter, not a format argument.
#![allow(clippy::literal_string_with_formatting_args)]

use autumn_harvest::audit::{
    OP_SCHEDULE_BACKFILL, STATUS_FAILED, STATUS_SUCCEEDED, TARGET_SCHEDULE,
};
use autumn_harvest::calendar::{
    BackfillSlot, calendar_excludes_weekends, plan_backfill_with_calendar,
};
use autumn_harvest::scheduler::{
    BackfillPlanError, DEFAULT_BACKFILL_MAX_COUNT, plan_backfill_timestamps,
};
use autumn_harvest_sqlite::{BackfillReport, BackfillRequest, ScheduleSummary, SqliteRuntime};
use autumn_web::error::AutumnError;
use autumn_web::reexports::axum;
use axum::extract::{Path, State};
use axum::http::{HeaderMap, StatusCode};
use axum::routing::post;
use axum::{Json, Router};
use jiff::Timestamp;
use serde::{Deserialize, Serialize};
use serde_json::Value;

use super::api::{ApiState, map_error};
use super::forwarded::Rendered;
use super::front::Forward;
use super::{HarvestSqlite, HarvestSqliteError};
use autumn_harvest_sqlite::schedule_id_on;

use super::ops::{Audit, audit_row};
use super::reads::IdParams;
use crate::api::{
    BackfillShardFailure, ScheduleBackfillRequest, ScheduleBackfillResponse, ScheduleKind,
};

/// The route label of the audit row, as on Postgres.
const ROUTE: &str = "POST /admin/schedules/{id}/backfill";

/// The warning of a paused DAG schedule, as on Postgres.
const PAUSED_DAG_WARNING: &str = "Schedule is paused; backfilled DAG runs are QUEUED but will not \
     execute until the schedule is resumed (`harvest schedule resume`).";

/// The backfill route. The #1802 gate of the caller covers it, as on
/// Postgres.
pub fn routes() -> Router<ApiState> {
    Router::new().route("/admin/schedules/{id}/backfill", post(backfill))
}

/// What one backfill did, before the response.
struct Backfilled {
    schedule: uuid::Uuid,
    kind: ScheduleKind,
    name: String,
    planned: Vec<Timestamp>,
    report: BackfillReport,
    warning: Option<String>,
}

/// `POST /admin/schedules/{id}/backfill`, in the Postgres shape.
async fn backfill(
    State(state): State<ApiState>,
    Path(IdParams { id }): Path<IdParams>,
    headers: HeaderMap,
    Json(request): Json<ScheduleBackfillRequest>,
) -> Result<Json<Value>, AutumnError> {
    backfill_body(&state, id, &headers, request, ROUTE)
        .await
        .map(Json)
}

/// Run one backfill of the schedule `id`. Return the Postgres body.
///
/// The JSON route and the backfill form call it. `route` names the caller
/// in the audit row, as on Postgres.
pub(super) async fn backfill_body(
    state: &ApiState,
    id: String,
    headers: &HeaderMap,
    request: ScheduleBackfillRequest,
    route: &str,
) -> Result<Value, AutumnError> {
    let schedule = crate::api::parse_uuid(&id, "schedule id")?;
    if request.to < request.from {
        return Err(AutumnError::bad_request_msg(
            "backfill 'to' must be at or after 'from'",
        ));
    }
    let (actor, source, _) = crate::api::audit_context(headers, &state.flags);
    let handle = state.handle()?;
    let write = BackfillSchedule {
        schedule,
        slot: handle.schedule_slot(),
        request,
        actor,
        source,
    };
    let (status, body) = handle
        .forward(write)
        .await
        .map_err(map_error)?
        .map_err(Rendered::into_error)?;
    let complete = status != "partial";
    let summary = (!complete).then_some("one or more shard failures");
    // A dry run names the raw id and a dispatch the parsed one, as on Postgres.
    let target = if status == "dry_run" {
        id
    } else {
        schedule.to_string()
    };
    let row = Audit {
        operation: OP_SCHEDULE_BACKFILL,
        target_type: TARGET_SCHEDULE,
        target_id: Some(&target),
        route,
    };
    let audit_status = if complete {
        STATUS_SUCCEEDED
    } else {
        STATUS_FAILED
    };
    audit_row(state, headers, &row, audit_status, summary, None).await;
    Ok(body)
}

/// The Postgres response of `done`.
fn response(done: Backfilled, from: Timestamp, to: Timestamp) -> ScheduleBackfillResponse {
    let report = done.report;
    ScheduleBackfillResponse {
        status: report.status,
        schedule_id: done.schedule,
        kind: done.kind,
        name: done.name,
        from,
        to,
        planned_timestamps: done.planned,
        total: report.total,
        dispatched: report.dispatched,
        skipped: report.skipped,
        failed: report.failed,
        skipped_reasons: report.skipped_reasons.into_iter().collect(),
        partial_shard_failures: report
            .failures
            .into_iter()
            .map(|reason| BackfillShardFailure {
                shard_id: 0,
                reason,
            })
            .collect(),
        paused_schedule_warning: done.warning,
    }
}

/// Check, plan and dispatch one backfill inside the driver job, in the
/// Postgres order.
///
/// `target` is the schedule id and the slot that the ids of the file name.
fn run(
    runtime: &mut SqliteRuntime,
    target: (uuid::Uuid, Option<autumn_harvest::types::ShardId>),
    request: &ScheduleBackfillRequest,
    actor: String,
    source: String,
) -> Result<Backfilled, AutumnError> {
    let (schedule, slot) = target;
    let row = runtime
        .list_schedules()
        .map_err(|error| map_error(error.into()))?
        .into_iter()
        .find(|row| schedule_id_on(&row.workflow_name, slot) == schedule)
        .ok_or_else(|| AutumnError::not_found_msg(format!("schedule {schedule}")))?;
    if row.paused && !request.include_paused {
        return Err(AutumnError::bad_request_msg(format!(
            "schedule {schedule} is paused; pass include_paused=true to backfill a paused schedule"
        )));
    }
    if is_exhausted(&row, Timestamp::now()) {
        return Err(AutumnError::bad_request_msg(format!(
            "schedule {schedule} is exhausted (end_at or max_runs reached); \
             extend the limits before backfilling"
        ))
        .with_status(StatusCode::CONFLICT));
    }
    let slots = plan(runtime, &row, request)?;
    let (kind, name) = row.dag_name.clone().map_or_else(
        || (ScheduleKind::Workflow, row.workflow_name.clone()),
        |dag| (ScheduleKind::Dag, dag),
    );
    if kind == ScheduleKind::Dag && runtime.dag(&name).is_none() {
        return Err(AutumnError::not_found_msg(format!(
            "DAG '{name}' is not registered"
        )));
    }
    let paused_dag = row.paused && request.include_paused && kind == ScheduleKind::Dag;
    if paused_dag && !request.dry_run {
        return Err(AutumnError::bad_request_msg(format!(
            "paused DAG schedule {schedule} cannot be backfilled in non-dry-run mode; resume the schedule before dispatching backfill work"
        )));
    }
    let planned = slots.iter().map(|(_, fire_at)| *fire_at).collect();
    let backfill = BackfillRequest::new(request.from, request.to, slots)
        .dry_run(request.dry_run)
        .by(actor, source);
    let report = runtime
        .backfill_schedule(&row.workflow_name, &backfill)
        .map_err(|error| map_error(error.into()))?;
    Ok(Backfilled {
        schedule,
        kind,
        name,
        planned,
        report,
        warning: paused_dag.then(|| PAUSED_DAG_WARNING.to_owned()),
    })
}

/// Whether a bound of `row` ended it, or ends it at `now`, as on Postgres.
fn is_exhausted(row: &ScheduleSummary, now: Timestamp) -> bool {
    let end_passed = row.end_at.is_some_and(|end| now >= end);
    let budget_spent = row
        .max_runs
        .is_some_and(|max| max > 0 && row.runs_started >= max);
    row.exhausted_at.is_some() || end_passed || budget_spent
}

/// The slots of the window of `request`, with the Postgres planner. A slot
/// at or past `end_at` is dropped.
fn plan(
    runtime: &SqliteRuntime,
    row: &ScheduleSummary,
    request: &ScheduleBackfillRequest,
) -> Result<Vec<BackfillSlot>, AutumnError> {
    let max_count = request.max_count.unwrap_or(DEFAULT_BACKFILL_MAX_COUNT);
    let limit = |error| match error {
        BackfillPlanError::LimitExceeded { limit } => AutumnError::bad_request_msg(format!(
            "backfill window contains more than {limit} timestamps; lower the window or pass a higher max_count"
        )),
    };
    let slots = if let Some(calendar) = &row.calendar {
        let excluded = runtime
            .calendar(calendar)
            .map_err(|error| map_error(error.into()))?
            .map(|detail| detail.exclusion_dates)
            .unwrap_or_default();
        plan_backfill_with_calendar(
            Some(&row.schedule),
            request.from,
            request.to,
            max_count,
            &excluded,
            row.skip_policy,
            calendar_excludes_weekends(calendar),
        )
        .map_err(limit)?
    } else {
        plan_backfill_timestamps(Some(&row.schedule), request.from, request.to, max_count)
            .map_err(limit)?
            .into_iter()
            .map(|slot| (slot, slot))
            .collect()
    };
    Ok(match row.end_at {
        Some(end) => slots
            .into_iter()
            .filter(|(_, fire_at)| *fire_at < end)
            .collect(),
        None => slots,
    })
}

/// One backfill of a schedule. The driver of the file checks, plans and
/// dispatches it. The answer is the report status and the Postgres body.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct BackfillSchedule {
    pub schedule: uuid::Uuid,
    pub slot: Option<autumn_harvest::types::ShardId>,
    pub request: ScheduleBackfillRequest,
    pub actor: String,
    pub source: String,
}

impl Forward for BackfillSchedule {
    type Output = Result<(String, Value), Rendered>;

    const MANY_RUNS: bool = true;

    async fn apply(self, file: &HarvestSqlite) -> Result<Self::Output, HarvestSqliteError> {
        let Self {
            schedule,
            slot,
            request,
            actor,
            source,
        } = self;
        let (from, to) = (request.from, request.to);
        let done = file
            .run(move |runtime| run(runtime, (schedule, slot), &request, actor, source))
            .await?;
        Ok(match done {
            Ok(done) => {
                let status = done.report.status.clone();
                let body = serde_json::to_value(response(done, from, to)).unwrap_or(Value::Null);
                Ok((status, body))
            }
            Err(error) => Err(Rendered::of_error(&error)),
        })
    }
}
