//! `ui/schedules`: the schedule list and the actions of its rows.
//!
//! The list reads each file of the fleet, as the Postgres page reads each
//! shard. The filters, the sort, the paging and the markup are the shared
//! Postgres rules. A row action reads the file that holds the schedule, and
//! writes through the driver of that file. A bulk action reads each file and
//! keeps the `shard_id` filter of the form.

use std::collections::HashMap;

use autumn_harvest::OverlapPolicy;
use autumn_harvest::audit::{
    OP_SCHEDULE_DELETE, OP_SCHEDULE_PAUSE, OP_SCHEDULE_RESUME, OP_SCHEDULE_TRIGGER, SOURCE_UI,
    STATUS_FAILED, STATUS_SUCCEEDED, TARGET_SCHEDULE,
};
use autumn_harvest::models::{HarvestSchedule, ScheduleDecision};
use autumn_harvest::types::ShardId;
use autumn_harvest_sqlite::{DecisionFilter, ScheduleSummary, ScheduleTrigger};
use autumn_web::error::AutumnError;
use autumn_web::reexports::axum;
use axum::Form;
use axum::extract::{Path, Query, State};
use axum::http::HeaderMap;
use axum::response::{IntoResponse, Response};
use maud::Markup;

use super::super::HarvestSqlite;
use super::super::api::{ApiState, map_error};
use super::super::fanout;
use super::super::ops::{Audit, AuditOutcome, SetSchedulePaused, TriggerSchedule, audit_outcome};
use super::super::reads::IdParams;
use crate::ui::{ScheduleBulkParams, ScheduleListParams, SchedulePreviewUiParams};

/// The recent decisions that the list shows for each schedule.
const RECENT_DECISIONS: u32 = 10;

/// The Postgres rows of one file, with the recent decisions of each.
type FileSchedules = (
    Vec<HarvestSchedule>,
    HashMap<uuid::Uuid, Vec<ScheduleDecision>>,
);

/// The stored schedule `row` as the Postgres row of the Vantage pages.
///
/// A Postgres DAG schedule has no workflow name. This backend keeps the DAG
/// name in that column, so the page row clears it. The kind filter and the
/// target column then read the row as Postgres does.
pub(super) fn ui_row(
    row: &autumn_harvest_sqlite::ScheduleSummary,
    id: uuid::Uuid,
) -> autumn_harvest::models::HarvestSchedule {
    let mut stored = super::super::schedule_forecast::harvest_row(row, id);
    if stored.dag_name.is_some() {
        stored.workflow_name = None;
    }
    stored
}

/// The schedules of the file of `handle` in the Postgres row shape, and the
/// recent decisions of each. `shard` is the shard of the file.
/// The rows and the recent decisions of one file, from the read of its
/// owner.
fn file_schedules_of(file: super::super::owned_reads::ScheduleFile, shard: i32) -> FileSchedules {
    let mut decisions = HashMap::new();
    let mut harvest_rows = Vec::with_capacity(file.schedules.len());
    for ((row, id), recent) in file.schedules.iter().zip(file.ids).zip(file.decisions) {
        let recent = recent
            .into_iter()
            .map(|decision| super::super::schedule_history::decision_of(decision, file.slot, shard))
            .collect::<Vec<_>>();
        decisions.insert(id, recent);
        harvest_rows.push(ui_row(row, id));
    }
    (harvest_rows, decisions)
}

async fn file_schedules(handle: &HarvestSqlite, shard: i32) -> Result<FileSchedules, String> {
    let slot = handle.schedule_slot();
    let read = handle
        .read(move |reader| {
            let rows = reader.list_schedules()?;
            let mut decided = Vec::with_capacity(rows.len());
            for row in &rows {
                let filter = DecisionFilter::new()
                    .schedule_name(row.workflow_name.clone())
                    .limit(RECENT_DECISIONS);
                decided.push(reader.list_schedule_decisions(&filter)?);
            }
            Ok((rows, decided))
        })
        .await
        .map_err(|error| error.to_string())?;
    let (rows, decided) = read;
    let mut decisions = HashMap::new();
    let mut harvest_rows = Vec::with_capacity(rows.len());
    for (row, recent) in rows.iter().zip(decided) {
        let id = handle.schedule_id(&row.workflow_name);
        let recent = recent
            .into_iter()
            .map(|decision| super::super::schedule_history::decision_of(decision, slot, shard))
            .collect::<Vec<_>>();
        decisions.insert(id, recent);
        harvest_rows.push(ui_row(row, id));
    }
    Ok((harvest_rows, decisions))
}

/// `GET ui/schedules`.
pub(super) async fn list(
    State(state): State<ApiState>,
    Query(params): Query<ScheduleListParams>,
) -> Markup {
    // A slot of another host answers through its owner.
    let files = fanout::observe_read(&state, |_| super::super::owned_reads::FileRead::Schedules {
        recent_decisions: RECENT_DECISIONS,
    })
    .await;
    let observations = fanout::map_rows(files, |shard, file| file_schedules_of(file, shard));
    let mut decisions = HashMap::new();
    let shard_results = observations
        .into_iter()
        .map(|observation| {
            let shard = ShardId::new(observation.shard_id);
            let result = if let Some(error) = observation.error {
                Err(error)
            } else {
                let mut rows = Vec::new();
                for (file_rows, file_decisions) in observation.rows {
                    rows.extend(file_rows);
                    decisions.extend(file_decisions);
                }
                Ok(rows)
            };
            (shard, result)
        })
        .collect();
    crate::ui::render_schedule_list(&params, shard_results, |ids| async move {
        ids.into_iter()
            .filter_map(|id| decisions.remove(&id).map(|recent| (id, recent)))
            .collect()
    })
    .await
}

/// The schedule `{id}` and the handle of its file. A malformed id is a
/// `400` answer.
pub(super) async fn find(
    state: &ApiState,
    raw: &str,
) -> Result<Option<(ScheduleSummary, HarvestSqlite)>, AutumnError> {
    let Ok(id) = raw.parse::<uuid::Uuid>() else {
        return Err(AutumnError::bad_request_msg(format!(
            "invalid schedule id '{raw}'"
        )));
    };
    let handle = state.handle()?;
    // The owner of a slot of another host answers the read.
    let file = super::super::owned_reads::schedule_file(&handle)
        .await
        .map_err(map_error)?;
    Ok(file.find(id).cloned().map(|row| (row, handle)))
}

/// The first eight characters of the raw id, for a flash.
fn short(raw: &str) -> &str {
    raw.get(..8.min(raw.len())).unwrap_or(raw)
}

/// Write one schedule audit row with the actor and the source `ui`, as the
/// Postgres page does.
async fn audit(
    state: &ApiState,
    headers: &HeaderMap,
    (operation, route, target): (&str, &str, &str),
    (status, summary, shard_id): (&str, Option<&str>, Option<i32>),
) {
    let row = Audit {
        operation,
        target_type: TARGET_SCHEDULE,
        target_id: Some(target),
        route,
    };
    let outcome = AuditOutcome {
        status,
        summary,
        shard_id,
        actor: Some("ui"),
        source: Some(SOURCE_UI),
        ..AuditOutcome::default()
    };
    audit_outcome(state, headers, &row, &outcome).await;
}

/// Pause or resume one schedule through the driver of its file.
async fn set_paused(handle: &HarvestSqlite, name: String, paused: bool) -> Result<(), AutumnError> {
    let write = SetSchedulePaused {
        name,
        paused,
        reason: None,
    };
    super::super::ops::settle(handle.forward(write).await)
}

/// `POST ui/schedules/{id}/pause`.
///
/// An unknown id writes nothing and flashes the Postgres text.
pub(super) async fn pause(
    State(state): State<ApiState>,
    headers: HeaderMap,
    Path(IdParams { id }): Path<IdParams>,
) -> Response {
    row_pause(&state, &headers, &id, true).await
}

/// `POST ui/schedules/{id}/resume`. A resume clears an auto-pause too.
pub(super) async fn resume(
    State(state): State<ApiState>,
    headers: HeaderMap,
    Path(IdParams { id }): Path<IdParams>,
) -> Response {
    row_pause(&state, &headers, &id, false).await
}

/// The pause or the resume of one row.
async fn row_pause(state: &ApiState, headers: &HeaderMap, id: &str, paused: bool) -> Response {
    let found = match find(state, id).await {
        Ok(found) => found,
        Err(error) => return error.into_response(),
    };
    let (verb, operation, route) = if paused {
        ("Paused", OP_SCHEDULE_PAUSE, "POST /ui/schedules/pause")
    } else {
        ("Resumed", OP_SCHEDULE_RESUME, "POST /ui/schedules/resume")
    };
    let Some((row, handle)) = found else {
        let flash = format!("{verb} schedule {}", short(id));
        return crate::ui::schedule_redirect_from(2, &flash);
    };
    let name = row.workflow_name.clone();
    let result = set_paused(&handle, name.clone(), paused).await;
    let summary = result.as_ref().err().map(ToString::to_string);
    let status = if summary.is_some() {
        STATUS_FAILED
    } else {
        STATUS_SUCCEEDED
    };
    let op = (operation, route, id);
    audit(state, headers, op, (status, summary.as_deref(), None)).await;
    crate::ui::schedule_redirect_from(2, &format!("{verb} {name}"))
}

/// `POST ui/schedules/{id}/delete`.
///
/// A code schedule is refused, as the JSON route refuses it. The next boot
/// would add it again.
pub(super) async fn delete(
    State(state): State<ApiState>,
    headers: HeaderMap,
    Path(IdParams { id }): Path<IdParams>,
) -> Response {
    let found = match find(&state, &id).await {
        Ok(found) => found,
        Err(error) => return error.into_response(),
    };
    let Some((row, handle)) = found else {
        return crate::ui::schedule_redirect_from(2, &format!("Schedule {} not found", short(&id)));
    };
    let name = row.workflow_name.clone();
    let result = super::super::ops::delete_api_schedule(&handle, &id, name.clone()).await;
    let route = "POST /ui/schedules/delete";
    let flash = match &result {
        Ok(()) => {
            let op = (OP_SCHEDULE_DELETE, route, id.as_str());
            audit(&state, &headers, op, (STATUS_SUCCEEDED, None, None)).await;
            format!("Deleted {name}")
        }
        Err(error) => {
            let summary = error.to_string();
            let op = (OP_SCHEDULE_DELETE, route, id.as_str());
            audit(&state, &headers, op, (STATUS_FAILED, Some(&summary), None)).await;
            format!("Failed to delete {name}: {summary}")
        }
    };
    crate::ui::schedule_redirect_from(2, &flash)
}

/// `POST ui/schedules/{id}/trigger-now`.
///
/// The trigger fires a paused schedule too, as on Postgres. A `skip`
/// schedule keeps its overlap check. Every other policy starts a run.
pub(super) async fn trigger_now(
    State(state): State<ApiState>,
    headers: HeaderMap,
    Path(IdParams { id }): Path<IdParams>,
) -> Response {
    let found = match find(&state, &id).await {
        Ok(found) => found,
        Err(error) => return error.into_response(),
    };
    let Some((row, handle)) = found else {
        return crate::ui::schedule_redirect_from(2, &format!("Schedule {} not found", short(&id)));
    };
    let name = row.workflow_name.clone();
    let stored = ui_row(&row, uuid::Uuid::nil());
    let skip = OverlapPolicy::from_db(&stored.overlap_policy) == OverlapPolicy::Skip;
    let write = TriggerSchedule {
        name: name.clone(),
        force: true,
        overlap: (!skip).then_some(OverlapPolicy::AllowAll),
    };
    let outcome = super::super::ops::settle(handle.forward(write).await);
    let (status, summary, flash) = match outcome {
        Ok(ScheduleTrigger::Fired { .. }) => {
            (STATUS_SUCCEEDED, None, format!("Triggered run of {name}"))
        }
        Ok(ScheduleTrigger::SkippedOverlap { .. }) => (
            STATUS_SUCCEEDED,
            Some("skipped_overlap".to_owned()),
            format!("Skipped {name}: max_active_runs already reached"),
        ),
        Ok(ScheduleTrigger::Exhausted) => (
            STATUS_FAILED,
            Some("start_failed".to_owned()),
            format!("Failed to trigger {name}: the schedule reached its end_at or max_runs"),
        ),
        Ok(_) => (
            STATUS_FAILED,
            Some("start_failed".to_owned()),
            format!("Failed to trigger {name}: no run started"),
        ),
        Err(error) => (
            STATUS_FAILED,
            Some("start_failed".to_owned()),
            format!("Failed to trigger {name}: {error}"),
        ),
    };
    let op = (
        OP_SCHEDULE_TRIGGER,
        "POST /ui/schedules/trigger-now",
        id.as_str(),
    );
    audit(&state, &headers, op, (status, summary.as_deref(), None)).await;
    crate::ui::schedule_redirect_from(2, &flash)
}

/// `POST ui/schedules/bulk-pause`.
pub(super) async fn bulk_pause(
    State(state): State<ApiState>,
    headers: HeaderMap,
    Form(params): Form<ScheduleBulkParams>,
) -> Response {
    bulk(&state, &headers, &params, true).await
}

/// `POST ui/schedules/bulk-resume`.
pub(super) async fn bulk_resume(
    State(state): State<ApiState>,
    headers: HeaderMap,
    Form(params): Form<ScheduleBulkParams>,
) -> Response {
    bulk(&state, &headers, &params, false).await
}

/// Pause or resume each schedule that the filters of the form match.
///
/// The filters are the shared predicate of the list page, so the action
/// changes the set that the operator sees. A file that cannot be read is
/// skipped, as on Postgres.
async fn bulk(
    state: &ApiState,
    headers: &HeaderMap,
    params: &ScheduleBulkParams,
    paused: bool,
) -> Response {
    let filters = match crate::ui::parse_schedule_bulk_filters(params) {
        Ok(filters) => filters,
        Err(error) => return error.into_response(),
    };
    let observations = fanout::observe(state, |shard, handle| {
        let filters = filters.clone();
        async move {
            if filters.shard_id.is_some_and(|wanted| wanted != shard) {
                return Ok::<_, String>(Vec::new());
            }
            let (rows, _) = file_schedules(&handle, shard).await?;
            let mut changed = Vec::new();
            for row in rows {
                let candidate = if paused {
                    !row.is_paused
                } else {
                    row.is_paused || row.auto_paused_at.is_some()
                };
                if !candidate || !filters.matches(ShardId::new(shard), &row) {
                    continue;
                }
                let name = row.workflow_name.clone().unwrap_or_default();
                if set_paused(&handle, name, paused).await.is_ok() {
                    changed.push(row.id.to_string());
                }
            }
            Ok(changed)
        }
    })
    .await;
    let (verb, operation, route) = if paused {
        ("Paused", OP_SCHEDULE_PAUSE, "POST /ui/schedules/bulk-pause")
    } else {
        (
            "Resumed",
            OP_SCHEDULE_RESUME,
            "POST /ui/schedules/bulk-resume",
        )
    };
    let mut acted_on = 0usize;
    for observation in observations {
        for id in &observation.rows {
            let op = (operation, route, id.as_str());
            let outcome = (STATUS_SUCCEEDED, None, Some(observation.shard_id));
            audit(state, headers, op, outcome).await;
        }
        acted_on += observation.rows.len();
    }
    crate::ui::schedule_bulk_redirect_to(
        params.return_to.as_deref(),
        &format!("{verb} {acted_on} schedule(s)"),
    )
}

/// `GET ui/schedules/{id}/preview`: the next fire times of one schedule.
///
/// A malformed id is a `400` and an unknown one a `404`, as on Postgres.
pub(super) async fn preview(
    State(state): State<ApiState>,
    Path(IdParams { id }): Path<IdParams>,
    Query(params): Query<SchedulePreviewUiParams>,
) -> Result<Markup, AutumnError> {
    let schedule_id = id
        .parse::<uuid::Uuid>()
        .map_err(|_| AutumnError::bad_request_msg(format!("invalid schedule id '{id}'")))?;
    let found = find(&state, &id).await.ok().flatten();
    let Some((row, handle)) = found else {
        return Err(AutumnError::not_found_msg(format!(
            "schedule {schedule_id}"
        )));
    };
    let row = ui_row(&row, schedule_id);
    let (count, count_error) =
        crate::ui::parse_schedule_preview_count_query_field(params.count.as_deref());
    let excluded =
        super::super::schedule_forecast::exclusions(&handle, crate::api::preview_calendar(&row))
            .await?;
    let preview = crate::api::schedule_preview_from_row(
        row.clone(),
        count,
        jiff::Timestamp::now(),
        &excluded,
    );
    let shard = ShardId::new(fanout::shard_of(&state, &handle));
    Ok(crate::ui::render_schedule_preview_page(
        &row,
        shard,
        &preview,
        count,
        count_error.as_deref(),
    ))
}
