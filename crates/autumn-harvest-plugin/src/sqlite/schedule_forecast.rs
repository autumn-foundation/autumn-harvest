//! The schedule preview and herd routes on SQLite.
//!
//! Each route keeps its Postgres path, query keys, body and refusals. Each
//! one runs the Postgres projection over the stored rows, so the two
//! backends cannot drift. A schedule `{id}` is the UUID that its workflow
//! name fixes, and the tick seeds its jitter with that UUID. So a preview
//! shows the jittered times at which the tick fires.

use autumn_harvest::models::HarvestSchedule;
use autumn_harvest_sqlite::ScheduleSummary;
use autumn_web::error::AutumnError;
use autumn_web::reexports::axum;
use axum::Json;
use axum::Router;
use axum::body::Bytes;
use axum::extract::{Path, Query, State};
use axum::http::StatusCode;
use axum::response::{IntoResponse, Response};
use axum::routing::{get, post};
use jiff::Timestamp;

use super::HarvestSqlite;
use super::api::{ApiState, map_error};
use super::ops::expr_of;
use crate::shard_fanout::FanoutRows;

/// The preview and herd routes.
pub fn routes() -> Router<ApiState> {
    Router::new()
        .route("/admin/schedules/preview", post(candidate))
        .route("/admin/schedules/herd", get(herd))
        .route("/admin/schedules/{id}/preview", get(preview))
}

/// The `{id}` segment of the preview route. A malformed id is a `400`, as
/// on Postgres. A tenant route adds the tenant, which this ignores.
#[derive(serde::Deserialize)]
struct SqliteScheduleIdParams {
    id: uuid::Uuid,
}

/// A count as the `i32` of a Postgres column.
fn saturating_i32(count: u32) -> i32 {
    i32::try_from(count).unwrap_or(i32::MAX)
}

/// The stored schedule `row` as the Postgres row, for the projections that
/// the two backends share.
///
/// This backend keeps no row times and no fire claim, so `created_at` and
/// `updated_at` hold the epoch and the claim is empty. No projection reads
/// them. The answer of `PATCH /dags/{dag_name}` is this row, so it shows the
/// epoch in both times. `id` is the schedule id of the row in its file.
pub(super) fn harvest_row(row: &ScheduleSummary, id: uuid::Uuid) -> HarvestSchedule {
    let (schedule_expr, timezone) = expr_of(&row.schedule);
    let (catchup_policy, catchup_window_secs) = row
        .config
        .catchup_policy
        .map_or((None, None), autumn_harvest::CatchupPolicy::to_db_columns);
    HarvestSchedule {
        id,
        dag_name: row.dag_name.clone(),
        schedule_expr: Some(schedule_expr),
        timezone,
        catchup: row.catchup,
        max_active_runs: saturating_i32(row.max_active_runs),
        is_paused: row.paused,
        last_run_at: row.last_run_at,
        next_run_at: row.next_run_at,
        created_at: Timestamp::UNIX_EPOCH,
        updated_at: Timestamp::UNIX_EPOCH,
        workflow_name: Some(row.workflow_name.clone()),
        workflow_input: Some(row.input.clone()),
        queue_name: Some(row.config.queue_name.clone()),
        paused_at: None,
        paused_by: None,
        pause_reason: row.pause_reason.clone(),
        jitter_secs: i64::try_from(row.jitter.as_secs()).unwrap_or(i64::MAX),
        overlap_policy: row.overlap_policy.as_str().to_owned(),
        buffered_runs: serde_json::json!(row.buffered_runs),
        buffer_all_max: saturating_i32(row.buffer_all_max),
        calendar_name: row.calendar.clone(),
        skip_policy: row.skip_policy.as_str().to_owned(),
        fire_claim_token: None,
        fire_claimed_until: None,
        consecutive_failure_limit: row.consecutive_failure_limit.map(saturating_i32),
        consecutive_failure_count: saturating_i32(row.consecutive_failure_count),
        auto_paused_at: row.auto_paused_at,
        end_at: row.end_at,
        max_runs: row.max_runs.map(saturating_i32),
        runs_started: saturating_i32(row.runs_started),
        exhausted_at: row.exhausted_at,
        exhausted_reason: row.exhausted_reason.clone(),
        catchup_policy: catchup_policy.map(str::to_owned),
        catchup_window_secs,
        last_catchup_dropped: i32::try_from(row.last_catchup_dropped).unwrap_or(i32::MAX),
        last_catchup_at: row.last_catchup_at,
        retry_policy: row
            .retry_policy
            .as_ref()
            .and_then(|policy| serde_json::to_value(policy).ok()),
    }
}

/// The exclusion dates of `calendar`. An unknown calendar excludes nothing,
/// as on Postgres.
pub(super) async fn exclusions(
    handle: &HarvestSqlite,
    calendar: Option<&str>,
) -> Result<Vec<jiff::civil::Date>, AutumnError> {
    let Some(name) = calendar.map(ToOwned::to_owned) else {
        return Ok(Vec::new());
    };
    let detail: Option<autumn_harvest_sqlite::CalendarDetail> =
        super::owned_reads::read_one(handle, super::owned_reads::FileRead::Calendar { name })
            .await
            .map_err(map_error)?;
    Ok(detail
        .map(|detail| detail.exclusion_dates)
        .unwrap_or_default())
}

/// `GET /admin/schedules/{id}/preview`. A malformed id is a `400` and an
/// unknown one a `404`, as on Postgres.
async fn preview(
    State(state): State<ApiState>,
    Path(SqliteScheduleIdParams { id }): Path<SqliteScheduleIdParams>,
    Query(params): Query<crate::api::SchedulePreviewQuery>,
) -> Result<Response, AutumnError> {
    let count = params.count.clamp(1, 100);
    let from = crate::api::parse_from_param(params.from.as_deref())
        .map_err(AutumnError::bad_request_msg)?;
    let handle = state.handle()?;
    // The owner of a slot of another host answers each read.
    let schedules = super::owned_reads::schedule_file(&handle)
        .await
        .map_err(map_error)?;
    let row = schedules
        .find(id)
        .ok_or_else(|| AutumnError::not_found_msg(format!("schedule {id}")))?;
    let row = harvest_row(row, id);
    let excluded = exclusions(&handle, crate::api::preview_calendar(&row)).await?;
    let preview = crate::api::schedule_preview_from_row(row, count, from, &excluded);
    Ok((StatusCode::OK, Json(preview)).into_response())
}

/// `POST /admin/schedules/preview`. It writes nothing. A refusal names its
/// field, as on Postgres.
async fn candidate(State(state): State<ApiState>, body: Bytes) -> Result<Response, AutumnError> {
    let body: crate::api::CandidateSchedulePreviewRequest = serde_json::from_slice(&body)
        .map_err(|error| AutumnError::bad_request_msg(format!("invalid request body: {error}")))?;
    let candidate = match crate::api::validate_candidate(&body) {
        Ok(candidate) => candidate,
        Err(refusal) => return refusal.into_result().map(IntoResponse::into_response),
    };
    let handle = state.handle()?;
    if let Some(name) = candidate.calendar().map(ToOwned::to_owned) {
        let found = handle
            .read({
                let name = name.clone();
                move |reader| reader.calendar(&name)
            })
            .await
            .map_err(map_error)?;
        if found.is_none() {
            return Ok(crate::api::candidate_calendar_not_found(&name).into_response());
        }
    }
    let excluded = exclusions(&handle, candidate.exclusion_calendar()).await?;
    Ok(candidate.respond(&excluded).into_response())
}

/// `GET /admin/schedules/herd`. It reads each file, as Postgres reads each
/// shard. In slot mode a code schedule lives on a slot file. A file that
/// cannot be read makes the report `partial` and names its shard.
async fn herd(
    State(state): State<ApiState>,
    Query(params): Query<crate::api::ScheduleHerdQuery>,
) -> Result<Response, AutumnError> {
    let from = crate::api::parse_from_param(params.from.as_deref())
        .map_err(AutumnError::bad_request_msg)?;
    // A slot of another host answers through its owner.
    let files = super::fanout::observe_read(&state, |_| super::owned_reads::FileRead::Schedules {
        recent_decisions: 0,
    })
    .await;
    let observations =
        super::fanout::flat_rows(files, |_, file: super::owned_reads::ScheduleFile| {
            file.schedules
                .iter()
                .zip(&file.ids)
                .map(|(row, id)| harvest_row(row, *id))
                .collect::<Vec<_>>()
        });
    let FanoutRows {
        rows,
        status,
        unavailable_shards,
    } = crate::api::build_schedule_fanout(observations);
    // The forecast is CPU work with no await point, as on Postgres.
    let mut report = tokio::task::spawn_blocking(move || {
        crate::api::build_herd_report(
            &rows,
            Timestamp::now(),
            from,
            params.hours,
            params.bucket_secs,
            params.min_herd,
            params.limit,
        )
    })
    .await
    .map_err(AutumnError::internal_server_error)?;
    report.status = status;
    report.unavailable_shards = unavailable_shards;
    Ok(Json(report).into_response())
}
