//! The calendar routes on SQLite.
//!
//! Each route keeps its Postgres path, status codes, bodies and gate. A
//! read uses the read-only connection. A write runs on the driver task.
//! The Postgres routes write no audit row, so these write none.

use autumn_harvest_sqlite::{CalendarDetail, CalendarRow};
use autumn_web::error::AutumnError;
use autumn_web::reexports::axum;
use axum::extract::{Path, State};
use axum::http::StatusCode;
use axum::middleware;
use axum::routing::get;
use axum::{Json, Router};
use serde::{Deserialize, Serialize};

use super::HarvestSqliteError;
use super::api::{ApiState, map_error};
use super::fanout::{Applied, write_every_file};
use super::forwarded::{CreateCalendar, DeleteCalendar, LacksCalendar, ReplaceCalendar};
use crate::api::HarvestApiState;

/// The calendar routes. A write needs harvest admin, as on Postgres.
pub fn routes(flags: &HarvestApiState) -> Router<ApiState> {
    let admin = middleware::from_fn_with_state(flags.clone(), crate::api::require_harvest_admin);
    Router::new()
        .route(
            "/calendars",
            get(list).merge(axum::routing::post(create).route_layer(admin.clone())),
        )
        .route(
            "/calendars/{name}",
            get(get_one).merge(
                axum::routing::put(replace)
                    .delete(delete)
                    .route_layer(admin),
            ),
        )
}

/// One calendar, in the Postgres `CalendarResponse` shape.
#[derive(Debug, Serialize)]
struct CalendarResponse {
    name: String,
    description: Option<String>,
    built_in: bool,
    created_at: jiff::Timestamp,
    updated_at: jiff::Timestamp,
}

impl From<CalendarRow> for CalendarResponse {
    fn from(c: CalendarRow) -> Self {
        Self {
            name: c.name,
            description: c.description,
            built_in: c.built_in,
            created_at: c.created_at,
            updated_at: c.updated_at,
        }
    }
}

/// One calendar and its dates, in the Postgres `CalendarDetailResponse`
/// shape.
#[derive(Debug, Serialize)]
struct CalendarDetailResponse {
    #[serde(flatten)]
    calendar: CalendarResponse,
    exclusion_dates: Vec<jiff::civil::Date>,
}

impl From<CalendarDetail> for CalendarDetailResponse {
    fn from(detail: CalendarDetail) -> Self {
        Self {
            calendar: detail.calendar.into(),
            exclusion_dates: detail.exclusion_dates,
        }
    }
}

/// The body of `POST /calendars`.
#[derive(Debug, Deserialize)]
struct SqliteCreateCalendarRequest {
    name: String,
    description: Option<String>,
}

/// The body of `PUT /calendars/{name}`: the whole new set of dates.
#[derive(Debug, Deserialize)]
struct SqliteUpdateCalendarRequest {
    #[serde(deserialize_with = "autumn_harvest::time::parse::de::dates")]
    exclusion_dates: Vec<jiff::civil::Date>,
}

/// The `{name}` segment. A tenant route adds the tenant to the path, so a
/// bare `Path<String>` would refuse it.
#[derive(Deserialize)]
struct SqliteCalendarParams {
    name: String,
}

/// The `404` of a missing calendar, as on Postgres.
fn not_found(name: &str) -> AutumnError {
    AutumnError::not_found_msg(format!("calendar '{name}' not found"))
}

/// `GET /calendars`: every calendar, by name.
async fn list(State(state): State<ApiState>) -> Result<Json<Vec<CalendarResponse>>, AutumnError> {
    let rows = state
        .handle()?
        .read(autumn_harvest_sqlite::SqliteReader::list_calendars)
        .await
        .map_err(map_error)?;
    Ok(Json(rows.into_iter().map(Into::into).collect()))
}

/// `GET /calendars/{name}`: one calendar and its dates.
async fn get_one(
    State(state): State<ApiState>,
    Path(SqliteCalendarParams { name }): Path<SqliteCalendarParams>,
) -> Result<Json<CalendarDetailResponse>, AutumnError> {
    let key = name.clone();
    let detail = state
        .handle()?
        .read(move |reader| reader.calendar(&key))
        .await
        .map_err(map_error)?
        .ok_or_else(|| not_found(&name))?;
    Ok(Json(detail.into()))
}

/// The error of each file that refused or failed a calendar write, by
/// shard, as an HTTP answer.
///
/// A refusal crosses the inbox as its status. So the status names the
/// refusal on the driver and through a front alike.
fn file_errors(failed: Vec<(i32, HarvestSqliteError)>) -> Vec<(i32, AutumnError)> {
    failed
        .into_iter()
        .map(|(shard_id, error)| (shard_id, map_error(error)))
        .collect()
}

/// The Postgres `503` of a calendar write that did not reach each file. A
/// retry converges, because each file write is idempotent.
fn unconverged(action: &str, errors: &[(i32, AutumnError)]) -> AutumnError {
    let lines: Vec<String> = errors
        .iter()
        .map(|(shard_id, error)| format!("shard {shard_id}: {error}"))
        .collect();
    AutumnError::service_unavailable_msg(format!(
        "{action} failed on {} shard(s); retry to converge: {}",
        lines.len(),
        lines.join("; ")
    ))
}

/// The answer of a calendar write on its only file: the answer of that
/// file. It is `None` when the write had more than one file.
fn sole_error<T>(
    applied: &Applied<T>,
    errors: &mut Vec<(i32, AutumnError)>,
) -> Option<AutumnError> {
    (applied.targets == 1)
        .then(|| errors.pop().map(|(_, error)| error))
        .flatten()
}

/// `POST /calendars`: create a custom calendar in every file, as the
/// Postgres route creates it on every shard.
///
/// It creates a missing slot file, so a schedule there reads the calendar.
/// A fresh row in some file is a `201`. A name that each file holds is a
/// `409`. A file that fails the write is a `503`, so a create that missed a
/// file never reads as done. A retry then converges.
async fn create(
    State(state): State<ApiState>,
    Json(body): Json<SqliteCreateCalendarRequest>,
) -> Result<(StatusCode, Json<CalendarResponse>), AutumnError> {
    if body.name.is_empty() {
        return Err(AutumnError::bad_request_msg(
            "calendar name must not be empty",
        ));
    }
    let write = CreateCalendar {
        name: body.name,
        description: body.description,
    };
    let mut applied = write_every_file(&state, true, |_, file| {
        let write = write.clone();
        async move { file.forward(write).await }
    })
    .await;
    let mut errors = file_errors(std::mem::take(&mut applied.failed));
    if let Some(error) = sole_error(&applied, &mut errors) {
        return Err(error);
    }
    let (taken, failed): (Vec<_>, Vec<_>) = errors
        .into_iter()
        .partition(|(_, error)| error.status() == StatusCode::CONFLICT);
    if !failed.is_empty() {
        return Err(unconverged("calendar create", &failed));
    }
    if let Some((_, row)) = applied.per_shard.into_iter().next() {
        return Ok((StatusCode::CREATED, Json(row.into())));
    }
    Err(taken.into_iter().next().map_or_else(
        || AutumnError::service_unavailable_msg("no shards available"),
        |(_, error)| error,
    ))
}

/// `PUT /calendars/{name}`: replace the dates of a calendar in every file,
/// as the Postgres route replaces them on every shard.
///
/// It reads each file first. A file that does not hold the calendar is a
/// `404`, and no file changes. A file that fails the write is a `503`. A
/// retry then converges, because each file replaces its whole set.
async fn replace(
    State(state): State<ApiState>,
    Path(SqliteCalendarParams { name }): Path<SqliteCalendarParams>,
    Json(body): Json<SqliteUpdateCalendarRequest>,
) -> Result<StatusCode, AutumnError> {
    let check = LacksCalendar { name: name.clone() };
    let lacking = write_every_file(&state, false, |_, file| {
        let check = check.clone();
        async move { file.forward(check).await }
    })
    .await;
    if let Some((_, error)) = lacking.failed.into_iter().next() {
        return Err(map_error(error));
    }
    if lacking.per_shard.iter().any(|(_, lacks)| *lacks) {
        return Err(not_found(&name));
    }
    let write = ReplaceCalendar {
        name,
        dates: body.exclusion_dates,
    };
    let mut applied = write_every_file(&state, false, |_, file| {
        let write = write.clone();
        async move { file.forward(write).await }
    })
    .await;
    let mut errors = file_errors(std::mem::take(&mut applied.failed));
    if let Some(error) = sole_error(&applied, &mut errors) {
        return Err(error);
    }
    if !errors.is_empty() {
        return Err(unconverged("calendar exclusion update", &errors));
    }
    Ok(StatusCode::NO_CONTENT)
}

/// `DELETE /calendars/{name}`: delete a custom calendar from every file,
/// as the Postgres route deletes it from every shard.
///
/// A built-in one is a `400`. A file that does not hold the calendar
/// changes nothing. A calendar that no file holds is a `404`. A file that
/// fails the delete is a `503`, and a retry converges.
async fn delete(
    State(state): State<ApiState>,
    Path(SqliteCalendarParams { name }): Path<SqliteCalendarParams>,
) -> Result<StatusCode, AutumnError> {
    let write = DeleteCalendar { name: name.clone() };
    let mut applied = write_every_file(&state, false, |_, file| {
        let write = write.clone();
        async move { file.forward(write).await }
    })
    .await;
    let mut errors = file_errors(std::mem::take(&mut applied.failed));
    if let Some(error) = sole_error(&applied, &mut errors) {
        return Err(error);
    }
    if let Some(index) = errors
        .iter()
        .position(|(_, error)| error.status() == StatusCode::BAD_REQUEST)
    {
        return Err(errors.swap_remove(index).1);
    }
    let failed: Vec<_> = errors
        .into_iter()
        .filter(|(_, error)| error.status() != StatusCode::NOT_FOUND)
        .collect();
    if !failed.is_empty() {
        return Err(unconverged("calendar delete", &failed));
    }
    if applied.per_shard.is_empty() {
        return Err(not_found(&name));
    }
    Ok(StatusCode::NO_CONTENT)
}
