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

use super::api::{ApiState, map_error};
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

/// `POST /calendars`: create a custom calendar. A taken name is a `409`.
async fn create(
    State(state): State<ApiState>,
    Json(body): Json<SqliteCreateCalendarRequest>,
) -> Result<(StatusCode, Json<CalendarResponse>), AutumnError> {
    if body.name.is_empty() {
        return Err(AutumnError::bad_request_msg(
            "calendar name must not be empty",
        ));
    }
    let row = state
        .handle()?
        .run(move |runtime| runtime.create_calendar(&body.name, body.description.as_deref()))
        .await
        .map_err(map_error)?
        .map_err(|error| map_error(error.into()))?;
    Ok((StatusCode::CREATED, Json(row.into())))
}

/// `PUT /calendars/{name}`: replace the dates of a calendar.
async fn replace(
    State(state): State<ApiState>,
    Path(SqliteCalendarParams { name }): Path<SqliteCalendarParams>,
    Json(body): Json<SqliteUpdateCalendarRequest>,
) -> Result<StatusCode, AutumnError> {
    state
        .handle()?
        .run(move |runtime| runtime.replace_calendar_exclusions(&name, &body.exclusion_dates))
        .await
        .map_err(map_error)?
        .map_err(|error| map_error(error.into()))?;
    Ok(StatusCode::NO_CONTENT)
}

/// `DELETE /calendars/{name}`: delete a custom calendar. A built-in one is
/// a `400`, as on Postgres.
async fn delete(
    State(state): State<ApiState>,
    Path(SqliteCalendarParams { name }): Path<SqliteCalendarParams>,
) -> Result<StatusCode, AutumnError> {
    state
        .handle()?
        .run(move |runtime| runtime.delete_calendar(&name))
        .await
        .map_err(map_error)?
        .map_err(|error| map_error(error.into()))?;
    Ok(StatusCode::NO_CONTENT)
}
