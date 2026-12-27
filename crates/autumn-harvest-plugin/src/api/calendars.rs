//! Calendar routes.

use super::db_access::acquire_conn;
use super::errors::map_error;
use super::state::HarvestApiState;
#[cfg(test)]
use super::tokens::CreateTokenRequest;
use autumn_harvest::calendar::{
    create_calendar, delete_calendar, get_calendar, list_calendars, load_exclusions_for_calendar,
    replace_calendar_exclusions,
};
use autumn_harvest::models::HarvestCalendar;
use autumn_web::error::AutumnError;
use autumn_web::reexports::axum;
use axum::extract::Path;
use axum::http::StatusCode;
use axum::response::IntoResponse;
use axum::{Extension, Json};
use serde::{Deserialize, Serialize};

/// Response body for calendar CRUD endpoints.
#[derive(Debug, Serialize)]
struct CalendarResponse {
    name: String,
    description: Option<String>,
    built_in: bool,
    created_at: jiff::Timestamp,
    updated_at: jiff::Timestamp,
}

impl From<HarvestCalendar> for CalendarResponse {
    fn from(c: HarvestCalendar) -> Self {
        Self {
            name: c.name,
            description: c.description,
            built_in: c.built_in,
            created_at: c.created_at,
            updated_at: c.updated_at,
        }
    }
}

/// `GET /calendars` — list all calendars.
pub(super) async fn list_calendars_handler(
    Extension(api_state): Extension<HarvestApiState>,
) -> Result<impl IntoResponse, AutumnError> {
    let pool = api_state.storage_pool().map_err(map_error)?;
    let mut conn = acquire_conn(pool.default_pool()).await?;
    let calendars = list_calendars(&mut conn).await.map_err(map_error)?;
    let response: Vec<CalendarResponse> = calendars.into_iter().map(Into::into).collect();
    Ok((StatusCode::OK, Json(response)))
}

/// `GET /calendars/{name}` — get a single calendar with its exclusions.
#[derive(Debug, Serialize)]
struct CalendarDetailResponse {
    name: String,
    description: Option<String>,
    built_in: bool,
    created_at: jiff::Timestamp,
    updated_at: jiff::Timestamp,
    exclusion_dates: Vec<jiff::civil::Date>,
}

pub(super) async fn get_calendar_handler(
    Extension(api_state): Extension<HarvestApiState>,
    Path(name): Path<String>,
) -> Result<impl IntoResponse, AutumnError> {
    let pool = api_state.storage_pool().map_err(map_error)?;
    let mut conn = acquire_conn(pool.default_pool()).await?;
    let cal = get_calendar(&mut conn, &name).await.map_err(map_error)?;
    let exclusions = load_exclusions_for_calendar(&mut conn, &name)
        .await
        .map_err(map_error)?;
    Ok((
        StatusCode::OK,
        Json(CalendarDetailResponse {
            name: cal.name,
            description: cal.description,
            built_in: cal.built_in,
            created_at: cal.created_at,
            updated_at: cal.updated_at,
            exclusion_dates: exclusions,
        }),
    ))
}

/// Request body for `POST /calendars`.
#[derive(Debug, Deserialize)]
pub(super) struct CreateCalendarRequest {
    name: String,
    description: Option<String>,
}

/// `POST /calendars` — create a custom calendar.
pub(super) async fn create_calendar_handler(
    Extension(api_state): Extension<HarvestApiState>,
    Json(body): Json<CreateCalendarRequest>,
) -> Result<impl IntoResponse, AutumnError> {
    if body.name.is_empty() {
        return Err(AutumnError::bad_request_msg(
            "calendar name must not be empty",
        ));
    }
    let pool = api_state.storage_pool().map_err(map_error)?;
    // Track whether at least one shard performed a fresh insert, to
    // distinguish a successful new create from a duplicate-name conflict.
    let mut fresh_insert_cal: Option<_> = None;
    let mut conflict_cal: Option<_> = None;
    let mut shard_errors: Vec<String> = Vec::new();
    for (shard_id, shard_pool) in pool.iter_shards() {
        let mut conn = match acquire_conn(shard_pool).await {
            Ok(c) => c,
            Err(e) => {
                // Connection failure: continue so later shards are attempted;
                // collect the error, which fails the create.
                shard_errors.push(format!("shard {shard_id}: {e}"));
                continue;
            }
        };
        match create_calendar(&mut conn, &body.name, body.description.as_deref()).await {
            Ok(cal) => {
                if fresh_insert_cal.is_none() {
                    fresh_insert_cal = Some(cal);
                }
            }
            // "Already exists" on a later shard is an idempotent retry-safe no-op
            // (the shard already has the calendar from a prior attempt). Record
            // the existing row to return it if no shard performed a fresh
            // insert.
            Err(autumn_harvest::HarvestError::Config(ref msg))
                if msg.contains("already exists") =>
            {
                if conflict_cal.is_none() {
                    conflict_cal = Some(
                        get_calendar(&mut conn, &body.name)
                            .await
                            .map_err(map_error)?,
                    );
                }
            }
            Err(e) => return Err(map_error(e)),
        }
    }
    // A shard that the create missed has no calendar, so a schedule there
    // excludes nothing. The create fails closed. A retry converges, because
    // a shard that holds the calendar reports it as taken.
    if !shard_errors.is_empty() {
        return Err(AutumnError::service_unavailable_msg(format!(
            "calendar create could not reach all shards; retry to converge: {}",
            shard_errors.join("; ")
        )));
    }
    // At least one shard performed a fresh insert: this was a new calendar.
    if let Some(cal) = fresh_insert_cal {
        return Ok((StatusCode::CREATED, Json(CalendarResponse::from(cal))));
    }
    // Every reachable shard already had the calendar: the name is taken.
    if conflict_cal.is_some() {
        return Err(AutumnError::bad_request_msg(format!(
            "calendar '{}' already exists",
            body.name
        ))
        .with_status(axum::http::StatusCode::CONFLICT));
    }
    Err(AutumnError::service_unavailable_msg("no shards available"))
}

/// Request body for `PUT /calendars/{name}` — replace exclusion dates.
#[derive(Debug, Deserialize)]
pub(super) struct UpdateCalendarRequest {
    /// Complete set of exclusion dates (replaces existing). Format: `"YYYY-MM-DD"`.
    #[serde(deserialize_with = "autumn_harvest::time::parse::de::dates")]
    exclusion_dates: Vec<jiff::civil::Date>,
}

/// `PUT /calendars/{name}` — replace the exclusion set for a calendar.
pub(super) async fn update_calendar_exclusions_handler(
    Extension(api_state): Extension<HarvestApiState>,
    Path(name): Path<String>,
    Json(body): Json<UpdateCalendarRequest>,
) -> Result<impl IntoResponse, AutumnError> {
    let pool = api_state.storage_pool().map_err(map_error)?;
    // Preflight: verify the calendar exists on every reachable shard before
    // writing to any. This ensures a 404 is returned cleanly without leaving
    // partial exclusion updates on earlier shards.
    for (_, shard_pool) in pool.iter_shards() {
        let mut conn = acquire_conn(shard_pool).await?;
        match get_calendar(&mut conn, &name).await {
            Ok(_) => {}
            Err(autumn_harvest::HarvestError::NotFound(_)) => {
                return Err(AutumnError::not_found_msg(format!(
                    "calendar '{name}' not found"
                )));
            }
            Err(e) => return Err(map_error(e)),
        }
    }
    // Fanout: attempt all shards; collect failures so retries converge.
    // replace_calendar_exclusions is transactional so retrying a partial
    // fanout is safe.
    let mut shard_errors: Vec<String> = Vec::new();
    for (shard_id, shard_pool) in pool.iter_shards() {
        let mut conn = match acquire_conn(shard_pool).await {
            Ok(c) => c,
            Err(e) => {
                shard_errors.push(format!("shard {shard_id}: {e}"));
                continue;
            }
        };
        if let Err(e) = replace_calendar_exclusions(&mut conn, &name, &body.exclusion_dates).await {
            shard_errors.push(format!("shard {shard_id}: {e}"));
        }
    }
    if !shard_errors.is_empty() {
        return Err(AutumnError::service_unavailable_msg(format!(
            "calendar exclusion update failed on {} shard(s); retry to converge: {}",
            shard_errors.len(),
            shard_errors.join("; ")
        )));
    }
    Ok(StatusCode::NO_CONTENT)
}

/// `DELETE /calendars/{name}` — delete a custom calendar.
pub(super) async fn delete_calendar_handler(
    Extension(api_state): Extension<HarvestApiState>,
    Path(name): Path<String>,
) -> Result<impl IntoResponse, AutumnError> {
    let pool = api_state.storage_pool().map_err(map_error)?;
    let mut any_deleted = false;
    let mut all_not_found = true;
    let mut shard_errors: Vec<String> = Vec::new();
    for (shard_id, shard_pool) in pool.iter_shards() {
        let mut conn = match acquire_conn(shard_pool).await {
            Ok(c) => c,
            Err(e) => {
                shard_errors.push(format!("shard {shard_id}: {e}"));
                all_not_found = false;
                continue;
            }
        };
        match delete_calendar(&mut conn, &name).await {
            Ok(()) => {
                any_deleted = true;
                all_not_found = false;
            }
            // NotFound on this shard is idempotent: a prior partial delete or
            // the calendar was never on this shard. Continue so all shards
            // are attempted before deciding the response.
            Err(autumn_harvest::HarvestError::NotFound(_)) => {}
            // Config error means the calendar is built-in and cannot be deleted:
            // return 400 immediately since this is a client error, not transient.
            Err(autumn_harvest::HarvestError::Config(msg)) => {
                return Err(AutumnError::bad_request_msg(msg));
            }
            Err(e) => {
                shard_errors.push(format!("shard {shard_id}: {e}"));
                all_not_found = false;
            }
        }
    }
    // Every shard reported not-found and no errors: calendar never existed.
    if all_not_found && !any_deleted && shard_errors.is_empty() {
        return Err(AutumnError::not_found_msg(format!(
            "calendar '{name}' not found"
        )));
    }
    if !shard_errors.is_empty() {
        return Err(AutumnError::service_unavailable_msg(format!(
            "calendar delete failed on {} shard(s); retry to converge: {}",
            shard_errors.len(),
            shard_errors.join("; ")
        )));
    }
    Ok(StatusCode::NO_CONTENT)
}

#[cfg(test)]
mod chrono_input_grammar_tests {
    use super::{CreateTokenRequest, UpdateCalendarRequest};

    /// The calendar body reads a date as `chrono::NaiveDate` did. It refuses
    /// a date with a time, where jiff would drop the time and the offset.
    #[test]
    fn exclusion_dates_keep_the_chrono_grammar() {
        let body: UpdateCalendarRequest =
            serde_json::from_str(r#"{"exclusion_dates":["2026-7-4"," 2026-07-05 "]}"#).unwrap();
        assert_eq!(
            body.exclusion_dates,
            vec![jiff::civil::date(2026, 7, 4), jiff::civil::date(2026, 7, 5)]
        );
        // A date past the jiff range is refused, as the upgrade guide records.
        for bad in [
            r#"["2026-07-04T23:30:00-05:00"]"#,
            r#"["20260704"]"#,
            r#"["+10000-01-01"]"#,
        ] {
            let json = format!(r#"{{"exclusion_dates":{bad}}}"#);
            assert!(
                serde_json::from_str::<UpdateCalendarRequest>(&json).is_err(),
                "{bad}"
            );
        }
    }

    /// A far-future sentinel that `chrono` held clamps to the end of the jiff range.
    #[test]
    fn token_expiry_reads_a_far_future_sentinel() {
        let body: CreateTokenRequest =
            serde_json::from_str(r#"{"name":"ci","expires_at":"9999-12-31T23:59:59Z"}"#).unwrap();
        assert_eq!(body.expires_at, Some(jiff::Timestamp::MAX));
        let display: CreateTokenRequest =
            serde_json::from_str(r#"{"name":"ci","expires_at":"2026-12-01 09:00:00 UTC"}"#)
                .unwrap();
        assert_eq!(
            display.expires_at,
            Some("2026-12-01T09:00:00Z".parse().unwrap())
        );
        let absent: CreateTokenRequest = serde_json::from_str(r#"{"name":"ci"}"#).unwrap();
        assert_eq!(absent.expires_at, None);
    }
}
