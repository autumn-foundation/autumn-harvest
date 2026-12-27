//! The run history and backfill pages of one schedule.
//!
//! Each page renders with the shared Postgres builder. The run history
//! reads the same page as `GET /admin/schedules/{id}/runs`. The backfill
//! form runs the same backfill as `POST /admin/schedules/{id}/backfill`,
//! with the source `ui` and the route of the form in its audit row.

use autumn_harvest::audit::{HEADER_SOURCE, SOURCE_UI};
use autumn_harvest::models::HarvestSchedule;
use autumn_harvest::types::ShardId;
use autumn_web::error::AutumnError;
use autumn_web::reexports::axum;
use axum::Form;
use axum::extract::{Path, Query, State};
use axum::http::{HeaderMap, HeaderValue};
use axum::response::{IntoResponse, Response};
use maud::Markup;

use super::super::api::ApiState;
use super::super::fanout;
use super::super::reads::IdParams;
use super::super::schedule_backfill::backfill_body;
use super::super::schedule_history::runs_response;
use super::schedules::{find, ui_row};
use crate::ui::{ScheduleBackfillForm, ScheduleRunsUiParams};

/// The schedule `raw` as the Postgres page row, and the shard of its file.
///
/// A malformed id is a `400` and an unknown one a `404`, with the Postgres
/// messages.
async fn drilldown_row(
    state: &ApiState,
    raw: &str,
) -> Result<(HarvestSchedule, ShardId), AutumnError> {
    let id = uuid::Uuid::parse_str(raw.trim()).map_err(|_| {
        AutumnError::bad_request_msg(format!("invalid schedule id '{raw}'; expected a UUID"))
    })?;
    let (row, handle) = find(state, &id.to_string())
        .await?
        .ok_or_else(|| AutumnError::not_found_msg(format!("schedule {id}")))?;
    let shard = ShardId::new(fanout::shard_of(state, &handle));
    Ok((ui_row(&row, id), shard))
}

/// `GET ui/schedules/{id}/runs`: the run history of one schedule. Admin
/// only, as on Postgres.
pub(super) async fn runs(
    State(state): State<ApiState>,
    Path(IdParams { id }): Path<IdParams>,
    Query(params): Query<ScheduleRunsUiParams>,
) -> Result<Markup, AutumnError> {
    let (row, shard) = drilldown_row(&state, &id).await?;
    let schedule = row.id;
    crate::ui::schedule_runs_page(&row, shard, &params, |runs_params| {
        runs_response(&state, schedule, runs_params)
    })
    .await
}

/// `GET ui/schedules/{id}/backfill`: the empty backfill form.
pub(super) async fn backfill_form(
    State(state): State<ApiState>,
    Path(IdParams { id }): Path<IdParams>,
) -> Result<Markup, AutumnError> {
    let (row, shard) = drilldown_row(&state, &id).await?;
    Ok(crate::ui::schedule_backfill_form_page(&row, shard))
}

/// `POST ui/schedules/{id}/backfill`: the dry run or the commit of one
/// backfill.
pub(super) async fn backfill(
    State(state): State<ApiState>,
    Path(IdParams { id }): Path<IdParams>,
    headers: HeaderMap,
    Form(form): Form<ScheduleBackfillForm>,
) -> Response {
    let (row, shard) = match drilldown_row(&state, &id).await {
        Ok(found) => found,
        Err(error) => return error.into_response(),
    };
    let mut headers = headers;
    headers.insert(HEADER_SOURCE, HeaderValue::from_static(SOURCE_UI));
    crate::ui::schedule_backfill_page(&row, shard, &id, &form, |request| async {
        let body = backfill_body(
            &state,
            id.clone(),
            &headers,
            request,
            crate::ui::SCHEDULE_BACKFILL_UI_ROUTE,
        )
        .await?;
        serde_json::from_value(body)
            .map_err(|error| AutumnError::internal_server_error_msg(error.to_string()))
    })
    .await
}
