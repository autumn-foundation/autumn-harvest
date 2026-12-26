//! `GET ui/workflows/{id}/timeline`: the Gantt chart of one run.

use autumn_web::error::AutumnError;
use autumn_web::reexports::axum;
use axum::extract::{Path, State};
use jiff::Timestamp;
use maud::Markup;

use super::super::api::{ApiState, map_error, parse_exec};
use super::super::reads::{IdParams, read_timeline};

/// `GET ui/workflows/{id}/timeline`.
///
/// It derives the timeline as the JSON route does, then renders the Postgres
/// page. The pause band and the ND marker read the run columns, as on
/// Postgres. The page decodes no payload and writes no audit row. An unknown
/// run is a `404`.
pub(super) async fn page(
    State(state): State<ApiState>,
    Path(IdParams { id }): Path<IdParams>,
) -> Result<Markup, AutumnError> {
    let exec = parse_exec(&id)?;
    let now = Timestamp::now();
    let (description, timeline, pause) = state
        .handle()?
        .read(move |reader| {
            let (description, timeline) = read_timeline(reader, exec, now)?;
            let pause = reader.pause_state(exec)?;
            Ok((description, timeline, pause))
        })
        .await
        .map_err(map_error)?;
    let execution = super::execution_of(&description, Some(&pause))?;
    let title = format!("Timeline · {} · Vantage", execution.workflow_name);
    let body = crate::ui::render_timeline_body(&timeline, &execution, now);
    Ok(crate::ui::layout(&title, &body, "../../", None))
}
