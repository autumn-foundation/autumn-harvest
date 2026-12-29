//! `ui/dags`: the DAG list, the detail page and the run retry flow.
//!
//! The pages read the DAG catalog of the Harvest, the schedule rows of each
//! file and the runs of each DAG. They render with the Postgres functions.
//! The retry flow runs through the retry code of the JSON route. Its audit
//! row names the route of the page and the source `ui`.

use autumn_harvest::audit::SOURCE_UI;
use autumn_harvest::schedule_override::DagScheduleOverride;
use autumn_harvest::scheduler::RegisteredDag;
use autumn_harvest::types::ShardId;
use autumn_web::error::AutumnError;
use autumn_web::reexports::axum;
use axum::Form;
use axum::extract::{Path, Query, State};
use axum::http::HeaderMap;
use axum::response::{IntoResponse, Redirect, Response};
use maud::Markup;
use serde::Deserialize;

use super::super::HarvestSqlite;
use super::super::api::{ApiState, map_error};
use super::super::fanout;
use super::super::reset::{RetrySurface, retry_inner};
use crate::api::{DagRetryFailure, DagRetryRequest, DagRetryResponse};
use crate::ui::{
    DagDetailPage, DagDetailParams, DagRetryCommitForm, DagRetryConfirmParams, DagScheduleState,
};

/// The runs that the detail page lists, as on Postgres.
const DETAIL_RUNS: usize = 50;

/// The route of the retry confirm page, for its audit rows.
const CONFIRM_ROUTE: &str = "GET /ui/dags/{dag_name}/runs/{run_exec_id}/retry";

/// The route of the retry commit, for its audit rows.
const COMMIT_ROUTE: &str = "POST /ui/dags/{dag_name}/runs/{run_exec_id}/retry";

#[derive(Deserialize)]
pub(super) struct DagParams {
    dag_name: String,
}

#[derive(Deserialize)]
pub(super) struct RunParams {
    dag_name: String,
    run_exec_id: String,
}

/// The registered DAGs of `handle`, compiled as Postgres compiles them.
fn catalog(handle: &HarvestSqlite) -> Result<autumn_harvest::scheduler::DagCatalog, AutumnError> {
    autumn_harvest::scheduler::compile_dag_catalog(handle.catalog().dags.clone())
        .map_err(|error| AutumnError::internal_server_error_msg(error.to_string()))
}

/// The registered DAG `name`, or a `404`.
fn registered_dag(handle: &HarvestSqlite, name: &str) -> Result<RegisteredDag, AutumnError> {
    catalog(handle)?
        .remove(name)
        .ok_or_else(|| AutumnError::not_found_msg(format!("DAG '{name}' is not registered")))
}

/// `GET ui/dags`. The schedule rows come from each file, as Postgres reads
/// each shard.
pub(super) async fn list(State(state): State<ApiState>) -> Result<Markup, AutumnError> {
    let handle = state.handle()?;
    let dags = catalog(&handle)?;
    // A slot of another host answers through its owner.
    let files = fanout::observe_read(&state, |_| super::super::owned_reads::FileRead::Schedules {
        recent_decisions: 0,
    })
    .await;
    let observations =
        fanout::flat_rows(files, |_, file: super::super::owned_reads::ScheduleFile| {
            file.schedules
                .iter()
                .zip(&file.ids)
                .map(|(row, id)| super::schedules::ui_row(row, *id))
                .collect::<Vec<_>>()
        });
    let schedules = observations
        .into_iter()
        .map(|observation| {
            let rows = observation.error.map_or(Ok(observation.rows), Err);
            (ShardId::new(observation.shard_id), rows)
        })
        .collect();
    Ok(crate::ui::dag_list_page(dags.iter(), schedules))
}

/// The file of the run `exec`. In slot mode a run of a trigger lives on the
/// home slot of its DAG.
async fn run_file(
    state: &ApiState,
    exec: autumn_harvest::ExecutionId,
) -> Result<HarvestSqlite, AutumnError> {
    match state.fleet.get() {
        Some(fleet) => {
            let control = state.handle().ok();
            super::super::api::exec_route_file(fleet, control.as_ref(), exec).await
        }
        None => state.handle(),
    }
}

/// The override state of the DAG schedule. A failed read names the
/// failure, as on Postgres.
async fn schedule_state(handle: &HarvestSqlite, dag_name: &str) -> DagScheduleState {
    let name = dag_name.to_owned();
    match handle
        .read(move |reader| reader.schedule_override(&name))
        .await
    {
        Ok(None) => DagScheduleState::Code,
        Ok(Some(stored)) => {
            let fields = autumn_harvest::schedule_override::ScheduleOverrideFields {
                schedule: stored.fields.schedule,
                catchup: stored.fields.catchup,
                max_active_runs: stored.fields.max_active_runs,
                jitter: stored.fields.jitter,
                overlap_policy: stored.fields.overlap_policy,
                buffer_all_max: stored.fields.buffer_all_max,
            };
            DagScheduleState::Overridden(Box::new(DagScheduleOverride {
                dag_name: dag_name.to_owned(),
                fields,
                reason: stored.reason,
                updated_by: stored.updated_by,
                created_at: stored.created_at,
                updated_at: stored.updated_at,
            }))
        }
        Err(error) => DagScheduleState::Unreadable(error.to_string()),
    }
}

/// `GET ui/dags/{dag_name}`.
///
/// A present `?run=` that names no run of the DAG is a `404`, as on
/// Postgres. With no `?run=`, the page shows the latest run.
pub(super) async fn detail(
    State(state): State<ApiState>,
    Path(DagParams { dag_name }): Path<DagParams>,
    Query(params): Query<DagDetailParams>,
) -> Result<Markup, AutumnError> {
    let handle = state.handle()?;
    let dag = registered_dag(&handle, &dag_name)?;
    let summaries = super::super::dags::dag_run_summaries(&state, &handle, &dag_name).await?;
    let runs = summaries
        .iter()
        .take(DETAIL_RUNS)
        .map(super::summary_execution)
        .collect::<Result<Vec<_>, _>>()?;
    let parsed = params
        .run
        .as_deref()
        .and_then(|raw| uuid::Uuid::parse_str(raw).ok());
    let mut selected_description = None;
    let requested_valid_run = match parsed {
        Some(run) => {
            let exec = autumn_harvest::ExecutionId::from_uuid(run);
            let file = run_file(&state, exec).await?;
            match file.describe(exec).await {
                Ok(description)
                    if description
                        .summary
                        .workflow_name
                        .value()
                        .map(String::as_str)
                        == Some(dag_name.as_str()) =>
                {
                    selected_description = Some((file, description));
                    Some(run)
                }
                Ok(_)
                | Err(super::super::HarvestSqliteError::Sqlite(
                    autumn_harvest_sqlite::SqliteError::ExecutionNotFound(_),
                )) => None,
                Err(error) => return Err(map_error(error)),
            }
        }
        None => None,
    };
    let Ok(selected_run) = crate::ui::resolve_dag_run_selection(
        params.run.is_some(),
        requested_valid_run,
        runs.first().map(|run| run.id),
    ) else {
        let raw = params.run.as_deref().unwrap_or_default();
        return Err(AutumnError::not_found_msg(format!(
            "run '{raw}' is not a run of DAG '{dag_name}'"
        )));
    };
    let graph_data = match (dag.is_unified, selected_run) {
        (true, Some(run)) => {
            let (file, description) = if let Some(found) = selected_description {
                found
            } else {
                let exec = autumn_harvest::ExecutionId::from_uuid(run);
                let file = run_file(&state, exec).await?;
                let description = file.describe(exec).await.map_err(map_error)?;
                (file, description)
            };
            let nodes = super::super::dags::run_nodes(
                &state,
                &file,
                &dag.definition,
                &description,
                "dag detail UI",
            )
            .await?;
            let run_state = description
                .summary
                .state
                .value()
                .cloned()
                .unwrap_or_default();
            Some((nodes, run_state))
        }
        _ => None,
    };
    let schedule = schedule_state(&handle, &dag_name).await;
    let page = DagDetailPage {
        dag_name: &dag_name,
        dag: &dag,
        runs: &runs,
        selected_run,
        schedule: &schedule,
    };
    Ok(crate::ui::dag_detail_page(
        &page,
        &params,
        graph_data.as_ref(),
    ))
}

/// Run the retry of `run_exec_id` from `from_node`, as the Postgres page
/// does. The operator is the actor of the request.
async fn retry(
    state: &ApiState,
    headers: &HeaderMap,
    (dag_name, run_exec_id): (&str, &str),
    (from_node, reason): (&str, &str),
    (dry_run, route): (bool, &str),
) -> Result<DagRetryResponse, DagRetryFailure> {
    let (operator_id, _, _) = crate::api::audit_context(headers, &state.flags);
    let request = DagRetryRequest {
        from_nodes: vec![from_node.to_owned()],
        reason: reason.to_owned(),
        operator_id,
        dry_run,
    };
    let surface = RetrySurface {
        route,
        source: Some(SOURCE_UI),
    };
    retry_inner(state, dag_name, run_exec_id, headers, request, surface)
        .await
        .map_err(|failure| failure.into_failure())
}

/// The retry confirm page from a fresh dry run.
///
/// `reason` and `error` hold the reason and the error of a failed commit.
/// The dry run runs again, so the page shows the current plan.
async fn confirm_page(
    state: &ApiState,
    headers: &HeaderMap,
    (dag_name, run_exec_id, from_node): (&str, &str, &str),
    (reason, error): (Option<&str>, Option<&str>),
    route: &str,
) -> Markup {
    let default_reason = crate::ui::dag_retry_default_reason(from_node);
    let reason = reason.unwrap_or(&default_reason);
    let ids = (dag_name, run_exec_id);
    let outcome = retry(state, headers, ids, (from_node, reason), (true, route)).await;
    crate::ui::render_dag_retry_confirm(dag_name, run_exec_id, from_node, reason, error, outcome)
}

/// `GET ui/dags/{dag_name}/runs/{run_exec_id}/retry`: the dry run of a
/// retry, and its confirm form. Admin only.
pub(super) async fn retry_confirm(
    State(state): State<ApiState>,
    headers: HeaderMap,
    Path(RunParams {
        dag_name,
        run_exec_id,
    }): Path<RunParams>,
    Query(params): Query<DagRetryConfirmParams>,
) -> Result<Markup, AutumnError> {
    let from_node = params.from_node.unwrap_or_default();
    let ids = (dag_name.as_str(), run_exec_id.as_str(), from_node.as_str());
    Ok(confirm_page(&state, &headers, ids, (None, None), CONFIRM_ROUTE).await)
}

/// `POST ui/dags/{dag_name}/runs/{run_exec_id}/retry`: the retry. Admin
/// only.
///
/// A retry goes to the DAG page of the new run with a flash. A fork whose
/// audit row fails is a partial success, as on Postgres. Each other failure
/// renders the confirm page in place, with the reason and the error.
pub(super) async fn retry_commit(
    State(state): State<ApiState>,
    headers: HeaderMap,
    Path(RunParams {
        dag_name,
        run_exec_id,
    }): Path<RunParams>,
    Form(form): Form<DagRetryCommitForm>,
) -> Result<Response, AutumnError> {
    let reason = if form.reason.trim().is_empty() {
        crate::ui::dag_retry_default_reason(&form.from_node)
    } else {
        form.reason.clone()
    };
    let ids = (dag_name.as_str(), run_exec_id.as_str());
    let outcome = retry(
        &state,
        &headers,
        ids,
        (&form.from_node, &reason),
        (false, COMMIT_ROUTE),
    )
    .await;
    if let Err(failure) = &outcome
        && !matches!(failure, DagRetryFailure::AuditFailed { .. })
    {
        let error = failure.human_message();
        let ids = (
            dag_name.as_str(),
            run_exec_id.as_str(),
            form.from_node.as_str(),
        );
        let echo = (Some(form.reason.as_str()), Some(error.as_str()));
        let markup = confirm_page(&state, &headers, ids, echo, COMMIT_ROUTE).await;
        return Ok(markup.into_response());
    }
    let (target_run, flash) = crate::ui::dag_retry_commit_redirect(outcome, &run_exec_id);
    let flash = crate::ui::url_encode(&flash);
    let url = crate::ui::dag_detail_relative_url(&dag_name, &target_run, Some(&flash));
    Ok(Redirect::to(&url).into_response())
}
