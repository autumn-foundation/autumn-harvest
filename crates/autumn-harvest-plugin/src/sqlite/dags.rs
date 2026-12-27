//! The DAG routes on SQLite (issue #2934).
//!
//! A unified DAG runs as a workflow execution on both backends. The driver
//! registers each `#[dag]` with `SqliteRuntime::register_dag`, so the walker,
//! the replay and the schedule are those of Postgres. These routes keep the
//! Postgres paths, status codes and field names of `api/dags.rs`:
//!
//! - `GET /dags`: each registered DAG, with its schedule row when it has one.
//! - `GET /dags/{dag_name}/runs`: every run of the DAG, newest first.
//! - `GET /dags/{dag_name}/runs/{run_exec_id}`: the annotated run graph.
//! - `POST /dags/{dag_name}/trigger`: one run now, under the trigger rules of
//!   `trigger_unified_dag`. It writes one audit row.
//! - `POST /dags/{dag_name}/runs/{run_exec_id}/retry`: a reset of a failed
//!   run to the cut before the named nodes. See [`super::reset`].
//! - `PATCH /dags/{dag_name}`: pause or resume the DAG schedule, and set or
//!   clear its operator override. It writes one audit row on each outcome.

use autumn_harvest::ExecutionId;
use autumn_harvest::audit::{OP_DAG_PATCH, OP_DAG_TRIGGER, TARGET_DAG};
use autumn_harvest::models::HarvestSchedule;
use autumn_harvest::policy::{OverlapPolicy, Schedule};
use autumn_harvest::schedule_patch::ScheduleOverridePatch;
use autumn_harvest_sqlite::{
    ExecutionFilter, HistoryFilter, PagedEvent, SqliteError, SqliteReader, Stored,
};
use autumn_web::error::AutumnError;
use autumn_web::reexports::axum;
use axum::Json;
use axum::Router;
use axum::body::Bytes;
use axum::extract::rejection::JsonRejection;
use axum::extract::{Path, State};
use axum::http::{HeaderMap, StatusCode};
use axum::middleware;
use axum::response::{IntoResponse, Response};
use axum::routing::{get, post};
use jiff::Timestamp;
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};

use super::api::{ApiState, map_error, parse_exec, summary_json};
use super::forwarded::{Tri, on_driver};
use super::front::Forward;
use super::ops::{Audit, audit, expr_of};
use super::schedule_forecast::harvest_row;
use super::{HarvestSqlite, HarvestSqliteError};

/// The DAG routes. The #1802 gate of the caller covers the trigger.
///
/// The run graph is an admin read, as on Postgres (`api/router.rs`). The
/// list and the run list carry no admin layer there, so none here either.
pub fn routes(flags: &crate::api::HarvestApiState) -> Router<ApiState> {
    let admin = middleware::from_fn_with_state(flags.clone(), crate::api::require_harvest_admin);
    Router::new()
        .route("/dags", get(list))
        .route("/dags/{dag_name}", axum::routing::patch(patch_dag))
        .route("/dags/{dag_name}/runs", get(runs))
        .route(
            "/dags/{dag_name}/runs/{run_exec_id}",
            get(run_graph).route_layer(admin),
        )
        .route(
            "/dags/{dag_name}/runs/{run_exec_id}/retry",
            post(super::reset::retry_dag_run),
        )
        .route("/dags/{dag_name}/trigger", post(trigger))
}

/// `{dag_name}`. A named field lets a tenant route add `{tenant}`.
#[derive(Deserialize)]
struct DagParams {
    dag_name: String,
}

/// `{dag_name}` and `{run_exec_id}`, by name, for the same reason.
#[derive(Deserialize)]
struct RunParams {
    dag_name: String,
    run_exec_id: String,
}

/// One DAG in the Postgres `DagSummary` shape.
#[derive(Debug, Serialize)]
struct DagSummary {
    name: String,
    schedule_expr: Option<String>,
    is_paused: bool,
    next_run_at: Option<Timestamp>,
    max_active_runs: i32,
    catchup: bool,
    task_count: usize,
}

/// The node count of `dag`. A graph that does not build counts zero, as
/// `RegisteredDag::task_count` does on Postgres.
fn task_count(dag: &autumn_harvest::DagInfo) -> usize {
    dag.build_definition()
        .map_or(0, |definition| definition.tasks().len())
}

/// The registered DAG `name`, or a `404`.
pub(super) fn registered(
    handle: &HarvestSqlite,
    name: &str,
) -> Result<autumn_harvest::DagInfo, AutumnError> {
    handle
        .catalog()
        .dags
        .iter()
        .find(|dag| dag.name == name)
        .cloned()
        .ok_or_else(|| AutumnError::not_found_msg(format!("DAG '{name}' is not registered")))
}

/// `GET /dags`: each registered DAG, sorted by name.
///
/// A DAG with a schedule row reports the row. A DAG without one reports its
/// code values, as on Postgres. The rows come from each file, as Postgres
/// reads each shard. In slot mode a DAG schedule lives on its home slot. A
/// file that cannot be read gives the `partial` envelope.
async fn list(State(state): State<ApiState>) -> Result<Json<Value>, AutumnError> {
    let handle = state.handle()?;
    // A slot of another host answers through its owner.
    let files = super::fanout::observe_read(&state, |_| super::owned_reads::FileRead::Schedules {
        recent_decisions: 0,
    })
    .await;
    let observations =
        super::fanout::flat_rows(files, |_, file: super::owned_reads::ScheduleFile| {
            file.schedules
        });
    let collected = crate::shard_fanout::collect_fanout_rows(observations);
    let rows = collected.rows;
    let mut dags: Vec<DagSummary> = handle
        .catalog()
        .dags
        .iter()
        .map(|dag| {
            let row = rows.iter().find(|row| row.workflow_name == dag.name);
            DagSummary {
                name: dag.name.to_owned(),
                schedule_expr: row.map_or_else(
                    || dag.schedule.as_ref().map(|s| expr_of(s).0),
                    |row| Some(expr_of(&row.schedule).0),
                ),
                is_paused: row.is_some_and(|row| row.paused),
                next_run_at: row.and_then(|row| row.next_run_at),
                max_active_runs: i32::try_from(
                    row.map_or(dag.max_active_runs, |row| row.max_active_runs),
                )
                .unwrap_or(i32::MAX),
                catchup: row.map_or(dag.catchup, |row| row.catchup),
                task_count: task_count(dag),
            }
        })
        .collect();
    dags.sort_by(|a, b| a.name.cmp(&b.name));
    crate::api::fanout_list_json(
        "dags",
        dags,
        collected.status,
        &collected.unavailable_shards,
    )
}

/// `GET /dags/{dag_name}/runs`: every run of the DAG, newest first.
///
/// In slot mode a trigger writes the home slot of the DAG, and a schedule
/// fire still writes the control file. So the list reads both files and
/// merges them, newest first. A read never creates the home slot file.
async fn runs(
    State(state): State<ApiState>,
    Path(DagParams { dag_name }): Path<DagParams>,
) -> Result<Json<Value>, AutumnError> {
    let handle = state.handle()?;
    registered(&handle, &dag_name)?;
    let summaries = dag_run_summaries(&state, &handle, &dag_name).await?;
    Ok(Json(Value::Array(
        summaries.iter().map(summary_json).collect(),
    )))
}

/// Every run of the DAG `dag_name`, newest first.
///
/// In slot mode the runs of a trigger are on the home slot of the DAG. The
/// runs of a schedule fire are on the control file. So the list reads both
/// files and merges them. A read never creates the home slot file.
pub(super) async fn dag_run_summaries(
    state: &ApiState,
    handle: &HarvestSqlite,
    dag_name: &str,
) -> Result<Vec<autumn_harvest_sqlite::ExecutionSummary>, AutumnError> {
    let mut summaries = all_runs(handle, dag_name).await?;
    let home = match state.fleet.get() {
        Some(fleet) => super::slots::dag_home(fleet, dag_name)
            .await
            .map_err(map_error)?,
        None => None,
    };
    if let Some(home) = home {
        summaries.extend(all_runs(&home, dag_name).await?);
        summaries.sort_by(|a, b| {
            let started = |summary: &autumn_harvest_sqlite::ExecutionSummary| {
                summary.started_at.value().copied()
            };
            started(b).cmp(&started(a))
        });
    }
    Ok(summaries)
}

/// Every run of the DAG `dag_name` in the file of `handle`, newest first.
async fn all_runs(
    handle: &HarvestSqlite,
    dag_name: &str,
) -> Result<Vec<autumn_harvest_sqlite::ExecutionSummary>, AutumnError> {
    let mut summaries = Vec::new();
    let mut filter = ExecutionFilter::new().workflow_name(dag_name.to_owned());
    loop {
        let page = handle.list(filter.clone()).await.map_err(map_error)?;
        summaries.extend(page.executions);
        let Some(next) = page.next else {
            return Ok(summaries);
        };
        filter.before = Some(next);
    }
}

/// `GET /dags/{dag_name}/runs/{run_exec_id}`: the run graph.
///
/// It reads the definition of the DAG and the history of the run, as on
/// Postgres. A run of another workflow is a `404`. The history is read back
/// from the payload store and decoded before the derive, as on Postgres.
async fn run_graph(
    State(state): State<ApiState>,
    Path(RunParams {
        dag_name,
        run_exec_id,
    }): Path<RunParams>,
) -> Result<Response, AutumnError> {
    let handle = state.handle()?;
    let dag = registered(&handle, &dag_name)?;
    let definition = dag
        .build_definition()
        .map_err(|error| AutumnError::internal_server_error_msg(error.to_string()))?;
    let exec = parse_exec(&run_exec_id)?;
    let description = handle.describe(exec).await.map_err(map_error)?;
    let summary = &description.summary;
    if summary.workflow_name.value().map(String::as_str) != Some(dag_name.as_str()) {
        return Err(AutumnError::not_found_msg(format!(
            "execution {exec} is not a run of DAG '{dag_name}'"
        )));
    }
    let state_text = summary.state.value().cloned().unwrap_or_default();
    let started_at = summary.started_at.value().copied().unwrap_or_default();
    let finished_at = match &summary.closed_at {
        Stored::Value(at) => Some(*at),
        _ => None,
    };
    let nodes = run_nodes(&state, &handle, &definition, &description, "dag run graph").await?;
    let response = crate::dag_graph::DagRunGraphResponse {
        run_exec_id: exec.to_string(),
        dag_name,
        state: state_text,
        started_at,
        finished_at,
        nodes,
    };
    Ok((StatusCode::OK, Json(response)).into_response())
}

/// The nodes of the run graph of the run `description` of `definition`.
///
/// The compensator exclusion reads `ActivityScheduled.input`. So the graph
/// reads the history with each reference read back and each envelope
/// decoded, through the shared Postgres pass. `surface` names the caller in
/// the log line of a failed decode.
pub(super) async fn run_nodes(
    state: &ApiState,
    handle: &HarvestSqlite,
    definition: &autumn_harvest::DagDefinition,
    description: &autumn_harvest_sqlite::ExecutionDescription,
    surface: &'static str,
) -> Result<Vec<crate::dag_graph::DagRunNode>, AutumnError> {
    let summary = &description.summary;
    let exec = summary
        .execution_id()
        .ok_or_else(|| AutumnError::internal_server_error_msg("a stored run has no id"))?;
    let state_text = summary.state.value().cloned().unwrap_or_default();
    let started_at = summary.started_at.value().copied().unwrap_or_default();
    let events = timestamped_history(handle, exec, started_at).await?;
    let codecs = state.flags.payload_codecs();
    let offloader = handle.catalog().payload_offloader.clone();
    let events =
        crate::api::decode_graph_history(events, exec, &codecs, offloader.as_deref(), surface)
            .await;
    Ok(crate::dag_graph::build_run_graph(
        definition,
        &events,
        &state_text,
    ))
}

/// The whole history of `exec`, each event with its append time.
///
/// An event written before #2489 has no time. It takes `fallback`, the
/// start of the run.
async fn timestamped_history(
    handle: &HarvestSqlite,
    exec: ExecutionId,
    fallback: Timestamp,
) -> Result<Vec<(Timestamp, autumn_harvest::WorkflowEvent)>, AutumnError> {
    let events = handle
        .read(move |reader| all_history(reader, exec))
        .await
        .map_err(map_error)?;
    Ok(events
        .into_iter()
        .map(|paged| (paged.recorded_at.unwrap_or(fallback), paged.event))
        .collect())
}

/// Every event of `exec`, page by page.
///
/// The next page starts at `page.next`. That cursor is the `id` of an
/// event, which is one more than its `event_id`. A cursor from `event_id`
/// reads the last event of each page twice.
fn all_history(reader: &SqliteReader, exec: ExecutionId) -> Result<Vec<PagedEvent>, SqliteError> {
    let mut events = Vec::new();
    let mut after = None;
    loop {
        let page = reader.history_page(exec, &HistoryFilter::new().after(after).limit(u32::MAX))?;
        events.extend(page.events);
        match page.next {
            Some(next) => after = Some(next),
            None => return Ok(events),
        }
    }
}

/// The body of `POST /dags/{dag_name}/trigger`, as on Postgres.
#[derive(Debug, Default, Deserialize)]
struct TriggerBody {
    #[serde(default)]
    conf: Option<Value>,
}

/// The route template of the DAG patch route.
// `{dag_name}` is an axum path in an audit label, not a format argument.
#[allow(clippy::literal_string_with_formatting_args)]
const PATCH_ROUTE: &str = "PATCH /dags/{dag_name}";

/// A refused DAG patch: the summary of its audit row and its answer. The
/// box keeps the error side of each `Result` small.
type Refused = Box<(String, AutumnError)>;

/// The refusal with the audit summary `summary` and the answer `error`.
fn refusal(summary: impl Into<String>, error: AutumnError) -> Refused {
    Box::new((summary.into(), error))
}

/// `PATCH /dags/{dag_name}`: pause or resume the DAG schedule, and set or
/// clear its operator override, as `patch_dag` does on Postgres.
///
/// The steps and their answers are those of Postgres:
///
/// - A body that does not parse, or that changes nothing, is a `400`.
/// - An override of a DAG that is not registered is a `404`.
/// - An override value that the checks refuse is a `400`. It writes nothing.
/// - A pause of a DAG with no schedule row is a `404`.
///
/// Each outcome writes one audit row. The answer is the schedule row in the
/// Postgres `HarvestSchedule` shape. This backend keeps no row times, so
/// `created_at` and `updated_at` hold the epoch.
async fn patch_dag(
    State(state): State<ApiState>,
    Path(DagParams { dag_name }): Path<DagParams>,
    headers: HeaderMap,
    request: Result<Json<crate::api::DagPatchRequest>, JsonRejection>,
) -> Result<Json<HarvestSchedule>, AutumnError> {
    let handle = state.handle()?;
    let (actor, _, _) = crate::api::audit_context(&headers, &state.flags);
    let result = patch_inner(&handle, &dag_name, actor, request).await;
    let row = Audit {
        operation: OP_DAG_PATCH,
        target_type: TARGET_DAG,
        target_id: Some(&dag_name),
        route: PATCH_ROUTE,
    };
    let summary = result.as_ref().err().map(|refused| refused.0.clone());
    audit(&state, &headers, &row, summary).await;
    result.map(Json).map_err(|refused| refused.1)
}

/// The steps of [`patch_dag`]. An error carries its audit summary.
async fn patch_inner(
    handle: &HarvestSqlite,
    dag_name: &str,
    actor: String,
    request: Result<Json<crate::api::DagPatchRequest>, JsonRejection>,
) -> Result<HarvestSchedule, Refused> {
    let parsed = match request {
        Ok(Json(request)) => request
            .override_patch()
            .map(|patch| (request, patch))
            .map_err(|message| format!("invalid request body: {message}")),
        Err(rejection) => Err(format!("invalid request body: {}", rejection.body_text())),
    };
    let (request, patch) = parsed.map_err(|summary| {
        let error = AutumnError::bad_request_msg(summary.clone());
        refusal(summary, error)
    })?;
    let overriding = request.clear_override || !patch.is_empty();
    if !overriding && request.paused.is_none() {
        let summary = "empty patch: set paused, an override field or clear_override";
        return Err(refusal(summary, AutumnError::bad_request_msg(summary)));
    }
    let registered = handle.catalog().dags.iter().any(|dag| dag.name == dag_name);
    if overriding {
        // An override needs the code value to merge over and to check.
        if !registered {
            let error = AutumnError::not_found_msg(format!("dag '{dag_name}' is not registered"));
            return Err(refusal("dag not registered", error));
        }
        let write = DagOverride {
            name: dag_name.to_owned(),
            clear: request.clear_override,
            patch: WirePatch::of(patch),
            actor,
            reason: request.reason.clone(),
        };
        override_outcome(handle.forward(write).await)?;
    }
    if let Some(paused) = request.paused {
        let write = SetDagPaused {
            name: dag_name.to_owned(),
            paused,
        };
        match handle.forward(write).await {
            Err(HarvestSqliteError::Sqlite(SqliteError::ScheduleNotFound(_))) => {
                let error = AutumnError::not_found_msg(format!("dag '{dag_name}'"));
                return Err(refusal("dag not found", error));
            }
            other => other.map_err(refused)?,
        }
    }
    handle
        .read(autumn_harvest_sqlite::SqliteReader::list_schedules)
        .await
        .map_err(refused)?
        .iter()
        .find(|row| row.workflow_name == dag_name)
        .map(|row| harvest_row(row, handle.schedule_id(&row.workflow_name)))
        .ok_or_else(|| {
            let error = AutumnError::not_found_msg(format!("dag '{dag_name}'"));
            refusal("dag not found", error)
        })
}

/// The answer of an override write. A value that the checks refuse is a
/// `400`, as a `Config` error is on Postgres.
fn override_outcome(outcome: Result<(), HarvestSqliteError>) -> Result<(), Refused> {
    match outcome {
        Ok(()) => Ok(()),
        Err(HarvestSqliteError::Sqlite(SqliteError::InvalidSchedule(message))) => {
            let summary = format!("invalid schedule override: {message}");
            Err(refusal(
                summary.clone(),
                AutumnError::bad_request_msg(summary),
            ))
        }
        Err(error) => Err(refused(error)),
    }
}

/// A backend error as a refusal, with its text as the audit summary.
fn refused(error: HarvestSqliteError) -> Refused {
    refusal(error.to_string(), map_error(error))
}

/// The route template of the DAG trigger route.
// `{dag_name}` is an axum path in an audit label, not a format argument.
#[allow(clippy::literal_string_with_formatting_args)]
const TRIGGER_ROUTE: &str = "POST /dags/{dag_name}/trigger";

/// `POST /dags/{dag_name}/trigger`: one run now. It answers `201` with the
/// Postgres start body. A paused schedule or a full run limit is a `409`.
///
/// A DAG run is a run of the type `dag_name`. So a reserved type gets `403`
/// before any other check, as on Postgres (issue #2972).
async fn trigger(
    State(state): State<ApiState>,
    Path(DagParams { dag_name }): Path<DagParams>,
    headers: HeaderMap,
    body: Bytes,
) -> Result<Response, AutumnError> {
    let caller = super::api::Caller::of(&headers, &state);
    let route = super::api::audit_route(&state, TRIGGER_ROUTE);
    let refusal = crate::api::RefusalAudit {
        target_type: TARGET_DAG,
        ..caller.refusal(OP_DAG_TRIGGER, Some(&dag_name), &route)
    };
    if let Some(response) =
        crate::api::refuse_reserved_workflow_type(&state.flags, &dag_name, &refusal).await
    {
        return Ok(response);
    }
    let conf = if body.is_empty() {
        None
    } else {
        serde_json::from_slice::<TriggerBody>(&body)
            .map_err(|error| AutumnError::bad_request_msg(format!("invalid body: {error}")))?
            .conf
    };
    trigger_reply(&state, dag_name, &headers, conf, TRIGGER_ROUTE).await
}

/// Trigger a run of `dag_name`, write its audit row and answer the Postgres
/// start body.
///
/// The trigger route and the MCP `start_{dag}` tool share it, so both apply
/// the same trigger rules. `route` names the origin in the audit row.
async fn trigger_reply(
    state: &ApiState,
    dag_name: String,
    headers: &HeaderMap,
    conf: Option<Value>,
    route: &'static str,
) -> Result<Response, AutumnError> {
    let outcome = trigger_inner(state, &dag_name, conf).await;
    let row = Audit {
        operation: OP_DAG_TRIGGER,
        target_type: TARGET_DAG,
        target_id: Some(&dag_name),
        route,
    };
    let error = outcome.as_ref().err().map(ToString::to_string);
    audit(state, headers, &row, error).await;
    outcome
}

async fn trigger_inner(
    state: &ApiState,
    dag_name: &str,
    conf: Option<Value>,
) -> Result<Response, AutumnError> {
    let handle = state.handle()?;
    registered(&handle, dag_name)?;
    let write = TriggerDag {
        name: dag_name.to_owned(),
        conf,
    };
    let triggered = handle.forward(write).await.map_err(map_error)?;
    Ok((
        StatusCode::CREATED,
        Json(json!({
            "execution_id": triggered.exec.to_string(),
            "workflow_name": dag_name,
            "workflow_id": triggered.workflow_id,
            "state": triggered.state,
        })),
    )
        .into_response())
}

/// The DAG start of the SQLite MCP mount (`start_{dag}`).
#[cfg(feature = "mcp")]
///
/// The body is the DAG `conf`. A `null` body sets none, as on Postgres.
pub async fn start_tool(
    files: super::StartFiles,
    flags: &crate::api::HarvestApiState,
    dag_name: &str,
    headers: HeaderMap,
    body: Value,
) -> Response {
    // In slot mode the run goes to the home slot of the DAG.
    let handle = match files.dag(dag_name).await {
        Ok(handle) => handle,
        Err(error) => return error.into_response(),
    };
    let state = super::mcp::api_state(handle, flags);
    let conf = if body.is_null() { None } else { Some(body) };
    trigger_reply(
        &state,
        dag_name.to_owned(),
        &headers,
        conf,
        "MCP tool: start_{dag}",
    )
    .await
    .into_response()
}

// ── Forwarded writes ─────────────────────────────────────────────────────────

/// The operator override patch of a DAG schedule, on the wire.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct WirePatch {
    schedule: Tri<Schedule>,
    catchup: Tri<bool>,
    max_active_runs: Tri<u32>,
    jitter: Tri<std::time::Duration>,
    overlap_policy: Tri<OverlapPolicy>,
    buffer_all_max: Tri<u32>,
}

impl WirePatch {
    /// The wire form of `patch`.
    fn of(patch: ScheduleOverridePatch) -> Self {
        Self {
            schedule: Tri::of(patch.schedule),
            catchup: Tri::of(patch.catchup),
            max_active_runs: Tri::of(patch.max_active_runs),
            jitter: Tri::of(patch.jitter),
            overlap_policy: Tri::of(patch.overlap_policy),
            buffer_all_max: Tri::of(patch.buffer_all_max),
        }
    }

    /// The patch of this wire form.
    fn into_patch(self) -> ScheduleOverridePatch {
        ScheduleOverridePatch {
            schedule: self.schedule.into_field(),
            catchup: self.catchup.into_field(),
            max_active_runs: self.max_active_runs.into_field(),
            jitter: self.jitter.into_field(),
            overlap_policy: self.overlap_policy.into_field(),
            buffer_all_max: self.buffer_all_max.into_field(),
        }
    }
}

/// The set or the clear of the operator override of a DAG schedule.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct DagOverride {
    pub name: String,
    pub clear: bool,
    pub patch: WirePatch,
    pub actor: String,
    pub reason: Option<String>,
}

impl Forward for DagOverride {
    type Output = ();

    async fn apply(self, file: &HarvestSqlite) -> Result<Self::Output, HarvestSqliteError> {
        let Self {
            name,
            clear,
            patch,
            actor,
            reason,
        } = self;
        let patch = patch.into_patch();
        on_driver(file, move |runtime| {
            if clear {
                runtime.clear_dag_override(&name).map(drop)
            } else {
                runtime
                    .set_dag_override(&name, &patch, &actor, reason.as_deref())
                    .map(drop)
            }
        })
        .await
    }
}

/// The pause or the resume of a DAG schedule.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SetDagPaused {
    pub name: String,
    pub paused: bool,
}

impl Forward for SetDagPaused {
    type Output = ();

    async fn apply(self, file: &HarvestSqlite) -> Result<Self::Output, HarvestSqliteError> {
        let Self { name, paused } = self;
        on_driver(file, move |runtime| runtime.set_dag_paused(&name, paused)).await
    }
}

/// One run of a DAG now, with its `conf`.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct TriggerDag {
    pub name: String,
    pub conf: Option<Value>,
}

/// The run that a DAG trigger started, as its commit left it. A later read
/// can see the run in a later state.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Triggered {
    pub exec: ExecutionId,
    pub workflow_id: String,
    pub state: String,
}

impl Forward for TriggerDag {
    type Output = Triggered;

    const CREATES_FILE: bool = true;
    const PAYLOAD: &'static [&'static str] = &["/write/conf"];

    fn output_exec(output: &Self::Output) -> Option<ExecutionId> {
        Some(output.exec)
    }

    async fn apply(self, file: &HarvestSqlite) -> Result<Self::Output, HarvestSqliteError> {
        let Self { name, conf } = self;
        on_driver(file, move |runtime| {
            let exec = runtime.trigger_dag(&name, conf)?;
            let description = runtime.describe(exec)?;
            let text = |field: &Stored<String>| field.value().cloned().unwrap_or_default();
            Ok(Triggered {
                exec,
                workflow_id: text(&description.summary.workflow_id),
                state: text(&description.summary.state),
            })
        })
        .await
    }
}

#[cfg(test)]
mod tests {
    // The `#[workflow]` and `#[activity]` macros need an `async fn`.
    #![allow(clippy::unused_async)]

    use super::*;
    use autumn_harvest::prelude::*;
    use autumn_harvest_sqlite::{MAX_HISTORY_PAGE, RunState, SqliteRuntime};

    #[activity]
    async fn hist_step(_ctx: &ActivityContext, n: i64) -> Result<i64, String> {
        Ok(n)
    }

    /// Runs `n` activities in turn, so its history spans many pages.
    #[workflow]
    async fn long_history(ctx: &WorkflowContext, n: i64) -> Result<i64, String> {
        let mut total = 0;
        for _ in 0..n {
            let step: i64 = ctx
                .execute_activity(&hist_step_info(), 1)
                .await
                .map_err(|error| error.to_string())?;
            total += step;
        }
        Ok(total)
    }

    #[tokio::test]
    async fn a_history_over_one_page_reads_each_event_once() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("h.db");
        let mut runtime = SqliteRuntime::open(&path).unwrap();
        runtime.register_activity(&hist_step_info());
        runtime.register_workflow(&long_history_info());
        let exec = runtime
            .start_workflow("long_history", serde_json::json!(600))
            .unwrap();
        let state = runtime.run_until_blocked(exec).await.unwrap();
        assert!(matches!(state, RunState::Completed(_)), "{state:?}");
        let reader = SqliteReader::open(&path).unwrap();

        let events = all_history(&reader, exec).unwrap();

        assert!(events.len() > MAX_HISTORY_PAGE as usize, "{}", events.len());
        let ids: Vec<i64> = events.iter().map(|paged| paged.event_id).collect();
        let expected: Vec<i64> = (0..).take(ids.len()).collect();
        assert_eq!(ids, expected, "each event once, in order");
    }
}
