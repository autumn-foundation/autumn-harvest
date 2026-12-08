//! DAG list, run graph, trigger and patch routes.

use super::audit_list::audit_context;
use super::db_access::{acquire_conn, db_conn_for_dag, db_conn_for_execution, load_execution};
use super::decode::decode_graph_history;
use super::errors::map_error;
use super::list_query::fanout_list_json;
use super::parsing::parse_execution_id;
use super::reserved_names::{RefusalAudit, refuse_reserved_workflow_type};
use super::shard_loads::load_schedules_from_shards;
use super::state::HarvestApiState;
use super::workflow_bodies::{
    DagPatchRequest, DagSummary, DagTriggerRequest, ResetErrorResponse, StartWorkflowResponse,
};
use crate::shard_fanout::FanoutRows;
use autumn_harvest::audit::{
    self, OP_DAG_PATCH, OP_DAG_TRIGGER, STATUS_FAILED, STATUS_SUCCEEDED, TARGET_DAG,
};
use autumn_harvest::error::{HarvestError, HarvestResult, database_error};
use autumn_harvest::models::{HarvestSchedule, NewAuditRecord, WorkflowExecution};
use autumn_harvest::policy::Schedule;
use autumn_harvest::schedule_override::{self, ScheduleOverridePatch};
use autumn_harvest::scheduler::{RegisteredDag, ensure_dag_schedule, trigger_unified_dag};
use autumn_harvest::schema::harvest_workflow_executions;
use autumn_harvest::store;
use autumn_web::error::AutumnError;
use autumn_web::reexports::axum;
use axum::extract::Path;
use axum::{Extension, Json};
use diesel::{ExpressionMethods, QueryDsl, SelectableHelper};
use diesel_async::{AsyncPgConnection, RunQueryDsl};
use jiff_diesel::ToDiesel;
use serde_json::Value;
use std::collections::BTreeMap;

fn schedule_expr_for_summary(schedule: &Schedule) -> String {
    match schedule {
        Schedule::Cron(expr) => format!("cron:{expr}"),
        Schedule::CronInTimezone { expr, tz } => format!("cron_tz:{tz}:{expr}"),
        Schedule::Interval(interval) => format!("interval:{}", interval.as_secs()),
        Schedule::Manual => "manual".to_string(),
    }
}

pub(super) async fn list_dags(
    Extension(api_state): Extension<HarvestApiState>,
) -> Result<Json<Value>, AutumnError> {
    let runtime = api_state.runtime().map_err(map_error)?;
    // Degrade to a `200 partial` naming `unavailable_shards` when a shard is unreachable, rather
    // than `500`. The schedule-derived rows come only from the reachable shards; the in-memory
    // registered DAGs below are always present regardless of shard reachability.
    let FanoutRows {
        rows: schedules,
        status,
        unavailable_shards,
    } = load_schedules_from_shards(&api_state).await?;

    let mut dags = BTreeMap::new();
    for schedule in schedules {
        let Some(dag_name) = schedule.dag_name.clone() else {
            continue;
        };
        dags.insert(
            dag_name.clone(),
            DagSummary {
                name: dag_name.clone(),
                schedule_expr: schedule.schedule_expr.clone(),
                is_paused: schedule.is_paused,
                next_run_at: schedule.next_run_at,
                max_active_runs: schedule.max_active_runs,
                catchup: schedule.catchup,
                task_count: runtime
                    .dags
                    .get(&dag_name)
                    .map_or(0, RegisteredDag::task_count),
            },
        );
    }

    for (dag_name, dag) in runtime.dags.iter() {
        dags.entry(dag_name.clone()).or_insert_with(|| DagSummary {
            name: dag_name.clone(),
            schedule_expr: dag.schedule.as_ref().map(schedule_expr_for_summary),
            is_paused: false,
            next_run_at: None,
            max_active_runs: i32::try_from(dag.max_active_runs).unwrap_or(i32::MAX),
            catchup: dag.catchup,
            task_count: dag.task_count(),
        });
    }

    // Conditional-envelope rule: bare array on the happy path (byte-for-byte unchanged), degraded
    // `{ dags, status, unavailable_shards }` envelope when a shard was unreachable.
    let dags: Vec<DagSummary> = dags.into_values().collect();
    fanout_list_json("dags", dags, status, &unavailable_shards)
}

pub(super) async fn list_dag_runs(
    Extension(api_state): Extension<HarvestApiState>,
    Path(dag_name): Path<String>,
) -> Result<Json<Vec<WorkflowExecution>>, AutumnError> {
    let runtime = api_state.runtime().map_err(map_error)?;
    if !runtime.is_registered_dag(&dag_name) {
        return Err(AutumnError::not_found_msg(format!(
            "DAG '{dag_name}' is not registered"
        )));
    }

    let pool = api_state.storage_pool().map_err(map_error)?;
    let shard = runtime.router.pick_for_dag(&dag_name);
    let mut conn = acquire_conn(pool.pool_for(shard)).await?;
    let runs = harvest_workflow_executions::table
        .filter(harvest_workflow_executions::workflow_name.eq(&dag_name))
        .order(harvest_workflow_executions::created_at.desc())
        .select(WorkflowExecution::as_select())
        .load(&mut conn)
        .await
        .map_err(database_error)
        .map_err(map_error)?;
    Ok(Json(runs))
}

/// `GET /dags/{dag_name}/runs/{run_exec_id}` — DAG run graph view.
///
/// Read-only: reconstructs a unified DAG run's node topology annotated with
/// per-node status/timing/attempts/error, purely from the registered
/// [`DagDefinition`](autumn_harvest::dag::DagDefinition) plus the run's recorded
/// history. No new event variant, no migration, no writes to `harvest_dag_runs`.
///
/// * `404` — unknown `dag_name`, or a `run_exec_id` that is not a run of that DAG.
/// * `400` (JSON body) — a classic (non-unified) DAG has no `DagDefinition`
///   topology to annotate.
///
/// Cross-shard correct: reads from the owning shard via [`db_conn_for_execution`]
/// ([`ExecutionId::shard`](autumn_harvest::types::ExecutionId) routing), no cross-shard fan-out.
pub(super) async fn get_dag_run_graph(
    Extension(api_state): Extension<HarvestApiState>,
    Path((dag_name, run_exec_id)): Path<(String, String)>,
) -> axum::response::Response {
    use axum::response::IntoResponse as _;

    let runtime = match api_state.runtime() {
        Ok(rt) => rt,
        Err(e) => return map_error(e).into_response(),
    };

    // Resolve the DAG by name; reject classic (non-unified) DAGs.
    let Some(dag) = runtime.dags().get(&dag_name).cloned() else {
        return AutumnError::not_found_msg(format!("DAG '{dag_name}' is not registered"))
            .into_response();
    };
    if !dag.is_unified {
        return (
            axum::http::StatusCode::BAD_REQUEST,
            Json(ResetErrorResponse {
                message: format!(
                    "DAG '{dag_name}' is a classic (non-unified) DAG with no DagDefinition \
                     topology to annotate; the run graph view is only supported for unified DAGs."
                ),
            }),
        )
            .into_response();
    }

    let exec_id = match parse_execution_id(&run_exec_id) {
        Ok(eid) => eid,
        Err(e) => return e.into_response(),
    };

    let mut conn = match db_conn_for_execution(&api_state, exec_id).await {
        Ok(conn) => conn,
        Err(e) => return e.into_response(),
    };

    // Load the run and verify it belongs to this DAG (404 otherwise).
    let execution = match load_execution(&mut conn, exec_id).await {
        Ok(ex) => ex,
        Err(e) => return map_error(e).into_response(),
    };
    if execution.workflow_name != dag_name {
        return AutumnError::not_found_msg(format!(
            "execution {exec_id} is not a run of DAG '{dag_name}'"
        ))
        .into_response();
    }

    // Timestamped history for per-node started_at/finished_at.
    let ts_events = match store::load_history_with_timestamps(&mut conn, exec_id).await {
        Ok(evts) => evts,
        Err(e) => return map_error(e).into_response(),
    };

    // No further DB reads: release the pool slot before any payload-store fetch
    // below. Offload inflation is network I/O and must never hold a database
    // connection.
    drop(conn);

    let codecs = api_state.payload_codecs();
    let offloader = runtime.registry.payload_offloader();
    let ts_events =
        decode_graph_history(ts_events, exec_id, &codecs, offloader, "dag run graph").await;

    let nodes = crate::dag_graph::build_run_graph(&dag.definition, &ts_events, &execution.state);

    let response = crate::dag_graph::DagRunGraphResponse {
        run_exec_id: exec_id.to_string(),
        dag_name,
        state: execution.state,
        started_at: execution.started_at,
        finished_at: execution.completed_at,
        nodes,
    };

    (axum::http::StatusCode::OK, Json(response)).into_response()
}

/// `POST /dags/{dag_name}/trigger` — start a run of a registered DAG.
///
/// A DAG run is a run of the type `dag_name`. So a reserved type gets `403`
/// before any other check (issue #2972).
pub async fn trigger_dag_run(
    Extension(api_state): Extension<HarvestApiState>,
    Path(dag_name): Path<String>,
    headers: axum::http::HeaderMap,
    Json(request): Json<DagTriggerRequest>,
) -> axum::response::Response {
    use axum::response::IntoResponse as _;

    let route = "POST /dags/{dag_name}/trigger";
    let (actor, source, request_id) = audit_context(&headers, &api_state);
    let refusal = RefusalAudit {
        target_type: TARGET_DAG,
        request_id: request_id.as_deref(),
        ..RefusalAudit::workflow(&actor, OP_DAG_TRIGGER, Some(&dag_name), route, &source)
    };
    if let Some(response) = refuse_reserved_workflow_type(&api_state, &dag_name, &refusal).await {
        return response;
    }
    trigger_dag_run_inner(&api_state, dag_name, &headers, request, route)
        .await
        .into_response()
}

/// Shared implementation of the HTTP trigger route and the MCP `start_{dag}`
/// tool.
///
/// `trigger_dag_run` passes its own route string. `mcp_tools::start_dag_tool`
/// passes a distinct `route` label, so the audit trail records the true origin.
#[allow(clippy::too_many_lines)]
pub async fn trigger_dag_run_inner(
    api_state: &HarvestApiState,
    dag_name: String,
    headers: &axum::http::HeaderMap,
    request: DagTriggerRequest,
    route: &'static str,
) -> Result<(axum::http::StatusCode, Json<StartWorkflowResponse>), AutumnError> {
    let runtime = api_state.runtime().map_err(map_error)?;
    let pool = api_state.storage_pool().map_err(map_error)?;

    if !runtime.is_registered_dag(&dag_name) {
        return Err(AutumnError::not_found_msg(format!(
            "DAG '{dag_name}' is not registered"
        )));
    }
    let dag =
        runtime.dags.get(&dag_name).cloned().ok_or_else(|| {
            AutumnError::not_found_msg(format!("DAG '{dag_name}' is not registered"))
        })?;

    let shard = runtime.router.pick_for_dag(&dag_name);
    let default_queue = dag
        .default_queue
        .as_deref()
        .unwrap_or("default")
        .to_string();

    let (actor, source, request_id) = audit_context(headers, api_state);

    {
        let gate_hit = api_state.gate_cache().check(
            &dag_name,
            &default_queue,
            shard.as_i32(),
            dag.owner.as_deref(),
        );
        if let Some((gate_id, gate_reason, scope_kind)) = gate_hit {
            let reason_label = match gate_reason.char_indices().nth(64) {
                Some((idx, _)) => &gate_reason[..idx],
                None => &gate_reason,
            };
            runtime
                .registry
                .telemetry()
                .metrics
                .record_admission_blocked(scope_kind, reason_label);
            if let Ok(mut audit_conn) = acquire_conn(pool.pool_for(shard)).await {
                let err_str = format!("admission blocked by gate {gate_id}: {gate_reason}");
                let ar = NewAuditRecord {
                    actor: &actor,
                    operation: OP_DAG_TRIGGER,
                    target_type: TARGET_DAG,
                    target_id: Some(dag_name.as_str()),
                    route_or_command: route,
                    request_id: request_id.as_deref(),
                    idempotency_key: None,
                    status: STATUS_FAILED,
                    error_summary: Some(err_str.as_str()),
                    shard_id: Some(shard.as_i32()),
                    source: &source,
                };
                let _ = audit::insert_audit(&mut audit_conn, &ar).await;
            }
            return Err(AutumnError::service_unavailable_msg(format!(
                "admission blocked by gate {gate_id}: {gate_reason}"
            )));
        }
    }

    let mut schedule_conn = acquire_conn(pool.pool_for(shard)).await?;
    ensure_dag_schedule(&mut schedule_conn, &dag)
        .await
        .map_err(map_error)?;
    drop(schedule_conn);

    let trigger_result = trigger_unified_dag(
        pool.pool_for(shard).clone(),
        &dag_name,
        request.conf,
        shard,
        &default_queue,
        dag.owner.as_deref(),
        dag.runbook_url.as_deref(),
        dag.severity.as_deref(),
        &runtime.registry,
        // Manual DAG trigger is attributed to the schedule, mirroring trigger_schedule_now; carry
        // the operator actor.
        autumn_harvest::StartSource::Schedule,
        Some(actor.as_str()),
    )
    .await;

    let mut audit_conn = acquire_conn(pool.pool_for(shard)).await?;

    match trigger_result {
        Err(e) => {
            let err_str = e.to_string();
            let ar = NewAuditRecord {
                actor: &actor,
                operation: OP_DAG_TRIGGER,
                target_type: TARGET_DAG,
                target_id: Some(dag_name.as_str()),
                route_or_command: route,
                request_id: request_id.as_deref(),
                idempotency_key: None,
                status: STATUS_FAILED,
                error_summary: Some(err_str.as_str()),
                shard_id: Some(shard.as_i32()),
                source: &source,
            };
            let _ = audit::insert_audit(&mut audit_conn, &ar).await;
            Err(map_error(e))
        }
        Ok(started) => {
            let exec_id_str = started.exec_id.to_string();
            let ar = NewAuditRecord {
                actor: &actor,
                operation: OP_DAG_TRIGGER,
                target_type: TARGET_DAG,
                target_id: Some(dag_name.as_str()),
                route_or_command: route,
                request_id: request_id.as_deref(),
                idempotency_key: None,
                status: STATUS_SUCCEEDED,
                error_summary: None,
                shard_id: Some(shard.as_i32()),
                source: &source,
            };
            if let Err(audit_err) = audit::insert_audit(&mut audit_conn, &ar).await {
                tracing::error!(error = %audit_err, exec_id = %exec_id_str, "audit insert failed for dag.trigger");
                return Err(AutumnError::service_unavailable_msg(format!(
                    "audit insert failed: {audit_err}"
                )));
            }
            Ok((
                axum::http::StatusCode::CREATED,
                Json(StartWorkflowResponse {
                    execution_id: started.exec_id.to_string(),
                    workflow_name: started.workflow_name,
                    workflow_id: started.workflow_id,
                    state: started.state,
                    started_fresh: None,
                    deduplicated: None,
                    // Placement pinning applies to workflow starts only. DAG triggers route through
                    // `pick_for_dag`.
                    shard_id: None,
                }),
            ))
        }
    }
}

/// Insert one `dag.patch` audit row.
///
/// A failed request logs its audit error and keeps its own error. A
/// succeeded request returns the audit error, because an unaudited change
/// must not report success.
async fn audit_dag_patch(
    conn: &mut AsyncPgConnection,
    ctx: (&str, &str, Option<&str>),
    dag_name: &str,
    error_summary: Option<&str>,
) -> Result<(), AutumnError> {
    let (actor, source, request_id) = ctx;
    let ar = NewAuditRecord {
        actor,
        operation: OP_DAG_PATCH,
        target_type: TARGET_DAG,
        target_id: Some(dag_name),
        route_or_command: "PATCH /dags/{dag_name}",
        request_id,
        idempotency_key: None,
        status: if error_summary.is_some() {
            STATUS_FAILED
        } else {
            STATUS_SUCCEEDED
        },
        error_summary,
        shard_id: None,
        source,
    };
    match audit::insert_audit(conn, &ar).await {
        Ok(_) => Ok(()),
        Err(error) if error_summary.is_some() => {
            tracing::warn!(error = %error, dag_name, "audit insert failed for dag.patch");
            Ok(())
        }
        Err(error) => Err(map_error(error)),
    }
}

/// Apply the override part of a `PATCH /dags/{dag_name}`.
async fn apply_dag_override_request(
    conn: &mut AsyncPgConnection,
    dag: &RegisteredDag,
    request: &DagPatchRequest,
    patch: &ScheduleOverridePatch,
    actor: &str,
) -> HarvestResult<()> {
    if request.clear_override {
        schedule_override::clear_dag_override(conn, &dag.name).await?;
    } else {
        schedule_override::update_dag_override(conn, dag, patch, actor, request.reason.as_deref())
            .await?;
    }
    Ok(())
}

/// Map a rejected override to its response. A `Config` error is the
/// caller's bad value, so it is a 400.
fn dag_override_error(error: HarvestError) -> AutumnError {
    match error {
        HarvestError::Config(message) => {
            AutumnError::bad_request_msg(format!("invalid schedule override: {message}"))
        }
        other => map_error(other),
    }
}

pub(super) async fn patch_dag(
    Extension(api_state): Extension<HarvestApiState>,
    Path(dag_name): Path<String>,
    headers: axum::http::HeaderMap,
    request: Result<Json<DagPatchRequest>, axum::extract::rejection::JsonRejection>,
) -> Result<Json<HarvestSchedule>, AutumnError> {
    use autumn_harvest::schema::harvest_schedules::dsl;

    let runtime = api_state.runtime().map_err(map_error)?;
    let mut conn = db_conn_for_dag(&api_state, &dag_name).await?;
    let (actor, source, request_id) = audit_context(&headers, &api_state);
    let ctx = (actor.as_str(), source.as_str(), request_id.as_deref());

    // Unwrapped in the handler, so a bad body is this route's 400 with an
    // audit row, not axum's plain-text 422.
    let parsed = match request {
        Ok(Json(request)) => request
            .override_patch()
            .map(|patch| (request, patch))
            .map_err(|message| format!("invalid request body: {message}")),
        Err(rejection) => Err(format!("invalid request body: {}", rejection.body_text())),
    };
    let (request, patch) = match parsed {
        Ok(parsed) => parsed,
        Err(summary) => {
            audit_dag_patch(&mut conn, ctx, &dag_name, Some(&summary)).await?;
            return Err(AutumnError::bad_request_msg(summary));
        }
    };
    let overriding = request.clear_override || !patch.is_empty();
    if !overriding && request.paused.is_none() {
        let summary = "empty patch: set paused, an override field or clear_override";
        audit_dag_patch(&mut conn, ctx, &dag_name, Some(summary)).await?;
        return Err(AutumnError::bad_request_msg(summary));
    }

    let dag = runtime.dags.get(&dag_name);
    if overriding {
        // An override needs the code value to merge over and to validate.
        let Some(dag) = dag else {
            audit_dag_patch(&mut conn, ctx, &dag_name, Some("dag not registered")).await?;
            return Err(AutumnError::not_found_msg(format!(
                "dag '{dag_name}' is not registered"
            )));
        };
        if let Err(error) =
            apply_dag_override_request(&mut conn, dag, &request, &patch, &actor).await
        {
            let summary = error.to_string();
            audit_dag_patch(&mut conn, ctx, &dag_name, Some(&summary)).await?;
            return Err(dag_override_error(error));
        }
    }
    // `ensure_dag_schedule` converges the row to the effective value, so the
    // response already shows the override. The next tick does the same.
    // A stored override stays when this fails, and the next tick applies it.
    if let Some(dag) = dag
        && let Err(error) = ensure_dag_schedule(&mut conn, dag).await
    {
        let summary = error.to_string();
        audit_dag_patch(&mut conn, ctx, &dag_name, Some(&summary)).await?;
        return Err(map_error(error));
    }

    if let Some(paused) = request.paused {
        let update_result =
            diesel::update(dsl::harvest_schedules.filter(dsl::dag_name.eq(&dag_name)))
                .set((
                    dsl::is_paused.eq(paused),
                    dsl::updated_at.eq(jiff::Timestamp::now().to_diesel()),
                ))
                .execute(&mut conn)
                .await
                .map_err(database_error);
        match update_result {
            Err(error) => {
                let summary = error.to_string();
                audit_dag_patch(&mut conn, ctx, &dag_name, Some(&summary)).await?;
                return Err(map_error(error));
            }
            Ok(0) => {
                audit_dag_patch(&mut conn, ctx, &dag_name, Some("dag not found")).await?;
                return Err(AutumnError::not_found_msg(format!("dag '{dag_name}'")));
            }
            Ok(_) => {}
        }
    }

    let schedule = dsl::harvest_schedules
        .filter(dsl::dag_name.eq(&dag_name))
        .select(HarvestSchedule::as_select())
        .first(&mut conn)
        .await
        .map_err(database_error)
        .map_err(map_error)?;
    audit_dag_patch(&mut conn, ctx, &dag_name, None).await?;
    Ok(Json(schedule))
}
