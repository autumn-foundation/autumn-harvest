//! Schedule list handler and the schedule operator actions.

use super::common::url_encode;
use super::dead_letters::parse_shard_id_filter;
use super::schedules::DEFAULT_SCHEDULE_PAGE_SIZE;
use super::schedules::ScheduleBulkParams;
use super::schedules::ScheduleHealthFilter;
use super::schedules::ScheduleKindFilter;
use super::schedules::ScheduleListParams;
use super::schedules::SchedulePausedFilter;
use super::schedules::ScheduleUiFilterRaw;
use super::schedules::ScheduleUiFilters;
use super::schedules::load_recent_decisions;
use super::schedules::load_schedules_from_shards_ui;
use super::schedules::parse_schedule_health_filter;
use super::schedules::parse_schedule_kind_filter;
use super::schedules::parse_schedule_paused_filter;
use super::schedules::sort_schedule_rows;
use super::schedules_render::build_schedule_query_string;
use super::schedules_render::render_schedules_page;
use super::schedules_render::schedule_health_summary;
use super::schedules_render::schedule_kind_distribution;
use super::workflow_list::parse_limit_query_field;
use super::workflow_list::parse_page_query_field;
use super::workflow_list::parse_refresh_query_field;
use crate::api::HarvestApiRuntime;
use crate::api::HarvestApiState;
use crate::api::acquire_conn;
use crate::api::map_error;
use autumn_harvest::audit::OP_SCHEDULE_DELETE;
use autumn_harvest::audit::OP_SCHEDULE_PAUSE;
use autumn_harvest::audit::OP_SCHEDULE_RESUME;
use autumn_harvest::audit::OP_SCHEDULE_TRIGGER;
use autumn_harvest::audit::SOURCE_UI;
use autumn_harvest::audit::STATUS_FAILED;
use autumn_harvest::audit::STATUS_SUCCEEDED;
use autumn_harvest::audit::TARGET_SCHEDULE;
use autumn_harvest::audit::insert_audit;
use autumn_harvest::audit::insert_audit_batch;
use autumn_harvest::execution::StartWorkflowParams;
use autumn_harvest::models::HarvestSchedule;
use autumn_harvest::models::NewAuditRecord;
use autumn_harvest::schema::harvest_workflow_executions;
use autumn_harvest::start_or_load_workflow_execution_with_metrics_and_codecs;
use autumn_harvest::types::ExecutionId as HarvestExecutionId;
use autumn_harvest::types::ShardId;
use autumn_harvest::worker::DispatchDeadline;
use autumn_web::error::AutumnError;
use autumn_web::extract::Path;
use autumn_web::extract::Query;
use autumn_web::reexports::axum;
use axum::Extension;
use axum::Form;
use diesel::BoolExpressionMethods;
use diesel::ExpressionMethods;
use diesel::OptionalExtension;
use diesel::QueryDsl;
use diesel::SelectableHelper;
use diesel_async::RunQueryDsl;
use jiff::Timestamp;
use jiff_diesel::ToDiesel;
use maud::Markup;

pub(super) async fn list_schedules_ui(
    Extension(api_state): Extension<HarvestApiState>,
    Query(params): Query<ScheduleListParams>,
) -> Result<Markup, AutumnError> {
    let shard_results = load_schedules_from_shards_ui(&api_state).await;
    let markup = render_schedule_list(&params, shard_results, |ids| async move {
        load_recent_decisions(&api_state, &ids).await
    })
    .await;
    Ok(markup)
}

/// Filter, sort, page and render the schedule list from the rows of each
/// shard.
///
/// Each backend loads its own rows and its own recent decisions. The rules
/// of the page stay here, so the Postgres and the SQLite page agree.
/// `load_decisions` reads the recent decisions of the ids on the page.
// One linear page build: parse, filter, page, render. A split would only move the lines.
#[allow(clippy::too_many_lines)]
pub async fn render_schedule_list<F, Fut>(
    params: &ScheduleListParams,
    shard_results: Vec<(ShardId, Result<Vec<HarvestSchedule>, String>)>,
    load_decisions: F,
) -> Markup
where
    F: FnOnce(Vec<uuid::Uuid>) -> Fut,
    Fut: std::future::Future<
            Output = std::collections::HashMap<
                uuid::Uuid,
                Vec<autumn_harvest::models::ScheduleDecision>,
            >,
        >,
{
    // `page`/`limit` used to `?`-propagate a bare 400 on a non-numeric
    // value. That aborted the whole request before the filter form ever
    // rendered. It is the same mechanism #1540/#1560/#1588 already fixed
    // on the Workflows, Workers and DLQ pages. Degrade to a default and
    // report the bad value inline instead, matching those pages' own
    // `parse_page_query_field`/`parse_limit_query_field` use.
    let (limit, limit_raw, limit_error) =
        parse_limit_query_field(params.limit.as_deref(), DEFAULT_SCHEDULE_PAGE_SIZE);
    let (page, _page_raw, page_error) = parse_page_query_field(params.page.as_deref());
    let offset = page.saturating_mul(limit);

    // Same fix, `refresh` (issue #1604): reuses the DAG-detail page's own
    // `parse_refresh_query_field` (issue #1630).
    let (refresh, refresh_error) = parse_refresh_query_field(params.refresh.as_deref());

    // The page used to `?`-propagate each of these on a bad value. That
    // aborted the whole request with a bare 400 before the filter form
    // ever rendered. It discarded whichever of the five filters the
    // operator had already typed. Each bad field now degrades to "not
    // applied" instead, handing back the raw text plus an error to
    // redisplay inline. Same fix as `parse_worker_status_filter` (#1378)
    // and `parse_dead_letter_ui_filters` (#1420) use on the sibling list
    // pages.
    let (kind, kind_raw, kind_error) = parse_schedule_kind_filter(params.kind.as_deref());
    let (paused_filter, paused_raw, paused_error) =
        parse_schedule_paused_filter(params.paused.as_deref());
    let (health_filter, health_raw, health_error) =
        parse_schedule_health_filter(params.health.as_deref());
    let (shard_id, shard_id_raw, shard_id_error) =
        parse_shard_id_filter("shard_id", params.shard_id.as_deref());
    let target = params
        .target
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(str::to_string);

    let filters = ScheduleUiFilters {
        target,
        kind,
        paused: paused_filter,
        health: health_filter,
        shard_id,
    };
    let filter_raw = ScheduleUiFilterRaw {
        kind: kind_raw,
        kind_error,
        paused: paused_raw,
        paused_error,
        health: health_raw,
        health_error,
        shard_id: shard_id_raw,
        shard_id_error,
    };

    let is_multi_shard = shard_results.len() > 1;

    let shard_errors: Vec<(ShardId, String)> = shard_results
        .iter()
        .filter_map(|(sid, r)| r.as_ref().err().map(|e| (*sid, e.clone())))
        .collect();

    // Flatten + filter across all shards.
    let mut all_rows: Vec<(ShardId, HarvestSchedule)> = shard_results
        .into_iter()
        .flat_map(|(shard_id, result)| {
            result
                .into_iter()
                .flat_map(move |rows| rows.into_iter().map(move |r| (shard_id, r)))
        })
        .filter(|(sid, row)| filters.matches(*sid, row))
        .collect();

    sort_schedule_rows(&mut all_rows);

    let total_filtered = all_rows.len();
    // Computed over the whole filtered set, before pagination slices it.
    let unhealthy_summary = schedule_health_summary(&all_rows);
    let distribution = schedule_kind_distribution(&all_rows);
    let offset_usize = usize::try_from(offset).unwrap_or(usize::MAX);
    let limit_usize = usize::try_from(limit).unwrap_or(usize::MAX);
    let has_next = total_filtered > offset_usize.saturating_add(limit_usize);
    let page_rows: Vec<(ShardId, HarvestSchedule)> = all_rows
        .into_iter()
        .skip(offset_usize)
        .take(limit_usize)
        .collect();

    let schedule_ids: Vec<uuid::Uuid> = page_rows.iter().map(|(_, r)| r.id).collect();
    let decisions = load_decisions(schedule_ids).await;

    render_schedules_page(
        &page_rows,
        &shard_errors,
        is_multi_shard,
        &filters,
        &filter_raw,
        &decisions,
        page,
        limit,
        &limit_raw,
        has_next,
        total_filtered,
        &unhealthy_summary,
        &distribution,
        refresh,
        refresh_error.as_deref(),
        params.flash.as_deref(),
        limit_error.as_deref(),
        page_error.as_deref(),
    )
}

/// Parses a `ScheduleUiFilters` for the bulk-action POST forms
/// (`../schedules/bulk-pause`, `../schedules/bulk-resume`).
///
/// `kind`/`paused`/`health` keep the pre-existing "unrecognized value
/// omits that filter" leniency. This PR does not touch that behavior. It
/// matches the GET list page's "filter not applied" contract for a bad
/// value.
///
/// `shard_id` does not keep that leniency. Unlike the other three
/// fields, a broadened `shard_id` does not just show the operator a
/// bigger table. It *pauses or resumes schedules on every shard*, not
/// just the one they scoped the action to. Before this PR, `shard_id:
/// Option<i32>` was typed directly on `ScheduleBulkParams`. A non-numeric
/// value therefore failed axum's `Form<..>` extraction, and the whole
/// request 400ed before any schedule was touched. Retyping it
/// `Option<String>` fixes the GET-page 400 (see `parse_shard_id_filter`).
/// Silently dropping a parse failure to `None` here would mean "no shard
/// restriction". That would reopen the same gap one layer down. Here,
/// "not applied" would mean "every shard", not "not this shard". A
/// malformed `shard_id` in a bulk form is therefore rejected outright,
/// restoring the pre-PR behavior for this one field.
pub fn parse_schedule_bulk_filters(
    params: &ScheduleBulkParams,
) -> Result<ScheduleUiFilters, AutumnError> {
    let kind = params
        .kind
        .as_deref()
        .and_then(|s| ScheduleKindFilter::parse(s).ok())
        .unwrap_or(ScheduleKindFilter::All);
    let paused = params
        .paused
        .as_deref()
        .and_then(|s| SchedulePausedFilter::parse(s).ok())
        .unwrap_or(SchedulePausedFilter::All);
    let health = params
        .health
        .as_deref()
        .and_then(|s| ScheduleHealthFilter::parse(s).ok())
        .unwrap_or(ScheduleHealthFilter::All);
    let target = params
        .target
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(str::to_string);
    let shard_id = match params.shard_id.as_deref().map(str::trim) {
        None | Some("") => None,
        Some(raw) => Some(raw.parse::<i32>().map_err(|_| {
            AutumnError::bad_request_msg(format!(
                "invalid shard_id '{raw}'; expected a whole number"
            ))
        })?),
    };
    Ok(ScheduleUiFilters {
        target,
        kind,
        paused,
        health,
        shard_id,
    })
}

/// Find a schedule by id across all shards. Returns the row, the shard it lives
/// on, and a conn to that shard on success.
#[allow(clippy::result_large_err)]
async fn find_schedule_row(
    api_state: &HarvestApiState,
    id_str: &str,
) -> Result<
    Option<(
        HarvestSchedule,
        autumn_harvest::types::ShardId,
        crate::api::PoolConn,
    )>,
    axum::response::Response,
> {
    use autumn_harvest::schema::harvest_schedules::dsl;
    use axum::response::IntoResponse as _;

    let Ok(id) = id_str.parse::<uuid::Uuid>() else {
        return Err(
            AutumnError::bad_request_msg(format!("invalid schedule id '{id_str}'")).into_response(),
        );
    };
    let pool = api_state
        .storage_pool()
        .map_err(|e| map_error(e).into_response())?;

    for (shard, shard_pool) in pool.iter_shards() {
        let Ok(mut conn) = acquire_conn(shard_pool).await else {
            continue;
        };
        let row: Option<HarvestSchedule> = dsl::harvest_schedules
            .find(id)
            .select(HarvestSchedule::as_select())
            .first(&mut conn)
            .await
            .optional()
            .unwrap_or(None);
        if let Some(row) = row {
            return Ok(Some((row, shard, conn)));
        }
    }
    Ok(None)
}

fn schedule_name(row: &HarvestSchedule) -> String {
    row.workflow_name
        .as_deref()
        .or(row.dag_name.as_deref())
        .unwrap_or("")
        .to_string()
}

pub(super) async fn schedule_pause_ui(
    Extension(api_state): Extension<HarvestApiState>,
    Path(id_str): Path<String>,
) -> axum::response::Response {
    use autumn_harvest::schema::harvest_schedules::dsl;

    let found = match find_schedule_row(&api_state, &id_str).await {
        Ok(f) => f,
        Err(response) => return response,
    };

    let flash = if let Some((row, _shard, mut conn)) = found {
        let name = schedule_name(&row);
        let now = Timestamp::now();
        let _ = diesel::update(
            dsl::harvest_schedules
                .find(row.id)
                .filter(dsl::is_paused.ne(true)),
        )
        .set((
            dsl::is_paused.eq(true),
            dsl::paused_at.eq(Some(now).to_diesel()),
            dsl::paused_by.eq(Some("ui")),
            dsl::updated_at.eq(now.to_diesel()),
        ))
        .execute(&mut conn)
        .await;
        let ar = NewAuditRecord {
            actor: "ui",
            operation: OP_SCHEDULE_PAUSE,
            target_type: TARGET_SCHEDULE,
            target_id: Some(id_str.as_str()),
            route_or_command: "POST /ui/schedules/pause",
            request_id: None,
            idempotency_key: None,
            status: STATUS_SUCCEEDED,
            error_summary: None,
            shard_id: None,
            source: SOURCE_UI,
        };
        let _ = insert_audit(&mut conn, &ar).await;
        format!("Paused {name}")
    } else {
        format!("Paused schedule {}", &id_str[..8.min(id_str.len())])
    };
    schedule_redirect(&flash)
}

pub(super) async fn schedule_resume_ui(
    Extension(api_state): Extension<HarvestApiState>,
    Path(id_str): Path<String>,
) -> axum::response::Response {
    use autumn_harvest::schema::harvest_schedules::dsl;

    let found = match find_schedule_row(&api_state, &id_str).await {
        Ok(f) => f,
        Err(response) => return response,
    };

    let flash = if let Some((row, _shard, mut conn)) = found {
        let name = schedule_name(&row);
        let now = Timestamp::now();
        // Mirrors `set_schedule_paused(.., false, ..)`. The predicate matches an
        // auto-paused row (`is_paused = false`, `auto_paused_at` set). The
        // update clears the auto-pause state and resets the failure counter, so
        // the next tick does not immediately re-trigger auto-pause (#360).
        let _ = diesel::update(
            dsl::harvest_schedules.find(row.id).filter(
                dsl::is_paused
                    .ne(false)
                    .or(dsl::auto_paused_at.is_not_null()),
            ),
        )
        .set((
            dsl::is_paused.eq(false),
            dsl::paused_at.eq(None::<jiff_diesel::Timestamp>),
            dsl::paused_by.eq(None::<&str>),
            dsl::pause_reason.eq(None::<&str>),
            dsl::auto_paused_at.eq(None::<jiff_diesel::Timestamp>),
            dsl::consecutive_failure_count.eq(0),
            dsl::updated_at.eq(now.to_diesel()),
        ))
        .execute(&mut conn)
        .await;
        let ar = NewAuditRecord {
            actor: "ui",
            operation: OP_SCHEDULE_RESUME,
            target_type: TARGET_SCHEDULE,
            target_id: Some(id_str.as_str()),
            route_or_command: "POST /ui/schedules/resume",
            request_id: None,
            idempotency_key: None,
            status: STATUS_SUCCEEDED,
            error_summary: None,
            shard_id: None,
            source: SOURCE_UI,
        };
        let _ = insert_audit(&mut conn, &ar).await;
        format!("Resumed {name}")
    } else {
        format!("Resumed schedule {}", &id_str[..8.min(id_str.len())])
    };
    schedule_redirect(&flash)
}

pub(super) async fn schedule_delete_ui(
    Extension(api_state): Extension<HarvestApiState>,
    Path(id_str): Path<String>,
) -> axum::response::Response {
    use autumn_harvest::schema::harvest_schedules::dsl;

    let found = match find_schedule_row(&api_state, &id_str).await {
        Ok(f) => f,
        Err(response) => return response,
    };

    let flash = if let Some((row, _shard, mut conn)) = found {
        let name = schedule_name(&row);
        let n = diesel::delete(dsl::harvest_schedules.find(row.id))
            .execute(&mut conn)
            .await
            .unwrap_or(0);
        if n > 0 {
            let ar = NewAuditRecord {
                actor: "ui",
                operation: OP_SCHEDULE_DELETE,
                target_type: TARGET_SCHEDULE,
                target_id: Some(id_str.as_str()),
                route_or_command: "POST /ui/schedules/delete",
                request_id: None,
                idempotency_key: None,
                status: STATUS_SUCCEEDED,
                error_summary: None,
                shard_id: None,
                source: SOURCE_UI,
            };
            let _ = insert_audit(&mut conn, &ar).await;
            format!("Deleted {name}")
        } else {
            format!(
                "Schedule {} was already deleted",
                &id_str[..8.min(id_str.len())]
            )
        }
    } else {
        format!("Schedule {} not found", &id_str[..8.min(id_str.len())])
    };
    schedule_redirect(&flash)
}

/// Inner logic for `schedule_trigger_now_ui` after the connection is acquired.
/// Handles the Skip overlap check, start call, audit write, and metric emit,
/// then returns the redirect response so the outer handler stays compact.
#[allow(clippy::too_many_arguments, clippy::too_many_lines)]
async fn execute_schedule_trigger_ui(
    conn: &mut crate::api::PoolConn,
    pool: &crate::HarvestDbPool,
    runtime: &HarvestApiRuntime,
    gate_cache: &autumn_harvest::admission_gate::AdmissionGateCache,
    row: &HarvestSchedule,
    id_str: &str,
    name: &str,
    workflow_name: &str,
    input: serde_json::Value,
    queue: &str,
) -> axum::response::Response {
    // Pre-generate workflow_id and triggered_at so the gate check uses the
    // real execution shard (from the router), not the schedule row's shard.
    // The values are reused below.
    let triggered_at = jiff::Timestamp::now();
    let workflow_id = format!(
        "manual-{}-{}-{}",
        row.id,
        triggered_at.as_millisecond(),
        uuid::Uuid::new_v4().simple()
    );
    let exec_shard = runtime
        .router()
        .pick_for_new_workflow(workflow_name, &workflow_id);

    // issue #377: check admission gates before firing this manual schedule trigger.
    {
        let dag_name_for_owner = row.dag_name.as_deref().unwrap_or(workflow_name);
        let wf_owner = runtime
            .registry()
            .workflows
            .get(workflow_name)
            .and_then(|i| i.owner)
            .or_else(|| {
                runtime
                    .dags()
                    .get(dag_name_for_owner)
                    .and_then(|d| d.owner.as_deref())
            });
        if let Some((gate_id, gate_reason, scope_kind)) =
            gate_cache.check(workflow_name, queue, exec_shard.as_i32(), wf_owner)
        {
            let reason_label = autumn_harvest::admission_gate::reason_label(&gate_reason);
            runtime
                .registry()
                .telemetry()
                .metrics
                .record_admission_blocked(scope_kind, reason_label);
            let ar = build_trigger_audit("ui", id_str, STATUS_FAILED, Some("admission_blocked"));
            let _ = insert_audit(conn, &ar).await;
            return schedule_redirect(&format!("Trigger blocked by gate {gate_id}: {gate_reason}"));
        }
    }

    // Count active (RUNNING or PAUSED) executions across ALL shards. A PAUSED run
    // still occupies an active slot for overlap/Skip enforcement (issue #383),
    // matching the scheduler and backfill counters. The async block returns None
    // if any shard is unreachable — used for fail-closed Skip enforcement.
    // The `schedule_id` disjunct (issue #1160) also counts a cross-type
    // continue-as-new successor of this schedule, matching
    // `scheduler::schedule_running_basis`. Otherwise a manual trigger could
    // double-dispatch a schedule whose active run changed type mid-chain.
    let running_count: Option<i64> = async {
        let mut total: i64 = 0;
        for (_, shard_pool) in pool.iter_shards() {
            let mut c = acquire_conn(shard_pool).await.ok()?;
            let n: i64 = harvest_workflow_executions::table
                .filter(
                    harvest_workflow_executions::workflow_name
                        .eq(workflow_name)
                        .or(harvest_workflow_executions::schedule_id.eq(Some(row.id))),
                )
                .filter(harvest_workflow_executions::state.eq_any(["RUNNING", "PAUSED"]))
                .count()
                .get_result(&mut c)
                .await
                .ok()?;
            total += n;
        }
        Some(total)
    }
    .await;
    if autumn_harvest::OverlapPolicy::from_db(&row.overlap_policy)
        == autumn_harvest::OverlapPolicy::Skip
    {
        match running_count {
            None => {
                let ar = build_trigger_audit("ui", id_str, STATUS_FAILED, Some("count_failed"));
                let _ = insert_audit(conn, &ar).await;
                runtime
                    .registry()
                    .telemetry()
                    .metrics
                    .record_schedule_manual_trigger(
                        name,
                        ::autumn_harvest::telemetry::MANUAL_TRIGGER_START_FAILED,
                    );
                return schedule_redirect(&format!(
                    "Failed to trigger {name}: could not count active runs"
                ));
            }
            Some(n) if n >= i64::from(row.max_active_runs) => {
                let ar =
                    build_trigger_audit("ui", id_str, STATUS_SUCCEEDED, Some("skipped_overlap"));
                let _ = insert_audit(conn, &ar).await;
                runtime
                    .registry()
                    .telemetry()
                    .metrics
                    .record_schedule_manual_trigger(
                        name,
                        ::autumn_harvest::telemetry::MANUAL_TRIGGER_SKIPPED_OVERLAP,
                    );
                return schedule_redirect(&format!(
                    "Skipped {name}: max_active_runs already reached"
                ));
            }
            Some(_) => {}
        }
    }
    // triggered_at and workflow_id were pre-generated above for the gate check.
    let exec_id = HarvestExecutionId::new();
    let (owner, runbook_url, severity) = {
        let wf_meta = runtime
            .registry()
            .workflows
            .get(workflow_name)
            .map(|info| (info.owner, info.runbook_url, info.severity));
        let dag_meta = runtime.dags().get(workflow_name).map(|dag| {
            (
                dag.owner.as_deref(),
                dag.runbook_url.as_deref(),
                dag.severity.as_deref(),
            )
        });
        match (wf_meta, dag_meta) {
            (Some((o, r, s)), Some((dag_owner, dag_runbook, dag_severity))) => {
                (o.or(dag_owner), r.or(dag_runbook), s.or(dag_severity))
            }
            (Some((o, r, s)), None) => (o, r, s),
            (None, Some((dag_owner, dag_runbook, dag_severity))) => {
                (dag_owner, dag_runbook, dag_severity)
            }
            (None, None) => (None, None, None),
        }
    };
    // `workflow_name` is a registered workflow's own name. For a DAG-backed
    // schedule (per `resolve_trigger_params` above) it is the `dag_name`.
    // `DagInfo::as_workflow_info()` registers a DAG's shadow `WorkflowInfo`
    // under that key in `registry.workflows`. So this ONE lookup resolves
    // both a workflow's AND a DAG's declared `sla`/`execution_timeout`.
    let (raw_sla, wf_default_retry_policy, raw_execution_timeout) = runtime
        .registry()
        .workflows
        .get(workflow_name)
        .map_or((None, None, None), |info| {
            (info.sla, info.retry_policy.clone(), info.execution_timeout)
        });
    // Issue #2387: an operator override wins over the declared value.
    let (raw_execution_timeout, raw_sla) =
        runtime
            .registry()
            .apply_run_defaults(workflow_name, raw_execution_timeout, raw_sla);
    let sla = crate::api::clamp_info_default_sla(raw_sla, raw_execution_timeout);
    // Issue #1412: thread the declared execution_timeout and the fleet-wide
    // ceiling via the same shared lookup the scheduler and DAG-backfill paths
    // use. `raw_sla`/`raw_execution_timeout` above still separately feed the
    // `sla` clamp -- `resolve_dispatch_deadline` returns an unclamped `sla`
    // too, so it is discarded here.
    let DispatchDeadline {
        execution_timeout,
        max_execution_timeout_ceiling,
        ..
    } = runtime.registry().resolve_dispatch_deadline(workflow_name);
    // Schedule-level retry_policy takes precedence over the workflow-type default,
    // mirroring the automated tick, backfill, and API trigger-now paths. A
    // schedule policy carries its source (issue #2409).
    let (ui_trigger_retry_policy, ui_trigger_retry_source) =
        autumn_harvest::workflow_retry::schedule_retry_policy(
            row.retry_policy.as_ref(),
            wf_default_retry_policy.as_ref(),
        );

    // Provenance ref for a manual UI schedule trigger is the schedule id (#740).
    let ui_schedule_id_str = row.id.to_string();
    // Issue #2406: a trigger-now of a workflow schedule begins a new chain. It
    // takes the chain cap of the type, the operator override and the fleet
    // chain ceiling, as a scheduler fire does. A DAG has no chain cap, as on
    // the scheduler DAG path.
    let is_dag = row.dag_name.is_some();
    let chain_execution_timeout = runtime
        .registry()
        .chain_execution_timeout(workflow_name)
        .filter(|_| !is_dag)
        .and_then(autumn_harvest::time::from_std_bounded);
    let max_workflow_chain_timeout_ceiling = runtime
        .registry()
        .max_workflow_chain_timeout
        .filter(|_| !is_dag)
        .and_then(autumn_harvest::time::from_std_bounded);
    // Issue #2969: a UI trigger-now takes the concurrency policy of the type,
    // as the API trigger-now does. An operator override of the limit wins
    // (issue #2407).
    let (concurrency_key, concurrency_limit, concurrency_on_conflict) =
        runtime.registry().start_concurrency(workflow_name, &input);
    let result = start_or_load_workflow_execution_with_metrics_and_codecs(
        conn,
        StartWorkflowParams {
            execution_timeout,
            max_execution_timeout_ceiling,
            chain_execution_timeout,
            max_workflow_chain_timeout_ceiling,
            concurrency_key,
            concurrency_limit,
            concurrency_on_conflict,
            owner,
            runbook_url,
            severity,
            sla,
            // Manual trigger-now fires are attributed to the schedule (schedule_id is
            // set), so they appear in GET /admin/schedules/{id}/runs. But
            // scheduled_for stays None, so resolve_carryover (issue #488) still
            // short-circuits for this run. NULL slot comparisons are false, so
            // carryover is never resolved for a manual fire.
            schedule_id: Some(row.id),
            workflow_retry_policy: ui_trigger_retry_policy,
            workflow_retry_source: ui_trigger_retry_source,
            max_workflow_attempts_ceiling: runtime.registry().max_workflow_attempts_ceiling,
            origin: Some(autumn_harvest::execution::ORIGIN_MANUAL_TRIGGER),
            // Manual UI schedule trigger (issue #740): provenance is `schedule`,
            // referencing the schedule id, attributed to the UI operator.
            start_source: autumn_harvest::StartSource::Schedule,
            start_source_ref: Some(ui_schedule_id_str.as_str()),
            started_by: Some("ui"),
            ..StartWorkflowParams::new(workflow_name, &workflow_id, exec_id, input, queue)
        },
        Some(runtime.registry().telemetry().metrics.as_ref()),
        None,
        runtime.registry().payload_codecs(),
    )
    .await;
    let (status, outcome) = if result.is_ok() {
        (
            STATUS_SUCCEEDED,
            ::autumn_harvest::telemetry::MANUAL_TRIGGER_FIRED,
        )
    } else {
        (STATUS_FAILED, "start_failed")
    };
    let ar = build_trigger_audit(
        "ui",
        id_str,
        status,
        result.is_err().then_some("start_failed"),
    );
    let _ = insert_audit(conn, &ar).await;
    runtime
        .registry()
        .telemetry()
        .metrics
        .record_schedule_manual_trigger(name, outcome);
    schedule_redirect(&match result {
        Ok(_) => format!("Triggered run of {name}"),
        Err(e) => format!("Failed to trigger {name}: {e}"),
    })
}

/// Build a `NewAuditRecord` for UI schedule trigger operations.
const fn build_trigger_audit<'a>(
    actor: &'a str,
    target_id: &'a str,
    status: &'a str,
    error_summary: Option<&'a str>,
) -> NewAuditRecord<'a> {
    NewAuditRecord {
        actor,
        operation: OP_SCHEDULE_TRIGGER,
        target_type: TARGET_SCHEDULE,
        target_id: Some(target_id),
        route_or_command: "POST /ui/schedules/trigger-now",
        request_id: None,
        idempotency_key: None,
        status,
        error_summary,
        shard_id: None,
        source: SOURCE_UI,
    }
}

/// Resolve `(workflow_name, input, queue)` for a manual trigger, consulting the
/// runtime registry for DAG-backed schedules so the correct default queue is used.
fn resolve_trigger_params(
    row: &HarvestSchedule,
    runtime: &HarvestApiRuntime,
) -> Result<(String, serde_json::Value, String), String> {
    match (row.workflow_name.as_deref(), row.dag_name.as_deref()) {
        (Some(wf), _) => {
            let q = row.queue_name.as_deref().unwrap_or("default").to_string();
            // The engine reads the stored input strictly (issue #2043).
            let input = match row.workflow_input.as_ref() {
                Some(stored) => runtime
                    .registry()
                    .payload_codecs()
                    .decode_column(stored)
                    .map_err(|_| "stored schedule input could not be decoded".to_string())?,
                None => serde_json::Value::Null,
            };
            Ok((wf.to_string(), input, q))
        }
        (None, Some(dag)) => {
            let q = runtime
                .dags()
                .get(dag)
                .and_then(|d| d.default_queue.as_deref())
                .or(row.queue_name.as_deref())
                .unwrap_or("default")
                .to_string();
            Ok((dag.to_string(), serde_json::Value::Null, q))
        }
        (None, None) => Err("schedule has no workflow or dag name".to_string()),
    }
}

pub(super) async fn schedule_trigger_now_ui(
    Extension(api_state): Extension<HarvestApiState>,
    Path(id_str): Path<String>,
) -> axum::response::Response {
    let found = match find_schedule_row(&api_state, &id_str).await {
        Ok(f) => f,
        Err(response) => return response,
    };
    let Some((row, _found_shard, _)) = found else {
        return schedule_redirect(&format!(
            "Schedule {} not found",
            &id_str[..8.min(id_str.len())]
        ));
    };
    let name = schedule_name(&row);
    let runtime = match api_state.runtime() {
        Ok(r) => r,
        Err(e) => return schedule_redirect(&format!("Failed to trigger {name}: {e}")),
    };
    let (workflow_name, input, queue) = match resolve_trigger_params(&row, &runtime) {
        Ok(p) => p,
        Err(e) => return schedule_redirect(&format!("Failed to trigger {name}: {e}")),
    };
    let pool = match api_state.storage_pool() {
        Ok(p) => p,
        Err(e) => return schedule_redirect(&format!("Failed to trigger {name}: {e}")),
    };
    // Use default_pool() so ExecutionId::new() (ShardId::UNENCODED) and the
    // connection target agree — consistent with the API handler's routing.
    let mut conn = match acquire_conn(pool.default_pool()).await {
        Ok(c) => c,
        Err(e) => return schedule_redirect(&format!("Failed to trigger {name}: {e}")),
    };
    execute_schedule_trigger_ui(
        &mut conn,
        &pool,
        &runtime,
        &api_state.gate_cache(),
        &row,
        &id_str,
        &name,
        &workflow_name,
        input,
        &queue,
    )
    .await
}

pub(super) async fn schedule_bulk_pause_ui(
    Extension(api_state): Extension<HarvestApiState>,
    Form(params): Form<ScheduleBulkParams>,
) -> axum::response::Response {
    use autumn_harvest::schema::harvest_schedules::dsl;
    use axum::response::IntoResponse as _;

    let filters = match parse_schedule_bulk_filters(&params) {
        Ok(f) => f,
        Err(e) => return e.into_response(),
    };

    let pool = match api_state.storage_pool() {
        Ok(p) => p,
        Err(e) => return map_error(e).into_response(),
    };

    let now = Timestamp::now();
    let mut acted_on = 0usize;

    for (shard_id, shard_pool) in pool.iter_shards() {
        if filters.shard_id.is_some_and(|sid| shard_id.as_i32() != sid) {
            continue;
        }
        let Ok(mut conn) = acquire_conn(shard_pool).await else {
            continue;
        };
        // Select whole rows and reuse `ScheduleUiFilters::matches`, the *same*
        // predicate the list page applies (issue #951). A partial projection
        // cannot see the health filter. The button's count and confirmation
        // text come from the list's filtered total. A bulk action that matched
        // a wider set than the operator saw would pause schedules the dialog
        // never mentioned.
        let candidates: Vec<HarvestSchedule> = dsl::harvest_schedules
            .filter(dsl::is_paused.ne(true))
            .select(HarvestSchedule::as_select())
            .load(&mut conn)
            .await
            .unwrap_or_default();
        let matching_ids: Vec<uuid::Uuid> = candidates
            .into_iter()
            .filter(|row| filters.matches(shard_id, row))
            .map(|row| row.id)
            .collect();
        if matching_ids.is_empty() {
            continue;
        }
        let updated_ids: Vec<uuid::Uuid> = diesel::update(
            dsl::harvest_schedules
                .filter(dsl::id.eq_any(&matching_ids))
                .filter(dsl::is_paused.ne(true)),
        )
        .set((
            dsl::is_paused.eq(true),
            dsl::paused_at.eq(Some(now).to_diesel()),
            dsl::paused_by.eq(Some("ui-bulk")),
            dsl::updated_at.eq(now.to_diesel()),
        ))
        .returning(dsl::id)
        .get_results(&mut conn)
        .await
        .unwrap_or_default();
        acted_on += updated_ids.len();
        // One multi-row insert per shard, not one round trip per updated
        // schedule (issue #1399). Every record shares the same
        // actor/operation/route/status/shard, so only the target id varies.
        // `insert_audit_batch` preserves that shape exactly.
        let id_strs: Vec<String> = updated_ids.iter().map(ToString::to_string).collect();
        let records: Vec<NewAuditRecord<'_>> = id_strs
            .iter()
            .map(|id_str| NewAuditRecord {
                actor: "ui",
                operation: OP_SCHEDULE_PAUSE,
                target_type: TARGET_SCHEDULE,
                target_id: Some(id_str.as_str()),
                route_or_command: "POST /ui/schedules/bulk-pause",
                request_id: None,
                idempotency_key: None,
                status: STATUS_SUCCEEDED,
                error_summary: None,
                shard_id: Some(shard_id.as_i32()),
                source: SOURCE_UI,
            })
            .collect();
        let _ = insert_audit_batch(&mut conn, &records).await;
    }

    schedule_bulk_redirect_to(
        params.return_to.as_deref(),
        &format!("Paused {acted_on} schedule(s)"),
    )
}

pub(super) async fn schedule_bulk_resume_ui(
    Extension(api_state): Extension<HarvestApiState>,
    Form(params): Form<ScheduleBulkParams>,
) -> axum::response::Response {
    use autumn_harvest::schema::harvest_schedules::dsl;
    use axum::response::IntoResponse as _;

    let filters = match parse_schedule_bulk_filters(&params) {
        Ok(f) => f,
        Err(e) => return e.into_response(),
    };

    let pool = match api_state.storage_pool() {
        Ok(p) => p,
        Err(e) => return map_error(e).into_response(),
    };

    let now = Timestamp::now();
    let mut acted_on = 0usize;

    for (shard_id, shard_pool) in pool.iter_shards() {
        if filters.shard_id.is_some_and(|sid| shard_id.as_i32() != sid) {
            continue;
        }
        let Ok(mut conn) = acquire_conn(shard_pool).await else {
            continue;
        };
        // Whole rows + the list's own matcher, so the health filter applies and
        // the acted-on set is exactly the set the confirmation counted (#951).
        // `is_paused = true OR auto_paused_at IS NOT NULL`, matching the API's
        // resume predicate — an auto-paused schedule has `is_paused = false`
        // and would otherwise be unreachable from a bulk resume (#360).
        let candidates: Vec<HarvestSchedule> = dsl::harvest_schedules
            .filter(
                dsl::is_paused
                    .eq(true)
                    .or(dsl::auto_paused_at.is_not_null()),
            )
            .select(HarvestSchedule::as_select())
            .load(&mut conn)
            .await
            .unwrap_or_default();
        let matching_ids: Vec<uuid::Uuid> = candidates
            .into_iter()
            .filter(|row| filters.matches(shard_id, row))
            .map(|row| row.id)
            .collect();
        if matching_ids.is_empty() {
            continue;
        }
        let updated_ids: Vec<uuid::Uuid> = diesel::update(
            dsl::harvest_schedules
                .filter(dsl::id.eq_any(&matching_ids))
                .filter(
                    dsl::is_paused
                        .eq(true)
                        .or(dsl::auto_paused_at.is_not_null()),
                ),
        )
        .set((
            dsl::is_paused.eq(false),
            dsl::paused_at.eq(None::<jiff_diesel::Timestamp>),
            dsl::paused_by.eq(None::<&str>),
            dsl::pause_reason.eq(None::<&str>),
            dsl::auto_paused_at.eq(None::<jiff_diesel::Timestamp>),
            dsl::consecutive_failure_count.eq(0),
            dsl::updated_at.eq(now.to_diesel()),
        ))
        .returning(dsl::id)
        .get_results(&mut conn)
        .await
        .unwrap_or_default();
        acted_on += updated_ids.len();
        // Same batching rationale as `schedule_bulk_pause_ui` above (issue
        // #1399): one multi-row insert per shard, not one per resumed row.
        let id_strs: Vec<String> = updated_ids.iter().map(ToString::to_string).collect();
        let records: Vec<NewAuditRecord<'_>> = id_strs
            .iter()
            .map(|id_str| NewAuditRecord {
                actor: "ui",
                operation: OP_SCHEDULE_RESUME,
                target_type: TARGET_SCHEDULE,
                target_id: Some(id_str.as_str()),
                route_or_command: "POST /ui/schedules/bulk-resume",
                request_id: None,
                idempotency_key: None,
                status: STATUS_SUCCEEDED,
                error_summary: None,
                shard_id: Some(shard_id.as_i32()),
                source: SOURCE_UI,
            })
            .collect();
        let _ = insert_audit_batch(&mut conn, &records).await;
    }

    schedule_bulk_redirect_to(
        params.return_to.as_deref(),
        &format!("Resumed {acted_on} schedule(s)"),
    )
}

/// Redirect back to the schedules list with a flash message.
///
/// `depth` is how many path segments below the UI mount point the
/// *redirecting* route sits. The `Location` header resolves relative to the
/// request URL. `/schedules/bulk-pause` is one segment deep, so a bare
/// `schedules?flash=…` is right there; `/schedules/{id}/pause` is **two**, where
/// the same string resolves to `<mount>/schedules/{id}/schedules` and 404s.
pub fn schedule_redirect_from(depth: usize, flash: &str) -> axum::response::Response {
    use axum::response::IntoResponse as _;
    let up = "../".repeat(depth.saturating_sub(1));
    let location = format!("{up}schedules?flash={}", url_encode(flash));
    axum::response::Redirect::to(&location).into_response()
}

/// Redirect from a `/schedules/{id}/…` per-row action (two segments deep).
fn schedule_redirect(flash: &str) -> axum::response::Response {
    schedule_redirect_from(2, flash)
}

/// Redirect from a bulk-action POST (`/schedules/bulk-pause`,
/// `/schedules/bulk-resume`) back to the operator's filtered view instead
/// of always landing on a bare, unfiltered `schedules?flash=…`.
///
/// Before this fix, the bulk forms submitted only the parsed filters
/// (`render_schedule_hidden_filters`). An operator with an unresolved
/// invalid filter and its inline error lost both the moment they paused
/// or resumed anything. That is the same "action discards what you were
/// looking at" gap. #1420 already fixed it for the DLQ page's own bulk
/// actions (#1437).
///
/// `return_to` is the bulk form's own hidden field. It is built by
/// `schedule_return_to_path` from the same filters the list page just
/// rendered — raw text, invalid values included. It is validated against
/// the expected `../schedules[?...]` shape before use. That is the same
/// guard `is_dead_letter_ui_return_path` applies to the DLQ page's
/// `return_to`, so this operator-supplied field can never redirect
/// anywhere else.
///
/// The `../` matters. The `Location` header resolves relative to the URL
/// this handler was posted to (`.../schedules/bulk-pause`), not to the
/// list page. A bare `schedules?...` would merge onto that path's own
/// directory instead. It would land on `.../schedules/schedules?...` — a
/// 404 after a mutation that otherwise succeeded (#1437, verified
/// against `urllib.parse.urljoin`).
///
/// `is_schedule_ui_return_path` also rejects a control character. A raw
/// `\n` could reach it from a hand-crafted or malformed POST. The
/// `Redirect`'s own `into_response` builds the `Location` header with
/// `HeaderValue::try_from`, which rejects those bytes and falls back to
/// a bare `500` (#1437). That is not a panic in this axum version,
/// verified by reading `axum-0.8.9`'s own `Redirect::
/// into_response`. It is still the wrong response after a mutation that
/// already succeeded.
pub fn schedule_bulk_redirect_to(return_to: Option<&str>, flash: &str) -> axum::response::Response {
    use axum::response::IntoResponse as _;
    let base = return_to
        .map(str::trim)
        .filter(|value| is_schedule_ui_return_path(value))
        .map_or_else(|| "../schedules".to_string(), str::to_string);
    let separator = if base.contains('?') { '&' } else { '?' };
    let location = format!("{base}{separator}flash={}", url_encode(flash));
    axum::response::Redirect::to(&location).into_response()
}

fn is_schedule_ui_return_path(value: &str) -> bool {
    if value.bytes().any(|b| b.is_ascii_control()) {
        return false;
    }
    match value.strip_prefix("../schedules") {
        Some("") => true,
        Some(rest) => rest.starts_with('?'),
        None => false,
    }
}

/// Built for the bulk-action forms' `return_to` hidden field, so its base
/// carries the `../` those forms need — see `schedule_bulk_redirect_to`.
pub(super) fn schedule_return_to_path(
    filters: &ScheduleUiFilters,
    filter_raw: &ScheduleUiFilterRaw,
    limit: i64,
    limit_raw: &str,
    refresh: Option<u64>,
) -> String {
    let query = build_schedule_query_string(limit, limit_raw, filters, filter_raw, refresh);
    if query.is_empty() {
        "../schedules".to_string()
    } else {
        format!("../schedules?{}", &query[1..])
    }
}
