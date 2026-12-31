//! The schedule create route, and the schedule entry projection.

use super::audit_list::audit_context;
use super::backfill::parse_schedule_expr_with_tz;
use super::db_access::acquire_conn;
use super::errors::map_error;
use super::reserved_names::{RefusalAudit, refuse_reserved_workflow_type};
use super::schedule_bodies::{
    BackfillSummary, CreateWorkflowScheduleRequest, ScheduleEntry, ScheduleKind,
    UpdateWorkflowScheduleRequest, requested_jitter,
};
use super::schedules::{
    effective_fire_time, reject_unknown_workflow_schedule_target,
    reject_workflow_schedule_for_registered_dag, schedule_create_audit_failed,
    schedule_remaining_runs, upsert_workflow_schedule_and_read_back,
};
use super::start_support::clamp_info_default_sla;
use super::state::HarvestApiState;
use autumn_harvest::audit::{
    self, OP_SCHEDULE_CREATE, OP_SCHEDULE_UPDATE, STATUS_FAILED, STATUS_SUCCEEDED, TARGET_SCHEDULE,
};
use autumn_harvest::calendar::get_calendar;
use autumn_harvest::models::{HarvestSchedule, NewAuditRecord};
use autumn_harvest::policy::{Schedule, SkipPolicy, WorkflowSchedule};
use autumn_harvest::schema::harvest_schedules;
use autumn_harvest::worker::HandlerRegistry;
use autumn_web::error::AutumnError;
use autumn_web::reexports::axum;
use axum::{Extension, Json};
use diesel::{QueryDsl, SelectableHelper};
use diesel_async::RunQueryDsl;

/// The route template of the schedule create route.
const SCHEDULE_CREATE_ROUTE: &str = "POST /admin/schedules/workflow";

/// `POST /admin/schedules/workflow` — create or replace a workflow schedule.
///
/// A schedule of a reserved workflow type gets `403` before any other check
/// (issue #2972). Each fire would start a run of that type, and only an
/// engine call starts one.
pub(super) async fn create_workflow_schedule(
    Extension(api_state): Extension<HarvestApiState>,
    headers: axum::http::HeaderMap,
    Json(request): Json<CreateWorkflowScheduleRequest>,
) -> axum::response::Response {
    use axum::response::IntoResponse as _;

    let (actor, source, request_id) = audit_context(&headers, &api_state);
    let refusal = RefusalAudit {
        target_type: TARGET_SCHEDULE,
        request_id: request_id.as_deref(),
        ..RefusalAudit::workflow(
            &actor,
            OP_SCHEDULE_CREATE,
            Some(&request.workflow_name),
            SCHEDULE_CREATE_ROUTE,
            &source,
        )
    };
    if let Some(response) =
        refuse_reserved_workflow_type(&api_state, &request.workflow_name, &refusal).await
    {
        return response;
    }
    create_unreserved_workflow_schedule(&api_state, &headers, request)
        .await
        .into_response()
}

/// `POST /admin/schedules/workflow` with a JSON body that is not parsed
/// yet. A Vantage form calls it, so the form and the route share one path.
#[cfg(feature = "stored-dags")]
pub async fn create_workflow_schedule_json(
    api_state: HarvestApiState,
    headers: axum::http::HeaderMap,
    body: serde_json::Value,
) -> axum::response::Response {
    use axum::response::IntoResponse as _;
    match serde_json::from_value::<CreateWorkflowScheduleRequest>(body) {
        Ok(request) => create_workflow_schedule(Extension(api_state), headers, Json(request)).await,
        Err(error) => {
            AutumnError::bad_request_msg(format!("invalid request body: {error}")).into_response()
        }
    }
}

/// The schedule create route after the reserved type check.
#[allow(clippy::too_many_lines)]
async fn create_unreserved_workflow_schedule(
    api_state: &HarvestApiState,
    headers: &axum::http::HeaderMap,
    request: CreateWorkflowScheduleRequest,
) -> Result<(axum::http::StatusCode, Json<ScheduleEntry>), AutumnError> {
    let runtime = api_state.runtime().map_err(map_error)?;
    let (actor, source, request_id) = audit_context(headers, api_state);
    let route = SCHEDULE_CREATE_ROUTE;

    reject_unknown_workflow_schedule_target(
        api_state,
        &runtime,
        &actor,
        &source,
        request_id.as_deref(),
        &request.workflow_name,
    )
    .await?;

    reject_workflow_schedule_for_registered_dag(
        api_state,
        &runtime,
        &actor,
        &source,
        request_id.as_deref(),
        &request.workflow_name,
    )
    .await?;

    let schedule = match parse_schedule_expr_with_tz(&request.schedule_expr, &request.timezone) {
        Ok(s) => s,
        Err(e) => {
            let err_summary = format!("invalid schedule_expr: {e}");
            schedule_create_audit_failed(
                api_state,
                &actor,
                &source,
                request_id.as_deref(),
                &request.workflow_name,
                &err_summary,
            )
            .await;
            return Err(AutumnError::bad_request_msg(err_summary));
        }
    };

    let pool = api_state.storage_pool().map_err(map_error)?;
    let mut conn = acquire_conn(pool.pool_for(runtime.router().default_shard())).await?;

    // Reject unknown overlap_policy strings with 400 before storing.
    // `from_db` is lenient for backward compat; user input is validated strictly.
    let overlap_policy =
        match autumn_harvest::OverlapPolicy::from_user_input(&request.overlap_policy) {
            Ok(p) => p,
            Err(v) => {
                let err_summary = format!(
                    "invalid overlap_policy '{v}'; valid values: {}",
                    autumn_harvest::OverlapPolicy::VALID_VALUES
                );
                schedule_create_audit_failed(
                    api_state,
                    &actor,
                    &source,
                    request_id.as_deref(),
                    &request.workflow_name,
                    &err_summary,
                )
                .await;
                return Err(AutumnError::bad_request_msg(err_summary));
            }
        };
    let skip_policy = match SkipPolicy::from_user_input(&request.skip_policy) {
        Ok(p) => p,
        Err(v) => {
            let err_summary = format!(
                "invalid skip_policy '{v}'; valid values: skip, run_next_business_day, run_prev_business_day"
            );
            schedule_create_audit_failed(
                api_state,
                &actor,
                &source,
                request_id.as_deref(),
                &request.workflow_name,
                &err_summary,
            )
            .await;
            return Err(AutumnError::bad_request_msg(err_summary));
        }
    };

    // Reject unknown catchup_policy modes with 400 before storing. `from_db` is lenient for
    // backward compat; user input is validated strictly. `None` (omitted) preserves the legacy
    // `catchup` bool and leaves the policy columns NULL.
    let catchup_policy = match request.catchup_policy.as_deref() {
        Some(mode) => {
            match autumn_harvest::CatchupPolicy::from_user_input(mode, request.catchup_window_secs)
            {
                Ok(p) => Some(p),
                Err(v) => {
                    let err_summary = format!(
                        "invalid catchup_policy '{v}'; valid values: skip_all, most_recent, window, unbounded"
                    );
                    schedule_create_audit_failed(
                        api_state,
                        &actor,
                        &source,
                        request_id.as_deref(),
                        &request.workflow_name,
                        &err_summary,
                    )
                    .await;
                    return Err(AutumnError::bad_request_msg(err_summary));
                }
            }
        }
        None => None,
    };

    // Validate calendar name exists before storing. Return 400 for NotFound so
    // clients distinguish invalid input from transient DB failures (503).
    if let Some(cal_name) = &request.calendar {
        match get_calendar(&mut conn, cal_name).await {
            Ok(_) => {}
            Err(autumn_harvest::HarvestError::NotFound(_)) => {
                let err_summary = format!(
                    "calendar '{cal_name}' not found; create it first with POST /calendars"
                );
                schedule_create_audit_failed(
                    api_state,
                    &actor,
                    &source,
                    request_id.as_deref(),
                    &request.workflow_name,
                    &err_summary,
                )
                .await;
                return Err(AutumnError::bad_request_msg(err_summary));
            }
            Err(e) => return Err(map_error(e)),
        }
    }

    let jitter = requested_jitter(request.jitter_secs, &schedule);
    let ws = WorkflowSchedule {
        workflow_name: request.workflow_name.clone(),
        dag_name: None,
        schedule,
        input: request.input.clone(),
        catchup: request.catchup,
        max_active_runs: request.max_active_runs,
        paused: request.paused,
        queue_name: request.queue_name.clone(),
        jitter,
        overlap_policy,
        buffer_all_max: request.buffer_all_max,
        execution_timeout: None,
        // Chain-scoped lifetime cap default not exposed via this schedule API surface yet; the
        // workflow-type default still applies.
        chain_execution_timeout: None,
        calendar: request.calendar.clone(),
        skip_policy,
        consecutive_failure_limit: request.consecutive_failure_limit,
        end_at: request.end_at,
        // Normalize 0 → None: callers passing max_runs=0 intend "no limit".
        max_runs: request.max_runs.filter(|&n| n > 0),
        catchup_policy,
        retry_policy: request.retry_policy.clone(),
        // Operator-created schedules keep single-shard placement; the per-writable-shard opt-in is
        // set programmatically by the built-in synthetic liveness canary registration, not via this
        // route.
        all_writable_shards: false,
    };
    // Surface the effective workflow execution_timeout/sla on the create response. `runtime` is
    // already validated non-`Err` above (`reject_unknown_workflow_schedule_target` requires it).
    let entry = match upsert_workflow_schedule_and_read_back(
        &mut conn,
        &ws,
        Some(runtime.registry.as_ref()),
    )
    .await
    {
        Ok(e) => e,
        Err(e) => {
            let err_str = e.to_string();
            let ar = NewAuditRecord {
                actor: &actor,
                operation: OP_SCHEDULE_CREATE,
                target_type: TARGET_SCHEDULE,
                target_id: Some(request.workflow_name.as_str()),
                route_or_command: route,
                request_id: request_id.as_deref(),
                idempotency_key: None,
                status: STATUS_FAILED,
                error_summary: Some(err_str.as_str()),
                shard_id: None,
                source: &source,
            };
            let _ = audit::insert_audit(&mut conn, &ar).await;
            return Err(e);
        }
    };

    let entry_id_str = entry.id.to_string();
    let ar = NewAuditRecord {
        actor: &actor,
        operation: OP_SCHEDULE_CREATE,
        target_type: TARGET_SCHEDULE,
        target_id: Some(entry_id_str.as_str()),
        route_or_command: route,
        request_id: request_id.as_deref(),
        idempotency_key: None,
        status: STATUS_SUCCEEDED,
        error_summary: None,
        shard_id: None,
        source: &source,
    };
    audit::insert_audit(&mut conn, &ar)
        .await
        .map_err(map_error)?;

    Ok((axum::http::StatusCode::CREATED, Json(entry)))
}

/// Best-effort failed-audit row for `PATCH /admin/schedules/{id}` rejections
/// (mirrors [`schedule_create_audit_failed`]).
pub(super) async fn schedule_update_audit_failed(
    api_state: &HarvestApiState,
    actor: &str,
    source: &str,
    request_id: Option<&str>,
    schedule_id: &str,
    error_summary: &str,
) {
    let Ok(pool) = api_state.storage_pool() else {
        return;
    };
    let Ok(mut conn) = acquire_conn(pool.default_pool()).await else {
        return;
    };
    let ar = NewAuditRecord {
        actor,
        operation: OP_SCHEDULE_UPDATE,
        target_type: TARGET_SCHEDULE,
        target_id: Some(schedule_id),
        route_or_command: "PATCH /admin/schedules/{id}",
        request_id,
        idempotency_key: None,
        status: STATUS_FAILED,
        error_summary: Some(error_summary),
        shard_id: None,
        source,
    };
    let _ = audit::insert_audit(&mut conn, &ar).await;
}

/// Rebuild a cron schedule in a different IANA timezone, preserving the cron
/// expression. Interval/manual schedules are returned unchanged (the
/// timezone is meaningless for them, mirroring the create path's semantics).
pub(super) fn reanchor_schedule_timezone(existing: &Schedule, tz: &str) -> Schedule {
    match existing {
        Schedule::Cron(expr) | Schedule::CronInTimezone { expr, .. } => {
            if tz == "UTC" {
                Schedule::Cron(expr.clone())
            } else {
                Schedule::CronInTimezone {
                    expr: expr.clone(),
                    tz: tz.to_string(),
                }
            }
        }
        other => other.clone(),
    }
}

/// Resolve the effective hard `execution_timeout`/soft `sla` of a run this schedule fires (whole
/// seconds).
///
/// The source is the registered `WorkflowInfo` for `name`. For `kind: Dag` this is the DAG's shadow
/// `WorkflowInfo`. The `unified-dag-execution` feature registers it under the DAG's name in
/// `registry.workflows`. `DagInfo::as_workflow_info` copies `#[dag(execution_timeout =...)]` and
/// `#[dag(sla =...)]` onto it. So one lookup covers both schedule kinds. A classic DAG has no
/// shadow entry and resolves to `(None, None)`.
///
/// `sla` is clamped down to `execution_timeout` by the same `clamp_info_default_sla` helper as the
/// start path. So the read-back value always matches what a real fire sets on
/// `deadline_at`/`sla_deadline_at`.
///
/// The fleet-wide `HandlerRegistry::max_workflow_execution_timeout` ceiling applies before the sla
/// clamp. This mirrors the `(Some(t), Some(ceiling)) => Some(t.min(ceiling))` rule of
/// `start_or_load_workflow_execution`. A ceiling narrower than the declared `execution_timeout`
/// shows in `execution_timeout_secs` and in the `sla_secs` clamp.
///
/// `(None, None)` when the registry is unavailable, as in a scheduler-only process, or when the
/// workflow/DAG declares neither. Never a panic, never a guessed value.
pub(super) fn resolve_schedule_deadline_secs(
    registry: Option<&HandlerRegistry>,
    name: &str,
) -> (Option<i64>, Option<i64>) {
    let Some((registry, info)) = registry.and_then(|r| r.workflows.get(name).map(|info| (r, info)))
    else {
        return (None, None);
    };
    let ceiling = registry.max_workflow_execution_timeout;
    // An operator override wins over the declared value.
    let (execution_timeout, sla) =
        registry.apply_run_defaults(name, info.execution_timeout, info.sla);
    let effective_execution_timeout = match (execution_timeout, ceiling) {
        (Some(t), Some(ceiling)) => Some(t.min(ceiling)),
        (other, _) => other,
    };
    let execution_timeout_secs =
        effective_execution_timeout.and_then(|d| i64::try_from(d.as_secs()).ok());
    let sla_secs = clamp_info_default_sla(sla, effective_execution_timeout).map(|d| d.as_secs());
    (execution_timeout_secs, sla_secs)
}

/// Build a [`ScheduleEntry`] from a raw `harvest_schedules` row.
pub(super) fn schedule_entry_from_row(
    s: HarvestSchedule,
    last_backfill: Option<BackfillSummary>,
    at_capacity: bool,
    effective_fire_at: Option<jiff::Timestamp>,
    registry: Option<&HandlerRegistry>,
) -> ScheduleEntry {
    // Overdue detection: computed from the schedule's own `next_run_at` + cadence, never an
    // externally-supplied interval. Rides the shared read fan-out, so it surfaces on both list and
    // get automatically. The exclusions mirror the scheduler tick's exact semantics. A schedule is
    // bounded out by raw end_at/max_runs/runs_started, not only by exhausted_at. The at-capacity
    // suppression applies only to the tick's deferring config (Skip + catchup). The caller-resolved
    // `effective_fire_at` carries the tick's calendar rebasing so a schedule deferred to a future
    // business day is not falsely flagged overdue.
    let overdue_schedule = s
        .schedule_expr
        .as_deref()
        .and_then(autumn_harvest::scheduler::parse_schedule_from_expr_pub);
    let overlap_policy = autumn_harvest::policy::OverlapPolicy::from_db(&s.overlap_policy);
    let catchup_enabled = autumn_harvest::policy::CatchupPolicy::from_db(
        s.catchup_policy.as_deref(),
        s.catchup_window_secs,
        s.catchup,
    )
    .is_catchup_enabled();
    let overdue_verdict =
        autumn_harvest::scheduler::schedule_overdue(&autumn_harvest::scheduler::OverdueInputs {
            schedule: overdue_schedule.as_ref(),
            next_run_at: s.next_run_at,
            now: jiff::Timestamp::now(),
            jitter: std::time::Duration::from_secs(u64::try_from(s.jitter_secs).unwrap_or(0)),
            tick_interval: autumn_harvest::scheduler::SCHEDULER_TICK_INTERVAL,
            is_paused: s.is_paused,
            auto_paused_at: s.auto_paused_at,
            exhausted_at: s.exhausted_at,
            end_at: s.end_at,
            max_runs: s.max_runs,
            runs_started: s.runs_started,
            overlap_policy,
            catchup: catchup_enabled,
            at_capacity,
            effective_fire_at,
        });
    let (kind, name) = if let Some(ref dag_name) = s.dag_name {
        (ScheduleKind::Dag, dag_name.clone())
    } else if let Some(ref wf_name) = s.workflow_name {
        (ScheduleKind::Workflow, wf_name.clone())
    } else {
        // Should not occur given the CHECK constraint, but handle gracefully.
        (ScheduleKind::Dag, String::new())
    };
    let buffered_count = autumn_harvest::scheduler::parse_buffered_runs_pub(&s.buffered_runs).len();
    let remaining_runs = schedule_remaining_runs(s.max_runs, s.runs_started);
    let (execution_timeout_secs, sla_secs) = resolve_schedule_deadline_secs(registry, &name);
    let effective_policy = autumn_harvest::policy::CatchupPolicy::from_db(
        s.catchup_policy.as_deref(),
        s.catchup_window_secs,
        s.catchup,
    );
    ScheduleEntry {
        effective_fire_time: effective_fire_time(s.id, s.next_run_at, s.jitter_secs),
        jitter_secs: s.jitter_secs,
        id: s.id,
        kind,
        name,
        schedule_expr: s.schedule_expr,
        timezone: s.timezone,
        is_paused: s.is_paused,
        paused_at: s.paused_at,
        paused_by: s.paused_by,
        pause_reason: s.pause_reason,
        next_run_at: s.next_run_at,
        last_run_at: s.last_run_at,
        max_active_runs: s.max_active_runs,
        catchup: s.catchup,
        last_backfill,
        workflow_input: s.workflow_input,
        overlap_policy: s.overlap_policy,
        buffered_count,
        buffer_all_max: s.buffer_all_max,
        calendar_name: s.calendar_name,
        skip_policy: s.skip_policy,
        consecutive_failure_limit: s.consecutive_failure_limit,
        consecutive_failure_count: s.consecutive_failure_count,
        auto_paused_at: s.auto_paused_at,
        end_at: s.end_at,
        max_runs: s.max_runs,
        runs_started: s.runs_started,
        remaining_runs,
        exhausted_at: s.exhausted_at,
        exhausted_reason: s.exhausted_reason,
        catchup_policy_effective: effective_policy.as_str().to_string(),
        catchup_window_secs: s.catchup_window_secs,
        catchup_dropped_last_recovery: s.last_catchup_dropped,
        last_catchup_at: s.last_catchup_at,
        retry_policy: s
            .retry_policy
            .as_ref()
            .and_then(|v| serde_json::from_value(v.clone()).ok()),
        overdue: overdue_verdict.overdue,
        overdue_by_secs: overdue_verdict.overdue_by_secs,
        execution_timeout_secs,
        sla_secs,
    }
}

/// Shard-resolved overdue inputs for one schedule row.
///
/// Both the tick's `at_capacity` and the calendar-adjusted `effective_fire_at`
/// resolve on the schedule's own shard connection. So the read agrees with the
/// gauge and the tick. `Default` (`at_capacity = false`, no
/// `effective_fire_at`) is the fallback for an unreachable shard. It keeps the
/// wedge signal and never falsely suppresses it.
#[derive(Clone, Copy, Default)]
pub(super) struct ScheduleOverdueAux {
    pub(super) at_capacity: bool,
    pub(super) effective_fire_at: Option<jiff::Timestamp>,
}

/// Build a per-schedule overdue-aux map (keyed by schedule id) for the overdue read's §2
/// suppression + calendar deferral. It is computed **shard-locally**, so the read agrees with the
/// gauge and the tick.
///
/// A schedule row lives on exactly one shard. The scheduler tick enforces
/// `max_active_runs` shard-locally. It holds `next_run_at` in the past only
/// when the count on the schedule's own shard reaches capacity. A sum across
/// shards over-suppressed. Same-named executions elsewhere could hide a real
/// wedge, so the read disagreed with the alert-source gauge.
///
/// Here each schedule's `at_capacity` uses the tick's exact basis on its own shard. That basis
/// (`scheduler::schedule_running_basis`) is the shard-local `RUNNING`/`PAUSED` count plus the
/// pending-throttle backlog. Its `effective_fire_at` comes from
/// `scheduler::resolve_effective_fire_at`, the tick's own calendar rebasing on the same shard conn.
/// Each shard reads only its own schedule rows, so the result has no cross-shard divergence. An
/// unreachable shard is skipped. Its schedules then get the `Default` aux, which keeps the wedge
/// signal.
pub(super) async fn load_schedule_overdue_aux_by_shard(
    api_state: &HarvestApiState,
) -> std::collections::HashMap<uuid::Uuid, ScheduleOverdueAux> {
    let mut aux: std::collections::HashMap<uuid::Uuid, ScheduleOverdueAux> =
        std::collections::HashMap::new();
    let Ok(pool) = api_state.storage_pool() else {
        return aux;
    };
    for (_shard, shard_pool) in pool.iter_shards() {
        let Ok(mut conn) = acquire_conn(shard_pool).await else {
            continue;
        };
        let schedules: Result<Vec<HarvestSchedule>, _> = harvest_schedules::table
            .select(HarvestSchedule::as_select())
            .load(&mut conn)
            .await;
        let Ok(schedules) = schedules else {
            continue;
        };

        // Batched, once per shard. Two grouped queries cover every schedule on the shard, in place
        // of up to three round trips per row. A failed running-basis batch degrades to "0 running"
        // for every schedule. So it never suppresses an overdue wedge signal. The exclusions batch
        // below is handled differently -- see the comment at its call site.
        //
        // Keyed by (schedule_id, name), not name alone. The cross-type disjunct of
        // `schedule_running_basis_batch` gives a result per schedule. A dag_name and another row's
        // workflow_name can be the same string. The unique `s.id` key keeps two such schedules from
        // sharing one basis lookup, so no BTreeSet dedup is needed.
        let schedule_names: Vec<(uuid::Uuid, &str)> = schedules
            .iter()
            .map(|s| {
                (
                    s.id,
                    s.dag_name
                        .as_deref()
                        .or(s.workflow_name.as_deref())
                        .unwrap_or(""),
                )
            })
            .collect();
        let basis =
            autumn_harvest::scheduler::schedule_running_basis_batch(&mut conn, &schedule_names)
                .await
                .unwrap_or_default();

        let calendar_names: Vec<&str> = schedules
            .iter()
            .filter_map(|s| s.calendar_name.as_deref())
            .collect::<std::collections::BTreeSet<_>>()
            .into_iter()
            .collect();
        // An `Err` here must not mean "every calendar is exclusion-free".
        // `calendar_excludes_weekends` is a pure name check, whatever the query returned. So an
        // empty map after a query failure could still let a "weekends-off" calendar rebase a
        // weekend slot off its raw anchor. That hides a wedge. So a failed batch is tracked. Every
        // calendar-bearing schedule on this shard then falls back to the raw anchor
        // (`effective_fire_at = None`), like the failure arm of `resolve_effective_fire_at`.
        let exclusions =
            autumn_harvest::calendar::load_exclusions_for_calendars(&mut conn, &calendar_names)
                .await
                .ok();

        for s in schedules {
            // Tick-exact shard-local basis (RUNNING/PAUSED, cross-type successors of this
            // schedule_id included, + pending throttle).
            let at_capacity =
                basis.get(&s.id).copied().unwrap_or(0) >= i64::from(s.max_active_runs);
            // Calendar-adjusted fire time, computed in-memory against the preloaded exclusions map
            // of this shard. If that load failed, it is the raw anchor (`None`), never a silent "no
            // exclusions" guess.
            let effective_fire_at = exclusions.as_ref().and_then(|exclusions| {
                s.calendar_name.as_deref().and_then(|cal_name| {
                    let empty: Vec<jiff::civil::Date> = Vec::new();
                    let excluded = exclusions.get(cal_name).unwrap_or(&empty);
                    let exclude_weekends =
                        autumn_harvest::calendar::calendar_excludes_weekends(cal_name);
                    autumn_harvest::scheduler::resolve_effective_fire_at_pure(
                        excluded,
                        exclude_weekends,
                        &s.skip_policy,
                        s.schedule_expr.as_deref(),
                        s.next_run_at,
                    )
                })
            });
            aux.insert(
                s.id,
                ScheduleOverdueAux {
                    at_capacity,
                    effective_fire_at,
                },
            );
        }
    }
    aux
}

/// The code value of a schedule row, when the row is declared in code.
///
/// The `DELETE /schedules` guard uses the same test. A runtime that is not
/// attached has no code catalog, so its rows count as API-created.
pub(super) fn code_declared_schedule(
    api_state: &HarvestApiState,
    row: &autumn_harvest::models::HarvestSchedule,
) -> Option<WorkflowSchedule> {
    let workflow_name = row.workflow_name.as_deref()?;
    if row.dag_name.is_some() {
        return None;
    }
    let runtime = api_state.runtime().ok()?;
    runtime
        .workflow_schedules()
        .iter()
        .find(|ws| ws.dag_name.is_none() && ws.workflow_name == workflow_name)
        .cloned()
}

/// Reject the fields that do not fit the kind of schedule.
///
/// A clear of the override of a code-declared schedule takes no other field.
/// An API-created schedule has no override, so `clear_override` and `reason`
/// do not apply to it.
pub fn check_override_fields(
    request: &UpdateWorkflowScheduleRequest,
    code: Option<&WorkflowSchedule>,
    id: uuid::Uuid,
) -> Result<(), String> {
    match code {
        // `timezone` and `catchup_window_secs` resolve against the stored row.
        // That row still holds the old override, so a clear stands alone.
        Some(_) if request.clear_override && request.has_edit_fields() => Err(format!(
            "schedule {id}: clear_override cannot be combined with other fields; \
             clear first, then send the new values"
        )),
        None if request.clear_override || request.reason.is_some() => Err(format!(
            "schedule {id} is not declared in code, so it has no override; \
             clear_override and reason apply to a code-declared schedule only"
        )),
        _ => Ok(()),
    }
}
