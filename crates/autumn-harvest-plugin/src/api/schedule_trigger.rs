//! The manual schedule trigger route.

use super::audit_list::audit_context;
use super::backfill::{
    load_schedule_by_id_with_shard, query_running_count, rollback_manual_trigger_budget,
};
use super::db_access::acquire_conn;
use super::errors::map_error;
use super::parsing::parse_uuid;
use super::schedule_bodies::ScheduleKind;
use super::schedule_pause_delete::{
    ScheduleTriggerRequest, ScheduleTriggerResponse, TriggerScheduleQuery,
};
use super::start_support::{clamp_info_default_sla, workflow_resolving_throttle};
use super::state::HarvestApiState;
use autumn_harvest::audit::{
    self, OP_SCHEDULE_TRIGGER, STATUS_FAILED, STATUS_SUCCEEDED, TARGET_SCHEDULE,
};
use autumn_harvest::error::database_error;
use autumn_harvest::models::NewAuditRecord;
use autumn_harvest::shard::ShardPlacement;
use autumn_harvest::shard_rules::{StartPlacementInput, plan_start_shard};
use autumn_harvest::types::ExecutionId;
use autumn_harvest::{
    StartWorkflowParams, start_or_load_workflow_execution_with_metrics_and_codecs,
};
use autumn_web::error::AutumnError;
use autumn_web::reexports::axum;
use axum::extract::{Path, Query};
use axum::{Extension, Json};
use diesel::{ExpressionMethods, QueryDsl};
use diesel_async::RunQueryDsl;
use jiff_diesel::ToDiesel;

#[allow(clippy::too_many_lines)]
pub(super) async fn trigger_schedule_now(
    Extension(api_state): Extension<HarvestApiState>,
    Path(id): Path<String>,
    Query(query): Query<TriggerScheduleQuery>,
    headers: axum::http::HeaderMap,
    body: Option<Json<ScheduleTriggerRequest>>,
) -> Result<Json<ScheduleTriggerResponse>, AutumnError> {
    let (actor, source, request_id) = audit_context(&headers, &api_state);
    let route = "POST /admin/schedules/{id}/trigger";
    let body = body.map(|Json(b)| b).unwrap_or_default();

    let schedule_id = parse_uuid(&id, "schedule id")?;
    let pool = api_state.storage_pool().map_err(map_error)?;
    let runtime = api_state.runtime().map_err(map_error)?;

    // Load the schedule AND which shard it lives on. Budget accounting writes must target the same
    // shard — the schedule row may not be on the default shard for unified-DAG schedules.
    let (schedule, schedule_shard) =
        load_schedule_by_id_with_shard(&api_state, schedule_id).await?;

    let schedule_display_name = schedule
        .workflow_name
        .as_deref()
        .or(schedule.dag_name.as_deref())
        .unwrap_or("")
        .to_string();

    if schedule.is_paused && !query.force {
        if let Ok(mut conn) = acquire_conn(pool.default_pool()).await {
            let ar = NewAuditRecord {
                actor: &actor,
                operation: OP_SCHEDULE_TRIGGER,
                target_type: TARGET_SCHEDULE,
                target_id: Some(id.as_str()),
                route_or_command: route,
                request_id: request_id.as_deref(),
                idempotency_key: None,
                status: STATUS_FAILED,
                error_summary: Some("rejected_paused"),
                shard_id: None,
                source: &source,
            };
            let _ = audit::insert_audit(&mut conn, &ar).await;
        }
        runtime
            .registry
            .telemetry()
            .metrics
            .record_schedule_manual_trigger(
                &schedule_display_name,
                ::autumn_harvest::telemetry::MANUAL_TRIGGER_REJECTED_PAUSED,
            );
        return Err(AutumnError::bad_request_msg(format!(
            "schedule {schedule_id} is paused; pass ?force=true to trigger a paused schedule"
        ))
        .with_status(axum::http::StatusCode::CONFLICT));
    }

    // Reject exhausted schedules. Manual triggers cannot bypass end_at / max_runs limits — the
    // schedule has reached its terminal state. Also check live bounds. The scheduler may not have
    // processed the row yet, as when next_run_at > end_at or max_runs was tightened mid-flight. So
    // exhausted_at can be NULL while the bounds are already violated.
    {
        let trigger_now = jiff::Timestamp::now();
        let live_end_at_exceeded = schedule.end_at.is_some_and(|end| trigger_now >= end);
        let live_budget_exhausted = schedule
            .max_runs
            .is_some_and(|max| max > 0 && schedule.runs_started >= max);
        if schedule.exhausted_at.is_some() || live_end_at_exceeded || live_budget_exhausted {
            if let Ok(mut conn) = acquire_conn(pool.default_pool()).await {
                let ar = NewAuditRecord {
                    actor: &actor,
                    operation: OP_SCHEDULE_TRIGGER,
                    target_type: TARGET_SCHEDULE,
                    target_id: Some(id.as_str()),
                    route_or_command: route,
                    request_id: request_id.as_deref(),
                    idempotency_key: None,
                    status: STATUS_FAILED,
                    error_summary: Some("rejected_exhausted"),
                    shard_id: None,
                    source: &source,
                };
                let _ = audit::insert_audit(&mut conn, &ar).await;
            }
            runtime
                .registry
                .telemetry()
                .metrics
                .record_schedule_manual_trigger(
                    &schedule_display_name,
                    ::autumn_harvest::telemetry::MANUAL_TRIGGER_REJECTED_EXHAUSTED,
                );
            return Err(AutumnError::bad_request_msg(format!(
                "schedule {schedule_id} is exhausted (end_at or max_runs reached)"
            ))
            .with_status(axum::http::StatusCode::CONFLICT));
        }
    }

    // Resolve the effective overlap policy (body override takes precedence).
    let effective_overlap_policy = if let Some(ref op_str) = body.overlap_policy {
        match autumn_harvest::OverlapPolicy::from_user_input(op_str) {
            Ok(op) => op,
            Err(e) => {
                return Err(AutumnError::bad_request_msg(format!(
                    "invalid overlap_policy: {e}"
                )));
            }
        }
    } else {
        autumn_harvest::OverlapPolicy::from_db(&schedule.overlap_policy)
    };

    let (workflow_name, input, queue_name) = match (
        schedule.workflow_name.as_deref(),
        schedule.dag_name.as_deref(),
    ) {
        (Some(wf_name), _) => {
            // The engine reads the stored input strictly.
            let input = match schedule.workflow_input.as_ref() {
                Some(stored) => runtime
                    .registry
                    .payload_codecs()
                    .decode_column(stored)
                    .map_err(map_error)?,
                None => serde_json::Value::Null,
            };
            let queue = schedule
                .queue_name
                .as_deref()
                .unwrap_or("default")
                .to_string();
            (wf_name.to_string(), input, queue)
        }
        (None, Some(dag_name)) => {
            let dag_queue = runtime
                .dags()
                .get(dag_name)
                .and_then(|d| d.default_queue.as_deref())
                .or(schedule.queue_name.as_deref())
                .unwrap_or("default")
                .to_string();
            (dag_name.to_string(), serde_json::Value::Null, dag_queue)
        }
        (None, None) => {
            return Err(AutumnError::service_unavailable_msg(
                "schedule row has neither workflow_name nor dag_name",
            ));
        }
    };

    // Pre-generate triggered_at and workflow_id so the gate check uses the
    // actual execution shard (router-determined) rather than a hard-coded 0.
    let triggered_at = jiff::Timestamp::now();
    // Append a UUID v4 so concurrent trigger calls within the same millisecond
    // each produce a distinct workflow_id and start independent executions.
    let workflow_id = format!(
        "manual-{schedule_id}-{}-{}",
        triggered_at.as_millisecond(),
        uuid::Uuid::new_v4().simple()
    );
    let trigger_exec_shard = if schedule.dag_name.is_some() {
        // DAG runs are pinned to a shard by dag_name (stable rendezvous hash on
        // the name alone), mirroring `scheduler/` and `GET /dags/{name}/runs`.
        // Using pick_for_new_workflow with a random workflow_id would produce a
        // different shard and make the manual run invisible to the DAG runs list.
        runtime.router.pick_for_dag(&workflow_name)
    } else {
        plan_start_shard(
            &runtime.router,
            &StartPlacementInput {
                workflow_name: &workflow_name,
                workflow_id: Some(&workflow_id),
                idempotency_key: None,
                placement: &ShardPlacement::Auto,
            },
        )
        .map_err(|e| AutumnError::bad_request_msg(e.client_message()))?
        .shard
    };

    {
        let dag_lookup_key = schedule.dag_name.as_deref().unwrap_or(&workflow_name);
        let wf_owner = runtime
            .registry
            .workflows
            .get(&workflow_name)
            .and_then(|i| i.owner)
            .or_else(|| {
                runtime
                    .dags()
                    .get(dag_lookup_key)
                    .and_then(|d| d.owner.as_deref())
            });
        let gate_hit = api_state.gate_cache().check(
            &workflow_name,
            &queue_name,
            trigger_exec_shard.as_i32(),
            wf_owner,
        );
        if let Some((gate_id, gate_reason, scope_kind)) = gate_hit {
            let reason_label = autumn_harvest::admission_gate::reason_label(&gate_reason);
            runtime
                .registry
                .telemetry()
                .metrics
                .record_admission_blocked(scope_kind, reason_label);
            if let Ok(mut conn) = acquire_conn(pool.default_pool()).await {
                let err_str = format!("admission blocked by gate {gate_id}: {gate_reason}");
                let ar = NewAuditRecord {
                    actor: &actor,
                    operation: OP_SCHEDULE_TRIGGER,
                    target_type: TARGET_SCHEDULE,
                    target_id: Some(id.as_str()),
                    route_or_command: route,
                    request_id: request_id.as_deref(),
                    idempotency_key: None,
                    status: STATUS_FAILED,
                    error_summary: Some(err_str.as_str()),
                    shard_id: None,
                    source: &source,
                };
                let _ = audit::insert_audit(&mut conn, &ar).await;
            }
            return Err(AutumnError::service_unavailable_msg(format!(
                "admission blocked by gate {gate_id}: {gate_reason}"
            )));
        }
    }

    // Acquire the DB connection early so it is available for both the overlap-skip
    // audit record and the normal start call.
    let mut conn = acquire_conn(pool.default_pool()).await?;
    // Acquire a separate connection on the schedule's own shard for budget accounting. Schedule
    // rows for unified-DAG schedules may live on a non-default shard; using pool.default_pool()
    // here would target zero rows.
    let sched_pool = pool.pool_for(schedule_shard);
    let mut sched_conn = acquire_conn(sched_pool).await?;
    // Acquire a connection on the execution shard, so the start call lands on
    // the correct Postgres database. The ShardRouter resolved
    // trigger_exec_shard above. pool.default_pool() would silently misroute in
    // a multi-shard deployment.
    let mut exec_conn = acquire_conn(pool.pool_for(trigger_exec_shard)).await?;

    // For Skip policy, fail closed: if the running-count query fails on any shard,
    // treat it as saturated rather than silently firing through.
    if effective_overlap_policy == autumn_harvest::OverlapPolicy::Skip {
        let is_saturated =
            match query_running_count(&pool, &ScheduleKind::Workflow, &workflow_name, schedule.id)
                .await
            {
                Ok(running) => running >= i64::from(schedule.max_active_runs),
                Err(_) => true,
            };
        if is_saturated {
            let ar = NewAuditRecord {
                actor: &actor,
                operation: OP_SCHEDULE_TRIGGER,
                target_type: TARGET_SCHEDULE,
                target_id: Some(id.as_str()),
                route_or_command: route,
                request_id: request_id.as_deref(),
                idempotency_key: None,
                status: STATUS_SUCCEEDED,
                error_summary: Some("skipped_overlap"),
                shard_id: None,
                source: &source,
            };
            let _ = audit::insert_audit(&mut conn, &ar).await;
            runtime
                .registry
                .telemetry()
                .metrics
                .record_schedule_manual_trigger(
                    &schedule_display_name,
                    ::autumn_harvest::telemetry::MANUAL_TRIGGER_SKIPPED_OVERLAP,
                );
            return Ok(Json(ScheduleTriggerResponse {
                execution_id: None,
                workflow_id,
                triggered_at,
                outcome: "skipped_overlap".to_string(),
            }));
        }
    }

    // Atomically reserve one run slot against the max_runs budget before starting the workflow. The
    // WHERE guard stops concurrent manual triggers from racing past the earlier in-memory admission
    // check. At the limit, only one of them increments.
    //
    // For unlimited schedules (max_runs IS NULL) the WHERE always matches, so
    // runs_started is incremented for observability and rows_affected = 1.
    //
    // rows_affected = 0 has two causes. A concurrent tick or trigger set
    // exhausted_at after the admission check. Or a concurrent trigger already
    // consumed the last slot.
    {
        use autumn_harvest::schema::harvest_schedules::dsl as sdsl;
        let reserved = diesel::update(
            sdsl::harvest_schedules
                .find(schedule.id)
                .filter(sdsl::exhausted_at.is_null())
                // Diesel does not group a raw fragment, and AND binds tighter than OR. Without the
                // parentheses the guard matches other schedules.
                .filter(diesel::dsl::sql::<diesel::sql_types::Bool>(
                    "(max_runs IS NULL OR runs_started < max_runs)",
                )),
        )
        .set((
            sdsl::runs_started.eq(sdsl::runs_started + 1),
            sdsl::updated_at.eq(triggered_at.to_diesel()),
        ))
        .execute(&mut sched_conn)
        .await
        .map_err(database_error)
        .map_err(map_error)?;
        if reserved == 0 {
            runtime
                .registry
                .telemetry()
                .metrics
                .record_schedule_manual_trigger(
                    &schedule_display_name,
                    ::autumn_harvest::telemetry::MANUAL_TRIGGER_REJECTED_EXHAUSTED,
                );
            return Err(AutumnError::bad_request_msg(format!(
                "schedule {schedule_id} run budget exhausted (concurrent trigger or tick)"
            ))
            .with_status(axum::http::StatusCode::CONFLICT));
        }
    }

    let exec_id = ExecutionId::new_for_shard(trigger_exec_shard);

    let (owner, runbook_url, severity) = {
        let wf_meta = runtime
            .registry
            .workflows
            .get(&workflow_name)
            .map(|info| (info.owner, info.runbook_url, info.severity));
        let dag_meta = runtime.dags().get(&workflow_name).map(|dag| {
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
    // Only registered workflows carry an SLA default; DAGs have no SLA concept. An operator
    // override wins over the declared value.
    let effective_info_defaults = runtime.registry.workflows.get(&workflow_name).map(|info| {
        runtime
            .registry
            .apply_run_defaults(&workflow_name, info.execution_timeout, info.sla)
    });
    let sla = effective_info_defaults
        .and_then(|(execution_timeout, sla)| clamp_info_default_sla(sla, execution_timeout));
    let info_execution_timeout = effective_info_defaults
        .and_then(|(execution_timeout, _)| execution_timeout)
        .and_then(autumn_harvest::time::from_std_bounded);
    // Chain-scoped lifetime cap default: only registered workflows carry it; DAGs have no chain-cap
    // concept. The operator override wins.
    let info_chain_execution_timeout = runtime
        .registry
        .chain_execution_timeout(&workflow_name)
        .and_then(autumn_harvest::time::from_std_bounded);
    let (concurrency_key, concurrency_limit, concurrency_on_conflict) =
        runtime.registry.start_concurrency(&workflow_name, &input);
    // Schedule-level retry_policy takes precedence over the workflow-type default, mirroring the
    // automated tick and backfill paths (scheduler/). A schedule policy carries its source.
    let (manual_trigger_retry_policy, manual_trigger_retry_source) =
        autumn_harvest::workflow_retry::schedule_retry_policy(
            schedule.retry_policy.as_ref(),
            runtime
                .registry
                .workflows
                .get(&workflow_name)
                .and_then(|info| info.retry_policy.as_ref()),
        );

    // Start-throttle admission: a manual trigger-now paces like scheduled and backfilled fires.
    // Otherwise an operator who repeats this route bypasses the declared rate/burst of a throttled
    // workflow. DAG schedules resolve no throttle policy here. `DagInfo` has no `throttle` field,
    // and the shadow `WorkflowInfo` of a unified DAG has none either. So this is a no-op for the
    // DAG branch by construction, and no explicit kind check is needed (unlike
    // `schedule_backfill`). A deferred trigger still counts as a spent run-budget slot. That
    // mirrors the scheduler-tick/backfill precedent: the pre-incremented `runs_started` above is
    // NOT rolled back. So a repeatedly-triggered throttled schedule cannot also bypass its own
    // `max_runs` budget by piling up pending rows.
    let mut trigger_throttle_bucket: Option<String> = None;
    if let Some((throttle_policy, resolved_throttle_key)) =
        workflow_resolving_throttle(&runtime.registry, &workflow_name, &input)
    {
        let effective_cap = runtime
            .registry
            .workflows
            .get(&workflow_name)
            .and_then(|info| info.max_input_bytes)
            .map_or(runtime.registry.max_workflow_input_bytes, |per| {
                per.max(runtime.registry.max_workflow_input_bytes)
            });
        // Every `reserve_or_defer` call site orders the size check this way. Skip the cap check
        // when `reserve_or_defer` would resolve via `Bypassed` or an idempotent attach to an
        // already-pending row. `workflow_id` here is always freshly generated per request, so this
        // is mostly defensive, but keeps the primitive's contract uniform across every call site.
        let skip_cap_check = match autumn_harvest::throttle::skip_size_check(
            &mut exec_conn,
            &workflow_name,
            &workflow_id,
            Some("allow_duplicate"),
        )
        .await
        {
            Ok(skip) => skip,
            Err(e) => {
                rollback_manual_trigger_budget(&mut sched_conn, schedule.id, triggered_at).await;
                let ar = NewAuditRecord {
                    actor: &actor,
                    operation: OP_SCHEDULE_TRIGGER,
                    target_type: TARGET_SCHEDULE,
                    target_id: Some(id.as_str()),
                    route_or_command: route,
                    request_id: request_id.as_deref(),
                    idempotency_key: None,
                    status: STATUS_FAILED,
                    error_summary: Some("throttle_admission_failed"),
                    shard_id: None,
                    source: &source,
                };
                let _ = audit::insert_audit(&mut conn, &ar).await;
                runtime
                    .registry
                    .telemetry()
                    .metrics
                    .record_schedule_manual_trigger(
                        &schedule_display_name,
                        ::autumn_harvest::telemetry::MANUAL_TRIGGER_START_FAILED,
                    );
                return Err(map_error(e));
            }
        };
        if !skip_cap_check && effective_cap > 0 {
            let observed = serde_json::to_string(&input).map_or(0u64, |s| s.len() as u64);
            if observed > effective_cap {
                rollback_manual_trigger_budget(&mut sched_conn, schedule.id, triggered_at).await;
                let ar = NewAuditRecord {
                    actor: &actor,
                    operation: OP_SCHEDULE_TRIGGER,
                    target_type: TARGET_SCHEDULE,
                    target_id: Some(id.as_str()),
                    route_or_command: route,
                    request_id: request_id.as_deref(),
                    idempotency_key: None,
                    status: STATUS_FAILED,
                    error_summary: Some("rejected_oversized_input"),
                    shard_id: None,
                    source: &source,
                };
                let _ = audit::insert_audit(&mut conn, &ar).await;
                runtime
                    .registry
                    .telemetry()
                    .metrics
                    .record_schedule_manual_trigger(
                        &schedule_display_name,
                        ::autumn_harvest::telemetry::MANUAL_TRIGGER_REJECTED_OVERSIZED_INPUT,
                    );
                return Err(AutumnError::bad_request_msg(format!(
                    "workflow input ({observed} bytes) exceeds cap ({effective_cap} bytes)"
                )));
            }
        }
        let start_options = autumn_harvest::debounce::DebounceStartOptions {
            reuse_policy: Some("allow_duplicate".to_string()),
            execution_timeout_secs: info_execution_timeout.map(|d| d.as_secs()),
            memo: None,
            search_attrs: None,
            sla_secs: sla.map(|d| d.as_secs()),
            context_headers: None,
            priority: None,
            concurrency_key: concurrency_key.clone(),
            concurrency_limit,
            concurrency_on_conflict: Some(concurrency_on_conflict),
            owner: owner.map(str::to_string),
            runbook_url: runbook_url.map(str::to_string),
            severity: severity.map(str::to_string),
            max_execution_timeout_ceiling_secs: api_state
                .max_workflow_execution_timeout()
                .map(|d| i64::try_from(d.as_secs()).unwrap_or(i64::MAX)),
            // Chain-scoped lifetime cap: workflow-type default + fleet-wide ceiling captured so a
            // throttled manual-trigger fire keeps the cap.
            chain_execution_timeout_secs: info_chain_execution_timeout.map(|d| d.as_secs()),
            max_workflow_chain_timeout_ceiling_secs: api_state
                .max_workflow_chain_timeout()
                .map(|d| i64::try_from(d.as_secs()).unwrap_or(i64::MAX)),
            max_workflow_input_bytes: Some(effective_cap),
            trace_context: None,
            workflow_retry_policy: manual_trigger_retry_policy.as_ref().map(|p| {
                autumn_harvest::workflow_retry::encode_stored(p, manual_trigger_retry_source)
            }),
            max_workflow_attempts_ceiling: api_state.max_workflow_attempts(),
            completion_callbacks: None,
            schedule_id: Some(schedule_id),
            scheduled_for: None,
            origin: Some(autumn_harvest::execution::ORIGIN_MANUAL_TRIGGER.to_string()),
            // Manual trigger-now: provenance is `schedule`, referencing the schedule id, attributed
            // to the operator.
            start_source: Some(autumn_harvest::StartSource::Schedule.as_str().to_string()),
            start_source_ref: Some(schedule_id.to_string()),
            started_by: Some(actor.clone()),
        };
        match autumn_harvest::throttle::reserve_or_defer_with_codecs(
            &mut exec_conn,
            autumn_harvest::throttle::AdmitThrottleParams {
                workflow_name: &workflow_name,
                throttle_key: &resolved_throttle_key,
                workflow_id: &workflow_id,
                queue_name: &queue_name,
                input: input.clone(),
                start_options,
                refill_per_sec: throttle_policy.refill_per_sec,
                burst: throttle_policy.burst,
                schedule_to_start: throttle_policy.schedule_to_start,
                shard_id: trigger_exec_shard.as_i32(),
            },
            runtime.registry.payload_codecs(),
        )
        .await
        {
            Ok(autumn_harvest::throttle::ThrottleAdmission::Deferred(_)) => {
                runtime
                    .registry
                    .telemetry()
                    .metrics
                    .record_start_throttled(&workflow_name);
                let ar = NewAuditRecord {
                    actor: &actor,
                    operation: OP_SCHEDULE_TRIGGER,
                    target_type: TARGET_SCHEDULE,
                    target_id: Some(id.as_str()),
                    route_or_command: route,
                    request_id: request_id.as_deref(),
                    idempotency_key: None,
                    status: STATUS_SUCCEEDED,
                    error_summary: Some("deferred"),
                    shard_id: None,
                    source: &source,
                };
                let _ = audit::insert_audit(&mut conn, &ar).await;
                // The pre-increment above already wrote runs_started =
                // runs_started + 1. If that new value reaches max_runs,
                // transition to exhausted now, exactly like the "fired"
                // success path below -- a deferred fire still spends budget.
                {
                    use autumn_harvest::schema::harvest_schedules::dsl as sdsl;
                    let new_runs_started = schedule.runs_started.saturating_add(1);
                    if schedule
                        .max_runs
                        .is_some_and(|max| max > 0 && new_runs_started >= max)
                    {
                        let _ = diesel::update(
                            sdsl::harvest_schedules
                                .find(schedule.id)
                                .filter(sdsl::exhausted_at.is_null()),
                        )
                        .set((
                            sdsl::exhausted_at.eq(Some(triggered_at).to_diesel()),
                            sdsl::exhausted_reason.eq(Some("max_runs_exhausted")),
                            sdsl::next_run_at.eq(None::<jiff_diesel::Timestamp>),
                            sdsl::updated_at.eq(triggered_at.to_diesel()),
                        ))
                        .execute(&mut sched_conn)
                        .await;
                    }
                }
                runtime
                    .registry
                    .telemetry()
                    .metrics
                    .record_schedule_manual_trigger(
                        &schedule_display_name,
                        ::autumn_harvest::telemetry::MANUAL_TRIGGER_DEFERRED,
                    );
                return Ok(Json(ScheduleTriggerResponse {
                    execution_id: None,
                    workflow_id,
                    triggered_at,
                    outcome: "deferred".to_string(),
                }));
            }
            Ok(autumn_harvest::throttle::ThrottleAdmission::Reserved { bucket_key }) => {
                trigger_throttle_bucket = Some(bucket_key);
            }
            Ok(autumn_harvest::throttle::ThrottleAdmission::Bypassed) => {
                // Active execution already resolves this reuse policy as a
                // no-op; no token reserved, fall through to the normal start.
            }
            Err(e) => {
                rollback_manual_trigger_budget(&mut sched_conn, schedule.id, triggered_at).await;
                let ar = NewAuditRecord {
                    actor: &actor,
                    operation: OP_SCHEDULE_TRIGGER,
                    target_type: TARGET_SCHEDULE,
                    target_id: Some(id.as_str()),
                    route_or_command: route,
                    request_id: request_id.as_deref(),
                    idempotency_key: None,
                    status: STATUS_FAILED,
                    error_summary: Some("throttle_admission_failed"),
                    shard_id: None,
                    source: &source,
                };
                let _ = audit::insert_audit(&mut conn, &ar).await;
                runtime
                    .registry
                    .telemetry()
                    .metrics
                    .record_schedule_manual_trigger(
                        &schedule_display_name,
                        ::autumn_harvest::telemetry::MANUAL_TRIGGER_START_FAILED,
                    );
                return Err(map_error(e));
            }
        }
    }

    // Manual trigger-now provenance is `schedule`, referencing the schedule id and attributed to
    // the operator (mirrors the throttle-carrier branch above). Bound in the enclosing scope so the
    // ref outlives the params.
    let manual_schedule_id_str = schedule_id.to_string();
    let result = start_or_load_workflow_execution_with_metrics_and_codecs(
        &mut exec_conn,
        StartWorkflowParams {
            execution_timeout: info_execution_timeout,
            max_execution_timeout_ceiling: api_state.max_workflow_execution_timeout().map(|d| {
                autumn_harvest::time::from_std_bounded(d)
                    .unwrap_or(autumn_harvest::time::CHRONO_MAX_DURATION)
            }),
            // Chain-scoped lifetime cap: workflow-type default + fleet-wide ceiling-as-default, at
            // parity with the per-run timeout.
            chain_execution_timeout: info_chain_execution_timeout,
            max_workflow_chain_timeout_ceiling: api_state.max_workflow_chain_timeout().map(|d| {
                autumn_harvest::time::from_std_bounded(d)
                    .unwrap_or(autumn_harvest::time::CHRONO_MAX_DURATION)
            }),
            concurrency_key,
            concurrency_limit,
            concurrency_on_conflict,
            max_workflow_input_bytes: runtime
                .registry
                .workflows
                .get(&workflow_name)
                .and_then(|info| info.max_input_bytes)
                .map_or(runtime.registry.max_workflow_input_bytes, |per| {
                    per.max(runtime.registry.max_workflow_input_bytes)
                }),
            owner,
            runbook_url,
            severity,
            sla,
            // Manual trigger-now is *attributed* to its schedule, so it shows up in GET
            // /admin/schedules/{id}/runs. Its origin=manual_trigger keeps it apart from normal
            // cadence. It takes no part in scheduled carryover. scheduled_for stays None, so
            // resolve_carryover returns (None, None) before any DB query. It never runs the
            // cross-shard carryover lookup on this default-pool connection. The UI trigger path
            // also lacks the budget and exhaustion checks of the automated lineage. Only scheduled
            // fires and backfills advance the carryover cursor.
            schedule_id: Some(schedule_id),
            workflow_retry_policy: manual_trigger_retry_policy,
            workflow_retry_source: manual_trigger_retry_source,
            max_workflow_attempts_ceiling: api_state.max_workflow_attempts(),
            origin: Some(autumn_harvest::execution::ORIGIN_MANUAL_TRIGGER),
            start_source: autumn_harvest::StartSource::Schedule,
            start_source_ref: Some(manual_schedule_id_str.as_str()),
            started_by: Some(actor.as_str()),
            ..StartWorkflowParams::new(
                &workflow_name,
                &workflow_id,
                exec_id,
                input.clone(),
                &queue_name,
            )
        },
        Some(runtime.registry.telemetry().metrics.as_ref()),
        None,
        runtime.registry.payload_codecs(),
    )
    .await;

    let (exec_id_out, outcome) = match result {
        Ok(exec_result) => {
            // An id-reuse short-circuit attached to an existing run and created none. So it refunds
            // its reserved token, like every other admission call site.
            if !exec_result.created
                && let Some(ref bucket) = trigger_throttle_bucket
            {
                let _ =
                    autumn_harvest::queue::refund_rate_limit_token(&mut exec_conn, bucket).await;
            }
            (
                Some(exec_result.exec_id.as_uuid()),
                ::autumn_harvest::telemetry::MANUAL_TRIGGER_FIRED,
            )
        }
        Err(e) => {
            // Undo the pre-increment so the budget reflects actual started workflows.
            rollback_manual_trigger_budget(&mut sched_conn, schedule.id, triggered_at).await;
            // Refund the reserved throttle token too. A failed start admitted nothing. A spent
            // token would drain the bucket on each repeated failure. Later manual or scheduled
            // fires would then defer behind a bucket that never paced a real start.
            if let Some(ref bucket) = trigger_throttle_bucket {
                let _ =
                    autumn_harvest::queue::refund_rate_limit_token(&mut exec_conn, bucket).await;
            }
            let ar = NewAuditRecord {
                actor: &actor,
                operation: OP_SCHEDULE_TRIGGER,
                target_type: TARGET_SCHEDULE,
                target_id: Some(id.as_str()),
                route_or_command: route,
                request_id: request_id.as_deref(),
                idempotency_key: None,
                status: STATUS_FAILED,
                error_summary: Some("start_failed"),
                shard_id: None,
                source: &source,
            };
            let _ = audit::insert_audit(&mut conn, &ar).await;
            runtime
                .registry
                .telemetry()
                .metrics
                .record_schedule_manual_trigger(
                    &schedule_display_name,
                    ::autumn_harvest::telemetry::MANUAL_TRIGGER_START_FAILED,
                );
            return Err(map_error(e));
        }
    };

    let ar = NewAuditRecord {
        actor: &actor,
        operation: OP_SCHEDULE_TRIGGER,
        target_type: TARGET_SCHEDULE,
        target_id: Some(id.as_str()),
        route_or_command: route,
        request_id: request_id.as_deref(),
        idempotency_key: None,
        status: STATUS_SUCCEEDED,
        error_summary: body.reason.as_deref(),
        shard_id: None,
        source: &source,
    };
    audit::insert_audit(&mut conn, &ar)
        .await
        .map_err(map_error)?;

    // The pre-increment above already wrote runs_started = runs_started + 1.
    // If that new value reaches max_runs, transition to exhausted now so the
    // schedule immediately disappears from the due-list. The guard on
    // exhausted_at IS NULL prevents a double-exhaustion race with the tick.
    {
        use autumn_harvest::schema::harvest_schedules::dsl as sdsl;
        let new_runs_started = schedule.runs_started.saturating_add(1);
        if schedule
            .max_runs
            .is_some_and(|max| max > 0 && new_runs_started >= max)
        {
            let _ = diesel::update(
                sdsl::harvest_schedules
                    .find(schedule.id)
                    .filter(sdsl::exhausted_at.is_null()),
            )
            .set((
                sdsl::exhausted_at.eq(Some(triggered_at).to_diesel()),
                sdsl::exhausted_reason.eq(Some("max_runs_exhausted")),
                sdsl::next_run_at.eq(None::<jiff_diesel::Timestamp>),
                sdsl::updated_at.eq(triggered_at.to_diesel()),
            ))
            .execute(&mut sched_conn)
            .await;
        }
    }

    runtime
        .registry
        .telemetry()
        .metrics
        .record_schedule_manual_trigger(&schedule_display_name, outcome);

    Ok(Json(ScheduleTriggerResponse {
        execution_id: exec_id_out,
        workflow_id,
        triggered_at,
        outcome: outcome.to_string(),
    }))
}
