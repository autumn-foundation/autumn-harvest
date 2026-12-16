//! The schedule update route.

use super::audit_list::audit_context;
use super::backfill::{load_schedule_by_id_with_shard, parse_schedule_expr_with_tz};
use super::db_access::db_conn_for_shard;
use super::errors::map_error;
use super::parsing::parse_uuid;
use super::reserved_names::{RefusalAudit, refuse_reserved_workflow_type};
use super::schedule_bodies::{BackfillSummary, PauseResumeRequest, UpdateWorkflowScheduleRequest};
use super::schedule_create::{
    check_override_fields, code_declared_schedule, load_schedule_overdue_aux_by_shard,
    reanchor_schedule_timezone, schedule_entry_from_row, schedule_update_audit_failed,
};
use super::schedule_pause_delete::set_schedule_paused;
use super::schedules::load_recent_backfills;
use super::state::HarvestApiState;
use super::workflow_bodies::BasicAck;
use autumn_harvest::audit::{self, OP_SCHEDULE_UPDATE, STATUS_SUCCEEDED, TARGET_SCHEDULE};
use autumn_harvest::calendar::get_calendar;
use autumn_harvest::models::NewAuditRecord;
use autumn_harvest::policy::{Schedule, SkipPolicy};
use autumn_harvest::scheduler::{
    ScheduleUpdateOutcome, WorkflowOverrideRequest, WorkflowSchedulePatch,
    parse_schedule_from_expr_pub, update_code_declared_workflow_schedule,
    update_workflow_schedule_with_codecs,
};
use autumn_web::error::AutumnError;
use autumn_web::reexports::axum;
use axum::extract::Path;
use axum::{Extension, Json};

/// `PATCH /admin/schedules/{id}` — partial in-place update of an existing workflow schedule.
///
/// Only provided fields change. The `schedule_id` never changes, and with it the carryover lineage,
/// the `sched:{schedule_id}:…` workflow-id namespace and the run history. `workflow_name` is not
/// editable (400). DAG schedule rows are owned by `PATCH /dags/{dag_name}` (400). The merged spec
/// is validated before any write, and a 400 writes nothing. A live fire claim yields 409, so an
/// edit never races an in-flight fire.
///
/// A schedule declared in code converges to its code value on every tick. So a patch of one writes
/// an operator override instead of a row edit. The tick applies the override before it converges
/// the row. The override stores `input` under the write codec.
#[allow(clippy::too_many_lines)]
pub(super) async fn update_schedule_handler(
    Extension(api_state): Extension<HarvestApiState>,
    Path(id_str): Path<String>,
    headers: axum::http::HeaderMap,
    request: Result<Json<UpdateWorkflowScheduleRequest>, axum::extract::rejection::JsonRejection>,
) -> Result<axum::response::Response, AutumnError> {
    use axum::response::IntoResponse as _;

    let (actor, source, request_id) = audit_context(&headers, &api_state);

    let id = match parse_uuid(&id_str, "schedule id") {
        Ok(u) => u,
        Err(e) => {
            schedule_update_audit_failed(
                &api_state,
                &actor,
                &source,
                request_id.as_deref(),
                &id_str,
                "malformed schedule id",
            )
            .await;
            return Err(e);
        }
    };
    let id_str_owned = id.to_string();

    // The handler unwraps the body itself, not through a bare `Json`
    // extractor. So a rejected body becomes this route's structured 400 with
    // a failed audit row. It is never axum's plain-text 422, which this
    // contract does not document, and never a 200 no-op. The key case is an
    // unknown field: every real field is optional, so a misspelt name would
    // otherwise silently do nothing.
    let request = match request {
        Ok(Json(request)) => request,
        Err(rejection) => {
            let err_summary = format!("invalid request body: {}", rejection.body_text());
            schedule_update_audit_failed(
                &api_state,
                &actor,
                &source,
                request_id.as_deref(),
                &id_str_owned,
                &err_summary,
            )
            .await;
            return Err(AutumnError::bad_request_msg(err_summary));
        }
    };

    // Workflow type is NOT editable: a different workflow is a different
    // schedule, not an edit.
    if request.workflow_name.is_some() {
        let err_summary =
            "workflow_name is not editable; create a new schedule to target a different workflow";
        schedule_update_audit_failed(
            &api_state,
            &actor,
            &source,
            request_id.as_deref(),
            &id_str_owned,
            err_summary,
        )
        .await;
        return Err(AutumnError::bad_request_msg(err_summary));
    }

    let (existing, shard) = match load_schedule_by_id_with_shard(&api_state, id).await {
        Ok(found) => found,
        Err(e) => {
            schedule_update_audit_failed(
                &api_state,
                &actor,
                &source,
                request_id.as_deref(),
                &id_str_owned,
                "schedule not found",
            )
            .await;
            return Err(e);
        }
    };
    if existing.dag_name.is_some() || existing.workflow_name.is_none() {
        let err_summary =
            format!("schedule {id} is a DAG schedule; manage it via PATCH /dags/{{dag_name}}");
        schedule_update_audit_failed(
            &api_state,
            &actor,
            &source,
            request_id.as_deref(),
            &id_str_owned,
            &err_summary,
        )
        .await;
        return Err(AutumnError::bad_request_msg(err_summary));
    }

    // A schedule of a reserved workflow type gets `403` before any write (issue #2972). Each fire
    // would start a run of that type, and only an engine call starts one. An embedder can still
    // declare such a schedule in code.
    if let Some(workflow_name) = existing.workflow_name.as_deref() {
        let refusal = RefusalAudit {
            target_type: TARGET_SCHEDULE,
            request_id: request_id.as_deref(),
            ..RefusalAudit::workflow(
                &actor,
                OP_SCHEDULE_UPDATE,
                Some(&id_str_owned),
                "PATCH /admin/schedules/{id}",
                &source,
            )
        };
        if let Some(response) =
            refuse_reserved_workflow_type(&api_state, workflow_name, &refusal).await
        {
            return Ok(response);
        }
    }

    // A schedule declared in code takes an override, because the tick reverts a row edit. The
    // runtime holds the code catalog.
    let code_schedule = code_declared_schedule(&api_state, &existing);
    if let Err(err_summary) = check_override_fields(&request, code_schedule.as_ref(), id) {
        schedule_update_audit_failed(
            &api_state,
            &actor,
            &source,
            request_id.as_deref(),
            &id_str_owned,
            &err_summary,
        )
        .await;
        return Err(AutumnError::bad_request_msg(err_summary));
    }

    // Merge + validate the schedule expression against the MERGED timezone
    // (new expr + existing tz, or existing expr + new tz) before any write.
    let schedule_patch: Option<Schedule> = match (&request.schedule_expr, &request.timezone) {
        (None, None) => None,
        (Some(expr), tz) => {
            let effective_tz = tz.as_deref().unwrap_or(existing.timezone.as_str());
            match parse_schedule_expr_with_tz(expr, effective_tz) {
                Ok(s) => Some(s),
                Err(e) => {
                    let err_summary = format!("invalid schedule_expr: {e}");
                    schedule_update_audit_failed(
                        &api_state,
                        &actor,
                        &source,
                        request_id.as_deref(),
                        &id_str_owned,
                        &err_summary,
                    )
                    .await;
                    return Err(AutumnError::bad_request_msg(err_summary));
                }
            }
        }
        (None, Some(tz)) => {
            // Timezone-only edit: re-anchor the stored cron expression. A
            // NULL or unparseable stored expression is rejected, not coerced
            // to Manual. The coercion would rewrite the corrupt row to
            // `manual` and NULL its `next_run_at`, though the edit never asked
            // for a cadence change. The operator repairs the row by sending
            // `schedule_expr` explicitly.
            let parsed_stored = match existing.schedule_expr.as_deref() {
                // "manual" has no parse_schedule_from_expr mapping, because
                // the tick treats it as "no automatic slot". A timezone edit
                // is a documented no-op for it, like the interval case in
                // `reanchor_schedule_timezone`.
                Some("manual") => Some(Schedule::Manual),
                Some(stored) => parse_schedule_from_expr_pub(stored),
                None => None,
            };
            let Some(existing_schedule) = parsed_stored else {
                let err_summary = format!(
                    "stored schedule expression {:?} is unparseable; provide schedule_expr \
                     explicitly to repair it before (or while) changing the timezone",
                    existing.schedule_expr
                );
                schedule_update_audit_failed(
                    &api_state,
                    &actor,
                    &source,
                    request_id.as_deref(),
                    &id_str_owned,
                    &err_summary,
                )
                .await;
                return Err(AutumnError::bad_request_msg(err_summary));
            };
            let reanchored = reanchor_schedule_timezone(&existing_schedule, tz);
            if let Err(e) = autumn_harvest::validate_schedule(&reanchored) {
                let err_summary = format!("invalid timezone: {e}");
                schedule_update_audit_failed(
                    &api_state,
                    &actor,
                    &source,
                    request_id.as_deref(),
                    &id_str_owned,
                    &err_summary,
                )
                .await;
                return Err(AutumnError::bad_request_msg(err_summary));
            }
            Some(reanchored)
        }
    };

    // Reject unknown overlap_policy strings with 400 before storing (create parity).
    let overlap_policy = match request.overlap_policy.as_deref() {
        Some(raw) => match autumn_harvest::OverlapPolicy::from_user_input(raw) {
            Ok(p) => Some(p),
            Err(v) => {
                let err_summary = format!(
                    "invalid overlap_policy '{v}'; valid values: {}",
                    autumn_harvest::OverlapPolicy::VALID_VALUES
                );
                schedule_update_audit_failed(
                    &api_state,
                    &actor,
                    &source,
                    request_id.as_deref(),
                    &id_str_owned,
                    &err_summary,
                )
                .await;
                return Err(AutumnError::bad_request_msg(err_summary));
            }
        },
        None => None,
    };
    let skip_policy = match request.skip_policy.as_deref() {
        Some(raw) => match SkipPolicy::from_user_input(raw) {
            Ok(p) => Some(p),
            Err(v) => {
                let err_summary = format!(
                    "invalid skip_policy '{v}'; valid values: skip, run_next_business_day, run_prev_business_day"
                );
                schedule_update_audit_failed(
                    &api_state,
                    &actor,
                    &source,
                    request_id.as_deref(),
                    &id_str_owned,
                    &err_summary,
                )
                .await;
                return Err(AutumnError::bad_request_msg(err_summary));
            }
        },
        None => None,
    };

    // Catchup policy: tri-state with window merging. A provided mode takes the provided window,
    // else the stored one. A window-only change re-windows an already-"window" policy and is
    // otherwise ignored, as on create.
    let catchup_policy = match &request.catchup_policy {
        Some(Some(mode)) => {
            let window = request.catchup_window_secs.or(existing.catchup_window_secs);
            match autumn_harvest::CatchupPolicy::from_user_input(mode, window) {
                Ok(p) => Some(Some(p)),
                Err(v) => {
                    let err_summary = format!(
                        "invalid catchup_policy '{v}'; valid values: skip_all, most_recent, window, unbounded"
                    );
                    schedule_update_audit_failed(
                        &api_state,
                        &actor,
                        &source,
                        request_id.as_deref(),
                        &id_str_owned,
                        &err_summary,
                    )
                    .await;
                    return Err(AutumnError::bad_request_msg(err_summary));
                }
            }
        }
        Some(None) => Some(None),
        None => match request.catchup_window_secs {
            Some(window) if existing.catchup_policy.as_deref() == Some("window") => {
                // Re-window an already-"window" policy. `from_user_input`
                // cannot fail for the "window" mode. This still returns
                // an explicit 400 like the sibling branch. An `.ok()` would give
                // `Some(None)` on a future validation failure and silently clear
                // the stored policy.
                match autumn_harvest::CatchupPolicy::from_user_input("window", Some(window)) {
                    Ok(p) => Some(Some(p)),
                    Err(v) => {
                        let err_summary = format!(
                            "invalid catchup_window_secs for stored 'window' catchup policy: '{v}'"
                        );
                        schedule_update_audit_failed(
                            &api_state,
                            &actor,
                            &source,
                            request_id.as_deref(),
                            &id_str_owned,
                            &err_summary,
                        )
                        .await;
                        return Err(AutumnError::bad_request_msg(err_summary));
                    }
                }
            }
            _ => None,
        },
    };

    // Validate calendar existence on the owning shard (create parity: 400 for
    // NotFound so clients distinguish invalid input from transient failures).
    let mut conn = db_conn_for_shard(&api_state, shard).await?;
    if let Some(Some(cal_name)) = &request.calendar {
        match get_calendar(&mut conn, cal_name).await {
            Ok(_) => {}
            Err(autumn_harvest::HarvestError::NotFound(_)) => {
                let err_summary = format!(
                    "calendar '{cal_name}' not found; create it first with POST /calendars"
                );
                schedule_update_audit_failed(
                    &api_state,
                    &actor,
                    &source,
                    request_id.as_deref(),
                    &id_str_owned,
                    &err_summary,
                )
                .await;
                return Err(AutumnError::bad_request_msg(err_summary));
            }
            Err(e) => return Err(map_error(e)),
        }
    }

    let patch = WorkflowSchedulePatch {
        schedule: schedule_patch,
        input: request.input.clone(),
        queue_name: request.queue_name.clone(),
        catchup: request.catchup,
        max_active_runs: request.max_active_runs,
        jitter: request.jitter_secs.map(std::time::Duration::from_secs),
        overlap_policy,
        buffer_all_max: request.buffer_all_max,
        calendar: request.calendar.clone(),
        skip_policy,
        consecutive_failure_limit: request.consecutive_failure_limit,
        end_at: request.end_at,
        // Normalize 0 → None: callers passing max_runs=0 intend "no limit".
        max_runs: request.max_runs.map(|inner| inner.filter(|&n| n > 0)),
        catchup_policy,
        retry_policy: request.retry_policy.clone(),
    };

    // The registry holds the write codec. The API mirror serves the read path.
    let write_codecs = api_state.runtime().map_or_else(
        |_| api_state.payload_codecs(),
        |rt| rt.registry.payload_codecs().clone(),
    );
    let outcome = match &code_schedule {
        Some(code) => {
            let override_request = WorkflowOverrideRequest {
                schedule_id: id,
                code,
                patch: &patch,
                clear: request.clear_override,
                actor: &actor,
                reason: request.reason.as_deref(),
            };
            update_code_declared_workflow_schedule(&mut conn, &override_request, &write_codecs)
                .await
                .map(|update| update.outcome)
        }
        None => update_workflow_schedule_with_codecs(&mut conn, id, &patch, &write_codecs).await,
    };
    match outcome {
        Ok(ScheduleUpdateOutcome::Updated(row)) => {
            let ar = NewAuditRecord {
                actor: &actor,
                operation: OP_SCHEDULE_UPDATE,
                target_type: TARGET_SCHEDULE,
                target_id: Some(id_str_owned.as_str()),
                route_or_command: "PATCH /admin/schedules/{id}",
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

            let last_backfill = load_recent_backfills(&api_state, std::slice::from_ref(&row.id))
                .await
                .remove(&row.id)
                .map(BackfillSummary::from);
            // A non-cadence patch preserves `next_run_at`, so the row may still be overdue. Compute
            // the shard-local overdue inputs (at-capacity §2 + calendar-adjusted fire time), so the
            // field is accurate. Keyed by id from the same shard-local pass the read uses, so it
            // agrees with the gauge.
            let aux = load_schedule_overdue_aux_by_shard(&api_state)
                .await
                .get(&row.id)
                .copied()
                .unwrap_or_default();
            // Surface the effective DAG/workflow execution_timeout/sla, reflecting any
            // workflow-name-independent patch (e.g. `input`) immediately.
            let patch_runtime = api_state.runtime().ok();
            let patch_registry = patch_runtime.as_ref().map(|rt| rt.registry.as_ref());
            Ok(Json(schedule_entry_from_row(
                *row,
                last_backfill,
                aux.at_capacity,
                aux.effective_fire_at,
                patch_registry,
            ))
            .into_response())
        }
        Ok(ScheduleUpdateOutcome::NotFound) => {
            schedule_update_audit_failed(
                &api_state,
                &actor,
                &source,
                request_id.as_deref(),
                &id_str_owned,
                "schedule not found",
            )
            .await;
            Err(AutumnError::not_found_msg(format!("schedule {id}")))
        }
        Ok(ScheduleUpdateOutcome::DagSchedule) => {
            schedule_update_audit_failed(
                &api_state,
                &actor,
                &source,
                request_id.as_deref(),
                &id_str_owned,
                "dag schedules use PATCH /dags/{dag_name}",
            )
            .await;
            Err(AutumnError::bad_request_msg(format!(
                "schedule {id} is a DAG schedule; manage it via PATCH /dags/{{dag_name}}"
            )))
        }
        Ok(ScheduleUpdateOutcome::ClaimLive) => {
            schedule_update_audit_failed(
                &api_state,
                &actor,
                &source,
                request_id.as_deref(),
                &id_str_owned,
                "schedule is firing right now (live fire claim)",
            )
            .await;
            Err(AutumnError::bad_request_msg(format!(
                "schedule {id} is firing right now (a scheduler replica holds the fire claim); retry shortly"
            ))
            .with_status(axum::http::StatusCode::CONFLICT))
        }
        Err(e) => {
            let err_str = e.to_string();
            schedule_update_audit_failed(
                &api_state,
                &actor,
                &source,
                request_id.as_deref(),
                &id_str_owned,
                &err_str,
            )
            .await;
            Err(map_error(e))
        }
    }
}

pub(super) async fn pause_schedule(
    Extension(api_state): Extension<HarvestApiState>,
    Path(id): Path<String>,
    headers: axum::http::HeaderMap,
    body: Option<Json<PauseResumeRequest>>,
) -> Result<Json<BasicAck>, AutumnError> {
    let reason = body.and_then(|Json(r)| r.reason);
    set_schedule_paused(&api_state, &id, true, reason.as_deref(), &headers).await
}

pub(super) async fn resume_schedule(
    Extension(api_state): Extension<HarvestApiState>,
    Path(id): Path<String>,
    headers: axum::http::HeaderMap,
    body: Option<Json<PauseResumeRequest>>,
) -> Result<Json<BasicAck>, AutumnError> {
    let reason = body.and_then(|Json(r)| r.reason);
    set_schedule_paused(&api_state, &id, false, reason.as_deref(), &headers).await
}
