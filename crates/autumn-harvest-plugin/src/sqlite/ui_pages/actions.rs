//! The action forms of the run page: cancel, terminate, pause, resume and
//! signal.
//!
//! Each form posts to `ui/workflows/{id}/<action>`. It writes one audit
//! row with the source `ui` and the Postgres route. Then it goes back to
//! the run page with a flash. The flash texts and the outcome rules are the shared
//! Postgres helpers.

use autumn_harvest::ExecutionId;
use autumn_harvest::audit::{
    OP_WORKFLOW_CANCEL, OP_WORKFLOW_PAUSE, OP_WORKFLOW_RESUME, OP_WORKFLOW_SIGNAL,
    OP_WORKFLOW_TERMINATE, SOURCE_UI, STATUS_FAILED, TARGET_WORKFLOW,
};
use autumn_web::error::AutumnError;
use autumn_web::reexports::axum;
use autumn_web::session::Session;
use axum::extract::{Path, State};
use axum::http::{HeaderMap, StatusCode};
use axum::response::{IntoResponse, Response};
use axum::{Extension, Form};
use serde_json::Value;

use super::super::api::{ApiState, map_error, parse_exec};
use super::super::ops::{Audit, AuditOutcome, audit_outcome};
use super::super::reads::IdParams;
use super::super::ui::{RunActions, RunPage, render_run};
use crate::ui::{
    WorkflowActionEcho, WorkflowCancelForm, WorkflowPauseForm, WorkflowSignalForm,
    WorkflowTerminateForm, action_outcome, cancel_flash_message, pause_flash_message,
    resume_flash_message, terminate_flash_message, url_encode, workflow_redirect,
};

/// The audit routes of the action forms. A form audits with the route of
/// its JSON twin, as on Postgres.
const CANCEL_ROUTE: &str = "POST /workflows/{id}/cancel";
const TERMINATE_ROUTE: &str = "POST /workflows/{id}/terminate";
const PAUSE_ROUTE: &str = "POST /workflows/{id}/pause";
const RESUME_ROUTE: &str = "POST /workflows/{id}/resume";

/// The route of the signal form, for its audit row and its decode audit.
const SIGNAL_UI_ROUTE: &str = "POST /workflows/{id}/signal";

/// Write the audit row of one workflow action, with the source `ui`.
pub(super) async fn audit(
    state: &ApiState,
    headers: &HeaderMap,
    (operation, route): (&str, &str),
    exec: ExecutionId,
    (status, summary): (&str, Option<&str>),
) {
    let target = exec.to_string();
    let row = Audit {
        operation,
        target_type: TARGET_WORKFLOW,
        target_id: Some(&target),
        route,
    };
    let outcome = AuditOutcome {
        status,
        summary,
        source: Some(SOURCE_UI),
        ..AuditOutcome::default()
    };
    audit_outcome(state, headers, &row, &outcome).await;
}

/// The trimmed reason of a cancel or a terminate form, cut to the
/// operator-reason cap, as the JSON route stores it.
fn stop_reason(reason: Option<&str>) -> String {
    crate::api::truncate_operator_reason(reason.unwrap_or_default().trim())
}

/// `POST ui/workflows/{id}/cancel`.
///
/// The cancel is cooperative, as on the JSON route. A cancel that leaves
/// the run `RUNNING` is deferred, and the flash says so.
pub(super) async fn cancel(
    State(state): State<ApiState>,
    headers: HeaderMap,
    Path(IdParams { id }): Path<IdParams>,
    Form(form): Form<WorkflowCancelForm>,
) -> Result<Response, AutumnError> {
    let exec = parse_exec(&id)?;
    let reason = stop_reason(form.reason.as_deref());
    let result = state.handle()?.cancel(exec, &reason).await;
    let (status, summary, flash) = action_outcome(
        result
            .as_ref()
            .map(|ack| cancel_flash_message(ack.state == "RUNNING"))
            .map_err(ToString::to_string),
        "Cancel failed",
    );
    let op = (OP_WORKFLOW_CANCEL, CANCEL_ROUTE);
    audit(&state, &headers, op, exec, (status, summary.as_deref())).await;
    Ok(workflow_redirect(&id, &flash))
}

/// `POST ui/workflows/{id}/terminate`. A terminal run does not change.
pub(super) async fn terminate(
    State(state): State<ApiState>,
    headers: HeaderMap,
    Path(IdParams { id }): Path<IdParams>,
    Form(form): Form<WorkflowTerminateForm>,
) -> Result<Response, AutumnError> {
    let exec = parse_exec(&id)?;
    let reason = stop_reason(form.reason.as_deref());
    let result = state.handle()?.terminate(exec, &reason).await;
    let (status, summary, flash) = action_outcome(
        result
            .as_ref()
            .map(|ack| terminate_flash_message(ack.newly))
            .map_err(ToString::to_string),
        "Terminate failed",
    );
    let op = (OP_WORKFLOW_TERMINATE, TERMINATE_ROUTE);
    audit(&state, &headers, op, exec, (status, summary.as_deref())).await;
    Ok(workflow_redirect(&id, &flash))
}

/// `POST ui/workflows/{id}/pause`. A blank reason stores none.
pub(super) async fn pause(
    State(state): State<ApiState>,
    headers: HeaderMap,
    Path(IdParams { id }): Path<IdParams>,
    Form(form): Form<WorkflowPauseForm>,
) -> Result<Response, AutumnError> {
    let exec = parse_exec(&id)?;
    let reason = form
        .reason
        .as_deref()
        .map(str::trim)
        .filter(|reason| !reason.is_empty());
    let (actor, _, _) = crate::api::audit_context(&headers, &state.flags);
    let result = state.handle()?.pause_workflow(exec, reason, &actor).await;
    let (status, summary, flash) = action_outcome(
        result
            .as_ref()
            .map(|paused| pause_flash_message(paused.newly_paused))
            .map_err(ToString::to_string),
        "Pause failed",
    );
    let op = (OP_WORKFLOW_PAUSE, PAUSE_ROUTE);
    audit(&state, &headers, op, exec, (status, summary.as_deref())).await;
    Ok(workflow_redirect(&id, &flash))
}

/// `POST ui/workflows/{id}/resume`. A run that is not paused does not
/// change.
pub(super) async fn resume(
    State(state): State<ApiState>,
    headers: HeaderMap,
    Path(IdParams { id }): Path<IdParams>,
) -> Result<Response, AutumnError> {
    let exec = parse_exec(&id)?;
    let (actor, _, _) = crate::api::audit_context(&headers, &state.flags);
    let result = state.handle()?.resume_workflow(exec, &actor).await;
    let (status, summary, flash) = action_outcome(
        result
            .as_ref()
            .map(|resumed| resume_flash_message(resumed.newly_resumed))
            .map_err(ToString::to_string),
        "Resume failed",
    );
    let op = (OP_WORKFLOW_RESUME, RESUME_ROUTE);
    audit(&state, &headers, op, exec, (status, summary.as_deref())).await;
    Ok(workflow_redirect(&id, &flash))
}

/// The payload of the signal form. An empty payload is `null`.
fn signal_payload(raw: &str) -> Result<Value, String> {
    if raw.is_empty() {
        return Ok(Value::Null);
    }
    serde_json::from_str(raw).map_err(|error| format!("Invalid JSON payload: {error}"))
}

/// `POST ui/workflows/{id}/signal`.
///
/// A reserved name answers an agent wait, so this form never sends one, as
/// on Postgres. A refused signal renders the run page in place, with the
/// name, the payload and the error. A redirect would put the payload in the
/// browser history and in the access logs.
pub(super) async fn signal(
    State(state): State<ApiState>,
    headers: HeaderMap,
    Path(IdParams { id }): Path<IdParams>,
    session: Option<Extension<Session>>,
    Form(form): Form<WorkflowSignalForm>,
) -> Result<Response, AutumnError> {
    let exec = parse_exec(&id)?;
    let handle = state.handle()?;
    let raw = form.payload.as_deref().unwrap_or("").trim();
    let reserved = crate::api::ReservedSignal::check(
        &form.signal_name,
        crate::api::AnswerRouteForm::Execution,
    );
    let (status, summary, shown) = match (reserved, signal_payload(raw)) {
        (Some(refusal), _) => (
            STATUS_FAILED,
            Some(crate::api::RESERVED_SIGNAL_NAMESPACE.to_owned()),
            Some(refusal.message()),
        ),
        (None, Err(error)) => (STATUS_FAILED, Some(error.clone()), Some(error)),
        (None, Ok(payload)) => {
            let sent = handle
                .signal_routed(exec, &form.signal_name, payload, None)
                .await
                .map(|_| format!("Signal '{}' sent", form.signal_name));
            let (status, summary, _) = action_outcome(
                sent.as_deref().map_err(ToString::to_string),
                "Signal failed",
            );
            let shown = summary.clone();
            match sent {
                Ok(flash) => {
                    let op = (OP_WORKFLOW_SIGNAL, SIGNAL_UI_ROUTE);
                    audit(&state, &headers, op, exec, (status, None)).await;
                    return Ok(workflow_redirect(&id, &url_encode(&flash)));
                }
                Err(_) => (status, summary, shown),
            }
        }
    };
    let op = (OP_WORKFLOW_SIGNAL, SIGNAL_UI_ROUTE);
    audit(&state, &headers, op, exec, (status, summary.as_deref())).await;
    let error = shown.unwrap_or_default();
    let echo = WorkflowActionEcho {
        signal_error: Some(error.clone()),
        signal_name: Some(form.signal_name.clone()),
        signal_payload: Some(raw.to_owned()),
        ..WorkflowActionEcho::default()
    };
    let actions = RunActions {
        flash: Some(&error),
        echo: &echo,
    };
    let shown = RunPage {
        exec,
        after: None,
        route: SIGNAL_UI_ROUTE,
        up: "../",
        base: Some(".."),
    };
    match render_run(&state, &handle, &shown, &actions, &headers, session).await {
        Ok(markup) => Ok((StatusCode::OK, markup).into_response()),
        Err(error) => Err(map_error(error)),
    }
}
