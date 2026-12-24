//! The reset, update and agent answer forms of the run page.
//!
//! Each form keeps the Postgres audit row, flash and redirect. A refused
//! form renders the run page in place, with the typed values. A redirect
//! would put a payload in the browser history and in the access logs.

use autumn_harvest::ExecutionId;
use autumn_harvest::audit::{
    HEADER_SOURCE, OP_WORKFLOW_RESET, SOURCE_UI, STATUS_FAILED, STATUS_SUCCEEDED,
};
use autumn_harvest::reset_plan::{ResetSignalReapplyPolicy, WorkflowResetRequest};
use autumn_harvest_agent::AnswerKind;
use autumn_web::error::AutumnError;
use autumn_web::reexports::axum;
use autumn_web::session::Session;
use axum::extract::{Path, State};
use axum::http::{HeaderMap, HeaderValue, StatusCode};
use axum::response::{IntoResponse, Redirect, Response};
use axum::{Extension, Form};
use serde::Deserialize;
use serde_json::Value;

use super::super::answers::{FormAnswer, answer_from_form};
use super::super::api::{ApiState, map_error, parse_exec};
use super::super::reads::IdParams;
use super::super::reset::reset_from_form;
use super::super::ui::{RunActions, RunPage, render_run};
use super::actions::audit;
use crate::ui::{
    WorkflowActionEcho, WorkflowAnswerForm, WorkflowResetForm, WorkflowTriggerUpdateForm,
    url_encode, workflow_redirect,
};

/// The audit routes of the reset and update forms, as on Postgres.
const RESET_ROUTE: &str = "POST /workflows/{id}/reset";
const UPDATE_ROUTE: &str = "POST /workflows/{id}/trigger-update";

/// The audit operation of the update form, as on Postgres.
const OP_WORKFLOW_UPDATE: &str = "workflow.update";

/// Render the run page at the URL of a refused form, with `error` as its
/// flash and `echo` in its forms.
async fn refused_page(
    state: &ApiState,
    headers: &HeaderMap,
    session: Option<Extension<Session>>,
    shown: &RunPage<'_>,
    (error, echo): (&str, &WorkflowActionEcho),
) -> Result<Response, AutumnError> {
    let handle = state.handle()?;
    let actions = RunActions {
        flash: Some(error),
        echo,
    };
    match render_run(state, &handle, shown, &actions, headers, session).await {
        Ok(markup) => Ok((StatusCode::OK, markup).into_response()),
        Err(error) => Err(map_error(error)),
    }
}

/// The run page at `ui/workflows/{id}/<action>`.
const fn action_page(exec: ExecutionId, route: &'static str) -> RunPage<'static> {
    RunPage {
        exec,
        after: None,
        route,
        up: "../",
        base: Some(".."),
    }
}

/// The text of a refused reset: the error of its JSON answer, or its audit
/// summary.
async fn reset_refusal_text(summary: String, response: Response) -> String {
    let status = response.status();
    let body = axum::body::to_bytes(response.into_body(), usize::MAX)
        .await
        .ok()
        .and_then(|bytes| serde_json::from_slice::<Value>(&bytes).ok());
    match body {
        Some(body) if body.get("error").is_some() || body.get("detail").is_some() => {
            crate::ui::answer_refusal_message(status, &body)
        }
        _ => summary,
    }
}

/// `POST ui/workflows/{id}/reset`.
///
/// The form shows 1-based event numbers, as the timeline does. A malformed
/// number is refused here, so the form never guesses an event.
pub(super) async fn reset(
    State(state): State<ApiState>,
    headers: HeaderMap,
    Path(IdParams { id }): Path<IdParams>,
    session: Option<Extension<Session>>,
    Form(form): Form<WorkflowResetForm>,
) -> Result<Response, AutumnError> {
    let exec = parse_exec(&id)?;
    let (actor, _, _) = crate::api::audit_context(&headers, &state.flags);
    let reason = form
        .reason
        .as_deref()
        .filter(|reason| !reason.trim().is_empty())
        .unwrap_or("workflow reset requested")
        .to_owned();
    let result = match crate::ui::parse_reset_to_event_id(&form.reset_to_event_id) {
        Ok(event_number) => {
            let request = WorkflowResetRequest {
                reset_to_event_id: Some(event_number.saturating_sub(1)),
                reset_point: None,
                reason,
                operator_id: actor,
                signal_reapply: ResetSignalReapplyPolicy::default(),
                allow_terminal_source: false,
            };
            match reset_from_form(&state.handle()?, exec, request).await {
                Ok(new_exec) => Ok(new_exec),
                Err(refused) => {
                    let (summary, response) = *refused;
                    Err(reset_refusal_text(summary, response).await)
                }
            }
        }
        Err(error) => Err(error),
    };
    let op = (OP_WORKFLOW_RESET, RESET_ROUTE);
    let error = match result {
        Ok(new_exec) => {
            audit(&state, &headers, op, exec, (STATUS_SUCCEEDED, None)).await;
            let flash = format!("Reset complete — new execution {new_exec}");
            return Ok(workflow_redirect(&id, &url_encode(&flash)));
        }
        Err(error) => error,
    };
    audit(&state, &headers, op, exec, (STATUS_FAILED, Some(&error))).await;
    let echo = WorkflowActionEcho {
        reset_error: Some(error.clone()),
        reset_event: Some(form.reset_to_event_id.clone()),
        reset_reason: Some(form.reason.clone().unwrap_or_default()),
        ..WorkflowActionEcho::default()
    };
    let shown = action_page(exec, RESET_ROUTE);
    refused_page(&state, &headers, session, &shown, (&error, &echo)).await
}

/// `POST ui/workflows/{id}/trigger-update`.
///
/// This backend runs the update in the request, so an update that the run
/// takes is admitted when the answer goes. An empty payload is `null`.
pub(super) async fn trigger_update(
    State(state): State<ApiState>,
    headers: HeaderMap,
    Path(IdParams { id }): Path<IdParams>,
    session: Option<Extension<Session>>,
    Form(form): Form<WorkflowTriggerUpdateForm>,
) -> Result<Response, AutumnError> {
    let exec = parse_exec(&id)?;
    let raw = form.payload.as_deref().unwrap_or("").trim();
    let input = if raw.is_empty() {
        Ok(Value::Null)
    } else {
        serde_json::from_str(raw).map_err(|error| format!("Invalid JSON payload: {error}"))
    };
    let result = match input {
        Ok(input) => state
            .handle()?
            .update_routed(exec, &form.update_name, input)
            .await
            .map(|_| ())
            .map_err(|error| error.to_string()),
        Err(error) => Err(error),
    };
    let op = (OP_WORKFLOW_UPDATE, UPDATE_ROUTE);
    let error = match result {
        Ok(()) => {
            audit(&state, &headers, op, exec, (STATUS_SUCCEEDED, None)).await;
            let flash = format!("Update '{}' admitted", form.update_name);
            return Ok(workflow_redirect(&id, &url_encode(&flash)));
        }
        Err(error) => error,
    };
    audit(&state, &headers, op, exec, (STATUS_FAILED, Some(&error))).await;
    let echo = WorkflowActionEcho {
        update_error: Some(error.clone()),
        update_name: Some(form.update_name.clone()),
        update_payload: Some(raw.to_owned()),
        ..WorkflowActionEcho::default()
    };
    let shown = action_page(exec, UPDATE_ROUTE);
    refused_page(&state, &headers, session, &shown, (&error, &echo)).await
}

/// The path of the answer form. A tenant route adds the tenant, so a tuple
/// extractor would refuse it.
#[derive(Deserialize)]
pub(super) struct AnswerParams {
    id: String,
    kind: String,
}

/// `POST ui/workflows/{id}/agent-answers/{kind}`: the answer form of an
/// agent wait.
///
/// The route takes the admin gate. The handler checks the answer grant
/// again, as on Postgres. The form goes through the checks of the answer
/// routes, with the source `ui`. A delivery redirects with a flash. A
/// refusal renders the page with the typed values.
pub(super) async fn answer(
    State(state): State<ApiState>,
    headers: HeaderMap,
    Path(AnswerParams { id, kind }): Path<AnswerParams>,
    session: Option<Extension<Session>>,
    token: Option<Extension<crate::api_token::TokenPrincipal>>,
    Form(form): Form<WorkflowAnswerForm>,
) -> Result<Response, AutumnError> {
    let caller = session.as_ref().map(|Extension(session)| session.clone());
    let scope = token.map(|Extension(principal)| principal.scope);
    if !crate::api::has_answer_form_access(&state.flags, scope, caller).await {
        return Ok(crate::ui::answer_form_forbidden());
    }
    let Some(kind) = AnswerKind::from_route_segment(&kind) else {
        return Err(AutumnError::not_found_msg(format!(
            "no agent answer kind '{kind}'"
        )));
    };
    let raw_payload = form.payload.as_deref().unwrap_or("").trim().to_owned();
    let caller_key = form
        .idempotency_key
        .as_deref()
        .map(str::trim)
        .filter(|key| !key.is_empty())
        .map(str::to_owned);
    let mut headers = headers;
    headers.insert(HEADER_SOURCE, HeaderValue::from_static(SOURCE_UI));
    let request = FormAnswer {
        kind,
        execution_id: id.clone(),
        signal_name: form.signal_name.clone(),
        caller_key: caller_key.clone(),
        payload: crate::ui::answer_form_payload(&raw_payload),
    };
    let response = answer_from_form(&state, &headers, request).await;
    let status = response.status();
    let body = axum::body::to_bytes(response.into_body(), usize::MAX)
        .await
        .ok()
        .and_then(|bytes| serde_json::from_slice::<Value>(&bytes).ok())
        .unwrap_or(Value::Null);
    if status.is_success() {
        let delivered = body
            .get("signal_delivered")
            .and_then(Value::as_bool)
            .unwrap_or(true);
        let message = if delivered {
            format!("Answer '{}' delivered", form.signal_name)
        } else {
            format!(
                "Answer '{}' was already delivered under this key",
                form.signal_name
            )
        };
        let target = format!("../../../workflows/{id}?flash={}", url_encode(&message));
        return Ok(Redirect::to(&target).into_response());
    }
    let error = crate::ui::answer_refusal_message(status, &body);
    let exec = parse_exec(&id)?;
    let echo = WorkflowActionEcho {
        answer_error: Some(error.clone()),
        answer_signal_name: Some(form.signal_name.clone()),
        answer_payload: Some(raw_payload),
        answer_key: caller_key,
        action_base: Some("../.."),
        ..WorkflowActionEcho::default()
    };
    let shown = RunPage {
        exec,
        after: None,
        route: crate::ui::ANSWER_UI_ROUTE,
        up: "../../",
        base: Some("../.."),
    };
    refused_page(&state, &headers, session, &shown, (&error, &echo)).await
}
