//! Operator actions on one workflow: cancel, terminate, pause, resume, signal, reset and update.

use super::common::url_encode;
use super::forms::WorkflowActionEcho;
use super::forms::WorkflowAnswerForm;
use super::forms::WorkflowCancelForm;
use super::forms::WorkflowPauseForm;
use super::forms::WorkflowResetForm;
use super::forms::WorkflowSignalForm;
use super::forms::WorkflowTerminateForm;
use super::forms::WorkflowTriggerUpdateForm;
use super::workflow_detail::render_workflow_detail_page;
use crate::api::HarvestApiState;
use crate::api::db_conn_for_execution;
use crate::api::has_answer_form_access;
use crate::api::parse_execution_id;
use crate::api::{AnswerCaller, ExecutionAnswer, answer_execution, audit_context};
use crate::api::{AnswerRouteForm, RESERVED_SIGNAL_NAMESPACE, ReservedSignal};
use autumn_harvest::audit::OP_WORKFLOW_CANCEL;
use autumn_harvest::audit::OP_WORKFLOW_PAUSE;
use autumn_harvest::audit::OP_WORKFLOW_RESET;
use autumn_harvest::audit::OP_WORKFLOW_RESUME;
use autumn_harvest::audit::OP_WORKFLOW_SIGNAL;
use autumn_harvest::audit::OP_WORKFLOW_TERMINATE;
use autumn_harvest::audit::SOURCE_UI;
use autumn_harvest::audit::STATUS_FAILED;
use autumn_harvest::audit::STATUS_SUCCEEDED;
use autumn_harvest::audit::TARGET_WORKFLOW;
use autumn_harvest::audit::insert_audit;
use autumn_harvest::cancel_workflow_execution;
use autumn_harvest::models::NewAuditRecord;
use autumn_harvest::pause_workflow_execution;
use autumn_harvest::reset::ResetSignalReapplyPolicy;
use autumn_harvest::reset::WorkflowResetRequest;
use autumn_harvest::reset::reset_workflow_execution;
use autumn_harvest::resume_workflow_execution;
use autumn_harvest::signal::send_signal_with_codecs;
use autumn_harvest::store::admit_update_event_with_codecs;
use autumn_harvest::terminate_workflow_execution;
use autumn_harvest::types::UpdateId;
use autumn_harvest_agent::AnswerKind;
use autumn_web::error::AutumnError;
use autumn_web::extract::Path;
use autumn_web::reexports::axum;
use autumn_web::session::Session;
use axum::Extension;
use axum::Form;
use axum::response::IntoResponse as _;
use tracing::warn;

// ---------------------------------------------------------------------------
// Workflow UI action handlers
// ---------------------------------------------------------------------------

pub(super) async fn cancel_workflow_ui(
    Extension(api_state): Extension<HarvestApiState>,
    headers: axum::http::HeaderMap,
    Path(id): Path<String>,
    Form(form): Form<WorkflowCancelForm>,
) -> Result<axum::response::Response, AutumnError> {
    let exec_id = parse_execution_id(&id)?;
    let mut conn = db_conn_for_execution(&api_state, exec_id).await?;
    let actor = api_state.extract_actor(&headers);
    let exec_id_str = exec_id.as_uuid().to_string();
    let reason = form.reason.as_deref().unwrap_or("").trim().to_string();

    let metrics_ref = crate::api::metrics_recorder_or_noop(&api_state);
    let cancel_result =
        cancel_workflow_execution(&mut conn, exec_id, &reason, metrics_ref.as_ref()).await;
    let (status, error_summary, flash) = action_outcome(
        cancel_result
            .as_ref()
            .map(|cancelled| cancel_flash_message(cancelled.deferred))
            .map_err(ToString::to_string),
        "Cancel failed",
    );
    let _ = insert_audit(
        &mut conn,
        &NewAuditRecord {
            actor: &actor,
            operation: OP_WORKFLOW_CANCEL,
            target_type: TARGET_WORKFLOW,
            target_id: Some(&exec_id_str),
            route_or_command: "POST /workflows/{id}/cancel",
            request_id: None,
            idempotency_key: None,
            status,
            error_summary: error_summary.as_deref(),
            shard_id: None,
            source: SOURCE_UI,
        },
    )
    .await;

    Ok(workflow_redirect(&id, &flash))
}

/// Force-terminate a single workflow execution from the detail page (issue #788).
///
/// Mirrors [`cancel_workflow_ui`] exactly: same shard resolution, actor
/// extraction, metrics fallback, audit plumbing, and detail-page redirect. It
/// delegates to the forceful [`terminate_workflow_execution`] core path (#504)
/// and records the `OP_WORKFLOW_TERMINATE` audit op.
pub(super) async fn terminate_workflow_ui(
    Extension(api_state): Extension<HarvestApiState>,
    headers: axum::http::HeaderMap,
    Path(id): Path<String>,
    Form(form): Form<WorkflowTerminateForm>,
) -> Result<axum::response::Response, AutumnError> {
    let exec_id = parse_execution_id(&id)?;
    let mut conn = db_conn_for_execution(&api_state, exec_id).await?;
    let actor = api_state.extract_actor(&headers);
    let exec_id_str = exec_id.as_uuid().to_string();
    let reason = form.reason.as_deref().unwrap_or("").trim().to_string();

    let metrics_ref = crate::api::metrics_recorder_or_noop(&api_state);
    let terminate_result =
        terminate_workflow_execution(&mut conn, exec_id, &reason, metrics_ref.as_ref()).await;
    let (status, error_summary, flash) = action_outcome(
        terminate_result
            .as_ref()
            .map(|r| terminate_flash_message(r.newly_cancelled))
            .map_err(ToString::to_string),
        "Terminate failed",
    );
    if let Err(audit_err) = insert_audit(
        &mut conn,
        &NewAuditRecord {
            actor: &actor,
            operation: OP_WORKFLOW_TERMINATE,
            target_type: TARGET_WORKFLOW,
            target_id: Some(&exec_id_str),
            route_or_command: "POST /workflows/{id}/terminate",
            request_id: None,
            idempotency_key: None,
            status,
            error_summary: error_summary.as_deref(),
            shard_id: None,
            source: SOURCE_UI,
        },
    )
    .await
    {
        warn!(
            error = %audit_err,
            exec_id = %exec_id_str,
            "audit insert failed for workflow.terminate"
        );
    }

    Ok(workflow_redirect(&id, &flash))
}

/// The audit status, the error summary and the encoded flash of one
/// workflow action.
///
/// `result` holds the flash of a success, or the error text of a failure.
/// `failed` starts the flash of a failure, such as `Cancel failed`.
pub fn action_outcome(
    result: Result<&str, String>,
    failed: &str,
) -> (&'static str, Option<String>, String) {
    match result {
        Ok(flash) => (STATUS_SUCCEEDED, None, url_encode(flash)),
        Err(msg) => {
            let flash = url_encode(&format!("{failed}: {msg}"));
            (STATUS_FAILED, Some(msg), flash)
        }
    }
}

/// The redirect of a workflow action to the run page of `id`, with the
/// encoded `flash`.
pub fn workflow_redirect(id: &str, flash: &str) -> axum::response::Response {
    let redirect_url = format!("../../workflows/{id}?flash={flash}");
    axum::response::Redirect::to(&redirect_url).into_response()
}

/// Flash text for the cancel action. A deferred cancel waits for an open
/// non-cancellable block.
pub const fn cancel_flash_message(deferred: bool) -> &'static str {
    if deferred {
        "Cancel deferred until the open non-cancellable block closes"
    } else {
        "Workflow cancelled"
    }
}

/// Flash text for the terminate action. A run that was terminal already
/// does not change.
pub const fn terminate_flash_message(newly_terminated: bool) -> &'static str {
    if newly_terminated {
        "Workflow terminated"
    } else {
        "Workflow was already terminal — no change made"
    }
}

/// Flash text for the pause action (issue #609). An idempotent repeat
/// (`newly_paused: false`) is called out so the operator is not misled into
/// thinking their click performed the transition.
pub const fn pause_flash_message(newly_paused: bool) -> &'static str {
    if newly_paused {
        "Workflow paused"
    } else {
        "Workflow was already paused"
    }
}

/// Flash text for the resume action. Since issue #609, resuming a non-paused
/// run is a success no-op (`newly_resumed: false`). The flash must say so
/// rather than claim a resume happened.
pub const fn resume_flash_message(newly_resumed: bool) -> &'static str {
    if newly_resumed {
        "Workflow resumed"
    } else {
        "Workflow was not paused; nothing to resume"
    }
}

pub(super) async fn pause_workflow_ui(
    Extension(api_state): Extension<HarvestApiState>,
    headers: axum::http::HeaderMap,
    Path(id): Path<String>,
    Form(form): Form<WorkflowPauseForm>,
) -> Result<axum::response::Response, AutumnError> {
    let exec_id = parse_execution_id(&id)?;
    let mut conn = db_conn_for_execution(&api_state, exec_id).await?;
    let actor = api_state.extract_actor(&headers);
    let exec_id_str = exec_id.as_uuid().to_string();
    let reason = form
        .reason
        .as_deref()
        .map(str::trim)
        .filter(|r| !r.is_empty());

    let metrics_ref = crate::api::metrics_recorder_or_noop(&api_state);
    let result =
        pause_workflow_execution(&mut conn, exec_id, reason, &actor, metrics_ref.as_ref()).await;
    let (status, error_summary, flash) = action_outcome(
        result
            .as_ref()
            .map(|paused| pause_flash_message(paused.newly_paused))
            .map_err(ToString::to_string),
        "Pause failed",
    );
    let _ = insert_audit(
        &mut conn,
        &NewAuditRecord {
            actor: &actor,
            operation: OP_WORKFLOW_PAUSE,
            target_type: TARGET_WORKFLOW,
            target_id: Some(&exec_id_str),
            route_or_command: "POST /workflows/{id}/pause",
            request_id: None,
            idempotency_key: None,
            status,
            error_summary: error_summary.as_deref(),
            shard_id: None,
            source: SOURCE_UI,
        },
    )
    .await;

    Ok(workflow_redirect(&id, &flash))
}

pub(super) async fn resume_workflow_ui(
    Extension(api_state): Extension<HarvestApiState>,
    headers: axum::http::HeaderMap,
    Path(id): Path<String>,
) -> Result<axum::response::Response, AutumnError> {
    let exec_id = parse_execution_id(&id)?;
    let mut conn = db_conn_for_execution(&api_state, exec_id).await?;
    let actor = api_state.extract_actor(&headers);
    let exec_id_str = exec_id.as_uuid().to_string();

    let metrics_ref = crate::api::metrics_recorder_or_noop(&api_state);
    let result = resume_workflow_execution(&mut conn, exec_id, &actor, metrics_ref.as_ref()).await;
    let (status, error_summary, flash) = action_outcome(
        result
            .as_ref()
            .map(|resumed| resume_flash_message(resumed.newly_resumed))
            .map_err(ToString::to_string),
        "Resume failed",
    );
    let _ = insert_audit(
        &mut conn,
        &NewAuditRecord {
            actor: &actor,
            operation: OP_WORKFLOW_RESUME,
            target_type: TARGET_WORKFLOW,
            target_id: Some(&exec_id_str),
            route_or_command: "POST /workflows/{id}/resume",
            request_id: None,
            idempotency_key: None,
            status,
            error_summary: error_summary.as_deref(),
            shard_id: None,
            source: SOURCE_UI,
        },
    )
    .await;

    Ok(workflow_redirect(&id, &flash))
}

// One linear form handler: refusal, payload checks, delivery, audit and render. A split would only
// move the lines.
#[allow(clippy::too_many_lines)]
pub(super) async fn signal_workflow_ui(
    Extension(api_state): Extension<HarvestApiState>,
    headers: axum::http::HeaderMap,
    Path(id): Path<String>,
    maybe_session: Option<Extension<Session>>,
    Form(form): Form<WorkflowSignalForm>,
) -> Result<axum::response::Response, AutumnError> {
    let exec_id = parse_execution_id(&id)?;
    let mut conn = db_conn_for_execution(&api_state, exec_id).await?;
    let actor = api_state.extract_actor(&headers);
    let exec_id_str = exec_id.as_uuid().to_string();

    let payload_str = form.payload.as_deref().unwrap_or("").trim();
    let payload_result: Result<serde_json::Value, String> = if payload_str.is_empty() {
        Ok(serde_json::Value::Null)
    } else {
        serde_json::from_str(payload_str).map_err(|e| format!("Invalid JSON payload: {e}"))
    };
    // A reserved name answers an agent wait, so this form never sends one (issue #2972). The
    // check runs on the decoded form field, before any delivery. The audit row keeps the error
    // code, and the page shows the message, which names the answer route.
    let reserved = ReservedSignal::check(&form.signal_name, AnswerRouteForm::Execution);
    let mut shown_error: Option<String> = None;
    let (status, error_summary, flash) = match (reserved, payload_result) {
        (Some(refusal), _) => {
            let msg = refusal.message();
            shown_error = Some(msg.clone());
            (
                STATUS_FAILED,
                Some(RESERVED_SIGNAL_NAMESPACE.to_owned()),
                url_encode(&msg),
            )
        }
        (None, Err(e)) => (STATUS_FAILED, Some(e.clone()), url_encode(&e)),
        (None, Ok(payload_json)) => {
            let cap = api_state
                .runtime()
                .ok()
                .map_or(0, |r| r.registry().max_signal_payload_bytes);
            let observed = serde_json::to_string(&payload_json).map_or(0, |s| s.len() as u64);
            if cap > 0 && observed > cap {
                let msg = format!(
                    "signal payload too large: {observed} bytes exceeds cap of {cap} bytes"
                );
                (STATUS_FAILED, Some(msg.clone()), url_encode(&msg))
            } else {
                let codecs = api_state.payload_codecs();
                match send_signal_with_codecs(
                    &mut conn,
                    exec_id,
                    &form.signal_name,
                    payload_json,
                    &codecs,
                )
                .await
                {
                    Ok(()) => (
                        STATUS_SUCCEEDED,
                        None,
                        url_encode(&format!("Signal '{}' sent", form.signal_name)),
                    ),
                    Err(e) => {
                        let msg = e.to_string();
                        (
                            STATUS_FAILED,
                            Some(msg.clone()),
                            url_encode(&format!("Signal failed: {msg}")),
                        )
                    }
                }
            }
        }
    };
    let _ = insert_audit(
        &mut conn,
        &NewAuditRecord {
            actor: &actor,
            operation: OP_WORKFLOW_SIGNAL,
            target_type: TARGET_WORKFLOW,
            target_id: Some(&exec_id_str),
            route_or_command: "POST /workflows/{id}/signal",
            request_id: None,
            idempotency_key: None,
            status,
            error_summary: error_summary.as_deref(),
            shard_id: None,
            source: SOURCE_UI,
        },
    )
    .await;

    // On failure, render this page directly with the entered signal name
    // and payload pre-filled (issue #1687 review). It does not redirect
    // with them in the query string. A signal payload can carry credentials
    // or other workflow data. A redirect would put it in browser history,
    // in proxy/server access logs, and in the same-origin referrer. A
    // large payload could also push the URL past a typical request-line
    // limit. `conn` is dropped first: the render acquires its own
    // connection, and holding two at once can deadlock a pool-size-one
    // shard.
    let Some(error) = shown_error.or(error_summary) else {
        drop(conn);
        let redirect_url = format!("../../workflows/{id}?flash={flash}");
        return Ok(axum::response::Redirect::to(&redirect_url).into_response());
    };
    drop(conn);
    let echo = WorkflowActionEcho {
        signal_error: Some(error.clone()),
        signal_name: Some(form.signal_name.clone()),
        signal_payload: Some(payload_str.to_string()),
        ..Default::default()
    };
    let markup = render_workflow_detail_page(
        &api_state,
        &id,
        None,
        None,
        None,
        Some(&error),
        echo,
        true,
        "POST /workflows/{id}/signal",
        &headers,
        maybe_session,
    )
    .await?;
    Ok(markup.into_response())
}

/// The route of the Vantage answer form, for the payload-decode audit of a
/// re-rendered page.
pub const ANSWER_UI_ROUTE: &str = "POST /ui/workflows/{id}/agent-answers/{kind}";

/// The payload of the answer form, or the message of a payload that is not
/// JSON. An empty payload is an error, because each answer type needs a field.
pub fn answer_form_payload(raw: &str) -> Result<serde_json::Value, String> {
    if raw.is_empty() {
        return Err("the answer is empty: give it as a JSON object".to_owned());
    }
    serde_json::from_str(raw).map_err(|error| format!("the answer is not JSON: {error}"))
}

/// The message of a refused answer: the `error` text of the answer route,
/// or the `detail` text of a problem body.
pub fn answer_refusal_message(status: axum::http::StatusCode, body: &serde_json::Value) -> String {
    ["error", "detail"]
        .into_iter()
        .find_map(|field| body.get(field).and_then(serde_json::Value::as_str))
        .map_or_else(|| format!("the answer failed: {status}"), str::to_owned)
}

/// `POST /ui/workflows/{id}/agent-answers/{kind}`: the Vantage answer form
/// of an agent wait (issue #2972).
///
/// The route takes the `require_harvest_admin` route layer, as the terminate
/// form does. The handler sends the form through `answer_execution`, the
/// shared path of the API answer routes. So the kind check, the payload
/// decode, the key transform and the audit row are the same. The audit row
/// has the source `ui`.
///
/// A delivery redirects with a flash. A refusal renders the page with the
/// typed values, so the answer never goes into a URL.
pub(super) async fn answer_workflow_ui(
    Extension(api_state): Extension<HarvestApiState>,
    headers: axum::http::HeaderMap,
    Path((id, kind)): Path<(String, String)>,
    maybe_session: Option<Extension<Session>>,
    token: Option<Extension<crate::api_token::TokenPrincipal>>,
    Form(form): Form<WorkflowAnswerForm>,
) -> Result<axum::response::Response, AutumnError> {
    // The route layer admits each token or role principal. The answer grant
    // needs the admin scope, so the handler checks it again.
    let session = maybe_session.as_ref().map(|Extension(s)| s.clone());
    let token_scope = token.map(|Extension(principal)| principal.scope);
    if !has_answer_form_access(&api_state, token_scope, session).await {
        return Ok(answer_form_forbidden());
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
    let (actor, _source, request_id) = audit_context(&headers, &api_state);
    let caller = AnswerCaller {
        actor,
        source: SOURCE_UI.to_owned(),
        request_id,
    };
    let request = ExecutionAnswer {
        kind,
        execution_id: id.clone(),
        signal_name: form.signal_name.clone(),
        caller_key: caller_key.clone(),
        payload: answer_form_payload(&raw_payload),
    };
    let response = answer_execution(&api_state, request, &caller).await;
    let status = response.status();
    let body = axum::body::to_bytes(response.into_body(), usize::MAX)
        .await
        .ok()
        .and_then(|bytes| serde_json::from_slice::<serde_json::Value>(&bytes).ok())
        .unwrap_or(serde_json::Value::Null);

    if status.is_success() {
        let delivered = body
            .get("signal_delivered")
            .and_then(serde_json::Value::as_bool)
            .unwrap_or(true);
        let message = if delivered {
            format!("Answer '{}' delivered", form.signal_name)
        } else {
            format!(
                "Answer '{}' was already delivered under this key",
                form.signal_name
            )
        };
        let redirect_url = format!("../../../workflows/{id}?flash={}", url_encode(&message));
        return Ok(axum::response::Redirect::to(&redirect_url).into_response());
    }

    // A refusal renders this page directly, with status 200 as the signal
    // form does. A redirect would put the answer in the URL.
    let error = answer_refusal_message(status, &body);
    let echo = WorkflowActionEcho {
        answer_error: Some(error.clone()),
        answer_signal_name: Some(form.signal_name.clone()),
        answer_payload: Some(raw_payload),
        answer_key: caller_key,
        action_base: Some("../.."),
        ..Default::default()
    };
    let markup = render_workflow_detail_page(
        &api_state,
        &id,
        None,
        None,
        None,
        Some(&error),
        echo,
        true,
        ANSWER_UI_ROUTE,
        &headers,
        maybe_session,
    )
    .await?;
    Ok(markup.into_response())
}

/// The `403` for a caller without the admin grant on the answer form.
pub fn answer_form_forbidden() -> axum::response::Response {
    (
        axum::http::StatusCode::FORBIDDEN,
        axum::Json(serde_json::json!({
            "error": "an agent answer needs the admin scope"
        })),
    )
        .into_response()
}

/// Parse the "Reset to event N" field (1-based, matching the timeline "#"
/// column) from its raw submitted text.
///
/// `WorkflowResetForm` types this field as `String`, not `i64`. axum's
/// `Form` extractor runs `serde` deserialization before the handler body
/// executes. A field typed directly as `i64` therefore rejects the whole
/// request with a bare, unstyled 400 on a non-numeric value. No HTML
/// renders, and the operator's entered reason is never read. That is the
/// same page-abort mechanism #1333/#1378/#1420/#1437 fixed for the list
/// pages' filter fields.
///
/// This form differs from those filters. It is not a filter; it is the
/// runbook's destructive recovery action. Operators use it for a stuck
/// child workflow or a non-determinism failure (`docs/vantage-ui.md`
/// scenarios 3 and 4). Parsing here keeps a malformed value inside the
/// handler. It then renders as the same flash-redirect error
/// `signal_workflow_ui` already produces for an invalid JSON payload.
///
/// Range and existence validation — does this event id exist on this
/// execution — stays downstream in `validate_reset_point`. This function
/// rejects only text that is not a whole number.
pub fn parse_reset_to_event_id(raw: &str) -> Result<i64, String> {
    let trimmed = raw.trim();
    if trimmed.is_empty() {
        return Err("event number is required".to_string());
    }
    trimmed
        .parse::<i64>()
        .map_err(|_| format!("invalid event number '{trimmed}'; expected a whole number"))
}

pub(super) async fn reset_workflow_ui(
    Extension(api_state): Extension<HarvestApiState>,
    headers: axum::http::HeaderMap,
    Path(id): Path<String>,
    maybe_session: Option<Extension<Session>>,
    Form(form): Form<WorkflowResetForm>,
) -> Result<axum::response::Response, AutumnError> {
    let exec_id = parse_execution_id(&id)?;
    let mut conn = db_conn_for_execution(&api_state, exec_id).await?;
    let actor = api_state.extract_actor(&headers);
    let exec_id_str = exec_id.as_uuid().to_string();

    let reason = form
        .reason
        .as_deref()
        .filter(|s| !s.trim().is_empty())
        .unwrap_or("workflow reset requested")
        .to_string();

    // The form shows 1-based event numbers (matching the timeline "#" column).
    // The reset API accepts 0-based event IDs. A malformed value is rejected
    // here, inside the handler, instead of guessing an event number the
    // operator never typed. This mirrors the reject-rather-than-guess rule
    // #1437's bulk-action fix applied to a mutating endpoint.
    let reset_result = match parse_reset_to_event_id(&form.reset_to_event_id) {
        Ok(event_number) => {
            let request = WorkflowResetRequest {
                reset_to_event_id: Some(event_number.saturating_sub(1)),
                reset_point: None,
                reason,
                operator_id: actor.clone(),
                signal_reapply: ResetSignalReapplyPolicy::default(),
                allow_terminal_source: false,
            };
            let runtime = api_state.runtime().ok();
            let registry = runtime.as_ref().map(|r| r.registry().as_ref());
            reset_workflow_execution(&mut conn, exec_id, request, registry)
                .await
                .map_err(|e| e.to_string())
        }
        Err(e) => Err(e),
    };
    let (status, error_summary, flash) = match &reset_result {
        Ok(result) => (
            STATUS_SUCCEEDED,
            None,
            url_encode(&format!(
                "Reset complete — new execution {}",
                result.new_exec_id
            )),
        ),
        Err(msg) => (
            STATUS_FAILED,
            Some(msg.clone()),
            url_encode(&format!("Reset failed: {msg}")),
        ),
    };
    let _ = insert_audit(
        &mut conn,
        &NewAuditRecord {
            actor: &actor,
            operation: OP_WORKFLOW_RESET,
            target_type: TARGET_WORKFLOW,
            target_id: Some(&exec_id_str),
            route_or_command: "POST /workflows/{id}/reset",
            request_id: None,
            idempotency_key: None,
            status,
            error_summary: error_summary.as_deref(),
            shard_id: None,
            source: SOURCE_UI,
        },
    )
    .await;

    // On failure, render this page directly with the entered event number
    // and reason pre-filled (issue #1687 review) — same reasoning as
    // `signal_workflow_ui`.
    let Some(error) = error_summary else {
        drop(conn);
        let redirect_url = format!("../../workflows/{id}?flash={flash}");
        return Ok(axum::response::Redirect::to(&redirect_url).into_response());
    };
    drop(conn);
    let echo = WorkflowActionEcho {
        reset_error: Some(error.clone()),
        reset_event: Some(form.reset_to_event_id.clone()),
        reset_reason: Some(form.reason.clone().unwrap_or_default()),
        ..Default::default()
    };
    let markup = render_workflow_detail_page(
        &api_state,
        &id,
        None,
        None,
        None,
        Some(&error),
        echo,
        true,
        "POST /workflows/{id}/reset",
        &headers,
        maybe_session,
    )
    .await?;
    Ok(markup.into_response())
}

#[allow(clippy::too_many_lines)]
pub(super) async fn trigger_update_ui(
    Extension(api_state): Extension<HarvestApiState>,
    headers: axum::http::HeaderMap,
    Path(id): Path<String>,
    maybe_session: Option<Extension<Session>>,
    Form(form): Form<WorkflowTriggerUpdateForm>,
) -> Result<axum::response::Response, AutumnError> {
    let exec_id = parse_execution_id(&id)?;
    let mut conn = db_conn_for_execution(&api_state, exec_id).await?;
    let actor = api_state.extract_actor(&headers);
    let exec_id_str = exec_id.as_uuid().to_string();

    let payload_str = form.payload.as_deref().unwrap_or("").trim();
    let payload_json: serde_json::Value = if payload_str.is_empty() {
        serde_json::Value::Null
    } else {
        match serde_json::from_str(payload_str) {
            Ok(v) => v,
            Err(e) => {
                let err_msg = format!("Invalid JSON payload: {e}");
                let _ = insert_audit(
                    &mut conn,
                    &NewAuditRecord {
                        actor: &actor,
                        operation: "workflow.update",
                        target_type: TARGET_WORKFLOW,
                        target_id: Some(&exec_id_str),
                        route_or_command: "POST /workflows/{id}/trigger-update",
                        request_id: None,
                        idempotency_key: None,
                        status: STATUS_FAILED,
                        error_summary: Some(&err_msg),
                        shard_id: None,
                        source: SOURCE_UI,
                    },
                )
                .await;
                // Render this page directly with the entered update name
                // and payload pre-filled (issue #1687 review) — same
                // reasoning as `signal_workflow_ui`.
                drop(conn);
                let echo = WorkflowActionEcho {
                    update_error: Some(err_msg.clone()),
                    update_name: Some(form.update_name.clone()),
                    update_payload: Some(payload_str.to_string()),
                    ..Default::default()
                };
                let markup = render_workflow_detail_page(
                    &api_state,
                    &id,
                    None,
                    None,
                    None,
                    Some(&err_msg),
                    echo,
                    true,
                    "POST /workflows/{id}/trigger-update",
                    &headers,
                    maybe_session,
                )
                .await?;
                return Ok(markup.into_response());
            }
        }
    };

    let update_id = UpdateId::new();
    // Resolve the engine recorder (if the runtime is installed) so
    // admit_update_event emits harvest.update.admitted post-commit (issue #684).
    let ui_runtime = api_state.runtime().ok();
    let ui_metrics = ui_runtime
        .as_ref()
        .map(|r| r.registry().telemetry().metrics.as_ref());
    let ui_codecs = api_state.payload_codecs();
    let (status, error_summary, flash) = match admit_update_event_with_codecs(
        &mut conn,
        exec_id,
        update_id,
        form.update_name.clone(),
        payload_json,
        ui_metrics,
        &ui_codecs,
    )
    .await
    {
        Ok(()) => {
            // Wake the workflow task so it picks up the admitted update immediately.
            // Surface any wake failure in the flash so the operator knows to retry.
            let wake_note =
                match autumn_harvest::queue::wake_workflow_task(&mut conn, exec_id).await {
                    Ok(()) => String::new(),
                    Err(e) => format!(" (wake failed: {e})"),
                };
            (
                STATUS_SUCCEEDED,
                None,
                url_encode(&format!(
                    "Update '{}' admitted{}",
                    form.update_name, wake_note
                )),
            )
        }
        Err(e) => {
            let msg = e.to_string();
            (
                STATUS_FAILED,
                Some(msg.clone()),
                url_encode(&format!("Update failed: {msg}")),
            )
        }
    };
    let _ = insert_audit(
        &mut conn,
        &NewAuditRecord {
            actor: &actor,
            operation: "workflow.update",
            target_type: TARGET_WORKFLOW,
            target_id: Some(&exec_id_str),
            route_or_command: "POST /workflows/{id}/trigger-update",
            request_id: None,
            idempotency_key: None,
            status,
            error_summary: error_summary.as_deref(),
            shard_id: None,
            source: SOURCE_UI,
        },
    )
    .await;

    let Some(error) = error_summary else {
        drop(conn);
        let redirect_url = format!("../../workflows/{id}?flash={flash}");
        return Ok(axum::response::Redirect::to(&redirect_url).into_response());
    };
    drop(conn);
    let echo = WorkflowActionEcho {
        update_error: Some(error.clone()),
        update_name: Some(form.update_name.clone()),
        update_payload: Some(payload_str.to_string()),
        ..Default::default()
    };
    let markup = render_workflow_detail_page(
        &api_state,
        &id,
        None,
        None,
        None,
        Some(&error),
        echo,
        true,
        "POST /workflows/{id}/trigger-update",
        &headers,
        maybe_session,
    )
    .await?;
    Ok(markup.into_response())
}
