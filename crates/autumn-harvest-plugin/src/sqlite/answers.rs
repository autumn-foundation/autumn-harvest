//! The agent answer routes on the SQLite backend (issue #2972).
//!
//! The generic signal ingresses refuse a name under a reserved prefix. So
//! without these routes, a SQLite app could answer an agent wait only from
//! in-process Rust. They serve the Postgres paths, checks and bodies:
//!
//! - Each kind has an id route and a by-id route. The kind is a literal
//!   path segment, so a custom role can name the routes of one kind only.
//! - Each route takes `require_harvest_admin` as a route layer, as the
//!   SQLite admin reads do.
//! - A name under a prefix of another kind, or an unreserved name, gets
//!   `400` with `answer_kind_mismatch`.
//! - A payload that does not decode as the answer type gets `400` with
//!   `undecodable_answer`, and no signal goes in. The route delivers the
//!   decoded form.
//! - The route stores a caller key under `agent_answer:`. No generic
//!   ingress accepts a key under that prefix, so a forger cannot claim it.
//!
//! Each request writes one `workflow.agent_answer` row to the audit store
//! of the file. The row names the actor. Its route holds the decoded signal
//! name in place of the `{signal_name}` placeholder.

use autumn_harvest::audit::{OP_WORKFLOW_AGENT_ANSWER, STATUS_FAILED, STATUS_SUCCEEDED};
use autumn_harvest::models::NewAuditRecord;
use autumn_harvest_agent::AnswerKind;
use autumn_web::error::AutumnError;
use autumn_web::reexports::axum;
use axum::Router;
use axum::body::Bytes;
use axum::extract::{Path, RawQuery, State};
use axum::http::HeaderMap;
use axum::middleware;
use axum::response::{IntoResponse, Response};
use axum::routing::post;
use serde::Deserialize;
use serde_json::Value;

use super::api::{
    ApiState, ByIdSignal, Caller, audit_route, deliver_by_key, deliver_to_exec, parse_exec,
    raw_idempotency_key,
};
use crate::api::{
    ANSWER_KIND_MISMATCH, AnswerRouteForm, HarvestApiState, INVALID_IDEMPOTENCY_KEY, RefusalAudit,
    UNDECODABLE_ANSWER, agent_answer_idempotency_key, answer_route, audit_refusal, audited_route,
    bad_answer, decode_answer_payload, refuse_answer_kind,
};

/// The answer routes. Each takes the answer grant as a route layer.
pub(super) fn routes(flags: &HarvestApiState) -> Router<ApiState> {
    let admin = middleware::from_fn_with_state(flags.clone(), crate::api::require_harvest_admin);
    Router::new()
        .route(
            "/workflows/{id}/agent-answers/approval/{signal_name}",
            post(approval).route_layer(admin.clone()),
        )
        .route(
            "/workflows/{id}/agent-answers/authorization/{signal_name}",
            post(authorization).route_layer(admin.clone()),
        )
        .route(
            "/workflows/by-id/{workflow_name}/{workflow_id}/agent-answers/approval/{signal_name}",
            post(approval_by_id).route_layer(admin.clone()),
        )
        .route(
            "/workflows/by-id/{workflow_name}/{workflow_id}/agent-answers/authorization/{signal_name}",
            post(authorization_by_id).route_layer(admin.clone()),
        )
        .route(
            "/workflows/{id}/agent-answers/demotion/{signal_name}",
            post(demotion).route_layer(admin.clone()),
        )
        .route(
            "/workflows/by-id/{workflow_name}/{workflow_id}/agent-answers/demotion/{signal_name}",
            post(demotion_by_id).route_layer(admin.clone()),
        )
        .route(
            "/workflows/{id}/agent-answers/reconcile/{signal_name}",
            post(reconcile).route_layer(admin.clone()),
        )
        .route(
            "/workflows/by-id/{workflow_name}/{workflow_id}/agent-answers/reconcile/{signal_name}",
            post(reconcile_by_id).route_layer(admin.clone()),
        )
        .route(
            "/workflows/{id}/agent-answers/undo/{signal_name}",
            post(undo).route_layer(admin.clone()),
        )
        .route(
            "/workflows/by-id/{workflow_name}/{workflow_id}/agent-answers/undo/{signal_name}",
            post(undo_by_id).route_layer(admin),
        )
}

// Each handler names its segments. A tenant route also carries `{tenant}`,
// which a tuple extractor would count as one more segment.

#[derive(Deserialize)]
struct AnswerParams {
    id: String,
    signal_name: String,
}

#[derive(Deserialize)]
struct ByIdAnswerParams {
    workflow_name: String,
    workflow_id: String,
    signal_name: String,
}

/// The run that one answer request names.
enum Target {
    /// The execution id as the caller sent it.
    Execution(String),
    /// The workflow name and the business id.
    BusinessId {
        workflow_name: String,
        workflow_id: String,
    },
}

impl Target {
    const fn form(&self) -> AnswerRouteForm {
        match self {
            Self::Execution(_) => AnswerRouteForm::Execution,
            Self::BusinessId { .. } => AnswerRouteForm::BusinessId,
        }
    }

    /// The audit target id: the execution id, or `{workflow_name}/{workflow_id}`.
    fn audit_id(&self) -> String {
        match self {
            Self::Execution(id) => id.clone(),
            Self::BusinessId {
                workflow_name,
                workflow_id,
            } => format!("{workflow_name}/{workflow_id}"),
        }
    }
}

/// One answer request, after the extractors ran.
struct Request {
    kind: AnswerKind,
    target: Target,
    signal_name: String,
    raw_query: Option<String>,
    headers: HeaderMap,
    body: Bytes,
}

/// `POST /workflows/{id}/agent-answers/approval/{signal_name}`.
async fn approval(
    State(state): State<ApiState>,
    Path(AnswerParams { id, signal_name }): Path<AnswerParams>,
    RawQuery(raw_query): RawQuery,
    headers: HeaderMap,
    body: Bytes,
) -> Response {
    let request = Request {
        kind: AnswerKind::Approval,
        target: Target::Execution(id),
        signal_name,
        raw_query,
        headers,
        body,
    };
    answer(&state, request).await
}

/// `POST /workflows/{id}/agent-answers/authorization/{signal_name}`.
async fn authorization(
    State(state): State<ApiState>,
    Path(AnswerParams { id, signal_name }): Path<AnswerParams>,
    RawQuery(raw_query): RawQuery,
    headers: HeaderMap,
    body: Bytes,
) -> Response {
    let request = Request {
        kind: AnswerKind::Authorization,
        target: Target::Execution(id),
        signal_name,
        raw_query,
        headers,
        body,
    };
    answer(&state, request).await
}

/// `POST /workflows/by-id/{workflow_name}/{workflow_id}/agent-answers/approval/{signal_name}`.
async fn approval_by_id(
    State(state): State<ApiState>,
    Path(params): Path<ByIdAnswerParams>,
    RawQuery(raw_query): RawQuery,
    headers: HeaderMap,
    body: Bytes,
) -> Response {
    let request = Request {
        kind: AnswerKind::Approval,
        target: Target::BusinessId {
            workflow_name: params.workflow_name,
            workflow_id: params.workflow_id,
        },
        signal_name: params.signal_name,
        raw_query,
        headers,
        body,
    };
    answer(&state, request).await
}

/// `POST /workflows/by-id/{workflow_name}/{workflow_id}/agent-answers/authorization/{signal_name}`.
async fn authorization_by_id(
    State(state): State<ApiState>,
    Path(params): Path<ByIdAnswerParams>,
    RawQuery(raw_query): RawQuery,
    headers: HeaderMap,
    body: Bytes,
) -> Response {
    let request = Request {
        kind: AnswerKind::Authorization,
        target: Target::BusinessId {
            workflow_name: params.workflow_name,
            workflow_id: params.workflow_id,
        },
        signal_name: params.signal_name,
        raw_query,
        headers,
        body,
    };
    answer(&state, request).await
}

/// `POST /workflows/{id}/agent-answers/demotion/{signal_name}`.
async fn demotion(
    State(state): State<ApiState>,
    Path(AnswerParams { id, signal_name }): Path<AnswerParams>,
    RawQuery(raw_query): RawQuery,
    headers: HeaderMap,
    body: Bytes,
) -> Response {
    let request = Request {
        kind: AnswerKind::Demotion,
        target: Target::Execution(id),
        signal_name,
        raw_query,
        headers,
        body,
    };
    answer(&state, request).await
}

/// `POST /workflows/by-id/{workflow_name}/{workflow_id}/agent-answers/demotion/{signal_name}`.
async fn demotion_by_id(
    State(state): State<ApiState>,
    Path(params): Path<ByIdAnswerParams>,
    RawQuery(raw_query): RawQuery,
    headers: HeaderMap,
    body: Bytes,
) -> Response {
    let request = Request {
        kind: AnswerKind::Demotion,
        target: Target::BusinessId {
            workflow_name: params.workflow_name,
            workflow_id: params.workflow_id,
        },
        signal_name: params.signal_name,
        raw_query,
        headers,
        body,
    };
    answer(&state, request).await
}

/// `POST /workflows/{id}/agent-answers/reconcile/{signal_name}` (issue #3029).
async fn reconcile(
    State(state): State<ApiState>,
    Path(AnswerParams { id, signal_name }): Path<AnswerParams>,
    RawQuery(raw_query): RawQuery,
    headers: HeaderMap,
    body: Bytes,
) -> Response {
    let request = Request {
        kind: AnswerKind::Reconcile,
        target: Target::Execution(id),
        signal_name,
        raw_query,
        headers,
        body,
    };
    answer(&state, request).await
}

/// `POST /workflows/by-id/{workflow_name}/{workflow_id}/agent-answers/reconcile/{signal_name}`.
async fn reconcile_by_id(
    State(state): State<ApiState>,
    Path(params): Path<ByIdAnswerParams>,
    RawQuery(raw_query): RawQuery,
    headers: HeaderMap,
    body: Bytes,
) -> Response {
    let request = Request {
        kind: AnswerKind::Reconcile,
        target: Target::BusinessId {
            workflow_name: params.workflow_name,
            workflow_id: params.workflow_id,
        },
        signal_name: params.signal_name,
        raw_query,
        headers,
        body,
    };
    answer(&state, request).await
}

/// `POST /workflows/{id}/agent-answers/undo/{signal_name}` (issue #3045).
async fn undo(
    State(state): State<ApiState>,
    Path(AnswerParams { id, signal_name }): Path<AnswerParams>,
    RawQuery(raw_query): RawQuery,
    headers: HeaderMap,
    body: Bytes,
) -> Response {
    let request = Request {
        kind: AnswerKind::Undo,
        target: Target::Execution(id),
        signal_name,
        raw_query,
        headers,
        body,
    };
    answer(&state, request).await
}

/// `POST /workflows/by-id/{workflow_name}/{workflow_id}/agent-answers/undo/{signal_name}`.
async fn undo_by_id(
    State(state): State<ApiState>,
    Path(params): Path<ByIdAnswerParams>,
    RawQuery(raw_query): RawQuery,
    headers: HeaderMap,
    body: Bytes,
) -> Response {
    let request = Request {
        kind: AnswerKind::Undo,
        target: Target::BusinessId {
            workflow_name: params.workflow_name,
            workflow_id: params.workflow_id,
        },
        signal_name: params.signal_name,
        raw_query,
        headers,
        body,
    };
    answer(&state, request).await
}

/// The payload of `kind` in its decoded form, or the `400` of a body that
/// is not an answer of `kind`. A demotion clear, a reconcile answer and an
/// undo request record `actor`.
fn decode_body(kind: AnswerKind, body: &Bytes, actor: &str) -> Result<Value, Box<Response>> {
    let payload: Value = serde_json::from_slice(body).map_err(|error| {
        let message = format!("the body is not JSON: {error}");
        Box::new(bad_answer(kind, UNDECODABLE_ANSWER, &message))
    })?;
    decode_answer_payload(kind, payload, actor)
}

/// Write the one audit row of a request that reached the delivery.
///
/// `error` is the text of a refused delivery. Best effort, as each SQLite
/// audit row is.
async fn audit_delivery(state: &ApiState, audit: &RefusalAudit<'_>, error: Option<&str>) {
    let Some(store) = state.flags.auth_store() else {
        return;
    };
    let record = NewAuditRecord {
        status: if error.is_some() {
            STATUS_FAILED
        } else {
            STATUS_SUCCEEDED
        },
        error_summary: error,
        ..audit.record("")
    };
    let written = match store.session().await {
        Ok(mut session) => session.insert_audit(&record).await,
        Err(error) => Err(error),
    };
    if let Err(error) = written {
        tracing::warn!(%error, "the audit row of an agent answer was not written");
    }
}

/// Check, decode and deliver one answer. The checks and their order are
/// those of the Postgres answer routes.
async fn answer(state: &ApiState, request: Request) -> Response {
    let Request {
        kind,
        target,
        signal_name,
        raw_query,
        headers,
        body,
    } = request;
    let caller = Caller::of(&headers, state);
    let template = answer_route(kind, target.form());
    let route = audit_route(state, &audited_route(template, &signal_name));
    let target_id = target.audit_id();
    let key = raw_idempotency_key(&headers, raw_query.as_deref());
    let key_text = key.as_ref().ok().cloned().flatten();
    let audit = RefusalAudit {
        idempotency_key: key_text.as_deref(),
        ..caller.refusal(OP_WORKFLOW_AGENT_ANSWER, Some(&target_id), &route)
    };

    // The name is the decoded path segment.
    if let Some(response) = refuse_answer_kind(kind, &signal_name) {
        audit_refusal(&state.flags, &audit, ANSWER_KIND_MISMATCH).await;
        return response;
    }
    let caller_key = match key {
        Ok(key) => key,
        Err(error) => {
            audit_refusal(&state.flags, &audit, INVALID_IDEMPOTENCY_KEY).await;
            return error.into_response();
        }
    };
    let payload = match decode_body(kind, &body, &caller.actor) {
        Ok(payload) => payload,
        Err(response) => {
            audit_refusal(&state.flags, &audit, UNDECODABLE_ANSWER).await;
            return *response;
        }
    };

    // Signal dedupe ignores the signal name. The stored key holds the name,
    // so two answers with one caller key never collide.
    let stored_key = caller_key
        .as_deref()
        .map(|key| agent_answer_idempotency_key(&signal_name, key));
    let (response, error) = match deliver(state, &target, &signal_name, payload, stored_key).await {
        Ok(delivered) => delivered,
        Err(error) => {
            let text = error.to_string();
            (error.into_response(), Some(text))
        }
    };
    audit_delivery(state, &audit, error.as_deref()).await;
    response
}

/// Deliver one checked answer to its target.
async fn deliver(
    state: &ApiState,
    target: &Target,
    signal_name: &str,
    payload: Value,
    key: Option<String>,
) -> Result<(Response, Option<String>), AutumnError> {
    let handle = state.handle()?;
    match target {
        Target::Execution(id) => {
            let exec = parse_exec(id)?;
            Ok(deliver_to_exec(&handle, exec, signal_name, payload, key).await)
        }
        Target::BusinessId {
            workflow_name,
            workflow_id,
        } => {
            let signal = ByIdSignal {
                workflow_name,
                workflow_id,
                signal_name,
                payload,
                key,
            };
            Ok(deliver_by_key(&handle, signal).await)
        }
    }
}
