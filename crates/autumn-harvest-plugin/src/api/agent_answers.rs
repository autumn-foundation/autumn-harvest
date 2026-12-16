//! The agent answer routes (issue #2972).
//!
//! A person answers an agent wait with a signal under a reserved prefix. The
//! generic signal ingresses refuse such a name. So these routes are the only
//! management API routes that deliver one. Each route serves one
//! [`AnswerKind`], and its kind is a literal path segment. So a custom role
//! can name the routes of one kind only.
//!
//! Each route takes `require_admin` as a route layer. The answer grant is
//! the `admin` scope, or a custom role that names the route.
//!
//! A route checks three things before it delivers:
//!
//! - The signal name has a reserved prefix of its own kind. Any other name
//!   gets `400` with the error code [`ANSWER_KIND_MISMATCH`].
//! - The payload decodes as the answer type of its kind. Otherwise it gets
//!   `400` with the error code [`UNDECODABLE_ANSWER`], and no signal goes in.
//! - The caller key is valid. The route stores it under `agent_answer:`, so
//!   no generic ingress can claim it first.
//!
//! Then it calls `deliver_signal`, the inner delivery path of the generic
//! signal route. It never calls the public handler, so that handler has no
//! bypass flag. The by-id form resolves the business id first.
//!
//! Each request that reaches the handler writes one audit row under
//! `workflow.agent_answer`. The row names the actor and the caller key. Its
//! route holds the decoded signal name in place of the `{signal_name}`
//! placeholder, so an operator can find each answer.

use super::audit_list::audit_context;
use super::by_id::{
    audit_by_id_resolution_failure, resolve_workflow_by_business_id, rewrap_by_id_signal_ack,
};
use super::reserved_names::{
    AnswerRouteForm, RefusalAudit, agent_answer_idempotency_key, answer_route, audit_refusal,
};
use super::signal_query::{DeliveryAudit, SignalDelivery, deliver_signal, signal_request_key};
use super::state::HarvestApiState;
use super::workflow_bodies::SignalQuery;
use autumn_harvest::audit::OP_WORKFLOW_AGENT_ANSWER;
use autumn_harvest::types::ExecutionId;
use autumn_harvest_agent::reversibility::UndoRequest;
use autumn_harvest_agent::{
    AnswerKind, Approval, AuthorizationAnswer, ClearTarget, DemotionClear, ReconcileAnswer,
    ReconcileVerdict,
};
use autumn_web::error::AutumnError;
use autumn_web::reexports::axum;
use axum::extract::{Path, Query};
use axum::http::StatusCode;
use axum::response::{IntoResponse as _, Response};
use axum::{Extension, Json};
use serde::Serialize;
use serde::de::DeserializeOwned;
use serde_json::Value;

/// The error code of a signal name that the answer route of a kind refuses.
///
/// The name is unreserved, or it is reserved for another kind.
pub const ANSWER_KIND_MISMATCH: &str = "answer_kind_mismatch";

/// The error code of a payload that does not decode as the answer type.
pub const UNDECODABLE_ANSWER: &str = "undecodable_answer";

/// The error summary of an audit row whose caller key is invalid.
pub const INVALID_IDEMPOTENCY_KEY: &str = "invalid_idempotency_key";

/// The run that one answer request names.
enum AnswerTarget {
    /// The execution id as the caller sent it.
    Execution(String),
    /// The workflow name and the business id.
    BusinessId {
        /// The workflow type.
        workflow_name: String,
        /// The business id.
        workflow_id: String,
    },
}

impl AnswerTarget {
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
struct AnswerRequest {
    kind: AnswerKind,
    target: AnswerTarget,
    signal_name: String,
    /// The caller key, or the error of an invalid key.
    caller_key: Result<Option<String>, AutumnError>,
    /// The payload, or the parse error of a payload that is not JSON.
    payload: Result<Value, String>,
}

/// The audit identity of one answer request.
pub struct AnswerCaller {
    /// The actor of the request.
    pub actor: String,
    /// The audit source, such as `api`, `cli` or `ui`.
    pub source: String,
    /// The correlation id of the request, if any.
    pub request_id: Option<String>,
}

/// One answer to a run by its execution id, from a surface outside the
/// management API, such as the Vantage answer form.
pub struct ExecutionAnswer {
    /// The answer kind of the route.
    pub kind: AnswerKind,
    /// The execution id as the caller sent it.
    pub execution_id: String,
    /// The decoded signal name.
    pub signal_name: String,
    /// The caller key, before the route stores it under `agent_answer:`.
    pub caller_key: Option<String>,
    /// The payload, or the parse error of a payload that is not JSON.
    pub payload: Result<Value, String>,
}

/// `POST /workflows/{id}/agent-answers/approval/{signal_name}`.
///
/// It delivers an [`Approval`] under a `tool_approval:` name.
pub(super) async fn answer_approval(
    Extension(api_state): Extension<HarvestApiState>,
    Path((id, signal_name)): Path<(String, String)>,
    Query(query): Query<SignalQuery>,
    headers: axum::http::HeaderMap,
    Json(payload): Json<Value>,
) -> Response {
    let target = AnswerTarget::Execution(id);
    let request = api_request(
        AnswerKind::Approval,
        target,
        signal_name,
        query,
        &headers,
        payload,
    );
    answer_route_request(&api_state, request, &headers).await
}

/// `POST /workflows/{id}/agent-answers/authorization/{signal_name}`.
///
/// It delivers an [`AuthorizationAnswer`] under a `tool_authorization:` or
/// an `undo_authorization:` name.
pub(super) async fn answer_authorization(
    Extension(api_state): Extension<HarvestApiState>,
    Path((id, signal_name)): Path<(String, String)>,
    Query(query): Query<SignalQuery>,
    headers: axum::http::HeaderMap,
    Json(payload): Json<Value>,
) -> Response {
    let target = AnswerTarget::Execution(id);
    let request = api_request(
        AnswerKind::Authorization,
        target,
        signal_name,
        query,
        &headers,
        payload,
    );
    answer_route_request(&api_state, request, &headers).await
}

/// `POST /workflows/by-id/{workflow_name}/{workflow_id}/agent-answers/approval/{signal_name}`.
///
/// The by-id form of [`answer_approval`]. It serves a durable agent, whose
/// execution id changes at continue-as-new.
pub(super) async fn answer_approval_by_id(
    Extension(api_state): Extension<HarvestApiState>,
    Path((workflow_name, workflow_id, signal_name)): Path<(String, String, String)>,
    Query(query): Query<SignalQuery>,
    headers: axum::http::HeaderMap,
    Json(payload): Json<Value>,
) -> Response {
    let target = AnswerTarget::BusinessId {
        workflow_name,
        workflow_id,
    };
    let request = api_request(
        AnswerKind::Approval,
        target,
        signal_name,
        query,
        &headers,
        payload,
    );
    answer_route_request(&api_state, request, &headers).await
}

/// `POST /workflows/by-id/{workflow_name}/{workflow_id}/agent-answers/authorization/{signal_name}`.
///
/// The by-id form of [`answer_authorization`].
pub(super) async fn answer_authorization_by_id(
    Extension(api_state): Extension<HarvestApiState>,
    Path((workflow_name, workflow_id, signal_name)): Path<(String, String, String)>,
    Query(query): Query<SignalQuery>,
    headers: axum::http::HeaderMap,
    Json(payload): Json<Value>,
) -> Response {
    let target = AnswerTarget::BusinessId {
        workflow_name,
        workflow_id,
    };
    let request = api_request(
        AnswerKind::Authorization,
        target,
        signal_name,
        query,
        &headers,
        payload,
    );
    answer_route_request(&api_state, request, &headers).await
}

/// `POST /workflows/{id}/agent-answers/demotion/{signal_name}`.
///
/// It delivers a [`DemotionClear`] under the `tool_demotion:clear` name.
/// The route stamps its audit actor as `cleared_by`.
pub(super) async fn answer_demotion(
    Extension(api_state): Extension<HarvestApiState>,
    Path((id, signal_name)): Path<(String, String)>,
    Query(query): Query<SignalQuery>,
    headers: axum::http::HeaderMap,
    Json(payload): Json<Value>,
) -> Response {
    let target = AnswerTarget::Execution(id);
    let request = api_request(
        AnswerKind::Demotion,
        target,
        signal_name,
        query,
        &headers,
        payload,
    );
    answer_route_request(&api_state, request, &headers).await
}

/// `POST /workflows/by-id/{workflow_name}/{workflow_id}/agent-answers/demotion/{signal_name}`.
///
/// The by-id form of [`answer_demotion`]. A durable agent keeps its
/// demotions across continue-as-new, so this is the form an operator uses.
pub(super) async fn answer_demotion_by_id(
    Extension(api_state): Extension<HarvestApiState>,
    Path((workflow_name, workflow_id, signal_name)): Path<(String, String, String)>,
    Query(query): Query<SignalQuery>,
    headers: axum::http::HeaderMap,
    Json(payload): Json<Value>,
) -> Response {
    let target = AnswerTarget::BusinessId {
        workflow_name,
        workflow_id,
    };
    let request = api_request(
        AnswerKind::Demotion,
        target,
        signal_name,
        query,
        &headers,
        payload,
    );
    answer_route_request(&api_state, request, &headers).await
}

/// `POST /workflows/{id}/agent-answers/reconcile/{signal_name}`.
///
/// It delivers a [`ReconcileAnswer`] under a `tool_reconcile:` name (issue
/// #3029). The route stamps its audit actor as `answered_by`.
pub(super) async fn answer_reconcile(
    Extension(api_state): Extension<HarvestApiState>,
    Path((id, signal_name)): Path<(String, String)>,
    Query(query): Query<SignalQuery>,
    headers: axum::http::HeaderMap,
    Json(payload): Json<Value>,
) -> Response {
    let target = AnswerTarget::Execution(id);
    let request = api_request(
        AnswerKind::Reconcile,
        target,
        signal_name,
        query,
        &headers,
        payload,
    );
    answer_route_request(&api_state, request, &headers).await
}

/// `POST /workflows/by-id/{workflow_name}/{workflow_id}/agent-answers/reconcile/{signal_name}`.
///
/// The by-id form of [`answer_reconcile`]. A durable agent keeps its
/// pending entries across continue-as-new, so this is the form an operator
/// uses for it.
pub(super) async fn answer_reconcile_by_id(
    Extension(api_state): Extension<HarvestApiState>,
    Path((workflow_name, workflow_id, signal_name)): Path<(String, String, String)>,
    Query(query): Query<SignalQuery>,
    headers: axum::http::HeaderMap,
    Json(payload): Json<Value>,
) -> Response {
    let target = AnswerTarget::BusinessId {
        workflow_name,
        workflow_id,
    };
    let request = api_request(
        AnswerKind::Reconcile,
        target,
        signal_name,
        query,
        &headers,
        payload,
    );
    answer_route_request(&api_state, request, &headers).await
}

/// `POST /workflows/{id}/agent-answers/undo/{signal_name}`.
///
/// It delivers an [`UndoRequest`] under a `tool_undo:` name (issue #3045).
/// The route stamps its audit actor as `requested_by`. The run reads the
/// request before its next turn, and undoes the suffix back to the call.
pub(super) async fn answer_undo(
    Extension(api_state): Extension<HarvestApiState>,
    Path((id, signal_name)): Path<(String, String)>,
    Query(query): Query<SignalQuery>,
    headers: axum::http::HeaderMap,
    Json(payload): Json<Value>,
) -> Response {
    let target = AnswerTarget::Execution(id);
    let request = api_request(
        AnswerKind::Undo,
        target,
        signal_name,
        query,
        &headers,
        payload,
    );
    answer_route_request(&api_state, request, &headers).await
}

/// `POST /workflows/by-id/{workflow_name}/{workflow_id}/agent-answers/undo/{signal_name}`.
///
/// The by-id form of [`answer_undo`]. A durable agent changes its execution
/// id at continue-as-new, so this is the form an operator uses for it.
pub(super) async fn answer_undo_by_id(
    Extension(api_state): Extension<HarvestApiState>,
    Path((workflow_name, workflow_id, signal_name)): Path<(String, String, String)>,
    Query(query): Query<SignalQuery>,
    headers: axum::http::HeaderMap,
    Json(payload): Json<Value>,
) -> Response {
    let target = AnswerTarget::BusinessId {
        workflow_name,
        workflow_id,
    };
    let request = api_request(
        AnswerKind::Undo,
        target,
        signal_name,
        query,
        &headers,
        payload,
    );
    answer_route_request(&api_state, request, &headers).await
}

/// The route of an audit row: the template, with the decoded signal name.
///
/// `NewAuditRecord` has no field for a signal name. So the name takes the
/// place of the `{signal_name}` placeholder.
pub fn audited_route(template: &str, signal_name: &str) -> String {
    template.replace("{signal_name}", signal_name)
}

/// The payload of `kind`, decoded and encoded again.
///
/// The route delivers the encoded form. So the agent reads exactly the
/// value that the route checked. A demotion clear gets `actor` as its
/// `cleared_by`, a reconcile answer gets it as its `answered_by`, and an
/// undo request gets it as its `requested_by`. Each overwrites any value
/// that the client sent.
fn decode_answer(kind: AnswerKind, payload: Value, actor: &str) -> Result<Value, String> {
    match kind {
        AnswerKind::Approval => canonical::<Approval>(payload, "Approval"),
        AnswerKind::Authorization => {
            canonical::<AuthorizationAnswer>(payload, "AuthorizationAnswer")
        }
        AnswerKind::Demotion => decode_clear(payload, actor),
        AnswerKind::Reconcile => decode_reconcile(payload, actor),
        AnswerKind::Undo => decode_undo(payload, actor),
    }
}

/// An [`UndoRequest`] stamped with `actor`, encoded again (issue #3045).
///
/// The run keeps the actor in its history, and never shows it to the
/// model. The route drops each field that this binary does not know, so
/// the run reads exactly the request that the route checked.
fn decode_undo(payload: Value, actor: &str) -> Result<Value, String> {
    let request: UndoRequest = serde_json::from_value(payload)
        .map_err(|error| format!("the payload is not an UndoRequest: {error}"))?;
    serde_json::to_value(request.requested_by(actor))
        .map_err(|error| format!("the payload is not an UndoRequest: {error}"))
}

/// A [`ReconcileAnswer`] stamped with `actor`, encoded again (issue #3029).
///
/// The workflow reads a verdict that this binary does not know as no
/// answer, so the entry stays. The route refuses such a verdict, so the
/// operator learns that at once.
fn decode_reconcile(payload: Value, actor: &str) -> Result<Value, String> {
    let answer: ReconcileAnswer = serde_json::from_value(payload)
        .map_err(|error| format!("the payload is not a ReconcileAnswer: {error}"))?;
    if answer.verdict == ReconcileVerdict::Unknown {
        return Err(
            "the payload is not a ReconcileAnswer: its verdict is not landed, not_landed or clear_all"
                .to_owned(),
        );
    }
    serde_json::to_value(answer.answered_by(actor))
        .map_err(|error| format!("the payload is not a ReconcileAnswer: {error}"))
}

/// A [`DemotionClear`] stamped with `actor`, encoded again.
///
/// A target kind that this binary does not know clears nothing in the
/// workflow. The route refuses it, so the operator learns that at once.
fn decode_clear(payload: Value, actor: &str) -> Result<Value, String> {
    let clear: DemotionClear = serde_json::from_value(payload)
        .map_err(|error| format!("the payload is not a DemotionClear: {error}"))?;
    if clear.target == ClearTarget::Unknown {
        return Err("the payload is not a DemotionClear: its target kind is unknown".to_owned());
    }
    serde_json::to_value(clear.cleared_by(actor))
        .map_err(|error| format!("the payload is not a DemotionClear: {error}"))
}

fn canonical<T: DeserializeOwned + Serialize>(
    payload: Value,
    type_name: &str,
) -> Result<Value, String> {
    let answer: T = serde_json::from_value(payload)
        .map_err(|error| format!("the payload is not an {type_name}: {error}"))?;
    serde_json::to_value(&answer)
        .map_err(|error| format!("the payload is not an {type_name}: {error}"))
}

/// The `400` body of an answer route.
pub fn bad_answer(kind: AnswerKind, error_code: &str, message: &str) -> Response {
    (
        StatusCode::BAD_REQUEST,
        Json(serde_json::json!({
            "error": message,
            "error_code": error_code,
            "answer_kind": kind.route_segment(),
            "accepted_prefixes": kind.accepted_prefixes(),
        })),
    )
        .into_response()
}

/// The message of a name that the route of `kind` does not accept.
fn kind_mismatch_message(kind: AnswerKind, signal_name: &str) -> String {
    let accepted = kind.accepted_prefixes().join("', '");
    let head = format!(
        "the '{}' answer route accepts only signal names under '{accepted}'",
        kind.route_segment()
    );
    AnswerKind::for_signal(signal_name).map_or_else(
        || format!("{head}; the name '{signal_name}' answers no agent wait of this kind"),
        |other| {
            format!(
                "{head}; this name answers the '{}' kind, so send it to that answer route",
                other.route_segment()
            )
        },
    )
}

/// The `400` of a name that the route of `kind` does not accept.
///
/// Returns `None` for a name under a prefix of `kind`. The match is exact:
/// no trim and no case fold, as on the generic ingresses. Both backends
/// run this check first.
pub fn refuse_answer_kind(kind: AnswerKind, signal_name: &str) -> Option<Response> {
    if kind.accepts(signal_name) {
        return None;
    }
    let message = kind_mismatch_message(kind, signal_name);
    Some(bad_answer(kind, ANSWER_KIND_MISMATCH, &message))
}

/// The payload of `kind` in its decoded form, or the `400` of an
/// undecodable payload. Both backends deliver the decoded form.
///
/// `actor` is the audit actor of the request. A demotion clear, a
/// reconcile answer and an undo request record it.
pub fn decode_answer_payload(
    kind: AnswerKind,
    payload: Value,
    actor: &str,
) -> Result<Value, Box<Response>> {
    decode_answer(kind, payload, actor)
        .map_err(|message| Box::new(bad_answer(kind, UNDECODABLE_ANSWER, &message)))
}

/// The execution id to deliver to, and the resolved id of a by-id target.
///
/// The by-id form resolves the business id. A failed resolution writes one
/// failed audit row before it returns the error. That row keeps the caller
/// key, as every other answer row does.
async fn resolve_target(
    api_state: &HarvestApiState,
    headers: &axum::http::HeaderMap,
    target: AnswerTarget,
    route: &str,
    caller_key: Option<&str>,
) -> Result<(String, Option<ExecutionId>), AutumnError> {
    match target {
        AnswerTarget::Execution(id) => Ok((id, None)),
        AnswerTarget::BusinessId {
            workflow_name,
            workflow_id,
        } => match resolve_workflow_by_business_id(api_state, &workflow_name, &workflow_id).await {
            Ok(exec_id) => Ok((exec_id.to_string(), Some(exec_id))),
            Err(error) => {
                audit_by_id_resolution_failure(
                    api_state,
                    headers,
                    OP_WORKFLOW_AGENT_ANSWER,
                    route,
                    &workflow_name,
                    &workflow_id,
                    caller_key,
                )
                .await;
                Err(error)
            }
        },
    }
}

/// The request of an answer route: the key and the payload as the
/// extractors gave them.
fn api_request(
    kind: AnswerKind,
    target: AnswerTarget,
    signal_name: String,
    query: SignalQuery,
    headers: &axum::http::HeaderMap,
    payload: Value,
) -> AnswerRequest {
    AnswerRequest {
        kind,
        target,
        signal_name,
        caller_key: signal_request_key(headers, query.idempotency_key),
        payload: Ok(payload),
    }
}

/// Answer one request of an answer route, with the audit identity of its
/// headers.
async fn answer_route_request(
    api_state: &HarvestApiState,
    request: AnswerRequest,
    headers: &axum::http::HeaderMap,
) -> Response {
    let (actor, source, request_id) = audit_context(headers, api_state);
    let caller = AnswerCaller {
        actor,
        source,
        request_id,
    };
    answer(api_state, request, &caller, headers).await
}

/// Answer a run by its execution id, from a surface outside the API.
///
/// It runs the checks, the key transform, the delivery and the audit row
/// of the answer routes. The audit row has the source of `caller`. The
/// caller reads the outcome from the status and the JSON body. An empty
/// caller key counts as no key, as on the query parameter of the routes.
pub async fn answer_execution(
    api_state: &HarvestApiState,
    answer_request: ExecutionAnswer,
    caller: &AnswerCaller,
) -> Response {
    let ExecutionAnswer {
        kind,
        execution_id,
        signal_name,
        caller_key,
        payload,
    } = answer_request;
    let request = AnswerRequest {
        kind,
        target: AnswerTarget::Execution(execution_id),
        signal_name,
        caller_key: Ok(caller_key.filter(|key| !key.is_empty())),
        payload,
    };
    // Only a by-id target reads the headers, so an empty map is enough.
    answer(api_state, request, caller, &axum::http::HeaderMap::new()).await
}

/// Check, decode and deliver one answer.
///
/// Each request writes one audit row under `workflow.agent_answer`. A
/// refusal here writes it through [`audit_refusal`]. A delivery writes it
/// through `deliver_signal`. Only the audit row of a failed business id
/// resolution reads the headers.
async fn answer(
    api_state: &HarvestApiState,
    request: AnswerRequest,
    caller: &AnswerCaller,
    headers: &axum::http::HeaderMap,
) -> Response {
    let AnswerRequest {
        kind,
        target,
        signal_name,
        caller_key,
        payload,
    } = request;
    let AnswerCaller {
        actor,
        source,
        request_id,
    } = caller;
    let template = answer_route(kind, target.form());
    let route = audited_route(template, &signal_name);
    let target_id = target.audit_id();
    let (caller_key, key_error) = match caller_key {
        Ok(key) => (key, None),
        Err(error) => (None, Some(error)),
    };
    let refusal = RefusalAudit {
        request_id: request_id.as_deref(),
        idempotency_key: caller_key.as_deref(),
        ..RefusalAudit::workflow(
            actor,
            OP_WORKFLOW_AGENT_ANSWER,
            Some(&target_id),
            &route,
            source,
        )
    };

    // The name is the decoded path segment.
    if let Some(response) = refuse_answer_kind(kind, &signal_name) {
        audit_refusal(api_state, &refusal, ANSWER_KIND_MISMATCH).await;
        return response;
    }
    if let Some(error) = key_error {
        audit_refusal(api_state, &refusal, INVALID_IDEMPOTENCY_KEY).await;
        return error.into_response();
    }
    let decoded = match payload {
        Ok(payload) => decode_answer_payload(kind, payload, actor),
        Err(message) => Err(Box::new(bad_answer(kind, UNDECODABLE_ANSWER, &message))),
    };
    let payload = match decoded {
        Ok(payload) => payload,
        Err(response) => {
            audit_refusal(api_state, &refusal, UNDECODABLE_ANSWER).await;
            return *response;
        }
    };

    // Signal dedupe ignores the signal name. The stored key holds the name,
    // so two answers with one caller key never collide. No generic ingress
    // accepts a key under this prefix, so a forger cannot claim it first.
    let stored_key = caller_key
        .as_deref()
        .map(|key| agent_answer_idempotency_key(&signal_name, key));
    let (id, resolved) =
        match resolve_target(api_state, headers, target, &route, caller_key.as_deref()).await {
            Ok(resolved) => resolved,
            Err(error) => return error.into_response(),
        };
    let delivery = SignalDelivery {
        id: &id,
        signal_name: &signal_name,
        payload,
        idempotency_key: stored_key.as_deref(),
        audit: DeliveryAudit {
            actor,
            source,
            request_id: request_id.as_deref(),
            operation: OP_WORKFLOW_AGENT_ANSWER,
            route: &route,
            idempotency_key: caller_key.as_deref(),
        },
    };
    let result = deliver_signal(api_state, delivery).await;
    match resolved {
        Some(exec_id) => rewrap_by_id_signal_ack(result, exec_id).await,
        None => result,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use autumn_harvest::audit::AGENT_ANSWER_ROUTES;
    use autumn_harvest_agent::RESERVED_SIGNAL_PREFIXES;
    use serde_json::json;

    #[test]
    fn the_audited_route_names_the_signal() {
        for template in AGENT_ANSWER_ROUTES {
            let route = audited_route(template, "tool_approval:0:0:c1");
            assert!(route.ends_with("/tool_approval:0:0:c1"), "{route}");
            assert!(!route.contains("{signal_name}"), "{route}");
        }
    }

    #[test]
    fn each_kind_decodes_its_own_payload_only() {
        let approve = json!({"verdict": "approve"});
        let connected = json!({"outcome": "connected"});
        assert_eq!(
            decode_answer(AnswerKind::Approval, approve.clone(), "ops"),
            Ok(approve.clone())
        );
        assert_eq!(
            decode_answer(AnswerKind::Authorization, connected.clone(), "ops"),
            Ok(connected.clone())
        );
        assert!(decode_answer(AnswerKind::Approval, connected, "ops").is_err());
        assert!(decode_answer(AnswerKind::Authorization, approve, "ops").is_err());
        assert!(decode_answer(AnswerKind::Approval, json!({}), "ops").is_err());
        assert!(decode_answer(AnswerKind::Approval, json!("approve"), "ops").is_err());
    }

    #[test]
    fn a_payload_is_delivered_in_its_decoded_form() {
        let sent = json!({"verdict": "reject", "reason": "no", "extra": 1});
        assert_eq!(
            decode_answer(AnswerKind::Approval, sent, "ops"),
            Ok(json!({"verdict": "reject", "reason": "no"}))
        );
        let sent = json!({"outcome": "declined"});
        assert_eq!(
            decode_answer(AnswerKind::Authorization, sent, "ops"),
            Ok(json!({"outcome": "declined", "reason": ""}))
        );
    }

    #[test]
    fn a_demotion_clear_records_the_audit_actor() {
        let sent = json!({
            "target": {"kind": "native", "tool": "send", "violations": 2},
            "cleared_by": "forged",
            "reason": "checked",
        });
        assert_eq!(
            decode_answer(AnswerKind::Demotion, sent, "ops"),
            Ok(json!({
                "target": {"kind": "native", "tool": "send", "violations": 2},
                "cleared_by": "ops",
                "reason": "checked",
            }))
        );
        let unknown = json!({"target": {"kind": "all"}});
        assert!(decode_answer(AnswerKind::Demotion, unknown, "ops").is_err());
        let wildcard = json!({"target": {"kind": "native", "tool": "send"}});
        assert!(decode_answer(AnswerKind::Demotion, wildcard, "ops").is_err());
        let approve = json!({"verdict": "approve"});
        assert!(decode_answer(AnswerKind::Demotion, approve, "ops").is_err());
    }

    #[test]
    fn a_reconcile_answer_records_the_audit_actor() {
        for verdict in ["landed", "not_landed", "clear_all"] {
            let sent = json!({"verdict": verdict, "answered_by": "forged", "extra": 1});
            assert_eq!(
                decode_answer(AnswerKind::Reconcile, sent, "ops"),
                Ok(json!({"verdict": verdict, "answered_by": "ops"}))
            );
        }
        let bare = json!({"verdict": "landed"});
        assert_eq!(
            decode_answer(AnswerKind::Reconcile, bare, "ops"),
            Ok(json!({"verdict": "landed", "answered_by": "ops"}))
        );
        for payload in [
            json!({"verdict": "maybe"}),
            json!({}),
            json!({"verdict": "approve"}),
            json!("landed"),
            json!({"verdict": "landed", "answered_by": 7}),
        ] {
            assert!(
                decode_answer(AnswerKind::Reconcile, payload.clone(), "ops").is_err(),
                "{payload}"
            );
        }
    }

    #[test]
    fn an_undo_request_records_the_audit_actor() {
        for sent in [
            json!({"requested_by": "forged", "extra": 1}),
            json!({}),
            json!({"requested_by": null}),
        ] {
            assert_eq!(
                decode_answer(AnswerKind::Undo, sent.clone(), "ops"),
                Ok(json!({"requested_by": "ops"})),
                "{sent}"
            );
        }
        for payload in [
            json!("undo"),
            json!([1]),
            json!(null),
            json!({"requested_by": 7}),
        ] {
            let error = decode_answer(AnswerKind::Undo, payload.clone(), "ops")
                .expect_err("not an undo request");
            assert!(error.contains("UndoRequest"), "{payload}: {error}");
        }
    }

    #[test]
    fn a_mismatch_message_names_the_kind_of_a_reserved_name() {
        let message = kind_mismatch_message(AnswerKind::Approval, "tool_authorization:0:0:0:c");
        assert!(message.contains("'authorization' kind"), "{message}");
        let message = kind_mismatch_message(AnswerKind::Approval, "order_event");
        assert!(message.contains("answers no agent wait"), "{message}");
        for prefix in RESERVED_SIGNAL_PREFIXES {
            let name = format!("{prefix}x");
            for kind in AnswerKind::ALL {
                if !kind.accepts(&name) {
                    assert!(
                        kind_mismatch_message(kind, &name).contains(kind.route_segment()),
                        "{kind} {name}"
                    );
                }
            }
        }
    }
}
