//! The refusals of the reserved agent namespaces (issue #2972).
//!
//! A person answers an agent wait with a signal under a reserved prefix of
//! [`autumn_harvest_agent::RESERVED_SIGNAL_PREFIXES`]. A generic ingress
//! refuses such a name with `403` and the error code
//! [`RESERVED_SIGNAL_NAMESPACE`]. Only the answer route of its
//! [`AnswerKind`] delivers it, under the answer grant.
//!
//! A generic start ingress refuses a type of
//! [`autumn_harvest_agent::RESERVED_WORKFLOW_TYPES`] with `403` and the
//! error code [`RESERVED_WORKFLOW_TYPE`].
//!
//! An answer route stores a caller key under [`AGENT_ANSWER_KEY_PREFIX`].
//! Signal dedupe ignores the signal name. So a generic ingress refuses a
//! key under that prefix with `400`, as it refuses the `conn:` prefix.
//! Otherwise a forger could claim the key of an answer first.
//!
//! Each refusal writes one failed audit row through [`audit_refusal`]. The
//! row has the operation and source of the refusing ingress.
//!
//! The checks run on the decoded name that an axum extractor yields. So a
//! percent-encoded reserved name is refused too. See section 1.6 of
//! `docs/design/DESIGN-2972.md`.

use super::state::HarvestApiState;
use autumn_harvest::audit::{STATUS_FAILED, TARGET_WORKFLOW};
use autumn_harvest::models::NewAuditRecord;
use autumn_harvest_agent::{AnswerKind, is_reserved_workflow_type, reserved_signal_prefix};
use autumn_web::reexports::axum;
use axum::Json;
use axum::http::StatusCode;
use axum::response::{IntoResponse as _, Response};

/// The error code of a refused reserved signal name.
pub const RESERVED_SIGNAL_NAMESPACE: &str = "reserved_signal_namespace";

/// The error code of a refused reserved workflow type.
pub const RESERVED_WORKFLOW_TYPE: &str = "reserved_workflow_type";

/// The prefix of each idempotency key that an answer route stores.
///
/// A generic ingress refuses a caller key under it. The match is
/// case-sensitive. It trims the key first, as the `conn:` match does.
pub const AGENT_ANSWER_KEY_PREFIX: &str = "agent_answer:";

/// The key that an answer route stores for the caller key `key`.
///
/// The form is `agent_answer:{len}:{signal_name}:{key}`, where `len` is the
/// byte length of `signal_name`. The length marks where the name ends. So
/// two answers with one caller key never share a stored key.
#[must_use]
pub fn agent_answer_idempotency_key(signal_name: &str, key: &str) -> String {
    format!(
        "{AGENT_ANSWER_KEY_PREFIX}{}:{signal_name}:{key}",
        signal_name.len()
    )
}

/// Whether a caller key is in the namespace of the answer routes.
#[must_use]
pub fn is_agent_answer_key(key: &str) -> bool {
    key.trim().starts_with(AGENT_ANSWER_KEY_PREFIX)
}

/// The one refusal message of a caller key under [`AGENT_ANSWER_KEY_PREFIX`].
#[must_use]
pub const fn agent_answer_key_message() -> &'static str {
    "idempotency_key must not start with the reserved prefix 'agent_answer:' \
     (it is reserved for the keys of the agent answer routes)"
}

/// Refuse a caller key under [`AGENT_ANSWER_KEY_PREFIX`] with `400`.
///
/// Returns `None` for any other key. The body has the shape of the `conn:`
/// refusal.
#[must_use]
pub fn reject_agent_answer_key(key: &str) -> Option<Response> {
    is_agent_answer_key(key).then(|| {
        (
            StatusCode::BAD_REQUEST,
            Json(serde_json::json!({ "error": agent_answer_key_message() })),
        )
            .into_response()
    })
}

/// How a generic ingress names its target run.
///
/// A refusal names the answer route of the same form.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum AnswerRouteForm {
    /// The route names the execution id.
    Execution,
    /// The route names the workflow name and the business id.
    BusinessId,
}

/// The route template of the answer route of `kind` in `form`.
///
/// Each template is an entry of
/// [`autumn_harvest::audit::AGENT_ANSWER_ROUTES`]. A unit test checks that.
#[must_use]
pub const fn answer_route(kind: AnswerKind, form: AnswerRouteForm) -> &'static str {
    match (kind, form) {
        (AnswerKind::Approval, AnswerRouteForm::Execution) => {
            "POST /workflows/{id}/agent-answers/approval/{signal_name}"
        }
        (AnswerKind::Authorization, AnswerRouteForm::Execution) => {
            "POST /workflows/{id}/agent-answers/authorization/{signal_name}"
        }
        (AnswerKind::Approval, AnswerRouteForm::BusinessId) => {
            "POST /workflows/by-id/{workflow_name}/{workflow_id}/agent-answers/approval/{signal_name}"
        }
        (AnswerKind::Authorization, AnswerRouteForm::BusinessId) => {
            "POST /workflows/by-id/{workflow_name}/{workflow_id}/agent-answers/authorization/{signal_name}"
        }
        (AnswerKind::Demotion, AnswerRouteForm::Execution) => {
            "POST /workflows/{id}/agent-answers/demotion/{signal_name}"
        }
        (AnswerKind::Demotion, AnswerRouteForm::BusinessId) => {
            "POST /workflows/by-id/{workflow_name}/{workflow_id}/agent-answers/demotion/{signal_name}"
        }
        (AnswerKind::Reconcile, AnswerRouteForm::Execution) => {
            "POST /workflows/{id}/agent-answers/reconcile/{signal_name}"
        }
        (AnswerKind::Reconcile, AnswerRouteForm::BusinessId) => {
            "POST /workflows/by-id/{workflow_name}/{workflow_id}/agent-answers/reconcile/{signal_name}"
        }
        (AnswerKind::Undo, AnswerRouteForm::Execution) => {
            "POST /workflows/{id}/agent-answers/undo/{signal_name}"
        }
        (AnswerKind::Undo, AnswerRouteForm::BusinessId) => {
            "POST /workflows/by-id/{workflow_name}/{workflow_id}/agent-answers/undo/{signal_name}"
        }
    }
}

/// A signal name that a generic ingress refuses.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ReservedSignal {
    /// The reserved prefix that the name starts with.
    pub prefix: &'static str,
    /// The kind whose answer route accepts the name, if any.
    pub kind: Option<AnswerKind>,
    /// The answer route to name in the refusal, if any.
    pub answer_route: Option<&'static str>,
}

impl ReservedSignal {
    /// The refusal of `signal_name`, or `None` for an unreserved name.
    ///
    /// The name must be the decoded name that the extractor yields.
    #[must_use]
    pub fn check(signal_name: &str, form: AnswerRouteForm) -> Option<Self> {
        let prefix = reserved_signal_prefix(signal_name)?;
        let kind = AnswerKind::for_signal(signal_name);
        Some(Self {
            prefix,
            kind,
            answer_route: kind.map(|kind| answer_route(kind, form)),
        })
    }

    /// The message of the refusal. It names the answer route of the kind.
    #[must_use]
    pub fn message(&self) -> String {
        let head = format!(
            "signal names under the reserved prefix '{}' answer an agent wait, \
             so a generic signal route never delivers one",
            self.prefix
        );
        self.answer_route.map_or_else(
            || format!("{head}; no management API route accepts this name"),
            |route| format!("{head}; send the answer to {route} with the answer grant"),
        )
    }

    /// The JSON body of the refusal.
    ///
    /// The body holds the message, the error code, the prefix and the
    /// answer route or `null`. An MCP Tasks refusal carries it as its error
    /// data.
    #[must_use]
    pub fn body(&self) -> serde_json::Value {
        serde_json::json!({
            "error": self.message(),
            "error_code": RESERVED_SIGNAL_NAMESPACE,
            "reserved_prefix": self.prefix,
            "answer_kind": self.kind.map(AnswerKind::route_segment),
            "answer_route": self.answer_route,
        })
    }

    /// The `403` response of the refusal, with [`Self::body`].
    #[must_use]
    pub fn response(&self) -> Response {
        (StatusCode::FORBIDDEN, Json(self.body())).into_response()
    }
}

/// The build error of an embedder binding that names a reserved signal.
///
/// `binding` describes the binding, for example `connector binding 'orders'`.
/// Returns `None` for an unreserved name. A connector binding and a webhook
/// trigger name their signal in embedder code. So the plugin build is the
/// first point that sees the name, and it fails there.
#[must_use]
pub fn reserved_binding_signal(binding: &str, signal_name: &str) -> Option<String> {
    let prefix = reserved_signal_prefix(signal_name)?;
    Some(format!(
        "{binding} delivers the signal '{signal_name}', which is under the reserved prefix \
         '{prefix}'. Names under that prefix answer an agent wait, and only the agent answer \
         routes deliver them. Rename the signal (issue #2972)"
    ))
}

/// A workflow type that a generic start ingress refuses.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ReservedWorkflowType {
    /// The refused workflow type.
    pub workflow_name: String,
}

impl ReservedWorkflowType {
    /// The refusal of `workflow_name`, or `None` for an unreserved type.
    #[must_use]
    pub fn check(workflow_name: &str) -> Option<Self> {
        is_reserved_workflow_type(workflow_name).then(|| Self {
            workflow_name: workflow_name.to_owned(),
        })
    }

    /// The message of the refusal.
    #[must_use]
    pub fn message(&self) -> String {
        format!(
            "workflow type '{}' is reserved for the agent runtime; \
             a generic start route never starts it",
            self.workflow_name
        )
    }

    /// The `403` response of the refusal.
    #[must_use]
    pub fn response(&self) -> Response {
        (
            StatusCode::FORBIDDEN,
            Json(serde_json::json!({
                "error": self.message(),
                "error_code": RESERVED_WORKFLOW_TYPE,
                "workflow_name": self.workflow_name,
            })),
        )
            .into_response()
    }
}

/// The audit fields of one refusal.
///
/// The refusing ingress fills them from its own `audit_context`. The row
/// takes the operation and the source of that ingress.
#[derive(Debug, Clone, Copy)]
pub struct RefusalAudit<'a> {
    /// The caller.
    pub actor: &'a str,
    /// The operation of the refusing ingress, such as `workflow.signal`.
    pub operation: &'a str,
    /// The target type. Most ingresses use `workflow`.
    pub target_type: &'a str,
    /// The target id as the caller sent it, if any.
    pub target_id: Option<&'a str>,
    /// The route template of the refusing ingress.
    pub route: &'a str,
    /// The request id, if any.
    pub request_id: Option<&'a str>,
    /// The caller key, if any.
    pub idempotency_key: Option<&'a str>,
    /// The source of the request, such as `api` or `ui`.
    pub source: &'a str,
}

impl<'a> RefusalAudit<'a> {
    /// The audit fields of a refusal on a workflow target.
    #[must_use]
    pub const fn workflow(
        actor: &'a str,
        operation: &'a str,
        target_id: Option<&'a str>,
        route: &'a str,
        source: &'a str,
    ) -> Self {
        Self {
            actor,
            operation,
            target_type: TARGET_WORKFLOW,
            target_id,
            route,
            request_id: None,
            idempotency_key: None,
            source,
        }
    }

    /// The failed audit record of this refusal under `error_code`.
    #[must_use]
    pub const fn record(&self, error_code: &'a str) -> NewAuditRecord<'a> {
        NewAuditRecord {
            actor: self.actor,
            operation: self.operation,
            target_type: self.target_type,
            target_id: self.target_id,
            route_or_command: self.route,
            request_id: self.request_id,
            idempotency_key: self.idempotency_key,
            status: STATUS_FAILED,
            error_summary: Some(error_code),
            shard_id: None,
            source: self.source,
        }
    }
}

/// Write the failed audit row of one refusal, best effort.
///
/// The row goes to the audit store of the control Harvest: the default
/// Postgres pool, or the SQLite file. The refusal runs before any id
/// resolves, so the row has no shard. The audit list merges every shard,
/// so an operator still finds the row. A failed write logs a warning and
/// leaves the refusal as it is.
pub async fn audit_refusal(
    api_state: &HarvestApiState,
    audit: &RefusalAudit<'_>,
    error_code: &str,
) {
    let Some(store) = api_state.auth_store() else {
        tracing::warn!(
            operation = audit.operation,
            error_code,
            "no audit store, so the refusal has no audit row"
        );
        return;
    };
    let record = audit.record(error_code);
    let written = match store.session().await {
        Ok(mut session) => session.insert_audit(&record).await,
        Err(error) => Err(error),
    };
    if let Err(error) = written {
        tracing::warn!(
            %error,
            operation = audit.operation,
            error_code,
            "the audit row of a refusal was not written"
        );
    }
}

/// Refuse a reserved signal name: write its audit row, then answer `403`.
///
/// Returns `None` for an unreserved name. A generic signal ingress calls it
/// first, before any delivery, dedupe probe, id resolution or start.
pub async fn refuse_reserved_signal(
    api_state: &HarvestApiState,
    signal_name: &str,
    form: AnswerRouteForm,
    audit: &RefusalAudit<'_>,
) -> Option<Response> {
    let refusal = ReservedSignal::check(signal_name, form)?;
    audit_refusal(api_state, audit, RESERVED_SIGNAL_NAMESPACE).await;
    Some(refusal.response())
}

/// Refuse a reserved workflow type: write its audit row, then answer `403`.
///
/// Returns `None` for an unreserved type. A generic start ingress calls it
/// before any start.
pub async fn refuse_reserved_workflow_type(
    api_state: &HarvestApiState,
    workflow_name: &str,
    audit: &RefusalAudit<'_>,
) -> Option<Response> {
    let refusal = ReservedWorkflowType::check(workflow_name)?;
    audit_refusal(api_state, audit, RESERVED_WORKFLOW_TYPE).await;
    Some(refusal.response())
}

#[cfg(test)]
mod tests {
    use super::*;
    use autumn_harvest::audit::{AGENT_ANSWER_ROUTES, OP_WORKFLOW_SIGNAL, SOURCE_API};
    use autumn_harvest_agent::RESERVED_SIGNAL_PREFIXES;

    async fn body_json(response: Response) -> serde_json::Value {
        let bytes = axum::body::to_bytes(response.into_body(), 64 * 1024)
            .await
            .expect("body");
        serde_json::from_slice(&bytes).expect("a JSON body")
    }

    #[test]
    fn each_answer_route_is_an_engine_answer_route() {
        let forms = [AnswerRouteForm::Execution, AnswerRouteForm::BusinessId];
        let mut seen = Vec::new();
        for kind in AnswerKind::ALL {
            for form in forms {
                let route = answer_route(kind, form);
                assert!(AGENT_ANSWER_ROUTES.contains(&route), "{route}");
                let segment = format!("/agent-answers/{}/{{signal_name}}", kind.route_segment());
                assert!(route.ends_with(&segment), "{route}");
                assert_eq!(
                    route.contains("/by-id/"),
                    form == AnswerRouteForm::BusinessId
                );
                seen.push(route);
            }
        }
        seen.sort_unstable();
        let mut engine = AGENT_ANSWER_ROUTES.to_vec();
        engine.sort_unstable();
        assert_eq!(seen, engine, "one engine route per kind and form");
    }

    #[test]
    fn a_binding_build_error_names_the_binding_and_the_prefix() {
        for prefix in RESERVED_SIGNAL_PREFIXES {
            let name = format!("{prefix}0:0:c1");
            let message =
                reserved_binding_signal("connector binding 'orders'", &name).expect("reserved");
            assert!(
                message.starts_with("connector binding 'orders'"),
                "{message}"
            );
            assert!(message.contains(&format!("'{prefix}'")), "{message}");
        }
        assert_eq!(reserved_binding_signal("b", "tool_approvals"), None);
        assert_eq!(reserved_binding_signal("b", "Tool_Approval:1"), None);
    }

    #[test]
    fn an_unreserved_name_is_not_refused() {
        for name in [
            "order_event",
            "tool_approvals",
            "Tool_approval:1:0:c",
            "tool_approval%3A0%3A0%3Ac1",
            "refine_approval:1",
            "harvest.entity.op",
        ] {
            assert_eq!(
                ReservedSignal::check(name, AnswerRouteForm::Execution),
                None,
                "{name}"
            );
        }
    }

    #[tokio::test]
    async fn a_reserved_name_gets_403_with_the_code_and_its_answer_route() {
        let refusal = ReservedSignal::check("tool_approval:0:0:c1", AnswerRouteForm::Execution)
            .expect("a reserved name");
        assert_eq!(refusal.kind, Some(AnswerKind::Approval));
        let response = refusal.response();
        assert_eq!(response.status(), StatusCode::FORBIDDEN);
        let body = body_json(response).await;
        assert_eq!(body["error_code"], RESERVED_SIGNAL_NAMESPACE);
        assert_eq!(body["reserved_prefix"], "tool_approval:");
        assert_eq!(body["answer_kind"], "approval");
        let route = "POST /workflows/{id}/agent-answers/approval/{signal_name}";
        assert_eq!(body["answer_route"], route);
        let message = body["error"].as_str().expect("a message");
        assert!(message.contains(route), "{message}");
    }

    #[tokio::test]
    async fn the_by_id_form_names_the_by_id_answer_route() {
        let refusal = ReservedSignal::check("undo_authorization:1", AnswerRouteForm::BusinessId)
            .expect("a reserved name");
        assert_eq!(refusal.kind, Some(AnswerKind::Authorization));
        let body = body_json(refusal.response()).await;
        assert_eq!(
            body["answer_route"],
            "POST /workflows/by-id/{workflow_name}/{workflow_id}/agent-answers/authorization/{signal_name}"
        );
    }

    #[tokio::test]
    async fn a_reconcile_name_names_the_reconcile_route() {
        // Issue #3029: the refusal names the route that delivers the answer.
        let refusal = ReservedSignal::check("tool_reconcile:1:0:c1", AnswerRouteForm::Execution)
            .expect("a reserved name");
        assert_eq!(refusal.kind, Some(AnswerKind::Reconcile));
        let body = body_json(refusal.response()).await;
        assert_eq!(
            body["answer_route"],
            "POST /workflows/{id}/agent-answers/reconcile/{signal_name}"
        );
    }

    #[tokio::test]
    async fn an_undo_name_names_the_undo_route() {
        // Issue #3045: the refusal of a live undo names the `undo` route.
        let refusal = ReservedSignal::check("tool_undo:1:0:c1", AnswerRouteForm::BusinessId)
            .expect("a reserved name");
        assert_eq!(refusal.kind, Some(AnswerKind::Undo));
        let body = body_json(refusal.response()).await;
        assert_eq!(
            body["answer_route"],
            "POST /workflows/by-id/{workflow_name}/{workflow_id}/agent-answers/undo/{signal_name}"
        );
    }

    #[tokio::test]
    async fn a_name_that_no_route_accepts_names_no_route() {
        for name in ["undo_request:1", "undo_request:tree"] {
            let refusal =
                ReservedSignal::check(name, AnswerRouteForm::Execution).expect("a reserved name");
            assert_eq!(refusal.kind, None);
            assert!(refusal.message().contains("no management API route"));
            let response = refusal.response();
            assert_eq!(response.status(), StatusCode::FORBIDDEN);
            let body = body_json(response).await;
            assert_eq!(body["error_code"], RESERVED_SIGNAL_NAMESPACE);
            assert!(body["answer_route"].is_null(), "{body}");
        }
    }

    #[test]
    fn each_reserved_prefix_is_refused() {
        for prefix in RESERVED_SIGNAL_PREFIXES {
            let name = format!("{prefix}x");
            let refusal = ReservedSignal::check(&name, AnswerRouteForm::Execution);
            assert_eq!(refusal.map(|r| r.prefix), Some(prefix), "{name}");
        }
    }

    #[tokio::test]
    async fn a_reserved_workflow_type_gets_403_with_its_code() {
        assert_eq!(ReservedWorkflowType::check("orders"), None);
        assert_eq!(ReservedWorkflowType::check("Agent_compensation"), None);
        let refusal = ReservedWorkflowType::check("agent_compensation").expect("reserved");
        let response = refusal.response();
        assert_eq!(response.status(), StatusCode::FORBIDDEN);
        let body = body_json(response).await;
        assert_eq!(body["error_code"], RESERVED_WORKFLOW_TYPE);
        assert_eq!(body["workflow_name"], "agent_compensation");
    }

    #[test]
    fn the_answer_key_holds_the_name_length() {
        assert_eq!(
            agent_answer_idempotency_key("tool_approval:0:0:c1", "k"),
            "agent_answer:20:tool_approval:0:0:c1:k"
        );
        // A name and a key that share a joined text never share a stored key.
        assert_ne!(
            agent_answer_idempotency_key("a:b", "c"),
            agent_answer_idempotency_key("a", "b:c")
        );
        // The length counts bytes, not characters.
        assert_eq!(agent_answer_idempotency_key("é", "k"), "agent_answer:2:é:k");
        assert!(is_agent_answer_key(&agent_answer_idempotency_key("n", "k")));
    }

    #[tokio::test]
    async fn an_answer_key_is_refused_with_400() {
        for key in ["agent_answer:", "agent_answer:3:abc:k", "  agent_answer:x"] {
            let response = reject_agent_answer_key(key).expect("a reserved key");
            assert_eq!(response.status(), StatusCode::BAD_REQUEST);
            let body = body_json(response).await;
            assert_eq!(body["error"], agent_answer_key_message());
        }
        for key in [
            "AGENT_ANSWER:x",
            "agent_answer",
            "agent_answers:x",
            "x-agent_answer:y",
        ] {
            assert!(reject_agent_answer_key(key).is_none(), "{key}");
        }
    }

    #[test]
    fn a_refusal_record_is_a_failed_row_under_the_error_code() {
        let mut audit = RefusalAudit::workflow(
            "token:abc",
            OP_WORKFLOW_SIGNAL,
            Some("wf-1"),
            "POST /workflows/{id}/signal/{signal_name}",
            SOURCE_API,
        );
        audit.idempotency_key = Some("k");
        audit.request_id = Some("req-1");
        let record = audit.record(RESERVED_SIGNAL_NAMESPACE);
        assert_eq!(record.actor, "token:abc");
        assert_eq!(record.operation, OP_WORKFLOW_SIGNAL);
        assert_eq!(record.target_type, TARGET_WORKFLOW);
        assert_eq!(record.target_id, Some("wf-1"));
        assert_eq!(record.status, STATUS_FAILED);
        assert_eq!(record.error_summary, Some(RESERVED_SIGNAL_NAMESPACE));
        assert_eq!(record.idempotency_key, Some("k"));
        assert_eq!(record.request_id, Some("req-1"));
        assert_eq!(record.shard_id, None);
        assert_eq!(record.source, SOURCE_API);
    }
}
