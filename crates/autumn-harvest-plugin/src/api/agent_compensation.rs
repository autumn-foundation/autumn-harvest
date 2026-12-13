//! The post-terminal undo route (issue #3049).
//!
//! `POST /workflows/{id}/agent-compensation` asks the compensation run of
//! the tree of the root `{id}` to undo the calls of its body. A generic start
//! ingress refuses the reserved type `agent_compensation`, and a generic
//! signal ingress refuses the name `undo_request:tree`. So this route is the
//! only management API route that starts the run or sends its request.
//!
//! The route takes `require_admin` as a route layer. The grant is the
//! `admin` scope, or a custom role that names the route. It checks these
//! things before it starts anything:
//!
//! - `{id}` is an execution id of a stored run, and that run has no parent.
//!   Only the topmost run names a tree, so one compensation run exists per
//!   tree. A child gets `400` with the error code `not_root`.
//! - The body decodes as a `TreeUndoRequest`. Otherwise it gets `400` with
//!   the error code [`UNDECODABLE_ANSWER`].
//! - The request names 1 to `MAX_QUEUED_CALLS` calls, and the run keeps
//!   each one. Otherwise it gets `400` with [`INVALID_UNDO_REQUEST`].
//!
//! Then it calls signal-with-start with `AllowDuplicate`, the business id
//! `agent_compensation:<root>`, the queue of the root and the input that
//! names the root only. Only a worker of the queue of the root holds the
//! app tools and the undo source of the tree. So a
//! request attaches to the run of the tree that is in flight, and a request
//! after its close starts a fresh run. The route stamps the audit actor as
//! `requested_by`, over any value that the client sent.
//!
//! Each refusal and each request that reaches signal-with-start writes one
//! audit row under `workflow.agent_answer`. A worker without a runtime
//! answers before that write, so that exit writes no row. An audit write
//! that fails is not retried, so the request still gets its answer.

use super::agent_answers::UNDECODABLE_ANSWER;
use super::audit_list::audit_context;
use super::db_access::{db_conn_for_execution, load_execution};
use super::parsing::parse_execution_id;
use super::reserved_names::{RefusalAudit, audit_refusal};
use super::signal_with_start::{SwsAudit, signal_with_start_checked};
use super::state::HarvestApiState;
use super::workflow_bodies::SignalWithStartRequest;
use autumn_harvest::audit::{AGENT_COMPENSATION_ROUTE, OP_WORKFLOW_AGENT_ANSWER};
use autumn_harvest::error::HarvestError;
use autumn_harvest_agent::AGENT_COMPENSATION_WORKFLOW;
use autumn_harvest_agent::reversibility::{
    CompensationInput, NOT_ROOT, TreeUndoRequest, UNDO_REQUEST_TREE, compensation_workflow_id,
    tree_request_refusal,
};
use autumn_web::error::AutumnError;
use autumn_web::reexports::axum;
use axum::extract::Path;
use axum::http::StatusCode;
use axum::response::{IntoResponse as _, Response};
use axum::{Extension, Json};
use serde_json::Value;

/// The error code of an undo request that names no valid call.
pub const INVALID_UNDO_REQUEST: &str = "invalid_undo_request";

/// The audit summary of a malformed execution id.
const MALFORMED_EXECUTION_ID: &str = "malformed execution id";

/// The audit summary of a root that no stored run has.
const ROOT_NOT_FOUND: &str = "workflow execution not found";

/// The `400` body of the route, with its error code.
#[must_use]
pub fn bad_tree_request(error_code: &str, message: &str) -> Response {
    (
        StatusCode::BAD_REQUEST,
        Json(serde_json::json!({
            "error": message,
            "error_code": error_code,
        })),
    )
        .into_response()
}

/// The `400` of a root `root` that is a child run.
#[must_use]
pub fn not_a_root(root: &str) -> Response {
    let message = format!(
        "execution {root} is a child run; send the undo to the topmost run of its tree, \
         which owns the one compensation run of that tree"
    );
    bad_tree_request(NOT_ROOT, &message)
}

/// The request of `payload`, stamped with `actor`, encoded again.
///
/// Returns the error code and the message of a refusal. The route drops
/// each field that this binary does not know. So the run reads exactly the
/// request that the route checked.
///
/// # Errors
///
/// Returns [`UNDECODABLE_ANSWER`] for a body that is not a
/// `TreeUndoRequest`, and [`INVALID_UNDO_REQUEST`] for one that names no
/// valid call.
pub fn decode_tree_request(payload: Value, actor: &str) -> Result<Value, (&'static str, String)> {
    let request: TreeUndoRequest = serde_json::from_value(payload).map_err(|error| {
        let message = format!("the payload is not a TreeUndoRequest: {error}");
        (UNDECODABLE_ANSWER, message)
    })?;
    if let Some(why) = tree_request_refusal(&request) {
        return Err((INVALID_UNDO_REQUEST, why));
    }
    serde_json::to_value(request.requested_by(actor)).map_err(|error| {
        let message = format!("the payload is not a TreeUndoRequest: {error}");
        (UNDECODABLE_ANSWER, message)
    })
}

/// The start input of the compensation of the tree of `root`.
///
/// # Errors
///
/// Returns the message of an input that does not encode.
pub fn compensation_input(root: &str) -> Result<Value, String> {
    serde_json::to_value(CompensationInput::new(root)).map_err(|error| error.to_string())
}

/// `POST /workflows/{id}/agent-compensation`.
///
/// It starts or attaches the compensation of the tree of `{id}`, and sends
/// it the checked request.
pub(super) async fn start_compensation(
    Extension(api_state): Extension<HarvestApiState>,
    Path(id): Path<String>,
    headers: axum::http::HeaderMap,
    Json(payload): Json<Value>,
) -> Response {
    let (actor, source, request_id) = audit_context(&headers, &api_state);
    let refusal = RefusalAudit {
        request_id: request_id.as_deref(),
        ..RefusalAudit::workflow(
            &actor,
            OP_WORKFLOW_AGENT_ANSWER,
            Some(&id),
            AGENT_COMPENSATION_ROUTE,
            &source,
        )
    };

    let root = match parse_execution_id(&id) {
        Ok(root) => root,
        Err(error) => {
            audit_refusal(&api_state, &refusal, MALFORMED_EXECUTION_ID).await;
            return error.into_response();
        }
    };
    let payload = match decode_tree_request(payload, &actor) {
        Ok(payload) => payload,
        Err((code, message)) => {
            audit_refusal(&api_state, &refusal, code).await;
            return bad_tree_request(code, &message);
        }
    };
    // The connection goes back to its pool before the start checks out its
    // own, so a pool of one cannot deadlock.
    let stored = match db_conn_for_execution(&api_state, root).await {
        Ok(mut conn) => load_execution(&mut conn, root).await,
        Err(error) => {
            audit_refusal(&api_state, &refusal, &error.to_string()).await;
            return error.into_response();
        }
    };
    let queue = match stored {
        Ok(run) if run.parent_id.is_some() => {
            audit_refusal(&api_state, &refusal, NOT_ROOT).await;
            return not_a_root(&id);
        }
        Ok(run) => run.queue_name,
        Err(HarvestError::NotFound(_)) => {
            audit_refusal(&api_state, &refusal, ROOT_NOT_FOUND).await;
            return AutumnError::not_found_msg(format!("workflow execution {root}"))
                .into_response();
        }
        Err(error) => {
            let text = error.to_string();
            audit_refusal(&api_state, &refusal, &text).await;
            return super::errors::map_error(error).into_response();
        }
    };

    let root = root.to_string();
    let start_input = match compensation_input(&root) {
        Ok(input) => input,
        Err(message) => {
            audit_refusal(&api_state, &refusal, &message).await;
            return AutumnError::internal_server_error_msg(message).into_response();
        }
    };
    let request = SignalWithStartRequest {
        workflow_id: compensation_workflow_id(&root),
        start_input: Some(start_input),
        signal_name: UNDO_REQUEST_TREE.to_owned(),
        signal_payload: Some(payload),
        // The run goes to the queue of the root. Only a worker of that queue
        // holds the app tools and the undo source of the tree.
        queue: Some(queue),
        memo: None,
        search_attrs: None,
        execution_timeout_secs: None,
        id_reuse_policy: Some("allow_duplicate".to_owned()),
        idempotency_key: None,
        engine_derived_idempotency_key: false,
        start_source_override: None,
        start_source_ref_override: None,
    };
    let audit = SwsAudit {
        actor: &actor,
        source: &source,
        request_id: request_id.as_deref(),
        operation: OP_WORKFLOW_AGENT_ANSWER,
        route: AGENT_COMPENSATION_ROUTE,
    };
    signal_with_start_checked(
        &api_state,
        AGENT_COMPENSATION_WORKFLOW.to_owned(),
        request,
        audit,
    )
    .await
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    const RUN: &str = "0190f5a8-0000-7000-8000-000000000001";

    #[test]
    fn a_tree_request_records_the_audit_actor() {
        let sent = json!({
            "calls": [{"exec": RUN, "step": 2, "call_id": "w1", "extra": 1}],
            "requested_by": "forged",
            "extra": 1,
        });
        assert_eq!(
            decode_tree_request(sent, "ops"),
            Ok(json!({
                "calls": [{"exec": RUN, "step": 2, "call_id": "w1"}],
                "requested_by": "ops",
            }))
        );
    }

    #[test]
    fn a_tree_request_that_does_not_decode_or_names_no_call_is_refused() {
        for payload in [
            json!("undo"),
            json!(null),
            json!({"calls": "w1"}),
            json!({"calls": [], "requested_by": 7}),
        ] {
            let (code, message) =
                decode_tree_request(payload.clone(), "ops").expect_err("undecodable");
            assert_eq!(code, UNDECODABLE_ANSWER, "{payload}");
            assert!(message.contains("TreeUndoRequest"), "{message}");
        }
        for payload in [
            json!({}),
            json!({"calls": [{"exec": "not-a-run", "step": 1, "call_id": "w1"}]}),
            json!({"calls": [{"exec": RUN, "step": 1, "call_id": ""}]}),
        ] {
            let (code, _) = decode_tree_request(payload.clone(), "ops").expect_err("invalid");
            assert_eq!(code, INVALID_UNDO_REQUEST, "{payload}");
        }
    }

    #[test]
    fn the_start_input_names_the_root_only() {
        assert_eq!(compensation_input(RUN), Ok(json!({"root": RUN})));
    }
}
