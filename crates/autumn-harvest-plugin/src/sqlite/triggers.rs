//! Run starts for the trigger surfaces on SQLite (issue #2471).
//!
//! Webhook receivers and broker connectors start or signal runs through the
//! [`HarvestSqlite`] handle, not the Postgres start path. Each function
//! answers the Postgres response of the route it stands in for. So the
//! caller reads the answer with its own code, on both backends.
//!
//! Each caller gets the files from `HarvestApiState::sqlite_files`. That is
//! `None` on Postgres, and a `503` before startup on SQLite. In slot mode
//! each start goes to the file that the HTTP route of the same call picks.

use autumn_harvest::WorkflowIdReusePolicy;
use autumn_harvest_sqlite::StartOptions;
use autumn_web::reexports::axum::response::{IntoResponse, Response};
use serde_json::Value;

use super::api::{signal_with_start_reply, start_reply};
use super::{SignalWithStartParams, StartFiles};
use crate::api::{AnswerRouteForm, ReservedSignal, ReservedWorkflowType};

/// Start `workflow_name` with an optional business id, under the Postgres
/// default reuse policy, `allow_duplicate`. It answers the Postgres
/// `POST /workflows/{name}/start` response: `201` for a new run, `200` for
/// an attach.
///
/// `queue` is the queue of the binding. The run stores it, as the start
/// route stores the `queue` of its body.
///
/// A reserved workflow type gets the `403` of the start route (issue
/// #2972). On Postgres the trigger calls that route, which refuses it.
pub async fn start(
    files: &StartFiles,
    workflow_name: &str,
    workflow_id: Option<String>,
    input: Value,
    queue: Option<&str>,
) -> Response {
    if let Some(refusal) = ReservedWorkflowType::check(workflow_name) {
        return refusal.response();
    }
    let handle = match files
        .start(workflow_name, workflow_id.as_deref(), Some(&input))
        .await
    {
        Ok(handle) => handle,
        Err(error) => return error.into_response(),
    };
    let mut options = StartOptions::new().reuse_policy(WorkflowIdReusePolicy::AllowDuplicate);
    options.workflow_id = workflow_id;
    options.queue = queue.map(str::to_owned);
    start_reply(&handle, workflow_name, input, options).await
}

/// Signal the run of `(workflow_name, workflow_id)`, or start it first. It
/// answers the Postgres `POST /workflows/{name}/signal-with-start`
/// response.
///
/// `idempotency_key` dedupes the signal across the run chain. A connector
/// key keeps its reserved `conn:` prefix: only the HTTP route refuses one.
/// `queue` is the queue of a new run.
///
/// A reserved signal name or workflow type gets the `403` of the
/// signal-with-start route (issue #2972). On Postgres the trigger calls
/// that route, which refuses both.
pub async fn signal_with_start(
    files: &StartFiles,
    workflow_name: &str,
    workflow_id: String,
    signal_name: String,
    payload: Value,
    idempotency_key: Option<String>,
    queue: Option<&str>,
) -> Response {
    if let Some(refusal) = ReservedSignal::check(&signal_name, AnswerRouteForm::BusinessId) {
        return refusal.response();
    }
    if let Some(refusal) = ReservedWorkflowType::check(workflow_name) {
        return refusal.response();
    }
    let handle = match files.with_start(workflow_name, &workflow_id).await {
        Ok(handle) => handle,
        Err(error) => return error.into_response(),
    };
    let request = SignalWithStartParams {
        workflow_name: workflow_name.to_owned(),
        workflow_id,
        input: payload.clone(),
        reuse_policy: WorkflowIdReusePolicy::AllowDuplicate,
        signal_name,
        signal_payload: payload,
        idempotency_key,
        queue: queue.map(str::to_owned),
    };
    signal_with_start_reply(&handle, request).await
}
