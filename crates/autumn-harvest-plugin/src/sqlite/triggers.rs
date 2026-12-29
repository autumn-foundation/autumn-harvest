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
//!
//! Each caller names the [`Provenance`] of its runs. A new run records it,
//! as the Postgres delegation records its source override.
//!
//! Each call writes the audit row of the route it stands in for: the
//! `workflow.start` or the `workflow.signal_with_start` row. The row names
//! the actor of the [`Trigger`] headers. A `succeeded` row that fails to
//! write answers `503`, as on Postgres.

use autumn_harvest::{StartSource, WorkflowIdReusePolicy};
use autumn_harvest_sqlite::StartOptions;
use autumn_web::reexports::axum::http::HeaderMap;
use autumn_web::reexports::axum::response::{IntoResponse, Response};
use serde_json::Value;

use super::api::{signal_with_start_reply, start_reply};
use super::write_audit::TriggerAudit;
use super::{HarvestSqlite, SignalWithStartParams, StartFiles};
use crate::api::{AnswerRouteForm, HarvestApiState, ReservedSignal, ReservedWorkflowType};

/// Where a trigger call goes, and who makes it.
#[derive(Clone, Copy)]
pub struct Trigger<'a> {
    /// The files of the app. In slot mode a call goes to the file that the
    /// HTTP route of the same call picks.
    pub files: &'a StartFiles,
    /// The flags of the app. They hold the auth store of the audit rows.
    pub flags: &'a HarvestApiState,
    /// The headers that the trigger sends to the Postgres route. A webhook
    /// sends the headers of its request. A connector sends none.
    pub headers: &'a HeaderMap,
}

impl Trigger<'_> {
    /// The audit fields of a call on `handle`.
    fn audit(&self, handle: &HarvestSqlite) -> TriggerAudit<'_> {
        TriggerAudit {
            flags: self.flags,
            headers: self.headers,
            shard: self.files.shard_of(handle),
        }
    }
}

/// How a trigger run started: the source and the reference that a new run
/// records in `start_source` and `start_source_ref`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Provenance {
    /// `webhook` for a webhook receiver, `broker` for a connector.
    pub source: StartSource,
    /// The reference of a new run. A broker trigger names the rendered
    /// coordinates of its message. `None` on a start records none. `None`
    /// on a signal-with-start records the idempotency key, else the
    /// workflow id, as on Postgres.
    pub source_ref: Option<String>,
}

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
///
/// A new run records `provenance`. A held start keeps it until its fire.
pub async fn start(
    trigger: Trigger<'_>,
    workflow_name: &str,
    workflow_id: Option<String>,
    input: Value,
    idempotency_key: Option<String>,
    queue: Option<&str>,
    provenance: Provenance,
) -> Response {
    if let Some(refusal) = ReservedWorkflowType::check(workflow_name) {
        return refusal.response();
    }
    let route = super::slots::StartRoute {
        workflow_id: workflow_id.as_deref(),
        idempotency_key: idempotency_key.as_deref(),
        input: Some(&input),
    };
    let handle = match trigger.files.start(workflow_name, route).await {
        Ok(handle) => handle,
        Err(error) => return error.into_response(),
    };
    let mut options = StartOptions::new().reuse_policy(WorkflowIdReusePolicy::AllowDuplicate);
    options.workflow_id = workflow_id;
    options.queue = queue.map(str::to_owned);
    options.start_source = Some(provenance.source);
    options.start_source_ref = provenance.source_ref;
    options.idempotency_key = idempotency_key;
    let audit = trigger.audit(&handle);
    start_reply(&handle, workflow_name, input, options, &audit).await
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
///
/// A new run records `provenance`. An attach records nothing.
#[allow(clippy::too_many_arguments)]
pub async fn signal_with_start(
    trigger: Trigger<'_>,
    workflow_name: &str,
    workflow_id: String,
    signal_name: String,
    payload: Value,
    idempotency_key: Option<String>,
    queue: Option<&str>,
    provenance: Provenance,
) -> Response {
    if let Some(refusal) = ReservedSignal::check(&signal_name, AnswerRouteForm::BusinessId) {
        return refusal.response();
    }
    if let Some(refusal) = ReservedWorkflowType::check(workflow_name) {
        return refusal.response();
    }
    let handle = match trigger.files.with_start(workflow_name, &workflow_id).await {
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
        start_source: Some(provenance.source),
        start_source_ref: provenance.source_ref,
        load_shed: false,
    };
    let audit = trigger.audit(&handle);
    signal_with_start_reply(&handle, request, &audit).await
}
