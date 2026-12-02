//! Cancel, terminate, rerun, pause and resume routes.

use super::audit_list::audit_context;
use super::db_access::{acquire_conn, db_conn_for_execution, load_execution};
use super::decode::undecodable_stored_payload;
use super::errors::map_error;
use super::parsing::parse_execution_id;
use super::start_support::{
    reject_empty_workflow_id, workflow_has_resolving_debounce, workflow_resolving_throttle,
};
use super::state::HarvestApiState;
use super::workflow_bodies::{
    AlreadyExistsResponse, CancelWorkflowRequest, CancelWorkflowResponse, PauseWorkflowRequest,
    PauseWorkflowResponse, RerunWorkflowRequest, RerunWorkflowResponse, ResumeWorkflowResponse,
    TerminateWorkflowRequest, TerminateWorkflowResponse,
};
use super::workflow_read::start_error_response;
use autumn_harvest::audit::{
    self, OP_WORKFLOW_CANCEL, OP_WORKFLOW_PAUSE, OP_WORKFLOW_RERUN, OP_WORKFLOW_RESUME,
    OP_WORKFLOW_TERMINATE, STATUS_FAILED, STATUS_SUCCEEDED, TARGET_WORKFLOW,
};
use autumn_harvest::error::HarvestError;
use autumn_harvest::models::NewAuditRecord;
use autumn_web::error::AutumnError;
use autumn_web::reexports::axum;
use axum::extract::Path;
use axum::http::StatusCode;
use axum::{Extension, Json};
use diesel_async::AsyncPgConnection;
use std::sync::Arc;

pub async fn cancel_workflow(
    Extension(api_state): Extension<HarvestApiState>,
    Path(id): Path<String>,
    headers: axum::http::HeaderMap,
    Json(request): Json<CancelWorkflowRequest>,
) -> Result<(axum::http::StatusCode, Json<CancelWorkflowResponse>), AutumnError> {
    let (actor, source, request_id) = audit_context(&headers, &api_state);
    let route = "POST /workflows/{id}/cancel";

    let exec_id = match parse_execution_id(&id) {
        Ok(eid) => eid,
        Err(e) => {
            if let Ok(pool) = api_state.storage_pool()
                && let Ok(mut conn) = acquire_conn(pool.default_pool()).await
            {
                let ar = NewAuditRecord {
                    actor: &actor,
                    operation: OP_WORKFLOW_CANCEL,
                    target_type: TARGET_WORKFLOW,
                    target_id: Some(id.as_str()),
                    route_or_command: route,
                    request_id: request_id.as_deref(),
                    idempotency_key: None,
                    status: STATUS_FAILED,
                    error_summary: Some("malformed execution id"),
                    shard_id: None,
                    source: &source,
                };
                let _ = audit::insert_audit(&mut conn, &ar).await;
            }
            return Err(e);
        }
    };
    let mut conn = db_conn_for_execution(&api_state, exec_id).await?;
    let reason = request
        .reason
        .as_deref()
        .unwrap_or("workflow cancellation requested");
    let exec_id_str = exec_id.to_string();

    let metrics_ref = metrics_recorder_or_noop(&api_state);
    // Issue #843: route to the LIVE attempt of the workflow-level retry chain
    // (#523). Without this, a cancel issued against the id returned by `start`
    // no-ops against the sealed `FAILED` predecessor while the retry keeps
    // running. That is the sharpest correctness gap this routing closes. The
    // response's `execution_id` reports the attempt actually cancelled. For a
    // workflow with no retry policy this is exactly `cancel_workflow_execution`.
    //
    // `cancel_live_attempt` binds each resolved hop to its own real shard
    // internally (issue #1596 follow-up review, comment 4052389744), rather
    // than trusting `conn` to already be there.
    let cancel_result = autumn_harvest::execution::cancel_live_attempt(
        &mut conn,
        exec_id,
        reason,
        metrics_ref.as_ref(),
    )
    .await;
    match cancel_result {
        Err(e) => {
            let err_str = e.to_string();
            let ar = NewAuditRecord {
                actor: &actor,
                operation: OP_WORKFLOW_CANCEL,
                target_type: TARGET_WORKFLOW,
                target_id: Some(exec_id_str.as_str()),
                route_or_command: route,
                request_id: request_id.as_deref(),
                idempotency_key: None,
                status: STATUS_FAILED,
                error_summary: Some(err_str.as_str()),
                shard_id: None,
                source: &source,
            };
            let _ = audit::insert_audit(&mut conn, &ar).await;
            Err(conflict_from(e))
        }
        Ok(cancelled) => {
            // Issue #843: the audit record's subject is the execution actually
            // mutated, which after routing may be a retry successor rather than
            // the addressed id. Keying on the mutated row lets an auditor who asks
            // "who terminated/cancelled A3?" find this row. The addressed id stays
            // reconstructible either way, because the `retry_of_exec_id` chain is
            // durable. The failure path above keeps the addressed id, since nothing
            // was mutated.
            let cancelled_id_str = cancelled.exec_id.to_string();
            let ar = NewAuditRecord {
                actor: &actor,
                operation: OP_WORKFLOW_CANCEL,
                target_type: TARGET_WORKFLOW,
                target_id: Some(cancelled_id_str.as_str()),
                route_or_command: route,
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
            Ok((
                axum::http::StatusCode::ACCEPTED,
                Json(CancelWorkflowResponse {
                    ok: true,
                    execution_id: cancelled.exec_id.to_string(),
                    state: cancelled.state,
                    reason: cancelled.reason,
                    newly_cancelled: cancelled.newly_cancelled,
                    failed_task_count: cancelled.failed_task_count,
                    deferred: cancelled.deferred,
                }),
            ))
        }
    }
}

/// The runtime's metrics recorder, or a no-op when the runtime is not
/// installed (the boot window).
///
/// Clone-class note (closed, PR #2576 origin): this function already
/// claimed to be the one fallback path for every handler. Five call sites
/// did not use it. `ui.rs`'s `cancel_workflow_ui`, `terminate_workflow_ui`,
/// `pause_workflow_ui` and `resume_workflow_ui` each inlined the same
/// fallback. `redrive_from_shards` below inlined it too. All six sites,
/// including this one, landed in the same commit that added this doc
/// comment. The UI handlers now call this function instead.
pub fn metrics_recorder_or_noop(
    api_state: &HarvestApiState,
) -> Arc<dyn autumn_harvest::telemetry::MetricsRecorder + Send + Sync> {
    api_state.runtime().map_or_else(
        |_| Arc::new(autumn_harvest::telemetry::NoOpMetrics) as _,
        |rt| Arc::clone(&rt.registry.telemetry().metrics),
    )
}

/// Force-terminate a single workflow execution (issue #504).
///
/// The forceful sibling of `cancel_workflow`. It delegates to the
/// `terminate_workflow_execution` core primitive, which seals a live run in the
/// `TERMINATED` state without requiring the workflow body to observe cancellation.
/// It is shard-aware (resolves the owning shard from the `ExecutionId`) and audited
/// via `OP_WORKFLOW_TERMINATE`. It is idempotent against an already-terminal
/// execution (non-mutating no-op, `newly_terminated: false`).
pub(super) async fn terminate_workflow(
    Extension(api_state): Extension<HarvestApiState>,
    Path(id): Path<String>,
    headers: axum::http::HeaderMap,
    // The request body is optional (the contract marks it `required: false`).
    // Take raw `Bytes` rather than `Option<Json<…>>`. axum 0.8's optional-JSON
    // extractor still parses (and rejects with an EOF error) when a client sends
    // `Content-Type: application/json` with a zero-byte body. So a body-less
    // terminate would 422 before the defaulted-reason path runs. Parsing the bytes
    // here treats both an omitted body and an empty body as the default reason. It
    // still rejects a genuinely malformed non-empty body.
    body: axum::body::Bytes,
) -> Result<(axum::http::StatusCode, Json<TerminateWorkflowResponse>), AutumnError> {
    let (actor, source, request_id) = audit_context(&headers, &api_state);
    let route = "POST /workflows/{id}/terminate";
    let request: TerminateWorkflowRequest = if body.is_empty() {
        TerminateWorkflowRequest::default()
    } else {
        serde_json::from_slice(&body)
            .map_err(|e| AutumnError::bad_request_msg(format!("invalid JSON body: {e}")))?
    };

    let exec_id = match parse_execution_id(&id) {
        Ok(eid) => eid,
        Err(e) => {
            if let Ok(pool) = api_state.storage_pool()
                && let Ok(mut conn) = acquire_conn(pool.default_pool()).await
            {
                let ar = NewAuditRecord {
                    actor: &actor,
                    operation: OP_WORKFLOW_TERMINATE,
                    target_type: TARGET_WORKFLOW,
                    target_id: Some(id.as_str()),
                    route_or_command: route,
                    request_id: request_id.as_deref(),
                    idempotency_key: None,
                    status: STATUS_FAILED,
                    error_summary: Some("malformed execution id"),
                    shard_id: None,
                    source: &source,
                };
                let _ = audit::insert_audit(&mut conn, &ar).await;
            }
            return Err(e);
        }
    };
    let mut conn = db_conn_for_execution(&api_state, exec_id).await?;
    let reason = request
        .reason
        .as_deref()
        .unwrap_or("workflow termination requested");
    let exec_id_str = exec_id.to_string();

    let metrics_ref = metrics_recorder_or_noop(&api_state);
    // `terminate_live_attempt` binds each resolved hop to its own real shard
    // internally (issue #1596 follow-up review, comment 4052389744), rather
    // than trusting `conn` to already be there.
    let terminate_result = autumn_harvest::execution::terminate_live_attempt(
        &mut conn,
        exec_id,
        reason,
        metrics_ref.as_ref(),
    )
    .await;
    match terminate_result {
        Err(e) => {
            let err_str = e.to_string();
            let ar = NewAuditRecord {
                actor: &actor,
                operation: OP_WORKFLOW_TERMINATE,
                target_type: TARGET_WORKFLOW,
                target_id: Some(exec_id_str.as_str()),
                route_or_command: route,
                request_id: request_id.as_deref(),
                idempotency_key: None,
                status: STATUS_FAILED,
                error_summary: Some(err_str.as_str()),
                shard_id: None,
                source: &source,
            };
            let _ = audit::insert_audit(&mut conn, &ar).await;
            Err(map_error(e))
        }
        Ok(terminated) => {
            // Issue #843: audit the execution actually sealed (see the cancel
            // handler for the full rationale).
            let terminated_id_str = terminated.exec_id.to_string();
            let ar = NewAuditRecord {
                actor: &actor,
                operation: OP_WORKFLOW_TERMINATE,
                target_type: TARGET_WORKFLOW,
                target_id: Some(terminated_id_str.as_str()),
                route_or_command: route,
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
            Ok((
                axum::http::StatusCode::ACCEPTED,
                Json(TerminateWorkflowResponse {
                    ok: true,
                    execution_id: terminated.exec_id.to_string(),
                    state: terminated.state,
                    reason: terminated.reason,
                    newly_terminated: terminated.newly_cancelled,
                    failed_task_count: terminated.failed_task_count,
                }),
            ))
        }
    }
}

/// The invariant audit fields for one `POST /workflows/{id}/rerun` request,
/// bundled so the failure helpers stay under the argument-count lint.
struct RerunAuditCtx<'a> {
    actor: &'a str,
    source_kind: &'a str,
    request_id: Option<&'a str>,
    route: &'static str,
}

/// Build the failed-audit record for a rejected re-run.
const fn rerun_failure_record<'a>(
    ctx: &'a RerunAuditCtx<'a>,
    target_id: Option<&'a str>,
    error_summary: &'a str,
) -> NewAuditRecord<'a> {
    NewAuditRecord {
        actor: ctx.actor,
        operation: OP_WORKFLOW_RERUN,
        target_type: TARGET_WORKFLOW,
        target_id,
        route_or_command: ctx.route,
        request_id: ctx.request_id,
        idempotency_key: None,
        status: STATUS_FAILED,
        error_summary: Some(error_summary),
        shard_id: None,
        source: ctx.source_kind,
    }
}

/// Best-effort failed-audit on the CALLER'S connection (issue #777).
///
/// Every rejection after `db_conn_for_execution` succeeded must use this form. A
/// second pool connection, acquired while the caller still holds one, stalls a
/// size-1 pool until the checkout times out. The audit then silently no-ops. On a
/// multi-shard deployment the pool-acquiring form also lands the row on the DEFAULT
/// shard instead of the execution's own. This mirrors the connection-threading
/// `audit_decoded_read` adopted for the same reason (issue #608).
async fn audit_rerun_failure_on(
    conn: &mut AsyncPgConnection,
    ctx: &RerunAuditCtx<'_>,
    target_id: Option<&str>,
    error_summary: &str,
) {
    let record = rerun_failure_record(ctx, target_id, error_summary);
    let _ = audit::insert_audit(conn, &record).await;
}

/// Best-effort failed-audit for the rejections that happen BEFORE a connection
/// exists (a malformed execution id or body). Acquires its own connection on
/// the default shard, which is the only shard resolvable at that point.
async fn audit_rerun_failure_via_pool(
    api_state: &HarvestApiState,
    ctx: &RerunAuditCtx<'_>,
    target_id: Option<&str>,
    error_summary: &str,
) {
    let Ok(pool) = api_state.storage_pool() else {
        return;
    };
    let Ok(mut conn) = acquire_conn(pool.default_pool()).await else {
        return;
    };
    audit_rerun_failure_on(&mut conn, ctx, target_id, error_summary).await;
}

/// `POST /workflows/{id}/rerun` — operator re-run of a terminal workflow
/// (issue #777).
///
/// Starts a BRAND-NEW execution from the source run's recorded start
/// parameters. Admin-only, audited under [`OP_WORKFLOW_RERUN`] against the
/// SOURCE execution id. The response never echoes the input payload.
#[allow(clippy::too_many_lines)] // mirrors the start route's validation ladder
pub(super) async fn rerun_workflow(
    Extension(api_state): Extension<HarvestApiState>,
    Path(id): Path<String>,
    headers: axum::http::HeaderMap,
    // Optional body (the contract marks it `required: false`). Use raw `Bytes`
    // rather than `Option<Json<…>>`. axum 0.8's optional-JSON extractor still
    // rejects a zero-byte body sent with `Content-Type: application/json`. So a
    // body-less re-run would 422 before the defaulted path runs.
    body: axum::body::Bytes,
) -> axum::response::Response {
    use axum::response::IntoResponse as _;

    let (actor, source_kind, request_id) = audit_context(&headers, &api_state);
    let route = "POST /workflows/{id}/rerun";
    let audit_ctx = RerunAuditCtx {
        actor: &actor,
        source_kind: &source_kind,
        request_id: request_id.as_deref(),
        route,
    };

    // Parse the execution id FIRST (issue #777). Once a well-formed shard-encoded
    // id is known, every later rejection can audit through the execution's OWNING
    // shard via `db_conn_for_execution`. That includes a malformed body, below. The
    // pool-acquiring default-shard fallback is the only form usable before an id is
    // known at all. A malformed id (or a request malformed in both ways) still
    // audits via the pool, unchanged.
    let exec_id = match parse_execution_id(&id) {
        Ok(eid) => eid,
        Err(e) => {
            audit_rerun_failure_via_pool(
                &api_state,
                &audit_ctx,
                Some(&id),
                "malformed execution id",
            )
            .await;
            return e.into_response();
        }
    };
    let exec_id_str = exec_id.to_string();

    let request: RerunWorkflowRequest = if body.is_empty() {
        RerunWorkflowRequest::default()
    } else {
        match serde_json::from_slice(&body) {
            Ok(r) => r,
            Err(e) => {
                // The id is well-formed, so route this audit through the
                // execution's own shard rather than the default-shard pool fallback
                // (issue #777). Suppose a multi-shard deployment has a healthy source
                // shard but an unavailable default shard. The pool-acquiring form
                // would then silently drop this audit, even though the owning
                // connection could have recorded it. If the owning shard itself is
                // unreachable, there is genuinely no connection to audit through.
                // Skip, matching every other `db_conn_for_execution` failure in this
                // handler (below).
                if let Ok(mut c) = db_conn_for_execution(&api_state, exec_id).await {
                    audit_rerun_failure_on(
                        &mut c,
                        &audit_ctx,
                        Some(&exec_id_str),
                        "malformed JSON body",
                    )
                    .await;
                }
                return AutumnError::bad_request_msg(format!("invalid JSON body: {e}"))
                    .into_response();
            }
        }
    };

    // issue #1353: reject an explicit empty workflow_id override before the
    // main connection is acquired below. Mirrors the malformed-JSON-body
    // audit just above: the id is well-formed, so audit through the
    // execution's own shard.
    if let Err(resp) = reject_empty_workflow_id(request.workflow_id.as_deref()) {
        if let Ok(mut c) = db_conn_for_execution(&api_state, exec_id).await {
            audit_rerun_failure_on(
                &mut c,
                &audit_ctx,
                Some(&exec_id_str),
                "empty workflow_id override",
            )
            .await;
        }
        return resp;
    }

    // From here on every failure audit rides the CALLER'S connection. Acquiring a
    // second pool connection while this one is held deadlocks a size-1 pool, and
    // the audit then silently no-ops. On a multi-shard deployment the
    // pool-acquiring form also writes the row to the DEFAULT shard, not the
    // execution's own. Mirrors `audit_decoded_read`'s conn-threading (#608).
    let mut conn = match db_conn_for_execution(&api_state, exec_id).await {
        Ok(c) => c,
        Err(e) => return e.into_response(),
    };

    let source = match load_execution(&mut conn, exec_id).await {
        Ok(s) => s,
        Err(e) => {
            // Not necessarily "not found": a DB failure surfaces here too and
            // maps to 500, so record the real error rather than a fixed string.
            audit_rerun_failure_on(&mut conn, &audit_ctx, Some(&exec_id_str), &e.to_string()).await;
            return map_error(e).into_response();
        }
    };

    // Fail closed if the runtime is not installed (the boot window). `conn` and
    // `exec_id_str` are already in scope. So, like every other rejection path in
    // this handler, this audits through the caller's own connection. It never
    // silently drops an observable mutation attempt from the trail
    // (issue #605/#777).
    let runtime = match api_state.runtime() {
        Ok(rt) => rt,
        Err(e) => {
            audit_rerun_failure_on(&mut conn, &audit_ctx, Some(&exec_id_str), &e.to_string()).await;
            return map_error(e).into_response();
        }
    };

    // The workflow type must still be registered on this node — otherwise the
    // fresh run would immediately wedge in HandlerNotFound replay failure.
    if !runtime
        .registry
        .workflows
        .contains_key(&source.workflow_name)
    {
        audit_rerun_failure_on(
            &mut conn,
            &audit_ctx,
            Some(&exec_id_str),
            "workflow type not registered",
        )
        .await;
        return AutumnError::not_found_msg(format!(
            "workflow type '{}' is not registered on this node",
            source.workflow_name
        ))
        .into_response();
    }

    if runtime.is_registered_dag(&source.workflow_name) {
        audit_rerun_failure_on(
            &mut conn,
            &audit_ctx,
            Some(&exec_id_str),
            "registered DAG cannot be re-run via workflow route",
        )
        .await;
        return AutumnError::bad_request_msg(format!(
            "workflow '{}' is a registered DAG; use POST /dags/{}/trigger or the \
             DAG retry route instead",
            source.workflow_name, source.workflow_name
        ))
        .into_response();
    }

    // The EFFECTIVE input decides key resolution for every policy below.
    let input_override = request.input_override();

    // issue #373: validate an explicitly supplied OVERRIDE against the target
    // workflow's published input schema, at the edge, before anything is
    // started. "Validate the override, not the clone": a VERBATIM clone is
    // deliberately never re-validated. A run started under an older or looser
    // schema must stay re-runnable. Re-validating the clone would silently strand
    // every historical run of that workflow type once an author tightened the
    // schema. That is exactly when re-running matters.
    if let Some(ref override_input) = input_override
        && let Some(info) = runtime.registry.workflows.get(&source.workflow_name)
        && let Err(violations) = info.validate_input(override_input)
    {
        audit_rerun_failure_on(
            &mut conn,
            &audit_ctx,
            Some(&exec_id_str),
            "input validation failed",
        )
        .await;
        return (
            StatusCode::BAD_REQUEST,
            Json(serde_json::json!({
                "error": "input validation failed",
                "violations": violations,
            })),
        )
            .into_response();
    }

    // The start path encodes the input itself, so it gets the plaintext
    // (issue #1979).
    let effective_input = if let Some(input) = input_override.clone() {
        input
    } else if let Ok(input) = api_state.payload_codecs().decode_column(&source.input) {
        input
    } else {
        // A rejected re-run is audited like every other rejection.
        audit_rerun_failure_on(
            &mut conn,
            &audit_ctx,
            Some(&exec_id_str),
            "stored input could not be decoded",
        )
        .await;
        return map_error(undecodable_stored_payload()).into_response();
    };

    // Deferred-start policies are incompatible with a re-run. They admit the start
    // without creating an execution. So there is no execution_id to return, and
    // the 201 contract cannot be honoured.
    let deferred_reason = if workflow_has_resolving_debounce(
        &runtime.registry,
        &source.workflow_name,
        &effective_input,
    ) {
        Some("debounce")
    } else if workflow_resolving_throttle(
        &runtime.registry,
        &source.workflow_name,
        &effective_input,
    )
    .is_some()
    {
        Some("throttle")
    } else if runtime
        .registry
        .workflows
        .get(&source.workflow_name)
        .and_then(|info| info.batch.as_ref())
        .is_some_and(|policy| {
            autumn_harvest::debounce::resolve_debounce_key(&policy.key_expr, &effective_input)
                .is_some()
        })
    {
        Some("batch")
    } else {
        None
    };
    if let Some(kind) = deferred_reason {
        audit_rerun_failure_on(
            &mut conn,
            &audit_ctx,
            Some(&exec_id_str),
            &format!("workflow carries a {kind} policy; re-run is unsupported"),
        )
        .await;
        return AutumnError::bad_request_msg(format!(
            "workflow '{}' carries a {kind} policy, which defers the start and returns no \
             execution id; re-run cannot honour its contract. Start it explicitly via \
             POST /workflows/{}/start instead.",
            source.workflow_name, source.workflow_name
        ))
        .into_response();
    }

    // issue #605 (PR #1152): a re-run clones the source's stored
    // `completion_callbacks` VERBATIM (below). A target may have been admissible
    // when the source started but has since been dropped from the SSRF allowlist.
    // Such a target must be re-validated here. Otherwise the rerun silently
    // succeeds (201, possibly sealing the source), while the actual delivery
    // attempt is skipped without error. That skip happens in the live-policy
    // re-validation inside `enqueue_completion_deliveries`, which only emits a
    // `tracing::warn!` and never tells the caller. Both
    // `api_state.completion_callback_ssrf_policy()` and the process-global
    // `GLOBAL_CALLBACK_CONFIG` that scanner consults are installed from the SAME
    // `built.completion_callback_config()` at plugin startup. So this check
    // predicts the delivery-time outcome exactly.
    //
    // This is deliberately the OPPOSITE call from the input-schema decision above
    // ("validate the override, not the clone"). A run started under a now-looser
    // input schema is still perfectly re-runnable with its old, valid input.
    // Re-validating it would only strand a legitimate re-run for no safety
    // benefit. A stale callback target has no such benign fallback. Silently
    // accepting it just defers a real failure to a place nobody is watching. So the
    // clone IS re-validated here, and the whole re-run is rejected before anything
    // is started or the source is touched. This mirrors the normal start route's
    // own all-or-nothing target validation.
    if let Some(raw) = source.completion_callbacks.clone() {
        let targets: Vec<autumn_harvest::completion_callback::CallbackTarget> =
            match serde_json::from_value(raw) {
                Ok(t) => t,
                Err(e) => {
                    audit_rerun_failure_on(
                        &mut conn,
                        &audit_ctx,
                        Some(&exec_id_str),
                        "malformed stored completion_callbacks",
                    )
                    .await;
                    return AutumnError::bad_request_msg(format!(
                        "source execution {exec_id} has an unparseable stored \
                         completion_callbacks value ({e}); re-run cannot faithfully clone it"
                    ))
                    .into_response();
                }
            };
        let policy = api_state.completion_callback_ssrf_policy();
        for target in &targets {
            if let Err(rejection) =
                autumn_harvest::completion_callback::validate_target_url(&target.url, &policy)
            {
                audit_rerun_failure_on(
                    &mut conn,
                    &audit_ctx,
                    Some(&exec_id_str),
                    "completion callback target no longer admissible",
                )
                .await;
                return (
                    StatusCode::UNPROCESSABLE_ENTITY,
                    Json(serde_json::json!({
                        "error": "completion callback target rejected",
                        "url": target.url,
                        "rejection": rejection,
                    })),
                )
                    .into_response();
            }
        }
    }

    // Effective input cap (issue #252): a per-workflow cap RAISES the global.
    let effective_wf_cap = runtime
        .registry
        .workflows
        .get(&source.workflow_name)
        .and_then(|info| info.max_input_bytes)
        .map_or(runtime.registry.max_workflow_input_bytes, |per_wf| {
            per_wf.max(runtime.registry.max_workflow_input_bytes)
        });

    // Per-key concurrency (issue #247), resolved against the EFFECTIVE input.
    let (concurrency_key, concurrency_limit, concurrency_on_conflict) = runtime
        .registry
        .concurrency_policy(&source.workflow_name)
        .map_or(
            (
                None,
                None,
                autumn_harvest::concurrency::ConcurrencyOnConflict::Defer,
            ),
            |policy| {
                let key = autumn_harvest::concurrency::resolve_concurrency_key(
                    policy.key_expr,
                    &effective_input,
                );
                (key, Some(policy.limit), policy.on_conflict)
            },
        );

    let metrics_ref: Option<&(dyn autumn_harvest::telemetry::MetricsRecorder + Send + Sync)> =
        Some(runtime.registry.telemetry().metrics.as_ref());

    let rerun_request = autumn_harvest::execution::RerunRequest {
        input_override: input_override.clone(),
        workflow_id_override: request.workflow_id.as_deref(),
        started_by: Some(actor.as_str()),
        concurrency_key,
        concurrency_limit,
        concurrency_on_conflict,
        max_workflow_input_bytes: effective_wf_cap,
        max_execution_timeout_ceiling: api_state
            .max_workflow_execution_timeout()
            .and_then(autumn_harvest::time::from_std_bounded),
        max_workflow_chain_timeout_ceiling: api_state
            .max_workflow_chain_timeout()
            .and_then(autumn_harvest::time::from_std_bounded),
        max_workflow_attempts_ceiling: api_state.max_workflow_attempts(),
        trace_context: runtime.registry.telemetry().capture_trace_context(),
    };

    let result = autumn_harvest::execution::rerun_workflow_execution_with_codecs(
        &mut conn,
        exec_id,
        rerun_request,
        metrics_ref,
        runtime.registry.payload_codecs(),
    )
    .await;

    match result {
        Ok(outcome) => {
            // Propagate a success-audit write failure (issue #777). This matches
            // `cancel_workflow`/`terminate_workflow`, the adjacent single-execution
            // admin mutations. Both `.map_err(map_error)?` this same insert rather
            // than swallowing it. The re-run is already durable by this point. But
            // an unrecorded success is an admin mutation missing from the audit
            // trail. This row is also the ONLY durable place `source_prior_state`
            // survives once the source is sealed to CONTINUED_AS_NEW. Losing the
            // write silently would lose that detail for good. A client that sees
            // this 500 and retries hits the state gate cleanly (the source is
            // already sealed). So this can never double-start a run.
            //
            // `error_summary` is the free-text detail column on a succeeded
            // row (precedent: the scheduler's `skipped_overlap` / `deferred`
            // rows).
            let prior_state_detail = format!("reran from state {}", outcome.source_prior_state);
            let ar = NewAuditRecord {
                actor: &actor,
                operation: OP_WORKFLOW_RERUN,
                target_type: TARGET_WORKFLOW,
                target_id: Some(exec_id_str.as_str()),
                route_or_command: route,
                request_id: request_id.as_deref(),
                idempotency_key: None,
                status: STATUS_SUCCEEDED,
                error_summary: Some(prior_state_detail.as_str()),
                shard_id: Some(source.shard_id),
                source: &source_kind,
            };
            if let Err(e) = audit::insert_audit(&mut conn, &ar).await {
                return map_error(e).into_response();
            }
            (
                axum::http::StatusCode::CREATED,
                Json(RerunWorkflowResponse {
                    ok: true,
                    execution_id: outcome.exec_id.to_string(),
                    workflow_name: outcome.workflow_name,
                    workflow_id: outcome.workflow_id,
                    state: outcome.state,
                    reran_from: outcome.reran_from.to_string(),
                    source_prior_state: outcome.source_prior_state,
                }),
            )
                .into_response()
        }
        Err(HarvestError::AdmissionBlocked { gate_id, reason }) => {
            audit_rerun_failure_on(
                &mut conn,
                &audit_ctx,
                Some(&exec_id_str),
                &format!("admission blocked by gate {gate_id}"),
            )
            .await;
            (
                StatusCode::SERVICE_UNAVAILABLE,
                Json(serde_json::json!({
                    "error": "admission blocked",
                    "gate_id": gate_id,
                    "reason": reason,
                })),
            )
                .into_response()
        }
        Err(HarvestError::AlreadyExists {
            existing_exec_id,
            existing_state,
        }) => {
            audit_rerun_failure_on(
                &mut conn,
                &audit_ctx,
                Some(&exec_id_str),
                "target workflow_id already exists",
            )
            .await;
            (
                axum::http::StatusCode::CONFLICT,
                Json(AlreadyExistsResponse {
                    existing_execution_id: existing_exec_id.to_string(),
                    existing_state,
                }),
            )
                .into_response()
        }
        Err(e @ HarvestError::Config(_)) => {
            let msg = e.to_string();
            audit_rerun_failure_on(&mut conn, &audit_ctx, Some(&exec_id_str), &msg).await;
            conflict_from(e).into_response()
        }
        Err(e) => {
            let msg = e.to_string();
            audit_rerun_failure_on(&mut conn, &audit_ctx, Some(&exec_id_str), &msg).await;
            start_error_response(e)
        }
    }
}

/// Build a `409 Conflict` response from a state-conflict error (issue #383).
///
/// Many callers besides cancel/pause/rerun route their own distinct
/// state-conflict messages through this same helper as `Config`. Examples:
/// `POST /admin/build-routing/ramp` without a base policy, and `retry-now`
/// on a non-`PENDING` task. So the match below defaults every `Config` to
/// 409.
///
/// Two known exceptions are surfaced on the same cancel/terminate call path.
/// Both are operational or data-integrity failures, not resource-state
/// conflicts. One is `resolve_live_attempt_id`'s retry-chain max-depth guard
/// (issue #843). The other is `apply_parent_close_cascade`'s parse of a
/// corrupted stored `parent_close_policy` column (issue #1445).
///
/// [`HarvestError::RetryChainMaxDepthExceeded`] and
/// [`HarvestError::InvalidParentClosePolicy`] each exclude their case by its
/// own distinct variant, not by inspecting message text (issue #1445). A
/// substring match is spoofable: caller-controlled text can land inside an
/// unrelated `Config` message, for example a queue name. That risks two
/// failure directions -- wrongly admitting an unrelated conflict into 409,
/// or wrongly excluding a genuine one.
pub(super) fn conflict_from(error: HarvestError) -> AutumnError {
    match error {
        error @ (HarvestError::RetryChainMaxDepthExceeded { .. }
        | HarvestError::InvalidParentClosePolicy { .. }) => map_error(error),
        // Every `Config` is a genuine state conflict, surfaced by the core in
        // that shape, and maps to 409. Everything else -- NotFound (404),
        // Database (500), etc. -- flows through the normal mapper so a real
        // persistence failure is not masked as a conflict.
        HarvestError::Config(msg) => {
            AutumnError::bad_request_msg(msg).with_status(axum::http::StatusCode::CONFLICT)
        }
        other => map_error(other),
    }
}

/// `POST /workflows/{id}/pause` — halt new command dispatch for an execution
/// (issue #383). Returns 200 on success, 409 if the workflow is already
/// terminal, 404 if not found, 400 if the reason exceeds the length cap.
pub(super) async fn pause_workflow(
    Extension(api_state): Extension<HarvestApiState>,
    Path(id): Path<String>,
    headers: axum::http::HeaderMap,
    // The body is optional (issue #383). A pause without a reason is the
    // common case. A required `Json` extractor would reject a POST with no
    // body or no content type.
    request: Option<Json<PauseWorkflowRequest>>,
) -> Result<(axum::http::StatusCode, Json<PauseWorkflowResponse>), AutumnError> {
    let (actor, source, request_id) = audit_context(&headers, &api_state);
    let route = "POST /workflows/{id}/pause";
    let request = request.map(|Json(body)| body).unwrap_or_default();

    let exec_id = parse_execution_id(&id)?;
    // Reject an over-long reason at the boundary (400) so the only conflicts the
    // core can return below are genuine state conflicts (mapped to 409).
    if let Some(reason) = request.reason.as_deref()
        && reason.chars().count() > autumn_harvest::execution::MAX_PAUSE_REASON_LEN
    {
        return Err(AutumnError::bad_request_msg(format!(
            "pause reason exceeds {} characters",
            autumn_harvest::execution::MAX_PAUSE_REASON_LEN
        )));
    }

    let mut conn = db_conn_for_execution(&api_state, exec_id).await?;
    let exec_id_str = exec_id.to_string();
    let metrics_ref = metrics_recorder_or_noop(&api_state);

    // Issue #843: route to the live attempt of the retry chain (#523). Pause
    // accepts only a `RUNNING`/`PAUSED` row. An unrouted pause of a retried
    // run gets 409 from its sealed `FAILED` predecessor. That denies the
    // operator the one reversible containment lever.
    //
    // `pause_live_attempt` binds each resolved hop to its own real shard
    // internally (issue #1596 follow-up review, comment 4052389744), rather
    // than trusting `conn` to already be there.
    let result = autumn_harvest::execution::pause_live_attempt(
        &mut conn,
        exec_id,
        request.reason.as_deref(),
        &actor,
        metrics_ref.as_ref(),
    )
    .await;

    let (status, error_summary) = match &result {
        Ok(_) => (STATUS_SUCCEEDED, None),
        Err(e) => (STATUS_FAILED, Some(e.to_string())),
    };
    // Issue #843: audit the execution actually paused (see `cancel_workflow`).
    let audited_id = result
        .as_ref()
        .map_or_else(|_| exec_id_str.clone(), |p| p.exec_id.to_string());
    let ar = NewAuditRecord {
        actor: &actor,
        operation: OP_WORKFLOW_PAUSE,
        target_type: TARGET_WORKFLOW,
        target_id: Some(audited_id.as_str()),
        route_or_command: route,
        request_id: request_id.as_deref(),
        idempotency_key: None,
        status,
        error_summary: error_summary.as_deref(),
        shard_id: None,
        source: &source,
    };
    let _ = audit::insert_audit(&mut conn, &ar).await;

    match result {
        Ok(paused) => Ok((
            axum::http::StatusCode::OK,
            Json(PauseWorkflowResponse {
                ok: true,
                execution_id: paused.exec_id.to_string(),
                state: paused.state,
                reason: paused.reason,
                actor: paused.actor,
                newly_paused: paused.newly_paused,
                paused_at: paused.paused_at,
            }),
        )),
        Err(e) => Err(conflict_from(e)),
    }
}

/// `POST /workflows/{id}/resume` — re-arm a paused execution (issue #383).
/// Returns 200 on success and 404 if not found. A resume of a running or
/// terminal execution is a 200 no-op with `newly_resumed: false` (issue #609,
/// AC7). So an operator retry never errors after the run resumed or
/// completed. Terminate's `newly_terminated: false` sets the precedent.
pub(super) async fn resume_workflow(
    Extension(api_state): Extension<HarvestApiState>,
    Path(id): Path<String>,
    headers: axum::http::HeaderMap,
) -> Result<(axum::http::StatusCode, Json<ResumeWorkflowResponse>), AutumnError> {
    let (actor, source, request_id) = audit_context(&headers, &api_state);
    let route = "POST /workflows/{id}/resume";

    let exec_id = parse_execution_id(&id)?;
    let mut conn = db_conn_for_execution(&api_state, exec_id).await?;
    let exec_id_str = exec_id.to_string();
    let metrics_ref = metrics_recorder_or_noop(&api_state);

    // Issue #843: route to the live attempt of the retry chain (#523). Resume is
    // an idempotent no-op on a non-paused row. An unrouted resume of a retried
    // run reports success while the paused live attempt stays parked.
    //
    // `resume_live_attempt` binds each resolved hop to its own real shard
    // internally (issue #1596 follow-up review, comment 4052389744), rather
    // than trusting `conn` to already be there.
    let result = autumn_harvest::execution::resume_live_attempt(
        &mut conn,
        exec_id,
        &actor,
        metrics_ref.as_ref(),
    )
    .await;

    let (status, error_summary) = match &result {
        Ok(_) => (STATUS_SUCCEEDED, None),
        Err(e) => (STATUS_FAILED, Some(e.to_string())),
    };
    // Issue #843: audit the execution actually resumed (see `cancel_workflow`).
    let audited_id = result
        .as_ref()
        .map_or_else(|_| exec_id_str.clone(), |r| r.exec_id.to_string());
    let ar = NewAuditRecord {
        actor: &actor,
        operation: OP_WORKFLOW_RESUME,
        target_type: TARGET_WORKFLOW,
        target_id: Some(audited_id.as_str()),
        route_or_command: route,
        request_id: request_id.as_deref(),
        idempotency_key: None,
        status,
        error_summary: error_summary.as_deref(),
        shard_id: None,
        source: &source,
    };
    let _ = audit::insert_audit(&mut conn, &ar).await;

    match result {
        Ok(resumed) => Ok((
            axum::http::StatusCode::OK,
            Json(ResumeWorkflowResponse {
                ok: true,
                execution_id: resumed.exec_id.to_string(),
                state: resumed.state,
                actor: resumed.actor,
                pause_duration_secs: resumed.pause_duration_secs,
                newly_resumed: resumed.newly_resumed,
            }),
        )),
        Err(e) => Err(conflict_from(e)),
    }
}

#[cfg(test)]
mod metrics_recorder_or_noop_tests {
    use super::{HarvestApiState, metrics_recorder_or_noop};

    // Pins the fallback that cancel/terminate/pause/resume share (clone
    // class, PR #2576). Six call sites once resolved this fallback on their
    // own. Five now call this function instead. This test pins the one
    // behavior all six already agreed on.
    #[test]
    fn falls_back_to_a_disabled_recorder_before_the_runtime_attaches() {
        let state = HarvestApiState::new();
        let recorder = metrics_recorder_or_noop(&state);
        assert!(!recorder.is_enabled());
    }
}
