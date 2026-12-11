//! Routes that address a workflow by its business id.

use super::audit_list::audit_context;
use super::children::list_workflow_children;
use super::db_access::acquire_conn;
use super::errors::map_error;
use super::lifecycle::{cancel_workflow, pause_workflow, resume_workflow};
use super::reserved_names::{AnswerRouteForm, RefusalAudit, refuse_reserved_signal};
use super::signal_query::{
    QueryWorkflowResponse, query_workflow, query_workflow_post, signal_request_key, signal_workflow,
};
use super::stack::get_workflow_stack;
use super::state::HarvestApiState;
use super::workflow_bodies::{CancelWorkflowRequest, PauseWorkflowRequest, SignalQuery};
use super::workflow_read::{get_workflow, get_workflow_result};
use autumn_harvest::audit::{
    self, OP_WORKFLOW_CANCEL, OP_WORKFLOW_PAUSE, OP_WORKFLOW_RESUME, OP_WORKFLOW_SIGNAL,
    STATUS_FAILED, TARGET_WORKFLOW,
};
use autumn_harvest::error::HarvestError;
use autumn_harvest::models::NewAuditRecord;
use autumn_harvest::types::ExecutionId;
use autumn_web::error::AutumnError;
use autumn_web::reexports::axum;
use autumn_web::session::Session;
use axum::body::Bytes;
use axum::extract::{Path, Query};
use axum::http::StatusCode;
use axum::response::IntoResponse;
use axum::{Extension, Json};
use serde_json::Value;

// Embedders assign a business `(workflow_name, workflow_id)` at start. These routes act on the
// *current* run of that pair, with no list-then-act round trip. They reach the live run even after
// a continue-as-new or reset fork. A cached `exec_id` targets the stale predecessor. Each handler
// resolves the pair to an `ExecutionId` and DELEGATES to the `exec_id` handler. So the exec-id
// surface stays backward compatible. Every response carries the resolved `execution_id` in the
// `X-Harvest-Execution-Id` header, even with an empty body. A JSON body carries it too.

/// Response header carrying the resolved internal `execution_id` on every business-id
/// (`/workflows/by-id/...`) response.
pub const HEADER_EXECUTION_ID: &str = "x-harvest-execution-id";

/// Attach the resolved `execution_id` to a response via the `X-Harvest-Execution-Id` header.
/// Uniform across every by-id route, so even an empty-body response (e.g. `/result` 204) names its
/// run.
fn insert_exec_id_header(resp: &mut axum::response::Response, exec_id: ExecutionId) {
    if let Ok(value) = axum::http::HeaderValue::from_str(&exec_id.to_string()) {
        resp.headers_mut().insert(
            axum::http::HeaderName::from_static(HEADER_EXECUTION_ID),
            value,
        );
    }
}

/// Convert a delegated `Result<T, AutumnError>` into a response and stamp the
/// resolved `execution_id` header. Used by by-id handlers whose delegate
/// already carries `execution_id` (or an equivalent id) in its body.
fn finalize_by_id<T: IntoResponse>(
    out: Result<T, AutumnError>,
    exec_id: ExecutionId,
) -> axum::response::Response {
    let mut resp = match out {
        Ok(value) => value.into_response(),
        Err(error) => error.into_response(),
    };
    insert_exec_id_header(&mut resp, exec_id);
    resp
}

/// Resolve `(workflow_name, workflow_id)` to the current run's `ExecutionId`. Returns a clean `404`
/// (never `500`) when the key is genuinely unknown, and `503` (never a false `404`) when a shard
/// cannot be queried.
///
/// **Shard strategy — fan out across every *expected* shard.** The function
/// queries every shard and does not trust one rendezvous-hash fast path.
/// `ShardRouter::pick_for_new_workflow` can drift from where a run lives once
/// the writable shard subset changes. See the KNOWN LIMITATION on
/// `pick_for_idempotency_key`. A fast path that misses could resolve a live run
/// to `404`. [`shard_fanout::expected_shards`] gives the shard set. It unions
/// the live pools of this process with the router's `readable_shards` and
/// `default_shard`. So a known shard with no pool here yet, as in a shard-add
/// rollout, is not silently skipped.
///
/// **Correctness over availability (multi-shard degraded mode).** An *expected*
/// shard with no pool here, or with no connection, gives a `503` for the whole
/// resolution, not a silent skip. The run can live on the un-queried shard, so
/// a `404` would be a false negative. On the single-shard default this never
/// triggers, because the one shard always has a pool. `expected_shards` then
/// yields one shard, so this costs one query. A later refinement could try the
/// rendezvous-hash shard first and fan out only on a miss.
///
/// The fan-out is **sequential** — one connection held at a time — so it is
/// safe against a pool sized down to a single connection. Per-shard candidates
/// are merged by the pure `select_resolved_run` (active-run-first, else
/// most-recent terminal).
pub async fn resolve_workflow_by_business_id(
    api_state: &HarvestApiState,
    workflow_name: &str,
    workflow_id: &str,
) -> Result<ExecutionId, AutumnError> {
    // Reject an empty workflow_id uniformly across the whole by-id route family, before any shard
    // fan-out. `matchit` cannot bind an empty FINAL path segment. The base route
    // (`GET.../{name}/{id}`) therefore 404'd at the router for such a value. Every sibling route
    // resolved it instead, because its empty id lands on a non-final segment (e.g.
    // `.../{id}/stack`). That made the family inconsistent for one identifier. Rejecting it here,
    // ahead of resolution, makes all ten routes answer 400 alike, regardless of which
    // router-matching quirk let the request through.
    if workflow_id.is_empty() {
        return Err(AutumnError::bad_request_msg(
            "workflow_id must not be empty",
        ));
    }
    let pools = crate::shard_fanout::pools_by_shard(api_state);
    let expected = crate::shard_fanout::expected_shards(api_state, &pools);
    let mut candidates = Vec::new();
    for shard_id in &expected {
        let Some(shard_pool) = pools.get(shard_id) else {
            // The router knows this shard but this process has no pool for it
            // yet (mid a shard-add rollout). It cannot be queried, so nothing can
            // rule out that the run lives there — fail closed with 503 rather
            // than risk a false 404.
            return Err(AutumnError::service_unavailable_msg(format!(
                "shard {shard_id} has no configured storage pool; cannot resolve \
                 (workflow_name={workflow_name}, workflow_id={workflow_id}) \
                 without risking a false 404"
            )));
        };
        // `acquire_conn` maps a pool/connection failure to 503, so a genuinely
        // unreachable shard also fails closed rather than being silently skipped.
        let mut conn = acquire_conn(shard_pool).await?;
        if let Some(run) = autumn_harvest::execution::resolve_execution_id_by_workflow_id(
            &mut conn,
            workflow_name,
            workflow_id,
        )
        .await
        .map_err(map_error)?
        {
            candidates.push(run);
        }
    }
    autumn_harvest::execution::select_resolved_run(candidates)
        .map(|run| run.exec_id)
        .ok_or_else(|| {
            map_error(HarvestError::NotFound(format!(
                "no workflow execution for (workflow_name={workflow_name}, \
                 workflow_id={workflow_id})"
            )))
        })
}

/// Write a `STATUS_FAILED` audit row for a *mutating* by-id handler whose `(workflow_name,
/// workflow_id)` resolution failed.
///
/// Mirrors the failed-attempt audit of the exec-id handlers. For example, the
/// malformed-id and cancel-error paths of `cancel_workflow` both write a
/// `STATUS_FAILED` row before they return. Without this, a signal, cancel,
/// pause or resume on an unresolvable business id left no audit trail.
/// Best-effort: a failed audit write never fails the request. The audit
/// `target_id` is the unresolved business id (`"{workflow_name}/{workflow_id}"`).
/// `route_or_command` is the by-id route, so the provenance is accurate.
pub(super) async fn audit_by_id_resolution_failure(
    api_state: &HarvestApiState,
    headers: &axum::http::HeaderMap,
    operation: &str,
    route: &str,
    workflow_name: &str,
    workflow_id: &str,
    idempotency_key: Option<&str>,
) {
    let (actor, source, request_id) = audit_context(headers, api_state);
    let target_id = format!("{workflow_name}/{workflow_id}");
    if let Ok(pool) = api_state.storage_pool()
        && let Ok(mut conn) = acquire_conn(pool.default_pool()).await
    {
        let ar = NewAuditRecord {
            actor: &actor,
            operation,
            target_type: TARGET_WORKFLOW,
            target_id: Some(target_id.as_str()),
            route_or_command: route,
            request_id: request_id.as_deref(),
            idempotency_key,
            status: STATUS_FAILED,
            error_summary: Some("business-id resolution failed"),
            shard_id: None,
            source: &source,
        };
        let _ = audit::insert_audit(&mut conn, &ar).await;
    }
}

/// `GET /workflows/by-id/{workflow_name}/{workflow_id}` — describe by business id.
pub(super) async fn get_workflow_by_id(
    Extension(api_state): Extension<HarvestApiState>,
    Path((workflow_name, workflow_id)): Path<(String, String)>,
    headers: axum::http::HeaderMap,
    maybe_session: Option<Extension<Session>>,
) -> axum::response::Response {
    let exec_id =
        match resolve_workflow_by_business_id(&api_state, &workflow_name, &workflow_id).await {
            Ok(id) => id,
            Err(error) => return error.into_response(),
        };
    let out = get_workflow(
        Extension(api_state),
        Path(exec_id.to_string()),
        headers,
        maybe_session,
    )
    .await;
    finalize_by_id(out, exec_id)
}

/// `GET /workflows/by-id/{workflow_name}/` — literal-trailing-slash form of the base by-id route.
/// `matchit` cannot bind an empty FINAL path segment as `{workflow_id}`. This shape therefore needs
/// its own registration to reach a handler at all. Without it, axum answers a structural 404 ("no
/// route matches") before any application code runs. Delegates to [`get_workflow_by_id`] with
/// `workflow_id = ""`, which [`resolve_workflow_by_business_id`] rejects with 400 -- the same
/// answer every other by-id route gives for an empty id.
pub(super) async fn get_workflow_by_id_trailing_slash(
    Extension(api_state): Extension<HarvestApiState>,
    Path(workflow_name): Path<String>,
    headers: axum::http::HeaderMap,
    maybe_session: Option<Extension<Session>>,
) -> axum::response::Response {
    get_workflow_by_id(
        Extension(api_state),
        Path((workflow_name, String::new())),
        headers,
        maybe_session,
    )
    .await
}

/// `GET /workflows/by-id/{workflow_name}/{workflow_id}/result` — terminal-output projection by
/// business id. Header carries `execution_id` on all responses; the 200/204/long-poll semantics of
/// the delegate are preserved unchanged.
pub(super) async fn get_workflow_result_by_id(
    Extension(api_state): Extension<HarvestApiState>,
    Path((workflow_name, workflow_id)): Path<(String, String)>,
    axum::extract::RawQuery(raw_query): axum::extract::RawQuery,
    headers: axum::http::HeaderMap,
    maybe_session: Option<Extension<Session>>,
) -> axum::response::Response {
    // Reject a malformed query string before the business-id lookup. Otherwise an unknown
    // workflow_id or an unreachable shard would hide it behind a 404/503 instead of the documented
    // 400. The lookup would also run for a request that is always rejected. The delegate
    // (`get_workflow_result`) decodes `raw_query` again after resolution. That re-parse is cheap
    // and has no side effects.
    if let Err(response) =
        crate::strict_query::decode_or_autumn_error_response(raw_query.as_deref())
    {
        return response;
    }
    let exec_id =
        match resolve_workflow_by_business_id(&api_state, &workflow_name, &workflow_id).await {
            Ok(id) => id,
            Err(error) => return error.into_response(),
        };
    let mut resp = get_workflow_result(
        Extension(api_state),
        Path(exec_id.to_string()),
        axum::extract::RawQuery(raw_query),
        headers,
        maybe_session,
    )
    .await;
    insert_exec_id_header(&mut resp, exec_id);
    resp
}

/// `GET /workflows/by-id/{workflow_name}/{workflow_id}/stack` — pending work by business id.
pub(super) async fn get_workflow_stack_by_id(
    Extension(api_state): Extension<HarvestApiState>,
    Path((workflow_name, workflow_id)): Path<(String, String)>,
    headers: axum::http::HeaderMap,
    maybe_session: Option<Extension<Session>>,
) -> axum::response::Response {
    let exec_id =
        match resolve_workflow_by_business_id(&api_state, &workflow_name, &workflow_id).await {
            Ok(id) => id,
            Err(error) => return error.into_response(),
        };
    let out = get_workflow_stack(
        Extension(api_state),
        Path(exec_id.to_string()),
        headers,
        maybe_session,
    )
    .await;
    finalize_by_id(out, exec_id)
}

/// `GET /workflows/by-id/{workflow_name}/{workflow_id}/children` — child runs by business id.
pub(super) async fn list_workflow_children_by_id(
    Extension(api_state): Extension<HarvestApiState>,
    Path((workflow_name, workflow_id)): Path<(String, String)>,
    axum::extract::RawQuery(raw_query): axum::extract::RawQuery,
) -> axum::response::Response {
    // Same early-reject rationale as `get_workflow_result_by_id` above.
    if let Err(response) =
        crate::strict_query::decode_or_autumn_error_response(raw_query.as_deref())
    {
        return response;
    }
    let exec_id =
        match resolve_workflow_by_business_id(&api_state, &workflow_name, &workflow_id).await {
            Ok(id) => id,
            Err(error) => return error.into_response(),
        };
    let out = list_workflow_children(
        Extension(api_state),
        Path(exec_id.to_string()),
        axum::extract::RawQuery(raw_query),
    )
    .await;
    finalize_by_id(out, exec_id)
}

/// The route template of the by-id signal route.
const SIGNAL_BY_ID_ROUTE: &str =
    "POST /workflows/by-id/{workflow_name}/{workflow_id}/signal/{signal_name}";

/// `POST /workflows/by-id/{workflow_name}/{workflow_id}/signal/{signal_name}` — signal by business
/// id. The `SignalAck` body is re-wrapped to include the resolved `execution_id`.
pub(super) async fn signal_workflow_by_id(
    Extension(api_state): Extension<HarvestApiState>,
    Path((workflow_name, workflow_id, signal_name)): Path<(String, String, String)>,
    Query(query): Query<SignalQuery>,
    headers: axum::http::HeaderMap,
    Json(payload): Json<Value>,
) -> axum::response::Response {
    // Refuse a reserved name first, before the business id resolves. A forge
    // against an unknown id then gets `403`, not `404` (issue #2972).
    let (actor, source, request_id) = audit_context(&headers, &api_state);
    let target_id = format!("{workflow_name}/{workflow_id}");
    let key = signal_request_key(&headers, query.idempotency_key.clone());
    let refusal = RefusalAudit {
        request_id: request_id.as_deref(),
        idempotency_key: key.as_ref().ok().and_then(Option::as_deref),
        ..RefusalAudit::workflow(
            &actor,
            OP_WORKFLOW_SIGNAL,
            Some(&target_id),
            SIGNAL_BY_ID_ROUTE,
            &source,
        )
    };
    if let Some(response) = refuse_reserved_signal(
        &api_state,
        &signal_name,
        AnswerRouteForm::BusinessId,
        &refusal,
    )
    .await
    {
        return response;
    }
    let exec_id =
        match resolve_workflow_by_business_id(&api_state, &workflow_name, &workflow_id).await {
            Ok(id) => id,
            Err(error) => {
                audit_by_id_resolution_failure(
                    &api_state,
                    &headers,
                    OP_WORKFLOW_SIGNAL,
                    SIGNAL_BY_ID_ROUTE,
                    &workflow_name,
                    &workflow_id,
                    key.as_ref().ok().and_then(Option::as_deref),
                )
                .await;
                return error.into_response();
            }
        };
    let result = signal_workflow(
        Extension(api_state),
        Path((exec_id.to_string(), signal_name)),
        Query(query),
        headers,
        Json(payload),
    )
    .await;
    rewrap_by_id_signal_ack(result, exec_id).await
}

/// Re-wrap the response of a signal delivery for a by-id caller.
///
/// The by-id signal route and the by-id answer routes share it. Each stamps
/// the resolved execution id header on the response.
pub(super) async fn rewrap_by_id_signal_ack(
    result: axum::response::Response,
    exec_id: ExecutionId,
) -> axum::response::Response {
    // The delivery returns an opaque `Response`, so it can emit the field-level
    // schema-validation 400 body. On the 202 success path re-wrap the `{ok, signal_delivered}` ack
    // body with `execution_id`. Forward any error or validation response verbatim. Either way stamp
    // the resolved execution id header.
    let (parts, body) = result.into_parts();
    if parts.status == axum::http::StatusCode::ACCEPTED {
        let ack = axum::body::to_bytes(body, usize::MAX)
            .await
            .ok()
            .and_then(|bytes| serde_json::from_slice::<Value>(&bytes).ok())
            .unwrap_or_else(|| serde_json::json!({}));
        let mut out = serde_json::json!({
            "execution_id": exec_id.to_string(),
            "ok": ack.get("ok").cloned().unwrap_or(Value::Bool(true)),
            "signal_delivered": ack
                .get("signal_delivered")
                .cloned()
                .unwrap_or(Value::Bool(false)),
        });
        // Forward the routed-live-attempt marker when the inner handler set it, so a by-id caller
        // can also see that the retry chain moved.
        //
        // The two ids are distinct on purpose, and both are correct. `execution_id` and the
        // `X-Harvest-Execution-Id` header are what the BUSINESS KEY resolved to, per the unchanged
        // contract. `routed_execution_id` is the live attempt that got the signal. Rewriting
        // the id to the routed one would make the recorded handle of a by-id caller drift to an
        // inner attempt.
        if let Some(routed) = ack.get("routed_execution_id").cloned()
            && let Some(map) = out.as_object_mut()
        {
            map.insert("routed_execution_id".to_string(), routed);
        }
        let mut resp = (parts.status, Json(out)).into_response();
        insert_exec_id_header(&mut resp, exec_id);
        resp
    } else {
        let mut resp = axum::response::Response::from_parts(parts, body);
        insert_exec_id_header(&mut resp, exec_id);
        resp
    }
}

/// `GET /workflows/by-id/{workflow_name}/{workflow_id}/query/{query_name}` — query by business id.
/// The opaque handler return is wrapped as `{ "execution_id":..., "result": <value> }`.
pub(super) async fn query_workflow_by_id(
    Extension(api_state): Extension<HarvestApiState>,
    Path((workflow_name, workflow_id, query_name)): Path<(String, String, String)>,
) -> axum::response::Response {
    let exec_id =
        match resolve_workflow_by_business_id(&api_state, &workflow_name, &workflow_id).await {
            Ok(id) => id,
            Err(error) => return error.into_response(),
        };
    let result = query_workflow(
        Extension(api_state),
        Path((exec_id.to_string(), query_name)),
    )
    .await;
    match result {
        Ok(Json(value)) => {
            let body = serde_json::json!({
                "execution_id": exec_id.to_string(),
                "result": value,
            });
            let mut resp = Json(body).into_response();
            insert_exec_id_header(&mut resp, exec_id);
            resp
        }
        Err(error) => {
            let mut resp = error.into_response();
            insert_exec_id_header(&mut resp, exec_id);
            resp
        }
    }
}

/// `POST /workflows/by-id/{workflow_name}/{workflow_id}/query/{query_name}` — query with typed args
/// by business id. Wrapped as `{ "execution_id":..., "result": <value> }`.
pub(super) async fn query_workflow_post_by_id(
    Extension(api_state): Extension<HarvestApiState>,
    Path((workflow_name, workflow_id, query_name)): Path<(String, String, String)>,
    body: Bytes,
) -> axum::response::Response {
    let exec_id =
        match resolve_workflow_by_business_id(&api_state, &workflow_name, &workflow_id).await {
            Ok(id) => id,
            Err(error) => return error.into_response(),
        };
    let result = query_workflow_post(
        Extension(api_state),
        Path((exec_id.to_string(), query_name)),
        body,
    )
    .await;
    match result {
        Ok(Json(QueryWorkflowResponse { result })) => {
            let body = serde_json::json!({
                "execution_id": exec_id.to_string(),
                "result": result,
            });
            let mut resp = Json(body).into_response();
            insert_exec_id_header(&mut resp, exec_id);
            resp
        }
        Err(error) => {
            let mut resp = error.into_response();
            insert_exec_id_header(&mut resp, exec_id);
            resp
        }
    }
}

/// `POST /workflows/by-id/{workflow_name}/{workflow_id}/cancel` — cancel by business id.
/// Admin-guarded at the route layer (parity with the exec-id counterpart). `CancelWorkflowResponse`
/// already carries `execution_id`. The header is added so every by-id response carries it.
pub(super) async fn cancel_workflow_by_id(
    Extension(api_state): Extension<HarvestApiState>,
    Path((workflow_name, workflow_id)): Path<(String, String)>,
    headers: axum::http::HeaderMap,
    Json(request): Json<CancelWorkflowRequest>,
) -> axum::response::Response {
    let exec_id =
        match resolve_workflow_by_business_id(&api_state, &workflow_name, &workflow_id).await {
            Ok(id) => id,
            Err(error) => {
                audit_by_id_resolution_failure(
                    &api_state,
                    &headers,
                    OP_WORKFLOW_CANCEL,
                    "POST /workflows/by-id/{workflow_name}/{workflow_id}/cancel",
                    &workflow_name,
                    &workflow_id,
                    None,
                )
                .await;
                return error.into_response();
            }
        };
    let out = cancel_workflow(
        Extension(api_state),
        Path(exec_id.to_string()),
        headers,
        Json(request),
    )
    .await;
    finalize_by_id(out, exec_id)
}

/// `POST /workflows/by-id/{workflow_name}/{workflow_id}/pause` — pause by business id.
/// Admin-guarded at the route layer.
pub(super) async fn pause_workflow_by_id(
    Extension(api_state): Extension<HarvestApiState>,
    Path((workflow_name, workflow_id)): Path<(String, String)>,
    headers: axum::http::HeaderMap,
    request: Option<Json<PauseWorkflowRequest>>,
) -> axum::response::Response {
    let exec_id =
        match resolve_workflow_by_business_id(&api_state, &workflow_name, &workflow_id).await {
            Ok(id) => id,
            Err(error) => {
                audit_by_id_resolution_failure(
                    &api_state,
                    &headers,
                    OP_WORKFLOW_PAUSE,
                    "POST /workflows/by-id/{workflow_name}/{workflow_id}/pause",
                    &workflow_name,
                    &workflow_id,
                    None,
                )
                .await;
                return error.into_response();
            }
        };
    let out = pause_workflow(
        Extension(api_state),
        Path(exec_id.to_string()),
        headers,
        request,
    )
    .await;
    finalize_by_id(out, exec_id)
}

/// `POST /workflows/by-id/{workflow_name}/{workflow_id}/resume` — resume by business id.
/// Admin-guarded at the route layer.
pub(super) async fn resume_workflow_by_id(
    Extension(api_state): Extension<HarvestApiState>,
    Path((workflow_name, workflow_id)): Path<(String, String)>,
    headers: axum::http::HeaderMap,
) -> axum::response::Response {
    let exec_id =
        match resolve_workflow_by_business_id(&api_state, &workflow_name, &workflow_id).await {
            Ok(id) => id,
            Err(error) => {
                audit_by_id_resolution_failure(
                    &api_state,
                    &headers,
                    OP_WORKFLOW_RESUME,
                    "POST /workflows/by-id/{workflow_name}/{workflow_id}/resume",
                    &workflow_name,
                    &workflow_id,
                    None,
                )
                .await;
                return error.into_response();
            }
        };
    let out = resume_workflow(Extension(api_state), Path(exec_id.to_string()), headers).await;
    finalize_by_id(out, exec_id)
}

/// Input-validation GUARD for the name-only by-id path.
///
/// A bare `/workflows/by-id/{workflow_name}`, without the `{workflow_id}` segment, is not a valid
/// business-id address. It gets a literal `400`, not the structural `404` of axum for an unmatched
/// route. The body points at the two-segment business-id form.
///
/// These guard routes are deliberately NOT in `management_api_routes()`, `docs/api-contract.json`
/// or `audit.rs`. They are an input-validation 400, not management operations. They have no DB
/// access, no audit event, and nothing for the contract and classification registries to describe.
/// The contract tests check the const route lists, not the live router.
pub(super) async fn by_id_missing_workflow_id(
    Path(_workflow_name): Path<String>,
) -> axum::response::Response {
    (
        StatusCode::BAD_REQUEST,
        Json(serde_json::json!({
            "error": "workflow_id is required",
            "detail": "address the business-id form as /workflows/by-id/{workflow_name}/{workflow_id}"
        })),
    )
        .into_response()
}
