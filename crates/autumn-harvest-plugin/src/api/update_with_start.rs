//! The update-with-start route.

use super::audit_list::audit_context;
use super::auth::has_harvest_admin_access;
use super::db_access::{PoolConn, acquire_conn, db_conn_for_execution, db_conn_for_shard};
use super::errors::{map_error, quota_exceeded_body};
use super::parsing::parse_reuse_policy;
use super::start_support::{
    clamp_info_default_sla, probe_committed_uws_replay, reject_empty_workflow_id,
    workflow_has_resolving_debounce,
};
use super::state::HarvestApiState;
use super::updates::poll_update_result;
use super::workflow_bodies::{
    AlreadyExistsResponse, UpdateWithStartRequest, UpdateWithStartResponse,
};
use super::workflow_list::schema_validation_response;
use super::workflow_read::start_error_response;
use autumn_harvest::audit::{
    self, OP_WORKFLOW_UPDATE_WITH_START, STATUS_FAILED, STATUS_SUCCEEDED, TARGET_WORKFLOW,
};
use autumn_harvest::error::HarvestError;
use autumn_harvest::models::NewAuditRecord;
use autumn_harvest::schema::harvest_workflow_executions;
use autumn_harvest::telemetry::{ATTR_EXECUTION_ID, ATTR_QUEUE, ATTR_SHARD_ID, ATTR_WORKFLOW_ID};
use autumn_harvest::types::{ExecutionId, ShardId, UpdateId, WorkflowIdReusePolicy};
use autumn_harvest::{
    UpdateWithStartParams, update_with_start_workflow_execution_with_metrics_and_codecs,
};
use autumn_web::error::AutumnError;
use autumn_web::reexports::axum;
use autumn_web::session::Session;
use axum::extract::Path;
use axum::http::StatusCode;
use axum::{Extension, Json};
use diesel::{ExpressionMethods, OptionalExtension, QueryDsl};
use diesel_async::RunQueryDsl;
use serde_json::Value;

// ── update-with-start (issue #479) ───────────────────────────────────────────

/// Version 5 UUID namespace for update ids derived from an idempotency key.
///
/// It is the RFC 4122 DNS namespace. Do not change it: stored ids depend on it.
pub(super) const UPDATE_ID_NAMESPACE: uuid::Uuid = uuid::Uuid::NAMESPACE_DNS;

/// `POST /workflows/{workflow_name}/update-with-start`
///
/// Atomically starts a workflow, or attaches to the existing run, and admits exactly
/// one update against the resolved execution. It starts a run only if no live run
/// exists for `(workflow_name, workflow_id)`, subject to `id_reuse_policy`.
///
/// Mirrors the `signal-with-start` contract: same reuse-policy × prior-state
/// matrix, same shard-routing and idempotency semantics.
#[allow(clippy::too_many_lines)]
pub(super) async fn update_with_start_workflow(
    Extension(api_state): Extension<HarvestApiState>,
    Path(workflow_name): Path<String>,
    maybe_session: Option<Extension<Session>>,
    headers: axum::http::HeaderMap,
    Json(request): Json<UpdateWithStartRequest>,
) -> axum::response::Response {
    use axum::response::IntoResponse as _;

    let route = "POST /workflows/{workflow_name}/update-with-start";

    // `terminate_if_running` requires admin access (same gate as signal_with_start).
    if matches!(
        request.id_reuse_policy.as_deref(),
        Some("terminate_if_running")
    ) && !has_harvest_admin_access(&api_state, maybe_session.map(|Extension(session)| session))
        .await
    {
        let (actor, source, request_id) = audit_context(&headers, &api_state);
        if let Ok(pool) = api_state.storage_pool()
            && let Ok(mut conn) = acquire_conn(pool.default_pool()).await
        {
            let ar = NewAuditRecord {
                actor: &actor,
                operation: OP_WORKFLOW_UPDATE_WITH_START,
                target_type: TARGET_WORKFLOW,
                target_id: Some(workflow_name.as_str()),
                route_or_command: route,
                request_id: request_id.as_deref(),
                idempotency_key: request.idempotency_key.as_deref(),
                status: STATUS_FAILED,
                error_summary: Some("unauthorized: terminate_if_running requires admin access"),
                shard_id: None,
                source: &source,
            };
            let _ = audit::insert_audit(&mut conn, &ar).await;
        }
        return AutumnError::unauthorized_msg("authentication required").into_response();
    }

    let runtime = match api_state.runtime() {
        Ok(r) => r,
        Err(e) => return map_error(e).into_response(),
    };

    let (actor, source, request_id) = audit_context(&headers, &api_state);

    if !runtime.registry.workflows.contains_key(&workflow_name) {
        if let Ok(pool) = api_state.storage_pool()
            && let Ok(mut conn) = acquire_conn(pool.default_pool()).await
        {
            let ar = NewAuditRecord {
                actor: &actor,
                operation: OP_WORKFLOW_UPDATE_WITH_START,
                target_type: TARGET_WORKFLOW,
                target_id: Some(workflow_name.as_str()),
                route_or_command: route,
                request_id: request_id.as_deref(),
                idempotency_key: request.idempotency_key.as_deref(),
                status: STATUS_FAILED,
                error_summary: Some("workflow not registered"),
                shard_id: None,
                source: &source,
            };
            let _ = audit::insert_audit(&mut conn, &ar).await;
        }
        return AutumnError::not_found_msg(format!("workflow '{workflow_name}'")).into_response();
    }
    if runtime.is_registered_dag(&workflow_name) {
        if let Ok(pool) = api_state.storage_pool()
            && let Ok(mut conn) = acquire_conn(pool.default_pool()).await
        {
            let ar = NewAuditRecord {
                actor: &actor,
                operation: OP_WORKFLOW_UPDATE_WITH_START,
                target_type: TARGET_WORKFLOW,
                target_id: Some(workflow_name.as_str()),
                route_or_command: route,
                request_id: request_id.as_deref(),
                idempotency_key: request.idempotency_key.as_deref(),
                status: STATUS_FAILED,
                error_summary: Some(
                    "registered DAG cannot receive update-with-start via workflow route",
                ),
                shard_id: None,
                source: &source,
            };
            let _ = audit::insert_audit(&mut conn, &ar).await;
        }
        return AutumnError::bad_request_msg(format!(
            "workflow '{workflow_name}' is a registered DAG; update-with-start applies to plain workflows"
        ))
        .into_response();
    }

    let reuse_policy = match parse_reuse_policy(request.id_reuse_policy.as_deref()) {
        Ok(p) => p,
        Err(e) => {
            if let Ok(pool) = api_state.storage_pool()
                && let Ok(mut conn) = acquire_conn(pool.default_pool()).await
            {
                let ar = NewAuditRecord {
                    actor: &actor,
                    operation: OP_WORKFLOW_UPDATE_WITH_START,
                    target_type: TARGET_WORKFLOW,
                    target_id: Some(workflow_name.as_str()),
                    route_or_command: route,
                    request_id: request_id.as_deref(),
                    idempotency_key: request.idempotency_key.as_deref(),
                    status: STATUS_FAILED,
                    error_summary: Some("invalid id_reuse_policy"),
                    shard_id: None,
                    source: &source,
                };
                let _ = audit::insert_audit(&mut conn, &ar).await;
            }
            return e.into_response();
        }
    };

    let workflow_id = request.workflow_id;
    let queue_name = request
        .queue
        .or_else(|| runtime.queues.as_slice().first().cloned())
        .unwrap_or_else(|| "default".to_string());
    let start_input = request.start_input.unwrap_or(Value::Null);
    let update_args = request.update_args.unwrap_or(Value::Null);

    // Derive update_id, deterministic from idempotency_key if provided. It is
    // hoisted here, as in the signal-with-start probe placement. So the
    // committed-replay probe below can run BEFORE the #377 admission gate and the
    // found-shard scan, and before the #373/#610/#684 validation blocks.
    let update_id = request
        .idempotency_key
        .as_ref()
        .map_or_else(UpdateId::new, |key| {
            UpdateId::from_uuid(uuid::Uuid::new_v5(&UPDATE_ID_NAMESPACE, key.as_bytes()))
        });

    // INVARIANT (this PR + #377): keyed committed-replay short-circuit. A retry of
    // an already-committed keyed update-with-start must replay to its cached
    // admission BEFORE any fresh-start-only rejection. Those rejections are the
    // #373 start_input schema gate, the #610 update-arg schema gate + #684
    // validator further down, AND the #377 admission gate below. The
    // signal-with-start route does the same: its probe also precedes the
    // found-shard scan and the admission gate. So does the #808 invariant: a
    // committed replay precedes ALL fresh-start-only rejections, INCLUDING a raised
    // admission gate. Otherwise a retry that admits no new update would wrongly
    // return 503/400/422. That happens when it hits an operator-raised gate, or a
    // schema/validator tightened since the original delivery.
    //
    // Keyed-only. A miss (`None`) falls through to the untouched authoritative
    // in-lock path (`update_with_start_workflow_execution_with_metrics`). That path
    // reserves the exactly-once update and remains the source of truth. On a hit
    // the outcome flows through the existing `Ok` arm, which polls for the cached
    // update result and writes the SUCCEEDED audit. So a committed replay gets the
    // SAME behavior as a fresh admission. Mirrors #808 (plain start) and #1092
    // (plain signal route).
    let probe_outcome = if request.idempotency_key.is_some() {
        // `Err(resp)` is an inconclusive shard error. Fail closed (503) rather than
        // risk a spurious fresh-start rejection of a committed replay. `Ok(outcome)`
        // is a hit (Some) or a clean miss (None).
        match probe_committed_uws_replay(&api_state, &workflow_name, &workflow_id, update_id).await
        {
            Ok(outcome) => outcome,
            Err(resp) => return resp,
        }
    } else {
        None
    };

    // This check is fresh-start-only (issue #1353). It is gated the same
    // way the admission-gate and #373 schema checks below are: skipped on
    // a committed-replay hit. A keyed update-with-start that (pre-#1353)
    // committed under an empty workflow_id can still be retried. Such a
    // retry must replay its cached admission, not a `400` that contradicts
    // its own prior success.
    if probe_outcome.is_none()
        && let Err(resp) = reject_empty_workflow_id(Some(workflow_id.as_str()))
    {
        if let Ok(pool) = api_state.storage_pool()
            && let Ok(mut conn) = acquire_conn(pool.default_pool()).await
        {
            let ar = NewAuditRecord {
                actor: &actor,
                operation: OP_WORKFLOW_UPDATE_WITH_START,
                target_type: TARGET_WORKFLOW,
                target_id: Some(workflow_name.as_str()),
                route_or_command: route,
                request_id: request_id.as_deref(),
                idempotency_key: request.idempotency_key.as_deref(),
                status: STATUS_FAILED,
                error_summary: Some("empty workflow_id"),
                shard_id: None,
                source: &source,
            };
            let _ = audit::insert_audit(&mut conn, &ar).await;
        }
        return resp;
    }

    // Debounce admission is owned by POST /workflows/{name}/start. The core
    // primitive rejects only a *fresh start* under its lock. So an attach /
    // idempotent update-with-start to a live run still succeeds (issue #499).
    let reject_fresh_if_debounced =
        workflow_has_resolving_debounce(&runtime.registry, &workflow_name, &start_input);

    let effective_wf_cap = runtime
        .registry
        .workflows
        .get(&workflow_name)
        .and_then(|info| info.max_input_bytes)
        .map_or(runtime.registry.max_workflow_input_bytes, |per_wf| {
            per_wf.max(runtime.registry.max_workflow_input_bytes)
        });

    // `pool` is needed by BOTH paths: the fresh/miss multi-shard scan below and
    // the `Ok`-arm long-poll (`poll_update_result`), which routes by exec_id.
    let pool = match api_state.storage_pool() {
        Ok(p) => p,
        Err(e) => return map_error(e).into_response(),
    };

    // Resolve the `(shard, conn, exec_id)` the rest of the handler consumes.
    //
    // On a committed-replay HIT (`probe_outcome.is_some()`) there is NO fresh-start
    // work, so a committed replay needs no fresh-start routing. Audit and polling
    // run on the hit execution's OWN shard, resolvable O(1) from `outcome.exec_id`.
    // Acquire ONLY that shard's connection. SKIP the multi-shard scan, the
    // admission gate, and `pick_for_new_workflow` entirely. Otherwise a fresh-shard
    // partial outage could still return 503 on a dedupe hit that does no fresh
    // work. Such an outage is a shard-scan `Err`, or `pick_for_new_workflow`
    // selecting an unavailable shard (multi-shard partial outage / terminal-prior
    // case). That would undo the earlier admission-gate hoist. It would break the #808
    // invariant: no fresh-start-only infrastructure ever rejects a committed replay.
    //
    // On a MISS the full fresh-start routing runs exactly as before
    // (byte-identical). It finds any existing non-terminal execution for
    // (workflow_name, workflow_id) to determine the target shard and exec_id. Else
    // it uses `pick_for_new_workflow`.
    let (shard, mut conn, exec_id) = if let Some(outcome) = probe_outcome.as_ref() {
        let hit_exec_id = outcome.exec_id;
        let conn = match db_conn_for_execution(&api_state, hit_exec_id).await {
            Ok(c) => c,
            Err(e) => return e.into_response(),
        };
        (hit_exec_id.shard(), conn, hit_exec_id)
    } else {
        // The shard a fresh start would land on (issue #1317 review) — see the
        // matching comment in the signal-with-start handler.
        let canonical_shard = runtime
            .router
            .pick_for_new_workflow(&workflow_name, &workflow_id);
        let mut found_shard: Option<(ShardId, PoolConn, ExecutionId)> = None;
        let mut seal_only: Option<ShardId> = None;
        for (candidate_shard, shard_pool) in pool.iter_shards() {
            let mut shard_conn = match acquire_conn(shard_pool).await {
                Ok(c) => c,
                Err(e) => return e.into_response(),
            };
            let hit = match harvest_workflow_executions::table
                .filter(harvest_workflow_executions::workflow_name.eq(&workflow_name))
                .filter(harvest_workflow_executions::workflow_id.eq(&workflow_id))
                .filter(
                    harvest_workflow_executions::state.ne_all(["CONTINUED_AS_NEW", "TERMINATED"]),
                )
                // An observed-terminal `MIGRATED` seal no longer occupies
                // this key (issue #1317) — see the matching scan in the
                // signal-with-start handler. Exclude it here too, or a sole
                // reconciled seal refuses a request that would actually
                // succeed as a fresh start.
                .filter(harvest_workflow_executions::migrated_run_terminal_at.is_null())
                .select((
                    harvest_workflow_executions::id,
                    harvest_workflow_executions::state,
                ))
                .first::<(uuid::Uuid, String)>(&mut shard_conn)
                .await
                .optional()
            {
                Ok(hit) => hit,
                Err(e) => {
                    return AutumnError::service_unavailable_msg(format!(
                        "shard {} lookup failed: {e}",
                        candidate_shard.as_i32()
                    ))
                    .into_response();
                }
            };
            if let Some((existing_uuid, existing_state)) = hit {
                // A rebalanced seal is not the run (issue #964) — see the
                // matching scan in the signal-with-start handler. Skip it and
                // keep looking for the live copy.
                if matches!(existing_state.as_str(), "MIGRATED" | "MIGRATING") {
                    seal_only = Some(candidate_shard);
                    continue;
                }
                // `PAUSED` and `SUSPENDED` are live wherever found, exactly
                // like `RUNNING` — see the matching check in the
                // signal-with-start handler. Never skipped: `replace_execution`
                // must run on THEIR OWN shard. A business key has at most
                // one live row, so nothing later in the scan can outrank it.
                if matches!(existing_state.as_str(), "RUNNING" | "SUSPENDED" | "PAUSED") {
                    // Reuse the execution UUID only when attaching to a live RUNNING
                    // run under a non-rejecting policy. All other paths (terminal
                    // prior, PAUSED, TerminateIfRunning) go through replace_execution
                    // and need a fresh exec_id to avoid a primary-key conflict.
                    let will_attach = existing_state == "RUNNING"
                        && matches!(
                            reuse_policy,
                            WorkflowIdReusePolicy::AllowDuplicate
                                | WorkflowIdReusePolicy::AllowDuplicateFailedOnly
                        );
                    let exec_id = if will_attach {
                        ExecutionId::from_uuid(existing_uuid)
                    } else {
                        ExecutionId::new_for_shard(candidate_shard)
                    };
                    found_shard = Some((candidate_shard, shard_conn, exec_id));
                    break;
                }
                // A dead, non-live prior (COMPLETED/FAILED/CANCELLED/TIMED_OUT) —
                // see the matching check in the signal-with-start handler.
                // Drop this connection and keep scanning, rather than
                // holding it as a fallback (issue #1317 review). A
                // `canonical_dead`-style hold would starve a later shard
                // aliased to the same size-one pool. A live row found later
                // still wins. The fallback below reacquires
                // `canonical_shard` fresh, including for a
                // FAILED/CANCELLED/TIMED_OUT row that stays resettable.
                // See the matching comment in the signal-with-start handler
                // (issue #1317 review, P1 follow-up and its own follow-up)
                // for why that tradeoff is deliberate.
            }
        }

        if let Some(tuple) = found_shard {
            tuple
        } else if let Some(seal_shard) = seal_only {
            // Held by a run rebalanced onto a shard this node cannot reach.
            // Starting fresh would duplicate the business key. Even if a dead
            // canonical row was also seen, an unreachable seal means an
            // active run elsewhere cannot be ruled out.
            return AutumnError::service_unavailable_msg(format!(
                "workflow_id '{workflow_id}' is held by an execution that was rebalanced \
                 off shard {}; its live copy is not reachable from this node, so the \
                 update-with-start is refused rather than starting a duplicate run",
                seal_shard.as_i32()
            ))
            .into_response();
        } else {
            let conn = match db_conn_for_shard(&api_state, canonical_shard).await {
                Ok(c) => c,
                Err(e) => return e.into_response(),
            };
            (
                canonical_shard,
                conn,
                ExecutionId::new_for_shard(canonical_shard),
            )
        }
    };

    // issue #377: admission gate. It is skipped on a committed-replay hit
    // (`probe_outcome.is_some()`), because a retry admits no new update. Per the
    // #808 invariant, a committed replay must return its cached admission even
    // while an operator has raised a gate, not a spurious 503. The fresh-start-only
    // validation gates below follow the same rule. On a miss the gate runs
    // unconditionally for genuinely-fresh work. The rationale matches
    // signal-with-start: the pre-scan is unlocked, so the resolver may still create
    // fresh even after the scan observed an existing RUNNING execution.
    if probe_outcome.is_none() {
        let wf_owner = runtime
            .registry
            .workflows
            .get(&workflow_name)
            .and_then(|i| i.owner);
        let gate_hit =
            api_state
                .gate_cache()
                .check(&workflow_name, &queue_name, shard.as_i32(), wf_owner);
        if let Some((gate_id, reason, scope_kind)) = gate_hit {
            let reason_label = match reason.char_indices().nth(64) {
                Some((idx, _)) => &reason[..idx],
                None => &reason,
            };
            runtime
                .registry
                .telemetry()
                .metrics
                .record_admission_blocked(scope_kind, reason_label);
            {
                let ar = NewAuditRecord {
                    actor: &actor,
                    operation: OP_WORKFLOW_UPDATE_WITH_START,
                    target_type: TARGET_WORKFLOW,
                    target_id: Some(workflow_name.as_str()),
                    route_or_command: route,
                    request_id: request_id.as_deref(),
                    idempotency_key: None,
                    status: STATUS_FAILED,
                    error_summary: Some("admission blocked by gate"),
                    shard_id: None,
                    source: &source,
                };
                let _ = audit::insert_audit(&mut conn, &ar).await;
            }
            return (
                StatusCode::SERVICE_UNAVAILABLE,
                Json(serde_json::json!({
                    "error": "admission blocked",
                    "gate_id": gate_id,
                    "reason": reason,
                })),
            )
                .into_response();
        }
    }

    // issue #373: start_input schema validation (fresh-start-only; skipped on a
    // committed-replay hit).
    if probe_outcome.is_none()
        && let Some(info) = runtime.registry.workflows.get(&workflow_name)
        && let Err(violations) = info.validate_input(&start_input)
    {
        let ar = NewAuditRecord {
            actor: &actor,
            operation: OP_WORKFLOW_UPDATE_WITH_START,
            target_type: TARGET_WORKFLOW,
            target_id: None,
            route_or_command: route,
            request_id: request_id.as_deref(),
            idempotency_key: request.idempotency_key.as_deref(),
            status: STATUS_FAILED,
            error_summary: Some("input validation failed"),
            shard_id: Some(shard.as_i32()),
            source: &source,
        };
        let _ = audit::insert_audit(&mut conn, &ar).await;
        return (
            StatusCode::BAD_REQUEST,
            axum::Json(serde_json::json!({
                "error": "input validation failed",
                "violations": violations,
            })),
        )
            .into_response();
    }

    let trace_ctx = tracing::info_span!(
        "harvest.workflow.schedule",
        "otel.kind" = "producer",
        { ATTR_WORKFLOW_ID } = %workflow_name,
        { ATTR_EXECUTION_ID } = %exec_id,
        { ATTR_SHARD_ID } = i64::from(shard.as_i32()),
        { ATTR_QUEUE } = %queue_name,
    )
    .in_scope(|| runtime.registry.telemetry().capture_trace_context());

    let (concurrency_key, concurrency_limit, concurrency_on_conflict) =
        runtime.registry.concurrency_policy(&workflow_name).map_or(
            (
                None,
                None,
                autumn_harvest::concurrency::ConcurrencyOnConflict::Defer,
            ),
            |policy| {
                let key = autumn_harvest::concurrency::resolve_concurrency_key(
                    policy.key_expr,
                    &start_input,
                );
                (key, Some(policy.limit), policy.on_conflict)
            },
        );

    let (owner, runbook_url, severity, info_sla, info_execution_timeout, info_retry_policy_uws) =
        runtime.registry.workflows.get(&workflow_name).map_or(
            (None, None, None, None, None, None),
            |info| {
                (
                    info.owner,
                    info.runbook_url,
                    info.severity,
                    info.sla,
                    info.execution_timeout,
                    info.retry_policy.clone(),
                )
            },
        );
    // Issues #2387 and #2406: an operator override wins over the declared value.
    let (info_execution_timeout, info_sla) =
        runtime
            .registry
            .apply_run_defaults(&workflow_name, info_execution_timeout, info_sla);
    let info_chain_execution_timeout = runtime.registry.chain_execution_timeout(&workflow_name);
    let sla = clamp_info_default_sla(info_sla, info_execution_timeout);
    let uws_workflow_retry_policy =
        info_retry_policy_uws.and_then(|p| serde_json::to_value(&p).ok());

    // Resolve the registered update handler once. Both the #610 schema-400 check
    // and the #684 validator-422 check reuse it. This mirrors the plain
    // `admit_update` route, so the two entry points stay consistent. Skipped
    // entirely on a committed-replay hit (`probe_outcome.is_some()`): both gates
    // are fresh-start-only, and a retry admits no new update.
    if probe_outcome.is_none()
        && let Some(update_info) = runtime
            .registry
            .update_handlers
            .iter()
            .find(|h| h.workflow == workflow_name && h.name == request.update_name)
    {
        // issue #610: structural schema validation of the update argument
        // against the handler's published `arg_schema` (if any). It runs *before*
        // the semantic validator below. So a malformed payload gets a field-level
        // 400 at the edge, rather than reaching the validator (422) or becoming
        // durable history. A handler with no published schema validates Ok (today's
        // behavior, unchanged). Closes the bypass where `update-with-start` durably
        // admitted an unvalidated payload while the plain `admit_update` route
        // already gated it.
        if let Err(violations) = update_info.validate_arg(&update_args) {
            let ar = NewAuditRecord {
                actor: &actor,
                operation: OP_WORKFLOW_UPDATE_WITH_START,
                target_type: TARGET_WORKFLOW,
                target_id: None,
                route_or_command: route,
                request_id: request_id.as_deref(),
                idempotency_key: request.idempotency_key.as_deref(),
                status: STATUS_FAILED,
                error_summary: Some("update payload validation failed"),
                shard_id: Some(shard.as_i32()),
                source: &source,
            };
            let _ = audit::insert_audit(&mut conn, &ar).await;
            return schema_validation_response("update payload validation failed", violations);
        }

        // Issue #684: a durable pre-admission validator rejection.
        if let Some(validator) = update_info.validator
            && let Err(reason) = (validator)(&update_args)
        {
            runtime
                .registry
                .telemetry()
                .metrics
                .record_update_rejected(&workflow_name, &request.update_name);
            let ar = NewAuditRecord {
                actor: &actor,
                operation: OP_WORKFLOW_UPDATE_WITH_START,
                target_type: TARGET_WORKFLOW,
                target_id: None,
                route_or_command: route,
                request_id: request_id.as_deref(),
                idempotency_key: request.idempotency_key.as_deref(),
                status: STATUS_FAILED,
                error_summary: Some("update validator rejected"),
                shard_id: Some(shard.as_i32()),
                source: &source,
            };
            let _ = audit::insert_audit(&mut conn, &ar).await;
            return (
                StatusCode::UNPROCESSABLE_ENTITY,
                Json(serde_json::json!({
                    "error": "update rejected by validator",
                    "reason": reason,
                })),
            )
                .into_response();
        }
    }

    let params = UpdateWithStartParams {
        workflow_name: &workflow_name,
        workflow_id: &workflow_id,
        exec_id,
        input: start_input,
        parent_id: None,
        queue_name: &queue_name,
        execution_timeout: request
            .execution_timeout_secs
            .map(jiff::SignedDuration::from_secs)
            .or_else(|| info_execution_timeout.and_then(autumn_harvest::time::from_std_bounded)),
        memo: request.memo,
        search_attrs: request.search_attrs,
        reuse_policy,
        trace_context: trace_ctx,
        max_execution_timeout_ceiling: api_state.max_workflow_execution_timeout().map(|d| {
            autumn_harvest::time::from_std_bounded(d)
                .unwrap_or(autumn_harvest::time::CHRONO_MAX_DURATION)
        }),
        // Chain-scoped lifetime cap (issue #617): workflow-type default +
        // fleet-wide ceiling-as-default, at parity with the per-run timeout.
        chain_execution_timeout: info_chain_execution_timeout
            .and_then(autumn_harvest::time::from_std_bounded),
        max_workflow_chain_timeout_ceiling: api_state.max_workflow_chain_timeout().map(|d| {
            autumn_harvest::time::from_std_bounded(d)
                .unwrap_or(autumn_harvest::time::CHRONO_MAX_DURATION)
        }),
        concurrency_key,
        concurrency_limit,
        concurrency_on_conflict,
        update_id,
        update_name: request.update_name.clone(),
        update_args,
        idempotency_key: request.idempotency_key.clone(),
        max_workflow_input_bytes: effective_wf_cap,
        owner,
        runbook_url,
        severity,
        context_headers: None,
        sla,
        workflow_retry_policy: uws_workflow_retry_policy,
        max_workflow_attempts_ceiling: api_state.max_workflow_attempts(),
        reject_fresh_if_debounced,
        tenant: None,
    };

    // A committed-replay hit short-circuits the authoritative in-lock call. It
    // feeds the cached outcome straight through the shared result match below,
    // whose `Ok` arm polls for the cached update result and audits. A miss runs the
    // authoritative path, which reserves the exactly-once update and stays the
    // source of truth for the concurrent-first-delivery race.
    let result = match probe_outcome {
        Some(outcome) => Ok(outcome),
        None => {
            update_with_start_workflow_execution_with_metrics_and_codecs(
                &mut conn,
                params,
                Some(runtime.registry.telemetry().metrics.as_ref()),
                // issue #618 (PR #1014): gate a FRESH create AUTHORITATIVELY under
                // the primitive's lock (see the sibling comment on the
                // signal-with-start route). Closes the residual pre-check→locked-
                // create TOCTOU; a pre-check block short-circuits before this call,
                // so no double-count.
                Some(autumn_harvest::admission_gate::GateMode::Check),
                runtime.registry.payload_codecs(),
            )
            .await
        }
    };

    if let Err(HarvestError::DebounceFreshStart { .. }) = &result {
        // Failed-start audit (parity with the match arms below).
        let ar = NewAuditRecord {
            actor: &actor,
            operation: OP_WORKFLOW_UPDATE_WITH_START,
            target_type: TARGET_WORKFLOW,
            target_id: Some(workflow_name.as_str()),
            route_or_command: route,
            request_id: request_id.as_deref(),
            idempotency_key: request.idempotency_key.as_deref(),
            status: STATUS_FAILED,
            error_summary: Some("debounced workflow: fresh start rejected"),
            shard_id: Some(shard.as_i32()),
            source: &source,
        };
        let _ = audit::insert_audit(&mut conn, &ar).await;
        return AutumnError::bad_request_msg(format!(
            "workflow '{workflow_name}' has a debounce policy; a fresh start must use \
             POST /workflows/{workflow_name}/start (update-with-start can only attach an \
             update to an existing run for a debounced workflow)"
        ))
        .into_response();
    }

    match result {
        Err(HarvestError::AlreadyExists {
            existing_exec_id,
            existing_state,
        }) => {
            let exec_id_str = existing_exec_id.to_string();
            let ar = NewAuditRecord {
                actor: &actor,
                operation: OP_WORKFLOW_UPDATE_WITH_START,
                target_type: TARGET_WORKFLOW,
                target_id: Some(exec_id_str.as_str()),
                route_or_command: route,
                request_id: request_id.as_deref(),
                idempotency_key: request.idempotency_key.as_deref(),
                status: STATUS_FAILED,
                error_summary: Some("workflow already exists"),
                shard_id: Some(shard.as_i32()),
                source: &source,
            };
            let _ = audit::insert_audit(&mut conn, &ar).await;
            (
                axum::http::StatusCode::CONFLICT,
                Json(AlreadyExistsResponse {
                    existing_execution_id: existing_exec_id.to_string(),
                    existing_state,
                }),
            )
                .into_response()
        }
        Err(HarvestError::WorkflowPaused(paused_exec_id)) => {
            let exec_id_str = paused_exec_id.to_string();
            let ar = NewAuditRecord {
                actor: &actor,
                operation: OP_WORKFLOW_UPDATE_WITH_START,
                target_type: TARGET_WORKFLOW,
                target_id: Some(exec_id_str.as_str()),
                route_or_command: route,
                request_id: request_id.as_deref(),
                idempotency_key: request.idempotency_key.as_deref(),
                status: STATUS_FAILED,
                error_summary: Some("workflow is paused"),
                shard_id: Some(shard.as_i32()),
                source: &source,
            };
            let _ = audit::insert_audit(&mut conn, &ar).await;
            (
                axum::http::StatusCode::CONFLICT,
                Json(serde_json::json!({
                    "error": "workflow is paused",
                    "execution_id": paused_exec_id.to_string(),
                })),
            )
                .into_response()
        }
        // A declared per-tenant resource quota rejected a genuine fresh admission
        // (issue #946, AC4). Return a typed 429 naming the exhausted
        // resource/key/limit/current, exactly like the arms of the plain start and
        // signal-with-start routes. It is never raised for an attach, since the
        // quota check runs only on the fresh-insert branch inside
        // `start_or_load_workflow_execution_collect`. The primitive itself already
        // counted it on `harvest.quota.rejected` (AC6).
        Err(HarvestError::QuotaExceeded {
            workflow_name,
            key,
            resource,
            limit,
            current,
        }) => {
            let ar = NewAuditRecord {
                actor: &actor,
                operation: OP_WORKFLOW_UPDATE_WITH_START,
                target_type: TARGET_WORKFLOW,
                target_id: Some(workflow_name.as_str()),
                route_or_command: route,
                request_id: request_id.as_deref(),
                idempotency_key: request.idempotency_key.as_deref(),
                status: STATUS_FAILED,
                error_summary: Some("quota exceeded"),
                shard_id: Some(shard.as_i32()),
                source: &source,
            };
            let _ = audit::insert_audit(&mut conn, &ar).await;
            (
                StatusCode::TOO_MANY_REQUESTS,
                Json(quota_exceeded_body(
                    &workflow_name,
                    &key,
                    resource,
                    limit,
                    current,
                )),
            )
                .into_response()
        }
        Err(e) => {
            let err_str = e.to_string();
            let ar = NewAuditRecord {
                actor: &actor,
                operation: OP_WORKFLOW_UPDATE_WITH_START,
                target_type: TARGET_WORKFLOW,
                target_id: None,
                route_or_command: route,
                request_id: request_id.as_deref(),
                idempotency_key: request.idempotency_key.as_deref(),
                status: STATUS_FAILED,
                error_summary: Some(err_str.as_str()),
                shard_id: Some(shard.as_i32()),
                source: &source,
            };
            let _ = audit::insert_audit(&mut conn, &ar).await;
            start_error_response(e)
        }
        Ok(outcome) => {
            let exec_id_str = outcome.exec_id.to_string();
            let status_code = if outcome.started_fresh {
                axum::http::StatusCode::CREATED
            } else {
                axum::http::StatusCode::OK
            };

            // If the caller wants to wait for the update result, poll history.
            let wait_for_stage = request.wait_for_stage.as_deref().unwrap_or("completed");
            let timeout_secs = request.timeout_secs.unwrap_or(30);

            // An idempotent retry (!update_admitted) should still poll when
            // wait_for_stage = "completed". The update was previously admitted with
            // the same update_id and may already have a result in history.
            if wait_for_stage == "admitted" {
                // Return immediately with the update_id for the caller to poll.
                let ar = NewAuditRecord {
                    actor: &actor,
                    operation: OP_WORKFLOW_UPDATE_WITH_START,
                    target_type: TARGET_WORKFLOW,
                    target_id: Some(exec_id_str.as_str()),
                    route_or_command: route,
                    request_id: request_id.as_deref(),
                    idempotency_key: request.idempotency_key.as_deref(),
                    status: STATUS_SUCCEEDED,
                    error_summary: None,
                    shard_id: Some(shard.as_i32()),
                    source: &source,
                };
                if let Err(audit_err) = audit::insert_audit(&mut conn, &ar).await {
                    tracing::error!(
                        error = %audit_err,
                        "audit insert failed for workflow.update_with_start"
                    );
                    return AutumnError::service_unavailable_msg(format!(
                        "audit insert failed: {audit_err}"
                    ))
                    .into_response();
                }
                return (
                    status_code,
                    Json(UpdateWithStartResponse::from_outcome(&outcome)),
                )
                    .into_response();
            }

            // Audit before the long poll to record the admission decision.
            let ar = NewAuditRecord {
                actor: &actor,
                operation: OP_WORKFLOW_UPDATE_WITH_START,
                target_type: TARGET_WORKFLOW,
                target_id: Some(exec_id_str.as_str()),
                route_or_command: route,
                request_id: request_id.as_deref(),
                idempotency_key: request.idempotency_key.as_deref(),
                status: STATUS_SUCCEEDED,
                error_summary: None,
                shard_id: Some(shard.as_i32()),
                source: &source,
            };
            if let Err(audit_err) = audit::insert_audit(&mut conn, &ar).await {
                tracing::error!(
                    error = %audit_err,
                    "audit insert failed for workflow.update_with_start"
                );
                return AutumnError::service_unavailable_msg(format!(
                    "audit insert failed: {audit_err}"
                ))
                .into_response();
            }

            // Poll for the update result, then embed it in the response.
            let poll_response = poll_update_result(
                &pool,
                outcome.exec_id,
                outcome.update_id,
                timeout_secs,
                &api_state.payload_codecs(),
            )
            .await;

            // Re-build response combining outcome + poll result.
            let mut base = UpdateWithStartResponse::from_outcome(&outcome);
            // Extract result from the poll response body when completed.
            let poll_resp = poll_response.into_parts();
            if poll_resp.0.status == axum::http::StatusCode::OK {
                // Decode the body to extract the output.
                if let Ok(body_bytes) = axum::body::to_bytes(poll_resp.1, usize::MAX).await
                    && let Ok(val) = serde_json::from_slice::<Value>(&body_bytes)
                {
                    base.result = val.get("output").cloned();
                }
                (status_code, Json(base)).into_response()
            } else {
                // Update failed or timed out. Return a structured error body that
                // still carries execution_id and update_id. Callers can then retry or
                // inspect history without losing the context of the admitted update.
                let poll_status = poll_resp.0.status;
                let body_val = axum::body::to_bytes(poll_resp.1, usize::MAX)
                    .await
                    .ok()
                    .and_then(|bytes| serde_json::from_slice::<Value>(&bytes).ok());
                let mut resp_body = UpdateWithStartResponse::from_outcome(&outcome);
                if let Some(mut val) = body_val {
                    if val.get("error").is_none()
                        && val.get("error_type").and_then(Value::as_str) == Some("update_orphaned")
                    {
                        let state = val
                            .get("workflow_state")
                            .and_then(Value::as_str)
                            .map(String::from);
                        if let Some(state_str) = state
                            && let Some(obj) = val.as_object_mut()
                        {
                            obj.insert(
                                "error".to_string(),
                                Value::String(format!(
                                    "update orphaned: workflow is in {state_str} state"
                                )),
                            );
                        }
                    }
                    resp_body.result = Some(val);
                } else {
                    resp_body.result =
                        Some(serde_json::json!({ "error": "update did not complete" }));
                }
                (poll_status, Json(resp_body)).into_response()
            }
        }
    }
}
