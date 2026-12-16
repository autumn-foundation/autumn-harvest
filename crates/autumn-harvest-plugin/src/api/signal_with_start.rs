//! The signal-with-start route.

use super::audit_list::audit_context;
use super::auth::has_harvest_admin_access;
use super::db_access::{PoolConn, acquire_conn, db_conn_for_shard};
use super::errors::{map_error, quota_exceeded_body};
use super::parsing::parse_reuse_policy;
use super::reserved_names::{
    AnswerRouteForm, RefusalAudit, refuse_reserved_signal, refuse_reserved_workflow_type,
};
use super::start_support::{
    clamp_info_default_sla, probe_committed_sws_replay, reject_empty_workflow_id,
    reject_reserved_idempotency_key, workflow_has_resolving_debounce,
};
use super::state::HarvestApiState;
use super::workflow_bodies::{
    AlreadyExistsResponse, SignalWithStartRequest, SignalWithStartResponse,
};
use super::workflow_list::schema_validation_response;
use super::workflow_read::start_error_response;
use autumn_harvest::audit::{
    self, OP_WORKFLOW_SIGNAL_WITH_START, STATUS_FAILED, STATUS_SUCCEEDED, TARGET_WORKFLOW,
};
use autumn_harvest::error::HarvestError;
use autumn_harvest::models::NewAuditRecord;
use autumn_harvest::schema::harvest_workflow_executions;
use autumn_harvest::shard::ShardPlacement;
use autumn_harvest::shard_rules::{StartPlacementInput, plan_start_shard};
use autumn_harvest::telemetry::{ATTR_EXECUTION_ID, ATTR_QUEUE, ATTR_SHARD_ID, ATTR_WORKFLOW_ID};
use autumn_harvest::types::{ExecutionId, ShardId, WorkflowIdReusePolicy};
use autumn_harvest::{
    SignalWithStartParams, signal_with_start_workflow_execution_with_metrics_and_codecs,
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

pub async fn signal_with_start_workflow(
    Extension(api_state): Extension<HarvestApiState>,
    Path(workflow_name): Path<String>,
    maybe_session: Option<Extension<Session>>,
    headers: axum::http::HeaderMap,
    Json(request): Json<SignalWithStartRequest>,
) -> axum::response::Response {
    use axum::response::IntoResponse as _;

    let route = "POST /workflows/{workflow_name}/signal-with-start";

    // Refuse a reserved signal name or workflow type first, before the replay probe and before any
    // start (issue #2972). The webhook receiver and the connector dispatch call this handler, so the check
    // covers them too. The request names its run by business id, so the refusal names the by-id
    // answer route.
    {
        let (actor, source, request_id) = audit_context(&headers, &api_state);
        let refusal = RefusalAudit {
            request_id: request_id.as_deref(),
            idempotency_key: request.idempotency_key.as_deref(),
            ..RefusalAudit::workflow(
                &actor,
                OP_WORKFLOW_SIGNAL_WITH_START,
                Some(&workflow_name),
                route,
                &source,
            )
        };
        if let Some(response) = refuse_reserved_signal(
            &api_state,
            &request.signal_name,
            AnswerRouteForm::BusinessId,
            &refusal,
        )
        .await
        {
            return response;
        }
        // A reserved workflow type starts only through an engine call. So refuse it here too,
        // before the registry check, which would answer `404` for an unregistered type.
        if let Some(response) =
            refuse_reserved_workflow_type(&api_state, &workflow_name, &refusal).await
        {
            return response;
        }
    }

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
                operation: OP_WORKFLOW_SIGNAL_WITH_START,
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

    let (actor, source, request_id) = audit_context(&headers, &api_state);
    let audit = SwsAudit {
        actor: &actor,
        source: &source,
        request_id: request_id.as_deref(),
        operation: OP_WORKFLOW_SIGNAL_WITH_START,
        route,
    };
    signal_with_start_checked(&api_state, workflow_name, request, audit).await
}

/// The audit fields of one signal-with-start.
///
/// The generic route audits under `workflow.signal_with_start`. The
/// post-terminal undo route audits under `workflow.agent_answer` (issue
/// #3049).
#[derive(Debug, Clone, Copy)]
pub(super) struct SwsAudit<'a> {
    /// The caller.
    pub(super) actor: &'a str,
    /// The source of the request, such as `api` or `ui`.
    pub(super) source: &'a str,
    /// The request id, if any.
    pub(super) request_id: Option<&'a str>,
    /// The audit operation of each row.
    pub(super) operation: &'a str,
    /// The route template of each row.
    pub(super) route: &'static str,
}

/// Run a signal-with-start whose reserved-name checks already ran.
///
/// The generic route calls it after it refused each reserved signal name
/// and workflow type. The post-terminal undo route calls it with the fixed
/// reserved type and signal of a compensation (issue #3049). No caller
/// input names that type or signal, so the generic handler keeps no bypass
/// flag. Each request writes one audit row under `audit`.
#[allow(clippy::too_many_lines)]
pub(super) async fn signal_with_start_checked(
    api_state: &HarvestApiState,
    workflow_name: String,
    request: SignalWithStartRequest,
    audit: SwsAudit<'_>,
) -> axum::response::Response {
    use axum::response::IntoResponse as _;

    let SwsAudit {
        actor,
        source,
        request_id,
        operation,
        route,
    } = audit;
    let runtime = match api_state.runtime() {
        Ok(r) => r,
        Err(e) => return map_error(e).into_response(),
    };

    if !runtime.registry.workflows.contains_key(&workflow_name) {
        if let Ok(pool) = api_state.storage_pool()
            && let Ok(mut conn) = acquire_conn(pool.default_pool()).await
        {
            let ar = NewAuditRecord {
                actor,
                operation,
                target_type: TARGET_WORKFLOW,
                target_id: Some(workflow_name.as_str()),
                route_or_command: route,
                request_id,
                idempotency_key: request.idempotency_key.as_deref(),
                status: STATUS_FAILED,
                error_summary: Some("workflow not registered"),
                shard_id: None,
                source,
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
                actor,
                operation,
                target_type: TARGET_WORKFLOW,
                target_id: Some(workflow_name.as_str()),
                route_or_command: route,
                request_id,
                idempotency_key: request.idempotency_key.as_deref(),
                status: STATUS_FAILED,
                error_summary: Some(
                    "registered DAG cannot receive signal-with-start via workflow route",
                ),
                shard_id: None,
                source,
            };
            let _ = audit::insert_audit(&mut conn, &ar).await;
        }
        return AutumnError::bad_request_msg(format!(
            "workflow '{workflow_name}' is a registered DAG; signal-with-start applies to plain workflows"
        ))
        .into_response();
    }

    // A connector's `SignalsWithStart` binding derives its key into this same `(workflow_exec_id,
    // idempotency_key)` scope on `harvest_signals`. So a caller must not be able to claim one. This
    // check sits before the committed-replay probe below, which is the first thing that consumes
    // the key.
    if !request.engine_derived_idempotency_key
        && let Some(key) = request.idempotency_key.as_deref()
        && let Some(resp) = reject_reserved_idempotency_key(key)
    {
        return resp;
    }

    let reuse_policy = match parse_reuse_policy(request.id_reuse_policy.as_deref()) {
        Ok(p) => p,
        Err(e) => {
            if let Ok(pool) = api_state.storage_pool()
                && let Ok(mut conn) = acquire_conn(pool.default_pool()).await
            {
                let ar = NewAuditRecord {
                    actor,
                    operation,
                    target_type: TARGET_WORKFLOW,
                    target_id: Some(workflow_name.as_str()),
                    route_or_command: route,
                    request_id,
                    idempotency_key: request.idempotency_key.as_deref(),
                    status: STATUS_FAILED,
                    error_summary: Some("invalid id_reuse_policy"),
                    shard_id: None,
                    source,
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
    let signal_payload = request.signal_payload.unwrap_or(Value::Null);

    // Apply the promise settlement rules before the replay probe below. A mismatched key can match
    // an unrelated row and report a false replay. A promise belongs to one run, but the probe looks
    // across runs. So a promise signal skips the probe, as the engine does.
    if let Err(e) = autumn_harvest::durable_promise::settlement_idempotency_key(
        &request.signal_name,
        &signal_payload,
        request.idempotency_key.as_deref(),
    ) {
        return map_error(e).into_response();
    }
    let promise_signal = request
        .signal_name
        .starts_with(autumn_harvest::durable_promise::PROMISE_SIGNAL_PREFIX);

    // INVARIANT: keyed committed-replay short-circuit. A retry of an already-committed keyed
    // signal-with-start must replay to its documented `200 signal_delivered: false` no-op BEFORE
    // any fresh-start-only validation. That validation is the signal-payload schema gate
    // immediately below, the payload cap, and the start_input schema inside the core primitive.
    // Otherwise a schema/cap tightened between the original delivery and the retry would wrongly
    // reject a retry that creates no new work. Keyed-only. A miss falls through to the untouched
    // authoritative in-lock path (`signal_with_start_workflow_execution_with_metrics`). That path
    // reserves the exactly-once signal row and remains the source of truth for the
    // concurrent-first-delivery race. This probe is an additive fast path for COMMITTED replays
    // only, never a replacement. Mirrors the plain start and the plain signal route.
    if !promise_signal
        && let Some(key) = request.idempotency_key.as_deref()
        && let Some(resp) = probe_committed_sws_replay(
            api_state,
            &workflow_name,
            &workflow_id,
            key,
            actor,
            source,
            request_id,
            route,
        )
        .await
    {
        return resp;
    }

    // This check is fresh-start-only, like every check below. It runs AFTER the committed-replay
    // probe above. `start_workflow` orders its own check the same way, for the same reason. A keyed
    // signal-with-start that (pre-) committed under an empty workflow_id can still be retried. Such
    // a retry must replay its `200` no-op, not a `400`. A `400` here would contradict the retry's
    // own prior success.
    if let Err(resp) = reject_empty_workflow_id(Some(workflow_id.as_str())) {
        if let Ok(pool) = api_state.storage_pool()
            && let Ok(mut conn) = acquire_conn(pool.default_pool()).await
        {
            let ar = NewAuditRecord {
                actor,
                operation,
                target_type: TARGET_WORKFLOW,
                target_id: Some(workflow_name.as_str()),
                route_or_command: route,
                request_id,
                idempotency_key: request.idempotency_key.as_deref(),
                status: STATUS_FAILED,
                error_summary: Some("empty workflow_id"),
                shard_id: None,
                source,
            };
            let _ = audit::insert_audit(&mut conn, &ar).await;
        }
        return resp;
    }

    // Structural schema validation of the signal payload against the signal handler's published
    // `arg_schema` (if any). Runs before any durable start/attach so a malformed signal is rejected
    // at the edge with a field-level 400. A signal with no published schema validates Ok. Scoped by
    // (workflow_name, signal_name).
    if let Some(handler) = runtime
        .registry
        .signal_handlers
        .iter()
        .find(|h| h.workflow == workflow_name && h.name == request.signal_name)
        && let Err(violations) = handler.validate_arg(&signal_payload)
    {
        return schema_validation_response("signal payload validation failed", violations);
    }

    // Debounce admission is owned by POST /workflows/{name}/start. An atomic start+signal cannot be
    // deferred through the trailing-edge gate. An up-front rejection would block legitimate
    // *attach* calls to a live run. So the core primitive rejects only a **fresh start** under its
    // lock, and an attach/idempotent signal-with-start still succeeds.
    let reject_fresh_if_debounced =
        workflow_has_resolving_debounce(&runtime.registry, &workflow_name, &start_input);

    // Resolve cap values. signal_with_start_workflow_execution enforces both caps after idempotency
    // dedupe. The start_input cap applies only on the fresh-start path. That avoids spurious 413s
    // on attach requests, where start_input is never written.
    let effective_wf_cap = runtime
        .registry
        .workflows
        .get(&workflow_name)
        .and_then(|info| info.max_input_bytes)
        .map_or(runtime.registry.max_workflow_input_bytes, |per_wf| {
            per_wf.max(runtime.registry.max_workflow_input_bytes)
        });

    // Consider a multi-shard deployment with read-only shards. There the rendezvous
    // hash can map a (workflow_name, workflow_id) to a writable shard other than the
    // one that holds the live execution. Search every readable shard for an existing
    // non-terminal execution first. Fall back to a fresh shard only when none is
    // found. So signal-with-start always attaches to the correct run rather than
    // accidentally starting a second one.
    //
    // Two correctness rules apply here:
    //
    //   1. Fail closed on shard scan errors. A transient lookup failure on the
    //      shard that owns the live run must not silently fall through to
    //      `pick_for_new_workflow`. Otherwise a narrowed-writable-shard deployment
    //      can race into a duplicate start on a different shard.
    //
    //   2. Reuse the existing execution UUID *only* when an attach to a live run
    //      is expected. Some priors take the `replace_execution` branch of the
    //      core start path: a terminal prior, or a RUNNING/SUSPENDED prior under
    //      `TerminateIfRunning`. That branch seals the existing row and inserts a
    //      new one keyed by `request.exec_id`. Passing back the existing
    //      UUID would hit the primary-key constraint and the request would
    //      fail with a database error instead of replacing as documented.
    let pool = match api_state.storage_pool() {
        Ok(p) => p,
        Err(e) => return map_error(e).into_response(),
    };
    // The 4th element records whether this is a pure attach (existing RUNNING/SUSPENDED +
    // AllowDuplicate*). It skips start_input schema validation on an attach, where start_input is
    // never written, as the payload cap does.
    //
    // `canonical_shard` is the shard a fresh start would land on. A terminal, non-live prior found
    // on any OTHER shard must not anchor `replace_execution` there. That call seals and inserts on
    // `candidate_shard`'s own connection. A reconciled predecessor left on its former migration
    // target would then place the new run there. A subsequent plain `start_workflow` for the same
    // key routes straight to this shard. It finds nothing to stop it there, and admits a second
    // live run for the same key on two shards.
    //
    // The shared start rule chooses it. An unpinned, unkeyed start with an explicit id resolves by
    // `(workflow_name, workflow_id)` and never fails.
    let canonical_shard = match plan_start_shard(
        &runtime.router,
        &StartPlacementInput {
            workflow_name: &workflow_name,
            workflow_id: Some(&workflow_id),
            idempotency_key: None,
            placement: &ShardPlacement::Auto,
        },
    ) {
        Ok(plan) => plan.shard,
        Err(e) => return AutumnError::bad_request_msg(e.client_message()).into_response(),
    };
    let mut found_shard: Option<(ShardId, PoolConn, ExecutionId, bool)> = None;
    let mut seal_only: Option<ShardId> = None;
    for (candidate_shard, shard_pool) in pool.iter_shards() {
        let mut shard_conn = match acquire_conn(shard_pool).await {
            Ok(c) => c,
            Err(e) => return e.into_response(),
        };
        let hit = match harvest_workflow_executions::table
            .filter(harvest_workflow_executions::workflow_name.eq(&workflow_name))
            .filter(harvest_workflow_executions::workflow_id.eq(&workflow_id))
            .filter(harvest_workflow_executions::state.ne_all(["CONTINUED_AS_NEW", "TERMINATED"]))
            // An observed-terminal `MIGRATED` seal no longer occupies this key. The widened
            // active-uniqueness index already excludes it. Exclude it here too. Otherwise a sole
            // reconciled seal on the origin shard reads as a live copy still elsewhere. This
            // handler then refuses a request that would actually succeed as a fresh start. A live
            // replacement row never carries this marker, so it still matches unaffected.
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
            // A rebalanced SEAL is not the run. It matches this query, because `MIGRATED` is
            // neither CONTINUED_AS_NEW nor TERMINATED. Shards iterate in id order, so the seal on
            // the origin shard is found before the live copy on the target. Selecting it sends the
            // whole operation to a row that will never run again. The resolver sees a non-RUNNING
            // prior and upgrades to `TerminateIfRunning`. The start path refuses a rebalanced
            // prior, so the request 503s forever while the live run sits available on the next
            // shard.
            //
            // Keep scanning instead, remembering the seal only so a live copy
            // this node cannot see is refused rather than silently duplicated.
            if matches!(existing_state.as_str(), "MIGRATED" | "MIGRATING") {
                seal_only = Some(candidate_shard);
                continue;
            }
            // `PAUSED` is the persisted name for a suspended run
            // (`is_active_conflict_state`). `SUSPENDED` is kept alongside it
            // for parity with the other live-state checks of the `api` module. Both
            // are live wherever they are found. Attach (RUNNING only), or
            // route through `replace_execution` on THEIR OWN shard. Never
            // skipped: a business key has at most one live row, so nothing
            // later in the scan can outrank it.
            if matches!(existing_state.as_str(), "RUNNING" | "SUSPENDED" | "PAUSED") {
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
                found_shard = Some((candidate_shard, shard_conn, exec_id, will_attach));
                break;
            }
            // A dead, non-live prior (COMPLETED/FAILED/CANCELLED/TIMED_OUT). `replace_execution`
            // seals and inserts on the same connection. So this can never anchor a fresh run on a
            // shard other than the one it sits on (see the comment above the loop). Drop this
            // connection and keep scanning. Holding it via a `canonical_dead`-style fallback would
            // starve a later shard aliased to the same size-one pool. A live row found later still
            // wins. The fallback below reacquires `canonical_shard` fresh.
            //
            // `canonical_shard`, not this row's own shard. This applies even to a
            // FAILED/CANCELLED/TIMED_OUT row that stays resettable through `reset.rs`'s
            // `allow_terminal_source`. Landing the fresh start on the dead row's shard does not
            // work. A later plain `start_workflow` for the same key still routes to
            // `canonical_shard` regardless, finds nothing there, and admits a second live run
            // immediately. No reset is required, and this is the exact race the COMPLETED case
            // below, and its own test, already close.
            //
            // A resettable row left off `canonical_shard` this way can still be revived by a later
            // reset on its own shard. That produces a second live execution the far slower way.
            // Closing it needs cross-shard coordination this codebase deliberately does not have
            // (see the residency caveats of `docs/sharding.md`). Accepted as a known residual, not
            // fixed here.
        }
    }

    // A seal but no live copy anywhere this node can reach: the run is alive on
    // a shard with no pool here. Falling through would start a FRESH run for a
    // business key that is already held. The seal exists to prevent that
    // duplicate, so refuse retryably instead.
    if found_shard.is_none()
        && let Some(seal_shard) = seal_only
    {
        return AutumnError::service_unavailable_msg(format!(
            "workflow_id '{workflow_id}' is held by an execution that was rebalanced \
             off shard {}; its live copy is not reachable from this node, so the \
             signal-with-start is refused rather than starting a duplicate run",
            seal_shard.as_i32()
        ))
        .into_response();
    }

    let (shard, mut conn, exec_id, _will_attach) = if let Some(tuple) = found_shard {
        tuple
    } else {
        let conn = match db_conn_for_shard(api_state, canonical_shard).await {
            Ok(c) => c,
            Err(e) => return e.into_response(),
        };
        (
            canonical_shard,
            conn,
            ExecutionId::new_for_shard(canonical_shard),
            false,
        )
    };

    // Check admission gates unconditionally. `will_attach = true` means the pre-scan observed an
    // existing RUNNING execution. But that pre-scan is unlocked. The resolver can still start a
    // fresh execution if the RUNNING run completes before the FOR UPDATE lock is taken. Always
    // checking the gate closes that TOCTOU window. The cost is that it also blocks signals to
    // existing runs during an incident (use POST /workflows/{id}/signal instead).
    {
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
                    actor,
                    operation,
                    target_type: TARGET_WORKFLOW,
                    target_id: Some(workflow_name.as_str()),
                    route_or_command: route,
                    request_id,
                    idempotency_key: None,
                    status: STATUS_FAILED,
                    error_summary: Some("admission blocked by gate"),
                    shard_id: None,
                    source,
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

    // Start_input schema validation (when the workflow has one) runs *inside*
    // signal_with_start_workflow_execution_with_metrics. It runs under its FOR UPDATE lock, and
    // only on a genuine fresh start, not here before the lock. An unlocked pre-scan can observe a
    // live execution that completes before the lock of the core resolver, which escalates to a
    // fresh start. An unconditional pre-lock check would also reject a signal to a running
    // execution. It would do so whenever the payload fails the *start*-input schema.
    // Yet start_input is never written on an attach. Passing `workflow_info` below lets the core
    // primitive validate at the only point that is both race-free and semantically correct: inside
    // the lock, only when `created`.

    let trace_ctx = tracing::info_span!(
        "harvest.workflow.schedule",
        "otel.kind" = "producer",
        { ATTR_WORKFLOW_ID } = %workflow_name,
        { ATTR_EXECUTION_ID } = %exec_id,
        { ATTR_SHARD_ID } = i64::from(shard.as_i32()),
        { ATTR_QUEUE } = %queue_name,
    )
    .in_scope(|| runtime.registry.telemetry().capture_trace_context());

    let (concurrency_key, concurrency_limit, concurrency_on_conflict) = runtime
        .registry
        .start_concurrency(&workflow_name, &start_input);

    let (owner, runbook_url, severity, info_sla, info_execution_timeout, info_retry_policy_sws) =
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
    // An operator override wins over the declared value.
    let (info_execution_timeout, info_sla) =
        runtime
            .registry
            .apply_run_defaults(&workflow_name, info_execution_timeout, info_sla);
    let info_chain_execution_timeout = runtime.registry.chain_execution_timeout(&workflow_name);
    let sla = clamp_info_default_sla(info_sla, info_execution_timeout);
    let sws_workflow_retry_policy =
        info_retry_policy_sws.and_then(|p| serde_json::to_value(&p).ok());

    let result = signal_with_start_workflow_execution_with_metrics_and_codecs(
        &mut conn,
        SignalWithStartParams {
            workflow_name: &workflow_name,
            workflow_id: &workflow_id,
            exec_id,
            input: start_input,
            parent_id: None,
            queue_name: &queue_name,
            execution_timeout: request
                .execution_timeout_secs
                .map(jiff::SignedDuration::from_secs)
                .or_else(|| {
                    info_execution_timeout.and_then(autumn_harvest::time::from_std_bounded)
                }),
            memo: request.memo,
            search_attrs: request.search_attrs,
            reuse_policy,
            trace_context: trace_ctx,
            max_execution_timeout_ceiling: api_state.max_workflow_execution_timeout().map(|d| {
                autumn_harvest::time::from_std_bounded(d)
                    .unwrap_or(autumn_harvest::time::CHRONO_MAX_DURATION)
            }),
            // Chain-scoped lifetime cap: workflow-type default + fleet-wide ceiling-as-default, at
            // parity with the per-run timeout.
            chain_execution_timeout: info_chain_execution_timeout
                .and_then(autumn_harvest::time::from_std_bounded),
            max_workflow_chain_timeout_ceiling: api_state.max_workflow_chain_timeout().map(|d| {
                autumn_harvest::time::from_std_bounded(d)
                    .unwrap_or(autumn_harvest::time::CHRONO_MAX_DURATION)
            }),
            concurrency_key,
            concurrency_limit,
            concurrency_on_conflict,
            signal_name: &request.signal_name,
            signal_payload,
            idempotency_key: request.idempotency_key.clone(),
            max_workflow_input_bytes: effective_wf_cap,
            max_signal_payload_bytes: runtime.registry.max_signal_payload_bytes,
            owner,
            runbook_url,
            severity,
            context_headers: None,
            sla,
            reject_fresh_if_debounced,
            workflow_retry_policy: sws_workflow_retry_policy,
            max_workflow_attempts_ceiling: api_state.max_workflow_attempts(),
            workflow_info: runtime.registry.workflows.get(&workflow_name),
            start_source_override: request.start_source_override,
            start_source_ref_override: request.start_source_ref_override.clone(),
            tenant: None,
        },
        Some(runtime.registry.telemetry().metrics.as_ref()),
        // Gate a FRESH create AUTHORITATIVELY under the primitive's `FOR UPDATE` lock, not just at
        // the unlocked pre-check above. The pre-check catches the common case (gate already active
        // when the request lands) and also blocks attaches. This call closes the residual
        // request-internal TOCTOU where a gate is raised between that pre-check and the locked
        // create. The plain `api` start route gates under the lock for the same reason. A pre-check
        // block short-circuits before this call, so a fresh create is never double-counted.
        Some(autumn_harvest::admission_gate::GateMode::Check),
        runtime.registry.payload_codecs(),
    )
    .await;

    if let Err(HarvestError::DebounceFreshStart { .. }) = &result {
        // Failed-start audit (parity with the match arms below).
        let ar = NewAuditRecord {
            actor,
            operation,
            target_type: TARGET_WORKFLOW,
            target_id: Some(workflow_name.as_str()),
            route_or_command: route,
            request_id,
            idempotency_key: request.idempotency_key.as_deref(),
            status: STATUS_FAILED,
            error_summary: Some("debounced workflow: fresh start rejected"),
            shard_id: Some(shard.as_i32()),
            source,
        };
        let _ = audit::insert_audit(&mut conn, &ar).await;
        return AutumnError::bad_request_msg(format!(
            "workflow '{workflow_name}' has a debounce policy; a fresh start must use \
             POST /workflows/{workflow_name}/start (signal-with-start can only attach a \
             signal to an existing run for a debounced workflow)"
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
                actor,
                operation,
                target_type: TARGET_WORKFLOW,
                target_id: Some(exec_id_str.as_str()),
                route_or_command: route,
                request_id,
                idempotency_key: request.idempotency_key.as_deref(),
                status: STATUS_FAILED,
                error_summary: Some("workflow already exists"),
                shard_id: Some(shard.as_i32()),
                source,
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
        // A genuine fresh start whose start_input fails the target workflow's published schema. The
        // check runs inside the core primitive, under its lock. It is never raised for an attach,
        // since start_input is never validated there.
        Err(HarvestError::InputValidationFailed { violations }) => {
            let ar = NewAuditRecord {
                actor,
                operation,
                target_type: TARGET_WORKFLOW,
                target_id: None,
                route_or_command: route,
                request_id,
                idempotency_key: request.idempotency_key.as_deref(),
                status: STATUS_FAILED,
                error_summary: Some("input validation failed"),
                shard_id: Some(shard.as_i32()),
                source,
            };
            let _ = audit::insert_audit(&mut conn, &ar).await;
            (
                StatusCode::BAD_REQUEST,
                Json(serde_json::json!({
                    "error": "input validation failed",
                    "violations": violations,
                })),
            )
                .into_response()
        }
        // A declared per-tenant resource quota rejected a genuine fresh admission. Return a typed
        // 429 naming the exhausted resource/key/limit/current, exactly like the plain start route's
        // arm. It is never raised for an attach, since the quota check runs only on the
        // fresh-insert branch inside `start_or_load_workflow_execution_collect`. The primitive
        // itself already counted it on `harvest.quota.rejected`.
        Err(HarvestError::QuotaExceeded {
            workflow_name,
            key,
            resource,
            limit,
            current,
        }) => {
            let ar = NewAuditRecord {
                actor,
                operation,
                target_type: TARGET_WORKFLOW,
                target_id: Some(workflow_name.as_str()),
                route_or_command: route,
                request_id,
                idempotency_key: request.idempotency_key.as_deref(),
                status: STATUS_FAILED,
                error_summary: Some("quota exceeded"),
                shard_id: Some(shard.as_i32()),
                source,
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
                actor,
                operation,
                target_type: TARGET_WORKFLOW,
                target_id: None,
                route_or_command: route,
                request_id,
                idempotency_key: request.idempotency_key.as_deref(),
                status: STATUS_FAILED,
                error_summary: Some(err_str.as_str()),
                shard_id: Some(shard.as_i32()),
                source,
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
            let ar = NewAuditRecord {
                actor,
                operation,
                target_type: TARGET_WORKFLOW,
                target_id: Some(exec_id_str.as_str()),
                route_or_command: route,
                request_id,
                idempotency_key: request.idempotency_key.as_deref(),
                status: STATUS_SUCCEEDED,
                error_summary: None,
                shard_id: Some(shard.as_i32()),
                source,
            };
            if let Err(audit_err) = audit::insert_audit(&mut conn, &ar).await {
                tracing::error!(
                    error = %audit_err,
                    "audit insert failed for workflow.signal_with_start"
                );
                return AutumnError::service_unavailable_msg(format!(
                    "audit insert failed: {audit_err}"
                ))
                .into_response();
            }
            (
                status_code,
                Json(SignalWithStartResponse::from_outcome(outcome)),
            )
                .into_response()
        }
    }
}
