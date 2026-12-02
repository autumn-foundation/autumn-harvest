//! The workflow start route.

use super::audit_list::audit_context;
use super::auth::has_harvest_admin_access;
use super::db_access::{acquire_conn, db_conn_for_pinned_shard, db_conn_for_shard};
use super::errors::{map_error, quota_exceeded_body};
use super::parsing::{
    StartFailureAudit, audit_start_failure, parse_conflict_policy, parse_reuse_policy,
    parse_shard_placement,
};
use super::start_support::{
    extract_start_idempotency_header_key, handle_malformed_start_body, parse_delay_duration,
    probe_committed_start_replay, reject_empty_workflow_id, validate_start_idempotency_key,
    workflow_has_resolving_debounce, workflow_resolving_throttle,
};
use super::state::HarvestApiState;
use super::workflow_bodies::{AlreadyExistsResponse, StartWorkflowRequest, StartWorkflowResponse};
use super::workflow_read::{
    load_shed_response, start_error_response, std_to_bounded_duration, try_seconds,
};
use autumn_harvest::audit::{
    self, HEADER_IDEMPOTENCY_KEY, OP_WORKFLOW_START, STATUS_FAILED, STATUS_SUCCEEDED,
    TARGET_WORKFLOW,
};
use autumn_harvest::error::HarvestError;
use autumn_harvest::models::NewAuditRecord;
use autumn_harvest::schema::harvest_workflow_executions;
use autumn_harvest::telemetry::{ATTR_EXECUTION_ID, ATTR_QUEUE, ATTR_SHARD_ID, ATTR_WORKFLOW_ID};
use autumn_harvest::types::{ExecutionId, Priority, WorkflowIdConflictPolicy};
use autumn_harvest::{
    StartWorkflowParams, start_or_load_workflow_execution_with_metrics_and_codecs,
};
use autumn_web::error::AutumnError;
use autumn_web::reexports::axum;
use autumn_web::session::Session;
use axum::extract::Path;
use axum::extract::rejection::JsonRejection;
use axum::http::StatusCode;
use axum::{Extension, Json};
use diesel::{ExpressionMethods, OptionalExtension, QueryDsl};
use diesel_async::RunQueryDsl;
use serde_json::Value;

#[allow(clippy::too_many_lines, clippy::result_large_err)]
pub async fn start_workflow(
    Extension(api_state): Extension<HarvestApiState>,
    Path(workflow_name): Path<String>,
    maybe_session: Option<Extension<Session>>,
    verified_tenant: Option<Extension<crate::tenant::VerifiedTenant>>,
    headers: axum::http::HeaderMap,
    body: Result<Json<StartWorkflowRequest>, JsonRejection>,
) -> axum::response::Response {
    use axum::response::IntoResponse as _;

    // The tenant binding layer sets this for a tenant-bound caller (issue
    // #1977). The new run is stamped with it. The body cannot set a tenant.
    let tenant: Option<&str> = verified_tenant.as_ref().map(|Extension(t)| t.as_str());

    // issue #808: take the body as a `Result`, so a malformed JSON body no longer
    // short-circuits with axum's `400`/`422` before the handler runs. A retry that
    // carries its exactly-once key in the `Idempotency-Key` HEADER goes to the
    // committed-replay probe. Its body is irrelevant on a committed-key hit.
    // Otherwise the exact axum rejection is returned, so the no-key malformed-body
    // wire response is unchanged (AC1).
    let request = match body {
        Ok(Json(req)) => req,
        Err(rejection) => {
            return handle_malformed_start_body(
                &api_state,
                &workflow_name,
                &headers,
                rejection,
                tenant,
            )
            .await;
        }
    };

    // `audit_context` and `route` are cheap: no DB call, no runtime cost.
    // Compute them once here. The registry check, the issue #1353
    // empty-workflow_id check, and the probe below all need them.
    let (actor, source, request_id) = audit_context(&headers, &api_state);
    let route = "POST /workflows/{workflow_name}/start";

    // Workflow-start provenance (issue #740): default `api` for the plain HTTP
    // start route; a webhook-delegated start (`from_webhook`) overrides it to
    // `webhook`. Applied uniformly to the direct start and every deferred
    // (debounce/throttle/batch) admission carrier below.
    let effective_start_source = request
        .start_source_override
        .unwrap_or(autumn_harvest::StartSource::Api);
    let effective_start_source_ref = request.start_source_ref_override.clone();

    // issue #685: the early gate must NOT pre-empt a request that carries an
    // idempotency key. The #808 committed-replay claim is keyed on
    // `(workflow_name, idempotency_key)` ALONE. It is independent of the
    // reuse/conflict policy and of the caller's auth. So a later NON-admin retry with
    // the same key can replay a committed KEYED `Terminate` start, which an ADMIN may
    // legitimately have made. That retry must return the #808 `200` no-op, not a
    // `401`. A presence-only boolean (below) therefore defers any keyed request past
    // this early gate to the downstream path. It checks presence only and never
    // validates or errors here. The downstream resolver
    // (`extract_start_idempotency_header_key` / `validate_start_idempotency_key`)
    // still returns `400` for an empty or over-long key. A header counts as present
    // even if it is empty or invalid. Such a key resolves to a downstream `400`. That
    // is the correct answer for a caller that signalled idempotent intent: never an
    // early `401` and never a false `200`.
    let idempotency_key_present = headers.contains_key(HEADER_IDEMPOTENCY_KEY)
        || request
            .idempotency_key
            .as_deref()
            .is_some_and(|k| !k.trim().is_empty());

    // A start that can forcibly cancel a live prior requires admin auth. The gate is
    // NARROWED (issue #685 review) to the precise "can cancel a live run" capability:
    // the resolved active-prior behavior is `Terminate`. It does not match raw strings
    // on the reuse/conflict wire values. The flagship non-admin idempotent-starter
    // shape is `reuse = terminate_if_running` + `conflict = use_existing`. It resolves
    // to `Attach` (return the existing handle) and provably CANNOT cancel a live run.
    // Gating it on the raw `terminate_if_running` string would wrongly force admin.
    // That would defeat the non-admin webhook/cron user story.
    //
    // This gate is enforced in TWO places:
    //
    //  1. EARLY (here): an observable, KEY-ABSENT-ONLY auth check before the
    //     fail-closed `api_state.runtime()` check below. The auth decision is a pure
    //     function of the two request-body strings, the key-presence boolean, and
    //     `api_state` config. It needs neither the runtime nor a DB. It runs first, so
    //     an unauthenticated caller that could cancel a live run with NO idempotency
    //     key gets a `401` regardless of runtime readiness. That is defense in depth:
    //     authorize before the fail-closed resource check. It also restores the
    //     pre-#685 property that the gate is observable without a running DB. It is
    //     LENIENT in two ways. An unparseable policy string makes the `Ok`/`Ok` guard
    //     fail, and a fresh invalid string still returns `400` at the real parse. A
    //     KEYED request (`idempotency_key_present`) always defers. Deferring a keyed
    //     request preserves BOTH #808 outcomes. A committed-replay hit returns its
    //     `200` at the probe below, independent of caller and body. A genuinely-fresh
    //     keyed `Terminate` by a non-admin still gets a `401` from the authoritative
    //     gate below, which runs AFTER that probe. A cleanly-parsed non-`Terminate`
    //     combo (e.g. the flagship `terminate_if_running` + `use_existing` → `Attach`)
    //     is a no-op here.
    //
    //  2. AUTHORITATIVE (below, after both parses AND the #808 committed-replay
    //     probe): the belt-and-suspenders backstop on the cleanly-parsed policies. It
    //     is reachable for requests the early gate let through: admin,
    //     non-`Terminate`, or keyed. For a keyed request it runs after the probe that
    //     already returned `200` for a committed replay. So it only ever sees a
    //     genuinely-fresh keyed `Terminate`, and it correctly returns `401` for a
    //     non-admin. It never changes a running deployment's outcome.
    if let (Ok(early_reuse), Ok(early_conflict)) = (
        parse_reuse_policy(request.reuse_policy.as_deref()),
        parse_conflict_policy(request.conflict_policy.as_deref()),
    ) && autumn_harvest::execution::effective_active_conflict_behavior(
        early_reuse,
        early_conflict,
    ) == autumn_harvest::execution::ActiveConflictBehavior::Terminate
        && !idempotency_key_present
        && !has_harvest_admin_access(
            &api_state,
            maybe_session.as_ref().map(|Extension(s)| s.clone()),
        )
        .await
    {
        return AutumnError::unauthorized_msg("authentication required").into_response();
    }

    let runtime = match api_state.runtime() {
        Ok(r) => r,
        Err(e) => return map_error(e).into_response(),
    };

    if !runtime.registry.workflows.contains_key(&workflow_name) {
        if let Ok(pool) = api_state.storage_pool()
            && let Ok(mut conn) = acquire_conn(pool.default_pool()).await
        {
            let ar = NewAuditRecord {
                actor: &actor,
                operation: OP_WORKFLOW_START,
                target_type: TARGET_WORKFLOW,
                target_id: Some(workflow_name.as_str()),
                route_or_command: route,
                request_id: request_id.as_deref(),
                idempotency_key: None,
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
                operation: OP_WORKFLOW_START,
                target_type: TARGET_WORKFLOW,
                target_id: Some(workflow_name.as_str()),
                route_or_command: route,
                request_id: request_id.as_deref(),
                idempotency_key: None,
                status: STATUS_FAILED,
                error_summary: Some("registered DAG cannot be started via workflow route"),
                shard_id: None,
                source: &source,
            };
            let _ = audit::insert_audit(&mut conn, &ar).await;
        }
        return AutumnError::bad_request_msg(format!(
            "workflow '{workflow_name}' is a registered DAG; use POST /dags/{workflow_name}/trigger"
        ))
        .into_response();
    }

    // Request-scoped idempotency key (issue #808). The `Idempotency-Key` request
    // header wins over the body `idempotency_key` field. A present-but-empty (or
    // whitespace-only) key is a client error surfaced as `400`, never silently
    // downgraded to a non-idempotent start. Header and body share one validation
    // path (`validate_start_idempotency_key`), so the two never diverge — the
    // same helpers back the malformed-body probe above.
    let idempotency_key: Option<String> = match extract_start_idempotency_header_key(&headers) {
        Err(resp) => return resp,
        // Header wins when present and valid.
        Ok(Some(k)) => Some(k),
        // Header absent → fall back to the body field, same validation.
        Ok(None) => match validate_start_idempotency_key(
            request.idempotency_key.clone(),
            request.engine_derived_idempotency_key,
        ) {
            Err(resp) => return resp,
            Ok(k) => k,
        },
    };

    let explicit_workflow_id = request.workflow_id.is_some();
    let mut workflow_id = request
        .workflow_id
        .unwrap_or_else(|| uuid::Uuid::new_v4().to_string());
    let queue_name = request
        .queue
        .or_else(|| runtime.queues.as_slice().first().cloned())
        .unwrap_or_else(|| "default".to_string());
    let input = request.input.unwrap_or(Value::Null);

    // Compute target shard early so the gate check can filter by shard-scoped gates.
    //
    // issue #808: a request-scoped `idempotency_key` routes by the KEY (rendezvous
    // over `(workflow_name, idempotency_key)`), but ONLY when the `workflow_id` was
    // auto-generated (omitted). Then there is no stable business identity to
    // preserve. The per-request `workflow_id` varies per retry. Routing by
    // `workflow_id` would scatter same-key retries across shards in a multi-shard
    // deployment. Each shard would get its own `harvest_start_idempotency` claim row
    // and its own execution, which defeats dedup. Routing by the key co-locates them.
    //
    // When the caller supplies an EXPLICIT `workflow_id`, route by `workflow_id`
    // instead (the pre-#808 behavior). An explicit `workflow_id` is a stable business
    // identity. Routing by it *also* co-locates same-key retries, because the
    // `workflow_id` is constant across them. It also keeps the start on the shard
    // that owns `(workflow_name, workflow_id)`. The reuse-policy matrix and the
    // shard-local `(name, workflow_id)` uniqueness invariant depend on that. Routing a
    // keyed-and-explicit start by the key would land it on the key-derived shard.
    // There `start_or_load_workflow_execution` cannot see an existing
    // `(name, workflow_id)` run on the `workflow_id`-derived shard. That silently
    // breaks `RejectDuplicate` / `AllowDuplicate` and the uniqueness invariant.
    //
    // This branch resolves the P1↔P2 routing tension (see
    // docs/getting-started/06-idempotency.md). Always routing by key reintroduces the
    // P1 duplicate run for explicit-`workflow_id` starts. Always routing by
    // `workflow_id` breaks the P2/AC3 auto-gen dedup case. The two cannot coexist
    // under the shard-local, no-cross-shard-probe scope of #808. Consistency caveat:
    // for keyed dedup to converge, a client must supply a consistent `workflow_id`
    // across retries of the same delivery (same value, or consistently omitted). A
    // retry that changes its explicit `workflow_id` is not a retry of the same
    // delivery. It can route to a different shard. The no-key path is byte-for-byte
    // unchanged.
    //
    // issue #697: an explicit placement (`shard_id` or `residency_key`) OVERRIDES
    // both hash routes below. Residency is a hard placement contract: a tenant's
    // state must land on its designated database. So it outranks the keyed-dedup
    // co-location heuristic, which is only an optimisation for finding the claim
    // row. `Auto` (the default, and the only possibility when neither field is sent)
    // leaves the two branches byte-for-byte unchanged.
    //
    // Resolution happens BEFORE the #808 committed-replay probe, because the probe
    // must know which shard to probe. Consequence, documented in `docs/sharding.md`
    // and the api-contract: a retry must carry the SAME placement as the original
    // delivery. That is exactly the existing #808 consistency caveat for
    // `workflow_id`, for the same reason: both determine where the claim row lives.
    let placement = match parse_shard_placement(request.shard_id, request.residency_key.as_deref())
    {
        Ok(placement) => placement,
        Err(e) => {
            audit_start_failure(
                &api_state,
                &StartFailureAudit {
                    actor: &actor,
                    workflow_name: &workflow_name,
                    route,
                    request_id: request_id.as_deref(),
                    source: &source,
                    requested_shard_id: request.shard_id,
                },
                "invalid shard placement",
            )
            .await;
            return e.into_response();
        }
    };

    let shard = if placement.is_auto() {
        if let Some(ref key) = idempotency_key
            && !explicit_workflow_id
        {
            runtime.router.pick_for_idempotency_key(&workflow_name, key)
        } else {
            runtime
                .router
                .pick_for_new_workflow(&workflow_name, &workflow_id)
        }
    } else {
        // Resolve WITHOUT the writable check here. The #808 committed-replay probe
        // below also reads this shard, and writability is a fresh-start-only concern.
        // Enforcing it now would make a retry of an already-committed keyed start
        // return `400` instead of its mandated `200` no-op. The only cause would be
        // that the operator started draining the pinned shard in between. That
        // rejects work that creates nothing. The writable check runs further down,
        // after the probe, on the genuine fresh-start path. Every other validation
        // (unknown shard, undeclared residency key, blank key) still rejects here. So
        // an unresolvable placement can never fall through to a silent re-hash.
        match runtime
            .router
            .resolve_placement_for_lookup(&placement, &workflow_name, &workflow_id)
        {
            Ok(shard) => shard,
            Err(e) => {
                audit_start_failure(
                    &api_state,
                    &StartFailureAudit {
                        actor: &actor,
                        workflow_name: &workflow_name,
                        route,
                        request_id: request_id.as_deref(),
                        source: &source,
                        requested_shard_id: request.shard_id,
                    },
                    "unresolvable shard placement",
                )
                .await;
                // An unknown shard or an undeclared residency key is a caller
                // error, never a silent re-hash onto the default shard.
                //
                // The client gets the terse `client_message`, which names what THEY
                // got wrong. The enumerating form stays server-side: shard topology,
                // live drain state, and every declared residency key. Residency keys
                // are often tenant-identifying. Echoing the declared set would let
                // one probe enumerate other tenants.
                tracing::warn!(
                    workflow_name = %workflow_name,
                    error = %e,
                    "rejected explicit shard placement"
                );
                return AutumnError::bad_request_msg(e.client_message()).into_response();
            }
        }
    };

    // Is the resolved pin actually placeable? Computed here (cheap, in-memory)
    // but ENFORCED after the #808 probe -- see the two uses below.
    let pin_is_writable = placement.is_auto() || runtime.router.is_writable(shard);

    // issue #808: a keyed start that OMITS `workflow_id` gets an auto-generated
    // one. Per the routing rule above, the start routes by the KEY onto `shard`.
    // But a random auto-generated `workflow_id` hashes via `pick_for_new_workflow`
    // to a possibly DIFFERENT shard than `shard` (the key-shard). A later request may
    // then use the RETURNED `workflow_id` explicitly. Examples are a client that
    // echoes the response's `workflow_id`, or a fresh no-key `RejectDuplicate` start
    // on that id. It routes via `pick_for_new_workflow` to the `workflow_id`-shard
    // and cannot see the execution, which lives on the key-shard. It then creates a
    // SECOND active run with the same `workflow_id`. That breaks the shard-local
    // `(workflow_name, workflow_id)` uniqueness invariant.
    //
    // So mint the auto-generated `workflow_id` by bounded rejection sampling until it
    // hashes to the key-shard. Its later explicit reuse then routes to the shard the
    // execution lives on. Both `pick_for_new_workflow` and `pick_for_idempotency_key`
    // apply the writable-subset redirect, so `shard` is comparable. Single-shard
    // (default) converges on the first candidate, because `pick_for_new_workflow`
    // returns the one shard. Multi-shard converges in ~N expected iterations (cheap
    // seahash). The cap is a safety backstop only. Explicit client-chosen
    // `workflow_id`s (routed by `workflow_id`, subject to the documented consistency
    // caveat) and the no-key path are UNCHANGED.
    //
    // issue #697 extends the SAME rejection sampling to an explicitly PINNED start
    // whose `workflow_id` was auto-generated, for the identical reason. A pin moves
    // the run off its hash-derived shard. A later request that reuses the RETURNED
    // `workflow_id` without repeating the pin would route by hash to a different
    // shard. It would miss the execution and create a second active run under the
    // same `workflow_id`. Minting the id onto the pinned shard closes that hole for
    // every auto-generated id. The pinned shard is always in `writable_shards`
    // (`resolve_placement` rejects a drained shard), so `pick_for_new_workflow` can
    // return it and the loop converges.
    //
    // The hole CANNOT be closed for an EXPLICIT caller-chosen `workflow_id`, because
    // the id is the caller's business identity and cannot be re-minted. For that case
    // the caller must pin consistently across every start for a given `workflow_id`.
    // That is the same consistency contract #808 already documents for keyed dedup.
    // See `docs/sharding.md`.
    //
    // `pin_is_writable` gates the loop. `pick_for_new_workflow` applies the
    // writable-subset redirect, so it can NEVER return a drained shard. Without this
    // guard a pin at a drained shard would spin the full `MINT_CAP` and warn. The
    // fresh-start path would reject the start moments later anyway. A dedup hit never
    // uses the minted id (it returns the original execution), so skipping the mint
    // costs nothing.
    //
    // A reserved (cell) shard is writable, but unpinned placement never picks
    // it (issue #1837). No minted id can hash there, so the loop skips it.
    // A cell tenant must pin every start, as ADR 0004 states.
    if (idempotency_key.is_some() || !placement.is_auto())
        && !explicit_workflow_id
        && pin_is_writable
        && runtime.router.accepts_unpinned(shard)
    {
        const MINT_CAP: u32 = 10_000;
        let mut attempts = 0u32;
        while runtime
            .router
            .pick_for_new_workflow(&workflow_name, &workflow_id)
            != shard
        {
            attempts += 1;
            if attempts > MINT_CAP {
                tracing::warn!(
                    workflow_name = %workflow_name,
                    shard = ?shard,
                    "could not mint a workflow_id on the target shard after {attempts} attempts; using last candidate"
                );
                break;
            }
            workflow_id = uuid::Uuid::new_v4().to_string();
        }
    }

    // issue #697 (AC5): echo the resolved shard, so an operator can audit that a
    // residency-pinned start landed where it was pinned. The operator then need not
    // decode the `execution_id` UUID by hand. Only a pinned request populates it, so
    // an unpinned start's response stays byte-identical to a pre-#697 build.
    let pinned_shard_id: Option<i32> = (!placement.is_auto()).then(|| shard.as_i32());

    // INVARIANT (issue #808): the committed-replay dedup probe must precede ALL
    // fresh-start-only rejections. Those are the reuse-policy parse,
    // throttle/debounce/batch mutual exclusion, input-schema #373, completion-callback
    // SSRF #605, delay/`start_at`, and admission gate #377. So a retry of an
    // already-successful key always returns the `200` no-op. That holds even for a
    // now-invalid replay body or a policy tightened after the original delivery.
    // Those rules govern *fresh* work. A retry of an already-successful keyed start
    // creates no new work. So a retry must not fail on a change made since the
    // original delivery. Such a change is a tightened rule, a now-invalid
    // `reuse_policy` string, or a new throttle/debounce/batch policy. The probe
    // therefore runs before `parse_reuse_policy` and before the
    // debounce/batch/throttle applicability is even computed. Those apply only to a
    // genuine fresh keyed start (a probe miss). Only genuine prerequisites run above
    // it: key validation, the registry/DAG 404/400 existence check, and workflow_id +
    // shard resolution (needed to know which shard to probe).
    //
    // The capability-precise admin gate (issue #685 review) is computed from the
    // PARSED reuse+conflict policies. So it runs after them, and hence after this
    // probe. That is safe. A committed replay returns the already-committed run and
    // performs no NEW cancel. A non-admin can never commit a `Terminate` start in the
    // first place, because the fresh-start path always gates before creating one. So
    // there is never a committed replay through which a non-admin bypasses the gate.
    //
    // The probe reads the keyed claim on the same key-derived `shard` that the
    // reserve below uses, so it observes the claim the original delivery wrote. A hit
    // returns the original execution verbatim. That is standard idempotency-key
    // semantics: the retry's body is irrelevant. Body-mismatch detection is out of
    // scope for #808. A miss falls through to the full fresh-start path unchanged.
    // That path's reserve+start transaction runs an `ON CONFLICT` upsert with a row
    // lock. It remains the *authoritative* dedup for the concurrent-first-delivery
    // race. Two simultaneous first deliveries both miss this probe, because nothing
    // is committed yet. Both proceed, and the reserve serializes them: one creates,
    // one dedups. This early probe is an additional fast path for COMMITTED replays
    // only, never a replacement for the reserve.
    if let Some(ref key) = idempotency_key
        && let Some(resp) = probe_committed_start_replay(
            &api_state,
            &workflow_name,
            key,
            shard,
            &actor,
            &source,
            request_id.as_deref(),
            route,
            pinned_shard_id,
            tenant,
        )
        .await
    {
        return resp;
    }

    // This check is fresh-start-only, like every check below (issue #1353).
    // It runs AFTER the committed-replay probe above. A keyed start that
    // (pre-#1353) committed under an empty workflow_id can still be
    // retried. Such a retry must return the `200` no-op, not a `400`. A
    // `400` here would contradict the retry's own prior success. It would
    // also audit a working retry as a failure.
    if let Err(resp) = reject_empty_workflow_id(Some(workflow_id.as_str())) {
        audit_start_failure(
            &api_state,
            &StartFailureAudit {
                actor: &actor,
                workflow_name: &workflow_name,
                route,
                request_id: request_id.as_deref(),
                source: &source,
                requested_shard_id: request.shard_id,
            },
            "empty workflow_id",
        )
        .await;
        return resp;
    }

    // issue #697: enforce writability HERE, not at resolution time. Placing new work
    // on a shard the operator is draining contradicts the drain. So a fresh pinned
    // start at a drained shard is a `400`. This is a fresh-start-only concern, so it
    // must sit after the #808 committed-replay probe above. Otherwise consider an
    // at-least-once retry of an already-committed keyed start. Its mandated `200`
    // no-op would flip to a `400` the moment the operator began draining the
    // pinned shard. That rejects a delivery that creates no new work.
    //
    // `resolve_placement` (the FULL readable+writable resolution) does the check,
    // not a hand-built copy here. So the router stays the single source of truth for
    // what "placeable" means, and the two call sites can never drift.
    if !pin_is_writable
        && let Err(err) = runtime
            .router
            .resolve_placement(&placement, &workflow_name, &workflow_id)
    {
        audit_start_failure(
            &api_state,
            &StartFailureAudit {
                actor: &actor,
                workflow_name: &workflow_name,
                route,
                request_id: request_id.as_deref(),
                source: &source,
                requested_shard_id: request.shard_id,
            },
            "shard placement at a non-writable shard",
        )
        .await;
        tracing::warn!(
            workflow_name = %workflow_name,
            error = %err,
            "rejected explicit shard placement at a drained shard"
        );
        return AutumnError::bad_request_msg(err.client_message()).into_response();
    }

    // Fresh-start-only validation: parse the reuse policy. It runs AFTER the
    // committed-replay probe above (issue #808). So a retry of an already-successful
    // keyed start with a now-invalid `reuse_policy` string returns the `200` no-op,
    // not a `400`. The retry's body is irrelevant on a dedup hit. Only the
    // reserve+start path further down consumes the parsed `reuse_policy`.
    let reuse_policy = match parse_reuse_policy(request.reuse_policy.as_deref()) {
        Ok(p) => p,
        Err(e) => {
            if let Ok(pool) = api_state.storage_pool()
                && let Ok(mut conn) = acquire_conn(pool.default_pool()).await
            {
                let ar = NewAuditRecord {
                    actor: &actor,
                    operation: OP_WORKFLOW_START,
                    target_type: TARGET_WORKFLOW,
                    target_id: Some(workflow_name.as_str()),
                    route_or_command: route,
                    request_id: request_id.as_deref(),
                    idempotency_key: None,
                    status: STATUS_FAILED,
                    error_summary: Some("invalid reuse policy"),
                    shard_id: None,
                    source: &source,
                };
                let _ = audit::insert_audit(&mut conn, &ar).await;
            }
            return e.into_response();
        }
    };

    // Fresh-start-only validation: parse the active-prior conflict policy
    // (issue #685). Like `reuse_policy` above, it runs AFTER the committed-replay
    // probe. So a retry of an already-successful keyed start with a now-invalid
    // `conflict_policy` string returns the `200` no-op, not a `400`. The parsed
    // `conflict_policy` goes into the `StartWorkflowParams` built below, on both the
    // plain and the #808 keyed paths. The throttle admission-gate bypass also reads
    // it. It governs a RUNNING/PAUSED prior only.
    let conflict_policy = match parse_conflict_policy(request.conflict_policy.as_deref()) {
        Ok(p) => p,
        Err(e) => {
            if let Ok(pool) = api_state.storage_pool()
                && let Ok(mut conn) = acquire_conn(pool.default_pool()).await
            {
                let ar = NewAuditRecord {
                    actor: &actor,
                    operation: OP_WORKFLOW_START,
                    target_type: TARGET_WORKFLOW,
                    target_id: Some(workflow_name.as_str()),
                    route_or_command: route,
                    request_id: request_id.as_deref(),
                    idempotency_key: None,
                    status: STATUS_FAILED,
                    error_summary: Some("invalid conflict policy"),
                    shard_id: None,
                    source: &source,
                };
                let _ = audit::insert_audit(&mut conn, &ar).await;
            }
            return e.into_response();
        }
    };

    // Capability-precise admin gate (issue #685 review). Admin is required iff this
    // request could cancel a currently-active (RUNNING/PAUSED) prior, i.e. the
    // resolved active-prior behavior is `Terminate`. `Terminate` is the ONLY
    // active-prior resolution that cancels live work. The other two touch nothing:
    // `Attach` returns the existing handle, and `Fail` returns `Err(AlreadyExists)`.
    //
    // Reachable Terminate combos (all admin-gated here) are `conflict =
    // terminate_existing` (any reuse), or `reuse = terminate_if_running` with the
    // default/omitted conflict. `Unspecified` falls back to the reuse policy's native
    // `Terminate`. Deliberately NON-admin (the fix): `reuse = terminate_if_running`
    // with `conflict = use_existing` (→ Attach) or `fail` (→ Fail). That is the
    // flagship non-admin idempotent starter, which cannot cancel a live run. A
    // `terminate_if_running` + `use_existing` start over a TERMINAL prior
    // fresh-replaces an already-dead run and touches no live work. That equals the
    // already-non-admin `allow_duplicate_failed_only` replace path, so it is
    // correctly not admin-gated.
    //
    // This runs after both parses. An invalid value now returns `400` before it
    // reaches the gate, which is more correct. For a keyed start it runs AFTER the
    // #808 committed-replay probe, which has already returned `200` for a committed
    // replay. So this gate only ever sees a genuinely-fresh keyed `Terminate`, and it
    // correctly returns `401` for a non-admin. This is the authoritative backstop for
    // keyed cancel-capable requests, which the early gate deliberately defers. A
    // keyed request may be a committed replay of an ADMIN's start, so it must reach
    // the probe before any auth rejection.
    if autumn_harvest::execution::effective_active_conflict_behavior(reuse_policy, conflict_policy)
        == autumn_harvest::execution::ActiveConflictBehavior::Terminate
        && !has_harvest_admin_access(&api_state, maybe_session.map(|Extension(session)| session))
            .await
    {
        return AutumnError::unauthorized_msg("authentication required").into_response();
    }

    // A debounced start's execution lands on the debounce-key's shard, not this
    // workflow-id-derived `shard`. Skip the workflow-id-shard gate for debounced
    // starts. Otherwise a gate on that shard could reject a request whose work
    // is created elsewhere. The debounce block below enforces the gate on the
    // correct (debounce-key) shard transactionally. This is safe: a debounced
    // request only creates NEW work on the debounce shard. It falls through to the
    // normal start path solely for an already-live execution (idempotent return, no
    // new work) (issue #499).
    let is_debounced_start =
        workflow_has_resolving_debounce(&runtime.registry, &workflow_name, &input);

    let batch_settings_res: Result<_, axum::response::Response> = (|| {
        let macro_policy = runtime
            .registry
            .workflows
            .get(&workflow_name)
            .and_then(|info| info.batch.as_ref());

        let resolved_key = request.batch_key.clone().or_else(|| {
            macro_policy.and_then(|policy| {
                autumn_harvest::debounce::resolve_debounce_key(&policy.key_expr, &input)
            })
        });

        if let Some(key) = resolved_key {
            let max_size = request
                .batch_max_size
                .or_else(|| macro_policy.map(|p| p.max_size))
                .unwrap_or(10);

            if !(1..=1000).contains(&max_size) {
                return Err((
                    axum::http::StatusCode::BAD_REQUEST,
                    Json(serde_json::json!({
                        "error": format!("batch_max_size ({max_size}) must be between 1 and 1000")
                    })),
                )
                    .into_response());
            }

            let max_wait =
                if let Some(ref w_str) = request.batch_max_wait {
                    match autumn_harvest::task_duration(w_str) {
                        Some(d) => d,
                        None => return Err((
                            axum::http::StatusCode::BAD_REQUEST,
                            Json(serde_json::json!({ "error": "invalid batch_max_wait duration" })),
                        )
                            .into_response()),
                    }
                } else {
                    macro_policy.map_or(std::time::Duration::from_secs(10), |p| p.max_wait)
                };

            if max_wait > std::time::Duration::from_hours(24) {
                return Err((
                    axum::http::StatusCode::BAD_REQUEST,
                    Json(serde_json::json!({
                        "error": "batch_max_wait cannot exceed 24 hours"
                    })),
                )
                    .into_response());
            }

            Ok((true, Some(key), max_size, max_wait))
        } else {
            Ok((false, None, 0, std::time::Duration::ZERO))
        }
    })();

    let (has_batch_policy, resolved_batch_key, batch_max_size, batch_max_wait) =
        match batch_settings_res {
            Ok(settings) => settings,
            Err(response) => return response,
        };

    if is_debounced_start && has_batch_policy {
        return (
            axum::http::StatusCode::BAD_REQUEST,
            Json(serde_json::json!({ "error": "debounce and batching are mutually exclusive" })),
        )
            .into_response();
    }

    // Start-throttle applicability (issue #607). A throttle is mutually exclusive
    // with debounce/batch. Those collapse a burst into one run, while a throttle
    // paces and defers every start. Combining them has no coherent semantics.
    let throttle_applies =
        workflow_resolving_throttle(&runtime.registry, &workflow_name, &input).is_some();
    if throttle_applies && (is_debounced_start || has_batch_policy) {
        return (
            axum::http::StatusCode::BAD_REQUEST,
            Json(serde_json::json!({
                "error": "start throttle is mutually exclusive with debounce and batching"
            })),
        )
            .into_response();
    }

    // issue #808: a request-scoped idempotency key requires a synchronous, single
    // execution id to converge on. Throttle / debounce / batch all defer the start
    // and return no exec id up front. So "converge on the same exec id" has no
    // coherent meaning with them. Reject the combination. Only a *genuine fresh*
    // keyed start reaches this check. The committed-replay probe above already
    // turned an at-least-once retry of an earlier keyed start into a `200` no-op. So
    // a workflow that gained a throttle/debounce/batch policy after an original
    // keyed start still returns the existing execution on retry, not a `400`.
    // Issue #1977: a deferred start creates its run later, through a path
    // that carries no tenant. Refuse it for a tenant-bound caller rather
    // than start a run the caller then cannot reach.
    if tenant.is_some() && (throttle_applies || is_debounced_start || has_batch_policy) {
        return (
            axum::http::StatusCode::BAD_REQUEST,
            Json(serde_json::json!({
                "error": "a tenant-bound start cannot be throttled, debounced or batched"
            })),
        )
            .into_response();
    }
    if idempotency_key.is_some() && (throttle_applies || is_debounced_start || has_batch_policy) {
        return (
            axum::http::StatusCode::BAD_REQUEST,
            Json(serde_json::json!({
                "error": "idempotency_key cannot be combined with throttle/debounce/batch start"
            })),
        )
            .into_response();
    }

    // Issue #1976: a deferred start (throttle, debounce or batch) fires later
    // through its own start path. That path takes the run's quota key, so an
    // explicit fairness key would apply only to a start that runs at once.
    // Reject the combination, as for `idempotency_key`.
    if let Some(key) = request.fairness_key.as_deref() {
        if throttle_applies || is_debounced_start || has_batch_policy {
            return (
                axum::http::StatusCode::BAD_REQUEST,
                Json(serde_json::json!({
                    "error": "fairness_key cannot be combined with throttle/debounce/batch start"
                })),
            )
                .into_response();
        }
        if let Err(err) = autumn_harvest::queue_fairness::validate_fairness_key(key) {
            return (
                axum::http::StatusCode::BAD_REQUEST,
                Json(serde_json::json!({ "error": err.to_string() })),
            )
                .into_response();
        }
    }

    // issue #685: a non-default `conflict_policy` resolves a collision with an
    // *active* (RUNNING/PAUSED) prior at request time (attach / fail / cancel +
    // start fresh). Throttle / debounce / batch all DEFER the start. No start
    // happens synchronously, and there is no active prior to resolve at request
    // time. So a `use_existing` / `fail` / `terminate_existing` decision is undefined
    // with them. Reject the combination, which mirrors the
    // `idempotency_key`-vs-deferred-start mutual exclusion above. `unspecified` (the
    // default) is unaffected. So a throttled/debounced/batched workflow that omits
    // the field, or sends `unspecified`, is byte-for-byte unchanged (AC-6/AC-7).
    // `conflict_policy` with `idempotency_key` is allowed, because those compose.
    // The keyed path still resolves an active-prior collision under the reservation
    // transaction.
    if conflict_policy != WorkflowIdConflictPolicy::Unspecified
        && (throttle_applies || is_debounced_start || has_batch_policy)
    {
        return (
            axum::http::StatusCode::BAD_REQUEST,
            Json(serde_json::json!({
                "error": "conflict_policy is not supported for a throttled, debounced, or batched \
                          workflow; the start is deferred and has no active prior to resolve at \
                          request time"
            })),
        )
            .into_response();
    }

    // issue #697: an explicit shard placement pins where the execution's data
    // lands. Debounce (#499) and batch (#518) DEFER the start and derive their own
    // shard from the debounce/batch KEY. That co-location is load-bearing: the
    // `UNIQUE (workflow_name, debounce_key)` upsert collapse only works if every
    // admission for a key lands on the same shard. Honouring a per-request pin would
    // break the collapse whenever two admissions for one key pinned different
    // shards. So rejecting is the correct outcome, and it is mandatory rather than
    // cosmetic. Silently accepting the request and re-hashing would place
    // residency-bound data in the wrong database. It would also return `202` with no
    // `shard_id` for the caller to check. That is the exact silent-fallback failure
    // mode this feature exists to remove.
    // Throttle (#607) is NOT included: it threads the resolved `shard` through
    // to `reserve_or_defer`, so a pinned throttled start is honoured.
    if !placement.is_auto() && (is_debounced_start || has_batch_policy) {
        audit_start_failure(
            &api_state,
            &StartFailureAudit {
                actor: &actor,
                workflow_name: &workflow_name,
                route,
                request_id: request_id.as_deref(),
                source: &source,
                requested_shard_id: request.shard_id,
            },
            "shard placement on a deferred start",
        )
        .await;
        return (
            axum::http::StatusCode::BAD_REQUEST,
            Json(serde_json::json!({
                "error": "shard_id/residency_key is not supported for a debounced or batched \
                          workflow; the start is deferred and its shard is derived from the \
                          debounce/batch key so all admissions for that key collapse together"
            })),
        )
            .into_response();
    }

    // issue #377 / issue #618 (PR #1014): the core start primitive now enforces the
    // admission gate AUTHORITATIVELY. It does so where it decides to CREATE a new
    // execution, under a `FOR UPDATE` lock on any prior run. The
    // plain / keyed (#808) start calls below pass `Some(GateMode::Check)`. A blocked
    // fresh admission returns `HarvestError::AdmissionBlocked`, which the primitive
    // records once and the match arms map to `503`. This replaced an earlier unlocked
    // pre-read gate decision entirely. That decision had a residual seal-under-lock
    // TOCTOU. The debounce / batch / throttle mutual-exclusion 400s and the #808
    // committed-replay probe above are unaffected. NOTE: the
    // auto-generated-workflow_id and throttle paths reach the same gated plain/keyed
    // start below.

    // issue #373: validate input against the workflow's published JSON Schema (if any).
    // Runs before the delayed-start checks so bad inputs fail fast and never
    // reach the DB or appear in harvest_dead_letters.
    if let Some(info) = runtime.registry.workflows.get(&workflow_name)
        && let Err(violations) = info.validate_input(&input)
    {
        use serde_json::json;
        #[derive(serde::Serialize)]
        struct ValidationFailure {
            error: &'static str,
            violations: Vec<autumn_harvest::info::SchemaViolation>,
        }
        let body = json!(ValidationFailure {
            error: "input validation failed",
            violations,
        });
        if let Ok(pool) = api_state.storage_pool()
            && let Ok(mut conn) = acquire_conn(pool.default_pool()).await
        {
            let ar = NewAuditRecord {
                actor: &actor,
                operation: OP_WORKFLOW_START,
                target_type: TARGET_WORKFLOW,
                target_id: Some(workflow_name.as_str()),
                route_or_command: route,
                request_id: request_id.as_deref(),
                idempotency_key: None,
                status: STATUS_FAILED,
                error_summary: Some("input schema validation failed"),
                shard_id: None,
                source: &source,
            };
            let _ = audit::insert_audit(&mut conn, &ar).await;
        }
        return (axum::http::StatusCode::BAD_REQUEST, Json(body)).into_response();
    }

    // issue #605: validate each completion-callback target against the
    // operator-configured SSRF host allowlist before the workflow is
    // admitted. Runs before delayed-start checks for the same "fail fast,
    // never reach the DB" reasoning as the schema check above.
    let completion_callbacks = match request.completion_callbacks.clone() {
        None => None,
        Some(raw) => {
            let targets: Vec<autumn_harvest::completion_callback::CallbackTarget> =
                match serde_json::from_value(raw.clone()) {
                    Ok(t) => t,
                    Err(e) => {
                        if let Ok(pool) = api_state.storage_pool()
                            && let Ok(mut conn) = acquire_conn(pool.default_pool()).await
                        {
                            let ar = NewAuditRecord {
                                actor: &actor,
                                operation: OP_WORKFLOW_START,
                                target_type: TARGET_WORKFLOW,
                                target_id: Some(workflow_name.as_str()),
                                route_or_command: route,
                                request_id: request_id.as_deref(),
                                idempotency_key: None,
                                status: STATUS_FAILED,
                                error_summary: Some("malformed completion_callbacks"),
                                shard_id: None,
                                source: &source,
                            };
                            let _ = audit::insert_audit(&mut conn, &ar).await;
                        }
                        return (
                            axum::http::StatusCode::BAD_REQUEST,
                            Json(serde_json::json!({
                                "error": "malformed completion_callbacks",
                                "message": e.to_string(),
                            })),
                        )
                            .into_response();
                    }
                };

            let policy = api_state.completion_callback_ssrf_policy();
            for target in &targets {
                if let Err(rejection) =
                    autumn_harvest::completion_callback::validate_target_url(&target.url, &policy)
                {
                    if let Ok(pool) = api_state.storage_pool()
                        && let Ok(mut conn) = acquire_conn(pool.default_pool()).await
                    {
                        let ar = NewAuditRecord {
                            actor: &actor,
                            operation: OP_WORKFLOW_START,
                            target_type: TARGET_WORKFLOW,
                            target_id: Some(workflow_name.as_str()),
                            route_or_command: route,
                            request_id: request_id.as_deref(),
                            idempotency_key: None,
                            status: STATUS_FAILED,
                            error_summary: Some("completion callback target rejected"),
                            shard_id: None,
                            source: &source,
                        };
                        let _ = audit::insert_audit(&mut conn, &ar).await;
                    }
                    return (
                        axum::http::StatusCode::UNPROCESSABLE_ENTITY,
                        Json(serde_json::json!({
                            "error": "completion callback target rejected",
                            "url": target.url,
                            "rejection": rejection,
                        })),
                    )
                        .into_response();
                }
            }
            Some(raw)
        }
    };

    // Validate delayed start parameters (issue #322)
    if request.start_at.is_some() && request.delay.is_some() {
        if let Ok(pool) = api_state.storage_pool()
            && let Ok(mut conn) = acquire_conn(pool.default_pool()).await
        {
            let ar = NewAuditRecord {
                actor: &actor,
                operation: OP_WORKFLOW_START,
                target_type: TARGET_WORKFLOW,
                target_id: Some(workflow_name.as_str()),
                route_or_command: route,
                request_id: request_id.as_deref(),
                idempotency_key: None,
                status: STATUS_FAILED,
                error_summary: Some("Cannot specify both start_at and delay"),
                shard_id: None,
                source: &source,
            };
            let _ = audit::insert_audit(&mut conn, &ar).await;
        }
        return AutumnError::bad_request_msg("Cannot specify both start_at and delay")
            .into_response();
    }

    let max_delay = api_state.max_workflow_start_delay();

    let delay = if let Some(ref delay_str) = request.delay {
        let std_d = match parse_delay_duration(delay_str) {
            Ok(d) => d,
            Err(e) => {
                if let Ok(pool) = api_state.storage_pool()
                    && let Ok(mut conn) = acquire_conn(pool.default_pool()).await
                {
                    let ar = NewAuditRecord {
                        actor: &actor,
                        operation: OP_WORKFLOW_START,
                        target_type: TARGET_WORKFLOW,
                        target_id: Some(workflow_name.as_str()),
                        route_or_command: route,
                        request_id: request_id.as_deref(),
                        idempotency_key: None,
                        status: STATUS_FAILED,
                        error_summary: Some("invalid delay duration"),
                        shard_id: None,
                        source: &source,
                    };
                    let _ = audit::insert_audit(&mut conn, &ar).await;
                }
                return e.into_response();
            }
        };
        if std_d > max_delay {
            let err_msg = format!(
                "Requested delay ({std_d:?}) exceeds maximum permitted delay ({max_delay:?})",
            );
            if let Ok(pool) = api_state.storage_pool()
                && let Ok(mut conn) = acquire_conn(pool.default_pool()).await
            {
                let ar = NewAuditRecord {
                    actor: &actor,
                    operation: OP_WORKFLOW_START,
                    target_type: TARGET_WORKFLOW,
                    target_id: Some(workflow_name.as_str()),
                    route_or_command: route,
                    request_id: request_id.as_deref(),
                    idempotency_key: None,
                    status: STATUS_FAILED,
                    error_summary: Some("delay exceeds maximum permitted delay"),
                    shard_id: None,
                    source: &source,
                };
                let _ = audit::insert_audit(&mut conn, &ar).await;
            }
            return AutumnError::bad_request_msg(err_msg).into_response();
        }
        let Some(delay) = std_to_bounded_duration(std_d) else {
            return AutumnError::bad_request_msg("delay duration overflow").into_response();
        };
        Some(delay)
    } else {
        None
    };

    if let Some(sa) = request.start_at {
        let max_delay_bound =
            std_to_bounded_duration(max_delay).unwrap_or_else(|| autumn_harvest::time::days(365));
        // jiff ends in the year 9999. A later cap saturates, so every
        // `start_at` is within it, as it was under chrono.
        let max_start_at = jiff::Timestamp::now()
            .checked_add(max_delay_bound)
            .unwrap_or(jiff::Timestamp::MAX);
        if sa > max_start_at {
            let err_msg = format!(
                "Requested start_at ({sa:?}) exceeds maximum permitted delay ({max_start_at:?})",
            );
            if let Ok(pool) = api_state.storage_pool()
                && let Ok(mut conn) = acquire_conn(pool.default_pool()).await
            {
                let ar = NewAuditRecord {
                    actor: &actor,
                    operation: OP_WORKFLOW_START,
                    target_type: TARGET_WORKFLOW,
                    target_id: Some(workflow_name.as_str()),
                    route_or_command: route,
                    request_id: request_id.as_deref(),
                    idempotency_key: None,
                    status: STATUS_FAILED,
                    error_summary: Some("start_at exceeds maximum permitted delay"),
                    shard_id: None,
                    source: &source,
                };
                let _ = audit::insert_audit(&mut conn, &ar).await;
            }
            return AutumnError::bad_request_msg(err_msg).into_response();
        }
    }

    let max_delay_bound = std_to_bounded_duration(max_delay);

    // Issue #252: compute effective cap; enforcement happens inside
    // start_or_load_workflow_execution so duplicate-resolution (409) runs first.
    let effective_wf_cap = runtime
        .registry
        .workflows
        .get(&workflow_name)
        .and_then(|info| info.max_input_bytes)
        .map_or(runtime.registry.max_workflow_input_bytes, |per_wf| {
            per_wf.max(runtime.registry.max_workflow_input_bytes)
        });

    // Resolve per-key concurrency policy from WorkflowInfo (issue #247).
    let (concurrency_key, concurrency_limit, concurrency_on_conflict) =
        runtime.registry.concurrency_policy(&workflow_name).map_or(
            (
                None,
                None,
                autumn_harvest::concurrency::ConcurrencyOnConflict::Defer,
            ),
            |policy| {
                let key =
                    autumn_harvest::concurrency::resolve_concurrency_key(policy.key_expr, &input);
                (key, Some(policy.limit), policy.on_conflict)
            },
        );

    // Capture trace context for debounced starts. It must happen before the debounce
    // branch returns 202, because the normal path captures it inside a later OTel span.
    let debounce_trace_ctx = runtime.registry.telemetry().capture_trace_context();

    // Debounce admission gate (issue #499): collapse trigger bursts into one run.
    // Check the WorkflowInfo debounce policy. If a policy applies and the key
    // resolves, upsert a pending-debounce record and return 202 Accepted.
    if let Some((debounce_policy, resolved_key)) = runtime
        .registry
        .workflows
        .get(&workflow_name)
        .and_then(|info| info.debounce.as_ref())
        .and_then(|policy| {
            autumn_harvest::debounce::resolve_debounce_key(policy.key_expr, &input)
                .map(|key| (policy, key))
        })
    {
        // Debounce defers the start until the burst settles. So an explicit scheduled
        // start (`start_at`/`delay`) is contradictory: the requested timing would be
        // silently dropped at fire time. Reject the combination.
        if request.start_at.is_some() || delay.is_some() {
            // Failed-start audit (parity with the normal delayed-start validation).
            if let Ok(pool) = api_state.storage_pool()
                && let Ok(mut c) = acquire_conn(pool.default_pool()).await
            {
                let ar = NewAuditRecord {
                    actor: &actor,
                    operation: OP_WORKFLOW_START,
                    target_type: TARGET_WORKFLOW,
                    target_id: Some(workflow_name.as_str()),
                    route_or_command: route,
                    request_id: request_id.as_deref(),
                    idempotency_key: None,
                    status: STATUS_FAILED,
                    error_summary: Some("debounce cannot be combined with start_at or delay"),
                    shard_id: None,
                    source: &source,
                };
                let _ = audit::insert_audit(&mut c, &ar).await;
            }
            return AutumnError::bad_request_msg(
                "debounce cannot be combined with start_at or delay",
            )
            .into_response();
        }

        // No pre-admission idempotency bypass for debounced starts. A debounced start
        // always goes through admission and returns 202. Reuse-policy idempotency is
        // resolved correctly at *fire time* on the debounce-key shard. The scanner
        // calls start_or_load with the stored workflow_id and applies the policy.
        // AllowDuplicate returns the existing run. An AlreadyExists conflict under
        // RejectDuplicate deletes the pending row. A pre-admission probe was both
        // shard-wrong and state-incomplete, so it is omitted (issue #499). It was
        // shard-wrong because debounced runs live on the debounce-key shard, not the
        // workflow-id shard.
        {
            // Reject an oversized input at admission. This mirrors the cap that the
            // core start path enforces. The input then fails fast with 400 here,
            // instead of being persisted and failing on every scanner tick at fire time.
            if effective_wf_cap > 0 {
                let observed = serde_json::to_string(&input).map_or(0u64, |s| s.len() as u64);
                if observed > effective_wf_cap {
                    // Failed-start audit (parity with the normal start path).
                    if let Ok(pool) = api_state.storage_pool()
                        && let Ok(mut c) = acquire_conn(pool.default_pool()).await
                    {
                        let ar = NewAuditRecord {
                            actor: &actor,
                            operation: OP_WORKFLOW_START,
                            target_type: TARGET_WORKFLOW,
                            target_id: Some(workflow_name.as_str()),
                            route_or_command: route,
                            request_id: request_id.as_deref(),
                            idempotency_key: None,
                            status: STATUS_FAILED,
                            error_summary: Some("workflow input exceeds cap"),
                            shard_id: None,
                            source: &source,
                        };
                        let _ = audit::insert_audit(&mut c, &ar).await;
                    }
                    return AutumnError::bad_request_msg(format!(
                        "workflow input ({observed} bytes) exceeds cap ({effective_wf_cap} bytes)",
                    ))
                    .into_response();
                }
            }

            // Validate a supplied execution_timeout_secs at admission. It is stored
            // as a raw i64, and the fire path converts it with `try_seconds`. That
            // silently yields `None` for an out-of-range value. It drops both the
            // requested timeout and the workflow default, and the ceiling cannot
            // clamp `None`. Reject the bad value here instead (issue #499). Negative is
            // also rejected; a non-positive deadline is never a meaningful timeout.
            if let Some(secs) = request.execution_timeout_secs
                && (secs < 0 || try_seconds(secs).is_none())
            {
                if let Ok(pool) = api_state.storage_pool()
                    && let Ok(mut c) = acquire_conn(pool.default_pool()).await
                {
                    let ar = NewAuditRecord {
                        actor: &actor,
                        operation: OP_WORKFLOW_START,
                        target_type: TARGET_WORKFLOW,
                        target_id: Some(workflow_name.as_str()),
                        route_or_command: route,
                        request_id: request_id.as_deref(),
                        idempotency_key: None,
                        status: STATUS_FAILED,
                        error_summary: Some("invalid execution_timeout_secs"),
                        shard_id: None,
                        source: &source,
                    };
                    let _ = audit::insert_audit(&mut c, &ar).await;
                }
                return AutumnError::bad_request_msg(format!(
                    "execution_timeout_secs ({secs}) is out of range or negative",
                ))
                .into_response();
            }

            // Resolve the same effective operator metadata / timeout defaults that the
            // normal start path resolves below, so a debounced run is not a
            // second-class start. The fire path (in core) has no registry access, so
            // admission must capture these.
            let (
                info_owner,
                info_runbook,
                info_severity,
                info_sla,
                info_execution_timeout,
                info_retry_policy_debounce,
            ) = runtime.registry.workflows.get(&workflow_name).map_or(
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
            // Issue #2387: an operator override wins over the declared value.
            let (info_execution_timeout, info_sla) = runtime.registry.apply_run_defaults(
                &workflow_name,
                info_execution_timeout,
                info_sla,
            );
            let debounce_workflow_retry_policy =
                info_retry_policy_debounce.and_then(|p| serde_json::to_value(&p).ok());

            // Effective SLA: request override → WorkflowInfo default, clamped to the
            // declared hard execution_timeout (mirrors the normal path).
            let effective_sla_secs = request
                .sla_secs
                .filter(|&secs| secs >= 0)
                .and_then(try_seconds)
                .or_else(|| info_sla.and_then(autumn_harvest::time::from_std_bounded))
                .map(|sla| {
                    info_execution_timeout
                        .and_then(autumn_harvest::time::from_std_bounded)
                        .map_or(sla, |hard| sla.min(hard))
                })
                .map(|d| d.as_secs());

            // Effective execution timeout: request override → WorkflowInfo default.
            let effective_execution_timeout_secs = request.execution_timeout_secs.or_else(|| {
                info_execution_timeout
                    .and_then(autumn_harvest::time::from_std_bounded)
                    .map(|d| d.as_secs())
            });

            // Effective server-side ceiling captured so the fire path cannot bypass it.
            let effective_ceiling_secs = api_state
                .max_workflow_execution_timeout()
                .and_then(autumn_harvest::time::from_std_bounded)
                .map(|d| d.as_secs());
            // Chain-scoped lifetime cap (issue #617): resolve the workflow-type
            // default + fleet-wide ceiling-as-default so a debounced start does not
            // silently drop a declared chain cap. The operator override wins
            // (issue #2406).
            let effective_chain_execution_timeout_secs = runtime
                .registry
                .chain_execution_timeout(&workflow_name)
                .and_then(autumn_harvest::time::from_std_bounded)
                .map(|d| d.as_secs());
            let effective_chain_ceiling_secs = api_state
                .max_workflow_chain_timeout()
                .and_then(autumn_harvest::time::from_std_bounded)
                .map(|d| d.as_secs());

            // Route to the shard that owns this debounce key (shard-local, consistent with #247).
            // The eventual execution is created on this shard. So this shard, not the
            // workflow_id-derived shard checked earlier, is the authoritative shard
            // for a debounced run's home and identity.
            let debounce_shard = runtime
                .router
                .pick_for_new_workflow(&workflow_name, &resolved_key);

            // Admission-gate check against the debounce key's shard, BEFORE acquiring
            // the shard connection. A debounced admission is always rejected when its
            // scope is gated. So compute and return the gate rejection up front, as
            // the normal start path does its gate check before the DB. Acquiring the
            // connection first would surface a raw pool error during an incident
            // instead of the gate rejection + metric/audit (issue #499). The in-memory
            // gate check is the same one the normal path uses before touching the DB.
            if let Some((gate_id, reason, scope_kind)) = {
                let wf_owner = runtime
                    .registry
                    .workflows
                    .get(&workflow_name)
                    .and_then(|i| i.owner);
                api_state.gate_cache().check(
                    &workflow_name,
                    &queue_name,
                    debounce_shard.as_i32(),
                    wf_owner,
                )
            } {
                let reason_label = match reason.char_indices().nth(64) {
                    Some((idx, _)) => &reason[..idx],
                    None => &reason,
                };
                runtime
                    .registry
                    .telemetry()
                    .metrics
                    .record_admission_blocked(scope_kind, reason_label);
                // Best-effort failed-start audit (parity with the normal gate path).
                // Acquired only for the audit; a pool failure here must not mask the
                // gate rejection, so the result is ignored.
                if let Ok(mut audit_conn) = db_conn_for_shard(&api_state, debounce_shard).await {
                    let ar = NewAuditRecord {
                        actor: &actor,
                        operation: OP_WORKFLOW_START,
                        target_type: TARGET_WORKFLOW,
                        target_id: Some(workflow_name.as_str()),
                        route_or_command: route,
                        request_id: request_id.as_deref(),
                        idempotency_key: None,
                        status: STATUS_FAILED,
                        error_summary: Some("admission blocked by gate"),
                        shard_id: Some(debounce_shard.as_i32()),
                        source: &source,
                    };
                    let _ = audit::insert_audit(&mut audit_conn, &ar).await;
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

            // Not gated — acquire the debounce-shard connection for the upsert.
            let mut debounce_conn = match db_conn_for_shard(&api_state, debounce_shard).await {
                Ok(c) => c,
                Err(e) => return e.into_response(),
            };

            let effective_max_wait = debounce_policy
                .max_wait
                .unwrap_or_else(|| api_state.default_debounce_max_wait());

            let admit_params = autumn_harvest::debounce::AdmitDebounceParams {
                workflow_name: &workflow_name,
                debounce_key: &resolved_key,
                workflow_id: &workflow_id,
                queue_name: &queue_name,
                last_input: input.clone(),
                window: debounce_policy.window,
                max_wait: effective_max_wait,
                shard_id: debounce_shard.as_i32(),
                start_options: autumn_harvest::debounce::DebounceStartOptions {
                    reuse_policy: request.reuse_policy.clone(),
                    execution_timeout_secs: effective_execution_timeout_secs,
                    memo: request.memo.clone(),
                    search_attrs: request.search_attrs.clone(),
                    sla_secs: effective_sla_secs,
                    context_headers: request.context_headers.clone(),
                    priority: request.priority.map(Priority::as_i32),
                    concurrency_key: concurrency_key.clone(),
                    concurrency_limit,
                    concurrency_on_conflict: Some(concurrency_on_conflict),
                    owner: info_owner.map(str::to_string),
                    runbook_url: info_runbook.map(str::to_string),
                    severity: info_severity.map(str::to_string),
                    max_execution_timeout_ceiling_secs: effective_ceiling_secs,
                    chain_execution_timeout_secs: effective_chain_execution_timeout_secs,
                    max_workflow_chain_timeout_ceiling_secs: effective_chain_ceiling_secs,
                    max_workflow_input_bytes: Some(effective_wf_cap),
                    trace_context: debounce_trace_ctx,
                    workflow_retry_policy: debounce_workflow_retry_policy,
                    max_workflow_attempts_ceiling: api_state.max_workflow_attempts(),
                    completion_callbacks: completion_callbacks.clone(),
                    schedule_id: None,
                    scheduled_for: None,
                    origin: None,
                    // Capture the effective start provenance so the eventual
                    // debounced fire records it (issue #740).
                    start_source: Some(effective_start_source.as_str().to_string()),
                    start_source_ref: effective_start_source_ref.clone(),
                    started_by: None,
                },
            };

            // Gate already enforced before the connection was acquired (above), so
            // pass gate_active = false here: the upsert always proceeds. `Ok(None)`
            // (the gate-rollback signal) is therefore unreachable on this path.
            match autumn_harvest::debounce::admit_debounced_start_with_codecs(
                &mut debounce_conn,
                admit_params,
                false,
                runtime.registry.payload_codecs(),
            )
            .await
            {
                Ok(None) => {
                    // Defensive: gate_active was false, so admit cannot roll back for a
                    // gate. Treat an unexpected None as an internal error rather than
                    // silently dropping the request.
                    return AutumnError::internal_server_error_msg(
                        "debounce admission returned no record unexpectedly",
                    )
                    .into_response();
                }
                Ok(Some(outcome)) => {
                    runtime
                        .registry
                        .telemetry()
                        .metrics
                        .record_workflow_debounced(&workflow_name);
                    // Audit the accepted admission so debounced starts are not
                    // invisible in harvest_audit_log (parity with the normal path).
                    // Use the stored (first-request) workflow_id — the stable id the
                    // run will actually be created with.
                    let ar = NewAuditRecord {
                        actor: &actor,
                        operation: OP_WORKFLOW_START,
                        target_type: TARGET_WORKFLOW,
                        target_id: Some(outcome.workflow_id.as_str()),
                        route_or_command: route,
                        request_id: request_id.as_deref(),
                        idempotency_key: None,
                        status: STATUS_SUCCEEDED,
                        error_summary: None,
                        shard_id: Some(debounce_shard.as_i32()),
                        source: &source,
                    };
                    // Parity with the normal start path: a successful admission must
                    // have a succeeded audit record. So a failed audit write makes the
                    // admission non-successful (503) rather than silently returning 202.
                    if let Err(audit_err) = audit::insert_audit(&mut debounce_conn, &ar).await {
                        tracing::error!(
                            error = %audit_err,
                            "audit insert failed for debounced workflow.start"
                        );
                        return AutumnError::service_unavailable_msg(format!(
                            "audit insert failed: {audit_err}"
                        ))
                        .into_response();
                    }
                    return (
                        axum::http::StatusCode::ACCEPTED,
                        Json(serde_json::json!({
                            "debounced": true,
                            "workflow_name": workflow_name,
                            "workflow_id": outcome.workflow_id,
                            "debounce_key": outcome.debounce_key,
                            "fire_at": outcome.fire_at,
                            "pending_count": outcome.pending_count,
                        })),
                    )
                        .into_response();
                }
                Err(e) => return map_error(e).into_response(),
            }
        } // end debounce admission block
    }

    // Event Batch admission gate (issue #518): fold trigger payloads into a single run.
    if has_batch_policy && let Some(ref resolved_key) = resolved_batch_key {
        // Debounce/batch cannot be combined with start_at or delay.
        if request.start_at.is_some() || delay.is_some() {
            if let Ok(pool) = api_state.storage_pool()
                && let Ok(mut c) = acquire_conn(pool.default_pool()).await
            {
                let ar = NewAuditRecord {
                    actor: &actor,
                    operation: OP_WORKFLOW_START,
                    target_type: TARGET_WORKFLOW,
                    target_id: Some(workflow_name.as_str()),
                    route_or_command: route,
                    request_id: request_id.as_deref(),
                    idempotency_key: None,
                    status: STATUS_FAILED,
                    error_summary: Some("batching cannot be combined with start_at or delay"),
                    shard_id: None,
                    source: &source,
                };
                let _ = audit::insert_audit(&mut c, &ar).await;
            }
            return (
                axum::http::StatusCode::BAD_REQUEST,
                Json(serde_json::json!({ "error": "batching cannot be combined with start_at or delay" }))
            ).into_response();
        }

        if effective_wf_cap > 0 {
            let observed = serde_json::to_string(&input).map_or(0u64, |s| s.len() as u64);
            if observed > effective_wf_cap {
                if let Ok(pool) = api_state.storage_pool()
                    && let Ok(mut c) = acquire_conn(pool.default_pool()).await
                {
                    let ar = NewAuditRecord {
                        actor: &actor,
                        operation: OP_WORKFLOW_START,
                        target_type: TARGET_WORKFLOW,
                        target_id: Some(workflow_name.as_str()),
                        route_or_command: route,
                        request_id: request_id.as_deref(),
                        idempotency_key: None,
                        status: STATUS_FAILED,
                        error_summary: Some("workflow input exceeds cap"),
                        shard_id: None,
                        source: &source,
                    };
                    let _ = audit::insert_audit(&mut c, &ar).await;
                }
                return (
                    axum::http::StatusCode::BAD_REQUEST,
                    Json(serde_json::json!({
                        "error": format!("workflow input ({observed} bytes) exceeds cap ({effective_wf_cap} bytes)")
                    }))
                ).into_response();
            }
        }

        if let Some(secs) = request.execution_timeout_secs
            && (secs < 0 || try_seconds(secs).is_none())
        {
            if let Ok(pool) = api_state.storage_pool()
                && let Ok(mut c) = acquire_conn(pool.default_pool()).await
            {
                let ar = NewAuditRecord {
                    actor: &actor,
                    operation: OP_WORKFLOW_START,
                    target_type: TARGET_WORKFLOW,
                    target_id: Some(workflow_name.as_str()),
                    route_or_command: route,
                    request_id: request_id.as_deref(),
                    idempotency_key: None,
                    status: STATUS_FAILED,
                    error_summary: Some("invalid execution_timeout_secs"),
                    shard_id: None,
                    source: &source,
                };
                let _ = audit::insert_audit(&mut c, &ar).await;
            }
            return (
                axum::http::StatusCode::BAD_REQUEST,
                Json(serde_json::json!({
                    "error": format!("execution_timeout_secs ({secs}) is out of range or negative")
                })),
            )
                .into_response();
        }

        let (
            info_owner,
            info_runbook,
            info_severity,
            info_sla,
            info_execution_timeout,
            info_retry_policy_batch,
        ) = runtime.registry.workflows.get(&workflow_name).map_or(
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
        // Issue #2387: an operator override wins over the declared value.
        let (info_execution_timeout, info_sla) =
            runtime
                .registry
                .apply_run_defaults(&workflow_name, info_execution_timeout, info_sla);
        let batch_workflow_retry_policy =
            info_retry_policy_batch.and_then(|p| serde_json::to_value(&p).ok());

        let effective_sla_secs = request
            .sla_secs
            .filter(|&secs| secs >= 0)
            .and_then(try_seconds)
            .or_else(|| info_sla.and_then(autumn_harvest::time::from_std_bounded))
            .map(|sla| {
                info_execution_timeout
                    .and_then(autumn_harvest::time::from_std_bounded)
                    .map_or(sla, |hard| sla.min(hard))
            })
            .map(|d| d.as_secs());

        let effective_execution_timeout_secs = request.execution_timeout_secs.or_else(|| {
            info_execution_timeout
                .and_then(autumn_harvest::time::from_std_bounded)
                .map(|d| d.as_secs())
        });

        let effective_ceiling_secs = api_state
            .max_workflow_execution_timeout()
            .and_then(autumn_harvest::time::from_std_bounded)
            .map(|d| d.as_secs());
        // Chain-scoped lifetime cap (issue #617): resolve the workflow-type
        // default + fleet-wide ceiling-as-default so a batched start does not
        // silently drop a declared chain cap. The operator override wins
        // (issue #2406).
        let effective_chain_execution_timeout_secs = runtime
            .registry
            .chain_execution_timeout(&workflow_name)
            .and_then(autumn_harvest::time::from_std_bounded)
            .map(|d| d.as_secs());
        let effective_chain_ceiling_secs = api_state
            .max_workflow_chain_timeout()
            .and_then(autumn_harvest::time::from_std_bounded)
            .map(|d| d.as_secs());

        let batch_shard = runtime
            .router
            .pick_for_new_workflow(&workflow_name, resolved_key);

        // issue #618 (F12): gate pre-check before acquiring the DB connection. It is
        // the same non-atomic check-then-admit shape the debounce path uses. A gate
        // could be raised in the bounded TOCTOU window between this in-memory check
        // and the batch upsert. That window does NOT produce an un-counted admission.
        // A start that slips it is durably deferred, and its later scanner fire counts
        // as an exempt bypass (harvest.admission.bypassed{producer="event_batch"}).
        // Documented in docs/operations/admission-gate-producers.md.
        if let Some((gate_id, reason, scope_kind)) = {
            let wf_owner = runtime
                .registry
                .workflows
                .get(&workflow_name)
                .and_then(|i| i.owner);
            api_state.gate_cache().check(
                &workflow_name,
                &queue_name,
                batch_shard.as_i32(),
                wf_owner,
            )
        } {
            let reason_label = match reason.char_indices().nth(64) {
                Some((idx, _)) => &reason[..idx],
                None => &reason,
            };
            runtime
                .registry
                .telemetry()
                .metrics
                .record_admission_blocked(scope_kind, reason_label);
            if let Ok(mut audit_conn) = db_conn_for_shard(&api_state, batch_shard).await {
                let ar = NewAuditRecord {
                    actor: &actor,
                    operation: OP_WORKFLOW_START,
                    target_type: TARGET_WORKFLOW,
                    target_id: Some(workflow_name.as_str()),
                    route_or_command: route,
                    request_id: request_id.as_deref(),
                    idempotency_key: None,
                    status: STATUS_FAILED,
                    error_summary: Some("admission blocked by gate"),
                    shard_id: Some(batch_shard.as_i32()),
                    source: &source,
                };
                let _ = audit::insert_audit(&mut audit_conn, &ar).await;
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

        let mut batch_conn = match db_conn_for_shard(&api_state, batch_shard).await {
            Ok(c) => c,
            Err(e) => return e.into_response(),
        };

        let admit_params = autumn_harvest::event_batch::AdmitBatchParams {
            workflow_name: workflow_name.clone(),
            batch_key: resolved_key.clone(),
            workflow_id: workflow_id.clone(),
            queue_name: queue_name.clone(),
            payload: input.clone(),
            max_wait: batch_max_wait,
            max_size: batch_max_size,
            shard_id: batch_shard.as_i32(),
            start_options: autumn_harvest::debounce::DebounceStartOptions {
                reuse_policy: request.reuse_policy.clone(),
                execution_timeout_secs: effective_execution_timeout_secs,
                memo: request.memo.clone(),
                search_attrs: request.search_attrs.clone(),
                sla_secs: effective_sla_secs,
                context_headers: request.context_headers.clone(),
                priority: request.priority.map(Priority::as_i32),
                concurrency_key: concurrency_key.clone(),
                concurrency_limit,
                concurrency_on_conflict: Some(concurrency_on_conflict),
                owner: info_owner.map(str::to_string),
                runbook_url: info_runbook.map(str::to_string),
                severity: info_severity.map(str::to_string),
                max_execution_timeout_ceiling_secs: effective_ceiling_secs,
                chain_execution_timeout_secs: effective_chain_execution_timeout_secs,
                max_workflow_chain_timeout_ceiling_secs: effective_chain_ceiling_secs,
                max_workflow_input_bytes: Some(effective_wf_cap),
                trace_context: debounce_trace_ctx,
                workflow_retry_policy: batch_workflow_retry_policy,
                max_workflow_attempts_ceiling: api_state.max_workflow_attempts(),
                completion_callbacks: completion_callbacks.clone(),
                schedule_id: None,
                scheduled_for: None,
                origin: None,
                // Capture the effective start provenance so the eventual
                // batched fire records it (issue #740).
                start_source: Some(effective_start_source.as_str().to_string()),
                start_source_ref: effective_start_source_ref.clone(),
                started_by: None,
            },
        };

        match autumn_harvest::event_batch::admit_batched_start_with_codecs(
            &mut batch_conn,
            admit_params,
            Some(runtime.registry.telemetry().metrics.as_ref()),
            runtime.registry.payload_codecs(),
        )
        .await
        {
            Ok(Some((outcome, deferred_starts))) => {
                let status = STATUS_SUCCEEDED;

                let audit_target_id = outcome
                    .flushed_execution_id
                    .as_deref()
                    .unwrap_or(outcome.workflow_id.as_str());

                let ar = NewAuditRecord {
                    actor: &actor,
                    operation: OP_WORKFLOW_START,
                    target_type: TARGET_WORKFLOW,
                    target_id: Some(audit_target_id),
                    route_or_command: route,
                    request_id: request_id.as_deref(),
                    idempotency_key: None,
                    status,
                    error_summary: None,
                    shard_id: Some(batch_shard.as_i32()),
                    source: &source,
                };
                if let Err(audit_err) = audit::insert_audit(&mut batch_conn, &ar).await {
                    tracing::error!(
                        error = %audit_err,
                        "audit insert failed for batched workflow.start"
                    );
                    return AutumnError::service_unavailable_msg(format!(
                        "audit insert failed: {audit_err}"
                    ))
                    .into_response();
                }

                for start in deferred_starts {
                    start.spawn();
                }

                if outcome.is_flushed {
                    return (
                        axum::http::StatusCode::CREATED,
                        Json(serde_json::json!({
                            "batched": true,
                            "flushed": true,
                            "execution_id": outcome.flushed_execution_id,
                            "workflow_name": workflow_name,
                            "workflow_id": outcome.workflow_id,
                            "state": "RUNNING",
                        })),
                    )
                        .into_response();
                }

                return (
                    axum::http::StatusCode::ACCEPTED,
                    Json(serde_json::json!({
                        "batched": true,
                        "flushed": false,
                        "workflow_name": workflow_name,
                        "workflow_id": outcome.workflow_id,
                        "batch_key": outcome.batch_key,
                        "fire_at": outcome.fire_at,
                        "pending_count": outcome.pending_count,
                        "max_size": outcome.max_size,
                    })),
                )
                    .into_response();
            }
            Ok(None) => {
                return AutumnError::internal_server_error_msg(
                    "batch admission returned no record unexpectedly",
                )
                .into_response();
            }
            Err(e) => return map_error(e).into_response(),
        }
    }

    // Key resolved to None, no policy, or live execution exists — fall through to the normal start path.

    // shard computed above (before gate check); reuse it here.
    let exec_id = ExecutionId::new_for_shard(shard);
    // An explicitly PINNED start must never fall back to the default shard's pool
    // (issue #697). That would write residency-bound data to the wrong database
    // while reporting the pinned shard. An unpinned start keeps the pre-#697
    // fallback behaviour byte-for-byte.
    let conn_result = if placement.is_auto() {
        db_conn_for_shard(&api_state, shard).await
    } else {
        db_conn_for_pinned_shard(&api_state, shard).await
    };
    let mut conn = match conn_result {
        Ok(c) => c,
        Err(e) => return e.into_response(),
    };

    // ADR-0001 §2.3: harvest.workflow.schedule — PRODUCER, parent = active HTTP span.
    // Emitted synchronously before the DB await so EnteredSpan (!Send) is dropped
    // before the async boundary.
    let trace_ctx = tracing::info_span!(
        "harvest.workflow.schedule",
        "otel.kind" = "producer",
        { ATTR_WORKFLOW_ID } = %workflow_name,
        { ATTR_EXECUTION_ID } = %exec_id,
        { ATTR_SHARD_ID } = i64::from(shard.as_i32()),
        { ATTR_QUEUE } = %queue_name,
    )
    .in_scope(|| runtime.registry.telemetry().capture_trace_context());

    let (owner, runbook_url, severity, info_sla, info_execution_timeout, info_retry_policy) =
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
    let workflow_retry_policy = info_retry_policy;
    // Chain-scoped lifetime cap (issue #617): resolve the workflow-type default,
    // at parity with `info_execution_timeout` above. The fleet-wide ceiling from
    // `api_state.max_workflow_chain_timeout()` doubles as a default, applied by
    // `effective_chain_timeout` in the core start path.
    let info_chain_timeout =
        info_chain_execution_timeout.and_then(autumn_harvest::time::from_std_bounded);
    let max_chain_timeout_ceiling = api_state.max_workflow_chain_timeout().map(|d| {
        autumn_harvest::time::from_std_bounded(d)
            .unwrap_or(autumn_harvest::time::CHRONO_MAX_DURATION)
    });

    // Resolve effective SLA: request override → WorkflowInfo default → None.
    // `try_seconds` avoids a panic on an out-of-range untrusted `i64`, and the
    // non-negative filter rejects negative inputs (which would breach immediately).
    // The resolved SLA is clamped against the workflow's declared
    // `execution_timeout` default. An API-started run then cannot get a softer
    // SLA deadline than its declared hard timeout. The core also clamps against
    // any request-supplied execution_timeout.
    let effective_sla = request
        .sla_secs
        .filter(|&secs| secs >= 0)
        .and_then(try_seconds)
        .or_else(|| info_sla.and_then(autumn_harvest::time::from_std_bounded))
        .map(|sla| {
            info_execution_timeout
                .and_then(autumn_harvest::time::from_std_bounded)
                .map_or(sla, |hard| sla.min(hard))
        });

    // Start-throttle admission (issue #607): pace admissions, defer the excess.
    // It runs after the admission gate (checked above), so halt (gate) always beats
    // pace (throttle). It also runs after the effective SLA/timeout are resolved, so
    // a deferred start carries the same effective options as an immediate one. On
    // reserve, the token is refunded below if the start short-circuits under a reuse
    // policy. A start that consumed no admission consumes no token (AC-a).
    let mut throttle_reserved: Option<String> = None;
    if let Some((throttle_policy, resolved_throttle_key)) =
        workflow_resolving_throttle(&runtime.registry, &workflow_name, &input)
    {
        // A throttle defers until a token frees, so an explicit scheduled start
        // (start_at/delay) is contradictory — reject the combination.
        if request.start_at.is_some() || delay.is_some() {
            let ar = NewAuditRecord {
                actor: &actor,
                operation: OP_WORKFLOW_START,
                target_type: TARGET_WORKFLOW,
                target_id: Some(workflow_name.as_str()),
                route_or_command: route,
                request_id: request_id.as_deref(),
                idempotency_key: None,
                status: STATUS_FAILED,
                error_summary: Some("throttle cannot be combined with start_at or delay"),
                shard_id: Some(shard.as_i32()),
                source: &source,
            };
            let _ = audit::insert_audit(&mut conn, &ar).await;
            return AutumnError::bad_request_msg(
                "throttle cannot be combined with start_at or delay",
            )
            .into_response();
        }
        // Fail fast on an oversized input rather than persisting a pending row
        // that would fail at fire time on every scanner tick. Skip the check when
        // `reserve_or_defer` would resolve this call via `Bypassed` (an active
        // execution already satisfies the reuse policy). Also skip it for an
        // idempotent attach to an already-pending row. Neither inserts a fresh row,
        // so a retry carrying a stale/oversized body must not be rejected (issue #607).
        let skip_cap_check = match autumn_harvest::throttle::skip_size_check(
            &mut conn,
            &workflow_name,
            &workflow_id,
            request.reuse_policy.as_deref(),
        )
        .await
        {
            Ok(skip) => skip,
            Err(e) => return map_error(e).into_response(),
        };
        if !skip_cap_check && effective_wf_cap > 0 {
            let observed = serde_json::to_string(&input).map_or(0u64, |s| s.len() as u64);
            if observed > effective_wf_cap {
                let ar = NewAuditRecord {
                    actor: &actor,
                    operation: OP_WORKFLOW_START,
                    target_type: TARGET_WORKFLOW,
                    target_id: Some(workflow_name.as_str()),
                    route_or_command: route,
                    request_id: request_id.as_deref(),
                    idempotency_key: None,
                    status: STATUS_FAILED,
                    error_summary: Some("workflow input exceeds cap"),
                    shard_id: Some(shard.as_i32()),
                    source: &source,
                };
                let _ = audit::insert_audit(&mut conn, &ar).await;
                return AutumnError::bad_request_msg(format!(
                    "workflow input ({observed} bytes) exceeds cap ({effective_wf_cap} bytes)",
                ))
                .into_response();
            }
        }

        // Admission gate (issue #377 / issue #618, PR #1014): halt beats pace.
        // A throttle DEFER returns `202` from this branch *before* the core start
        // primitive's authoritative gated create path ever runs. That path
        // (`GateMode::Check`) is reached only on the fall-through plain/keyed start
        // below. Without this check, a fresh throttled start would silently slip an
        // armed gate. Mirror the batch route: check the gate here, before
        // `reserve_or_defer`, and reject a genuinely-fresh admission with `503`.
        //
        // An idempotent retry is NOT a fresh admission. Such a retry has an explicit
        // caller-supplied `workflow_id`. Its resolved reuse policy ATTACHES to an
        // existing prior (or errors `AlreadyExists`) rather than creating a fresh
        // execution. Or it is already durably deferred (a pending throttle row).
        // `reserve_or_defer` resolves it to the existing run / same pending row
        // without inserting anything new. So the gate must not block it. That
        // preserves #808 keyed-replay and the pending-throttle-row bypass.
        //
        // The bypass is reuse-policy-AWARE (issue #607). A policy that genuinely
        // CREATES a fresh execution on retry is a real admission and must face the
        // gate. Such policies are `AllowDuplicateFailedOnly` over a FAILED/CANCELLED
        // prior, and `TerminateIfRunning`. Otherwise the token-empty `Deferred` path
        // would let a fresh replacement start slip an armed gate. The decision keys
        // on the SAME `start_will_create_new_execution` predicate that the
        // authoritative core locked gate uses (see `execution.rs`). This workflow
        // already resolves a throttle policy (the enclosing `if let`). So the batch
        // route's extra `workflow_resolving_throttle(...).is_some()` guard is
        // redundant here.
        // Load shedding (issue #1794) follows the same rule. A deferred start
        // never reaches the primitive's shed check, and its later fire is exempt.
        let gate_hit = {
            let wf_owner = runtime
                .registry
                .workflows
                .get(&workflow_name)
                .and_then(|i| i.owner);
            api_state
                .gate_cache()
                .check(&workflow_name, &queue_name, shard.as_i32(), wf_owner)
        };
        let shed_hit = api_state
            .gate_cache()
            .load_shedder()
            .check(&queue_name, std::time::Instant::now());
        if gate_hit.is_some() || shed_hit.is_some() {
            // Idempotent-retry bypass (mirrors the batch route's bypasses). Only
            // meaningful for an explicit `workflow_id`: an auto-generated id varies
            // per retry and can never resolve to a prior run/row. The checks reuse
            // the already-held shard connection `conn` (the batch route acquires a
            // fresh one only because it holds no per-item shard connection yet).
            let is_idempotent_retry = explicit_workflow_id && {
                // Load the prior run's STATE using the SAME non-sealed filter the
                // authoritative locked gate applies (`try_load_active_execution_for_update`
                // in `execution.rs`). The partial unique index guarantees at most
                // one non-sealed row per `(workflow_name, workflow_id)`, so
                // `.first()` is deterministic (there is no active-vs-terminal
                // ambiguity to resolve).
                let prior_state = harvest_workflow_executions::table
                    .filter(harvest_workflow_executions::workflow_name.eq(&workflow_name))
                    .filter(harvest_workflow_executions::workflow_id.eq(&workflow_id))
                    .filter(
                        harvest_workflow_executions::state
                            .ne_all(["CONTINUED_AS_NEW", "TERMINATED"]),
                    )
                    .filter(harvest_workflow_executions::migrated_run_terminal_at.is_null())
                    .select(harvest_workflow_executions::state)
                    .first::<String>(&mut conn)
                    .await
                    .optional()
                    .unwrap_or(None);
                // Bypass the gate only when the resolved reuse policy would NOT
                // create a fresh execution (attach, or `AlreadyExists`). That is the
                // exact question the core gate keys on. A `None` prior, or a
                // create-on-retry policy (`AllowDuplicateFailedOnly` + FAILED/CANCELLED
                // prior, `TerminateIfRunning`), returns `true` here. Then
                // `attaches_to_existing` is `false` and the gate blocks. Pass the
                // request's `conflict_policy` so the create-vs-attach decision matches
                // the authoritative core gate exactly (issue #685). On the throttle
                // path it is always `Unspecified` in practice, because the
                // mutual-exclusion guard above rejects a non-default `conflict_policy`
                // with a throttle. Threading it keeps this predicate byte-identical to
                // the core one.
                let attaches_to_existing =
                    !autumn_harvest::execution::start_will_create_new_execution(
                        prior_state.as_deref(),
                        reuse_policy,
                        conflict_policy,
                    );
                attaches_to_existing
                    || autumn_harvest::throttle::has_pending_throttle_for_workflow_id(
                        &mut conn,
                        &workflow_name,
                        &workflow_id,
                    )
                    .await
                    .unwrap_or(false)
            };
            if !is_idempotent_retry && let Some((gate_id, gate_reason, scope_kind)) = gate_hit {
                let reason_label = match gate_reason.char_indices().nth(64) {
                    Some((idx, _)) => &gate_reason[..idx],
                    None => &gate_reason,
                };
                runtime
                    .registry
                    .telemetry()
                    .metrics
                    .record_admission_blocked(scope_kind, reason_label);
                // Best-effort failed-start audit (parity with the debounce/batch
                // gate paths); a failure here must not mask the gate rejection.
                let ar = NewAuditRecord {
                    actor: &actor,
                    operation: OP_WORKFLOW_START,
                    target_type: TARGET_WORKFLOW,
                    target_id: Some(workflow_name.as_str()),
                    route_or_command: route,
                    request_id: request_id.as_deref(),
                    idempotency_key: None,
                    status: STATUS_FAILED,
                    error_summary: Some("admission blocked by gate"),
                    shard_id: Some(shard.as_i32()),
                    source: &source,
                };
                let _ = audit::insert_audit(&mut conn, &ar).await;
                return (
                    StatusCode::SERVICE_UNAVAILABLE,
                    Json(serde_json::json!({
                        "error": "admission blocked",
                        "gate_id": gate_id,
                        "reason": gate_reason,
                    })),
                )
                    .into_response();
            }
            // The lookups above can outlast a sample, so re-check the shedder
            // here rather than trust the decision taken before them.
            if !is_idempotent_retry
                && let Some(decision) = api_state
                    .gate_cache()
                    .load_shedder()
                    .check(&queue_name, std::time::Instant::now())
            {
                runtime
                    .registry
                    .telemetry()
                    .metrics
                    .record_load_shed_rejected(&decision.queue);
                let ar = NewAuditRecord {
                    actor: &actor,
                    operation: OP_WORKFLOW_START,
                    target_type: TARGET_WORKFLOW,
                    target_id: Some(workflow_name.as_str()),
                    route_or_command: route,
                    request_id: request_id.as_deref(),
                    idempotency_key: None,
                    status: STATUS_FAILED,
                    error_summary: Some("load shed"),
                    shard_id: Some(shard.as_i32()),
                    source: &source,
                };
                let _ = audit::insert_audit(&mut conn, &ar).await;
                return load_shed_response(
                    &decision.queue,
                    decision.oldest_pending_age_secs,
                    decision.retry_after_secs,
                );
            }
            // Idempotent retry: fall through to `reserve_or_defer`, which resolves
            // it to the existing execution / same pending row (no fresh admission).
        }

        let start_options = autumn_harvest::debounce::DebounceStartOptions {
            reuse_policy: request.reuse_policy.clone(),
            execution_timeout_secs: request.execution_timeout_secs.or_else(|| {
                info_execution_timeout
                    .and_then(autumn_harvest::time::from_std_bounded)
                    .map(|d| d.as_secs())
            }),
            memo: request.memo.clone(),
            search_attrs: request.search_attrs.clone(),
            sla_secs: effective_sla.map(|d| d.as_secs()),
            context_headers: request.context_headers.clone(),
            priority: request.priority.map(Priority::as_i32),
            concurrency_key: concurrency_key.clone(),
            concurrency_limit,
            concurrency_on_conflict: Some(concurrency_on_conflict),
            owner: owner.map(str::to_string),
            runbook_url: runbook_url.map(str::to_string),
            severity: severity.map(str::to_string),
            max_execution_timeout_ceiling_secs: api_state
                .max_workflow_execution_timeout()
                .and_then(autumn_harvest::time::from_std_bounded)
                .map(|d| d.as_secs()),
            // Chain-scoped lifetime cap (issue #617): workflow-type default +
            // fleet-wide ceiling captured so the deferred fire keeps the cap.
            chain_execution_timeout_secs: info_chain_timeout.map(|d| d.as_secs()),
            max_workflow_chain_timeout_ceiling_secs: max_chain_timeout_ceiling.map(|d| d.as_secs()),
            max_workflow_input_bytes: Some(effective_wf_cap),
            trace_context: trace_ctx.clone(),
            workflow_retry_policy: workflow_retry_policy
                .as_ref()
                .and_then(|p| serde_json::to_value(p).ok()),
            max_workflow_attempts_ceiling: api_state.max_workflow_attempts(),
            completion_callbacks: completion_callbacks.clone(),
            schedule_id: None,
            scheduled_for: None,
            origin: None,
            // Capture the effective start provenance so the eventual throttled
            // fire records it (issue #740).
            start_source: Some(effective_start_source.as_str().to_string()),
            start_source_ref: effective_start_source_ref.clone(),
            started_by: None,
        };

        match autumn_harvest::throttle::reserve_or_defer_or_shed_with_codecs(
            &mut conn,
            autumn_harvest::throttle::AdmitThrottleParams {
                workflow_name: &workflow_name,
                throttle_key: &resolved_throttle_key,
                workflow_id: &workflow_id,
                queue_name: &queue_name,
                input: input.clone(),
                start_options,
                refill_per_sec: throttle_policy.refill_per_sec,
                burst: throttle_policy.burst,
                schedule_to_start: throttle_policy.schedule_to_start,
                shard_id: shard.as_i32(),
            },
            runtime.registry.payload_codecs(),
        )
        .await
        {
            Ok(autumn_harvest::throttle::ThrottleAdmission::Deferred(outcome)) => {
                runtime
                    .registry
                    .telemetry()
                    .metrics
                    .record_start_throttled(&workflow_name);
                let ar = NewAuditRecord {
                    actor: &actor,
                    operation: OP_WORKFLOW_START,
                    target_type: TARGET_WORKFLOW,
                    target_id: Some(outcome.workflow_id.as_str()),
                    route_or_command: route,
                    request_id: request_id.as_deref(),
                    idempotency_key: None,
                    status: STATUS_SUCCEEDED,
                    error_summary: None,
                    shard_id: Some(shard.as_i32()),
                    source: &source,
                };
                if let Err(audit_err) = audit::insert_audit(&mut conn, &ar).await {
                    tracing::error!(error = %audit_err, "audit insert failed for throttled workflow.start");
                    return AutumnError::service_unavailable_msg(format!(
                        "audit insert failed: {audit_err}"
                    ))
                    .into_response();
                }
                let mut body = serde_json::json!({
                    "throttled": true,
                    "workflow_name": workflow_name,
                    "workflow_id": outcome.workflow_id,
                    "throttle_key": outcome.throttle_key,
                    "deferred_at": outcome.deferred_at,
                });
                // issue #697 (AC5): a throttled start HONOURS an explicit pin. The
                // resolved shard is threaded into `reserve_or_defer`, and the scanner
                // fires there. So the accepted placement must be echoed here too.
                // Without it a caller has no way to audit a deferred pinned start,
                // because there is no `execution_id` to decode yet. That contradicts
                // the contract that every start response reports the resolved shard
                // whenever placement was requested. It is omitted for an unpinned
                // start, which keeps its body byte-identical to a pre-#697 build.
                if let Some(pinned) = pinned_shard_id
                    && let Some(obj) = body.as_object_mut()
                {
                    obj.insert("shard_id".to_string(), serde_json::json!(pinned));
                }
                return (axum::http::StatusCode::ACCEPTED, Json(body)).into_response();
            }
            Ok(autumn_harvest::throttle::ThrottleAdmission::Reserved { bucket_key }) => {
                throttle_reserved = Some(bucket_key);
                // Fall through to the normal start on the same connection.
            }
            Ok(autumn_harvest::throttle::ThrottleAdmission::Bypassed) => {
                // Active execution already resolves this reuse policy as a
                // no-op/immediate reject; no token reserved, fall through to
                // the normal start below.
            }
            // The deferral point shed the start (issue #1794): answer 429 with
            // `Retry-After`, like every other shed start.
            Err(e @ HarvestError::LoadShed { .. }) => {
                if let HarvestError::LoadShed { queue, .. } = &e {
                    runtime
                        .registry
                        .telemetry()
                        .metrics
                        .record_load_shed_rejected(queue);
                }
                let ar = NewAuditRecord {
                    actor: &actor,
                    operation: OP_WORKFLOW_START,
                    target_type: TARGET_WORKFLOW,
                    target_id: Some(workflow_name.as_str()),
                    route_or_command: route,
                    request_id: request_id.as_deref(),
                    idempotency_key: None,
                    status: STATUS_FAILED,
                    error_summary: Some("load shed"),
                    shard_id: Some(shard.as_i32()),
                    source: &source,
                };
                let _ = audit::insert_audit(&mut conn, &ar).await;
                return start_error_response(e);
            }
            Err(e) => return map_error(e).into_response(),
        }
    }

    // issue #808: request-scoped idempotency. The reserve + start run in a single
    // transaction, and the reserve short-circuits the reuse-policy matrix entirely.
    // A same-key retry converges on the same execution as a `200` no-op. This is
    // mutually exclusive with throttle/debounce/batch (rejected above). So
    // `throttle_reserved` is always `None` here, and no token refund is needed.
    if let Some(ref key) = idempotency_key {
        // Validate execution_timeout_secs BEFORE building params (issue #808). The
        // range guard inside the debounce/batch blocks is skipped for keyed starts,
        // because they are mutually exclusive. The guard keeps the value inside the
        // range of `try_seconds`. Mirror the existing 400 guard, so an untrusted value
        // is a clean bad request, never a 500.
        if let Some(secs) = request.execution_timeout_secs
            && (secs < 0 || try_seconds(secs).is_none())
        {
            let ar = NewAuditRecord {
                actor: &actor,
                operation: OP_WORKFLOW_START,
                target_type: TARGET_WORKFLOW,
                target_id: Some(workflow_name.as_str()),
                route_or_command: route,
                request_id: request_id.as_deref(),
                idempotency_key: Some(key.as_str()),
                status: STATUS_FAILED,
                error_summary: Some("invalid execution_timeout_secs"),
                shard_id: Some(shard.as_i32()),
                source: &source,
            };
            let _ = audit::insert_audit(&mut conn, &ar).await;
            return (
                axum::http::StatusCode::BAD_REQUEST,
                Json(serde_json::json!({
                    "error": format!("execution_timeout_secs ({secs}) is out of range or negative")
                })),
            )
                .into_response();
        }
        let window_secs = api_state.start_idempotency_window().as_secs_f64();
        let idem = autumn_harvest::start_or_load_workflow_execution_idempotent_with_codecs(
            &mut conn,
            StartWorkflowParams {
                execution_timeout: request
                    .execution_timeout_secs
                    .map(jiff::SignedDuration::from_secs)
                    .or_else(|| {
                        info_execution_timeout.and_then(autumn_harvest::time::from_std_bounded)
                    }),
                memo: request.memo.clone(),
                search_attrs: request.search_attrs.clone(),
                reuse_policy,
                conflict_policy,
                trace_context: trace_ctx,
                max_execution_timeout_ceiling: api_state.max_workflow_execution_timeout().map(
                    |d| {
                        autumn_harvest::time::from_std_bounded(d)
                            .unwrap_or(autumn_harvest::time::CHRONO_MAX_DURATION)
                    },
                ),
                // Chain-scoped lifetime cap (issue #617): workflow-type default +
                // fleet-wide ceiling-as-default, at parity with the per-run timeout.
                chain_execution_timeout: info_chain_timeout,
                max_workflow_chain_timeout_ceiling: max_chain_timeout_ceiling,
                concurrency_key,
                concurrency_limit,
                concurrency_on_conflict,
                priority: request.priority.unwrap_or_default(),
                fairness_key: request.fairness_key.clone(),
                max_workflow_input_bytes: effective_wf_cap,
                start_at: request.start_at,
                delay,
                max_workflow_start_delay: max_delay_bound,
                owner,
                runbook_url,
                severity,
                context_headers: request.context_headers.clone(),
                sla: effective_sla,
                workflow_retry_policy,
                max_workflow_attempts_ceiling: api_state.max_workflow_attempts(),
                completion_callbacks,
                start_source: effective_start_source,
                start_source_ref: effective_start_source_ref.as_deref(),
                tenant,
                ..StartWorkflowParams::new(
                    &workflow_name,
                    &workflow_id,
                    exec_id,
                    input,
                    &queue_name,
                )
            },
            key,
            window_secs,
            Some(runtime.registry.telemetry().metrics.as_ref()),
            // issue #618 (PR #1014): gate the keyed start under the primitive's
            // reservation transaction. A fresh keyed start blocked by a gate rolls
            // back the idempotency reservation (retryable); a committed-replay
            // short-circuited to `200` above never reaches here.
            Some(autumn_harvest::admission_gate::GateMode::Check),
            runtime.registry.payload_codecs(),
        )
        .await;

        return match idem {
            Ok(autumn_harvest::IdempotentStartOutcome::Started(start)) => {
                let exec_id_str = start.exec_id.to_string();
                let ar = NewAuditRecord {
                    actor: &actor,
                    operation: OP_WORKFLOW_START,
                    target_type: TARGET_WORKFLOW,
                    target_id: Some(exec_id_str.as_str()),
                    route_or_command: route,
                    request_id: request_id.as_deref(),
                    idempotency_key: Some(key.as_str()),
                    status: STATUS_SUCCEEDED,
                    error_summary: None,
                    shard_id: Some(shard.as_i32()),
                    source: &source,
                };
                if let Err(audit_err) = audit::insert_audit(&mut conn, &ar).await {
                    tracing::error!(error = %audit_err, "audit insert failed for workflow.start");
                    return AutumnError::service_unavailable_msg(format!(
                        "audit insert failed: {audit_err}"
                    ))
                    .into_response();
                }
                (
                    if start.created {
                        axum::http::StatusCode::CREATED
                    } else {
                        axum::http::StatusCode::OK
                    },
                    // Three honest states on this Started arm (issue #808):
                    //  - fresh key, fresh run: created=true  → started_fresh:true,  deduplicated:false
                    //  - fresh key, attached to an existing workflow_id run under
                    //    the reuse policy (e.g. AllowDuplicate): created=false
                    //                                          → started_fresh:false, deduplicated:false
                    //  - same key hit is handled by the Deduplicated arm below
                    //                                          → started_fresh:false, deduplicated:true
                    //
                    // `deduplicated` is false here because no *idempotency-key*
                    // dedup occurred (this request won the claim). `started_fresh`
                    // reflects whether a new WorkflowStarted event was written.
                    Json(StartWorkflowResponse {
                        execution_id: start.exec_id.to_string(),
                        workflow_name: start.workflow_name,
                        workflow_id: start.workflow_id,
                        state: start.state,
                        started_fresh: Some(start.created),
                        deduplicated: Some(false),
                        shard_id: pinned_shard_id,
                    }),
                )
                    .into_response()
            }
            Ok(autumn_harvest::IdempotentStartOutcome::Deduplicated {
                exec_id: dup_exec_id,
                workflow_id: dup_workflow_id,
                state: dup_state,
            }) => {
                // A dedup replay is a successful, idempotent start — audit it as
                // workflow.start succeeded pointing at the original execution.
                let exec_id_str = dup_exec_id.to_string();
                let ar = NewAuditRecord {
                    actor: &actor,
                    operation: OP_WORKFLOW_START,
                    target_type: TARGET_WORKFLOW,
                    target_id: Some(exec_id_str.as_str()),
                    route_or_command: route,
                    request_id: request_id.as_deref(),
                    idempotency_key: Some(key.as_str()),
                    status: STATUS_SUCCEEDED,
                    error_summary: None,
                    shard_id: Some(shard.as_i32()),
                    source: &source,
                };
                // Intentional asymmetry with the Started arm, which returns 503 on
                // audit-insert failure. A dedup replay is a no-op read, because the
                // original start was already audited when it created the run. So a
                // failed audit here is best-effort and never fails the reply.
                let _ = audit::insert_audit(&mut conn, &ar).await;
                (
                    axum::http::StatusCode::OK,
                    Json(StartWorkflowResponse {
                        execution_id: dup_exec_id.to_string(),
                        workflow_name: workflow_name.clone(),
                        workflow_id: dup_workflow_id,
                        state: dup_state,
                        started_fresh: Some(false),
                        deduplicated: Some(true),
                        shard_id: pinned_shard_id,
                    }),
                )
                    .into_response()
            }
            Err(HarvestError::AlreadyExists {
                existing_exec_id,
                existing_state,
            }) => {
                let exec_id_str = existing_exec_id.to_string();
                let ar = NewAuditRecord {
                    actor: &actor,
                    operation: OP_WORKFLOW_START,
                    target_type: TARGET_WORKFLOW,
                    target_id: Some(exec_id_str.as_str()),
                    route_or_command: route,
                    request_id: request_id.as_deref(),
                    idempotency_key: Some(key.as_str()),
                    status: STATUS_FAILED,
                    error_summary: Some("workflow already exists"),
                    shard_id: Some(shard.as_i32()),
                    source: &source,
                };
                // Best-effort audit on the failure paths. This is an intentional
                // asymmetry with the Started arm's 503-on-audit-failure. The reserve
                // rolled back, so there is no persisted start to keep consistent.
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
            Err(HarvestError::AdmissionBlocked { gate_id, reason }) => {
                // A fresh keyed start blocked by an active gate under the primitive's
                // reservation transaction (issue #618, PR #1014). The primitive
                // already recorded the block count + rolled back the reservation.
                let ar = NewAuditRecord {
                    actor: &actor,
                    operation: OP_WORKFLOW_START,
                    target_type: TARGET_WORKFLOW,
                    target_id: Some(workflow_name.as_str()),
                    route_or_command: route,
                    request_id: request_id.as_deref(),
                    idempotency_key: Some(key.as_str()),
                    status: STATUS_FAILED,
                    error_summary: Some("admission blocked by gate"),
                    shard_id: Some(shard.as_i32()),
                    source: &source,
                };
                let _ = audit::insert_audit(&mut conn, &ar).await;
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
            Err(e) => {
                let err_str = e.to_string();
                let ar = NewAuditRecord {
                    actor: &actor,
                    operation: OP_WORKFLOW_START,
                    target_type: TARGET_WORKFLOW,
                    target_id: None,
                    route_or_command: route,
                    request_id: request_id.as_deref(),
                    idempotency_key: Some(key.as_str()),
                    status: STATUS_FAILED,
                    error_summary: Some(err_str.as_str()),
                    shard_id: Some(shard.as_i32()),
                    source: &source,
                };
                let _ = audit::insert_audit(&mut conn, &ar).await;
                start_error_response(e)
            }
        };
    }

    let start_params = StartWorkflowParams {
        execution_timeout: request
            .execution_timeout_secs
            .map(jiff::SignedDuration::from_secs)
            .or_else(|| info_execution_timeout.and_then(autumn_harvest::time::from_std_bounded)),
        memo: request.memo.clone(),
        search_attrs: request.search_attrs.clone(),
        reuse_policy,
        conflict_policy,
        trace_context: trace_ctx,
        max_execution_timeout_ceiling: api_state.max_workflow_execution_timeout().map(|d| {
            autumn_harvest::time::from_std_bounded(d)
                .unwrap_or(autumn_harvest::time::CHRONO_MAX_DURATION)
        }),
        // Chain-scoped lifetime cap (issue #617): workflow-type default +
        // fleet-wide ceiling-as-default, at parity with the per-run timeout.
        chain_execution_timeout: info_chain_timeout,
        max_workflow_chain_timeout_ceiling: max_chain_timeout_ceiling,
        concurrency_key,
        concurrency_limit,
        concurrency_on_conflict,
        priority: request.priority.unwrap_or_default(),
        fairness_key: request.fairness_key.clone(),
        max_workflow_input_bytes: effective_wf_cap,
        start_at: request.start_at,
        delay,
        max_workflow_start_delay: max_delay_bound,
        owner,
        runbook_url,
        severity,
        context_headers: request.context_headers.clone(),
        sla: effective_sla,
        workflow_retry_policy,
        max_workflow_attempts_ceiling: api_state.max_workflow_attempts(),
        completion_callbacks,
        start_source: effective_start_source,
        start_source_ref: effective_start_source_ref.as_deref(),
        tenant,
        ..StartWorkflowParams::new(&workflow_name, &workflow_id, exec_id, input, &queue_name)
    };
    let metrics_ref: Option<&(dyn autumn_harvest::telemetry::MetricsRecorder + Send + Sync)> =
        Some(runtime.registry.telemetry().metrics.as_ref());

    // issue #618 (PR #1014): the admission gate is enforced AUTHORITATIVELY inside
    // the core start primitive. `Some(GateMode::Check)` makes `_collect` apply the
    // gate where it decides to CREATE a new execution. That point is under a
    // `FOR UPDATE` lock on any prior run. That closes the entire
    // unlocked-pre-read TOCTOU class in one place, including the race where a
    // prior run seals between an unlocked read and the create. A blocked
    // fresh admission returns `HarvestError::AdmissionBlocked` (recorded once by the
    // primitive), handled by the `match result` arm below as `503`. An idempotent
    // attach admits nothing and is never gated (returns the existing run). This path
    // is reached by every non-debounce / non-batch start (plain, auto-id, and a
    // throttle-`Reserved` fall-through — its token is refunded on a block below).
    let result = start_or_load_workflow_execution_with_metrics_and_codecs(
        &mut conn,
        start_params,
        metrics_ref,
        Some(autumn_harvest::admission_gate::GateMode::Check),
        runtime.registry.payload_codecs(),
    )
    .await;

    match result {
        Err(HarvestError::AdmissionBlocked { gate_id, reason }) => {
            // A genuinely fresh admission blocked by an active gate under the
            // primitive's `FOR UPDATE` lock (issue #618, PR #1014). The primitive
            // already recorded the block count. Refund any reserved throttle token,
            // audit the block, and return 503.
            if let Some(ref bucket) = throttle_reserved {
                let _ = autumn_harvest::queue::refund_rate_limit_token(&mut conn, bucket).await;
            }
            let ar = NewAuditRecord {
                actor: &actor,
                operation: OP_WORKFLOW_START,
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
            // AlreadyExists is a non-error outcome for some reuse policies;
            // record it as a failed audit so the caller can see the conflict.
            // AC-a: an id-reuse short-circuit consumed no admission — refund the
            // throttle token reserved above.
            if let Some(ref bucket) = throttle_reserved {
                let _ = autumn_harvest::queue::refund_rate_limit_token(&mut conn, bucket).await;
            }
            let exec_id_str = existing_exec_id.to_string();
            let ar = NewAuditRecord {
                actor: &actor,
                operation: OP_WORKFLOW_START,
                target_type: TARGET_WORKFLOW,
                target_id: Some(exec_id_str.as_str()),
                route_or_command: route,
                request_id: request_id.as_deref(),
                idempotency_key: None,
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
        Err(HarvestError::QuotaExceeded {
            workflow_name,
            key,
            resource,
            limit,
            current,
        }) => {
            // A declared per-tenant resource quota rejected a fresh admission
            // (issue #946, AC4). Return a typed 429 naming the exhausted
            // resource/key/limit/current. It is never a silent drop, and never the
            // generic 503 catch-all that `map_error` would otherwise apply.
            // `start_or_load_workflow_execution_collect` already counted the
            // rejection on `harvest.quota.rejected` (AC6). So this HTTP layer emits
            // no metric.
            if let Some(ref bucket) = throttle_reserved {
                let _ = autumn_harvest::queue::refund_rate_limit_token(&mut conn, bucket).await;
            }
            let ar = NewAuditRecord {
                actor: &actor,
                operation: OP_WORKFLOW_START,
                target_type: TARGET_WORKFLOW,
                target_id: Some(workflow_name.as_str()),
                route_or_command: route,
                request_id: request_id.as_deref(),
                idempotency_key: None,
                status: STATUS_FAILED,
                error_summary: Some("quota exceeded"),
                // Routing has already resolved `shard`, and this audit row is
                // written on the connection of that shard. Every other failure
                // arm here (and the signal-with-start/update-with-start quota
                // arms) does the same. Record it so a quota incident is
                // attributable by shard in the audit trail, precisely where
                // enforcement is shard-local.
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
            // The start failed for an unrelated reason; no run was admitted, so
            // refund the reserved throttle token.
            if let Some(ref bucket) = throttle_reserved {
                let _ = autumn_harvest::queue::refund_rate_limit_token(&mut conn, bucket).await;
            }
            let err_str = e.to_string();
            let ar = NewAuditRecord {
                actor: &actor,
                operation: OP_WORKFLOW_START,
                target_type: TARGET_WORKFLOW,
                target_id: None,
                route_or_command: route,
                request_id: request_id.as_deref(),
                idempotency_key: None,
                status: STATUS_FAILED,
                error_summary: Some(err_str.as_str()),
                shard_id: Some(shard.as_i32()),
                source: &source,
            };
            let _ = audit::insert_audit(&mut conn, &ar).await;
            start_error_response(e)
        }
        Ok(start) => {
            // AC-a: a start that attached to an existing run (rather than
            // creating one) consumed no admission — refund the reserved token.
            if !start.created
                && let Some(ref bucket) = throttle_reserved
            {
                let _ = autumn_harvest::queue::refund_rate_limit_token(&mut conn, bucket).await;
            }
            let exec_id_str = start.exec_id.to_string();
            let ar = NewAuditRecord {
                actor: &actor,
                operation: OP_WORKFLOW_START,
                target_type: TARGET_WORKFLOW,
                target_id: Some(exec_id_str.as_str()),
                route_or_command: route,
                request_id: request_id.as_deref(),
                idempotency_key: None,
                status: STATUS_SUCCEEDED,
                error_summary: None,
                shard_id: Some(shard.as_i32()),
                source: &source,
            };
            if let Err(audit_err) = audit::insert_audit(&mut conn, &ar).await {
                tracing::error!(error = %audit_err, "audit insert failed for workflow.start");
                return AutumnError::service_unavailable_msg(format!(
                    "audit insert failed: {audit_err}"
                ))
                .into_response();
            }
            (
                if start.created {
                    axum::http::StatusCode::CREATED
                } else {
                    axum::http::StatusCode::OK
                },
                Json(StartWorkflowResponse {
                    execution_id: start.exec_id.to_string(),
                    workflow_name: start.workflow_name,
                    workflow_id: start.workflow_id,
                    state: start.state,
                    // issue #685 (AC-4/AC-7): surface `started_fresh`, the
                    // attach-vs-fresh distinguisher, ONLY when the caller opted into
                    // the conflict axis by sending a `conflict_policy` field (even
                    // `"unspecified"`). Omitting the field keeps the response
                    // byte-for-byte identical to a pre-#685/#808 build. Both #808
                    // flags are then omitted via `skip_serializing_if`.
                    started_fresh: if request.conflict_policy.is_some() {
                        Some(start.created)
                    } else {
                        None
                    },
                    // No-key path never sets `deduplicated` (idempotency-key only).
                    deduplicated: None,
                    shard_id: pinned_shard_id,
                }),
            )
                .into_response()
        }
    }
}
