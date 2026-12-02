//! Start throttle pacing override routes.

use super::audit_list::audit_context;
use super::db_access::acquire_conn;
use super::errors::map_error;
use super::rate_limits::{
    PacingOverrideResponse, PersistedBaseline, pacing_override_clear_sql, pacing_override_expiry,
    pacing_override_upsert_sql,
};
use super::state::HarvestApiState;
use crate::state::HarvestDbPool;
use autumn_harvest::audit::{
    self, OP_START_THROTTLE_PACING_OVERRIDE_CLEAR, OP_START_THROTTLE_PACING_OVERRIDE_SET,
    STATUS_FAILED, STATUS_SUCCEEDED, TARGET_THROTTLE,
};
use autumn_harvest::models::{NewAuditRecord, RateLimitBucket};
use autumn_harvest::queue;
use autumn_web::error::AutumnError;
use autumn_web::reexports::axum;
use axum::extract::Path;
use axum::extract::rejection::JsonRejection;
use axum::response::IntoResponse;
use axum::{Extension, Json};
use diesel::{ExpressionMethods, OptionalExtension, QueryDsl, SelectableHelper};
use diesel_async::RunQueryDsl;
use jiff_diesel::ToDiesel;
use serde::Deserialize;

/// `GET /admin/start-throttle/{workflow_name}/override` — read a workflow's
/// TTL'd pacing-override state directly, independent of any current
/// deferred-start backlog (issue #945).
///
/// `GET /admin/start-throttle` above reads `harvest_start_throttle` backlog
/// rows. So it shows a workflow's override state only *while it has pending
/// backlog*. An operator may set a preemptive override before any pressure
/// exists. Or the operator checks back after the backlog drained, while the
/// override still runs for the rest of its TTL. That is the common case.
/// Without this route, no read surface would show that live override. This
/// route resolves the same bucket key as the SET/DELETE override routes
/// (`throttle::bucket_key(workflow_name, "")`). It reads
/// `harvest_rate_limit_buckets` directly, with no dependency on backlog state.
///
/// Aggregates across shards without the "worst-case" (fewest remaining
/// tokens) merge of [`list_rate_limits`]. Buckets are shard-local (issue
/// #607/#247, see `docs/sharding.md`). A partial multi-shard write (a `207`
/// from the SET/DELETE routes) can leave shards disagreeing about the
/// override. So this route reads the row of each reachable shard. The
/// top-level view prefers a shard with an active override, so a live override
/// never reads as inactive. When the effective pacing of the shards differs,
/// the route returns `207` with one entry per shard.
///
/// **A total shard outage returns `503`. A partial outage returns `207` and
/// names the unreachable shard(s) in `shard_errors`.** This is an
/// incident-response status read (issue #945). A silent `200
/// {"override_active": false}` would hide a live override, or one on the
/// unreachable shard. That is worse than an explicit failure.
///
/// `declared_*` reflects the *persisted* bucket-row baseline
/// (`refill_rate`/`burst`) when any reachable shard has a row. Dispatch
/// enforces that same value. The separate, permanent
/// `POST /admin/rate-limits/{key}` route can change it independently of the
/// registry (see [`PacingOverrideResponse`]). With no bucket row on any
/// reachable shard, it falls back to the live registry declaration, matching a
/// fresh bucket's seeded value.
///
/// `404`/`409` mirror [`set_start_throttle_pacing_override`]'s registry
/// validation. A registered, statically-throttled workflow may have no bucket
/// row yet, if no admission attempt or override touched it. It then reports
/// the declared baseline with `override_active: false`, not `404`. "No
/// override configured" is a valid, common answer, not an error.
#[allow(clippy::too_many_lines)]
pub(super) async fn get_start_throttle_pacing_override(
    Extension(api_state): Extension<HarvestApiState>,
    Path(workflow_name): Path<String>,
) -> impl axum::response::IntoResponse {
    use autumn_harvest::schema::harvest_rate_limit_buckets::dsl::{
        harvest_rate_limit_buckets, key as bucket_key_col,
    };

    let runtime = match api_state.runtime().map_err(map_error) {
        Ok(r) => r,
        Err(e) => return e.into_response(),
    };
    let Some(workflow) = runtime.registry().workflows.get(&workflow_name) else {
        return AutumnError::not_found_msg(format!("workflow '{workflow_name}' is not registered"))
            .into_response();
    };
    let Some(policy) = workflow.throttle else {
        return AutumnError::not_found_msg(format!(
            "workflow '{workflow_name}' has no declared start throttle; nothing to read"
        ))
        .into_response();
    };
    if let Some(expr) = policy.key_expr {
        return AutumnError::bad_request_msg(format!(
            "workflow '{workflow_name}' uses a dynamic per-key start throttle \
             (key expression '{expr}'); a pacing override targets a single \
             static bucket and cannot be applied to a dynamically-keyed policy"
        ))
        .with_status(axum::http::StatusCode::CONFLICT)
        .into_response();
    }
    let declared_refill_rate = policy.refill_per_sec;
    let declared_burst = policy.burst;
    let key = autumn_harvest::throttle::bucket_key(&workflow_name, "");

    let pool = match api_state.storage_pool().map_err(map_error) {
        Ok(p) => p,
        Err(e) => return e.into_response(),
    };

    // Issue #945: the previous merge picked one "representative" row across
    // shards by raw `tokens` count alone, as in
    // `existing.tokens <= b.tokens => existing`. That heuristic suits the
    // worst-case-capacity diagnostic of `list_rate_limits`. It is WRONG for
    // reporting whether an OPERATOR OVERRIDE is active. After a documented
    // partial SET/DELETE, shards can genuinely disagree about override state.
    // One shard may still run a live override while another is cleared or never
    // written. A pick by token count can then surface the WRONG shard's
    // `override_active`, in either direction. Collect every reachable shard's
    // row instead. Derive `override_active` from an explicit per-shard tally,
    // not from a proxy metric unrelated to override state.
    let mut snapshots: Vec<(i32, Option<RateLimitBucket>)> = Vec::new();
    let mut any_reachable = false;
    let mut shard_errors: Vec<String> = Vec::new();
    for (shard_id, shard_pool) in pool.iter_shards() {
        let mut conn = match acquire_conn(shard_pool).await {
            Ok(c) => c,
            Err(e) => {
                shard_errors.push(format!("shard {}: {e}", shard_id.as_i32()));
                continue;
            }
        };
        match harvest_rate_limit_buckets
            .filter(bucket_key_col.eq(&key))
            .select(RateLimitBucket::as_select())
            .first::<RateLimitBucket>(&mut conn)
            .await
            .optional()
        {
            Ok(found) => {
                any_reachable = true;
                snapshots.push((shard_id.as_i32(), found));
            }
            Err(e) => shard_errors.push(format!("shard {}: {e}", shard_id.as_i32())),
        }
    }

    // A total shard outage must not read as "no override configured"
    // (issue #945). This is an incident-response status read, and a silent
    // false negative here is worse than an explicit failure.
    if !shard_errors.is_empty() && !any_reachable {
        return (
            axum::http::StatusCode::SERVICE_UNAVAILABLE,
            axum::Json(serde_json::json!({ "errors": shard_errors })),
        )
            .into_response();
    }

    let now = jiff::Timestamp::now();
    let is_active = |row: &Option<RateLimitBucket>| {
        row.as_ref()
            .is_some_and(|b| b.override_expires_at > Some(now))
    };

    // Disagreement deliberately does NOT mean "the raw `override_expires_at`
    // timestamps differ". A fully successful multi-shard SET writes the TTL of
    // each shard from that shard's own `NOW()`. Millisecond clock skew alone
    // would then make almost every healthy multi-shard override report a false
    // "disagreement". Instead defer to `queue::pacing_shards_disagree`.
    // It compares the *resolved effective* `(refill_rate, burst)` of each
    // shard, not the raw `override_refill_rate`/`override_burst` columns
    // (issue #945). A partial legacy `POST /admin/rate-limits/{key}` fan-out
    // (issue #332) can leave shards with divergent persisted BASELINES. Two
    // shards can then carry byte-identical override columns yet enforce
    // genuinely different pacing. That happens once an omitted override field
    // falls back to the own (diverged) baseline of each shard. Comparing raw
    // columns alone would miss exactly that case.
    let active_rows: Vec<&RateLimitBucket> = snapshots
        .iter()
        .filter(|(_, row)| is_active(row))
        .filter_map(|(_, row)| row.as_ref())
        .collect();
    let effective_per_shard: Vec<queue::EffectiveRateLimit> = snapshots
        .iter()
        .map(|(_, row)| {
            row.as_ref().map_or_else(
                // No row on this reachable shard yet: report the declared
                // baseline with no override active -- consistent with
                // `build_response`'s own None-row fallback below.
                || {
                    queue::resolve_effective_rate_limit(
                        declared_refill_rate,
                        declared_burst,
                        None,
                        None,
                        None,
                        now,
                    )
                },
                |b| {
                    queue::resolve_effective_rate_limit(
                        b.refill_rate,
                        b.burst,
                        b.override_refill_rate,
                        b.override_burst,
                        b.override_expires_at,
                        now,
                    )
                },
            )
        })
        .collect();
    let disagreement = queue::pacing_shards_disagree(&effective_per_shard);

    // Representative row for the top-level (flattened, 200/207-body) response.
    // Prefer an ACTIVE row whenever any shard has one. An incident-response
    // "is my override active?" check must never answer "no" while a live
    // override still governs dispatch on ANY shard. Else fall back to any found
    // row (all inactive). Else `None`: no row anywhere, so report the
    // registry-declared baseline, matching a fresh bucket's seeded value.
    //
    // `.iter().next()` rather than `.first()`, with an explicit
    // `#[allow(clippy::iter_next_slice)]`. Diesel's `RunQueryDsl` is
    // blanket-implemented for every type, `Vec<&RateLimitBucket>` included,
    // before any deref to a slice. So a bare `.first()` here resolves to
    // `RunQueryDsl::first`, a DB query method, not the slice method. It fails
    // to compile against a plain in-memory Vec. Clippy's own suggested
    // `.first()` fix reintroduces that exact compile error.
    #[allow(clippy::iter_next_slice)]
    let representative: Option<&RateLimitBucket> = active_rows
        .iter()
        .next()
        .copied()
        .or_else(|| snapshots.iter().find_map(|(_, row)| row.as_ref()));

    let build_response = |b: Option<&RateLimitBucket>| {
        b.map_or_else(
            || {
                // No row on any *reachable* shard: nothing is persisted yet. A
                // fresh bucket would be seeded at exactly the registry's value.
                PacingOverrideResponse::build(
                    key.clone(),
                    declared_refill_rate,
                    declared_burst,
                    None,
                    None,
                    None,
                )
            },
            |b| {
                // A row was found: report the *persisted* baseline, not the
                // registry's (issue #945). The separate, permanent
                // `POST /admin/rate-limits/{key}` route can change
                // `refill_rate`/`burst` independently. Dispatch reads the row,
                // not the registry.
                PacingOverrideResponse::build(
                    key.clone(),
                    b.refill_rate,
                    b.burst,
                    b.override_refill_rate,
                    b.override_burst,
                    b.override_expires_at,
                )
            },
        )
    };

    let response = build_response(representative);

    if shard_errors.is_empty() && !disagreement {
        (axum::http::StatusCode::OK, axum::Json(response)).into_response()
    } else {
        // Surface the full per-shard breakdown whenever the flattened
        // top-level view cannot be fully trusted. The cause is either an
        // unreachable shard (pre-existing) or a genuine cross-shard override
        // disagreement (issue #945). `shard_disagreement`
        // distinguishes the two causes; `shards` lets an operator see
        // exactly which shard(s) diverge rather than trusting a single
        // silently-picked value.
        let shards_json: serde_json::Map<String, serde_json::Value> = snapshots
            .iter()
            .map(|(shard_id, row)| {
                let per_shard = build_response(row.as_ref());
                (
                    shard_id.to_string(),
                    serde_json::to_value(per_shard).unwrap_or(serde_json::Value::Null),
                )
            })
            .collect();
        (
            axum::http::StatusCode::MULTI_STATUS,
            axum::Json(serde_json::json!({
                "override": response,
                "shard_errors": shard_errors,
                "shard_disagreement": disagreement,
                "shards": shards_json,
            })),
        )
            .into_response()
    }
}

/// Record a `STATUS_FAILED` audit row for a pacing-override SET/CLEAR request
/// rejected before any shard write (issue #1229, finding 3).
///
/// The four pacing-override mutation handlers early-return on a bad
/// refill/burst, an unrecognized JSON field, an unregistered activity or
/// workflow, or a dynamic-key policy. Every one of those branches ran before
/// `audit_context` was ever called, so a rejected administrative attempt left
/// no audit trace. Centralizing the insert here turns each branch into a
/// one-line call. Mirrors `schedule_create_audit_failed`'s best-effort shape:
/// an insert failure is swallowed, never surfaced, so a rejection response is
/// never replaced by an unrelated error.
#[allow(clippy::too_many_arguments)]
pub(super) async fn audit_rejected_pacing_override(
    pool: &HarvestDbPool,
    actor: &str,
    source: &str,
    request_id: Option<&str>,
    operation: &str,
    target_type: &str,
    target_id: &str,
    route: &str,
    error_summary: &str,
) {
    let Ok(mut conn) = acquire_conn(pool.default_pool()).await else {
        return;
    };
    let ar = NewAuditRecord {
        actor,
        operation,
        target_type,
        target_id: Some(target_id),
        route_or_command: route,
        request_id,
        idempotency_key: None,
        status: STATUS_FAILED,
        error_summary: Some(error_summary),
        shard_id: None,
        source,
    };
    let _ = audit::insert_audit(&mut conn, &ar).await;
}

/// Audit a rejected pacing-override request, then return its response.
///
/// Every early return in the four pacing-override mutation handlers goes
/// through this macro so it is audited before responding (issue #1229,
/// finding 3). One module-level macro, instead of one copy per handler.
/// Every argument is passed explicitly. It is not read from an enclosing
/// local by bare name. A `macro_rules!` defined outside a function cannot
/// see that function's locals. It only sees tokens its caller hands it.
macro_rules! reject_pacing_override {
    (
        $pool:expr, $actor:expr, $source:expr, $request_id:expr,
        $op:expr, $target_type:expr, $target_id:expr, $route:expr, $err:expr
    ) => {{
        let err = $err;
        let error_summary = err.to_string();
        audit_rejected_pacing_override(
            $pool,
            $actor,
            $source,
            $request_id,
            $op,
            $target_type,
            $target_id,
            $route,
            &error_summary,
        )
        .await;
        return err.into_response();
    }};
}
pub(super) use reject_pacing_override;

/// Audit a completed pacing-override fan-out, then build its response.
///
/// Every one of the four pacing-override mutation handlers (set/clear,
/// throttle/rate-limit) reaches this same tail once its per-shard loop
/// finishes. It writes one audit row for the fan-out outcome, then turns
/// `shard_errors`/`persisted_baseline` into the route's response. The loop
/// itself stays in each handler, since its per-shard SQL and bind arity
/// differ (a single clear key vs. an upsert's six bound values); only the
/// identical mechanism after it moves here. Every argument is passed
/// explicitly, the same discipline `reject_pacing_override!` above already
/// follows for this same handler family.
#[allow(clippy::too_many_arguments)]
pub(super) async fn finish_pacing_override_write(
    pool: &HarvestDbPool,
    actor: &str,
    source: &str,
    request_id: Option<&str>,
    operation: &'static str,
    target_type: &'static str,
    route: &str,
    key: String,
    declared_refill_rate: f64,
    declared_burst: f64,
    override_refill_rate: Option<f64>,
    override_burst: Option<f64>,
    expires_at: Option<jiff::Timestamp>,
    any_success: bool,
    shard_errors: Vec<String>,
    persisted_baseline: Option<(f64, f64)>,
) -> axum::response::Response {
    // Attempt the audit write *before* deciding the response, even on total
    // shard failure (issue #945). A fully failed administrative override
    // attempt must still leave an audit trail. So the early `503` below waits
    // until this write is attempted and can never bypass it.
    let status = if shard_errors.is_empty() {
        STATUS_SUCCEEDED
    } else {
        STATUS_FAILED
    };
    let error_summary = if shard_errors.is_empty() {
        None
    } else {
        Some(shard_errors.join("; "))
    };
    let ar = NewAuditRecord {
        actor,
        operation,
        target_type,
        target_id: Some(key.as_str()),
        route_or_command: route,
        request_id,
        idempotency_key: None,
        status,
        error_summary: error_summary.as_deref(),
        shard_id: None,
        source,
    };
    match acquire_conn(pool.default_pool()).await {
        Ok(mut conn) => {
            if let Err(audit_err) = audit::insert_audit(&mut conn, &ar).await {
                tracing::error!(error = %audit_err, "audit insert failed for {operation}");
                return AutumnError::service_unavailable_msg(format!(
                    "audit insert failed: {audit_err}"
                ))
                .into_response();
            }
        }
        Err(e) => {
            tracing::error!(error = %e, "audit DB connection unavailable for {operation}");
            return AutumnError::service_unavailable_msg("audit DB connection unavailable")
                .into_response();
        }
    }

    if !shard_errors.is_empty() && !any_success {
        return (
            axum::http::StatusCode::SERVICE_UNAVAILABLE,
            axum::Json(serde_json::json!({ "errors": shard_errors })),
        )
            .into_response();
    }

    // `persisted_baseline` reports the last fan-out write or read that
    // returned a row. It falls back to the declared baseline in two cases.
    // A clear finds no row when the bucket never existed on any reachable
    // shard. That is the documented idempotent clear of an unset bucket. The
    // registry declaration is exactly correct there (issue #945). A set
    // falls back only in the pathological case where every reachable
    // shard's write raced past the `any_success` check above without
    // returning a row.
    let (baseline_refill_rate, baseline_burst) =
        persisted_baseline.unwrap_or((declared_refill_rate, declared_burst));
    let response = PacingOverrideResponse::build(
        key,
        baseline_refill_rate,
        baseline_burst,
        override_refill_rate,
        override_burst,
        expires_at,
    );

    if shard_errors.is_empty() {
        (axum::http::StatusCode::OK, axum::Json(response)).into_response()
    } else {
        (
            axum::http::StatusCode::MULTI_STATUS,
            axum::Json(serde_json::json!({
                "override": response,
                "shard_errors": shard_errors,
            })),
        )
            .into_response()
    }
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct StartThrottlePacingOverrideRequest {
    refill_per_sec: Option<f64>,
    burst: Option<f64>,
    ttl_secs: u64,
}

/// `POST /admin/start-throttle/{workflow_name}/override` — set (or replace) a
/// TTL'd runtime pacing override on top of a *declared* workflow-start
/// throttle (issue #945).
///
/// Mirrors `set_rate_limit_pacing_override` exactly. Both share
/// replace-not-merge semantics, TTL validation via [`pacing_override_expiry`],
/// and the same upsert SQL against `harvest_rate_limit_buckets`.
///
/// This handler resolves the declared baseline from `WorkflowInfo.throttle`
/// (`#[workflow(throttle(...))]`, issue #607). It resolves the shared bucket
/// key via [`autumn_harvest::throttle::bucket_key`], not the activity-side
/// `rate_limit_key` convention.
///
/// An unkeyed/global throttle resolves its bucket key with an empty
/// resolved-key component (`throttle::bucket_key(workflow_name, "")`). This
/// matches the resolution the throttle admission path itself uses for a
/// policy with no `key_expr`.
///
/// `404` when `workflow_name` is not registered, or is registered but
/// declares no throttle. `409` when the throttle is dynamically per-key
/// (`throttle(key = ...)`, issue #607). A pacing override targets one static
/// bucket. It cannot disambiguate which resolved tenant key's bucket to
/// override. `400` on a non-finite/non-positive `refill_per_sec`/`burst`, an
/// omitted `refill_per_sec`/`burst` pair, or a `ttl_secs` of zero or above
/// the server cap.
#[allow(clippy::too_many_lines)]
pub(super) async fn set_start_throttle_pacing_override(
    headers: axum::http::HeaderMap,
    Extension(api_state): Extension<HarvestApiState>,
    Path(workflow_name): Path<String>,
    body: Result<Json<StartThrottlePacingOverrideRequest>, JsonRejection>,
) -> impl axum::response::IntoResponse {
    let pool = match api_state.storage_pool().map_err(map_error) {
        Ok(p) => p,
        Err(e) => return e.into_response(),
    };
    let (actor, source, request_id) = audit_context(&headers, &api_state);
    let route = "POST /admin/start-throttle/{workflow_name}/override";

    // The body is unwrapped in-handler, not by a bare `Json` extractor. A
    // rejected body -- most importantly an unknown field, rejected via
    // `deny_unknown_fields` -- surfaces as this route's documented `400`.
    // It carries a failed audit row, never axum's default plain-text `422`
    // (mirrors `update_schedule_handler`).
    let request = match body {
        Ok(Json(req)) => req,
        Err(rejection) => {
            let err_summary = format!("invalid request body: {}", rejection.body_text());
            reject_pacing_override!(
                &pool,
                &actor,
                &source,
                request_id.as_deref(),
                OP_START_THROTTLE_PACING_OVERRIDE_SET,
                TARGET_THROTTLE,
                &workflow_name,
                route,
                AutumnError::bad_request_msg(err_summary)
            );
        }
    };

    if let Some(rate) = request.refill_per_sec
        && (!rate.is_finite() || rate <= 0.0)
    {
        reject_pacing_override!(
            &pool,
            &actor,
            &source,
            request_id.as_deref(),
            OP_START_THROTTLE_PACING_OVERRIDE_SET,
            TARGET_THROTTLE,
            &workflow_name,
            route,
            AutumnError::bad_request_msg(
                "refill_per_sec must be a finite number greater than zero"
            )
        );
    }
    if let Some(burst) = request.burst
        && (!burst.is_finite() || burst < 1.0)
    {
        reject_pacing_override!(
            &pool,
            &actor,
            &source,
            request_id.as_deref(),
            OP_START_THROTTLE_PACING_OVERRIDE_SET,
            TARGET_THROTTLE,
            &workflow_name,
            route,
            AutumnError::bad_request_msg("burst must be a finite number, at least 1.0")
        );
    }
    if request.refill_per_sec.is_none() && request.burst.is_none() {
        reject_pacing_override!(
            &pool,
            &actor,
            &source,
            request_id.as_deref(),
            OP_START_THROTTLE_PACING_OVERRIDE_SET,
            TARGET_THROTTLE,
            &workflow_name,
            route,
            AutumnError::bad_request_msg("must override at least one of refill_per_sec or burst")
        );
    }
    let expires_at = match pacing_override_expiry(request.ttl_secs) {
        Ok(v) => v,
        Err(e) => reject_pacing_override!(
            &pool,
            &actor,
            &source,
            request_id.as_deref(),
            OP_START_THROTTLE_PACING_OVERRIDE_SET,
            TARGET_THROTTLE,
            &workflow_name,
            route,
            e
        ),
    };

    let runtime = match api_state.runtime() {
        Ok(r) => r,
        Err(e) => reject_pacing_override!(
            &pool,
            &actor,
            &source,
            request_id.as_deref(),
            OP_START_THROTTLE_PACING_OVERRIDE_SET,
            TARGET_THROTTLE,
            &workflow_name,
            route,
            map_error(e)
        ),
    };
    let Some(workflow) = runtime.registry().workflows.get(&workflow_name) else {
        reject_pacing_override!(
            &pool,
            &actor,
            &source,
            request_id.as_deref(),
            OP_START_THROTTLE_PACING_OVERRIDE_SET,
            TARGET_THROTTLE,
            &workflow_name,
            route,
            AutumnError::not_found_msg(format!("workflow '{workflow_name}' is not registered"))
        );
    };
    let Some(policy) = workflow.throttle else {
        reject_pacing_override!(
            &pool,
            &actor,
            &source,
            request_id.as_deref(),
            OP_START_THROTTLE_PACING_OVERRIDE_SET,
            TARGET_THROTTLE,
            &workflow_name,
            route,
            AutumnError::not_found_msg(format!(
                "workflow '{workflow_name}' has no declared start throttle; nothing to override"
            ))
        );
    };
    if let Some(expr) = policy.key_expr {
        reject_pacing_override!(
            &pool,
            &actor,
            &source,
            request_id.as_deref(),
            OP_START_THROTTLE_PACING_OVERRIDE_SET,
            TARGET_THROTTLE,
            &workflow_name,
            route,
            AutumnError::bad_request_msg(format!(
                "workflow '{workflow_name}' uses a dynamic per-key start throttle \
                 (key expression '{expr}'); a pacing override targets a single \
                 static bucket and cannot be applied to a dynamically-keyed policy"
            ))
            .with_status(axum::http::StatusCode::CONFLICT)
        );
    }
    let declared_refill_rate = policy.refill_per_sec;
    let declared_burst = policy.burst;
    let key = autumn_harvest::throttle::bucket_key(&workflow_name, "");

    // Fan out over every shard the ROUTER knows about. Do not merely use
    // every shard this process holds a live pool for. `pool.iter_shards()`
    // silently dropped a shard the router already advertises mid a
    // shard-add rollout. A mutation could then return a bare `200` while a
    // real, router-known shard never received the write (issue #1229,
    // finding 1). A missing pool for an expected shard is now a fan-out
    // failure. It is folded into `shard_errors` like any other unreachable
    // shard.
    //
    // Pass the `runtime` already validated above, not `api_state`.
    // `expected_shards` re-reads `api_state.runtime()` on its own. Plugin
    // shutdown clears `runtime` and `storage_pool` as two separate locks.
    // A second, independent re-read here could race that clear. It would
    // then quietly fall back to pool-only shards for this one request --
    // reopening finding 1 in that window (issue #1229 review).
    let pools = crate::shard_fanout::pools_by_shard(&api_state);
    let expected = crate::shard_fanout::expected_shards_for(Some(&runtime), &pools);

    let mut any_success = false;
    let mut shard_errors: Vec<String> = Vec::new();
    let mut persisted_baseline: Option<(f64, f64)> = None;
    for shard_id in expected {
        let Some(shard_pool) = pools.get(&shard_id) else {
            shard_errors.push(format!("shard {shard_id}: has no configured storage pool"));
            continue;
        };
        let mut conn = match acquire_conn(shard_pool).await {
            Ok(c) => c,
            Err(e) => {
                shard_errors.push(format!("shard {shard_id}: {e}"));
                continue;
            }
        };
        match diesel::sql_query(pacing_override_upsert_sql())
            .bind::<diesel::sql_types::Text, _>(&key)
            .bind::<diesel::sql_types::Double, _>(declared_refill_rate)
            .bind::<diesel::sql_types::Double, _>(declared_burst)
            .bind::<diesel::sql_types::Nullable<diesel::sql_types::Double>, _>(
                request.refill_per_sec,
            )
            .bind::<diesel::sql_types::Nullable<diesel::sql_types::Double>, _>(request.burst)
            .bind::<diesel::sql_types::Timestamptz, _>(expires_at.to_diesel())
            .get_results::<PersistedBaseline>(&mut conn)
            .await
        {
            Ok(rows) => {
                any_success = true;
                if persisted_baseline.is_none()
                    && let Some(row) = rows.into_iter().next()
                {
                    persisted_baseline = Some((row.refill_rate, row.burst));
                }
            }
            Err(e) => shard_errors.push(format!("shard {shard_id}: {e}")),
        }
    }

    finish_pacing_override_write(
        &pool,
        &actor,
        &source,
        request_id.as_deref(),
        OP_START_THROTTLE_PACING_OVERRIDE_SET,
        TARGET_THROTTLE,
        route,
        key,
        declared_refill_rate,
        declared_burst,
        request.refill_per_sec,
        request.burst,
        Some(expires_at),
        any_success,
        shard_errors,
        persisted_baseline,
    )
    .await
}

/// `DELETE /admin/start-throttle/{workflow_name}/override` — clear a TTL'd
/// runtime pacing override before its TTL elapses (issue #945).
///
/// Idempotent: clearing a workflow with no active override still returns
/// `200` reporting the declared baseline (`override_active: false`). `404`/
/// `409` mirror [`set_start_throttle_pacing_override`]'s registry-lookup
/// validation.
#[allow(clippy::too_many_lines)]
pub(super) async fn clear_start_throttle_pacing_override(
    headers: axum::http::HeaderMap,
    Extension(api_state): Extension<HarvestApiState>,
    Path(workflow_name): Path<String>,
) -> impl axum::response::IntoResponse {
    let pool = match api_state.storage_pool().map_err(map_error) {
        Ok(p) => p,
        Err(e) => return e.into_response(),
    };
    let (actor, source, request_id) = audit_context(&headers, &api_state);
    let route = "DELETE /admin/start-throttle/{workflow_name}/override";

    let runtime = match api_state.runtime() {
        Ok(r) => r,
        Err(e) => reject_pacing_override!(
            &pool,
            &actor,
            &source,
            request_id.as_deref(),
            OP_START_THROTTLE_PACING_OVERRIDE_CLEAR,
            TARGET_THROTTLE,
            &workflow_name,
            route,
            map_error(e)
        ),
    };
    let Some(workflow) = runtime.registry().workflows.get(&workflow_name) else {
        reject_pacing_override!(
            &pool,
            &actor,
            &source,
            request_id.as_deref(),
            OP_START_THROTTLE_PACING_OVERRIDE_CLEAR,
            TARGET_THROTTLE,
            &workflow_name,
            route,
            AutumnError::not_found_msg(format!("workflow '{workflow_name}' is not registered"))
        );
    };
    let Some(policy) = workflow.throttle else {
        reject_pacing_override!(
            &pool,
            &actor,
            &source,
            request_id.as_deref(),
            OP_START_THROTTLE_PACING_OVERRIDE_CLEAR,
            TARGET_THROTTLE,
            &workflow_name,
            route,
            AutumnError::not_found_msg(format!(
                "workflow '{workflow_name}' has no declared start throttle; nothing to override"
            ))
        );
    };
    if let Some(expr) = policy.key_expr {
        reject_pacing_override!(
            &pool,
            &actor,
            &source,
            request_id.as_deref(),
            OP_START_THROTTLE_PACING_OVERRIDE_CLEAR,
            TARGET_THROTTLE,
            &workflow_name,
            route,
            AutumnError::bad_request_msg(format!(
                "workflow '{workflow_name}' uses a dynamic per-key start throttle \
                 (key expression '{expr}'); a pacing override targets a single \
                 static bucket and cannot be applied to a dynamically-keyed policy"
            ))
            .with_status(axum::http::StatusCode::CONFLICT)
        );
    }
    let declared_refill_rate = policy.refill_per_sec;
    let declared_burst = policy.burst;
    let key = autumn_harvest::throttle::bucket_key(&workflow_name, "");

    // Fan out over every shard the ROUTER knows about. Do not merely use
    // every shard this process holds a live pool for (issue #1229,
    // finding 1). See the identical comment in
    // `set_start_throttle_pacing_override`.
    let pools = crate::shard_fanout::pools_by_shard(&api_state);
    let expected = crate::shard_fanout::expected_shards_for(Some(&runtime), &pools);

    let mut any_success = false;
    let mut shard_errors: Vec<String> = Vec::new();
    let mut persisted_baseline: Option<(f64, f64)> = None;
    for shard_id in expected {
        let Some(shard_pool) = pools.get(&shard_id) else {
            shard_errors.push(format!("shard {shard_id}: has no configured storage pool"));
            continue;
        };
        let mut conn = match acquire_conn(shard_pool).await {
            Ok(c) => c,
            Err(e) => {
                shard_errors.push(format!("shard {shard_id}: {e}"));
                continue;
            }
        };
        match diesel::sql_query(pacing_override_clear_sql())
            .bind::<diesel::sql_types::Text, _>(&key)
            .get_results::<PersistedBaseline>(&mut conn)
            .await
        {
            Ok(rows) => {
                any_success = true;
                if persisted_baseline.is_none()
                    && let Some(row) = rows.into_iter().next()
                {
                    persisted_baseline = Some((row.refill_rate, row.burst));
                }
            }
            Err(e) => shard_errors.push(format!("shard {shard_id}: {e}")),
        }
    }

    finish_pacing_override_write(
        &pool,
        &actor,
        &source,
        request_id.as_deref(),
        OP_START_THROTTLE_PACING_OVERRIDE_CLEAR,
        TARGET_THROTTLE,
        route,
        key,
        declared_refill_rate,
        declared_burst,
        None,
        None,
        None,
        any_success,
        shard_errors,
        persisted_baseline,
    )
    .await
}

pub(super) async fn pending_event_batches(
    Extension(api_state): Extension<HarvestApiState>,
) -> Result<Json<Vec<autumn_harvest::event_batch::PendingEventBatchRecord>>, AutumnError> {
    let pool = api_state.storage_pool().map_err(map_error)?;

    let mut all_records: Vec<autumn_harvest::event_batch::PendingEventBatchRecord> = Vec::new();

    for (_shard, shard_pool) in pool.iter_shards() {
        let mut conn = acquire_conn(shard_pool).await?;
        let records = autumn_harvest::event_batch::list_pending_event_batches(&mut conn, 1000)
            .await
            .map_err(map_error)?;
        all_records.extend(records);
    }

    // Sort by workflow_name, then batch_key for deterministic operator view.
    all_records.sort_by(|a, b| {
        a.workflow_name
            .cmp(&b.workflow_name)
            .then(a.batch_key.cmp(&b.batch_key))
    });

    Ok(Json(all_records))
}
