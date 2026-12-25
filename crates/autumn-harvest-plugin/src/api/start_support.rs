//! Idempotency, replay probes and body checks of the start routes.

use super::audit_list::audit_context;
use super::db_access::acquire_conn;
use super::parsing::parse_duration_amount;
use super::state::HarvestApiState;
#[cfg(test)]
use super::workflow_bodies::StartWorkflowRequest;
use super::workflow_bodies::{SignalWithStartResponse, StartWorkflowResponse};
use autumn_harvest::audit::{
    self, HEADER_IDEMPOTENCY_KEY, OP_WORKFLOW_SIGNAL_WITH_START, OP_WORKFLOW_START,
    STATUS_SUCCEEDED, TARGET_WORKFLOW,
};
use autumn_harvest::models::NewAuditRecord;
use autumn_harvest::schema::harvest_workflow_executions;
use autumn_harvest::shard::ShardPlacement;
use autumn_harvest::shard_rules::{StartPlacementInput, plan_start_shard};
use autumn_harvest::types::{ExecutionId, ShardId, UpdateId};
use autumn_harvest::worker::HandlerRegistry;
use autumn_harvest::{SignalWithStartOutcome, UpdateWithStartOutcome};
use autumn_web::error::AutumnError;
use autumn_web::reexports::axum;
use axum::Json;
use axum::extract::rejection::JsonRejection;
use axum::http::StatusCode;
use diesel::{ExpressionMethods, OptionalExtension, QueryDsl};
use diesel_async::RunQueryDsl;
use serde_json::Value;

pub(super) fn parse_delay_duration(raw: &str) -> Result<std::time::Duration, AutumnError> {
    let value = raw.trim();
    if value.is_empty() {
        return Err(AutumnError::bad_request_msg(
            "invalid delay duration ''; expected milliseconds, seconds, minutes, or hours",
        ));
    }

    if let Some(ms) = value.strip_suffix("ms") {
        return parse_duration_amount(ms, "delay", std::time::Duration::from_millis);
    }
    if let Some(seconds) = value.strip_suffix('s') {
        return parse_duration_amount(seconds, "delay", std::time::Duration::from_secs);
    }
    if let Some(minutes) = value.strip_suffix('m') {
        return parse_duration_amount(minutes, "delay", |amount| {
            std::time::Duration::from_secs(amount.saturating_mul(60))
        });
    }
    if let Some(hours) = value.strip_suffix('h') {
        return parse_duration_amount(hours, "delay", |amount| {
            std::time::Duration::from_secs(amount.saturating_mul(60 * 60))
        });
    }
    if let Some(days) = value.strip_suffix('d') {
        return parse_duration_amount(days, "delay", |amount| {
            std::time::Duration::from_secs(amount.saturating_mul(24 * 60 * 60))
        });
    }

    parse_duration_amount(value, "delay", std::time::Duration::from_secs)
}

/// Resolve a workflow's declared default SLA, clamped against its declared `execution_timeout`. An
/// SLA softer than the hard timeout could never fire (the timeout kills the run first), so cap it.
/// Returns the effective SLA, or `None` when the workflow declares no SLA.
pub fn clamp_info_default_sla(
    info_sla: Option<std::time::Duration>,
    info_execution_timeout: Option<std::time::Duration>,
) -> Option<jiff::SignedDuration> {
    info_sla
        .and_then(autumn_harvest::time::from_std_bounded)
        .map(|sla| {
            info_execution_timeout
                .and_then(autumn_harvest::time::from_std_bounded)
                .map_or(sla, |hard| sla.min(hard))
        })
}

/// Whether `workflow_name` has a debounce policy whose key resolves for `input`.
///
/// Debounce admission is owned exclusively by `POST /workflows/{name}/start`. The other start entry
/// points reject debounced workflows rather than silently bypass the quiet-window collapse. They
/// are signal-with-start, update-with-start, `batch_start` and the typed client stubs. No coherent
/// way exists to defer an atomic start+signal/start+update or a bulk start through the
/// trailing-edge gate.
pub(super) fn workflow_has_resolving_debounce(
    registry: &HandlerRegistry,
    workflow_name: &str,
    input: &Value,
) -> bool {
    registry
        .workflows
        .get(workflow_name)
        .and_then(|info| info.debounce.as_ref())
        .is_some_and(|policy| {
            autumn_harvest::debounce::resolve_debounce_key(policy.key_expr, input).is_some()
        })
}

/// Resolve an applicable start-throttle policy for a workflow start.
///
/// Returns `Some((policy, resolved_key))` when a throttle applies:
/// - a **keyed** throttle applies only when its key resolves against the input
///   (`resolved_key` = the resolved value);
/// - an **unkeyed** (global-per-workflow) throttle always applies
///   (`resolved_key` = `""`).
///
/// Returns `None` when there is no throttle policy, or a keyed throttle whose
/// key does not resolve. The start then proceeds on the normal path.
pub(super) fn workflow_resolving_throttle(
    registry: &HandlerRegistry,
    workflow_name: &str,
    input: &Value,
) -> Option<(autumn_harvest::throttle::ThrottlePolicy, String)> {
    let policy = *registry.workflows.get(workflow_name)?.throttle.as_ref()?;
    policy.key_expr.map_or_else(
        || Some((policy, String::new())),
        |k| {
            autumn_harvest::throttle::resolve_throttle_key(k, input)
                .map(|resolved| (policy, resolved))
        },
    )
}

/// Maximum accepted length (in bytes, after trimming) for a request-scoped `idempotency_key`.
///
/// The key is half of the composite PRIMARY KEY `(workflow_name,
/// idempotency_key)` on `harvest_start_idempotency`. An oversized key would
/// exceed Postgres's ~2704-byte btree index tuple limit and error at INSERT.
/// That leaks a `500` on client-controlled input. Cap it conservatively, so
/// `workflow_name` + key stays well under that limit. A too-long key is then
/// a clean `400` at the API boundary instead.
const MAX_START_IDEMPOTENCY_KEY_LEN: usize = 512;

/// Reject an explicitly-empty `workflow_id`, shared by `start_workflow`,
/// `signal_with_start_workflow`, `update_with_start_workflow`, and `rerun_workflow`'s override
/// field. Omitting the field is untouched: `None` still auto-generates a UUID, or reuses the
/// source's key on a rerun. An explicit empty string is different -- a degenerate business id the
/// by-id route family cannot address consistently. Reject it at the boundary instead of accepting
/// it as a live, addressable identifier.
///
/// A whitespace-only id is out of scope. It is a normal, non-empty final path segment, so the by-id
/// routes can address it.
#[allow(clippy::result_large_err)]
pub fn reject_empty_workflow_id(raw: Option<&str>) -> Result<(), axum::response::Response> {
    use axum::response::IntoResponse as _;
    if raw == Some("") {
        return Err((
            StatusCode::BAD_REQUEST,
            Json(serde_json::json!({
                "error": "workflow_id must not be empty",
                "detail": "omit workflow_id to auto-generate one, or supply a non-empty value"
            })),
        )
            .into_response());
    }
    Ok(())
}

/// Trims and validates a request-scoped `idempotency_key`.
///
/// The `Idempotency-Key` header and the body field both use it, so the two never diverge.
/// `Ok(None)` means no key. `Ok(Some(k))` is a valid trimmed key. `Err(resp)` is a `400`
/// for an empty or over-long key.
#[allow(clippy::result_large_err)]
pub fn validate_start_idempotency_key(
    raw: Option<String>,
    allow_engine_derived: bool,
) -> Result<Option<String>, axum::response::Response> {
    use axum::response::IntoResponse as _;
    match raw {
        Some(s) if s.trim().is_empty() => Err((
            axum::http::StatusCode::BAD_REQUEST,
            Json(serde_json::json!({ "error": "idempotency_key must not be empty" })),
        )
            .into_response()),
        Some(s) => {
            let trimmed = s.trim();
            // Cap the key length. It is half of the composite PK on
            // harvest_start_idempotency. An oversized client key would overflow the
            // btree tuple limit and fail with a 500 at INSERT. Reject it at the boundary.
            if trimmed.len() > MAX_START_IDEMPOTENCY_KEY_LEN {
                return Err((
                    axum::http::StatusCode::BAD_REQUEST,
                    Json(serde_json::json!({
                        "error": format!(
                            "idempotency_key too long (max {MAX_START_IDEMPOTENCY_KEY_LEN})"
                        )
                    })),
                )
                    .into_response());
            }
            // The engine exemption covers the `conn:` prefix only. No engine-derived start key is
            // under `agent_answer:`, so that prefix is refused on every path.
            let refusal = if allow_engine_derived {
                super::reserved_names::reject_agent_answer_key(trimmed)
            } else {
                reject_reserved_idempotency_key(trimmed)
            };
            if let Some(resp) = refusal {
                return Err(resp);
            }
            Ok(Some(trimmed.to_string()))
        }
        None => Ok(None),
    }
}

/// Refuse an engine-reserved idempotency key from a caller.
///
/// A broker connector derives its dedupe key from stable broker coordinates. That key
/// must be unclaimable from outside. The derived keys share a durable uniqueness scope
/// with caller-supplied ones: `(workflow_name, idempotency_key)` on
/// `harvest_start_idempotency` and `(workflow_exec_id, idempotency_key)` on
/// `harvest_signals`. They are also *predictable*: Kafka coordinates are
/// `{topic}:{partition}:{offset}`. A caller who lands one first makes the broker's own
/// delivery read as an idempotent replay. That delivery is then acknowledged without
/// ever dispatching its payload.
///
/// An answer route stores its keys under `agent_answer:` (issue #2972). So this refuses that prefix
/// too. Otherwise a forger could claim the key of an answer before the answer lands. The answer
/// routes build their stored key after this check, so they never meet it.
///
/// Returns `Some(400)` when the key is reserved, `None` when it is fine. Uses
/// the core predicate and message so every path refuses identically.
#[must_use]
pub fn reject_reserved_idempotency_key(key: &str) -> Option<axum::response::Response> {
    use axum::response::IntoResponse as _;
    if !autumn_harvest::start_idempotency::is_reserved_key(key) {
        return super::reserved_names::reject_agent_answer_key(key);
    }
    Some(
        (
            axum::http::StatusCode::BAD_REQUEST,
            Json(serde_json::json!({
                "error": autumn_harvest::start_idempotency::reserved_key_message()
            })),
        )
            .into_response(),
    )
}

/// Extract the `Idempotency-Key` HEADER value, applying the same trim/empty/length-cap rules as the
/// body field via [`validate_start_idempotency_key`]. `Err` is a `400` (invalid UTF-8, empty, or
/// over-long); `Ok(None)` = header absent. Independent of the request body, so it is usable even
/// when the JSON body failed to deserialize.
#[allow(clippy::result_large_err)]
pub fn extract_start_idempotency_header_key(
    headers: &axum::http::HeaderMap,
) -> Result<Option<String>, axum::response::Response> {
    use axum::response::IntoResponse as _;
    let raw = match headers.get(HEADER_IDEMPOTENCY_KEY) {
        Some(hv) => match hv.to_str() {
            Ok(s) => Some(s.to_string()),
            Err(_) => {
                return Err((
                    axum::http::StatusCode::BAD_REQUEST,
                    Json(serde_json::json!({
                        "error": "Idempotency-Key header must be valid UTF-8"
                    })),
                )
                    .into_response());
            }
        },
        None => None,
    };
    // The HEADER is always caller-supplied: a connector strips it before
    // delegating, so it can never carry an engine-derived key.
    validate_start_idempotency_key(raw, false)
}

/// Read-only committed-replay dedup probe.
///
/// On `shard`, look up a live idempotency claim for `(workflow_name, key)`. On a hit,
/// load the claimed execution and return a `200` no-op response. A hit also writes a
/// best-effort dedup audit row. Returns `None` on a miss, a vanished row
/// (retention-deleted in the gap), or any read error. The caller then falls through to
/// the fresh-start path, or to the extractor rejection for a malformed body.
///
/// Standard idempotency-key semantics apply. A hit returns the original execution verbatim, and the
/// retry's body is irrelevant. Body-mismatch detection is out of scope.
#[allow(clippy::too_many_arguments)]
pub(super) async fn probe_committed_start_replay(
    api_state: &HarvestApiState,
    workflow_name: &str,
    key: &str,
    shard: ShardId,
    actor: &str,
    source: &str,
    request_id: Option<&str>,
    route: &'static str,
    // `report_shard`: shard to echo on the replay response. `Some` only when the *retry* carried an
    // explicit placement, so an unpinned keyed replay omits the shard.
    report_shard: Option<i32>,
    // The verified tenant of the caller. A claim on a run of another tenant is a miss, so the
    // engine refuses the start.
    tenant: Option<&str>,
) -> Option<axum::response::Response> {
    use axum::response::IntoResponse as _;
    let pool = api_state.storage_pool().ok()?;
    // A PINNED probe must never fall back to the default shard's pool. `pool_for`
    // does exactly that when the requested shard has no pool of its own. That is a
    // real state during a shard-add rollout or removal. A same-name/key claim on the
    // DEFAULT database would then be returned as a successful replay. It would be
    // echoed as belonging to the requested residency shard. That is the same silent
    // breach `db_conn_for_pinned_shard` closes on the fresh-start path. Returning
    // `None` here is a probe MISS. The caller falls through to that fresh pinned
    // path and fails closed with a `503` rather than inventing a replay.
    let probe_pool = if report_shard.is_some() {
        pool.exact_pool_for(shard)?
    } else {
        pool.pool_for(shard)
    };
    let mut probe_conn = acquire_conn(probe_pool).await.ok()?;
    let window_secs = api_state.start_idempotency_window().as_secs_f64();
    let claim_exec_id = autumn_harvest::start_idempotency::lookup_live_start_idempotency_claim(
        &mut probe_conn,
        workflow_name,
        key,
        window_secs,
    )
    .await
    .ok()??;
    // `lookup_live_start_idempotency_claim` JOINs to the execution row, so a
    // `Some` claim implies the row existed at lookup time. Re-read its identity
    // for the no-op response; if it vanished or the read errors, return `None`
    // so the caller re-reserves / reclaims as needed.
    let (dup_workflow_id, dup_state, dup_tenant) = harvest_workflow_executions::table
        .filter(harvest_workflow_executions::id.eq(claim_exec_id.as_uuid()))
        .select((
            harvest_workflow_executions::workflow_id,
            harvest_workflow_executions::state,
            harvest_workflow_executions::tenant,
        ))
        .first::<(String, String, Option<String>)>(&mut probe_conn)
        .await
        .optional()
        .ok()??;
    // The shared tenant rule of both backends. The SQLite probe reads it too.
    if autumn_harvest::tenant::crosses_tenant(tenant, dup_tenant.as_deref()) {
        return None;
    }
    // Best-effort dedup audit. This is an intentional asymmetry with the fresh-start
    // arm's 503-on-audit-failure. The original start was already audited when it
    // created the run. So a failed audit here is a no-op read and never fails the reply.
    let exec_id_str = claim_exec_id.to_string();
    let ar = NewAuditRecord {
        actor,
        operation: OP_WORKFLOW_START,
        target_type: TARGET_WORKFLOW,
        target_id: Some(exec_id_str.as_str()),
        route_or_command: route,
        request_id,
        idempotency_key: Some(key),
        status: STATUS_SUCCEEDED,
        error_summary: None,
        shard_id: Some(shard.as_i32()),
        source,
    };
    let _ = audit::insert_audit(&mut probe_conn, &ar).await;
    Some(
        (
            axum::http::StatusCode::OK,
            Json(StartWorkflowResponse {
                execution_id: claim_exec_id.to_string(),
                workflow_name: workflow_name.to_string(),
                workflow_id: dup_workflow_id,
                state: dup_state,
                started_fresh: Some(false),
                deduplicated: Some(true),
                shard_id: report_shard,
            }),
        )
            .into_response(),
    )
}

/// Read-only committed-replay probe for `signal-with-start` (keyed requests only).
///
/// INVARIANT: a retry of an already-committed keyed signal-with-start replays to its documented
/// `200 signal_delivered: false` no-op. It does so BEFORE any fresh-start-only validation runs: the
/// signal-payload schema gate, the `start_input` schema gate, and the cap. Otherwise a schema or
/// cap tightened between the original delivery and the retry would wrongly reject a retry that
/// creates no new work. This mirrors the plain `start_workflow` probe and the plain signal route.
///
/// This probe runs only when an `idempotency_key` is present. On a miss the caller falls
/// through to the untouched authoritative in-lock path. That path reserves the
/// exactly-once row and remains the source of truth for the concurrent-first-delivery
/// race. This probe never starts, attaches, or enqueues anything. It is a read-only fast
/// path.
///
/// It fans out across shards with the SAME `lookup_idempotent_signal_dedupe` that the
/// in-lock authoritative dedup uses, so the two can never drift. On the first hit it
/// writes a best-effort SUCCEEDED audit and returns the documented `200` response. The
/// audit is an intentional asymmetry with the fresh-start arm's 503-on-audit-failure. The
/// original start was already audited, so a failed dedup audit is a no-op read that never
/// fails the reply.
#[allow(clippy::too_many_arguments)]
pub(super) async fn probe_committed_sws_replay(
    api_state: &HarvestApiState,
    workflow_name: &str,
    workflow_id: &str,
    key: &str,
    actor: &str,
    source: &str,
    request_id: Option<&str>,
    route: &'static str,
) -> Option<axum::response::Response> {
    use axum::response::IntoResponse as _;
    let pool = api_state.storage_pool().ok()?;
    // Fail CLOSED on an inconclusive shard error (three-state: hit / clean-miss / inconclusive). A
    // transient conn-acquire or lookup failure on the shard that owns a committed key must NOT
    // masquerade as a dedup miss. That would fall through to fresh-start validation, which could
    // reject a committed replay. The core invariant of this probe forbids that: tightened
    // validation never rejects a committed replay. This is deliberately MORE
    // conservative than the plain-start probe, which swallows the error. (a) The sibling
    // `found_shard` scan in this handler already fails closed (503) on the same error class. (b)
    // Failing closed keeps the never-reject invariant under a transient owning-shard error. A keyed
    // client retries a 503 idempotently. Keep scanning the remaining shards first, because a later
    // shard may hold the hit. Return 503 only when the whole fan-out found no hit at all.
    let mut had_error = false;
    for (shard, shard_pool) in pool.iter_shards() {
        let Ok(mut probe_conn) = acquire_conn(shard_pool).await else {
            had_error = true;
            continue;
        };
        let existing = match autumn_harvest::execution::lookup_idempotent_signal_dedupe(
            &mut probe_conn,
            workflow_name,
            workflow_id,
            key,
        )
        .await
        {
            Ok(Some(existing)) => existing,
            Ok(None) => continue,
            Err(_) => {
                had_error = true;
                continue;
            }
        };
        let outcome = SignalWithStartOutcome {
            exec_id: ExecutionId::from_uuid(existing.id),
            workflow_name: existing.workflow_name,
            workflow_id: existing.workflow_id,
            state: existing.state,
            started_fresh: false,
            signal_delivered: false,
        };
        let exec_id_str = outcome.exec_id.to_string();
        let ar = NewAuditRecord {
            actor,
            operation: OP_WORKFLOW_SIGNAL_WITH_START,
            target_type: TARGET_WORKFLOW,
            target_id: Some(exec_id_str.as_str()),
            route_or_command: route,
            request_id,
            idempotency_key: Some(key),
            status: STATUS_SUCCEEDED,
            error_summary: None,
            shard_id: Some(shard.as_i32()),
            source,
        };
        let _ = audit::insert_audit(&mut probe_conn, &ar).await;
        return Some(
            (
                axum::http::StatusCode::OK,
                Json(SignalWithStartResponse::from_outcome(outcome)),
            )
                .into_response(),
        );
    }
    // No hit. If any shard was inconclusive (conn/lookup error), fail closed with
    // a 503 rather than let a committed replay fall through to (possibly tightened)
    // fresh-start validation. A clean all-shard miss returns `None` so the caller
    // runs the authoritative in-lock path.
    if had_error {
        return Some(
            AutumnError::service_unavailable_msg(
                "signal-with-start committed-replay probe: shard lookup failed; retry",
            )
            .into_response(),
        );
    }
    None
}

/// Read-only committed-replay probe for `update-with-start` (keyed requests only).
///
/// INVARIANT (mirrors [`probe_committed_sws_replay`]): a retry of an already-committed keyed
/// update-with-start replays to its cached admission. It does so BEFORE any fresh-start-only
/// validation runs: the `start_input` schema gate, the update-arg schema gate, and the semantic
/// validator. Otherwise a tightened schema, or a validator that would now reject the same args,
/// would wrongly reject a retry that admits no new update. Keyed-only. A miss falls through to the
/// authoritative in-lock path.
///
/// Unlike the signal probe it returns the resolved [`UpdateWithStartOutcome`], not a full response.
/// The outcome then flows through the handler's existing `Ok` arm. That arm polls for the cached
/// update result under `wait_for_stage = "completed"` and writes the SUCCEEDED audit. So a
/// committed replay gets the SAME behavior as a fresh admission. `update_admitted: false` marks the
/// cache hit.
///
/// Three-state result. `Ok(Some(outcome))` is a committed-replay HIT and flows through the
/// handler's `Ok` arm. `Ok(None)` is a genuine clean all-shard MISS and falls through to the
/// authoritative in-lock path. `Err(resp)` is an INCONCLUSIVE shard error and fails closed with a
/// 503.
///
/// Failing closed on a transient conn/lookup error is deliberately MORE conservative than the
/// plain-start probe, which swallows it. (a) The sibling `found_shard` scan in this handler already
/// fails closed (503) on the same error class. (b) Failing closed keeps the core invariant of this
/// probe under a transient owning-shard error: tightened validation never rejects a committed
/// replay. A keyed client retries a 503 idempotently.
#[allow(clippy::result_large_err)]
pub(super) async fn probe_committed_uws_replay(
    api_state: &HarvestApiState,
    workflow_name: &str,
    workflow_id: &str,
    update_id: UpdateId,
) -> Result<Option<UpdateWithStartOutcome>, axum::response::Response> {
    use axum::response::IntoResponse as _;
    let Ok(pool) = api_state.storage_pool() else {
        // No storage pool at all → clean miss; the handler's own `storage_pool()`
        // call fails closed for genuinely-fresh work.
        return Ok(None);
    };
    let mut had_error = false;
    for (_shard, shard_pool) in pool.iter_shards() {
        let Ok(mut probe_conn) = acquire_conn(shard_pool).await else {
            had_error = true;
            continue;
        };
        let row = match autumn_harvest::execution::lookup_idempotent_update_dedupe(
            &mut probe_conn,
            workflow_name,
            workflow_id,
            &update_id,
        )
        .await
        {
            Ok(Some(row)) => row,
            Ok(None) => continue,
            Err(_) => {
                had_error = true;
                continue;
            }
        };
        return Ok(Some(UpdateWithStartOutcome {
            exec_id: row.exec_id,
            workflow_name: row.workflow_name,
            workflow_id: row.workflow_id,
            state: row.state,
            started_fresh: false,
            update_id,
            update_admitted: false,
        }));
    }
    // No hit. If any shard was inconclusive (conn/lookup error), fail closed with a
    // 503 rather than let a committed replay fall through to (possibly tightened)
    // fresh-start validation. A clean all-shard miss returns `Ok(None)` so the
    // caller runs the authoritative in-lock path.
    if had_error {
        return Err(AutumnError::service_unavailable_msg(
            "update-with-start committed-replay probe: shard lookup failed; retry",
        )
        .into_response());
    }
    Ok(None)
}

/// Handle a `start_workflow` request whose JSON body failed to deserialize.
///
/// axum rejects a malformed `Json<T>` body before the handler runs. A retry may carry its
/// exactly-once key in the `Idempotency-Key` HEADER, and its body is irrelevant on a committed-key
/// hit. Such a retry must still return the advertised `200` no-op rather than the extractor's
/// `400`/`422`.
///
/// With a valid header key, the probe reads the committed claim routed by the KEY. The body is
/// unparsed, so `workflow_id` is unknown and the `workflow_id`-aware routing rule cannot apply
/// here. The call site documents that residual. On a hit the function returns the `200` no-op. On a
/// miss or with no header key, it returns the exact axum rejection. An over-long or invalid-UTF-8
/// header key surfaces as its own `400`. So the malformed-body wire response is exactly what axum
/// produces.
///
/// This fallback recognizes only the HEADER key. A key supplied only in the body `idempotency_key`
/// field cannot be recovered from an undeserializable body, because `JsonRejection` carries no raw
/// bytes. So by design a body-field key needs a structurally-valid body to be recognized on retry.
/// Use the `Idempotency-Key` header for body-independent replay recognition. See the no-header-key
/// arm below and docs/getting-started/06-idempotency.md.
pub(super) async fn handle_malformed_start_body(
    api_state: &HarvestApiState,
    workflow_name: &str,
    headers: &axum::http::HeaderMap,
    rejection: JsonRejection,
    tenant: Option<&str>,
) -> axum::response::Response {
    use axum::response::IntoResponse as _;
    let header_key = match extract_start_idempotency_header_key(headers) {
        Ok(k) => k,
        Err(resp) => return resp,
    };
    let Some(key) = header_key else {
        // No header key → the exact axum rejection.
        //
        // NOTE: this fallback probes the HEADER key ONLY. A key supplied solely in the body
        // `idempotency_key` field is NOT recovered here. `JsonRejection` does not carry the raw
        // request bytes. Reading that field would mean dropping the clean `Result<Json,
        // JsonRejection>` extractor for raw-byte parsing. It would also mean replicating axum's
        // exact per-variant rejection responses to keep the no-key wire behavior exact. The
        // `Idempotency-Key` header is the body-independent mechanism. See
        // docs/getting-started/06-idempotency.md.
        return rejection.into_response();
    };
    let Ok(runtime) = api_state.runtime() else {
        // Runtime not installed → surface the body error unchanged; the probe cannot route without
        // the router.
        return rejection.into_response();
    };
    // NOTE (residual): route the probe by the KEY only. The body is unparsed, so `workflow_id` is
    // unknown. So the explicit-`workflow_id` → route-by-`workflow_id` rule (see the shard
    // resolution at the main call site) cannot apply here. Suppose the ORIGINAL delivery supplied
    // an explicit `workflow_id`. It was then routed to, and claimed on, the `workflow_id`-derived
    // shard. This key-routed fallback does not find that committed replay, so it still returns the
    // extractor rejection. This is safe: never a false dedup, never a duplicate run. It is also
    // narrow. The common header-key usage omits `workflow_id` (auto-generated), which routes by the
    // key and IS found. A well-behaved client sends a consistent valid body on retries.
    //
    // The shared start rule routes a keyed start with no `workflow_id` by the key. The probe drops
    // the id that the rule mints, because no run starts here.
    let Ok(plan) = plan_start_shard(
        &runtime.router,
        &StartPlacementInput {
            workflow_name,
            workflow_id: None,
            idempotency_key: Some(&key),
            placement: &ShardPlacement::Auto,
        },
    ) else {
        return rejection.into_response();
    };
    let shard = plan.shard;
    let (actor, source, request_id) = audit_context(headers, api_state);
    let route = "POST /workflows/{workflow_name}/start";
    if let Some(resp) = probe_committed_start_replay(
        api_state,
        workflow_name,
        &key,
        shard,
        &actor,
        &source,
        request_id.as_deref(),
        route,
        // The body did not parse, so no placement can be read from it.
        None,
        tenant,
    )
    .await
    {
        return resp;
    }
    rejection.into_response()
}

#[cfg(test)]
mod reserved_idempotency_key_tests {
    use super::*;

    /// The plugin's HTTP-shaped validator must refuse an engine-derived key. Otherwise a caller can
    /// squat it, and the broker's own delivery is acked as an idempotent replay that never
    /// dispatches.
    #[test]
    fn the_start_route_validator_refuses_a_derived_key() {
        let derived = "conn:L6:orders:L0::L10:orders:0:7".to_string();
        let resp = validate_start_idempotency_key(Some(derived), false)
            .expect_err("a caller must not be able to claim an engine-derived key");
        assert_eq!(resp.status(), axum::http::StatusCode::BAD_REQUEST);
    }

    /// One predicate, one message: the HTTP paths and the core validator must
    /// refuse identically, so a caller cannot find a path that still accepts.
    #[test]
    fn the_reject_helper_agrees_with_the_core_predicate() {
        for key in [
            "conn:",
            "conn:L6:orders:L0::L10:orders:0:7",
            "  conn:leading-space-is-trimmed",
        ] {
            assert!(
                autumn_harvest::start_idempotency::is_reserved_key(key),
                "{key} must read as reserved"
            );
            let resp = reject_reserved_idempotency_key(key.trim())
                .expect("a reserved key must be refused");
            assert_eq!(resp.status(), axum::http::StatusCode::BAD_REQUEST);
        }
        // And must not over-reject: these cannot alias a derived key.
        for ok in [
            "CONN:x",
            "conn",
            "connector",
            "xconn:y",
            "normal-key",
            "AGENT_ANSWER:x",
            "agent_answers:x",
        ] {
            assert!(
                reject_reserved_idempotency_key(ok).is_none(),
                "{ok} must be accepted"
            );
        }
    }

    /// The exemption exists so the connector's own dispatch, which delegates
    /// through this handler, passes the guard against key squatting. A request
    /// body must not reach it. `engine_derived_idempotency_key` is
    /// `#[serde(skip)]`, so JSON that carries it still deserializes to `false`
    /// and the key is refused.
    #[test]
    fn the_engine_exemption_cannot_be_claimed_from_the_request_body() {
        let derived = "conn:L6:orders:L0::L10:orders:0:7";
        let body = serde_json::json!({
            "workflow_id": "wf-1",
            "input": {},
            "idempotency_key": derived,
            // A caller trying to opt itself into the exemption.
            "engine_derived_idempotency_key": true,
        });
        let request: StartWorkflowRequest =
            serde_json::from_value(body).expect("body must still deserialize");
        assert!(
            !request.engine_derived_idempotency_key,
            "a caller must not be able to set the engine exemption"
        );
        assert!(
            validate_start_idempotency_key(
                request.idempotency_key.clone(),
                request.engine_derived_idempotency_key,
            )
            .is_err(),
            "the derived key must still be refused for this caller"
        );
        // And the exemption does admit the key when the engine sets it.
        assert!(
            validate_start_idempotency_key(Some(derived.to_string()), true).is_ok(),
            "the connector's own dispatch must not be refused"
        );
    }

    /// An answer route stores its keys under `agent_answer:` (issue #2972). Every generic path that
    /// refuses `conn:` refuses that prefix too, and the engine exemption does not admit it.
    #[test]
    fn an_answer_route_key_is_refused_on_every_start_path() {
        let key = "agent_answer:20:tool_approval:0:0:c1:k";
        for allow_engine_derived in [false, true] {
            let resp = validate_start_idempotency_key(Some(key.to_string()), allow_engine_derived)
                .expect_err("a caller must not claim the key of an answer");
            assert_eq!(resp.status(), axum::http::StatusCode::BAD_REQUEST);
        }
        let resp = reject_reserved_idempotency_key("  agent_answer:x").expect("refused");
        assert_eq!(resp.status(), axum::http::StatusCode::BAD_REQUEST);
        // The engine predicate keeps its own scope: embedder calls stay open.
        assert!(!autumn_harvest::start_idempotency::is_reserved_key(key));
    }

    /// The length cap must still win where it applies, so this guard does not reorder the existing
    /// rejections.
    #[test]
    fn the_existing_empty_and_length_rejections_still_apply() {
        assert!(validate_start_idempotency_key(Some("   ".to_string()), false).is_err());
        assert!(validate_start_idempotency_key(Some("x".repeat(513)), false).is_err());
        assert_eq!(
            validate_start_idempotency_key(Some("  fine  ".to_string()), false)
                .expect("a normal key is accepted"),
            Some("fine".to_string()),
        );
        assert_eq!(
            validate_start_idempotency_key(None, false).expect("no key"),
            None
        );
    }
}
