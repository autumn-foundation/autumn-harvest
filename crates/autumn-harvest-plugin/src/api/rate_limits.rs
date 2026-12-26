//! Rate limit and rate limit pacing override routes.

use super::audit_list::audit_context;
use super::db_access::acquire_conn;
use super::errors::map_error;
use super::state::HarvestApiState;
use super::throttle_pacing::{
    audit_rejected_pacing_override, finish_pacing_override_write, reject_pacing_override,
};
use super::workflow_bodies::BasicAck;
use autumn_harvest::audit::{
    self, OP_RATE_LIMIT_PACING_OVERRIDE_CLEAR, OP_RATE_LIMIT_PACING_OVERRIDE_SET, STATUS_FAILED,
    STATUS_SUCCEEDED, TARGET_RATE_LIMIT,
};
use autumn_harvest::error::database_error;
use autumn_harvest::models::{NewAuditRecord, RateLimitBucket};
use autumn_harvest::queue;
use autumn_web::error::AutumnError;
use autumn_web::reexports::axum;
use axum::extract::Path;
use axum::extract::rejection::JsonRejection;
use axum::response::IntoResponse;
use axum::{Extension, Json};
use diesel::{QueryDsl, SelectableHelper};
use diesel_async::RunQueryDsl;
use jiff_diesel::ToDiesel;
use serde::{Deserialize, Serialize};

pub(super) async fn list_rate_limits(
    Extension(api_state): Extension<HarvestApiState>,
) -> Result<Json<Vec<RateLimitBucketView>>, AutumnError> {
    use autumn_harvest::schema::harvest_rate_limit_buckets::dsl::harvest_rate_limit_buckets;

    let pool = api_state.storage_pool().map_err(map_error)?;
    // Every shard below is reached before this count is used: a connection or query error bails out
    // via `?` first. So this is exactly the reachable-shard count `build_rate_limit_bucket_view`
    // needs to spot a key that is missing a row on some shard.
    let shard_count = pool.iter_shards().count();

    // Aggregate across all shards so operators see every configured key. `set_rate_limit` writes
    // rate-limit config to all shards. A TTL'd pacing override can still diverge across shards
    // after a partial write or an outage recovery. Collect EVERY shard's row per key, not just a
    // single "representative" pick. Cross-shard override disagreement is then detected, not
    // silently hidden behind whichever shard's row happened to be kept.
    let mut per_key: std::collections::BTreeMap<String, Vec<RateLimitBucket>> =
        std::collections::BTreeMap::new();

    for (_shard, shard_pool) in pool.iter_shards() {
        let mut conn = acquire_conn(shard_pool).await?;
        let buckets = harvest_rate_limit_buckets
            .select(RateLimitBucket::as_select())
            .load::<RateLimitBucket>(&mut conn)
            .await
            .map_err(database_error)
            .map_err(map_error)?;
        for b in buckets {
            per_key.entry(b.key.clone()).or_default().push(b);
        }
    }

    let now = jiff::Timestamp::now();
    Ok(Json(
        per_key
            .into_values()
            .map(|rows| build_rate_limit_bucket_view(&rows, shard_count, now))
            .collect(),
    ))
}

/// Merges one key's per-shard `RateLimitBucket` rows into a single [`RateLimitBucketView`],
/// reporting cross-shard override disagreement alongside the worst-case (lowest-tokens)
/// representative-row selection.
///
/// `shard_count` is the number of reachable shards queried by [`list_rate_limits`]. It can exceed
/// `rows.len()`. A shard with no row for this key has not lazily created its bucket yet.
///
/// That shard is not "no policy". It carries an un-overridden baseline policy, not yet
/// materialized. It will diverge from an active override on a sibling shard the moment it
/// materializes. Each such shard counts as one inactive entry toward disagreement, the same as an
/// explicit inactive row would.
///
/// # Panics
///
/// Never in practice. `rows` is always non-empty here. It comes from the `BTreeMap<String,
/// Vec<RateLimitBucket>>` entries in [`list_rate_limits`], which only inserts a key with at least
/// one row.
fn build_rate_limit_bucket_view(
    rows: &[RateLimitBucket],
    shard_count: usize,
    now: jiff::Timestamp,
) -> RateLimitBucketView {
    let mut effective_per_shard: Vec<queue::EffectiveRateLimit> = rows
        .iter()
        .map(|b| {
            queue::resolve_effective_rate_limit(
                b.refill_rate,
                b.burst,
                b.override_refill_rate,
                b.override_burst,
                b.override_expires_at,
                now,
            )
        })
        .collect();
    let missing_shards = shard_count.saturating_sub(rows.len());
    // `refill_rate`/`burst` here are placeholders, never real values. They
    // are safe: `pacing_shards_disagree` compares values only across
    // `override_active` entries, and this entry is always inactive.
    let no_row_yet = queue::EffectiveRateLimit {
        refill_rate: 0.0,
        burst: 0.0,
        override_active: false,
    };
    effective_per_shard.extend(std::iter::repeat_n(no_row_yet, missing_shards));
    let disagreement = queue::pacing_shards_disagree(&effective_per_shard);

    // Representative row: prefer an ACTIVE override row whenever any shard has one. An operator
    // scans this list for "which keys are currently overridden right now?". That operator must
    // never silently miss one because a *different*, non-overridden shard has fewer tokens. This
    // mirrors the active-override preference of `get_start_throttle_pacing_override`. Among a
    // homogeneous set (all active, or all inactive), keep the worst-case (lowest tokens) heuristic.
    // Operators then still see the most depleted shard rather than an optimistically full one.
    let is_active =
        |b: &RateLimitBucket| b.override_expires_at.is_some_and(|expires| expires > now);
    #[expect(clippy::expect_used, reason = "callers pass a non-empty `rows`")]
    let representative = rows
        .iter()
        .filter(|b| is_active(b))
        .min_by(|a, b| a.tokens.total_cmp(&b.tokens))
        .or_else(|| rows.iter().min_by(|a, b| a.tokens.total_cmp(&b.tokens)))
        .expect("rows is always non-empty (see fn docs)");

    RateLimitBucketView {
        shard_disagreement: disagreement,
        ..RateLimitBucketView::from(representative.clone())
    }
}

#[derive(Debug, Deserialize)]
pub struct SetRateLimitRequest {
    pub refill_rate: f64,
    pub burst: f64,
}

pub(super) async fn set_rate_limit(
    Extension(api_state): Extension<HarvestApiState>,
    headers: axum::http::HeaderMap,
    Path(key_param): Path<String>,
    Json(request): Json<SetRateLimitRequest>,
) -> Result<Json<BasicAck>, AutumnError> {
    if request.refill_rate <= 0.0 {
        return Err(AutumnError::bad_request_msg(
            "refill_rate must be greater than zero",
        ));
    }
    if request.burst < 1.0 {
        return Err(AutumnError::bad_request_msg("burst must be at least 1.0"));
    }

    let (actor, source, request_id) = audit_context(&headers, &api_state);
    let route = "POST /admin/rate-limits/{key}";

    let pool = api_state.storage_pool().map_err(map_error)?;

    // `baseline_set_at` marks this bucket as carrying a PERMANENT operator baseline, which exempts
    // it from the idle-bucket GC. This route validates nothing against the registry. An operator
    // can target a per-tenant `dyn-rate:`/`start-throttle:` key, for example to clamp a noisy
    // tenant. A GC of such a row would silently revert the clamp to the code-declared rate the next
    // time that tenant appeared. The sweep likewise refuses to collect a bucket under a live TTL'd
    // pacing override. A background pass never destroys deliberate operator intent.
    let upsert_sql = "INSERT INTO harvest_rate_limit_buckets \
         (key, refill_rate, burst, tokens, last_refilled_at, created_at, updated_at, baseline_set_at) \
         VALUES ($1, $2, $3, $3, NOW(), NOW(), NOW(), NOW()) \
         ON CONFLICT (key) DO UPDATE \
         SET refill_rate = EXCLUDED.refill_rate, \
             burst = EXCLUDED.burst, \
             tokens = LEAST(EXCLUDED.burst, harvest_rate_limit_buckets.tokens), \
             last_refilled_at = NOW(), \
             updated_at = NOW(), \
             baseline_set_at = NOW()";

    // Fail fast on any shard error: an emergency throttle must be applied to the
    // entire fleet.  A partial write would leave some shards with the old bucket
    // while operators believe the limit is active everywhere.
    let mut shard_error: Option<String> = None;

    for (_shard, shard_pool) in pool.iter_shards() {
        match acquire_conn(shard_pool).await {
            Ok(mut conn) => {
                if let Err(e) = diesel::sql_query(upsert_sql)
                    .bind::<diesel::sql_types::Text, _>(&key_param)
                    .bind::<diesel::sql_types::Double, _>(request.refill_rate)
                    .bind::<diesel::sql_types::Double, _>(request.burst)
                    .execute(&mut conn)
                    .await
                {
                    tracing::warn!(key = %key_param, error = %e, "rate-limit upsert failed on shard");
                    if shard_error.is_none() {
                        shard_error = Some(e.to_string());
                    }
                }
            }
            Err(e) => {
                tracing::warn!(key = %key_param, error = %e, "failed to acquire shard connection for rate-limit upsert");
                if shard_error.is_none() {
                    shard_error = Some(format!("shard connection unavailable: {e}"));
                }
            }
        }
    }

    let mut audit_conn = acquire_conn(pool.default_pool()).await?;
    let (status, err_summary) = shard_error
        .as_ref()
        .map_or((STATUS_SUCCEEDED, None), |err_str| {
            (STATUS_FAILED, Some(err_str.as_str()))
        });
    let ar = NewAuditRecord {
        actor: &actor,
        operation: "rate_limit_override",
        target_type: "rate_limit",
        target_id: Some(&key_param),
        route_or_command: route,
        request_id: request_id.as_deref(),
        idempotency_key: None,
        status,
        error_summary: err_summary,
        shard_id: None,
        source: &source,
    };
    let _ = audit::insert_audit(&mut audit_conn, &ar).await;

    if let Some(err_str) = shard_error {
        return Err(AutumnError::service_unavailable_msg(format!(
            "rate-limit override not fully applied — shard error: {err_str}"
        )));
    }
    Ok(Json(BasicAck { ok: true }))
}

// ── TTL'd Pacing Overrides (rate limits + start throttles) ─────
//
// A temporary, self-expiring layer on top of an already-*declared* rate
// limit or start throttle. The legacy `POST /admin/rate-limits/{key}` above
// permanently rewrites a bucket's baseline. These routes never touch
// `refill_rate`/`burst`, only the additive `override_*` columns. They need no
// worker restart: every claim and dispatch reads the effective-value SQL in
// `queue::effective_refill_rate_expr`/`effective_burst_expr` fresh. They need
// no operator action to revert: a plain `override_expires_at > NOW()` check
// expires them.

/// Validates a pacing-override TTL and computes its absolute expiry.
///
/// `ttl_secs` must be non-zero, because an override with no lifetime is
/// meaningless. Use the permanent `POST /admin/rate-limits/{key}` route for a
/// durable change. It must not exceed [`queue::MAX_PACING_OVERRIDE_TTL_SECS`].
/// That server-side ceiling stops a forgotten override from silently outliving
/// the incident it was meant to mitigate.
pub fn pacing_override_expiry(ttl_secs: u64) -> Result<jiff::Timestamp, AutumnError> {
    if ttl_secs == 0 {
        return Err(AutumnError::bad_request_msg(
            "ttl_secs must be greater than zero",
        ));
    }
    let max = u64::try_from(queue::MAX_PACING_OVERRIDE_TTL_SECS).unwrap_or(u64::MAX);
    if ttl_secs > max {
        return Err(AutumnError::bad_request_msg(format!(
            "ttl_secs must not exceed the server cap of {max} seconds ({} hours)",
            max / 3600
        )));
    }
    let delta = jiff::SignedDuration::from_secs(i64::try_from(ttl_secs).unwrap_or(i64::MAX));
    let now = jiff::Timestamp::now();
    Ok(now.checked_add(delta).unwrap_or(now))
}

/// The answer to a pacing-override write that fans out over the shards.
///
/// Both backends use it, so the two cannot drift on a status or a field.
/// `response` is `None` when no shard took the write: that is a `503` with
/// `errors`. A write that some shard missed is a `207` with the override and
/// `shard_errors`, so an operator never reads it as done. Else it is a `200`.
pub fn pacing_override_reply(
    response: Option<PacingOverrideResponse>,
    shard_errors: &[String],
) -> axum::response::Response {
    match response {
        None => (
            axum::http::StatusCode::SERVICE_UNAVAILABLE,
            Json(serde_json::json!({ "errors": shard_errors })),
        )
            .into_response(),
        Some(response) if shard_errors.is_empty() => {
            (axum::http::StatusCode::OK, Json(response)).into_response()
        }
        Some(response) => (
            axum::http::StatusCode::MULTI_STATUS,
            Json(serde_json::json!({
                "override": response,
                "shard_errors": shard_errors,
            })),
        )
            .into_response(),
    }
}

/// Response body for the TTL'd pacing-override SET/CLEAR/GET routes.
///
/// `declared_*` is the baseline that `effective_*`/`override_active` are computed against. It MUST
/// be the persisted bucket row's own `refill_rate`/`burst` columns whenever a row exists. It is
/// never the registered `#[activity(rate_limit(...))]` / `#[workflow(throttle(...))]` policy passed
/// through unread. The two can diverge. The separate, permanent `POST /admin/rate-limits/{key}`
/// route can change a bucket's baseline columns independently. This override's upsert/clear SQL
/// deliberately never touches `refill_rate`/`burst`. The registry value would then yield an
/// `effective_*` that dispatch does not enforce. So every SET/CLEAR call site reads the row's
/// baseline back via the `RETURNING refill_rate, burst` clause of the shared SQL builders
/// ([`PersistedBaseline`]) and passes *that* here. It falls back to the live registry declaration
/// only when no reachable shard has a bucket row yet. A fresh bucket is always seeded at the
/// registry's declared value (see [`pacing_override_upsert_sql`]), so the two agree there.
/// `override_*` reports the raw override state just written (`None` after a clear).
/// `effective_*`/`override_active` mirror [`queue::resolve_effective_rate_limit`]: what dispatch
/// enforces right now, computed without a second query round-trip.
#[derive(Debug, Serialize)]
pub struct PacingOverrideResponse {
    key: String,
    declared_refill_rate: f64,
    declared_burst: f64,
    override_refill_rate: Option<f64>,
    override_burst: Option<f64>,
    override_active: bool,
    effective_refill_rate: f64,
    effective_burst: f64,
    expires_at: Option<jiff::Timestamp>,
}

impl PacingOverrideResponse {
    pub fn build(
        key: String,
        declared_refill_rate: f64,
        declared_burst: f64,
        override_refill_rate: Option<f64>,
        override_burst: Option<f64>,
        expires_at: Option<jiff::Timestamp>,
    ) -> Self {
        let effective = queue::resolve_effective_rate_limit(
            declared_refill_rate,
            declared_burst,
            override_refill_rate,
            override_burst,
            expires_at,
            jiff::Timestamp::now(),
        );
        Self {
            key,
            declared_refill_rate,
            declared_burst,
            override_refill_rate,
            override_burst,
            override_active: effective.override_active,
            effective_refill_rate: effective.refill_rate,
            effective_burst: effective.burst,
            expires_at,
        }
    }
}

/// Rate-limit bucket state surfaced by `GET /admin/rate-limits`. Every field of the raw
/// `RateLimitBucket` model is preserved **unchanged**:
/// `key`/`refill_rate`/`burst`/`tokens`/`last_refilled_at`/`created_at`/
/// `updated_at`/`override_refill_rate`/`override_burst`/`override_expires_at`. A consumer parsing
/// e.g. `entry["burst"]` keeps working. Four computed fields follow. `override_active`,
/// `effective_refill_rate` and `effective_burst` resolve what dispatch is actually enforcing right
/// now. `shard_disagreement` reports whether the fleet's shards disagree on that state.
///
/// This is purely additive on top of the raw `RateLimitBucket` shape; nothing is renamed or
/// removed.
#[derive(Debug, Clone, Serialize)]
pub struct RateLimitBucketView {
    key: String,
    refill_rate: f64,
    burst: f64,
    tokens: f64,
    last_refilled_at: jiff::Timestamp,
    created_at: jiff::Timestamp,
    updated_at: jiff::Timestamp,
    override_refill_rate: Option<f64>,
    override_burst: Option<f64>,
    override_expires_at: Option<jiff::Timestamp>,
    /// Whether `override_expires_at` is set and strictly in the future.
    override_active: bool,
    /// The refill rate actually enforced right now: the override's, when
    /// `override_active`, else the declared baseline `refill_rate`.
    effective_refill_rate: f64,
    /// The burst actually enforced right now: the override's, when
    /// `override_active`, else the declared baseline `burst`.
    effective_burst: f64,
    /// Whether the shards backing this key's rows disagree on override state or resolved effective
    /// pacing. `false` for a single-shard row on its own. Only [`build_rate_limit_bucket_view`]
    /// sets it `true`, because it has the multi-shard context that [`From<RateLimitBucket>`] lacks.
    /// When `true`, the other fields above still reflect a best-effort representative shard that
    /// prefers an active override. An operator should not treat them as authoritative for every
    /// shard.
    shard_disagreement: bool,
    /// When an operator last wrote this bucket's permanent baseline through `POST
    /// /admin/rate-limits/{key}`. Non-`null` also means the row is **exempt** from the idle
    /// rate-limit-bucket GC — the answer to "why has this bucket never been collected?".
    baseline_set_at: Option<jiff::Timestamp>,
    /// When the engine last (re-)registered this bucket. With `last_refilled_at` and `updated_at`
    /// this is the GC's idleness clock, so it is also the answer to "why has this bucket not been
    /// collected yet?".
    last_registered_at: Option<jiff::Timestamp>,
}

impl From<RateLimitBucket> for RateLimitBucketView {
    fn from(b: RateLimitBucket) -> Self {
        let effective = queue::resolve_effective_rate_limit(
            b.refill_rate,
            b.burst,
            b.override_refill_rate,
            b.override_burst,
            b.override_expires_at,
            jiff::Timestamp::now(),
        );
        Self {
            key: b.key,
            refill_rate: b.refill_rate,
            burst: b.burst,
            tokens: b.tokens,
            last_refilled_at: b.last_refilled_at,
            created_at: b.created_at,
            updated_at: b.updated_at,
            override_refill_rate: b.override_refill_rate,
            override_burst: b.override_burst,
            override_expires_at: b.override_expires_at,
            override_active: effective.override_active,
            effective_refill_rate: effective.refill_rate,
            effective_burst: effective.burst,
            shard_disagreement: false,
            baseline_set_at: b.baseline_set_at,
            last_registered_at: b.last_registered_at,
        }
    }
}

/// Builds the `INSERT... ON CONFLICT (key) DO UPDATE` statement that sets (or replaces) a bucket's
/// TTL'd pacing override.
///
/// **Settles the token bucket in the same statement that rewrites the
/// effective rate.** It must update `tokens` and `last_refilled_at` too.
/// [`queue::effective_available_tokens_expr`] re-rates the *entire* window
/// since the last refill at whichever rate is effective at the *next read*.
/// Suppose a write only flips the `override_*` columns. A bucket idle for hours
/// would then suddenly "accrue" hours' worth of tokens under a new, much higher
/// override rate. That phantom credit is bounded only by the newly set burst.
/// Settling first closes that gap. It computes the tokens genuinely accrued
/// under the OLD effective rate, caps them at the NEW effective burst, and
/// stamps `last_refilled_at = NOW()`. One atomic statement is safe here
/// (`UPDATE`/`INSERT ... ON CONFLICT`). Postgres evaluates every `SET`-clause
/// expression against the row's pre-update values. So the settle expression,
/// which still reads the OLD `override_*` columns, cannot race the
/// `override_*` columns that this statement overwrites. Mirrors the
/// settle-on-rewrite pattern of the legacy `set_rate_limit` handler.
///
/// On first-ever bucket creation (the `VALUES` branch, with no prior row to
/// settle from), `tokens` seeds at `COALESCE($5, $3)`. That is the override
/// burst set in this same call, else the declared baseline burst. So a bucket
/// created with a simultaneous override starts fully topped up under the
/// override's cap, not the (possibly lower or higher) declared one.
pub(super) fn pacing_override_upsert_sql() -> String {
    let effective_tokens = queue::effective_available_tokens_expr("harvest_rate_limit_buckets");
    format!(
        "INSERT INTO harvest_rate_limit_buckets \
         (key, refill_rate, burst, tokens, last_refilled_at, created_at, updated_at, \
          override_refill_rate, override_burst, override_expires_at) \
         VALUES ($1, $2, $3, COALESCE($5, $3), NOW(), NOW(), NOW(), $4, $5, $6) \
         ON CONFLICT (key) DO UPDATE \
         SET override_refill_rate = $4, \
             override_burst = $5, \
             override_expires_at = $6, \
             tokens = LEAST(COALESCE($5, harvest_rate_limit_buckets.burst), {effective_tokens}), \
             last_refilled_at = NOW(), \
             updated_at = NOW() \
         RETURNING refill_rate, burst"
    )
}

/// Row returned by the `RETURNING refill_rate, burst` clause on
/// [`pacing_override_upsert_sql`]/[`pacing_override_clear_sql`].
///
/// It holds the bucket's *persisted* baseline right after the write. The SET/CLEAR handlers pass it
/// to [`PacingOverrideResponse::build`] in place of the registry-declared value. The separate,
/// permanent `POST /admin/rate-limits/{key}` route can change these columns independently, and this
/// override's `ON CONFLICT`/`UPDATE` never touches them.
#[derive(diesel::QueryableByName)]
pub(super) struct PersistedBaseline {
    #[diesel(sql_type = diesel::sql_types::Double)]
    pub(super) refill_rate: f64,
    #[diesel(sql_type = diesel::sql_types::Double)]
    pub(super) burst: f64,
}

/// Builds the `UPDATE... WHERE key = $1` statement that clears a bucket's pacing override.
///
/// Settles the bucket for the same reason as [`pacing_override_upsert_sql`],
/// in the opposite direction. Suppose a high-refill-rate override is cleared on
/// an idle bucket without a settle. The *pre-clear* elapsed window is then
/// re-rated at the (usually much lower) declared baseline rate. That discards
/// tokens the bucket genuinely earned under the override, which held until this
/// statement runs. The settle expression still reads the OLD
/// (about-to-be-cleared) `override_*` columns, because Postgres evaluates every
/// `SET`-clause expression against pre-update values. Then the outer
/// `LEAST(harvest_rate_limit_buckets.burst, ...)` re-caps to the *post-clear*
/// declared burst, since the override may have granted a higher cap than the
/// baseline.
pub(super) fn pacing_override_clear_sql() -> String {
    let effective_tokens = queue::effective_available_tokens_expr("harvest_rate_limit_buckets");
    format!(
        "UPDATE harvest_rate_limit_buckets \
         SET override_refill_rate = NULL, override_burst = NULL, override_expires_at = NULL, \
             tokens = LEAST(harvest_rate_limit_buckets.burst, {effective_tokens}), \
             last_refilled_at = NOW(), \
             updated_at = NOW() \
         WHERE key = $1 \
         RETURNING refill_rate, burst"
    )
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RateLimitPacingOverrideRequest {
    pub refill_rate: Option<f64>,
    pub burst: Option<f64>,
    pub ttl_secs: u64,
}

/// `POST /admin/rate-limits/{activity_name}/override` — set (or replace) a TTL'd runtime pacing
/// override on top of a *declared* per-activity rate limit.
///
/// Each call **replaces** the whole override. A field omitted from this call
/// reverts to the declared baseline, even if a *previous* call had
/// overridden it. It is not merged forward with that earlier call.
///
/// `404` when `activity_name` is not a registered activity, or is registered but declares no rate
/// limit. `409` when the activity's rate limit is dynamically per-key (`rate_limit(key =...)`). A
/// pacing override targets one static bucket. It cannot disambiguate which resolved tenant key's
/// bucket to override. `400` on a non-finite/ non-positive `refill_rate`/`burst`, an omitted
/// `refill_rate`/`burst` pair, or a `ttl_secs` of zero or above the server cap.
#[allow(clippy::too_many_lines)]
pub(super) async fn set_rate_limit_pacing_override(
    headers: axum::http::HeaderMap,
    Extension(api_state): Extension<HarvestApiState>,
    Path(activity_name): Path<String>,
    body: Result<Json<RateLimitPacingOverrideRequest>, JsonRejection>,
) -> impl axum::response::IntoResponse {
    let pool = match api_state.storage_pool().map_err(map_error) {
        Ok(p) => p,
        Err(e) => return e.into_response(),
    };
    let (actor, source, request_id) = audit_context(&headers, &api_state);
    let route = "POST /admin/rate-limits/{activity_name}/override";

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
                OP_RATE_LIMIT_PACING_OVERRIDE_SET,
                TARGET_RATE_LIMIT,
                &activity_name,
                route,
                AutumnError::bad_request_msg(err_summary)
            );
        }
    };

    if let Some(rate) = request.refill_rate
        && (!rate.is_finite() || rate <= 0.0)
    {
        reject_pacing_override!(
            &pool,
            &actor,
            &source,
            request_id.as_deref(),
            OP_RATE_LIMIT_PACING_OVERRIDE_SET,
            TARGET_RATE_LIMIT,
            &activity_name,
            route,
            AutumnError::bad_request_msg("refill_rate must be a finite number greater than zero")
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
            OP_RATE_LIMIT_PACING_OVERRIDE_SET,
            TARGET_RATE_LIMIT,
            &activity_name,
            route,
            AutumnError::bad_request_msg("burst must be a finite number, at least 1.0")
        );
    }
    if request.refill_rate.is_none() && request.burst.is_none() {
        reject_pacing_override!(
            &pool,
            &actor,
            &source,
            request_id.as_deref(),
            OP_RATE_LIMIT_PACING_OVERRIDE_SET,
            TARGET_RATE_LIMIT,
            &activity_name,
            route,
            AutumnError::bad_request_msg("must override at least one of refill_rate or burst")
        );
    }
    let expires_at = match pacing_override_expiry(request.ttl_secs) {
        Ok(v) => v,
        Err(e) => reject_pacing_override!(
            &pool,
            &actor,
            &source,
            request_id.as_deref(),
            OP_RATE_LIMIT_PACING_OVERRIDE_SET,
            TARGET_RATE_LIMIT,
            &activity_name,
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
            OP_RATE_LIMIT_PACING_OVERRIDE_SET,
            TARGET_RATE_LIMIT,
            &activity_name,
            route,
            map_error(e)
        ),
    };
    let Some(activity) = runtime.registry().activities.get(&activity_name) else {
        reject_pacing_override!(
            &pool,
            &actor,
            &source,
            request_id.as_deref(),
            OP_RATE_LIMIT_PACING_OVERRIDE_SET,
            TARGET_RATE_LIMIT,
            &activity_name,
            route,
            AutumnError::not_found_msg(format!("activity '{activity_name}' is not registered"))
        );
    };
    let Some(declared_refill_rate) = activity.rate_limit_rps else {
        reject_pacing_override!(
            &pool,
            &actor,
            &source,
            request_id.as_deref(),
            OP_RATE_LIMIT_PACING_OVERRIDE_SET,
            TARGET_RATE_LIMIT,
            &activity_name,
            route,
            AutumnError::not_found_msg(format!(
                "activity '{activity_name}' has no declared rate limit; nothing to override"
            ))
        );
    };
    if let Some(expr) = activity.rate_limit_key_expr {
        reject_pacing_override!(
            &pool,
            &actor,
            &source,
            request_id.as_deref(),
            OP_RATE_LIMIT_PACING_OVERRIDE_SET,
            TARGET_RATE_LIMIT,
            &activity_name,
            route,
            AutumnError::bad_request_msg(format!(
                "activity '{activity_name}' uses a dynamic per-key rate limit \
                 (key expression '{expr}'); a pacing override targets a single \
                 static bucket and cannot be applied to a dynamically-keyed policy"
            ))
            .with_status(axum::http::StatusCode::CONFLICT)
        );
    }
    let declared_burst = activity.rate_limit_burst.unwrap_or(declared_refill_rate);
    let key: String = activity
        .rate_limit_key
        .map_or_else(|| activity_name.clone(), std::string::ToString::to_string);

    // Fan out over every shard the ROUTER knows about. Do not merely use every shard this process
    // holds a live pool for. See the identical comment in `set_start_throttle_pacing_override`.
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
            .bind::<diesel::sql_types::Nullable<diesel::sql_types::Double>, _>(request.refill_rate)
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
        OP_RATE_LIMIT_PACING_OVERRIDE_SET,
        TARGET_RATE_LIMIT,
        route,
        key,
        declared_refill_rate,
        declared_burst,
        request.refill_rate,
        request.burst,
        Some(expires_at),
        any_success,
        shard_errors,
        persisted_baseline,
    )
    .await
}

/// `DELETE /admin/rate-limits/{activity_name}/override` — clear a TTL'd runtime pacing override
/// before its TTL elapses.
///
/// Idempotent: clearing an activity with no active override still returns
/// `200` reporting the declared baseline (`override_active: false`). `404`/
/// `409` mirror [`set_rate_limit_pacing_override`]'s registry-lookup
/// validation.
#[allow(clippy::too_many_lines)]
pub(super) async fn clear_rate_limit_pacing_override(
    headers: axum::http::HeaderMap,
    Extension(api_state): Extension<HarvestApiState>,
    Path(activity_name): Path<String>,
) -> impl axum::response::IntoResponse {
    let pool = match api_state.storage_pool().map_err(map_error) {
        Ok(p) => p,
        Err(e) => return e.into_response(),
    };
    let (actor, source, request_id) = audit_context(&headers, &api_state);
    let route = "DELETE /admin/rate-limits/{activity_name}/override";

    let runtime = match api_state.runtime() {
        Ok(r) => r,
        Err(e) => reject_pacing_override!(
            &pool,
            &actor,
            &source,
            request_id.as_deref(),
            OP_RATE_LIMIT_PACING_OVERRIDE_CLEAR,
            TARGET_RATE_LIMIT,
            &activity_name,
            route,
            map_error(e)
        ),
    };
    let Some(activity) = runtime.registry().activities.get(&activity_name) else {
        reject_pacing_override!(
            &pool,
            &actor,
            &source,
            request_id.as_deref(),
            OP_RATE_LIMIT_PACING_OVERRIDE_CLEAR,
            TARGET_RATE_LIMIT,
            &activity_name,
            route,
            AutumnError::not_found_msg(format!("activity '{activity_name}' is not registered"))
        );
    };
    let Some(declared_refill_rate) = activity.rate_limit_rps else {
        reject_pacing_override!(
            &pool,
            &actor,
            &source,
            request_id.as_deref(),
            OP_RATE_LIMIT_PACING_OVERRIDE_CLEAR,
            TARGET_RATE_LIMIT,
            &activity_name,
            route,
            AutumnError::not_found_msg(format!(
                "activity '{activity_name}' has no declared rate limit; nothing to override"
            ))
        );
    };
    if let Some(expr) = activity.rate_limit_key_expr {
        reject_pacing_override!(
            &pool,
            &actor,
            &source,
            request_id.as_deref(),
            OP_RATE_LIMIT_PACING_OVERRIDE_CLEAR,
            TARGET_RATE_LIMIT,
            &activity_name,
            route,
            AutumnError::bad_request_msg(format!(
                "activity '{activity_name}' uses a dynamic per-key rate limit \
                 (key expression '{expr}'); a pacing override targets a single \
                 static bucket and cannot be applied to a dynamically-keyed policy"
            ))
            .with_status(axum::http::StatusCode::CONFLICT)
        );
    }
    let declared_burst = activity.rate_limit_burst.unwrap_or(declared_refill_rate);
    let key: String = activity
        .rate_limit_key
        .map_or_else(|| activity_name.clone(), std::string::ToString::to_string);

    // Fan out over every shard the ROUTER knows about. Do not merely use every shard this process
    // holds a live pool for. See the identical comment in `set_start_throttle_pacing_override`.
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
        OP_RATE_LIMIT_PACING_OVERRIDE_CLEAR,
        TARGET_RATE_LIMIT,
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

#[cfg(test)]
mod build_rate_limit_bucket_view_tests {
    use super::{RateLimitBucket, build_rate_limit_bucket_view};

    fn bucket(
        override_refill_rate: Option<f64>,
        override_burst: Option<f64>,
        override_expires_at: Option<jiff::Timestamp>,
    ) -> RateLimitBucket {
        let ts = autumn_harvest::time::utc_ymd_hms(2026, 7, 24, 12, 0, 0).unwrap();
        RateLimitBucket {
            key: "send_email".to_string(),
            refill_rate: 5.0,
            burst: 10.0,
            tokens: 3.0,
            last_refilled_at: ts,
            created_at: ts,
            updated_at: ts,
            override_refill_rate,
            override_burst,
            override_expires_at,
            last_registered_at: Some(ts),
            baseline_set_at: None,
        }
    }

    #[test]
    fn agrees_when_every_shard_has_a_row() {
        let now = jiff::Timestamp::now();
        let rows = [bucket(None, None, None)];
        let view = build_rate_limit_bucket_view(&rows, rows.len(), now);
        assert!(!view.shard_disagreement);
    }

    /// A shard with no row for this key has not lazily created its bucket yet. It will enforce the
    /// un-overridden baseline on its next dispatch -- a different effective rate than an active
    /// override on a sibling shard. `shard_count` above `rows.len()` must count as disagreement,
    /// the same as an explicit inactive row would.
    #[test]
    fn disagrees_when_a_shard_has_no_row_at_all() {
        let now = jiff::Timestamp::now();
        let expires = now + jiff::SignedDuration::from_secs(300);
        let rows = [bucket(Some(50.0), Some(100.0), Some(expires))];
        let shard_count = rows.len() + 1;
        let view = build_rate_limit_bucket_view(&rows, shard_count, now);
        assert!(
            view.shard_disagreement,
            "one shard has an active override, another has no row yet -- \
             those enforce different rates and must disagree"
        );
    }

    /// A missing shard must not manufacture a false positive. No override is
    /// active anywhere here, so the missing shard's future baseline agrees
    /// with the one row that already exists.
    #[test]
    fn agrees_when_a_shard_has_no_row_and_no_override_is_active() {
        let now = jiff::Timestamp::now();
        let rows = [bucket(None, None, None)];
        let shard_count = rows.len() + 1;
        let view = build_rate_limit_bucket_view(&rows, shard_count, now);
        assert!(
            !view.shard_disagreement,
            "no shard has an active override, so a not-yet-materialized \
             baseline on the missing shard agrees with the existing row"
        );
    }

    /// `missing_shards` must count every absent shard, not just one.
    #[test]
    fn disagrees_when_multiple_shards_have_no_row() {
        let now = jiff::Timestamp::now();
        let expires = now + jiff::SignedDuration::from_secs(300);
        let rows = [bucket(Some(50.0), Some(100.0), Some(expires))];
        let shard_count = rows.len() + 2;
        let view = build_rate_limit_bucket_view(&rows, shard_count, now);
        assert!(view.shard_disagreement);
    }

    /// A row-less shard must never change the reported representative
    /// values -- only `shard_disagreement` reflects it.
    #[test]
    fn missing_shard_does_not_change_representative_fields() {
        let now = jiff::Timestamp::now();
        let expires = now + jiff::SignedDuration::from_secs(300);
        let rows = [bucket(Some(50.0), Some(100.0), Some(expires))];
        let view = build_rate_limit_bucket_view(&rows, rows.len() + 1, now);
        assert!((view.effective_refill_rate - 50.0).abs() < 1e-9);
        assert!((view.effective_burst - 100.0).abs() < 1e-9);
    }
}

#[cfg(test)]
mod rate_limit_bucket_view_tests {
    use super::{RateLimitBucket, RateLimitBucketView};

    fn bucket(
        override_refill_rate: Option<f64>,
        override_burst: Option<f64>,
        override_expires_at: Option<jiff::Timestamp>,
    ) -> RateLimitBucket {
        let ts = autumn_harvest::time::utc_ymd_hms(2026, 7, 24, 12, 0, 0).unwrap();
        RateLimitBucket {
            key: "send_email".to_string(),
            refill_rate: 5.0,
            burst: 10.0,
            tokens: 3.0,
            last_refilled_at: ts,
            created_at: ts,
            updated_at: ts,
            override_refill_rate,
            override_burst,
            override_expires_at,
            last_registered_at: Some(ts),
            baseline_set_at: None,
        }
    }

    #[test]
    fn no_override_reports_declared_as_effective() {
        let view = RateLimitBucketView::from(bucket(None, None, None));
        assert!(!view.override_active);
        // The raw field names are preserved unchanged for the list endpoint -- no rename, purely
        // additive.
        assert_eq!(view.key, "send_email");
        assert!((view.refill_rate - 5.0).abs() < 1e-9);
        assert!((view.burst - 10.0).abs() < 1e-9);
        assert!((view.tokens - 3.0).abs() < 1e-9);
        assert_eq!(view.override_expires_at, None);
        // Computed fields.
        assert!((view.effective_refill_rate - 5.0).abs() < 1e-9);
        assert!((view.effective_burst - 10.0).abs() < 1e-9);
    }

    #[test]
    fn active_override_reports_override_as_effective() {
        let expires = jiff::Timestamp::now() + jiff::SignedDuration::from_secs(300);
        let view = RateLimitBucketView::from(bucket(Some(50.0), Some(100.0), Some(expires)));
        assert!(view.override_active);
        assert!((view.refill_rate - 5.0).abs() < 1e-9);
        assert!((view.burst - 10.0).abs() < 1e-9);
        assert!((view.effective_refill_rate - 50.0).abs() < 1e-9);
        assert!((view.effective_burst - 100.0).abs() < 1e-9);
        assert_eq!(view.override_expires_at, Some(expires));
    }

    #[test]
    fn expired_override_falls_back_to_declared_as_effective() {
        let expired = jiff::Timestamp::now() - jiff::SignedDuration::from_secs(1);
        let view = RateLimitBucketView::from(bucket(Some(50.0), Some(100.0), Some(expired)));
        assert!(!view.override_active);
        assert!((view.effective_refill_rate - 5.0).abs() < 1e-9);
        assert!((view.effective_burst - 10.0).abs() < 1e-9);
        // The raw override columns are still surfaced even when expired --
        // an operator can see what the last (now-lapsed) override was.
        assert_eq!(view.override_refill_rate, Some(50.0));
        assert_eq!(view.override_expires_at, Some(expired));
    }
}
