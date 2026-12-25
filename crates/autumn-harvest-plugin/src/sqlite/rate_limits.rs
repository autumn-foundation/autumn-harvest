//! The rate-limit admin routes on SQLite.
//!
//! Each route keeps its Postgres path, status codes, body and audit row.
//! Every route needs harvest admin, as on Postgres. One file is one shard,
//! so a listed bucket never reports a shard disagreement.
//!
//! - `GET /admin/rate-limits` lists the activity buckets and the start
//!   throttle buckets. Postgres keeps both in one table.
//! - `POST /admin/rate-limits/{key}` sets the permanent baseline of a key.
//!   A start throttle key writes the throttle bucket.
//! - The override routes set and clear the TTL'd pacing override of the
//!   static bucket of an activity. The next claim uses it.

// An audit route label names an axum path parameter, not a format argument.
#![allow(clippy::literal_string_with_formatting_args)]

use autumn_harvest::audit::{
    OP_RATE_LIMIT_PACING_OVERRIDE_CLEAR, OP_RATE_LIMIT_PACING_OVERRIDE_SET, TARGET_RATE_LIMIT,
};
use autumn_harvest::models::RateLimitBucket;
use autumn_harvest_sqlite::{RateLimitBucketRow, RatePacing};
use autumn_web::error::AutumnError;
use autumn_web::reexports::axum;
use axum::Json;
use axum::Router;
use axum::extract::rejection::JsonRejection;
use axum::extract::{Path, State};
use axum::http::{HeaderMap, StatusCode};
use axum::middleware;
use axum::response::{IntoResponse, Response};
use axum::routing::{get, post};
use serde::Deserialize;
use serde_json::{Value, json};

use super::api::{ApiState, map_error};
use super::fanout::{Applied, gather, write_every_file};
use super::forwarded::{ClearRateLimitOverride, SetRateLimit, SetRateLimitOverride};
use super::handle::DeclaredRateLimit;
use super::ops::{Audit, audit};
use crate::api::{
    HarvestApiState, PacingOverrideResponse, RateLimitBucketView, RateLimitPacingOverrideRequest,
    SetRateLimitRequest, pacing_override_expiry, pacing_override_reply,
};

/// The route of the permanent set, for its audit row.
const BASELINE_ROUTE: &str = "POST /admin/rate-limits/{key}";

/// The route of the override set, for its audit row.
const SET_ROUTE: &str = "POST /admin/rate-limits/{activity_name}/override";

/// The route of the override clear, for its audit row.
const CLEAR_ROUTE: &str = "DELETE /admin/rate-limits/{activity_name}/override";

/// The path of an override route. A tenant route adds the tenant, so a
/// bare `Path<String>` would refuse it.
#[derive(Deserialize)]
struct ActivityParams {
    activity_name: String,
}

/// The path of the permanent route.
#[derive(Deserialize)]
struct KeyParams {
    key: String,
}

/// The rate-limit admin routes.
pub fn routes(flags: &HarvestApiState) -> Router<ApiState> {
    let admin = middleware::from_fn_with_state(flags.clone(), crate::api::require_harvest_admin);
    Router::new()
        .route("/admin/rate-limits", get(list).route_layer(admin.clone()))
        .route(
            "/admin/rate-limits/{key}",
            post(set_baseline).route_layer(admin.clone()),
        )
        .route(
            "/admin/rate-limits/{activity_name}/override",
            post(set_override).delete(clear_override).route_layer(admin),
        )
}

/// The Postgres model of one listed bucket.
fn model_of(row: RateLimitBucketRow) -> RateLimitBucket {
    RateLimitBucket {
        key: row.key,
        refill_rate: row.refill_rate,
        burst: row.burst,
        tokens: row.tokens,
        last_refilled_at: row.last_refilled_at,
        created_at: row.created_at,
        updated_at: row.updated_at,
        override_refill_rate: row.override_refill_rate,
        override_burst: row.override_burst,
        override_expires_at: row.override_expires_at,
        last_registered_at: row.last_registered_at,
        baseline_set_at: row.baseline_set_at,
    }
}

/// `GET /admin/rate-limits`, sorted by key.
async fn list(
    State(state): State<ApiState>,
) -> Result<Json<Vec<RateLimitBucketView>>, AutumnError> {
    let rows = state
        .handle()?
        .read(autumn_harvest_sqlite::SqliteReader::rate_limit_buckets)
        .await
        .map_err(map_error)?;
    Ok(Json(
        rows.into_iter()
            .map(|row| RateLimitBucketView::from(model_of(row)))
            .collect(),
    ))
}

/// `POST /admin/rate-limits/{key}`. It checks the body before it audits, as
/// on Postgres. The baseline reaches every file, as the Postgres route
/// writes every shard. It creates a missing slot file, so a task that lands
/// there later reads the baseline. A write that misses a file adds a failed
/// audit row and answers `503` with the first error, as on Postgres.
async fn set_baseline(
    State(state): State<ApiState>,
    headers: HeaderMap,
    Path(KeyParams { key }): Path<KeyParams>,
    Json(request): Json<SetRateLimitRequest>,
) -> Result<Json<Value>, AutumnError> {
    if request.refill_rate <= 0.0 {
        return Err(AutumnError::bad_request_msg(
            "refill_rate must be greater than zero",
        ));
    }
    if request.burst < 1.0 {
        return Err(AutumnError::bad_request_msg("burst must be at least 1.0"));
    }
    let write = SetRateLimit {
        key: key.clone(),
        refill_rate: request.refill_rate,
        burst: request.burst,
    };
    let applied = write_every_file(&state, true, |_, handle| {
        let write = write.clone();
        async move { handle.forward(write).await }
    })
    .await;
    let error = first_baseline_error(&applied);
    let row = Audit {
        operation: "rate_limit_override",
        target_type: "rate_limit",
        target_id: Some(&key),
        route: BASELINE_ROUTE,
    };
    audit(&state, &headers, &row, error.clone()).await;
    if let Some(error) = error {
        return Err(AutumnError::service_unavailable_msg(format!(
            "rate-limit override not fully applied — shard error: {error}"
        )));
    }
    Ok(Json(json!({ "ok": true })))
}

/// The first error of a baseline write, in shard order: a file that did not
/// open, or a file that refused the write.
fn first_baseline_error(applied: &Applied<Result<(), String>>) -> Option<String> {
    let failed = applied
        .failed
        .iter()
        .map(|(shard_id, error)| (*shard_id, error.to_string()));
    let refused = applied
        .per_shard
        .iter()
        .filter_map(|(shard_id, written)| written.as_ref().err().map(|e| (*shard_id, e.clone())));
    failed
        .chain(refused)
        .min_by_key(|(shard_id, _)| *shard_id)
        .map(|(_, error)| error)
}

/// The answer of a pacing-override write on each file.
pub(super) struct PacingReply {
    /// The answer, or `None` when no file took the write.
    response: Option<PacingOverrideResponse>,
    /// One line for each file that missed the write.
    errors: Vec<String>,
}

impl PacingReply {
    /// The reply of `applied`. `build` makes the answer from the answers of
    /// the files that took the write, in shard order.
    pub(super) fn of<T>(
        applied: &Applied<T>,
        build: impl FnOnce(&[(i32, T)]) -> PacingOverrideResponse,
    ) -> Self {
        let errors = applied.failures();
        let response =
            (!applied.per_shard.is_empty() || errors.is_empty()).then(|| build(&applied.per_shard));
        Self { response, errors }
    }

    /// The error summary of the audit row, when some file missed the write.
    pub(super) fn summary(&self) -> Option<String> {
        (!self.errors.is_empty()).then(|| self.errors.join("; "))
    }

    /// The Postgres answer: `200`, a `207` that names each missed file, or
    /// a `503` when no file took the write.
    pub(super) fn into_response(self) -> Response {
        pacing_override_reply(self.response, &self.errors)
    }
}

/// The declared static rate limit of `activity_name`, or the Postgres error.
/// An unknown activity or one with no rate limit is a `404`. A dynamic
/// per-key limit is a `409`.
///
/// The catalog of this process comes first. An activity that only a
/// serving process of another build registers is not in it. Its frozen
/// task rows then name the bucket, and the bucket holds the declared rate,
/// see [`frozen_limit`]. Postgres reads only the registry of the API
/// process, so it refuses such an activity.
async fn static_limit(
    state: &ApiState,
    activity_name: &str,
) -> Result<DeclaredRateLimit, AutumnError> {
    if let Some(local) = local_limit(state, activity_name)? {
        return Ok(local);
    }
    frozen_limit(state, activity_name).await?.ok_or_else(|| {
        AutumnError::not_found_msg(format!("activity '{activity_name}' is not registered"))
    })
}

/// The declared static rate limit of `activity_name` in the catalog of this
/// process, or `None` when the catalog does not hold the activity.
fn local_limit(
    state: &ApiState,
    activity_name: &str,
) -> Result<Option<DeclaredRateLimit>, AutumnError> {
    let handle = state.handle()?;
    let catalog = handle.catalog();
    if !catalog.activities.contains_key(activity_name) {
        return Ok(None);
    }
    let Some(declared) = catalog.rate_limits.get(activity_name) else {
        return Err(AutumnError::not_found_msg(format!(
            "activity '{activity_name}' has no declared rate limit; nothing to override"
        )));
    };
    if let Some(expr) = declared.key_expr {
        return Err(dynamic_refusal(activity_name, expr));
    }
    Ok(Some(DeclaredRateLimit {
        refill_rate: declared.refill_rate,
        burst: declared.burst,
        key: declared.key.clone(),
        key_expr: None,
    }))
}

/// The Postgres `409` for a dynamic per-key limit of `activity_name`.
fn dynamic_refusal(activity_name: &str, expr: &str) -> AutumnError {
    AutumnError::bad_request_msg(format!(
        "activity '{activity_name}' uses a dynamic per-key rate limit \
         (key expression '{expr}'); a pacing override targets a single \
         static bucket and cannot be applied to a dynamically-keyed policy"
    ))
    .with_status(StatusCode::CONFLICT)
}

/// The frozen rate limit of `activity_name` in the files of the fleet.
/// `None` when no file holds a frozen task row of it with a bucket.
///
/// The first file in shard order with such a row answers. A frozen row of
/// a dynamic per-key limit is the Postgres `409`.
async fn frozen_limit(
    state: &ApiState,
    activity_name: &str,
) -> Result<Option<DeclaredRateLimit>, AutumnError> {
    let name = activity_name.to_owned();
    let found = gather(state, |_, handle| {
        let name = name.clone();
        async move {
            let frozen = handle
                .read(move |reader| reader.frozen_rate_limit(&name))
                .await
                .map_err(map_error)?;
            Ok(frozen.into_iter().collect::<Vec<_>>())
        }
    })
    .await?;
    let Some(frozen) = found.into_iter().next() else {
        return Ok(None);
    };
    if let Some(expr) = &frozen.key_expr {
        return Err(dynamic_refusal(activity_name, expr));
    }
    Ok(Some(DeclaredRateLimit {
        refill_rate: frozen.refill_rate,
        burst: frozen.burst,
        key: frozen.key,
        key_expr: None,
    }))
}

/// A checked override: its declared bucket and its pacing.
struct CheckedOverride {
    declared: DeclaredRateLimit,
    pacing: RatePacing,
}

/// Check the override body in the Postgres order.
async fn check_override(
    state: &ApiState,
    activity_name: &str,
    body: Result<Json<RateLimitPacingOverrideRequest>, JsonRejection>,
) -> Result<CheckedOverride, AutumnError> {
    let Json(request) = body.map_err(|rejection| {
        AutumnError::bad_request_msg(format!("invalid request body: {}", rejection.body_text()))
    })?;
    if request
        .refill_rate
        .is_some_and(|rate| !rate.is_finite() || rate <= 0.0)
    {
        return Err(AutumnError::bad_request_msg(
            "refill_rate must be a finite number greater than zero",
        ));
    }
    if request
        .burst
        .is_some_and(|burst| !burst.is_finite() || burst < 1.0)
    {
        return Err(AutumnError::bad_request_msg(
            "burst must be a finite number, at least 1.0",
        ));
    }
    if request.refill_rate.is_none() && request.burst.is_none() {
        return Err(AutumnError::bad_request_msg(
            "must override at least one of refill_rate or burst",
        ));
    }
    let expires_at = pacing_override_expiry(request.ttl_secs)?;
    let declared = static_limit(state, activity_name).await?;
    Ok(CheckedOverride {
        declared,
        pacing: RatePacing {
            refill_rate: request.refill_rate,
            burst: request.burst,
            expires_at,
        },
    })
}

/// `POST /admin/rate-limits/{activity_name}/override`. Each call replaces
/// the whole override in every file, as the Postgres route writes every
/// shard. A refusal adds a failed audit row on the activity name. A write
/// adds one row on the bucket key, failed when it missed a file.
async fn set_override(
    State(state): State<ApiState>,
    headers: HeaderMap,
    Path(ActivityParams { activity_name }): Path<ActivityParams>,
    body: Result<Json<RateLimitPacingOverrideRequest>, JsonRejection>,
) -> Response {
    let checked = match check_override(&state, &activity_name, body).await {
        Ok(checked) => checked,
        Err(error) => {
            let row = Audit {
                operation: OP_RATE_LIMIT_PACING_OVERRIDE_SET,
                target_type: TARGET_RATE_LIMIT,
                target_id: Some(&activity_name),
                route: SET_ROUTE,
            };
            audit(&state, &headers, &row, Some(error.to_string())).await;
            return error.into_response();
        }
    };
    let CheckedOverride { declared, pacing } = checked;
    let key = declared.key.clone();
    let row = Audit {
        operation: OP_RATE_LIMIT_PACING_OVERRIDE_SET,
        target_type: TARGET_RATE_LIMIT,
        target_id: Some(&key),
        route: SET_ROUTE,
    };
    let write = SetRateLimitOverride {
        key: key.clone(),
        declared: (declared.refill_rate, declared.burst),
        refill_rate: pacing.refill_rate,
        burst: pacing.burst,
        expires_at: pacing.expires_at,
    };
    let applied = write_every_file(&state, true, |_, handle| {
        let write = write.clone();
        async move { handle.forward(write).await }
    })
    .await;
    let reply = PacingReply::of(&applied, |answers| {
        let (refill_rate, burst) = answers
            .first()
            .map_or((declared.refill_rate, declared.burst), |(_, baseline)| {
                *baseline
            });
        PacingOverrideResponse::build(
            key.clone(),
            refill_rate,
            burst,
            pacing.refill_rate,
            pacing.burst,
            Some(pacing.expires_at),
        )
    });
    audit(&state, &headers, &row, reply.summary()).await;
    reply.into_response()
}

/// `DELETE /admin/rate-limits/{activity_name}/override`. It is idempotent:
/// a bucket with no override reports its baseline. The clear reaches every
/// file, as the Postgres route clears every shard. A slot with no file
/// holds no override, so the clear opens none.
async fn clear_override(
    State(state): State<ApiState>,
    headers: HeaderMap,
    Path(ActivityParams { activity_name }): Path<ActivityParams>,
) -> Response {
    let declared = match static_limit(&state, &activity_name).await {
        Ok(declared) => declared,
        Err(error) => {
            let row = Audit {
                operation: OP_RATE_LIMIT_PACING_OVERRIDE_CLEAR,
                target_type: TARGET_RATE_LIMIT,
                target_id: Some(&activity_name),
                route: CLEAR_ROUTE,
            };
            audit(&state, &headers, &row, Some(error.to_string())).await;
            return error.into_response();
        }
    };
    let key = declared.key.clone();
    let row = Audit {
        operation: OP_RATE_LIMIT_PACING_OVERRIDE_CLEAR,
        target_type: TARGET_RATE_LIMIT,
        target_id: Some(&key),
        route: CLEAR_ROUTE,
    };
    let write = ClearRateLimitOverride { key: key.clone() };
    let applied = write_every_file(&state, false, |_, handle| {
        let write = write.clone();
        async move { handle.forward(write).await }
    })
    .await;
    let reply = PacingReply::of(&applied, |answers| {
        let (refill_rate, burst) = answers
            .iter()
            .find_map(|(_, baseline)| *baseline)
            .unwrap_or((declared.refill_rate, declared.burst));
        PacingOverrideResponse::build(key.clone(), refill_rate, burst, None, None, None)
    });
    audit(&state, &headers, &row, reply.summary()).await;
    reply.into_response()
}
