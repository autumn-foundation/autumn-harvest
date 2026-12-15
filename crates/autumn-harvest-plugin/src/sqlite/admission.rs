//! The admin routes of the admission options on SQLite.
//!
//! Each route keeps its Postgres path, status codes and body. One file is
//! one shard, so a row carries `shard_id: 0` and a view is always complete.
//! Every route needs harvest admin, as on Postgres.
//!
//! - `GET /admin/concurrency` counts the open runs of each key. A defer
//!   holds no task on this backend, so `pending` is 0.
//! - `GET /admin/quotas` has no override: this backend stores none.
//! - The throttle override routes set, clear and read the override of the
//!   static bucket of a type. Each write adds one audit row.

// An audit route label names an axum path parameter, not a format argument.
#![allow(clippy::literal_string_with_formatting_args)]

use std::collections::BTreeMap;

use autumn_harvest::WorkflowInfo;
use autumn_harvest::audit::{
    OP_START_THROTTLE_PACING_OVERRIDE_CLEAR, OP_START_THROTTLE_PACING_OVERRIDE_SET, TARGET_THROTTLE,
};
use autumn_harvest::concurrency::ConcurrencyOnConflict;
use autumn_harvest::debounce::PendingDebounceRecord;
use autumn_harvest::event_batch::PendingEventBatchRecord;
use autumn_harvest::queue::{ConcurrencyKeyStats, ConcurrencyWorkflowStrategy};
use autumn_harvest::throttle::{ThrottleBacklogEntry, ThrottlePolicy, bucket_key};
use autumn_harvest_sqlite::{SqliteReader, ThrottleBucket, ThrottleOverride};
use autumn_web::error::AutumnError;
use autumn_web::reexports::axum;
use axum::Json;
use axum::Router;
use axum::extract::rejection::JsonRejection;
use axum::extract::{Path, State};
use axum::http::{HeaderMap, StatusCode};
use axum::middleware;
use axum::response::{IntoResponse, Response};
use axum::routing::get;
use jiff::Timestamp;
use serde::Deserialize;
use serde_json::{Value, json};

use super::HarvestSqlite;
use super::api::{ApiState, map_error};
use super::ops::{Audit, audit};
use crate::api::{HarvestApiState, PacingOverrideResponse};

/// The shard id of every row. One file is one shard.
const SHARD: i32 = 0;

/// The queue of every held start. This backend has one queue.
const QUEUE: &str = "default";

/// The namespace of the ids of the held starts. A fixed value keeps an id
/// stable across reads.
const HELD_ID_NAMESPACE: uuid::Uuid =
    uuid::Uuid::from_u128(0x5d1e_4c0b_8a7e_4f13_9b8d_0e2c_71a4_c63f);

/// The id of the held start of `kind` for `(workflow_name, key)`.
fn held_id(kind: &str, workflow_name: &str, key: &str) -> uuid::Uuid {
    let name = format!("{kind}\0{workflow_name}\0{key}");
    uuid::Uuid::new_v5(&HELD_ID_NAMESPACE, name.as_bytes())
}

/// The admin routes of the admission options.
pub fn routes(flags: &HarvestApiState) -> Router<ApiState> {
    let admin = middleware::from_fn_with_state(flags.clone(), crate::api::require_harvest_admin);
    Router::new()
        .route(
            "/admin/concurrency",
            get(concurrency).route_layer(admin.clone()),
        )
        .route("/admin/debounce", get(debounce).route_layer(admin.clone()))
        .route(
            "/admin/start-throttle",
            get(throttle_backlog).route_layer(admin.clone()),
        )
        .route(
            "/admin/start-throttle/{workflow_name}/override",
            get(get_override)
                .post(set_override)
                .delete(clear_override)
                .route_layer(admin.clone()),
        )
        .route("/admin/quotas", get(quotas).route_layer(admin.clone()))
        .route("/batches/pending", get(pending_batches).route_layer(admin))
}

/// Run `read` on the read-only connection of the Harvest of the request.
async fn read<T: Send + 'static>(
    state: &ApiState,
    read: impl FnOnce(&SqliteReader) -> Result<T, autumn_harvest_sqlite::SqliteError> + Send + 'static,
) -> Result<T, AutumnError> {
    state.handle()?.read(read).await.map_err(map_error)
}

/// A count that fits the `i32` of a Postgres row.
fn narrow(n: i64) -> i32 {
    i32::try_from(n).unwrap_or(i32::MAX)
}

// ── Reads ────────────────────────────────────────────────────────────────────

/// `GET /admin/debounce`, sorted by type, then key.
async fn debounce(State(state): State<ApiState>) -> Result<Json<Value>, AutumnError> {
    let rows = read(&state, SqliteReader::held_debounces).await?;
    let records: Vec<PendingDebounceRecord> = rows
        .into_iter()
        .map(|row| PendingDebounceRecord {
            id: held_id("debounce", &row.workflow_name, &row.debounce_key),
            workflow_name: row.workflow_name,
            debounce_key: row.debounce_key,
            workflow_id: row.workflow_id,
            queue_name: QUEUE.to_string(),
            effective_fire_at: row.effective_fire_at,
            max_fire_at: row.max_fire_at,
            pending_count: narrow(row.pending_count),
            shard_id: SHARD,
            created_at: row.created_at,
            updated_at: row.updated_at,
        })
        .collect();
    Ok(Json(json!(records)))
}

/// `GET /batches/pending`, sorted by type, then key.
async fn pending_batches(State(state): State<ApiState>) -> Result<Json<Value>, AutumnError> {
    let rows = read(&state, SqliteReader::held_batches).await?;
    let records: Vec<PendingEventBatchRecord> = rows
        .into_iter()
        .map(|row| PendingEventBatchRecord {
            id: held_id("batch", &row.workflow_name, &row.batch_key),
            workflow_name: row.workflow_name,
            batch_key: row.batch_key,
            workflow_id: row.workflow_id,
            queue_name: QUEUE.to_string(),
            current_size: narrow(row.current_size),
            max_size: narrow(row.max_size),
            fire_at: row.fire_at,
            shard_id: SHARD,
            created_at: row.created_at,
            updated_at: row.updated_at,
        })
        .collect();
    Ok(Json(json!(records)))
}

/// `GET /admin/start-throttle`, the largest backlog first.
async fn throttle_backlog(State(state): State<ApiState>) -> Result<Json<Value>, AutumnError> {
    let now = Timestamp::now();
    let rows = read(&state, move |reader| reader.throttle_backlog(now)).await?;
    let entries: Vec<ThrottleBacklogEntry> = rows
        .into_iter()
        .map(|row| {
            let bucket = row.bucket;
            ThrottleBacklogEntry {
                workflow_name: row.workflow_name,
                throttle_key: row.throttle_key,
                deferred_count: row.deferred_count,
                oldest_deferred_at: row.oldest_deferred_at,
                shard_id: SHARD,
                declared_refill_rate: bucket.map(|b| b.refill_rate),
                declared_burst: bucket.map(|b| b.burst),
                override_refill_rate: bucket.and_then(|b| b.override_refill_rate),
                override_burst: bucket.and_then(|b| b.override_burst),
                override_active: bucket.is_some_and(|b| b.override_active(now)),
                effective_refill_rate: bucket.map(|b| b.effective_refill_rate(now)),
                effective_burst: bucket.map(|b| b.effective_burst(now)),
                expires_at: bucket.and_then(|b| b.override_expires_at),
            }
        })
        .collect();
    Ok(Json(json!(entries)))
}

/// `GET /admin/concurrency`: one `workflow` group per key, sorted by key.
///
/// `in_flight` counts the open runs of the key, as a supersede does. A
/// group reports the largest effective limit of its types, as Postgres
/// reports the largest cap.
async fn concurrency(State(state): State<ApiState>) -> Result<Json<Value>, AutumnError> {
    let handle = state.handle()?;
    let rows = read(&state, SqliteReader::concurrency_usage).await?;
    let mut groups: BTreeMap<String, ConcurrencyKeyStats> = BTreeMap::new();
    for row in rows {
        let code = handle
            .workflow_info(&row.workflow_name)
            .and_then(|info| info.concurrency);
        let limits = crate::api::admin_concurrency_limits("workflow", code, None);
        let declared = code.map_or_else(ConcurrencyOnConflict::default, |p| p.on_conflict);
        let entry = groups
            .entry(row.concurrency_key.clone())
            .or_insert_with(|| ConcurrencyKeyStats {
                key: row.concurrency_key,
                task_type: "workflow".to_string(),
                max_concurrent: 0,
                in_flight: 0,
                pending: 0,
                workflows: Vec::new(),
            });
        let cap = limits.map_or(0, |view| view.effective_limit);
        entry.max_concurrent = entry
            .max_concurrent
            .max(i32::try_from(cap).unwrap_or(i32::MAX));
        entry.in_flight += row.open_runs;
        entry.workflows.push(ConcurrencyWorkflowStrategy {
            workflow_name: row.workflow_name,
            on_conflict: crate::api::effective_admin_on_conflict("workflow", declared),
            limits,
        });
    }
    let rows: Vec<ConcurrencyKeyStats> = groups.into_values().collect();
    Ok(Json(json!(rows)))
}

/// `GET /admin/quotas`, in the Postgres body.
///
/// This backend stores no quota override, so `override` is `null` and
/// `override_source` is `none`. Each `dead_letters` counts the stored dead
/// letters of the key.
async fn quotas(State(state): State<ApiState>) -> Result<Json<Value>, AutumnError> {
    let handle = state.handle()?;
    let rows = read(&state, SqliteReader::quota_usage).await?;
    let policy_of = |name: &str| handle.workflow_info(name).and_then(|info| info.quota);
    let quotas: Vec<Value> = rows
        .into_iter()
        .map(|row| {
            let mut entry = serde_json::Map::new();
            entry.insert("workflow_name".into(), json!(row.workflow_name));
            entry.insert("quota_key".into(), json!(row.quota_key));
            entry.insert(
                "usage".into(),
                json!({
                    "active_executions": row.active_executions,
                    "history_bytes": row.history_bytes,
                    "dead_letters": row.dead_letters,
                }),
            );
            entry.extend(crate::api::quota_limit_fields(
                policy_of(&row.workflow_name),
                None,
            ));
            entry.insert(
                "shards".into(),
                json!([{
                    "shard_id": SHARD,
                    "active_executions": row.active_executions,
                    "history_bytes": row.history_bytes,
                    "dead_letters": row.dead_letters,
                }]),
            );
            Value::Object(entry)
        })
        .collect();
    let mut names: Vec<&String> = handle
        .workflow_names()
        .iter()
        .filter(|name| policy_of(name).is_some_and(|p| p.has_any_cap()))
        .collect();
    names.sort();
    let workflow_types: Vec<Value> = names
        .into_iter()
        .map(|name| {
            let mut entry = crate::api::quota_limit_fields(policy_of(name), None);
            entry.insert("workflow_name".into(), json!(name));
            Value::Object(entry)
        })
        .collect();
    Ok(Json(json!({
        "quotas": quotas,
        "workflow_types": workflow_types,
        "override_source": "none",
        "status": crate::shard_fanout::FanoutStatus::Complete,
        "unavailable_shards": [],
    })))
}

// ── Throttle override ────────────────────────────────────────────────────────

/// The body of `POST /admin/start-throttle/{workflow_name}/override`.
#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct OverrideBody {
    refill_per_sec: Option<f64>,
    burst: Option<f64>,
    ttl_secs: u64,
}

/// The `{workflow_name}` segment.
#[derive(Deserialize)]
struct NameParams {
    workflow_name: String,
}

/// The static throttle of `workflow_name`, or the Postgres error: `404`
/// for an unknown type or one with no throttle, `409` for a keyed one.
fn static_throttle(
    handle: &HarvestSqlite,
    workflow_name: &str,
) -> Result<ThrottlePolicy, AutumnError> {
    let Some(info) = handle.workflow_info(workflow_name) else {
        return Err(AutumnError::not_found_msg(format!(
            "workflow '{workflow_name}' is not registered"
        )));
    };
    static_throttle_of(info, workflow_name)
}

/// As [`static_throttle`], for the info of a registered type.
fn static_throttle_of(
    info: &WorkflowInfo,
    workflow_name: &str,
) -> Result<ThrottlePolicy, AutumnError> {
    let Some(policy) = info.throttle else {
        return Err(AutumnError::not_found_msg(format!(
            "workflow '{workflow_name}' has no declared start throttle; nothing to override"
        )));
    };
    if let Some(expr) = policy.key_expr {
        return Err(AutumnError::bad_request_msg(format!(
            "workflow '{workflow_name}' uses a dynamic per-key start throttle \
             (key expression '{expr}'); a pacing override targets a single \
             static bucket and cannot be applied to a dynamically-keyed policy"
        ))
        .with_status(StatusCode::CONFLICT));
    }
    Ok(policy)
}

/// The Postgres body of `bucket`. A bucket that does not exist reports the
/// declared pacing of `policy`, with no override.
fn override_body(
    workflow_name: &str,
    policy: &ThrottlePolicy,
    bucket: Option<ThrottleBucket>,
) -> PacingOverrideResponse {
    let key = bucket_key(workflow_name, "");
    match bucket {
        Some(b) => PacingOverrideResponse::build(
            key,
            b.refill_rate,
            b.burst,
            b.override_refill_rate,
            b.override_burst,
            b.override_expires_at,
        ),
        None => PacingOverrideResponse::build(
            key,
            policy.refill_per_sec,
            policy.burst,
            None,
            None,
            None,
        ),
    }
}

/// `GET /admin/start-throttle/{workflow_name}/override`.
async fn get_override(
    State(state): State<ApiState>,
    Path(NameParams { workflow_name }): Path<NameParams>,
) -> Result<Response, AutumnError> {
    let handle = state.handle()?;
    let policy = static_throttle(&handle, &workflow_name)?;
    let name = workflow_name.clone();
    let bucket = read(&state, move |reader| reader.throttle_bucket(&name)).await?;
    Ok(Json(override_body(&workflow_name, &policy, bucket)).into_response())
}

/// The route of the set route, for its audit row.
const SET_ROUTE: &str = "POST /admin/start-throttle/{workflow_name}/override";

/// The route of the clear route, for its audit row.
const CLEAR_ROUTE: &str = "DELETE /admin/start-throttle/{workflow_name}/override";

/// `POST /admin/start-throttle/{workflow_name}/override`. It sets or
/// replaces the override. Each call adds one audit row.
async fn set_override(
    State(state): State<ApiState>,
    Path(NameParams { workflow_name }): Path<NameParams>,
    headers: HeaderMap,
    body: Result<Json<OverrideBody>, JsonRejection>,
) -> Result<Response, AutumnError> {
    let outcome = set_override_inner(&state, &workflow_name, body).await;
    let target = bucket_key(&workflow_name, "");
    let row = Audit {
        operation: OP_START_THROTTLE_PACING_OVERRIDE_SET,
        target_type: TARGET_THROTTLE,
        target_id: Some(&target),
        route: SET_ROUTE,
    };
    audit(
        &state,
        &headers,
        &row,
        outcome.as_ref().err().map(ToString::to_string),
    )
    .await;
    outcome.map(|body| Json(body).into_response())
}

async fn set_override_inner(
    state: &ApiState,
    workflow_name: &str,
    body: Result<Json<OverrideBody>, JsonRejection>,
) -> Result<PacingOverrideResponse, AutumnError> {
    let Json(body) = body.map_err(|rejection| {
        AutumnError::bad_request_msg(format!("invalid request body: {}", rejection.body_text()))
    })?;
    let pacing = ThrottleOverride {
        refill_per_sec: body.refill_per_sec,
        burst: body.burst,
        ttl: std::time::Duration::from_secs(body.ttl_secs),
    };
    let handle = state.handle()?;
    if let Some(reason) = pacing.refusal() {
        return Err(AutumnError::bad_request_msg(reason));
    }
    let policy = static_throttle(&handle, workflow_name)?;
    let name = workflow_name.to_string();
    let bucket = handle
        .run(move |runtime| runtime.set_throttle_override(&name, pacing))
        .await
        .map_err(map_error)?
        .map_err(|error| map_error(error.into()))?;
    Ok(override_body(workflow_name, &policy, Some(bucket)))
}

/// `DELETE /admin/start-throttle/{workflow_name}/override`. It is
/// idempotent: a type with no override reports its declared pacing.
async fn clear_override(
    State(state): State<ApiState>,
    Path(NameParams { workflow_name }): Path<NameParams>,
    headers: HeaderMap,
) -> Result<Response, AutumnError> {
    let outcome = clear_override_inner(&state, &workflow_name).await;
    let target = bucket_key(&workflow_name, "");
    let row = Audit {
        operation: OP_START_THROTTLE_PACING_OVERRIDE_CLEAR,
        target_type: TARGET_THROTTLE,
        target_id: Some(&target),
        route: CLEAR_ROUTE,
    };
    audit(
        &state,
        &headers,
        &row,
        outcome.as_ref().err().map(ToString::to_string),
    )
    .await;
    outcome.map(|body| Json(body).into_response())
}

async fn clear_override_inner(
    state: &ApiState,
    workflow_name: &str,
) -> Result<PacingOverrideResponse, AutumnError> {
    let handle = state.handle()?;
    let policy = static_throttle(&handle, workflow_name)?;
    let name = workflow_name.to_string();
    let bucket = handle
        .run(move |runtime| runtime.clear_throttle_override(&name))
        .await
        .map_err(map_error)?
        .map_err(|error| map_error(error.into()))?;
    Ok(override_body(workflow_name, &policy, bucket))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_held_id_is_stable_and_differs_by_kind_and_key() {
        assert_eq!(held_id("debounce", "w", "a"), held_id("debounce", "w", "a"));
        assert_ne!(held_id("debounce", "w", "a"), held_id("batch", "w", "a"));
        assert_ne!(held_id("debounce", "w", "a"), held_id("debounce", "w", "b"));
        assert_eq!(held_id("batch", "w", "a").get_version_num(), 5);
    }

    #[test]
    fn a_count_over_i32_saturates() {
        assert_eq!(narrow(7), 7);
        assert_eq!(narrow(i64::MAX), i32::MAX);
    }
}
