//! The admin routes of the admission options on SQLite.
//!
//! Each route keeps its Postgres path, status codes and body. Each view
//! reads every file of the request, and a row carries the shard of its file.
//! See `super::fanout`. Every route needs harvest admin, as on Postgres.
//!
//! - `GET /admin/concurrency` counts the open runs of each key. A defer
//!   holds no task on this backend, so `pending` is 0. Each type reports
//!   its code limit, the stored override and the effective limit.
//! - `GET /admin/quotas` reports the effective caps and names the stored
//!   override of each type. The overrides live in the control file. A
//!   failed read shows the cache of the app, with source `cache`, as on
//!   Postgres.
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
use autumn_harvest::quota::QuotaKeyUsage;
use autumn_harvest::throttle::{ThrottleBacklogEntry, ThrottlePolicy, bucket_key};
use autumn_harvest_sqlite::{SqliteError, SqliteReader, ThrottleBucket, ThrottleOverride};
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
use serde::de::DeserializeOwned;
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};

use super::HarvestSqlite;
use super::api::{ApiState, map_error};
use super::fanout::write_every_file;
use super::forwarded::{ClearThrottleOverride, SetThrottleOverride};
use super::ops::{Audit, audit};
use super::rate_limits::PacingReply;
use crate::api::{HarvestApiState, PacingOverrideResponse};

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

/// One admission view of a file: its rows and the reader call that gives
/// them.
pub trait AdmissionView: std::fmt::Debug + Clone + Send + Sync + 'static {
    /// One stored row of the view.
    type Row: Serialize + DeserializeOwned + Send + 'static;

    /// The rows of the view in the file of `reader`, at `now`.
    ///
    /// # Errors
    ///
    /// Returns a persistence error.
    fn rows(
        reader: &SqliteReader,
        now: Timestamp,
    ) -> Result<Vec<Self::Row>, autumn_harvest_sqlite::SqliteError>;
}

/// The held debounces of `GET /admin/debounce`.
#[derive(Debug, Clone)]
pub struct HeldDebounces;

impl AdmissionView for HeldDebounces {
    type Row = autumn_harvest_sqlite::HeldDebounce;

    fn rows(reader: &SqliteReader, _: Timestamp) -> Result<Vec<Self::Row>, SqliteError> {
        reader.held_debounces()
    }
}

/// The held batches of `GET /batches/pending`.
#[derive(Debug, Clone)]
pub struct HeldBatches;

impl AdmissionView for HeldBatches {
    type Row = autumn_harvest_sqlite::HeldBatch;

    fn rows(reader: &SqliteReader, _: Timestamp) -> Result<Vec<Self::Row>, SqliteError> {
        reader.held_batches()
    }
}

/// The deferred starts of `GET /admin/start-throttle`.
#[derive(Debug, Clone)]
pub struct ThrottleBacklogs;

impl AdmissionView for ThrottleBacklogs {
    type Row = autumn_harvest_sqlite::ThrottleBacklog;

    fn rows(reader: &SqliteReader, now: Timestamp) -> Result<Vec<Self::Row>, SqliteError> {
        reader.throttle_backlog(now)
    }
}

/// The open runs of each key of `GET /admin/concurrency`.
#[derive(Debug, Clone)]
pub struct ConcurrencyUsages;

impl AdmissionView for ConcurrencyUsages {
    type Row = autumn_harvest_sqlite::ConcurrencyUsage;

    fn rows(reader: &SqliteReader, _: Timestamp) -> Result<Vec<Self::Row>, SqliteError> {
        reader.concurrency_usage()
    }
}

/// The stock of each quota key of `GET /admin/quotas`.
#[derive(Debug, Clone)]
pub struct QuotaUsages;

impl AdmissionView for QuotaUsages {
    type Row = autumn_harvest_sqlite::QuotaUsage;

    fn rows(reader: &SqliteReader, _: Timestamp) -> Result<Vec<Self::Row>, SqliteError> {
        reader.quota_usage()
    }
}

/// The read of the admission view `V` in one file, as a read-only front
/// op. The owner of a slot of another host answers it through the inbox.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(bound = "")]
pub struct ReadAdmission<V> {
    /// The shard of the file, which each row names.
    shard: i32,
    /// The instant of the read.
    now: Timestamp,
    #[serde(skip)]
    view: std::marker::PhantomData<fn() -> V>,
}

impl<V: AdmissionView> ReadAdmission<V> {
    /// The read of `V` in the file of `shard` at `now`.
    const fn of(shard: i32, now: Timestamp) -> Self {
        Self {
            shard,
            now,
            view: std::marker::PhantomData,
        }
    }
}

impl<V: AdmissionView> super::front::Forward for ReadAdmission<V>
where
    Self: Into<super::front::FrontWrite>,
{
    type Output = Vec<(i32, V::Row)>;
    const READ: bool = true;

    /// A missing slot file holds no row.
    fn absent(&self) -> Result<Self::Output, super::HarvestSqliteError> {
        Ok(Vec::new())
    }

    async fn apply(self, file: &HarvestSqlite) -> Result<Self::Output, super::HarvestSqliteError> {
        let (shard, now) = (self.shard, self.now);
        let rows = file.read(move |reader| V::rows(reader, now)).await?;
        Ok(rows.into_iter().map(|row| (shard, row)).collect())
    }
}

/// The rows of the admission view `V` in each file, with the shard of each
/// row. A slot of another host answers through its owner. The first file
/// that still fails fails the route, as each Postgres shard does on these
/// routes.
async fn read_all<V: AdmissionView>(
    state: &ApiState,
    now: Timestamp,
) -> Result<Vec<(i32, V::Row)>, AutumnError>
where
    ReadAdmission<V>: Into<super::front::FrontWrite>,
{
    super::fanout::gather_owned(state, |shard| ReadAdmission::<V>::of(shard, now)).await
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
    let rows = read_all::<HeldDebounces>(&state, Timestamp::now()).await?;
    let mut records: Vec<PendingDebounceRecord> = rows
        .into_iter()
        .map(|(shard, row)| PendingDebounceRecord {
            id: held_id("debounce", &row.workflow_name, &row.debounce_key),
            workflow_name: row.workflow_name,
            debounce_key: row.debounce_key,
            workflow_id: row.workflow_id,
            queue_name: row.queue,
            effective_fire_at: row.effective_fire_at,
            max_fire_at: row.max_fire_at,
            pending_count: narrow(row.pending_count),
            shard_id: shard,
            created_at: row.created_at,
            updated_at: row.updated_at,
        })
        .collect();
    records.sort_by(|a, b| {
        a.workflow_name
            .cmp(&b.workflow_name)
            .then(a.debounce_key.cmp(&b.debounce_key))
    });
    Ok(Json(json!(records)))
}

/// `GET /batches/pending`, sorted by type, then key.
async fn pending_batches(State(state): State<ApiState>) -> Result<Json<Value>, AutumnError> {
    let rows = read_all::<HeldBatches>(&state, Timestamp::now()).await?;
    let mut records: Vec<PendingEventBatchRecord> = rows
        .into_iter()
        .map(|(shard, row)| PendingEventBatchRecord {
            id: held_id("batch", &row.workflow_name, &row.batch_key),
            workflow_name: row.workflow_name,
            batch_key: row.batch_key,
            workflow_id: row.workflow_id,
            queue_name: row.queue,
            current_size: narrow(row.current_size),
            max_size: narrow(row.max_size),
            fire_at: row.fire_at,
            shard_id: shard,
            created_at: row.created_at,
            updated_at: row.updated_at,
        })
        .collect();
    records.sort_by(|a, b| {
        a.workflow_name
            .cmp(&b.workflow_name)
            .then(a.batch_key.cmp(&b.batch_key))
    });
    Ok(Json(json!(records)))
}

/// `GET /admin/start-throttle`, the largest backlog first.
async fn throttle_backlog(State(state): State<ApiState>) -> Result<Json<Value>, AutumnError> {
    let now = Timestamp::now();
    let rows = read_all::<ThrottleBacklogs>(&state, now).await?;
    let mut entries: Vec<ThrottleBacklogEntry> = rows
        .into_iter()
        .map(|(shard, row)| {
            let bucket = row.bucket;
            ThrottleBacklogEntry {
                workflow_name: row.workflow_name,
                throttle_key: row.throttle_key,
                deferred_count: row.deferred_count,
                oldest_deferred_at: row.oldest_deferred_at,
                shard_id: shard,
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
    entries.sort_by(|a, b| {
        b.deferred_count
            .cmp(&a.deferred_count)
            .then(a.workflow_name.cmp(&b.workflow_name))
            .then(a.throttle_key.cmp(&b.throttle_key))
    });
    Ok(Json(json!(entries)))
}

/// `GET /admin/concurrency`: one `workflow` group per key, sorted by key.
///
/// `in_flight` counts the open runs of the key, as a supersede does. A
/// group reports the largest effective limit of its types, as Postgres
/// reports the largest cap. The route reads the stored overrides, not the
/// cache, as on Postgres. A failed read of them fails the route.
async fn concurrency(State(state): State<ApiState>) -> Result<Json<Value>, AutumnError> {
    let handle = state.handle()?;
    let overrides = crate::api::concurrency_overrides(
        super::type_defaults::stored_overrides(&state)
            .await
            .map_err(crate::api::map_error)?,
    );
    // Each file counts its own open runs of a key. The sum over the files
    // is the count of the key, as the Postgres merge sums its shards.
    let mut usage: BTreeMap<(String, String), i64> = BTreeMap::new();
    for (_, row) in read_all::<ConcurrencyUsages>(&state, Timestamp::now()).await? {
        *usage
            .entry((row.concurrency_key, row.workflow_name))
            .or_insert(0) += row.open_runs;
    }
    let mut groups: BTreeMap<String, ConcurrencyKeyStats> = BTreeMap::new();
    for ((concurrency_key, workflow_name), open_runs) in usage {
        let row = autumn_harvest_sqlite::ConcurrencyUsage {
            concurrency_key,
            workflow_name,
            open_runs,
        };
        let code = handle
            .workflow_info(&row.workflow_name)
            .and_then(|info| info.concurrency);
        let limits = crate::api::admin_concurrency_limits(
            "workflow",
            code,
            overrides.get(&row.workflow_name).copied(),
        );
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
/// The shared steps of the Postgres route build each entry. Each file
/// reports its rows under its shard. Each `dead_letters` counts the stored
/// dead letters of the key. A file that cannot be read makes the body
/// `partial`, as on Postgres.
async fn quotas(State(state): State<ApiState>) -> Result<Json<Value>, AutumnError> {
    let handle = state.handle()?;
    // A slot of another host answers through its owner. A file that still
    // fails makes the body `partial`.
    let now = Timestamp::now();
    let observations =
        super::fanout::observe_owned(&state, |shard| ReadAdmission::<QuotaUsages>::of(shard, now))
            .await
            .into_iter()
            .map(|observation| crate::shard_fanout::ShardObservation {
                shard_id: observation.shard_id,
                rows: observation
                    .rows
                    .into_iter()
                    .map(|(shard, row)| {
                        let usage = QuotaKeyUsage {
                            workflow_name: row.workflow_name,
                            quota_key: row.quota_key,
                            active_executions: row.active_executions,
                            history_bytes: row.history_bytes,
                            dead_letters: row.dead_letters,
                        };
                        (shard, usage)
                    })
                    .collect(),
                error: observation.error,
            })
            .collect();
    let collected = crate::shard_fanout::collect_fanout_rows(observations);
    let stored = super::type_defaults::stored_overrides(&state)
        .await
        .map_err(|error| error.to_string());
    let names = handle.workflow_names();
    let (overrides, source) = crate::api::quota_overrides_or_cache(stored, || {
        crate::api::cached_quota_overrides(names, &handle.catalog().run_defaults)
    });
    let policy_of = |name: &str| handle.workflow_info(name).and_then(|info| info.quota);
    Ok(Json(json!({
        "quotas": crate::api::merge_quota_rows(collected.rows, &policy_of, &overrides),
        "workflow_types": crate::api::quota_workflow_types(names, &policy_of, &overrides),
        "override_source": source,
        "status": collected.status,
        "unavailable_shards": collected.unavailable_shards,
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
/// replaces the override in every file, as the Postgres route writes every
/// shard. Each call adds one audit row, failed when it missed a file.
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
    audit(&state, &headers, &row, summary_of(&outcome)).await;
    outcome.map(PacingReply::into_response)
}

/// The error summary of the audit row of an override write.
fn summary_of(outcome: &Result<PacingReply, AutumnError>) -> Option<String> {
    match outcome {
        Ok(reply) => reply.summary(),
        Err(error) => Some(error.to_string()),
    }
}

async fn set_override_inner(
    state: &ApiState,
    workflow_name: &str,
    body: Result<Json<OverrideBody>, JsonRejection>,
) -> Result<PacingReply, AutumnError> {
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
    let write = SetThrottleOverride {
        workflow_name: workflow_name.to_owned(),
        pacing,
    };
    let applied = write_every_file(state, true, |_, file| {
        let write = write.clone();
        async move { file.forward(write).await }
    })
    .await;
    Ok(PacingReply::of(&applied, |answers| {
        override_body(workflow_name, &policy, answers.first().map(|(_, b)| *b))
    }))
}

/// `DELETE /admin/start-throttle/{workflow_name}/override`. It is
/// idempotent: a type with no override reports its declared pacing. The
/// clear reaches every file, as the Postgres route clears every shard. A
/// slot with no file holds no override, so the clear opens none.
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
    audit(&state, &headers, &row, summary_of(&outcome)).await;
    outcome.map(PacingReply::into_response)
}

async fn clear_override_inner(
    state: &ApiState,
    workflow_name: &str,
) -> Result<PacingReply, AutumnError> {
    let handle = state.handle()?;
    let policy = static_throttle(&handle, workflow_name)?;
    let write = ClearThrottleOverride {
        workflow_name: workflow_name.to_owned(),
    };
    let applied = write_every_file(state, false, |_, file| {
        let write = write.clone();
        async move { file.forward(write).await }
    })
    .await;
    Ok(PacingReply::of(&applied, |answers| {
        let bucket = answers.iter().find_map(|(_, bucket)| *bucket);
        override_body(workflow_name, &policy, bucket)
    }))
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
