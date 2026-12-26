//! The build routing routes on SQLite: policies, ramps, compat pairs and the
//! retire check.
//!
//! Each route keeps its Postgres path, status codes, body and audit row:
//!
//! - `GET /admin/build-routing` and `GET /admin/build-routing/compat` need
//!   no admin, as on Postgres.
//! - Each write and `POST /admin/build-routing/retire` need harvest admin.
//!
//! Each Harvest file is one shard, as [`super::fanout`] names it. Each file
//! keeps its own policies, ramps and compat pairs, as each Postgres shard
//! does. A fresh start reads the policy of its own file in its start
//! transaction. A write reaches each file. A write that misses a file is a
//! `207`, and the routing read names the queues and pairs that the files
//! disagree on.
//!
//! The worker counts of the reachability read come once from the worker
//! registry of the control database. Each file adds its open runs and its
//! pending activity tasks. This backend keeps no decision task rows, so an
//! open run is the only count of a pending decision.
//!
//! The audit row of a write is best effort, as on each other SQLite route.
//! A Postgres write answers `503` when its audit row fails.

// An audit route label such as `DELETE /admin/build-routing/ramp/{queue_name}`
// names an axum path parameter, not a format argument.
#![allow(clippy::literal_string_with_formatting_args)]

use std::collections::{BTreeMap, HashMap, HashSet};

use autumn_harvest::audit::{
    HEADER_IDEMPOTENCY_KEY, OP_BUILD_COMPAT_DECLARE, OP_BUILD_COMPAT_REVOKE, OP_BUILD_POLICY_SET,
    OP_BUILD_RAMP_CLEAR, OP_BUILD_RAMP_SET, SOURCE_UI, STATUS_FAILED, STATUS_SUCCEEDED,
    TARGET_BUILD_ROUTING,
};
use autumn_harvest::build_routing::{
    BuildCompatEntry, BuildPolicy, BuildReachability, merge_reachability, validate_ramp_percent,
};
use autumn_harvest::workers::{WorkerHealth, WorkerStatus};
use autumn_harvest_sqlite::SqliteError;
use autumn_web::error::AutumnError;
use autumn_web::reexports::axum;
use axum::extract::{Path, State};
use axum::http::{HeaderMap, StatusCode};
use axum::middleware;
use axum::response::{IntoResponse, Response};
use axum::routing::{delete, get, post};
use axum::{Json, Router};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};

use super::HarvestSqliteError;
use super::api::{ApiState, map_error};
use super::fanout::ShardFile;
use super::front::Forward;
use super::ops::{Audit, AuditOutcome, audit_outcome};
use crate::api::HarvestApiState;

const POLICY_ROUTE: &str = "POST /admin/build-routing/policies";
const RAMP_ROUTE: &str = "POST /admin/build-routing/ramp";
const CLEAR_ROUTE: &str = "DELETE /admin/build-routing/ramp/{queue_name}";
const DECLARE_ROUTE: &str = "POST /admin/build-routing/compat";
const REVOKE_ROUTE: &str = "DELETE /admin/build-routing/compat/{build_id}/{compat_with}";

/// The build routing routes. See the module docs for the admin gate.
pub fn routes(flags: &HarvestApiState) -> Router<ApiState> {
    let admin = middleware::from_fn_with_state(flags.clone(), crate::api::require_harvest_admin);
    Router::new()
        .route("/admin/build-routing", get(list_build_routing))
        .route(
            "/admin/build-routing/policies",
            post(set_build_policy).route_layer(admin.clone()),
        )
        .route(
            "/admin/build-routing/compat",
            get(list_build_compat).merge(post(declare_compat).route_layer(admin.clone())),
        )
        .route(
            "/admin/build-routing/compat/{build_id}/{compat_with}",
            delete(revoke_compat).route_layer(admin.clone()),
        )
        .route(
            "/admin/build-routing/retire",
            post(retire_build).route_layer(admin.clone()),
        )
        .route(
            "/admin/build-routing/ramp",
            post(set_build_ramp).route_layer(admin.clone()),
        )
        .route(
            "/admin/build-routing/ramp/{queue_name}",
            delete(clear_build_ramp).route_layer(admin),
        )
}

/// The body of `POST /admin/build-routing/policies`, as on Postgres.
#[derive(Debug, Deserialize)]
struct SqliteSetBuildPolicyBody {
    queue_name: String,
    build_id: String,
    #[serde(default)]
    deployment_name: Option<String>,
}

/// The body of `POST /admin/build-routing/ramp`, as on Postgres.
#[derive(Debug, Deserialize)]
struct SqliteSetBuildRampBody {
    queue_name: String,
    target_build_id: String,
    ramp_percent: i32,
}

/// The body of `POST /admin/build-routing/compat`, as on Postgres.
#[derive(Debug, Deserialize)]
struct SqliteDeclareCompatBody {
    build_id: String,
    compatible_with: String,
}

/// The body of `POST /admin/build-routing/retire`, as on Postgres.
#[derive(Debug, Deserialize)]
struct SqliteRetireBuildBody {
    build_id: String,
}

/// The answer of `POST /admin/build-routing/retire`, as on Postgres.
#[derive(Debug, Serialize)]
struct SqliteRetireBuildResponse {
    build_id: String,
    safe_to_retire: bool,
    open_executions: i64,
    pending_tasks: i64,
}

/// One shard error of a read, as the Postgres body names it.
fn shard_error(shard_id: i32, error: &dyn std::fmt::Display) -> Value {
    json!({ "shard_id": shard_id, "error": error.to_string() })
}

/// What one read of each file gave.
struct Read<T> {
    /// The answer of each file that the read reached.
    rows: Vec<T>,
    /// One body for each file that failed.
    errors: Vec<Value>,
}

/// Run `read` on each file. A failed file does not stop the others, as a
/// failed Postgres shard does not.
///
/// A slot of another host answers through its owner, so `read` sends a
/// read-only front op. Each host then reads every file, as Postgres reads
/// every shard.
async fn read_each<T, F, Fut>(state: &ApiState, mut read: F) -> Read<T>
where
    F: FnMut(super::HarvestSqlite) -> Fut,
    Fut: std::future::Future<Output = Result<T, HarvestSqliteError>>,
{
    let mut done = Read {
        rows: Vec::new(),
        errors: Vec::new(),
    };
    let mut files = super::fanout::owner_files(state);
    while let Some(ShardFile { shard_id, file }) = files.next().await {
        let outcome = match file {
            Ok(Some(handle)) => read(handle).await,
            Ok(None) => continue,
            Err(error) => Err(error),
        };
        match outcome {
            Ok(row) => done.rows.push(row),
            Err(error) => done.errors.push(shard_error(shard_id, &map_error(error))),
        }
    }
    done
}

/// The policies of one file, as a front op. The owner of a slot of
/// another host answers it through the inbox.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ReadBuildPolicies {}

impl Forward for ReadBuildPolicies {
    type Output = Vec<BuildPolicy>;
    const READ: bool = true;

    /// A missing slot file holds no policy.
    fn absent(&self) -> Result<Self::Output, HarvestSqliteError> {
        Ok(Vec::new())
    }

    async fn apply(self, file: &super::HarvestSqlite) -> Result<Self::Output, HarvestSqliteError> {
        file.list_build_policies().await
    }
}

/// The compat pairs of one file, as a front op.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ReadBuildCompat {}

impl Forward for ReadBuildCompat {
    type Output = Vec<BuildCompatEntry>;
    const READ: bool = true;

    /// A missing slot file holds no pair.
    fn absent(&self) -> Result<Self::Output, HarvestSqliteError> {
        Ok(Vec::new())
    }

    async fn apply(self, file: &super::HarvestSqlite) -> Result<Self::Output, HarvestSqliteError> {
        file.list_build_compat().await
    }
}

/// The open runs and the pending tasks of each build of one file, as a
/// front op.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ReadBuildReachability {}

impl Forward for ReadBuildReachability {
    type Output = Vec<BuildReachability>;
    const READ: bool = true;

    /// A missing slot file holds no run.
    fn absent(&self) -> Result<Self::Output, HarvestSqliteError> {
        Ok(Vec::new())
    }

    async fn apply(self, file: &super::HarvestSqlite) -> Result<Self::Output, HarvestSqliteError> {
        file.build_reachability().await
    }
}

/// Whether one file retired a keyed ramp, as a front op.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ReadRampRetired {
    queue_name: String,
    target_build_id: String,
    ramp_id: uuid::Uuid,
}

impl Forward for ReadRampRetired {
    type Output = bool;
    const READ: bool = true;

    /// A missing slot file retired no ramp.
    fn absent(&self) -> Result<Self::Output, HarvestSqliteError> {
        Ok(false)
    }

    async fn apply(self, file: &super::HarvestSqlite) -> Result<Self::Output, HarvestSqliteError> {
        file.ramp_retired(&self.queue_name, &self.target_build_id, self.ramp_id)
            .await
    }
}

/// What a write on each file gave.
pub(super) struct Written<T> {
    /// The answer of each file that took the write.
    pub(super) applied: Vec<T>,
    /// One line for each file that failed for another reason than a
    /// conflict.
    pub(super) errors: Vec<String>,
    /// One line for each file that refused the write as a conflict.
    pub(super) conflicts: Vec<String>,
    /// The text of the last conflict.
    pub(super) conflict: Option<String>,
}

/// Run `write` on each file. A failed file does not stop the others, as a
/// failed Postgres shard does not.
///
/// The write creates a missing slot file. A run that starts on that file
/// later then reads the policy, as each Postgres shard holds it.
pub(super) async fn write_each<T, F, Fut>(state: &ApiState, mut write: F) -> Written<T>
where
    F: FnMut(super::HarvestSqlite) -> Fut,
    Fut: std::future::Future<Output = Result<T, HarvestSqliteError>>,
{
    let mut written = Written {
        applied: Vec::new(),
        errors: Vec::new(),
        conflicts: Vec::new(),
        conflict: None,
    };
    let mut files = super::fanout::files(state, true);
    while let Some(ShardFile { shard_id, file }) = files.next().await {
        let outcome = match file {
            Ok(Some(handle)) => write(handle).await,
            Ok(None) => continue,
            Err(error) => Err(error),
        };
        match outcome {
            Ok(outcome) => written.applied.push(outcome),
            Err(HarvestSqliteError::Sqlite(SqliteError::BuildRoutingConflict(message))) => {
                written.conflicts.push(format!(
                    "shard {shard_id}: invalid configuration: {message}"
                ));
                written.conflict = Some(message);
            }
            Err(error) => written.errors.push(format!("shard {shard_id}: {error}")),
        }
    }
    written
}

/// The `409` of a conflict, with the bare Postgres text.
fn conflict(message: String) -> Response {
    AutumnError::bad_request_msg(message)
        .with_status(StatusCode::CONFLICT)
        .into_response()
}

/// The `503` of a write that no file took, as on Postgres.
fn all_failed(errors: &[String]) -> Response {
    (
        StatusCode::SERVICE_UNAVAILABLE,
        Json(json!({ "errors": errors })),
    )
        .into_response()
}

/// Who sent a write: a JSON client, or a Vantage form.
#[derive(Clone, Copy, PartialEq, Eq)]
pub(super) enum Caller {
    /// A JSON route. The audit row takes its actor and source from the
    /// headers.
    Api,
    /// A Vantage form. The audit row takes the actor and the source `ui`,
    /// as on Postgres.
    Ui,
}

/// Write the audit row of one write. The status is `succeeded` when no
/// file failed.
pub(super) async fn audit(
    state: &ApiState,
    headers: &HeaderMap,
    operation: &'static str,
    target: &str,
    route: &'static str,
    errors: &[String],
    caller: Caller,
) {
    let row = Audit {
        operation,
        target_type: TARGET_BUILD_ROUTING,
        target_id: Some(target),
        route,
    };
    let (status, summary) = if errors.is_empty() {
        (STATUS_SUCCEEDED, None)
    } else {
        (STATUS_FAILED, Some(errors.join("; ")))
    };
    let ui = (caller == Caller::Ui).then_some(SOURCE_UI);
    let outcome = AuditOutcome {
        status,
        summary: summary.as_deref(),
        actor: ui,
        source: ui,
        ..AuditOutcome::default()
    };
    audit_outcome(state, headers, &row, &outcome).await;
}

/// The answer of a write: `ok_status` with `body`, or a `207` with the
/// body under `key` and the shard errors.
fn answer(ok_status: StatusCode, key: &str, body: Value, errors: &[String]) -> Response {
    if errors.is_empty() {
        return (ok_status, Json(body)).into_response();
    }
    let mut map = serde_json::Map::new();
    map.insert(key.to_owned(), body);
    map.insert("shard_errors".to_owned(), json!(errors));
    (StatusCode::MULTI_STATUS, Json(Value::Object(map))).into_response()
}

/// The `ramp_id` of one write, from its `Idempotency-Key`, as on Postgres.
#[allow(clippy::result_large_err)]
fn ramp_id_of(
    headers: &HeaderMap,
    route: &str,
    queue_name: &str,
    payload: &[Option<&str>],
) -> Result<uuid::Uuid, Response> {
    crate::api::fan_out_ramp_id(headers, route, queue_name, payload)
}

/// The worker counts of each build, from the worker registry.
///
/// A row is active when it is `Active` and its beat is fresh. A row is
/// stale when its beat is stale. The Postgres worker count reads them so.
async fn worker_counts(state: &ApiState) -> Result<Vec<BuildReachability>, String> {
    let Some(workers) = state.workers.get() else {
        return Ok(Vec::new());
    };
    let rows = workers.health_rows(state).await?;
    let mut counts: BTreeMap<String, (i64, i64)> = BTreeMap::new();
    for owned in rows {
        let row = &owned.row;
        let build = row.worker.build_id.clone();
        if build.is_empty() {
            continue;
        }
        let entry = counts.entry(build).or_default();
        let fresh = row.health == WorkerHealth::Healthy;
        if fresh && row.worker.status == WorkerStatus::Active.as_str() {
            entry.0 += 1;
        }
        if row.health == WorkerHealth::Stale {
            entry.1 += 1;
        }
    }
    Ok(counts
        .into_iter()
        .map(|(build_id, (active, stale))| BuildReachability {
            build_id,
            open_executions: 0,
            pending_tasks: 0,
            active_workers: active,
            stale_workers: stale,
            safe_to_retire: false,
        })
        .collect())
}

/// The merged routing state of each file.
pub(super) struct RoutingRead {
    /// The policy of each queue, sorted by queue.
    pub(super) policies: Vec<BuildPolicy>,
    /// The merged reachability of each build.
    pub(super) reachability: Vec<BuildReachability>,
    /// The queues that the files disagree on, sorted.
    pub(super) diverged_queues: Vec<String>,
    /// One body for each read that failed.
    pub(super) shard_errors: Vec<Value>,
    /// Whether each file read failed.
    pub(super) failed_all: bool,
}

/// Read the policies and the reachability of each file, and merge them as
/// the Postgres routing read does.
pub(super) async fn routing_read(state: &ApiState) -> RoutingRead {
    let policies = read_each(state, |handle| async move {
        handle.forward(ReadBuildPolicies {}).await
    })
    .await;
    let reach = read_each(state, |handle| async move {
        handle.forward(ReadBuildReachability {}).await
    })
    .await;
    let mut shard_errors = policies.errors;
    shard_errors.extend(reach.errors);
    let failed_all = !shard_errors.is_empty() && policies.rows.is_empty() && reach.rows.is_empty();
    let mut merged: HashMap<String, BuildPolicy> = HashMap::new();
    let mut seen: Vec<HashSet<String>> = Vec::new();
    let mut diverged: HashSet<String> = HashSet::new();
    for shard_policies in policies.rows {
        let mut on_shard = HashSet::new();
        for policy in shard_policies {
            on_shard.insert(policy.queue_name.clone());
            match merged.get(&policy.queue_name) {
                Some(existing) if existing.build_id != policy.build_id => {
                    diverged.insert(policy.queue_name.clone());
                    if policy.updated_at > existing.updated_at {
                        merged.insert(policy.queue_name.clone(), policy);
                    }
                }
                Some(existing) if policy.updated_at > existing.updated_at => {
                    merged.insert(policy.queue_name.clone(), policy);
                }
                None => {
                    merged.insert(policy.queue_name.clone(), policy);
                }
                _ => {}
            }
        }
        seen.push(on_shard);
    }
    if seen.len() > 1 {
        for queue in merged.keys() {
            if seen.iter().any(|on_shard| !on_shard.contains(queue)) {
                diverged.insert(queue.clone());
            }
        }
    }
    let mut per_shard = reach.rows;
    match worker_counts(state).await {
        Ok(counts) => per_shard.push(counts),
        Err(error) => shard_errors.push(json!({ "error": error })),
    }
    let mut policies: Vec<BuildPolicy> = merged.into_values().collect();
    policies.sort_by(|a, b| a.queue_name.cmp(&b.queue_name));
    let mut diverged_queues: Vec<String> = diverged.into_iter().collect();
    diverged_queues.sort();
    RoutingRead {
        policies,
        reachability: merge_reachability(per_shard),
        diverged_queues,
        shard_errors,
        failed_all,
    }
}

/// `GET /admin/build-routing`: the policies and the reachability of each
/// build, with the queues that the files disagree on.
async fn list_build_routing(State(state): State<ApiState>) -> Response {
    let read = routing_read(&state).await;
    if read.failed_all {
        return (
            StatusCode::SERVICE_UNAVAILABLE,
            Json(json!({
                "error": "All shard reads failed; routing state cannot be determined.",
                "shard_errors": read.shard_errors,
            })),
        )
            .into_response();
    }
    Json(json!({
        "policies": read.policies,
        "reachability": read.reachability,
        "diverged_queues": read.diverged_queues,
        "shard_errors": read.shard_errors,
    }))
    .into_response()
}

/// `POST /admin/build-routing/policies`: set the base build of a queue on
/// each file.
async fn set_build_policy(
    State(state): State<ApiState>,
    headers: HeaderMap,
    Json(body): Json<SqliteSetBuildPolicyBody>,
) -> Response {
    let queue_name = body.queue_name.trim();
    let build_id = body.build_id.trim();
    if queue_name.is_empty() || build_id.is_empty() {
        return AutumnError::bad_request_msg("queue_name and build_id must not be empty")
            .into_response();
    }
    let deployment = body.deployment_name.as_deref().filter(|s| !s.is_empty());
    let ramp_id = match ramp_id_of(
        &headers,
        "policy",
        queue_name,
        &[Some(build_id), deployment],
    ) {
        Ok(id) => id,
        Err(response) => return response,
    };
    let written = write_each(&state, |handle| async move {
        handle
            .set_build_policy(queue_name, build_id, deployment, ramp_id)
            .await
    })
    .await;
    let Written {
        applied,
        mut errors,
        conflicts,
        conflict: refused,
    } = written;
    let Some(policy) = applied.into_iter().last() else {
        if errors.is_empty()
            && let Some(message) = refused
        {
            return conflict(message);
        }
        errors.extend(conflicts);
        return all_failed(&errors);
    };
    errors.extend(conflicts);
    audit(
        &state,
        &headers,
        OP_BUILD_POLICY_SET,
        queue_name,
        POLICY_ROUTE,
        &errors,
        Caller::Api,
    )
    .await;
    let body = serde_json::to_value(&policy).unwrap_or(Value::Null);
    answer(StatusCode::OK, "policy", body, &errors)
}

/// `POST /admin/build-routing/ramp`: ramp a share of new starts of a queue
/// to a target build on each file.
async fn set_build_ramp(
    State(state): State<ApiState>,
    headers: HeaderMap,
    Json(body): Json<SqliteSetBuildRampBody>,
) -> Response {
    let queue_name = body.queue_name.trim();
    let target = body.target_build_id.trim();
    if queue_name.is_empty() || target.is_empty() {
        return AutumnError::bad_request_msg("queue_name and target_build_id must not be empty")
            .into_response();
    }
    if let Err(error) = validate_ramp_percent(body.ramp_percent) {
        return crate::api::map_error(error).into_response();
    }
    let percent = body.ramp_percent;
    let text = percent.to_string();
    let ramp_id = match ramp_id_of(&headers, "ramp", queue_name, &[Some(target), Some(&text)]) {
        Ok(id) => id,
        Err(response) => return response,
    };
    // A keyed retry of a retired ramp is refused before any file takes it,
    // as the Postgres check before its fan-out does.
    if headers.contains_key(HEADER_IDEMPOTENCY_KEY) {
        let refused = read_each(&state, |handle| async move {
            let read = ReadRampRetired {
                queue_name: queue_name.to_owned(),
                target_build_id: target.to_owned(),
                ramp_id,
            };
            handle.forward(read).await
        })
        .await;
        if let Some(error) = refused.errors.first() {
            return AutumnError::service_unavailable_msg(format!(
                "cannot check the ramp for an earlier abort: {error}; no shard was written, \
                 retry the request"
            ))
            .into_response();
        }
        if refused.rows.iter().any(|retired| *retired) {
            let error = autumn_harvest::build_routing::aborted_generation_error(queue_name, target);
            return conflict(match error {
                autumn_harvest::HarvestError::Config(message) => message,
                other => other.to_string(),
            });
        }
    }
    let written = write_each(&state, |handle| async move {
        handle
            .set_build_ramp(queue_name, target, percent, ramp_id)
            .await
    })
    .await;
    let Written {
        applied,
        mut errors,
        conflicts,
        conflict: refused,
    } = written;
    let Some(policy) = applied.into_iter().last() else {
        // A missing base is a precondition, not an outage, as on Postgres.
        if let Some(message) = refused {
            return conflict(message);
        }
        return all_failed(&errors);
    };
    errors.extend(conflicts);
    audit(
        &state,
        &headers,
        OP_BUILD_RAMP_SET,
        queue_name,
        RAMP_ROUTE,
        &errors,
        Caller::Api,
    )
    .await;
    let body = serde_json::to_value(&policy).unwrap_or(Value::Null);
    answer(StatusCode::OK, "policy", body, &errors)
}

/// `DELETE /admin/build-routing/ramp/{queue_name}`: clear the ramp of a
/// queue on each file. The base build stays.
async fn clear_build_ramp(
    State(state): State<ApiState>,
    headers: HeaderMap,
    Path(queue_name): Path<String>,
) -> Response {
    let name = queue_name.as_str();
    let written = write_each(&state, |handle| async move {
        handle.clear_build_ramp(name).await
    })
    .await;
    let errors = written.errors;
    let Some(policy) = written.applied.into_iter().flatten().last() else {
        if !errors.is_empty() {
            return all_failed(&errors);
        }
        return AutumnError::not_found_msg(format!(
            "no build policy registered for queue '{queue_name}'"
        ))
        .into_response();
    };
    audit(
        &state,
        &headers,
        OP_BUILD_RAMP_CLEAR,
        name,
        CLEAR_ROUTE,
        &errors,
        Caller::Api,
    )
    .await;
    let body = serde_json::to_value(&policy).unwrap_or(Value::Null);
    answer(StatusCode::OK, "policy", body, &errors)
}

/// `GET /admin/build-routing/compat`: the compat pairs of each file, with
/// the pairs that the files disagree on.
async fn list_build_compat(State(state): State<ApiState>) -> Response {
    let read = compat_read(&state).await;
    if read.read_none {
        let error = read.shard_errors.into_iter().next().map_or_else(
            || "invalid configuration: no shards configured".to_owned(),
            |error| error["error"].as_str().unwrap_or_default().to_owned(),
        );
        return AutumnError::service_unavailable_msg(error).into_response();
    }
    let diverged_pairs: Vec<Value> = read
        .diverged_pairs
        .iter()
        .map(|(build_id, compatible_with)| {
            json!({ "build_id": build_id, "compatible_with": compatible_with })
        })
        .collect();
    Json(json!({
        "entries": read.entries,
        "diverged_pairs": diverged_pairs,
        "shard_errors": read.shard_errors,
    }))
    .into_response()
}

/// The merged compat pairs of each file.
pub(super) struct CompatRead {
    /// The pairs, sorted by build and then by the compatible build.
    pub(super) entries: Vec<BuildCompatEntry>,
    /// The pairs that some files lack, in the order of `entries`.
    pub(super) diverged_pairs: Vec<(String, String)>,
    /// One body for each file that failed.
    pub(super) shard_errors: Vec<Value>,
    /// Whether no file answered.
    pub(super) read_none: bool,
}

/// Read the compat pairs of each file, and merge them as the Postgres
/// compat read does.
pub(super) async fn compat_read(state: &ApiState) -> CompatRead {
    let read = read_each(state, |handle| async move {
        handle.forward(ReadBuildCompat {}).await
    })
    .await;
    let read_none = read.rows.is_empty();
    let mut merged: HashMap<(String, String), BuildCompatEntry> = HashMap::new();
    let mut seen: Vec<HashSet<(String, String)>> = Vec::new();
    for entries in read.rows {
        let mut on_shard = HashSet::new();
        for entry in entries {
            let key = (entry.build_id.clone(), entry.compatible_with.clone());
            on_shard.insert(key.clone());
            merged
                .entry(key)
                .and_modify(|kept| {
                    if entry.declared_at > kept.declared_at {
                        *kept = entry.clone();
                    }
                })
                .or_insert(entry);
        }
        seen.push(on_shard);
    }
    let mut entries: Vec<BuildCompatEntry> = merged.into_values().collect();
    entries.sort_by(|a, b| {
        a.build_id
            .cmp(&b.build_id)
            .then(a.compatible_with.cmp(&b.compatible_with))
    });
    let diverged_pairs = if seen.len() > 1 {
        entries
            .iter()
            .map(|entry| (entry.build_id.clone(), entry.compatible_with.clone()))
            .filter(|key| seen.iter().any(|on_shard| !on_shard.contains(key)))
            .collect()
    } else {
        Vec::new()
    };
    CompatRead {
        entries,
        diverged_pairs,
        shard_errors: read.errors,
        read_none,
    }
}

/// `POST /admin/build-routing/compat`: declare on each file that a worker
/// of `build_id` may run the runs of `compatible_with`.
async fn declare_compat(
    State(state): State<ApiState>,
    headers: HeaderMap,
    Json(body): Json<SqliteDeclareCompatBody>,
) -> Response {
    let build_id = body.build_id.trim();
    let compatible_with = body.compatible_with.trim();
    if build_id.is_empty() || compatible_with.is_empty() {
        return AutumnError::bad_request_msg("build_id and compatible_with must not be empty")
            .into_response();
    }
    let written = write_each(&state, |handle| async move {
        handle.declare_build_compat(build_id, compatible_with).await
    })
    .await;
    let errors = written.errors;
    let Some(entry) = written.applied.into_iter().last() else {
        return all_failed(&errors);
    };
    let target = format!("{build_id}→{compatible_with}");
    audit(
        &state,
        &headers,
        OP_BUILD_COMPAT_DECLARE,
        &target,
        DECLARE_ROUTE,
        &errors,
        Caller::Api,
    )
    .await;
    let body = serde_json::to_value(&entry).unwrap_or(Value::Null);
    answer(StatusCode::CREATED, "entry", body, &errors)
}

/// `DELETE /admin/build-routing/compat/{build_id}/{compat_with}`: revoke a
/// compat pair on each file.
async fn revoke_compat(
    State(state): State<ApiState>,
    headers: HeaderMap,
    Path((build_id, compat_with)): Path<(String, String)>,
) -> Response {
    let (build, with) = (build_id.as_str(), compat_with.as_str());
    let written = write_each(&state, |handle| async move {
        handle.revoke_build_compat(build, with).await
    })
    .await;
    let errors = written.errors;
    if written.applied.is_empty() {
        return all_failed(&errors);
    }
    let revoked = written.applied.iter().any(|removed| *removed);
    let target = format!("{build_id}→{compat_with}");
    audit(
        &state,
        &headers,
        OP_BUILD_COMPAT_REVOKE,
        &target,
        REVOKE_ROUTE,
        &errors,
        Caller::Api,
    )
    .await;
    // The Postgres revoke body is flat, with the shard errors beside it.
    if errors.is_empty() {
        return Json(json!({ "revoked": revoked })).into_response();
    }
    (
        StatusCode::MULTI_STATUS,
        Json(json!({ "revoked": revoked, "shard_errors": errors })),
    )
        .into_response()
}

/// The merged reachability of `build_id` over each file.
///
/// A build that no file knows is safe to retire. A failed file fails the
/// check, so a missed file cannot hide an open run.
pub(super) async fn retire_check(
    state: &ApiState,
    build_id: &str,
) -> Result<BuildReachability, String> {
    let read = read_each(state, |handle| async move {
        handle.forward(ReadBuildReachability {}).await
    })
    .await;
    if let Some(error) = read.errors.into_iter().next() {
        return Err(error["error"].as_str().unwrap_or_default().to_owned());
    }
    Ok(merge_reachability(read.rows)
        .into_iter()
        .find(|reach| reach.build_id == build_id)
        .unwrap_or_else(|| BuildReachability {
            build_id: build_id.to_owned(),
            open_executions: 0,
            pending_tasks: 0,
            active_workers: 0,
            stale_workers: 0,
            safe_to_retire: true,
        }))
}

/// `POST /admin/build-routing/retire`: whether a build is safe to retire.
/// It reads the reachability of each file and writes nothing.
async fn retire_build(
    State(state): State<ApiState>,
    Json(body): Json<SqliteRetireBuildBody>,
) -> Response {
    let build_id = body.build_id.trim();
    if build_id.is_empty() {
        return AutumnError::bad_request_msg("build_id must not be empty").into_response();
    }
    let reach = match retire_check(&state, build_id).await {
        Ok(reach) => reach,
        Err(error) => return AutumnError::service_unavailable_msg(error).into_response(),
    };
    let status = if reach.safe_to_retire {
        StatusCode::OK
    } else {
        StatusCode::CONFLICT
    };
    let body = SqliteRetireBuildResponse {
        build_id: reach.build_id,
        safe_to_retire: reach.safe_to_retire,
        open_executions: reach.open_executions,
        pending_tasks: reach.pending_tasks,
    };
    (status, Json(body)).into_response()
}
