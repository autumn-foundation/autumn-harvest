//! Queue fairness weight routes.

use super::audit_list::audit_context;
use super::db_access::acquire_conn;
use super::errors::map_error;
use super::list_query::observe_shards;
use super::queue_pause::{
    QueuePauseAuditCtx, prepare_queue_pause_targets, queue_pause_attach_partial,
    queue_pause_partial_status, reject_queue_pause, write_queue_pause_audit,
};
use super::state::HarvestApiState;
use crate::shard_fanout;
use autumn_harvest::audit::{
    OP_FAIRNESS_WEIGHT_CLEAR, OP_FAIRNESS_WEIGHT_SET, STATUS_FAILED, STATUS_SUCCEEDED,
};
use autumn_harvest::error::HarvestError;
use autumn_harvest::worker::DbPool;
use autumn_web::error::AutumnError;
use autumn_web::reexports::axum;
use axum::extract::Path;
use axum::extract::rejection::JsonRejection;
use axum::response::IntoResponse;
use axum::{Extension, Json};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::collections::BTreeMap;
use std::fmt::Write as _;

// ── Fairness key weights (issue #1976) ────────────────────────────────────────

/// Body of `POST /admin/queues/{queue_name}/fairness/{fairness_key}`.
///
/// An unknown field is a 400. A typo must not set a weight the caller did not
/// mean.
#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct SetFairnessWeightRequest {
    weight: f64,
}

/// The claim state of one fairness key on one shard.
#[derive(Debug, Serialize)]
struct ShardFairnessKeyState {
    shard_id: i32,
    #[serde(flatten)]
    state: ::autumn_harvest::fairness_keys::FairnessKeyState,
}

/// What one shard reports for `GET /admin/queues/{queue_name}/fairness`.
type ShardFairnessRows = (
    i32,
    Vec<::autumn_harvest::fairness_keys::FairnessWeight>,
    Vec<::autumn_harvest::fairness_keys::FairnessKeyState>,
);

/// Validate the path of a fairness weight write and resolve every shard.
///
/// The claim reads weights from the database of its own shard. So each write
/// goes to every shard, the same as a fleet-wide queue pause. On rejection the
/// audit row is written and a response is returned in `Err`.
#[allow(clippy::result_large_err)]
async fn prepare_fairness_weight_targets(
    api_state: &HarvestApiState,
    audit: &QueuePauseAuditCtx,
    queue_name: &str,
    fairness_key: &str,
    operation: &'static str,
    route: &'static str,
) -> Result<(String, Vec<(i32, DbPool)>, Vec<String>), axum::response::Response> {
    let prepared =
        prepare_queue_pause_targets(api_state, audit, queue_name, None, operation, route).await?;
    if let Err(error) = ::autumn_harvest::queue_fairness::validate_fairness_key(fairness_key) {
        let summary = format!("fairness key {fairness_key:?}: {error}");
        return Err(reject_queue_pause(
            api_state,
            audit,
            operation,
            route,
            queue_name,
            map_error(error),
            &summary,
        )
        .await);
    }
    Ok(prepared)
}

/// The audit context of a fairness weight write: the key, the weight, and
/// the shards that the write did not reach.
fn fairness_weight_audit_context(
    fairness_key: &str,
    weight: Option<f64>,
    failures: &[String],
) -> String {
    let mut context = format!("fairness_key: {fairness_key:?}");
    if let Some(weight) = weight {
        let _ = write!(context, " | weight: {weight}");
    }
    if !failures.is_empty() {
        let _ = write!(context, " | failures: {}", failures.join("; "));
    }
    context
}

/// `GET /admin/queues/{queue_name}/fairness` — weights and claim state.
///
/// Each shard keeps its own weights and state. `weights` holds one entry per
/// key, from the lowest shard that has it. `weights_uniform` is false when the
/// shards disagree. `state` holds the rows of every shard, each with its
/// `shard_id`.
pub(super) async fn get_queue_fairness_handler(
    Extension(api_state): Extension<HarvestApiState>,
    Path(queue_name): Path<String>,
) -> Result<Json<Value>, AutumnError> {
    let queue =
        ::autumn_harvest::queue_pause::validate_queue_name(&queue_name).map_err(map_error)?;
    let observations = observe_shards(&api_state, |shard_id, mut conn| {
        let queue = queue.clone();
        async move {
            let weights = ::autumn_harvest::fairness_keys::list_fairness_weights(&mut conn, &queue)
                .await
                .map_err(|e| e.to_string())?;
            let state = ::autumn_harvest::fairness_keys::list_fairness_state(&mut conn, &queue)
                .await
                .map_err(|e| e.to_string())?;
            Ok::<_, String>(vec![(shard_id, weights, state)])
        }
    })
    .await?;
    let collected = shard_fanout::collect_fanout_rows::<ShardFairnessRows>(observations);

    let mut weights = BTreeMap::new();
    let mut shard_views: Vec<Vec<(String, u64)>> = Vec::new();
    let mut state = Vec::new();
    for (shard_id, shard_weights, shard_state) in collected.rows {
        shard_views.push(
            shard_weights
                .iter()
                .map(|w| (w.fairness_key.clone(), w.weight.to_bits()))
                .collect(),
        );
        for weight in shard_weights {
            weights.entry(weight.fairness_key.clone()).or_insert(weight);
        }
        state.extend(shard_state.into_iter().map(|row| ShardFairnessKeyState {
            shard_id,
            state: row,
        }));
    }
    let weights_uniform = shard_views.windows(2).all(|pair| pair[0] == pair[1]);

    Ok(Json(serde_json::json!({
        "queue_name": queue,
        "weights": weights.into_values().collect::<Vec<_>>(),
        "weights_uniform": weights_uniform,
        "state": state,
        "status": collected.status,
        "unavailable_shards": collected.unavailable_shards,
    })))
}

/// Set one fairness weight on every target shard.
///
/// Returns the row from the first shard that applied it, and the first cap
/// rejection. Each shard that fails adds an entry to `failures`.
async fn apply_fairness_weight_across_shards(
    targets: &[(i32, DbPool)],
    queue: &str,
    fairness_key: &str,
    weight: f64,
    actor: &str,
    failures: &mut Vec<String>,
) -> (
    Option<::autumn_harvest::fairness_keys::FairnessWeight>,
    Option<String>,
    bool,
) {
    let mut applied = None;
    let mut cap_error = None;
    let mut outage = false;
    for (shard_id, pool) in targets {
        let mut conn = match acquire_conn(pool).await {
            Ok(conn) => conn,
            Err(e) => {
                failures.push(format!("shard {shard_id}: {e}"));
                outage = true;
                continue;
            }
        };
        match ::autumn_harvest::fairness_keys::set_fairness_weight(
            &mut conn,
            queue,
            fairness_key,
            weight,
            actor,
        )
        .await
        {
            Ok(row) => {
                applied.get_or_insert(row);
            }
            Err(HarvestError::Config(message)) => {
                failures.push(format!("shard {shard_id}: {message}"));
                cap_error.get_or_insert(message);
            }
            Err(e) => {
                failures.push(format!("shard {shard_id}: {e}"));
                outage = true;
            }
        }
    }
    (applied, cap_error, outage)
}

/// `POST /admin/queues/{queue_name}/fairness/{fairness_key}` — set a weight.
///
/// The weight applies at the next fair claim of the key. No worker restart is
/// needed. A write that reaches only some shards is a 207, the same as a
/// partial queue pause. Audited as `fairness.weight.set`, rejections included.
pub(super) async fn set_fairness_weight_handler(
    Extension(api_state): Extension<HarvestApiState>,
    Path((queue_name, fairness_key)): Path<(String, String)>,
    headers: axum::http::HeaderMap,
    body: Result<Json<SetFairnessWeightRequest>, JsonRejection>,
) -> axum::response::Response {
    const ROUTE: &str = "POST /admin/queues/{queue_name}/fairness/{fairness_key}";
    const OP: &str = OP_FAIRNESS_WEIGHT_SET;
    let audit = audit_context(&headers, &api_state);

    let weight = match body {
        Ok(Json(request)) => request.weight,
        Err(rejection) => {
            let summary = format!("invalid request body: {}", rejection.body_text());
            return reject_queue_pause(
                &api_state,
                &audit,
                OP,
                ROUTE,
                &queue_name,
                AutumnError::bad_request_msg(summary.clone()),
                &summary,
            )
            .await;
        }
    };
    if let Err(error) = ::autumn_harvest::queue_fairness::validate_fairness_weight(weight) {
        let summary = format!("fairness key {fairness_key:?}: {error}");
        return reject_queue_pause(
            &api_state,
            &audit,
            OP,
            ROUTE,
            &queue_name,
            map_error(error),
            &summary,
        )
        .await;
    }
    let (queue, targets, mut failures) = match prepare_fairness_weight_targets(
        &api_state,
        &audit,
        &queue_name,
        &fairness_key,
        OP,
        ROUTE,
    )
    .await
    {
        Ok(prepared) => prepared,
        Err(response) => return response,
    };
    let (actor, source, request_id) = audit;

    let (applied, cap_error, outage) = apply_fairness_weight_across_shards(
        &targets,
        &queue,
        &fairness_key,
        weight,
        &actor,
        &mut failures,
    )
    .await;

    let status = if applied.is_some() && failures.is_empty() {
        STATUS_SUCCEEDED
    } else {
        STATUS_FAILED
    };
    let context = fairness_weight_audit_context(&fairness_key, Some(weight), &failures);
    write_queue_pause_audit(
        &targets,
        &actor,
        &source,
        request_id.as_deref(),
        OP,
        ROUTE,
        &queue,
        None,
        status,
        Some(&context),
    )
    .await;

    let Some(row) = applied else {
        // A cap rejection on every shard is a 409, as on a partial cap: the
        // caller must clear an override first. Any other failure means an
        // outage, so it is a 500.
        if let Some(message) = cap_error.filter(|_| !outage) {
            return AutumnError::bad_request_msg(message)
                .with_status(axum::http::StatusCode::CONFLICT)
                .into_response();
        }
        return AutumnError::internal_server_error_msg(format!(
            "fairness weight set failed: {}",
            failures.join("; ")
        ))
        .into_response();
    };
    let partial = (!failures.is_empty()).then(|| failures.join("; "));
    let (mut status_code, ok, status) = queue_pause_partial_status(partial.as_deref());
    // A shard at the override cap refuses the key on every retry. A 207 says
    // "send again", so a cap miss is a 409: clear an override there first.
    if cap_error.is_some() {
        status_code = axum::http::StatusCode::CONFLICT;
    }
    let mut payload = serde_json::to_value(&row).unwrap_or(Value::Null);
    if let Some(map) = payload.as_object_mut() {
        map.insert("ok".to_string(), Value::Bool(ok));
        map.insert("status".to_string(), Value::String(status.to_string()));
    }
    queue_pause_attach_partial(&mut payload, partial);
    (status_code, Json(payload)).into_response()
}

/// `DELETE /admin/queues/{queue_name}/fairness/{fairness_key}` — clear a
/// weight.
///
/// The key goes back to the default weight at its next claim. Idempotent: a
/// key with no override returns 200 with `cleared: false`. Audited as
/// `fairness.weight.clear`, rejections included.
pub(super) async fn clear_fairness_weight_handler(
    Extension(api_state): Extension<HarvestApiState>,
    Path((queue_name, fairness_key)): Path<(String, String)>,
    headers: axum::http::HeaderMap,
) -> axum::response::Response {
    const ROUTE: &str = "DELETE /admin/queues/{queue_name}/fairness/{fairness_key}";
    const OP: &str = OP_FAIRNESS_WEIGHT_CLEAR;
    let audit = audit_context(&headers, &api_state);

    let (queue, targets, mut failures) = match prepare_fairness_weight_targets(
        &api_state,
        &audit,
        &queue_name,
        &fairness_key,
        OP,
        ROUTE,
    )
    .await
    {
        Ok(prepared) => prepared,
        Err(response) => return response,
    };
    let (actor, source, request_id) = audit;

    let mut any_ok = false;
    let mut cleared = false;
    for (shard_id, pool) in &targets {
        let mut conn = match acquire_conn(pool).await {
            Ok(conn) => conn,
            Err(e) => {
                failures.push(format!("shard {shard_id}: {e}"));
                continue;
            }
        };
        match ::autumn_harvest::fairness_keys::clear_fairness_weight(
            &mut conn,
            &queue,
            &fairness_key,
        )
        .await
        {
            Ok(removed) => {
                any_ok = true;
                cleared |= removed;
            }
            Err(e) => failures.push(format!("shard {shard_id}: {e}")),
        }
    }

    let status = if any_ok && failures.is_empty() {
        STATUS_SUCCEEDED
    } else {
        STATUS_FAILED
    };
    let context = fairness_weight_audit_context(&fairness_key, None, &failures);
    write_queue_pause_audit(
        &targets,
        &actor,
        &source,
        request_id.as_deref(),
        OP,
        ROUTE,
        &queue,
        None,
        status,
        Some(&context),
    )
    .await;

    if !any_ok {
        return AutumnError::internal_server_error_msg(format!(
            "fairness weight clear failed: {}",
            failures.join("; ")
        ))
        .into_response();
    }
    let partial = (!failures.is_empty()).then(|| failures.join("; "));
    let (status_code, ok, status) = queue_pause_partial_status(partial.as_deref());
    let mut payload = serde_json::json!({
        "ok": ok,
        "status": status,
        "queue_name": queue,
        "fairness_key": fairness_key,
        "cleared": cleared,
    });
    queue_pause_attach_partial(&mut payload, partial);
    (status_code, Json(payload)).into_response()
}

/// Merge per-shard pause rows into one entry per queue, preserving each shard's
/// own provenance (issue #619 review).
///
/// A fleet-wide pause writes one row per shard. So the common case must read as
/// "the payments queue is held", not N copies of it. But the shards' rows are
/// **not** guaranteed to agree. `pause_queue` is idempotent and deliberately
/// keeps the *original* reason and operator on a re-pause. So a fleet-wide hold
/// over a pre-existing shard-scoped hold leaves that shard with the older
/// story. So does pausing the same queue on two shards separately, which the
/// `shard_id` parameter explicitly supports. The first shard iterated would
/// then show the operator a reason and scope that are not true for part of
/// the fleet.
///
/// So the top-level provenance is the **earliest** hold. That rule is
/// deterministic, and the Vantage banner uses the same one, so the two surfaces
/// never disagree. `shards` carries every shard's own provenance.
/// `provenance_uniform` is a single field a script can gate on.
///
/// Uniformity compares `(reason, paused_by, scope_shard_id)` and deliberately
/// **not** `paused_at`. Each shard stamps its own `NOW()`, so `paused_at` would
/// report almost every healthy fleet-wide hold as divergent.
///
/// `effective_scope` is derived from `expected_shards`, not from the stored
/// `scope_shard_id`. A fleet-wide pause that reached only some shards writes
/// `scope_shard_id = NULL` on the shards it reached and **no row** on the rest.
/// So intent alone cannot tell a complete hold from a partial one that leaves
/// part of the fleet dispatching (issue #619 review). `scope_shard_id` is still
/// reported verbatim as the recorded intent.
pub(super) fn merge_paused_queue_rows(
    rows: Vec<(i32, ::autumn_harvest::queue_pause::PausedQueue)>,
    expected_shards: &[i32],
) -> Vec<Value> {
    let mut by_queue: std::collections::BTreeMap<
        String,
        Vec<(i32, ::autumn_harvest::queue_pause::PausedQueue)>,
    > = std::collections::BTreeMap::new();
    for (shard_id, row) in rows {
        by_queue
            .entry(row.queue_name.clone())
            .or_default()
            .push((shard_id, row));
    }

    by_queue
        .into_values()
        .map(|mut shard_rows| {
            shard_rows.sort_by_key(|(shard_id, _)| *shard_id);

            // Deterministic top-level summary: the hold that started first.
            // Tie-broken by shard id so the choice never depends on fan-out order.
            #[expect(clippy::expect_used, reason = "each group has at least one row")]
            let earliest = shard_rows
                .iter()
                .min_by_key(|(shard_id, row)| (row.paused_at, *shard_id))
                .map(|(_, row)| row)
                .expect("group is non-empty by construction");

            let uniform = shard_rows.iter().all(|(_, row)| {
                row.reason == earliest.reason
                    && row.paused_by == earliest.paused_by
                    && row.scope_shard_id == earliest.scope_shard_id
            });
            let held_total: i64 = shard_rows.iter().map(|(_, row)| row.held_task_count).sum();

            let holding: Vec<i32> = shard_rows.iter().map(|(shard_id, _)| *shard_id).collect();
            let scopes: Vec<Option<i32>> = shard_rows
                .iter()
                .map(|(_, row)| row.scope_shard_id)
                .collect();
            let coverage = ::autumn_harvest::queue_pause::classify_pause_coverage(
                &holding,
                &scopes,
                expected_shards,
            );

            serde_json::json!({
                "queue_name": earliest.queue_name,
                "reason": earliest.reason,
                "paused_by": earliest.paused_by,
                "paused_at": earliest.paused_at,
                "scope_shard_id": earliest.scope_shard_id,
                "effective_scope": coverage,
                "held_task_count": held_total,
                "provenance_uniform": uniform,
                "shards": shard_rows
                    .iter()
                    .map(|(shard_id, row)| serde_json::json!({
                        "shard_id": shard_id,
                        "reason": row.reason,
                        "paused_by": row.paused_by,
                        "paused_at": row.paused_at,
                        "scope_shard_id": row.scope_shard_id,
                        "held_task_count": row.held_task_count,
                    }))
                    .collect::<Vec<_>>(),
            })
        })
        .collect()
}
