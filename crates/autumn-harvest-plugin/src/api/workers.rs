//! Worker list, health and drain routes.

use super::audit_list::audit_context;
use super::db_access::acquire_conn;
use super::errors::map_error;
use super::list_query::{fanout_list_json, observe_shards};
use super::state::HarvestApiState;
use crate::shard_fanout::{FanoutRows, collect_fanout_rows};
use autumn_harvest::audit::{
    self, OP_WORKER_DRAIN, STATUS_FAILED, STATUS_SUCCEEDED, TARGET_WORKER,
};
use autumn_harvest::error::HarvestError;
use autumn_harvest::models::NewAuditRecord;
use autumn_harvest::workers::{
    DrainPreviewItem, DrainResponse, FleetHealth, PinnedExecutionRow, WorkerFilters, WorkerRow,
    get_worker, list_pinned_executions, list_workers, parse_worker_filters, preview_item_from_row,
    read_draining_worker_deadline, request_drain,
};
use autumn_web::error::AutumnError;
use autumn_web::reexports::axum;
use axum::extract::Path;
use axum::{Extension, Json};
use serde::Deserialize;
use serde_json::Value;

/// Deduplicate worker rows across shards, keeping the freshest snapshot per `worker_id`.
///
/// A multi-shard worker has a row in each assigned shard's `harvest_workers` table, with its own
/// heartbeat. So the same `worker_id` appears once per shard, with possibly different health. The
/// first-seen row could let a stale copy on a lower shard mask a healthy heartbeat on a higher one.
/// The per-shard filter matches the advertised `shard_assignments` JSON, not the source shard. So
/// it could even return a non-source copy for `?shard_id=` queries. The freshest row has the latest
/// `last_heartbeat_at` and shows the true liveness.
pub fn dedup_workers_by_freshest(rows: Vec<WorkerRow>) -> Vec<WorkerRow> {
    dedup_worker_sources_by_freshest(rows.into_iter().map(|row| (0, row)).collect())
        .into_iter()
        .map(|(_, row)| row)
        .collect()
}

/// Deduplicate worker rows fanned out across shards, keeping the freshest snapshot per `worker_id`
/// **and** the shard id that snapshot was read from.
///
/// [`dedup_workers_by_freshest`] discards the source shard. Its callers do not need it. Fleet
/// health's `by_shard` tally does. An empty-array (auto/legacy) `shard_assignments` row covers
/// whatever shard it was read from. Dedup collapses a multi-shard fan-out to one row per worker, so
/// that row must still say which shard it came from.
pub fn dedup_worker_sources_by_freshest(rows: Vec<(i32, WorkerRow)>) -> Vec<(i32, WorkerRow)> {
    let mut by_id: std::collections::HashMap<String, (i32, WorkerRow)> =
        std::collections::HashMap::new();
    for (source_shard_id, row) in rows {
        match by_id.get(&row.worker.worker_id) {
            // Keep the existing entry only if it is at least as fresh.
            Some((_, existing))
                if existing.worker.last_heartbeat_at >= row.worker.last_heartbeat_at => {}
            _ => {
                by_id.insert(row.worker.worker_id.clone(), (source_shard_id, row));
            }
        }
    }
    by_id.into_values().collect()
}

/// Tally worker counts per shard from a deduped, source-tagged worker list.
///
/// An empty `shard_assignments` array covers whatever shard the row was read from, so it is
/// attributed to `source_shard_id`. A non-empty array is the worker's own explicit claim. It is
/// attributed to every shard it names, regardless of source. A malformed (non-array) value is
/// corrupt, not legacy, and is attributed to nothing.
pub fn tally_by_shard(rows: &[(i32, WorkerRow)]) -> std::collections::HashMap<i32, usize> {
    let mut by_shard: std::collections::HashMap<i32, usize> = std::collections::HashMap::new();
    for (source_shard_id, row) in rows {
        let Some(shards) = row.worker.shard_assignments.as_array() else {
            continue;
        };
        if shards.is_empty() {
            *by_shard.entry(*source_shard_id).or_default() += 1;
        } else {
            for s in shards {
                if let Some(id) = s.as_i64().and_then(|v| i32::try_from(v).ok()) {
                    *by_shard.entry(id).or_default() += 1;
                }
            }
        }
    }
    by_shard
}

/// The `capable_of` value of a worker list query, if any.
pub fn capable_of(pairs: &[(String, String)]) -> Option<&str> {
    pairs
        .iter()
        .find(|(k, _)| k == "capable_of")
        .map(|(_, v)| v.as_str())
}

/// Keep the rows whose freshest snapshot matches the snapshot filters.
///
/// `status` is the status filter. The drain preview passes its own default
/// there. The caller runs it after the dedup of the shard rows.
pub fn retain_snapshot_filters(
    rows: &mut Vec<WorkerRow>,
    filters: &WorkerFilters,
    status: Option<&str>,
) {
    if let Some(status) = status {
        rows.retain(|w| w.worker.status == status);
    }
    if let Some(health) = filters.health {
        rows.retain(|w| w.health == health);
    }
    if let Some(ref build_id) = filters.build_id {
        rows.retain(|w| &w.worker.build_id == build_id);
    }
    if let Some(ref deployment_name) = filters.deployment_name {
        rows.retain(|w| w.worker.deployment_name.as_deref() == Some(deployment_name.as_str()));
    }
}

/// What `capable_of` reads of an activity: its default queue and its
/// `requires`.
#[derive(Debug, Clone, Copy)]
pub struct Capability<'a> {
    pub default_queue: Option<&'a str>,
    pub requires: Option<&'a str>,
}

impl<'a> Capability<'a> {
    /// The capability of `activity`.
    pub const fn of(activity: &'a autumn_harvest::info::ActivityInfo) -> Self {
        Self {
            default_queue: activity.default_queue,
            requires: activity.requires,
        }
    }
}

/// Keep the rows of the workers that can run `activity`.
///
/// A worker can run it when it polls the target queue and its labels meet
/// the `requires` of the activity. An unknown activity keeps no row.
pub fn retain_capable_of(
    rows: &mut Vec<WorkerRow>,
    queue: Option<&str>,
    activity: Option<Capability<'_>>,
) {
    let Some(activity) = activity else {
        rows.clear();
        return;
    };
    let target_queue = queue.unwrap_or_else(|| activity.default_queue.unwrap_or("default"));
    let parsed_reqs = activity
        .requires
        .and_then(|req_str| autumn_harvest::eligibility::parse_requirements(req_str).ok());

    rows.retain(|w| {
        let is_subscribed = w
            .worker
            .queues
            .as_array()
            .is_some_and(|arr| arr.iter().any(|v| v.as_str() == Some(target_queue)));
        if !is_subscribed {
            return false;
        }

        if activity.requires.is_some() && parsed_reqs.is_none() {
            return false;
        }

        parsed_reqs.as_ref().is_none_or(|reqs| {
            let worker_labels =
                autumn_harvest::payload_codec::string_valued_labels(&w.worker.labels);
            autumn_harvest::eligibility::matches_requirements(reqs, &worker_labels)
        })
    });
}

/// Sort the rows by worker id, then keep the first `limit`.
pub fn sort_and_limit(rows: &mut Vec<WorkerRow>, limit: i64) {
    rows.sort_by(|a, b| a.worker.worker_id.cmp(&b.worker.worker_id));
    rows.truncate(usize::try_from(limit).unwrap_or(usize::MAX));
}

/// The body of `GET /workers/health` from deduped, source-tagged rows.
pub fn fleet_health_json(
    all_workers: &[(i32, WorkerRow)],
    status: crate::shard_fanout::FanoutStatus,
    unavailable_shards: &[crate::shard_fanout::UnavailableShard],
) -> Result<Json<Value>, AutumnError> {
    let mut combined = FleetHealth {
        healthy: 0,
        stale: 0,
        draining: 0,
        by_queue: std::collections::HashMap::new(),
        by_shard: tally_by_shard(all_workers),
    };

    for (_source_shard_id, row) in all_workers {
        match row.health {
            autumn_harvest::workers::WorkerHealth::Healthy => combined.healthy += 1,
            autumn_harvest::workers::WorkerHealth::Stale => combined.stale += 1,
        }
        if row.worker.status == autumn_harvest::workers::WorkerStatus::Draining.as_str() {
            combined.draining += 1;
        }
        if let Some(queues) = row.worker.queues.as_array() {
            for q in queues {
                if let Some(name) = q.as_str() {
                    *combined.by_queue.entry(name.to_string()).or_default() += 1;
                }
            }
        }
    }

    // `FleetHealth`'s existing fields (`healthy`/`stale`/…) stay at the top level (additive, no
    // wrapping); `status` + `unavailable_shards` ride alongside. `FleetHealth` has none of those
    // field names, so there is no collision. Empty/`complete` on the happy path.
    let mut value =
        serde_json::to_value(&combined).map_err(|e| map_error(HarvestError::from(e)))?;
    if let Value::Object(map) = &mut value {
        map.insert(
            "status".to_string(),
            serde_json::to_value(status).map_err(|e| map_error(HarvestError::from(e)))?,
        );
        map.insert(
            "unavailable_shards".to_string(),
            serde_json::to_value(unavailable_shards)
                .map_err(|e| map_error(HarvestError::from(e)))?,
        );
    }
    Ok(Json(value))
}

/// The deadline of a drain request, and whether the operator set it.
///
/// With no `deadline_at`, the deadline is the worker shutdown timeout from
/// now. An operator always gets a finite drain window.
///
/// # Errors
///
/// `400` when `deadline_at` is not an RFC 3339 time.
pub fn drain_deadline(
    request: &DrainWorkerRequest,
    api_state: &HarvestApiState,
) -> Result<(Option<jiff::Timestamp>, bool), AutumnError> {
    if let Some(raw) = &request.deadline_at {
        let dt = autumn_harvest::time::parse::rfc3339(raw).map_err(|_| {
            AutumnError::bad_request_msg(format!(
                "invalid deadline_at '{raw}'; expected RFC 3339 (e.g. 2026-05-09T12:00:00Z)"
            ))
        })?;
        return Ok((Some(dt), true));
    }
    let timeout = api_state.worker_shutdown_timeout();
    // The bound keeps the `chrono` range. A deadline past the jiff range
    // saturates, where `chrono` reached a far year.
    let computed = autumn_harvest::time::from_std_bounded(timeout).map(|d| {
        jiff::Timestamp::now()
            .checked_add(d)
            .unwrap_or(jiff::Timestamp::MAX)
    });
    Ok((computed, false))
}

pub(super) async fn list_workers_handler(
    Extension(api_state): Extension<HarvestApiState>,
    axum::extract::RawQuery(raw_query): axum::extract::RawQuery,
) -> Result<Json<Value>, AutumnError> {
    let pairs = crate::strict_query::decode_or_autumn_error(raw_query.as_deref())?;
    let filters = parse_worker_filters_api(&pairs)?;
    let stale_threshold = api_state.worker_stale_threshold();

    // The per-shard load drops the snapshot filters (status, health, build_id, deployment_name) and
    // applies them after dedup. The shard rows of one worker can disagree on status or health. A
    // per-shard filter could keep a stale Active copy and drop the freshest Draining row. That
    // returns the obsolete snapshot. The queue filter stays here, because it reads the advertised
    // JSON, which is the same on every row. `shard_id` is dropped here and reapplied later,
    // source-aware. It is NOT shard-invariant. An empty-array (auto/legacy) row covers whatever
    // shard it was read from. The fan-out reads such rows from every other shard too, so a check
    // against the requested shard would match falsely. The per-shard limit is i64::MAX, so
    // `list_workers` truncates nothing before the global sort and truncate below.
    let requested_shard_id = filters.shard_id;
    let per_shard_filters = WorkerFilters {
        limit: i64::MAX,
        status: None,
        health: None,
        build_id: None,
        deployment_name: None,
        shard_id: None,
        ..filters.clone()
    };
    // Collect-and-continue so an unreachable shard degrades to a `200 partial` naming
    // `unavailable_shards` rather than a `500`.
    let observations = observe_shards(&api_state, |source_shard_id, mut conn| {
        let per_shard_filters = per_shard_filters.clone();
        async move {
            let mut rows = list_workers(&mut conn, &per_shard_filters, stale_threshold)
                .await
                .map_err(|e| e.to_string())?;
            // Evaluate shard coverage against the shard this row was actually read from. Do not
            // evaluate it blindly against the caller's requested shard. See the source-aware
            // predicate doc above.
            if let Some(requested) = requested_shard_id {
                rows.retain(|r| {
                    autumn_harvest::workers::shard_assignments_cover_from_source(
                        &r.worker.shard_assignments,
                        source_shard_id,
                        requested,
                    )
                });
            }
            Ok(rows)
        }
    })
    .await?;
    let FanoutRows {
        rows: results,
        status,
        unavailable_shards,
    } = collect_fanout_rows(observations);

    // A multi-shard worker registers a row in every shard's harvest_workers
    // table. Dedup by worker_id, keeping the freshest per-shard snapshot so each
    // physical worker appears exactly once with its true liveness.
    let mut results = dedup_workers_by_freshest(results);

    // Now apply the snapshot-dependent filters against the freshest snapshot.
    retain_snapshot_filters(&mut results, &filters, filters.status.as_deref());
    if let Some(act_name) = capable_of(&pairs) {
        let runtime = api_state.runtime().ok();
        let activity = runtime
            .as_ref()
            .and_then(|runtime| runtime.registry().activities.get(act_name))
            .map(Capability::of);
        retain_capable_of(&mut results, filters.queue.as_deref(), activity);
    }

    // Sort by worker_id for deterministic output across shards, then apply the
    // real limit globally.
    sort_and_limit(&mut results, filters.limit);
    // Bare array on the happy path; degraded envelope naming `unavailable_shards` when a shard was
    // unreachable.
    fanout_list_json("workers", results, status, &unavailable_shards)
}

pub(super) async fn get_worker_handler(
    Extension(api_state): Extension<HarvestApiState>,
    Path(worker_id): Path<String>,
) -> Result<Json<WorkerRow>, AutumnError> {
    let stale_threshold = api_state.worker_stale_threshold();
    let pool = api_state.storage_pool().map_err(map_error)?;

    // Fan out across all shards. A multi-shard worker has a row per shard, each with its own
    // status, health and RUNNING task ids. Keep the freshest row (max last_heartbeat_at) and union
    // active_task_ids over every shard. The detail view is then current and complete. Skip an
    // unavailable shard rather than return 500. The worker may live on a reachable shard.
    let mut freshest: Option<WorkerRow> = None;
    let mut active_task_ids: Vec<uuid::Uuid> = Vec::new();
    for (_shard, shard_pool) in pool.iter_shards() {
        let Ok(mut conn) = acquire_conn(shard_pool).await else {
            continue;
        };
        if let Some(row) = get_worker(&mut conn, &worker_id, stale_threshold)
            .await
            .map_err(map_error)?
        {
            active_task_ids.extend(row.active_task_ids.iter().copied());
            freshest = Some(match freshest.take() {
                Some(existing)
                    if existing.worker.last_heartbeat_at >= row.worker.last_heartbeat_at =>
                {
                    existing
                }
                _ => row,
            });
        }
    }

    match freshest {
        Some(mut row) => {
            active_task_ids.sort_unstable();
            active_task_ids.dedup();
            row.active_task_ids = active_task_ids;
            Ok(Json(row))
        }
        None => Err(AutumnError::not_found_msg(format!("worker '{worker_id}'"))),
    }
}

/// `GET /workers/{worker_id}/pinned`
///
/// Lists executions soft-pinned to the worker by sticky routing. An execution appears while its
/// `sticky_worker_id` points at this worker. That starts when the worker parks a follow-up task for
/// it. It ends when the execution completes, or another worker reclaims it after lease expiry.
///
/// Returns an empty array (not 404) if the worker exists but has no pinned
/// executions.
pub(super) async fn worker_pinned_executions_handler(
    Extension(api_state): Extension<HarvestApiState>,
    Path(worker_id): Path<String>,
) -> Result<Json<Vec<PinnedExecutionRow>>, AutumnError> {
    let pool = api_state.storage_pool().map_err(map_error)?;
    let mut results = Vec::new();

    for (_shard, shard_pool) in pool.iter_shards() {
        let mut conn = acquire_conn(shard_pool).await?;
        let mut rows = list_pinned_executions(&mut conn, &worker_id)
            .await
            .map_err(map_error)?;
        results.append(&mut rows);
    }

    results.sort_by_key(|r| r.started_at);
    Ok(Json(results))
}

pub(super) async fn workers_health(
    Extension(api_state): Extension<HarvestApiState>,
) -> Result<Json<Value>, AutumnError> {
    let stale_threshold = api_state.worker_stale_threshold();
    let per_shard_filters = WorkerFilters {
        limit: i64::MAX,
        ..WorkerFilters::default()
    };

    // Collect worker rows from every shard, tagged with the source shard. Dedup by worker_id, so a
    // multi-shard worker counts once in the healthy/stale/draining/by_shard totals. The source tag
    // survives dedup. `by_shard` needs it to attribute an empty-array (auto/legacy) row to its real
    // shard.
    //
    // An unreachable shard is named in `unavailable_shards`. The totals cover the reachable shards,
    // and the check does not fail with `500`.
    let observations = observe_shards(&api_state, |source_shard_id, mut conn| {
        let per_shard_filters = per_shard_filters.clone();
        async move {
            let rows = list_workers(&mut conn, &per_shard_filters, stale_threshold)
                .await
                .map_err(|e| e.to_string())?;
            Ok(rows.into_iter().map(|row| (source_shard_id, row)).collect())
        }
    })
    .await?;
    let FanoutRows {
        rows: all_workers,
        status,
        unavailable_shards,
    } = collect_fanout_rows(observations);

    // Keep the freshest snapshot per worker_id. A stale copy on one shard then never masks a
    // healthy heartbeat on another.
    let all_workers = dedup_worker_sources_by_freshest(all_workers);

    fleet_health_json(&all_workers, status, &unavailable_shards)
}

/// Parse worker query-string parameters, mapping errors to `400 Bad Request`.
pub fn parse_worker_filters_api(pairs: &[(String, String)]) -> Result<WorkerFilters, AutumnError> {
    parse_worker_filters(pairs).map_err(AutumnError::bad_request_msg)
}

/// Request body for `POST /workers/{worker_id}/drain`.
#[derive(Debug, Deserialize)]
pub struct DrainWorkerRequest {
    /// Optional ISO 8601 deadline by which the worker must have drained.
    /// When absent the server uses its configured worker shutdown timeout.
    #[serde(default)]
    pub deadline_at: Option<String>,
}

/// Relative significance of a drain outcome when aggregating the per-shard rows
/// of one multi-shard worker. A row newly transitioned (`Accepted`) is the most
/// informative overall signal; `NotFound` never reaches the aggregate.
const fn drain_outcome_rank(outcome: autumn_harvest::workers::DrainOutcome) -> u8 {
    use autumn_harvest::workers::DrainOutcome;
    match outcome {
        DrainOutcome::Accepted => 4,
        DrainOutcome::StaleWorker => 3,
        DrainOutcome::AlreadyDraining => 2,
        DrainOutcome::AlreadyStopped => 1,
        DrainOutcome::NotFound => 0,
    }
}

/// Merge the drain results of two shard rows of one worker.
///
/// Keep the most significant outcome, the larger in-flight count, the union of
/// served shard ids, and the first non-null deadline.
pub(super) fn merge_drain_responses(mut acc: DrainResponse, other: DrainResponse) -> DrainResponse {
    if drain_outcome_rank(other.outcome) > drain_outcome_rank(acc.outcome) {
        acc.outcome = other.outcome;
    }
    acc.in_flight_count = acc.in_flight_count.max(other.in_flight_count);
    for shard in other.shard_ids {
        if !acc.shard_ids.contains(&shard) {
            acc.shard_ids.push(shard);
        }
    }
    if acc.drain_deadline_at.is_none() {
        acc.drain_deadline_at = other.drain_deadline_at;
    }
    acc
}

#[allow(clippy::too_many_lines)]
pub(super) async fn request_drain_handler(
    Extension(api_state): Extension<HarvestApiState>,
    headers: axum::http::HeaderMap,
    Path(worker_id): Path<String>,
    Json(request): Json<DrainWorkerRequest>,
) -> Result<Json<DrainResponse>, AutumnError> {
    let (actor, source, request_id) = audit_context(&headers, &api_state);
    let stale_threshold = api_state.worker_stale_threshold();
    let pool = api_state.storage_pool().map_err(map_error)?;

    // Track whether the deadline is operator-supplied, to avoid
    // shortening an existing window when re-draining without --deadline.
    let (deadline_at, deadline_is_explicit) = drain_deadline(&request, &api_state)?;

    // A non-explicit re-drain (omitted or default deadline) reuses the earliest
    // deadline stored on any Draining shard row of this worker. A fresh default
    // on a lagging Active row would extend the drain window. The heartbeat task
    // treats a new drain_deadline_at as a new drain command. It resets its local
    // shutdown Instant to that value and pushes the deadline out silently.
    let deadline_at = if deadline_is_explicit {
        deadline_at
    } else {
        let mut earliest: Option<jiff::Timestamp> = None;
        for (_, shard_pool) in pool.iter_shards() {
            let Ok(mut conn) = acquire_conn(shard_pool).await else {
                continue;
            };
            if let Ok(Some(stored)) = read_draining_worker_deadline(&mut conn, &worker_id).await {
                earliest = Some(earliest.map_or(stored, |e| e.min(stored)));
            }
        }
        earliest.or(deadline_at)
    };

    // Fan the drain out to EVERY reachable shard with a row for this worker. A multi-shard worker
    // runs one heartbeat per shard, and any of them starts graceful shutdown when it sees
    // `Draining`. If only the first row changed, a broken heartbeat to that shard could leave the
    // worker polling while another shard's row stays `Active`. A connection failure on one shard is
    // recorded as unavailable and does not abort the request.
    let mut unavailable_shards: Vec<i32> = Vec::new();
    let mut aggregate: Option<DrainResponse> = None;
    for (shard_id, shard_pool) in pool.iter_shards() {
        let Ok(mut conn) = acquire_conn(shard_pool).await else {
            unavailable_shards.push(shard_id.as_i32());
            continue;
        };

        let response = request_drain(
            &mut conn,
            &worker_id,
            deadline_at,
            deadline_is_explicit,
            stale_threshold,
        )
        .await
        .map_err(map_error)?;

        if response.outcome == autumn_harvest::workers::DrainOutcome::NotFound {
            continue;
        }

        // Worker found on this shard — audit the transition scoped to it.
        let ar = NewAuditRecord {
            actor: &actor,
            source: &source,
            operation: OP_WORKER_DRAIN,
            target_type: TARGET_WORKER,
            target_id: Some(worker_id.as_str()),
            route_or_command: "POST /workers/{worker_id}/drain",
            request_id: request_id.as_deref(),
            idempotency_key: None,
            status: STATUS_SUCCEEDED,
            error_summary: None,
            shard_id: Some(shard_id.as_i32()),
        };
        audit::insert_audit(&mut conn, &ar)
            .await
            .map_err(map_error)?;

        aggregate = Some(match aggregate.take() {
            None => response,
            Some(acc) => merge_drain_responses(acc, response),
        });
    }

    if let Some(mut response) = aggregate {
        response.shard_ids.sort_unstable();
        response.shard_ids.dedup();
        response.unavailable_shards = unavailable_shards;
        return Ok(Json(response));
    }

    // Worker not found on any reachable shard. If some shards were unavailable
    // the worker may live there — return a degraded 200 rather than 404.
    // Write an audit record on any reachable shard so the attempt is traceable
    // even when the owning shard is down.
    if !unavailable_shards.is_empty() {
        'audit: for (_shard_id, shard_pool) in pool.iter_shards() {
            if let Ok(mut conn) = acquire_conn(shard_pool).await {
                let ar = NewAuditRecord {
                    actor: &actor,
                    source: &source,
                    operation: OP_WORKER_DRAIN,
                    target_type: TARGET_WORKER,
                    target_id: Some(worker_id.as_str()),
                    route_or_command: "POST /workers/{worker_id}/drain",
                    request_id: request_id.as_deref(),
                    idempotency_key: None,
                    status: STATUS_FAILED,
                    error_summary: Some(
                        "degraded: worker not found on reachable shards; may exist on unavailable shard",
                    ),
                    shard_id: None,
                };
                let _ = audit::insert_audit(&mut conn, &ar).await;
                break 'audit;
            }
        }
        return Ok(Json(DrainResponse {
            worker_id: worker_id.clone(),
            outcome: autumn_harvest::workers::DrainOutcome::NotFound,
            in_flight_count: 0,
            drain_deadline_at: None,
            shard_ids: vec![],
            unavailable_shards,
        }));
    }

    // All shards reachable but the worker ID was absent on every one.
    // Write an audit record on any available shard so that
    // `harvest audit list --operation worker.drain --target-id <id>`
    // shows the attempted drain even for a 404 response.
    'audit: for (_shard_id, shard_pool) in pool.iter_shards() {
        if let Ok(mut conn) = acquire_conn(shard_pool).await {
            let ar = NewAuditRecord {
                actor: &actor,
                source: &source,
                operation: OP_WORKER_DRAIN,
                target_type: TARGET_WORKER,
                target_id: Some(worker_id.as_str()),
                route_or_command: "POST /workers/{worker_id}/drain",
                request_id: request_id.as_deref(),
                idempotency_key: None,
                status: STATUS_FAILED,
                error_summary: Some("worker not found"),
                shard_id: None,
            };
            let _ = audit::insert_audit(&mut conn, &ar).await;
            break 'audit;
        }
    }
    Err(AutumnError::not_found_msg(format!("worker '{worker_id}'")))
}

pub(super) async fn drain_preview_handler(
    Extension(api_state): Extension<HarvestApiState>,
    axum::extract::RawQuery(raw_query): axum::extract::RawQuery,
) -> Result<Json<Vec<DrainPreviewItem>>, AutumnError> {
    let pairs = crate::strict_query::decode_or_autumn_error(raw_query.as_deref())?;
    let filters = parse_worker_filters_api(&pairs)?;
    let stale_threshold = api_state.worker_stale_threshold();
    let pool = api_state.storage_pool().map_err(map_error)?;

    // Load worker rows per shard WITHOUT snapshot-dependent filters, and dedup by freshest
    // snapshot, exactly as /workers does. Otherwise a stale Active copy on one shard could be
    // retained. The fresher Draining/Stopped row on another shard would then be filtered out before
    // dedup. The preview's own filters (default-Active status plus any requested
    // status/health/build/ deployment) and the limit are applied globally against the freshest row.
    // `shard_id` is dropped here and reapplied source-aware below, exactly as `/workers` does — see
    // the comment in `list_workers_handler`.
    let requested_shard_id = filters.shard_id;
    let per_shard_filters = WorkerFilters {
        limit: i64::MAX,
        status: None,
        health: None,
        build_id: None,
        deployment_name: None,
        shard_id: None,
        ..filters.clone()
    };
    let mut rows: Vec<WorkerRow> = Vec::new();
    for (source_shard_id, shard_pool) in pool.iter_shards() {
        let mut conn = acquire_conn(shard_pool).await?;
        let mut shard_rows = list_workers(&mut conn, &per_shard_filters, stale_threshold)
            .await
            .map_err(map_error)?;
        if let Some(requested) = requested_shard_id {
            shard_rows.retain(|r| {
                autumn_harvest::workers::shard_assignments_cover_from_source(
                    &r.worker.shard_assignments,
                    source_shard_id.as_i32(),
                    requested,
                )
            });
        }
        rows.append(&mut shard_rows);
    }
    let mut rows = dedup_workers_by_freshest(rows);

    // Default to Active-only (workers that would be *newly* drained) unless the
    // caller asked for an explicit status — matching drain_preview's contract.
    let status_filter = filters.status.clone().unwrap_or_else(|| {
        autumn_harvest::workers::WorkerStatus::Active
            .as_str()
            .to_string()
    });
    retain_snapshot_filters(&mut rows, &filters, Some(&status_filter));
    sort_and_limit(&mut rows, filters.limit);
    let results: Vec<DrainPreviewItem> = rows.iter().map(preview_item_from_row).collect();
    Ok(Json(results))
}
