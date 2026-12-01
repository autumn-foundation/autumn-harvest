//! Prometheus metrics, scaling signal and task priority routes.

use super::audit_list::audit_context;
use super::db_access::acquire_conn;
use super::errors::map_error;
use super::state::HarvestApiState;
use autumn_harvest::audit::{self, OP_TASK_REPRIORITIZE, STATUS_SUCCEEDED, TARGET_TASK};
use autumn_harvest::models::NewAuditRecord;
use autumn_harvest::types::Priority;
use autumn_web::error::AutumnError;
use autumn_web::reexports::axum;
use axum::extract::Path;
use axum::http::StatusCode;
use axum::response::IntoResponse;
use axum::{Extension, Json};
use serde::{Deserialize, Serialize};
use std::fmt::Write as _;

pub(super) async fn prometheus_metrics(
    Extension(api_state): Extension<HarvestApiState>,
) -> Result<axum::response::Response, AutumnError> {
    let signals = get_aggregated_scaling_signals(&api_state).await?;
    let body = format_prometheus_metrics(&signals);
    Ok((
        StatusCode::OK,
        [("content-type", "text/plain; version=0.0.4; charset=utf-8")],
        body,
    )
        .into_response())
}

#[expect(clippy::unwrap_used, reason = "`fmt::Write` for `String` never fails")]
pub(super) fn format_prometheus_metrics(
    signals: &[::autumn_harvest::queue::QueueScalingSignal],
) -> String {
    let mut out = String::new();

    writeln!(out, "# HELP harvest_queue_backlog Count of pending tasks ready for execution (scheduled_at <= NOW)").unwrap();
    writeln!(out, "# TYPE harvest_queue_backlog gauge").unwrap();
    for sig in signals {
        let escaped_queue = sig.queue.replace('\\', "\\\\").replace('"', "\\\"");
        writeln!(
            out,
            "harvest_queue_backlog{{queue=\"{}\"}} {}",
            escaped_queue, sig.backlog
        )
        .unwrap();
    }

    writeln!(
        out,
        "# HELP harvest_queue_in_flight Count of currently executing tasks"
    )
    .unwrap();
    writeln!(out, "# TYPE harvest_queue_in_flight gauge").unwrap();
    for sig in signals {
        let escaped_queue = sig.queue.replace('\\', "\\\\").replace('"', "\\\"");
        writeln!(
            out,
            "harvest_queue_in_flight{{queue=\"{}\"}} {}",
            escaped_queue, sig.in_flight
        )
        .unwrap();
    }

    writeln!(
        out,
        "# HELP harvest_queue_scheduled Count of future-scheduled tasks (scheduled_at > NOW)"
    )
    .unwrap();
    writeln!(out, "# TYPE harvest_queue_scheduled gauge").unwrap();
    for sig in signals {
        let escaped_queue = sig.queue.replace('\\', "\\\\").replace('"', "\\\"");
        writeln!(
            out,
            "harvest_queue_scheduled{{queue=\"{}\"}} {}",
            escaped_queue, sig.scheduled
        )
        .unwrap();
    }

    writeln!(out, "# HELP harvest_queue_active_workers Count of healthy, non-draining worker processes polling this queue").unwrap();
    writeln!(out, "# TYPE harvest_queue_active_workers gauge").unwrap();
    for sig in signals {
        let escaped_queue = sig.queue.replace('\\', "\\\\").replace('"', "\\\"");
        writeln!(
            out,
            "harvest_queue_active_workers{{queue=\"{}\"}} {}",
            escaped_queue, sig.active_workers
        )
        .unwrap();
    }

    out
}

pub(super) async fn get_aggregated_scaling_signals(
    api_state: &HarvestApiState,
) -> Result<Vec<::autumn_harvest::queue::QueueScalingSignal>, AutumnError> {
    use ::autumn_harvest::models::HarvestWorker;
    use ::autumn_harvest::schema::harvest_workers;
    use diesel::prelude::*;
    use diesel_async::RunQueryDsl;

    let pool = api_state.storage_pool().map_err(map_error)?;
    let stale_threshold = api_state.worker_stale_threshold();

    let mut task_stats: std::collections::HashMap<
        String,
        ::autumn_harvest::queue::QueueTaskCounts,
    > = std::collections::HashMap::new();
    let mut worker_stats: std::collections::HashMap<String, i64> = std::collections::HashMap::new();

    for (_shard, shard_pool) in pool.iter_shards() {
        let mut conn = acquire_conn(shard_pool).await?;

        let shard_counts = ::autumn_harvest::queue::queue_task_counts(&mut conn)
            .await
            .map_err(map_error)?;
        for stat in shard_counts {
            let entry = task_stats.entry(stat.queue.clone()).or_insert_with(|| {
                ::autumn_harvest::queue::QueueTaskCounts {
                    queue: stat.queue.clone(),
                    backlog: 0,
                    in_flight: 0,
                    scheduled: 0,
                }
            });
            entry.backlog += stat.backlog;
            entry.in_flight += stat.in_flight;
            entry.scheduled += stat.scheduled;
        }

        let workers = harvest_workers::table
            .select(HarvestWorker::as_select())
            .load::<HarvestWorker>(&mut conn)
            .await
            .map_err(|e| map_error(::autumn_harvest::error::database_error(e)))?;

        for w in workers {
            let health = ::autumn_harvest::workers::WorkerHealth::classify(
                w.last_heartbeat_at,
                stale_threshold,
            );
            let is_active = w.status == ::autumn_harvest::workers::WorkerStatus::Active.as_str()
                && health == ::autumn_harvest::workers::WorkerHealth::Healthy;
            let queues = if is_active { w.queues.as_array() } else { None };
            if let Some(queues) = queues {
                for q in queues {
                    if let Some(name) = q.as_str() {
                        *worker_stats.entry(name.to_string()).or_default() += 1;
                    }
                }
            }
        }
    }

    let mut all_queues: std::collections::HashSet<String> = std::collections::HashSet::new();
    all_queues.extend(task_stats.keys().cloned());
    all_queues.extend(worker_stats.keys().cloned());

    let mut signals = Vec::new();
    for q in all_queues {
        let task_stat = task_stats.get(&q);
        let active_workers = worker_stats.get(&q).copied().unwrap_or(0);
        signals.push(::autumn_harvest::queue::QueueScalingSignal {
            queue: q.clone(),
            backlog: task_stat.map_or(0, |s| s.backlog),
            in_flight: task_stat.map_or(0, |s| s.in_flight),
            scheduled: task_stat.map_or(0, |s| s.scheduled),
            active_workers,
        });
    }

    signals.sort_by(|a, b| a.queue.cmp(&b.queue));
    Ok(signals)
}

// ---------------------------------------------------------------------------
// PATCH /tasks/{id} — re-prioritize a pending task (issue #249)
// ---------------------------------------------------------------------------

#[derive(Debug, Deserialize)]
pub(super) struct PatchTaskPriorityRequest {
    priority: Priority,
}

#[derive(Debug, Serialize)]
struct PatchTaskPriorityResponse {
    task_id: uuid::Uuid,
    priority: String,
    /// `true` when the task row was updated; `false` when the task is in a
    /// terminal state (the row still exists but is no longer claimable).
    updated: bool,
}

pub(super) async fn patch_task_priority(
    Extension(api_state): Extension<HarvestApiState>,
    headers: axum::http::HeaderMap,
    Path(task_id_str): Path<String>,
    Json(request): Json<PatchTaskPriorityRequest>,
) -> Result<impl IntoResponse, AutumnError> {
    let (actor, source, request_id) = audit_context(&headers, &api_state);
    let route = "PATCH /tasks/{id}";

    let task_id = task_id_str
        .parse::<uuid::Uuid>()
        .map_err(|_| AutumnError::bad_request_msg(format!("invalid task id '{task_id_str}'")))?;

    let pool = api_state.storage_pool().map_err(map_error)?;

    // First pass: attempt the update across all shards.
    for (_shard, shard_pool) in pool.iter_shards() {
        let mut conn = acquire_conn(shard_pool).await?;
        let updated =
            autumn_harvest::queue::update_task_priority(&mut conn, task_id, request.priority)
                .await
                .map_err(map_error)?;

        if updated {
            let task_id_str_ref = task_id.to_string();
            let ar = NewAuditRecord {
                actor: &actor,
                operation: OP_TASK_REPRIORITIZE,
                target_type: TARGET_TASK,
                target_id: Some(task_id_str_ref.as_str()),
                route_or_command: route,
                request_id: request_id.as_deref(),
                idempotency_key: None,
                status: STATUS_SUCCEEDED,
                error_summary: None,
                shard_id: None,
                source: &source,
            };
            let _ = audit::insert_audit(&mut conn, &ar).await;
            return Ok((
                StatusCode::OK,
                Json(PatchTaskPriorityResponse {
                    task_id,
                    priority: request.priority.to_string(),
                    updated: true,
                }),
            )
                .into_response());
        }
    }

    // No shard updated the row. Check whether the task exists at all (terminal
    // state) or is simply not present (404).
    for (_shard, shard_pool) in pool.iter_shards() {
        let mut conn = acquire_conn(shard_pool).await?;
        let exists = autumn_harvest::queue::task_exists(&mut conn, task_id)
            .await
            .map_err(map_error)?;

        if exists {
            return Ok((
                StatusCode::OK,
                Json(PatchTaskPriorityResponse {
                    task_id,
                    priority: request.priority.to_string(),
                    updated: false,
                }),
            )
                .into_response());
        }
    }

    Err(AutumnError::not_found_msg(format!("task {task_id}")))
}
