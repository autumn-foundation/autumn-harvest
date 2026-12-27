//! `GET /admin/metrics` on SQLite.
//!
//! The route keeps the Postgres path, content type and text. The Postgres
//! formatter writes the body, so the two backends cannot drift on a line.
//!
//! The file has two differences from a Postgres shard:
//!
//! - The counts read the activity tasks only. A workflow on this backend
//!   runs on the driver task, so it has no task row.
//! - `active_workers` is always `1` for each listed queue. The route reads
//!   no worker registry. A driver with a queue list or a task market serves
//!   only its polled queues. So a `1` does not prove that a process serves
//!   the queue. `GET /admin/queues/scaling` counts the live workers (#3195).
//!
//! A task that the driver hands to the task market counts by its market
//! row, as on `GET /admin/queues/scaling`. A task that waits is backlog. A
//! task that a process holds is in flight.

use autumn_harvest::queue::QueueScalingSignal;
use autumn_web::error::AutumnError;
use autumn_web::reexports::axum;
use axum::Router;
use axum::extract::State;
use axum::http::StatusCode;
use axum::response::{IntoResponse, Response};
use axum::routing::get;

use super::api::{ApiState, map_error};

/// The fixed `active_workers` value of each queue. It counts no live worker.
const DRIVER_WORKERS: i64 = 1;

/// The metrics route. It needs no admin, as on Postgres.
pub fn routes() -> Router<ApiState> {
    Router::new().route("/admin/metrics", get(prometheus_metrics))
}

/// `GET /admin/metrics`: the four queue gauges in the Prometheus text form.
async fn prometheus_metrics(State(state): State<ApiState>) -> Result<Response, AutumnError> {
    let now = jiff::Timestamp::now();
    let handle = state.handle()?;
    let key = super::market::claim_state::key_of(&handle);
    let file = handle
        .read(move |reader| {
            Ok(super::market::claim_state::FileCounts {
                key,
                counts: reader.queue_task_counts(now)?,
                remote: reader.remote_tasks(now)?,
            })
        })
        .await
        .map_err(map_error)?;
    let counts = super::market::claim_state::settle_counts(
        state.workers.get().map(std::sync::Arc::as_ref),
        state.flags.worker_stale_threshold(),
        vec![file],
    )
    .await
    .map_err(AutumnError::internal_server_error_msg)?;
    let signals: Vec<QueueScalingSignal> = counts
        .into_iter()
        .map(|row| QueueScalingSignal {
            queue: row.queue,
            backlog: row.backlog,
            in_flight: row.in_flight,
            scheduled: row.scheduled,
            active_workers: DRIVER_WORKERS,
        })
        .collect();
    Ok((
        StatusCode::OK,
        [("content-type", "text/plain; version=0.0.4; charset=utf-8")],
        crate::api::format_prometheus_metrics(&signals),
    )
        .into_response())
}
