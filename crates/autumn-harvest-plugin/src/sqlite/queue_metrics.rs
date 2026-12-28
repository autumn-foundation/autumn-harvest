//! `GET /admin/metrics` on SQLite.
//!
//! The route keeps the Postgres path, content type and text. The Postgres
//! formatter writes the body, so the two backends cannot drift on a line.
//!
//! The route reads what `GET /admin/queues/scaling` reads, as the Postgres
//! route reads each shard and the worker rows of each shard:
//!
//! - The counts add up over each file of the request. They read the
//!   activity tasks only. A workflow on this backend runs on the driver
//!   task, so it has no task row.
//! - `active_workers` counts the healthy `Active` registry rows that name
//!   the queue. A driver that claims each queue counts for each queue with
//!   tasks. A queue that no live process serves reads `0`.
//!
//! A task that the driver hands to the task market counts by its market
//! row, as on `GET /admin/queues/scaling`. A task that waits is backlog. A
//! task that a process holds is in flight.

use autumn_web::error::AutumnError;
use autumn_web::reexports::axum;
use axum::Router;
use axum::extract::State;
use axum::http::StatusCode;
use axum::response::{IntoResponse, Response};
use axum::routing::get;

use super::api::ApiState;

/// The metrics route. It needs no admin, as on Postgres.
pub fn routes() -> Router<ApiState> {
    Router::new().route("/admin/metrics", get(prometheus_metrics))
}

/// `GET /admin/metrics`: the four queue gauges in the Prometheus text form.
/// A file that fails to read fails the route, as a Postgres shard does.
async fn prometheus_metrics(State(state): State<ApiState>) -> Result<Response, AutumnError> {
    let signals = super::queues::scaling_signals(&state).await?;
    Ok((
        StatusCode::OK,
        [("content-type", "text/plain; version=0.0.4; charset=utf-8")],
        crate::api::format_prometheus_metrics(&signals),
    )
        .into_response())
}
