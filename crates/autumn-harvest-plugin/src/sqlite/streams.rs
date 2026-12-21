//! `GET /workflows/{id}/stream` and `GET /workflows/{id}/stream/durable` on
//! the SQLite backend.
//!
//! Both routes keep the Postgres paths, frames and status codes, and both
//! run the producer loops of [`crate::stream_core`]. The stream hub of the
//! file stands in for `LISTEN`. So neither route needs a notification URL,
//! and neither answers the Postgres `503` for a missing one.
//!
//! Neither route is admin-gated, as on Postgres. The tenant binding layer
//! checks the tenant of the run before the handler runs.
//!
//! The hub sees the writes of its own process only. A run that another
//! process drives sends no live chunk and no durable wake here. The
//! keepalive tick still reads the stored chunks and the state of the run.

use std::convert::Infallible;
use std::future::Future;
use std::time::Duration;

use autumn_harvest::ExecutionId;
use autumn_harvest_sqlite::SqliteError;
use autumn_web::error::AutumnError;
use autumn_web::reexports::axum;
use axum::Router;
use axum::extract::{Path, Query, State};
use axum::http::HeaderMap;
use axum::response::sse::{Event, KeepAlive, Sse};
use axum::response::{IntoResponse, Response};
use axum::routing::get;
use serde::Deserialize;

use super::api::{ApiState, map_error, parse_exec};
use super::stream_hub::{DurableSubscription, ProgressRecv, ProgressSubscription};
use super::{HarvestSqlite, HarvestSqliteError};
use crate::api::is_terminal_state;
use crate::stream_core::{
    DurableRead, DurableSource, DurableStart, DurableWake, LeftFence,
    PROGRESS_STREAM_CHANNEL_CAPACITY, PROGRESS_STREAM_KEEPALIVE, ProgressPoll, ProgressSource,
    ProgressWake, durable_stream_cursor, end_frame, end_reason_of_state, poll_of_state,
    run_durable_stream, run_progress_stream,
};

/// The two progress stream routes. Neither is admin-gated.
pub(super) fn routes() -> Router<ApiState> {
    Router::new()
        .route("/workflows/{id}/stream", get(stream_progress))
        .route("/workflows/{id}/stream/durable", get(stream_durable))
        // The change stream would match `{id}` above. A static route wins,
        // so this one keeps the `501` of a route with no port yet.
        .route("/workflows/changes/stream", get(super::api::not_ported))
}

#[derive(Deserialize)]
struct IdParams {
    id: String,
}

/// The query of `GET /workflows/{id}/stream/durable`, as on Postgres.
#[derive(Debug, Default, Deserialize)]
struct SqliteDurableStreamQuery {
    /// Exclusive resume offset. It wins over the `Last-Event-ID` header.
    #[serde(default)]
    after: Option<u64>,
}

/// The tick of a stream: the configured SSE keepalive, capped as on
/// Postgres.
fn keepalive(state: &ApiState) -> Duration {
    state
        .flags
        .sse_keepalive_interval()
        .min(PROGRESS_STREAM_KEEPALIVE)
}

/// The SSE response over `rx`, with the keepalive comments of Postgres.
fn sse(
    rx: futures::channel::mpsc::Receiver<Result<Event, Infallible>>,
    keepalive: Duration,
) -> Response {
    Sse::new(rx)
        .keep_alive(KeepAlive::new().interval(keepalive).text("ping"))
        .into_response()
}

/// The state of `exec`. A missing run is the `404` of the Postgres route.
async fn run_state(handle: &HarvestSqlite, exec: ExecutionId) -> Result<String, AutumnError> {
    let description = handle.describe(exec).await.map_err(map_error)?;
    Ok(description.summary.state.into_value().unwrap_or_default())
}

/// The terminal-state poll of `exec`. A failed read waits for the next tick.
async fn poll(handle: &HarvestSqlite, exec: ExecutionId) -> ProgressPoll {
    match handle.describe(exec).await {
        Ok(description) => description
            .summary
            .state
            .value()
            .map_or(ProgressPoll::Wait, |state| poll_of_state(Some(state))),
        Err(HarvestSqliteError::Sqlite(SqliteError::ExecutionNotFound(_))) => poll_of_state(None),
        Err(_) => ProgressPoll::Wait,
    }
}

/// The live chunks of one run: a subscription on the hub of its file.
struct SqliteProgressSource {
    /// The Harvest of the file of the run. A tenant handle holds its lease,
    /// so the file stays open while the stream lives.
    handle: HarvestSqlite,
    exec: ExecutionId,
    chunks: ProgressSubscription,
}

impl ProgressSource for SqliteProgressSource {
    /// A file keeps its runs, so a run never moves away from the hub.
    fn follow(&mut self) -> impl Future<Output = Result<(), LeftFence>> + Send {
        std::future::ready(Ok(()))
    }

    /// A reader that falls behind loses the oldest chunks. The `seq` gap
    /// shows the loss, as a full SSE buffer does.
    async fn wait(&mut self, timeout: Duration) -> ProgressWake {
        let next = async {
            loop {
                match self.chunks.recv().await {
                    ProgressRecv::Chunk(payload) => return ProgressWake::Chunk(payload),
                    ProgressRecv::Lagged(_) => {}
                    ProgressRecv::Closed => return ProgressWake::Closed,
                }
            }
        };
        tokio::time::timeout(timeout, next)
            .await
            .unwrap_or(ProgressWake::TimedOut)
    }

    async fn live_state(&mut self) -> ProgressPoll {
        poll(&self.handle, self.exec).await
    }
}

/// `GET /workflows/{id}/stream`.
///
/// The handler follows the run on the hub before it reads the run. So no
/// chunk falls between the existence check and the first wait. Postgres
/// opens its `LISTEN` first for the same reason.
async fn stream_progress(
    State(state): State<ApiState>,
    Path(IdParams { id }): Path<IdParams>,
) -> Response {
    let exec = match parse_exec(&id) {
        Ok(exec) => exec,
        Err(error) => return error.into_response(),
    };
    // A tenant handle is task-local, so the request task takes it.
    let handle = match state.handle() {
        Ok(handle) => handle,
        Err(error) => return error.into_response(),
    };
    let chunks = handle.subscribe_progress(exec);
    let run_state = match run_state(&handle, exec).await {
        Ok(run_state) => run_state,
        Err(error) => return error.into_response(),
    };
    let keepalive = keepalive(&state);
    let (mut tx, rx) = futures::channel::mpsc::channel::<Result<Event, Infallible>>(
        PROGRESS_STREAM_CHANNEL_CAPACITY,
    );
    if is_terminal_state(&run_state) {
        // No chunk comes. One end frame closes the stream.
        let _ = tx.try_send(Ok(end_frame(&end_reason_of_state(&run_state))));
    } else {
        let source = SqliteProgressSource {
            handle,
            exec,
            chunks,
        };
        tokio::spawn(run_progress_stream(source, keepalive, tx));
    }
    sse(rx, keepalive)
}

/// The stored chunks of one run, and the durable wakes of the hub.
struct SqliteDurableSource {
    /// The Harvest of the file of the run. A tenant handle holds its lease,
    /// so the file stays open while the stream lives.
    handle: HarvestSqlite,
    exec: ExecutionId,
    /// The wakes of a live run. A run that is terminal at connect has none,
    /// and the producer never waits on it.
    wakes: Option<DurableSubscription>,
}

impl DurableSource for SqliteDurableSource {
    async fn read_after(&mut self, cursor: Option<i64>, limit: i64) -> DurableRead {
        let exec = self.exec;
        self.handle
            .read(move |reader| reader.stream_chunks_after(exec, cursor, limit))
            .await
            .map_or(DurableRead::Incomplete, |rows| {
                DurableRead::Rows(
                    rows.into_iter()
                        .map(|row| (row.stream_offset, row.chunk))
                        .collect(),
                )
            })
    }

    /// A file keeps its runs, so a run never moves away from the hub.
    fn follow(&mut self) -> impl Future<Output = Result<(), LeftFence>> + Send {
        std::future::ready(Ok(()))
    }

    async fn wait(&mut self, timeout: Duration) -> DurableWake {
        let Some(wakes) = self.wakes.as_mut() else {
            return DurableWake::Closed;
        };
        match tokio::time::timeout(timeout, wakes.woken()).await {
            Ok(true) => DurableWake::Woken,
            Ok(false) => DurableWake::Closed,
            Err(_) => DurableWake::TimedOut,
        }
    }

    async fn live_state(&mut self) -> ProgressPoll {
        poll(&self.handle, self.exec).await
    }
}

/// `GET /workflows/{id}/stream/durable`.
///
/// The handler follows the wakes of the run before it reads the run. So a
/// commit after the read wakes the producer. A run that is terminal at
/// connect needs no wake: its chunks are all stored.
async fn stream_durable(
    State(state): State<ApiState>,
    Path(IdParams { id }): Path<IdParams>,
    Query(query): Query<SqliteDurableStreamQuery>,
    headers: HeaderMap,
) -> Response {
    let exec = match parse_exec(&id) {
        Ok(exec) => exec,
        Err(error) => return error.into_response(),
    };
    let cursor = match durable_stream_cursor(query.after, &headers) {
        Ok(cursor) => cursor,
        Err(error) => return error.into_response(),
    };
    // A tenant handle is task-local, so the request task takes it.
    let handle = match state.handle() {
        Ok(handle) => handle,
        Err(error) => return error.into_response(),
    };
    let wakes = handle.subscribe_durable(exec);
    let run_state = match run_state(&handle, exec).await {
        Ok(run_state) => run_state,
        Err(error) => return error.into_response(),
    };
    let (start, wakes) = if is_terminal_state(&run_state) {
        (
            DurableStart::Terminal(end_reason_of_state(&run_state)),
            None,
        )
    } else {
        (DurableStart::Live, Some(wakes))
    };
    let keepalive = keepalive(&state);
    let (tx, rx) = futures::channel::mpsc::channel::<Result<Event, Infallible>>(
        PROGRESS_STREAM_CHANNEL_CAPACITY,
    );
    let source = SqliteDurableSource {
        handle,
        exec,
        wakes,
    };
    tokio::spawn(run_durable_stream(source, cursor, start, keepalive, tx));
    sse(rx, keepalive)
}
