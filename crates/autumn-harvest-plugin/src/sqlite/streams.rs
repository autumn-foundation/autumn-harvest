//! `GET /workflows/{id}/stream`, `GET /workflows/{id}/stream/durable`,
//! `GET /executions/{exec_id}/events/stream` and
//! `GET /workflows/changes/stream` on the SQLite backend.
//!
//! Each route keeps the Postgres path, frames and status codes, and each
//! runs a producer loop of [`crate::stream_core`]. The stream hub of the
//! file stands in for `LISTEN`. So no route needs a notification URL, and
//! no route answers the Postgres `503` for a missing one.
//!
//! The two progress routes are not admin-gated, as on Postgres. The event
//! stream and the change stream are admin-gated, as on Postgres. The tenant
//! binding layer checks the tenant of the run before each handler runs.
//!
//! The hub sees the writes of its own process only. A run that another
//! process drives sends no live chunk and no durable wake here. The
//! keepalive tick still reads the stored chunks and the state of the run.
//! The change stream of a fleet polls each file of another process. See
//! [`super::change_feed`].

use std::convert::Infallible;
use std::future::Future;
use std::time::Duration;

use autumn_harvest::ExecutionId;
use autumn_harvest::audit::{
    OP_EXECUTION_STREAM_CLOSE, OP_EXECUTION_STREAM_OPEN, OP_PAYLOAD_DECODE_READ, STATUS_SUCCEEDED,
    TARGET_WORKFLOW,
};
use autumn_harvest::payload_codec::PayloadCodecs;
use autumn_harvest_sqlite::{SqliteError, StreamedEventRow};
use autumn_web::error::AutumnError;
use autumn_web::reexports::axum;
use autumn_web::session::Session;
use axum::extract::{Path, Query, State};
use axum::http::HeaderMap;
use axum::response::sse::Event;
use axum::response::{IntoResponse, Response};
use axum::routing::get;
use axum::{Extension, Router, middleware};
use serde::Deserialize;

use super::api::{ApiState, in_request_tenant, map_error, parse_exec};
use super::change_feed::ChangeFeed;
use super::ops::{Audit, audit_row};
use super::stream_hub::{
    DurableSubscription, EventSubscription, ProgressRecv, ProgressSubscription,
};
use super::{HarvestSqlite, HarvestSqliteError};
use crate::api::{HarvestApiState, is_terminal_state};
use crate::stream_core::{
    DurableRead, DurableSource, DurableStart, DurableWake, EventRead, EventSource,
    EventStreamStart, EventWake, LeftFence, PROGRESS_STREAM_CHANNEL_CAPACITY, ProgressPoll,
    ProgressSource, ProgressWake, StreamedEvent, WORKFLOW_CHANGES_CHANNEL_CAPACITY,
    durable_stream_cursor, end_frame, end_reason_of_state, event_stream_cursor, poll_of_state,
    progress_stream_tick, run_change_stream, run_durable_stream, run_event_stream,
    run_progress_stream, slow_consumer_response, sse_response,
};

/// The route template of the execution event stream, for its audit rows.
const EVENT_STREAM_ROUTE: &str = "GET /executions/{exec_id}/events/stream";

/// The stream routes. The execution event stream and the change stream are
/// admin-gated.
pub(super) fn routes(flags: &HarvestApiState) -> Router<ApiState> {
    let admin = middleware::from_fn_with_state(flags.clone(), crate::api::require_harvest_admin);
    Router::new()
        .route("/workflows/{id}/stream", get(stream_progress))
        .route("/workflows/{id}/stream/durable", get(stream_durable))
        .route(
            "/executions/{exec_id}/events/stream",
            get(stream_events).route_layer(admin.clone()),
        )
        // The change stream would match `{id}` above. A static route wins.
        .route(
            "/workflows/changes/stream",
            get(stream_changes).route_layer(admin),
        )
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

/// The tick of a stream, as on Postgres.
fn keepalive(state: &ApiState) -> Duration {
    progress_stream_tick(state.flags.sse_keepalive_interval())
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
    sse_response(rx, keepalive)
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
    sse_response(rx, keepalive)
}

#[derive(Deserialize)]
struct ExecParams {
    exec_id: String,
}

/// One stored event, ready for its frame. The frame holds the inner payload,
/// decoded when a decoder applies, as on Postgres.
fn streamed_event(row: StreamedEventRow, decoder: Option<&PayloadCodecs>) -> Option<StreamedEvent> {
    Some(StreamedEvent {
        event_id: i32::try_from(row.event_id).ok()?,
        data: crate::api::sse_frame_data(&row.event_json, decoder),
        event_type: row.event_type,
    })
}

/// The stored events of one run, and the event wakes of the hub.
struct SqliteEventSource {
    /// The Harvest of the file of the run. A tenant handle holds its lease,
    /// so the file stays open while the stream lives.
    handle: HarvestSqlite,
    exec: ExecutionId,
    decoder: Option<PayloadCodecs>,
    wakes: EventSubscription,
    /// The `event_id` of the last row read. `None` reads from the start.
    last_seen: Option<i64>,
    /// The most rows that one read loads, so a burst stays bounded.
    buf_limit: u32,
}

impl EventSource for SqliteEventSource {
    /// A file keeps its runs, so a run never moves away from the hub.
    fn follow(&mut self) -> impl Future<Output = Result<(), LeftFence>> + Send {
        std::future::ready(Ok(()))
    }

    /// The hub wakes only the readers of the run, so no wake is foreign. A
    /// closed hub ends the stream, as a failed `LISTEN` reconnect does on
    /// Postgres.
    async fn wait(&mut self, timeout: Duration) -> EventWake {
        match tokio::time::timeout(timeout, self.wakes.woken()).await {
            Ok(true) => EventWake::Notified,
            Ok(false) => EventWake::Failed,
            Err(_) => EventWake::TimedOut,
        }
    }

    /// A failed read skips this batch. The idle tick reads again.
    async fn read_after(&mut self) -> EventRead {
        let (exec, after, limit) = (self.exec, self.last_seen, self.buf_limit);
        let Ok(rows) = self
            .handle
            .read(move |reader| reader.events_after(exec, after, limit))
            .await
        else {
            return EventRead::Skip;
        };
        let Some(last) = rows.last().map(|row| row.event_id) else {
            return EventRead::Rows(Vec::new());
        };
        let Some(events) = rows
            .into_iter()
            .map(|row| streamed_event(row, self.decoder.as_ref()))
            .collect::<Option<Vec<_>>>()
        else {
            return EventRead::Skip;
        };
        self.last_seen = Some(last);
        EventRead::Rows(events)
    }

    async fn row_state(&mut self) -> Option<String> {
        run_state(&self.handle, self.exec).await.ok()
    }
}

/// The audit row of the event stream of `exec`, best effort.
async fn audit_event_stream(
    state: &ApiState,
    headers: &HeaderMap,
    exec: ExecutionId,
    operation: &str,
) {
    let target = exec.to_string();
    let row = Audit {
        operation,
        target_type: TARGET_WORKFLOW,
        target_id: Some(&target),
        route: EVENT_STREAM_ROUTE,
    };
    audit_row(
        state,
        headers,
        &row,
        STATUS_SUCCEEDED,
        None,
        Some(super::fanout::request_shard(state)),
    )
    .await;
}

/// `GET /executions/{exec_id}/events/stream`.
///
/// The handler follows the event wakes of the run before it reads the run.
/// So a commit after the backfill read wakes the producer. Postgres opens
/// its `LISTEN` first for the same reason.
///
/// A `Last-Event-ID` that names a stored event resumes after it. A cursor
/// that names none reads from the first event, as on Postgres. A backfill
/// over the buffer depth answers `409`.
async fn stream_events(
    State(state): State<ApiState>,
    Path(ExecParams { exec_id }): Path<ExecParams>,
    headers: HeaderMap,
    session: Option<Extension<Session>>,
) -> Response {
    let exec = match parse_exec(&exec_id) {
        Ok(exec) => exec,
        Err(error) => return error.into_response(),
    };
    let session = crate::api::extension_session(session);
    if !crate::api::has_harvest_admin_access(&state.flags, session.clone()).await {
        return AutumnError::unauthorized_msg("authentication required").into_response();
    }
    let decoder = crate::api::read_path_decoder(&state.flags, session).await;
    let client_cursor = match event_stream_cursor(&headers) {
        Ok(cursor) => cursor,
        Err(error) => return error.into_response(),
    };
    // A tenant handle is task-local, so the request task takes it.
    let handle = match state.handle() {
        Ok(handle) => handle,
        Err(error) => return error.into_response(),
    };
    let wakes = handle.subscribe_events(exec);
    let run_state = match run_state(&handle, exec).await {
        Ok(run_state) => run_state,
        Err(error) => return error.into_response(),
    };
    let buffer_depth = state.flags.sse_buffer_depth();
    let limit = u32::try_from(buffer_depth.saturating_add(1)).unwrap_or(u32::MAX);
    let backfill = match handle
        .read(move |reader| {
            let after = match client_cursor.map(i64::from) {
                Some(event_id) if reader.has_event(exec, event_id)? => Some(event_id),
                _ => None,
            };
            Ok((after, reader.events_after(exec, after, limit)?))
        })
        .await
    {
        Ok(read) => read,
        Err(error) => return map_error(error).into_response(),
    };
    let (after, rows) = backfill;
    // The extra row tells a full buffer from a client that is too far behind.
    if rows.len() > buffer_depth {
        let drop_id = rows
            .last()
            .and_then(|row| i32::try_from(row.event_id).ok())
            .or(client_cursor);
        return slow_consumer_response(drop_id);
    }
    let last_seen = rows.last().map(|row| row.event_id).or(after);
    let Some(backfill) = rows
        .into_iter()
        .map(|row| streamed_event(row, decoder.as_ref()))
        .collect::<Option<Vec<_>>>()
    else {
        return AutumnError::internal_server_error_msg("an event_id is out of range")
            .into_response();
    };
    let terminal_at_open = is_terminal_state(&run_state).then(|| end_reason_of_state(&run_state));

    // Only the open and the close are audited, not each event. A stream
    // cannot count its frames up front, so one decode row marks each open
    // with a decoder, as on Postgres.
    audit_event_stream(&state, &headers, exec, OP_EXECUTION_STREAM_OPEN).await;
    if decoder.is_some() {
        audit_event_stream(&state, &headers, exec, OP_PAYLOAD_DECODE_READ).await;
    }

    let keepalive = state.flags.sse_keepalive_interval();
    let (mut tx, rx) = futures::channel::mpsc::channel::<Result<Event, Infallible>>(buffer_depth);
    let start = EventStreamStart {
        exec_id: exec,
        backfill,
        client_cursor,
        terminal_at_open,
        keepalive,
    };
    let mut source = SqliteEventSource {
        handle: handle.clone(),
        exec,
        decoder,
        wakes,
        last_seen,
        buf_limit: u32::try_from(buffer_depth).unwrap_or(u32::MAX),
    };
    // The producer runs on after the handler returns. It keeps the tenant of
    // the request, so the close row names the same route as the open row.
    tokio::spawn(in_request_tenant(handle, async move {
        run_event_stream(&mut source, start, &mut tx).await;
        audit_event_stream(&state, &headers, exec, OP_EXECUTION_STREAM_CLOSE).await;
    }));
    sse_response(rx, keepalive)
}

/// `GET /workflows/changes/stream`: a live signal for list views.
///
/// It sends `event: changed` with the count of notifications since the
/// last frame, at most once each second, as on Postgres. A frame holds no
/// run id and no payload.
///
/// A tenant route follows the file of its tenant. So does a request of a
/// verified tenant, as its list reads that file only. An unscoped request
/// in a fleet follows every file: see [`super::change_feed`]. An app with
/// one Harvest file follows that file.
///
/// The handler follows each source before it answers, as Postgres opens
/// its `LISTEN` connections first. A closed hub of the control file or of
/// a scoped file ends the stream with `event: stream-error`, as a closed
/// Postgres listener does.
async fn stream_changes(
    State(state): State<ApiState>,
    session: Option<Extension<Session>>,
) -> Response {
    let session = crate::api::extension_session(session);
    if !crate::api::has_harvest_admin_access(&state.flags, session).await {
        return AutumnError::unauthorized_msg("authentication required").into_response();
    }
    // A tenant handle is task-local, so the request task takes it.
    let feed = match (super::api::request_file(), state.fleet.get()) {
        (Some(handle), _) => ChangeFeed::of_file(handle),
        (None, Some(fleet)) => ChangeFeed::of_fleet(state.handle.clone(), fleet.clone()).await,
        (None, None) => match state.handle() {
            Ok(handle) => ChangeFeed::of_file(handle),
            Err(error) => return error.into_response(),
        },
    };
    let signal = feed.signal();
    let keepalive = state.flags.sse_keepalive_interval();
    let (tx, rx) = futures::channel::mpsc::channel::<Result<Event, Infallible>>(
        WORKFLOW_CHANGES_CHANNEL_CAPACITY,
    );
    tokio::spawn(async move {
        // The producer holds the feed, so a tenant file stays open while
        // the stream lives. Each source leaves at the end.
        let _feed = feed;
        run_change_stream(signal, keepalive, tx).await;
    });
    sse_response(rx, keepalive)
}
