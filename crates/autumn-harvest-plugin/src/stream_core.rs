//! Stream frames and producer loops that both backends share.
//!
//! The SSE routes of each backend build their frames here and run the
//! producer loops here. A backend supplies a source for each loop. A source
//! waits for a wake, reads the rows after a cursor and reads the live state
//! of the run. The Postgres sources keep `LISTEN`, the shard rebind and the
//! shard fence.

use std::convert::Infallible;
use std::future::Future;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::time::Duration;

use autumn_harvest::progress::ProgressNotifyPayload;
use autumn_harvest::types::ExecutionId;
use autumn_web::error::AutumnError;
use autumn_web::reexports::axum;
use axum::response::sse::Event;
use axum::response::{IntoResponse as _, Response};
use futures::SinkExt as _;

use crate::api::is_terminal_state;

/// Sender half of an SSE frame channel.
pub type SseSender = futures::channel::mpsc::Sender<Result<Event, Infallible>>;

/// The run left the shard fence of the request. The stream ends with
/// [`shard_fence_error_event`], and the client reconnects.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct LeftFence;

/// The final frame of a stream whose run left the request's shard fence. `retry` tells the client
/// to reconnect. The reconnect is authorized against the live shard.
pub fn shard_fence_error_event() -> Event {
    Event::default()
        .event("error")
        .data(serde_json::json!({ "error": "outside_shard_fence", "retry": true }).to_string())
}

/// The `end` or `stream-end` reason of a terminal state, such as `timed-out`
/// for `TIMED_OUT`.
pub fn end_reason_of_state(state: &str) -> String {
    state.to_lowercase().replace('_', "-")
}

/// The `end` frame of a progress stream. Its data holds the reason only.
pub fn end_frame(reason: &str) -> Event {
    Event::default()
        .event("end")
        .data(serde_json::json!({ "reason": reason }).to_string())
}

/// The `error` frame of a progress stream whose wake source closed.
pub fn listen_closed_frame() -> Event {
    Event::default()
        .event("error")
        .data(serde_json::json!({ "error": "listen_connection_closed" }).to_string())
}

// ── The progress stream ─────────────────────────────────────────────────────

/// Terminal-close poll cadence / keepalive ceiling for the workflow progress SSE stream.
///
/// It bounds how long after a workflow reaches a terminal state the final
/// `event: end` frame is emitted. There is no terminal *chunk*, so a periodic
/// terminal-state poll on the idle tick drives the close. The configured
/// `sse_keepalive_interval` caps it, so operators (and tests) can shorten it. A
/// modest default keeps close latency bounded.
pub const PROGRESS_STREAM_KEEPALIVE: Duration = Duration::from_secs(5);

/// The tick of a progress stream: the configured SSE keepalive, capped at
/// [`PROGRESS_STREAM_KEEPALIVE`].
pub fn progress_stream_tick(configured: Duration) -> Duration {
    configured.min(PROGRESS_STREAM_KEEPALIVE)
}

/// The SSE response over `rx`. axum sends a `: ping` comment at each
/// `keepalive`, so a proxy does not idle the connection.
pub fn sse_response(
    rx: futures::channel::mpsc::Receiver<Result<Event, Infallible>>,
    keepalive: Duration,
) -> axum::response::Response {
    use axum::response::IntoResponse as _;
    use axum::response::sse::{KeepAlive, Sse};
    Sse::new(rx)
        .keep_alive(KeepAlive::new().interval(keepalive).text("ping"))
        .into_response()
}

/// Bounded producer→SSE channel capacity for the progress stream.
///
/// Progress is a best-effort side channel. Chunks are sent non-blocking
/// (`try_send`). So when a slow client fills this buffer, the *excess* chunks
/// are DROPPED. They are never buffered unboundedly, and never back-pressured
/// into the wake source, such as the shared Postgres async NOTIFY queue. The
/// monotonic `seq` lets the client detect the resulting gap. A disconnected
/// receiver ends the stream.
pub const PROGRESS_STREAM_CHANNEL_CAPACITY: usize = 256;

/// Short, non-zero grace window used to drain any progress chunk still in flight
/// in the wake source's internal buffer *before* emitting the terminal
/// `event: end` frame.
///
/// The terminal close is driven by an idle keepalive tick that polls terminal
/// state. When that tick fires, the workflow's FINAL published chunk may have
/// been delivered on the listener socket but not yet forwarded by the driver
/// task. A `Duration::ZERO` poll would race and drop it. A short non-zero grace
/// gives the driver time to forward a just-delivered notification, so the last
/// chunk is not lost on close.
pub const PROGRESS_STREAM_FINAL_DRAIN_GRACE: Duration = Duration::from_millis(75);

/// What the progress stream's terminal-state poll found.
pub enum ProgressPoll {
    /// The run reached a terminal state, or its row is gone. The stream ends
    /// with `event: end` and this reason.
    End(String),
    /// The run is still live, or the poll hit a transient failure. The next
    /// idle tick polls again.
    Wait,
    /// The run left the request's shard fence. The stream ends with `event: error`, and the client
    /// reconnects.
    LeftFence,
}

/// The terminal-state poll of a run whose row read succeeded.
///
/// `None` means that the row is gone. Retention deletes only a terminal run,
/// so the stream ends with `deleted`. A live state waits for the next tick.
pub fn poll_of_state(state: Option<&str>) -> ProgressPoll {
    match state {
        None => ProgressPoll::End("deleted".to_string()),
        Some(state) if is_terminal_state(state) => ProgressPoll::End(end_reason_of_state(state)),
        Some(_) => ProgressPoll::Wait,
    }
}

/// The SSE frame of one chunk on the progress channel.
///
/// A workflow chunk is a `progress` frame. Its `id:` is the `seq`, and its data is the chunk as
/// published, with no envelope. An activity chunk is an `activity` frame with no `id:`. Its `seq`
/// restarts at each attempt, so it must not reach the `id:` of the workflow chunks.
///
/// axum writes the fields in the order of the calls. Each frame thus sends `event:`, then `data:`,
/// then `id:`.
pub fn progress_stream_event(payload: &ProgressNotifyPayload) -> Event {
    let event = Event::default();
    if payload.activity {
        event.event("activity").data(payload.chunk.to_string())
    } else {
        event
            .event("progress")
            .data(payload.chunk.to_string())
            .id(payload.seq.to_string())
    }
}

/// Re-resolves the shard of a progress stream at most once per interval.
///
/// A resolve takes a pool connection and runs a query. An activity sends a chunk per model token.
/// So one resolve before each wait would cost one checkout per token.
pub struct ShardRecheck {
    every: Duration,
    last: tokio::time::Instant,
}

impl ShardRecheck {
    /// The handler resolved the shard just now, so the first recheck waits
    /// one interval.
    pub fn new(every: Duration) -> Self {
        Self {
            every,
            last: tokio::time::Instant::now(),
        }
    }

    /// True when one interval has passed since the last resolve. It then
    /// starts the next interval.
    pub fn due(&mut self) -> bool {
        let now = tokio::time::Instant::now();
        if now.duration_since(self.last) < self.every {
            return false;
        }
        self.last = now;
        true
    }
}

/// The result of one wait on a progress source.
pub enum ProgressWake {
    /// A chunk arrived.
    Chunk(ProgressNotifyPayload),
    /// No chunk arrived before the timeout.
    TimedOut,
    /// The wake source closed. The stream ends with `listen_connection_closed`.
    Closed,
    /// The wait failed. The stream ends with no frame.
    Failed,
}

/// The live chunks of one run, for [`run_progress_stream`].
pub trait ProgressSource: Send {
    /// Follow the run before a wait, for example after a shard move.
    fn follow(&mut self) -> impl Future<Output = Result<(), LeftFence>> + Send;

    /// Wait at most `timeout` for the next chunk.
    fn wait(&mut self, timeout: Duration) -> impl Future<Output = ProgressWake> + Send;

    /// Read whether the run has ended.
    fn live_state(&mut self) -> impl Future<Output = ProgressPoll> + Send;
}

/// Emit a progress chunk without blocking.
///
/// Returns `false` when the client disconnects, so the caller ends the
/// stream. A full channel drops the chunk and returns `true`. The monotonic
/// seq lets the client detect the gap. A blocking `send().await` would let a
/// slow client back-pressure the wake source, such as the shared Postgres
/// NOTIFY queue. It would also stall the terminal-close poll. So it must not
/// block.
fn emit_progress_chunk(tx: &mut SseSender, payload: &ProgressNotifyPayload) -> bool {
    match tx.try_send(Ok(progress_stream_event(payload))) {
        Ok(()) => true,
        Err(e) if e.is_full() => true,
        Err(_) => false,
    }
}

/// The producer of a live progress stream.
///
/// It sends each chunk as it comes. Each idle keepalive tick polls the run.
/// There is no terminal chunk, so the poll bounds the close latency to one
/// keepalive. After the poll sees an end, a short drain sends the chunks
/// still in flight, then `event: end` closes the stream.
pub async fn run_progress_stream<S: ProgressSource>(
    mut source: S,
    keepalive: Duration,
    mut tx: SseSender,
) {
    loop {
        if source.follow().await.is_err() {
            let _ = tx.send(Ok(shard_fence_error_event())).await;
            return;
        }
        match source.wait(keepalive).await {
            ProgressWake::Chunk(payload) => {
                if !emit_progress_chunk(&mut tx, &payload) {
                    return;
                }
            }
            ProgressWake::TimedOut => {
                // Detect a client that disconnected while idle. `send` and
                // `try_send` see a drop only on a write. The axum KeepAlive
                // wrapper emits the `: ping` comment.
                if tx.is_closed() {
                    return;
                }
                let reason = match source.live_state().await {
                    ProgressPoll::End(reason) => reason,
                    ProgressPoll::Wait => continue,
                    ProgressPoll::LeftFence => {
                        let _ = tx.send(Ok(shard_fence_error_event())).await;
                        return;
                    }
                };
                // Bounded final-chunk drain. The last chunk can be in flight
                // when this idle tick fires. Drain it without blocking, with
                // a short grace, so the close does not drop the answer frame.
                // A non-Chunk outcome (no chunk in flight, a timeout, or a
                // closed source) exits the drain and closes.
                while let ProgressWake::Chunk(payload) =
                    source.wait(PROGRESS_STREAM_FINAL_DRAIN_GRACE).await
                {
                    if !emit_progress_chunk(&mut tx, &payload) {
                        return;
                    }
                }
                let _ = tx.send(Ok(end_frame(&reason))).await;
                return;
            }
            ProgressWake::Closed => {
                // The wake source dropped. End with an error frame rather
                // than hang.
                let _ = tx.send(Ok(listen_closed_frame())).await;
                return;
            }
            ProgressWake::Failed => return,
        }
    }
}

// ── The durable progress stream ─────────────────────────────────────────────

/// Rows that one table read of the durable stream returns.
///
/// The producer reads the next page only when the send buffer has room. One
/// stream therefore holds at most this page and the buffer in memory.
pub const DURABLE_STREAM_PAGE: i64 = 256;

/// Longest wait for a client to take one durable stream frame.
///
/// A client that reads nothing for this long loses its stream. Nothing is
/// lost: the client resumes with `Last-Event-ID`. Without this bound, a
/// stalled client holds its producer task and connections forever.
pub const DURABLE_STREAM_SEND_TIMEOUT: Duration = Duration::from_secs(60);

/// Resolve the resume cursor of a durable stream.
///
/// `?after=` wins over `Last-Event-ID`, which a browser `EventSource` sends
/// on reconnect. `None` reads from the first chunk. An offset above
/// `i64::MAX` clamps to it, so the reader gets nothing more.
pub fn durable_stream_cursor(
    after: Option<u64>,
    headers: &axum::http::HeaderMap,
) -> Result<Option<i64>, AutumnError> {
    let raw = match (after, headers.get("last-event-id")) {
        (Some(after), _) => Some(after),
        (None, None) => None,
        (None, Some(value)) => Some(
            value
                .to_str()
                .ok()
                .and_then(|v| v.trim().parse::<u64>().ok())
                .ok_or_else(|| {
                    AutumnError::bad_request_msg(
                        "Last-Event-ID must be a non-negative integer offset",
                    )
                })?,
        ),
    };
    Ok(raw.map(|offset| i64::try_from(offset).unwrap_or(i64::MAX)))
}

/// Send one frame, and wait at most [`DURABLE_STREAM_SEND_TIMEOUT`].
///
/// Returns `false` when the client is gone or too slow. The caller then ends
/// the stream.
pub async fn send_durable_frame(tx: &mut SseSender, event: Event) -> bool {
    matches!(
        tokio::time::timeout(DURABLE_STREAM_SEND_TIMEOUT, tx.send(Ok(event))).await,
        Ok(Ok(()))
    )
}

/// The frame of one stored durable chunk. The SSE `id:` is the offset.
pub fn durable_chunk_frame(offset: i64, chunk: &serde_json::Value) -> Event {
    Event::default()
        .id(offset.to_string())
        .event("progress")
        .data(chunk.to_string())
}

/// The result of one page read of a durable source.
pub enum DurableRead {
    /// The stored `(offset, chunk)` rows above the cursor, in offset order.
    Rows(Vec<(i64, serde_json::Value)>),
    /// A read failed for a transient reason. The next tick retries.
    Incomplete,
    /// The run left the request's shard fence.
    LeftFence,
}

/// The result of one wait on a durable source.
pub enum DurableWake {
    /// A writer stored chunks.
    Woken,
    /// No wake came before the timeout.
    TimedOut,
    /// The wake source closed. The stream ends with `listen_connection_closed`.
    Closed,
}

/// The stored chunks of one run, for [`run_durable_stream`].
pub trait DurableSource: Send {
    /// Read up to `limit` stored chunks above `cursor`.
    fn read_after(
        &mut self,
        cursor: Option<i64>,
        limit: i64,
    ) -> impl Future<Output = DurableRead> + Send;

    /// Follow the run before a wait, for example after a shard move.
    fn follow(&mut self) -> impl Future<Output = Result<(), LeftFence>> + Send;

    /// Wait at most `timeout` for a wake.
    fn wait(&mut self, timeout: Duration) -> impl Future<Output = DurableWake> + Send;

    /// Read whether the run has ended.
    fn live_state(&mut self) -> impl Future<Output = ProgressPoll> + Send;
}

/// What the durable producer knows about the run when it starts.
pub enum DurableStart {
    /// The run was terminal at connect, with this reason. Its chunks are all
    /// stored, so the producer needs no wake.
    Terminal(String),
    /// The run is live. The wake source opened before the first read.
    Live,
}

/// Result of one drain of the durable stream table.
enum DurableDrain {
    /// Every stored chunk above the cursor went to the client.
    Done,
    /// A read failed for a transient reason. The next tick retries.
    Incomplete,
    /// The client disconnected or stopped reading.
    ClientGone,
    /// The run left the request's shard fence.
    LeftFence,
}

/// Send every stored chunk above `cursor`, in pages, and move the cursor.
///
/// The send waits while the client is slow. Nothing is dropped, because the
/// next page comes from the table. No pooled connection is held during a
/// send.
async fn drain_durable_stream<S: DurableSource>(
    source: &mut S,
    cursor: &mut Option<i64>,
    tx: &mut SseSender,
) -> DurableDrain {
    loop {
        let rows = match source.read_after(*cursor, DURABLE_STREAM_PAGE).await {
            DurableRead::Rows(rows) => rows,
            DurableRead::Incomplete => return DurableDrain::Incomplete,
            DurableRead::LeftFence => return DurableDrain::LeftFence,
        };
        let full = i64::try_from(rows.len()).unwrap_or(i64::MAX) >= DURABLE_STREAM_PAGE;
        for (offset, chunk) in rows {
            if !send_durable_frame(tx, durable_chunk_frame(offset, &chunk)).await {
                return DurableDrain::ClientGone;
            }
            *cursor = Some(offset);
        }
        if !full {
            return DurableDrain::Done;
        }
    }
}

/// Send the terminal `event: end` frame of a durable stream.
async fn send_durable_end(tx: &mut SseSender, reason: &str) {
    let _ = send_durable_frame(tx, end_frame(reason)).await;
}

/// The producer of a durable stream.
///
/// A terminal run needs no wake: its chunks are all committed. The producer
/// drains them and ends. A live run drains on each wake and each keepalive
/// tick. After a tick sees a terminal state, one more drain reads the chunks
/// of the terminal cycle, which commit with that state.
pub async fn run_durable_stream<S: DurableSource>(
    mut source: S,
    mut cursor: Option<i64>,
    start: DurableStart,
    keepalive: Duration,
    mut tx: SseSender,
) {
    if let DurableStart::Terminal(reason) = start {
        // Retry a transient read failure once per keepalive.
        loop {
            match drain_durable_stream(&mut source, &mut cursor, &mut tx).await {
                DurableDrain::Done => {
                    send_durable_end(&mut tx, &reason).await;
                    return;
                }
                DurableDrain::Incomplete => tokio::time::sleep(keepalive).await,
                DurableDrain::ClientGone => return,
                DurableDrain::LeftFence => {
                    let _ = send_durable_frame(&mut tx, shard_fence_error_event()).await;
                    return;
                }
            }
            if tx.is_closed() {
                return;
            }
        }
    }

    let mut end_reason: Option<String> = None;
    loop {
        match drain_durable_stream(&mut source, &mut cursor, &mut tx).await {
            DurableDrain::Done => {
                if let Some(reason) = end_reason.take() {
                    send_durable_end(&mut tx, &reason).await;
                    return;
                }
            }
            DurableDrain::Incomplete => {}
            DurableDrain::ClientGone => return,
            DurableDrain::LeftFence => {
                let _ = send_durable_frame(&mut tx, shard_fence_error_event()).await;
                return;
            }
        }

        if source.follow().await.is_err() {
            let _ = send_durable_frame(&mut tx, shard_fence_error_event()).await;
            return;
        }

        match source.wait(keepalive).await {
            DurableWake::Woken => {}
            DurableWake::TimedOut => {
                if tx.is_closed() {
                    return;
                }
                // The tick also reads the table, so a lost wake only delays
                // a chunk by one keepalive.
                match source.live_state().await {
                    ProgressPoll::End(reason) => end_reason = Some(reason),
                    ProgressPoll::Wait => {}
                    ProgressPoll::LeftFence => {
                        let _ = send_durable_frame(&mut tx, shard_fence_error_event()).await;
                        return;
                    }
                }
            }
            DurableWake::Closed => {
                let _ = send_durable_frame(&mut tx, listen_closed_frame()).await;
                return;
            }
        }
    }
}

// ── The execution event stream ──────────────────────────────────────────────

/// Whether an event type name signals a terminal lifecycle transition.
pub fn is_terminal_event_type(event_type: &str) -> bool {
    matches!(
        event_type,
        "WorkflowCompleted"
            | "WorkflowFailed"
            | "WorkflowCancelled"
            | "WorkflowContinuedAsNew"
            | "WorkflowResetTerminated"
            | "WorkflowExecutionTimedOut"
    )
}

/// Map a terminal `WorkflowEvent` type name to a short state string.
pub fn terminal_event_type_to_state(event_type: &str) -> &'static str {
    match event_type {
        "WorkflowCompleted" => "completed",
        "WorkflowFailed" => "failed",
        "WorkflowCancelled" => "cancelled",
        "WorkflowContinuedAsNew" => "continued-as-new",
        "WorkflowResetTerminated" => "terminated",
        "WorkflowExecutionTimedOut" => "timed-out",
        _ => "terminal",
    }
}

/// Pure `stream-end` reason decision: the authoritative execution-row state wins when terminal;
/// otherwise fall back to the event-derived label.
///
/// The `WorkflowCancelled` event is reused for both cooperative cancel (`CANCELLED`) and
/// force-terminate (`TERMINATED`). So the event type alone cannot distinguish them; only the
/// execution-row `state` column can. The event-derived label is only a fallback. It covers the
/// not-yet-committed race (a terminal event observed before the state column flipped) and a failed
/// row read.
pub fn stream_end_reason(authoritative_state: Option<&str>, event_derived: &str) -> String {
    match authoritative_state {
        Some(state) if is_terminal_state(state) => end_reason_of_state(state),
        _ => event_derived.to_string(),
    }
}

/// Map a `stream-end` `reason` back to its raw execution-state form.
///
/// Reverses `stream_end_reason`'s lowercase-hyphen mapping, e.g. `"timed-out"` becomes
/// `"TIMED_OUT"`. The result matches `harvest_workflow_executions.state` exactly.
fn stream_end_state(reason: &str) -> String {
    reason.to_uppercase().replace('-', "_")
}

/// Build the `stream-end` terminal-marker JSON payload.
///
/// Adds `execution_id` and `state` alongside `reason`, per `docs/management-api.md`'s "Terminal
/// marker" section.
pub fn stream_end_payload(exec_id: ExecutionId, reason: &str) -> String {
    serde_json::json!({
        "reason": reason,
        "execution_id": exec_id.to_string(),
        "state": stream_end_state(reason),
    })
    .to_string()
}

/// The terminal `stream-end` frame. One builder keeps the `id:`, `execution_id` and `state` fields
/// in sync on every path that detects a terminal run.
///
/// `last_event_id` is the `event_id` cursor that a reconnecting client's `Last-Event-ID` must
/// carry. `None` when no event was ever observed for this stream, so there is nothing to report.
pub fn stream_end_frame(exec_id: ExecutionId, last_event_id: Option<i32>, reason: &str) -> Event {
    Event::default()
        .id(last_event_id.map_or_else(String::new, |id| id.to_string()))
        .event("stream-end")
        .data(stream_end_payload(exec_id, reason))
}

/// The frame of one stored event. The `id:` is the `event_id`, which is stable across a shard
/// migration. The `event:` is the event type, and the data is the frame data.
pub fn execution_event_frame(event_id: i32, event_type: &str, data: String) -> Event {
    Event::default()
        .id(event_id.to_string())
        .event(event_type)
        .data(data)
}

/// The `stream-error` frame of a client too slow for the live buffer.
pub fn slow_consumer_frame(drop_after_event_id: Option<i32>) -> Event {
    Event::default().event("stream-error").data(
        serde_json::json!({
            "error": "slow_consumer",
            "drop_after_event_id": drop_after_event_id,
        })
        .to_string(),
    )
}

/// The `400` of a `Last-Event-ID` that is not an `event_id`. It names
/// `invalid_last_event_id`, as the Postgres route always did.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct InvalidLastEventId;

impl axum::response::IntoResponse for InvalidLastEventId {
    fn into_response(self) -> Response {
        (
            axum::http::StatusCode::BAD_REQUEST,
            axum::Json(serde_json::json!({
                "error": "invalid_last_event_id",
                "message": "Last-Event-ID must be a non-negative event_id",
            })),
        )
            .into_response()
    }
}

/// The resume cursor of the execution event stream: the `event_id` in the
/// `Last-Event-ID` header. An absent header reads from the first event.
///
/// # Errors
///
/// Returns [`InvalidLastEventId`] for a header that is not an `event_id`.
pub fn event_stream_cursor(
    headers: &axum::http::HeaderMap,
) -> Result<Option<i32>, InvalidLastEventId> {
    let Some(value) = headers.get("last-event-id") else {
        return Ok(None);
    };
    match value.to_str().ok().and_then(|s| s.parse::<i32>().ok()) {
        Some(event_id) if event_id >= 0 => Ok(Some(event_id)),
        _ => Err(InvalidLastEventId),
    }
}

/// The `409` of a client whose resume cursor is more than the buffer depth
/// behind. `drop_after_event_id` is the last row that the backfill read.
pub fn slow_consumer_response(drop_after_event_id: Option<i32>) -> Response {
    (
        axum::http::StatusCode::CONFLICT,
        axum::Json(serde_json::json!({
            "error": "slow_consumer",
            "drop_after_event_id": drop_after_event_id,
        })),
    )
        .into_response()
}

/// One stored event, ready for its frame.
pub struct StreamedEvent {
    /// The per-run `event_id`, the wire cursor.
    pub event_id: i32,
    /// The event type name.
    pub event_type: String,
    /// The frame data: the inner payload, decoded when a decoder applies.
    pub data: String,
}

/// The result of one wait on an event source.
pub enum EventWake {
    /// A wake for this run arrived.
    Notified,
    /// A wake for another run arrived.
    Foreign,
    /// No wake arrived before the timeout.
    TimedOut,
    /// The wake source closed and opened again. Events of the gap may wait.
    Reopened,
    /// The wake source failed. The stream ends with no frame.
    Failed,
}

/// The result of one read of an event source.
pub enum EventRead {
    /// The events after the cursor of the source, in order.
    Rows(Vec<StreamedEvent>),
    /// A read failed for a transient reason. The next wake retries.
    Skip,
    /// The run left the request's shard fence.
    LeftFence,
}

/// The stored events of one run, for [`run_event_stream`].
///
/// The source keeps the read cursor. The cursor moves to the last row that a
/// read returns. A row that the loop cannot send ends the stream, so the
/// cursor never runs ahead of a live stream.
pub trait EventSource: Send {
    /// Follow the run before a wait, for example after a shard move.
    fn follow(&mut self) -> impl Future<Output = Result<(), LeftFence>> + Send;

    /// Wait at most `timeout` for a wake.
    fn wait(&mut self, timeout: Duration) -> impl Future<Output = EventWake> + Send;

    /// Read the events after the cursor, at most the live buffer.
    fn read_after(&mut self) -> impl Future<Output = EventRead> + Send;

    /// Read the state of the run row, for the `stream-end` reason.
    fn row_state(&mut self) -> impl Future<Output = Option<String>> + Send;
}

/// What the event stream knows when its live loop starts.
pub struct EventStreamStart {
    /// The run of the stream.
    pub exec_id: ExecutionId,
    /// The backfill events, already read.
    pub backfill: Vec<StreamedEvent>,
    /// The `event_id` that the client sent, if any.
    pub client_cursor: Option<i32>,
    /// The end reason when the run was terminal at open.
    pub terminal_at_open: Option<String>,
    /// The keepalive interval of the stream.
    pub keepalive: Duration,
}

/// Send `rows` without blocking.
///
/// Returns the `event_id` of the last row actually SENT, the terminal state that a row signals,
/// and whether a send failed. The cursor moves only after a row is sent. Reading the last row of
/// `rows` instead would report a row that this call never sent when `try_send` fails partway. That
/// would hand a reconnecting client a cursor past events it never received.
///
/// A row at or before `last_sent` is dropped. The `event_id` of a run only grows, so the client
/// already holds that row. A source cursor that falls back to the start of the run then replays
/// no event to the client.
fn send_event_rows(
    rows: &[StreamedEvent],
    mut last_sent: Option<i32>,
    tx: &mut SseSender,
) -> (Option<i32>, Option<&'static str>, bool) {
    let mut found_terminal: Option<&'static str> = None;
    for row in rows {
        if last_sent.is_some_and(|sent| row.event_id <= sent) {
            continue;
        }
        let frame = execution_event_frame(row.event_id, &row.event_type, row.data.clone());
        if tx.try_send(Ok(frame)).is_err() {
            return (last_sent, None, true);
        }
        last_sent = Some(row.event_id);
        if is_terminal_event_type(&row.event_type) {
            found_terminal = Some(terminal_event_type_to_state(&row.event_type));
        } else if row.event_type == "WorkflowRedriven" {
            found_terminal = None;
        }
    }
    (last_sent, found_terminal, false)
}

/// Send the terminal `stream-end` frame. The reason comes from a fresh read of the authoritative
/// run state. The terminal event and the state column commit in the same transaction, so once a
/// terminal event is visible the final state is too.
async fn send_stream_end<S: EventSource>(
    source: &mut S,
    exec_id: ExecutionId,
    tx: &mut SseSender,
    last_event_id: Option<i32>,
    event_derived_state: &str,
) {
    let state = source.row_state().await;
    let reason = stream_end_reason(state.as_deref(), event_derived_state);
    let _ = tx
        .send(Ok(stream_end_frame(exec_id, last_event_id, &reason)))
        .await;
}

/// The producer of the execution event stream.
///
/// It sends the backfill first. A run that is terminal then gets `stream-end`. Otherwise the live
/// loop sends the events after the cursor on each wake and each idle tick, until a terminal event.
/// The caller writes the close audit after it returns.
pub async fn run_event_stream<S: EventSource>(
    source: &mut S,
    start: EventStreamStart,
    tx: &mut SseSender,
) {
    let EventStreamStart {
        exec_id,
        backfill,
        client_cursor,
        terminal_at_open,
        keepalive,
    } = start;

    // Track whether a terminal event appears in the backfill. The run may
    // have reached its end between the open read and the backfill read.
    let mut backfill_terminal: Option<&'static str> = None;
    for row in &backfill {
        let frame = execution_event_frame(row.event_id, &row.event_type, row.data.clone());
        if tx.send(Ok(frame)).await.is_err() {
            return;
        }
        if is_terminal_event_type(&row.event_type) {
            backfill_terminal = Some(terminal_event_type_to_state(&row.event_type));
        } else if row.event_type == "WorkflowRedriven" {
            backfill_terminal = None;
        }
    }

    // An empty backfill means nothing NEW was found. It does not mean no
    // event_id is known, so the cursor falls back to the client's own.
    let mut last_sent: Option<i32> = backfill.last().map(|r| r.event_id).or(client_cursor);

    // The backfill state reflects the transition even if the open read ran
    // before the row was committed.
    let effective_terminal: Option<&str> = backfill_terminal.or(terminal_at_open.as_deref());
    if let Some(state) = effective_terminal {
        send_stream_end(source, exec_id, tx, last_sent, state).await;
        return;
    }

    // A shared wake channel carries the wakes of every run. A follow on each
    // wake would cost one resolve per foreign append. So the loop follows the
    // run at most once per keepalive, and each idle tick passes one interval.
    let mut recheck = ShardRecheck::new(keepalive);
    loop {
        if recheck.due() && source.follow().await.is_err() {
            let _ = tx.send(Ok(shard_fence_error_event())).await;
            return;
        }
        // Use 2× keepalive as the wait so the KeepAlive wrapper has time to
        // send its ping before this loop wakes and re-checks.
        match source.wait(keepalive.saturating_mul(2)).await {
            EventWake::Notified | EventWake::Reopened => {}
            // A shared wake channel carries the events of every run.
            EventWake::Foreign => continue,
            EventWake::TimedOut => {
                // Check whether the client has disconnected while idle.
                // `send` and `try_send` see a drop only on a write.
                if tx.is_closed() {
                    return;
                }
            }
            EventWake::Failed => return,
        }
        // A read on each wake, and a safety-net read on each idle tick. The
        // tick catches events that a failed read or a lost wake left behind.
        let rows = match source.read_after().await {
            EventRead::Rows(rows) => rows,
            EventRead::Skip => continue,
            EventRead::LeftFence => {
                let _ = tx.send(Ok(shard_fence_error_event())).await;
                return;
            }
        };
        let (sent, terminal_state, slow) = send_event_rows(&rows, last_sent, tx);
        last_sent = sent;
        if slow {
            let _ = tx.try_send(Ok(slow_consumer_frame(last_sent)));
            return;
        }
        if let Some(state) = terminal_state {
            send_stream_end(source, exec_id, tx, last_sent, state).await;
            return;
        }
    }
}

// ── The workflow change stream ──────────────────────────────────────────────

/// The shortest gap between two `changed` frames on the change stream.
pub const WORKFLOW_CHANGES_MIN_GAP: Duration = Duration::from_secs(1);

/// Bounded producer→SSE channel capacity for the change stream.
pub const WORKFLOW_CHANGES_CHANNEL_CAPACITY: usize = 4;

/// The shared state of the change sources of one change stream.
///
/// Each source notes each change and closes the signal when it ends. The
/// producer coalesces the notes into `changed` frames.
#[derive(Default)]
pub struct WorkflowChangeSignal {
    notify: tokio::sync::Notify,
    count: AtomicU64,
    closed: AtomicBool,
}

impl WorkflowChangeSignal {
    /// Count one change and wake the producer.
    pub fn note(&self) {
        self.note_changes(1);
    }

    /// Count `count` changes and wake the producer. A count of zero does
    /// nothing.
    pub fn note_changes(&self, count: u64) {
        if count == 0 {
            return;
        }
        self.count.fetch_add(count, Ordering::Relaxed);
        self.notify.notify_one();
    }

    /// Wait for changes, and take their count. Returns `None` once a source
    /// closed.
    #[cfg(feature = "sqlite")]
    pub(crate) async fn next_changes(&self) -> Option<u64> {
        loop {
            self.notify.notified().await;
            if self.closed.load(Ordering::Acquire) {
                return None;
            }
            let count = self.count.swap(0, Ordering::Relaxed);
            if count > 0 {
                return Some(count);
            }
        }
    }

    /// Mark a source closed and wake the producer, which ends the stream.
    pub fn close(&self) {
        self.closed.store(true, Ordering::Release);
        self.notify.notify_one();
    }

    /// The changes that no frame counted yet, and whether a source closed.
    #[cfg(all(test, feature = "sqlite"))]
    pub(crate) fn pending(&self) -> (u64, bool) {
        (
            self.count.load(Ordering::Relaxed),
            self.closed.load(Ordering::Acquire),
        )
    }
}

/// The `changed` frame. It names no run and holds no payload.
pub fn changed_frame(count: u64) -> Event {
    Event::default()
        .event("changed")
        .data(serde_json::json!({ "notifications": count }).to_string())
}

/// The last frame of a change stream whose source closed. The client
/// connects again.
pub fn change_listener_closed_frame() -> Event {
    Event::default()
        .event("stream-error")
        .data(r#"{"error":"listener_closed","retry":true}"#)
}

/// The producer of the change stream.
///
/// It sends `event: changed` with the count of changes since the last frame,
/// at most once each [`WORKFLOW_CHANGES_MIN_GAP`]. A closed source ends the
/// stream with `event: stream-error`.
pub async fn run_change_stream(
    signal: Arc<WorkflowChangeSignal>,
    keepalive: Duration,
    mut tx: SseSender,
) {
    loop {
        // `Notify` keeps one permit, so changes during the gap below
        // join into the next frame.
        tokio::select! {
            () = signal.notify.notified() => {}
            () = tokio::time::sleep(keepalive) => {
                if tx.is_closed() {
                    return;
                }
                continue;
            }
        }
        if signal.closed.load(Ordering::Acquire) {
            let _ = tx.send(Ok(change_listener_closed_frame())).await;
            return;
        }
        let count = signal.count.swap(0, Ordering::Relaxed);
        // A late permit from a change that the last frame counted.
        if count == 0 {
            continue;
        }
        if tx.send(Ok(changed_frame(count))).await.is_err() {
            return;
        }
        tokio::time::sleep(WORKFLOW_CHANGES_MIN_GAP).await;
    }
}

#[cfg(test)]
mod tests {
    use std::collections::VecDeque;

    use autumn_web::reexports::axum;
    use serde_json::{Value, json};

    use super::*;

    /// Run a producer and read the SSE body that it writes.
    async fn body_of<F>(producer: impl FnOnce(SseSender) -> F) -> String
    where
        F: Future<Output = ()>,
    {
        let (tx, rx) = futures::channel::mpsc::channel(PROGRESS_STREAM_CHANNEL_CAPACITY);
        // The client reads while the producer runs, so a blocking send ends.
        let body = axum::response::sse::Sse::new(rx).into_response();
        let ((), bytes) = tokio::join!(
            producer(tx),
            axum::body::to_bytes(body.into_body(), usize::MAX)
        );
        let bytes = bytes.expect("body");
        String::from_utf8(bytes.to_vec()).expect("utf-8")
    }

    fn chunk(seq: u64, value: Value) -> ProgressNotifyPayload {
        ProgressNotifyPayload {
            seq,
            chunk: value,
            activity: false,
        }
    }

    #[tokio::test(start_paused = true)]
    async fn the_progress_stream_resolves_its_shard_at_most_once_per_interval() {
        let every = Duration::from_secs(15);
        let mut recheck = ShardRecheck::new(every);
        // A burst of chunks within one interval costs no resolve.
        for _ in 0..100 {
            assert!(!recheck.due());
        }
        tokio::time::advance(every).await;
        assert!(recheck.due(), "one interval has passed");
        assert!(!recheck.due(), "the next interval starts");
        tokio::time::advance(every / 2).await;
        assert!(!recheck.due());
        tokio::time::advance(every / 2).await;
        assert!(recheck.due());
    }

    #[tokio::test]
    async fn an_activity_chunk_never_takes_the_id_of_a_workflow_chunk() {
        let activity = ProgressNotifyPayload {
            seq: 0,
            chunk: json!({"data": "tok"}),
            activity: true,
        };
        let text = body_of(|mut tx| async move {
            tx.try_send(Ok(progress_stream_event(&chunk(42, json!({"step": 0})))))
                .expect("send");
            tx.try_send(Ok(progress_stream_event(&activity)))
                .expect("send");
        })
        .await;
        assert!(
            text.contains("event: progress\ndata: {\"step\":0}\nid: 42\n\n"),
            "{text:?}"
        );
        assert!(
            text.contains("event: activity\ndata: {\"data\":\"tok\"}\n\n"),
            "{text:?}"
        );
        assert_eq!(text.matches("id:").count(), 1, "{text:?}");
    }

    /// A scripted progress source.
    struct FakeProgress {
        follows: VecDeque<Result<(), LeftFence>>,
        wakes: VecDeque<ProgressWake>,
        polls: VecDeque<ProgressPoll>,
    }

    impl FakeProgress {
        fn new(wakes: Vec<ProgressWake>, polls: Vec<ProgressPoll>) -> Self {
            Self {
                follows: VecDeque::new(),
                wakes: wakes.into(),
                polls: polls.into(),
            }
        }
    }

    impl ProgressSource for FakeProgress {
        fn follow(&mut self) -> impl std::future::Future<Output = Result<(), LeftFence>> + Send {
            std::future::ready(self.follows.pop_front().unwrap_or(Ok(())))
        }

        fn wait(
            &mut self,
            _timeout: Duration,
        ) -> impl std::future::Future<Output = ProgressWake> + Send {
            std::future::ready(self.wakes.pop_front().unwrap_or(ProgressWake::TimedOut))
        }

        fn live_state(&mut self) -> impl std::future::Future<Output = ProgressPoll> + Send {
            std::future::ready(self.polls.pop_front().unwrap_or(ProgressPoll::Wait))
        }
    }

    #[tokio::test]
    async fn the_progress_loop_drains_the_last_chunk_before_the_end_frame() {
        let source = FakeProgress::new(
            vec![
                ProgressWake::Chunk(chunk(1, json!("a"))),
                ProgressWake::TimedOut,
                ProgressWake::TimedOut,
                // In flight when the poll sees the end.
                ProgressWake::Chunk(chunk(2, json!("b"))),
                ProgressWake::TimedOut,
            ],
            vec![ProgressPoll::Wait, ProgressPoll::End("completed".into())],
        );
        let text = body_of(|tx| run_progress_stream(source, Duration::from_secs(1), tx)).await;
        assert_eq!(
            text,
            "event: progress\ndata: \"a\"\nid: 1\n\n\
             event: progress\ndata: \"b\"\nid: 2\n\n\
             event: end\ndata: {\"reason\":\"completed\"}\n\n"
        );
    }

    #[tokio::test]
    async fn a_closed_progress_source_ends_with_the_listen_error() {
        let source = FakeProgress::new(vec![ProgressWake::Closed], vec![]);
        let text = body_of(|tx| run_progress_stream(source, Duration::from_secs(1), tx)).await;
        assert_eq!(
            text,
            "event: error\ndata: {\"error\":\"listen_connection_closed\"}\n\n"
        );
    }

    #[tokio::test]
    async fn a_progress_run_that_left_the_fence_ends_with_the_fence_error() {
        let mut source = FakeProgress::new(vec![], vec![]);
        source.follows.push_back(Err(LeftFence));
        let text = body_of(|tx| run_progress_stream(source, Duration::from_secs(1), tx)).await;
        assert_eq!(
            text,
            "event: error\ndata: {\"error\":\"outside_shard_fence\",\"retry\":true}\n\n"
        );
        let source = FakeProgress::new(vec![ProgressWake::TimedOut], vec![ProgressPoll::LeftFence]);
        let text = body_of(|tx| run_progress_stream(source, Duration::from_secs(1), tx)).await;
        assert!(text.contains("outside_shard_fence"), "{text:?}");
    }

    /// Headers that carry one `Last-Event-ID`.
    fn last_event_id(value: &str) -> axum::http::HeaderMap {
        let mut headers = axum::http::HeaderMap::new();
        headers.insert(
            "last-event-id",
            axum::http::HeaderValue::from_str(value).expect("header value"),
        );
        headers
    }

    #[test]
    fn durable_stream_cursor_reads_the_query_then_the_header() {
        let none = axum::http::HeaderMap::new();
        assert_eq!(durable_stream_cursor(None, &none).ok(), Some(None));
        assert_eq!(
            durable_stream_cursor(None, &last_event_id(" 41 ")).ok(),
            Some(Some(41))
        );
        assert_eq!(
            durable_stream_cursor(Some(7), &last_event_id("41")).ok(),
            Some(Some(7)),
            "the query parameter wins over the header"
        );
        assert_eq!(
            durable_stream_cursor(Some(u64::MAX), &none).ok(),
            Some(Some(i64::MAX)),
            "an offset above i64::MAX clamps, so the reader gets nothing more"
        );
    }

    #[test]
    fn durable_stream_cursor_rejects_a_malformed_header() {
        for bad in ["abc", "-1", "1.5", ""] {
            assert!(
                durable_stream_cursor(None, &last_event_id(bad)).is_err(),
                "{bad:?} must be a 400"
            );
        }
    }

    /// A durable source over stored rows. A wake script drives the live
    /// mode, and `grow` adds rows at a wake. The end poll adds `terminal`.
    struct FakeDurable {
        rows: Vec<(i64, Value)>,
        grow: VecDeque<Vec<(i64, Value)>>,
        wakes: VecDeque<DurableWake>,
        polls: VecDeque<ProgressPoll>,
        terminal: Vec<(i64, Value)>,
    }

    impl FakeDurable {
        fn new(stored: i64) -> Self {
            Self {
                rows: (0..stored).map(|o| (o, json!(o))).collect(),
                grow: VecDeque::new(),
                wakes: VecDeque::new(),
                polls: VecDeque::new(),
                terminal: Vec::new(),
            }
        }
    }

    impl DurableSource for FakeDurable {
        fn read_after(
            &mut self,
            cursor: Option<i64>,
            limit: i64,
        ) -> impl std::future::Future<Output = DurableRead> + Send {
            std::future::ready({
                DurableRead::Rows(
                    self.rows
                        .iter()
                        .filter(|(o, _)| cursor.is_none_or(|c| *o > c))
                        .take(usize::try_from(limit).expect("limit"))
                        .cloned()
                        .collect(),
                )
            })
        }

        fn follow(&mut self) -> impl std::future::Future<Output = Result<(), LeftFence>> + Send {
            std::future::ready(Ok(()))
        }

        fn wait(
            &mut self,
            _timeout: Duration,
        ) -> impl std::future::Future<Output = DurableWake> + Send {
            std::future::ready({
                let wake = self.wakes.pop_front().unwrap_or(DurableWake::Closed);
                if matches!(wake, DurableWake::Woken)
                    && let Some(more) = self.grow.pop_front()
                {
                    self.rows.extend(more);
                }
                wake
            })
        }

        fn live_state(&mut self) -> impl std::future::Future<Output = ProgressPoll> + Send {
            std::future::ready({
                let poll = self.polls.pop_front().unwrap_or(ProgressPoll::Wait);
                if matches!(poll, ProgressPoll::End(_)) {
                    self.rows.append(&mut self.terminal);
                }
                poll
            })
        }
    }

    fn durable_offsets(text: &str) -> Vec<i64> {
        text.split("\n\n")
            .filter(|block| block.contains("event: progress"))
            .filter_map(|block| {
                block
                    .lines()
                    .find_map(|l| l.strip_prefix("id: "))
                    .and_then(|id| id.parse().ok())
            })
            .collect()
    }

    #[tokio::test]
    async fn a_terminal_durable_stream_sends_every_page_then_ends() {
        let stored = DURABLE_STREAM_PAGE + 5;
        let source = FakeDurable::new(stored);
        let start = DurableStart::Terminal("completed".into());
        let text = body_of(|tx| async move {
            run_durable_stream(source, Some(1), start, Duration::from_secs(1), tx).await;
        })
        .await;
        assert_eq!(durable_offsets(&text), (2..stored).collect::<Vec<_>>());
        assert!(
            text.starts_with("id: 2\nevent: progress\ndata: 2\n\n"),
            "{text:?}"
        );
        assert!(
            text.ends_with("event: end\ndata: {\"reason\":\"completed\"}\n\n"),
            "{text:?}"
        );
    }

    #[tokio::test]
    async fn a_live_durable_stream_reads_the_terminal_cycle_before_the_end() {
        let mut source = FakeDurable::new(2);
        source.grow.push_back(vec![(2, json!(2))]);
        source.wakes = VecDeque::from([DurableWake::Woken, DurableWake::TimedOut]);
        source.terminal.push((3, json!(3)));
        source.polls.push_back(ProgressPoll::End("failed".into()));
        let text = body_of(|tx| async move {
            run_durable_stream(source, None, DurableStart::Live, Duration::from_secs(1), tx).await;
        })
        .await;
        // The chunk of the terminal cycle commits with the state, so the
        // drain after the end poll still reads it.
        assert_eq!(durable_offsets(&text), [0, 1, 2, 3]);
        assert!(text.ends_with("event: end\ndata: {\"reason\":\"failed\"}\n\n"));
    }

    #[tokio::test]
    async fn a_closed_durable_source_ends_with_the_listen_error() {
        let source = FakeDurable::new(1);
        let text = body_of(|tx| async move {
            run_durable_stream(source, None, DurableStart::Live, Duration::from_secs(1), tx).await;
        })
        .await;
        assert_eq!(durable_offsets(&text), [0]);
        assert!(text.ends_with("event: error\ndata: {\"error\":\"listen_connection_closed\"}\n\n"));
    }

    #[test]
    fn authoritative_terminated_state_overrides_cancelled_event_label() {
        // The reused WorkflowCancelled event yields "cancelled". But a force-terminated run's row
        // state is TERMINATED, and the authoritative state must win, so stream-end surfaces
        // "terminated".
        assert_eq!(
            stream_end_reason(Some("TERMINATED"), "cancelled"),
            "terminated"
        );
    }

    #[test]
    fn cooperative_cancel_stays_cancelled() {
        assert_eq!(
            stream_end_reason(Some("CANCELLED"), "cancelled"),
            "cancelled"
        );
    }

    #[test]
    fn other_terminal_states_map_from_authoritative_state() {
        assert_eq!(
            stream_end_reason(Some("COMPLETED"), "completed"),
            "completed"
        );
        assert_eq!(
            stream_end_reason(Some("TIMED_OUT"), "timed-out"),
            "timed-out"
        );
        assert_eq!(
            stream_end_reason(Some("CONTINUED_AS_NEW"), "continued-as-new"),
            "continued-as-new"
        );
    }

    #[test]
    fn non_terminal_or_missing_state_falls_back_to_event_label() {
        // Not-yet-committed race: a terminal event was observed before the state column flipped —
        // keep the event-derived label.
        assert_eq!(stream_end_reason(Some("RUNNING"), "cancelled"), "cancelled");
        assert_eq!(stream_end_reason(None, "terminated"), "terminated");
    }

    #[test]
    fn state_reverses_the_reason_mapping() {
        assert_eq!(stream_end_state("completed"), "COMPLETED");
        assert_eq!(stream_end_state("failed"), "FAILED");
        assert_eq!(stream_end_state("cancelled"), "CANCELLED");
        assert_eq!(stream_end_state("timed-out"), "TIMED_OUT");
        assert_eq!(stream_end_state("terminated"), "TERMINATED");
        assert_eq!(stream_end_state("continued-as-new"), "CONTINUED_AS_NEW");
    }

    #[test]
    fn payload_carries_reason_execution_id_and_state() {
        let exec_id = ExecutionId::new();
        let payload = stream_end_payload(exec_id, "timed-out");
        let value: Value = serde_json::from_str(&payload).unwrap();
        assert_eq!(value["reason"], "timed-out");
        assert_eq!(value["execution_id"], exec_id.to_string());
        assert_eq!(value["state"], "TIMED_OUT");
    }

    /// A scripted event source.
    struct FakeEvents {
        wakes: VecDeque<EventWake>,
        reads: VecDeque<EventRead>,
        state: Option<String>,
        /// The calls of `follow`: each is a shard resolve on Postgres.
        follows: usize,
    }

    impl FakeEvents {
        fn new(wakes: Vec<EventWake>, reads: Vec<EventRead>, state: Option<&str>) -> Self {
            Self {
                wakes: wakes.into(),
                reads: reads.into(),
                state: state.map(ToOwned::to_owned),
                follows: 0,
            }
        }
    }

    impl EventSource for FakeEvents {
        fn follow(&mut self) -> impl std::future::Future<Output = Result<(), LeftFence>> + Send {
            self.follows += 1;
            std::future::ready(Ok(()))
        }

        /// A timed-out wait takes its whole timeout. Each other wake comes
        /// at once.
        fn wait(
            &mut self,
            timeout: Duration,
        ) -> impl std::future::Future<Output = EventWake> + Send {
            let wake = self.wakes.pop_front().unwrap_or(EventWake::Failed);
            async move {
                if matches!(wake, EventWake::TimedOut) {
                    tokio::time::sleep(timeout).await;
                }
                wake
            }
        }

        fn read_after(&mut self) -> impl std::future::Future<Output = EventRead> + Send {
            std::future::ready(self.reads.pop_front().unwrap_or(EventRead::Skip))
        }

        fn row_state(&mut self) -> impl std::future::Future<Output = Option<String>> + Send {
            std::future::ready(self.state.clone())
        }
    }

    fn event(event_id: i32, event_type: &str) -> StreamedEvent {
        StreamedEvent {
            event_id,
            event_type: event_type.to_owned(),
            data: "{}".to_owned(),
        }
    }

    fn start(exec_id: ExecutionId, backfill: Vec<StreamedEvent>) -> EventStreamStart {
        EventStreamStart {
            exec_id,
            backfill,
            client_cursor: Some(3),
            terminal_at_open: None,
            keepalive: Duration::from_secs(1),
        }
    }

    #[tokio::test]
    async fn a_terminal_backfill_ends_the_event_stream_with_the_row_state() {
        let exec_id = ExecutionId::new();
        let mut source = FakeEvents::new(Vec::new(), Vec::new(), Some("TERMINATED"));
        let backfill = vec![event(4, "TimerFired"), event(5, "WorkflowCancelled")];
        let text = body_of(|mut tx| async move {
            run_event_stream(&mut source, start(exec_id, backfill), &mut tx).await;
        })
        .await;
        let end = format!(
            "id: 5\nevent: stream-end\ndata: {{\"execution_id\":\"{exec_id}\",\
             \"reason\":\"terminated\",\"state\":\"TERMINATED\"}}\n\n"
        );
        assert_eq!(
            text,
            format!(
                "id: 4\nevent: TimerFired\ndata: {{}}\n\n\
                 id: 5\nevent: WorkflowCancelled\ndata: {{}}\n\n{end}"
            )
        );
    }

    #[tokio::test(start_paused = true)]
    async fn the_live_event_loop_skips_foreign_wakes_and_ends_on_a_terminal_event() {
        let exec_id = ExecutionId::new();
        let mut source = FakeEvents::new(
            vec![EventWake::Foreign, EventWake::Notified, EventWake::TimedOut],
            vec![
                EventRead::Rows(vec![event(4, "TimerFired")]),
                EventRead::Rows(vec![event(5, "WorkflowCompleted")]),
            ],
            None,
        );
        let text = body_of(|mut tx| async move {
            run_event_stream(&mut source, start(exec_id, Vec::new()), &mut tx).await;
        })
        .await;
        assert!(text.starts_with("id: 4\nevent: TimerFired\n"), "{text:?}");
        assert!(
            text.contains("id: 5\nevent: stream-end\n")
                && text.contains("\"reason\":\"completed\""),
            "{text:?}"
        );
    }

    #[tokio::test]
    async fn an_empty_backfill_of_a_terminal_run_echoes_the_client_cursor() {
        let exec_id = ExecutionId::new();
        let mut source = FakeEvents::new(Vec::new(), Vec::new(), Some("COMPLETED"));
        let mut begin = start(exec_id, Vec::new());
        begin.terminal_at_open = Some("completed".into());
        let text = body_of(|mut tx| async move {
            run_event_stream(&mut source, begin, &mut tx).await;
        })
        .await;
        assert!(text.starts_with("id: 3\nevent: stream-end\n"), "{text:?}");
    }

    #[tokio::test]
    async fn a_full_live_buffer_ends_with_slow_consumer() {
        let exec_id = ExecutionId::new();
        let mut source = FakeEvents::new(
            vec![EventWake::Notified],
            vec![EventRead::Rows(vec![
                event(4, "TimerFired"),
                event(5, "TimerFired"),
                event(6, "TimerFired"),
            ])],
            None,
        );
        // A zero buffer still holds one frame for the sender, so the
        // second event does not fit.
        let (mut tx, mut rx) = futures::channel::mpsc::channel(0);
        run_event_stream(&mut source, start(exec_id, Vec::new()), &mut tx).await;
        drop(tx);
        let mut sent = 0;
        while rx.try_recv().is_ok() {
            sent += 1;
        }
        // The full buffer also refuses the slow-consumer frame, and the
        // loop returns at once.
        assert_eq!(sent, 1, "one buffered frame");
    }

    /// The Postgres wake channel carries the events of every run of the
    /// shard. A burst of foreign wakes must cost no shard resolve. Each
    /// resolve takes a pool connection and runs a query.
    #[tokio::test(start_paused = true)]
    async fn a_burst_of_foreign_wakes_costs_no_shard_follow() {
        let exec_id = ExecutionId::new();
        let mut wakes: Vec<EventWake> = (0..500).map(|_| EventWake::Foreign).collect();
        wakes.push(EventWake::Notified);
        let mut source = FakeEvents::new(
            wakes,
            vec![EventRead::Rows(vec![event(4, "WorkflowCompleted")])],
            Some("COMPLETED"),
        );
        let text = body_of(|mut tx| {
            let source = &mut source;
            async move {
                run_event_stream(source, start(exec_id, Vec::new()), &mut tx).await;
            }
        })
        .await;
        assert!(text.contains("event: stream-end"), "{text:?}");
        assert_eq!(source.follows, 0, "a foreign wake resolves no shard");
    }

    /// The loop still follows the run once per keepalive. An idle tick
    /// waits two keepalives, so each tick follows once.
    #[tokio::test(start_paused = true)]
    async fn an_idle_tick_follows_the_run_once() {
        let exec_id = ExecutionId::new();
        let mut source = FakeEvents::new(
            vec![
                EventWake::TimedOut,
                EventWake::TimedOut,
                EventWake::Notified,
            ],
            vec![
                EventRead::Rows(Vec::new()),
                EventRead::Rows(Vec::new()),
                EventRead::Rows(vec![event(4, "WorkflowCompleted")]),
            ],
            Some("COMPLETED"),
        );
        let text = body_of(|mut tx| {
            let source = &mut source;
            async move {
                run_event_stream(source, start(exec_id, Vec::new()), &mut tx).await;
            }
        })
        .await;
        assert!(text.contains("event: stream-end"), "{text:?}");
        assert_eq!(source.follows, 2, "one follow after each idle tick");
    }

    /// A read can return events that the stream already sent, for example
    /// after a cursor falls back to the start of the run. The loop sends
    /// each `event_id` once, in order.
    #[tokio::test(start_paused = true)]
    async fn the_live_event_loop_sends_no_event_id_twice() {
        let exec_id = ExecutionId::new();
        let mut source = FakeEvents::new(
            vec![EventWake::Notified, EventWake::Notified],
            vec![
                EventRead::Rows(vec![
                    event(2, "TimerFired"),
                    event(3, "TimerFired"),
                    event(4, "TimerFired"),
                ]),
                EventRead::Rows(vec![
                    event(0, "WorkflowStarted"),
                    event(4, "TimerFired"),
                    event(5, "WorkflowCompleted"),
                ]),
            ],
            Some("COMPLETED"),
        );
        let text = body_of(|mut tx| async move {
            run_event_stream(&mut source, start(exec_id, Vec::new()), &mut tx).await;
        })
        .await;
        let ids: Vec<&str> = text
            .split("\n\n")
            .filter(|frame| !frame.contains("event: stream-end"))
            .filter_map(|frame| frame.lines().find_map(|l| l.strip_prefix("id: ")))
            .collect();
        assert_eq!(ids, ["4", "5"], "{text:?}");
        assert!(text.contains("id: 5\nevent: stream-end\n"), "{text:?}");
    }

    fn cursor_of(value: Option<&str>) -> Result<Option<i32>, u16> {
        let mut headers = axum::http::HeaderMap::new();
        if let Some(value) = value {
            headers.insert("last-event-id", value.parse().unwrap());
        }
        event_stream_cursor(&headers).map_err(|error| error.into_response().status().as_u16())
    }

    #[test]
    fn the_event_stream_cursor_is_a_non_negative_event_id() {
        assert_eq!(cursor_of(None), Ok(None));
        assert_eq!(cursor_of(Some("0")), Ok(Some(0)));
        assert_eq!(cursor_of(Some("41")), Ok(Some(41)));
        assert_eq!(
            cursor_of(Some("-1")),
            Err(400),
            "a negative cursor is refused"
        );
        assert_eq!(cursor_of(Some("not-a-number")), Err(400));
        assert_eq!(
            cursor_of(Some("4294967296")),
            Err(400),
            "an event_id is an i32"
        );
    }

    #[tokio::test]
    async fn a_refused_cursor_names_invalid_last_event_id() {
        let mut headers = axum::http::HeaderMap::new();
        headers.insert("last-event-id", "-3".parse().unwrap());
        let response = event_stream_cursor(&headers)
            .expect_err("refused")
            .into_response();
        let bytes = axum::body::to_bytes(response.into_body(), usize::MAX)
            .await
            .unwrap();
        let body: Value = serde_json::from_slice(&bytes).unwrap();
        assert_eq!(body["error"], "invalid_last_event_id", "{body}");
        assert!(body["message"].is_string(), "{body}");
    }

    #[tokio::test(start_paused = true)]
    async fn the_change_loop_joins_changes_into_one_frame_and_ends_on_close() {
        let signal = Arc::new(WorkflowChangeSignal::default());
        signal.note();
        signal.note();
        signal.note();
        let closer = signal.clone();
        tokio::spawn(async move {
            tokio::time::sleep(WORKFLOW_CHANGES_MIN_GAP * 2).await;
            closer.close();
        });
        let text = body_of(|tx| run_change_stream(signal, Duration::from_secs(15), tx)).await;
        assert_eq!(
            text,
            "event: changed\ndata: {\"notifications\":3}\n\n\
             event: stream-error\ndata: {\"error\":\"listener_closed\",\"retry\":true}\n\n"
        );
    }
}
