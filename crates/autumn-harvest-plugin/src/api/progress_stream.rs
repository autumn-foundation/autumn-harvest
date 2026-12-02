//! The workflow progress stream.

use super::db_access::{
    FencedCheckout, db_conn_for_execution, load_execution, resolve_shard_best_effort,
    shard_fence_error_event, stream_conn_for_execution, stream_live_shard,
};
use super::errors::map_error;
use super::parsing::parse_execution_id;
use super::state::HarvestApiState;
use super::workflow_detail::is_terminal_state;
use autumn_harvest::schema::harvest_workflow_executions;
use autumn_harvest::types::ExecutionId;
use autumn_web::error::AutumnError;
use autumn_web::reexports::axum;
use axum::Extension;
use axum::extract::Path;
use axum::response::IntoResponse;
use diesel::{OptionalExtension, QueryDsl};
use diesel_async::RunQueryDsl;

/// Terminal-close poll cadence / keepalive ceiling for the workflow progress SSE
/// stream (issue #791).
///
/// It bounds how long after a workflow reaches a terminal state the final
/// `event: end` frame is emitted. There is no terminal *chunk*, so a periodic
/// terminal-state poll on the idle tick drives the close. The configured
/// `sse_keepalive_interval` caps it, so operators (and tests) can shorten it. A
/// modest default keeps close latency bounded.
pub const PROGRESS_STREAM_KEEPALIVE: std::time::Duration = std::time::Duration::from_secs(5);

/// Bounded producer→SSE channel capacity for the progress stream.
///
/// Progress is a best-effort side channel. Chunks are sent non-blocking
/// (`try_send`). So when a slow client fills this buffer, the *excess* chunks
/// are DROPPED. They are never buffered unboundedly, and never back-pressured
/// into the shared Postgres async NOTIFY queue. The monotonic `seq` lets the
/// client detect the resulting gap. A disconnected receiver ends the stream.
pub(super) const PROGRESS_STREAM_CHANNEL_CAPACITY: usize = 256;

/// Short, non-zero grace window used to drain any progress chunk still in flight
/// in the LISTEN driver's internal buffer *before* emitting the terminal
/// `event: end` frame.
///
/// The terminal close is driven by an idle keepalive tick that polls terminal
/// state. When that tick fires, the workflow's FINAL published chunk may have
/// been delivered on the listener socket but not yet forwarded by the driver
/// task. A `Duration::ZERO` poll would race and drop it. A short non-zero grace
/// gives the driver time to forward a just-delivered notification, so the last
/// chunk is not lost on close.
const PROGRESS_STREAM_FINAL_DRAIN_GRACE: std::time::Duration = std::time::Duration::from_millis(75);

/// What the progress stream's terminal-state poll found.
pub(super) enum ProgressPoll {
    /// The run reached a terminal state, or its row is gone. The stream ends
    /// with `event: end` and this reason.
    End(String),
    /// The run is still live, or the poll hit a transient failure. The next
    /// idle tick polls again.
    Wait,
    /// The run left the request's shard fence (issue #1803). The stream ends
    /// with `event: error`, and the client reconnects.
    LeftFence,
}

/// Poll the execution's terminal state for the progress stream's close check.
///
/// [`ProgressPoll::End`] means the stream should end. The execution reached
/// a terminal state, or retention deleted its row. Retention only deletes a
/// terminal execution. [`ProgressPoll::Wait`] keeps the stream waiting. The
/// run is still live, or a transient DB or pool error hit, and the next idle
/// tick retries. A checkout the shard fence refuses is
/// [`ProgressPoll::LeftFence`], never a wait.
pub(super) async fn progress_stream_end_reason(
    api_state: &HarvestApiState,
    exec_id: ExecutionId,
) -> ProgressPoll {
    let mut conn = match stream_conn_for_execution(api_state, exec_id).await {
        FencedCheckout::Ready(conn) => conn,
        FencedCheckout::Retry => return ProgressPoll::Wait,
        FencedCheckout::LeftFence => return ProgressPoll::LeftFence,
    };
    let Ok(state) = harvest_workflow_executions::table
        .find(exec_id.as_uuid())
        .select(harvest_workflow_executions::state)
        .first::<String>(&mut conn)
        .await
        .optional()
    else {
        return ProgressPoll::Wait;
    };
    match state {
        // Row gone: retention only deletes terminal executions, so end the stream.
        None => ProgressPoll::End("deleted".to_string()),
        Some(s) if is_terminal_state(&s) => ProgressPoll::End(s.to_lowercase().replace('_', "-")),
        Some(_) => ProgressPoll::Wait,
    }
}

/// The SSE frame of one chunk on the progress channel.
///
/// A workflow chunk is a `progress` frame. Its `id:` is the `seq`, and its
/// data is the chunk as published, with no envelope. An activity chunk (issue
/// #2268) is an `activity` frame with no `id:`. Its `seq` restarts at each
/// attempt, so it must not reach the `id:` of the workflow chunks.
///
/// axum writes the fields in the order of the calls. Each frame thus sends
/// `event:`, then `data:`, then `id:`.
fn progress_stream_event(
    payload: &autumn_harvest::notify::ProgressNotifyPayload,
) -> axum::response::sse::Event {
    let event = axum::response::sse::Event::default();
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
/// A resolve takes a pool connection and runs a query. An activity sends a
/// chunk per model token (issue #2268). So one resolve before each wait would
/// cost one checkout per token.
struct ShardRecheck {
    every: std::time::Duration,
    last: tokio::time::Instant,
}

impl ShardRecheck {
    /// The handler resolved the shard just now, so the first recheck waits
    /// one interval.
    fn new(every: std::time::Duration) -> Self {
        Self {
            every,
            last: tokio::time::Instant::now(),
        }
    }

    /// True when one interval has passed since the last resolve. It then
    /// starts the next interval.
    fn due(&mut self) -> bool {
        let now = tokio::time::Instant::now();
        if now.duration_since(self.last) < self.every {
            return false;
        }
        self.last = now;
        true
    }
}

/// `GET /workflows/{id}/stream`
///
/// Ephemeral, best-effort **live-output side channel** (issue #791). Streams the
/// ordered progress chunks a running workflow publishes via
/// [`WorkflowContext::publish_progress`](autumn_harvest::context::WorkflowContext::publish_progress)
/// over Postgres LISTEN/NOTIFY, with sub-second delivery and no DB connection
/// held between chunks.
///
/// **Auth**: this route inherits the management API's configured auth middleware
/// (`HarvestPlugin::api_with_auth`). It is deliberately **NOT** admin-gated
/// (issue #791 AC5: an app's end-users stream their own workflows). With no
/// middleware configured, the route is open. Embedders exposing streams to
/// untrusted end-users should configure `api_with_auth` or front it with their
/// own auth.
///
/// SSE wire format:
/// ```text
/// id: <seq>            (monotonic, epoch-prefixed; a gap ⇒ missed chunk)
/// event: progress
/// data: <chunk JSON>   (compact, single-line)
///
/// ```
/// An activity of the run can send live chunks too (issue #2268). Each one is
/// an `event: activity` frame with no `id:`. Its data holds the attempt, the
/// index in the attempt and the chunk. See `docs/streaming-progress.md`.
///
/// A final `event: end` frame is emitted when the execution reaches a terminal
/// state, and the stream then closes. `event: error` is sent if the LISTEN
/// connection drops. It is also sent if the run leaves the request's shard
/// fence after a rebalance cutover (issue #1803). That frame carries
/// `{"error":"outside_shard_fence","retry":true}`. The client then reconnects,
/// and the reconnect is authorized against the live shard. Keepalive `: ping`
/// comments (axum `KeepAlive`) keep proxies from idling the connection.
///
/// **Progress chunks are EPHEMERAL**: never recorded in `harvest_events`, never
/// replayed, and there is **no backfill** on (re)connect. A subscriber that
/// connects after a chunk was published will not see it. That is deliberate:
/// chunk content may be non-deterministic precisely because it is never stored.
///
/// **Authorization**: this route only checks that the execution exists (→ 404
/// otherwise). `exec_id` is effectively a bearer capability for this run's live
/// chunk *content*; embedders exposing sensitive workflow output MUST add their
/// own per-execution authorization on top. `exec_id` is a random `UUIDv4` (not
/// enumerable), which mitigates blind probing but is not an access-control
/// substitute. Each subscriber also holds one dedicated (non-pooled) Postgres
/// `LISTEN` connection for the stream's lifetime. So embedders should
/// rate-limit and/or cap concurrent streams per user to avoid DB connection
/// exhaustion.
///
/// Responses:
///
/// - `404` if the execution does not exist.
/// - `503` if the LISTEN/NOTIFY database URL is not configured or the
///   notification database is unreachable. Both are server-side conditions,
///   and retriable.
/// - A single `event: end` frame (then close) if the execution is already
///   terminal at connect.
#[allow(clippy::too_many_lines)]
pub(super) async fn stream_workflow_progress(
    Extension(api_state): Extension<HarvestApiState>,
    Path(exec_id_raw): Path<String>,
) -> axum::response::Response {
    use autumn_harvest::notify::{ProgressWaitOutcome, WorkflowProgressListener};
    use axum::response::sse::{Event, KeepAlive, Sse};
    use futures::SinkExt as _;

    // Parse execution ID (400 on malformed).
    let exec_id = match parse_execution_id(&exec_id_raw) {
        Ok(id) => id,
        Err(e) => return e.into_response(),
    };

    // Resolve the LISTEN/NOTIFY database URL for this execution's current
    // residence, not its id's origin shard (issue #1317). The existence
    // check below reads `execution.shard_id`. This LISTEN connection must
    // open against that same database, or a rebalanced execution's chunks
    // are silently missed. Resolved without a row in hand (the ordering
    // just below deliberately listens before that check runs). So this
    // walks the forwarding pointer itself rather than reading a column.
    //
    // No LISTEN/NOTIFY URL configured is a *server* misconfiguration, not a
    // client error: return 503 (retriable once configured), matching the handler
    // contract and docs/api-contract.json. A DB-unreachable failure on `connect`
    // below is likewise 503 (via `map_error`'s `HarvestError::Database` arm), so
    // both "not configured" and "unreachable" surface as 503, never a 400.
    // A resolution failure here means an infrastructure problem (e.g. a pool
    // checkout failure), not a missing execution. `resolve_execution_shard`
    // does not require the row to exist, only that its shard is reachable.
    // A missing execution is still caught by the existence check below.
    let Some(shard) = resolve_shard_best_effort(&api_state, exec_id).await else {
        return AutumnError::service_unavailable_msg(
            "progress streaming is not configured (no LISTEN/NOTIFY database URL)",
        )
        .into_response();
    };
    let Ok(notification_url) = api_state.sse_notification_url(shard) else {
        return AutumnError::service_unavailable_msg(
            "progress streaming is not configured (no LISTEN/NOTIFY database URL)",
        )
        .into_response();
    };

    // Establish LISTEN before verifying the execution so a chunk published in
    // the window between the existence check and LISTEN setup is not missed.
    // A connect failure is `HarvestError::Database` → 503 via `map_error`
    // (LISTEN/NOTIFY database unreachable), consistent with the not-configured
    // case above.
    let listener =
        match WorkflowProgressListener::connect(&notification_url, exec_id.as_uuid()).await {
            Ok(l) => l,
            Err(e) => return map_error(e).into_response(),
        };

    // Verify the execution exists (404 otherwise) and capture its terminal state.
    let mut conn = match db_conn_for_execution(&api_state, exec_id).await {
        Ok(c) => c,
        Err(e) => return e.into_response(),
    };
    let execution = match load_execution(&mut conn, exec_id).await {
        Ok(e) => e,
        Err(e) => return map_error(e).into_response(),
    };
    let already_terminal = is_terminal_state(&execution.state);
    let terminal_reason = execution.state.to_lowercase().replace('_', "-");
    // Release the pooled DB connection — SSE streams must not hold connections.
    drop(conn);

    // Terminal-close poll cadence, bounded by a modest default and shortenable
    // via the shared SSE keepalive config.
    let keepalive = api_state
        .sse_keepalive_interval()
        .min(PROGRESS_STREAM_KEEPALIVE);

    // Bounded channel. `try_send` pushes chunks without blocking, so a slow
    // client can only cause chunk drops. It never causes unbounded buffering or
    // back-pressure into the Postgres NOTIFY queue. A dropped receiver ends the
    // producer cleanly.
    let (mut tx, rx) = futures::channel::mpsc::channel::<Result<Event, std::convert::Infallible>>(
        PROGRESS_STREAM_CHANNEL_CAPACITY,
    );

    if already_terminal {
        // No chunks will come — emit a single end frame and close immediately.
        let end_data = serde_json::json!({ "reason": terminal_reason }).to_string();
        let _ = tx.try_send(Ok(Event::default().event("end").data(end_data)));
    } else {
        let api_clone = api_state.clone();
        // The producer runs under the request's shard fence (issue #1803).
        // A fenced miss ends the stream with an `error` frame, so the
        // client reconnects and the reconnect is authorized against the
        // live shard. See `FencedCheckout`.
        let fence = ::autumn_harvest::shard_fence::current();
        tokio::spawn(::autumn_harvest::shard_fence::scoped(fence, async move {
            // Emit a progress chunk without blocking. Return `false` when the
            // client disconnects, so the caller ends the stream. A full channel
            // drops the chunk and returns `true`. The monotonic seq lets the
            // client detect the gap. A blocking `send().await` would let a slow
            // client back-pressure the shared Postgres NOTIFY queue. It would
            // also stall the terminal-close poll below. So it must not block.
            let emit_chunk = |tx: &mut futures::channel::mpsc::Sender<
                Result<Event, std::convert::Infallible>,
            >,
                              payload: autumn_harvest::notify::ProgressNotifyPayload|
             -> bool {
                match tx.try_send(Ok(progress_stream_event(&payload))) {
                    Ok(()) => true,
                    Err(e) if e.is_full() => true,
                    Err(_) => false,
                }
            };

            let mut listener = listener;
            let mut listener_shard = shard;
            let mut recheck = ShardRecheck::new(keepalive);
            loop {
                // Shard-residence rebind (issue #1317 review, P2 follow-up).
                // Unlike the events stream above, this loop had no rebind
                // and no fallback. `ChannelClosed` just ends the stream.
                // The terminal-state poll below only detects the workflow
                // finishing, not new chunks published elsewhere. A
                // migration mid-stream would silently and permanently
                // stop chunk delivery until the workflow finished on its
                // new shard. Re-resolving here catches that within one
                // keepalive instead.
                //
                // The loop re-resolves at most once per keepalive, not
                // before every wait. An activity sends a chunk per model
                // token (issue #2268), and each resolve costs a pool
                // checkout and a query. After a move, the old channel is
                // silent, so the wait times out and the next pass resolves.
                //
                // A fenced miss ends the stream (issue #1803). The run moved
                // to a shard the policy never saw.
                let current_shard = if recheck.due() {
                    match stream_live_shard(&api_clone, exec_id).await {
                        FencedCheckout::Ready(shard) => Some(shard),
                        FencedCheckout::Retry => None,
                        FencedCheckout::LeftFence => {
                            let _ = tx.send(Ok(shard_fence_error_event())).await;
                            break;
                        }
                    }
                } else {
                    None
                };
                if let Some(current_shard) = current_shard
                    && current_shard != listener_shard
                    && let Ok(url) = api_clone.sse_notification_url(current_shard)
                    && let Ok(l) = WorkflowProgressListener::connect(&url, exec_id.as_uuid()).await
                {
                    listener = l;
                    listener_shard = current_shard;
                }

                match listener.wait_for_progress_timeout(keepalive).await {
                    Ok(ProgressWaitOutcome::Chunk(payload)) => {
                        if !emit_chunk(&mut tx, payload) {
                            break; // client disconnected
                        }
                    }
                    Ok(ProgressWaitOutcome::TimedOut) => {
                        // Detect a client that disconnected while idle. `send` and
                        // `try_send` see a drop only on a write. The axum KeepAlive
                        // wrapper emits the `: ping` comment.
                        if tx.is_closed() {
                            break;
                        }
                        // Periodic terminal-state poll: there is no terminal
                        // chunk, so this bounds close latency to one keepalive.
                        // A run that left the fence ends the stream (issue #1803).
                        let reason = match progress_stream_end_reason(&api_clone, exec_id).await {
                            ProgressPoll::End(reason) => reason,
                            ProgressPoll::Wait => continue,
                            ProgressPoll::LeftFence => {
                                let _ = tx.send(Ok(shard_fence_error_event())).await;
                                break;
                            }
                        };
                        // Bounded final-chunk drain. The last chunk can be on the
                        // listener socket but not yet forwarded when this idle tick
                        // fires. Drain it without blocking, with a short grace, so
                        // the close does not drop the answer frame. A non-Chunk
                        // outcome (no chunk in flight, a timeout, or a dropped
                        // listener) exits the drain and closes.
                        while let Ok(ProgressWaitOutcome::Chunk(payload)) = listener
                            .wait_for_progress_timeout(PROGRESS_STREAM_FINAL_DRAIN_GRACE)
                            .await
                        {
                            if !emit_chunk(&mut tx, payload) {
                                return; // client disconnected mid-drain
                            }
                        }
                        let end_data = serde_json::json!({ "reason": reason }).to_string();
                        let _ = tx
                            .send(Ok(Event::default().event("end").data(end_data)))
                            .await;
                        break;
                    }
                    Ok(ProgressWaitOutcome::ChannelClosed) => {
                        // LISTEN connection dropped; end with an error frame
                        // rather than hanging (mirrors #597 watch robustness).
                        let err_data =
                            serde_json::json!({ "error": "listen_connection_closed" }).to_string();
                        let _ = tx
                            .send(Ok(Event::default().event("error").data(err_data)))
                            .await;
                        break;
                    }
                    Err(_) => break,
                }
            }
        }));
    }

    Sse::new(rx)
        .keep_alive(KeepAlive::new().interval(keepalive).text("ping"))
        .into_response()
}

#[cfg(test)]
mod progress_stream_event_tests {
    use autumn_web::reexports::axum;
    use axum::response::IntoResponse as _;

    use super::{ShardRecheck, progress_stream_event};
    use autumn_harvest::notify::ProgressNotifyPayload;

    #[tokio::test(start_paused = true)]
    async fn the_progress_stream_resolves_its_shard_at_most_once_per_interval() {
        let every = std::time::Duration::from_secs(15);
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
        let frames = [
            ProgressNotifyPayload {
                seq: 42,
                chunk: serde_json::json!({"step": 0}),
                activity: false,
            },
            ProgressNotifyPayload {
                seq: 0,
                chunk: serde_json::json!({"data": "tok"}),
                activity: true,
            },
        ];
        let events: Vec<Result<axum::response::sse::Event, std::convert::Infallible>> = frames
            .iter()
            .map(|f| Ok(progress_stream_event(f)))
            .collect();
        let body = axum::response::sse::Sse::new(futures::stream::iter(events)).into_response();
        let bytes = axum::body::to_bytes(body.into_body(), usize::MAX)
            .await
            .expect("body");
        let text = String::from_utf8(bytes.to_vec()).expect("utf-8");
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
}
