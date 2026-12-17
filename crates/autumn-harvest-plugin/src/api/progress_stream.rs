//! The workflow progress stream.

use super::db_access::{
    FencedCheckout, db_conn_for_execution, load_execution, resolve_shard_best_effort,
    stream_conn_for_execution, stream_live_shard,
};
use super::errors::map_error;
use super::parsing::parse_execution_id;
use super::state::HarvestApiState;
use super::workflow_detail::is_terminal_state;
use crate::stream_core::{
    LeftFence, PROGRESS_STREAM_CHANNEL_CAPACITY, PROGRESS_STREAM_KEEPALIVE, ProgressPoll,
    ProgressSource, ProgressWake, ShardRecheck, end_frame, end_reason_of_state,
    run_progress_stream,
};
use autumn_harvest::notify::{ProgressWaitOutcome, WorkflowProgressListener};
use autumn_harvest::schema::harvest_workflow_executions;
use autumn_harvest::types::{ExecutionId, ShardId};
use autumn_web::error::AutumnError;
use autumn_web::reexports::axum;
use axum::Extension;
use axum::extract::Path;
use axum::response::IntoResponse;
use diesel::{OptionalExtension, QueryDsl};
use diesel_async::RunQueryDsl;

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
        Some(s) if is_terminal_state(&s) => ProgressPoll::End(end_reason_of_state(&s)),
        Some(_) => ProgressPoll::Wait,
    }
}

/// The Postgres source of a progress stream: a `LISTEN` connection on the
/// progress channel of the run, on the shard that holds the run.
struct PgProgressSource {
    api_state: HarvestApiState,
    exec_id: ExecutionId,
    listener: WorkflowProgressListener,
    listener_shard: ShardId,
    recheck: ShardRecheck,
}

impl ProgressSource for PgProgressSource {
    /// Shard-residence rebind. `ChannelClosed` alone just ends the stream, and the terminal-state
    /// poll only detects the workflow finishing, not new chunks published elsewhere. Without a
    /// rebind, a migration mid-stream would silently and permanently stop chunk delivery until the
    /// workflow finished on its new shard. Re-resolving here catches that within one keepalive.
    ///
    /// The source re-resolves at most once per keepalive, not before every wait. An activity sends
    /// a chunk per model token, and each resolve costs a pool checkout and a query. After a move,
    /// the old channel is silent, so the wait times out and the next pass resolves.
    ///
    /// A fenced miss ends the stream. The run moved to a shard the policy never saw.
    async fn follow(&mut self) -> Result<(), LeftFence> {
        let current_shard = if self.recheck.due() {
            match stream_live_shard(&self.api_state, self.exec_id).await {
                FencedCheckout::Ready(shard) => Some(shard),
                FencedCheckout::Retry => None,
                FencedCheckout::LeftFence => return Err(LeftFence),
            }
        } else {
            None
        };
        if let Some(current_shard) = current_shard
            && current_shard != self.listener_shard
            && let Ok(url) = self.api_state.sse_notification_url(current_shard)
            && let Ok(l) = WorkflowProgressListener::connect(&url, self.exec_id.as_uuid()).await
        {
            self.listener = l;
            self.listener_shard = current_shard;
        }
        Ok(())
    }

    async fn wait(&mut self, timeout: std::time::Duration) -> ProgressWake {
        match self.listener.wait_for_progress_timeout(timeout).await {
            Ok(ProgressWaitOutcome::Chunk(payload)) => ProgressWake::Chunk(payload),
            Ok(ProgressWaitOutcome::TimedOut) => ProgressWake::TimedOut,
            // The LISTEN connection dropped (mirrors watch robustness).
            Ok(ProgressWaitOutcome::ChannelClosed) => ProgressWake::Closed,
            Err(_) => ProgressWake::Failed,
        }
    }

    async fn live_state(&mut self) -> ProgressPoll {
        progress_stream_end_reason(&self.api_state, self.exec_id).await
    }
}

/// `GET /workflows/{id}/stream`
///
/// Ephemeral, best-effort **live-output side channel**. Streams the ordered progress chunks a
/// running workflow publishes via
/// [`WorkflowContext::publish_progress`](autumn_harvest::context::WorkflowContext::publish_progress)
/// over Postgres LISTEN/NOTIFY, with sub-second delivery and no DB connection held between chunks.
///
/// **Auth**: this route inherits the management API's configured auth middleware
/// (`HarvestPlugin::api_with_auth`). It is deliberately **NOT** admin-gated (an app's end-users
/// stream their own workflows). With no middleware configured, the route is open. Embedders
/// exposing streams to untrusted end-users should configure `api_with_auth` or front it with their
/// own auth.
///
/// SSE wire format:
/// ```text
/// id: <seq>            (monotonic, epoch-prefixed; a gap ⇒ missed chunk)
/// event: progress
/// data: <chunk JSON>   (compact, single-line)
///
/// ```
/// An activity of the run can send live chunks too. Each one is
/// an `event: activity` frame with no `id:`. Its data holds the attempt, the
/// index in the attempt and the chunk. See `docs/streaming-progress.md`.
///
/// A final `event: end` frame is emitted when the execution reaches a terminal state, and the
/// stream then closes. `event: error` is sent if the LISTEN connection drops. It is also sent if
/// the run leaves the request's shard fence after a rebalance cutover. That frame carries
/// `{"error":"outside_shard_fence","retry":true}`. The client then reconnects, and the reconnect is
/// authorized against the live shard. Keepalive `: ping` comments (axum `KeepAlive`) keep proxies
/// from idling the connection.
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
pub(super) async fn stream_workflow_progress(
    Extension(api_state): Extension<HarvestApiState>,
    Path(exec_id_raw): Path<String>,
) -> axum::response::Response {
    use axum::response::sse::{Event, KeepAlive, Sse};

    // Parse execution ID (400 on malformed).
    let exec_id = match parse_execution_id(&exec_id_raw) {
        Ok(id) => id,
        Err(e) => return e.into_response(),
    };

    // Resolve the LISTEN/NOTIFY database URL for this execution's current residence, not its id's
    // origin shard. The existence check below reads `execution.shard_id`. This LISTEN connection
    // must open against that same database, or a rebalanced execution's chunks are silently missed.
    // Resolved without a row in hand (the ordering just below deliberately listens before that
    // check runs). So this walks the forwarding pointer itself rather than reading a column.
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
    let terminal_reason = end_reason_of_state(&execution.state);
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
        let _ = tx.try_send(Ok(end_frame(&terminal_reason)));
    } else {
        let source = PgProgressSource {
            api_state: api_state.clone(),
            exec_id,
            listener,
            listener_shard: shard,
            recheck: ShardRecheck::new(keepalive),
        };
        // The producer runs under the request's shard fence. A fenced miss ends the stream with an
        // `error` frame, so the client reconnects and the reconnect is authorized against the live
        // shard. See `FencedCheckout`.
        let fence = ::autumn_harvest::shard_fence::current();
        tokio::spawn(::autumn_harvest::shard_fence::scoped(
            fence,
            run_progress_stream(source, keepalive, tx),
        ));
    }

    Sse::new(rx)
        .keep_alive(KeepAlive::new().interval(keepalive).text("ping"))
        .into_response()
}
