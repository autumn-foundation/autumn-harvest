//! The durable workflow progress stream.

use super::db_access::{
    FencedCheckout, db_conn_for_execution, load_execution, resolve_shard_best_effort,
    stream_conn_for_execution, stream_live_shard,
};
use super::errors::map_error;
use super::parsing::parse_execution_id;
use super::progress_stream::progress_stream_end_reason;
use super::state::HarvestApiState;
use super::workflow_detail::is_terminal_state;
use crate::stream_core::{
    DurableRead, DurableSource, DurableStart, DurableWake, LeftFence,
    PROGRESS_STREAM_CHANNEL_CAPACITY, PROGRESS_STREAM_KEEPALIVE, ProgressPoll,
    durable_stream_cursor, end_reason_of_state, run_durable_stream,
};
use autumn_harvest::notify::{DurableStreamListener, DurableStreamWait};
use autumn_harvest::types::{ExecutionId, ShardId};
use autumn_web::error::AutumnError;
use autumn_web::reexports::axum;
use axum::Extension;
use axum::extract::{Path, Query};
use axum::response::IntoResponse;
use serde::Deserialize;

/// Query of `GET /workflows/{id}/stream/durable`.
#[derive(Debug, Default, Deserialize)]
pub struct DurableStreamQuery {
    /// Exclusive resume offset. It wins over the `Last-Event-ID` header.
    #[serde(default)]
    after: Option<u64>,
}

/// The Postgres source of a durable stream: the `harvest_stream_chunks` table,
/// and a `LISTEN` connection on the durable channel of a live run.
struct PgDurableSource {
    api_state: HarvestApiState,
    exec_id: ExecutionId,
    /// The listener and its shard. A run that is terminal at connect has
    /// none, and the producer never waits on it.
    listener: Option<(DurableStreamListener, ShardId)>,
}

impl DurableSource for PgDurableSource {
    async fn read_after(&mut self, cursor: Option<i64>, limit: i64) -> DurableRead {
        match stream_conn_for_execution(&self.api_state, self.exec_id).await {
            FencedCheckout::Ready(mut conn) => {
                autumn_harvest::store::load_stream_chunks(&mut conn, self.exec_id, cursor, limit)
                    .await
                    .map_or(DurableRead::Incomplete, |rows| {
                        DurableRead::Rows(
                            rows.into_iter()
                                .map(|row| (row.stream_offset, row.chunk))
                                .collect(),
                        )
                    })
            }
            FencedCheckout::Retry => DurableRead::Incomplete,
            FencedCheckout::LeftFence => DurableRead::LeftFence,
        }
    }

    /// Rebind the listener after a shard move, as `/stream` does.
    async fn follow(&mut self) -> Result<(), LeftFence> {
        let Some((listener, listener_shard)) = self.listener.as_mut() else {
            return Ok(());
        };
        match stream_live_shard(&self.api_state, self.exec_id).await {
            FencedCheckout::Ready(current) if current != *listener_shard => {
                if let Ok(url) = self.api_state.sse_notification_url(current)
                    && let Ok(l) =
                        DurableStreamListener::connect(&url, self.exec_id.as_uuid()).await
                {
                    *listener = l;
                    *listener_shard = current;
                }
                Ok(())
            }
            FencedCheckout::LeftFence => Err(LeftFence),
            FencedCheckout::Ready(_) | FencedCheckout::Retry => Ok(()),
        }
    }

    async fn wait(&mut self, timeout: std::time::Duration) -> DurableWake {
        let Some((listener, _)) = self.listener.as_mut() else {
            return DurableWake::Closed;
        };
        match listener.wait_timeout(timeout).await {
            DurableStreamWait::Woken => DurableWake::Woken,
            DurableStreamWait::TimedOut => DurableWake::TimedOut,
            DurableStreamWait::ChannelClosed => DurableWake::Closed,
        }
    }

    async fn live_state(&mut self) -> ProgressPoll {
        progress_stream_end_reason(&self.api_state, self.exec_id).await
    }
}

/// `GET /workflows/{id}/stream/durable`
///
/// Durable, resumable output stream. It streams the chunks that
/// [`WorkflowContext::publish_durable_progress`](autumn_harvest::context::WorkflowContext::publish_durable_progress)
/// stored in `harvest_stream_chunks`, in offset order.
///
/// - **Resume**: `?after=<offset>` or `Last-Event-ID` sets an exclusive
///   cursor. The query parameter wins. With neither, the stream starts at the
///   first chunk.
/// - **No gap, no duplicate**: for a live run, `LISTEN` opens before the
///   first read. Each wake and each keepalive tick reads the rows above the
///   cursor.
/// - **No drop**: the producer waits for a slow client and loses nothing. A
///   client that reads nothing for 60 s loses the stream and resumes.
/// - **End**: a run that is terminal at connect streams its stored chunks,
///   then `event: end`, with no `LISTEN`. A live run sends `event: end` after
///   the drain that follows its terminal state.
///
/// The frames are the `/stream` frames, and the SSE `id:` is the offset.
/// Auth and the 400 and 404 responses are the same as for `/stream`. The 503
/// for a missing or unreachable LISTEN database applies to a live run only.
/// A live stream holds one `LISTEN` connection. A pooled connection is held
/// for one page read only.
pub(super) async fn stream_workflow_progress_durable(
    Extension(api_state): Extension<HarvestApiState>,
    Path(exec_id_raw): Path<String>,
    Query(query): Query<DurableStreamQuery>,
    headers: axum::http::HeaderMap,
) -> axum::response::Response {
    use axum::response::sse::{Event, KeepAlive, Sse};

    let exec_id = match parse_execution_id(&exec_id_raw) {
        Ok(id) => id,
        Err(e) => return e.into_response(),
    };
    let cursor = match durable_stream_cursor(query.after, &headers) {
        Ok(cursor) => cursor,
        Err(e) => return e.into_response(),
    };
    let state = {
        let mut conn = match db_conn_for_execution(&api_state, exec_id).await {
            Ok(c) => c,
            Err(e) => return e.into_response(),
        };
        match load_execution(&mut conn, exec_id).await {
            Ok(execution) => execution.state,
            Err(e) => return map_error(e).into_response(),
        }
    };
    // A terminal run reads stored rows only, so it needs no LISTEN URL. A
    // deployment without live streaming can still read finished runs.
    let (start, listener) = if is_terminal_state(&state) {
        (DurableStart::Terminal(end_reason_of_state(&state)), None)
    } else {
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
        // LISTEN before the first read, so no commit falls between the two.
        match DurableStreamListener::connect(&notification_url, exec_id.as_uuid()).await {
            Ok(listener) => (DurableStart::Live, Some((listener, shard))),
            Err(e) => return map_error(e).into_response(),
        }
    };

    let keepalive = api_state
        .sse_keepalive_interval()
        .min(PROGRESS_STREAM_KEEPALIVE);
    let (tx, rx) = futures::channel::mpsc::channel::<Result<Event, std::convert::Infallible>>(
        PROGRESS_STREAM_CHANNEL_CAPACITY,
    );
    let fence = ::autumn_harvest::shard_fence::current();
    let source = PgDurableSource {
        api_state: api_state.clone(),
        exec_id,
        listener,
    };
    tokio::spawn(::autumn_harvest::shard_fence::scoped(
        fence,
        run_durable_stream(source, cursor, start, keepalive, tx),
    ));

    Sse::new(rx)
        .keep_alive(KeepAlive::new().interval(keepalive).text("ping"))
        .into_response()
}
