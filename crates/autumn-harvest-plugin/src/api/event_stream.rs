//! The execution event stream.

use super::audit_list::audit_context;
use super::auth::has_harvest_admin_access;
use super::db_access::{
    FencedCheckout, db_conn_for_execution, db_conn_for_execution_with_shard, load_execution,
    stream_conn_and_shard_for_execution, stream_live_shard,
};
use super::decode::{read_path_decoder, sse_frame_data};
use super::errors::map_error;
use super::parsing::parse_execution_id;
use super::state::HarvestApiState;
use super::workflow_detail::is_terminal_state;
use crate::stream_core::{
    EventRead, EventSource, EventStreamStart, EventWake, LeftFence, StreamedEvent,
    end_reason_of_state, run_event_stream,
};
use autumn_harvest::audit::{self, OP_PAYLOAD_DECODE_READ};
use autumn_harvest::error::HarvestResult;
use autumn_harvest::models::HarvestEvent;
use autumn_harvest::notify::{WorkflowEventListener, WorkflowEventWaitOutcome};
use autumn_harvest::payload_codec::PayloadCodecs;
use autumn_harvest::store;
use autumn_harvest::types::{ExecutionId, ShardId};
use autumn_web::error::AutumnError;
use autumn_web::reexports::axum;
use autumn_web::session::Session;
use axum::Extension;
use axum::extract::Path;
use axum::response::IntoResponse;
use diesel_async::AsyncPgConnection;

// ── SSE execution event stream ──────────────────────────────────

/// The frame data of a stored event. Each frame holds the inner payload of the adjacently-tagged
/// envelope `{"type":"...","data":{...}}`; the `event:` field already carries the type. The
/// payload is tolerantly decoded when read-path payload decoding is active.
fn streamed_event(row: &HarvestEvent, decoder: Option<&PayloadCodecs>) -> StreamedEvent {
    StreamedEvent {
        event_id: row.event_id,
        event_type: row.event_type.clone(),
        data: sse_frame_data(&row.event_data, decoder),
    }
}

/// The read cursor of a Postgres event stream.
///
/// `row_id` is a `harvest_events.id`. Each shard has its own `id` sequence, so
/// the cursor keeps the shard that `row_id` belongs to. A migration copies
/// `event_id` byte-for-byte but never `id`.
struct RowCursor {
    /// The shard that `row_id` belongs to.
    shard: ShardId,
    /// The `harvest_events.id` of the last row read. `-1` reads from the start.
    row_id: i64,
    /// The stable per-execution twin of `row_id`. A move to another shard
    /// translates the cursor with it. See `store::row_id_for_event_id`.
    event_id: Option<i32>,
}

impl RowCursor {
    /// Move the cursor onto `shard`, the shard of `conn`, before a read there.
    ///
    /// A cursor of another shard is translated through its `event_id`.
    /// Compared directly with `id > row_id`, it would skip every later event
    /// when the target ids are lower. It would replay copied history when the
    /// target ids are higher. A failed lookup returns an error and keeps the
    /// old shard, so the next read translates again.
    async fn follow_to(
        &mut self,
        conn: &mut AsyncPgConnection,
        exec_id: ExecutionId,
        shard: ShardId,
    ) -> HarvestResult<()> {
        if shard == self.shard {
            return Ok(());
        }
        self.translate(conn, exec_id).await?;
        self.shard = shard;
        Ok(())
    }

    /// Whether `rows`, read after this cursor, show that `row_id` names an
    /// earlier copy of the run on the same shard.
    ///
    /// A move back to a shard deletes the old copy of the run there. It then
    /// writes the history again with new, higher row ids. So the shard alone
    /// does not tell a stale cursor. Rows that follow a valid cursor always
    /// carry a higher `event_id`. A first row at or before `event_id` shows
    /// that the cursor names the earlier copy.
    const fn names_an_earlier_copy(&self, rows: &[HarvestEvent]) -> bool {
        matches!(
            (self.event_id, rows.first()),
            (Some(event_id), Some(first)) if first.event_id <= event_id
        )
    }

    /// Set `row_id` to the row of `event_id` on the shard of `conn`.
    ///
    /// The cursor falls back to `-1` when no `event_id` is known yet, or when
    /// the shard holds no row for it. It then forgets `event_id` too, so the
    /// pair stays consistent. Each read then loads at most the buffer depth,
    /// from the first event on. The stream loop drops each event that it
    /// already sent, so the client gets no event twice.
    async fn translate(
        &mut self,
        conn: &mut AsyncPgConnection,
        exec_id: ExecutionId,
    ) -> HarvestResult<()> {
        let row_id = match self.event_id {
            Some(event_id) => store::row_id_for_event_id(conn, exec_id, event_id).await?,
            None => None,
        };
        if let Some(row_id) = row_id {
            self.row_id = row_id;
        } else {
            self.row_id = -1;
            self.event_id = None;
        }
        Ok(())
    }

    /// Move the cursor to `row`, the last row of a read.
    const fn advance(&mut self, row: &HarvestEvent) {
        self.row_id = row.id;
        self.event_id = Some(row.event_id);
    }
}

/// The Postgres source of an execution event stream: a `LISTEN` connection on
/// `harvest_events`, on the shard that holds the run.
struct PgEventSource {
    api_state: HarvestApiState,
    exec_id: ExecutionId,
    decoder: Option<PayloadCodecs>,
    listener: WorkflowEventListener,
    /// The shard of the listener. The close audit names it.
    listener_shard: ShardId,
    /// The read cursor. Each read moves it onto the shard that it reads.
    cursor: RowCursor,
    /// The most rows that one read loads, so a burst stays bounded in memory.
    buf_limit: Option<i64>,
}

impl EventSource for PgEventSource {
    /// Shard-residence rebind. The listener stays bound to whichever shard it resolved at connect
    /// time. If the execution migrates mid-stream, that connection stays healthy -- no
    /// `ChannelClosed` -- so nothing wakes it again on its own. The periodic `TimedOut` read still
    /// finds new rows, because its own DB read follows the forwarding pointer fresh every time.
    /// Only the listener itself stays pinned to the stale shard. Without this rebind the stream
    /// would silently degrade from event-driven to poll-only delivery for the rest of its life once
    /// a migration happens.
    ///
    /// The rebind moves the listener only. The loop calls it at most once per keepalive, so a read
    /// can reach a new shard first. Thus each read translates the cursor itself. See
    /// [`RowCursor::follow_to`].
    ///
    /// A fenced miss ends the stream. The run moved to a shard the policy never saw.
    async fn follow(&mut self) -> Result<(), LeftFence> {
        let current_shard = match stream_live_shard(&self.api_state, self.exec_id).await {
            FencedCheckout::Ready(shard) => shard,
            FencedCheckout::Retry => return Ok(()),
            FencedCheckout::LeftFence => return Err(LeftFence),
        };
        if current_shard != self.listener_shard
            && let Ok(url) = self.api_state.sse_notification_url(current_shard)
            && let Ok(l) = WorkflowEventListener::connect(&url).await
        {
            self.listener = l;
            self.listener_shard = current_shard;
        }
        Ok(())
    }

    async fn wait(&mut self, timeout: std::time::Duration) -> EventWake {
        match self.listener.wait_for_notification_timeout(timeout).await {
            // The harvest_events channel notifies for ALL executions on this shard.
            Ok(WorkflowEventWaitOutcome::Notification(payload)) => {
                if payload.workflow_exec_id == self.exec_id.as_uuid() {
                    EventWake::Notified
                } else {
                    EventWake::Foreign
                }
            }
            Ok(WorkflowEventWaitOutcome::TimedOut) => EventWake::TimedOut,
            Ok(WorkflowEventWaitOutcome::ChannelClosed) => {
                // LISTEN connection dropped; reconnect, then the loop reads any events that were
                // committed while the connection was down. Reconnect to `listener_shard`, not the
                // original notification URL. The shard rebind may have already moved the listener
                // this very tick. Reconnecting to the stale URL would silently undo that.
                let Ok(url) = self.api_state.sse_notification_url(self.listener_shard) else {
                    return EventWake::Failed;
                };
                let Ok(l) = WorkflowEventListener::connect(&url).await else {
                    return EventWake::Failed;
                };
                self.listener = l;
                EventWake::Reopened
            }
            Err(_) => EventWake::Failed,
        }
    }

    /// Load new events from the pool, capped to the buffer depth. A DB failure skips this batch.
    /// The periodic tick catches missed events if no further wake arrives. A run that left the
    /// fence ends the stream.
    ///
    /// One checkout gives the live shard and its connection. The cursor moves onto that shard
    /// before the query, so a read after a migration never compares ids of two shards. A read
    /// that finds an earlier copy of the run on the same shard translates the cursor and reads
    /// again.
    async fn read_after(&mut self) -> EventRead {
        let (mut conn, shard) =
            match stream_conn_and_shard_for_execution(&self.api_state, self.exec_id).await {
                FencedCheckout::Ready(checkout) => checkout,
                FencedCheckout::LeftFence => return EventRead::LeftFence,
                FencedCheckout::Retry => return EventRead::Skip,
            };
        if self
            .cursor
            .follow_to(&mut conn, self.exec_id, shard)
            .await
            .is_err()
        {
            return EventRead::Skip;
        }
        let Ok(mut rows) = store::load_events_after_row_id(
            &mut conn,
            self.exec_id,
            self.cursor.row_id,
            self.buf_limit,
        )
        .await
        else {
            return EventRead::Skip;
        };
        // A move back to this shard wrote the history again. Translate the
        // cursor and read again once. A failure keeps the cursor, so the next
        // read finds the earlier copy again.
        if self.cursor.names_an_earlier_copy(&rows) {
            if self
                .cursor
                .translate(&mut conn, self.exec_id)
                .await
                .is_err()
            {
                return EventRead::Skip;
            }
            let Ok(again) = store::load_events_after_row_id(
                &mut conn,
                self.exec_id,
                self.cursor.row_id,
                self.buf_limit,
            )
            .await
            else {
                return EventRead::Skip;
            };
            rows = again;
        }
        if let Some(last) = rows.last() {
            self.cursor.advance(last);
        }
        EventRead::Rows(
            rows.iter()
                .map(|row| streamed_event(row, self.decoder.as_ref()))
                .collect(),
        )
    }

    /// The authoritative `execution.state`, read fresh.
    async fn row_state(&mut self) -> Option<String> {
        match db_conn_for_execution(&self.api_state, self.exec_id).await {
            Ok(mut conn) => load_execution(&mut conn, self.exec_id)
                .await
                .ok()
                .map(|execution| execution.state),
            Err(_) => None,
        }
    }
}

/// `GET /executions/{exec_id}/events/stream`
///
/// Returns a `text/event-stream` response that tails every `WorkflowEvent` appended to
/// `harvest_events` for the given execution. Uses Postgres LISTEN/NOTIFY for sub-second delivery
/// without holding a DB connection between notifications.
///
/// SSE wire format:
/// ```text
/// id: <harvest_events.event_id, per-execution monotonic>
/// event: <WorkflowEvent::type_name()>
/// data: <JSON event value>
///
/// ```
///
/// Resume: send `Last-Event-ID: <event_id>` to replay events after it before switching to live-tail
/// mode. The cursor is `event_id`, not the shard-local `harvest_events.id`. A shard-rebalance
/// migration copies `event_id` byte-for-byte but never `id`. A cursor keyed on `id` means nothing
/// once the execution has moved shards.
///
/// Keepalive: `: ping\n\n` comments every `sse_keepalive_interval` (default 15 s).
///
/// Stream termination: `event: stream-end` followed by HTTP close when the
/// execution reaches a terminal state.
///
/// Backpressure: if the client reconnects with a `Last-Event-ID` that implies
/// more than `sse_buffer_depth` events to replay, returns `409 Conflict`.
#[allow(clippy::too_many_lines)]
pub(super) async fn stream_execution_events(
    Extension(api_state): Extension<HarvestApiState>,
    Path(exec_id_raw): Path<String>,
    headers: axum::http::HeaderMap,
    session: Option<axum::extract::Extension<Session>>,
) -> axum::response::Response {
    use autumn_harvest::audit::{OP_EXECUTION_STREAM_OPEN, STATUS_SUCCEEDED, TARGET_WORKFLOW};
    use autumn_harvest::models::NewAuditRecord;
    use axum::response::sse::{Event, KeepAlive, Sse};

    let exec_id = match parse_execution_id(&exec_id_raw) {
        Ok(id) => id,
        Err(e) => return e.into_response(),
    };

    // Auth check — rejects unauthenticated requests with 401
    let session = session.map(|s| s.0);
    if !has_harvest_admin_access(&api_state, session.clone()).await {
        return AutumnError::unauthorized_msg("authentication required").into_response();
    }

    // Read-path payload decoding. Resolved once at stream setup; both the backfill and live loops
    // build frames through sse_frame_data.
    let decoder = read_path_decoder(&api_state, session).await;

    // Extract Last-Event-ID for resume. The wire cursor is `event_id`. This is the per-execution
    // monotonic value. A shard migration carries it byte-for-byte. The cursor is NOT
    // `harvest_events.id`, a shard-local BIGSERIAL. A migration deliberately does not copy that
    // column. An absent header means "start from the beginning". A present but non-parseable value
    // is a client error → 400.
    // A negative cursor names no event. It is a client error too.
    let last_event_id = match crate::stream_core::event_stream_cursor(&headers) {
        Ok(cursor) => cursor,
        Err(error) => return error.into_response(),
    };

    // Get a pooled connection and verify the execution exists BEFORE resolving the LISTEN/NOTIFY
    // URL. `execution.shard_id` is this row's actual residence, not its id's origin shard. Reusing
    // `exec_id.shard()` here would open the LISTEN connection against a rebalanced execution's
    // origin instead of the live shard `conn` below resolves to. Every subsequent notification
    // would be missed.
    // The backfill cursor below is a row id of `conn_shard`, the shard of this connection.
    let (mut conn, conn_shard) = match db_conn_for_execution_with_shard(&api_state, exec_id).await {
        Ok(checkout) => checkout,
        Err(e) => return e.into_response(),
    };
    let execution = match load_execution(&mut conn, exec_id).await {
        Ok(e) => e,
        Err(e) => return map_error(e).into_response(),
    };
    let shard = ShardId::new(execution.shard_id);

    // Translate the wire cursor to a `harvest_events.id` on `conn`'s shard. A cursor from BEFORE a
    // migration names an `event_id`. That event may now live on a different shard than it did when
    // the client last saw it. Only this connection's own `id` sequence is meaningful to the
    // backfill query below. Falls open to -1 (from the start, bounded by the buffer-depth cap
    // below) when no cursor was sent. It also falls open on `Ok(None)`, when the cursor names no
    // event on this shard.
    //
    // A real `Err` is a different case: the connection is still usable but
    // the lookup itself failed. The response has not started yet at this
    // point, so return the database error instead of masking it as "no
    // cursor". Silently falling open here would resend the client its full
    // history, not merely miss a resume optimization.
    let last_row_id: i64 = match last_event_id {
        Some(event_id) => match store::row_id_for_event_id(&mut conn, exec_id, event_id).await {
            Ok(row_id) => row_id.unwrap_or(-1),
            Err(e) => return map_error(e).into_response(),
        },
        None => -1,
    };

    // A not-configured URL here is `HarvestError::Config` → 400 via `map_error`. A server misconfig
    // should be 503, as the sibling progress stream below returns for the same case.
    let notification_url = match api_state.sse_notification_url(shard) {
        Ok(url) => url,
        Err(e) => return map_error(e).into_response(),
    };

    // Establish LISTEN connection before the backfill query to avoid the
    // race where new events are committed between the query and LISTEN setup
    let listener = match WorkflowEventListener::connect(&notification_url).await {
        Ok(l) => l,
        Err(e) => return map_error(e).into_response(),
    };

    // Load backfill events, capped at buffer_depth + 1. The extra row tells "exactly buffer_depth
    // events" from "client is too far behind" without loading an unbounded history into memory.
    let buffer_depth = api_state.sse_buffer_depth();
    let backfill = match store::load_events_after_row_id(
        &mut conn,
        exec_id,
        last_row_id,
        i64::try_from(buffer_depth + 1).ok(),
    )
    .await
    {
        Ok(rows) => rows,
        Err(e) => return map_error(e).into_response(),
    };

    // Slow-consumer check: if reconnecting client is too far behind, return 409
    if backfill.len() > buffer_depth {
        let drop_id = backfill.last().map_or(last_event_id, |r| Some(r.event_id));
        return crate::stream_core::slow_consumer_response(drop_id);
    }

    let terminal_at_open =
        is_terminal_state(&execution.state).then(|| end_reason_of_state(&execution.state));

    // Audit stream open. Only stream open and close are audited, not each event. Capture the audit
    // context now so the producer task can write stream-close on exit.
    let (audit_actor, audit_source, audit_request_id) = audit_context(&headers, &api_state);
    {
        let target = exec_id.to_string();
        let ar = NewAuditRecord {
            actor: &audit_actor,
            operation: OP_EXECUTION_STREAM_OPEN,
            target_type: TARGET_WORKFLOW,
            target_id: Some(target.as_str()),
            route_or_command: "GET /executions/{exec_id}/events/stream",
            request_id: audit_request_id.as_deref(),
            idempotency_key: None,
            status: STATUS_SUCCEEDED,
            error_summary: None,
            shard_id: Some(shard.as_i32()),
            source: &audit_source,
        };
        let _ = audit::insert_audit(&mut conn, &ar).await;
        // Decode audit: frame counts are unknowable up front on a stream. So one
        // payload.decode_read row is written at stream open whenever decode mode is active. That is
        // a deliberate, documented superset of the ≥1-envelope predicate the request/response
        // surfaces use. Every stream (re)open writes its own row, including automatic EventSource
        // reconnects. Each reconnect is a fresh HTTP request through this handler, so
        // reconnect-happy clients multiply rows.
        if decoder.is_some() {
            let decode_ar = NewAuditRecord {
                actor: &audit_actor,
                operation: OP_PAYLOAD_DECODE_READ,
                target_type: TARGET_WORKFLOW,
                target_id: Some(target.as_str()),
                route_or_command: "GET /executions/{exec_id}/events/stream",
                request_id: audit_request_id.as_deref(),
                idempotency_key: None,
                status: STATUS_SUCCEEDED,
                error_summary: None,
                shard_id: Some(shard.as_i32()),
                source: &audit_source,
            };
            let _ = audit::insert_audit(&mut conn, &decode_ar).await;
        }
    }

    // Release the pooled DB connection — SSE streams must not hold connections while idle
    drop(conn);

    // Bounded channel: capacity = buffer_depth.  When the receiver (axum SSE) drops,
    // further sends fail and the producer task shuts down cleanly.
    let (mut tx, rx) =
        futures::channel::mpsc::channel::<Result<Event, std::convert::Infallible>>(buffer_depth);

    let keepalive_interval = api_state.sse_keepalive_interval();
    let api_clone = api_state.clone();
    let backfill_events: Vec<StreamedEvent> = backfill
        .iter()
        .map(|row| streamed_event(row, decoder.as_ref()))
        .collect();
    let mut source = PgEventSource {
        api_state: api_state.clone(),
        exec_id,
        decoder,
        listener,
        listener_shard: shard,
        cursor: RowCursor {
            shard: conn_shard,
            row_id: backfill.last().map_or(last_row_id, |r| r.id),
            // Falls back to the client's own cursor, not `None`, when the backfill was empty. An
            // empty backfill means the cursor was already caught up. It does not mean no event_id
            // is known. `None` here would reset the cursor to -1 (from the start) when a read
            // first reaches a new shard. That would replay the whole history.
            event_id: backfill.last().map(|r| r.event_id).or(last_event_id),
        },
        buf_limit: i64::try_from(buffer_depth).ok(),
    };
    let start = EventStreamStart {
        exec_id,
        backfill: backfill_events,
        client_cursor: last_event_id,
        terminal_at_open,
        keepalive: keepalive_interval,
    };

    // The producer re-resolves the run on every poll. It runs under the request's shard fence, so a
    // cutover mid-stream cannot lead it onto a shard the authorizer never saw. A fenced miss ends
    // the stream with an `error` frame, so the client reconnects and the reconnect is authorized
    // against the live shard. See `FencedCheckout`.
    let fence = ::autumn_harvest::shard_fence::current();

    // The producer task runs on after the handler returns.
    tokio::spawn(::autumn_harvest::shard_fence::scoped(fence, async move {
        use autumn_harvest::audit::OP_EXECUTION_STREAM_CLOSE;

        run_event_stream(&mut source, start, &mut tx).await;

        // Audit stream close — fires on every producer exit path.
        //
        // Stamped with `listener_shard`, not `shard`. `shard` is the shard this stream started on.
        // A rebind in the loop may have since moved `listener_shard` on, and
        // `db_conn_for_execution` below already checks out that CURRENT shard. Using `shard` here
        // would write the close record to the target database while attributing it to the source
        // shard. That corrupts per-shard audit attribution for every migrated long-lived stream.
        if let Ok(mut conn) = db_conn_for_execution(&api_clone, exec_id).await {
            let target = exec_id.to_string();
            let ar = NewAuditRecord {
                actor: &audit_actor,
                operation: OP_EXECUTION_STREAM_CLOSE,
                target_type: TARGET_WORKFLOW,
                target_id: Some(target.as_str()),
                route_or_command: "GET /executions/{exec_id}/events/stream",
                request_id: audit_request_id.as_deref(),
                idempotency_key: None,
                status: STATUS_SUCCEEDED,
                error_summary: None,
                shard_id: Some(source.listener_shard.as_i32()),
                source: &audit_source,
            };
            let _ = audit::insert_audit(&mut conn, &ar).await;
        }
    }));

    // Return the SSE response. axum's KeepAlive wrapper sends `: ping\n\n`
    // comments every keepalive_interval so proxies do not idle the connection.
    Sse::new(rx)
        .keep_alive(KeepAlive::new().interval(keepalive_interval).text("ping"))
        .into_response()
}

#[cfg(test)]
mod tests {
    use super::*;

    fn row(id: i64, event_id: i32) -> HarvestEvent {
        HarvestEvent {
            id,
            workflow_exec_id: uuid::Uuid::nil(),
            event_id,
            event_type: "TimerFired".to_owned(),
            event_data: serde_json::json!({}),
            timestamp: jiff::Timestamp::UNIX_EPOCH,
        }
    }

    fn cursor(row_id: i64, event_id: Option<i32>) -> RowCursor {
        RowCursor {
            shard: ShardId::new(0),
            row_id,
            event_id,
        }
    }

    /// A move back writes the history again with higher row ids. The first
    /// row after the old cursor then carries an `event_id` that the cursor
    /// already passed.
    #[test]
    fn a_first_row_at_or_before_the_cursor_names_an_earlier_copy() {
        let stale = cursor(4, Some(2));
        assert!(stale.names_an_earlier_copy(&[row(9, 0), row(10, 1)]));
        assert!(stale.names_an_earlier_copy(&[row(11, 2), row(12, 3)]));
    }

    #[test]
    fn rows_after_a_valid_cursor_name_no_earlier_copy() {
        let valid = cursor(4, Some(2));
        assert!(!valid.names_an_earlier_copy(&[row(5, 3), row(6, 4)]));
        assert!(!valid.names_an_earlier_copy(&[]));
        assert!(
            !cursor(-1, None).names_an_earlier_copy(&[row(1, 0)]),
            "a cursor with no event_id reads from the start"
        );
    }
}
