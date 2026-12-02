//! The execution event stream.

use super::audit_list::audit_context;
use super::auth::has_harvest_admin_access;
use super::db_access::{
    FencedCheckout, db_conn_for_execution, load_execution, shard_fence_error_event,
    stream_conn_for_execution, stream_live_shard,
};
use super::decode::{read_path_decoder, sse_frame_data};
use super::errors::map_error;
use super::parsing::parse_execution_id;
use super::state::HarvestApiState;
use super::workflow_detail::is_terminal_state;
use autumn_harvest::audit::{self, OP_PAYLOAD_DECODE_READ};
use autumn_harvest::store;
use autumn_harvest::types::{ExecutionId, ShardId};
use autumn_web::error::AutumnError;
use autumn_web::reexports::axum;
use autumn_web::session::Session;
use axum::extract::Path;
use axum::http::StatusCode;
use axum::response::IntoResponse;
use axum::{Extension, Json};

// ── SSE execution event stream (issue #324) ──────────────────────────────────

/// Whether an event type name signals a terminal lifecycle transition.
fn is_terminal_event_type(event_type: &str) -> bool {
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
fn terminal_event_type_to_state(event_type: &str) -> &'static str {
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

/// Pure `stream-end` reason decision: the authoritative execution-row state
/// wins when terminal; otherwise fall back to the event-derived label.
///
/// The `WorkflowCancelled` event is reused for both cooperative cancel
/// (`CANCELLED`) and force-terminate (`TERMINATED`) (issue #504, no new event
/// variant). So the event type alone cannot distinguish them; only the
/// execution-row `state` column can. The event-derived label is only a
/// fallback. It covers the pre-existing not-yet-committed race (a terminal
/// event observed before the state column flipped) and a failed row read.
fn stream_end_reason(authoritative_state: Option<&str>, event_derived: &str) -> String {
    match authoritative_state {
        Some(state) if is_terminal_state(state) => state.to_lowercase().replace('_', "-"),
        _ => event_derived.to_string(),
    }
}

/// Resolve the `stream-end` reason from a fresh read of the authoritative
/// `execution.state`. The terminal event and the state column commit in the
/// same transaction, so once a terminal event is visible the final state is too.
async fn resolve_stream_end_reason(
    api: &HarvestApiState,
    exec_id: ExecutionId,
    event_derived: &str,
) -> String {
    let state = match db_conn_for_execution(api, exec_id).await {
        Ok(mut conn) => load_execution(&mut conn, exec_id)
            .await
            .ok()
            .map(|execution| execution.state),
        Err(_) => None,
    };
    stream_end_reason(state.as_deref(), event_derived)
}

/// Map a `stream-end` `reason` back to its raw execution-state form.
///
/// Reverses `stream_end_reason`'s lowercase-hyphen mapping, e.g.
/// `"timed-out"` becomes `"TIMED_OUT"`. The result matches
/// `harvest_workflow_executions.state` exactly (issue #1458).
fn stream_end_state(reason: &str) -> String {
    reason.to_uppercase().replace('-', "_")
}

/// Build the `stream-end` terminal-marker JSON payload.
///
/// Adds `execution_id` and `state` alongside `reason`, per
/// `docs/management-api.md`'s "Terminal marker" section (issue #1458).
fn stream_end_payload(exec_id: ExecutionId, reason: &str) -> String {
    serde_json::json!({
        "reason": reason,
        "execution_id": exec_id.to_string(),
        "state": stream_end_state(reason),
    })
    .to_string()
}

/// Send the terminal `stream-end` frame: one call site for all four places
/// that detect a terminal execution (issue #1458). A single call site keeps
/// the `id:`/`execution_id`/`state` fields from drifting out of sync again.
async fn send_stream_end(
    api: &HarvestApiState,
    exec_id: ExecutionId,
    tx: &mut futures::channel::mpsc::Sender<
        Result<axum::response::sse::Event, std::convert::Infallible>,
    >,
    // `event_id`, not `harvest_events.id` (issue #1405): the cursor a
    // reconnecting client's `Last-Event-ID` must carry, stable across a
    // shard migration. `None` when no event was ever observed for this
    // stream (mirrors the pre-#1405 `-1` sentinel's "nothing to report").
    last_event_id: Option<i32>,
    event_derived_state: &str,
) {
    use futures::SinkExt as _;

    let reason = resolve_stream_end_reason(api, exec_id, event_derived_state).await;
    let end_data = stream_end_payload(exec_id, &reason);
    let _ = tx
        .send(Ok(axum::response::sse::Event::default()
            .id(last_event_id.map_or_else(String::new, |id| id.to_string()))
            .event("stream-end")
            .data(end_data)))
        .await;
}

/// `GET /executions/{exec_id}/events/stream`
///
/// Returns a `text/event-stream` response that tails every `WorkflowEvent`
/// appended to `harvest_events` for the given execution.  Uses Postgres
/// LISTEN/NOTIFY for sub-second delivery without holding a DB connection
/// between notifications (issue #324).
///
/// SSE wire format:
/// ```text
/// id: <harvest_events.event_id, per-execution monotonic>
/// event: <WorkflowEvent::type_name()>
/// data: <JSON event value>
///
/// ```
///
/// Resume: send `Last-Event-ID: <event_id>` to replay events after it before
/// switching to live-tail mode. The cursor is `event_id` (issue #1405), not
/// the shard-local `harvest_events.id`. A shard-rebalance migration copies
/// `event_id` byte-for-byte but never `id`. A cursor keyed on `id` means
/// nothing once the execution has moved shards.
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
    use autumn_harvest::notify::{WorkflowEventListener, WorkflowEventWaitOutcome};
    use axum::response::sse::{Event, KeepAlive, Sse};
    use futures::SinkExt as _;

    let exec_id = match parse_execution_id(&exec_id_raw) {
        Ok(id) => id,
        Err(e) => return e.into_response(),
    };

    // Auth check — rejects unauthenticated requests with 401 (issue #174)
    let session = session.map(|s| s.0);
    if !has_harvest_admin_access(&api_state, session.clone()).await {
        return AutumnError::unauthorized_msg("authentication required").into_response();
    }

    // Read-path payload decoding (issue #608). Resolved once at stream setup;
    // both the backfill and live loops build frames through sse_frame_data.
    let decoder = read_path_decoder(&api_state, session).await;

    // Extract Last-Event-ID for resume. The wire cursor is `event_id`
    // (issue #1405). This is the per-execution monotonic value. A shard
    // migration carries it byte-for-byte. The cursor is NOT
    // `harvest_events.id`, a shard-local BIGSERIAL. A migration deliberately
    // does not copy that column. An absent header means "start from the
    // beginning". A present but non-parseable value is a client error → 400.
    //
    // Known rolling-deployment edge case: a client holding an OLD, row-id
    // cursor from before this change parses fine here. Both are plain
    // integers, so it is silently read as an event_id. Usually no event_id
    // matches, so the client gets one full replay and self-heals from
    // there. On a low-traffic shard the stale number can coincidentally
    // match a real event_id, giving a wrong-but-bounded backfill instead.
    // One reconnect during a rollout; every later one is correct.
    let last_event_id: Option<i32> =
        match headers.get("last-event-id").and_then(|v| v.to_str().ok()) {
            None => None,
            Some(s) => match s.parse::<i32>() {
                Ok(n) => Some(n),
                Err(_) => {
                    return (
                        StatusCode::BAD_REQUEST,
                        Json(serde_json::json!({
                            "error": "invalid_last_event_id",
                            "message": "Last-Event-ID must be a valid i32"
                        })),
                    )
                        .into_response();
                }
            },
        };

    // Get a pooled connection and verify the execution exists BEFORE
    // resolving the LISTEN/NOTIFY URL. `execution.shard_id` is this row's
    // actual residence, not its id's origin shard (issue #1317). Reusing
    // `exec_id.shard()` here would open the LISTEN connection against a
    // rebalanced execution's origin instead of the live shard `conn` below
    // resolves to. Every subsequent notification would be missed.
    let mut conn = match db_conn_for_execution(&api_state, exec_id).await {
        Ok(c) => c,
        Err(e) => return e.into_response(),
    };
    let execution = match load_execution(&mut conn, exec_id).await {
        Ok(e) => e,
        Err(e) => return map_error(e).into_response(),
    };
    let shard = ShardId::new(execution.shard_id);

    // Translate the wire cursor to a `harvest_events.id` on `conn`'s shard
    // (issue #1405). A cursor from BEFORE a migration names an `event_id`.
    // That event may now live on a different shard than it did when the
    // client last saw it. Only this connection's own `id` sequence is
    // meaningful to the backfill query below. Falls open to -1 (from the
    // start, bounded by the buffer-depth cap below) when no cursor was
    // sent. It also falls open on `Ok(None)`, when the cursor names no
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

    // NOTE: a not-configured URL here is `HarvestError::Config` → 400 via
    // `map_error`. A server misconfig should be 503. That latent
    // misclassification is a pre-existing #324 behavior and out of scope for
    // #791. The sibling progress stream below returns 503 for the same case.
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

    // Load backfill events, capped at buffer_depth + 1. Fetching one extra lets
    // us distinguish "exactly buffer_depth events" from "client is too far behind"
    // without loading an unbounded history into memory.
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
        return (
            StatusCode::CONFLICT,
            Json(serde_json::json!({
                "error": "slow_consumer",
                "drop_after_event_id": drop_id,
            })),
        )
            .into_response();
    }

    let terminal = is_terminal_state(&execution.state);
    let execution_state = execution.state.to_lowercase().replace('_', "-");

    // Audit stream open (issue #158: only stream open/close are audited, not per-event)
    // Capture audit context now so the producer task can write stream-close on exit.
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
        // Decode audit (issue #608): frame counts are unknowable up front on a
        // stream. So one payload.decode_read row is written at stream open
        // whenever decode mode is active. That is a deliberate, documented
        // superset of the ≥1-envelope predicate the request/response surfaces
        // use. Every stream (re)open writes its own row, including automatic
        // EventSource reconnects. Each reconnect is a fresh HTTP request through
        // this handler, so reconnect-happy clients multiply rows.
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

    // The producer re-resolves the run on every poll. It runs under the
    // request's shard fence, so a cutover mid-stream cannot lead it onto a
    // shard the authorizer never saw (issue #1803). A fenced miss ends the
    // stream with an `error` frame, so the client reconnects and the
    // reconnect is authorized against the live shard. See `FencedCheckout`.
    let fence = ::autumn_harvest::shard_fence::current();

    // The producer task runs on after the handler returns.
    tokio::spawn(::autumn_harvest::shard_fence::scoped(fence, async move {
        use autumn_harvest::audit::OP_EXECUTION_STREAM_CLOSE;

        // Frames are built by sse_frame_data. Each frame holds the inner payload
        // of the adjacently-tagged envelope `{"type":"...","data":{...}}`; the
        // `event:` field already carries the type. The payload is tolerantly
        // decoded when read-path payload decoding is active (issue #608).

        // Helper: flush a slice of DB rows into the SSE channel.
        // Returns the last `row.id`/`row.event_id` actually SENT and the
        // first terminal state name found, or breaks early if the channel
        // is full / dropped. `cur_last_seen_event_id` tracks in step with
        // `cur_last_seen`. Both update only after a row is sent. A
        // caller-side `rows.last()` read would report a row this call never
        // sent, when `try_send` fails partway through. That would hand a
        // reconnecting client a cursor past events it never received.
        // Closures cannot easily `break 'notify`, so the closure returns a
        // `should_break` flag: (last_id, last_event_id, terminal_state, should_break).
        let send_rows =
            |rows: &[autumn_harvest::models::HarvestEvent],
             mut cur_last_seen: i64,
             mut cur_last_seen_event_id: Option<i32>,
             tx: &mut futures::channel::mpsc::Sender<Result<Event, std::convert::Infallible>>|
             -> (i64, Option<i32>, Option<&'static str>, bool) {
                let mut found_terminal: Option<&'static str> = None;
                for row in rows {
                    let sse_event = Event::default()
                        // `event_id`, not the shard-local `id` (issue #1405):
                        // this is what a client reconnecting with
                        // `Last-Event-ID` after a migration must send back.
                        .id(row.event_id.to_string())
                        .event(row.event_type.as_str())
                        .data(sse_frame_data(&row.event_data, decoder.as_ref()));
                    if tx.try_send(Ok(sse_event)).is_err() {
                        return (cur_last_seen, cur_last_seen_event_id, None, true);
                    }
                    cur_last_seen = row.id;
                    cur_last_seen_event_id = Some(row.event_id);
                    if is_terminal_event_type(&row.event_type) {
                        found_terminal = Some(terminal_event_type_to_state(&row.event_type));
                    } else if row.event_type == "WorkflowRedriven" {
                        found_terminal = None;
                    }
                }
                (cur_last_seen, cur_last_seen_event_id, found_terminal, false)
            };

        // ── 1. Send backfill events (events already committed before this request) ──
        // Also track whether a terminal event appears in the backfill. The execution
        // may have transitioned between load_execution and load_events_after_row_id.
        let mut backfill_terminal: Option<&'static str> = None;
        for row in &backfill {
            let sse_event = Event::default()
                // `event_id`, not the shard-local `id` (issue #1405): see
                // `send_rows` above.
                .id(row.event_id.to_string())
                .event(row.event_type.as_str())
                .data(sse_frame_data(&row.event_data, decoder.as_ref()));
            if tx.send(Ok(sse_event)).await.is_err() {
                // Client disconnected during backfill — skip straight to close audit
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
                        shard_id: Some(shard.as_i32()),
                        source: &audit_source,
                    };
                    let _ = audit::insert_audit(&mut conn, &ar).await;
                }
                return;
            }
            if is_terminal_event_type(&row.event_type) {
                backfill_terminal = Some(terminal_event_type_to_state(&row.event_type));
            } else if row.event_type == "WorkflowRedriven" {
                backfill_terminal = None;
            }
        }

        // ── 2. If already terminal (or backfill contained a terminal event), emit
        //       stream-end and close.  Use the backfill-detected state when present
        //       because it reflects the actual transition even if load_execution ran
        //       before the row was committed.
        let effective_terminal: Option<&str> =
            backfill_terminal.map(|s| s as &str).or(if terminal {
                Some(execution_state.as_str())
            } else {
                None
            });
        // Tracks the shard the close-audit below should attribute to
        // (issue #1596 review, P2). Starts at the connect-time shard, and
        // the live-tail loop below updates it on each rebind. Declared
        // here so it still reads the right shard after that loop exits.
        let mut listener_shard = shard;
        if let Some(state) = effective_terminal {
            // Falls back to the client's own translated cursor, not `None`,
            // when backfill was empty (issue #1405). An empty backfill means
            // nothing NEW was found. It does not mean no event_id is known.
            // This mirrors the same fallback below.
            let last_event_id_seen = backfill.last().map(|r| r.event_id).or(last_event_id);
            send_stream_end(&api_clone, exec_id, &mut tx, last_event_id_seen, state).await;
        } else {
            // ── 3. Live-tail: LISTEN/NOTIFY loop ─────────────────────────────
            let mut last_seen_id = backfill.last().map_or(last_row_id, |r| r.id);
            // The stable per-execution twin of `last_seen_id` (fresh
            // review, P1 follow-up): kept in step with it below, purely so
            // the shard-rebind block can translate the cursor. See
            // `store::row_id_for_event_id`.
            //
            // Falls back to the client's own translated cursor, not `None`,
            // when backfill was empty (issue #1405). An empty backfill means
            // the cursor was already caught up. It does not mean no
            // event_id is known. `None` here would reset a migration that
            // lands mid-stream with zero new events to -1 (from the start)
            // on its next rebind. That would replay the whole history.
            let mut last_seen_event_id: Option<i32> =
                backfill.last().map(|r| r.event_id).or(last_event_id);
            let mut listener = listener;
            let buf_limit = i64::try_from(api_clone.sse_buffer_depth()).ok();

            'notify: loop {
                // Shard-residence rebind (issue #1317 review, P2 follow-up).
                // The listener stays bound to whichever shard it resolved
                // at connect time. If the execution migrates mid-stream,
                // that connection stays healthy -- no `ChannelClosed` -- so
                // nothing wakes it again on its own. The periodic
                // `TimedOut` poll below still finds new rows, because its
                // own DB read follows the forwarding pointer fresh every
                // time. Only the listener itself stays pinned to the stale
                // shard. Without this rebind the stream would silently
                // degrade from event-driven to poll-only delivery for the
                // rest of its life once a migration happens.
                //
                // A fenced miss ends the stream (issue #1803). The run moved
                // to a shard the policy never saw.
                let current_shard = match stream_live_shard(&api_clone, exec_id).await {
                    FencedCheckout::Ready(shard) => Some(shard),
                    FencedCheckout::Retry => None,
                    FencedCheckout::LeftFence => {
                        let _ = tx.send(Ok(shard_fence_error_event())).await;
                        break 'notify;
                    }
                };
                if let Some(current_shard) = current_shard
                    && current_shard != listener_shard
                    && let Ok(url) = api_clone.sse_notification_url(current_shard)
                    && let Ok(l) = WorkflowEventListener::connect(&url).await
                {
                    // Translate the resume cursor to the shard being
                    // rebound to (fresh review, P1 follow-up).
                    // `last_seen_id` is `harvest_events.id`, local to
                    // whichever database currently holds it. The NEW
                    // shard has its own, unrelated `id` sequence.
                    // Comparing directly via `id > last_seen_id` could
                    // silently drop every later event (target ids lower)
                    // or replay copied history as duplicates (target ids
                    // higher).
                    //
                    // Reset to the documented `-1` fallback (resume from
                    // the start, bounded by `buf_limit`) whenever
                    // translation cannot complete for any reason (fresh
                    // review, P1 follow-up). A resumed stream with an
                    // empty backfill has no `last_seen_event_id` yet. A
                    // transient checkout or query failure leaves the
                    // lookup unresolved too. Either way, leaving the OLD
                    // shard's cursor in place would compare it against
                    // the new shard's own `id` sequence. That is the
                    // exact bug this translation exists to prevent.
                    last_seen_id = match last_seen_event_id {
                        Some(event_id) => {
                            match stream_conn_for_execution(&api_clone, exec_id).await {
                                FencedCheckout::Ready(mut target_conn) => {
                                    ::autumn_harvest::store::row_id_for_event_id(
                                        &mut target_conn,
                                        exec_id,
                                        event_id,
                                    )
                                    .await
                                    .ok()
                                    .flatten()
                                    .unwrap_or(-1)
                                }
                                FencedCheckout::LeftFence => {
                                    let _ = tx.send(Ok(shard_fence_error_event())).await;
                                    break 'notify;
                                }
                                FencedCheckout::Retry => -1,
                            }
                        }
                        None => -1,
                    };
                    listener = l;
                    listener_shard = current_shard;
                }

                // Use 2× keepalive as notification timeout so the KeepAlive wrapper
                // has time to send its ping before this loop wakes and re-checks
                let wait_timeout = keepalive_interval.saturating_mul(2);
                match listener.wait_for_notification_timeout(wait_timeout).await {
                    Ok(WorkflowEventWaitOutcome::Notification(payload)) => {
                        // The harvest_events channel notifies for ALL executions on
                        // this shard; filter to ours
                        if payload.workflow_exec_id != exec_id.as_uuid() {
                            continue;
                        }

                        // Load new events from the pool — capped to buffer_depth so
                        // rapid bursts between notifications stay bounded in memory.
                        let new_rows = match stream_conn_for_execution(&api_clone, exec_id).await {
                            FencedCheckout::Ready(mut conn) => {
                                match store::load_events_after_row_id(
                                    &mut conn,
                                    exec_id,
                                    last_seen_id,
                                    buf_limit,
                                )
                                .await
                                {
                                    Ok(rows) => rows,
                                    // DB failure: skip this notification batch.
                                    // The periodic TimedOut poll will catch missed
                                    // events if no further notifications arrive.
                                    Err(_) => continue,
                                }
                            }
                            // The run left the fence (issue #1803): end the stream.
                            FencedCheckout::LeftFence => {
                                let _ = tx.send(Ok(shard_fence_error_event())).await;
                                break 'notify;
                            }
                            FencedCheckout::Retry => continue,
                        };

                        let (new_id, new_event_id, terminal_state, should_break) =
                            send_rows(&new_rows, last_seen_id, last_seen_event_id, &mut tx);
                        last_seen_id = new_id;
                        last_seen_event_id = new_event_id;

                        if should_break {
                            let err_data = serde_json::json!({
                                "error": "slow_consumer",
                                "drop_after_event_id": last_seen_event_id,
                            })
                            .to_string();
                            let _ = tx.try_send(Ok(Event::default()
                                .event("stream-error")
                                .data(err_data)));
                            break 'notify;
                        }

                        if let Some(state) = terminal_state {
                            send_stream_end(
                                &api_clone,
                                exec_id,
                                &mut tx,
                                last_seen_event_id,
                                state,
                            )
                            .await;
                            break 'notify;
                        }
                    }
                    Ok(WorkflowEventWaitOutcome::TimedOut) => {
                        // Check whether the client has disconnected while idle
                        // (send/try_send only detect disconnect on a write attempt).
                        if tx.is_closed() {
                            break 'notify;
                        }
                        // Periodic safety-net poll: catch any events missed due to a
                        // prior DB failure on a notification (e.g. terminal event).
                        // A run that left the fence ends the stream (issue #1803).
                        let mut conn = match stream_conn_for_execution(&api_clone, exec_id).await {
                            FencedCheckout::Ready(conn) => conn,
                            FencedCheckout::LeftFence => {
                                let _ = tx.send(Ok(shard_fence_error_event())).await;
                                break 'notify;
                            }
                            FencedCheckout::Retry => continue 'notify,
                        };
                        let Ok(missed) = store::load_events_after_row_id(
                            &mut conn,
                            exec_id,
                            last_seen_id,
                            buf_limit,
                        )
                        .await
                        else {
                            continue 'notify;
                        };
                        let (new_id, new_event_id, terminal_state, should_break) =
                            send_rows(&missed, last_seen_id, last_seen_event_id, &mut tx);
                        last_seen_id = new_id;
                        last_seen_event_id = new_event_id;
                        if should_break {
                            let err_data = serde_json::json!({
                                "error": "slow_consumer",
                                "drop_after_event_id": last_seen_event_id,
                            })
                            .to_string();
                            let _ = tx.try_send(Ok(Event::default()
                                .event("stream-error")
                                .data(err_data)));
                            break 'notify;
                        }
                        if let Some(state) = terminal_state {
                            send_stream_end(
                                &api_clone,
                                exec_id,
                                &mut tx,
                                last_seen_event_id,
                                state,
                            )
                            .await;
                            break 'notify;
                        }
                    }
                    Ok(WorkflowEventWaitOutcome::ChannelClosed) => {
                        // LISTEN connection dropped; reconnect and backfill any events
                        // that may have been committed while the connection was down.
                        // Reconnect to `listener_shard`, not the original
                        // `notification_url` (issue #1317 review, P2
                        // follow-up). The shard-rebind check above this
                        // match may have already moved the listener this
                        // very tick. Reconnecting to the stale URL would
                        // silently undo that.
                        let Ok(url) = api_clone.sse_notification_url(listener_shard) else {
                            break 'notify;
                        };
                        let Ok(l) = WorkflowEventListener::connect(&url).await else {
                            break 'notify;
                        };
                        listener = l;
                        // Backfill events missed during reconnection window.
                        // A run that left the fence ends the stream (issue #1803).
                        let mut conn = match stream_conn_for_execution(&api_clone, exec_id).await {
                            FencedCheckout::Ready(conn) => conn,
                            FencedCheckout::LeftFence => {
                                let _ = tx.send(Ok(shard_fence_error_event())).await;
                                break 'notify;
                            }
                            FencedCheckout::Retry => continue 'notify,
                        };
                        let Ok(missed) = store::load_events_after_row_id(
                            &mut conn,
                            exec_id,
                            last_seen_id,
                            buf_limit,
                        )
                        .await
                        else {
                            continue 'notify;
                        };
                        let (new_id, new_event_id, terminal_state, should_break) =
                            send_rows(&missed, last_seen_id, last_seen_event_id, &mut tx);
                        last_seen_id = new_id;
                        last_seen_event_id = new_event_id;
                        if should_break {
                            let err_data = serde_json::json!({
                                "error": "slow_consumer",
                                "drop_after_event_id": last_seen_event_id,
                            })
                            .to_string();
                            let _ = tx.try_send(Ok(Event::default()
                                .event("stream-error")
                                .data(err_data)));
                            break 'notify;
                        }
                        if let Some(state) = terminal_state {
                            send_stream_end(
                                &api_clone,
                                exec_id,
                                &mut tx,
                                last_seen_event_id,
                                state,
                            )
                            .await;
                            break 'notify;
                        }
                    }
                    Err(_) => break 'notify,
                }
            }
        }

        // Audit stream close (issue #158) — fires on every producer exit path.
        //
        // Stamped with `listener_shard`, not `shard` (issue #1596 review,
        // P2). `shard` is the shard this stream started on. A rebind
        // earlier in the loop may have since moved `listener_shard` on,
        // and `db_conn_for_execution` above already checks out that
        // CURRENT shard. Using `shard` here would write the close record
        // to the target database while attributing it to the source
        // shard. That corrupts per-shard audit attribution for every
        // migrated long-lived stream.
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
                shard_id: Some(listener_shard.as_i32()),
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
mod stream_end_reason_tests {
    use super::stream_end_reason;

    #[test]
    fn authoritative_terminated_state_overrides_cancelled_event_label() {
        // The reused WorkflowCancelled event yields "cancelled". But a
        // force-terminated run's row state is TERMINATED, and the authoritative
        // state must win, so stream-end surfaces "terminated" (issue #504).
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
        // Pre-existing not-yet-committed race: a terminal event was observed
        // before the state column flipped — keep the event-derived label.
        assert_eq!(stream_end_reason(Some("RUNNING"), "cancelled"), "cancelled");
        assert_eq!(stream_end_reason(None, "terminated"), "terminated");
    }
}

#[cfg(test)]
mod stream_end_payload_tests {
    use super::{ExecutionId, stream_end_payload, stream_end_state};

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
        let value: serde_json::Value = serde_json::from_str(&payload).unwrap();
        assert_eq!(value["reason"], "timed-out");
        assert_eq!(value["execution_id"], exec_id.to_string());
        assert_eq!(value["state"], "TIMED_OUT");
    }
}
