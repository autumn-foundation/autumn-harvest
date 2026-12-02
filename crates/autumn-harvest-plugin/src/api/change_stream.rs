//! The workflow change stream.

use super::auth::has_harvest_admin_access;
use super::state::HarvestApiState;
use autumn_harvest::types::ShardId;
use autumn_web::error::AutumnError;
use autumn_web::reexports::axum;
use autumn_web::session::Session;
use axum::Extension;
use axum::response::IntoResponse;
use std::collections::BTreeMap;

/// The longest wait for the `LISTEN` connection of one shard.
const WORKFLOW_CHANGES_CONNECT_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(5);

/// The shortest gap between two `changed` frames on the change stream.
const WORKFLOW_CHANGES_MIN_GAP: std::time::Duration = std::time::Duration::from_secs(1);

/// The shared state of the shard listeners of one change stream.
#[derive(Default)]
struct WorkflowChangeSignal {
    notify: tokio::sync::Notify,
    count: std::sync::atomic::AtomicU64,
    closed: std::sync::atomic::AtomicBool,
}

/// Stops each listener task when the stream ends.
struct AbortOnDrop(Vec<tokio::task::JoinHandle<()>>);

impl Drop for AbortOnDrop {
    fn drop(&mut self) {
        for task in &self.0 {
            task.abort();
        }
    }
}

/// Opens one `LISTEN` connection for each shard, all at the same time.
///
/// Each connect has a 5 s limit, so one silent shard cannot hold the request.
/// Returns the first shard that failed.
async fn connect_change_listeners(
    urls: &BTreeMap<ShardId, String>,
) -> Result<Vec<autumn_harvest::notify::WorkflowEventListener>, i32> {
    use autumn_harvest::notify::WorkflowEventListener;

    let connects = urls.iter().map(|(shard, url)| async move {
        let connect = WorkflowEventListener::connect(url);
        match tokio::time::timeout(WORKFLOW_CHANGES_CONNECT_TIMEOUT, connect).await {
            Ok(Ok(listener)) => Ok(listener),
            Ok(Err(e)) => {
                tracing::warn!(
                    shard = shard.as_i32(),
                    error = %e,
                    "workflow change stream: shard listener failed"
                );
                Err(shard.as_i32())
            }
            Err(_) => {
                tracing::warn!(
                    shard = shard.as_i32(),
                    "workflow change stream: shard listener timed out"
                );
                Err(shard.as_i32())
            }
        }
    });
    futures::future::try_join_all(connects).await
}

/// `GET /workflows/changes/stream` (issue #1982): a live signal for list views.
///
/// The stream listens to `harvest_events` on each shard. That is the channel
/// of the #324 stream. It sends `event: changed` with the count of
/// notifications since the last frame, at most once each second. A frame
/// holds no run id and no payload. A client fetches the list again.
///
/// The route is admin-gated, the same as #324. Each stream holds one `LISTEN`
/// connection for each shard. When a listener closes, the stream sends
/// `event: stream-error` and ends, so the client connects again.
pub(super) async fn stream_workflow_changes(
    Extension(api_state): Extension<HarvestApiState>,
    session: Option<axum::extract::Extension<Session>>,
) -> axum::response::Response {
    use autumn_harvest::notify::WorkflowEventWaitOutcome;
    use axum::response::sse::{Event, KeepAlive, Sse};
    use futures::SinkExt as _;
    use std::sync::atomic::Ordering;

    if !has_harvest_admin_access(&api_state, session.map(|s| s.0)).await {
        return AutumnError::unauthorized_msg("authentication required").into_response();
    }
    let Ok(urls) = api_state.workflow_result_notification_database_urls() else {
        return AutumnError::service_unavailable_msg(
            "SSE notification URL is not configured".to_string(),
        )
        .into_response();
    };

    // The listeners start before the response, so the stream gets each later
    // change. The client fetches the page once on connect, which covers the
    // time before.
    let Ok(listeners) = connect_change_listeners(&urls).await else {
        return AutumnError::service_unavailable_msg(
            "a shard notification listener is not available".to_string(),
        )
        .into_response();
    };

    let signal = std::sync::Arc::new(WorkflowChangeSignal::default());
    let tasks = listeners
        .into_iter()
        .map(|mut listener| {
            let signal = signal.clone();
            tokio::spawn(async move {
                loop {
                    let outcome = listener.wait_for_notification().await;
                    if matches!(outcome, Ok(WorkflowEventWaitOutcome::ChannelClosed)) {
                        signal.closed.store(true, Ordering::Release);
                        signal.notify.notify_one();
                        return;
                    }
                    // A payload that does not parse is still a change.
                    signal.count.fetch_add(1, Ordering::Relaxed);
                    signal.notify.notify_one();
                }
            })
        })
        .collect::<Vec<_>>();

    let keepalive = api_state.sse_keepalive_interval();
    let (mut tx, rx) =
        futures::channel::mpsc::channel::<Result<Event, std::convert::Infallible>>(4);
    tokio::spawn(async move {
        let _listeners = AbortOnDrop(tasks);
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
            if std::sync::atomic::AtomicBool::load(&signal.closed, Ordering::Acquire) {
                let frame = Event::default()
                    .event("stream-error")
                    .data(r#"{"error":"listener_closed","retry":true}"#);
                let _ = tx.send(Ok(frame)).await;
                return;
            }
            let count = signal.count.swap(0, Ordering::Relaxed);
            // A late permit from a change that the last frame counted.
            if count == 0 {
                continue;
            }
            let frame = Event::default()
                .event("changed")
                .data(serde_json::json!({ "notifications": count }).to_string());
            if tx.send(Ok(frame)).await.is_err() {
                return;
            }
            tokio::time::sleep(WORKFLOW_CHANGES_MIN_GAP).await;
        }
    });

    Sse::new(rx)
        .keep_alive(KeepAlive::new().interval(keepalive).text("ping"))
        .into_response()
}
