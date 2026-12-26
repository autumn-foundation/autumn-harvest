//! The frames of one open `GET /workflows/changes/stream`, read one at a
//! time, for the fleet suites of the SQLite plugin.
//!
//! The test binary that includes this module also includes
//! `support/wire_contract.rs` as `wire_contract` at its root.

// Each test binary uses a different subset of the helpers.
#![allow(dead_code)]

use std::time::Duration;

use autumn_web::reexports::axum;
use axum::body::Body;
use axum::http::{Request, StatusCode};
use futures::StreamExt as _;
use serde_json::Value;
use tower::ServiceExt as _;

use crate::wire_contract::{self, SseFrame};

/// The longest wait for a `changed` frame that must come. It covers the
/// poll of a file that another process drives.
pub const CHANGE_DEADLINE: Duration = Duration::from_secs(10);

/// A quiet time longer than the gap between two `changed` frames and the
/// poll of a file that another process drives.
pub const CHANGE_QUIET: Duration = Duration::from_millis(2500);

/// Send one request to `router`, and return its status and JSON body.
pub async fn call(
    router: &axum::Router,
    method: &str,
    path: &str,
    body: Option<&Value>,
) -> (StatusCode, Value) {
    let builder = Request::builder().method(method).uri(path);
    let request = match body {
        Some(body) => builder
            .header("content-type", "application/json")
            .body(Body::from(body.to_string())),
        None => builder.body(Body::empty()),
    }
    .expect("a request");
    let response = router.clone().oneshot(request).await.expect("a response");
    let status = response.status();
    let bytes = axum::body::to_bytes(response.into_body(), usize::MAX)
        .await
        .expect("a body");
    (
        status,
        serde_json::from_slice(&bytes).unwrap_or(Value::Null),
    )
}

/// Open the change stream at `path`. The stream must answer `200`.
pub async fn open(router: &axum::Router, path: &str) -> ChangeReader {
    let request = Request::builder()
        .uri(path)
        .body(Body::empty())
        .expect("a request");
    let response = router.clone().oneshot(request).await.expect("a response");
    ChangeReader::new(response)
}

/// The frames of one open change stream.
pub struct ChangeReader {
    stream: axum::body::BodyDataStream,
    buf: String,
}

impl ChangeReader {
    /// Read `response`, which must be an open event stream.
    pub fn new(response: axum::response::Response) -> Self {
        assert_eq!(response.status(), StatusCode::OK, "the stream opens");
        assert_eq!(response.headers()["content-type"], "text/event-stream");
        Self {
            stream: response.into_body().into_data_stream(),
            buf: String::new(),
        }
    }

    /// The next frame, or `None` at the end of the body or of `wait`.
    pub async fn next(&mut self, wait: Duration) -> Option<SseFrame> {
        let sleep = tokio::time::sleep(wait);
        tokio::pin!(sleep);
        loop {
            while let Some(idx) = self.buf.find("\n\n") {
                let raw: String = self.buf[..idx].to_string();
                self.buf.drain(..idx + 2);
                if let Some(frame) = wire_contract::parse_sse_frame(&raw) {
                    return Some(frame);
                }
            }
            tokio::select! {
                () = &mut sleep => return None,
                chunk = self.stream.next() => match chunk {
                    Some(Ok(bytes)) => self.buf.push_str(&String::from_utf8_lossy(&bytes)),
                    Some(Err(_)) | None => return None,
                }
            }
        }
    }

    /// The count of the next `changed` frame, after its shape check.
    pub async fn changed(&mut self) -> u64 {
        let frame = self
            .next(CHANGE_DEADLINE)
            .await
            .expect("a changed frame comes");
        wire_contract::changed_frame_shape(&frame)
    }

    /// Read until no frame comes for [`CHANGE_QUIET`].
    pub async fn settle(&mut self) {
        while let Some(frame) = self.next(CHANGE_QUIET).await {
            wire_contract::changed_frame_shape(&frame);
        }
    }

    /// Assert that no frame comes for [`CHANGE_QUIET`].
    pub async fn stays_quiet(&mut self, what: &str) {
        let frame = self.next(CHANGE_QUIET).await;
        assert!(frame.is_none(), "{what}: {frame:?}");
    }
}
