//! `GET /workflows/{id}/stream`, `GET /workflows/{id}/stream/durable`,
//! `GET /executions/{exec_id}/events/stream` and
//! `GET /workflows/changes/stream` on the SQLite plugin.
//!
//! Each test mirrors a test of `progress_stream_integration.rs`,
//! `sse_stream_tests.rs`, `read_path_decode_integration.rs` or
//! `workflow_filter_integration.rs`. Both suites call the frame checks of
//! `support/wire_contract.rs`.
//!
//! The Postgres suite starts a run before its worker. The SQLite driver
//! runs a run at its start. So a run here waits for the `go` signal first
//! when a test must follow it from its first chunk.
//!
//! The app sets no keepalive, so the route ticks each 5 s. A live stream
//! therefore sends its `end` frame up to 5 s after the run ends.

// The `#[workflow]` macro reads the unused `_input` through its expansion.
#![allow(clippy::used_underscore_binding)]

use std::path::Path;
use std::time::{Duration, Instant};

use autumn_harvest::prelude::*;
use autumn_harvest::progress::DurableStreamChunk;
use autumn_harvest::testing::{ReplayStatus, WorkflowReplayer};
use autumn_harvest::types::ExecutionId;
use autumn_harvest_plugin::HarvestPlugin;
use autumn_harvest_plugin::sqlite::{HarvestSqlite, StartOptions};
use autumn_web::reexports::axum;
use autumn_web::test::TestApp;
use axum::body::Body;
use axum::http::{Request, StatusCode};
use futures::StreamExt as _;
use serde_json::{Value, json};
use tower::ServiceExt;

use super::wire_contract::{self, SseFrame};

/// Waits for `go`, then sends three chunks and completes in one cycle.
#[workflow]
async fn progress_wf(ctx: &WorkflowContext, input: Value) -> Result<Value, String> {
    ctx.wait_for_signal("go").await.map_err(|e| e.to_string())?;
    ctx.publish_progress(json!({"step": 1, "msg": "starting"}))
        .map_err(|e| e.to_string())?;
    ctx.publish_progress(json!({"step": 2, "msg": "working"}))
        .map_err(|e| e.to_string())?;
    ctx.publish_progress(json!({"step": 3, "msg": "done"}))
        .map_err(|e| e.to_string())?;
    Ok(input)
}

/// Waits for `go`, sends one chunk, waits on a one-second timer, then sends
/// a second chunk. The timer events grow the history between the cycles.
#[workflow]
async fn progress_multicycle_wf(ctx: &WorkflowContext, input: Value) -> Result<Value, String> {
    ctx.wait_for_signal("go").await.map_err(|e| e.to_string())?;
    ctx.publish_progress(json!({"cycle": 1, "msg": "before timer"}))
        .map_err(|e| e.to_string())?;
    ctx.timer("gate", 1).await.map_err(|e| e.to_string())?;
    ctx.publish_progress(json!({"cycle": 2, "msg": "after timer"}))
        .map_err(|e| e.to_string())?;
    Ok(input)
}

/// Sends one live chunk.
#[activity]
async fn speak(ctx: &ActivityContext, _input: Value) -> Result<Value, String> {
    ctx.publish_progress(json!({"text": "hel"}))
        .map_err(|e| e.to_string())?;
    Ok(json!("spoken"))
}

/// Waits for `go`, runs [`speak`], then sends one workflow chunk.
#[workflow]
async fn progress_activity_wf(ctx: &WorkflowContext, _input: Value) -> Result<Value, String> {
    ctx.wait_for_signal("go").await.map_err(|e| e.to_string())?;
    let _spoken: Value = ctx
        .execute_activity(&speak_info(), json!({}))
        .await
        .map_err(|e| e.to_string())?;
    ctx.publish_progress(json!(1)).map_err(|e| e.to_string())?;
    Ok(json!("done"))
}

/// Sends five durable chunks, waits for `go`, then sends five more.
#[workflow]
async fn durable_stream_wf(ctx: &WorkflowContext, input: Value) -> Result<Value, String> {
    for i in 0..5 {
        ctx.publish_durable_progress(json!({"token": i}))
            .map_err(|e| e.to_string())?;
    }
    ctx.wait_for_signal("go").await.map_err(|e| e.to_string())?;
    for i in 5..10 {
        ctx.publish_durable_progress(json!({"token": i}))
            .map_err(|e| e.to_string())?;
    }
    Ok(input)
}

/// The chunks that [`durable_burst_wf`] sends. The count is above the SSE
/// channel capacity and the read page size.
const BURST_CHUNKS: u64 = 1_000;

/// Waits for `go`, then sends [`BURST_CHUNKS`] durable chunks in one cycle.
#[workflow]
async fn durable_burst_wf(ctx: &WorkflowContext, input: Value) -> Result<Value, String> {
    ctx.wait_for_signal("go").await.map_err(|e| e.to_string())?;
    for i in 0..BURST_CHUNKS {
        ctx.publish_durable_progress(json!({"token": i}))
            .map_err(|e| e.to_string())?;
    }
    Ok(input)
}

/// Waits for `go`, then completes. It sends no chunk.
#[workflow]
async fn held_wf(ctx: &WorkflowContext, _input: Value) -> Result<Value, String> {
    ctx.wait_for_signal("go").await.map_err(|e| e.to_string())?;
    Ok(json!("released"))
}

/// Completes with its input.
#[workflow]
async fn echo_wf(_ctx: &WorkflowContext, input: Value) -> Result<Value, String> {
    Ok(input)
}

/// Records `n` side effects in one cycle, then completes.
#[workflow]
async fn effects_wf(ctx: &WorkflowContext, n: u32) -> Result<u32, String> {
    for i in 0..n {
        ctx.side_effect(&format!("effect-{i}"), || i)
            .map_err(|e| e.to_string())?;
    }
    Ok(n)
}

/// Upserts one search attribute, then waits for `go`.
#[workflow]
async fn attrs_wf(ctx: &WorkflowContext, _input: Value) -> Result<Value, String> {
    ctx.upsert_search_attrs([("phase".to_owned(), Some(json!("blocked")))])
        .map_err(|e| e.to_string())?;
    ctx.wait_for_signal("go").await.map_err(|e| e.to_string())?;
    Ok(json!("tagged"))
}

/// Set once the run of [`redriven_wf`] may wait instead of failing. Only
/// one test starts it.
static REDRIVE_HEALED: std::sync::atomic::AtomicBool = std::sync::atomic::AtomicBool::new(false);

/// Fails until [`REDRIVE_HEALED`] is set. A redriven run then waits for
/// `go` and completes.
#[workflow]
async fn redriven_wf(ctx: &WorkflowContext, _input: Value) -> Result<Value, String> {
    if !REDRIVE_HEALED.load(std::sync::atomic::Ordering::SeqCst) {
        return Err("connection refused".to_owned());
    }
    ctx.wait_for_signal("go").await.map_err(|e| e.to_string())?;
    Ok(json!("redriven"))
}

const PREFIX: &str = "/harvest";

/// One app on its own Harvest file.
struct Fixture {
    dir: tempfile::TempDir,
    app: axum::Router,
    handle: HarvestSqlite,
}

fn config(dir: &Path) -> autumn_web::config::AutumnConfig {
    let mut config = autumn_web::config::AutumnConfig::default();
    config.database.url = Some(format!("sqlite://{}", dir.join("app.db").display()));
    config.security.trusted_hosts.hosts = vec![super::token_contract::HOST.to_owned()];
    config
}

/// Boot an app with the stream workflows under `profile`.
fn boot(profile: &str) -> Fixture {
    boot_with(profile, false)
}

/// Boot an app with the stream workflows under `profile`. `decode` turns
/// read-path payload decoding on.
fn boot_with(profile: &str, decode: bool) -> Fixture {
    let dir = tempfile::tempdir().unwrap();
    let plugin = HarvestPlugin::new()
        .workflows(workflows![
            progress_wf,
            progress_multicycle_wf,
            progress_activity_wf,
            durable_stream_wf,
            durable_burst_wf,
            held_wf,
            echo_wf,
            effects_wf,
            redriven_wf,
            attrs_wf
        ])
        .activities(activities![speak])
        .api(PREFIX);
    let plugin = if decode {
        plugin.decode_payloads_on_read()
    } else {
        plugin
    };
    let client = TestApp::new()
        .config(config(dir.path()))
        .profile(profile)
        .plugin(plugin)
        .build();
    let handle = client
        .state()
        .extension::<HarvestSqlite>()
        .expect("the startup hook installs the handle")
        .as_ref()
        .clone();
    Fixture {
        dir,
        app: client.into_router(),
        handle,
    }
}

impl Fixture {
    async fn start(&self, workflow: &str) -> ExecutionId {
        self.start_with(workflow, json!({"ok": true})).await
    }

    async fn start_with(&self, workflow: &str, input: Value) -> ExecutionId {
        self.handle
            .start(workflow, input, StartOptions::new())
            .await
            .expect("start")
            .exec_id
    }

    async fn go(&self, exec: ExecutionId) {
        self.handle
            .signal(exec, "go", json!({}), None)
            .await
            .expect("signal");
    }

    async fn state(&self, exec: ExecutionId) -> String {
        self.handle
            .describe(exec)
            .await
            .expect("describe")
            .summary
            .state
            .value()
            .cloned()
            .unwrap_or_default()
    }

    async fn wait_for_state(&self, exec: ExecutionId, want: &str) {
        let deadline = Instant::now() + Duration::from_secs(20);
        while self.state(exec).await != want {
            assert!(Instant::now() < deadline, "the run never reaches {want}");
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    }

    /// Replay the history of `exec` on the core replayer, with the handler
    /// of its type.
    async fn assert_replays(&self, exec: ExecutionId, info: WorkflowInfo) {
        let events = self.handle.history(exec).await.expect("history");
        let report = WorkflowReplayer::new()
            .register(vec![info])
            .replay_from_events(events)
            .await;
        assert!(
            matches!(report.status, ReplayStatus::ReplaySucceeded),
            "{report}"
        );
    }

    async fn get(&self, uri: &str, last_event_id: Option<&str>) -> axum::response::Response {
        // A `prod` app refuses a request with no trusted `Host`.
        let mut builder = Request::builder()
            .method("GET")
            .uri(format!("{PREFIX}{uri}"))
            .header("host", super::token_contract::HOST);
        if let Some(id) = last_event_id {
            builder = builder.header("last-event-id", id);
        }
        self.app
            .clone()
            .oneshot(builder.body(Body::empty()).unwrap())
            .await
            .expect("stream request")
    }

    async fn patch(&self, uri: &str, body: &Value) -> StatusCode {
        let request = Request::builder()
            .method("PATCH")
            .uri(format!("{PREFIX}{uri}"))
            .header("host", super::token_contract::HOST)
            .header("content-type", "application/json")
            .body(Body::from(body.to_string()))
            .unwrap();
        self.app
            .clone()
            .oneshot(request)
            .await
            .expect("patch request")
            .status()
    }

    /// Set the triage owner of `exec`.
    async fn triage(&self, exec: ExecutionId, owner: &str) {
        let status = self
            .patch(
                &format!("/workflows/{exec}/triage"),
                &json!({ "owner": owner }),
            )
            .await;
        assert_eq!(status, StatusCode::OK);
    }

    async fn changes(&self) -> axum::response::Response {
        self.get("/workflows/changes/stream", None).await
    }

    async fn events(
        &self,
        exec: ExecutionId,
        last_event_id: Option<&str>,
    ) -> axum::response::Response {
        self.get(&format!("/executions/{exec}/events/stream"), last_event_id)
            .await
    }

    /// The audit rows of `operation` for `exec`, oldest first.
    async fn audit_rows(&self, operation: &str, exec: ExecutionId) -> Vec<Value> {
        let resp = self
            .get(&format!("/admin/audit?operation={operation}"), None)
            .await;
        assert_eq!(resp.status(), StatusCode::OK);
        let bytes = axum::body::to_bytes(resp.into_body(), usize::MAX)
            .await
            .unwrap();
        let rows: Value = serde_json::from_slice(&bytes).unwrap();
        let mut rows: Vec<Value> = rows
            .as_array()
            .cloned()
            .unwrap_or_default()
            .into_iter()
            .filter(|row| row["target_id"] == exec.to_string())
            .collect();
        rows.reverse();
        rows
    }

    /// The `event_id` of the last stored event of `exec`.
    async fn last_event_id(&self, exec: ExecutionId) -> i32 {
        let events = self.handle.history(exec).await.expect("history");
        i32::try_from(events.len()).unwrap() - 1
    }

    async fn progress(&self, exec: ExecutionId) -> axum::response::Response {
        self.get(&format!("/workflows/{exec}/stream"), None).await
    }

    async fn durable(
        &self,
        exec: ExecutionId,
        query: &str,
        last_event_id: Option<&str>,
    ) -> axum::response::Response {
        self.get(
            &format!("/workflows/{exec}/stream/durable{query}"),
            last_event_id,
        )
        .await
    }
}

// ── SSE frame reader ──────────────────────────────────────────────────────────

/// Read frames until an `end` or `error` frame, or until `deadline`. Stop
/// after `max_progress` progress frames. Dropping the body then is a client
/// disconnect. Returns the frames and the time of the first progress frame.
async fn read_sse_limit(
    resp: axum::response::Response,
    deadline: Duration,
    max_progress: usize,
) -> (Vec<SseFrame>, Option<Duration>) {
    let mut progress_seen = 0usize;
    let mut stream = resp.into_body().into_data_stream();
    let mut buf = String::new();
    let mut frames = Vec::new();
    let mut first_progress_at = None;
    let start = Instant::now();
    let sleep = tokio::time::sleep(deadline);
    tokio::pin!(sleep);
    loop {
        tokio::select! {
            () = &mut sleep => break,
            chunk = stream.next() => match chunk {
                Some(Ok(bytes)) => {
                    buf.push_str(&String::from_utf8_lossy(&bytes));
                    while let Some(idx) = buf.find("\n\n") {
                        let raw: String = buf[..idx].to_string();
                        buf.drain(..idx + 2);
                        let Some(frame) = wire_contract::parse_sse_frame(&raw) else {
                            continue;
                        };
                        let event = frame.event.clone();
                        if event.as_deref() == Some("progress") {
                            first_progress_at.get_or_insert_with(|| start.elapsed());
                            progress_seen += 1;
                        }
                        frames.push(frame);
                        if matches!(event.as_deref(), Some("end" | "error"))
                            || progress_seen >= max_progress
                        {
                            return (frames, first_progress_at);
                        }
                    }
                }
                Some(Err(_)) | None => break,
            }
        }
    }
    (frames, first_progress_at)
}

async fn read_sse(
    resp: axum::response::Response,
    deadline: Duration,
) -> (Vec<SseFrame>, Option<Duration>) {
    read_sse_limit(resp, deadline, usize::MAX).await
}

fn events(frames: &[SseFrame]) -> Vec<&str> {
    frames.iter().filter_map(|f| f.event.as_deref()).collect()
}

/// The `(offset, chunk)` pairs of the durable progress frames.
fn durable_progress(frames: &[SseFrame]) -> Vec<(u64, Value)> {
    frames
        .iter()
        .filter(|f| f.event.as_deref() == Some("progress"))
        .map(|f| {
            let (offset, chunk) = wire_contract::durable_progress_frame_shape(f);
            (u64::try_from(offset).expect("offset"), chunk)
        })
        .collect()
}

fn expected_tokens(range: std::ops::Range<u64>) -> Vec<(u64, Value)> {
    range.map(|i| (i, json!({"token": i}))).collect()
}

/// The longest wait for a live stream: a 1 s timer, a 5 s tick and slack.
const LIVE_DEADLINE: Duration = Duration::from_secs(20);

// ── `GET /workflows/{id}/stream` ──────────────────────────────────────────────

#[tokio::test(flavor = "multi_thread")]
async fn progress_stream_delivers_ordered_chunks_and_ends_on_terminal() {
    let fx = boot("dev");
    let exec = fx.start("progress_wf").await;
    let resp = fx.progress(exec).await;
    assert_eq!(resp.status(), StatusCode::OK, "stream must open with 200");
    fx.go(exec).await;

    let (frames, first_at) = read_sse(resp, LIVE_DEADLINE).await;
    let progress: Vec<&SseFrame> = frames
        .iter()
        .filter(|f| f.event.as_deref() == Some("progress"))
        .collect();
    assert_eq!(progress.len(), 3, "frames: {frames:#?}");
    let shaped: Vec<(u64, Value)> = progress
        .iter()
        .map(|f| wire_contract::progress_frame_shape(f))
        .collect();
    assert!(
        shaped.windows(2).all(|w| w[1].0 > w[0].0),
        "seqs strictly increase: {shaped:?}"
    );
    let chunks: Vec<Value> = shaped.into_iter().map(|(_, chunk)| chunk).collect();
    assert_eq!(
        chunks,
        vec![
            json!({"step": 1, "msg": "starting"}),
            json!({"step": 2, "msg": "working"}),
            json!({"step": 3, "msg": "done"}),
        ]
    );
    wire_contract::progress_end_frame_shape(frames.last().unwrap(), "completed");
    let first_at = first_at.expect("a first progress frame");
    assert!(
        first_at < Duration::from_secs(2),
        "time-to-first-chunk is well under a second: {first_at:?}"
    );
    fx.assert_replays(exec, progress_wf_info()).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn progress_stream_on_already_terminal_execution_closes_immediately() {
    let fx = boot("dev");
    let exec = fx.start("held_wf").await;
    fx.go(exec).await;
    fx.wait_for_state(exec, "COMPLETED").await;

    let resp = fx.progress(exec).await;
    assert_eq!(resp.status(), StatusCode::OK);
    let (frames, first_at) = read_sse(resp, Duration::from_secs(5)).await;
    assert!(first_at.is_none(), "no progress frame: {frames:#?}");
    assert_eq!(events(&frames), vec!["end"], "{frames:#?}");
    wire_contract::progress_end_frame_shape(frames.last().unwrap(), "completed");
    fx.assert_replays(exec, held_wf_info()).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn progress_stream_seq_strictly_increases_across_decision_cycles() {
    let fx = boot("dev");
    let exec = fx.start("progress_multicycle_wf").await;
    let resp = fx.progress(exec).await;
    assert_eq!(resp.status(), StatusCode::OK);
    fx.go(exec).await;

    let (frames, _) = read_sse(resp, LIVE_DEADLINE).await;
    let seqs: Vec<u64> = frames
        .iter()
        .filter(|f| f.event.as_deref() == Some("progress"))
        .map(|f| wire_contract::progress_frame_shape(f).0)
        .collect();
    assert_eq!(seqs.len(), 2, "one chunk per cycle: {frames:#?}");
    assert!(seqs[1] > seqs[0], "{seqs:?}");
    assert!(
        seqs[1] >> 24 > seqs[0] >> 24,
        "the second cycle lands in a higher epoch: {seqs:?}"
    );
    wire_contract::progress_end_frame_shape(frames.last().unwrap(), "completed");
    fx.assert_replays(exec, progress_multicycle_wf_info()).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn progress_stream_unknown_execution_returns_404() {
    let fx = boot("dev");
    let resp = fx.progress(ExecutionId::new()).await;
    assert_eq!(resp.status(), StatusCode::NOT_FOUND);
    let resp = fx.get("/workflows/not-a-uuid/stream", None).await;
    assert_eq!(resp.status(), StatusCode::BAD_REQUEST);
}

/// A chunk of an activity reaches the stream as an `activity` frame with no
/// `id:`, so it never moves the workflow `seq`.
#[tokio::test(flavor = "multi_thread")]
async fn progress_stream_sends_an_activity_chunk_as_an_activity_frame() {
    let fx = boot("dev");
    let exec = fx.start("progress_activity_wf").await;
    let resp = fx.progress(exec).await;
    assert_eq!(resp.status(), StatusCode::OK);
    fx.go(exec).await;

    let (frames, _) = read_sse(resp, LIVE_DEADLINE).await;
    let activity: Vec<&SseFrame> = frames
        .iter()
        .filter(|f| f.event.as_deref() == Some("activity"))
        .collect();
    assert_eq!(activity.len(), 1, "frames: {frames:#?}");
    let data = wire_contract::activity_frame_shape(activity[0]);
    assert_eq!(data["data"], json!({"text": "hel"}));
    assert_eq!(data["_harvest_activity"]["activity_type"], "speak");
    assert_eq!(data["_harvest_activity"]["attempt"], 1);
    let progress = frames
        .iter()
        .find(|f| f.event.as_deref() == Some("progress"))
        .expect("the workflow chunk");
    assert_eq!(wire_contract::progress_frame_shape(progress).1, json!(1));
    wire_contract::progress_end_frame_shape(frames.last().unwrap(), "completed");
    fx.assert_replays(exec, progress_activity_wf_info()).await;
}

/// The twin of `progress_stream_is_not_admin_gated`. Outside `dev`, with no
/// session, an admin route refuses the caller and the stream serves it.
#[tokio::test(flavor = "multi_thread")]
async fn progress_stream_is_not_admin_gated() {
    let fx = boot("prod");
    let exec = fx.start("held_wf").await;
    let admin = fx
        .get(&format!("/workflows/{exec}/archived-history"), None)
        .await;
    let status = admin.status();
    let body = axum::body::to_bytes(admin.into_body(), usize::MAX)
        .await
        .unwrap();
    assert_eq!(
        status,
        StatusCode::UNAUTHORIZED,
        "control: an admin read refuses an unauthenticated request: {body:?}"
    );
    for uri in [
        format!("/workflows/{exec}/stream"),
        format!("/workflows/{exec}/stream/durable"),
    ] {
        let resp = fx.get(&uri, None).await;
        assert_eq!(resp.status(), StatusCode::OK, "{uri} is not admin-gated");
    }
    fx.go(exec).await;
    fx.wait_for_state(exec, "COMPLETED").await;
    fx.assert_replays(exec, held_wf_info()).await;
}

/// The SQLite form of `progress_stream_returns_service_unavailable_when_not_configured`.
/// The in-process hub stands in for `LISTEN`, so the stream of a live run
/// needs no notification URL and never answers `503`.
#[tokio::test(flavor = "multi_thread")]
async fn progress_stream_serves_a_live_run_with_no_notification_url() {
    let fx = boot("dev");
    let exec = fx.start("held_wf").await;
    for resp in [fx.progress(exec).await, fx.durable(exec, "", None).await] {
        assert_eq!(resp.status(), StatusCode::OK);
        assert_eq!(
            resp.headers()["content-type"],
            "text/event-stream",
            "an SSE stream"
        );
    }
    fx.go(exec).await;
    fx.wait_for_state(exec, "COMPLETED").await;
    fx.assert_replays(exec, held_wf_info()).await;
}

/// The end of the driver closes the hub. Each open stream then ends with the
/// `error` frame of a dropped `LISTEN` connection.
#[tokio::test(flavor = "multi_thread")]
async fn a_driver_shutdown_ends_each_stream_with_the_error_frame() {
    let fx = boot("dev");
    let exec = fx.start("held_wf").await;
    let progress = fx.progress(exec).await;
    let durable = fx.durable(exec, "", None).await;
    assert_eq!(progress.status(), StatusCode::OK);
    assert_eq!(durable.status(), StatusCode::OK);
    let progress = tokio::spawn(read_sse(progress, LIVE_DEADLINE));
    let durable = tokio::spawn(read_sse(durable, LIVE_DEADLINE));
    tokio::time::sleep(Duration::from_millis(200)).await;

    fx.handle.shutdown().await.expect("shutdown");
    for reader in [progress, durable] {
        let (frames, _) = reader.await.expect("reader");
        assert_eq!(events(&frames), vec!["error"], "{frames:#?}");
        wire_contract::listen_closed_frame_shape(frames.last().unwrap());
    }
}

// ── `GET /workflows/{id}/stream/durable` ──────────────────────────────────────

/// A reader that disconnects and resumes with its last offset gets every
/// later chunk, with no gap and no duplicate.
#[tokio::test(flavor = "multi_thread")]
async fn durable_stream_resume_has_no_gap_and_no_duplicate() {
    let fx = boot("dev");
    let exec = fx.start("durable_stream_wf").await;

    let resp = fx.durable(exec, "", None).await;
    assert_eq!(resp.status(), StatusCode::OK);
    let (first_frames, _) = read_sse_limit(resp, LIVE_DEADLINE, 3).await;
    let first = durable_progress(&first_frames);
    assert_eq!(first, expected_tokens(0..3), "frames: {first_frames:#?}");
    let last_seen = first.last().map(|(o, _)| o.to_string()).unwrap();

    let resp = fx.durable(exec, "", Some(&last_seen)).await;
    assert_eq!(resp.status(), StatusCode::OK);
    let reader = tokio::spawn(read_sse(resp, LIVE_DEADLINE));
    assert_eq!(
        fx.state(exec).await,
        "RUNNING",
        "the reconnect hits a live run"
    );
    fx.go(exec).await;
    let (second_frames, _) = reader.await.expect("reader task");
    assert_eq!(
        durable_progress(&second_frames),
        expected_tokens(3..10),
        "the resumed reader gets every later chunk once: {second_frames:#?}"
    );
    wire_contract::progress_end_frame_shape(second_frames.last().unwrap(), "completed");
    fx.assert_replays(exec, durable_stream_wf_info()).await;
}

/// A late write can offer an offset below the cursor of a live reader. The
/// store drops it, so a fresh reader finds no chunk that the first reader
/// missed.
#[tokio::test(flavor = "multi_thread")]
async fn durable_stream_stores_no_chunk_below_a_live_readers_cursor() {
    let fx = boot("dev");
    let exec = fx.start("held_wf").await;
    let file = fx.dir.path().join("app.harvest.db");
    let chunk = |offset: i64| DurableStreamChunk {
        offset,
        chunk: json!({"token": offset}),
    };
    let append = |chunks: Vec<DurableStreamChunk>| {
        let file = file.clone();
        async move {
            tokio::task::spawn_blocking(move || {
                let conn = rusqlite::Connection::open(file).expect("open");
                autumn_harvest_sqlite::stream_chunks::append(&conn, exec, &chunks, 100)
                    .expect("append");
            })
            .await
            .expect("append task");
        }
    };
    // The first write failed to store offset 0, so a reader got offset 1.
    append(vec![chunk(1)]).await;
    let resp = fx.durable(exec, "", Some("1")).await;
    assert_eq!(resp.status(), StatusCode::OK);
    let reader = tokio::spawn(read_sse(resp, LIVE_DEADLINE));

    append(vec![chunk(0), chunk(1), chunk(2)]).await;
    fx.go(exec).await;
    let (cursor_frames, _) = reader.await.expect("reader task");
    assert_eq!(durable_progress(&cursor_frames), expected_tokens(2..3));
    wire_contract::progress_end_frame_shape(cursor_frames.last().unwrap(), "completed");

    let resp = fx.durable(exec, "", None).await;
    let (fresh_frames, _) = read_sse(resp, Duration::from_secs(10)).await;
    assert_eq!(
        durable_progress(&fresh_frames),
        expected_tokens(1..3),
        "no chunk sits below the cursor of the first reader: {fresh_frames:#?}"
    );
    fx.assert_replays(exec, held_wf_info()).await;
}

/// The hub wake delivers a live chunk before the keepalive tick. The tick
/// also reads the table, so a broken wake would only show as a delay.
#[tokio::test(flavor = "multi_thread")]
async fn durable_stream_wakes_on_the_hub_before_the_keepalive_tick() {
    let fx = boot("dev");
    let exec = fx.start("durable_stream_wf").await;
    // Read from offset 5, so each frame comes from the cycle after `go`.
    let resp = fx.durable(exec, "", Some("4")).await;
    assert_eq!(resp.status(), StatusCode::OK);
    let reader = tokio::spawn(read_sse_limit(resp, LIVE_DEADLINE, 5));
    // Let the first drain finish and the producer wait on the hub.
    tokio::time::sleep(Duration::from_millis(300)).await;

    let started = Instant::now();
    fx.go(exec).await;
    let (frames, _) = reader.await.expect("reader task");
    let elapsed = started.elapsed();
    assert_eq!(durable_progress(&frames), expected_tokens(5..10));
    // The route ticks each 5 s, so 3 s proves that the wake came first.
    assert!(
        elapsed < Duration::from_secs(3),
        "the wake must deliver the chunks, not the keepalive tick: {elapsed:?}"
    );
    fx.wait_for_state(exec, "COMPLETED").await;
    fx.assert_replays(exec, durable_stream_wf_info()).await;
}

/// After the run ends, a reader gets the stored chunks above its offset.
/// The `after` query parameter wins over `Last-Event-ID`.
#[tokio::test(flavor = "multi_thread")]
async fn durable_stream_backfills_a_terminal_run_from_any_offset() {
    let fx = boot("dev");
    let exec = fx.start("durable_stream_wf").await;
    fx.go(exec).await;
    fx.wait_for_state(exec, "COMPLETED").await;

    let resp = fx.durable(exec, "", None).await;
    let (all, _) = read_sse(resp, Duration::from_secs(10)).await;
    assert_eq!(durable_progress(&all), expected_tokens(0..10));
    wire_contract::progress_end_frame_shape(all.last().unwrap(), "completed");

    let resp = fx.durable(exec, "?after=6", Some("1")).await;
    let (tail, _) = read_sse(resp, Duration::from_secs(10)).await;
    assert_eq!(durable_progress(&tail), expected_tokens(7..10));
    wire_contract::progress_end_frame_shape(tail.last().unwrap(), "completed");
    fx.assert_replays(exec, durable_stream_wf_info()).await;
}

/// The twin of `durable_stream_reads_a_terminal_run_without_a_notification_url`.
/// SQLite has no notification URL at all, so a finished run reads at once.
#[tokio::test(flavor = "multi_thread")]
async fn durable_stream_reads_a_terminal_run_without_a_notification_url() {
    let fx = boot("dev");
    let exec = fx.start("durable_stream_wf").await;
    fx.go(exec).await;
    fx.wait_for_state(exec, "COMPLETED").await;

    let resp = fx.durable(exec, "", None).await;
    assert_eq!(resp.status(), StatusCode::OK);
    let started = Instant::now();
    let (frames, _) = read_sse(resp, Duration::from_secs(10)).await;
    assert_eq!(durable_progress(&frames), expected_tokens(0..10));
    wire_contract::progress_end_frame_shape(frames.last().unwrap(), "completed");
    assert!(
        started.elapsed() < Duration::from_secs(3),
        "a finished run waits for no tick"
    );
    fx.assert_replays(exec, durable_stream_wf_info()).await;
}

/// Back-pressure drops no durable chunk. The client reads nothing until the
/// run ends, then it gets every chunk.
#[tokio::test(flavor = "multi_thread")]
async fn durable_stream_slow_reader_receives_every_chunk() {
    let fx = boot("dev");
    let exec = fx.start("durable_burst_wf").await;
    let resp = fx.durable(exec, "", None).await;
    assert_eq!(resp.status(), StatusCode::OK);
    fx.go(exec).await;
    fx.wait_for_state(exec, "COMPLETED").await;

    let (frames, _) = read_sse(resp, Duration::from_secs(30)).await;
    assert_eq!(
        durable_progress(&frames),
        expected_tokens(0..BURST_CHUNKS),
        "a slow reader must receive every chunk, in order, once"
    );
    wire_contract::progress_end_frame_shape(frames.last().unwrap(), "completed");
    fx.assert_replays(exec, durable_burst_wf_info()).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn durable_stream_rejects_a_bad_offset_and_an_unknown_execution() {
    let fx = boot("dev");
    let exec = fx.start("durable_stream_wf").await;
    for (query, header) in [
        ("?after=-1", None),
        ("?after=x", None),
        ("", Some("abc")),
        ("", Some("-1")),
    ] {
        let resp = fx.durable(exec, query, header).await;
        assert_eq!(
            resp.status(),
            StatusCode::BAD_REQUEST,
            "query {query:?}, header {header:?}"
        );
    }
    let resp = fx.durable(ExecutionId::new(), "", None).await;
    assert_eq!(resp.status(), StatusCode::NOT_FOUND);
    let resp = fx.get("/workflows/not-a-uuid/stream/durable", None).await;
    assert_eq!(resp.status(), StatusCode::BAD_REQUEST);
    fx.go(exec).await;
    fx.wait_for_state(exec, "COMPLETED").await;
    fx.assert_replays(exec, durable_stream_wf_info()).await;
}

// ── `GET /executions/{exec_id}/events/stream` ─────────────────────────────────

/// Read event stream frames until `stream-end`, `stream-error` or `error`,
/// the end of the body, or `deadline`.
async fn read_events(resp: axum::response::Response, deadline: Duration) -> Vec<SseFrame> {
    let mut stream = resp.into_body().into_data_stream();
    let mut buf = String::new();
    let mut frames = Vec::new();
    let sleep = tokio::time::sleep(deadline);
    tokio::pin!(sleep);
    loop {
        tokio::select! {
            () = &mut sleep => return frames,
            chunk = stream.next() => match chunk {
                Some(Ok(bytes)) => {
                    buf.push_str(&String::from_utf8_lossy(&bytes));
                    while let Some(idx) = buf.find("\n\n") {
                        let raw: String = buf[..idx].to_string();
                        buf.drain(..idx + 2);
                        let Some(frame) = wire_contract::parse_sse_frame(&raw) else {
                            continue;
                        };
                        let last = matches!(
                            frame.event.as_deref(),
                            Some("stream-end" | "stream-error" | "error")
                        );
                        frames.push(frame);
                        if last {
                            return frames;
                        }
                    }
                }
                Some(Err(_)) | None => return frames,
            }
        }
    }
}

/// The `(event_id, type)` of each event frame, after its shape check.
fn event_frames(frames: &[SseFrame]) -> Vec<(i32, String)> {
    frames
        .iter()
        .filter(|f| !matches!(f.event.as_deref(), Some("stream-end" | "stream-error")))
        .map(wire_contract::event_frame_shape)
        .collect()
}

/// The JSON body of a refused stream request.
async fn json_body(resp: axum::response::Response) -> Value {
    let bytes = axum::body::to_bytes(resp.into_body(), usize::MAX)
        .await
        .unwrap();
    serde_json::from_slice(&bytes).expect("a JSON body")
}

/// A payload of the app that has the shape of a codec envelope. The
/// identity codec stores it in an identity envelope.
fn lookalike() -> Value {
    json!({
        "_harvest_codec_envelope": 1,
        "codec_id": "plain-vendor",
        "data": "cGxhaW4=",
    })
}

/// The twin of `sse_stream_emits_decoded_frames_and_writes_decode_audit_at_open`.
/// The frames carry the decoded payload, and the open writes one decode
/// audit row, as on Postgres.
#[tokio::test(flavor = "multi_thread")]
async fn sse_stream_emits_decoded_frames_and_writes_decode_audit_at_open() {
    let fx = boot_with("dev", true);
    let exec = fx.start_with("echo_wf", lookalike()).await;
    fx.wait_for_state(exec, "COMPLETED").await;

    let resp = fx.events(exec, None).await;
    assert_eq!(resp.status(), StatusCode::OK);
    let frames = read_events(resp, Duration::from_secs(10)).await;
    let (last, events) = frames.split_last().expect("frames");
    assert!(!events.is_empty(), "{frames:#?}");
    for frame in events {
        wire_contract::event_frame_shape(frame);
    }
    wire_contract::stream_end_frame_shape(last, &exec.to_string());
    let started = events
        .iter()
        .find(|f| f.event.as_deref() == Some("WorkflowStarted"))
        .expect("the start frame");
    let data: Value = serde_json::from_str(&started.data).unwrap();
    assert_eq!(data["input"], lookalike(), "a decoded frame: {data}");

    let rows = fx.audit_rows("payload.decode_read", exec).await;
    assert_eq!(rows.len(), 1, "one decode row at open: {rows:?}");
    assert_eq!(
        rows[0]["route_or_command"],
        "GET /executions/{exec_id}/events/stream"
    );
    fx.assert_replays(exec, echo_wf_info()).await;
}

/// Without the decode flag the frames carry the stored envelope, and the
/// open writes no decode row.
#[tokio::test(flavor = "multi_thread")]
async fn sse_stream_sends_the_stored_envelopes_without_the_decode_flag() {
    let fx = boot("dev");
    let exec = fx.start_with("echo_wf", lookalike()).await;
    fx.wait_for_state(exec, "COMPLETED").await;

    let frames = read_events(fx.events(exec, None).await, Duration::from_secs(10)).await;
    let started = frames
        .iter()
        .find(|f| f.event.as_deref() == Some("WorkflowStarted"))
        .expect("the start frame");
    let data: Value = serde_json::from_str(&started.data).unwrap();
    assert_eq!(
        data["input"]["_harvest_codec_envelope"]["codec_id"], "identity",
        "the stored envelope: {data}"
    );
    assert_eq!(
        fx.audit_rows("payload.decode_read", exec).await,
        Vec::<Value>::new()
    );
    fx.assert_replays(exec, echo_wf_info()).await;
}

/// The twin of `sse_stream_end_block_carries_id_execution_id_and_state`.
#[tokio::test(flavor = "multi_thread")]
async fn sse_stream_end_block_carries_id_execution_id_and_state() {
    let fx = boot("dev");
    let exec = fx.start("held_wf").await;
    fx.go(exec).await;
    fx.wait_for_state(exec, "COMPLETED").await;
    let last_event_id = fx.last_event_id(exec).await;

    let frames = read_events(fx.events(exec, None).await, Duration::from_secs(10)).await;
    let ids: Vec<i32> = event_frames(&frames).iter().map(|(id, _)| *id).collect();
    assert_eq!(ids, (0..=last_event_id).collect::<Vec<_>>(), "{frames:#?}");
    let end = frames.last().expect("frames");
    assert_eq!(end.id.as_deref(), Some(last_event_id.to_string().as_str()));
    assert_eq!(
        wire_contract::stream_end_frame_shape(end, &exec.to_string()),
        "completed"
    );
    fx.assert_replays(exec, held_wf_info()).await;
}

/// The twin of `sse_stream_end_uses_last_event_id_header_when_backfill_is_empty`.
#[tokio::test(flavor = "multi_thread")]
async fn sse_stream_end_uses_last_event_id_header_when_backfill_is_empty() {
    let fx = boot("dev");
    let exec = fx.start("held_wf").await;
    fx.go(exec).await;
    fx.wait_for_state(exec, "COMPLETED").await;
    let last_event_id = fx.last_event_id(exec).await;

    let resp = fx.events(exec, Some(&last_event_id.to_string())).await;
    assert_eq!(resp.status(), StatusCode::OK);
    let frames = read_events(resp, Duration::from_secs(10)).await;
    assert_eq!(events(&frames), vec!["stream-end"], "{frames:#?}");
    assert_eq!(
        frames[0].id.as_deref(),
        Some(last_event_id.to_string().as_str()),
        "an empty backfill echoes the client cursor"
    );
    wire_contract::stream_end_frame_shape(&frames[0], &exec.to_string());
    fx.assert_replays(exec, held_wf_info()).await;
}

/// The twin of `sse_stream_rejects_a_non_numeric_last_event_id` and of
/// `sse_stream_rejects_a_negative_last_event_id`.
#[tokio::test(flavor = "multi_thread")]
async fn sse_stream_rejects_a_non_numeric_or_negative_last_event_id() {
    let fx = boot("dev");
    let exec = fx.start("held_wf").await;
    for cursor in ["not-a-number", "-1", "-2147483648", "2147483648"] {
        let resp = fx.events(exec, Some(cursor)).await;
        assert_eq!(resp.status(), StatusCode::BAD_REQUEST, "{cursor}");
        wire_contract::invalid_last_event_id_body_shape(&json_body(resp).await);
    }
    fx.go(exec).await;
    fx.wait_for_state(exec, "COMPLETED").await;
    fx.assert_replays(exec, held_wf_info()).await;
}

/// The twin of `sse_stream_resume_after_migration_uses_the_translated_event_id_cursor`,
/// as a plain resume: one file holds a run, so no shard move happens. A
/// resumed stream sends each event after the cursor once, then follows
/// the live run on the hub.
#[tokio::test(flavor = "multi_thread")]
async fn sse_stream_resumes_after_the_last_event_id_and_follows_the_live_run() {
    let fx = boot("dev");
    let exec = fx.start("held_wf").await;
    fx.wait_for_state(exec, "RUNNING").await;

    // The event 0 is `WorkflowStarted`, so the cursor names a stored event.
    let resp = fx.events(exec, Some("0")).await;
    assert_eq!(resp.status(), StatusCode::OK);
    let reader = tokio::spawn(read_events(resp, LIVE_DEADLINE));
    // Let the backfill go out and the producer wait on the hub.
    tokio::time::sleep(Duration::from_millis(300)).await;
    let started = Instant::now();
    fx.go(exec).await;
    let frames = reader.await.expect("reader");
    // The default keepalive is 15 s, so the tick reads after 30 s.
    assert!(
        started.elapsed() < Duration::from_secs(10),
        "the hub wake delivers the live events, not the tick"
    );
    let last_event_id = fx.last_event_id(exec).await;
    let ids: Vec<i32> = event_frames(&frames).iter().map(|(id, _)| *id).collect();
    assert_eq!(ids, (1..=last_event_id).collect::<Vec<_>>(), "{frames:#?}");
    let end = frames.last().expect("frames");
    assert_eq!(
        wire_contract::stream_end_frame_shape(end, &exec.to_string()),
        "completed"
    );
    assert_eq!(end.id.as_deref(), Some(last_event_id.to_string().as_str()));
    fx.assert_replays(exec, held_wf_info()).await;
}

/// A cursor that names no stored event reads from the first event, as the
/// Postgres cursor that names no row does.
#[tokio::test(flavor = "multi_thread")]
async fn sse_stream_reads_from_the_start_for_a_cursor_past_the_history() {
    let fx = boot("dev");
    let exec = fx.start("held_wf").await;
    fx.go(exec).await;
    fx.wait_for_state(exec, "COMPLETED").await;
    let last_event_id = fx.last_event_id(exec).await;

    let frames = read_events(fx.events(exec, Some("1000")).await, Duration::from_secs(10)).await;
    let ids: Vec<i32> = event_frames(&frames).iter().map(|(id, _)| *id).collect();
    assert_eq!(ids, (0..=last_event_id).collect::<Vec<_>>(), "{frames:#?}");
    fx.assert_replays(exec, held_wf_info()).await;
}

/// A backfill over the buffer depth of 1024 answers `409`. The body names
/// the row one past the depth.
#[tokio::test(flavor = "multi_thread")]
async fn a_backfill_over_the_buffer_depth_answers_409() {
    let fx = boot("dev");
    let exec = fx.start_with("effects_wf", json!(1100)).await;
    fx.wait_for_state(exec, "COMPLETED").await;

    let resp = fx.events(exec, None).await;
    assert_eq!(resp.status(), StatusCode::CONFLICT);
    assert_eq!(
        wire_contract::slow_consumer_body_shape(&json_body(resp).await),
        1024
    );
    // A cursor within the depth reads the tail.
    let resp = fx.events(exec, Some("1000")).await;
    assert_eq!(resp.status(), StatusCode::OK);
    let frames = read_events(resp, Duration::from_secs(10)).await;
    wire_contract::stream_end_frame_shape(frames.last().unwrap(), &exec.to_string());
    fx.assert_replays(exec, effects_wf_info()).await;
}

/// A terminate writes `WorkflowCancelled`, but the stream ends with the
/// state of the run row: `TERMINATED`, not `CANCELLED`.
#[tokio::test(flavor = "multi_thread")]
async fn a_terminated_run_ends_the_stream_with_state_terminated() {
    let fx = boot("dev");
    let exec = fx.start("held_wf").await;
    fx.wait_for_state(exec, "RUNNING").await;
    let resp = fx.events(exec, None).await;
    assert_eq!(resp.status(), StatusCode::OK);
    let reader = tokio::spawn(read_events(resp, LIVE_DEADLINE));
    tokio::time::sleep(Duration::from_millis(300)).await;

    fx.handle
        .terminate(exec, "operator")
        .await
        .expect("terminate");
    let frames = reader.await.expect("reader");
    let end = frames.last().expect("frames");
    assert_eq!(
        wire_contract::stream_end_frame_shape(end, &exec.to_string()),
        "terminated",
        "{frames:#?}"
    );

    // A stream that opens on the terminated run ends the same way.
    let frames = read_events(fx.events(exec, None).await, Duration::from_secs(10)).await;
    assert_eq!(
        wire_contract::stream_end_frame_shape(frames.last().unwrap(), &exec.to_string()),
        "terminated"
    );
    fx.assert_replays(exec, held_wf_info()).await;
}

/// A redrive appends `WorkflowRedriven` after `WorkflowFailed`. The backfill
/// then holds a terminal event, but the run is live again, so the stream
/// stays open until the run ends.
#[tokio::test(flavor = "multi_thread")]
async fn workflow_redriven_clears_a_terminal_in_the_backfill() {
    let fx = boot("dev");
    let exec = fx.start("redriven_wf").await;
    fx.wait_for_state(exec, "FAILED").await;
    let conn = rusqlite::Connection::open(fx.dir.path().join("app.harvest.db")).unwrap();
    conn.execute(
        "INSERT INTO harvest_dead_letters \
           (id, original_task_id, queue_name, task_type, exec_id, activity_name, \
            input_json, error, attempts, failed_at, owner, severity, workflow_name, quota_key) \
         VALUES (?1, ?2, 'default', 'WORKFLOW', ?3, NULL, '{}', 'connection refused', 1, ?4, \
                 NULL, NULL, 'redriven_wf', NULL)",
        rusqlite::params![
            uuid::Uuid::new_v4().to_string(),
            uuid::Uuid::new_v4().to_string(),
            exec.to_string(),
            jiff::Timestamp::now().as_microsecond(),
        ],
    )
    .unwrap();
    drop(conn);
    REDRIVE_HEALED.store(true, std::sync::atomic::Ordering::SeqCst);
    let redrive = fx
        .app
        .clone()
        .oneshot(
            Request::builder()
                .method("POST")
                .uri(format!("{PREFIX}/dlq/redrive"))
                .header("host", super::token_contract::HOST)
                .header("content-type", "application/json")
                .body(Body::from(
                    json!({ "error_contains": "connection" }).to_string(),
                ))
                .unwrap(),
        )
        .await
        .expect("redrive");
    assert_eq!(redrive.status(), StatusCode::OK);
    assert_eq!(json_body(redrive).await["redriven"], 1);
    fx.wait_for_state(exec, "RUNNING").await;

    let resp = fx.events(exec, None).await;
    assert_eq!(resp.status(), StatusCode::OK);
    let reader = tokio::spawn(read_events(resp, LIVE_DEADLINE));
    tokio::time::sleep(Duration::from_millis(500)).await;
    assert!(
        !reader.is_finished(),
        "a redriven run keeps its stream open"
    );
    fx.go(exec).await;
    let frames = reader.await.expect("reader");
    let types: Vec<String> = event_frames(&frames).into_iter().map(|(_, t)| t).collect();
    assert!(
        types.iter().any(|t| t == "WorkflowFailed")
            && types.iter().any(|t| t == "WorkflowRedriven"),
        "{types:?}"
    );
    assert_eq!(
        wire_contract::stream_end_frame_shape(frames.last().unwrap(), &exec.to_string()),
        "completed"
    );
    fx.assert_replays(exec, redriven_wf_info()).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn sse_stream_unknown_execution_returns_404() {
    let fx = boot("dev");
    let resp = fx.events(ExecutionId::new(), None).await;
    assert_eq!(resp.status(), StatusCode::NOT_FOUND);
    let resp = fx.get("/executions/not-a-uuid/events/stream", None).await;
    assert_eq!(resp.status(), StatusCode::BAD_REQUEST);
}

/// The SQLite form of `sse_stream_returns_service_unavailable_when_not_configured`.
/// The in-process hub stands in for `LISTEN`, so the stream of a live run
/// needs no notification URL and never answers `503`.
#[tokio::test(flavor = "multi_thread")]
async fn sse_stream_serves_a_live_run_with_no_notification_url() {
    let fx = boot("dev");
    let exec = fx.start("held_wf").await;
    let resp = fx.events(exec, None).await;
    assert_eq!(resp.status(), StatusCode::OK);
    assert_eq!(resp.headers()["content-type"], "text/event-stream");
    fx.go(exec).await;
    fx.wait_for_state(exec, "COMPLETED").await;
    fx.assert_replays(exec, held_wf_info()).await;
}

/// The stream is admin-gated, as on Postgres. Outside `dev`, a request
/// with no session is `401`.
#[tokio::test(flavor = "multi_thread")]
async fn sse_stream_is_admin_gated() {
    let fx = boot("prod");
    let exec = fx.start("held_wf").await;
    let resp = fx.events(exec, None).await;
    assert_eq!(resp.status(), StatusCode::UNAUTHORIZED);
    fx.go(exec).await;
    fx.wait_for_state(exec, "COMPLETED").await;
    fx.assert_replays(exec, held_wf_info()).await;
}

/// The open and the close of a stream each write one audit row, as on
/// Postgres. The close row comes when the producer ends.
#[tokio::test(flavor = "multi_thread")]
async fn sse_stream_audits_its_open_and_its_close() {
    let fx = boot("dev");
    let exec = fx.start("held_wf").await;
    fx.go(exec).await;
    fx.wait_for_state(exec, "COMPLETED").await;
    let frames = read_events(fx.events(exec, None).await, Duration::from_secs(10)).await;
    wire_contract::stream_end_frame_shape(frames.last().unwrap(), &exec.to_string());

    let deadline = Instant::now() + Duration::from_secs(10);
    loop {
        let open = fx.audit_rows("execution.stream.open", exec).await;
        let close = fx.audit_rows("execution.stream.close", exec).await;
        if open.len() == 1 && close.len() == 1 {
            for row in [&open[0], &close[0]] {
                assert_eq!(
                    row["route_or_command"],
                    "GET /executions/{exec_id}/events/stream"
                );
                assert_eq!(row["status"], "succeeded");
                assert_eq!(row["shard_id"], 0);
            }
            break;
        }
        assert!(Instant::now() < deadline, "open {open:?}, close {close:?}");
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    assert_eq!(
        fx.audit_rows("payload.decode_read", exec).await,
        Vec::<Value>::new()
    );
    fx.assert_replays(exec, held_wf_info()).await;
}

// ── `GET /workflows/changes/stream` ───────────────────────────────────────────

/// The longest wait for a `changed` frame that must come.
const CHANGE_DEADLINE: Duration = Duration::from_secs(10);

/// A quiet time longer than the gap between two `changed` frames. A change
/// that a frame has not counted yet shows within it.
const CHANGE_QUIET: Duration = Duration::from_millis(1500);

/// The frames of one open change stream, read one at a time.
struct ChangeReader {
    stream: axum::body::BodyDataStream,
    buf: String,
}

impl ChangeReader {
    fn new(resp: axum::response::Response) -> Self {
        assert_eq!(resp.status(), StatusCode::OK);
        assert_eq!(resp.headers()["content-type"], "text/event-stream");
        Self {
            stream: resp.into_body().into_data_stream(),
            buf: String::new(),
        }
    }

    /// The next frame, or `None` at the end of the body or of `wait`.
    async fn next(&mut self, wait: Duration) -> Option<SseFrame> {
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
    async fn changed(&mut self) -> u64 {
        let frame = self
            .next(CHANGE_DEADLINE)
            .await
            .expect("a changed frame comes");
        wire_contract::changed_frame_shape(&frame)
    }

    /// Read until no frame comes for [`CHANGE_QUIET`].
    async fn settle(&mut self) {
        while let Some(frame) = self.next(CHANGE_QUIET).await {
            wire_contract::changed_frame_shape(&frame);
        }
    }
}

/// The twin of `change_stream_sends_changed_after_an_event`. A frame names
/// no run and holds no payload.
#[tokio::test(flavor = "multi_thread")]
async fn change_stream_sends_changed_after_an_event() {
    let fx = boot("dev");
    let mut reader = ChangeReader::new(fx.changes().await);
    let exec = fx
        .start_with("echo_wf", json!({"secret": "TimerFired"}))
        .await;
    let frame = reader
        .next(CHANGE_DEADLINE)
        .await
        .expect("a changed frame after the start");
    wire_contract::changed_frame_shape(&frame);
    assert!(!frame.data.contains(&exec.to_string()), "{frame:?}");
    assert!(!frame.data.contains("TimerFired"), "{frame:?}");
    fx.wait_for_state(exec, "COMPLETED").await;
    fx.assert_replays(exec, echo_wf_info()).await;
}

/// The twin of `change_stream_needs_admin_and_a_notification_url`. The
/// route is admin-gated. The in-process hub stands in for `LISTEN`, so the
/// stream needs no notification URL and never answers `503`.
#[tokio::test(flavor = "multi_thread")]
async fn change_stream_needs_admin_and_no_notification_url() {
    let prod = boot("prod");
    assert_eq!(prod.changes().await.status(), StatusCode::UNAUTHORIZED);

    let dev = boot("dev");
    let resp = dev.changes().await;
    assert_eq!(resp.status(), StatusCode::OK);
    assert_eq!(resp.headers()["content-type"], "text/event-stream");
}

/// The twin of `change_stream_ends_with_stream_error_when_a_listener_closes`.
/// A stopped driver closes the hub, as a dropped `LISTEN` connection does.
#[tokio::test(flavor = "multi_thread")]
async fn change_stream_ends_with_stream_error_when_the_driver_stops() {
    let fx = boot("dev");
    let mut reader = ChangeReader::new(fx.changes().await);
    tokio::time::sleep(Duration::from_millis(200)).await;
    fx.handle.shutdown().await.expect("shutdown");
    let frame = reader
        .next(CHANGE_DEADLINE)
        .await
        .expect("a stream-error frame after the driver stops");
    wire_contract::change_stream_error_shape(&frame);
    assert!(
        reader.next(CHANGE_QUIET).await.is_none(),
        "the stream ends after its error frame"
    );
}

/// The twin of `change_stream_signals_a_triage_update`. A triage update
/// appends no event, but `owner` is a list filter.
#[tokio::test(flavor = "multi_thread")]
async fn change_stream_signals_a_triage_update() {
    let fx = boot("dev");
    let exec = fx.start("held_wf").await;
    fx.wait_for_state(exec, "RUNNING").await;
    let mut reader = ChangeReader::new(fx.changes().await);
    reader.settle().await;
    let before = fx.handle.history(exec).await.expect("history").len();

    fx.triage(exec, "alice").await;
    reader.changed().await;
    assert_eq!(
        fx.handle.history(exec).await.expect("history").len(),
        before,
        "a triage update appends no event"
    );
    fx.go(exec).await;
    fx.wait_for_state(exec, "COMPLETED").await;
    fx.assert_replays(exec, held_wf_info()).await;
}

/// The twin of `change_stream_signals_a_search_attribute_update`. The run
/// upserts its search attributes, then parks on a signal wait.
#[tokio::test(flavor = "multi_thread")]
async fn change_stream_signals_a_search_attribute_update() {
    let fx = boot("dev");
    let mut reader = ChangeReader::new(fx.changes().await);
    let exec = fx.start("attrs_wf").await;
    reader.changed().await;
    let attrs = fx
        .handle
        .describe(exec)
        .await
        .expect("describe")
        .summary
        .search_attributes
        .into_value()
        .unwrap_or_default();
    assert_eq!(attrs.get("phase"), Some(&json!("blocked")));
    fx.go(exec).await;
    fx.wait_for_state(exec, "COMPLETED").await;
    fx.assert_replays(exec, attrs_wf_info()).await;
}

/// Changes within the gap after a frame join into the next frame. Each run
/// that a write changed counts one notification, as one Postgres `NOTIFY`.
#[tokio::test(flavor = "multi_thread")]
async fn two_changes_within_a_second_join_into_one_frame() {
    let fx = boot("dev");
    let (a, b) = (fx.start("held_wf").await, fx.start("held_wf").await);
    fx.wait_for_state(a, "RUNNING").await;
    fx.wait_for_state(b, "RUNNING").await;
    let mut reader = ChangeReader::new(fx.changes().await);
    reader.settle().await;

    fx.triage(a, "alice").await;
    assert_eq!(reader.changed().await, 1);
    fx.triage(b, "bob").await;
    fx.triage(a, "carol").await;
    assert_eq!(reader.changed().await, 2, "two changes join into one frame");
    assert!(
        reader.next(CHANGE_QUIET).await.is_none(),
        "no change is left"
    );

    for exec in [a, b] {
        fx.go(exec).await;
        fx.wait_for_state(exec, "COMPLETED").await;
        fx.assert_replays(exec, held_wf_info()).await;
    }
}
