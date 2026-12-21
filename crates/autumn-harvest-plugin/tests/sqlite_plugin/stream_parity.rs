//! `GET /workflows/{id}/stream` and `GET /workflows/{id}/stream/durable` on
//! the SQLite plugin.
//!
//! Each test mirrors a test of `progress_stream_integration.rs` or
//! `sse_stream_tests.rs`. Both suites call the frame checks of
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
    let dir = tempfile::tempdir().unwrap();
    let plugin = HarvestPlugin::new()
        .workflows(workflows![
            progress_wf,
            progress_multicycle_wf,
            progress_activity_wf,
            durable_stream_wf,
            durable_burst_wf,
            held_wf
        ])
        .activities(activities![speak])
        .api(PREFIX);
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
        self.handle
            .start(workflow, json!({"ok": true}), StartOptions::new())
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
