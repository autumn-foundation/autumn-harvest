//! Completion callbacks on the `SQLite` backend.
//!
//! The terminal transaction of a run writes one delivery row for each
//! target whose filter matches its state, as on Postgres. A row waits in
//! `harvest_completion_deliveries` for the delivery pump.
//!
//! These tests mirror the enqueue tests of `completion_callback_tests.rs`
//! of the core crate. They also pin the per-run targets of a retry, a
//! continue-as-new, a reset, a fork and a rerun. They pin the merge of the
//! targets of a held start too. Each history here replays on the core
//! `WorkflowReplayer`.

// The `#[workflow]` macro references its input param through expansion.
#![allow(clippy::used_underscore_binding)]
// A `#[workflow]` must be `async`, even with no `.await`.
#![allow(clippy::unused_async)]

use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicI64, AtomicU32, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use autumn_harvest::completion_callback::{
    CallbackRuntimeConfig, CallbackSecret, CallbackTarget, CompletionCallbackDeliverer,
    DeliverFuture, DeliveryAttempt, EventFilter, HostAllowlist, SsrfPolicy,
};
use autumn_harvest::completion_trigger::TerminalState;
use autumn_harvest::event::ForkEffects;
use autumn_harvest::fork_plan::WorkflowForkRequest;
use autumn_harvest::payload_codec::{CodecError, PayloadCodec, PayloadCodecs};
use autumn_harvest::policy::{JitterPolicy, RetryPolicy};
use autumn_harvest::prelude::*;
use autumn_harvest::reset_plan::{ResetSignalReapplyPolicy, WorkflowResetRequest};
use autumn_harvest::testing::{ReplayStatus, WorkflowReplayer};
use autumn_harvest_sqlite::{
    ActivitySpec, Admission, ExecutionId, RunState, SqliteRerunRequest, SqliteRuntime, StartOptions,
};
use jiff::Timestamp;
use serde_json::{Value, json};

/// 2026-01-01T00:00:00Z in epoch milliseconds.
const T0: i64 = 1_767_225_600_000;

/// The allowlisted host of the targets in this file.
const HOST: &str = "api.example.com";

// ── Workflows ───────────────────────────────────────────────────────────────

/// Waits for `go` when `input.wait` is true. Fails with `input.error` when
/// that is a string. Continues as new once when `input.continue` is true.
/// Otherwise it returns its input.
#[workflow]
async fn cb_order(ctx: &WorkflowContext, input: Value) -> Result<Value, String> {
    if input["wait"] == json!(true) {
        ctx.wait_for_signal("go").await.map_err(|e| e.to_string())?;
    }
    if let Some(error) = input["error"].as_str() {
        return Err(error.to_string());
    }
    if input["continue"] == json!(true) {
        ctx.continue_as_new(json!({ "continued": true }))
            .await
            .map_err(|e| e.to_string())?;
        unreachable!("continue_as_new does not resolve");
    }
    Ok(input)
}

/// Fails its first attempt. Its retry returns the attempt number.
#[workflow(retry = no_jitter(2))]
async fn cb_flaky(ctx: &WorkflowContext, _input: Value) -> Result<Value, String> {
    let attempt = ctx
        .execute_activity_raw("cb_attempt", json!(null), "default")
        .await
        .map_err(|e| e.to_string())?;
    if attempt == json!(1) {
        return Err("first attempt fails".to_string());
    }
    Ok(attempt)
}

/// A debounced start on `input.k`.
#[workflow(debounce(key = "input.k", window = "2s"))]
async fn cb_debounced(_ctx: &WorkflowContext, input: Value) -> Result<Value, String> {
    Ok(input)
}

/// A batched start on `input.k`. Two items flush the batch.
#[workflow(batch(key = "input.k", max_size = 2, max_wait = "10s"))]
async fn cb_batched(_ctx: &WorkflowContext, input: Value) -> Result<Value, String> {
    Ok(input)
}

const fn no_jitter(max_attempts: u32) -> RetryPolicy {
    RetryPolicy {
        max_attempts,
        initial_interval: Duration::ZERO,
        backoff_coefficient: 1.0,
        max_interval: Duration::ZERO,
        non_retryable_errors: Vec::new(),
        jitter: JitterPolicy::None,
    }
}

fn infos() -> Vec<WorkflowInfo> {
    vec![
        cb_order_info(),
        cb_flaky_info(),
        cb_debounced_info(),
        cb_batched_info(),
    ]
}

// ── Callback config ─────────────────────────────────────────────────────────

/// A deliverer that this file never calls. The pump is not part of it.
struct Unused;

impl CompletionCallbackDeliverer for Unused {
    fn deliver<'a>(
        &'a self,
        _target_url: &'a str,
        _body: &'a [u8],
        _headers: &'a [(&'static str, String)],
    ) -> DeliverFuture<'a> {
        Box::pin(async { DeliveryAttempt::transport_error("unused".to_string()) })
    }
}

/// A config that allows `allow`, with `defaults` as its default targets.
fn config(allow: HostAllowlist, defaults: Vec<CallbackTarget>) -> Arc<CallbackRuntimeConfig> {
    Arc::new(CallbackRuntimeConfig {
        deliverer: Arc::new(Unused),
        secret: CallbackSecret::new(b"test-secret".to_vec()),
        ssrf_policy: SsrfPolicy::new(allow),
        default_targets: defaults,
        retry_policy: RetryPolicy::exponential(3, Duration::from_secs(1)),
    })
}

fn allowed() -> HostAllowlist {
    HostAllowlist::new().with_pattern(HOST)
}

/// The per-run targets `(path, filter)` as the JSON of a start request.
fn targets(list: &[(&str, &str)]) -> Value {
    Value::Array(
        list.iter()
            .map(|(path, filter)| {
                json!({ "url": format!("https://{HOST}/{path}"), "filter": { "type": filter } })
            })
            .collect(),
    )
}

// ── Fixture ─────────────────────────────────────────────────────────────────

/// A runtime on a file with a clock and an allowlisted callback config.
struct Fixture {
    _dir: tempfile::TempDir,
    path: PathBuf,
    clock: Arc<AtomicI64>,
    rt: SqliteRuntime,
}

/// One stored delivery row.
#[derive(Debug)]
struct Delivery {
    callback_index: i64,
    target_url: String,
    state: String,
    terminal_state: String,
    payload: String,
    event_filter: Value,
    attempt: i64,
    max_attempts: i64,
    retry_policy: Value,
    next_attempt_at: i64,
}

impl Fixture {
    fn new() -> Self {
        Self::with_config(Some(config(allowed(), Vec::new())))
    }

    fn with_config(callbacks: Option<Arc<CallbackRuntimeConfig>>) -> Self {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("h.db");
        let mut rt = SqliteRuntime::open(&path).unwrap();
        for info in infos() {
            rt.register_workflow(&info);
        }
        let attempts = Arc::new(AtomicU32::new(0));
        rt.register_activity_raw(
            "cb_attempt",
            ActivitySpec::new(1, move |_| {
                Ok(json!(attempts.fetch_add(1, Ordering::SeqCst) + 1))
            }),
        );
        rt.set_completion_callback_config(callbacks);
        let clock = Arc::new(AtomicI64::new(T0));
        let read = clock.clone();
        rt.set_clock(move || Timestamp::from_millisecond(read.load(Ordering::SeqCst)).unwrap());
        Self {
            _dir: dir,
            path,
            clock,
            rt,
        }
    }

    fn raw(&self) -> rusqlite::Connection {
        raw(&self.path)
    }

    /// Start `name` with `input` and the per-run `callbacks`, then drive it
    /// until it blocks.
    async fn run(
        &mut self,
        name: &str,
        input: Value,
        callbacks: Option<Value>,
    ) -> (ExecutionId, RunState) {
        let options = StartOptions {
            completion_callbacks: callbacks,
            ..StartOptions::default()
        };
        let exec = self
            .rt
            .start_workflow_with_options(name, input, options)
            .unwrap()
            .exec_id;
        let state = self.rt.run_until_blocked(exec).await.unwrap();
        (exec, state)
    }

    /// The delivery rows of `exec`, in `callback_index` order.
    fn deliveries(&self, exec: ExecutionId) -> Vec<Delivery> {
        let conn = self.raw();
        let mut stmt = conn
            .prepare(
                "SELECT callback_index, target_url, state, terminal_state, payload, \
                 event_filter, attempt, max_attempts, retry_policy, next_attempt_at \
                 FROM harvest_completion_deliveries WHERE exec_id = ?1 \
                 ORDER BY callback_index",
            )
            .unwrap();
        stmt.query_map([exec.to_string()], |r| {
            Ok(Delivery {
                callback_index: r.get(0)?,
                target_url: r.get(1)?,
                state: r.get(2)?,
                terminal_state: r.get(3)?,
                payload: r.get(4)?,
                event_filter: serde_json::from_str(&r.get::<_, String>(5)?).unwrap(),
                attempt: r.get(6)?,
                max_attempts: r.get(7)?,
                retry_policy: serde_json::from_str(&r.get::<_, String>(8)?).unwrap(),
                next_attempt_at: r.get(9)?,
            })
        })
        .unwrap()
        .collect::<Result<_, _>>()
        .unwrap()
    }

    /// The URLs of the delivery rows of `exec`.
    fn urls(&self, exec: ExecutionId) -> Vec<String> {
        self.deliveries(exec)
            .into_iter()
            .map(|row| row.target_url)
            .collect()
    }

    /// The stored per-run targets of `exec`.
    fn stored_targets(&self, exec: ExecutionId) -> Option<Value> {
        self.raw()
            .query_row(
                "SELECT completion_callbacks FROM harvest_executions WHERE exec_id = ?1",
                [exec.to_string()],
                |r| r.get::<_, Option<String>>(0),
            )
            .unwrap()
            .map(|text| serde_json::from_str(&text).unwrap())
    }

    /// Store `text` as the per-run targets of `exec`.
    fn store_targets(&self, exec: ExecutionId, text: &str) {
        self.raw()
            .execute(
                "UPDATE harvest_executions SET completion_callbacks = ?1 WHERE exec_id = ?2",
                [text, &exec.to_string()],
            )
            .unwrap();
    }

    /// Check that the history of `exec` replays on the core engine. The
    /// future holds no borrow of the fixture, so it is `Send`.
    fn assert_replays(&self, exec: ExecutionId) -> impl Future<Output = ()> + Send + use<> {
        let name = self
            .rt
            .describe(exec)
            .unwrap()
            .summary
            .workflow_name
            .value()
            .expect("a stored type")
            .clone();
        let info = infos()
            .into_iter()
            .find(|info| info.name == name.as_str())
            .expect("an info for the type");
        let history = self.rt.load_history(exec).unwrap();
        async move {
            let report = WorkflowReplayer::new()
                .register(vec![info])
                .replay_from_events(history)
                .await;
            assert!(
                matches!(report.status, ReplayStatus::ReplaySucceeded),
                "the history must replay on the core engine:\n{report}"
            );
        }
    }
}

fn raw(path: &Path) -> rusqlite::Connection {
    let conn = rusqlite::Connection::open(path).unwrap();
    conn.busy_timeout(Duration::from_secs(5)).unwrap();
    conn
}

fn url(path: &str) -> String {
    format!("https://{HOST}/{path}")
}

/// Collect each `WARN` line that the current thread logs while the guard
/// lives.
#[derive(Clone, Default)]
struct Warnings(Arc<Mutex<Vec<u8>>>);

impl std::io::Write for Warnings {
    fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
        self.0.lock().unwrap().extend_from_slice(buf);
        Ok(buf.len())
    }

    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

impl<'a> tracing_subscriber::fmt::MakeWriter<'a> for Warnings {
    type Writer = Self;

    fn make_writer(&'a self) -> Self {
        self.clone()
    }
}

impl Warnings {
    fn capture() -> (Self, tracing::subscriber::DefaultGuard) {
        let warnings = Self::default();
        let subscriber = tracing_subscriber::fmt()
            .with_writer(warnings.clone())
            .with_max_level(tracing::Level::WARN)
            .with_ansi(false)
            .finish();
        let guard = tracing::subscriber::set_default(subscriber);
        (warnings, guard)
    }

    fn text(&self) -> String {
        String::from_utf8(self.0.lock().unwrap().clone()).unwrap()
    }
}

// ── The core twins ──────────────────────────────────────────────────────────

/// Mirrors `enqueue_on_completion_creates_one_row_per_matching_target`.
#[tokio::test]
async fn enqueue_on_completion_creates_one_row_per_matching_target() {
    let mut f = Fixture::new();
    let callbacks = targets(&[("hook", "AnyTerminal"), ("other", "CompletedOnly")]);
    let (exec, state) = f
        .run("cb_order", json!({ "refunded": true }), Some(callbacks))
        .await;
    assert!(matches!(state, RunState::Completed(_)), "{state:?}");

    let rows = f.deliveries(exec);
    assert_eq!(rows.len(), 2, "both targets match Completed: {rows:?}");
    assert_eq!(rows[0].state, "PENDING");
    assert_eq!(rows[0].target_url, url("hook"));
    assert_eq!(rows[1].state, "PENDING");
    assert_eq!(rows[1].target_url, url("other"));
    f.assert_replays(exec).await;
}

/// Mirrors
/// `enqueue_redacts_a_credential_bearing_target_that_fails_live_ssrf_revalidation`.
#[tokio::test]
async fn enqueue_redacts_a_credential_bearing_target_that_fails_live_ssrf_revalidation() {
    // An empty allowlist refuses every host at the terminal.
    let mut f = Fixture::with_config(Some(config(HostAllowlist::new(), Vec::new())));
    let callbacks = json!([{
        "url": "https://evil.com/hook?token=s3cr3t",
        "filter": { "type": "AnyTerminal" }
    }]);
    let (warnings, guard) = Warnings::capture();
    let (exec, state) = f
        .run("cb_order", json!({ "refunded": true }), Some(callbacks))
        .await;
    drop(guard);
    assert!(matches!(state, RunState::Completed(_)), "{state:?}");

    assert!(
        f.deliveries(exec).is_empty(),
        "a refused target writes no delivery row"
    );
    let logged = warnings.text();
    assert!(logged.contains("evil.com"), "the warning names the host");
    assert!(
        !logged.contains("s3cr3t"),
        "the warning never holds the query: {logged}"
    );
    f.assert_replays(exec).await;
}

/// Mirrors `enqueue_skips_targets_whose_filter_does_not_match`.
#[tokio::test]
async fn enqueue_skips_targets_whose_filter_does_not_match() {
    let mut f = Fixture::new();
    let (exec, state) = f
        .run(
            "cb_order",
            json!({ "error": "card declined" }),
            Some(targets(&[("hook", "CompletedOnly")])),
        )
        .await;
    assert!(matches!(state, RunState::Failed(_)), "{state:?}");
    assert!(f.deliveries(exec).is_empty(), "CompletedOnly skips Failed");
    f.assert_replays(exec).await;
}

/// Mirrors `enqueue_is_idempotent_on_re_evaluation`.
#[tokio::test]
async fn enqueue_is_idempotent_on_re_evaluation() {
    let mut f = Fixture::new();
    let (exec, _) = f
        .run(
            "cb_order",
            json!({}),
            Some(targets(&[("hook", "AnyTerminal")])),
        )
        .await;
    f.rt.evaluate_completion_triggers(exec, TerminalState::Completed)
        .unwrap();
    f.rt.evaluate_completion_triggers(exec, TerminalState::Completed)
        .unwrap();
    assert_eq!(f.deliveries(exec).len(), 1, "no second row");
    f.assert_replays(exec).await;
}

/// Mirrors `no_targets_configured_enqueues_nothing`.
#[tokio::test]
async fn no_targets_configured_enqueues_nothing() {
    let mut f = Fixture::new();
    let (exec, _) = f.run("cb_order", json!({}), None).await;
    assert!(f.deliveries(exec).is_empty());
    assert_eq!(f.stored_targets(exec), None);
    f.assert_replays(exec).await;
}

// ── More of the Postgres rules ──────────────────────────────────────────────

/// A runtime with no config is callback-inert, as a Postgres process with no
/// `GLOBAL_CALLBACK_CONFIG`. The start still stores the targets.
#[tokio::test]
async fn a_runtime_with_no_config_enqueues_nothing() {
    let mut f = Fixture::with_config(None);
    let callbacks = targets(&[("hook", "AnyTerminal")]);
    let (exec, _) = f.run("cb_order", json!({}), Some(callbacks.clone())).await;
    assert!(f.deliveries(exec).is_empty());
    assert_eq!(f.stored_targets(exec), Some(callbacks));
}

/// The defaults of the config join the per-run targets. A duplicate
/// `(url, filter)` pair gets one row, and the index stays the union index.
#[tokio::test]
async fn the_default_targets_join_the_per_run_targets() {
    let defaults = vec![
        CallbackTarget::new(url("hook"), EventFilter::AnyTerminal),
        CallbackTarget::new(url("audit"), EventFilter::AnyTerminal),
    ];
    let mut f = Fixture::with_config(Some(config(allowed(), defaults)));
    let (exec, _) = f
        .run(
            "cb_order",
            json!({}),
            Some(targets(&[
                ("hook", "AnyTerminal"),
                ("own", "CompletedOnly"),
            ])),
        )
        .await;
    let rows = f.deliveries(exec);
    let pairs: Vec<(i64, String)> = rows
        .iter()
        .map(|row| (row.callback_index, row.target_url.clone()))
        .collect();
    assert_eq!(
        pairs,
        vec![(0, url("hook")), (1, url("own")), (2, url("audit"))]
    );

    let (plain, _) = f.run("cb_order", json!({}), None).await;
    assert_eq!(f.urls(plain), vec![url("hook"), url("audit")]);
}

/// A row holds the Postgres envelope, the frozen retry policy and its
/// first due time.
#[tokio::test]
async fn a_row_holds_the_envelope_and_the_frozen_retry_policy() {
    let mut f = Fixture::new();
    let (exec, _) = f
        .run(
            "cb_order",
            json!({ "refunded": true }),
            Some(targets(&[("hook", "AnyTerminal")])),
        )
        .await;
    let rows = f.deliveries(exec);
    let [row] = rows.as_slice() else {
        panic!("one row: {rows:?}");
    };
    assert_eq!(row.terminal_state, "COMPLETED");
    assert_eq!(row.event_filter, json!({ "type": "AnyTerminal" }));
    assert_eq!(row.attempt, 0);
    assert_eq!(row.max_attempts, 3);
    assert_eq!(
        row.retry_policy,
        serde_json::to_value(RetryPolicy::exponential(3, Duration::from_secs(1))).unwrap()
    );
    assert_eq!(row.next_attempt_at, T0, "due at the terminal, in ms");
    let envelope: Value = serde_json::from_str(&row.payload).unwrap();
    assert_eq!(envelope["execution_id"], json!(exec.to_string()));
    assert_eq!(envelope["workflow_name"], json!("cb_order"));
    assert_eq!(envelope["state"], json!("COMPLETED"));
    assert_eq!(envelope["result"], json!({ "refunded": true }));
    assert!(envelope.get("error").is_none());
    assert!(envelope["delivery_id"].is_string());
    assert!(envelope["completed_at"].is_string());
}

/// A failed run sends its error, not a result.
#[tokio::test]
async fn a_failed_run_sends_its_error() {
    let mut f = Fixture::new();
    let (exec, _) = f
        .run(
            "cb_order",
            json!({ "error": "card declined" }),
            Some(targets(&[("hook", "AnyTerminal")])),
        )
        .await;
    let rows = f.deliveries(exec);
    assert_eq!(rows.len(), 1, "{rows:?}");
    assert_eq!(rows[0].terminal_state, "FAILED");
    let envelope: Value = serde_json::from_str(&rows[0].payload).unwrap();
    assert!(envelope.get("result").is_none());
    assert!(
        envelope["error"]
            .as_str()
            .is_some_and(|error| error.contains("card declined")),
        "{envelope}"
    );
    f.assert_replays(exec).await;
}

/// A terminate writes a `TERMINATED` row, as each terminal path does.
#[tokio::test]
async fn a_terminate_enqueues_a_terminated_delivery() {
    let mut f = Fixture::new();
    let (exec, _) = f
        .run(
            "cb_order",
            json!({ "wait": true }),
            Some(targets(&[
                ("hook", "AnyTerminal"),
                ("done", "CompletedOnly"),
            ])),
        )
        .await;
    assert!(f.deliveries(exec).is_empty(), "a live run has no row");
    f.rt.terminate(exec, "ops").unwrap();
    let rows = f.deliveries(exec);
    assert_eq!(rows.len(), 1, "{rows:?}");
    assert_eq!(rows[0].terminal_state, "TERMINATED");
    assert_eq!(rows[0].target_url, url("hook"));
    f.assert_replays(exec).await;
}

/// The payload takes the column form of the runtime codec, as the Postgres
/// row does.
#[tokio::test]
async fn the_payload_takes_the_column_form_of_the_codec() {
    #[derive(Debug)]
    struct Reverse;

    impl PayloadCodec for Reverse {
        fn codec_id(&self) -> &'static str {
            "reverse"
        }

        fn encode(&self, raw: &[u8]) -> Result<Vec<u8>, CodecError> {
            Ok(raw.iter().rev().copied().collect())
        }

        fn decode(&self, encoded: &[u8]) -> Result<Vec<u8>, CodecError> {
            Ok(encoded.iter().rev().copied().collect())
        }
    }

    let mut f = Fixture::new();
    let mut codecs = PayloadCodecs::default();
    codecs.set_default(Arc::new(Reverse));
    codecs.set_column_encoding(true);
    f.rt.set_payload_codecs(codecs.clone()).unwrap();
    let (exec, _) = f
        .run(
            "cb_order",
            json!({ "secret": "plain-text" }),
            Some(targets(&[("hook", "AnyTerminal")])),
        )
        .await;
    let rows = f.deliveries(exec);
    assert_eq!(rows.len(), 1, "{rows:?}");
    assert!(
        !rows[0].payload.contains("plain-text"),
        "the column holds no plaintext: {}",
        rows[0].payload
    );
    let stored: Value = serde_json::from_str(&rows[0].payload).unwrap();
    let envelope = codecs.decode_column(&stored).unwrap();
    assert_eq!(envelope["result"], json!({ "secret": "plain-text" }));
}

/// A stored value that does not decode delivers nothing, and says so. The
/// warning never holds the value. Postgres logs the same warning.
#[tokio::test]
async fn a_stored_value_that_does_not_parse_logs_a_warning() {
    let mut f = Fixture::new();
    for stored in [
        "not json https://api.example.com/x?token=s3cr3t",
        r#"{"url":"https://api.example.com/x?token=s3cr3t"}"#,
    ] {
        let (exec, _) = f.run("cb_order", json!({ "wait": true }), None).await;
        f.store_targets(exec, stored);
        let (warnings, guard) = Warnings::capture();
        f.rt.send_signal(exec, "go", json!(null)).unwrap();
        let state = f.rt.run_until_blocked(exec).await.unwrap();
        drop(guard);
        assert!(matches!(state, RunState::Completed(_)), "{state:?}");
        assert!(f.deliveries(exec).is_empty());
        let logged = warnings.text();
        assert!(
            logged.contains("completion_callbacks") && logged.contains(&exec.to_string()),
            "the warning names the column and the run: {logged}"
        );
        assert!(!logged.contains("s3cr3t"), "no stored value: {logged}");
        f.assert_replays(exec).await;
    }
}

// ── The copies of the targets ───────────────────────────────────────────────

/// A recorded fork keeps the targets of its source and sends nothing. A
/// live fork sends them, as on Postgres.
#[tokio::test]
async fn a_recorded_fork_enqueues_no_delivery() {
    let mut f = Fixture::new();
    let callbacks = targets(&[("hook", "AnyTerminal")]);
    let (source, _) = f.run("cb_order", json!({}), Some(callbacks.clone())).await;
    assert_eq!(f.deliveries(source).len(), 1);

    for (effects, rows) in [(ForkEffects::Recorded, 0), (ForkEffects::Live, 1)] {
        let fork =
            f.rt.fork(
                source,
                WorkflowForkRequest {
                    reason: "what-if".to_string(),
                    effects,
                    ..WorkflowForkRequest::default()
                },
            )
            .unwrap();
        let exec = fork.new_exec_id;
        assert_eq!(f.stored_targets(exec), Some(callbacks.clone()));
        let state = f.rt.run_until_blocked(exec).await.unwrap();
        assert!(matches!(state, RunState::Completed(_)), "{state:?}");
        assert_eq!(f.deliveries(exec).len(), rows, "{effects:?}");
        f.assert_replays(exec).await;
    }
}

/// A workflow retry keeps the targets. The failed attempt sends nothing,
/// and the last attempt sends its outcome, as on Postgres.
#[tokio::test]
async fn a_retry_keeps_the_targets() {
    let mut f = Fixture::new();
    let callbacks = targets(&[("hook", "AnyTerminal")]);
    let (first, _) = f.run("cb_flaky", json!({}), Some(callbacks.clone())).await;
    let retry =
        f.rt.list_executions(&autumn_harvest_sqlite::ExecutionFilter::default())
            .unwrap()
            .executions
            .into_iter()
            .filter_map(|summary| summary.execution_id())
            .find(|exec| *exec != first)
            .expect("the retry run");
    let state = f.rt.run_until_blocked(retry).await.unwrap();
    assert!(matches!(state, RunState::Completed(_)), "{state:?}");

    assert!(
        f.deliveries(first).is_empty(),
        "a retried attempt sends none"
    );
    assert_eq!(f.stored_targets(retry), Some(callbacks));
    let rows = f.deliveries(retry);
    assert_eq!(rows.len(), 1, "{rows:?}");
    assert_eq!(rows[0].terminal_state, "COMPLETED");
    f.assert_replays(first).await;
    f.assert_replays(retry).await;
}

/// A continue-as-new successor keeps the targets. The sealed run sends
/// nothing, because continue-as-new is not a terminal outcome.
#[tokio::test]
async fn a_continue_as_new_keeps_the_targets() {
    let mut f = Fixture::new();
    let callbacks = targets(&[("hook", "AnyTerminal")]);
    let (first, _) = f
        .run(
            "cb_order",
            json!({ "continue": true }),
            Some(callbacks.clone()),
        )
        .await;
    let successor =
        f.rt.list_executions(&autumn_harvest_sqlite::ExecutionFilter::default())
            .unwrap()
            .executions
            .into_iter()
            .filter_map(|summary| summary.execution_id())
            .find(|exec| *exec != first)
            .expect("the successor run");
    let state = f.rt.run_until_blocked(successor).await.unwrap();
    assert!(matches!(state, RunState::Completed(_)), "{state:?}");

    assert!(f.deliveries(first).is_empty());
    assert_eq!(f.stored_targets(successor), Some(callbacks));
    assert_eq!(f.deliveries(successor).len(), 1);
    f.assert_replays(first).await;
    f.assert_replays(successor).await;
}

/// A reset run keeps the targets of its source, as on Postgres.
#[tokio::test]
async fn a_reset_keeps_the_targets() {
    let mut f = Fixture::new();
    let callbacks = targets(&[("hook", "AnyTerminal")]);
    let (source, _) = f
        .run("cb_order", json!({ "wait": true }), Some(callbacks.clone()))
        .await;
    let reset =
        f.rt.reset(
            source,
            WorkflowResetRequest {
                reset_to_event_id: Some(0),
                reset_point: None,
                reason: "bad deploy".to_string(),
                operator_id: "oncall".to_string(),
                signal_reapply: ResetSignalReapplyPolicy::Drop,
                allow_terminal_source: false,
            },
        )
        .unwrap();
    let exec = reset.new_exec_id;
    assert_eq!(f.stored_targets(exec), Some(callbacks));
    assert!(f.deliveries(source).is_empty(), "a reset source sends none");
    f.rt.send_signal(exec, "go", json!(null)).unwrap();
    let state = f.rt.run_until_blocked(exec).await.unwrap();
    assert!(matches!(state, RunState::Completed(_)), "{state:?}");
    assert_eq!(f.deliveries(exec).len(), 1);
    f.assert_replays(exec).await;
}

/// A rerun keeps the targets of its source, as on Postgres.
#[tokio::test]
async fn a_rerun_keeps_the_targets() {
    let mut f = Fixture::new();
    let callbacks = targets(&[("hook", "AnyTerminal")]);
    let (source, _) = f.run("cb_order", json!({}), Some(callbacks.clone())).await;
    let rerun = f.rt.rerun(source, SqliteRerunRequest::default()).unwrap();
    assert_eq!(f.stored_targets(rerun.exec_id), Some(callbacks));
    let state = f.rt.run_until_blocked(rerun.exec_id).await.unwrap();
    assert!(matches!(state, RunState::Completed(_)), "{state:?}");
    assert_eq!(f.deliveries(rerun.exec_id).len(), 1);
    f.assert_replays(rerun.exec_id).await;
}

/// A rerun checks the targets that it clones against the live policy, as
/// the Postgres route does. A refused target starts nothing.
#[tokio::test]
async fn a_rerun_refuses_a_target_the_live_policy_rejects() {
    let mut f = Fixture::new();
    let (source, _) = f
        .run(
            "cb_order",
            json!({}),
            Some(json!([{
                "url": "https://stale-receiver.example.com/hook",
                "filter": { "type": "AnyTerminal" }
            }])),
        )
        .await;
    let error =
        f.rt.rerun(source, SqliteRerunRequest::default())
            .unwrap_err();
    assert!(
        error.to_string().contains("stale-receiver.example.com"),
        "{error}"
    );
    let runs =
        f.rt.list_executions(&autumn_harvest_sqlite::ExecutionFilter::default())
            .unwrap()
            .executions;
    assert_eq!(runs.len(), 1, "the rerun starts nothing");

    f.store_targets(source, "not json");
    let error =
        f.rt.rerun(source, SqliteRerunRequest::default())
            .unwrap_err();
    assert!(
        error.to_string().contains("completion_callbacks"),
        "{error}"
    );
}

/// A live fork checks the targets of its source against the live policy, as
/// the Postgres route does. A recorded fork sends nothing, so it does not.
#[tokio::test]
async fn a_live_fork_refuses_a_target_the_live_policy_rejects() {
    let mut f = Fixture::new();
    let (source, _) = f
        .run(
            "cb_order",
            json!({}),
            Some(json!([{
                "url": "https://stale-receiver.example.com/hook",
                "filter": { "type": "AnyTerminal" }
            }])),
        )
        .await;
    let live = WorkflowForkRequest {
        reason: "what-if".to_string(),
        effects: ForkEffects::Live,
        ..WorkflowForkRequest::default()
    };
    let error = f.rt.fork(source, live).unwrap_err();
    assert!(
        error.to_string().contains("stale-receiver.example.com"),
        "{error}"
    );
    let recorded = WorkflowForkRequest {
        reason: "what-if".to_string(),
        ..WorkflowForkRequest::default()
    };
    f.rt.fork(source, recorded).unwrap();
}

// ── Held starts ─────────────────────────────────────────────────────────────

/// A debounce keeps the targets of each admission of a burst, as the
/// Postgres debounce merges them. The last input wins.
#[tokio::test]
async fn a_debounce_merges_the_targets_of_each_admission() {
    let mut f = Fixture::new();
    let mut workflow_id = String::new();
    for path in ["first", "second"] {
        let options = StartOptions {
            completion_callbacks: Some(targets(&[(path, "AnyTerminal")])),
            ..StartOptions::default()
        };
        let Admission::Debounced(held) =
            f.rt.admit_start("cb_debounced", json!({ "k": "a", "path": path }), options)
                .unwrap()
        else {
            panic!("a keyed start is debounced");
        };
        workflow_id = held.workflow_id;
    }
    f.clock.store(T0 + 2_000, Ordering::SeqCst);
    f.rt.run_until_idle().await.unwrap();
    let exec =
        f.rt.newest_run_of_key("cb_debounced", &workflow_id)
            .unwrap()
            .expect("the fire starts one run");
    assert_eq!(f.urls(exec), vec![url("first"), url("second")]);
    f.assert_replays(exec).await;
}

/// A batch keeps the targets of each item, as the Postgres batch merges
/// them.
#[tokio::test]
async fn a_batch_merges_the_targets_of_each_item() {
    let mut f = Fixture::new();
    let mut flushed = None;
    for path in ["first", "second"] {
        let options = StartOptions {
            completion_callbacks: Some(targets(&[(path, "AnyTerminal")])),
            ..StartOptions::default()
        };
        let Admission::Batched(batch) =
            f.rt.admit_start("cb_batched", json!({ "k": "a" }), options)
                .unwrap()
        else {
            panic!("a keyed start is batched");
        };
        flushed = batch.flushed;
    }
    let exec = flushed.expect("the second item flushes the batch");
    let state = f.rt.run_until_blocked(exec).await.unwrap();
    assert!(matches!(state, RunState::Completed(_)), "{state:?}");
    assert_eq!(f.urls(exec), vec![url("first"), url("second")]);
    f.assert_replays(exec).await;
}
