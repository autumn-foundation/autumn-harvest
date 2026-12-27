//! Completion callbacks on the `SQLite` backend.
//!
//! The terminal transaction of a run writes one delivery row for each
//! target whose filter matches its state, as on Postgres. A row waits in
//! `harvest_completion_deliveries` for the delivery pump.
//!
//! These tests mirror the enqueue tests of `completion_callback_tests.rs`
//! of the core crate. They also pin the per-run targets of a retry, a
//! continue-as-new, a reset, a fork and a rerun. They pin the merge of the
//! targets of a held start too. The list, the redrive and the replay of a
//! `CALLBACK` dead letter mirror their core tests too. Each history here
//! replays on the core `WorkflowReplayer`.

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
    DeliverFuture, DeliveryAttempt, DeliveryRedriveOutcome, EventFilter, HostAllowlist, SsrfPolicy,
};
use autumn_harvest::completion_trigger::TerminalState;
use autumn_harvest::dlq_model::{BulkDlqFilter, RedriveOutcome};
use autumn_harvest::event::ForkEffects;
use autumn_harvest::fork_plan::WorkflowForkRequest;
use autumn_harvest::payload_codec::{CodecError, PayloadCodec, PayloadCodecs};
use autumn_harvest::policy::{JitterPolicy, RetryPolicy};
use autumn_harvest::prelude::*;
use autumn_harvest::reset_plan::{ResetSignalReapplyPolicy, WorkflowResetRequest};
use autumn_harvest::testing::{ReplayStatus, WorkflowReplayer};
use autumn_harvest_sqlite::{
    ActivitySpec, Admission, DeadLetterSelection, ExecutionId, RunState, SqliteError,
    SqliteRerunRequest, SqliteRuntime, StartOptions,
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
        static GLOBAL: std::sync::Once = std::sync::Once::new();
        let warnings = Self::default();
        let subscriber = tracing_subscriber::fmt()
            .with_writer(warnings.clone())
            .with_max_level(tracing::Level::WARN)
            .with_ansi(false)
            .finish();
        // With no live subscriber, a callsite that registers caches the
        // interest `never`. A registration on another test thread can race
        // the rebuild below and keep that value. A global subscriber at the
        // same level removes the empty case, so a warning callsite is never
        // cached as `never`.
        GLOBAL.call_once(|| {
            let sink = tracing_subscriber::fmt()
                .with_writer(std::io::sink)
                .with_max_level(tracing::Level::WARN)
                .finish();
            let _ = tracing::subscriber::set_global_default(sink);
        });
        let guard = tracing::subscriber::set_default(subscriber);
        // Another test thread can cache a callsite interest that leaves this
        // subscriber out. A rebuild after the set makes each callsite ask it.
        tracing::callsite::rebuild_interest_cache();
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

// ── The delivery pump ───────────────────────────────────────────────────────

/// One call of a deliverer: the target, the body and the headers.
type Call = (String, Vec<u8>, Vec<(&'static str, String)>);

/// A deliverer that answers with a script, then repeats its last answer.
/// It keeps each call.
#[derive(Default)]
struct Scripted {
    answers: Mutex<Vec<DeliveryAttempt>>,
    calls: Mutex<Vec<Call>>,
}

impl Scripted {
    fn new(answers: Vec<DeliveryAttempt>) -> Arc<Self> {
        Arc::new(Self {
            answers: Mutex::new(answers),
            calls: Mutex::new(Vec::new()),
        })
    }

    fn call_count(&self) -> usize {
        self.calls.lock().unwrap().len()
    }

    /// The first call.
    fn first(&self) -> Call {
        self.calls.lock().unwrap()[0].clone()
    }
}

impl CompletionCallbackDeliverer for Scripted {
    fn deliver<'a>(
        &'a self,
        target_url: &'a str,
        body: &'a [u8],
        headers: &'a [(&'static str, String)],
    ) -> DeliverFuture<'a> {
        Box::pin(async move {
            self.calls.lock().unwrap().push((
                target_url.to_string(),
                body.to_vec(),
                headers.to_vec(),
            ));
            let mut answers = self.answers.lock().unwrap();
            if answers.len() > 1 {
                answers.remove(0)
            } else {
                answers[0].clone()
            }
        })
    }
}

/// A deliverer that waits `delay`, then answers `status`. It counts the
/// sends in flight and keeps the highest count.
struct Slow {
    delay: Duration,
    status: u16,
    calls: AtomicU32,
    in_flight: AtomicU32,
    peak: AtomicU32,
}

impl Slow {
    fn new(delay: Duration, status: u16) -> Arc<Self> {
        Arc::new(Self {
            delay,
            status,
            calls: AtomicU32::new(0),
            in_flight: AtomicU32::new(0),
            peak: AtomicU32::new(0),
        })
    }
}

impl CompletionCallbackDeliverer for Slow {
    fn deliver<'a>(
        &'a self,
        _target_url: &'a str,
        _body: &'a [u8],
        _headers: &'a [(&'static str, String)],
    ) -> DeliverFuture<'a> {
        Box::pin(async move {
            let now = self.in_flight.fetch_add(1, Ordering::SeqCst) + 1;
            self.peak.fetch_max(now, Ordering::SeqCst);
            tokio::time::sleep(self.delay).await;
            self.in_flight.fetch_sub(1, Ordering::SeqCst);
            self.calls.fetch_add(1, Ordering::SeqCst);
            DeliveryAttempt::success(self.status)
        })
    }
}

/// A config that sends with `deliverer`, signs with `secret` and retries
/// with `policy`. It allows the host of this file.
fn sending(
    deliverer: Arc<dyn CompletionCallbackDeliverer>,
    secret: &[u8],
    policy: RetryPolicy,
) -> Arc<CallbackRuntimeConfig> {
    Arc::new(CallbackRuntimeConfig {
        deliverer,
        secret: CallbackSecret::new(secret.to_vec()),
        ssrf_policy: SsrfPolicy::new(allowed()),
        default_targets: Vec::new(),
        retry_policy: policy,
    })
}

/// A policy with no jitter, so each delay is exact.
fn exact(max_attempts: u32, initial: Duration) -> RetryPolicy {
    RetryPolicy::exponential(max_attempts, initial).with_jitter(JitterPolicy::None)
}

/// One stored dead letter.
#[derive(Debug)]
struct DeadLetterRow {
    original_task_id: String,
    queue_name: String,
    task_type: String,
    exec_id: String,
    input: String,
    error: String,
    attempts: i64,
    workflow_name: Option<String>,
    owner: Option<String>,
}

impl Fixture {
    /// A fixture that sends with `deliverer` and retries with `policy`.
    fn sending(deliverer: Arc<dyn CompletionCallbackDeliverer>, policy: RetryPolicy) -> Self {
        Self::with_config(Some(sending(deliverer, b"test-secret", policy)))
    }

    /// Complete one `cb_order` run with `input` and one target at `path`.
    async fn complete(&mut self, input: Value, path: &str) -> ExecutionId {
        let (exec, state) = self
            .run(
                "cb_order",
                input,
                Some(json!([{ "url": url(path), "filter": { "type": "AnyTerminal" } }])),
            )
            .await;
        assert!(
            matches!(state, RunState::Completed(_) | RunState::Failed(_)),
            "{state:?}"
        );
        exec
    }

    /// Move the clock by `ms` milliseconds.
    fn advance(&self, ms: i64) {
        self.clock.fetch_add(ms, Ordering::SeqCst);
    }

    fn now(&self) -> i64 {
        self.clock.load(Ordering::SeqCst)
    }

    async fn fire(&mut self) -> usize {
        self.rt.fire_due_completion_deliveries().await.unwrap()
    }

    /// The state, attempt, next due time, last status and last error of
    /// the one delivery row of `exec`.
    fn row(&self, exec: ExecutionId) -> (String, i64, i64, Option<i64>, Option<String>) {
        self.raw()
            .query_row(
                "SELECT state, attempt, next_attempt_at, last_status, last_error \
                 FROM harvest_completion_deliveries WHERE exec_id = ?1",
                [exec.to_string()],
                |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?, r.get(4)?)),
            )
            .unwrap()
    }

    fn delivery_id(&self, exec: ExecutionId) -> String {
        self.raw()
            .query_row(
                "SELECT id FROM harvest_completion_deliveries WHERE exec_id = ?1",
                [exec.to_string()],
                |r| r.get(0),
            )
            .unwrap()
    }

    fn dead_letters(&self, exec: ExecutionId) -> Vec<DeadLetterRow> {
        let conn = self.raw();
        let mut stmt = conn
            .prepare(
                "SELECT original_task_id, queue_name, task_type, exec_id, input_json, error, \
                 attempts, workflow_name, owner FROM harvest_dead_letters WHERE exec_id = ?1",
            )
            .unwrap();
        stmt.query_map([exec.to_string()], |r| {
            Ok(DeadLetterRow {
                original_task_id: r.get(0)?,
                queue_name: r.get(1)?,
                task_type: r.get(2)?,
                exec_id: r.get(3)?,
                input: r.get(4)?,
                error: r.get(5)?,
                attempts: r.get(6)?,
                workflow_name: r.get(7)?,
                owner: r.get(8)?,
            })
        })
        .unwrap()
        .collect::<Result<_, _>>()
        .unwrap()
    }
}

/// Mirrors `scanner_dispatches_a_batch_of_deliveries_concurrently_not_sequentially`.
#[tokio::test]
async fn scanner_dispatches_a_batch_of_deliveries_concurrently_not_sequentially() {
    const N: usize = 5;
    const DELAY: Duration = Duration::from_millis(300);
    let deliverer = Slow::new(DELAY, 200);
    let mut f = Fixture::sending(deliverer.clone(), exact(3, Duration::from_secs(1)));
    let list: Vec<(String, &str)> = (0..N)
        .map(|i| (format!("hook-{i}"), "AnyTerminal"))
        .collect();
    let list: Vec<(&str, &str)> = list.iter().map(|(p, t)| (p.as_str(), *t)).collect();
    let (exec, _) = f.run("cb_order", json!({}), Some(targets(&list))).await;
    assert_eq!(f.deliveries(exec).len(), N, "one row for each target");

    let processed = f.fire().await;
    assert_eq!(processed, N, "one tick sends the whole batch");
    assert_eq!(deliverer.calls.load(Ordering::SeqCst) as usize, N);
    // Each send counts itself before it waits. So a concurrent tick has
    // all N sends in flight at once, on any machine load, with no clock.
    assert_eq!(
        deliverer.peak.load(Ordering::SeqCst) as usize,
        N,
        "the dispatch is sequential: fewer than {N} sends were in flight at once"
    );
    f.assert_replays(exec).await;
}

/// Mirrors `scanner_marks_delivered_on_2xx`.
#[tokio::test]
async fn scanner_marks_delivered_on_2xx() {
    let deliverer = Scripted::new(vec![DeliveryAttempt::success(204)]);
    let mut f = Fixture::sending(deliverer.clone(), exact(3, Duration::from_secs(1)));
    let exec = f.complete(json!({ "refunded": true }), "hook").await;

    assert_eq!(f.fire().await, 1);
    let (state, attempt, _, last_status, last_error) = f.row(exec);
    assert_eq!(state, "DELIVERED");
    assert_eq!(attempt, 1);
    assert_eq!(last_status, Some(204));
    assert_eq!(last_error, None);
    let delivered_at: Option<i64> = f
        .raw()
        .query_row(
            "SELECT delivered_at_us FROM harvest_completion_deliveries WHERE exec_id = ?1",
            [exec.to_string()],
            |r| r.get(0),
        )
        .unwrap();
    assert_eq!(
        delivered_at,
        Some(T0 * 1000),
        "the apply time, in microseconds"
    );
    assert_eq!(deliverer.call_count(), 1);

    let (posted, body, headers) = deliverer.first();
    assert_eq!(posted, url("hook"));
    let body = String::from_utf8(body).unwrap();
    assert!(body.contains("\"delivery_id\""));
    assert!(body.contains("\"execution_id\""));
    assert!(body.contains("\"state\":\"COMPLETED\""));
    assert!(body.contains("\"refunded\":true"));
    assert!(!body.contains("\"error\""), "COMPLETED omits the error");
    let signature = autumn_harvest::completion_callback::sign(
        &CallbackSecret::new(b"test-secret".to_vec()),
        body.as_bytes(),
    );
    assert!(
        headers
            .iter()
            .any(|(k, v)| *k == "X-Harvest-Signature" && *v == signature),
        "the HMAC of the body: {headers:?}"
    );
    assert!(headers.iter().any(|(k, _)| *k == "X-Harvest-Timestamp"));
    assert!(
        headers
            .iter()
            .any(|(k, v)| *k == "X-Harvest-Delivery-Id" && *v == f.delivery_id(exec))
    );
    f.assert_replays(exec).await;
}

/// Mirrors `scanner_reschedules_with_backoff_on_non_2xx`.
#[tokio::test]
async fn scanner_reschedules_with_backoff_on_non_2xx() {
    let deliverer = Scripted::new(vec![DeliveryAttempt::success(500)]);
    let mut f = Fixture::sending(deliverer.clone(), exact(5, Duration::from_secs(60)));
    let exec = f.complete(json!({}), "hook").await;

    assert_eq!(f.fire().await, 1);
    let (state, attempt, next, last_status, _) = f.row(exec);
    assert_eq!(state, "PENDING", "not exhausted: a backoff, not FAILED");
    assert_eq!(attempt, 1);
    assert_eq!(last_status, Some(500));
    assert_eq!(next, T0 + 60_000, "the backoff is in the future");

    assert_eq!(f.fire().await, 0, "the retry is not due yet");
    assert_eq!(deliverer.call_count(), 1);
}

/// A deliverer that moves the clock of the runtime by `delay` while it
/// sends, then answers `status`. The attempt then ends after the claim.
struct Clocked {
    clock: Arc<AtomicI64>,
    delay_ms: i64,
    status: u16,
}

impl CompletionCallbackDeliverer for Clocked {
    fn deliver<'a>(
        &'a self,
        _target_url: &'a str,
        _body: &'a [u8],
        _headers: &'a [(&'static str, String)],
    ) -> DeliverFuture<'a> {
        Box::pin(async move {
            self.clock.fetch_add(self.delay_ms, Ordering::SeqCst);
            DeliveryAttempt::success(self.status)
        })
    }
}

/// Mirrors `scanner_schedules_backoff_from_attempt_completion_not_claim_time`.
#[tokio::test]
async fn scanner_schedules_backoff_from_attempt_completion_not_claim_time() {
    let mut f = Fixture::new();
    let deliverer = Arc::new(Clocked {
        clock: f.clock.clone(),
        delay_ms: 300,
        status: 500,
    });
    f.rt.set_completion_callback_config(Some(sending(
        deliverer,
        b"test-secret",
        exact(5, Duration::from_millis(50)),
    )));
    let exec = f.complete(json!({}), "hook").await;

    assert_eq!(f.fire().await, 1);
    let after_tick = f.now();
    let (state, _, next, _, _) = f.row(exec);
    assert_eq!(state, "PENDING");
    assert_eq!(after_tick, T0 + 300);
    assert_eq!(
        next,
        after_tick + 50,
        "the backoff counts from the end of the attempt, not from the claim"
    );
}

/// A deliverer that scrubs the payload of each delivery row of `path`, as
/// an erasure does, while its attempt is in flight. Then it answers 500.
struct Erasing {
    path: PathBuf,
}

impl CompletionCallbackDeliverer for Erasing {
    fn deliver<'a>(
        &'a self,
        _target_url: &'a str,
        _body: &'a [u8],
        _headers: &'a [(&'static str, String)],
    ) -> DeliverFuture<'a> {
        Box::pin(async move {
            raw(&self.path)
                .execute(
                    "UPDATE harvest_completion_deliveries \
                     SET payload = '{\"_harvest_erased\":true}'",
                    [],
                )
                .unwrap();
            DeliveryAttempt::success(500)
        })
    }
}

/// Mirrors `erase_racing_a_dead_letter_write_does_not_reintroduce_pii`.
///
/// The scrub lands after the claim and before the apply. The dead letter
/// reads the payload again in its own transaction, so it keeps the scrub.
#[tokio::test]
async fn erase_racing_a_dead_letter_write_does_not_reintroduce_pii() {
    let pii = "dave@example.com";
    let mut f = Fixture::new();
    let deliverer = Arc::new(Erasing {
        path: f.path.clone(),
    });
    // One attempt, so the first failure dead-letters.
    f.rt.set_completion_callback_config(Some(sending(
        deliverer,
        b"test-secret",
        exact(1, Duration::from_millis(1)),
    )));
    let exec = f.complete(json!({ "email": pii }), "hook").await;
    assert!(
        f.deliveries(exec)[0].payload.contains(pii),
        "the row holds PII"
    );

    assert_eq!(f.fire().await, 1);
    let (state, ..) = f.row(exec);
    assert_eq!(state, "FAILED");
    assert!(
        !f.deliveries(exec)[0].payload.contains(pii),
        "the row stays scrubbed"
    );
    let letters = f.dead_letters(exec);
    assert_eq!(letters.len(), 1, "one dead letter: {letters:?}");
    assert!(
        !letters[0].input.contains(pii),
        "the dead letter does not bring the PII back: {}",
        letters[0].input
    );
    f.assert_replays(exec).await;
}

/// Mirrors `scanner_dead_letters_on_retry_exhaustion`.
#[tokio::test]
async fn scanner_dead_letters_on_retry_exhaustion() {
    let deliverer = Scripted::new(vec![DeliveryAttempt::success(503)]);
    let mut f = Fixture::sending(deliverer.clone(), exact(2, Duration::from_millis(1)));
    let exec = f
        .complete(json!({ "error": "card declined" }), "hook")
        .await;

    for _ in 0..2 {
        assert_eq!(f.fire().await, 1);
        f.advance(1_000);
    }
    let (state, attempt, _, last_status, _) = f.row(exec);
    assert_eq!(state, "FAILED");
    assert_eq!(attempt, 2);
    assert_eq!(last_status, Some(503));
    assert_eq!(deliverer.call_count(), 2);

    let letters = f.dead_letters(exec);
    assert_eq!(
        letters.len(),
        1,
        "one dead letter on exhaustion: {letters:?}"
    );
    let letter = &letters[0];
    assert_eq!(
        letter.task_type, "CALLBACK",
        "not a workflow or activity task"
    );
    assert_eq!(letter.exec_id, exec.to_string());
    assert!(letter.error.contains("CallbackDeliveryExhausted"));
    assert!(
        !letter.error.contains("PoisonPill") && !letter.error.contains("WorkflowTaskTimeout"),
        "a reason of its own: {}",
        letter.error
    );
    assert_eq!(f.fire().await, 0, "a failed row is never due");
    f.assert_replays(exec).await;
}

/// The dead letter holds the Postgres values: the delivery id, the queue,
/// the stored payload and the type of the run.
#[tokio::test]
async fn the_dead_letter_holds_the_postgres_values() {
    let deliverer = Scripted::new(vec![DeliveryAttempt::success(503)]);
    let mut f = Fixture::sending(deliverer, exact(1, Duration::from_millis(1)));
    let exec = f.complete(json!({ "n": 7 }), "hook").await;
    f.fire().await;

    let letters = f.dead_letters(exec);
    let [letter] = letters.as_slice() else {
        panic!("one dead letter: {letters:?}");
    };
    assert_eq!(letter.original_task_id, f.delivery_id(exec));
    assert_eq!(letter.queue_name, "completion-callback");
    assert_eq!(letter.task_type, "CALLBACK");
    assert_eq!(letter.attempts, 1);
    assert_eq!(letter.workflow_name.as_deref(), Some("cb_order"));
    assert_eq!(letter.owner, None);
    let input: Value = serde_json::from_str(&letter.input).unwrap();
    let stored: Value = serde_json::from_str(&f.deliveries(exec)[0].payload).unwrap();
    assert_eq!(input, stored, "the dead letter keeps the stored payload");
    let error: Value = serde_json::from_str(&letter.error).unwrap();
    assert_eq!(error["type"], json!("CallbackDeliveryExhausted"), "{error}");
    assert_eq!(error["target"], json!(url("hook")));
    assert_eq!(error["last_status"], json!(503));
}

/// Mirrors `scanner_dead_letters_a_permanent_4xx_without_retrying`.
#[tokio::test]
async fn scanner_dead_letters_a_permanent_4xx_without_retrying() {
    let deliverer = Scripted::new(vec![DeliveryAttempt::success(400)]);
    let mut f = Fixture::sending(deliverer.clone(), exact(5, Duration::from_millis(1)));
    let exec = f.complete(json!({}), "hook").await;

    f.fire().await;
    let (state, attempt, ..) = f.row(exec);
    assert_eq!(state, "FAILED", "a 400 is not rescheduled");
    assert_eq!(attempt, 1);
    assert_eq!(f.dead_letters(exec).len(), 1);

    f.advance(60_000);
    f.fire().await;
    assert_eq!(deliverer.call_count(), 1, "a 400 goes out once");
}

/// Mirrors `scanner_honours_retry_after_on_429`.
#[tokio::test]
async fn scanner_honours_retry_after_on_429() {
    let deliverer = Scripted::new(vec![
        DeliveryAttempt::success(429).with_retry_after(Duration::from_secs(10)),
    ]);
    let mut f = Fixture::sending(deliverer.clone(), exact(5, Duration::from_secs(1)));
    let exec = f.complete(json!({}), "hook").await;

    f.fire().await;
    let (state, _, next, last_status, _) = f.row(exec);
    assert_eq!(state, "PENDING", "a 429 is retried");
    assert_eq!(last_status, Some(429));
    assert!(next >= T0 + 10_000, "the retry waits 10 s or more: {next}");
    assert!(f.dead_letters(exec).is_empty());

    f.advance(9_000);
    f.fire().await;
    assert_eq!(deliverer.call_count(), 1, "no retry before Retry-After");
}

/// Mirrors `scanner_rejects_dispatch_when_target_is_no_longer_allowlisted`.
#[tokio::test]
async fn scanner_rejects_dispatch_when_target_is_no_longer_allowlisted() {
    let deliverer = Scripted::new(vec![DeliveryAttempt::success(200)]);
    let mut f = Fixture::sending(deliverer.clone(), exact(3, Duration::from_secs(60)));
    let exec = f.complete(json!({ "refunded": true }), "hook").await;
    assert_eq!(f.row(exec).0, "PENDING");

    // The operator removes the host after the enqueue.
    f.rt.set_completion_callback_config(Some(Arc::new(CallbackRuntimeConfig {
        deliverer: deliverer.clone(),
        secret: CallbackSecret::new(b"test-secret".to_vec()),
        ssrf_policy: SsrfPolicy::new(HostAllowlist::new()),
        default_targets: Vec::new(),
        retry_policy: exact(3, Duration::from_secs(60)),
    })));
    assert_eq!(f.fire().await, 1);
    assert_eq!(
        deliverer.call_count(),
        0,
        "nothing goes to a refused target"
    );
    let (state, _, _, _, last_error) = f.row(exec);
    assert_eq!(state, "FAILED", "a refused target dead-letters");
    assert!(
        last_error
            .as_deref()
            .unwrap_or_default()
            .contains("SSRF policy"),
        "{last_error:?}"
    );
    assert_eq!(f.dead_letters(exec).len(), 1);
}

/// Mirrors `scanner_redacts_a_credential_bearing_target_url_when_dead_lettering`.
#[tokio::test]
async fn scanner_redacts_a_credential_bearing_target_url_when_dead_lettering() {
    let deliverer = Scripted::new(vec![DeliveryAttempt::success(200)]);
    let mut f = Fixture::sending(deliverer.clone(), exact(3, Duration::from_secs(60)));
    f.complete(json!({}), "hook?token=s3cr3t").await;
    f.rt.set_completion_callback_config(Some(Arc::new(CallbackRuntimeConfig {
        deliverer: deliverer.clone(),
        secret: CallbackSecret::new(b"test-secret".to_vec()),
        ssrf_policy: SsrfPolicy::new(HostAllowlist::new()),
        default_targets: Vec::new(),
        retry_policy: exact(3, Duration::from_secs(60)),
    })));

    let (warnings, guard) = Warnings::capture();
    f.fire().await;
    drop(guard);
    let logged = warnings.text();
    assert!(
        logged.contains(HOST),
        "the warning names the host: {logged}"
    );
    assert!(!logged.contains("s3cr3t"), "no credential: {logged}");
}

/// Mirrors `scanner_ignores_rows_not_yet_due`.
#[tokio::test]
async fn scanner_ignores_rows_not_yet_due() {
    let deliverer = Scripted::new(vec![DeliveryAttempt::success(200)]);
    let mut f = Fixture::sending(deliverer.clone(), exact(3, Duration::from_secs(3600)));
    let exec = f.complete(json!({}), "hook").await;

    f.fire().await;
    assert_eq!(deliverer.call_count(), 1, "a new row is due at once");
    f.raw()
        .execute(
            "UPDATE harvest_completion_deliveries SET state = 'PENDING', \
             next_attempt_at = ?1 WHERE exec_id = ?2",
            rusqlite::params![T0 + 3_600_000, exec.to_string()],
        )
        .unwrap();
    assert_eq!(f.fire().await, 0, "a row that is not due waits");
    assert_eq!(deliverer.call_count(), 1);
}

/// Two runtimes in one process each sign with their own secret. Postgres
/// keeps one config for the whole process.
#[tokio::test]
async fn two_tenant_runtimes_sign_with_their_own_secrets() {
    let a = Scripted::new(vec![DeliveryAttempt::success(200)]);
    let b = Scripted::new(vec![DeliveryAttempt::success(200)]);
    let mut fa = Fixture::with_config(Some(sending(
        a.clone(),
        b"secret-a",
        exact(3, Duration::from_secs(1)),
    )));
    let mut fb = Fixture::with_config(Some(sending(
        b.clone(),
        b"secret-b",
        exact(3, Duration::from_secs(1)),
    )));
    fa.complete(json!({ "tenant": "a" }), "hook").await;
    fb.complete(json!({ "tenant": "b" }), "hook").await;
    assert_eq!(fa.fire().await, 1);
    assert_eq!(fb.fire().await, 1);

    for (deliverer, secret) in [(&a, b"secret-a"), (&b, b"secret-b")] {
        let (_, body, headers) = deliverer.first();
        let expected =
            autumn_harvest::completion_callback::sign(&CallbackSecret::new(secret.to_vec()), &body);
        let signature = headers
            .iter()
            .find(|(k, _)| *k == "X-Harvest-Signature")
            .map(|(_, v)| v.clone());
        assert_eq!(signature, Some(expected));
    }
}

/// The apply is guarded on the attempt of its claim. A claim whose lease
/// ran out is claimed again with the next attempt. Its late apply then
/// changes nothing.
#[tokio::test]
async fn a_late_apply_from_an_expired_lease_changes_nothing() {
    let deliverer = Scripted::new(vec![
        DeliveryAttempt::success(200),
        DeliveryAttempt::success(500),
    ]);
    let mut f = Fixture::sending(deliverer, exact(5, Duration::from_secs(60)));
    let exec = f.complete(json!({}), "hook").await;

    let first =
        f.rt.claim_completion_deliveries()
            .unwrap()
            .expect("a claim");
    let (state, attempt, next, ..) = f.row(exec);
    assert_eq!((state.as_str(), attempt), ("INFLIGHT", 1));
    assert_eq!(next, T0 + 30_000, "a lease of 30 s");
    assert!(
        f.rt.claim_completion_deliveries().unwrap().is_none(),
        "a leased row is not claimed again"
    );

    f.advance(31_000);
    let second =
        f.rt.claim_completion_deliveries()
            .unwrap()
            .expect("a reclaim");
    assert_eq!(f.row(exec).1, 2, "the reclaim takes the next attempt");
    let second = second.deliver().await;
    let first = first.deliver().await;
    f.rt.apply_completion_deliveries(second).unwrap();
    f.rt.apply_completion_deliveries(first).unwrap();

    let (state, attempt, _, last_status, _) = f.row(exec);
    assert_eq!(state, "DELIVERED", "the late 500 changes nothing");
    assert_eq!(attempt, 2);
    assert_eq!(last_status, Some(200));
}

/// Mirrors `a_callback_body_that_cannot_decode_is_not_posted_and_backs_off`.
/// A body that does not decode is not sent. The attempt fails and backs
/// off, as on Postgres.
#[tokio::test]
async fn a_body_that_does_not_decode_fails_the_attempt() {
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

    let deliverer = Scripted::new(vec![DeliveryAttempt::success(200)]);
    let mut f = Fixture::sending(deliverer.clone(), exact(3, Duration::from_secs(60)));
    let mut codecs = PayloadCodecs::default();
    codecs.set_default(Arc::new(Reverse));
    codecs.set_column_encoding(true);
    f.rt.set_payload_codecs(codecs).unwrap();
    let exec = f.complete(json!({}), "hook").await;
    // The key is gone, so the stored body does not decode.
    f.rt.set_payload_codecs(PayloadCodecs::default()).unwrap();

    assert_eq!(f.fire().await, 1);
    assert_eq!(deliverer.call_count(), 0, "nothing goes out");
    let (state, attempt, next, _, last_error) = f.row(exec);
    assert_eq!((state.as_str(), attempt), ("PENDING", 1));
    assert_eq!(next, T0 + 60_000);
    assert_eq!(
        last_error.as_deref(),
        Some("the stored body could not be decoded")
    );
}

/// The next due time of a delivery wakes a closed tenant. It is `None`
/// with no config, and when no row waits.
#[tokio::test]
async fn the_due_time_of_a_delivery_is_the_wake_of_the_pump() {
    let deliverer = Scripted::new(vec![DeliveryAttempt::success(500)]);
    let mut f = Fixture::sending(deliverer, exact(5, Duration::from_secs(60)));
    assert_eq!(f.rt.completion_delivery_due_at().unwrap(), None);
    let exec = f.complete(json!({}), "hook").await;
    assert_eq!(f.rt.completion_delivery_due_at().unwrap(), Some(T0));

    f.fire().await;
    assert_eq!(f.row(exec).2, T0 + 60_000);
    assert_eq!(
        f.rt.completion_delivery_due_at().unwrap(),
        Some(T0 + 60_000),
        "a backoff is the next due time"
    );

    f.rt.set_completion_callback_config(None);
    assert_eq!(
        f.rt.completion_delivery_due_at().unwrap(),
        None,
        "a runtime with no config sends nothing, so it needs no wake"
    );
}

// ── The list, the redrive and the dead-letter replay ────────────────────────

impl Fixture {
    /// Complete one run with one target, then exhaust its delivery with a
    /// `503`. Returns the run, the delivery id and the dead-letter id.
    async fn exhausted(&mut self) -> (ExecutionId, uuid::Uuid, uuid::Uuid) {
        let exec = self
            .complete(json!({ "error": "card declined" }), "hook")
            .await;
        assert_eq!(self.fire().await, 1);
        assert_eq!(self.row(exec).0, "FAILED");
        let delivery: uuid::Uuid = self.delivery_id(exec).parse().unwrap();
        let dead_letter: String = self
            .raw()
            .query_row(
                "SELECT id FROM harvest_dead_letters \
                 WHERE original_task_id = ?1 AND task_type = 'CALLBACK'",
                [delivery.to_string()],
                |r| r.get(0),
            )
            .unwrap();
        (exec, delivery, dead_letter.parse().unwrap())
    }

    /// The dead letters of the delivery `delivery`.
    fn dead_letters_of(&self, delivery: uuid::Uuid) -> i64 {
        self.raw()
            .query_row(
                "SELECT COUNT(*) FROM harvest_dead_letters WHERE original_task_id = ?1",
                [delivery.to_string()],
                |r| r.get(0),
            )
            .unwrap()
    }
}

/// Mirrors `list_deliveries_for_execution_returns_rows_in_callback_index_order`.
#[tokio::test]
async fn list_deliveries_for_execution_returns_rows_in_callback_index_order() {
    let mut f = Fixture::new();
    let (exec, _) = f
        .run(
            "cb_order",
            json!({}),
            Some(targets(&[
                ("hook", "AnyTerminal"),
                ("other", "AnyTerminal"),
            ])),
        )
        .await;
    let rows = f.rt.completion_deliveries(exec).unwrap();
    assert_eq!(rows.len(), 2);
    assert_eq!(rows[0].target_url, url("hook"));
    assert_eq!(rows[1].target_url, url("other"));
    assert_eq!(rows[0].callback_index, 0);
    assert_eq!(rows[1].callback_index, 1);
    assert_eq!(rows[0].state, "PENDING");
    assert_eq!(rows[0].next_attempt_at.as_millisecond(), T0);
    assert_eq!(rows[0].created_at.as_millisecond(), T0);
    assert_eq!(rows[0].delivered_at, None);
    let reader = autumn_harvest_sqlite::SqliteReader::open(&f.path).unwrap();
    assert_eq!(
        reader.completion_deliveries(exec).unwrap(),
        rows,
        "the reader reads the same rows"
    );
    assert!(
        f.rt.completion_deliveries(ExecutionId::new())
            .unwrap()
            .is_empty(),
        "an unknown run has no rows"
    );
    f.assert_replays(exec).await;
}

/// Mirrors `redrive_delivery_resets_a_failed_row_and_clears_its_dlq_entry`.
#[tokio::test]
async fn redrive_delivery_resets_a_failed_row_and_clears_its_dlq_entry() {
    let deliverer = Scripted::new(vec![DeliveryAttempt::success(503)]);
    let mut f = Fixture::sending(deliverer.clone(), exact(1, Duration::from_millis(1)));
    let (exec, delivery, _) = f.exhausted().await;
    let rows = f.rt.completion_deliveries(exec).unwrap();
    assert_eq!(rows[0].attempt, 1);
    assert_eq!(rows[0].max_attempts, 1);
    assert_eq!(rows[0].last_status, Some(503));
    assert_eq!(f.dead_letters_of(delivery), 1);

    f.advance(5_000);
    let outcome = f.rt.redrive_completion_delivery(exec, delivery).unwrap();
    assert_eq!(outcome, DeliveryRedriveOutcome::Redriven);

    let rows = f.rt.completion_deliveries(exec).unwrap();
    assert_eq!(rows[0].state, "PENDING");
    assert_eq!(rows[0].attempt, 1, "a redrive never resets the attempt");
    assert_eq!(rows[0].max_attempts, 2, "the cap grows by its own value");
    assert_eq!(rows[0].last_status, None);
    assert_eq!(rows[0].last_error, None);
    assert_eq!(rows[0].next_attempt_at.as_millisecond(), f.now());
    assert_eq!(f.dead_letters_of(delivery), 0, "the redrive clears the DLQ");

    assert_eq!(f.fire().await, 1, "the pump takes the row again");
    assert_eq!(deliverer.call_count(), 2);
    f.assert_replays(exec).await;
}

/// Mirrors `redrive_delivery_is_a_no_op_on_an_unknown_id`.
#[tokio::test]
async fn redrive_delivery_is_a_no_op_on_an_unknown_id() {
    let mut f = Fixture::new();
    let outcome =
        f.rt.redrive_completion_delivery(ExecutionId::new(), uuid::Uuid::new_v4())
            .unwrap();
    assert_eq!(outcome, DeliveryRedriveOutcome::NotFound);
}

/// Mirrors `redrive_delivery_is_a_no_op_when_delivery_belongs_to_a_different_execution`.
#[tokio::test]
async fn redrive_delivery_is_a_no_op_when_delivery_belongs_to_a_different_execution() {
    let deliverer = Scripted::new(vec![DeliveryAttempt::success(500)]);
    let mut f = Fixture::sending(deliverer, exact(1, Duration::from_millis(1)));
    let (exec, delivery, _) = f.exhausted().await;
    let outcome =
        f.rt.redrive_completion_delivery(ExecutionId::new(), delivery)
            .unwrap();
    assert_eq!(outcome, DeliveryRedriveOutcome::NotFound);
    assert_eq!(f.row(exec).0, "FAILED", "the row stays as it is");
    assert_eq!(f.dead_letters_of(delivery), 1);
}

/// Mirrors `redrive_delivery_rejects_a_non_failed_delivery`.
#[tokio::test]
async fn redrive_delivery_rejects_a_non_failed_delivery() {
    let mut f = Fixture::new();
    let exec = f.complete(json!({}), "hook").await;
    let delivery: uuid::Uuid = f.delivery_id(exec).parse().unwrap();
    let outcome = f.rt.redrive_completion_delivery(exec, delivery).unwrap();
    assert_eq!(
        outcome,
        DeliveryRedriveOutcome::NotFailed {
            current_state: "PENDING".to_string()
        }
    );
    assert_eq!(f.row(exec).0, "PENDING");
}

/// Mirrors `replay_dead_letter_delegates_a_callback_row_to_completion_delivery_redrive`.
#[tokio::test]
async fn replay_dead_letter_delegates_a_callback_row_to_completion_delivery_redrive() {
    let deliverer = Scripted::new(vec![DeliveryAttempt::success(503)]);
    let mut f = Fixture::sending(deliverer, exact(1, Duration::from_millis(1)));
    let (exec, delivery, dead_letter) = f.exhausted().await;

    let replayed =
        f.rt.replay_dead_letter(dead_letter)
            .expect("the replay delegates to the delivery redrive");
    assert_eq!(replayed, delivery, "the replay returns the delivery id");
    assert_eq!(f.row(exec).0, "PENDING", "the delivery is redriven");
    assert_eq!(f.dead_letters_of(delivery), 0, "the redrive clears the DLQ");

    let again = f.rt.replay_dead_letter(dead_letter).unwrap_err();
    assert!(
        matches!(again, SqliteError::DeadLetterNotFound(id) if id == dead_letter),
        "{again:?}"
    );
    f.assert_replays(exec).await;
}

/// A replay of a dead letter whose delivery is not `FAILED` is refused
/// with the Postgres text, and the row stays.
#[tokio::test]
async fn replay_dead_letter_refuses_a_callback_row_whose_delivery_is_not_failed() {
    let deliverer = Scripted::new(vec![DeliveryAttempt::success(503)]);
    let mut f = Fixture::sending(deliverer, exact(1, Duration::from_millis(1)));
    let (exec, delivery, dead_letter) = f.exhausted().await;
    f.raw()
        .execute(
            "UPDATE harvest_completion_deliveries SET state = 'DELIVERED' WHERE id = ?1",
            [delivery.to_string()],
        )
        .unwrap();
    let refused = f.rt.replay_dead_letter(dead_letter).unwrap_err();
    assert_eq!(
        refused.to_string(),
        format!(
            "cannot replay dead-letter {dead_letter}: completion delivery {delivery} \
             is DELIVERED, not FAILED"
        )
    );
    assert_eq!(f.dead_letters_of(delivery), 1, "the row stays");
    assert_eq!(f.row(exec).0, "DELIVERED");
}

/// Mirrors `redrive_dead_letter_delegates_a_callback_row_to_completion_delivery_redrive`.
#[tokio::test]
async fn redrive_dead_letter_delegates_a_callback_row_to_completion_delivery_redrive() {
    let deliverer = Scripted::new(vec![DeliveryAttempt::success(503)]);
    let mut f = Fixture::sending(deliverer, exact(1, Duration::from_millis(1)));
    let (exec, delivery, dead_letter) = f.exhausted().await;

    let outcome =
        f.rt.redrive_dead_letter(dead_letter, None)
            .expect("the redrive delegates instead of erroring");
    assert_eq!(outcome, RedriveOutcome::Redriven(delivery));
    assert_eq!(f.row(exec).0, "PENDING", "the delivery is redriven");
    assert_eq!(
        f.rt.describe(exec).unwrap().summary.state.value(),
        Some(&"FAILED".to_string()),
        "a callback redrive never reopens the failed run"
    );

    let again = f.rt.redrive_dead_letter(dead_letter, None).unwrap();
    assert_eq!(
        again,
        RedriveOutcome::Skipped,
        "a second redrive is a no-op"
    );
    f.assert_replays(exec).await;
}

/// Mirrors `bulk_replay_spreads_callback_dead_letters`.
#[tokio::test]
async fn bulk_replay_spreads_callback_dead_letters() {
    let deliverer = Scripted::new(vec![DeliveryAttempt::success(400)]);
    let mut f = Fixture::sending(deliverer, exact(5, Duration::from_millis(1)));
    let mut execs = Vec::new();
    for n in 0..3 {
        execs.push(f.complete(json!({ "n": n }), "hook").await);
    }
    f.fire().await;
    for exec in &execs {
        assert_eq!(f.dead_letters(*exec).len(), 1);
    }

    let before = f.now();
    let selection = DeadLetterSelection::from(BulkDlqFilter {
        queue_name: Some("completion-callback".to_string()),
        limit: Some(10),
        spread_secs: Some(60),
        ..BulkDlqFilter::default()
    });
    let result = f.rt.bulk_replay_dead_letters(&selection).unwrap();
    assert_eq!(result.acted_on, 3, "{:?}", result.failures);

    // Three rows get the slots [0, 20), [20, 40) and [40, 60) seconds.
    let mut latest = before;
    for exec in &execs {
        let (state, _, next, ..) = f.row(*exec);
        assert_eq!(state, "PENDING");
        assert!((before..before + 60_000).contains(&next), "{next}");
        latest = latest.max(next);
    }
    assert!(
        latest >= before + 30_000,
        "the last delivery must wait in the last slot, got {latest} after {before}"
    );
    for exec in &execs {
        f.assert_replays(*exec).await;
    }
}

// ── Column encoding of the delivery ─────────────────────────────────────────

/// The secret of the callback codec tests. A stored cell that holds it
/// holds plaintext.
const CALLBACK_SECRET: &str = "plain-refund";

/// Byte-reversal "encryption" with column encoding on.
fn reverse_column_codecs() -> PayloadCodecs {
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

    let mut codecs = PayloadCodecs::default();
    codecs.set_default(Arc::new(Reverse));
    codecs.set_column_encoding(true);
    codecs
}

/// Assert that the stored cell `text` is one envelope with no plaintext.
fn assert_ciphertext(text: &str, what: &str) {
    assert!(!text.contains(CALLBACK_SECRET), "{what} holds plaintext");
    let stored: Value = serde_json::from_str(text).unwrap();
    assert!(
        autumn_harvest::payload_codec::is_codec_envelope(&stored),
        "{what} is not an envelope: {text}"
    );
}

/// Assert that the posted `body` is the plaintext envelope of the run.
fn assert_plaintext_body(body: &[u8]) {
    let sent: Value = serde_json::from_slice(body).expect("the body is JSON");
    assert!(
        !autumn_harvest::payload_codec::is_codec_envelope(&sent)
            && sent.to_string().contains(CALLBACK_SECRET),
        "the receiver gets the plaintext body: {sent}"
    );
}

/// Mirrors `a_callback_payload_is_ciphertext_and_the_post_body_is_plaintext`.
/// The row holds ciphertext. The POST carries the plaintext, and the
/// signature covers the bytes that went out.
#[tokio::test]
async fn a_callback_payload_is_ciphertext_and_the_post_body_is_plaintext() {
    use autumn_harvest::completion_callback::{SIGNATURE_HEADER, sign};
    let deliverer = Scripted::new(vec![DeliveryAttempt::success(200)]);
    let mut f = Fixture::sending(deliverer.clone(), exact(3, Duration::from_millis(10)));
    f.rt.set_payload_codecs(reverse_column_codecs()).unwrap();
    let exec = f
        .complete(json!({ "refund": CALLBACK_SECRET }), "hook")
        .await;
    let rows = f.deliveries(exec);
    assert_eq!(rows.len(), 1, "{rows:?}");
    assert_ciphertext(&rows[0].payload, "completion_deliveries.payload");

    assert_eq!(f.fire().await, 1, "one delivery was due");
    assert_eq!(deliverer.call_count(), 1, "one POST");
    let (_, body, headers) = deliverer.first();
    assert_plaintext_body(&body);
    let signature = headers
        .iter()
        .find(|(name, _)| *name == SIGNATURE_HEADER)
        .map(|(_, value)| value.clone())
        .expect("a signature header");
    assert_eq!(
        signature,
        sign(&CallbackSecret::new(b"test-secret".to_vec()), &body),
        "the signature covers the bytes that were sent"
    );
    f.assert_replays(exec).await;
}

/// Mirrors `a_callback_dead_letter_is_ciphertext_and_a_redrive_posts_plaintext`.
/// The `CALLBACK` dead letter holds one envelope layer. A redrive posts
/// the plaintext once.
#[tokio::test]
async fn a_callback_dead_letter_is_ciphertext_and_a_redrive_posts_plaintext() {
    let deliverer = Scripted::new(vec![
        DeliveryAttempt::success(500),
        DeliveryAttempt::success(200),
    ]);
    let mut f = Fixture::sending(deliverer.clone(), exact(1, Duration::from_millis(10)));
    let codecs = reverse_column_codecs();
    f.rt.set_payload_codecs(codecs.clone()).unwrap();
    let exec = f
        .complete(json!({ "refund": CALLBACK_SECRET }), "hook")
        .await;
    assert_eq!(f.fire().await, 1);
    assert_eq!(f.row(exec).0, "FAILED");

    let letters = f.dead_letters(exec);
    assert_eq!(letters.len(), 1, "{letters:?}");
    assert_ciphertext(&letters[0].input, "dead_letters.input (CALLBACK)");
    let decoded = codecs
        .decode_column(&serde_json::from_str(&letters[0].input).unwrap())
        .expect("decode once");
    assert!(
        !autumn_harvest::payload_codec::is_codec_envelope(&decoded)
            && decoded.to_string().contains(CALLBACK_SECRET),
        "the dead letter holds one envelope layer: {decoded}"
    );

    let delivery: uuid::Uuid = f.delivery_id(exec).parse().unwrap();
    let posts_before = deliverer.call_count();
    assert_eq!(
        f.rt.redrive_completion_delivery(exec, delivery).unwrap(),
        DeliveryRedriveOutcome::Redriven
    );
    assert_eq!(f.fire().await, 1);
    assert_eq!(
        deliverer.call_count(),
        posts_before + 1,
        "the redrive posts once"
    );
    let (_, body, _) = deliverer.calls.lock().unwrap().last().unwrap().clone();
    assert_plaintext_body(&body);
    assert_eq!(f.row(exec).0, "DELIVERED");
    f.assert_replays(exec).await;
}
