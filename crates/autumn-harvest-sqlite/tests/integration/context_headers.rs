//! Ambient context headers on the `SQLite` backend.
//!
//! A start attaches a string map to the run. The workflow, each activity and
//! each local activity read it. A child, a continue-as-new, a retry, a reset,
//! a fork and a rerun keep it, as on Postgres. A held start keeps it until
//! its fire. A query, an export and an archive give it to the replay. An
//! erasure clears it, as the Postgres row scrub does.
//!
//! These tests mirror `context_headers_tests.rs`, the header tests of
//! `codec_column_coverage_tests.rs` and the start tests of
//! `start_throttle_integration.rs`. The run columns of this backend hold
//! plain values, so the headers are stored as plain JSON.

// The `#[workflow]` macro references its input param through expansion.
#![allow(clippy::used_underscore_binding)]
// A `#[workflow]` must be `async`, even with no `.await`.
#![allow(clippy::unused_async)]

use std::collections::HashMap;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicU32, Ordering};
use std::time::Duration;

use autumn_harvest::batch_start::BatchStartItem;
use autumn_harvest::fork_plan::WorkflowForkRequest;
use autumn_harvest::policy::{JitterPolicy, RetryPolicy};
use autumn_harvest::prelude::*;
use autumn_harvest::reset_plan::{ResetSignalReapplyPolicy, WorkflowResetRequest};
use autumn_harvest::testing::{HistorySnapshot, ReplayStatus, WorkflowReplayer};
use autumn_harvest_sqlite::{
    ActivitySpec, Admission, BatchStartReport, BatchStartRequest, ExecutionFilter, ExecutionId,
    ReplayInput, RunState, SqliteRerunRequest, SqliteRuntime, StartOptions,
};
use serde_json::{Value, json};

// ── Workflows ───────────────────────────────────────────────────────────────

/// Returns the `tier` header that it sees, and registers a `tier` query
/// that answers it. Waits for `go` when `input.wait` is true. Continues as
/// new once when `input.continue` is true.
#[workflow]
async fn hdr_wf(ctx: &WorkflowContext, input: Value) -> Result<Value, String> {
    let tier = ctx.header("tier").map(str::to_owned);
    let seen = tier.clone();
    ctx.register_query("tier", move || json!(seen));
    if input["wait"] == json!(true) {
        ctx.wait_for_signal("go").await.map_err(|e| e.to_string())?;
    }
    if input["continue"] == json!(true) {
        ctx.continue_as_new(json!({}))
            .await
            .map_err(|e| e.to_string())?;
        unreachable!("continue_as_new does not resolve");
    }
    Ok(json!({ "tier": tier }))
}

/// Reads the `tier` header in an activity.
#[activity]
async fn hdr_remote(ctx: &ActivityContext, _input: Value) -> Result<Value, String> {
    Ok(json!(ctx.header("tier")))
}

/// Reads the `tier` header in a local activity.
#[activity(local = true)]
async fn hdr_local(ctx: &ActivityContext, _input: Value) -> Result<Value, String> {
    Ok(json!(ctx.header("tier")))
}

/// Returns the `tier` header of its activity and of its local activity.
#[workflow]
async fn hdr_activities(ctx: &WorkflowContext, _input: Value) -> Result<Value, String> {
    let remote: Value = ctx
        .execute_activity(&hdr_remote_info(), json!(null))
        .await
        .map_err(|e| e.to_string())?;
    let local: Value = ctx
        .execute_local_activity(&hdr_local_info(), json!(null))
        .await
        .map_err(|e| e.to_string())?;
    Ok(json!({ "remote": remote, "local": local }))
}

/// Starts `hdr_wf` as an awaited child and returns its result.
#[workflow]
async fn hdr_parent(ctx: &WorkflowContext, _input: Value) -> Result<Value, String> {
    ctx.spawn_child_workflow_raw("hdr_wf", json!({}))
        .await
        .map_err(|e| e.to_string())
}

/// Fails its first attempt. Its retry returns the `tier` header.
#[workflow(retry = no_jitter(2))]
async fn hdr_flaky(ctx: &WorkflowContext, _input: Value) -> Result<Value, String> {
    let attempt = ctx
        .execute_activity_raw("hdr_attempt", json!(null), "default")
        .await
        .map_err(|e| e.to_string())?;
    if attempt == json!(1) {
        return Err("first attempt fails".to_string());
    }
    Ok(json!({ "tier": ctx.header("tier") }))
}

/// A debounced start on `input.k`.
#[workflow(debounce(key = "input.k", window = "2s"))]
async fn hdr_debounced(ctx: &WorkflowContext, _input: Value) -> Result<Value, String> {
    Ok(json!({ "tier": ctx.header("tier") }))
}

/// A batched start on `input.k`. Two items flush the batch.
#[workflow(batch(key = "input.k", max_size = 2, max_wait = "10s"))]
async fn hdr_batched(ctx: &WorkflowContext, _input: Value) -> Result<Value, String> {
    Ok(json!({ "tier": ctx.header("tier") }))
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
        hdr_wf_info(),
        hdr_activities_info(),
        hdr_parent_info(),
        hdr_flaky_info(),
        hdr_debounced_info(),
        hdr_batched_info(),
    ]
}

fn headers(tier: &str) -> HashMap<String, String> {
    HashMap::from([("tier".to_string(), tier.to_string())])
}

// ── Fixture ─────────────────────────────────────────────────────────────────

/// A runtime on a file with every workflow of this file.
struct Fixture {
    _dir: tempfile::TempDir,
    path: PathBuf,
    rt: SqliteRuntime,
}

impl Fixture {
    fn new() -> Self {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("h.db");
        let rt = runtime(&path);
        Self {
            _dir: dir,
            path,
            rt,
        }
    }

    /// Start `name` with `input` and the `tier` header, then drive it until
    /// it blocks.
    async fn run(&mut self, name: &str, input: Value, tier: &str) -> (ExecutionId, RunState) {
        let options = StartOptions::new().context_headers(headers(tier));
        let exec = self
            .rt
            .start_workflow_with_options(name, input, options)
            .unwrap()
            .exec_id;
        let state = self.rt.run_until_blocked(exec).await.unwrap();
        (exec, state)
    }

    /// The stored header cell of `exec`, parsed.
    fn stored(&self, exec: ExecutionId) -> Option<Value> {
        raw(&self.path)
            .query_row(
                "SELECT context_headers FROM harvest_executions WHERE exec_id = ?1",
                [exec.to_string()],
                |r| r.get::<_, Option<String>>(0),
            )
            .unwrap()
            .map(|text| serde_json::from_str(&text).unwrap())
    }

    /// The run of this file other than `first`.
    fn other_run(&self, first: ExecutionId) -> ExecutionId {
        self.rt
            .list_executions(&ExecutionFilter::default())
            .unwrap()
            .executions
            .into_iter()
            .filter_map(|summary| summary.execution_id())
            .find(|exec| *exec != first)
            .expect("a second run")
    }

    /// Check that the stored history of `exec` replays on the core engine
    /// with the stored headers, as an exported fixture does.
    fn assert_replays(&self, exec: ExecutionId) -> impl Future<Output = ()> + Send + use<> {
        let replay = ReplayInput::load(&raw(&self.path), exec).unwrap();
        let (execution_timeout, deadline_at) = replay.deadline();
        let snapshot = HistorySnapshot {
            workflow_name: replay.workflow_name().to_owned(),
            execution_id: exec,
            parent_execution_id: replay.parent(),
            execution_timeout,
            deadline_at,
            events: replay.history().to_vec(),
            context_headers: replay.context_headers().cloned(),
            start_provenance: None,
            workflow_id: Some(replay.workflow_id().to_owned()),
            queue_name: None,
        };
        async move {
            let json = serde_json::to_string(&snapshot).unwrap();
            let report = WorkflowReplayer::new()
                .register(infos())
                .replay_from_json(&json)
                .await
                .unwrap();
            assert!(
                matches!(report.status, ReplayStatus::ReplaySucceeded),
                "the history must replay with its headers:\n{report}"
            );
        }
    }
}

fn runtime(path: &Path) -> SqliteRuntime {
    let mut rt = SqliteRuntime::open(path).unwrap();
    for info in infos() {
        rt.register_workflow(&info);
    }
    rt.register_activity(&hdr_remote_info());
    rt.register_activity(&hdr_local_info());
    let attempts = Arc::new(AtomicU32::new(0));
    rt.register_activity_raw(
        "hdr_attempt",
        ActivitySpec::new(1, move |_| {
            Ok(json!(attempts.fetch_add(1, Ordering::SeqCst) + 1))
        }),
    );
    rt
}

fn raw(path: &Path) -> rusqlite::Connection {
    let conn = rusqlite::Connection::open(path).unwrap();
    conn.busy_timeout(Duration::from_secs(5)).unwrap();
    conn
}

fn completed(state: &RunState) -> &Value {
    match state {
        RunState::Completed(value) => value,
        other => panic!("expected a completed run, got {other:?}"),
    }
}

// ── The start and the drive ─────────────────────────────────────────────────

/// Mirrors `context_headers_accessible_after_with_context_headers`: the
/// workflow reads the headers of its start.
#[tokio::test]
async fn a_workflow_reads_the_headers_of_its_start() {
    let mut f = Fixture::new();
    let (exec, state) = f.run("hdr_wf", json!({}), "premium").await;
    assert_eq!(completed(&state), &json!({ "tier": "premium" }));
    assert_eq!(f.stored(exec), Some(json!({ "tier": "premium" })));
    f.assert_replays(exec).await;
}

/// Mirrors `context_headers_empty_map_on_default_workflow_context`: a start
/// with no headers stores none, and the workflow sees an empty map.
#[tokio::test]
async fn a_start_with_no_headers_stores_none() {
    let mut f = Fixture::new();
    let exec = f.rt.start_workflow("hdr_wf", json!({})).unwrap();
    let state = f.rt.run_until_blocked(exec).await.unwrap();
    assert_eq!(completed(&state), &json!({ "tier": null }));
    assert_eq!(f.stored(exec), None);
}

/// The headers survive each cycle of a run that waits, as the drive reads
/// them again from the row.
#[tokio::test]
async fn a_waiting_run_reads_the_headers_on_each_cycle() {
    let mut f = Fixture::new();
    let (exec, state) = f.run("hdr_wf", json!({ "wait": true }), "gold").await;
    assert!(matches!(state, RunState::WaitingSignal(_)), "{state:?}");
    f.rt.send_signal(exec, "go", json!(null)).unwrap();
    let state = f.rt.run_until_blocked(exec).await.unwrap();
    assert_eq!(completed(&state), &json!({ "tier": "gold" }));
    f.assert_replays(exec).await;
}

/// Mirrors `context_headers_are_ciphertext_and_handlers_read_plaintext`
/// for the handlers: an activity and a local activity read the headers of
/// their run.
#[tokio::test]
async fn an_activity_and_a_local_activity_read_the_headers() {
    let mut f = Fixture::new();
    let (exec, state) = f.run("hdr_activities", json!({}), "premium").await;
    assert_eq!(
        completed(&state),
        &json!({ "remote": "premium", "local": "premium" })
    );
    f.assert_replays(exec).await;
}

/// Mirrors `a_child_workflow_inherits_the_encoded_headers_one_layer_deep`:
/// a child inherits the headers of its parent.
#[tokio::test]
async fn a_child_inherits_the_headers_of_its_parent() {
    let mut f = Fixture::new();
    let (parent, state) = f.run("hdr_parent", json!({}), "premium").await;
    assert_eq!(completed(&state), &json!({ "tier": "premium" }));
    let child = f.other_run(parent);
    assert_eq!(f.stored(child), Some(json!({ "tier": "premium" })));
    f.assert_replays(parent).await;
    f.assert_replays(child).await;
}

/// Mirrors `a_workflow_retry_keeps_the_headers_one_layer_deep`.
#[tokio::test]
async fn a_workflow_retry_keeps_the_headers() {
    let mut f = Fixture::new();
    let (first, _) = f.run("hdr_flaky", json!({}), "premium").await;
    let retry = f.other_run(first);
    let state = f.rt.run_until_blocked(retry).await.unwrap();
    assert_eq!(completed(&state), &json!({ "tier": "premium" }));
    assert_eq!(f.stored(retry), Some(json!({ "tier": "premium" })));
    f.assert_replays(retry).await;
}

/// A continue-as-new successor keeps the headers, as on Postgres.
#[tokio::test]
async fn a_continue_as_new_keeps_the_headers() {
    let mut f = Fixture::new();
    let (first, _) = f
        .run("hdr_wf", json!({ "continue": true }), "premium")
        .await;
    let successor = f.other_run(first);
    let state = f.rt.run_until_blocked(successor).await.unwrap();
    assert_eq!(completed(&state), &json!({ "tier": "premium" }));
    assert_eq!(f.stored(successor), Some(json!({ "tier": "premium" })));
}

// ── Operator starts ─────────────────────────────────────────────────────────

/// A reset run keeps the headers of its source, as on Postgres.
#[tokio::test]
async fn a_reset_keeps_the_headers() {
    let mut f = Fixture::new();
    let (source, _) = f.run("hdr_wf", json!({ "wait": true }), "premium").await;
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
    assert_eq!(f.stored(exec), Some(json!({ "tier": "premium" })));
    f.rt.send_signal(exec, "go", json!(null)).unwrap();
    let state = f.rt.run_until_blocked(exec).await.unwrap();
    assert_eq!(completed(&state), &json!({ "tier": "premium" }));
}

/// A fork keeps the headers of its source, as the Postgres fork row does.
#[tokio::test]
async fn a_fork_keeps_the_headers() {
    let mut f = Fixture::new();
    let (source, _) = f.run("hdr_wf", json!({}), "premium").await;
    let fork =
        f.rt.fork(
            source,
            WorkflowForkRequest {
                reason: "what-if".to_string(),
                ..WorkflowForkRequest::default()
            },
        )
        .unwrap();
    let exec = fork.new_exec_id;
    assert_eq!(f.stored(exec), Some(json!({ "tier": "premium" })));
    let state = f.rt.run_until_blocked(exec).await.unwrap();
    assert_eq!(completed(&state), &json!({ "tier": "premium" }));
}

/// Mirrors `a_rerun_keeps_the_headers_one_layer_deep_and_fails_on_a_cell_it_cannot_read`
/// for a cell that reads.
#[tokio::test]
async fn a_rerun_keeps_the_headers() {
    let mut f = Fixture::new();
    let (source, _) = f.run("hdr_wf", json!({}), "premium").await;
    let rerun = f.rt.rerun(source, SqliteRerunRequest::default()).unwrap();
    assert_eq!(f.stored(rerun.exec_id), Some(json!({ "tier": "premium" })));
    let state = f.rt.run_until_blocked(rerun.exec_id).await.unwrap();
    assert_eq!(completed(&state), &json!({ "tier": "premium" }));
}

// ── Held starts and batches ─────────────────────────────────────────────────

/// Mirrors `buffered_start_headers_are_ciphertext_and_the_fire_starts_with_plaintext`:
/// a debounced start keeps its headers until the fire.
#[tokio::test]
async fn a_debounced_start_keeps_the_headers_until_the_fire() {
    let mut f = Fixture::new();
    let options = StartOptions::new().context_headers(headers("premium"));
    let Admission::Debounced(held) =
        f.rt.admit_start("hdr_debounced", json!({ "k": "a" }), options)
            .unwrap()
    else {
        panic!("a keyed start is debounced");
    };
    let now = jiff::Timestamp::now().as_millisecond();
    f.rt.set_clock(move || jiff::Timestamp::from_millisecond(now + 3_000).unwrap());
    f.rt.run_until_idle().await.unwrap();
    let exec =
        f.rt.newest_run_of_key("hdr_debounced", &held.workflow_id)
            .unwrap()
            .expect("the fire starts one run");
    assert_eq!(f.stored(exec), Some(json!({ "tier": "premium" })));
    let state = f.rt.run_until_blocked(exec).await.unwrap();
    assert_eq!(completed(&state), &json!({ "tier": "premium" }));
}

/// Mirrors `batched_start_headers_are_ciphertext_and_both_start_paths_decode_them`:
/// a held batch keeps the headers of its first admission.
#[tokio::test]
async fn a_batched_start_keeps_the_headers_of_its_first_admission() {
    let mut f = Fixture::new();
    let mut flushed = None;
    for tier in ["premium", "basic"] {
        let options = StartOptions::new().context_headers(headers(tier));
        let Admission::Batched(batch) =
            f.rt.admit_start("hdr_batched", json!({ "k": "a" }), options)
                .unwrap()
        else {
            panic!("a keyed start is batched");
        };
        flushed = batch.flushed;
    }
    let exec = flushed.expect("the second item flushes the batch");
    assert_eq!(f.stored(exec), Some(json!({ "tier": "premium" })));
    let state = f.rt.run_until_blocked(exec).await.unwrap();
    assert_eq!(completed(&state), &json!({ "tier": "premium" }));
}

/// The Postgres batch start route passes the headers of each item to its
/// run. This backend refused them before.
#[tokio::test]
async fn a_batch_start_item_keeps_its_headers() {
    let mut f = Fixture::new();
    let item = |id: &str, tier: Option<&str>| BatchStartItem {
        workflow_name: "hdr_wf".to_string(),
        workflow_id: Some(id.to_string()),
        input: Some(json!({})),
        search_attributes: None,
        idempotency_key: None,
        context_headers: tier.map(headers),
        priority: None,
        fairness_key: None,
    };
    for atomic in [false, true] {
        let suffix = if atomic { "atomic" } else { "best-effort" };
        let report =
            f.rt.batch_start(&BatchStartRequest {
                items: vec![
                    item(&format!("a-{suffix}"), Some("premium")),
                    item(&format!("b-{suffix}"), None),
                ],
                atomic,
            })
            .unwrap();
        let BatchStartReport::Results(results) = report else {
            panic!("the batch starts: {report:?}");
        };
        assert!(
            results.iter().all(|result| result.error.is_none()),
            "{results:?}"
        );
        let exec = |index: usize| -> ExecutionId {
            results[index]
                .execution_id
                .as_deref()
                .expect("a started item")
                .parse()
                .unwrap()
        };
        assert_eq!(f.stored(exec(0)), Some(json!({ "tier": "premium" })));
        assert_eq!(f.stored(exec(1)), None);
        let state = f.rt.run_until_blocked(exec(0)).await.unwrap();
        assert_eq!(completed(&state), &json!({ "tier": "premium" }));
    }
}

// ── Reads ───────────────────────────────────────────────────────────────────

/// A query replays with the headers of the run, as the Postgres query
/// hydration threads them.
#[tokio::test]
async fn a_query_replays_with_the_headers() {
    let mut f = Fixture::new();
    let (exec, _) = f.run("hdr_wf", json!({ "wait": true }), "premium").await;
    let answer = f.rt.query(exec, "tier", json!(null)).await.unwrap();
    assert_eq!(answer, json!("premium"));
}

/// Mirrors `history_snapshot_context_headers_round_trips`: the replay input
/// of an export carries the stored headers.
#[tokio::test]
async fn the_replay_input_carries_the_headers() {
    let mut f = Fixture::new();
    let (exec, _) = f.run("hdr_wf", json!({}), "premium").await;
    let replay = ReplayInput::load_stored(&raw(&f.path), exec).unwrap();
    assert_eq!(replay.context_headers(), Some(&headers("premium")));
    let (plain, _) = {
        let exec = f.rt.start_workflow("hdr_wf", json!({})).unwrap();
        (exec, f.rt.run_until_blocked(exec).await.unwrap())
    };
    let replay = ReplayInput::load_stored(&raw(&f.path), plain).unwrap();
    assert_eq!(replay.context_headers(), None);
}

// ── Erasure and the schema ──────────────────────────────────────────────────

/// The Postgres row scrub clears the headers, so an erasure clears them
/// here too.
#[tokio::test]
async fn an_erasure_clears_the_headers() {
    let mut f = Fixture::new();
    let (exec, _) = f.run("hdr_wf", json!({}), "premium").await;
    assert!(f.stored(exec).is_some());
    f.rt.erase_workflow_payloads(exec, "gdpr").unwrap();
    assert_eq!(f.stored(exec), None);
}

/// A file from before the column gains it on open. Its old rows have no
/// headers.
#[tokio::test]
async fn an_old_file_gains_the_column_on_open() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("old.db");
    let exec = {
        let mut rt = runtime(&path);
        let exec = rt.start_workflow("hdr_wf", json!({})).unwrap();
        rt.run_until_blocked(exec).await.unwrap();
        exec
    };
    raw(&path)
        .execute(
            "ALTER TABLE harvest_executions DROP COLUMN context_headers",
            [],
        )
        .unwrap();
    let mut rt = runtime(&path);
    let headers_of = |exec: ExecutionId| -> Option<String> {
        raw(&path)
            .query_row(
                "SELECT context_headers FROM harvest_executions WHERE exec_id = ?1",
                [exec.to_string()],
                |r| r.get(0),
            )
            .unwrap()
    };
    assert_eq!(headers_of(exec), None);
    let options = StartOptions::new().context_headers(headers("premium"));
    let fresh = rt
        .start_workflow_with_options("hdr_wf", json!({}), options)
        .unwrap()
        .exec_id;
    let state = rt.run_until_blocked(fresh).await.unwrap();
    assert_eq!(completed(&state), &json!({ "tier": "premium" }));
    assert!(headers_of(fresh).is_some());
}
