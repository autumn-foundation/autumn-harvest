//! The history archiver of retention on the `SQLite` backend.
//!
//! Each test mirrors a Postgres test of the retention archive:
//! `archival_integration.rs` of the plugin, and
//! `retention_archive_codec_tests.rs`, `legal_hold_tests.rs` and
//! `retention_overrides_tests.rs` of the core. Retention ships each run to
//! the archiver before it removes the run. A failed or a slow archive keeps
//! the run. Each archived document replays on the core `WorkflowReplayer`.

// A `#[workflow]` must be `async`, even when its body has no `.await`.
#![allow(clippy::unused_async)]
// The `#[workflow]` macro reads its input through an underscore binding.
#![allow(clippy::used_underscore_binding)]

use std::collections::HashMap;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use autumn_harvest::history_export::HistoryExportDocument;
use autumn_harvest::payload_codec::{CodecError, PayloadCodec, PayloadCodecs, is_codec_envelope};
use autumn_harvest::payload_store::{
    PayloadOffloader, PayloadStore, PayloadStoreError, PayloadStoreFuture, is_offload_envelope,
};
use autumn_harvest::prelude::*;
use autumn_harvest::retention::{ArchiverFuture, HistoryArchiver};
use autumn_harvest::telemetry::NoOpMetrics;
use autumn_harvest::testing::{ReplayStatus, WorkflowReplayer};
use autumn_harvest_sqlite::{
    ExecutionId, PurgePolicy, PurgeReport, RunState, SqliteError, SqliteRuntime,
    purge_with_archiver_as_of,
};
use jiff::{SignedDuration, Timestamp};
use serde_json::{Value, json};

/// A string that must never reach an archive when the codec is on.
const MARKER: &str = "PLAINTEXT-MARKER-ARCHIVE";

const DAY: Duration = Duration::from_hours(24);

/// The archive timeout of each test that does not test the timeout.
const TIMEOUT: Duration = Duration::from_secs(30);

// ── Fixtures ─────────────────────────────────────────────────────────────────

#[workflow]
async fn archive_wf(_ctx: &WorkflowContext, input: Value) -> Result<Value, String> {
    Ok(input)
}

#[workflow]
async fn archive_other_wf(_ctx: &WorkflowContext, input: Value) -> Result<Value, String> {
    Ok(input)
}

/// Reads its deadline, so the history holds the deadline probe.
#[workflow(execution_timeout = "30s")]
async fn archive_deadline_wf(ctx: &WorkflowContext, _input: Value) -> Result<Value, String> {
    Ok(json!({ "deadline": ctx.deadline().map(|at| at.to_string()) }))
}

/// Reports the parent that it sees.
#[workflow]
async fn archive_child_wf(ctx: &WorkflowContext, _input: Value) -> Result<Value, String> {
    Ok(json!({ "parent": ctx.info().parent_execution_id.map(|p| p.to_string()) }))
}

#[workflow]
async fn archive_parent_wf(ctx: &WorkflowContext, input: Value) -> Result<Value, String> {
    ctx.spawn_child_workflow_raw("archive_child_wf", input)
        .await
        .map_err(|e| e.to_string())
}

/// Starts a child only when the `tier` header is `gold`. A replay with no
/// headers takes the other branch and diverges.
#[workflow]
async fn archive_header_wf(ctx: &WorkflowContext, input: Value) -> Result<Value, String> {
    if ctx.header("tier") == Some("gold") {
        return ctx
            .spawn_child_workflow_raw("archive_child_wf", input)
            .await
            .map_err(|e| e.to_string());
    }
    Ok(input)
}

fn infos() -> Vec<WorkflowInfo> {
    vec![
        archive_header_wf_info(),
        archive_wf_info(),
        archive_other_wf_info(),
        archive_deadline_wf_info(),
        archive_child_wf_info(),
        archive_parent_wf_info(),
    ]
}

fn runtime(path: &std::path::Path) -> SqliteRuntime {
    let mut rt = SqliteRuntime::open(path).unwrap();
    for info in infos() {
        rt.register_workflow(&info);
    }
    rt
}

fn temp_db() -> (tempfile::TempDir, std::path::PathBuf) {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("harvest.sqlite3");
    (dir, path)
}

/// Start `workflow` and drive it to its end.
async fn finish(rt: &mut SqliteRuntime, workflow: &str, input: Value) -> ExecutionId {
    let exec = rt.start_workflow(workflow, input).unwrap();
    let state = rt.run_until_blocked(exec).await.unwrap();
    assert!(matches!(state, RunState::Completed(_)), "{state:?}");
    exec
}

/// Two days from now, so a run closed now is two days old.
fn two_days_on() -> Timestamp {
    Timestamp::now() + SignedDuration::from_hours(48)
}

fn gone(rt: &SqliteRuntime, exec: ExecutionId) -> bool {
    matches!(rt.describe(exec), Err(SqliteError::ExecutionNotFound(_)))
}

/// One pass of a one-day policy, two days on, with `archiver`.
async fn pass(rt: &mut SqliteRuntime, archiver: &dyn HistoryArchiver) -> PurgeReport {
    let policy = PurgePolicy::new().max_age(DAY);
    purge_with_archiver_as_of(rt, two_days_on(), &policy, archiver, TIMEOUT)
        .await
        .unwrap()
}

/// An archiver that records each document. With `fail` set, each archive
/// fails. With a `sleep`, each archive waits that long first.
#[derive(Default)]
struct TestArchiver {
    docs: Mutex<Vec<HistoryExportDocument>>,
    fail: AtomicBool,
    sleep: Option<Duration>,
}

impl TestArchiver {
    fn docs(&self) -> Vec<HistoryExportDocument> {
        self.docs.lock().unwrap().clone()
    }

    fn ids(&self) -> Vec<ExecutionId> {
        self.docs().iter().map(|doc| doc.execution_id).collect()
    }
}

impl HistoryArchiver for TestArchiver {
    fn archive(&self, doc: &HistoryExportDocument) -> ArchiverFuture<'_> {
        let doc = doc.clone();
        Box::pin(async move {
            if let Some(sleep) = self.sleep {
                tokio::time::sleep(sleep).await;
            }
            if self.fail.load(Ordering::SeqCst) {
                return Err("simulated archive failure".into());
            }
            self.docs.lock().unwrap().push(doc);
            Ok(())
        })
    }
}

/// Assert that `doc` replays clean on the core replayer.
async fn assert_doc_replays(doc: &HistoryExportDocument) {
    let json = serde_json::to_string(doc).unwrap();
    let report = WorkflowReplayer::new()
        .register(infos())
        .replay_from_json(&json)
        .await
        .unwrap();
    assert!(
        matches!(report.status, ReplayStatus::ReplaySucceeded),
        "{report}"
    );
}

// ── The archive hook ─────────────────────────────────────────────────────────

/// Mirrors `archival_hook_executes_successfully_and_preserves_on_failure`.
#[tokio::test]
async fn archival_hook_executes_successfully_and_preserves_on_failure() {
    let (_dir, path) = temp_db();
    let mut rt = runtime(&path);
    let shipped = finish(&mut rt, "archive_wf", json!({ "n": 1 })).await;
    let archiver = TestArchiver::default();

    let report = pass(&mut rt, &archiver).await;
    assert_eq!(report.removed, 1, "{report:?}");
    assert!(!report.archive_failed);
    assert!(gone(&rt, shipped), "an archived run goes");
    let docs = archiver.docs();
    assert_eq!(docs.len(), 1);
    assert_eq!(docs[0].execution_id, shipped);
    assert_eq!(docs[0].workflow_name, "archive_wf");
    assert_eq!(docs[0].status.state, "COMPLETED");
    assert_eq!(docs[0].shard_id, 0);
    assert_doc_replays(&docs[0]).await;

    let kept = finish(&mut rt, "archive_wf", json!({ "n": 2 })).await;
    archiver.fail.store(true, Ordering::SeqCst);
    let report = pass(&mut rt, &archiver).await;
    assert_eq!(report.removed, 0, "a failed archive keeps the run");
    assert!(report.archive_failed, "{report:?}");
    assert!(!report.complete);
    assert!(!gone(&rt, kept));

    // The next pass archives the kept run.
    archiver.fail.store(false, Ordering::SeqCst);
    let report = pass(&mut rt, &archiver).await;
    assert_eq!(report.removed, 1, "{report:?}");
    assert_eq!(archiver.ids(), vec![shipped, kept]);
}

/// A failure stops the pass at the failed run, as the Postgres tick stops
/// its batch. A later run is not archived either.
#[tokio::test]
async fn a_failed_archive_stops_the_pass() {
    let (_dir, path) = temp_db();
    let mut rt = runtime(&path);
    let first = finish(&mut rt, "archive_wf", json!({ "n": 1 })).await;
    tokio::time::sleep(Duration::from_millis(2)).await;
    let second = finish(&mut rt, "archive_wf", json!({ "n": 2 })).await;
    let archiver = TestArchiver::default();
    archiver.fail.store(true, Ordering::SeqCst);

    let report = pass(&mut rt, &archiver).await;
    assert_eq!(report.removed, 0);
    assert!(report.archive_failed);
    assert!(!gone(&rt, first) && !gone(&rt, second));
}

/// Mirrors `archival_hook_fires_for_override_deleted_row`. The global age
/// keeps the run. Only the type override removes it, and the archiver gets
/// it first.
#[tokio::test]
async fn archival_hook_fires_for_override_deleted_row() {
    let (_dir, path) = temp_db();
    let mut rt = runtime(&path);
    let exec = finish(&mut rt, "archive_wf", json!({ "n": 1 })).await;
    let kept = finish(&mut rt, "archive_other_wf", json!({ "n": 1 })).await;
    let archiver = TestArchiver::default();
    let policy = PurgePolicy::new()
        .max_age(DAY * 30)
        .override_age("archive_wf", DAY);

    let report = purge_with_archiver_as_of(&mut rt, two_days_on(), &policy, &archiver, TIMEOUT)
        .await
        .unwrap();
    assert_eq!(report.removed, 1, "{report:?}");
    assert_eq!(archiver.ids(), vec![exec]);
    assert!(gone(&rt, exec));
    assert!(!gone(&rt, kept), "the global age keeps the other type");
}

/// Mirrors `archival_hook_times_out_and_preserves_execution`.
#[tokio::test]
async fn archival_hook_times_out_and_preserves_execution() {
    let (_dir, path) = temp_db();
    let mut rt = runtime(&path);
    let exec = finish(&mut rt, "archive_wf", json!({ "n": 1 })).await;
    let archiver = TestArchiver {
        sleep: Some(Duration::from_secs(5)),
        ..TestArchiver::default()
    };
    let policy = PurgePolicy::new().max_age(DAY);

    let started = std::time::Instant::now();
    let report = purge_with_archiver_as_of(
        &mut rt,
        two_days_on(),
        &policy,
        &archiver,
        Duration::from_millis(200),
    )
    .await
    .unwrap();
    assert!(
        started.elapsed() < Duration::from_secs(4),
        "the timeout ends the wait"
    );
    assert_eq!(report.removed, 0);
    assert!(report.archive_failed);
    assert!(!gone(&rt, exec), "a timed-out archive keeps the run");
}

/// A dry run counts the runs. It archives nothing and removes nothing, as
/// on Postgres.
#[tokio::test]
async fn a_dry_run_archives_nothing() {
    let (_dir, path) = temp_db();
    let mut rt = runtime(&path);
    let exec = finish(&mut rt, "archive_wf", json!({ "n": 1 })).await;
    let archiver = TestArchiver::default();
    let policy = PurgePolicy::new().max_age(DAY).dry_run(true);

    let report = purge_with_archiver_as_of(&mut rt, two_days_on(), &policy, &archiver, TIMEOUT)
        .await
        .unwrap();
    assert_eq!(report.removed, 1, "a dry run counts the run");
    assert!(report.dry_run);
    assert!(archiver.docs().is_empty(), "a dry run archives nothing");
    assert!(!gone(&rt, exec));
}

/// The three steps of the archive. The batch names its runs, and the commit
/// removes the archived ones.
#[tokio::test]
async fn the_three_steps_archive_then_remove() {
    let (_dir, path) = temp_db();
    let mut rt = runtime(&path);
    let exec = finish(&mut rt, "archive_wf", json!({ "n": 1 })).await;
    let policy = PurgePolicy::new().max_age(DAY);
    let archiver = TestArchiver::default();

    let mut batch = rt
        .select_archive_batch_as_of(two_days_on(), &policy)
        .unwrap()
        .expect("one candidate");
    assert_eq!(batch.executions(), vec![exec]);
    assert!(!gone(&rt, exec), "the read removes nothing");
    batch.archive(None, &archiver, TIMEOUT).await;
    assert_eq!(archiver.ids(), vec![exec]);
    assert!(!gone(&rt, exec), "the archive removes nothing");
    let report = rt.commit_archive_batch(batch).unwrap();
    assert_eq!(report.removed, 1);
    assert_eq!(report.by_workflow.get("archive_wf"), Some(&1));
    assert!(gone(&rt, exec));

    let cursor = report.next_cursor;
    let next = rt
        .select_archive_batch_as_of(two_days_on(), &policy.resume_from(cursor))
        .unwrap();
    assert!(next.is_none(), "no candidate is left");
}

// ── Codecs and offloaded payloads ────────────────────────────────────────────

/// A test cipher: XOR with one byte.
#[derive(Debug)]
struct XorCodec(u8);

impl PayloadCodec for XorCodec {
    fn codec_id(&self) -> &'static str {
        "xor"
    }
    fn encode(&self, raw: &[u8]) -> Result<Vec<u8>, CodecError> {
        Ok(raw.iter().map(|b| b ^ self.0).collect())
    }
    fn decode(&self, encoded: &[u8]) -> Result<Vec<u8>, CodecError> {
        Ok(encoded.iter().map(|b| b ^ self.0).collect())
    }
}

fn xor_codecs() -> PayloadCodecs {
    let mut codecs = PayloadCodecs::default();
    codecs.set_default(Arc::new(XorCodec(0x5a)));
    codecs
}

#[derive(Default)]
struct MemStore {
    blobs: Mutex<HashMap<String, Vec<u8>>>,
}

impl PayloadStore for MemStore {
    fn put(&self, bytes: &[u8]) -> PayloadStoreFuture<'_, String> {
        let key = format!("k{}", self.blobs.lock().unwrap().len());
        self.blobs
            .lock()
            .unwrap()
            .insert(key.clone(), bytes.to_vec());
        Box::pin(async move { Ok(key) })
    }
    fn get(&self, key: &str) -> PayloadStoreFuture<'_, Vec<u8>> {
        let found = self.blobs.lock().unwrap().get(key).cloned();
        let key = key.to_string();
        Box::pin(async move { found.ok_or_else(|| PayloadStoreError(format!("missing {key}"))) })
    }
    fn delete(&self, key: &str) -> PayloadStoreFuture<'_, ()> {
        self.blobs.lock().unwrap().remove(key);
        Box::pin(async { Ok(()) })
    }
}

/// Assert that each payload field of `doc` is a codec envelope.
fn assert_archive_is_ciphertext(doc: &HistoryExportDocument) {
    let input = &doc.events[0]["data"]["input"];
    let output = &doc.events.last().unwrap()["data"]["output"];
    assert!(is_codec_envelope(input), "input is ciphertext: {input}");
    assert!(is_codec_envelope(output), "output is ciphertext: {output}");
    assert!(
        !is_offload_envelope(input),
        "an offloaded input is inflated"
    );
    let text = serde_json::to_string(doc).unwrap();
    assert!(!text.contains(MARKER), "no plaintext in the archive");
}

/// Mirrors `retention_archive_keeps_codec_ciphertext`.
#[tokio::test]
async fn retention_archive_keeps_codec_ciphertext() {
    let (_dir, path) = temp_db();
    let mut rt = runtime(&path);
    rt.set_payload_codecs(xor_codecs()).unwrap();
    let exec = finish(&mut rt, "archive_wf", json!({ "secret": MARKER })).await;
    let archiver = TestArchiver::default();

    let report = pass(&mut rt, &archiver).await;
    assert_eq!(report.removed, 1, "{report:?}");
    let docs = archiver.docs();
    assert_eq!(docs.len(), 1);
    assert_eq!(docs[0].execution_id, exec);
    assert_archive_is_ciphertext(&docs[0]);
}

/// Mirrors `retention_archive_inflates_offloaded_ciphertext`.
///
/// The drive of this backend never offloads a history payload. So the test
/// puts an offload reference into the stored start event, as a Postgres
/// writer stores it.
#[tokio::test]
async fn retention_archive_inflates_offloaded_ciphertext() {
    let (_dir, path) = temp_db();
    let mut rt = runtime(&path);
    rt.set_payload_codecs(xor_codecs()).unwrap();
    let store = Arc::new(MemStore::default());
    let offloader = Arc::new(PayloadOffloader::new(
        Arc::clone(&store) as Arc<dyn PayloadStore>,
        16,
        Arc::new(NoOpMetrics),
    ));
    let exec = finish(
        &mut rt,
        "archive_wf",
        json!({ "secret": MARKER, "blob": "Q".repeat(1024) }),
    )
    .await;
    offload_start_input(&path, exec, &offloader).await;
    rt.set_payload_offloader(Some(offloader));
    let archiver = TestArchiver::default();

    let report = pass(&mut rt, &archiver).await;
    assert_eq!(report.removed, 1, "{report:?}");
    let docs = archiver.docs();
    assert_eq!(docs.len(), 1);
    assert_archive_is_ciphertext(&docs[0]);
}

/// Replace the input of the stored start event of `exec` with an offload
/// reference to its stored bytes.
async fn offload_start_input(
    path: &std::path::Path,
    exec: ExecutionId,
    offloader: &PayloadOffloader,
) {
    let mut raw = rusqlite::Connection::open(path).unwrap();
    let (seq, stored): (i64, String) = raw
        .query_row(
            "SELECT seq, event_json FROM harvest_events WHERE exec_id = ?1 ORDER BY seq LIMIT 1",
            [exec.to_string()],
            |row| Ok((row.get(0)?, row.get(1)?)),
        )
        .unwrap();
    let mut event: Value = serde_json::from_str(&stored).unwrap();
    assert!(is_codec_envelope(&event["data"]["input"]));
    let refs = offloader.offload_event_value(&mut event).await.unwrap();
    assert_eq!(refs.len(), 1, "the input is offloaded");
    assert!(is_offload_envelope(&event["data"]["input"]));
    autumn_harvest_sqlite::append_only::with_guard_off(&mut raw, |tx| {
        tx.execute(
            "UPDATE harvest_events SET event_json = ?1 WHERE exec_id = ?2 AND seq = ?3",
            rusqlite::params![event.to_string(), exec.to_string(), seq],
        )
    })
    .unwrap();
}

// ── Legal holds ──────────────────────────────────────────────────────────────

/// Mirrors `hold_placed_mid_tick_is_not_deleted`. A hold placed after the
/// read and before the commit keeps the run. The archiver still got it.
#[tokio::test]
async fn hold_placed_mid_tick_is_not_deleted() {
    let (_dir, path) = temp_db();
    let mut rt = runtime(&path);
    let exec = finish(&mut rt, "archive_wf", json!({ "n": 1 })).await;
    let policy = PurgePolicy::new().max_age(DAY);
    let archiver = TestArchiver::default();

    let mut batch = rt
        .select_archive_batch_as_of(two_days_on(), &policy)
        .unwrap()
        .expect("one candidate");
    batch.archive(None, &archiver, TIMEOUT).await;
    rt.set_legal_hold(exec, "mid-tick hold", None, "tester")
        .unwrap();
    let report = rt.commit_archive_batch(batch).unwrap();

    assert_eq!(report.removed, 0, "the commit sees the hold");
    assert!(!report.by_workflow.contains_key("archive_wf"));
    assert!(!gone(&rt, exec));
    assert_eq!(
        archiver.ids(),
        vec![exec],
        "the hold landed after the archive"
    );
}

/// Mirrors `held_row_is_not_archived`.
#[tokio::test]
async fn held_row_is_not_archived() {
    let (_dir, path) = temp_db();
    let mut rt = runtime(&path);
    let held = finish(&mut rt, "archive_wf", json!({ "n": 1 })).await;
    let plain = finish(&mut rt, "archive_other_wf", json!({ "n": 1 })).await;
    rt.set_legal_hold(held, "litigation", None, "tester")
        .unwrap();
    let archiver = TestArchiver::default();

    let report = pass(&mut rt, &archiver).await;
    assert_eq!(archiver.ids(), vec![plain], "a held run is never archived");
    assert_eq!(report.removed, 1);
    assert!(!report.by_workflow.contains_key("archive_wf"));
    assert!(!gone(&rt, held));
    assert!(gone(&rt, plain));
}

// ── Replay metadata ──────────────────────────────────────────────────────────

/// Mirrors `retention_archive_carries_deadline_metadata`. The archive is
/// the last copy, so it carries the timeout and the deadline of the run.
#[tokio::test]
async fn retention_archive_carries_deadline_metadata() {
    let (_dir, path) = temp_db();
    let mut rt = runtime(&path);
    let exec = finish(&mut rt, "archive_deadline_wf", json!({})).await;
    let (execution_timeout, deadline_at) = autumn_harvest_sqlite::SqliteReader::open(&path)
        .unwrap()
        .stored_replay_input(exec)
        .unwrap()
        .deadline();
    assert!(deadline_at.is_some(), "the run has a deadline");
    let archiver = TestArchiver::default();

    let report = pass(&mut rt, &archiver).await;
    assert_eq!(report.removed, 1, "{report:?}");
    let docs = archiver.docs();
    assert_eq!(docs.len(), 1);
    assert_eq!(docs[0].execution_id, exec);
    assert_eq!(docs[0].execution_timeout, execution_timeout);
    assert_eq!(
        docs[0].execution_timeout.map(|d| d.as_secs()),
        Some(30),
        "the archive carries the timeout"
    );
    assert_eq!(docs[0].deadline_at, deadline_at);
    assert_eq!(docs[0].workflow_id.as_deref(), Some(&*exec.to_string()));
    assert_doc_replays(&docs[0]).await;
}

/// Mirrors `retention_archive_carries_parent_execution_id`.
#[tokio::test]
async fn retention_archive_carries_parent_execution_id() {
    let (_dir, path) = temp_db();
    let mut rt = runtime(&path);
    let parent = finish(&mut rt, "archive_parent_wf", json!({})).await;
    let archiver = TestArchiver::default();

    let report = pass(&mut rt, &archiver).await;
    assert_eq!(report.removed, 2, "{report:?}");
    let docs = archiver.docs();
    let child = docs
        .iter()
        .find(|doc| doc.workflow_name == "archive_child_wf")
        .expect("the child is archived");
    assert_eq!(child.parent_execution_id, Some(parent));
    for doc in &docs {
        assert_doc_replays(doc).await;
    }
}

/// Mirrors the `context_headers` field of the Postgres archive document.
/// A run that branches on a header replays from its archive only with the
/// headers of the run.
#[tokio::test]
async fn retention_archive_carries_the_context_headers() {
    let (_dir, path) = temp_db();
    let mut rt = runtime(&path);
    let headers = HashMap::from([("tier".to_owned(), "gold".to_owned())]);
    let options = autumn_harvest_sqlite::StartOptions::new().context_headers(headers);
    let exec = rt
        .start_workflow_with_options("archive_header_wf", json!({}), options)
        .unwrap()
        .exec_id;
    let state = rt.run_until_blocked(exec).await.unwrap();
    assert!(matches!(state, RunState::Completed(_)), "{state:?}");
    let archiver = TestArchiver::default();

    let report = pass(&mut rt, &archiver).await;
    assert_eq!(report.removed, 2, "{report:?}");
    let docs = archiver.docs();
    let doc = docs
        .iter()
        .find(|doc| doc.execution_id == exec)
        .expect("the run is archived");
    assert_eq!(
        doc.context_headers
            .as_ref()
            .and_then(|headers| headers.get("tier"))
            .map(String::as_str),
        Some("gold"),
        "the archive carries the headers of the run"
    );
    assert_doc_replays(doc).await;
}

// ── Tenancy ──────────────────────────────────────────────────────────────────

/// Start `archive_wf` for `tenant` and drive it to its end.
async fn finish_for(rt: &mut SqliteRuntime, tenant: Option<&str>) -> ExecutionId {
    let mut options = autumn_harvest_sqlite::StartOptions::new();
    if let Some(tenant) = tenant {
        options = options.tenant(tenant);
    }
    let exec = rt
        .start_workflow_with_options("archive_wf", json!({}), options)
        .unwrap()
        .exec_id;
    let state = rt.run_until_blocked(exec).await.unwrap();
    assert!(matches!(state, RunState::Completed(_)), "{state:?}");
    exec
}

/// Mirrors `retention_archive_carries_the_run_tenant`. The archive keeps
/// the tenant of the run, so the archived-history route can scope a read.
#[tokio::test]
async fn retention_archive_carries_the_run_tenant() {
    let (_dir, path) = temp_db();
    let mut rt = runtime(&path);
    let acme = finish_for(&mut rt, Some("acme")).await;
    let plain = finish_for(&mut rt, None).await;
    let archiver = TestArchiver::default();

    let report = pass(&mut rt, &archiver).await;
    assert_eq!(report.removed, 2, "{report:?}");
    let docs = archiver.docs();
    let tenant_of = |exec| {
        docs.iter()
            .find(|doc| doc.execution_id == exec)
            .map(|doc| doc.tenant.clone())
            .expect("archived")
    };
    assert_eq!(tenant_of(acme).as_deref(), Some("acme"));
    assert_eq!(tenant_of(plain), None);
    for doc in &docs {
        assert_doc_replays(doc).await;
    }
}

/// A batch of a tenant file stamps that tenant on each run with none. A
/// run keeps its own tenant.
#[tokio::test]
async fn a_file_tenant_stamps_each_run_with_no_tenant() {
    let (_dir, path) = temp_db();
    let mut rt = runtime(&path);
    let own = finish_for(&mut rt, Some("bee")).await;
    let plain = finish_for(&mut rt, None).await;
    let archiver = TestArchiver::default();

    let mut batch = rt
        .select_archive_batch_as_of(two_days_on(), &PurgePolicy::new().max_age(DAY))
        .unwrap()
        .expect("two candidates");
    batch.set_file_tenant("acme");
    batch.archive(None, &archiver, TIMEOUT).await;
    let docs = archiver.docs();
    let tenant_of = |exec| {
        docs.iter()
            .find(|doc| doc.execution_id == exec)
            .and_then(|doc| doc.tenant.clone())
    };
    assert_eq!(tenant_of(own).as_deref(), Some("bee"));
    assert_eq!(tenant_of(plain).as_deref(), Some("acme"));
}

// ── Completion deliveries ────────────────────────────────────────────────────

/// Insert the delivery row `index` in `state` for the run `exec`, which may
/// not exist. Returns the row id.
fn insert_delivery(path: &std::path::Path, exec: &str, index: i64, state: &str) -> String {
    let id = uuid::Uuid::new_v4().to_string();
    rusqlite::Connection::open(path)
        .unwrap()
        .execute(
            "INSERT INTO harvest_completion_deliveries \
               (id, exec_id, callback_index, workflow_name, workflow_id, target_url, \
                event_filter, terminal_state, payload, state, attempt, max_attempts, \
                retry_policy, next_attempt_at, created_at_us, updated_at_us) \
             VALUES (?1, ?2, ?3, 'archive_wf', 'a', 'https://receiver.example.com/hook', \
                     '{\"type\":\"AnyTerminal\"}', 'COMPLETED', '{}', ?4, 1, 5, '{}', \
                     0, 0, 0)",
            rusqlite::params![id, exec, index, state],
        )
        .unwrap();
    id
}

/// The ids of the delivery rows of the file, in order.
fn delivery_ids(path: &std::path::Path) -> Vec<String> {
    let raw = rusqlite::Connection::open(path).unwrap();
    let mut stmt = raw
        .prepare("SELECT id FROM harvest_completion_deliveries ORDER BY id")
        .unwrap();
    stmt.query_map([], |r| r.get(0))
        .unwrap()
        .collect::<Result<_, _>>()
        .unwrap()
}

/// A pass with an archiver keeps the callback rules of a pass with none. A
/// `DELIVERED` row goes with its run, and a `FAILED` row stays. The pass
/// also reclaims an orphaned `DELIVERED` row, as each Postgres tick does.
#[tokio::test]
async fn an_archive_pass_keeps_the_completion_delivery_rules() {
    let (_dir, path) = temp_db();
    let mut rt = runtime(&path);
    let exec = finish(&mut rt, "archive_wf", json!({ "n": 1 })).await;
    let run = exec.to_string();
    insert_delivery(&path, &run, 0, "DELIVERED");
    let failed = insert_delivery(&path, &run, 1, "FAILED");
    insert_delivery(&path, &uuid::Uuid::new_v4().to_string(), 0, "DELIVERED");
    let archiver = TestArchiver::default();

    let report = pass(&mut rt, &archiver).await;

    assert_eq!(report.removed, 1, "{report:?}");
    assert_eq!(report.reclaimed_deliveries, 1, "{report:?}");
    assert_eq!(delivery_ids(&path), vec![failed]);
    assert_doc_replays(&archiver.docs()[0]).await;
}
