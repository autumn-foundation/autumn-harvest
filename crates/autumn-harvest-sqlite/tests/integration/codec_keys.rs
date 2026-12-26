//! The activation and the retirement of a codec key with the durable key
//! state, on the `SQLite` backend.
//!
//! Each test mirrors a Postgres test of `codec_rotation_db_tests.rs` by name,
//! or names the Postgres rule that it holds. A file is one shard. The tests
//! with many files hold the Postgres rule that every shard must agree. A
//! tenant file, two slot files and the control file each count.

// A `#[workflow]` must be `async`, even when its body has no `.await`.
#![allow(clippy::unused_async)]

use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex, OnceLock};
use std::time::Duration;

use autumn_harvest::codec_key_state::WorkerCapability;
use autumn_harvest::codec_rotation::FleetWriteFence;
use autumn_harvest::error::HarvestError;
use autumn_harvest::event::WorkflowEvent;
use autumn_harvest::payload_codec::{CodecError, PayloadCodec, PayloadCodecs};
use autumn_harvest::prelude::*;
use autumn_harvest::testing::{ReplayStatus, WorkflowReplayer};
use autumn_harvest_sqlite::codec_keys::{
    CodecKeyFile, CodecKeyFiles, LiveWorkers, NoWorkerRegistry,
};
use autumn_harvest_sqlite::{RunState, SqliteRuntime};
use jiff::{SignedDuration, Timestamp};
use rusqlite::{Connection, params};
use serde_json::{Value, json};

/// The shard of the control file in slot mode.
const CONTROL: i32 = 0xFFFF;

// ── codecs ───────────────────────────────────────────────────────────────────

/// Two instances differ only in key material, as in the Postgres file.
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

/// A registry with `k1` (outgoing) and `k2` (incoming), active on `k1`.
fn two_key_registry() -> PayloadCodecs {
    let codecs = PayloadCodecs::default();
    codecs.register_key("k1", Arc::new(XorCodec(0x11))).unwrap();
    codecs.register_key("k2", Arc::new(XorCodec(0x22))).unwrap();
    codecs.set_active_key("k1").unwrap();
    codecs
}

// ── workflows ────────────────────────────────────────────────────────────────

/// Returns its input.
#[workflow]
async fn keyed_echo(_ctx: &WorkflowContext, input: Value) -> Result<Value, String> {
    Ok(input)
}

// ── harness ──────────────────────────────────────────────────────────────────

/// A clock that a test moves by hand.
#[derive(Clone)]
struct TestClock(Arc<Mutex<Timestamp>>);

impl TestClock {
    fn new() -> Self {
        Self(Arc::new(Mutex::new(Timestamp::now())))
    }

    fn now(&self) -> Timestamp {
        *self.0.lock().unwrap()
    }

    fn advance(&self, by: Duration) {
        let mut now = self.0.lock().unwrap();
        *now = now
            .checked_add(SignedDuration::try_from(by).unwrap())
            .unwrap();
    }
}

/// A runtime on `path` that writes with `codecs`.
fn runtime(path: &Path, codecs: &PayloadCodecs) -> SqliteRuntime {
    let mut rt = SqliteRuntime::open(path).unwrap();
    rt.register_workflow(&keyed_echo_info());
    rt.set_payload_codecs(codecs.clone()).unwrap();
    rt
}

/// A new Harvest file at `dir/name`. The runtime closes before the return.
fn harvest_file(dir: &Path, name: &str) -> PathBuf {
    let path = dir.join(name);
    drop(SqliteRuntime::open(&path).unwrap());
    path
}

/// Run `keyed_echo` to its end under the active key of `codecs`. The
/// history replays.
async fn completed_run(path: &Path, codecs: &PayloadCodecs, input: Value) -> ExecutionId {
    let mut rt = runtime(path, codecs);
    let exec = rt.start_workflow("keyed_echo", input).unwrap();
    let state = rt.run_until_blocked(exec).await.unwrap();
    assert!(matches!(state, RunState::Completed(_)), "{state:?}");
    assert_replays(rt.load_history(exec).unwrap()).await;
    exec
}

/// Replay `history` on the core replayer.
async fn assert_replays(history: Vec<WorkflowEvent>) {
    let report = WorkflowReplayer::new()
        .register(vec![keyed_echo_info()])
        .replay_from_events(history)
        .await;
    assert!(
        matches!(report.status, ReplayStatus::ReplaySucceeded),
        "{report}"
    );
}

/// One batch of the sweep on `path`, as the driver tick runs it.
fn sweep(path: &Path, codecs: &PayloadCodecs) {
    let mut rt = runtime(path, codecs);
    rt.sweep_codec_reencryption_once(1000).unwrap();
}

/// Insert one `WorkflowStarted` row whose input is under `key_id`.
fn insert_under_key(path: &Path, codecs: &PayloadCodecs, key_id: &str) {
    let restore = codecs.active_key_id();
    codecs.set_active_key(key_id).unwrap();
    let input = codecs.encode_payload(&json!({"straggler": true})).unwrap();
    codecs.set_active_key(&restore).unwrap();
    let event = json!({
        "type": "WorkflowStarted",
        "data": {"input": input, "timestamp": "2026-08-31T00:00:00Z"}
    });
    Connection::open(path)
        .unwrap()
        .execute(
            "INSERT INTO harvest_events (exec_id, seq, event_json) VALUES (?1, 0, ?2)",
            params![ExecutionId::new().to_string(), event.to_string()],
        )
        .unwrap();
}

/// The durable state of `key_id` in the file at `path`.
fn key_state(path: &Path, key_id: &str) -> Option<String> {
    let conn = Connection::open(path).unwrap();
    let present: bool = conn
        .query_row(
            "SELECT COUNT(*) > 0 FROM sqlite_master WHERE name = 'harvest_codec_key_state'",
            [],
            |r| r.get(0),
        )
        .unwrap();
    if !present {
        return None;
    }
    conn.query_row(
        "SELECT state FROM harvest_codec_key_state WHERE key_id = ?1",
        [key_id],
        |r| r.get(0),
    )
    .ok()
}

/// One file of shard `0`, the lone file of a deployment.
fn lone(dir: &Path) -> (CodecKeyFiles, Vec<CodecKeyFile>, PathBuf) {
    let path = harvest_file(dir, "harvest.db");
    let files = vec![CodecKeyFile::new(0, &path)];
    (CodecKeyFiles::new(files.clone()), files, path)
}

/// A tenant file, two slot files and the control file.
fn fleet(dir: &Path) -> Vec<CodecKeyFile> {
    [
        (0, "tenant-acme.db"),
        (4096, "slot-4096.db"),
        (8192, "slot-8192.db"),
        (CONTROL, "control.db"),
    ]
    .into_iter()
    .map(|(shard, name)| CodecKeyFile::new(shard, harvest_file(dir, name)))
    .collect()
}

/// The live workers of a test registry, the same on each file.
struct Workers(Vec<WorkerCapability>);

impl Workers {
    fn one(worker_id: &str, labels: Value) -> Self {
        Self(vec![WorkerCapability {
            worker_id: worker_id.to_string(),
            host: "test-host".to_string(),
            labels,
        }])
    }
}

impl LiveWorkers for Workers {
    fn live_workers(&self, _file: &CodecKeyFile) -> Result<Vec<WorkerCapability>, String> {
        Ok(self.0.clone())
    }
}

/// Activate `key_id` on `files` with no worker registry.
fn activate(files: &CodecKeyFiles, expected: &[CodecKeyFile], codecs: &PayloadCodecs, key: &str) {
    files
        .activate_codec_key(expected, codecs, key, &NoWorkerRegistry)
        .expect("no live workers to block activation");
}

fn retirement_block(
    err: HarvestError,
) -> (String, Vec<autumn_harvest::error::CodecKeyShardRemainder>) {
    match err {
        HarvestError::CodecKeyRetirementBlocked { key_id, remaining } => (key_id, remaining),
        other => panic!("expected CodecKeyRetirementBlocked, got {other:?}"),
    }
}

// ── the fail-closed retirement gate ──────────────────────────────────────────

/// Mirrors `retirement_is_refused_while_rows_remain_and_succeeds_at_zero`.
#[tokio::test]
async fn retirement_is_refused_while_rows_remain_and_succeeds_at_zero() {
    let dir = tempfile::tempdir().unwrap();
    let (files, shards, path) = lone(dir.path());
    let codecs = two_key_registry();
    let exec = completed_run(&path, &codecs, json!({"a": 1})).await;
    codecs.set_active_key("k2").unwrap();

    let err = files
        .retire_codec_key(
            &shards,
            &codecs,
            "k1",
            FleetWriteFence::ConfirmedByOperator,
            Duration::ZERO,
            Duration::ZERO,
        )
        .expect_err("retirement must be refused while a row remains");
    let (key_id, remaining) = retirement_block(err);
    assert_eq!(key_id, "k1");
    assert_eq!(remaining.len(), 1);
    assert_eq!(remaining[0].shard_id, 0);
    assert!(remaining[0].rows > 0, "the error names the remaining count");
    assert!(remaining[0].reachable);
    assert!(
        codecs.codec_for_key("k1").is_some(),
        "a refused retirement must not drop the key"
    );

    sweep(&path, &codecs);
    let rt = runtime(&path, &codecs);
    assert_replays(rt.load_history(exec).unwrap()).await;
    drop(rt);

    files
        .retire_codec_key(
            &shards,
            &codecs,
            "k1",
            FleetWriteFence::ConfirmedByOperator,
            Duration::ZERO,
            Duration::ZERO,
        )
        .expect("retirement must succeed at exactly zero remaining rows");
    assert!(codecs.codec_for_key("k1").is_none());
}

/// Mirrors `retirement_waits_for_the_staleness_window_even_at_a_zero_census`.
/// The clock of the files moves by hand, so the test does not sleep.
#[tokio::test]
async fn retirement_waits_for_the_staleness_window_even_at_a_zero_census() {
    let dir = tempfile::tempdir().unwrap();
    let (files, shards, _path) = lone(dir.path());
    let clock = TestClock::new();
    let files = files.with_clock({
        let clock = clock.clone();
        move || clock.now()
    });
    let codecs = two_key_registry();

    activate(&files, &shards, &codecs, "k1");
    activate(&files, &shards, &codecs, "k2");
    assert_eq!(codecs.active_key_id(), "k2");

    let window = Duration::from_secs(60);
    clock.advance(Duration::from_secs(30));
    let err = files
        .retire_codec_key(
            &shards,
            &codecs,
            "k1",
            FleetWriteFence::NotConfirmed,
            window,
            Duration::ZERO,
        )
        .expect_err("the staleness window has not elapsed yet");
    let (_, remaining) = retirement_block(err);
    assert!(
        remaining
            .iter()
            .all(|r| r.reason.as_deref().is_some_and(|r| r.contains("staleness"))),
        "{remaining:?}"
    );
    assert!(codecs.codec_for_key("k1").is_some());

    clock.advance(Duration::from_secs(31));
    files
        .retire_codec_key(
            &shards,
            &codecs,
            "k1",
            FleetWriteFence::NotConfirmed,
            window,
            Duration::ZERO,
        )
        .expect("the window has now elapsed and the census is zero");
    assert!(codecs.codec_for_key("k1").is_none());
}

/// Mirrors `retirement_via_the_structural_gate_refuses_a_purely_local_flip`.
#[tokio::test]
async fn retirement_via_the_structural_gate_refuses_a_purely_local_flip() {
    let dir = tempfile::tempdir().unwrap();
    let (files, shards, _path) = lone(dir.path());
    let codecs = two_key_registry();
    codecs.set_active_key("k2").expect("local-only flip");

    let err = files
        .retire_codec_key(
            &shards,
            &codecs,
            "k1",
            FleetWriteFence::NotConfirmed,
            Duration::ZERO,
            Duration::ZERO,
        )
        .expect_err("no durable key state was ever written for k1");
    let (_, remaining) = retirement_block(err);
    assert!(
        remaining
            .iter()
            .all(|r| r.reason.as_deref().is_some_and(|r| r.contains("durable"))),
        "{remaining:?}"
    );
    assert!(codecs.codec_for_key("k1").is_some());

    files
        .retire_codec_key(
            &shards,
            &codecs,
            "k1",
            FleetWriteFence::ConfirmedByOperator,
            Duration::ZERO,
            Duration::ZERO,
        )
        .expect("the escape hatch skips the structural gate");
    assert!(codecs.codec_for_key("k1").is_none());
}

/// Mirrors `retirement_via_the_escape_hatch_still_records_the_durable_retirement`.
#[tokio::test]
async fn retirement_via_the_escape_hatch_still_records_the_durable_retirement() {
    let dir = tempfile::tempdir().unwrap();
    let (files, shards, path) = lone(dir.path());
    let codecs = two_key_registry();

    activate(&files, &shards, &codecs, "k1");
    activate(&files, &shards, &codecs, "k2");
    assert_eq!(key_state(&path, "k1").as_deref(), Some("retiring"));
    assert_eq!(key_state(&path, "k2").as_deref(), Some("active"));

    files
        .retire_codec_key(
            &shards,
            &codecs,
            "k1",
            FleetWriteFence::ConfirmedByOperator,
            Duration::ZERO,
            Duration::ZERO,
        )
        .expect("zero rows and the escape hatch retire the key");

    assert_eq!(
        key_state(&path, "k1").as_deref(),
        Some("retired"),
        "the escape hatch must not leave the durable row at \"retiring\""
    );
}

/// Mirrors `first_activation_ever_seeds_the_outgoing_key_as_retiring`.
#[tokio::test]
async fn first_activation_ever_seeds_the_outgoing_key_as_retiring() {
    let dir = tempfile::tempdir().unwrap();
    let (files, shards, path) = lone(dir.path());
    let codecs = two_key_registry();
    assert_eq!(key_state(&path, "k1"), None, "the key state starts empty");

    activate(&files, &shards, &codecs, "k2");

    assert_eq!(
        key_state(&path, "k1").as_deref(),
        Some("retiring"),
        "the outgoing key must be seeded as retiring"
    );
    files
        .retire_codec_key(
            &shards,
            &codecs,
            "k1",
            FleetWriteFence::NotConfirmed,
            Duration::ZERO,
            Duration::ZERO,
        )
        .expect("the seeded row satisfies the structural gate");
    assert_eq!(key_state(&path, "k1").as_deref(), Some("retired"));
}

const RECHECK_WINDOW: Duration = Duration::from_secs(3);

/// Mirrors `retirement_recheck_catches_a_row_that_commits_after_the_first_zero_census`.
/// The recheck window is wide, so a slow runner still lands the write
/// inside it. A write before the first census blocks the retirement too.
#[tokio::test]
async fn retirement_recheck_catches_a_row_that_commits_after_the_first_zero_census() {
    let dir = tempfile::tempdir().unwrap();
    let (files, shards, path) = lone(dir.path());
    let codecs = two_key_registry();
    activate(&files, &shards, &codecs, "k1");
    activate(&files, &shards, &codecs, "k2");

    let writer = {
        let path = path.clone();
        let writer_codecs = two_key_registry();
        std::thread::spawn(move || {
            // After the first, zero census, and inside the recheck delay.
            std::thread::sleep(Duration::from_millis(75));
            insert_under_key(&path, &writer_codecs, "k1");
        })
    };

    let err = files
        .retire_codec_key(
            &shards,
            &codecs,
            "k1",
            FleetWriteFence::NotConfirmed,
            Duration::ZERO,
            RECHECK_WINDOW,
        )
        .expect_err("the recheck must observe the row that committed mid-delay");
    let (_, remaining) = retirement_block(err);
    assert_eq!(remaining.len(), 1);
    assert_eq!(remaining[0].rows, 1);
    writer.join().unwrap();
    assert_eq!(key_state(&path, "k1").as_deref(), Some("retiring"));
}

/// Mirrors `retirement_fails_closed_on_an_unreachable_shard`. A file that
/// is not there blocks, and the operation never creates it.
#[tokio::test]
async fn retirement_fails_closed_on_an_unreachable_shard() {
    let dir = tempfile::tempdir().unwrap();
    let present = CodecKeyFile::new(0, harvest_file(dir.path(), "harvest.db"));
    let missing = CodecKeyFile::new(7, dir.path().join("gone.db"));
    let shards = vec![present, missing.clone()];
    let files = CodecKeyFiles::new(shards.clone());
    let codecs = two_key_registry();
    codecs.set_active_key("k2").unwrap();

    let err = files
        .retire_codec_key(
            &shards,
            &codecs,
            "k1",
            FleetWriteFence::ConfirmedByOperator,
            Duration::ZERO,
            Duration::ZERO,
        )
        .expect_err("an unreadable shard must block retirement");
    let (_, remaining) = retirement_block(err);
    assert_eq!(remaining.len(), 1);
    assert_eq!(remaining[0].shard_id, 7);
    assert!(!remaining[0].reachable);
    assert_eq!(
        remaining[0].rows, 0,
        "unknown is reported as 0-but-unreachable"
    );
    assert!(codecs.codec_for_key("k1").is_some());
    assert!(
        !missing.path.exists(),
        "a key operation never creates a file"
    );
}

/// Mirrors `retirement_fails_closed_when_a_shards_census_errors`. A file
/// with no event table cannot be counted, so it blocks.
#[tokio::test]
async fn retirement_fails_closed_when_a_shards_census_errors() {
    let dir = tempfile::tempdir().unwrap();
    let broken = dir.path().join("broken.db");
    Connection::open(&broken)
        .unwrap()
        .execute_batch("CREATE TABLE unrelated (x INTEGER);")
        .unwrap();
    let shards = vec![
        CodecKeyFile::new(0, harvest_file(dir.path(), "harvest.db")),
        CodecKeyFile::new(3, &broken),
    ];
    let files = CodecKeyFiles::new(shards.clone());
    let codecs = two_key_registry();
    codecs.set_active_key("k2").unwrap();

    let err = files
        .retire_codec_key(
            &shards,
            &codecs,
            "k1",
            FleetWriteFence::ConfirmedByOperator,
            Duration::ZERO,
            Duration::ZERO,
        )
        .expect_err("a census error must block retirement");
    let (_, remaining) = retirement_block(err);
    assert_eq!(remaining.len(), 1);
    assert_eq!(remaining[0].shard_id, 3);
    assert!(!remaining[0].reachable);
    assert!(
        remaining[0]
            .reason
            .as_deref()
            .is_some_and(|r| r.contains("census failed")),
        "{remaining:?}"
    );
    assert!(codecs.codec_for_key("k1").is_some());
}

/// Mirrors `retirement_refuses_a_shard_list_that_omits_a_known_shard`.
#[tokio::test]
async fn retirement_refuses_a_shard_list_that_omits_a_known_shard() {
    let dir = tempfile::tempdir().unwrap();
    let known = fleet(dir.path());
    let files = CodecKeyFiles::new(known.clone());
    let codecs = two_key_registry();
    codecs.set_active_key("k2").unwrap();

    let err = files
        .retire_codec_key(
            &known[..2],
            &codecs,
            "k1",
            FleetWriteFence::ConfirmedByOperator,
            Duration::ZERO,
            Duration::ZERO,
        )
        .expect_err("an omitted file must block retirement");
    let (_, remaining) = retirement_block(err);
    let omitted: Vec<i32> = remaining.iter().map(|r| r.shard_id).collect();
    assert_eq!(omitted, [8192, CONTROL]);
    assert!(remaining.iter().all(|r| !r.reachable));
    assert!(codecs.codec_for_key("k1").is_some());
}

/// Mirrors `retirement_with_no_shards_to_inspect_is_refused`.
#[tokio::test]
async fn retirement_with_no_shards_to_inspect_is_refused() {
    let codecs = two_key_registry();
    codecs.set_active_key("k2").unwrap();
    let err = CodecKeyFiles::new(Vec::new())
        .retire_codec_key(
            &[],
            &codecs,
            "k1",
            FleetWriteFence::ConfirmedByOperator,
            Duration::ZERO,
            Duration::ZERO,
        )
        .expect_err("proving nothing must not be treated as proving zero");
    assert!(matches!(err, HarvestError::Config(_)), "{err:?}");
}

/// Mirrors `the_active_key_can_never_be_retired`.
#[tokio::test]
async fn the_active_key_can_never_be_retired() {
    let dir = tempfile::tempdir().unwrap();
    let (files, shards, _path) = lone(dir.path());
    let codecs = two_key_registry();
    let err = files
        .retire_codec_key(
            &shards,
            &codecs,
            "k1",
            FleetWriteFence::ConfirmedByOperator,
            Duration::ZERO,
            Duration::ZERO,
        )
        .expect_err("k1 is active");
    assert!(matches!(err, HarvestError::Config(_)), "{err:?}");
}

/// Mirrors `retirement_refuses_an_unregistered_key_id`.
#[tokio::test]
async fn retirement_refuses_an_unregistered_key_id() {
    let dir = tempfile::tempdir().unwrap();
    let (files, shards, _path) = lone(dir.path());
    let codecs = two_key_registry();
    let err = files
        .retire_codec_key(
            &shards,
            &codecs,
            "k9",
            FleetWriteFence::ConfirmedByOperator,
            Duration::ZERO,
            Duration::ZERO,
        )
        .expect_err("k9 was never registered");
    assert!(matches!(err, HarvestError::Config(_)), "{err:?}");
}

/// Mirrors `retirement_is_refused_while_a_codec_column_holds_the_key`.
#[tokio::test]
async fn retirement_is_refused_while_a_codec_column_holds_the_key() {
    let dir = tempfile::tempdir().unwrap();
    let (files, shards, path) = lone(dir.path());
    let codecs = two_key_registry();
    codecs.set_column_encoding(true);
    completed_run(&path, &codecs, json!({"a": 1})).await;
    codecs.set_active_key("k2").unwrap();
    // Move the events onto k2 by hand, so only the run columns hold k1.
    let mut conn = Connection::open(&path).unwrap();
    let k2_input = codecs.encode_payload(&json!({"a": 1})).unwrap();
    autumn_harvest_sqlite::append_only::with_guard_off(&mut conn, |c| {
        c.execute(
            "UPDATE harvest_events SET event_json = json_set(event_json, '$.data.input', json(?1)) \
             WHERE json_extract(event_json, '$.data.input') IS NOT NULL",
            [k2_input.to_string()],
        )?;
        c.execute(
            "UPDATE harvest_events SET event_json = json_set(event_json, '$.data.output', json(?1)) \
             WHERE json_extract(event_json, '$.data.output') IS NOT NULL",
            [k2_input.to_string()],
        )
    })
    .unwrap();
    drop(conn);

    let err = files
        .retire_codec_key(
            &shards,
            &codecs,
            "k1",
            FleetWriteFence::ConfirmedByOperator,
            Duration::ZERO,
            Duration::ZERO,
        )
        .expect_err("a codec column still holds k1");
    let (_, remaining) = retirement_block(err);
    assert_eq!(remaining.len(), 1);
    assert!(remaining[0].rows > 0, "{remaining:?}");
    assert!(codecs.codec_for_key("k1").is_some());
}

// ── a sweep batch pins its target key ────────────────────────────────────────

/// Mirrors `a_batch_pinned_to_a_key_blocks_its_retirement_through_a_double_rotation`.
///
/// A batch pins its target key before it writes a row. A double rotation
/// then moves the active key away from the target. The census reads no row
/// under the target, but the pin still refuses its retirement.
#[tokio::test]
async fn a_batch_pinned_to_a_key_blocks_its_retirement_through_a_double_rotation() {
    let dir = tempfile::tempdir().unwrap();
    let (files, shards, path) = lone(dir.path());
    let codecs = two_key_registry();
    codecs.register_key("k3", Arc::new(XorCodec(0x33))).unwrap();
    let exec = completed_run(&path, &codecs, json!({"ssn": "123-45-6789"})).await;
    let retire_k2 = || {
        files.retire_codec_key(
            &shards,
            &codecs,
            "k2",
            FleetWriteFence::ConfirmedByOperator,
            Duration::ZERO,
            Duration::ZERO,
        )
    };

    // 1. The batch resolves k2 as its target and pins it.
    codecs.set_active_key("k2").unwrap();
    let pin = codecs.pin_key_for_sweep("k2");

    // 2. A double rotation moves the active key away from k2.
    codecs.set_active_key("k1").unwrap();
    codecs.set_active_key("k3").unwrap();

    // 3. No row is under k2 yet, but the pin refuses the retirement.
    match retire_k2().expect_err("a pinned key must not be retirable at a zero census") {
        HarvestError::Config(message) => {
            assert!(message.contains("pinned"), "{message:?}");
        }
        other => panic!("expected Config, got {other:?}"),
    }
    assert!(codecs.codec_for_key("k2").is_some());

    // 4. The batch writes its rows under its pinned target, k2.
    codecs.set_active_key("k2").unwrap();
    sweep(&path, &codecs);
    codecs.set_active_key("k3").unwrap();
    let rt = runtime(&path, &codecs);
    let history = rt.load_history(exec).unwrap();
    drop(rt);
    match &history[0] {
        WorkflowEvent::WorkflowStarted { input, .. } => {
            assert_eq!(input, &json!({"ssn": "123-45-6789"}));
        }
        other => panic!("unexpected event: {other:?}"),
    }
    assert_replays(history).await;

    // While the pin holds, the retirement stays refused.
    assert!(retire_k2().is_err());

    // Without the pin, the census refuses it: a row is under k2 now.
    drop(pin);
    assert!(!codecs.is_pinned_by_sweep("k2"));
    let (key_id, remaining) = retirement_block(retire_k2().expect_err("a row is under k2 now"));
    assert_eq!(key_id, "k2");
    assert!(remaining[0].rows > 0, "{remaining:?}");
    assert!(codecs.codec_for_key("k2").is_some());
}

/// A `k2` codec that acts as a second operator inside a sweep batch.
///
/// On its first encode, it moves the active key away from `k2` twice, then
/// asks for the retirement of `k2`. It keeps the answer.
#[derive(Debug)]
struct RetiresMidBatch {
    xor: XorCodec,
    codecs: OnceLock<PayloadCodecs>,
    files: OnceLock<(CodecKeyFiles, Vec<CodecKeyFile>)>,
    answer: Mutex<Option<Result<(), String>>>,
}

impl RetiresMidBatch {
    fn retire_k2(&self) -> Result<(), String> {
        let codecs = self.codecs.get().expect("codecs set");
        let (files, shards) = self.files.get().expect("files set");
        codecs.set_active_key("k1").map_err(|e| e.to_string())?;
        codecs.set_active_key("k3").map_err(|e| e.to_string())?;
        files
            .retire_codec_key(
                shards,
                codecs,
                "k2",
                FleetWriteFence::ConfirmedByOperator,
                Duration::ZERO,
                Duration::ZERO,
            )
            .map_err(|e| e.to_string())
    }
}

impl PayloadCodec for RetiresMidBatch {
    fn codec_id(&self) -> &'static str {
        "xor"
    }
    fn encode(&self, raw: &[u8]) -> Result<Vec<u8>, CodecError> {
        let mut answer = self.answer.lock().unwrap();
        if answer.is_none() {
            *answer = Some(self.retire_k2());
        }
        drop(answer);
        self.xor.encode(raw)
    }
    fn decode(&self, encoded: &[u8]) -> Result<Vec<u8>, CodecError> {
        self.xor.decode(encoded)
    }
}

/// The `SQLite` sweep batch pins its own target key.
///
/// A retirement of the target that runs inside the batch, after a double
/// rotation, is refused. Without the pin, it would read a zero census and
/// drop the key that the batch then writes under.
#[tokio::test]
async fn the_sweep_batch_pins_its_target_key_while_it_writes() {
    let dir = tempfile::tempdir().unwrap();
    let (files, shards, path) = lone(dir.path());
    let operator = Arc::new(RetiresMidBatch {
        xor: XorCodec(0x22),
        codecs: OnceLock::new(),
        files: OnceLock::new(),
        answer: Mutex::new(None),
    });
    let codecs = PayloadCodecs::default();
    codecs.register_key("k1", Arc::new(XorCodec(0x11))).unwrap();
    codecs.register_key("k2", operator.clone()).unwrap();
    codecs.register_key("k3", Arc::new(XorCodec(0x33))).unwrap();
    codecs.set_active_key("k1").unwrap();
    operator.codecs.set(codecs.clone()).unwrap();
    operator.files.set((files.clone(), shards.clone())).unwrap();
    let exec = completed_run(&path, &codecs, json!({"ssn": "123-45-6789"})).await;

    codecs.set_active_key("k2").unwrap();
    sweep(&path, &codecs);

    let answer = operator.answer.lock().unwrap().clone();
    let refusal = answer
        .expect("the batch encoded under k2")
        .expect_err("the batch pins k2, so its retirement is refused");
    assert!(refusal.contains("pinned"), "{refusal}");
    assert_eq!(codecs.active_key_id(), "k3");
    assert!(codecs.codec_for_key("k2").is_some());
    assert!(
        !codecs.is_pinned_by_sweep("k2"),
        "the batch releases its pin"
    );
    let rt = runtime(&path, &codecs);
    assert_replays(rt.load_history(exec).unwrap()).await;
}

// ── the reader-capability handshake ──────────────────────────────────────────

/// Mirrors `activation_is_refused_while_a_live_worker_cannot_read_the_keyed_envelope`.
#[tokio::test]
async fn activation_is_refused_while_a_live_worker_cannot_read_the_keyed_envelope() {
    let dir = tempfile::tempdir().unwrap();
    let (files, shards, path) = lone(dir.path());
    let codecs = two_key_registry();

    let err = files
        .activate_codec_key(
            &shards,
            &codecs,
            "k2",
            &Workers::one("worker-old", json!({})),
        )
        .expect_err("a live worker cannot read a version-2 envelope");
    match err {
        HarvestError::CodecKeyActivationBlocked { key_id, blockers } => {
            assert_eq!(key_id, "k2");
            assert_eq!(blockers.len(), 1);
            assert_eq!(blockers[0].worker_id.as_deref(), Some("worker-old"));
            assert!(blockers[0].reachable);
        }
        other => panic!("expected CodecKeyActivationBlocked, got {other:?}"),
    }
    assert_eq!(
        codecs.active_key_id(),
        "k1",
        "a refused activation must not flip the local registry"
    );
    assert_eq!(
        key_state(&path, "k2"),
        None,
        "a refused activation writes no row"
    );
}

/// Mirrors `activation_succeeds_once_every_live_worker_advertises_the_keyed_envelope`.
#[tokio::test]
async fn activation_succeeds_once_every_live_worker_advertises_the_keyed_envelope() {
    let dir = tempfile::tempdir().unwrap();
    let (files, shards, path) = lone(dir.path());
    let codecs = two_key_registry();
    let workers = Workers::one(
        "worker-new",
        json!({"codec_envelope_version": 2, "codec_registered_key_ids": ["k2"]}),
    );

    files
        .activate_codec_key(&shards, &codecs, "k2", &workers)
        .expect("every live worker advertises version 2 and has k2 registered");
    assert_eq!(codecs.active_key_id(), "k2");
    assert_eq!(key_state(&path, "k2").as_deref(), Some("active"));
}

/// Mirrors `activation_is_refused_while_a_live_worker_lacks_the_target_key`.
#[tokio::test]
async fn activation_is_refused_while_a_live_worker_lacks_the_target_key() {
    let dir = tempfile::tempdir().unwrap();
    let (files, shards, _path) = lone(dir.path());
    let codecs = two_key_registry();
    let workers = Workers::one(
        "worker-partial",
        json!({"codec_envelope_version": 2, "codec_registered_key_ids": ["k1"]}),
    );

    let err = files
        .activate_codec_key(&shards, &codecs, "k2", &workers)
        .expect_err("a live worker without k2 cannot decode payloads written under it");
    match err {
        HarvestError::CodecKeyActivationBlocked { key_id, blockers } => {
            assert_eq!(key_id, "k2");
            assert_eq!(blockers.len(), 1);
            assert_eq!(blockers[0].worker_id.as_deref(), Some("worker-partial"));
            assert!(blockers[0].reachable);
            assert!(
                blockers[0]
                    .reason
                    .as_deref()
                    .is_some_and(|r| r.contains("k2") && r.contains("not registered")),
                "{:?}",
                blockers[0].reason
            );
        }
        other => panic!("expected CodecKeyActivationBlocked, got {other:?}"),
    }
    assert_eq!(codecs.active_key_id(), "k1");
}

/// A registry of worker rows with their heartbeat times. It names a row as
/// live with the shared rule of the Postgres liveness query.
struct HeartbeatRegistry {
    rows: Vec<(WorkerCapability, Timestamp)>,
    now: Timestamp,
    stale_after: Duration,
}

impl LiveWorkers for HeartbeatRegistry {
    fn live_workers(&self, _file: &CodecKeyFile) -> Result<Vec<WorkerCapability>, String> {
        let window = i64::try_from(self.stale_after.as_secs()).map_err(|e| e.to_string())?;
        Ok(self
            .rows
            .iter()
            .filter(|(_, beat)| {
                autumn_harvest::codec_key_state::is_live_worker("Active", *beat, self.now, window)
            })
            .map(|(worker, _)| worker.clone())
            .collect())
    }
}

/// Mirrors `activation_ignores_a_worker_whose_heartbeat_is_stale`.
///
/// On `SQLite`, the `LiveWorkers` source applies the liveness window. The
/// activation asks it on each pass, so a stale row that it leaves out never
/// blocks. The same row with a fresh heartbeat blocks. The plugin suite
/// runs the same twin with the source that the plugin ships.
#[tokio::test]
async fn activation_ignores_a_worker_whose_heartbeat_is_stale() {
    let dir = tempfile::tempdir().unwrap();
    let (files, shards, path) = lone(dir.path());
    let now = Timestamp::now();
    let dead = WorkerCapability {
        worker_id: "worker-dead".to_string(),
        host: "test-host".to_string(),
        labels: json!({}),
    };
    let registry = |beat: Timestamp| HeartbeatRegistry {
        rows: vec![(dead.clone(), beat)],
        now,
        stale_after: Duration::from_secs(60),
    };

    let codecs = two_key_registry();
    let fresh = registry(now.checked_sub(SignedDuration::from_secs(5)).unwrap());
    let err = files
        .activate_codec_key(&shards, &codecs, "k2", &fresh)
        .expect_err("a live version-1 worker blocks the activation");
    assert!(
        matches!(err, HarvestError::CodecKeyActivationBlocked { .. }),
        "{err:?}"
    );
    assert_eq!(codecs.active_key_id(), "k1");

    let stale = registry(now.checked_sub(SignedDuration::from_secs(999)).unwrap());
    files
        .activate_codec_key(&shards, &codecs, "k2", &stale)
        .expect("a stale worker must not block activation");
    assert_eq!(codecs.active_key_id(), "k2");
    assert_eq!(key_state(&path, "k2").as_deref(), Some("active"));
}

/// The activation twin of `retirement_refuses_a_shard_list_that_omits_a_known_shard`.
#[tokio::test]
async fn activation_refuses_a_shard_list_that_omits_a_known_shard() {
    let dir = tempfile::tempdir().unwrap();
    let known = fleet(dir.path());
    let files = CodecKeyFiles::new(known.clone());
    let codecs = two_key_registry();

    let err = files
        .activate_codec_key(&known[1..], &codecs, "k2", &NoWorkerRegistry)
        .expect_err("an omitted file must block activation");
    match err {
        HarvestError::CodecKeyActivationBlocked { blockers, .. } => {
            assert_eq!(blockers.len(), 1);
            assert_eq!(blockers[0].shard_id, 0);
            assert!(!blockers[0].reachable);
        }
        other => panic!("expected CodecKeyActivationBlocked, got {other:?}"),
    }
    assert_eq!(codecs.active_key_id(), "k1");
    for file in &known {
        assert_eq!(key_state(&file.path, "k2"), None, "{file:?}");
    }
}

// ── bounded-staleness refresh ────────────────────────────────────────────────

/// Mirrors `refresh_active_codec_key_picks_up_a_fleet_wide_activation_from_another_process`.
#[tokio::test]
async fn refresh_active_codec_key_picks_up_a_fleet_wide_activation_from_another_process() {
    let dir = tempfile::tempdir().unwrap();
    let (files, shards, path) = lone(dir.path());
    let activator = two_key_registry();
    let observer = two_key_registry();
    let mut rt = runtime(&path, &observer);

    activate(&files, &shards, &activator, "k2");
    assert_eq!(observer.active_key_id(), "k1", "unaffected until refreshed");

    assert!(rt.refresh_active_codec_key().unwrap());
    assert_eq!(observer.active_key_id(), "k2");
    assert!(
        !rt.refresh_active_codec_key().unwrap(),
        "refreshing again with nothing new is a no-op"
    );
}

/// A refresh leaves out a durable key that the process does not hold, as
/// the Postgres refresh does.
#[tokio::test]
async fn refresh_ignores_an_active_key_that_this_process_does_not_hold() {
    let dir = tempfile::tempdir().unwrap();
    let (files, shards, path) = lone(dir.path());
    let activator = two_key_registry();
    let observer = PayloadCodecs::default();
    observer
        .register_key("k1", Arc::new(XorCodec(0x11)))
        .unwrap();
    let mut rt = runtime(&path, &observer);

    activate(&files, &shards, &activator, "k2");

    assert!(!rt.refresh_active_codec_key().unwrap());
    assert_eq!(observer.active_key_id(), "k1");
}

// ── every file must agree ────────────────────────────────────────────────────

/// An activation writes every file. The new key is active and the outgoing
/// key is retiring on a tenant file, each slot file and the control file.
#[tokio::test]
async fn an_activation_writes_every_file() {
    let dir = tempfile::tempdir().unwrap();
    let known = fleet(dir.path());
    let files = CodecKeyFiles::new(known.clone());
    let codecs = two_key_registry();

    activate(&files, &known, &codecs, "k2");

    for file in &known {
        assert_eq!(
            key_state(&file.path, "k2").as_deref(),
            Some("active"),
            "{file:?}"
        );
        assert_eq!(
            key_state(&file.path, "k1").as_deref(),
            Some("retiring"),
            "{file:?}"
        );
    }
}

/// A retirement counts each file. Rows in one slot file block it, and that
/// file alone is named. Once that file converts, the key retires on every
/// file.
#[tokio::test]
async fn every_file_must_agree_before_a_retirement() {
    let dir = tempfile::tempdir().unwrap();
    let known = fleet(dir.path());
    let files = CodecKeyFiles::new(known.clone());
    let codecs = two_key_registry();
    let slot = known[2].path.clone();
    let exec = completed_run(&slot, &codecs, json!({"slot": 8192})).await;
    activate(&files, &known, &codecs, "k1");
    activate(&files, &known, &codecs, "k2");

    let err = files
        .retire_codec_key(
            &known,
            &codecs,
            "k1",
            FleetWriteFence::NotConfirmed,
            Duration::ZERO,
            Duration::ZERO,
        )
        .expect_err("the slot file still holds k1");
    let (_, remaining) = retirement_block(err);
    assert_eq!(remaining.len(), 1, "{remaining:?}");
    assert_eq!(remaining[0].shard_id, 8192);
    assert!(remaining[0].rows > 0);

    sweep(&slot, &codecs);
    let rt = runtime(&slot, &codecs);
    assert_replays(rt.load_history(exec).unwrap()).await;
    drop(rt);

    files
        .retire_codec_key(
            &known,
            &codecs,
            "k1",
            FleetWriteFence::NotConfirmed,
            Duration::ZERO,
            Duration::ZERO,
        )
        .expect("each file is converted and shows k1 retiring");
    for file in &known {
        assert_eq!(
            key_state(&file.path, "k1").as_deref(),
            Some("retired"),
            "{file:?}"
        );
    }
    assert!(codecs.codec_for_key("k1").is_none());
}

/// A key that one file alone saw retire blocks the structural gate on each
/// other file.
#[tokio::test]
async fn a_file_that_never_saw_the_activation_blocks_the_structural_gate() {
    let dir = tempfile::tempdir().unwrap();
    let known = fleet(dir.path());
    let tenant_only = CodecKeyFiles::new(known[..1].to_vec());
    let codecs = two_key_registry();
    activate(&tenant_only, &known[..1], &codecs, "k2");

    let err = CodecKeyFiles::new(known.clone())
        .retire_codec_key(
            &known,
            &codecs,
            "k1",
            FleetWriteFence::NotConfirmed,
            Duration::ZERO,
            Duration::ZERO,
        )
        .expect_err("three files have no durable key state");
    let (_, remaining) = retirement_block(err);
    let blocked: Vec<i32> = remaining.iter().map(|r| r.shard_id).collect();
    assert_eq!(blocked, [4096, 8192, CONTROL]);
    assert!(
        remaining
            .iter()
            .all(|r| r.reason.as_deref().is_some_and(|r| r.contains("durable"))),
        "{remaining:?}"
    );
    assert!(codecs.codec_for_key("k1").is_some());
}

/// A live worker blocks the activation on each file that it reads.
#[tokio::test]
async fn a_live_worker_blocks_the_activation_on_each_file() {
    let dir = tempfile::tempdir().unwrap();
    let known = fleet(dir.path());
    let files = CodecKeyFiles::new(known.clone());
    let codecs = two_key_registry();

    let err = files
        .activate_codec_key(
            &known,
            &codecs,
            "k2",
            &Workers::one("worker-old", json!({})),
        )
        .expect_err("the worker cannot read a version-2 envelope");
    match err {
        HarvestError::CodecKeyActivationBlocked { blockers, .. } => {
            let shards: Vec<i32> = blockers.iter().map(|b| b.shard_id).collect();
            assert_eq!(shards, [0, 4096, 8192, CONTROL]);
        }
        other => panic!("expected CodecKeyActivationBlocked, got {other:?}"),
    }
    for file in &known {
        assert_eq!(key_state(&file.path, "k2"), None, "{file:?}");
    }
}

// ── the table on an older file ───────────────────────────────────────────────

/// A file that an older runtime wrote has no key state table. A runtime
/// open adds it, and a key operation adds it on its own connection.
#[tokio::test]
async fn an_older_file_gets_the_key_state_table() {
    let dir = tempfile::tempdir().unwrap();
    let (files, shards, path) = lone(dir.path());
    let drop_table = || {
        Connection::open(&path)
            .unwrap()
            .execute_batch("DROP TABLE harvest_codec_key_state;")
            .unwrap();
    };
    drop_table();
    let codecs = two_key_registry();
    let mut rt = runtime(&path, &codecs);
    assert!(!rt.refresh_active_codec_key().unwrap());
    drop(rt);
    assert_eq!(key_state(&path, "k1"), None);

    drop_table();
    activate(&files, &shards, &codecs, "k2");
    assert_eq!(key_state(&path, "k2").as_deref(), Some("active"));
}

/// At most one key is active on a file, as the Postgres partial unique
/// index holds it.
#[tokio::test]
async fn a_file_holds_at_most_one_active_key() {
    let dir = tempfile::tempdir().unwrap();
    let (files, shards, path) = lone(dir.path());
    let codecs = two_key_registry();
    activate(&files, &shards, &codecs, "k1");

    let second = Connection::open(&path).unwrap().execute(
        "INSERT INTO harvest_codec_key_state (key_id, state, updated_at) VALUES ('k2', 'active', 0)",
        [],
    );
    assert!(second.is_err(), "a second active row must collide");
}
