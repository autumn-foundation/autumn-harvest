//! The codec key state over the files of a slot-mode deployment.
//!
//! A Postgres activation checks the live workers of each shard and writes
//! each shard. A Postgres retirement needs each shard to agree. Slot mode
//! keeps these rules over its files: each slot file and the control file
//! count as a shard. The worker registry of the app gives the live workers,
//! and each beat advertises the codec capability of its process. The plugin
//! ships [`RegistryLiveWorkers`] over that registry, with the liveness
//! window of Postgres.

use std::collections::BTreeSet;
use std::sync::Arc;

use autumn_harvest::codec_key_state::WorkerCapability;
use autumn_harvest::codec_rotation::FleetWriteFence;
use autumn_harvest::error::HarvestError;
use autumn_harvest::payload_codec::{
    CODEC_ENVELOPE_CAPABILITY_LABEL, CODEC_REGISTERED_KEY_IDS_LABEL, CodecError, PayloadCodec,
    PayloadCodecs,
};
use autumn_harvest_plugin::sqlite::RegistryLiveWorkers;
use autumn_harvest_sqlite::codec_keys::{
    CodecKeyFile, CodecKeyFiles, LiveWorkers, NoWorkerRegistry,
};

use super::*;

/// The shard id of the control file in slot mode.
const CONTROL: i32 = 0xFFFF;

/// Two instances differ only in key material.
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

/// The live workers of `GET /workers`, the same on each file.
struct Registry(Vec<WorkerCapability>);

impl LiveWorkers for Registry {
    fn live_workers(&self, _file: &CodecKeyFile) -> Result<Vec<WorkerCapability>, String> {
        Ok(self.0.clone())
    }
}

/// The rows of the worker registry, once this process has beaten.
async fn registry(host: &Host) -> Registry {
    let rows = wait_for(&host.client, "/harvest/workers", |body| {
        body.as_array().is_some_and(|rows| !rows.is_empty())
    })
    .await;
    Registry(
        rows.as_array()
            .expect("a bare array")
            .iter()
            .map(|row| WorkerCapability {
                worker_id: row["worker_id"].as_str().expect("an id").to_owned(),
                host: row["host"].as_str().expect("a host").to_owned(),
                labels: row["labels"].clone(),
            })
            .collect(),
    )
}

/// Each slot file and the control file, after each slot file opens once.
async fn every_file(host: &Host) -> Vec<CodecKeyFile> {
    let mut files = Vec::new();
    for slot in fleet_slot_shards(4).expect("a slot count") {
        drop(slot_harvest(host, slot).await);
        files.push(CodecKeyFile::new(slot.as_i32(), host.slot_file(slot)));
    }
    files.push(CodecKeyFile::new(CONTROL, host.control.clone()));
    files
}

/// The durable state of `key_id` in the file at `path`.
fn key_state(path: &Path, key_id: &str) -> Option<String> {
    rusqlite::Connection::open(path)
        .unwrap()
        .query_row(
            "SELECT state FROM harvest_codec_key_state WHERE key_id = ?1",
            [key_id],
            |r| r.get(0),
        )
        .ok()
}

/// Twin of `activation_is_refused_while_a_live_worker_lacks_the_target_key`
/// over each file. The row of this process advertises the keyed envelope
/// and no key, so it blocks the activation on each file.
#[tokio::test(flavor = "multi_thread")]
async fn the_worker_of_the_app_blocks_an_activation_on_each_file() {
    let dir = tempfile::tempdir().unwrap();
    let host = boot(dir.path(), "a", 4, None);
    let known = every_file(&host).await;
    let files = CodecKeyFiles::new(known.clone());
    let workers = registry(&host).await;
    let labels = &workers.0[0].labels;
    assert_eq!(labels["codec_envelope_version"], json!(2), "{labels}");
    assert_eq!(labels["codec_registered_key_ids"], json!([]), "{labels}");
    let codecs = two_key_registry();

    let err = files
        .activate_codec_key(&known, &codecs, "k2", &workers)
        .expect_err("the worker of the app does not hold k2");
    match err {
        HarvestError::CodecKeyActivationBlocked { blockers, .. } => {
            let shards: BTreeSet<i32> = blockers.iter().map(|b| b.shard_id).collect();
            let expected: BTreeSet<i32> = known.iter().map(|f| f.shard_id).collect();
            assert_eq!(shards, expected);
            assert!(
                blockers.iter().all(|b| b
                    .reason
                    .as_deref()
                    .is_some_and(|r| r.contains("not registered"))),
                "{blockers:?}"
            );
        }
        other => panic!("expected CodecKeyActivationBlocked, got {other:?}"),
    }
    assert_eq!(codecs.active_key_id(), "k1");
    for file in &known {
        assert_eq!(key_state(&file.path, "k2"), None, "{file:?}");
    }
    host.close_all().await;
}

/// An activation writes each slot file and the control file. A retirement
/// then needs each of them: a file that the caller leaves out blocks it.
#[tokio::test(flavor = "multi_thread")]
async fn every_slot_file_and_the_control_file_must_agree() {
    let dir = tempfile::tempdir().unwrap();
    let host = boot(dir.path(), "a", 4, None);
    let known = every_file(&host).await;
    let files = CodecKeyFiles::new(known.clone());
    let codecs = two_key_registry();

    files
        .activate_codec_key(&known, &codecs, "k2", &NoWorkerRegistry)
        .expect("no live worker check");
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

    let err = files
        .retire_codec_key(
            &known[1..],
            &codecs,
            "k1",
            FleetWriteFence::NotConfirmed,
            Duration::ZERO,
            Duration::ZERO,
        )
        .expect_err("the first slot file is left out");
    match err {
        HarvestError::CodecKeyRetirementBlocked { remaining, .. } => {
            assert_eq!(remaining.len(), 1);
            assert_eq!(remaining[0].shard_id, known[0].shard_id);
            assert!(!remaining[0].reachable);
        }
        other => panic!("expected CodecKeyRetirementBlocked, got {other:?}"),
    }

    files
        .retire_codec_key(
            &known,
            &codecs,
            "k1",
            FleetWriteFence::NotConfirmed,
            Duration::ZERO,
            Duration::ZERO,
        )
        .expect("each file agrees and holds no row under k1");
    for file in &known {
        assert_eq!(
            key_state(&file.path, "k1").as_deref(),
            Some("retired"),
            "{file:?}"
        );
    }
    host.close_all().await;
}

/// The live worker source that the plugin installs once its registry opens.
fn shipped(host: &Host) -> RegistryLiveWorkers {
    (*host
        .client
        .state()
        .extension::<RegistryLiveWorkers>()
        .expect("the plugin installs its live worker source"))
    .clone()
}

/// Write the registry row of `worker_id` on the app database at `db`, with
/// a heartbeat at `heartbeat_ms` and `labels`.
fn put_worker(db: &Path, worker_id: &str, heartbeat_ms: i64, labels: &Value) {
    rusqlite::Connection::open(db)
        .unwrap()
        .execute(
            "INSERT INTO harvest_fleet_workers \
               (worker_id, started_at, last_heartbeat_at, host, owner, pid, labels) \
             VALUES (?1, ?2, ?2, 'test-host', 'test-host', 1, ?3) \
             ON CONFLICT (worker_id) DO UPDATE SET \
               last_heartbeat_at = excluded.last_heartbeat_at, labels = excluded.labels",
            rusqlite::params![worker_id, heartbeat_ms, labels.to_string()],
        )
        .unwrap();
}

/// Mark the registry row of `worker_id` `Stopped`. A heartbeat keeps the
/// status of a stored row, so the row stays `Stopped`.
fn stop_worker(db: &Path, worker_id: &str) {
    let changed = rusqlite::Connection::open(db)
        .unwrap()
        .execute(
            "UPDATE harvest_fleet_workers SET status = 'Stopped' WHERE worker_id = ?1",
            [worker_id],
        )
        .unwrap();
    assert_eq!(changed, 1, "no row for {worker_id}");
}

/// The labels of a worker that reads the keyed envelope and holds `keys`.
fn keyed_labels(keys: &[&str]) -> Value {
    json!({
        CODEC_ENVELOPE_CAPABILITY_LABEL: 2,
        CODEC_REGISTERED_KEY_IDS_LABEL: keys,
    })
}

/// The epoch milliseconds of now.
fn now_ms() -> i64 {
    jiff::Timestamp::now().as_millisecond()
}

/// The shipped source applies the Postgres liveness rule. A worker whose
/// heartbeat is older than the window does not block, and a `Stopped`
/// worker does not block. A fresh worker without the key blocks on each
/// file, until it holds the key.
#[tokio::test(flavor = "multi_thread")]
async fn the_shipped_source_skips_a_stale_and_a_stopped_worker() {
    let dir = tempfile::tempdir().unwrap();
    let host = boot(dir.path(), "a", 4, None);
    let known = every_file(&host).await;
    let files = CodecKeyFiles::new(known.clone());
    let own = registry(&host).await.0.remove(0).worker_id;
    let source = shipped(&host);
    assert_eq!(source.worker_stale_secs(), 10, "twice the 5 s heartbeat");
    let db = dir.path().join("control.db");
    let window_ms = source.worker_stale_secs() * 1000;
    put_worker(
        &db,
        "worker-stale",
        now_ms() - window_ms - 60_000,
        &keyed_labels(&[]),
    );
    stop_worker(&db, &own);
    let codecs = two_key_registry();

    put_worker(&db, "worker-fresh", now_ms(), &keyed_labels(&[]));
    let err = files
        .activate_codec_key(&known, &codecs, "k2", &source)
        .expect_err("a fresh worker without k2 blocks");
    match err {
        HarvestError::CodecKeyActivationBlocked { blockers, .. } => {
            let workers: BTreeSet<Option<&str>> =
                blockers.iter().map(|b| b.worker_id.as_deref()).collect();
            assert_eq!(
                workers,
                BTreeSet::from([Some("worker-fresh")]),
                "{blockers:?}"
            );
            let shards: BTreeSet<i32> = blockers.iter().map(|b| b.shard_id).collect();
            let expected: BTreeSet<i32> = known.iter().map(|f| f.shard_id).collect();
            assert_eq!(shards, expected);
        }
        other => panic!("expected CodecKeyActivationBlocked, got {other:?}"),
    }
    assert_eq!(codecs.active_key_id(), "k1");

    put_worker(&db, "worker-fresh", now_ms(), &keyed_labels(&["k1", "k2"]));
    files
        .activate_codec_key(&known, &codecs, "k2", &source)
        .expect("only a stale and a stopped worker lack k2");
    assert_eq!(codecs.active_key_id(), "k2");
    for file in &known {
        assert_eq!(
            key_state(&file.path, "k2").as_deref(),
            Some("active"),
            "{file:?}"
        );
    }
    host.close_all().await;
}

/// Mirrors `activation_ignores_a_worker_whose_heartbeat_is_stale`, with the
/// source that the plugin ships. The Postgres test has no row for its own
/// process, so the row of the app reads `Stopped` here.
#[tokio::test(flavor = "multi_thread")]
async fn activation_ignores_a_worker_whose_heartbeat_is_stale() {
    let dir = tempfile::tempdir().unwrap();
    let host = boot(dir.path(), "a", 4, None);
    let known = every_file(&host).await;
    let files = CodecKeyFiles::new(known.clone());
    let own = registry(&host).await.0.remove(0).worker_id;
    let db = dir.path().join("control.db");
    stop_worker(&db, &own);
    put_worker(&db, "worker-dead", now_ms() - 999_000, &json!({}));

    let codecs = two_key_registry();
    files
        .activate_codec_key(&known, &codecs, "k2", &shipped(&host))
        .expect("a stale worker must not block activation");
    assert_eq!(codecs.active_key_id(), "k2");
    host.close_all().await;
}
