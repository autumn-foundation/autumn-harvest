//! The codec key state over the files of a slot-mode deployment.
//!
//! A Postgres activation checks the live workers of each shard and writes
//! each shard. A Postgres retirement needs each shard to agree. Slot mode
//! keeps these rules over its files: each slot file and the control file
//! count as a shard. The worker registry of the app gives the live workers,
//! and each beat advertises the codec capability of its process.

use std::collections::BTreeSet;
use std::sync::Arc;

use autumn_harvest::codec_key_state::WorkerCapability;
use autumn_harvest::codec_rotation::FleetWriteFence;
use autumn_harvest::error::HarvestError;
use autumn_harvest::payload_codec::{CodecError, PayloadCodec, PayloadCodecs};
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
