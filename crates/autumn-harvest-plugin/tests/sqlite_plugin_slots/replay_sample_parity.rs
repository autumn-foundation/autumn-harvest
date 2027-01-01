//! `GET /admin/history/export-sample` across the slot files.
//!
//! Each slot file is a shard. The sample reads each file and merges the
//! reads, as the Postgres sample reads each shard. These tests mirror
//! `per_workflow_cap_is_global_across_shards` and
//! `unreachable_shard_degrades_the_manifest_to_partial` of
//! `replay_sample_export_integration.rs`. The two Postgres tests of logical
//! shards on one database and of router shards have no twin: each slot is
//! its own file.

use autumn_harvest::replay_sample::{SampleManifest, SampleStatus};

use super::*;

/// The sample of the in-flight `slot_flow` runs, with `query` added.
async fn sample(host: &Host, query: &str) -> Value {
    let response = host
        .client
        .get(&format!(
            "/harvest/admin/history/export-sample?workflow_name=slot_flow{query}"
        ))
        .send()
        .await;
    response.assert_ok();
    response.json()
}

fn manifest_of(body: &Value) -> SampleManifest {
    serde_json::from_value(body["manifest"].clone()).expect("a sample manifest")
}

/// `count` waiting `slot_flow` runs on `target`.
async fn waiting_runs(host: &Host, target: ShardId, prefix: &str, count: usize) {
    for n in 0..count {
        let id = id_on(4, "slot_flow", target, &format!("{prefix}-{n}"));
        start(&host.client, "slot_flow", &id, json!(true)).await;
    }
}

/// The per-type cap holds over every slot file together, and the
/// population sums the files.
#[tokio::test(flavor = "multi_thread")]
async fn the_sample_cap_is_global_across_slot_files() {
    let dir = tempfile::tempdir().unwrap();
    let host = boot(dir.path(), "a", 4, None);
    waiting_runs(&host, slot(0), "zero", 3).await;
    waiting_runs(&host, slot(8192), "half", 3).await;

    let body = sample(&host, "&per_workflow=4").await;
    let exports = body["exports"].as_array().expect("exports");
    assert_eq!(exports.len(), 4, "the cap is global, not per file: {body}");
    let manifest = manifest_of(&body);
    let coverage = manifest
        .per_workflow
        .iter()
        .find(|entry| entry.workflow_name == "slot_flow")
        .expect("slot_flow coverage");
    assert_eq!(coverage.sampled, 4, "{body}");
    assert_eq!(coverage.in_flight_total, 6, "the files sum: {body}");
    assert_eq!(manifest.status, SampleStatus::Complete, "{body}");
    host.close_all().await;
}

/// A slot file that the sample cannot read makes the manifest partial and
/// names the shard. The other files are still sampled.
#[tokio::test(flavor = "multi_thread")]
async fn an_unreadable_slot_file_makes_the_sample_partial() {
    let dir = tempfile::tempdir().unwrap();
    let host = boot(dir.path(), "a", 4, None);
    waiting_runs(&host, slot(0), "live", 1).await;
    waiting_runs(&host, slot(8192), "lost", 1).await;
    host.close_open().await;
    let broken = host.slot_file(slot(8192));
    for suffix in ["-wal", "-shm"] {
        let mut side = broken.clone().into_os_string();
        side.push(suffix);
        let _ = std::fs::remove_file(side);
    }
    std::fs::write(
        &broken,
        b"this is not a SQLite database, it is damaged on purpose",
    )
    .expect("damage the slot file");

    let body = sample(&host, "").await;
    let manifest = manifest_of(&body);
    assert_eq!(manifest.status, SampleStatus::Partial, "{body}");
    assert!(!manifest.is_complete(), "{body}");
    assert!(
        manifest
            .unavailable_shards
            .iter()
            .any(|reason| reason.contains("8192")),
        "the damaged file is named: {body}"
    );
    assert!(
        !manifest.inspected_shards.contains(&8192),
        "a file that failed is not inspected: {body}"
    );
    assert!(manifest.inspected_shards.contains(&0), "{body}");
    let exports = body["exports"].as_array().expect("exports");
    assert_eq!(exports.len(), 1, "the live file is sampled: {body}");
    host.close_all().await;
}
