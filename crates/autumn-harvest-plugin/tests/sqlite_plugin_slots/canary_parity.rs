//! The synthetic canary in slot mode.
//!
//! Postgres fires one probe on each writable shard, and `GET /admin/canary`
//! reports one probe for each queue on each shard. In slot mode each slot
//! file is a writable shard, so each slot file fires its own probe, and the
//! report reads each slot file. Each test boots a real app on a temp
//! directory.

use std::collections::BTreeSet;

use autumn_harvest_plugin::canary::CanaryConfig;

use super::*;

/// Each slot file fires its own probe, and the report has a fresh probe of
/// the `default` queue on each slot. A Postgres probe schedule targets each
/// writable shard, and the report expects one probe for each queue and
/// shard.
#[tokio::test(flavor = "multi_thread")]
async fn each_slot_file_fires_a_probe_and_the_report_reads_each_slot() {
    let dir = tempfile::tempdir().unwrap();
    let control = dir.path().join("app.harvest.db");
    let plugin = plugin(2, &control).synthetic_canary(CanaryConfig::new(Duration::from_secs(10)));
    let host = boot_with(dir.path(), "app", plugin, None, |_config| {});
    let slots = fleet_slot_shards(2).unwrap();
    // A slot fires a probe once its file exists. A run on each slot makes
    // each file.
    for (n, slot) in slots.iter().enumerate() {
        let id = id_on(2, "slot_flow", *slot, &format!("canary-{n}"));
        start(&host.client, "slot_flow", &id, json!(false)).await;
    }

    let deadline = Instant::now() + Duration::from_secs(60);
    let body = loop {
        let response = host.client.get("/harvest/admin/canary").send().await;
        assert_eq!(response.status.as_u16(), 200);
        let body: Value = serde_json::from_slice(&response.body).unwrap();
        let fresh: BTreeSet<i64> = body["probes"]
            .as_array()
            .unwrap()
            .iter()
            .filter(|probe| probe["queue"] == "default" && probe["stale"] == false)
            .filter_map(|probe| probe["shard"].as_i64())
            .collect();
        let wanted: BTreeSet<i64> = slots.iter().map(|s| i64::from(s.as_i32())).collect();
        if fresh == wanted {
            break body;
        }
        assert!(
            Instant::now() < deadline,
            "no fresh probe on each slot: {body}"
        );
        tokio::time::sleep(Duration::from_millis(250)).await;
    };
    assert_eq!(body["status"], "complete", "{body}");
    let probes = body["probes"].as_array().unwrap();
    assert_eq!(probes.len(), slots.len(), "one probe for each slot: {body}");
    for slot in &slots {
        let runs = runs_in(&host.slot_file(*slot), "__harvest_canary_probe__default");
        assert!(!runs.is_empty(), "slot {slot:?} fired no probe");
    }
    host.close_all().await;
}
