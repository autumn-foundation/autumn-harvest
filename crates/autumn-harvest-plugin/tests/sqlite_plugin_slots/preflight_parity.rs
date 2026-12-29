//! `GET /admin/preflight` in slot mode.
//!
//! A Postgres preflight runs its file checks on each shard. In slot mode
//! each slot file is a shard, so the checks read each slot file and the
//! control file. Each test boots a real app on a temp directory.

use std::collections::BTreeSet;

use super::*;

/// The control shard, as a check names it.
const CONTROL: i64 = 0xFFFF;

/// `GET /admin/preflight`, with the shared shape check.
async fn preflight(host: &Host) -> Value {
    let response = host.client.get("/harvest/admin/preflight").send().await;
    assert_eq!(response.status.as_u16(), 200);
    let body: Value = serde_json::from_slice(&response.body).unwrap();
    wire_contract::preflight_shape(&body);
    body
}

/// The `name` check of `report`.
fn named<'a>(report: &'a Value, name: &str) -> &'a Value {
    report["checks"]
        .as_array()
        .unwrap()
        .iter()
        .find(|check| check["name"] == name)
        .unwrap_or_else(|| panic!("no {name} check: {report}"))
}

/// The shard ids in the `shards` detail of `check`.
fn detail_shards(check: &Value) -> BTreeSet<i64> {
    check["details"]["shards"]
        .as_array()
        .unwrap()
        .iter()
        .filter_map(|row| row["shard_id"].as_i64())
        .collect()
}

/// Start one waiting run on each slot, so each slot file exists.
async fn one_run_per_slot(host: &Host, shard_count: u32) -> Vec<ShardId> {
    let slots = fleet_slot_shards(shard_count).unwrap();
    for (n, slot) in slots.iter().enumerate() {
        let id = id_on(shard_count, "slot_flow", *slot, &format!("preflight-{n}"));
        start(&host.client, "slot_flow", &id, json!(false)).await;
    }
    slots
}

/// A healthy fleet passes, and the shard checks name each slot file and
/// the control file, as a Postgres preflight names each shard.
#[tokio::test(flavor = "multi_thread")]
async fn preflight_checks_each_slot_file() {
    const N: u32 = 2;
    let dir = tempfile::tempdir().unwrap();
    let host = boot(dir.path(), "a", N, None);
    let slots = one_run_per_slot(&host, N).await;

    let report = preflight(&host).await;
    let mut expected: BTreeSet<i64> = slots.iter().map(|s| i64::from(s.as_i32())).collect();
    expected.insert(CONTROL);
    for name in ["shard_availability", "dlq_read_access"] {
        let check = named(&report, name);
        assert_eq!(check["status"], "pass", "{check}");
        assert_eq!(detail_shards(check), expected, "{check}");
    }
    assert_eq!(report["overall_status"], "pass", "{report}");
    host.close_all().await;
}

/// A slot file that lacks a table fails the checks that read it, and each
/// failed check names that slot.
#[tokio::test(flavor = "multi_thread")]
async fn preflight_names_a_broken_slot_file() {
    const N: u32 = 2;
    let dir = tempfile::tempdir().unwrap();
    let host = boot(dir.path(), "a", N, None);
    let slots = one_run_per_slot(&host, N).await;
    let broken = slots[1];
    let conn = rusqlite::Connection::open(host.slot_file(broken)).unwrap();
    conn.busy_timeout(Duration::from_secs(5)).unwrap();
    conn.execute_batch("DROP TABLE harvest_dead_letters")
        .unwrap();
    drop(conn);

    let report = preflight(&host).await;
    assert_eq!(report["overall_status"], "fail", "{report}");
    for name in ["migrations", "dlq_read_access"] {
        let check = named(&report, name);
        assert_eq!(check["status"], "fail", "{check}");
        assert_eq!(
            check["affected_shards"],
            json!([broken.as_i32()]),
            "{check}"
        );
    }
    host.close_all().await;
}

/// A slot of another host is a warning in the shard check, with the slot
/// named. That host runs the file checks of its own slots.
#[tokio::test(flavor = "multi_thread")]
async fn preflight_skips_the_slots_of_another_host_with_a_warning() {
    let dir = tempfile::tempdir().unwrap();
    let a = boot(dir.path(), "a", 4, Some(("host-a", "0-8191")));
    let b = boot(dir.path(), "b", 4, Some(("host-b", "8192-16383")));
    for raw in [0, 4096] {
        let id = id_on(4, "slot_flow", slot(raw), "preflight-a");
        start(&a.client, "slot_flow", &id, json!(false)).await;
    }

    let report = preflight(&a).await;
    let shards = named(&report, "shard_availability");
    assert_eq!(shards["status"], "warn", "{shards}");
    assert_eq!(shards["affected_shards"], json!([8192, 12288]), "{shards}");
    assert_eq!(
        detail_shards(shards),
        BTreeSet::from([0, 4096, 8192, 12288, CONTROL]),
        "{shards}"
    );
    assert_eq!(
        named(&report, "dlq_read_access")["status"],
        "pass",
        "{report}"
    );
    assert_eq!(report["overall_status"], "warn", "{report}");
    a.close_all().await;
    b.close_all().await;
}
