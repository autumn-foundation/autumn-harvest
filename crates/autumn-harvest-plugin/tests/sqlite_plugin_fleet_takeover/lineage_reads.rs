//! The lineage reads of a fleet of many hosts when one host is down.
//!
//! A lineage read walks the lineage one level at a time. Each level reads
//! every slot file, and a slot of another host answers through the inbox.
//! A host that is down claims no op. So the first forward to that host
//! waits one deadline. Each later forward to it in the same read fails at
//! once, on every level.

use super::*;

/// The slot count of this module, so host `b` owns several slots.
const MANY: u32 = 8;

/// The deadline of one front op, as `front.rs` sets it.
const DEADLINE: Duration = Duration::from_secs(10);

/// Awaits one `down_middle` child with its input, in its own slot file.
#[workflow]
async fn down_root(ctx: &WorkflowContext, input: Value) -> Result<Value, String> {
    ctx.spawn_child_workflow_raw("down_middle", input)
        .await
        .map_err(|error| error.to_string())
}

/// Awaits one `down_leaf` child with its input, in its own slot file.
#[workflow]
async fn down_middle(ctx: &WorkflowContext, input: Value) -> Result<Value, String> {
    ctx.spawn_child_workflow_raw("down_leaf", input)
        .await
        .map_err(|error| error.to_string())
}

/// Completes at once with its input.
#[workflow]
async fn down_leaf(ctx: &WorkflowContext, input: Value) -> Result<Value, String> {
    let _ = ctx;
    Ok(input)
}

/// A workflow id of `workflow` that the router of [`MANY`] slots places on
/// `slot`.
fn id_on_many(workflow: &str, slot: ShardId, prefix: &str) -> String {
    let slots = fleet_slot_shards(MANY).expect("a slot count");
    let router = ShardRouter::new(slots.clone(), slots.clone(), slots[0]);
    (0..10_000)
        .map(|n| format!("{prefix}-{n}"))
        .find(|id| router.pick_for_new_workflow(workflow, id) == slot)
        .expect("an id on the slot")
}

/// The slots of host `b`, which owns the upper half of the range.
fn far_slots() -> Vec<i32> {
    fleet_slot_shards(MANY)
        .expect("a slot count")
        .into_iter()
        .map(ShardId::as_i32)
        .filter(|slot| *slot >= 8192)
        .collect()
}

/// Host `b` is down: its lease row stands, and no process drains the inbox
/// rows of its slots. A tree read and a children read of a lineage three
/// levels deep on host `a` each wait for one forward to `b`. Each later
/// level fails the slots of `b` at once. So each read answers `partial`
/// in about one deadline, not one for each level.
#[tokio::test(flavor = "multi_thread")]
async fn a_lineage_read_over_a_down_host_waits_one_deadline() {
    let dir = tempfile::tempdir().unwrap();
    let a = boot_with(
        dir.path(),
        &Options::replicated("host-a").owning("0-8191"),
        |plugin| {
            plugin
                .sqlite_slots(MANY)
                .workflows(workflows![down_root, down_middle, down_leaf])
        },
    );
    let far = far_slots();
    assert_eq!(far.len(), 4, "host b owns four slots");
    let lease = jiff::Timestamp::now().as_millisecond() + 600_000;
    rusqlite::Connection::open(dir.path().join("control.db"))
        .expect("the control database")
        .execute(
            "INSERT INTO _autumn_fleet_slot_owners \
             (range_start, range_end, owner_id, epoch, lease_expires_at) \
             VALUES (8192, 16383, 'host-b', 1000, ?1)",
            [lease],
        )
        .expect("the lease row of host b");

    let home = fleet_slot_shards(MANY).expect("a slot count")[0];
    let response = a
        .client
        .post("/harvest/workflows/down_root/start")
        .json(&json!({
            "workflow_id": id_on_many("down_root", home, "down"),
            "input": null,
        }))
        .send()
        .await;
    response.assert_status(201);
    let body: Value = response.json();
    let root = body["execution_id"].as_str().expect("an id").to_owned();
    completed(&a.client, &root).await;

    for path in ["tree", "children?depth=2"] {
        let began = Instant::now();
        let response = a
            .client
            .get(&format!("/harvest/workflows/{root}/{path}"))
            .send()
            .await;
        let took = began.elapsed();
        response.assert_ok();
        let body: Value = response.json();
        assert_eq!(body["status"], "partial", "{path}: {body}");
        let unavailable: Vec<i64> = body["unavailable_shards"]
            .as_array()
            .into_iter()
            .flatten()
            .filter_map(|shard| shard["shard_id"].as_i64())
            .collect();
        let expected: Vec<i64> = far.iter().map(|slot| i64::from(*slot)).collect();
        assert_eq!(unavailable, expected, "{path}: {body}");
        assert!(
            took < DEADLINE * 2,
            "the {path} read took {took:?}, more than one deadline for host b"
        );
    }
    a.close_all().await;
}

/// Hosts `b` and `c` are both down. Each owns half of the slots of the
/// upper range. A lineage read forwards to the slots of both hosts at the
/// same time, so a level waits one deadline, not one for each down host.
/// Before the fix a level forwarded to one file after another, and the
/// read waited two deadlines.
#[tokio::test(flavor = "multi_thread")]
async fn a_lineage_read_over_two_down_hosts_waits_one_deadline() {
    let dir = tempfile::tempdir().unwrap();
    let a = boot_with(
        dir.path(),
        &Options::replicated("host-a").owning("0-8191"),
        |plugin| {
            plugin
                .sqlite_slots(MANY)
                .workflows(workflows![down_root, down_middle, down_leaf])
        },
    );
    let far = far_slots();
    let lease = jiff::Timestamp::now().as_millisecond() + 600_000;
    let control =
        rusqlite::Connection::open(dir.path().join("control.db")).expect("the control database");
    for (start, end, owner, epoch) in [
        (8192, 12287, "host-b", 1000),
        (12288, 16383, "host-c", 1001),
    ] {
        control
            .execute(
                "INSERT INTO _autumn_fleet_slot_owners \
                 (range_start, range_end, owner_id, epoch, lease_expires_at) \
                 VALUES (?1, ?2, ?3, ?4, ?5)",
                rusqlite::params![start, end, owner, epoch, lease],
            )
            .expect("the lease row of a down host");
    }

    let home = fleet_slot_shards(MANY).expect("a slot count")[0];
    let response = a
        .client
        .post("/harvest/workflows/down_root/start")
        .json(&json!({
            "workflow_id": id_on_many("down_root", home, "two_down"),
            "input": null,
        }))
        .send()
        .await;
    response.assert_status(201);
    let body: Value = response.json();
    let root = body["execution_id"].as_str().expect("an id").to_owned();
    completed(&a.client, &root).await;

    for path in ["tree", "children?depth=2"] {
        let began = Instant::now();
        let response = a
            .client
            .get(&format!("/harvest/workflows/{root}/{path}"))
            .send()
            .await;
        let took = began.elapsed();
        response.assert_ok();
        let body: Value = response.json();
        assert_eq!(body["status"], "partial", "{path}: {body}");
        let unavailable: Vec<i64> = body["unavailable_shards"]
            .as_array()
            .into_iter()
            .flatten()
            .filter_map(|shard| shard["shard_id"].as_i64())
            .collect();
        let expected: Vec<i64> = far.iter().map(|slot| i64::from(*slot)).collect();
        assert_eq!(unavailable, expected, "{path}: {body}");
        assert!(
            took < DEADLINE * 2,
            "the {path} read took {took:?}, more than one deadline for two down hosts"
        );
    }
    a.close_all().await;
}
