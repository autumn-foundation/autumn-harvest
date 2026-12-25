//! A child that the file of its slot refuses for good.
//!
//! Each host of a fleet resolves the quota key of a child with its own
//! policy of the type. So the host of the target slot can refuse a key
//! that the host of the parent passed. That refusal repeats on each try.
//! The relay then fails the parent with the refusal text, as a refusal in
//! the parent file does, and drops its row. Only a deferral retries.

use autumn_harvest::quota::{MAX_QUOTA_KEY_BYTES, QuotaPolicy};
use autumn_harvest::shard::ChildPlacement;

use super::*;

/// The slot of the parent. The first host owns it.
const HOME: i32 = 0;

/// The slot of the child. The second host owns it.
const AWAY: i32 = 8192;

/// Completes with its input. Each host gives it its own quota policy.
#[workflow]
async fn xrefused_keyed(_ctx: &WorkflowContext, input: Value) -> Result<Value, String> {
    Ok(input)
}

/// Awaits one `xrefused_keyed` child with the input of the parent, pinned
/// to the away slot.
#[workflow]
async fn xrefused_parent(ctx: &WorkflowContext, input: Value) -> Result<Value, String> {
    ctx.spawn_child_workflow_raw_placed(
        "xrefused_keyed",
        input,
        &ChildPlacement::Shard(ShardId::new(AWAY)),
    )
    .await
    .map_err(|error| error.to_string())
}

/// `xrefused_keyed` with the quota key `key`.
fn keyed_on(key: &'static str) -> WorkflowInfo {
    WorkflowInfo {
        quota: Some(QuotaPolicy {
            max_active_executions: Some(100),
            ..QuotaPolicy::new(key)
        }),
        ..xrefused_keyed_info()
    }
}

/// Boot a host of the two-slot fleet that owns `slots`. Its policy of
/// `xrefused_keyed` resolves the key `key`.
fn boot_keyed(dir: &Path, name: &str, slots: &str, key: &'static str) -> Host {
    let control = dir.join(format!("{name}.harvest.db"));
    let plugin = plugin(2, &control).workflows(vec![keyed_on(key), xrefused_parent_info()]);
    boot_with(dir, name, plugin, Some((name, slots)), |_config| {})
}

/// The cross-slot child rows of the file at `path`. A file with no such
/// table has none.
fn relay_rows(path: &Path) -> Vec<String> {
    let conn = rusqlite::Connection::open(path).expect("the Harvest file");
    let Ok(mut statement) = conn.prepare("SELECT child_exec_id FROM harvest_cross_shard_children")
    else {
        return Vec::new();
    };
    statement
        .query_map([], |row| row.get(0))
        .expect("the rows")
        .map(|row| row.expect("a row"))
        .collect()
}

/// The host of the away slot resolves a quota key over its cap, so it
/// refuses the child for good. The parent fails with the Postgres text, the
/// relay row goes, and no file holds the child. Postgres twin:
/// `a_cross_shard_child_with_an_oversized_quota_key_fails_the_parent`.
#[tokio::test(flavor = "multi_thread")]
async fn a_child_that_the_host_of_its_slot_refuses_for_good_fails_the_parent() {
    let dir = tempfile::tempdir().unwrap();
    let a = boot_keyed(dir.path(), "a", "0-8191", "input.tenant");
    let b = boot_keyed(dir.path(), "b", "8192-16383", "input.note");
    let note = "k".repeat(usize::try_from(MAX_QUOTA_KEY_BYTES).unwrap() + 1);
    let parent_id = id_on(2, "xrefused_parent", slot(HOME), "refused");
    let parent = start(
        &a.client,
        "xrefused_parent",
        &parent_id,
        json!({ "tenant": "acme", "note": note }),
    )
    .await;

    let body = wait_for(&a.client, &format!("/harvest/workflows/{parent}"), |body| {
        body["execution"]["state"] == "FAILED"
    })
    .await;
    let expected = autumn_harvest::HarvestError::PayloadTooLarge {
        kind: autumn_harvest::error::PayloadKind::QuotaKey,
        observed_bytes: MAX_QUOTA_KEY_BYTES + 1,
        cap_bytes: MAX_QUOTA_KEY_BYTES,
        workflow_type: "xrefused_keyed".to_owned(),
        activity_name: None,
    }
    .to_string();
    assert_eq!(body["execution"]["error"], json!(expected), "{body}");
    let history: Value = a
        .client
        .get(&format!("/harvest/workflows/{parent}/history"))
        .send()
        .await
        .json();
    let types: Vec<&str> = history["events"]
        .as_array()
        .expect("events")
        .iter()
        .filter_map(|event| event["type"].as_str())
        .collect();
    assert_eq!(
        types,
        ["WorkflowStarted", "ChildWorkflowStarted", "WorkflowFailed"],
        "the parent file passed the key, so the file of the child refused it"
    );

    let home = a.slot_file(slot(HOME));
    let deadline = Instant::now() + Duration::from_secs(10);
    while !relay_rows(&home).is_empty() {
        assert!(Instant::now() < deadline, "the relay row never went");
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    let away = b.slot_file(slot(AWAY));
    assert!(
        !away.exists() || runs_in(&away, "xrefused_keyed").is_empty(),
        "no file holds the refused child"
    );
    a.close_all().await;
    b.close_all().await;
}
