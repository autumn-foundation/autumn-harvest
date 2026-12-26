//! The quota key of a child placed on the slot of another host.
//!
//! The host of the parent resolves the quota key and the caps of the child
//! with its own policy of the type. A Postgres parent shard does the same. The
//! relay row carries them. So the host of the target slot starts the child
//! with them, and never refuses a key that the host of the parent passed.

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

/// The host of the parent resolves the quota key and the caps of the child,
/// as a Postgres parent shard does. The host of the away slot reads another
/// field of the input, and that field is over the key cap. It still starts
/// the child with the key of the parent host, so the parent completes.
/// Postgres twin: `a_cross_shard_child_takes_the_key_and_caps_of_its_spec`.
#[tokio::test(flavor = "multi_thread")]
async fn a_child_takes_the_quota_key_that_the_host_of_its_parent_resolved() {
    let dir = tempfile::tempdir().unwrap();
    let a = boot_keyed(dir.path(), "a", "0-8191", "input.tenant");
    let b = boot_keyed(dir.path(), "b", "8192-16383", "input.note");
    let note = "k".repeat(usize::try_from(MAX_QUOTA_KEY_BYTES).unwrap() + 1);
    let parent_id = id_on(2, "xrefused_parent", slot(HOME), "keyed");
    let input = json!({ "tenant": "acme", "note": note });
    let parent = start(&a.client, "xrefused_parent", &parent_id, input.clone()).await;

    let body = wait_for(&a.client, &format!("/harvest/workflows/{parent}"), |body| {
        body["execution"]["state"] != "RUNNING"
    })
    .await;
    assert_eq!(body["execution"]["state"], "COMPLETED", "{body}");
    assert_eq!(body["execution"]["output"], input, "{body}");

    let home = a.slot_file(slot(HOME));
    let deadline = Instant::now() + Duration::from_secs(10);
    while !relay_rows(&home).is_empty() {
        assert!(Instant::now() < deadline, "the relay row never went");
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    let away = b.slot_file(slot(AWAY));
    let children = runs_in(&away, "xrefused_keyed");
    assert_eq!(children.len(), 1, "the away file holds the child");
    let conn = rusqlite::Connection::open(&away).expect("the away file");
    let key: Option<String> = conn
        .query_row(
            "SELECT quota_key FROM harvest_executions WHERE exec_id = ?1",
            [&children[0]],
            |row| row.get(0),
        )
        .expect("the child row");
    assert_eq!(key.as_deref(), Some("acme"), "the key of the parent host");
    a.close_all().await;
    b.close_all().await;
}
