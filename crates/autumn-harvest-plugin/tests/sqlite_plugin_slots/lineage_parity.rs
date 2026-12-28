//! The lineage reads of a run whose children live in other slot files.
//!
//! A Postgres children read and a tree read walk the lineage one level at a
//! time, and each level reads every shard. A child on another shard is in
//! the answer, and a shard that the read cannot reach makes it `partial`.
//! Slot mode keeps these rules over its files. The relay may not have run
//! the start of a child yet. Then the child is only a relay row in the file
//! of its parent. It shows as `PendingStart`, with the state `PENDING_START`
//! in the tree. A Postgres relay row shows the same way.

use autumn_harvest::shard::ChildPlacement;

use super::*;

/// The slots of a four-slot deployment, in slot order.
const SLOTS: [i32; 4] = [0, 4096, 8192, 12288];

/// Awaits one `xlineage_leaf` child pinned to the slot `slot`.
#[workflow]
async fn xlineage_middle(ctx: &WorkflowContext, slot: i32) -> Result<Value, String> {
    ctx.spawn_child_workflow_raw_placed(
        "xlineage_leaf",
        json!(slot),
        &ChildPlacement::Shard(ShardId::new(slot)),
    )
    .await
    .map_err(|error| error.to_string())
}

/// Completes with its input.
#[workflow]
async fn xlineage_leaf(_ctx: &WorkflowContext, input: Value) -> Result<Value, String> {
    Ok(json!({ "leaf": input }))
}

/// Awaits one `xlineage_middle` child pinned to `slots[0]`. That child
/// places its own child on `slots[1]`.
#[workflow]
async fn xlineage_root(ctx: &WorkflowContext, slots: Vec<i32>) -> Result<Value, String> {
    ctx.spawn_child_workflow_raw_placed(
        "xlineage_middle",
        json!(slots[1]),
        &ChildPlacement::Shard(ShardId::new(slots[0])),
    )
    .await
    .map_err(|error| error.to_string())
}

/// Awaits one `xlineage_leaf` child pinned to the slot `slot`.
#[workflow]
async fn xlineage_pinned(ctx: &WorkflowContext, slot: i32) -> Result<Value, String> {
    ctx.spawn_child_workflow_raw_placed(
        "xlineage_leaf",
        json!(slot),
        &ChildPlacement::Shard(ShardId::new(slot)),
    )
    .await
    .map_err(|error| error.to_string())
}

/// Awaits one `xlineage_leaf` child on `slots[0]`, then one on `slots[1]`.
#[workflow]
async fn xlineage_pair(ctx: &WorkflowContext, slots: Vec<i32>) -> Result<Value, String> {
    let mut outputs = Vec::new();
    for slot in slots {
        let output = ctx
            .spawn_child_workflow_raw_placed(
                "xlineage_leaf",
                json!(slot),
                &ChildPlacement::Shard(ShardId::new(slot)),
            )
            .await
            .map_err(|error| error.to_string())?;
        outputs.push(output);
    }
    Ok(json!(outputs))
}

/// The workflows of this module, for the plugin of the slot tests.
pub fn workflows() -> Vec<WorkflowInfo> {
    vec![
        xlineage_middle_info(),
        xlineage_leaf_info(),
        xlineage_root_info(),
        xlineage_pinned_info(),
        xlineage_pair_info(),
    ]
}

/// The body of a `GET` of `path`, which must answer `200`.
async fn read(client: &TestClient, path: &str) -> Value {
    let response = client.get(&format!("/harvest{path}")).send().await;
    response.assert_ok();
    response.json()
}

/// The child ids that the history of `exec` records as started.
async fn child_of(client: &TestClient, exec: &str) -> String {
    let body = read(client, &format!("/workflows/{exec}/history")).await;
    body["events"]
        .as_array()
        .into_iter()
        .flatten()
        .find(|event| event["type"] == "ChildWorkflowStarted")
        .and_then(|event| event["data"]["child_id"].as_str())
        .unwrap_or_else(|| panic!("{exec} started no child: {body}"))
        .to_owned()
}

/// Start an `xlineage_root` on slot 0 with its child on slot 4096 and its
/// grandchild on slot 8192. Wait until the root completes. Returns the
/// root, the child and the grandchild.
async fn three_file_lineage(host: &Host, prefix: &str) -> (String, String, String) {
    let id = id_on(4, "xlineage_root", slot(SLOTS[0]), prefix);
    let root = start(
        &host.client,
        "xlineage_root",
        &id,
        json!([SLOTS[1], SLOTS[2]]),
    )
    .await;
    wait_for(
        &host.client,
        &format!("/harvest/workflows/{root}"),
        |body| {
            assert_ne!(body["execution"]["state"], "FAILED", "{body}");
            body["execution"]["state"] == "COMPLETED"
        },
    )
    .await;
    let child = child_of(&host.client, &root).await;
    let grandchild = child_of(&host.client, &child).await;
    (root, child, grandchild)
}

/// The item of `exec` in a children answer.
fn item<'a>(body: &'a Value, exec: &str) -> &'a Value {
    body["items"]
        .as_array()
        .into_iter()
        .flatten()
        .find(|item| item["exec_id"] == exec)
        .unwrap_or_else(|| panic!("{exec} is not an item: {body}"))
}

/// The child nodes of a tree node.
fn nodes(node: &Value) -> Vec<Value> {
    node["children"].as_array().cloned().unwrap_or_default()
}

/// A child in another slot file and a grandchild in a third file are in the
/// children read and in the tree read. Each row carries the shard of its file. The
/// read is complete. Twin of the Postgres
/// `children_and_tree_read_a_lineage_over_three_shards`.
#[tokio::test(flavor = "multi_thread")]
async fn children_and_tree_gather_a_lineage_over_three_slot_files() {
    let dir = tempfile::tempdir().unwrap();
    let host = boot(dir.path(), "a", 4, None);
    let (root, child, grandchild) = three_file_lineage(&host, "lineage").await;

    let deep = read(&host.client, &format!("/workflows/{root}/children?depth=1")).await;
    wire_contract::children_shape(&deep);
    assert_eq!(deep["items"].as_array().map(Vec::len), Some(2), "{deep}");
    let first = item(&deep, &child);
    assert_eq!(first["shard_id"], SLOTS[1], "{deep}");
    assert_eq!(first["depth"], 0, "{deep}");
    assert_eq!(first["workflow_name"], "xlineage_middle", "{deep}");
    assert_eq!(first["status"], "Completed", "{deep}");
    let second = item(&deep, &grandchild);
    assert_eq!(second["shard_id"], SLOTS[2], "{deep}");
    assert_eq!(second["depth"], 1, "{deep}");

    let direct = read(&host.client, &format!("/workflows/{root}/children")).await;
    wire_contract::children_shape(&direct);
    assert_eq!(
        direct["items"].as_array().map(Vec::len),
        Some(1),
        "{direct}"
    );
    assert_eq!(direct["items"][0]["exec_id"], child, "{direct}");

    let tree = read(&host.client, &format!("/workflows/{root}/tree")).await;
    wire_contract::tree_shape(&tree);
    assert_eq!(tree["node_count"], 3, "{tree}");
    let middle = nodes(&tree["root"]);
    assert_eq!(middle.len(), 1, "{tree}");
    assert_eq!(middle[0]["execution_id"], child, "{tree}");
    assert_eq!(middle[0]["shard_id"], SLOTS[1], "{tree}");
    let leaves = nodes(&middle[0]);
    assert_eq!(leaves.len(), 1, "{tree}");
    assert_eq!(leaves[0]["execution_id"], grandchild, "{tree}");
    assert_eq!(leaves[0]["shard_id"], SLOTS[2], "{tree}");
    assert_eq!(leaves[0]["parent_id"], child, "{tree}");

    let summary = read(
        &host.client,
        &format!("/workflows/{root}/tree?summary=true"),
    )
    .await;
    assert_eq!(summary["total_descendants"], 2, "{summary}");
    assert_eq!(summary["status"], "complete", "{summary}");
    host.close_all().await;
}

/// Open the Harvest file at `path` for a test write.
fn open(path: &Path) -> rusqlite::Connection {
    let conn = rusqlite::Connection::open(path).expect("open the Harvest file");
    conn.busy_timeout(Duration::from_secs(5))
        .expect("busy timeout");
    conn
}

/// The status of the cross-slot row of `child` in the file at `path`, or
/// `None` when the file holds no row of it.
fn relay_status(path: &Path, child: &str) -> Option<String> {
    open(path)
        .query_row(
            "SELECT status FROM harvest_cross_shard_children WHERE child_exec_id = ?1",
            [child],
            |row| row.get(0),
        )
        .ok()
}

/// Whether the file at `path` holds the run `child`.
fn holds(path: &Path, child: &str) -> bool {
    open(path)
        .query_row(
            "SELECT count(*) FROM harvest_executions WHERE exec_id = ?1",
            [child],
            |row| row.get::<_, i64>(0),
        )
        .is_ok_and(|count| count > 0)
}

/// Make the file of the slot `away` refuse each `xlineage_leaf` run, so
/// each relay row for that file stays pending. Returns the file.
async fn refuse_leaves_on(host: &Host, away: i32) -> PathBuf {
    // A run on the away slot creates its file.
    let warm = id_on(2, "slot_flow", slot(away), "warm");
    start(&host.client, "slot_flow", &warm, json!(true)).await;
    let away_file = host.slot_file(slot(away));
    open(&away_file)
        .execute_batch(
            "CREATE TRIGGER test_refuse_leaf BEFORE INSERT ON harvest_executions \
             WHEN NEW.workflow_name = 'xlineage_leaf' \
             BEGIN SELECT RAISE(ABORT, 'the test refuses the child'); END;",
        )
        .expect("create the refusal trigger");
    away_file
}

/// The child that `parent` recorded, once its relay row in `home_file`
/// waits for its start.
async fn recorded_pending_child(client: &TestClient, parent: &str, home_file: &Path) -> String {
    let deadline = Instant::now() + Duration::from_secs(20);
    loop {
        let history = read(client, &format!("/workflows/{parent}/history")).await;
        let started = history["events"]
            .as_array()
            .into_iter()
            .flatten()
            .find(|event| event["type"] == "ChildWorkflowStarted")
            .and_then(|event| event["data"]["child_id"].as_str())
            .map(str::to_owned);
        if let Some(child) = started
            && relay_status(home_file, &child).as_deref() == Some("PENDING_START")
        {
            return child;
        }
        assert!(
            Instant::now() < deadline,
            "the parent never recorded its child"
        );
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
}

/// A child whose start the relay could not run yet is only a relay row in
/// the file of its parent. The children read and the tree read show it as
/// a pending start on its target shard, and the read stays complete. Once
/// the relay starts it, the read shows the child of the target file, once.
/// Twin of the Postgres `a_pending_cross_shard_start_shows_in_children_and_tree`.
#[tokio::test(flavor = "multi_thread")]
async fn an_undelivered_cross_slot_start_shows_as_a_pending_start() {
    let dir = tempfile::tempdir().unwrap();
    let host = boot(dir.path(), "a", 2, None);
    let away = 8192;
    let away_file = refuse_leaves_on(&host, away).await;

    let id = id_on(2, "xlineage_pinned", slot(0), "pending");
    let parent = start(&host.client, "xlineage_pinned", &id, json!(away)).await;
    let home_file = host.slot_file(slot(0));
    let child = recorded_pending_child(&host.client, &parent, &home_file).await;
    // The relay tries the start at each pass of the parent file. The target
    // file refuses each try, so the row stays pending.
    tokio::time::sleep(Duration::from_secs(1)).await;
    assert_eq!(
        relay_status(&home_file, &child).as_deref(),
        Some("PENDING_START")
    );
    assert!(!holds(&away_file, &child), "the target file holds no child");

    let children = read(&host.client, &format!("/workflows/{parent}/children")).await;
    wire_contract::children_shape(&children);
    assert_eq!(
        children["items"].as_array().map(Vec::len),
        Some(1),
        "{children}"
    );
    let pending = item(&children, &child);
    assert_eq!(pending["status"], "PendingStart", "{children}");
    assert_eq!(pending["shard_id"], away, "{children}");
    assert_eq!(pending["workflow_name"], "xlineage_leaf", "{children}");
    assert_eq!(pending["depth"], 0, "{children}");
    assert_eq!(pending["completed_at"], Value::Null, "{children}");

    let tree = read(&host.client, &format!("/workflows/{parent}/tree")).await;
    wire_contract::tree_shape(&tree);
    let below = nodes(&tree["root"]);
    assert_eq!(below.len(), 1, "{tree}");
    assert_eq!(below[0]["execution_id"], child, "{tree}");
    assert_eq!(below[0]["state"], "PENDING_START", "{tree}");
    assert_eq!(below[0]["shard_id"], away, "{tree}");
    assert_eq!(below[0]["workflow_id"], child, "{tree}");
    assert_eq!(below[0]["parent_id"], parent, "{tree}");
    assert_eq!(below[0]["await_mode"], "awaited", "{tree}");

    // The relay starts the child once the target file takes it.
    open(&away_file)
        .execute_batch("DROP TRIGGER test_refuse_leaf;")
        .expect("drop the refusal trigger");
    wait_for(
        &host.client,
        &format!("/harvest/workflows/{parent}"),
        |body| body["execution"]["state"] == "COMPLETED",
    )
    .await;
    let started = read(&host.client, &format!("/workflows/{parent}/children")).await;
    wire_contract::children_shape(&started);
    assert_eq!(
        started["items"].as_array().map(Vec::len),
        Some(1),
        "{started}"
    );
    assert_eq!(item(&started, &child)["status"], "Completed", "{started}");
    host.close_all().await;
}

/// A parent with more pending cross-slot starts than `max_nodes` gives a
/// tree within the budget that reports the cut. The walk names the parent
/// of a row past the budget. `the_relay_rows_of_a_level_stop_at_the_fetch_window`
/// proves the bounded read. Twin of the Postgres
/// `a_pending_backlog_past_max_nodes_truncates_the_tree`.
#[tokio::test(flavor = "multi_thread")]
async fn a_pending_backlog_past_max_nodes_truncates_the_tree() {
    let dir = tempfile::tempdir().unwrap();
    let host = boot(dir.path(), "a", 2, None);
    let away = 8192;
    let away_file = refuse_leaves_on(&host, away).await;
    let id = id_on(2, "xlineage_pinned", slot(0), "backlog");
    let parent = start(&host.client, "xlineage_pinned", &id, json!(away)).await;
    let home_file = host.slot_file(slot(0));
    let child = recorded_pending_child(&host.client, &parent, &home_file).await;
    // Five more relay rows of the parent, each for a child of the away file.
    let home = open(&home_file);
    for _ in 0..5 {
        let more = ExecutionId::new_for_shard(slot(away)).to_string();
        home.execute(
            "INSERT INTO harvest_cross_shard_children (child_exec_id, parent_exec_id, \
             target_shard, status, parent_close_policy, workflow_name, child_spec, created_at) \
             SELECT ?1, parent_exec_id, target_shard, status, parent_close_policy, \
                    workflow_name, child_spec, created_at + 1 \
             FROM harvest_cross_shard_children WHERE child_exec_id = ?2",
            [more.as_str(), child.as_str()],
        )
        .expect("add a relay row");
        assert!(!holds(&away_file, &more), "the target file holds no child");
    }

    let tree = read(
        &host.client,
        &format!("/workflows/{parent}/tree?max_nodes=3"),
    )
    .await;
    wire_contract::tree_shape(&tree);
    assert_eq!(tree["node_count"], 3, "{tree}");
    assert_eq!(tree["status"], "complete", "{tree}");
    assert_eq!(tree["truncated"], true, "{tree}");
    assert_eq!(tree["truncation_reason"], "max_nodes", "{tree}");
    assert_eq!(tree["truncated_parent_ids"], json!([parent]), "{tree}");
    let below = nodes(&tree["root"]);
    assert_eq!(below.len(), 2, "{tree}");
    assert!(
        below.iter().all(|node| node["state"] == "PENDING_START"),
        "{tree}"
    );

    let summary = read(
        &host.client,
        &format!("/workflows/{parent}/tree?max_nodes=3&summary=true"),
    )
    .await;
    assert_eq!(summary["truncated"], true, "{summary}");
    assert_eq!(summary["total_descendants"], 2, "{summary}");
    host.close_all().await;
}

/// A tree level reads at most one window of relay rows from each file, and
/// a full window reports the cut. The window here holds a cycle row and the
/// real child. The cycle row takes a slot of the window but no node of the
/// budget. So the walk admits the child, sees no row past the budget, and
/// only the full window reports the cut. A read past the window would see
/// the third row and name the parent. Twin of the Postgres
/// `the_relay_rows_of_a_level_stop_at_the_fetch_window`.
#[tokio::test(flavor = "multi_thread")]
async fn the_relay_rows_of_a_level_stop_at_the_fetch_window() {
    let dir = tempfile::tempdir().unwrap();
    let host = boot(dir.path(), "a", 2, None);
    let away = 8192;
    let away_file = refuse_leaves_on(&host, away).await;
    let id = id_on(2, "xlineage_pinned", slot(0), "window");
    let parent = start(&host.client, "xlineage_pinned", &id, json!(away)).await;
    let home_file = host.slot_file(slot(0));
    let child = recorded_pending_child(&host.client, &parent, &home_file).await;
    // A cycle row before the child and one more row after it. The walk has
    // seen the parent, so it skips the cycle row. The cycle row waits in a
    // long retry backoff, so the relay never tries it.
    let past = ExecutionId::new_for_shard(slot(away)).to_string();
    let home = open(&home_file);
    for (row, shift, attempts, retry_at) in [
        (parent.as_str(), -1, 1, Some(i64::MAX / 2)),
        (past.as_str(), 1, 0, None),
    ] {
        home.execute(
            "INSERT INTO harvest_cross_shard_children (child_exec_id, parent_exec_id, \
             target_shard, status, parent_close_policy, workflow_name, child_spec, created_at, \
             attempts, last_attempt_at) \
             SELECT ?1, parent_exec_id, target_shard, status, parent_close_policy, \
                    workflow_name, child_spec, created_at + ?3, ?4, ?5 \
             FROM harvest_cross_shard_children WHERE child_exec_id = ?2",
            rusqlite::params![row, child.as_str(), shift, attempts, retry_at],
        )
        .expect("add a relay row");
    }
    assert!(!holds(&away_file, &past), "the target file holds no child");

    for query in ["max_nodes=2", "max_nodes=2&summary=true"] {
        let tree = read(&host.client, &format!("/workflows/{parent}/tree?{query}")).await;
        assert_eq!(tree["status"], "complete", "{query}: {tree}");
        assert_eq!(tree["truncated"], true, "{query}: {tree}");
        assert_eq!(tree["truncation_reason"], "max_nodes", "{query}: {tree}");
        assert_eq!(
            tree["truncated_parent_ids"],
            json!([]),
            "the row past the window is never read: {query}: {tree}"
        );
    }
    let tree = read(
        &host.client,
        &format!("/workflows/{parent}/tree?max_nodes=2"),
    )
    .await;
    wire_contract::tree_shape(&tree);
    assert_eq!(tree["node_count"], 2, "{tree}");
    let below = nodes(&tree["root"]);
    assert_eq!(below.len(), 1, "{tree}");
    assert_eq!(below[0]["execution_id"], child.as_str(), "{tree}");
    assert_eq!(below[0]["state"], "PENDING_START", "{tree}");
    for row in [parent.as_str(), past.as_str()] {
        assert_eq!(
            relay_status(&home_file, row).as_deref(),
            Some("PENDING_START"),
            "each row of the window test still waits: {row}"
        );
    }
    host.close_all().await;
}

/// Add a relay row of `id` in `home` as a copy of the row of `child`,
/// recorded `shift` milliseconds after it. A row with `held` waits in a
/// long retry backoff, so the relay never tries it.
fn copy_relay_row(home: &rusqlite::Connection, child: &str, id: &str, shift: i64, held: bool) {
    let (attempts, retry_at) = if held {
        (1, Some(i64::MAX / 2))
    } else {
        (0, None)
    };
    home.execute(
        "INSERT INTO harvest_cross_shard_children (child_exec_id, parent_exec_id, \
         target_shard, status, parent_close_policy, workflow_name, child_spec, created_at, \
         attempts, last_attempt_at) \
         SELECT ?1, parent_exec_id, target_shard, status, parent_close_policy, \
                workflow_name, child_spec, created_at + ?3, ?4, ?5 \
         FROM harvest_cross_shard_children WHERE child_exec_id = ?2",
        rusqlite::params![id, child, shift, attempts, retry_at],
    )
    .expect("add a relay row");
}

/// The execution id in the children cursor of `body`.
fn cursor_id(body: &Value) -> Option<String> {
    body["next_cursor"]
        .as_str()
        .and_then(|cursor| cursor.split_once('|'))
        .map(|(_, id)| id.to_owned())
}

/// A children page reads one window of relay rows past its cursor, newest
/// first, with its status and name filters in the query. The oldest relay
/// row has an id that does not parse, so a read that reaches it makes the
/// file fail. A page that reads only its window stays complete. The newest
/// row is a cycle row that the read drops, so the page reads one more
/// window to fill itself. Twin of the Postgres
/// `a_children_page_reads_one_window_of_relay_rows`.
#[tokio::test(flavor = "multi_thread")]
async fn a_children_page_reads_one_window_of_relay_rows() {
    let dir = tempfile::tempdir().unwrap();
    let host = boot(dir.path(), "a", 2, None);
    let away = 8192;
    let away_file = refuse_leaves_on(&host, away).await;
    let id = id_on(2, "xlineage_pinned", slot(0), "page");
    let parent = start(&host.client, "xlineage_pinned", &id, json!(away)).await;
    let home_file = host.slot_file(slot(0));
    let child = recorded_pending_child(&host.client, &parent, &home_file).await;
    let newer = ExecutionId::new_for_shard(slot(away)).to_string();
    let newest = ExecutionId::new_for_shard(slot(away)).to_string();
    let home = open(&home_file);
    copy_relay_row(&home, &child, &newer, 1, false);
    copy_relay_row(&home, &child, &newest, 2, false);
    copy_relay_row(&home, &child, &parent, 3, true);
    copy_relay_row(&home, &child, "corrupt-relay-row", -1_000, true);
    for row in [&newer, &newest] {
        assert!(!holds(&away_file, row), "the target file holds no child");
    }
    let base = format!("/workflows/{parent}/children");

    // The control: a read that reaches the corrupt row fails the file.
    let control = read(&host.client, &format!("{base}?limit=10")).await;
    assert_eq!(control["status"], "partial", "{control}");

    for depth in ["", "&depth=1"] {
        let first = read(&host.client, &format!("{base}?limit=1{depth}")).await;
        wire_contract::children_shape(&first);
        assert_eq!(first["status"], "complete", "{depth}: {first}");
        assert_eq!(item_ids(&first), sorted(&[&newest]), "{depth}: {first}");
        assert_eq!(
            item(&first, &newest)["status"],
            "PendingStart",
            "{depth}: {first}"
        );
        assert_eq!(
            cursor_id(&first).as_deref(),
            Some(newest.as_str()),
            "the dropped cycle row leaves the page a next cursor: {depth}: {first}"
        );
        let cursor = first["next_cursor"].as_str().unwrap().replace('|', "%7C");
        let second = read(
            &host.client,
            &format!("{base}?limit=1&cursor={cursor}{depth}"),
        )
        .await;
        assert_eq!(second["status"], "complete", "{depth}: {second}");
        assert_eq!(item_ids(&second), sorted(&[&newer]), "{depth}: {second}");
        assert_eq!(
            cursor_id(&second).as_deref(),
            Some(newer.as_str()),
            "{depth}: {second}"
        );

        for filter in ["status=Running", "workflow_name=xlineage_other"] {
            let none = read(&host.client, &format!("{base}?{filter}{depth}")).await;
            assert_eq!(none["status"], "complete", "{filter}{depth}: {none}");
            assert_eq!(
                item_ids(&none),
                [] as [String; 0],
                "{filter}{depth}: {none}"
            );
        }
    }
    for row in [&child, &newer, &newest, &parent] {
        assert_eq!(
            relay_status(&home_file, row).as_deref(),
            Some("PENDING_START"),
            "each relay row of the page test still waits: {row}"
        );
    }
    host.close_all().await;
}

/// The child ids of a children answer, sorted.
fn item_ids(body: &Value) -> Vec<String> {
    let mut ids: Vec<String> = body["items"]
        .as_array()
        .into_iter()
        .flatten()
        .filter_map(|item| item["exec_id"].as_str().map(str::to_owned))
        .collect();
    ids.sort();
    ids
}

/// The ids `ids`, sorted.
fn sorted(ids: &[&str]) -> Vec<String> {
    let mut ids: Vec<String> = ids.iter().map(|id| (*id).to_owned()).collect();
    ids.sort();
    ids
}

/// The child ids of every page of the children read `base`, one child a
/// page, sorted.
async fn paged_ids(client: &TestClient, base: &str) -> Vec<String> {
    let mut ids = Vec::new();
    let mut cursor: Option<String> = None;
    for _ in 0..10 {
        let page = cursor.as_ref().map_or_else(
            || format!("{base}?limit=1"),
            |cursor| format!("{base}?limit=1&cursor={cursor}"),
        );
        let body = read(client, &page).await;
        ids.extend(item_ids(&body));
        match body["next_cursor"].as_str() {
            Some(next) => cursor = Some(next.replace('|', "%7C")),
            None => break,
        }
    }
    ids.sort();
    ids
}

/// Let the relay create the child `pending` in the file at `away_file`,
/// and keep its relay row in the file at `home_file` as `PENDING_START`.
/// The home file refuses the mark and the delete of that row.
async fn hold_the_relay_row(home_file: &Path, away_file: &Path, pending: &str) {
    open(home_file)
        .execute_batch(
            "CREATE TRIGGER test_keep_mark BEFORE UPDATE OF status \
               ON harvest_cross_shard_children WHEN NEW.status <> OLD.status \
             BEGIN SELECT RAISE(ABORT, 'the test keeps the relay row'); END; \
             CREATE TRIGGER test_keep_row BEFORE DELETE ON harvest_cross_shard_children \
             BEGIN SELECT RAISE(ABORT, 'the test keeps the relay row'); END;",
        )
        .expect("create the triggers that keep the relay row");
    open(away_file)
        .execute_batch("DROP TRIGGER test_refuse_leaf;")
        .expect("drop the refusal trigger");
    let deadline = Instant::now() + Duration::from_secs(40);
    while !holds(away_file, pending) {
        assert!(
            Instant::now() < deadline,
            "the relay never created the child"
        );
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    assert_eq!(
        relay_status(home_file, pending).as_deref(),
        Some("PENDING_START")
    );
}

/// Drop the triggers of [`hold_the_relay_row`]. The reset of the backoff
/// lets the relay mark the row of `pending` at once.
fn release_the_relay_row(home_file: &Path, pending: &str) {
    let home = open(home_file);
    home.execute_batch("DROP TRIGGER test_keep_mark; DROP TRIGGER test_keep_row;")
        .expect("drop the triggers that keep the relay row");
    home.execute(
        "UPDATE harvest_cross_shard_children SET attempts = 0, last_attempt_at = NULL \
         WHERE child_exec_id = ?1",
        [pending],
    )
    .expect("reset the backoff of the relay row");
}

/// The children reads of `base`, while the relay row of the started child
/// `pending` still waits. No read lists `pending` as a pending start, and
/// each read lists `done` and `pending` once.
async fn no_read_lists_a_pending_start(client: &TestClient, base: &str, done: &str, pending: &str) {
    for query in ["status=PendingStart", "status=PendingStart&depth=1"] {
        let kept = read(client, &format!("{base}?{query}")).await;
        wire_contract::children_shape(&kept);
        assert_eq!(item_ids(&kept), [] as [String; 0], "{query}: {kept}");
        assert_eq!(kept["status"], "complete", "{query}: {kept}");
    }
    for query in ["", "?depth=1"] {
        let listed = read(client, &format!("{base}{query}")).await;
        assert_eq!(
            item_ids(&listed),
            sorted(&[done, pending]),
            "{query}: {listed}"
        );
        assert_ne!(
            item(&listed, pending)["status"],
            "PendingStart",
            "{query}: {listed}"
        );
    }
    assert_eq!(
        paged_ids(client, base).await,
        sorted(&[done, pending]),
        "each child shows once over the pages"
    );
}

/// The children filter `?status=PendingStart` selects the pending starts
/// only. Each other status leaves them out. A direct read and a deep read
/// filter in the same way. Twin of the Postgres
/// `a_status_filter_selects_the_pending_cross_shard_starts`.
#[tokio::test(flavor = "multi_thread")]
async fn a_status_filter_selects_the_pending_cross_slot_starts() {
    let dir = tempfile::tempdir().unwrap();
    let host = boot(dir.path(), "a", 2, None);
    let away = 8192;
    let warm = id_on(2, "slot_flow", slot(away), "warm");
    start(&host.client, "slot_flow", &warm, json!(true)).await;
    let away_file = host.slot_file(slot(away));
    open(&away_file)
        .execute_batch(
            "CREATE TRIGGER test_refuse_leaf BEFORE INSERT ON harvest_executions \
             WHEN NEW.workflow_name = 'xlineage_leaf' \
             BEGIN SELECT RAISE(ABORT, 'the test refuses the child'); END;",
        )
        .expect("create the refusal trigger");

    let id = id_on(2, "xlineage_pair", slot(0), "filter");
    let parent = start(&host.client, "xlineage_pair", &id, json!([0, away])).await;
    let home_file = host.slot_file(slot(0));
    let deadline = Instant::now() + Duration::from_secs(20);
    let (done, pending) = loop {
        let history = read(&host.client, &format!("/workflows/{parent}/history")).await;
        let started: Vec<String> = history["events"]
            .as_array()
            .into_iter()
            .flatten()
            .filter(|event| event["type"] == "ChildWorkflowStarted")
            .filter_map(|event| event["data"]["child_id"].as_str().map(str::to_owned))
            .collect();
        if let [done, pending] = started.as_slice()
            && relay_status(&home_file, pending).as_deref() == Some("PENDING_START")
        {
            break (done.clone(), pending.clone());
        }
        assert!(
            Instant::now() < deadline,
            "the parent never recorded its second child"
        );
        tokio::time::sleep(Duration::from_millis(50)).await;
    };
    let base = format!("/workflows/{parent}/children");

    let all = read(&host.client, &base).await;
    wire_contract::children_shape(&all);
    assert_eq!(item_ids(&all), sorted(&[&done, &pending]), "{all}");
    assert_eq!(item(&all, &done)["status"], "Completed", "{all}");
    assert_eq!(item(&all, &pending)["status"], "PendingStart", "{all}");

    for query in ["status=PendingStart", "status=PendingStart&depth=1"] {
        let only = read(&host.client, &format!("{base}?{query}")).await;
        wire_contract::children_shape(&only);
        assert_eq!(item_ids(&only), sorted(&[&pending]), "{query}: {only}");
        assert_eq!(only["status"], "complete", "{query}: {only}");
    }
    for query in ["status=Completed", "status=Completed&depth=1"] {
        let done_only = read(&host.client, &format!("{base}?{query}")).await;
        assert_eq!(
            item_ids(&done_only),
            sorted(&[&done]),
            "{query}: {done_only}"
        );
    }
    for query in ["status=Running", "status=Running&depth=1"] {
        let none = read(&host.client, &format!("{base}?{query}")).await;
        assert_eq!(item_ids(&none), [] as [String; 0], "{query}: {none}");
    }
    let both = read(
        &host.client,
        &format!("{base}?status=Completed,PendingStart"),
    )
    .await;
    assert_eq!(item_ids(&both), sorted(&[&done, &pending]), "{both}");

    // The relay creates a child before it marks the relay row. The home
    // file refuses the mark and the delete, so both rows exist. No read
    // lists that child as a pending start.
    hold_the_relay_row(&home_file, &away_file, &pending).await;
    no_read_lists_a_pending_start(&host.client, &base, &done, &pending).await;

    // Once the relay marks the row, no row is a pending start.
    release_the_relay_row(&home_file, &pending);
    wait_for(
        &host.client,
        &format!("/harvest/workflows/{parent}"),
        |body| body["execution"]["state"] == "COMPLETED",
    )
    .await;
    let after = read(&host.client, &format!("{base}?status=PendingStart")).await;
    assert_eq!(item_ids(&after), [] as [String; 0], "{after}");
    let completed = read(&host.client, &format!("{base}?status=Completed")).await;
    assert_eq!(
        item_ids(&completed),
        sorted(&[&done, &pending]),
        "{completed}"
    );
    host.close_all().await;
}

/// A slot file that the read cannot open makes the children read and the
/// tree read partial. Each answer names the shard of that file, and keeps
/// the rows of every other file. Twin of the Postgres
/// `an_unreachable_shard_degrades_children_and_tree_to_partial`.
#[tokio::test(flavor = "multi_thread")]
async fn an_unreadable_slot_file_gives_a_partial_lineage() {
    let dir = tempfile::tempdir().unwrap();
    let host = boot(dir.path(), "a", 4, None);
    let (root, child, grandchild) = three_file_lineage(&host, "unreadable").await;
    host.close_open().await;
    let file = host.slot_file(slot(SLOTS[2]));
    let moved = file.with_extension("moved");
    std::fs::rename(&file, &moved).unwrap();
    std::fs::create_dir_all(&file).unwrap();

    let deep = read(&host.client, &format!("/workflows/{root}/children?depth=1")).await;
    let tree = read(&host.client, &format!("/workflows/{root}/tree")).await;

    std::fs::remove_dir(&file).unwrap();
    std::fs::rename(&moved, &file).unwrap();
    for body in [&deep, &tree] {
        assert_eq!(body["status"], "partial", "{body}");
        let unavailable = body["unavailable_shards"]
            .as_array()
            .cloned()
            .unwrap_or_default();
        assert_eq!(unavailable.len(), 1, "{body}");
        assert_eq!(unavailable[0]["shard_id"], SLOTS[2], "{body}");
        assert!(
            unavailable[0]["reason"]
                .as_str()
                .is_some_and(|reason| !reason.is_empty()),
            "{body}"
        );
        assert!(!body.to_string().contains(&grandchild), "{body}");
    }
    assert_eq!(deep["items"].as_array().map(Vec::len), Some(1), "{deep}");
    assert_eq!(item(&deep, &child)["shard_id"], SLOTS[1], "{deep}");
    let middle = nodes(&tree["root"]);
    assert_eq!(middle.len(), 1, "{tree}");
    assert_eq!(middle[0]["execution_id"], child, "{tree}");
    host.close_all().await;
}

/// The child that a history records as started, if any.
fn started_child(history: &Value) -> Option<String> {
    history["events"]
        .as_array()
        .into_iter()
        .flatten()
        .find(|event| event["type"] == "ChildWorkflowStarted")
        .and_then(|event| event["data"]["child_id"].as_str())
        .map(str::to_owned)
}

/// The child that the history of `parent` records as started, once `done`
/// holds for it.
async fn started_child_when(
    client: &TestClient,
    parent: &str,
    done: impl Fn(&str) -> bool,
) -> String {
    let deadline = Instant::now() + Duration::from_secs(20);
    loop {
        let history = read(client, &format!("/workflows/{parent}/history")).await;
        if let Some(child) = started_child(&history).filter(|child| done(child)) {
            return child;
        }
        assert!(Instant::now() < deadline, "{parent} recorded no such child");
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
}

/// The leaf probe of a tree read counts a relay row that waits for its
/// start as a child. A tree cut at the child names that child as truncated.
/// Its own child is only a relay row in the file of the child. Twin
/// of the Postgres `the_leaf_probe_counts_a_pending_cross_shard_start`.
#[tokio::test(flavor = "multi_thread")]
async fn the_leaf_probe_counts_a_pending_cross_slot_start() {
    let dir = tempfile::tempdir().unwrap();
    let host = boot(dir.path(), "a", 4, None);
    // A run on the away slot creates its file.
    let warm = id_on(4, "slot_flow", slot(SLOTS[2]), "warm");
    start(&host.client, "slot_flow", &warm, json!(true)).await;
    let away_file = host.slot_file(slot(SLOTS[2]));
    open(&away_file)
        .execute_batch(
            "CREATE TRIGGER test_refuse_leaf BEFORE INSERT ON harvest_executions \
             WHEN NEW.workflow_name = 'xlineage_leaf' \
             BEGIN SELECT RAISE(ABORT, 'the test refuses the child'); END;",
        )
        .expect("create the refusal trigger");

    let id = id_on(4, "xlineage_root", slot(SLOTS[0]), "probe");
    let root = start(
        &host.client,
        "xlineage_root",
        &id,
        json!([SLOTS[1], SLOTS[2]]),
    )
    .await;
    let middle_file = host.slot_file(slot(SLOTS[1]));
    let middle = started_child_when(&host.client, &root, |middle| {
        middle_file.exists() && holds(&middle_file, middle)
    })
    .await;
    let leaf = started_child_when(&host.client, &middle, |leaf| {
        relay_status(&middle_file, leaf).as_deref() == Some("PENDING_START")
    })
    .await;
    assert!(!holds(&away_file, &leaf), "the target file holds no leaf");

    let tree = read(&host.client, &format!("/workflows/{root}/tree?max_depth=1")).await;
    wire_contract::tree_shape(&tree);
    assert_eq!(tree["node_count"], 2, "{tree}");
    assert_eq!(tree["status"], "complete", "{tree}");
    assert_eq!(tree["truncated"], true, "{tree}");
    assert_eq!(tree["truncation_reason"], "max_depth", "{tree}");
    assert_eq!(tree["truncated_parent_ids"], json!([middle]), "{tree}");

    open(&away_file)
        .execute_batch("DROP TRIGGER test_refuse_leaf;")
        .expect("drop the refusal trigger");
    wait_for(
        &host.client,
        &format!("/harvest/workflows/{root}"),
        |body| body["execution"]["state"] == "COMPLETED",
    )
    .await;
    host.close_all().await;
}

/// The child ids that the history of `exec` records as started, in the
/// order of their start.
async fn started_children(client: &TestClient, exec: &str) -> Vec<String> {
    let body = read(client, &format!("/workflows/{exec}/history")).await;
    body["events"]
        .as_array()
        .into_iter()
        .flatten()
        .filter(|event| event["type"] == "ChildWorkflowStarted")
        .filter_map(|event| event["data"]["child_id"].as_str().map(str::to_owned))
        .collect()
}

/// A tree level drops a relay row whose child its target file holds,
/// also when that child lies past the fetch window of the level.
/// The relay row of the newest child still waits here, and it holds an
/// older record time than each real child. A read that shows it lists the
/// child as `PENDING_START`, and the row takes the node of the oldest real
/// child. Twin of the Postgres
/// `a_tree_level_drops_a_relay_row_whose_child_is_past_its_window`.
#[tokio::test(flavor = "multi_thread")]
async fn a_tree_level_drops_a_relay_row_whose_child_is_past_its_window() {
    let dir = tempfile::tempdir().unwrap();
    let host = boot(dir.path(), "a", 2, None);
    let away = 8192;
    let id = id_on(2, "xlineage_pair", slot(0), "past");
    let parent = start(
        &host.client,
        "xlineage_pair",
        &id,
        json!([away, away, away]),
    )
    .await;
    wait_for(
        &host.client,
        &format!("/harvest/workflows/{parent}"),
        |body| {
            assert_ne!(body["execution"]["state"], "FAILED", "{body}");
            body["execution"]["state"] == "COMPLETED"
        },
    )
    .await;
    let children = started_children(&host.client, &parent).await;
    let [oldest, older, newest] = children.as_slice() else {
        panic!("the parent started three children: {children:?}");
    };
    let home_file = host.slot_file(slot(0));
    let away_file = host.slot_file(slot(away));
    assert!(holds(&away_file, newest), "the target file holds the child");
    // The relay created the newest child, and its relay row still waits.
    // The relay retires the row of a child that ends, so the test writes
    // it again. It waits in a long retry backoff, so the relay never tries
    // it. Its record time is an hour before the start of each child.
    let recorded_at = jiff::Timestamp::now().as_millisecond() - 3_600_000;
    let written = open(&home_file)
        .execute(
            "INSERT INTO harvest_cross_shard_children (child_exec_id, parent_exec_id, \
             target_shard, status, workflow_name, child_spec, created_at, attempts, \
             last_attempt_at) \
             VALUES (?1, ?2, ?3, 'PENDING_START', 'xlineage_leaf', '{}', ?4, 1, ?5)",
            rusqlite::params![
                newest.as_str(),
                parent.as_str(),
                away,
                recorded_at,
                i64::MAX / 2
            ],
        )
        .expect("hold the relay row");
    assert_eq!(written, 1, "the test writes one relay row");

    // A budget of one child gives a window of two rows. The target file
    // gives the two oldest children, and the newest one lies past it.
    let tree = read(
        &host.client,
        &format!("/workflows/{parent}/tree?max_nodes=2"),
    )
    .await;
    wire_contract::tree_shape(&tree);
    let below = nodes(&tree["root"]);
    assert!(
        below.iter().all(|node| node["state"] != "PENDING_START"),
        "a started child never shows as a pending start: {tree}"
    );
    assert_eq!(below.len(), 1, "{tree}");
    assert_eq!(
        below[0]["execution_id"],
        oldest.as_str(),
        "the relay row takes no node of an older real child: {tree}"
    );
    assert_eq!(below[0]["state"], "COMPLETED", "{tree}");
    assert_eq!(tree["status"], "complete", "{tree}");
    assert_eq!(tree["truncated"], true, "{tree}");
    assert_eq!(tree["truncation_reason"], "max_nodes", "{tree}");
    assert_eq!(tree["truncated_parent_ids"], json!([parent]), "{tree}");

    let summary = read(
        &host.client,
        &format!("/workflows/{parent}/tree?max_nodes=2&summary=true"),
    )
    .await;
    assert_eq!(summary["total_descendants"], 1, "{summary}");
    assert_eq!(summary["counts"]["completed"], 1, "{summary}");
    assert_eq!(summary["counts"]["pending_start"], Value::Null, "{summary}");

    let whole = read(&host.client, &format!("/workflows/{parent}/tree")).await;
    let mut listed: Vec<String> = nodes(&whole["root"])
        .iter()
        .map(|node| {
            assert_eq!(node["state"], "COMPLETED", "{whole}");
            node["execution_id"].as_str().unwrap_or_default().to_owned()
        })
        .collect();
    listed.sort();
    assert_eq!(listed, sorted(&[oldest, older, newest]), "{whole}");
    assert_eq!(
        relay_status(&home_file, newest).as_deref(),
        Some("PENDING_START"),
        "the relay row still waits"
    );
    host.close_all().await;
}

/// A tree level keeps a relay row whose target file gave a window that is
/// not full, also when that file holds its child.
///
/// The level reads each file once, in slot order. So the relay can create
/// a child in its target file after the read of that file. The file of the
/// relay row can come later in that order. The child is then absent from the
/// level, and its relay row still waits. A window that is not full cut no
/// child, so the level shows the row as `PENDING_START`. The test makes
/// that state: the target file holds a run with no parent, and the home
/// file holds a relay row for it. Twin of the Postgres
/// `a_tree_level_keeps_a_relay_row_whose_target_window_is_not_full`.
#[tokio::test(flavor = "multi_thread")]
async fn a_tree_level_keeps_a_relay_row_whose_target_window_is_not_full() {
    let dir = tempfile::tempdir().unwrap();
    let host = boot(dir.path(), "a", 2, None);
    let away = 8192;
    let id = id_on(2, "xlineage_pair", slot(0), "late");
    let parent = start(&host.client, "xlineage_pair", &id, json!([away])).await;
    wait_for(
        &host.client,
        &format!("/harvest/workflows/{parent}"),
        |body| {
            assert_ne!(body["execution"]["state"], "FAILED", "{body}");
            body["execution"]["state"] == "COMPLETED"
        },
    )
    .await;
    let children = started_children(&host.client, &parent).await;
    let [listed] = children.as_slice() else {
        panic!("the parent started one child: {children:?}");
    };
    let home_file = host.slot_file(slot(0));
    let away_file = host.slot_file(slot(away));
    // The relay created this child after the level read of its file. The
    // run has no parent, so the level read leaves it out as the race does.
    let late = autumn_harvest::types::ExecutionId::new().to_string();
    open(&away_file)
        .execute(
            "INSERT INTO harvest_executions (exec_id, workflow_name, input_json, state) \
             VALUES (?1, 'xlineage_leaf', 'null', 'RUNNING')",
            [late.as_str()],
        )
        .expect("add the late child");
    assert!(holds(&away_file, &late), "the target file holds the child");
    let recorded_at = jiff::Timestamp::now().as_millisecond() - 3_600_000;
    let written = open(&home_file)
        .execute(
            "INSERT INTO harvest_cross_shard_children (child_exec_id, parent_exec_id, \
             target_shard, status, workflow_name, child_spec, created_at, attempts, \
             last_attempt_at) \
             VALUES (?1, ?2, ?3, 'PENDING_START', 'xlineage_leaf', '{}', ?4, 1, ?5)",
            rusqlite::params![
                late.as_str(),
                parent.as_str(),
                away,
                recorded_at,
                i64::MAX / 2
            ],
        )
        .expect("hold the relay row");
    assert_eq!(written, 1, "the test writes one relay row");

    let tree = read(&host.client, &format!("/workflows/{parent}/tree")).await;
    wire_contract::tree_shape(&tree);
    let below = nodes(&tree["root"]);
    let state_of = |exec: &str| {
        below
            .iter()
            .find(|node| node["execution_id"] == exec)
            .map(|node| node["state"].clone())
    };
    assert_eq!(below.len(), 2, "{tree}");
    assert_eq!(state_of(listed), Some(json!("COMPLETED")), "{tree}");
    assert_eq!(
        state_of(&late),
        Some(json!("PENDING_START")),
        "a child that no window cut keeps its relay row: {tree}"
    );
    assert_eq!(tree["status"], "complete", "{tree}");
    assert_eq!(tree["truncated"], false, "{tree}");
    host.close_all().await;
}

/// A children page shows a child that the relay created after the child
/// read of its target file, while the relay row still waits.
///
/// The page reads its files once, in slot order. So the relay can create a
/// child in its target file after the read of that file. The file of the
/// relay row can come later in that order. The child is then absent from
/// the child read, and its relay row still waits. The page reads the run of
/// that child from its target file, and the run shows with its own status.
/// The filters and the cursor of the page apply to that run, so it shows
/// once and in its place. The test makes that state: the target file holds
/// a run with no parent, and the home file holds a relay row for it. Twin
/// of the Postgres
/// `a_children_page_shows_a_child_that_its_child_read_did_not_list`.
#[tokio::test(flavor = "multi_thread")]
async fn a_children_page_shows_a_child_that_its_child_read_did_not_list() {
    let dir = tempfile::tempdir().unwrap();
    let host = boot(dir.path(), "a", 2, None);
    let away = 8192;
    let id = id_on(2, "xlineage_pair", slot(0), "late_page");
    let parent = start(&host.client, "xlineage_pair", &id, json!([away])).await;
    wait_for(
        &host.client,
        &format!("/harvest/workflows/{parent}"),
        |body| {
            assert_ne!(body["execution"]["state"], "FAILED", "{body}");
            body["execution"]["state"] == "COMPLETED"
        },
    )
    .await;
    let children = started_children(&host.client, &parent).await;
    let [listed] = children.as_slice() else {
        panic!("the parent started one child: {children:?}");
    };
    let home_file = host.slot_file(slot(0));
    let away_file = host.slot_file(slot(away));
    // The relay created this child after the child read of its file. The
    // run has no parent, so the child read leaves it out as the race does.
    // The drive pass drives each RUNNING run, and a slow pass can complete
    // this one mid-test. A far retry backoff keeps it RUNNING.
    let late = autumn_harvest::types::ExecutionId::new().to_string();
    let started_at = jiff::Timestamp::now().as_microsecond();
    open(&away_file)
        .execute(
            "INSERT INTO harvest_executions (exec_id, workflow_name, input_json, state, \
             started_at, local_retry_at) \
             VALUES (?1, 'xlineage_leaf', 'null', 'RUNNING', ?2, ?3)",
            rusqlite::params![late.as_str(), started_at, i64::MAX / 2],
        )
        .expect("add the late child");
    assert!(holds(&away_file, &late), "the target file holds the child");
    let recorded_at = jiff::Timestamp::now().as_millisecond() - 3_600_000;
    let written = open(&home_file)
        .execute(
            "INSERT INTO harvest_cross_shard_children (child_exec_id, parent_exec_id, \
             target_shard, status, workflow_name, child_spec, created_at, attempts, \
             last_attempt_at) \
             VALUES (?1, ?2, ?3, 'PENDING_START', 'xlineage_leaf', '{}', ?4, 1, ?5)",
            rusqlite::params![
                late.as_str(),
                parent.as_str(),
                away,
                recorded_at,
                i64::MAX / 2
            ],
        )
        .expect("hold the relay row");
    assert_eq!(written, 1, "the test writes one relay row");
    let base = format!("/workflows/{parent}/children");

    let all = read(&host.client, &format!("{base}?limit=10")).await;
    wire_contract::children_shape(&all);
    assert_eq!(all["status"], "complete", "{all}");
    assert_eq!(
        item_ids(&all),
        sorted(&[listed, &late]),
        "the late child shows: {all}"
    );
    assert_eq!(item(&all, &late)["status"], "Running", "{all}");

    // The late child starts last, so it leads the first page. The second
    // page is past it, so the late child does not show again.
    let first = read(&host.client, &format!("{base}?limit=1")).await;
    assert_eq!(first["status"], "complete", "{first}");
    assert_eq!(item_ids(&first), sorted(&[&late]), "{first}");
    assert_eq!(cursor_id(&first).as_deref(), Some(late.as_str()), "{first}");
    let cursor = first["next_cursor"].as_str().unwrap().replace('|', "%7C");
    let second = read(&host.client, &format!("{base}?limit=1&cursor={cursor}")).await;
    assert_eq!(second["status"], "complete", "{second}");
    assert_eq!(item_ids(&second), sorted(&[listed]), "{second}");
    assert_eq!(second["next_cursor"], Value::Null, "{second}");

    for (filter, expected) in [
        ("status=PendingStart", Vec::new()),
        ("status=Running,PendingStart", sorted(&[&late])),
        ("status=Completed", sorted(&[listed])),
        ("workflow_name=xlineage_leaf", sorted(&[listed, &late])),
        ("workflow_name=xlineage_other", Vec::new()),
    ] {
        let page = read(&host.client, &format!("{base}?{filter}")).await;
        assert_eq!(page["status"], "complete", "{filter}: {page}");
        assert_eq!(item_ids(&page), expected, "{filter}: {page}");
    }

    // A deep read probes the held run of the relay row, as a page does, so
    // the late child shows there too.
    let deep = read(&host.client, &format!("{base}?limit=10&depth=1")).await;
    assert_eq!(deep["status"], "complete", "{deep}");
    assert_eq!(item_ids(&deep), sorted(&[listed, &late]), "{deep}");
    host.close_all().await;
}

/// The child ids of every page of the children read `base`, one child a
/// page, in page order. Each page must be complete.
async fn ordered_page_ids(client: &TestClient, base: &str) -> Vec<String> {
    let mut ids = Vec::new();
    let mut cursor: Option<String> = None;
    for _ in 0..20 {
        let page = cursor.as_ref().map_or_else(
            || format!("{base}?limit=1"),
            |cursor| format!("{base}?limit=1&cursor={cursor}"),
        );
        let body = read(client, &page).await;
        assert_eq!(body["status"], "complete", "{page}: {body}");
        ids.extend(item_ids(&body));
        match body["next_cursor"].as_str() {
            Some(next) => cursor = Some(next.replace('|', "%7C")),
            None => break,
        }
    }
    ids
}

/// A children page counts each held run toward its window.
///
/// Each relay row here belongs to a child that its target file holds. The
/// runs have no parent, so no child read lists them. Each run shows in
/// place of its relay row. A page of one child reads one window of relay
/// rows, as a page of waiting rows does. The oldest relay row has an id
/// that does not parse, so a read that reaches it makes the file fail. So
/// a page that reads each window of the backlog while its held runs pile up
/// turns partial. Twin of the Postgres
/// `a_children_page_counts_its_held_runs_toward_its_window`.
#[tokio::test(flavor = "multi_thread")]
async fn a_children_page_counts_its_held_runs_toward_its_window() {
    let dir = tempfile::tempdir().unwrap();
    let host = boot(dir.path(), "a", 2, None);
    let away = 8192;
    let id = id_on(2, "xlineage_pair", slot(0), "held_window");
    let parent = start(&host.client, "xlineage_pair", &id, json!([away])).await;
    wait_for(
        &host.client,
        &format!("/harvest/workflows/{parent}"),
        |body| {
            assert_ne!(body["execution"]["state"], "FAILED", "{body}");
            body["execution"]["state"] == "COMPLETED"
        },
    )
    .await;
    let children = started_children(&host.client, &parent).await;
    let [listed] = children.as_slice() else {
        panic!("the parent started one child: {children:?}");
    };
    let home_file = host.slot_file(slot(0));
    let away_file = host.slot_file(slot(away));
    let started_at = jiff::Timestamp::now().as_microsecond();
    let recorded_at = jiff::Timestamp::now().as_millisecond() - 3_600_000;
    let mut held = Vec::new();
    for n in 0..8_i64 {
        // The relay created this child, and its relay row still waits.
        let child = autumn_harvest::types::ExecutionId::new().to_string();
        open(&away_file)
            .execute(
                "INSERT INTO harvest_executions (exec_id, workflow_name, input_json, state, \
                 started_at) VALUES (?1, 'xlineage_leaf', 'null', 'RUNNING', ?2)",
                rusqlite::params![child.as_str(), started_at + n],
            )
            .expect("add a held child");
        open(&home_file)
            .execute(
                "INSERT INTO harvest_cross_shard_children (child_exec_id, parent_exec_id, \
                 target_shard, status, workflow_name, child_spec, created_at, attempts, \
                 last_attempt_at) \
                 VALUES (?1, ?2, ?3, 'PENDING_START', 'xlineage_leaf', '{}', ?4, 1, ?5)",
                rusqlite::params![
                    child.as_str(),
                    parent.as_str(),
                    away,
                    recorded_at + n,
                    i64::MAX / 2
                ],
            )
            .expect("hold the relay row");
        held.push(child);
    }
    let base = format!("/workflows/{parent}/children");

    // The cursor reaches each child once, newest start first.
    let mut expected: Vec<String> = held.iter().rev().cloned().collect();
    expected.push(listed.clone());
    assert_eq!(ordered_page_ids(&host.client, &base).await, expected);

    let newest = held[held.len() - 1].clone();
    copy_relay_row(
        &open(&home_file),
        &newest,
        "corrupt-relay-row",
        -3_600_000,
        true,
    );
    // The control: a read that reaches the corrupt row fails the file.
    let control = read(&host.client, &format!("{base}?limit=10")).await;
    assert_eq!(control["status"], "partial", "{control}");

    let first = read(&host.client, &format!("{base}?limit=1")).await;
    wire_contract::children_shape(&first);
    assert_eq!(
        first["status"], "complete",
        "the held runs fill the window: {first}"
    );
    assert_eq!(item_ids(&first), sorted(&[&newest]), "{first}");
    // The engine may run the held child, so its status can change. It
    // shows as a run, not as its relay row.
    assert_ne!(item(&first, &newest)["status"], "PendingStart", "{first}");
    assert_eq!(
        cursor_id(&first).as_deref(),
        Some(newest.as_str()),
        "{first}"
    );
    let cursor = first["next_cursor"].as_str().unwrap().replace('|', "%7C");
    let second = read(&host.client, &format!("{base}?limit=1&cursor={cursor}")).await;
    assert_eq!(second["status"], "complete", "{second}");
    let next = &held[held.len() - 2];
    assert_eq!(item_ids(&second), sorted(&[next]), "{second}");
    assert_eq!(
        cursor_id(&second).as_deref(),
        Some(next.as_str()),
        "{second}"
    );
    host.close_all().await;
}

/// Start a `slot_flow` run on the slot `slot`, so its file exists. Wait
/// until it completes. Returns the run.
async fn finished_run_on(host: &Host, slot_id: i32, name: &str) -> String {
    let id = id_on(2, "slot_flow", slot(slot_id), name);
    let exec = start(&host.client, "slot_flow", &id, json!(false)).await;
    wait_for(
        &host.client,
        &format!("/harvest/workflows/{exec}"),
        |body| body["execution"]["state"] == "COMPLETED",
    )
    .await;
    exec
}

/// Add `count` relay rows of `parent` to `home_file` whose children
/// `away_file` holds already, with no parent link, so no child read lists
/// them.
fn held_backlog(home_file: &Path, away_file: &Path, parent: &str, away: i32, count: i64) {
    let started_at = jiff::Timestamp::now().as_microsecond();
    let recorded_at = jiff::Timestamp::now().as_millisecond() - 3_600_000;
    for n in 0..count {
        let child = autumn_harvest::types::ExecutionId::new().to_string();
        open(away_file)
            .execute(
                "INSERT INTO harvest_executions (exec_id, workflow_name, input_json, state, \
                 started_at) VALUES (?1, 'xlineage_leaf', 'null', 'RUNNING', ?2)",
                rusqlite::params![child.as_str(), started_at + n],
            )
            .expect("add a held child");
        open(home_file)
            .execute(
                "INSERT INTO harvest_cross_shard_children (child_exec_id, parent_exec_id, \
                 target_shard, status, workflow_name, child_spec, created_at, attempts, \
                 last_attempt_at) \
                 VALUES (?1, ?2, ?3, 'PENDING_START', 'xlineage_leaf', '{}', ?4, 1, ?5)",
                rusqlite::params![child.as_str(), parent, away, recorded_at + n, i64::MAX / 2],
            )
            .expect("hold the relay row");
    }
}

/// A children page reads at most `MAX_PENDING_WINDOWS` windows of relay
/// rows from one file. Each relay row here belongs to a child that the
/// away file holds. `?status=PendingStart` leaves each such run out, so no
/// row fills the window. A page of one child reads two rows a window. A
/// backlog of more than eight windows makes the page stop at the cap, and
/// the page is partial with the reason of the cap. A smaller backlog stays
/// complete. Twin of the Postgres
/// `a_relay_backlog_past_the_window_cap_marks_the_page_partial`.
#[tokio::test(flavor = "multi_thread")]
async fn a_relay_backlog_past_the_window_cap_marks_the_page_partial() {
    let dir = tempfile::tempdir().unwrap();
    let host = boot(dir.path(), "a", 2, None);
    let away = 8192;
    let small = finished_run_on(&host, 0, "cap_small").await;
    let large = finished_run_on(&host, 0, "cap_large").await;
    finished_run_on(&host, away, "cap_warm").await;
    let home_file = host.slot_file(slot(0));
    let away_file = host.slot_file(slot(away));
    held_backlog(&home_file, &away_file, &small, away, 6);
    held_backlog(&home_file, &away_file, &large, away, 20);

    let whole = read(
        &host.client,
        &format!("/workflows/{small}/children?status=PendingStart&limit=1"),
    )
    .await;
    assert_eq!(whole["status"], "complete", "{whole}");
    assert!(item_ids(&whole).is_empty(), "{whole}");

    let capped = read(
        &host.client,
        &format!("/workflows/{large}/children?status=PendingStart&limit=1"),
    )
    .await;
    assert_eq!(capped["status"], "partial", "{capped}");
    assert!(
        capped["unavailable_shards"]
            .as_array()
            .into_iter()
            .flatten()
            .any(|shard| shard["reason"]
                .as_str()
                .is_some_and(|reason| reason.contains("relay backlog"))),
        "{capped}"
    );
    assert!(item_ids(&capped).is_empty(), "{capped}");

    // A deep read stops at the same cap.
    let deep = read(
        &host.client,
        &format!("/workflows/{large}/children?status=PendingStart&limit=1&depth=1"),
    )
    .await;
    assert_eq!(deep["status"], "partial", "{deep}");
    host.close_all().await;
}

/// The stack, the diagnosis and the UI detail of a run list its open
/// children from every slot file. A child in another file than its parent
/// shows, and so does a relay row that waits for its start. Before the fix
/// each read asked the file of the run only. Twin of the Postgres
/// `the_stack_diagnosis_and_detail_list_children_on_other_shards`.
#[tokio::test(flavor = "multi_thread")]
async fn the_stack_diagnosis_and_detail_list_children_in_other_slot_files() {
    let dir = tempfile::tempdir().unwrap();
    let host = boot(dir.path(), "a", 2, None);
    let away = 8192;
    let away_file = refuse_leaves_on(&host, away).await;
    let id = id_on(2, "xlineage_pinned", slot(0), "open_children");
    let parent = start(&host.client, "xlineage_pinned", &id, json!(away)).await;
    let home_file = host.slot_file(slot(0));
    let waiting = recorded_pending_child(&host.client, &parent, &home_file).await;
    // A running child of the parent in another file. The refusal trigger
    // of that file stops only `xlineage_leaf` runs.
    let other = autumn_harvest::types::ExecutionId::new().to_string();
    open(&away_file)
        .execute(
            "INSERT INTO harvest_executions (exec_id, workflow_name, input_json, state, \
             started_at, parent_exec_id) \
             VALUES (?1, 'xlineage_other', 'null', 'RUNNING', ?2, ?3)",
            rusqlite::params![
                other.as_str(),
                jiff::Timestamp::now().as_microsecond(),
                parent.as_str()
            ],
        )
        .expect("add a child in another file");
    assert!(!holds(&away_file, &waiting));

    let stack = read(&host.client, &format!("/workflows/{parent}/stack")).await;
    let listed: std::collections::BTreeMap<String, String> = stack["pending_child_workflows"]
        .as_array()
        .into_iter()
        .flatten()
        .map(|child| {
            (
                child["child_exec_id"]
                    .as_str()
                    .unwrap_or_default()
                    .to_owned(),
                child["state"].as_str().unwrap_or_default().to_owned(),
            )
        })
        .collect();
    assert_eq!(
        listed.get(&other).map(String::as_str),
        Some("RUNNING"),
        "{stack}"
    );
    assert_eq!(
        listed.get(&waiting).map(String::as_str),
        Some("PENDING_START"),
        "{stack}"
    );
    assert_eq!(listed.len(), 2, "{stack}");

    let diagnosis = read(&host.client, &format!("/workflows/{parent}/diagnose")).await;
    assert_eq!(
        diagnosis["blocked_on"]["type"], "pending_child",
        "{diagnosis}"
    );

    let page = host
        .client
        .get(&format!("/harvest/ui/workflows/{parent}"))
        .send()
        .await;
    page.assert_ok();
    assert!(page.text().contains(&other), "the detail lists the child");
    host.close_all().await;
}

/// A tree names a node whose child retention demoted into a summary row.
/// The summary row sits in another slot file than its parent. Twin of the
/// Postgres `a_child_demoted_into_a_retention_summary_is_reported_not_silently_dropped`.
#[tokio::test(flavor = "multi_thread")]
async fn a_child_demoted_into_a_retention_summary_is_reported_not_silently_dropped() {
    let dir = tempfile::tempdir().unwrap();
    let host = boot(dir.path(), "a", 2, None);
    let root = finished_run_on(&host, 0, "summary_root").await;
    finished_run_on(&host, 8192, "summary_warm").await;
    let now = jiff::Timestamp::now().as_microsecond();
    open(&host.slot_file(slot(8192)))
        .execute(
            "INSERT INTO harvest_execution_summaries (exec_id, workflow_name, workflow_id, \
             state, started_at, completed_at, parent_exec_id, summarized_at) \
             VALUES (?1, 'xlineage_leaf', 'demoted', 'FAILED', ?2, ?2, ?3, ?2)",
            rusqlite::params![
                autumn_harvest::types::ExecutionId::new().to_string(),
                now,
                root.as_str()
            ],
        )
        .expect("add a summary child");

    let body = read(&host.client, &format!("/workflows/{root}/tree")).await;
    let named: Vec<&str> = body["retained_summary_parent_ids"]
        .as_array()
        .expect("retained_summary_parent_ids must be present")
        .iter()
        .filter_map(Value::as_str)
        .collect();
    assert_eq!(named, [root.as_str()], "{body}");
    host.close_all().await;
}

/// The cross-slot relay counts each failed start of a child on its row. A
/// refused start records an attempt and its error, so the relay backs off
/// as the Postgres relay does. Before the fix the relay retried a refused
/// start at its fixed cadence, with no count. Twin of the Postgres relay
/// backoff of `harvest_cross_shard_children`.
#[tokio::test(flavor = "multi_thread")]
async fn a_refused_cross_slot_start_counts_its_attempts() {
    let dir = tempfile::tempdir().unwrap();
    let host = boot(dir.path(), "a", 2, None);
    let away = 8192;
    refuse_leaves_on(&host, away).await;
    let id = id_on(2, "xlineage_pinned", slot(0), "backoff");
    let parent = start(&host.client, "xlineage_pinned", &id, json!(away)).await;
    let home_file = host.slot_file(slot(0));
    let child = recorded_pending_child(&host.client, &parent, &home_file).await;
    let deadline = Instant::now() + Duration::from_secs(30);
    loop {
        let (attempts, error): (i64, Option<String>) = open(&home_file)
            .query_row(
                "SELECT attempts, last_error FROM harvest_cross_shard_children \
                 WHERE child_exec_id = ?1",
                [child.as_str()],
                |row| Ok((row.get(0)?, row.get(1)?)),
            )
            .expect("read the relay row");
        if attempts >= 1 {
            let error = error.unwrap_or_default();
            assert!(
                error.contains("the test refuses the child"),
                "the row records the refusal: {error}"
            );
            break;
        }
        assert!(
            Instant::now() < deadline,
            "the relay never counted an attempt"
        );
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    host.close_all().await;
}

/// A relay row can still wait when its child ended, for example when the
/// relay created the child but could not mark its row. The stack lists open
/// children only, so it leaves that child out. The row must not bring it
/// back as `PENDING_START`. Twin of the Postgres
/// `the_stack_leaves_out_an_ended_child_whose_relay_row_waits`.
#[tokio::test(flavor = "multi_thread")]
async fn the_stack_leaves_out_an_ended_child_whose_relay_row_waits() {
    let dir = tempfile::tempdir().unwrap();
    let host = boot(dir.path(), "a", 2, None);
    let away = 8192;
    // The parent waits for a signal, so it stays open and has a stack.
    let id = id_on(2, "slot_flow", slot(0), "ended_parent");
    let parent = start(&host.client, "slot_flow", &id, json!(true)).await;
    finished_run_on(&host, away, "ended_warm").await;
    let ended = autumn_harvest::types::ExecutionId::new().to_string();
    open(&host.slot_file(slot(away)))
        .execute(
            "INSERT INTO harvest_executions (exec_id, workflow_name, input_json, state, \
             started_at, parent_exec_id) \
             VALUES (?1, 'xlineage_leaf', 'null', 'COMPLETED', ?2, ?3)",
            rusqlite::params![
                ended.as_str(),
                jiff::Timestamp::now().as_microsecond(),
                parent.as_str()
            ],
        )
        .expect("add an ended child");
    open(&host.slot_file(slot(0)))
        .execute(
            "INSERT INTO harvest_cross_shard_children (child_exec_id, parent_exec_id, \
             target_shard, status, workflow_name, child_spec, created_at, attempts, \
             last_attempt_at) \
             VALUES (?1, ?2, ?3, 'PENDING_START', 'xlineage_leaf', '{}', ?4, 1, ?5)",
            rusqlite::params![
                ended.as_str(),
                parent.as_str(),
                away,
                jiff::Timestamp::now().as_millisecond(),
                i64::MAX / 2
            ],
        )
        .expect("hold the relay row");

    let stack = read(&host.client, &format!("/workflows/{parent}/stack")).await;
    assert_eq!(
        stack["pending_child_workflows"],
        json!([]),
        "the ended child is not open: {stack}"
    );
    host.close_all().await;
}
