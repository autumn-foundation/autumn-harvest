//! Child workflows placed on another slot file.
//!
//! A Postgres spawn with `ChildPlacement::Distributed`, `Shard` or
//! `ResidencyKey` can resolve to another shard. The parent transaction then
//! records one `harvest_cross_shard_children` row on its own shard, and the
//! relay creates the child on the target shard. The relay pulls the terminal
//! state of the child back, and moves a cancel and a parent-close cascade
//! over the boundary. Slot mode keeps these rules over its files. Each
//! history replays on the core replayer.

use autumn_harvest::shard::ChildPlacement;
use autumn_harvest::types::ParentClosePolicy;
use autumn_harvest_sqlite::SqliteRuntime;

use super::*;

/// The number of children of a fan-out. Two slots share them.
const FAN_OUT: usize = 16;

/// The slot of each parent.
const HOME: i32 = 0;

/// The other slot of a two-slot deployment.
const AWAY: i32 = 8192;

/// Completes with its input.
#[workflow]
async fn xchild_echo(_ctx: &WorkflowContext, input: Value) -> Result<Value, String> {
    Ok(json!({ "echo": input }))
}

/// Waits for `go`, then completes with its input.
#[workflow]
async fn xchild_waits(ctx: &WorkflowContext, input: Value) -> Result<Value, String> {
    ctx.wait_for_signal("go")
        .await
        .map_err(|error| error.to_string())?;
    Ok(json!({ "waited": input }))
}

/// Waits for a signal that never comes.
#[workflow]
async fn xchild_forever(ctx: &WorkflowContext, _input: Value) -> Result<Value, String> {
    ctx.wait_for_signal("never")
        .await
        .map_err(|error| error.to_string())?;
    Ok(Value::Null)
}

/// Spreads [`FAN_OUT`] children over the slots and awaits them all.
#[workflow]
async fn xdistributed_parent(ctx: &WorkflowContext, _input: Value) -> Result<Value, String> {
    let children: Vec<(String, Value)> = (0..FAN_OUT)
        .map(|n| ("xchild_echo".to_owned(), json!(n)))
        .collect();
    let out = ctx
        .spawn_child_workflow_fan_out_raw_placed(children, &ChildPlacement::Distributed)
        .await
        .map_err(|error| error.to_string())?;
    Ok(json!({ "children": out.len() }))
}

/// The same fan-out with the default placement.
#[workflow]
async fn xdefault_parent(ctx: &WorkflowContext, _input: Value) -> Result<Value, String> {
    let children: Vec<(String, Value)> = (0..FAN_OUT)
        .map(|n| ("xchild_echo".to_owned(), json!(n)))
        .collect();
    let out = ctx
        .spawn_child_workflow_fan_out_raw(children)
        .await
        .map_err(|error| error.to_string())?;
    Ok(json!({ "children": out.len() }))
}

/// Awaits one `xchild_waits` child pinned to the slot `slot`.
#[workflow]
async fn xpinned_parent(ctx: &WorkflowContext, slot: i32) -> Result<Value, String> {
    ctx.spawn_child_workflow_raw_placed(
        "xchild_waits",
        json!(slot),
        &ChildPlacement::Shard(ShardId::new(slot)),
    )
    .await
    .map_err(|error| error.to_string())
}

/// Races an `xchild_forever` child pinned to `slot` against a one-second
/// deadline. The deadline always wins, so the child always loses.
#[workflow]
async fn xracing_parent(ctx: &WorkflowContext, slot: i32) -> Result<Value, String> {
    let out = ctx
        .spawn_child_workflow_timeout_placed(
            "xchild_forever",
            json!(1),
            Duration::from_secs(1),
            &ChildPlacement::Shard(ShardId::new(slot)),
        )
        .await
        .map_err(|error| error.to_string())?;
    Ok(json!({ "timed_out": out.is_none() }))
}

/// Spawns a detached `xchild_forever` child pinned to `slot`, then ends at
/// once. Its close cancels the child.
#[workflow]
async fn xdetached_parent(ctx: &WorkflowContext, slot: i32) -> Result<Value, String> {
    ctx.spawn_child_workflow_detached_raw_placed(
        "xchild_forever",
        json!(1),
        ParentClosePolicy::RequestCancel,
        &ChildPlacement::Shard(ShardId::new(slot)),
    )
    .map_err(|error| error.to_string())?;
    Ok(json!("parent done"))
}

/// Spawns a detached `xchild_forever` grandchild that its close cancels,
/// then completes with its input. Its close cascades, so the cascade event
/// trails its terminal event.
#[workflow]
async fn xchild_detaching(ctx: &WorkflowContext, input: Value) -> Result<Value, String> {
    ctx.spawn_child_workflow_detached_raw(
        "xchild_forever",
        json!(1),
        ParentClosePolicy::RequestCancel,
    )
    .map_err(|error| error.to_string())?;
    Ok(json!({ "done": input }))
}

/// Awaits one `xchild_detaching` child pinned to the slot `slot`.
#[workflow]
async fn xdetaching_parent(ctx: &WorkflowContext, slot: i32) -> Result<Value, String> {
    ctx.spawn_child_workflow_raw_placed(
        "xchild_detaching",
        json!(slot),
        &ChildPlacement::Shard(ShardId::new(slot)),
    )
    .await
    .map_err(|error| error.to_string())
}

/// The input of the grandchild of an erasure lineage. Only its copies
/// hold this text.
const GRANDCHILD_SECRET: &str = "grandchild-relay-secret";

/// Awaits one `xerase_middle` child pinned to `slots[0]`. That child
/// places its own child on `slots[1]`.
#[workflow]
async fn xerase_root(ctx: &WorkflowContext, slots: Vec<i32>) -> Result<Value, String> {
    ctx.spawn_child_workflow_raw_placed(
        "xerase_middle",
        json!(slots[1]),
        &ChildPlacement::Shard(ShardId::new(slots[0])),
    )
    .await
    .map_err(|error| error.to_string())
}

/// Awaits one `xchild_echo` grandchild pinned to the slot `slot`, with the
/// input [`GRANDCHILD_SECRET`].
#[workflow]
async fn xerase_middle(ctx: &WorkflowContext, slot: i32) -> Result<Value, String> {
    ctx.spawn_child_workflow_raw_placed(
        "xchild_echo",
        json!({ "secret": GRANDCHILD_SECRET }),
        &ChildPlacement::Shard(ShardId::new(slot)),
    )
    .await
    .map_err(|error| error.to_string())
}

/// The workflows of this module, for the plugin of the slot tests.
pub fn workflows() -> Vec<WorkflowInfo> {
    vec![
        xerase_root_info(),
        xerase_middle_info(),
        xchild_echo_info(),
        xchild_waits_info(),
        xchild_forever_info(),
        xdistributed_parent_info(),
        xdefault_parent_info(),
        xpinned_parent_info(),
        xracing_parent_info(),
        xdetached_parent_info(),
        xchild_detaching_info(),
        xdetaching_parent_info(),
    ]
}

/// The events of the history of `exec`, read through the API.
async fn events_of(client: &TestClient, exec: &str) -> Vec<Value> {
    let response = client
        .get(&format!("/harvest/workflows/{exec}/history"))
        .send()
        .await;
    response.assert_ok();
    let body: Value = response.json();
    body["events"].as_array().cloned().unwrap_or_default()
}

/// The ids of the children that the history of `exec` records as started.
async fn started_children(client: &TestClient, exec: &str) -> Vec<ExecutionId> {
    events_of(client, exec)
        .await
        .iter()
        .filter(|event| {
            event["type"] == "ChildWorkflowStarted"
                || event["type"] == "ChildWorkflowSpawnedDetached"
        })
        .filter_map(|event| event["data"]["child_id"].as_str()?.parse().ok())
        .collect()
}

/// The number of events of the type `kind` in the history of `exec`.
async fn count_of(client: &TestClient, exec: &str, kind: &str) -> usize {
    events_of(client, exec)
        .await
        .iter()
        .filter(|event| event["type"] == kind)
        .count()
}

/// The output of `exec` once it completes. A run that fails ends the wait.
async fn completed(client: &TestClient, exec: &str) -> Value {
    let body = wait_for(client, &format!("/harvest/workflows/{exec}"), |body| {
        let state = &body["execution"]["state"];
        assert_ne!(state, "FAILED", "the run failed: {body}");
        state == "COMPLETED"
    })
    .await;
    body["execution"]["output"].clone()
}

/// The cross-slot child rows of the file at `path`: each child id and its
/// status. A file with no such table has none.
fn cross_slot_rows(path: &Path) -> Vec<(String, String)> {
    let conn = rusqlite::Connection::open(path).expect("the Harvest file");
    let Ok(mut statement) =
        conn.prepare("SELECT child_exec_id, status FROM harvest_cross_shard_children")
    else {
        return Vec::new();
    };
    statement
        .query_map([], |row| Ok((row.get(0)?, row.get(1)?)))
        .expect("the rows")
        .map(|row| row.expect("a row"))
        .collect()
}

/// Whether the file at `path` holds the run `exec`. A file that its first
/// open still creates holds none.
fn holds(path: &Path, exec: ExecutionId) -> bool {
    path.exists()
        && SqliteReader::open(path)
            .and_then(|reader| reader.describe(exec))
            .is_ok()
}

/// The history of `exec` replays, read through the file of its slot.
async fn replays(host: &Host, exec: &str, workflow: WorkflowInfo) {
    let id: ExecutionId = exec.parse().expect("an execution id");
    let file = slot_harvest(host, id.shard()).await;
    assert_replays(&file, exec, workflow).await;
}

/// A `Distributed` fan-out spreads its children over both slot files. Each
/// child lives only in the file that its id encodes. The parent file never
/// holds a row of an off-slot child, and its cross-slot rows go once each
/// terminal reaches the parent. Twin of the Postgres
/// `the_parents_decision_transaction_never_touches_the_target_shard` and
/// `a_distributed_fan_out_places_children_on_other_shards`.
#[tokio::test(flavor = "multi_thread")]
async fn the_parent_transaction_never_touches_the_target_slot() {
    let dir = tempfile::tempdir().unwrap();
    let host = boot(dir.path(), "a", 2, None);
    let parent_id = id_on(2, "xdistributed_parent", slot(HOME), "spread");
    let parent = start(&host.client, "xdistributed_parent", &parent_id, json!(null)).await;

    let output = completed(&host.client, &parent).await;
    assert_eq!(output, json!({ "children": FAN_OUT }));

    let children = started_children(&host.client, &parent).await;
    assert_eq!(children.len(), FAN_OUT, "one start event for each child");
    let used: std::collections::BTreeSet<i32> = children
        .iter()
        .map(|child| child.shard().as_i32())
        .collect();
    assert_eq!(
        used,
        [HOME, AWAY].into_iter().collect(),
        "the children spread over both slots"
    );
    for owner in [HOME, AWAY] {
        let held = runs_in(&host.slot_file(slot(owner)), "xchild_echo");
        for child in &held {
            let id: ExecutionId = child.parse().unwrap();
            assert_eq!(
                id.shard(),
                slot(owner),
                "{child} lives in its own slot file"
            );
        }
        let expected = children
            .iter()
            .filter(|child| child.shard() == slot(owner))
            .count();
        assert_eq!(held.len(), expected, "slot {owner} holds its children only");
    }
    assert_eq!(
        count_of(&host.client, &parent, "ChildWorkflowCompleted").await,
        FAN_OUT,
        "each terminal reaches the parent once"
    );
    for event in events_of(&host.client, &parent).await {
        if event["type"] == "ChildWorkflowStarted" {
            let mut keys: Vec<&str> = event["data"]
                .as_object()
                .expect("data")
                .keys()
                .map(String::as_str)
                .collect();
            keys.sort_unstable();
            assert_eq!(keys, ["child_id", "input", "workflow_name"]);
        }
    }
    assert!(
        cross_slot_rows(&host.slot_file(slot(HOME))).is_empty(),
        "each cross-slot row goes once its terminal is delivered"
    );

    replays(&host, &parent, xdistributed_parent_info()).await;
    for child in &children {
        replays(&host, &child.to_string(), xchild_echo_info()).await;
    }
    host.close_all().await;
}

/// The child ends while no relay runs. The parent still wakes, because the
/// relay pulls the terminal from the durable row of the parent file. Twin of
/// the Postgres
/// `a_crash_between_the_childs_terminal_and_the_parents_notify_loses_no_wake`.
#[tokio::test(flavor = "multi_thread")]
async fn a_crash_between_child_terminal_and_parent_notify_loses_no_wake() {
    let dir = tempfile::tempdir().unwrap();
    let host = boot(dir.path(), "a", 2, None);
    let parent_id = id_on(2, "xpinned_parent", slot(HOME), "crash");
    let parent = start(&host.client, "xpinned_parent", &parent_id, json!(AWAY)).await;

    let deadline = Instant::now() + Duration::from_secs(15);
    let child = loop {
        if let Some(child) = started_children(&host.client, &parent)
            .await
            .first()
            .copied()
            && holds(&host.slot_file(slot(AWAY)), child)
            && cross_slot_rows(&host.slot_file(slot(HOME)))
                == vec![(child.to_string(), "STARTED".to_owned())]
        {
            break child;
        }
        assert!(Instant::now() < deadline, "the child never started");
        tokio::time::sleep(Duration::from_millis(50)).await;
    };
    assert_eq!(child.shard(), slot(AWAY));
    wait_for(
        &host.client,
        &format!("/harvest/workflows/{child}"),
        |body| body["execution"]["state"] == "RUNNING",
    )
    .await;

    // Stop every driver of the host. Nothing relays from here on.
    host.close_all().await;
    host.control_harvest()
        .shutdown()
        .await
        .expect("the control driver stops");
    let parent_file = host.slot_file(slot(HOME));
    let child_file = host.slot_file(slot(AWAY));
    drop(host);

    // The child ends in its own file, with no relay to notify the parent.
    {
        let mut runtime = SqliteRuntime::open(&child_file).expect("the child file");
        runtime.register_workflow(&xchild_waits_info());
        runtime
            .send_signal(child, "go", json!({}))
            .expect("signal the child");
        runtime.run_until_idle().await.expect("drive the child");
        let history = runtime.load_history(child).unwrap();
        assert!(
            matches!(
                history.last(),
                Some(WorkflowEvent::WorkflowCompleted { output }) if *output == json!({ "waited": AWAY })
            ),
            "{history:?}"
        );
    }
    assert_eq!(
        cross_slot_rows(&parent_file),
        vec![(child.to_string(), "STARTED".to_owned())],
        "the parent file still owes the wake"
    );

    // A new host relays the terminal from the durable row.
    let host = boot(dir.path(), "a", 2, None);
    let output = completed(&host.client, &parent).await;
    assert_eq!(output, json!({ "waited": AWAY }));
    assert_eq!(
        count_of(&host.client, &parent, "ChildWorkflowCompleted").await,
        1
    );
    assert_eq!(cross_slot_rows(&parent_file), Vec::new());
    replays(&host, &parent, xpinned_parent_info()).await;
    replays(&host, &child.to_string(), xchild_waits_info()).await;
    host.close_all().await;
}

/// A race loser in another slot file ends `CANCELLED` there, with the race
/// reason. A detached child in another slot file gets the parent-close
/// cascade, and the parent records `ChildWorkflowCascadeApplied`. Twins of
/// the Postgres `a_cross_shard_race_loser_is_cancelled_on_its_own_shard` and
/// `the_parent_close_cascade_reaches_a_cross_shard_detached_child`.
#[tokio::test(flavor = "multi_thread")]
async fn cancel_and_parent_close_cascade_cross_the_boundary() {
    let dir = tempfile::tempdir().unwrap();
    let host = boot(dir.path(), "a", 2, None);

    let racer_id = id_on(2, "xracing_parent", slot(HOME), "race");
    let racer = start(&host.client, "xracing_parent", &racer_id, json!(AWAY)).await;
    assert_eq!(
        completed(&host.client, &racer).await,
        json!({ "timed_out": true })
    );
    let loser = started_children(&host.client, &racer).await[0];
    assert_eq!(loser.shard(), slot(AWAY));
    wait_for(
        &host.client,
        &format!("/harvest/workflows/{loser}"),
        |body| body["execution"]["state"] == "CANCELLED",
    )
    .await;
    let reason = events_of(&host.client, &loser.to_string())
        .await
        .iter()
        .find(|event| event["type"] == "WorkflowCancelled")
        .map(|event| event["data"]["reason"].clone());
    assert_eq!(reason, Some(json!("lost race to a sibling branch")));
    replays(&host, &racer, xracing_parent_info()).await;
    replays(&host, &loser.to_string(), xchild_forever_info()).await;

    let cascade_id = id_on(2, "xdetached_parent", slot(HOME), "cascade");
    let closer = start(&host.client, "xdetached_parent", &cascade_id, json!(AWAY)).await;
    assert_eq!(completed(&host.client, &closer).await, json!("parent done"));
    let orphan = started_children(&host.client, &closer).await[0];
    assert_eq!(orphan.shard(), slot(AWAY));
    // The child cancel and the parent record are two writes in two files.
    // So the test waits for both together.
    let deadline = Instant::now() + Duration::from_secs(15);
    loop {
        let child_state = state_of(&host.client, &orphan.to_string()).await;
        let cascades = count_of(&host.client, &closer, "ChildWorkflowCascadeApplied").await;
        if child_state == "CANCELLED" && cascades == 1 {
            break;
        }
        assert!(
            Instant::now() < deadline,
            "the cascade never crossed (child {child_state}, cascades {cascades})"
        );
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    let cascade = events_of(&host.client, &closer)
        .await
        .into_iter()
        .find(|event| event["type"] == "ChildWorkflowCascadeApplied")
        .expect("the cascade event");
    assert_eq!(cascade["data"]["action"], "request_cancel");
    assert_eq!(cascade["data"]["child_id"], orphan.to_string());
    assert_eq!(cross_slot_rows(&host.slot_file(slot(HOME))), Vec::new());
    replays(&host, &closer, xdetached_parent_info()).await;
    replays(&host, &orphan.to_string(), xchild_forever_info()).await;
    host.close_all().await;
}

/// A child in another slot file whose close cascades to a live detached
/// grandchild still gives its parent its output. Twin of the Postgres
/// `an_awaited_cross_shard_child_with_a_live_detached_grandchild_delivers_its_output`.
#[tokio::test(flavor = "multi_thread")]
async fn an_awaited_cross_slot_child_with_a_live_detached_grandchild_delivers_its_output() {
    let dir = tempfile::tempdir().unwrap();
    let host = boot(dir.path(), "a", 2, None);
    let parent_id = id_on(2, "xdetaching_parent", slot(HOME), "grandchild");
    let parent = start(&host.client, "xdetaching_parent", &parent_id, json!(AWAY)).await;

    assert_eq!(
        completed(&host.client, &parent).await,
        json!({ "done": AWAY })
    );
    let child = started_children(&host.client, &parent).await[0];
    assert_eq!(child.shard(), slot(AWAY));
    let child_events = events_of(&host.client, &child.to_string()).await;
    assert_eq!(
        child_events.last().map(|event| event["type"].clone()),
        Some(json!("ChildWorkflowCascadeApplied")),
        "the cascade event trails the terminal of the child"
    );
    assert_eq!(
        count_of(&host.client, &parent, "ChildWorkflowCompleted").await,
        1
    );
    assert_eq!(cross_slot_rows(&host.slot_file(slot(HOME))), Vec::new());
    replays(&host, &parent, xdetaching_parent_info()).await;
    replays(&host, &child.to_string(), xchild_detaching_info()).await;
    host.close_all().await;
}

/// A child pinned to a slot that no host serves never starts in the parent
/// file. The parent waits. Once the owner of the slot boots, the child
/// starts there through the inbox, and its terminal reaches the parent.
/// Twin of the Postgres
/// `an_unreachable_target_shard_never_falls_back_to_the_parents_shard`.
#[tokio::test(flavor = "multi_thread")]
async fn an_unreachable_slot_never_falls_back_to_the_parent_slot() {
    let dir = tempfile::tempdir().unwrap();
    let a = boot(dir.path(), "a", 2, Some(("host-a", "0-8191")));
    let parent_id = id_on(2, "xpinned_parent", slot(HOME), "unreachable");
    let parent = start(&a.client, "xpinned_parent", &parent_id, json!(AWAY)).await;

    let deadline = Instant::now() + Duration::from_secs(15);
    let child = loop {
        if let Some(child) = started_children(&a.client, &parent).await.first().copied() {
            break child;
        }
        assert!(
            Instant::now() < deadline,
            "the parent never recorded its child"
        );
        tokio::time::sleep(Duration::from_millis(50)).await;
    };
    assert_eq!(child.shard(), slot(AWAY), "the id keeps the pinned slot");
    tokio::time::sleep(Duration::from_secs(3)).await;
    assert_eq!(state_of(&a.client, &parent).await, "RUNNING");
    assert!(
        runs_in(&a.slot_file(slot(HOME)), "xchild_waits").is_empty(),
        "the child never lands in the parent file"
    );
    assert_eq!(
        cross_slot_rows(&a.slot_file(slot(HOME))),
        vec![(child.to_string(), "PENDING_START".to_owned())]
    );

    // The owner of the slot boots. The child starts in its file.
    let b = boot(dir.path(), "b", 2, Some(("host-b", "8192-16383")));
    let deadline = Instant::now() + Duration::from_secs(20);
    loop {
        let response = b
            .client
            .get(&format!("/harvest/workflows/{child}"))
            .send()
            .await;
        if response.status.is_success() {
            break;
        }
        assert!(
            Instant::now() < deadline,
            "the child never started on its slot"
        );
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    let signal = b
        .client
        .post(&format!("/harvest/workflows/{child}/signal/go"))
        .json(&json!({}))
        .send()
        .await;
    assert!(signal.status.is_success(), "{}", signal.status);
    assert_eq!(
        completed(&a.client, &parent).await,
        json!({ "waited": AWAY })
    );
    assert_eq!(
        runs_in(&a.slot_file(slot(HOME)), "xchild_waits"),
        Vec::<String>::new()
    );
    replays(&a, &parent, xpinned_parent_info()).await;
    replays(&b, &child.to_string(), xchild_waits_info()).await;
    a.close_all().await;
    b.close_all().await;
}

/// The default placement keeps each child in the parent file and writes no
/// cross-slot row. Twin of the Postgres
/// `the_default_placement_writes_no_cross_shard_rows`.
#[tokio::test(flavor = "multi_thread")]
async fn the_default_placement_writes_no_cross_slot_rows() {
    let dir = tempfile::tempdir().unwrap();
    let host = boot(dir.path(), "a", 2, None);
    let parent_id = id_on(2, "xdefault_parent", slot(AWAY), "default");
    let parent = start(&host.client, "xdefault_parent", &parent_id, json!(null)).await;
    assert_eq!(
        completed(&host.client, &parent).await,
        json!({ "children": FAN_OUT })
    );
    let children = started_children(&host.client, &parent).await;
    assert_eq!(children.len(), FAN_OUT);
    for child in &children {
        assert_eq!(
            child.shard(),
            slot(AWAY),
            "each child stays in the parent slot"
        );
    }
    for owner in [HOME, AWAY] {
        let file = host.slot_file(slot(owner));
        if file.exists() {
            assert!(cross_slot_rows(&file).is_empty(), "slot {owner}");
        }
    }
    replays(&host, &parent, xdefault_parent_info()).await;
    replays(&host, &children[0].to_string(), xchild_echo_info()).await;
    host.close_all().await;
}

/// Start an `xpinned_parent` on the home slot of `host` with its child in
/// the away slot. Send `go` to the child through `child_host`, and wait
/// until the result of the child reaches the parent. Returns the parent
/// and the child.
async fn delivered_pinned_child(
    host: &Host,
    child_host: &Host,
    prefix: &str,
) -> (String, ExecutionId) {
    let parent_id = id_on(2, "xpinned_parent", slot(HOME), prefix);
    let parent = start(&host.client, "xpinned_parent", &parent_id, json!(AWAY)).await;
    let deadline = Instant::now() + Duration::from_secs(20);
    let child = loop {
        if let Some(child) = started_children(&host.client, &parent)
            .await
            .first()
            .copied()
            && child_host
                .client
                .get(&format!("/harvest/workflows/{child}"))
                .send()
                .await
                .status
                .is_success()
        {
            break child;
        }
        assert!(Instant::now() < deadline, "the child never started");
        tokio::time::sleep(Duration::from_millis(100)).await;
    };
    let signal = child_host
        .client
        .post(&format!("/harvest/workflows/{child}/signal/go"))
        .json(&json!({}))
        .send()
        .await;
    assert!(signal.status.is_success(), "{}", signal.status);
    assert_eq!(
        completed(&host.client, &parent).await,
        json!({ "waited": AWAY })
    );
    assert_eq!(
        cross_slot_rows(&host.slot_file(slot(HOME))),
        Vec::new(),
        "the delivery deletes the relay row"
    );
    (parent, child)
}

/// Erase `exec` through the API of `client`. Returns the outcome.
async fn erase(client: &TestClient, exec: &str) -> Value {
    let response = client
        .post(&format!("/harvest/workflows/{exec}/erase-payloads"))
        .json(&json!({ "reason": "gdpr" }))
        .send()
        .await;
    response.assert_ok();
    response.json()
}

/// The stored input of `exec` in the file at `path`.
fn input_in(path: &Path, exec: ExecutionId) -> Value {
    let conn = rusqlite::Connection::open(path).expect("the Harvest file");
    conn.busy_timeout(Duration::from_secs(5)).unwrap();
    let input: String = conn
        .query_row(
            "SELECT input_json FROM harvest_executions WHERE exec_id = ?1",
            [exec.to_string()],
            |row| row.get(0),
        )
        .expect("the child row");
    serde_json::from_str(&input).expect("JSON")
}

/// The failures of an erasure outcome. The answer leaves out an empty list.
fn failures_of(body: &Value) -> Vec<Value> {
    body["failures"].as_array().cloned().unwrap_or_default()
}

/// The ids of the children that an erasure outcome erased under its root.
fn erased_children(body: &Value) -> Vec<String> {
    body["children"]
        .as_array()
        .into_iter()
        .flatten()
        .filter_map(|child| child["execution_id"].as_str().map(str::to_owned))
        .collect()
}

/// An erasure of a parent reaches its child in another slot file after the
/// relay delivered the result of the child and deleted its row. The history
/// of the parent still names the child. Twin of the Postgres
/// `erasing_a_parent_reaches_a_delivered_cross_shard_child`.
#[tokio::test(flavor = "multi_thread")]
async fn an_erasure_reaches_a_delivered_child_in_another_slot_file() {
    let dir = tempfile::tempdir().unwrap();
    let host = boot(dir.path(), "a", 2, None);
    let (parent, child) = delivered_pinned_child(&host, &host, "erase-delivered").await;

    let body = erase(&host.client, &parent).await;

    assert_eq!(failures_of(&body), Vec::<Value>::new(), "{body}");
    assert_eq!(erased_children(&body), vec![child.to_string()], "{body}");
    assert_eq!(
        input_in(&host.slot_file(slot(AWAY)), child),
        json!({ "_harvest_erased": true }),
        "the child in the away slot file is a tombstone"
    );
    host.close_all().await;
}

/// A child in a slot file that another host drives is erased there, through
/// the front of that host.
#[tokio::test(flavor = "multi_thread")]
async fn an_erasure_reaches_a_delivered_child_on_another_host() {
    let dir = tempfile::tempdir().unwrap();
    let a = boot(dir.path(), "a", 2, Some(("host-a", "0-8191")));
    let b = boot(dir.path(), "b", 2, Some(("host-b", "8192-16383")));
    let (parent, child) = delivered_pinned_child(&a, &b, "erase-remote").await;

    let body = erase(&a.client, &parent).await;

    assert_eq!(failures_of(&body), Vec::<Value>::new(), "{body}");
    assert_eq!(erased_children(&body), vec![child.to_string()], "{body}");
    assert_eq!(
        input_in(&b.slot_file(slot(AWAY)), child),
        json!({ "_harvest_erased": true }),
        "the host of the away slot erased the child"
    );
    a.close_all().await;
    b.close_all().await;
}

/// A child in a slot file that the erasure cannot open is a failure that
/// names the child. The erasure never omits it, so the caller knows that
/// its payloads stay.
#[tokio::test(flavor = "multi_thread")]
async fn an_erasure_reports_a_child_in_a_slot_file_that_it_cannot_open() {
    let dir = tempfile::tempdir().unwrap();
    let host = boot(dir.path(), "a", 2, None);
    let (parent, child) = delivered_pinned_child(&host, &host, "erase-blocked").await;
    host.close_open().await;
    let file = host.slot_file(slot(AWAY));
    let moved = file.with_extension("moved");
    std::fs::rename(&file, &moved).unwrap();
    std::fs::create_dir_all(&file).unwrap();

    let body = erase(&host.client, &parent).await;

    std::fs::remove_dir(&file).unwrap();
    std::fs::rename(&moved, &file).unwrap();
    assert!(erased_children(&body).is_empty(), "{body}");
    let failure = failures_of(&body)
        .into_iter()
        .find(|failure| failure["execution_id"] == json!(child.to_string()))
        .unwrap_or_else(|| panic!("the child is a failure: {body}"));
    assert!(
        failure["reason"]
            .as_str()
            .is_some_and(|reason| reason.contains(&format!("child is on shard {AWAY}"))),
        "{failure}"
    );
    assert_eq!(
        input_in(&file, child),
        json!(AWAY),
        "the child keeps its input"
    );
    host.close_all().await;
}

/// The slots of the erasure lineage of a four-slot deployment: the root,
/// the child and the grandchild.
const LINEAGE: [i32; 3] = [0, 4096, 8192];

/// Start an `xerase_root` on `slots[0]`, with its child on `slots[1]` and
/// its grandchild on `slots[2]`. `hosts[n]` serves `slots[n]`. Wait until
/// the root completes and each relay row is gone. Returns the root, the
/// child and the grandchild.
async fn erase_lineage(
    hosts: [&Host; 3],
    slots: [i32; 3],
    prefix: &str,
) -> (String, ExecutionId, ExecutionId) {
    let id = id_on(4, "xerase_root", slot(slots[0]), prefix);
    let root = start(
        &hosts[0].client,
        "xerase_root",
        &id,
        json!([slots[1], slots[2]]),
    )
    .await;
    completed(&hosts[0].client, &root).await;
    let child = started_children(&hosts[0].client, &root).await[0];
    let grandchild = started_children(&hosts[1].client, &child.to_string()).await[0];
    assert_eq!(child.shard(), slot(slots[1]));
    assert_eq!(grandchild.shard(), slot(slots[2]));
    for (host, owner) in hosts.into_iter().zip(slots) {
        let file = host.slot_file(slot(owner));
        assert_eq!(cross_slot_rows(&file), Vec::new(), "slot {owner}");
    }
    (root, child, grandchild)
}

/// Put back the relay row of `grandchild` in the file of its parent
/// `child`, as a row that the relay has not retired yet. Its spec holds
/// the input of the grandchild.
///
/// The row failed its last steps just now, so its backoff keeps the relay
/// off it while the test runs.
fn keep_relay_row(path: &Path, child: ExecutionId, grandchild: ExecutionId) {
    let conn = rusqlite::Connection::open(path).expect("the Harvest file");
    conn.busy_timeout(Duration::from_secs(5)).unwrap();
    let spec = json!({
        "input": { "secret": GRANDCHILD_SECRET },
        "context_headers": { "trace": GRANDCHILD_SECRET },
        "attempt": 1,
    });
    let now = i64::try_from(
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_millis(),
    )
    .unwrap();
    conn.execute(
        "INSERT INTO harvest_cross_shard_children \
         (child_exec_id, parent_exec_id, target_shard, status, workflow_name, child_spec, \
          created_at, attempts, last_error, last_attempt_at) \
         VALUES (?1, ?2, ?3, 'STARTED', 'xchild_echo', ?4, ?5, 6, 'the slot file is busy', ?5)",
        rusqlite::params![
            grandchild.to_string(),
            child.to_string(),
            grandchild.shard().as_i32(),
            spec.to_string(),
            now,
        ],
    )
    .expect("the relay row");
}

/// Whether a compact copy of the file at `path` holds `needle`.
///
/// A row that a write changed can leave its old bytes in the free space
/// of a page. `VACUUM INTO` writes the live rows only, so the search reads
/// what the file still serves.
fn file_holds(path: &Path, needle: &str) -> bool {
    let copy = path.with_extension("vacuumed");
    let _ = std::fs::remove_file(&copy);
    let conn = rusqlite::Connection::open(path).expect("the Harvest file");
    conn.busy_timeout(Duration::from_secs(5)).unwrap();
    conn.execute("VACUUM INTO ?1", [copy.display().to_string()])
        .expect("a compact copy");
    let bytes = std::fs::read(&copy).expect("the copy");
    std::fs::remove_file(&copy).unwrap();
    bytes
        .windows(needle.len())
        .any(|window| window == needle.as_bytes())
}

/// The ids of the children that the node of `child` erased, in an erasure
/// outcome of its parent.
fn erased_under(body: &Value, child: ExecutionId) -> Vec<String> {
    body["children"]
        .as_array()
        .into_iter()
        .flatten()
        .find(|node| node["execution_id"] == json!(child.to_string()))
        .map(erased_children)
        .unwrap_or_default()
}

/// A grandchild in a third slot file can still have its relay row in the
/// file of its parent. That file is not the file of the erased root. The
/// erasure tombstones that relay copy in the file of the parent. Twin of
/// the Postgres `erasing_a_parent_scrubs_a_grandchild_spec_on_the_shard_of_its_parent`.
#[tokio::test(flavor = "multi_thread")]
async fn an_erasure_scrubs_a_grandchild_relay_row_in_the_file_of_its_parent() {
    let dir = tempfile::tempdir().unwrap();
    let host = boot(dir.path(), "a", 4, None);
    let (root, child, grandchild) = erase_lineage([&host; 3], LINEAGE, "erase-relay-kept").await;
    let child_file = host.slot_file(slot(LINEAGE[1]));
    keep_relay_row(&child_file, child, grandchild);

    let body = erase(&host.client, &root).await;

    assert_eq!(failures_of(&body), Vec::<Value>::new(), "{body}");
    assert_eq!(erased_children(&body), vec![child.to_string()], "{body}");
    assert_eq!(
        erased_under(&body, child),
        vec![grandchild.to_string()],
        "{body}"
    );
    assert_eq!(
        input_in(&host.slot_file(slot(LINEAGE[2])), grandchild),
        json!({ "_harvest_erased": true }),
        "the grandchild in the third slot file is a tombstone"
    );
    assert_eq!(
        cross_slot_rows(&child_file),
        vec![(grandchild.to_string(), "STARTED".to_owned())],
        "the relay row stays, so the relay still retires it"
    );
    assert!(
        !file_holds(&child_file, GRANDCHILD_SECRET),
        "the file of the child keeps a copy of the grandchild input"
    );
    host.close_all().await;
}

/// The relay delivered the grandchild, so no relay row is left. The
/// erasure still reaches the grandchild through the history of its parent,
/// and the missing row is no failure.
#[tokio::test(flavor = "multi_thread")]
async fn an_erasure_reaches_a_delivered_grandchild_in_a_third_slot_file() {
    let dir = tempfile::tempdir().unwrap();
    let host = boot(dir.path(), "a", 4, None);
    let (root, child, grandchild) = erase_lineage([&host; 3], LINEAGE, "erase-relay-gone").await;

    let body = erase(&host.client, &root).await;

    assert_eq!(failures_of(&body), Vec::<Value>::new(), "{body}");
    assert_eq!(
        erased_under(&body, child),
        vec![grandchild.to_string()],
        "{body}"
    );
    assert_eq!(
        input_in(&host.slot_file(slot(LINEAGE[2])), grandchild),
        json!({ "_harvest_erased": true }),
        "the grandchild in the third slot file is a tombstone"
    );
    for owner in [LINEAGE[0], LINEAGE[1]] {
        assert!(
            !file_holds(&host.slot_file(slot(owner)), GRANDCHILD_SECRET),
            "the file of slot {owner} keeps a copy of the grandchild input"
        );
    }
    host.close_all().await;
}

/// The parent of the grandchild lives in a slot file that another host
/// owns. The erasure reaches that file through the front of its owner, and
/// tombstones the relay copy there.
#[tokio::test(flavor = "multi_thread")]
async fn an_erasure_scrubs_a_grandchild_relay_row_on_the_host_of_its_parent() {
    let dir = tempfile::tempdir().unwrap();
    let a = boot(dir.path(), "a", 4, Some(("host-a", "0-8191")));
    let b = boot(dir.path(), "b", 4, Some(("host-b", "8192-16383")));
    let slots = [0, 8192, 4096];
    let (root, child, grandchild) = erase_lineage([&a, &b, &a], slots, "erase-relay-host").await;
    let child_file = b.slot_file(slot(slots[1]));
    keep_relay_row(&child_file, child, grandchild);

    let body = erase(&a.client, &root).await;

    assert_eq!(failures_of(&body), Vec::<Value>::new(), "{body}");
    assert_eq!(
        erased_under(&body, child),
        vec![grandchild.to_string()],
        "{body}"
    );
    assert_eq!(
        input_in(&a.slot_file(slot(slots[2])), grandchild),
        json!({ "_harvest_erased": true }),
        "the grandchild is a tombstone"
    );
    assert!(
        !file_holds(&child_file, GRANDCHILD_SECRET),
        "the file of the child keeps a copy of the grandchild input"
    );
    a.close_all().await;
    b.close_all().await;
}

/// A trigger target in another slot file places its own child in a third
/// file. The relay row of that child lives in the file of the target, not
/// in the file of the source. The erasure of the source tombstones that
/// relay copy in the file of the target. Twin of the Postgres
/// `erasing_a_source_scrubs_a_relay_spec_of_a_child_of_its_trigger_target`.
#[tokio::test(flavor = "multi_thread")]
async fn an_erasure_scrubs_a_relay_row_of_a_child_of_a_trigger_target() {
    let dir = tempfile::tempdir().unwrap();
    let host = boot(dir.path(), "a", 4, None);
    let [home, away, third] = LINEAGE;
    let id = id_on(4, "xchild_echo", slot(home), "erase-target-source");
    let source = start(&host.client, "xchild_echo", &id, json!(1)).await;
    completed(&host.client, &source).await;
    let router = router(4);
    let (trigger, key) = (0..10_000)
        .map(|_| {
            let trigger = uuid::Uuid::new_v4();
            (trigger, format!("completion-trigger-{trigger}-{source}"))
        })
        .find(|(_, key)| router.pick_for_new_workflow("xerase_middle", key) == slot(away))
        .expect("a trigger whose target key routes to the away slot");
    let target = start(&host.client, "xerase_middle", &key, json!(third)).await;
    completed(&host.client, &target).await;
    let target_exec: ExecutionId = target.parse().expect("the id of the target");
    let grandchild = started_children(&host.client, &target).await[0];
    assert_eq!(grandchild.shard(), slot(third));
    let target_file = host.slot_file(slot(away));
    assert_eq!(cross_slot_rows(&target_file), Vec::new());
    keep_relay_row(&target_file, target_exec, grandchild);
    let fires = rusqlite::Connection::open(host.slot_file(slot(home))).unwrap();
    fires.busy_timeout(Duration::from_secs(5)).unwrap();
    fires
        .execute(
            "INSERT INTO harvest_completion_trigger_fires (source_exec_id, trigger_id, \
               fired_at_us, target_shard, target_workflow_name) \
             VALUES (?1, ?2, 0, ?3, 'xerase_middle')",
            rusqlite::params![source, trigger.to_string(), away],
        )
        .unwrap();
    drop(fires);

    let body = erase(&host.client, &source).await;

    assert_eq!(failures_of(&body), Vec::<Value>::new(), "{body}");
    let outcome = &body["trigger_targets"][0]["outcome"];
    assert_eq!(outcome["execution_id"], json!(target), "{body}");
    assert_eq!(failures_of(outcome), Vec::<Value>::new(), "{body}");
    assert_eq!(
        erased_children(outcome),
        vec![grandchild.to_string()],
        "{body}"
    );
    assert_eq!(
        input_in(&host.slot_file(slot(third)), grandchild),
        json!({ "_harvest_erased": true }),
        "the grandchild in the third slot file is a tombstone"
    );
    assert_eq!(
        cross_slot_rows(&target_file),
        vec![(grandchild.to_string(), "STARTED".to_owned())],
        "the relay row stays, so the relay still retires it"
    );
    assert!(
        !file_holds(&target_file, GRANDCHILD_SECRET),
        "the file of the target keeps a copy of the grandchild input"
    );
    host.close_all().await;
}

/// A child with an `UNENCODED` id lives in the control file. The relay
/// row of its own child in a slot file lives in the control file too. The
/// erasure tombstones that relay copy in the control file. Postgres has no
/// control file. Its closest twin is
/// `erasing_a_parent_scrubs_a_grandchild_spec_on_the_shard_of_its_parent`.
#[tokio::test(flavor = "multi_thread")]
async fn an_erasure_scrubs_a_grandchild_relay_row_in_the_control_file() {
    let dir = tempfile::tempdir().unwrap();
    let host = boot(dir.path(), "a", 4, None);
    let [home, _, third] = LINEAGE;
    let id = id_on(4, "xchild_echo", slot(home), "erase-control-root");
    let root = start(&host.client, "xchild_echo", &id, json!(1)).await;
    completed(&host.client, &root).await;
    let root_exec: ExecutionId = root.parse().expect("the id of the root");
    let middle = host
        .control_harvest()
        .start(
            "xchild_echo",
            json!(2),
            StartOptions::new().workflow_id("erase-control-middle"),
        )
        .await
        .expect("a control start")
        .exec_id;
    assert_eq!(middle.shard(), ShardId::UNENCODED);
    completed(&host.client, &middle.to_string()).await;
    assert_eq!(cross_slot_rows(&host.control), Vec::new());

    // No placement puts a child in the control file. So the test links the
    // runs by hand. The grandchild is a relay row whose run the retention
    // of its file purged.
    let control = rusqlite::Connection::open(&host.control).unwrap();
    control.busy_timeout(Duration::from_secs(5)).unwrap();
    control
        .execute(
            "UPDATE harvest_executions SET parent_exec_id = ?1 WHERE exec_id = ?2",
            [root.clone(), middle.to_string()],
        )
        .expect("link the control run to the root");
    drop(control);
    let grandchild = ExecutionId::new_for_shard(slot(third));
    let root_file = host.slot_file(slot(home));
    keep_relay_row(&root_file, root_exec, middle);
    keep_relay_row(&host.control, middle, grandchild);

    let body = erase(&host.client, &root).await;

    assert_eq!(failures_of(&body), Vec::<Value>::new(), "{body}");
    assert_eq!(erased_children(&body), vec![middle.to_string()], "{body}");
    assert_eq!(
        input_in(&host.control, middle),
        json!({ "_harvest_erased": true }),
        "the child in the control file is a tombstone"
    );
    assert_eq!(
        cross_slot_rows(&host.control),
        vec![(grandchild.to_string(), "STARTED".to_owned())],
        "the relay row stays, so the relay still retires it"
    );
    for file in [&host.control, &root_file] {
        assert!(
            !file_holds(file, GRANDCHILD_SECRET),
            "{} keeps a copy of the grandchild input",
            file.display()
        );
    }
    host.close_all().await;
}

/// A run in the control file places its children on the slot files, as a
/// slot run does. The control file has no slot, so the router picks the
/// slot of each child, and the relay starts each child there. Without a
/// router in the control runtime, the spawn fails because the runtime
/// has no `ShardRouter`. Twin of the Postgres
/// `a_distributed_fan_out_places_children_on_other_shards`.
#[tokio::test(flavor = "multi_thread")]
async fn a_control_run_places_its_children_on_the_slot_files() {
    let dir = tempfile::tempdir().unwrap();
    let host = boot(dir.path(), "a", 2, None);
    let parent = host
        .control_harvest()
        .start(
            "xdistributed_parent",
            json!(null),
            StartOptions::new().workflow_id("control-spread"),
        )
        .await
        .expect("a control start")
        .exec_id;
    assert_eq!(parent.shard(), ShardId::UNENCODED);
    let parent = parent.to_string();

    let output = completed(&host.client, &parent).await;
    assert_eq!(output, json!({ "children": FAN_OUT }), "the spawn succeeds");
    let children = started_children(&host.client, &parent).await;
    assert_eq!(children.len(), FAN_OUT, "one start event for each child");
    for child in &children {
        assert_ne!(
            child.shard(),
            ShardId::UNENCODED,
            "{child} lives on a slot file"
        );
    }
    assert!(
        runs_in(&host.control, "xchild_echo").is_empty(),
        "the control file holds no child"
    );
    for owner in [HOME, AWAY] {
        let held = runs_in(&host.slot_file(slot(owner)), "xchild_echo");
        let expected = children
            .iter()
            .filter(|child| child.shard() == slot(owner))
            .count();
        assert_eq!(held.len(), expected, "slot {owner} holds its children");
    }
    assert!(
        cross_slot_rows(&host.control).is_empty(),
        "each relay row goes once its terminal is delivered"
    );
    assert_replays(&host.control_harvest(), &parent, xdistributed_parent_info()).await;
    host.close_all().await;
}
