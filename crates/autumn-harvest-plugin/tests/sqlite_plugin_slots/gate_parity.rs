//! The admission gates over the slot files.
//!
//! Postgres keeps its gates in one store on the default shard, and each
//! start producer of every shard reads that store. Slot mode keeps them in
//! the control file, and each producer of a slot file reads the control
//! file. So a gate that the admin route sets blocks a run that lands in any
//! slot file, and a lift frees each slot file. The tests mirror
//! `admission_gate_authoritative_localpg.rs`.

use super::*;

/// Runs once a second from its code schedule. The schedule lives in the
/// default slot file.
#[workflow]
async fn gate_tick(_ctx: &WorkflowContext, _input: Value) -> Result<(), String> {
    Ok(())
}

/// Create a gate with `body` through the admin route, and return its id.
async fn create_gate(client: &TestClient, body: &Value) -> String {
    let (status, created) = post(client, "/harvest/admin/gates", body).await;
    assert_eq!(status, 201, "{created}");
    created["id"].as_str().expect("a gate id").to_owned()
}

/// Lift the gate `id` through the admin route.
async fn lift_gate(client: &TestClient, id: &str) {
    let response = client
        .delete(&format!("/harvest/admin/gates/{id}"))
        .send()
        .await;
    response.assert_ok();
    let body: Value = response.json();
    assert_eq!(body, json!({ "lifted": true }));
}

/// The gates that `GET /admin/gates` lists.
async fn listed_gates(client: &TestClient) -> Vec<Value> {
    let response = client.get("/harvest/admin/gates").send().await;
    response.assert_ok();
    let body: Value = response.json();
    body["gates"].as_array().cloned().expect("a gate list")
}

/// Check that `answer` is the Postgres `503` body of the gate `gate`.
fn assert_blocked(surface: &str, answer: &(u16, Value), gate: &str) {
    assert_eq!(answer.0, 503, "{surface}: {}", answer.1);
    let text = answer.1.to_string();
    assert!(text.contains(gate), "{surface} names the gate: {text}");
}

/// A fleet gate that the admin route sets in slot mode blocks each start
/// producer whose run lands in a slot file. A lift frees them again. The
/// list shows the one gate. Twin of the per-producer tests of
/// `admission_gate_authoritative_localpg.rs`.
#[tokio::test(flavor = "multi_thread")]
#[allow(clippy::too_many_lines)]
async fn a_control_gate_blocks_each_producer_of_a_slot_file() {
    const N: u32 = 4;
    let dir = tempfile::tempdir().unwrap();
    let host = boot(dir.path(), "a", N, None);
    let client = &host.client;
    let source_id = id_on(N, "slot_flow", slot(8192), "gate-source");
    let source = start(client, "slot_flow", &source_id, json!(false)).await;
    wait_for(client, &format!("/harvest/workflows/{source}"), |body| {
        body["execution"]["state"] == "COMPLETED"
    })
    .await;

    let gate = create_gate(
        client,
        &json!({ "scope_kind": "fleet", "reason": "freeze" }),
    )
    .await;
    let listed = listed_gates(client).await;
    assert_eq!(listed.len(), 1, "one gate store: {listed:?}");
    assert_eq!(listed[0]["id"], gate.as_str());

    let api = id_on(N, "slot_flow", slot(4096), "gate-api");
    let answer = post(
        client,
        "/harvest/workflows/slot_flow/start",
        &json!({ "workflow_id": api, "input": false }),
    )
    .await;
    assert_blocked("start", &answer, &gate);
    assert_eq!(
        answer.1,
        json!({ "error": "admission blocked", "gate_id": gate, "reason": "freeze" }),
        "the Postgres body"
    );

    let sws = id_on(N, "slot_flow", slot(12288), "gate-sws");
    let answer = post(
        client,
        "/harvest/workflows/slot_flow/signal-with-start",
        &json!({ "workflow_id": sws, "start_input": true, "signal_name": "go" }),
    )
    .await;
    assert_blocked("signal-with-start", &answer, &gate);

    let uws = id_on(N, "slot_flow", slot(4096), "gate-uws");
    let answer = post(
        client,
        "/harvest/workflows/slot_flow/update-with-start",
        &json!({
            "workflow_id": uws,
            "start_input": true,
            "update_name": "poke",
            "update_args": 1,
        }),
    )
    .await;
    assert_blocked("update-with-start", &answer, &gate);

    for atomic in [false, true] {
        let tag = if atomic { "atomic" } else { "best-effort" };
        let items: Vec<Value> = [slot(0), slot(12288)]
            .iter()
            .map(|slot| {
                json!({
                    "workflow_name": "slot_flow",
                    "workflow_id": id_on(N, "slot_flow", *slot, &format!("gate-batch-{tag}")),
                    "input": false,
                })
            })
            .collect();
        let (status, body) = post(
            client,
            "/harvest/workflows/batch_start",
            &json!({ "items": items, "atomic": atomic }),
        )
        .await;
        let started = body["results"]
            .as_array()
            .into_iter()
            .flatten()
            .filter(|result| result["status"] == "started")
            .count();
        assert_eq!(started, 0, "{tag} batch start ({status}): {body}");
    }

    let answer = post(client, "/harvest/dags/slot_dag/trigger", &json!({})).await;
    assert_blocked("DAG trigger", &answer, &gate);

    let answer = post(
        client,
        "/harvest/workflows/slot_debounced/start",
        &json!({ "input": { "k": "gate-key" } }),
    )
    .await;
    assert_blocked("debounced start", &answer, &gate);

    for action in ["fork", "rerun"] {
        let answer = post(
            client,
            &format!("/harvest/workflows/{source}/{action}"),
            &json!({}),
        )
        .await;
        assert_blocked(action, &answer, &gate);
    }

    assert_eq!(
        host.every_run(N, "slot_flow"),
        vec![(slot(8192), source.clone())],
        "a blocked producer writes no run"
    );
    assert_eq!(host.every_run(N, "slot_dag"), [] as [(ShardId, String); 0]);
    assert_eq!(
        host.every_run(N, "slot_debounced"),
        [] as [(ShardId, String); 0]
    );

    lift_gate(client, &gate).await;
    assert_eq!(listed_gates(client).await, [] as [Value; 0]);
    let freed = start(client, "slot_flow", &api, json!(false)).await;
    let exec: ExecutionId = freed.parse().unwrap();
    assert_eq!(exec.shard(), slot(4096), "a lift frees the slot file");
    let answer = post(
        client,
        &format!("/harvest/workflows/{source}/fork"),
        &json!({}),
    )
    .await;
    assert_eq!(answer.0, 201, "a lift frees a fork: {}", answer.1);
    host.close_all().await;
}

/// A gate scoped to one type blocks only that type in a slot file, as the
/// Postgres scope match does.
#[tokio::test(flavor = "multi_thread")]
async fn a_scoped_control_gate_blocks_only_its_type_in_a_slot_file() {
    const N: u32 = 4;
    let dir = tempfile::tempdir().unwrap();
    let host = boot(dir.path(), "a", N, None);
    let client = &host.client;
    let gate = create_gate(
        client,
        &json!({ "scope_kind": "workflow_name", "scope_value": "slot_flow", "reason": "scoped" }),
    )
    .await;

    let blocked = id_on(N, "slot_flow", slot(12288), "scoped");
    let answer = post(
        client,
        "/harvest/workflows/slot_flow/start",
        &json!({ "workflow_id": blocked, "input": false }),
    )
    .await;
    assert_blocked("scoped start", &answer, &gate);
    let other = id_on(N, "napper", slot(12288), "scoped");
    let passed = start(client, "napper", &other, json!(0)).await;
    let exec: ExecutionId = passed.parse().unwrap();
    assert_eq!(exec.shard(), slot(12288));
    host.close_all().await;
}

/// A gate blocks the code schedule of a slot file. No fire starts a run
/// while the gate holds. The next fire after the lift starts one. Twin of
/// the Postgres scheduler gate check.
#[tokio::test(flavor = "multi_thread")]
async fn a_control_gate_holds_the_code_schedule_of_a_slot_file() {
    const N: u32 = 4;
    let dir = tempfile::tempdir().unwrap();
    let control = dir.path().join("a.harvest.db");
    let plugin = HarvestPlugin::new()
        .workflows(workflows![gate_tick])
        .workflow_schedule(every_second("gate_tick").with_input(json!(null)))
        .sqlite_slots(N)
        .sqlite_path(&control)
        .api("/harvest");
    let host = boot_plugin(dir.path(), "a", plugin);
    let client = &host.client;
    let gate = create_gate(
        client,
        &json!({ "scope_kind": "workflow_name", "scope_value": "gate_tick", "reason": "hold" }),
    )
    .await;
    let home = host.slot_file(router(N).default_shard());

    // A fire that began before the create may still commit.
    tokio::time::sleep(Duration::from_millis(1500)).await;
    let before = workflow_ids_in(&home, "gate_tick").len();
    tokio::time::sleep(Duration::from_secs(3)).await;
    assert_eq!(
        workflow_ids_in(&home, "gate_tick").len(),
        before,
        "the gate holds each fire of the slot schedule"
    );

    lift_gate(client, &gate).await;
    let deadline = Instant::now() + Duration::from_secs(15);
    while workflow_ids_in(&home, "gate_tick").len() <= before {
        assert!(Instant::now() < deadline, "no fire after the lift");
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    stop(host).await;
}

/// A queue gate of the control file matches the queue of a start that lands
/// in a slot file, as a Postgres shard matches the queue of its start. A
/// gate on `billing` refuses a start on `billing` and admits one on
/// `default`. A gate on `default` admits a start on `billing`.
#[tokio::test(flavor = "multi_thread")]
async fn a_queue_gate_matches_the_queue_of_a_slot_file_start() {
    const N: u32 = 4;
    let dir = tempfile::tempdir().unwrap();
    let host = boot(dir.path(), "a", N, None);
    let client = &host.client;
    let billing = create_gate(
        client,
        &json!({ "scope_kind": "queue", "scope_value": "billing", "reason": "billing down" }),
    )
    .await;
    let path = "/harvest/workflows/slot_flow/start";
    let blocked = id_on(N, "slot_flow", slot(12288), "queue-billing");
    let answer = post(
        client,
        path,
        &json!({ "workflow_id": blocked, "input": false, "queue": "billing" }),
    )
    .await;
    assert_blocked("billing start", &answer, &billing);
    let open = id_on(N, "slot_flow", slot(12288), "queue-default");
    let answer = post(
        client,
        path,
        &json!({ "workflow_id": open, "input": false }),
    )
    .await;
    assert_eq!(answer.0, 201, "a default start passes: {}", answer.1);
    lift_gate(client, &billing).await;

    create_gate(
        client,
        &json!({ "scope_kind": "queue", "scope_value": "default", "reason": "default down" }),
    )
    .await;
    let answer = post(
        client,
        path,
        &json!({ "workflow_id": blocked, "input": false, "queue": "billing" }),
    )
    .await;
    assert_eq!(answer.0, 201, "a billing start passes: {}", answer.1);
    let exec: ExecutionId = answer.1["execution_id"]
        .as_str()
        .expect("an id")
        .parse()
        .unwrap();
    assert_eq!(exec.shard(), slot(12288), "the run lands in the slot file");
    host.close_all().await;
}
