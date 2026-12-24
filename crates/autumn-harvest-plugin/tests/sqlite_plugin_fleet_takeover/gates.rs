//! The admission gates of a fleet of many hosts.
//!
//! Postgres keeps its gates in one store on the default shard. Each start
//! producer of every shard reads that store. So a gate binds every shard,
//! whatever process created it. A slot fleet of many hosts keeps its gates
//! on the control database, which each host shares. So a gate binds the slot
//! files of every host, and each host lists the same gates.

use super::*;

/// The target of the completion trigger of the queue test. Its code
/// schedule lives in the default slot file, on host `a`.
#[workflow]
async fn takeover_target(_ctx: &WorkflowContext, input: Value) -> Result<Value, String> {
    Ok(input)
}

/// The queue of the code schedule of [`takeover_target`].
const SCHEDULE_QUEUE: &str = "q-sched";

/// `body` posted to `path`: the status and the JSON answer.
async fn post(client: &TestClient, path: &str, body: &Value) -> (u16, Value) {
    let response = client.post(path).json(body).send().await;
    let status = response.status.as_u16();
    let answer = serde_json::from_slice(&response.body).unwrap_or(Value::Null);
    (status, answer)
}

/// Create a gate with `body` through the admin route of `client`, and
/// return its id.
async fn create_gate(client: &TestClient, body: &Value) -> String {
    let (status, created) = post(client, "/harvest/admin/gates", body).await;
    assert_eq!(status, 201, "{created}");
    created["id"].as_str().expect("a gate id").to_owned()
}

/// Lift the gate `id` through the admin route of `client`.
async fn lift_gate(client: &TestClient, id: &str) {
    let response = client
        .delete(&format!("/harvest/admin/gates/{id}"))
        .send()
        .await;
    response.assert_ok();
    let body: Value = response.json();
    assert_eq!(body, json!({ "lifted": true }));
}

/// The ids of the gates that `GET /admin/gates` of `client` lists.
async fn listed(client: &TestClient) -> Vec<String> {
    let response = client.get("/harvest/admin/gates").send().await;
    response.assert_ok();
    let body: Value = response.json();
    body["gates"]
        .as_array()
        .expect("a gate list")
        .iter()
        .map(|gate| gate["id"].as_str().expect("a gate id").to_owned())
        .collect()
}

/// A start of `takeover_flow` with the id `workflow_id` through `client`.
/// `queue` sets the task queue of the run.
async fn try_start(client: &TestClient, workflow_id: &str, queue: Option<&str>) -> (u16, Value) {
    let mut body = json!({ "workflow_id": workflow_id, "input": {} });
    if let Some(queue) = queue {
        body["queue"] = json!(queue);
    }
    post(client, "/harvest/workflows/takeover_flow/start", &body).await
}

/// Check that `answer` is the Postgres `503` body of the gate `gate`.
fn assert_blocked(answer: &(u16, Value), gate: &str) {
    assert_eq!(answer.0, 503, "{}", answer.1);
    assert_eq!(answer.1["gate_id"], gate, "{}", answer.1);
}

/// The two hosts of a test. Host `b` owns the slot of [`slot_key`], and
/// host `a` owns the default slot.
fn two_hosts(dir: &Path) -> (Host, Host) {
    let b = boot(dir, &Options::replicated("host-b").owning("8192-16383"));
    let a = boot(dir, &Options::replicated("host-a").owning("0-8191"));
    (a, b)
}

/// A gate that host `a` creates refuses a start whose run lives on host
/// `b`. Both hosts list the one gate with one id. A lift on `b` frees the
/// start again. Twin of the per-shard check of
/// `admission_gate_authoritative_localpg.rs`.
#[tokio::test(flavor = "multi_thread")]
async fn a_workflow_gate_of_one_host_binds_the_slot_files_of_another() {
    let dir = tempfile::tempdir().unwrap();
    let (a, b) = two_hosts(dir.path());
    let (slot, _) = slot_key();
    assert_eq!(slot.as_i32(), 8192, "the slot of host b");

    let gate = create_gate(
        &a.client,
        &json!({
            "scope_kind": "workflow_name",
            "scope_value": "takeover_flow",
            "reason": "freeze",
        }),
    )
    .await;
    assert_eq!(
        listed(&a.client).await,
        std::slice::from_ref(&gate),
        "host a"
    );
    assert_eq!(
        listed(&b.client).await,
        std::slice::from_ref(&gate),
        "host b"
    );
    let answer = try_start(&b.client, &id_on(slot, "gated"), None).await;
    assert_blocked(&answer, &gate);

    lift_gate(&b.client, &gate).await;
    assert_eq!(listed(&a.client).await, [] as [String; 0], "host a");
    assert_eq!(listed(&b.client).await, [] as [String; 0], "host b");
    let answer = try_start(&b.client, &id_on(slot, "freed"), None).await;
    assert_eq!(answer.0, 201, "{}", answer.1);
    a.close_all().await;
    b.close_all().await;
}

/// A queue gate that host `b` creates refuses a start on that queue whose
/// run lives on host `a`. A start on another queue passes, as on Postgres.
#[tokio::test(flavor = "multi_thread")]
async fn a_queue_gate_of_one_host_binds_the_slot_files_of_another() {
    let dir = tempfile::tempdir().unwrap();
    let (a, b) = two_hosts(dir.path());
    let slot = fleet_slot_shards(SHARDS).expect("a slot count")[0];

    let gate = create_gate(
        &b.client,
        &json!({ "scope_kind": "queue", "scope_value": "gated", "reason": "drain" }),
    )
    .await;
    let answer = try_start(&a.client, &id_on(slot, "on-gated"), Some("gated")).await;
    assert_blocked(&answer, &gate);
    let answer = try_start(&a.client, &id_on(slot, "on-default"), None).await;
    assert_eq!(answer.0, 201, "{}", answer.1);
    a.close_all().await;
    b.close_all().await;
}

/// A gate that host `a` creates while host `b` is down binds `b` from its
/// boot. The create needs no answer of `b`, as a Postgres create needs no
/// answer of each shard.
#[tokio::test(flavor = "multi_thread")]
async fn a_gate_created_while_a_host_is_down_binds_it_at_its_boot() {
    let dir = tempfile::tempdir().unwrap();
    let a = boot(dir.path(), &Options::replicated("host-a").owning("0-8191"));
    let gate = create_gate(
        &a.client,
        &json!({ "scope_kind": "fleet", "reason": "freeze" }),
    )
    .await;

    let b = boot(
        dir.path(),
        &Options::replicated("host-b").owning("8192-16383"),
    );
    let (slot, _) = slot_key();
    assert_eq!(
        listed(&b.client).await,
        std::slice::from_ref(&gate),
        "host b"
    );
    let answer = try_start(&b.client, &id_on(slot, "late"), None).await;
    assert_blocked(&answer, &gate);
    a.close_all().await;
    b.close_all().await;
}

/// A create that cannot write the gate store of the fleet fails, and no
/// host lists or applies a gate. A retry after the store answers again
/// binds every host. A Postgres create on a default shard that does not
/// answer fails the same way.
#[tokio::test(flavor = "multi_thread")]
async fn a_create_that_cannot_reach_the_fleet_gate_store_fails_closed() {
    let dir = tempfile::tempdir().unwrap();
    let (a, b) = two_hosts(dir.path());
    let (slot, _) = slot_key();
    let body = json!({ "scope_kind": "fleet", "reason": "freeze" });

    let lock = rusqlite::Connection::open(dir.path().join("control.db")).unwrap();
    lock.execute_batch("BEGIN EXCLUSIVE").unwrap();
    let (status, answer) = post(&a.client, "/harvest/admin/gates", &body).await;
    lock.execute_batch("COMMIT").unwrap();
    drop(lock);
    assert!(status >= 500, "the create fails ({status}): {answer}");
    assert_eq!(listed(&a.client).await, [] as [String; 0], "host a");
    assert_eq!(listed(&b.client).await, [] as [String; 0], "host b");
    let answer = try_start(&b.client, &id_on(slot, "open"), None).await;
    assert_eq!(answer.0, 201, "{}", answer.1);

    let gate = create_gate(&a.client, &body).await;
    assert_eq!(
        listed(&b.client).await,
        std::slice::from_ref(&gate),
        "host b"
    );
    let answer = try_start(&b.client, &id_on(slot, "retried"), None).await;
    assert_blocked(&answer, &gate);
    a.close_all().await;
    b.close_all().await;
}

/// A completion trigger with no queue on host `b` takes the queue of the
/// schedule of its target. The schedule lives in the default slot file,
/// which host `a` owns. Postgres reads it on the default shard.
#[tokio::test(flavor = "multi_thread")]
async fn a_trigger_reads_the_schedule_queue_of_a_default_slot_of_another_host() {
    let dir = tempfile::tempdir().unwrap();
    let trigger = autumn_harvest::completion_trigger::CompletionTrigger::new(
        "takeover_flow",
        "takeover_target",
    );
    let mut schedule = autumn_harvest::policy::WorkflowSchedule::new(
        "takeover_target",
        autumn_harvest::policy::Schedule::Interval(Duration::from_secs(3600)),
    );
    schedule.queue_name = SCHEDULE_QUEUE.to_owned();
    schedule.paused = true;
    let extend = |plugin: HarvestPlugin| {
        plugin
            .workflows(workflows![takeover_target])
            .completion_triggers(vec![trigger.clone()])
            .workflow_schedule(schedule.clone())
    };
    let b = boot_with(
        dir.path(),
        &Options::replicated("host-b").owning("8192-16383"),
        extend,
    );
    let a = boot_with(
        dir.path(),
        &Options::replicated("host-a").owning("0-8191"),
        extend,
    );
    let default_slot = fleet_slot_shards(SHARDS).expect("a slot count")[0];
    let default_key = FleetDbKey::slot(u16::try_from(default_slot.as_i32()).unwrap()).unwrap();
    // The open of the default slot on host `a` writes the code schedule.
    let harvest = a.harvest().open(&default_key).await.expect("open slot 0");
    drop(harvest);

    let (slot, key) = slot_key();
    let source = start(&b.client, &id_on(slot, "trigger-src"), json!({})).await;
    completed(&b.client, &source).await;
    let target_id = format!("completion-trigger-{}-{source}", trigger.id);
    let file = b.slot_file(&key);
    let deadline = Instant::now() + Duration::from_secs(20);
    let queue = loop {
        let conn = rusqlite::Connection::open(&file).unwrap();
        conn.busy_timeout(Duration::from_secs(5)).unwrap();
        let found: Option<String> = conn
            .query_row(
                "SELECT queue_name FROM harvest_executions WHERE workflow_id = ?1",
                [&target_id],
                |row| row.get(0),
            )
            .ok();
        if let Some(found) = found {
            break found;
        }
        assert!(Instant::now() < deadline, "no trigger target on host b");
        tokio::time::sleep(Duration::from_millis(50)).await;
    };
    assert_eq!(queue, SCHEDULE_QUEUE, "the queue of the schedule on host a");
    a.close_all().await;
    b.close_all().await;
}
