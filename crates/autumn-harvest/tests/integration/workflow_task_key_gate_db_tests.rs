#![cfg(feature = "db")]
//! The concurrency key gate of the workflow task claim.
//!
//! A workflow task of a run with a concurrency key carries the key and the
//! limit of its type. A claim counts the claimed workflow tasks of the key,
//! and takes a task only while that count is under its limit. So two runs
//! of one key under a limit of one never run their workflow tasks at the
//! same time. The local activities inside those tasks never overlap either.
//!
//! SQLite twin: `remote_decision_concurrency.rs` of the SQLite crate. Its
//! driver gives each published decision a slot of its key. The decision
//! gives the slot back while no decider claims it. A claim takes a slot
//! again only through the admission of the driver.
//!
//! Execution: set `HARVEST_TEST_DATABASE_URL` to a migrated Postgres to run
//! these against a shared local cluster. Otherwise each test starts a fresh
//! testcontainers Postgres 16.

use autumn_harvest::models::TaskQueueItem;
use autumn_harvest::queue::{self, EnqueueParams, TaskClaim, TaskType};
use diesel::sql_types::{Text, Uuid as SqlUuid};
use diesel_async::{AsyncConnection, AsyncPgConnection, RunQueryDsl};
use serde_json::json;
use uuid::Uuid;

use crate::integration_e2e::setup_test_database_url_or_env;

async fn connect(url: &str) -> AsyncPgConnection {
    AsyncPgConnection::establish(url).await.expect("connect")
}

/// A short, unique name. A queue name stays short, because its NOTIFY
/// channel is a Postgres identifier of 63 bytes or fewer.
fn unique(prefix: &str) -> String {
    format!("{prefix}-{}", &Uuid::new_v4().simple().to_string()[..8])
}

/// Insert a bare run row, so a task row has an owner.
async fn insert_execution(conn: &mut AsyncPgConnection) -> Uuid {
    let id = Uuid::new_v4();
    diesel::sql_query(
        "INSERT INTO harvest_workflow_executions \
         (id, workflow_name, workflow_id, shard_id, input) \
         VALUES ($1, 'wtkg_owner', $2, 0, '{}'::jsonb)",
    )
    .bind::<SqlUuid, _>(id)
    .bind::<Text, _>(id.to_string())
    .execute(conn)
    .await
    .expect("insert execution");
    id
}

/// Enqueue the workflow task of one new run with the key `key` and the
/// limit `limit`, as a start does.
async fn enqueue(conn: &mut AsyncPgConnection, queue: &str, key: &str, limit: u32) -> Uuid {
    let exec_id = insert_execution(conn).await;
    let mut params = EnqueueParams::new(queue, TaskType::Workflow, json!({ "doc": key }));
    params.workflow_exec_id = Some(exec_id);
    params.concurrency_key = Some(key.to_owned());
    params.max_concurrent = Some(limit);
    queue::enqueue(conn, &params).await.expect("enqueue");
    exec_id
}

async fn claim(conn: &mut AsyncPgConnection, queue: &str, worker: &str) -> Option<TaskQueueItem> {
    queue::claim_task(conn, &[queue.to_owned()], worker, "", None, &[], &[])
        .await
        .expect("claim")
}

fn claim_of(item: &TaskQueueItem) -> TaskClaim {
    TaskClaim::new(
        item.id,
        item.worker_id.clone().expect("a worker"),
        item.attempt,
    )
}

/// Put a claimed row back to `PENDING`, as the reclaim of a lost lease does.
async fn lose_lease(conn: &mut AsyncPgConnection, task_id: Uuid) {
    diesel::sql_query(
        "UPDATE harvest_task_queue SET state = 'PENDING', worker_id = NULL WHERE id = $1",
    )
    .bind::<SqlUuid, _>(task_id)
    .execute(conn)
    .await
    .expect("lose the lease");
}

/// Two runs of one key under a limit of one, and two workers. The first
/// claim takes one workflow task. The second worker claims nothing while
/// it runs, and takes the other task once the first one completes. A run
/// of another key is claimed at once.
#[tokio::test]
async fn two_workflow_tasks_of_one_key_never_run_at_once() {
    let (url, _container) = setup_test_database_url_or_env().await;
    let mut conn = connect(&url).await;
    let queue = unique("wtkg-two");
    let key = unique("doc");
    let a = enqueue(&mut conn, &queue, &key, 1).await;
    let b = enqueue(&mut conn, &queue, &key, 1).await;

    let first = claim(&mut conn, &queue, "w1").await.expect("one task");
    assert_eq!(first.task_type, "workflow");
    assert!(
        claim(&mut conn, &queue, "w2").await.is_none(),
        "the key is full while the first task runs"
    );
    let other = enqueue(&mut conn, &queue, &unique("doc"), 1).await;
    let free = claim(&mut conn, &queue, "w2").await.expect("another key");
    assert_eq!(free.workflow_exec_id, Some(other));

    queue::complete_task(&mut conn, &claim_of(&first), json!(null))
        .await
        .expect("complete");
    let second = claim(&mut conn, &queue, "w2")
        .await
        .expect("the other task");
    let pair = [first.workflow_exec_id, second.workflow_exec_id];
    assert!(
        pair.contains(&Some(a)) && pair.contains(&Some(b)),
        "{pair:?}"
    );
}

/// A claim whose lease ends no longer counts, so the key is free again.
#[tokio::test]
async fn a_lost_lease_frees_the_key() {
    let (url, _container) = setup_test_database_url_or_env().await;
    let mut conn = connect(&url).await;
    let queue = unique("wtkg-lease");
    let key = unique("doc");
    enqueue(&mut conn, &queue, &key, 1).await;
    enqueue(&mut conn, &queue, &key, 1).await;

    let lost = claim(&mut conn, &queue, "w1").await.expect("one task");
    assert!(claim(&mut conn, &queue, "w2").await.is_none());
    lose_lease(&mut conn, lost.id).await;
    let next = claim(&mut conn, &queue, "w2")
        .await
        .expect("the key is free");
    assert!(
        claim(&mut conn, &queue, "w3").await.is_none(),
        "the new claim holds the one slot"
    );
    assert_eq!(next.concurrency_cap, Some(1));
}

/// Mark the run `exec_id` `PAUSED`, as a pause does.
async fn pause(conn: &mut AsyncPgConnection, exec_id: Uuid) {
    diesel::sql_query("UPDATE harvest_workflow_executions SET state = 'PAUSED' WHERE id = $1")
        .bind::<SqlUuid, _>(exec_id)
        .execute(conn)
        .await
        .expect("pause");
}

/// A run pauses while its workflow task runs. Once that task completes,
/// the run holds no claimed task, so the other run of the key goes ahead.
/// The next task of the paused run waits for the resume.
#[tokio::test]
async fn a_paused_run_holds_no_slot_after_its_task() {
    let (url, _container) = setup_test_database_url_or_env().await;
    let mut conn = connect(&url).await;
    let queue = unique("wtkg-pause");
    let key = unique("doc");
    let a = enqueue(&mut conn, &queue, &key, 1).await;
    let b = enqueue(&mut conn, &queue, &key, 1).await;

    let first = claim(&mut conn, &queue, "w1").await.expect("one task");
    let paused = first.workflow_exec_id.expect("a run");
    let other = if paused == a { b } else { a };
    pause(&mut conn, paused).await;
    queue::complete_task(&mut conn, &claim_of(&first), json!(null))
        .await
        .expect("complete");
    let mut next = EnqueueParams::new(&queue, TaskType::Workflow, json!({ "doc": key }));
    next.workflow_exec_id = Some(paused);
    next.concurrency_key = Some(key.clone());
    next.max_concurrent = Some(1);
    queue::enqueue(&mut conn, &next).await.expect("enqueue");

    let second = claim(&mut conn, &queue, "w2")
        .await
        .expect("the key is free");
    assert_eq!(second.workflow_exec_id, Some(other));
}

/// Mark the run `exec_id` `RUNNING` again, as a resume does.
async fn resume(conn: &mut AsyncPgConnection, exec_id: Uuid) {
    diesel::sql_query("UPDATE harvest_workflow_executions SET state = 'RUNNING' WHERE id = $1")
        .bind::<SqlUuid, _>(exec_id)
        .execute(conn)
        .await
        .expect("resume");
}

/// A paused run gives its slot to the other run of the key. After the
/// resume, its next task goes through the key gate again. So it waits until
/// the other task completes. SQLite twin:
/// `a_resumed_run_with_an_admitted_body_waits_for_its_slot`.
#[tokio::test]
async fn a_resumed_run_waits_for_its_key() {
    let (url, _container) = setup_test_database_url_or_env().await;
    let mut conn = connect(&url).await;
    let queue = unique("wtkg-resume");
    let key = unique("doc");
    let a = enqueue(&mut conn, &queue, &key, 1).await;
    let b = enqueue(&mut conn, &queue, &key, 1).await;

    let first = claim(&mut conn, &queue, "w1").await.expect("one task");
    let paused = first.workflow_exec_id.expect("a run");
    let other = if paused == a { b } else { a };
    pause(&mut conn, paused).await;
    queue::complete_task(&mut conn, &claim_of(&first), json!(null))
        .await
        .expect("complete");
    let second = claim(&mut conn, &queue, "w2")
        .await
        .expect("the key is free");
    assert_eq!(second.workflow_exec_id, Some(other));

    resume(&mut conn, paused).await;
    let mut next = EnqueueParams::new(&queue, TaskType::Workflow, json!({ "doc": key }));
    next.workflow_exec_id = Some(paused);
    next.concurrency_key = Some(key.clone());
    next.max_concurrent = Some(1);
    queue::enqueue(&mut conn, &next).await.expect("enqueue");
    assert!(
        claim(&mut conn, &queue, "w3").await.is_none(),
        "the resumed run waits for its key"
    );
    queue::complete_task(&mut conn, &claim_of(&second), json!(null))
        .await
        .expect("complete");
    let resumed = claim(&mut conn, &queue, "w3")
        .await
        .expect("the key is free again");
    assert_eq!(resumed.workflow_exec_id, Some(paused));
}

/// A queue hold leaves no claimed workflow task once the task in flight
/// completes. So a run of the key on another queue takes the slot. After
/// the resume, the next task of the held queue waits for the key. SQLite
/// twins: `a_held_verdict_of_a_held_queue_frees_the_slot` and
/// `a_held_queue_with_an_admitted_body_frees_the_slot`.
#[tokio::test]
async fn a_held_queue_holds_no_slot_after_its_task() {
    let (url, _container) = setup_test_database_url_or_env().await;
    let mut conn = connect(&url).await;
    let held_queue = unique("wtkg-held");
    let live_queue = unique("wtkg-live");
    let key = unique("doc");
    let held = enqueue(&mut conn, &held_queue, &key, 1).await;
    let first = claim(&mut conn, &held_queue, "w1").await.expect("one task");
    assert_eq!(first.workflow_exec_id, Some(held));
    let live = enqueue(&mut conn, &live_queue, &key, 1).await;
    autumn_harvest::queue_pause::pause_queue(&mut conn, &held_queue, "outage", "alice", None)
        .await
        .expect("pause");
    queue::complete_task(&mut conn, &claim_of(&first), json!(null))
        .await
        .expect("complete");
    let mut next = EnqueueParams::new(&held_queue, TaskType::Workflow, json!({ "doc": key }));
    next.workflow_exec_id = Some(held);
    next.concurrency_key = Some(key.clone());
    next.max_concurrent = Some(1);
    queue::enqueue(&mut conn, &next).await.expect("enqueue");

    let second = claim(&mut conn, &live_queue, "w2")
        .await
        .expect("the held queue holds no slot");
    assert_eq!(second.workflow_exec_id, Some(live));
    autumn_harvest::queue_pause::resume_queue(&mut conn, &held_queue, "alice")
        .await
        .expect("resume");
    assert!(
        claim(&mut conn, &held_queue, "w3").await.is_none(),
        "the released task waits for its key"
    );
}

/// A task row keeps the cap of the start that wrote it. A later start of a
/// newer registration writes a cap of two. That task runs beside the first
/// one, but the older task of a cap of one still waits. SQLite twin:
/// `a_frozen_limit_wins_over_a_wider_registration_of_the_driver`.
#[tokio::test]
async fn a_start_time_cap_wins_over_a_later_registration() {
    let (url, _container) = setup_test_database_url_or_env().await;
    let mut conn = connect(&url).await;
    let queue = unique("wtkg-cap");
    let key = unique("doc");
    let first_run = enqueue(&mut conn, &queue, &key, 1).await;
    let first = claim(&mut conn, &queue, "w1").await.expect("one task");
    assert_eq!(first.workflow_exec_id, Some(first_run));
    let older = enqueue(&mut conn, &queue, &key, 1).await;
    let wider = enqueue(&mut conn, &queue, &key, 2).await;

    let beside = claim(&mut conn, &queue, "w2")
        .await
        .expect("the cap of two admits one more");
    assert_eq!(beside.workflow_exec_id, Some(wider));
    queue::complete_task(&mut conn, &claim_of(&first), json!(null))
        .await
        .expect("complete");
    assert!(
        claim(&mut conn, &queue, "w3").await.is_none(),
        "the stored cap of one holds while a task of the key runs"
    );
    queue::complete_task(&mut conn, &claim_of(&beside), json!(null))
        .await
        .expect("complete");
    let last = claim(&mut conn, &queue, "w3")
        .await
        .expect("the key is free");
    assert_eq!(last.workflow_exec_id, Some(older));
}

/// A pending task that no worker takes holds no slot. Its queue has no
/// poller, and a claim on another queue takes the other task of the key.
/// The limit still holds at the next claim of the first task. SQLite twin:
/// `an_unclaimed_decision_blocks_no_other_run_of_its_key`.
#[tokio::test]
async fn a_pending_task_blocks_no_claim_of_its_key() {
    let (url, _container) = setup_test_database_url_or_env().await;
    let mut conn = connect(&url).await;
    let far = unique("wtkg-far");
    let near = unique("wtkg-near");
    let key = unique("doc");
    let a = enqueue(&mut conn, &far, &key, 1).await;
    let b = enqueue(&mut conn, &near, &key, 1).await;

    let first = claim(&mut conn, &near, "w1")
        .await
        .expect("the pending task holds no slot");
    assert_eq!(first.workflow_exec_id, Some(b));
    assert!(
        claim(&mut conn, &far, "w2").await.is_none(),
        "the key is full while the claimed task runs"
    );
    queue::complete_task(&mut conn, &claim_of(&first), json!(null))
        .await
        .expect("complete");
    let second = claim(&mut conn, &far, "w2").await.expect("the key is free");
    assert_eq!(second.workflow_exec_id, Some(a));
}

/// The claim state of one task row.
#[derive(diesel::QueryableByName)]
struct ClaimRow {
    #[diesel(sql_type = Text)]
    state: String,
    #[diesel(sql_type = diesel::sql_types::Nullable<Text>)]
    worker_id: Option<String>,
    #[diesel(sql_type = diesel::sql_types::Integer)]
    crash_strikes: i32,
}

/// A workflow task that waits for its key holds no claim. So a worker
/// that dies while it waits leaves no claim, and the task gets no crash
/// strike. SQLite twin:
/// `a_dead_claim_that_waits_for_its_slot_returns_with_no_strike`.
#[tokio::test]
async fn a_task_that_waits_for_its_key_gets_no_strike() {
    let (url, _container) = setup_test_database_url_or_env().await;
    let mut conn = connect(&url).await;
    let queue = unique("wtkg-strike");
    let key = unique("doc");
    let a = enqueue(&mut conn, &queue, &key, 1).await;
    let b = enqueue(&mut conn, &queue, &key, 1).await;

    let first = claim(&mut conn, &queue, "w1").await.expect("one task");
    assert!(
        claim(&mut conn, &queue, "w2").await.is_none(),
        "the other task waits for its key"
    );
    let waiting = if first.workflow_exec_id == Some(a) {
        b
    } else {
        a
    };
    let row: ClaimRow = diesel::sql_query(
        "SELECT state, worker_id, crash_strikes FROM harvest_task_queue \
         WHERE workflow_exec_id = $1",
    )
    .bind::<SqlUuid, _>(waiting)
    .get_result(&mut conn)
    .await
    .expect("the waiting task");
    assert_eq!(
        (row.state.as_str(), row.worker_id, row.crash_strikes),
        ("PENDING", None, 0)
    );
}
