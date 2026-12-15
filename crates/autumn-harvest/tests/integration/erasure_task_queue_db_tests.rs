#![cfg(feature = "db")]
//! An erasure tombstones the task queue rows of the run.
//!
//! A task row keeps its activity input and its last heartbeat checkpoint
//! after the run ends. The terminal-task sweep deletes the row later, and
//! never when that sweep is off. The erasure therefore tombstones both
//! columns of each task row of the run and of each erased child. A NULL
//! checkpoint stays NULL. The task rows of another run do not change. The
//! `SQLite` twin is `an_erasure_keeps_the_task_rows_of_another_run` with
//! `an_erasure_tombstones_the_heartbeat_checkpoint_of_a_task`.
//!
//! Execution: set `HARVEST_TEST_DATABASE_URL` to a migrated Postgres to run
//! against it directly. Otherwise a testcontainers Postgres starts with the
//! full migration bundle.

use autumn_harvest::erase::{erase_workflow_payloads, erasure_tombstone};
use autumn_harvest::types::ExecutionId;
use diesel::sql_types::{Jsonb, Nullable, Uuid as SqlUuid};
use diesel_async::{AsyncConnection, AsyncPgConnection, RunQueryDsl};
use serde_json::{Value, json};
use testcontainers::ContainerAsync;
use testcontainers::ImageExt;
use testcontainers_modules::postgres::Postgres;
use testcontainers_modules::testcontainers::runners::AsyncRunner;

const PII: &str = "alice@example.com";

async fn setup_database() -> (String, Option<ContainerAsync<Postgres>>) {
    if let Ok(url) = std::env::var("HARVEST_TEST_DATABASE_URL") {
        return (url, None);
    }
    let container = Postgres::default()
        .with_init_sql(autumn_harvest::test_init_sql().as_bytes().to_vec())
        .with_tag("16")
        .start()
        .await
        .expect("failed to start Postgres container");
    let host = container.get_host().await.expect("host");
    let port = container.get_host_port_ipv4(5432).await.expect("port");
    let url = format!("postgres://postgres:postgres@{host}:{port}/postgres");
    (url, Some(container))
}

/// Insert a `COMPLETED` execution with a PII input. Returns its id.
async fn insert_completed(
    conn: &mut AsyncPgConnection,
    parent: Option<ExecutionId>,
) -> ExecutionId {
    let exec = ExecutionId::new();
    diesel::sql_query(
        "INSERT INTO harvest_workflow_executions
            (id, workflow_name, workflow_id, shard_id, state, input, started_at, completed_at,
             parent_id)
         VALUES ($1, 'tq_erase_wf', 'tq-erase-' || $1::text, 0, 'COMPLETED', $2, NOW(), NOW(),
                 $3)",
    )
    .bind::<SqlUuid, _>(exec.as_uuid())
    .bind::<Jsonb, _>(json!({ "email": PII }))
    .bind::<Nullable<SqlUuid>, _>(parent.map(|parent| parent.as_uuid()))
    .execute(conn)
    .await
    .expect("insert execution");
    exec
}

/// Insert a `COMPLETED` activity task of `exec`. Returns its id.
async fn insert_task(
    conn: &mut AsyncPgConnection,
    exec: ExecutionId,
    heartbeat: Option<Value>,
) -> uuid::Uuid {
    let id = uuid::Uuid::new_v4();
    diesel::sql_query(
        "INSERT INTO harvest_task_queue
            (id, workflow_exec_id, task_type, queue_name, state, input, heartbeat_details,
             scheduled_at, completed_at)
         VALUES ($1, $2, 'activity', 'default', 'COMPLETED', $3, $4, NOW(), NOW())",
    )
    .bind::<SqlUuid, _>(id)
    .bind::<SqlUuid, _>(exec.as_uuid())
    .bind::<Jsonb, _>(json!({ "email": PII }))
    .bind::<Nullable<Jsonb>, _>(heartbeat)
    .execute(conn)
    .await
    .expect("insert task");
    id
}

#[derive(diesel::QueryableByName)]
struct TaskRow {
    #[diesel(sql_type = Jsonb)]
    input: Value,
    #[diesel(sql_type = Nullable<Jsonb>)]
    heartbeat_details: Option<Value>,
    #[diesel(sql_type = diesel::sql_types::Text)]
    xmin: String,
}

/// The input, the checkpoint and the row version of task `id`.
async fn task(conn: &mut AsyncPgConnection, id: uuid::Uuid) -> TaskRow {
    diesel::sql_query(
        "SELECT input, heartbeat_details, xmin::text AS xmin
         FROM harvest_task_queue WHERE id = $1",
    )
    .bind::<SqlUuid, _>(id)
    .get_result::<TaskRow>(conn)
    .await
    .expect("read task")
}

fn checkpoint() -> Value {
    json!({ "seen": { "email": PII } })
}

/// An erasure tombstones the input and the checkpoint of each task row of
/// the run and of its child. A NULL checkpoint stays NULL. The task row of
/// another run keeps its PII. A second erasure writes no task row.
#[tokio::test]
async fn an_erasure_tombstones_the_task_queue_rows_of_the_run() {
    let (url, _container) = setup_database().await;
    let mut conn = AsyncPgConnection::establish(&url).await.expect("connect");
    let root = insert_completed(&mut conn, None).await;
    let child = insert_completed(&mut conn, Some(root)).await;
    let other = insert_completed(&mut conn, None).await;
    let beat = insert_task(&mut conn, root, Some(checkpoint())).await;
    let quiet = insert_task(&mut conn, root, None).await;
    let child_beat = insert_task(&mut conn, child, Some(checkpoint())).await;
    let bystander = insert_task(&mut conn, other, Some(checkpoint())).await;

    erase_workflow_payloads(&mut conn, root, "gdpr-task-queue")
        .await
        .expect("the erasure succeeds");

    let tombstone = erasure_tombstone();
    for (id, label) in [(beat, "root"), (child_beat, "child")] {
        let row = task(&mut conn, id).await;
        assert_eq!(row.input, tombstone, "{label}: the input is a tombstone");
        assert_eq!(
            row.heartbeat_details,
            Some(tombstone.clone()),
            "{label}: the checkpoint is a tombstone"
        );
    }
    let row = task(&mut conn, quiet).await;
    assert_eq!(row.input, tombstone, "the quiet task input is a tombstone");
    assert_eq!(row.heartbeat_details, None, "a NULL checkpoint stays NULL");
    let row = task(&mut conn, bystander).await;
    assert_eq!(
        row.input,
        json!({ "email": PII }),
        "another run keeps its input"
    );
    assert_eq!(
        row.heartbeat_details,
        Some(checkpoint()),
        "another run keeps its checkpoint"
    );

    let mut versions = Vec::new();
    for id in [beat, quiet, child_beat] {
        versions.push(task(&mut conn, id).await.xmin);
    }
    erase_workflow_payloads(&mut conn, root, "gdpr-task-queue-again")
        .await
        .expect("a second erasure succeeds");
    for (id, before) in [beat, quiet, child_beat].into_iter().zip(versions) {
        assert_eq!(
            task(&mut conn, id).await.xmin,
            before,
            "a second erasure writes no task row"
        );
    }
}
