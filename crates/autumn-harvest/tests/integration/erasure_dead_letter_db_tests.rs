#![cfg(feature = "db")]
//! An erasure tombstones the input of each dead letter of the run.
//!
//! A dead letter copies the input of the task that failed for good. A
//! history cap writes one with the input of the run. So the row holds the
//! same PII as the run row, and an erasure that skips it leaves that PII
//! readable through the DLQ routes. The erasure tombstones the input of each
//! row of the run and of each erased child, of every task type. The error,
//! the attempts and the type stay. The rows of another run do not change.
//! The `SQLite` twins are
//! `an_erasure_tombstones_the_input_of_a_history_cap_dead_letter` and
//! `an_erasure_tombstones_the_dead_letters_of_an_erased_child`.
//!
//! Execution: set `HARVEST_TEST_DATABASE_URL` to a migrated Postgres to run
//! against it directly. Otherwise a testcontainers Postgres starts with the
//! full migration bundle.

use autumn_harvest::dlq::{NewDeadLetterEntry, dead_letter};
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

fn input() -> Value {
    json!({ "email": PII })
}

/// Insert a `FAILED` execution with a PII input. Returns its id.
async fn insert_failed(conn: &mut AsyncPgConnection, parent: Option<ExecutionId>) -> ExecutionId {
    let exec = ExecutionId::new();
    diesel::sql_query(
        "INSERT INTO harvest_workflow_executions
            (id, workflow_name, workflow_id, shard_id, state, input, started_at, completed_at,
             parent_id)
         VALUES ($1, 'dlq_erase_wf', 'dlq-erase-' || $1::text, 0, 'FAILED', $2, NOW(), NOW(),
                 $3)",
    )
    .bind::<SqlUuid, _>(exec.as_uuid())
    .bind::<Jsonb, _>(input())
    .bind::<Nullable<SqlUuid>, _>(parent.map(|parent| parent.as_uuid()))
    .execute(conn)
    .await
    .expect("insert execution");
    exec
}

/// Insert a dead letter of `exec` with `task_type` and a PII input.
async fn insert_dead_letter(
    conn: &mut AsyncPgConnection,
    exec: ExecutionId,
    task_type: &str,
) -> uuid::Uuid {
    dead_letter(
        conn,
        &NewDeadLetterEntry {
            original_task_id: uuid::Uuid::new_v4(),
            queue_name: "default".to_string(),
            task_type: task_type.to_string(),
            workflow_exec_id: Some(exec.as_uuid()),
            activity_name: (task_type == "activity").then(|| "send_email".to_string()),
            input: input(),
            error: "history_cap_exceeded".to_string(),
            attempts: 3,
            owner: None,
            severity: None,
        },
    )
    .await
    .expect("insert dead letter")
}

#[derive(diesel::QueryableByName, Debug, PartialEq)]
struct DeadLetterRow {
    #[diesel(sql_type = Jsonb)]
    input: Value,
    #[diesel(sql_type = diesel::sql_types::Text)]
    task_type: String,
    #[diesel(sql_type = diesel::sql_types::Text)]
    error: String,
    #[diesel(sql_type = diesel::sql_types::Integer)]
    attempts: i32,
}

/// The input, the type, the error and the attempts of dead letter `id`.
async fn row(conn: &mut AsyncPgConnection, id: uuid::Uuid) -> DeadLetterRow {
    diesel::sql_query(
        "SELECT input, task_type, error, attempts FROM harvest_dead_letters WHERE id = $1",
    )
    .bind::<SqlUuid, _>(id)
    .get_result::<DeadLetterRow>(conn)
    .await
    .expect("read dead letter")
}

/// An erasure tombstones the input of each dead letter of the run, of every
/// task type. The error, the attempts and the type stay. The dead letter of
/// another run keeps its input. A repeat counts each row of the run again.
#[tokio::test]
async fn erase_tombstones_every_dead_letter_of_the_run() {
    let (url, _container) = setup_database().await;
    let mut conn = AsyncPgConnection::establish(&url).await.expect("connect");
    let erased = insert_failed(&mut conn, None).await;
    let kept = insert_failed(&mut conn, None).await;
    let workflow_row = insert_dead_letter(&mut conn, erased, "workflow").await;
    let activity_row = insert_dead_letter(&mut conn, erased, "activity").await;
    let callback_row = insert_dead_letter(&mut conn, erased, "CALLBACK").await;
    let bystander = insert_dead_letter(&mut conn, kept, "workflow").await;

    let outcome = erase_workflow_payloads(&mut conn, erased, "gdpr-dlq")
        .await
        .expect("the erasure succeeds");

    assert_eq!(outcome.dead_letters_scrubbed, 3, "{outcome:?}");
    for (id, task_type) in [
        (workflow_row, "workflow"),
        (activity_row, "activity"),
        (callback_row, "CALLBACK"),
    ] {
        assert_eq!(
            row(&mut conn, id).await,
            DeadLetterRow {
                input: erasure_tombstone(),
                task_type: task_type.to_string(),
                error: "history_cap_exceeded".to_string(),
                attempts: 3,
            },
            "{task_type}: only the input changes"
        );
    }
    assert_eq!(
        row(&mut conn, bystander).await.input,
        input(),
        "another run keeps its dead letter input"
    );

    let again = erase_workflow_payloads(&mut conn, erased, "gdpr-dlq")
        .await
        .expect("a repeat succeeds");
    assert_eq!(again.dead_letters_scrubbed, 3, "{again:?}");
}

/// The cascade tombstones the dead letters of each erased child.
#[tokio::test]
async fn erase_tombstones_the_dead_letters_of_an_erased_child() {
    let (url, _container) = setup_database().await;
    let mut conn = AsyncPgConnection::establish(&url).await.expect("connect");
    let parent = insert_failed(&mut conn, None).await;
    let child = insert_failed(&mut conn, Some(parent)).await;
    let child_row = insert_dead_letter(&mut conn, child, "activity").await;

    let outcome = erase_workflow_payloads(&mut conn, parent, "gdpr-child-dlq")
        .await
        .expect("the erasure succeeds");

    assert_eq!(outcome.dead_letters_scrubbed, 0, "{outcome:?}");
    assert_eq!(outcome.children.len(), 1, "{outcome:?}");
    assert_eq!(outcome.children[0].dead_letters_scrubbed, 1);
    assert_eq!(row(&mut conn, child_row).await.input, erasure_tombstone());
}
