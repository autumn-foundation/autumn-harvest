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
//! A completion-trigger start that waits in the outbox holds a copy of the
//! source output too. An erasure deletes each such row of the run and marks
//! its fire `source_erased`. So no relay starts a target from erased data.
//! The `SQLite` twins are in `completion_trigger/outbox.rs` of that crate.
//!
//! Execution: set `HARVEST_TEST_DATABASE_URL` to a migrated Postgres to run
//! against it directly. Otherwise a testcontainers Postgres starts with the
//! full migration bundle.

use autumn_harvest::completion_trigger::{
    DeferredTriggerStart, enforce_completion_triggers_outbox,
};
use autumn_harvest::dlq::{NewDeadLetterEntry, dead_letter};
use autumn_harvest::erase::{erase_workflow_payloads, erasure_tombstone};
use autumn_harvest::shard::{ShardRouter, ShardedDbPool, install_global_router};
use autumn_harvest::telemetry::NoOpMetrics;
use autumn_harvest::types::{ExecutionId, ShardId};
use diesel::sql_types::{Jsonb, Nullable, Text, Uuid as SqlUuid};
use diesel_async::{AsyncConnection, AsyncPgConnection, RunQueryDsl};
use serde_json::{Value, json};
use testcontainers::ContainerAsync;
use testcontainers::ImageExt;
use testcontainers_modules::postgres::Postgres;
use testcontainers_modules::testcontainers::runners::AsyncRunner;

use crate::integration_e2e::build_test_pool;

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

// ── Waiting completion-trigger starts ───────────────────────────────────────

/// One waiting trigger start of a source run, as a deferred evaluation
/// writes it.
struct WaitingStart {
    id: uuid::Uuid,
    source: ExecutionId,
    trigger: uuid::Uuid,
    target_workflow_name: String,
    target_workflow_id: String,
}

/// Insert a `COMPLETED` execution whose input and output hold the PII.
async fn insert_completed(conn: &mut AsyncPgConnection) -> ExecutionId {
    let exec = ExecutionId::new();
    diesel::sql_query(
        "INSERT INTO harvest_workflow_executions
            (id, workflow_name, workflow_id, shard_id, state, input, output, started_at,
             completed_at)
         VALUES ($1, 'ct_erase_source', 'ct-erase-' || $1::text, 0, 'COMPLETED', $2, $2,
                 NOW(), NOW())",
    )
    .bind::<SqlUuid, _>(exec.as_uuid())
    .bind::<Jsonb, _>(input())
    .execute(conn)
    .await
    .expect("insert execution");
    exec
}

/// Write the pending fire and the outbox row of a start of `source` that
/// waits, with the PII as the target input.
async fn insert_waiting_start(conn: &mut AsyncPgConnection, source: ExecutionId) -> WaitingStart {
    let start = WaitingStart {
        id: uuid::Uuid::new_v4(),
        source,
        trigger: uuid::Uuid::new_v4(),
        target_workflow_name: format!("ct_erase_target_{}", uuid::Uuid::new_v4().simple()),
        target_workflow_id: format!("ct-erase-target-{}", uuid::Uuid::new_v4().simple()),
    };
    diesel::sql_query(
        "INSERT INTO harvest_completion_trigger_fires
            (source_exec_id, trigger_id, fired_at, outcome, target_shard, target_workflow_name)
         VALUES ($1, $2, NOW(), NULL, 0, $3)",
    )
    .bind::<SqlUuid, _>(source.as_uuid())
    .bind::<SqlUuid, _>(start.trigger)
    .bind::<Text, _>(&start.target_workflow_name)
    .execute(conn)
    .await
    .expect("insert fire");
    diesel::sql_query(
        "INSERT INTO harvest_completion_trigger_outbox
            (id, source_exec_id, trigger_id, target_shard, target_workflow_name,
             target_workflow_id, target_input, queue_name, priority, max_workflow_input_bytes)
         VALUES ($1, $2, $3, 0, $4, $5, $6, 'default', '\"normal\"'::jsonb, 0)",
    )
    .bind::<SqlUuid, _>(start.id)
    .bind::<SqlUuid, _>(source.as_uuid())
    .bind::<SqlUuid, _>(start.trigger)
    .bind::<Text, _>(&start.target_workflow_name)
    .bind::<Text, _>(&start.target_workflow_id)
    .bind::<Jsonb, _>(input())
    .execute(conn)
    .await
    .expect("insert outbox row");
    start
}

#[derive(diesel::QueryableByName)]
struct Outcome {
    #[diesel(sql_type = Nullable<Text>)]
    outcome: Option<String>,
}

/// The outcome of the fires row of `start`.
async fn fire_outcome(conn: &mut AsyncPgConnection, start: &WaitingStart) -> Option<String> {
    diesel::sql_query(
        "SELECT outcome FROM harvest_completion_trigger_fires
          WHERE source_exec_id = $1 AND trigger_id = $2",
    )
    .bind::<SqlUuid, _>(start.source.as_uuid())
    .bind::<SqlUuid, _>(start.trigger)
    .get_result::<Outcome>(conn)
    .await
    .expect("read fire")
    .outcome
}

#[derive(diesel::QueryableByName)]
struct StoredInput {
    #[diesel(sql_type = Jsonb)]
    target_input: Value,
}

/// The stored inputs of the outbox rows of `source`.
async fn outbox_inputs(conn: &mut AsyncPgConnection, source: ExecutionId) -> Vec<Value> {
    diesel::sql_query(
        "SELECT target_input FROM harvest_completion_trigger_outbox WHERE source_exec_id = $1",
    )
    .bind::<SqlUuid, _>(source.as_uuid())
    .load::<StoredInput>(conn)
    .await
    .expect("read outbox")
    .into_iter()
    .map(|row| row.target_input)
    .collect()
}

#[derive(diesel::QueryableByName)]
struct Count {
    #[diesel(sql_type = diesel::sql_types::BigInt)]
    n: i64,
}

/// The number of runs with the workflow id `workflow_id`.
async fn runs_with_id(conn: &mut AsyncPgConnection, workflow_id: &str) -> i64 {
    diesel::sql_query(
        "SELECT COUNT(*) AS n FROM harvest_workflow_executions WHERE workflow_id = $1",
    )
    .bind::<Text, _>(workflow_id)
    .get_result::<Count>(conn)
    .await
    .expect("count runs")
    .n
}

const SOURCE_ERASED: &str = "source_erased";

/// A full quota keeps the start of a trigger target in the outbox, with a
/// copy of the source output. An erasure of the source deletes that row
/// and marks the fire `source_erased`. A repeat finds no row. The `SQLite`
/// twin is `an_erasure_drops_the_waiting_trigger_start_of_the_source`.
#[tokio::test]
async fn erase_drops_the_waiting_trigger_start_of_the_run() {
    let (url, _container) = setup_database().await;
    let mut conn = AsyncPgConnection::establish(&url).await.expect("connect");
    let source = insert_completed(&mut conn).await;
    let start = insert_waiting_start(&mut conn, source).await;

    let outcome = erase_workflow_payloads(&mut conn, source, "gdpr-outbox")
        .await
        .expect("the erasure succeeds");

    assert_eq!(outcome.trigger_outbox_rows_deleted, 1, "{outcome:?}");
    assert_eq!(
        outbox_inputs(&mut conn, source).await,
        Vec::<Value>::new(),
        "the erasure drops the row"
    );
    assert_eq!(
        fire_outcome(&mut conn, &start).await.as_deref(),
        Some(SOURCE_ERASED)
    );

    let again = erase_workflow_payloads(&mut conn, source, "gdpr-outbox")
        .await
        .expect("a repeat succeeds");
    assert_eq!(again.trigger_outbox_rows_deleted, 0, "{again:?}");
    assert_eq!(
        fire_outcome(&mut conn, &start).await.as_deref(),
        Some(SOURCE_ERASED)
    );
}

/// A sweep after the erasure finds no row, so it starts no target with
/// the erased output. The `SQLite` twin is
/// `the_relay_starts_no_target_after_the_source_is_erased`.
#[tokio::test]
async fn the_outbox_sweep_starts_no_target_after_an_erasure() {
    let (url, _container) = setup_database().await;
    let mut conn = AsyncPgConnection::establish(&url).await.expect("connect");
    let source = insert_completed(&mut conn).await;
    let start = insert_waiting_start(&mut conn, source).await;
    erase_workflow_payloads(&mut conn, source, "gdpr-outbox")
        .await
        .expect("the erasure succeeds");

    install_global_router(ShardRouter::single());
    let pool = Some(ShardedDbPool::single(build_test_pool(&url)));
    enforce_completion_triggers_outbox(&mut conn, &NoOpMetrics, &pool, &[ShardId::new(0)])
        .await
        .expect("sweep");

    assert_eq!(
        runs_with_id(&mut conn, &start.target_workflow_id).await,
        0,
        "the sweep starts no target from the erased output"
    );
    assert_eq!(
        fire_outcome(&mut conn, &start).await.as_deref(),
        Some(SOURCE_ERASED)
    );
}

/// An evaluation hands its immediate relay a copy of the target input.
/// After the erasure that relay finds no row, so it starts nothing.
///
/// `spawn` reads the global pool, which another test can swap. So each
/// attempt installs the pool again, as `relay_target` does.
#[tokio::test]
async fn the_immediate_relay_starts_no_target_after_an_erasure() {
    let (url, _container) = setup_database().await;
    let mut conn = AsyncPgConnection::establish(&url).await.expect("connect");
    let source = insert_completed(&mut conn).await;
    let start = insert_waiting_start(&mut conn, source).await;
    erase_workflow_payloads(&mut conn, source, "gdpr-outbox")
        .await
        .expect("the erasure succeeds");

    install_global_router(ShardRouter::single());
    let relay = DeferredTriggerStart {
        outbox_id: start.id,
        source_exec_id: source.as_uuid(),
        trigger_id: start.trigger,
        source_shard: ShardId::new(0),
        target_shard: ShardId::new(0),
        target_workflow_name: start.target_workflow_name.clone(),
        target_workflow_id: start.target_workflow_id.clone(),
        target_input: input(),
        queue_name: Some("default".to_string()),
        concurrency_key: None,
        concurrency_limit: None,
        concurrency_on_conflict: autumn_harvest::concurrency::ConcurrencyOnConflict::Defer,
        priority: autumn_harvest::types::Priority::default(),
        max_workflow_input_bytes: 0,
        trigger_name: "ct_erase".to_string(),
        owner: None,
        runbook_url: None,
        severity: None,
        sla: None,
        retry_policy: None,
        max_workflow_attempts_ceiling: None,
        codecs: autumn_harvest::payload_codec::PayloadCodecs::default(),
        tenant: None,
    };
    for _attempt in 0..5 {
        // The constructor installs the global pool that `spawn` reads.
        let _pool = ShardedDbPool::single(build_test_pool(&url));
        relay.clone().spawn();
        for _ in 0..4 {
            tokio::time::sleep(std::time::Duration::from_millis(50)).await;
            assert_eq!(
                runs_with_id(&mut conn, &start.target_workflow_id).await,
                0,
                "the relay starts no target from the erased input"
            );
        }
    }
    assert_eq!(outbox_inputs(&mut conn, source).await, Vec::<Value>::new());
    assert_eq!(
        fire_outcome(&mut conn, &start).await.as_deref(),
        Some(SOURCE_ERASED)
    );
}

/// An erasure deletes only the rows of its own run. The waiting start of
/// another run keeps its input and its pending fire. The `SQLite` twin is
/// `an_erasure_keeps_the_waiting_trigger_start_of_another_run`.
#[tokio::test]
async fn erase_keeps_the_waiting_trigger_start_of_another_run() {
    let (url, _container) = setup_database().await;
    let mut conn = AsyncPgConnection::establish(&url).await.expect("connect");
    let erased = insert_completed(&mut conn).await;
    let kept = insert_completed(&mut conn).await;
    insert_waiting_start(&mut conn, erased).await;
    let other = insert_waiting_start(&mut conn, kept).await;

    let outcome = erase_workflow_payloads(&mut conn, erased, "gdpr-outbox")
        .await
        .expect("the erasure succeeds");

    assert_eq!(outcome.trigger_outbox_rows_deleted, 1, "{outcome:?}");
    assert_eq!(
        outbox_inputs(&mut conn, kept).await,
        vec![input()],
        "another run keeps its row and its input"
    );
    assert_eq!(fire_outcome(&mut conn, &other).await, None);
}

/// A run with a delivered fire has no waiting start. The erasure deletes
/// no row and leaves the fire as it is. The `SQLite` twin is
/// `an_erasure_with_no_waiting_trigger_start_reports_none`.
#[tokio::test]
async fn erase_with_no_waiting_trigger_start_reports_none() {
    let (url, _container) = setup_database().await;
    let mut conn = AsyncPgConnection::establish(&url).await.expect("connect");
    let source = insert_completed(&mut conn).await;
    let start = insert_waiting_start(&mut conn, source).await;
    // The relay delivered the start, so only the fire is left.
    diesel::sql_query("DELETE FROM harvest_completion_trigger_outbox WHERE id = $1")
        .bind::<SqlUuid, _>(start.id)
        .execute(&mut conn)
        .await
        .expect("deliver");
    insert_dead_letter(&mut conn, source, "workflow").await;

    let outcome = erase_workflow_payloads(&mut conn, source, "gdpr-outbox")
        .await
        .expect("the erasure succeeds");

    assert_eq!(outcome.trigger_outbox_rows_deleted, 0, "{outcome:?}");
    assert_eq!(outcome.dead_letters_scrubbed, 1, "{outcome:?}");
    assert!(outcome.execution_row_scrubbed, "{outcome:?}");
    assert_eq!(
        fire_outcome(&mut conn, &start).await,
        None,
        "a delivered fire is not relabelled"
    );
    let json = serde_json::to_value(&outcome).expect("serialize");
    assert_eq!(json["trigger_outbox_rows_deleted"], 0);
}

/// A purge with a summary policy keeps only a summary of the source. It
/// does not delete the outbox row. The erasure takes the summary path and
/// still drops the row. The `SQLite` twin is
/// `an_erasure_of_a_purged_source_drops_its_waiting_trigger_start`.
#[tokio::test]
async fn a_summary_only_erase_drops_the_waiting_trigger_start() {
    let (url, _container) = setup_database().await;
    let mut conn = AsyncPgConnection::establish(&url).await.expect("connect");
    let source = ExecutionId::new();
    diesel::sql_query(
        "INSERT INTO harvest_execution_summaries
            (execution_id, workflow_name, workflow_id, state, started_at, completed_at,
             shard_id, result)
         VALUES ($1, 'ct_erase_source', 'ct-erase-' || $1::text, 'COMPLETED', NOW(), NOW(),
                 0, $2)",
    )
    .bind::<SqlUuid, _>(source.as_uuid())
    .bind::<Jsonb, _>(input())
    .execute(&mut conn)
    .await
    .expect("insert summary");
    let start = insert_waiting_start(&mut conn, source).await;

    let outcome = erase_workflow_payloads(&mut conn, source, "gdpr-outbox")
        .await
        .expect("the erasure succeeds");

    assert!(outcome.summary_scrubbed, "{outcome:?}");
    assert!(!outcome.execution_row_scrubbed, "{outcome:?}");
    assert_eq!(outcome.trigger_outbox_rows_deleted, 1, "{outcome:?}");
    assert_eq!(outbox_inputs(&mut conn, source).await, Vec::<Value>::new());
    assert_eq!(
        fire_outcome(&mut conn, &start).await.as_deref(),
        Some(SOURCE_ERASED)
    );
    assert!(
        matches!(
            erase_workflow_payloads(&mut conn, ExecutionId::new(), "gdpr-outbox").await,
            Err(autumn_harvest::error::HarvestError::NotFound(_))
        ),
        "an id with nothing at all is not found"
    );
}
