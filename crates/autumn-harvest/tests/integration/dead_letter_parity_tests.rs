#![cfg(feature = "db")]
//! Postgres twins of two `SQLite` dead-letter tests (issue #3195).
//!
//! - `redrive_of_an_erased_run_is_refused`: a redrive of a run whose payloads
//!   an erasure replaced is refused. The run stays `FAILED`, and the dead
//!   letter stays.
//! - `a_spread_redrive_holds_each_run_until_its_slot`: a spread redrive puts
//!   the task of a later row at its slot in the window. Its run is `RUNNING`,
//!   but no worker can claim its task before the slot.
//!
//! The `SQLite` tests are in `autumn-harvest-sqlite/tests/integration/dead_letters.rs`.
//!
//! Execution: set `HARVEST_TEST_DATABASE_URL` to a migrated Postgres to run
//! against it directly. Otherwise a testcontainers Postgres starts.

use autumn_harvest::dlq::{
    NewDeadLetterEntry, RedriveFilter, dead_letter, redrive_dead_letter, redrive_dead_letters,
};
use autumn_harvest::erase::erase_workflow_payloads;
use autumn_harvest::event::WorkflowEvent;
use autumn_harvest::telemetry::NoOpMetrics;
use autumn_harvest::types::{ExecutionId, ShardId, WorkflowIdReusePolicy};
use autumn_harvest::{Priority, StartWorkflowParams, store};
use diesel::sql_types::{BigInt, Text, Uuid as SqlUuid};
use diesel_async::{AsyncConnection, AsyncPgConnection, RunQueryDsl};
use uuid::Uuid;

use crate::integration_e2e::setup_test_database_url_or_env;

async fn connect(url: &str) -> AsyncPgConnection {
    AsyncPgConnection::establish(url).await.expect("connect")
}

/// Start a run of `workflow_name` on `queue`, seal it `FAILED`, and dead
/// letter its workflow task. Returns the run and the dead letter.
async fn failed_with_dead_letter(
    conn: &mut AsyncPgConnection,
    workflow_name: &str,
    queue: &str,
) -> (ExecutionId, Uuid) {
    let workflow_id = format!("{workflow_name}-{}", Uuid::new_v4());
    let exec = autumn_harvest::start_or_load_workflow_execution(
        conn,
        StartWorkflowParams {
            workflow_name,
            workflow_id: &workflow_id,
            exec_id: ExecutionId::new_for_shard(ShardId::new(0)),
            input: serde_json::json!({ "email": "alice@example.com" }).into(),
            parent_id: None,
            queue_name: queue,
            execution_timeout: None,
            memo: None,
            search_attrs: None,
            reuse_policy: WorkflowIdReusePolicy::default(),
            conflict_policy: autumn_harvest::types::WorkflowIdConflictPolicy::Unspecified,
            trace_context: None,
            max_execution_timeout_ceiling: None,
            chain_execution_timeout: None,
            max_workflow_chain_timeout_ceiling: None,
            inherited_chain_deadline_at: None,
            concurrency_key: None,
            concurrency_limit: None,
            concurrency_on_conflict: autumn_harvest::concurrency::ConcurrencyOnConflict::Defer,
            priority: Priority::default(),
            max_workflow_input_bytes: 0,
            start_at: None,
            delay: None,
            max_workflow_start_delay: None,
            owner: None,
            runbook_url: None,
            severity: None,
            context_headers: None,
            sla: None,
            schedule_id: None,
            scheduled_for: None,
            workflow_attempt: 1,
            workflow_retry_policy: None,
            workflow_retry_source: autumn_harvest::workflow_retry::RetryPolicySource::Type,
            retry_of_exec_id: None,
            max_workflow_attempts_ceiling: None,
            origin: None,
            completion_callbacks: None,
            start_source: autumn_harvest::StartSource::Api,
            start_source_ref: None,
            started_by: None,
            fairness_key: None,
            tenant: None,
        },
        None,
    )
    .await
    .expect("start workflow")
    .exec_id;
    let history = store::load_history(conn, exec).await.expect("history");
    store::append_events(
        conn,
        exec,
        &[WorkflowEvent::workflow_failed(
            "history_cap_exceeded".to_owned(),
        )],
        history.next_event_id,
    )
    .await
    .expect("append the terminal event");
    diesel::sql_query(
        "UPDATE harvest_workflow_executions \
         SET state = 'FAILED', completed_at = NOW(), error = 'history_cap_exceeded' \
         WHERE id = $1",
    )
    .bind::<SqlUuid, _>(exec.as_uuid())
    .execute(conn)
    .await
    .expect("seal the run");
    autumn_harvest::queue::fail_open_tasks_for_execution(conn, exec, "history_cap_exceeded")
        .await
        .expect("fail the open tasks");
    let id = dead_letter(
        conn,
        &NewDeadLetterEntry {
            original_task_id: Uuid::new_v4(),
            queue_name: queue.to_owned(),
            task_type: "workflow".to_owned(),
            workflow_exec_id: Some(exec.as_uuid()),
            activity_name: None,
            input: serde_json::json!({ "email": "alice@example.com" }),
            error: "history_cap_exceeded".to_owned(),
            attempts: 3,
            owner: None,
            severity: None,
        },
    )
    .await
    .expect("dead letter");
    (exec, id)
}

#[derive(diesel::QueryableByName)]
struct TextRow {
    #[diesel(sql_type = Text)]
    v: String,
}

#[derive(diesel::QueryableByName)]
struct CountRow {
    #[diesel(sql_type = BigInt)]
    n: i64,
}

async fn state_of(conn: &mut AsyncPgConnection, exec: ExecutionId) -> String {
    diesel::sql_query("SELECT state AS v FROM harvest_workflow_executions WHERE id = $1")
        .bind::<SqlUuid, _>(exec.as_uuid())
        .get_result::<TextRow>(conn)
        .await
        .expect("state")
        .v
}

async fn dead_letter_exists(conn: &mut AsyncPgConnection, id: Uuid) -> bool {
    diesel::sql_query("SELECT COUNT(*) AS n FROM harvest_dead_letters WHERE id = $1")
        .bind::<SqlUuid, _>(id)
        .get_result::<CountRow>(conn)
        .await
        .expect("count dead letters")
        .n
        > 0
}

/// The count of `PENDING` workflow tasks of `exec` that are due now, and
/// the count that wait for a later time.
async fn due_in_secs(conn: &mut AsyncPgConnection, exec: ExecutionId) -> Vec<i64> {
    diesel::sql_query(
        "SELECT CAST(EXTRACT(EPOCH FROM scheduled_at - NOW()) AS BIGINT) AS n \
         FROM harvest_task_queue WHERE workflow_exec_id = $1 \
         AND task_type = 'workflow' AND state = 'PENDING'",
    )
    .bind::<SqlUuid, _>(exec.as_uuid())
    .load::<CountRow>(conn)
    .await
    .expect("read workflow task offsets")
    .into_iter()
    .map(|row| row.n)
    .collect()
}

/// A redrive of a run whose payloads were erased is refused. The run stays
/// `FAILED` and keeps its dead letter.
#[tokio::test]
async fn redrive_of_an_erased_run_is_refused() {
    let (url, _container) = setup_test_database_url_or_env().await;
    let mut conn = connect(&url).await;
    let queue = format!("dlq-erased-{}", Uuid::new_v4().simple());
    let (exec, id) = failed_with_dead_letter(&mut conn, "endless_loop", &queue).await;
    erase_workflow_payloads(&mut conn, exec, "gdpr")
        .await
        .expect("erase");

    let err = redrive_dead_letter(&mut conn, id, None, None)
        .await
        .expect_err("a redrive of an erased run is refused");

    assert!(err.to_string().contains("erased payloads"), "{err}");
    assert_eq!(state_of(&mut conn, exec).await, "FAILED");
    assert!(dead_letter_exists(&mut conn, id).await);
}

/// A spread redrive gives each row a slot in the window. Two rows in a
/// one-hour window take one half each, so one run waits for at least half an
/// hour. Each run keeps one pending workflow task inside the window.
#[tokio::test]
async fn a_spread_redrive_holds_each_run_until_its_slot() {
    let (url, _container) = setup_test_database_url_or_env().await;
    let mut conn = connect(&url).await;
    let queue = format!("dlq-spread-{}", Uuid::new_v4().simple());
    let (first, _) = failed_with_dead_letter(&mut conn, "endless_loop", &queue).await;
    let (second, _) = failed_with_dead_letter(&mut conn, "endless_loop", &queue).await;
    let filter = RedriveFilter {
        queue: Some(queue.clone()),
        spread_secs: Some(3_600),
        ..Default::default()
    };

    let result = redrive_dead_letters(&mut conn, &filter, None, None, &NoOpMetrics)
        .await
        .expect("bulk redrive");

    assert_eq!(result.redriven, 2, "{:?}", result.failures);
    assert_eq!(state_of(&mut conn, first).await, "RUNNING");
    assert_eq!(state_of(&mut conn, second).await, "RUNNING");
    let mut offsets = Vec::new();
    for exec in [first, second] {
        let due = due_in_secs(&mut conn, exec).await;
        assert_eq!(due.len(), 1, "one pending workflow task: {due:?}");
        offsets.extend(due);
    }
    offsets.sort_unstable();
    // The query rounds to whole seconds, so each bound has one second of room.
    assert!((-1..1_800).contains(&offsets[0]), "first slot: {offsets:?}");
    assert!(
        (1_799..=3_600).contains(&offsets[1]),
        "second slot: {offsets:?}"
    );
}
