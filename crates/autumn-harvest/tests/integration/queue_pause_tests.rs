#![cfg(feature = "db")]
// Test-code style lints (consistent with the other integration test files).
#![allow(
    clippy::doc_markdown,
    clippy::cast_possible_wrap,
    clippy::cast_possible_truncation,
    clippy::cast_sign_loss,
    clippy::items_after_statements,
    clippy::default_trait_access,
    clippy::too_many_lines,
    clippy::cast_precision_loss,
    clippy::unused_async
)]
//! Task-queue pause/resume integration tests — issue #619.
//!
//! A queue pause **holds** dispatch on a named task queue. No worker claims new
//! tasks from it. Held tasks stay `PENDING`, never `FAILED` and never DLQ'd.
//! The relative `schedule_to_start` timer is suspended. A resume makes the held
//! backlog claimable again at once, with no replay divergence.
//!
//! Execution: set `HARVEST_TEST_DATABASE_URL` to a migrated Postgres to run
//! against it directly; otherwise a fresh testcontainers Postgres is booted with
//! the full migration bundle.

use autumn_harvest::queue::{self, EnqueueParams, TaskClaim, TaskType, claim_task};
use autumn_harvest::queue_pause::{self, MAX_QUEUE_NAME_LEN};
use autumn_harvest::timeout::{self, TimeoutReason};
use diesel_async::AsyncPgConnection;
use diesel_async::SimpleAsyncConnection;
use jiff_diesel::ToDiesel;

use testcontainers::ContainerAsync;
use testcontainers::ImageExt;
use testcontainers_modules::postgres::Postgres;
use testcontainers_modules::testcontainers::runners::AsyncRunner;
use uuid::Uuid;

// ── DB setup ──────────────────────────────────────────────────────────────────

/// One id the primary resume pass captured into its scratch table.
///
/// The second pass excludes the rows the first one actually shifted. It does not
/// re-derive them from a predicate (issue #619). That set is handed over inside
/// Postgres, not through this process. So a test that drives the two passes by
/// hand reads it back from the scratch table.
#[derive(diesel::QueryableByName)]
struct ShiftedTaskIdRow {
    #[diesel(sql_type = diesel::sql_types::Uuid)]
    id: Uuid,
}

async fn connect(url: &str) -> AsyncPgConnection {
    <AsyncPgConnection as diesel_async::AsyncConnection>::establish(url)
        .await
        .expect("connect")
}

/// A migrated Postgres 16 — the env URL when set, else a fresh testcontainer.
async fn setup_db_url() -> (String, Option<ContainerAsync<Postgres>>) {
    if let Ok(url) = std::env::var("HARVEST_TEST_DATABASE_URL") {
        return (url, None);
    }
    let container = Postgres::default()
        .with_tag("16")
        .start()
        .await
        .expect("postgres start");
    let host = container.get_host().await.expect("host");
    let port = container.get_host_port_ipv4(5432).await.expect("port");
    let url = format!("postgresql://postgres:postgres@{host}:{port}/postgres");
    let mut conn = connect(&url).await;
    conn.batch_execute(&autumn_harvest::test_init_sql())
        .await
        .expect("migrations");
    (url, Some(container))
}

async fn setup_db() -> (AsyncPgConnection, Option<ContainerAsync<Postgres>>) {
    let (url, container) = setup_db_url().await;
    let mut conn = connect(&url).await;
    // Each test uses uniquely-named queues, but the pause table is keyed by
    // queue name alone, so scrub it when reusing an env-provided database.
    conn.batch_execute("DELETE FROM harvest_queue_pauses")
        .await
        .expect("scrub pauses");
    (conn, container)
}

// ── Helpers ───────────────────────────────────────────────────────────────────

fn unique_queue(prefix: &str) -> String {
    format!("{prefix}-{}", Uuid::new_v4().simple())
}

async fn insert_execution(conn: &mut AsyncPgConnection) -> Uuid {
    use diesel_async::RunQueryDsl;
    let id = Uuid::new_v4();
    diesel::sql_query(
        "INSERT INTO harvest_workflow_executions (id, workflow_name, workflow_id, shard_id, input) \
         VALUES ($1, 'qp', $2, 0, '{}'::jsonb)",
    )
    .bind::<diesel::sql_types::Uuid, _>(id)
    .bind::<diesel::sql_types::Text, _>(id.to_string())
    .execute(conn)
    .await
    .expect("insert execution");
    id
}

/// Enqueue an activity task on `queue`, optionally with a `schedule_to_start`.
async fn enqueue_activity(
    conn: &mut AsyncPgConnection,
    queue: &str,
    schedule_to_start: Option<jiff::SignedDuration>,
) -> Uuid {
    let exec_id = insert_execution(conn).await;
    let mut params = EnqueueParams::new(queue, TaskType::Activity, serde_json::json!({}));
    params.workflow_exec_id = Some(exec_id);
    params.activity_name = Some("noop".to_string());
    params.activity_id = Some(Uuid::new_v4());
    params.schedule_to_start = schedule_to_start;
    queue::enqueue(conn, &params).await.expect("enqueue")
}

/// Enqueue the workflow task of a new run on `queue`.
async fn enqueue_workflow_task(conn: &mut AsyncPgConnection, queue: &str) -> Uuid {
    let exec_id = insert_execution(conn).await;
    let mut params = EnqueueParams::new(queue, TaskType::Workflow, serde_json::json!({}));
    params.workflow_exec_id = Some(exec_id);
    queue::enqueue(conn, &params).await.expect("enqueue")
}

/// The run of the task `id`.
async fn execution_of(conn: &mut AsyncPgConnection, id: Uuid) -> Uuid {
    use diesel_async::RunQueryDsl;
    #[derive(diesel::QueryableByName)]
    struct Row {
        #[diesel(sql_type = diesel::sql_types::Uuid)]
        workflow_exec_id: Uuid,
    }
    diesel::sql_query("SELECT workflow_exec_id FROM harvest_task_queue WHERE id = $1")
        .bind::<diesel::sql_types::Uuid, _>(id)
        .get_result::<Row>(conn)
        .await
        .expect("task run")
        .workflow_exec_id
}

async fn task_state(conn: &mut AsyncPgConnection, id: Uuid) -> String {
    use diesel_async::RunQueryDsl;
    #[derive(diesel::QueryableByName)]
    struct S {
        #[diesel(sql_type = diesel::sql_types::Text)]
        state: String,
    }
    diesel::sql_query("SELECT state FROM harvest_task_queue WHERE id=$1")
        .bind::<diesel::sql_types::Uuid, _>(id)
        .get_result::<S>(conn)
        .await
        .expect("state")
        .state
}

async fn scheduled_at(conn: &mut AsyncPgConnection, id: Uuid) -> jiff::Timestamp {
    use diesel_async::RunQueryDsl;
    #[derive(diesel::QueryableByName)]
    struct S {
        #[diesel(sql_type = diesel::sql_types::Timestamptz)]
        #[diesel(deserialize_as = autumn_harvest::time::sql::SqlTimestamp)]
        scheduled_at: jiff::Timestamp,
    }
    diesel::sql_query("SELECT scheduled_at FROM harvest_task_queue WHERE id=$1")
        .bind::<diesel::sql_types::Uuid, _>(id)
        .get_result::<S>(conn)
        .await
        .expect("scheduled_at")
        .scheduled_at
}

/// Backdate a task's `scheduled_at` so it looks like it has been waiting.
async fn backdate_scheduled_at(conn: &mut AsyncPgConnection, id: Uuid, secs: i64) {
    use diesel_async::RunQueryDsl;
    // `created_at` moves with `scheduled_at`, because a real row has no other
    // shape. `crate::queue::enqueue` sets
    // `created_at = NOW(), scheduled_at = NOW() + delay`. So a task *due* for N
    // seconds was *created* at least N seconds ago. Backdating `scheduled_at`
    // alone would fabricate a row that claims to have been waiting since before
    // it existed. That was invisible while the resume partition keyed on
    // `transaction_timestamp()`. Now the split is `created_at` vs `paused_at`
    // (issue #619), so `created_at` decides the row's side. A backdated
    // `scheduled_at` alone would silently move a pre-pause backlog row onto the
    // late-arrival side.
    //
    // A row whose `created_at` is already `NULL` keeps it. One test builds that
    // legacy pre-`20260619000000` shape on purpose. The `IS NULL` arm of the
    // primary pass exists for it.
    diesel::sql_query(
        "UPDATE harvest_task_queue \
         SET scheduled_at = NOW() - ($2 || ' seconds')::interval, \
             created_at = CASE WHEN created_at IS NULL THEN NULL \
                               ELSE NOW() - ($2 || ' seconds')::interval END \
         WHERE id = $1",
    )
    .bind::<diesel::sql_types::Uuid, _>(id)
    .bind::<diesel::sql_types::Text, _>(secs.to_string())
    .execute(conn)
    .await
    .expect("backdate");
}

/// Read a pause's `paused_at`, so a hand-driven resume binds exactly what
/// `resume_queue` binds.
async fn paused_at_of(conn: &mut AsyncPgConnection, queue: &str) -> jiff::Timestamp {
    use diesel_async::RunQueryDsl;
    #[derive(diesel::QueryableByName)]
    struct P {
        #[diesel(sql_type = diesel::sql_types::Timestamptz)]
        #[diesel(deserialize_as = autumn_harvest::time::sql::SqlTimestamp)]
        paused_at: jiff::Timestamp,
    }
    diesel::sql_query("SELECT paused_at FROM harvest_queue_pauses WHERE queue_name = $1")
        .bind::<diesel::sql_types::Text, _>(queue)
        .get_result::<P>(conn)
        .await
        .expect("paused_at")
        .paused_at
}

/// Backdate a pause's `paused_at` so a resume computes a non-trivial span.
async fn backdate_paused_at(conn: &mut AsyncPgConnection, queue: &str, secs: i64) {
    use diesel_async::RunQueryDsl;
    diesel::sql_query(
        "UPDATE harvest_queue_pauses SET paused_at = NOW() - ($2 || ' seconds')::interval \
         WHERE queue_name = $1",
    )
    .bind::<diesel::sql_types::Text, _>(queue)
    .bind::<diesel::sql_types::Text, _>(secs.to_string())
    .execute(conn)
    .await
    .expect("backdate pause");
}

async fn claim_one(conn: &mut AsyncPgConnection, queue: &str) -> Option<Uuid> {
    claim_task(conn, &[queue.to_string()], "w1", "", None, &[], &[])
        .await
        .expect("claim")
        .map(|t| t.id)
}

// ── Pure (no-DB) unit tests ───────────────────────────────────────────────────

/// AC2 — the claim predicate excludes every paused queue, so a paused queue is
/// skipped by *every* worker with no cache and no boot-ordering race.
///
/// The claim path pre-filters `harvest_queue_pauses` once into a small array
/// (`paused_queues`). It does not embed `QUEUE_PAUSE_CLAIM_PREDICATE` verbatim.
/// That correlated form re-probed the pause table once per *candidate row*, not
/// once per claim (docs/performance.md). The DB-backed
/// `claim_query_excludes_paused_queues_end_to_end` below proves the two forms
/// equivalent.
#[test]
fn claim_query_contains_the_queue_pause_anti_join() {
    let sql = queue::claim_task_query();
    assert!(
        sql.contains("harvest_queue_pauses"),
        "claim_task must reference the pause table; got:\n{sql}"
    );
    assert!(
        sql.contains("paused_queues AS MATERIALIZED"),
        "claim_task must pre-filter the pause table once, not per row; got:\n{sql}"
    );
    assert!(
        sql.contains("NOT (harvest_task_queue.queue_name = ANY(paused_queues.names))"),
        "claim_task must exclude a queue present in the pre-filtered pause \
         array; got:\n{sql}"
    );
    // `oldest_pending_ages` and `claimable_pending_demand_by_queue` still embed
    // `QUEUE_PAUSE_CLAIM_PREDICATE` verbatim.
    // `claim_mirror_queries_contain_the_queue_pause_anti_join` below asserts that.
    // `claim_task` is the one deliberate, evidence-backed exception.
}

/// The two queries that document "mirrors every claim-time gate" must mirror
/// this one too, or a deliberately-paused backlog drives false capacity alerts.
#[test]
fn claim_mirror_queries_contain_the_queue_pause_anti_join() {
    for (name, sql) in [
        ("oldest_pending_ages", queue::oldest_pending_ages_query()),
        (
            "claimable_pending_demand_by_queue",
            &queue::claimable_pending_demand_query(),
        ),
    ] {
        assert!(
            sql.contains("harvest_queue_pauses"),
            "{name} must mirror the claim-time queue-pause gate; got:\n{sql}"
        );
    }
}

/// AC4 — a task held by a queue pause is not schedule-to-start timed out.
#[test]
fn schedule_to_start_scan_excludes_paused_queues() {
    let sql = timeout::schedule_to_start_timeout_query();
    assert!(
        sql.contains("harvest_queue_pauses"),
        "schedule_to_start scan must skip tasks on a paused queue; got:\n{sql}"
    );
}

/// The out-of-scope decision, pinned: `schedule_to_close` keeps ticking during a
/// queue pause (a pause does NOT extend an absolute SLA deadline).
#[test]
fn schedule_to_close_scan_does_not_exclude_paused_queues() {
    let sql = timeout::schedule_to_close_timeout_query();
    assert!(
        !sql.contains("harvest_queue_pauses"),
        "issue #619 keeps schedule_to_close ticking during a queue pause"
    );
}

/// AC4 truth table — only the *relative* schedule-to-start timer is suspended.
#[test]
fn queue_pause_suppresses_only_schedule_to_start() {
    assert!(queue_pause::queue_pause_suppresses_timeout(
        &TimeoutReason::ScheduleToStart,
        true
    ));
    assert!(!queue_pause::queue_pause_suppresses_timeout(
        &TimeoutReason::ScheduleToClose,
        true
    ));
    assert!(!queue_pause::queue_pause_suppresses_timeout(
        &TimeoutReason::Heartbeat,
        true
    ));
    assert!(!queue_pause::queue_pause_suppresses_timeout(
        &TimeoutReason::StartToClose,
        true
    ));
    // Not paused: never suppressed.
    for reason in [
        TimeoutReason::ScheduleToStart,
        TimeoutReason::ScheduleToClose,
        TimeoutReason::Heartbeat,
        TimeoutReason::StartToClose,
    ] {
        assert!(!queue_pause::queue_pause_suppresses_timeout(&reason, false));
    }
}

/// Queue names are free-form TEXT everywhere else, but the pause table's PK
/// must be bounded and non-blank so an operator typo cannot wedge the row.
#[test]
fn queue_name_validation_rejects_blank_and_oversized() {
    assert!(queue_pause::validate_queue_name("payments").is_ok());
    assert!(queue_pause::validate_queue_name("").is_err());
    assert!(queue_pause::validate_queue_name("   ").is_err());
    assert!(queue_pause::validate_queue_name(&"q".repeat(MAX_QUEUE_NAME_LEN)).is_ok());
    assert!(queue_pause::validate_queue_name(&"q".repeat(MAX_QUEUE_NAME_LEN + 1)).is_err());
    // Surrounding whitespace is rejected, never trimmed -- see
    // `a_padded_queue_name_is_rejected_not_silently_retargeted`.
    assert!(queue_pause::validate_queue_name("payments ").is_err());
    assert!(queue_pause::validate_queue_name(" payments").is_err());
}

/// The resume shift must never push a held task's `scheduled_at` past the thaw
/// instant.
///
/// A thawed task would then be *un*claimable, the inverse of AC5.
///
/// The clock is `clock_timestamp()`, not `NOW()`. `NOW()` is frozen at
/// transaction start, before the advisory-lock wait and the bulk update. So it
/// charges the resume's own runtime to every held task.
/// `resume_credits_the_time_the_resume_itself_spends_waiting` is the
/// behavioural proof. The query's own doc comment gives the full rationale.
#[test]
fn resume_shift_query_never_pushes_scheduled_at_past_now() {
    let sql = queue_pause::resume_shift_scheduled_at_query();
    assert!(sql.contains("GREATEST"), "expected the held-span formula");
    assert!(
        sql.contains("scheduled_at <= clock_timestamp()"),
        "only rows that are actually due may be shifted, measured against the \
         live clock; got:\n{sql}"
    );
    let (set_clause, _) = sql.split_once(" WHERE ").expect("UPDATE ... WHERE");
    assert!(
        !set_clause.contains("NOW()") && !set_clause.contains("transaction_timestamp()"),
        "the frozen transaction clock omits the resume's own runtime from the \
         credit; it may appear only in the created_at partition predicate; got:\n{sql}"
    );
    assert!(
        sql.contains("'PENDING'"),
        "the shift must not touch RUNNING rows"
    );
}

// ── DB integration tests ──────────────────────────────────────────────────────

/// AC2 + AC3 — while paused, no worker claims a new task and the task stays
/// PENDING. AC5 — resuming makes it immediately claimable again.
#[tokio::test]
async fn pause_holds_dispatch_and_resume_releases_it() {
    let (mut conn, _c) = setup_db().await;
    let q = unique_queue("hold");
    let task = enqueue_activity(&mut conn, &q, None).await;

    // Claimable before the pause.
    assert_eq!(claim_one(&mut conn, &q).await, Some(task));
    // Put it back so the pause has something to hold.
    queue::requeue_for_retry(&mut conn, task, jiff::SignedDuration::ZERO, "reset")
        .await
        .expect("requeue");
    assert_eq!(task_state(&mut conn, task).await, "PENDING");

    let outcome = queue_pause::pause_queue(&mut conn, &q, "stripe outage", "alice", None)
        .await
        .expect("pause");
    assert!(outcome.newly_paused);
    assert_eq!(outcome.held_task_count, 1);

    assert_eq!(
        claim_one(&mut conn, &q).await,
        None,
        "AC2: no worker may claim a new task from a paused queue"
    );
    assert_eq!(
        task_state(&mut conn, task).await,
        "PENDING",
        "AC3: a held task is never failed"
    );

    let resumed = queue_pause::resume_queue(&mut conn, &q, "alice")
        .await
        .expect("resume");
    assert!(resumed.newly_resumed);

    assert_eq!(
        claim_one(&mut conn, &q).await,
        Some(task),
        "AC5: held tasks are immediately claimable after resume"
    );
}

/// A queue hold holds the workflow tasks of the queue too. The claim gate has
/// no task-type guard, so no worker takes the next decision of a run on a
/// held queue. A workflow task on another queue is still claimed. The `SQLite`
/// twin is `a_queue_pause_holds_the_decision_cycles_of_its_runs`.
#[tokio::test]
async fn a_queue_pause_holds_the_workflow_tasks_of_the_queue() {
    let (mut conn, _c) = setup_db().await;
    let held_q = unique_queue("wf-held");
    let live_q = unique_queue("wf-live");
    let held = enqueue_workflow_task(&mut conn, &held_q).await;
    let live = enqueue_workflow_task(&mut conn, &live_q).await;

    let outcome = queue_pause::pause_queue(&mut conn, &held_q, "decider outage", "alice", None)
        .await
        .expect("pause");
    assert_eq!(
        outcome.held_task_count, 1,
        "the workflow task counts as held"
    );

    assert_eq!(
        claim_one(&mut conn, &held_q).await,
        None,
        "no worker takes a workflow task of a held queue"
    );
    assert_eq!(task_state(&mut conn, held).await, "PENDING");
    assert_eq!(
        claim_one(&mut conn, &live_q).await,
        Some(live),
        "a workflow task of another queue is not held"
    );

    let resumed = queue_pause::resume_queue(&mut conn, &held_q, "alice")
        .await
        .expect("resume");
    assert_eq!(
        resumed.released_task_count, 1,
        "the resume counts the released workflow task"
    );
    assert_eq!(
        claim_one(&mut conn, &held_q).await,
        Some(held),
        "the resume releases the workflow task"
    );
}

/// A hold of the workflow queue of a run holds only the rows of that queue.
/// An activity task of the run on another queue is still claimed. The
/// `SQLite` twin is `a_queue_hold_runs_the_activity_tasks_of_another_queue`.
#[tokio::test]
async fn a_queue_pause_does_not_hold_the_activity_tasks_of_another_queue() {
    let (mut conn, _c) = setup_db().await;
    let workflow_q = unique_queue("wf-held");
    let activity_q = unique_queue("act-live");
    let decision = enqueue_workflow_task(&mut conn, &workflow_q).await;
    let exec_id = execution_of(&mut conn, decision).await;
    let mut params = EnqueueParams::new(&activity_q, TaskType::Activity, serde_json::json!({}));
    params.workflow_exec_id = Some(exec_id);
    params.activity_name = Some("noop".to_string());
    params.activity_id = Some(Uuid::new_v4());
    params.schedule_to_start = Some(jiff::SignedDuration::from_secs(3));
    let activity = queue::enqueue(&mut conn, &params).await.expect("enqueue");

    queue_pause::pause_queue(&mut conn, &workflow_q, "decider outage", "alice", None)
        .await
        .expect("pause");
    assert_eq!(claim_one(&mut conn, &workflow_q).await, None);
    assert_eq!(
        claim_one(&mut conn, &activity_q).await,
        Some(activity),
        "an activity task of another queue is not held"
    );
}

/// Ledger perf pass (issue #619 follow-up). `claim_task`'s `$2` array can name
/// several queues in one call, since a worker usually polls more than one. The
/// pre-filtered `paused_queues` CTE derives its exclusion set from that array.
/// No other test here claims with more than one queue name at once. So a bug in
/// that membership check would go unnoticed. It could leak a paused queue, or
/// exclude an *unpaused* queue in the same call.
///
/// The claim-query rewrite's doc comment points to this DB-backed equivalence
/// proof. One of three polled queues is paused. Every task on it is skipped,
/// and every task on the other two is claimed. A correlated `NOT EXISTS` gives
/// exactly that set.
#[tokio::test]
async fn claim_query_excludes_paused_queues_end_to_end() {
    let (mut conn, _c) = setup_db().await;
    let paused_q = unique_queue("multi-paused");
    let live_q_a = unique_queue("multi-live-a");
    let live_q_b = unique_queue("multi-live-b");
    let queues = vec![paused_q.clone(), live_q_a.clone(), live_q_b.clone()];

    // Two tasks on the queue that will be paused, one on each live queue. A bug
    // in either direction then shows as a wrong total or a wrong split.
    let held_1 = enqueue_activity(&mut conn, &paused_q, None).await;
    let held_2 = enqueue_activity(&mut conn, &paused_q, None).await;
    let live_a = enqueue_activity(&mut conn, &live_q_a, None).await;
    let live_b = enqueue_activity(&mut conn, &live_q_b, None).await;

    queue_pause::pause_queue(
        &mut conn,
        &paused_q,
        "ledger-multi-queue-test",
        "alice",
        None,
    )
    .await
    .expect("pause");

    let mut claimed: Vec<Uuid> = Vec::new();
    while let Some(t) = claim_task(&mut conn, &queues, "w1", "", None, &[], &[])
        .await
        .expect("claim")
    {
        claimed.push(t.id);
    }
    claimed.sort();
    let mut expected = vec![live_a, live_b];
    expected.sort();
    assert_eq!(
        claimed, expected,
        "a multi-queue claim with one paused queue must claim exactly the \
         live queues' tasks -- the paused queue's tasks must never appear, \
         and the live queues' tasks must never be excluded by accident"
    );
    assert_eq!(task_state(&mut conn, held_1).await, "PENDING");
    assert_eq!(task_state(&mut conn, held_2).await, "PENDING");

    // Resuming makes the held pair claimable, and nothing else changes.
    queue_pause::resume_queue(&mut conn, &paused_q, "alice")
        .await
        .expect("resume");
    let mut resumed_claims: Vec<Uuid> = Vec::new();
    while let Some(t) = claim_task(&mut conn, &queues, "w1", "", None, &[], &[])
        .await
        .expect("claim")
    {
        resumed_claims.push(t.id);
    }
    resumed_claims.sort();
    let mut expected_resumed = vec![held_1, held_2];
    expected_resumed.sort();
    assert_eq!(resumed_claims, expected_resumed);
}

/// AC2 — a pause holds *dispatch*; a task already RUNNING when the pause lands
/// finishes naturally and is never aborted.
#[tokio::test]
async fn pause_does_not_abort_in_flight_tasks() {
    let (mut conn, _c) = setup_db().await;
    let q = unique_queue("inflight");
    let task = enqueue_activity(&mut conn, &q, None).await;
    assert_eq!(claim_one(&mut conn, &q).await, Some(task));
    assert_eq!(task_state(&mut conn, task).await, "RUNNING");

    queue_pause::pause_queue(&mut conn, &q, "outage", "alice", None)
        .await
        .expect("pause");

    assert_eq!(
        task_state(&mut conn, task).await,
        "RUNNING",
        "AC2: in-flight work is untouched by a pause"
    );
    // ... and it can still complete normally.
    // `claim_one` claims as `w1`. A first claim has attempt 1.
    queue::complete_task(
        &mut conn,
        &TaskClaim::new(task, "w1", 1),
        serde_json::json!({}),
    )
    .await
    .expect("complete");
    assert_eq!(task_state(&mut conn, task).await, "COMPLETED");
}

/// AC4 — a task held past its `schedule_to_start` is NOT timed out while its
/// queue is paused, nor retroactively when the queue resumes.
#[tokio::test]
async fn schedule_to_start_is_suspended_while_paused_and_after_resume() {
    let (mut conn, _c) = setup_db().await;
    let q = unique_queue("sts");
    let task = enqueue_activity(&mut conn, &q, Some(jiff::SignedDuration::from_secs(30))).await;

    queue_pause::pause_queue(&mut conn, &q, "warehouse down", "alice", None)
        .await
        .expect("pause");

    // A long hold: the task became due 10 minutes ago, and the pause began 10
    // minutes ago. That is well past the 30s schedule_to_start.
    backdate_scheduled_at(&mut conn, task, 600).await;
    backdate_paused_at(&mut conn, &q, 600).await;

    let timed_out = timeout::find_timed_out_tasks(&mut conn)
        .await
        .expect("scan")
        .into_iter()
        .filter(|(t, r)| t.id == task && matches!(r, TimeoutReason::ScheduleToStart))
        .count();
    assert_eq!(
        timed_out, 0,
        "AC4: a task held by a queue pause must not be schedule-to-start timed out"
    );

    queue_pause::resume_queue(&mut conn, &q, "alice")
        .await
        .expect("resume");

    let timed_out_after = timeout::find_timed_out_tasks(&mut conn)
        .await
        .expect("scan")
        .into_iter()
        .filter(|(t, r)| t.id == task && matches!(r, TimeoutReason::ScheduleToStart))
        .count();
    assert_eq!(
        timed_out_after, 0,
        "AC5: resuming must not retroactively time out the whole held backlog"
    );
    assert_eq!(task_state(&mut conn, task).await, "PENDING");
    assert_eq!(
        claim_one(&mut conn, &q).await,
        Some(task),
        "AC5: and the thawed task is immediately claimable"
    );
}

/// A queue pause suspends the start budget only. A held task past its start
/// and total deadlines times out with `ScheduleToClose`, never with
/// `ScheduleToStart`. The SQLite publish and inline claim record the same type.
#[tokio::test]
async fn a_held_task_past_both_deadlines_times_out_with_schedule_to_close() {
    use diesel_async::RunQueryDsl;
    let (mut conn, _c) = setup_db().await;
    let q = unique_queue("both");
    let task = enqueue_activity(&mut conn, &q, Some(jiff::SignedDuration::from_secs(1))).await;

    queue_pause::pause_queue(&mut conn, &q, "warehouse down", "alice", None)
        .await
        .expect("pause");
    backdate_scheduled_at(&mut conn, task, 600).await;
    backdate_paused_at(&mut conn, &q, 600).await;
    diesel::sql_query(
        "UPDATE harvest_task_queue \
         SET schedule_to_close_at = NOW() - INTERVAL '1 second' WHERE id = $1",
    )
    .bind::<diesel::sql_types::Uuid, _>(task)
    .execute(&mut conn)
    .await
    .expect("backdate the total deadline");

    let reasons: Vec<TimeoutReason> = timeout::find_timed_out_tasks(&mut conn)
        .await
        .expect("scan")
        .into_iter()
        .filter(|(t, _)| t.id == task)
        .map(|(_, reason)| reason)
        .collect();
    assert_eq!(
        reasons,
        [TimeoutReason::ScheduleToClose],
        "a held task times out on its total deadline only"
    );
}

/// The resume shift credits held time back to `scheduled_at` without ever
/// pushing it into the future, and preserves pre-pause waiting.
#[tokio::test]
async fn resume_shifts_scheduled_at_by_held_time_only() {
    let (mut conn, _c) = setup_db().await;
    let q = unique_queue("shift");
    // Waited 100s before the pause, then held for 600s.
    let task = enqueue_activity(&mut conn, &q, None).await;
    queue_pause::pause_queue(&mut conn, &q, "outage", "alice", None)
        .await
        .expect("pause");
    backdate_scheduled_at(&mut conn, task, 700).await;
    backdate_paused_at(&mut conn, &q, 600).await;

    let before = scheduled_at(&mut conn, task).await;
    queue_pause::resume_queue(&mut conn, &q, "alice")
        .await
        .expect("resume");
    let after = scheduled_at(&mut conn, task).await;

    let shift = (after - before).as_secs();
    assert!(
        (595..=605).contains(&shift),
        "expected ~600s of held time credited back, got {shift}s"
    );
    let age_now = (jiff::Timestamp::now() - after).as_secs();
    assert!(
        (95..=115).contains(&age_now),
        "pre-pause waiting must be preserved (~100s), got {age_now}s"
    );
    assert!(
        after <= jiff::Timestamp::now(),
        "AC5: the shift must never push a held task into the future"
    );
}

/// The resume's **own** runtime must be credited too, not just the pause span.
///
/// `NOW()` is `transaction_timestamp()`. It is frozen before `resume_queue`
/// waits on the advisory lock, deletes the pause row and runs the bulk shift.
/// The hold stays in force until that transaction commits. With `NOW()`, each
/// second the resume spends is charged to the task. A backlog whose
/// `schedule_to_start` is shorter than the resume's runtime then times out as
/// the queue thaws. The thaw itself breaks the AC3/AC4 promise ("never failed
/// *solely because* of the pause").
///
/// The test injects the delay as production produces it. It holds the same
/// advisory lock that `resume_queue` takes and does not patch a timestamp. So
/// it exercises the real contended path.
#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn resume_credits_the_time_the_resume_itself_spends_waiting() {
    const LOCK_HOLD_SECS: u64 = 3;

    let (url, _c) = setup_db_url().await;
    let mut conn = connect(&url).await;
    conn.batch_execute("DELETE FROM harvest_queue_pauses")
        .await
        .expect("scrub pauses");

    let q = unique_queue("thawclock");
    let task = enqueue_activity(&mut conn, &q, None).await;
    queue_pause::pause_queue(&mut conn, &q, "outage", "alice", None)
        .await
        .expect("pause");
    // Genuinely waited 100s before the pause, then held 600s.
    backdate_scheduled_at(&mut conn, task, 700).await;
    backdate_paused_at(&mut conn, &q, 600).await;

    // Hold the advisory lock `resume_queue` needs, so the resume blocks on it
    // for a wall-clock span the frozen transaction clock cannot see.
    let holder_url = url.clone();
    let holder_queue = q.clone();
    let holder = tokio::spawn(async move {
        let mut holder = connect(&holder_url).await;
        let (k1, k2) = autumn_harvest::queue_pause::queue_lock_keys(&holder_queue);
        holder
            .batch_execute(&format!("BEGIN; SELECT pg_advisory_xact_lock({k1}, {k2})"))
            .await
            .expect("take advisory lock");
        tokio::time::sleep(std::time::Duration::from_secs(LOCK_HOLD_SECS)).await;
        holder.batch_execute("COMMIT").await.expect("release lock");
    });

    // Give the holder a moment to actually acquire the lock before resuming.
    tokio::time::sleep(std::time::Duration::from_millis(500)).await;

    let mut resumer = connect(&url).await;
    let started = std::time::Instant::now();
    queue_pause::resume_queue(&mut resumer, &q, "alice")
        .await
        .expect("resume");
    let resume_wall = started.elapsed();
    holder.await.expect("holder task");

    let after = scheduled_at(&mut conn, task).await;
    let apparent_wait = (jiff::Timestamp::now() - after).as_secs();

    // The task genuinely waited ~100s pre-pause. The frozen-clock bug adds the
    // resume's own runtime to that. So the tolerance must be strictly SMALLER
    // than the injected delay, or the test cannot tell fixed from broken. Prove
    // that first. A slow runner then fails clearly and does not silently stop
    // falsifying anything.
    const TOLERANCE_SECS: i64 = 1;
    let charged = resume_wall.as_secs_f64();
    assert!(
        charged > TOLERANCE_SECS as f64 + 0.5,
        "the resume must block long enough to exceed the {TOLERANCE_SECS}s \
         assertion tolerance, or this test cannot falsify the frozen-clock \
         behaviour; the resume took only {resume_wall:?}"
    );

    assert!(
        (100 - TOLERANCE_SECS..=100 + TOLERANCE_SECS).contains(&apparent_wait),
        "the resume's own {charged:.1}s must not be charged to the task: apparent \
         wait {apparent_wait}s, but the genuine pre-pause wait was ~100s (with a \
         frozen NOW() this reads ~{:.0}s)",
        100.0 + charged
    );
    assert!(
        after <= jiff::Timestamp::now(),
        "AC5: the shift must never push a held task into the future"
    );
}

/// Issue #619: a task enqueued *during* the resume is still held. The pause
/// row's `DELETE` is uncommitted, so a concurrent claimer's snapshot still sees
/// the hold and skips the queue. The task lands after the primary shift's
/// snapshot, so that statement never sees it. Without the late-arrivals pass,
/// it thaws with its full wait uncredited. The `schedule_to_start` scanner can
/// then kill it for time it spent held (AC3/AC4).
///
/// Driven by hand because the window exists only *inside* `resume_queue`'s
/// transaction, between its two statements: no end-to-end call can produce it.
/// The statements, their order and their binds are exactly what `resume_queue`
/// issues, so this tests the real composition rather than a paraphrase.
#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn resume_credits_a_task_enqueued_between_the_two_shift_passes() {
    use diesel_async::RunQueryDsl;

    let (url, _c) = setup_db_url().await;
    let mut conn = connect(&url).await;
    conn.batch_execute("DELETE FROM harvest_queue_pauses")
        .await
        .expect("scrub pauses");

    let q = unique_queue("latearrival");
    let early = enqueue_activity(&mut conn, &q, None).await;
    queue_pause::pause_queue(&mut conn, &q, "outage", "alice", None)
        .await
        .expect("pause");
    // Pre-existing backlog: genuinely waited 100s before the pause, held 600s.
    backdate_scheduled_at(&mut conn, early, 700).await;
    backdate_paused_at(&mut conn, &q, 600).await;
    let paused_at = paused_at_of(&mut conn, &q).await;

    // Open resume_queue's transaction by hand: advisory lock, then release the
    // hold. The DELETE stays uncommitted for the rest of this test.
    let mut resumer = connect(&url).await;
    let (k1, k2) = autumn_harvest::queue_pause::queue_lock_keys(&q);
    resumer
        .batch_execute(&format!(
            "BEGIN; SELECT pg_advisory_xact_lock({k1}, {k2}); \
             DELETE FROM harvest_queue_pauses WHERE queue_name = '{q}'"
        ))
        .await
        .expect("begin, lock, release the hold");

    // Pass 1 — the primary shift.
    let primary_ids: Vec<ShiftedTaskIdRow> =
        diesel::sql_query(queue_pause::resume_shift_scheduled_at_query())
            .bind::<diesel::sql_types::Text, _>(&q)
            .bind::<diesel::sql_types::Timestamptz, _>(paused_at.to_diesel())
            .load(&mut resumer)
            .await
            .expect("primary shift");
    let primary = primary_ids.len();
    let shifted_ids: Vec<Uuid> = primary_ids.into_iter().map(|r| r.id).collect();

    // ── THE WINDOW ──────────────────────────────────────────────────────────
    let late = enqueue_activity(&mut conn, &q, None).await;
    backdate_scheduled_at(&mut conn, late, 100).await;
    assert_eq!(
        claim_one(&mut conn, &q).await,
        None,
        "the hold is still in force mid-resume: its DELETE has not committed, so \
         a task enqueued now is genuinely held and owed a credit"
    );
    // Prove the primary pass genuinely missed it, so the pass-2 assertion below
    // cannot be vacuous.
    let before_pass2 = (jiff::Timestamp::now() - scheduled_at(&mut conn, late).await).as_secs();
    assert!(
        (99..=101).contains(&before_pass2),
        "the primary shift cannot see a row enqueued after its snapshot; if this \
         already read ~0s the second pass would be untested. apparent wait \
         {before_pass2}s"
    );

    // Pass 2 — the late-arrivals credit. It covers every due row the primary
    // pass did *not* shift, excluded by id rather than by predicate.
    let late_shifted = diesel::sql_query(queue_pause::resume_shift_late_arrivals_query())
        .bind::<diesel::sql_types::Text, _>(&q)
        .bind::<diesel::sql_types::Timestamptz, _>(paused_at.to_diesel())
        .bind::<diesel::sql_types::Array<diesel::sql_types::Uuid>, _>(&shifted_ids)
        .execute(&mut resumer)
        .await
        .expect("late-arrivals shift");
    resumer
        .batch_execute("COMMIT")
        .await
        .expect("commit resume");

    // The passes partition: exactly one row each, never both on one row.
    assert_eq!(
        primary, 1,
        "the pre-existing backlog is the primary pass's row"
    );
    assert_eq!(
        late_shifted, 1,
        "the task enqueued mid-resume must be credited by the second pass"
    );

    let late_wait = (jiff::Timestamp::now() - scheduled_at(&mut conn, late).await).as_secs();
    assert!(
        (0..=1).contains(&late_wait),
        "a task enqueued during the thaw was held from the moment it became due, \
         so it accrues no wait; apparent wait {late_wait}s (uncredited it reads \
         ~{before_pass2}s)"
    );

    // ...and the pre-pause wait the primary pass preserved is untouched by it.
    let early_wait = (jiff::Timestamp::now() - scheduled_at(&mut conn, early).await).as_secs();
    assert!(
        (99..=101).contains(&early_wait),
        "the second pass must not re-shift the pre-existing backlog (its relative \
         += credit is not idempotent): apparent wait {early_wait}s, expected the \
         genuine ~100s pre-pause wait"
    );

    assert_eq!(
        claim_one(&mut conn, &q).await,
        Some(early),
        "AC5: after the thaw the longest-waiting task is claimable again"
    );
}

/// Issue #619 — values that are **fixed on the row** must decide the partition
/// between the two resume passes. When a statement happens to *see* the row
/// must not decide it.
///
/// An earlier revision split on `created_at < transaction_timestamp()`
/// ("existed when this resume began"). But `created_at` records when the
/// enqueuing `INSERT` *executed*. Visibility depends on when that transaction
/// **committed**, and the two can straddle the resume. Take a row inserted
/// *before* the resume began but committed *after* pass 1 took its snapshot.
/// It satisfied neither predicate. Pass 1 could not see it, and its own
/// `created_at` test excluded it from pass 2. It thawed with its entire held
/// wait uncredited. The schedule-to-start scanner could fail it as the queue
/// came back. The shift exists to prevent exactly that AC3/AC4 failure.
///
/// The test holds the enqueuing transaction open across pass 1. Only that
/// separates insert time from commit time. This row differs from the one in
/// `resume_credits_a_task_enqueued_between_the_two_shift_passes`. That one is
/// inserted **and** committed inside the window. Its `created_at` follows the
/// resume's transaction start, so the old predicate caught it too. Only an
/// insert-before / commit-after row distinguishes the two designs.
#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn resume_credits_a_task_committed_late_but_inserted_before_the_resume() {
    use diesel_async::RunQueryDsl;

    let (url, _c) = setup_db_url().await;
    let mut conn = connect(&url).await;
    conn.batch_execute("DELETE FROM harvest_queue_pauses")
        .await
        .expect("scrub pauses");

    let q = unique_queue("latecommit");
    let early = enqueue_activity(&mut conn, &q, None).await;
    queue_pause::pause_queue(&mut conn, &q, "outage", "alice", None)
        .await
        .expect("pause");
    backdate_scheduled_at(&mut conn, early, 700).await;
    backdate_paused_at(&mut conn, &q, 600).await;
    let paused_at = paused_at_of(&mut conn, &q).await;

    // Enqueue on a connection whose transaction stays open. The row's INSERT,
    // and so its `created_at`, happens now. Nothing else can see the row until
    // this transaction commits, several statements later.
    let mut inserter = connect(&url).await;
    inserter.batch_execute("BEGIN").await.expect("begin insert");
    let straddler = enqueue_activity(&mut inserter, &q, None).await;
    // Give it a visible pre-credit wait so an uncredited outcome is detectable.
    backdate_scheduled_at(&mut inserter, straddler, 100).await;

    // Open the resume's transaction strictly after the straddler's INSERT. Then
    // `transaction_timestamp() > straddler.created_at`. The old predicate would
    // put it on the primary side, where pass 1 cannot see it.
    let mut resumer = connect(&url).await;
    let (k1, k2) = autumn_harvest::queue_pause::queue_lock_keys(&q);
    resumer
        .batch_execute(&format!(
            "BEGIN; SELECT pg_advisory_xact_lock({k1}, {k2}); \
             DELETE FROM harvest_queue_pauses WHERE queue_name = '{q}'"
        ))
        .await
        .expect("begin, lock, release the hold");

    let primary_ids: Vec<ShiftedTaskIdRow> =
        diesel::sql_query(queue_pause::resume_shift_scheduled_at_query())
            .bind::<diesel::sql_types::Text, _>(&q)
            .bind::<diesel::sql_types::Timestamptz, _>(paused_at.to_diesel())
            .load(&mut resumer)
            .await
            .expect("primary shift");
    let shifted_ids: Vec<Uuid> = primary_ids.into_iter().map(|r| r.id).collect();
    assert_eq!(
        shifted_ids,
        vec![early],
        "pass 1 sees only the committed backlog; the straddler is still \
         uncommitted and invisible to it"
    );

    // The straddler becomes visible only now — after pass 1's snapshot.
    inserter
        .batch_execute("COMMIT")
        .await
        .expect("commit the straddling enqueue");

    let late_shifted = diesel::sql_query(queue_pause::resume_shift_late_arrivals_query())
        .bind::<diesel::sql_types::Text, _>(&q)
        .bind::<diesel::sql_types::Timestamptz, _>(paused_at.to_diesel())
        .bind::<diesel::sql_types::Array<diesel::sql_types::Uuid>, _>(&shifted_ids)
        .execute(&mut resumer)
        .await
        .expect("late-arrivals shift");
    resumer
        .batch_execute("COMMIT")
        .await
        .expect("commit resume");

    assert_eq!(
        late_shifted, 1,
        "a row inserted before the resume but committed after pass 1 is still \
         genuinely held, so pass 2 must own it; partitioning on \
         transaction_timestamp() drops it from both passes"
    );

    let wait = (jiff::Timestamp::now() - scheduled_at(&mut conn, straddler).await).as_secs();
    assert!(
        (0..=2).contains(&wait),
        "the straddling row must be credited for the time it spent held; \
         apparent wait {wait}s (uncredited it reads ~100s)"
    );

    // The committed backlog keeps the wait it genuinely accrued before the hold.
    let early_wait = (jiff::Timestamp::now() - scheduled_at(&mut conn, early).await).as_secs();
    assert!(
        (99..=101).contains(&early_wait),
        "the pre-pause wait must survive both passes: apparent wait {early_wait}s"
    );
}

/// The `created_at` partition between the two resume passes must be **total**.
/// `harvest_task_queue.created_at` is nullable. A `PENDING` row enqueued before
/// migration `20260619000000` has none. In SQL, a comparison against `NULL`
/// yields `NULL`, not `false`. So a bare `<` / `>=` split matches such a legacy
/// row in *neither* pass, and neither credits it. The pre-partition query had
/// no `created_at` predicate and shifted it, so that is a silent regression.
/// The row must land on the primary side. With no `created_at`, it was
/// certainly enqueued before this resume began.
#[tokio::test]
async fn resume_credits_a_legacy_task_with_no_created_at() {
    use diesel_async::RunQueryDsl;

    let (mut conn, _c) = setup_db().await;
    let q = unique_queue("legacycreated");
    let task = enqueue_activity(&mut conn, &q, None).await;
    // Simulate a row that predates the created_at column.
    diesel::sql_query("UPDATE harvest_task_queue SET created_at = NULL WHERE id = $1")
        .bind::<diesel::sql_types::Uuid, _>(task)
        .execute(&mut conn)
        .await
        .expect("null out created_at");

    queue_pause::pause_queue(&mut conn, &q, "outage", "alice", None)
        .await
        .expect("pause");
    // Genuinely waited 100s before the pause, then held 600s.
    backdate_scheduled_at(&mut conn, task, 700).await;
    backdate_paused_at(&mut conn, &q, 600).await;

    let resumed = queue_pause::resume_queue(&mut conn, &q, "alice")
        .await
        .expect("resume");
    assert_eq!(
        resumed.released_task_count, 1,
        "a legacy NULL-created_at row must be counted as released, not skipped by \
         both passes"
    );

    let wait = (jiff::Timestamp::now() - scheduled_at(&mut conn, task).await).as_secs();
    assert!(
        (99..=101).contains(&wait),
        "the legacy row must be credited the 600s it was held and keep its genuine \
         ~100s pre-pause wait; apparent wait {wait}s (uncredited it reads ~700s)"
    );
    assert_eq!(
        claim_one(&mut conn, &q).await,
        Some(task),
        "AC5: it is claimable again after the thaw"
    );
}

/// Issue #619 — a resume must **wake parked workers**, not just
/// make the backlog claimable and wait for the next poll tick.
///
/// A worker configured with `notification_database_url` parks in
/// `wait_for_notification(poll_interval)`. It re-polls only on a queue
/// notification or the timeout. The resume once made held rows claimable but
/// emitted nothing. LISTEN/NOTIFY fleets tune for a long `poll_interval`. On
/// such a fleet, the thawed backlog sat idle for up to a full interval after
/// the operator ended the outage. The dashboard showed the queue live, and
/// nothing moved.
///
/// The notify is emitted **inside the resume transaction**. Postgres queues
/// `NOTIFY` and delivers it at `COMMIT`. So listeners wake exactly when the hold
/// lifts. An earlier wake would still see the pause row and skip the queue. A
/// resume that rolls back wakes nobody.
///
/// Asserted through a real [`QueueListener`], the same type the worker's poll
/// loop uses. The payload assertion checks more than "something arrived". The
/// listener *parses* `NotifyPayload { task_id }`. The poll loop handles a parse
/// failure by sleeping a full interval. So a synthetic or nil id would be a lie,
/// and strictly worse than no notify. Requiring the real claimable task id pins
/// that.
#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn resume_notifies_parked_listeners_so_they_re_poll_immediately() {
    let (url, _c) = setup_db_url().await;
    let mut conn = connect(&url).await;
    let q = unique_queue("resumenotify");

    let task = enqueue_activity(&mut conn, &q, None).await;
    queue_pause::pause_queue(&mut conn, &q, "outage", "alice", None)
        .await
        .expect("pause");
    backdate_scheduled_at(&mut conn, task, 700).await;
    backdate_paused_at(&mut conn, &q, 600).await;

    let mut listener =
        autumn_harvest::notify::QueueListener::connect(&url, std::slice::from_ref(&q))
            .await
            .expect("listen on the paused queue");

    // Baseline: nothing is ringing the doorbell while the hold is in place, so a
    // wake after the resume cannot be attributed to unrelated traffic.
    let quiet = listener
        .wait_for_notification(std::time::Duration::from_millis(300))
        .await
        .expect("baseline wait");
    assert!(
        quiet.is_none(),
        "the paused queue must be silent before the resume, or this test cannot \
         attribute the wake below to the resume itself"
    );

    queue_pause::resume_queue(&mut conn, &q, "alice")
        .await
        .expect("resume");

    let woken = listener
        .wait_for_notification(std::time::Duration::from_secs(5))
        .await
        .expect("notification payload must parse")
        .expect(
            "a resume that releases held tasks must ring the queue doorbell; \
             without it a parked worker sleeps out its whole poll_interval \
             before noticing the thaw",
        );
    assert_eq!(
        woken.task_id, task,
        "the payload must name a genuinely claimable task: the listener parses \
         this field, and a synthetic or nil id would be a lie in a field typed \
         as a real task"
    );

    assert_eq!(
        claim_one(&mut conn, &q).await,
        Some(task),
        "AC5: the woken worker finds the task claimable"
    );
}

/// A task that became due *during* the pause accrues zero wait — its shifted
/// `scheduled_at` collapses to the resume instant.
#[tokio::test]
async fn resume_shift_collapses_mid_pause_arrivals_to_now() {
    let (mut conn, _c) = setup_db().await;
    let q = unique_queue("midpause");
    queue_pause::pause_queue(&mut conn, &q, "outage", "alice", None)
        .await
        .expect("pause");
    backdate_paused_at(&mut conn, &q, 600).await;
    // Enqueued mid-pause: due 60s ago, but the pause started 600s ago.
    let task = enqueue_activity(&mut conn, &q, None).await;
    backdate_scheduled_at(&mut conn, task, 60).await;

    queue_pause::resume_queue(&mut conn, &q, "alice")
        .await
        .expect("resume");

    let age = (jiff::Timestamp::now() - scheduled_at(&mut conn, task).await).as_secs();
    assert!(
        (0..=5).contains(&age),
        "a mid-pause arrival accrues no wait; got {age}s"
    );
}

/// A task scheduled for the *future* (a retry backoff) was never held, so its
/// backoff must not be extended by the pause.
#[tokio::test]
async fn resume_shift_leaves_future_scheduled_tasks_alone() {
    let (mut conn, _c) = setup_db().await;
    let q = unique_queue("future");
    let task = enqueue_activity(&mut conn, &q, None).await;
    use diesel_async::RunQueryDsl;
    diesel::sql_query(
        "UPDATE harvest_task_queue SET scheduled_at = NOW() + INTERVAL '300 seconds' WHERE id=$1",
    )
    .bind::<diesel::sql_types::Uuid, _>(task)
    .execute(&mut conn)
    .await
    .expect("future");
    let before = scheduled_at(&mut conn, task).await;

    queue_pause::pause_queue(&mut conn, &q, "outage", "alice", None)
        .await
        .expect("pause");
    backdate_paused_at(&mut conn, &q, 600).await;
    queue_pause::resume_queue(&mut conn, &q, "alice")
        .await
        .expect("resume");

    let after = scheduled_at(&mut conn, task).await;
    assert_eq!(
        before, after,
        "a not-yet-due task was never held, so its backoff must not shift"
    );
}

/// Pause/resume are idempotent operator actions (mirrors #504 terminate and
/// #609 resume): repeating either is a success no-op, not an error.
#[tokio::test]
async fn pause_and_resume_are_idempotent() {
    let (mut conn, _c) = setup_db().await;
    let q = unique_queue("idem");

    let first = queue_pause::pause_queue(&mut conn, &q, "outage", "alice", None)
        .await
        .expect("pause");
    assert!(first.newly_paused);
    let second = queue_pause::pause_queue(&mut conn, &q, "different reason", "bob", None)
        .await
        .expect("re-pause");
    assert!(!second.newly_paused, "re-pausing is a no-op");
    assert_eq!(
        second.reason, "outage",
        "the original pause provenance is preserved"
    );

    assert!(
        queue_pause::resume_queue(&mut conn, &q, "alice")
            .await
            .expect("resume")
            .newly_resumed
    );
    assert!(
        !queue_pause::resume_queue(&mut conn, &q, "alice")
            .await
            .expect("resume again")
            .newly_resumed,
        "resuming an unpaused queue is a success no-op"
    );
}

/// AC7 — the read surface lists every paused queue with `paused_at`, `reason`
/// and a held-task count, and a pause is scoped to exactly one queue.
#[tokio::test]
async fn list_paused_queues_reports_reason_and_held_count() {
    let (mut conn, _c) = setup_db().await;
    let paused = unique_queue("listed");
    let other = unique_queue("other");
    enqueue_activity(&mut conn, &paused, None).await;
    enqueue_activity(&mut conn, &paused, None).await;
    let untouched = enqueue_activity(&mut conn, &other, None).await;

    queue_pause::pause_queue(&mut conn, &paused, "sendgrid down", "alice", None)
        .await
        .expect("pause");

    let listed = queue_pause::list_paused_queues(&mut conn)
        .await
        .expect("list");
    let entry = listed
        .iter()
        .find(|e| e.queue_name == paused)
        .expect("paused queue is listed");
    assert_eq!(entry.reason, "sendgrid down");
    assert_eq!(entry.paused_by, "alice");
    assert_eq!(entry.held_task_count, 2);
    assert!(entry.paused_at <= jiff::Timestamp::now());
    assert!(
        !listed.iter().any(|e| e.queue_name == other),
        "a pause is scoped to exactly the named queue"
    );

    assert_eq!(
        claim_one(&mut conn, &other).await,
        Some(untouched),
        "an unpaused sibling queue keeps dispatching"
    );
}

/// The gauge sampler's source of truth: the set of currently-paused queues.
#[tokio::test]
async fn paused_queue_names_feeds_the_gauge() {
    let (mut conn, _c) = setup_db().await;
    let q = unique_queue("gauge");
    assert!(
        !queue_pause::paused_queue_names(&mut conn)
            .await
            .expect("names")
            .contains(&q)
    );
    queue_pause::pause_queue(&mut conn, &q, "outage", "alice", None)
        .await
        .expect("pause");
    assert!(
        queue_pause::paused_queue_names(&mut conn)
            .await
            .expect("names")
            .contains(&q)
    );
}

// ── AC9: no `WorkflowEvent` variant, replay byte-identical ────────────────────

/// AC9, the schema half: pausing a queue must add **no** `WorkflowEvent` variant.
///
/// The feature is queue metadata plus a claim-path anti-join. So
/// `queue_pause.rs` must never mention the event enum. That is the cheapest
/// proof. It fails loudly if a future change records a pause in history.
#[test]
fn queue_pause_module_never_touches_the_event_enum() {
    let src = include_str!("../../src/queue_pause.rs");
    // Strip doc comments: the module doc legitimately *discusses* the invariant
    // (`introduces no WorkflowEvent variant`), and that prose must not be
    // mistaken for a real reference.
    let code: String = src
        .lines()
        .filter(|l| !l.trim_start().starts_with("//"))
        .collect::<Vec<_>>()
        .join("\n");
    assert!(
        !code.contains("WorkflowEvent"),
        "queue_pause.rs must never construct or match a WorkflowEvent -- a pause \
         writes nothing to harvest_events (AC9)"
    );
    assert!(
        !code.contains("harvest_events"),
        "queue_pause.rs must never read or write harvest_events (AC9)"
    );
}

/// AC9, the history half: a pause/resume cycle around a task must leave the
/// owning execution's `harvest_events` **byte-identical**.
///
/// This assertion makes the "replay is unaffected" claim falsifiable. It
/// snapshots the raw event rows before the pause. It compares them byte for
/// byte after the resume. A future change that records a pause in history
/// fails here.
#[tokio::test]
async fn pause_and_resume_leave_the_event_history_byte_identical() {
    use diesel_async::RunQueryDsl;

    let (mut conn, _c) = setup_db().await;
    let q = unique_queue("replay");

    // Seed an execution with a real, non-empty history.
    let exec_id = insert_execution(&mut conn).await;
    diesel::sql_query(
        "INSERT INTO harvest_events (workflow_exec_id, event_id, event_type, event_data) VALUES \
         ($1, 1, 'WorkflowStarted', '{\"type\":\"WorkflowStarted\",\"data\":{\"input\":{}}}'::jsonb), \
         ($1, 2, 'ActivityScheduled', '{\"type\":\"ActivityScheduled\",\"data\":{\"name\":\"noop\"}}'::jsonb)",
    )
    .bind::<diesel::sql_types::Uuid, _>(exec_id)
    .execute(&mut conn)
    .await
    .expect("seed history");

    // A task on the queue we are about to freeze, owned by that execution.
    let mut params = EnqueueParams::new(&q, TaskType::Activity, serde_json::json!({}));
    params.workflow_exec_id = Some(exec_id);
    params.activity_name = Some("noop".to_string());
    params.activity_id = Some(Uuid::new_v4());
    queue::enqueue(&mut conn, &params).await.expect("enqueue");

    #[derive(diesel::QueryableByName, Debug, PartialEq, Eq)]
    struct EventRow {
        #[diesel(sql_type = diesel::sql_types::BigInt)]
        id: i64,
        #[diesel(sql_type = diesel::sql_types::Integer)]
        event_id: i32,
        #[diesel(sql_type = diesel::sql_types::Text)]
        event_type: String,
        #[diesel(sql_type = diesel::sql_types::Text)]
        event_data_text: String,
    }

    async fn snapshot(conn: &mut AsyncPgConnection, exec_id: Uuid) -> Vec<EventRow> {
        diesel::sql_query(
            "SELECT id, event_id, event_type, event_data::text AS event_data_text \
             FROM harvest_events WHERE workflow_exec_id = $1 ORDER BY event_id",
        )
        .bind::<diesel::sql_types::Uuid, _>(exec_id)
        .load::<EventRow>(conn)
        .await
        .expect("snapshot history")
    }

    let before = snapshot(&mut conn, exec_id).await;
    assert_eq!(before.len(), 2, "fixture should seed exactly two events");

    queue_pause::pause_queue(&mut conn, &q, "downstream outage", "alice", None)
        .await
        .expect("pause");
    let during = snapshot(&mut conn, exec_id).await;
    assert_eq!(
        before, during,
        "a pause must append NOTHING to harvest_events (AC9)"
    );

    queue_pause::resume_queue(&mut conn, &q, "alice")
        .await
        .expect("resume");
    let after = snapshot(&mut conn, exec_id).await;
    assert_eq!(
        before, after,
        "a pause/resume cycle must leave the event history byte-identical, so a \
         replay of an execution that touched a paused queue is indistinguishable \
         from one that never paused (AC9)"
    );
}

// ── Post-review hardening (correctness + AC-compliance review) ────────────────

/// A queue name carrying surrounding whitespace is **rejected**, never
/// silently retargeted at a different queue.
///
/// `EnqueueParams` stores `queue_name` verbatim, and the claim anti-join
/// matches on exact equality. So `"payments "` and `"payments"` are two
/// distinct, independently reachable queues. Both quieter options are a lie:
///
/// - Validating `name.trim()` while storing the **raw** string inserts a row
///   matching no task -- a reported hold on a queue that keeps dispatching.
/// - **Trimming** inserts a row for `"payments"`. Pausing `"payments "` would
///   hold a *different, valid* queue while the real one kept dispatching. The
///   API would still report success.
///
/// This test proves that the two names are distinct queues, so trimming would
/// conflate them. It also proves that the padded form is refused with a
/// `Config`-shaped error (a `400`) and holds no queue.
#[tokio::test]
async fn a_padded_queue_name_is_rejected_not_silently_retargeted() {
    let (mut conn, _c) = setup_db().await;
    let plain = unique_queue("trim");
    let padded_name = format!("{plain} ");

    // Two genuinely distinct queues -- one task each. `enqueue` stores the name
    // verbatim, so the trailing-space queue is real and independently claimable.
    for name in [plain.as_str(), padded_name.as_str()] {
        let params = EnqueueParams::new(name, TaskType::Activity, serde_json::json!({}));
        queue::enqueue(&mut conn, &params).await.expect("enqueue");
    }

    // Pausing the exact padded name is refused, not applied to `plain`.
    let err = queue_pause::pause_queue(&mut conn, &padded_name, "outage", "alice", None)
        .await
        .expect_err("a queue name with surrounding whitespace must be rejected");
    assert!(
        matches!(err, autumn_harvest::HarvestError::Config(_)),
        "must surface as a Config error (a 400), not a 500; got {err:?}"
    );
    assert!(
        err.to_string().contains("whitespace"),
        "the message must name the actual problem so an operator can fix the \
         typo mid-incident; got {err}"
    );

    // Crucially: the refusal did not silently hold the *other* queue.
    assert!(
        !queue_pause::is_queue_paused(&mut conn, &plain)
            .await
            .expect("is_paused"),
        "rejecting the padded name must never hold the trimmed queue -- that \
         would be the silent-retarget bug this rejection exists to prevent"
    );
    assert!(
        !queue_pause::is_queue_paused(&mut conn, &padded_name)
            .await
            .expect("is_paused"),
        "a rejected pause must leave no row at all"
    );

    // And the two names really are separate queues: holding `plain` leaves the
    // whitespace-named queue dispatching. If the write path trimmed, pausing
    // the padded name would have held THIS queue instead.
    queue_pause::pause_queue(&mut conn, &plain, "outage", "alice", None)
        .await
        .expect("pause the plain queue");
    assert!(
        claim_one(&mut conn, &plain).await.is_none(),
        "the held queue must not dispatch"
    );
    assert!(
        claim_one(&mut conn, &padded_name).await.is_some(),
        "the whitespace-named queue is a DIFFERENT queue and must keep \
         dispatching -- proving a trim-based pause would have hit the wrong one"
    );

    // Resume is symmetric: the padded form is refused there too.
    let err = queue_pause::resume_queue(&mut conn, &padded_name, "alice")
        .await
        .expect_err("resume must reject a padded name too");
    assert!(matches!(err, autumn_harvest::HarvestError::Config(_)));
    assert!(
        queue_pause::is_queue_paused(&mut conn, &plain)
            .await
            .expect("is_paused"),
        "a rejected resume must not release the trimmed queue's hold"
    );
}

/// A pause racing a concurrent resume must not fail — and must not leave the
/// queue **unpaused** while telling the operator the pause failed.
///
/// The original `INSERT ... ON CONFLICT DO NOTHING` + fallback `SELECT` shape
/// had exactly that bug. `DO NOTHING` does not lock the conflicting row. A
/// resume could delete it between the two statements. The fallback `SELECT`
/// then found zero rows, and the transaction rolled back into a 500, with the
/// queue live. This test holds the resume's transaction open across the pause
/// attempt to reproduce the interleaving.
#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn pause_racing_a_concurrent_resume_still_holds_the_queue() {
    use diesel_async::RunQueryDsl;

    let (url, _c) = setup_db_url().await;
    let mut conn = connect(&url).await;
    let q = unique_queue("race-upsert");

    queue_pause::pause_queue(&mut conn, &q, "first hold", "alice", None)
        .await
        .expect("seed pause");

    // Hold the row lock as a resume transaction does. The re-pause below must
    // then queue behind it, not race it by luck.
    let mut holder = connect(&url).await;
    holder.batch_execute("BEGIN").await.expect("begin");
    diesel::sql_query("SELECT 1 FROM harvest_queue_pauses WHERE queue_name = $1 FOR UPDATE")
        .bind::<diesel::sql_types::Text, _>(&q)
        .execute(&mut holder)
        .await
        .expect("lock the pause row");

    let (url_for_task, q_for_task) = (url.clone(), q.clone());
    let repause = tokio::spawn(async move {
        let mut conn = connect(&url_for_task).await;
        queue_pause::pause_queue(&mut conn, &q_for_task, "second hold", "bob", None).await
    });

    // Let the re-pause reach the lock, then complete the resume and release.
    tokio::time::sleep(std::time::Duration::from_millis(300)).await;
    diesel::sql_query("DELETE FROM harvest_queue_pauses WHERE queue_name = $1")
        .bind::<diesel::sql_types::Text, _>(&q)
        .execute(&mut holder)
        .await
        .expect("delete the pause row");
    holder.batch_execute("COMMIT").await.expect("commit");

    let outcome = repause
        .await
        .expect("join")
        .expect("a pause racing a resume must not error");
    assert_eq!(outcome.reason, "second hold");
    assert!(
        queue_pause::is_queue_paused(&mut conn, &q)
            .await
            .expect("is_paused"),
        "after a pause that raced a resume, the queue must actually be HELD -- \
         the failure mode this guards is an operator told the pause failed \
         while the queue keeps dispatching into the outage"
    );
}

/// AC4, the authoritative half: a queue pause committing *after* the timeout
/// scanner's non-locking snapshot must still suppress the `schedule_to_start`
/// timeout.
///
/// The scan predicate alone cannot guarantee this. It is a snapshot, and the
/// enforcer makes several more round trips before it commits. So both sides
/// take the same queue-scoped advisory lock. The test starts the enforcer while
/// a pause transaction holds that lock. The enforcer must block on it and
/// observe the pause, so the race is deterministic.
#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn a_pause_committed_after_the_scan_still_suppresses_the_timeout() {
    use diesel_async::RunQueryDsl;

    let (url, _c) = setup_db_url().await;
    let mut conn = connect(&url).await;
    let q = unique_queue("race-timeout");
    let (qk1, qk2) = autumn_harvest::queue_pause::queue_lock_keys(&q);

    // A task already past its schedule_to_start deadline, so the scanner picks
    // it up on its very next pass.
    let exec_id = insert_execution(&mut conn).await;
    let mut params = EnqueueParams::new(&q, TaskType::Activity, serde_json::json!({}));
    params.workflow_exec_id = Some(exec_id);
    params.activity_name = Some("noop".to_string());
    params.activity_id = Some(Uuid::new_v4());
    params.schedule_to_start = Some(jiff::SignedDuration::from_secs(1));
    let task_id = queue::enqueue(&mut conn, &params).await.expect("enqueue");
    diesel::sql_query(
        "UPDATE harvest_task_queue SET scheduled_at = NOW() - INTERVAL '1 hour' WHERE id = $1",
    )
    .bind::<diesel::sql_types::Uuid, _>(task_id)
    .execute(&mut conn)
    .await
    .expect("backdate");

    // Hold the queue-pause advisory lock, simulating a pause transaction that
    // began before the enforcer ran and commits while it is mid-flight.
    let mut pauser = connect(&url).await;
    pauser.batch_execute("BEGIN").await.expect("begin");
    diesel::sql_query(autumn_harvest::queue_pause::lock_queue_for_pause_query())
        .bind::<diesel::sql_types::Integer, _>(qk1)
        .bind::<diesel::sql_types::Integer, _>(qk2)
        .execute(&mut pauser)
        .await
        .expect("take the queue lock");
    diesel::sql_query(
        "INSERT INTO harvest_queue_pauses (queue_name, reason, paused_by) VALUES ($1, $2, $3)",
    )
    .bind::<diesel::sql_types::Text, _>(&q)
    .bind::<diesel::sql_types::Text, _>("outage")
    .bind::<diesel::sql_types::Text, _>("alice")
    .execute(&mut pauser)
    .await
    .expect("insert the pause row (uncommitted)");

    // The enforcer's scan snapshot predates the pause, so it selects the task;
    // its authoritative re-check must then block on the lock above.
    let url_for_task = url.clone();
    let enforcer = tokio::spawn(async move {
        let mut conn = connect(&url_for_task).await;
        autumn_harvest::timeout::enforce_timeouts_once(
            &mut conn,
            &autumn_harvest::telemetry::NoOpMetrics,
            std::time::Duration::from_secs(60),
            &None,
            &[],
            None,
            None,
            60,
            &autumn_harvest::payload_codec::PayloadCodecs::default(),
            0,
        )
        .await
    });

    tokio::time::sleep(std::time::Duration::from_millis(500)).await;
    pauser.batch_execute("COMMIT").await.expect("commit pause");
    let _ = enforcer.await.expect("join");

    #[derive(diesel::QueryableByName)]
    struct StateRow {
        #[diesel(sql_type = diesel::sql_types::Text)]
        state: String,
    }
    let row: StateRow = diesel::sql_query("SELECT state FROM harvest_task_queue WHERE id = $1")
        .bind::<diesel::sql_types::Uuid, _>(task_id)
        .get_result(&mut conn)
        .await
        .expect("load task");
    assert_eq!(
        row.state, "PENDING",
        "a task must NOT be schedule-to-start-failed because its queue was \
         being paused -- a pause committing after the scan must still be \
         honoured by the enforcer's authoritative re-check (AC2/AC3/AC4)"
    );
}

/// Lock-ordering guard: the `schedule_to_start` enforcer must take the queue
/// advisory lock BEFORE it row-locks the execution and the task.
///
/// `resume_queue` takes the advisory lock and *then* row-locks every PENDING
/// task on the queue (its `scheduled_at` shift). Suppose the enforcer took the
/// rows first and the advisory lock after. The two would form an ABBA cycle.
/// Enforcement would hold a task row while it waits on the advisory lock.
/// Resume would hold the advisory lock while it waits on that task row.
/// Postgres would abort one of them. That fails either the timeout pass or the
/// operator's resume request.
///
/// Proven deterministically without a real deadlock. This mirrors the issue
/// #779 `materializer_locks_execution_row_before_timers_no_abba` probe. Hold
/// the advisory lock, and start the enforcer so it blocks on it. Then probe
/// both row locks with `FOR UPDATE NOWAIT` from a third connection. Both must
/// still be free. Under the inverted order, the enforcer would already hold
/// them, and the probe would fail with `lock_not_available`.
#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn enforcer_takes_the_queue_lock_before_the_row_locks_no_abba() {
    use diesel_async::RunQueryDsl;

    let (url, _c) = setup_db_url().await;
    let mut conn = connect(&url).await;
    let q = unique_queue("abba-order");
    let (qk1, qk2) = autumn_harvest::queue_pause::queue_lock_keys(&q);

    let exec_id = insert_execution(&mut conn).await;
    let mut params = EnqueueParams::new(&q, TaskType::Activity, serde_json::json!({}));
    params.workflow_exec_id = Some(exec_id);
    params.activity_name = Some("noop".to_string());
    params.activity_id = Some(Uuid::new_v4());
    params.schedule_to_start = Some(jiff::SignedDuration::from_secs(1));
    let task_id = queue::enqueue(&mut conn, &params).await.expect("enqueue");
    diesel::sql_query(
        "UPDATE harvest_task_queue SET scheduled_at = NOW() - INTERVAL '1 hour' WHERE id = $1",
    )
    .bind::<diesel::sql_types::Uuid, _>(task_id)
    .execute(&mut conn)
    .await
    .expect("backdate");

    // Stand in for `resume_queue`'s first lock: hold the queue advisory lock so
    // the enforcer must block on it.
    let mut holder = connect(&url).await;
    holder.batch_execute("BEGIN").await.expect("begin");
    diesel::sql_query(autumn_harvest::queue_pause::lock_queue_for_pause_query())
        .bind::<diesel::sql_types::Integer, _>(qk1)
        .bind::<diesel::sql_types::Integer, _>(qk2)
        .execute(&mut holder)
        .await
        .expect("take the queue lock");

    let url_for_task = url.clone();
    let enforcer = tokio::spawn(async move {
        let mut conn = connect(&url_for_task).await;
        autumn_harvest::timeout::enforce_timeouts_once(
            &mut conn,
            &autumn_harvest::telemetry::NoOpMetrics,
            std::time::Duration::from_secs(60),
            &None,
            &[],
            None,
            None,
            60,
            &autumn_harvest::payload_codec::PayloadCodecs::default(),
            0,
        )
        .await
    });

    // Give the enforcer time to reach (and block on) the advisory lock.
    tokio::time::sleep(std::time::Duration::from_millis(500)).await;

    let mut probe = connect(&url).await;
    probe.batch_execute("BEGIN").await.expect("probe begin");
    let task_free =
        diesel::sql_query("SELECT id FROM harvest_task_queue WHERE id = $1 FOR UPDATE NOWAIT")
            .bind::<diesel::sql_types::Uuid, _>(task_id)
            .execute(&mut probe)
            .await
            .is_ok();
    assert!(
        task_free,
        "the enforcer must still be blocked on the QUEUE ADVISORY LOCK, not \
         holding the task row -- holding it here is the ABBA cycle against \
         resume_queue's scheduled_at shift"
    );
    let exec_free = diesel::sql_query(
        "SELECT id FROM harvest_workflow_executions WHERE id = $1 FOR UPDATE NOWAIT",
    )
    .bind::<diesel::sql_types::Uuid, _>(exec_id)
    .execute(&mut probe)
    .await
    .is_ok();
    assert!(
        exec_free,
        "the enforcer must not have taken the execution row lock before the \
         queue advisory lock"
    );
    probe.batch_execute("COMMIT").await.expect("probe commit");

    holder.batch_execute("COMMIT").await.expect("release lock");
    let _ = enforcer.await.expect("join");
}

/// The release statement only ever undoes *this* worker's own claim, and it
/// restores the attempt the claim consumed.
#[test]
fn release_claim_query_is_guarded_and_restores_the_attempt() {
    let sql = queue_pause::release_claim_if_queue_paused_query();
    assert!(
        sql.contains("state = 'RUNNING'") && sql.contains("worker_id = $2"),
        "the release must be guarded on this worker's own RUNNING claim so it \
         can never disturb another worker's task: {sql}"
    );
    assert!(
        sql.contains("attempt = GREATEST(attempt - 1, 0)"),
        "a held task never ran, so the release must give back the attempt the \
         claim consumed -- otherwise a pause burns retry budget, which AC3 \
         forbids: {sql}"
    );
    assert!(
        sql.contains("EXISTS (SELECT 1 FROM harvest_queue_pauses qp"),
        "the release must be conditional on the queue actually being paused, \
         so an ordinary claim is never rolled back: {sql}"
    );
}

/// AC2/AC3 — a claim that won the race against a pause returns to `PENDING`
/// with its attempt restored, so the worker never dispatches it.
#[tokio::test]
async fn a_claim_that_beat_the_pause_is_released_with_its_attempt_restored() {
    use diesel_async::RunQueryDsl;

    let (url, _c) = setup_db_url().await;
    let mut conn = connect(&url).await;
    let q = unique_queue("claim-release");

    let task_id = enqueue_activity(&mut conn, &q, None).await;
    let claimed = claim_one(&mut conn, &q).await;
    assert_eq!(claimed, Some(task_id), "the unpaused claim must succeed");

    // The pause commits after the claim -- exactly the state the post-claim
    // re-check is reached with when a claim's snapshot predates the pause.
    queue_pause::pause_queue(&mut conn, &q, "outage", "alice", None)
        .await
        .expect("pause");

    let released = queue_pause::release_claim_if_queue_paused(&conn, task_id, "w1")
        .await
        .expect("release");
    assert!(released, "a claim on a now-paused queue must be released");

    #[derive(diesel::QueryableByName)]
    struct Row {
        #[diesel(sql_type = diesel::sql_types::Text)]
        state: String,
        #[diesel(sql_type = diesel::sql_types::Integer)]
        attempt: i32,
        #[diesel(sql_type = diesel::sql_types::Nullable<diesel::sql_types::Text>)]
        worker_id: Option<String>,
        #[diesel(sql_type = diesel::sql_types::Nullable<diesel::sql_types::Timestamptz>)]
        #[diesel(deserialize_as = autumn_harvest::time::sql::NullableTimestamp)]
        started_at: Option<jiff::Timestamp>,
    }
    let row: Row = diesel::sql_query(
        "SELECT state, attempt, worker_id, started_at FROM harvest_task_queue WHERE id = $1",
    )
    .bind::<diesel::sql_types::Uuid, _>(task_id)
    .get_result(&mut conn)
    .await
    .expect("load task");

    assert_eq!(
        row.state, "PENDING",
        "the task must be held, not dispatched"
    );
    assert_eq!(
        row.attempt, 0,
        "a hold must consume no retry budget (AC3) -- the claim's attempt \
         increment has to be given back"
    );
    assert!(row.worker_id.is_none(), "the claim must be fully undone");
    assert!(row.started_at.is_none(), "the claim must be fully undone");
}

/// The re-check must not disturb an ordinary claim: with no pause in effect it
/// is a no-op and the task stays `RUNNING`.
#[tokio::test]
async fn an_ordinary_claim_is_not_released_when_the_queue_is_not_paused() {
    use diesel_async::RunQueryDsl;

    let (url, _c) = setup_db_url().await;
    let mut conn = connect(&url).await;
    let q = unique_queue("claim-noop");

    let task_id = enqueue_activity(&mut conn, &q, None).await;
    assert_eq!(claim_one(&mut conn, &q).await, Some(task_id));

    let released = queue_pause::release_claim_if_queue_paused(&conn, task_id, "w1")
        .await
        .expect("release");
    assert!(
        !released,
        "an unpaused queue's claim must never be rolled back"
    );

    #[derive(diesel::QueryableByName)]
    struct Row {
        #[diesel(sql_type = diesel::sql_types::Text)]
        state: String,
        #[diesel(sql_type = diesel::sql_types::Integer)]
        attempt: i32,
    }
    let row: Row = diesel::sql_query("SELECT state, attempt FROM harvest_task_queue WHERE id = $1")
        .bind::<diesel::sql_types::Uuid, _>(task_id)
        .get_result(&mut conn)
        .await
        .expect("load task");
    assert_eq!(row.state, "RUNNING");
    assert_eq!(row.attempt, 1, "the ordinary claim's attempt must stand");
}

/// AC2, the authoritative half of the *claim* path: a pause committing while a
/// claim statement is already in flight must still hold the task.
///
/// `claim_task` is a single autocommit statement. Under `READ COMMITTED`, its
/// anti-join reads one snapshot taken at statement start. A pause that commits
/// after that snapshot is invisible to it. The claim then moves the task to
/// `RUNNING`. A worker dispatches it straight into the operator's outage.
///
/// The test stalls the claim mid-statement on its rate-limit debit. That is the
/// one part of the CTE that can block, since the candidate scan uses
/// `SKIP LOCKED`. Hold the bucket row from another transaction and start the
/// claim. Commit the pause while the claim is parked, then release the bucket.
/// The claim commits with a stale snapshot. The post-claim re-check is a fresh
/// statement with a fresh snapshot. It must catch the pause and release the
/// task.
#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn a_pause_committed_mid_claim_still_holds_the_task() {
    use diesel_async::RunQueryDsl;

    let (url, _c) = setup_db_url().await;
    let mut conn = connect(&url).await;
    let q = unique_queue("mid-claim");
    let rl_key = format!("{q}-bucket");

    queue::ensure_rate_limit_bucket(&mut conn, &rl_key, 100.0, 100.0)
        .await
        .expect("bucket");

    let exec_id = insert_execution(&mut conn).await;
    let mut params = EnqueueParams::new(&q, TaskType::Activity, serde_json::json!({}));
    params.workflow_exec_id = Some(exec_id);
    params.activity_name = Some("noop".to_string());
    params.activity_id = Some(Uuid::new_v4());
    params.rate_limit_key = Some(rl_key.clone());
    let task_id = queue::enqueue(&mut conn, &params).await.expect("enqueue");

    // Hold the rate-limit bucket row so the claim's debit blocks mid-statement,
    // freezing its snapshot from before the pause.
    let mut bucket_holder = connect(&url).await;
    bucket_holder.batch_execute("BEGIN").await.expect("begin");
    diesel::sql_query(
        "UPDATE harvest_rate_limit_buckets SET last_refilled_at = last_refilled_at WHERE key = $1",
    )
    .bind::<diesel::sql_types::Text, _>(&rl_key)
    .execute(&mut bucket_holder)
    .await
    .expect("hold the bucket row");

    let url_for_claim = url.clone();
    let q_for_claim = q.clone();
    let claim_in_flight = tokio::spawn(async move {
        let mut conn = connect(&url_for_claim).await;
        claim_task(&mut conn, &[q_for_claim], "w1", "", None, &[], &[])
            .await
            .expect("claim")
            .map(|t| t.id)
    });

    // Let the claim reach (and block on) the bucket row.
    tokio::time::sleep(std::time::Duration::from_millis(500)).await;
    queue_pause::pause_queue(&mut conn, &q, "outage started mid-claim", "alice", None)
        .await
        .expect("pause");
    bucket_holder
        .batch_execute("COMMIT")
        .await
        .expect("release the bucket row");

    let claimed = claim_in_flight.await.expect("join");
    assert!(
        claimed.is_none(),
        "a claim whose snapshot predated the pause must NOT be handed to the \
         worker -- the post-claim re-check has to release it, or the task is \
         dispatched into exactly the outage the hold exists to ride out"
    );

    #[derive(diesel::QueryableByName)]
    struct Row {
        #[diesel(sql_type = diesel::sql_types::Text)]
        state: String,
        #[diesel(sql_type = diesel::sql_types::Integer)]
        attempt: i32,
    }
    let row: Row = diesel::sql_query("SELECT state, attempt FROM harvest_task_queue WHERE id = $1")
        .bind::<diesel::sql_types::Uuid, _>(task_id)
        .get_result(&mut conn)
        .await
        .expect("load task");
    assert_eq!(row.state, "PENDING", "the task must be held (AC3)");
    assert_eq!(
        row.attempt, 0,
        "the hold must consume no retry budget (AC3)"
    );
}

/// Issue #619 — the post-claim pause re-check must be **atomic
/// with the claim**, so a re-check that fails cannot strand the task.
///
/// The re-check must run in its own statement. Only a fresh `READ COMMITTED`
/// snapshot lets it see a pause that the claim's snapshot predated. But two
/// *autocommit* statements are not atomic. If the re-check errors, the claim is
/// already durable. The row stays `RUNNING` with its attempt consumed.
/// `claim_task` returns `Err`, and the worker never receives the task. Nothing
/// recovers it in bounded time:
///
/// - the poison-pill reclaimer (#367) keys on a **missing worker heartbeat**,
///   and this worker is alive and polling, so it never touches the row;
/// - `start_to_close` / `heartbeat_timeout` would eventually reclaim it, but
///   both are optional — an activity declaring neither strands indefinitely.
///
/// So the claim and the re-check run inside one `READ COMMITTED` transaction.
/// Each statement still gets its own snapshot, so the re-check keeps working.
/// A re-check failure rolls the claim back. The isolation level is **pinned on
/// the `BEGIN`** and not inherited. Under `REPEATABLE READ` both statements
/// would share one snapshot, and the re-check would go blind to the pause. A
/// claim would then silently run on a paused queue, which is the very bug this
/// guard exists to close.
///
/// Injection: the mid-claim harness above holds the rate-limit bucket row. The
/// pause commits while the claim is blocked, so the re-check fires. A
/// `BEFORE UPDATE` trigger then raises only on the release-shaped update:
/// `RUNNING -> PENDING` with `worker_id` cleared. The claim's own
/// `PENDING -> RUNNING` update cannot match it. `claim_task` returns `Err`
/// under both designs. So the assertion checks only whether the claim row
/// survived the failure.
#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn a_failed_pause_recheck_rolls_the_claim_back_instead_of_stranding_it() {
    use diesel_async::RunQueryDsl;

    let (url, _c) = setup_db_url().await;
    let mut conn = connect(&url).await;
    let q = unique_queue("recheck-fail");
    let rl_key = format!("{q}-bucket");

    queue::ensure_rate_limit_bucket(&mut conn, &rl_key, 100.0, 100.0)
        .await
        .expect("bucket");

    let exec_id = insert_execution(&mut conn).await;
    let mut params = EnqueueParams::new(&q, TaskType::Activity, serde_json::json!({}));
    params.workflow_exec_id = Some(exec_id);
    params.activity_name = Some("noop".to_string());
    params.activity_id = Some(Uuid::new_v4());
    params.rate_limit_key = Some(rl_key.clone());
    let task_id = queue::enqueue(&mut conn, &params).await.expect("enqueue");

    // Fail only the release update, and only for this test's queue. The claim
    // moves PENDING -> RUNNING and sets a worker. The release moves
    // RUNNING -> PENDING and clears it. So the shapes cannot be confused.
    let trigger_fn = format!("fail_release_{}", q.replace('-', "_"));
    conn.batch_execute(&format!(
        "CREATE FUNCTION {trigger_fn}() RETURNS trigger AS $$
         BEGIN
           IF OLD.queue_name = '{q}'
              AND OLD.state = 'RUNNING'
              AND NEW.state = 'PENDING'
              AND NEW.worker_id IS NULL THEN
             RAISE EXCEPTION 'injected re-check failure';
           END IF;
           RETURN NEW;
         END; $$ LANGUAGE plpgsql;
         CREATE TRIGGER {trigger_fn}_trg BEFORE UPDATE ON harvest_task_queue
           FOR EACH ROW EXECUTE FUNCTION {trigger_fn}()"
    ))
    .await
    .expect("install release-failure trigger");

    // Hold the rate-limit bucket row, so the claim blocks mid-statement and the
    // pause lands under it. Otherwise the claim's own anti-join skips the queue,
    // and there is no claim to roll back.
    let mut bucket_holder = connect(&url).await;
    bucket_holder.batch_execute("BEGIN").await.expect("begin");
    diesel::sql_query(
        "UPDATE harvest_rate_limit_buckets SET last_refilled_at = last_refilled_at WHERE key = $1",
    )
    .bind::<diesel::sql_types::Text, _>(&rl_key)
    .execute(&mut bucket_holder)
    .await
    .expect("hold the bucket row");

    let url_for_claim = url.clone();
    let q_for_claim = q.clone();
    let claim_in_flight = tokio::spawn(async move {
        let mut conn = connect(&url_for_claim).await;
        claim_task(&mut conn, &[q_for_claim], "w1", "", None, &[], &[]).await
    });

    tokio::time::sleep(std::time::Duration::from_millis(500)).await;
    queue_pause::pause_queue(&mut conn, &q, "outage started mid-claim", "alice", None)
        .await
        .expect("pause");
    bucket_holder
        .batch_execute("COMMIT")
        .await
        .expect("release the bucket row");

    let outcome = claim_in_flight.await.expect("join");
    assert!(
        outcome.is_err(),
        "the injected trigger must surface as a claim error under both designs; \
         if it does not, the injection missed the release statement and this \
         test is no longer falsifying anything"
    );

    // Drop the trigger before asserting so a failure leaves a usable database.
    conn.batch_execute(&format!(
        "DROP TRIGGER {trigger_fn}_trg ON harvest_task_queue; DROP FUNCTION {trigger_fn}()"
    ))
    .await
    .expect("drop trigger");

    #[derive(diesel::QueryableByName)]
    struct Row {
        #[diesel(sql_type = diesel::sql_types::Text)]
        state: String,
        #[diesel(sql_type = diesel::sql_types::Integer)]
        attempt: i32,
        #[diesel(sql_type = diesel::sql_types::Nullable<diesel::sql_types::Text>)]
        worker_id: Option<String>,
    }
    let row: Row =
        diesel::sql_query("SELECT state, attempt, worker_id FROM harvest_task_queue WHERE id = $1")
            .bind::<diesel::sql_types::Uuid, _>(task_id)
            .get_result(&mut conn)
            .await
            .expect("load task");

    assert_eq!(
        row.state, "PENDING",
        "a failed re-check must roll the claim back, not leave the task RUNNING \
         under a worker that never received it (nothing reclaims it: the \
         poison-pill sweep keys on a dead worker, and this one is alive)"
    );
    assert_eq!(
        row.attempt, 0,
        "the rolled-back claim must not consume a retry attempt (AC3)"
    );
    assert_eq!(
        row.worker_id, None,
        "the rolled-back claim must leave no worker ownership behind"
    );
}

/// `paused_at` must be stamped when the hold becomes effective, not at
/// transaction start.
///
/// The column defaults to `NOW()`, which Postgres freezes at transaction
/// start — before `lock_queue_for_pause` waits. A pause that queues behind a
/// large concurrent resume therefore records a `paused_at` that predates the
/// effective hold by the whole lock wait, so:
///
/// - Several surfaces report a hold that started earlier, and lasted longer,
///   than it did. They are `GET /admin/queues/paused`, the Vantage banner, the
///   resume response's `paused_duration_secs` and the
///   `harvest_queue_paused_too_long` alert.
/// - The resume shift credits `clock_timestamp() - GREATEST(scheduled_at,
///   paused_at)`. So it credits an interval the task was never held. That
///   erodes the pre-pause wait the shift exists to preserve.
///
/// The test injects the delay as production produces it: it holds the advisory
/// lock that `pause_queue` takes. The tolerance is strictly smaller than the
/// injected delay. So a slow runner fails loudly and does not silently stop
/// falsifying anything.
#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn pause_stamps_paused_at_after_the_lock_wait_not_at_transaction_start() {
    const LOCK_HOLD_SECS: u64 = 3;

    let (url, _c) = setup_db_url().await;
    let mut conn = connect(&url).await;
    conn.batch_execute("DELETE FROM harvest_queue_pauses")
        .await
        .expect("scrub pauses");

    let q = unique_queue("pauseclock");

    // Hold the advisory lock `pause_queue` needs, so the pause blocks on it for
    // a wall-clock span the frozen transaction clock cannot see.
    let holder_url = url.clone();
    let holder_queue = q.clone();
    let holder = tokio::spawn(async move {
        let mut holder = connect(&holder_url).await;
        let (k1, k2) = autumn_harvest::queue_pause::queue_lock_keys(&holder_queue);
        holder
            .batch_execute(&format!("BEGIN; SELECT pg_advisory_xact_lock({k1}, {k2})"))
            .await
            .expect("take advisory lock");
        tokio::time::sleep(std::time::Duration::from_secs(LOCK_HOLD_SECS)).await;
        holder.batch_execute("COMMIT").await.expect("release lock");
    });

    // Let the holder actually acquire the lock before the pause starts.
    tokio::time::sleep(std::time::Duration::from_millis(500)).await;

    // Anchor BEFORE the pause transaction opens: this is the instant a frozen
    // `NOW()` would (approximately) record.
    let before_pause = jiff::Timestamp::now();

    let mut pauser = connect(&url).await;
    let started = std::time::Instant::now();
    queue_pause::pause_queue(&mut pauser, &q, "outage", "alice", None)
        .await
        .expect("pause");
    let pause_wall = started.elapsed();
    holder.await.expect("holder task");

    // The pause genuinely blocked for the injected span, so the test is
    // exercising the window at all.
    assert!(
        pause_wall.as_secs_f64() >= f64::from(u32::try_from(LOCK_HOLD_SECS).unwrap()) - 1.0,
        "the pause must have actually blocked on the lock for ~{LOCK_HOLD_SECS}s, \
         otherwise this test proves nothing; blocked {pause_wall:?}"
    );

    let stored = paused_at_of(&mut conn, &q).await;
    let lag = autumn_harvest::time::num_milliseconds(stored - before_pause);

    // Tolerance is strictly SMALLER than the injected delay so it can actually
    // falsify: the frozen clock records ~0ms of lag, the live clock ~3000ms.
    assert!(
        lag >= 2_000,
        "paused_at must be stamped AFTER the lock wait (expected >= ~{LOCK_HOLD_SECS}s \
         of lag past the pre-pause anchor, got {lag}ms) — a frozen transaction \
         clock records the hold as starting before it was effective"
    );
    // And it must not be in the future.
    assert!(
        stored <= jiff::Timestamp::now(),
        "paused_at must not be stamped in the future; got {stored}"
    );
}

/// An idempotent re-pause must preserve the ORIGINAL `paused_at`.
///
/// The runbook tells an operator to re-issue a pause to repair a
/// `partial_fleet` hold. A re-stamp would erase how long the queue was really
/// held. The resume shift would then credit only from the re-pause. That
/// under-credits the backlog the hold was protecting.
#[tokio::test]
async fn a_repause_preserves_the_original_paused_at() {
    let (url, _c) = setup_db_url().await;
    let mut conn = connect(&url).await;
    conn.batch_execute("DELETE FROM harvest_queue_pauses")
        .await
        .expect("scrub pauses");

    let q = unique_queue("repausestamp");
    queue_pause::pause_queue(&mut conn, &q, "stripe outage", "alice", None)
        .await
        .expect("first pause");
    // Backdate so a re-stamp would be unmistakable.
    backdate_paused_at(&mut conn, &q, 600).await;
    let original = paused_at_of(&mut conn, &q).await;

    let second = queue_pause::pause_queue(&mut conn, &q, "fleet freeze", "bob", None)
        .await
        .expect("re-pause");

    assert!(!second.newly_paused, "a re-pause is not a fresh hold");
    let after = paused_at_of(&mut conn, &q).await;
    assert_eq!(
        after, original,
        "a re-pause must preserve the original hold's start time"
    );
    assert_eq!(
        second.paused_at, original,
        "the echoed paused_at must be the preserved value, not the re-pause instant"
    );
    // Provenance is preserved too: a re-pause is idempotent.
    assert_eq!(second.reason, "stripe outage");
    assert_eq!(second.paused_by, "alice");
}

/// A queue pause committing after the scan must also suppress the **workflow**
/// schedule-to-start timeout, not just the activity one (issue #619).
///
/// `find_timed_out_tasks` does not filter on `task_type`. A PENDING workflow
/// task with `schedule_to_start` goes to `enforce_workflow_timeout`. An
/// activity task goes to `enforce_activity_timeout`. Only the activity path had
/// the authoritative queue-pause re-check. The workflow path has a strictly
/// larger blast radius. It appends `WorkflowFailed` and seals the whole
/// execution `TIMED_OUT`. The activity path fails one task.
///
/// No supported product path sets `schedule_to_start` on a workflow task. Every
/// workflow enqueue site leaves it `None`. The one site that sets it is
/// hard-coded `TaskType::Activity`. So this test crafts the row with a raw
/// UPDATE. `child_policy_tests::workflow_task_timeout_cascades_detached_children`
/// uses the same technique on this enforcement path. An embedder can still
/// reach the state, since `queue::enqueue` and
/// `EnqueueParams::schedule_to_start` are both public.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_pause_committed_after_the_scan_suppresses_the_workflow_timeout_too() {
    use diesel_async::RunQueryDsl;

    let (url, _c) = setup_db_url().await;
    let mut conn = connect(&url).await;
    let q = unique_queue("race-wf-timeout");
    let (qk1, qk2) = autumn_harvest::queue_pause::queue_lock_keys(&q);

    let exec_id = insert_execution(&mut conn).await;
    let mut params = EnqueueParams::new(&q, TaskType::Workflow, serde_json::json!({}));
    params.workflow_exec_id = Some(exec_id);
    let task_id = queue::enqueue(&mut conn, &params).await.expect("enqueue");

    // Craft the state no product path produces: a workflow task that is already
    // past a schedule_to_start deadline, so the scanner selects it next pass.
    diesel::sql_query(
        "UPDATE harvest_task_queue \
         SET scheduled_at = NOW() - INTERVAL '1 hour', \
             schedule_to_start = INTERVAL '1 second' \
         WHERE id = $1",
    )
    .bind::<diesel::sql_types::Uuid, _>(task_id)
    .execute(&mut conn)
    .await
    .expect("make the workflow task timeout-eligible");

    // Hold the queue-pause advisory lock, simulating a pause transaction that
    // began before the enforcer ran and commits while it is mid-flight.
    let mut pauser = connect(&url).await;
    pauser.batch_execute("BEGIN").await.expect("begin");
    diesel::sql_query(autumn_harvest::queue_pause::lock_queue_for_pause_query())
        .bind::<diesel::sql_types::Integer, _>(qk1)
        .bind::<diesel::sql_types::Integer, _>(qk2)
        .execute(&mut pauser)
        .await
        .expect("take the queue lock");
    diesel::sql_query(
        "INSERT INTO harvest_queue_pauses (queue_name, reason, paused_by) VALUES ($1, $2, $3)",
    )
    .bind::<diesel::sql_types::Text, _>(&q)
    .bind::<diesel::sql_types::Text, _>("outage")
    .bind::<diesel::sql_types::Text, _>("alice")
    .execute(&mut pauser)
    .await
    .expect("insert the pause row (uncommitted)");

    // The enforcer's scan snapshot predates the pause, so it selects the task;
    // its authoritative re-check must then block on the lock above.
    let url_for_task = url.clone();
    let enforcer = tokio::spawn(async move {
        let mut conn = connect(&url_for_task).await;
        autumn_harvest::timeout::enforce_timeouts_once(
            &mut conn,
            &autumn_harvest::telemetry::NoOpMetrics,
            std::time::Duration::from_secs(60),
            &None,
            &[],
            None,
            None,
            60,
            &autumn_harvest::payload_codec::PayloadCodecs::default(),
            0,
        )
        .await
    });

    tokio::time::sleep(std::time::Duration::from_millis(500)).await;
    pauser.batch_execute("COMMIT").await.expect("commit pause");
    let _ = enforcer.await.expect("join");

    #[derive(diesel::QueryableByName)]
    struct StateRow {
        #[diesel(sql_type = diesel::sql_types::Text)]
        state: String,
    }
    #[derive(diesel::QueryableByName)]
    struct CountRow {
        #[diesel(sql_type = diesel::sql_types::BigInt)]
        count: i64,
    }

    let task: StateRow = diesel::sql_query("SELECT state FROM harvest_task_queue WHERE id = $1")
        .bind::<diesel::sql_types::Uuid, _>(task_id)
        .get_result(&mut conn)
        .await
        .expect("load task");
    assert_eq!(
        task.state, "PENDING",
        "a held WORKFLOW task must NOT be schedule-to-start-failed because its \
         queue was being paused (AC3/AC4)"
    );

    let execution: StateRow =
        diesel::sql_query("SELECT state FROM harvest_workflow_executions WHERE id = $1")
            .bind::<diesel::sql_types::Uuid, _>(exec_id)
            .get_result(&mut conn)
            .await
            .expect("load execution");
    assert_ne!(
        execution.state, "TIMED_OUT",
        "the pause must not let the enforcer seal the whole execution -- this is \
         the blast radius that makes the workflow path worse than the activity one"
    );

    let events: CountRow = diesel::sql_query(
        "SELECT COUNT(*) AS count FROM harvest_events \
         WHERE workflow_exec_id = $1 AND event_type = 'WorkflowFailed'",
    )
    .bind::<diesel::sql_types::Uuid, _>(exec_id)
    .get_result(&mut conn)
    .await
    .expect("count WorkflowFailed events");
    assert_eq!(
        events.count, 0,
        "no WorkflowFailed may be appended for a task held by a queue pause"
    );
}

/// The companion to the test above: with **no** pause in force, a workflow task
/// past its `schedule_to_start` deadline must still be timed out.
///
/// The queue-pause guard in `enforce_workflow_timeout` could silently suppress
/// *every* workflow schedule-to-start timeout. An inverted `is_queue_paused`
/// sense or a wider `matches!` reason scope would do it. The paused-side test
/// above would still pass. This test is also the local-Postgres stand-in for
/// `child_policy_tests::workflow_task_timeout_cascades_detached_children`. That
/// test covers the same enforcement path but runs only on testcontainers.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_unpaused_workflow_task_is_still_schedule_to_start_timed_out() {
    use diesel_async::RunQueryDsl;

    let (url, _c) = setup_db_url().await;
    let mut conn = connect(&url).await;
    let q = unique_queue("wf-to-fires");

    let exec_id = insert_execution(&mut conn).await;
    let mut params = EnqueueParams::new(&q, TaskType::Workflow, serde_json::json!({}));
    params.workflow_exec_id = Some(exec_id);
    let task_id = queue::enqueue(&mut conn, &params).await.expect("enqueue");

    diesel::sql_query(
        "UPDATE harvest_task_queue \
         SET scheduled_at = NOW() - INTERVAL '1 hour', \
             schedule_to_start = INTERVAL '1 second' \
         WHERE id = $1",
    )
    .bind::<diesel::sql_types::Uuid, _>(task_id)
    .execute(&mut conn)
    .await
    .expect("make the workflow task timeout-eligible");

    autumn_harvest::timeout::enforce_timeouts_once(
        &mut conn,
        &autumn_harvest::telemetry::NoOpMetrics,
        std::time::Duration::from_secs(60),
        &None,
        &[],
        None,
        None,
        60,
        &autumn_harvest::payload_codec::PayloadCodecs::default(),
        0,
    )
    .await
    .expect("enforce");

    #[derive(diesel::QueryableByName)]
    struct StateRow {
        #[diesel(sql_type = diesel::sql_types::Text)]
        state: String,
    }

    let task: StateRow = diesel::sql_query("SELECT state FROM harvest_task_queue WHERE id = $1")
        .bind::<diesel::sql_types::Uuid, _>(task_id)
        .get_result(&mut conn)
        .await
        .expect("load task");
    assert_eq!(
        task.state, "FAILED",
        "with no pause in force the workflow schedule-to-start timeout must \
         still fire -- the guard must suppress a HELD task, not every task"
    );

    let execution: StateRow =
        diesel::sql_query("SELECT state FROM harvest_workflow_executions WHERE id = $1")
            .bind::<diesel::sql_types::Uuid, _>(exec_id)
            .get_result(&mut conn)
            .await
            .expect("load execution");
    assert_eq!(
        execution.state, "TIMED_OUT",
        "the execution must still be sealed TIMED_OUT when nothing is holding it"
    );
}

/// A pause on one queue must not stall a queue whose name merely
/// **hash-collides** with it.
///
/// This is the key test for the collision fix. It reproduces the reported
/// failure directly and does not just assert a property of the key. Before the
/// fix, the advisory key was `(619, hashtext(queue))`, only 32 bits of queue
/// identity. So two unrelated names could map to the same lock. An exclusive
/// pause on one then made the *other* queue's `try_lock_queue_for_claim` fail.
/// That call is the `try` variant, so the failure is silent. The colliding
/// queue's workers hand every claim back and stop dispatching. That lasts for
/// an unrelated pause or a possibly long resume, on a queue never paused.
///
/// The colliding pair is *found*, not hard-coded. `hashtext` is a Postgres
/// internal, and no contract fixes its values. So the test searches for a real
/// collision in a 32-bit space. A birthday collision needs only ~2¹⁶ samples,
/// so 300k candidates find several. The test then asserts that the two names
/// take different queue-pause locks.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_pause_does_not_stall_a_hashtext_colliding_queue() {
    use diesel_async::RunQueryDsl;

    let (url, _c) = setup_db_url().await;
    let mut finder = connect(&url).await;

    #[derive(diesel::QueryableByName)]
    struct CollisionRow {
        #[diesel(sql_type = diesel::sql_types::Text)]
        a: String,
        #[diesel(sql_type = diesel::sql_types::Text)]
        b: String,
    }

    // Two distinct names that `hashtext` maps to one 32-bit value.
    let pair: Vec<CollisionRow> = diesel::sql_query(
        "SELECT min(n) AS a, max(n) AS b \
         FROM (SELECT 'q-' || g AS n FROM generate_series(1, 300000) g) s \
         GROUP BY hashtext(n) HAVING count(*) > 1 LIMIT 1",
    )
    .load(&mut finder)
    .await
    .expect("search for a hashtext collision");
    let Some(pair) = pair.into_iter().next() else {
        panic!(
            "no hashtext collision found in 300k candidates; the search space \
                is 2^32 so this should be overwhelmingly unlikely"
        );
    };
    let (paused, colliding) = (pair.a, pair.b);
    assert_ne!(
        paused, colliding,
        "the pair must be two distinct queue names"
    );

    // The old key would have been identical for both: same class id, same
    // hashtext. Assert that premise so the test cannot pass vacuously on a
    // pair that never actually collided.
    #[derive(diesel::QueryableByName)]
    struct HashRow {
        #[diesel(sql_type = diesel::sql_types::Integer)]
        h: i32,
    }
    let hashes: Vec<HashRow> =
        diesel::sql_query("SELECT hashtext($1) AS h UNION ALL SELECT hashtext($2)")
            .bind::<diesel::sql_types::Text, _>(&paused)
            .bind::<diesel::sql_types::Text, _>(&colliding)
            .load(&mut finder)
            .await
            .expect("read both hashtext values");
    assert_eq!(
        hashes[0].h, hashes[1].h,
        "the search must return a genuine hashtext collision, or the pre-fix \
         key would not have been shared and this test would prove nothing"
    );

    // ── the pre-fix behaviour, demonstrated live ────────────────────────────
    // Take the *old* key `(619, hashtext(queue))` by hand. Show that a pause on
    // one queue made the colliding queue's shared barrier fail. Without this,
    // the assertion below could pin a property that nothing ever violated.
    let mut old_lock_holder = connect(&url).await;
    old_lock_holder.batch_execute("BEGIN").await.expect("begin");
    diesel::sql_query("SELECT pg_advisory_xact_lock(619, hashtext($1))")
        .bind::<diesel::sql_types::Text, _>(&paused)
        .execute(&mut old_lock_holder)
        .await
        .expect("take the pre-fix exclusive lock");

    #[derive(diesel::QueryableByName)]
    struct AcquiredRow {
        #[diesel(sql_type = diesel::sql_types::Bool)]
        acquired: bool,
    }

    let mut old_claimer = connect(&url).await;
    old_claimer.batch_execute("BEGIN").await.expect("begin");
    let old_barrier: AcquiredRow =
        diesel::sql_query("SELECT pg_try_advisory_xact_lock_shared(619, hashtext($1)) AS acquired")
            .bind::<diesel::sql_types::Text, _>(&colliding)
            .get_result(&mut old_claimer)
            .await
            .expect("probe the pre-fix barrier");
    assert!(
        !old_barrier.acquired,
        "the pre-fix key must actually stall the colliding queue, or this test \
         asserts a property nothing was violating"
    );
    for mut c in [old_lock_holder, old_claimer] {
        c.batch_execute("ROLLBACK").await.expect("rollback");
    }

    // ── the behaviour ───────────────────────────────────────────────────────
    // An in-flight, uncommitted pause on `paused` holding its exclusive lock.
    let mut lock_holder = connect(&url).await;
    lock_holder.batch_execute("BEGIN").await.expect("begin");
    autumn_harvest::queue_pause::lock_queue_for_pause(&mut lock_holder, &paused)
        .await
        .expect("take the exclusive queue lock");

    // A claim on the *colliding* queue must still get its shared barrier.
    let mut claimer = connect(&url).await;
    claimer.batch_execute("BEGIN").await.expect("claimer begin");
    let acquired = autumn_harvest::queue_pause::try_lock_queue_for_claim(&claimer, &colliding)
        .await
        .expect("probe the claim barrier on the colliding queue");
    assert!(
        acquired,
        "a pause on {paused:?} must not stall {colliding:?}: the two names \
         collide under hashtext, so a 32-bit key made the unrelated queue's \
         claims silently fail their barrier and stop dispatching"
    );

    // ...while the paused queue's own claims are still correctly excluded, so
    // the fix cannot have simply disabled the barrier.
    let mut same = connect(&url).await;
    same.batch_execute("BEGIN").await.expect("same begin");
    let same_acquired = autumn_harvest::queue_pause::try_lock_queue_for_claim(&same, &paused)
        .await
        .expect("probe the claim barrier on the paused queue");
    assert!(
        !same_acquired,
        "the barrier must still exclude claims on the queue actually being paused"
    );

    for mut c in [lock_holder, claimer, same] {
        c.batch_execute("ROLLBACK").await.expect("rollback");
    }
}

/// A claim must never commit *after* a pause has been acknowledged.
///
/// The claim and its authoritative pause re-check run in one transaction, so a
/// re-check error cannot strand a `RUNNING` row. That moved the claim's commit
/// *after* the re-check's snapshot, and opened a window. A pause that commits
/// in between is invisible to the re-check. The pause API returns success, and
/// the claim commits afterwards anyway. A worker then dispatches into an outage
/// that the operator has already been told is contained.
///
/// The barrier is `try_lock_queue_for_claim`, the **shared** mode of the key
/// `pause_queue` takes exclusively. This test holds that exclusive lock from a
/// second connection (an in-flight, uncommitted pause transaction). It asserts
/// that the claim declines and does not dispatch.
///
/// This is a genuine regression test, not a restatement of the committed-pause
/// guard: **no pause row is committed**. So the anti-join and the re-check both
/// legitimately see an unpaused queue. Before the barrier the task is claimed.
/// After it, the claim is given back untouched: same state, same attempt,
/// immediately re-claimable once the pause transaction settles.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_claim_declines_while_a_pause_transaction_is_committing() {
    use diesel_async::RunQueryDsl;

    let (url, _c) = setup_db_url().await;
    let mut conn = connect(&url).await;
    let q = unique_queue("claim-barrier");
    let (qk1, qk2) = autumn_harvest::queue_pause::queue_lock_keys(&q);

    let params = EnqueueParams::new(&q, TaskType::Activity, serde_json::json!({}));
    let task_id = queue::enqueue(&mut conn, &params).await.expect("enqueue");

    // An in-flight pause: it holds the exclusive queue lock but has NOT
    // committed, so its pause row is invisible to every other transaction.
    let mut pauser = connect(&url).await;
    pauser.batch_execute("BEGIN").await.expect("begin");
    diesel::sql_query(autumn_harvest::queue_pause::lock_queue_for_pause_query())
        .bind::<diesel::sql_types::Integer, _>(qk1)
        .bind::<diesel::sql_types::Integer, _>(qk2)
        .execute(&mut pauser)
        .await
        .expect("take the exclusive queue lock");

    let claimed = claim_one(&mut conn, &q).await;
    assert!(
        claimed.is_none(),
        "a claim must not be handed out while a pause transaction is committing: \
         its own re-check cannot see the uncommitted pause, so without the shared-lock \
         barrier the claim commits after the pause is acknowledged"
    );

    #[derive(diesel::QueryableByName)]
    struct TaskRow {
        #[diesel(sql_type = diesel::sql_types::Text)]
        state: String,
        #[diesel(sql_type = diesel::sql_types::Integer)]
        attempt: i32,
        #[diesel(sql_type = diesel::sql_types::Nullable<diesel::sql_types::Text>)]
        worker_id: Option<String>,
    }

    let row: TaskRow =
        diesel::sql_query("SELECT state, attempt, worker_id FROM harvest_task_queue WHERE id = $1")
            .bind::<diesel::sql_types::Uuid, _>(task_id)
            .get_result(&mut conn)
            .await
            .expect("load task");
    assert_eq!(
        row.state, "PENDING",
        "the declined claim must be given back"
    );
    assert_eq!(row.attempt, 0, "declining must not consume retry budget");
    assert_eq!(
        row.worker_id, None,
        "the declined claim must clear worker_id"
    );

    // Once the pause transaction settles, the task is claimable again at once.
    // Here it rolls back, so the queue was never held. The barrier costs at
    // most one poll interval.
    pauser.batch_execute("ROLLBACK").await.expect("rollback");
    assert_eq!(
        claim_one(&mut conn, &q).await,
        Some(task_id),
        "with no pause in force the task must be claimable again immediately"
    );
}

/// A stale scan result must not time out a task whose deadline a
/// completed resume has already credited forward.
///
/// `find_timed_out_tasks` produces a snapshot, and a large batch takes time. So
/// a whole pause/resume cycle can complete before a given row is reached.
/// Resume shifts `scheduled_at` forward to credit the held time. It then
/// **deletes** the pause row, so the pause re-check finds nothing. Enforcement
/// proceeds on the scan-time deadline. It times the task out just as its
/// deadline was extended. On this workflow path, that seals the entire
/// execution `TIMED_OUT`, which AC3/AC4 forbid.
///
/// The advisory lock makes the order deterministic. The enforcer scans, then
/// blocks on the queue lock. Meanwhile the held transaction performs the
/// `scheduled_at` shift that `resume_queue` performs, and commits.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_resume_shift_after_the_scan_suppresses_the_stale_timeout() {
    use diesel_async::RunQueryDsl;

    let (url, _c) = setup_db_url().await;
    let mut conn = connect(&url).await;
    let q = unique_queue("stale-scan");
    let (qk1, qk2) = autumn_harvest::queue_pause::queue_lock_keys(&q);

    let exec_id = insert_execution(&mut conn).await;
    let mut params = EnqueueParams::new(&q, TaskType::Workflow, serde_json::json!({}));
    params.workflow_exec_id = Some(exec_id);
    let task_id = queue::enqueue(&mut conn, &params).await.expect("enqueue");

    diesel::sql_query(
        "UPDATE harvest_task_queue \
         SET scheduled_at = NOW() - INTERVAL '1 hour', \
             schedule_to_start = INTERVAL '1 second' \
         WHERE id = $1",
    )
    .bind::<diesel::sql_types::Uuid, _>(task_id)
    .execute(&mut conn)
    .await
    .expect("make the workflow task timeout-eligible");

    // Hold the queue lock so the enforcer's scan lands first and its
    // per-row enforcement blocks, standing in for the batch delay.
    let mut shifter = connect(&url).await;
    shifter.batch_execute("BEGIN").await.expect("begin");
    diesel::sql_query(autumn_harvest::queue_pause::lock_queue_for_pause_query())
        .bind::<diesel::sql_types::Integer, _>(qk1)
        .bind::<diesel::sql_types::Integer, _>(qk2)
        .execute(&mut shifter)
        .await
        .expect("take the queue lock");

    let url_for_enforcer = url.clone();
    let enforcer = tokio::spawn(async move {
        let mut conn = connect(&url_for_enforcer).await;
        autumn_harvest::timeout::enforce_timeouts_once(
            &mut conn,
            &autumn_harvest::telemetry::NoOpMetrics,
            std::time::Duration::from_secs(60),
            &None,
            &[],
            None,
            None,
            60,
            &autumn_harvest::payload_codec::PayloadCodecs::default(),
            0,
        )
        .await
    });

    tokio::time::sleep(std::time::Duration::from_millis(500)).await;

    // The row mutation that `resume_queue` performs to credit held time back.
    // It commits while the enforcer is blocked on the queue lock. It leaves NO
    // pause row for the re-check to find.
    diesel::sql_query(
        "UPDATE harvest_task_queue SET scheduled_at = NOW() + INTERVAL '1 hour' WHERE id = $1",
    )
    .bind::<diesel::sql_types::Uuid, _>(task_id)
    .execute(&mut shifter)
    .await
    .expect("credit the held time back");
    shifter.batch_execute("COMMIT").await.expect("commit shift");

    let _ = enforcer.await.expect("join");

    #[derive(diesel::QueryableByName)]
    struct StateRow {
        #[diesel(sql_type = diesel::sql_types::Text)]
        state: String,
    }

    let task: StateRow = diesel::sql_query("SELECT state FROM harvest_task_queue WHERE id = $1")
        .bind::<diesel::sql_types::Uuid, _>(task_id)
        .get_result(&mut conn)
        .await
        .expect("load task");
    assert_eq!(
        task.state, "PENDING",
        "a task whose deadline was credited forward before enforcement reached it \
         must not be failed on the stale scan result"
    );

    let execution: StateRow =
        diesel::sql_query("SELECT state FROM harvest_workflow_executions WHERE id = $1")
            .bind::<diesel::sql_types::Uuid, _>(exec_id)
            .get_result(&mut conn)
            .await
            .expect("load execution");
    assert_ne!(
        execution.state, "TIMED_OUT",
        "sealing the whole execution on a credited-forward deadline is the AC3/AC4 violation"
    );
}

/// Issue #619: a row whose enqueue *executed* before the pause but *committed*
/// after the primary resume shift's snapshot must still be credited.
///
/// The `created_at` vs `paused_at` partition alone could not reach this case.
/// The partition is total and visibility-independent. Every due `PENDING` row
/// belongs to exactly one side whenever it becomes visible. But totality of the
/// *predicates* is not coverage by the *passes*. Such a row is on pass 1's side
/// (`created_at < paused_at`) yet invisible to pass 1's snapshot. The old
/// pass 2 excluded it by re-testing that predicate. Neither pass credited it. It
/// thawed with its whole held wait, open to an immediate `schedule_to_start`
/// failure. The shift exists to prevent exactly that AC3/AC4 failure.
///
/// The race is sequenced, not left to chance. A second connection holds the
/// enqueue open across pass 1 and commits before pass 2. The two statements
/// use exactly the binds that `resume_queue` uses.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_pre_pause_enqueue_committing_after_the_first_pass_is_still_credited() {
    use diesel_async::RunQueryDsl;

    #[derive(diesel::QueryableByName)]
    struct PausedAtRow {
        #[diesel(sql_type = diesel::sql_types::Timestamptz)]
        #[diesel(deserialize_as = autumn_harvest::time::sql::SqlTimestamp)]
        paused_at: jiff::Timestamp,
    }

    let (url, _c) = setup_db_url().await;
    let mut driver = connect(&url).await;
    let mut slow = connect(&url).await;
    let q = unique_queue("late-commit");

    // An ordinary pre-pause task the primary pass WILL see. Its presence is what
    // makes the exclusion set non-empty, so this also proves the id-exclusion
    // does not double-shift a row pass 1 already credited.
    let visible = enqueue_activity(&mut driver, &q, None).await;
    backdate_scheduled_at(&mut driver, visible, 7200).await;

    // The slow enqueue: INSERT executes now (so `created_at` will predate the
    // pause once we backdate it), but the transaction stays open across pass 1.
    diesel::sql_query("BEGIN")
        .execute(&mut slow)
        .await
        .expect("open the slow enqueue transaction");
    let late_commit = enqueue_activity(&mut slow, &q, None).await;
    diesel::sql_query(
        "UPDATE harvest_task_queue \
         SET created_at = NOW() - INTERVAL '2 hours', \
             scheduled_at = NOW() - INTERVAL '2 hours' \
         WHERE id = $1",
    )
    .bind::<diesel::sql_types::Uuid, _>(late_commit)
    .execute(&mut slow)
    .await
    .expect("age the uncommitted row onto the primary pass's side");

    // Hold for an hour: created_at (2h ago) < paused_at (1h ago), so this row is
    // squarely on the PRIMARY pass's side of the partition.
    queue_pause::pause_queue(&mut driver, &q, "outage", "alice", None)
        .await
        .expect("pause");
    backdate_paused_at(&mut driver, &q, 3600).await;
    let paused_at =
        diesel::sql_query("SELECT paused_at FROM harvest_queue_pauses WHERE queue_name = $1")
            .bind::<diesel::sql_types::Text, _>(&q)
            .load::<PausedAtRow>(&mut driver)
            .await
            .expect("read paused_at")
            .into_iter()
            .next()
            .expect("the hold exists")
            .paused_at;

    // Pass 1. The slow enqueue is still uncommitted, so this cannot see it.
    let shifted: Vec<ShiftedTaskIdRow> =
        diesel::sql_query(queue_pause::resume_shift_scheduled_at_query())
            .bind::<diesel::sql_types::Text, _>(&q)
            .bind::<diesel::sql_types::Timestamptz, _>(paused_at.to_diesel())
            .load(&mut driver)
            .await
            .expect("primary shift");
    let shifted_ids: Vec<Uuid> = shifted.into_iter().map(|r| r.id).collect();
    assert_eq!(
        shifted_ids,
        vec![visible],
        "pass 1 must shift exactly the row it can see"
    );

    // The enqueue lands between the two snapshots — the whole point.
    diesel::sql_query("COMMIT")
        .execute(&mut slow)
        .await
        .expect("commit the slow enqueue");

    // Pass 2, excluding exactly what pass 1 reported.
    diesel::sql_query(queue_pause::resume_shift_late_arrivals_query())
        .bind::<diesel::sql_types::Text, _>(&q)
        .bind::<diesel::sql_types::Timestamptz, _>(paused_at.to_diesel())
        .bind::<diesel::sql_types::Array<diesel::sql_types::Uuid>, _>(&shifted_ids)
        .execute(&mut driver)
        .await
        .expect("second pass");

    driver.batch_execute("COMMIT").await.expect("commit resume");

    // Both rows were due 2h ago and held for 1h. So both keep the 1h of wait
    // accrued *before* the hold, and none of the hold itself.
    let late_age =
        (jiff::Timestamp::now() - scheduled_at(&mut driver, late_commit).await).as_secs();
    assert!(
        (3540..=3660).contains(&late_age),
        "a pre-pause enqueue that committed after the primary pass must still be \
         credited the held hour; got {late_age}s (uncredited would be ~7200s)"
    );

    let visible_age = (jiff::Timestamp::now() - scheduled_at(&mut driver, visible).await).as_secs();
    assert!(
        (3540..=3660).contains(&visible_age),
        "the row pass 1 already shifted must be excluded from pass 2, not shifted \
         a second time; got {visible_age}s"
    );
}

/// The backlog scan's own duration must be credited back on resume.
///
/// The queue becomes effectively held the instant `lock_queue_for_pause` is
/// granted. The claim barrier `try_lock_queue_for_claim` takes the **shared**
/// mode of that very key. So from then on every claim fails its `try` and gives
/// the task back. An earlier revision still stamped `paused_at` *after* the
/// `held_task_count_query` backlog `COUNT(*)`. Its premise was that claimers
/// share neither the lock nor visibility of the uncommitted pause row. The
/// barrier made that premise false. That scan is unbounded in principle on a
/// large `PENDING` backlog. So its whole duration was held but uncredited. A task
/// with a short `schedule_to_start` could time out immediately after the thaw,
/// for time that the pause transaction itself blocked it.
///
/// Made deterministic, not left to chance. A second connection holds an
/// `ACCESS EXCLUSIVE` lock on `harvest_task_queue`. That blocks the `COUNT(*)`,
/// because a plain `SELECT` waits on that lock. It leaves the advisory lock and
/// the `harvest_queue_pauses` insert untouched. So the pause stalls *exactly*
/// in the window under test.
#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn pause_credits_the_backlog_scan_interval() {
    use diesel_async::RunQueryDsl;

    const BLOCK_SECS: u64 = 3;

    let (url, _c) = setup_db_url().await;
    let mut conn = connect(&url).await;
    conn.batch_execute("DELETE FROM harvest_queue_pauses")
        .await
        .expect("scrub pauses");

    let q = unique_queue("scanstamp");
    let task = enqueue_activity(&mut conn, &q, None).await;
    backdate_scheduled_at(&mut conn, task, 100).await;

    // Block the backlog COUNT(*) — and nothing else the pause touches.
    let mut blocker = connect(&url).await;
    blocker
        .batch_execute("BEGIN; LOCK TABLE harvest_task_queue IN ACCESS EXCLUSIVE MODE")
        .await
        .expect("hold the task table");

    let pause_url = url.clone();
    let pause_queue_name = q.clone();
    let pausing = tokio::spawn(async move {
        let mut c = connect(&pause_url).await;
        queue_pause::pause_queue(&mut c, &pause_queue_name, "scan stall", "alice", None)
            .await
            .expect("pause")
    });

    // Let the pause take the advisory lock, read the clock, and park on the scan.
    tokio::time::sleep(std::time::Duration::from_secs(BLOCK_SECS)).await;

    // The instant just before the scan can proceed. A correctly-stamped
    // `paused_at` was taken ~BLOCK_SECS ago and so sits strictly before this.
    #[derive(diesel::QueryableByName)]
    struct NowRow {
        #[diesel(sql_type = diesel::sql_types::Timestamptz)]
        #[diesel(deserialize_as = autumn_harvest::time::sql::SqlTimestamp)]
        now: jiff::Timestamp,
    }
    let unblock_at: NowRow = diesel::sql_query("SELECT clock_timestamp() AS now")
        .get_result(&mut conn)
        .await
        .expect("read the unblock instant");

    blocker.batch_execute("COMMIT").await.expect("release");
    let outcome = pausing.await.expect("the pause task must not panic");

    let lead = autumn_harvest::time::num_milliseconds(unblock_at.now - outcome.paused_at);
    assert!(
        lead >= (BLOCK_SECS as i64 - 1) * 1000,
        "paused_at must be stamped when the queue actually became held (at lock \
         acquisition, ~{BLOCK_SECS}s before the scan could run), not after the \
         scan — otherwise the whole held-but-blocked interval is credited to \
         nobody and a short schedule_to_start fails the task right after the \
         thaw. paused_at leads the unblock instant by only {lead}ms"
    );

    // And the credit is real: resuming restores the pre-pause wait without
    // charging the task for the scan stall.
    queue_pause::resume_queue(&mut conn, &q, "alice")
        .await
        .expect("resume");
    let wait = (jiff::Timestamp::now() - scheduled_at(&mut conn, task).await).as_secs();
    assert!(
        (99..=103).contains(&wait),
        "the task's 100s pre-pause wait must survive the thaw, with the held scan \
         interval credited back; apparent wait {wait}s"
    );
}

/// A timeout enforcement must not stall dispatch on an unpaused queue.
///
/// The `schedule_to_start` enforcer takes the queue advisory lock, so a pause
/// committing after its scan still suppresses the timeout. It originally took
/// the **exclusive** mode, the same one `pause_queue`/`resume_queue` take. With
/// the claim barrier that is a dispatch outage. `try_lock_queue_for_claim`
/// takes the **shared** mode of that key on every claim, and exclusive blocks
/// shared. So during the whole enforcement transaction every claim on the
/// queue fails its `try`. Each releases its task, on a queue with no pause at
/// all. The workflow sibling holds the lock across `append_events`, the
/// parent-close cascade and trigger evaluation. So a backlog of expired tasks
/// can halt unrelated work repeatedly.
///
/// Shared mode is exactly enough. It still excludes the exclusive pause/resume,
/// which gives the order the re-check depends on. It is compatible with the
/// claim barrier.
///
/// Both halves are asserted. Dropping the lock entirely would also make the
/// first half pass. But it would silently destroy the pause-suppression
/// guarantee: a pause committed after the scan still suppresses the timeout.
///
/// Parking the enforcer *inside* the window is the whole difficulty. A table
/// lock on `harvest_queue_pauses` does not work. `find_timed_out_tasks` reads
/// that table for the scan's own carve-out. So the enforcer blocks in the scan,
/// *before* it takes the advisory lock. The probes then measure nothing. The
/// second half passes only because of the probe connection's own shared lock.
/// So the test parks the enforcer on the **execution row**. The enforcer takes
/// the advisory lock and clears both re-checks. Only then does it call
/// `lock_workflow_execution_row_and_load_history`. A `FOR UPDATE` hold on that
/// row elsewhere stalls it with the queue lock held. The scan takes no
/// execution-row locks, so it still runs to completion.
#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn timeout_enforcement_does_not_block_claims_on_an_unpaused_queue() {
    use diesel_async::RunQueryDsl;

    let (url, _c) = setup_db_url().await;
    let mut conn = connect(&url).await;
    conn.batch_execute("DELETE FROM harvest_queue_pauses")
        .await
        .expect("scrub pauses");

    // An expired schedule_to_start task on a queue that is NOT paused.
    let q = unique_queue("sharedlock");
    let (qk1, qk2) = autumn_harvest::queue_pause::queue_lock_keys(&q);
    let exec_id = insert_execution(&mut conn).await;
    let mut params = EnqueueParams::new(&q, TaskType::Activity, serde_json::json!({}));
    params.workflow_exec_id = Some(exec_id);
    params.activity_name = Some("noop".to_string());
    params.activity_id = Some(Uuid::new_v4());
    params.schedule_to_start = Some(jiff::SignedDuration::from_secs(1));
    let task_id = queue::enqueue(&mut conn, &params).await.expect("enqueue");
    backdate_scheduled_at(&mut conn, task_id, 3600).await;

    // Park the enforcer with the advisory lock held: it clears both re-checks and
    // then row-locks the execution, which this holder owns for the duration.
    let mut blocker = connect(&url).await;
    blocker.batch_execute("BEGIN").await.expect("blocker begin");
    diesel::sql_query("SELECT id FROM harvest_workflow_executions WHERE id = $1 FOR UPDATE")
        .bind::<diesel::sql_types::Uuid, _>(exec_id)
        .execute(&mut blocker)
        .await
        .expect("hold the execution row");

    let enforcer_url = url.clone();
    let enforcer = tokio::spawn(async move {
        let mut c = connect(&enforcer_url).await;
        autumn_harvest::timeout::enforce_timeouts_once(
            &mut c,
            &autumn_harvest::telemetry::NoOpMetrics,
            std::time::Duration::from_secs(60),
            &None,
            &[],
            None,
            None,
            60,
            &autumn_harvest::payload_codec::PayloadCodecs::default(),
            0,
        )
        .await
    });

    // Let it reach (and park inside) the locked window.
    tokio::time::sleep(std::time::Duration::from_millis(1500)).await;

    #[derive(diesel::QueryableByName)]
    struct AcquiredRow {
        #[diesel(sql_type = diesel::sql_types::Bool)]
        acquired: bool,
    }

    // Half 1 — a claim's barrier must still succeed. This is the shared/shared
    // pair; under the exclusive lock it returns false and the claim is released.
    let mut claimer = connect(&url).await;
    claimer.batch_execute("BEGIN").await.expect("claimer begin");
    let claim_barrier: AcquiredRow =
        diesel::sql_query(autumn_harvest::queue_pause::try_lock_queue_for_claim_query())
            .bind::<diesel::sql_types::Integer, _>(qk1)
            .bind::<diesel::sql_types::Integer, _>(qk2)
            .get_result(&mut claimer)
            .await
            .expect("probe the claim barrier");
    assert!(
        claim_barrier.acquired,
        "a timeout enforcement must not block claims on an unpaused queue: the \
         claim barrier takes the SHARED mode of the queue key, so an enforcement \
         holding it EXCLUSIVELY silently stops dispatch for its whole transaction"
    );
    // Drop it before probing the exclusive side, or half 2 would be satisfied by
    // this probe's own shared lock rather than by the enforcer's.
    claimer
        .batch_execute("ROLLBACK")
        .await
        .expect("claimer end");

    // Half 2 — pause/resume must still be excluded. Probed with the non-blocking
    // TRY exclusive so the assertion is deterministic rather than a timeout.
    let mut pauser = connect(&url).await;
    pauser.batch_execute("BEGIN").await.expect("pauser begin");
    let pause_lock: AcquiredRow =
        diesel::sql_query("SELECT pg_try_advisory_xact_lock($1, $2) AS acquired")
            .bind::<diesel::sql_types::Integer, _>(qk1)
            .bind::<diesel::sql_types::Integer, _>(qk2)
            .get_result(&mut pauser)
            .await
            .expect("probe the exclusive pause lock");
    assert!(
        !pause_lock.acquired,
        "the shared re-check lock must still exclude the exclusive pause/resume, \
         or a pause could commit between the enforcer's re-check and its own \
         commit and the task would be timed out because its queue was paused"
    );

    pauser.batch_execute("ROLLBACK").await.expect("pauser end");
    blocker.batch_execute("COMMIT").await.expect("release");
    enforcer
        .await
        .expect("the enforcer task must not panic")
        .expect("enforcement must succeed");
}

/// A `schedule_to_start` sweep must not deadlock a concurrent per-execution
/// resume.
///
/// The documented `harvest_task_queue` order is **execution row -> task row**.
/// `resume_workflow_execution` follows it. It holds the execution row
/// `FOR UPDATE`, then shifts this execution's task rows with a plain, *waiting*
/// `UPDATE`. Unlike its external-task sibling, that shift has no `SKIP LOCKED`
/// escape. An earlier locked `schedule_to_start` re-read ran before the
/// execution lock and inverted the order. So enforcement held a task row while
/// it waited on the execution row. At the same time the resume held the
/// execution row and waited on that task row. Postgres detects the cycle
/// and aborts one side. That fails either the timeout sweep or the operator's
/// resume.
///
/// Sequenced deterministically, not raced. A holder takes the execution row
/// `FOR UPDATE`, standing in for a resume that has just entered its
/// transaction. The enforcer starts and must reach the execution row. A
/// `FOR UPDATE NOWAIT` probe from a third connection then proves that the
/// enforcer does NOT hold the task row while it waits. Under the inverted
/// order, that probe fails with `lock_not_available`. That state closes the
/// deadlock cycle.
#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn schedule_to_start_sweep_does_not_hold_a_task_row_while_awaiting_the_execution() {
    use diesel_async::RunQueryDsl;

    let (url, _c) = setup_db_url().await;
    let mut conn = connect(&url).await;
    conn.batch_execute("DELETE FROM harvest_queue_pauses")
        .await
        .expect("scrub pauses");

    let q = unique_queue("lockorder");
    let exec_id = insert_execution(&mut conn).await;
    let mut params = EnqueueParams::new(&q, TaskType::Activity, serde_json::json!({}));
    params.workflow_exec_id = Some(exec_id);
    params.activity_name = Some("noop".to_string());
    params.activity_id = Some(Uuid::new_v4());
    params.schedule_to_start = Some(jiff::SignedDuration::from_secs(1));
    let task_id = queue::enqueue(&mut conn, &params).await.expect("enqueue");
    backdate_scheduled_at(&mut conn, task_id, 3600).await;

    // Stand in for a resume that has entered its transaction: hold the
    // EXECUTION row, the first lock that path takes.
    let mut holder = connect(&url).await;
    holder.batch_execute("BEGIN").await.expect("holder begin");
    diesel::sql_query("SELECT id FROM harvest_workflow_executions WHERE id = $1 FOR UPDATE")
        .bind::<diesel::sql_types::Uuid, _>(exec_id)
        .execute(&mut holder)
        .await
        .expect("hold the execution row");

    let enforcer_url = url.clone();
    let enforcer = tokio::spawn(async move {
        let mut c = connect(&enforcer_url).await;
        autumn_harvest::timeout::enforce_timeouts_once(
            &mut c,
            &autumn_harvest::telemetry::NoOpMetrics,
            std::time::Duration::from_secs(60),
            &None,
            &[],
            None,
            None,
            60,
            &autumn_harvest::payload_codec::PayloadCodecs::default(),
            0,
        )
        .await
    });

    // Give the enforcer time to reach (and block on) the execution row.
    tokio::time::sleep(std::time::Duration::from_millis(1500)).await;

    // The task row must still be free. Under the inverted order the enforcer
    // would already hold it while waiting on the execution row above — the
    // second edge of the deadlock cycle.
    let mut probe = connect(&url).await;
    probe.batch_execute("BEGIN").await.expect("probe begin");
    let task_free =
        diesel::sql_query("SELECT id FROM harvest_task_queue WHERE id = $1 FOR UPDATE NOWAIT")
            .bind::<diesel::sql_types::Uuid, _>(task_id)
            .execute(&mut probe)
            .await
            .is_ok();
    probe.batch_execute("ROLLBACK").await.expect("probe end");

    assert!(
        task_free,
        "the schedule_to_start sweep is holding a task row while waiting on the \
         execution row: that inverts the documented execution-row -> task-row \
         order and forms an ABBA cycle with resume_workflow_execution, which \
         holds the execution row and then waits on this execution's task rows"
    );

    holder.batch_execute("COMMIT").await.expect("release");
    enforcer
        .await
        .expect("the enforcer task must not panic")
        .expect("enforcement must succeed once the execution row is free");
}
