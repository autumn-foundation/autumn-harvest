#![cfg(feature = "db")]
// The inline test holds the admission gate guard over its fire, as the
// other trigger suites do.
#![allow(clippy::await_holding_lock)]
//! An erasure reaches each completion-trigger target of the erased run.
//!
//! A started fire copies the mapped source output into the target run. The
//! target keeps that copy in its input, its history, its task rows and
//! maybe its output. So an erasure of the source also erases each terminal
//! run of the target key in the source tenant. The key is
//! `completion-trigger-{trigger}-{source}`.
//!
//! - A target that is not terminal, or under an active hold, is a skip.
//! - A target whose erasure fails is a failure. The source still erases.
//! - The cascade follows a chain of triggers and stops on a cycle.
//! - A run of the key in another tenant never changes.
//!
//! The `SQLite` twins are in `completion_trigger/erasure.rs` and
//! `completion_trigger/outbox.rs` of that crate.
//!
//! Execution: set `HARVEST_TEST_DATABASE_URL` to a migrated Postgres to run
//! against it directly. Otherwise a testcontainers Postgres starts with the
//! full migration bundle.

use autumn_harvest::completion_trigger::{
    TerminalState, enforce_completion_triggers_outbox, evaluate_triggers_for_execution,
    target_workflow_id,
};
use autumn_harvest::erase::{EraseOutcome, erase_workflow_payloads, erasure_tombstone};
use autumn_harvest::shard::{ShardRouter, ShardedDbPool, install_global_router};
use autumn_harvest::telemetry::NoOpMetrics;
use autumn_harvest::types::{ExecutionId, ShardId};
use diesel::sql_types::{BigInt, Jsonb, Nullable, Text, Uuid as SqlUuid};
use diesel_async::{AsyncConnection, AsyncPgConnection, RunQueryDsl};
use serde_json::{Value, json};
use testcontainers::ContainerAsync;
use testcontainers::ImageExt;
use testcontainers_modules::postgres::Postgres;
use testcontainers_modules::testcontainers::runners::AsyncRunner;
use uuid::Uuid;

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

async fn connect() -> (AsyncPgConnection, Option<ContainerAsync<Postgres>>, String) {
    let (url, container) = setup_database().await;
    let conn = AsyncPgConnection::establish(&url).await.expect("connect");
    (conn, container, url)
}

fn pii() -> Value {
    json!({ "email": PII })
}

/// A workflow type name that no other test uses.
fn unique(prefix: &str) -> String {
    format!("{prefix}_{}", Uuid::new_v4().simple())
}

/// One stored run that a test writes.
struct Run<'a> {
    name: &'a str,
    workflow_id: &'a str,
    state: &'a str,
    tenant: Option<&'a str>,
    /// The source run that a trigger started this run from.
    linked_to: Option<ExecutionId>,
}

impl<'a> Run<'a> {
    const fn completed(name: &'a str, workflow_id: &'a str) -> Self {
        Self {
            name,
            workflow_id,
            state: "COMPLETED",
            tenant: None,
            linked_to: None,
        }
    }

    const fn target_of(mut self, source: ExecutionId) -> Self {
        self.linked_to = Some(source);
        self
    }

    const fn tenant(mut self, tenant: &'a str) -> Self {
        self.tenant = Some(tenant);
        self
    }

    const fn state(mut self, state: &'a str) -> Self {
        self.state = state;
        self
    }
}

/// Insert `run` with a PII input and output, one event and one task row
/// that hold the PII. Returns its id.
async fn insert_run(conn: &mut AsyncPgConnection, run: &Run<'_>) -> ExecutionId {
    let exec = ExecutionId::new_for_shard(ShardId::new(0));
    insert_run_as(conn, exec, 0, run).await;
    exec
}

/// Insert `run` as `exec` on `shard`.
async fn insert_run_as(conn: &mut AsyncPgConnection, exec: ExecutionId, shard: i32, run: &Run<'_>) {
    let terminal = autumn_harvest::erase::is_terminal_state(run.state);
    diesel::sql_query(
        "INSERT INTO harvest_workflow_executions
            (id, workflow_name, workflow_id, shard_id, state, input, output, started_at,
             completed_at, tenant, start_source, start_source_ref)
         VALUES ($1, $2, $3, $4, $5, $6, $7, NOW(), CASE WHEN $8 THEN NOW() END, $9, $10, $11)",
    )
    .bind::<SqlUuid, _>(exec.as_uuid())
    .bind::<Text, _>(run.name)
    .bind::<Text, _>(run.workflow_id)
    .bind::<diesel::sql_types::Integer, _>(shard)
    .bind::<Text, _>(run.state)
    .bind::<Jsonb, _>(pii())
    .bind::<Nullable<Jsonb>, _>(terminal.then(pii))
    .bind::<diesel::sql_types::Bool, _>(terminal)
    .bind::<Nullable<Text>, _>(run.tenant)
    .bind::<Nullable<Text>, _>(run.linked_to.map(|_| "completion_trigger"))
    .bind::<Nullable<Text>, _>(run.linked_to.map(|source| source.to_string()))
    .execute(conn)
    .await
    .expect("insert execution");
    insert_pii_event(conn, exec, 0).await;
    diesel::sql_query(
        "INSERT INTO harvest_task_queue
            (id, workflow_exec_id, task_type, queue_name, state, input, output, scheduled_at,
             completed_at)
         VALUES ($1, $2, 'workflow', 'default', 'COMPLETED', $3, $3, NOW(), NOW())",
    )
    .bind::<SqlUuid, _>(Uuid::new_v4())
    .bind::<SqlUuid, _>(exec.as_uuid())
    .bind::<Jsonb, _>(pii())
    .execute(conn)
    .await
    .expect("insert task");
}

/// Insert one event of `exec` whose input holds the PII.
async fn insert_pii_event(conn: &mut AsyncPgConnection, exec: ExecutionId, event_id: i64) {
    diesel::sql_query(
        "INSERT INTO harvest_events (workflow_exec_id, event_id, event_type, event_data)
         VALUES ($1, $2, 'WorkflowStarted',
                 jsonb_build_object('type', 'WorkflowStarted',
                                    'data', jsonb_build_object('input', $3::jsonb)))",
    )
    .bind::<SqlUuid, _>(exec.as_uuid())
    .bind::<BigInt, _>(event_id)
    .bind::<Jsonb, _>(pii())
    .execute(conn)
    .await
    .expect("insert event");
}

/// Write the fires row of a started target, as a fire does.
async fn insert_fire(
    conn: &mut AsyncPgConnection,
    source: ExecutionId,
    trigger: Uuid,
    target_name: &str,
    target_shard: i32,
) {
    diesel::sql_query(
        "INSERT INTO harvest_completion_trigger_fires
            (source_exec_id, trigger_id, fired_at, outcome, target_shard, target_workflow_name)
         VALUES ($1, $2, NOW(), NULL, $3, $4)",
    )
    .bind::<SqlUuid, _>(source.as_uuid())
    .bind::<SqlUuid, _>(trigger)
    .bind::<diesel::sql_types::Integer, _>(target_shard)
    .bind::<Text, _>(target_name)
    .execute(conn)
    .await
    .expect("insert fire");
}

/// A completed source of `source_name` and a completed target that a
/// trigger started from it. Returns `(trigger, source, target)`.
async fn source_and_target(
    conn: &mut AsyncPgConnection,
    source_name: &str,
    target_name: &str,
    target_state: &str,
) -> (Uuid, ExecutionId, ExecutionId) {
    let source = insert_run(
        conn,
        &Run::completed(source_name, &unique("ct-erase-source")),
    )
    .await;
    let trigger = Uuid::new_v4();
    let key = target_workflow_id(trigger, source);
    let target = insert_run(
        conn,
        &Run::completed(target_name, &key)
            .target_of(source)
            .state(target_state),
    )
    .await;
    insert_fire(conn, source, trigger, target_name, 0).await;
    (trigger, source, target)
}

/// One run id that a test reads back.
#[derive(diesel::QueryableByName)]
struct Id {
    #[diesel(sql_type = SqlUuid)]
    id: Uuid,
}

#[derive(diesel::QueryableByName)]
struct Payloads {
    #[diesel(sql_type = Jsonb)]
    input: Value,
    #[diesel(sql_type = Nullable<Jsonb>)]
    output: Option<Value>,
}

/// The input and the output of the run row `exec`.
async fn payloads(conn: &mut AsyncPgConnection, exec: ExecutionId) -> (Value, Option<Value>) {
    let row =
        diesel::sql_query("SELECT input, output FROM harvest_workflow_executions WHERE id = $1")
            .bind::<SqlUuid, _>(exec.as_uuid())
            .get_result::<Payloads>(conn)
            .await
            .expect("read run");
    (row.input, row.output)
}

#[derive(diesel::QueryableByName)]
struct Count {
    #[diesel(sql_type = BigInt)]
    n: i64,
}

/// The number of rows of `sql` with `exec` bound to `$1`.
async fn count(conn: &mut AsyncPgConnection, sql: &str, exec: ExecutionId) -> i64 {
    diesel::sql_query(sql)
        .bind::<SqlUuid, _>(exec.as_uuid())
        .get_result::<Count>(conn)
        .await
        .expect("count")
        .n
}

/// The number of events of `exec` that still hold the PII.
async fn events_with_pii(conn: &mut AsyncPgConnection, exec: ExecutionId) -> i64 {
    count(
        conn,
        "SELECT COUNT(*) AS n FROM harvest_events
          WHERE workflow_exec_id = $1 AND event_data::text LIKE '%alice@example.com%'",
        exec,
    )
    .await
}

/// The number of task rows of `exec` that still hold the PII.
async fn tasks_with_pii(conn: &mut AsyncPgConnection, exec: ExecutionId) -> i64 {
    count(
        conn,
        "SELECT COUNT(*) AS n FROM harvest_task_queue
          WHERE workflow_exec_id = $1
            AND (input::text LIKE '%alice@example.com%'
                 OR COALESCE(output::text, '') LIKE '%alice@example.com%')",
        exec,
    )
    .await
}

/// Check that each stored copy of the PII of `exec` is gone.
async fn assert_erased(conn: &mut AsyncPgConnection, exec: ExecutionId, label: &str) {
    let (input, output) = payloads(conn, exec).await;
    assert_eq!(
        input,
        erasure_tombstone(),
        "{label}: the input is a tombstone"
    );
    assert_eq!(
        output,
        Some(erasure_tombstone()),
        "{label}: the output is a tombstone"
    );
    assert_eq!(
        events_with_pii(conn, exec).await,
        0,
        "{label}: no event keeps the PII"
    );
    assert_eq!(
        tasks_with_pii(conn, exec).await,
        0,
        "{label}: no task row keeps the PII"
    );
}

/// Check that `exec` keeps its PII input and its PII event.
async fn assert_untouched(conn: &mut AsyncPgConnection, exec: ExecutionId, label: &str) {
    let (input, _) = payloads(conn, exec).await;
    assert_eq!(input, pii(), "{label}: the input is unchanged");
    assert!(
        events_with_pii(conn, exec).await > 0,
        "{label}: the events are unchanged"
    );
}

/// The ids of the erased trigger targets of `outcome`.
fn target_ids(outcome: &EraseOutcome) -> Vec<String> {
    outcome
        .trigger_targets
        .iter()
        .map(|target| target.outcome.execution_id.clone())
        .collect()
}

/// Check that no node of `outcome` tombstoned a new field.
fn assert_nothing_new(outcome: &EraseOutcome) {
    assert_eq!(outcome.fields_tombstoned, 0, "{outcome:?}");
    assert_eq!(outcome.events_scrubbed, 0, "{outcome:?}");
    for child in &outcome.children {
        assert_nothing_new(child);
    }
    for target in &outcome.trigger_targets {
        assert_nothing_new(&target.outcome);
    }
}

// ── AC1: inline and relayed targets ─────────────────────────────────────────

/// A source with one same-shard trigger starts its target inline, in the
/// terminal transaction. An erasure of the source erases the target too. The
/// `SQLite` twin is `an_erasure_reaches_the_inline_trigger_target`.
#[tokio::test]
async fn an_erasure_reaches_an_inline_trigger_target() {
    let _guard = crate::admission_gate_authoritative_tests::TEST_SERIAL
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    let (mut conn, _container, _url) = connect().await;
    install_global_router(ShardRouter::single());
    let source_name = unique("ct_inline_source");
    let target_name = unique("ct_inline_target");
    let trigger = Uuid::new_v4();
    diesel::sql_query(
        "INSERT INTO harvest_completion_triggers
            (id, source_workflow_name, terminal_states, target_workflow_name, input_mapping)
         VALUES ($1, $2, '[\"Completed\"]'::jsonb, $3, '{\"type\":\"Passthrough\"}'::jsonb)",
    )
    .bind::<SqlUuid, _>(trigger)
    .bind::<Text, _>(&source_name)
    .bind::<Text, _>(&target_name)
    .execute(&mut conn)
    .await
    .expect("insert trigger");
    let source = insert_run(
        &mut conn,
        &Run::completed(&source_name, &unique("ct-inline-source")),
    )
    .await;
    let deferred =
        evaluate_triggers_for_execution(&mut conn, source, TerminalState::Completed, None)
            .await
            .expect("evaluate");
    assert!(deferred.is_empty(), "a same-shard target starts inline");
    let target = ExecutionId::from_uuid(
        diesel::sql_query("SELECT id FROM harvest_workflow_executions WHERE workflow_id = $1")
            .bind::<Text, _>(target_workflow_id(trigger, source))
            .get_result::<Id>(&mut conn)
            .await
            .expect("the trigger started the target")
            .id,
    );
    assert_eq!(
        payloads(&mut conn, target).await.0,
        pii(),
        "the target copies the PII"
    );
    diesel::sql_query(
        "UPDATE harvest_workflow_executions
            SET state = 'COMPLETED', output = $2, completed_at = NOW()
          WHERE id = $1",
    )
    .bind::<SqlUuid, _>(target.as_uuid())
    .bind::<Jsonb, _>(pii())
    .execute(&mut conn)
    .await
    .expect("complete the target");
    insert_pii_event(&mut conn, target, 1000).await;

    let outcome = erase_workflow_payloads(&mut conn, source, "gdpr-trigger-target")
        .await
        .expect("the erasure succeeds");

    assert_eq!(outcome.trigger_targets.len(), 1, "{outcome:?}");
    assert_eq!(outcome.trigger_targets[0].trigger_id, trigger.to_string());
    assert_eq!(target_ids(&outcome), vec![target.to_string()]);
    assert_erased(&mut conn, source, "source").await;
    assert_erased(&mut conn, target, "target").await;
}

/// A start that waited in the outbox starts its target on relay. An erasure
/// after the relay finds no waiting start, and still reaches the target.
/// The `SQLite` twin is `an_erasure_reaches_a_relayed_trigger_target`.
#[tokio::test]
async fn an_erasure_reaches_a_relayed_trigger_target() {
    let (mut conn, _container, url) = connect().await;
    let target_name = unique("ct_relayed_target");
    let source = insert_run(
        &mut conn,
        &Run::completed(&unique("ct_relayed_source"), &unique("ct-relayed-source")),
    )
    .await;
    let trigger = Uuid::new_v4();
    let key = target_workflow_id(trigger, source);
    insert_fire(&mut conn, source, trigger, &target_name, 0).await;
    diesel::sql_query(
        "INSERT INTO harvest_completion_trigger_outbox
            (id, source_exec_id, trigger_id, target_shard, target_workflow_name,
             target_workflow_id, target_input, queue_name, priority, max_workflow_input_bytes)
         VALUES ($1, $2, $3, 0, $4, $5, $6, 'default', '\"normal\"'::jsonb, 0)",
    )
    .bind::<SqlUuid, _>(Uuid::new_v4())
    .bind::<SqlUuid, _>(source.as_uuid())
    .bind::<SqlUuid, _>(trigger)
    .bind::<Text, _>(&target_name)
    .bind::<Text, _>(&key)
    .bind::<Jsonb, _>(pii())
    .execute(&mut conn)
    .await
    .expect("insert outbox row");

    install_global_router(ShardRouter::single());
    let pool = Some(ShardedDbPool::single(build_test_pool(&url)));
    enforce_completion_triggers_outbox(&mut conn, &NoOpMetrics, &pool, &[ShardId::new(0)])
        .await
        .expect("relay");
    let target = ExecutionId::from_uuid(
        diesel::sql_query("SELECT id FROM harvest_workflow_executions WHERE workflow_id = $1")
            .bind::<Text, _>(&key)
            .get_result::<Id>(&mut conn)
            .await
            .expect("the relay started the target")
            .id,
    );
    diesel::sql_query(
        "UPDATE harvest_workflow_executions
            SET state = 'COMPLETED', output = $2, completed_at = NOW()
          WHERE id = $1",
    )
    .bind::<SqlUuid, _>(target.as_uuid())
    .bind::<Jsonb, _>(pii())
    .execute(&mut conn)
    .await
    .expect("complete the target");
    insert_pii_event(&mut conn, target, 1000).await;

    let outcome = erase_workflow_payloads(&mut conn, source, "gdpr-relayed-target")
        .await
        .expect("the erasure succeeds");

    assert_eq!(outcome.trigger_outbox_rows_deleted, 0, "{outcome:?}");
    assert_eq!(
        target_ids(&outcome),
        vec![target.to_string()],
        "{outcome:?}"
    );
    assert_erased(&mut conn, target, "relayed target").await;
}

// ── AC2: skips and failures ─────────────────────────────────────────────────

/// A target that is still live is a skip. The source still erases. The
/// `SQLite` twin has the same name.
#[tokio::test]
async fn a_live_trigger_target_is_skipped_and_the_source_still_erases() {
    let (mut conn, _container, _url) = connect().await;
    let (trigger, source, target) = source_and_target(
        &mut conn,
        &unique("ct_live_source"),
        &unique("ct_live_target"),
        "RUNNING",
    )
    .await;

    let outcome = erase_workflow_payloads(&mut conn, source, "gdpr-live-target")
        .await
        .expect("the erasure succeeds");

    assert!(outcome.execution_row_scrubbed, "{outcome:?}");
    assert_eq!(payloads(&mut conn, source).await.0, erasure_tombstone());
    let skipped = serde_json::to_value(&outcome.skipped_trigger_targets).expect("serialize");
    assert_eq!(
        skipped,
        json!([{
            "trigger_id": trigger.to_string(),
            "execution_id": target.to_string(),
            "state": "RUNNING",
        }]),
        "{outcome:?}"
    );
    assert!(outcome.trigger_targets.is_empty(), "{outcome:?}");
    assert_untouched(&mut conn, target, "live target").await;
}

/// A terminal target under an active hold is a skip that names the hold.
/// The `SQLite` twin has the same name.
#[tokio::test]
async fn a_held_trigger_target_is_skipped_with_the_hold_reason() {
    let (mut conn, _container, _url) = connect().await;
    let (trigger, source, target) = source_and_target(
        &mut conn,
        &unique("ct_held_source"),
        &unique("ct_held_target"),
        "COMPLETED",
    )
    .await;
    diesel::sql_query(
        "UPDATE harvest_workflow_executions
            SET legal_hold_set_at = NOW(), legal_hold_reason = 'case-7'
          WHERE id = $1",
    )
    .bind::<SqlUuid, _>(target.as_uuid())
    .execute(&mut conn)
    .await
    .expect("hold the target");

    let outcome = erase_workflow_payloads(&mut conn, source, "gdpr-held-target")
        .await
        .expect("the erasure succeeds");

    assert_eq!(outcome.skipped_trigger_targets.len(), 1, "{outcome:?}");
    let skip = &outcome.skipped_trigger_targets[0];
    assert_eq!(skip.trigger_id, trigger.to_string());
    assert_eq!(skip.execution_id, target.to_string());
    assert_eq!(skip.state, "COMPLETED");
    assert_eq!(skip.reason.as_deref(), Some("legal hold (case-7)"));
    assert_untouched(&mut conn, target, "held target").await;
}

/// A target whose erasure fails is a failure of that target only. Its
/// writes roll back, and the source still erases. The `SQLite` twin has the
/// same name.
#[tokio::test]
async fn a_trigger_target_whose_erasure_fails_is_a_failure_and_the_source_still_erases() {
    let (mut conn, _container, _url) = connect().await;
    let (_trigger, source, target) = source_and_target(
        &mut conn,
        &unique("ct_fail_source"),
        &unique("ct_fail_target"),
        "COMPLETED",
    )
    .await;
    let tag = target.as_uuid().simple().to_string();
    let function = format!("ct_fail_target_{tag}");
    diesel::sql_query(format!(
        "CREATE FUNCTION {function}() RETURNS trigger LANGUAGE plpgsql AS $$
         BEGIN RAISE EXCEPTION 'boom'; END $$"
    ))
    .execute(&mut conn)
    .await
    .expect("create the failing function");
    diesel::sql_query(format!(
        "CREATE TRIGGER {function} BEFORE UPDATE ON harvest_workflow_executions
         FOR EACH ROW WHEN (OLD.id = '{target}') EXECUTE FUNCTION {function}()"
    ))
    .execute(&mut conn)
    .await
    .expect("create the failing trigger");

    let result = erase_workflow_payloads(&mut conn, source, "gdpr-failing-target").await;

    diesel::sql_query(format!(
        "DROP TRIGGER {function} ON harvest_workflow_executions"
    ))
    .execute(&mut conn)
    .await
    .expect("drop the failing trigger");
    diesel::sql_query(format!("DROP FUNCTION {function}()"))
        .execute(&mut conn)
        .await
        .expect("drop the failing function");

    let outcome = result.expect("the source erasure succeeds");
    assert_eq!(payloads(&mut conn, source).await.0, erasure_tombstone());
    assert!(
        outcome
            .failures
            .iter()
            .any(|failure| failure.execution_id == target.to_string()),
        "the failure names the target: {outcome:?}"
    );
    assert!(outcome.trigger_targets.is_empty(), "{outcome:?}");
    assert_untouched(&mut conn, target, "failed target").await;
}

// ── AC3: the tenant boundary ────────────────────────────────────────────────

/// A run of the target key in another tenant is never erased, and the
/// answer never names it. The `SQLite` twin has the same name.
#[tokio::test]
async fn a_run_of_the_target_key_in_another_tenant_is_never_erased() {
    let (mut conn, _container, _url) = connect().await;
    let target_name = unique("ct_tenant_target");
    let source = insert_run(
        &mut conn,
        &Run::completed(&unique("ct_tenant_source"), &unique("ct-tenant-source")).tenant("acme"),
    )
    .await;
    let trigger = Uuid::new_v4();
    let key = target_workflow_id(trigger, source);
    let target = insert_run(
        &mut conn,
        &Run::completed(&target_name, &key)
            .target_of(source)
            .tenant("acme"),
    )
    .await;
    // The active-key index admits one live name and key, so the globex run
    // is terminated. A terminated run is still terminal, so only the tenant
    // check keeps it from the cascade.
    let foreign = insert_run(
        &mut conn,
        &Run::completed(&target_name, &key)
            .tenant("globex")
            .state("TERMINATED"),
    )
    .await;
    insert_fire(&mut conn, source, trigger, &target_name, 0).await;

    let outcome = erase_workflow_payloads(&mut conn, source, "gdpr-tenant")
        .await
        .expect("the erasure succeeds");

    assert_eq!(
        target_ids(&outcome),
        vec![target.to_string()],
        "{outcome:?}"
    );
    assert_erased(&mut conn, target, "acme target").await;
    assert_untouched(&mut conn, foreign, "globex run").await;
    let text = serde_json::to_string(&outcome).expect("serialize");
    assert!(
        !text.contains(&foreign.to_string()),
        "the answer never names a run of another tenant: {text}"
    );
}

// ── AC4: chain and cycle ────────────────────────────────────────────────────

/// A target that fired a trigger of its own is a source too. The cascade
/// follows the chain. The `SQLite` twin has the same name.
#[tokio::test]
async fn the_cascade_follows_a_chain_of_triggers() {
    let (mut conn, _container, _url) = connect().await;
    let (_t1, a, b) = source_and_target(
        &mut conn,
        &unique("ct_chain_a"),
        &unique("ct_chain_b"),
        "COMPLETED",
    )
    .await;
    let c_name = unique("ct_chain_c");
    let t2 = Uuid::new_v4();
    let c = insert_run(
        &mut conn,
        &Run::completed(&c_name, &target_workflow_id(t2, b)).target_of(b),
    )
    .await;
    insert_fire(&mut conn, b, t2, &c_name, 0).await;

    let outcome = erase_workflow_payloads(&mut conn, a, "gdpr-chain")
        .await
        .expect("the erasure succeeds");

    assert_eq!(target_ids(&outcome), vec![b.to_string()], "{outcome:?}");
    let nested = &outcome.trigger_targets[0].outcome;
    assert_eq!(target_ids(nested), vec![c.to_string()], "{outcome:?}");
    assert_eq!(nested.trigger_targets[0].trigger_id, t2.to_string());
    for (exec, label) in [(a, "a"), (b, "b"), (c, "c")] {
        assert_erased(&mut conn, exec, label).await;
    }
}

/// Two runs that each name the other as a trigger target form a cycle. The
/// cascade erases each run once and stops. The `SQLite` twin has the same
/// name.
#[tokio::test]
async fn the_cascade_stops_on_a_cycle() {
    let (mut conn, _container, _url) = connect().await;
    let a_name = unique("ct_cycle_a");
    let b_name = unique("ct_cycle_b");
    let a = ExecutionId::new_for_shard(ShardId::new(0));
    let b = ExecutionId::new_for_shard(ShardId::new(0));
    let (t1, t2) = (Uuid::new_v4(), Uuid::new_v4());
    insert_run_as(
        &mut conn,
        a,
        0,
        &Run::completed(&a_name, &target_workflow_id(t2, b)).target_of(b),
    )
    .await;
    insert_run_as(
        &mut conn,
        b,
        0,
        &Run::completed(&b_name, &target_workflow_id(t1, a)).target_of(a),
    )
    .await;
    insert_fire(&mut conn, a, t1, &b_name, 0).await;
    insert_fire(&mut conn, b, t2, &a_name, 0).await;

    let outcome = erase_workflow_payloads(&mut conn, a, "gdpr-cycle")
        .await
        .expect("the erasure succeeds");

    assert_eq!(target_ids(&outcome), vec![b.to_string()], "{outcome:?}");
    assert!(
        outcome.trigger_targets[0]
            .outcome
            .trigger_targets
            .is_empty(),
        "the source is not its own target: {outcome:?}"
    );
    assert_erased(&mut conn, a, "a").await;
    assert_erased(&mut conn, b, "b").await;
}

// ── AC5: idempotence ────────────────────────────────────────────────────────

/// A second erasure of the source reaches the same targets and tombstones
/// nothing new. The `SQLite` twin has the same name.
#[tokio::test]
async fn a_second_erasure_of_the_source_is_idempotent() {
    let (mut conn, _container, _url) = connect().await;
    let (_trigger, source, target) = source_and_target(
        &mut conn,
        &unique("ct_again_source"),
        &unique("ct_again_target"),
        "COMPLETED",
    )
    .await;

    let first = erase_workflow_payloads(&mut conn, source, "gdpr-again")
        .await
        .expect("the erasure succeeds");
    assert_eq!(target_ids(&first), vec![target.to_string()], "{first:?}");
    let again = erase_workflow_payloads(&mut conn, source, "gdpr-again")
        .await
        .expect("a repeat succeeds");

    assert_eq!(target_ids(&again), target_ids(&first), "{again:?}");
    assert_nothing_new(&again);
    assert_erased(&mut conn, target, "target").await;
}

// ── A summarized target ─────────────────────────────────────────────────────

/// Retention can keep only a summary of a target. The erasure tombstones
/// the result and the search attributes of that summary. The `SQLite` twin
/// is `a_purged_trigger_target_is_erased`.
#[tokio::test]
async fn a_summarized_trigger_target_is_erased() {
    let (mut conn, _container, _url) = connect().await;
    let target_name = unique("ct_summary_target");
    let source = insert_run(
        &mut conn,
        &Run::completed(&unique("ct_summary_source"), &unique("ct-summary-source")),
    )
    .await;
    let trigger = Uuid::new_v4();
    let summary = ExecutionId::new_for_shard(ShardId::new(0));
    diesel::sql_query(
        "INSERT INTO harvest_execution_summaries
            (execution_id, workflow_name, workflow_id, state, started_at, completed_at,
             shard_id, result, search_attrs)
         VALUES ($1, $2, $3, 'COMPLETED', NOW(), NOW(), 0, $4, $4)",
    )
    .bind::<SqlUuid, _>(summary.as_uuid())
    .bind::<Text, _>(&target_name)
    .bind::<Text, _>(target_workflow_id(trigger, source))
    .bind::<Jsonb, _>(pii())
    .execute(&mut conn)
    .await
    .expect("insert summary");
    insert_fire(&mut conn, source, trigger, &target_name, 0).await;

    let outcome = erase_workflow_payloads(&mut conn, source, "gdpr-summary-target")
        .await
        .expect("the erasure succeeds");

    assert_eq!(
        target_ids(&outcome),
        vec![summary.to_string()],
        "{outcome:?}"
    );
    assert!(
        outcome.trigger_targets[0].outcome.summary_scrubbed,
        "{outcome:?}"
    );
    assert_eq!(
        count(
            &mut conn,
            "SELECT COUNT(*) AS n FROM harvest_execution_summaries
              WHERE execution_id = $1
                AND (COALESCE(result::text, '') LIKE '%alice@example.com%'
                     OR COALESCE(search_attrs::text, '') LIKE '%alice@example.com%')",
            summary,
        )
        .await,
        0,
        "the summary keeps no PII"
    );
}

// ── Fires that the first read missed ───────────────────────────────────────

/// Insert an outbox row of `(source, trigger)` for the key of `target_name`.
async fn insert_outbox_row(
    conn: &mut AsyncPgConnection,
    source: ExecutionId,
    trigger: Uuid,
    target_name: &str,
) {
    diesel::sql_query(
        "INSERT INTO harvest_completion_trigger_outbox
            (id, source_exec_id, trigger_id, target_shard, target_workflow_name,
             target_workflow_id, target_input, queue_name, priority, max_workflow_input_bytes)
         VALUES ($1, $2, $3, 0, $4, $5, $6, 'default', '\"normal\"'::jsonb, 0)",
    )
    .bind::<SqlUuid, _>(Uuid::new_v4())
    .bind::<SqlUuid, _>(source.as_uuid())
    .bind::<SqlUuid, _>(trigger)
    .bind::<Text, _>(target_name)
    .bind::<Text, _>(target_workflow_id(trigger, source))
    .bind::<Jsonb, _>(pii())
    .execute(conn)
    .await
    .expect("insert outbox row");
}

/// Run `sql` with `source` bound to `$1`.
async fn update_fire(conn: &mut AsyncPgConnection, sql: &str, source: ExecutionId) {
    diesel::sql_query(sql)
        .bind::<SqlUuid, _>(source.as_uuid())
        .execute(conn)
        .await
        .expect("update the fire");
}

/// A relay can commit its target and then fail before it deletes the
/// outbox row. The erasure deletes that stale row and still erases the
/// target. The `SQLite` twin has the same name.
#[tokio::test]
async fn a_stale_outbox_row_does_not_hide_a_started_target() {
    let (mut conn, _container, _url) = connect().await;
    let target_name = unique("ct_stale_target");
    let (trigger, source, target) = source_and_target(
        &mut conn,
        &unique("ct_stale_source"),
        &target_name,
        "COMPLETED",
    )
    .await;
    insert_outbox_row(&mut conn, source, trigger, &target_name).await;

    let outcome = erase_workflow_payloads(&mut conn, source, "gdpr-stale-row")
        .await
        .expect("the erasure succeeds");

    assert_eq!(outcome.trigger_outbox_rows_deleted, 1, "{outcome:?}");
    assert_eq!(
        target_ids(&outcome),
        vec![target.to_string()],
        "{outcome:?}"
    );
    assert_erased(&mut conn, target, "target behind a stale row").await;
}

/// An earlier erasure can mark a fire `source_erased` while its target
/// runs. A later erasure of the source still reaches that target. The
/// `SQLite` twin has the same name.
#[tokio::test]
async fn a_later_erasure_reaches_the_target_of_a_fire_marked_source_erased() {
    let (mut conn, _container, _url) = connect().await;
    let (_trigger, source, target) = source_and_target(
        &mut conn,
        &unique("ct_marked_source"),
        &unique("ct_marked_target"),
        "COMPLETED",
    )
    .await;
    update_fire(
        &mut conn,
        "UPDATE harvest_completion_trigger_fires SET outcome = 'source_erased'
          WHERE source_exec_id = $1",
        source,
    )
    .await;

    let outcome = erase_workflow_payloads(&mut conn, source, "gdpr-marked-fire")
        .await
        .expect("the erasure succeeds");

    assert_eq!(
        target_ids(&outcome),
        vec![target.to_string()],
        "{outcome:?}"
    );
    assert_erased(&mut conn, target, "target of a marked fire").await;
}

/// A fires row from before the target columns has no target type. The
/// trigger row names the type, so the erasure still reaches the target.
/// The `SQLite` twin has the same name.
#[tokio::test]
async fn a_fire_from_before_the_target_columns_reaches_its_target() {
    let (mut conn, _container, _url) = connect().await;
    let source_name = unique("ct_legacy_source");
    let target_name = unique("ct_legacy_target");
    let (trigger, source, target) =
        source_and_target(&mut conn, &source_name, &target_name, "COMPLETED").await;
    diesel::sql_query(
        "INSERT INTO harvest_completion_triggers
            (id, source_workflow_name, terminal_states, target_workflow_name, input_mapping)
         VALUES ($1, $2, '[\"Completed\"]'::jsonb, $3, '{\"type\":\"Passthrough\"}'::jsonb)",
    )
    .bind::<SqlUuid, _>(trigger)
    .bind::<Text, _>(&source_name)
    .bind::<Text, _>(&target_name)
    .execute(&mut conn)
    .await
    .expect("insert trigger");
    update_fire(
        &mut conn,
        "UPDATE harvest_completion_trigger_fires
            SET target_workflow_name = NULL, target_shard = NULL
          WHERE source_exec_id = $1",
        source,
    )
    .await;

    let outcome = erase_workflow_payloads(&mut conn, source, "gdpr-legacy-fire")
        .await
        .expect("the erasure succeeds");

    assert_eq!(
        target_ids(&outcome),
        vec![target.to_string()],
        "{outcome:?}"
    );
    assert_erased(&mut conn, target, "target of a legacy fire").await;
}

/// A fires row with no target type and no trigger row names no target. The
/// erasure reports a failure that names the source and the key. The
/// `SQLite` twin has the same name.
#[tokio::test]
async fn a_fire_that_names_no_target_type_is_a_failure() {
    let (mut conn, _container, _url) = connect().await;
    let (trigger, source, target) = source_and_target(
        &mut conn,
        &unique("ct_unnamed_source"),
        &unique("ct_unnamed_target"),
        "COMPLETED",
    )
    .await;
    update_fire(
        &mut conn,
        "UPDATE harvest_completion_trigger_fires
            SET target_workflow_name = NULL, target_shard = NULL
          WHERE source_exec_id = $1",
        source,
    )
    .await;

    let outcome = erase_workflow_payloads(&mut conn, source, "gdpr-unnamed-fire")
        .await
        .expect("the source erasure succeeds");

    assert_eq!(payloads(&mut conn, source).await.0, erasure_tombstone());
    let failure = outcome
        .failures
        .iter()
        .find(|failure| failure.execution_id == source.to_string())
        .unwrap_or_else(|| panic!("a failure names the source: {outcome:?}"));
    let key = target_workflow_id(trigger, source);
    assert!(failure.reason.contains(&key), "{}", failure.reason);
    assert_untouched(&mut conn, target, "target of an unnamed fire").await;
}

/// A summary keeps no tenant. With no run of the key linked to the source,
/// the erasure cannot scope the key. It reports a failure and changes no
/// run of the key. The `SQLite` twin has the same name.
#[tokio::test]
async fn an_unlinked_run_of_a_summarized_source_is_a_failure() {
    let (mut conn, _container, _url) = connect().await;
    let source_name = unique("ct_unlinked_source");
    let target_name = unique("ct_unlinked_target");
    let source = ExecutionId::new_for_shard(ShardId::new(0));
    diesel::sql_query(
        "INSERT INTO harvest_execution_summaries
            (execution_id, workflow_name, workflow_id, state, started_at, completed_at,
             shard_id, result, search_attrs)
         VALUES ($1, $2, $3, 'COMPLETED', NOW(), NOW(), 0, $4, $4)",
    )
    .bind::<SqlUuid, _>(source.as_uuid())
    .bind::<Text, _>(&source_name)
    .bind::<Text, _>(unique("ct-unlinked-source"))
    .bind::<Jsonb, _>(pii())
    .execute(&mut conn)
    .await
    .expect("insert the source summary");
    let trigger = Uuid::new_v4();
    let key = target_workflow_id(trigger, source);
    // A continue-as-new successor names its predecessor, not the source.
    let successor = insert_run(&mut conn, &Run::completed(&target_name, &key)).await;
    diesel::sql_query(
        "UPDATE harvest_workflow_executions
            SET start_source = 'continue_as_new', start_source_ref = $2
          WHERE id = $1",
    )
    .bind::<SqlUuid, _>(successor.as_uuid())
    .bind::<Text, _>(Uuid::new_v4().to_string())
    .execute(&mut conn)
    .await
    .expect("link the successor to its predecessor");
    insert_fire(&mut conn, source, trigger, &target_name, 0).await;

    let outcome = erase_workflow_payloads(&mut conn, source, "gdpr-unlinked")
        .await
        .expect("the erasure succeeds");

    assert!(outcome.summary_scrubbed, "{outcome:?}");
    assert!(outcome.trigger_targets.is_empty(), "{outcome:?}");
    let failure = outcome
        .failures
        .iter()
        .find(|failure| failure.execution_id == source.to_string())
        .unwrap_or_else(|| panic!("a failure names the source: {outcome:?}"));
    assert!(failure.reason.contains(&key), "{}", failure.reason);
    assert!(
        !failure.reason.contains(&successor.to_string()),
        "the failure names no run: {}",
        failure.reason
    );
    assert_untouched(&mut conn, successor, "unlinked successor").await;
}
