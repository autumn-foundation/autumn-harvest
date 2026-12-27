//! Postgres-backed coverage for shard rebalancing (issue #964).
//!
//! Every test here runs against **two** throwaway databases, because that is
//! what a shard is in Harvest: a separate Postgres instance. A single-database
//! fake would prove nothing about the property this feature exists to have.
//!
//! Acceptance-criteria map (issue #964):
//!
//! - **AC1** (quiescent-only; wakes never lost, never doubled) —
//!   [`a_non_quiescent_execution_is_skipped_with_named_blockers`],
//!   [`a_signal_arriving_mid_migration_aborts_the_cutover_and_is_not_lost`],
//!   [`a_signal_arriving_after_cutover_is_retried_then_delivered_to_the_target`],
//!   [`the_sql_cutover_predicate_agrees_with_the_pure_predicate`].
//! - **AC2** (transactional copy + replay verification before cutover) —
//!   [`a_timer_parked_execution_migrates_end_to_end`],
//!   [`the_copy_is_byte_identical_and_replay_verified`],
//!   [`verification_rejects_a_tampered_copy_and_leaves_the_source_untouched`],
//!   [`a_schema_mismatch_refuses_the_copy_before_anything_is_written`].
//! - **AC3** (source sealed, never deleted, forwarding reference) —
//!   [`the_source_is_sealed_with_a_forwarding_pointer_and_never_deleted`],
//!   [`the_sealed_source_releases_the_active_uniqueness_slot`].
//! - **AC4** (any id captured before migration still resolves) —
//!   [`every_id_holder_class_still_resolves_after_migration`],
//!   [`a_twice_migrated_run_resolves_through_the_chain_and_collapses_it`].
//! - **AC5** (zero new `WorkflowEvent` variants; history copied verbatim) —
//!   [`a_migration_appends_no_events_at_all`].
//! - **AC6** (documented dedupe-scope semantics) —
//!   [`signal_idempotency_keys_and_timers_survive_the_copy`].
//! - **AC7** (crash-safe: exactly one authoritative shard at every kill point) —
//!   [`a_crash_at_every_phase_leaves_exactly_one_authoritative_shard`],
//!   [`resume_finishes_a_migration_killed_after_the_cutover`].
//! - **AC8** (operator batch surface with dry-run and progress) —
//!   [`a_dry_run_writes_nothing_and_reports_the_population_a_real_run_would_move`],
//!   [`the_batch_is_bounded_by_its_limit_and_reports_every_outcome`].
//!
//! Issue #1839 (automatic resume after a stalled cutover) —
//! [`the_scanner_resumes_a_rebalance_interrupted_after_cutover_within_its_interval`],
//! [`a_worker_resumes_a_stalled_cutover_without_an_operator`],
//! [`the_scanner_leaves_a_fresh_cutover_to_its_operator`],
//! [`the_scanner_never_drives_a_pre_cutover_migration`],
//! [`concurrent_scanner_passes_settle_a_stalled_cutover_once`],
//! [`a_worker_with_the_scanner_off_leaves_a_stalled_cutover_alone`],
//! [`a_record_settled_by_an_operator_is_not_reported_by_the_scanner`],
//! [`a_down_target_is_retried_one_grace_period_later`],
//! [`a_replica_without_the_target_pool_does_not_claim_the_record`],
//! [`a_failed_audit_insert_leaves_the_record_for_the_next_pass`],
//! [`a_fenced_scanner_writes_nothing_on_a_shard_it_lost`].
//!
//! Runs against `HARVEST_TEST_DATABASE_URL` when set (each test gets two
//! throwaway databases), otherwise against per-test Postgres containers.

#![allow(clippy::too_many_lines)]

use autumn_harvest::error::HarvestError;
use autumn_harvest::event::WorkflowEvent;
use autumn_harvest::models::NewWorkflowExecution;
use autumn_harvest::payload_codec::PayloadCodecs;
use autumn_harvest::rebalance_resume::{RebalanceResumeConfig, spawn_rebalance_resume_scanner};
use autumn_harvest::shard::{ShardRouter, ShardedDbPool, install_global_router};
use autumn_harvest::shard_rebalance::{
    MigrationOutcome, MigrationPhase, QuiescenceBlocker, abort_migration, activate_target,
    assess_quiescence, begin_migration, commit_cutover, conn_for_execution_forwarded_with_shard,
    conn_for_shard, history_fingerprint, list_migration_candidates, load_migration,
    migrate_execution, migrate_quiescent_executions, migrate_quiescent_executions_after,
    observe_quiescence, reconcile_migrated_seal_terminality, reconcile_migrated_seals_after,
    release_legal_hold_forwarded, residence_chain, resolve_execution_shard,
    resolve_execution_shard_holding, resume_incomplete_migrations, resume_stalled_cutovers,
    set_legal_hold_forwarded, stage_copy, verify_target_copy,
};
use autumn_harvest::stall_diagnosis;
use jiff_diesel::ToDiesel;

use autumn_harvest::store;
use autumn_harvest::types::{ExecutionId, ShardId};

use diesel::prelude::*;
use diesel_async::{AsyncConnection, AsyncPgConnection, RunQueryDsl, SimpleAsyncConnection};
use jiff::{SignedDuration, Timestamp};
use serde_json::{Value, json};
use testcontainers::{ContainerAsync, ImageExt};
use testcontainers_modules::postgres::Postgres;
use testcontainers_modules::testcontainers::runners::AsyncRunner;
use uuid::Uuid;

const SOURCE: ShardId = ShardId::new(0);
const TARGET: ShardId = ShardId::new(1);
const THIRD: ShardId = ShardId::new(2);

// ── harness ──────────────────────────────────────────────────────────────────

/// Two isolated, fully-migrated databases standing in for two shards, plus the
/// `ShardedDbPool` that routes between them.
struct TwoShards {
    pool: ShardedDbPool,
    source_url: String,
    target_url: String,
    _containers: Vec<ContainerAsync<Postgres>>,
}

impl TwoShards {
    async fn source(&self) -> AsyncPgConnection {
        connect(&self.source_url).await
    }
    async fn target(&self) -> AsyncPgConnection {
        connect(&self.target_url).await
    }
}

async fn setup_two_shards() -> TwoShards {
    let (source_url, c1) = setup_isolated_db().await;
    let (target_url, c2) = setup_isolated_db().await;
    let pools = [
        (SOURCE, build_pool(&source_url)),
        (TARGET, build_pool(&target_url)),
    ]
    .into_iter()
    .collect();
    TwoShards {
        pool: ShardedDbPool::from_map(pools, SOURCE),
        source_url,
        target_url,
        _containers: c1.into_iter().chain(c2).collect(),
    }
}

/// Three isolated databases, for the cases that need an INTERMEDIATE residence.
///
/// After A → B → C, the forwarding pointer is collapsed past B. So only the
/// durable residence history reaches B. Two shards cannot express that: a
/// second hop there lands back on the origin.
struct ThreeShards {
    pool: ShardedDbPool,
    urls: Vec<String>,
    _containers: Vec<ContainerAsync<Postgres>>,
}

async fn setup_three_shards() -> ThreeShards {
    let (a, c1) = setup_isolated_db().await;
    let (b, c2) = setup_isolated_db().await;
    let (c, c3) = setup_isolated_db().await;
    let pools = [
        (SOURCE, build_pool(&a)),
        (TARGET, build_pool(&b)),
        (THIRD, build_pool(&c)),
    ]
    .into_iter()
    .collect();
    ThreeShards {
        pool: ShardedDbPool::from_map(pools, SOURCE),
        urls: vec![a, b, c],
        _containers: c1.into_iter().chain(c2).chain(c3).collect(),
    }
}

async fn setup_isolated_db() -> (String, Option<ContainerAsync<Postgres>>) {
    if let Ok(admin_url) = std::env::var("HARVEST_TEST_DATABASE_URL") {
        let db_name = format!("harvest_rebalance_{}", Uuid::new_v4().simple());
        let mut admin = <AsyncPgConnection as AsyncConnection>::establish(&admin_url)
            .await
            .expect("HARVEST_TEST_DATABASE_URL must be reachable");
        admin
            .batch_execute(&format!("CREATE DATABASE \"{db_name}\""))
            .await
            .expect("create throwaway database");
        let url = swap_database(&admin_url, &db_name);
        let mut conn = <AsyncPgConnection as AsyncConnection>::establish(&url)
            .await
            .expect("connect to throwaway database");
        conn.batch_execute(autumn_harvest::full_migrations_sql())
            .await
            .expect("apply migrations");
        return (url, None);
    }
    let container = Postgres::default()
        .with_init_sql(autumn_harvest::full_migrations_sql().as_bytes().to_vec())
        .with_tag("16")
        .start()
        .await
        .expect("failed to start Postgres container");
    let host = container.get_host().await.expect("get host");
    let port = container.get_host_port_ipv4(5432).await.expect("get port");
    (
        format!("postgres://postgres:postgres@{host}:{port}/postgres"),
        Some(container),
    )
}

fn swap_database(url: &str, db_name: &str) -> String {
    let (base, query) = url.split_once('?').unwrap_or((url, ""));
    let cut = base.rfind('/').expect("a postgres URL has a database path");
    if query.is_empty() {
        format!("{}/{db_name}", &base[..cut])
    } else {
        format!("{}/{db_name}?{query}", &base[..cut])
    }
}

fn build_pool(url: &str) -> autumn_harvest::worker::DbPool {
    let manager =
        diesel_async::pooled_connection::AsyncDieselConnectionManager::<AsyncPgConnection>::new(
            url,
        );
    deadpool::managed::Pool::builder(manager)
        .max_size(4)
        .build()
        .expect("build pool")
}

/// A pool with exactly one connection. A second concurrent `.get()` against
/// it blocks instead of quietly succeeding. A routing bug that re-acquires
/// a held pool then shows up as a bounded stall, not as a false pass
/// (issue #1324).
fn build_pool_capacity_one(url: &str) -> autumn_harvest::worker::DbPool {
    let manager =
        diesel_async::pooled_connection::AsyncDieselConnectionManager::<AsyncPgConnection>::new(
            url,
        );
    deadpool::managed::Pool::builder(manager)
        .max_size(1)
        .build()
        .expect("build size-1 pool")
}

async fn connect(url: &str) -> AsyncPgConnection {
    <AsyncPgConnection as AsyncConnection>::establish(url)
        .await
        .expect("connect")
}

fn codecs() -> PayloadCodecs {
    PayloadCodecs::default()
}

// ── fixtures ─────────────────────────────────────────────────────────────────

/// Insert a `RUNNING` root execution whose `ExecutionId` encodes `SOURCE`.
async fn insert_execution(
    conn: &mut AsyncPgConnection,
    workflow_name: &str,
    workflow_id: &str,
) -> ExecutionId {
    insert_execution_with_id(
        conn,
        workflow_name,
        workflow_id,
        ExecutionId::new_for_shard(SOURCE),
        SOURCE,
    )
    .await
}

/// Insert a `RUNNING` root execution under a caller-chosen `ExecutionId`.
///
/// A test can then mint an id whose shard bits deliberately disagree with the
/// shard the row physically lives on.
async fn insert_execution_with_id(
    conn: &mut AsyncPgConnection,
    workflow_name: &str,
    workflow_id: &str,
    exec_id: ExecutionId,
    resident_shard: ShardId,
) -> ExecutionId {
    use autumn_harvest::schema::harvest_workflow_executions;
    let row = NewWorkflowExecution {
        quota_key: None,
        continued_from_exec_id: None,
        first_exec_id: None,
        id: exec_id.as_uuid(),
        workflow_name,
        workflow_id,
        run_id: Uuid::new_v4(),
        shard_id: resident_shard.as_i32(),
        input: json!({"seed": 1}).into(),
        parent_id: None,
        queue_name: "default",
        execution_timeout: None,
        deadline_at: None,
        chain_execution_timeout: None,
        chain_deadline_at: None,
        memo: Some(json!({"note": "entity"})),
        search_attrs: Some(json!({"tenant_id": "acme"})),
        assigned_build_id: None,
        parent_close_policy: None,
        owner: None,
        runbook_url: None,
        severity: None,
        context_headers: None,
        sla: None,
        sla_deadline_at: None,
        schedule_id: None,
        scheduled_for: None,
        workflow_attempt: 1,
        workflow_retry_policy: None,
        retry_of_exec_id: None,
        origin: None,
        completion_callbacks: None,
        start_source: None,
        start_source_ref: None,
        started_by: None,
        tenant: None,
    };
    diesel::insert_into(harvest_workflow_executions::table)
        .values(&row)
        .execute(conn)
        .await
        .expect("insert execution");
    exec_id
}

fn started(input: Value) -> WorkflowEvent {
    WorkflowEvent::WorkflowStarted {
        input,
        timestamp: Timestamp::now(),
        last_completion_result: None,
        last_error: None,
        scheduled_time: None,
    }
}

async fn append_history(
    conn: &mut AsyncPgConnection,
    exec_id: ExecutionId,
    events: &[WorkflowEvent],
) {
    store::append_events_with_codecs(conn, exec_id, events, 0, &codecs())
        .await
        .expect("append events");
}

/// Append events CONTINUING an existing history, rather than starting one.
///
/// `append_history` always begins at event id 0, so a second call collides on
/// `harvest_events_workflow_exec_id_event_id_key`. Modelling "the run woke and
/// executed another cycle" needs the real next id.
async fn append_more(conn: &mut AsyncPgConnection, exec_id: ExecutionId, events: &[WorkflowEvent]) {
    let next: ScalarInt = diesel::sql_query(
        "SELECT (COALESCE(max(event_id), -1) + 1)::INTEGER AS value FROM harvest_events \
          WHERE workflow_exec_id = $1",
    )
    .bind::<diesel::sql_types::Uuid, _>(exec_id.as_uuid())
    .get_result(conn)
    .await
    .expect("next event id");
    store::append_events_with_codecs(conn, exec_id, events, next.value.unwrap_or(0), &codecs())
        .await
        .expect("append events");
}

/// A durable timer parked in the future, plus the PENDING workflow task row that
/// is how a timer-parked execution actually waits.
async fn park_on_timer(conn: &mut AsyncPgConnection, exec_id: ExecutionId) {
    let fires_at = Timestamp::now() + autumn_harvest::time::days(7);
    diesel::sql_query(
        "INSERT INTO harvest_timers (id, workflow_exec_id, timer_id, fires_at, fired) \
         VALUES ($1, $2, 'wake', $3, FALSE)",
    )
    .bind::<diesel::sql_types::Uuid, _>(Uuid::new_v4())
    .bind::<diesel::sql_types::Uuid, _>(exec_id.as_uuid())
    .bind::<diesel::sql_types::Timestamptz, _>(fires_at.to_diesel())
    .execute(conn)
    .await
    .expect("insert timer");

    diesel::sql_query(
        "INSERT INTO harvest_task_queue \
             (id, queue_name, task_type, workflow_exec_id, input, state, priority, \
              attempt, max_attempts, scheduled_at) \
         VALUES ($1, 'default', 'workflow', $2, '{}'::jsonb, 'PENDING', 0, 0, 3, $3)",
    )
    .bind::<diesel::sql_types::Uuid, _>(Uuid::new_v4())
    .bind::<diesel::sql_types::Uuid, _>(exec_id.as_uuid())
    .bind::<diesel::sql_types::Timestamptz, _>(fires_at.to_diesel())
    .execute(conn)
    .await
    .expect("insert parked workflow task");
}

/// The other long-lived shape: a `RUNNING` task row with no worker, which is
/// what `queue::park_workflow_task` produces for a signal-parked run.
async fn park_on_signal(conn: &mut AsyncPgConnection, exec_id: ExecutionId) {
    diesel::sql_query(
        "INSERT INTO harvest_task_queue \
             (id, queue_name, task_type, workflow_exec_id, input, state, priority, \
              attempt, max_attempts, scheduled_at, worker_id, started_at) \
         VALUES ($1, 'default', 'workflow', $2, '{}'::jsonb, 'RUNNING', 0, 1, 3, NOW(), \
                 NULL, NULL)",
    )
    .bind::<diesel::sql_types::Uuid, _>(Uuid::new_v4())
    .bind::<diesel::sql_types::Uuid, _>(exec_id.as_uuid())
    .execute(conn)
    .await
    .expect("insert parked workflow task");
}

async fn deliver_signal(
    conn: &mut AsyncPgConnection,
    exec_id: ExecutionId,
    name: &str,
    idempotency_key: Option<&str>,
) {
    diesel::sql_query(
        "INSERT INTO harvest_signals \
             (id, workflow_exec_id, signal_name, payload, consumed, idempotency_key) \
         VALUES ($1, $2, $3, '{}'::jsonb, FALSE, $4)",
    )
    .bind::<diesel::sql_types::Uuid, _>(Uuid::new_v4())
    .bind::<diesel::sql_types::Uuid, _>(exec_id.as_uuid())
    .bind::<diesel::sql_types::Text, _>(name)
    .bind::<diesel::sql_types::Nullable<diesel::sql_types::Text>, _>(idempotency_key)
    .execute(conn)
    .await
    .expect("insert signal");
}

#[derive(diesel::QueryableByName)]
struct ScalarText {
    #[diesel(sql_type = diesel::sql_types::Nullable<diesel::sql_types::Text>)]
    value: Option<String>,
}

/// A `harvest_shard_migrations.staged_task` read, for issue #1402's
/// coverage of `activate_target`'s re-pend.
#[derive(diesel::QueryableByName)]
struct StagedPayload {
    #[diesel(sql_type = diesel::sql_types::Nullable<diesel::sql_types::Jsonb>)]
    staged_task: Option<serde_json::Value>,
}

/// A `harvest_task_queue` timer-provenance read, for issue #1402's
/// coverage of `activate_target`'s re-pend.
#[derive(Debug, diesel::QueryableByName)]
#[allow(clippy::struct_field_names)] // all three genuinely are timestamps
struct TaskProvenance {
    #[diesel(
        sql_type = diesel::sql_types::Timestamptz,
        deserialize_as = autumn_harvest::time::sql::SqlTimestamp
    )]
    scheduled_at: jiff::Timestamp,
    #[diesel(
        sql_type = diesel::sql_types::Timestamptz,
        deserialize_as = autumn_harvest::time::sql::SqlTimestamp
    )]
    created_at: jiff::Timestamp,
    #[diesel(
        sql_type = diesel::sql_types::Nullable<diesel::sql_types::Timestamptz>,
        deserialize_as = autumn_harvest::time::sql::NullableTimestamp
    )]
    timer_fires_at: Option<jiff::Timestamp>,
}

#[derive(diesel::QueryableByName)]
struct ScalarInt {
    #[diesel(sql_type = diesel::sql_types::Nullable<diesel::sql_types::Integer>)]
    value: Option<i32>,
}

#[derive(diesel::QueryableByName)]
struct ScalarCount {
    #[diesel(sql_type = diesel::sql_types::BigInt)]
    value: i64,
}

async fn state_of(conn: &mut AsyncPgConnection, exec_id: ExecutionId) -> Option<String> {
    let row: Option<ScalarText> =
        diesel::sql_query("SELECT state AS value FROM harvest_workflow_executions WHERE id = $1")
            .bind::<diesel::sql_types::Uuid, _>(exec_id.as_uuid())
            .get_result(conn)
            .await
            .optional()
            .expect("query state");
    row.and_then(|r| r.value)
}

/// The observed terminal state a reconciliation recorded on a seal, if any
/// (`harvest_workflow_executions.migrated_run_terminal_state`).
async fn terminal_state_of(conn: &mut AsyncPgConnection, exec_id: ExecutionId) -> Option<String> {
    let row: Option<ScalarText> = diesel::sql_query(
        "SELECT migrated_run_terminal_state AS value FROM harvest_workflow_executions \
          WHERE id = $1",
    )
    .bind::<diesel::sql_types::Uuid, _>(exec_id.as_uuid())
    .get_result(conn)
    .await
    .optional()
    .expect("query migrated_run_terminal_state");
    row.and_then(|r| r.value)
}

async fn forward_of(conn: &mut AsyncPgConnection, exec_id: ExecutionId) -> Option<i32> {
    let row: Option<ScalarInt> = diesel::sql_query(
        "SELECT migrated_to_shard AS value FROM harvest_workflow_executions WHERE id = $1",
    )
    .bind::<diesel::sql_types::Uuid, _>(exec_id.as_uuid())
    .get_result(conn)
    .await
    .optional()
    .expect("query forward");
    row.and_then(|r| r.value)
}

#[derive(diesel::QueryableByName)]
struct ScalarTimestamp {
    #[diesel(sql_type = diesel::sql_types::Nullable<diesel::sql_types::Timestamptz>)]
    #[diesel(deserialize_as = autumn_harvest::time::sql::NullableTimestamp)]
    value: Option<jiff::Timestamp>,
}

/// `harvest_workflow_executions.legal_hold_set_at`, `NULL` when no hold is
/// recorded on this row.
async fn legal_hold_set_at_of(
    conn: &mut AsyncPgConnection,
    exec_id: ExecutionId,
) -> Option<jiff::Timestamp> {
    let row: Option<ScalarTimestamp> = diesel::sql_query(
        "SELECT legal_hold_set_at AS value FROM harvest_workflow_executions WHERE id = $1",
    )
    .bind::<diesel::sql_types::Uuid, _>(exec_id.as_uuid())
    .get_result(conn)
    .await
    .optional()
    .expect("query legal_hold_set_at");
    row.and_then(|r| r.value)
}

/// `harvest_workflow_executions.legal_hold_reason`, `NULL` when no hold is
/// recorded on this row.
async fn legal_hold_reason_of(
    conn: &mut AsyncPgConnection,
    exec_id: ExecutionId,
) -> Option<String> {
    let row: Option<ScalarText> = diesel::sql_query(
        "SELECT legal_hold_reason AS value FROM harvest_workflow_executions WHERE id = $1",
    )
    .bind::<diesel::sql_types::Uuid, _>(exec_id.as_uuid())
    .get_result(conn)
    .await
    .optional()
    .expect("query legal_hold_reason");
    row.and_then(|r| r.value)
}

async fn count(conn: &mut AsyncPgConnection, sql: &str, exec_id: ExecutionId) -> i64 {
    let row: ScalarCount = diesel::sql_query(sql)
        .bind::<diesel::sql_types::Uuid, _>(exec_id.as_uuid())
        .get_result(conn)
        .await
        .expect("count");
    row.value
}

/// Task rows that a worker could still claim for this execution. The claim
/// query filters on the TASK's state, not the execution's, so this — not the
/// execution row — is what "claimable here" actually means.
async fn claimable_tasks(conn: &mut AsyncPgConnection, exec_id: ExecutionId) -> i64 {
    count(
        conn,
        "SELECT count(*)::BIGINT AS value FROM harvest_task_queue \
          WHERE workflow_exec_id = $1 AND task_type = 'workflow' \
            AND state IN ('PENDING', 'RUNNING')",
        exec_id,
    )
    .await
}

/// The invariant the design exists to hold: a run is authoritative on at most
/// one shard, and on exactly one after a migration completes.
///
/// Authoritative means a non-terminal execution row AND a claimable task row.
async fn authoritative_shards(shards: &TwoShards, exec_id: ExecutionId) -> Vec<ShardId> {
    let mut out = Vec::new();
    for (shard, url) in [(SOURCE, &shards.source_url), (TARGET, &shards.target_url)] {
        let mut conn = connect(url).await;
        let state = state_of(&mut conn, exec_id).await;
        let live = matches!(state.as_deref(), Some("RUNNING"));
        if live && claimable_tasks(&mut conn, exec_id).await > 0 {
            out.push(shard);
        }
    }
    out
}

/// The standard fixture: a timer-parked entity workflow with real history.
async fn quiescent_fixture(shards: &TwoShards, workflow_id: &str) -> ExecutionId {
    let mut source = shards.source().await;
    let exec_id = insert_execution(&mut source, "entity_flow", workflow_id).await;
    append_history(
        &mut source,
        exec_id,
        &[
            started(json!({"seed": 1})),
            WorkflowEvent::TimerStarted {
                timer_id: autumn_harvest::types::TimerId::new("wake"),
                duration_secs: 604_800,
            },
        ],
    )
    .await;
    park_on_timer(&mut source, exec_id).await;
    exec_id
}

// ── AC2: the copy, the verification, and the end-to-end move ─────────────────

#[tokio::test]
async fn a_timer_parked_execution_migrates_end_to_end() {
    let shards = setup_two_shards().await;
    let exec_id = quiescent_fixture(&shards, "entity-1").await;

    let outcome = migrate_execution(&shards.pool, exec_id, SOURCE, TARGET, &codecs())
        .await
        .expect("migration must not error");
    assert!(
        matches!(outcome, MigrationOutcome::Migrated { .. }),
        "expected a completed migration, got {outcome:?}"
    );

    // Exactly one shard is authoritative, and it is the target.
    assert_eq!(authoritative_shards(&shards, exec_id).await, vec![TARGET]);

    let mut target = shards.target().await;
    assert_eq!(
        state_of(&mut target, exec_id).await.as_deref(),
        Some("RUNNING")
    );
    // The `shard_id` column follows the run; the ExecutionId deliberately does not.
    let shard_col = count(
        &mut target,
        "SELECT shard_id::BIGINT AS value FROM harvest_workflow_executions WHERE id = $1",
        exec_id,
    )
    .await;
    assert_eq!(shard_col, i64::from(TARGET.as_i32()));
    assert_eq!(
        exec_id.shard(),
        SOURCE,
        "the ExecutionId must NOT be re-minted: that is the whole identity decision"
    );

    // Timers and the parked task row came with it.
    assert_eq!(
        count(
            &mut target,
            "SELECT count(*)::BIGINT AS value FROM harvest_timers \
              WHERE workflow_exec_id = $1 AND NOT fired",
            exec_id
        )
        .await,
        1
    );
    assert_eq!(claimable_tasks(&mut target, exec_id).await, 1);

    // And the memo / search attributes the copy is column-list-free to preserve.
    let mut target2 = shards.target().await;
    let attrs: ScalarText = diesel::sql_query(
        "SELECT search_attrs->>'tenant_id' AS value FROM harvest_workflow_executions \
          WHERE id = $1",
    )
    .bind::<diesel::sql_types::Uuid, _>(exec_id.as_uuid())
    .get_result(&mut target2)
    .await
    .expect("search attrs");
    assert_eq!(attrs.value.as_deref(), Some("acme"));
}

/// Issue #1996: the agent cost ledger moves with the run. A row left on the
/// source would drop out of the usage report of the target shard.
#[tokio::test]
async fn the_llm_ledger_moves_with_the_run() {
    let shards = setup_two_shards().await;
    let exec_id = quiescent_fixture(&shards, "entity-ledger").await;
    let mut source = shards.source().await;
    diesel::sql_query(
        "INSERT INTO harvest_llm_ledger \
             (workflow_exec_id, event_id, call_index, activity_name, model, \
              input_tokens, output_tokens, cost_usd_micros, latency_ms) \
         VALUES ($1, 1, 0, 'llm_step', 'model-moved', 120, 30, 450, 800)",
    )
    .bind::<diesel::sql_types::Uuid, _>(exec_id.as_uuid())
    .execute(&mut source)
    .await
    .expect("seed a ledger row");

    let outcome = migrate_execution(&shards.pool, exec_id, SOURCE, TARGET, &codecs())
        .await
        .expect("migration must not error");
    assert!(
        matches!(outcome, MigrationOutcome::Migrated { .. }),
        "expected a completed migration, got {outcome:?}"
    );

    let mut target = shards.target().await;
    let moved: ScalarText = diesel::sql_query(
        "SELECT concat_ws('/', event_id, call_index, activity_name, model, input_tokens, \
                output_tokens, cost_usd_micros, latency_ms) AS value \
           FROM harvest_llm_ledger WHERE workflow_exec_id = $1",
    )
    .bind::<diesel::sql_types::Uuid, _>(exec_id.as_uuid())
    .get_result(&mut target)
    .await
    .expect("the ledger row is on the target");
    assert_eq!(
        moved.value.as_deref(),
        Some("1/0/llm_step/model-moved/120/30/450/800")
    );

    // The sealed source keeps its copy, but only the target reports it.
    let query = autumn_harvest::usage::UsageQuery {
        group_by: autumn_harvest::usage::UsageGroupBy::WorkflowName,
        from: Timestamp::now() - SignedDuration::from_hours(1),
        to: Timestamp::now() + SignedDuration::from_hours(1),
    };
    let llm_calls = |rows: Vec<autumn_harvest::usage::UsageShardRow>| {
        rows.iter()
            .filter(|row| row.group == "entity_flow")
            .map(|row| row.llm_calls)
            .sum::<i64>()
    };
    let on_source =
        autumn_harvest::usage::load_usage_grouped(&mut source, SOURCE.as_i32(), &query, 100)
            .await
            .expect("usage on the source");
    let on_target =
        autumn_harvest::usage::load_usage_grouped(&mut target, TARGET.as_i32(), &query, 100)
            .await
            .expect("usage on the target");
    assert_eq!(llm_calls(on_source), 0, "the sealed source reports nothing");
    assert_eq!(llm_calls(on_target), 1, "the target reports the call once");
}

/// An unresolved outbox request moves with the run. The target trigger adds
/// its pending row, and the cutover removes the row of the sealed source.
#[tokio::test]
async fn an_unresolved_outbox_request_moves_with_the_run() {
    let shards = setup_two_shards().await;
    let mut source = shards.source().await;
    let exec_id = insert_execution(&mut source, "entity_flow", "entity-outbox").await;
    append_history(
        &mut source,
        exec_id,
        &[
            started(json!({"seed": 1})),
            WorkflowEvent::ExternalSignalRequested {
                signal_id: autumn_harvest::types::ExternalSignalId::new(),
                target: autumn_harvest::types::ExternalTarget::WorkflowId {
                    workflow_name: "elsewhere".to_string(),
                    workflow_id: "nobody".to_string(),
                },
                signal_name: "ping".to_string(),
                payload: json!({}),
                idempotency_key: None,
            },
            WorkflowEvent::TimerStarted {
                timer_id: autumn_harvest::types::TimerId::new("wake"),
                duration_secs: 604_800,
            },
        ],
    )
    .await;
    park_on_timer(&mut source, exec_id).await;
    let pending = "SELECT count(*)::BIGINT AS value FROM harvest_external_outbox_pending \
                    WHERE workflow_exec_id = $1";
    assert_eq!(count(&mut source, pending, exec_id).await, 1);

    let outcome = migrate_execution(&shards.pool, exec_id, SOURCE, TARGET, &codecs())
        .await
        .expect("migration must not error");
    assert!(
        matches!(outcome, MigrationOutcome::Migrated { .. }),
        "expected a completed migration, got {outcome:?}"
    );

    let mut target = shards.target().await;
    assert_eq!(
        count(&mut target, pending, exec_id).await,
        1,
        "the target claims the request"
    );
    let mut source = shards.source().await;
    assert_eq!(
        count(&mut source, pending, exec_id).await,
        0,
        "the sealed source keeps no outbox row"
    );
}

/// Issue #1974: a decision between verification and cutover can store
/// durable stream chunks and park again with no new event. The history guard
/// then still passes. Activation copies such chunks from the sealed source,
/// so the target misses none.
#[tokio::test]
async fn activation_copies_stream_chunks_written_after_verification() {
    let shards = setup_two_shards().await;
    let exec_id = quiescent_fixture(&shards, "entity-stream").await;
    let mut source = shards.source().await;
    let mut target = shards.target().await;
    let chunk = |offset: i64| store::DurableStreamChunk {
        offset,
        chunk: json!({ "token": offset }),
    };
    // Offset 1 failed to serialize in its first run, so the stream has a hole.
    // The append path never fills it later (issue #2083).
    store::append_stream_chunks(&mut source, exec_id, &[chunk(0), chunk(2)], 100)
        .await
        .expect("chunks before staging");

    begin_migration(&mut source, exec_id, SOURCE, TARGET)
        .await
        .expect("begin");
    stage_copy(&mut source, &mut target, exec_id, TARGET)
        .await
        .expect("stage");
    verify_target_copy(&mut source, &mut target, exec_id, &codecs())
        .await
        .expect("verify");

    // An eventless decision on the source after verification adds offsets 3
    // and 4. Activation copies both, and the hole at offset 1 stays empty.
    store::append_stream_chunks(&mut source, exec_id, &[chunk(3), chunk(4)], 100)
        .await
        .expect("chunks after verification");

    assert!(
        commit_cutover(&mut source, exec_id, TARGET)
            .await
            .expect("cutover"),
        "no event was appended, so the history guard passes"
    );
    activate_target(&mut source, &mut target, exec_id)
        .await
        .expect("activate");

    let offsets: Vec<i64> = store::load_stream_chunks(&mut target, exec_id, None, 100)
        .await
        .expect("target chunks")
        .into_iter()
        .map(|row| row.stream_offset)
        .collect();
    assert_eq!(
        offsets,
        vec![0, 2, 3, 4],
        "the target must miss no chunk that the source stored"
    );
}

/// Stage a copy, store `chunk(0)` on the source, cut over, then terminate the
/// staged target. Activation is left to the caller.
async fn terminated_target_with_late_chunk(
    shards: &TwoShards,
    entity: &str,
) -> (ExecutionId, AsyncPgConnection, AsyncPgConnection) {
    let exec_id = quiescent_fixture(shards, entity).await;
    let (mut source, mut target) = (shards.source().await, shards.target().await);
    begin_migration(&mut source, exec_id, SOURCE, TARGET)
        .await
        .expect("begin");
    stage_copy(&mut source, &mut target, exec_id, TARGET)
        .await
        .expect("stage");
    verify_target_copy(&mut source, &mut target, exec_id, &codecs())
        .await
        .expect("verify");
    let late = store::DurableStreamChunk {
        offset: 0,
        chunk: json!({ "email": "alice@example.com" }),
    };
    store::append_stream_chunks(&mut source, exec_id, &[late], 100)
        .await
        .expect("chunk after verification");
    assert!(
        commit_cutover(&mut source, exec_id, TARGET)
            .await
            .expect("cutover")
    );
    diesel::sql_query("UPDATE harvest_workflow_executions SET state = 'TERMINATED' WHERE id = $1")
        .bind::<diesel::sql_types::Uuid, _>(exec_id.as_uuid())
        .execute(&mut target)
        .await
        .expect("force-terminate the staged copy");
    (exec_id, source, target)
}

/// Issue #2128: an operator can terminate the staged target before
/// activation. The terminated target is not erased, so activation must still
/// copy the late chunks. Otherwise the forwarded durable read ends without them.
#[tokio::test]
async fn activation_copies_late_stream_chunks_over_a_terminated_target() {
    let shards = setup_two_shards().await;
    let (exec_id, mut source, mut target) =
        terminated_target_with_late_chunk(&shards, "entity-stream-terminated").await;

    activate_target(&mut source, &mut target, exec_id)
        .await
        .expect("activation over a terminated target");

    let offsets: Vec<i64> = store::load_stream_chunks(&mut target, exec_id, None, 100)
        .await
        .expect("target chunks")
        .into_iter()
        .map(|row| row.stream_offset)
        .collect();
    assert_eq!(
        offsets,
        vec![0],
        "the terminated target must keep the chunk"
    );
}

/// Issue #2128: erasure between terminate and activation must win. Activation
/// must not restore erased author output.
#[tokio::test]
async fn activation_copies_no_stream_chunks_over_an_erased_target() {
    let shards = setup_two_shards().await;
    let (exec_id, mut source, mut target) =
        terminated_target_with_late_chunk(&shards, "entity-stream-erased").await;
    autumn_harvest::erase::erase_workflow_payloads(&mut target, exec_id, "test erasure")
        .await
        .expect("erase the terminated target");

    activate_target(&mut source, &mut target, exec_id)
        .await
        .expect("activation over an erased target");

    assert_eq!(
        store::load_stream_chunks(&mut target, exec_id, None, 100)
            .await
            .expect("target chunks")
            .len(),
        0,
        "activation must not restore chunks over an erased target"
    );
}

/// Issue #2128: an erasure that holds the target row lock when activation
/// starts must win. Activation waits for the lock, reads the erased input,
/// and copies nothing.
#[tokio::test]
async fn activation_waits_for_an_erasure_holding_the_target_row() {
    let shards = setup_two_shards().await;
    let (exec_id, mut source, mut target) =
        terminated_target_with_late_chunk(&shards, "entity-stream-erasure-race").await;
    let mut eraser = shards.target().await;
    diesel::sql_query("BEGIN")
        .execute(&mut eraser)
        .await
        .expect("begin the erasure");
    diesel::sql_query("SELECT id FROM harvest_workflow_executions WHERE id = $1 FOR UPDATE")
        .bind::<diesel::sql_types::Uuid, _>(exec_id.as_uuid())
        .execute(&mut eraser)
        .await
        .expect("lock the target row");

    let activation = tokio::spawn(async move {
        activate_target(&mut source, &mut target, exec_id)
            .await
            .expect("activation after the erasure");
        target
    });
    tokio::time::sleep(std::time::Duration::from_millis(500)).await;
    assert!(
        !activation.is_finished(),
        "activation must wait for the lock"
    );

    diesel::sql_query(
        "UPDATE harvest_workflow_executions \
            SET input = '{\"_harvest_erased\": true}'::jsonb WHERE id = $1",
    )
    .bind::<diesel::sql_types::Uuid, _>(exec_id.as_uuid())
    .execute(&mut eraser)
    .await
    .expect("tombstone the input");
    diesel::sql_query("COMMIT")
        .execute(&mut eraser)
        .await
        .expect("commit the erasure");

    let mut target = activation.await.expect("activation task");
    assert_eq!(
        store::load_stream_chunks(&mut target, exec_id, None, 100)
            .await
            .expect("target chunks")
            .len(),
        0,
        "activation must not restore chunks after a concurrent erasure"
    );
}

/// Issue #1317 review, P1: a retained terminal copy of an UNRELATED
/// execution can already occupy the target's active-uniqueness slot for
/// this business key. Reconciliation lets a fresh run start on the shard a
/// seal was released on. An old terminal row for the same key can still
/// stay behind on a shard the key visited earlier. This test models
/// exactly that shard directly, rather than via a full
/// reconcile-then-restart dance. Migrating the fresh run onward to that
/// old row's shard must not collide with it.
#[tokio::test]
async fn staging_vacates_a_retained_terminal_prior_for_the_same_key_on_the_target() {
    let shards = setup_two_shards().await;

    // TARGET already holds a COMPLETED, unrelated execution for this
    // business key. This models an earlier run of "rebalance-me" that
    // lived out its whole life there before the current run ever existed.
    let mut target = shards.target().await;
    let stale_id = Uuid::new_v4();
    target
        .batch_execute(&format!(
            "INSERT INTO harvest_workflow_executions \
               (id, workflow_name, workflow_id, run_id, shard_id, state, input, \
                started_at, created_at, completed_at) \
             VALUES \
               ('{stale_id}', 'entity_flow', 'rebalance-me', gen_random_uuid(), 1, \
                'COMPLETED', '{{}}', now(), now(), now())"
        ))
        .await
        .expect("seed the stale terminal prior on the target");

    // SOURCE holds the run actually being migrated, same business key.
    let exec_id = quiescent_fixture(&shards, "rebalance-me").await;

    let outcome = migrate_execution(&shards.pool, exec_id, SOURCE, TARGET, &codecs())
        .await
        .expect("migration must not error");
    assert!(
        matches!(outcome, MigrationOutcome::Migrated { .. }),
        "the stale terminal prior must not block the migration, got {outcome:?}"
    );

    let mut target = shards.target().await;
    assert_eq!(
        state_of(&mut target, exec_id).await.as_deref(),
        Some("RUNNING"),
        "the migrated run must be live on the target"
    );
    let stale_state: ScalarText =
        diesel::sql_query("SELECT state AS value FROM harvest_workflow_executions WHERE id = $1")
            .bind::<diesel::sql_types::Uuid, _>(stale_id)
            .get_result(&mut target)
            .await
            .expect("query the stale row's state");
    assert_eq!(
        stale_state.value.as_deref(),
        Some("CONTINUED_AS_NEW"),
        "the stale prior must be sealed off the active-uniqueness slot, not left COMPLETED"
    );

    // A successful migration is the point of no return for the vacate
    // (issue #1317 review, P1). Nothing will abort this migration again,
    // so its restore marker must be dropped rather than carried forever.
    let stale_marker: ScalarText = diesel::sql_query(
        "SELECT staging_vacated_state AS value FROM harvest_workflow_executions WHERE id = $1",
    )
    .bind::<diesel::sql_types::Uuid, _>(stale_id)
    .get_result(&mut target)
    .await
    .expect("query the stale row's restore marker");
    assert_eq!(
        stale_marker.value, None,
        "a successful migration must clear the restore marker, not leave it dangling"
    );
}

/// Issue #1317 review, P1 (companion to the vacate test above): staging can
/// succeed and still have the whole migration abort later, in verification
/// or cutover. The vacated prior must come back exactly as it was -- not
/// stay misreported as a continuation that never happened.
#[tokio::test]
async fn aborting_after_staging_restores_the_vacated_terminal_prior() {
    let shards = setup_two_shards().await;

    let mut target = shards.target().await;
    let stale_id = Uuid::new_v4();
    target
        .batch_execute(&format!(
            "INSERT INTO harvest_workflow_executions \
               (id, workflow_name, workflow_id, run_id, shard_id, state, input, \
                started_at, created_at, completed_at) \
             VALUES \
               ('{stale_id}', 'entity_flow', 'abort-restore-me', gen_random_uuid(), 1, \
                'FAILED', '{{}}', now(), now(), now())"
        ))
        .await
        .expect("seed the stale terminal prior on the target");

    let exec_id = quiescent_fixture(&shards, "abort-restore-me").await;

    let mut source = shards.source().await;
    let mut target = shards.target().await;
    begin_migration(&mut source, exec_id, SOURCE, TARGET)
        .await
        .expect("begin migration");
    stage_copy(&mut source, &mut target, exec_id, TARGET)
        .await
        .expect("staging must vacate the stale prior and succeed");

    // Staging succeeded; abort anyway, exactly as `migrate_execution` does
    // when a LATER step (verification, cutover) fails.
    abort_migration(
        &mut source,
        &mut target,
        exec_id,
        TARGET,
        "forced for this test",
    )
    .await
    .expect("abort");

    let mut target = shards.target().await;
    let restored: ScalarText =
        diesel::sql_query("SELECT state AS value FROM harvest_workflow_executions WHERE id = $1")
            .bind::<diesel::sql_types::Uuid, _>(stale_id)
            .get_result(&mut target)
            .await
            .expect("query the restored row's state");
    assert_eq!(
        restored.value.as_deref(),
        Some("FAILED"),
        "an abort must restore the vacated prior to its original state"
    );
    let marker: ScalarText = diesel::sql_query(
        "SELECT staging_vacated_state AS value FROM harvest_workflow_executions WHERE id = $1",
    )
    .bind::<diesel::sql_types::Uuid, _>(stale_id)
    .get_result(&mut target)
    .await
    .expect("query the restored row's marker");
    assert_eq!(
        marker.value, None,
        "the restore marker must be cleared once the row is restored"
    );
}

/// Issue #1317 review, P1 (companion to the vacate test above). A same-key
/// row on the target that is genuinely LIVE, not stale history, must never
/// be silently displaced. Staging must still fail loudly against it.
#[tokio::test]
async fn staging_still_refuses_a_genuinely_live_same_key_row_on_the_target() {
    let shards = setup_two_shards().await;

    let mut target = shards.target().await;
    let live_id = Uuid::new_v4();
    target
        .batch_execute(&format!(
            "INSERT INTO harvest_workflow_executions \
               (id, workflow_name, workflow_id, run_id, shard_id, state, input, \
                started_at, created_at) \
             VALUES \
               ('{live_id}', 'entity_flow', 'rebalance-live-conflict', gen_random_uuid(), 1, \
                'RUNNING', '{{}}', now(), now())"
        ))
        .await
        .expect("seed a genuinely live conflicting row on the target");

    let exec_id = quiescent_fixture(&shards, "rebalance-live-conflict").await;

    let outcome = migrate_execution(&shards.pool, exec_id, SOURCE, TARGET, &codecs())
        .await
        .expect("migration must not error");
    assert!(
        matches!(outcome, MigrationOutcome::Aborted { .. }),
        "a genuinely live conflicting row must abort the migration, got {outcome:?}"
    );

    let mut target = shards.target().await;
    let live_state: ScalarText =
        diesel::sql_query("SELECT state AS value FROM harvest_workflow_executions WHERE id = $1")
            .bind::<diesel::sql_types::Uuid, _>(live_id)
            .get_result(&mut target)
            .await
            .expect("query the live row's state");
    assert_eq!(
        live_state.value.as_deref(),
        Some("RUNNING"),
        "a genuinely live conflicting row must be left untouched"
    );
}

#[tokio::test]
async fn the_copy_is_byte_identical_and_replay_verified() {
    let shards = setup_two_shards().await;
    let exec_id = quiescent_fixture(&shards, "entity-verify").await;
    let (mut source, mut target) = (shards.source().await, shards.target().await);

    begin_migration(&mut source, exec_id, SOURCE, TARGET)
        .await
        .expect("begin");
    stage_copy(&mut source, &mut target, exec_id, TARGET)
        .await
        .expect("stage");
    let fingerprint = verify_target_copy(&mut source, &mut target, exec_id, &codecs())
        .await
        .expect("verification must pass on an untouched copy");

    // The fingerprint is the source's own, computed independently here.
    let source_history = store::load_history_with_codecs(&mut source, exec_id, &codecs())
        .await
        .expect("source history");
    assert_eq!(fingerprint, history_fingerprint(&source_history.events));

    // ...and it is durable on the migration row, so an operator can see WHAT
    // was verified rather than only that it passed.
    let record = load_migration(&mut source, exec_id)
        .await
        .expect("load")
        .expect("row exists");
    assert_eq!(record.phase, MigrationPhase::Verified);
    assert_eq!(
        record.verified_fingerprint.as_deref(),
        Some(fingerprint.as_str())
    );

    // The source is still fully authoritative: verification writes nothing there.
    assert_eq!(authoritative_shards(&shards, exec_id).await, vec![SOURCE]);
}

#[tokio::test]
async fn verification_rejects_a_tampered_copy_and_leaves_the_source_untouched() {
    let shards = setup_two_shards().await;
    let exec_id = quiescent_fixture(&shards, "entity-tamper").await;
    let (mut source, mut target) = (shards.source().await, shards.target().await);

    begin_migration(&mut source, exec_id, SOURCE, TARGET)
        .await
        .expect("begin");
    stage_copy(&mut source, &mut target, exec_id, TARGET)
        .await
        .expect("stage");

    // Corrupt exactly one stored event on the target. This is the failure mode
    // a hand-rolled copy would produce silently.
    autumn_harvest::append_only::with_guard_off(&mut target, async |c| {
        diesel::sql_query(
            "UPDATE harvest_events SET event_data = jsonb_set(event_data, '{tampered}', 'true') \
              WHERE workflow_exec_id = $1 AND event_id = 0",
        )
        .bind::<diesel::sql_types::Uuid, _>(exec_id.as_uuid())
        .execute(c)
        .await
    })
    .await
    .expect("tamper");

    let error = verify_target_copy(&mut source, &mut target, exec_id, &codecs())
        .await
        .expect_err("a tampered copy must not verify");
    assert!(
        matches!(error, HarvestError::NonDeterministic { .. }),
        "expected a replay-divergence classification, got {error:?}"
    );

    // The source never moved.
    assert_eq!(
        state_of(&mut source, exec_id).await.as_deref(),
        Some("RUNNING")
    );
    assert_eq!(authoritative_shards(&shards, exec_id).await, vec![SOURCE]);
}

#[tokio::test]
async fn a_schema_mismatch_refuses_the_copy_before_anything_is_written() {
    let shards = setup_two_shards().await;
    let exec_id = quiescent_fixture(&shards, "entity-schema").await;
    let (mut source, mut target) = (shards.source().await, shards.target().await);

    // Simulate a target shard that is behind on migrations. The copy is
    // deliberately column-list-free, so without this guard
    // `jsonb_populate_record` would drop the unknown key SILENTLY.
    target
        .batch_execute("ALTER TABLE harvest_workflow_executions DROP COLUMN triage_note")
        .await
        .expect("drop a column to simulate a stale target");

    begin_migration(&mut source, exec_id, SOURCE, TARGET)
        .await
        .expect("begin");
    let error = stage_copy(&mut source, &mut target, exec_id, TARGET)
        .await
        .expect_err("a schema mismatch must refuse the copy");
    assert!(
        matches!(error, HarvestError::Config(_)),
        "expected a configuration refusal, got {error:?}"
    );
    assert_eq!(
        state_of(&mut target, exec_id).await,
        None,
        "nothing may be written to a mismatched target"
    );
}

struct XorCodec(u8);

impl autumn_harvest::payload_codec::PayloadCodec for XorCodec {
    fn codec_id(&self) -> &'static str {
        "xor-test-codec"
    }
    fn encode(&self, raw: &[u8]) -> Result<Vec<u8>, autumn_harvest::payload_codec::CodecError> {
        Ok(raw.iter().map(|b| b ^ self.0).collect())
    }
    fn decode(&self, encoded: &[u8]) -> Result<Vec<u8>, autumn_harvest::payload_codec::CodecError> {
        Ok(encoded.iter().map(|b| b ^ self.0).collect())
    }
}

#[tokio::test]
async fn verification_degrades_to_the_raw_copy_check_when_the_codec_is_unregistered() {
    // Issue #1317: `harvest shard rebalance`/`rebalance-resume` pass
    // `PayloadCodecs::default()` (identity-only) into verification. A
    // deployment that encodes its payloads under its own codec -- as any
    // encrypted-at-rest deployment does -- cannot be decoded by that
    // default registry. Before this fix, `verify_target_copy` propagated
    // the resulting `UnknownPayloadCodec`/`UnknownCodecKey` error and
    // refused to migrate at all, for every such deployment.
    let shards = setup_two_shards().await;
    let mut app_codecs = PayloadCodecs::default();
    app_codecs.set_default(std::sync::Arc::new(XorCodec(0x5a)));

    let mut source = shards.source().await;
    let exec_id = insert_execution(&mut source, "entity_flow", "encrypted-payloads").await;
    let start_event = started(json!({"seed": 1}));
    store::append_events_with_codecs(
        &mut source,
        exec_id,
        std::slice::from_ref(&start_event),
        0,
        &app_codecs,
    )
    .await
    .expect("append events under the app's own codec");
    park_on_timer(&mut source, exec_id).await;

    begin_migration(&mut source, exec_id, SOURCE, TARGET)
        .await
        .expect("begin");
    let mut target = shards.target().await;
    stage_copy(&mut source, &mut target, exec_id, TARGET)
        .await
        .expect("stage");

    // The CLI's registry, which knows nothing of the application's codec.
    let cli_codecs = codecs();
    let fingerprint = verify_target_copy(&mut source, &mut target, exec_id, &cli_codecs)
        .await
        .expect(
            "verification must degrade to the raw byte-identity check, not refuse to \
             migrate an encrypted deployment outright",
        );
    assert!(
        fingerprint.starts_with("raw:"),
        "a degraded verification must say so in its fingerprint: {fingerprint}"
    );

    assert_eq!(
        load_migration(&mut source, exec_id)
            .await
            .expect("load migration")
            .expect("record exists")
            .phase,
        MigrationPhase::Verified,
        "the migration must still advance to VERIFIED"
    );

    assert!(
        commit_cutover(&mut source, exec_id, TARGET)
            .await
            .expect("cutover")
    );
    activate_target(&mut source, &mut target, exec_id)
        .await
        .expect("activate");

    // The target's copy, decoded under the APPLICATION's real codec, is
    // exactly what was written -- the raw check verified real bytes, not a
    // vacuous pass.
    let target_history = store::load_history_with_codecs(&mut target, exec_id, &app_codecs)
        .await
        .expect("decode with the real codec");
    assert_eq!(
        serde_json::to_value(&target_history.events).unwrap(),
        serde_json::to_value(vec![start_event]).unwrap()
    );
}

// ── AC3: the seal ────────────────────────────────────────────────────────────

#[tokio::test]
async fn the_source_is_sealed_with_a_forwarding_pointer_and_never_deleted() {
    let shards = setup_two_shards().await;
    let exec_id = quiescent_fixture(&shards, "entity-seal").await;

    migrate_execution(&shards.pool, exec_id, SOURCE, TARGET, &codecs())
        .await
        .expect("migrate");

    let mut source = shards.source().await;
    assert_eq!(
        state_of(&mut source, exec_id).await.as_deref(),
        Some("MIGRATED")
    );
    assert_eq!(
        forward_of(&mut source, exec_id).await,
        Some(TARGET.as_i32())
    );

    // Audit survives: the history is still there on the sealed source.
    assert!(
        count(
            &mut source,
            "SELECT count(*)::BIGINT AS value FROM harvest_events WHERE workflow_exec_id = $1",
            exec_id
        )
        .await
            > 0,
        "the sealed source keeps its history; sealing is never a delete"
    );

    // And it is not claimable there any more — which the claim query decides
    // from the TASK's state, not the execution's.
    assert_eq!(claimable_tasks(&mut source, exec_id).await, 0);
}

#[tokio::test]
async fn the_sealed_source_keeps_the_business_key_slot_so_no_duplicate_can_start() {
    // The issue points at the reset path's `TERMINATED` sealing as the
    // precedent, "which already releases the uniqueness index". Copying that
    // would be WRONG here, and this test is the reason.
    //
    // A reset forks a successor on the SAME shard, so its source must release
    // `(workflow_name, workflow_id)` or the successor could not be inserted. A
    // migration puts the copy on a DIFFERENT database, whose index is its own.
    // So nothing needs releasing. Releasing would let a later start of the same
    // business key create a SECOND live run alongside the migrated one. That
    // key still hashes back to the source shard.
    let shards = setup_two_shards().await;
    let exec_id = quiescent_fixture(&shards, "entity-unique").await;
    migrate_execution(&shards.pool, exec_id, SOURCE, TARGET, &codecs())
        .await
        .expect("migrate");

    let mut source = shards.source().await;
    let duplicate = diesel::sql_query(
        "INSERT INTO harvest_workflow_executions \
             (id, workflow_name, workflow_id, run_id, shard_id, state, input, queue_name) \
         VALUES ($1, 'entity_flow', 'entity-unique', gen_random_uuid(), 0, 'RUNNING', \
                 '{}'::jsonb, 'default')",
    )
    .bind::<diesel::sql_types::Uuid, _>(ExecutionId::new_for_shard(SOURCE).as_uuid())
    .execute(&mut source)
    .await;
    assert!(
        duplicate.is_err(),
        "the sealed source must keep holding the business-key slot; releasing it \
         would allow a second live run for a workflow_id that is still running \
         on the target shard"
    );

    // And the copy holds the identity on the target, in its own index.
    let mut target = shards.target().await;
    assert_eq!(
        state_of(&mut target, exec_id).await.as_deref(),
        Some("RUNNING")
    );
}

// ── AC1: wakes are never lost and never doubled ──────────────────────────────

#[tokio::test]
async fn a_signal_arriving_mid_migration_aborts_the_cutover_and_is_not_lost() {
    let shards = setup_two_shards().await;
    let exec_id = quiescent_fixture(&shards, "entity-race").await;
    let (mut source, mut target) = (shards.source().await, shards.target().await);

    begin_migration(&mut source, exec_id, SOURCE, TARGET)
        .await
        .expect("begin");
    stage_copy(&mut source, &mut target, exec_id, TARGET)
        .await
        .expect("stage");
    verify_target_copy(&mut source, &mut target, exec_id, &codecs())
        .await
        .expect("verify");

    // The wake lands between verification and cutover — the tightest window.
    deliver_signal(&mut source, exec_id, "poke", None).await;

    let committed = commit_cutover(&mut source, exec_id, TARGET)
        .await
        .expect("cutover query");
    assert!(
        !committed,
        "a woken execution must not cut over: the cutover re-checks quiescence"
    );

    // The source is untouched and still holds the signal.
    assert_eq!(
        state_of(&mut source, exec_id).await.as_deref(),
        Some("RUNNING")
    );
    assert_eq!(authoritative_shards(&shards, exec_id).await, vec![SOURCE]);
    assert_eq!(
        count(
            &mut source,
            "SELECT count(*)::BIGINT AS value FROM harvest_signals \
              WHERE workflow_exec_id = $1 AND NOT consumed",
            exec_id
        )
        .await,
        1,
        "the signal must still be on the source, waiting to be delivered normally"
    );
}

#[tokio::test]
async fn a_signal_arriving_after_cutover_is_retried_then_delivered_to_the_target() {
    // Issue #1317: the prior version of this test seeded the post-cutover
    // signal with `deliver_signal`, a raw insert into `harvest_signals`.
    // That never goes through `signal::send_signal_idempotent`, the
    // engine's real write path.
    //
    // So it proved "a signal row already present at activation is
    // scheduled promptly" (real, and still asserted below). It did not
    // prove "a signal arriving after cutover is delivered". The production
    // path would have refused to create that row at all, in the
    // `"MIGRATED" | "MIGRATING"` branch in `signal.rs`. This test never
    // drove that branch.
    //
    // Rewritten to call the real path. `send_signal_idempotent`, on a
    // connection resolved to the target, still sees `state = 'MIGRATING'`
    // there. Cutover writes only the source; activation is what flips the
    // target to `RUNNING`. The function cannot locally tell "staged, not
    // yet cut over" apart from "cut over, awaiting activation" — see
    // `signal.rs` for why. It refuses, retryably, either way. That is
    // documented, intentional behavior, not a bug this change closes. The
    // retry succeeds once activation runs.
    let shards = setup_two_shards().await;
    let exec_id = quiescent_fixture(&shards, "entity-late").await;
    let (mut source, mut target) = (shards.source().await, shards.target().await);

    begin_migration(&mut source, exec_id, SOURCE, TARGET)
        .await
        .expect("begin");
    stage_copy(&mut source, &mut target, exec_id, TARGET)
        .await
        .expect("stage");
    verify_target_copy(&mut source, &mut target, exec_id, &codecs())
        .await
        .expect("verify");
    assert!(
        commit_cutover(&mut source, exec_id, TARGET)
            .await
            .expect("cutover")
    );

    // Past the cutover, an id-routed write resolves through the seal to the
    // target — which is where the signal must land, eventually.
    let resolved = resolve_execution_shard(&shards.pool, exec_id)
        .await
        .expect("resolve");
    assert_eq!(resolved, TARGET);

    // The real engine path, on a connection already resolved to the target:
    // refused, retryably, before activation runs.
    let refused = autumn_harvest::signal::send_signal_idempotent(
        &mut target,
        exec_id,
        "poke",
        serde_json::Value::Null,
        None,
    )
    .await;
    assert!(
        matches!(refused, Err(HarvestError::ShardUnavailable { .. })),
        "a signal on the target must be refused, retryably, before activation: {refused:?}"
    );
    assert_eq!(
        count(
            &mut target,
            "SELECT count(*)::BIGINT AS value FROM harvest_signals WHERE workflow_exec_id = $1",
            exec_id
        )
        .await,
        0,
        "a refused send must roll back its own insert, not leave an orphaned row"
    );

    // Activation flips the target to `RUNNING`, closing the refusal window.
    activate_target(&mut source, &mut target, exec_id)
        .await
        .expect("activate");

    // The retry, on the now-`RUNNING` target, succeeds.
    let delivered = autumn_harvest::signal::send_signal_idempotent(
        &mut target,
        exec_id,
        "poke",
        serde_json::Value::Null,
        None,
    )
    .await
    .expect("the retry must succeed once activation has run");
    assert!(delivered, "a fresh, non-keyed send is always delivered");
    assert_eq!(
        count(
            &mut target,
            "SELECT count(*)::BIGINT AS value FROM harvest_signals \
              WHERE workflow_exec_id = $1 AND NOT consumed",
            exec_id
        )
        .await,
        1,
        "the signal must persist on the target once it is live, not be lost"
    );

    // Never doubled: the source has no copy of it and nothing claimable.
    assert_eq!(
        count(
            &mut source,
            "SELECT count(*)::BIGINT AS value FROM harvest_signals WHERE workflow_exec_id = $1",
            exec_id
        )
        .await,
        0
    );
    assert_eq!(authoritative_shards(&shards, exec_id).await, vec![TARGET]);
}

/// Issue #1402 (the original ask, and the false-positive risk the
/// `activate_target` re-pend's `created_at` fix closes). A workflow task
/// row can be genuinely timer-owned before migration:
/// `scheduled_at = timer_fires_at = fires_at`, exactly what
/// `queue::reschedule_task` produces. `activate_target` re-pends that
/// row for an unrelated reason: a signal is already waiting at
/// activation time. The unfired timer is still there, now unrelated.
/// `activate_target` must refresh `created_at` and clear
/// `timer_fires_at` in the same statement. Otherwise `stall_diagnosis`
/// could misattribute the signal wake to that stale timer and report a
/// false `timer_overdue`.
#[tokio::test]
async fn activation_repend_does_not_misattribute_a_stale_timer_to_the_new_signal_wake() {
    let shards = setup_two_shards().await;
    // The standard timer-parked, replay-consistent fixture: a real
    // `TimerStarted` event plus the matching `harvest_timers`/
    // `harvest_task_queue` rows `park_on_timer` inserts, 7 days out.
    // Quiescence refuses to migrate a `PENDING` row already due
    // (`scheduled_at <= NOW()`). So cutover needs it in the future right
    // up to the moment it is staged.
    let exec_id = quiescent_fixture(&shards, "repend-timer-safety").await;

    let mut source = shards.source().await;
    begin_migration(&mut source, exec_id, SOURCE, TARGET)
        .await
        .expect("begin");
    let mut target = shards.target().await;
    stage_copy(&mut source, &mut target, exec_id, TARGET)
        .await
        .expect("stage");
    verify_target_copy(&mut source, &mut target, exec_id, &codecs())
        .await
        .expect("verify");

    // Now simulate time passing between staging and activation. The
    // timer was 7 days out at staging time, satisfying quiescence. It
    // has since become overdue -- exactly `queue::reschedule_task`'s
    // shape: `scheduled_at = timer_fires_at = fires_at`, `created_at`
    // older than all three. `stage_copy` already copied `harvest_timers`
    // onto the target; rewrite it there. The workflow task row itself is
    // not live on the target yet. `activate_target` restores it from the
    // `staged_task` JSONB captured on the source at stage time, so that
    // payload is rewritten instead. Neither touches the event history
    // verification already checked byte-for-byte.
    let fires_at = Timestamp::now() - SignedDuration::from_hours(2);
    diesel::sql_query("UPDATE harvest_timers SET fires_at = $1 WHERE workflow_exec_id = $2")
        .bind::<diesel::sql_types::Timestamptz, _>(fires_at.to_diesel())
        .bind::<diesel::sql_types::Uuid, _>(exec_id.as_uuid())
        .execute(&mut target)
        .await
        .expect("backdate the timer copied onto the target");

    let staged: StagedPayload = diesel::sql_query(
        "SELECT staged_task FROM harvest_shard_migrations WHERE execution_id = $1",
    )
    .bind::<diesel::sql_types::Uuid, _>(exec_id.as_uuid())
    .get_result(&mut source)
    .await
    .expect("load the staged task payload");
    let mut payload = staged
        .staged_task
        .expect("a timer-parked execution stages a workflow task row");
    payload["scheduled_at"] = json!(fires_at);
    payload["created_at"] = json!(fires_at - SignedDuration::from_hours(1));
    payload["timer_fires_at"] = json!(fires_at);
    diesel::sql_query(
        "UPDATE harvest_shard_migrations SET staged_task = $1 WHERE execution_id = $2",
    )
    .bind::<diesel::sql_types::Jsonb, _>(&payload)
    .bind::<diesel::sql_types::Uuid, _>(exec_id.as_uuid())
    .execute(&mut source)
    .await
    .expect("rewrite the staged task payload");

    // A signal already waiting on the target at activation time -- the
    // shape `activate_target`'s re-pend branch targets, whichever path
    // put it there.
    deliver_signal(&mut target, exec_id, "poke", None).await;

    assert!(
        commit_cutover(&mut source, exec_id, TARGET)
            .await
            .expect("cutover"),
        "the source's own live task row is untouched and still due in 7 \
         days, so cutover's quiescence re-check must still pass"
    );
    activate_target(&mut source, &mut target, exec_id)
        .await
        .expect("activate");

    let mut target2 = shards.target().await;
    let row: TaskProvenance = diesel::sql_query(
        "SELECT scheduled_at, created_at, timer_fires_at FROM harvest_task_queue \
          WHERE workflow_exec_id = $1 AND task_type = 'workflow'",
    )
    .bind::<diesel::sql_types::Uuid, _>(exec_id.as_uuid())
    .get_result(&mut target2)
    .await
    .expect("load the repended task row");

    assert!(
        row.timer_fires_at.is_none(),
        "the signal wake must clear the stale timer marker: {row:?}",
    );
    assert!(
        (row.created_at - row.scheduled_at).as_secs().abs() < 2,
        "created_at must be refreshed alongside scheduled_at (issue #1191 \
         fingerprint), so a later saturated-dispatch delay cannot be \
         misread as this stale timer's own wake: {row:?}",
    );

    // And stall_diagnosis, fed these exact facts, must not misattribute
    // the signal wake to the stale, unfired timer.
    let facts = stall_diagnosis::WorkflowTaskFacts {
        state: "PENDING".to_string(),
        has_worker: false,
        queue_name: "default".to_string(),
        scheduled_at: row.scheduled_at,
        queue_paused: false,
        has_live_worker: true,
        claimant_is_live: None,
        created_at: Some(row.created_at),
        timer_fires_at: row.timer_fires_at,
    };
    let inputs = stall_diagnosis::DiagnosisInputs {
        timers: vec![stall_diagnosis::PendingTimerFacts { fires_at }],
        workflow_task: Some(facts),
        ..Default::default()
    };
    let verdict = stall_diagnosis::classify_execution(&inputs, Timestamp::now())
        .expect("non-terminal execution must yield a verdict");
    assert_ne!(
        verdict.kind(),
        "timer_overdue",
        "the stale timer must not be attributed to this signal-driven repend: {verdict:?}"
    );
}

#[tokio::test]
async fn a_non_quiescent_execution_is_skipped_with_named_blockers() {
    let shards = setup_two_shards().await;
    let exec_id = quiescent_fixture(&shards, "entity-busy").await;
    let mut source = shards.source().await;

    // Claim the parked task: a worker is now mid-cycle.
    diesel::sql_query(
        "UPDATE harvest_task_queue SET state = 'RUNNING', worker_id = 'w1', \
                scheduled_at = NOW(), started_at = NOW() \
          WHERE workflow_exec_id = $1",
    )
    .bind::<diesel::sql_types::Uuid, _>(exec_id.as_uuid())
    .execute(&mut source)
    .await
    .expect("claim");

    let outcome = migrate_execution(&shards.pool, exec_id, SOURCE, TARGET, &codecs())
        .await
        .expect("no error, just a refusal");
    match outcome {
        MigrationOutcome::Skipped { blockers, .. } => {
            assert!(
                blockers.contains(&QuiescenceBlocker::ClaimedWorkflowTask),
                "the blocker must name itself: {blockers:?}"
            );
        }
        other => panic!("expected Skipped, got {other:?}"),
    }
    assert_eq!(authoritative_shards(&shards, exec_id).await, vec![SOURCE]);
}

#[tokio::test]
async fn the_sql_cutover_predicate_agrees_with_the_pure_predicate() {
    // The one place SQL and Rust could drift: the cutover's WHERE clause
    // re-evaluates quiescence in SQL, while candidate selection uses the pure
    // predicate. If they disagree, either eligible runs never cut over (a wedge)
    // or ineligible ones do (a lost wake). Pin them against real rows.
    let shards = setup_two_shards().await;

    for (label, mutate) in [
        ("quiescent", None::<&str>),
        (
            "claimed",
            Some(
                "UPDATE harvest_task_queue SET state='RUNNING', worker_id='w', started_at=NOW() \
              WHERE workflow_exec_id = $1",
            ),
        ),
        (
            "due",
            Some(
                "UPDATE harvest_task_queue SET state='PENDING', scheduled_at=NOW() - interval '1 hour' \
              WHERE workflow_exec_id = $1",
            ),
        ),
        (
            "wake_requested",
            Some("UPDATE harvest_task_queue SET wake_requested = TRUE WHERE workflow_exec_id = $1"),
        ),
        (
            "signal",
            Some(
                "INSERT INTO harvest_signals (id, workflow_exec_id, signal_name, payload, consumed) \
             VALUES (gen_random_uuid(), $1, 's', '{}'::jsonb, FALSE)",
            ),
        ),
        (
            "nd_blocked",
            Some("UPDATE harvest_workflow_executions SET nd_blocked_at = NOW() WHERE id = $1"),
        ),
        (
            "session",
            Some(
                "INSERT INTO harvest_sessions (id, workflow_exec_id, host_worker_id, queue_name, \
                                           state, created_at, expires_at) \
             VALUES (gen_random_uuid(), $1, 'w', 'default', 'ACTIVE', NOW(), NOW() + interval '1 h')",
            ),
        ),
    ] {
        let exec_id = quiescent_fixture(&shards, &format!("agree-{label}")).await;
        let mut source = shards.source().await;
        if let Some(sql) = mutate {
            diesel::sql_query(sql)
                .bind::<diesel::sql_types::Uuid, _>(exec_id.as_uuid())
                .execute(&mut source)
                .await
                .unwrap_or_else(|e| panic!("{label} mutation: {e}"));
        }

        let pure_says = assess_quiescence(
            &observe_quiescence(&mut source, exec_id)
                .await
                .expect("observe"),
        )
        .is_eligible();

        // Drive the SQL half by attempting a real cutover against a migration
        // row parked at VERIFIED, then roll the effect back by inspection.
        begin_migration(&mut source, exec_id, SOURCE, TARGET)
            .await
            .expect("begin");
        // A VERIFIED record is not just a phase: `commit_cutover` also requires
        // the source history to still match the high-water mark verification
        // recorded. Stamp it from the live history so this test exercises the
        // quiescence half in isolation, which is what it is here to pin.
        // `legal_hold_verified` must also be stamped, exactly as
        // `verify_target_copy` would for an execution with no hold. Otherwise
        // the cutover's `LEGAL_HOLD_UNCHANGED_SQL` guard fails closed
        // regardless of quiescence, the half this test is here to pin.
        diesel::sql_query(
            "UPDATE harvest_shard_migrations m SET phase = 'VERIFIED', \
                 verified_event_count = (SELECT count(*) FROM harvest_events ev \
                                          WHERE ev.workflow_exec_id = m.execution_id), \
                 verified_max_event_id = \
                     COALESCE((SELECT max(ev.event_id) FROM harvest_events ev \
                                WHERE ev.workflow_exec_id = m.execution_id), -1), \
                 legal_hold_verified = TRUE, \
                 verified_legal_hold_set_at = \
                     (SELECT legal_hold_set_at FROM harvest_workflow_executions \
                       WHERE id = m.execution_id) \
               WHERE m.execution_id = $1",
        )
        .bind::<diesel::sql_types::Uuid, _>(exec_id.as_uuid())
        .execute(&mut source)
        .await
        .expect("park at VERIFIED");
        let sql_says = commit_cutover(&mut source, exec_id, TARGET)
            .await
            .expect("cutover query");

        assert_eq!(
            pure_says, sql_says,
            "the pure predicate and the cutover SQL disagree for the {label} case"
        );
    }
}

// ── AC4: every id captured before the migration still resolves ───────────────

#[tokio::test]
async fn every_id_holder_class_still_resolves_after_migration() {
    // The acceptance bar is structural rather than enumerated. The ExecutionId
    // is never re-minted, so an id captured by ANY holder is the same 16 bytes
    // afterwards. This test captures ids the way each holder class does: a
    // parent's recorded `child_id`, a stored handle, an external signal target,
    // a webhook's stored reference. It asserts that they all resolve to the
    // run's new home through the same resolution the engine uses.
    let shards = setup_two_shards().await;
    let exec_id = quiescent_fixture(&shards, "entity-ids").await;

    // Every holder class holds exactly this: the 16 bytes.
    let captured_by_parent_child_started = exec_id;
    let captured_by_a_stored_handle = ExecutionId::from_uuid(exec_id.as_uuid());
    let captured_by_an_external_signal_target = ExecutionId::from_uuid(exec_id.as_uuid());
    let captured_by_a_webhook_row = ExecutionId::from_uuid(exec_id.as_uuid());
    let captured_by_a_schedule_lineage = ExecutionId::from_uuid(exec_id.as_uuid());

    // Before: everything resolves to the source.
    for held in [
        captured_by_parent_child_started,
        captured_by_a_stored_handle,
        captured_by_an_external_signal_target,
        captured_by_a_webhook_row,
        captured_by_a_schedule_lineage,
    ] {
        assert_eq!(
            resolve_execution_shard(&shards.pool, held)
                .await
                .expect("resolve"),
            SOURCE
        );
    }

    migrate_execution(&shards.pool, exec_id, SOURCE, TARGET, &codecs())
        .await
        .expect("migrate");

    // After: the same captured ids resolve to the target, with no rewrite of
    // anything anywhere.
    for (label, held) in [
        (
            "parent's ChildWorkflowStarted.child_id",
            captured_by_parent_child_started,
        ),
        ("a stored WorkflowHandle", captured_by_a_stored_handle),
        (
            "an external signal/cancel target",
            captured_by_an_external_signal_target,
        ),
        (
            "a webhook's stored execution reference",
            captured_by_a_webhook_row,
        ),
        (
            "a schedule's carryover lineage",
            captured_by_a_schedule_lineage,
        ),
    ] {
        let resolved = resolve_execution_shard(&shards.pool, held)
            .await
            .unwrap_or_else(|e| panic!("{label} failed to resolve: {e}"));
        assert_eq!(resolved, TARGET, "{label} must resolve to the new home");

        // ...and the run is actually readable there.
        let mut conn = connect(&shards.target_url).await;
        assert_eq!(
            state_of(&mut conn, held).await.as_deref(),
            Some("RUNNING"),
            "{label} must resolve to a live run"
        );
    }
}

#[tokio::test]
async fn row_id_for_event_id_translates_an_sse_cursor_across_a_migration() {
    // Fresh review, P1 follow-up. An SSE stream's resume cursor
    // (`Last-Event-ID`) is `harvest_events.id`, the shard-local `BIGSERIAL`
    // primary key. `stage_copy` deliberately omits `id` when copying
    // history onto a migration target, so the target assigns entirely
    // unrelated local values from its own sequence. A live stream that
    // rebinds mid-flight must translate its cursor through a different
    // column instead. That column is `event_id`, the stable per-execution
    // sequence number `stage_copy` DOES carry byte-for-byte. Comparing the
    // source's `id` against the target's own sequence directly is wrong.
    let shards = setup_two_shards().await;
    let exec_id = quiescent_fixture(&shards, "sse-cursor-translate").await;

    let mut source = shards.source().await;
    let source_rows: Vec<(i64, i32)> = diesel::sql_query(
        "SELECT id, event_id FROM harvest_events WHERE workflow_exec_id = $1 ORDER BY event_id",
    )
    .bind::<diesel::sql_types::Uuid, _>(exec_id.as_uuid())
    .load::<IdEventIdRow>(&mut source)
    .await
    .expect("load source rows")
    .into_iter()
    .map(|r| (r.id, r.event_id))
    .collect();
    assert!(
        !source_rows.is_empty(),
        "precondition: the quiescent fixture must have real history"
    );

    // Burn some values off the target's OWN `id` sequence before
    // migrating. Its copied rows then land at ids that cannot
    // coincidentally match the source's. Both databases are otherwise
    // equally fresh throwaway fixtures. A translation bug that just
    // forwarded the untranslated `id` would go undetected without this
    // offset.
    let mut target = shards.target().await;
    diesel::sql_query("SELECT nextval('harvest_events_id_seq') FROM generate_series(1, 100)")
        .execute(&mut target)
        .await
        .expect("burn target id sequence values");

    migrate_execution(&shards.pool, exec_id, SOURCE, TARGET, &codecs())
        .await
        .expect("migrate");

    let mut target = shards.target().await;
    for (source_id, event_id) in source_rows {
        let target_id = store::row_id_for_event_id(&mut target, exec_id, event_id)
            .await
            .expect("lookup must not fail")
            .unwrap_or_else(|| panic!("event_id {event_id} must exist on the target"));
        assert_ne!(
            target_id, source_id,
            "the target's own BIGSERIAL sequence must not coincide with the \
             source's for this fixture, or this test cannot tell a correct \
             translation from a bug that just forwarded the untranslated id"
        );
    }

    let missing = store::row_id_for_event_id(&mut target, exec_id, i32::MAX)
        .await
        .expect("lookup must not fail");
    assert_eq!(
        missing, None,
        "an event_id absent on the target must resolve to None, not a wrong row"
    );
}

#[derive(diesel::QueryableByName)]
struct IdEventIdRow {
    #[diesel(sql_type = diesel::sql_types::BigInt)]
    id: i64,
    #[diesel(sql_type = diesel::sql_types::Integer)]
    event_id: i32,
}

#[tokio::test]
async fn a_twice_migrated_run_resolves_through_the_chain_and_collapses_it() {
    // A→B, then B→A (two shards is enough to exercise the chain: the second hop
    // makes the ORIGIN shard's pointer stale until the collapse fixes it).
    let shards = setup_two_shards().await;
    let exec_id = quiescent_fixture(&shards, "entity-chain").await;

    migrate_execution(&shards.pool, exec_id, SOURCE, TARGET, &codecs())
        .await
        .expect("A -> B");
    assert_eq!(
        resolve_execution_shard(&shards.pool, exec_id)
            .await
            .expect("resolve"),
        TARGET
    );

    // Now forge the pathological case a real deployment must survive. The
    // target is sealed and points BACK at the source, whose own pointer still
    // points here. SOURCE -> TARGET -> SOURCE -> ... is a cycle. A routing call
    // must fail closed on it rather than spin forever.
    //
    // Two shards are enough to build it, because resolution follows the
    // pointer, not the execution state.
    let mut target = shards.target().await;
    diesel::sql_query(
        "UPDATE harvest_workflow_executions \
            SET state = 'MIGRATED', migrated_to_shard = $2, migrated_at = NOW() \
          WHERE id = $1",
    )
    .bind::<diesel::sql_types::Uuid, _>(exec_id.as_uuid())
    .bind::<diesel::sql_types::Integer, _>(SOURCE.as_i32())
    .execute(&mut target)
    .await
    .expect("seal the target back at the source");

    let error = resolve_execution_shard(&shards.pool, exec_id)
        .await
        .expect_err("a forwarding cycle must fail closed, not loop");
    assert!(
        error.is_shard_unavailable(),
        "expected the retryable shard-unavailable classification, got {error:?}"
    );
}

#[tokio::test]
async fn a_sealed_source_keeps_forwarding_after_an_operator_force_terminates_it() {
    // `terminate_workflow_execution` carries no state precondition by design.
    // It is an operator override. Applied to a sealed source, it overwrites
    // `MIGRATED`. If resolution keyed on the STATE, the run would silently
    // become unreachable by every id anyone had captured. Resolution keys on
    // the POINTER instead, so the override costs nothing.
    let shards = setup_two_shards().await;
    let exec_id = quiescent_fixture(&shards, "entity-forced").await;
    migrate_execution(&shards.pool, exec_id, SOURCE, TARGET, &codecs())
        .await
        .expect("migrate");

    let mut source = shards.source().await;
    diesel::sql_query("UPDATE harvest_workflow_executions SET state = 'TERMINATED' WHERE id = $1")
        .bind::<diesel::sql_types::Uuid, _>(exec_id.as_uuid())
        .execute(&mut source)
        .await
        .expect("an operator override must not be refused by the forwarding CHECK");

    assert_eq!(
        resolve_execution_shard(&shards.pool, exec_id)
            .await
            .expect("resolve"),
        TARGET,
        "the id must still resolve after a force-terminate of the sealed source"
    );
}

// ── AC5: zero new event variants ─────────────────────────────────────────────

#[tokio::test]
async fn a_migration_appends_no_events_at_all() {
    let shards = setup_two_shards().await;
    let exec_id = quiescent_fixture(&shards, "entity-events").await;

    let before: Vec<(i32, String)> = {
        let mut source = shards.source().await;
        diesel::sql_query(
            "SELECT event_id, event_type FROM harvest_events \
              WHERE workflow_exec_id = $1 ORDER BY event_id",
        )
        .bind::<diesel::sql_types::Uuid, _>(exec_id.as_uuid())
        .load::<EventPair>(&mut source)
        .await
        .expect("events before")
        .into_iter()
        .map(|r| (r.event_id, r.event_type))
        .collect()
    };

    migrate_execution(&shards.pool, exec_id, SOURCE, TARGET, &codecs())
        .await
        .expect("migrate");

    for url in [&shards.source_url, &shards.target_url] {
        let mut conn = connect(url).await;
        let after: Vec<(i32, String)> = diesel::sql_query(
            "SELECT event_id, event_type FROM harvest_events \
              WHERE workflow_exec_id = $1 ORDER BY event_id",
        )
        .bind::<diesel::sql_types::Uuid, _>(exec_id.as_uuid())
        .load::<EventPair>(&mut conn)
        .await
        .expect("events after")
        .into_iter()
        .map(|r| (r.event_id, r.event_type))
        .collect();
        assert_eq!(
            after, before,
            "a migration must append, reorder and rewrite nothing — on either shard"
        );
    }
}

#[derive(diesel::QueryableByName)]
struct EventPair {
    #[diesel(sql_type = diesel::sql_types::Integer)]
    event_id: i32,
    #[diesel(sql_type = diesel::sql_types::Text)]
    event_type: String,
}

// ── AC6: dedupe scopes ───────────────────────────────────────────────────────

#[tokio::test]
async fn signal_idempotency_keys_and_timers_survive_the_copy() {
    let shards = setup_two_shards().await;
    let exec_id = quiescent_fixture(&shards, "entity-dedupe").await;

    // A consumed signal carrying an idempotency key. Quiescence forbids an
    // UNconsumed one. But the key's dedupe scope must still move, or a webhook
    // retry after the migration would be delivered a second time.
    {
        let mut source = shards.source().await;
        deliver_signal(&mut source, exec_id, "webhook", Some("delivery-42")).await;
        diesel::sql_query("UPDATE harvest_signals SET consumed = TRUE WHERE workflow_exec_id = $1")
            .bind::<diesel::sql_types::Uuid, _>(exec_id.as_uuid())
            .execute(&mut source)
            .await
            .expect("consume");
    }

    migrate_execution(&shards.pool, exec_id, SOURCE, TARGET, &codecs())
        .await
        .expect("migrate");

    let mut target = shards.target().await;
    assert_eq!(
        count(
            &mut target,
            "SELECT count(*)::BIGINT AS value FROM harvest_signals \
              WHERE workflow_exec_id = $1 AND idempotency_key = 'delivery-42'",
            exec_id
        )
        .await,
        1,
        "the idempotency key must move with the run"
    );

    // The target enforces the same partial unique index, so a retried delivery
    // collides exactly as it would have on the source.
    let duplicate = diesel::sql_query(
        "INSERT INTO harvest_signals \
             (id, workflow_exec_id, signal_name, payload, consumed, idempotency_key) \
         VALUES (gen_random_uuid(), $1, 'webhook', '{}'::jsonb, FALSE, 'delivery-42')",
    )
    .bind::<diesel::sql_types::Uuid, _>(exec_id.as_uuid())
    .execute(&mut target)
    .await;
    assert!(
        duplicate.is_err(),
        "a redelivered keyed signal must still be deduped after the migration"
    );

    // The unfired timer moved with its exact fire time.
    assert_eq!(
        count(
            &mut target,
            "SELECT count(*)::BIGINT AS value FROM harvest_timers \
              WHERE workflow_exec_id = $1 AND NOT fired AND fires_at > NOW()",
            exec_id
        )
        .await,
        1
    );
}

// ── AC7: crash safety at every kill point ────────────────────────────────────

#[tokio::test]
async fn a_crash_at_every_phase_leaves_exactly_one_authoritative_shard() {
    // The kill-point contract, driven for real. Run the migration up to each
    // phase boundary and stop dead, as a process crash would. Then assert the
    // run is authoritative on exactly one shard: never zero after the resume
    // sweep, never two at any point.
    let shards = setup_two_shards().await;

    for kill_after in ["begin", "stage", "verify", "cutover"] {
        let exec_id = quiescent_fixture(&shards, &format!("kill-{kill_after}")).await;
        let (mut source, mut target) = (shards.source().await, shards.target().await);

        begin_migration(&mut source, exec_id, SOURCE, TARGET)
            .await
            .expect("begin");
        if kill_after != "begin" {
            stage_copy(&mut source, &mut target, exec_id, TARGET)
                .await
                .expect("stage");
            // A staged copy is inert: it must not be claimable even though its
            // rows exist.
            assert_eq!(
                authoritative_shards(&shards, exec_id).await,
                vec![SOURCE],
                "a staged copy must never be claimable ({kill_after})"
            );
        }
        if kill_after == "verify" || kill_after == "cutover" {
            verify_target_copy(&mut source, &mut target, exec_id, &codecs())
                .await
                .expect("verify");
        }
        if kill_after == "cutover" {
            assert!(
                commit_cutover(&mut source, exec_id, TARGET)
                    .await
                    .expect("cutover")
            );
            // Between the cutover and activation the run is claimable NOWHERE —
            // a liveness gap, never a correctness one. What must never happen is
            // TWO.
            assert!(
                authoritative_shards(&shards, exec_id).await.len() <= 1,
                "never claimable on two shards at once"
            );
        }

        // ── the crash: a fresh process picks the row up ──────────────────────
        let outcomes = resume_incomplete_migrations(&shards.pool, SOURCE, 100, "tester", &codecs())
            .await
            .expect("resume");

        let live = authoritative_shards(&shards, exec_id).await;
        assert_eq!(
            live.len(),
            1,
            "after resume, exactly one shard must be authoritative for {kill_after} \
             (got {live:?}, outcomes {outcomes:?})"
        );
        // Pre-cutover kills resume forward to the target; the design never rolls
        // a verified copy back for its own sake, only when the source woke.
        assert_eq!(
            live,
            vec![TARGET],
            "a resume must finish the migration, not abandon it ({kill_after})"
        );
    }
}

#[tokio::test]
async fn resume_finishes_a_migration_killed_after_the_cutover() {
    let shards = setup_two_shards().await;
    let exec_id = quiescent_fixture(&shards, "entity-resume").await;
    let (mut source, mut target) = (shards.source().await, shards.target().await);

    begin_migration(&mut source, exec_id, SOURCE, TARGET)
        .await
        .expect("begin");
    stage_copy(&mut source, &mut target, exec_id, TARGET)
        .await
        .expect("stage");
    verify_target_copy(&mut source, &mut target, exec_id, &codecs())
        .await
        .expect("verify");
    assert!(
        commit_cutover(&mut source, exec_id, TARGET)
            .await
            .expect("cutover")
    );

    // Crash here. The durable COMMITTED record is the only thing that knows.
    let record = load_migration(&mut source, exec_id)
        .await
        .expect("load")
        .expect("row");
    assert_eq!(record.phase, MigrationPhase::Committed);

    resume_incomplete_migrations(&shards.pool, SOURCE, 10, "tester", &codecs())
        .await
        .expect("resume");

    assert_eq!(authoritative_shards(&shards, exec_id).await, vec![TARGET]);
    let settled = load_migration(&mut source, exec_id)
        .await
        .expect("load")
        .expect("row");
    assert_eq!(settled.phase, MigrationPhase::Done);

    // Idempotent: a second sweep changes nothing.
    resume_incomplete_migrations(&shards.pool, SOURCE, 10, "tester", &codecs())
        .await
        .expect("resume twice");
    assert_eq!(authoritative_shards(&shards, exec_id).await, vec![TARGET]);
    // The operator's resume keeps its own audit operation (issue #1839), and
    // the second sweep settles nothing, so it writes no second row.
    assert_eq!(
        audits_of(&mut source, "shard.rebalance.migrate", exec_id).await,
        1
    );
    assert_eq!(auto_resume_audits(&mut source, exec_id).await, 0);
}

#[tokio::test]
async fn a_resume_aborts_a_pre_cutover_migration_whose_source_woke_up() {
    let shards = setup_two_shards().await;
    let exec_id = quiescent_fixture(&shards, "entity-woke").await;
    let (mut source, mut target) = (shards.source().await, shards.target().await);

    begin_migration(&mut source, exec_id, SOURCE, TARGET)
        .await
        .expect("begin");
    stage_copy(&mut source, &mut target, exec_id, TARGET)
        .await
        .expect("stage");
    deliver_signal(&mut source, exec_id, "poke", None).await;

    resume_incomplete_migrations(&shards.pool, SOURCE, 10, "tester", &codecs())
        .await
        .expect("resume");

    let settled = load_migration(&mut source, exec_id)
        .await
        .expect("load")
        .expect("row");
    assert_eq!(settled.phase, MigrationPhase::Aborted);
    assert_eq!(authoritative_shards(&shards, exec_id).await, vec![SOURCE]);
    assert_eq!(
        state_of(&mut target, exec_id).await,
        None,
        "an aborted migration leaves no debris on the target"
    );
}

// ── AC8: the operator batch surface ──────────────────────────────────────────

#[tokio::test]
async fn a_dry_run_writes_nothing_and_reports_the_population_a_real_run_would_move() {
    let shards = setup_two_shards().await;
    for n in 0..3 {
        quiescent_fixture(&shards, &format!("dry-{n}")).await;
    }
    // ...plus one that is not quiescent.
    let busy = quiescent_fixture(&shards, "dry-busy").await;
    {
        let mut source = shards.source().await;
        deliver_signal(&mut source, busy, "poke", None).await;
    }

    let dry =
        migrate_quiescent_executions(&shards.pool, SOURCE, TARGET, 10, true, "tester", &codecs())
            .await
            .expect("dry run");
    assert!(dry.dry_run);
    assert_eq!(dry.would_migrate(), 3);
    assert_eq!(dry.migrated(), 0);
    assert_eq!(dry.skipped(), 1);
    assert_eq!(dry.examined, 4);

    // Nothing was written anywhere.
    let mut target = shards.target().await;
    assert_eq!(
        count(
            &mut target,
            "SELECT count(*)::BIGINT AS value FROM harvest_workflow_executions \
              WHERE $1 = $1",
            busy
        )
        .await,
        0,
        "a dry run must write nothing to the target"
    );

    // The real run moves exactly the population the dry run named.
    let real =
        migrate_quiescent_executions(&shards.pool, SOURCE, TARGET, 10, false, "tester", &codecs())
            .await
            .expect("real run");
    assert_eq!(real.migrated(), dry.would_migrate());
    assert_eq!(real.skipped(), dry.skipped());
}

#[tokio::test]
async fn the_batch_is_bounded_by_its_limit_and_reports_every_outcome() {
    let shards = setup_two_shards().await;
    for n in 0..5 {
        quiescent_fixture(&shards, &format!("batch-{n}")).await;
    }

    let report =
        migrate_quiescent_executions(&shards.pool, SOURCE, TARGET, 2, false, "tester", &codecs())
            .await
            .expect("batch");
    assert_eq!(
        report.migrated(),
        2,
        "the limit must bound what actually moves"
    );
    assert_eq!(report.source_shard, SOURCE);
    assert_eq!(report.target_shard, TARGET);
    assert!(
        report
            .outcomes
            .iter()
            .all(|o| o.execution_id().shard() == SOURCE),
        "every outcome names the execution it is about"
    );

    // The remaining three are still on the source and still eligible.
    let mut source = shards.source().await;
    let remaining = list_migration_candidates(&mut source, 100, None)
        .await
        .expect("candidates");
    assert_eq!(remaining.iter().filter(|c| c.is_eligible()).count(), 3);
}

#[tokio::test]
async fn repeating_the_batch_command_advances_past_a_blocked_prefix() {
    // Issue #1317: before this fix, the scan always restarted at the
    // shard's oldest `RUNNING` row. A busy shard's oldest rows are exactly
    // the population most likely to be permanently blocked (an active
    // session, a parked child). They filled the whole `scan_limit` window
    // on every call. No amount of repeating the documented batch command
    // ever reached an eligible row sitting behind that prefix, because
    // nothing ever moved the window forward.
    let shards = setup_two_shards().await;
    let mut source = shards.source().await;

    // Four OLDER executions, permanently blocked: a worker holds their task
    // claim indefinitely (the same trick
    // `a_non_quiescent_execution_is_skipped_with_named_blockers` uses). Four,
    // not fewer, because `migrate_quiescent_executions` scans `limit * 4`
    // (clamped). With `limit = 1` that is exactly this prefix's size, so
    // the first call's window is entirely consumed by blocked rows.
    for n in 0..4 {
        let exec_id = quiescent_fixture(&shards, &format!("blocked-{n}")).await;
        diesel::sql_query(
            "UPDATE harvest_task_queue SET state = 'RUNNING', worker_id = 'stuck-worker', \
                    scheduled_at = NOW(), started_at = NOW() \
              WHERE workflow_exec_id = $1",
        )
        .bind::<diesel::sql_types::Uuid, _>(exec_id.as_uuid())
        .execute(&mut source)
        .await
        .expect("claim");
        diesel::sql_query(
            "UPDATE harvest_workflow_executions SET created_at = NOW() - INTERVAL '2 hours' \
              WHERE id = $1",
        )
        .bind::<diesel::sql_types::Uuid, _>(exec_id.as_uuid())
        .execute(&mut source)
        .await
        .expect("backdate");
    }

    // One NEWER execution, genuinely eligible.
    let eligible_id = quiescent_fixture(&shards, "eligible-behind-the-blocked-prefix").await;

    // First call: `limit` is small enough that `scan_limit` (4x, per the
    // batch's own headroom policy) exactly covers the blocked prefix. Both
    // examined rows are named `Skipped` with their blocker. The scan is
    // NOT made tighter to exclude them. An operator still sees why each
    // one did not move.
    let first =
        migrate_quiescent_executions(&shards.pool, SOURCE, TARGET, 1, true, "tester", &codecs())
            .await
            .expect("first dry run");
    assert_eq!(first.examined, 4, "the blocked prefix fills this window");
    assert_eq!(first.skipped(), 4);
    assert_eq!(first.would_migrate(), 0);
    let cursor = first
        .next_scan_cursor
        .expect("a full window must offer a cursor to resume past");

    // Repeating the SAME command with the SAME limit and no cursor would
    // find the identical two blocked rows forever -- confirm that directly.
    let repeated_without_cursor =
        migrate_quiescent_executions(&shards.pool, SOURCE, TARGET, 1, true, "tester", &codecs())
            .await
            .expect("repeated dry run");
    assert_eq!(
        repeated_without_cursor.would_migrate(),
        0,
        "without the cursor, the scan restarts at the same blocked prefix"
    );

    // With the cursor, the SAME command finds the eligible execution.
    let resumed = migrate_quiescent_executions_after(
        &shards.pool,
        SOURCE,
        TARGET,
        1,
        true,
        "tester",
        &codecs(),
        Some(cursor),
    )
    .await
    .expect("resumed dry run");
    assert_eq!(resumed.examined, 1);
    assert_eq!(resumed.would_migrate(), 1);
    match &resumed.outcomes[0] {
        MigrationOutcome::WouldMigrate { execution_id } => {
            assert_eq!(*execution_id, eligible_id);
        }
        other => panic!("expected WouldMigrate, got {other:?}"),
    }
}

#[tokio::test]
async fn the_resume_cursor_names_the_last_processed_row_not_the_last_fetched_one() {
    // Issue #1317 review: `moved >= limit` can break the loop before every
    // fetched candidate is examined. A cursor taken from the fetched
    // window's last row (instead of the last row the loop actually
    // reached) then skips every row in between. That gap is never
    // re-examined on the next call.
    let shards = setup_two_shards().await;
    let mut ids = Vec::new();
    for n in 0..5 {
        ids.push(quiescent_fixture(&shards, &format!("cursor-{n}")).await);
        // Force a distinct `created_at` per row so the scan's ASC order is
        // deterministic even at sub-millisecond fixture creation speed.
        let mut source = shards.source().await;
        diesel::sql_query(
            "UPDATE harvest_workflow_executions \
                SET created_at = NOW() - ($2::bigint * INTERVAL '1 second') \
              WHERE id = $1",
        )
        .bind::<diesel::sql_types::Uuid, _>(ids[n].as_uuid())
        .bind::<diesel::sql_types::BigInt, _>(4 - i64::try_from(n).unwrap())
        .execute(&mut source)
        .await
        .expect("backdate");
    }

    // `limit = 1` and 5 eligible rows means `scan_limit` (4x) fetches the
    // oldest 4. The loop breaks after the very first one. Rows 2-4 of the
    // window are fetched but never examined this call. `examined` must
    // report 1, not the fetched window's size of 4 (issue #1596 follow-up
    // review, comment 4052737057).
    let first =
        migrate_quiescent_executions(&shards.pool, SOURCE, TARGET, 1, true, "tester", &codecs())
            .await
            .expect("first dry run");
    assert_eq!(
        first.examined, 1,
        "only the row the loop actually reached before breaking, not the wider fetched window"
    );
    assert_eq!(first.would_migrate(), 1);
    match &first.outcomes[0] {
        MigrationOutcome::WouldMigrate { execution_id } => {
            assert_eq!(*execution_id, ids[0], "the oldest row is examined first");
        }
        other => panic!("expected WouldMigrate, got {other:?}"),
    }
    let cursor = first
        .next_scan_cursor
        .expect("a break on `moved >= limit` still leaves more to examine");

    // The resumed call must pick up the SECOND row next, not skip straight
    // past the whole first window to the fifth.
    let resumed = migrate_quiescent_executions_after(
        &shards.pool,
        SOURCE,
        TARGET,
        1,
        true,
        "tester",
        &codecs(),
        Some(cursor),
    )
    .await
    .expect("resumed dry run");
    assert_eq!(resumed.would_migrate(), 1);
    match &resumed.outcomes[0] {
        MigrationOutcome::WouldMigrate { execution_id } => {
            assert_eq!(*execution_id, ids[1], "row 2 must not be skipped over");
        }
        other => panic!("expected WouldMigrate, got {other:?}"),
    }
}

#[tokio::test]
async fn a_batch_to_the_same_shard_is_refused() {
    let shards = setup_two_shards().await;
    let error =
        migrate_quiescent_executions(&shards.pool, SOURCE, SOURCE, 1, true, "tester", &codecs())
            .await
            .expect_err("a self-migration is meaningless and would forward a row to itself");
    assert!(matches!(error, HarvestError::Config(_)), "got {error:?}");
}

#[tokio::test]
async fn a_second_concurrent_migration_for_the_same_execution_is_refused() {
    let shards = setup_two_shards().await;
    let exec_id = quiescent_fixture(&shards, "entity-double").await;
    let mut source = shards.source().await;

    begin_migration(&mut source, exec_id, SOURCE, TARGET)
        .await
        .expect("first");
    let error = begin_migration(&mut source, exec_id, SOURCE, TARGET)
        .await
        .expect_err("two operators must not open two migrations for one run");
    assert!(
        matches!(error, HarvestError::AlreadyExists { .. }),
        "got {error:?}"
    );
}

// ── Signal-parked runs: the other half of the eligible population ────────────

#[tokio::test]
async fn a_signal_parked_execution_migrates_with_its_parked_task_row() {
    let shards = setup_two_shards().await;
    let mut source = shards.source().await;
    let exec_id = insert_execution(&mut source, "entity_flow", "signal-parked").await;
    append_history(&mut source, exec_id, &[started(json!({}))]).await;
    park_on_signal(&mut source, exec_id).await;

    migrate_execution(&shards.pool, exec_id, SOURCE, TARGET, &codecs())
        .await
        .expect("migrate");

    assert_eq!(authoritative_shards(&shards, exec_id).await, vec![TARGET]);
    let mut target = shards.target().await;
    // The park shape is preserved verbatim: RUNNING with no worker is how the
    // engine represents "waiting on a signal", and a wake re-pends exactly it.
    let parked = count(
        &mut target,
        "SELECT count(*)::BIGINT AS value FROM harvest_task_queue \
          WHERE workflow_exec_id = $1 AND task_type = 'workflow' \
            AND state = 'RUNNING' AND worker_id IS NULL",
        exec_id,
    )
    .await;
    assert_eq!(parked, 1);
}

// ── The two copies of a rebalanced run ───────────────────────────────────────
//
// A rebalance seals the source rather than deleting it. So an execution's
// bytes exist in two databases until the source shard's retention collects
// the row. Every operation that reasons about "the execution" has to pick the
// right one, or both for erasure. These two tests pin the two places where
// picking the wrong one is a correctness failure, not a latency cost.

#[tokio::test]
async fn erasing_a_migrated_execution_scrubs_the_sealed_source_copy_too() {
    let shards = setup_two_shards().await;
    let exec_id = quiescent_fixture(&shards, "gdpr-subject").await;

    migrate_execution(&shards.pool, exec_id, SOURCE, TARGET, &codecs())
        .await
        .expect("migrate");

    // Retire the live copy so the erase gate admits it.
    let mut target = shards.target().await;
    diesel::sql_query(
        "UPDATE harvest_workflow_executions SET state = 'COMPLETED', completed_at = now() \
          WHERE id = $1",
    )
    .bind::<diesel::sql_types::Uuid, _>(exec_id.as_uuid())
    .execute(&mut target)
    .await
    .expect("complete the migrated run");

    // Both databases hold the subject's payload right now. That is the whole
    // hazard: an erase that visits only the shard the id routes to reports
    // success over a complete, readable second copy.
    let mut source = shards.source().await;
    assert!(
        payload_bearing_events(&mut source, exec_id).await > 0,
        "precondition: the sealed source still holds the subject's payloads"
    );

    let outcome = autumn_harvest::erase::erase_workflow_payloads_all_residences(
        &shards.pool,
        exec_id,
        "gdpr subject request",
    )
    .await
    .expect("erase across every residence");

    let mut source = shards.source().await;
    assert_eq!(
        payload_bearing_events(&mut source, exec_id).await,
        0,
        "the sealed source copy must be scrubbed, not just the live one"
    );
    let mut target = shards.target().await;
    assert_eq!(payload_bearing_events(&mut target, exec_id).await, 0);

    // And the response says so: the prior residence is named, so an operator
    // answering a regulator can point at the evidence rather than at intent.
    assert_eq!(outcome.prior_residences.len(), 1);
    assert_eq!(outcome.prior_residences[0].shard_id, SOURCE.as_i32());
    assert!(outcome.prior_residences[0].outcome.events_scrubbed > 0);
}

#[tokio::test]
async fn a_batch_signal_reaches_the_migrated_copy_not_the_sealed_source() {
    use autumn_harvest::batch::{
        BatchAction, BatchExecutorConfig, BatchFilter, BatchSubmission, get_batch_job,
        run_executor_once, submit_batch_job,
    };

    let shards = setup_two_shards().await;
    let exec_id = insert_execution(&mut shards.source().await, "entity_flow", "batch-target").await;
    let mut source = shards.source().await;
    append_history(&mut source, exec_id, &[started(json!({}))]).await;
    park_on_signal(&mut source, exec_id).await;

    migrate_execution(&shards.pool, exec_id, SOURCE, TARGET, &codecs())
        .await
        .expect("migrate");

    // The batch's all-shard scan finds the live RUNNING copy on the target.
    // Its id, though, still encodes SOURCE, because the identity is
    // deliberately never re-minted. So an origin-only pool lookup would
    // dispatch the signal into the sealed source. There the row reads as
    // MIGRATED, and the send fails.
    let mut target = shards.target().await;
    let job_id = submit_batch_job(
        &mut target,
        BatchSubmission {
            action: BatchAction::Signal,
            filter: BatchFilter {
                states: vec!["RUNNING".to_string()],
                workflow_name: Some("entity_flow".to_string()),
                search_attrs: vec![],
            },
            signal_name: Some("wake".to_string()),
            signal_payload: Some(json!({"from": "batch"})),
            idempotency_key: None,
            created_by: Some("test".to_string()),
        },
    )
    .await
    .expect("submit batch job");

    run_executor_once(&shards.pool, &BatchExecutorConfig::default())
        .await
        .expect("executor tick");

    let mut target = shards.target().await;
    let job = get_batch_job(&mut target, job_id)
        .await
        .expect("load job")
        .expect("job row");
    assert_eq!(job.completed, 1, "job errors: {:?}", job.errors);
    assert_eq!(job.failed, 0, "job errors: {:?}", job.errors);

    // The signal landed where the run actually lives, and nowhere else.
    let mut target = shards.target().await;
    assert_eq!(
        count(
            &mut target,
            "SELECT count(*)::BIGINT AS value FROM harvest_signals \
              WHERE workflow_exec_id = $1 AND signal_name = 'wake'",
            exec_id
        )
        .await,
        1
    );
    let mut source = shards.source().await;
    assert_eq!(
        count(
            &mut source,
            "SELECT count(*)::BIGINT AS value FROM harvest_signals \
              WHERE workflow_exec_id = $1 AND signal_name = 'wake'",
            exec_id
        )
        .await,
        0,
        "the sealed source must not accumulate deliveries for a run it no longer hosts"
    );
}

/// Mark `exec_id` `COMPLETED` on `conn`.
async fn complete(conn: &mut AsyncPgConnection, exec_id: ExecutionId) {
    let rows = diesel::sql_query(
        "UPDATE harvest_workflow_executions SET state = 'COMPLETED', completed_at = now() \
          WHERE id = $1",
    )
    .bind::<diesel::sql_types::Uuid, _>(exec_id.as_uuid())
    .execute(conn)
    .await
    .expect("complete the run");
    assert_eq!(rows, 1, "complete must update the row of {exec_id}");
}

/// Make `parent` the parent of the row of `child` on `conn`, as the relay
/// creates a cross-shard child.
async fn set_parent(conn: &mut AsyncPgConnection, child: ExecutionId, parent: ExecutionId) {
    let rows =
        diesel::sql_query("UPDATE harvest_workflow_executions SET parent_id = $2 WHERE id = $1")
            .bind::<diesel::sql_types::Uuid, _>(child.as_uuid())
            .bind::<diesel::sql_types::Uuid, _>(parent.as_uuid())
            .execute(conn)
            .await
            .expect("set the parent");
    assert_eq!(rows, 1, "set_parent must update the row of {child}");
}

/// The start event of `child` in the history of its parent.
fn child_started(child: ExecutionId) -> WorkflowEvent {
    WorkflowEvent::ChildWorkflowStarted {
        child_id: child,
        workflow_name: "entity_flow".to_string(),
        input: json!({"seed": 1}),
    }
}

/// A rebalance moved a cross-shard child off the shard that its id
/// encodes. That shard keeps a sealed copy, which reads as terminal. The
/// erasure of the parent lets the live copy answer the gate. It erases the
/// live copy, then scrubs the sealed copy. The rebalancer moves only root
/// runs, so the test adds the parent link after the move. This exercises
/// the defensive forward path. SQLite has no rebalance, so this test has no
/// twin.
#[tokio::test]
async fn erasing_a_parent_reaches_the_live_copy_of_a_rebalanced_child() {
    let shards = setup_three_shards().await;
    let mut parent_conn = connect(&shards.urls[0]).await;
    let parent = insert_execution(&mut parent_conn, "entity_flow", "moved-child-parent").await;
    let child = ExecutionId::new_for_shard(TARGET);
    append_history(
        &mut parent_conn,
        parent,
        &[started(json!({"seed": 1})), child_started(child)],
    )
    .await;
    complete(&mut parent_conn, parent).await;
    let mut origin = connect(&shards.urls[1]).await;
    insert_execution_with_id(&mut origin, "entity_flow", "moved-child", child, TARGET).await;
    append_history(
        &mut origin,
        child,
        &[
            started(json!({"seed": 2})),
            WorkflowEvent::TimerStarted {
                timer_id: autumn_harvest::types::TimerId::new("wake"),
                duration_secs: 604_800,
            },
        ],
    )
    .await;
    park_on_timer(&mut origin, child).await;
    let moved = migrate_execution(&shards.pool, child, TARGET, THIRD, &codecs())
        .await
        .expect("migrate the child");
    assert!(
        matches!(moved, MigrationOutcome::Migrated { .. }),
        "{moved:?}"
    );
    set_parent(&mut origin, child, parent).await;
    let mut live = connect(&shards.urls[2]).await;
    set_parent(&mut live, child, parent).await;
    complete(&mut live, child).await;

    let outcome = autumn_harvest::erase::erase_workflow_payloads_all_residences(
        &shards.pool,
        parent,
        "gdpr subject request",
    )
    .await
    .expect("erase the parent");

    assert!(outcome.failures.is_empty(), "{:?}", outcome.failures);
    assert_eq!(outcome.children.len(), 1, "{outcome:?}");
    assert_eq!(outcome.children[0].execution_id, child.to_string());
    assert_eq!(
        outcome.children[0]
            .prior_residences
            .iter()
            .map(|prior| prior.shard_id)
            .collect::<Vec<_>>(),
        vec![TARGET.as_i32()],
        "the sealed copy is reported as a prior residence"
    );
    let mut live = connect(&shards.urls[2]).await;
    assert_eq!(payload_bearing_events(&mut live, child).await, 0);
    let mut origin = connect(&shards.urls[1]).await;
    assert_eq!(payload_bearing_events(&mut origin, child).await, 0);
}

/// A rebalance moved a parent off the shard that its id encodes. A child
/// that it started later, pinned to that shard, lives where its id says.
/// The erasure of the live copy compares the shard of the row, not the bits
/// of the parent id, so it reaches the child. SQLite has no rebalance, so
/// this test has no twin.
#[tokio::test]
async fn erasing_a_rebalanced_parent_reaches_its_child_on_the_shard_of_its_id() {
    let shards = setup_two_shards().await;
    let parent = quiescent_fixture(&shards, "moved-parent").await;
    let moved = migrate_execution(&shards.pool, parent, SOURCE, TARGET, &codecs())
        .await
        .expect("migrate the parent");
    assert!(
        matches!(moved, MigrationOutcome::Migrated { .. }),
        "{moved:?}"
    );
    let child = ExecutionId::new_for_shard(SOURCE);
    let mut source = shards.source().await;
    insert_execution_with_id(&mut source, "entity_flow", "pinned-child", child, SOURCE).await;
    set_parent(&mut source, child, parent).await;
    append_history(&mut source, child, &[started(json!({"seed": 2}))]).await;
    complete(&mut source, child).await;
    let mut target = shards.target().await;
    append_more(&mut target, parent, &[child_started(child)]).await;
    complete(&mut target, parent).await;

    let outcome = autumn_harvest::erase::erase_workflow_payloads_with_pool(
        &mut target,
        parent,
        "gdpr subject request",
        Some(&shards.pool),
    )
    .await
    .expect("erase the live copy of the parent");

    assert!(outcome.failures.is_empty(), "{:?}", outcome.failures);
    assert_eq!(
        outcome
            .children
            .iter()
            .map(|node| node.execution_id.clone())
            .collect::<Vec<_>>(),
        vec![child.to_string()],
        "{outcome:?}"
    );
    let mut source = shards.source().await;
    assert_eq!(payload_bearing_events(&mut source, child).await, 0);
}

/// Event rows for `exec_id` that still carry an un-tombstoned payload field.
async fn payload_bearing_events(conn: &mut AsyncPgConnection, exec_id: ExecutionId) -> i64 {
    count(
        conn,
        "SELECT count(*)::BIGINT AS value FROM harvest_events e \
          WHERE e.workflow_exec_id = $1 \
            AND jsonb_typeof(e.event_data->'data') = 'object' \
            AND EXISTS ( \
              SELECT 1 FROM jsonb_each(e.event_data->'data') AS f(k, v) \
               WHERE k = ANY(ARRAY['input','output','payload','details','value', \
                                   'last_completion_result']) \
                 AND v <> '{\"_harvest_erased\": true}'::jsonb)",
        exec_id,
    )
    .await
}

// ── Verification is a snapshot, and pointers are collapsed ───────────────────

#[tokio::test]
async fn a_cutover_refuses_a_source_whose_history_advanced_since_verification() {
    // The window the quiescence re-check alone does not close. Between
    // verification and the cutover, the run can legitimately wake, execute a
    // whole decision cycle, append events, and park again. That window is
    // instant in the end-to-end path, but hours on a resume after a crash at
    // VERIFIED. The run is quiescent once more, so every predicate in the
    // cutover's WHERE passes. Sealing then hands authority to a copy that
    // predates that cycle. That is not a lost wake but lost PROGRESS, and it
    // is invisible afterwards.
    let shards = setup_two_shards().await;
    let exec_id = quiescent_fixture(&shards, "entity-advanced").await;
    let (mut source, mut target) = (shards.source().await, shards.target().await);

    begin_migration(&mut source, exec_id, SOURCE, TARGET)
        .await
        .expect("begin");
    stage_copy(&mut source, &mut target, exec_id, TARGET)
        .await
        .expect("stage");
    verify_target_copy(&mut source, &mut target, exec_id, &codecs())
        .await
        .expect("verify");

    // The run wakes, runs a cycle, and re-parks on a fresh long timer. Modelled
    // exactly as the engine would leave it: new events appended, and a task row
    // that is parked again rather than claimed.
    append_more(
        &mut source,
        exec_id,
        &[
            WorkflowEvent::TimerFired {
                timer_id: autumn_harvest::types::TimerId::new("wake"),
            },
            WorkflowEvent::TimerStarted {
                timer_id: autumn_harvest::types::TimerId::new("wake-2"),
                duration_secs: 604_800,
            },
        ],
    )
    .await;
    // Re-park the SAME task row on a fresh timer, as the engine does. A second
    // row would itself be a quiescence blocker. It would not model a
    // woken-and-re-parked run at all.
    diesel::sql_query(
        "UPDATE harvest_timers SET fired = TRUE WHERE workflow_exec_id = $1 AND timer_id = 'wake'",
    )
    .bind::<diesel::sql_types::Uuid, _>(exec_id.as_uuid())
    .execute(&mut source)
    .await
    .expect("fire the old timer");
    diesel::sql_query(
        "INSERT INTO harvest_timers (id, workflow_exec_id, timer_id, fires_at, fired) \
         VALUES (gen_random_uuid(), $1, 'wake-2', NOW() + interval '7 days', FALSE)",
    )
    .bind::<diesel::sql_types::Uuid, _>(exec_id.as_uuid())
    .execute(&mut source)
    .await
    .expect("start the new timer");
    diesel::sql_query(
        "UPDATE harvest_task_queue SET state = 'PENDING', worker_id = NULL, \
             started_at = NULL, scheduled_at = NOW() + interval '7 days' \
           WHERE workflow_exec_id = $1 AND task_type = 'workflow'",
    )
    .bind::<diesel::sql_types::Uuid, _>(exec_id.as_uuid())
    .execute(&mut source)
    .await
    .expect("re-park the task row");

    // Quiescence alone says yes...
    assert!(
        assess_quiescence(
            &observe_quiescence(&mut source, exec_id)
                .await
                .expect("observe")
        )
        .is_eligible(),
        "precondition: the re-parked run is quiescent again, so quiescence \
         alone would license the cutover"
    );

    // ...and the cutover still refuses, because the verified copy is stale.
    let committed = commit_cutover(&mut source, exec_id, TARGET)
        .await
        .expect("cutover query");
    assert!(
        !committed,
        "the cutover must refuse a source whose history advanced past the \
         verified copy"
    );
    assert_eq!(
        state_of(&mut source, exec_id).await.as_deref(),
        Some("RUNNING"),
        "the source must be left untouched"
    );
    assert_eq!(authoritative_shards(&shards, exec_id).await, vec![SOURCE]);

    // And the refusal is not a wedge. A resume sweep settles the record: it
    // declines the cutover for the same reason and aborts. That leaves exactly
    // one authoritative shard and nothing for an operator to clean up by hand.
    // The run is simply migrated later, from its current history.
    resume_incomplete_migrations(&shards.pool, SOURCE, 10, "tester", &codecs())
        .await
        .expect("resume");
    assert_eq!(authoritative_shards(&shards, exec_id).await, vec![SOURCE]);
    let record = load_migration(&mut source, exec_id)
        .await
        .expect("load")
        .expect("row");
    assert_eq!(record.phase, MigrationPhase::Aborted);
}

#[tokio::test]
async fn erasing_a_twice_migrated_run_scrubs_the_intermediate_shard_too() {
    // The forwarding pointers are deliberately COLLAPSED: after A -> B -> C,
    // A points straight at C and B has vanished from the pointer graph. B's
    // sealed copy still holds every payload it had. A residence chain derived
    // from the pointers would therefore report [A, C] and an erasure built on
    // it would claim success having never touched B.
    let shards = setup_three_shards().await;
    let mut a = connect(&shards.urls[0]).await;
    let exec_id = insert_execution(&mut a, "entity_flow", "gdpr-two-hop").await;
    append_history(&mut a, exec_id, &[started(json!({"pii": "subject"}))]).await;
    park_on_signal(&mut a, exec_id).await;

    migrate_execution(&shards.pool, exec_id, SOURCE, TARGET, &codecs())
        .await
        .expect("A -> B");
    migrate_execution(&shards.pool, exec_id, TARGET, THIRD, &codecs())
        .await
        .expect("B -> C");

    // The pointer graph has been collapsed past B...
    let mut a = connect(&shards.urls[0]).await;
    assert_eq!(
        forward_of(&mut a, exec_id).await,
        Some(THIRD.as_i32()),
        "precondition: the origin's pointer was collapsed straight to the newest \
         residence, erasing B from the pointer graph"
    );
    // ...but B still holds the payloads.
    let mut b = connect(&shards.urls[1]).await;
    assert!(
        payload_bearing_events(&mut b, exec_id).await > 0,
        "precondition: the intermediate sealed copy still holds the subject's data"
    );

    let mut c = connect(&shards.urls[2]).await;
    diesel::sql_query(
        "UPDATE harvest_workflow_executions SET state = 'COMPLETED', completed_at = now() \
          WHERE id = $1",
    )
    .bind::<diesel::sql_types::Uuid, _>(exec_id.as_uuid())
    .execute(&mut c)
    .await
    .expect("complete the migrated run");

    let outcome = autumn_harvest::erase::erase_workflow_payloads_all_residences(
        &shards.pool,
        exec_id,
        "gdpr subject request",
    )
    .await
    .expect("erase across every residence");

    for (label, url) in [
        ("A", &shards.urls[0]),
        ("B", &shards.urls[1]),
        ("C", &shards.urls[2]),
    ] {
        let mut conn = connect(url).await;
        assert_eq!(
            payload_bearing_events(&mut conn, exec_id).await,
            0,
            "shard {label} still holds un-erased payloads"
        );
    }
    let named: Vec<i32> = outcome
        .prior_residences
        .iter()
        .map(|r| r.shard_id)
        .collect();
    assert_eq!(
        named,
        vec![SOURCE.as_i32(), TARGET.as_i32()],
        "both prior residences must be named, oldest first"
    );
}

// ── The residence history outliving the row it lived on ──────────────────────

#[tokio::test]
async fn erasure_still_reaches_the_source_after_target_retention_summarised_the_run() {
    // The live shard's retention janitor eventually deletes a terminal run's
    // execution row and keeps only a compact `harvest_execution_summaries` row.
    // The sealed source copies are NOT collected with it, so their payloads
    // are still there. Retention deliberately never purges a `MIGRATED` row,
    // because that would destroy the forwarding pointer. A residence lookup
    // that read "never migrated" from the execution row's absence would report
    // a clean erasure over exactly those copies.
    let shards = setup_two_shards().await;
    let exec_id = quiescent_fixture(&shards, "gdpr-summarised").await;

    migrate_execution(&shards.pool, exec_id, SOURCE, TARGET, &codecs())
        .await
        .expect("migrate");

    // Demote the live copy exactly as retention does: a summary row carrying
    // the residence history, and no execution row.
    let mut target = shards.target().await;
    diesel::sql_query(
        "INSERT INTO harvest_execution_summaries \
             (execution_id, workflow_name, workflow_id, state, started_at, completed_at, \
              duration_ms, shard_id, search_attrs, result, error, parent_id, \
              migrated_from_shards) \
         SELECT e.id, e.workflow_name, e.workflow_id, 'COMPLETED', e.started_at, NOW(), 0, \
                e.shard_id, e.search_attrs, e.input, NULL, e.parent_id, e.migrated_from_shards \
           FROM harvest_workflow_executions e WHERE e.id = $1",
    )
    .bind::<diesel::sql_types::Uuid, _>(exec_id.as_uuid())
    .execute(&mut target)
    .await
    .expect("summarise");
    diesel::sql_query("DELETE FROM harvest_workflow_executions WHERE id = $1")
        .bind::<diesel::sql_types::Uuid, _>(exec_id.as_uuid())
        .execute(&mut target)
        .await
        .expect("retention-delete the execution row");

    let mut source = shards.source().await;
    assert!(
        payload_bearing_events(&mut source, exec_id).await > 0,
        "precondition: the sealed source still holds the subject's payloads"
    );

    let outcome = autumn_harvest::erase::erase_workflow_payloads_all_residences(
        &shards.pool,
        exec_id,
        "gdpr subject request",
    )
    .await
    .expect("erase across every residence");

    let mut source = shards.source().await;
    assert_eq!(
        payload_bearing_events(&mut source, exec_id).await,
        0,
        "the residence history must survive the execution row's collection"
    );
    assert_eq!(outcome.prior_residences.len(), 1);
    assert_eq!(outcome.prior_residences[0].shard_id, SOURCE.as_i32());
}

#[tokio::test]
async fn the_caller_residence_is_read_from_the_held_row_not_decoded_from_its_id() {
    // The outbox sweeps decide whether a delivery target resolves to the same
    // POOL they already transact on. `ExecutionId` encodes where a run
    // originated. A caller that was itself rebalanced would compare its origin
    // against the target's residence. It would call two connections to the
    // same database "cross-pool" and take the branch that checks out a second
    // connection. That connection comes from the pool already driving the
    // transaction, so a pool of the supported minimum size one self-deadlocks.
    let shards = setup_two_shards().await;
    let exec_id = quiescent_fixture(&shards, "entity-caller").await;

    let mut source = shards.source().await;
    assert_eq!(
        autumn_harvest::shard_rebalance::shard_of_held_row(&mut source, exec_id).await,
        Some(SOURCE)
    );

    migrate_execution(&shards.pool, exec_id, SOURCE, TARGET, &codecs())
        .await
        .expect("migrate");

    // The id still encodes SOURCE, because the identity is never re-minted.
    // But the run now lives on TARGET, and the connection that holds it says so.
    assert_eq!(exec_id.shard(), SOURCE);
    let mut target = shards.target().await;
    assert_eq!(
        autumn_harvest::shard_rebalance::shard_of_held_row(&mut target, exec_id).await,
        Some(TARGET),
        "the held row's shard_id follows the run across a migration"
    );

    // A connection that does not hold the row at all answers None. So the
    // caller falls back to the id's encoded shard (the pre-#964 behaviour),
    // not to a wrong shard.
    let mut other = shards.source().await;
    assert_eq!(
        autumn_harvest::shard_rebalance::shard_of_held_row(&mut other, ExecutionId::new()).await,
        None
    );
}

#[tokio::test]
async fn conn_for_execution_forwarded_with_shard_names_the_connection_it_returns() {
    // Issue #1317 review: a caller may need to attribute a connection to a
    // shard (an audit log, say). It must read that off THIS call's own
    // return value. A caller that instead re-resolves with a separate
    // `resolve_execution_shard` call while still holding this connection can
    // deadlock a pool-size-one shard against itself.
    let shards = setup_two_shards().await;
    let exec_id = quiescent_fixture(&shards, "with-shard").await;

    let (mut conn, shard) = conn_for_execution_forwarded_with_shard(&shards.pool, exec_id)
        .await
        .expect("resolve before any migration");
    assert_eq!(
        shard, SOURCE,
        "an un-migrated execution resolves to its origin"
    );
    assert_eq!(
        autumn_harvest::shard_rebalance::shard_of_held_row(&mut conn, exec_id).await,
        Some(SOURCE),
        "the returned connection must actually be checked out from `shard`"
    );
    drop(conn);

    migrate_execution(&shards.pool, exec_id, SOURCE, TARGET, &codecs())
        .await
        .expect("migrate");

    let (mut conn, shard) = conn_for_execution_forwarded_with_shard(&shards.pool, exec_id)
        .await
        .expect("resolve after migration");
    assert_eq!(
        shard, TARGET,
        "the returned shard must follow the run across a migration"
    );
    assert_eq!(
        autumn_harvest::shard_rebalance::shard_of_held_row(&mut conn, exec_id).await,
        Some(TARGET),
        "the returned connection must be checked out from the NEW shard, not the origin"
    );
}

// ── A terminate-and-replace start over a rebalanced prior ───────────────────

#[tokio::test]
async fn a_terminate_existing_start_refuses_a_rebalanced_prior_instead_of_replacing_it() {
    // `MIGRATED` counts as an active conflict because the run is still live,
    // just elsewhere. The terminate-and-replace branch cannot honour that from
    // here. Its `inline_cancel` matches only RUNNING/PAUSED, so it no-ops
    // against the seal. `replace_execution` would then seal the row
    // CONTINUED_AS_NEW, which the active-uniqueness index excludes. It would
    // insert a fresh run and release the business key while the real run keeps
    // executing on its target shard. Two live runs for one key.
    let shards = setup_two_shards().await;
    let exec_id = quiescent_fixture(&shards, "terminate-me").await;

    migrate_execution(&shards.pool, exec_id, SOURCE, TARGET, &codecs())
        .await
        .expect("migrate");

    let mut source = shards.source().await;
    let err = autumn_harvest::execution::start_or_load_workflow_execution(
        &mut source,
        terminate_existing_start("entity_flow", "terminate-me"),
        None,
    )
    .await
    .expect_err("a start that would replace a rebalanced prior must be refused");
    assert!(
        matches!(err, HarvestError::ShardUnavailable { .. }),
        "expected a retryable ShardUnavailable naming the live residence, got {err:?}"
    );

    // The seal is untouched, so the business key is still held and the live
    // copy on the target is still the only run.
    assert_eq!(
        state_of(&mut source, exec_id).await.as_deref(),
        Some("MIGRATED")
    );
    assert_eq!(authoritative_shards(&shards, exec_id).await, vec![TARGET]);
}

// ── Issue #1317: a completed migrated run must release its business key ─────

#[tokio::test]
async fn a_seal_whose_live_copy_never_finished_is_not_reconciled() {
    // Guards the reconciler itself against the false-positive direction:
    // a still-live target must never be marked observed-terminal.
    let shards = setup_two_shards().await;
    let exec_id = quiescent_fixture(&shards, "still-running").await;
    migrate_execution(&shards.pool, exec_id, SOURCE, TARGET, &codecs())
        .await
        .expect("migrate");

    let mut source = shards.source().await;
    let reconciled =
        reconcile_migrated_seal_terminality(&mut source, &shards.pool, exec_id, SOURCE)
            .await
            .expect("reconcile must not fail merely because the live copy is still running");
    assert!(
        !reconciled,
        "a live, non-terminal target must not be reconciled"
    );
}

#[tokio::test]
async fn a_continued_as_new_target_with_a_live_successor_is_not_reconciled() {
    // Issue #1317 review: `CONTINUED_AS_NEW` is terminal for the ROW, but
    // continuing as new inserts a successor under the same business key in
    // the same transaction. The seal must not release while that successor
    // is still live. Otherwise a normal start on the source can insert a
    // second live run for the same key.
    let shards = setup_two_shards().await;
    let exec_id = quiescent_fixture(&shards, "chained-continuation").await;
    migrate_execution(&shards.pool, exec_id, SOURCE, TARGET, &codecs())
        .await
        .expect("migrate");

    let mut target = shards.target().await;
    diesel::sql_query(
        "UPDATE harvest_workflow_executions SET state = 'CONTINUED_AS_NEW', \
                completed_at = now() \
          WHERE id = $1",
    )
    .bind::<diesel::sql_types::Uuid, _>(exec_id.as_uuid())
    .execute(&mut target)
    .await
    .expect("seal the predecessor as continued");
    let successor = insert_execution_with_id(
        &mut target,
        "entity_flow",
        "chained-continuation",
        ExecutionId::new_for_shard(TARGET),
        TARGET,
    )
    .await;

    let mut source = shards.source().await;
    let reconciled =
        reconcile_migrated_seal_terminality(&mut source, &shards.pool, exec_id, SOURCE)
            .await
            .expect("reconcile must not fail merely because a successor is live");
    assert!(
        !reconciled,
        "the business key is still live under the successor; the seal must not release"
    );

    // Once the successor itself finishes with no further chain, the whole
    // logical run is genuinely done and the seal may release.
    diesel::sql_query(
        "UPDATE harvest_workflow_executions SET state = 'COMPLETED', completed_at = now() \
          WHERE id = $1",
    )
    .bind::<diesel::sql_types::Uuid, _>(successor.as_uuid())
    .execute(&mut target)
    .await
    .expect("complete the successor");
    let reconciled_after_successor_completes =
        reconcile_migrated_seal_terminality(&mut source, &shards.pool, exec_id, SOURCE)
            .await
            .expect("reconcile");
    assert!(
        reconciled_after_successor_completes,
        "once the successor also finishes, the seal must release"
    );
}

#[tokio::test]
async fn a_continued_as_new_target_with_a_resettable_terminal_successor_is_not_reconciled() {
    // Issue #1317 review, P1 follow-up (companion to the test above): the
    // successor can also land in `FAILED`/`CANCELLED`/`TIMED_OUT` instead of
    // staying live. Those states are resettable, exactly like the
    // predecessor's own row is (see the test below this one). A reset forks
    // a fresh same-key run on the successor's shard. The seal must
    // therefore keep treating a resettable-terminal successor as an
    // occupant, not just a live one.
    let shards = setup_two_shards().await;
    let exec_id = quiescent_fixture(&shards, "chained-then-failed-successor").await;
    migrate_execution(&shards.pool, exec_id, SOURCE, TARGET, &codecs())
        .await
        .expect("migrate");

    let mut target = shards.target().await;
    diesel::sql_query(
        "UPDATE harvest_workflow_executions SET state = 'CONTINUED_AS_NEW', \
                completed_at = now() \
          WHERE id = $1",
    )
    .bind::<diesel::sql_types::Uuid, _>(exec_id.as_uuid())
    .execute(&mut target)
    .await
    .expect("seal the predecessor as continued");
    let successor = insert_execution_with_id(
        &mut target,
        "entity_flow",
        "chained-then-failed-successor",
        ExecutionId::new_for_shard(TARGET),
        TARGET,
    )
    .await;
    diesel::sql_query(
        "UPDATE harvest_workflow_executions SET state = 'FAILED', completed_at = now() \
          WHERE id = $1",
    )
    .bind::<diesel::sql_types::Uuid, _>(successor.as_uuid())
    .execute(&mut target)
    .await
    .expect("fail the successor");

    let mut source = shards.source().await;
    let reconciled =
        reconcile_migrated_seal_terminality(&mut source, &shards.pool, exec_id, SOURCE)
            .await
            .expect("reconcile must not fail merely because the successor failed");
    assert!(
        !reconciled,
        "a FAILED successor remains resettable into a fresh live run; the \
         predecessor's seal must not release"
    );

    // Once the successor is sealed TERMINATED by a real reset (or otherwise
    // becomes genuinely unresettable), the seal may release.
    diesel::sql_query("UPDATE harvest_workflow_executions SET state = 'TERMINATED' WHERE id = $1")
        .bind::<diesel::sql_types::Uuid, _>(successor.as_uuid())
        .execute(&mut target)
        .await
        .expect("seal the failed successor terminated, as a real reset would");
    let reconciled_after_terminated =
        reconcile_migrated_seal_terminality(&mut source, &shards.pool, exec_id, SOURCE)
            .await
            .expect("reconcile");
    assert!(
        reconciled_after_terminated,
        "once the successor is genuinely unresettable, the seal must release"
    );
}

#[tokio::test]
async fn a_failed_target_is_not_reconciled_until_it_becomes_unresettable() {
    // Issue #1317 review. `FAILED`/`CANCELLED`/`TIMED_OUT` are terminal for
    // the row, but `reset.rs`'s `validate_source_execution` permits
    // resetting a row in any of those three states. A reset can fork a
    // fresh same-key execution at an arbitrary future time, only then
    // sealing the old row `TERMINATED`. Releasing this seal while the
    // target sits at one of those three states would leave a standing
    // window. A later reset could fork a live run on the target shard. No
    // seal is left on the source shard to stop a normal start from also
    // succeeding there. The seal must wait for a genuinely final state.
    let shards = setup_two_shards().await;
    let exec_id = quiescent_fixture(&shards, "resettable-target").await;
    migrate_execution(&shards.pool, exec_id, SOURCE, TARGET, &codecs())
        .await
        .expect("migrate");

    let mut target = shards.target().await;
    diesel::sql_query(
        "UPDATE harvest_workflow_executions SET state = 'FAILED', completed_at = now() \
          WHERE id = $1",
    )
    .bind::<diesel::sql_types::Uuid, _>(exec_id.as_uuid())
    .execute(&mut target)
    .await
    .expect("fail the migrated run");

    let mut source = shards.source().await;
    let reconciled =
        reconcile_migrated_seal_terminality(&mut source, &shards.pool, exec_id, SOURCE)
            .await
            .expect("reconcile must not fail merely because the target failed");
    assert!(
        !reconciled,
        "a FAILED target remains resettable into a fresh live run; the seal must not release"
    );

    // A reset seals the source row TERMINATED once it forks (`reset.rs`).
    // TERMINATED is rejected as a reset source ("nothing to retry"), so it
    // is genuinely final -- the seal may now release.
    diesel::sql_query("UPDATE harvest_workflow_executions SET state = 'TERMINATED' WHERE id = $1")
        .bind::<diesel::sql_types::Uuid, _>(exec_id.as_uuid())
        .execute(&mut target)
        .await
        .expect("seal the failed run terminated, as a real reset would");
    let reconciled_after_terminated =
        reconcile_migrated_seal_terminality(&mut source, &shards.pool, exec_id, SOURCE)
            .await
            .expect("reconcile");
    assert!(
        reconciled_after_terminated,
        "once the target is genuinely unresettable, the seal must release"
    );
}

#[tokio::test]
async fn a_failed_target_reconciles_once_retention_demotes_it_to_a_summary() {
    // Issue #1317 review, P1 follow-up (companion to the test above). A
    // FAILED/CANCELLED/TIMED_OUT target holds the seal open because
    // `reset.rs` can still fork a fresh run from it. That stops being true
    // once retention deletes the execution row and leaves only a
    // `harvest_execution_summaries` tombstone. `reset.rs`'s
    // `load_source_execution` loads a full `WorkflowExecution` row and
    // returns `NotFound` on a summary-only row. Nothing can ever reset it
    // again. The seal must release once the row itself is gone, not
    // stay blocked by a stored state that can no longer be acted on.
    let shards = setup_two_shards().await;
    let exec_id = quiescent_fixture(&shards, "failed-then-summarised").await;
    migrate_execution(&shards.pool, exec_id, SOURCE, TARGET, &codecs())
        .await
        .expect("migrate");

    let mut target = shards.target().await;
    diesel::sql_query(
        "UPDATE harvest_workflow_executions SET state = 'FAILED', completed_at = now() \
          WHERE id = $1",
    )
    .bind::<diesel::sql_types::Uuid, _>(exec_id.as_uuid())
    .execute(&mut target)
    .await
    .expect("fail the migrated run");

    let mut source = shards.source().await;
    let reconciled_while_row_exists =
        reconcile_migrated_seal_terminality(&mut source, &shards.pool, exec_id, SOURCE)
            .await
            .expect("reconcile must not fail merely because the target failed");
    assert!(
        !reconciled_while_row_exists,
        "a FAILED target remains resettable while its execution row exists"
    );

    // Demote the live copy exactly as retention does: a summary row
    // carrying its last state, and no execution row.
    diesel::sql_query(
        "INSERT INTO harvest_execution_summaries \
             (execution_id, workflow_name, workflow_id, state, started_at, completed_at, \
              duration_ms, shard_id, search_attrs, result, error, parent_id, \
              migrated_from_shards) \
         SELECT e.id, e.workflow_name, e.workflow_id, 'FAILED', e.started_at, NOW(), 0, \
                e.shard_id, e.search_attrs, NULL, NULL, e.parent_id, e.migrated_from_shards \
           FROM harvest_workflow_executions e WHERE e.id = $1",
    )
    .bind::<diesel::sql_types::Uuid, _>(exec_id.as_uuid())
    .execute(&mut target)
    .await
    .expect("summarise");
    diesel::sql_query("DELETE FROM harvest_workflow_executions WHERE id = $1")
        .bind::<diesel::sql_types::Uuid, _>(exec_id.as_uuid())
        .execute(&mut target)
        .await
        .expect("retention-delete the execution row");

    let reconciled_after_summarised =
        reconcile_migrated_seal_terminality(&mut source, &shards.pool, exec_id, SOURCE)
            .await
            .expect("reconcile must not fail once only a summary remains");
    assert!(
        reconciled_after_summarised,
        "once retention demotes a FAILED target to a summary, nothing can \
         reset it again, so the seal must release"
    );
}

#[tokio::test]
async fn a_reconciled_migrated_successor_no_longer_blocks_its_predecessors_seal() {
    // Issue #1317: a successor that is itself migrated and reconciled stays
    // `MIGRATED` forever. Reconciliation records `migrated_run_terminal_at`.
    // It never changes `state`. The occupancy check must stop treating that
    // successor as an active occupant once it is observed-terminal.
    // Otherwise the predecessor's seal blocks forever, even after the whole
    // logical chain has genuinely finished.
    let shards = setup_two_shards().await;
    let exec_id = quiescent_fixture(&shards, "chained-then-migrated-successor").await;
    migrate_execution(&shards.pool, exec_id, SOURCE, TARGET, &codecs())
        .await
        .expect("migrate");

    let mut target = shards.target().await;
    diesel::sql_query(
        "UPDATE harvest_workflow_executions SET state = 'CONTINUED_AS_NEW', \
                completed_at = now() \
          WHERE id = $1",
    )
    .bind::<diesel::sql_types::Uuid, _>(exec_id.as_uuid())
    .execute(&mut target)
    .await
    .expect("seal the predecessor as continued");
    let successor = insert_execution_with_id(
        &mut target,
        "entity_flow",
        "chained-then-migrated-successor",
        ExecutionId::new_for_shard(TARGET),
        TARGET,
    )
    .await;

    // The successor migrates again (to a third shard, out of scope for
    // this fixture) and is sealed `MIGRATED` on the target, unreconciled.
    diesel::sql_query(
        "UPDATE harvest_workflow_executions \
            SET state = 'MIGRATED', migrated_to_shard = $2, migrated_at = NOW() \
          WHERE id = $1",
    )
    .bind::<diesel::sql_types::Uuid, _>(successor.as_uuid())
    .bind::<diesel::sql_types::Integer, _>(THIRD.as_i32())
    .execute(&mut target)
    .await
    .expect("seal the successor as migrated");

    let mut source = shards.source().await;
    let reconciled_while_successor_unreconciled =
        reconcile_migrated_seal_terminality(&mut source, &shards.pool, exec_id, SOURCE)
            .await
            .expect("reconcile must not fail merely because the successor is unreconciled");
    assert!(
        !reconciled_while_successor_unreconciled,
        "an unreconciled MIGRATED successor still occupies the business key"
    );

    // The successor's own reconciliation observes its live copy terminal
    // and records that here -- without touching `state`.
    diesel::sql_query(
        "UPDATE harvest_workflow_executions SET migrated_run_terminal_at = now() \
          WHERE id = $1",
    )
    .bind::<diesel::sql_types::Uuid, _>(successor.as_uuid())
    .execute(&mut target)
    .await
    .expect("mark the successor observed-terminal");

    let reconciled_after_successor_reconciles =
        reconcile_migrated_seal_terminality(&mut source, &shards.pool, exec_id, SOURCE)
            .await
            .expect("reconcile");
    assert!(
        reconciled_after_successor_reconciles,
        "a reconciled MIGRATED successor no longer occupies the business key, \
         so the predecessor's seal must release"
    );
}

#[tokio::test]
async fn a_summarised_failed_successor_records_its_own_outcome_not_the_predecessors() {
    // Issue #1596 review, on the #1317 reconciler. Once the
    // successor's own execution row is gone, `occupied` naturally reports
    // "not occupied". That alone does not look wrong. The bug was
    // recording the predecessor's own stale `CONTINUED_AS_NEW` as the
    // observed terminal state, instead of the successor's real `FAILED`
    // outcome. A later `AllowDuplicateFailedOnly` start would then attach
    // to the seal instead of starting the promised retry. It would do so
    // because `CONTINUED_AS_NEW` does not read as a failure.
    let shards = setup_two_shards().await;
    let exec_id = quiescent_fixture(&shards, "chained-then-summarised-successor").await;
    migrate_execution(&shards.pool, exec_id, SOURCE, TARGET, &codecs())
        .await
        .expect("migrate");

    let mut target = shards.target().await;
    diesel::sql_query(
        "UPDATE harvest_workflow_executions SET state = 'CONTINUED_AS_NEW', \
                completed_at = now() \
          WHERE id = $1",
    )
    .bind::<diesel::sql_types::Uuid, _>(exec_id.as_uuid())
    .execute(&mut target)
    .await
    .expect("seal the predecessor as continued");
    let successor = insert_execution_with_id(
        &mut target,
        "entity_flow",
        "chained-then-summarised-successor",
        ExecutionId::new_for_shard(TARGET),
        TARGET,
    )
    .await;
    diesel::sql_query(
        "UPDATE harvest_workflow_executions SET state = 'FAILED', completed_at = now() \
          WHERE id = $1",
    )
    .bind::<diesel::sql_types::Uuid, _>(successor.as_uuid())
    .execute(&mut target)
    .await
    .expect("fail the successor");

    let mut source = shards.source().await;
    let reconciled_while_row_exists =
        reconcile_migrated_seal_terminality(&mut source, &shards.pool, exec_id, SOURCE)
            .await
            .expect("reconcile must not fail merely because the successor failed");
    assert!(
        !reconciled_while_row_exists,
        "a FAILED successor remains resettable while its execution row exists"
    );

    // Demote the successor exactly as retention does: a summary row
    // carrying its last state, and no execution row. The predecessor's own
    // row is untouched, so it still resolves as `CONTINUED_AS_NEW`.
    diesel::sql_query(
        "INSERT INTO harvest_execution_summaries \
             (execution_id, workflow_name, workflow_id, state, started_at, completed_at, \
              duration_ms, shard_id, search_attrs, result, error, parent_id, \
              migrated_from_shards) \
         SELECT e.id, e.workflow_name, e.workflow_id, 'FAILED', e.started_at, NOW(), 0, \
                e.shard_id, e.search_attrs, NULL, NULL, e.parent_id, e.migrated_from_shards \
           FROM harvest_workflow_executions e WHERE e.id = $1",
    )
    .bind::<diesel::sql_types::Uuid, _>(successor.as_uuid())
    .execute(&mut target)
    .await
    .expect("summarise the successor");
    diesel::sql_query("DELETE FROM harvest_workflow_executions WHERE id = $1")
        .bind::<diesel::sql_types::Uuid, _>(successor.as_uuid())
        .execute(&mut target)
        .await
        .expect("retention-delete the successor's execution row");

    let reconciled_after_summarised =
        reconcile_migrated_seal_terminality(&mut source, &shards.pool, exec_id, SOURCE)
            .await
            .expect("reconcile must not fail once only a summary remains");
    assert!(
        reconciled_after_summarised,
        "the business key is no longer occupied once the summary-only \
         successor replaces the deleted row"
    );
    assert_eq!(
        terminal_state_of(&mut source, exec_id).await.as_deref(),
        Some("FAILED"),
        "the seal must record the successor's own FAILED outcome, not the \
         predecessor's stale CONTINUED_AS_NEW state"
    );
}

/// Issue #1596 review, `comment_id` 4055896564 (P1). `reset.rs` forks a
/// successor exactly like continue-as-new does: it seals the source row
/// `TERMINATED` and inserts a fresh same-key execution in the same
/// transaction. Before this fix, a `TERMINATED` predecessor's own state
/// was reported as the final answer without ever chasing to the fork.
/// A fork that is already COMPLETED never occupies the business key at
/// all, so that reconciled the predecessor's seal as `TERMINATED`
/// instead of `COMPLETED`.
#[tokio::test]
async fn a_reset_terminated_predecessor_resolves_through_to_its_forks_completed_outcome() {
    let shards = setup_two_shards().await;
    let exec_id = quiescent_fixture(&shards, "reset-then-completed-fork").await;
    migrate_execution(&shards.pool, exec_id, SOURCE, TARGET, &codecs())
        .await
        .expect("migrate");

    let mut target = shards.target().await;
    // Seal the predecessor exactly as `reset.rs`'s `terminate_source_
    // execution` does: TERMINATED, not CONTINUED_AS_NEW.
    diesel::sql_query(
        "UPDATE harvest_workflow_executions SET state = 'TERMINATED', completed_at = now() \
          WHERE id = $1",
    )
    .bind::<diesel::sql_types::Uuid, _>(exec_id.as_uuid())
    .execute(&mut target)
    .await
    .expect("seal the predecessor as reset-terminated");
    let fork = insert_execution_with_id(
        &mut target,
        "entity_flow",
        "reset-then-completed-fork",
        ExecutionId::new_for_shard(TARGET),
        TARGET,
    )
    .await;
    diesel::sql_query(
        "UPDATE harvest_workflow_executions SET state = 'COMPLETED', completed_at = now() \
          WHERE id = $1",
    )
    .bind::<diesel::sql_types::Uuid, _>(fork.as_uuid())
    .execute(&mut target)
    .await
    .expect("complete the fork");

    let mut source = shards.source().await;
    let reconciled =
        reconcile_migrated_seal_terminality(&mut source, &shards.pool, exec_id, SOURCE)
            .await
            .expect("reconcile must not fail once the fork is COMPLETED");
    assert!(
        reconciled,
        "a COMPLETED fork never occupies the business key, so the \
         predecessor's seal must release immediately"
    );
    assert_eq!(
        terminal_state_of(&mut source, exec_id).await.as_deref(),
        Some("COMPLETED"),
        "the seal must record the fork's own COMPLETED outcome, not the \
         predecessor's stale TERMINATED state"
    );
}

/// Issue #1596 review, `comment_id` 4055896564 (P1), companion to the
/// COMPLETED-fork test above. The fork's own row can also be
/// retention-demoted to a summary before the predecessor ever reconciles,
/// exactly as `a_summarised_failed_successor_records_its_own_outcome_not_
/// the_predecessors` already covers for a `CONTINUED_AS_NEW` predecessor.
/// The `occupied` check then sees nothing: no execution row, and a
/// summary carries no active state. Before this fix, the predecessor's
/// own `TERMINATED` was then reported as final, instead of chasing
/// through to the fork's real `FAILED` outcome.
#[tokio::test]
async fn a_reset_terminated_predecessor_resolves_through_to_its_forks_summarised_failed_outcome() {
    let shards = setup_two_shards().await;
    let exec_id = quiescent_fixture(&shards, "reset-then-summarised-fork").await;
    migrate_execution(&shards.pool, exec_id, SOURCE, TARGET, &codecs())
        .await
        .expect("migrate");

    let mut target = shards.target().await;
    diesel::sql_query(
        "UPDATE harvest_workflow_executions SET state = 'TERMINATED', completed_at = now() \
          WHERE id = $1",
    )
    .bind::<diesel::sql_types::Uuid, _>(exec_id.as_uuid())
    .execute(&mut target)
    .await
    .expect("seal the predecessor as reset-terminated");
    let fork = insert_execution_with_id(
        &mut target,
        "entity_flow",
        "reset-then-summarised-fork",
        ExecutionId::new_for_shard(TARGET),
        TARGET,
    )
    .await;
    diesel::sql_query(
        "UPDATE harvest_workflow_executions SET state = 'FAILED', completed_at = now() \
          WHERE id = $1",
    )
    .bind::<diesel::sql_types::Uuid, _>(fork.as_uuid())
    .execute(&mut target)
    .await
    .expect("fail the fork");

    let mut source = shards.source().await;
    let reconciled_while_row_exists =
        reconcile_migrated_seal_terminality(&mut source, &shards.pool, exec_id, SOURCE)
            .await
            .expect("reconcile must not fail merely because the fork failed");
    assert!(
        !reconciled_while_row_exists,
        "a FAILED fork remains resettable while its execution row exists"
    );

    // Demote the fork exactly as retention does: a summary row carrying
    // its last state, and no execution row. The predecessor's own row is
    // untouched, so it still resolves as TERMINATED.
    diesel::sql_query(
        "INSERT INTO harvest_execution_summaries \
             (execution_id, workflow_name, workflow_id, state, started_at, completed_at, \
              duration_ms, shard_id, search_attrs, result, error, parent_id, \
              migrated_from_shards) \
         SELECT e.id, e.workflow_name, e.workflow_id, 'FAILED', e.started_at, NOW(), 0, \
                e.shard_id, e.search_attrs, NULL, NULL, e.parent_id, e.migrated_from_shards \
           FROM harvest_workflow_executions e WHERE e.id = $1",
    )
    .bind::<diesel::sql_types::Uuid, _>(fork.as_uuid())
    .execute(&mut target)
    .await
    .expect("summarise the fork");
    diesel::sql_query("DELETE FROM harvest_workflow_executions WHERE id = $1")
        .bind::<diesel::sql_types::Uuid, _>(fork.as_uuid())
        .execute(&mut target)
        .await
        .expect("retention-delete the fork's execution row");

    let reconciled_after_summarised =
        reconcile_migrated_seal_terminality(&mut source, &shards.pool, exec_id, SOURCE)
            .await
            .expect("reconcile must not fail once only a summary remains");
    assert!(
        reconciled_after_summarised,
        "the business key is no longer occupied once the summary-only \
         fork replaces the deleted row"
    );
    assert_eq!(
        terminal_state_of(&mut source, exec_id).await.as_deref(),
        Some("FAILED"),
        "the seal must record the fork's own FAILED outcome, not the \
         predecessor's stale TERMINATED state -- an AllowDuplicateFailedOnly \
         start must retry the fork's failure, not attach to the old seal"
    );
}

#[tokio::test]
async fn a_hop_that_loops_back_to_the_held_shard_is_refused_not_deadlocked() {
    // Issue #1317 review: the committed window of a reverse migration
    // forwards through the shard reconciliation already holds. A -> B
    // (done) then B -> A (committed, not yet activated) leaves B's seal
    // forwarding to A. A's still-staged copy forwards back to B. On a
    // pool-size-one shard, re-checking out B here would deadlock against
    // the connection this call already holds. This test cannot reproduce
    // the deadlock itself without hanging the suite. It pins the fast,
    // named refusal instead of the slower generic MAX_FORWARD_HOPS cycle
    // message a multi-connection test pool would otherwise reach.
    let shards = setup_two_shards().await;
    let exec_id = quiescent_fixture(&shards, "there-and-back-cycle").await;
    migrate_execution(&shards.pool, exec_id, SOURCE, TARGET, &codecs())
        .await
        .expect("A -> B");

    let (mut reverse_source, mut reverse_target) = (shards.target().await, shards.source().await);
    begin_migration(&mut reverse_source, exec_id, TARGET, SOURCE)
        .await
        .expect("begin B -> A");
    stage_copy(&mut reverse_source, &mut reverse_target, exec_id, SOURCE)
        .await
        .expect("stage onto A");
    verify_target_copy(&mut reverse_source, &mut reverse_target, exec_id, &codecs())
        .await
        .expect("verify the staged copy on A");
    commit_cutover(&mut reverse_source, exec_id, SOURCE)
        .await
        .expect("commit B -> A")
        .then_some(())
        .expect("the reverse cutover must commit against a quiescent source");

    // Deliberately no `activate_target`: A's staged copy still forwards to
    // B, the committed-window state the finding describes.
    let mut b = shards.target().await;
    let result = reconcile_migrated_seal_terminality(&mut b, &shards.pool, exec_id, TARGET).await;
    let err = result.expect_err("a hop back to the held shard must be refused, not resolved");
    let message = err.to_string();
    assert!(
        message.contains("loops back to shard") && message.contains(&TARGET.to_string()),
        "the refusal must name the held shard, got {message}"
    );
    assert!(
        !message.contains("exceeded"),
        "must fail on the first repeated hop, not after cycling through every hop, got {message}"
    );
}

#[tokio::test]
async fn a_hop_into_a_pool_aliased_to_the_held_shard_is_refused_not_deadlocked() {
    // Issue #1317 review, P2 follow-up. Two DISTINCT shard ids can be
    // aliased to the SAME physical size-one pool during a pre-split
    // staging rollout (issue #1266). The loop-back guard the test above
    // pins compares `next == source_shard` by id alone. A hop into an
    // ALIASED id, not `source_shard`'s own id, slips past that
    // comparison. It would try to check out a second connection from the
    // exact pool `source`'s own connection is already holding here. This
    // test cannot reproduce the deadlock itself without hanging the
    // suite, for the same reason the test above cannot. It pins the
    // fast, named refusal instead.
    let shards = setup_two_shards().await;
    let exec_id = quiescent_fixture(&shards, "aliased-pool-hop").await;
    migrate_execution(&shards.pool, exec_id, SOURCE, TARGET, &codecs())
        .await
        .expect("A -> B");

    // Rewrite the seal's forwarding pointer to name a shard id that has no
    // real data of its own. It is distinct from every id used elsewhere in
    // this file. What makes it dangerous is not the id. It is that the
    // pool built below maps it to the exact same physical pool as
    // `SOURCE`.
    let aliased_shard = ShardId::new(97);
    let mut raw_source = shards.source().await;
    diesel::sql_query(
        "UPDATE harvest_workflow_executions SET migrated_to_shard = $1 WHERE id = $2",
    )
    .bind::<diesel::sql_types::Integer, _>(aliased_shard.as_i32())
    .bind::<diesel::sql_types::Uuid, _>(exec_id.as_uuid())
    .execute(&mut raw_source)
    .await
    .expect("rewrite the forwarding pointer onto the aliased shard id");

    // A fresh capacity-one pool against SOURCE's own database is cloned
    // under both `SOURCE` and `aliased_shard`. `ShardedDbPool::from_map`
    // groups them as one physical pool by `Pool::manager()` identity,
    // exactly the shape a pre-split staging rollout produces.
    let source_pool = build_pool_capacity_one(&shards.source_url);
    let aliased_pool = ShardedDbPool::from_map(
        std::collections::BTreeMap::from([
            (SOURCE, source_pool.clone()),
            (aliased_shard, source_pool.clone()),
        ]),
        SOURCE,
    );
    // Hold the pool's only connection, exactly as `source`'s caller would
    // for the real reconciliation call this pins.
    let _held = source_pool
        .get()
        .await
        .expect("check out the pool's only connection");

    let result = tokio::time::timeout(
        std::time::Duration::from_secs(10),
        reconcile_migrated_seal_terminality(&mut raw_source, &aliased_pool, exec_id, SOURCE),
    )
    .await
    .expect(
        "must not stall: an aliased hop must be refused before ever attempting a second checkout",
    );
    let err = result.expect_err("a hop into an aliased pool must be refused, not resolved");
    let message = err.to_string();
    assert!(
        message.contains("shares a physical pool") && message.contains(&SOURCE.to_string()),
        "the refusal must name the aliasing and the held shard, got {message}"
    );
}

#[tokio::test]
async fn a_later_hop_into_a_pool_aliased_to_the_current_hop_is_refused_not_deadlocked() {
    // Fresh review, P2 follow-up (companion to the two tests above). The
    // aliasing guard above only ever compared a later hop against
    // `source_shard` -- the shard the OUTER caller holds. It never
    // compared a later hop against `current`, the shard THIS LOOP itself
    // is already holding a connection to. A chain can reach shard B and
    // then point on to shard C, with B and C aliasing one physical
    // size-one pool. Checking out C would then try to wait on B's own
    // connection on that pool, still held right here. That is the same
    // deadlock the `source_shard` guard exists to prevent, one hop later.
    // This test
    // cannot reproduce the deadlock itself without hanging the suite, for
    // the same reason the two tests above cannot. It pins the fast, named
    // refusal instead.
    let shards = setup_two_shards().await;
    let exec_id = quiescent_fixture(&shards, "later-hop-aliased-pool").await;
    migrate_execution(&shards.pool, exec_id, SOURCE, TARGET, &codecs())
        .await
        .expect("A -> B");

    // B is now the live copy. Rewrite ITS OWN row to look as though it
    // was itself migrated onward. The target id has no real data of its
    // own -- distinct from every id used elsewhere in this file.
    let aliased_shard = ShardId::new(98);
    let mut raw_target = shards.target().await;
    diesel::sql_query(
        "UPDATE harvest_workflow_executions SET migrated_to_shard = $1 WHERE id = $2",
    )
    .bind::<diesel::sql_types::Integer, _>(aliased_shard.as_i32())
    .bind::<diesel::sql_types::Uuid, _>(exec_id.as_uuid())
    .execute(&mut raw_target)
    .await
    .expect("rewrite B's own row to point onward to the aliased shard id");

    // A fresh capacity-one pool against B's own database is cloned under
    // both `TARGET` and `aliased_shard`. This is the same shape a
    // pre-split staging rollout produces, one hop past the first.
    let target_pool = build_pool_capacity_one(&shards.target_url);
    let aliased_pool = ShardedDbPool::from_map(
        std::collections::BTreeMap::from([
            (SOURCE, build_pool(&shards.source_url)),
            (TARGET, target_pool.clone()),
            (aliased_shard, target_pool.clone()),
        ]),
        SOURCE,
    );

    let mut a = shards.source().await;
    let result = tokio::time::timeout(
        std::time::Duration::from_secs(10),
        reconcile_migrated_seal_terminality(&mut a, &aliased_pool, exec_id, SOURCE),
    )
    .await
    .expect(
        "must not stall: an aliased later hop must be refused before ever attempting a \
         second checkout on that pool",
    );
    let err = result.expect_err("a later hop into an aliased pool must be refused, not resolved");
    let message = err.to_string();
    assert!(
        message.contains("shares a physical pool") && message.contains(&TARGET.to_string()),
        "the refusal must name the aliasing and the shard already held for this hop, got \
         {message}"
    );
}

#[tokio::test]
async fn a_migration_between_aliased_physical_pools_is_refused_not_deadlocked() {
    // Issue #1596 follow-up review, P2 (comment 5256791103). Two distinct
    // shard ids can be backed by the SAME physical size-one pool during a
    // pre-split staging rollout, just like the forwarding-hop cases above.
    // `migrate_execution` checks out `source_shard` first and holds that
    // connection for its whole run. Checking out `target_shard` too, when
    // it aliases the same pool, would wait for a second connection the
    // held one can never release. This pins the fast refusal instead.
    let shards = setup_two_shards().await;
    let exec_id = quiescent_fixture(&shards, "aliased-pool-migration").await;

    // `aliased_shard` has no data of its own. What makes it dangerous is
    // that the pool built below maps it to the exact same physical pool
    // as `SOURCE`.
    let aliased_shard = ShardId::new(97);
    let source_pool = build_pool_capacity_one(&shards.source_url);
    let aliased_pool = ShardedDbPool::from_map(
        std::collections::BTreeMap::from([
            (SOURCE, source_pool.clone()),
            (aliased_shard, source_pool.clone()),
        ]),
        SOURCE,
    );

    // No externally held connection is needed here: `migrate_execution`
    // checks out `source_shard` itself first. On the unfixed code, that
    // single checkout already consumes this pool's only connection,
    // leaving nothing for the second (aliased) checkout to wait on.
    let outcome = tokio::time::timeout(
        std::time::Duration::from_secs(10),
        migrate_execution(&aliased_pool, exec_id, SOURCE, aliased_shard, &codecs()),
    )
    .await
    .expect("must not stall: aliased shards must be refused before either checkout")
    .expect("refusal is a normal Aborted outcome, not an error");

    match outcome {
        MigrationOutcome::Aborted {
            execution_id,
            reason,
        } => {
            assert_eq!(execution_id, exec_id);
            assert!(
                reason.contains("physical pool"),
                "the refusal must name the aliasing, got {reason}"
            );
        }
        other => panic!("expected Aborted, got {other:?}"),
    }
}

#[tokio::test]
async fn conn_for_execution_forwarded_reuses_an_aliased_hop_instead_of_deadlocking() {
    // Issue #1596 follow-up review, P2 (comment 4054062532). Companion to
    // the reconciliation-walker aliasing tests above, for the id-routed
    // read/write path instead. `conn_for_execution_forwarded_with_shard`
    // replaces its own `conn` on every hop. A hop can alias the
    // CURRENTLY HELD connection's own pool. An unconditional checkout for
    // that hop would then wait for a second connection. That pool cannot
    // hand one out until this call drops the connection it still holds.
    // It never will, since this is the line meant to produce the next
    // connection to use.
    let shards = setup_two_shards().await;
    let exec_id = quiescent_fixture(&shards, "aliased-forward-hop").await;

    // Rewrite the row's own forwarding pointer to name a shard id that has
    // no data of its own. What makes it dangerous is that the pool built
    // below maps it to the exact same physical pool as `SOURCE`, the
    // execution's own origin.
    let aliased_shard = ShardId::new(97);
    let mut raw_source = shards.source().await;
    diesel::sql_query(
        "UPDATE harvest_workflow_executions SET state = 'MIGRATED', migrated_to_shard = $1, \
              migrated_at = NOW() \
          WHERE id = $2",
    )
    .bind::<diesel::sql_types::Integer, _>(aliased_shard.as_i32())
    .bind::<diesel::sql_types::Uuid, _>(exec_id.as_uuid())
    .execute(&mut raw_source)
    .await
    .expect("rewrite the forwarding pointer onto the aliased shard id");
    drop(raw_source);

    let source_pool = build_pool_capacity_one(&shards.source_url);
    let aliased_pool = ShardedDbPool::from_map(
        std::collections::BTreeMap::from([
            (SOURCE, source_pool.clone()),
            (aliased_shard, source_pool.clone()),
        ]),
        SOURCE,
    );

    // `conn_for_execution_forwarded_with_shard` checks out its own first
    // connection for the origin hop, consuming this pool's only slot. On
    // the unfixed code, the loop's unconditional re-checkout for the
    // aliased next hop would then wait on that same exhausted pool.
    let (_conn, resolved_shard) = tokio::time::timeout(
        std::time::Duration::from_secs(10),
        conn_for_execution_forwarded_with_shard(&aliased_pool, exec_id),
    )
    .await
    .expect("must not stall: an aliased hop must reuse the held connection, not re-checkout")
    .expect("resolution must succeed by reusing the connection");

    assert_eq!(
        resolved_shard, aliased_shard,
        "must resolve to the aliased shard the row's own pointer named"
    );
}

#[tokio::test]
async fn a_sweep_reports_a_seal_whose_target_is_unreachable_as_a_failure_not_a_silent_skip() {
    // Issue #1317 review: `Err` (a database or unreachable-target problem)
    // used to be treated exactly like `Ok(false)` (not yet terminal) --
    // both a silent no-op. An operator following `next_scan_cursor` alone
    // would then never revisit this seal once the cursor moves past it.
    let shards = setup_two_shards().await;
    let exec_id = quiescent_fixture(&shards, "unreachable-target").await;
    migrate_execution(&shards.pool, exec_id, SOURCE, TARGET, &codecs())
        .await
        .expect("migrate");

    // A pool that only knows about the source: the seal's forwarding
    // pointer names TARGET, which this pool has no entry for at all.
    let source_only_pool = ShardedDbPool::from_map(
        std::collections::BTreeMap::from([(SOURCE, build_pool(&shards.source_url))]),
        SOURCE,
    );

    let (reconciled, failures, _next_cursor) =
        reconcile_migrated_seals_after(&source_only_pool, SOURCE, 10, None)
            .await
            .expect("the candidate scan itself must still succeed");
    assert_eq!(
        reconciled, 0,
        "the unreachable seal must not count as reconciled"
    );
    assert_eq!(
        failures.len(),
        1,
        "the failure must be reported, not dropped"
    );
    assert_eq!(failures[0].execution_id, exec_id);
}

#[tokio::test]
async fn a_terminate_if_running_start_creates_a_fresh_run_once_the_migrated_prior_finishes() {
    // Before issue #1317's fix, `MIGRATED` was an active conflict FOREVER.
    // Nothing ever noticed the live copy had finished. So this same start
    // request kept hitting the terminate-branch's `ShardUnavailable` refusal
    // for as long as the source shard existed. This is the plainest form of
    // the bug: an ordinary "run it again" the day after it finished.
    let shards = setup_two_shards().await;
    let exec_id = quiescent_fixture(&shards, "run-me-again").await;
    migrate_execution(&shards.pool, exec_id, SOURCE, TARGET, &codecs())
        .await
        .expect("migrate");

    // The live copy finishes on the target.
    let mut target = shards.target().await;
    diesel::sql_query(
        "UPDATE harvest_workflow_executions SET state = 'COMPLETED', completed_at = now() \
          WHERE id = $1",
    )
    .bind::<diesel::sql_types::Uuid, _>(exec_id.as_uuid())
    .execute(&mut target)
    .await
    .expect("complete the migrated run");

    // RED: before reconciliation runs, the seal still looks permanently
    // active, so the start is still refused exactly as it was pre-fix.
    let mut source = shards.source().await;
    let still_refused = autumn_harvest::execution::start_or_load_workflow_execution(
        &mut source,
        terminate_if_running_start("entity_flow", "run-me-again"),
        None,
    )
    .await;
    assert!(
        matches!(still_refused, Err(HarvestError::ShardUnavailable { .. })),
        "precondition: an un-reconciled seal must still behave exactly as before, got \
         {still_refused:?}"
    );

    let reconciled =
        reconcile_migrated_seal_terminality(&mut source, &shards.pool, exec_id, SOURCE)
            .await
            .expect("reconcile");
    assert!(reconciled, "the finished target must be observed terminal");

    // GREEN: the same request now creates a fresh run instead of attaching
    // to, or being refused by, the dead seal.
    let started = autumn_harvest::execution::start_or_load_workflow_execution(
        &mut source,
        terminate_if_running_start("entity_flow", "run-me-again"),
        None,
    )
    .await
    .expect("a start over an observed-terminal seal must succeed");
    assert!(
        started.created,
        "must be a fresh run, not an attach to the old seal"
    );
    assert_ne!(
        started.exec_id, exec_id,
        "the fresh run must be a distinct execution from the migrated one"
    );
    assert_eq!(started.state, "RUNNING");

    // The seal itself is untouched: `replace_execution` must never overwrite
    // a MIGRATED row's state, or the forwarding pointer loses retention's
    // and erasure's protection.
    assert_eq!(
        state_of(&mut source, exec_id).await.as_deref(),
        Some("MIGRATED"),
        "the seal's state must stay MIGRATED, never CONTINUED_AS_NEW"
    );
    assert_eq!(
        forward_of(&mut source, exec_id).await,
        Some(TARGET.as_i32())
    );

    // A second reconcile is a no-op, and a second start of the same key
    // reaches the now-active fresh run, not a duplicate-insert error.
    let reconciled_again =
        reconcile_migrated_seal_terminality(&mut source, &shards.pool, exec_id, SOURCE)
            .await
            .expect("reconcile");
    assert!(
        !reconciled_again,
        "reconciling an already-marked seal is a no-op"
    );

    // The released seal and the fresh active run both match this load's
    // `state NOT IN (CONTINUED_AS_NEW, TERMINATED)` filter (issue #1317
    // review). A third start must reach the ACTIVE run and terminate-replace
    // it. It must not mistake the released seal for "no conflict" and
    // attempt a second insert that collides with the real active-row
    // constraint.
    let started_again = autumn_harvest::execution::start_or_load_workflow_execution(
        &mut source,
        terminate_if_running_start("entity_flow", "run-me-again"),
        None,
    )
    .await
    .expect("a third start must reach the active fresh run, not the released seal");
    assert!(
        started_again.created,
        "TerminateIfRunning replaces the active run with a fresh one"
    );
    assert_ne!(
        started_again.exec_id, started.exec_id,
        "the replacement must be a new execution, not the fresh run reused"
    );
    assert_ne!(
        started_again.exec_id, exec_id,
        "the replacement must not be the migrated seal itself"
    );
}

fn terminate_if_running_start<'a>(
    workflow_name: &'a str,
    workflow_id: &'a str,
) -> autumn_harvest::execution::StartWorkflowParams<'a> {
    autumn_harvest::execution::StartWorkflowParams {
        reuse_policy: autumn_harvest::types::WorkflowIdReusePolicy::TerminateIfRunning,
        conflict_policy: autumn_harvest::types::WorkflowIdConflictPolicy::Unspecified,
        ..terminate_existing_start(workflow_name, workflow_id)
    }
}

#[tokio::test]
async fn an_allow_duplicate_start_creates_a_fresh_run_too_once_the_seal_is_reconciled() {
    // `AllowDuplicate` attaches to any VISIBLE non-sealed prior, terminal or
    // not -- it never replaces one. Once a seal is observed-terminal it is
    // released from the active-uniqueness slot the SAME way a `sealed`
    // (`CONTINUED_AS_NEW`/`TERMINATED`) prior already is. Every reuse policy
    // therefore sees "no prior occupies this key" uniformly, the same as
    // they already do for a sealed row. `AllowDuplicate` therefore also
    // gets a fresh run here, not the stale seal's un-refreshed data.
    // Attaching to it would hand back a row whose `output`/`completed_at`
    // were never populated (the real result lives on the target). So a
    // fresh run is the more useful outcome, not merely an accepted side
    // effect.
    let shards = setup_two_shards().await;
    let exec_id = quiescent_fixture(&shards, "allow-duplicate-me").await;
    migrate_execution(&shards.pool, exec_id, SOURCE, TARGET, &codecs())
        .await
        .expect("migrate");

    let mut target = shards.target().await;
    diesel::sql_query(
        "UPDATE harvest_workflow_executions SET state = 'COMPLETED', completed_at = now() \
          WHERE id = $1",
    )
    .bind::<diesel::sql_types::Uuid, _>(exec_id.as_uuid())
    .execute(&mut target)
    .await
    .expect("complete the migrated run");

    let mut source = shards.source().await;
    reconcile_migrated_seal_terminality(&mut source, &shards.pool, exec_id, SOURCE)
        .await
        .expect("reconcile")
        .then_some(())
        .expect("the finished target must be observed terminal");

    let started = autumn_harvest::execution::start_or_load_workflow_execution(
        &mut source,
        terminate_existing_start("entity_flow", "allow-duplicate-me"),
        None,
    )
    .await
    .expect("AllowDuplicate over an observed-terminal seal must succeed");
    assert!(started.created);
    assert_ne!(started.exec_id, exec_id);
    assert_eq!(
        state_of(&mut source, exec_id).await.as_deref(),
        Some("MIGRATED"),
        "the seal's state must stay MIGRATED"
    );
}

#[tokio::test]
async fn a_reject_duplicate_start_refuses_over_a_reconciled_seal() {
    // Fresh review, P1 follow-up. `RejectDuplicate` is not `AllowDuplicate`:
    // the widened active-uniqueness index lets a fresh `INSERT` succeed
    // past a reconciled seal, so `AllowDuplicate` et al. get a genuinely
    // fresh run instead of stale attach data (see the test above).
    //
    // `RejectDuplicate`'s whole contract is "refuse if this business key
    // has ever run" -- a reconciled seal still means exactly that. So
    // letting the same `INSERT` decide for `RejectDuplicate` too would
    // silently admit a second execution of a key that already completed.
    let shards = setup_two_shards().await;
    let exec_id = quiescent_fixture(&shards, "reject-duplicate-over-seal").await;
    migrate_execution(&shards.pool, exec_id, SOURCE, TARGET, &codecs())
        .await
        .expect("migrate");

    let mut target = shards.target().await;
    diesel::sql_query(
        "UPDATE harvest_workflow_executions SET state = 'COMPLETED', completed_at = now() \
          WHERE id = $1",
    )
    .bind::<diesel::sql_types::Uuid, _>(exec_id.as_uuid())
    .execute(&mut target)
    .await
    .expect("complete the migrated run");

    let mut source = shards.source().await;
    reconcile_migrated_seal_terminality(&mut source, &shards.pool, exec_id, SOURCE)
        .await
        .expect("reconcile")
        .then_some(())
        .expect("the finished target must be observed terminal");

    let err = autumn_harvest::execution::start_or_load_workflow_execution(
        &mut source,
        reject_duplicate_start("entity_flow", "reject-duplicate-over-seal"),
        None,
    )
    .await
    .expect_err("RejectDuplicate over a reconciled seal must refuse, not create");
    assert!(
        matches!(err, autumn_harvest::error::HarvestError::AlreadyExists { existing_exec_id, .. } if existing_exec_id == exec_id),
        "must name the reconciled seal as the conflicting execution, got {err:?}"
    );

    let row_count: ScalarCount = diesel::sql_query(
        "SELECT count(*)::BIGINT AS value FROM harvest_workflow_executions \
          WHERE workflow_name = 'entity_flow' AND workflow_id = 'reject-duplicate-over-seal'",
    )
    .get_result(&mut source)
    .await
    .expect("count");
    assert_eq!(
        row_count.value, 1,
        "no second row may have been created for this business key"
    );
}

fn reject_duplicate_start<'a>(
    workflow_name: &'a str,
    workflow_id: &'a str,
) -> autumn_harvest::execution::StartWorkflowParams<'a> {
    autumn_harvest::execution::StartWorkflowParams {
        reuse_policy: autumn_harvest::types::WorkflowIdReusePolicy::RejectDuplicate,
        conflict_policy: autumn_harvest::types::WorkflowIdConflictPolicy::Unspecified,
        ..terminate_existing_start(workflow_name, workflow_id)
    }
}

#[tokio::test]
async fn an_allow_duplicate_failed_only_start_attaches_to_a_reconciled_successful_seal() {
    // Fresh review, P1 follow-up (companion to the `RejectDuplicate` test
    // above). `AllowDuplicateFailedOnly` promises to return a non-failed
    // prior UNCHANGED, precisely so a successful run is never silently
    // repeated. The widened active-uniqueness index lets the fresh
    // `INSERT` succeed past a reconciled seal regardless of reuse policy.
    // Without this check a `COMPLETED` live copy's reconciled seal would
    // be silently replaced by a fresh (genuinely duplicate) run. That is
    // the same class of gap `RejectDuplicate` had, just one level less
    // severe: a real second admission, not merely a wrong handle back.
    let shards = setup_two_shards().await;
    let exec_id = quiescent_fixture(&shards, "failed-only-over-completed-seal").await;
    migrate_execution(&shards.pool, exec_id, SOURCE, TARGET, &codecs())
        .await
        .expect("migrate");

    let mut target = shards.target().await;
    diesel::sql_query(
        "UPDATE harvest_workflow_executions SET state = 'COMPLETED', completed_at = now() \
          WHERE id = $1",
    )
    .bind::<diesel::sql_types::Uuid, _>(exec_id.as_uuid())
    .execute(&mut target)
    .await
    .expect("complete the migrated run");

    let mut source = shards.source().await;
    reconcile_migrated_seal_terminality(&mut source, &shards.pool, exec_id, SOURCE)
        .await
        .expect("reconcile")
        .then_some(())
        .expect("the finished target must be observed terminal");

    let started = autumn_harvest::execution::start_or_load_workflow_execution(
        &mut source,
        allow_duplicate_failed_only_start("entity_flow", "failed-only-over-completed-seal"),
        None,
    )
    .await
    .expect("AllowDuplicateFailedOnly over a successful reconciled seal must succeed");
    assert!(
        !started.created,
        "must attach to the successful prior, not create a second admission"
    );
    assert_eq!(
        started.exec_id, exec_id,
        "must return the reconciled seal's own identity"
    );
    assert_eq!(
        started.state, "COMPLETED",
        "must report the effective terminal state, not the seal's own \
         MIGRATED forwarding marker (Codex P2 review, comment 4054062525)"
    );
}

#[tokio::test]
async fn an_allow_duplicate_failed_only_start_still_replaces_a_reconciled_failed_seal() {
    // Companion to the test above: a `FAILED` live copy must still be
    // replaced with a fresh run. `AllowDuplicateFailedOnly` already does
    // that for any other failed/cancelled prior. This is the ONE outcome
    // the widened index's unconditional fast-path INSERT gets right by
    // accident, so it stays correct without this check. It is pinned
    // here as a regression guard, against the fix above overcorrecting
    // into refusing this case too.
    //
    // A FAILED live copy only reconciles once retention has demoted it to
    // a summary row (see `a_failed_target_reconciles_once_retention_
    // demotes_it_to_a_summary` above). While its execution row still
    // exists, `reset.rs` can still fork a fresh run from it, so
    // `live_copy_is_terminal` deliberately holds the seal open. This
    // fixture must demote the target the same way to reach a reconciled
    // FAILED seal at all.
    let shards = setup_two_shards().await;
    let exec_id = quiescent_fixture(&shards, "failed-only-over-failed-seal").await;
    migrate_execution(&shards.pool, exec_id, SOURCE, TARGET, &codecs())
        .await
        .expect("migrate");

    let mut target = shards.target().await;
    diesel::sql_query(
        "UPDATE harvest_workflow_executions SET state = 'FAILED', completed_at = now() \
          WHERE id = $1",
    )
    .bind::<diesel::sql_types::Uuid, _>(exec_id.as_uuid())
    .execute(&mut target)
    .await
    .expect("fail the migrated run");
    diesel::sql_query(
        "INSERT INTO harvest_execution_summaries \
             (execution_id, workflow_name, workflow_id, state, started_at, completed_at, \
              duration_ms, shard_id, search_attrs, result, error, parent_id, \
              migrated_from_shards) \
         SELECT e.id, e.workflow_name, e.workflow_id, 'FAILED', e.started_at, NOW(), 0, \
                e.shard_id, e.search_attrs, NULL, NULL, e.parent_id, e.migrated_from_shards \
           FROM harvest_workflow_executions e WHERE e.id = $1",
    )
    .bind::<diesel::sql_types::Uuid, _>(exec_id.as_uuid())
    .execute(&mut target)
    .await
    .expect("summarise");
    diesel::sql_query("DELETE FROM harvest_workflow_executions WHERE id = $1")
        .bind::<diesel::sql_types::Uuid, _>(exec_id.as_uuid())
        .execute(&mut target)
        .await
        .expect("retention-delete the execution row");

    let mut source = shards.source().await;
    reconcile_migrated_seal_terminality(&mut source, &shards.pool, exec_id, SOURCE)
        .await
        .expect("reconcile")
        .then_some(())
        .expect("the finished target must be observed terminal");

    let started = autumn_harvest::execution::start_or_load_workflow_execution(
        &mut source,
        allow_duplicate_failed_only_start("entity_flow", "failed-only-over-failed-seal"),
        None,
    )
    .await
    .expect("AllowDuplicateFailedOnly over a failed reconciled seal must succeed");
    assert!(started.created, "a failed prior must still be replaced");
    assert_ne!(started.exec_id, exec_id);
}

#[tokio::test]
async fn a_reconciled_seal_lookup_picks_the_newest_over_an_older_one() {
    // Fresh review, P1 follow-up. A business key can accumulate more than
    // one reconciled `MIGRATED` seal over time. Each repeat run gets its
    // own row, and any of them may migrate and reconcile independently.
    // The pre-check's lookup had no `ORDER BY`, so an unordered `LIMIT 1`
    // could return either one. Seed an OLDER seal whose live copy
    // succeeded, and a NEWER seal whose live copy failed. Then confirm
    // `AllowDuplicateFailedOnly` acts on the newer (failed) one --
    // replacing it -- rather than attaching to the stale successful one.
    let shards = setup_two_shards().await;
    let workflow_id = "reconciled-seal-picks-newest";

    let older_exec_id = quiescent_fixture(&shards, workflow_id).await;
    migrate_execution(&shards.pool, older_exec_id, SOURCE, TARGET, &codecs())
        .await
        .expect("migrate the older run");
    let mut target = shards.target().await;
    diesel::sql_query(
        "UPDATE harvest_workflow_executions SET state = 'COMPLETED', completed_at = now() \
          WHERE id = $1",
    )
    .bind::<diesel::sql_types::Uuid, _>(older_exec_id.as_uuid())
    .execute(&mut target)
    .await
    .expect("complete the older migrated run");
    let mut source = shards.source().await;
    reconcile_migrated_seal_terminality(&mut source, &shards.pool, older_exec_id, SOURCE)
        .await
        .expect("reconcile the older seal")
        .then_some(())
        .expect("the older run must be observed terminal");

    let newer_exec_id = quiescent_fixture(&shards, workflow_id).await;
    migrate_execution(&shards.pool, newer_exec_id, SOURCE, TARGET, &codecs())
        .await
        .expect("migrate the newer run");
    let mut target = shards.target().await;
    diesel::sql_query(
        "UPDATE harvest_workflow_executions SET state = 'FAILED', completed_at = now() \
          WHERE id = $1",
    )
    .bind::<diesel::sql_types::Uuid, _>(newer_exec_id.as_uuid())
    .execute(&mut target)
    .await
    .expect("fail the newer migrated run");
    diesel::sql_query(
        "INSERT INTO harvest_execution_summaries \
             (execution_id, workflow_name, workflow_id, state, started_at, completed_at, \
              duration_ms, shard_id, search_attrs, result, error, parent_id, \
              migrated_from_shards) \
         SELECT e.id, e.workflow_name, e.workflow_id, 'FAILED', e.started_at, NOW(), 0, \
                e.shard_id, e.search_attrs, NULL, NULL, e.parent_id, e.migrated_from_shards \
           FROM harvest_workflow_executions e WHERE e.id = $1",
    )
    .bind::<diesel::sql_types::Uuid, _>(newer_exec_id.as_uuid())
    .execute(&mut target)
    .await
    .expect("summarise the newer run");
    diesel::sql_query("DELETE FROM harvest_workflow_executions WHERE id = $1")
        .bind::<diesel::sql_types::Uuid, _>(newer_exec_id.as_uuid())
        .execute(&mut target)
        .await
        .expect("retention-delete the newer run's execution row");
    let mut source = shards.source().await;
    reconcile_migrated_seal_terminality(&mut source, &shards.pool, newer_exec_id, SOURCE)
        .await
        .expect("reconcile the newer seal")
        .then_some(())
        .expect("the newer run must be observed terminal once summarised");

    let started = autumn_harvest::execution::start_or_load_workflow_execution(
        &mut source,
        allow_duplicate_failed_only_start("entity_flow", workflow_id),
        None,
    )
    .await
    .expect("AllowDuplicateFailedOnly must act on the newest reconciled seal");
    assert!(
        started.created,
        "the newest seal failed, so it must be replaced, not attached to"
    );
    assert_ne!(started.exec_id, older_exec_id);
    assert_ne!(started.exec_id, newer_exec_id);
}

#[tokio::test]
async fn a_reconciled_seal_never_outranks_the_current_occupant() {
    // Fresh review, P1 follow-up. A reconciled seal is only authoritative
    // when nothing newer occupies the business key. Seed a reconciled
    // seal whose live copy succeeded. Then start a FRESH run under the
    // same key -- exactly as a caller legitimately can, since the seal no
    // longer occupies the active-uniqueness slot. `AllowDuplicateFailedOnly`
    // must attach to that fresh, currently-RUNNING occupant, not to the
    // stale seal. Without the current-occupant check, the seal lookup
    // would find the older seal first and return it unchanged. That
    // would hide the real current run from the caller entirely.
    let shards = setup_two_shards().await;
    let workflow_id = "reconciled-seal-never-outranks-occupant";

    let seal_exec_id = quiescent_fixture(&shards, workflow_id).await;
    migrate_execution(&shards.pool, seal_exec_id, SOURCE, TARGET, &codecs())
        .await
        .expect("migrate the sealed run");
    let mut target = shards.target().await;
    diesel::sql_query(
        "UPDATE harvest_workflow_executions SET state = 'COMPLETED', completed_at = now() \
          WHERE id = $1",
    )
    .bind::<diesel::sql_types::Uuid, _>(seal_exec_id.as_uuid())
    .execute(&mut target)
    .await
    .expect("complete the migrated run");
    let mut source = shards.source().await;
    reconcile_migrated_seal_terminality(&mut source, &shards.pool, seal_exec_id, SOURCE)
        .await
        .expect("reconcile the seal")
        .then_some(())
        .expect("the sealed run must be observed terminal");

    let occupant_exec_id = insert_execution(&mut source, "entity_flow", workflow_id).await;

    let started = autumn_harvest::execution::start_or_load_workflow_execution(
        &mut source,
        allow_duplicate_failed_only_start("entity_flow", workflow_id),
        None,
    )
    .await
    .expect("AllowDuplicateFailedOnly must resolve against the current occupant");
    assert!(
        !started.created,
        "must attach to the running occupant, not create past it"
    );
    assert_eq!(
        started.exec_id, occupant_exec_id,
        "must return the current occupant's own identity, not the stale seal's"
    );
}

fn allow_duplicate_failed_only_start<'a>(
    workflow_name: &'a str,
    workflow_id: &'a str,
) -> autumn_harvest::execution::StartWorkflowParams<'a> {
    autumn_harvest::execution::StartWorkflowParams {
        reuse_policy: autumn_harvest::types::WorkflowIdReusePolicy::AllowDuplicateFailedOnly,
        conflict_policy: autumn_harvest::types::WorkflowIdConflictPolicy::Unspecified,
        ..terminate_existing_start(workflow_name, workflow_id)
    }
}

#[tokio::test]
async fn a_concurrent_plain_start_cannot_land_inside_a_reconciled_seal_admission() {
    // Issue #1317 (PR #1596), a follow-up to c52d895. The prior
    // fix made `AllowDuplicateFailedOnly` check for a current occupant
    // before trusting a reconciled seal. That check is a `SELECT ... FOR
    // UPDATE`, which locks nothing when it finds no row. Two concurrent
    // transactions can both read "no occupant" and both proceed. One of
    // them can land past the point where the other commits a brand-new
    // active row for the same key. This test forces exactly that
    // interleaving.
    //
    // The bug is not which admission "wins" -- it is that the two
    // transactions could overlap at all. A held lock on the seal row
    // pins the reconciled-seal admission (call it B) at the exact gap.
    // That gap sits between its (now-stale) occupant check and its seal
    // read. While B is pinned there, a concurrent plain `AllowDuplicate`
    // start (call it A) is given every chance to insert and commit a
    // fresh active row.
    //
    // Without a business-key lock, A completes while B is still
    // mid-transaction: `a_handle.is_finished()` reads `true` before the
    // seal row lock is ever released. With the fix, A cannot even begin
    // its admission decision until B's transaction has committed. That
    // transaction is the one that took the lock first, so A stays
    // pending at that same point. Either of the two clean orderings can
    // then result: B fully before A, or A fully before B. Both are fine
    // -- only the overlap is the bug.
    let shards = setup_two_shards().await;
    let workflow_id = "reconciled-seal-race-vs-concurrent-start";

    let seal_exec_id = quiescent_fixture(&shards, workflow_id).await;
    migrate_execution(&shards.pool, seal_exec_id, SOURCE, TARGET, &codecs())
        .await
        .expect("migrate the sealed run");
    let mut target = shards.target().await;
    diesel::sql_query(
        "UPDATE harvest_workflow_executions SET state = 'COMPLETED', completed_at = now() \
          WHERE id = $1",
    )
    .bind::<diesel::sql_types::Uuid, _>(seal_exec_id.as_uuid())
    .execute(&mut target)
    .await
    .expect("complete the migrated run");
    let mut source = shards.source().await;
    reconcile_migrated_seal_terminality(&mut source, &shards.pool, seal_exec_id, SOURCE)
        .await
        .expect("reconcile the seal")
        .then_some(())
        .expect("the sealed run must be observed terminal");

    // Hold the exact row the reconciled-seal lookup locks with its own
    // `FOR UPDATE`. This pins B at that lookup regardless of whether the
    // fix's advisory lock exists. The pin point sits INSIDE B's
    // transaction either way; only the earlier admission-lock wait
    // differs.
    let mut holder = shards.source().await;
    let (lock_held_tx, lock_held_rx) = tokio::sync::oneshot::channel();
    let (release_tx, release_rx) = tokio::sync::oneshot::channel::<()>();
    let holder_task = tokio::spawn(async move {
        Box::pin(holder.transaction::<(), HarvestError, _>(async |conn| {
            diesel::sql_query(
                "SELECT id FROM harvest_workflow_executions WHERE id = $1 FOR UPDATE",
            )
            .bind::<diesel::sql_types::Uuid, _>(seal_exec_id.as_uuid())
            .execute(&mut *conn)
            .await?;
            let _ = lock_held_tx.send(());
            let _ = release_rx.await;
            Ok(())
        }))
        .await
        .expect("holder transaction");
    });
    lock_held_rx.await.expect("lock-held signal");

    // B: `AllowDuplicateFailedOnly` against the reconciled seal. Its
    // occupant check finds nothing (truthfully, at this point) and then
    // blocks reading the seal, behind `holder`.
    let mut b_conn = shards.source().await;
    let b_handle = tokio::spawn(async move {
        autumn_harvest::execution::start_or_load_workflow_execution(
            &mut b_conn,
            allow_duplicate_failed_only_start("entity_flow", workflow_id),
            None,
        )
        .await
    });

    // Let B actually reach the blocked seal read before A starts.
    tokio::time::sleep(std::time::Duration::from_millis(200)).await;

    // A: a plain `AllowDuplicate` start for the SAME business key. It
    // never reads the seal (that branch is `RejectDuplicate` /
    // `AllowDuplicateFailedOnly` only). Nothing about `holder` blocks it
    // directly -- only a business-key admission lock would.
    let mut a_conn = shards.source().await;
    let a_handle = tokio::spawn(async move {
        autumn_harvest::execution::start_or_load_workflow_execution(
            &mut a_conn,
            allow_duplicate_default_conflict_start("entity_flow", workflow_id),
            None,
        )
        .await
    });

    // Give A every opportunity to run to completion while B is still
    // pinned mid-transaction on the held seal-row lock.
    tokio::time::sleep(std::time::Duration::from_millis(200)).await;
    let a_raced_ahead_of_b = a_handle.is_finished();

    release_tx.send(()).expect("release the held seal-row lock");
    holder_task.await.expect("holder task");

    let b_result = b_handle
        .await
        .expect("B task")
        .expect("AllowDuplicateFailedOnly must resolve cleanly once unblocked");
    let a_result = a_handle
        .await
        .expect("A task")
        .expect("AllowDuplicate must still create a fresh run once unblocked");

    assert!(
        !a_raced_ahead_of_b,
        "a concurrent AllowDuplicate start must not be able to insert and commit a fresh \
         active row while a same-key AllowDuplicateFailedOnly admission is still deciding \
         against a reconciled seal -- the two must serialize on the business key (issue \
         #948, comment 4053489196)"
    );
    assert!(
        !b_result.created,
        "AllowDuplicateFailedOnly over a reconciled, non-failed seal must attach, not create"
    );
    assert_eq!(
        b_result.exec_id, seal_exec_id,
        "with A forced to wait, B's own read stays accurate through commit, so it correctly \
         attaches to the seal"
    );
    assert!(
        a_result.created,
        "once unblocked, the concurrent AllowDuplicate start must still create its own \
         fresh run"
    );
    assert_ne!(
        a_result.exec_id, seal_exec_id,
        "A's fresh run must be a new execution, not the seal"
    );

    let mut verify = shards.source().await;
    let active_count: ScalarCount = diesel::sql_query(
        "SELECT count(*)::BIGINT AS value FROM harvest_workflow_executions \
          WHERE workflow_name = $1 AND workflow_id = $2 \
            AND state NOT IN ('CONTINUED_AS_NEW', 'TERMINATED') \
            AND migrated_run_terminal_at IS NULL",
    )
    .bind::<diesel::sql_types::Text, _>("entity_flow")
    .bind::<diesel::sql_types::Text, _>(workflow_id)
    .get_result(&mut verify)
    .await
    .expect("count active rows");
    assert_eq!(
        active_count.value, 1,
        "exactly one active occupant must exist once both starts settle: A's fresh run"
    );
}

#[tokio::test]
async fn try_load_by_key_finds_a_live_replacement_over_a_reconciled_seal() {
    // Issue #1317 review (companion to `a_reconciled_seal_alone_does_not_
    // bypass_the_throttle_token` above). When a live replacement exists
    // for the same key (started after the seal was released), it must be
    // what this lookup returns. The released seal also matches the
    // broader `state NOT IN (...)` filter, so `TerminateIfRunning`
    // callers must keep finding the row that is actually live.
    let shards = setup_two_shards().await;
    let exec_id = quiescent_fixture(&shards, "resolve-bypass-live-wins").await;
    migrate_execution(&shards.pool, exec_id, SOURCE, TARGET, &codecs())
        .await
        .expect("migrate");

    let mut target = shards.target().await;
    diesel::sql_query(
        "UPDATE harvest_workflow_executions SET state = 'COMPLETED', completed_at = now() \
          WHERE id = $1",
    )
    .bind::<diesel::sql_types::Uuid, _>(exec_id.as_uuid())
    .execute(&mut target)
    .await
    .expect("complete the migrated run");

    let mut source = shards.source().await;
    reconcile_migrated_seal_terminality(&mut source, &shards.pool, exec_id, SOURCE)
        .await
        .expect("reconcile");

    let started = autumn_harvest::execution::start_or_load_workflow_execution(
        &mut source,
        terminate_existing_start("entity_flow", "resolve-bypass-live-wins"),
        None,
    )
    .await
    .expect("fresh start over the reconciled seal");
    assert!(started.created);

    let found = autumn_harvest::execution::try_load_by_key(
        &mut source,
        "entity_flow",
        "resolve-bypass-live-wins",
    )
    .await
    .expect("lookup must not fail")
    .expect("the live replacement must be found");
    assert_eq!(
        found.id,
        started.exec_id.as_uuid(),
        "must return the live replacement, not the reconciled seal it displaced"
    );
}

#[tokio::test]
async fn rolling_back_the_seal_column_refuses_once_a_key_has_both_a_seal_and_a_replacement() {
    // Issue #1317 review: once reconciliation releases a seal and a fresh
    // same-key run is admitted, both rows satisfy the pre-fix migration's
    // narrower `state NOT IN (...)` predicate. Recreating that unique index
    // then fails on the duplicate pair. The down migration must refuse with
    // a clear message instead of surfacing a raw constraint violation.
    let shards = setup_two_shards().await;
    let mut source = shards.source().await;
    let down_sql =
        include_str!("../../migrations/20260915231809_harvest_migrated_seal_terminal_at/down.sql");

    // A reconciled seal and its live replacement, same business key.
    source
        .batch_execute(
            "INSERT INTO harvest_workflow_executions \
               (id, workflow_name, workflow_id, run_id, shard_id, state, input, \
                started_at, created_at, migrated_run_terminal_at, migrated_to_shard, migrated_at) \
             VALUES \
               (gen_random_uuid(), 'wf', 'down-migration-dup', gen_random_uuid(), 0, \
                'MIGRATED', '{}', now(), now(), now(), 1, now()), \
               (gen_random_uuid(), 'wf', 'down-migration-dup', gen_random_uuid(), 0, \
                'RUNNING', '{}', now(), now(), NULL, NULL, NULL)",
        )
        .await
        .expect("seed the duplicate-key scenario");

    let err = Box::pin(
        source.transaction::<(), diesel::result::Error, _>(async |conn| {
            conn.batch_execute(down_sql).await
        }),
    )
    .await
    .expect_err("the guard must refuse before the unique index rebuild can fail raw");
    assert!(
        err.to_string().contains("cannot roll back"),
        "expected the guard's own message, got {err}"
    );

    // The refusal must not leave the column or the widened index touched.
    let column_still_present: ScalarCount = diesel::sql_query(
        "SELECT count(*)::BIGINT AS value FROM information_schema.columns \
          WHERE table_name = 'harvest_workflow_executions' \
            AND column_name = 'migrated_run_terminal_at'",
    )
    .get_result(&mut source)
    .await
    .expect("check column presence");
    assert_eq!(
        column_still_present.value, 1,
        "an aborted rollback must leave the column in place"
    );
}

/// Issue #1317 review, P2: while `staging_vacated_state` is non-NULL, it is
/// the only surviving record of a vacated row's prior state. Dropping the
/// column then would strand that row: an abort could still delete the
/// staged copy, but could no longer restore what it vacated.
#[tokio::test]
async fn rolling_back_the_vacate_marker_column_refuses_while_a_marker_is_set() {
    let shards = setup_two_shards().await;
    let mut source = shards.source().await;
    let down_sql =
        include_str!("../../migrations/20260916151612_harvest_staging_vacated_state/down.sql");

    source
        .batch_execute(
            "INSERT INTO harvest_workflow_executions \
               (id, workflow_name, workflow_id, run_id, shard_id, state, input, \
                started_at, created_at, staging_vacated_state) \
             VALUES \
               (gen_random_uuid(), 'wf', 'down-migration-vacate', gen_random_uuid(), 0, \
                'CONTINUED_AS_NEW', '{}', now(), now(), 'COMPLETED')",
        )
        .await
        .expect("seed a mid-staging vacate marker");

    let err = Box::pin(
        source.transaction::<(), diesel::result::Error, _>(async |conn| {
            conn.batch_execute(down_sql).await
        }),
    )
    .await
    .expect_err("the guard must refuse while a vacate marker is set");
    assert!(
        err.to_string().contains("cannot roll back"),
        "expected the guard's own message, got {err}"
    );

    let column_still_present: ScalarCount = diesel::sql_query(
        "SELECT count(*)::BIGINT AS value FROM information_schema.columns \
          WHERE table_name = 'harvest_workflow_executions' \
            AND column_name = 'staging_vacated_state'",
    )
    .get_result(&mut source)
    .await
    .expect("check column presence");
    assert_eq!(
        column_still_present.value, 1,
        "an aborted rollback must leave the column in place"
    );
}

fn signal_with_start_allow_duplicate<'a>(
    workflow_name: &'a str,
    workflow_id: &'a str,
    signal_name: &'a str,
) -> autumn_harvest::execution::SignalWithStartParams<'a> {
    autumn_harvest::execution::SignalWithStartParams {
        workflow_name,
        workflow_id,
        exec_id: ExecutionId::new_for_shard(SOURCE),
        input: json!({"seed": 2}),
        parent_id: None,
        queue_name: "default",
        execution_timeout: None,
        memo: None,
        search_attrs: None,
        reuse_policy: autumn_harvest::types::WorkflowIdReusePolicy::AllowDuplicate,
        trace_context: None,
        max_execution_timeout_ceiling: None,
        chain_execution_timeout: None,
        max_workflow_chain_timeout_ceiling: None,
        concurrency_key: None,
        concurrency_limit: None,
        concurrency_on_conflict: autumn_harvest::concurrency::ConcurrencyOnConflict::Defer,
        signal_name,
        signal_payload: json!({"woke": true}),
        idempotency_key: None,
        max_workflow_input_bytes: 0,
        max_signal_payload_bytes: 0,
        owner: None,
        runbook_url: None,
        severity: None,
        context_headers: None,
        sla: None,
        workflow_retry_policy: None,
        max_workflow_attempts_ceiling: None,
        reject_fresh_if_debounced: false,
        workflow_info: None,
        start_source_override: None,
        start_source_ref_override: None,
        tenant: None,
    }
}

#[tokio::test]
async fn a_signal_with_start_attaches_to_the_active_run_not_the_released_seal() {
    // Issue #1317 review: `resolve_effective_signal_with_start_policy`'s own
    // active-key lookup shares the released-seal-vs-live-row ambiguity
    // `load_workflow_execution_by_key_for_update` guards against. If it
    // locks the seal instead of the live replacement, it wrongly reads a
    // non-RUNNING prior. It then upgrades `AllowDuplicate` to
    // `TerminateIfRunning`, and replaces the active run instead of
    // attaching to it.
    let shards = setup_two_shards().await;
    let exec_id = quiescent_fixture(&shards, "swap-signal").await;
    migrate_execution(&shards.pool, exec_id, SOURCE, TARGET, &codecs())
        .await
        .expect("migrate");

    let mut target = shards.target().await;
    diesel::sql_query(
        "UPDATE harvest_workflow_executions SET state = 'COMPLETED', completed_at = now() \
          WHERE id = $1",
    )
    .bind::<diesel::sql_types::Uuid, _>(exec_id.as_uuid())
    .execute(&mut target)
    .await
    .expect("complete the migrated run");

    let mut source = shards.source().await;
    reconcile_migrated_seal_terminality(&mut source, &shards.pool, exec_id, SOURCE)
        .await
        .expect("reconcile");

    let first = autumn_harvest::execution::signal_with_start_workflow_execution(
        &mut source,
        signal_with_start_allow_duplicate("entity_flow", "swap-signal", "wake"),
    )
    .await
    .expect("first signal-with-start creates a fresh run over the reconciled seal");
    assert!(first.started_fresh, "no live prior, so this must be fresh");

    let second = autumn_harvest::execution::signal_with_start_workflow_execution(
        &mut source,
        signal_with_start_allow_duplicate("entity_flow", "swap-signal", "wake-again"),
    )
    .await
    .expect("second signal-with-start must attach to the now-active fresh run");
    assert!(
        !second.started_fresh,
        "must attach to the live run, not mistake the released seal for no prior"
    );
    assert_eq!(
        second.exec_id, first.exec_id,
        "must be the SAME execution as the first call created"
    );
}

#[tokio::test]
async fn a_reconciled_seal_alone_does_not_bypass_the_throttle_token() {
    // Issue #1317 review: `resolve_bypass` reads a `Some` return from
    // `try_load_by_key` as "an active execution already satisfies the
    // reuse policy", skipping the throttle token reservation. With only a
    // reconciled seal present, that used to still return `Some`, so a
    // same-key restart bypassed configured throttle pacing entirely.
    let shards = setup_two_shards().await;
    let exec_id = quiescent_fixture(&shards, "throttle-over-seal").await;
    migrate_execution(&shards.pool, exec_id, SOURCE, TARGET, &codecs())
        .await
        .expect("migrate");

    let mut target = shards.target().await;
    diesel::sql_query(
        "UPDATE harvest_workflow_executions SET state = 'COMPLETED', completed_at = now() \
          WHERE id = $1",
    )
    .bind::<diesel::sql_types::Uuid, _>(exec_id.as_uuid())
    .execute(&mut target)
    .await
    .expect("complete the migrated run");

    let mut source = shards.source().await;
    reconcile_migrated_seal_terminality(&mut source, &shards.pool, exec_id, SOURCE)
        .await
        .expect("reconcile")
        .then_some(())
        .expect("the finished target must be observed terminal");

    let bypass = autumn_harvest::throttle::resolve_bypass(
        &mut source,
        "entity_flow",
        "throttle-over-seal",
        autumn_harvest::types::WorkflowIdReusePolicy::AllowDuplicate,
    )
    .await
    .expect("resolve_bypass must not fail");
    assert!(
        !bypass,
        "a released seal must not read as a live prior satisfying the reuse policy"
    );
}

fn allow_duplicate_default_conflict_start<'a>(
    workflow_name: &'a str,
    workflow_id: &'a str,
) -> autumn_harvest::execution::StartWorkflowParams<'a> {
    autumn_harvest::execution::StartWorkflowParams {
        reuse_policy: autumn_harvest::types::WorkflowIdReusePolicy::AllowDuplicate,
        conflict_policy: autumn_harvest::types::WorkflowIdConflictPolicy::Unspecified,
        ..terminate_existing_start(workflow_name, workflow_id)
    }
}

// Serialises the tests below that mutate the process-global admission gate
// cache, mirroring the same-purpose lock in `admission_gate_authoritative_tests.rs`.
static TEST_SERIAL: std::sync::LazyLock<tokio::sync::Mutex<()>> =
    std::sync::LazyLock::new(|| tokio::sync::Mutex::new(()));

fn fleet_gate_cache(
    reason: &str,
) -> std::sync::Arc<autumn_harvest::admission_gate::AdmissionGateCache> {
    let cache = std::sync::Arc::new(autumn_harvest::admission_gate::AdmissionGateCache::new());
    cache.refresh(vec![autumn_harvest::admission_gate::AdmissionGate {
        id: autumn_harvest::admission_gate::AdmissionGateId(Uuid::new_v4()),
        scope: autumn_harvest::admission_gate::GateScope::Fleet,
        reason: reason.to_string(),
        message: None,
        created_by: "test".to_string(),
        created_at: Timestamp::now(),
        expires_at: None,
    }]);
    cache
}

#[tokio::test]
async fn an_armed_gate_still_applies_over_a_sole_reconciled_seal() {
    // Issue #1317 review: `try_load_active_execution_for_update` fed the
    // admission gate's create-vs-attach mirror
    // (`start_will_create_new_execution`) a `Some(prior)` for a sole
    // observed-terminal seal. `AllowDuplicate`'s native active behavior is
    // Attach, so the mirror reported "no create" and the gate check was
    // skipped. That happened even though the INSERT actually succeeds,
    // since the widened active-uniqueness index already excludes an
    // observed-terminal seal. An armed gate must still see this as a
    // fresh create and block it.
    let _serial = TEST_SERIAL.lock().await;
    let shards = setup_two_shards().await;
    let exec_id = quiescent_fixture(&shards, "gate-over-reconciled-seal").await;
    migrate_execution(&shards.pool, exec_id, SOURCE, TARGET, &codecs())
        .await
        .expect("migrate");

    let mut target = shards.target().await;
    diesel::sql_query(
        "UPDATE harvest_workflow_executions SET state = 'COMPLETED', completed_at = now() \
          WHERE id = $1",
    )
    .bind::<diesel::sql_types::Uuid, _>(exec_id.as_uuid())
    .execute(&mut target)
    .await
    .expect("complete the migrated run");

    let mut source = shards.source().await;
    reconcile_migrated_seal_terminality(&mut source, &shards.pool, exec_id, SOURCE)
        .await
        .expect("reconcile")
        .then_some(())
        .expect("the finished target must be observed terminal");

    autumn_harvest::admission_gate::set_global_admission_gate_cache(Some(fleet_gate_cache(
        "gate-over-reconciled-seal-incident",
    )));

    let blocked = autumn_harvest::execution::start_or_load_workflow_execution(
        &mut source,
        allow_duplicate_default_conflict_start("entity_flow", "gate-over-reconciled-seal"),
        Some(autumn_harvest::admission_gate::GateMode::Check),
    )
    .await;

    autumn_harvest::admission_gate::set_global_admission_gate_cache(None);

    assert!(
        matches!(blocked, Err(HarvestError::AdmissionBlocked { .. })),
        "a fresh create over a released seal must still face an armed gate, got {blocked:?}"
    );
}

#[tokio::test]
async fn a_business_key_target_resolves_through_the_seal_to_the_live_copy() {
    // A `WorkflowId` target hashes to a fixed shard, and the seal sits exactly
    // there. The migration deliberately keeps `MIGRATED` inside the
    // active-uniqueness index, so the business key never moves. Routing by the
    // hash alone therefore delivers to the seal. The cancel outbox reads it as
    // terminal and reports success for a workflow that keeps running.
    let shards = setup_two_shards().await;
    let exec_id = quiescent_fixture(&shards, "by-key").await;

    migrate_execution(&shards.pool, exec_id, SOURCE, TARGET, &codecs())
        .await
        .expect("migrate");

    let by_key = autumn_harvest::types::ExternalTarget::WorkflowId {
        workflow_name: "entity_flow".to_string(),
        workflow_id: "by-key".to_string(),
    };
    let routed =
        autumn_harvest::shard_rebalance::resolve_target_shard(&shards.pool, &by_key, SOURCE).await;
    assert_eq!(
        routed, TARGET,
        "a business-key target must resolve through the seal to the live residence"
    );

    // And an id target still resolves the same way, so the two agree.
    let by_id = autumn_harvest::types::ExternalTarget::ExecutionId(exec_id);
    assert_eq!(
        autumn_harvest::shard_rebalance::resolve_target_shard(&shards.pool, &by_id, SOURCE).await,
        TARGET
    );
}

/// Issue #1317 review, P1 follow-up (companion to the test above). Once
/// the seal is reconciled, it no longer holds the business key on the
/// hashed shard. Routing must stop resolving through it. Staying pinned
/// to a released seal forever would block a fresh same-key run elsewhere
/// from ever being the thing external-target resolution finds.
#[tokio::test]
async fn a_business_key_target_no_longer_resolves_through_a_reconciled_seal() {
    let shards = setup_two_shards().await;
    let exec_id = quiescent_fixture(&shards, "reconciled-by-key").await;

    migrate_execution(&shards.pool, exec_id, SOURCE, TARGET, &codecs())
        .await
        .expect("migrate");

    let mut target = shards.target().await;
    diesel::sql_query(
        "UPDATE harvest_workflow_executions SET state = 'COMPLETED', completed_at = now() \
          WHERE id = $1",
    )
    .bind::<diesel::sql_types::Uuid, _>(exec_id.as_uuid())
    .execute(&mut target)
    .await
    .expect("complete the migrated run");

    let mut source = shards.source().await;
    reconcile_migrated_seal_terminality(&mut source, &shards.pool, exec_id, SOURCE)
        .await
        .expect("reconcile")
        .then_some(())
        .expect("the finished target must be observed terminal");

    let by_key = autumn_harvest::types::ExternalTarget::WorkflowId {
        workflow_name: "entity_flow".to_string(),
        workflow_id: "reconciled-by-key".to_string(),
    };
    let routed =
        autumn_harvest::shard_rebalance::resolve_target_shard(&shards.pool, &by_key, SOURCE).await;
    assert_eq!(
        routed, SOURCE,
        "a reconciled seal must not be resolved through; routing must fall \
         back to the hash-routed shard instead"
    );
}

#[tokio::test]
async fn a_reverse_migration_keeps_the_live_shard_last_in_the_residence_chain() {
    // A → B → A is supported precisely so a drain can be undone. The stored
    // history is then [A, B] and the run is live on A, so the raw chain is
    // [A, B, A]. A first-occurrence dedup collapses that to [A, B]. It leaves
    // the SEALED copy in the final position, which every consumer reads as the
    // live residence. So the erase would gate on the wrong copy.
    let shards = setup_two_shards().await;
    let exec_id = quiescent_fixture(&shards, "there-and-back").await;

    migrate_execution(&shards.pool, exec_id, SOURCE, TARGET, &codecs())
        .await
        .expect("A -> B");
    migrate_execution(&shards.pool, exec_id, TARGET, SOURCE, &codecs())
        .await
        .expect("B -> A");

    let chain = autumn_harvest::shard_rebalance::residence_chain(&shards.pool, exec_id)
        .await
        .expect("residence chain");
    assert_eq!(
        chain,
        vec![TARGET, SOURCE],
        "the live shard must be last, and each residence must appear once"
    );
    assert_eq!(
        chain.last().copied(),
        Some(SOURCE),
        "the run is live on SOURCE again, so SOURCE must be the final element"
    );
}

/// A `TerminateExisting` start for `(workflow_name, workflow_id)`. Without the
/// active-conflict refusal, this policy would seal a rebalanced prior
/// `CONTINUED_AS_NEW` and start a second live run for the same business key.
fn terminate_existing_start<'a>(
    workflow_name: &'a str,
    workflow_id: &'a str,
) -> autumn_harvest::execution::StartWorkflowParams<'a> {
    autumn_harvest::execution::StartWorkflowParams {
        workflow_name,
        workflow_id,
        exec_id: ExecutionId::new_for_shard(SOURCE),
        input: json!({"seed": 2}).into(),
        parent_id: None,
        queue_name: "default",
        execution_timeout: None,
        memo: None,
        search_attrs: None,
        reuse_policy: autumn_harvest::types::WorkflowIdReusePolicy::AllowDuplicate,
        conflict_policy: autumn_harvest::types::WorkflowIdConflictPolicy::TerminateExisting,
        trace_context: None,
        max_execution_timeout_ceiling: None,
        chain_execution_timeout: None,
        max_workflow_chain_timeout_ceiling: None,
        inherited_chain_deadline_at: None,
        concurrency_key: None,
        concurrency_limit: None,
        concurrency_on_conflict: autumn_harvest::concurrency::ConcurrencyOnConflict::Defer,
        priority: autumn_harvest::types::Priority::default(),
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
    }
}

// ── Reverse migrations, refused sources and shard fallback ──────────────────

#[tokio::test]
async fn a_reverse_migration_keeps_the_origin_seal_resolvable_throughout() {
    // A → B → A stages onto a shard this run has lived on before. So the row
    // that staging replaces is A's own forwarding seal. Losing it during
    // staging strands every id that routes to A at an inert copy. Losing it on
    // abort leaves the execution with no row on its origin shard at all. That
    // id resolves nowhere, the one outcome this design must never produce.
    let shards = setup_two_shards().await;
    let exec_id = quiescent_fixture(&shards, "there-and-back-seal").await;

    migrate_execution(&shards.pool, exec_id, SOURCE, TARGET, &codecs())
        .await
        .expect("A -> B");

    // Stage the reverse migration but stop before the cutover.
    let (mut source, mut target) = (shards.target().await, shards.source().await);
    begin_migration(&mut source, exec_id, TARGET, SOURCE)
        .await
        .expect("begin B -> A");
    stage_copy(&mut source, &mut target, exec_id, SOURCE)
        .await
        .expect("stage onto A");

    // Mid-staging, ids routing to A must still reach the live copy on B.
    let mut a = shards.source().await;
    assert_eq!(
        forward_of(&mut a, exec_id).await,
        Some(TARGET.as_i32()),
        "the staged copy must carry A's seal so ids keep resolving during staging"
    );
    assert_eq!(
        resolve_execution_shard(&shards.pool, exec_id)
            .await
            .expect("resolve"),
        TARGET,
        "the run is still live on B until the reverse cutover"
    );
    assert_eq!(authoritative_shards(&shards, exec_id).await, vec![TARGET]);

    // Abort before the cutover: A's seal must come back, not vanish.
    abort_migration(
        &mut source,
        &mut target,
        exec_id,
        SOURCE,
        "operator changed their mind",
    )
    .await
    .expect("abort");

    let mut a = shards.source().await;
    assert_eq!(
        state_of(&mut a, exec_id).await.as_deref(),
        Some("MIGRATED"),
        "an aborted reverse migration must restore the origin seal, not delete it"
    );
    assert_eq!(forward_of(&mut a, exec_id).await, Some(TARGET.as_i32()));
    assert_eq!(
        resolve_execution_shard(&shards.pool, exec_id)
            .await
            .expect("resolve after abort"),
        TARGET
    );
    assert_eq!(authoritative_shards(&shards, exec_id).await, vec![TARGET]);
}

#[tokio::test]
async fn a_completed_reverse_migration_clears_the_carried_pointer() {
    // The staged copy deliberately carries the target's old seal, so ids
    // resolve during staging. Activation must clear it. A live row still
    // pointing at the shard it came from is a forwarding cycle. `read_forward`
    // matches on the pointer, not the state, so being RUNNING would not save it.
    let shards = setup_two_shards().await;
    let exec_id = quiescent_fixture(&shards, "there-and-back-clear").await;

    migrate_execution(&shards.pool, exec_id, SOURCE, TARGET, &codecs())
        .await
        .expect("A -> B");
    migrate_execution(&shards.pool, exec_id, TARGET, SOURCE, &codecs())
        .await
        .expect("B -> A");

    let mut a = shards.source().await;
    assert_eq!(state_of(&mut a, exec_id).await.as_deref(), Some("RUNNING"));
    assert_eq!(
        forward_of(&mut a, exec_id).await,
        None,
        "the live row must not forward to the shard it came from"
    );
    assert_eq!(
        resolve_execution_shard(&shards.pool, exec_id)
            .await
            .expect("resolve"),
        SOURCE
    );
    assert_eq!(authoritative_shards(&shards, exec_id).await, vec![SOURCE]);
}

#[tokio::test]
async fn a_schedule_attributed_execution_is_refused_by_the_sql_predicate_too() {
    // The pure predicate names the blocker, and the cutover's SQL must agree.
    // Otherwise a resume could still cut over an execution the candidate scan
    // skips.
    let shards = setup_two_shards().await;
    let exec_id = quiescent_fixture(&shards, "scheduled-run").await;

    let mut source = shards.source().await;
    diesel::sql_query(
        "UPDATE harvest_workflow_executions SET schedule_id = gen_random_uuid() WHERE id = $1",
    )
    .bind::<diesel::sql_types::Uuid, _>(exec_id.as_uuid())
    .execute(&mut source)
    .await
    .expect("attribute the run to a schedule");

    let verdict = assess_quiescence(&observe_quiescence(&mut source, exec_id).await.expect("obs"));
    assert!(!verdict.is_eligible());
    assert!(
        verdict
            .blockers()
            .contains(&QuiescenceBlocker::ScheduleAttributed)
    );

    // And a real migration refuses it rather than moving it away from the
    // schedule whose overlap enforcement is shard-local.
    let outcome = migrate_execution(&shards.pool, exec_id, SOURCE, TARGET, &codecs())
        .await
        .expect("migrate must not error, only decline");
    assert!(
        matches!(outcome, MigrationOutcome::Skipped { .. }),
        "expected a skip with named blockers, got {outcome:?}"
    );
    assert_eq!(authoritative_shards(&shards, exec_id).await, vec![SOURCE]);
}

#[tokio::test]
async fn a_fork_is_refused_by_the_sql_predicate_too() {
    // A fork reads its source and walks its lineage on its own shard (issue
    // #2000). Neither the pure predicate nor the cutover SQL moves it.
    let shards = setup_two_shards().await;
    let exec_id = quiescent_fixture(&shards, "forked-run").await;

    let mut source = shards.source().await;
    diesel::sql_query(
        "UPDATE harvest_workflow_executions SET start_source = 'fork', \
         start_source_ref = gen_random_uuid()::text WHERE id = $1",
    )
    .bind::<diesel::sql_types::Uuid, _>(exec_id.as_uuid())
    .execute(&mut source)
    .await
    .expect("mark the run as a fork");

    let verdict = assess_quiescence(&observe_quiescence(&mut source, exec_id).await.expect("obs"));
    assert!(verdict.blockers().contains(&QuiescenceBlocker::ForkLineage));

    let outcome = migrate_execution(&shards.pool, exec_id, SOURCE, TARGET, &codecs())
        .await
        .expect("migrate must not error, only decline");
    assert!(
        matches!(outcome, MigrationOutcome::Skipped { .. }),
        "expected a skip with named blockers, got {outcome:?}"
    );
    assert_eq!(authoritative_shards(&shards, exec_id).await, vec![SOURCE]);
}

#[tokio::test]
async fn the_source_of_a_live_fork_is_refused_by_the_sql_predicate_too() {
    // A recorded fork reads its source on its own shard (issue #2000). The
    // source stays there while the fork is live, and may move after that.
    let shards = setup_two_shards().await;
    let exec_id = quiescent_fixture(&shards, "fork-source").await;
    let fork_id = quiescent_fixture(&shards, "fork-of-source").await;

    let mut source = shards.source().await;
    diesel::sql_query(
        "UPDATE harvest_workflow_executions SET start_source = 'fork', \
         start_source_ref = $2 WHERE id = $1",
    )
    .bind::<diesel::sql_types::Uuid, _>(fork_id.as_uuid())
    .bind::<diesel::sql_types::Text, _>(exec_id.as_uuid().to_string())
    .execute(&mut source)
    .await
    .expect("mark the second run as a fork of the first");

    let verdict = assess_quiescence(&observe_quiescence(&mut source, exec_id).await.expect("obs"));
    assert!(verdict.blockers().contains(&QuiescenceBlocker::LiveFork));
    let outcome = migrate_execution(&shards.pool, exec_id, SOURCE, TARGET, &codecs())
        .await
        .expect("migrate must not error, only decline");
    assert!(
        matches!(outcome, MigrationOutcome::Skipped { .. }),
        "expected a skip with named blockers, got {outcome:?}"
    );
    assert_eq!(authoritative_shards(&shards, exec_id).await, vec![SOURCE]);

    diesel::sql_query("UPDATE harvest_workflow_executions SET state = 'COMPLETED' WHERE id = $1")
        .bind::<diesel::sql_types::Uuid, _>(fork_id.as_uuid())
        .execute(&mut source)
        .await
        .expect("complete the fork");
    let verdict = assess_quiescence(&observe_quiescence(&mut source, exec_id).await.expect("obs"));
    assert!(
        verdict.is_eligible(),
        "a terminal fork reads no source: {:?}",
        verdict.blockers()
    );
}

#[tokio::test]
async fn the_source_of_a_reset_fork_is_refused_too() {
    // A reset of a fork names the sealed fork as its source. Its marker names
    // the original source, which it reads (issue #2000). So the predicate
    // walks the fork lineage past the sealed fork.
    let shards = setup_two_shards().await;
    let exec_id = quiescent_fixture(&shards, "lineage-source").await;
    let sealed = quiescent_fixture(&shards, "sealed-fork").await;
    let reset = quiescent_fixture(&shards, "reset-of-fork").await;

    let mut source = shards.source().await;
    for (fork, of, state) in [(sealed, exec_id, "TERMINATED"), (reset, sealed, "RUNNING")] {
        diesel::sql_query(
            "UPDATE harvest_workflow_executions SET start_source = 'fork', \
             start_source_ref = $2, state = $3 WHERE id = $1",
        )
        .bind::<diesel::sql_types::Uuid, _>(fork.as_uuid())
        .bind::<diesel::sql_types::Text, _>(of.as_uuid().to_string())
        .bind::<diesel::sql_types::Text, _>(state)
        .execute(&mut source)
        .await
        .expect("mark the fork lineage");
    }

    let verdict = assess_quiescence(&observe_quiescence(&mut source, exec_id).await.expect("obs"));
    assert!(verdict.blockers().contains(&QuiescenceBlocker::LiveFork));
    let outcome = migrate_execution(&shards.pool, exec_id, SOURCE, TARGET, &codecs())
        .await
        .expect("migrate must not error, only decline");
    assert!(
        matches!(outcome, MigrationOutcome::Skipped { .. }),
        "expected a skip with named blockers, got {outcome:?}"
    );
    assert_eq!(authoritative_shards(&shards, exec_id).await, vec![SOURCE]);
}

#[tokio::test]
async fn cancelling_a_sealed_source_is_left_pending_not_reported_delivered() {
    // The cancel outbox maps a terminal-state error to `ExternalCancelDelivered`
    // and never retries. A rebalanced seal is not terminal: the run is alive
    // elsewhere. Answering "already terminal" there would record a delivered
    // cancellation for a workflow that goes on running. It must be retryable.
    let shards = setup_two_shards().await;
    let exec_id = quiescent_fixture(&shards, "cancel-the-seal").await;

    migrate_execution(&shards.pool, exec_id, SOURCE, TARGET, &codecs())
        .await
        .expect("migrate");

    let mut source = shards.source().await;
    let err = autumn_harvest::execution::cancel_workflow_execution_collect(
        &mut source,
        exec_id,
        "external cancel",
        None,
    )
    .await
    .expect_err("cancelling a forwarding seal must not succeed");
    assert!(
        matches!(err, HarvestError::ShardUnavailable { .. }),
        "expected a retryable ShardUnavailable so the delivery stays pending, got {err:?}"
    );

    // The live copy is untouched and still running.
    let mut target = shards.target().await;
    assert_eq!(
        state_of(&mut target, exec_id).await.as_deref(),
        Some("RUNNING")
    );
}

/// A single-pool deployment must still reach its own executions, whatever the
/// shard bits in their ids say.
///
/// `ShardedDbPool::single` registers exactly one pool, at `ShardId(0)`. It is
/// the shape of every pre-sharding deployment, and of the plugin's own test
/// harness. An `ExecutionId` minted while a different shard was configured (or
/// by any caller that encodes one) then names a shard for which
/// `exact_pool_for` returns `None`. Resolving the run's own residence through
/// the exact lookup therefore answered `ShardUnavailable` for a row in the
/// only database there is. The erase path surfaced that as a 503. That
/// included an execution under a legal hold, which must answer 409, never a
/// transport error that invites a retry.
///
/// The live residence resolves through `pool_for`'s default fallback instead.
/// Every other read path in the engine reaches a run's database that way. It
/// is safe because the lookup is keyed by execution id: a fallback landing on
/// the wrong database finds no row, never another run's data.
///
/// The RESOLVED shard also names the fallback, not the id's decoded origin
/// (issue #1317 review). A caller trusting this value for a follow-up
/// connection (SSE listen, best-effort audit attribution) must reach the
/// row's actual database. Otherwise it names a shard with no pool at all.
/// Prior residences keep the exact form, and the retired/unreachable tests
/// above cover them.
#[tokio::test]
async fn single_pool_resolves_an_execution_whose_id_encodes_another_shard() {
    let (url, _guard) = setup_isolated_db().await;
    let pool = ShardedDbPool::single(build_pool(&url));

    // The only pool is at ShardId(0); this id says it belongs to shard 7.
    let foreign = ShardId::new(7);
    let exec_id = {
        let mut conn = <AsyncPgConnection as AsyncConnection>::establish(&url)
            .await
            .expect("connect");
        insert_execution_with_id(
            &mut conn,
            "entity",
            "single-pool-foreign-id",
            ExecutionId::new_for_shard(foreign),
            SOURCE,
        )
        .await
    };

    // Issue #1317 review: the id still names shard 7, but the connection
    // that actually answered came from the fallback default pool.
    // Reporting `foreign` here sent a follow-up connection -- SSE listen,
    // best-effort audit attribution -- to a shard with no pool of its own.
    // That happened even though the row itself is reachable.
    let live = resolve_execution_shard(&pool, exec_id)
        .await
        .expect("a single-pool deployment must resolve its own execution");
    assert_eq!(
        live, SOURCE,
        "the resolved residence must name the shard the connection actually \
         came from, not the id's decoded origin"
    );

    let chain = residence_chain(&pool, exec_id)
        .await
        .expect("residence chain must not report the only database unavailable");
    assert_eq!(
        chain,
        vec![SOURCE],
        "a run that never migrated has a one-shard residence chain"
    );
}

#[tokio::test]
async fn conn_for_execution_forwarded_with_shard_reports_the_actual_fallback_shard() {
    // Issue #1317 review: `pool_for` silently substitutes the default
    // shard's pool when the id's encoded origin has no configured pool.
    // That gap can be a mid-rollout config, or -- as here -- a genuinely
    // single-pool deployment. The returned shard must name the pool the
    // connection actually comes from. A caller attributing this
    // connection to a shard (an audit log, say) would otherwise mislabel
    // every row it writes during the fallback.
    let (url, _guard) = setup_isolated_db().await;
    let pool = ShardedDbPool::single(build_pool(&url));

    // The only pool is at ShardId(0); this id says it belongs to shard 7.
    let foreign = ShardId::new(7);
    let exec_id = {
        let mut conn = <AsyncPgConnection as AsyncConnection>::establish(&url)
            .await
            .expect("connect");
        insert_execution_with_id(
            &mut conn,
            "entity",
            "with-shard-foreign-id",
            ExecutionId::new_for_shard(foreign),
            SOURCE,
        )
        .await
    };

    let (mut conn, shard) = conn_for_execution_forwarded_with_shard(&pool, exec_id)
        .await
        .expect("the single configured pool must answer");
    assert_eq!(
        shard,
        pool.default_shard(),
        "the connection actually came from the default shard's pool, not \
         the id's unconfigured origin"
    );
    assert_eq!(
        autumn_harvest::shard_rebalance::shard_of_held_row(&mut conn, exec_id).await,
        Some(pool.default_shard()),
        "the returned connection must be checked out from the shard just reported"
    );
}

/// A declared retired-shard forward names one specific database, so a missing
/// successor pool must fail closed rather than fall back to the default.
///
/// `routed_shard_for_execution` applies an operator-declared `A -> B` forward
/// and returns **B**. The single-pool fallback that lets an ordinary id reach
/// its own row (see `checkout_entry`) must not apply to that B. The operator
/// has asserted that A is gone and its ids now live on B. So an answer from
/// the default shard reads an unrelated database. It returns a confident "not
/// found" for every A-origin execution, silently. The silence makes it worse
/// than an error.
///
/// Pins the distinction the fallback turns on. Tolerate a missing pool for an
/// id resolving to its OWN encoded shard, never for one routing has forwarded.
#[tokio::test]
async fn a_declared_retired_forward_requires_its_successor_pool() {
    let (url, _guard) = setup_isolated_db().await;
    // One pool, at ShardId(0). Shard 9 -- the declared successor below -- has
    // no pool on this node.
    let pool = ShardedDbPool::single(build_pool(&url));

    let retired = ShardId::new(5);
    let successor = ShardId::new(9);
    install_global_router(
        ShardRouter::new(
            vec![ShardId::new(0), successor],
            vec![ShardId::new(0)],
            ShardId::new(0),
        )
        .with_shard_forwards([(retired, successor)]),
    );

    let err = resolve_execution_shard(&pool, ExecutionId::new_for_shard(retired))
        .await
        .expect_err("a forwarded id whose successor pool is absent must not resolve");

    // Restore before asserting, so a failure here cannot leak the forward into
    // whatever test runs next in this binary.
    install_global_router(ShardRouter::single());

    match err {
        HarvestError::ShardUnavailable { shard_id, .. } => assert_eq!(
            shard_id,
            successor.as_i32(),
            "the unavailable shard must be reported as the SUCCESSOR the operator declared, \
             not the retired origin -- that is the database an operator has to go install"
        ),
        other => panic!("expected ShardUnavailable for an absent successor pool, got {other:?}"),
    }
}

// ── Issue #1317: seal-predicate and abort-restore hardening ─────────────────
//
// Issue #1317 found that `existing_seal` (read before a reverse-migration
// restage) and the abort-restore fallback both key off `state` rather than
// the forwarding pointer, unlike `read_forward`. Both windows can destroy the
// one seal every A-origin id resolves through.

#[tokio::test]
async fn a_repeated_stage_after_an_interrupted_resume_keeps_the_carried_seal() {
    // A -> B, then B -> A begins and stages successfully. A is now MIGRATING.
    // It carries A's own prior seal, pointing at B, so ids keep resolving
    // during staging. Model a crash between that target commit and the
    // source-side phase advance. Reset the record back to PENDING. A resume
    // sweep observes exactly this state and re-drives it with a second
    // `stage_copy` call.
    let shards = setup_two_shards().await;
    let exec_id = quiescent_fixture(&shards, "resume-carries-seal").await;

    migrate_execution(&shards.pool, exec_id, SOURCE, TARGET, &codecs())
        .await
        .expect("A -> B");

    let (mut source, mut target) = (shards.target().await, shards.source().await);
    begin_migration(&mut source, exec_id, TARGET, SOURCE)
        .await
        .expect("begin B -> A");
    stage_copy(&mut source, &mut target, exec_id, SOURCE)
        .await
        .expect("first stage onto A");

    diesel::sql_query(
        "UPDATE harvest_shard_migrations SET phase = 'PENDING' WHERE execution_id = $1",
    )
    .bind::<diesel::sql_types::Uuid, _>(exec_id.as_uuid())
    .execute(&mut source)
    .await
    .expect("simulate a crash before the phase advanced past PENDING");

    stage_copy(&mut source, &mut target, exec_id, SOURCE)
        .await
        .expect("resume re-stages the still-PENDING record");

    let mut a = shards.source().await;
    assert_eq!(
        forward_of(&mut a, exec_id).await,
        Some(TARGET.as_i32()),
        "re-staging a PENDING record must not drop A's own carried seal"
    );
    assert_eq!(
        resolve_execution_shard(&shards.pool, exec_id)
            .await
            .expect("resolve"),
        TARGET,
        "the run is still live on B while the reverse migration is only staged"
    );
}

#[tokio::test]
async fn aborting_before_staging_ever_touched_the_target_leaves_its_seal_untouched() {
    // A -> B seals A. A B -> A reverse migration is opened. `stage_copy` never
    // ran against A, the equivalent of it failing before its target
    // transaction committed. A's row is exactly the untouched original seal.
    // Abort must recognize "nothing to discard" and leave it alone, rather
    // than falling through to a DELETE that matches on `state` alone.
    let shards = setup_two_shards().await;
    let exec_id = quiescent_fixture(&shards, "abort-never-staged").await;

    migrate_execution(&shards.pool, exec_id, SOURCE, TARGET, &codecs())
        .await
        .expect("A -> B");

    let (mut source, mut target) = (shards.target().await, shards.source().await);
    begin_migration(&mut source, exec_id, TARGET, SOURCE)
        .await
        .expect("begin B -> A");

    abort_migration(&mut source, &mut target, exec_id, SOURCE, "never staged")
        .await
        .expect("abort a PENDING migration whose target was never touched");

    let mut a = shards.source().await;
    assert_eq!(
        state_of(&mut a, exec_id).await.as_deref(),
        Some("MIGRATED"),
        "A's pre-existing seal must survive an abort that never staged over it"
    );
    assert_eq!(
        forward_of(&mut a, exec_id).await,
        Some(TARGET.as_i32()),
        "the untouched seal must keep its pointer, not be deleted"
    );
    assert_eq!(
        resolve_execution_shard(&shards.pool, exec_id)
            .await
            .expect("resolve after abort"),
        TARGET
    );
    assert!(
        count(
            &mut a,
            "SELECT count(*)::BIGINT AS value FROM harvest_events WHERE workflow_exec_id = $1",
            exec_id
        )
        .await
            > 0,
        "A's own pre-migration history must survive an abort that never staged over it"
    );
}

#[tokio::test]
async fn a_repeated_abort_finishes_a_target_cleanup_a_prior_attempt_did_not() {
    // Issue #1317: `abort_migration` claims the abort (phase -> ABORTED, on
    // the source) BEFORE cleaning up the target's staged copy. Those are
    // two separate commits against two separate databases. A target-cleanup
    // failure -- a dropped connection, say -- after the claim already
    // committed used to strand the record. `resume_incomplete_migrations`
    // excludes ABORTED, and a repeated `abort_migration` call refused
    // outright because the claim UPDATE could no longer match a
    // non-ABORTED phase. Neither path could ever finish the cleanup.
    let shards = setup_two_shards().await;
    let exec_id = quiescent_fixture(&shards, "abort-retry-me").await;

    begin_migration(&mut shards.source().await, exec_id, SOURCE, TARGET)
        .await
        .expect("begin");
    stage_copy(
        &mut shards.source().await,
        &mut shards.target().await,
        exec_id,
        TARGET,
    )
    .await
    .expect("stage");

    // Simulate a claim that committed followed by a cleanup that never ran:
    // run exactly the claim UPDATE `abort_migration` itself runs, without
    // calling `abort_migration` at all.
    let mut source = shards.source().await;
    let claimed = diesel::sql_query(
        "UPDATE harvest_shard_migrations \
            SET phase = 'ABORTED', abort_reason = $2, staged_task = NULL, updated_at = NOW() \
          WHERE execution_id = $1 AND phase IN ('PENDING', 'COPIED', 'VERIFIED')",
    )
    .bind::<diesel::sql_types::Uuid, _>(exec_id.as_uuid())
    .bind::<diesel::sql_types::Text, _>("simulated dropped connection")
    .execute(&mut source)
    .await
    .expect("simulated claim");
    assert_eq!(claimed, 1, "precondition: the claim itself must succeed");

    // Precondition: the target's staged copy is still fully intact -- the
    // cleanup this record's phase claims already happened never actually ran.
    let mut target = shards.target().await;
    assert!(
        count(
            &mut target,
            "SELECT count(*)::BIGINT AS value FROM harvest_events WHERE workflow_exec_id = $1",
            exec_id
        )
        .await
            > 0,
        "precondition: the staged copy must still be sitting on the target"
    );

    // A later call -- an operator re-running the same command, or an
    // automated retry -- must finish the cleanup instead of refusing.
    abort_migration(&mut source, &mut target, exec_id, TARGET, "operator retry")
        .await
        .expect("a repeated abort must retry the target cleanup, not refuse");

    assert_eq!(
        count(
            &mut target,
            "SELECT count(*)::BIGINT AS value FROM harvest_events WHERE workflow_exec_id = $1",
            exec_id
        )
        .await,
        0,
        "the target's staged copy must be cleaned up by the retry"
    );
    assert_eq!(
        count(
            &mut target,
            "SELECT count(*)::BIGINT AS value FROM harvest_workflow_executions WHERE id = $1",
            exec_id
        )
        .await,
        0,
        "a forward migration's staged row has no seal to restore, so it must be gone"
    );
}

#[tokio::test]
async fn abort_migrations_gated_cleanup_waits_for_a_held_migration_row_lock() {
    // Issue #1317 review, P1 follow-up. `abort_migration`'s target cleanup
    // now runs gated behind a fresh lock on this exact
    // `harvest_shard_migrations` row, held open for the cleanup's whole
    // duration. Without that lock, a `begin_migration` reopen could win a
    // race against an abort retry. The retry decides the record is
    // `ABORTED`. The reopen can still stage, verify and cut over an
    // entire new attempt before the retry reaches the target. The retry
    // could then delete or reseal the new attempt's live copy, orphaning
    // a source seal that had already committed.
    //
    // `begin_migration`'s `INSERT ... ON CONFLICT DO UPDATE` needs the
    // same row's lock to perform its update. Holding that lock is what
    // would block a concurrent reopen out of the race window. This test
    // proves `abort_migration` itself pays that price. Called while
    // something else holds the row locked, it must wait rather than
    // reach the target immediately. It must still finish the cleanup
    // correctly once the lock is released.
    let shards = setup_two_shards().await;
    let exec_id = quiescent_fixture(&shards, "abort-lock-race").await;

    begin_migration(&mut shards.source().await, exec_id, SOURCE, TARGET)
        .await
        .expect("begin");
    stage_copy(
        &mut shards.source().await,
        &mut shards.target().await,
        exec_id,
        TARGET,
    )
    .await
    .expect("stage");

    // Claim the abort exactly like `abort_migration`'s own CLAIM UPDATE.
    // That puts the record in the same `ABORTED` state its gated cleanup
    // section would find it in. The target's staged copy is still intact
    // -- the cleanup that phase claims already happened never ran.
    let mut claim_conn = shards.source().await;
    let claimed = diesel::sql_query(
        "UPDATE harvest_shard_migrations \
            SET phase = 'ABORTED', abort_reason = $2, updated_at = NOW() \
          WHERE execution_id = $1 AND phase IN ('PENDING', 'COPIED', 'VERIFIED')",
    )
    .bind::<diesel::sql_types::Uuid, _>(exec_id.as_uuid())
    .bind::<diesel::sql_types::Text, _>("simulated dropped connection")
    .execute(&mut claim_conn)
    .await
    .expect("claim");
    assert_eq!(claimed, 1, "precondition: the claim itself must succeed");

    // Hold the exact lock `abort_migration`'s gated section takes, on its
    // own task, with a signal for when the lock is actually held. That
    // way `abort_migration` below races against a lock that is
    // definitely acquired, not against unspecified task-scheduling order.
    let mut holder = shards.source().await;
    let (lock_held_tx, lock_held_rx) = tokio::sync::oneshot::channel();
    let holder_task = tokio::spawn(async move {
        Box::pin(holder.transaction::<(), HarvestError, _>(async |conn| {
            diesel::sql_query(
                "SELECT execution_id FROM harvest_shard_migrations \
                  WHERE execution_id = $1 FOR UPDATE",
            )
            .bind::<diesel::sql_types::Uuid, _>(exec_id.as_uuid())
            .execute(conn)
            .await?;
            let _ = lock_held_tx.send(());
            tokio::time::sleep(std::time::Duration::from_millis(400)).await;
            Ok(())
        }))
        .await
        .expect("holder transaction");
    });
    lock_held_rx.await.expect("lock-held signal");

    let mut source = shards.source().await;
    let mut target = shards.target().await;
    let started = std::time::Instant::now();
    abort_migration(&mut source, &mut target, exec_id, TARGET, "late retry")
        .await
        .expect("the retry must still succeed once the lock is released");
    let elapsed = started.elapsed();
    holder_task.await.expect("holder task");

    assert!(
        elapsed >= std::time::Duration::from_millis(200),
        "abort_migration's gated cleanup must wait behind a held \
         harvest_shard_migrations row lock, not race past it -- took {elapsed:?}"
    );

    // The cleanup itself must still have run correctly once unblocked --
    // same assertions as the unheld-lock case above.
    assert_eq!(
        count(
            &mut target,
            "SELECT count(*)::BIGINT AS value FROM harvest_events WHERE workflow_exec_id = $1",
            exec_id
        )
        .await,
        0,
        "the target's staged copy must be cleaned up once the lock releases"
    );
    assert_eq!(
        count(
            &mut target,
            "SELECT count(*)::BIGINT AS value FROM harvest_workflow_executions WHERE id = $1",
            exec_id
        )
        .await,
        0,
        "a forward migration's staged row has no seal to restore, so it must be gone"
    );
}

#[tokio::test]
async fn a_gated_cleanup_leaves_a_same_shard_reopen_alone() {
    // Fresh review, P1 follow-up (companion to the lock-wait test above).
    // `abort_migration` refuses outright when it is called on a record
    // that is not `ABORTED` and not currently claimable (`PENDING`/
    // `COPIED`/`VERIFIED`). A stale retry can only reach the gated
    // cleanup section by way of a record its own earlier read (in THIS
    // call) saw as `ABORTED`. So the reopen this test cares about
    // cannot precede the call under test. It has to land inside that
    // same call's own gap. That gap sits between the row this call
    // already decided was `ABORTED`, and the fresh, lock-held re-read
    // its cleanup performs.
    //
    // A lock held on the `harvest_shard_migrations` row (the same lock
    // `abort_migration`'s own cleanup takes) reproduces exactly that gap
    // deterministically. Hold it across a raw reopen of the row -- the
    // same UPDATE `begin_migration` performs -- before releasing it into
    // `abort_migration`'s wait.
    //
    // When the reopen targets the SAME shard the stuck attempt staged
    // on, the cleanup must leave it alone. It cannot tell that stale
    // copy apart from a live one on the very connection it holds.
    let shards = setup_two_shards().await;
    let exec_id = quiescent_fixture(&shards, "abort-gated-reopen-same-target").await;

    begin_migration(&mut shards.source().await, exec_id, SOURCE, TARGET)
        .await
        .expect("begin the stuck attempt");
    stage_copy(
        &mut shards.source().await,
        &mut shards.target().await,
        exec_id,
        TARGET,
    )
    .await
    .expect("stage the stuck attempt");

    // Simulate a claim that committed followed by a cleanup that never ran
    // -- the exact stranding `abort_migration`'s own claim step produces.
    let mut claim_conn = shards.source().await;
    let claimed = diesel::sql_query(
        "UPDATE harvest_shard_migrations \
            SET phase = 'ABORTED', abort_reason = $2, updated_at = NOW() \
          WHERE execution_id = $1 AND phase IN ('PENDING', 'COPIED', 'VERIFIED')",
    )
    .bind::<diesel::sql_types::Uuid, _>(exec_id.as_uuid())
    .bind::<diesel::sql_types::Text, _>("stuck attempt failed")
    .execute(&mut claim_conn)
    .await
    .expect("claim");
    assert_eq!(claimed, 1, "precondition: the claim itself must succeed");

    // Hold the exact lock `abort_migration`'s gated section takes. While
    // holding it, reopen the record -- the same UPDATE `begin_migration`
    // performs -- onto the SAME target, then release the lock.
    let mut holder = shards.source().await;
    let (lock_held_tx, lock_held_rx) = tokio::sync::oneshot::channel();
    let holder_task = tokio::spawn(async move {
        Box::pin(holder.transaction::<(), HarvestError, _>(async |conn| {
            diesel::sql_query(
                "SELECT execution_id FROM harvest_shard_migrations \
                  WHERE execution_id = $1 FOR UPDATE",
            )
            .bind::<diesel::sql_types::Uuid, _>(exec_id.as_uuid())
            .execute(&mut *conn)
            .await?;
            let _ = lock_held_tx.send(());
            tokio::time::sleep(std::time::Duration::from_millis(200)).await;
            diesel::sql_query(
                "UPDATE harvest_shard_migrations \
                    SET phase = 'PENDING', target_shard = $2, verified_fingerprint = NULL, \
                        abort_reason = NULL, attempts = 0, last_error = NULL, updated_at = NOW() \
                  WHERE execution_id = $1",
            )
            .bind::<diesel::sql_types::Uuid, _>(exec_id.as_uuid())
            .bind::<diesel::sql_types::Integer, _>(TARGET.as_i32())
            .execute(&mut *conn)
            .await?;
            Ok(())
        }))
        .await
        .expect("holder transaction");
    });
    lock_held_rx.await.expect("lock-held signal");

    let mut source = shards.source().await;
    let mut target = shards.target().await;
    abort_migration(&mut source, &mut target, exec_id, TARGET, "stale retry")
        .await
        .expect("a stale retry racing a same-target reopen must return cleanly, not error");
    holder_task.await.expect("holder task");

    assert!(
        count(
            &mut target,
            "SELECT count(*)::BIGINT AS value FROM harvest_events WHERE workflow_exec_id = $1",
            exec_id
        )
        .await
            > 0,
        "the stale retry must not delete a copy on the shard the reopen also targets"
    );
    let record = load_migration(&mut source, exec_id)
        .await
        .expect("load")
        .expect("row");
    assert_eq!(
        record.phase,
        MigrationPhase::Pending,
        "the reopen's own phase must be untouched by the stale retry"
    );
    assert_eq!(record.target_shard, TARGET);
}

#[tokio::test]
async fn a_gated_cleanup_finishes_an_abandoned_target_after_a_different_shard_reopen() {
    // Fresh review, P1 follow-up (companion to the same-target test above).
    // Here the reopen, raced into the same gap the same way, targets a
    // DIFFERENT shard than the stuck attempt staged on. This call's own
    // target connection was resolved by ITS caller before its claim ever
    // ran. So it never overlaps the reopen at all, and once the reopen
    // commits, the row no longer references the original target anywhere.
    // Skipping cleanup here, as a bare `phase == ABORTED` check would,
    // leaks the abandoned copy forever: absent from the row, invisible to
    // later retention or erasure. Finishing it is always safe.
    let shards = setup_three_shards().await;
    let mut source = connect(&shards.urls[0]).await;
    let exec_id = insert_execution(
        &mut source,
        "entity_flow",
        "abort-gated-reopen-different-target",
    )
    .await;
    append_history(
        &mut source,
        exec_id,
        &[
            started(json!({"seed": 1})),
            WorkflowEvent::TimerStarted {
                timer_id: autumn_harvest::types::TimerId::new("wake"),
                duration_secs: 604_800,
            },
        ],
    )
    .await;
    park_on_timer(&mut source, exec_id).await;

    let mut old_target = connect(&shards.urls[1]).await;
    begin_migration(&mut source, exec_id, SOURCE, TARGET)
        .await
        .expect("begin the stuck attempt");
    stage_copy(&mut source, &mut old_target, exec_id, TARGET)
        .await
        .expect("stage the stuck attempt onto TARGET");

    let mut claim_conn = connect(&shards.urls[0]).await;
    let claimed = diesel::sql_query(
        "UPDATE harvest_shard_migrations \
            SET phase = 'ABORTED', abort_reason = $2, updated_at = NOW() \
          WHERE execution_id = $1 AND phase IN ('PENDING', 'COPIED', 'VERIFIED')",
    )
    .bind::<diesel::sql_types::Uuid, _>(exec_id.as_uuid())
    .bind::<diesel::sql_types::Text, _>("stuck attempt failed")
    .execute(&mut claim_conn)
    .await
    .expect("claim");
    assert_eq!(claimed, 1, "precondition: the claim itself must succeed");

    let mut holder = connect(&shards.urls[0]).await;
    let (lock_held_tx, lock_held_rx) = tokio::sync::oneshot::channel();
    let holder_task = tokio::spawn(async move {
        Box::pin(holder.transaction::<(), HarvestError, _>(async |conn| {
            diesel::sql_query(
                "SELECT execution_id FROM harvest_shard_migrations \
                  WHERE execution_id = $1 FOR UPDATE",
            )
            .bind::<diesel::sql_types::Uuid, _>(exec_id.as_uuid())
            .execute(&mut *conn)
            .await?;
            let _ = lock_held_tx.send(());
            tokio::time::sleep(std::time::Duration::from_millis(200)).await;
            // Reopen onto THIRD -- a DIFFERENT shard than the stuck
            // attempt's TARGET.
            diesel::sql_query(
                "UPDATE harvest_shard_migrations \
                    SET phase = 'PENDING', target_shard = $2, verified_fingerprint = NULL, \
                        abort_reason = NULL, attempts = 0, last_error = NULL, updated_at = NOW() \
                  WHERE execution_id = $1",
            )
            .bind::<diesel::sql_types::Uuid, _>(exec_id.as_uuid())
            .bind::<diesel::sql_types::Integer, _>(THIRD.as_i32())
            .execute(&mut *conn)
            .await?;
            Ok(())
        }))
        .await
        .expect("holder transaction");
    });
    lock_held_rx.await.expect("lock-held signal");

    // This call's own connection is `old_target` (TARGET) -- fixed by this
    // call, resolved before the claim ever ran, never touched by the
    // reopen onto THIRD.
    abort_migration(&mut source, &mut old_target, exec_id, TARGET, "stale retry")
        .await
        .expect("a stale retry racing a different-target reopen must finish its own cleanup");
    holder_task.await.expect("holder task");

    assert_eq!(
        count(
            &mut old_target,
            "SELECT count(*)::BIGINT AS value FROM harvest_events WHERE workflow_exec_id = $1",
            exec_id
        )
        .await,
        0,
        "the abandoned copy on TARGET must be cleaned up even though the row moved on"
    );
    let record = load_migration(&mut source, exec_id)
        .await
        .expect("load")
        .expect("row");
    assert_eq!(
        record.phase,
        MigrationPhase::Pending,
        "the reopen's own phase must be untouched by the stale retry"
    );
    assert_eq!(record.target_shard, THIRD);
}

// ── Issue #1317: a hold placed during staging must not be cut over past ─────

#[tokio::test]
async fn a_hold_placed_after_verification_refuses_the_cutover() {
    // Issue #1317: `stage_copy` snapshots the row with no lock, so a hold
    // placed afterwards lands only on the source. The cutover must not seal a
    // source whose hold state has moved since the copy it is about to
    // authorize was verified.
    let shards = setup_two_shards().await;
    let exec_id = quiescent_fixture(&shards, "hold-during-staging").await;
    let (mut source, mut target) = (shards.source().await, shards.target().await);

    begin_migration(&mut source, exec_id, SOURCE, TARGET)
        .await
        .expect("begin");
    stage_copy(&mut source, &mut target, exec_id, TARGET)
        .await
        .expect("stage");
    verify_target_copy(&mut source, &mut target, exec_id, &codecs())
        .await
        .expect("verify");

    autumn_harvest::set_legal_hold(
        &mut source,
        exec_id,
        "litigation hold",
        None,
        "compliance-bot",
        Timestamp::now(),
    )
    .await
    .expect("place a hold after the copy was verified");

    let cut_over = commit_cutover(&mut source, exec_id, TARGET)
        .await
        .expect("cutover call must not error");
    assert!(
        !cut_over,
        "a hold placed after verification must refuse the cutover, not seal past it"
    );
    assert_eq!(
        state_of(&mut source, exec_id).await.as_deref(),
        Some("RUNNING"),
        "a refused cutover must leave the source exactly as it was"
    );

    // The runbook answer is what a declined cutover always requires: abort and
    // restart the migration. A fresh `stage_copy` snapshots the row with the
    // hold already on it, so the second attempt verifies and cuts over clean.
    abort_migration(
        &mut source,
        &mut target,
        exec_id,
        TARGET,
        "hold placed mid-staging",
    )
    .await
    .expect("abort the stale attempt");
    begin_migration(&mut source, exec_id, SOURCE, TARGET)
        .await
        .expect("begin again");
    stage_copy(&mut source, &mut target, exec_id, TARGET)
        .await
        .expect("restage with the hold already in place");
    verify_target_copy(&mut source, &mut target, exec_id, &codecs())
        .await
        .expect("verify");
    assert!(
        commit_cutover(&mut source, exec_id, TARGET)
            .await
            .expect("cutover"),
        "a cutover verified against the current hold state must succeed"
    );
}

#[tokio::test]
async fn a_hold_released_after_verification_also_refuses_the_cutover() {
    // The symmetric direction: a hold active at verification time but
    // released before cutover must equally block sealing on the stale state.
    let shards = setup_two_shards().await;
    let exec_id = quiescent_fixture(&shards, "hold-released-during-staging").await;
    let (mut source, mut target) = (shards.source().await, shards.target().await);

    autumn_harvest::set_legal_hold(
        &mut source,
        exec_id,
        "under review",
        None,
        "compliance-bot",
        Timestamp::now(),
    )
    .await
    .expect("place a hold before staging begins");

    begin_migration(&mut source, exec_id, SOURCE, TARGET)
        .await
        .expect("begin");
    stage_copy(&mut source, &mut target, exec_id, TARGET)
        .await
        .expect("stage");
    verify_target_copy(&mut source, &mut target, exec_id, &codecs())
        .await
        .expect("verify");

    autumn_harvest::release_legal_hold(&mut source, exec_id, Timestamp::now())
        .await
        .expect("release the hold after verification");

    let cut_over = commit_cutover(&mut source, exec_id, TARGET)
        .await
        .expect("cutover call must not error");
    assert!(
        !cut_over,
        "a hold released after verification must also refuse the stale cutover"
    );
}

#[tokio::test]
async fn a_hold_placed_between_staging_and_verification_fails_verification() {
    // Issue #1317: a hold placed after `stage_copy`'s snapshot but BEFORE
    // `verify_target_copy` runs is a narrower window than the two tests
    // above. A stamp-only fix does not close it. Verification would read the
    // NEW hold value and stamp it. The cutover guard would then compare the
    // live value to that same stamp and match. That seals a source whose
    // target copy still holds the pre-hold columns. Verification must
    // compare the source's current value against what was actually staged on
    // the target, not merely record whatever the source shows now.
    let shards = setup_two_shards().await;
    let exec_id = quiescent_fixture(&shards, "hold-between-stage-and-verify").await;
    let (mut source, mut target) = (shards.source().await, shards.target().await);

    begin_migration(&mut source, exec_id, SOURCE, TARGET)
        .await
        .expect("begin");
    stage_copy(&mut source, &mut target, exec_id, TARGET)
        .await
        .expect("stage before any hold exists");

    autumn_harvest::set_legal_hold(
        &mut source,
        exec_id,
        "hold arrived mid-staging",
        None,
        "compliance-bot",
        Timestamp::now(),
    )
    .await
    .expect("place a hold after staging but before verification");

    let verify_result = verify_target_copy(&mut source, &mut target, exec_id, &codecs()).await;
    assert!(
        verify_result.is_err(),
        "verification must refuse to authorize a cutover onto a target staged \
         before the hold existed, got {verify_result:?}"
    );

    let record = load_migration(&mut source, exec_id)
        .await
        .expect("load")
        .expect("row");
    assert_eq!(
        record.phase,
        MigrationPhase::Copied,
        "a failed verification must not advance the phase"
    );

    // The recovery path: abort and restage, which snapshots the row WITH the
    // hold this time, so the second attempt verifies and cuts over clean.
    abort_migration(
        &mut source,
        &mut target,
        exec_id,
        TARGET,
        "hold arrived mid-staging",
    )
    .await
    .expect("abort");
    begin_migration(&mut source, exec_id, SOURCE, TARGET)
        .await
        .expect("begin again");
    stage_copy(&mut source, &mut target, exec_id, TARGET)
        .await
        .expect("restage with the hold already in place");
    verify_target_copy(&mut source, &mut target, exec_id, &codecs())
        .await
        .expect("verify");
    assert!(
        commit_cutover(&mut source, exec_id, TARGET)
            .await
            .expect("cutover"),
        "a cutover verified against a target staged under the current hold must succeed"
    );
}

#[tokio::test]
async fn a_legacy_verified_record_with_no_hold_snapshot_refuses_the_cutover() {
    // Issue #1317: `verified_legal_hold_set_at IS NOT DISTINCT FROM` alone
    // treats a NULL stamp (never checked) the same as a NULL stamp meaning
    // "checked, no hold". The two are indistinguishable by value once a
    // rolling deploy leaves a record verified by code that predates this
    // column. `legal_hold_verified` must be required too, so such a record
    // fails the cutover guard closed rather than matching by coincidence.
    let shards = setup_two_shards().await;
    let exec_id = quiescent_fixture(&shards, "legacy-verified-no-hold-snapshot").await;
    let (mut source, mut target) = (shards.source().await, shards.target().await);

    begin_migration(&mut source, exec_id, SOURCE, TARGET)
        .await
        .expect("begin");
    stage_copy(&mut source, &mut target, exec_id, TARGET)
        .await
        .expect("stage");
    verify_target_copy(&mut source, &mut target, exec_id, &codecs())
        .await
        .expect("verify");

    // Simulate a record verified by code that predates `legal_hold_verified`.
    // The flag reverts to its column default even though the record is
    // otherwise VERIFIED with a matching (NULL) hold stamp.
    diesel::sql_query(
        "UPDATE harvest_shard_migrations SET legal_hold_verified = FALSE WHERE execution_id = $1",
    )
    .bind::<diesel::sql_types::Uuid, _>(exec_id.as_uuid())
    .execute(&mut source)
    .await
    .expect("simulate a legacy-verified record");

    let cut_over = commit_cutover(&mut source, exec_id, TARGET)
        .await
        .expect("cutover call must not error");
    assert!(
        !cut_over,
        "a record never checked for a hold by this code must not authorize a cutover"
    );
}

// ── Issue #1317: one bad target must not starve the whole resume sweep ──────

#[tokio::test]
async fn a_resume_sweep_finishes_healthy_records_past_one_unreachable_target() {
    // Issue #1317: `resume_incomplete_migrations` checked out its per-record
    // source/target connections with `?`. One record naming an unavailable or
    // unconfigured target shard aborted the whole sweep. That starved a
    // record whose own target is perfectly healthy and sits right behind it.
    let shards = setup_two_shards().await;

    // A record naming a shard this pool has no connection for at all. It is
    // the oldest by `created_at`, so it is the one an unfixed sweep dies on
    // before ever reaching the healthy record below.
    let unreachable_target = ShardId::new(99);
    diesel::sql_query(
        "INSERT INTO harvest_shard_migrations \
             (execution_id, source_shard, target_shard, phase, created_at, updated_at) \
         VALUES ($1, $2, $3, 'PENDING', NOW() - INTERVAL '1 minute', NOW())",
    )
    .bind::<diesel::sql_types::Uuid, _>(Uuid::new_v4())
    .bind::<diesel::sql_types::Integer, _>(SOURCE.as_i32())
    .bind::<diesel::sql_types::Integer, _>(unreachable_target.as_i32())
    .execute(&mut shards.source().await)
    .await
    .expect("seed an unresumable record naming an unreachable target");

    // A real, healthy migration staged and ready to finish.
    let exec_id = quiescent_fixture(&shards, "resume-past-bad-target").await;
    let (mut source, mut target) = (shards.source().await, shards.target().await);
    begin_migration(&mut source, exec_id, SOURCE, TARGET)
        .await
        .expect("begin");
    stage_copy(&mut source, &mut target, exec_id, TARGET)
        .await
        .expect("stage");
    verify_target_copy(&mut source, &mut target, exec_id, &codecs())
        .await
        .expect("verify");
    assert!(
        commit_cutover(&mut source, exec_id, TARGET)
            .await
            .expect("cutover")
    );

    let outcomes = resume_incomplete_migrations(&shards.pool, SOURCE, 100, "tester", &codecs())
        .await
        .expect("the sweep must not fail wholesale on the other record's bad target");

    assert!(
        outcomes
            .iter()
            .any(|o| matches!(o, MigrationOutcome::Migrated { execution_id, .. } if *execution_id == exec_id)),
        "the healthy record must still be finished, got {outcomes:?}"
    );
    assert_eq!(authoritative_shards(&shards, exec_id).await, vec![TARGET]);
}

// ── Issue #1317: reopening a migration must not inherit a stale
// hold-verification marker from a prior settled attempt ─────────────────────

#[tokio::test]
async fn reopening_a_settled_migration_clears_the_stale_hold_marker() {
    // A settled (DONE or ABORTED) row can be reused by a later migration.
    // For example, after A -> B -> A, a second A -> B reuses this row.
    // Suppose `begin_migration`'s reset left `legal_hold_verified` at
    // whatever a PRIOR attempt last set it to. An old-code
    // `verify_target_copy` on the NEW attempt predates this column and never
    // touches it. It could leave a stale `TRUE` in place without having
    // checked anything for this attempt. The cutover guard would then trust
    // a check that never happened. `begin_migration` must clear both
    // hold-verification columns whenever it reopens a row, exactly as it
    // already clears `verified_fingerprint`.
    let shards = setup_two_shards().await;
    let exec_id = quiescent_fixture(&shards, "reopen-clears-hold-marker").await;
    let mut source = shards.source().await;

    // Simulate a settled row left over from a prior attempt that verified a
    // hold, standing in for the general case of a stale prior verification.
    diesel::sql_query(
        "INSERT INTO harvest_shard_migrations \
             (execution_id, source_shard, target_shard, phase, \
              legal_hold_verified, verified_legal_hold_set_at) \
         VALUES ($1, $2, $3, 'DONE', TRUE, NULL)",
    )
    .bind::<diesel::sql_types::Uuid, _>(exec_id.as_uuid())
    .bind::<diesel::sql_types::Integer, _>(SOURCE.as_i32())
    .bind::<diesel::sql_types::Integer, _>(TARGET.as_i32())
    .execute(&mut source)
    .await
    .expect("seed a settled record with a stale hold marker");

    begin_migration(&mut source, exec_id, SOURCE, TARGET)
        .await
        .expect("reopen the settled record");

    let row: HoldMarkerRow = diesel::sql_query(
        "SELECT legal_hold_verified, verified_legal_hold_set_at \
           FROM harvest_shard_migrations WHERE execution_id = $1",
    )
    .bind::<diesel::sql_types::Uuid, _>(exec_id.as_uuid())
    .get_result(&mut source)
    .await
    .expect("load the reopened record");

    assert!(
        !row.legal_hold_verified,
        "reopening a settled migration must clear the stale verification flag"
    );
    assert_eq!(
        row.verified_legal_hold_set_at, None,
        "reopening a settled migration must clear the stale hold stamp"
    );
}

#[derive(diesel::QueryableByName)]
struct HoldMarkerRow {
    #[diesel(sql_type = diesel::sql_types::Bool)]
    legal_hold_verified: bool,
    #[diesel(sql_type = diesel::sql_types::Nullable<diesel::sql_types::Timestamptz>)]
    #[diesel(deserialize_as = autumn_harvest::time::sql::NullableTimestamp)]
    verified_legal_hold_set_at: Option<jiff::Timestamp>,
}

#[tokio::test]
async fn the_reset_trigger_clears_the_stale_hold_marker_even_when_the_caller_does_not() {
    // Issue #1317: `begin_migration`'s explicit reset only fires when the
    // CODE PERFORMING THE REOPEN knows these columns exist. A parent-version
    // process is schema-compatible and can still reopen a row through its
    // OWN, older `ON CONFLICT` update, one that never mentions
    // `legal_hold_verified`/`verified_legal_hold_set_at` at all. The
    // application-level reset in `begin_migration` cannot protect against a
    // caller that predates it. Only a trigger on the phase transition itself
    // is independent of which binary performed the reopen.
    //
    // Prove that independence directly. Reopen the row with a raw UPDATE
    // shaped exactly like the OLD `begin_migration`: the phase transition
    // alone, with no mention of either hold column. Require the columns to
    // clear anyway.
    let shards = setup_two_shards().await;
    let exec_id = quiescent_fixture(&shards, "old-code-reopen-clears-hold-marker").await;
    let mut source = shards.source().await;

    diesel::sql_query(
        "INSERT INTO harvest_shard_migrations \
             (execution_id, source_shard, target_shard, phase, \
              legal_hold_verified, verified_legal_hold_set_at) \
         VALUES ($1, $2, $3, 'DONE', TRUE, NULL)",
    )
    .bind::<diesel::sql_types::Uuid, _>(exec_id.as_uuid())
    .bind::<diesel::sql_types::Integer, _>(SOURCE.as_i32())
    .bind::<diesel::sql_types::Integer, _>(TARGET.as_i32())
    .execute(&mut source)
    .await
    .expect("seed a settled record with a stale hold marker");

    // Exactly the pre-#1317 `begin_migration` UPDATE: phase and the
    // pre-existing verification fields, nothing naming either hold column.
    diesel::sql_query(
        "UPDATE harvest_shard_migrations \
            SET phase = 'PENDING', target_shard = $2, source_shard = $3, \
                verified_fingerprint = NULL, abort_reason = NULL, \
                attempts = 0, last_error = NULL, updated_at = NOW() \
          WHERE execution_id = $1 AND phase IN ('DONE', 'ABORTED')",
    )
    .bind::<diesel::sql_types::Uuid, _>(exec_id.as_uuid())
    .bind::<diesel::sql_types::Integer, _>(SOURCE.as_i32())
    .bind::<diesel::sql_types::Integer, _>(TARGET.as_i32())
    .execute(&mut source)
    .await
    .expect("reopen with an old-shaped UPDATE that never names either hold column");

    let row: HoldMarkerRow = diesel::sql_query(
        "SELECT legal_hold_verified, verified_legal_hold_set_at \
           FROM harvest_shard_migrations WHERE execution_id = $1",
    )
    .bind::<diesel::sql_types::Uuid, _>(exec_id.as_uuid())
    .get_result(&mut source)
    .await
    .expect("load the reopened record");

    assert!(
        !row.legal_hold_verified,
        "the trigger must clear the stale verification flag even when the \
         reopening UPDATE never names it"
    );
    assert_eq!(
        row.verified_legal_hold_set_at, None,
        "the trigger must clear the stale hold stamp even when the \
         reopening UPDATE never names it"
    );
}

#[tokio::test]
async fn a_declined_cutover_reports_legal_hold_drift_not_a_wake() {
    // Issue #1317: `commit_cutover` returning `false` also covers a hold
    // change since verification. Both drivers reported every decline as
    // "the execution woke up". That conceals the actual compliance-relevant
    // change from the operator and the audit log. A decline caused by hold
    // drift must say so.
    let shards = setup_two_shards().await;
    let exec_id = quiescent_fixture(&shards, "decline-reports-hold-drift").await;
    let (mut source, mut target) = (shards.source().await, shards.target().await);

    begin_migration(&mut source, exec_id, SOURCE, TARGET)
        .await
        .expect("begin");
    stage_copy(&mut source, &mut target, exec_id, TARGET)
        .await
        .expect("stage");
    verify_target_copy(&mut source, &mut target, exec_id, &codecs())
        .await
        .expect("verify");

    autumn_harvest::set_legal_hold(
        &mut source,
        exec_id,
        "placed after verification",
        None,
        "compliance-bot",
        Timestamp::now(),
    )
    .await
    .expect("place a hold after the copy was verified");

    let outcomes = resume_incomplete_migrations(&shards.pool, SOURCE, 10, "tester", &codecs())
        .await
        .expect("resume");

    let reason = outcomes
        .iter()
        .find_map(|o| match o {
            MigrationOutcome::Aborted {
                execution_id,
                reason,
            } if *execution_id == exec_id => Some(reason.as_str()),
            _ => None,
        })
        .unwrap_or_else(|| panic!("expected an Aborted outcome for {exec_id}, got {outcomes:?}"));

    assert!(
        reason.contains("legal hold"),
        "a hold-drift decline must name the hold, not a wake; got: {reason}"
    );
    assert!(
        !reason.contains("woke") && !reason.contains("quiescent"),
        "a hold-drift decline must not also claim a wake happened; got: {reason}"
    );
}

// ── Issue #1405: legal-hold writes vs a mid-flight seal ─────────────────────
//
// `set_legal_hold`/`release_legal_hold` take a `FOR UPDATE` lock, then write
// unconditionally. A caller resolves its connection to the execution's shard
// once, before that lock is requested (`db_conn_for_execution`, at the top of
// the API handler). A concurrent cutover can seal the row in the window
// between that resolution and the lock grant. The lock still succeeds -- a
// sealed row is an ordinary row to `SELECT ... FOR UPDATE`. The write used to
// land on the forwarding tombstone while the API reported success.

#[tokio::test]
async fn set_legal_hold_refuses_a_row_sealed_after_it_resolved_but_before_its_lock_was_granted() {
    let shards = setup_two_shards().await;
    let exec_id = quiescent_fixture(&shards, "hold-vs-seal-race").await;
    let (mut source, mut target) = (shards.source().await, shards.target().await);

    begin_migration(&mut source, exec_id, SOURCE, TARGET)
        .await
        .expect("begin");
    stage_copy(&mut source, &mut target, exec_id, TARGET)
        .await
        .expect("stage");
    verify_target_copy(&mut source, &mut target, exec_id, &codecs())
        .await
        .expect("verify");

    // Lock the row so a concurrent cutover queues behind it. Release it only
    // after the caller's connection below has resolved -- this reproduces the
    // exact ordering the bug needs: resolve, THEN seal, THEN lock.
    let mut holder = shards.source().await;
    let (lock_held_tx, lock_held_rx) = tokio::sync::oneshot::channel();
    let (release_lock_tx, release_lock_rx) = tokio::sync::oneshot::channel();
    let holder_task = tokio::spawn(async move {
        Box::pin(holder.transaction::<(), HarvestError, _>(async |conn| {
            diesel::sql_query(
                "SELECT id FROM harvest_workflow_executions WHERE id = $1 FOR UPDATE",
            )
            .bind::<diesel::sql_types::Uuid, _>(exec_id.as_uuid())
            .execute(&mut *conn)
            .await?;
            let _ = lock_held_tx.send(());
            let _ = release_lock_rx.await;
            Ok(())
        }))
        .await
        .expect("holder transaction");
    });
    lock_held_rx.await.expect("lock-held signal");

    // The caller's own connection resolves NOW, while the row is still
    // RUNNING and unsealed -- exactly `db_conn_for_execution`'s one-time,
    // pre-lock resolution.
    let (mut caller_conn, _) = conn_for_execution_forwarded_with_shard(&shards.pool, exec_id)
        .await
        .expect("resolve before the seal");

    // Cutover queues behind the held lock, then seals the row once it is
    // released below.
    let mut cutover_conn = shards.source().await;
    let cutover_task =
        tokio::spawn(async move { commit_cutover(&mut cutover_conn, exec_id, TARGET).await });
    // Give the cutover attempt time to queue behind the held lock before
    // releasing it, so the ordering does not depend on scheduler luck.
    tokio::time::sleep(std::time::Duration::from_millis(50)).await;
    let _ = release_lock_tx.send(());
    holder_task.await.expect("holder task");
    assert!(
        cutover_task.await.expect("cutover task").expect("cutover"),
        "cutover must seal the source"
    );

    // The caller's pre-resolved connection now locks and writes onto a row
    // that was sealed after it resolved.
    let result = autumn_harvest::set_legal_hold(
        &mut caller_conn,
        exec_id,
        "queued behind cutover",
        None,
        "compliance-bot",
        Timestamp::now(),
    )
    .await;

    match result {
        Err(HarvestError::ShardUnavailable { shard_id, reason }) => {
            assert_eq!(
                shard_id,
                TARGET.as_i32(),
                "the refusal must name the shard the row now forwards to"
            );
            assert!(
                reason.contains(&TARGET.as_i32().to_string()),
                "the refusal reason must name the live shard; got: {reason}"
            );
        }
        other => panic!("expected a ShardUnavailable naming the live shard, got {other:?}"),
    }
    assert_eq!(
        legal_hold_set_at_of(&mut source, exec_id).await,
        None,
        "the hold must not land on the sealed tombstone"
    );
    assert_eq!(
        legal_hold_reason_of(&mut source, exec_id).await,
        None,
        "no reason must land on the sealed tombstone either"
    );
}

#[tokio::test]
async fn release_legal_hold_refuses_a_sealed_row_instead_of_clearing_it() {
    let shards = setup_two_shards().await;
    let exec_id = quiescent_fixture(&shards, "hold-vs-seal-release").await;

    autumn_harvest::set_legal_hold(
        &mut shards.source().await,
        exec_id,
        "under review",
        None,
        "compliance-bot",
        Timestamp::now(),
    )
    .await
    .expect("place a hold before migrating");

    migrate_execution(&shards.pool, exec_id, SOURCE, TARGET, &codecs())
        .await
        .expect("migration must succeed");

    let mut source = shards.source().await;
    let result = autumn_harvest::release_legal_hold(&mut source, exec_id, Timestamp::now()).await;

    match result {
        Err(HarvestError::ShardUnavailable { shard_id, reason }) => {
            assert_eq!(shard_id, TARGET.as_i32());
            assert!(
                reason.contains(&TARGET.as_i32().to_string()),
                "the refusal reason must name the live shard; got: {reason}"
            );
        }
        other => panic!("expected a ShardUnavailable naming the live shard, got {other:?}"),
    }
    assert!(
        legal_hold_set_at_of(&mut source, exec_id).await.is_some(),
        "a refused release must not clear the sealed tombstone's own hold columns"
    );
    assert_eq!(
        legal_hold_reason_of(&mut source, exec_id).await.as_deref(),
        Some("under review"),
        "a refused release must not clear the sealed tombstone's reason either"
    );
}

#[tokio::test]
async fn set_legal_hold_forwarded_lands_the_hold_on_the_live_copy_after_a_cutover() {
    let shards = setup_two_shards().await;
    let exec_id = quiescent_fixture(&shards, "hold-forwarded-set").await;

    migrate_execution(&shards.pool, exec_id, SOURCE, TARGET, &codecs())
        .await
        .expect("migration must succeed");

    let (outcome, shard) = set_legal_hold_forwarded(
        &shards.pool,
        exec_id,
        "compliance review",
        None,
        "compliance-bot",
        Timestamp::now(),
    )
    .await
    .expect("the forwarded write must follow the seal to the live copy");
    assert!(outcome.newly_held);
    assert_eq!(shard, TARGET, "must report the shard the write landed on");

    assert!(
        legal_hold_set_at_of(&mut shards.target().await, exec_id)
            .await
            .is_some(),
        "the live copy on the target must carry the hold"
    );
    assert_eq!(
        legal_hold_set_at_of(&mut shards.source().await, exec_id).await,
        None,
        "the sealed source must be left untouched"
    );
}

#[tokio::test]
async fn release_legal_hold_forwarded_clears_the_hold_on_the_live_copy_after_a_cutover() {
    let shards = setup_two_shards().await;
    let exec_id = quiescent_fixture(&shards, "hold-forwarded-release").await;

    autumn_harvest::set_legal_hold(
        &mut shards.source().await,
        exec_id,
        "under review",
        None,
        "compliance-bot",
        Timestamp::now(),
    )
    .await
    .expect("place a hold before migrating");

    migrate_execution(&shards.pool, exec_id, SOURCE, TARGET, &codecs())
        .await
        .expect("migration must succeed");

    let (outcome, shard) = release_legal_hold_forwarded(&shards.pool, exec_id, Timestamp::now())
        .await
        .expect("the forwarded release must follow the seal to the live copy");
    assert!(outcome.released);
    assert_eq!(shard, TARGET, "must report the shard the release landed on");

    assert_eq!(
        legal_hold_set_at_of(&mut shards.target().await, exec_id).await,
        None,
        "the live copy on the target must no longer carry the hold"
    );
    assert!(
        legal_hold_set_at_of(&mut shards.source().await, exec_id)
            .await
            .is_some(),
        "the sealed source's own columns are untouched by a forwarded release"
    );
}

/// Lock the row so a concurrent cutover queues behind it, spawn `cutover`
/// (which also queues), release the lock, and confirm the cutover sealed
/// the row. Then return the write task `spawn_after_cutover_queued`
/// spawned -- the shared setup half of the two tests below.
///
/// `cutover` is spawned strictly before `spawn_after_cutover_queued` runs.
/// A lock waiter its returned task starts therefore queues behind cutover,
/// and is granted the row only once the seal has already committed.
/// Returning the caller's `JoinHandle` (rather than awaiting it here) lets
/// the caller unwrap its own result with its own error message.
async fn seal_mid_flight<F, T>(
    shards: &TwoShards,
    exec_id: ExecutionId,
    spawn_after_cutover_queued: F,
) -> tokio::task::JoinHandle<T>
where
    F: FnOnce() -> tokio::task::JoinHandle<T>,
{
    let mut holder = shards.source().await;
    let (lock_held_tx, lock_held_rx) = tokio::sync::oneshot::channel();
    let (release_lock_tx, release_lock_rx) = tokio::sync::oneshot::channel();
    let holder_task = tokio::spawn(async move {
        Box::pin(holder.transaction::<(), HarvestError, _>(async |conn| {
            diesel::sql_query(
                "SELECT id FROM harvest_workflow_executions WHERE id = $1 FOR UPDATE",
            )
            .bind::<diesel::sql_types::Uuid, _>(exec_id.as_uuid())
            .execute(&mut *conn)
            .await?;
            let _ = lock_held_tx.send(());
            let _ = release_lock_rx.await;
            Ok(())
        }))
        .await
        .expect("holder transaction");
    });
    lock_held_rx.await.expect("lock-held signal");

    let mut cutover_conn = shards.source().await;
    let cutover_task =
        tokio::spawn(async move { commit_cutover(&mut cutover_conn, exec_id, TARGET).await });
    // Give the cutover attempt time to queue behind the held lock before the
    // caller's own lock waiter starts, so cutover is granted the row first.
    tokio::time::sleep(std::time::Duration::from_millis(50)).await;

    let write_task = spawn_after_cutover_queued();
    // Give the caller's lock waiter time to queue behind cutover before the
    // lock is released, so ordering does not depend on scheduler luck.
    tokio::time::sleep(std::time::Duration::from_millis(50)).await;

    let _ = release_lock_tx.send(());
    holder_task.await.expect("holder task");
    assert!(
        cutover_task.await.expect("cutover task").expect("cutover"),
        "cutover must seal the source"
    );
    write_task
}

#[tokio::test]
async fn set_legal_hold_forwarded_recovers_from_a_seal_mid_flight() {
    // Issue #1405 follow-up review. The four tests above prove the core
    // refusal. They also prove the forwarded wrapper works when called
    // AFTER a migration has already settled. Neither exercises the
    // wrapper's own retry loop actually catching a refusal and looping.
    // This test does:
    // the wrapper's first resolution happens before the seal, its first
    // `FOR UPDATE` is granted after it, and it must recover on its own.
    let shards = setup_two_shards().await;
    let exec_id = quiescent_fixture(&shards, "hold-forwarded-recovers-set").await;
    let (mut source, mut target) = (shards.source().await, shards.target().await);

    begin_migration(&mut source, exec_id, SOURCE, TARGET)
        .await
        .expect("begin");
    stage_copy(&mut source, &mut target, exec_id, TARGET)
        .await
        .expect("stage");
    verify_target_copy(&mut source, &mut target, exec_id, &codecs())
        .await
        .expect("verify");

    let pool = shards.pool.clone();
    // The wrapper's own resolution races no lock (a plain read); only its
    // `FOR UPDATE` must queue behind cutover. Spawning it here, after
    // cutover has already queued, is what proves that ordering.
    let write_task = seal_mid_flight(&shards, exec_id, || {
        tokio::spawn(async move {
            set_legal_hold_forwarded(
                &pool,
                exec_id,
                "recovers from a mid-flight seal",
                None,
                "compliance-bot",
                Timestamp::now(),
            )
            .await
        })
    })
    .await;

    let (outcome, shard) = write_task
        .await
        .expect("write task")
        .expect("the wrapper must recover from the mid-flight seal on its own");
    assert!(outcome.newly_held);
    assert_eq!(shard, TARGET, "must land on the shard it retried onto");
    assert!(
        legal_hold_set_at_of(&mut shards.target().await, exec_id)
            .await
            .is_some(),
        "the retried write must reach the live copy"
    );
}

#[tokio::test]
async fn release_legal_hold_forwarded_recovers_from_a_seal_mid_flight() {
    // Symmetric to `set_legal_hold_forwarded_recovers_from_a_seal_mid_flight`.
    let shards = setup_two_shards().await;
    let exec_id = quiescent_fixture(&shards, "hold-forwarded-recovers-release").await;

    autumn_harvest::set_legal_hold(
        &mut shards.source().await,
        exec_id,
        "under review",
        None,
        "compliance-bot",
        Timestamp::now(),
    )
    .await
    .expect("place a hold before staging");

    let (mut source, mut target) = (shards.source().await, shards.target().await);
    begin_migration(&mut source, exec_id, SOURCE, TARGET)
        .await
        .expect("begin");
    stage_copy(&mut source, &mut target, exec_id, TARGET)
        .await
        .expect("stage");
    verify_target_copy(&mut source, &mut target, exec_id, &codecs())
        .await
        .expect("verify");

    let pool = shards.pool.clone();
    let write_task = seal_mid_flight(&shards, exec_id, || {
        tokio::spawn(
            async move { release_legal_hold_forwarded(&pool, exec_id, Timestamp::now()).await },
        )
    })
    .await;

    let (outcome, shard) = write_task
        .await
        .expect("write task")
        .expect("the wrapper must recover from the mid-flight seal on its own");
    assert!(outcome.released);
    assert_eq!(shard, TARGET, "must land on the shard it retried onto");
    assert_eq!(
        legal_hold_set_at_of(&mut shards.target().await, exec_id).await,
        None,
        "the retried release must reach the live copy"
    );
}

// ── Issue #1324 ─────────────────────────────────────────────────────────────
//
// `resolve_delivery_route` reads the caller's actual shard off the held
// connection (`caller_shard`, the issue #964 fix). The final same-pool
// decision must use that value. Instead it re-derived the caller's pool
// from `caller_exec_id`'s ENCODED shard, which names where the run
// STARTED, not where it now lives. The routing then misjudged a caller
// rebalanced onto its target's own shard as cross-shard. The delivery
// reached for a second connection from the pool this transaction already
// holds one from.

#[tokio::test]
async fn a_rebalanced_caller_self_shard_cancel_reuses_the_held_connection() {
    // TARGET holds exactly one connection for the whole test. A routing
    // decision that reaches for a second one there cannot get it in time.
    let (source_url, _source_container) = setup_isolated_db().await;
    let (target_url, _target_container) = setup_isolated_db().await;
    let pools = [
        (SOURCE, build_pool(&source_url)),
        (TARGET, build_pool_capacity_one(&target_url)),
    ]
    .into_iter()
    .collect();
    let sharded_pool = ShardedDbPool::from_map(pools, SOURCE);
    let target_pool = sharded_pool
        .exact_pool_for(TARGET)
        .expect("TARGET pool is configured")
        .clone();

    let mut conn = target_pool
        .get()
        .await
        .expect("check out the pool's only connection");

    // The caller id still encodes SOURCE. An id is never re-minted. But the
    // row lives on TARGET, exactly what a completed migration leaves behind
    // (issue #964).
    let caller_id = ExecutionId::new_for_shard(SOURCE);
    insert_execution_with_id(&mut conn, "caller_flow", "1324-caller", caller_id, TARGET).await;
    append_history(&mut conn, caller_id, &[started(json!({}))]).await;

    // The cancel target also lives on TARGET, so the correct route is
    // `Caller`: deliver on `conn` itself, and never acquire a second one.
    let target_id = ExecutionId::new_for_shard(TARGET);
    insert_execution_with_id(&mut conn, "target_flow", "1324-target", target_id, TARGET).await;
    append_history(&mut conn, target_id, &[started(json!({}))]).await;

    let cancel_id = autumn_harvest::types::ExternalCancelId::new();
    append_more(
        &mut conn,
        caller_id,
        &[WorkflowEvent::ExternalCancelRequested {
            cancel_id,
            target: autumn_harvest::types::ExternalTarget::ExecutionId(target_id),
        }],
    )
    .await;

    // The peer-acquisition bound (issue #1146) turns a wrongly-classified
    // cross-shard delivery into a short, bounded skip, not a true hang.
    // This wrapper only guards against a regression to an unbounded wait.
    let result = tokio::time::timeout(
        std::time::Duration::from_secs(10),
        autumn_harvest::timeout::enforce_external_cancels_outbox(
            &mut conn,
            &autumn_harvest::telemetry::NoOpMetrics,
            std::time::Duration::from_secs(60),
            &Some(sharded_pool),
            &[TARGET],
            &codecs(),
        ),
    )
    .await;

    let processed = result
        .expect("must not stall: the caller's current shard, not its id's encoded origin, decides whether delivery reuses `conn`")
        .expect("cancel outbox sweep must succeed");
    assert_eq!(
        processed, 1,
        "the same-shard cancel-by-id delivery must be processed in this sweep"
    );
    assert_eq!(
        state_of(&mut conn, target_id).await.as_deref(),
        Some("CANCELLED"),
        "the target must actually be cancelled, not merely left un-stalled"
    );
}

// The same bug pattern lived one step further down the same sweep, and a
// third instance lived under both: the residence lookup itself.
//
// After a cancel commits, `enforce_external_cancels_outbox` checks the
// target for unfinished update handlers. That check must run on `conn`
// when the target shares its pool. It compared pools with
// `exact_pool_for_execution`, the same stale, bits-based lookup
// `resolve_delivery_route` used.
//
// Finding the target's residence in the first place, for a REAL
// migration, needs `resolve_execution_shard`'s own hop-walk. That walk
// checked out a connection on the destination shard with no bound at all,
// and no awareness that `conn` might already be it. Under pool-size-1
// that is a true, indefinite hang, not the bounded skip
// `resolve_delivery_route`'s copy of the bug produced.

struct UnfinishedHandlerSpy {
    calls: std::sync::Mutex<Vec<(String, u64)>>,
}

impl autumn_harvest::telemetry::MetricsRecorder for UnfinishedHandlerSpy {
    fn record_workflow_unfinished_handlers(&self, workflow_name: &str, _kind: &str, count: u64) {
        self.calls
            .lock()
            .unwrap()
            .push((workflow_name.to_string(), count));
    }
}

#[tokio::test]
async fn a_migrated_cancel_target_s_unfinished_handler_check_reuses_the_held_connection() {
    let (source_url, _source_container) = setup_isolated_db().await;
    let (target_url, _target_container) = setup_isolated_db().await;
    let pools = [
        (SOURCE, build_pool(&source_url)),
        (TARGET, build_pool_capacity_one(&target_url)),
    ]
    .into_iter()
    .collect();
    let sharded_pool = ShardedDbPool::from_map(pools, SOURCE);

    // The cancel target starts on SOURCE, with an update handler its history
    // never resolves, then migrates to TARGET. Its id still encodes SOURCE
    // -- ids are never re-minted -- but the row now lives on TARGET.
    let mut source = connect(&source_url).await;
    let target_id = insert_execution(&mut source, "1324b_target_flow", "1324b-target").await;
    let update_id = autumn_harvest::types::UpdateId::new();
    append_history(
        &mut source,
        target_id,
        &[
            started(json!({})),
            WorkflowEvent::TimerStarted {
                timer_id: autumn_harvest::types::TimerId::new("wake"),
                duration_secs: 604_800,
            },
            WorkflowEvent::UpdateAdmitted {
                update_id,
                name: "approve".to_string(),
                input: Value::Null,
                timestamp: Timestamp::now(),
            },
        ],
    )
    .await;
    park_on_timer(&mut source, target_id).await;
    drop(source);

    migrate_execution(&sharded_pool, target_id, SOURCE, TARGET, &codecs())
        .await
        .expect("migrate");

    let target_pool = sharded_pool
        .exact_pool_for(TARGET)
        .expect("TARGET pool is configured")
        .clone();

    // The caller lives on TARGET from the start. This regression is about
    // the TARGET's residence, not the caller's -- the first test above
    // already covers that.
    let caller_id = ExecutionId::new_for_shard(TARGET);
    {
        let mut prep = target_pool.get().await.expect("temporary setup connection");
        insert_execution_with_id(
            &mut prep,
            "1324b_caller_flow",
            "1324b-caller",
            caller_id,
            TARGET,
        )
        .await;
        append_history(&mut prep, caller_id, &[started(json!({}))]).await;
    }

    let mut conn = target_pool
        .get()
        .await
        .expect("check out the pool's only connection");

    let cancel_id = autumn_harvest::types::ExternalCancelId::new();
    append_more(
        &mut conn,
        caller_id,
        &[WorkflowEvent::ExternalCancelRequested {
            cancel_id,
            target: autumn_harvest::types::ExternalTarget::ExecutionId(target_id),
        }],
    )
    .await;

    let spy = UnfinishedHandlerSpy {
        calls: std::sync::Mutex::new(Vec::new()),
    };
    let result = tokio::time::timeout(
        std::time::Duration::from_secs(10),
        autumn_harvest::timeout::enforce_external_cancels_outbox(
            &mut conn,
            &spy,
            std::time::Duration::from_secs(60),
            &Some(sharded_pool),
            &[TARGET],
            &codecs(),
        ),
    )
    .await;

    let processed = result
        .expect("must not hang: neither the residence lookup nor the handler check may reach for a second connection this pool cannot hand out")
        .expect("cancel outbox sweep must succeed");
    assert_eq!(processed, 1, "the migrated-target cancel must be processed");
    assert_eq!(
        state_of(&mut conn, target_id).await.as_deref(),
        Some("CANCELLED")
    );

    let calls = spy.calls.lock().unwrap().clone();
    assert_eq!(
        calls,
        vec![("1324b_target_flow".to_string(), 1)],
        "the unfinished-handler check must run and find the pending update; got: {calls:?}"
    );
}

// `resolve_execution_shard_holding` itself (issue #1324): a forwarded hop
// must fail closed when its named shard has no pool here. Checking
// `on_held` with `pool_for` instead of `exact_pool_for` lets that hop
// alias onto the default shard's pool by coincidence. The default may
// also be the held shard. The hop then reads on `conn` -- a database the
// execution has no row on at all. It finds nothing, and reports the
// unconfigured hop resolved instead of unreachable.
#[tokio::test]
async fn a_forward_to_an_unconfigured_shard_fails_closed_not_via_the_held_pools_default() {
    let shards = setup_two_shards().await;
    // TARGET is both the held shard and the pool's default -- the exact
    // condition that makes the fallback alias an unconfigured hop onto it.
    let pool = ShardedDbPool::from_map(
        [
            (SOURCE, build_pool(&shards.source_url)),
            (TARGET, build_pool(&shards.target_url)),
        ]
        .into_iter()
        .collect(),
        TARGET,
    );

    let mut source = shards.source().await;
    let exec_id = insert_execution(&mut source, "1324c_flow", "1324c-fwd").await;
    diesel::sql_query("UPDATE harvest_workflow_executions SET migrated_to_shard = 2 WHERE id = $1")
        .bind::<diesel::sql_types::Uuid, _>(exec_id.as_uuid())
        .execute(&mut source)
        .await
        .expect("fabricate a forward to an unconfigured shard");
    drop(source);

    let mut held_conn = shards.target().await;
    let err = autumn_harvest::shard_rebalance::resolve_execution_shard_holding(
        &mut held_conn,
        &pool,
        exec_id,
        TARGET,
    )
    .await
    .expect_err(
        "an unconfigured forwarded hop must fail closed, not resolve through the held pool's default fallback",
    );

    assert!(
        matches!(err, HarvestError::ShardUnavailable { shard_id: 2, .. }),
        "expected ShardUnavailable naming the unconfigured shard 2, got {err:?}"
    );
}

// ── Issue #1596 review (comment 4052029175): follow forwarding pointers for
// retry successors ──────────────────────────────────────────────────────────

/// A workflow-level retry successor (issue #523) is minted on its
/// predecessor's shard. Nothing stops it from being rebalanced away
/// afterwards. Before this fix, `walk_retry_chain` read every hop on the
/// single connection resolved for the ORIGINAL (predecessor) execution id.
///
/// A successor migrated to another shard therefore surfaced, on that
/// connection, as the origin-side `MIGRATED` stub the migration leaves
/// behind. That stub is not `FAILED`, so the walk stopped right there and
/// reported the stub as the live attempt. This pins the fix: residence is
/// re-resolved at each hop, so the walker follows the successor to its
/// real, live shard.
#[tokio::test]
async fn a_retry_successor_migrated_to_another_shard_still_resolves_to_its_live_state() {
    let shards = setup_two_shards().await;

    // The predecessor: started, then sealed FAILED with a scheduled retry --
    // exactly the shape `update_workflow_execution_failed` leaves behind.
    let mut source = shards.source().await;
    let predecessor = insert_execution(&mut source, "entity_flow", "retry-then-migrate").await;
    append_history(&mut source, predecessor, &[started(json!({"seed": 1}))]).await;
    diesel::sql_query(
        "UPDATE harvest_workflow_executions SET state = 'FAILED', completed_at = now() \
          WHERE id = $1",
    )
    .bind::<diesel::sql_types::Uuid, _>(predecessor.as_uuid())
    .execute(&mut source)
    .await
    .expect("seal the predecessor FAILED");

    // The retry successor: minted on the predecessor's own shard, and
    // linked via `retry_of_exec_id`. That link is precisely what the same
    // transaction that seals a predecessor FAILED also does.
    //
    // A distinct `workflow_id` sidesteps the active-uniqueness partial index
    // entirely. A real retry reuses the predecessor's own key, but
    // `walk_retry_chain` only ever follows `retry_of_exec_id`. It never
    // compares `workflow_id`, so this is not a gap in what the test proves.
    let successor = insert_execution_with_id(
        &mut source,
        "entity_flow",
        "retry-then-migrate-successor",
        ExecutionId::new_for_shard(SOURCE),
        SOURCE,
    )
    .await;
    diesel::sql_query("UPDATE harvest_workflow_executions SET retry_of_exec_id = $1 WHERE id = $2")
        .bind::<diesel::sql_types::Uuid, _>(predecessor.as_uuid())
        .bind::<diesel::sql_types::Uuid, _>(successor.as_uuid())
        .execute(&mut source)
        .await
        .expect("link the successor to its predecessor");
    append_history(
        &mut source,
        successor,
        &[
            started(json!({"seed": 1})),
            WorkflowEvent::TimerStarted {
                timer_id: autumn_harvest::types::TimerId::new("wake"),
                duration_secs: 604_800,
            },
        ],
    )
    .await;
    park_on_timer(&mut source, successor).await;
    drop(source);

    // Rebalance the successor -- and ONLY the successor -- onto TARGET. The
    // predecessor's own row never moves.
    let outcome = migrate_execution(&shards.pool, successor, SOURCE, TARGET, &codecs())
        .await
        .expect("the successor's migration must not error");
    assert!(
        matches!(outcome, MigrationOutcome::Migrated { .. }),
        "expected the successor's migration to complete, got {outcome:?}"
    );

    // The origin-side stub the migration leaves behind: `MIGRATED`, not
    // `FAILED`. This is the row the pre-fix walk stopped at and returned.
    let mut source = shards.source().await;
    assert_eq!(
        state_of(&mut source, successor).await.as_deref(),
        Some("MIGRATED"),
        "the successor's origin-side row must be sealed MIGRATED, not deleted or FAILED"
    );
    drop(source);

    // Resolve the predecessor's OWN residence only -- exactly what
    // `WorkflowHandle::load_effective_execution` does: a connection resolved
    // for `exec_id` alone, with no foreknowledge that a later hop moved.
    let (mut conn, shard) = conn_for_execution_forwarded_with_shard(&shards.pool, predecessor)
        .await
        .expect("resolve the predecessor's own residence");
    assert_eq!(shard, SOURCE, "the predecessor itself was never migrated");

    let (resolved, resolved_shard) = autumn_harvest::execution::resolve_live_attempt(
        &mut conn,
        &shards.pool,
        shard,
        predecessor,
    )
    .await
    .expect("resolving the live attempt must follow the successor to its live shard");

    assert_eq!(
        resolved.id,
        successor.as_uuid(),
        "the live attempt must be the retry successor, not the sealed predecessor"
    );
    assert_eq!(
        resolved.state, "RUNNING",
        "the resolved row must be the successor's REAL state on its live shard \
         (TARGET), not the stale MIGRATED stub left behind on the origin (SOURCE)"
    );
    assert_eq!(
        resolved_shard, TARGET,
        "resolve_live_attempt must also report WHERE the live attempt lives \
         (issue #1596 follow-up review, comment 4052389744), not just its row"
    );

    // The id-only and full-chain variants built on the same walker must agree.
    let (mut id_conn, id_shard) =
        conn_for_execution_forwarded_with_shard(&shards.pool, predecessor)
            .await
            .expect("resolve the predecessor's own residence");
    let (resolved_id, resolved_id_shard) = autumn_harvest::execution::resolve_live_attempt_id(
        &mut id_conn,
        &shards.pool,
        id_shard,
        predecessor,
    )
    .await
    .expect("resolve_live_attempt_id must also follow the successor across shards");
    assert_eq!(resolved_id.as_uuid(), successor.as_uuid());
    assert_eq!(resolved_id_shard, TARGET);

    let (mut chain_conn, chain_shard) =
        conn_for_execution_forwarded_with_shard(&shards.pool, predecessor)
            .await
            .expect("resolve the predecessor's own residence");
    let chain = autumn_harvest::execution::retry_chain_ids(
        &mut chain_conn,
        &shards.pool,
        chain_shard,
        predecessor,
    )
    .await
    .expect("retry_chain_ids must also follow the successor across shards");
    assert_eq!(
        chain,
        vec![(predecessor, SOURCE), (successor, TARGET)],
        "the chain must list the predecessor then the migrated successor, in \
         order, each paired with the shard IT actually lives on"
    );
}

/// Reduces, but cannot by itself eliminate, a pre-existing race on
/// `GLOBAL_SHARDED_POOL` shared by this file's roughly 180 tests.
///
/// `ShardedDbPool::from_map` installs its result into that process global as
/// a side effect, and almost every test in this file calls it. That churn is
/// harmless to a test that only ever reads its OWN `pool` value back through
/// an explicit parameter. It is not harmless to a test that calls a
/// `_best_effort` entry point, such as `cancel_live_attempt` or
/// `send_signal_to_live_attempt`. Those read the global directly, with no
/// parameter of their own to shield them. An unrelated concurrently running
/// test can install a DIFFERENT pool in the middle of such a call. That
/// other pool points at different databases, producing a spurious
/// `NotFound` instead of the outcome under test.
///
/// This lock only serializes the handful of tests below against EACH OTHER.
/// It cannot protect them from the other ~180, which do not take it. A
/// complete fix needs every test in the file to cooperate. That is out of
/// scope here. This narrows the window for the tests this change adds,
/// matching the exposure the file's two pre-existing `_best_effort` tests
/// already carried before this change.
///
/// Issue #1839 adds a test that runs a whole worker. A running worker
/// replaces the global pool, so that test and the two `_best_effort` tests
/// take this lock too.
///
/// A `tokio::sync::Mutex` is used, not `std::sync::Mutex`. The guard is held
/// across the awaits between installing the pool and finishing the
/// assertions that depend on it.
static GLOBAL_SHARDED_POOL_TEST_LOCK: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());

/// Issue #1596 follow-up review (comment 4052389744): resolving a migrated
/// hop correctly is not enough on its own. `resolve_live_attempt`, and the
/// best-effort resolvers `cancel_live_attempt` etc. build on, read the
/// successor's row through a connection this walk itself checks out
/// internally. Returning only the row leaves the CALLER still holding its
/// original connection. Before this fix, a mutating follow-up such as
/// `cancel_live_attempt` re-resolved the same correct id, then ran the
/// actual cancel through that stale original connection. That connection
/// still pointed at the successor's origin-side `MIGRATED` seal, not its
/// live copy. This pins the fix for the write path: the cancel must
/// actually land on the live copy on its real (migrated-to) shard.
///
/// Gated on `GLOBAL_SHARDED_POOL_TEST_LOCK` since issue #1839. A running
/// worker replaces the global pool, and a test in this file now runs one.
#[tokio::test]
async fn a_cancel_against_a_migrated_retry_successor_reaches_its_live_shard() {
    let _global_pool_guard = GLOBAL_SHARDED_POOL_TEST_LOCK.lock().await;
    let shards = setup_two_shards().await;

    let mut source = shards.source().await;
    let predecessor = insert_execution(&mut source, "entity_flow", "cancel-then-migrate").await;
    append_history(&mut source, predecessor, &[started(json!({"seed": 1}))]).await;
    diesel::sql_query(
        "UPDATE harvest_workflow_executions SET state = 'FAILED', completed_at = now() \
          WHERE id = $1",
    )
    .bind::<diesel::sql_types::Uuid, _>(predecessor.as_uuid())
    .execute(&mut source)
    .await
    .expect("seal the predecessor FAILED");

    // Distinct `workflow_id` sidesteps the active-uniqueness partial index
    // (see the read-path test above for why that is not a gap here either).
    let successor = insert_execution_with_id(
        &mut source,
        "entity_flow",
        "cancel-then-migrate-successor",
        ExecutionId::new_for_shard(SOURCE),
        SOURCE,
    )
    .await;
    diesel::sql_query("UPDATE harvest_workflow_executions SET retry_of_exec_id = $1 WHERE id = $2")
        .bind::<diesel::sql_types::Uuid, _>(predecessor.as_uuid())
        .bind::<diesel::sql_types::Uuid, _>(successor.as_uuid())
        .execute(&mut source)
        .await
        .expect("link the successor to its predecessor");
    append_history(
        &mut source,
        successor,
        &[
            started(json!({"seed": 1})),
            WorkflowEvent::TimerStarted {
                timer_id: autumn_harvest::types::TimerId::new("wake"),
                duration_secs: 604_800,
            },
        ],
    )
    .await;
    park_on_timer(&mut source, successor).await;
    drop(source);

    let outcome = migrate_execution(&shards.pool, successor, SOURCE, TARGET, &codecs())
        .await
        .expect("the successor's migration must not error");
    assert!(
        matches!(outcome, MigrationOutcome::Migrated { .. }),
        "expected the successor's migration to complete, got {outcome:?}"
    );

    // Exactly what a caller holding only the ORIGINAL (predecessor) id would
    // do: resolve a connection for ITS residence alone. `cancel_live_attempt`
    // must not simply reuse this connection for whatever hop it resolves to.
    let (mut conn, _predecessor_shard) =
        conn_for_execution_forwarded_with_shard(&shards.pool, predecessor)
            .await
            .expect("resolve the predecessor's own residence");

    let cancel_result = autumn_harvest::execution::cancel_live_attempt(
        &mut conn,
        predecessor,
        "operator requested",
        &autumn_harvest::telemetry::NoOpMetrics,
    )
    .await
    .expect(
        "cancel must reach the live successor on its migrated-to shard, not fail \
         against a connection still pointed at the origin-side MIGRATED seal",
    );

    assert_eq!(
        cancel_result.exec_id, successor,
        "the cancel must report the live successor as what it actually cancelled"
    );
    assert!(
        cancel_result.newly_cancelled,
        "the successor must be newly cancelled, not found already-terminal"
    );

    // The authoritative check: the LIVE copy on TARGET, not the origin-side
    // seal on SOURCE, must be the one actually sealed CANCELLED.
    let mut target = shards.target().await;
    assert_eq!(
        state_of(&mut target, successor).await.as_deref(),
        Some("CANCELLED"),
        "the cancel must land on the successor's live copy on its real shard (TARGET)"
    );
    let mut source = shards.source().await;
    assert_eq!(
        state_of(&mut source, successor).await.as_deref(),
        Some("MIGRATED"),
        "the origin-side seal on SOURCE must be untouched by the cancel"
    );
}

/// Issue #1596 follow-up review (comment 4053705972): the read path above and
/// `cancel_live_attempt` both reuse `resolve_live_attempt_id_best_effort`'s
/// own rebind directly. `send_signal_to_live_attempt` does not -- it
/// discards that rebind and lets `send_signal_from_resolved` re-derive one
/// through `bind_to_shard_best_effort` instead. That helper trusted a row's
/// mere presence on the caller's connection as proof the connection was
/// already correct. A migrated successor's origin-side `MIGRATED` seal
/// (still visible on SOURCE) satisfied it. The signal was then queued
/// against that seal instead of the live copy on TARGET. This pins the
/// fix: `bind_to_shard_best_effort` must follow the seal's forwarding
/// pointer before trusting presence.
///
/// Gated on `GLOBAL_SHARDED_POOL_TEST_LOCK` since issue #1839. A running
/// worker replaces the global pool, and a test in this file now runs one.
#[tokio::test]
async fn a_signal_against_a_migrated_retry_successor_reaches_its_live_shard() {
    let _global_pool_guard = GLOBAL_SHARDED_POOL_TEST_LOCK.lock().await;
    let shards = setup_two_shards().await;

    let mut source = shards.source().await;
    let predecessor = insert_execution(&mut source, "entity_flow", "signal-then-migrate").await;
    append_history(&mut source, predecessor, &[started(json!({"seed": 1}))]).await;
    diesel::sql_query(
        "UPDATE harvest_workflow_executions SET state = 'FAILED', completed_at = now() \
          WHERE id = $1",
    )
    .bind::<diesel::sql_types::Uuid, _>(predecessor.as_uuid())
    .execute(&mut source)
    .await
    .expect("seal the predecessor FAILED");

    let successor = insert_execution_with_id(
        &mut source,
        "entity_flow",
        "signal-then-migrate-successor",
        ExecutionId::new_for_shard(SOURCE),
        SOURCE,
    )
    .await;
    diesel::sql_query("UPDATE harvest_workflow_executions SET retry_of_exec_id = $1 WHERE id = $2")
        .bind::<diesel::sql_types::Uuid, _>(predecessor.as_uuid())
        .bind::<diesel::sql_types::Uuid, _>(successor.as_uuid())
        .execute(&mut source)
        .await
        .expect("link the successor to its predecessor");
    append_history(&mut source, successor, &[started(json!({"seed": 1}))]).await;
    park_on_signal(&mut source, successor).await;
    drop(source);

    let outcome = migrate_execution(&shards.pool, successor, SOURCE, TARGET, &codecs())
        .await
        .expect("the successor's migration must not error");
    assert!(
        matches!(outcome, MigrationOutcome::Migrated { .. }),
        "expected the successor's migration to complete, got {outcome:?}"
    );

    // Exactly what a caller holding only the ORIGINAL (predecessor) id
    // would do: resolve a connection for ITS residence alone. Then signal
    // through `send_signal_to_live_attempt`, the routed entry point that
    // discards `resolve_live_attempt_id_best_effort`'s own rebind.
    let (mut conn, _predecessor_shard) =
        conn_for_execution_forwarded_with_shard(&shards.pool, predecessor)
            .await
            .expect("resolve the predecessor's own residence");

    let delivery = autumn_harvest::signal::send_signal_to_live_attempt(
        &mut conn,
        predecessor,
        "wake",
        json!({"from": "test"}),
        None,
    )
    .await
    .expect(
        "the signal must reach the live successor on its migrated-to shard, not fail \
         against a connection still pointed at the origin-side MIGRATED seal",
    );

    assert_eq!(
        delivery.target, successor,
        "the delivery must report the live successor as what it actually signalled"
    );
    assert!(delivery.delivered, "the signal must be freshly queued");

    // The authoritative check: the LIVE copy's mailbox on TARGET, not the
    // origin-side seal's on SOURCE, must hold the signal.
    let mut target = shards.target().await;
    assert_eq!(
        count(
            &mut target,
            "SELECT count(*)::BIGINT AS value FROM harvest_signals \
              WHERE workflow_exec_id = $1 AND signal_name = 'wake'",
            successor
        )
        .await,
        1,
        "the signal must land on the successor's live mailbox on its real shard (TARGET)"
    );
    let mut source = shards.source().await;
    assert_eq!(
        count(
            &mut source,
            "SELECT count(*)::BIGINT AS value FROM harvest_signals \
              WHERE workflow_exec_id = $1 AND signal_name = 'wake'",
            successor
        )
        .await,
        0,
        "the origin-side seal's mailbox on SOURCE must not accumulate a delivery \
         meant for the live copy"
    );
}

/// Issue #1596 follow-up review (comment 4053840606): the fix above resolves
/// every hop the walk follows AFTER its first read. The walk's own SEED
/// read -- `exec_id` itself, before any hop -- had no such check. The
/// ADDRESSED execution can itself be the one that migrated, rather than a
/// retry successor of it. A caller's `conn`, typically resolved for the
/// addressed execution's origin shard alone, then sees only the
/// origin-side `MIGRATED` seal on that very first read. `MIGRATED !=
/// FAILED`, so the walk stopped there and never reached the live copy's
/// OWN retry successor on its new shard. This pins the fix for that seed
/// read.
#[tokio::test]
async fn resolve_live_attempt_follows_the_seeds_own_migration_before_walking_retries() {
    let shards = setup_two_shards().await;

    // The ADDRESSED execution itself, not yet any retry's predecessor.
    let mut source = shards.source().await;
    let original = insert_execution(&mut source, "entity_flow", "migrate-then-fail").await;
    append_history(&mut source, original, &[started(json!({"seed": 1}))]).await;
    park_on_timer(&mut source, original).await;
    drop(source);

    let outcome = migrate_execution(&shards.pool, original, SOURCE, TARGET, &codecs())
        .await
        .expect("the addressed execution's own migration must not error");
    assert!(
        matches!(outcome, MigrationOutcome::Migrated { .. }),
        "expected the addressed execution's migration to complete, got {outcome:?}"
    );

    // On its NEW shard, the live copy fails and spawns a retry successor --
    // entirely independent of the migration above.
    let mut target = shards.target().await;
    diesel::sql_query(
        "UPDATE harvest_workflow_executions SET state = 'FAILED', completed_at = now() \
          WHERE id = $1",
    )
    .bind::<diesel::sql_types::Uuid, _>(original.as_uuid())
    .execute(&mut target)
    .await
    .expect("seal the migrated copy FAILED");
    let retry = insert_execution_with_id(
        &mut target,
        "entity_flow",
        "migrate-then-fail-retry",
        ExecutionId::new_for_shard(TARGET),
        TARGET,
    )
    .await;
    diesel::sql_query("UPDATE harvest_workflow_executions SET retry_of_exec_id = $1 WHERE id = $2")
        .bind::<diesel::sql_types::Uuid, _>(original.as_uuid())
        .bind::<diesel::sql_types::Uuid, _>(retry.as_uuid())
        .execute(&mut target)
        .await
        .expect("link the retry to the migrated original");
    drop(target);

    // Exactly what a generated signal or another public `conn`-accepting
    // entry point does. It resolves a connection for the addressed id's
    // own ORIGIN shard alone, with no idea it ever migrated.
    let mut origin_conn = shards.source().await;

    let (resolved, resolved_shard) = autumn_harvest::execution::resolve_live_attempt(
        &mut origin_conn,
        &shards.pool,
        SOURCE,
        original,
    )
    .await
    .expect(
        "the walk must follow the seed's own migration to its new shard, then on to its \
         retry, not stop at the origin-side MIGRATED seal",
    );

    assert_eq!(
        resolved.id,
        retry.as_uuid(),
        "the live attempt is the retry on the migrated copy's new shard, not the \
         stale MIGRATED seal left behind on the origin"
    );
    assert_eq!(
        resolved_shard, TARGET,
        "the resolved row must be reported on the shard it actually lives on"
    );
}

/// A staged `MIGRATING` copy must carry its migration origin from the moment
/// it exists, not only after `activate_target` runs.
///
/// `terminate_workflow_execution` is an operator override with no state
/// precondition. It accepts a `MIGRATING` row. An operator can therefore
/// force-seal a staged target `TERMINATED` inside the window between the
/// source's cutover commit and this target's own activation.
///
/// Retention on the target shard treats `migrated_from_shards` non-empty as
/// proof this row must never be hard-deleted with no trace. A source seal
/// can still be forwarding to it. Before this fix, that array was populated
/// only by `activate_target`'s own update. A copy terminated in that window
/// looked exactly like a row that never migrated at all. Retention could
/// then delete it, and the source's seal would never resolve again.
#[tokio::test]
async fn a_force_terminated_staged_copy_still_carries_its_migration_origin() {
    let shards = setup_two_shards().await;
    let exec_id = quiescent_fixture(&shards, "force-terminated-before-activation").await;

    let mut source = shards.source().await;
    begin_migration(&mut source, exec_id, SOURCE, TARGET)
        .await
        .expect("begin");
    let mut target = shards.target().await;
    stage_copy(&mut source, &mut target, exec_id, TARGET)
        .await
        .expect("stage");

    // Force-terminate the staged copy directly, exactly as
    // `terminate_workflow_execution`'s unconditional `UPDATE` does, without
    // ever calling `activate_target`.
    diesel::sql_query("UPDATE harvest_workflow_executions SET state = 'TERMINATED' WHERE id = $1")
        .bind::<diesel::sql_types::Uuid, _>(exec_id.as_uuid())
        .execute(&mut target)
        .await
        .expect("force-terminate the staged copy");

    let row: ScalarText = diesel::sql_query(
        "SELECT migrated_from_shards::text AS value FROM harvest_workflow_executions \
          WHERE id = $1",
    )
    .bind::<diesel::sql_types::Uuid, _>(exec_id.as_uuid())
    .get_result(&mut target)
    .await
    .expect("read the terminated copy's residence history");
    let history: Vec<i32> = row
        .value
        .as_deref()
        .map(|raw| serde_json::from_str(raw).expect("valid jsonb array"))
        .unwrap_or_default();

    assert_eq!(
        history,
        vec![SOURCE.as_i32()],
        "a copy force-terminated before activation must already show it was staged \
         off SOURCE -- retention's tombstone check must not depend on activation \
         having run"
    );
}

/// Issue #1596 review, finding 1 (P1): an operator can force-terminate the
/// staged copy in the supported `COMMITTED`-before-activation window, after
/// `commit_cutover` has already sealed the source. `activate_target`'s
/// `MIGRATING -> RUNNING` update then matches zero rows.
///
/// Before this fix, the parked workflow task was restored regardless. That
/// recreates a `PENDING` task for a row that is actually `TERMINATED`.
/// `claim_task_query` does not require the owning execution to be
/// `RUNNING`, so the resurrected task could be claimed and dispatched
/// against a terminated execution.
#[tokio::test]
async fn activation_does_not_resurrect_a_task_over_a_force_terminated_target() {
    let shards = setup_two_shards().await;
    let exec_id = quiescent_fixture(&shards, "force-terminated-committed-window").await;
    let (mut source, mut target) = (shards.source().await, shards.target().await);

    begin_migration(&mut source, exec_id, SOURCE, TARGET)
        .await
        .expect("begin");
    stage_copy(&mut source, &mut target, exec_id, TARGET)
        .await
        .expect("stage");
    verify_target_copy(&mut source, &mut target, exec_id, &codecs())
        .await
        .expect("verify");
    assert!(
        commit_cutover(&mut source, exec_id, TARGET)
            .await
            .expect("cutover"),
        "cutover must seal the source"
    );

    // Force-terminate the staged target row, exactly as an operator's
    // unconditional `terminate_workflow_execution` does, before
    // `activate_target` ever runs.
    diesel::sql_query("UPDATE harvest_workflow_executions SET state = 'TERMINATED' WHERE id = $1")
        .bind::<diesel::sql_types::Uuid, _>(exec_id.as_uuid())
        .execute(&mut target)
        .await
        .expect("force-terminate the staged copy");

    activate_target(&mut source, &mut target, exec_id)
        .await
        .expect("activation must still succeed as a no-op over a terminated target");

    let mut target2 = shards.target().await;
    assert_eq!(
        state_of(&mut target2, exec_id).await.as_deref(),
        Some("TERMINATED"),
        "activation must never overwrite an operator's termination"
    );
    assert_eq!(
        claimable_tasks(&mut target2, exec_id).await,
        0,
        "a task must never be restored for an execution activation finds already \
         TERMINATED -- claim_task_query does not require the owning execution to \
         be RUNNING, so a resurrected task would be claimable against a \
         terminated run"
    );
}

/// Issue #1596 review, finding 2 (P1): staging can vacate an unrelated
/// same-key terminal row to free the target's active-uniqueness slot for
/// the copy being staged. If that staged copy is then force-terminated
/// before `activate_target` runs, the zero-rows-affected guard must still
/// finalize the vacated row's marker. The migration concludes as `DONE`
/// right after this transaction, whether or not activation was a no-op.
/// `DONE` is terminal, so no future abort can restore that marker.
///
/// Before this fix, that marker was left dangling forever. Retention would
/// permanently report the vacated row as `CONTINUED_AS_NEW` and refuse to
/// ever delete it.
#[tokio::test]
async fn activation_finalizes_a_vacate_marker_over_a_force_terminated_target() {
    let shards = setup_two_shards().await;

    let mut target = shards.target().await;
    let stale_id = Uuid::new_v4();
    target
        .batch_execute(&format!(
            "INSERT INTO harvest_workflow_executions \
               (id, workflow_name, workflow_id, run_id, shard_id, state, input, \
                started_at, created_at, completed_at) \
             VALUES \
               ('{stale_id}', 'entity_flow', 'terminated-target-vacate', gen_random_uuid(), 1, \
                'COMPLETED', '{{}}', now(), now(), now())"
        ))
        .await
        .expect("seed the stale terminal prior on the target");

    let exec_id = quiescent_fixture(&shards, "terminated-target-vacate").await;
    let (mut source, mut target) = (shards.source().await, shards.target().await);

    begin_migration(&mut source, exec_id, SOURCE, TARGET)
        .await
        .expect("begin");
    stage_copy(&mut source, &mut target, exec_id, TARGET)
        .await
        .expect("staging must vacate the stale prior and succeed");
    verify_target_copy(&mut source, &mut target, exec_id, &codecs())
        .await
        .expect("verify");
    assert!(
        commit_cutover(&mut source, exec_id, TARGET)
            .await
            .expect("cutover"),
        "cutover must seal the source"
    );

    diesel::sql_query("UPDATE harvest_workflow_executions SET state = 'TERMINATED' WHERE id = $1")
        .bind::<diesel::sql_types::Uuid, _>(exec_id.as_uuid())
        .execute(&mut target)
        .await
        .expect("force-terminate the staged copy");

    activate_target(&mut source, &mut target, exec_id)
        .await
        .expect("activation must still succeed as a no-op over a terminated target");

    let mut target2 = shards.target().await;
    let marker: ScalarText = diesel::sql_query(
        "SELECT staging_vacated_state AS value FROM harvest_workflow_executions WHERE id = $1",
    )
    .bind::<diesel::sql_types::Uuid, _>(stale_id)
    .get_result(&mut target2)
    .await
    .expect("query the stale row's marker");
    assert_eq!(
        marker.value, None,
        "a force-terminated target must still finalize the vacate marker once the \
         migration concludes as DONE -- otherwise retention reports this row as \
         CONTINUED_AS_NEW forever and never deletes it"
    );
    let stale_state: ScalarText =
        diesel::sql_query("SELECT state AS value FROM harvest_workflow_executions WHERE id = $1")
            .bind::<diesel::sql_types::Uuid, _>(stale_id)
            .get_result(&mut target2)
            .await
            .expect("query the stale row's state");
    assert_eq!(
        stale_state.value.as_deref(),
        Some("CONTINUED_AS_NEW"),
        "finalizing the marker must not touch the vacated row's own state"
    );

    let mut source2 = shards.source().await;
    let record = load_migration(&mut source2, exec_id)
        .await
        .expect("load")
        .expect("row");
    assert_eq!(record.phase, MigrationPhase::Done);
}

#[derive(diesel::QueryableByName)]
struct VacateMarkerRow {
    #[diesel(sql_type = diesel::sql_types::Nullable<diesel::sql_types::Text>)]
    staging_vacated_state: Option<String>,
    #[diesel(sql_type = diesel::sql_types::Nullable<diesel::sql_types::Uuid>)]
    staging_vacated_by: Option<Uuid>,
}

async fn vacate_marker_of(conn: &mut AsyncPgConnection, row_id: Uuid) -> VacateMarkerRow {
    diesel::sql_query(
        "SELECT staging_vacated_state, staging_vacated_by \
           FROM harvest_workflow_executions WHERE id = $1",
    )
    .bind::<diesel::sql_types::Uuid, _>(row_id)
    .get_result(conn)
    .await
    .expect("query the row's vacate marker and link")
}

/// Issue #1596 review, `comment_id` 4055601106 (P1). An earlier fix
/// (`comment_id` 4055454415) recorded which row `stage_copy` vacated in a
/// SEPARATE, later, cross-database write. That write went to a
/// `harvest_shard_migrations` column on the SOURCE shard.
///
/// If that write failed and `stage_copy` was retried, the retry found
/// nothing left to vacate. The row was already `CONTINUED_AS_NEW` from
/// the first attempt. So it silently overwrote the link with `NULL`,
/// orphaning the marker forever.
///
/// The fix moves the link onto the vacated row itself
/// (`staging_vacated_by`), set in the SAME statement as the vacate, on
/// the SAME (target) database. This test drives exactly the retry the
/// finding describes. `stage_copy` succeeds, its post-transaction
/// bookkeeping is modelled as failing, then `stage_copy` runs again. It
/// asserts the link survives, and still lets a later force-terminated
/// activation finalize the marker.
#[tokio::test]
async fn stage_copy_retry_preserves_the_vacate_link_after_a_bookkeeping_failure() {
    let shards = setup_two_shards().await;

    let mut target = shards.target().await;
    let stale_id = Uuid::new_v4();
    target
        .batch_execute(&format!(
            "INSERT INTO harvest_workflow_executions \
               (id, workflow_name, workflow_id, run_id, shard_id, state, input, \
                started_at, created_at, completed_at) \
             VALUES \
               ('{stale_id}', 'entity_flow', 'retry-preserves-vacate-link', gen_random_uuid(), 1, \
                'COMPLETED', '{{}}', now(), now(), now())"
        ))
        .await
        .expect("seed the stale terminal prior on the target");

    let exec_id = quiescent_fixture(&shards, "retry-preserves-vacate-link").await;
    let mut source = shards.source().await;
    begin_migration(&mut source, exec_id, SOURCE, TARGET)
        .await
        .expect("begin");
    let mut target2 = shards.target().await;
    stage_copy(&mut source, &mut target2, exec_id, TARGET)
        .await
        .expect("stage (attempt 1) must vacate the stale prior");

    // Roll the durable record back to PENDING. This models stage_copy's
    // post-transaction bookkeeping failing after the target transaction
    // above -- which performed the vacate and set the link -- already
    // committed for real. It mirrors `a_repeated_stage_after_an_
    // interrupted_resume_keeps_the_carried_seal`'s established
    // crash-simulation pattern.
    diesel::sql_query(
        "UPDATE harvest_shard_migrations SET phase = 'PENDING' WHERE execution_id = $1",
    )
    .bind::<diesel::sql_types::Uuid, _>(exec_id.as_uuid())
    .execute(&mut source)
    .await
    .expect("simulate a crash before the phase advanced past PENDING");

    // Retry: the stale row is already CONTINUED_AS_NEW, so this vacates
    // nothing new. It must not disturb the link attempt 1 already set.
    let mut target3 = shards.target().await;
    stage_copy(&mut source, &mut target3, exec_id, TARGET)
        .await
        .expect("stage (attempt 2, the retry) must succeed as a no-op vacate");

    let mut target4 = shards.target().await;
    let marker = vacate_marker_of(&mut target4, stale_id).await;
    assert_eq!(marker.staging_vacated_state.as_deref(), Some("COMPLETED"));
    assert_eq!(
        marker.staging_vacated_by,
        Some(exec_id.as_uuid()),
        "the retry must not lose the link attempt 1 already set on the vacated row"
    );

    // End to end: a force-terminated activation must still finalize this
    // row's marker through the preserved link.
    verify_target_copy(&mut source, &mut target4, exec_id, &codecs())
        .await
        .expect("verify");
    assert!(
        commit_cutover(&mut source, exec_id, TARGET)
            .await
            .expect("cutover")
    );
    diesel::sql_query("UPDATE harvest_workflow_executions SET state = 'TERMINATED' WHERE id = $1")
        .bind::<diesel::sql_types::Uuid, _>(exec_id.as_uuid())
        .execute(&mut target4)
        .await
        .expect("force-terminate the staged copy");
    activate_target(&mut source, &mut target4, exec_id)
        .await
        .expect("activation must still succeed as a no-op over a terminated target");

    let mut target5 = shards.target().await;
    let finalized = vacate_marker_of(&mut target5, stale_id).await;
    assert_eq!(
        finalized.staging_vacated_state, None,
        "the preserved link must still let activation finalize the marker"
    );
    assert_eq!(finalized.staging_vacated_by, None);
}

/// `resolve_execution_shard_holding` must report the shard a hop's read
/// actually used, not the id's raw encoded shard, whenever the two differ.
///
/// An `ExecutionId` can encode a shard with no configured pool on this node.
/// Routing still reaches the row through `pool_for`'s default-pool fallback
/// when that fallback happens to be the SAME physical pool `held_shard`
/// already names. Before this fix the function returned the unconfigured
/// encoded shard in that case, even though the read had just succeeded
/// through `held_shard`'s own connection. A caller that then calls
/// `conn_for_shard` on the returned value -- exactly what `walk_retry_chain`
/// does -- fails with `ShardUnavailable` moments after a successful read.
#[tokio::test]
async fn resolve_execution_shard_holding_normalizes_an_unconfigured_origin_to_the_held_shard() {
    let shards = setup_two_shards().await;
    // A single-pool `ShardedDbPool`: only SOURCE has a configured pool, and
    // it is also the default shard `pool_for` falls back to.
    let single = ShardedDbPool::from_map(
        std::collections::BTreeMap::from([(SOURCE, build_pool(&shards.source_url))]),
        SOURCE,
    );
    let unconfigured = ShardId::new(97);
    let exec_id = ExecutionId::new_for_shard(unconfigured);
    let mut conn = shards.source().await;
    insert_execution_with_id(
        &mut conn,
        "entity_flow",
        "unconfigured-origin",
        exec_id,
        SOURCE,
    )
    .await;

    let resolved = resolve_execution_shard_holding(&mut conn, &single, exec_id, SOURCE)
        .await
        .expect("the row is reachable through the default-pool fallback");
    assert_eq!(
        resolved, SOURCE,
        "must report the shard the read actually used, not the unconfigured \
         encoded shard"
    );
    // A caller must be able to act on the returned value immediately, the
    // same way `walk_retry_chain` checks out a connection for it.
    let _checked_out = conn_for_shard(&single, resolved)
        .await
        .expect("the normalized shard must be a real, checkoutable pool");
}

#[derive(Debug, Default)]
struct NoMetrics;
impl autumn_harvest::telemetry::MetricsRecorder for NoMetrics {}

/// `send_signal_to_live_attempt` must not deadlock a documented
/// pool-size-one shard when the live attempt it resolves has moved there.
///
/// Fresh review, P1 (comment 4054355805). `resolve_live_attempt_id_best_effort`
/// checks out a connection for the live attempt's shard whenever it differs
/// from the caller's own. `send_signal_to_live_attempt` discarded that
/// checkout under a `_`-prefixed binding without dropping it, so it stayed
/// open for the rest of the call. `send_signal_from_resolved` then binds to
/// the SAME shard again to deliver the signal. On the documented size-one
/// pool this configuration supports, the second checkout can never be
/// satisfied while the first is still held.
#[tokio::test]
async fn send_signal_to_live_attempt_does_not_deadlock_a_capacity_one_target_pool() {
    let _global_pool_guard = GLOBAL_SHARDED_POOL_TEST_LOCK.lock().await;
    let shards = setup_two_shards().await;

    // `original` fails and its retry successor is inserted where it always
    // starts -- on `original`'s own shard, SOURCE. That RETRY, not
    // `original` itself, is then independently migrated onward to TARGET.
    // This is the shape the finding describes: a live attempt reached only
    // through the retry chain, whose OWN residence has moved.
    let mut source = shards.source().await;
    let original = insert_execution(&mut source, "entity_flow", "signal-deadlock").await;
    diesel::sql_query(
        "UPDATE harvest_workflow_executions SET state = 'FAILED', completed_at = now() \
          WHERE id = $1",
    )
    .bind::<diesel::sql_types::Uuid, _>(original.as_uuid())
    .execute(&mut source)
    .await
    .expect("seal the original FAILED");
    let retry = insert_execution_with_id(
        &mut source,
        "entity_flow",
        "signal-deadlock-retry",
        ExecutionId::new_for_shard(SOURCE),
        SOURCE,
    )
    .await;
    append_history(&mut source, retry, &[started(json!({"seed": 1}))]).await;
    park_on_timer(&mut source, retry).await;
    diesel::sql_query("UPDATE harvest_workflow_executions SET retry_of_exec_id = $1 WHERE id = $2")
        .bind::<diesel::sql_types::Uuid, _>(original.as_uuid())
        .bind::<diesel::sql_types::Uuid, _>(retry.as_uuid())
        .execute(&mut source)
        .await
        .expect("link the retry to the failed original");
    drop(source);

    migrate_execution(&shards.pool, retry, SOURCE, TARGET, &codecs())
        .await
        .expect("migrate the retry onward to TARGET");

    // A fresh `ShardedDbPool` with TARGET behind a capacity-ONE pool -- a
    // documented, supported configuration -- installed globally, exactly as
    // `send_signal_to_live_attempt`'s internal `_best_effort` resolution
    // reads it. Any routing bug that checks out two connections against it
    // at once shows up as a bounded stall here, not a silent pass.
    let _capped_pool = ShardedDbPool::from_map(
        std::collections::BTreeMap::from([
            (SOURCE, build_pool(&shards.source_url)),
            (TARGET, build_pool_capacity_one(&shards.target_url)),
        ]),
        SOURCE,
    );

    let mut caller_conn = shards.source().await;
    let result = tokio::time::timeout(
        std::time::Duration::from_secs(10),
        autumn_harvest::signal::send_signal_to_live_attempt(
            &mut caller_conn,
            original,
            "wake",
            json!({}),
            None,
        ),
    )
    .await
    .expect(
        "must not stall: the resolver's own checkout must be released before \
         delivery binds to the same shard again",
    )
    .expect("delivery must succeed against the retry's live copy on TARGET");

    assert_eq!(
        result.target, retry,
        "the signal must route to the retry's live copy, not the failed original"
    );
    assert!(
        result.delivered,
        "a fresh signal against a running attempt must be delivered"
    );
}

/// `cancel_live_attempt` must not deadlock a documented pool-size-one shard
/// when its own redrive loop re-resolves the live attempt.
///
/// Fresh review, P1 follow-up (comment 4054355812). A cancel against the
/// migrated attempt can fail, and the loop then calls
/// `resolve_live_attempt_id_best_effort` again to check for a chain advance.
/// `rebind` still holds that migrated attempt's shard connection at that
/// point. On the documented size-one pool this configuration supports, the
/// second checkout could never be satisfied while the first was still held.
/// The terminate, pause, and resume loops share the exact same pattern and
/// the same fix.
#[tokio::test]
async fn cancel_live_attempt_does_not_deadlock_a_capacity_one_target_pool() {
    let _global_pool_guard = GLOBAL_SHARDED_POOL_TEST_LOCK.lock().await;
    let shards = setup_two_shards().await;
    let exec_id = quiescent_fixture(&shards, "cancel-redrive-deadlock").await;
    migrate_execution(&shards.pool, exec_id, SOURCE, TARGET, &codecs())
        .await
        .expect("migrate");

    // Seal the live copy FAILED with no successor. A cancel against it
    // errors "already terminal". The redrive branch then re-resolves the
    // SAME row -- exactly the shape needing a second TARGET checkout while
    // the first one is still held.
    let mut target = shards.target().await;
    diesel::sql_query(
        "UPDATE harvest_workflow_executions SET state = 'FAILED', completed_at = now() \
          WHERE id = $1",
    )
    .bind::<diesel::sql_types::Uuid, _>(exec_id.as_uuid())
    .execute(&mut target)
    .await
    .expect("seal the migrated copy FAILED");
    drop(target);

    let _capped_pool = ShardedDbPool::from_map(
        std::collections::BTreeMap::from([
            (SOURCE, build_pool(&shards.source_url)),
            (TARGET, build_pool_capacity_one(&shards.target_url)),
        ]),
        SOURCE,
    );

    let mut caller_conn = shards.source().await;
    let result = tokio::time::timeout(
        std::time::Duration::from_secs(10),
        autumn_harvest::execution::cancel_live_attempt(
            &mut caller_conn,
            exec_id,
            "test cancel",
            &NoMetrics,
        ),
    )
    .await
    .expect(
        "must not stall: the redrive branch must drop its current rebind before \
         re-resolving the same shard",
    );

    let error = result.expect_err("a FAILED row with no successor must report already-terminal");
    assert!(
        error.to_string().contains("already terminal"),
        "expected the terminal-state refusal, got {error:?}"
    );
}

/// A task row staged before migration `20261004162927` has no `new_start`
/// key (issue #1824). So does a row staged by a source shard that is not yet
/// migrated. `jsonb_populate_record` over a NULL base turns a missing key
/// into NULL, and `new_start` is NOT NULL. Activation must still restore the
/// row, as a continuation.
#[tokio::test]
async fn activation_restores_a_task_staged_without_the_new_start_key() {
    #[derive(diesel::QueryableByName)]
    struct Restored {
        #[diesel(sql_type = diesel::sql_types::Bool)]
        new_start: bool,
    }

    let shards = setup_two_shards().await;
    let exec_id = quiescent_fixture(&shards, "pre-new-start-stage").await;

    let mut source = shards.source().await;
    begin_migration(&mut source, exec_id, SOURCE, TARGET)
        .await
        .expect("begin");
    let mut target = shards.target().await;
    stage_copy(&mut source, &mut target, exec_id, TARGET)
        .await
        .expect("stage");
    verify_target_copy(&mut source, &mut target, exec_id, &codecs())
        .await
        .expect("verify");

    diesel::sql_query(
        "UPDATE harvest_shard_migrations SET staged_task = staged_task - 'new_start' \
         WHERE execution_id = $1",
    )
    .bind::<diesel::sql_types::Uuid, _>(exec_id.as_uuid())
    .execute(&mut source)
    .await
    .expect("strip the new_start key");

    assert!(
        commit_cutover(&mut source, exec_id, TARGET)
            .await
            .expect("cutover")
    );
    activate_target(&mut source, &mut target, exec_id)
        .await
        .expect("activation restores the row");

    let mut target2 = shards.target().await;
    let row: Restored = diesel::sql_query(
        "SELECT new_start FROM harvest_task_queue \
          WHERE workflow_exec_id = $1 AND task_type = 'workflow'",
    )
    .bind::<diesel::sql_types::Uuid, _>(exec_id.as_uuid())
    .get_result(&mut target2)
    .await
    .expect("the restored task row");
    assert!(!row.new_start, "a restored row is a continuation");
}

// ── Issue #1839: automatic resume after a stalled cutover ────────────────────

/// Drive a migration through its cutover, then stop before activation.
///
/// This is the crash the issue names. The run is claimable on neither shard.
async fn interrupt_after_cutover(shards: &TwoShards, workflow_id: &str) -> ExecutionId {
    let exec_id = quiescent_fixture(shards, workflow_id).await;
    let (mut source, mut target) = (shards.source().await, shards.target().await);
    begin_migration(&mut source, exec_id, SOURCE, TARGET)
        .await
        .expect("begin");
    stage_copy(&mut source, &mut target, exec_id, TARGET)
        .await
        .expect("stage");
    verify_target_copy(&mut source, &mut target, exec_id, &codecs())
        .await
        .expect("verify");
    assert!(
        commit_cutover(&mut source, exec_id, TARGET)
            .await
            .expect("cutover")
    );
    assert_eq!(
        phase_of(&mut source, exec_id).await,
        MigrationPhase::Committed
    );
    assert!(
        authoritative_shards(shards, exec_id).await.is_empty(),
        "the gap: after the cutover and before activation, no shard can claim the run"
    );
    exec_id
}

/// Move a migration record's `updated_at` back by `secs`.
///
/// A crash leaves the record as old as the time since the crash.
async fn age_migration(conn: &mut AsyncPgConnection, exec_id: ExecutionId, secs: i32) {
    diesel::sql_query(
        "UPDATE harvest_shard_migrations \
            SET updated_at = NOW() - make_interval(secs => $2) \
          WHERE execution_id = $1",
    )
    .bind::<diesel::sql_types::Uuid, _>(exec_id.as_uuid())
    .bind::<diesel::sql_types::Double, _>(f64::from(secs))
    .execute(conn)
    .await
    .expect("age the migration record");
}

/// Every audit row of one operation for one execution, whatever its fields.
async fn audits_of(conn: &mut AsyncPgConnection, operation: &str, exec_id: ExecutionId) -> i64 {
    #[derive(diesel::QueryableByName)]
    struct Count {
        #[diesel(sql_type = diesel::sql_types::BigInt)]
        value: i64,
    }
    diesel::sql_query(
        "SELECT count(*)::BIGINT AS value FROM harvest_audit_log \
          WHERE operation = $1 AND target_id = $2::text",
    )
    .bind::<diesel::sql_types::Text, _>(operation)
    .bind::<diesel::sql_types::Uuid, _>(exec_id.as_uuid())
    .get_result::<Count>(conn)
    .await
    .expect("count audit rows")
    .value
}

/// The scanner's audit rows for one execution, whatever their fields.
async fn auto_resume_audits(conn: &mut AsyncPgConnection, exec_id: ExecutionId) -> i64 {
    audits_of(conn, "shard.rebalance.auto_resume", exec_id).await
}

/// Assert the fields of the one scanner audit row for `exec_id`.
async fn assert_auto_resume_audit_row(conn: &mut AsyncPgConnection, exec_id: ExecutionId) {
    #[derive(diesel::QueryableByName)]
    struct Row {
        #[diesel(sql_type = diesel::sql_types::Text)]
        actor: String,
        #[diesel(sql_type = diesel::sql_types::Text)]
        source: String,
        #[diesel(sql_type = diesel::sql_types::Text)]
        route_or_command: String,
        #[diesel(sql_type = diesel::sql_types::Text)]
        status: String,
        #[diesel(sql_type = diesel::sql_types::Nullable<diesel::sql_types::Integer>)]
        shard_id: Option<i32>,
    }
    let row: Row = diesel::sql_query(
        "SELECT actor, source, route_or_command, status, shard_id FROM harvest_audit_log \
          WHERE operation = 'shard.rebalance.auto_resume' AND target_id = $1::text",
    )
    .bind::<diesel::sql_types::Uuid, _>(exec_id.as_uuid())
    .get_result(conn)
    .await
    .expect("exactly one scanner audit row");
    assert_eq!(row.actor, "system");
    assert_eq!(row.source, "cli");
    assert_eq!(
        row.route_or_command,
        "background.rebalance_resume_scanner 0 -> 1"
    );
    assert_eq!(row.status, "succeeded");
    assert_eq!(row.shard_id, Some(SOURCE.as_i32()));
}

async fn phase_of(conn: &mut AsyncPgConnection, exec_id: ExecutionId) -> MigrationPhase {
    load_migration(conn, exec_id)
        .await
        .expect("load")
        .expect("row")
        .phase
}

async fn attempts_of(conn: &mut AsyncPgConnection, exec_id: ExecutionId) -> i32 {
    load_migration(conn, exec_id)
        .await
        .expect("load")
        .expect("row")
        .attempts
}

/// Issue #1839 AC 1. A rebalance interrupted after its cutover resumes on its
/// own, within one scanner interval of the stall.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn the_scanner_resumes_a_rebalance_interrupted_after_cutover_within_its_interval() {
    let shards = setup_two_shards().await;
    let exec_id = interrupt_after_cutover(&shards, "entity-auto-resume").await;
    let mut source = shards.source().await;
    // The crash happened one minute ago, so the record is already stalled.
    age_migration(&mut source, exec_id, 60).await;

    let interval = std::time::Duration::from_secs(1);
    let cancel = tokio_util::sync::CancellationToken::new();
    let started = tokio::time::Instant::now();
    let scanner = spawn_rebalance_resume_scanner(
        shards.pool.clone(),
        SOURCE,
        RebalanceResumeConfig {
            interval,
            stall_after: std::time::Duration::from_secs(30),
            batch_size: 10,
            jitter: 0.0,
        },
        cancel.clone(),
        std::sync::Arc::new(autumn_harvest::telemetry::TelemetryConfig::default()),
    );

    // The first pass runs one interval after the start. A second pass cannot
    // end before two intervals, so a pass before the deadline is the first.
    let deadline = started + interval * 2;
    loop {
        let phase = phase_of(&mut source, exec_id).await;
        if phase == MigrationPhase::Done {
            break;
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "not resumed within one scanner interval; phase is still {phase:?}"
        );
        tokio::time::sleep(std::time::Duration::from_millis(20)).await;
    }
    // Later passes leave the settled record alone.
    tokio::time::sleep(interval * 2).await;
    cancel.cancel();
    scanner.await.expect("the scanner stops on cancel");

    assert_eq!(authoritative_shards(&shards, exec_id).await, vec![TARGET]);
    assert_eq!(
        auto_resume_audits(&mut source, exec_id).await,
        1,
        "the automatic resume writes exactly one audit row"
    );
    assert_auto_resume_audit_row(&mut source, exec_id).await;
}

/// The worker starts the scanner on its own. No operator runs a command.
///
/// A running worker replaces the process-global sharded pool. The lock keeps
/// the tests in this file that read that global from running beside it.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_worker_resumes_a_stalled_cutover_without_an_operator() {
    use autumn_harvest::builder::{HarvestBuilder, WorkerConfig};
    use autumn_harvest::scanner_lease::ScannerConfig;
    use autumn_harvest::worker::{Worker, WorkerRuntimeConfig};

    let _global_pool_guard = GLOBAL_SHARDED_POOL_TEST_LOCK.lock().await;
    let shards = setup_two_shards().await;
    let exec_id = interrupt_after_cutover(&shards, "entity-worker-resume").await;
    let mut source = shards.source().await;
    age_migration(&mut source, exec_id, 60).await;

    let scanner = ScannerConfig {
        rebalance_resume_interval: std::time::Duration::from_millis(200),
        ..ScannerConfig::default()
    };
    let built = HarvestBuilder::new()
        .worker(
            WorkerConfig::default()
                .with_shard_assignments(vec![SOURCE, TARGET])
                .with_scanner_config(scanner),
        )
        .build();
    let (registry, _dags, _schedules, worker_config) = built.into_worker_parts();
    let mut runtime: WorkerRuntimeConfig = worker_config.into();
    runtime.worker_id = "w-rebalance-resume".to_string();
    runtime.poll_interval = std::time::Duration::from_millis(50);
    runtime.shutdown_timeout = std::time::Duration::from_secs(2);
    runtime.sharded_pool = Some(shards.pool.clone());
    let worker = std::sync::Arc::new(
        Worker::new(runtime, std::sync::Arc::new(registry)).expect("worker builds"),
    );
    let default_pool = shards
        .pool
        .exact_pool_for(SOURCE)
        .expect("source pool")
        .clone();
    let runner = std::sync::Arc::clone(&worker);
    let handle = tokio::spawn(async move { runner.run(&default_pool).await });

    let deadline = tokio::time::Instant::now() + std::time::Duration::from_secs(15);
    while phase_of(&mut source, exec_id).await != MigrationPhase::Done {
        assert!(
            tokio::time::Instant::now() < deadline,
            "the worker did not resume the stalled cutover"
        );
        tokio::time::sleep(std::time::Duration::from_millis(50)).await;
    }
    worker.shutdown();
    tokio::time::timeout(std::time::Duration::from_secs(10), handle)
        .await
        .expect("the worker stops, its rebalance-resume scanner included")
        .expect("the worker task does not panic");

    assert_eq!(auto_resume_audits(&mut source, exec_id).await, 1);
    assert_auto_resume_audit_row(&mut source, exec_id).await;
    let mut target = shards.target().await;
    assert_ne!(
        state_of(&mut target, exec_id).await.as_deref(),
        Some("MIGRATING"),
        "the target copy is live"
    );
}

/// The off switch leaves a stalled cutover to the operator.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_worker_with_the_scanner_off_leaves_a_stalled_cutover_alone() {
    use autumn_harvest::builder::{HarvestBuilder, WorkerConfig};
    use autumn_harvest::scanner_lease::ScannerConfig;
    use autumn_harvest::worker::{Worker, WorkerRuntimeConfig};

    let _global_pool_guard = GLOBAL_SHARDED_POOL_TEST_LOCK.lock().await;
    let shards = setup_two_shards().await;
    let exec_id = interrupt_after_cutover(&shards, "entity-worker-off").await;
    let mut source = shards.source().await;
    age_migration(&mut source, exec_id, 60).await;

    let scanner = ScannerConfig {
        rebalance_resume_enabled: false,
        rebalance_resume_interval: std::time::Duration::from_millis(100),
        ..ScannerConfig::default()
    };
    let built = HarvestBuilder::new()
        .worker(
            WorkerConfig::default()
                .with_shard_assignments(vec![SOURCE, TARGET])
                .with_scanner_config(scanner),
        )
        .build();
    let (registry, _dags, _schedules, worker_config) = built.into_worker_parts();
    let mut runtime: WorkerRuntimeConfig = worker_config.into();
    runtime.worker_id = "w-rebalance-resume-off".to_string();
    runtime.poll_interval = std::time::Duration::from_millis(50);
    runtime.shutdown_timeout = std::time::Duration::from_secs(2);
    runtime.sharded_pool = Some(shards.pool.clone());
    let worker = std::sync::Arc::new(
        Worker::new(runtime, std::sync::Arc::new(registry)).expect("worker builds"),
    );
    let default_pool = shards
        .pool
        .exact_pool_for(SOURCE)
        .expect("source pool")
        .clone();
    let runner = std::sync::Arc::clone(&worker);
    let handle = tokio::spawn(async move { runner.run(&default_pool).await });

    // Ten intervals: an enabled scanner would settle the record in one.
    tokio::time::sleep(std::time::Duration::from_secs(1)).await;
    worker.shutdown();
    tokio::time::timeout(std::time::Duration::from_secs(10), handle)
        .await
        .expect("the worker stops")
        .expect("the worker task does not panic");

    assert_eq!(
        phase_of(&mut source, exec_id).await,
        MigrationPhase::Committed
    );
    assert_eq!(auto_resume_audits(&mut source, exec_id).await, 0);
}

/// A cutover younger than the grace period belongs to the operator who is
/// still running it. The scanner waits.
#[tokio::test]
async fn the_scanner_leaves_a_fresh_cutover_to_its_operator() {
    let shards = setup_two_shards().await;
    let exec_id = interrupt_after_cutover(&shards, "entity-fresh-cutover").await;
    let mut source = shards.source().await;
    let grace = std::time::Duration::from_secs(3600);

    let outcomes = resume_stalled_cutovers(&shards.pool, SOURCE, grace, 10)
        .await
        .expect("pass");
    assert!(
        outcomes.is_empty(),
        "a fresh cutover is not stalled: {outcomes:?}"
    );
    assert_eq!(
        phase_of(&mut source, exec_id).await,
        MigrationPhase::Committed
    );
    assert_eq!(auto_resume_audits(&mut source, exec_id).await, 0);

    // A zero grace period is raised to the floor, so a fresh record still
    // waits.
    let outcomes = resume_stalled_cutovers(&shards.pool, SOURCE, std::time::Duration::ZERO, 10)
        .await
        .expect("pass");
    assert!(
        outcomes.is_empty(),
        "the floor protects a fresh cutover: {outcomes:?}"
    );

    // Past the grace period, the same pass settles it.
    age_migration(&mut source, exec_id, 7200).await;
    let outcomes = resume_stalled_cutovers(&shards.pool, SOURCE, grace, 10)
        .await
        .expect("pass");
    assert!(
        matches!(
            outcomes.as_slice(),
            [MigrationOutcome::Migrated { execution_id, .. }] if *execution_id == exec_id
        ),
        "{outcomes:?}"
    );
    assert_eq!(phase_of(&mut source, exec_id).await, MigrationPhase::Done);
    assert_eq!(authoritative_shards(&shards, exec_id).await, vec![TARGET]);
    assert_eq!(auto_resume_audits(&mut source, exec_id).await, 1);
    assert_eq!(
        audits_of(&mut source, "shard.rebalance.migrate", exec_id).await,
        0,
        "the scanner never writes the operator's audit operation"
    );
}

/// Before the cutover the source is still claimable, so no liveness gap
/// exists. A cutover there is the operator's decision. The scanner does not
/// touch the row.
#[tokio::test]
async fn the_scanner_never_drives_a_pre_cutover_migration() {
    let shards = setup_two_shards().await;
    let exec_id = quiescent_fixture(&shards, "entity-pre-cutover").await;
    let (mut source, mut target) = (shards.source().await, shards.target().await);
    begin_migration(&mut source, exec_id, SOURCE, TARGET)
        .await
        .expect("begin");
    stage_copy(&mut source, &mut target, exec_id, TARGET)
        .await
        .expect("stage");
    verify_target_copy(&mut source, &mut target, exec_id, &codecs())
        .await
        .expect("verify");
    age_migration(&mut source, exec_id, 7200).await;

    let outcomes = resume_stalled_cutovers(&shards.pool, SOURCE, std::time::Duration::ZERO, 10)
        .await
        .expect("pass");

    assert!(outcomes.is_empty(), "{outcomes:?}");
    assert_eq!(
        phase_of(&mut source, exec_id).await,
        MigrationPhase::Verified
    );
    assert_eq!(
        state_of(&mut target, exec_id).await.as_deref(),
        Some("MIGRATING")
    );
    assert_eq!(authoritative_shards(&shards, exec_id).await, vec![SOURCE]);
    assert_eq!(auto_resume_audits(&mut source, exec_id).await, 0);
}

/// Many replicas run the scanner. One stalled row still settles once, with
/// one audit row, also when a replica sets a zero grace period.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn concurrent_scanner_passes_settle_a_stalled_cutover_once() {
    for grace in [
        std::time::Duration::from_secs(60),
        std::time::Duration::ZERO,
    ] {
        let shards = setup_two_shards().await;
        let exec_id = interrupt_after_cutover(&shards, "entity-concurrent-resume").await;
        let mut source = shards.source().await;
        age_migration(&mut source, exec_id, 7200).await;

        let passes: Vec<_> = (0..4)
            .map(|_| {
                let pool = shards.pool.clone();
                tokio::spawn(async move { resume_stalled_cutovers(&pool, SOURCE, grace, 10).await })
            })
            .collect();
        let mut migrated = 0;
        for pass in passes {
            let outcomes = pass.await.expect("join").expect("pass");
            migrated += outcomes
                .iter()
                .filter(|o| matches!(o, MigrationOutcome::Migrated { .. }))
                .count();
        }

        assert_eq!(
            migrated, 1,
            "exactly one pass claims the stalled row (grace {grace:?})"
        );
        assert_eq!(phase_of(&mut source, exec_id).await, MigrationPhase::Done);
        assert_eq!(auto_resume_audits(&mut source, exec_id).await, 1);
        assert_eq!(authoritative_shards(&shards, exec_id).await, vec![TARGET]);
    }
}

/// A record settled by another driver after the claim gets no outcome and no
/// audit row from the scanner.
#[tokio::test]
async fn a_record_settled_by_an_operator_is_not_reported_by_the_scanner() {
    let shards = setup_two_shards().await;
    let exec_id = interrupt_after_cutover(&shards, "entity-operator-first").await;
    let (mut source, mut target) = (shards.source().await, shards.target().await);
    assert!(
        activate_target(&mut source, &mut target, exec_id)
            .await
            .expect("the operator activates")
    );
    assert!(
        !activate_target(&mut source, &mut target, exec_id)
            .await
            .expect("a second activation is a no-op"),
        "a second activation reports that it settled nothing"
    );
    assert_eq!(phase_of(&mut source, exec_id).await, MigrationPhase::Done);
    age_migration(&mut source, exec_id, 7200).await;

    let outcomes = resume_stalled_cutovers(&shards.pool, SOURCE, std::time::Duration::ZERO, 10)
        .await
        .expect("pass");
    assert!(outcomes.is_empty(), "{outcomes:?}");
    assert_eq!(auto_resume_audits(&mut source, exec_id).await, 0);
}

/// A target that is down fails the step. The record stays `COMMITTED`, counts
/// an attempt and gets no audit row. The claim spaces out the next try.
#[tokio::test]
async fn a_down_target_is_retried_one_grace_period_later() {
    let shards = setup_two_shards().await;
    let exec_id = interrupt_after_cutover(&shards, "entity-target-down").await;
    let mut source = shards.source().await;
    age_migration(&mut source, exec_id, 7200).await;

    // The same shards, but the target pool points at a closed port.
    let dead_target: ShardedDbPool = ShardedDbPool::from_map(
        [
            (SOURCE, build_pool(&shards.source_url)),
            (
                TARGET,
                build_pool("postgres://postgres:postgres@127.0.0.1:1/none"),
            ),
        ]
        .into_iter()
        .collect(),
        SOURCE,
    );
    let grace = std::time::Duration::from_secs(60);

    let outcomes = resume_stalled_cutovers(&dead_target, SOURCE, grace, 10)
        .await
        .expect("pass");
    assert!(
        matches!(
            outcomes.as_slice(),
            [MigrationOutcome::Aborted { execution_id, .. }] if *execution_id == exec_id
        ),
        "{outcomes:?}"
    );
    assert_eq!(
        phase_of(&mut source, exec_id).await,
        MigrationPhase::Committed
    );
    assert_eq!(attempts_of(&mut source, exec_id).await, 1);
    assert_eq!(auto_resume_audits(&mut source, exec_id).await, 0);

    // The claim moved `updated_at`, so an immediate second pass waits.
    let outcomes = resume_stalled_cutovers(&shards.pool, SOURCE, grace, 10)
        .await
        .expect("pass");
    assert!(outcomes.is_empty(), "{outcomes:?}");

    // One grace period later a healthy pool settles it.
    age_migration(&mut source, exec_id, 7200).await;
    let outcomes = resume_stalled_cutovers(&shards.pool, SOURCE, grace, 10)
        .await
        .expect("pass");
    assert_eq!(outcomes.len(), 1, "{outcomes:?}");
    assert_eq!(phase_of(&mut source, exec_id).await, MigrationPhase::Done);
    assert_eq!(auto_resume_audits(&mut source, exec_id).await, 1);
}

/// A replica with no pool for the target does not claim the record, so a
/// replica that can reach the target settles it at once.
#[tokio::test]
async fn a_replica_without_the_target_pool_does_not_claim_the_record() {
    let shards = setup_two_shards().await;
    let exec_id = interrupt_after_cutover(&shards, "entity-no-target-pool").await;
    let mut source = shards.source().await;
    age_migration(&mut source, exec_id, 7200).await;

    let source_only: ShardedDbPool = ShardedDbPool::from_map(
        std::iter::once((SOURCE, build_pool(&shards.source_url))).collect(),
        SOURCE,
    );
    let grace = std::time::Duration::from_secs(60);
    let outcomes = resume_stalled_cutovers(&source_only, SOURCE, grace, 10)
        .await
        .expect("pass");
    assert!(outcomes.is_empty(), "{outcomes:?}");
    assert_eq!(attempts_of(&mut source, exec_id).await, 0);

    let outcomes = resume_stalled_cutovers(&shards.pool, SOURCE, grace, 10)
        .await
        .expect("pass");
    assert_eq!(outcomes.len(), 1, "{outcomes:?}");
    assert_eq!(phase_of(&mut source, exec_id).await, MigrationPhase::Done);
}

/// The `DONE` update and the audit row commit together. A failed audit
/// insert leaves the record `COMMITTED`, so the next pass settles it and
/// writes the row.
#[tokio::test]
async fn a_failed_audit_insert_leaves_the_record_for_the_next_pass() {
    let shards = setup_two_shards().await;
    let exec_id = interrupt_after_cutover(&shards, "entity-audit-fails").await;
    let mut source = shards.source().await;
    age_migration(&mut source, exec_id, 7200).await;

    source
        .batch_execute(
            "CREATE FUNCTION reject_auto_resume_audit() RETURNS trigger \
               LANGUAGE plpgsql AS $$ BEGIN \
                 RAISE EXCEPTION 'audit insert rejected by the test'; \
               END $$; \
             CREATE TRIGGER reject_auto_resume_audit BEFORE INSERT ON harvest_audit_log \
               FOR EACH ROW WHEN (NEW.operation = 'shard.rebalance.auto_resume') \
               EXECUTE FUNCTION reject_auto_resume_audit();",
        )
        .await
        .expect("install the rejecting trigger");

    let grace = std::time::Duration::from_secs(60);
    let outcomes = resume_stalled_cutovers(&shards.pool, SOURCE, grace, 10)
        .await
        .expect("pass");
    assert!(
        matches!(outcomes.as_slice(), [MigrationOutcome::Aborted { .. }]),
        "{outcomes:?}"
    );
    assert_eq!(
        phase_of(&mut source, exec_id).await,
        MigrationPhase::Committed,
        "without its audit row the record is not settled"
    );
    assert_eq!(auto_resume_audits(&mut source, exec_id).await, 0);

    source
        .batch_execute("DROP TRIGGER reject_auto_resume_audit ON harvest_audit_log;")
        .await
        .expect("drop the trigger");
    age_migration(&mut source, exec_id, 7200).await;
    let outcomes = resume_stalled_cutovers(&shards.pool, SOURCE, grace, 10)
        .await
        .expect("pass");
    assert!(
        matches!(outcomes.as_slice(), [MigrationOutcome::Migrated { .. }]),
        "{outcomes:?}"
    );
    assert_eq!(phase_of(&mut source, exec_id).await, MigrationPhase::Done);
    assert_eq!(auto_resume_audits(&mut source, exec_id).await, 1);
    assert_eq!(authoritative_shards(&shards, exec_id).await, vec![TARGET]);
}

/// A scanner on a node whose DR generation is stale writes nothing (issue
/// #1839).
///
/// A stale source fence refuses the claim, so the record keeps its
/// `updated_at` and `attempts`. A stale target fence refuses the activation.
/// The record then stays `COMMITTED` with one attempt and no audit row, and
/// the target copy stays `MIGRATING`.
///
/// The fence registry is process-global, and a pinned shard with no
/// generation row fails closed. So this test pins shards 40 and 41, which no
/// other test uses, and holds the registry lock of `cross_region_dr_tests`.
#[tokio::test]
async fn a_fenced_scanner_writes_nothing_on_a_shard_it_lost() {
    use autumn_harvest::replication::{
        FenceRegistry, ShardGeneration, bump_generation, ensure_generation_row,
    };

    #[derive(diesel::QueryableByName)]
    struct Stamp {
        #[diesel(sql_type = diesel::sql_types::Timestamptz)]
        #[diesel(deserialize_as = autumn_harvest::time::sql::SqlTimestamp)]
        updated_at: jiff::Timestamp,
    }

    const FROM: ShardId = ShardId::new(40);
    const TO: ShardId = ShardId::new(41);

    let _fence_serial = crate::cross_region_dr_tests::registry_guard().await;
    let (from_url, c1) = setup_isolated_db().await;
    let (to_url, c2) = setup_isolated_db().await;
    let _containers: Vec<_> = c1.into_iter().chain(c2).collect();
    let pool = ShardedDbPool::from_map(
        [(FROM, build_pool(&from_url)), (TO, build_pool(&to_url))]
            .into_iter()
            .collect(),
        FROM,
    );
    let (mut source, mut target) = (connect(&from_url).await, connect(&to_url).await);
    ensure_generation_row(&mut source, FROM)
        .await
        .expect("source row");
    ensure_generation_row(&mut target, TO)
        .await
        .expect("target row");

    let exec_id = insert_execution_with_id(
        &mut source,
        "entity_flow",
        "entity-fenced",
        ExecutionId::new_for_shard(FROM),
        FROM,
    )
    .await;
    append_history(
        &mut source,
        exec_id,
        &[
            started(json!({"seed": 1})),
            WorkflowEvent::TimerStarted {
                timer_id: autumn_harvest::types::TimerId::new("wake"),
                duration_secs: 604_800,
            },
        ],
    )
    .await;
    park_on_timer(&mut source, exec_id).await;
    begin_migration(&mut source, exec_id, FROM, TO)
        .await
        .expect("begin");
    stage_copy(&mut source, &mut target, exec_id, TO)
        .await
        .expect("stage");
    verify_target_copy(&mut source, &mut target, exec_id, &codecs())
        .await
        .expect("verify");
    assert!(
        commit_cutover(&mut source, exec_id, TO)
            .await
            .expect("cutover")
    );
    age_migration(&mut source, exec_id, 7200).await;

    let stamp = async |conn: &mut AsyncPgConnection| -> jiff::Timestamp {
        diesel::sql_query("SELECT updated_at FROM harvest_shard_migrations WHERE execution_id = $1")
            .bind::<diesel::sql_types::Uuid, _>(exec_id.as_uuid())
            .get_result::<Stamp>(conn)
            .await
            .expect("stamp")
            .updated_at
    };
    let grace = std::time::Duration::from_secs(60);

    // A stale source: the claim is refused and nothing moves.
    FenceRegistry::clear();
    FenceRegistry::register(FROM, ShardGeneration::new(0)).expect("pin the source");
    FenceRegistry::register(TO, ShardGeneration::new(0)).expect("pin the target");
    bump_generation(&mut source, FROM, "promote", "test")
        .await
        .expect("fence the source");
    let before = stamp(&mut source).await;
    let refused = resume_stalled_cutovers(&pool, FROM, grace, 10).await;
    assert!(
        matches!(refused, Err(HarvestError::ShardFenced { .. })),
        "{refused:?}"
    );
    assert_eq!(
        stamp(&mut source).await,
        before,
        "no claim on a fenced source"
    );
    assert_eq!(attempts_of(&mut source, exec_id).await, 0);
    assert_eq!(
        phase_of(&mut source, exec_id).await,
        MigrationPhase::Committed
    );

    // A current source but a stale target: the activation is refused.
    FenceRegistry::clear();
    FenceRegistry::register(FROM, ShardGeneration::new(1)).expect("pin the source");
    FenceRegistry::register(TO, ShardGeneration::new(0)).expect("pin the target");
    bump_generation(&mut target, TO, "promote", "test")
        .await
        .expect("fence the target");
    let outcomes = resume_stalled_cutovers(&pool, FROM, grace, 10).await;
    FenceRegistry::clear();
    let outcomes = outcomes.expect("the pass itself runs");
    assert!(
        matches!(outcomes.as_slice(), [MigrationOutcome::Aborted { .. }]),
        "{outcomes:?}"
    );
    assert_eq!(
        phase_of(&mut source, exec_id).await,
        MigrationPhase::Committed
    );
    assert_eq!(attempts_of(&mut source, exec_id).await, 1);
    assert_eq!(auto_resume_audits(&mut source, exec_id).await, 0);
    assert_eq!(
        state_of(&mut target, exec_id).await.as_deref(),
        Some("MIGRATING"),
        "a fenced target is never activated"
    );
}
