#![cfg(feature = "db")]
//! Issue #1146: shard-placement-aware resolution for `workflow_id`-addressed
//! external signal/cancel.
//!
//! Issue #751 resolves a `(workflow_name, workflow_id)` target's owning shard
//! by *re-deriving* `ShardRouter::pick_for_new_workflow`. That is a prediction
//! of where a **new** workflow would go, not an observation of where an
//! **existing** one lives. The two diverge in exactly two ways:
//!
//! 1. **Explicit shard placement (issue #697).** A workflow started under
//!    `ShardPlacement::Shard`/`ResidencyKey` is pinned to a shard the pure
//!    hash may never compute.
//! 2. **Writable-set drift.** `pick_writable` re-hashes over the *current*
//!    `writable_shards` when the readable-set hash lands outside it. So
//!    draining a shard can move where the same business key resolves *after*
//!    a workflow was already placed there.
//!
//! In both cases a `workflow_id`-addressed signal/cancel resolved to the wrong
//! shard, found nothing, and reported `target_unknown` while the target was running.
//! These tests fix the resolution rule. Fan out across every expected shard.
//! Merge with the canonical `execution::select_resolved_run` ranking. Treat a
//! shard that could not be inspected as *indeterminate*, not as "not there".
//!
//! Every test in this file uses **two genuinely separate Postgres databases**,
//! one per logical shard. A single physical database mocked as two shards
//! cannot distinguish "found by fanning out" from "found because both shards
//! are the same table". `external_target_location`'s own `#[cfg(test)]` module
//! unit-tests the pure merge/expected-shard rules, so this file does not
//! duplicate them.

use autumn_harvest::error::HarvestError;
use autumn_harvest::event::WorkflowEvent;
use autumn_harvest::external_target_location::{TargetLocation, resolve_location_by_workflow_id};
use autumn_harvest::info::WorkflowInfo;
use autumn_harvest::models::{NewWorkflowExecution, WorkflowExecution};
use autumn_harvest::schema::harvest_workflow_executions;
use autumn_harvest::schema::harvest_workflow_executions_ext;
use autumn_harvest::shard::{ShardRouter, ShardedDbPool};
use autumn_harvest::store;
use autumn_harvest::table_split::SetExt;
use autumn_harvest::types::{
    ExecutionId, ExternalCancelId, ExternalSignalId, ExternalTarget, ShardId,
};
use autumn_harvest::worker::{DbPool, Worker, WorkerRuntimeConfig};
use autumn_harvest::{
    HarvestBuilder, StartWorkflowParams, WorkerConfig, WorkflowContext,
    start_or_load_workflow_execution,
};
use jiff_diesel::ToDiesel;

use diesel::prelude::*;
use diesel_async::AsyncPgConnection;
use diesel_async::RunQueryDsl;
use diesel_async::SimpleAsyncConnection;
use diesel_async::pooled_connection::AsyncDieselConnectionManager;
use std::collections::BTreeMap;
use std::pin::Pin;
use std::sync::Arc;
use std::time::Duration;
use testcontainers::ContainerAsync;
use testcontainers::ImageExt;
use testcontainers_modules::postgres::Postgres;
use testcontainers_modules::testcontainers::runners::AsyncRunner;

/// `GLOBAL_SHARD_ROUTER` / `GLOBAL_SHARDED_POOL` are process-global statics
/// shared by every test file compiled into the one `integration` binary, and
/// every test here installs its own. Serialize the whole file against itself
/// exactly as `workflow_id_targeted_tests.rs` does.
static TEST_MUTEX: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());

fn init_sql() -> Vec<u8> {
    autumn_harvest::test_init_sql().as_bytes().to_vec()
}

fn rewrite_pg_db(base: &str, db: &str) -> String {
    let after_scheme = base.find("://").map_or(0, |i| i + 3);
    let rest = &base[after_scheme..];
    let (authority, tail) = rest
        .find('/')
        .map_or((rest, ""), |i| (&rest[..i], &rest[i + 1..]));
    let query = tail.find('?').map_or("", |i| &tail[i..]);
    format!("{}{}/{}{}", &base[..after_scheme], authority, db, query)
}

/// One physically distinct database, migrated and ready.
async fn setup_one_database() -> (String, Option<ContainerAsync<Postgres>>) {
    let _ = tracing_subscriber::fmt()
        .with_env_filter(tracing_subscriber::EnvFilter::from_default_env())
        .try_init();

    if let Ok(base_url) = std::env::var("HARVEST_TEST_DATABASE_URL") {
        let db_name = format!("harvest1146_{}", uuid::Uuid::new_v4().simple());
        let mut admin = <AsyncPgConnection as diesel_async::AsyncConnection>::establish(&base_url)
            .await
            .expect("failed to connect to HARVEST_TEST_DATABASE_URL base");
        admin
            .batch_execute(&format!("CREATE DATABASE \"{db_name}\""))
            .await
            .expect("failed to create per-test database");
        let new_url = rewrite_pg_db(&base_url, &db_name);
        let mut conn = <AsyncPgConnection as diesel_async::AsyncConnection>::establish(&new_url)
            .await
            .expect("failed to connect to per-test database");
        conn.batch_execute(&autumn_harvest::test_init_sql())
            .await
            .expect("failed to apply migrations to per-test database");
        return (new_url, None);
    }

    let container = Postgres::default()
        .with_init_sql(init_sql())
        .with_tag("16")
        .start()
        .await
        .expect("failed to start Postgres container");
    let host = container
        .get_host()
        .await
        .expect("failed to get container host");
    let port = container
        .get_host_port_ipv4(5432)
        .await
        .expect("failed to get container port");
    (
        format!("postgres://postgres:postgres@{host}:{port}/postgres"),
        Some(container),
    )
}

fn build_test_pool(database_url: &str) -> DbPool {
    build_pool_with_max_size(database_url, 8)
}

fn build_pool_with_max_size(database_url: &str, max_size: usize) -> DbPool {
    let manager = AsyncDieselConnectionManager::<AsyncPgConnection>::new(database_url);
    deadpool::managed::Pool::builder(manager)
        .max_size(max_size)
        .build()
        .expect("failed to build test pool")
}

/// Two logical shards backed by two **physically separate** databases.
struct TwoShards {
    urls: BTreeMap<ShardId, String>,
    pools: BTreeMap<ShardId, DbPool>,
    _containers: Vec<ContainerAsync<Postgres>>,
}

impl TwoShards {
    async fn start() -> Self {
        let mut urls = BTreeMap::new();
        let mut pools = BTreeMap::new();
        let mut containers = Vec::new();
        for shard in [ShardId::new(0), ShardId::new(1)] {
            let (url, container) = setup_one_database().await;
            pools.insert(shard, build_test_pool(&url));
            urls.insert(shard, url);
            if let Some(c) = container {
                containers.push(c);
            }
        }
        Self {
            urls,
            pools,
            _containers: containers,
        }
    }

    fn sharded_pool(&self) -> ShardedDbPool {
        ShardedDbPool::from_map(self.pools.clone(), ShardId::new(0))
    }

    /// A sharded pool that is deliberately missing `shard` — the "this process
    /// has no pool for a shard the router knows about" case.
    fn sharded_pool_without(&self, shard: ShardId) -> ShardedDbPool {
        let mut pools = self.pools.clone();
        pools.remove(&shard);
        ShardedDbPool::from_map(pools, ShardId::new(0))
    }

    async fn conn(&self, shard: ShardId) -> AsyncPgConnection {
        <AsyncPgConnection as diesel_async::AsyncConnection>::establish(&self.urls[&shard])
            .await
            .expect("connect to shard database")
    }
}

/// Restores the process-global router/pool to the single-shard default on drop.
///
/// `install_global_router` and `ShardedDbPool::from_map` both write process
/// globals shared by every test file in the one `integration` binary. This
/// file installs a two-shard topology backed by databases it then drops. A
/// sibling file that assumes the single-shard default, such as
/// `cross_type_continue_as_new_tests`, would otherwise inherit a two-shard
/// router pointing at dead pools. `workflow_id_targeted_tests::build_e2e_worker`
/// defends itself by re-installing on entry. This guard restores on exit, so
/// neither side has to.
struct GlobalTopologyGuard {
    restore_pool: DbPool,
}

impl GlobalTopologyGuard {
    /// `restore_pool` becomes the single shard's pool once the guard drops.
    ///
    /// It must outlive the databases this test created. So pass a pool the
    /// caller keeps alive. Any live pool will do, since nothing reads it after
    /// the test.
    const fn new(restore_pool: DbPool) -> Self {
        Self { restore_pool }
    }
}

impl Drop for GlobalTopologyGuard {
    fn drop(&mut self) {
        autumn_harvest::shard::install_global_router(ShardRouter::single());
        let _ = ShardedDbPool::single(self.restore_pool.clone());
    }
}

fn two_shard_router() -> ShardRouter {
    ShardRouter::new(
        vec![ShardId::new(0), ShardId::new(1)],
        vec![ShardId::new(0), ShardId::new(1)],
        ShardId::new(0),
    )
}

/// Insert a bare execution row in `state` directly. Mirrors
/// `workflow_id_targeted_tests::insert_running_row`, parameterised on state so
/// a stale terminal run can be planted alongside a live one.
async fn insert_row_in_state(
    conn: &mut AsyncPgConnection,
    workflow_name: &str,
    workflow_id: &str,
    exec_id: ExecutionId,
    state: &str,
) {
    let row = NewWorkflowExecution {
        quota_key: None,
        continued_from_exec_id: None,
        first_exec_id: None,
        id: exec_id.as_uuid(),
        workflow_name,
        workflow_id,
        run_id: uuid::Uuid::new_v4(),
        shard_id: exec_id.shard().as_i32(),
        input: serde_json::json!({}).into(),
        parent_id: None,
        queue_name: "default",
        execution_timeout: None,
        deadline_at: None,
        chain_execution_timeout: None,
        chain_deadline_at: None,
        memo: None,
        search_attrs: None,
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
        .expect("insert execution row");
    if state != "RUNNING" {
        diesel::update(harvest_workflow_executions::table.find(exec_id.as_uuid()))
            .set(harvest_workflow_executions::state.eq(state))
            .execute(conn)
            .await
            .expect("set execution state");
    }
}

async fn insert_running_row(
    conn: &mut AsyncPgConnection,
    workflow_name: &str,
    workflow_id: &str,
    exec_id: ExecutionId,
) {
    insert_row_in_state(conn, workflow_name, workflow_id, exec_id, "RUNNING").await;
}

/// [`insert_running_row`], with a parent-close cascade wired up via
/// `parent_id` and `parent_close_policy`. Issue #1323 regression: a
/// cascade-closed child on a shard this process has no pool for at all.
async fn insert_running_child_row(
    conn: &mut AsyncPgConnection,
    workflow_name: &str,
    workflow_id: &str,
    exec_id: ExecutionId,
    parent_id: ExecutionId,
    parent_close_policy: &str,
) {
    let row = NewWorkflowExecution {
        quota_key: None,
        continued_from_exec_id: None,
        first_exec_id: None,
        id: exec_id.as_uuid(),
        workflow_name,
        workflow_id,
        run_id: uuid::Uuid::new_v4(),
        shard_id: exec_id.shard().as_i32(),
        input: serde_json::json!({}).into(),
        parent_id: Some(parent_id.as_uuid()),
        queue_name: "default",
        execution_timeout: None,
        deadline_at: None,
        chain_execution_timeout: None,
        chain_deadline_at: None,
        memo: None,
        search_attrs: None,
        assigned_build_id: None,
        parent_close_policy: Some(parent_close_policy.to_string()),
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
        .expect("insert child execution row");
}

async fn load_execution(conn: &mut AsyncPgConnection, exec_id: ExecutionId) -> WorkflowExecution {
    harvest_workflow_executions::table
        .find(exec_id.as_uuid())
        .select(WorkflowExecution::as_select())
        .first(conn)
        .await
        .expect("load execution")
}

/// The `reason_code` of the caller's `ExternalSignalFailed`, if it has one.
async fn failed_signal_reason(
    conn: &mut AsyncPgConnection,
    exec_id: ExecutionId,
) -> Option<String> {
    store::load_history(conn, exec_id)
        .await
        .expect("load caller history")
        .events
        .into_iter()
        .find_map(|e| match e {
            WorkflowEvent::ExternalSignalFailed { reason_code, .. } => Some(reason_code),
            _ => None,
        })
}

async fn history_event_types(conn: &mut AsyncPgConnection, exec_id: ExecutionId) -> Vec<String> {
    store::load_history(conn, exec_id)
        .await
        .expect("load caller history")
        .events
        .iter()
        .map(|e| e.type_name().to_string())
        .collect()
}

/// A business key whose rendezvous hash under `router` lands on `to`.
///
/// Pinning its execution anywhere else is then a genuine
/// hash-vs-placement divergence, not a coincidence.
fn key_hashing_to(router: &ShardRouter, workflow_name: &str, prefix: &str, to: ShardId) -> String {
    (0..10_000)
        .map(|n| format!("{prefix}-{n}"))
        .find(|id| router.pick_for_new_workflow(workflow_name, id) == to)
        .expect("some id in 10k must hash to the requested shard")
}

// ─────────────────────────────────────────────────────────────────────────
// 2. Fan-out resolution against two real shard databases
// ─────────────────────────────────────────────────────────────────────────

#[tokio::test]
async fn fanout_finds_a_target_pinned_off_its_hash_shard() {
    let _guard = TEST_MUTEX.lock().await;
    let shards = TwoShards::start().await;
    let router = two_shard_router();
    autumn_harvest::shard::install_global_router(router.clone());
    let _topology = GlobalTopologyGuard::new(shards.pools[&ShardId::new(0)].clone());
    let sharded = shards.sharded_pool();

    // A key the hash places on shard 0 …
    let workflow_id = key_hashing_to(&router, "pinned_entity", "pin", ShardId::new(0));
    // … whose workflow was started with an explicit `ShardPlacement::Shard(1)`
    // pin, so it actually lives on shard 1.
    let pinned = ExecutionId::new_for_shard(ShardId::new(1));
    let mut conn1 = shards.conn(ShardId::new(1)).await;
    insert_running_row(&mut conn1, "pinned_entity", &workflow_id, pinned).await;

    // The pre-#1146 hash resolution points at the WRONG shard …
    assert_eq!(
        autumn_harvest::shard::external_target_owning_shard(&ExternalTarget::WorkflowId {
            workflow_name: "pinned_entity".to_string(),
            workflow_id: workflow_id.clone(),
        }),
        Some(ShardId::new(0)),
        "test setup: the hash must predict shard 0 for this key"
    );

    // … and the placement-aware resolution finds where it really is.
    let placement =
        resolve_location_by_workflow_id(&sharded, Some(&router), "pinned_entity", &workflow_id)
            .await;
    match placement {
        TargetLocation::Found { shard, run, .. } => {
            assert_eq!(shard, ShardId::new(1));
            assert_eq!(run.exec_id, pinned);
        }
        other => panic!("expected the pinned run on shard 1, got {other:?}"),
    }
}

#[tokio::test]
async fn fanout_finds_a_run_left_behind_by_a_writable_set_change() {
    let _guard = TEST_MUTEX.lock().await;
    let shards = TwoShards::start().await;

    // Placed while both shards were writable.
    let placing_router = two_shard_router();
    let workflow_id = key_hashing_to(&placing_router, "drained_entity", "drain", ShardId::new(1));
    let placed = ExecutionId::new_for_shard(ShardId::new(1));
    let mut conn1 = shards.conn(ShardId::new(1)).await;
    insert_running_row(&mut conn1, "drained_entity", &workflow_id, placed).await;

    // Shard 1 is later drained out of the writable set: still readable, no
    // longer taking new work. `pick_for_new_workflow` now re-hashes over the
    // writable subset and answers shard 0 for the SAME key.
    let drained_router = ShardRouter::new(
        vec![ShardId::new(0), ShardId::new(1)],
        vec![ShardId::new(0)],
        ShardId::new(0),
    );
    autumn_harvest::shard::install_global_router(drained_router.clone());
    let _topology = GlobalTopologyGuard::new(shards.pools[&ShardId::new(0)].clone());
    assert_eq!(
        drained_router.pick_for_new_workflow("drained_entity", &workflow_id),
        ShardId::new(0),
        "test setup: draining shard 1 must move where this key hashes"
    );

    let placement = resolve_location_by_workflow_id(
        &shards.sharded_pool(),
        Some(&drained_router),
        "drained_entity",
        &workflow_id,
    )
    .await;
    match placement {
        TargetLocation::Found { shard, .. } => assert_eq!(
            shard,
            ShardId::new(1),
            "the run is still on the drained shard and must still be found there"
        ),
        other => panic!("expected the run on the drained shard 1, got {other:?}"),
    }
}

#[tokio::test]
async fn fanout_prefers_the_live_run_over_a_stale_terminal_on_the_hash_shard() {
    let _guard = TEST_MUTEX.lock().await;
    let shards = TwoShards::start().await;
    let router = two_shard_router();
    autumn_harvest::shard::install_global_router(router.clone());
    let _topology = GlobalTopologyGuard::new(shards.pools[&ShardId::new(0)].clone());

    let workflow_id = key_hashing_to(&router, "entity_wf", "stale", ShardId::new(0));
    // A completed run of the same key on the hash shard …
    let stale = ExecutionId::new_for_shard(ShardId::new(0));
    let mut conn0 = shards.conn(ShardId::new(0)).await;
    insert_row_in_state(&mut conn0, "entity_wf", &workflow_id, stale, "COMPLETED").await;
    // … and the live one, pinned elsewhere.
    let live = ExecutionId::new_for_shard(ShardId::new(1));
    let mut conn1 = shards.conn(ShardId::new(1)).await;
    insert_running_row(&mut conn1, "entity_wf", &workflow_id, live).await;

    let placement = resolve_location_by_workflow_id(
        &shards.sharded_pool(),
        Some(&router),
        "entity_wf",
        &workflow_id,
    )
    .await;
    match placement {
        TargetLocation::Found { shard, run, .. } => {
            assert_eq!(shard, ShardId::new(1));
            assert_eq!(
                run.exec_id, live,
                "the LIVE run must win, not the stale one"
            );
        }
        other => panic!("expected the live run on shard 1, got {other:?}"),
    }
}

#[tokio::test]
async fn fanout_is_indeterminate_when_an_expected_shard_has_no_pool() {
    let _guard = TEST_MUTEX.lock().await;
    let shards = TwoShards::start().await;
    let router = two_shard_router();
    autumn_harvest::shard::install_global_router(router.clone());
    let _topology = GlobalTopologyGuard::new(shards.pools[&ShardId::new(0)].clone());

    let placement = resolve_location_by_workflow_id(
        &shards.sharded_pool_without(ShardId::new(1)),
        Some(&router),
        "absent_wf",
        "nowhere-1",
    )
    .await;
    match placement {
        TargetLocation::Indeterminate { uninspected } => {
            assert_eq!(uninspected.len(), 1);
            assert_eq!(uninspected[0].shard, ShardId::new(1));
        }
        other => panic!("expected Indeterminate for the un-poolable shard, got {other:?}"),
    }
}

#[tokio::test]
async fn fanout_reports_not_found_when_every_shard_answered_and_none_holds_the_key() {
    let _guard = TEST_MUTEX.lock().await;
    let shards = TwoShards::start().await;
    let router = two_shard_router();
    autumn_harvest::shard::install_global_router(router.clone());
    let _topology = GlobalTopologyGuard::new(shards.pools[&ShardId::new(0)].clone());

    assert_eq!(
        resolve_location_by_workflow_id(
            &shards.sharded_pool(),
            Some(&router),
            "absent_wf",
            "nowhere-1"
        )
        .await,
        TargetLocation::NotFound
    );
}

// ─────────────────────────────────────────────────────────────────────────
// 3. End-to-end through the outbox scanners (the issue's actual symptom)
// ─────────────────────────────────────────────────────────────────────────

/// Seed a caller on shard 0 whose history holds a pending
/// `ExternalSignalRequested` addressed to `(workflow_name, workflow_id)`.
async fn seed_signal_caller(
    conn: &mut AsyncPgConnection,
    caller: ExecutionId,
    caller_id: &str,
    target_name: &str,
    target_id: &str,
) -> ExternalSignalId {
    seed_signal_caller_with_key(conn, caller, caller_id, target_name, target_id, None).await
}

/// [`seed_signal_caller`], with an opt-in idempotency key on the recorded
/// `ExternalSignalRequested` (issue #1318).
async fn seed_signal_caller_with_key(
    conn: &mut AsyncPgConnection,
    caller: ExecutionId,
    caller_id: &str,
    target_name: &str,
    target_id: &str,
    idempotency_key: Option<&str>,
) -> ExternalSignalId {
    insert_running_row(conn, "by_id_caller", caller_id, caller).await;
    let signal_id = ExternalSignalId::new();
    store::append_events(
        conn,
        caller,
        &[
            WorkflowEvent::workflow_started(serde_json::json!({}), jiff::Timestamp::now()),
            WorkflowEvent::ExternalSignalRequested {
                signal_id,
                target: ExternalTarget::WorkflowId {
                    workflow_name: target_name.to_string(),
                    workflow_id: target_id.to_string(),
                },
                signal_name: "ping".to_string(),
                payload: serde_json::json!({"hello": "world"}),
                idempotency_key: idempotency_key.map(str::to_string),
            },
        ],
        1,
    )
    .await
    .expect("seed caller history");
    signal_id
}

#[tokio::test]
async fn outbox_signal_by_id_reaches_a_target_pinned_off_its_hash_shard() {
    let _guard = TEST_MUTEX.lock().await;
    let shards = TwoShards::start().await;
    let router = two_shard_router();
    autumn_harvest::shard::install_global_router(router.clone());
    let _topology = GlobalTopologyGuard::new(shards.pools[&ShardId::new(0)].clone());
    let sharded = shards.sharded_pool();

    // Caller on shard 0. The target key hashes to shard 0 too, but the target
    // is pinned on shard 1. Pre-#1146, the outbox looked only at shard 0, found
    // nothing, and failed the signal `target_unknown` once the grace window
    // expired.
    let workflow_id = key_hashing_to(&router, "pinned_target_wf", "e2e-sig", ShardId::new(0));
    let target = ExecutionId::new_for_shard(ShardId::new(1));
    let mut conn1 = shards.conn(ShardId::new(1)).await;
    insert_running_row(&mut conn1, "pinned_target_wf", &workflow_id, target).await;
    store::append_events(
        &mut conn1,
        target,
        &[WorkflowEvent::workflow_started(
            serde_json::json!({}),
            jiff::Timestamp::now(),
        )],
        1,
    )
    .await
    .expect("seed target history");

    let caller = ExecutionId::new_for_shard(ShardId::new(0));
    let mut caller_conn = shards.conn(ShardId::new(0)).await;
    let signal_id = seed_signal_caller(
        &mut caller_conn,
        caller,
        "e2e-sig-caller",
        "pinned_target_wf",
        &workflow_id,
    )
    .await;

    let metrics = autumn_harvest::telemetry::NoOpMetrics;
    let processed = autumn_harvest::timeout::enforce_external_signals_outbox(
        &mut caller_conn,
        &metrics,
        // Grace window already expired: pre-#1146 this is precisely when the
        // wrong-shard resolution became a durable `target_unknown` failure.
        Duration::from_millis(0),
        &Some(sharded),
        &[ShardId::new(0)],
        &autumn_harvest::payload_codec::PayloadCodecs::default(),
    )
    .await
    .expect("signal outbox sweep should succeed");
    assert_eq!(processed, 1, "the by-id signal must be resolved this sweep");

    let types = history_event_types(&mut caller_conn, caller).await;
    assert!(
        types.contains(&"ExternalSignalDelivered".to_string()),
        "the pinned target is running and must receive the signal; got {types:?}"
    );

    // And the signal is genuinely queued on the TARGET's database.
    let pending = autumn_harvest::signal::load_pending_signals(&conn1, target)
        .await
        .expect("load pending signals on the target shard");
    assert_eq!(
        pending.len(),
        1,
        "signal must be queued against the pinned run"
    );
    let _ = signal_id;
}

#[tokio::test]
async fn outbox_cancel_by_id_reaches_a_target_pinned_off_its_hash_shard() {
    let _guard = TEST_MUTEX.lock().await;
    let shards = TwoShards::start().await;
    let router = two_shard_router();
    autumn_harvest::shard::install_global_router(router.clone());
    let _topology = GlobalTopologyGuard::new(shards.pools[&ShardId::new(0)].clone());
    let sharded = shards.sharded_pool();

    let workflow_id = key_hashing_to(&router, "pinned_cancel_wf", "e2e-can", ShardId::new(0));
    let target = ExecutionId::new_for_shard(ShardId::new(1));
    let mut conn1 = shards.conn(ShardId::new(1)).await;
    insert_running_row(&mut conn1, "pinned_cancel_wf", &workflow_id, target).await;
    store::append_events(
        &mut conn1,
        target,
        &[WorkflowEvent::workflow_started(
            serde_json::json!({}),
            jiff::Timestamp::now(),
        )],
        1,
    )
    .await
    .expect("seed target history");

    let caller = ExecutionId::new_for_shard(ShardId::new(0));
    let mut caller_conn = shards.conn(ShardId::new(0)).await;
    insert_running_row(&mut caller_conn, "by_id_caller", "e2e-can-caller", caller).await;
    let cancel_id = ExternalCancelId::new();
    store::append_events(
        &mut caller_conn,
        caller,
        &[
            WorkflowEvent::workflow_started(serde_json::json!({}), jiff::Timestamp::now()),
            WorkflowEvent::ExternalCancelRequested {
                cancel_id,
                target: ExternalTarget::WorkflowId {
                    workflow_name: "pinned_cancel_wf".to_string(),
                    workflow_id: workflow_id.clone(),
                },
            },
        ],
        1,
    )
    .await
    .expect("seed caller history");

    let metrics = autumn_harvest::telemetry::NoOpMetrics;
    let codecs = autumn_harvest::payload_codec::PayloadCodecs::default();
    autumn_harvest::timeout::enforce_external_cancels_outbox(
        &mut caller_conn,
        &metrics,
        Duration::from_millis(0),
        &Some(sharded),
        &[ShardId::new(0)],
        &codecs,
    )
    .await
    .expect("cancel outbox sweep should succeed");
    assert_eq!(
        load_execution(&mut conn1, target).await.state,
        "CANCELLED",
        "the cancel must land on the pinned target's own database"
    );

    // The report comes from the NEXT fan-out, not the one that cancelled
    // (issue #1313). What this test is about is unchanged: the pinned target
    // is reached and cancelled, and the caller records delivery rather than
    // `target_unknown`.
    let processed = autumn_harvest::timeout::enforce_external_cancels_outbox(
        &mut caller_conn,
        &metrics,
        Duration::from_millis(0),
        &Some(shards.sharded_pool()),
        &[ShardId::new(0)],
        &codecs,
    )
    .await
    .expect("second cancel outbox sweep should succeed");
    assert_eq!(
        processed, 1,
        "the by-id cancel must be resolved by this sweep"
    );

    let types = history_event_types(&mut caller_conn, caller).await;
    assert!(
        types.contains(&"ExternalCancelDelivered".to_string()),
        "the pinned target must be cancelled, not reported unknown; got {types:?}"
    );
}

#[tokio::test]
async fn outbox_never_reports_target_unknown_while_a_shard_cannot_be_inspected() {
    let _guard = TEST_MUTEX.lock().await;
    let shards = TwoShards::start().await;
    let router = two_shard_router();
    autumn_harvest::shard::install_global_router(router.clone());
    let _topology = GlobalTopologyGuard::new(shards.pools[&ShardId::new(0)].clone());
    // The router knows shard 1; this process has no pool for it. The target
    // could be there, so the sweep must leave the request pending.
    let degraded = shards.sharded_pool_without(ShardId::new(1));

    // Pin the key to the caller's own (poolful) shard. Without this, the test
    // could pass against the UNFIXED engine. A key hashing to shard 1 would hit
    // the pre-#1146 "target shard has no pool -> leave pending" branch. It
    // would record no failure either, for entirely the wrong reason.
    let workflow_id = key_hashing_to(
        &router,
        "unreachable_target_wf",
        "degraded",
        ShardId::new(0),
    );
    let caller = ExecutionId::new_for_shard(ShardId::new(0));
    let mut caller_conn = shards.conn(ShardId::new(0)).await;
    seed_signal_caller(
        &mut caller_conn,
        caller,
        "degraded-caller",
        "unreachable_target_wf",
        &workflow_id,
    )
    .await;

    let metrics = autumn_harvest::telemetry::NoOpMetrics;
    autumn_harvest::timeout::enforce_external_signals_outbox(
        &mut caller_conn,
        &metrics,
        // Grace window fully expired. The ONLY thing between this request and
        // a permanent `target_unknown` is the fan-out refusing to conclude
        // "not found" from an incomplete inspection.
        Duration::from_millis(0),
        &Some(degraded),
        &[ShardId::new(0)],
        &autumn_harvest::payload_codec::PayloadCodecs::default(),
    )
    .await
    .expect("signal outbox sweep should succeed");

    let types = history_event_types(&mut caller_conn, caller).await;
    assert!(
        types.contains(&"ExternalSignalRequested".to_string()),
        "positive control: the request itself must still be in the caller's \
         history, so the negative assertions below are read against a history \
         that actually loaded; got {types:?}"
    );
    assert!(
        !types.contains(&"ExternalSignalFailed".to_string()),
        "an un-inspectable shard must never be turned into a durable \
         `target_unknown` failure; got {types:?}"
    );
    assert!(
        !types.contains(&"ExternalSignalDelivered".to_string()),
        "nothing was delivered either — the request stays pending for a retry"
    );
}

/// Captures the issue #1307 by-id observability calls a sweep makes, so a
/// test can assert on them without a real metrics backend.
#[derive(Default)]
struct SpyMetrics {
    indeterminate_shards: std::sync::Mutex<Vec<(u16, String)>>,
    signal_oldest_pending_age: std::sync::Mutex<Vec<f64>>,
}

impl autumn_harvest::telemetry::MetricsRecorder for SpyMetrics {
    fn record_external_by_id_indeterminate_shard(&self, shard: u16, kind: &str) {
        self.indeterminate_shards
            .lock()
            .unwrap()
            .push((shard, kind.to_string()));
    }

    fn record_external_signal_by_id_oldest_pending_indeterminate_age(&self, age_secs: f64) {
        self.signal_oldest_pending_age
            .lock()
            .unwrap()
            .push(age_secs);
    }
}

#[tokio::test]
async fn outbox_records_indeterminate_shard_metric_and_oldest_pending_age() {
    // Same setup as `outbox_never_reports_target_unknown_while_a_shard_cannot_be_inspected`
    // (issue #1146): the router knows shard 1, this process has no pool for
    // it. Issue #1307 adds the metrics that let an operator see this without
    // grepping for the `by-id target resolution inconclusive` warning.
    let _guard = TEST_MUTEX.lock().await;
    let shards = TwoShards::start().await;
    let router = two_shard_router();
    autumn_harvest::shard::install_global_router(router.clone());
    let _topology = GlobalTopologyGuard::new(shards.pools[&ShardId::new(0)].clone());
    let degraded = shards.sharded_pool_without(ShardId::new(1));

    let workflow_id = key_hashing_to(&router, "metric_target_wf", "degraded-m", ShardId::new(0));
    let caller = ExecutionId::new_for_shard(ShardId::new(0));
    let mut caller_conn = shards.conn(ShardId::new(0)).await;
    seed_signal_caller(
        &mut caller_conn,
        caller,
        "degraded-m-caller",
        "metric_target_wf",
        &workflow_id,
    )
    .await;

    let metrics = SpyMetrics::default();
    autumn_harvest::timeout::enforce_external_signals_outbox(
        &mut caller_conn,
        &metrics,
        Duration::from_millis(0),
        &Some(degraded),
        &[ShardId::new(0)],
        &autumn_harvest::payload_codec::PayloadCodecs::default(),
    )
    .await
    .expect("signal outbox sweep should succeed");

    let indeterminate = metrics.indeterminate_shards.lock().unwrap();
    assert!(
        indeterminate
            .iter()
            .any(|(shard, kind)| *shard == 1 && kind == "no_pool"),
        "shard 1 has no configured pool and must be counted `no_pool`; got {indeterminate:?}"
    );
    drop(indeterminate);

    let ages = metrics.signal_oldest_pending_age.lock().unwrap().clone();
    assert_eq!(ages.len(), 1, "the gauge is emitted exactly once per sweep");
    assert!(
        ages[0] >= 0.0,
        "a freshly seeded row's age must be non-negative; got {}",
        ages[0]
    );
}

#[tokio::test]
async fn outbox_still_reports_target_unknown_when_every_shard_answered() {
    let _guard = TEST_MUTEX.lock().await;
    let shards = TwoShards::start().await;
    let router = two_shard_router();
    autumn_harvest::shard::install_global_router(router.clone());
    let _topology = GlobalTopologyGuard::new(shards.pools[&ShardId::new(0)].clone());

    let caller = ExecutionId::new_for_shard(ShardId::new(0));
    let mut caller_conn = shards.conn(ShardId::new(0)).await;
    seed_signal_caller(
        &mut caller_conn,
        caller,
        "unknown-caller",
        "genuinely_absent_wf",
        "no-such-entity-1",
    )
    .await;

    let metrics = autumn_harvest::telemetry::NoOpMetrics;
    autumn_harvest::timeout::enforce_external_signals_outbox(
        &mut caller_conn,
        &metrics,
        Duration::from_millis(0),
        &Some(shards.sharded_pool()),
        &[ShardId::new(0)],
        &autumn_harvest::payload_codec::PayloadCodecs::default(),
    )
    .await
    .expect("signal outbox sweep should succeed");

    let types = history_event_types(&mut caller_conn, caller).await;
    assert!(
        types.contains(&"ExternalSignalFailed".to_string()),
        "a complete fan-out that finds nothing must still fail the request \
         after the grace window — #1146 must not make `target_unknown` \
         unreachable; got {types:?}"
    );
}

// ─────────────────────────────────────────────────────────────────────────
// 4. The #751 outcome matrix, reached over the placement-aware route
// ─────────────────────────────────────────────────────────────────────────
//
// Issue #751 gives signal and cancel deliberately OPPOSITE semantics for a
// target whose current run is already terminal. A dead target can never meet
// a signal's goal, so that is a genuine `not_running` failure. A cancel's
// goal, "nothing running under this key", is already met, so that is a no-op
// success. Both now arrive through `DeliveryRoute::CrossShard` and a remote
// connection, which is new code. So both are pinned here, not assumed from
// the #751 suite.

/// Seed a terminal-only run of `(name, id)` on shard 1 and a caller on shard 0.
async fn seed_terminal_target_on_shard_one(
    shards: &TwoShards,
    router: &ShardRouter,
    workflow_name: &str,
    prefix: &str,
) -> (String, ExecutionId, ExecutionId) {
    let workflow_id = key_hashing_to(router, workflow_name, prefix, ShardId::new(0));
    let target = ExecutionId::new_for_shard(ShardId::new(1));
    let mut conn1 = shards.conn(ShardId::new(1)).await;
    insert_row_in_state(&mut conn1, workflow_name, &workflow_id, target, "COMPLETED").await;
    (
        workflow_id,
        target,
        ExecutionId::new_for_shard(ShardId::new(0)),
    )
}

#[tokio::test]
async fn outbox_signal_by_id_fails_not_running_against_a_terminal_run_on_another_shard() {
    let _guard = TEST_MUTEX.lock().await;
    let shards = TwoShards::start().await;
    let router = two_shard_router();
    autumn_harvest::shard::install_global_router(router.clone());
    let _topology = GlobalTopologyGuard::new(shards.pools[&ShardId::new(0)].clone());

    let (workflow_id, _target, caller) =
        seed_terminal_target_on_shard_one(&shards, &router, "terminal_sig_wf", "term-sig").await;

    let mut caller_conn = shards.conn(ShardId::new(0)).await;
    seed_signal_caller(
        &mut caller_conn,
        caller,
        "term-sig-caller",
        "terminal_sig_wf",
        &workflow_id,
    )
    .await;

    let metrics = autumn_harvest::telemetry::NoOpMetrics;
    autumn_harvest::timeout::enforce_external_signals_outbox(
        &mut caller_conn,
        &metrics,
        Duration::from_millis(0),
        &Some(shards.sharded_pool()),
        &[ShardId::new(0)],
        &autumn_harvest::payload_codec::PayloadCodecs::default(),
    )
    .await
    .expect("signal outbox sweep should succeed");

    let reason = failed_signal_reason(&mut caller_conn, caller).await;
    assert_eq!(
        reason.as_deref(),
        Some("not_running"),
        "a terminal current run found on ANOTHER shard is still a genuine \
         `not_running` failure (issue #751 AC4) — never `target_unknown`, which \
         would say we could not find it"
    );
}

#[tokio::test]
async fn outbox_cancel_by_id_is_a_no_op_success_against_a_terminal_run_on_another_shard() {
    let _guard = TEST_MUTEX.lock().await;
    let shards = TwoShards::start().await;
    let router = two_shard_router();
    autumn_harvest::shard::install_global_router(router.clone());
    let _topology = GlobalTopologyGuard::new(shards.pools[&ShardId::new(0)].clone());

    let (workflow_id, target, caller) =
        seed_terminal_target_on_shard_one(&shards, &router, "terminal_can_wf", "term-can").await;

    let mut caller_conn = shards.conn(ShardId::new(0)).await;
    insert_running_row(&mut caller_conn, "by_id_caller", "term-can-caller", caller).await;
    let cancel_id = ExternalCancelId::new();
    store::append_events(
        &mut caller_conn,
        caller,
        &[
            WorkflowEvent::workflow_started(serde_json::json!({}), jiff::Timestamp::now()),
            WorkflowEvent::ExternalCancelRequested {
                cancel_id,
                target: ExternalTarget::WorkflowId {
                    workflow_name: "terminal_can_wf".to_string(),
                    workflow_id: workflow_id.clone(),
                },
            },
        ],
        1,
    )
    .await
    .expect("seed caller history");

    let metrics = autumn_harvest::telemetry::NoOpMetrics;
    autumn_harvest::timeout::enforce_external_cancels_outbox(
        &mut caller_conn,
        &metrics,
        Duration::from_millis(0),
        &Some(shards.sharded_pool()),
        &[ShardId::new(0)],
        &autumn_harvest::payload_codec::PayloadCodecs::default(),
    )
    .await
    .expect("cancel outbox sweep should succeed");

    let types = history_event_types(&mut caller_conn, caller).await;
    assert!(
        types.contains(&"ExternalCancelDelivered".to_string()),
        "cancel of an already-terminal run is a no-op SUCCESS (issue #751 AC5), \
         the mirror image of the signal case above; got {types:?}"
    );
    let mut conn1 = shards.conn(ShardId::new(1)).await;
    assert_eq!(
        load_execution(&mut conn1, target).await.state,
        "COMPLETED",
        "a no-op success must not mutate the already-terminal target"
    );
}

#[tokio::test]
async fn outbox_cancel_by_id_never_reports_target_unknown_while_a_shard_cannot_be_inspected() {
    let _guard = TEST_MUTEX.lock().await;
    let shards = TwoShards::start().await;
    let router = two_shard_router();
    autumn_harvest::shard::install_global_router(router.clone());
    let _topology = GlobalTopologyGuard::new(shards.pools[&ShardId::new(0)].clone());

    // Exercises the cancel outbox's own `DeliveryRoute::Retry` arm, which
    // returns a six-element step tuple no other test reaches.
    let workflow_id = key_hashing_to(&router, "degraded_cancel_wf", "deg-can", ShardId::new(0));
    let caller = ExecutionId::new_for_shard(ShardId::new(0));
    let mut caller_conn = shards.conn(ShardId::new(0)).await;
    insert_running_row(&mut caller_conn, "by_id_caller", "deg-can-caller", caller).await;
    let cancel_id = ExternalCancelId::new();
    store::append_events(
        &mut caller_conn,
        caller,
        &[
            WorkflowEvent::workflow_started(serde_json::json!({}), jiff::Timestamp::now()),
            WorkflowEvent::ExternalCancelRequested {
                cancel_id,
                target: ExternalTarget::WorkflowId {
                    workflow_name: "degraded_cancel_wf".to_string(),
                    workflow_id: workflow_id.clone(),
                },
            },
        ],
        1,
    )
    .await
    .expect("seed caller history");

    let metrics = autumn_harvest::telemetry::NoOpMetrics;
    autumn_harvest::timeout::enforce_external_cancels_outbox(
        &mut caller_conn,
        &metrics,
        Duration::from_millis(0),
        &Some(shards.sharded_pool_without(ShardId::new(1))),
        &[ShardId::new(0)],
        &autumn_harvest::payload_codec::PayloadCodecs::default(),
    )
    .await
    .expect("cancel outbox sweep should succeed");

    let types = history_event_types(&mut caller_conn, caller).await;
    assert!(
        types.contains(&"ExternalCancelRequested".to_string()),
        "positive control: the request itself must still be in the caller's \
         history, so the negative assertions below are read against a history \
         that actually loaded; got {types:?}"
    );
    assert!(
        !types.contains(&"ExternalCancelFailed".to_string())
            && !types.contains(&"ExternalCancelDelivered".to_string()),
        "an un-inspectable shard leaves the cancel pending — neither a durable \
         `target_unknown` nor a no-op success claimed over a partial view; got {types:?}"
    );
}

// ─────────────────────────────────────────────────────────────────────────
// 5. Liveness, the no-short-circuit rule, and the connection budget
// ─────────────────────────────────────────────────────────────────────────

#[tokio::test]
async fn outbox_delivers_by_id_on_a_later_sweep_once_the_missing_shard_returns() {
    let _guard = TEST_MUTEX.lock().await;
    let shards = TwoShards::start().await;
    let router = two_shard_router();
    autumn_harvest::shard::install_global_router(router.clone());
    let _topology = GlobalTopologyGuard::new(shards.pools[&ShardId::new(0)].clone());

    let workflow_id = key_hashing_to(&router, "returning_shard_wf", "ret", ShardId::new(0));
    let target = ExecutionId::new_for_shard(ShardId::new(1));
    let mut conn1 = shards.conn(ShardId::new(1)).await;
    insert_running_row(&mut conn1, "returning_shard_wf", &workflow_id, target).await;

    let caller = ExecutionId::new_for_shard(ShardId::new(0));
    let mut caller_conn = shards.conn(ShardId::new(0)).await;
    seed_signal_caller(
        &mut caller_conn,
        caller,
        "ret-caller",
        "returning_shard_wf",
        &workflow_id,
    )
    .await;

    let metrics = autumn_harvest::telemetry::NoOpMetrics;
    let codecs = autumn_harvest::payload_codec::PayloadCodecs::default();

    // Sweep 1: shard 1 has no pool. Nothing is resolved, nothing is recorded.
    let processed = autumn_harvest::timeout::enforce_external_signals_outbox(
        &mut caller_conn,
        &metrics,
        Duration::from_millis(0),
        &Some(shards.sharded_pool_without(ShardId::new(1))),
        &[ShardId::new(0)],
        &codecs,
    )
    .await
    .expect("degraded sweep should succeed");
    assert_eq!(processed, 0, "an indeterminate resolution resolves nothing");
    assert!(
        history_event_types(&mut caller_conn, caller)
            .await
            .iter()
            .all(|t| t != "ExternalSignalFailed" && t != "ExternalSignalDelivered"),
        "the request must still be pending after the degraded sweep"
    );

    // Sweep 2: the shard is back. The SAME pending row is delivered — proving
    // the first sweep left it claimable rather than permanently stuck.
    let processed = autumn_harvest::timeout::enforce_external_signals_outbox(
        &mut caller_conn,
        &metrics,
        Duration::from_millis(0),
        &Some(shards.sharded_pool()),
        &[ShardId::new(0)],
        &codecs,
    )
    .await
    .expect("recovered sweep should succeed");
    assert_eq!(
        processed, 1,
        "the recovered sweep must resolve the pending row"
    );
    assert!(
        history_event_types(&mut caller_conn, caller)
            .await
            .contains(&"ExternalSignalDelivered".to_string()),
        "the by-id signal must be delivered once its shard is inspectable again"
    );
}

#[tokio::test]
async fn outbox_signal_by_id_prefers_the_live_run_over_a_stale_terminal_on_the_callers_shard() {
    let _guard = TEST_MUTEX.lock().await;
    let shards = TwoShards::start().await;
    let router = two_shard_router();
    autumn_harvest::shard::install_global_router(router.clone());
    let _topology = GlobalTopologyGuard::new(shards.pools[&ShardId::new(0)].clone());

    // The end-to-end form of the "no first-hit short circuit" rule. A fan-out
    // that stopped at the caller's own shard would find the dead run. It would
    // fail the signal `not_running` while the live target waits on shard 1.
    let workflow_id = key_hashing_to(&router, "two_run_wf", "tworun", ShardId::new(0));
    let stale = ExecutionId::new_for_shard(ShardId::new(0));
    let mut conn0 = shards.conn(ShardId::new(0)).await;
    insert_row_in_state(&mut conn0, "two_run_wf", &workflow_id, stale, "COMPLETED").await;
    let live = ExecutionId::new_for_shard(ShardId::new(1));
    let mut conn1 = shards.conn(ShardId::new(1)).await;
    insert_running_row(&mut conn1, "two_run_wf", &workflow_id, live).await;

    let caller = ExecutionId::new_for_shard(ShardId::new(0));
    let mut caller_conn = shards.conn(ShardId::new(0)).await;
    seed_signal_caller(
        &mut caller_conn,
        caller,
        "tworun-caller",
        "two_run_wf",
        &workflow_id,
    )
    .await;

    let metrics = autumn_harvest::telemetry::NoOpMetrics;
    autumn_harvest::timeout::enforce_external_signals_outbox(
        &mut caller_conn,
        &metrics,
        Duration::from_millis(0),
        &Some(shards.sharded_pool()),
        &[ShardId::new(0)],
        &autumn_harvest::payload_codec::PayloadCodecs::default(),
    )
    .await
    .expect("signal outbox sweep should succeed");

    let types = history_event_types(&mut caller_conn, caller).await;
    assert!(
        types.contains(&"ExternalSignalDelivered".to_string()),
        "the live run must win over the stale terminal on the caller's own \
         shard; got {types:?}"
    );
    assert_eq!(
        autumn_harvest::signal::load_pending_signals(&conn1, live)
            .await
            .expect("load pending on shard 1")
            .len(),
        1,
        "the signal must be queued against the LIVE run"
    );
    assert!(
        autumn_harvest::signal::load_pending_signals(&conn0, stale)
            .await
            .expect("load pending on shard 0")
            .is_empty(),
        "and never against the dead one"
    );
}

#[tokio::test]
async fn outbox_by_id_delivery_completes_when_each_shard_pool_holds_one_connection() {
    let _guard = TEST_MUTEX.lock().await;
    let shards = TwoShards::start().await;
    let router = two_shard_router();
    autumn_harvest::shard::install_global_router(router.clone());
    let _topology = GlobalTopologyGuard::new(shards.pools[&ShardId::new(0)].clone());

    // The production shape the other tests cannot model. The sweep's own
    // connection is checked out of the caller shard's pool, which has exactly
    // one connection. A fan-out that re-acquired from that pool would park
    // forever, taking the whole timeout checker with it. `pool.get()` is
    // unbounded, because no deadpool `Timeouts` are configured.
    let one_conn_pools: BTreeMap<ShardId, DbPool> = shards
        .urls
        .iter()
        .map(|(shard, url)| (*shard, build_pool_with_max_size(url, 1)))
        .collect();
    let sharded = ShardedDbPool::from_map(one_conn_pools.clone(), ShardId::new(0));

    let workflow_id = key_hashing_to(&router, "one_conn_wf", "onecon", ShardId::new(0));
    let target = ExecutionId::new_for_shard(ShardId::new(1));
    let mut conn1 = shards.conn(ShardId::new(1)).await;
    insert_running_row(&mut conn1, "one_conn_wf", &workflow_id, target).await;

    let caller = ExecutionId::new_for_shard(ShardId::new(0));
    {
        let mut seed = shards.conn(ShardId::new(0)).await;
        seed_signal_caller(
            &mut seed,
            caller,
            "onecon-caller",
            "one_conn_wf",
            &workflow_id,
        )
        .await;
    }

    // The sweep runs on the pool's ONLY connection, exactly as
    // `spawn_timeout_checker_for_shard` does.
    let mut pooled = one_conn_pools[&ShardId::new(0)]
        .get()
        .await
        .expect("the single pooled connection");

    let metrics = autumn_harvest::telemetry::NoOpMetrics;
    let processed = tokio::time::timeout(
        Duration::from_secs(30),
        autumn_harvest::timeout::enforce_external_signals_outbox(
            &mut pooled,
            &metrics,
            Duration::from_millis(0),
            &Some(sharded),
            &[ShardId::new(0)],
            &autumn_harvest::payload_codec::PayloadCodecs::default(),
        ),
    )
    .await
    .expect("the sweep must not park on its own single-connection pool")
    .expect("signal outbox sweep should succeed");

    assert_eq!(
        processed, 1,
        "the cross-shard by-id signal must be delivered"
    );
    assert_eq!(
        autumn_harvest::signal::load_pending_signals(&conn1, target)
            .await
            .expect("load pending signals")
            .len(),
        1
    );
}

// ─────────────────────────────────────────────────────────────────────────
// 6. The inline gate, through a real `Worker`
// ─────────────────────────────────────────────────────────────────────────
//
// Every test above drives the outbox scanners directly. This one drives the
// production path: `worker::persist_external_signal_inline`, gated by
// `external_target_location::inline_delivery_allowed`. That gate is the only
// part of #1146 that runs inside a workflow's OWN decision transaction. There
// a wrong answer goes to the append-only history immediately and
// irreversibly.

fn e2e_wf_info(
    name: &'static str,
    handler: autumn_harvest::info::WorkflowHandlerFn,
) -> WorkflowInfo {
    WorkflowInfo {
        mcp_hints: autumn_harvest::McpHints::DEFAULT,
        quota: None,
        declared_activities: None,
        declared_children: None,
        mcp: false,
        name,
        module: "shard_placement_by_id_tests",
        handler,
        execution_timeout: None,
        chain_execution_timeout: None,
        sla: None,
        concurrency: None,
        debounce: None,
        batch: None,
        throttle: None,
        max_input_bytes: None,
        owner: None,
        runbook_url: None,
        severity: None,
        description: None,
        input_schema: None,
        output_schema: None,
        error_schema: None,
        retry_policy: None,
    }
}

fn e2e_start_params(
    exec_id: ExecutionId,
    workflow_name: &'static str,
    workflow_id: &'static str,
    input: serde_json::Value,
) -> StartWorkflowParams<'static> {
    StartWorkflowParams {
        exec_id,
        workflow_name,
        workflow_id,
        input: input.into(),
        parent_id: None,
        queue_name: "default",
        execution_timeout: None,
        sla: None,
        memo: None,
        search_attrs: None,
        reuse_policy: autumn_harvest::types::WorkflowIdReusePolicy::default(),
        conflict_policy: autumn_harvest::types::WorkflowIdConflictPolicy::Unspecified,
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

/// Workflow type used by the inline-gate end-to-end test below.
const TARGET_WF: &str = "gate_target_wf";

fn gate_target_workflow<'a>(
    ctx: &'a WorkflowContext,
    _input: serde_json::Value,
) -> Pin<Box<dyn std::future::Future<Output = Result<serde_json::Value, String>> + Send + 'a>> {
    Box::pin(async move {
        let payload: serde_json::Value = ctx
            .receive_signal("ping")
            .await
            .map_err(|e| e.to_string())?;
        Ok(serde_json::json!({"status": "signalled", "payload": payload}))
    })
}

fn gate_signaller_workflow<'a>(
    ctx: &'a WorkflowContext,
    input: serde_json::Value,
) -> Pin<Box<dyn std::future::Future<Output = Result<serde_json::Value, String>> + Send + 'a>> {
    Box::pin(async move {
        let workflow_name = input["workflow_name"]
            .as_str()
            .ok_or("missing workflow_name")?
            .to_string();
        let workflow_id = input["workflow_id"]
            .as_str()
            .ok_or("missing workflow_id")?
            .to_string();
        match ctx
            .signal_external_workflow_by_id(
                &workflow_name,
                &workflow_id,
                "ping",
                serde_json::json!({"hello": "world"}),
            )
            .await
        {
            Ok(()) => Ok(serde_json::json!({"result": "delivered"})),
            Err(HarvestError::ExternalSignalFailed { reason_code, .. }) => {
                Ok(serde_json::json!({"result": "failed", "reason_code": reason_code}))
            }
            Err(other) => Err(other.to_string()),
        }
    })
}

#[tokio::test]
#[allow(clippy::too_many_lines)]
async fn worker_by_id_signal_is_not_delivered_inline_against_a_stale_terminal_on_the_callers_shard()
{
    let _guard = TEST_MUTEX.lock().await;
    let shards = TwoShards::start().await;
    let router = two_shard_router();
    autumn_harvest::shard::install_global_router(router.clone());
    let _topology = GlobalTopologyGuard::new(shards.pools[&ShardId::new(0)].clone());
    let sharded = shards.sharded_pool();

    // The business key hashes to the CALLER's shard, and a dead run of it sits
    // there. In exactly that state the pre-#1146 gate allowed inline delivery
    // and recorded a permanent `not_running` against a live target. The key is
    // chosen, not assumed, to hash to the CALLER's shard. If it hashed
    // elsewhere, the pre-#1146 gate would have deferred to the outbox for an
    // unrelated reason. This test would then pass against the unfixed engine.
    // `StartWorkflowParams` takes `&'static str`, hence the leak; the test
    // process is about to exit.
    let target_id: &'static str = Box::leak(
        key_hashing_to(&router, TARGET_WF, "gate-target", ShardId::new(0)).into_boxed_str(),
    );

    let stale = ExecutionId::new_for_shard(ShardId::new(0));
    let mut conn0 = shards.conn(ShardId::new(0)).await;
    insert_row_in_state(&mut conn0, TARGET_WF, target_id, stale, "COMPLETED").await;

    let live = ExecutionId::new_for_shard(ShardId::new(1));
    let caller = ExecutionId::new_for_shard(ShardId::new(0));

    let built = HarvestBuilder::new()
        .workflows(vec![
            e2e_wf_info(TARGET_WF, gate_target_workflow),
            e2e_wf_info("gate_signaller_wf", gate_signaller_workflow),
        ])
        .worker(WorkerConfig::default())
        .build();
    let (registry, _dags, _schedules, worker_config) = built.into_worker_parts();
    let mut runtime_config: WorkerRuntimeConfig = worker_config.into();
    runtime_config.worker_id = "worker-1146-gate".to_string();
    runtime_config.poll_interval = Duration::from_millis(50);
    runtime_config.shutdown_timeout = Duration::from_secs(2);
    runtime_config.shard_assignments = vec![ShardId::new(0), ShardId::new(1)];
    runtime_config.sharded_pool = Some(sharded.clone());
    let worker =
        Arc::new(Worker::new(runtime_config, Arc::new(registry)).expect("worker should build"));
    let runner = Arc::clone(&worker);
    let pool_for_run = shards.pools[&ShardId::new(0)].clone();
    let handle = tokio::spawn(async move {
        runner.run(&pool_for_run).await;
    });

    // The LIVE run of the same key, on the other shard.
    let mut conn1 = shards.conn(ShardId::new(1)).await;
    start_or_load_workflow_execution(
        &mut conn1,
        e2e_start_params(live, TARGET_WF, target_id, serde_json::json!({})),
        None,
    )
    .await
    .expect("start the live target on shard 1");

    start_or_load_workflow_execution(
        &mut conn0,
        e2e_start_params(
            caller,
            "gate_signaller_wf",
            "gate-caller-1",
            serde_json::json!({"workflow_name": TARGET_WF, "workflow_id": target_id}),
        ),
        None,
    )
    .await
    .expect("start the caller on shard 0");

    let caller_final = tokio::time::timeout(Duration::from_secs(30), async {
        loop {
            let row = load_execution(&mut conn0, caller).await;
            if row.state != "RUNNING" && row.state != "PENDING" {
                break row;
            }
            tokio::time::sleep(Duration::from_millis(150)).await;
        }
    })
    .await
    .expect("the caller must reach a terminal state");

    assert_eq!(
        caller_final.output,
        Some(serde_json::json!({"result": "delivered"})),
        "the signal must reach the LIVE run on shard 1. A `not_running` here is \
         the inline gate resolving the business key against the caller's own \
         shard and finding only the dead run — the bug #1146 closes"
    );
    // Wait for the live run to settle rather than sampling it. The earlier
    // assertion, "queued, or consumed and completed", had a real window between
    // the two. A consumed signal with the run still RUNNING mid-decision counted
    // as neither, and the test flaked there. The target workflow completes on
    // receiving the signal, so its terminal state is the unambiguous evidence.
    let target_state = tokio::time::timeout(Duration::from_secs(30), async {
        loop {
            let observed = load_execution(&mut conn1, live).await.state;
            if observed != "RUNNING" && observed != "PENDING" {
                break observed;
            }
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
    })
    .await
    .expect("the live run must settle after receiving the signal");
    assert_eq!(
        target_state, "COMPLETED",
        "the signal reached the LIVE run on shard 1 and it ran to completion"
    );

    worker.shutdown();
    let _ = handle.await;
}

#[tokio::test]
async fn outbox_does_not_wait_on_a_peer_shard_whose_query_never_answers() {
    let _guard = TEST_MUTEX.lock().await;
    let shards = TwoShards::start().await;
    let router = two_shard_router();
    autumn_harvest::shard::install_global_router(router.clone());
    let _topology = GlobalTopologyGuard::new(shards.pools[&ShardId::new(0)].clone());

    // `FANOUT_ACQUIRE_BOUND` bounds the CHECKOUT. `FANOUT_PEER_BOUND` bounds the
    // whole probe. It exists for a hazard the checkout bound cannot see: a peer
    // that hands over a connection and then never answers on it. Its doc names
    // an `ACCESS EXCLUSIVE` DDL lock as the everyday cause, and this test builds
    // exactly that. The peer pool has a FREE connection, so acquisition
    // succeeds immediately and only the query stalls.
    //
    // Without the outer bound this test hangs forever rather than failing. So
    // the sweep has a timeout of its own: a regression must surface as a red
    // test, never as a wedged CI job.
    let sharded = ShardedDbPool::from_map(shards.pools.clone(), ShardId::new(0));

    let workflow_id = key_hashing_to(&router, "stalled_peer_wf", "stalled", ShardId::new(0));
    let caller = ExecutionId::new_for_shard(ShardId::new(0));
    let mut caller_conn = shards.conn(ShardId::new(0)).await;
    seed_signal_caller(
        &mut caller_conn,
        caller,
        "stalled-caller",
        "stalled_peer_wf",
        &workflow_id,
    )
    .await;

    // Take an ACCESS EXCLUSIVE lock on shard 1's executions table and hold it
    // for the duration of the sweep. Any plain SELECT against that table now
    // blocks for as long as the lock is held.
    let mut locker = shards.conn(ShardId::new(1)).await;
    locker
        .batch_execute("BEGIN; LOCK TABLE harvest_workflow_executions IN ACCESS EXCLUSIVE MODE")
        .await
        .expect("take the DDL lock on the peer shard");

    let metrics = autumn_harvest::telemetry::NoOpMetrics;
    let started = std::time::Instant::now();
    let swept = tokio::time::timeout(
        autumn_harvest::external_target_location::FANOUT_PEER_BOUND * 8,
        autumn_harvest::timeout::enforce_external_signals_outbox(
            &mut caller_conn,
            &metrics,
            Duration::from_millis(0),
            &Some(sharded),
            &[ShardId::new(0)],
            &autumn_harvest::payload_codec::PayloadCodecs::default(),
        ),
    )
    .await;
    let elapsed = started.elapsed();

    // Release the lock before asserting, so a failure does not strand the
    // database for whatever runs next.
    locker
        .batch_execute("ROLLBACK")
        .await
        .expect("release the DDL lock");

    swept
        .expect("the sweep must RETURN when a peer's query stalls, not hang on it")
        .expect("signal outbox sweep should succeed");
    assert!(
        elapsed < autumn_harvest::external_target_location::FANOUT_PEER_BOUND * 4,
        "a stalled peer must cost about one probe budget, not accumulate — \
         took {elapsed:?}"
    );

    let types = history_event_types(&mut caller_conn, caller).await;
    assert!(
        types.contains(&"ExternalSignalRequested".to_string()),
        "positive control: the request must still be in the caller's history; \
         got {types:?}"
    );
    assert!(
        !types.contains(&"ExternalSignalFailed".to_string())
            && !types.contains(&"ExternalSignalDelivered".to_string()),
        "a peer that never answered is uninspected, not absent: the row stays \
         pending rather than becoming a durable `target_unknown`; got {types:?}"
    );
}

// ─────────────────────────────────────────────────────────────────────────
// 7. Regression: the fan-out never waits on a busy peer shard
// ─────────────────────────────────────────────────────────────────────────

#[tokio::test]
async fn outbox_does_not_wait_on_a_peer_shard_whose_only_connection_is_busy() {
    let _guard = TEST_MUTEX.lock().await;
    let shards = TwoShards::start().await;
    let router = two_shard_router();
    autumn_harvest::shard::install_global_router(router.clone());
    let _topology = GlobalTopologyGuard::new(shards.pools[&ShardId::new(0)].clone());

    // `Worker` spawns one timeout checker per assigned shard. Each holds its own
    // shard pool's connection for the whole `enforce_timeouts_once` pass. With
    // one connection per pool, checker 0 waiting on pool 1 while checker 1
    // waits on pool 0 is a circular wait. A bound at `SHARD_ACQUIRE_BOUND` (5s)
    // made it survivable, but both scanners still stalled on every tick.
    // `FANOUT_ACQUIRE_BOUND` makes the fan-out decline to wait at all, so the
    // cycle cannot form.
    //
    // Modelled here by holding shard 1's only connection for the whole sweep —
    // standing in for the peer checker that would be holding it.
    let one_conn_pools: BTreeMap<ShardId, DbPool> = shards
        .urls
        .iter()
        .map(|(shard, url)| (*shard, build_pool_with_max_size(url, 1)))
        .collect();
    let sharded = ShardedDbPool::from_map(one_conn_pools.clone(), ShardId::new(0));

    let workflow_id = key_hashing_to(&router, "busy_peer_wf", "busy", ShardId::new(0));
    let caller = ExecutionId::new_for_shard(ShardId::new(0));
    {
        let mut seed = shards.conn(ShardId::new(0)).await;
        seed_signal_caller(
            &mut seed,
            caller,
            "busy-caller",
            "busy_peer_wf",
            &workflow_id,
        )
        .await;
    }

    // Shard 1's sole connection is checked out and held.
    let _peer_hog = one_conn_pools[&ShardId::new(1)]
        .get()
        .await
        .expect("hold the peer shard's only connection");

    let mut pooled = one_conn_pools[&ShardId::new(0)]
        .get()
        .await
        .expect("the caller shard's only connection");

    let metrics = autumn_harvest::telemetry::NoOpMetrics;
    let started = std::time::Instant::now();
    autumn_harvest::timeout::enforce_external_signals_outbox(
        &mut pooled,
        &metrics,
        Duration::from_millis(0),
        &Some(sharded),
        &[ShardId::new(0)],
        &autumn_harvest::payload_codec::PayloadCodecs::default(),
    )
    .await
    .expect("signal outbox sweep should succeed");
    let elapsed = started.elapsed();

    assert!(
        elapsed < autumn_harvest::audit_export::SHARD_ACQUIRE_BOUND,
        "the sweep must decline to wait on a busy peer pool rather than stall \
         for the generous scanner bound — took {elapsed:?}"
    );

    // And it must leave the row pending, not conclude anything from the shard
    // it could not read.
    let types = history_event_types(&mut pooled, caller).await;
    assert!(
        types.contains(&"ExternalSignalRequested".to_string()),
        "positive control: the request itself must still be in the caller's \
         history, so the negative assertions below are read against a history \
         that actually loaded; got {types:?}"
    );
    assert!(
        !types.contains(&"ExternalSignalFailed".to_string())
            && !types.contains(&"ExternalSignalDelivered".to_string()),
        "an uninspectable peer leaves the request pending; got {types:?}"
    );
}

// ─────────────────────────────────────────────────────────────────────────
// 8. Regressions: a by-id cancel over a partial view
// ─────────────────────────────────────────────────────────────────────────

#[tokio::test]
async fn outbox_cancel_by_id_withholds_its_terminal_while_a_shard_is_uninspected() {
    let _guard = TEST_MUTEX.lock().await;
    let shards = TwoShards::start().await;
    let router = ShardRouter::new(
        vec![ShardId::new(0), ShardId::new(1), ShardId::new(2)],
        vec![ShardId::new(0), ShardId::new(1), ShardId::new(2)],
        ShardId::new(0),
    );
    autumn_harvest::shard::install_global_router(router.clone());
    let _topology = GlobalTopologyGuard::new(shards.pools[&ShardId::new(0)].clone());

    // `ExternalCancelDelivered` asserts something about the whole business
    // key: "nothing is running under it". Uniqueness is
    // shard-local, so a shard that could not be inspected may hold another live
    // run this cancellation never touched. Recording success over a partial view
    // durably closes the request and the outbox never looks again.
    //
    // Router knows shards 0, 1 and 2; this process has pools for 0 and 1 only,
    // so shard 2 is permanently uninspected. A live run sits on shard 1.
    let workflow_id = key_hashing_to(&router, "partial_cancel_wf", "partial", ShardId::new(0));
    let live = ExecutionId::new_for_shard(ShardId::new(1));
    let mut conn1 = shards.conn(ShardId::new(1)).await;
    insert_running_row(&mut conn1, "partial_cancel_wf", &workflow_id, live).await;

    let caller = ExecutionId::new_for_shard(ShardId::new(0));
    let mut caller_conn = shards.conn(ShardId::new(0)).await;
    insert_running_row(
        &mut caller_conn,
        "by_id_caller",
        "partial-can-caller",
        caller,
    )
    .await;
    let cancel_id = ExternalCancelId::new();
    store::append_events(
        &mut caller_conn,
        caller,
        &[
            WorkflowEvent::workflow_started(serde_json::json!({}), jiff::Timestamp::now()),
            WorkflowEvent::ExternalCancelRequested {
                cancel_id,
                target: ExternalTarget::WorkflowId {
                    workflow_name: "partial_cancel_wf".to_string(),
                    workflow_id: workflow_id.clone(),
                },
            },
        ],
        1,
    )
    .await
    .expect("seed caller history");

    let metrics = autumn_harvest::telemetry::NoOpMetrics;
    autumn_harvest::timeout::enforce_external_cancels_outbox(
        &mut caller_conn,
        &metrics,
        Duration::from_millis(0),
        &Some(shards.sharded_pool()),
        &[ShardId::new(0)],
        &autumn_harvest::payload_codec::PayloadCodecs::default(),
    )
    .await
    .expect("cancel outbox sweep should succeed");

    // The cancel ACTS — cancelling is idempotent, so acting on the run it found
    // is pure progress and must not be withheld.
    assert_eq!(
        load_execution(&mut conn1, live).await.state,
        "CANCELLED",
        "the run that WAS found must still be cancelled; withholding the action \
         would leave a live run running during an unrelated shard's outage"
    );

    // …but it must not REPORT, because shard 2 was never inspected.
    let types = history_event_types(&mut caller_conn, caller).await;
    assert!(
        !types.contains(&"ExternalCancelDelivered".to_string()),
        "`ExternalCancelDelivered` asserts nothing is running under this key, \
         which a partial fan-out cannot establish; got {types:?}"
    );
    assert!(
        !types.contains(&"ExternalCancelFailed".to_string()),
        "and it is certainly not a failure; got {types:?}"
    );
}

#[tokio::test]
async fn outbox_cancel_by_id_reports_once_every_shard_can_be_inspected() {
    let _guard = TEST_MUTEX.lock().await;
    let shards = TwoShards::start().await;
    let router = two_shard_router();
    autumn_harvest::shard::install_global_router(router.clone());
    let _topology = GlobalTopologyGuard::new(shards.pools[&ShardId::new(0)].clone());

    // The convergence half of the test above: withholding the terminal must not
    // strand the request. Sweep 1 runs with shard 1 un-poolable, sweep 2 with the
    // full pool map, and the same pending row is then reported.
    let workflow_id = key_hashing_to(&router, "converge_cancel_wf", "conv", ShardId::new(0));
    let live = ExecutionId::new_for_shard(ShardId::new(1));
    let mut conn1 = shards.conn(ShardId::new(1)).await;
    insert_running_row(&mut conn1, "converge_cancel_wf", &workflow_id, live).await;

    let caller = ExecutionId::new_for_shard(ShardId::new(0));
    let mut caller_conn = shards.conn(ShardId::new(0)).await;
    insert_running_row(&mut caller_conn, "by_id_caller", "conv-caller", caller).await;
    let cancel_id = ExternalCancelId::new();
    store::append_events(
        &mut caller_conn,
        caller,
        &[
            WorkflowEvent::workflow_started(serde_json::json!({}), jiff::Timestamp::now()),
            WorkflowEvent::ExternalCancelRequested {
                cancel_id,
                target: ExternalTarget::WorkflowId {
                    workflow_name: "converge_cancel_wf".to_string(),
                    workflow_id: workflow_id.clone(),
                },
            },
        ],
        1,
    )
    .await
    .expect("seed caller history");

    let metrics = autumn_harvest::telemetry::NoOpMetrics;
    let codecs = autumn_harvest::payload_codec::PayloadCodecs::default();

    autumn_harvest::timeout::enforce_external_cancels_outbox(
        &mut caller_conn,
        &metrics,
        Duration::from_millis(0),
        &Some(shards.sharded_pool_without(ShardId::new(1))),
        &[ShardId::new(0)],
        &codecs,
    )
    .await
    .expect("degraded sweep should succeed");
    assert!(
        !history_event_types(&mut caller_conn, caller)
            .await
            .contains(&"ExternalCancelDelivered".to_string()),
        "nothing is reported while a shard is uninspectable"
    );

    autumn_harvest::timeout::enforce_external_cancels_outbox(
        &mut caller_conn,
        &metrics,
        Duration::from_millis(0),
        &Some(shards.sharded_pool()),
        &[ShardId::new(0)],
        &codecs,
    )
    .await
    .expect("recovered sweep should succeed");
    assert_eq!(
        load_execution(&mut conn1, live).await.state,
        "CANCELLED",
        "the recovered sweep reaches the target and cancels it"
    );

    // The recovered sweep is the one that cancels, so the report is the next
    // one's to make (issue #1313).
    autumn_harvest::timeout::enforce_external_cancels_outbox(
        &mut caller_conn,
        &metrics,
        Duration::from_millis(0),
        &Some(shards.sharded_pool()),
        &[ShardId::new(0)],
        &codecs,
    )
    .await
    .expect("reporting sweep should succeed");
    assert!(
        history_event_types(&mut caller_conn, caller)
            .await
            .contains(&"ExternalCancelDelivered".to_string()),
        "once every shard answers, the cancel is reported — withholding must not \
         strand the request"
    );
}

// ─────────────────────────────────────────────────────────────────────────
// 9. Regression: two live runs of one key
// ─────────────────────────────────────────────────────────────────────────

#[tokio::test]
async fn outbox_cancel_by_id_cancels_every_live_copy_before_reporting() {
    let _guard = TEST_MUTEX.lock().await;
    let shards = TwoShards::start().await;
    let router = two_shard_router();
    autumn_harvest::shard::install_global_router(router.clone());
    let _topology = GlobalTopologyGuard::new(shards.pools[&ShardId::new(0)].clone());

    // `(workflow_name, workflow_id)` uniqueness is shard-local. Suppose a key is
    // pinned to one shard (#697) while an unpinned start of the same key hashes
    // to another. That produces TWO live runs that no single shard's unique
    // index can see. A complete fan-out sees both. The ranking picks the most
    // recently started as the current run. Cancelling only that one and
    // recording `ExternalCancelDelivered` would leave the older run live. The
    // instant the newer is cancelled, that older one IS the current run for the
    // key.
    let workflow_id = key_hashing_to(&router, "twin_live_wf", "twin", ShardId::new(0));
    let older = ExecutionId::new_for_shard(ShardId::new(0));
    let mut conn0 = shards.conn(ShardId::new(0)).await;
    insert_running_row(&mut conn0, "twin_live_wf", &workflow_id, older).await;

    let newer = ExecutionId::new_for_shard(ShardId::new(1));
    let mut conn1 = shards.conn(ShardId::new(1)).await;
    insert_running_row(&mut conn1, "twin_live_wf", &workflow_id, newer).await;
    diesel::update(harvest_workflow_executions::table.find(newer.as_uuid()))
        .set(harvest_workflow_executions::started_at.eq(jiff::Timestamp::now().to_diesel()))
        .execute(&mut conn1)
        .await
        .expect("make the shard-1 run the most recently started");

    let caller = ExecutionId::new_for_shard(ShardId::new(0));
    insert_running_row(&mut conn0, "by_id_caller", "twin-caller", caller).await;
    let cancel_id = ExternalCancelId::new();
    store::append_events(
        &mut conn0,
        caller,
        &[
            WorkflowEvent::workflow_started(serde_json::json!({}), jiff::Timestamp::now()),
            WorkflowEvent::ExternalCancelRequested {
                cancel_id,
                target: ExternalTarget::WorkflowId {
                    workflow_name: "twin_live_wf".to_string(),
                    workflow_id: workflow_id.clone(),
                },
            },
        ],
        1,
    )
    .await
    .expect("seed caller history");

    let metrics = autumn_harvest::telemetry::NoOpMetrics;
    let codecs = autumn_harvest::payload_codec::PayloadCodecs::default();

    // Sweep 1: cancels the current (newer) run, but must NOT report — the other
    // live run is still running.
    autumn_harvest::timeout::enforce_external_cancels_outbox(
        &mut conn0,
        &metrics,
        Duration::from_millis(0),
        &Some(shards.sharded_pool()),
        &[ShardId::new(0)],
        &codecs,
    )
    .await
    .expect("first sweep should succeed");
    assert_eq!(
        load_execution(&mut conn1, newer).await.state,
        "CANCELLED",
        "the current run must be cancelled"
    );
    assert!(
        !history_event_types(&mut conn0, caller)
            .await
            .contains(&"ExternalCancelDelivered".to_string()),
        "reporting here would claim nothing is running under the key while the \
         older live run on shard 0 is still going"
    );

    // Sweep 2: the older run is now the current run. Cancel it; the answer is
    // finally unambiguous, so the request is reported.
    autumn_harvest::timeout::enforce_external_cancels_outbox(
        &mut conn0,
        &metrics,
        Duration::from_millis(0),
        &Some(shards.sharded_pool()),
        &[ShardId::new(0)],
        &codecs,
    )
    .await
    .expect("second sweep should succeed");
    assert_eq!(
        load_execution(&mut conn0, older).await.state,
        "CANCELLED",
        "one live copy per sweep, until none is left"
    );
    assert!(
        !history_event_types(&mut conn0, caller)
            .await
            .contains(&"ExternalCancelDelivered".to_string()),
        "the second sweep cancelled a live run too, so the claim is again left \
         to a later fan-out (issue #1313)"
    );

    // Sweep 3: every copy is terminal, so this fan-out changes nothing and can
    // report what it observed.
    autumn_harvest::timeout::enforce_external_cancels_outbox(
        &mut conn0,
        &metrics,
        Duration::from_millis(0),
        &Some(shards.sharded_pool()),
        &[ShardId::new(0)],
        &codecs,
    )
    .await
    .expect("third sweep should succeed");
    assert!(
        history_event_types(&mut conn0, caller)
            .await
            .contains(&"ExternalCancelDelivered".to_string()),
        "with every live copy cancelled the claim is true and is finally recorded \
         — withholding must converge, not strand"
    );
}

// ─────────────────────────────────────────────────────────────────────────
// 10. Regression: colocated shard aliases
// ─────────────────────────────────────────────────────────────────────────

#[tokio::test]
async fn outbox_by_id_resolves_when_two_logical_shards_share_one_physical_pool() {
    let _guard = TEST_MUTEX.lock().await;
    let shards = TwoShards::start().await;
    let router = two_shard_router();
    autumn_harvest::shard::install_global_router(router.clone());
    let _topology = GlobalTopologyGuard::new(shards.pools[&ShardId::new(0)].clone());

    // Several logical shard ids backed by clones of ONE physical pool is a
    // supported topology. A pre-split staging deployment looks like that.
    // `ShardedDbPool::from_map` produces it when the same `DbPool` is inserted
    // under more than one id (the shape `workflow_id_targeted_tests` already
    // uses).
    //
    // With one connection, the caller holds it as shard 0. The fan-out then
    // tried to acquire "shard 1", which is the same pool. That acquisition
    // cannot succeed until the sweep returns. So every sweep reported the
    // alias uninspected, and the answer was never authoritative. A by-id
    // cancel cancelled the live run and then withheld its terminal forever.
    let one_conn = build_pool_with_max_size(&shards.urls[&ShardId::new(0)], 1);
    let mut aliased: BTreeMap<ShardId, DbPool> = BTreeMap::new();
    aliased.insert(ShardId::new(0), one_conn.clone());
    aliased.insert(ShardId::new(1), one_conn.clone());
    let sharded = ShardedDbPool::from_map(aliased, ShardId::new(0));

    let workflow_id = key_hashing_to(&router, "aliased_shard_wf", "alias", ShardId::new(0));
    let target = ExecutionId::new_for_shard(ShardId::new(0));
    let mut seed = shards.conn(ShardId::new(0)).await;
    insert_running_row(&mut seed, "aliased_shard_wf", &workflow_id, target).await;

    let caller = ExecutionId::new_for_shard(ShardId::new(0));
    insert_running_row(&mut seed, "by_id_caller", "alias-caller", caller).await;
    let cancel_id = ExternalCancelId::new();
    store::append_events(
        &mut seed,
        caller,
        &[
            WorkflowEvent::workflow_started(serde_json::json!({}), jiff::Timestamp::now()),
            WorkflowEvent::ExternalCancelRequested {
                cancel_id,
                target: ExternalTarget::WorkflowId {
                    workflow_name: "aliased_shard_wf".to_string(),
                    workflow_id: workflow_id.clone(),
                },
            },
        ],
        1,
    )
    .await
    .expect("seed caller history");

    // The sweep runs on the shared pool's ONLY connection, exactly as
    // `spawn_timeout_checker_for_shard` does.
    let mut pooled = one_conn
        .get()
        .await
        .expect("the shared pool's single connection");

    let metrics = autumn_harvest::telemetry::NoOpMetrics;
    autumn_harvest::timeout::enforce_external_cancels_outbox(
        &mut pooled,
        &metrics,
        Duration::from_millis(0),
        &Some(sharded.clone()),
        &[ShardId::new(0)],
        &autumn_harvest::payload_codec::PayloadCodecs::default(),
    )
    .await
    .expect("cancel outbox sweep should succeed");

    assert_eq!(
        load_execution(&mut seed, target).await.state,
        "CANCELLED",
        "the target must be cancelled"
    );

    // A second sweep, because the first one ended a live run and so leaves the
    // claim to a later fan-out (issue #1313). The alias rule is what this test
    // is about, and it is what decides whether that later fan-out can ever be
    // authoritative.
    autumn_harvest::timeout::enforce_external_cancels_outbox(
        &mut pooled,
        &metrics,
        Duration::from_millis(0),
        &Some(sharded),
        &[ShardId::new(0)],
        &autumn_harvest::payload_codec::PayloadCodecs::default(),
    )
    .await
    .expect("second cancel outbox sweep should succeed");
    assert!(
        history_event_types(&mut pooled, caller)
            .await
            .contains(&"ExternalCancelDelivered".to_string()),
        "and the cancel must be REPORTED: the alias shares the database its \
         sibling already read, so it is inspected — not an uninspectable shard \
         that blocks an authoritative answer forever"
    );
}

#[tokio::test]
async fn outbox_by_id_resolves_when_the_caller_holds_the_higher_aliased_shard() {
    let _guard = TEST_MUTEX.lock().await;
    let shards = TwoShards::start().await;
    let router = two_shard_router();
    autumn_harvest::shard::install_global_router(router.clone());
    let _topology = GlobalTopologyGuard::new(shards.pools[&ShardId::new(0)].clone());

    // The fan-out visits shards in ASCENDING order. The first alias fix seeded
    // the already-probed set inside the "this is the held shard" branch. That is
    // too late whenever an alias sorts before the held shard. A checker holding
    // shard 1 of an aliased {0, 1} pair therefore tried to acquire "shard 0".
    // That is the pool it is itself holding. It timed out and marked the shard
    // uninspected on every sweep. That brought back exactly the permanent
    // withholding that the alias fix set out to remove.
    //
    // The test above pins the caller to shard 0, the one ordering where late
    // seeding still works, so it could not see this. This is that test with the
    // caller on the OTHER side of the ordering.
    let one_conn = build_pool_with_max_size(&shards.urls[&ShardId::new(0)], 1);
    let mut aliased: BTreeMap<ShardId, DbPool> = BTreeMap::new();
    aliased.insert(ShardId::new(0), one_conn.clone());
    aliased.insert(ShardId::new(1), one_conn.clone());
    let sharded = ShardedDbPool::from_map(aliased, ShardId::new(0));

    let workflow_id = key_hashing_to(&router, "alias_order_wf", "order", ShardId::new(0));
    let target = ExecutionId::new_for_shard(ShardId::new(0));
    let mut seed = shards.conn(ShardId::new(0)).await;
    insert_running_row(&mut seed, "alias_order_wf", &workflow_id, target).await;

    // The caller lives on shard 1 — the HIGHER of the two aliased ids, so the
    // ascending fan-out reaches shard 0 first.
    let caller = ExecutionId::new_for_shard(ShardId::new(1));
    insert_running_row(&mut seed, "by_id_caller", "alias-order-caller", caller).await;
    let cancel_id = ExternalCancelId::new();
    store::append_events(
        &mut seed,
        caller,
        &[
            WorkflowEvent::workflow_started(serde_json::json!({}), jiff::Timestamp::now()),
            WorkflowEvent::ExternalCancelRequested {
                cancel_id,
                target: ExternalTarget::WorkflowId {
                    workflow_name: "alias_order_wf".to_string(),
                    workflow_id: workflow_id.clone(),
                },
            },
        ],
        1,
    )
    .await
    .expect("seed caller history");

    let mut pooled = one_conn
        .get()
        .await
        .expect("the shared pool's single connection");

    let metrics = autumn_harvest::telemetry::NoOpMetrics;
    autumn_harvest::timeout::enforce_external_cancels_outbox(
        &mut pooled,
        &metrics,
        Duration::from_millis(0),
        &Some(sharded.clone()),
        &[ShardId::new(1)],
        &autumn_harvest::payload_codec::PayloadCodecs::default(),
    )
    .await
    .expect("cancel outbox sweep should succeed");

    assert_eq!(
        load_execution(&mut seed, target).await.state,
        "CANCELLED",
        "the target must be cancelled"
    );

    // A second sweep, because the first one ended a live run and so leaves the
    // claim to a later fan-out (issue #1313). The alias rule is what this test
    // is about, and it is what decides whether that later fan-out can ever be
    // authoritative.
    autumn_harvest::timeout::enforce_external_cancels_outbox(
        &mut pooled,
        &metrics,
        Duration::from_millis(0),
        &Some(sharded),
        &[ShardId::new(1)],
        &autumn_harvest::payload_codec::PayloadCodecs::default(),
    )
    .await
    .expect("second cancel outbox sweep should succeed");
    assert!(
        history_event_types(&mut pooled, caller)
            .await
            .contains(&"ExternalCancelDelivered".to_string()),
        "and reported: an alias that sorts BEFORE the held shard must be \
         recognised as already-inspected too — otherwise the ordering alone \
         decides whether the cancel ever completes"
    );
}

// ─────────────────────────────────────────────────────────────────────────
// 11. Issue #1318: a keyed signal must dedupe across a shard-crossing
//     continue-as-new, not just within one shard
// ─────────────────────────────────────────────────────────────────────────

#[tokio::test]
async fn outbox_signal_by_id_keyed_retry_does_not_double_deliver_across_a_shard_crossing_continue_as_new()
 {
    // `resolve_and_signal_by_workflow_id`'s own idempotency pre-check
    // (`execution::lookup_idempotent_signal_dedupe`) only ever sees the
    // shard of the connection it runs on. A keyed retry whose predecessor
    // delivery landed on a DIFFERENT shard can defeat it. That shard change
    // is reachable when a continue-as-new (or a terminate-and-restart)
    // crosses shards between the first delivery attempt and a retry. The
    // retry then resolves to the successor's shard, finds no prior row
    // THERE, and would insert a second, duplicate signal. The by-id location
    // fan-out now checks every shard it already visits for the key too. This
    // must dedupe exactly like the same-shard case already proven in
    // `workflow_id_targeted_tests::resolver_signal_keyed_retry_after_continue_as_new_does_not_double_deliver`.
    let _guard = TEST_MUTEX.lock().await;
    let shards = TwoShards::start().await;
    let router = two_shard_router();
    autumn_harvest::shard::install_global_router(router.clone());
    let _topology = GlobalTopologyGuard::new(shards.pools[&ShardId::new(0)].clone());

    let workflow_id = "cross-shard-keyed-1";
    let key = "cross-shard-key-1";

    // Attempt 1 already landed on the predecessor, on shard 0.
    let predecessor = ExecutionId::new_for_shard(ShardId::new(0));
    let mut conn0 = shards.conn(ShardId::new(0)).await;
    insert_running_row(&mut conn0, "keyed_wf", workflow_id, predecessor).await;
    let delivered = autumn_harvest::signal::send_signal_idempotent(
        &mut conn0,
        predecessor,
        "ping",
        serde_json::json!({"hello": "world"}),
        Some(key),
    )
    .await
    .expect("first delivery should succeed");
    assert!(delivered, "first delivery must be a fresh insert");

    // The predecessor continues-as-new to a successor on a DIFFERENT shard,
    // before the caller-side outbox ever records `ExternalSignalDelivered`.
    diesel::update(harvest_workflow_executions::table.find(predecessor.as_uuid()))
        .set(harvest_workflow_executions::state.eq("CONTINUED_AS_NEW"))
        .execute(&mut conn0)
        .await
        .expect("seal predecessor CONTINUED_AS_NEW");

    let successor = ExecutionId::new_for_shard(ShardId::new(1));
    let mut conn1 = shards.conn(ShardId::new(1)).await;
    insert_running_row(&mut conn1, "keyed_wf", workflow_id, successor).await;

    // The caller lives on shard 1 too. The predecessor's shard 0 is
    // therefore reached only as a PEER probe, exercising the peer-probe half
    // of the fix, not just the held-connection half.
    let caller = ExecutionId::new_for_shard(ShardId::new(1));
    let mut caller_conn = shards.conn(ShardId::new(1)).await;
    seed_signal_caller_with_key(
        &mut caller_conn,
        caller,
        "cross-shard-caller-1",
        "keyed_wf",
        workflow_id,
        Some(key),
    )
    .await;

    let metrics = autumn_harvest::telemetry::NoOpMetrics;
    autumn_harvest::timeout::enforce_external_signals_outbox(
        &mut caller_conn,
        &metrics,
        Duration::from_millis(0),
        &Some(shards.sharded_pool()),
        &[ShardId::new(1)],
        &autumn_harvest::payload_codec::PayloadCodecs::default(),
    )
    .await
    .expect("signal outbox sweep should succeed");

    assert!(
        history_event_types(&mut caller_conn, caller)
            .await
            .contains(&"ExternalSignalDelivered".to_string()),
        "the retry must report delivered -- the request was already \
         fulfilled against the predecessor"
    );
    assert!(
        autumn_harvest::signal::load_pending_signals(&conn1, successor)
            .await
            .expect("load pending on shard 1")
            .is_empty(),
        "the retry must NOT insert a second, duplicate signal against the \
         shard-crossing successor -- the key was already delivered on shard 0"
    );
    assert_eq!(
        autumn_harvest::signal::load_pending_signals(&conn0, predecessor)
            .await
            .expect("load pending on shard 0")
            .len(),
        1,
        "the original delivery against the predecessor must be untouched"
    );
}

// ─────────────────────────────────────────────────────────────────────────
// 11. Issue #1323: the remaining unbounded peer-pool acquisitions
// ─────────────────────────────────────────────────────────────────────────
//
// PR #1306 bounded the cross-shard *delivery* acquisitions above. Two bare
// `pool.get()` calls, of the identical shape, were left: the awaits
// outbox's peer read, and the cancel outbox's post-transaction deferred
// unfinished-handler check.
//
// Both tests below build their cross-shard case from a row's
// `migrated_to_shard` pointer. The CALLER's own held connection reads that
// pointer, so resolution never touches the peer pool. The held-busy peer
// pool is reached ONLY by the acquisition under test. A red run, before the
// fix, hangs instead of returning. That is why both tests wrap the sweep in
// an outer bound of their own.

#[tokio::test]
async fn awaits_outbox_does_not_wait_on_a_peer_shard_whose_only_connection_is_busy() {
    let _guard = TEST_MUTEX.lock().await;
    let shards = TwoShards::start().await;
    let router = two_shard_router();
    autumn_harvest::shard::install_global_router(router.clone());
    let _topology = GlobalTopologyGuard::new(shards.pools[&ShardId::new(0)].clone());

    let one_conn_pools: BTreeMap<ShardId, DbPool> = shards
        .urls
        .iter()
        .map(|(shard, url)| (*shard, build_pool_with_max_size(url, 1)))
        .collect();
    let sharded = ShardedDbPool::from_map(one_conn_pools.clone(), ShardId::new(0));

    // An UNENCODED (legacy) target id. `routed_shard_for_execution` maps it
    // to the default shard (0, the caller's). Its `migrated_to_shard`
    // pointer therefore resolves off the connection the caller already
    // holds. The pointer names shard 1 as where the run actually lives now.
    // That is the only reason this sweep ever reaches shard 1's pool at
    // all.
    let target = ExecutionId::new();
    let awaiter = ExecutionId::new_for_shard(ShardId::new(0));
    {
        let mut seed = shards.conn(ShardId::new(0)).await;
        insert_running_row(&mut seed, "await_target_1323", "await-target-1323", target).await;
        store::append_events(
            &mut seed,
            target,
            &[WorkflowEvent::workflow_started(
                serde_json::json!({}),
                jiff::Timestamp::now(),
            )],
            1,
        )
        .await
        .expect("seed target history");
        diesel::update(harvest_workflow_executions::table.find(target.as_uuid()))
            .set(SetExt(
                harvest_workflow_executions_ext::migrated_to_shard.eq(Some(1)),
            ))
            .execute(&mut seed)
            .await
            .expect("seal the target as rebalanced onto shard 1");

        insert_running_row(&mut seed, "awaiter_1323", "awaiter-1323", awaiter).await;
        let await_id = autumn_harvest::ExternalAwaitId::new();
        store::append_events(
            &mut seed,
            awaiter,
            &[
                WorkflowEvent::workflow_started(serde_json::json!({}), jiff::Timestamp::now()),
                WorkflowEvent::ExternalAwaitRequested { await_id, target },
            ],
            1,
        )
        .await
        .expect("seed awaiter history");
    }

    // Shard 1's sole connection is checked out and held.
    let _peer_hog = one_conn_pools[&ShardId::new(1)]
        .get()
        .await
        .expect("hold the peer shard's only connection");

    let mut pooled = one_conn_pools[&ShardId::new(0)]
        .get()
        .await
        .expect("the caller shard's only connection");

    let started = std::time::Instant::now();
    let swept = tokio::time::timeout(
        Duration::from_secs(15),
        autumn_harvest::timeout::enforce_external_awaits_outbox(
            &mut pooled,
            Duration::from_secs(30),
            &Some(sharded),
            &[ShardId::new(0)],
            &autumn_harvest::payload_codec::PayloadCodecs::default(),
        ),
    )
    .await;
    let elapsed = started.elapsed();

    let processed = swept
        .expect("the sweep must RETURN when a peer's only connection is busy, not hang on it")
        .expect("await outbox sweep should succeed");
    assert_eq!(
        processed, 0,
        "an unreachable peer must resolve nothing this sweep, not process the row"
    );
    // A fully busy, size-1 peer pool takes `peer_acquire_bound`'s TIGHT arm
    // here (`FANOUT_ACQUIRE_BOUND`, 250ms). This site does NOT use the
    // generous `SHARD_ACQUIRE_BOUND` (5s) from a different acquisition
    // elsewhere in this file. Assert against the tight bound, with slack.
    // A regression that widens `FANOUT_ACQUIRE_BOUND` itself must still
    // fail this test, not hide inside a looser margin.
    assert!(
        elapsed < autumn_harvest::external_target_location::FANOUT_ACQUIRE_BOUND * 8,
        "the sweep must decline to wait on a busy peer pool rather than stall \
         for the generous scanner bound -- took {elapsed:?}"
    );

    let types = history_event_types(&mut pooled, awaiter).await;
    assert!(
        types.contains(&"ExternalAwaitRequested".to_string()),
        "positive control: the request itself must still be in the awaiter's \
         history; got {types:?}"
    );
    assert!(
        !types.contains(&"ExternalAwaitResolved".to_string())
            && !types.contains(&"ExternalAwaitFailed".to_string()),
        "a peer that could not be reached must leave the await pending, not \
         resolve it from nothing; got {types:?}"
    );
}

#[tokio::test]
#[allow(clippy::too_many_lines)]
async fn cancel_outbox_deferred_check_does_not_wait_on_a_peer_shard_whose_only_connection_is_busy()
{
    let _guard = TEST_MUTEX.lock().await;
    let shards = TwoShards::start().await;
    let router = two_shard_router();
    autumn_harvest::shard::install_global_router(router.clone());
    let _topology = GlobalTopologyGuard::new(shards.pools[&ShardId::new(0)].clone());

    let one_conn_pools: BTreeMap<ShardId, DbPool> = shards
        .urls
        .iter()
        .map(|(shard, url)| (*shard, build_pool_with_max_size(url, 1)))
        .collect();
    let sharded = ShardedDbPool::from_map(one_conn_pools.clone(), ShardId::new(0));

    // The target lives on the caller's own shard, so its cancellation is
    // delivered inline (`DeliveryRoute::Caller`) and cascades to the child
    // via the SAME connection. The child's encoded shard (99) has no pool
    // anywhere in this process. Its residence read (`migrated_to_shard`)
    // therefore falls back to the default shard. That read runs on the
    // connection the caller already holds, never touching shard 1. The
    // pointer names shard 1 as the child's real residence. That is the
    // only reason this sweep's deferred unfinished-handler check ever
    // reaches shard 1's pool.
    let target = ExecutionId::new_for_shard(ShardId::new(0));
    let child = ExecutionId::new_for_shard(ShardId::new(99));
    let caller = ExecutionId::new_for_shard(ShardId::new(0));
    {
        let mut seed = shards.conn(ShardId::new(0)).await;
        insert_running_row(
            &mut seed,
            "cancel_target_1323",
            "cancel-target-1323",
            target,
        )
        .await;
        store::append_events(
            &mut seed,
            target,
            &[WorkflowEvent::workflow_started(
                serde_json::json!({}),
                jiff::Timestamp::now(),
            )],
            1,
        )
        .await
        .expect("seed target history");

        insert_running_child_row(
            &mut seed,
            "cancel_child_1323",
            "cancel-child-1323",
            child,
            target,
            "request_cancel",
        )
        .await;
        store::append_events(
            &mut seed,
            child,
            &[WorkflowEvent::workflow_started(
                serde_json::json!({}),
                jiff::Timestamp::now(),
            )],
            1,
        )
        .await
        .expect("seed child history");
        diesel::update(harvest_workflow_executions::table.find(child.as_uuid()))
            .set(SetExt(
                harvest_workflow_executions_ext::migrated_to_shard.eq(Some(1)),
            ))
            .execute(&mut seed)
            .await
            .expect("seal the child as rebalanced onto shard 1");

        insert_running_row(&mut seed, "by_id_caller", "cancel-caller-1323", caller).await;
        let cancel_id = ExternalCancelId::new();
        store::append_events(
            &mut seed,
            caller,
            &[
                WorkflowEvent::workflow_started(serde_json::json!({}), jiff::Timestamp::now()),
                WorkflowEvent::ExternalCancelRequested {
                    cancel_id,
                    target: ExternalTarget::ExecutionId(target),
                },
            ],
            1,
        )
        .await
        .expect("seed caller history");
    }

    // Shard 1's sole connection is checked out and held.
    let _peer_hog = one_conn_pools[&ShardId::new(1)]
        .get()
        .await
        .expect("hold the peer shard's only connection");

    let mut pooled = one_conn_pools[&ShardId::new(0)]
        .get()
        .await
        .expect("the caller shard's only connection");

    let metrics = autumn_harvest::telemetry::NoOpMetrics;
    let started = std::time::Instant::now();
    let swept = tokio::time::timeout(
        Duration::from_secs(15),
        autumn_harvest::timeout::enforce_external_cancels_outbox(
            &mut pooled,
            &metrics,
            Duration::from_millis(0),
            &Some(sharded),
            &[ShardId::new(0)],
            &autumn_harvest::payload_codec::PayloadCodecs::default(),
        ),
    )
    .await;
    let elapsed = started.elapsed();

    let processed = swept
        .expect("the sweep must RETURN when a peer's only connection is busy, not hang on it")
        .expect("cancel outbox sweep should succeed");
    assert_eq!(
        processed, 1,
        "the by-id cancel must still be resolved this sweep"
    );
    // Same tight bound as the awaits-outbox test above. A fully busy,
    // size-1 peer pool takes `peer_acquire_bound`'s `FANOUT_ACQUIRE_BOUND`
    // arm (250ms) here. This is NOT the generous `SHARD_ACQUIRE_BOUND`
    // (5s) used for a different acquisition elsewhere in this file.
    assert!(
        elapsed < autumn_harvest::external_target_location::FANOUT_ACQUIRE_BOUND * 8,
        "the deferred unfinished-handler check must decline to wait on a busy \
         peer pool rather than stall for the generous scanner bound -- took \
         {elapsed:?}"
    );

    let types = history_event_types(&mut pooled, caller).await;
    assert!(
        types.contains(&"ExternalCancelDelivered".to_string()),
        "the target cancellation itself must not be blocked by the child's \
         unreachable shard; got {types:?}"
    );
}

// ─────────────────────────────────────────────────────────────────────────
// 12. Issue #1313: a by-id cancel must not report from the fan-out that
//     cancelled
// ─────────────────────────────────────────────────────────────────────────

// PR #1306 made `ExternalCancelDelivered` wait for an authoritative answer
// about the whole business key. That means no uninspected shard, and no second
// live run besides the winner. Issue #1313 is the residual. The fan-out reads
// each shard on its own connection to its own database, with no shared
// snapshot. So it is authoritative over the observations it made, and not over
// any instant in time. A run of the key can start on a shard after that shard
// answered, and the merge never sees it.
//
// The two checks above cannot catch that run. Every shard answered, and the
// selected run really was live, so nothing disagrees. `expected_live`'s re-read
// has nothing to report either. The stale view only becomes a wrong assertion
// once the cancel makes the selected run terminal. That promotes the run which
// started during the fan-out to current run for the key.
//
// So a cancel that ends a live run now leaves the assertion to a later fan-out.
// The later one observes the whole window this sweep ran in.

/// Count of other backends on this database blocked on a lock.
#[derive(diesel::QueryableByName)]
struct BlockedBackends {
    #[diesel(sql_type = diesel::sql_types::BigInt)]
    blocked: i64,
}

/// Wait until another backend on `conn`'s database blocks on a lock.
///
/// The interleaving under test needs the racing start to land while the sweep
/// is past its fan-out and not yet past its terminal event. A held row lock on
/// the target pins the sweep in exactly that window. This observes the sweep
/// arriving there, so the test does not depend on a sleep being long enough.
async fn wait_for_a_blocked_backend(conn: &mut AsyncPgConnection) {
    for _ in 0..600 {
        let rows: Vec<BlockedBackends> = diesel::sql_query(
            "SELECT COUNT(*) AS blocked FROM pg_stat_activity \
             WHERE datname = current_database() \
               AND pid <> pg_backend_pid() \
               AND wait_event_type = 'Lock'",
        )
        .get_results(conn)
        .await
        .expect("read pg_stat_activity");
        // `iter().any`, not `first()`: `diesel::prelude::*` brings a `first`
        // query method into scope that shadows the slice one here.
        if rows.iter().any(|row| row.blocked > 0) {
            return;
        }
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
    panic!("the cancel delivery never blocked on the locked target row");
}

/// Seed a caller on shard 0 whose history holds a pending
/// `ExternalCancelRequested` addressed to `(workflow_name, workflow_id)`.
async fn seed_cancel_caller(
    conn: &mut AsyncPgConnection,
    caller: ExecutionId,
    workflow_name: &str,
    workflow_id: &str,
) -> ExternalCancelId {
    insert_running_row(conn, "by_id_caller", &format!("caller-{caller}"), caller).await;
    let cancel_id = ExternalCancelId::new();
    store::append_events(
        conn,
        caller,
        &[
            WorkflowEvent::workflow_started(serde_json::json!({}), jiff::Timestamp::now()),
            WorkflowEvent::ExternalCancelRequested {
                cancel_id,
                target: ExternalTarget::WorkflowId {
                    workflow_name: workflow_name.to_string(),
                    workflow_id: workflow_id.to_string(),
                },
            },
        ],
        1,
    )
    .await
    .expect("seed caller history");
    cancel_id
}

/// One cancel outbox sweep on a caller that lives on shard 0, with no grace
/// window. The sweeps this section drives differ only in which pool map they
/// see, so they go through one helper rather than six near-identical blocks.
async fn sweep_cancels(conn: &mut AsyncPgConnection, sharded: ShardedDbPool) {
    autumn_harvest::timeout::enforce_external_cancels_outbox(
        conn,
        &autumn_harvest::telemetry::NoOpMetrics,
        Duration::from_millis(0),
        &Some(sharded),
        &[ShardId::new(0)],
        &autumn_harvest::payload_codec::PayloadCodecs::default(),
    )
    .await
    .expect("cancel outbox sweep should succeed");
}

/// Whether the caller's history holds the cancel request's terminal event.
async fn cancel_was_reported(conn: &mut AsyncPgConnection, caller: ExecutionId) -> bool {
    history_event_types(conn, caller)
        .await
        .contains(&"ExternalCancelDelivered".to_string())
}

/// Open a transaction on `conn` and hold `exec_id`'s row under `FOR UPDATE`.
///
/// The caller releases it with `COMMIT`. Nothing else in the row is read, so
/// this is a lock and not a fixture.
async fn hold_row_locked(conn: &mut AsyncPgConnection, exec_id: ExecutionId) {
    conn.batch_execute("BEGIN")
        .await
        .expect("open the blocking transaction");
    let _held: Vec<uuid::Uuid> = harvest_workflow_executions::table
        .find(exec_id.as_uuid())
        .select(harvest_workflow_executions::id)
        .for_update()
        .load(conn)
        .await
        .expect("lock the row");
}

#[tokio::test]
async fn outbox_cancel_by_id_reports_from_a_later_fanout_than_the_one_that_cancelled() {
    let _guard = TEST_MUTEX.lock().await;
    let shards = TwoShards::start().await;
    let router = two_shard_router();
    autumn_harvest::shard::install_global_router(router.clone());
    let _topology = GlobalTopologyGuard::new(shards.pools[&ShardId::new(0)].clone());

    // The ordinary case, with no race in it: one live run of the key, on a peer
    // shard. The cancel still acts on the sweep that finds it, and the report
    // moves one sweep later. That is the whole cost of the rule, so it is
    // pinned here rather than inferred from the race case below.
    let workflow_id = key_hashing_to(&router, "later_fanout_wf", "later", ShardId::new(0));
    let target = ExecutionId::new_for_shard(ShardId::new(1));
    let mut conn1 = shards.conn(ShardId::new(1)).await;
    insert_running_row(&mut conn1, "later_fanout_wf", &workflow_id, target).await;

    let caller = ExecutionId::new_for_shard(ShardId::new(0));
    let mut conn0 = shards.conn(ShardId::new(0)).await;
    seed_cancel_caller(&mut conn0, caller, "later_fanout_wf", &workflow_id).await;

    sweep_cancels(&mut conn0, shards.sharded_pool()).await;
    assert_eq!(
        load_execution(&mut conn1, target).await.state,
        "CANCELLED",
        "the cancel must still act on the sweep that resolves it"
    );
    assert!(
        !cancel_was_reported(&mut conn0, caller).await,
        "the fan-out that chose this target ran before the cancel changed the \
         key's state, so it cannot be the one that asserts that state"
    );

    sweep_cancels(&mut conn0, shards.sharded_pool()).await;
    assert!(
        cancel_was_reported(&mut conn0, caller).await,
        "the next fan-out observes the whole window the first one ran in, finds \
         the key terminal everywhere, and reports — deferring must converge"
    );
}

#[tokio::test]
async fn outbox_cancel_by_id_does_not_report_over_a_run_that_started_during_its_fanout() {
    let _guard = TEST_MUTEX.lock().await;
    let shards = TwoShards::start().await;
    let router = two_shard_router();
    autumn_harvest::shard::install_global_router(router.clone());
    let _topology = GlobalTopologyGuard::new(shards.pools[&ShardId::new(0)].clone());

    // The issue's interleaving, built from a real lock rather than a sleep.
    // The key is pinned to shard 1 (#697) while its hash names shard 0. That is
    // the mixed-placement deployment which lets two live runs of one key exist
    // at all. Uniqueness is a shard-local partial index, so neither shard's
    // index can see the other's row.
    let workflow_id = key_hashing_to(&router, "raced_start_wf", "raced", ShardId::new(0));
    let pinned = ExecutionId::new_for_shard(ShardId::new(1));
    let mut conn1 = shards.conn(ShardId::new(1)).await;
    insert_running_row(&mut conn1, "raced_start_wf", &workflow_id, pinned).await;

    let caller = ExecutionId::new_for_shard(ShardId::new(0));
    let mut conn0 = shards.conn(ShardId::new(0)).await;
    seed_cancel_caller(&mut conn0, caller, "raced_start_wf", &workflow_id).await;

    // Hold the pinned run's row. The fan-out's probes are plain reads, so this
    // lock does not block them. Resolution completes and reports one live run,
    // exactly as it does with no lock held. The cancel's own `FOR UPDATE` then
    // blocks, which parks the sweep between its fan-out and its terminal event.
    let mut blocker = shards.conn(ShardId::new(1)).await;
    hold_row_locked(&mut blocker, pinned).await;

    let mut watcher = shards.conn(ShardId::new(1)).await;
    let mut racer_conn = shards.conn(ShardId::new(0)).await;
    let racing = ExecutionId::new_for_shard(ShardId::new(0));
    let racing_key = workflow_id.clone();
    let sharded = shards.sharded_pool();

    let sweep = sweep_cancels(&mut conn0, sharded);
    let racing_start = async {
        wait_for_a_blocked_backend(&mut watcher).await;
        // Step 2 of the issue's interleaving: a run of the key starts on a
        // shard the fan-out has already read and reported empty.
        insert_running_row(&mut racer_conn, "raced_start_wf", &racing_key, racing).await;
        blocker
            .batch_execute("COMMIT")
            .await
            .expect("release the pinned run's row");
    };
    let ((), ()) = tokio::join!(sweep, racing_start);

    assert_eq!(
        load_execution(&mut conn1, pinned).await.state,
        "CANCELLED",
        "the cancel acts on the run its fan-out found, as it always has"
    );
    assert_eq!(
        load_execution(&mut racer_conn, racing).await.state,
        "RUNNING",
        "the racing start is the run the fan-out could not see"
    );
    assert!(
        !cancel_was_reported(&mut conn0, caller).await,
        "this is the durable wrong answer of issue #1313: the claim that \
         nothing runs under the key, recorded while the racing start is live \
         and is now the current run for that key"
    );

    // The later fan-out sees the window the first one ran in. The run it missed
    // is an ordinary second live copy to that fan-out. One copy is cancelled
    // per sweep, the way issue #1146's two-live-runs case already converges.
    sweep_cancels(&mut conn0, shards.sharded_pool()).await;
    assert_eq!(
        load_execution(&mut racer_conn, racing).await.state,
        "CANCELLED",
        "the run the first fan-out missed must still be cancelled"
    );

    // Every copy is terminal now, so this fan-out changes nothing and can
    // report what it observed.
    sweep_cancels(&mut conn0, shards.sharded_pool()).await;
    assert!(
        cancel_was_reported(&mut conn0, caller).await,
        "with every live copy cancelled and a fan-out that changed nothing, the \
         claim is true and is finally recorded"
    );
}
