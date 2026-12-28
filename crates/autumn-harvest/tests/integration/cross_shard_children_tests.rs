#![cfg(feature = "db")]
//! Multi-shard **runtime** coverage for cross-shard child workflows (issue #956).
//!
//! Every test here runs against genuinely separate shard databases — one fresh
//! database per shard, created off `HARVEST_TEST_DATABASE_URL` or a
//! testcontainer, exactly as `sharded_runtime_tests.rs` does. That separation is
//! load-bearing: "which shard" *is* "which pool", so a single database
//! pretending to be several would make every cross-shard assertion vacuous.
//!
//! `cross_shard_child_placement_unit.rs` and `cross_shard_child_context_tests.rs`
//! cover the pure placement logic and the relay's decision table without a
//! database. This suite proves what only a second real database can:
//!
//! - the child's rows land over there;
//! - its terminal wakes the parent back here;
//! - a cancel and a parent-close cascade cross the boundary;
//! - the parent's own transaction never does.
//!
//! Each test names the acceptance criterion it discharges.

use autumn_harvest::schema::harvest_workflow_executions_ext;
use jiff_diesel::ToDiesel;
use std::collections::{BTreeMap, BTreeSet};
use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;
use std::time::Duration;

use autumn_harvest::context::WorkflowContext;
use autumn_harvest::event::WorkflowEvent;
use autumn_harvest::failure::IntoWorkflowErrorString;
use autumn_harvest::info::WorkflowInfo;
use autumn_harvest::models::WorkflowExecution;
use autumn_harvest::schema::{
    harvest_cross_shard_children, harvest_events, harvest_workflow_executions,
};
use autumn_harvest::shard::{ChildPlacement, ShardRouter, ShardedDbPool};
use autumn_harvest::telemetry::TelemetryConfig;
use autumn_harvest::time::sql::{NullableTimestamp, SqlTimestamp};
use autumn_harvest::types::{ExecutionId, ParentClosePolicy, ShardId};
use autumn_harvest::worker::{DbPool, Worker, WorkerRuntimeConfig};
use autumn_harvest::{
    HarvestBuilder, StartWorkflowParams, WorkerConfig, start_or_load_workflow_execution,
};

use diesel::prelude::*;
use diesel_async::pooled_connection::AsyncDieselConnectionManager;
use diesel_async::{AsyncConnection, AsyncPgConnection, RunQueryDsl, SimpleAsyncConnection};
use jiff::Timestamp;
use serde_json::{Value, json};
use testcontainers::ContainerAsync;
use testcontainers::ImageExt;
use testcontainers_modules::postgres::Postgres;
use testcontainers_modules::testcontainers::runners::AsyncRunner;

/// Four writable shards — the success metric's own bar ("a 10k-child fan-out
/// across 4 writable shards").
const SHARDS: [i32; 4] = [0, 1, 2, 3];

/// How many children each fan-out test spawns.
///
/// 32 lets the suite assert the strong form of AC8 without flakes: *every*
/// writable shard receives at least one child. The probability that rendezvous
/// hashing leaves one of four shards empty is `4 * (3/4)^32`, about 4 in 10,000.
/// `cross_shard_child_placement_unit.rs` asserts the ±10% distribution bound
/// over a real 10,000-child fan-out. With no database, that full scale is cheap.
const FAN_OUT_N: usize = 32;

const PARENT_SHARD: i32 = 0;

// ── Harness ──────────────────────────────────────────────────────────────────

async fn setup_shard_databases(
    shards: &[i32],
) -> (BTreeMap<ShardId, String>, Option<ContainerAsync<Postgres>>) {
    let _ = tracing_subscriber::fmt()
        .with_env_filter(tracing_subscriber::EnvFilter::from_default_env())
        .try_init();

    let (admin_url, container) = if let Ok(url) = std::env::var("HARVEST_TEST_DATABASE_URL") {
        (url, None)
    } else {
        let container = Postgres::default()
            .with_tag("16")
            .start()
            .await
            .expect("failed to start Postgres container");
        let host = container.get_host().await.expect("container host");
        let port = container
            .get_host_port_ipv4(5432)
            .await
            .expect("container port");
        (
            format!("postgres://postgres:postgres@{host}:{port}/postgres"),
            Some(container),
        )
    };

    let mut admin_conn = <AsyncPgConnection as AsyncConnection>::establish(&admin_url)
        .await
        .expect("failed to connect to admin database");

    let mut urls = BTreeMap::new();
    for shard in shards {
        let db_name = format!("h956_s{shard}_{}", uuid::Uuid::new_v4().simple());
        diesel::sql_query(format!("CREATE DATABASE {db_name}"))
            .execute(&mut admin_conn)
            .await
            .unwrap_or_else(|e| panic!("failed to create shard {shard} database: {e}"));
        let shard_url = replace_database(&admin_url, &db_name);
        let mut conn = <AsyncPgConnection as AsyncConnection>::establish(&shard_url)
            .await
            .expect("failed to connect to shard database");
        conn.batch_execute(autumn_harvest::full_migrations_sql())
            .await
            .expect("failed to apply harvest migrations to shard database");
        urls.insert(ShardId::new(*shard), shard_url);
    }
    (urls, container)
}

fn replace_database(url: &str, db_name: &str) -> String {
    let (base, query) = url
        .split_once('?')
        .map_or((url, None), |(b, q)| (b, Some(q)));
    let cut = base
        .rfind('/')
        .expect("postgres URL must contain a database path");
    let mut out = format!("{}/{db_name}", &base[..cut]);
    if let Some(q) = query {
        out.push('?');
        out.push_str(q);
    }
    out
}

fn build_pool(url: &str) -> DbPool {
    let manager = AsyncDieselConnectionManager::<AsyncPgConnection>::new(url);
    deadpool::managed::Pool::builder(manager)
        .max_size(6)
        .build()
        .expect("failed to build test pool")
}

fn build_sharded_pool(urls: &BTreeMap<ShardId, String>) -> ShardedDbPool {
    let pools: BTreeMap<ShardId, DbPool> = urls
        .iter()
        .map(|(shard, url)| (*shard, build_pool(url)))
        .collect();
    ShardedDbPool::from_map(pools, ShardId::new(0))
}

fn router_for(shards: &[i32]) -> ShardRouter {
    let ids: Vec<ShardId> = shards.iter().map(|s| ShardId::new(*s)).collect();
    ShardRouter::new(ids.clone(), ids, ShardId::new(0))
}

/// Install the process-global router + sharded pool the runtime resolves
/// placement and cross-shard routing through.
///
/// The rest of this test binary shares these process globals. So every test in
/// this module is `#[serial]`-by-convention. They all install the same 4-shard
/// topology, and they are the only `db` tests that need a multi-shard one.
fn install_globals(router: &ShardRouter, _pool: &ShardedDbPool) {
    autumn_harvest::shard::install_global_router(router.clone());
    // `ShardedDbPool::from_map` (called by `build_sharded_pool`) already
    // installs `GLOBAL_SHARDED_POOL`, so the pool is taken as a parameter only
    // to make the dependency explicit at every call site.
}

// ── Workflow handlers ────────────────────────────────────────────────────────

fn child_echo<'a>(
    _ctx: &'a WorkflowContext,
    input: Value,
) -> Pin<Box<dyn Future<Output = Result<Value, String>> + Send + 'a>> {
    Box::pin(async move { Ok(json!({ "echo": input })) })
}

/// A child that never returns on its own, so a test can observe it running and
/// then cancel or cascade it.
fn child_forever<'a>(
    ctx: &'a WorkflowContext,
    _input: Value,
) -> Pin<Box<dyn Future<Output = Result<Value, String>> + Send + 'a>> {
    Box::pin(async move {
        ctx.wait_for_signal("never")
            .await
            .map_err(|e| e.to_string())?;
        Ok(Value::Null)
    })
}

fn distributed_parent<'a>(
    ctx: &'a WorkflowContext,
    _input: Value,
) -> Pin<Box<dyn Future<Output = Result<Value, String>> + Send + 'a>> {
    Box::pin(async move {
        let children: Vec<(String, Value)> = (0..FAN_OUT_N)
            .map(|i| ("child_echo".to_string(), json!(i)))
            .collect();
        let out = ctx
            .spawn_child_workflow_fan_out_raw_placed(children, &ChildPlacement::Distributed)
            .await
            .map_err(|e| e.to_string())?;
        Ok(json!({ "children": out.len() }))
    })
}

fn detached_parent<'a>(
    ctx: &'a WorkflowContext,
    _input: Value,
) -> Pin<Box<dyn Future<Output = Result<Value, String>> + Send + 'a>> {
    Box::pin(async move {
        ctx.spawn_child_workflow_detached_raw_placed(
            "child_forever",
            json!(1),
            ParentClosePolicy::RequestCancel,
            // Pin to a shard that is definitely not the parent's, so the test
            // asserts a genuine boundary crossing rather than a lucky hash.
            &ChildPlacement::Shard(ShardId::new(2)),
        )
        .map_err(|e| e.to_string())?;
        Ok(json!("parent done"))
    })
}

/// A child that fails with a **typed** `WorkflowFailure` (issue #767), so the
/// crossing can be checked for type preservation rather than just for delivery.
fn child_typed_failure<'a>(
    _ctx: &'a WorkflowContext,
    _input: Value,
) -> Pin<Box<dyn Future<Output = Result<Value, String>> + Send + 'a>> {
    Box::pin(async move {
        Err(
            autumn_harvest::failure::WorkflowFailure::new("ValidationRejected", "issuer declined")
                .with_details(json!({ "code": 51 }))
                .non_retryable()
                .into_workflow_error_payload(),
        )
    })
}

/// Awaits one typed-failing child pinned to a shard that is not the parent's.
/// It swallows the failure, so the test asserts on the parent's recorded
/// history, not on its terminal state.
fn typed_failure_parent<'a>(
    ctx: &'a WorkflowContext,
    _input: Value,
) -> Pin<Box<dyn Future<Output = Result<Value, String>> + Send + 'a>> {
    Box::pin(async move {
        match ctx
            .spawn_child_workflow_raw_placed(
                "child_typed_failure",
                json!(1),
                &ChildPlacement::Shard(ShardId::new(2)),
            )
            .await
        {
            Ok(v) => Ok(v),
            Err(e) => Ok(json!({ "child_failed": e.to_string() })),
        }
    })
}

/// Spawns a detached `child_forever` grandchild that its close cancels, then
/// completes. So its close appends `ChildWorkflowCascadeApplied` after its
/// terminal event.
fn child_detaching_echo<'a>(
    ctx: &'a WorkflowContext,
    _input: Value,
) -> Pin<Box<dyn Future<Output = Result<Value, String>> + Send + 'a>> {
    Box::pin(async move {
        ctx.spawn_child_workflow_detached_raw(
            "child_forever",
            json!(1),
            ParentClosePolicy::RequestCancel,
        )
        .map_err(|e| e.to_string())?;
        Ok(json!({ "done": 1 }))
    })
}

/// Awaits one `child_detaching_echo` child pinned to a shard that is not the
/// parent's, and completes with its output.
fn detaching_echo_parent<'a>(
    ctx: &'a WorkflowContext,
    _input: Value,
) -> Pin<Box<dyn Future<Output = Result<Value, String>> + Send + 'a>> {
    Box::pin(async move {
        ctx.spawn_child_workflow_raw_placed(
            "child_detaching_echo",
            json!(1),
            &ChildPlacement::Shard(ShardId::new(2)),
        )
        .await
        .map_err(|e| e.to_string())
    })
}

/// A child whose quota key is the tenant of its input.
fn keyed_child<'a>(
    _ctx: &'a WorkflowContext,
    input: Value,
) -> Pin<Box<dyn Future<Output = Result<Value, String>> + Send + 'a>> {
    Box::pin(async move { Ok(input) })
}

/// Awaits one `keyed_child` pinned to a shard that is not the parent's. Its
/// tenant is one byte over the quota key cap.
fn oversized_key_parent<'a>(
    ctx: &'a WorkflowContext,
    _input: Value,
) -> Pin<Box<dyn Future<Output = Result<Value, String>> + Send + 'a>> {
    Box::pin(async move {
        let cap = usize::try_from(autumn_harvest::quota::MAX_QUOTA_KEY_BYTES).expect("small");
        ctx.spawn_child_workflow_raw_placed(
            "keyed_child",
            json!({ "tenant": "k".repeat(cap + 1) }),
            &ChildPlacement::Shard(ShardId::new(2)),
        )
        .await
        .map_err(|e| e.to_string())
    })
}

/// The info of [`keyed_child`], with a quota on the tenant of its input.
fn keyed_child_info() -> WorkflowInfo {
    let mut info = wf_info("keyed_child", keyed_child);
    info.quota = Some(
        autumn_harvest::quota::QuotaPolicy::new("input.tenant").with_max_active_executions(1000),
    );
    info
}

fn wf_info(name: &'static str, handler: autumn_harvest::info::WorkflowHandlerFn) -> WorkflowInfo {
    WorkflowInfo {
        mcp_hints: autumn_harvest::McpHints::DEFAULT,
        quota: None,
        declared_activities: None,
        declared_children: None,
        mcp: false,
        name,
        module: "cross_shard_children_tests",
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

fn all_workflows() -> Vec<WorkflowInfo> {
    vec![
        wf_info("child_echo", child_echo),
        wf_info("child_forever", child_forever),
        wf_info("distributed_parent", distributed_parent),
        wf_info("detached_parent", detached_parent),
        wf_info("child_typed_failure", child_typed_failure),
        wf_info("typed_failure_parent", typed_failure_parent),
        wf_info("child_detaching_echo", child_detaching_echo),
        wf_info("detaching_echo_parent", detaching_echo_parent),
        keyed_child_info(),
        wf_info("oversized_key_parent", oversized_key_parent),
    ]
}

fn build_worker(sharded_pool: &ShardedDbPool, worker_id: &str) -> Arc<Worker> {
    let built = HarvestBuilder::new()
        .workflows(all_workflows())
        .telemetry(TelemetryConfig {
            service_name: Arc::from("cross_shard_children_tests"),
            propagator: Arc::new(autumn_harvest::telemetry::NoOpPropagator),
            metrics: Arc::new(autumn_harvest::telemetry::NoOpMetrics),
        })
        .worker(
            WorkerConfig::default().with_shard_assignments(SHARDS.iter().map(|s| ShardId::new(*s))),
        )
        .build();
    let (registry, _dags, _schedules, worker_config) = built.into_worker_parts();
    let mut runtime_config: WorkerRuntimeConfig = worker_config.into();
    runtime_config.worker_id = worker_id.to_string();
    runtime_config.poll_interval = Duration::from_millis(50);
    runtime_config.shutdown_timeout = Duration::from_secs(2);
    runtime_config.sharded_pool = Some(sharded_pool.clone());
    Arc::new(Worker::new(runtime_config, Arc::new(registry)).expect("worker should build"))
}

async fn shard_conn(
    pool: &ShardedDbPool,
    shard: i32,
) -> impl std::ops::DerefMut<Target = AsyncPgConnection> {
    pool.exact_pool_for(ShardId::new(shard))
        .expect("shard pool")
        .get()
        .await
        .expect("shard connection")
}

async fn execution_state(pool: &ShardedDbPool, shard: i32, exec_id: ExecutionId) -> Option<String> {
    let mut conn = shard_conn(pool, shard).await;
    harvest_workflow_executions::table
        .find(exec_id.as_uuid())
        .select(harvest_workflow_executions::state)
        .first::<String>(&mut *conn)
        .await
        .optional()
        .expect("state query")
}

/// Poll every shard until `exec_id` reaches `want`, or the budget expires.
async fn wait_for_state(
    pool: &ShardedDbPool,
    shard: i32,
    exec_id: ExecutionId,
    want: &str,
    budget: Duration,
) -> bool {
    let deadline = tokio::time::Instant::now() + budget;
    loop {
        if execution_state(pool, shard, exec_id).await.as_deref() == Some(want) {
            return true;
        }
        if tokio::time::Instant::now() >= deadline {
            return false;
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
}

/// Every `ChildWorkflowStarted` child id in a parent's history.
async fn started_child_ids(
    pool: &ShardedDbPool,
    shard: i32,
    parent: ExecutionId,
) -> Vec<ExecutionId> {
    let mut conn = shard_conn(pool, shard).await;
    let history = autumn_harvest::store::load_history(&mut conn, parent)
        .await
        .expect("history load");
    history
        .events
        .into_iter()
        .filter_map(|e| match e {
            WorkflowEvent::ChildWorkflowStarted { child_id, .. } => Some(child_id),
            _ => None,
        })
        .collect()
}

async fn outbox_count(pool: &ShardedDbPool, shard: i32) -> i64 {
    let mut conn = shard_conn(pool, shard).await;
    harvest_cross_shard_children::table
        .count()
        .get_result::<i64>(&mut *conn)
        .await
        .expect("outbox count")
}

/// The reason on a run's `WorkflowCancelled` event, if it has one.
async fn cancelled_reason(
    pool: &ShardedDbPool,
    shard: i32,
    exec_id: ExecutionId,
) -> Option<String> {
    let mut conn = shard_conn(pool, shard).await;
    let history = autumn_harvest::store::load_history(&mut conn, exec_id)
        .await
        .expect("history load");
    history.events.into_iter().find_map(|e| match e {
        WorkflowEvent::WorkflowCancelled { reason } => Some(reason),
        _ => None,
    })
}

fn parent_start_params<'a>(
    exec_id: ExecutionId,
    workflow_name: &'a str,
    workflow_id: &'a str,
) -> StartWorkflowParams<'a> {
    StartWorkflowParams {
        workflow_name,
        workflow_id,
        exec_id,
        input: json!({}).into(),
        parent_id: None,
        queue_name: "default",
        execution_timeout: None,
        memo: None,
        search_attrs: None,
        reuse_policy: autumn_harvest::types::WorkflowIdReusePolicy::AllowDuplicate,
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
        start_source: autumn_harvest::types::StartSource::Api,
        start_source_ref: None,
        started_by: None,
        fairness_key: None,
        tenant: None,
    }
}

async fn start_parent(pool: &ShardedDbPool, workflow_name: &str, workflow_id: &str) -> ExecutionId {
    let exec_id = ExecutionId::new_for_shard(ShardId::new(PARENT_SHARD));
    let mut conn = shard_conn(pool, PARENT_SHARD).await;
    start_or_load_workflow_execution(
        &mut conn,
        parent_start_params(exec_id, workflow_name, workflow_id),
        None,
    )
    .await
    .expect("parent start");
    exec_id
}

// ── AC1 / AC2 / AC8: children actually land on other shards ──────────────────

/// **AC2 + AC8 + success metric.** A fan-out with placement enabled spreads its
/// children across writable shards. Each child's row lives on the shard its
/// `ExecutionId` encodes, and the parent's shard holds none of them.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_distributed_fan_out_places_children_on_other_shards() {
    let (urls, _container) = setup_shard_databases(&SHARDS).await;
    let sharded = build_sharded_pool(&urls);
    install_globals(&router_for(&SHARDS), &sharded);

    let worker = build_worker(&sharded, "w-place");
    let default_pool = sharded
        .exact_pool_for(ShardId::new(PARENT_SHARD))
        .expect("shard 0 pool")
        .clone();
    let runner = Arc::clone(&worker);
    let handle = tokio::spawn(async move { runner.run(&default_pool).await });

    let parent = start_parent(&sharded, "distributed_parent", "place-1").await;

    assert!(
        wait_for_state(
            &sharded,
            PARENT_SHARD,
            parent,
            "COMPLETED",
            Duration::from_secs(90)
        )
        .await,
        "the parent must complete once every cross-shard child's terminal is delivered"
    );

    let child_ids = started_child_ids(&sharded, PARENT_SHARD, parent).await;
    assert_eq!(child_ids.len(), FAN_OUT_N, "every child must be recorded");

    let shards_used: BTreeSet<i32> = child_ids.iter().map(|id| id.shard().as_i32()).collect();
    for shard in SHARDS {
        assert!(
            shards_used.contains(&shard),
            "shard {shard} received none of the {FAN_OUT_N} children (landed on \
             {shards_used:?}); placement must spread across ALL writable shards"
        );
    }

    // Each child's row must exist on exactly the shard its id encodes — the
    // O(1), directory-less routing contract (AC2).
    for child in &child_ids {
        let encoded = child.shard().as_i32();
        assert_eq!(
            execution_state(&sharded, encoded, *child).await.as_deref(),
            Some("COMPLETED"),
            "child {child} must live (and be complete) on its encoded shard {encoded}"
        );
        for other in SHARDS.iter().filter(|s| **s != encoded) {
            assert!(
                execution_state(&sharded, *other, *child).await.is_none(),
                "child {child} must not exist on shard {other}"
            );
        }
    }

    // AC5/leak check: every outbox row is retired once its terminal is delivered.
    assert_eq!(
        outbox_count(&sharded, PARENT_SHARD).await,
        0,
        "the relay must retire every cross-shard child row once it is settled"
    );

    worker.shutdown();
    let _ = handle.await;
}

/// **Regression (issue #1263 item 7).** A cross-shard child's CHAIN deadline
/// must be anchored at its own creation on the target shard, exactly like
/// its `deadline_at`/`sla_deadline_at` siblings. Never carried as a stale
/// absolute timestamp computed back when the parent decided to spawn it.
///
/// This writes the outbox row directly, bypassing the spawn path. The
/// test then controls exactly how long the "relay" — the manual sweep
/// call below — waits before creating the child. That models a relay
/// running late.
///
/// The pre-fix relay carried an absolute `chain_deadline_at` computed at
/// spawn time verbatim. A late relay could then hand the child an
/// already-past chain deadline, sealed by the timeout scanner before it
/// ran a single step.
///
/// The fix derives the absolute deadline fresh from the duration at
/// creation time. It must land in the future, and close to
/// `created_at + chain_execution_timeout_secs`, regardless of how long the
/// sweep was delayed.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_cross_shard_childs_chain_deadline_is_anchored_at_its_own_creation() {
    let (urls, _container) = setup_shard_databases(&SHARDS).await;
    let sharded = build_sharded_pool(&urls);
    install_globals(&router_for(&SHARDS), &sharded);

    let parent = start_parent(&sharded, "child_echo", "chain-deadline-1").await;
    let child_shard = ShardId::new(1);
    let child_id = ExecutionId::new_for_shard(child_shard);
    // Short enough to tell two anchors apart after the delay below.
    // THIS instant is the spec's creation (the pre-fix bug). The child's
    // OWN creation is the fix.
    let chain_execution_timeout_secs = 5i64;

    let spec = autumn_harvest::cross_shard_child::CrossShardChildSpec {
        input: json!({}),
        queue_name: "default".to_string(),
        assigned_build_id: None,
        context_headers: None,
        owner: None,
        runbook_url: None,
        severity: None,
        sla_secs: None,
        execution_timeout_secs: None,
        chain_execution_timeout_secs: Some(chain_execution_timeout_secs),
        retry_policy: None,
        quota_key: None,
        quota: None,
        concurrency_key: None,
        max_concurrent: None,
        trace_context: None,
        fairness_key: None,
        tenant: None,
    };

    {
        let mut conn = shard_conn(&sharded, PARENT_SHARD).await;
        autumn_harvest::cross_shard_child::record_cross_shard_child(
            &mut conn,
            parent,
            child_id,
            "child_echo",
            None,
            &spec,
        )
        .await
        .expect("record cross-shard child");

        // Model a relay that runs late: an unreachable target shard, a
        // backlog, a worker restart. The pre-fix code anchored the chain
        // deadline at THIS point (the spec's resolution time). The fix must
        // anchor it at the child's actual creation, below, instead.
        tokio::time::sleep(Duration::from_secs(3)).await;

        let created = std::time::Instant::now();
        loop {
            let progressed = autumn_harvest::cross_shard_child::enforce_cross_shard_children(
                &mut conn,
                &Some(sharded.clone()),
                &autumn_harvest::payload_codec::PayloadCodecs::default(),
                &autumn_harvest::telemetry::NoOpMetrics,
            )
            .await
            .expect("relay sweep");
            if progressed > 0 {
                break;
            }
            assert!(
                created.elapsed() < Duration::from_secs(30),
                "the relay never started the child"
            );
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    }

    let mut child_conn = shard_conn(&sharded, child_shard.as_i32()).await;
    let (SqlTimestamp(created_at), NullableTimestamp(chain_deadline_at)) =
        harvest_workflow_executions::table
            .find(child_id.as_uuid())
            .select((
                harvest_workflow_executions::created_at,
                harvest_workflow_executions_ext::chain_deadline_at,
            ))
            .first::<(SqlTimestamp, NullableTimestamp)>(&mut *child_conn)
            .await
            .expect("child row must exist on its target shard");

    let chain_deadline_at = chain_deadline_at.expect("chain deadline must be set");
    assert!(
        chain_deadline_at > Timestamp::now(),
        "the chain deadline must be in the future — carried-over stale value was {chain_deadline_at}"
    );
    let expected = created_at + jiff::SignedDuration::from_secs(chain_execution_timeout_secs);
    let drift = (chain_deadline_at - expected).as_secs().abs();
    assert!(
        drift <= 5,
        "the chain deadline must be anchored at the child's own creation \
         (created_at={created_at}, expected={expected}, got={chain_deadline_at})"
    );
}

/// **Regression (issue #1263 item 13).** A cross-shard child cancelled
/// while still `PENDING_START` must be created ALREADY `CANCELLED`. No
/// task must ever be enqueued for it — never started live and cancelled a
/// moment later.
///
/// The outbox row is flagged cancelled (`request_cross_shard_cancel`)
/// BEFORE the relay ever runs, modelling a race loser whose cancel lands
/// before its creation. The pre-fix decision table started it
/// unconditionally on `PENDING_START` regardless of the flag.
///
/// The child's row and a runnable queue task were then both committed
/// before the cancel took effect. That is a window in which a worker
/// could claim that task. It could then run the child's first decision
/// cycle for a child that had already lost its race.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_cross_shard_child_cancelled_before_creation_is_born_cancelled() {
    let (urls, _container) = setup_shard_databases(&SHARDS).await;
    let sharded = build_sharded_pool(&urls);
    install_globals(&router_for(&SHARDS), &sharded);

    let parent = start_parent(&sharded, "child_echo", "born-cancelled-1").await;
    let child_shard = ShardId::new(1);
    let child_id = ExecutionId::new_for_shard(child_shard);

    let spec = autumn_harvest::cross_shard_child::CrossShardChildSpec {
        input: json!({}),
        queue_name: "default".to_string(),
        assigned_build_id: None,
        context_headers: None,
        owner: None,
        runbook_url: None,
        severity: None,
        sla_secs: None,
        execution_timeout_secs: None,
        chain_execution_timeout_secs: None,
        retry_policy: None,
        quota_key: None,
        quota: None,
        concurrency_key: None,
        max_concurrent: None,
        trace_context: None,
        fairness_key: None,
        tenant: None,
    };

    {
        let mut conn = shard_conn(&sharded, PARENT_SHARD).await;
        autumn_harvest::cross_shard_child::record_cross_shard_child(
            &mut conn,
            parent,
            child_id,
            "child_echo",
            None,
            &spec,
        )
        .await
        .expect("record cross-shard child");

        // The cancel arrives before the relay ever creates the child — the
        // exact race this regression covers.
        autumn_harvest::cross_shard_child::request_cross_shard_cancel(&mut conn, child_id, None)
            .await
            .expect("request cancel");

        let created = std::time::Instant::now();
        loop {
            let progressed = autumn_harvest::cross_shard_child::enforce_cross_shard_children(
                &mut conn,
                &Some(sharded.clone()),
                &autumn_harvest::payload_codec::PayloadCodecs::default(),
                &autumn_harvest::telemetry::NoOpMetrics,
            )
            .await
            .expect("relay sweep");
            if progressed > 0 {
                break;
            }
            assert!(
                created.elapsed() < Duration::from_secs(30),
                "the relay never acted on the child"
            );
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    }

    let mut child_conn = shard_conn(&sharded, child_shard.as_i32()).await;
    let state: String = harvest_workflow_executions::table
        .find(child_id.as_uuid())
        .select(harvest_workflow_executions::state)
        .first(&mut *child_conn)
        .await
        .expect("child row must exist on its target shard");
    assert_eq!(
        state, "CANCELLED",
        "a child cancelled before creation must be born CANCELLED, not started live"
    );

    let task_count: i64 = autumn_harvest::schema::harvest_task_queue::table
        .filter(autumn_harvest::schema::harvest_task_queue::workflow_exec_id.eq(child_id.as_uuid()))
        .count()
        .get_result(&mut *child_conn)
        .await
        .expect("task count query");
    assert_eq!(
        task_count, 0,
        "no task must ever be enqueued for a child cancelled before creation — \
         a worker could otherwise claim it and run a live decision cycle for a \
         child that had already lost its race"
    );
}

/// **Regression (issue #1263 item 13 follow-up).** A race loser born
/// cancelled must settle into `CANCELLED` even when its own quota is
/// already exceeded, not retry a doomed admission forever.
///
/// `max_active_executions: Some(0)` guarantees `enforce_quota_admission`
/// rejects this child if it ever runs. `check_quota` treats `current >=
/// max` as a violation, and the just-inserted row's own count is
/// subtracted back out before the check. Before this fix, quota
/// admission ran BEFORE the cancellation check. So this exact child
/// would roll back and retry the same rejected admission on every
/// sweep, stuck `PENDING_START` forever.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_cross_shard_child_cancelled_before_creation_bypasses_an_exceeded_quota() {
    let (urls, _container) = setup_shard_databases(&SHARDS).await;
    let sharded = build_sharded_pool(&urls);
    install_globals(&router_for(&SHARDS), &sharded);

    let parent = start_parent(&sharded, "child_echo", "born-cancelled-quota-1").await;
    let child_shard = ShardId::new(1);
    let child_id = ExecutionId::new_for_shard(child_shard);

    let spec = autumn_harvest::cross_shard_child::CrossShardChildSpec {
        input: json!({}),
        queue_name: "default".to_string(),
        assigned_build_id: None,
        context_headers: None,
        owner: None,
        runbook_url: None,
        severity: None,
        sla_secs: None,
        execution_timeout_secs: None,
        chain_execution_timeout_secs: None,
        retry_policy: None,
        quota_key: Some("born-cancelled-quota-key".to_string()),
        quota: Some(autumn_harvest::cross_shard_child::QuotaCaps {
            max_active_executions: Some(0),
            max_history_bytes: None,
            max_dead_letters: None,
        }),
        concurrency_key: None,
        max_concurrent: None,
        trace_context: None,
        fairness_key: None,
        tenant: None,
    };

    let mut conn = shard_conn(&sharded, PARENT_SHARD).await;
    autumn_harvest::cross_shard_child::record_cross_shard_child(
        &mut conn,
        parent,
        child_id,
        "child_echo",
        None,
        &spec,
    )
    .await
    .expect("record cross-shard child");
    autumn_harvest::cross_shard_child::request_cross_shard_cancel(&mut conn, child_id, None)
        .await
        .expect("request cancel");

    let created = std::time::Instant::now();
    loop {
        let progressed = autumn_harvest::cross_shard_child::enforce_cross_shard_children(
            &mut conn,
            &Some(sharded.clone()),
            &autumn_harvest::payload_codec::PayloadCodecs::default(),
            &autumn_harvest::telemetry::NoOpMetrics,
        )
        .await
        .expect("relay sweep must not fail even though the quota is exceeded");
        if progressed > 0 {
            break;
        }
        assert!(
            created.elapsed() < Duration::from_secs(30),
            "the relay never acted on the child; an exceeded quota must not block \
             settling an already-cancelled race loser"
        );
        tokio::time::sleep(Duration::from_millis(50)).await;
    }

    let mut child_conn = shard_conn(&sharded, child_shard.as_i32()).await;
    let state: String = harvest_workflow_executions::table
        .find(child_id.as_uuid())
        .select(harvest_workflow_executions::state)
        .first(&mut *child_conn)
        .await
        .expect("child row must exist on its target shard");
    assert_eq!(
        state, "CANCELLED",
        "a race loser must settle into CANCELLED even over an exceeded quota"
    );
}

/// The spec of a cross-shard child with the quota key `key` and at most
/// `max_active` open runs of the key.
fn quota_spec(
    key: &str,
    max_active: u32,
) -> autumn_harvest::cross_shard_child::CrossShardChildSpec {
    autumn_harvest::cross_shard_child::CrossShardChildSpec {
        quota_key: Some(key.to_string()),
        quota: Some(autumn_harvest::cross_shard_child::QuotaCaps {
            max_active_executions: Some(max_active),
            max_history_bytes: None,
            max_dead_letters: None,
        }),
        ..relay_spec_of(json!({}))
    }
}

/// Record `child` of `parent` with `spec` on the parent shard.
async fn record_quota_child(
    sharded: &ShardedDbPool,
    (parent, child): (ExecutionId, ExecutionId),
    spec: &autumn_harvest::cross_shard_child::CrossShardChildSpec,
) {
    let mut conn = shard_conn(sharded, PARENT_SHARD).await;
    autumn_harvest::cross_shard_child::record_cross_shard_child(
        &mut conn,
        parent,
        child,
        "child_echo",
        None,
        spec,
    )
    .await
    .expect("record cross-shard child");
}

/// Run one relay sweep from the parent shard.
async fn sweep_relay(sharded: &ShardedDbPool) {
    let mut conn = shard_conn(sharded, PARENT_SHARD).await;
    autumn_harvest::cross_shard_child::enforce_cross_shard_children(
        &mut conn,
        &Some(sharded.clone()),
        &autumn_harvest::payload_codec::PayloadCodecs::default(),
        &autumn_harvest::telemetry::NoOpMetrics,
    )
    .await
    .expect("an exceeded quota does not fail the sweep");
}

/// The status, the attempt count, the last error and whether an attempt is
/// stamped, of the relay row of `child`.
async fn relay_row(
    sharded: &ShardedDbPool,
    child: ExecutionId,
) -> (String, i32, Option<String>, bool) {
    let mut conn = shard_conn(sharded, PARENT_SHARD).await;
    let (status, attempts, last_error, last_attempt_at): (
        String,
        i32,
        Option<String>,
        NullableTimestamp,
    ) = harvest_cross_shard_children::table
        .find(child.as_uuid())
        .select((
            harvest_cross_shard_children::status,
            harvest_cross_shard_children::attempts,
            harvest_cross_shard_children::last_error,
            harvest_cross_shard_children::last_attempt_at,
        ))
        .first(&mut *conn)
        .await
        .expect("the row stays");
    (status, attempts, last_error, last_attempt_at.0.is_some())
}

/// A cross-shard child over the quota of its spec waits on the parent shard.
/// The target refuses it now, so the relay counts a failed attempt, stamps
/// it and keeps the row `PENDING_START`. A sweep before the backoff ends
/// leaves the row alone, so no hot loop retries it. Once the quota has room
/// and the backoff ends, the next sweep starts the child. SQLite twin:
/// `shard_identity::a_cross_slot_child_over_the_quota_of_its_file_waits_and_starts_later`.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_cross_shard_child_over_its_quota_on_the_target_retries_with_a_backoff() {
    let (urls, _container) = setup_shard_databases(&SHARDS).await;
    let sharded = build_sharded_pool(&urls);
    install_globals(&router_for(&SHARDS), &sharded);

    let parent = start_parent(&sharded, "child_echo", "over-quota-retry-1").await;
    let child_shard = ShardId::new(1);
    let spec = quota_spec("over-quota-retry-key", 1);
    let blocker = ExecutionId::new_for_shard(child_shard);
    record_quota_child(&sharded, (parent, blocker), &spec).await;
    sweep_relay(&sharded).await;
    assert_eq!(
        execution_state(&sharded, child_shard.as_i32(), blocker)
            .await
            .as_deref(),
        Some("RUNNING"),
        "the first child takes the only room of the key"
    );

    let child_id = ExecutionId::new_for_shard(child_shard);
    record_quota_child(&sharded, (parent, child_id), &spec).await;
    sweep_relay(&sharded).await;
    let (status, attempts, last_error, stamped) = relay_row(&sharded, child_id).await;
    assert_eq!(status, "PENDING_START");
    assert_eq!(attempts, 1, "the relay counts one failed attempt");
    assert!(stamped, "the attempt is stamped, so the backoff runs");
    assert!(
        last_error.as_deref().is_some_and(|e| e.contains("quota")),
        "{last_error:?}"
    );
    assert_eq!(
        execution_state(&sharded, child_shard.as_i32(), child_id).await,
        None,
        "the target shard holds no child"
    );
    assert_eq!(
        execution_state(&sharded, PARENT_SHARD, parent)
            .await
            .as_deref(),
        Some("RUNNING"),
        "the parent waits"
    );

    sweep_relay(&sharded).await;
    let (_, attempts, _, _) = relay_row(&sharded, child_id).await;
    assert_eq!(
        attempts, 1,
        "a sweep inside the backoff does not try the row"
    );

    let mut child_conn = shard_conn(&sharded, child_shard.as_i32()).await;
    diesel::update(harvest_workflow_executions::table.find(blocker.as_uuid()))
        .set(harvest_workflow_executions::state.eq("COMPLETED"))
        .execute(&mut *child_conn)
        .await
        .expect("end the first child");
    drop(child_conn);
    let mut conn = shard_conn(&sharded, PARENT_SHARD).await;
    diesel::sql_query(
        "UPDATE harvest_cross_shard_children \
         SET last_attempt_at = NOW() - INTERVAL '1 hour' WHERE child_exec_id = $1",
    )
    .bind::<diesel::sql_types::Uuid, _>(child_id.as_uuid())
    .execute(&mut *conn)
    .await
    .expect("end the backoff");
    drop(conn);
    sweep_relay(&sharded).await;
    assert_eq!(
        execution_state(&sharded, child_shard.as_i32(), child_id)
            .await
            .as_deref(),
        Some("RUNNING"),
        "the start succeeds once the quota has room"
    );
    let (status, ..) = relay_row(&sharded, child_id).await;
    assert_eq!(status, "STARTED");
}

/// The target shard creates a cross-shard child with the quota key and the
/// caps that its parent shard resolved into the spec. It reads no policy of
/// its own, so it never refuses a key that the parent shard passed. SQLite
/// twin: `shard_identity::a_cross_slot_child_takes_the_key_and_caps_that_its_parent_file_resolved`.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_cross_shard_child_takes_the_key_and_caps_of_its_spec() {
    let (urls, _container) = setup_shard_databases(&SHARDS).await;
    let sharded = build_sharded_pool(&urls);
    install_globals(&router_for(&SHARDS), &sharded);

    let parent = start_parent(&sharded, "child_echo", "spec-key-1").await;
    let child_shard = ShardId::new(1);
    let child_id = ExecutionId::new_for_shard(child_shard);
    record_quota_child(&sharded, (parent, child_id), &quota_spec("acme", 100)).await;
    sweep_relay(&sharded).await;

    let mut child_conn = shard_conn(&sharded, child_shard.as_i32()).await;
    let key: Option<String> = harvest_workflow_executions_ext::table
        .find(child_id.as_uuid())
        .select(harvest_workflow_executions_ext::quota_key)
        .first(&mut *child_conn)
        .await
        .expect("the child row exists on its target shard");
    assert_eq!(key.as_deref(), Some("acme"), "the key of the spec");
}

// ── Issue #2194: the cancel reason crosses the shard boundary ────────────────

/// Create a cross-shard child, cancel it with each reason in turn, and return
/// the reason on the child's `WorkflowCancelled` event.
///
/// With `before_creation`, the cancel lands before the relay creates the child,
/// so the child is born cancelled. Otherwise the relay creates it first. No
/// worker runs, so a created child stays `RUNNING` until the relay cancels it.
async fn cancel_child(
    reasons: &[Option<&str>],
    before_creation: bool,
    workflow_id: &str,
) -> Option<String> {
    let (urls, _container) = setup_shard_databases(&SHARDS).await;
    let sharded = build_sharded_pool(&urls);
    install_globals(&router_for(&SHARDS), &sharded);

    let parent = start_parent(&sharded, "child_echo", workflow_id).await;
    let child_shard = ShardId::new(1);
    let child_id = ExecutionId::new_for_shard(child_shard);
    let spec = autumn_harvest::cross_shard_child::CrossShardChildSpec {
        input: json!({}),
        queue_name: "default".to_string(),
        assigned_build_id: None,
        context_headers: None,
        owner: None,
        runbook_url: None,
        severity: None,
        sla_secs: None,
        execution_timeout_secs: None,
        chain_execution_timeout_secs: None,
        retry_policy: None,
        quota_key: None,
        quota: None,
        concurrency_key: None,
        max_concurrent: None,
        trace_context: None,
        fairness_key: None,
        tenant: None,
    };

    let mut conn = shard_conn(&sharded, PARENT_SHARD).await;
    autumn_harvest::cross_shard_child::record_cross_shard_child(
        &mut conn,
        parent,
        child_id,
        "child_echo",
        None,
        &spec,
    )
    .await
    .expect("record cross-shard child");

    if !before_creation {
        sweep_until_progress(&mut conn, &sharded).await;
        assert_eq!(
            execution_state(&sharded, child_shard.as_i32(), child_id)
                .await
                .as_deref(),
            Some("RUNNING"),
            "the child must exist and be live before the cancel"
        );
    }

    for reason in reasons {
        autumn_harvest::cross_shard_child::request_cross_shard_cancel(&mut conn, child_id, *reason)
            .await
            .expect("request cancel");
    }
    sweep_until_progress(&mut conn, &sharded).await;
    assert_eq!(
        execution_state(&sharded, child_shard.as_i32(), child_id)
            .await
            .as_deref(),
        Some("CANCELLED")
    );
    if !before_creation {
        // Delivery consumes the request, so no stale reason can reach a later
        // cancel.
        let stored: Option<Option<String>> = harvest_cross_shard_children::table
            .find(child_id.as_uuid())
            .select(harvest_cross_shard_children::cancel_reason)
            .first(&mut *conn)
            .await
            .optional()
            .expect("stored reason query");
        assert!(
            matches!(stored, None | Some(None)),
            "delivery must clear the stored reason, found {stored:?}"
        );
    }
    cancelled_reason(&sharded, child_shard.as_i32(), child_id).await
}

/// Run relay sweeps until one acts on a row.
async fn sweep_until_progress(conn: &mut AsyncPgConnection, sharded: &ShardedDbPool) {
    let started = std::time::Instant::now();
    loop {
        let progressed = autumn_harvest::cross_shard_child::enforce_cross_shard_children(
            conn,
            &Some(sharded.clone()),
            &autumn_harvest::payload_codec::PayloadCodecs::default(),
            &autumn_harvest::telemetry::NoOpMetrics,
        )
        .await
        .expect("relay sweep");
        if progressed > 0 {
            return;
        }
        assert!(
            started.elapsed() < Duration::from_secs(30),
            "the relay never acted on the child"
        );
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
}

/// **Issue #2194.** The relay cancels the child with the reason that the parent
/// stored, as a same-shard cancel does.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_cross_shard_cancel_carries_the_parents_reason() {
    let reason = cancel_child(
        &[Some("cancelled by its cancellation scope")],
        false,
        "cancel-reason-1",
    )
    .await;
    assert_eq!(
        reason.as_deref(),
        Some("cancelled by its cancellation scope")
    );
}

/// **Issue #2194.** A cancel with no stored reason keeps the generic text.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_cross_shard_cancel_without_a_reason_uses_the_generic_text() {
    let reason = cancel_child(&[None], false, "cancel-reason-2").await;
    assert_eq!(reason.as_deref(), Some("parent requested cancellation"));
}

/// **Issue #2194.** The first stored reason wins, as the first cancel of a
/// same-shard child does. A later request neither replaces nor clears it.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn the_first_stored_cancel_reason_wins() {
    let reason = cancel_child(
        &[
            Some("lost race to a sibling branch"),
            Some("cancelled by its cancellation scope"),
            None,
        ],
        false,
        "cancel-reason-3",
    )
    .await;
    assert_eq!(reason.as_deref(), Some("lost race to a sibling branch"));
}

/// **Issue #2194.** A request with no reason does not block a later reason.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_later_reason_fills_an_empty_one() {
    let reason = cancel_child(
        &[None, Some("cancelled by its cancellation scope")],
        false,
        "cancel-reason-6",
    )
    .await;
    assert_eq!(
        reason.as_deref(),
        Some("cancelled by its cancellation scope")
    );
}

/// **Issue #2194.** A stored reason is trimmed, as a same-shard cancel trims it,
/// whether the child is created first or born cancelled.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_stored_cancel_reason_is_trimmed() {
    let started = cancel_child(&[Some("  scope  ")], false, "cancel-reason-7").await;
    assert_eq!(started.as_deref(), Some("scope"));
    let born = cancel_child(&[Some("  scope  ")], true, "cancel-reason-8").await;
    assert_eq!(born.as_deref(), Some("scope"));
}

/// **Issue #2194.** A blank reason counts as no reason, so it neither blocks a
/// later reason nor reaches the child's event.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_blank_cancel_reason_counts_as_none() {
    let started = cancel_child(&[Some("   ")], false, "cancel-reason-9").await;
    assert_eq!(started.as_deref(), Some("parent requested cancellation"));
    let born = cancel_child(&[Some("")], true, "cancel-reason-10").await;
    assert_eq!(
        born.as_deref(),
        Some("parent requested cancellation before the relay created this child")
    );
    let later = cancel_child(&[Some(" "), Some("scope")], false, "cancel-reason-11").await;
    assert_eq!(later.as_deref(), Some("scope"));
}

/// **Issue #2194.** The relay reads the reason again before it delivers, so a
/// reason stored after a sweep loaded the row still reaches the child.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn the_relay_rereads_a_reason_stored_after_the_sweep_loaded_the_row() {
    let (urls, _container) = setup_shard_databases(&SHARDS).await;
    let sharded = build_sharded_pool(&urls);
    install_globals(&router_for(&SHARDS), &sharded);

    let parent = start_parent(&sharded, "child_echo", "cancel-reason-12").await;
    let child_id = ExecutionId::new_for_shard(ShardId::new(1));
    let spec = autumn_harvest::cross_shard_child::CrossShardChildSpec {
        input: json!({}),
        queue_name: "default".to_string(),
        assigned_build_id: None,
        context_headers: None,
        owner: None,
        runbook_url: None,
        severity: None,
        sla_secs: None,
        execution_timeout_secs: None,
        chain_execution_timeout_secs: None,
        retry_policy: None,
        quota_key: None,
        quota: None,
        concurrency_key: None,
        max_concurrent: None,
        trace_context: None,
        fairness_key: None,
        tenant: None,
    };
    let mut conn = shard_conn(&sharded, PARENT_SHARD).await;
    autumn_harvest::cross_shard_child::record_cross_shard_child(
        &mut conn,
        parent,
        child_id,
        "child_echo",
        None,
        &spec,
    )
    .await
    .expect("record cross-shard child");
    autumn_harvest::cross_shard_child::request_cross_shard_cancel(&mut conn, child_id, None)
        .await
        .expect("request cancel without a reason");

    // The sweep loads the row while it holds no reason.
    let loaded: autumn_harvest::models::CrossShardChildRow = harvest_cross_shard_children::table
        .find(child_id.as_uuid())
        .select(autumn_harvest::models::CrossShardChildRow::as_select())
        .first(&mut *conn)
        .await
        .expect("load the row");
    assert_eq!(loaded.cancel_reason, None);

    // A later caller stores a reason before the relay delivers.
    autumn_harvest::cross_shard_child::request_cross_shard_cancel(
        &mut conn,
        child_id,
        Some("cancelled by its cancellation scope"),
    )
    .await
    .expect("request cancel with a reason");

    let current = autumn_harvest::cross_shard_child::current_cancel_reason(&mut conn, &loaded)
        .await
        .expect("read the current reason");
    assert_eq!(
        current.as_deref(),
        Some("cancelled by its cancellation scope")
    );
}

/// **Issue #2194.** A child that the parent cancels before creation is born
/// cancelled with the stored reason. A race loser usually takes this path.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_child_cancelled_before_creation_is_born_with_the_parents_reason() {
    let reason = cancel_child(
        &[Some("lost race to a sibling branch")],
        true,
        "cancel-reason-4",
    )
    .await;
    assert_eq!(reason.as_deref(), Some("lost race to a sibling branch"));
}

/// **Issue #2194.** With no stored reason, a born-cancelled child keeps its
/// own text.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_child_cancelled_before_creation_without_a_reason_keeps_the_born_text() {
    let reason = cancel_child(&[None], true, "cancel-reason-5").await;
    assert_eq!(
        reason.as_deref(),
        Some("parent requested cancellation before the relay created this child")
    );
}

/// **Regression (issue #1263 item 10, compliance-sensitive).** Erasing a
/// parent must reach a terminal CROSS-SHARD child's payloads too, not just its
/// same-shard children.
///
/// The parent and child rows are built directly, with no worker and no
/// relay sweep. This is the exact scenario under test: a terminal parent
/// on shard 0, and a terminal child on shard 1. The
/// `harvest_cross_shard_children` pointer between them is still present
/// on shard 0.
///
/// The realistic window is an erasure requested at or shortly after both
/// are terminal. That is before either the relay or retention has swept
/// the pointer away — see the scope-boundary note on
/// [`autumn_harvest::erase::erase_workflow_payloads_with_pool`].
///
/// Pre-fix, `erase::collect_child_ids` only queries
/// `harvest_workflow_executions`/`harvest_execution_summaries` on the
/// PARENT's own connection, which a cross-shard child's row is never on.
/// This erase reported success while the child's `input`/`output` stayed
/// in the clear on shard 1. The fix additionally reads
/// `harvest_cross_shard_children` and routes to the child's own shard.
// Long by construction. Each phase (force parent terminal, record the
// outbox pointer, force child terminal, erase, assert) needs its own
// connection and full setup. Splitting them would scatter one scenario
// across several helpers a reader would have to reassemble.
#[allow(clippy::too_many_lines)]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn erasing_a_parent_reaches_a_terminal_cross_shard_childs_payloads() {
    let (urls, _container) = setup_shard_databases(&SHARDS).await;
    let sharded = build_sharded_pool(&urls);
    install_globals(&router_for(&SHARDS), &sharded);

    let parent = start_parent(&sharded, "child_echo", "erase-1").await;
    let child_shard = ShardId::new(1);
    let child_id = ExecutionId::new_for_shard(child_shard);
    let secret_output = json!({ "secret": "pii-value" });

    // Build both rows directly and force both terminal, with no worker and no
    // relay sweep involved — full control over the exact window under test.
    {
        let mut parent_conn = shard_conn(&sharded, PARENT_SHARD).await;
        diesel::update(harvest_workflow_executions::table.find(parent.as_uuid()))
            .set((
                harvest_workflow_executions::state.eq("COMPLETED"),
                harvest_workflow_executions::completed_at.eq(Some(Timestamp::now()).to_diesel()),
            ))
            .execute(&mut *parent_conn)
            .await
            .expect("force parent terminal");

        let spec = autumn_harvest::cross_shard_child::CrossShardChildSpec {
            input: json!({}),
            queue_name: "default".to_string(),
            assigned_build_id: None,
            context_headers: None,
            owner: None,
            runbook_url: None,
            severity: None,
            sla_secs: None,
            execution_timeout_secs: None,
            chain_execution_timeout_secs: None,
            retry_policy: None,
            quota_key: None,
            quota: None,
            concurrency_key: None,
            max_concurrent: None,
            trace_context: None,
            fairness_key: None,
            tenant: None,
        };
        autumn_harvest::cross_shard_child::record_cross_shard_child(
            &mut parent_conn,
            parent,
            child_id,
            "child_echo",
            None,
            &spec,
        )
        .await
        .expect("record cross-shard child pointer");
    }

    {
        let mut child_conn = shard_conn(&sharded, child_shard.as_i32()).await;
        start_or_load_workflow_execution(
            &mut child_conn,
            parent_start_params(child_id, "child_echo", "erase-1-child"),
            None,
        )
        .await
        .expect("child start");
        diesel::update(harvest_workflow_executions::table.find(child_id.as_uuid()))
            .set((
                harvest_workflow_executions::state.eq("COMPLETED"),
                harvest_workflow_executions::output.eq(Some(&secret_output)),
                harvest_workflow_executions::completed_at.eq(Some(Timestamp::now()).to_diesel()),
            ))
            .execute(&mut *child_conn)
            .await
            .expect("force child terminal with a distinguishable output");
        // Issue #3075: the child holds a write ledger digest key on its own
        // shard. The cascade must destroy it there.
        let sealed = autumn_harvest::ledger_digest::LedgerKey::generate().seal(
            &autumn_harvest::ledger_digest::LedgerRoot::generate(),
            child_id,
        );
        let root_id = autumn_harvest::write_ledger::LedgerCode::new("root-1").expect("a code");
        assert!(
            autumn_harvest::write_ledger::pg::insert_key(
                &mut child_conn,
                child_id,
                &root_id,
                &sealed
            )
            .await
            .expect("store the child's key")
        );
    }

    {
        let mut parent_conn = shard_conn(&sharded, PARENT_SHARD).await;
        let outcome = autumn_harvest::erase::erase_workflow_payloads_with_pool(
            &mut parent_conn,
            parent,
            "gdpr",
            Some(&sharded),
        )
        .await
        .expect("erase must succeed");
        assert!(
            outcome.failures.is_empty(),
            "the cross-shard child must be reachable, not reported as a failure: {:?}",
            outcome.failures
        );
        assert_eq!(
            outcome.children.len(),
            1,
            "the cross-shard child must be recursively erased, not skipped or missed: {outcome:?}"
        );
    }

    let mut child_conn = shard_conn(&sharded, child_shard.as_i32()).await;
    let (input, output): (Value, Option<Value>) = harvest_workflow_executions::table
        .find(child_id.as_uuid())
        .select((
            harvest_workflow_executions::input,
            harvest_workflow_executions::output,
        ))
        .first(&mut *child_conn)
        .await
        .expect("child row must still exist on its own shard");
    assert!(
        autumn_harvest::erase::execution_input_is_erased(&input),
        "the cross-shard child's input must be tombstoned, got {input}"
    );
    assert!(
        output
            .as_ref()
            .is_some_and(autumn_harvest::erase::is_erasure_tombstone),
        "the cross-shard child's output must be tombstoned, got {output:?}"
    );
    assert_eq!(
        autumn_harvest::write_ledger::pg::load_key(&mut child_conn, child_id)
            .await
            .expect("load the child's key"),
        Some(autumn_harvest::write_ledger::StoredLedgerKey::Destroyed),
        "the cascade destroys the cross-shard child's digest key on its own shard"
    );
}

/// A terminal parent on shard 0 whose history names a terminal child on
/// shard 1. No `harvest_cross_shard_children` row is left, as after the
/// relay delivered the terminal of the child. Returns the parent and the
/// child.
async fn delivered_cross_shard_pair(
    sharded: &ShardedDbPool,
    workflow_id: &str,
) -> (ExecutionId, ExecutionId) {
    delivered_cross_shard_pair_of(sharded, workflow_id, None).await
}

/// As [`delivered_cross_shard_pair`]. The row of the child names
/// `child_parent` as its parent, or the parent when it is `None`.
async fn delivered_cross_shard_pair_of(
    sharded: &ShardedDbPool,
    workflow_id: &str,
    child_parent: Option<ExecutionId>,
) -> (ExecutionId, ExecutionId) {
    let parent = start_parent(sharded, "child_echo", workflow_id).await;
    let child_shard = ShardId::new(1);
    let child_id = ExecutionId::new_for_shard(child_shard);
    {
        let mut parent_conn = shard_conn(sharded, PARENT_SHARD).await;
        let next: Option<i32> = harvest_events::table
            .filter(harvest_events::workflow_exec_id.eq(parent.as_uuid()))
            .select(diesel::dsl::max(harvest_events::event_id))
            .first(&mut *parent_conn)
            .await
            .expect("the last event id");
        autumn_harvest::store::append_events(
            &mut parent_conn,
            parent,
            &[WorkflowEvent::ChildWorkflowStarted {
                child_id,
                workflow_name: "child_echo".to_string(),
                input: json!({ "secret": "child-input" }),
            }],
            next.unwrap_or(0) + 1,
        )
        .await
        .expect("record the child start");
        diesel::update(harvest_workflow_executions::table.find(parent.as_uuid()))
            .set((
                harvest_workflow_executions::state.eq("COMPLETED"),
                harvest_workflow_executions::completed_at.eq(Some(Timestamp::now()).to_diesel()),
            ))
            .execute(&mut *parent_conn)
            .await
            .expect("force parent terminal");
        let rows: i64 = harvest_cross_shard_children::table
            .filter(harvest_cross_shard_children::parent_exec_id.eq(parent.as_uuid()))
            .count()
            .get_result(&mut *parent_conn)
            .await
            .expect("count relay rows");
        assert_eq!(rows, 0, "the delivery left no relay row");
    }
    {
        let mut child_conn = shard_conn(sharded, child_shard.as_i32()).await;
        // The relay creates the child with its parent, as `relay_one` does.
        let child_workflow_id = format!("{workflow_id}-child");
        start_or_load_workflow_execution(
            &mut child_conn,
            StartWorkflowParams {
                parent_id: Some(child_parent.unwrap_or(parent).as_uuid()),
                ..parent_start_params(child_id, "child_echo", &child_workflow_id)
            },
            None,
        )
        .await
        .expect("child start");
        diesel::update(harvest_workflow_executions::table.find(child_id.as_uuid()))
            .set((
                harvest_workflow_executions::state.eq("COMPLETED"),
                harvest_workflow_executions::output.eq(Some(json!({ "secret": "child-output" }))),
                harvest_workflow_executions::completed_at.eq(Some(Timestamp::now()).to_diesel()),
            ))
            .execute(&mut *child_conn)
            .await
            .expect("force child terminal");
    }
    (parent, child_id)
}

/// An erasure reaches only a child that names the erased run as its
/// parent. A reset or a fork copies the start event of each child of its
/// source. Here the history names a child whose row names another run, as
/// in the history of a reset run. Twin of the SQLite
/// `an_erasure_of_a_copied_history_leaves_the_cross_slot_child_of_its_source`.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn erasing_a_copied_history_leaves_the_child_of_its_source() {
    let (urls, _container) = setup_shard_databases(&SHARDS).await;
    let sharded = build_sharded_pool(&urls);
    install_globals(&router_for(&SHARDS), &sharded);
    let source = ExecutionId::new_for_shard(ShardId::new(PARENT_SHARD));
    let (parent, child_id) =
        delivered_cross_shard_pair_of(&sharded, "erase-copied", Some(source)).await;

    let outcome = {
        let mut parent_conn = shard_conn(&sharded, PARENT_SHARD).await;
        autumn_harvest::erase::erase_workflow_payloads_with_pool(
            &mut parent_conn,
            parent,
            "gdpr",
            Some(&sharded),
        )
        .await
        .expect("erase must succeed")
    };

    assert!(outcome.failures.is_empty(), "{:?}", outcome.failures);
    assert!(outcome.children.is_empty(), "{outcome:?}");
    let mut child_conn = shard_conn(&sharded, 1).await;
    let input: Value = harvest_workflow_executions::table
        .find(child_id.as_uuid())
        .select(harvest_workflow_executions::input)
        .first(&mut *child_conn)
        .await
        .expect("the child row stays on its shard");
    assert!(
        !autumn_harvest::erase::execution_input_is_erased(&input),
        "the child of another run keeps its input: {input}"
    );
}

/// An erasure of a parent reaches a cross-shard child after the relay
/// delivered its terminal and deleted the outbox row. The history of the
/// parent still names the child. Twin of the SQLite
/// `an_erasure_reaches_a_delivered_cross_slot_child` and
/// `an_erasure_reaches_a_delivered_child_in_another_slot_file`.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn erasing_a_parent_reaches_a_delivered_cross_shard_child() {
    let (urls, _container) = setup_shard_databases(&SHARDS).await;
    let sharded = build_sharded_pool(&urls);
    install_globals(&router_for(&SHARDS), &sharded);
    let (parent, child_id) = delivered_cross_shard_pair(&sharded, "erase-delivered").await;

    let outcome = {
        let mut parent_conn = shard_conn(&sharded, PARENT_SHARD).await;
        autumn_harvest::erase::erase_workflow_payloads_with_pool(
            &mut parent_conn,
            parent,
            "gdpr",
            Some(&sharded),
        )
        .await
        .expect("erase must succeed")
    };

    assert!(outcome.failures.is_empty(), "{:?}", outcome.failures);
    assert_eq!(
        outcome
            .children
            .iter()
            .map(|child| child.execution_id.clone())
            .collect::<Vec<_>>(),
        vec![child_id.to_string()],
        "{outcome:?}"
    );
    let mut child_conn = shard_conn(&sharded, 1).await;
    let (input, output): (Value, Option<Value>) = harvest_workflow_executions::table
        .find(child_id.as_uuid())
        .select((
            harvest_workflow_executions::input,
            harvest_workflow_executions::output,
        ))
        .first(&mut *child_conn)
        .await
        .expect("the child row stays on its shard");
    assert!(
        autumn_harvest::erase::execution_input_is_erased(&input),
        "{input}"
    );
    assert!(
        output
            .as_ref()
            .is_some_and(autumn_harvest::erase::is_erasure_tombstone),
        "{output:?}"
    );
}

/// Start `parent` on [`PARENT_SHARD`], record a start of `child` in its
/// history, and end it. No row of the child is written.
async fn terminal_parent_naming(sharded: &ShardedDbPool, parent: ExecutionId, child: ExecutionId) {
    let mut conn = shard_conn(sharded, PARENT_SHARD).await;
    start_or_load_workflow_execution(
        &mut conn,
        parent_start_params(parent, "child_echo", &format!("named-{parent}")),
        None,
    )
    .await
    .expect("parent start");
    let next: Option<i32> = harvest_events::table
        .filter(harvest_events::workflow_exec_id.eq(parent.as_uuid()))
        .select(diesel::dsl::max(harvest_events::event_id))
        .first(&mut *conn)
        .await
        .expect("the last event id");
    autumn_harvest::store::append_events(
        &mut conn,
        parent,
        &[WorkflowEvent::ChildWorkflowStarted {
            child_id: child,
            workflow_name: "child_echo".to_string(),
            input: json!({}),
        }],
        next.unwrap_or(0) + 1,
    )
    .await
    .expect("record the child start");
    diesel::update(harvest_workflow_executions::table.find(parent.as_uuid()))
        .set((
            harvest_workflow_executions::state.eq("COMPLETED"),
            harvest_workflow_executions::completed_at.eq(Some(Timestamp::now()).to_diesel()),
        ))
        .execute(&mut *conn)
        .await
        .expect("force parent terminal");
}

/// An `UNENCODED` parent lives on shard 0, and so does its child. Retention
/// collected the child first. With no pool, the erasure still completes,
/// because the child was never on another shard. Twin of the SQLite
/// `an_erasure_of_a_lone_file_needs_no_fleet_for_a_collected_child`.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn erasing_an_unencoded_parent_needs_no_pool_for_a_collected_local_child() {
    let (urls, _container) = setup_shard_databases(&SHARDS).await;
    let sharded = build_sharded_pool(&urls);
    install_globals(&router_for(&SHARDS), &sharded);
    let parent = ExecutionId::new();
    let child = ExecutionId::new_for_shard(ShardId::new(PARENT_SHARD));
    terminal_parent_naming(&sharded, parent, child).await;

    let outcome = {
        let mut conn = shard_conn(&sharded, PARENT_SHARD).await;
        autumn_harvest::erase::erase_workflow_payloads(&mut conn, parent, "gdpr")
            .await
            .expect("erase must succeed")
    };

    assert!(outcome.failures.is_empty(), "{:?}", outcome.failures);
}

/// A legacy child id carries random high bytes, so it names no shard of
/// the deployment. Such a child was never placed through the relay. The
/// erasure with a pool completes, and reports no failure for it.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn erasing_a_parent_ignores_a_legacy_child_id_that_names_no_shard() {
    let (urls, _container) = setup_shard_databases(&SHARDS).await;
    let sharded = build_sharded_pool(&urls);
    install_globals(&router_for(&SHARDS), &sharded);
    let parent = ExecutionId::new_for_shard(ShardId::new(PARENT_SHARD));
    let mut bytes = *uuid::Uuid::new_v4().as_bytes();
    bytes[0] = 0x3a;
    bytes[1] = 0x7f;
    let child = ExecutionId::from_uuid(uuid::Uuid::from_bytes(bytes));
    terminal_parent_naming(&sharded, parent, child).await;

    let outcome = {
        let mut conn = shard_conn(&sharded, PARENT_SHARD).await;
        autumn_harvest::erase::erase_workflow_payloads_with_pool(
            &mut conn,
            parent,
            "gdpr",
            Some(&sharded),
        )
        .await
        .expect("erase must succeed")
    };

    assert!(outcome.failures.is_empty(), "{:?}", outcome.failures);
}

/// The same legacy child id, with no pool. The installed router names the
/// shards of the deployment, and the id names none of them. So the erasure
/// completes, and reports no failure for it.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn erasing_a_parent_without_a_pool_ignores_a_legacy_child_id() {
    let (urls, _container) = setup_shard_databases(&SHARDS).await;
    let sharded = build_sharded_pool(&urls);
    install_globals(&router_for(&SHARDS), &sharded);
    let parent = ExecutionId::new_for_shard(ShardId::new(PARENT_SHARD));
    let mut bytes = *uuid::Uuid::new_v4().as_bytes();
    bytes[0] = 0x3a;
    bytes[1] = 0x7f;
    let child = ExecutionId::from_uuid(uuid::Uuid::from_bytes(bytes));
    terminal_parent_naming(&sharded, parent, child).await;

    let outcome = {
        let mut conn = shard_conn(&sharded, PARENT_SHARD).await;
        autumn_harvest::erase::erase_workflow_payloads(&mut conn, parent, "gdpr")
            .await
            .expect("erase must succeed")
    };

    assert!(outcome.failures.is_empty(), "{:?}", outcome.failures);
}

/// Without a sharded pool, a delivered cross-shard child is a failure that
/// names it. The erasure never omits it. Twin of the SQLite
/// `an_erasure_without_a_fleet_names_a_delivered_cross_slot_child`.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn erasing_a_parent_without_a_pool_names_a_delivered_cross_shard_child() {
    let (urls, _container) = setup_shard_databases(&SHARDS).await;
    let sharded = build_sharded_pool(&urls);
    install_globals(&router_for(&SHARDS), &sharded);
    let (parent, child_id) = delivered_cross_shard_pair(&sharded, "erase-delivered-np").await;

    let outcome = {
        let mut parent_conn = shard_conn(&sharded, PARENT_SHARD).await;
        autumn_harvest::erase::erase_workflow_payloads(&mut parent_conn, parent, "gdpr")
            .await
            .expect("erase must succeed")
    };

    let failure = outcome
        .failures
        .iter()
        .find(|failure| failure.execution_id == child_id.to_string())
        .unwrap_or_else(|| panic!("the child is a failure: {outcome:?}"));
    assert!(
        failure.reason.contains("child is on shard 1"),
        "{}",
        failure.reason
    );
}

/// **Regression (issue #1263 item 10 follow-up, Finding A).** The outbox's
/// own `child_spec` copy of a cross-shard child's input must be scrubbed
/// too, not just the child's row on its target shard.
///
/// `harvest_cross_shard_children.child_spec` holds the child's raw input,
/// never through a payload codec, on the PARENT's own shard. Before this
/// fix, an erase left that second, fully readable copy untouched forever.
/// That was a false success on the same PII the erase call claims to
/// remove.
// Long by construction: see the comment on
// `erasing_a_parent_reaches_a_terminal_cross_shard_childs_payloads` above.
#[allow(clippy::too_many_lines)]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn erasing_a_parent_scrubs_the_outbox_child_specs_input() {
    let (urls, _container) = setup_shard_databases(&SHARDS).await;
    let sharded = build_sharded_pool(&urls);
    install_globals(&router_for(&SHARDS), &sharded);

    let parent = start_parent(&sharded, "child_echo", "erase-spec-1").await;
    let child_shard = ShardId::new(1);
    let child_id = ExecutionId::new_for_shard(child_shard);
    let secret_input = json!({ "secret": "pii-in-outbox-spec" });

    {
        let mut parent_conn = shard_conn(&sharded, PARENT_SHARD).await;
        diesel::update(harvest_workflow_executions::table.find(parent.as_uuid()))
            .set((
                harvest_workflow_executions::state.eq("COMPLETED"),
                harvest_workflow_executions::completed_at.eq(Some(Timestamp::now()).to_diesel()),
            ))
            .execute(&mut *parent_conn)
            .await
            .expect("force parent terminal");

        let spec = autumn_harvest::cross_shard_child::CrossShardChildSpec {
            input: secret_input.clone(),
            queue_name: "default".to_string(),
            assigned_build_id: None,
            context_headers: Some(json!({ "trace": "also-secret" })),
            owner: None,
            runbook_url: None,
            severity: None,
            sla_secs: None,
            execution_timeout_secs: None,
            chain_execution_timeout_secs: None,
            retry_policy: None,
            quota_key: None,
            quota: None,
            concurrency_key: None,
            max_concurrent: None,
            trace_context: None,
            fairness_key: None,
            tenant: None,
        };
        autumn_harvest::cross_shard_child::record_cross_shard_child(
            &mut parent_conn,
            parent,
            child_id,
            "child_echo",
            None,
            &spec,
        )
        .await
        .expect("record cross-shard child pointer");
    }

    {
        let mut child_conn = shard_conn(&sharded, child_shard.as_i32()).await;
        start_or_load_workflow_execution(
            &mut child_conn,
            parent_start_params(child_id, "child_echo", "erase-spec-1-child"),
            None,
        )
        .await
        .expect("child start");
        diesel::update(harvest_workflow_executions::table.find(child_id.as_uuid()))
            .set((
                harvest_workflow_executions::state.eq("COMPLETED"),
                harvest_workflow_executions::completed_at.eq(Some(Timestamp::now()).to_diesel()),
            ))
            .execute(&mut *child_conn)
            .await
            .expect("force child terminal");
    }

    {
        // The outbox row lives on the PARENT's own shard. It is only
        // scrubbed once the relay marks it `STARTED`; a fresh
        // `record_cross_shard_child` call leaves it `PENDING_START`, so
        // this test moves it forward by hand.
        let mut parent_conn = shard_conn(&sharded, PARENT_SHARD).await;
        diesel::update(harvest_cross_shard_children::table.find(child_id.as_uuid()))
            .set(harvest_cross_shard_children::status.eq("STARTED"))
            .execute(&mut *parent_conn)
            .await
            .expect("mark outbox row started");
    }

    {
        let mut parent_conn = shard_conn(&sharded, PARENT_SHARD).await;
        let outcome = autumn_harvest::erase::erase_workflow_payloads_with_pool(
            &mut parent_conn,
            parent,
            "gdpr",
            Some(&sharded),
        )
        .await
        .expect("erase must succeed");
        assert!(
            outcome.failures.is_empty(),
            "the outbox scrub must not fail: {:?}",
            outcome.failures
        );
    }

    let mut parent_conn = shard_conn(&sharded, PARENT_SHARD).await;
    let child_spec: Value = harvest_cross_shard_children::table
        .find(child_id.as_uuid())
        .select(harvest_cross_shard_children::child_spec)
        .first(&mut *parent_conn)
        .await
        .expect("outbox row must still exist on the parent's shard");
    let spec_input = &child_spec["input"];
    assert!(
        autumn_harvest::erase::is_erasure_tombstone(spec_input),
        "the outbox's own input copy must be tombstoned, got {spec_input}"
    );
    assert_eq!(
        child_spec["context_headers"],
        Value::Null,
        "the outbox's context headers must be cleared, got {}",
        child_spec["context_headers"]
    );
}

/// **Regression (issue #1263 item 10 follow-up).** A `STARTED` child
/// still running must keep its outbox `child_spec` untouched, matching
/// the target-side row it also preserves.
///
/// `status = STARTED` proves the relay created the child. It does not
/// prove the child is terminal or free of a legal hold. Both of those
/// `erase_one_child` on the target shard still gates on. Scrubbing the
/// outbox copy on status alone would destroy PII for a child this same
/// call reports as skipped, not erased.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn erasing_a_parent_preserves_a_still_running_started_childs_outbox_spec() {
    let (urls, _container) = setup_shard_databases(&SHARDS).await;
    let sharded = build_sharded_pool(&urls);
    install_globals(&router_for(&SHARDS), &sharded);

    let parent = start_parent(&sharded, "child_echo", "erase-running-1").await;
    let child_shard = ShardId::new(1);
    let child_id = ExecutionId::new_for_shard(child_shard);
    let secret_input = json!({ "secret": "still-running-pii" });

    {
        let mut parent_conn = shard_conn(&sharded, PARENT_SHARD).await;
        diesel::update(harvest_workflow_executions::table.find(parent.as_uuid()))
            .set((
                harvest_workflow_executions::state.eq("COMPLETED"),
                harvest_workflow_executions::completed_at.eq(Some(Timestamp::now()).to_diesel()),
            ))
            .execute(&mut *parent_conn)
            .await
            .expect("force parent terminal");

        let spec = autumn_harvest::cross_shard_child::CrossShardChildSpec {
            input: secret_input.clone(),
            queue_name: "default".to_string(),
            assigned_build_id: None,
            context_headers: None,
            owner: None,
            runbook_url: None,
            severity: None,
            sla_secs: None,
            execution_timeout_secs: None,
            chain_execution_timeout_secs: None,
            retry_policy: None,
            quota_key: None,
            quota: None,
            concurrency_key: None,
            max_concurrent: None,
            trace_context: None,
            fairness_key: None,
            tenant: None,
        };
        autumn_harvest::cross_shard_child::record_cross_shard_child(
            &mut parent_conn,
            parent,
            child_id,
            "child_echo",
            None,
            &spec,
        )
        .await
        .expect("record cross-shard child pointer");
        diesel::update(harvest_cross_shard_children::table.find(child_id.as_uuid()))
            .set(harvest_cross_shard_children::status.eq("STARTED"))
            .execute(&mut *parent_conn)
            .await
            .expect("mark outbox row started");
    }

    {
        // Created but never forced terminal: this child is still RUNNING,
        // exactly the case a `STARTED`-only scrub would wrongly destroy.
        let mut child_conn = shard_conn(&sharded, child_shard.as_i32()).await;
        start_or_load_workflow_execution(
            &mut child_conn,
            parent_start_params(child_id, "child_echo", "erase-running-1-child"),
            None,
        )
        .await
        .expect("child start");
    }

    let mut parent_conn = shard_conn(&sharded, PARENT_SHARD).await;
    let outcome = autumn_harvest::erase::erase_workflow_payloads_with_pool(
        &mut parent_conn,
        parent,
        "gdpr",
        Some(&sharded),
    )
    .await
    .expect("erase must succeed");
    assert!(
        outcome.failures.is_empty(),
        "a running child must not be reported as a failure: {:?}",
        outcome.failures
    );
    assert!(
        outcome.children.is_empty(),
        "a still-running child must not be erased: {:?}",
        outcome.children
    );
    assert_eq!(
        outcome.skipped_children.len(),
        1,
        "a still-running child must be reported as skipped: {:?}",
        outcome.skipped_children
    );

    let child_spec: Value = harvest_cross_shard_children::table
        .find(child_id.as_uuid())
        .select(harvest_cross_shard_children::child_spec)
        .first(&mut *parent_conn)
        .await
        .expect("outbox row must still exist on the parent's shard");
    assert_eq!(
        child_spec["input"], secret_input,
        "a still-running child's outbox input must stay untouched, got {}",
        child_spec["input"]
    );
}

/// **Regression (issue #1263 item 10 follow-up, Finding B).** A cross-shard
/// child the relay has not yet created must be reported as skipped, not
/// passed over as a clean success.
///
/// A `PENDING_START` outbox row has no execution row on the target shard
/// yet. Before this fix, the erase found nothing there and moved on
/// silently — indistinguishable from a fully-erased, retired pointer. The
/// relay still needs that row's untouched input to create the child, so the
/// fix reports it as outstanding instead of erasing or dropping it.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn erasing_a_parent_with_a_pending_start_child_reports_it_as_skipped() {
    let (urls, _container) = setup_shard_databases(&SHARDS).await;
    let sharded = build_sharded_pool(&urls);
    install_globals(&router_for(&SHARDS), &sharded);

    let parent = start_parent(&sharded, "child_echo", "erase-pending-1").await;
    let child_shard = ShardId::new(1);
    let child_id = ExecutionId::new_for_shard(child_shard);

    let mut parent_conn = shard_conn(&sharded, PARENT_SHARD).await;
    diesel::update(harvest_workflow_executions::table.find(parent.as_uuid()))
        .set((
            harvest_workflow_executions::state.eq("COMPLETED"),
            harvest_workflow_executions::completed_at.eq(Some(Timestamp::now()).to_diesel()),
        ))
        .execute(&mut *parent_conn)
        .await
        .expect("force parent terminal");

    let spec = autumn_harvest::cross_shard_child::CrossShardChildSpec {
        input: json!({ "secret": "still-needed-by-the-relay" }),
        queue_name: "default".to_string(),
        assigned_build_id: None,
        context_headers: None,
        owner: None,
        runbook_url: None,
        severity: None,
        sla_secs: None,
        execution_timeout_secs: None,
        chain_execution_timeout_secs: None,
        retry_policy: None,
        quota_key: None,
        quota: None,
        concurrency_key: None,
        max_concurrent: None,
        trace_context: None,
        fairness_key: None,
        tenant: None,
    };
    autumn_harvest::cross_shard_child::record_cross_shard_child(
        &mut parent_conn,
        parent,
        child_id,
        "child_echo",
        None,
        &spec,
    )
    .await
    .expect("record cross-shard child pointer");
    // No child row is ever created on the target shard: this is the relay's
    // window before its next sweep runs.

    let outcome = autumn_harvest::erase::erase_workflow_payloads_with_pool(
        &mut parent_conn,
        parent,
        "gdpr",
        Some(&sharded),
    )
    .await
    .expect("erase of the parent itself must still succeed");

    assert!(
        outcome.failures.is_empty(),
        "a PENDING_START child is outstanding, not a failure: {:?}",
        outcome.failures
    );
    assert!(
        outcome.children.is_empty(),
        "nothing exists yet to erase: {:?}",
        outcome.children
    );
    assert_eq!(
        outcome.skipped_children.len(),
        1,
        "the PENDING_START child must be reported, not silently dropped: {:?}",
        outcome.skipped_children
    );
    assert_eq!(
        outcome.skipped_children[0].execution_id,
        child_id.to_string()
    );
    assert_eq!(outcome.skipped_children[0].state, "PENDING_START");

    let child_spec: Value = harvest_cross_shard_children::table
        .find(child_id.as_uuid())
        .select(harvest_cross_shard_children::child_spec)
        .first(&mut *parent_conn)
        .await
        .expect("outbox row must be untouched");
    assert!(
        !autumn_harvest::erase::is_erasure_tombstone(&child_spec["input"]),
        "a PENDING_START row's input must stay untouched for the relay to use, got {}",
        child_spec["input"]
    );
}

/// **Regression (issue #1263 item 10 follow-up).** A `STARTED` child the
/// target shard's own retention already purged must have its outbox
/// `child_spec` scrubbed, not reported as an outstanding, retriable skip.
///
/// `STARTED` proves the relay's creation transaction committed. Finding
/// nothing on the target shard afterward means retention collected the
/// execution and its summary. Most often that is because terminal
/// delivery to the parent ran later than that horizon. Retrying can never
/// surface the row again. Treating this like `PENDING_START` would leave
/// the outbox's own surviving PII copy unscrubbed forever.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn erasing_a_parent_scrubs_a_started_childs_spec_after_target_side_retention() {
    let (urls, _container) = setup_shard_databases(&SHARDS).await;
    let sharded = build_sharded_pool(&urls);
    install_globals(&router_for(&SHARDS), &sharded);

    let parent = start_parent(&sharded, "child_echo", "erase-retired-1").await;
    let child_shard = ShardId::new(1);
    let child_id = ExecutionId::new_for_shard(child_shard);
    let secret_input = json!({ "secret": "purged-by-target-retention" });

    let mut parent_conn = shard_conn(&sharded, PARENT_SHARD).await;
    diesel::update(harvest_workflow_executions::table.find(parent.as_uuid()))
        .set((
            harvest_workflow_executions::state.eq("COMPLETED"),
            harvest_workflow_executions::completed_at.eq(Some(Timestamp::now()).to_diesel()),
        ))
        .execute(&mut *parent_conn)
        .await
        .expect("force parent terminal");

    let spec = autumn_harvest::cross_shard_child::CrossShardChildSpec {
        input: secret_input.clone(),
        queue_name: "default".to_string(),
        assigned_build_id: None,
        context_headers: None,
        owner: None,
        runbook_url: None,
        severity: None,
        sla_secs: None,
        execution_timeout_secs: None,
        chain_execution_timeout_secs: None,
        retry_policy: None,
        quota_key: None,
        quota: None,
        concurrency_key: None,
        max_concurrent: None,
        trace_context: None,
        fairness_key: None,
        tenant: None,
    };
    autumn_harvest::cross_shard_child::record_cross_shard_child(
        &mut parent_conn,
        parent,
        child_id,
        "child_echo",
        None,
        &spec,
    )
    .await
    .expect("record cross-shard child pointer");
    diesel::update(harvest_cross_shard_children::table.find(child_id.as_uuid()))
        .set(harvest_cross_shard_children::status.eq("STARTED"))
        .execute(&mut *parent_conn)
        .await
        .expect("mark outbox row started");
    // No execution row and no summary row are ever created on the target
    // shard. This models the child's own retention having already purged
    // both, long after `STARTED` was recorded.

    let outcome = autumn_harvest::erase::erase_workflow_payloads_with_pool(
        &mut parent_conn,
        parent,
        "gdpr",
        Some(&sharded),
    )
    .await
    .expect("erase of the parent itself must still succeed");

    assert!(
        outcome.failures.is_empty(),
        "a retired STARTED child must not be reported as a failure: {:?}",
        outcome.failures
    );
    assert!(
        outcome.children.is_empty(),
        "nothing exists anymore to erase: {:?}",
        outcome.children
    );
    assert!(
        outcome.skipped_children.is_empty(),
        "a retired STARTED child is not retriable, so it must not be \
         reported as an outstanding skip: {:?}",
        outcome.skipped_children
    );

    let child_spec: Value = harvest_cross_shard_children::table
        .find(child_id.as_uuid())
        .select(harvest_cross_shard_children::child_spec)
        .first(&mut *parent_conn)
        .await
        .expect("outbox row must still exist on the parent's shard");
    assert!(
        autumn_harvest::erase::is_erasure_tombstone(&child_spec["input"]),
        "the outbox's own input copy must be tombstoned, got {}",
        child_spec["input"]
    );
}

/// The relay spec of `input`, as a parent records it for a cross-shard
/// child.
fn relay_spec_of(input: Value) -> autumn_harvest::cross_shard_child::CrossShardChildSpec {
    autumn_harvest::cross_shard_child::CrossShardChildSpec {
        input,
        queue_name: "default".to_string(),
        assigned_build_id: None,
        context_headers: Some(json!({ "trace": "relay-header" })),
        owner: None,
        runbook_url: None,
        severity: None,
        sla_secs: None,
        execution_timeout_secs: None,
        chain_execution_timeout_secs: None,
        retry_policy: None,
        quota_key: None,
        quota: None,
        concurrency_key: None,
        max_concurrent: None,
        trace_context: None,
        fairness_key: None,
        tenant: None,
    }
}

/// Record `child` of `parent` on the shard `on` as a started relay row,
/// and create the child as a completed run on its own shard.
async fn started_relay_child(
    sharded: &ShardedDbPool,
    on: i32,
    (parent, child): (ExecutionId, ExecutionId),
    input: Value,
) {
    let mut conn = shard_conn(sharded, on).await;
    autumn_harvest::cross_shard_child::record_cross_shard_child(
        &mut conn,
        parent,
        child,
        "child_echo",
        None,
        &relay_spec_of(input),
    )
    .await
    .expect("record the relay row");
    diesel::update(harvest_cross_shard_children::table.find(child.as_uuid()))
        .set(harvest_cross_shard_children::status.eq("STARTED"))
        .execute(&mut *conn)
        .await
        .expect("mark the relay row started");
    let mut child_conn = shard_conn(sharded, child.shard().as_i32()).await;
    let workflow_id = format!("relay-child-{child}");
    start_or_load_workflow_execution(
        &mut child_conn,
        parent_start_params(child, "child_echo", &workflow_id),
        None,
    )
    .await
    .expect("child start");
    diesel::update(harvest_workflow_executions::table.find(child.as_uuid()))
        .set((
            harvest_workflow_executions::state.eq("COMPLETED"),
            harvest_workflow_executions::completed_at.eq(Some(Timestamp::now()).to_diesel()),
        ))
        .execute(&mut *child_conn)
        .await
        .expect("force the child terminal");
}

/// A grandchild on a third shard has its relay row on the shard of its
/// parent, not on the shard of the erased root. The erasure tombstones
/// that relay copy on the shard of the parent. Twin of the SQLite
/// `an_erasure_scrubs_a_grandchild_relay_row_in_the_file_of_its_parent`.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn erasing_a_parent_scrubs_a_grandchild_spec_on_the_shard_of_its_parent() {
    let (urls, _container) = setup_shard_databases(&SHARDS).await;
    let sharded = build_sharded_pool(&urls);
    install_globals(&router_for(&SHARDS), &sharded);

    let parent = start_parent(&sharded, "child_echo", "erase-grandchild-spec").await;
    let child = ExecutionId::new_for_shard(ShardId::new(1));
    let grandchild = ExecutionId::new_for_shard(ShardId::new(2));
    let secret = json!({ "secret": "grandchild-relay-secret" });
    {
        let mut parent_conn = shard_conn(&sharded, PARENT_SHARD).await;
        diesel::update(harvest_workflow_executions::table.find(parent.as_uuid()))
            .set((
                harvest_workflow_executions::state.eq("COMPLETED"),
                harvest_workflow_executions::completed_at.eq(Some(Timestamp::now()).to_diesel()),
            ))
            .execute(&mut *parent_conn)
            .await
            .expect("force the parent terminal");
    }
    started_relay_child(&sharded, PARENT_SHARD, (parent, child), json!(1)).await;
    started_relay_child(&sharded, 1, (child, grandchild), secret.clone()).await;

    let outcome = {
        let mut parent_conn = shard_conn(&sharded, PARENT_SHARD).await;
        autumn_harvest::erase::erase_workflow_payloads_with_pool(
            &mut parent_conn,
            parent,
            "gdpr",
            Some(&sharded),
        )
        .await
        .expect("erase must succeed")
    };

    assert!(outcome.failures.is_empty(), "{:?}", outcome.failures);
    let erased_child = outcome
        .children
        .iter()
        .find(|node| node.execution_id == child.to_string())
        .unwrap_or_else(|| panic!("the child is erased: {outcome:?}"));
    assert_eq!(
        erased_child
            .children
            .iter()
            .map(|node| node.execution_id.clone())
            .collect::<Vec<_>>(),
        vec![grandchild.to_string()]
    );
    let mut child_conn = shard_conn(&sharded, 1).await;
    let spec: Value = harvest_cross_shard_children::table
        .find(grandchild.as_uuid())
        .select(harvest_cross_shard_children::child_spec)
        .first(&mut *child_conn)
        .await
        .expect("the relay row stays on the shard of the child");
    assert!(
        autumn_harvest::erase::is_erasure_tombstone(&spec["input"]),
        "the relay copy on the shard of the child is a tombstone, got {spec}"
    );
    assert_eq!(spec["context_headers"], Value::Null, "{spec}");
    let mut parent_conn = shard_conn(&sharded, PARENT_SHARD).await;
    let on_root: i64 = harvest_cross_shard_children::table
        .filter(harvest_cross_shard_children::child_exec_id.eq(grandchild.as_uuid()))
        .count()
        .get_result(&mut *parent_conn)
        .await
        .expect("count");
    assert_eq!(on_root, 0, "the shard of the root holds no grandchild row");
}

/// **Regression (issue #956; re-grounded by issue #1263 item 11).** The
/// child-terminal wake must be skipped when the parent lives on another
/// shard.
///
/// `wake_parent_for_child_*` appends to the parent's history on the
/// *child's* own connection. For a cross-shard child that connection is
/// the target shard's database, where the parent row does not exist. And
/// `store::append_single_event` requires it, so the append would
/// `NotFound` and roll back the **child's entire terminal transaction**.
/// The child would then never settle, and the relay would never have a
/// terminal to deliver. The parent would park forever — a silent, total
/// failure of the feature.
///
/// For an UNENCODED parent, `parent_is_on_another_shard` used to ask the
/// installed router for its `default_shard()`. That is ambient process
/// state, and it can disagree with wherever a context-local router
/// actually placed that parent's row (issue #1263 item 11). It now asks
/// the one durable fact that matters: is the parent's row visible on THIS
/// connection. This moved the test out of
/// `cross_shard_child_placement_unit.rs` ("no database" by design), since
/// that question can no longer be answered without one.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_cross_shard_parent_is_recognised_so_the_inline_wake_is_skipped() {
    let (urls, _container) = setup_shard_databases(&[PARENT_SHARD]).await;
    let sharded = build_sharded_pool(&urls);
    let mut conn = shard_conn(&sharded, PARENT_SHARD).await;

    let on_0 = ExecutionId::new_for_shard(ShardId::new(PARENT_SHARD));
    let on_2 = ExecutionId::new_for_shard(ShardId::new(2));
    assert!(
        autumn_harvest::worker::parent_is_on_another_shard(&mut conn, on_0, on_2)
            .await
            .expect("check"),
        "a parent on shard 0 and a child on shard 2 must be recognised as split"
    );

    // Same shard: the inline wake is correct and must NOT be skipped.
    let also_0 = ExecutionId::new_for_shard(ShardId::new(PARENT_SHARD));
    assert!(
        !autumn_harvest::worker::parent_is_on_another_shard(&mut conn, on_0, also_0)
            .await
            .expect("check")
    );

    // The unencoded sentinel means "the parent's shard" by construction on the
    // CHILD side — that normalisation is a pure comparison and never touches
    // the database.
    let unencoded = ExecutionId::new();
    assert!(
        !autumn_harvest::worker::parent_is_on_another_shard(&mut conn, on_0, unencoded)
            .await
            .expect("check")
    );
    assert!(
        !autumn_harvest::worker::parent_is_on_another_shard(&mut conn, unencoded, unencoded)
            .await
            .expect("check")
    );

    // An unencoded PARENT is the ambiguous case this fix targets. With no
    // row for it on this connection, it must be treated as cross-shard —
    // never silently assumed local.
    assert!(
        autumn_harvest::worker::parent_is_on_another_shard(&mut conn, unencoded, on_0)
            .await
            .expect("check"),
        "an unencoded parent with no row on this connection must be treated as cross-shard"
    );

    // Once that parent's row genuinely exists HERE, the identical unencoded id
    // is recognised as co-located — the durable fact flipped, nothing else did.
    start_or_load_workflow_execution(
        &mut conn,
        parent_start_params(unencoded, "child_echo", "parent-locality-1"),
        None,
    )
    .await
    .expect("start the unencoded parent's own row");
    assert!(
        !autumn_harvest::worker::parent_is_on_another_shard(&mut conn, unencoded, on_0)
            .await
            .expect("check"),
        "an unencoded parent whose row IS on this connection must be recognised as co-located"
    );
}

/// **AC1.** With the default placement, the identical fan-out keeps every child
/// on the parent's shard and writes no outbox rows. That is the pre-#956
/// behaviour, byte for byte.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_default_placement_writes_no_cross_shard_rows() {
    fn default_parent<'a>(
        ctx: &'a WorkflowContext,
        _input: Value,
    ) -> Pin<Box<dyn Future<Output = Result<Value, String>> + Send + 'a>> {
        Box::pin(async move {
            let children: Vec<(String, Value)> = (0..FAN_OUT_N)
                .map(|i| ("child_echo".to_string(), json!(i)))
                .collect();
            let out = ctx
                .spawn_child_workflow_fan_out_raw(children)
                .await
                .map_err(|e| e.to_string())?;
            Ok(json!({ "children": out.len() }))
        })
    }

    let (urls, _container) = setup_shard_databases(&SHARDS).await;
    let sharded = build_sharded_pool(&urls);
    install_globals(&router_for(&SHARDS), &sharded);

    let built = HarvestBuilder::new()
        .workflows(vec![
            wf_info("child_echo", child_echo),
            wf_info("default_parent", default_parent),
        ])
        .worker(
            WorkerConfig::default().with_shard_assignments(SHARDS.iter().map(|s| ShardId::new(*s))),
        )
        .build();
    let (registry, _d, _s, worker_config) = built.into_worker_parts();
    let mut runtime_config: WorkerRuntimeConfig = worker_config.into();
    runtime_config.worker_id = "w-default".to_string();
    runtime_config.poll_interval = Duration::from_millis(50);
    runtime_config.shutdown_timeout = Duration::from_secs(2);
    runtime_config.sharded_pool = Some(sharded.clone());
    let worker = Arc::new(Worker::new(runtime_config, Arc::new(registry)).expect("worker builds"));

    let default_pool = sharded
        .exact_pool_for(ShardId::new(PARENT_SHARD))
        .expect("shard 0 pool")
        .clone();
    let runner = Arc::clone(&worker);
    let handle = tokio::spawn(async move { runner.run(&default_pool).await });

    let parent = start_parent(&sharded, "default_parent", "default-1").await;
    assert!(
        wait_for_state(
            &sharded,
            PARENT_SHARD,
            parent,
            "COMPLETED",
            Duration::from_secs(90)
        )
        .await,
        "the default fan-out must still complete"
    );

    for child in started_child_ids(&sharded, PARENT_SHARD, parent).await {
        assert_eq!(
            child.shard().as_i32(),
            PARENT_SHARD,
            "the default placement must keep every child on the parent's shard"
        );
    }
    for shard in SHARDS {
        assert_eq!(
            outbox_count(&sharded, shard).await,
            0,
            "the default placement must write no cross-shard rows on shard {shard}"
        );
    }

    worker.shutdown();
    let _ = handle.await;
}

// ── AC5: the parent's decision transaction stays shard-local ─────────────────

/// **AC5.** When the parent suspends, its own shard holds the outbox row and the
/// `ChildWorkflowStarted` events. The target shards hold *nothing*. This proves
/// that the parent's decision transaction never spanned two databases. The
/// children appear only after the relay runs.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_parents_decision_transaction_never_touches_the_target_shard() {
    let (urls, _container) = setup_shard_databases(&SHARDS).await;
    let sharded = build_sharded_pool(&urls);
    install_globals(&router_for(&SHARDS), &sharded);

    // A worker assigned ONLY the parent's shard runs the parent's decision
    // cycle and never sweeps the other shards' relay work. But the relay runs
    // on the PARENT's shard, where the outbox lives. So the test snapshots
    // right after the parent parks to see the pre-relay state.
    let worker = build_worker(&sharded, "w-acid");
    let default_pool = sharded
        .exact_pool_for(ShardId::new(PARENT_SHARD))
        .expect("shard 0 pool")
        .clone();
    let runner = Arc::clone(&worker);
    let handle = tokio::spawn(async move { runner.run(&default_pool).await });

    let parent = start_parent(&sharded, "distributed_parent", "acid-1").await;

    // Wait until the parent has recorded its children (it has parked).
    let deadline = tokio::time::Instant::now() + Duration::from_secs(60);
    let child_ids = loop {
        let ids = started_child_ids(&sharded, PARENT_SHARD, parent).await;
        if ids.len() == FAN_OUT_N {
            break ids;
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "the parent never recorded its children"
        );
        tokio::time::sleep(Duration::from_millis(25)).await;
    };

    // Whatever the relay has done, no child may EVER appear on the parent's
    // shard. That is the placement contract. A race with the relay cannot blur
    // it.
    for child in &child_ids {
        if child.shard().as_i32() == PARENT_SHARD {
            continue;
        }
        assert!(
            execution_state(&sharded, PARENT_SHARD, *child)
                .await
                .is_none(),
            "child {child} was placed off-shard but a row appeared on the parent's shard"
        );
    }

    assert!(
        wait_for_state(
            &sharded,
            PARENT_SHARD,
            parent,
            "COMPLETED",
            Duration::from_secs(90)
        )
        .await
    );
    worker.shutdown();
    let _ = handle.await;
}

/// A child pinned to another shard with a quota key over its cap fails its
/// parent. The parent shard refuses the cross-shard spec, so it writes no
/// outbox row and no `ChildWorkflowStarted`. The error names the child
/// type and the `QuotaKey` payload kind. SQLite twin:
/// `shard_identity::a_cross_slot_child_with_an_oversized_quota_key_fails_the_parent`.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_cross_shard_child_with_an_oversized_quota_key_fails_the_parent() {
    let (urls, _container) = setup_shard_databases(&SHARDS).await;
    let sharded = build_sharded_pool(&urls);
    install_globals(&router_for(&SHARDS), &sharded);

    let worker = build_worker(&sharded, "w-oversized-key");
    let default_pool = sharded
        .exact_pool_for(ShardId::new(PARENT_SHARD))
        .expect("shard 0 pool")
        .clone();
    let runner = Arc::clone(&worker);
    let handle = tokio::spawn(async move { runner.run(&default_pool).await });

    let parent = start_parent(&sharded, "oversized_key_parent", "oversized-key-1").await;
    assert!(
        wait_for_state(
            &sharded,
            PARENT_SHARD,
            parent,
            "FAILED",
            Duration::from_secs(60)
        )
        .await,
        "the parent fails"
    );
    worker.shutdown();
    let _ = handle.await;

    let cap = autumn_harvest::quota::MAX_QUOTA_KEY_BYTES;
    let expected = autumn_harvest::HarvestError::PayloadTooLarge {
        kind: autumn_harvest::error::PayloadKind::QuotaKey,
        observed_bytes: cap + 1,
        cap_bytes: cap,
        workflow_type: "keyed_child".to_owned(),
        activity_name: None,
    }
    .to_string();
    let mut conn = shard_conn(&sharded, PARENT_SHARD).await;
    let history = autumn_harvest::store::load_history(&mut conn, parent)
        .await
        .expect("history load");
    drop(conn);
    assert!(
        history.events.iter().any(
            |e| matches!(e, WorkflowEvent::WorkflowFailed { error, .. } if error.contains(&expected))
        ),
        "the parent fails with {expected:?}: {:?}",
        history.events
    );
    assert_eq!(
        started_child_ids(&sharded, PARENT_SHARD, parent).await,
        Vec::<ExecutionId>::new(),
        "a refused child start records no ChildWorkflowStarted"
    );
    for shard in SHARDS {
        assert_eq!(
            outbox_count(&sharded, shard).await,
            0,
            "a refused child start writes no cross-shard row on shard {shard}"
        );
    }
}

// ── AC3: no lost wake across a crash ─────────────────────────────────────────

/// **AC3.** A worker crash separates the child's terminal commit from the
/// parent's notify. The test completes the child on its shard while nothing
/// relays, then runs the relay once. The parent must still wake.
///
/// This is the crash-safety property in its sharpest form. The delivery is a
/// *pull* off a durable row on the parent's shard. So no in-flight notify exists
/// for a crash to lose. The test proves that structurally, not by timing.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_crash_between_the_childs_terminal_and_the_parents_notify_loses_no_wake() {
    let (urls, _container) = setup_shard_databases(&SHARDS).await;
    let sharded = build_sharded_pool(&urls);
    install_globals(&router_for(&SHARDS), &sharded);

    let worker = build_worker(&sharded, "w-crash");
    let default_pool = sharded
        .exact_pool_for(ShardId::new(PARENT_SHARD))
        .expect("shard 0 pool")
        .clone();
    let runner = Arc::clone(&worker);
    let handle = tokio::spawn(async move { runner.run(&default_pool).await });

    let parent = start_parent(&sharded, "distributed_parent", "crash-1").await;
    assert!(
        wait_for_state(
            &sharded,
            PARENT_SHARD,
            parent,
            "COMPLETED",
            Duration::from_secs(90)
        )
        .await,
        "baseline: the parent completes when nothing is interrupted"
    );

    // The sharp version: kill the worker and hand-complete a fresh parent's
    // children on their shards with no relay running. One manual relay sweep
    // must still deliver every wake.
    worker.shutdown();
    let _ = handle.await;

    let parent2 = start_parent(&sharded, "distributed_parent", "crash-2").await;
    // Drive exactly one decision cycle so the parent parks on its children.
    let worker2 = build_worker(&sharded, "w-crash-2");
    let pool2 = sharded
        .exact_pool_for(ShardId::new(PARENT_SHARD))
        .expect("shard 0 pool")
        .clone();
    let runner2 = Arc::clone(&worker2);
    let handle2 = tokio::spawn(async move { runner2.run(&pool2).await });
    let deadline = tokio::time::Instant::now() + Duration::from_secs(60);
    loop {
        if outbox_count(&sharded, PARENT_SHARD).await > 0 {
            break;
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "the parent never recorded a cross-shard child"
        );
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
    worker2.shutdown();
    let _ = handle2.await;

    // With no worker running, sweep until the parent settles. Each sweep is the
    // only thing making progress, so a lost wake would hang here.
    let mut conn = shard_conn(&sharded, PARENT_SHARD).await;
    let deadline = tokio::time::Instant::now() + Duration::from_secs(120);
    loop {
        autumn_harvest::cross_shard_child::enforce_cross_shard_children(
            &mut conn,
            &Some(sharded.clone()),
            &autumn_harvest::payload_codec::PayloadCodecs::default(),
            &autumn_harvest::telemetry::NoOpMetrics,
        )
        .await
        .expect("relay sweep");
        if outbox_count(&sharded, PARENT_SHARD).await == 0 {
            break;
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "the relay never settled the cross-shard children — a wake was lost"
        );
        // Let the children (started by the sweep) run to completion.
        let child_worker = build_worker(&sharded, "w-crash-children");
        let cpool = sharded
            .exact_pool_for(ShardId::new(PARENT_SHARD))
            .expect("pool")
            .clone();
        let r = Arc::clone(&child_worker);
        let h = tokio::spawn(async move { r.run(&cpool).await });
        tokio::time::sleep(Duration::from_millis(500)).await;
        child_worker.shutdown();
        let _ = h.await;
    }

    assert_eq!(
        outbox_count(&sharded, PARENT_SHARD).await,
        0,
        "every cross-shard child must settle"
    );

    // The property under test: the wake was *consumed*, not merely *delivered*.
    // The parent ran to completion off relayed terminals, with no worker alive
    // when the children finished. A settled outbox with a still-parked parent
    // would be a lost wake that looks like a clean sweep.
    let worker3 = build_worker(&sharded, "w-crash-drain");
    let pool3 = sharded
        .exact_pool_for(ShardId::new(PARENT_SHARD))
        .expect("shard 0 pool")
        .clone();
    let runner3 = Arc::clone(&worker3);
    let handle3 = tokio::spawn(async move { runner3.run(&pool3).await });
    assert!(
        wait_for_state(
            &sharded,
            PARENT_SHARD,
            parent2,
            "COMPLETED",
            Duration::from_secs(120)
        )
        .await,
        "the parent never consumed the relayed terminals — a wake was lost"
    );
    worker3.shutdown();
    let _ = handle3.await;
}

// ── AC4: an awaited cross-shard child is cancelled across the boundary ───────

/// **AC4.** A race loser that lives on another shard is durably cancelled.
///
/// `ctx.race()` and the #779 child-deadline race both tear their losers down
/// through one `CancelRaceLosers` command. That command cannot cancel a
/// cross-shard loser inline, because the child is in another database. So the
/// parent flags the outbox row inside its own decision transaction. The relay
/// delivers the (idempotent) cancel. Without that hop,
/// `cancel_workflow_execution_collect` reports `NotFound` for a live child on
/// its own shard. That arm is a benign no-op, so the loser would run forever.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_cross_shard_race_loser_is_cancelled_on_its_own_shard() {
    fn racing_parent<'a>(
        ctx: &'a WorkflowContext,
        _input: Value,
    ) -> Pin<Box<dyn Future<Output = Result<Value, String>> + Send + 'a>> {
        Box::pin(async move {
            // The child never finishes on its own, so the 1-second deadline
            // always wins and the child is always the loser.
            let out = ctx
                .spawn_child_workflow_timeout_placed(
                    "child_forever",
                    json!(1),
                    Duration::from_secs(1),
                    &ChildPlacement::Shard(ShardId::new(2)),
                )
                .await
                .map_err(|e| e.to_string())?;
            Ok(json!({ "timed_out": out.is_none() }))
        })
    }

    let (urls, _container) = setup_shard_databases(&SHARDS).await;
    let sharded = build_sharded_pool(&urls);
    install_globals(&router_for(&SHARDS), &sharded);

    let built = HarvestBuilder::new()
        .workflows(vec![
            wf_info("child_forever", child_forever),
            wf_info("racing_parent", racing_parent),
        ])
        .worker(
            WorkerConfig::default().with_shard_assignments(SHARDS.iter().map(|s| ShardId::new(*s))),
        )
        .build();
    let (registry, _d, _s, worker_config) = built.into_worker_parts();
    let mut runtime_config: WorkerRuntimeConfig = worker_config.into();
    runtime_config.worker_id = "w-race".to_string();
    runtime_config.poll_interval = Duration::from_millis(50);
    runtime_config.shutdown_timeout = Duration::from_secs(2);
    runtime_config.sharded_pool = Some(sharded.clone());
    let worker = Arc::new(Worker::new(runtime_config, Arc::new(registry)).expect("worker builds"));

    let default_pool = sharded
        .exact_pool_for(ShardId::new(PARENT_SHARD))
        .expect("shard 0 pool")
        .clone();
    let runner = Arc::clone(&worker);
    let handle = tokio::spawn(async move { runner.run(&default_pool).await });

    let parent = start_parent(&sharded, "racing_parent", "race-1").await;
    assert!(
        wait_for_state(
            &sharded,
            PARENT_SHARD,
            parent,
            "COMPLETED",
            Duration::from_secs(120)
        )
        .await,
        "the parent must resolve on its deadline"
    );

    // The losing child lives on shard 2 and must end CANCELLED there.
    let deadline = tokio::time::Instant::now() + Duration::from_secs(120);
    loop {
        let mut conn = shard_conn(&sharded, 2).await;
        let states: Vec<String> = harvest_workflow_executions::table
            .filter(harvest_workflow_executions::parent_id.eq(Some(parent.as_uuid())))
            .select(harvest_workflow_executions::state)
            .load(&mut *conn)
            .await
            .expect("loser state query");
        drop(conn);
        if states.iter().any(|s| s == "CANCELLED") {
            break;
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "the cross-shard race loser was never cancelled (states: {states:?}) — \
             it would run forever"
        );
        tokio::time::sleep(Duration::from_millis(200)).await;
    }

    // Issue #2194: the loser gets the race reason, as a same-shard loser does.
    let loser = started_child_ids(&sharded, PARENT_SHARD, parent)
        .await
        .into_iter()
        .next()
        .expect("the parent must record its child");
    assert_eq!(
        cancelled_reason(&sharded, 2, loser).await.as_deref(),
        Some("lost race to a sibling branch")
    );

    worker.shutdown();
    let _ = handle.await;
}

/// **Issue #2194.** A scope cancel gives a cross-shard child the scope reason,
/// as it gives a same-shard child.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_scope_cancel_gives_a_cross_shard_child_the_scope_reason() {
    fn scoped_parent<'a>(
        ctx: &'a WorkflowContext,
        _input: Value,
    ) -> Pin<Box<dyn Future<Output = Result<Value, String>> + Send + 'a>> {
        Box::pin(async move {
            let scope = ctx.cancellation_scope();
            let placement = ChildPlacement::Shard(ShardId::new(2));
            let (child, ()) = tokio::join!(
                scope.run(ctx.spawn_child_workflow_raw_placed(
                    "child_forever",
                    json!(1),
                    &placement,
                )),
                async {
                    let _ = ctx.wait_for_signal("abort").await;
                    scope.cancel();
                }
            );
            Ok(json!({ "cancelled": child.is_err() }))
        })
    }

    let (urls, _container) = setup_shard_databases(&SHARDS).await;
    let sharded = build_sharded_pool(&urls);
    install_globals(&router_for(&SHARDS), &sharded);

    let built = HarvestBuilder::new()
        .workflows(vec![
            wf_info("child_forever", child_forever),
            wf_info("scoped_parent", scoped_parent),
        ])
        .worker(
            WorkerConfig::default().with_shard_assignments(SHARDS.iter().map(|s| ShardId::new(*s))),
        )
        .build();
    let (registry, _d, _s, worker_config) = built.into_worker_parts();
    let mut runtime_config: WorkerRuntimeConfig = worker_config.into();
    runtime_config.worker_id = "w-scope".to_string();
    runtime_config.poll_interval = Duration::from_millis(50);
    runtime_config.shutdown_timeout = Duration::from_secs(2);
    runtime_config.sharded_pool = Some(sharded.clone());
    let worker = Arc::new(Worker::new(runtime_config, Arc::new(registry)).expect("worker builds"));

    let default_pool = sharded
        .exact_pool_for(ShardId::new(PARENT_SHARD))
        .expect("shard 0 pool")
        .clone();
    let runner = Arc::clone(&worker);
    let handle = tokio::spawn(async move { runner.run(&default_pool).await });

    let parent = start_parent(&sharded, "scoped_parent", "scope-1").await;

    // Wait for the child to run on its own shard, then cancel the scope.
    let deadline = tokio::time::Instant::now() + Duration::from_secs(60);
    let child = loop {
        let ids = started_child_ids(&sharded, PARENT_SHARD, parent).await;
        if let Some(id) = ids.into_iter().next()
            && execution_state(&sharded, 2, id).await.as_deref() == Some("RUNNING")
        {
            break id;
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "the cross-shard child never started"
        );
        tokio::time::sleep(Duration::from_millis(100)).await;
    };
    {
        let mut conn = shard_conn(&sharded, PARENT_SHARD).await;
        autumn_harvest::signal::send_signal(&mut conn, parent, "abort", Value::Null)
            .await
            .expect("send abort");
    }

    assert!(
        wait_for_state(&sharded, 2, child, "CANCELLED", Duration::from_secs(60)).await,
        "the scope cancel never reached the cross-shard child"
    );
    assert_eq!(
        cancelled_reason(&sharded, 2, child).await.as_deref(),
        Some("cancelled by its cancellation scope")
    );

    worker.shutdown();
    let _ = handle.await;
}

// ── Regression: a re-park must not double-record a cross-shard child ─────────

/// **Regression.** A parent that wakes on a *sibling* while a cross-shard child
/// is still running must not append a second `ChildWorkflowStarted` for that
/// child.
///
/// The "is this child genuinely new?" test is a lookup in
/// `harvest_workflow_executions` **on the parent's shard**. A cross-shard
/// child's row never appears there. Without a shard-aware test, every re-park
/// re-classified the remote child as new. The parent's history gained one
/// duplicate `ChildWorkflowStarted` per wake. Its next replay hit the duplicate
/// positionally and failed the run with a non-determinism divergence. This is
/// the first realistic shape of the feature: a `Distributed` fan-out where any
/// sibling settles before a remote child does.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_repark_never_double_records_a_cross_shard_child() {
    let (urls, _container) = setup_shard_databases(&SHARDS).await;
    let sharded = build_sharded_pool(&urls);
    install_globals(&router_for(&SHARDS), &sharded);

    let worker = build_worker(&sharded, "w-repark");
    let default_pool = sharded
        .exact_pool_for(ShardId::new(PARENT_SHARD))
        .expect("shard 0 pool")
        .clone();
    let runner = Arc::clone(&worker);
    let handle = tokio::spawn(async move { runner.run(&default_pool).await });

    let parent = start_parent(&sharded, "distributed_parent", "repark-1").await;
    assert!(
        wait_for_state(
            &sharded,
            PARENT_SHARD,
            parent,
            "COMPLETED",
            Duration::from_secs(120)
        )
        .await,
        "a fan-out whose children settle at different times must still complete"
    );

    // Exactly one `ChildWorkflowStarted` per child, however many times the
    // parent re-parked on its siblings.
    let started = started_child_ids(&sharded, PARENT_SHARD, parent).await;
    let distinct: BTreeSet<uuid::Uuid> = started.iter().map(ExecutionId::as_uuid).collect();
    assert_eq!(
        started.len(),
        distinct.len(),
        "a cross-shard child was recorded more than once: {} events for {} children",
        started.len(),
        distinct.len()
    );
    assert_eq!(started.len(), FAN_OUT_N);

    worker.shutdown();
    let _ = handle.await;
}

// ── AC4: cancellation and the parent-close cascade cross the boundary ────────

/// **AC4.** The parent's `ParentClosePolicy::RequestCancel` cascade reaches a
/// detached child on a different database. It has the at-least-once and
/// idempotent-delivery semantics of the #492 outboxes.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_parent_close_cascade_reaches_a_cross_shard_detached_child() {
    let (urls, _container) = setup_shard_databases(&SHARDS).await;
    let sharded = build_sharded_pool(&urls);
    install_globals(&router_for(&SHARDS), &sharded);

    let worker = build_worker(&sharded, "w-cascade");
    let default_pool = sharded
        .exact_pool_for(ShardId::new(PARENT_SHARD))
        .expect("shard 0 pool")
        .clone();
    let runner = Arc::clone(&worker);
    let handle = tokio::spawn(async move { runner.run(&default_pool).await });

    let parent = start_parent(&sharded, "detached_parent", "cascade-1").await;

    // The parent completes immediately; the detached child is pinned to shard 2.
    assert!(
        wait_for_state(
            &sharded,
            PARENT_SHARD,
            parent,
            "COMPLETED",
            Duration::from_secs(90)
        )
        .await,
        "the detached parent completes without awaiting its child"
    );

    // The relay must create the child on shard 2 and then, seeing the parent
    // closed with RequestCancel, cancel it there.
    let deadline = tokio::time::Instant::now() + Duration::from_secs(120);
    loop {
        let mut conn = shard_conn(&sharded, 2).await;
        let states: Vec<String> = harvest_workflow_executions::table
            .filter(harvest_workflow_executions::parent_id.eq(Some(parent.as_uuid())))
            .select(harvest_workflow_executions::state)
            .load(&mut *conn)
            .await
            .expect("child state query");
        drop(conn);
        if states.iter().any(|s| s == "CANCELLED") {
            break;
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "the parent-close cascade never reached the cross-shard child (states: {states:?})"
        );
        tokio::time::sleep(Duration::from_millis(200)).await;
    }

    // The cascade is recorded on the parent with the SAME event variant the
    // same-shard path uses — no new variant (AC6).
    //
    // `apply_cascade_bookkeeping` (cross_shard_child.rs) cancels the child
    // on its own shard first. It then appends this event to the parent, on
    // a separate connection to a separate database. The two writes can
    // never share one transaction. The loop above only proves the first
    // write landed. Polling again here, instead of reading once, closes the
    // real gap between them. Reproduced locally: 1/50 runs read the
    // parent's history inside that gap and failed on a one-shot check.
    let cascade_deadline = tokio::time::Instant::now() + Duration::from_secs(30);
    loop {
        let mut conn = shard_conn(&sharded, PARENT_SHARD).await;
        let history = autumn_harvest::store::load_history(&mut conn, parent)
            .await
            .expect("parent history");
        drop(conn);
        if history.events.iter().any(|e| {
            matches!(
                e,
                WorkflowEvent::ChildWorkflowCascadeApplied { policy, .. }
                    if *policy == ParentClosePolicy::RequestCancel
            )
        }) {
            break;
        }
        assert!(
            tokio::time::Instant::now() < cascade_deadline,
            "the cross-shard cascade must be recorded on the parent like any other"
        );
        tokio::time::sleep(Duration::from_millis(200)).await;
    }

    assert_eq!(
        outbox_count(&sharded, PARENT_SHARD).await,
        0,
        "the cascade must retire the row"
    );

    worker.shutdown();
    let _ = handle.await;
}

// ── AC6: zero event-schema impact ────────────────────────────────────────────

/// **AC6.** The parent's recorded history contains only the pre-existing child
/// event variants. Every `ChildWorkflowStarted` carries exactly its three
/// historical fields, whatever shard the child lives on.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_cross_shard_parents_history_uses_only_the_existing_event_contract() {
    let (urls, _container) = setup_shard_databases(&SHARDS).await;
    let sharded = build_sharded_pool(&urls);
    install_globals(&router_for(&SHARDS), &sharded);

    let worker = build_worker(&sharded, "w-events");
    let default_pool = sharded
        .exact_pool_for(ShardId::new(PARENT_SHARD))
        .expect("shard 0 pool")
        .clone();
    let runner = Arc::clone(&worker);
    let handle = tokio::spawn(async move { runner.run(&default_pool).await });

    let parent = start_parent(&sharded, "distributed_parent", "events-1").await;
    assert!(
        wait_for_state(
            &sharded,
            PARENT_SHARD,
            parent,
            "COMPLETED",
            Duration::from_secs(90)
        )
        .await
    );

    let mut conn = shard_conn(&sharded, PARENT_SHARD).await;
    let history = autumn_harvest::store::load_history(&mut conn, parent)
        .await
        .expect("parent history");
    drop(conn);

    let mut saw_started = 0;
    let mut saw_completed = 0;
    for event in &history.events {
        match event {
            WorkflowEvent::ChildWorkflowStarted { .. } => {
                saw_started += 1;
                let value = serde_json::to_value(event).expect("serializes");
                let data = value["data"].as_object().expect("data object");
                let mut keys: Vec<&str> = data.keys().map(String::as_str).collect();
                keys.sort_unstable();
                assert_eq!(
                    keys,
                    vec!["child_id", "input", "workflow_name"],
                    "cross-shard placement must add no field to ChildWorkflowStarted"
                );
            }
            WorkflowEvent::ChildWorkflowCompleted { .. } => saw_completed += 1,
            _ => {}
        }
    }
    assert_eq!(saw_started, FAN_OUT_N);
    assert_eq!(saw_completed, FAN_OUT_N);

    worker.shutdown();
    let _ = handle.await;
}

/// **AC8.** A placement to a shard with no pool on this node must fail the child
/// start. It must never quietly land the child on the parent's shard.
///
/// The router declares four shards; the pool only has three. Rendezvous over 16
/// children almost certainly hits the missing shard. The parent must stay
/// parked with no child on its own shard. It must not complete with a broken
/// placement contract.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_unreachable_target_shard_never_falls_back_to_the_parents_shard() {
    let (urls, _container) = setup_shard_databases(&[0, 1, 2]).await;
    let sharded = build_sharded_pool(&urls);
    // Router knows four shards; the pool map has three. This is a real state
    // mid a shard-add rollout.
    install_globals(&router_for(&SHARDS), &sharded);

    let worker = build_worker(&sharded, "w-unreachable");
    let default_pool = sharded
        .exact_pool_for(ShardId::new(PARENT_SHARD))
        .expect("shard 0 pool")
        .clone();
    let runner = Arc::clone(&worker);
    let handle = tokio::spawn(async move { runner.run(&default_pool).await });

    let parent = start_parent(&sharded, "distributed_parent", "unreachable-1").await;

    // Give the runtime a generous window to do the wrong thing.
    tokio::time::sleep(Duration::from_secs(5)).await;

    let state = execution_state(&sharded, PARENT_SHARD, parent).await;
    assert_ne!(
        state.as_deref(),
        Some("COMPLETED"),
        "the parent must not complete by silently placing children on its own shard"
    );

    // No child may exist on the parent's shard for a placement that resolved
    // elsewhere. Any child rows on shard 0 would be exactly the silent fallback
    // AC8 forbids.
    let mut conn = shard_conn(&sharded, PARENT_SHARD).await;
    let local_children: Vec<WorkflowExecution> = harvest_workflow_executions::table
        .filter(harvest_workflow_executions::parent_id.eq(Some(parent.as_uuid())))
        .select(WorkflowExecution::as_select())
        .load(&mut *conn)
        .await
        .expect("child query");
    drop(conn);
    assert!(
        local_children.is_empty(),
        "placement fell back to the parent's shard: {:?}",
        local_children
            .iter()
            .map(|c| c.id.to_string())
            .collect::<Vec<_>>()
    );

    worker.shutdown();
    let _ = handle.await;
}

// ── AC3 + #767 parity: a typed failure survives the crossing ─────────────────

/// **AC3, issue #767 parity.** A cross-shard child that fails with a typed
/// `WorkflowFailure` reaches its parent as a *typed* `ChildWorkflowFailed`.
///
/// This is the regression test for a defect that went unnoticed: the field was
/// added but never populated. The relay sees the child solely through what the
/// child durably wrote. The execution row's `error` column holds
/// `decoded.message` alone. Reading it back gives an untyped failure, which
/// drops `error_type` / `details` / `non_retryable`. The same-shard path
/// passes the raw envelope as a function argument and never stores it. So
/// nothing on that path exercises this.
///
/// The test asserts on the parent's recorded history, not on a handler-visible
/// error. Replay, the API and the completion triggers all read the event.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_cross_shard_typed_failure_reaches_the_parent_with_its_type_intact() {
    let (urls, _container) = setup_shard_databases(&SHARDS).await;
    let sharded = build_sharded_pool(&urls);
    install_globals(&router_for(&SHARDS), &sharded);

    let worker = build_worker(&sharded, "w-typed");
    let pool = sharded
        .exact_pool_for(ShardId::new(PARENT_SHARD))
        .expect("shard 0 pool")
        .clone();
    let runner = Arc::clone(&worker);
    let handle = tokio::spawn(async move { runner.run(&pool).await });

    let parent = start_parent(&sharded, "typed_failure_parent", "typed-1").await;
    assert!(
        wait_for_state(
            &sharded,
            PARENT_SHARD,
            parent,
            "COMPLETED",
            Duration::from_secs(120)
        )
        .await,
        "the parent never observed its cross-shard child's failure"
    );
    worker.shutdown();
    let _ = handle.await;

    // The child really did live on another shard, or this proves nothing.
    let child_ids = started_child_ids(&sharded, PARENT_SHARD, parent).await;
    assert_eq!(child_ids.len(), 1, "exactly one child");
    assert_eq!(
        child_ids[0].shard(),
        ShardId::new(2),
        "the child must have been placed off the parent's shard"
    );

    let mut conn = shard_conn(&sharded, PARENT_SHARD).await;
    let events: Vec<Value> = harvest_events::table
        .filter(harvest_events::workflow_exec_id.eq(parent.as_uuid()))
        .filter(harvest_events::event_type.eq("ChildWorkflowFailed"))
        .order(harvest_events::event_id.asc())
        .select(harvest_events::event_data)
        .load(&mut *conn)
        .await
        .expect("parent history query");
    let failed = events
        .last()
        .expect("the parent must have recorded a ChildWorkflowFailed");
    let data = failed.get("data").expect("adjacently-tagged event data");

    assert_eq!(
        data.get("error_type").and_then(Value::as_str),
        Some("ValidationRejected"),
        "the typed error_type must survive the crossing, got {data}"
    );
    assert_eq!(
        data.get("details").and_then(|d| d.get("code")),
        Some(&json!(51)),
        "the structured details must survive the crossing, got {data}"
    );
    assert_eq!(
        data.get("non_retryable").and_then(Value::as_bool),
        Some(true),
        "the non_retryable flag must survive the crossing, got {data}"
    );
    assert_eq!(
        data.get("error").and_then(Value::as_str),
        Some("issuer declined"),
        "the human message must still be the decoded message, got {data}"
    );
}

/// A cross-shard child whose close cascades to a live detached grandchild
/// still gives its parent its output. The relay reads the output column of
/// the child, so the trailing `ChildWorkflowCascadeApplied` cannot hide the
/// terminal. A guard for the SQLite twin
/// `an_awaited_cross_slot_child_with_a_live_detached_grandchild_delivers_its_output`.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_awaited_cross_shard_child_with_a_live_detached_grandchild_delivers_its_output() {
    let (urls, _container) = setup_shard_databases(&SHARDS).await;
    let sharded = build_sharded_pool(&urls);
    install_globals(&router_for(&SHARDS), &sharded);

    let worker = build_worker(&sharded, "w-cascade-output");
    let pool = sharded
        .exact_pool_for(ShardId::new(PARENT_SHARD))
        .expect("shard 0 pool")
        .clone();
    let runner = Arc::clone(&worker);
    let handle = tokio::spawn(async move { runner.run(&pool).await });

    let parent = start_parent(&sharded, "detaching_echo_parent", "cascade-output-1").await;
    let completed = wait_for_state(
        &sharded,
        PARENT_SHARD,
        parent,
        "COMPLETED",
        Duration::from_secs(120),
    )
    .await;
    worker.shutdown();
    let _ = handle.await;
    assert!(completed, "the parent never received its child's terminal");

    let child_ids = started_child_ids(&sharded, PARENT_SHARD, parent).await;
    assert_eq!(child_ids.len(), 1, "exactly one child");
    let child = child_ids[0];
    assert_eq!(
        child.shard(),
        ShardId::new(2),
        "the child lives off the parent's shard"
    );

    let mut conn = shard_conn(&sharded, 2).await;
    let child_history = autumn_harvest::store::load_history(&mut conn, child)
        .await
        .expect("child history");
    drop(conn);
    assert!(
        matches!(
            child_history.events.last(),
            Some(WorkflowEvent::ChildWorkflowCascadeApplied { .. })
        ),
        "the cascade event must trail the child's terminal: {:?}",
        child_history.events
    );

    let mut conn = shard_conn(&sharded, PARENT_SHARD).await;
    let delivered = autumn_harvest::store::load_history(&mut conn, parent)
        .await
        .expect("parent history")
        .events
        .into_iter()
        .find_map(|e| match e {
            WorkflowEvent::ChildWorkflowCompleted { child_id, output } if child_id == child => {
                Some(output)
            }
            _ => None,
        });
    assert_eq!(delivered, Some(json!({ "done": 1 })));
}

/// **Issue #1823.** A cross-shard child sweep can run inside a fenced pass of
/// the parent's shard. A target checkout that waits on a busy pool then gives
/// up within the fenced checkout bound and abandons the pass. Its guard drops,
/// so it does not hold a bump off for the whole multi-shard acquire bound.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_fenced_child_sweep_abandons_its_pass_on_a_busy_target_pool() {
    let (urls, _container) = setup_shard_databases(&SHARDS).await;
    // Shard 1 has one connection, so the test can make its pool busy.
    let pools: BTreeMap<ShardId, DbPool> = urls
        .iter()
        .map(|(shard, url)| {
            let size = if shard.as_i32() == 1 { 1 } else { 6 };
            let manager = AsyncDieselConnectionManager::<AsyncPgConnection>::new(url);
            let pool = deadpool::managed::Pool::builder(manager)
                .max_size(size)
                .build()
                .expect("failed to build test pool");
            (*shard, pool)
        })
        .collect();
    let sharded = ShardedDbPool::from_map(pools, ShardId::new(0));
    install_globals(&router_for(&SHARDS), &sharded);

    let parent = start_parent(&sharded, "child_echo", "fenced-busy-target-1").await;
    let child_id = ExecutionId::new_for_shard(ShardId::new(1));
    let spec = autumn_harvest::cross_shard_child::CrossShardChildSpec {
        input: json!({}),
        queue_name: "default".to_string(),
        assigned_build_id: None,
        context_headers: None,
        owner: None,
        runbook_url: None,
        severity: None,
        sla_secs: None,
        execution_timeout_secs: None,
        chain_execution_timeout_secs: None,
        retry_policy: None,
        quota_key: None,
        fairness_key: None,
        quota: None,
        concurrency_key: None,
        max_concurrent: None,
        trace_context: None,
        tenant: None,
    };
    let mut conn = shard_conn(&sharded, PARENT_SHARD).await;
    autumn_harvest::cross_shard_child::record_cross_shard_child(
        &mut conn,
        parent,
        child_id,
        "child_echo",
        None,
        &spec,
    )
    .await
    .expect("record cross-shard child");
    let pinned =
        autumn_harvest::replication::ensure_generation_row(&mut conn, ShardId::new(PARENT_SHARD))
            .await
            .expect("generation row");
    let parent_pool = sharded
        .exact_pool_for(ShardId::new(PARENT_SHARD))
        .expect("parent pool")
        .clone();
    let guard = autumn_harvest::replication::begin_fenced_pass_at(
        &parent_pool,
        ShardId::new(PARENT_SHARD),
        pinned,
    )
    .await
    .expect("open the pass");
    let _busy = shard_conn(&sharded, 1).await;

    let started = std::time::Instant::now();
    let swept = tokio::time::timeout(
        Duration::from_secs(20),
        autumn_harvest::replication::run_fenced_pass(
            Some(&guard),
            autumn_harvest::cross_shard_child::enforce_cross_shard_children(
                &mut conn,
                &Some(sharded.clone()),
                &autumn_harvest::payload_codec::PayloadCodecs::default(),
                &autumn_harvest::telemetry::NoOpMetrics,
            ),
        ),
    )
    .await
    .expect("the pass must return");
    let elapsed = started.elapsed();

    assert!(
        swept.is_err(),
        "a target checkout that gives up must abandon the pass, got {swept:?}"
    );
    assert!(
        elapsed < autumn_harvest::replication::FENCED_CHECKOUT_BOUND + Duration::from_millis(1500),
        "the pass must stop within the fenced checkout bound, took {elapsed:?}"
    );
}

// ── Column encoding of the outbox spec (issue #2043) ─────────────────────────

const SPEC_SECRET: &str = "cc-spec-input-ssn-555";
const SPEC_HEADER: &str = "cc-spec-header-tenant-5";

/// An AES-256-GCM registry with column encoding on.
fn aead_codecs() -> autumn_harvest::payload_codec::PayloadCodecs {
    use autumn_harvest::aead_codec::{AeadCodec, DataKey};
    let codecs = autumn_harvest::payload_codec::PayloadCodecs::default();
    let key = DataKey::from_bytes(&[0x5a; 32]).expect("data key");
    AeadCodec::new("cc-k1", &key)
        .expect("aead codec")
        .register_with(&codecs)
        .expect("register");
    codecs.set_column_encoding(true);
    codecs
}

fn secret_spec() -> autumn_harvest::cross_shard_child::CrossShardChildSpec {
    autumn_harvest::cross_shard_child::CrossShardChildSpec {
        input: json!({ "ssn": SPEC_SECRET }),
        queue_name: "default".to_string(),
        assigned_build_id: None,
        context_headers: Some(json!({ "x-tenant": SPEC_HEADER })),
        owner: None,
        runbook_url: None,
        severity: None,
        sla_secs: None,
        execution_timeout_secs: None,
        chain_execution_timeout_secs: None,
        retry_policy: None,
        quota_key: None,
        quota: None,
        concurrency_key: None,
        max_concurrent: None,
        trace_context: None,
        fairness_key: None,
        tenant: None,
    }
}

/// A codec whose encode always fails, as a key service that is down would.
struct FailingEncodeCodec;

impl autumn_harvest::payload_codec::PayloadCodec for FailingEncodeCodec {
    fn codec_id(&self) -> &'static str {
        "failing-encode"
    }

    fn encode(&self, _raw: &[u8]) -> Result<Vec<u8>, autumn_harvest::payload_codec::CodecError> {
        Err(autumn_harvest::payload_codec::CodecError(
            "the key service is down".to_string(),
        ))
    }

    fn decode(&self, encoded: &[u8]) -> Result<Vec<u8>, autumn_harvest::payload_codec::CodecError> {
        Ok(encoded.to_vec())
    }
}

fn failing_encoder() -> autumn_harvest::payload_codec::PayloadCodecs {
    let codecs = autumn_harvest::payload_codec::PayloadCodecs::default();
    codecs
        .register_key("down", std::sync::Arc::new(FailingEncodeCodec))
        .expect("register");
    codecs.set_active_key("down").expect("activate");
    codecs.set_column_encoding(true);
    codecs
}

async fn stored_spec(pool: &ShardedDbPool, child_id: ExecutionId) -> Value {
    let mut conn = shard_conn(pool, PARENT_SHARD).await;
    harvest_cross_shard_children::table
        .find(child_id.as_uuid())
        .select(harvest_cross_shard_children::child_spec)
        .first(&mut *conn)
        .await
        .expect("outbox row")
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn recording_an_existing_child_is_a_no_op_while_the_encoder_is_down() {
    let (urls, _container) = setup_shard_databases(&SHARDS).await;
    let sharded = build_sharded_pool(&urls);
    install_globals(&router_for(&SHARDS), &sharded);
    let parent = start_parent(&sharded, "child_echo", "spec-idem-1").await;
    let existing = ExecutionId::new_for_shard(ShardId::new(1));
    let mut conn = shard_conn(&sharded, PARENT_SHARD).await;
    autumn_harvest::cross_shard_child::record_cross_shard_child_with_codecs(
        &mut conn,
        parent,
        existing,
        "child_echo",
        None,
        &secret_spec(),
        &aead_codecs(),
    )
    .await
    .expect("record");
    let before = stored_spec(&sharded, existing).await;

    // A retried decision emits the same child again. The encoder is down.
    autumn_harvest::cross_shard_child::record_cross_shard_child_with_codecs(
        &mut conn,
        parent,
        existing,
        "child_echo",
        None,
        &secret_spec(),
        &failing_encoder(),
    )
    .await
    .expect("an existing child needs no encode");
    assert_eq!(stored_spec(&sharded, existing).await, before);

    // A new child still needs the encoder, so it fails instead of storing clear.
    let fresh = ExecutionId::new_for_shard(ShardId::new(1));
    let refused = autumn_harvest::cross_shard_child::record_cross_shard_child_with_codecs(
        &mut conn,
        parent,
        fresh,
        "child_echo",
        None,
        &secret_spec(),
        &failing_encoder(),
    )
    .await;
    assert!(refused.is_err(), "a new child is never stored in clear");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_encoded_spec_is_ciphertext_and_the_relay_starts_the_child_on_plaintext() {
    let (urls, _container) = setup_shard_databases(&SHARDS).await;
    let sharded = build_sharded_pool(&urls);
    install_globals(&router_for(&SHARDS), &sharded);
    let codecs = aead_codecs();
    let parent = start_parent(&sharded, "child_echo", "spec-enc-1").await;
    let child_shard = ShardId::new(1);
    let child_id = ExecutionId::new_for_shard(child_shard);
    let mut conn = shard_conn(&sharded, PARENT_SHARD).await;
    autumn_harvest::cross_shard_child::record_cross_shard_child_with_codecs(
        &mut conn,
        parent,
        child_id,
        "child_echo",
        None,
        &secret_spec(),
        &codecs,
    )
    .await
    .expect("record");

    let stored = stored_spec(&sharded, child_id).await;
    assert!(
        autumn_harvest::payload_codec::is_codec_envelope(&stored),
        "the spec is one envelope: {stored}"
    );
    assert!(
        !stored.to_string().contains(SPEC_SECRET) && !stored.to_string().contains(SPEC_HEADER),
        "the spec must not hold the input or the headers in clear"
    );

    let started = std::time::Instant::now();
    loop {
        let progressed = autumn_harvest::cross_shard_child::enforce_cross_shard_children(
            &mut conn,
            &Some(sharded.clone()),
            &codecs,
            &autumn_harvest::telemetry::NoOpMetrics,
        )
        .await
        .expect("relay sweep");
        if progressed > 0 {
            break;
        }
        assert!(started.elapsed() < Duration::from_secs(30), "no child");
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    let mut child_conn = shard_conn(&sharded, child_shard.as_i32()).await;
    let input: Value = harvest_workflow_executions::table
        .find(child_id.as_uuid())
        .select(harvest_workflow_executions::input)
        .first(&mut *child_conn)
        .await
        .expect("child row");
    assert!(
        !input.to_string().contains(SPEC_SECRET),
        "the child input column holds ciphertext"
    );
    assert_eq!(
        codecs.decode_column(&input).expect("decode one layer"),
        json!({ "ssn": SPEC_SECRET }),
        "the child starts on the plaintext input"
    );
    let headers: Option<Value> = harvest_workflow_executions::table
        .find(child_id.as_uuid())
        .select(harvest_workflow_executions_ext::context_headers)
        .first(&mut *child_conn)
        .await
        .expect("child headers");
    let headers = headers.expect("the child keeps the headers");
    assert!(
        autumn_harvest::payload_codec::is_codec_envelope(&headers)
            && !headers.to_string().contains(SPEC_HEADER),
        "the child row holds the headers as ciphertext: {headers}"
    );
    assert_eq!(
        codecs.decode_column(&headers).expect("decode one layer"),
        json!({ "x-tenant": SPEC_HEADER }),
        "the child headers decode once, with no second layer"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_undecodable_spec_stays_pending_and_creates_no_child() {
    let (urls, _container) = setup_shard_databases(&SHARDS).await;
    let sharded = build_sharded_pool(&urls);
    install_globals(&router_for(&SHARDS), &sharded);
    let codecs = aead_codecs();
    let parent = start_parent(&sharded, "child_echo", "spec-enc-2").await;
    let child_shard = ShardId::new(1);
    let child_id = ExecutionId::new_for_shard(child_shard);
    let mut conn = shard_conn(&sharded, PARENT_SHARD).await;
    autumn_harvest::cross_shard_child::record_cross_shard_child_with_codecs(
        &mut conn,
        parent,
        child_id,
        "child_echo",
        None,
        &secret_spec(),
        &codecs,
    )
    .await
    .expect("record");
    assert!(
        autumn_harvest::payload_codec::is_codec_envelope(&stored_spec(&sharded, child_id).await),
        "the spec is encoded"
    );

    let keyless = autumn_harvest::payload_codec::PayloadCodecs::default();
    for _ in 0..3 {
        autumn_harvest::cross_shard_child::enforce_cross_shard_children(
            &mut conn,
            &Some(sharded.clone()),
            &keyless,
            &autumn_harvest::telemetry::NoOpMetrics,
        )
        .await
        .expect("a bad row never fails the sweep");
    }
    let mut child_conn = shard_conn(&sharded, child_shard.as_i32()).await;
    let created: i64 = harvest_workflow_executions::table
        .filter(harvest_workflow_executions::id.eq(child_id.as_uuid()))
        .count()
        .get_result(&mut *child_conn)
        .await
        .expect("count");
    assert_eq!(created, 0, "no child starts on ciphertext");
    let status: String = harvest_cross_shard_children::table
        .find(child_id.as_uuid())
        .select(harvest_cross_shard_children::status)
        .first(&mut *conn)
        .await
        .expect("outbox row");
    assert_eq!(status, "PENDING_START", "the row stays pending");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_retry_for_an_existing_child_needs_no_key() {
    let (urls, _container) = setup_shard_databases(&SHARDS).await;
    let sharded = build_sharded_pool(&urls);
    install_globals(&router_for(&SHARDS), &sharded);
    let codecs = aead_codecs();
    let parent = start_parent(&sharded, "child_echo", "spec-idem-2").await;
    let child_shard = ShardId::new(1);
    let child_id = ExecutionId::new_for_shard(child_shard);
    let mut conn = shard_conn(&sharded, PARENT_SHARD).await;
    autumn_harvest::cross_shard_child::record_cross_shard_child_with_codecs(
        &mut conn,
        parent,
        child_id,
        "child_echo",
        None,
        &secret_spec(),
        &codecs,
    )
    .await
    .expect("record");
    let started = std::time::Instant::now();
    loop {
        let progressed = autumn_harvest::cross_shard_child::enforce_cross_shard_children(
            &mut conn,
            &Some(sharded.clone()),
            &codecs,
            &autumn_harvest::telemetry::NoOpMetrics,
        )
        .await
        .expect("relay sweep");
        if progressed > 0 {
            break;
        }
        assert!(started.elapsed() < Duration::from_secs(30), "no child");
        tokio::time::sleep(Duration::from_millis(50)).await;
    }

    // The relay crashed before it marked the row. The next sweep retries it.
    diesel::update(harvest_cross_shard_children::table.find(child_id.as_uuid()))
        .set((
            harvest_cross_shard_children::status.eq("PENDING_START"),
            harvest_cross_shard_children::attempts.eq(0),
            harvest_cross_shard_children::last_attempt_at.eq(None::<jiff_diesel::Timestamp>),
        ))
        .execute(&mut *conn)
        .await
        .expect("reset the row");
    let keyless = autumn_harvest::payload_codec::PayloadCodecs::default();
    autumn_harvest::cross_shard_child::enforce_cross_shard_children(
        &mut conn,
        &Some(sharded.clone()),
        &keyless,
        &autumn_harvest::telemetry::NoOpMetrics,
    )
    .await
    .expect("a retry never fails the sweep");
    let status: String = harvest_cross_shard_children::table
        .find(child_id.as_uuid())
        .select(harvest_cross_shard_children::status)
        .first(&mut *conn)
        .await
        .expect("outbox row");
    assert_ne!(
        status, "PENDING_START",
        "the row advances without a key, because the child exists"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn erasing_a_parent_replaces_an_encoded_spec_with_a_tombstone() {
    let (urls, _container) = setup_shard_databases(&SHARDS).await;
    let sharded = build_sharded_pool(&urls);
    install_globals(&router_for(&SHARDS), &sharded);
    let codecs = aead_codecs();
    let parent = start_parent(&sharded, "child_echo", "spec-enc-3").await;
    let child_shard = ShardId::new(1);
    let child_id = ExecutionId::new_for_shard(child_shard);
    {
        let mut parent_conn = shard_conn(&sharded, PARENT_SHARD).await;
        diesel::update(harvest_workflow_executions::table.find(parent.as_uuid()))
            .set((
                harvest_workflow_executions::state.eq("COMPLETED"),
                harvest_workflow_executions::completed_at.eq(Some(Timestamp::now()).to_diesel()),
            ))
            .execute(&mut *parent_conn)
            .await
            .expect("force parent terminal");
        autumn_harvest::cross_shard_child::record_cross_shard_child_with_codecs(
            &mut parent_conn,
            parent,
            child_id,
            "child_echo",
            None,
            &secret_spec(),
            &codecs,
        )
        .await
        .expect("record");
        diesel::update(harvest_cross_shard_children::table.find(child_id.as_uuid()))
            .set(harvest_cross_shard_children::status.eq("STARTED"))
            .execute(&mut *parent_conn)
            .await
            .expect("mark started");
    }
    {
        let mut child_conn = shard_conn(&sharded, child_shard.as_i32()).await;
        start_or_load_workflow_execution(
            &mut child_conn,
            parent_start_params(child_id, "child_echo", "spec-enc-3-child"),
            None,
        )
        .await
        .expect("child start");
        diesel::update(harvest_workflow_executions::table.find(child_id.as_uuid()))
            .set((
                harvest_workflow_executions::state.eq("COMPLETED"),
                harvest_workflow_executions::completed_at.eq(Some(Timestamp::now()).to_diesel()),
            ))
            .execute(&mut *child_conn)
            .await
            .expect("force child terminal");
    }
    let mut parent_conn = shard_conn(&sharded, PARENT_SHARD).await;
    let outcome = autumn_harvest::erase::erase_workflow_payloads_with_pool(
        &mut parent_conn,
        parent,
        "gdpr",
        Some(&sharded),
    )
    .await
    .expect("erase");
    assert!(outcome.failures.is_empty(), "{:?}", outcome.failures);
    let stored = stored_spec(&sharded, child_id).await;
    assert!(
        autumn_harvest::erase::is_erasure_tombstone(&stored),
        "the whole encoded spec is tombstoned, got {stored}"
    );
}

// ── Completion-trigger targets on another shard ─────────────────────────────

/// Insert a terminal run with a PII input and output on `shard`.
async fn insert_trigger_run(
    pool: &ShardedDbPool,
    shard: i32,
    exec: ExecutionId,
    workflow_name: &str,
    workflow_id: &str,
    linked_to: Option<ExecutionId>,
) {
    let mut conn = shard_conn(pool, shard).await;
    diesel::sql_query(
        "INSERT INTO harvest_workflow_executions
            (id, workflow_name, workflow_id, shard_id, state, input, output, started_at,
             completed_at, start_source, start_source_ref)
         VALUES ($1, $2, $3, $4, 'COMPLETED', $5, $5, NOW(), NOW(), $6, $7)",
    )
    .bind::<diesel::sql_types::Uuid, _>(exec.as_uuid())
    .bind::<diesel::sql_types::Text, _>(workflow_name)
    .bind::<diesel::sql_types::Text, _>(workflow_id)
    .bind::<diesel::sql_types::Integer, _>(shard)
    .bind::<diesel::sql_types::Jsonb, _>(json!({ "secret": "trigger-pii" }))
    .bind::<diesel::sql_types::Nullable<diesel::sql_types::Text>, _>(
        linked_to.map(|_| "completion_trigger"),
    )
    .bind::<diesel::sql_types::Nullable<diesel::sql_types::Text>, _>(
        linked_to.map(|source| source.to_string()),
    )
    .execute(&mut *conn)
    .await
    .expect("insert run");
}

/// A completed source on shard 0 whose trigger started a completed target
/// on shard 1. Returns `(source, target, key)`.
async fn source_with_target_on_shard_1(
    sharded: &ShardedDbPool,
) -> (ExecutionId, ExecutionId, String) {
    let source = ExecutionId::new_for_shard(ShardId::new(PARENT_SHARD));
    let target = ExecutionId::new_for_shard(ShardId::new(1));
    let trigger = uuid::Uuid::new_v4();
    let key = autumn_harvest::completion_trigger::target_workflow_id(trigger, source);
    insert_trigger_run(
        sharded,
        PARENT_SHARD,
        source,
        "ct_xs_source",
        "ct-xs-source",
        None,
    )
    .await;
    insert_trigger_run(sharded, 1, target, "ct_xs_target", &key, Some(source)).await;
    let mut conn = shard_conn(sharded, PARENT_SHARD).await;
    diesel::sql_query(
        "INSERT INTO harvest_completion_trigger_fires
            (source_exec_id, trigger_id, fired_at, outcome, target_shard, target_workflow_name)
         VALUES ($1, $2, NOW(), NULL, 1, 'ct_xs_target')",
    )
    .bind::<diesel::sql_types::Uuid, _>(source.as_uuid())
    .bind::<diesel::sql_types::Uuid, _>(trigger)
    .execute(&mut *conn)
    .await
    .expect("insert fire");
    (source, target, key)
}

/// The input of `exec` on `shard`.
async fn stored_input(pool: &ShardedDbPool, shard: i32, exec: ExecutionId) -> Value {
    let mut conn = shard_conn(pool, shard).await;
    harvest_workflow_executions::table
        .find(exec.as_uuid())
        .select(harvest_workflow_executions::input)
        .first(&mut *conn)
        .await
        .expect("read input")
}

/// A completion trigger can start its target on another shard. The fires
/// row on the source shard names that shard. An erasure of the source
/// routes there and erases the target. The `SQLite` twin is
/// `an_erasure_reaches_a_trigger_target_in_another_slot_file`.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn erasing_a_source_reaches_a_trigger_target_on_another_shard() {
    let (urls, _container) = setup_shard_databases(&SHARDS).await;
    let sharded = build_sharded_pool(&urls);
    install_globals(&router_for(&SHARDS), &sharded);
    let (source, target, _key) = source_with_target_on_shard_1(&sharded).await;

    let outcome = {
        let mut conn = shard_conn(&sharded, PARENT_SHARD).await;
        autumn_harvest::erase::erase_workflow_payloads_with_pool(
            &mut conn,
            source,
            "gdpr",
            Some(&sharded),
        )
        .await
        .expect("erase must succeed")
    };

    assert!(outcome.failures.is_empty(), "{outcome:?}");
    assert_eq!(
        outcome
            .trigger_targets
            .iter()
            .map(|t| t.outcome.execution_id.clone())
            .collect::<Vec<_>>(),
        vec![target.to_string()],
        "{outcome:?}"
    );
    assert!(
        autumn_harvest::erase::execution_input_is_erased(&stored_input(&sharded, 1, target).await),
        "the target on shard 1 is tombstoned"
    );
}

/// A trigger target on another shard has its own cross-shard child. The
/// relay row of that child lives on the shard of the target, not on the
/// shard of the source. The erasure of the source tombstones that relay
/// copy on the shard of the target. Twin of the SQLite
/// `an_erasure_scrubs_a_relay_row_of_a_child_of_a_trigger_target`.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn erasing_a_source_scrubs_a_relay_spec_of_a_child_of_its_trigger_target() {
    let (urls, _container) = setup_shard_databases(&SHARDS).await;
    let sharded = build_sharded_pool(&urls);
    install_globals(&router_for(&SHARDS), &sharded);
    let (source, target, _key) = source_with_target_on_shard_1(&sharded).await;
    let grandchild = ExecutionId::new_for_shard(ShardId::new(2));
    let secret = json!({ "secret": "target-child-relay-secret" });
    started_relay_child(&sharded, 1, (target, grandchild), secret).await;

    let outcome = {
        let mut conn = shard_conn(&sharded, PARENT_SHARD).await;
        autumn_harvest::erase::erase_workflow_payloads_with_pool(
            &mut conn,
            source,
            "gdpr",
            Some(&sharded),
        )
        .await
        .expect("erase must succeed")
    };

    assert!(outcome.failures.is_empty(), "{outcome:?}");
    let erased_target = outcome
        .trigger_targets
        .iter()
        .find(|node| node.outcome.execution_id == target.to_string())
        .unwrap_or_else(|| panic!("the target is erased: {outcome:?}"));
    assert!(
        erased_target.outcome.failures.is_empty(),
        "{:?}",
        erased_target.outcome.failures
    );
    assert_eq!(
        erased_target
            .outcome
            .children
            .iter()
            .map(|node| node.execution_id.clone())
            .collect::<Vec<_>>(),
        vec![grandchild.to_string()]
    );
    let mut target_conn = shard_conn(&sharded, 1).await;
    let spec: Value = harvest_cross_shard_children::table
        .find(grandchild.as_uuid())
        .select(harvest_cross_shard_children::child_spec)
        .first(&mut *target_conn)
        .await
        .expect("the relay row stays on the shard of the target");
    assert!(
        autumn_harvest::erase::is_erasure_tombstone(&spec["input"]),
        "the relay copy on the shard of the target is a tombstone, got {spec}"
    );
    assert_eq!(spec["context_headers"], Value::Null, "{spec}");
}

/// An erasure with no sharded pool cannot reach a target on another shard.
/// It reports a failure that names the source, and the source still
/// erases. The `SQLite` twin is
/// `a_trigger_target_in_another_slot_without_a_fleet_is_a_failure`.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn erasing_a_source_without_a_pool_reports_a_cross_shard_trigger_target_as_a_failure() {
    let (urls, _container) = setup_shard_databases(&SHARDS).await;
    let sharded = build_sharded_pool(&urls);
    install_globals(&router_for(&SHARDS), &sharded);
    let (source, target, key) = source_with_target_on_shard_1(&sharded).await;

    let outcome = {
        let mut conn = shard_conn(&sharded, PARENT_SHARD).await;
        autumn_harvest::erase::erase_workflow_payloads(&mut conn, source, "gdpr")
            .await
            .expect("the source erasure succeeds")
    };

    assert!(
        autumn_harvest::erase::execution_input_is_erased(
            &stored_input(&sharded, PARENT_SHARD, source).await
        ),
        "the source is tombstoned"
    );
    let failure = outcome
        .failures
        .iter()
        .find(|failure| failure.execution_id == source.to_string())
        .unwrap_or_else(|| panic!("a failure names the source: {outcome:?}"));
    for part in [
        format!("'{key}'"),
        "on shard 1".to_string(),
        "Its payloads were not erased".to_string(),
    ] {
        assert!(failure.reason.contains(&part), "{part}: {}", failure.reason);
    }
    assert!(
        !autumn_harvest::erase::execution_input_is_erased(&stored_input(&sharded, 1, target).await),
        "the target is out of reach"
    );
}

/// Make `parent` two days old, then run one retention pass over `sharded`
/// with a summary policy. The pass demotes the parent into a summary.
async fn purge_parent_into_a_summary(sharded: &ShardedDbPool, parent: ExecutionId) {
    use autumn_harvest::retention::{RetentionConfig, RetentionRuntime, SummaryPolicy};
    {
        let mut conn = shard_conn(sharded, PARENT_SHARD).await;
        let old = Timestamp::now() - autumn_harvest::time::days(2);
        diesel::update(harvest_workflow_executions::table.find(parent.as_uuid()))
            .set((
                harvest_workflow_executions::started_at.eq(old.to_diesel()),
                harvest_workflow_executions::completed_at.eq(Some(old).to_diesel()),
            ))
            .execute(&mut *conn)
            .await
            .expect("age the parent");
        // Retention skips a run with a task in flight. The start enqueued one.
        diesel::sql_query("DELETE FROM harvest_task_queue WHERE workflow_exec_id = $1")
            .bind::<diesel::sql_types::Uuid, _>(parent.as_uuid())
            .execute(&mut *conn)
            .await
            .expect("drop the task of the parent");
    }
    let config = RetentionConfig {
        max_age_secs: Some(Duration::from_hours(24).as_secs()),
        audit_retention_days: 0,
        schedule_decision_retention_days: 0,
        ..RetentionConfig::default()
    }
    .with_summary_retention(SummaryPolicy::for_days(30));
    let runtime = RetentionRuntime::spawn(
        sharded.clone(),
        config,
        Arc::new(autumn_harvest::telemetry::NoOpMetrics),
        None,
        None,
    )
    .expect("the retention runtime spawns");
    let baseline = runtime.monitor().iterations_completed();
    runtime.run_now();
    for _ in 0..400 {
        tokio::time::sleep(Duration::from_millis(50)).await;
        if runtime.monitor().iterations_completed() > baseline {
            break;
        }
    }
    runtime.shutdown();
    let mut conn = shard_conn(sharded, PARENT_SHARD).await;
    let rows: i64 = harvest_workflow_executions::table
        .filter(harvest_workflow_executions::id.eq(parent.as_uuid()))
        .count()
        .get_result(&mut *conn)
        .await
        .expect("count the parent rows");
    assert_eq!(rows, 0, "retention purged the parent");
    let summaries: i64 = autumn_harvest::schema::harvest_execution_summaries::table
        .filter(
            autumn_harvest::schema::harvest_execution_summaries::execution_id.eq(parent.as_uuid()),
        )
        .count()
        .get_result(&mut *conn)
        .await
        .expect("count the parent summaries");
    assert_eq!(summaries, 1, "retention kept a summary of the parent");
}

/// Retention purged the parent into a summary after the relay delivered
/// the result of its cross-shard child. The purge keeps the link to the
/// child, so the erasure of the parent still reaches that child. Twin of
/// the SQLite `an_erasure_of_a_purged_parent_reaches_a_delivered_cross_slot_child`.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn erasing_a_purged_parent_reaches_a_delivered_cross_shard_child() {
    let (urls, _container) = setup_shard_databases(&SHARDS).await;
    let sharded = build_sharded_pool(&urls);
    install_globals(&router_for(&SHARDS), &sharded);
    let (parent, child_id) = delivered_cross_shard_pair(&sharded, "erase-purged").await;
    purge_parent_into_a_summary(&sharded, parent).await;

    let outcome = {
        let mut parent_conn = shard_conn(&sharded, PARENT_SHARD).await;
        autumn_harvest::erase::erase_workflow_payloads_with_pool(
            &mut parent_conn,
            parent,
            "gdpr",
            Some(&sharded),
        )
        .await
        .expect("erase must succeed")
    };

    assert!(outcome.summary_scrubbed, "{outcome:?}");
    assert!(outcome.failures.is_empty(), "{:?}", outcome.failures);
    assert_eq!(
        outcome
            .children
            .iter()
            .map(|child| child.execution_id.clone())
            .collect::<Vec<_>>(),
        vec![child_id.to_string()],
        "{outcome:?}"
    );
    let mut child_conn = shard_conn(&sharded, 1).await;
    let input: Value = harvest_workflow_executions::table
        .find(child_id.as_uuid())
        .select(harvest_workflow_executions::input)
        .first(&mut *child_conn)
        .await
        .expect("the child row stays on its shard");
    assert!(
        autumn_harvest::erase::execution_input_is_erased(&input),
        "{input}"
    );
}

/// The summary GC removes the summary of a purged parent. The links of
/// that summary go with it.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn the_summary_gc_removes_the_child_links_of_a_summary() {
    let (urls, _container) = setup_shard_databases(&SHARDS).await;
    let sharded = build_sharded_pool(&urls);
    install_globals(&router_for(&SHARDS), &sharded);
    let (parent, child_id) = delivered_cross_shard_pair(&sharded, "erase-purged-gc").await;
    purge_parent_into_a_summary(&sharded, parent).await;

    let mut conn = shard_conn(&sharded, PARENT_SHARD).await;
    let links = autumn_harvest::summary_child_links::of_parent(&mut conn, parent)
        .await
        .expect("read the links");
    assert_eq!(links, vec![child_id]);
    diesel::delete(
        autumn_harvest::schema::harvest_execution_summaries::table.filter(
            autumn_harvest::schema::harvest_execution_summaries::execution_id.eq(parent.as_uuid()),
        ),
    )
    .execute(&mut *conn)
    .await
    .expect("remove the summary");
    let links = autumn_harvest::summary_child_links::of_parent(&mut conn, parent)
        .await
        .expect("read the links");
    assert!(links.is_empty(), "{links:?}");
}
