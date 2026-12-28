#![cfg(feature = "db")]
//! The replay canary over a sample of running runs.
//!
//! Execution: set `HARVEST_TEST_DATABASE_URL` to a Postgres admin URL to run
//! each test in a fresh database on that cluster. The canary samples every
//! running run, so a shared database would mix the runs of other tests.
//! Otherwise each test starts a testcontainers Postgres 16.

use autumn_harvest::schema::harvest_workflow_executions_ext;
use autumn_harvest::table_split::Ext;
use jiff::Timestamp;
use jiff_diesel::ToDiesel;
use serde_json::{Value, json};
use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;

use autumn_harvest::event::WorkflowEvent;
use autumn_harvest::payload_codec::{CodecError, PayloadCodec, PayloadCodecs};
use autumn_harvest::testing::{CanaryVerdict, ReplayCanaryOptions, WorkflowReplayer};
use autumn_harvest::types::ExecutionId;
use diesel::prelude::*;
use diesel_async::AsyncConnection;
use diesel_async::RunQueryDsl;
use diesel_async::SimpleAsyncConnection;
use testcontainers::ImageExt;
use testcontainers_modules::postgres::Postgres;
use testcontainers_modules::testcontainers::runners::AsyncRunner;

// ── test helpers ─────────────────────────────────────────────────────────────

/// Keeps a test database alive: its container, if the test started one.
struct DbGuard {
    _container: Option<testcontainers::ContainerAsync<Postgres>>,
}

fn with_db(base: &str, db: &str) -> String {
    let (before, _after) = base.rsplit_once('/').expect("url has a database segment");
    format!("{before}/{db}")
}

/// A migrated database with no runs, and its URL.
async fn fresh_database() -> (String, DbGuard) {
    if let Ok(admin_url) = std::env::var("HARVEST_TEST_DATABASE_URL") {
        let db_name = format!("harvest_canary_{}", uuid::Uuid::new_v4().simple());
        let mut admin = diesel_async::AsyncPgConnection::establish(&admin_url)
            .await
            .expect("connect admin");
        diesel::sql_query(format!("CREATE DATABASE \"{db_name}\""))
            .execute(&mut admin)
            .await
            .expect("create test database");
        let url = with_db(&admin_url, &db_name);
        let mut conn = diesel_async::AsyncPgConnection::establish(&url)
            .await
            .expect("connect test db");
        conn.batch_execute(&autumn_harvest::test_init_sql())
            .await
            .expect("migration");
        return (url, DbGuard { _container: None });
    }
    let container = Postgres::default()
        .with_tag("16")
        .start()
        .await
        .expect("postgres start");
    let port = container.get_host_port_ipv4(5432).await.expect("port");
    let url = format!("postgresql://postgres:postgres@127.0.0.1:{port}/postgres");
    let mut conn = diesel_async::AsyncPgConnection::establish(&url)
        .await
        .expect("connect");
    conn.batch_execute(&autumn_harvest::test_init_sql())
        .await
        .expect("migration");
    (
        url,
        DbGuard {
            _container: Some(container),
        },
    )
}

async fn make_pool() -> (autumn_harvest::shard::ShardedDbPool, DbGuard) {
    let (url, guard) = fresh_database().await;
    let manager = diesel_async::pooled_connection::AsyncDieselConnectionManager::<
        diesel_async::AsyncPgConnection,
    >::new(url);
    let pool = deadpool::managed::Pool::builder(manager).build().unwrap();

    let sharded_pool = autumn_harvest::shard::ShardedDbPool::single(pool);
    (sharded_pool, guard)
}

/// Seed one `RUNNING` run of `workflow_name` with `events`, stored under
/// `codecs`. `age_secs` moves its creation time into the past.
async fn seed_running(
    pool: &autumn_harvest::shard::ShardedDbPool,
    workflow_name: &str,
    events: &[WorkflowEvent],
    codecs: &PayloadCodecs,
    age_secs: i64,
) -> ExecutionId {
    use autumn_harvest::schema::harvest_workflow_executions;

    let mut conn = pool
        .pool_for(pool.default_shard())
        .get()
        .await
        .expect("connection");
    let exec_id = ExecutionId::new();
    let created = Timestamp::now() - jiff::SignedDuration::from_secs(age_secs);
    diesel::insert_into(harvest_workflow_executions::table)
        .values((
            harvest_workflow_executions::id.eq(exec_id.as_uuid()),
            harvest_workflow_executions::workflow_name.eq(workflow_name.to_string()),
            harvest_workflow_executions::workflow_id.eq(exec_id.to_string()),
            Ext(harvest_workflow_executions_ext::run_id.eq(uuid::Uuid::new_v4())),
            harvest_workflow_executions::shard_id.eq(0),
            harvest_workflow_executions::state.eq("RUNNING".to_string()),
            harvest_workflow_executions::input.eq(json!("hi")),
            harvest_workflow_executions::queue_name.eq("default".to_string()),
            harvest_workflow_executions::started_at.eq(created.to_diesel()),
            harvest_workflow_executions::created_at.eq(created.to_diesel()),
        ))
        .execute(&mut conn)
        .await
        .unwrap();
    autumn_harvest::store::append_events_with_codecs(&mut conn, exec_id, events, 0, codecs)
        .await
        .expect("seed history");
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

/// Byte-reversal "encryption", as in the read-path tests.
#[derive(Debug)]
struct ReverseCodec;

impl PayloadCodec for ReverseCodec {
    fn codec_id(&self) -> &'static str {
        "reverse"
    }

    fn encode(&self, raw: &[u8]) -> Result<Vec<u8>, CodecError> {
        let mut bytes = raw.to_vec();
        bytes.reverse();
        Ok(bytes)
    }

    fn decode(&self, encoded: &[u8]) -> Result<Vec<u8>, CodecError> {
        let mut bytes = encoded.to_vec();
        bytes.reverse();
        Ok(bytes)
    }
}

fn reverse_codecs() -> PayloadCodecs {
    let mut codecs = PayloadCodecs::default();
    codecs.set_default(Arc::new(ReverseCodec));
    codecs
}

fn hello_workflow<'a>(
    _ctx: &'a autumn_harvest::context::WorkflowContext,
    input: Value,
) -> Pin<Box<dyn Future<Output = Result<Value, String>> + Send + 'a>> {
    Box::pin(async move { Ok(input) })
}

// ── tests ─────────────────────────────────────────────────────────────────────

#[tokio::test]
async fn test_replay_canary_simple_pass() {
    use autumn_harvest::schema::{harvest_events, harvest_workflow_executions};

    let (pool, _db) = make_pool().await;

    // Insert a running execution and its history event into the DB.
    let mut conn = pool
        .pool_for(pool.default_shard())
        .get()
        .await
        .expect("connection");

    let exec_id = ExecutionId::new();
    let run_id = uuid::Uuid::new_v4();

    diesel::insert_into(harvest_workflow_executions::table)
        .values((
            harvest_workflow_executions::id.eq(exec_id.as_uuid()),
            harvest_workflow_executions::workflow_name.eq("hello".to_string()),
            harvest_workflow_executions::workflow_id.eq("wf-1".to_string()),
            Ext(harvest_workflow_executions_ext::run_id.eq(run_id)),
            harvest_workflow_executions::shard_id.eq(0),
            harvest_workflow_executions::state.eq("RUNNING".to_string()),
            harvest_workflow_executions::input.eq(json!("hi")),
            harvest_workflow_executions::queue_name.eq("default".to_string()),
            harvest_workflow_executions::started_at.eq(Timestamp::now().to_diesel()),
            harvest_workflow_executions::created_at.eq(Timestamp::now().to_diesel()),
        ))
        .execute(&mut conn)
        .await
        .unwrap();

    let event = WorkflowEvent::WorkflowStarted {
        input: json!("hi"),
        timestamp: Timestamp::now(),
        last_completion_result: None,
        last_error: None,
        scheduled_time: None,
    };
    let event_json = serde_json::to_value(&event).unwrap();

    diesel::insert_into(harvest_events::table)
        .values((
            harvest_events::workflow_exec_id.eq(exec_id.as_uuid()),
            harvest_events::event_id.eq(1),
            harvest_events::event_type.eq("WorkflowStarted".to_string()),
            harvest_events::event_data.eq(event_json),
            harvest_events::timestamp.eq(Timestamp::now().to_diesel()),
        ))
        .execute(&mut conn)
        .await
        .unwrap();

    let replayer = WorkflowReplayer::new().register_fn("hello", hello_workflow);
    let options = ReplayCanaryOptions {
        sample_size: 10,
        ..Default::default()
    };
    let report = replayer
        .run_canary(&pool, options)
        .await
        .expect("canary run");

    assert_eq!(report.verdict, CanaryVerdict::Pass);
    assert_eq!(report.sampled, 1);
    assert_eq!(report.replay_succeeded, 1);
    assert_eq!(report.replay_failed, 0);
    assert!(report.details.is_empty());
}

fn activity_workflow<'a>(
    ctx: &'a autumn_harvest::context::WorkflowContext,
    input: Value,
) -> Pin<Box<dyn Future<Output = Result<Value, String>> + Send + 'a>> {
    Box::pin(async move {
        let _ = ctx
            .execute_activity_raw("my_activity", input, "default")
            .await
            .map_err(|e| e.to_string())?;
        Ok(json!("done"))
    })
}

#[tokio::test]
async fn test_replay_canary_suspended_workflow() {
    use autumn_harvest::schema::{harvest_events, harvest_workflow_executions};
    use autumn_harvest::types::ActivityExecId;

    let (pool, _db) = make_pool().await;

    let mut conn = pool
        .pool_for(pool.default_shard())
        .get()
        .await
        .expect("connection");

    let exec_id = ExecutionId::new();
    let run_id = uuid::Uuid::new_v4();

    diesel::insert_into(harvest_workflow_executions::table)
        .values((
            harvest_workflow_executions::id.eq(exec_id.as_uuid()),
            harvest_workflow_executions::workflow_name.eq("activity_wf".to_string()),
            harvest_workflow_executions::workflow_id.eq("wf-2".to_string()),
            Ext(harvest_workflow_executions_ext::run_id.eq(run_id)),
            harvest_workflow_executions::shard_id.eq(0),
            harvest_workflow_executions::state.eq("RUNNING".to_string()),
            harvest_workflow_executions::input.eq(json!("hi")),
            harvest_workflow_executions::queue_name.eq("default".to_string()),
            harvest_workflow_executions::started_at.eq(Timestamp::now().to_diesel()),
            harvest_workflow_executions::created_at.eq(Timestamp::now().to_diesel()),
        ))
        .execute(&mut conn)
        .await
        .unwrap();

    let start_event = WorkflowEvent::WorkflowStarted {
        input: json!("hi"),
        timestamp: Timestamp::now(),
        last_completion_result: None,
        last_error: None,
        scheduled_time: None,
    };
    let start_json = serde_json::to_value(&start_event).unwrap();

    diesel::insert_into(harvest_events::table)
        .values((
            harvest_events::workflow_exec_id.eq(exec_id.as_uuid()),
            harvest_events::event_id.eq(1),
            harvest_events::event_type.eq("WorkflowStarted".to_string()),
            harvest_events::event_data.eq(start_json),
            harvest_events::timestamp.eq(Timestamp::now().to_diesel()),
        ))
        .execute(&mut conn)
        .await
        .unwrap();

    let act_event = WorkflowEvent::ActivityScheduled {
        activity_id: ActivityExecId::new(),
        name: "my_activity".to_string(),
        input: json!("hi"),
        queue: "default".to_string(),
        result_cap: None,
    };
    let act_json = serde_json::to_value(&act_event).unwrap();

    diesel::insert_into(harvest_events::table)
        .values((
            harvest_events::workflow_exec_id.eq(exec_id.as_uuid()),
            harvest_events::event_id.eq(2),
            harvest_events::event_type.eq("ActivityScheduled".to_string()),
            harvest_events::event_data.eq(act_json),
            harvest_events::timestamp.eq(Timestamp::now().to_diesel()),
        ))
        .execute(&mut conn)
        .await
        .unwrap();

    let replayer = WorkflowReplayer::new().register_fn("activity_wf", activity_workflow);
    let options = ReplayCanaryOptions {
        sample_size: 10,
        ..Default::default()
    };
    let report = replayer
        .run_canary(&pool, options)
        .await
        .expect("canary run");

    // A RUNNING workflow may suspend at the end of history, so the canary passes.
    assert_eq!(report.verdict, CanaryVerdict::Pass);
    assert_eq!(report.sampled, 1);
    assert_eq!(report.replay_succeeded, 1);
    assert_eq!(report.replay_failed, 0);
    assert!(report.details.is_empty());
}

#[tokio::test]
async fn test_replay_canary_divergent_workflow() {
    use autumn_harvest::schema::{harvest_events, harvest_workflow_executions};
    use autumn_harvest::types::ActivityExecId;

    let (pool, _db) = make_pool().await;

    let mut conn = pool
        .pool_for(pool.default_shard())
        .get()
        .await
        .expect("connection");

    let exec_id = ExecutionId::new();
    let run_id = uuid::Uuid::new_v4();

    diesel::insert_into(harvest_workflow_executions::table)
        .values((
            harvest_workflow_executions::id.eq(exec_id.as_uuid()),
            harvest_workflow_executions::workflow_name.eq("activity_wf".to_string()),
            harvest_workflow_executions::workflow_id.eq("wf-3".to_string()),
            Ext(harvest_workflow_executions_ext::run_id.eq(run_id)),
            harvest_workflow_executions::shard_id.eq(0),
            harvest_workflow_executions::state.eq("RUNNING".to_string()),
            harvest_workflow_executions::input.eq(json!("hi")),
            harvest_workflow_executions::queue_name.eq("default".to_string()),
            harvest_workflow_executions::started_at.eq(Timestamp::now().to_diesel()),
            harvest_workflow_executions::created_at.eq(Timestamp::now().to_diesel()),
        ))
        .execute(&mut conn)
        .await
        .unwrap();

    let start_event = WorkflowEvent::WorkflowStarted {
        input: json!("hi"),
        timestamp: Timestamp::now(),
        last_completion_result: None,
        last_error: None,
        scheduled_time: None,
    };
    let start_json = serde_json::to_value(&start_event).unwrap();

    diesel::insert_into(harvest_events::table)
        .values((
            harvest_events::workflow_exec_id.eq(exec_id.as_uuid()),
            harvest_events::event_id.eq(1),
            harvest_events::event_type.eq("WorkflowStarted".to_string()),
            harvest_events::event_data.eq(start_json),
            harvest_events::timestamp.eq(Timestamp::now().to_diesel()),
        ))
        .execute(&mut conn)
        .await
        .unwrap();

    // A mismatching activity name, "different_activity".
    let act_event = WorkflowEvent::ActivityScheduled {
        activity_id: ActivityExecId::new(),
        name: "different_activity".to_string(),
        input: json!("hi"),
        queue: "default".to_string(),
        result_cap: None,
    };
    let act_json = serde_json::to_value(&act_event).unwrap();

    diesel::insert_into(harvest_events::table)
        .values((
            harvest_events::workflow_exec_id.eq(exec_id.as_uuid()),
            harvest_events::event_id.eq(2),
            harvest_events::event_type.eq("ActivityScheduled".to_string()),
            harvest_events::event_data.eq(act_json),
            harvest_events::timestamp.eq(Timestamp::now().to_diesel()),
        ))
        .execute(&mut conn)
        .await
        .unwrap();

    let replayer = WorkflowReplayer::new().register_fn("activity_wf", activity_workflow);
    let options = ReplayCanaryOptions {
        sample_size: 10,
        ..Default::default()
    };
    let report = replayer
        .run_canary(&pool, options)
        .await
        .expect("canary run");

    // The code schedules "my_activity", but history holds "different_activity".
    assert_eq!(report.verdict, CanaryVerdict::Fail);
    assert_eq!(report.sampled, 1);
    assert_eq!(report.replay_succeeded, 0);
    assert_eq!(report.replay_failed, 1);
    assert_eq!(report.details.len(), 1);
    assert_eq!(
        report.details[0].kind,
        Some(autumn_harvest::testing::NonDeterminismKind::ActivityScheduleMismatch)
    );
    assert!(
        report.details[0].error.contains("expected") && report.details[0].error.contains("got")
    );
}

/// Schedules `my_activity` only when the input is the plain string `"hi"`.
///
/// A history that the canary does not decode holds a codec envelope as the
/// input. The workflow then schedules `other_activity` and diverges.
fn input_branch_workflow<'a>(
    ctx: &'a autumn_harvest::context::WorkflowContext,
    input: Value,
) -> Pin<Box<dyn Future<Output = Result<Value, String>> + Send + 'a>> {
    Box::pin(async move {
        let name = if input == json!("hi") {
            "my_activity"
        } else {
            "other_activity"
        };
        let _ = ctx
            .execute_activity_raw(name, input, "default")
            .await
            .map_err(|e| e.to_string())?;
        Ok(json!("done"))
    })
}

fn scheduled(name: &str) -> WorkflowEvent {
    WorkflowEvent::ActivityScheduled {
        activity_id: autumn_harvest::types::ActivityExecId::new(),
        name: name.to_string(),
        input: json!("hi"),
        queue: "default".to_string(),
        result_cap: None,
    }
}

/// A history stored under a codec replays with the codecs of the replayer.
/// The default codecs cannot read it, so every sample used to fail.
#[tokio::test]
async fn a_history_under_a_payload_codec_replays_with_the_registry_codecs() {
    let (pool, _db) = make_pool().await;
    let codecs = reverse_codecs();
    seed_running(
        &pool,
        "activity_wf",
        &[started(json!("hi")), scheduled("my_activity")],
        &codecs,
        0,
    )
    .await;

    let replayer = WorkflowReplayer::new()
        .register_fn("activity_wf", input_branch_workflow)
        .with_payload_codecs(codecs);
    let report = replayer
        .run_canary(&pool, ReplayCanaryOptions::default())
        .await
        .expect("canary run");

    assert_eq!(report.verdict, CanaryVerdict::Pass, "{report:?}");
    assert_eq!(report.sampled, 1);
    assert_eq!(report.replay_succeeded, 1);
}

/// A sample smaller than the running runs sets `truncated`, on one shard
/// too. It keeps the newest runs, so the old divergent run is not sampled.
#[tokio::test]
async fn a_sample_below_the_running_runs_is_truncated() {
    let (pool, _db) = make_pool().await;
    let codecs = PayloadCodecs::default();
    seed_running(
        &pool,
        "activity_wf",
        &[started(json!("hi")), scheduled("different_activity")],
        &codecs,
        30,
    )
    .await;
    seed_running(&pool, "hello", &[started(json!("hi"))], &codecs, 20).await;
    seed_running(&pool, "hello", &[started(json!("hi"))], &codecs, 10).await;

    let replayer = WorkflowReplayer::new()
        .register_fn("hello", hello_workflow)
        .register_fn("activity_wf", activity_workflow);
    let report = replayer
        .run_canary(
            &pool,
            ReplayCanaryOptions {
                sample_size: 2,
                ..Default::default()
            },
        )
        .await
        .expect("canary run");

    assert_eq!(report.sampled, 2, "{report:?}");
    assert!(report.truncated, "{report:?}");
    assert_eq!(report.verdict, CanaryVerdict::Pass, "{report:?}");
}

/// A `sample_size` over the cap samples the cap. More runs than the cap set
/// `truncated`.
#[tokio::test]
async fn the_sample_size_clamps_to_the_cap() {
    let (pool, _db) = make_pool().await;
    let mut conn = pool
        .pool_for(pool.default_shard())
        .get()
        .await
        .expect("connection");
    let started_json = serde_json::to_value(started(json!("hi"))).unwrap();
    diesel::sql_query(
        "WITH runs AS ( \
             INSERT INTO harvest_workflow_executions \
                 (id, workflow_name, workflow_id, shard_id, input, queue_name, state) \
             SELECT gen_random_uuid(), 'hello', 'wf-' || n, 0, '\"hi\"'::jsonb, 'default', \
                    'RUNNING' \
               FROM generate_series(1, 1001) AS n \
             RETURNING id) \
         INSERT INTO harvest_events (workflow_exec_id, event_id, event_type, event_data) \
         SELECT id, 0, 'WorkflowStarted', $1 FROM runs",
    )
    .bind::<diesel::sql_types::Jsonb, _>(started_json)
    .execute(&mut conn)
    .await
    .expect("seed runs");
    drop(conn);

    let replayer = WorkflowReplayer::new().register_fn("hello", hello_workflow);
    let report = replayer
        .run_canary(
            &pool,
            ReplayCanaryOptions {
                sample_size: 5000,
                ..Default::default()
            },
        )
        .await
        .expect("canary run");

    assert_eq!(report.sampled, 1000, "{}", report.sampled);
    assert!(report.truncated);
    assert_eq!(report.verdict, CanaryVerdict::Pass);
}

/// `workflow_name` samples the runs of one type.
#[tokio::test]
async fn the_workflow_name_filter_samples_one_type() {
    let (pool, _db) = make_pool().await;
    let codecs = PayloadCodecs::default();
    seed_running(&pool, "hello", &[started(json!("hi"))], &codecs, 0).await;
    seed_running(
        &pool,
        "activity_wf",
        &[started(json!("hi")), scheduled("different_activity")],
        &codecs,
        0,
    )
    .await;

    let replayer = WorkflowReplayer::new()
        .register_fn("hello", hello_workflow)
        .register_fn("activity_wf", activity_workflow);
    let report = replayer
        .run_canary(
            &pool,
            ReplayCanaryOptions {
                workflow_name: Some("hello".to_string()),
                ..Default::default()
            },
        )
        .await
        .expect("canary run");

    assert_eq!(report.verdict, CanaryVerdict::Pass, "{report:?}");
    assert_eq!(report.sampled, 1);
    assert_eq!(
        report.summary_by_type.keys().collect::<Vec<_>>(),
        vec!["hello"]
    );
}

/// `queue_name` samples the runs of one queue. The SQLite twin is
/// `the_queue_name_filter_samples_one_queue` in `replay_canary_parity.rs`.
#[tokio::test]
async fn the_queue_name_filter_samples_one_queue() {
    use autumn_harvest::schema::harvest_workflow_executions;

    let (pool, _db) = make_pool().await;
    let codecs = PayloadCodecs::default();
    seed_running(&pool, "hello", &[started(json!("hi"))], &codecs, 0).await;
    let billing = seed_running(&pool, "hello", &[started(json!("hi"))], &codecs, 0).await;
    let mut conn = pool
        .pool_for(pool.default_shard())
        .get()
        .await
        .expect("connection");
    diesel::update(harvest_workflow_executions::table.find(billing.as_uuid()))
        .set(harvest_workflow_executions::queue_name.eq("billing".to_string()))
        .execute(&mut conn)
        .await
        .expect("move the run to billing");
    drop(conn);

    let replayer = WorkflowReplayer::new().register_fn("hello", hello_workflow);
    for (queue, sampled) in [("default", 1), ("billing", 1), ("email", 0)] {
        let report = replayer
            .run_canary(
                &pool,
                ReplayCanaryOptions {
                    queue_name: Some(queue.to_string()),
                    ..Default::default()
                },
            )
            .await
            .expect("canary run");
        assert_eq!(report.sampled, sampled, "{queue}: {report:?}");
    }
}

/// The canary samples no run of a skipped name with no handler, such as a
/// classic DAG. Such a run used to fail the verdict as not registered.
#[tokio::test]
async fn a_skipped_classic_dag_run_is_not_sampled() {
    let (pool, _db) = make_pool().await;
    let codecs = PayloadCodecs::default();
    seed_running(&pool, "classic_dag", &[started(json!("hi"))], &codecs, 0).await;
    seed_running(&pool, "hello", &[started(json!("hi"))], &codecs, 0).await;

    let replayer = WorkflowReplayer::new()
        .register_fn("hello", hello_workflow)
        .skip_canary_workflows(["classic_dag".to_string()]);
    let report = replayer
        .run_canary(&pool, ReplayCanaryOptions::default())
        .await
        .expect("canary run");

    assert_eq!(report.verdict, CanaryVerdict::Pass, "{report:?}");
    assert_eq!(report.sampled, 1);
    assert!(!report.summary_by_type.contains_key("classic_dag"));
}

/// A skipped name that has a handler is still sampled.
#[tokio::test]
async fn a_skipped_name_with_a_handler_is_sampled() {
    let (pool, _db) = make_pool().await;
    seed_running(
        &pool,
        "hello",
        &[started(json!("hi"))],
        &PayloadCodecs::default(),
        0,
    )
    .await;

    let replayer = WorkflowReplayer::new()
        .register_fn("hello", hello_workflow)
        .skip_canary_workflows(["hello".to_string()]);
    let report = replayer
        .run_canary(&pool, ReplayCanaryOptions::default())
        .await
        .expect("canary run");

    assert_eq!(report.sampled, 1, "{report:?}");
}
