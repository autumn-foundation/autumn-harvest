#![cfg(feature = "db")]
//! The transactions that send `BEGIN` with their first reads.
//!
//! These tests prove four things. The start and the end of an activity cost
//! three round trips each. An attempt that must not write leaves every row
//! unchanged, although its writes can be on the server already. A failed
//! `BEGIN` commits nothing. A dropped pipeline breaks its connection, so the
//! pool drops it.

use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use autumn_harvest::event::WorkflowEvent;
use autumn_harvest::models::{NewWorkflowExecution, TaskQueueItem};
use autumn_harvest::payload_codec::PayloadCodecs;
use autumn_harvest::prelude::*;
use autumn_harvest::queue::{self, EnqueueParams, TaskType};
use autumn_harvest::schema::harvest_workflow_executions;
use autumn_harvest::store;
use autumn_harvest::tx_pipeline::{TxStart, discard, finish};
use autumn_harvest::types::{ActivityExecId, ExecutionId};
use autumn_harvest::worker::{
    DbPool, Worker, WorkerRuntimeConfig, append_activity_started_for_test,
    finalize_activity_completion, finalize_activity_failure,
};
use diesel::prelude::*;
use diesel_async::pooled_connection::AsyncDieselConnectionManager;
use diesel_async::{
    AnsiTransactionManager, AsyncConnection, AsyncPgConnection, RunQueryDsl, SimpleAsyncConnection,
    TransactionManager,
};
use jiff::Timestamp;
use testcontainers::ContainerAsync;
use testcontainers_modules::postgres::Postgres;
use testcontainers_modules::testcontainers::ImageExt;
use testcontainers_modules::testcontainers::runners::AsyncRunner;
use tokio::io::{AsyncReadExt as _, AsyncWriteExt as _};
use tokio::net::{TcpListener, TcpStream};
use uuid::Uuid;

use crate::throwaway_db::ThrowawayDb;

const ACTIVITY: &str = "round_trip_activity";
const WORKER: &str = "round-trip-worker";

/// A migrated database of this test alone.
struct Db {
    url: String,
    _throwaway: Option<ThrowawayDb>,
    _container: Option<ContainerAsync<Postgres>>,
}

async fn database() -> Db {
    if let Some(throwaway) = ThrowawayDb::create("round_trip_t").await {
        return Db {
            url: throwaway.url(),
            _throwaway: Some(throwaway),
            _container: None,
        };
    }
    let container = Postgres::default()
        .with_tag("16")
        .start()
        .await
        .expect("start the Postgres container");
    let host = container.get_host().await.expect("container host");
    let port = container
        .get_host_port_ipv4(5432)
        .await
        .expect("container port");
    let url = format!("postgres://postgres:postgres@{host}:{port}/postgres");
    let mut conn = connect(&url).await;
    conn.batch_execute(&autumn_harvest::test_init_sql())
        .await
        .expect("apply the migrations");
    Db {
        url,
        _throwaway: None,
        _container: Some(container),
    }
}

async fn connect(url: &str) -> AsyncPgConnection {
    AsyncPgConnection::establish(url)
        .await
        .expect("connect to the test database")
}

async fn insert_execution(conn: &mut AsyncPgConnection, queue: &str) -> ExecutionId {
    let exec_id = ExecutionId::new();
    diesel::insert_into(harvest_workflow_executions::table)
        .values(&NewWorkflowExecution {
            quota_key: None,
            continued_from_exec_id: None,
            first_exec_id: None,
            id: exec_id.as_uuid(),
            workflow_name: "round_trip_wf",
            workflow_id: &format!("wf-round-trip-{}", Uuid::new_v4()),
            run_id: Uuid::new_v4(),
            shard_id: 0,
            input: serde_json::json!({}).into(),
            memo: None,
            search_attrs: None,
            queue_name: queue,
            parent_id: None,
            parent_close_policy: None,
            assigned_build_id: None,
            execution_timeout: None,
            deadline_at: None,
            chain_execution_timeout: None,
            chain_deadline_at: None,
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
        })
        .execute(conn)
        .await
        .expect("insert execution");
    exec_id
}

/// A run with one parked workflow task and one scheduled activity.
struct Fixture {
    exec_id: ExecutionId,
    activity_id: ActivityExecId,
    workflow_task: Uuid,
    /// The activity task, claimed by [`WORKER`].
    task: TaskQueueItem,
}

async fn claim(conn: &mut AsyncPgConnection, queue: &str) -> TaskQueueItem {
    queue::claim_task(conn, &[queue.to_string()], WORKER, "", None, &[], &[])
        .await
        .expect("claim")
        .expect("a claimable task")
}

async fn fixture(conn: &mut AsyncPgConnection) -> Fixture {
    let queue = format!("round-trip-{}", Uuid::new_v4().simple());
    let exec_id = insert_execution(conn, &queue).await;
    let activity_id = ActivityExecId::new();
    store::append_events(
        conn,
        exec_id,
        &[
            WorkflowEvent::WorkflowStarted {
                input: serde_json::json!({}),
                timestamp: Timestamp::now(),
                last_completion_result: None,
                last_error: None,
                scheduled_time: None,
            },
            WorkflowEvent::ActivityScheduled {
                activity_id,
                name: ACTIVITY.to_string(),
                input: serde_json::json!({}),
                queue: queue.clone(),
                result_cap: None,
            },
        ],
        0,
    )
    .await
    .expect("seed the history");

    let mut params = EnqueueParams::new(&queue, TaskType::Workflow, serde_json::json!({}));
    params.workflow_exec_id = Some(exec_id.as_uuid());
    let workflow_task = queue::enqueue(conn, &params)
        .await
        .expect("enqueue the run");
    assert_eq!(claim(conn, &queue).await.id, workflow_task);
    queue::park_workflow_task(conn, workflow_task, None)
        .await
        .expect("park the run");

    let mut params = EnqueueParams::new(&queue, TaskType::Activity, serde_json::json!({}));
    params.workflow_exec_id = Some(exec_id.as_uuid());
    params.activity_name = Some(ACTIVITY.to_string());
    params.activity_id = Some(activity_id.as_uuid());
    params.max_attempts = 5;
    queue::enqueue(conn, &params)
        .await
        .expect("enqueue the activity");
    let task = claim(conn, &queue).await;
    Fixture {
        exec_id,
        activity_id,
        workflow_task,
        task,
    }
}

/// Everything that an attempt can change: each task row and each event.
async fn stored(conn: &mut AsyncPgConnection, exec_id: ExecutionId) -> Vec<String> {
    #[derive(diesel::QueryableByName)]
    struct Row {
        #[diesel(sql_type = diesel::sql_types::Text)]
        row: String,
    }
    diesel::sql_query(
        "SELECT to_jsonb(t)::text AS row FROM harvest_task_queue t WHERE workflow_exec_id = $1 \
         UNION ALL \
         SELECT to_jsonb(e)::text FROM harvest_events e WHERE workflow_exec_id = $1 \
         ORDER BY 1",
    )
    .bind::<diesel::sql_types::Uuid, _>(exec_id.as_uuid())
    .load::<Row>(conn)
    .await
    .expect("read the rows")
    .into_iter()
    .map(|r| r.row)
    .collect()
}

async fn task_state(conn: &mut AsyncPgConnection, task_id: Uuid) -> (String, Option<String>) {
    use autumn_harvest::schema::harvest_task_queue::dsl;
    dsl::harvest_task_queue
        .find(task_id)
        .select((dsl::state, dsl::worker_id))
        .first(conn)
        .await
        .expect("read the task")
}

async fn event_types(conn: &mut AsyncPgConnection, exec_id: ExecutionId) -> Vec<&'static str> {
    store::load_history(conn, exec_id)
        .await
        .expect("read the history")
        .events
        .iter()
        .map(WorkflowEvent::type_name)
        .collect()
}

fn no_open_transaction(conn: &mut AsyncPgConnection) -> bool {
    AnsiTransactionManager::transaction_manager_status_mut(conn)
        .transaction_depth()
        .expect("a working transaction manager")
        .is_none()
}

async fn start(conn: &mut AsyncPgConnection, fx: &Fixture) -> Option<ActivityExecId> {
    let codecs = PayloadCodecs::default();
    append_activity_started_for_test(conn, &fx.task, fx.exec_id, ACTIVITY, WORKER, &codecs)
        .await
        .expect("start the activity")
}

async fn complete(conn: &mut AsyncPgConnection, fx: &Fixture) {
    finalize_activity_completion(
        conn,
        &fx.task,
        fx.exec_id,
        fx.activity_id,
        serde_json::json!({"done": true}),
        None,
        &PayloadCodecs::default(),
    )
    .await
    .expect("complete the activity");
}

async fn fail(conn: &mut AsyncPgConnection, fx: &Fixture) {
    finalize_activity_failure(
        conn,
        &fx.task,
        fx.exec_id,
        fx.activity_id,
        "boom",
        &PayloadCodecs::default(),
    )
    .await
    .expect("fail the activity");
}

/// A TCP proxy that counts round trips.
///
/// It holds each reply for [`HOLD`]. Every message of one pipeline then
/// arrives before the first reply goes back. So a client message that follows
/// a reply starts a new round trip. It counts its first connection only. The
/// connections of a notify sender run beside it.
pub struct CountingProxy {
    pub url: String,
    round_trips: Arc<AtomicUsize>,
    transactions: Transactions,
}

/// Each ended transaction of every connection: its round trips, `COMMIT`
/// included, and all that the client sent in it.
type Transactions = Arc<Mutex<Vec<(usize, String)>>>;

/// It must be longer than the client needs to send one pipeline.
const HOLD: Duration = Duration::from_millis(40);

impl CountingProxy {
    pub async fn before(url: &str) -> Self {
        let (scheme, rest) = url.split_once("://").expect("a URL");
        let (login, rest) = rest.rsplit_once('@').expect("a login");
        let (server, database) = rest.split_once('/').expect("a database");
        let server = server.to_string();
        let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
        let port = listener.local_addr().expect("an address").port();
        let round_trips = Arc::new(AtomicUsize::new(0));
        let mut counter = Arc::clone(&round_trips);
        let transactions = Transactions::default();
        let log = Arc::clone(&transactions);
        tokio::spawn(async move {
            while let Ok((client, _)) = listener.accept().await {
                let server = TcpStream::connect(&server).await.expect("reach Postgres");
                pump(
                    client,
                    server,
                    std::mem::take(&mut counter),
                    Arc::clone(&log),
                );
            }
        });
        Self {
            url: format!("{scheme}://{login}@127.0.0.1:{port}/{database}"),
            round_trips,
            transactions,
        }
    }

    /// The fewest round trips of a transaction that sent each of `texts`.
    ///
    /// The first runs of a statement also prepare it. So the fewest is the
    /// cost on a warm connection.
    fn fewest(&self, texts: &[&str]) -> Option<usize> {
        self.transactions
            .lock()
            .expect("the log")
            .iter()
            .filter(|(_, sent)| texts.iter().all(|text| sent.contains(text)))
            .map(|(trips, _)| *trips)
            .min()
    }

    /// The round trips of `work`.
    pub async fn count<T>(&self, work: impl Future<Output = T>) -> usize {
        self.round_trips.store(0, Ordering::SeqCst);
        work.await;
        self.round_trips.load(Ordering::SeqCst)
    }
}

fn pump(
    client: TcpStream,
    server: TcpStream,
    round_trips: Arc<AtomicUsize>,
    transactions: Transactions,
) {
    client.set_nodelay(true).expect("nodelay");
    server.set_nodelay(true).expect("nodelay");
    let (mut from_client, mut to_client) = client.into_split();
    let (mut from_server, mut to_server) = server.into_split();
    let replied = Arc::new(AtomicBool::new(true));
    let seen = Arc::clone(&replied);
    tokio::spawn(async move {
        let mut buffer = vec![0; 1 << 16];
        let mut open: Option<(usize, String)> = None;
        while let Ok(n @ 1..) = from_client.read(&mut buffer).await {
            let new_trip = seen.swap(false, Ordering::SeqCst);
            if new_trip {
                round_trips.fetch_add(1, Ordering::SeqCst);
            }
            let sent = String::from_utf8_lossy(&buffer[..n]);
            if sent.contains("BEGIN\0") {
                open = Some((0, String::new()));
            }
            if let Some((trips, text)) = &mut open {
                *trips += usize::from(new_trip);
                text.push_str(&sent);
            }
            if sent.contains("COMMIT\0") || sent.contains("ROLLBACK\0") {
                transactions.lock().expect("the log").extend(open.take());
            }
            if to_server.write_all(&buffer[..n]).await.is_err() {
                break;
            }
        }
    });
    tokio::spawn(async move {
        let mut buffer = vec![0; 1 << 16];
        while let Ok(n @ 1..) = from_server.read(&mut buffer).await {
            // The hold lets the replies of one pipeline go back as one.
            tokio::time::sleep(HOLD).await;
            replied.store(true, Ordering::SeqCst);
            if to_client.write_all(&buffer[..n]).await.is_err() {
                break;
            }
        }
    });
}

/// The budget of each activity transaction on a warm connection: the reads
/// with `BEGIN`, the writes, `COMMIT`.
#[tokio::test]
async fn an_activity_transaction_takes_three_round_trips() {
    let db = database().await;
    let mut admin = connect(&db.url).await;
    let proxy = CountingProxy::before(&db.url).await;
    let mut conn = connect(&proxy.url).await;
    // A worker registers its pool, so its commits send no wake themselves.
    let manager = AsyncDieselConnectionManager::<AsyncPgConnection>::new(&proxy.url);
    let pool: DbPool = deadpool::managed::Pool::builder(manager)
        .max_size(2)
        .build()
        .expect("build the pool");
    let sink = autumn_harvest::notify::register_pool(&pool);
    assert!(sink.wait_ready(Duration::from_secs(30)).await);

    // The first pass prepares the statements.
    let (cold, colder) = (fixture(&mut admin).await, fixture(&mut admin).await);
    assert!(start(&mut conn, &cold).await.is_some());
    complete(&mut conn, &cold).await;
    assert!(start(&mut conn, &colder).await.is_some());
    fail(&mut conn, &colder).await;

    let done = fixture(&mut admin).await;
    assert_eq!(proxy.count(start(&mut conn, &done)).await, 3);
    assert_eq!(proxy.count(complete(&mut conn, &done)).await, 3);
    let failed = fixture(&mut admin).await;
    assert_eq!(proxy.count(start(&mut conn, &failed)).await, 3);
    assert_eq!(proxy.count(fail(&mut conn, &failed)).await, 3);
}

/// A cold connection prepares inside the pipeline. The result is the same as
/// on a warm one, and as on one that prepared only a part of the statements.
#[tokio::test]
async fn an_activity_ends_the_same_way_on_a_cold_and_on_a_warm_connection() {
    let db = database().await;
    let mut admin = connect(&db.url).await;
    let mut conn = connect(&db.url).await;
    for pass in 0..4 {
        let fx = fixture(&mut admin).await;
        assert_eq!(start(&mut conn, &fx).await, Some(fx.activity_id));
        // Each other pass ends on a connection that never ran a start.
        if pass % 2 == 1 {
            conn = connect(&db.url).await;
        }
        let (end, state) = if pass < 2 {
            complete(&mut conn, &fx).await;
            ("ActivityCompleted", "COMPLETED")
        } else {
            fail(&mut conn, &fx).await;
            ("ActivityFailed", "FAILED")
        };
        assert_eq!(
            event_types(&mut admin, fx.exec_id).await,
            [
                "WorkflowStarted",
                "ActivityScheduled",
                "ActivityStarted",
                end
            ]
        );
        assert_eq!(task_state(&mut admin, fx.task.id).await.0, state);
        assert_eq!(
            task_state(&mut admin, fx.workflow_task).await,
            ("PENDING".to_string(), None),
            "the end of the activity wakes the run"
        );
        assert!(no_open_transaction(&mut conn));
    }
}

/// An activity that has its terminal event already must not start or end
/// again. The attempt still owns its row here.
#[tokio::test]
async fn a_settled_activity_leaves_every_row_unchanged() {
    let db = database().await;
    let mut admin = connect(&db.url).await;
    let mut conn = connect(&db.url).await;
    for _ in 0..2 {
        let fx = fixture(&mut admin).await;
        store::append_events(
            &mut admin,
            fx.exec_id,
            &[WorkflowEvent::ActivityCompleted {
                activity_id: fx.activity_id,
                output: serde_json::json!("first"),
            }],
            2,
        )
        .await
        .expect("settle the activity");
        let before = stored(&mut admin, fx.exec_id).await;

        assert_eq!(start(&mut conn, &fx).await, None);
        complete(&mut conn, &fx).await;
        fail(&mut conn, &fx).await;

        assert_eq!(stored(&mut admin, fx.exec_id).await, before);
        assert!(no_open_transaction(&mut conn));
    }
}

/// The claim check, the event and the wake are in one pipeline. A lost claim
/// must roll all of them back.
#[tokio::test]
async fn a_lost_claim_leaves_every_row_unchanged() {
    let db = database().await;
    let mut admin = connect(&db.url).await;
    let mut conn = connect(&db.url).await;
    for _ in 0..2 {
        let fx = fixture(&mut admin).await;
        diesel::sql_query(
            "UPDATE harvest_task_queue SET worker_id = 'peer', attempt = attempt + 1 WHERE id = $1",
        )
        .bind::<diesel::sql_types::Uuid, _>(fx.task.id)
        .execute(&mut admin)
        .await
        .expect("move the claim");
        let before = stored(&mut admin, fx.exec_id).await;

        assert_eq!(start(&mut conn, &fx).await, None);
        complete(&mut conn, &fx).await;
        fail(&mut conn, &fx).await;

        assert_eq!(stored(&mut admin, fx.exec_id).await, before);
        assert!(no_open_transaction(&mut conn));
    }
}

/// The already-due read of the wake sees the row that the re-pend of the same
/// pipeline woke. A second wake finds nothing to re-pend and still works.
#[tokio::test]
async fn a_wake_repends_a_parked_run_once() {
    let db = database().await;
    let mut conn = connect(&db.url).await;
    for _ in 0..2 {
        let fx = fixture(&mut conn).await;
        queue::wake_workflow_task(&mut conn, fx.exec_id)
            .await
            .expect("wake");
        let woken = stored(&mut conn, fx.exec_id).await;
        assert_eq!(
            task_state(&mut conn, fx.workflow_task).await,
            ("PENDING".to_string(), None)
        );
        queue::wake_workflow_task(&mut conn, fx.exec_id)
            .await
            .expect("wake again");
        assert_eq!(stored(&mut conn, fx.exec_id).await, woken);
    }
}

async fn probe_table(conn: &mut AsyncPgConnection) {
    conn.batch_execute("CREATE TABLE IF NOT EXISTS tx_probe (n int)")
        .await
        .expect("create the probe table");
}

async fn probe_rows(conn: &mut AsyncPgConnection) -> i64 {
    diesel::dsl::sql::<diesel::sql_types::BigInt>("SELECT COUNT(*) FROM tx_probe")
        .get_result(conn)
        .await
        .expect("count the probe rows")
}

async fn insert_probe(conn: &mut AsyncPgConnection) {
    conn.batch_execute("INSERT INTO tx_probe VALUES (1)")
        .await
        .expect("insert a probe row");
}

/// Open a transaction with one read in the pipeline of its `BEGIN`.
async fn open(conn: &mut AsyncPgConnection) {
    let begin = TxStart::open(conn).expect("open");
    let shared: &AsyncPgConnection = conn;
    let mut reader = shared;
    let (reply, one) = futures::future::join(
        begin.send(shared),
        diesel::select(diesel::dsl::sql::<diesel::sql_types::Integer>("1"))
            .get_result::<i32>(&mut reader),
    )
    .await;
    begin.check(conn, reply).await.expect("BEGIN");
    assert_eq!(one.expect("the read"), 1);
}

#[tokio::test]
async fn a_transaction_commits_on_ok_and_rolls_back_on_an_error_or_a_discard() {
    let db = database().await;
    let mut admin = connect(&db.url).await;
    let mut conn = connect(&db.url).await;
    probe_table(&mut admin).await;

    open(&mut conn).await;
    insert_probe(&mut conn).await;
    discard(&mut conn).await.expect("discard");
    assert_eq!(probe_rows(&mut admin).await, 0);

    open(&mut conn).await;
    insert_probe(&mut conn).await;
    let error = autumn_harvest::HarvestError::Config("stop".into());
    let ended = finish::<()>(&mut conn, Err(error)).await;
    assert!(matches!(ended, Err(autumn_harvest::HarvestError::Config(m)) if m == "stop"));
    assert_eq!(probe_rows(&mut admin).await, 0);

    open(&mut conn).await;
    insert_probe(&mut conn).await;
    assert_eq!(finish(&mut conn, Ok(7)).await.expect("commit"), 7);
    assert_eq!(probe_rows(&mut admin).await, 1);
    assert!(no_open_transaction(&mut conn));
}

/// Inside a transaction, the start is a savepoint. A discard keeps the work
/// of the outer transaction.
#[tokio::test]
async fn a_nested_start_is_a_savepoint() {
    let db = database().await;
    let mut admin = connect(&db.url).await;
    let mut conn = connect(&db.url).await;
    probe_table(&mut admin).await;

    open(&mut conn).await;
    insert_probe(&mut conn).await;
    open(&mut conn).await;
    insert_probe(&mut conn).await;
    discard(&mut conn).await.expect("discard the savepoint");
    open(&mut conn).await;
    insert_probe(&mut conn).await;
    finish(&mut conn, Ok(()))
        .await
        .expect("release the savepoint");
    assert_eq!(probe_rows(&mut admin).await, 0, "the outer one is open");
    finish(&mut conn, Ok(())).await.expect("commit");
    assert_eq!(probe_rows(&mut admin).await, 2);
}

/// A `BEGIN` can fail while its session lives. The statements after it then
/// run in autocommit. The check reports the error of the `BEGIN`, and the
/// connection works again.
#[tokio::test]
async fn a_failed_begin_is_reported_and_leaves_a_working_connection() {
    let db = database().await;
    let mut conn = connect(&db.url).await;
    let begin = TxStart::open_with_sql_for_test(&mut conn, "SELECT 1/0").expect("open");
    let reply = begin.send(&conn).await;
    let error = begin.check(&mut conn, reply).await.expect_err("no BEGIN");
    assert!(error.to_string().contains("division by zero"), "{error}");
    assert!(no_open_transaction(&mut conn));

    probe_table(&mut conn).await;
    open(&mut conn).await;
    insert_probe(&mut conn).await;
    finish(&mut conn, Ok(())).await.expect("commit");
    assert_eq!(probe_rows(&mut conn).await, 1);
}

/// A `SAVEPOINT` can fail too. The names of savepoints repeat, so a rollback
/// would then find an older one and revive the failed outer transaction. The
/// check must leave that transaction failed, as `conn.transaction` does.
#[tokio::test]
async fn a_failed_savepoint_does_not_revive_the_outer_transaction() {
    let db = database().await;
    let mut conn = connect(&db.url).await;
    probe_table(&mut conn).await;
    open(&mut conn).await;
    // The first savepoint leaves its name behind.
    open(&mut conn).await;
    discard(&mut conn).await.expect("roll back the savepoint");
    insert_probe(&mut conn).await;

    let begin = TxStart::open_with_sql_for_test(&mut conn, "SELECT 1/0").expect("open");
    let reply = begin.send(&conn).await;
    let error = begin
        .check(&mut conn, reply)
        .await
        .expect_err("no savepoint");
    assert!(error.to_string().contains("division by zero"), "{error}");

    let late = conn.batch_execute("SELECT 1").await;
    assert!(late.is_err(), "the outer transaction must stay failed");
    discard(&mut conn).await.expect("roll back");
    assert!(no_open_transaction(&mut conn));
    assert_eq!(probe_rows(&mut conn).await, 0);
}

/// A future that is dropped in the pipeline leaves the depth open. The pool
/// check then sees a broken manager and drops the connection.
#[tokio::test]
async fn a_dropped_pipeline_breaks_the_connection() {
    let db = database().await;
    let mut conn = connect(&db.url).await;
    assert!(!AnsiTransactionManager::is_broken_transaction_manager(
        &mut conn
    ));
    {
        let begin = TxStart::open(&mut conn).expect("open");
        let mut sending = Box::pin(begin.send(&conn));
        assert!(futures::poll!(sending.as_mut()).is_pending());
    }
    assert!(AnsiTransactionManager::is_broken_transaction_manager(
        &mut conn
    ));
}

/// Runs two activities side by side, then completes.
#[workflow]
async fn round_trip_pair_wf(ctx: &WorkflowContext, queue: String) -> Result<(), String> {
    let one = ctx.execute_activity_raw("round_trip_noop", serde_json::Value::Null, &queue);
    let two = ctx.execute_activity_raw("round_trip_noop", serde_json::Value::Null, &queue);
    let (one, two) = futures::join!(one, two);
    one.and(two).map(|_| ()).map_err(|e| e.to_string())
}

#[activity]
#[allow(clippy::unused_async)] // The macro needs an async function.
async fn round_trip_noop(_ctx: &ActivityContext) -> Result<(), String> {
    Ok(())
}

/// Adds up the `tasks` phase of each decision persist.
#[derive(Default)]
struct TasksPhase(Mutex<f64>);

impl autumn_harvest::telemetry::MetricsRecorder for TasksPhase {
    fn record_persist_phase(
        &self,
        phase: autumn_harvest::telemetry::PersistPhase,
        _shard: u16,
        seconds: f64,
    ) {
        if phase == autumn_harvest::telemetry::PersistPhase::Tasks {
            *self.0.lock().expect("the sum") += seconds;
        }
    }
}

/// The connections of the worker pool in the budget test.
const POOL: usize = 4;

/// The most runs of the budget test.
const MAX_RUNS: usize = 20;

/// The transactions with a budget, by the event that each one appends. The
/// text holds the event bytes, not a filter that names the event type.
const BUDGETED: [&str; 4] = [
    "\"type\":\"ActivityScheduled\"",
    "\"type\":\"ActivityStarted\"",
    "\"type\":\"ActivityCompleted\"",
    "\"type\":\"WorkflowCompleted\"",
];

/// The budget of each transaction of a plain run, on a real worker.
///
/// A cold connection also pays a round trip for each statement that it
/// prepares. The pool picks the connection of each transaction. So the test
/// makes more runs than the pool has connections, and one of them must reach
/// a warm connection. It stops when each transaction met its budget. A
/// transaction that lost its pipeline never does, so [`MAX_RUNS`] ends it.
///
/// With the eager start, the decision transaction also carries the start
/// event. It still takes three round trips.
#[tokio::test]
async fn each_transaction_of_a_plain_run_takes_three_round_trips() {
    for eager in [true, false] {
        a_plain_run_takes_three_round_trips(eager).await;
    }
}

async fn a_plain_run_takes_three_round_trips(eager: bool) {
    let db = database().await;
    let mut admin = connect(&db.url).await;
    let proxy = CountingProxy::before(&db.url).await;
    let manager = AsyncDieselConnectionManager::<AsyncPgConnection>::new(&proxy.url);
    let pool: DbPool = deadpool::managed::Pool::builder(manager)
        .max_size(POOL)
        .build()
        .expect("build the pool");
    let queue = format!("round-trip-{}", Uuid::new_v4().simple());
    let phase = Arc::new(TasksPhase::default());
    let built = HarvestBuilder::new()
        .workflows(workflows![round_trip_pair_wf])
        .activities(activities![round_trip_noop])
        .telemetry(autumn_harvest::telemetry::TelemetryConfig {
            service_name: Arc::from("round_trip_tests"),
            propagator: Arc::new(autumn_harvest::telemetry::NoOpPropagator),
            metrics: Arc::clone(&phase) as Arc<dyn autumn_harvest::telemetry::MetricsRecorder>,
        })
        .worker(
            WorkerConfig::default()
                .with_queues([queue.as_str()])
                .with_eager_activity_start(eager),
        )
        .build();
    let (registry, _dags, _schedules, config) = built.into_worker_parts();
    let mut config: WorkerRuntimeConfig = config.into();
    config.poll_interval = Duration::from_millis(100);
    let worker = Arc::new(Worker::new(config, Arc::new(registry)).expect("build the worker"));
    let running = {
        let worker = Arc::clone(&worker);
        tokio::spawn(async move { worker.run(&pool).await })
    };

    for run in 1..=MAX_RUNS {
        let exec_id = start_pair(&mut admin, &queue).await;
        let deadline = tokio::time::Instant::now() + Duration::from_secs(60);
        while event_types(&mut admin, exec_id).await.last() != Some(&"WorkflowCompleted") {
            assert!(tokio::time::Instant::now() < deadline, "the run must end");
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
        if run > POOL
            && BUDGETED
                .iter()
                .all(|event| proxy.fewest(&[event]) == Some(3))
        {
            break;
        }
    }
    worker.shutdown();
    let _ = tokio::time::timeout(Duration::from_secs(30), running).await;

    for event in BUDGETED {
        assert_eq!(
            proxy.fewest(&[event]),
            Some(3),
            "{event}, eager start {eager}"
        );
    }
    assert!(
        *phase.0.lock().expect("the sum") > 0.0,
        "the pipeline must still time the `tasks` phase"
    );
}

async fn start_pair(conn: &mut AsyncPgConnection, queue: &str) -> ExecutionId {
    let exec_id = insert_execution(conn, queue).await;
    diesel::sql_query(
        "UPDATE harvest_workflow_executions SET workflow_name = 'round_trip_pair_wf' WHERE id = $1",
    )
    .bind::<diesel::sql_types::Uuid, _>(exec_id.as_uuid())
    .execute(conn)
    .await
    .expect("name the workflow");
    let input = serde_json::json!(queue);
    store::append_events(
        conn,
        exec_id,
        &[WorkflowEvent::WorkflowStarted {
            input: input.clone(),
            timestamp: Timestamp::now(),
            last_completion_result: None,
            last_error: None,
            scheduled_time: None,
        }],
        0,
    )
    .await
    .expect("seed the history");
    let mut params = EnqueueParams::new(queue, TaskType::Workflow, input);
    params.workflow_exec_id = Some(exec_id.as_uuid());
    queue::enqueue(conn, &params)
        .await
        .expect("enqueue the run");
    exec_id
}
