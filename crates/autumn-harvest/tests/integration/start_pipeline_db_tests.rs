#![cfg(feature = "db")]
//! The pipelined workflow start.
//!
//! A fresh start takes three round trips: the lock and the probe with `BEGIN`,
//! the three inserts, `COMMIT`. These tests prove that count. They also prove
//! that each start which cannot take the short form still gives the result of
//! the sequential form.
//!
//! `docs/performance-workflow-start-round-trips.md` holds the measurement.

use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

use autumn_harvest::admission_gate::{
    AdmissionGate, AdmissionGateCache, AdmissionGateId, GateMode, GateScope,
    set_global_admission_gate_cache,
};
use autumn_harvest::error::{HarvestError, HarvestResult};
use autumn_harvest::execution::{
    StartedWorkflowExecution, start_or_load_workflow_execution,
    start_or_load_workflow_execution_collect,
};
use autumn_harvest::telemetry::{MetricsRecorder, TraceContextCarrier};
use autumn_harvest::types::{WorkflowIdConflictPolicy, WorkflowIdReusePolicy};
use autumn_harvest::worker::DbPool;
use autumn_harvest::{ExecutionId, ShardId, StartWorkflowParams};
use diesel_async::pooled_connection::AsyncDieselConnectionManager;
use diesel_async::{
    AnsiTransactionManager, AsyncConnection, AsyncPgConnection, RunQueryDsl, SimpleAsyncConnection,
    TransactionManager,
};
use jiff::{SignedDuration, Timestamp};
use serde_json::json;
use uuid::Uuid;

use crate::round_trip_pipeline_db_tests::CountingProxy;
use crate::test_postgres::TestPg;

const WORKFLOW: &str = "start_pipeline_wf";
const QUEUE: &str = "start-pipeline";

async fn database() -> TestPg {
    TestPg::migrated("start_pipeline_t").await
}

fn new_id() -> ExecutionId {
    ExecutionId::new_for_shard(ShardId::new(0))
}

fn params(workflow_id: &str) -> StartWorkflowParams<'_> {
    StartWorkflowParams::new(WORKFLOW, workflow_id, new_id(), json!({"n": 1}), QUEUE)
}

async fn start(
    conn: &mut AsyncPgConnection,
    params: StartWorkflowParams<'_>,
) -> HarvestResult<StartedWorkflowExecution> {
    start_or_load_workflow_execution(conn, params, None).await
}

/// Runs `sql`, which returns one `bigint` named `n`.
async fn number(conn: &mut AsyncPgConnection, sql: &str) -> i64 {
    #[derive(diesel::QueryableByName)]
    struct Row {
        #[diesel(sql_type = diesel::sql_types::BigInt)]
        n: i64,
    }
    diesel::sql_query(sql)
        .get_result::<Row>(conn)
        .await
        .expect("count")
        .n
}

/// The rows of the database: runs, events and tasks.
async fn rows(conn: &mut AsyncPgConnection) -> (i64, i64, i64) {
    (
        number(
            conn,
            "SELECT count(*) AS n FROM harvest_workflow_executions",
        )
        .await,
        number(conn, "SELECT count(*) AS n FROM harvest_events").await,
        number(conn, "SELECT count(*) AS n FROM harvest_task_queue").await,
    )
}

fn no_open_transaction(conn: &mut AsyncPgConnection) -> bool {
    AnsiTransactionManager::transaction_manager_status_mut(conn)
        .transaction_depth()
        .expect("a working transaction manager")
        .is_none()
}

/// A connection through a counting proxy, and a ready wake sender. A start
/// then sends no wake itself, as in a process with a registered pool.
async fn counted(db: &TestPg) -> (CountingProxy, AsyncPgConnection, DbPool) {
    let proxy = CountingProxy::before(db.url()).await;
    let conn = AsyncPgConnection::establish(&proxy.url)
        .await
        .expect("connect through the proxy");
    let manager = AsyncDieselConnectionManager::<AsyncPgConnection>::new(&proxy.url);
    let pool: DbPool = deadpool::managed::Pool::builder(manager)
        .max_size(2)
        .build()
        .expect("build the pool");
    let sink = autumn_harvest::notify::register_pool(&pool);
    assert!(sink.wait_ready(Duration::from_secs(30)).await);
    (proxy, conn, pool)
}

/// Each option set of a start. They share one text for each insert, so the
/// first one prepares it for all.
fn option_sets(workflow_id: &str) -> Vec<StartWorkflowParams<'_>> {
    vec![
        params(workflow_id),
        StartWorkflowParams {
            memo: Some(json!({"team": "a"})),
            search_attrs: Some(json!({"region": "eu"})),
            trace_context: Some(TraceContextCarrier {
                traceparent: Some("00-0-0-00".to_string()),
                ..TraceContextCarrier::default()
            }),
            execution_timeout: Some(SignedDuration::from_secs(60)),
            sla: Some(SignedDuration::from_secs(30)),
            owner: Some("team-a"),
            severity: Some("high"),
            tenant: Some("t1"),
            started_by: Some("someone"),
            ..params(workflow_id)
        },
        StartWorkflowParams {
            concurrency_key: Some("k".to_string()),
            concurrency_limit: Some(3),
            fairness_key: Some("f".to_string()),
            delay: Some(SignedDuration::from_secs(60)),
            max_workflow_input_bytes: 1024,
            schedule_id: Some(Uuid::new_v4()),
            ..params(workflow_id)
        },
        StartWorkflowParams {
            reuse_policy: WorkflowIdReusePolicy::RejectDuplicate,
            ..params(workflow_id)
        },
        StartWorkflowParams {
            reuse_policy: WorkflowIdReusePolicy::AllowDuplicateFailedOnly,
            ..params(workflow_id)
        },
    ]
}

/// The budget of a fresh start on a warm connection: the lock and the probe
/// with `BEGIN`, the three inserts, `COMMIT`.
#[tokio::test]
async fn a_fresh_start_takes_three_round_trips() {
    let db = database().await;
    let (proxy, mut conn, _pool) = counted(&db).await;
    // The first starts prepare the statements.
    for id in ["warm-1", "warm-2"] {
        start(&mut conn, params(id)).await.expect("warm start");
    }

    let sets = option_sets("").len();
    for set in 0..sets {
        for gate in [None, Some(GateMode::Check)] {
            let id = Uuid::new_v4().to_string();
            let params = option_sets(&id).swap_remove(set);
            let trips = proxy
                .count(async {
                    let started = start_or_load_workflow_execution(&mut conn, params, gate)
                        .await
                        .expect("start");
                    assert!(started.created);
                })
                .await;
            assert_eq!(trips, 3, "option set {set}, gate {gate:?}");
        }
    }
    assert!(no_open_transaction(&mut conn));
}

/// A start that attaches sends the insert that conflicts, the lookup and
/// `COMMIT` one by one. The lookup is not cached, so it takes two trips.
#[tokio::test]
async fn an_attach_takes_five_round_trips() {
    let db = database().await;
    let (proxy, mut conn, _pool) = counted(&db).await;
    let first = start(&mut conn, params("one")).await.expect("start");
    start(&mut conn, params("one")).await.expect("warm attach");
    let trips = proxy
        .count(async {
            let again = start(&mut conn, params("one")).await.expect("attach");
            assert_eq!((again.exec_id, again.created), (first.exec_id, false));
        })
        .await;
    assert_eq!(trips, 5);
}

/// A start writes one run, one event and one task, on a cold and on a warm
/// connection.
#[tokio::test]
async fn a_start_writes_its_three_rows_on_a_cold_and_on_a_warm_connection() {
    let db = database().await;
    let mut admin = db.connect().await;
    let mut conn = db.connect().await;
    for pass in 1..=4 {
        let id = Uuid::new_v4().to_string();
        let started = start(&mut conn, params(&id)).await.expect("start");
        assert_eq!(started.workflow_id, id);
        assert_eq!(started.state, "RUNNING");
        assert!(started.created);
        assert_eq!(rows(&mut admin).await, (pass, pass, pass));
        let linked = format!(
            "SELECT count(*) AS n FROM harvest_workflow_executions e \
             JOIN harvest_events v ON v.workflow_exec_id = e.id AND v.event_id = 0 \
               AND v.event_type = 'WorkflowStarted' AND v.event_data->'data'->'input' = e.input \
             JOIN harvest_task_queue t ON t.workflow_exec_id = e.id AND t.state = 'PENDING' \
               AND t.input = e.input \
             WHERE e.id = '{}'",
            started.exec_id.as_uuid()
        );
        assert_eq!(number(&mut admin, &linked).await, 1);
        assert!(no_open_transaction(&mut conn));
        if pass % 2 == 0 {
            conn = db.connect().await;
        }
    }
}

/// `NULL` for each absent option gives each insert one text. So a connection
/// keeps one prepared statement for the run and one for the task.
#[tokio::test]
async fn every_option_set_shares_one_prepared_insert() {
    let db = database().await;
    let mut conn = db.connect().await;
    let ids: Vec<String> = (0..option_sets("").len())
        .map(|_| Uuid::new_v4().to_string())
        .collect();
    for (set, id) in ids.iter().enumerate() {
        start(&mut conn, option_sets(id).swap_remove(set))
            .await
            .expect("start");
    }
    for table in ["harvest_workflow_executions", "harvest_task_queue"] {
        let sql = format!(
            "SELECT count(*) AS n FROM pg_prepared_statements \
             WHERE statement LIKE 'INSERT INTO \"{table}\"%'"
        );
        assert_eq!(number(&mut conn, &sql).await, 1, "{table}");
    }
}

/// How a start resolves against a prior run.
#[derive(Debug, Clone, Copy, PartialEq)]
enum End {
    Attached,
    Refused,
    Fresh,
}

/// The reuse policy, the conflict policy, the state of the prior run and the
/// result. `SEAL` is a reconciled `MIGRATED` run.
const POLICY_CASES: &[(WorkflowIdReusePolicy, WorkflowIdConflictPolicy, &str, End)] = {
    use WorkflowIdConflictPolicy as Conflict;
    use WorkflowIdReusePolicy as Reuse;
    &[
        (
            Reuse::AllowDuplicate,
            Conflict::Unspecified,
            "RUNNING",
            End::Attached,
        ),
        (
            Reuse::AllowDuplicate,
            Conflict::Fail,
            "RUNNING",
            End::Refused,
        ),
        (
            Reuse::AllowDuplicate,
            Conflict::TerminateExisting,
            "RUNNING",
            End::Fresh,
        ),
        (
            Reuse::AllowDuplicate,
            Conflict::Unspecified,
            "COMPLETED",
            End::Attached,
        ),
        (
            Reuse::RejectDuplicate,
            Conflict::Unspecified,
            "RUNNING",
            End::Refused,
        ),
        (
            Reuse::RejectDuplicate,
            Conflict::Unspecified,
            "COMPLETED",
            End::Refused,
        ),
        (
            Reuse::RejectDuplicate,
            Conflict::Unspecified,
            "SEAL",
            End::Refused,
        ),
        (
            Reuse::RejectDuplicate,
            Conflict::Unspecified,
            "TERMINATED",
            End::Fresh,
        ),
        (
            Reuse::AllowDuplicateFailedOnly,
            Conflict::Unspecified,
            "COMPLETED",
            End::Attached,
        ),
        (
            Reuse::AllowDuplicateFailedOnly,
            Conflict::Unspecified,
            "FAILED",
            End::Fresh,
        ),
        (
            Reuse::AllowDuplicateFailedOnly,
            Conflict::Unspecified,
            "SEAL",
            End::Attached,
        ),
        (
            Reuse::TerminateIfRunning,
            Conflict::Unspecified,
            "RUNNING",
            End::Fresh,
        ),
        (
            Reuse::TerminateIfRunning,
            Conflict::Unspecified,
            "COMPLETED",
            End::Fresh,
        ),
        // An observed seal frees the key of a plain duplicate start.
        (
            Reuse::AllowDuplicate,
            Conflict::Unspecified,
            "SEAL",
            End::Fresh,
        ),
        (
            Reuse::AllowDuplicate,
            Conflict::Unspecified,
            "CONTINUED_AS_NEW",
            End::Fresh,
        ),
    ]
};

/// Move a run to `state` with no engine code.
async fn set_state(conn: &mut AsyncPgConnection, run: ExecutionId, state: &str) {
    let set = match state {
        "SEAL" => "state = 'MIGRATED', migrated_to_shard = 1, migrated_at = now(), \
             migrated_run_terminal_at = now(), \
             migrated_run_terminal_state = 'COMPLETED'"
            .to_string(),
        state => format!("state = '{state}'"),
    };
    conn.batch_execute(&format!(
        "UPDATE harvest_workflow_executions SET {set} WHERE id = '{}'",
        run.as_uuid()
    ))
    .await
    .expect("set the prior state");
}

/// The reuse and conflict policies against a prior run.
///
/// A run that holds the key, or a seal that the policy reads, takes the
/// sequential form. Every other prior run leaves the key free, so the start
/// takes the pipelined form.
#[tokio::test]
async fn a_prior_run_resolves_by_policy() {
    let db = database().await;
    let mut conn = db.connect().await;
    for &(reuse, conflict, prior, want) in POLICY_CASES {
        for gate in [None, Some(GateMode::Check)] {
            let case = format!("{reuse:?} {conflict:?} over {prior}, gate {gate:?}");
            let id = Uuid::new_v4().to_string();
            let first = start(&mut conn, params(&id)).await.expect("prior start");
            set_state(&mut conn, first.exec_id, prior).await;
            let before = rows(&mut conn).await;

            let request = StartWorkflowParams {
                reuse_policy: reuse,
                conflict_policy: conflict,
                ..params(&id)
            };
            let ended = start_or_load_workflow_execution(&mut conn, request, gate).await;
            let end = match &ended {
                Ok(run) if run.created => End::Fresh,
                Ok(run) => {
                    assert_eq!(run.exec_id, first.exec_id, "{case}");
                    End::Attached
                }
                Err(HarvestError::AlreadyExists { .. }) => End::Refused,
                Err(error) => panic!("{case}: {error}"),
            };
            assert_eq!(end, want, "{case}");
            let after = rows(&mut conn).await;
            let runs = i64::from(end == End::Fresh);
            assert_eq!(after.0 - before.0, runs, "{case}");
            assert_eq!(after.2 - before.2, runs, "{case}");
            assert!(no_open_transaction(&mut conn), "{case}");
        }
    }
}

/// A run that some writer inserted without the admission lock, and that is not
/// committed yet. A continue-as-new to another type is one such writer.
async fn uncommitted_run(conn: &mut AsyncPgConnection, workflow_id: &str) -> Uuid {
    let id = Uuid::new_v4();
    conn.batch_execute(&format!(
        "BEGIN; INSERT INTO harvest_workflow_executions \
           (id, workflow_name, workflow_id, run_id, shard_id, input, queue_name) \
         VALUES ('{id}', '{WORKFLOW}', '{workflow_id}', '{}', 0, '{{}}', '{QUEUE}')",
        Uuid::new_v4()
    ))
    .await
    .expect("insert the rival");
    id
}

/// Waits until a session of this database waits for a lock.
async fn wait_for_a_blocked_session(admin: &mut AsyncPgConnection) {
    let blocked = "SELECT count(*) AS n FROM pg_stat_activity \
                   WHERE datname = current_database() AND wait_event_type = 'Lock'";
    for _ in 0..400 {
        if number(admin, blocked).await > 0 {
            return;
        }
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
    panic!("no session waits for the rival");
}

/// The probe finds the key free, and a rival takes it before the insert. The
/// start then attaches to the rival and leaves nothing of its own.
#[tokio::test]
async fn a_rival_after_the_probe_wins_the_key() {
    for (reuse, refused) in [
        (WorkflowIdReusePolicy::AllowDuplicate, false),
        (WorkflowIdReusePolicy::RejectDuplicate, true),
    ] {
        let db = database().await;
        let mut admin = db.connect().await;
        let mut writer = db.connect().await;
        let mut conn = db.connect().await;
        let rival = uncommitted_run(&mut writer, "contested").await;

        let starting = tokio::spawn(async move {
            let request = StartWorkflowParams {
                reuse_policy: reuse,
                ..params("contested")
            };
            let ended = start(&mut conn, request).await;
            (ended, conn)
        });
        wait_for_a_blocked_session(&mut admin).await;
        writer.batch_execute("COMMIT").await.expect("commit");

        let (ended, mut conn) = starting.await.expect("join");
        match ended {
            Ok(run) if !refused => {
                assert_eq!((run.exec_id.as_uuid(), run.created), (rival, false));
            }
            Err(HarvestError::AlreadyExists {
                existing_exec_id, ..
            }) if refused => assert_eq!(existing_exec_id.as_uuid(), rival),
            other => panic!("{reuse:?}: {other:?}"),
        }
        assert_eq!(rows(&mut admin).await, (1, 0, 0), "only the rival");
        assert!(no_open_transaction(&mut conn));
        // The connection still starts a run.
        start(&mut conn, params("next")).await.expect("next start");
        assert_eq!(rows(&mut admin).await, (2, 1, 1));
    }
}

/// The rival rolls back, so the insert of the start goes in after its wait.
#[tokio::test]
async fn a_rival_that_rolls_back_leaves_the_key_to_the_start() {
    let db = database().await;
    let mut admin = db.connect().await;
    let mut writer = db.connect().await;
    let mut conn = db.connect().await;
    uncommitted_run(&mut writer, "contested").await;
    let starting = tokio::spawn(async move { start(&mut conn, params("contested")).await });
    wait_for_a_blocked_session(&mut admin).await;
    writer.batch_execute("ROLLBACK").await.expect("roll back");
    assert!(starting.await.expect("join").expect("start").created);
    assert_eq!(rows(&mut admin).await, (1, 1, 1));
}

/// An id that names a run already. The run insert returns no row, but the
/// foreign key lets the event and the task in. They must not commit.
#[tokio::test]
async fn a_start_never_writes_into_the_run_of_another_key() {
    let db = database().await;
    let mut admin = db.connect().await;
    let mut conn = db.connect().await;
    let taken = uncommitted_run(&mut admin, "owner").await;
    admin.batch_execute("COMMIT").await.expect("commit");

    let request = StartWorkflowParams {
        exec_id: ExecutionId::from_uuid(taken),
        ..params("intruder")
    };
    let error = start(&mut conn, request).await.expect_err("a taken id");
    assert!(matches!(error, HarvestError::NotFound(_)), "{error}");
    assert_eq!(rows(&mut admin).await, (1, 0, 0));
    assert!(no_open_transaction(&mut conn));
}

/// A start inside a caller's transaction ends with it. A start that fails
/// leaves the work of the caller alone.
#[tokio::test]
async fn a_nested_start_lives_and_dies_with_the_outer_transaction() {
    let db = database().await;
    let mut admin = db.connect().await;
    let mut conn = db.connect().await;

    let rolled_back = conn
        .transaction::<(), HarvestError, _>(async |conn| {
            assert!(start(conn, params("nested")).await?.created);
            Err(HarvestError::Config("stop".to_string()))
        })
        .await;
    assert!(rolled_back.is_err());
    assert_eq!(rows(&mut admin).await, (0, 0, 0));

    conn.transaction::<(), HarvestError, _>(async |conn| {
        assert!(start(conn, params("first")).await?.created);
        // Neither an attach, a refusal nor a taken id ends the transaction.
        assert!(!start(conn, params("first")).await?.created);
        let refused = StartWorkflowParams {
            reuse_policy: WorkflowIdReusePolicy::RejectDuplicate,
            ..params("first")
        };
        assert!(start(conn, refused).await.is_err());
        let late = StartWorkflowParams {
            start_at: Some(Timestamp::now() - SignedDuration::from_secs(60)),
            ..params("late")
        };
        assert!(start(conn, late).await.is_err());
        assert!(start(conn, params("second")).await?.created);
        Ok(())
    })
    .await
    .expect("commit");
    assert_eq!(rows(&mut admin).await, (2, 2, 2));
}

/// The checks of a fresh start apply to a free key only. A duplicate start
/// that breaks them still attaches.
#[tokio::test]
async fn a_refused_fresh_start_writes_nothing_and_a_duplicate_still_attaches() {
    type Refusal = fn(&HarvestError) -> bool;
    fn refused(id: &str, set: usize) -> (StartWorkflowParams<'_>, Refusal) {
        match set {
            0 => (
                StartWorkflowParams {
                    max_workflow_input_bytes: 4,
                    ..params(id)
                },
                |e| matches!(e, HarvestError::PayloadTooLarge { .. }),
            ),
            _ => (
                StartWorkflowParams {
                    start_at: Some(Timestamp::now() - SignedDuration::from_secs(60)),
                    ..params(id)
                },
                |e| matches!(e, HarvestError::Config(text) if text.contains("in the past")),
            ),
        }
    }
    let db = database().await;
    let mut conn = db.connect().await;
    start(&mut conn, params("taken")).await.expect("start");
    for set in 0..2 {
        let (request, is_refusal) = refused("free", set);
        let error = start(&mut conn, request).await.expect_err("refused");
        assert!(is_refusal(&error), "{error}");
        assert_eq!(rows(&mut conn).await, (1, 1, 1));
        let (request, _) = refused("taken", set);
        assert!(!start(&mut conn, request).await.expect("attach").created);
        assert!(no_open_transaction(&mut conn));
    }

    let debounced = start_or_load_workflow_execution_collect(
        &mut conn,
        params("free"),
        false,
        true,
        None,
        None,
    )
    .await;
    assert!(matches!(
        debounced,
        Err(HarvestError::DebounceFreshStart { .. })
    ));
    assert_eq!(rows(&mut conn).await, (1, 1, 1));
}

#[derive(Default)]
struct Blocks(AtomicUsize);

impl MetricsRecorder for Blocks {
    fn record_admission_blocked(&self, _scope_kind: &str, _reason_hash: &str) {
        self.0.fetch_add(1, Ordering::SeqCst);
    }
}

/// Clears the process-wide gate cache, also when the test panics.
struct ClearGate;

impl Drop for ClearGate {
    fn drop(&mut self) {
        set_global_admission_gate_cache(None);
    }
}

/// A closed gate refuses a fresh start once, and never an attach.
#[tokio::test]
async fn a_closed_gate_refuses_a_fresh_start_once_and_never_an_attach() {
    let db = database().await;
    let mut conn = db.connect().await;
    let queue = format!("gated-{}", Uuid::new_v4().simple());
    let gated = |id| StartWorkflowParams {
        queue_name: &queue,
        ..params(id)
    };
    start(&mut conn, gated("open")).await.expect("start");

    let cache = Arc::new(AdmissionGateCache::new());
    cache.refresh(vec![AdmissionGate {
        id: AdmissionGateId(Uuid::new_v4()),
        scope: GateScope::Queue(queue.clone()),
        reason: "drill".to_string(),
        message: None,
        created_by: "test".to_string(),
        created_at: Timestamp::now(),
        expires_at: None,
    }]);
    let _clear = ClearGate;
    set_global_admission_gate_cache(Some(cache));

    let blocks = Blocks::default();
    for (id, created) in [("fresh", None), ("open", Some(false))] {
        let ended = start_or_load_workflow_execution_collect(
            &mut conn,
            gated(id),
            false,
            false,
            Some(&blocks),
            Some(GateMode::Check),
        )
        .await;
        match (ended, created) {
            (Err(HarvestError::AdmissionBlocked { .. }), None) => {}
            (Ok((run, ..)), Some(created)) => assert_eq!(run.created, created),
            (other, _) => panic!("{id}: {:?}", other.map(|(run, ..)| run)),
        }
        assert!(no_open_transaction(&mut conn));
    }
    assert_eq!(blocks.0.load(Ordering::SeqCst), 1);
    assert_eq!(rows(&mut conn).await, (1, 1, 1));
}

/// Two starts of one free key meet at the admission lock. One creates the
/// run, and each other one attaches to it.
#[tokio::test]
async fn concurrent_starts_of_one_key_create_one_run() {
    let db = database().await;
    let mut admin = db.connect().await;
    let mut starts = Vec::new();
    for _ in 0..8 {
        let mut conn = db.connect().await;
        starts.push(tokio::spawn(async move {
            start(&mut conn, params("shared")).await.expect("start")
        }));
    }
    let mut created = 0;
    let mut ids = std::collections::HashSet::new();
    for start in starts {
        let run = start.await.expect("join");
        created += usize::from(run.created);
        ids.insert(run.exec_id);
    }
    assert_eq!((created, ids.len()), (1, 1));
    assert_eq!(rows(&mut admin).await, (1, 1, 1));
}
