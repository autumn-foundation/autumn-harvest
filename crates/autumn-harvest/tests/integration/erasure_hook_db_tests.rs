#![cfg(feature = "db")]
//! The erasure hooks (issue #3047).
//!
//! Each of the three erase entry points runs every registered hook for
//! each execution node, before it tombstones that node. The hook reads the
//! node through the connection of the erase transaction, so it still sees
//! the payloads. A failure text of a hook joins the failures of the
//! outcome, and the erasure goes on. A hook error fails the whole erasure,
//! and nothing is tombstoned.
//!
//! The hooks are process-wide. Each test therefore names only its own
//! executions in its hook, and a hook acts only on those.
//!
//! Execution: set `HARVEST_TEST_DATABASE_URL` to a migrated Postgres to run
//! against it directly. Otherwise a testcontainers Postgres starts with the
//! full migration bundle.

use std::collections::HashSet;
use std::sync::{Arc, Mutex};

use autumn_harvest::erase::{
    ErasureHook, HookFuture, erase_workflow_payloads, erase_workflow_payloads_all_residences,
    erase_workflow_payloads_with_pool, register_erasure_hook,
};
use autumn_harvest::error::HarvestError;
use autumn_harvest::shard::ShardedDbPool;
use autumn_harvest::types::ExecutionId;
use autumn_harvest::worker::DbPool;
use diesel::sql_types::{BigInt, Nullable, Uuid as SqlUuid};
use diesel_async::pooled_connection::AsyncDieselConnectionManager;
use diesel_async::{AsyncConnection, AsyncPgConnection, RunQueryDsl};
use testcontainers::ContainerAsync;
use testcontainers::ImageExt;
use testcontainers_modules::postgres::Postgres;
use testcontainers_modules::testcontainers::runners::AsyncRunner;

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

fn pool(url: &str) -> DbPool {
    let manager = AsyncDieselConnectionManager::<AsyncPgConnection>::new(url);
    deadpool::managed::Pool::builder(manager)
        .max_size(4)
        .build()
        .expect("pool")
}

#[derive(diesel::QueryableByName)]
struct CountRow {
    #[diesel(sql_type = BigInt)]
    n: i64,
}

/// Insert a terminal execution with one event that holds a payload.
/// Returns its id.
async fn insert_completed(
    conn: &mut AsyncPgConnection,
    parent: Option<ExecutionId>,
) -> ExecutionId {
    let exec = ExecutionId::new();
    diesel::sql_query(
        "INSERT INTO harvest_workflow_executions
            (id, workflow_name, workflow_id, shard_id, state, input, started_at, completed_at,
             parent_id)
         VALUES ($1, 'hooked_wf', 'hooked-' || $1::text, 0, 'COMPLETED', '{}'::jsonb,
                 NOW(), NOW(), $2)",
    )
    .bind::<SqlUuid, _>(exec.as_uuid())
    .bind::<Nullable<SqlUuid>, _>(parent.map(|parent| parent.as_uuid()))
    .execute(conn)
    .await
    .expect("insert execution");
    diesel::sql_query(
        "INSERT INTO harvest_events (workflow_exec_id, event_id, event_type, event_data)
         VALUES ($1, 0, 'WorkflowStarted',
                 '{\"type\":\"WorkflowStarted\",\"data\":{\"input\":{\"copy\":\"blob:1\"}}}'::jsonb)",
    )
    .bind::<SqlUuid, _>(exec.as_uuid())
    .execute(conn)
    .await
    .expect("insert event");
    exec
}

/// The number of tombstoned events of `exec`.
async fn tombstoned(conn: &mut AsyncPgConnection, exec: ExecutionId) -> i64 {
    diesel::sql_query(
        "SELECT COUNT(*) AS n FROM harvest_events
         WHERE workflow_exec_id = $1
           AND event_data -> 'data' -> 'input' ? '_harvest_erased'",
    )
    .bind::<SqlUuid, _>(exec.as_uuid())
    .get_result::<CountRow>(conn)
    .await
    .expect("count tombstoned")
    .n
}

/// What the hook does for one of its executions.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Act {
    /// Delete the copy.
    Delete,
    /// Report that the copy stays.
    Keep,
    /// Fail the erasure.
    Fail,
}

/// A hook that acts only on the executions that it names. It records each
/// execution that it saw with its payload still in place.
#[derive(Debug)]
struct Recorder {
    acts: Vec<(ExecutionId, Act)>,
    clean: Mutex<Vec<ExecutionId>>,
}

impl Recorder {
    fn new(acts: Vec<(ExecutionId, Act)>) -> Arc<Self> {
        Arc::new(Self {
            acts,
            clean: Mutex::new(Vec::new()),
        })
    }

    fn clean(&self) -> HashSet<ExecutionId> {
        self.clean.lock().unwrap().iter().copied().collect()
    }
}

impl ErasureHook for Recorder {
    fn before_scrub<'a>(
        &'a self,
        conn: &'a mut AsyncPgConnection,
        exec: ExecutionId,
    ) -> HookFuture<'a> {
        Box::pin(async move {
            let Some(act) = self
                .acts
                .iter()
                .find_map(|(named, act)| (*named == exec).then_some(*act))
            else {
                return Ok(Vec::new());
            };
            if tombstoned(conn, exec).await == 0 {
                self.clean.lock().unwrap().push(exec);
            }
            match act {
                Act::Delete => Ok(Vec::new()),
                Act::Keep => Ok(vec![format!("the copy of {exec} stays")]),
                Act::Fail => Err(HarvestError::Database("the hook read failed".to_owned())),
            }
        })
    }
}

/// Each entry point runs the hook for the root and its child, before the
/// tombstone. A failure text of the hook joins the outcome.
#[tokio::test]
async fn each_entry_point_runs_the_hook_before_the_tombstone() {
    let (url, _container) = setup_database().await;
    let mut conn = AsyncPgConnection::establish(&url).await.expect("connect");
    let pool = pool(&url);
    let sharded = ShardedDbPool::single(pool);
    for entry in 0..3 {
        let root = insert_completed(&mut conn, None).await;
        let child = insert_completed(&mut conn, Some(root)).await;
        let hook = Recorder::new(vec![(root, Act::Delete), (child, Act::Keep)]);
        let _handle = register_erasure_hook(Arc::clone(&hook) as Arc<dyn ErasureHook>);
        let outcome = match entry {
            0 => erase_workflow_payloads(&mut conn, root, "test").await,
            1 => erase_workflow_payloads_with_pool(&mut conn, root, "test", Some(&sharded)).await,
            _ => erase_workflow_payloads_all_residences(&sharded, root, "test").await,
        }
        .expect("the erasure succeeds");
        assert_eq!(
            hook.clean(),
            HashSet::from([root, child]),
            "entry {entry}: the hook saw each node before its tombstone"
        );
        assert_eq!(tombstoned(&mut conn, root).await, 1, "entry {entry}");
        assert_eq!(tombstoned(&mut conn, child).await, 1, "entry {entry}");
        let child_outcome = outcome
            .children
            .iter()
            .find(|node| node.execution_id == child.to_string())
            .expect("the child is erased");
        assert!(outcome.failures.is_empty(), "entry {entry}");
        assert_eq!(child_outcome.failures.len(), 1, "entry {entry}");
        assert_eq!(child_outcome.failures[0].execution_id, child.to_string());
        assert!(child_outcome.failures[0].reason.contains("stays"));
    }
}

/// A hook error fails the whole erasure, and nothing is tombstoned. A
/// retry after the hook passes erases the run.
#[tokio::test]
async fn a_hook_error_fails_the_erasure_and_changes_nothing() {
    let (url, _container) = setup_database().await;
    let mut conn = AsyncPgConnection::establish(&url).await.expect("connect");
    let root = insert_completed(&mut conn, None).await;
    let hook = Recorder::new(vec![(root, Act::Fail)]);
    let handle = register_erasure_hook(Arc::clone(&hook) as Arc<dyn ErasureHook>);
    let failed = erase_workflow_payloads(&mut conn, root, "test").await;
    assert!(failed.is_err(), "{failed:?}");
    assert_eq!(tombstoned(&mut conn, root).await, 0);
    drop(handle);

    let hook = Recorder::new(vec![(root, Act::Delete)]);
    let _handle = register_erasure_hook(Arc::clone(&hook) as Arc<dyn ErasureHook>);
    erase_workflow_payloads(&mut conn, root, "test")
        .await
        .expect("the retry erases the run");
    assert_eq!(tombstoned(&mut conn, root).await, 1);
    assert_eq!(hook.clean(), HashSet::from([root]));
}
