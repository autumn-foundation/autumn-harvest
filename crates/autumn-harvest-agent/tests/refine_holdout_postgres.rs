//! The overlay pin of a sweep and the held-out check of `agent_refine` on a
//! Postgres worker (issue #3099).
//!
//! This is the twin of `refine_holdout.rs` and of the pin tests in
//! `sweep.rs`.
//!
//! The tests use `HARVEST_TEST_DATABASE_URL` when it is set. Point it at a
//! dedicated database, and pass `--test-threads=1`. Without the variable,
//! each test starts a Postgres container. CI runs this target from a `linux`
//! row of `.github/ci/integration-suites.txt`.

#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

mod refine_holdout_suite;

use std::sync::Arc;
use std::time::{Duration, Instant};

use autumn_harvest::payload_codec::PayloadCodecs;
use autumn_harvest::worker::{DbPool, Worker, WorkerRuntimeConfig};
use autumn_harvest::{
    ExecutionId, HarvestBuilder, ShardId, StartWorkflowParams, WorkerConfig, migrate,
};
use autumn_harvest_agent::postgres::{self, PostgresAgents, RunState};
use autumn_harvest_agent::refine::{
    HoldoutVerdict, REFINE_WORKFLOW_NAME, RefineDecision, RefineInput, RefineReport,
};
use autumn_harvest_agent::sampling::{
    SWEEP_WORKFLOW_NAME, SampleStrategy, SweepInput, SweepItem, SweepItems, SweepReport,
};
use autumn_harvest_agent::{PostgresOverlayStore, ProfileOverlayStore, Provenance, RefineStatus};
use diesel::sql_types::{Text, Uuid as SqlUuid};
use diesel_async::pooled_connection::AsyncDieselConnectionManager;
use diesel_async::{AsyncConnection, AsyncPgConnection, RunQueryDsl};
use refine_holdout_suite::{
    BETTER, Editor, LONGER, Model, assert_check, exact, harness, held, items, prompt, source_task,
};
use serde::Serialize;
use serde_json::Value;
use testcontainers::{ContainerAsync, ImageExt};
use testcontainers_modules::postgres::Postgres;
use testcontainers_modules::testcontainers::runners::AsyncRunner;

/// How long a test waits for a worker.
const LIMIT: Duration = Duration::from_secs(60);

/// A migrated database, and the container that serves it, if any.
async fn database() -> (String, Option<ContainerAsync<Postgres>>) {
    let (url, container) = if let Ok(url) = std::env::var("HARVEST_TEST_DATABASE_URL") {
        (url, None)
    } else {
        let container = Postgres::default()
            .with_tag("16")
            .start()
            .await
            .expect("postgres container should start");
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
    let mut conn = AsyncPgConnection::establish(&url).await.expect("connect");
    migrate::apply_to_connection(&mut conn, &migrate::embedded())
        .await
        .expect("migrate");
    (url, container)
}

fn pool(url: &str) -> DbPool {
    let manager = AsyncDieselConnectionManager::<AsyncPgConnection>::new(url);
    deadpool::managed::Pool::builder(manager)
        .max_size(16)
        .build()
        .expect("pool")
}

/// A name that no earlier test or run used, so a reused database works.
fn unique(prefix: &str) -> String {
    let nanos = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_or(0, |at| at.as_nanos());
    format!("{prefix}-{nanos}")
}

#[derive(diesel::QueryableByName)]
struct RunId {
    #[diesel(sql_type = Text)]
    id: String,
}

/// A database, its overlay store and a worker. Dropping it stops the worker.
struct Fixture {
    url: String,
    kind: String,
    pg: PostgresAgents,
    store: Arc<PostgresOverlayStore>,
    worker: Arc<Worker>,
    handle: tokio::task::JoinHandle<()>,
    _container: Option<ContainerAsync<Postgres>>,
}

impl Drop for Fixture {
    fn drop(&mut self) {
        self.worker.shutdown();
        self.handle.abort();
    }
}

/// A fixture whose editor gives `system` in each stage.
async fn fixture(system: &str) -> Fixture {
    let (url, container) = database().await;
    let kind = unique("holdout");
    let queue = unique("holdout-q");
    let pg = PostgresAgents::single(pool(&url)).with_queue(&queue);
    let base = harness(&kind, &Arc::new(Model::default()), &Editor::new(system));
    let store = Arc::new(PostgresOverlayStore::new(
        pool(&url),
        Arc::new(base.clone()),
    ));
    let harness = base
        .refine_sources(Arc::new(postgres::Sources::new(pg.clone())))
        .overlay_store(Arc::clone(&store) as Arc<dyn ProfileOverlayStore>);
    let mut config = WorkerConfig::default()
        .with_queues([queue.as_str(), "default"])
        .with_shard_assignments([ShardId::new(0)]);
    config.max_concurrent_workflows = 8;
    config.max_concurrent_activities = 8;
    let (registry, _dags, _schedules, config) = postgres::register(HarvestBuilder::new(), harness)
        .worker(config)
        .build()
        .into_worker_parts();
    let mut runtime = WorkerRuntimeConfig::from(config);
    runtime.poll_interval = Duration::from_millis(25);
    let worker = Arc::new(Worker::new(runtime, Arc::new(registry)).expect("worker"));
    let handle = tokio::spawn({
        let worker = Arc::clone(&worker);
        let pool = pool(&url);
        async move { worker.run(&pool).await }
    });
    Fixture {
        url,
        kind,
        pg,
        store,
        worker,
        handle,
        _container: container,
    }
}

impl Fixture {
    /// Start the workflow `name`.
    async fn begin(&self, name: &str, input: &(impl Serialize + Sync)) -> ExecutionId {
        let mut conn = AsyncPgConnection::establish(&self.url).await.unwrap();
        let workflow_id = unique(name);
        let params = StartWorkflowParams::new(
            name,
            &workflow_id,
            ExecutionId::new_for_shard(ShardId::new(0)),
            serde_json::to_value(input).unwrap(),
            self.pg.queue(),
        );
        autumn_harvest::execution::start_or_load_workflow_execution_with_codecs(
            &mut conn,
            params,
            None,
            &PayloadCodecs::default(),
        )
        .await
        .unwrap()
        .exec_id
    }

    /// Wait until the refine run `exec` waits at its gate.
    async fn gate(&self, exec: ExecutionId) {
        let mut conn = AsyncPgConnection::establish(&self.url).await.unwrap();
        let deadline = Instant::now() + LIMIT;
        loop {
            let open: Vec<RunId> = diesel::sql_query(
                "SELECT id::text AS id FROM harvest_workflow_executions
                 WHERE id = $1 AND search_attrs ->> 'refine_status' = 'waiting_approval'",
            )
            .bind::<SqlUuid, _>(exec.as_uuid())
            .load(&mut conn)
            .await
            .unwrap();
            if !open.is_empty() {
                return;
            }
            assert!(Instant::now() < deadline, "the run did not reach the gate");
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    }

    async fn wait(&self, exec: ExecutionId) -> RunState {
        postgres::wait_run(&self.pg, exec, LIMIT).await.unwrap()
    }

    async fn sweep(&self, input: &SweepInput) -> (ExecutionId, SweepReport) {
        let exec = self.begin(SWEEP_WORKFLOW_NAME, input).await;
        let output = output(self.wait(exec).await);
        (exec, serde_json::from_value(output).unwrap())
    }

    /// Run a refine that opens no gate.
    async fn refine(&self, input: &RefineInput) -> RefineReport {
        let exec = self.begin(REFINE_WORKFLOW_NAME, input).await;
        report_of(self.wait(exec).await)
    }

    /// Finish one `agent_loop` source run.
    async fn source(&self) -> ExecutionId {
        let exec = postgres::start(&self.pg, &source_task(&self.kind))
            .await
            .unwrap();
        output(self.wait(exec).await);
        exec
    }
}

fn output(state: RunState) -> Value {
    match state {
        RunState::Completed(value) => value,
        other => panic!("expected a completed run, got {other:?}"),
    }
}

fn report_of(state: RunState) -> RefineReport {
    serde_json::from_value(output(state)).unwrap()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn two_sweeps_of_one_item_set_report_two_pinned_versions() {
    let f = fixture(BETTER).await;
    let ops = || Provenance::operator("ops");
    let first = f.store.put(&f.kind, &prompt(LONGER), ops()).await.unwrap();
    let second = f.store.put(&f.kind, &prompt(BETTER), ops()).await.unwrap();
    f.store
        .activate(&f.kind, second, None, ops())
        .await
        .unwrap();
    let sweep = || {
        SweepInput::new(
            &f.kind,
            SweepItems::inline(items()),
            SampleStrategy::single(),
            exact(),
        )
    };
    for (input, version, accepted) in [
        (sweep().overlay(first), Some(first), 2),
        (sweep().overlay(second), Some(second), 4),
        (sweep().bare_profile(), None, 2),
    ] {
        let (_, report) = f.sweep(&input).await;
        assert_eq!(report.overlay_version, version);
        assert!(report.rows.iter().all(|row| row.overlay_version == version));
        assert_eq!(report.totals.accepted, accepted, "{version:?}");
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_better_overlay_is_adopted_and_one_with_no_gain_is_held_back() {
    let f = fixture(BETTER).await;
    let run = f.source().await;
    let exec = f.begin(REFINE_WORKFLOW_NAME, &held(&f.kind, run)).await;
    f.gate(exec).await;
    postgres::decide_refine(&f.pg, exec, &RefineDecision::Approve)
        .await
        .unwrap();
    let report = report_of(f.wait(exec).await);
    assert_eq!(report.status, RefineStatus::Adopted, "{report:?}");
    assert_check(&report, &HoldoutVerdict::Improved, (None, 2), 4);
    let trial = report.holdout.unwrap().trial.unwrap();
    assert_eq!(report.gate.unwrap().version, trial.version);
    let active = f.store.active(&f.kind).await.unwrap().unwrap();
    assert_eq!(active.version(), trial.version);
    assert_eq!(f.store.list(&f.kind).await.unwrap().len(), 1);

    // Both fixtures can share one database, so the first worker stops here.
    drop(f);
    let f = fixture(LONGER).await;
    let run = f.source().await;
    let report = f.refine(&held(&f.kind, run)).await;
    assert_eq!(report.status, RefineStatus::HeldBack, "{report:?}");
    assert_check(&report, &HoldoutVerdict::NotImproved, (None, 2), 2);
    assert!(report.gate.is_none());
    assert!(f.store.active(&f.kind).await.unwrap().is_none());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_sweep_draw_is_a_refine_source() {
    let f = fixture(BETTER).await;
    let sweep = SweepInput::new(
        &f.kind,
        SweepItems::inline(vec![SweepItem::new("Check the refund.").expected("done")]),
        SampleStrategy::single(),
        exact(),
    );
    let (exec, report) = f.sweep(&sweep).await;
    assert_eq!(report.totals.accepted, 1);
    let mut conn = AsyncPgConnection::establish(&f.url).await.unwrap();
    let draw: RunId = diesel::sql_query(
        "SELECT draw.id::text AS id
         FROM harvest_workflow_executions draw
         JOIN harvest_workflow_executions item ON draw.parent_id = item.id
         WHERE item.parent_id = $1 AND draw.workflow_name = 'agent_loop'",
    )
    .bind::<SqlUuid, _>(exec.as_uuid())
    .get_result(&mut conn)
    .await
    .unwrap();
    let draw = draw.id.parse::<ExecutionId>().unwrap();
    let report = f.refine(&held(&f.kind, draw).dry_run()).await;
    assert_eq!(report.status, RefineStatus::Chosen, "{report:?}");
    assert_eq!(report.source_runs, [draw]);
    assert_check(&report, &HoldoutVerdict::Improved, (None, 2), 4);
}
