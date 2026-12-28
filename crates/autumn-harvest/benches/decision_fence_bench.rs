//! Decision persist latency with zero, one and two fence rows (issue #2248).
//!
//! Owner mode adds a second locked row to each decision. The DR generation
//! row takes `FOR SHARE`. The owner row takes `FOR KEY SHARE`. This bench
//! times one decision transaction in these fence modes:
//!
//! - `none`: no DR pin and no owner tenure. No fence row.
//! - `generation`: a DR pin only. Each append takes the generation row.
//! - `owner`: an owner tenure only. The start fence takes the owner row.
//! - `generation_owner`: both. One start statement takes both rows, and no
//!   append checks either row again (issue #2255).
//! - `generation_owner_split`: both, as the code before issue #2255 fenced.
//!   The start fence takes the rows in two statements. Each append checks
//!   the generation row again in a savepoint.
//! - `generation_owner_refence`: `generation_owner_split`, and the owner
//!   fence again at each append. It models the code before issue #2248.
//! - `generation_plain_owner_row`: a DR pin, and a plain `FOR KEY SHARE` of
//!   the owner row with no fence function. It adds one statement only.
//!
//! The stage 1b pass condition compares `generation_owner` with
//! `generation`. The delta must stay under 10%.
//!
//! Each decision models the worker persist with public engine calls. One
//! transaction holds the decision fence, two appends, one activity task
//! enqueue and an execution update. The post-commit wake sender is
//! registered, as in a worker. Each writer owns one execution. All writers
//! share the generation row. In a `shared` case all writers also share one
//! owner row, so concurrent locks become multixacts. In a `spread` case
//! each writer has its own owner row, as decisions of many partitions do.
//! Each case starts on empty event and task tables.
//!
//! # Running
//!
//! ```text
//! cargo bench -p autumn-harvest --features db --bench decision_fence_bench
//!
//! # Against an existing server. The URL is an admin connection. A fresh
//! # database is made and dropped:
//! HARVEST_FENCE_BENCH_URL=postgres://postgres:postgres@localhost:5432/postgres \
//!   cargo bench -p autumn-harvest --features db --bench decision_fence_bench
//! ```
//!
//! With no URL the bench starts a Docker Postgres. With no Docker it prints a
//! skip notice and exits 0. `HARVEST_FENCE_BENCH_WRITERS` sets the writer
//! counts as a comma list. The default is `1,8`. `HARVEST_FENCE_BENCH_ORDER`
//! sets the order of the modes as a comma list of labels. A run in another
//! order shows drift.

use std::time::{Duration, Instant};

use autumn_harvest::decision_owner::{
    self, Acquisition, DecisionPartition, OwnerHolder, OwnerLeaseConfig, OwnerTenure,
};
use autumn_harvest::error::HarvestError;
use autumn_harvest::event::WorkflowEvent;
use autumn_harvest::queue::{self, EnqueueParams, TaskType};
use autumn_harvest::replication::{self, FenceRegistry, ShardGeneration};
use autumn_harvest::types::{ActivityExecId, ExecutionId, ShardId};
use autumn_harvest::worker::DbPool;
use criterion::{BenchmarkId, Criterion};
use diesel_async::pooled_connection::AsyncDieselConnectionManager;
use diesel_async::{AsyncConnection, AsyncPgConnection, RunQueryDsl, SimpleAsyncConnection};
use testcontainers::{ContainerAsync, ImageExt};
use testcontainers_modules::postgres::Postgres;
use testcontainers_modules::testcontainers::runners::AsyncRunner;
use tokio::sync::Mutex;

/// The shard of every execution.
const SHARD: ShardId = ShardId::new(0);

/// The queue of the enqueued activity tasks.
const QUEUE: &str = "fence_bench";

/// The owner row of writer 0. Writer `n` of a spread case uses this plus `n`.
const FIRST_PARTITION: u16 = 7;

/// A plain lock of the owner row, with no fence function.
const PLAIN_OWNER_LOCK: &str =
    "SELECT holder FROM harvest_decision_owner WHERE partition = $1 FOR KEY SHARE";

/// The fence rows that one decision takes.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Fence {
    None,
    Generation,
    Owner,
    GenerationOwner,
    GenerationOwnerRefence,
    GenerationPlainOwnerRow,
    GenerationOwnerSplit,
}

impl Fence {
    const ALL: [Self; 7] = [
        Self::None,
        Self::Owner,
        Self::Generation,
        Self::GenerationOwner,
        Self::GenerationOwnerRefence,
        Self::GenerationPlainOwnerRow,
        Self::GenerationOwnerSplit,
    ];

    const fn label(self) -> &'static str {
        match self {
            Self::None => "none",
            Self::Generation => "generation",
            Self::Owner => "owner",
            Self::GenerationOwner => "generation_owner",
            Self::GenerationOwnerRefence => "generation_owner_refence",
            Self::GenerationPlainOwnerRow => "generation_plain_owner_row",
            Self::GenerationOwnerSplit => "generation_owner_split",
        }
    }

    /// Whether the decision fences as the code before issue #2255 did. The
    /// start fence takes the generation row and the owner row in two
    /// statements. Each append checks the generation row again in a
    /// savepoint.
    const fn splits_the_fence(self) -> bool {
        matches!(
            self,
            Self::GenerationOwnerSplit | Self::GenerationOwnerRefence
        )
    }

    /// Whether the decision pins an owner tenure, so the engine fences it.
    const fn pins_a_tenure(self) -> bool {
        matches!(
            self,
            Self::Owner
                | Self::GenerationOwner
                | Self::GenerationOwnerRefence
                | Self::GenerationOwnerSplit
        )
    }

    /// Whether the decision locks an owner row at all.
    const fn locks_an_owner_row(self) -> bool {
        self.pins_a_tenure() || matches!(self, Self::GenerationPlainOwnerRow)
    }

    const fn pins_dr(self) -> bool {
        !matches!(self, Self::None | Self::Owner)
    }
}

/// The fence modes to run, in order, from `HARVEST_FENCE_BENCH_ORDER`.
fn fence_order() -> Vec<Fence> {
    std::env::var("HARVEST_FENCE_BENCH_ORDER")
        .ok()
        .map(|raw| {
            raw.split(',')
                .filter_map(|label| Fence::ALL.into_iter().find(|f| f.label() == label.trim()))
                .collect::<Vec<Fence>>()
        })
        .filter(|order| !order.is_empty())
        .unwrap_or_else(|| Fence::ALL.to_vec())
}

/// One writer: its connection, its execution and its own owner tenure.
struct Writer {
    conn: AsyncPgConnection,
    exec_id: ExecutionId,
    tenure: OwnerTenure,
}

/// One timed case: a fence mode, a writer count and the owner row layout.
#[derive(Debug, Clone, Copy)]
struct Case {
    fence: Fence,
    writers: usize,
    /// Each writer locks its own owner row.
    spread: bool,
}

impl Case {
    fn id(self) -> String {
        if self.writers == 1 {
            "1".to_owned()
        } else if self.spread {
            format!("{}-spread", self.writers)
        } else {
            format!("{}-shared", self.writers)
        }
    }
}

fn main() {
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(4)
        .enable_all()
        .build()
        .expect("tokio runtime");
    let Some(bench) = runtime.block_on(Bench::setup()) else {
        println!("SKIP: decision_fence_bench needs Postgres.");
        println!("      Start Docker, or set HARVEST_FENCE_BENCH_URL to an admin URL.");
        return;
    };
    let mut criterion = Criterion::default()
        .warm_up_time(Duration::from_secs(2))
        .measurement_time(Duration::from_secs(6))
        .configure_from_args();
    let writer_counts = writer_counts();
    for fence in fence_order() {
        // The DR pin is process-wide. Each mode sets it or clears it.
        FenceRegistry::clear();
        if fence.pins_dr() {
            FenceRegistry::register(SHARD, ShardGeneration::new(0))
                .expect("no other pin in this process");
        }
        let mut group = criterion.benchmark_group(format!("decision_persist/{}", fence.label()));
        for &writers in &writer_counts {
            // One writer has one layout. A mode with no owner row has one too.
            let layouts: &[bool] = if writers > 1 && fence.locks_an_owner_row() {
                &[false, true]
            } else {
                &[false]
            };
            for &spread in layouts {
                let case = Case {
                    fence,
                    writers,
                    spread,
                };
                // Each case starts on empty tables, so a later case does not
                // pay for the rows of an earlier one.
                runtime.block_on(bench.reset());
                group.bench_with_input(BenchmarkId::new("writers", case.id()), &case, |b, case| {
                    b.to_async(&runtime).iter_custom(|iters| {
                        let bench = &bench;
                        async move { bench.run(*case, iters).await }
                    });
                });
            }
        }
        group.finish();
    }
    FenceRegistry::clear();
    runtime.block_on(bench.teardown());
    criterion.final_summary();
}

/// Read a comma list of writer counts.
fn writer_counts() -> Vec<usize> {
    std::env::var("HARVEST_FENCE_BENCH_WRITERS")
        .ok()
        .map(|raw| {
            raw.split(',')
                .filter_map(|n| n.trim().parse().ok())
                .filter(|n| *n > 0)
                .collect::<Vec<usize>>()
        })
        .filter(|counts| !counts.is_empty())
        .unwrap_or_else(|| vec![1, 8])
}

/// The bench database and its writers.
struct Bench {
    admin_url: String,
    database: String,
    writers: Vec<Mutex<Writer>>,
    /// The tenure that every writer of a shared case fences.
    shared: OwnerTenure,
    _sink_pool: DbPool,
    _sink: autumn_harvest::notify::NotifySink,
    _container: Option<ContainerAsync<Postgres>>,
}

impl Bench {
    async fn setup() -> Option<Self> {
        let (admin_url, container) = admin_url().await?;
        let database = format!("harvest_fence_bench_{}", std::process::id());
        let mut admin = AsyncPgConnection::establish(&admin_url).await.ok()?;
        // A batch of two statements runs as one transaction, and neither
        // statement may run inside one. So each runs alone.
        for statement in [
            format!("DROP DATABASE IF EXISTS {database}"),
            format!("CREATE DATABASE {database}"),
        ] {
            admin
                .batch_execute(&statement)
                .await
                .expect("create the bench database");
        }
        let url = with_database(&admin_url, &database);
        let mut conn = AsyncPgConnection::establish(&url)
            .await
            .expect("connect to the bench database");
        conn.batch_execute(&autumn_harvest::test_init_sql())
            .await
            .expect("migrate the bench database");
        replication::ensure_generation_row(&mut conn, SHARD)
            .await
            .expect("provision the generation row");

        let max_writers = writer_counts().into_iter().max().unwrap_or(1);
        let mut writers = Vec::with_capacity(max_writers);
        for n in 0..max_writers {
            let tenure = acquire(&mut conn, n).await;
            let mut conn = AsyncPgConnection::establish(&url)
                .await
                .expect("connect a writer");
            let exec_id = seed_execution(&mut conn, n).await;
            writers.push(Mutex::new(Writer {
                conn,
                exec_id,
                tenure,
            }));
        }
        let shared = writers[0].lock().await.tenure.clone();
        let manager = AsyncDieselConnectionManager::<AsyncPgConnection>::new(&url);
        let sink_pool: DbPool = deadpool::managed::Pool::builder(manager)
            .max_size(2)
            .build()
            .expect("sink pool");
        let sink = autumn_harvest::notify::register_pool(&sink_pool);
        Some(Self {
            admin_url,
            database,
            writers,
            shared,
            _sink_pool: sink_pool,
            _sink: sink,
            _container: container,
        })
    }

    /// Run `iters` decisions over the writers of `case`. Returns the sum of
    /// the decision latencies, scaled to `iters` decisions, so criterion
    /// reports the mean latency of one decision.
    #[allow(
        clippy::cast_precision_loss,
        reason = "decision counts here are far below 2^52"
    )]
    async fn run(&self, case: Case, iters: u64) -> Duration {
        let per_writer = iters.div_ceil(case.writers as u64).max(1);
        let runs = self.writers[..case.writers]
            .iter()
            .map(|writer| async move {
                let mut writer = writer.lock().await;
                let tenure = if case.spread {
                    writer.tenure.clone()
                } else {
                    self.shared.clone()
                };
                let mut total = Duration::ZERO;
                for _ in 0..per_writer {
                    let started = Instant::now();
                    decide(&mut writer, &tenure, case.fence)
                        .await
                        .expect("the decision commits");
                    total += started.elapsed();
                }
                total
            });
        let total: Duration = futures::future::join_all(runs).await.into_iter().sum();
        let done = per_writer * case.writers as u64;
        total.mul_f64(iters as f64 / done as f64)
    }

    /// Empty the event and task tables and refresh their statistics.
    async fn reset(&self) {
        let mut writer = self.writers[0].lock().await;
        for statement in [
            "TRUNCATE harvest_events, harvest_task_queue CASCADE",
            "VACUUM ANALYZE harvest_events, harvest_task_queue, harvest_workflow_executions",
        ] {
            writer
                .conn
                .batch_execute(statement)
                .await
                .expect("reset the bench tables");
        }
        drop(writer);
    }

    async fn teardown(self) {
        drop(self.writers);
        if let Ok(mut admin) = AsyncPgConnection::establish(&self.admin_url).await {
            let _ = admin
                .batch_execute(&format!(
                    "DROP DATABASE IF EXISTS {} WITH (FORCE)",
                    self.database
                ))
                .await;
        }
    }
}

/// One decision transaction, shaped as the worker persist.
async fn decide(
    writer: &mut Writer,
    tenure: &OwnerTenure,
    fence: Fence,
) -> Result<(), HarvestError> {
    let exec_id = writer.exec_id;
    let pinned = fence.pins_a_tenure().then(|| tenure.clone());
    let per_append = PerAppend {
        generation: fence.splits_the_fence(),
        owner: (fence == Fence::GenerationOwnerRefence).then_some(tenure),
    };
    let plain = (fence == Fence::GenerationPlainOwnerRow).then(|| tenure.partition());
    let split = fence.splits_the_fence().then_some(tenure);
    decision_owner::scope_decision(async {
        let _ = decision_owner::pin_decision(pinned);
        writer
            .conn
            .transaction::<_, HarvestError, _>(async |conn| {
                if let Some(tenure) = split {
                    replication::assert_generation_fence(conn, SHARD).await?;
                    decision_owner::fence(conn, tenure).await?;
                } else {
                    replication::assert_decision_fence(conn).await?;
                }
                if let Some(partition) = plain {
                    diesel::sql_query(PLAIN_OWNER_LOCK)
                        .bind::<diesel::sql_types::Integer, _>(i32::from(partition.get()))
                        .execute(conn)
                        .await
                        .map_err(autumn_harvest::error::database_error)?;
                }
                let id = decision_owner::conn_id(conn);
                decision_owner::fenced_scope(
                    id,
                    autumn_harvest::notify::coalesced(conn, async |conn| {
                        decision_body(conn, exec_id, per_append).await
                    }),
                )
                .await
            })
            .await
    })
    .await
}

/// The fences that one append sends again, as older code did.
#[derive(Clone, Copy)]
struct PerAppend<'a> {
    /// A savepoint and the generation check, as before issue #2255.
    generation: bool,
    /// The owner fence, as before issue #2248.
    owner: Option<&'a OwnerTenure>,
}

impl PerAppend<'_> {
    async fn send(self, conn: &mut AsyncPgConnection) -> Result<(), HarvestError> {
        if self.generation {
            conn.transaction::<_, HarvestError, _>(async |conn| {
                replication::assert_generation_fence(conn, SHARD).await
            })
            .await?;
        }
        if let Some(tenure) = self.owner {
            decision_owner::fence(conn, tenure).await?;
        }
        Ok(())
    }
}

/// The writes of one decision: two appends, one activity task and the
/// execution update. `per_append` adds the fences that older code sent at
/// each append.
async fn decision_body(
    conn: &mut AsyncPgConnection,
    exec_id: ExecutionId,
    per_append: PerAppend<'_>,
) -> Result<(), HarvestError> {
    let next = autumn_harvest::store::next_event_id_for(conn, exec_id).await?;
    let scheduled = WorkflowEvent::ActivityScheduled {
        activity_id: ActivityExecId::new(),
        name: "fence_bench_step".to_string(),
        input: serde_json::Value::Null,
        queue: QUEUE.to_string(),
        result_cap: None,
    };
    per_append.send(conn).await?;
    autumn_harvest::store::append_events(conn, exec_id, &[scheduled], next).await?;
    let boundary = WorkflowEvent::SignalReceived {
        signal_name: "fence_bench".to_string(),
        payload: serde_json::Value::Null,
    };
    per_append.send(conn).await?;
    autumn_harvest::store::append_events(conn, exec_id, &[boundary], next + 1).await?;
    let params = EnqueueParams {
        workflow_exec_id: Some(exec_id.as_uuid()),
        activity_name: Some("fence_bench_step".to_string()),
        ..EnqueueParams::new(QUEUE, TaskType::Activity, serde_json::Value::Null)
    };
    queue::enqueue(conn, &params).await?;
    // A suspended decision rewrites the sticky worker of its execution.
    diesel::sql_query(
        "UPDATE harvest_workflow_executions SET sticky_worker_id = 'fence-bench' WHERE id = $1",
    )
    .bind::<diesel::sql_types::Uuid, _>(exec_id.as_uuid())
    .execute(conn)
    .await
    .map_err(autumn_harvest::error::database_error)?;
    Ok(())
}

/// Acquire the owner row of writer `n`.
async fn acquire(conn: &mut AsyncPgConnection, n: usize) -> OwnerTenure {
    let number = FIRST_PARTITION + u16::try_from(n).expect("a small writer count");
    let partition = DecisionPartition::new(number).expect("a bench partition is in range");
    let holder = OwnerHolder::for_worker("fence-bench");
    // The commit fence checks the holder and the epoch, not the lease end.
    // So the lease can lapse during the run.
    match decision_owner::acquire(
        conn,
        SHARD,
        &holder,
        partition,
        &OwnerLeaseConfig::default(),
    )
    .await
    .expect("acquire the owner row")
    {
        Acquisition::Acquired(tenure) => tenure,
        other => panic!("the bench owner row is free: {other:?}"),
    }
}

/// Insert one running execution for writer `n`.
async fn seed_execution(conn: &mut AsyncPgConnection, n: usize) -> ExecutionId {
    let exec_id = ExecutionId::new_for_shard(SHARD);
    diesel::sql_query(
        "INSERT INTO harvest_workflow_executions \
             (id, workflow_name, workflow_id, run_id, shard_id, input, queue_name, state) \
         VALUES ($1, 'fence_bench', $2, gen_random_uuid(), 0, '{}'::jsonb, $3, 'RUNNING')",
    )
    .bind::<diesel::sql_types::Uuid, _>(exec_id.as_uuid())
    .bind::<diesel::sql_types::Text, _>(format!("fence-bench-{n}"))
    .bind::<diesel::sql_types::Text, _>(QUEUE)
    .execute(conn)
    .await
    .expect("seed an execution");
    exec_id
}

/// The admin URL from the environment, or a Docker Postgres.
async fn admin_url() -> Option<(String, Option<ContainerAsync<Postgres>>)> {
    if let Ok(url) = std::env::var("HARVEST_FENCE_BENCH_URL") {
        return Some((url, None));
    }
    let container = Postgres::default().with_tag("16").start().await.ok()?;
    let host = container.get_host().await.ok()?;
    let port = container.get_host_port_ipv4(5432).await.ok()?;
    let url = format!("postgres://postgres:postgres@{host}:{port}/postgres");
    Some((url, Some(container)))
}

/// `url` with its database name replaced by `database`.
fn with_database(url: &str, database: &str) -> String {
    let (base, _) = url.rsplit_once('/').expect("a URL names its database");
    format!("{base}/{database}")
}
