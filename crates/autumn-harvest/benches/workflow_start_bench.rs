//! Workflow start throughput: a closed loop of starts with no worker.
//!
//! Each writer owns one connection and starts workflows with fresh ids, one
//! after another. So the rate is the writer count divided by the latency of a
//! start, until the server is the limit. A network round trip to the database
//! makes the round trips of a start visible.
//!
//! - `plain`: a start with no admission gate, as the internal producers send.
//! - `gated`: a start with the admission gate, as the management API sends.
//! - `attach`: a start of a workflow id that already runs. It creates nothing.
//!
//! # Running
//!
//! ```text
//! HARVEST_START_BENCH_URL=postgres://postgres:postgres@localhost:5432/postgres \
//!   cargo bench -p autumn-harvest --features db --bench workflow_start_bench
//! ```
//!
//! A pool is registered with the notify sender, as in a service that runs a
//! worker or a scheduler. A process with no such pool sends each wake inside
//! the start transaction, which costs more round trips.
//!
//! The URL is an admin connection. The bench makes a fresh database on it and
//! drops it at the end. With no URL the bench prints a skip notice and exits 0.
//!
//! `HARVEST_START_BENCH_WRITERS` sets the writer counts as a comma list. The
//! default is `1,8,32`. `HARVEST_START_BENCH_ARMS` selects arms by name.
//! `HARVEST_START_BENCH_SECS` sets the measured seconds of each cell. The
//! default is 3.

use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::{Duration, Instant};

use autumn_harvest::admission_gate::GateMode;
use autumn_harvest::types::{ExecutionId, ShardId};
use autumn_harvest::worker::DbPool;
use autumn_harvest::{StartWorkflowParams, start_or_load_workflow_execution};
use diesel_async::pooled_connection::AsyncDieselConnectionManager;
use diesel_async::{AsyncConnection, AsyncPgConnection, SimpleAsyncConnection};

/// One kind of start.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Arm {
    Plain,
    Gated,
    Attach,
}

impl Arm {
    const ALL: [Self; 3] = [Self::Plain, Self::Gated, Self::Attach];

    const fn label(self) -> &'static str {
        match self {
            Self::Plain => "plain",
            Self::Gated => "gated",
            Self::Attach => "attach",
        }
    }

    const fn gate(self) -> Option<GateMode> {
        match self {
            Self::Plain | Self::Attach => None,
            Self::Gated => Some(GateMode::Check),
        }
    }
}

fn main() {
    let Ok(admin_url) = std::env::var("HARVEST_START_BENCH_URL") else {
        println!("SKIP: workflow_start_bench needs Postgres.");
        println!("      Set HARVEST_START_BENCH_URL to an admin URL.");
        return;
    };
    tokio::runtime::Builder::new_multi_thread()
        .worker_threads(4)
        .enable_all()
        .build()
        .expect("tokio runtime")
        .block_on(run(&admin_url));
}

async fn run(admin_url: &str) {
    let database = format!("harvest_start_bench_{}", std::process::id());
    let mut admin = AsyncPgConnection::establish(admin_url)
        .await
        .expect("connect to the admin database");
    admin
        .batch_execute(&format!("CREATE DATABASE {database}"))
        .await
        .expect("create the bench database");
    let (base, _) = admin_url
        .rsplit_once('/')
        .expect("a URL names its database");
    let url = format!("{base}/{database}");
    let mut conn = AsyncPgConnection::establish(&url)
        .await
        .expect("connect to the bench database");
    conn.batch_execute(&autumn_harvest::test_init_sql())
        .await
        .expect("migrate the bench database");
    drop(conn);
    let pool = DbPool::builder(AsyncDieselConnectionManager::<AsyncPgConnection>::new(&url))
        .max_size(4)
        .build()
        .expect("build the notify pool");
    let sink = autumn_harvest::notify::register_pool(&pool);
    assert!(
        sink.wait_ready(Duration::from_secs(10)).await,
        "the notify sender must start"
    );

    println!("| arm | writers | starts/s | p50 ms | p99 ms |");
    println!("|:--|--:|--:|--:|--:|");
    for arm in arms() {
        for writers in writer_counts() {
            cell(&url, arm, writers).await;
        }
    }

    admin
        .batch_execute(&format!("DROP DATABASE {database} WITH (FORCE)"))
        .await
        .expect("drop the bench database");
}

/// Run one cell: a warmup of a third, then the measured window.
async fn cell(url: &str, arm: Arm, writers: usize) {
    let measuring = Arc::new(AtomicBool::new(false));
    let stop = Arc::new(AtomicBool::new(false));
    let mut tasks = Vec::with_capacity(writers);
    for writer in 0..writers {
        let mut conn = AsyncPgConnection::establish(url)
            .await
            .expect("connect a writer");
        let (measuring, stop) = (Arc::clone(&measuring), Arc::clone(&stop));
        tasks.push(tokio::spawn(async move {
            let mut latencies = Vec::new();
            let mut n = 0_u64;
            while !stop.load(Ordering::Relaxed) {
                let workflow_id = match arm {
                    // One id for each writer, so the starts do not wait.
                    Arm::Attach => format!("attach-{writers}-{writer}"),
                    Arm::Plain | Arm::Gated => {
                        format!("{}-{writers}-{writer}-{n}", arm.label())
                    }
                };
                let timed = measuring.load(Ordering::Relaxed);
                let began = Instant::now();
                start(&mut conn, arm, &workflow_id).await;
                if timed {
                    latencies.push(began.elapsed());
                }
                n += 1;
            }
            latencies
        }));
    }
    let window = measured_window();
    tokio::time::sleep(window / 3).await;
    measuring.store(true, Ordering::Relaxed);
    let began = Instant::now();
    tokio::time::sleep(window).await;
    stop.store(true, Ordering::Relaxed);
    let elapsed = began.elapsed();
    let mut latencies = Vec::new();
    for task in tasks {
        latencies.extend(task.await.expect("a writer"));
    }
    latencies.sort_unstable();
    #[allow(
        clippy::cast_precision_loss,
        reason = "a start count here is far below 2^52"
    )]
    let rate = latencies.len() as f64 / elapsed.as_secs_f64();
    println!(
        "| {} | {writers} | {rate:.1} | {:.3} | {:.3} |",
        arm.label(),
        quantile_ms(&latencies, 50),
        quantile_ms(&latencies, 99),
    );
}

async fn start(conn: &mut AsyncPgConnection, arm: Arm, workflow_id: &str) {
    let params = StartWorkflowParams::new(
        "start_bench",
        workflow_id,
        ExecutionId::new_for_shard(ShardId::new(0)),
        serde_json::json!({ "order": 42 }),
        "start_bench",
    );
    start_or_load_workflow_execution(conn, params, arm.gate())
        .await
        .expect("start a workflow");
}

/// The `percent` quantile of `sorted`, in milliseconds.
fn quantile_ms(sorted: &[Duration], percent: usize) -> f64 {
    let at = sorted.len().saturating_sub(1) * percent / 100;
    sorted.get(at).map_or(0.0, |d| d.as_secs_f64() * 1e3)
}

fn measured_window() -> Duration {
    let secs = std::env::var("HARVEST_START_BENCH_SECS")
        .ok()
        .and_then(|raw| raw.trim().parse().ok())
        .filter(|secs| *secs > 0)
        .unwrap_or(3);
    Duration::from_secs(secs)
}

fn writer_counts() -> Vec<usize> {
    let counts: Vec<usize> = std::env::var("HARVEST_START_BENCH_WRITERS")
        .unwrap_or_default()
        .split(',')
        .filter_map(|n| n.trim().parse().ok())
        .filter(|n| *n > 0)
        .collect();
    if counts.is_empty() {
        vec![1, 8, 32]
    } else {
        counts
    }
}

fn arms() -> Vec<Arm> {
    let raw = std::env::var("HARVEST_START_BENCH_ARMS").unwrap_or_default();
    let arms: Vec<Arm> = raw
        .split(',')
        .filter_map(|label| Arm::ALL.into_iter().find(|arm| arm.label() == label.trim()))
        .collect();
    if arms.is_empty() {
        Arm::ALL.to_vec()
    } else {
        arms
    }
}
