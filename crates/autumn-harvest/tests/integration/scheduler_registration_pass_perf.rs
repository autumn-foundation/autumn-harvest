#![cfg(feature = "db")]
//! The registration pass of each scheduler tick.
//!
//! Each worker runs a scheduler tick every second. Each tick runs the
//! registration pass on each shard before it fires anything. The pass checks
//! each code-declared workflow schedule against its stored row. On a
//! converged shard the pass writes nothing (issue #1157), but each check
//! still reads the row. `docs/performance-scheduler-registration-pass.md`
//! records the measurement.
//!
//! The capture registers `n` workflow schedules with a production mix of
//! cadences, inputs, jitter and operator pauses. It converges the shard with
//! one tick, then runs [`TICKS`] idle ticks through the public entry point
//! `tick_once_sharded_with_backoff` and reads `pg_stat_statements`. No
//! schedule is due in the window, so the counts are those of an idle tick.
//! After the window, a drift tick changes the input of each tenth schedule.
//! The normalized table digest after each step is the equivalence check.
//!
//! The structural test needs a plain database. The ignored capture needs a
//! superuser and a preloaded `pg_stat_statements`. `HARVEST_TEST_DATABASE_URL`
//! is an admin URL. Without it the harness starts a Postgres container.

#![allow(clippy::too_many_lines, clippy::cast_precision_loss)]

use std::fmt::Write as _;
use std::sync::Arc;
use std::time::Duration;

use autumn_harvest::policy::{Schedule, WorkflowSchedule};
use autumn_harvest::scheduler::{
    DagCatalog, ScheduleRegistrationBackoff, SchedulerMonitor, tick_once_sharded_with_backoff,
};
use autumn_harvest::shard::{ShardRouter, ShardedDbPool};
use autumn_harvest::worker::HandlerRegistry;
use diesel_async::pooled_connection::AsyncDieselConnectionManager;
use diesel_async::{AsyncConnection, AsyncPgConnection, RunQueryDsl, SimpleAsyncConnection};
use testcontainers::ContainerAsync;
use testcontainers::ImageExt;
use testcontainers_modules::postgres::Postgres;
use testcontainers_modules::testcontainers::runners::AsyncRunner;

const ARTIFACT_DIR: &str = "docs/perf-artifacts/scheduler-registration-pass";

/// Opens every harness query, so the statement capture can drop them.
const HARNESS: &str = "/* harness */ ";

/// The registered schedule counts of the capture. Each count gets a fresh
/// database.
const SIZES: [usize; 3] = [50, 200, 800];

/// The idle ticks of the measured window.
const TICKS: usize = 10;

type DbGuard = Option<ContainerAsync<Postgres>>;

async fn setup_server() -> (String, DbGuard) {
    if let Ok(url) = std::env::var("HARVEST_TEST_DATABASE_URL") {
        return (url, None);
    }
    let container = Postgres::default()
        .with_tag("16")
        .with_cmd([
            "postgres",
            "-c",
            "shared_preload_libraries=pg_stat_statements",
        ])
        .start()
        .await
        .expect("postgres container should start");
    let host = container.get_host().await.expect("host");
    let port = container.get_host_port_ipv4(5432).await.expect("port");
    let url = format!("postgres://postgres:postgres@{host}:{port}/postgres");
    (url, Some(container))
}

async fn connect(url: &str) -> AsyncPgConnection {
    AsyncPgConnection::establish(url)
        .await
        .expect("connect to the database")
}

/// The admin URL with its database name replaced. A query string stays.
fn db_url(admin_url: &str, name: &str) -> String {
    let (base, query) = admin_url
        .split_once('?')
        .map_or((admin_url, None), |(b, q)| (b, Some(q)));
    let (prefix, _) = base.rsplit_once('/').expect("the URL has a db segment");
    query.map_or_else(
        || format!("{prefix}/{name}"),
        |q| format!("{prefix}/{name}?{q}"),
    )
}

/// A fresh, migrated database. Dropped by [`drop_db`].
async fn create_db(admin_url: &str, stats: bool) -> (String, String) {
    let name = format!("sched_reg_{}", uuid::Uuid::new_v4().simple());
    connect(admin_url)
        .await
        .batch_execute(&format!("CREATE DATABASE \"{name}\""))
        .await
        .expect("create the database");
    let url = db_url(admin_url, &name);
    let mut conn = connect(&url).await;
    conn.batch_execute(&autumn_harvest::test_init_sql())
        .await
        .expect("apply the migration bundle");
    if stats {
        conn.batch_execute("CREATE EXTENSION IF NOT EXISTS pg_stat_statements")
            .await
            .expect("the capture needs a superuser and a preloaded pg_stat_statements");
    }
    (name, url)
}

async fn drop_db(admin_url: &str, name: &str) {
    connect(admin_url)
        .await
        .batch_execute(&format!("DROP DATABASE IF EXISTS \"{name}\" WITH (FORCE)"))
        .await
        .expect("drop the database");
}

fn build_pool(url: &str) -> autumn_harvest::worker::DbPool {
    let manager = AsyncDieselConnectionManager::<AsyncPgConnection>::new(url);
    deadpool::managed::Pool::builder(manager)
        .max_size(4)
        .build()
        .expect("pool")
}

/// One schedule of the fixture. The mix is deterministic in `i`.
///
/// Cadences are hourly to weekly, so no schedule is due in the window. Each
/// third schedule has an input, and each fifth input is about 2 KB, as a
/// report job with a parameter block. Each seventh schedule has jitter.
fn schedule(i: usize, generation: u32) -> WorkflowSchedule {
    let cadence = match i % 4 {
        0 => Schedule::Cron(format!("{} {} * * *", i % 60, i % 24)),
        1 => Schedule::Interval(Duration::from_secs(3_600 * (1 + (i as u64 % 12)))),
        2 => Schedule::Cron(format!("{} {} * * {}", i % 60, i % 24, i % 7)),
        _ => Schedule::Interval(Duration::from_hours(24)),
    };
    let mut ws = WorkflowSchedule::new(format!("sched_reg_wf_{i:05}"), cadence);
    if i.is_multiple_of(3) {
        let pad = if i.is_multiple_of(5) {
            "x".repeat(2_000)
        } else {
            String::new()
        };
        ws.input = serde_json::json!({
            "tenant": format!("tenant-{}", i % 37),
            "generation": generation,
            "pad": pad,
        });
    }
    if i.is_multiple_of(7) {
        ws.jitter = Duration::from_secs(30);
    }
    ws.queue_name = format!("queue-{}", i % 5);
    ws
}

fn fixture(n: usize, generation: u32) -> Vec<WorkflowSchedule> {
    (0..n).map(|i| schedule(i, generation)).collect()
}

/// The fixture after drift: each tenth schedule has a new input.
fn drifted(n: usize) -> Vec<WorkflowSchedule> {
    (0..n)
        .map(|i| schedule(i, u32::from(i.is_multiple_of(10))))
        .collect()
}

async fn tick(
    url: &str,
    schedules: &Arc<Vec<WorkflowSchedule>>,
    backoff: &ScheduleRegistrationBackoff,
) {
    let pool = build_pool(url);
    tick_once_sharded_with_backoff(
        ShardedDbPool::single(pool.clone()),
        ShardRouter::single(),
        Arc::new(HandlerRegistry::new(vec![], vec![])),
        Arc::new(DagCatalog::new()),
        Arc::clone(schedules),
        SchedulerMonitor::offline(),
        backoff,
    )
    .await
    .expect("a scheduler tick");
    // The engine can keep a clone of the pool. Closing it ends each idle
    // connection, so each backend flushes its table counters.
    pool.close();
}

#[derive(diesel::QueryableByName)]
struct Int {
    #[diesel(sql_type = diesel::sql_types::BigInt)]
    v: i64,
}

async fn int(conn: &mut AsyncPgConnection, sql: &str) -> i64 {
    diesel::sql_query(format!("{HARNESS}{sql}"))
        .get_result::<Int>(conn)
        .await
        .unwrap_or_else(|e| panic!("`{sql}` failed: {e}"))
        .v
}

#[derive(diesel::QueryableByName)]
struct Text {
    #[diesel(sql_type = diesel::sql_types::Text)]
    v: String,
}

async fn text(conn: &mut AsyncPgConnection, sql: &str) -> String {
    diesel::sql_query(format!("{HARNESS}{sql}"))
        .get_result::<Text>(conn)
        .await
        .unwrap_or_else(|e| panic!("`{sql}` failed: {e}"))
        .v
}

/// The digest of every stored schedule, without the columns that a fresh
/// registration sets from the clock or at random.
const NORMALIZED_DIGEST: &str = "SELECT COALESCE(md5(string_agg(row_text, E'\\n' \
     ORDER BY workflow_name)), 'empty') AS v FROM ( \
     SELECT workflow_name, (to_jsonb(s) - 'id' - 'created_at' - 'updated_at' \
         - 'next_run_at' - 'last_run_at')::text AS row_text \
     FROM harvest_schedules s) t";

/// The digest of every stored schedule, every column.
const FULL_DIGEST: &str = "SELECT COALESCE(md5(string_agg(to_jsonb(s)::text, E'\\n' \
     ORDER BY id)), 'empty') AS v FROM harvest_schedules s";

async fn reset_statements(conn: &mut AsyncPgConnection) {
    conn.batch_execute(
        "SELECT pg_stat_statements_reset(0, \
             (SELECT oid FROM pg_database WHERE datname = current_database()), 0)",
    )
    .await
    .expect("reset pg_stat_statements");
}

#[derive(diesel::QueryableByName, Debug)]
struct Statement {
    #[diesel(sql_type = diesel::sql_types::Text)]
    query: String,
    #[diesel(sql_type = diesel::sql_types::BigInt)]
    calls: i64,
    #[diesel(sql_type = diesel::sql_types::BigInt)]
    rows: i64,
    #[diesel(sql_type = diesel::sql_types::BigInt)]
    hit: i64,
    #[diesel(sql_type = diesel::sql_types::BigInt)]
    read: i64,
    #[diesel(sql_type = diesel::sql_types::BigInt)]
    temp_written: i64,
    #[diesel(sql_type = diesel::sql_types::BigInt)]
    wal_bytes: i64,
}

impl Statement {
    const fn buffers(&self) -> i64 {
        self.hit + self.read
    }

    /// A read of `harvest_schedules` by the registration pass: a point read
    /// of one schedule before the change, or one batched read after it.
    fn is_registration_read(&self) -> bool {
        self.query.starts_with("SELECT")
            && self.query.contains("FROM \"harvest_schedules\" WHERE")
            && (self
                .query
                .contains("\"harvest_schedules\".\"workflow_name\" = $1")
                || self
                    .query
                    .contains("\"harvest_schedules\".\"workflow_name\" = ANY")
                || self
                    .query
                    .contains("\"harvest_schedules\".\"dag_name\" = $1"))
            && !self.query.contains("\"next_run_at\" <=")
    }
}

async fn statements(conn: &mut AsyncPgConnection) -> Vec<Statement> {
    diesel::sql_query(
        "SELECT query, calls, rows, \
                shared_blks_hit::bigint AS hit, shared_blks_read::bigint AS read, \
                temp_blks_written::bigint AS temp_written, \
                wal_bytes::bigint AS wal_bytes \
         FROM pg_stat_statements \
         WHERE dbid = (SELECT oid FROM pg_database WHERE datname = current_database()) \
           AND query NOT ILIKE '%pg_stat%' \
           AND query NOT LIKE '%/* harness */%' \
         ORDER BY shared_blks_hit + shared_blks_read DESC, calls DESC, query",
    )
    .load(conn)
    .await
    .expect("read pg_stat_statements")
}

/// The scan counters of `harvest_schedules`.
#[derive(diesel::QueryableByName, Debug, Clone, Copy, Default)]
struct TableCounters {
    #[diesel(sql_type = diesel::sql_types::BigInt)]
    seq_scan: i64,
    #[diesel(sql_type = diesel::sql_types::BigInt)]
    seq_tup_read: i64,
    #[diesel(sql_type = diesel::sql_types::BigInt)]
    idx_scan: i64,
    #[diesel(sql_type = diesel::sql_types::BigInt)]
    idx_tup_fetch: i64,
    #[diesel(sql_type = diesel::sql_types::BigInt)]
    heap_blks: i64,
    #[diesel(sql_type = diesel::sql_types::BigInt)]
    idx_blks: i64,
    #[diesel(sql_type = diesel::sql_types::BigInt)]
    toast_blks: i64,
}

/// Waits until every other backend of this database has exited.
///
/// A backend flushes its table counters when it exits. Each tick drops its
/// pool, so the counters are complete once its connections are gone.
async fn settle(conn: &mut AsyncPgConnection) {
    for _ in 0..200 {
        let others = int(
            conn,
            "SELECT count(*)::bigint AS v FROM pg_stat_activity \
             WHERE datname = current_database() AND pid <> pg_backend_pid() \
             AND backend_type = 'client backend'",
        )
        .await;
        if others == 0 {
            return;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    let lingering = text(
        conn,
        "SELECT string_agg(state || ': ' || left(query, 80), ' | ') AS v FROM pg_stat_activity \
         WHERE datname = current_database() AND pid <> pg_backend_pid() \
           AND backend_type = 'client backend'",
    )
    .await;
    panic!("the connections of a tick did not close: {lingering}");
}

async fn table_counters(conn: &mut AsyncPgConnection) -> TableCounters {
    settle(conn).await;
    conn.batch_execute(&format!("{HARNESS}SELECT pg_stat_clear_snapshot()"))
        .await
        .expect("clear the stats snapshot");
    diesel::sql_query(format!(
        "{HARNESS}SELECT t.seq_scan::bigint AS seq_scan, \
                t.seq_tup_read::bigint AS seq_tup_read, \
                COALESCE(t.idx_scan, 0)::bigint AS idx_scan, \
                COALESCE(t.idx_tup_fetch, 0)::bigint AS idx_tup_fetch, \
                (io.heap_blks_hit + io.heap_blks_read)::bigint AS heap_blks, \
                COALESCE(io.idx_blks_hit + io.idx_blks_read, 0)::bigint AS idx_blks, \
                COALESCE(io.toast_blks_hit + io.toast_blks_read, 0)::bigint AS toast_blks \
         FROM pg_stat_user_tables t \
         JOIN pg_statio_user_tables io USING (relid) \
         WHERE t.relname = 'harvest_schedules'"
    ))
    .get_result(conn)
    .await
    .expect("read the table counters")
}

const fn delta(after: TableCounters, before: TableCounters) -> TableCounters {
    TableCounters {
        seq_scan: after.seq_scan - before.seq_scan,
        seq_tup_read: after.seq_tup_read - before.seq_tup_read,
        idx_scan: after.idx_scan - before.idx_scan,
        idx_tup_fetch: after.idx_tup_fetch - before.idx_tup_fetch,
        heap_blks: after.heap_blks - before.heap_blks,
        idx_blks: after.idx_blks - before.idx_blks,
        toast_blks: after.toast_blks - before.toast_blks,
    }
}

/// One measured size.
struct Capture {
    n: usize,
    heap_bytes: i64,
    toast_bytes: i64,
    converge_calls: i64,
    window: Vec<Statement>,
    table: TableCounters,
    full_digest_before: String,
    full_digest_after: String,
    normalized_converged: String,
    drift_calls: i64,
    normalized_drifted: String,
}

impl Capture {
    fn total_buffers(&self) -> i64 {
        self.window.iter().map(Statement::buffers).sum()
    }

    fn total_calls(&self) -> i64 {
        self.window.iter().map(|s| s.calls).sum()
    }

    fn registration(&self) -> (i64, i64) {
        self.window
            .iter()
            .filter(|s| s.is_registration_read())
            .fold((0, 0), |(c, b), s| (c + s.calls, b + s.buffers()))
    }
}

async fn capture(admin: &str, n: usize) -> (Capture, String) {
    let (name, url) = create_db(admin, true).await;
    let mut conn = connect(&url).await;
    let backoff = ScheduleRegistrationBackoff::new();
    let schedules = Arc::new(fixture(n, 0));

    // The converging tick inserts every row.
    reset_statements(&mut conn).await;
    tick(&url, &schedules, &backoff).await;
    let converge_calls: i64 = statements(&mut conn).await.iter().map(|s| s.calls).sum();

    // Operator pauses on each twentieth schedule, as a real fleet has.
    conn.batch_execute(&format!(
        "{HARNESS}UPDATE harvest_schedules SET is_paused = TRUE, paused_by = 'operator' \
         WHERE right(workflow_name, 5)::int % 20 = 0"
    ))
    .await
    .expect("pause each twentieth schedule");
    conn.batch_execute(&format!("{HARNESS}VACUUM (ANALYZE) harvest_schedules"))
        .await
        .expect("vacuum");
    // A tick that settles any state the pause changed.
    tick(&url, &schedules, &backoff).await;
    let full_digest_before = text(&mut conn, FULL_DIGEST).await;
    let heap_bytes = int(
        &mut conn,
        "SELECT pg_relation_size('harvest_schedules')::bigint AS v",
    )
    .await;
    let toast_bytes = int(
        &mut conn,
        "SELECT COALESCE(pg_relation_size(reltoastrelid), 0)::bigint AS v \
         FROM pg_class WHERE relname = 'harvest_schedules'",
    )
    .await;

    // The measured window: idle ticks over a converged shard.
    let before = table_counters(&mut conn).await;
    reset_statements(&mut conn).await;
    for _ in 0..TICKS {
        tick(&url, &schedules, &backoff).await;
    }
    let window = statements(&mut conn).await;
    let table = delta(table_counters(&mut conn).await, before);
    let full_digest_after = text(&mut conn, FULL_DIGEST).await;
    let normalized_converged = text(&mut conn, NORMALIZED_DIGEST).await;

    // The drift tick: each tenth schedule has a new input.
    reset_statements(&mut conn).await;
    tick(&url, &Arc::new(drifted(n)), &backoff).await;
    let drift_calls: i64 = statements(&mut conn).await.iter().map(|s| s.calls).sum();
    let normalized_drifted = text(&mut conn, NORMALIZED_DIGEST).await;

    let plan = explain(&mut conn, n).await;
    drop(conn);
    drop_db(admin, &name).await;
    (
        Capture {
            n,
            heap_bytes,
            toast_bytes,
            converge_calls,
            window,
            table,
            full_digest_before,
            full_digest_after,
            normalized_converged,
            drift_calls,
            normalized_drifted,
        },
        plan,
    )
}

#[derive(diesel::QueryableByName)]
struct PlanLine {
    #[diesel(sql_type = diesel::sql_types::Text, column_name = "QUERY PLAN")]
    line: String,
}

/// Explains the registration reads on the final state.
async fn explain(conn: &mut AsyncPgConnection, n: usize) -> String {
    let names: Vec<String> = (0..n).map(|i| format!("'sched_reg_wf_{i:05}'")).collect();
    let probe = "sched_reg_wf_00007";
    let mut out = String::new();
    for (title, sql) in [
        (
            "One point read of the per-schedule check (run twice per schedule)",
            format!("SELECT * FROM harvest_schedules WHERE workflow_name = '{probe}'"),
        ),
        (
            "One batched read of every registered schedule",
            format!(
                "SELECT * FROM harvest_schedules WHERE workflow_name = ANY(ARRAY[{}]::text[])",
                names.join(",")
            ),
        ),
    ] {
        let lines: Vec<PlanLine> = diesel::sql_query(format!(
            "{HARNESS}EXPLAIN (ANALYZE, BUFFERS, VERBOSE, SETTINGS) {sql}"
        ))
        .load(conn)
        .await
        .expect("explain");
        let _ = writeln!(out, "### {title}\n\n```");
        for l in lines {
            let _ = writeln!(out, "{}", l.line);
        }
        let _ = writeln!(out, "```\n");
    }
    out
}

fn short(query: &str) -> String {
    let flat: String = query.split_whitespace().collect::<Vec<_>>().join(" ");
    flat.chars()
        .take(130)
        .collect::<String>()
        .replace('|', "\\|")
}

fn report(c: &Capture) -> String {
    let mut out = String::new();
    let total_b = c.total_buffers();
    let total_c = c.total_calls();
    let (reg_c, reg_b) = c.registration();
    let wal: i64 = c.window.iter().map(|s| s.wal_bytes).sum();
    let temp: i64 = c.window.iter().map(|s| s.temp_written).sum();
    let hit: i64 = c.window.iter().map(|s| s.hit).sum();
    let read: i64 = c.window.iter().map(|s| s.read).sum();
    let pct = |part: i64, whole: i64| {
        if whole == 0 {
            0.0
        } else {
            100.0 * part as f64 / whole as f64
        }
    };
    let _ = writeln!(out, "## {} registered schedules\n", c.n);
    let _ = writeln!(
        out,
        "Heap {} bytes, TOAST {} bytes. The converging tick sent {} statements.\n",
        c.heap_bytes, c.toast_bytes, c.converge_calls
    );
    let _ = writeln!(
        out,
        "| ticks | total buffers | hit | read | total calls | calls per tick | WAL bytes | temp blocks written |"
    );
    let _ = writeln!(out, "|--:|--:|--:|--:|--:|--:|--:|--:|");
    let _ = writeln!(
        out,
        "| {TICKS} | {total_b} | {hit} | {read} | {total_c} | {:.1} | {wal} | {temp} |\n",
        total_c as f64 / TICKS as f64
    );
    let _ = writeln!(
        out,
        "Registration reads: {reg_c} calls ({:.1}% of calls, {:.1} per tick), \
         {reg_b} buffers ({:.1}% of buffers).\n",
        pct(reg_c, total_c),
        reg_c as f64 / TICKS as f64,
        pct(reg_b, total_b)
    );
    let t = c.table;
    let _ = writeln!(
        out,
        "harvest_schedules over the window: seq_scan {}, seq_tup_read {}, idx_scan {}, \
         idx_tup_fetch {}, heap blocks {}, index blocks {}, TOAST blocks {}.\n",
        t.seq_scan,
        t.seq_tup_read,
        t.idx_scan,
        t.idx_tup_fetch,
        t.heap_blks,
        t.idx_blks,
        t.toast_blks
    );
    let _ = writeln!(
        out,
        "Full digest before the window `{}`, after `{}`. Normalized digest converged `{}`, \
         after the drift tick `{}`. The drift tick sent {} statements.\n",
        c.full_digest_before,
        c.full_digest_after,
        c.normalized_converged,
        c.normalized_drifted,
        c.drift_calls
    );
    let _ = writeln!(out, "### Top 10 by buffers\n");
    let _ = writeln!(
        out,
        "| buffers | % | calls | rows | statement |\n|--:|--:|--:|--:|---|"
    );
    for s in c.window.iter().take(10) {
        let _ = writeln!(
            out,
            "| {} | {:.1} | {} | {} | `{}` |",
            s.buffers(),
            pct(s.buffers(), total_b),
            s.calls,
            s.rows,
            short(&s.query)
        );
    }
    let mut by_calls: Vec<&Statement> = c.window.iter().collect();
    by_calls.sort_by(|a, b| b.calls.cmp(&a.calls).then_with(|| a.query.cmp(&b.query)));
    let _ = writeln!(out, "\n### Top 10 by calls\n");
    let _ = writeln!(
        out,
        "| calls | % | buffers | rows | statement |\n|--:|--:|--:|--:|---|"
    );
    for s in by_calls.iter().take(10) {
        let _ = writeln!(
            out,
            "| {} | {:.1} | {} | {} | `{}` |",
            s.calls,
            pct(s.calls, total_c),
            s.buffers(),
            s.rows,
            short(&s.query)
        );
    }
    let mut by_wal: Vec<&Statement> = c.window.iter().filter(|s| s.wal_bytes > 0).collect();
    by_wal.sort_by_key(|s| std::cmp::Reverse(s.wal_bytes));
    let _ = writeln!(out, "\n### Statements with WAL\n");
    if by_wal.is_empty() {
        let _ = writeln!(out, "None.");
    }
    for s in by_wal.iter().take(10) {
        let _ = writeln!(
            out,
            "- {} bytes, {} calls: `{}`",
            s.wal_bytes,
            s.calls,
            short(&s.query)
        );
    }
    out.push('\n');
    out
}

/// An idle tick sends a bounded number of statements, whatever the number of
/// registered schedules.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_idle_tick_sends_a_bounded_number_of_statements() {
    let (admin, _guard) = setup_server().await;
    let mut per_tick = Vec::new();
    for n in [20, 80] {
        let (name, url) = create_db(&admin, false).await;
        let backoff = ScheduleRegistrationBackoff::new();
        let schedules = Arc::new(fixture(n, 0));
        tick(&url, &schedules, &backoff).await;
        let mut conn = connect(&url).await;
        let before = table_counters(&mut conn).await;
        tick(&url, &schedules, &backoff).await;
        let after = table_counters(&mut conn).await;
        per_tick.push(after.idx_scan + after.seq_scan - before.idx_scan - before.seq_scan);
        drop(conn);
        drop_db(&admin, &name).await;
    }
    assert_eq!(
        per_tick[0], per_tick[1],
        "the scans of harvest_schedules per idle tick grew with the schedule count: {per_tick:?}"
    );
}

/// Measures every size and writes `<PERF_LABEL>-capture.txt` and
/// `<PERF_LABEL>-explain.txt` under [`ARTIFACT_DIR`].
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "evidence capture: run by hand, see docs/performance-scheduler-registration-pass.md"]
async fn zz_capture_scheduler_registration_pass_evidence() {
    let label = std::env::var("PERF_LABEL").unwrap_or_else(|_| "capture".to_string());
    let (admin, _guard) = setup_server().await;
    let mut out = String::new();
    let _ = writeln!(out, "# Scheduler registration pass capture: {label}\n");
    let _ = writeln!(
        out,
        "One shard, {TICKS} idle ticks of `tick_once_sharded_with_backoff`, \
         pg_stat_statements per database.\n"
    );
    let mut plans = String::new();
    for n in SIZES {
        let (c, plan) = capture(&admin, n).await;
        out.push_str(&report(&c));
        let _ = writeln!(plans, "## {n} registered schedules\n");
        plans.push_str(&plan);
    }
    let dir = std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
        .parent()
        .and_then(std::path::Path::parent)
        .expect("the crate has a parent")
        .join(ARTIFACT_DIR);
    std::fs::create_dir_all(&dir).expect("create the artifact directory");
    std::fs::write(dir.join(format!("{label}-capture.txt")), &out).expect("write the capture");
    std::fs::write(dir.join(format!("{label}-explain.txt")), &plans).expect("write the plans");
    println!("{out}");
}
