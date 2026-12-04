//! Ledger evidence for the consolidation dispatcher on Postgres.
//!
//! One firing of `agent_consolidate_all` lists the running agents of each
//! scheduled kind. It loads the episode log of each agent. For each agent
//! with a pending episode, `postgres::Directory::last_pass` reads the newest
//! consolidation pass of the agent. A firing therefore sends one last-pass
//! read for each due agent.
//!
//! The capture seeds a production-shaped history at three lengths. It then
//! starts one firing through `postgres::consolidate_all` and lets a worker
//! run it. The worker connects as its own role, so `pg_stat_statements`
//! keeps the statements of the firing apart from the statements of the
//! harness. The capture writes its artifacts to
//! `docs/perf-artifacts/consolidation-last-pass/`.
//!
//! `HARVEST_TEST_DATABASE_URL` is an admin URL of a server that preloads
//! `pg_stat_statements`. Without it the capture starts a Postgres container.
//! `LEDGER_ARM` names the artifact files, `before` or `after`.

#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    clippy::too_many_lines,
    clippy::cast_precision_loss
)]

mod common;

use std::collections::BTreeMap;
use std::fmt::Write as _;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

use autumn_harvest::worker::{DbPool, Worker, WorkerRuntimeConfig};
use autumn_harvest::{HarvestBuilder, ShardId, WorkerConfig, migrate};
use autumn_harvest_agent::consolidate::episode_scope;
use autumn_harvest_agent::consolidate_all::{ConsolidateAll, DispatchReport};
use autumn_harvest_agent::episode::{Episode, EpisodeSettings, EpisodeStore};
use autumn_harvest_agent::postgres::{self, PostgresAgents, RunState};
use autumn_harvest_agent::stores::{PostgresEpisodeStore, PostgresMemoryStore};
use autumn_harvest_agent::{
    AgentHarness, AgentId, AgentMemory, AgentProfile, AgentStop, ChatRequest, ChatRole,
    ContentPart, EditKey,
};
use common::{Reply, TryFnModel, answer};
use diesel::QueryableByName;
use diesel::sql_types::{BigInt, Text};
use diesel_async::pooled_connection::AsyncDieselConnectionManager;
use diesel_async::{AsyncConnection, AsyncPgConnection, RunQueryDsl, SimpleAsyncConnection};
use testcontainers::{ContainerAsync, ImageExt};
use testcontainers_modules::postgres::Postgres;
use testcontainers_modules::testcontainers::runners::AsyncRunner;

/// The scheduled kinds of the fixture.
const KINDS: [&str; 4] = ["support", "research", "ops", "triage"];

/// The running agents of the fixture, spread over [`KINDS`].
const AGENTS: u32 = 1_000;

/// One agent in this many has no pending episode, so it is idle.
const IDLE_EVERY: u32 = 5;

/// One agent in this many has a pass that still runs.
const RUNNING_PASS_EVERY: u32 = 50;

/// Dispatcher firings per day of history: one every five minutes.
const FIRES_PER_DAY: u32 = 288;

/// Passes that each firing of the history started.
const PASSES_PER_FIRE: u32 = 4;

/// Background runs per day of history. They carry other attributes.
const BACKGROUND_PER_DAY: u32 = 20_000;

/// The history lengths of the capture, in days.
const DAYS: [u32; 3] = [7, 30, 90];

/// The role that the worker connects as.
const WORKER_ROLE: &str = "ledger_worker";

/// The queue of the fixture.
const QUEUE: &str = "consolidation-ledger";

/// How long the capture waits for the firing.
const LIMIT: Duration = Duration::from_secs(300);

/// The SQL that `execution::latest_with_search_attrs` sends, with literal
/// values. Diesel binds the workflow name, the attributes, the state and the
/// limit.
fn search_attrs_read_sql(agent: &str) -> String {
    format!(
        "SELECT \"harvest_workflow_executions\".\"state\", \
                \"harvest_workflow_executions\".\"started_at\" \
         FROM \"harvest_workflow_executions\" \
         WHERE ((\"harvest_workflow_executions\".\"workflow_name\" = 'agent_consolidate') \
           AND (\"harvest_workflow_executions\".\"search_attrs\" @> \
                '{{\"agent_consolidation_of\": \"{agent}\"}}'::jsonb)) \
         ORDER BY (\"harvest_workflow_executions\".\"state\" = 'RUNNING') DESC, \
                  \"harvest_workflow_executions\".\"started_at\" DESC \
         LIMIT 1"
    )
}

/// The history of one length. Every timestamp derives from `$NOW`, so two
/// arms of the capture seed the same rows.
///
/// - Background runs of `order_flow` start uniformly over the history.
/// - The dispatcher fired every five minutes and started
///   [`PASSES_PER_FIRE`] passes, round robin over the agents.
/// - One ended agent of each slot carries `agent_kind`, as a retired agent
///   does.
///
/// The runs go in in time order, as the engine writes them. So the passes of
/// one agent share heap pages with every other run of their era.
const SEED_SQL: &str = "
SELECT setseed(0.42);
CREATE TEMP TABLE seed AS
SELECT 'order_flow'::text AS wn, 'bg-' || g AS wid,
       $NOW - ($DAYS * interval '1 day') * random() AS st,
       jsonb_build_object('customer', 'c' || (g % 5000)) AS attrs
FROM generate_series(1, $DAYS * $BACKGROUND) g
UNION ALL
SELECT 'agent_consolidate', 'pass-' || f || '-' || p,
       $NOW - ($DAYS * interval '1 day') + (f::float8 / $FIRES) * interval '1 day',
       jsonb_build_object('agent_consolidation_of',
          (ARRAY['support','research','ops','triage'])[1 + ((f * $PASSES + p) % $AGENTS) % 4]
          || '/a-' || ((f * $PASSES + p) % $AGENTS))
FROM generate_series(0, $DAYS * $FIRES - 1) f, generate_series(0, $PASSES - 1) p
UNION ALL
SELECT 'agent', (ARRAY['support','research','ops','triage'])[1 + g % 4] || '/old-' || g,
       $NOW - ($DAYS * interval '1 day') * random(),
       jsonb_build_object('agent_kind', (ARRAY['support','research','ops','triage'])[1 + g % 4],
                          'agent_status', 'ended')
FROM generate_series(0, $AGENTS - 1) g;
INSERT INTO harvest_workflow_executions
    (id, workflow_name, workflow_id, shard_id, state, input, started_at, created_at,
     completed_at, search_attrs)
SELECT gen_random_uuid(), wn, wid, 0, 'COMPLETED', '{}', st, st, st + interval '3 min', attrs
FROM seed ORDER BY st;
DROP TABLE seed;
INSERT INTO harvest_workflow_executions
    (id, workflow_name, workflow_id, shard_id, state, input, started_at, created_at,
     search_attrs)
SELECT gen_random_uuid(), 'agent',
       (ARRAY['support','research','ops','triage'])[1 + g % 4] || '/a-' || g, 0, 'RUNNING', '{}',
       $NOW - ($DAYS * interval '1 day'), $NOW - ($DAYS * interval '1 day'),
       jsonb_build_object('agent_kind', (ARRAY['support','research','ops','triage'])[1 + g % 4],
                          'agent_status', 'idle')
FROM generate_series(0, $AGENTS - 1) g;
UPDATE harvest_workflow_executions e SET state = 'RUNNING', completed_at = NULL
FROM (SELECT DISTINCT ON (search_attrs -> 'agent_consolidation_of') id
        FROM harvest_workflow_executions
       WHERE workflow_name = 'agent_consolidate'
       ORDER BY search_attrs -> 'agent_consolidation_of', started_at DESC) newest
WHERE e.id = newest.id
  AND split_part(e.search_attrs ->> 'agent_consolidation_of', '-', 2)::int % $RUNNING_EVERY = 7;
";

/// The agent ids of the fixture.
fn agent_ids() -> Vec<AgentId> {
    (0..AGENTS)
        .map(|n| AgentId::new(KINDS[(n % 4) as usize], &format!("a-{n}")).unwrap())
        .collect()
}

/// An admin URL, and the container that serves it, if any.
async fn server() -> (String, Option<ContainerAsync<Postgres>>) {
    if let Ok(url) = std::env::var("HARVEST_TEST_DATABASE_URL") {
        return (url, None);
    }
    let container = Postgres::default()
        .with_tag("16")
        .with_cmd(["-c", "shared_preload_libraries=pg_stat_statements"])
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
}

/// `url` with another user and database.
fn with_user_and_db(url: &str, user: &str, password: &str, db: &str) -> String {
    let (scheme, rest) = url.split_once("://").expect("a URL with a scheme");
    let host = rest.rsplit_once('@').map_or(rest, |(_, host)| host);
    let host = host.split_once('/').map_or(host, |(host, _)| host);
    format!("{scheme}://{user}:{password}@{host}/{db}")
}

fn pool(url: &str) -> DbPool {
    let manager = AsyncDieselConnectionManager::<AsyncPgConnection>::new(url);
    deadpool::managed::Pool::builder(manager)
        .max_size(8)
        .build()
        .expect("pool")
}

/// Create the database `name` and migrate it. Return its admin URL.
async fn fresh_database(admin: &str, name: &str) -> String {
    let mut conn = AsyncPgConnection::establish(admin).await.expect("connect");
    for statement in [
        format!("DROP DATABASE IF EXISTS {name} WITH (FORCE)"),
        format!("CREATE DATABASE {name}"),
    ] {
        conn.batch_execute(&statement)
            .await
            .expect("create the database");
    }
    conn.batch_execute(&format!(
        "DO $$ BEGIN
           IF NOT EXISTS (SELECT 1 FROM pg_roles WHERE rolname = '{WORKER_ROLE}') THEN
             CREATE ROLE {WORKER_ROLE} LOGIN SUPERUSER PASSWORD '{WORKER_ROLE}';
           END IF;
         END $$;"
    ))
    .await
    .expect("create the worker role");
    let (_, rest) = admin.split_once("://").expect("a URL with a scheme");
    let userinfo = rest.rsplit_once('@').map(|(info, _)| info);
    let (user, password) = userinfo
        .and_then(|info| info.split_once(':'))
        .unwrap_or(("postgres", "postgres"));
    let url = with_user_and_db(admin, user, password, name);
    let mut conn = AsyncPgConnection::establish(&url).await.expect("connect");
    migrate::apply_to_connection(&mut conn, &migrate::embedded())
        .await
        .expect("migrate");
    conn.batch_execute("CREATE EXTENSION IF NOT EXISTS pg_stat_statements")
        .await
        .expect("pg_stat_statements must be in shared_preload_libraries");
    url
}

/// Seed the history of `days` days at the fixed time `now`.
async fn seed(conn: &mut AsyncPgConnection, days: u32, now: &str) {
    let sql = SEED_SQL
        .replace("$NOW", &format!("timestamptz '{now}'"))
        .replace("$DAYS", &days.to_string())
        .replace("$BACKGROUND", &BACKGROUND_PER_DAY.to_string())
        .replace("$FIRES", &FIRES_PER_DAY.to_string())
        .replace("$PASSES", &PASSES_PER_FIRE.to_string())
        .replace("$AGENTS", &AGENTS.to_string())
        .replace("$RUNNING_EVERY", &RUNNING_PASS_EVERY.to_string());
    conn.batch_execute(&sql).await.expect("seed the history");
}

/// Give each agent that is not idle one pending episode.
async fn seed_episodes(store: &PostgresEpisodeStore) {
    for (n, id) in agent_ids().into_iter().enumerate() {
        if n as u32 % IDLE_EVERY == 0 {
            continue;
        }
        let episode = Episode {
            id: format!("seed:{id}:s1"),
            text: format!("the last op of {id}"),
            stop: AgentStop::Completed,
            at_ms: 1_000 + n as i64,
            labels: std::collections::BTreeSet::new(),
        };
        store
            .append(
                &episode_scope(&id),
                &EditKey::new(format!("seed-{id}")),
                episode,
                64,
            )
            .await
            .expect("append the seed episode");
    }
}

/// The text of every user message of a request.
fn user_text(request: &ChatRequest) -> String {
    request
        .messages
        .iter()
        .filter(|message| message.role == ChatRole::User)
        .flat_map(|message| message.content.iter())
        .filter_map(|part| match part {
            ContentPart::Text(text) => Some(text.clone()),
            _ => None,
        })
        .collect::<Vec<_>>()
        .join("\n")
}

/// A model that gives one fact per episode to a pass.
fn model() -> Arc<TryFnModel> {
    TryFnModel::new(|request: &ChatRequest| -> Reply {
        let ids: Vec<String> = user_text(request)
            .split("<episode id=\"")
            .skip(1)
            .filter_map(|rest| rest.split('"').next().map(str::to_owned))
            .collect();
        let facts: Vec<serde_json::Value> = ids
            .iter()
            .map(|id| {
                serde_json::json!({
                    "subject": "agent", "relation": "handled", "object": "an op",
                    "episodes": [id],
                })
            })
            .collect();
        answer(&serde_json::json!({ "facts": facts }).to_string(), 1)
    })
}

/// A running worker. Dropping it stops the worker.
struct Running {
    worker: Arc<Worker>,
    handle: tokio::task::JoinHandle<()>,
}

impl Drop for Running {
    fn drop(&mut self) {
        self.worker.shutdown();
        self.handle.abort();
    }
}

/// Start a worker whose directory and stores read `worker_url`.
fn run_worker(worker_url: &str) -> Running {
    let worker_pool = pool(worker_url);
    let pg = PostgresAgents::single(worker_pool.clone()).with_queue(QUEUE);
    let mut harness = AgentHarness::new(model())
        .memory(Arc::new(PostgresMemoryStore::new(worker_pool.clone())))
        .episodes(Arc::new(PostgresEpisodeStore::new(worker_pool.clone())))
        .directory(Arc::new(postgres::Directory::new(pg)));
    for kind in KINDS {
        harness = harness.agent(
            AgentProfile::new(kind)
                .memory(AgentMemory::Store)
                .episodes(EpisodeSettings::default()),
        );
    }
    let mut config = WorkerConfig::default()
        .with_queues([QUEUE, "default"])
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
        async move { worker.run(&worker_pool).await }
    });
    Running { worker, handle }
}

#[derive(QueryableByName)]
struct StatRow {
    #[diesel(sql_type = Text)]
    query: String,
    #[diesel(sql_type = BigInt)]
    calls: i64,
    #[diesel(sql_type = BigInt)]
    hit: i64,
    #[diesel(sql_type = BigInt)]
    read: i64,
    #[diesel(sql_type = BigInt)]
    rows: i64,
    #[diesel(sql_type = BigInt)]
    temp_written: i64,
    #[diesel(sql_type = BigInt)]
    wal_bytes: i64,
}

impl StatRow {
    const fn buffers(&self) -> i64 {
        self.hit + self.read
    }

    /// True for the last-pass read, before or after the change.
    fn is_last_pass(&self) -> bool {
        let generic = "SELECT \"harvest_workflow_executions\".\"state\", \
                       \"harvest_workflow_executions\".\"started_at\" \
                       FROM \"harvest_workflow_executions\"";
        self.query.starts_with(generic) || self.query.contains("'agent_consolidation_of'")
    }

    /// The first 130 characters of the statement, on one line.
    fn short(&self) -> String {
        let flat: String = self.query.split_whitespace().collect::<Vec<_>>().join(" ");
        flat.chars().take(130).collect()
    }
}

#[derive(QueryableByName)]
struct TableRow {
    #[diesel(sql_type = Text)]
    relname: String,
    #[diesel(sql_type = BigInt)]
    seq_scan: i64,
    #[diesel(sql_type = BigInt)]
    seq_tup_read: i64,
    #[diesel(sql_type = BigInt)]
    idx_scan: i64,
    #[diesel(sql_type = BigInt)]
    idx_tup_fetch: i64,
}

#[derive(QueryableByName)]
struct WaitRow {
    #[diesel(sql_type = Text)]
    wait: String,
}

#[derive(QueryableByName)]
struct PlanLine {
    #[diesel(sql_type = Text)]
    #[diesel(column_name = "QUERY PLAN")]
    line: String,
}

#[derive(QueryableByName)]
struct FixtureRow {
    #[diesel(sql_type = Text)]
    item: String,
    #[diesel(sql_type = BigInt)]
    value: i64,
}

/// The statements of the worker role in this database.
async fn worker_statements(conn: &mut AsyncPgConnection) -> Vec<StatRow> {
    diesel::sql_query(format!(
        "SELECT query, calls, shared_blks_hit AS hit, shared_blks_read AS read, rows, \
                temp_blks_written AS temp_written, wal_bytes::BIGINT AS wal_bytes \
         FROM pg_stat_statements \
         WHERE dbid = (SELECT oid FROM pg_database WHERE datname = current_database()) \
           AND userid = (SELECT oid FROM pg_roles WHERE rolname = '{WORKER_ROLE}')"
    ))
    .load(conn)
    .await
    .expect("read pg_stat_statements")
}

/// Explain `sql` with every option that the routine asks for.
async fn explain(conn: &mut AsyncPgConnection, sql: &str) -> String {
    let lines: Vec<PlanLine> = diesel::sql_query(format!(
        "EXPLAIN (ANALYZE, BUFFERS, VERBOSE, SETTINGS) {sql}"
    ))
    .load(conn)
    .await
    .expect("explain");
    lines.into_iter().fold(String::new(), |mut out, l| {
        out.push_str(&l.line);
        out.push('\n');
        out
    })
}

/// The shape of the seeded fixture.
async fn fixture_summary(conn: &mut AsyncPgConnection) -> Vec<FixtureRow> {
    diesel::sql_query(
        "SELECT 'runs' AS item, COUNT(*)::BIGINT AS value FROM harvest_workflow_executions
         UNION ALL SELECT 'consolidation passes', COUNT(*) FROM harvest_workflow_executions
           WHERE workflow_name = 'agent_consolidate'
         UNION ALL SELECT 'running passes', COUNT(*) FROM harvest_workflow_executions
           WHERE workflow_name = 'agent_consolidate' AND state = 'RUNNING'
         UNION ALL SELECT 'running agents', COUNT(*) FROM harvest_workflow_executions
           WHERE workflow_name = 'agent' AND state = 'RUNNING'
         UNION ALL SELECT 'most passes of one agent', MAX(n) FROM (
           SELECT COUNT(*) AS n FROM harvest_workflow_executions
            WHERE workflow_name = 'agent_consolidate'
            GROUP BY search_attrs -> 'agent_consolidation_of') per_agent
         UNION ALL SELECT 'runs heap pages', pg_relation_size('harvest_workflow_executions') / 8192",
    )
    .load(conn)
    .await
    .expect("fixture summary")
}

/// Sample the wait events of the worker role until `stop` is set.
async fn sample_waits(url: String, stop: Arc<AtomicBool>) -> BTreeMap<String, u64> {
    let mut conn = AsyncPgConnection::establish(&url).await.expect("connect");
    let mut counts = BTreeMap::new();
    while !stop.load(Ordering::SeqCst) {
        let rows: Vec<WaitRow> = diesel::sql_query(format!(
            "SELECT COALESCE(wait_event_type || ':' || wait_event, 'CPU') AS wait \
             FROM pg_stat_activity \
             WHERE usename = '{WORKER_ROLE}' AND state = 'active'"
        ))
        .load(&mut conn)
        .await
        .expect("sample pg_stat_activity");
        for row in rows {
            *counts.entry(row.wait).or_insert(0) += 1;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    counts
}

/// The capture of one history length.
async fn capture(admin: &str, days: u32, out: &mut String, plans: &mut String) {
    const NOW: &str = "2026-06-01 18:00:00+00";
    let name = format!("ledger_consolidation_{days}d");
    let url = fresh_database(admin, &name).await;
    let worker_url = with_user_and_db(&url, WORKER_ROLE, WORKER_ROLE, &name);
    let mut conn = AsyncPgConnection::establish(&url).await.expect("connect");
    seed(&mut conn, days, NOW).await;
    seed_episodes(&PostgresEpisodeStore::new(pool(&url))).await;
    conn.batch_execute("VACUUM ANALYZE")
        .await
        .expect("vacuum the fixture");

    let _ = writeln!(out, "## {days} days of history\n");
    out.push_str("| fixture | value |\n|---|--:|\n");
    for row in fixture_summary(&mut conn).await {
        let _ = writeln!(out, "| {} | {} |", row.item, row.value);
    }
    out.push('\n');

    // The client role starts the firing and waits for it.
    let client = PostgresAgents::single(pool(&url)).with_queue(QUEUE);
    let worker = run_worker(&worker_url);
    tokio::time::sleep(Duration::from_millis(500)).await;
    conn.batch_execute(
        "SELECT pg_stat_statements_reset(0, \
           (SELECT oid FROM pg_database WHERE datname = current_database()), 0); \
         SELECT pg_stat_reset();",
    )
    .await
    .expect("reset the statistics");
    let stop = Arc::new(AtomicBool::new(false));
    let sampler = tokio::spawn(sample_waits(url.clone(), Arc::clone(&stop)));

    let exec = postgres::consolidate_all(&client, &ConsolidateAll::new().max_passes(4))
        .await
        .expect("start the firing");
    let state = postgres::wait_run(&client, exec, LIMIT)
        .await
        .expect("wait for the firing");
    stop.store(true, Ordering::SeqCst);
    let waits = sampler.await.expect("the sampler");
    drop(worker);
    let RunState::Completed(value) = state else {
        panic!("the firing did not complete: {state:?}");
    };
    let report: DispatchReport = serde_json::from_value(value).expect("a dispatch report");
    let _ = writeln!(
        out,
        "Firing: listed {}, idle {}, running {}, due {}, unreadable {}, started {}, failed {}.\n",
        report.listed,
        report.idle,
        report.running,
        report.due,
        report.unreadable,
        report.started,
        report.failed
    );
    assert_eq!(report.unreadable, 0, "every agent must be readable");
    assert_eq!(report.failed, 0, "no pass may fail");

    let mut stats = worker_statements(&mut conn).await;
    let total_buffers: i64 = stats.iter().map(StatRow::buffers).sum();
    let total_calls: i64 = stats.iter().map(|s| s.calls).sum();
    let total_wal: i64 = stats.iter().map(|s| s.wal_bytes).sum();
    let total_temp: i64 = stats.iter().map(|s| s.temp_written).sum();
    let target: Vec<&StatRow> = stats.iter().filter(|s| s.is_last_pass()).collect();
    let target_buffers: i64 = target.iter().map(|s| s.buffers()).sum();
    let target_calls: i64 = target.iter().map(|s| s.calls).sum();
    let target_rows: i64 = target.iter().map(|s| s.rows).sum();
    out.push_str("| total buffers | total calls | WAL bytes | temp blocks written |\n");
    out.push_str("|--:|--:|--:|--:|\n");
    let _ = writeln!(
        out,
        "| {total_buffers} | {total_calls} | {total_wal} | {total_temp} |\n"
    );
    let _ = writeln!(
        out,
        "Last-pass read: {target_buffers} buffers ({:.1}% of buffers), {target_calls} calls \
         ({:.1}% of calls), {:.1} buffers per call, {target_rows} result rows.\n",
        100.0 * target_buffers as f64 / total_buffers.max(1) as f64,
        100.0 * target_calls as f64 / total_calls.max(1) as f64,
        target_buffers as f64 / target_calls.max(1) as f64,
    );

    stats.sort_by_key(|s| std::cmp::Reverse(s.buffers()));
    out.push_str(
        "### Top 10 by buffers\n\n| buffers | % | hit | read | calls | rows | statement |\n",
    );
    out.push_str("|--:|--:|--:|--:|--:|--:|---|\n");
    for s in stats.iter().take(10) {
        let _ = writeln!(
            out,
            "| {} | {:.1} | {} | {} | {} | {} | `{}` |",
            s.buffers(),
            100.0 * s.buffers() as f64 / total_buffers.max(1) as f64,
            s.hit,
            s.read,
            s.calls,
            s.rows,
            s.short()
        );
    }
    stats.sort_by_key(|s| std::cmp::Reverse(s.calls));
    out.push_str(
        "\n### Top 10 by calls\n\n| calls | % | buffers | statement |\n|--:|--:|--:|---|\n",
    );
    for s in stats.iter().take(10) {
        let _ = writeln!(
            out,
            "| {} | {:.1} | {} | `{}` |",
            s.calls,
            100.0 * s.calls as f64 / total_calls.max(1) as f64,
            s.buffers(),
            s.short()
        );
    }
    stats.sort_by_key(|s| std::cmp::Reverse(s.wal_bytes));
    out.push_str("\n### Top 10 by WAL bytes\n\n| WAL bytes | calls | statement |\n|--:|--:|---|\n");
    for s in stats.iter().take(10) {
        let _ = writeln!(out, "| {} | {} | `{}` |", s.wal_bytes, s.calls, s.short());
    }
    let spills: Vec<&StatRow> = stats.iter().filter(|s| s.temp_written > 0).collect();
    let _ = writeln!(
        out,
        "\nStatements with temp blocks written: {}.",
        spills.len()
    );
    for s in spills {
        let _ = writeln!(out, "- {} blocks: `{}`", s.temp_written, s.short());
    }

    let tables: Vec<TableRow> = diesel::sql_query(
        "SELECT relname::TEXT AS relname, seq_scan, seq_tup_read, \
                COALESCE(idx_scan, 0) AS idx_scan, COALESCE(idx_tup_fetch, 0) AS idx_tup_fetch \
         FROM pg_stat_user_tables \
         WHERE seq_scan + COALESCE(idx_scan, 0) > 0 \
         ORDER BY seq_tup_read DESC, idx_tup_fetch DESC LIMIT 10",
    )
    .load(&mut conn)
    .await
    .expect("read pg_stat_user_tables");
    out.push_str(
        "\n### pg_stat_user_tables by seq_tup_read (whole window, harness included)\n\n\
         | table | seq_scan | seq_tup_read | idx_scan | idx_tup_fetch |\n|---|--:|--:|--:|--:|\n",
    );
    for t in tables {
        let _ = writeln!(
            out,
            "| {} | {} | {} | {} | {} |",
            t.relname, t.seq_scan, t.seq_tup_read, t.idx_scan, t.idx_tup_fetch
        );
    }
    out.push_str(
        "\n### Wait events of the worker role (10 ms samples)\n\n| wait | samples |\n|---|--:|\n",
    );
    for (wait, n) in waits {
        let _ = writeln!(out, "| {wait} | {n} |");
    }
    out.push('\n');

    // A due agent with no running pass, and one whose pass still runs.
    for agent in ["support/a-4", "research/a-57"] {
        let _ = write!(
            plans,
            "-- {days} days: the search-attribute read of {agent} --\n{}\n",
            explain(&mut conn, &search_attrs_read_sql(agent)).await
        );
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "evidence capture: seeds up to 2M runs and drives one firing per size"]
async fn zz_capture_consolidation_last_pass_evidence() {
    let arm = std::env::var("LEDGER_ARM").unwrap_or_else(|_| "before".to_owned());
    let out_dir = std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
        .parent()
        .and_then(std::path::Path::parent)
        .expect("a workspace root")
        .join("docs/perf-artifacts/consolidation-last-pass");
    std::fs::create_dir_all(&out_dir).expect("create the artifact directory");
    let (admin, _container) = server().await;
    let mut out = format!(
        "# Consolidation dispatcher firing: {arm}\n\n\
         {AGENTS} running agents over {} kinds. One agent in {IDLE_EVERY} is idle. \
         The history fired every 5 minutes with {PASSES_PER_FIRE} passes. \
         {BACKGROUND_PER_DAY} background runs a day. The firing starts at most 4 passes.\n\n",
        KINDS.len()
    );
    let mut plans = String::new();
    for days in DAYS {
        capture(&admin, days, &mut out, &mut plans).await;
    }
    std::fs::write(out_dir.join(format!("{arm}-capture.md")), out).expect("write the capture");
    std::fs::write(out_dir.join(format!("{arm}-plans.txt")), plans).expect("write the plans");
}
