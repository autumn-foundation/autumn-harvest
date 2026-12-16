#![cfg(feature = "db")]
//! Evidence and guards for the mesh spend read (issue #2841).
//!
//! A `MeshBudget` reads the spend of its mesh before each model turn. The
//! agent crate calls `llm_ledger::spend_for_mesh` once per shard. The older
//! read, `spend_for_search_attrs`, found the runs of the mesh through the GIN
//! index on `search_attrs`. That index names every run of the mesh that
//! retention keeps, so the read fetched each of them from the heap. Its cost
//! grew with the history, while the answer stayed the same size.
//!
//! `spend_for_mesh` uses the invariant that a ledger row is never newer than
//! the end of its run. `idx_harvest_we_agent_mesh` finds the runs of the mesh
//! that are active, or that ended in the window. The statistics object
//! `harvest_we_agent_mesh_stats` gives the planner the share of each mesh,
//! because the planner reads no statistics from a partial index.
//!
//! Three tests:
//!
//! - [`mesh_spend_matches_the_search_attrs_read`] seeds the edge cases. It
//!   checks that both reads give the same spend for each mesh and window.
//! - [`mesh_spend_stays_flat_as_history_grows`] seeds a small fixture at
//!   three history lengths. It checks the plan, the estimate and that the
//!   buffers of the read stay flat.
//! - [`zz_capture_mesh_spend_window_evidence`] is `#[ignore]`d. It seeds the
//!   fixture of the issue at 7, 30 and 90 days and writes the artifacts in
//!   `docs/perf-artifacts/mesh-spend-window/`. `cargo xtask perf
//!   mesh-spend-window` runs it.

use std::fmt::Write as _;

use diesel::QueryableByName;
use diesel::sql_types::{BigInt, Double, Text};
use diesel_async::{AsyncConnection, AsyncPgConnection, RunQueryDsl, SimpleAsyncConnection};
use testcontainers::{ContainerAsync, ImageExt};
use testcontainers_modules::postgres::Postgres;
use testcontainers_modules::testcontainers::runners::AsyncRunner;

use autumn_harvest::llm_ledger::{
    LedgerTotal, SPEND_FOR_MESH_SQL, SPEND_FOR_SEARCH_ATTRS_SQL, spend_for_mesh,
    spend_for_search_attrs,
};

use crate::throwaway_db::ThrowawayDb;

/// The index that the migration builds.
const MESH_INDEX: &str = "idx_harvest_we_agent_mesh";

/// The statistics object that the migration builds.
const MESH_STATS: &str = "harvest_we_agent_mesh_stats";

/// The GIN index that the older read uses.
const SEARCH_INDEX: &str = "idx_harvest_we_search";

/// The window start of a daily budget: UTC midnight of the anchor day.
const DAY_START: &str = "2026-06-01T00:00:00Z";

/// The window start of a monthly budget.
const MONTH_START: &str = "2026-05-01T00:00:00Z";

/// One hour before the anchor. Only long runs and recent runs are in range.
const LATE_START: &str = "2026-06-01T17:00:00Z";

fn ts(text: &str) -> jiff::Timestamp {
    text.parse().expect("a valid timestamp")
}

fn attrs(mesh: &str) -> serde_json::Value {
    serde_json::json!({ "agent_mesh": mesh })
}

/// The admin URL of a Postgres server, and the container that serves it.
///
/// It is the `HARVEST_TEST_DATABASE_URL` server when that variable is set.
/// Otherwise it starts a Postgres 16 container, so that CI runs the checks.
/// Returns `None` only when neither is available. Keep the container alive
/// until each database on it is dropped.
async fn server() -> Option<(String, Option<ContainerAsync<Postgres>>)> {
    if let Ok(url) = std::env::var("HARVEST_TEST_DATABASE_URL") {
        return Some((url, None));
    }
    // The capture reads `pg_stat_statements`, which needs the preload.
    let container = match Postgres::default()
        .with_tag("16")
        .with_cmd(["-c", "shared_preload_libraries=pg_stat_statements"])
        .start()
        .await
    {
        Ok(c) => c,
        Err(e) => {
            eprintln!("no Postgres container: {e}");
            return None;
        }
    };
    let host = container.get_host().await.expect("container host");
    let port = container
        .get_host_port_ipv4(5432)
        .await
        .expect("container port");
    Some((
        format!("postgresql://postgres:postgres@{host}:{port}/postgres"),
        Some(container),
    ))
}

/// Read the spend of `mesh` both ways. Panic when they differ.
async fn both_reads(conn: &mut AsyncPgConnection, mesh: &str, since: &str) -> LedgerTotal {
    let new = spend_for_mesh(conn, mesh, ts(since))
        .await
        .expect("spend_for_mesh");
    let old = spend_for_search_attrs(conn, &attrs(mesh), ts(since))
        .await
        .expect("spend_for_search_attrs");
    assert_eq!(
        new, old,
        "the mesh read must equal the search-attribute read for {mesh} from {since}"
    );
    new
}

// ---------------------------------------------------------------------------
// Edge cases
// ---------------------------------------------------------------------------

/// The edge cases of the mesh read. Every run is in mesh `m` unless it says
/// otherwise. The timestamps are fixed, and each read names its window.
const EDGE_FIXTURE_SQL: &str = r#"
INSERT INTO harvest_workflow_executions
    (id, workflow_name, workflow_id, shard_id, state, input, started_at, created_at,
     completed_at, search_attrs, migrated_to_shard, migrated_at)
VALUES
    -- Active, with rows on both sides of the day start.
    ('20000000-0000-4000-8000-000000000001', 'agent_loop', 'm1', 0, 'RUNNING', '{}',
     '2026-05-30 00:00+00', '2026-05-30 00:00+00', NULL, '{"agent_mesh": "m"}', NULL, NULL),
    -- Ended exactly at the day start: it is in range, and its last row counts.
    ('20000000-0000-4000-8000-000000000002', 'agent_loop', 'm2', 0, 'COMPLETED', '{}',
     '2026-05-31 00:00+00', '2026-05-31 00:00+00', '2026-06-01 00:00+00',
     '{"agent_mesh": "m"}', NULL, NULL),
    -- Ended one microsecond before the day start: it counts in no daily window.
    ('20000000-0000-4000-8000-000000000003', 'agent_loop', 'm3', 0, 'COMPLETED', '{}',
     '2026-05-31 00:00+00', '2026-05-31 00:00+00', '2026-05-31 23:59:59.999999+00',
     '{"agent_mesh": "m"}', NULL, NULL),
    -- Unpriced calls: a NULL cost adds no cost.
    ('20000000-0000-4000-8000-000000000004', 'agent_loop', 'm4', 0, 'FAILED', '{}',
     '2026-06-01 04:00+00', '2026-06-01 04:00+00', '2026-06-01 05:00+00',
     '{"agent_mesh": "m"}', NULL, NULL),
    -- A staged shard-move copy and a sealed source: neither counts.
    ('20000000-0000-4000-8000-000000000005', 'agent_loop', 'm5', 0, 'MIGRATING', '{}',
     '2026-06-01 04:00+00', '2026-06-01 04:00+00', NULL, '{"agent_mesh": "m"}', NULL, NULL),
    ('20000000-0000-4000-8000-000000000006', 'agent_loop', 'm6', 0, 'MIGRATED', '{}',
     '2026-06-01 04:00+00', '2026-06-01 04:00+00', NULL, '{"agent_mesh": "m"}', 1, '2026-06-01 05:00+00'),
    -- Another mesh.
    ('20000000-0000-4000-8000-000000000007', 'agent_loop', 'x7', 0, 'RUNNING', '{}',
     '2026-06-01 04:00+00', '2026-06-01 04:00+00', NULL, '{"agent_mesh": "x"}', NULL, NULL),
    -- An array and an object under the key: `@>` matches neither.
    ('20000000-0000-4000-8000-000000000008', 'agent_loop', 'a8', 0, 'RUNNING', '{}',
     '2026-06-01 04:00+00', '2026-06-01 04:00+00', NULL, '{"agent_mesh": ["m"]}', NULL, NULL),
    ('20000000-0000-4000-8000-000000000009', 'agent_loop', 'o9', 0, 'RUNNING', '{}',
     '2026-06-01 04:00+00', '2026-06-01 04:00+00', NULL, '{"agent_mesh": {"m": 1}}', NULL, NULL),
    -- No attributes, and no attribute column at all.
    ('20000000-0000-4000-8000-00000000000a', 'order_flow', 'n10', 0, 'RUNNING', '{}',
     '2026-06-01 04:00+00', '2026-06-01 04:00+00', NULL, '{"customer": "m"}', NULL, NULL),
    ('20000000-0000-4000-8000-00000000000b', 'order_flow', 'n11', 0, 'RUNNING', '{}',
     '2026-06-01 04:00+00', '2026-06-01 04:00+00', NULL, NULL, NULL, NULL),
    -- A child run with more attributes than the mesh: it counts.
    ('20000000-0000-4000-8000-00000000000c', 'agent_loop', 'm12', 0, 'COMPLETED', '{}',
     '2026-06-01 06:00+00', '2026-06-01 06:00+00', '2026-06-01 07:00+00',
     '{"agent_mesh": "m", "agent_kind": "researcher"}', NULL, NULL),
    -- Its worker clock trails the database. The run ends 30 minutes before
    -- the day start by the worker clock, but its last row is recorded after it.
    ('20000000-0000-4000-8000-00000000000e', 'agent_loop', 'm14', 0, 'COMPLETED', '{}',
     '2026-05-31 20:00+00', '2026-05-31 20:00+00', '2026-05-31 23:30+00',
     '{"agent_mesh": "m"}', NULL, NULL),
    -- Ended in April: it counts in no window here.
    ('20000000-0000-4000-8000-00000000000d', 'agent_loop', 'm13', 0, 'COMPLETED', '{}',
     '2026-04-10 00:00+00', '2026-04-10 00:00+00', '2026-04-11 00:00+00',
     '{"agent_mesh": "m"}', NULL, NULL);

INSERT INTO harvest_llm_ledger
    (workflow_exec_id, event_id, call_index, activity_name, model,
     input_tokens, output_tokens, cost_usd_micros, latency_ms, recorded_at)
VALUES
    ('20000000-0000-4000-8000-000000000001', 1, 0, 'a', 'm', 1, 1, 1, 1, '2026-05-30 12:00+00'),
    ('20000000-0000-4000-8000-000000000001', 2, 0, 'a', 'm', 10, 10, 10, 1,
     '2026-05-31 23:59:59.999999+00'),
    ('20000000-0000-4000-8000-000000000001', 3, 0, 'a', 'm', 100, 100, 100, 1, '2026-06-01 00:00+00'),
    ('20000000-0000-4000-8000-000000000001', 4, 0, 'a', 'm', 1000, 1000, 1000, 1, '2026-06-01 17:30+00'),
    ('20000000-0000-4000-8000-000000000001', 4, 1, 'a', 'm', 2000, 2000, NULL, 1, '2026-06-01 17:30+00'),
    ('20000000-0000-4000-8000-000000000002', 1, 0, 'a', 'm', 3, 3, 3, 1, '2026-05-31 12:00+00'),
    ('20000000-0000-4000-8000-000000000002', 2, 0, 'a', 'm', 30, 30, 30, 1, '2026-06-01 00:00+00'),
    ('20000000-0000-4000-8000-000000000003', 1, 0, 'a', 'm', 5, 5, 5, 1,
     '2026-05-31 23:59:59.999999+00'),
    ('20000000-0000-4000-8000-000000000004', 1, 0, 'a', 'm', 7, 7, NULL, 1, '2026-06-01 04:30+00'),
    ('20000000-0000-4000-8000-000000000004', 1, 1, 'a', 'm', 7, 7, NULL, 1, '2026-06-01 04:30+00'),
    ('20000000-0000-4000-8000-000000000005', 1, 0, 'a', 'm', 11, 11, 11, 1, '2026-06-01 05:00+00'),
    ('20000000-0000-4000-8000-000000000006', 1, 0, 'a', 'm', 13, 13, 13, 1, '2026-06-01 05:00+00'),
    ('20000000-0000-4000-8000-000000000007', 1, 0, 'a', 'm', 17, 17, 17, 1, '2026-06-01 05:00+00'),
    ('20000000-0000-4000-8000-000000000008', 1, 0, 'a', 'm', 19, 19, 19, 1, '2026-06-01 05:00+00'),
    ('20000000-0000-4000-8000-000000000009', 1, 0, 'a', 'm', 23, 23, 23, 1, '2026-06-01 05:00+00'),
    ('20000000-0000-4000-8000-00000000000a', 1, 0, 'a', 'm', 29, 29, 29, 1, '2026-06-01 05:00+00'),
    ('20000000-0000-4000-8000-00000000000b', 1, 0, 'a', 'm', 31, 31, 31, 1, '2026-06-01 05:00+00'),
    ('20000000-0000-4000-8000-00000000000c', 1, 0, 'a', 'm', 37, 37, 37, 1, '2026-06-01 06:30+00'),
    ('20000000-0000-4000-8000-00000000000d', 1, 0, 'a', 'm', 41, 41, 41, 1, '2026-04-10 12:00+00'),
    ('20000000-0000-4000-8000-00000000000e', 1, 0, 'a', 'm', 43, 43, 43, 1, '2026-06-01 00:00:05+00');
"#;

#[tokio::test]
async fn mesh_spend_matches_the_search_attrs_read() {
    let Some((admin_url, _container)) = server().await else {
        eprintln!("SKIP: no HARVEST_TEST_DATABASE_URL and no Postgres container");
        return;
    };
    let db = ThrowawayDb::create_on(&admin_url, "mesh_spend_eq").await;
    let mut conn = AsyncPgConnection::establish(&db.url())
        .await
        .expect("connect to the test database");
    conn.batch_execute(EDGE_FIXTURE_SQL)
        .await
        .expect("seed the edge fixture");

    let mut reads = 0;
    for mesh in ["m", "x", "unknown"] {
        for since in [DAY_START, MONTH_START, LATE_START] {
            both_reads(&mut conn, mesh, since).await;
            reads += 1;
        }
    }

    // Pin the values, so that a vacuous pass is impossible. The daily window
    // of `m` sums m1 rows 3 to 4, m2 row 2, m4, m12 and m14. m14 counts
    // although its recorded end is before the day start: `completed_at`
    // takes the worker clock, and `recorded_at` takes the database clock.
    let day = both_reads(&mut conn, "m", DAY_START).await;
    assert_eq!(day.tokens, 200 + 2000 + 4000 + 60 + 28 + 74 + 86);
    assert_eq!(day.cost_usd_micros, 100 + 1000 + 30 + 37 + 43);
    // The monthly window adds m1 rows 1 to 2, m2 row 1 and m3.
    let month = both_reads(&mut conn, "m", MONTH_START).await;
    assert_eq!(month.tokens, day.tokens + 2 + 20 + 6 + 10);
    let late = both_reads(&mut conn, "m", LATE_START).await;
    assert_eq!(late.tokens, 2000 + 4000);
    let other = both_reads(&mut conn, "x", DAY_START).await;
    assert_eq!((other.tokens, other.cost_usd_micros), (34, 17));
    assert_eq!(
        both_reads(&mut conn, "unknown", DAY_START).await,
        LedgerTotal::default()
    );
    eprintln!("equivalence confirmed: {reads} mesh reads agree on the edge fixture");
}

// ---------------------------------------------------------------------------
// The fixture of the issue
// ---------------------------------------------------------------------------

/// The fixture of issue #2841, anchored at 2026-06-01 18:00 UTC.
///
/// - Mesh `support` starts 7,200 runs a day. Meshes `billing`, `research`,
///   `ops` and `triage` start 1,000 each. Background runs with other
///   attributes start 7,200. `$SCALE` divides each rate.
/// - 90% of the runs last 1 to 30 minutes, 7% 1 to 12 hours, and 3% 1 to 10
///   days. A run that has not ended by the anchor is `RUNNING`.
/// - Each agent run has 1 to 5 ledger rows, spread over its life.
///
/// The runs go in in time order, as the engine writes them. So the runs of
/// one mesh share heap pages with every other run of their era.
const SEED_SQL: &str = "
SELECT setseed(0.42);
CREATE TEMP TABLE seed_runs AS
SELECT g, m.mesh,
       timestamptz '2026-06-01 18:00:00+00' - ($DAYS * interval '1 day')
         + ((g + 0.5) / m.per_day) * interval '1 day' AS st,
       CASE WHEN random() < 0.90 THEN interval '1 min' * (1 + floor(random() * 30))
            WHEN random() < 0.97 THEN interval '1 hour' * (1 + floor(random() * 12))
            ELSE interval '1 day' * (1 + floor(random() * 10)) END AS dur,
       1 + floor(random() * 5)::int AS calls
FROM (VALUES ('support', 7200 / $SCALE), ('billing', 1000 / $SCALE),
             ('research', 1000 / $SCALE), ('ops', 1000 / $SCALE),
             ('triage', 1000 / $SCALE), (NULL, 7200 / $SCALE)) m(mesh, per_day),
     generate_series(0, $DAYS * m.per_day - 1) g;
INSERT INTO harvest_workflow_executions
    (id, workflow_name, workflow_id, shard_id, state, input, started_at, created_at,
     completed_at, search_attrs)
SELECT gen_random_uuid(),
       CASE WHEN mesh IS NULL THEN 'order_flow' ELSE 'agent_loop' END,
       coalesce(mesh, 'bg') || '-' || g, 0,
       CASE WHEN st + dur <= timestamptz '2026-06-01 18:00:00+00'
            THEN 'COMPLETED' ELSE 'RUNNING' END,
       '{}'::jsonb, st, st,
       CASE WHEN st + dur <= timestamptz '2026-06-01 18:00:00+00' THEN st + dur END,
       CASE WHEN mesh IS NULL THEN jsonb_build_object('customer', 'c' || (g % 5000))
            ELSE jsonb_build_object('agent_mesh', mesh, 'agent_kind', 'k' || (g % 7)) END
FROM seed_runs ORDER BY st;
INSERT INTO harvest_llm_ledger
    (workflow_exec_id, event_id, call_index, activity_name, model,
     input_tokens, output_tokens, cost_usd_micros, latency_ms, recorded_at)
SELECT e.id, 10 + c, 0, 'model_turn', 'model-a', 1000 + (c * 37) % 500, 200, 500, 900,
       e.started_at + (LEAST(coalesce(e.completed_at, timestamptz '2026-06-01 18:00:00+00'),
                             timestamptz '2026-06-01 18:00:00+00') - e.started_at)
                      * (c::float8 / r.calls)
FROM harvest_workflow_executions e
JOIN seed_runs r ON e.workflow_id = r.mesh || '-' || r.g
CROSS JOIN LATERAL generate_series(1, r.calls) c
ORDER BY 10;
DROP TABLE seed_runs;
";

/// Seed the fixture of the issue at one history length, then vacuum.
async fn seed(conn: &mut AsyncPgConnection, days: u32, scale: u32) {
    let sql = SEED_SQL
        .replace("$DAYS", &days.to_string())
        .replace("$SCALE", &scale.to_string());
    conn.batch_execute(&sql).await.expect("seed the fixture");
    conn.batch_execute("VACUUM ANALYZE harvest_workflow_executions")
        .await
        .expect("vacuum the runs");
    conn.batch_execute("VACUUM ANALYZE harvest_llm_ledger")
        .await
        .expect("vacuum the ledger");
}

#[derive(QueryableByName)]
struct PlanLine {
    #[diesel(sql_type = Text)]
    #[diesel(column_name = "QUERY PLAN")]
    line: String,
}

/// Run one `EXPLAIN` form of `sql` with the binds of a mesh read.
///
/// `spend_for_mesh` binds the mesh as a JSON string. `spend_for_search_attrs`
/// binds the attribute object. Both are unnamed statements, so the plan is a
/// custom plan for these values, as it is in the engine.
async fn explain(
    conn: &mut AsyncPgConnection,
    form: &str,
    sql: &str,
    bind: &serde_json::Value,
    since: &str,
) -> String {
    use jiff_diesel::ToDiesel as _;
    let lines: Vec<PlanLine> = diesel::sql_query(format!("{form} {sql}"))
        .bind::<diesel::sql_types::Jsonb, _>(bind)
        .bind::<diesel::sql_types::Timestamptz, _>(ts(since).to_diesel())
        .load(conn)
        .await
        .expect("explain the mesh read");
    lines.into_iter().fold(String::new(), |mut out, l| {
        out.push_str(&l.line);
        out.push('\n');
        out
    })
}

/// Explain the new read of `mesh` with `ANALYZE` and `BUFFERS`.
async fn explain_mesh(conn: &mut AsyncPgConnection, mesh: &str, since: &str) -> String {
    explain(
        conn,
        "EXPLAIN (ANALYZE, BUFFERS, TIMING OFF)",
        SPEND_FOR_MESH_SQL,
        &serde_json::Value::String(mesh.to_owned()),
        since,
    )
    .await
}

/// Explain the older read of `mesh` with `ANALYZE` and `BUFFERS`.
async fn explain_search_attrs(conn: &mut AsyncPgConnection, mesh: &str, since: &str) -> String {
    explain(
        conn,
        "EXPLAIN (ANALYZE, BUFFERS, TIMING OFF)",
        SPEND_FOR_SEARCH_ATTRS_SQL,
        &attrs(mesh),
        since,
    )
    .await
}

/// The value of `key=<n>` in `line`, if it is there.
fn field(line: &str, key: &str) -> Option<u64> {
    let start = line.find(key)? + key.len();
    let digits: String = line[start..]
        .chars()
        .take_while(char::is_ascii_digit)
        .collect();
    digits.parse().ok()
}

/// The shared buffers of the top node of a plan: hits plus reads.
fn top_buffers(plan: &str) -> u64 {
    let line = plan
        .lines()
        .find(|l| l.trim_start().starts_with("Buffers: shared"))
        .unwrap_or_else(|| panic!("the plan has no buffer line:\n{plan}"));
    field(line, "hit=").unwrap_or(0) + field(line, "read=").unwrap_or(0)
}

/// The estimated and the actual rows of the scan of the mesh index.
fn mesh_index_rows(plan: &str) -> (u64, u64) {
    let line = plan
        .lines()
        .find(|l| l.contains(MESH_INDEX) && l.contains("actual rows="))
        .unwrap_or_else(|| panic!("the plan does not scan {MESH_INDEX}:\n{plan}"));
    let estimated = field(line, " rows=").expect("an estimate");
    let actual = field(line, "actual rows=").expect("an actual row count");
    let loops = field(line, "loops=").unwrap_or(1);
    (estimated * loops, actual * loops)
}

#[derive(QueryableByName)]
struct ServerVersion {
    #[diesel(sql_type = BigInt)]
    version: i64,
}

/// The `server_version_num` of the server.
async fn server_version(conn: &mut AsyncPgConnection) -> i64 {
    diesel::sql_query("SELECT current_setting('server_version_num')::BIGINT AS version")
        .get_result::<ServerVersion>(conn)
        .await
        .expect("read the server version")
        .version
}

/// One history length of the plan guard.
struct Size {
    days: u32,
    new_buffers: u64,
    old_buffers: u64,
}

#[tokio::test]
async fn mesh_spend_stays_flat_as_history_grows() {
    // A tenth of the rates of the issue keeps the seed to a few seconds.
    const SCALE: u32 = 10;
    let Some((admin_url, _container)) = server().await else {
        eprintln!("SKIP: no HARVEST_TEST_DATABASE_URL and no Postgres container");
        return;
    };
    let mut sizes = Vec::new();
    for days in [7, 30, 90] {
        let db = ThrowawayDb::create_on(&admin_url, "mesh_spend_plan").await;
        let mut conn = AsyncPgConnection::establish(&db.url())
            .await
            .expect("connect to the test database");
        seed(&mut conn, days, SCALE).await;

        for mesh in ["support", "billing"] {
            for since in [DAY_START, LATE_START, MONTH_START] {
                both_reads(&mut conn, mesh, since).await;
            }
        }

        let plan = explain_mesh(&mut conn, "support", DAY_START).await;
        assert!(
            plan.contains(MESH_INDEX),
            "{days} days: the mesh read must use {MESH_INDEX}:\n{plan}"
        );
        assert!(
            !plan.contains(SEARCH_INDEX),
            "{days} days: the mesh read must not scan the GIN index:\n{plan}"
        );
        // Postgres 14 builds statistics on expressions. Without them the
        // planner guesses the share of the mesh, and on a short history it
        // probes the ledger once for each run.
        if server_version(&mut conn).await >= 140_000 {
            let (estimated, actual) = mesh_index_rows(&plan);
            assert!(
                estimated * 2 >= actual && estimated <= actual * 2,
                "{days} days: {MESH_STATS} must keep the estimate within 2x \
                 ({estimated} estimated, {actual} actual):\n{plan}"
            );
        }
        let old = explain_search_attrs(&mut conn, "support", DAY_START).await;
        sizes.push(Size {
            days,
            new_buffers: top_buffers(&plan),
            old_buffers: top_buffers(&old),
        });
    }

    let mut report = String::new();
    for s in &sizes {
        let _ = writeln!(
            report,
            "{} days: mesh read {} buffers, search-attribute read {} buffers",
            s.days, s.new_buffers, s.old_buffers
        );
    }
    eprint!("{report}");
    let (first, last) = (&sizes[0], &sizes[sizes.len() - 1]);
    // The history grows 13-fold. The runs in the window do not.
    assert!(
        last.new_buffers <= first.new_buffers * 2,
        "the mesh read must stay flat as the history grows:\n{report}"
    );
    assert!(
        last.old_buffers >= first.old_buffers * 5,
        "the fixture must make the older read grow, or this guard proves nothing:\n{report}"
    );
}

// ---------------------------------------------------------------------------
// Evidence capture
// ---------------------------------------------------------------------------

/// The plain form of the index of the migration.
const MESH_INDEX_SQL: &str = "CREATE INDEX idx_harvest_we_agent_mesh \
     ON harvest_workflow_executions \
        ((search_attrs -> 'agent_mesh'), (COALESCE(completed_at, 'infinity'::timestamptz))) \
     WHERE (search_attrs -> 'agent_mesh') IS NOT NULL";

/// The statistics object of the migration.
const MESH_STATS_SQL: &str = "CREATE STATISTICS harvest_we_agent_mesh_stats (mcv, dependencies) \
     ON (search_attrs -> 'agent_mesh'), (COALESCE(completed_at, 'infinity'::timestamptz)) \
     FROM harvest_workflow_executions";

/// The reads of one capture: each mesh and window, five times each.
const CAPTURE_READS: [(&str, &str); 4] = [
    ("support", DAY_START),
    ("billing", DAY_START),
    ("support", LATE_START),
    ("support", MONTH_START),
];

/// Calls of each read in one capture.
const CALLS_PER_READ: usize = 5;

/// Agent runs that the write-cost probe starts and completes.
const PROBE_RUNS: i64 = 10_000;

#[derive(QueryableByName)]
struct StatRow {
    #[diesel(sql_type = BigInt)]
    calls: i64,
    #[diesel(sql_type = BigInt)]
    buffers: i64,
    #[diesel(sql_type = Double)]
    mean_ms: f64,
}

#[derive(QueryableByName)]
struct WalRow {
    #[diesel(sql_type = BigInt)]
    wal_bytes: i64,
}

#[derive(QueryableByName)]
struct FixtureRow {
    #[diesel(sql_type = Text)]
    item: String,
    #[diesel(sql_type = BigInt)]
    value: i64,
}

/// Reset `pg_stat_statements` for this database.
async fn reset_statements(conn: &mut AsyncPgConnection) {
    conn.batch_execute(
        "SELECT pg_stat_statements_reset(0, \
         (SELECT oid FROM pg_database WHERE datname = current_database()), 0)",
    )
    .await
    .expect("pg_stat_statements_reset");
}

/// The `pg_stat_statements` row of the read whose text contains `needle`.
async fn statement(conn: &mut AsyncPgConnection, needle: &str) -> StatRow {
    diesel::sql_query(
        "SELECT calls, (shared_blks_hit + shared_blks_read) AS buffers, \
                mean_exec_time AS mean_ms \
         FROM pg_stat_statements \
         WHERE dbid = (SELECT oid FROM pg_database WHERE datname = current_database()) \
           AND query LIKE $1 AND query NOT LIKE '%EXPLAIN%'",
    )
    .bind::<Text, _>(format!("%{needle}%"))
    .get_result(conn)
    .await
    .expect("one statement row")
}

/// Run each capture read with the new or the older read. Return one row each.
async fn capture_reads(conn: &mut AsyncPgConnection, label: &str, new: bool) -> String {
    let mut out = String::new();
    for (mesh, since) in CAPTURE_READS {
        reset_statements(conn).await;
        for _ in 0..CALLS_PER_READ {
            if new {
                spend_for_mesh(conn, mesh, ts(since))
                    .await
                    .expect("spend_for_mesh");
            } else {
                spend_for_search_attrs(conn, &attrs(mesh), ts(since))
                    .await
                    .expect("spend_for_search_attrs");
            }
        }
        let needle = if new {
            "COALESCE(e.completed_at"
        } else {
            "search_attrs @>"
        };
        let row = statement(conn, needle).await;
        let per_call = row.buffers / row.calls.max(1);
        let _ = writeln!(
            out,
            "{label}|{mesh}|{since}|{}|{per_call}|{:.2}",
            row.calls, row.mean_ms
        );
    }
    out
}

/// Start and complete `PROBE_RUNS` agent runs. Return the WAL bytes.
///
/// `pg_stat_statements` replaces each constant with a parameter, so the
/// filter matches the statement shape, not the probe tag.
async fn write_probe(conn: &mut AsyncPgConnection, tag: &str) -> i64 {
    reset_statements(conn).await;
    conn.batch_execute(&format!(
        "INSERT INTO harvest_workflow_executions
             (id, workflow_name, workflow_id, shard_id, state, input, started_at, created_at,
              search_attrs)
         SELECT gen_random_uuid(), 'agent_loop', 'probe-{tag}-' || g, 0, 'RUNNING', '{{}}',
                now(), now(), jsonb_build_object('agent_mesh', 'support', 'agent_kind', 'k')
         FROM generate_series(1, {PROBE_RUNS}) g;
         UPDATE harvest_workflow_executions SET state = 'COMPLETED', completed_at = now()
         WHERE workflow_id LIKE 'probe-{tag}-%';"
    ))
    .await
    .expect("run the write probe");
    diesel::sql_query(
        "SELECT COALESCE(SUM(wal_bytes), 0)::BIGINT AS wal_bytes FROM pg_stat_statements \
         WHERE dbid = (SELECT oid FROM pg_database WHERE datname = current_database()) \
           AND (query LIKE '%INSERT INTO harvest_workflow_executions%' \
                OR query LIKE '%UPDATE harvest_workflow_executions%')",
    )
    .get_result::<WalRow>(conn)
    .await
    .expect("read the probe WAL")
    .wal_bytes
}

/// The shape of the seeded fixture.
async fn fixture_summary(conn: &mut AsyncPgConnection, days: u32) -> String {
    let rows: Vec<FixtureRow> = diesel::sql_query(
        "SELECT 'runs' AS item, COUNT(*)::BIGINT AS value FROM harvest_workflow_executions
         UNION ALL SELECT 'ledger rows', COUNT(*) FROM harvest_llm_ledger
         UNION ALL SELECT 'support runs', COUNT(*) FROM harvest_workflow_executions
           WHERE search_attrs @> '{\"agent_mesh\": \"support\"}'
         UNION ALL SELECT 'support runs that can hold a row in the daily window', COUNT(*)
           FROM harvest_workflow_executions
           WHERE search_attrs @> '{\"agent_mesh\": \"support\"}'
             AND COALESCE(completed_at, 'infinity') >= '2026-06-01 00:00+00'
         UNION ALL SELECT 'runs heap pages', pg_relation_size('harvest_workflow_executions') / 8192
         UNION ALL SELECT 'mesh index bytes', pg_relation_size('idx_harvest_we_agent_mesh')",
    )
    .load(conn)
    .await
    .expect("fixture summary");
    let mut out = String::new();
    for r in rows {
        let _ = writeln!(out, "{days} days|{}|{}", r.item, r.value);
    }
    out
}

#[tokio::test]
#[ignore = "evidence capture: seeds up to 1.66M runs and 3M ledger rows"]
async fn zz_capture_mesh_spend_window_evidence() {
    let out_dir = std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
        .parent()
        .and_then(std::path::Path::parent)
        .expect("crates/autumn-harvest/ has a workspace-root parent")
        .join("docs")
        .join("perf-artifacts")
        .join("mesh-spend-window");
    std::fs::create_dir_all(&out_dir).expect("create the artifact directory");

    let mut fixture = String::from("history|item|value\n");
    let mut reads = String::from("arm|mesh|since|calls|buffers_per_call|mean_ms\n");
    let mut writes = String::from("history|arm|agent runs|wal_bytes\n");
    let mut plans = String::new();
    let mut agreed = 0;
    let Some((admin_url, _container)) = server().await else {
        eprintln!("no database reachable; nothing captured");
        return;
    };
    for days in [7, 30, 90] {
        let db = ThrowawayDb::create_on(&admin_url, "mesh_spend_capture").await;
        let mut conn = AsyncPgConnection::establish(&db.url())
            .await
            .expect("connect to the capture database");
        conn.batch_execute("CREATE EXTENSION IF NOT EXISTS pg_stat_statements")
            .await
            .expect("pg_stat_statements must be in shared_preload_libraries");
        seed(&mut conn, days, 1).await;
        fixture.push_str(&fixture_summary(&mut conn, days).await);

        for (mesh, since) in CAPTURE_READS {
            both_reads(&mut conn, mesh, since).await;
            agreed += 1;
        }

        // After: the schema as migrated.
        let _ = write!(
            plans,
            "-- {days} days, after: SPEND_FOR_MESH_SQL, support, daily --\n{}\n",
            explain_mesh(&mut conn, "support", DAY_START).await
        );
        reads.push_str(&capture_reads(&mut conn, &format!("{days}d after"), true).await);

        // Before: the schema and the read of trunk-dev.
        conn.batch_execute(&format!(
            "DROP STATISTICS {MESH_STATS}; DROP INDEX {MESH_INDEX}; \
             ANALYZE harvest_workflow_executions"
        ))
        .await
        .expect("drop the index");
        let _ = write!(
            plans,
            "-- {days} days, before: SPEND_FOR_SEARCH_ATTRS_SQL, support, daily --\n{}\n",
            explain_search_attrs(&mut conn, "support", DAY_START).await
        );
        reads.push_str(&capture_reads(&mut conn, &format!("{days}d before"), false).await);

        // The write cost, after both reads so that neither read sees the
        // probe runs.
        let wal_without = write_probe(&mut conn, "without").await;
        let _ = writeln!(
            writes,
            "{days} days|without index|{PROBE_RUNS}|{wal_without}"
        );
        conn.batch_execute(&format!("{MESH_INDEX_SQL}; {MESH_STATS_SQL}"))
            .await
            .expect("restore the index");
        let wal_with = write_probe(&mut conn, "with").await;
        let _ = writeln!(writes, "{days} days|with index|{PROBE_RUNS}|{wal_with}");
    }

    std::fs::write(out_dir.join("fixture.txt"), fixture).expect("write the fixture");
    std::fs::write(out_dir.join("reads.txt"), reads).expect("write the reads");
    std::fs::write(out_dir.join("writes.txt"), writes).expect("write the writes");
    std::fs::write(out_dir.join("plans.txt"), plans).expect("write the plans");
    eprintln!("equivalence confirmed: {agreed} mesh reads agree on the issue fixture");
    eprintln!("== done. Artifacts in {} ==", out_dir.display());
}
