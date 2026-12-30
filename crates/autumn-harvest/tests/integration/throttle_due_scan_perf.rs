#![cfg(feature = "db")]
//! The due read of the start-throttle scanner (issue #2835).
//!
//! The old read joined every deferred row to its bucket and filtered on the
//! token level. A tick over an exhausted backlog read every row to fire
//! nothing. The new read, `throttle::due_rows_sql`, starts at the ready
//! buckets and takes the expired rows from a partial index.
//! `docs/performance-start-throttle-due-scan.md` records the measurement.
//!
//! - [`the_due_read_picks_the_rows_of_the_old_read`] compares both reads over
//!   every bucket state, below and above the batch size.
//! - [`a_waiting_tick_reads_no_backlog_row`] bounds the buffers of a tick
//!   that fires nothing.
//! - [`a_row_with_no_bucket_waits_and_still_expires`] pins the one case where
//!   the two reads differ.
//! - [`zz_capture_throttle_due_scan_evidence`] is `#[ignore]`d. `cargo xtask
//!   perf start-throttle-due-scan` runs it.

use std::fmt::Write as _;

use diesel::QueryableByName;
use diesel::sql_types::{BigInt, Text};
use diesel_async::{AsyncConnection, AsyncPgConnection, RunQueryDsl, SimpleAsyncConnection};

use autumn_harvest::queue::effective_available_tokens_expr;
use autumn_harvest::telemetry::NoOpMetrics;
use autumn_harvest::throttle::{
    THROTTLE_FIRE_BATCH_SIZE, THROTTLE_FIRE_PER_KEY_CAP, due_rows_sql, fire_due_throttled_starts,
};

use testcontainers::{ContainerAsync, ImageExt};
use testcontainers_modules::postgres::Postgres;
use testcontainers_modules::testcontainers::runners::AsyncRunner;

use crate::throwaway_db::ThrowawayDb;

/// The due read before issue #2835, as the reference of the comparison.
///
/// It has one change: a row with no bucket is a candidate only when it is
/// expired. [`a_row_with_no_bucket_waits_and_still_expires`] covers why.
fn reference_sql() -> String {
    format!(
        "WITH candidates AS (
             SELECT t.id, t.deferred_at,
                    ROW_NUMBER() OVER (
                        PARTITION BY t.bucket_key ORDER BY t.deferred_at ASC
                    ) AS rn
             FROM harvest_start_throttle t
             LEFT JOIN harvest_rate_limit_buckets b ON b.key = t.bucket_key
             WHERE (t.expires_at IS NOT NULL AND t.expires_at < NOW())
                OR {} >= 1.0
         ),
         selected AS (
             SELECT id FROM candidates WHERE rn <= $1
             ORDER BY rn ASC, deferred_at ASC LIMIT $2
         )
         SELECT t.id, t.workflow_name, t.throttle_key, t.bucket_key, t.workflow_id,
                t.queue_name, t.input, t.start_options, t.expires_at, t.shard_id,
                t.deferred_at
         FROM harvest_start_throttle t
         JOIN selected s ON s.id = t.id
         ORDER BY t.deferred_at ASC
         FOR UPDATE OF t SKIP LOCKED",
        effective_available_tokens_expr("b")
    )
}

#[derive(QueryableByName)]
struct Picked {
    #[diesel(sql_type = Text)]
    bucket_key: String,
    #[diesel(sql_type = Text)]
    at: String,
}

#[derive(QueryableByName)]
struct PlanLine {
    #[diesel(sql_type = Text)]
    #[diesel(column_name = "QUERY PLAN")]
    line: String,
}

#[derive(QueryableByName)]
struct Count {
    #[diesel(sql_type = BigInt)]
    n: i64,
}

/// A migrated database. The guard drops in order, so the database goes before
/// its container.
struct Db {
    conn: AsyncPgConnection,
    _guard: (ThrowawayDb, Option<ContainerAsync<Postgres>>),
}

/// Create a migrated database on the `HARVEST_TEST_DATABASE_URL` server, or
/// in a Postgres container without that variable.
async fn db(prefix: &str) -> Db {
    let (admin_url, container) = if let Ok(url) = std::env::var("HARVEST_TEST_DATABASE_URL") {
        (url, None)
    } else {
        let container = Postgres::default()
            .with_tag("16")
            .start()
            .await
            .expect("start a Postgres container");
        let host = container.get_host().await.expect("container host");
        let port = container
            .get_host_port_ipv4(5432)
            .await
            .expect("container port");
        (
            format!("postgresql://postgres:postgres@{host}:{port}/postgres"),
            Some(container),
        )
    };
    let db = ThrowawayDb::create_on(&admin_url, prefix).await;
    let conn = AsyncPgConnection::establish(&db.url())
        .await
        .expect("connect to the database");
    Db {
        conn,
        _guard: (db, container),
    }
}

/// The rows that `sql` picks, in order. The read locks them, so it runs in a
/// transaction that rolls back.
///
/// Rows of one bucket can tie on `deferred_at`, and neither read orders a
/// tie. So a row counts by its bucket and its time, not by its id.
async fn picked(conn: &mut AsyncPgConnection, sql: &str) -> Vec<(String, String)> {
    conn.batch_execute("BEGIN").await.expect("begin");
    let rows: Vec<Picked> = diesel::sql_query(format!(
        "WITH due AS ({sql}) SELECT bucket_key, deferred_at::TEXT AS at FROM due"
    ))
    .bind::<BigInt, _>(THROTTLE_FIRE_PER_KEY_CAP)
    .bind::<BigInt, _>(THROTTLE_FIRE_BATCH_SIZE)
    .load(conn)
    .await
    .expect("run the due read");
    conn.batch_execute("ROLLBACK").await.expect("rollback");
    rows.into_iter().map(|r| (r.bucket_key, r.at)).collect()
}

/// `EXPLAIN (ANALYZE, BUFFERS)` of `sql`, in a transaction that rolls back.
async fn explain(conn: &mut AsyncPgConnection, sql: &str) -> String {
    conn.batch_execute("BEGIN").await.expect("begin");
    let plan: Vec<PlanLine> = diesel::sql_query(format!("EXPLAIN (ANALYZE, BUFFERS) {sql}"))
        .bind::<BigInt, _>(THROTTLE_FIRE_PER_KEY_CAP)
        .bind::<BigInt, _>(THROTTLE_FIRE_BATCH_SIZE)
        .load(conn)
        .await
        .expect("explain the due read");
    conn.batch_execute("ROLLBACK").await.expect("rollback");
    plan.into_iter().fold(String::new(), |mut out, l| {
        let _ = writeln!(out, "{}", l.line.trim_end());
        out
    })
}

/// The shared buffers of a plan: `hit` plus `read` of its top node.
fn buffers(plan: &str) -> i64 {
    let line = plan
        .lines()
        .find(|l| l.contains("Buffers: shared"))
        .expect("a buffers line");
    // A `, temp ...` part can follow the shared part.
    let shared = line.split(", temp").next().unwrap_or(line);
    ["hit=", "read="]
        .iter()
        .filter_map(|k| shared.split(k).nth(1))
        .map(|rest| {
            rest.split_whitespace()
                .next()
                .and_then(|n| n.parse::<i64>().ok())
                .expect("a buffer count")
        })
        .sum()
}

/// The number of rows that the top node of a plan returned.
fn rows_returned(plan: &str) -> &str {
    plan.lines()
        .next()
        .and_then(|l| l.rsplit("rows=").next())
        .and_then(|r| r.split_whitespace().next())
        .expect("a row count")
}

async fn count(conn: &mut AsyncPgConnection, sql: &str) -> i64 {
    diesel::sql_query(sql)
        .get_result::<Count>(conn)
        .await
        .expect("count")
        .n
}

/// `$KEYS` keys that cycle through eight states:
///
/// - 0: tokens in the bucket.
/// - 1: an empty bucket.
/// - 2: an empty bucket that a live override refills.
/// - 3: a full bucket that a live override caps below one token.
/// - 4: an empty bucket with an override that ended.
/// - 5: no bucket at all.
/// - 6: an empty bucket that refilled since its last write.
/// - 7: a full bucket with no pending row.
///
/// Each key with rows has `n % 25 + 1` of them, so some keys exceed the cap.
/// Rows cycle through no deadline, a future deadline and a past deadline. Rows
/// 3 and 4 of a key tie on `deferred_at`. No two keys share a `deferred_at`,
/// so the batch limit never cuts through a tie of two keys.
const STATES_SQL: &str = "
INSERT INTO harvest_rate_limit_buckets
  (key, refill_rate, burst, tokens, last_refilled_at,
   override_refill_rate, override_burst, override_expires_at)
SELECT 'start-throttle:wf:' || n,
       CASE n % 8 WHEN 6 THEN 1.0 ELSE 0.0000001 END,
       5,
       CASE WHEN n % 8 IN (0, 3, 7) THEN 5 ELSE 0 END,
       now() - interval '1 minute',
       CASE n % 8 WHEN 2 THEN 10.0 END,
       CASE n % 8 WHEN 3 THEN 0.5 END,
       CASE n % 8 WHEN 2 THEN now() + interval '1 hour'
                  WHEN 3 THEN now() + interval '1 hour'
                  WHEN 4 THEN now() - interval '30 seconds' END
FROM generate_series(1, $KEYS) n WHERE n % 8 <> 5;
INSERT INTO harvest_start_throttle
  (workflow_name, throttle_key, bucket_key, workflow_id, deferred_at, expires_at)
SELECT 'wf', n::text, 'start-throttle:wf:' || n, n || '-' || g,
       now() - interval '1 day'
         + (CASE g WHEN 4 THEN 3 ELSE g END * 1000003 % 86381) * interval '100 milliseconds'
         + n * interval '1 microsecond',
       CASE (n / 8 + g) % 3 WHEN 0 THEN NULL
                            WHEN 1 THEN now() + interval '1 hour'
                            ELSE now() - interval '1 minute' END
FROM generate_series(1, $KEYS) n
CROSS JOIN LATERAL generate_series(1, n % 25 + 1) g
WHERE n % 8 <> 7;
ANALYZE harvest_rate_limit_buckets;
ANALYZE harvest_start_throttle;
";

#[tokio::test]
async fn the_due_read_picks_the_rows_of_the_old_read() {
    let reference = reference_sql();
    let current = due_rows_sql();
    // 5 keys leave the batch part empty. 40 keys fill it from more than one
    // rank. 2,000 keys give more ready keys than the batch holds.
    for keys in [5, 40, 2_000] {
        let mut t = db("throttle_due_eq").await;
        t.conn
            .batch_execute(&STATES_SQL.replace("$KEYS", &keys.to_string()))
            .await
            .expect("seed the bucket states");
        let want = picked(&mut t.conn, &reference).await;
        let got = picked(&mut t.conn, &current).await;
        assert!(!want.is_empty(), "{keys} keys must give due rows");
        assert_eq!(got, want, "{keys} keys");
    }
}

/// `$ROWS` deferred rows over 500 exhausted buckets, with a cubic skew. A
/// fifth of the rows have a future deadline. `$READY` buckets hold tokens,
/// and `$EXPIRED` of the rows are past their deadline.
const BACKLOG_SQL: &str = "
SELECT setseed(0.42);
INSERT INTO harvest_rate_limit_buckets (key, refill_rate, burst, tokens, last_refilled_at)
SELECT 'start-throttle:wf' || n % 3 || ':tenant-' || n, 0.0000001, 5,
       CASE WHEN n <= $READY THEN 5 ELSE 0 END, now()
FROM generate_series(1, $KEYS) n;
CREATE TEMP TABLE seed_rows AS
SELECT g, 1 + floor($KEYS * power(random(), 3))::int AS k, random() AS u,
       200 + floor(400 * random())::int AS size
FROM generate_series(1, $ROWS) g;
INSERT INTO harvest_start_throttle
  (workflow_name, throttle_key, bucket_key, workflow_id, input, deferred_at, expires_at)
SELECT 'wf' || k % 3, 'tenant-' || k, 'start-throttle:wf' || k % 3 || ':tenant-' || k,
       'run-' || g, jsonb_build_object('p', left(repeat(md5(g::text), 19), size)),
       now() - interval '1 day' + g * interval '100 milliseconds',
       CASE WHEN u < $EXPIRED THEN now() - interval '1 minute'
            WHEN u < 0.2 THEN now() + interval '1 day' END
FROM seed_rows;
DROP TABLE seed_rows;
ANALYZE harvest_rate_limit_buckets;
ANALYZE harvest_start_throttle;
";

fn backlog_sql(rows: i64, keys: i64, ready: i64, expired: f64) -> String {
    BACKLOG_SQL
        .replace("$ROWS", &rows.to_string())
        .replace("$KEYS", &keys.to_string())
        .replace("$READY", &ready.to_string())
        .replace("$EXPIRED", &expired.to_string())
}

#[tokio::test]
async fn a_waiting_tick_reads_no_backlog_row() {
    let mut t = db("throttle_due_wait").await;
    t.conn
        .batch_execute(&backlog_sql(20_000, 500, 0, 0.0))
        .await
        .expect("seed the backlog");
    let pages = count(
        &mut t.conn,
        "SELECT pg_relation_size('harvest_start_throttle') / 8192 AS n",
    )
    .await;

    // The reference proves that the fixture shows the defect.
    let old = explain(&mut t.conn, &reference_sql()).await;
    assert_eq!(rows_returned(&old), "0", "{old}");
    assert!(
        buffers(&old) >= pages,
        "the old read takes each of {pages} pages:\n{old}"
    );

    let new = explain(&mut t.conn, &due_rows_sql()).await;
    assert_eq!(rows_returned(&new), "0", "{new}");
    assert!(
        buffers(&new) <= 100,
        "a tick with no ready bucket must not read the backlog:\n{new}"
    );

    let fired = fire_due_throttled_starts(&mut t.conn, &None, &[], &NoOpMetrics)
        .await
        .expect("run the tick");
    assert_eq!(fired, 0);
}

/// The old read kept a row with no bucket as a candidate, but no debit can
/// succeed without a bucket. So the row only took a place in each batch. It
/// is now no candidate, and it still times out.
#[tokio::test]
async fn a_row_with_no_bucket_waits_and_still_expires() {
    let mut t = db("throttle_due_orphan").await;
    t.conn
        .batch_execute(
            "INSERT INTO harvest_start_throttle
               (workflow_name, throttle_key, bucket_key, workflow_id, expires_at)
             VALUES
               ('wf', 'o', 'start-throttle:wf:o', 'waits', NULL),
               ('wf', 'o', 'start-throttle:wf:o', 'expired', now() - interval '1 minute')",
        )
        .await
        .expect("seed two rows with no bucket");
    let fired = fire_due_throttled_starts(&mut t.conn, &None, &[], &NoOpMetrics)
        .await
        .expect("run the tick");
    assert_eq!(fired, 0, "no bucket can give a token");
    let left = |id: &str| {
        format!("SELECT COUNT(*) AS n FROM harvest_start_throttle WHERE workflow_id = '{id}'")
    };
    assert_eq!(count(&mut t.conn, &left("waits")).await, 1);
    assert_eq!(count(&mut t.conn, &left("expired")).await, 0);

    // The next start of the key creates the bucket. The row then fires.
    t.conn
        .batch_execute(
            "INSERT INTO harvest_rate_limit_buckets
               (key, refill_rate, burst, tokens, last_refilled_at)
             VALUES ('start-throttle:wf:o', 1, 1, 1, now())",
        )
        .await
        .expect("create the bucket");
    let fired = fire_due_throttled_starts(&mut t.conn, &None, &[], &NoOpMetrics)
        .await
        .expect("run the tick");
    assert_eq!(fired, 1);
    assert_eq!(count(&mut t.conn, &left("waits")).await, 0);
}

/// One capture arm: its name, rows, buckets, ready buckets, and the share of
/// expired rows.
type Arm = (&'static str, i64, i64, i64, f64);

/// The arms of the capture. The last three are the shapes that cost the new
/// read most.
const ARMS: [Arm; 10] = [
    ("waiting", 1_000, 500, 0, 0.0),
    ("waiting", 10_000, 500, 0, 0.0),
    ("waiting", 100_000, 500, 0, 0.0),
    ("draining", 1_000, 500, 25, 0.01),
    ("draining", 10_000, 500, 25, 0.01),
    ("draining", 100_000, 500, 25, 0.01),
    ("a fifth expired", 100_000, 500, 0, 0.2),
    ("every bucket ready", 100_000, 500, 500, 0.0),
    ("100,000 buckets, all ready", 100_000, 100_000, 100_000, 0.0),
    ("100,000 buckets, none ready", 100_000, 100_000, 0, 0.0),
];

/// The least WAL that 1,000 deferrals write, half of them with a deadline.
///
/// The first change of a page after a checkpoint logs the whole page. Those
/// images hide the cost of an index. So the harness repeats the insert and
/// keeps the smallest pass, after the images are written.
async fn deferral_wal(conn: &mut AsyncPgConnection, tag: &str) -> i64 {
    conn.batch_execute("CHECKPOINT").await.expect("checkpoint");
    let mut least = i64::MAX;
    for pass in 0..8 {
        let plan: Vec<PlanLine> = diesel::sql_query(format!(
            "EXPLAIN (ANALYZE, WAL) INSERT INTO harvest_start_throttle
               (workflow_name, throttle_key, bucket_key, workflow_id, input, expires_at)
             SELECT 'wf0', 'tenant-3', 'start-throttle:wf0:tenant-3', '{tag}-{pass}-' || g,
                    '{{\"p\": 1}}', CASE g % 2 WHEN 0 THEN now() + interval '1 hour' END
             FROM generate_series(1, 1000) g"
        ))
        .load(conn)
        .await
        .expect("defer 1,000 starts");
        let bytes = plan
            .iter()
            .find_map(|l| l.line.split("bytes=").nth(1))
            .and_then(|b| b.trim().parse().ok())
            .expect("a WAL line");
        least = least.min(bytes);
    }
    least
}

#[tokio::test]
#[ignore = "evidence capture: seeds ten backlogs of up to 100,000 rows"]
async fn zz_capture_throttle_due_scan_evidence() {
    let out_dir = std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
        .parent()
        .and_then(std::path::Path::parent)
        .expect("crates/autumn-harvest/ has a workspace-root parent")
        .join("docs/perf-artifacts/start-throttle-due-scan");
    std::fs::create_dir_all(&out_dir).expect("create the artifact directory");

    let mut summary = String::from("arm|rows|buckets|due rows|buffers before|buffers after\n");
    let mut plans = [String::new(), String::new()];
    for (name, rows, keys, ready, expired) in ARMS {
        let mut t = db("throttle_due_cap").await;
        t.conn
            .batch_execute(&backlog_sql(rows, keys, ready, expired))
            .await
            .expect("seed the backlog");
        let sqls = [reference_sql(), due_rows_sql()];
        assert_eq!(
            picked(&mut t.conn, &sqls[0]).await,
            picked(&mut t.conn, &sqls[1]).await,
            "{name}, {rows} rows: both reads must pick the same rows"
        );
        let mut cells = Vec::new();
        for (sql, plans) in sqls.iter().zip(&mut plans) {
            // The first run settles the hint bits. The second one counts.
            explain(&mut t.conn, sql).await;
            let plan = explain(&mut t.conn, sql).await;
            let _ = write!(plans, "-- {name}, {rows} rows, {keys} buckets --\n{plan}\n");
            cells.push((buffers(&plan), rows_returned(&plan).to_string()));
        }
        let _ = writeln!(
            summary,
            "{name}|{rows}|{keys}|{}|{}|{}",
            cells[1].1, cells[0].0, cells[1].0
        );
        if name == "waiting" && rows == 100_000 {
            let with = deferral_wal(&mut t.conn, "with").await;
            t.conn
                .batch_execute("DROP INDEX idx_harvest_start_throttle_expires_at")
                .await
                .expect("drop the index");
            let without = deferral_wal(&mut t.conn, "without").await;
            std::fs::write(
                out_dir.join("deferral-wal.txt"),
                format!(
                    "WAL bytes of 1,000 deferrals, half with a deadline\n\
                     without the index|{without}\nwith the index|{with}\n"
                ),
            )
            .expect("write the WAL bytes");
        }
    }
    let [before, after] = plans;
    std::fs::write(out_dir.join("before.explain.txt"), before).expect("write the old plans");
    std::fs::write(out_dir.join("after.explain.txt"), after).expect("write the new plans");
    std::fs::write(out_dir.join("summary.txt"), &summary).expect("write the summary");
    println!("{summary}");
    println!("equivalence confirmed: both reads pick the same rows in each arm");
}
