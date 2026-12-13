#![cfg(feature = "db")]
//! The line counter of the durable workflow log (issue #2872).
//!
//! `harvest_workflow_log_counts` holds the real line count of each run.
//! Triggers on `harvest_workflow_logs` keep it exact. So the append reads one
//! counter row, not each stored line. See `docs/design/DESIGN-2872.md`.
//!
//! Each test compares the counter with an exact count. So each test runs in
//! its own database, and no other suite writes there.

use std::time::Duration;

use autumn_harvest::store::{self, WORKFLOW_LOG_TRUNCATION_SEQ, WorkflowLogLine};
use autumn_harvest::types::ExecutionId;
use diesel::sql_types::{Array, BigInt, Nullable, Text, Uuid as SqlUuid};
use diesel_async::{AsyncConnection, AsyncPgConnection, RunQueryDsl, SimpleAsyncConnection};
use testcontainers::ContainerAsync;
use testcontainers_modules::postgres::Postgres;
use uuid::Uuid;

use crate::queue_age_gauge_perf::setup_server;
use crate::throwaway_db::ThrowawayDb;

/// A migrated database of its own. The container, if any, lives as long.
struct Fixture {
    conn: AsyncPgConnection,
    db: ThrowawayDb,
    _server: Option<ContainerAsync<Postgres>>,
}

async fn fixture(prefix: &str) -> Fixture {
    let (admin, server) = setup_server().await;
    let db = ThrowawayDb::create_on(&admin, prefix).await;
    let conn = AsyncPgConnection::establish(&db.url())
        .await
        .expect("connect to the throwaway database");
    Fixture {
        conn,
        db,
        _server: server,
    }
}

#[derive(diesel::QueryableByName)]
struct Lines {
    #[diesel(sql_type = Nullable<BigInt>)]
    lines: Option<i64>,
}

#[derive(diesel::QueryableByName)]
struct Count {
    #[diesel(sql_type = BigInt)]
    n: i64,
}

#[derive(diesel::QueryableByName)]
struct Reg {
    #[diesel(sql_type = Nullable<Text>)]
    reg: Option<String>,
}

/// Inserts a RUNNING execution, so the foreign keys of a log row resolve.
async fn insert_execution(conn: &mut AsyncPgConnection, exec: ExecutionId) {
    diesel::sql_query(
        "INSERT INTO harvest_workflow_executions
             (id, workflow_name, workflow_id, state, input, started_at, queue_name, shard_id)
         VALUES ($1, 'log_count_flow', 'log-count-' || $1::text, 'RUNNING', '{}'::jsonb,
                 NOW(), 'default', 0)",
    )
    .bind::<SqlUuid, _>(exec.as_uuid())
    .execute(conn)
    .await
    .expect("insert execution");
}

fn line(seq: i64) -> WorkflowLogLine {
    WorkflowLogLine {
        seq,
        level: "info",
        message: format!("line {seq}"),
    }
}

fn lines(seqs: std::ops::Range<i64>) -> Vec<WorkflowLogLine> {
    seqs.map(line).collect()
}

/// The counter row of `exec`, or `None` when the run has no row.
async fn counter(conn: &mut AsyncPgConnection, exec: ExecutionId) -> Option<i64> {
    diesel::sql_query(
        "SELECT (SELECT lines FROM harvest_workflow_log_counts WHERE workflow_exec_id = $1) \
         AS lines",
    )
    .bind::<SqlUuid, _>(exec.as_uuid())
    .get_result::<Lines>(conn)
    .await
    .expect("read the counter")
    .lines
}

/// The real line count of `exec`, from the log table itself.
async fn exact(conn: &mut AsyncPgConnection, exec: ExecutionId) -> i64 {
    store::count_workflow_logs(conn, exec)
        .await
        .expect("count the log lines")
}

async fn has_marker(conn: &mut AsyncPgConnection, exec: ExecutionId) -> bool {
    let c: Count = diesel::sql_query(
        "SELECT count(*) AS n FROM harvest_workflow_logs \
         WHERE workflow_exec_id = $1 AND seq = $2",
    )
    .bind::<SqlUuid, _>(exec.as_uuid())
    .bind::<BigInt, _>(WORKFLOW_LOG_TRUNCATION_SEQ)
    .get_result(conn)
    .await
    .expect("probe the marker");
    c.n > 0
}

async fn assert_exact(conn: &mut AsyncPgConnection, exec: ExecutionId, step: &str) {
    let truth = exact(conn, exec).await;
    assert_eq!(
        counter(conn, exec).await.unwrap_or(0),
        truth,
        "{step}: the counter must equal the real line count"
    );
}

async fn append(
    conn: &mut AsyncPgConnection,
    exec: ExecutionId,
    batch: &[WorkflowLogLine],
    max_lines: u32,
) -> usize {
    store::append_workflow_logs(conn, exec, batch, max_lines)
        .await
        .expect("append")
}

/// The log rows that the current transaction read: sequential scan rows
/// plus index entries.
async fn log_rows_read_in_transaction(conn: &mut AsyncPgConnection) -> i64 {
    let c: Count = diesel::sql_query(
        "SELECT (COALESCE((SELECT seq_tup_read FROM pg_stat_xact_user_tables \
                            WHERE relname = 'harvest_workflow_logs'), 0) \
               + COALESCE((SELECT sum(pg_stat_get_xact_tuples_returned(indexrelid)) \
                             FROM pg_index \
                            WHERE indrelid = 'harvest_workflow_logs'::regclass), 0))::BIGINT AS n",
    )
    .get_result(conn)
    .await
    .expect("read the transaction statistics");
    c.n
}

/// AC1: the append reads one counter row, not each stored line. The old
/// `COUNT(*)` read each of the 600 stored lines.
#[tokio::test]
async fn append_reads_a_bounded_number_of_log_rows() {
    let mut f = fixture("log_count_bounded").await;
    let conn = &mut f.conn;
    let exec = ExecutionId::new();
    insert_execution(conn, exec).await;
    for start in (0..600).step_by(100) {
        append(conn, exec, &lines(start..start + 100), 1_000).await;
    }
    // Other runs fill the table, so the planner picks the index scans that
    // it picks on a real deployment.
    conn.batch_execute(
        "INSERT INTO harvest_workflow_executions \
             (id, workflow_name, workflow_id, state, input, started_at, queue_name, shard_id) \
         SELECT gen_random_uuid(), 'log_count_flow', 'log-count-bg-' || g, 'RUNNING', \
                '{}'::jsonb, NOW(), 'default', 0 \
           FROM generate_series(1, 20) g; \
         INSERT INTO harvest_workflow_logs (workflow_exec_id, seq, level, message) \
         SELECT e.id, g, 'info', 'background' \
           FROM harvest_workflow_executions e, generate_series(1, 600) g \
          WHERE e.workflow_id LIKE 'log-count-bg-%'; \
         ANALYZE harvest_workflow_logs;",
    )
    .await
    .expect("seed the other runs");

    conn.batch_execute("BEGIN").await.expect("begin");
    let before = log_rows_read_in_transaction(conn).await;
    let written = append(conn, exec, &lines(600..605), 1_000).await;
    let read = log_rows_read_in_transaction(conn).await - before;
    conn.batch_execute("COMMIT").await.expect("commit");

    assert_eq!(written, 5);
    assert!(
        read <= 20,
        "an append of 5 lines read {read} log rows over 600 stored lines; \
         the read must not grow with the stored lines"
    );
    assert_exact(conn, exec, "after the bounded append").await;
}

/// A small deterministic generator, so a failure replays from its seed.
struct Lcg(u64);

impl Lcg {
    const fn below(&mut self, n: u64) -> u64 {
        self.0 = self
            .0
            .wrapping_mul(6_364_136_223_846_793_005)
            .wrapping_add(1_442_695_040_888_963_407);
        (self.0 >> 33) % n
    }
}

/// AC2: the counter stays exact over appends, re-drives, partial re-drives,
/// the cap, the marker and erasures. The cap holds after each step.
#[tokio::test]
async fn the_counter_matches_the_stored_lines_over_a_random_sequence() {
    let mut f = fixture("log_count_random").await;
    let conn = &mut f.conn;
    for seed in 1..=4_u64 {
        let exec = ExecutionId::new();
        insert_execution(conn, exec).await;
        let mut rng = Lcg(seed);
        let max_lines = 60;
        let mut next_seq = 0_i64;
        let mut last: Vec<WorkflowLogLine> = Vec::new();
        for step in 0..200 {
            let op = rng.below(10);
            let batch: Vec<WorkflowLogLine> = match op {
                // A re-drive offers the last batch again.
                0 | 1 => last.clone(),
                // A partial re-drive keeps a prefix and adds new lines.
                2 => {
                    let keep = usize::try_from(rng.below(4)).unwrap().min(last.len());
                    let fresh = i64::try_from(rng.below(4)).unwrap() + 1;
                    let mut b: Vec<_> = last[..keep].to_vec();
                    b.extend(lines(next_seq..next_seq + fresh));
                    next_seq += fresh;
                    b
                }
                // An erasure deletes each line and the marker.
                3 if rng.below(3) == 0 => {
                    store::delete_workflow_logs(conn, exec)
                        .await
                        .expect("erase the logs");
                    assert_exact(conn, exec, &format!("seed {seed} step {step} erase")).await;
                    continue;
                }
                _ => {
                    let fresh = i64::try_from(rng.below(7)).unwrap() + 1;
                    let b = lines(next_seq..next_seq + fresh);
                    next_seq += fresh;
                    b
                }
            };
            append(conn, exec, &batch, max_lines).await;
            last = batch;
            let step = format!("seed {seed} step {step} op {op}");
            assert_exact(conn, exec, &step).await;
            assert!(
                exact(conn, exec).await <= i64::from(max_lines),
                "{step}: the cap must hold"
            );
        }
    }
}

/// AC2: a re-drive of a batch that fills the cap exactly records no marker.
/// The batch must not use its own budget twice.
#[tokio::test]
async fn a_re_driven_batch_at_the_cap_records_no_marker() {
    let mut f = fixture("log_count_redrive_cap").await;
    let conn = &mut f.conn;
    let exec = ExecutionId::new();
    insert_execution(conn, exec).await;
    append(conn, exec, &lines(0..6), 10).await;
    assert_eq!(append(conn, exec, &lines(6..10), 10).await, 4);
    assert_eq!(append(conn, exec, &lines(6..10), 10).await, 0);
    assert!(!has_marker(conn, exec).await, "a re-drive drops nothing");
    assert_exact(conn, exec, "after the re-drive at the cap").await;

    assert_eq!(append(conn, exec, &lines(10..11), 10).await, 0);
    assert!(
        has_marker(conn, exec).await,
        "a line past the cap is dropped"
    );
    assert_exact(conn, exec, "after the marker").await;
}

/// The directory of the migration whose name ends in `_{suffix}`.
fn migration_dir(suffix: &str) -> std::path::PathBuf {
    let root = std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("migrations");
    let tail = format!("_{suffix}");
    std::fs::read_dir(&root)
        .expect("read the migrations directory")
        .filter_map(Result::ok)
        .map(|e| e.path())
        .find(|p| {
            p.file_name()
                .and_then(|n| n.to_str())
                .is_some_and(|n| n.ends_with(&tail))
        })
        .unwrap_or_else(|| panic!("a *{tail} migration must exist"))
}

async fn run_migration_file(conn: &mut AsyncPgConnection, path: &std::path::Path) {
    let sql = std::fs::read_to_string(path).expect("read the migration file");
    conn.batch_execute(&format!("BEGIN;\n{sql}\n;\nCOMMIT;"))
        .await
        .unwrap_or_else(|e| panic!("{}: {e}", path.display()));
}

/// AC3: a run whose lines predate the migrations has no counter row. Its
/// next append counts the stored lines once, keeps the cap and seeds the
/// counter.
#[tokio::test]
async fn a_run_with_lines_from_before_the_migrations_keeps_its_cap() {
    let mut f = fixture("log_count_migrate").await;
    let conn = &mut f.conn;
    let table = migration_dir("harvest_workflow_log_counts");
    let triggers = migration_dir("harvest_workflow_log_count_triggers");
    let exec = ExecutionId::new();
    insert_execution(conn, exec).await;

    run_migration_file(conn, &triggers.join("down.sql")).await;
    run_migration_file(conn, &table.join("down.sql")).await;
    let reg: Reg =
        diesel::sql_query("SELECT to_regclass('harvest_workflow_log_counts')::text AS reg")
            .get_result(conn)
            .await
            .expect("regclass");
    assert_eq!(reg.reg, None, "down.sql must drop the counter table");
    // An older binary stores lines with a plain insert.
    diesel::sql_query(
        "INSERT INTO harvest_workflow_logs (workflow_exec_id, seq, level, message) \
         SELECT $1, g, 'info', 'old' FROM generate_series(0, 7) g",
    )
    .bind::<SqlUuid, _>(exec.as_uuid())
    .execute(conn)
    .await
    .expect("store lines as an older binary");

    run_migration_file(conn, &table.join("up.sql")).await;
    run_migration_file(conn, &triggers.join("up.sql")).await;
    assert_eq!(
        counter(conn, exec).await,
        None,
        "the migrations seed nothing"
    );

    assert_eq!(append(conn, exec, &lines(8..13), 10).await, 2);
    assert!(has_marker(conn, exec).await, "the cap must hold");
    assert_eq!(counter(conn, exec).await, Some(10));
    assert_exact(conn, exec, "after the first append past the migrations").await;
}

/// One write of a race.
enum Op {
    Append(std::ops::Range<i64>),
    Delete(Vec<i64>),
}

async fn run_op(conn: &mut AsyncPgConnection, exec: ExecutionId, op: &Op) {
    match op {
        Op::Append(seqs) => {
            append(conn, exec, &lines(seqs.clone()), 1_000).await;
        }
        Op::Delete(seqs) => {
            diesel::sql_query(
                "DELETE FROM harvest_workflow_logs WHERE workflow_exec_id = $1 AND seq = ANY($2)",
            )
            .bind::<SqlUuid, _>(exec.as_uuid())
            .bind::<Array<BigInt>, _>(seqs)
            .execute(conn)
            .await
            .expect("delete lines");
        }
    }
}

/// Waits until a session of this database waits for a lock.
async fn wait_for_a_lock_wait(conn: &mut AsyncPgConnection) {
    for _ in 0..200 {
        let c: Count = diesel::sql_query(
            "SELECT count(*) AS n FROM pg_stat_activity \
             WHERE datname = current_database() AND cardinality(pg_blocking_pids(pid)) > 0",
        )
        .get_result(conn)
        .await
        .expect("read pg_stat_activity");
        if c.n > 0 {
            return;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    panic!("the second write never waited for the counter row of the first");
}

/// Runs `first` in an open transaction and `second` on its own connection.
/// The commit of `first` waits until `second` waits for its lock. So the
/// race always reaches the conflict on the counter row.
async fn race(f: &mut Fixture, exec: ExecutionId, first: Op, second: Op) {
    let mut holder = AsyncPgConnection::establish(&f.db.url())
        .await
        .expect("connect");
    holder.batch_execute("BEGIN").await.expect("begin");
    run_op(&mut holder, exec, &first).await;
    let url = f.db.url();
    let waiter = tokio::spawn(async move {
        let mut conn = AsyncPgConnection::establish(&url).await.expect("connect");
        run_op(&mut conn, exec, &second).await;
    });
    wait_for_a_lock_wait(&mut f.conn).await;
    holder.batch_execute("COMMIT").await.expect("commit");
    waiter.await.expect("join");
}

/// AC4: two first appends of one run race to insert its counter row. The
/// second waits for the first, then adds only its own lines.
#[tokio::test]
async fn two_first_appends_of_one_run_count_each_line_once() {
    let mut f = fixture("log_count_race").await;
    let exec = ExecutionId::new();
    insert_execution(&mut f.conn, exec).await;
    race(&mut f, exec, Op::Append(0..3), Op::Append(3..5)).await;
    assert_eq!(counter(&mut f.conn, exec).await, Some(5));
    assert_exact(&mut f.conn, exec, "after the race").await;
}

/// AC4: a delete and a first insert of one run race on its counter row.
/// The run has lines and no row, as after a repair or an upgrade. In each
/// order, the second write waits, then applies only its own lines.
#[tokio::test]
async fn a_delete_and_a_first_insert_of_one_run_keep_the_counter_exact() {
    let mut f = fixture("log_count_delete_race").await;
    let orders = [
        (
            "delete first",
            Op::Delete(vec![0, 1, 2]),
            Op::Append(10..11),
        ),
        (
            "insert first",
            Op::Append(10..11),
            Op::Delete(vec![0, 1, 2]),
        ),
    ];
    for (order, first, second) in orders {
        let exec = ExecutionId::new();
        insert_execution(&mut f.conn, exec).await;
        append(&mut f.conn, exec, &lines(0..10), 1_000).await;
        diesel::sql_query("DELETE FROM harvest_workflow_log_counts WHERE workflow_exec_id = $1")
            .bind::<SqlUuid, _>(exec.as_uuid())
            .execute(&mut f.conn)
            .await
            .expect("drop the counter row");
        race(&mut f, exec, first, second).await;
        assert_eq!(counter(&mut f.conn, exec).await, Some(8), "{order}");
        assert_exact(&mut f.conn, exec, order).await;
    }
}

/// A redo of the trigger migration runs `down.sql`, then `up.sql`. Lines
/// that go in between must not leave a stale counter.
#[tokio::test]
async fn a_redo_of_the_trigger_migration_keeps_the_counter_exact() {
    let mut f = fixture("log_count_redo").await;
    let conn = &mut f.conn;
    let triggers = migration_dir("harvest_workflow_log_count_triggers");
    let exec = ExecutionId::new();
    insert_execution(conn, exec).await;
    append(conn, exec, &lines(0..5), 1_000).await;

    run_migration_file(conn, &triggers.join("down.sql")).await;
    diesel::sql_query(
        "INSERT INTO harvest_workflow_logs (workflow_exec_id, seq, level, message) \
         SELECT $1, g, 'info', 'between' FROM generate_series(5, 7) g",
    )
    .bind::<SqlUuid, _>(exec.as_uuid())
    .execute(conn)
    .await
    .expect("store lines without the triggers");
    run_migration_file(conn, &triggers.join("up.sql")).await;

    append(conn, exec, &lines(8..10), 1_000).await;
    assert_eq!(counter(conn, exec).await, Some(10));
    assert_exact(conn, exec, "after the redo").await;
}

/// One statement that writes lines of two runs counts each run. One run has
/// a counter row and one has none. `TRUNCATE ... CASCADE` from the runs
/// empties the counter.
#[tokio::test]
async fn one_statement_over_two_runs_counts_each_run() {
    let mut f = fixture("log_count_two_runs").await;
    let conn = &mut f.conn;
    let (a, b) = (ExecutionId::new(), ExecutionId::new());
    insert_execution(conn, a).await;
    insert_execution(conn, b).await;
    append(conn, a, &lines(0..4), 1_000).await;
    assert_eq!(counter(conn, b).await, None);

    diesel::sql_query(
        "INSERT INTO harvest_workflow_logs (workflow_exec_id, seq, level, message) \
         VALUES ($1, 4, 'info', 'a4'), ($1, 5, 'info', 'a5'), \
                ($2, 0, 'info', 'b0'), ($2, 1, 'info', 'b1'), ($2, $3, 'warn', 'marker')",
    )
    .bind::<SqlUuid, _>(a.as_uuid())
    .bind::<SqlUuid, _>(b.as_uuid())
    .bind::<BigInt, _>(WORKFLOW_LOG_TRUNCATION_SEQ)
    .execute(conn)
    .await
    .expect("insert lines of two runs");
    assert_eq!(counter(conn, a).await, Some(6));
    assert_eq!(counter(conn, b).await, Some(2), "the marker is not a line");

    conn.batch_execute("TRUNCATE harvest_workflow_executions CASCADE")
        .await
        .expect("truncate the runs");
    let c: Count = diesel::sql_query("SELECT count(*) AS n FROM harvest_workflow_log_counts")
        .get_result(conn)
        .await
        .expect("count the counter rows");
    assert_eq!(c.n, 0);
}

#[derive(diesel::QueryableByName)]
struct DefinerConfig {
    #[diesel(sql_type = Text)]
    name: String,
    #[diesel(sql_type = Nullable<Text>)]
    config: Option<String>,
}

/// Each `SECURITY DEFINER` function resolves `pg_catalog` first. Otherwise
/// a role that can create objects in the schema could replace an operator.
/// The body then runs that operator with the rights of the owner.
#[tokio::test]
async fn each_security_definer_function_resolves_pg_catalog_first() {
    let mut f = fixture("log_count_definer").await;
    let rows: Vec<DefinerConfig> = diesel::sql_query(
        "SELECT p.proname::text AS name, array_to_string(p.proconfig, ',') AS config \
           FROM pg_proc p \
          WHERE p.prosecdef AND p.pronamespace = current_schema()::regnamespace \
          ORDER BY 1",
    )
    .load(&mut f.conn)
    .await
    .expect("read the definer functions");
    let names: Vec<&str> = rows.iter().map(|r| r.name.as_str()).collect();
    assert!(
        names.contains(&"harvest_workflow_log_lines")
            && names.contains(&"harvest_workflow_log_count_apply")
            && names.contains(&"harvest_dead_letter_count_apply"),
        "the definer functions must exist: {names:?}"
    );
    for row in &rows {
        let config = row.config.as_deref().unwrap_or("");
        assert!(
            config.contains("search_path=pg_catalog,"),
            "{} must put pg_catalog first: {config}",
            row.name
        );
    }
}

/// AC5: each delete path keeps the counter exact. A cascade takes the
/// counter row with the run. A `TRUNCATE` resets every counter.
#[tokio::test]
async fn erase_truncate_and_cascade_keep_the_counter_exact() {
    let mut f = fixture("log_count_deletes").await;
    let conn = &mut f.conn;
    let (a, b) = (ExecutionId::new(), ExecutionId::new());
    insert_execution(conn, a).await;
    insert_execution(conn, b).await;
    append(conn, a, &lines(0..7), 5).await;
    append(conn, b, &lines(0..4), 1_000).await;
    assert_eq!(counter(conn, a).await, Some(5), "the marker is not a line");

    // One statement that deletes lines of two runs.
    diesel::sql_query(
        "DELETE FROM harvest_workflow_logs \
         WHERE (workflow_exec_id = $1 AND seq IN (0, $3)) \
            OR (workflow_exec_id = $2 AND seq = 1)",
    )
    .bind::<SqlUuid, _>(a.as_uuid())
    .bind::<SqlUuid, _>(b.as_uuid())
    .bind::<BigInt, _>(WORKFLOW_LOG_TRUNCATION_SEQ)
    .execute(conn)
    .await
    .expect("delete some lines");
    assert_exact(conn, a, "a, after a partial delete").await;
    assert_exact(conn, b, "b, after a partial delete").await;

    store::delete_workflow_logs(conn, a).await.expect("erase a");
    assert_eq!(counter(conn, a).await, Some(0));
    append(conn, a, &lines(0..3), 5).await;
    assert_exact(conn, a, "a, after an append past the erasure").await;

    diesel::sql_query("DELETE FROM harvest_workflow_executions WHERE id = $1")
        .bind::<SqlUuid, _>(b.as_uuid())
        .execute(conn)
        .await
        .expect("delete run b");
    assert_eq!(counter(conn, b).await, None, "the cascade drops the row");

    conn.batch_execute("TRUNCATE harvest_workflow_logs")
        .await
        .expect("truncate the log");
    assert_eq!(counter(conn, a).await, None, "TRUNCATE resets the counter");
    append(conn, a, &lines(0..2), 5).await;
    assert_exact(conn, a, "a, after an append past the truncate").await;
}

/// A role with grants on the log table alone appends and erases. So an
/// upgrade needs no new grant, and an older binary keeps its writes.
#[tokio::test]
async fn a_role_without_a_counter_grant_appends_and_erases() {
    let mut f = fixture("log_count_grants").await;
    let exec = ExecutionId::new();
    insert_execution(&mut f.conn, exec).await;
    let role = format!("log_count_{}", Uuid::new_v4().simple());
    f.conn
        .batch_execute(&format!(
            "CREATE ROLE {role} LOGIN PASSWORD 'pw'; \
             GRANT SELECT, INSERT, DELETE ON harvest_workflow_logs TO {role}; \
             GRANT USAGE ON SEQUENCE harvest_workflow_logs_id_seq TO {role}; \
             GRANT SELECT ON harvest_workflow_executions TO {role};"
        ))
        .await
        .expect("create a role");
    let url = crate::throwaway_db::with_credentials(&f.db.url(), &role, "pw");
    let outcome = async {
        let mut conn = AsyncPgConnection::establish(&url)
            .await
            .map_err(|e| e.to_string())?;
        store::append_workflow_logs(&mut conn, exec, &lines(0..4), 1_000)
            .await
            .map_err(|e| e.to_string())?;
        store::append_workflow_logs(&mut conn, exec, &lines(4..6), 1_000)
            .await
            .map_err(|e| e.to_string())?;
        diesel::sql_query(
            "DELETE FROM harvest_workflow_logs WHERE workflow_exec_id = $1 AND seq = 0",
        )
        .bind::<SqlUuid, _>(exec.as_uuid())
        .execute(&mut conn)
        .await
        .map_err(|e| e.to_string())
    }
    .await;
    f.conn
        .batch_execute(&format!(
            "REVOKE ALL ON harvest_workflow_logs, harvest_workflow_executions FROM {role}; \
             REVOKE ALL ON SEQUENCE harvest_workflow_logs_id_seq FROM {role}; \
             DROP OWNED BY {role}; DROP ROLE {role};"
        ))
        .await
        .expect("drop the role");
    assert_eq!(outcome, Ok(1), "a role without a counter grant must work");
    assert_exact(
        &mut f.conn,
        exec,
        "writes of a role without a counter grant",
    )
    .await;
}
