#![cfg(feature = "db")]
//! The write ledger store on Postgres (issue #3072, epic #2972 phase 5).
//!
//! Phase 5 adds three sibling tables: `harvest_write_ledger`,
//! `harvest_write_ledger_keys` and `harvest_write_ledger_cursor`. These tests
//! cover the store and the guards of the tables. The `SQLite` twin is
//! `crates/autumn-harvest-sqlite/tests/integration/write_ledger_export.rs`,
//! and it holds the same cases.
//!
//! Each test runs in its own database, so no other suite writes there.

use autumn_harvest::ledger_digest::{DigestRole, LedgerKey, LedgerRoot};
use autumn_harvest::time::Timestamp;
use autumn_harvest::types::{ActivityExecId, ExecutionId};
use autumn_harvest::write_ledger::pg::{
    destroy_key, entries_of, insert_entries, insert_key, load_key,
};
use autumn_harvest::write_ledger::{
    LedgerCallRef, LedgerClass, LedgerCode, LedgerCodes, LedgerId, LedgerStep, LedgerTag,
    LedgerTags, LedgerUnknown, MAX_LEDGER_ENTRIES_PER_ATTEMPT, OUTCOME_EFFECT, OUTCOME_UNKNOWN,
    ROLE_TOOL_ARGS, ROLE_TOOL_RESULT, StoredLedgerKey, WriteLedgerEntry,
};
use diesel::sql_types::{BigInt, Nullable, Text, Uuid as SqlUuid};
use diesel_async::{AsyncConnection, AsyncPgConnection, RunQueryDsl, SimpleAsyncConnection};
use testcontainers::ContainerAsync;
use testcontainers_modules::postgres::Postgres;

use crate::queue_age_gauge_perf::setup_server;
use crate::throwaway_db::ThrowawayDb;

/// A migrated database of its own. The container, if any, lives as long.
struct Fixture {
    conn: AsyncPgConnection,
    _db: ThrowawayDb,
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
        _db: db,
        _server: server,
    }
}

fn code(text: &str) -> LedgerCode {
    LedgerCode::new(text).expect("a valid code")
}

/// A time with microsecond precision, which both stores keep exactly.
fn at() -> Timestamp {
    "2026-12-14T17:21:14.123456Z".parse().expect("a time")
}

/// A call entry with every field set, digests included.
fn call_entry(key: &LedgerKey, execution: ExecutionId) -> WriteLedgerEntry {
    let mut entry = WriteLedgerEntry::new(
        execution,
        ActivityExecId::new(),
        code("agent_tool_effect"),
        2,
        LedgerStep::Call,
        at(),
    );
    entry.call = Some(LedgerCallRef::new(
        execution,
        3,
        LedgerId::new("toolu_01ABC").expect("an id"),
    ));
    entry.tool = Some(LedgerId::new("send_email").expect("an id"));
    entry.outcome = Some(code(OUTCOME_UNKNOWN));
    entry.unknown = Some(LedgerUnknown::new(code("timeout"), true, 2));
    let mut class = LedgerClass::new(code("external"), code("residue"), code("declared"));
    class.declared = Some(code("clean"));
    class.retriable = true;
    class.confined = false;
    entry.class = Some(class);
    entry.residue = LedgerTags::new(vec![
        LedgerTag::new(code("observation"), Some(code("mail.read"))),
        LedgerTag::new(code("unknown"), None),
    ])
    .expect("tags");
    entry.irreversible =
        LedgerTags::new(vec![LedgerTag::new(code("notification"), None)]).expect("tags");
    entry.violations = LedgerCodes::new(vec![code("undeclared_effect")]).expect("codes");
    entry.waiver = Some(code("native"));
    entry.truncated = true;
    let args = DigestRole::new(ROLE_TOOL_ARGS).expect("a role");
    let result = DigestRole::new(ROLE_TOOL_RESULT).expect("a role");
    entry.input_digest = Some(key.digest(args, br#"{"to":"alice@example.com"}"#));
    entry.output_digest = Some(key.digest(result, br#"{"sent":true}"#));
    entry
}

/// A compensation entry: refs and codes only, with no digest.
fn compensation_entry(original: &WriteLedgerEntry) -> WriteLedgerEntry {
    let mut entry = WriteLedgerEntry::new(
        ExecutionId::new(),
        ActivityExecId::new(),
        code("agent_compensate"),
        1,
        LedgerStep::Compensation,
        at(),
    );
    entry.call.clone_from(&original.call);
    entry.tool.clone_from(&original.tool);
    entry.outcome = Some(code(OUTCOME_EFFECT));
    entry.compensation = Some(LedgerTag::new(code("restored"), Some(code("undo.v1"))));
    entry
}

/// An engine timeout row: codes only, with no call and no digest.
fn timeout_entry(execution: ExecutionId) -> WriteLedgerEntry {
    WriteLedgerEntry::new(
        execution,
        ActivityExecId::new(),
        code("agent_tool_effect"),
        4,
        LedgerStep::Timeout,
        at(),
    )
}

#[derive(diesel::QueryableByName)]
struct Count {
    #[diesel(sql_type = BigInt)]
    n: i64,
}

async fn ledger_rows(conn: &mut AsyncPgConnection) -> i64 {
    diesel::sql_query("SELECT count(*) AS n FROM harvest_write_ledger")
        .get_result::<Count>(conn)
        .await
        .expect("count")
        .n
}

/// Run `sql` and return its error text. Panics when the statement succeeds.
async fn refused(conn: &mut AsyncPgConnection, sql: &str) -> String {
    match conn.batch_execute(sql).await {
        Ok(()) => panic!("the statement must be refused: {sql}"),
        Err(err) => err.to_string(),
    }
}

/// The acceptance case of issue #3072: a ledger record round-trips through
/// the store. Each field of each step comes back as it went in.
#[tokio::test]
async fn a_ledger_record_round_trips_through_the_store() {
    let mut f = fixture("wl_round_trip").await;
    let conn = &mut f.conn;
    let key = LedgerKey::generate();
    let execution = ExecutionId::new();

    let call = call_entry(&key, execution);
    let mut second = call.clone();
    second.call = Some(LedgerCallRef::new(
        execution,
        4,
        LedgerId::new("toolu_02DEF").expect("an id"),
    ));
    let timeout = timeout_entry(execution);
    let compensation = compensation_entry(&call);

    assert_eq!(
        insert_entries(conn, &[call.clone(), second.clone()])
            .await
            .expect("insert two calls of one attempt"),
        2
    );
    assert_eq!(
        insert_entries(conn, std::slice::from_ref(&timeout))
            .await
            .expect("insert a timeout row"),
        1
    );
    assert_eq!(
        insert_entries(conn, std::slice::from_ref(&compensation))
            .await
            .expect("insert a compensation row"),
        1
    );

    let stored = entries_of(conn, execution).await.expect("read the run");
    assert_eq!(stored.len(), 3, "the compensation row is in its own run");
    let by_index: Vec<_> = stored
        .iter()
        .filter(|s| s.entry.activity_id == call.activity_id)
        .collect();
    assert_eq!(by_index.len(), 2);
    assert_eq!(by_index[0].entry, call, "every field of the call returns");
    assert_eq!(by_index[0].entry_index, 0);
    assert_eq!(by_index[1].entry, second);
    assert_eq!(by_index[1].entry_index, 1);
    let read_timeout = stored
        .iter()
        .find(|s| s.entry.step == LedgerStep::Timeout)
        .expect("the timeout row");
    assert_eq!(read_timeout.entry, timeout);
    for row in &stored {
        assert!(row.export.is_none(), "no claim has stamped a row yet");
    }

    let comp = entries_of(conn, compensation.execution_id)
        .await
        .expect("read the compensation run");
    assert_eq!(comp.len(), 1);
    assert_eq!(comp[0].entry, compensation);

    // The digest still matches its value under the key.
    let args = DigestRole::new(ROLE_TOOL_ARGS).expect("a role");
    let digest = by_index[0].entry.input_digest.as_ref().expect("a digest");
    assert!(key.matches(args, br#"{"to":"alice@example.com"}"#, digest));
}

/// A finer time keeps its microseconds on each backend.
#[tokio::test]
async fn a_nanosecond_time_reads_back_as_its_microsecond() {
    let mut f = fixture("wl_time").await;
    let conn = &mut f.conn;
    let fine: Timestamp = "2026-12-14T17:21:14.123456789Z".parse().expect("a time");
    let mut entry = timeout_entry(ExecutionId::new());
    entry.occurred_at = fine;
    insert_entries(conn, std::slice::from_ref(&entry))
        .await
        .expect("insert");
    let stored = entries_of(conn, entry.execution_id).await.expect("read");
    assert_eq!(
        stored[0].entry.occurred_at,
        "2026-12-14T17:21:14.123456Z"
            .parse::<Timestamp>()
            .expect("a time")
    );
}

/// A second insert of one attempt writes nothing and changes nothing.
#[tokio::test]
async fn a_repeated_insert_of_an_attempt_is_a_no_op() {
    let mut f = fixture("wl_repeat").await;
    let conn = &mut f.conn;
    let entry = timeout_entry(ExecutionId::new());
    insert_entries(conn, std::slice::from_ref(&entry))
        .await
        .expect("insert");
    let again = insert_entries(conn, std::slice::from_ref(&entry))
        .await
        .expect("a repeat is not an error");
    assert_eq!(again, 0);
    assert_eq!(ledger_rows(conn).await, 1);
}

/// The store checks each entry before it sends any SQL.
#[tokio::test]
async fn the_store_refuses_an_invalid_batch_before_any_write() {
    let mut f = fixture("wl_refuse").await;
    let conn = &mut f.conn;
    let key = LedgerKey::generate();

    // A compensation step never carries a digest.
    let mut digested = compensation_entry(&call_entry(&key, ExecutionId::new()));
    digested.input_digest = Some(key.digest(DigestRole::new("tool_args").expect("r"), b"x"));
    insert_entries(conn, &[digested])
        .await
        .expect_err("a digest on a compensation step is refused");

    // One batch holds the entries of one attempt.
    let a = timeout_entry(ExecutionId::new());
    let b = timeout_entry(ExecutionId::new());
    insert_entries(conn, &[a.clone(), b])
        .await
        .expect_err("a batch of two attempts is refused");

    // An attempt holds at most the cap of entries.
    let many = vec![a; MAX_LEDGER_ENTRIES_PER_ATTEMPT + 1];
    insert_entries(conn, &many)
        .await
        .expect_err("a batch over the cap is refused");

    assert_eq!(ledger_rows(conn).await, 0, "no refused batch writes a row");
    assert_eq!(insert_entries(conn, &[]).await.expect("empty"), 0);
}

/// A row may be stamped once, by the claim. Every other `UPDATE` fails.
#[tokio::test]
async fn a_stamped_ledger_row_refuses_update() {
    let mut f = fixture("wl_stamp").await;
    let conn = &mut f.conn;
    let entry = timeout_entry(ExecutionId::new());
    insert_entries(conn, std::slice::from_ref(&entry))
        .await
        .expect("insert");
    let exec = entry.execution_id.as_uuid();

    let err = refused(
        conn,
        &format!(
            "UPDATE harvest_write_ledger SET outcome = 'effect' WHERE workflow_exec_id = '{exec}'"
        ),
    )
    .await;
    assert!(err.contains("append-only"), "{err}");

    let err = refused(
        conn,
        &format!(
            "UPDATE harvest_write_ledger SET export_seq = 1 WHERE workflow_exec_id = '{exec}'"
        ),
    )
    .await;
    assert!(
        err.contains("check"),
        "a partial stamp breaks the check: {err}"
    );

    let stamp = format!(
        "UPDATE harvest_write_ledger SET export_seq = 1, \
         chain_prev = decode(repeat('00', 32), 'hex'), \
         chain_hash = decode(repeat('ab', 32), 'hex') \
         WHERE workflow_exec_id = '{exec}'"
    );
    conn.batch_execute(&stamp).await.expect("the first stamp");

    let err = refused(conn, &stamp).await;
    assert!(err.contains("append-only"), "a second stamp fails: {err}");
    let err = refused(
        conn,
        &format!("UPDATE harvest_write_ledger SET attempt = 9 WHERE workflow_exec_id = '{exec}'"),
    )
    .await;
    assert!(err.contains("append-only"), "{err}");

    let stored = entries_of(conn, entry.execution_id).await.expect("read");
    let export = stored[0].export.as_ref().expect("the row is stamped");
    assert_eq!(export.seq, 1);
    assert_eq!(export.chain_prev, [0; 32]);
    assert_eq!(export.chain_hash, [0xab; 32]);
    assert_eq!(stored[0].entry, entry, "the stamp changes no entry field");

    // A second row cannot take a seq that a row already holds.
    let other = timeout_entry(ExecutionId::new());
    insert_entries(conn, std::slice::from_ref(&other))
        .await
        .expect("insert");
    let err = refused(
        conn,
        &stamp.replace(&exec.to_string(), &other.execution_id.as_uuid().to_string()),
    )
    .await;
    assert!(err.contains("duplicate"), "a seq is never reused: {err}");
}

/// The checks refuse a payload in a code column, a free-form list and a
/// digest of the wrong length.
#[tokio::test]
async fn the_checks_refuse_text_outside_the_code_charsets() {
    let mut f = fixture("wl_checks").await;
    let conn = &mut f.conn;
    // A valid row, with one column set to `value`.
    let insert = |column: &str, value: &str| {
        let mut values = vec![
            ("workflow_exec_id", "gen_random_uuid()"),
            ("activity_id", "gen_random_uuid()"),
            ("attempt", "1"),
            ("entry_index", "0"),
            ("step", "'timeout'"),
            ("activity_type", "'a'"),
            ("occurred_at", "now()"),
            ("flags", "0"),
            ("residue", "''"),
            ("irreversible", "''"),
            ("violations", "''"),
        ];
        values.retain(|(name, _)| *name != column);
        values.push((column, value));
        let names: Vec<&str> = values.iter().map(|(name, _)| *name).collect();
        let given: Vec<&str> = values.iter().map(|(_, given)| *given).collect();
        format!(
            "INSERT INTO harvest_write_ledger ({}) VALUES ({})",
            names.join(", "),
            given.join(", ")
        )
    };
    conn.batch_execute(&insert("outcome", "'effect'"))
        .await
        .expect("the base row is valid");
    conn.batch_execute("DELETE FROM harvest_write_ledger")
        .await
        .expect("clear");
    for (column, value) in [
        ("outcome", "'{\"to\":\"alice@example.com\"}'"),
        ("outcome", "'Effect'"),
        ("tool", "'send email'"),
        ("residue", "'observation=mail.read  unknown'"),
        ("residue", "'a=b=c'"),
        ("violations", "'a=b'"),
        ("compensation", "'restored x'"),
        ("waiver", "''"),
        ("flags", "16"),
    ] {
        let sql = insert(column, value);
        let err = refused(conn, &sql).await;
        assert!(err.contains("check"), "{column} = {value}: {err}");
    }
    let err = refused(
        conn,
        "INSERT INTO harvest_write_ledger \
         (workflow_exec_id, activity_id, attempt, entry_index, step, activity_type, \
          occurred_at, flags, residue, irreversible, violations, input_digest) \
         VALUES (gen_random_uuid(), gen_random_uuid(), 1, 0, 'call', 'a', now(), 0, \
                 '', '', '', decode(repeat('00', 31), 'hex'))",
    )
    .await;
    assert!(err.contains("check"), "{err}");
    let err = refused(
        conn,
        "INSERT INTO harvest_write_ledger \
         (workflow_exec_id, activity_id, attempt, entry_index, step, activity_type, \
          occurred_at, flags, residue, irreversible, violations, input_digest) \
         VALUES (gen_random_uuid(), gen_random_uuid(), 1, 0, 'timeout', 'a', now(), 0, \
                 '', '', '', decode(repeat('00', 32), 'hex'))",
    )
    .await;
    assert!(
        err.contains("check"),
        "only a call row holds a digest: {err}"
    );
    assert_eq!(ledger_rows(conn).await, 0);
}

#[derive(diesel::QueryableByName)]
struct KeyRow {
    #[diesel(sql_type = Nullable<Text>)]
    root_id: Option<String>,
}

/// A key is written once. A destroyed key leaves a marker, so no later
/// insert can create a fresh key for the run.
#[tokio::test]
async fn a_destroyed_key_is_never_recreated() {
    let mut f = fixture("wl_keys").await;
    let conn = &mut f.conn;
    let root = LedgerRoot::generate();
    let root_id = code("root-2026");
    let execution = ExecutionId::new();
    let key = LedgerKey::generate();
    let sealed = key.seal(&root, execution);

    assert!(load_key(conn, execution).await.expect("load").is_none());
    assert!(
        insert_key(conn, execution, &root_id, &sealed)
            .await
            .expect("insert")
    );
    let other = LedgerKey::generate().seal(&root, execution);
    assert!(
        !insert_key(conn, execution, &root_id, &other)
            .await
            .expect("insert"),
        "a second key for the run is not written"
    );
    match load_key(conn, execution).await.expect("load") {
        Some(StoredLedgerKey::Live {
            root_id: id,
            sealed: stored,
        }) => {
            assert_eq!(id, root_id);
            assert_eq!(stored.as_bytes(), sealed.as_bytes(), "the first key stays");
        }
        other => panic!("a live key, not {other:?}"),
    }

    let err = refused(
        conn,
        &format!(
            "UPDATE harvest_write_ledger_keys SET root_id = 'other' \
             WHERE workflow_exec_id = '{}'",
            execution.as_uuid()
        ),
    )
    .await;
    assert!(err.contains("append-only"), "{err}");

    assert!(destroy_key(conn, execution).await.expect("destroy"));
    assert_eq!(
        load_key(conn, execution).await.expect("load"),
        Some(StoredLedgerKey::Destroyed)
    );
    assert!(
        !insert_key(conn, execution, &root_id, &sealed)
            .await
            .expect("insert"),
        "a destroyed key is never recreated"
    );
    assert_eq!(
        load_key(conn, execution).await.expect("load"),
        Some(StoredLedgerKey::Destroyed)
    );
    assert!(
        !destroy_key(conn, execution).await.expect("destroy again"),
        "a second destroy finds no key"
    );
    let row: KeyRow = diesel::sql_query(
        "SELECT root_id FROM harvest_write_ledger_keys WHERE workflow_exec_id = $1",
    )
    .bind::<SqlUuid, _>(execution.as_uuid())
    .get_result(conn)
    .await
    .expect("the marker row");
    assert_eq!(row.root_id, None, "the marker holds no key material");

    // A run with no key gets a marker too, so a late insert cannot add one.
    let unkeyed = ExecutionId::new();
    assert!(!destroy_key(conn, unkeyed).await.expect("destroy"));
    assert!(
        !insert_key(conn, unkeyed, &root_id, &sealed)
            .await
            .expect("insert")
    );
}

/// The cursor never lowers its assigned seq or its claim epoch, and a
/// cursor row is never deleted.
#[tokio::test]
async fn the_cursor_never_moves_back() {
    let mut f = fixture("wl_cursor").await;
    let conn = &mut f.conn;
    conn.batch_execute(
        "INSERT INTO harvest_write_ledger_cursor (stream_id, shard_id) \
         VALUES ('harvest_write_ledger', 0); \
         UPDATE harvest_write_ledger_cursor SET last_assigned_seq = 5, claim_epoch = 2;",
    )
    .await
    .expect("provision and advance the cursor");
    let err = refused(
        conn,
        "UPDATE harvest_write_ledger_cursor SET last_assigned_seq = 4",
    )
    .await;
    assert!(err.contains("never moves back"), "{err}");
    let err = refused(
        conn,
        "UPDATE harvest_write_ledger_cursor SET claim_epoch = 1",
    )
    .await;
    assert!(err.contains("never moves back"), "{err}");
    let err = refused(conn, "DELETE FROM harvest_write_ledger_cursor").await;
    assert!(err.contains("never deleted"), "{err}");
    conn.batch_execute("UPDATE harvest_write_ledger_cursor SET last_acked_seq = 5")
        .await
        .expect("the ack moves forward");
}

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

#[derive(diesel::QueryableByName)]
struct Reg {
    #[diesel(sql_type = Nullable<Text>)]
    reg: Option<String>,
}

async fn regclass(conn: &mut AsyncPgConnection, name: &str) -> Option<String> {
    diesel::sql_query(format!("SELECT to_regclass('{name}')::text AS reg"))
        .get_result::<Reg>(conn)
        .await
        .expect("regclass")
        .reg
}

/// The migration reverts and applies again, and the guards come back.
#[tokio::test]
async fn the_write_ledger_migration_reverts_and_applies_again() {
    let mut f = fixture("wl_migration").await;
    let conn = &mut f.conn;
    let dir = migration_dir("harvest_write_ledger");
    let tables = [
        "harvest_write_ledger",
        "harvest_write_ledger_keys",
        "harvest_write_ledger_cursor",
    ];

    run_migration_file(conn, &dir.join("down.sql")).await;
    for table in tables {
        assert_eq!(regclass(conn, table).await, None, "down.sql drops {table}");
    }
    run_migration_file(conn, &dir.join("up.sql")).await;
    for table in tables {
        assert!(regclass(conn, table).await.is_some(), "up.sql adds {table}");
    }

    let entry = timeout_entry(ExecutionId::new());
    insert_entries(conn, std::slice::from_ref(&entry))
        .await
        .expect("insert after the redo");
    let err = refused(
        conn,
        &format!(
            "UPDATE harvest_write_ledger SET attempt = 9 WHERE workflow_exec_id = '{}'",
            entry.execution_id.as_uuid()
        ),
    )
    .await;
    assert!(err.contains("append-only"), "the guard is back: {err}");
}
