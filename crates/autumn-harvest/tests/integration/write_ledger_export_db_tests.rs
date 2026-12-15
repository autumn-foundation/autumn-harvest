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

// ── The opt-in writer (issue #3073) ──────────────────────────────────────────
//
// A real worker runs each workflow against the throwaway database. The
// registry comes from `HarvestBuilder`, as in production. The `SQLite` twin
// runs the same steps through `SqliteRuntime::set_write_ledger`. The module
// reuses the worker harness of `llm_ledger_tests`, which needs `testing`.

#[cfg(feature = "testing")]
mod writer {
    use std::pin::Pin;
    use std::sync::Arc;
    use std::time::Duration;

    use autumn_harvest::builder::HarvestBuilder;
    use autumn_harvest::ledger_digest::{DigestRole, LedgerRoot};
    use autumn_harvest::payload_codec::PayloadCodecs;
    use autumn_harvest::policy::RetryPolicy;
    use autumn_harvest::testing::{ReplayStatus, WorkflowReplayer};
    use autumn_harvest::types::ExecutionId;
    use autumn_harvest::worker::HandlerRegistry;
    use autumn_harvest::write_ledger::pg::{entries_of, load_key};
    use autumn_harvest::write_ledger::{
        LedgerId, LedgerStep, LedgerTag, OUTCOME_EFFECT, ROLE_TOOL_ARGS, ROLE_TOOL_RESULT,
        StoredLedgerEntry, StoredLedgerKey, WriteLedgerConfig,
    };
    use autumn_harvest::{ActivityContext, WorkflowContext};
    use diesel::sql_types::{Text, Uuid as SqlUuid};
    use diesel_async::{AsyncPgConnection, RunQueryDsl};
    use serde_json::{Value, json};

    use super::{code, fixture};
    use crate::llm_ledger_tests::{
        activity_info, build_pool, start, unique_queue, wait_for_completed, wf_info, worker,
    };

    type BoxFut<'a> = Pin<Box<dyn std::future::Future<Output = Result<Value, String>> + Send + 'a>>;

    /// The root of the tests. A deployment holds its root outside the
    /// database.
    pub(super) const ROOT: [u8; 32] = [0x5a; 32];

    /// The tool result that each call step digests.
    pub(super) const CALL_RESULT: &str = "the mail is sent";

    pub(super) fn config() -> WriteLedgerConfig {
        let root = LedgerRoot::from_bytes(&ROOT).expect("a root");
        WriteLedgerConfig::new(code("root-1"), root)
            .with_write_activity("ledger_call_step")
            .expect("a code")
    }

    /// Stage one call entry with its values, when the switch is on.
    fn stage_call(ctx: &ActivityContext, input: &Value) -> Result<(), String> {
        let Some(mut entry) = ctx.write_ledger_entry(LedgerStep::Call) else {
            return Ok(());
        };
        entry.tool = Some(LedgerId::new("send_email").map_err(|e| e.to_string())?);
        entry.outcome = Some(code(OUTCOME_EFFECT));
        let args = input.to_string();
        ctx.record_write(entry, Some(args.as_bytes()), Some(CALL_RESULT.as_bytes()))
            .map_err(|e| e.to_string())
    }

    fn ledger_call_step(ctx: &ActivityContext, input: Value) -> BoxFut<'_> {
        Box::pin(async move {
            stage_call(ctx, &input)?;
            Ok(json!({"sent": true}))
        })
    }

    fn ledger_local_step(ctx: &ActivityContext, input: Value) -> BoxFut<'_> {
        Box::pin(async move {
            stage_call(ctx, &input)?;
            Ok(json!({"sent": "local"}))
        })
    }

    /// A step that stages its entry, then commits through
    /// `run_transactional`. The commit stores the entry.
    fn ledger_txn_step(ctx: &ActivityContext, input: Value) -> BoxFut<'_> {
        Box::pin(async move {
            stage_call(ctx, &input)?;
            ctx.run_transactional(|_conn| Box::pin(async move { Ok(json!({"sent": "txn"})) }))
                .await
        })
    }

    /// A compensation stages refs and codes only.
    fn ledger_compensate_step(ctx: &ActivityContext, _input: Value) -> BoxFut<'_> {
        Box::pin(async move {
            if let Some(mut entry) = ctx.write_ledger_entry(LedgerStep::Compensation) {
                entry.compensation = Some(LedgerTag::new(code("restored"), None));
                ctx.record_write(entry, None, None)
                    .map_err(|e| e.to_string())?;
            }
            Ok(json!({"status": "restored"}))
        })
    }

    /// A step that stages its entry, then fails for good.
    fn ledger_failing_step(ctx: &ActivityContext, input: Value) -> BoxFut<'_> {
        Box::pin(async move {
            stage_call(ctx, &input)?;
            Err("the provider refused the write".to_string())
        })
    }

    fn wf_two_calls(ctx: &WorkflowContext, _input: Value) -> BoxFut<'_> {
        Box::pin(async move {
            let queue = ctx.queue_name().to_string();
            let first = ctx
                .execute_activity_raw("ledger_call_step", json!({"to": "alice"}), &queue)
                .await
                .map_err(|e| e.to_string())?;
            let second = ctx
                .execute_activity_raw("ledger_call_step", json!({"to": "bob"}), &queue)
                .await
                .map_err(|e| e.to_string())?;
            Ok(json!([first, second]))
        })
    }

    fn wf_compensation(ctx: &WorkflowContext, input: Value) -> BoxFut<'_> {
        Box::pin(async move {
            let queue = ctx.queue_name().to_string();
            ctx.execute_activity_raw("ledger_compensate_step", input, &queue)
                .await
                .map_err(|e| e.to_string())
        })
    }

    fn wf_failed_call(ctx: &WorkflowContext, input: Value) -> BoxFut<'_> {
        Box::pin(async move {
            let queue = ctx.queue_name().to_string();
            let failed = ctx
                .execute_activity_raw("ledger_failing_step", input, &queue)
                .await;
            Ok(json!(failed.is_err()))
        })
    }

    fn wf_txn_call(ctx: &WorkflowContext, input: Value) -> BoxFut<'_> {
        Box::pin(async move {
            let queue = ctx.queue_name().to_string();
            ctx.execute_activity_raw("ledger_txn_step", input, &queue)
                .await
                .map_err(|e| e.to_string())
        })
    }

    fn wf_local_call(ctx: &WorkflowContext, input: Value) -> BoxFut<'_> {
        Box::pin(async move {
            ctx.execute_local_activity_raw("ledger_local_step", input, None, None)
                .await
                .map_err(|e| e.to_string())
        })
    }

    /// The registry of every step, built through `HarvestBuilder`.
    fn registry(queue: &'static str, ledger: Option<WriteLedgerConfig>) -> Arc<HandlerRegistry> {
        let once = Some(RetryPolicy::fixed(1, Duration::ZERO));
        let mut builder = HarvestBuilder::new()
            .workflows(vec![
                wf_info("wl_two_calls", wf_two_calls),
                wf_info("wl_compensation", wf_compensation),
                wf_info("wl_failed_call", wf_failed_call),
                wf_info("wl_local_call", wf_local_call),
                wf_info("wl_txn_call", wf_txn_call),
            ])
            .activities(vec![
                activity_info(
                    "ledger_call_step",
                    queue,
                    false,
                    once.clone(),
                    ledger_call_step,
                ),
                activity_info(
                    "ledger_compensate_step",
                    queue,
                    false,
                    once.clone(),
                    ledger_compensate_step,
                ),
                activity_info(
                    "ledger_failing_step",
                    queue,
                    false,
                    once.clone(),
                    ledger_failing_step,
                ),
                activity_info(
                    "ledger_txn_step",
                    queue,
                    false,
                    once.clone(),
                    ledger_txn_step,
                ),
                activity_info("ledger_local_step", queue, true, once, ledger_local_step),
            ]);
        if let Some(ledger) = ledger {
            builder = builder.write_ledger(ledger);
        }
        let (registry, _dags, _schedules, _config) = builder.build().into_worker_parts();
        Arc::new(registry)
    }

    /// Run `workflow` to completion on a worker of `url`.
    pub(super) async fn run(
        url: &str,
        conn: &mut AsyncPgConnection,
        workflow: &'static str,
        ledger: Option<WriteLedgerConfig>,
    ) -> ExecutionId {
        let queue = unique_queue("wl");
        let registry = registry(queue, ledger);
        let pool = build_pool(url);
        let workflow_id = format!("wl-{}", uuid::Uuid::new_v4().simple());
        let exec = start(
            conn,
            &PayloadCodecs::default(),
            workflow,
            &workflow_id,
            queue,
        )
        .await;
        let worker = worker(queue, registry);
        let handle = tokio::spawn({
            let worker = Arc::clone(&worker);
            async move { worker.run(&pool).await }
        });
        wait_for_completed(conn, exec).await;
        handle.abort();
        exec
    }

    pub(super) async fn key_rows(conn: &mut AsyncPgConnection) -> i64 {
        #[derive(diesel::QueryableByName)]
        struct Count {
            #[diesel(sql_type = diesel::sql_types::BigInt)]
            n: i64,
        }
        let row: Count = diesel::sql_query("SELECT count(*) AS n FROM harvest_write_ledger_keys")
            .get_result(conn)
            .await
            .expect("count the keys");
        row.n
    }

    /// The type and the output of each event, with no id or time.
    async fn history_shape(
        conn: &mut AsyncPgConnection,
        exec: ExecutionId,
    ) -> Vec<(String, Option<Value>)> {
        #[derive(diesel::QueryableByName)]
        struct Row {
            #[diesel(sql_type = Text)]
            event_type: String,
            #[diesel(sql_type = diesel::sql_types::Nullable<diesel::sql_types::Jsonb>)]
            output: Option<Value>,
        }
        let rows: Vec<Row> = diesel::sql_query(
            "SELECT event_type, event_data->'data'->'output' AS output FROM harvest_events \
              WHERE workflow_exec_id = $1 ORDER BY event_id",
        )
        .bind::<SqlUuid, _>(exec.as_uuid())
        .load(conn)
        .await
        .expect("load the history");
        rows.into_iter().map(|r| (r.event_type, r.output)).collect()
    }

    /// The digest of each value matches under the unsealed key of the run.
    async fn assert_digests(
        conn: &mut AsyncPgConnection,
        exec: ExecutionId,
        row: &StoredLedgerEntry,
        args: &str,
    ) {
        let Some(StoredLedgerKey::Live { root_id, sealed }) =
            load_key(conn, exec).await.expect("load the key")
        else {
            panic!("a run that digests a value has a live key");
        };
        assert_eq!(root_id.as_str(), "root-1");
        let root = LedgerRoot::from_bytes(&ROOT).expect("a root");
        let key = sealed.unseal(&root, exec);
        let input = row.entry.input_digest.as_ref().expect("an input digest");
        let output = row.entry.output_digest.as_ref().expect("an output digest");
        let args_role = DigestRole::new(ROLE_TOOL_ARGS).expect("a role");
        let result_role = DigestRole::new(ROLE_TOOL_RESULT).expect("a role");
        assert!(key.matches(args_role, args.as_bytes(), input));
        assert!(key.matches(result_role, CALL_RESULT.as_bytes(), output));
        assert!(!key.matches(args_role, CALL_RESULT.as_bytes(), input));
    }

    /// A sink that keeps each record it gets.
    #[derive(Default)]
    pub(super) struct Keep(
        pub(super) std::sync::Mutex<Vec<autumn_harvest::write_ledger::WriteLedgerRecord>>,
    );

    impl autumn_harvest::write_ledger::WriteLedgerSink for Keep {
        fn deliver<'a>(
            &'a self,
            batch: &'a autumn_harvest::write_ledger::WriteLedgerBatch<'a>,
        ) -> autumn_harvest::audit_export::SinkFuture<'a> {
            self.0
                .lock()
                .expect("lock")
                .extend_from_slice(batch.records);
            Box::pin(async { autumn_harvest::audit_export::SinkAttempt::success(204) })
        }
    }

    /// Issue #3074: a worker with an export streams its ledger rows through
    /// the audit export resident. Each record names its run and carries a
    /// keyed digest.
    #[tokio::test]
    async fn the_worker_streams_its_ledger_through_the_checker() {
        let mut f = fixture("wl_worker_stream").await;
        let url = f.db.url();
        let sink = Arc::new(Keep::default());
        let export = autumn_harvest::write_ledger::WriteLedgerExport::new(
            Arc::clone(&sink) as Arc<dyn autumn_harvest::write_ledger::WriteLedgerSink>,
            autumn_harvest::completion_callback::CallbackSecret::new(b"secret".to_vec()),
            autumn_harvest::audit_chain::AuditChainKey::new(vec![3_u8; 32]).expect("a key"),
        )
        .expect("an export");
        let queue = unique_queue("wl");
        let registry = registry(queue, Some(config().with_export(export)));
        let pool = build_pool(&url);
        let workflow_id = format!("wl-{}", uuid::Uuid::new_v4().simple());
        let exec = start(
            &mut f.conn,
            &PayloadCodecs::default(),
            "wl_two_calls",
            &workflow_id,
            queue,
        )
        .await;
        let worker = worker(queue, registry);
        let handle = tokio::spawn({
            let worker = Arc::clone(&worker);
            async move { worker.run(&pool).await }
        });
        wait_for_completed(&mut f.conn, exec).await;
        let deadline = std::time::Instant::now() + Duration::from_secs(20);
        while sink.0.lock().expect("lock").len() < 2 {
            assert!(
                std::time::Instant::now() < deadline,
                "the checker streamed no ledger row"
            );
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
        handle.abort();
        let records = sink.0.lock().expect("lock").clone();
        assert_eq!(records.len(), 2);
        for (index, record) in records.iter().enumerate() {
            record.check().expect("a valid record");
            assert_eq!(record.stamp().seq, i64::try_from(index).expect("small") + 1);
            assert_eq!(record.entry().execution_id, exec);
            assert!(record.entry().input_digest.is_some());
        }
    }

    /// The acceptance case of issue #3073: a run that does not opt in writes
    /// no ledger row and no key, and records the same history.
    #[tokio::test]
    async fn no_opt_in_writes_no_ledger_row() {
        let mut f = fixture("wl_no_opt_in").await;
        let url = f.db.url();
        let off = run(&url, &mut f.conn, "wl_two_calls", None).await;
        assert_eq!(entries_of(&mut f.conn, off).await.expect("read").len(), 0);
        assert_eq!(load_key(&mut f.conn, off).await.expect("load"), None);
        assert_eq!(super::ledger_rows(&mut f.conn).await, 0);
        assert_eq!(key_rows(&mut f.conn).await, 0);

        // The same workflow with the switch on records the same history.
        let on = run(&url, &mut f.conn, "wl_two_calls", Some(config())).await;
        assert_eq!(
            history_shape(&mut f.conn, off).await,
            history_shape(&mut f.conn, on).await,
            "the ledger changes no event and no activity result"
        );
        assert_eq!(super::ledger_rows(&mut f.conn).await, 2);
    }

    /// A history recorded before phase 5 replays strictly, and so does a
    /// history recorded with the switch on. The ledger adds no event.
    #[tokio::test]
    async fn a_pre_phase_history_replays_strictly() {
        let mut f = fixture("wl_replay").await;
        let url = f.db.url();
        let before = run(&url, &mut f.conn, "wl_two_calls", None).await;
        let after = run(&url, &mut f.conn, "wl_two_calls", Some(config())).await;
        for (label, exec) in [("before phase 5", before), ("with the switch on", after)] {
            let history = autumn_harvest::store::load_history(&mut f.conn, exec)
                .await
                .expect("load the history");
            let report = WorkflowReplayer::new()
                .register_fn("wl_two_calls", wf_two_calls)
                .replay_from_events(history.events)
                .await;
            assert!(
                matches!(report.status, ReplayStatus::ReplaySucceeded),
                "replay {label} must succeed:\n{report}"
            );
        }
    }

    /// With the switch on, each resolved call records one row. Each digest
    /// is an HMAC under the one key of the run.
    #[tokio::test]
    async fn with_the_switch_on_each_call_records_one_row() {
        let mut f = fixture("wl_one_row_per_call").await;
        let url = f.db.url();
        let exec = run(&url, &mut f.conn, "wl_two_calls", Some(config())).await;
        let rows = entries_of(&mut f.conn, exec).await.expect("read");
        assert_eq!(rows.len(), 2, "one row per call: {rows:?}");
        assert_ne!(rows[0].entry.activity_id, rows[1].entry.activity_id);
        for row in &rows {
            assert_eq!(row.entry.execution_id, exec);
            assert_eq!(row.entry.step, LedgerStep::Call);
            assert_eq!(row.entry.activity_type.as_str(), "ledger_call_step");
            assert_eq!(row.entry.attempt, 1);
            assert_eq!(
                row.entry.tool.as_ref().map(LedgerId::as_str),
                Some("send_email")
            );
            assert_eq!(row.entry_index, 0);
            assert!(row.export.is_none(), "the claim of #3074 stamps a row");
        }
        assert_digests(
            &mut f.conn,
            exec,
            &rows[0],
            &json!({"to": "alice"}).to_string(),
        )
        .await;
        assert_digests(
            &mut f.conn,
            exec,
            &rows[1],
            &json!({"to": "bob"}).to_string(),
        )
        .await;
        assert_eq!(key_rows(&mut f.conn).await, 1, "one key per run");
    }

    /// A local activity stores its entry with its completion event.
    #[tokio::test]
    async fn a_local_activity_records_its_row_with_its_completion() {
        let mut f = fixture("wl_local").await;
        let url = f.db.url();
        let exec = run(&url, &mut f.conn, "wl_local_call", Some(config())).await;
        let rows = entries_of(&mut f.conn, exec).await.expect("read");
        assert_eq!(rows.len(), 1, "{rows:?}");
        assert_eq!(rows[0].entry.activity_type.as_str(), "ledger_local_step");
        let args = json!({"prompt": "summarise"}).to_string();
        assert_digests(&mut f.conn, exec, &rows[0], &args).await;
    }

    /// A transactional commit stores the entry once, in its own
    /// transaction. The worker completion then stores no second copy.
    #[tokio::test]
    async fn a_transactional_commit_records_its_row_once() {
        let mut f = fixture("wl_txn").await;
        let url = f.db.url();
        let exec = run(&url, &mut f.conn, "wl_txn_call", Some(config())).await;
        let rows = entries_of(&mut f.conn, exec).await.expect("read");
        assert_eq!(rows.len(), 1, "{rows:?}");
        assert_eq!(rows[0].entry.activity_type.as_str(), "ledger_txn_step");
        let args = json!({"prompt": "summarise"}).to_string();
        assert_digests(&mut f.conn, exec, &rows[0], &args).await;
    }

    /// A compensation step holds codes only, so its run gets no key.
    #[tokio::test]
    async fn a_compensation_step_creates_no_key() {
        let mut f = fixture("wl_compensation").await;
        let url = f.db.url();
        let exec = run(&url, &mut f.conn, "wl_compensation", Some(config())).await;
        let rows = entries_of(&mut f.conn, exec).await.expect("read");
        assert_eq!(rows.len(), 1, "{rows:?}");
        assert_eq!(rows[0].entry.step, LedgerStep::Compensation);
        assert!(rows[0].entry.input_digest.is_none());
        assert!(rows[0].entry.output_digest.is_none());
        assert_eq!(load_key(&mut f.conn, exec).await.expect("load"), None);
        assert_eq!(key_rows(&mut f.conn).await, 0);
    }

    /// A failed attempt drops its staged entry, as it drops its LLM calls.
    #[tokio::test]
    async fn a_failed_attempt_writes_no_ledger_row() {
        let mut f = fixture("wl_failed").await;
        let url = f.db.url();
        let exec = run(&url, &mut f.conn, "wl_failed_call", Some(config())).await;
        assert_eq!(entries_of(&mut f.conn, exec).await.expect("read").len(), 0);
        assert_eq!(key_rows(&mut f.conn).await, 0);
    }
}

#[cfg(feature = "testing")]
mod erasure;
mod stream;
