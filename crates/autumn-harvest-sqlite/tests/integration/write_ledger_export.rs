//! The write ledger store on `SQLite` (issue #3072, epic #2972 phase 5).
//!
//! This is the twin of the Postgres suite
//! `crates/autumn-harvest/tests/integration/write_ledger_export_db_tests.rs`.
//! It holds the same cases. [`SqliteRuntime::open`] adds the three ledger
//! tables and their guards to each file, an older one included.

// A `#[workflow]` must be `async`, even when its body has no `.await`.
#![allow(clippy::unused_async)]

use autumn_harvest::ledger_digest::{DigestRole, LedgerKey, LedgerRoot};
use autumn_harvest::prelude::*;
use autumn_harvest::time::Timestamp;
use autumn_harvest::types::{ActivityExecId, ExecutionId};
use autumn_harvest::write_ledger::{
    LedgerCallRef, LedgerClass, LedgerCode, LedgerCodes, LedgerId, LedgerStep, LedgerTag,
    LedgerTags, LedgerUnknown, MAX_LEDGER_ENTRIES_PER_ATTEMPT, OUTCOME_EFFECT, OUTCOME_UNKNOWN,
    ROLE_TOOL_ARGS, ROLE_TOOL_RESULT, StoredLedgerKey, WriteLedgerEntry,
};
use autumn_harvest_sqlite::SqliteRuntime;
use autumn_harvest_sqlite::write_ledger::{
    destroy_key, entries_of, insert_entries, insert_key, load_key,
};
use rusqlite::Connection;
use serde_json::json;

#[workflow]
async fn echo(_ctx: &WorkflowContext, n: i64) -> Result<i64, String> {
    Ok(n)
}

/// A file that a runtime opened and closed, and a connection to it.
fn ledger_file() -> (tempfile::TempDir, Connection) {
    let dir = tempfile::tempdir().expect("a temp dir");
    let path = dir.path().join("ledger.sqlite3");
    drop(SqliteRuntime::open(&path).expect("open"));
    let conn = Connection::open(&path).expect("connect");
    (dir, conn)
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

fn ledger_rows(conn: &Connection) -> i64 {
    conn.query_row("SELECT count(*) FROM harvest_write_ledger", [], |r| {
        r.get(0)
    })
    .expect("count")
}

/// Run `sql` and return its error text. Panics when the statement succeeds.
fn refused(conn: &Connection, sql: &str) -> String {
    match conn.execute_batch(sql) {
        Ok(()) => panic!("the statement must be refused: {sql}"),
        Err(err) => err.to_string(),
    }
}

/// The acceptance case of issue #3072 on `SQLite`: a ledger record
/// round-trips through the store.
#[test]
fn a_ledger_record_round_trips_through_the_store() {
    let (_dir, conn) = ledger_file();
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
        insert_entries(&conn, &[call.clone(), second.clone()]).expect("insert two calls"),
        2
    );
    assert_eq!(
        insert_entries(&conn, std::slice::from_ref(&timeout)).expect("insert a timeout"),
        1
    );
    assert_eq!(
        insert_entries(&conn, std::slice::from_ref(&compensation)).expect("insert"),
        1
    );

    let stored = entries_of(&conn, execution).expect("read the run");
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

    let comp = entries_of(&conn, compensation.execution_id).expect("read");
    assert_eq!(comp.len(), 1);
    assert_eq!(comp[0].entry, compensation);

    let args = DigestRole::new(ROLE_TOOL_ARGS).expect("a role");
    let digest = by_index[0].entry.input_digest.as_ref().expect("a digest");
    assert!(key.matches(args, br#"{"to":"alice@example.com"}"#, digest));
}

/// A finer time keeps its microseconds on each backend.
#[test]
fn a_nanosecond_time_reads_back_as_its_microsecond() {
    let (_dir, conn) = ledger_file();
    let mut entry = timeout_entry(ExecutionId::new());
    entry.occurred_at = "2026-12-14T17:21:14.123456789Z".parse().expect("a time");
    insert_entries(&conn, std::slice::from_ref(&entry)).expect("insert");
    let stored = entries_of(&conn, entry.execution_id).expect("read");
    assert_eq!(
        stored[0].entry.occurred_at,
        "2026-12-14T17:21:14.123456Z"
            .parse::<Timestamp>()
            .expect("a time")
    );
}

/// A second insert of one attempt writes nothing and changes nothing.
#[test]
fn a_repeated_insert_of_an_attempt_is_a_no_op() {
    let (_dir, conn) = ledger_file();
    let entry = timeout_entry(ExecutionId::new());
    insert_entries(&conn, std::slice::from_ref(&entry)).expect("insert");
    let again = insert_entries(&conn, std::slice::from_ref(&entry)).expect("a repeat");
    assert_eq!(again, 0);
    assert_eq!(ledger_rows(&conn), 1);
}

/// The store checks each entry before it sends any SQL.
#[test]
fn the_store_refuses_an_invalid_batch_before_any_write() {
    let (_dir, conn) = ledger_file();
    let key = LedgerKey::generate();

    let mut digested = compensation_entry(&call_entry(&key, ExecutionId::new()));
    digested.input_digest = Some(key.digest(DigestRole::new("tool_args").expect("r"), b"x"));
    insert_entries(&conn, &[digested]).expect_err("a digest on a compensation is refused");

    let a = timeout_entry(ExecutionId::new());
    let b = timeout_entry(ExecutionId::new());
    insert_entries(&conn, &[a.clone(), b]).expect_err("a batch of two attempts is refused");

    let many = vec![a; MAX_LEDGER_ENTRIES_PER_ATTEMPT + 1];
    insert_entries(&conn, &many).expect_err("a batch over the cap is refused");

    assert_eq!(ledger_rows(&conn), 0, "no refused batch writes a row");
    assert_eq!(insert_entries(&conn, &[]).expect("empty"), 0);
}

/// A row may be stamped once, by the claim. Every other `UPDATE` fails, and
/// so does an `INSERT OR REPLACE` over a stored row.
#[test]
fn a_stamped_ledger_row_refuses_update() {
    let (_dir, conn) = ledger_file();
    let entry = timeout_entry(ExecutionId::new());
    insert_entries(&conn, std::slice::from_ref(&entry)).expect("insert");
    let exec = entry.execution_id.to_string();

    let err = refused(
        &conn,
        &format!("UPDATE harvest_write_ledger SET outcome = 'effect' WHERE exec_id = '{exec}'"),
    );
    assert!(err.contains("append-only"), "{err}");

    let err = refused(
        &conn,
        &format!("UPDATE harvest_write_ledger SET export_seq = 1 WHERE exec_id = '{exec}'"),
    );
    assert!(
        err.contains("CHECK"),
        "a partial stamp breaks the check: {err}"
    );

    let stamp = format!(
        "UPDATE harvest_write_ledger SET export_seq = 1, \
         chain_prev = zeroblob(32), chain_hash = unhex(printf('%.64c', 'a')) \
         WHERE exec_id = '{exec}'"
    );
    conn.execute_batch(&stamp).expect("the first stamp");

    let err = refused(&conn, &stamp);
    assert!(err.contains("append-only"), "a second stamp fails: {err}");
    let err = refused(
        &conn,
        &format!("UPDATE harvest_write_ledger SET attempt = 9 WHERE exec_id = '{exec}'"),
    );
    assert!(err.contains("append-only"), "{err}");

    let stored = entries_of(&conn, entry.execution_id).expect("read");
    let export = stored[0].export.as_ref().expect("the row is stamped");
    assert_eq!(export.seq, 1);
    assert_eq!(export.chain_prev, [0; 32]);
    assert_eq!(export.chain_hash, [0xaa; 32]);
    assert_eq!(stored[0].entry, entry, "the stamp changes no entry field");

    let other = timeout_entry(ExecutionId::new());
    insert_entries(&conn, std::slice::from_ref(&other)).expect("insert");
    let err = refused(
        &conn,
        &stamp.replace(&exec, &other.execution_id.to_string()),
    );
    assert!(err.contains("UNIQUE"), "a seq is never reused: {err}");

    let err = refused(
        &conn,
        &format!(
            "INSERT OR REPLACE INTO harvest_write_ledger \
             SELECT * FROM harvest_write_ledger WHERE exec_id = '{exec}'"
        ),
    );
    assert!(err.contains("append-only"), "{err}");
}

/// The checks refuse a payload in a code column, a free-form list and a
/// digest of the wrong length.
#[test]
fn the_checks_refuse_text_outside_the_code_charsets() {
    let (_dir, conn) = ledger_file();
    let insert = |column: &str, value: &str| {
        let mut values = vec![
            ("exec_id", "'00000000-0000-4000-8000-000000000001'"),
            ("activity_id", "'00000000-0000-4000-8000-000000000002'"),
            ("attempt", "1"),
            ("entry_index", "0"),
            ("step", "'timeout'"),
            ("activity_type", "'a'"),
            ("occurred_at_us", "0"),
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
    conn.execute_batch(&insert("outcome", "'effect'"))
        .expect("the base row is valid");
    conn.execute_batch("DELETE FROM harvest_write_ledger")
        .expect("clear");
    for (column, value) in [
        ("outcome", "'{\"to\":\"alice@example.com\"}'"),
        ("outcome", "'Effect'"),
        ("tool", "'send email'"),
        ("residue", "'observation=mail.read  unknown'"),
        ("residue", "'=x'"),
        ("violations", "'a=b'"),
        ("compensation", "'restored x'"),
        ("waiver", "''"),
        ("flags", "16"),
        ("step", "'commit'"),
        ("input_digest", "zeroblob(32)"),
    ] {
        let sql = insert(column, value);
        let err = refused(&conn, &sql);
        assert!(err.contains("CHECK"), "{column} = {value}: {err}");
    }
    let short_digest = insert("input_digest", "zeroblob(31)").replace("'timeout'", "'call'");
    let err = refused(&conn, &short_digest);
    assert!(err.contains("CHECK"), "a digest is 32 bytes: {err}");
    assert_eq!(ledger_rows(&conn), 0);
}

/// A key is written once. A destroyed key leaves a marker, so no later
/// insert can create a fresh key for the run.
#[test]
fn a_destroyed_key_is_never_recreated() {
    let (_dir, conn) = ledger_file();
    let root = LedgerRoot::generate();
    let root_id = code("root-2026");
    let execution = ExecutionId::new();
    let sealed = LedgerKey::generate().seal(&root, execution);

    assert!(load_key(&conn, execution).expect("load").is_none());
    assert!(insert_key(&conn, execution, &root_id, &sealed).expect("insert"));
    let other = LedgerKey::generate().seal(&root, execution);
    assert!(
        !insert_key(&conn, execution, &root_id, &other).expect("insert"),
        "a second key for the run is not written"
    );
    match load_key(&conn, execution).expect("load") {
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
        &conn,
        &format!(
            "UPDATE harvest_write_ledger_keys SET root_id = 'other' WHERE exec_id = '{execution}'"
        ),
    );
    assert!(err.contains("append-only"), "{err}");
    let err = refused(
        &conn,
        &format!(
            "INSERT OR REPLACE INTO harvest_write_ledger_keys (exec_id, created_at) \
             VALUES ('{execution}', 0)"
        ),
    );
    assert!(err.contains("append-only"), "{err}");

    assert!(destroy_key(&conn, execution).expect("destroy"));
    assert_eq!(
        load_key(&conn, execution).expect("load"),
        Some(StoredLedgerKey::Destroyed)
    );
    assert!(
        !insert_key(&conn, execution, &root_id, &sealed).expect("insert"),
        "a destroyed key is never recreated"
    );
    assert_eq!(
        load_key(&conn, execution).expect("load"),
        Some(StoredLedgerKey::Destroyed)
    );
    assert!(!destroy_key(&conn, execution).expect("destroy again"));
    let root_left: Option<String> = conn
        .query_row(
            "SELECT root_id FROM harvest_write_ledger_keys WHERE exec_id = ?1",
            [execution.to_string()],
            |r| r.get(0),
        )
        .expect("the marker row");
    assert_eq!(root_left, None, "the marker holds no key material");

    let unkeyed = ExecutionId::new();
    assert!(!destroy_key(&conn, unkeyed).expect("destroy"));
    assert!(!insert_key(&conn, unkeyed, &root_id, &sealed).expect("insert"));
}

/// Whether `needle` occurs in the bytes of the file at `path`, or of its
/// write-ahead log.
fn file_holds(path: &std::path::Path, needle: &[u8]) -> bool {
    let mut found = false;
    for candidate in [path.to_path_buf(), path.with_extension("sqlite3-wal")] {
        let Ok(bytes) = std::fs::read(&candidate) else {
            continue;
        };
        found |= bytes.windows(needle.len()).any(|window| window == needle);
    }
    found
}

/// A destroyed key leaves no copy of its sealed bytes in a freed page. The
/// root stays configured, so a copy of the sealed key in the file would
/// unseal the key again (R29).
#[test]
fn a_destroyed_key_leaves_no_sealed_bytes_in_the_file() {
    let dir = tempfile::tempdir().expect("a temp dir");
    let path = dir.path().join("ledger.sqlite3");
    let rt = SqliteRuntime::open(&path).expect("open");
    let conn = Connection::open(&path).expect("connect");
    let root = LedgerRoot::generate();
    let root_id = code("root-2026");
    // Three keys on one page. Retention then purges the oldest one, so the
    // freed space of the destroyed key joins a free block. The marker then
    // lands in that block, not over the sealed bytes.
    let purged = ExecutionId::new();
    let execution = ExecutionId::new();
    let kept = ExecutionId::new();
    let sealed = LedgerKey::generate().seal(&root, execution);
    for (run, key) in [
        (purged, LedgerKey::generate().seal(&root, purged)),
        (execution, sealed),
        (kept, LedgerKey::generate().seal(&root, kept)),
    ] {
        assert!(insert_key(&conn, run, &root_id, &key).expect("insert"));
    }
    conn.execute(
        "DELETE FROM harvest_write_ledger_keys WHERE exec_id = ?1",
        [purged.to_string()],
    )
    .expect("retention deletes a key row");
    conn.execute_batch("PRAGMA wal_checkpoint(TRUNCATE);")
        .expect("checkpoint");
    assert!(
        file_holds(&path, sealed.as_bytes().as_slice()),
        "the live key is in the file"
    );

    assert!(rt.destroy_write_ledger_key(execution).expect("destroy"));
    conn.execute_batch("PRAGMA wal_checkpoint(TRUNCATE);")
        .expect("checkpoint");
    assert!(
        !file_holds(&path, sealed.as_bytes().as_slice()),
        "a freed page keeps the sealed key"
    );
}

/// The cursor never lowers its assigned seq or its claim epoch, and a
/// cursor row is never deleted.
#[test]
fn the_cursor_never_moves_back() {
    let (_dir, conn) = ledger_file();
    conn.execute_batch(
        "INSERT INTO harvest_write_ledger_cursor (stream_id, shard_id) \
         VALUES ('harvest_write_ledger', 0); \
         UPDATE harvest_write_ledger_cursor SET last_assigned_seq = 5, claim_epoch = 2;",
    )
    .expect("provision and advance the cursor");
    let err = refused(
        &conn,
        "UPDATE harvest_write_ledger_cursor SET last_assigned_seq = 4",
    );
    assert!(err.contains("never moves back"), "{err}");
    let err = refused(
        &conn,
        "UPDATE harvest_write_ledger_cursor SET claim_epoch = 1",
    );
    assert!(err.contains("never moves back"), "{err}");
    let err = refused(&conn, "DELETE FROM harvest_write_ledger_cursor");
    assert!(err.contains("never deleted"), "{err}");
    let err = refused(
        &conn,
        "INSERT OR REPLACE INTO harvest_write_ledger_cursor (stream_id, shard_id) \
         VALUES ('harvest_write_ledger', 0)",
    );
    assert!(err.contains("never deleted"), "{err}");
    conn.execute_batch("UPDATE harvest_write_ledger_cursor SET last_acked_seq = 5")
        .expect("the ack moves forward");
}

/// An older file gains the tables on its next open, and a run there keeps
/// its bytes: the runtime writes no ledger row.
#[tokio::test]
async fn an_older_file_gains_the_tables_and_a_run_writes_no_row() {
    let dir = tempfile::tempdir().expect("a temp dir");
    let path = dir.path().join("old.sqlite3");
    let mut rt = SqliteRuntime::open(&path).expect("open");
    rt.register_workflow(&echo_info());
    let exec = rt.start_workflow("echo", json!(7)).expect("start");
    rt.run_until_blocked(exec).await.expect("run");
    drop(rt);

    let conn = Connection::open(&path).expect("connect");
    conn.execute_batch(
        "DROP TABLE harvest_write_ledger; DROP TABLE harvest_write_ledger_keys; \
         DROP TABLE harvest_write_ledger_cursor; DROP TABLE harvest_write_ledger_file;",
    )
    .expect("make the file look older");
    drop(conn);

    drop(SqliteRuntime::open(&path).expect("reopen"));
    let conn = Connection::open(&path).expect("connect");
    assert_eq!(ledger_rows(&conn), 0, "a run with no opt-in writes no row");
    let triggers: i64 = conn
        .query_row(
            "SELECT count(*) FROM sqlite_master WHERE type = 'trigger' \
             AND tbl_name LIKE 'harvest_write_ledger%'",
            [],
            |r| r.get(0),
        )
        .expect("count the guards");
    assert_eq!(triggers, 10, "each guard is back");
    let shard: i64 = conn
        .query_row("SELECT shard_id FROM harvest_write_ledger_file", [], |r| {
            r.get(0)
        })
        .expect("the file drew its shard");
    assert!(shard > 0, "{shard}");
}

// ── The opt-in writer (issue #3073) ──────────────────────────────────────────
//
// The twin of the `writer` module of the Postgres suite. The runtime gets the
// config through `SqliteRuntime::set_write_ledger`, as the plugin passes it.

mod writer {
    use std::sync::Arc;
    use std::time::Duration;

    use autumn_harvest::ledger_digest::{DigestRole, LedgerRoot};
    use autumn_harvest::policy::RetryPolicy;
    use autumn_harvest::prelude::*;
    use autumn_harvest::testing::{ReplayStatus, WorkflowReplayer};
    use autumn_harvest::types::ExecutionId;
    use autumn_harvest::write_ledger::{
        LedgerId, LedgerStep, LedgerTag, OUTCOME_EFFECT, ROLE_TOOL_ARGS, ROLE_TOOL_RESULT,
        StoredLedgerEntry, StoredLedgerKey, WriteLedgerConfig,
    };
    use autumn_harvest_sqlite::write_ledger::{entries_of, load_key};
    use autumn_harvest_sqlite::{RunState, SqliteRuntime};
    use rusqlite::Connection;
    use serde_json::{Value, json};

    use super::code;

    /// The root of the tests, as in the Postgres suite.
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

    #[activity(retry = RetryPolicy::fixed(1, Duration::ZERO))]
    async fn ledger_call_step(ctx: &ActivityContext, input: Value) -> Result<Value, String> {
        stage_call(ctx, &input)?;
        Ok(json!({"sent": true}))
    }

    #[activity(local = true, retry = RetryPolicy::fixed(1, Duration::ZERO))]
    async fn ledger_local_step(ctx: &ActivityContext, input: Value) -> Result<Value, String> {
        stage_call(ctx, &input)?;
        Ok(json!({"sent": "local"}))
    }

    /// A compensation stages refs and codes only.
    #[activity(retry = RetryPolicy::fixed(1, Duration::ZERO))]
    async fn ledger_compensate_step(ctx: &ActivityContext, input: Value) -> Result<Value, String> {
        let _ = input;
        if let Some(mut entry) = ctx.write_ledger_entry(LedgerStep::Compensation) {
            entry.compensation = Some(LedgerTag::new(code("restored"), None));
            ctx.record_write(entry, None, None)
                .map_err(|e| e.to_string())?;
        }
        Ok(json!({"status": "restored"}))
    }

    /// A step that stages its entry, then fails for good.
    #[activity(retry = RetryPolicy::fixed(1, Duration::ZERO))]
    async fn ledger_failing_step(ctx: &ActivityContext, input: Value) -> Result<Value, String> {
        stage_call(ctx, &input)?;
        Err("the provider refused the write".to_string())
    }

    #[workflow]
    async fn wl_two_calls(ctx: &WorkflowContext, input: Value) -> Result<Value, String> {
        let _ = input;
        let first: Value = ctx
            .execute_activity(&ledger_call_step_info(), json!({"to": "alice"}))
            .await
            .map_err(|e| e.to_string())?;
        let second: Value = ctx
            .execute_activity(&ledger_call_step_info(), json!({"to": "bob"}))
            .await
            .map_err(|e| e.to_string())?;
        Ok(json!([first, second]))
    }

    #[workflow]
    async fn wl_compensation(ctx: &WorkflowContext, input: Value) -> Result<Value, String> {
        ctx.execute_activity(&ledger_compensate_step_info(), input)
            .await
            .map_err(|e| e.to_string())
    }

    #[workflow]
    async fn wl_failed_call(ctx: &WorkflowContext, input: Value) -> Result<Value, String> {
        let failed = ctx
            .execute_activity::<_, Value>(&ledger_failing_step_info(), input)
            .await;
        Ok(json!(failed.is_err()))
    }

    #[workflow]
    async fn wl_local_call(ctx: &WorkflowContext, input: Value) -> Result<Value, String> {
        ctx.execute_local_activity(&ledger_local_step_info(), input)
            .await
            .map_err(|e| e.to_string())
    }

    /// A file runtime with every step, and the switch set to `ledger`.
    pub(super) fn runtime(
        path: &std::path::Path,
        ledger: Option<WriteLedgerConfig>,
    ) -> SqliteRuntime {
        let mut rt = SqliteRuntime::open(path).expect("open");
        rt.register_workflow(&wl_two_calls_info());
        rt.register_workflow(&wl_compensation_info());
        rt.register_workflow(&wl_failed_call_info());
        rt.register_workflow(&wl_local_call_info());
        rt.register_activity(&ledger_call_step_info());
        rt.register_activity(&ledger_compensate_step_info());
        rt.register_activity(&ledger_failing_step_info());
        rt.register_activity(&ledger_local_step_info());
        rt.set_write_ledger(ledger.map(Arc::new));
        rt
    }

    /// Run `workflow` to completion. Returns its run and its history.
    pub(super) async fn run(
        path: &std::path::Path,
        workflow: &str,
        ledger: Option<WriteLedgerConfig>,
    ) -> (ExecutionId, Vec<WorkflowEvent>) {
        let mut rt = runtime(path, ledger);
        let exec = rt
            .start_workflow(workflow, json!({"prompt": "summarise"}))
            .expect("start");
        let state = rt.run_until_blocked(exec).await.expect("run");
        assert!(matches!(state, RunState::Completed(_)), "{state:?}");
        let history = rt.load_history(exec).expect("history");
        (exec, history)
    }

    pub(super) fn key_rows(conn: &Connection) -> i64 {
        conn.query_row("SELECT count(*) FROM harvest_write_ledger_keys", [], |r| {
            r.get(0)
        })
        .expect("count the keys")
    }

    /// The type and the output of each event, with no id or time.
    fn history_shape(history: &[WorkflowEvent]) -> Vec<(String, Option<Value>)> {
        let mut shape = Vec::new();
        for event in history {
            let value = serde_json::to_value(event).expect("an event encodes");
            let kind = value["type"].as_str().unwrap_or_default().to_owned();
            shape.push((kind, value["data"].get("output").cloned()));
        }
        shape
    }

    /// The digest of each value matches under the unsealed key of the run.
    fn assert_digests(conn: &Connection, exec: ExecutionId, row: &StoredLedgerEntry, args: &str) {
        let Some(StoredLedgerKey::Live { root_id, sealed }) =
            load_key(conn, exec).expect("load the key")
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

    /// The acceptance case of issue #3073: a run that does not opt in writes
    /// no ledger row and no key, and records the same history.
    #[tokio::test]
    async fn no_opt_in_writes_no_ledger_row() {
        let dir = tempfile::tempdir().expect("a temp dir");
        let path = dir.path().join("wl.sqlite3");
        let (off, off_history) = run(&path, "wl_two_calls", None).await;
        let conn = Connection::open(&path).expect("connect");
        assert_eq!(entries_of(&conn, off).expect("read").len(), 0);
        assert_eq!(load_key(&conn, off).expect("load"), None);
        assert_eq!(super::ledger_rows(&conn), 0);
        assert_eq!(key_rows(&conn), 0);
        drop(conn);

        // The same workflow with the switch on records the same history.
        let (_on, on_history) = run(&path, "wl_two_calls", Some(config())).await;
        assert_eq!(
            history_shape(&off_history),
            history_shape(&on_history),
            "the ledger changes no event and no activity result"
        );
        let conn = Connection::open(&path).expect("connect");
        assert_eq!(super::ledger_rows(&conn), 2);
    }

    /// A history recorded before phase 5 replays strictly, and so does a
    /// history recorded with the switch on. The ledger adds no event.
    #[tokio::test]
    async fn a_pre_phase_history_replays_strictly() {
        let dir = tempfile::tempdir().expect("a temp dir");
        let path = dir.path().join("wl.sqlite3");
        let (_, before) = run(&path, "wl_two_calls", None).await;
        let (_, after) = run(&path, "wl_two_calls", Some(config())).await;
        let info = wl_two_calls_info();
        for (label, history) in [("before phase 5", before), ("with the switch on", after)] {
            let report = WorkflowReplayer::new()
                .register_fn(info.name, info.handler)
                .replay_from_events(history)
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
        let dir = tempfile::tempdir().expect("a temp dir");
        let path = dir.path().join("wl.sqlite3");
        let (exec, _) = run(&path, "wl_two_calls", Some(config())).await;
        let conn = Connection::open(&path).expect("connect");
        let rows = entries_of(&conn, exec).expect("read");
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
        assert_digests(&conn, exec, &rows[0], &json!({"to": "alice"}).to_string());
        assert_digests(&conn, exec, &rows[1], &json!({"to": "bob"}).to_string());
        assert_eq!(key_rows(&conn), 1, "one key per run");
    }

    /// A local activity stores its entry with its completion event.
    #[tokio::test]
    async fn a_local_activity_records_its_row_with_its_completion() {
        let dir = tempfile::tempdir().expect("a temp dir");
        let path = dir.path().join("wl.sqlite3");
        let (exec, _) = run(&path, "wl_local_call", Some(config())).await;
        let conn = Connection::open(&path).expect("connect");
        let rows = entries_of(&conn, exec).expect("read");
        assert_eq!(rows.len(), 1, "{rows:?}");
        assert_eq!(rows[0].entry.activity_type.as_str(), "ledger_local_step");
        let args = json!({"prompt": "summarise"}).to_string();
        assert_digests(&conn, exec, &rows[0], &args);
    }

    /// A compensation step holds codes only, so its run gets no key.
    #[tokio::test]
    async fn a_compensation_step_creates_no_key() {
        let dir = tempfile::tempdir().expect("a temp dir");
        let path = dir.path().join("wl.sqlite3");
        let (exec, _) = run(&path, "wl_compensation", Some(config())).await;
        let conn = Connection::open(&path).expect("connect");
        let rows = entries_of(&conn, exec).expect("read");
        assert_eq!(rows.len(), 1, "{rows:?}");
        assert_eq!(rows[0].entry.step, LedgerStep::Compensation);
        assert!(rows[0].entry.input_digest.is_none());
        assert!(rows[0].entry.output_digest.is_none());
        assert_eq!(load_key(&conn, exec).expect("load"), None);
        assert_eq!(key_rows(&conn), 0);
    }

    /// A failed attempt drops its staged entry, as it drops its LLM calls.
    #[tokio::test]
    async fn a_failed_attempt_writes_no_ledger_row() {
        let dir = tempfile::tempdir().expect("a temp dir");
        let path = dir.path().join("wl.sqlite3");
        let (exec, _) = run(&path, "wl_failed_call", Some(config())).await;
        let conn = Connection::open(&path).expect("connect");
        assert_eq!(entries_of(&conn, exec).expect("read").len(), 0);
        assert_eq!(key_rows(&conn), 0);
    }
}

mod erasure;
mod stream;
