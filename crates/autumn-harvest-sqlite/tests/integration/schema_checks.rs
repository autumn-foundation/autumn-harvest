//! Input and signal schemas are checked where the runtime decides (issue
//! #2467).
//!
//! - A signal checks its `#[signal]` `arg_schema` after the committed key
//!   probe. A retry of a delivered keyed signal stays a duplicate.
//! - A signal-with-start checks the workflow's `input_schema` only when it
//!   creates a run. An attach discards the input.

// The `#[workflow]` macro needs an `async fn`.
#![allow(clippy::unused_async)]
// The macro reads the unused `_input` through its expansion.
#![allow(clippy::used_underscore_binding)]

use autumn_harvest::prelude::*;
use autumn_harvest::{SignalHandlerInfo, WorkflowIdReusePolicy};
use autumn_harvest_sqlite::{SignalWithStart, SqliteError, SqliteRuntime};
use serde_json::{Value, json};

#[workflow]
async fn waits(ctx: &WorkflowContext, _input: Value) -> Result<Value, String> {
    ctx.wait_for_signal("go")
        .await
        .map_err(|error| error.to_string())
}

fn object_schema() -> Value {
    json!({ "type": "object" })
}

fn go_handler() -> SignalHandlerInfo {
    SignalHandlerInfo {
        name: "go",
        workflow: "waits",
        module: module_path!(),
        arg_type_hint: "serde_json::Value",
        description: None,
        arg_schema: Some(object_schema),
    }
}

fn runtime(input_schema: bool) -> SqliteRuntime {
    let mut rt = SqliteRuntime::open_in_memory().unwrap();
    let mut info = waits_info();
    if input_schema {
        info.input_schema = Some(object_schema);
    }
    rt.register_workflow(&info);
    rt
}

#[tokio::test]
async fn a_fresh_signal_must_meet_the_schema() {
    let mut rt = runtime(false);
    rt.register_signal_handler(&go_handler());
    let exec = rt.start_workflow("waits", json!({})).unwrap();
    rt.run_until_blocked(exec).await.unwrap();
    let refused = rt.send_signal_idempotent(exec, "go", json!(42), Some("k"));
    assert!(matches!(
        refused,
        Err(SqliteError::SignalPayloadInvalid { ref signal, .. }) if signal == "go"
    ));
    let by_id = rt
        .start_workflow_with_id("waits", "w-1", json!({}))
        .unwrap();
    rt.run_until_blocked(by_id).await.unwrap();
    assert!(matches!(
        rt.send_signal_by_workflow_id("waits", "w-1", "go", json!(42), None),
        Err(SqliteError::SignalPayloadInvalid { .. })
    ));
    assert!(
        rt.send_signal_idempotent(exec, "go", json!({}), Some("k"))
            .unwrap()
    );
}

#[tokio::test]
async fn a_delivered_keyed_signal_stays_a_duplicate_after_the_schema_tightens() {
    let mut rt = runtime(false);
    let exec = rt
        .start_workflow_with_id("waits", "w-2", json!({}))
        .unwrap();
    rt.run_until_blocked(exec).await.unwrap();
    // Delivered before any schema existed.
    assert!(
        rt.send_signal_idempotent(exec, "go", json!(42), Some("k1"))
            .unwrap()
    );
    // A deploy adds a schema the old payload breaks.
    rt.register_signal_handler(&go_handler());
    assert!(
        !rt.send_signal_idempotent(exec, "go", json!(42), Some("k1"))
            .unwrap()
    );
    let retry = rt
        .send_signal_by_workflow_id("waits", "w-2", "go", json!(42), Some("k1"))
        .unwrap();
    assert!(!retry.delivered);
    let again = rt
        .signal_with_start(SignalWithStart {
            workflow_name: "waits",
            workflow_id: "w-2",
            input: json!({}),
            reuse_policy: WorkflowIdReusePolicy::AllowDuplicate,
            signal_name: "go",
            signal_payload: json!(42),
            idempotency_key: Some("k1"),
            tenant: None,
            queue: None,
            load_shed: false,
        })
        .unwrap();
    assert!(!again.signal_delivered);
}

#[tokio::test]
async fn signal_with_start_checks_the_input_only_when_it_creates_a_run() {
    let mut rt = runtime(true);
    let request = |input: Value, workflow_id: &'static str| SignalWithStart {
        workflow_name: "waits",
        workflow_id,
        input,
        reuse_policy: WorkflowIdReusePolicy::AllowDuplicate,
        signal_name: "go",
        signal_payload: json!({}),
        idempotency_key: None,
        tenant: None,
        queue: None,
        load_shed: false,
    };
    // A fresh run with an input that breaks the schema is refused, and
    // nothing is written.
    assert!(matches!(
        rt.signal_with_start(request(Value::Null, "w-3")),
        Err(SqliteError::WorkflowInputInvalid { ref workflow, .. }) if workflow == "waits"
    ));
    assert!(matches!(
        rt.send_signal_by_workflow_id("waits", "w-3", "go", json!({}), None),
        Err(SqliteError::WorkflowIdNotFound { .. })
    ));
    // A valid input starts the run.
    let started = rt.signal_with_start(request(json!({}), "w-3")).unwrap();
    assert!(started.started_fresh);
    // An attach discards the input, so a missing one is fine.
    let attached = rt.signal_with_start(request(Value::Null, "w-3")).unwrap();
    assert!(!attached.started_fresh);
    assert_eq!(attached.exec_id, started.exec_id);
}

/// The completion tables of the file and their columns.
const COMPLETION_TABLES: [(&str, &[&str]); 4] = [
    (
        "harvest_completion_triggers",
        &[
            "id",
            "source_workflow_name",
            "terminal_states",
            "target_workflow_name",
            "input_mapping",
            "queue_name",
            "is_static",
            "created_at_us",
            "updated_at_us",
            "condition",
        ],
    ),
    (
        "harvest_completion_trigger_fires",
        &[
            "source_exec_id",
            "trigger_id",
            "fired_at_us",
            "outcome",
            "target_shard",
            "target_workflow_name",
        ],
    ),
    (
        "harvest_completion_trigger_outbox",
        &[
            "id",
            "source_exec_id",
            "trigger_id",
            "target_shard",
            "target_workflow_name",
            "target_workflow_id",
            "target_input",
            "queue_name",
            "concurrency_key",
            "concurrency_limit",
            "priority",
            "max_workflow_input_bytes",
            "created_at_us",
            "next_attempt_at",
            "tenant",
            "frozen_target_json",
            "awaits_type",
        ],
    ),
    (
        "harvest_completion_deliveries",
        &[
            "id",
            "exec_id",
            "callback_index",
            "workflow_name",
            "workflow_id",
            "target_url",
            "event_filter",
            "terminal_state",
            "payload",
            "state",
            "attempt",
            "max_attempts",
            "retry_policy",
            "next_attempt_at",
            "last_status",
            "last_error",
            "created_at_us",
            "updated_at_us",
            "delivered_at_us",
        ],
    ),
];

/// The column names of `table`, in their order.
fn columns(conn: &rusqlite::Connection, table: &str) -> Vec<String> {
    let mut statement = conn
        .prepare(&format!("PRAGMA table_info({table})"))
        .unwrap();
    statement
        .query_map([], |row| row.get(1))
        .unwrap()
        .map(Result::unwrap)
        .collect()
}

/// The names of the indexes of `table` that the schema made.
fn indexes(conn: &rusqlite::Connection, table: &str) -> Vec<String> {
    let mut statement = conn
        .prepare(
            "SELECT name FROM sqlite_master WHERE type = 'index' AND tbl_name = ?1 \
             AND name LIKE 'idx_%' ORDER BY name",
        )
        .unwrap();
    statement
        .query_map([table], |row| row.get(0))
        .unwrap()
        .map(Result::unwrap)
        .collect()
}

/// Check the completion tables, their indexes and the callback column.
fn assert_completion_schema(conn: &rusqlite::Connection) {
    for (table, expected) in COMPLETION_TABLES {
        assert_eq!(columns(conn, table), expected.to_vec(), "{table}");
    }
    assert_eq!(
        indexes(conn, "harvest_completion_triggers"),
        ["idx_harvest_completion_triggers_source"]
    );
    assert_eq!(
        indexes(conn, "harvest_completion_trigger_fires"),
        ["idx_harvest_completion_trigger_fires_fired_at"]
    );
    assert_eq!(
        indexes(conn, "harvest_completion_trigger_outbox"),
        [
            "idx_harvest_completion_trigger_outbox_next_attempt",
            "idx_harvest_completion_trigger_outbox_source_trigger"
        ]
    );
    assert_eq!(
        indexes(conn, "harvest_completion_deliveries"),
        ["idx_harvest_completion_deliveries_due"]
    );
    assert!(
        columns(conn, "harvest_executions").contains(&"completion_callbacks".to_string()),
        "the run row holds its callback targets"
    );
}

#[test]
fn a_new_file_has_the_completion_tables() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("harvest.sqlite3");
    drop(SqliteRuntime::open(&path).unwrap());
    assert_completion_schema(&rusqlite::Connection::open(&path).unwrap());
}

#[test]
fn an_old_file_gains_the_completion_tables_and_keeps_its_runs() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("harvest.sqlite3");
    {
        let old = rusqlite::Connection::open(&path).unwrap();
        old.execute_batch(
            "CREATE TABLE harvest_executions (\
                 exec_id TEXT PRIMARY KEY, workflow_name TEXT NOT NULL, \
                 workflow_id TEXT NOT NULL DEFAULT '', input_json TEXT NOT NULL, \
                 state TEXT NOT NULL, output_json TEXT, error TEXT); \
             INSERT INTO harvest_executions (exec_id, workflow_name, input_json, state) \
                 VALUES ('e1', 'wf', '{}', 'COMPLETED');",
        )
        .unwrap();
    }
    drop(SqliteRuntime::open(&path).unwrap());
    drop(SqliteRuntime::open(&path).unwrap());

    let conn = rusqlite::Connection::open(&path).unwrap();
    assert_completion_schema(&conn);
    let callbacks: Option<String> = conn
        .query_row(
            "SELECT completion_callbacks FROM harvest_executions WHERE exec_id = 'e1'",
            [],
            |row| row.get(0),
        )
        .unwrap();
    assert_eq!(callbacks, None, "an old run has only the builder defaults");
}
