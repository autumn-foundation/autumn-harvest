//! Issue #3202: stored DAG definitions run on the `SQLite` backend.
//!
//! Each run test checks a JSON document and starts the stored DAG workflow
//! with the pinned start input. It drives the run to an end. Then it replays
//! the history on the core `WorkflowReplayer`. The store tests cover publish,
//! activation, the log and the guards of `SqliteDagStore`.

// A `#[workflow]` or `#[activity]` must be `async`, even with no `.await`.
#![allow(clippy::unused_async)]

use std::sync::Arc;

use autumn_harvest::event::WorkflowEvent;
use autumn_harvest::prelude::*;
use autumn_harvest::stored_dag::store::{ActivateOutcome, Expected, PublishOutcome};
use autumn_harvest::stored_dag::{
    ActivityCatalog, CheckedDag, STORED_DAG_WORKFLOW, StoredDagDocument, StoredDagError,
    StoredDagStart, check_document, workflow_info,
};
use autumn_harvest::testing::{ReplayStatus, WorkflowReplayer};
use autumn_harvest_sqlite::{ExecutionId, RunState, SqliteDagStore, SqliteRuntime};
use serde_json::{Value, json};

// ── Activities ──────────────────────────────────────────────────────────────

#[activity]
async fn sd_fetch(_ctx: &ActivityContext) -> Result<Value, String> {
    Ok(json!({ "items": [1, 2, 3] }))
}

#[activity]
async fn sd_items(_ctx: &ActivityContext, input: Value) -> Result<Value, String> {
    Ok(input["items"].clone())
}

#[activity(retry = RetryPolicy::fixed(1, std::time::Duration::ZERO))]
async fn sd_double(_ctx: &ActivityContext, item: i64) -> Result<i64, String> {
    if item == 2 {
        return Err("two is refused".to_string());
    }
    Ok(item * 2)
}

#[activity]
async fn sd_collect(_ctx: &ActivityContext, items: Vec<Value>) -> Result<i64, String> {
    Ok(items
        .iter()
        .filter(|item| item["status"] == "succeeded")
        .filter_map(|item| item["value"].as_i64())
        .sum())
}

#[activity]
async fn sd_big(_ctx: &ActivityContext) -> Result<Value, String> {
    Ok(json!("big"))
}

#[activity]
async fn sd_small(_ctx: &ActivityContext) -> Result<Value, String> {
    Ok(json!("small"))
}

#[activity]
async fn sd_echo(_ctx: &ActivityContext, input: Value) -> Result<Value, String> {
    Ok(json!({ "echo": input }))
}

#[activity]
async fn sd_reserve(_ctx: &ActivityContext) -> Result<Value, String> {
    Ok(json!("reserved"))
}

#[activity]
async fn sd_release(_ctx: &ActivityContext, envelope: Value) -> Result<Value, String> {
    Ok(json!({ "released": envelope["output"] }))
}

#[activity(retry = RetryPolicy::fixed(1, std::time::Duration::ZERO))]
async fn sd_boom(_ctx: &ActivityContext) -> Result<Value, String> {
    Err("boom".to_string())
}

#[activity]
async fn sd_v1(_ctx: &ActivityContext) -> Result<Value, String> {
    Ok(json!("v1"))
}

#[activity]
async fn sd_v2(_ctx: &ActivityContext) -> Result<Value, String> {
    Ok(json!("v2"))
}

#[activity]
async fn sd_extract(_ctx: &ActivityContext) -> Result<Value, String> {
    Ok(json!([1, 2, 3]))
}

#[activity]
async fn sd_sum(_ctx: &ActivityContext, input: Value) -> Result<Value, String> {
    Ok(json!(
        input
            .as_array()
            .ok_or("expected an array")?
            .iter()
            .filter_map(Value::as_i64)
            .sum::<i64>()
    ))
}

/// `extract → sum`, as a compiled DAG, to compare with its stored twin.
#[dag]
fn sd_compiled_etl(dag: &mut DagBuilder) {
    let extract = dag.activity(sd_extract);
    let _sum = dag
        .activity(sd_sum)
        .input_from(&extract)
        .when("sd_extract.len() == 3");
}

// ── Helpers ─────────────────────────────────────────────────────────────────

fn activity_infos() -> Vec<ActivityInfo> {
    vec![
        sd_fetch_info(),
        sd_items_info(),
        sd_double_info(),
        sd_collect_info(),
        sd_big_info(),
        sd_small_info(),
        sd_echo_info(),
        sd_reserve_info(),
        sd_release_info(),
        sd_boom_info(),
        sd_v1_info(),
        sd_v2_info(),
        sd_extract_info(),
        sd_sum_info(),
    ]
}

/// A runtime with the stored DAG workflow and every test activity.
fn runtime() -> SqliteRuntime {
    let mut rt = SqliteRuntime::open_in_memory().unwrap();
    rt.register_workflow(&workflow_info());
    for info in activity_infos() {
        rt.register_activity(&info);
    }
    rt
}

fn catalog() -> ActivityCatalog {
    ActivityCatalog::from_activity_infos(&activity_infos())
}

fn checked(document: &Value) -> CheckedDag {
    check_document(&document.to_string(), &catalog()).unwrap()
}

/// Start a run of `checked` with `input`.
fn start(rt: &mut SqliteRuntime, checked: &CheckedDag, input: Value) -> ExecutionId {
    let start = StoredDagStart::new(checked.document().clone(), input).unwrap();
    rt.start_workflow(STORED_DAG_WORKFLOW, start.to_value().unwrap())
        .unwrap()
}

/// Assert that `history` replays on the core with the stored DAG workflow.
async fn assert_replays(history: Vec<WorkflowEvent>) {
    let info = workflow_info();
    let report = WorkflowReplayer::new()
        .register_fn(info.name, info.handler)
        .replay_from_events(history)
        .await;
    assert!(
        matches!(report.status, ReplayStatus::ReplaySucceeded),
        "the stored DAG history must replay on the core:\n{report}"
    );
}

fn outputs(rt: &SqliteRuntime, exec: ExecutionId) -> Vec<Value> {
    rt.load_history(exec)
        .unwrap()
        .into_iter()
        .filter_map(|event| match event {
            WorkflowEvent::ActivityCompleted { output, .. } => Some(output),
            _ => None,
        })
        .collect()
}

fn markers(rt: &SqliteRuntime, exec: ExecutionId) -> Vec<String> {
    rt.load_history(exec)
        .unwrap()
        .into_iter()
        .filter_map(|event| match event {
            WorkflowEvent::MarkerRecorded { name, .. } => Some(name),
            _ => None,
        })
        .collect()
}

/// The variant name of each event, for a shape comparison.
fn kinds(history: &[WorkflowEvent]) -> Vec<String> {
    history
        .iter()
        .map(|event| {
            let text = format!("{event:?}");
            text.split([' ', '{', '('])
                .next()
                .unwrap_or_default()
                .to_string()
        })
        .collect()
}

fn one_node(name: &str, activity: &str) -> Value {
    json!({ "harvest_dag": 1, "name": name, "tasks": [{ "activity": activity }] })
}

// ── Runs ────────────────────────────────────────────────────────────────────

#[tokio::test]
async fn a_stored_dag_branches_maps_and_waits_for_a_signal() {
    let mut rt = runtime();
    let dag = checked(&json!({
        "harvest_dag": 1,
        "name": "pipeline",
        "tasks": [
            {"activity": "sd_fetch"},
            {"activity": "sd_big", "upstream": ["sd_fetch"], "when": "sd_fetch.items.len() > 2"},
            {"activity": "sd_small", "upstream": ["sd_fetch"], "when": "sd_fetch.items.len() <= 2"},
            {"activity": "sd_items", "input_from": "sd_fetch"},
            {"activity": "sd_double", "map_over": "sd_items", "map_failure": "collect_all"},
            {"activity": "sd_collect", "input_from": "sd_double"},
            {"signal_gate": {"signal": "approve"}, "upstream": ["sd_collect"]},
            {"activity": "sd_echo", "input_from": {"sum": "sd_collect", "by": "approve"}}
        ]
    }));
    let exec = start(&mut rt, &dag, json!({}));

    let state = rt.run_until_blocked(exec).await.unwrap();
    assert!(
        matches!(&state, RunState::WaitingSignal(name) if name == "approve"),
        "{state:?}"
    );
    rt.send_signal(exec, "approve", json!("ops")).unwrap();
    let state = rt.run_until_blocked(exec).await.unwrap();
    assert!(matches!(&state, RunState::Completed(_)), "{state:?}");

    let outs = outputs(&rt, exec);
    assert!(outs.contains(&json!("big")), "{outs:?}");
    assert!(!outs.contains(&json!("small")), "{outs:?}");
    // 1 and 3 double; 2 fails; collect-all sums 2 + 6.
    assert!(outs.contains(&json!(8)), "{outs:?}");
    assert_eq!(
        outs.last(),
        Some(&json!({ "echo": { "sum": 8, "by": "ops" } }))
    );
    assert!(
        markers(&rt, exec)
            .iter()
            .any(|m| m.starts_with("dag_skip:")),
        "{:?}",
        markers(&rt, exec)
    );
    assert_replays(rt.load_history(exec).unwrap()).await;
}

/// Issue #3235: two nodes run one activity under their own ids. The second
/// takes a `with` template over the first output and the DAG input.
#[tokio::test]
async fn nodes_with_ids_run_one_activity_twice() {
    let mut rt = runtime();
    let dag = checked(&json!({
        "harvest_dag": 1,
        "name": "twice",
        "tasks": [
            {"activity": "sd_fetch"},
            {"id": "first", "activity": "sd_echo", "input_from": "sd_fetch"},
            {"id": "second", "activity": "sd_echo",
             "with": {"n": "{{ first.echo.items.1 }}", "region": "{{ input.region }}"},
             "when": "first.echo.items.len() == 3"},
            {"id": "skipped", "activity": "sd_echo", "upstream": ["first"],
             "when": "first.echo.items.len() == 0"}
        ]
    }));
    let exec = start(&mut rt, &dag, json!({"region": "eu"}));
    let state = rt.run_until_blocked(exec).await.unwrap();
    assert!(matches!(&state, RunState::Completed(_)), "{state:?}");

    let history = rt.load_history(exec).unwrap();
    let scheduled: Vec<String> = history
        .iter()
        .filter_map(|event| match event {
            WorkflowEvent::ActivityScheduled { name, .. } => Some(name.clone()),
            _ => None,
        })
        .collect();
    assert_eq!(scheduled, ["sd_fetch", "sd_echo@first", "sd_echo@second"]);
    let outs = outputs(&rt, exec);
    assert_eq!(
        outs.last(),
        Some(&json!({ "echo": { "n": 2, "region": "eu" } }))
    );
    // The skip marker names the task index of `skipped`.
    assert_eq!(markers(&rt, exec), ["dag_skip:3"]);
    assert_replays(history).await;
}

#[tokio::test]
async fn a_failed_stored_dag_runs_its_compensations() {
    let mut rt = runtime();
    let dag = checked(&json!({
        "harvest_dag": 1,
        "name": "saga",
        "tasks": [
            {"activity": "sd_reserve", "compensate": "sd_release"},
            {"activity": "sd_boom", "upstream": ["sd_reserve"]}
        ]
    }));
    let exec = start(&mut rt, &dag, Value::Null);
    let state = rt.run_until_blocked(exec).await.unwrap();
    assert!(matches!(state, RunState::Failed(_)), "{state:?}");
    assert_eq!(
        outputs(&rt, exec),
        [json!("reserved"), json!({ "released": "reserved" })]
    );
    assert_replays(rt.load_history(exec).unwrap()).await;
}

#[tokio::test]
async fn a_stored_twin_of_a_compiled_dag_records_the_same_history_shape() {
    let mut rt = runtime();
    let info = __autumn_dag_info_sd_compiled_etl();
    rt.register_dag(&info);
    let compiled = rt.trigger_dag("sd_compiled_etl", None).unwrap();
    rt.run_until_blocked(compiled).await.unwrap();

    let document = StoredDagDocument::from_dag_info(&info).unwrap();
    let dag = check_document(&document.canonical_json().unwrap(), &catalog()).unwrap();
    let stored = start(&mut rt, &dag, Value::Null);
    rt.run_until_blocked(stored).await.unwrap();

    let a = rt.load_history(compiled).unwrap();
    let b = rt.load_history(stored).unwrap();
    assert_eq!(kinds(&a), kinds(&b));
    assert_eq!(outputs(&rt, compiled), outputs(&rt, stored));
    assert_eq!(outputs(&rt, stored), [json!([1, 2, 3]), json!(6)]);
    assert_replays(b).await;
}

#[tokio::test]
async fn a_run_keeps_its_version_after_a_new_activation() {
    let mut rt = runtime();
    let store = SqliteDagStore::open_in_memory().unwrap();
    let v1 = checked(&json!({
        "harvest_dag": 1, "name": "pinned",
        "tasks": [{"signal_gate": {"signal": "go"}}, {"activity": "sd_v1", "upstream": ["go"]}]
    }));
    let v2 = checked(&json!({
        "harvest_dag": 1, "name": "pinned",
        "tasks": [{"signal_gate": {"signal": "go"}}, {"activity": "sd_v2", "upstream": ["go"]}]
    }));
    store.publish(&v1, "ops").unwrap();
    store.publish(&v2, "ops").unwrap();
    store
        .activate("pinned", v1.hash(), Expected::Empty, "ops")
        .unwrap();

    let row = store.active("pinned").unwrap().unwrap();
    let first = rt
        .start_workflow(STORED_DAG_WORKFLOW, row.start_input(json!({})).unwrap())
        .unwrap();
    rt.run_until_blocked(first).await.unwrap();

    let moved = store
        .activate("pinned", v2.hash(), Expected::Hash(v1.hash()), "ops")
        .unwrap();
    assert!(
        matches!(moved, ActivateOutcome::Activated { from: Some(h), epoch: 2 } if h == v1.hash())
    );
    let row = store.active("pinned").unwrap().unwrap();
    let second = rt
        .start_workflow(STORED_DAG_WORKFLOW, row.start_input(json!({})).unwrap())
        .unwrap();

    for exec in [first, second] {
        rt.send_signal(exec, "go", Value::Null).unwrap();
        let state = rt.run_until_blocked(exec).await.unwrap();
        assert!(matches!(state, RunState::Completed(_)), "{state:?}");
    }
    assert_eq!(outputs(&rt, first), [json!("v1")]);
    assert_eq!(outputs(&rt, second), [json!("v2")]);
    assert_replays(rt.load_history(first).unwrap()).await;
    assert_replays(rt.load_history(second).unwrap()).await;
}

#[tokio::test]
async fn a_tampered_start_input_fails_the_run() {
    let mut rt = runtime();
    let dag = checked(&one_node("t", "sd_v1"));
    let mut input = StoredDagStart::new(dag.document().clone(), Value::Null)
        .unwrap()
        .to_value()
        .unwrap();
    input["harvest_stored_dag"]["document"]["tasks"][0]["activity"] = json!("sd_v2");
    let exec = rt.start_workflow(STORED_DAG_WORKFLOW, input).unwrap();
    let state = rt.run_until_blocked(exec).await.unwrap();
    assert!(
        matches!(&state, RunState::Failed(reason) if format!("{reason:?}").contains("hash")),
        "{state:?}"
    );
    assert_eq!(outputs(&rt, exec), Vec::<Value>::new());
}

#[test]
fn the_upload_refuses_an_activity_that_no_worker_serves() {
    let err =
        check_document(&one_node("u", "nobody_serves_this").to_string(), &catalog()).unwrap_err();
    assert!(
        matches!(&err, StoredDagError::UnknownActivity { activity, .. } if activity == "nobody_serves_this"),
        "{err}"
    );
}

// ── Store ───────────────────────────────────────────────────────────────────

#[test]
fn publish_is_idempotent_by_hash() {
    let store = SqliteDagStore::open_in_memory().unwrap();
    let dag = checked(&one_node("p", "sd_v1"));
    assert_eq!(
        store.publish(&dag, "alice").unwrap(),
        PublishOutcome::Stored
    );
    assert_eq!(
        store.publish(&dag, "bob").unwrap(),
        PublishOutcome::AlreadyStored
    );
    let rows = store.list("p").unwrap();
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0].published_by, "alice", "the first publisher stays");
    assert_eq!(rows[0].hash, dag.hash());
    assert_eq!(rows[0].document, dag.canonical_json());
    assert_eq!(rows[0].schema_version, 1);
    assert_eq!(rows[0].parse_document().unwrap(), *dag.document());
    assert_eq!(store.get("p", dag.hash()).unwrap(), Some(rows[0].clone()));
    assert_eq!(store.get("p", &"0".repeat(64)).unwrap(), None);
    assert!(store.active("p").unwrap().is_none());
}

#[test]
fn activation_is_a_compare_and_swap_with_a_log() {
    let store = SqliteDagStore::open_in_memory().unwrap();
    let a = checked(&one_node("cas", "sd_v1"));
    let b = checked(&one_node("cas", "sd_v2"));
    store.publish(&a, "ops").unwrap();
    store.publish(&b, "ops").unwrap();

    let unknown = "f".repeat(64);
    assert_eq!(
        store
            .activate("cas", &unknown, Expected::Any, "ops")
            .unwrap(),
        ActivateOutcome::UnknownVersion
    );
    assert_eq!(
        store
            .activate("cas", a.hash(), Expected::Hash(b.hash()), "ops")
            .unwrap(),
        ActivateOutcome::Conflict { actual: None }
    );
    assert_eq!(
        store
            .activate("cas", a.hash(), Expected::Empty, "alice")
            .unwrap(),
        ActivateOutcome::Activated {
            from: None,
            epoch: 1
        }
    );
    assert_eq!(
        store
            .activate("cas", a.hash(), Expected::Any, "alice")
            .unwrap(),
        ActivateOutcome::Unchanged
    );
    assert_eq!(
        store
            .activate("cas", b.hash(), Expected::Empty, "bob")
            .unwrap(),
        ActivateOutcome::Conflict {
            actual: Some(a.hash().to_owned())
        }
    );
    assert_eq!(
        store
            .activate("cas", b.hash(), Expected::Hash(a.hash()), "bob")
            .unwrap(),
        ActivateOutcome::Activated {
            from: Some(a.hash().to_owned()),
            epoch: 2
        }
    );
    // A rollback is one more move.
    assert_eq!(
        store
            .activate("cas", a.hash(), Expected::Any, "carol")
            .unwrap(),
        ActivateOutcome::Activated {
            from: Some(b.hash().to_owned()),
            epoch: 3
        }
    );
    assert_eq!(store.active("cas").unwrap().unwrap().hash, a.hash());

    let log = store.activations("cas").unwrap();
    let moves: Vec<(Option<&str>, &str, &str)> = log
        .iter()
        .map(|r| (r.from_hash.as_deref(), r.to_hash.as_str(), r.actor.as_str()))
        .collect();
    assert_eq!(
        moves,
        [
            (None, a.hash(), "alice"),
            (Some(a.hash()), b.hash(), "bob"),
            (Some(b.hash()), a.hash(), "carol"),
        ]
    );
    assert!(log.windows(2).all(|w| w[0].seq < w[1].seq));
    assert!(log.iter().all(|r| r.name == "cas"));
}

#[test]
fn a_version_of_another_name_is_unknown() {
    let store = SqliteDagStore::open_in_memory().unwrap();
    let a = checked(&one_node("first", "sd_v1"));
    store.publish(&a, "ops").unwrap();
    assert_eq!(
        store
            .activate("second", a.hash(), Expected::Any, "ops")
            .unwrap(),
        ActivateOutcome::UnknownVersion
    );
}

#[test]
fn active_all_lists_one_row_per_name() {
    let store = SqliteDagStore::open_in_memory().unwrap();
    for name in ["zeta", "alpha"] {
        let dag = checked(&one_node(name, "sd_v1"));
        store.publish(&dag, "ops").unwrap();
        store
            .activate(name, dag.hash(), Expected::Any, "ops")
            .unwrap();
    }
    let names: Vec<String> = store
        .active_all()
        .unwrap()
        .into_iter()
        .map(|r| r.name)
        .collect();
    assert_eq!(names, ["alpha", "zeta"]);
}

#[test]
fn the_guards_refuse_a_rewrite() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("dags.sqlite");
    let store = SqliteDagStore::open(&path).unwrap();
    let dag = checked(&one_node("g", "sd_v1"));
    store.publish(&dag, "ops").unwrap();
    store
        .activate("g", dag.hash(), Expected::Any, "ops")
        .unwrap();
    drop(store);

    let conn = rusqlite::Connection::open(&path).unwrap();
    conn.execute_batch("PRAGMA foreign_keys = ON;").unwrap();
    let update = conn.execute("UPDATE harvest_dag_definitions SET document = 'x'", []);
    assert!(update.is_err(), "a version never changes");
    let replace = conn.execute(
        "INSERT OR REPLACE INTO harvest_dag_definitions
             (name, hash, schema_version, document, published_by, published_at_ms)
         SELECT name, hash, schema_version, 'x', published_by, published_at_ms
         FROM harvest_dag_definitions",
        [],
    );
    assert!(replace.is_err(), "a version cannot be replaced");
    let log = conn.execute(
        "UPDATE harvest_dag_definition_activations SET actor = 'x'",
        [],
    );
    assert!(log.is_err(), "a log row never changes");
    let bad_hash = conn.execute(
        "INSERT INTO harvest_dag_definitions
             (name, hash, schema_version, document, published_by, published_at_ms)
         VALUES ('g', 'NOT-A-HASH', 1, '{}', 'ops', 0)",
        [],
    );
    assert!(bad_hash.is_err(), "a hash is 64 lowercase hex digits");
    let dangling = conn.execute(
        "UPDATE harvest_dag_definition_heads SET active_hash = ?1",
        [&"e".repeat(64)],
    );
    assert!(dangling.is_err(), "the pointer stays on a stored version");

    // The file keeps the store across opens.
    let store = SqliteDagStore::open(&path).unwrap();
    assert_eq!(store.active("g").unwrap().unwrap().hash, dag.hash());
}

#[test]
fn a_connector_store_keeps_no_connection() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("dags.sqlite");
    let store = SqliteDagStore::with_connector(Arc::new(move || rusqlite::Connection::open(&path)))
        .unwrap();
    let dag = checked(&one_node("c", "sd_v1"));
    store.publish(&dag, "ops").unwrap();
    store
        .activate("c", dag.hash(), Expected::Any, "ops")
        .unwrap();
    assert_eq!(store.active("c").unwrap().unwrap().hash, dag.hash());
    assert!(format!("{store:?}").contains("SqliteDagStore"));
}

// ── Built-in steps (issue #3246) ────────────────────────────────────────────

/// An HTTP transport that records each request and answers 200 with JSON.
#[derive(Default, Clone)]
struct RecordingTransport {
    seen: Arc<std::sync::Mutex<Vec<autumn_harvest::builtin_steps::OutboundRequest>>>,
}

impl autumn_harvest::builtin_steps::HttpTransport for RecordingTransport {
    fn send(
        &self,
        request: autumn_harvest::builtin_steps::OutboundRequest,
    ) -> autumn_harvest::builtin_steps::http::HttpFuture {
        self.seen.lock().unwrap().push(request);
        Box::pin(async {
            Ok(autumn_harvest::builtin_steps::HttpResponse {
                status: 200,
                headers: vec![("content-type".into(), "application/json".into())],
                body: br#"{"accepted":true}"#.to_vec(),
            })
        })
    }
}

#[tokio::test]
async fn a_stored_dag_sweeps_with_built_in_steps_on_sqlite() {
    use autumn_harvest::builtin_steps::{self, BuiltinSteps, HttpEndpoint, HttpMethod};
    use autumn_harvest_sqlite::builtin_steps::SqliteTarget;

    let dir = tempfile::tempdir().unwrap();
    let file = dir.path().join("shop.db");
    let seed = rusqlite::Connection::open(&file).unwrap();
    seed.execute_batch(
        "CREATE TABLE carts (id INTEGER PRIMARY KEY, age_days INTEGER NOT NULL, tag BLOB);
         INSERT INTO carts VALUES (1, 40, x'0aff'), (2, 3, NULL), (3, 90, NULL);",
    )
    .unwrap();
    drop(seed);

    let transport = RecordingTransport::default();
    let steps = BuiltinSteps::new()
        .sql("shop", SqliteTarget::new(&file).allow_writes())
        .http(
            "hooks",
            HttpEndpoint::new("https://hooks.example/api", transport.clone())
                .unwrap()
                .methods(&[HttpMethod::Post]),
        );
    let mut rt = SqliteRuntime::open_in_memory().unwrap();
    rt.register_workflow(&workflow_info());
    for info in builtin_steps::activities() {
        rt.register_activity(&info);
    }
    let mut state: std::collections::HashMap<
        std::any::TypeId,
        Box<dyn std::any::Any + Send + Sync>,
    > = std::collections::HashMap::new();
    state.insert(std::any::TypeId::of::<BuiltinSteps>(), Box::new(steps));
    rt.set_shared_state(Arc::new(state));

    let document = json!({
        "harvest_dag": 1,
        "name": "sweep",
        "tasks": [
            {"id": "stale", "activity": "harvest_sql",
             "with": {"database": "shop",
                      "statement": "SELECT id, tag FROM carts WHERE age_days > ?1 ORDER BY id",
                      "params": ["{{ input.days }}"]}},
            {"id": "purge", "activity": "harvest_sql", "upstream": ["stale"],
             "when": "stale.row_count > 0",
             "with": {"database": "shop", "mode": "execute",
                      "statement": "DELETE FROM carts WHERE age_days > ?1",
                      "params": ["{{ input.days }}"]}},
            {"id": "notify", "activity": "harvest_http",
             "with": {"endpoint": "hooks", "method": "POST", "path": "/sweeps",
                      "body": {"purged": "{{ purge.rows_affected }}", "ids": "{{ stale.rows }}"}}}
        ]
    });
    let catalog = ActivityCatalog::from_activity_infos(&builtin_steps::activities());
    let dag = check_document(&document.to_string(), &catalog).unwrap();
    let exec = start(&mut rt, &dag, json!({"days": 30}));
    let state = rt.run_until_blocked(exec).await.unwrap();
    assert!(matches!(&state, RunState::Completed(_)), "{state:?}");

    let outs = outputs(&rt, exec);
    assert_eq!(
        outs[0],
        json!({"row_count": 2, "truncated": false,
               "rows": [{"id": 1, "tag": "\\x0aff"}, {"id": 3, "tag": null}]})
    );
    assert_eq!(outs[1], json!({"rows_affected": 2}));
    assert_eq!(outs[2]["body"], json!({"accepted": true}));
    let sent = transport.seen.lock().unwrap()[0].clone();
    assert_eq!(sent.url.as_str(), "https://hooks.example/api/sweeps");
    let body: Value = serde_json::from_slice(sent.body.as_deref().unwrap()).unwrap();
    assert_eq!(
        body,
        json!({"purged": 2, "ids": [{"id": 1, "tag": "\\x0aff"}, {"id": 3, "tag": null}]})
    );

    let left: i64 = rusqlite::Connection::open(&file)
        .unwrap()
        .query_row("SELECT count(*) FROM carts", [], |r| r.get(0))
        .unwrap();
    assert_eq!(left, 1);
    assert_replays(rt.load_history(exec).unwrap()).await;
}

#[tokio::test]
async fn the_sqlite_target_refuses_writes_in_query_mode() {
    use autumn_harvest::builtin_steps::{BuiltinSteps, sql};
    use autumn_harvest_sqlite::builtin_steps::SqliteTarget;

    let dir = tempfile::tempdir().unwrap();
    let file = dir.path().join("ro.db");
    rusqlite::Connection::open(&file)
        .unwrap()
        .execute_batch("CREATE TABLE t (id INTEGER); INSERT INTO t VALUES (1), (2), (3);")
        .unwrap();
    let steps = BuiltinSteps::new().sql("ro", SqliteTarget::new(&file).allow_writes());

    let e = sql::run(
        &steps,
        json!({"database": "ro", "statement": "DELETE FROM t RETURNING id"}),
    )
    .await
    .unwrap_err();
    assert_eq!(e.error_type(), "SqlReadOnly");
    let out = sql::run(
        &steps,
        json!({"database": "ro", "statement": "SELECT id, 1.5 AS r FROM t", "max_rows": 2}),
    )
    .await
    .unwrap();
    assert_eq!(
        out,
        json!({"row_count": 2, "truncated": true, "rows": [{"id": 1, "r": 1.5}, {"id": 2, "r": 1.5}]})
    );
    let e = sql::run(&steps, json!({"database": "ro", "statement": "SELEC 1"}))
        .await
        .unwrap_err();
    assert_eq!(e.error_type(), "SqlRefused");

    let steps = BuiltinSteps::new().sql("ro", SqliteTarget::new(&file));
    let e = sql::run(
        &steps,
        json!({"database": "ro", "mode": "execute", "statement": "DELETE FROM t"}),
    )
    .await
    .unwrap_err();
    assert_eq!(e.error_type(), "WritesNotAllowed");

    let steps = BuiltinSteps::new().sql("gone", SqliteTarget::new(dir.path().join("missing.db")));
    let e = sql::run(&steps, json!({"database": "gone", "statement": "SELECT 1"}))
        .await
        .unwrap_err();
    assert_eq!(e.error_type(), "SqlConnectFailed");
    assert!(
        !dir.path().join("missing.db").exists(),
        "the step never creates a file"
    );
}

// ── Runs by name ────────────────────────────────────────────────────────────

const MONDAY: i64 = 1_772_409_600_000;
const NINE: i64 = 9 * 3_600_000;
const DAY: i64 = 86_400_000;

/// A runtime on `file` that runs stored DAGs by name from `store`.
fn by_name_runtime(
    file: &std::path::Path,
    store: SqliteDagStore,
    clock: Arc<std::sync::atomic::AtomicI64>,
) -> SqliteRuntime {
    use autumn_harvest::stored_dag::{StoredDagSource, resolve_activity_info};
    let mut rt = SqliteRuntime::open(file).unwrap();
    rt.set_clock(move || {
        jiff::Timestamp::from_millisecond(clock.load(std::sync::atomic::Ordering::SeqCst)).unwrap()
    });
    rt.register_workflow(&workflow_info());
    rt.register_activity(&resolve_activity_info());
    for info in activity_infos() {
        rt.register_activity(&info);
    }
    let mut state: std::collections::HashMap<
        std::any::TypeId,
        Box<dyn std::any::Any + Send + Sync>,
    > = std::collections::HashMap::new();
    state.insert(
        std::any::TypeId::of::<StoredDagSource>(),
        Box::new(StoredDagSource::new(store)),
    );
    rt.set_shared_state(Arc::new(state));
    rt
}

fn runs_of(rt: &SqliteRuntime, workflow_type: &str) -> Vec<ExecutionId> {
    let mut runs: Vec<_> = rt
        .list_executions(
            &autumn_harvest_sqlite::ExecutionFilter::new().workflow_name(workflow_type),
        )
        .unwrap()
        .executions
        .into_iter()
        .map(|run| run.execution_id().unwrap())
        .collect();
    runs.sort_by_key(ToString::to_string);
    runs
}

// A schedule of `harvest_stored_dag@nightly` fires the active version of
// `nightly`. An activation between two fires changes the next run only, with
// no restart. Each run replays from its own history. A snapshot replay finds
// the `harvest_stored_dag` handler for the named type.
#[tokio::test]
async fn a_schedule_runs_the_active_version_of_a_stored_dag_name() {
    use autumn_harvest::policy::{Schedule, WorkflowSchedule};
    use autumn_harvest::stored_dag::stored_dag_workflow_type;
    use std::sync::atomic::{AtomicI64, Ordering};

    let dir = tempfile::tempdir().unwrap();
    let file = dir.path().join("harvest.db");
    let store = SqliteDagStore::open(&file).unwrap();
    let v1 = checked(&one_node("nightly", "sd_v1"));
    let v2 = checked(&one_node("nightly", "sd_v2"));
    store.publish(&v1, "ops").unwrap();
    store.publish(&v2, "ops").unwrap();
    store
        .activate("nightly", v1.hash(), Expected::Empty, "ops")
        .unwrap();
    let clock = Arc::new(AtomicI64::new(MONDAY));
    let mut rt = by_name_runtime(&file, SqliteDagStore::open(&file).unwrap(), clock.clone());

    let ty = stored_dag_workflow_type("nightly");
    rt.upsert_schedule(
        &WorkflowSchedule::new(ty.clone(), Schedule::Cron("0 9 * * *".to_string()))
            .with_input(json!({"day": 1}))
            .with_jitter(std::time::Duration::ZERO),
    )
    .unwrap();

    clock.store(MONDAY + NINE, Ordering::SeqCst);
    rt.run_until_idle().await.unwrap();
    let first = runs_of(&rt, &ty);
    assert_eq!(first.len(), 1, "the first fire starts one run");
    assert_eq!(outputs(&rt, first[0]).last(), Some(&json!("v1")));

    store
        .activate("nightly", v2.hash(), Expected::Hash(v1.hash()), "ops")
        .unwrap();
    clock.store(MONDAY + DAY + NINE, Ordering::SeqCst);
    rt.run_until_idle().await.unwrap();
    let runs = runs_of(&rt, &ty);
    assert_eq!(runs.len(), 2, "the second fire starts one more run");
    let second = runs.into_iter().find(|run| *run != first[0]).unwrap();
    assert_eq!(outputs(&rt, second).last(), Some(&json!("v2")));
    assert_eq!(outputs(&rt, first[0]).last(), Some(&json!("v1")));

    for run in [first[0], second] {
        let info = workflow_info();
        let snapshot = json!({
            "workflow_name": ty,
            "execution_id": run.to_string(),
            "events": rt.load_history(run).unwrap(),
        });
        let report = WorkflowReplayer::new()
            .register_fn(info.name, info.handler)
            .replay_from_json(&snapshot.to_string())
            .await
            .unwrap();
        assert!(
            matches!(report.status, ReplayStatus::ReplaySucceeded),
            "a run by name replays from its history:\n{report}"
        );
    }
}

// A name with no active version fails its run before any task.
#[tokio::test]
async fn a_run_by_name_fails_without_an_active_version() {
    use autumn_harvest::stored_dag::stored_dag_workflow_type;

    let dir = tempfile::tempdir().unwrap();
    let file = dir.path().join("harvest.db");
    let clock = Arc::new(std::sync::atomic::AtomicI64::new(MONDAY));
    let mut rt = by_name_runtime(&file, SqliteDagStore::open(&file).unwrap(), clock);
    let exec = rt
        .start_workflow(&stored_dag_workflow_type("ghost"), json!({}))
        .unwrap();
    let state = rt.run_until_blocked(exec).await.unwrap();
    let RunState::Failed(error) = &state else {
        panic!("a run with no active version fails: {state:?}");
    };
    assert!(error.contains("no active version"), "{error}");
    assert!(outputs(&rt, exec).is_empty(), "no task runs");
}

// A pinned start of `harvest_stored_dag@<name>` must pin a document named
// `<name>`, so the runs of a name are only its own.
#[tokio::test]
async fn a_pinned_start_of_a_named_type_must_match_the_name() {
    use autumn_harvest::stored_dag::stored_dag_workflow_type;

    let mut rt = runtime();
    let other = checked(&one_node("other", "sd_v1"));
    let start = StoredDagStart::new(other.document().clone(), json!({})).unwrap();
    let exec = rt
        .start_workflow(
            &stored_dag_workflow_type("nightly"),
            start.to_value().unwrap(),
        )
        .unwrap();
    let state = rt.run_until_blocked(exec).await.unwrap();
    let RunState::Failed(error) = &state else {
        panic!("a mismatched pin fails: {state:?}");
    };
    assert!(
        error.contains("`nightly`") && error.contains("`other`"),
        "{error}"
    );

    let same = checked(&one_node("nightly", "sd_v1"));
    let start = StoredDagStart::new(same.document().clone(), json!({})).unwrap();
    let exec = rt
        .start_workflow(
            &stored_dag_workflow_type("nightly"),
            start.to_value().unwrap(),
        )
        .unwrap();
    let state = rt.run_until_blocked(exec).await.unwrap();
    assert!(matches!(&state, RunState::Completed(_)), "{state:?}");
}

/// AC: `BlockingDagStore` runs each call on the blocking pool and answers
/// as the store does. A current-thread runtime proves the call does not
/// need the executor thread.
#[tokio::test(flavor = "current_thread")]
async fn the_blocking_store_answers_as_the_store_does() {
    use autumn_harvest::stored_dag::{ActiveDagSource, DagVersionStore, ExpectedActive};
    use autumn_harvest_sqlite::BlockingDagStore;

    let store = BlockingDagStore::new(Arc::new(SqliteDagStore::open_in_memory().unwrap()));
    let v1 = checked(&one_node("blocking", "sd_v1"));
    let v2 = checked(&one_node("blocking", "sd_v2"));
    assert_eq!(
        store.publish(&v1, "ops").await.unwrap(),
        PublishOutcome::Stored
    );
    store.publish(&v2, "ops").await.unwrap();
    assert_eq!(store.list("blocking").await.unwrap().len(), 2);
    let moved = store
        .activate("blocking", v1.hash(), &ExpectedActive::Empty, "ops")
        .await
        .unwrap();
    assert!(
        matches!(moved, ActivateOutcome::Activated { .. }),
        "{moved:?}"
    );
    let stale = store
        .activate("blocking", v2.hash(), &ExpectedActive::Empty, "ops")
        .await
        .unwrap();
    assert!(
        matches!(stale, ActivateOutcome::Conflict { .. }),
        "{stale:?}"
    );
    let active = ActiveDagSource::active(&store, "blocking").await.unwrap();
    assert_eq!(active.map(|row| row.hash), Some(v1.hash().to_owned()));
    assert_eq!(store.active_all().await.unwrap().len(), 1);
    assert!(store.get("blocking", v2.hash()).await.unwrap().is_some());
    assert_eq!(store.activations("blocking").await.unwrap().len(), 1);
}
