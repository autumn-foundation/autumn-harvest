//! Deterministic profiling harness for a stored DAG run on `SqliteRuntime`.
//!
//! A stored DAG is a JSON document (see `docs/stored-dags.md`). Its run does
//! work that a `#[dag]` run does not do. It reads and checks the document on
//! each cold decision, compiles the `when` texts, and evaluates them against
//! the upstream outputs. This harness runs a document from its store row to
//! the end of the run.
//!
//! Wall-clock timing is unreliable on this machine. Run this binary under
//! `valgrind --tool=callgrind` or `valgrind --tool=dhat`, which count
//! deterministically.
//!
//! # Workloads
//!
//! `STORED_DAG_PROFILE_SHAPE` selects the shape:
//!
//! - `orders` (default): the `orders_nightly` document of
//!   `docs/stored-dags.md`. `fetch_orders` returns `STORED_DAG_PROFILE_N`
//!   orders. A `when` text reads their count. `enrich_order` maps over the
//!   ids, and a signal gate waits for an approval.
//! - `steps`: `STORED_DAG_PROFILE_N` list-then-act pairs of one `proxy`
//!   activity, as in the node id example of that page. `act_i` runs when
//!   `list_i` found an item, and its `with` template reads the ids.
//!   `list_i` follows `list_{i-1}`.
//!
//! Each order has the ~230-byte payload of `runtime_drive_profile.rs`. A
//! `list_i` step returns ten orders.
//!
//! - `STORED_DAG_PROFILE_N` (default `200`): the size, as given above.
//! - `STORED_DAG_PROFILE_RESIDENT` (default `1`): `0` turns resident
//!   workflows off, so each decision replays the run cold.
//!
//! # Running
//!
//! ```text
//! BIN=$(cargo bench -p autumn-harvest-sqlite --bench stored_dag_drive_profile \
//!   --no-run --message-format=json \
//!   | jq -r 'select(.executable != null) | .executable')
//! STORED_DAG_PROFILE_N=200 valgrind --tool=callgrind --branch-sim=no \
//!   --cache-sim=no --callgrind-out-file=cg.200 "$BIN"
//! STORED_DAG_PROFILE_N=200 valgrind --tool=dhat --num-callers=30 \
//!   --dhat-out-file=dhat.200 "$BIN"
//! ```

use autumn_harvest::stored_dag::store::Expected;
use autumn_harvest::stored_dag::{ActivityCatalog, STORED_DAG_WORKFLOW, check_document};
use autumn_harvest_sqlite::{ActivitySpec, RunState, SqliteDagStore, SqliteRuntime};
use serde_json::{Value, json};

/// The orders that one `list_i` step returns.
const ORDERS_PER_STEP: usize = 10;

/// An order line item, the same shape as in `runtime_drive_profile.rs`.
fn order(i: usize) -> Value {
    json!({
        "order_id": format!("order-{i:08}"),
        "customer_id": i % 4096,
        "amount_cents": (i as u64 * 137) % 1_000_000,
        "currency": "USD",
        "items": [
            {"sku": format!("SKU-{}", i % 512), "qty": 1 + (i % 5), "unit_cents": 999},
            {"sku": format!("SKU-{}", (i + 7) % 512), "qty": 1 + ((i + 3) % 5), "unit_cents": 1499},
        ],
        "status": "processing",
    })
}

fn orders(n: usize) -> Value {
    Value::Array((0..n).map(order).collect())
}

/// The ids of the orders in `{"items": [..]}`.
fn ids(listed: &Value) -> Value {
    let items = listed["items"].as_array();
    items
        .into_iter()
        .flatten()
        .map(|o| o["order_id"].clone())
        .collect()
}

fn env_usize(key: &str, default: usize) -> usize {
    std::env::var(key)
        .ok()
        .and_then(|v| v.parse().ok())
        .unwrap_or(default)
}

/// The `orders_nightly` document of `docs/stored-dags.md`.
fn orders_document() -> Value {
    json!({
        "harvest_dag": 1,
        "name": "orders_nightly",
        "default_queue": "etl",
        "tasks": [
            {"activity": "fetch_orders", "timeout": "30s",
             "retry": {"max_attempts": 5, "initial_interval": "2s"}},
            {"activity": "big_batch_alert", "upstream": ["fetch_orders"],
             "when": "fetch_orders.items.len() > 1000"},
            {"activity": "order_ids", "input_from": "fetch_orders"},
            {"activity": "enrich_order", "map_over": "order_ids", "map_failure": "collect_all"},
            {"activity": "load_orders", "input_from": "enrich_order", "compensate": "unload_orders"},
            {"signal_gate": {"signal": "approved", "timeout": "4h", "on_timeout": "continue"},
             "upstream": ["load_orders"]},
            {"activity": "publish_report", "input_from": {"rows": "load_orders", "by": "approved"}},
        ],
    })
}

/// `pairs` list-then-act pairs of the one `proxy` activity.
fn steps_document(pairs: usize) -> Value {
    let mut tasks = Vec::with_capacity(pairs * 2);
    for i in 0..pairs {
        let mut list = json!({
            "id": format!("list_{i}"), "activity": "proxy", "timeout": "30s",
            "retry": {"max_attempts": 5, "initial_interval": "2s"},
            "with": {"method": "GET", "path": format!("/shops/{i}/orders"),
                     "days": "{{ input.days }}"},
        });
        if i > 0 {
            list["upstream"] = json!([format!("list_{}", i - 1)]);
        }
        tasks.push(list);
        tasks.push(json!({
            "id": format!("act_{i}"), "activity": "proxy", "timeout": "30s",
            "retry": {"max_attempts": 5, "initial_interval": "2s"},
            "when": format!("list_{i}.items.len() > 0"),
            "with": {"method": "POST", "path": format!("/shops/{i}/close"),
                     "body": {"ids": format!("{{{{ list_{i}.ids }}}}"),
                              "note": "closed after {{ input.days }} days"}},
        }));
    }
    json!({"harvest_dag": 1, "name": "sweep", "default_queue": "etl", "tasks": tasks})
}

fn register(engine: &mut SqliteRuntime, fetched: usize) {
    engine.register_activity_raw(
        "fetch_orders",
        ActivitySpec::new(1, move |_| Ok(json!({ "items": orders(fetched) }))),
    );
    engine.register_activity_raw(
        "big_batch_alert",
        ActivitySpec::new(1, |_| Ok(json!("sent"))),
    );
    engine.register_activity_raw(
        "order_ids",
        ActivitySpec::new(1, |input: Value| Ok(ids(&input))),
    );
    engine.register_activity_raw(
        "enrich_order",
        ActivitySpec::new(1, |id: Value| Ok(json!({ "id": id, "tier": "gold" }))),
    );
    engine.register_activity_raw(
        "load_orders",
        ActivitySpec::new(1, |rows: Value| {
            Ok(json!({ "loaded": rows.as_array().map(Vec::len) }))
        }),
    );
    engine.register_activity_raw("publish_report", ActivitySpec::new(1, Ok));
    engine.register_activity_raw(
        "proxy",
        ActivitySpec::new(1, |request: Value| {
            if request["method"] == "GET" {
                let listed = json!({ "items": orders(ORDERS_PER_STEP) });
                Ok(json!({ "ids": ids(&listed), "items": listed["items"] }))
            } else {
                Ok(json!({ "status": 200, "closed": request["body"]["ids"] }))
            }
        }),
    );
}

fn main() {
    let shape = std::env::var("STORED_DAG_PROFILE_SHAPE").unwrap_or_else(|_| "orders".to_owned());
    let n = env_usize("STORED_DAG_PROFILE_N", 200);
    let resident = env_usize("STORED_DAG_PROFILE_RESIDENT", 1) != 0;
    let document = match shape.as_str() {
        "orders" => orders_document(),
        "steps" => steps_document(n),
        other => panic!("unknown STORED_DAG_PROFILE_SHAPE `{other}`"),
    };

    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_time()
        .build()
        .expect("current-thread runtime");
    let mut engine = SqliteRuntime::open_in_memory().expect("open in-memory sqlite db");
    engine.set_resident_workflows(resident);
    engine.register_workflow(&autumn_harvest::stored_dag::workflow_info());
    register(&mut engine, n);

    let catalog = ActivityCatalog::from_names([
        "fetch_orders",
        "big_batch_alert",
        "order_ids",
        "enrich_order",
        "load_orders",
        "unload_orders",
        "publish_report",
        "proxy",
    ]);
    let checked = check_document(&document.to_string(), &catalog).expect("check the document");
    let name = checked.document().name.clone();
    let store = SqliteDagStore::open_in_memory().expect("open the DAG store");
    store.publish(&checked, "bench").expect("publish");
    store
        .activate(&name, checked.hash(), Expected::Empty, "bench")
        .expect("activate");

    let row = store.active(&name).expect("read").expect("active version");
    let input = row.start_input(json!({ "days": 30 })).expect("start input");
    let exec = engine
        .start_workflow(STORED_DAG_WORKFLOW, input)
        .expect("start_workflow");
    let parked = rt
        .block_on(engine.run_until_blocked(exec))
        .expect("run_until_blocked");
    let state = if shape == "orders" {
        engine
            .send_signal(exec, "approved", json!("ops"))
            .expect("send_signal");
        rt.block_on(engine.run_until_blocked(exec))
            .expect("run_until_blocked")
    } else {
        parked
    };
    assert!(
        matches!(state, RunState::Completed(_)),
        "the stored DAG must complete: {state:?}"
    );

    let events = engine.load_history(exec).expect("load_history").len();
    println!("stored_dag_drive_profile: shape={shape} n={n} resident={resident} events={events}");
}
