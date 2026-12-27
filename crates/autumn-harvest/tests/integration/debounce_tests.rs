#![cfg(feature = "db")]
// Test-code style lints (consistent with other integration test files in this crate).
#![allow(
    clippy::doc_markdown,
    clippy::cast_possible_wrap,
    clippy::cast_possible_truncation,
    clippy::cast_sign_loss,
    clippy::items_after_statements,
    clippy::default_trait_access,
    clippy::significant_drop_tightening
)]
//! Debounce integration tests — issue #499.
//!
//! Verifies the core debounce ACs against a real Postgres container.
//! AC5  — burst collapse: K upserts → 1 row → scanner starts exactly 1 execution.
//! AC6  — trailing-edge: upsert, advance < window, upsert again → NOT fired before
//!         the extended deadline; fires after.
//! AC7  — last-input-wins: the started run's input equals the most recent request's input.
//! AC8  — independent keys: two distinct keys → two rows → two executions.
//! AC9  — max-wait cap: continuous upserts never push effective_fire_at past max_fire_at.
//! AC10 — backward-compatible: start without a debounce policy → unchanged single
//!         execution; no harvest_debounce row left behind.
//! AC11 — operator visibility: list_pending_debounce returns the pending record with
//!         the expected fields.

use std::collections::BTreeMap;
use std::sync::Mutex;
use std::time::Duration;

use autumn_harvest::debounce::{
    AdmitDebounceParams, DebounceStartOptions, admit_debounced_start,
    admit_debounced_start_recorded, fire_due_debounced_starts, list_pending_debounce,
};
use autumn_harvest::shard::ShardedDbPool;
use autumn_harvest::telemetry::MetricsRecorder;
use autumn_harvest::types::{ExecutionId, ShardId, WorkflowIdReusePolicy};
use autumn_harvest::worker::DbPool;
use autumn_harvest::{StartWorkflowParams, start_or_load_workflow_execution};
use diesel_async::AsyncPgConnection;
use diesel_async::SimpleAsyncConnection;
use diesel_async::pooled_connection::AsyncDieselConnectionManager;
use jiff::Timestamp;
use testcontainers::ContainerAsync;
use testcontainers::ImageExt;
use testcontainers_modules::postgres::Postgres;
use testcontainers_modules::testcontainers::runners::AsyncRunner;

// ── Metrics recorder ─────────────────────────────────────────────────────────

#[derive(Debug, Default)]
struct RecordingMetrics {
    debounced: Mutex<Vec<String>>,
    fired: Mutex<Vec<(String, String)>>,
}

impl MetricsRecorder for RecordingMetrics {
    fn record_workflow_debounced(&self, workflow_name: &str) {
        self.debounced
            .lock()
            .unwrap()
            .push(workflow_name.to_owned());
    }

    fn record_debounce_fired(&self, workflow_name: &str, queue: &str) {
        self.fired
            .lock()
            .unwrap()
            .push((workflow_name.to_owned(), queue.to_owned()));
    }
}

// ── DB setup ─────────────────────────────────────────────────────────────────

async fn setup_db() -> (AsyncPgConnection, ContainerAsync<Postgres>) {
    let container = Postgres::default()
        .with_tag("16")
        .start()
        .await
        .expect("postgres start");
    let host = container.get_host().await.expect("host");
    let port = container.get_host_port_ipv4(5432).await.expect("port");
    let url = format!("postgresql://postgres:postgres@{host}:{port}/postgres");

    let mut conn = <AsyncPgConnection as diesel_async::AsyncConnection>::establish(&url)
        .await
        .expect("connect");
    conn.batch_execute(&autumn_harvest::test_init_sql())
        .await
        .expect("migrations");

    (conn, container)
}

/// Derive a running container's own Postgres URL (issue #1362). Needed to
/// build a second, independent `DbPool` aimed at the same physical database
/// `setup_db` already connected to, for the multi-shard tests below.
async fn container_url(container: &ContainerAsync<Postgres>) -> String {
    let host = container.get_host().await.expect("host");
    let port = container.get_host_port_ipv4(5432).await.expect("port");
    format!("postgresql://postgres:postgres@{host}:{port}/postgres")
}

/// Build a connection pool for a database URL (issue #1362), to construct a
/// `ShardedDbPool` test fixture.
fn build_test_pool(database_url: &str) -> DbPool {
    let manager = AsyncDieselConnectionManager::<AsyncPgConnection>::new(database_url);
    deadpool::managed::Pool::builder(manager)
        .max_size(4)
        .build()
        .expect("failed to build test pool")
}

/// Build a pool aimed at an address nothing listens on (issue #1362), so
/// `.get()` fails fast with no live database. Mirrors `shard.rs`'s own
/// `test_pool()` unit-test helper.
fn unreachable_pool() -> DbPool {
    let manager = AsyncDieselConnectionManager::<AsyncPgConnection>::new(
        "postgres://unused-host-for-test/db",
    );
    deadpool::managed::Pool::builder(manager)
        .max_size(1)
        .build()
        .expect("pool builds without connecting")
}

/// Count rows in harvest_debounce for a given workflow_name + debounce_key.
async fn debounce_row_count(conn: &mut AsyncPgConnection, wf: &str, key: &str) -> i64 {
    use diesel_async::RunQueryDsl;

    #[derive(diesel::QueryableByName)]
    struct Count {
        #[diesel(sql_type = diesel::sql_types::BigInt)]
        n: i64,
    }

    diesel::sql_query(
        "SELECT COUNT(*) AS n FROM harvest_debounce WHERE workflow_name=$1 AND debounce_key=$2",
    )
    .bind::<diesel::sql_types::Text, _>(wf)
    .bind::<diesel::sql_types::Text, _>(key)
    .get_result::<Count>(conn)
    .await
    .expect("count query")
    .n
}

/// Count rows in harvest_workflow_executions for a given workflow_name + workflow_id.
async fn execution_count(conn: &mut AsyncPgConnection, wf: &str, wf_id: &str) -> i64 {
    use diesel_async::RunQueryDsl;

    #[derive(diesel::QueryableByName)]
    struct Count {
        #[diesel(sql_type = diesel::sql_types::BigInt)]
        n: i64,
    }

    diesel::sql_query(
        "SELECT COUNT(*) AS n FROM harvest_workflow_executions WHERE workflow_name=$1 AND workflow_id=$2",
    )
    .bind::<diesel::sql_types::Text, _>(wf)
    .bind::<diesel::sql_types::Text, _>(wf_id)
    .get_result::<Count>(conn)
    .await
    .expect("execution count query")
    .n
}

/// Read back the `completion_callbacks` column for a started execution.
async fn started_execution_completion_callbacks(
    conn: &mut AsyncPgConnection,
    wf: &str,
    wf_id: &str,
) -> Option<serde_json::Value> {
    use diesel_async::RunQueryDsl;

    #[derive(diesel::QueryableByName)]
    struct Row {
        #[diesel(sql_type = diesel::sql_types::Nullable<diesel::sql_types::Jsonb>)]
        completion_callbacks: Option<serde_json::Value>,
    }

    diesel::sql_query(
        "SELECT completion_callbacks FROM harvest_workflow_executions WHERE workflow_name=$1 AND workflow_id=$2",
    )
    .bind::<diesel::sql_types::Text, _>(wf)
    .bind::<diesel::sql_types::Text, _>(wf_id)
    .get_result::<Row>(conn)
    .await
    .expect("execution row query")
    .completion_callbacks
}

fn no_op_metrics() -> RecordingMetrics {
    RecordingMetrics::default()
}

// Admit with no active gate (the common case these tests exercise). Mirrors the
// pre-gate call shape so `.await.expect(..)` still yields the outcome: passes
// `gate_active = false` and unwraps the `Option` (a non-gated admission is always
// `Some`). The gated/`None` path is covered by the plugin HTTP integration tests.
async fn admit_debounced_start_ungated(
    conn: &mut AsyncPgConnection,
    params: AdmitDebounceParams<'_>,
) -> autumn_harvest::error::HarvestResult<autumn_harvest::debounce::DebounceAdmitOutcome> {
    Ok(admit_debounced_start(conn, params, false)
        .await?
        .expect("non-gated admission must return Some"))
}

fn admit_params<'a>(
    wf: &'a str,
    key: &'a str,
    wf_id: &'a str,
    input: serde_json::Value,
    window: Duration,
    max_wait: Duration,
) -> AdmitDebounceParams<'a> {
    AdmitDebounceParams {
        workflow_name: wf,
        debounce_key: key,
        workflow_id: wf_id,
        queue_name: "default",
        last_input: input,
        start_options: DebounceStartOptions::default(),
        window,
        max_wait,
        shard_id: 0,
    }
}

// ── AC5: burst collapse ───────────────────────────────────────────────────────

#[tokio::test]
async fn burst_collapse_k_upserts_produce_one_row_and_one_execution() {
    let (mut conn, _c) = setup_db().await;

    let wf = "burst_wf";
    let key = "tenant:collapse";
    let wf_id = "burst-wf-001";
    let window = Duration::from_millis(1); // very short so the scanner can fire immediately
    let max_wait = Duration::from_secs(60);

    // K = 5 admissions for the same (workflow_name, debounce_key)
    for i in 0u32..5 {
        let input = serde_json::json!({ "seq": i });
        let outcome = admit_debounced_start_ungated(
            &mut conn,
            admit_params(wf, key, wf_id, input, window, max_wait),
        )
        .await
        .expect("admit");
        assert_eq!(outcome.pending_count, (i + 1) as i32);
    }

    // Exactly 1 row in harvest_debounce
    assert_eq!(debounce_row_count(&mut conn, wf, key).await, 1);

    // Wait for the window to definitely elapse, then fire
    tokio::time::sleep(std::time::Duration::from_millis(5)).await;
    let metrics = no_op_metrics();
    let fired = fire_due_debounced_starts(&mut conn, &None, &[], &metrics)
        .await
        .expect("fire");
    assert_eq!(fired, 1);

    // Row consumed
    assert_eq!(debounce_row_count(&mut conn, wf, key).await, 0);

    // Exactly 1 execution
    assert_eq!(execution_count(&mut conn, wf, wf_id).await, 1);
}

// Regression (issue #605): a per-execution completion_callbacks target on a
// request that takes the debounce admission path must not be dropped. It must
// reach the started execution's `completion_callbacks` column. Every other
// start option in DebounceStartOptions (owner, sla, memo, ...) does the same.
#[tokio::test]
async fn fire_due_debounced_starts_threads_completion_callbacks_into_the_started_execution() {
    let (mut conn, _c) = setup_db().await;

    let wf = "callback_debounce_wf";
    let key = "tenant:callback";
    let wf_id = "callback-debounce-001";
    let window = Duration::from_millis(1);
    let max_wait = Duration::from_secs(60);
    let callbacks = serde_json::json!([
        { "url": "https://api.example.com/hook", "filter": { "type": "AnyTerminal" } }
    ]);

    let mut params = admit_params(wf, key, wf_id, serde_json::json!({}), window, max_wait);
    params.start_options.completion_callbacks = Some(callbacks.clone());
    admit_debounced_start_ungated(&mut conn, params)
        .await
        .expect("admit");

    tokio::time::sleep(std::time::Duration::from_millis(5)).await;
    let metrics = no_op_metrics();
    let fired = fire_due_debounced_starts(&mut conn, &None, &[], &metrics)
        .await
        .expect("fire");
    assert_eq!(fired, 1);

    let stored = started_execution_completion_callbacks(&mut conn, wf, wf_id).await;
    assert_eq!(
        stored,
        Some(callbacks),
        "the debounced start must carry the caller's validated completion_callbacks through to the started execution"
    );
}

// Regression (issue #921): the conflict path of `admit_debounced_start` is
// last-input-wins, as documented. That must not apply to completion_callbacks.
// A later burst member wins on every other field. If it carried no callback, or
// a different one, an earlier admission's callback would vanish. Two admissions
// for the same key with distinct targets must both reach the started
// execution's completion_callbacks column. The batched-start path
// (admit_batched_start) has the same array-merge fix.
#[tokio::test]
async fn debounce_conflict_merges_completion_callbacks_instead_of_overwriting() {
    let (mut conn, _c) = setup_db().await;

    let wf = "callback_merge_debounce_wf";
    let key = "tenant:callback-merge";
    let wf_id = "callback-debounce-merge-001";
    let window = Duration::from_millis(50);
    let max_wait = Duration::from_secs(60);

    let callback_a = serde_json::json!(
        { "url": "https://api.example.com/hook-a", "filter": { "type": "AnyTerminal" } }
    );
    let callback_b = serde_json::json!(
        { "url": "https://api.example.com/hook-b", "filter": { "type": "CompletedOnly" } }
    );

    // First admission in the burst registers callback A.
    let mut first = admit_params(wf, key, wf_id, serde_json::json!({}), window, max_wait);
    first.start_options.completion_callbacks = Some(serde_json::json!([callback_a.clone()]));
    admit_debounced_start_ungated(&mut conn, first)
        .await
        .expect("admit first");

    // A later burst member for the same key registers a *different* callback
    // (B) and no memory of A -- last-input-wins would otherwise clobber A here.
    let mut second = admit_params(
        wf,
        key,
        wf_id,
        serde_json::json!({"later": true}),
        window,
        max_wait,
    );
    second.start_options.completion_callbacks = Some(serde_json::json!([callback_b.clone()]));
    admit_debounced_start_ungated(&mut conn, second)
        .await
        .expect("admit second");

    // Still exactly 1 row -- the burst collapsed as usual.
    assert_eq!(debounce_row_count(&mut conn, wf, key).await, 1);

    tokio::time::sleep(std::time::Duration::from_millis(60)).await;
    let metrics = no_op_metrics();
    let fired = fire_due_debounced_starts(&mut conn, &None, &[], &metrics)
        .await
        .expect("fire");
    assert_eq!(fired, 1);

    let stored = started_execution_completion_callbacks(&mut conn, wf, wf_id)
        .await
        .expect("completion_callbacks must be present");
    let stored_targets = stored.as_array().expect("array").clone();
    assert_eq!(
        stored_targets.len(),
        2,
        "both burst members' callback registrations must survive the merge, got {stored_targets:?}"
    );
    assert!(
        stored_targets.contains(&callback_a),
        "the first admission's callback A must not be dropped by the second admission's conflict update"
    );
    assert!(
        stored_targets.contains(&callback_b),
        "the second admission's callback B must be present alongside A"
    );

    // Last-input-wins semantics for every *other* field are unaffected: the
    // started run's input is the second (most recent) admission's input.
    let started_input = {
        use diesel_async::RunQueryDsl;

        #[derive(diesel::QueryableByName)]
        struct Row {
            #[diesel(sql_type = diesel::sql_types::Jsonb)]
            input: serde_json::Value,
        }
        diesel::sql_query(
            "SELECT input FROM harvest_workflow_executions WHERE workflow_name=$1 AND workflow_id=$2",
        )
        .bind::<diesel::sql_types::Text, _>(wf)
        .bind::<diesel::sql_types::Text, _>(wf_id)
        .get_result::<Row>(&mut conn)
        .await
        .expect("query started input")
        .input
    };
    assert_eq!(started_input, serde_json::json!({"later": true}));
}

// ── AC6: trailing-edge semantics ─────────────────────────────────────────────

#[tokio::test]
async fn trailing_edge_extends_deadline_and_scanner_respects_it() {
    let (mut conn, _c) = setup_db().await;

    let wf = "trailing_wf";
    let key = "tenant:trailing";
    let wf_id = "trailing-wf-001";
    let window = Duration::from_millis(200); // 200ms window
    let max_wait = Duration::from_secs(60);
    let metrics = no_op_metrics();

    let first_outcome = admit_debounced_start_ungated(
        &mut conn,
        admit_params(
            wf,
            key,
            wf_id,
            serde_json::json!({ "seq": 1 }),
            window,
            max_wait,
        ),
    )
    .await
    .expect("first admit");

    // Second admission while still within the window extends the deadline
    tokio::time::sleep(std::time::Duration::from_millis(50)).await;
    let second_outcome = admit_debounced_start_ungated(
        &mut conn,
        admit_params(
            wf,
            key,
            wf_id,
            serde_json::json!({ "seq": 2 }),
            window,
            max_wait,
        ),
    )
    .await
    .expect("second admit");

    // Deadline must have been pushed out (trailing edge)
    assert!(
        second_outcome.fire_at >= first_outcome.fire_at,
        "second deadline ({:?}) must be >= first ({:?})",
        second_outcome.fire_at,
        first_outcome.fire_at,
    );

    // Scanner called before the extended deadline should fire nothing
    let fired_early = fire_due_debounced_starts(&mut conn, &None, &[], &metrics)
        .await
        .expect("early fire");
    assert_eq!(
        fired_early, 0,
        "scanner must not fire before the extended deadline"
    );

    // Wait for the full window to elapse after the second admission
    tokio::time::sleep(std::time::Duration::from_millis(250)).await;
    let fired_late = fire_due_debounced_starts(&mut conn, &None, &[], &metrics)
        .await
        .expect("late fire");
    assert_eq!(
        fired_late, 1,
        "scanner must fire exactly once after the window"
    );

    // Execution was created
    assert_eq!(execution_count(&mut conn, wf, wf_id).await, 1);
}

// ── AC7: last-input-wins ──────────────────────────────────────────────────────

#[tokio::test]
async fn last_input_wins() {
    use diesel_async::RunQueryDsl;

    let (mut conn, _c) = setup_db().await;

    let wf = "last_input_wf";
    let key = "tenant:last_input";
    let wf_id = "last-input-wf-001";
    let window = Duration::from_millis(1);
    let max_wait = Duration::from_secs(60);

    for i in 0u32..3 {
        let input = serde_json::json!({ "value": i });
        admit_debounced_start_ungated(
            &mut conn,
            admit_params(wf, key, wf_id, input, window, max_wait),
        )
        .await
        .expect("admit");
    }

    // Verify the stored last_input is the last request's value (2)
    #[derive(diesel::QueryableByName)]
    struct InputRow {
        #[diesel(sql_type = diesel::sql_types::Jsonb)]
        last_input: serde_json::Value,
    }

    let row: InputRow = diesel::sql_query(
        "SELECT last_input FROM harvest_debounce WHERE workflow_name=$1 AND debounce_key=$2",
    )
    .bind::<diesel::sql_types::Text, _>(wf)
    .bind::<diesel::sql_types::Text, _>(key)
    .get_result(&mut conn)
    .await
    .expect("get stored input");

    assert_eq!(
        row.last_input,
        serde_json::json!({ "value": 2 }),
        "stored last_input must be the most recent request's input"
    );

    // Fire and verify the execution was created with that input
    tokio::time::sleep(std::time::Duration::from_millis(5)).await;
    let metrics = no_op_metrics();
    let fired = fire_due_debounced_starts(&mut conn, &None, &[], &metrics)
        .await
        .expect("fire");
    assert_eq!(fired, 1);

    // Verify the started workflow's input in harvest_events (WorkflowStarted)
    #[derive(diesel::QueryableByName)]
    struct EventRow {
        #[diesel(sql_type = diesel::sql_types::Jsonb)]
        event_data: serde_json::Value,
    }

    let event: EventRow = diesel::sql_query(
        "SELECT e.event_data FROM harvest_events e
         JOIN harvest_workflow_executions w ON w.id = e.workflow_exec_id
         WHERE w.workflow_name = $1 AND w.workflow_id = $2
           AND e.event_data->>'type' = 'WorkflowStarted'
         LIMIT 1",
    )
    .bind::<diesel::sql_types::Text, _>(wf)
    .bind::<diesel::sql_types::Text, _>(wf_id)
    .get_result(&mut conn)
    .await
    .expect("get WorkflowStarted event");

    let started_input = event.event_data["data"]["input"].clone();
    assert_eq!(
        started_input,
        serde_json::json!({ "value": 2 }),
        "started execution must use the last-submitted input"
    );
}

// ── AC8: independent keys ─────────────────────────────────────────────────────

#[tokio::test]
async fn independent_keys_produce_independent_executions() {
    let (mut conn, _c) = setup_db().await;

    let wf = "independent_wf";
    let window = Duration::from_millis(1);
    let max_wait = Duration::from_secs(60);

    // Two distinct debounce keys
    for key in &["tenant:key-alpha", "tenant:key-beta"] {
        let wf_id = format!("independent-{key}");
        admit_debounced_start_ungated(
            &mut conn,
            admit_params(wf, key, &wf_id, serde_json::json!({}), window, max_wait),
        )
        .await
        .expect("admit");
    }

    // Two rows in harvest_debounce
    let total: i64 = {
        use diesel_async::RunQueryDsl;
        #[derive(diesel::QueryableByName)]
        struct Count {
            #[diesel(sql_type = diesel::sql_types::BigInt)]
            n: i64,
        }
        diesel::sql_query("SELECT COUNT(*) AS n FROM harvest_debounce WHERE workflow_name=$1")
            .bind::<diesel::sql_types::Text, _>(wf)
            .get_result::<Count>(&mut conn)
            .await
            .expect("count")
            .n
    };
    assert_eq!(total, 2, "two distinct keys → two rows");

    // Fire both
    tokio::time::sleep(std::time::Duration::from_millis(5)).await;
    let metrics = no_op_metrics();
    let fired = fire_due_debounced_starts(&mut conn, &None, &[], &metrics)
        .await
        .expect("fire");
    assert_eq!(fired, 2, "two keys → two executions fired");

    // Both debounce rows consumed
    let remaining: i64 = {
        use diesel_async::RunQueryDsl;
        #[derive(diesel::QueryableByName)]
        struct Count {
            #[diesel(sql_type = diesel::sql_types::BigInt)]
            n: i64,
        }
        diesel::sql_query("SELECT COUNT(*) AS n FROM harvest_debounce WHERE workflow_name=$1")
            .bind::<diesel::sql_types::Text, _>(wf)
            .get_result::<Count>(&mut conn)
            .await
            .expect("count remaining")
            .n
    };
    assert_eq!(remaining, 0);
}

// ── AC9: max-wait cap ────────────────────────────────────────────────────────

#[tokio::test]
async fn max_wait_cap_prevents_endless_deferral() {
    let (mut conn, _c) = setup_db().await;

    let wf = "max_wait_wf";
    let key = "tenant:max_wait";
    let wf_id = "max-wait-wf-001";
    let window = Duration::from_secs(3600); // very long window
    let max_wait = Duration::from_millis(50); // but short cap

    // First admission establishes max_fire_at = now + 50ms
    let first = admit_debounced_start_ungated(
        &mut conn,
        admit_params(wf, key, wf_id, serde_json::json!({}), window, max_wait),
    )
    .await
    .expect("first admit");

    let first_max_fire_at = {
        use diesel_async::RunQueryDsl;
        #[derive(diesel::QueryableByName)]
        struct Row {
            #[diesel(sql_type = diesel::sql_types::Timestamptz)]
            #[diesel(deserialize_as = jiff_diesel::Timestamp)]
            max_fire_at: jiff::Timestamp,
        }
        diesel::sql_query(
            "SELECT max_fire_at FROM harvest_debounce WHERE workflow_name=$1 AND debounce_key=$2",
        )
        .bind::<diesel::sql_types::Text, _>(wf)
        .bind::<diesel::sql_types::Text, _>(key)
        .get_result::<Row>(&mut conn)
        .await
        .expect("get max_fire_at")
        .max_fire_at
    };

    // Multiple subsequent admissions should never push effective_fire_at past max_fire_at
    for i in 1u32..5 {
        let outcome = admit_debounced_start_ungated(
            &mut conn,
            admit_params(
                wf,
                key,
                wf_id,
                serde_json::json!({ "i": i }),
                window,
                max_wait,
            ),
        )
        .await
        .expect("subsequent admit");
        assert!(
            outcome.fire_at <= first_max_fire_at,
            "effective_fire_at ({:?}) must never exceed max_fire_at ({:?})",
            outcome.fire_at,
            first_max_fire_at,
        );
    }

    // Also check from the first outcome: fire_at <= max_fire_at
    assert!(
        first.fire_at <= first_max_fire_at,
        "first fire_at must be <= max_fire_at"
    );

    // After the cap elapses the scanner fires
    tokio::time::sleep(std::time::Duration::from_millis(100)).await;
    let metrics = no_op_metrics();
    let fired = fire_due_debounced_starts(&mut conn, &None, &[], &metrics)
        .await
        .expect("fire");
    assert_eq!(fired, 1, "scanner must fire after max_wait elapses");
    assert_eq!(execution_count(&mut conn, wf, wf_id).await, 1);
}

// ── AC10: backward compatibility ──────────────────────────────────────────────

#[tokio::test]
async fn no_debounce_policy_uses_normal_start_path() {
    let (mut conn, _c) = setup_db().await;

    let wf = "no_debounce_wf";
    let wf_id = "no-debounce-wf-001";

    // Start a workflow the normal way (no debounce table involved)
    let result = start_or_load_workflow_execution(
        &mut conn,
        StartWorkflowParams {
            workflow_name: wf,
            workflow_id: wf_id,
            exec_id: ExecutionId::new(),
            input: serde_json::json!({ "x": 1 }).into(),
            parent_id: None,
            queue_name: "default",
            execution_timeout: None,
            memo: None,
            search_attrs: None,
            reuse_policy: WorkflowIdReusePolicy::AllowDuplicate,
            conflict_policy: autumn_harvest::types::WorkflowIdConflictPolicy::Unspecified,
            trace_context: None,
            max_execution_timeout_ceiling: None,
            chain_execution_timeout: None,
            max_workflow_chain_timeout_ceiling: None,
            inherited_chain_deadline_at: None,
            concurrency_key: None,
            concurrency_limit: None,
            concurrency_on_conflict: autumn_harvest::concurrency::ConcurrencyOnConflict::Defer,
            priority: Default::default(),
            max_workflow_input_bytes: 0,
            start_at: None,
            delay: None,
            max_workflow_start_delay: None,
            owner: None,
            runbook_url: None,
            severity: None,
            context_headers: None,
            sla: None,
            schedule_id: None,
            scheduled_for: None,
            workflow_attempt: 1,
            workflow_retry_policy: None,
            workflow_retry_source: autumn_harvest::workflow_retry::RetryPolicySource::Type,
            retry_of_exec_id: None,
            max_workflow_attempts_ceiling: None,
            origin: None,
            completion_callbacks: None,
            start_source: autumn_harvest::StartSource::Api,
            start_source_ref: None,
            started_by: None,
            fairness_key: None,
            tenant: None,
        },
        None,
    )
    .await
    .expect("normal start");

    // One execution created
    assert_eq!(execution_count(&mut conn, wf, wf_id).await, 1);

    // No harvest_debounce row created
    let debounce_rows: i64 = {
        use diesel_async::RunQueryDsl;
        #[derive(diesel::QueryableByName)]
        struct Count {
            #[diesel(sql_type = diesel::sql_types::BigInt)]
            n: i64,
        }
        diesel::sql_query("SELECT COUNT(*) AS n FROM harvest_debounce")
            .get_result::<Count>(&mut conn)
            .await
            .expect("count")
            .n
    };
    assert_eq!(
        debounce_rows, 0,
        "no debounce policy → no harvest_debounce row"
    );

    // result is the normal StartedWorkflowExecution (exec_id is set)
    assert!(!result.exec_id.as_uuid().is_nil());
}

// ── AC11: operator visibility ─────────────────────────────────────────────────

#[tokio::test]
async fn list_pending_debounce_surfaces_pending_records() {
    let (mut conn, _c) = setup_db().await;

    let wf = "visibility_wf";
    let key = "tenant:visibility";
    let wf_id = "visibility-wf-001";
    let window = Duration::from_secs(60);
    let max_wait = Duration::from_secs(3600);

    admit_debounced_start_ungated(
        &mut conn,
        admit_params(
            wf,
            key,
            wf_id,
            serde_json::json!({ "v": 1 }),
            window,
            max_wait,
        ),
    )
    .await
    .expect("admit");

    // Upsert again to get pending_count = 2
    admit_debounced_start_ungated(
        &mut conn,
        admit_params(
            wf,
            key,
            wf_id,
            serde_json::json!({ "v": 2 }),
            window,
            max_wait,
        ),
    )
    .await
    .expect("second admit");

    let pending = list_pending_debounce(&mut conn)
        .await
        .expect("list pending");

    assert_eq!(pending.len(), 1, "should have exactly one pending record");

    let record = &pending[0];
    assert_eq!(record.workflow_name, wf);
    assert_eq!(record.debounce_key, key);
    assert_eq!(record.workflow_id, wf_id);
    assert_eq!(record.pending_count, 2);
    assert_eq!(record.queue_name, "default");
    // effective_fire_at must be in the future
    assert!(
        record.effective_fire_at > Timestamp::now(),
        "effective_fire_at must be in the future"
    );
    assert!(
        record.max_fire_at >= record.effective_fire_at,
        "max_fire_at must be >= effective_fire_at"
    );
}

// ── AC5 success-metric variant: 1,000 upserts → exactly 1 execution ──────────

#[tokio::test]
async fn thousand_upserts_produce_exactly_one_execution() {
    let (mut conn, _c) = setup_db().await;

    let wf = "stress_wf";
    let key = "tenant:stress";
    let wf_id = "stress-wf-001";
    let window = Duration::from_millis(1);
    let max_wait = Duration::from_secs(60);

    for i in 0u32..1_000 {
        let input = serde_json::json!({ "seq": i });
        admit_debounced_start_ungated(
            &mut conn,
            admit_params(wf, key, wf_id, input, window, max_wait),
        )
        .await
        .expect("admit");
    }

    // Still only 1 row
    assert_eq!(debounce_row_count(&mut conn, wf, key).await, 1);

    tokio::time::sleep(std::time::Duration::from_millis(5)).await;
    let metrics = no_op_metrics();
    let fired = fire_due_debounced_starts(&mut conn, &None, &[], &metrics)
        .await
        .expect("fire");
    assert_eq!(fired, 1);
    assert_eq!(execution_count(&mut conn, wf, wf_id).await, 1);
}

// ── Metric emission ───────────────────────────────────────────────────────────

#[tokio::test]
async fn fire_emits_debounce_fired_metric() {
    let (mut conn, _c) = setup_db().await;

    let wf = "metric_wf";
    let key = "tenant:metric";
    let wf_id = "metric-wf-001";
    let window = Duration::from_millis(1);
    let max_wait = Duration::from_secs(60);

    admit_debounced_start_ungated(
        &mut conn,
        admit_params(wf, key, wf_id, serde_json::json!({}), window, max_wait),
    )
    .await
    .expect("admit");

    tokio::time::sleep(std::time::Duration::from_millis(5)).await;

    let metrics = RecordingMetrics::default();
    let fired = fire_due_debounced_starts(&mut conn, &None, &[], &metrics)
        .await
        .expect("fire");
    assert_eq!(fired, 1);

    let fired_events = metrics.fired.lock().unwrap();
    assert_eq!(fired_events.len(), 1);
    assert_eq!(fired_events[0].0, wf);
}

// ── Empty workflow_id admission (issue #1353) ─────────────────────────────────

// Admission must reject an empty id before it writes a row. A written row
// with no id could only be discarded on fire, never started.
#[tokio::test]
async fn admit_rejects_empty_workflow_id_before_writing_a_row() {
    let (mut conn, _c) = setup_db().await;

    let wf = "empty_id_wf";
    let key = "tenant:empty-id";
    let window = Duration::from_secs(60);
    let max_wait = Duration::from_secs(60);

    let err = admit_debounced_start(
        &mut conn,
        admit_params(wf, key, "", serde_json::json!({}), window, max_wait),
        false,
    )
    .await
    .expect_err("empty workflow_id must be rejected");
    assert!(matches!(
        err,
        autumn_harvest::error::HarvestError::EmptyWorkflowId
    ));

    // No row was written.
    assert_eq!(debounce_row_count(&mut conn, wf, key).await, 0);
}

// ── Legacy empty-workflow_id row healing (issue #1430) ──────────────────────
//
// A row admitted before #1353's guard shipped can hold a stored empty
// workflow_id. The ON CONFLICT upsert kept that stored id unconditionally.
// A later valid request for the same key then merged its input into the
// poisoned row. Its own accepted outcome came back with an empty id. The
// scanner later deleted the whole row as unfireable. That silently dropped
// the new request along with the legacy one. Admission must instead heal
// the stored id to the new request's valid id.

/// Seed a pre-#1353 debounce row directly. The empty-id check postdates
/// such a row, so only a direct table write can produce one.
async fn seed_legacy_empty_id_debounce_row(conn: &mut AsyncPgConnection, wf: &str, key: &str) {
    use diesel_async::RunQueryDsl;

    diesel::sql_query(
        "INSERT INTO harvest_debounce
            (workflow_name, debounce_key, workflow_id, queue_name, last_input,
             start_options, effective_fire_at, max_fire_at)
         VALUES ($1, $2, '', 'default', '{\"legacy\": true}'::jsonb,
                 '{}'::jsonb, NOW() + INTERVAL '1 hour', NOW() + INTERVAL '1 hour')",
    )
    .bind::<diesel::sql_types::Text, _>(wf)
    .bind::<diesel::sql_types::Text, _>(key)
    .execute(conn)
    .await
    .expect("seed legacy row");
}

#[tokio::test]
async fn admit_heals_a_legacy_empty_workflow_id_row_to_the_new_valid_id() {
    let (mut conn, _c) = setup_db().await;

    let wf = "legacy_heal_wf";
    let key = "tenant:legacy-heal";
    seed_legacy_empty_id_debounce_row(&mut conn, wf, key).await;

    let window = Duration::from_millis(1);
    let max_wait = Duration::from_secs(60);
    let new_id = "legacy-heal-valid-001";
    let outcome = admit_debounced_start_ungated(
        &mut conn,
        admit_params(
            wf,
            key,
            new_id,
            serde_json::json!({"fresh": true}),
            window,
            max_wait,
        ),
    )
    .await
    .expect("admit onto the legacy row");

    assert_eq!(
        outcome.workflow_id, new_id,
        "a new valid request must heal a legacy empty-id row's stored id, not inherit the poison"
    );
    assert_eq!(debounce_row_count(&mut conn, wf, key).await, 1);

    tokio::time::sleep(std::time::Duration::from_millis(5)).await;
    let metrics = no_op_metrics();
    let fired = fire_due_debounced_starts(&mut conn, &None, &[], &metrics)
        .await
        .expect("fire");
    assert_eq!(
        fired, 1,
        "the healed row must fire, not be dropped as poison"
    );
    assert_eq!(debounce_row_count(&mut conn, wf, key).await, 0);
    assert_eq!(
        execution_count(&mut conn, wf, new_id).await,
        1,
        "the execution must start under the new request's valid id"
    );
}

// Healing must only replace a stored empty id. It must not turn the
// workflow_id column into always-overwrite. A healed row is a normal row
// from that point on. A second, later admission with a different valid id
// must still lose to the row's own, now-healed, first id. That matches how
// two ordinary admissions already behave.
#[tokio::test]
async fn a_second_distinct_valid_id_does_not_override_an_already_healed_row() {
    use diesel_async::RunQueryDsl;

    let (mut conn, _c) = setup_db().await;

    let wf = "legacy_heal_second_wf";
    let key = "tenant:legacy-heal-second";
    seed_legacy_empty_id_debounce_row(&mut conn, wf, key).await;

    let window = Duration::from_secs(60);
    let max_wait = Duration::from_secs(60);
    let healed_id = "legacy-heal-first-001";
    let other_id = "legacy-heal-second-002";

    let first = admit_debounced_start_ungated(
        &mut conn,
        admit_params(
            wf,
            key,
            healed_id,
            serde_json::json!({"seq": 1}),
            window,
            max_wait,
        ),
    )
    .await
    .expect("heal the legacy row");
    assert_eq!(first.workflow_id, healed_id);

    let second = admit_debounced_start_ungated(
        &mut conn,
        admit_params(
            wf,
            key,
            other_id,
            serde_json::json!({"seq": 2}),
            window,
            max_wait,
        ),
    )
    .await
    .expect("second admission onto the now-healed row");
    assert_eq!(
        second.workflow_id, healed_id,
        "a second, distinct valid id must not override an already-healed row"
    );

    diesel::sql_query(
        "UPDATE harvest_debounce SET effective_fire_at = NOW() - INTERVAL '1 second'",
    )
    .execute(&mut conn)
    .await
    .expect("force effective_fire_at into the past");

    let metrics = no_op_metrics();
    let fired = fire_due_debounced_starts(&mut conn, &None, &[], &metrics)
        .await
        .expect("fire");
    assert_eq!(fired, 1);
    assert_eq!(
        execution_count(&mut conn, wf, healed_id).await,
        1,
        "the execution must start under the FIRST healed id"
    );
    assert_eq!(execution_count(&mut conn, wf, other_id).await, 0);
}

// ── Multi-shard scanning (issue #1362) ──────────────────────────────────────
//
// `harvest_debounce` shards by physical database, not by a `shard_id`
// column (see `fire_due_debounced_starts`'s own doc comment). These tests
// therefore use two genuinely separate Postgres containers, one per shard.

// The multi-shard branch (`Some(sp) if !shard_assignments.is_empty()`) had
// no integration coverage before this test: every existing call in this
// file passes `&None` and `&[]`. Each shard's own due row must fire on a
// single scanner tick that is assigned both shards.
#[tokio::test]
async fn fire_due_debounced_starts_fires_each_assigned_shards_own_due_row() {
    let (mut conn0, container0) = setup_db().await;
    let (mut conn1, container1) = setup_db().await;

    let window = Duration::from_millis(1);
    let max_wait = Duration::from_secs(60);

    admit_debounced_start_ungated(
        &mut conn0,
        admit_params(
            "shard0_wf",
            "tenant:shard0",
            "shard0-wf-1",
            serde_json::json!({}),
            window,
            max_wait,
        ),
    )
    .await
    .expect("admit on shard 0");
    admit_debounced_start_ungated(
        &mut conn1,
        admit_params(
            "shard1_wf",
            "tenant:shard1",
            "shard1-wf-1",
            serde_json::json!({}),
            window,
            max_wait,
        ),
    )
    .await
    .expect("admit on shard 1");

    tokio::time::sleep(std::time::Duration::from_millis(5)).await;

    let mut pools = BTreeMap::new();
    pools.insert(
        ShardId::new(0),
        build_test_pool(&container_url(&container0).await),
    );
    pools.insert(
        ShardId::new(1),
        build_test_pool(&container_url(&container1).await),
    );
    let sharded_pool = ShardedDbPool::from_map(pools, ShardId::new(0));

    let metrics = no_op_metrics();
    let fired = fire_due_debounced_starts(
        &mut conn0,
        &Some(sharded_pool),
        &[ShardId::new(0), ShardId::new(1)],
        &metrics,
    )
    .await
    .expect("fire across both shards");

    assert_eq!(fired, 2, "each assigned shard's own due row must fire");
    assert_eq!(
        execution_count(&mut conn0, "shard0_wf", "shard0-wf-1").await,
        1
    );
    assert_eq!(
        execution_count(&mut conn1, "shard1_wf", "shard1-wf-1").await,
        1
    );
}

// No test (unit or integration) covered "shard A's connection fails under
// `LogAndSkip`, and the loop still proceeds to shard B" before this. A
// regression turning the `continue` in `fire_due_debounced_starts_with_codecs`
// into a `return`/`break` would pass every other existing test here.
#[tokio::test]
async fn fire_due_debounced_starts_skips_an_unreachable_shard_and_still_fires_the_next() {
    let (mut conn1, container1) = setup_db().await;

    let window = Duration::from_millis(1);
    let max_wait = Duration::from_secs(60);

    admit_debounced_start_ungated(
        &mut conn1,
        admit_params(
            "shard1_only_wf",
            "tenant:shard1-only",
            "shard1-only-wf-1",
            serde_json::json!({}),
            window,
            max_wait,
        ),
    )
    .await
    .expect("admit on shard 1");

    tokio::time::sleep(std::time::Duration::from_millis(5)).await;

    let mut pools = BTreeMap::new();
    pools.insert(ShardId::new(0), unreachable_pool());
    pools.insert(
        ShardId::new(1),
        build_test_pool(&container_url(&container1).await),
    );
    let sharded_pool = ShardedDbPool::from_map(pools, ShardId::new(0));

    let metrics = no_op_metrics();
    let fired = fire_due_debounced_starts(
        &mut conn1,
        &Some(sharded_pool),
        &[ShardId::new(0), ShardId::new(1)],
        &metrics,
    )
    .await
    .expect("shard 0's connect failure must be logged and skipped, not propagated");

    assert_eq!(
        fired, 1,
        "shard 1's due row must still fire despite shard 0 being unreachable"
    );
    assert_eq!(
        execution_count(&mut conn1, "shard1_only_wf", "shard1-only-wf-1").await,
        1
    );
}

// ── The debounced counter at the engine admission ───────────────────────────

/// A debounced admission through the engine counts
/// `harvest.workflow.debounced` once, whatever its entry point. The start
/// route and an embedder that calls the engine directly count the same way,
/// as the `SQLite` runtime counts in its `admit_start`. A gated admission
/// rolls back and counts nothing.
#[tokio::test]
async fn a_direct_debounced_admission_records_its_counter_once() {
    let (mut conn, _c) = setup_db().await;
    let metrics = RecordingMetrics::default();
    let codecs = autumn_harvest::payload_codec::PayloadCodecs::default();
    let window = Duration::from_secs(30);
    let max_wait = Duration::from_secs(300);

    let admitted = admit_debounced_start_recorded(
        &mut conn,
        admit_params(
            "direct_wf",
            "k",
            "direct-1",
            serde_json::json!(1),
            window,
            max_wait,
        ),
        false,
        &codecs,
        &metrics,
    )
    .await
    .expect("admit");
    assert!(admitted.is_some(), "an ungated admission commits");
    assert_eq!(
        *metrics.debounced.lock().unwrap(),
        vec!["direct_wf".to_owned()]
    );

    let gated = admit_debounced_start_recorded(
        &mut conn,
        admit_params(
            "direct_wf",
            "k",
            "direct-1",
            serde_json::json!(2),
            window,
            max_wait,
        ),
        true,
        &codecs,
        &metrics,
    )
    .await
    .expect("admit");
    assert!(gated.is_none(), "a gated admission rolls back");
    assert_eq!(
        *metrics.debounced.lock().unwrap(),
        vec!["direct_wf".to_owned()],
        "a gated admission counts nothing"
    );
}
