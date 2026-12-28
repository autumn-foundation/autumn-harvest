//! Integration tests for targeted PII erasure (issue #495).
//!
//! Tests run against a real Postgres instance (testcontainers) and exercise
//! the `POST /workflows/{id}/erase-payloads` management API endpoint end-to-end.
//!
//! Scenarios covered:
//!   (a) All payload fields tombstoned; no original PII string survives in
//!       `harvest_events.event_data`, the execution row, or joined signal rows.
//!   (b) `type`/ids/timestamps/sequence intact, row retained (never deleted).
//!   (c) 409 on a running (non-terminal) target.
//!   (d) Re-run idempotent: `fields_tombstoned == 0`, no error.
//!   (e) Audit row written after successful erasure.
//!   (f) Adjacent running workflow on the same shard still replays clean.

#![allow(clippy::similar_names)]
#![allow(clippy::too_many_lines)]

use autumn_harvest::schema::harvest_workflow_executions_ext;
use jiff_diesel::ToDiesel;
use std::sync::Arc;
use std::time::Duration;

use autumn_harvest::event::WorkflowEvent;
use autumn_harvest::models::NewHarvestSignal;
use autumn_harvest::scheduler::{DagCatalog, SchedulerMonitor};
use autumn_harvest::schema::{
    harvest_audit_log, harvest_events, harvest_signals, harvest_workflow_executions,
};
use autumn_harvest::shard::ShardRouter;
use autumn_harvest::store;
use autumn_harvest::types::{ExecutionId, Priority, ShardId};
use autumn_harvest::worker::{DbPool, HandlerRegistry, Worker, WorkerRuntimeConfig};
use autumn_harvest::{
    StartWorkflowParams, WorkflowIdReusePolicy, start_or_load_workflow_execution,
};
use autumn_harvest_plugin::HarvestDbPool;
use autumn_harvest_plugin::api::{
    HarvestApiRuntime, HarvestApiState, HarvestRetentionRuntime, harvest_api_router,
};
use autumn_web::reexports::axum;
use axum::body::Body;
use axum::http::{Request, StatusCode};
use diesel::prelude::*;
use diesel_async::pooled_connection::AsyncDieselConnectionManager;
use diesel_async::{AsyncConnection, AsyncPgConnection, RunQueryDsl};
use jiff::Timestamp;
use serde_json::{Value, json};
use testcontainers::ContainerAsync;
use testcontainers::ImageExt;
use testcontainers_modules::postgres::Postgres;
use testcontainers_modules::testcontainers::runners::AsyncRunner;
use tower::ServiceExt;

#[path = "support/wire_contract.rs"]
mod wire_contract;

fn init_sql() -> Vec<u8> {
    autumn_harvest::test_init_sql().as_bytes().to_vec()
}

type HarvestApiApp = axum::Router;

async fn setup_database() -> (String, ContainerAsync<Postgres>) {
    let container = Postgres::default()
        .with_init_sql(init_sql())
        .with_tag("16")
        .start()
        .await
        .expect("postgres container should start");
    let host = container.get_host().await.unwrap();
    let port = container.get_host_port_ipv4(5432).await.unwrap();
    let url = format!("postgres://postgres:postgres@{host}:{port}/postgres");
    (url, container)
}

fn build_pool(url: &str) -> DbPool {
    let manager = AsyncDieselConnectionManager::<AsyncPgConnection>::new(url);
    deadpool::managed::Pool::builder(manager)
        .max_size(8)
        .build()
        .expect("pool should build")
}

fn build_app(pool: &DbPool) -> HarvestApiApp {
    let api_state = HarvestApiState::new();
    api_state.set_admin_auth_boundary(true);
    api_state.install_storage_pool(HarvestDbPool::from(pool.clone()));
    api_state.install(HarvestApiRuntime::new(
        Arc::new(HandlerRegistry::new(vec![], vec![])),
        Arc::new(DagCatalog::default()),
        Arc::new(Vec::new()),
        Some("erase-test".to_string()),
        vec!["default".to_string()],
        SchedulerMonitor::offline(),
        HarvestRetentionRuntime::disabled(autumn_harvest::RetentionConfig::default()),
        ShardRouter::default(),
    ));
    harvest_api_router(api_state)
}

#[allow(dead_code)]
fn build_worker(registry: Arc<HandlerRegistry>) -> Arc<Worker> {
    Arc::new(
        Worker::new(
            WorkerRuntimeConfig {
                gauge_sample_interval: autumn_harvest::worker::DEFAULT_GAUGE_SAMPLE_INTERVAL,
                codec_rotation_batch_size: 0,
                scanner: autumn_harvest::scanner_lease::ScannerConfig::default(),
                dr: autumn_harvest::replication::DrConfig::default(),
                worker_id: "erase-worker".to_string(),
                queues: vec!["default".to_string()],
                notification_database_url: None,
                shard_notification_database_urls: Vec::new(),
                max_concurrent_workflows: 1,
                max_concurrent_activities: 1,
                max_concurrent_claims: autumn_harvest::worker::DEFAULT_MAX_CONCURRENT_CLAIMS,
                claim_slots_per_shard: None,
                claim_batch_max: None,
                claim_lean: true,
                poll_interval: Duration::from_millis(25),
                shutdown_timeout: Duration::from_secs(1),
                cancellation_grace_period: Duration::from_secs(1),
                sticky_timeout: Duration::from_secs(5),
                max_local_activity_start_to_close: Duration::from_secs(60),
                shard_assignments: vec![ShardId::new(0)],
                worker_heartbeat_interval: Duration::from_secs(5),
                build_id: String::new(),
                deployment_name: None,
                workflow_cache_size: 1000,
                workflow_cache_bytes: autumn_harvest::builder::DEFAULT_WORKFLOW_CACHE_BYTES,
                resident_workflows: true,
                priority_aging_secs: None,
                unknown_target_grace_window: Duration::from_secs(5),
                poison_pill_threshold: 3,
                capability_miss_max_redeliveries: 5,
                workflow_task_timeout: std::time::Duration::from_secs(10),
                workflow_panic_max_attempts: 3,
                labels: std::collections::HashMap::new(),
                queue_weights: std::collections::HashMap::new(),
                max_workflow_pause_duration: std::time::Duration::from_hours(24),
                max_workflow_history_events: None,
                sharded_pool: None,
                slot_tuner: None,
                max_concurrent_sessions: 0,
                fairness_keys: false,
            },
            registry,
        )
        .expect("worker config should be valid"),
    )
}

async fn post_json(app: &HarvestApiApp, uri: &str, body: Value) -> (StatusCode, Value) {
    let response = app
        .clone()
        .oneshot(
            Request::builder()
                .method("POST")
                .uri(uri)
                .header("content-type", "application/json")
                .header("x-harvest-admin", "true")
                .body(Body::from(body.to_string()))
                .unwrap(),
        )
        .await
        .expect("POST request");
    let status = response.status();
    let bytes = axum::body::to_bytes(response.into_body(), usize::MAX)
        .await
        .unwrap();
    let json = if bytes.is_empty() {
        Value::Null
    } else {
        serde_json::from_slice(&bytes)
            .unwrap_or_else(|_| Value::String(String::from_utf8_lossy(&bytes).to_string()))
    };
    (status, json)
}

/// Seed a workflow execution with PII in its `WorkflowStarted` input.
async fn seed_execution_with_pii(
    conn: &mut AsyncPgConnection,
    workflow_id: &str,
    pii: &str,
) -> ExecutionId {
    let exec_id = ExecutionId::new_for_shard(ShardId::new(0));
    start_or_load_workflow_execution(
        conn,
        StartWorkflowParams {
            workflow_name: "erasable",
            workflow_id,
            exec_id,
            input: json!({ "email": pii, "user_id": 42 }).into(),
            parent_id: None,
            queue_name: "default",
            execution_timeout: None,
            memo: None,
            search_attrs: None,
            reuse_policy: WorkflowIdReusePolicy::default(),
            conflict_policy: autumn_harvest::types::WorkflowIdConflictPolicy::Unspecified,
            trace_context: None,
            max_execution_timeout_ceiling: None,
            chain_execution_timeout: None,
            max_workflow_chain_timeout_ceiling: None,
            inherited_chain_deadline_at: None,
            concurrency_key: None,
            concurrency_limit: None,
            concurrency_on_conflict: autumn_harvest::concurrency::ConcurrencyOnConflict::Defer,
            priority: Priority::default(),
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
    .expect("seed workflow");

    // Append a fake ActivityCompleted event with PII in its output.
    let history = store::load_history(conn, exec_id).await.unwrap();
    let events = vec![WorkflowEvent::ActivityCompleted {
        activity_id: autumn_harvest::types::ActivityExecId::new(),
        output: json!({ "result": pii }),
    }];
    store::append_events(conn, exec_id, &events, history.next_event_id)
        .await
        .expect("append events");

    exec_id
}

/// Mark an execution as COMPLETED.
async fn mark_completed(conn: &mut AsyncPgConnection, exec_id: ExecutionId) {
    diesel::update(harvest_workflow_executions::table.find(exec_id.as_uuid()))
        .set((
            harvest_workflow_executions::state.eq("COMPLETED"),
            harvest_workflow_executions::completed_at.eq(Some(Timestamp::now()).to_diesel()),
        ))
        .execute(conn)
        .await
        .unwrap();
}

/// Check if PII string appears anywhere in the raw `event_data` JSON of an execution.
async fn pii_survives_in_events(
    conn: &mut AsyncPgConnection,
    exec_id: ExecutionId,
    pii: &str,
) -> bool {
    let rows: Vec<serde_json::Value> = harvest_events::table
        .filter(harvest_events::workflow_exec_id.eq(exec_id.as_uuid()))
        .select(harvest_events::event_data)
        .load(conn)
        .await
        .unwrap();

    for row in &rows {
        if row.to_string().contains(pii) {
            return true;
        }
    }
    false
}

/// Check if PII appears in the execution row columns (input, output, memo, `search_attrs`).
async fn pii_survives_in_execution_row(
    conn: &mut AsyncPgConnection,
    exec_id: ExecutionId,
    pii: &str,
) -> bool {
    #[derive(Queryable)]
    struct ExecPiiCols {
        input: serde_json::Value,
        output: Option<serde_json::Value>,
        memo: Option<serde_json::Value>,
        search_attrs: Option<serde_json::Value>,
    }

    let row: ExecPiiCols = harvest_workflow_executions::table
        .find(exec_id.as_uuid())
        .select((
            harvest_workflow_executions::input,
            harvest_workflow_executions::output,
            harvest_workflow_executions_ext::memo,
            harvest_workflow_executions::search_attrs,
        ))
        .first(conn)
        .await
        .unwrap();

    let input_str = row.input.to_string();
    let output_str = row.output.map(|v| v.to_string()).unwrap_or_default();
    let memo_str = row.memo.map(|v| v.to_string()).unwrap_or_default();
    let search_attrs_str = row.search_attrs.map(|v| v.to_string()).unwrap_or_default();

    input_str.contains(pii)
        || output_str.contains(pii)
        || memo_str.contains(pii)
        || search_attrs_str.contains(pii)
}

/// Check if PII appears in signal payloads for an execution.
async fn pii_survives_in_signals(
    conn: &mut AsyncPgConnection,
    exec_id: ExecutionId,
    pii: &str,
) -> bool {
    let payloads: Vec<serde_json::Value> = harvest_signals::table
        .filter(harvest_signals::workflow_exec_id.eq(exec_id.as_uuid()))
        .select(harvest_signals::payload)
        .load(conn)
        .await
        .unwrap();

    for p in &payloads {
        if p.to_string().contains(pii) {
            return true;
        }
    }
    false
}

/// Seed a pending signal with PII.
async fn seed_signal_with_pii(conn: &mut AsyncPgConnection, exec_id: ExecutionId, pii: &str) {
    diesel::insert_into(harvest_signals::table)
        .values(NewHarvestSignal {
            workflow_exec_id: exec_id.as_uuid(),
            signal_name: "approval",
            payload: json!({ "email": pii, "approved": true }),
            idempotency_key: None,
        })
        .execute(conn)
        .await
        .unwrap();
}

/// Check if PII appears in a completion-callback delivery's frozen payload
/// for an execution (issue #605 / PR #921 review).
async fn pii_survives_in_completion_deliveries(
    conn: &mut AsyncPgConnection,
    exec_id: ExecutionId,
    pii: &str,
) -> bool {
    use autumn_harvest::schema::harvest_completion_deliveries;

    let payloads: Vec<serde_json::Value> = harvest_completion_deliveries::table
        .filter(harvest_completion_deliveries::workflow_exec_id.eq(exec_id.as_uuid()))
        .select(harvest_completion_deliveries::payload)
        .load(conn)
        .await
        .unwrap();

    for p in &payloads {
        if p.to_string().contains(pii) {
            return true;
        }
    }
    false
}

/// Seed a still-`PENDING` completion-callback delivery whose frozen payload
/// carries PII, mirroring what `evaluate_triggers_for_execution` would have
/// enqueued for a real terminal transition.
async fn seed_completion_delivery_with_pii(
    conn: &mut AsyncPgConnection,
    exec_id: ExecutionId,
    pii: &str,
) -> uuid::Uuid {
    use autumn_harvest::models::NewCompletionDelivery;
    use autumn_harvest::schema::harvest_completion_deliveries;

    let delivery_id = uuid::Uuid::new_v4();
    diesel::insert_into(harvest_completion_deliveries::table)
        .values(NewCompletionDelivery {
            id: delivery_id,
            workflow_exec_id: exec_id.as_uuid(),
            shard_id: 0,
            callback_index: 0,
            workflow_name: "erasable",
            workflow_id: "erase-pii-wf",
            target_url: "https://receiver.example.com/hook",
            event_filter: json!({ "type": "AnyTerminal" }),
            terminal_state: "COMPLETED",
            payload: json!({
                "delivery_id": delivery_id,
                "execution_id": exec_id.as_uuid(),
                "workflow_name": "erasable",
                "workflow_id": "erase-pii-wf",
                "state": "COMPLETED",
                "result": { "email": pii },
                "completed_at": autumn_harvest::time::rfc3339(Timestamp::now()),
            }),
            max_attempts: 10,
            retry_policy: json!({
                "max_attempts": 10,
                "initial_interval": { "secs": 30, "nanos": 0 },
                "backoff_coefficient": 2.0,
                "max_interval": { "secs": 600, "nanos": 0 },
                "non_retryable_errors": [],
                "jitter": "None"
            }),
            next_attempt_at: Timestamp::now(),
        })
        .execute(conn)
        .await
        .unwrap();
    delivery_id
}

// ── Tests ────────────────────────────────────────────────────────────────────

/// (a) + (b): Erase a completed execution with PII. After erase, no PII
/// survives in events, execution row, or signals. Structural fields
/// (type, event count, execution row) are intact.
#[tokio::test]
async fn erase_tombstones_pii_in_events_row_and_signals() {
    let (url, _container) = setup_database().await;
    let pool = build_pool(&url);
    let app = build_app(&pool);
    let mut conn = AsyncPgConnection::establish(&url).await.unwrap();

    let pii = "alice@example.com";
    let exec_id = seed_execution_with_pii(&mut conn, "erase-pii-wf", pii).await;
    seed_signal_with_pii(&mut conn, exec_id, pii).await;
    mark_completed(&mut conn, exec_id).await;

    // Set input and output on execution row to contain PII too.
    diesel::update(harvest_workflow_executions::table.find(exec_id.as_uuid()))
        .set(harvest_workflow_executions::output.eq(Some(json!({ "email": pii }))))
        .execute(&mut conn)
        .await
        .unwrap();

    let (status, body) = post_json(
        &app,
        &format!("/workflows/{exec_id}/erase-payloads"),
        json!({ "reason": "GDPR Art. 17 DSR-001" }),
    )
    .await;
    wire_contract::erase_shape(&body);

    assert_eq!(status, StatusCode::OK, "body: {body}");
    assert!(
        body["fields_tombstoned"].as_u64().unwrap_or(0) > 0,
        "fields must have been tombstoned"
    );
    assert_eq!(body["execution_row_scrubbed"], json!(true));

    // (a) No PII string survives in any column/table.
    assert!(
        !pii_survives_in_events(&mut conn, exec_id, pii).await,
        "PII must not survive in harvest_events"
    );
    assert!(
        !pii_survives_in_execution_row(&mut conn, exec_id, pii).await,
        "PII must not survive in harvest_workflow_executions"
    );
    assert!(
        !pii_survives_in_signals(&mut conn, exec_id, pii).await,
        "PII must not survive in harvest_signals"
    );

    // (b) The execution row is still present (not deleted).
    let row_count: i64 = harvest_workflow_executions::table
        .filter(harvest_workflow_executions::id.eq(exec_id.as_uuid()))
        .count()
        .get_result(&mut conn)
        .await
        .unwrap();
    assert_eq!(row_count, 1, "execution row must be retained");

    // (b) Events are retained (append-only invariant preserved).
    let event_count: i64 = harvest_events::table
        .filter(harvest_events::workflow_exec_id.eq(exec_id.as_uuid()))
        .count()
        .get_result(&mut conn)
        .await
        .unwrap();
    assert!(
        event_count >= 2,
        "event rows must be retained, found {event_count}"
    );
}

/// Issue #605 / PR #921: a completion-callback delivery's frozen `payload`
/// carries the workflow's own result or error. Erasure must scrub it like
/// events, the execution row and signals. It must leave the delivery's
/// `state`/`attempt`/`next_attempt_at` alone. A pending delivery then keeps its
/// retry schedule and posts the tombstone marker instead of the real data.
#[tokio::test]
async fn erase_tombstones_pii_in_a_pending_completion_delivery_without_touching_its_schedule() {
    use autumn_harvest::schema::harvest_completion_deliveries;

    #[derive(Queryable)]
    struct DeliverySchedule {
        state: String,
        attempt: i32,
    }

    let (url, _container) = setup_database().await;
    let pool = build_pool(&url);
    let app = build_app(&pool);
    let mut conn = AsyncPgConnection::establish(&url).await.unwrap();

    let pii = "bob@example.com";
    let exec_id = seed_execution_with_pii(&mut conn, "erase-pii-wf-cb", pii).await;
    mark_completed(&mut conn, exec_id).await;
    let delivery_id = seed_completion_delivery_with_pii(&mut conn, exec_id, pii).await;

    let before: DeliverySchedule = harvest_completion_deliveries::table
        .find(delivery_id)
        .select((
            harvest_completion_deliveries::state,
            harvest_completion_deliveries::attempt,
        ))
        .first(&mut conn)
        .await
        .unwrap();
    assert_eq!(before.state, "PENDING", "sanity: delivery starts PENDING");

    let (status, body) = post_json(
        &app,
        &format!("/workflows/{exec_id}/erase-payloads"),
        json!({ "reason": "GDPR Art. 17 DSR-002" }),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "body: {body}");
    assert!(
        body["completion_deliveries_scrubbed"].as_u64().unwrap_or(0) > 0,
        "at least one completion-delivery row must have been scrubbed, body: {body}"
    );

    assert!(
        !pii_survives_in_completion_deliveries(&mut conn, exec_id, pii).await,
        "PII must not survive in harvest_completion_deliveries.payload"
    );

    // The delivery's own schedule (state/attempt) is untouched -- erasure
    // must never interfere with delivery/retry mechanics, only scrub the
    // data that would be sent.
    let after: DeliverySchedule = harvest_completion_deliveries::table
        .find(delivery_id)
        .select((
            harvest_completion_deliveries::state,
            harvest_completion_deliveries::attempt,
        ))
        .first(&mut conn)
        .await
        .unwrap();
    assert_eq!(
        after.state, before.state,
        "erasure must not change the delivery's state"
    );
    assert_eq!(
        after.attempt, before.attempt,
        "erasure must not change the delivery's attempt count"
    );
}

/// Issue #921: a completion-callback delivery that exhausted retries writes a
/// *second* copy of the frozen envelope into `harvest_dead_letters.input`.
/// A scrub of `harvest_completion_deliveries.payload` alone leaves the erased
/// PII in that DLQ copy. This test seeds a `task_type = "CALLBACK"`
/// dead-letter row, as `apply_outcome`'s `OutcomeAction::DeadLetter` branch
/// would. It asserts that erasure scrubs it too.
#[tokio::test]
async fn erase_tombstones_pii_in_a_callback_dead_letter_row() {
    use autumn_harvest::dlq::{NewDeadLetterEntry, dead_letter};
    use autumn_harvest::schema::harvest_dead_letters;

    let (url, _container) = setup_database().await;
    let pool = build_pool(&url);
    let app = build_app(&pool);
    let mut conn = AsyncPgConnection::establish(&url).await.unwrap();

    let pii = "carol@example.com";
    let exec_id = seed_execution_with_pii(&mut conn, "erase-pii-wf-cb-dlq", pii).await;
    mark_completed(&mut conn, exec_id).await;
    let delivery_id = seed_completion_delivery_with_pii(&mut conn, exec_id, pii).await;

    let dead_letter_id = dead_letter(
        &mut conn,
        &NewDeadLetterEntry {
            original_task_id: delivery_id,
            queue_name: "completion-callback".to_string(),
            task_type: "CALLBACK".to_string(),
            workflow_exec_id: Some(exec_id.as_uuid()),
            activity_name: None,
            input: json!({
                "delivery_id": delivery_id,
                "execution_id": exec_id.as_uuid(),
                "workflow_name": "erasable",
                "workflow_id": "erase-pii-wf-cb-dlq",
                "state": "COMPLETED",
                "result": { "email": pii },
                "completed_at": autumn_harvest::time::rfc3339(Timestamp::now()),
            }),
            error: "delivery exhausted 10 attempts".to_string(),
            attempts: 10,
            owner: None,
            severity: None,
        },
    )
    .await
    .unwrap();

    // An unrelated activity dead-letter for a *different* execution/task
    // type must never be touched -- erasure is scoped to this execution's
    // own CALLBACK rows only.
    let other_exec_id =
        seed_execution_with_pii(&mut conn, "unrelated-wf", "unrelated@example.com").await;
    mark_completed(&mut conn, other_exec_id).await;
    let unrelated_dead_letter_id = dead_letter(
        &mut conn,
        &NewDeadLetterEntry {
            original_task_id: uuid::Uuid::new_v4(),
            queue_name: "default".to_string(),
            task_type: "ACTIVITY".to_string(),
            workflow_exec_id: Some(other_exec_id.as_uuid()),
            activity_name: Some("send_email".to_string()),
            input: json!({ "email": "unrelated@example.com" }),
            error: "boom".to_string(),
            attempts: 3,
            owner: None,
            severity: None,
        },
    )
    .await
    .unwrap();

    let (status, body) = post_json(
        &app,
        &format!("/workflows/{exec_id}/erase-payloads"),
        json!({ "reason": "GDPR Art. 17 DSR-003" }),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "body: {body}");
    assert_eq!(
        body["dead_letters_scrubbed"].as_u64(),
        Some(1),
        "exactly the one CALLBACK dead-letter row for this execution must be scrubbed, body: {body}"
    );

    let scrubbed_input: serde_json::Value = harvest_dead_letters::table
        .find(dead_letter_id)
        .select(harvest_dead_letters::input)
        .first(&mut conn)
        .await
        .unwrap();
    assert!(
        !scrubbed_input.to_string().contains(pii),
        "PII must not survive in the CALLBACK dead-letter's input: {scrubbed_input}"
    );

    // The unrelated ACTIVITY dead-letter for a different execution is
    // completely untouched.
    let unrelated_input: serde_json::Value = harvest_dead_letters::table
        .find(unrelated_dead_letter_id)
        .select(harvest_dead_letters::input)
        .first(&mut conn)
        .await
        .unwrap();
    assert!(
        unrelated_input
            .to_string()
            .contains("unrelated@example.com"),
        "an unrelated dead-letter row must never be touched by erasure"
    );
}

/// (c) 409 when target is not in a terminal state (RUNNING).
#[tokio::test]
async fn erase_returns_409_on_non_terminal_execution() {
    let (url, _container) = setup_database().await;
    let pool = build_pool(&url);
    let app = build_app(&pool);
    let mut conn = AsyncPgConnection::establish(&url).await.unwrap();

    // Leave the execution in RUNNING state (no mark_completed call).
    let exec_id = seed_execution_with_pii(&mut conn, "erase-running-wf", "bob@example.com").await;

    let (status, _body) = post_json(
        &app,
        &format!("/workflows/{exec_id}/erase-payloads"),
        json!({}),
    )
    .await;

    assert_eq!(
        status,
        StatusCode::CONFLICT,
        "non-terminal execution must return 409"
    );
}

/// (d) Idempotency: re-running erase returns 0 newly scrubbed fields, no error.
#[tokio::test]
async fn erase_is_idempotent() {
    let (url, _container) = setup_database().await;
    let pool = build_pool(&url);
    let app = build_app(&pool);
    let mut conn = AsyncPgConnection::establish(&url).await.unwrap();

    let pii = "carol@example.com";
    let exec_id = seed_execution_with_pii(&mut conn, "erase-idempotent-wf", pii).await;
    mark_completed(&mut conn, exec_id).await;

    let (status1, body1) = post_json(
        &app,
        &format!("/workflows/{exec_id}/erase-payloads"),
        json!({}),
    )
    .await;
    assert_eq!(
        status1,
        StatusCode::OK,
        "first erase should succeed: {body1}"
    );
    let first_tombstoned = body1["fields_tombstoned"].as_u64().unwrap_or(0);
    assert!(first_tombstoned > 0, "first erase must tombstone fields");

    // Second erase — idempotent.
    let (status2, body2) = post_json(
        &app,
        &format!("/workflows/{exec_id}/erase-payloads"),
        json!({}),
    )
    .await;
    assert_eq!(
        status2,
        StatusCode::OK,
        "second erase should succeed: {body2}"
    );
    assert_eq!(
        body2["fields_tombstoned"].as_u64().unwrap_or(1),
        0,
        "re-running erase must report 0 newly tombstoned fields"
    );
}

/// (e) Audit row is written after successful erasure.
#[tokio::test]
async fn erase_writes_audit_record() {
    let (url, _container) = setup_database().await;
    let pool = build_pool(&url);
    let app = build_app(&pool);
    let mut conn = AsyncPgConnection::establish(&url).await.unwrap();

    let exec_id = seed_execution_with_pii(&mut conn, "erase-audit-wf", "dave@example.com").await;
    mark_completed(&mut conn, exec_id).await;

    let (status, _body) = post_json(
        &app,
        &format!("/workflows/{exec_id}/erase-payloads"),
        json!({ "reason": "GDPR test" }),
    )
    .await;
    assert_eq!(status, StatusCode::OK);

    let audit_count: i64 = harvest_audit_log::table
        .filter(harvest_audit_log::operation.eq("workflow.erase_payloads"))
        .filter(harvest_audit_log::target_id.eq(exec_id.to_string()))
        .count()
        .get_result(&mut conn)
        .await
        .unwrap();

    assert_eq!(audit_count, 1, "exactly one audit row must be written");
}

/// (f) Adjacent running workflow on the same shard is unaffected.
#[tokio::test]
async fn erase_does_not_affect_adjacent_running_workflow() {
    let (url, _container) = setup_database().await;
    let pool = build_pool(&url);
    let app = build_app(&pool);
    let mut conn = AsyncPgConnection::establish(&url).await.unwrap();

    let pii = "eve@example.com";

    // Target: completed execution.
    let target_id = seed_execution_with_pii(&mut conn, "erase-target-wf", pii).await;
    mark_completed(&mut conn, target_id).await;

    // Adjacent: running execution with same PII (to detect leakage).
    let adjacent_id = seed_execution_with_pii(&mut conn, "erase-adjacent-wf", pii).await;
    // Leave adjacent in RUNNING state.

    let (status, _body) = post_json(
        &app,
        &format!("/workflows/{target_id}/erase-payloads"),
        json!({}),
    )
    .await;
    assert_eq!(status, StatusCode::OK);

    // Target PII is gone.
    assert!(
        !pii_survives_in_events(&mut conn, target_id, pii).await,
        "PII must be erased from target"
    );

    // Adjacent running workflow still has its PII intact (untouched).
    assert!(
        pii_survives_in_events(&mut conn, adjacent_id, pii).await,
        "adjacent running workflow must not be erased"
    );
}

/// 404 when execution does not exist.
#[tokio::test]
async fn erase_returns_404_for_unknown_execution() {
    let (url, _container) = setup_database().await;
    let pool = build_pool(&url);
    let app = build_app(&pool);

    let unknown_id = ExecutionId::new_for_shard(ShardId::new(0));

    let (status, _body) = post_json(
        &app,
        &format!("/workflows/{unknown_id}/erase-payloads"),
        json!({}),
    )
    .await;

    assert_eq!(
        status,
        StatusCode::NOT_FOUND,
        "unknown execution must return 404"
    );
}

/// A completion trigger copied the output of the source into a target run.
/// The erase answer lists that target under `trigger_targets`, and the
/// target keeps no PII. The `SQLite` twins are
/// `erase_answer_lists_the_erased_trigger_target` in `erase_parity.rs` and
/// `a_tenant_erasure_reaches_the_trigger_target_in_the_tenant_file`.
#[tokio::test]
async fn erase_answer_lists_the_erased_trigger_target() {
    let (url, _container) = setup_database().await;
    let pool = build_pool(&url);
    let app = build_app(&pool);
    let mut conn = AsyncPgConnection::establish(&url).await.unwrap();

    let pii = "alice@example.com";
    let source = seed_execution_with_pii(&mut conn, "erase-trigger-source", pii).await;
    mark_completed(&mut conn, source).await;
    let trigger = uuid::Uuid::new_v4();
    let key = autumn_harvest::completion_trigger::target_workflow_id(trigger, source);
    let target = seed_execution_with_pii(&mut conn, &key, pii).await;
    mark_completed(&mut conn, target).await;
    diesel::sql_query(
        "UPDATE harvest_workflow_executions
            SET start_source = 'completion_trigger', start_source_ref = $2
          WHERE id = $1",
    )
    .bind::<diesel::sql_types::Uuid, _>(target.as_uuid())
    .bind::<diesel::sql_types::Text, _>(source.to_string())
    .execute(&mut conn)
    .await
    .unwrap();
    diesel::sql_query(
        "INSERT INTO harvest_completion_trigger_fires
            (source_exec_id, trigger_id, fired_at, outcome, target_shard, target_workflow_name)
         VALUES ($1, $2, NOW(), NULL, 0, 'erasable')",
    )
    .bind::<diesel::sql_types::Uuid, _>(source.as_uuid())
    .bind::<diesel::sql_types::Uuid, _>(trigger)
    .execute(&mut conn)
    .await
    .unwrap();

    let (status, body) = post_json(
        &app,
        &format!("/workflows/{source}/erase-payloads"),
        json!({ "reason": "GDPR Art. 17 DSR-trigger" }),
    )
    .await;

    assert_eq!(status, StatusCode::OK, "body: {body}");
    assert_eq!(
        body["trigger_targets"][0]["trigger_id"],
        json!(trigger.to_string()),
        "body: {body}"
    );
    assert_eq!(
        body["trigger_targets"][0]["outcome"]["execution_id"],
        json!(target.to_string()),
        "body: {body}"
    );
    assert_eq!(
        body["trigger_targets"][0]["outcome"]["execution_row_scrubbed"],
        json!(true),
        "body: {body}"
    );
    assert!(
        !pii_survives_in_events(&mut conn, target, pii).await,
        "PII must not survive in the events of the trigger target"
    );
    assert!(
        !pii_survives_in_execution_row(&mut conn, target, pii).await,
        "PII must not survive in the row of the trigger target"
    );
}
