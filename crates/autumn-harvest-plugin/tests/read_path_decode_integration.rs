//! Integration tests for operator read-path decoding of codec-encrypted
//! payloads (issue #608).
//!
//! Tests run against a real Postgres instance (testcontainers). They exercise
//! the management-API read surfaces end-to-end: `/result`, history export
//! (single + batch), describe, `/history`, `/stack`, `/dead-letters`, and the
//! SSE event stream.
//!
//! **Seeding note:** most tests synthesize envelope-bearing rows directly. An
//! envelope is just a JSON object. That simulates a foreign write path the
//! read-path decoder must serve.
//! `engine_written_column_envelopes_decode_on_operator_reads` instead lets
//! the engine write AES-256-GCM envelopes into the codec columns (issue
//! #1979).
//!
//! **Sandbox note:** with `HARVEST_TEST_DATABASE_URL` set, each test creates
//! and migrates a fresh database on that server, so it runs without Docker.
//! Otherwise it uses testcontainers Postgres 16, as CI does.

#![allow(clippy::too_many_lines)]

use autumn_harvest::schema::harvest_workflow_executions_ext;
use jiff_diesel::ToDiesel;
use std::sync::Arc;

use autumn_harvest::models::NewHarvestEvent;
use autumn_harvest::payload_codec::{
    CodecError, PayloadCodec, PayloadCodecs, UNDECODABLE_MARKER_KEY,
    UNDECODABLE_REASON_UNKNOWN_CODEC,
};
use autumn_harvest::scheduler::{DagCatalog, SchedulerMonitor};
use autumn_harvest::schema::{
    harvest_audit_log, harvest_events, harvest_task_queue, harvest_workflow_executions,
};
use autumn_harvest::shard::ShardRouter;
use autumn_harvest::store;
use autumn_harvest::types::{ActivityExecId, ExecutionId, Priority, ShardId};
use autumn_harvest::worker::{DbPool, HandlerRegistry};
use autumn_harvest::{
    StartWorkflowParams, WorkflowEvent, WorkflowIdReusePolicy, start_or_load_workflow_execution,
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
use diesel_async::{AsyncConnection, AsyncPgConnection, RunQueryDsl, SimpleAsyncConnection};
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

// ── Test codec + envelope fixtures ───────────────────────────────────────────

/// Byte-reversal "encryption" — mirrors `payload_codec.rs`'s own test codec.
#[derive(Debug)]
struct ReverseCodec;

impl PayloadCodec for ReverseCodec {
    fn codec_id(&self) -> &'static str {
        "reverse"
    }
    fn encode(&self, raw: &[u8]) -> Result<Vec<u8>, CodecError> {
        let mut v = raw.to_vec();
        v.reverse();
        Ok(v)
    }
    fn decode(&self, encoded: &[u8]) -> Result<Vec<u8>, CodecError> {
        let mut v = encoded.to_vec();
        v.reverse();
        Ok(v)
    }
}

fn reverse_codecs() -> PayloadCodecs {
    let mut codecs = PayloadCodecs::default();
    codecs.set_default(Arc::new(ReverseCodec));
    codecs
}

/// Builds a well-formed `reverse` codec envelope for `plain` by round-tripping
/// through the public `encode_event` (no base64 dependency needed here).
fn envelope_for(plain: &Value) -> Value {
    let event = WorkflowEvent::WorkflowCompleted {
        output: plain.clone(),
    };
    let encoded = reverse_codecs().encode_event(&event).expect("encode event");
    let envelope = encoded["data"]["output"].clone();
    assert_eq!(
        envelope["_harvest_codec_envelope"], 1,
        "fixture sanity: envelope_for must produce a codec envelope"
    );
    envelope
}

/// A serialized envelope for TEXT `error` columns.
fn stringified_envelope(plain: &Value) -> String {
    serde_json::to_string(&envelope_for(plain)).expect("serialize envelope")
}

/// An envelope naming a codec that is not registered — the graceful-degrade
/// marker case.
fn unknown_codec_envelope() -> Value {
    json!({
        "_harvest_codec_envelope": 1,
        "codec_id": "kms-rotated-away",
        "data": "e30=",
    })
}

// ── Harness ──────────────────────────────────────────────────────────────────

/// Provision a migrated database. `HARVEST_TEST_DATABASE_URL` names a
/// server for a fresh database. Without it, the suite starts a container.
async fn setup_database() -> (String, Option<ContainerAsync<Postgres>>) {
    if let Ok(admin_url) = std::env::var("HARVEST_TEST_DATABASE_URL") {
        let db_name = format!("harvest_decode_{}", uuid::Uuid::new_v4().simple());
        let mut admin = AsyncPgConnection::establish(&admin_url)
            .await
            .expect("connect admin");
        diesel::sql_query(format!("CREATE DATABASE \"{db_name}\""))
            .execute(&mut admin)
            .await
            .expect("create test database");
        let (before, _) = admin_url
            .rsplit_once('/')
            .expect("url has a database segment");
        let url = format!("{before}/{db_name}");
        let mut conn = AsyncPgConnection::establish(&url)
            .await
            .expect("connect test db");
        conn.batch_execute(&autumn_harvest::test_init_sql())
            .await
            .expect("run migrations");
        return (url, None);
    }
    let container = Postgres::default()
        .with_init_sql(init_sql())
        .with_tag("16")
        .start()
        .await
        .expect("postgres container should start");
    let host = container.get_host().await.unwrap();
    let port = container.get_host_port_ipv4(5432).await.unwrap();
    let url = format!("postgres://postgres:postgres@{host}:{port}/postgres");
    (url, Some(container))
}

fn build_pool(url: &str) -> DbPool {
    let manager = AsyncDieselConnectionManager::<AsyncPgConnection>::new(url);
    deadpool::managed::Pool::builder(manager)
        .max_size(8)
        .build()
        .expect("pool should build")
}

struct AppConfig<'a> {
    /// `true` ⇒ every request is treated as harvest-admin
    /// (`set_admin_auth_boundary(true)`); `false` ⇒ requests carry no session
    /// and are non-admin.
    admin: bool,
    /// Register the `ReverseCodec` registry on the api state.
    codecs: bool,
    /// Enable the issue-#608 opt-in.
    decode_on_read: bool,
    /// Notification URL for the SSE stream (usually `None`).
    notification_url: Option<&'a str>,
}

fn build_app_with(pool: &DbPool, config: &AppConfig<'_>) -> HarvestApiApp {
    harvest_api_router(api_state_with(pool, config))
}

/// The API state of [`build_app_with`], so a test can change it first.
fn api_state_with(pool: &DbPool, config: &AppConfig<'_>) -> HarvestApiState {
    let api_state = HarvestApiState::new();
    if config.admin {
        api_state.set_admin_auth_boundary(true);
    }
    if config.codecs {
        // Mirror the codec registry into the api state, the way plugin.rs
        // mirrors the SSRF policy (issue #608).
        api_state.set_payload_codecs(reverse_codecs());
    }
    if config.decode_on_read {
        // The deployment-level opt-in flag (issue #608).
        api_state.set_decode_payloads_on_read(true);
    }
    if let Some(url) = config.notification_url {
        api_state.set_workflow_result_notification_database_url(url);
    }
    api_state.install_storage_pool(HarvestDbPool::from(pool.clone()));
    api_state.install(HarvestApiRuntime::new(
        Arc::new(HandlerRegistry::new(vec![], vec![])),
        Arc::new(DagCatalog::default()),
        Arc::new(Vec::new()),
        Some("decode-test".to_string()),
        vec!["default".to_string()],
        SchedulerMonitor::offline(),
        HarvestRetentionRuntime::disabled(autumn_harvest::RetentionConfig::default()),
        ShardRouter::default(),
    ));
    api_state
}

/// The full decode-enabled admin app.
fn build_decode_app(pool: &DbPool) -> HarvestApiApp {
    build_app_with(
        pool,
        &AppConfig {
            admin: true,
            codecs: true,
            decode_on_read: true,
            notification_url: None,
        },
    )
}

/// Baseline: exactly today's app — the decode API surface is never invoked.
fn build_plain_app(pool: &DbPool) -> HarvestApiApp {
    build_app_with(
        pool,
        &AppConfig {
            admin: true,
            codecs: false,
            decode_on_read: false,
            notification_url: None,
        },
    )
}

/// Codecs registered but the opt-in never set — must behave byte-identically
/// to the plain app.
fn build_flag_off_app(pool: &DbPool) -> HarvestApiApp {
    build_app_with(
        pool,
        &AppConfig {
            admin: true,
            codecs: true,
            decode_on_read: false,
            notification_url: None,
        },
    )
}

/// Flag on + codecs registered, but requests are NOT admin.
fn build_non_admin_decode_app(pool: &DbPool) -> HarvestApiApp {
    build_app_with(
        pool,
        &AppConfig {
            admin: false,
            codecs: true,
            decode_on_read: true,
            notification_url: None,
        },
    )
}

async fn get_raw(app: &HarvestApiApp, uri: &str) -> (StatusCode, Vec<u8>) {
    let response = app
        .clone()
        .oneshot(
            Request::builder()
                .method("GET")
                .uri(uri)
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .expect("GET request");
    let status = response.status();
    let bytes = axum::body::to_bytes(response.into_body(), usize::MAX)
        .await
        .unwrap();
    (status, bytes.to_vec())
}

async fn get_json(app: &HarvestApiApp, uri: &str) -> (StatusCode, Value) {
    let (status, bytes) = get_raw(app, uri).await;
    let json = if bytes.is_empty() {
        Value::Null
    } else {
        serde_json::from_slice(&bytes)
            .unwrap_or_else(|_| Value::String(String::from_utf8_lossy(&bytes).to_string()))
    };
    (status, json)
}

// ── Seeding helpers ──────────────────────────────────────────────────────────

/// Undo the identity codec's collision-escape nesting (issue #1253). This
/// restores the `WorkflowStarted` event's `input` and the execution row's
/// `input` (issue #1979) to `encoded_input` exactly as given.
///
/// `seed_running` starts the workflow through `start_or_load_workflow_execution`,
/// the real engine path. It always encodes the `WorkflowStarted` event
/// through identity codecs. Suppose a caller hands `seed_running` an
/// already-envelope-shaped `input`, to simulate a foreign codec-encrypting
/// write (as `describe_and_history_pages_emit_decoded_payloads` does). The
/// escape guard then sees a collision and wraps it a second time. That is
/// correct for a real caller, whose plaintext coincidentally looks like an
/// envelope. Here it is a test artifact: this fixture wants the SINGLE
/// codec-encoded shape a real deployment stores, not identity's defensive
/// double wrap. This patches the stored event back to that shape.
async fn reset_workflow_started_input(
    conn: &mut AsyncPgConnection,
    exec_id: ExecutionId,
    encoded_input: Value,
) {
    let mut event_data: Value = harvest_events::table
        .filter(harvest_events::workflow_exec_id.eq(exec_id.as_uuid()))
        .filter(harvest_events::event_id.eq(0))
        .select(harvest_events::event_data)
        .first(conn)
        .await
        .expect("load WorkflowStarted row");
    event_data["data"]["input"] = encoded_input.clone();
    // The start path escapes an envelope-shaped input in the execution row
    // too (issue #1979), so restore the row's raw form as well.
    diesel::update(harvest_workflow_executions::table.find(exec_id.as_uuid()))
        .set(harvest_workflow_executions::input.eq(encoded_input))
        .execute(conn)
        .await
        .expect("restore the execution input");
    autumn_harvest::append_only::with_guard_off(conn, async |c| {
        diesel::update(
            harvest_events::table
                .filter(harvest_events::workflow_exec_id.eq(exec_id.as_uuid()))
                .filter(harvest_events::event_id.eq(0)),
        )
        .set(harvest_events::event_data.eq(event_data))
        .execute(c)
        .await
    })
    .await
    .expect("restore WorkflowStarted input");
}

async fn seed_running(
    conn: &mut AsyncPgConnection,
    workflow_id: &str,
    input: Value,
) -> ExecutionId {
    let exec_id = ExecutionId::new_for_shard(ShardId::new(0));
    start_or_load_workflow_execution(
        conn,
        StartWorkflowParams {
            workflow_name: "decode-wf",
            workflow_id,
            exec_id,
            input: input.into(),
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
    exec_id
}

async fn mark_completed(conn: &mut AsyncPgConnection, exec_id: ExecutionId, output: Value) {
    diesel::update(harvest_workflow_executions::table.find(exec_id.as_uuid()))
        .set((
            harvest_workflow_executions::state.eq("COMPLETED"),
            harvest_workflow_executions::completed_at.eq(Some(Timestamp::now()).to_diesel()),
            harvest_workflow_executions::output.eq(Some(output)),
        ))
        .execute(conn)
        .await
        .unwrap();
}

async fn mark_failed(conn: &mut AsyncPgConnection, exec_id: ExecutionId, error: &str) {
    diesel::update(harvest_workflow_executions::table.find(exec_id.as_uuid()))
        .set((
            harvest_workflow_executions::state.eq("FAILED"),
            harvest_workflow_executions::completed_at.eq(Some(Timestamp::now()).to_diesel()),
            harvest_workflow_executions::error.eq(Some(error.to_string())),
        ))
        .execute(conn)
        .await
        .unwrap();
}

async fn append_events(
    conn: &mut AsyncPgConnection,
    exec_id: ExecutionId,
    events: &[WorkflowEvent],
) {
    // Raw load: the seeded history may already carry non-identity envelopes,
    // which the strict identity-only `load_history` would refuse to load.
    let history = store::load_history_undecoded(conn, exec_id).await.unwrap();
    // Raw insert, not `store::append_events`: these fixtures hand-build an
    // already-enveloped payload field (`envelope_for` et al.) to reproduce a
    // codec deployment's on-disk shape (module doc above). `append_events`
    // runs every field through the identity codec's `encode_payload`. That
    // now escapes anything already shaped like an envelope, by nesting it
    // (issue #1253). A second pass here would corrupt the fixture's
    // hand-built shape instead of storing it verbatim.
    let rows: Vec<NewHarvestEvent> = events
        .iter()
        .enumerate()
        .map(|(i, event)| {
            #[allow(clippy::cast_possible_truncation, clippy::cast_possible_wrap)]
            let event_id = history.next_event_id + i as i32;
            NewHarvestEvent {
                workflow_exec_id: exec_id.as_uuid(),
                event_id,
                event_type: event.type_name(),
                event_data: serde_json::to_value(event).expect("serialize seed event"),
            }
        })
        .collect();
    diesel::insert_into(harvest_events::table)
        .values(&rows)
        .execute(conn)
        .await
        .expect("insert seed events");
}

/// Seeds a pending activity task-queue row (the row backing the `/stack`
/// pending-activities panel) for `exec_id`, optionally with a stored
/// heartbeat checkpoint payload. Returns the recorded activity id.
async fn seed_pending_activity(
    conn: &mut AsyncPgConnection,
    exec_id: ExecutionId,
    input: Value,
    heartbeat_details: Option<Value>,
) -> ActivityExecId {
    let activity_id = ActivityExecId::new();
    let mut params = autumn_harvest::queue::EnqueueParams::new(
        "default",
        autumn_harvest::queue::TaskType::Activity,
        input,
    );
    params.workflow_exec_id = Some(exec_id.as_uuid());
    params.activity_name = Some("charge_card".to_string());
    params.activity_id = Some(activity_id.as_uuid());
    autumn_harvest::queue::enqueue(conn, &params)
        .await
        .expect("seed pending activity task");
    if let Some(checkpoint) = heartbeat_details {
        diesel::update(
            harvest_task_queue::table
                .filter(harvest_task_queue::workflow_exec_id.eq(Some(exec_id.as_uuid())))
                .filter(harvest_task_queue::activity_id.eq(Some(activity_id.as_uuid()))),
        )
        .set((
            harvest_task_queue::heartbeat_details.eq(Some(checkpoint)),
            harvest_task_queue::last_heartbeat_at.eq(Some(Timestamp::now()).to_diesel()),
        ))
        .execute(conn)
        .await
        .expect("seed heartbeat checkpoint");
    }
    activity_id
}

/// Seed a pending activity in the real BACKING-OFF state (issue #773). The
/// `PENDING` task-queue row has the last retryable failure in `error`, a bumped
/// `attempt` and a future `scheduled_at`. That is what
/// `queue::requeue_for_retry` writes. A retryable regular failure appends NO
/// `ActivityFailed` event, so the stack handler reads `last_failure` from this
/// column. `error` is written verbatim; pass an envelope to exercise the #608
/// decode path.
async fn seed_backing_off_activity(
    conn: &mut AsyncPgConnection,
    exec_id: ExecutionId,
    input: Value,
    error: &str,
    attempt: i32,
) -> ActivityExecId {
    let activity_id = seed_pending_activity(conn, exec_id, input, None).await;
    diesel::update(
        harvest_task_queue::table
            .filter(harvest_task_queue::workflow_exec_id.eq(Some(exec_id.as_uuid())))
            .filter(harvest_task_queue::activity_id.eq(Some(activity_id.as_uuid()))),
    )
    .set((
        harvest_task_queue::state.eq("PENDING"),
        harvest_task_queue::error.eq(Some(error.to_string())),
        harvest_task_queue::attempt.eq(attempt),
        harvest_task_queue::scheduled_at
            .eq((Timestamp::now() + jiff::SignedDuration::from_secs(30)).to_diesel()),
    ))
    .execute(conn)
    .await
    .expect("seed backing-off task error/attempt/scheduled_at");
    activity_id
}

/// Audit rows for `OP_PAYLOAD_DECODE_READ`, as `(target_id, route_or_command,
/// error_summary)` triples, oldest first.
async fn decode_audit_rows(
    conn: &mut AsyncPgConnection,
) -> Vec<(Option<String>, String, Option<String>)> {
    harvest_audit_log::table
        .filter(harvest_audit_log::operation.eq(autumn_harvest::audit::OP_PAYLOAD_DECODE_READ))
        .order(harvest_audit_log::occurred_at.asc())
        .select((
            harvest_audit_log::target_id,
            harvest_audit_log::route_or_command,
            harvest_audit_log::error_summary,
        ))
        .load(conn)
        .await
        .expect("query audit rows")
}

// ── Tests ────────────────────────────────────────────────────────────────────

/// AC1: with the flag off, responses are byte-for-byte identical to today,
/// even with a codec registry on the api state. Callers see the stored
/// ciphertext.
#[tokio::test]
async fn responses_byte_identical_when_flag_off() {
    let (url, _container) = setup_database().await;
    let pool = build_pool(&url);
    let mut conn = AsyncPgConnection::establish(&url).await.unwrap();

    let exec_id = seed_running(&mut conn, "flag-off", json!({"plain": true})).await;
    append_events(
        &mut conn,
        exec_id,
        &[WorkflowEvent::WorkflowCompleted {
            output: envelope_for(&json!({"pii": "pii-alpha"})),
        }],
    )
    .await;
    mark_completed(
        &mut conn,
        exec_id,
        envelope_for(&json!({"pii": "pii-alpha"})),
    )
    .await;

    let baseline = build_plain_app(&pool);
    let flag_off = build_flag_off_app(&pool);

    for uri in [
        format!("/workflows/{exec_id}"),
        format!("/workflows/{exec_id}/result"),
        format!("/workflows/{exec_id}/history"),
    ] {
        let (base_status, base_body) = get_raw(&baseline, &uri).await;
        let (off_status, off_body) = get_raw(&flag_off, &uri).await;
        assert_eq!(base_status, off_status, "status must match for {uri}");
        assert_eq!(
            base_body, off_body,
            "flag-off body must be byte-identical to baseline for {uri}"
        );
        let body = String::from_utf8_lossy(&base_body);
        assert!(
            body.contains("_harvest_codec_envelope"),
            "ciphertext must be visible with the flag off for {uri}: {body}"
        );
        assert!(
            !body.contains("pii-alpha"),
            "plaintext must NOT appear with the flag off for {uri}: {body}"
        );
    }

    // /stack is the one surface whose response schema changed (the new
    // optional PendingActivity.input field). With the flag off, the field must
    // be omitted entirely. The JSON then stays byte-identical to a pre-#608
    // build.
    let stack_exec = seed_running(&mut conn, "flag-off-stack", json!({})).await;
    seed_pending_activity(
        &mut conn,
        stack_exec,
        envelope_for(&json!({"card": "pii-alpha"})),
        None,
    )
    .await;
    let stack_uri = format!("/workflows/{stack_exec}/stack");
    let (base_status, base_body) = get_raw(&baseline, &stack_uri).await;
    let (off_status, off_body) = get_raw(&flag_off, &stack_uri).await;
    assert_eq!(base_status, StatusCode::OK);
    assert_eq!(base_status, off_status, "status must match for {stack_uri}");
    assert_eq!(
        base_body, off_body,
        "flag-off stack body must be byte-identical to baseline"
    );
    let stack_body = String::from_utf8_lossy(&base_body);
    assert!(
        stack_body.contains("pending_activities"),
        "fixture sanity: the seeded pending activity must appear: {stack_body}"
    );
    assert!(
        stack_body.contains("charge_card"),
        "fixture sanity: the seeded pending activity row must render: {stack_body}"
    );
    assert!(
        !stack_body.contains("\"input\""),
        "flag-off stack JSON must omit the input key entirely: {stack_body}"
    );
    assert!(
        !stack_body.contains("pii-alpha") && !stack_body.contains("_harvest_codec_envelope"),
        "flag-off stack must surface neither plaintext nor ciphertext input: {stack_body}"
    );
}

/// AC2: `GET /workflows/{id}/result` returns the decoded output and error
/// when decoding is enabled (zero-wait snapshot path).
#[tokio::test]
async fn result_endpoint_returns_decoded_output_and_error_when_enabled() {
    let (url, _container) = setup_database().await;
    let pool = build_pool(&url);
    let app = build_decode_app(&pool);
    let mut conn = AsyncPgConnection::establish(&url).await.unwrap();

    let completed = seed_running(&mut conn, "decoded-result-ok", json!({})).await;
    mark_completed(
        &mut conn,
        completed,
        envelope_for(&json!({"answer": 42, "pii": "pii-alpha"})),
    )
    .await;

    let (status, body) = get_json(&app, &format!("/workflows/{completed}/result")).await;
    assert_eq!(status, StatusCode::OK, "body: {body}");
    assert_eq!(body["state"], "completed");
    assert_eq!(
        body["output"]["answer"], 42,
        "output must be decoded: {body}"
    );
    assert!(
        !serde_json::to_string(&body)
            .unwrap()
            .contains("_harvest_codec_envelope"),
        "no envelope may leak: {body}"
    );

    // TEXT error column: a stringified envelope decodes to the plain error.
    let failed = seed_running(&mut conn, "decoded-result-err", json!({})).await;
    mark_failed(&mut conn, failed, &stringified_envelope(&json!("boom"))).await;

    let (status, body) = get_json(&app, &format!("/workflows/{failed}/result")).await;
    assert_eq!(status, StatusCode::OK, "body: {body}");
    assert_eq!(body["state"], "failed");
    assert_eq!(
        body["error"], "boom",
        "TEXT error column must be decoded via decode_error_string_lossy: {body}"
    );
}

/// AC2 (long-poll): `GET /workflows/{id}/result?wait=…` routes through the
/// same decode + audit helper as the zero-wait snapshot. An already-terminal
/// execution returns immediately, so no real waiting happens.
#[tokio::test]
async fn result_long_poll_wait_returns_decoded_output_and_audits_once() {
    let (url, _container) = setup_database().await;
    let pool = build_pool(&url);
    // The long-poll path requires the LISTEN/NOTIFY handle client.
    let app = build_app_with(
        &pool,
        &AppConfig {
            admin: true,
            codecs: true,
            decode_on_read: true,
            notification_url: Some(&url),
        },
    );
    let mut conn = AsyncPgConnection::establish(&url).await.unwrap();

    let exec_id = seed_running(&mut conn, "decoded-result-wait", json!({})).await;
    mark_completed(
        &mut conn,
        exec_id,
        envelope_for(&json!({"answer": 42, "pii": "pii-alpha"})),
    )
    .await;

    let (status, body) = get_json(&app, &format!("/workflows/{exec_id}/result?wait=5")).await;
    assert_eq!(status, StatusCode::OK, "body: {body}");
    assert_eq!(body["state"], "completed");
    assert_eq!(
        body["output"]["pii"], "pii-alpha",
        "long-poll output must be decoded: {body}"
    );
    assert!(
        !serde_json::to_string(&body)
            .unwrap()
            .contains("_harvest_codec_envelope"),
        "no envelope may leak on the long-poll path: {body}"
    );

    let audit = decode_audit_rows(&mut conn).await;
    assert_eq!(
        audit.len(),
        1,
        "exactly one payload.decode_read row for the long-poll read: {audit:?}"
    );
    assert_eq!(audit[0].0.as_deref(), Some(exec_id.to_string().as_str()));
    assert_eq!(audit[0].1, "GET /workflows/{id}/result");
}

/// AC3: the single-execution history export decodes each event payload under
/// `payload_policy=full`.
#[tokio::test]
async fn history_export_decodes_each_event_under_full_policy() {
    let (url, _container) = setup_database().await;
    let pool = build_pool(&url);
    let app = build_decode_app(&pool);
    let mut conn = AsyncPgConnection::establish(&url).await.unwrap();

    let exec_id = seed_running(&mut conn, "export-full", json!({})).await;
    append_events(
        &mut conn,
        exec_id,
        &[
            WorkflowEvent::ActivityScheduled {
                activity_id: ActivityExecId::new(),
                name: "charge_card".to_string(),
                input: envelope_for(&json!({"card": "pii-alpha"})),
                queue: "default".to_string(),
                result_cap: None,
            },
            WorkflowEvent::WorkflowCompleted {
                output: envelope_for(&json!({"receipt": "pii-beta"})),
            },
        ],
    )
    .await;
    mark_completed(&mut conn, exec_id, json!(null)).await;

    let (status, bytes) = get_raw(
        &app,
        &format!("/workflows/{exec_id}/history/export?payload_policy=full"),
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    let body = String::from_utf8_lossy(&bytes);
    assert!(
        body.contains("pii-alpha") && body.contains("pii-beta"),
        "every event payload must be decoded in the export: {body}"
    );
    assert!(
        !body.contains("_harvest_codec_envelope"),
        "no envelope may remain in a full export: {body}"
    );
}

/// Redacted exports never decode: decoding only to redact would be pointless
/// plaintext exposure — the export must carry neither plaintext nor decode
/// side effects.
#[tokio::test]
async fn history_export_skips_decode_under_redacted_policy() {
    let (url, _container) = setup_database().await;
    let pool = build_pool(&url);
    let app = build_decode_app(&pool);
    let mut conn = AsyncPgConnection::establish(&url).await.unwrap();

    let exec_id = seed_running(&mut conn, "export-redacted", json!({})).await;
    append_events(
        &mut conn,
        exec_id,
        &[WorkflowEvent::WorkflowCompleted {
            output: envelope_for(&json!({"pii": "pii-alpha"})),
        }],
    )
    .await;
    mark_completed(&mut conn, exec_id, json!(null)).await;

    let (status, bytes) = get_raw(
        &app,
        &format!("/workflows/{exec_id}/history/export?payload_policy=redacted"),
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    let body = String::from_utf8_lossy(&bytes);
    assert!(
        !body.contains("pii-alpha"),
        "redacted export must never contain decoded plaintext: {body}"
    );

    // No decode happened ⇒ no plaintext-read audit row either.
    let audit = decode_audit_rows(&mut conn).await;
    assert!(
        audit.is_empty(),
        "a redacted export must not write a payload.decode_read audit row: {audit:?}"
    );
}

/// PR #936: export size enforcement runs on the *decoded* document. An
/// export over `max_bytes` only in encoded form must succeed with decoding on.
/// The reported `size_limit.actual_bytes` must be the serialized size of the
/// exact response body. Flag-off behavior stays byte-identical: the stored
/// (encoded) document is measured and rejected with 413.
#[tokio::test]
async fn history_export_size_limit_is_enforced_on_the_decoded_document() {
    let (url, _container) = setup_database().await;
    let pool = build_pool(&url);
    let mut conn = AsyncPgConnection::establish(&url).await.unwrap();

    let exec_id = seed_running(&mut conn, "export-size", json!({})).await;
    // Decoded payload ~3 KB; its base64 envelope is ~4/3 larger. So a 4000
    // byte limit sits between the decoded (~3.4 KB) and encoded (~4.5 KB)
    // document sizes.
    append_events(
        &mut conn,
        exec_id,
        &[WorkflowEvent::WorkflowCompleted {
            output: envelope_for(&json!({"blob": "a".repeat(3000)})),
        }],
    )
    .await;
    mark_completed(&mut conn, exec_id, json!(null)).await;

    let uri = format!("/workflows/{exec_id}/history/export?payload_policy=full&max_bytes=4000");

    // Flag off: the stored (encoded) document is over the limit — rejected,
    // exactly as before this feature.
    let flag_off = build_flag_off_app(&pool);
    let (status, _bytes) = get_raw(&flag_off, &uri).await;
    assert_eq!(
        status,
        StatusCode::PAYLOAD_TOO_LARGE,
        "flag-off measures the stored (encoded) document, which exceeds max_bytes"
    );

    // Decode enabled: the decoded document fits, so the export succeeds and
    // its size accounting reflects the decoded bytes actually returned.
    let app = build_decode_app(&pool);
    let (status, bytes) = get_raw(&app, &uri).await;
    assert_eq!(status, StatusCode::OK);
    let document: Value = serde_json::from_slice(&bytes).expect("export document JSON");
    let actual_bytes = usize::try_from(
        document["size_limit"]["actual_bytes"]
            .as_u64()
            .expect("actual_bytes"),
    )
    .expect("actual_bytes fits usize");
    assert_eq!(
        actual_bytes,
        bytes.len(),
        "actual_bytes must be the serialized size of the exact returned document"
    );
    assert!(
        actual_bytes <= 4000,
        "the decoded document must fit under max_bytes: {actual_bytes}"
    );
    assert!(
        String::from_utf8_lossy(&bytes).contains(&"a".repeat(3000)),
        "the export must carry the decoded payload"
    );
}

/// AC3 (batch): `GET /admin/history/exports?payload_policy=full` decodes each
/// export entry and writes exactly one audit row for the whole request.
#[tokio::test]
async fn admin_history_exports_batch_decodes_and_audits_once() {
    let (url, _container) = setup_database().await;
    let pool = build_pool(&url);
    let app = build_decode_app(&pool);
    let mut conn = AsyncPgConnection::establish(&url).await.unwrap();

    for i in 0..2 {
        let exec_id = seed_running(&mut conn, &format!("batch-export-{i}"), json!({})).await;
        append_events(
            &mut conn,
            exec_id,
            &[WorkflowEvent::WorkflowCompleted {
                output: envelope_for(&json!({"pii": format!("pii-batch-{i}")})),
            }],
        )
        .await;
        mark_completed(&mut conn, exec_id, json!(null)).await;
    }

    let (status, bytes) = get_raw(&app, "/admin/history/exports?payload_policy=full").await;
    assert_eq!(status, StatusCode::OK);
    let body = String::from_utf8_lossy(&bytes);
    assert!(
        body.contains("pii-batch-0") && body.contains("pii-batch-1"),
        "batch export entries must be decoded: {body}"
    );
    assert!(!body.contains("_harvest_codec_envelope"), "{body}");

    let audit = decode_audit_rows(&mut conn).await;
    assert_eq!(
        audit.len(),
        1,
        "exactly one payload.decode_read row per request, not per entry: {audit:?}"
    );
}

/// AC4 (part 1): the describe surface and the paginated history page emit
/// decoded payloads.
#[tokio::test]
async fn describe_and_history_pages_emit_decoded_payloads() {
    let (url, _container) = setup_database().await;
    let pool = build_pool(&url);
    let app = build_decode_app(&pool);
    let mut conn = AsyncPgConnection::establish(&url).await.unwrap();

    // The workflow input itself is an envelope (identity persistence stores
    // it verbatim), plus an envelope-bearing activity event.
    let started_input = envelope_for(&json!({"user": "pii-alpha"}));
    let exec_id = seed_running(&mut conn, "describe-decoded", started_input.clone()).await;
    reset_workflow_started_input(&mut conn, exec_id, started_input).await;
    append_events(
        &mut conn,
        exec_id,
        &[WorkflowEvent::ActivityScheduled {
            activity_id: ActivityExecId::new(),
            name: "charge_card".to_string(),
            input: envelope_for(&json!({"card": "pii-beta"})),
            queue: "default".to_string(),
            result_cap: None,
        }],
    )
    .await;

    // Describe embeds the first history page + the execution row.
    let (status, describe) = get_json(&app, &format!("/workflows/{exec_id}")).await;
    assert_eq!(status, StatusCode::OK, "body: {describe}");
    let describe_str = serde_json::to_string(&describe).unwrap();
    assert!(
        describe_str.contains("pii-alpha") && describe_str.contains("pii-beta"),
        "describe must decode execution input + history payloads: {describe_str}"
    );
    assert!(
        !describe_str.contains("_harvest_codec_envelope"),
        "describe must not leak envelopes: {describe_str}"
    );

    // The dedicated paginated history endpoint too.
    let (status, history) = get_json(&app, &format!("/workflows/{exec_id}/history")).await;
    assert_eq!(status, StatusCode::OK, "body: {history}");
    let history_str = serde_json::to_string(&history).unwrap();
    assert!(
        history_str.contains("pii-beta"),
        "history page must decode event payloads: {history_str}"
    );
    assert!(
        !history_str.contains("_harvest_codec_envelope"),
        "{history_str}"
    );
}

/// AC4 (part 2): the stack/describe pending-activity input and heartbeat
/// checkpoint are decoded.
#[tokio::test]
async fn stack_pending_activity_input_is_decoded() {
    let (url, _container) = setup_database().await;
    let pool = build_pool(&url);
    let app = build_decode_app(&pool);
    let mut conn = AsyncPgConnection::establish(&url).await.unwrap();

    let exec_id = seed_running(&mut conn, "stack-decoded", json!({})).await;
    let activity_input = envelope_for(&json!({"card": "pii-alpha"}));
    // Seed the pending task-queue row backing the stack panel, with a stored
    // heartbeat checkpoint that is itself an envelope (decoded before the
    // #503 cap projection).
    let activity_id = seed_pending_activity(
        &mut conn,
        exec_id,
        activity_input.clone(),
        Some(envelope_for(&json!({"progress": "pii-checkpoint"}))),
    )
    .await;
    append_events(
        &mut conn,
        exec_id,
        &[WorkflowEvent::ActivityScheduled {
            activity_id,
            name: "charge_card".to_string(),
            input: activity_input,
            queue: "default".to_string(),
            result_cap: None,
        }],
    )
    .await;

    let (status, stack) = get_json(&app, &format!("/workflows/{exec_id}/stack")).await;
    assert_eq!(status, StatusCode::OK, "body: {stack}");
    let stack_str = serde_json::to_string(&stack).unwrap();
    assert!(
        stack_str.contains("pii-alpha"),
        "pending-activity input must be decoded on the stack surface: {stack_str}"
    );
    assert!(
        stack_str.contains("pii-checkpoint"),
        "the heartbeat checkpoint must be decoded on the stack surface: {stack_str}"
    );
    assert!(
        !stack_str.contains("_harvest_codec_envelope"),
        "stack must not leak envelopes: {stack_str}"
    );
    // A decode-active response carries the input-budget signaling fields
    // (PR #936). The small seeded input fits its per-activity cap and the
    // per-response budget, so it passes through unclipped.
    let pending = &stack["pending_activities"][0];
    assert_eq!(
        pending["input_truncated"],
        json!(false),
        "small input must not be truncated per-field: {stack_str}"
    );
    assert_eq!(
        pending["input_omitted_for_budget"],
        json!(false),
        "small input must not be withheld for budget: {stack_str}"
    );
    assert!(
        pending["input_bytes"].as_u64().is_some_and(|b| b > 0),
        "the decoded input's observed size must be reported: {stack_str}"
    );
    assert_eq!(
        stack["inputs_truncated_for_budget"],
        json!(false),
        "the response-level input-budget flag must be present (and false) \
         when decoding is active: {stack_str}"
    );
}

/// #773: a backing-off REGULAR pending activity surfaces `last_failure` from
/// the `harvest_task_queue.error` column. A retryable failure never appends an
/// `ActivityFailed` event. The regular-path shape is: `error`/`attempt` from
/// the task row, `error_type="Error"`, `non_retryable=false`, and
/// `failed_at`/`details` omitted. A never-failed pending activity omits the
/// field (AC3/AC7). The data is plaintext, so this runs on the plain app.
#[tokio::test]
async fn stack_pending_activity_surfaces_last_failure() {
    let (url, _container) = setup_database().await;
    let pool = build_pool(&url);
    let app = build_plain_app(&pool);
    let mut conn = AsyncPgConnection::establish(&url).await.unwrap();

    // Scenario 1: a backing-off regular activity in the REAL engine state after
    // a retryable failure. The task is PENDING with `error` set, `attempt`
    // bumped and a future `scheduled_at`. History has NO ActivityFailed event.
    let exec_id = seed_running(&mut conn, "stack-last-failure", json!({})).await;
    seed_backing_off_activity(
        &mut conn,
        exec_id,
        json!({"card": "1234"}),
        "downstream 503",
        3,
    )
    .await;

    let (status, stack) = get_json(&app, &format!("/workflows/{exec_id}/stack")).await;
    assert_eq!(status, StatusCode::OK, "body: {stack}");
    let pending = &stack["pending_activities"][0];
    let last_failure = &pending["last_failure"];
    assert!(
        last_failure.is_object(),
        "a backing-off pending activity must carry last_failure: {stack}"
    );
    assert_eq!(last_failure["error"], json!("downstream 503"));
    assert_eq!(
        last_failure["attempt"],
        json!(3),
        "attempt from the task row: {stack}"
    );
    // Regular (task-row) path defaults.
    assert_eq!(last_failure["error_type"], json!("Error"));
    assert_eq!(last_failure["non_retryable"], json!(false));
    // The task row has no failure timestamp and no structured detail — both keys
    // are omitted.
    assert!(
        last_failure.get("failed_at").is_none(),
        "regular task-row path must omit failed_at: {stack}"
    );
    assert!(
        last_failure.get("details").is_none(),
        "regular task-row path must omit details: {stack}"
    );

    // Scenario 2: a never-failed pending activity omits last_failure entirely.
    let clean_exec = seed_running(&mut conn, "stack-no-failure", json!({})).await;
    seed_pending_activity(&mut conn, clean_exec, json!({"card": "5678"}), None).await;
    let (status, clean_stack) = get_json(&app, &format!("/workflows/{clean_exec}/stack")).await;
    assert_eq!(status, StatusCode::OK, "body: {clean_stack}");
    let clean_str = serde_json::to_string(&clean_stack).unwrap();
    assert!(
        clean_str.contains("pending_activities"),
        "fixture sanity: pending activity must render: {clean_str}"
    );
    assert!(
        !clean_str.contains("last_failure"),
        "a never-failed pending activity must omit last_failure entirely: {clean_str}"
    );
}

/// #773: a pending LOCAL activity surfaces `last_failure` from the most recent
/// `LocalActivityFailed` event (local activities ARE event-sourced per attempt,
/// unlike backing-off regular activities). The event/timestamp path populates
/// `failed_at`; `error_type` defaults to `"Error"` and `non_retryable` to
/// `false`. Plaintext here, so this runs on the plain app.
#[tokio::test]
async fn stack_pending_local_activity_surfaces_last_failure() {
    let (url, _container) = setup_database().await;
    let pool = build_pool(&url);
    let app = build_plain_app(&pool);
    let mut conn = AsyncPgConnection::establish(&url).await.unwrap();

    let exec_id = seed_running(&mut conn, "stack-local-last-failure", json!({})).await;
    let activity_id = ActivityExecId::new();
    // LocalActivityScheduled with no LocalActivityCompleted, plus a
    // LocalActivityFailed for the same activity_id. The local panel shows it
    // as pending, with its recorded failure (AC4).
    append_events(
        &mut conn,
        exec_id,
        &[
            WorkflowEvent::LocalActivityScheduled {
                activity_id,
                name: "compute_checksum".to_string(),
                input: json!({"blob": "abc"}),
                retry_policy: None,
                resolved: false,
                start_to_close_nanos: None,
            },
            WorkflowEvent::LocalActivityFailed {
                activity_id,
                error: "checksum mismatch".to_string(),
                attempt: 2,
                retry_delay_ms: None,
            },
        ],
    )
    .await;

    let (status, stack) = get_json(&app, &format!("/workflows/{exec_id}/stack")).await;
    assert_eq!(status, StatusCode::OK, "body: {stack}");
    let pending = &stack["pending_local_activities"][0];
    let last_failure = &pending["last_failure"];
    assert!(
        last_failure.is_object(),
        "a failed pending local activity must carry last_failure: {stack}"
    );
    assert_eq!(last_failure["error"], json!("checksum mismatch"));
    assert_eq!(last_failure["attempt"], json!(2));
    assert_eq!(last_failure["error_type"], json!("Error"));
    assert_eq!(last_failure["non_retryable"], json!(false));
    // The event-sourced path populates failed_at from the event timestamp.
    assert!(
        last_failure["failed_at"].is_string(),
        "local (event) path must carry failed_at: {stack}"
    );
    assert!(
        last_failure.get("details").is_none(),
        "LocalActivityFailed carries no details: {stack}"
    );
}

/// A local activity whose retry budget is exhausted closes with a terminal
/// `LocalActivityExhausted` event. If the workflow catches that failure and
/// keeps running, `/stack` must NOT report the exhausted activity as pending
/// (PR #1022; issue #773). Before the fix the fold never consumed
/// `LocalActivityExhausted`, so the entry stayed pending forever.
#[tokio::test]
async fn stack_exhausted_local_activity_is_not_pending() {
    let (url, _container) = setup_database().await;
    let pool = build_pool(&url);
    let app = build_plain_app(&pool);
    let mut conn = AsyncPgConnection::establish(&url).await.unwrap();

    let exec_id = seed_running(&mut conn, "stack-local-exhausted", json!({})).await;
    let activity_id = ActivityExecId::new();
    // Catch-and-continue: the local activity retried, exhausted its budget
    // (terminal `LocalActivityExhausted`), and the workflow is still RUNNING.
    append_events(
        &mut conn,
        exec_id,
        &[
            WorkflowEvent::LocalActivityScheduled {
                activity_id,
                name: "compute_checksum".to_string(),
                input: json!({"blob": "abc"}),
                retry_policy: None,
                resolved: false,
                start_to_close_nanos: None,
            },
            WorkflowEvent::LocalActivityFailed {
                activity_id,
                error: "checksum mismatch".to_string(),
                attempt: 1,
                retry_delay_ms: None,
            },
            WorkflowEvent::LocalActivityExhausted {
                activity_id,
                error: "checksum mismatch".to_string(),
                attempt: 2,
            },
        ],
    )
    .await;

    let (status, stack) = get_json(&app, &format!("/workflows/{exec_id}/stack")).await;
    assert_eq!(status, StatusCode::OK, "body: {stack}");
    let pending = stack["pending_local_activities"]
        .as_array()
        .expect("pending_local_activities must be an array");
    assert!(
        pending.is_empty(),
        "an exhausted (terminally failed) local activity must not be reported \
         as pending: {stack}"
    );
}

/// #608 audit fidelity (PR #1022): a local activity that failed with a
/// stringified codec envelope and then EXHAUSTED is removed from the pending
/// panel. So its `last_failure` must NOT be decoded. It must never touch
/// `decode_outcome` or write a spurious `payload.decode_read` audit row. The
/// fold once decoded `last_failure` in the `LocalActivityScheduled` arm. The
/// `LocalActivityExhausted` arm removed the entry only later, so the removed
/// envelope was decoded and audited.
#[tokio::test]
async fn stack_removed_local_activity_failure_is_not_decoded_or_audited() {
    let (url, _container) = setup_database().await;
    let pool = build_pool(&url);
    // Decode-enabled admin app: the read-path decoder is active for this request.
    let app = build_decode_app(&pool);
    let mut conn = AsyncPgConnection::establish(&url).await.unwrap();

    let exec_id = seed_running(&mut conn, "stack-local-removed-no-audit", json!({})).await;
    let activity_id = ActivityExecId::new();
    // The failure error is a codec envelope that WOULD decode if surfaced. The
    // next terminal `LocalActivityExhausted` removes the pending entry. The
    // workflow catches it and stays RUNNING.
    append_events(
        &mut conn,
        exec_id,
        &[
            WorkflowEvent::LocalActivityScheduled {
                activity_id,
                name: "compute_checksum".to_string(),
                input: json!({"blob": "abc"}),
                retry_policy: None,
                resolved: false,
                start_to_close_nanos: None,
            },
            WorkflowEvent::LocalActivityFailed {
                activity_id,
                error: stringified_envelope(&json!({"secret": "pii-alpha"})),
                attempt: 1,
                retry_delay_ms: None,
            },
            WorkflowEvent::LocalActivityExhausted {
                activity_id,
                error: stringified_envelope(&json!({"secret": "pii-alpha"})),
                attempt: 2,
            },
        ],
    )
    .await;

    let (status, stack) = get_json(&app, &format!("/workflows/{exec_id}/stack")).await;
    assert_eq!(status, StatusCode::OK, "body: {stack}");
    // (a) The exhausted local activity is not surfaced.
    let pending = stack["pending_local_activities"]
        .as_array()
        .expect("pending_local_activities must be an array");
    assert!(
        pending.is_empty(),
        "an exhausted (terminally failed) local activity must not be reported \
         as pending: {stack}"
    );
    // (b) No decode of the removed entry ⇒ no plaintext leak on the surface …
    let stack_str = serde_json::to_string(&stack).unwrap();
    assert!(
        !stack_str.contains("pii-alpha") && !stack_str.contains("_harvest_codec_envelope"),
        "the removed entry's failure must neither be surfaced nor decoded: {stack_str}"
    );
    // … and NO payload.decode_read audit row, because nothing decodable
    // surfaced. `audit_decoded_read` no-ops on an untouched outcome. So a row
    // means the removed entry's failure was decoded.
    let audit = decode_audit_rows(&mut conn).await;
    assert!(
        audit.is_empty(),
        "a stack read whose only envelope belongs to a REMOVED local activity \
         must not write a payload.decode_read audit row: {audit:?}"
    );
}

/// AC5: `GET /dead-letters` decodes the failed task's input (JSONB) and
/// error (TEXT).
#[tokio::test]
async fn dead_letters_list_decodes_input_and_error() {
    let (url, _container) = setup_database().await;
    let pool = build_pool(&url);
    let app = build_decode_app(&pool);
    let mut conn = AsyncPgConnection::establish(&url).await.unwrap();

    let exec_id = seed_running(&mut conn, "dlq-decoded", json!({})).await;
    autumn_harvest::dlq::dead_letter(
        &mut conn,
        &autumn_harvest::dlq::NewDeadLetterEntry {
            original_task_id: uuid::Uuid::new_v4(),
            queue_name: "default".to_string(),
            task_type: "ACTIVITY".to_string(),
            workflow_exec_id: Some(exec_id.as_uuid()),
            activity_name: Some("charge_card".to_string()),
            input: envelope_for(&json!({"card": "pii-alpha"})),
            error: stringified_envelope(&json!("card declined: pii-beta")),
            attempts: 3,
            owner: None,
            severity: None,
        },
    )
    .await
    .expect("seed dead letter");

    let (status, body) = get_json(&app, "/dead-letters").await;
    assert_eq!(status, StatusCode::OK, "body: {body}");
    let body_str = serde_json::to_string(&body).unwrap();
    assert!(
        body_str.contains("pii-alpha"),
        "DLQ input must be decoded: {body_str}"
    );
    assert!(
        body_str.contains("pii-beta"),
        "DLQ TEXT error must be decoded: {body_str}"
    );
    assert!(
        !body_str.contains("_harvest_codec_envelope"),
        "DLQ list must not leak envelopes: {body_str}"
    );
}

/// AC4 (SSE): the live event stream emits decoded frames. With decode mode
/// on, stream open writes one `payload.decode_read` audit row, like the
/// `OP_EXECUTION_STREAM_OPEN` one-row-per-stream shape.
#[tokio::test]
async fn sse_stream_emits_decoded_frames_and_writes_decode_audit_at_open() {
    let (url, _container) = setup_database().await;
    let pool = build_pool(&url);
    let app = build_app_with(
        &pool,
        &AppConfig {
            admin: true,
            codecs: true,
            decode_on_read: true,
            notification_url: Some(&url),
        },
    );
    let mut conn = AsyncPgConnection::establish(&url).await.unwrap();

    // A terminal execution: the stream backfills the recorded events and then
    // closes with stream-end, so the whole body can be read to completion.
    let exec_id = seed_running(&mut conn, "sse-decoded", json!({})).await;
    append_events(
        &mut conn,
        exec_id,
        &[WorkflowEvent::WorkflowCompleted {
            output: envelope_for(&json!({"pii": "pii-alpha"})),
        }],
    )
    .await;
    mark_completed(&mut conn, exec_id, json!(null)).await;

    let response = app
        .clone()
        .oneshot(
            Request::builder()
                .method("GET")
                .uri(format!("/executions/{exec_id}/events/stream"))
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .expect("open SSE stream");
    assert_eq!(response.status(), StatusCode::OK);
    let bytes = tokio::time::timeout(
        std::time::Duration::from_secs(30),
        axum::body::to_bytes(response.into_body(), usize::MAX),
    )
    .await
    .expect("terminal execution's stream must close after backfill")
    .expect("read SSE body");
    let stream_text = String::from_utf8_lossy(&bytes);

    assert!(
        stream_text.contains("pii-alpha"),
        "SSE frames must be decoded (backfill + live paths): {stream_text}"
    );
    assert!(
        !stream_text.contains("_harvest_codec_envelope"),
        "SSE frames must not leak envelopes: {stream_text}"
    );
    let frames = wire_contract::sse_frames(&stream_text);
    let (last, events) = frames.split_last().expect("frames");
    assert!(!events.is_empty(), "{stream_text}");
    for frame in events {
        wire_contract::event_frame_shape(frame);
    }
    wire_contract::stream_end_frame_shape(last, &exec_id.to_string());

    let audit = decode_audit_rows(&mut conn).await;
    assert_eq!(
        audit.len(),
        1,
        "one payload.decode_read row at stream open when decode mode is active: {audit:?}"
    );
    assert_eq!(audit[0].0.as_deref(), Some(exec_id.to_string().as_str()));
}

/// Issue #1458: the terminal `stream-end` block must match
/// `docs/management-api.md`'s "Terminal marker" section. That section shows
/// an `id:` line and a `data` object with `reason`, `execution_id`, and
/// `state`. Today's code sends only `reason`, with no `id:` line.
#[tokio::test]
async fn sse_stream_end_block_carries_id_execution_id_and_state() {
    let (url, _container) = setup_database().await;
    let pool = build_pool(&url);
    let app = build_app_with(
        &pool,
        &AppConfig {
            admin: true,
            codecs: false,
            decode_on_read: false,
            notification_url: Some(&url),
        },
    );
    let mut conn = AsyncPgConnection::establish(&url).await.unwrap();

    let exec_id = seed_running(&mut conn, "sse-terminal-marker", json!({})).await;
    append_events(
        &mut conn,
        exec_id,
        &[WorkflowEvent::WorkflowCompleted {
            output: json!(null),
        }],
    )
    .await;
    mark_completed(&mut conn, exec_id, json!(null)).await;

    let response = app
        .clone()
        .oneshot(
            Request::builder()
                .method("GET")
                .uri(format!("/executions/{exec_id}/events/stream"))
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .expect("open SSE stream");
    assert_eq!(response.status(), StatusCode::OK);
    let bytes = tokio::time::timeout(
        std::time::Duration::from_secs(30),
        axum::body::to_bytes(response.into_body(), usize::MAX),
    )
    .await
    .expect("terminal execution's stream must close after backfill")
    .expect("read SSE body");
    let stream_text = String::from_utf8_lossy(&bytes);

    let end_block = stream_text
        .split("\n\n")
        .find(|block| block.contains("event: stream-end"))
        .unwrap_or_else(|| panic!("no stream-end block in: {stream_text}"));

    assert!(
        end_block.trim_start().starts_with("id: "),
        "stream-end block must start with an id: line: {end_block}"
    );
    assert!(
        end_block.contains(&format!("\"execution_id\":\"{exec_id}\"")),
        "stream-end data must carry execution_id: {end_block}"
    );
    assert!(
        end_block.contains("\"state\":\"COMPLETED\""),
        "stream-end data must carry the raw state: {end_block}"
    );
    let end = wire_contract::parse_sse_frame(end_block).expect("the stream-end frame");
    assert_eq!(
        wire_contract::stream_end_frame_shape(&end, &exec_id.to_string()),
        "completed"
    );
}

/// Issue #1458 (semantics updated for #1405): a reconnect with
/// `Last-Event-ID` set to the last `event_id` the client already saw yields
/// an empty backfill. The `stream-end` block must then echo that
/// client-supplied `event_id`, not `-1` or a stale value.
#[tokio::test]
async fn sse_stream_end_uses_last_event_id_header_when_backfill_is_empty() {
    let (url, _container) = setup_database().await;
    let pool = build_pool(&url);
    let app = build_app_with(
        &pool,
        &AppConfig {
            admin: true,
            codecs: false,
            decode_on_read: false,
            notification_url: Some(&url),
        },
    );
    let mut conn = AsyncPgConnection::establish(&url).await.unwrap();

    let exec_id = seed_running(&mut conn, "sse-reconnect-terminal", json!({})).await;
    append_events(
        &mut conn,
        exec_id,
        &[WorkflowEvent::WorkflowCompleted {
            output: json!(null),
        }],
    )
    .await;
    mark_completed(&mut conn, exec_id, json!(null)).await;

    let last_event_id: i32 = harvest_events::table
        .filter(harvest_events::workflow_exec_id.eq(exec_id.as_uuid()))
        .select(harvest_events::event_id)
        .order(harvest_events::id.desc())
        .first(&mut conn)
        .await
        .unwrap();

    let response = app
        .clone()
        .oneshot(
            Request::builder()
                .method("GET")
                .uri(format!("/executions/{exec_id}/events/stream"))
                .header("last-event-id", last_event_id.to_string())
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .expect("open SSE stream");
    assert_eq!(response.status(), StatusCode::OK);
    let bytes = tokio::time::timeout(
        std::time::Duration::from_secs(30),
        axum::body::to_bytes(response.into_body(), usize::MAX),
    )
    .await
    .expect("terminal execution's stream must close after backfill")
    .expect("read SSE body");
    let stream_text = String::from_utf8_lossy(&bytes);

    let end_block = stream_text
        .split("\n\n")
        .find(|block| block.contains("event: stream-end"))
        .unwrap_or_else(|| panic!("no stream-end block in: {stream_text}"));

    assert_eq!(
        end_block.trim_start().lines().next(),
        Some(format!("id: {last_event_id}")).as_deref(),
        "an empty backfill must echo the client's own Last-Event-ID as id: {end_block}"
    );
    let end = wire_contract::parse_sse_frame(end_block).expect("the stream-end frame");
    wire_contract::stream_end_frame_shape(&end, &exec_id.to_string());
}

/// Issue #1405: `event_id` is `i32`. A non-numeric `Last-Event-ID` must
/// still return 400, exactly as it did when the cursor was `i64`.
#[tokio::test]
async fn sse_stream_rejects_a_non_numeric_last_event_id() {
    let (url, _container) = setup_database().await;
    let pool = build_pool(&url);
    let app = build_app_with(
        &pool,
        &AppConfig {
            admin: true,
            codecs: false,
            decode_on_read: false,
            notification_url: Some(&url),
        },
    );
    let mut conn = AsyncPgConnection::establish(&url).await.unwrap();
    let exec_id = seed_running(&mut conn, "sse-invalid-cursor", json!({})).await;

    let response = app
        .oneshot(
            Request::builder()
                .method("GET")
                .uri(format!("/executions/{exec_id}/events/stream"))
                .header("last-event-id", "not-a-number")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .expect("request must complete");
    assert_eq!(response.status(), StatusCode::BAD_REQUEST);
    let bytes = axum::body::to_bytes(response.into_body(), usize::MAX)
        .await
        .expect("read error body");
    let json: Value = serde_json::from_slice(&bytes).expect("error body must be JSON");
    assert_eq!(json["error"], "invalid_last_event_id");
    wire_contract::invalid_last_event_id_body_shape(&json);
}

/// A negative `Last-Event-ID` names no event. It answers `400`, as the
/// durable stream does, and never falls open to a full backfill.
#[tokio::test]
async fn sse_stream_rejects_a_negative_last_event_id() {
    let (url, _container) = setup_database().await;
    let pool = build_pool(&url);
    let app = build_app_with(
        &pool,
        &AppConfig {
            admin: true,
            codecs: false,
            decode_on_read: false,
            notification_url: Some(&url),
        },
    );
    let mut conn = AsyncPgConnection::establish(&url).await.unwrap();
    let exec_id = seed_running(&mut conn, "sse-negative-cursor", json!({})).await;

    for cursor in ["-1", "-2147483648"] {
        let response = app
            .clone()
            .oneshot(
                Request::builder()
                    .method("GET")
                    .uri(format!("/executions/{exec_id}/events/stream"))
                    .header("last-event-id", cursor)
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .expect("request must complete");
        assert_eq!(response.status(), StatusCode::BAD_REQUEST, "{cursor}");
        let bytes = axum::body::to_bytes(response.into_body(), usize::MAX)
            .await
            .expect("read error body");
        let json: Value = serde_json::from_slice(&bytes).expect("error body must be JSON");
        wire_contract::invalid_last_event_id_body_shape(&json);
    }
}

/// A backfill over the buffer depth answers `409`. The body names the last
/// row that the backfill read, one past the depth.
#[tokio::test]
async fn sse_stream_answers_409_when_the_backfill_exceeds_the_buffer_depth() {
    let (url, _container) = setup_database().await;
    let pool = build_pool(&url);
    let api_state = api_state_with(
        &pool,
        &AppConfig {
            admin: true,
            codecs: false,
            decode_on_read: false,
            notification_url: Some(&url),
        },
    );
    api_state.set_sse_buffer_depth(2);
    let app = harvest_api_router(api_state);
    let mut conn = AsyncPgConnection::establish(&url).await.unwrap();
    let exec_id = seed_running(&mut conn, "sse-slow-consumer", json!({})).await;
    append_events(
        &mut conn,
        exec_id,
        &[
            WorkflowEvent::SignalReceived {
                signal_name: "a".into(),
                payload: json!(1),
            },
            WorkflowEvent::SignalReceived {
                signal_name: "b".into(),
                payload: json!(2),
            },
            WorkflowEvent::SignalReceived {
                signal_name: "c".into(),
                payload: json!(3),
            },
        ],
    )
    .await;

    let response = app
        .oneshot(
            Request::builder()
                .method("GET")
                .uri(format!("/executions/{exec_id}/events/stream"))
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .expect("request must complete");
    assert_eq!(response.status(), StatusCode::CONFLICT);
    let bytes = axum::body::to_bytes(response.into_body(), usize::MAX)
        .await
        .expect("read error body");
    let json: Value = serde_json::from_slice(&bytes).expect("error body must be JSON");
    assert_eq!(wire_contract::slow_consumer_body_shape(&json), 2);
}

/// AC6: decode-only-when-admin. On an ungated route, a non-admin caller
/// (flag on, no session) receives today's bytes — the stored ciphertext.
#[tokio::test]
async fn non_admin_request_on_ungated_route_receives_encoded_payloads() {
    let (url, _container) = setup_database().await;
    let pool = build_pool(&url);
    let mut conn = AsyncPgConnection::establish(&url).await.unwrap();

    let exec_id = seed_running(&mut conn, "non-admin", json!({})).await;
    mark_completed(
        &mut conn,
        exec_id,
        envelope_for(&json!({"pii": "pii-alpha"})),
    )
    .await;

    // Non-admin: /result and describe are NOT admin-gated, so they answer —
    // but with ciphertext, exactly as today.
    let non_admin = build_non_admin_decode_app(&pool);
    for uri in [
        format!("/workflows/{exec_id}/result"),
        format!("/workflows/{exec_id}"),
    ] {
        let (status, bytes) = get_raw(&non_admin, &uri).await;
        assert_eq!(status, StatusCode::OK, "ungated route must still answer");
        let body = String::from_utf8_lossy(&bytes);
        assert!(
            body.contains("_harvest_codec_envelope"),
            "non-admin caller must see ciphertext on {uri}: {body}"
        );
        assert!(
            !body.contains("pii-alpha"),
            "non-admin caller must never see plaintext on {uri}: {body}"
        );
    }

    // No decode happened ⇒ no plaintext-read audit row for the non-admin calls.
    let audit = decode_audit_rows(&mut conn).await;
    assert!(
        audit.is_empty(),
        "non-admin reads must not write decode audit rows: {audit:?}"
    );

    // The same request with admin access decodes.
    let admin = build_decode_app(&pool);
    let (status, bytes) = get_raw(&admin, &format!("/workflows/{exec_id}/result")).await;
    assert_eq!(status, StatusCode::OK);
    let body = String::from_utf8_lossy(&bytes);
    assert!(
        body.contains("pii-alpha") && !body.contains("_harvest_codec_envelope"),
        "admin caller must see plaintext: {body}"
    );
}

/// AC8: exactly one audit row per request that decoded ≥1 envelope, and the
/// row records the access — never the payload content.
#[tokio::test]
async fn audit_row_written_once_per_request_and_contains_no_payload_content() {
    let (url, _container) = setup_database().await;
    let pool = build_pool(&url);
    let app = build_decode_app(&pool);
    let mut conn = AsyncPgConnection::establish(&url).await.unwrap();

    let ciphertext_b64 = envelope_for(&json!({"pii": "pii-alpha"}))["data"]
        .as_str()
        .expect("envelope data is base64 text")
        .to_string();

    let started_input = envelope_for(&json!({"pii": "pii-alpha"}));
    let exec_id = seed_running(&mut conn, "audit-once", started_input.clone()).await;
    reset_workflow_started_input(&mut conn, exec_id, started_input).await;
    append_events(
        &mut conn,
        exec_id,
        &[WorkflowEvent::WorkflowCompleted {
            output: envelope_for(&json!({"pii": "pii-alpha"})),
        }],
    )
    .await;

    // One describe request touching two envelopes ⇒ exactly one row.
    let (status, _body) = get_json(&app, &format!("/workflows/{exec_id}")).await;
    assert_eq!(status, StatusCode::OK);

    let audit = decode_audit_rows(&mut conn).await;
    assert_eq!(
        audit.len(),
        1,
        "one row per request, regardless of how many fields decoded: {audit:?}"
    );
    let (target_id, route, error_summary) = &audit[0];
    assert_eq!(
        target_id.as_deref(),
        Some(exec_id.to_string().as_str()),
        "the audit row must name the execution whose plaintext was read"
    );
    for field in [
        route.as_str(),
        target_id.as_deref().unwrap_or_default(),
        error_summary.as_deref().unwrap_or_default(),
    ] {
        assert!(
            !field.contains("pii-alpha") && !field.contains(&ciphertext_b64),
            "audit rows must never record payload content (plain or cipher): {audit:?}"
        );
    }
}

/// D2 predicate: a request that decodes zero envelopes writes zero audit rows
/// — flipping the flag on a non-encrypted deployment is audit-silent.
#[tokio::test]
async fn no_audit_row_when_no_envelopes_present() {
    let (url, _container) = setup_database().await;
    let pool = build_pool(&url);
    let app = build_decode_app(&pool);
    let mut conn = AsyncPgConnection::establish(&url).await.unwrap();

    let exec_id = seed_running(&mut conn, "no-envelopes", json!({"plain": "data"})).await;
    mark_completed(&mut conn, exec_id, json!({"plain": "output"})).await;

    let (status, _body) = get_json(&app, &format!("/workflows/{exec_id}")).await;
    assert_eq!(status, StatusCode::OK);
    let (status, _body) = get_json(&app, &format!("/workflows/{exec_id}/result")).await;
    assert_eq!(status, StatusCode::OK);

    let audit = decode_audit_rows(&mut conn).await;
    assert!(
        audit.is_empty(),
        "no envelopes touched ⇒ no payload.decode_read rows: {audit:?}"
    );
}

/// AC7: a decode failure degrades per-field — the response is still 200, the
/// good sibling decodes, and the bad field carries the typed marker.
#[tokio::test]
async fn bad_envelope_degrades_per_field_response_still_200_with_marker() {
    let (url, _container) = setup_database().await;
    let pool = build_pool(&url);
    let app = build_decode_app(&pool);
    let mut conn = AsyncPgConnection::establish(&url).await.unwrap();

    let exec_id = seed_running(&mut conn, "degrade", json!({})).await;
    append_events(
        &mut conn,
        exec_id,
        &[
            WorkflowEvent::ActivityScheduled {
                activity_id: ActivityExecId::new(),
                name: "good".to_string(),
                input: envelope_for(&json!({"ok": "pii-alpha"})),
                queue: "default".to_string(),
                result_cap: None,
            },
            WorkflowEvent::ActivityScheduled {
                activity_id: ActivityExecId::new(),
                name: "bad".to_string(),
                input: unknown_codec_envelope(),
                queue: "default".to_string(),
                result_cap: None,
            },
        ],
    )
    .await;

    let (status, body) = get_json(&app, &format!("/workflows/{exec_id}/history")).await;
    assert_eq!(
        status,
        StatusCode::OK,
        "one bad envelope must never 500 the history: {body}"
    );
    let body_str = serde_json::to_string(&body).unwrap();
    assert!(
        body_str.contains("pii-alpha"),
        "the good sibling still decodes: {body_str}"
    );
    assert!(
        body_str.contains(UNDECODABLE_MARKER_KEY),
        "the bad field degrades to the typed marker: {body_str}"
    );
    assert!(
        body_str.contains(UNDECODABLE_REASON_UNKNOWN_CODEC)
            && body_str.contains("kms-rotated-away"),
        "the marker names the codec and a bounded reason: {body_str}"
    );
}

/// The append-only contract: decoding happens on the response copy only —
/// stored rows keep their ciphertext byte-for-byte.
#[tokio::test]
async fn read_with_decode_leaves_stored_rows_untouched() {
    let (url, _container) = setup_database().await;
    let pool = build_pool(&url);
    let app = build_decode_app(&pool);
    let mut conn = AsyncPgConnection::establish(&url).await.unwrap();

    let output_envelope = envelope_for(&json!({"pii": "pii-alpha"}));
    let exec_id = seed_running(&mut conn, "stored-untouched", json!({})).await;
    append_events(
        &mut conn,
        exec_id,
        &[WorkflowEvent::WorkflowCompleted {
            output: output_envelope.clone(),
        }],
    )
    .await;
    mark_completed(&mut conn, exec_id, output_envelope.clone()).await;

    // Decoded reads across the surfaces.
    for uri in [
        format!("/workflows/{exec_id}"),
        format!("/workflows/{exec_id}/result"),
        format!("/workflows/{exec_id}/history"),
        format!("/workflows/{exec_id}/history/export?payload_policy=full"),
    ] {
        let (status, _bytes) = get_raw(&app, &uri).await;
        assert_eq!(status, StatusCode::OK, "read {uri}");
    }

    // The stored execution row still carries the envelope…
    let stored_output: Option<Value> = harvest_workflow_executions::table
        .find(exec_id.as_uuid())
        .select(harvest_workflow_executions::output)
        .first(&mut conn)
        .await
        .unwrap();
    assert_eq!(
        stored_output.as_ref(),
        Some(&output_envelope),
        "stored execution output must remain ciphertext"
    );

    // …and so does the stored event row.
    let stored_events: Vec<Value> = harvest_events::table
        .filter(harvest_events::workflow_exec_id.eq(exec_id.as_uuid()))
        .order(harvest_events::event_id.asc())
        .select(harvest_events::event_data)
        .load(&mut conn)
        .await
        .unwrap();
    let completed = stored_events
        .iter()
        .find(|e| e["type"] == "WorkflowCompleted")
        .expect("stored WorkflowCompleted event");
    assert_eq!(
        completed["data"]["output"], output_envelope,
        "stored event payload must remain ciphertext byte-for-byte"
    );
}

/// PR #936: the export path must load history *raw*, so an encrypted
/// deployment can still export with the flag off. The stored envelopes go out
/// verbatim, as describe/history/SSE show them. The export must not fail with
/// `UnknownPayloadCodec` before any policy runs. No decode ran, so no
/// decode-audit row is written.
#[tokio::test]
async fn history_export_flag_off_returns_stored_envelopes_verbatim() {
    let (url, _container) = setup_database().await;
    let pool = build_pool(&url);
    let app = build_flag_off_app(&pool);
    let mut conn = AsyncPgConnection::establish(&url).await.unwrap();

    let exec_id = seed_running(&mut conn, "export-flag-off", json!({})).await;
    append_events(
        &mut conn,
        exec_id,
        &[WorkflowEvent::WorkflowCompleted {
            output: envelope_for(&json!({"pii": "pii-alpha"})),
        }],
    )
    .await;
    mark_completed(&mut conn, exec_id, json!(null)).await;

    // Full: envelopes pass through byte-identical (ciphertext, no plaintext).
    let (status, bytes) = get_raw(
        &app,
        &format!("/workflows/{exec_id}/history/export?payload_policy=full"),
    )
    .await;
    assert_eq!(
        status,
        StatusCode::OK,
        "an encrypted history must still export with the flag off"
    );
    let body = String::from_utf8_lossy(&bytes);
    assert!(
        body.contains("_harvest_codec_envelope"),
        "flag-off full export must carry the stored envelope verbatim: {body}"
    );
    assert!(
        !body.contains("pii-alpha"),
        "flag-off full export must never contain plaintext: {body}"
    );

    // Redacted: the payload field is replaced wholesale — no envelope, no
    // plaintext — without ever needing a codec.
    let (status, bytes) = get_raw(
        &app,
        &format!("/workflows/{exec_id}/history/export?payload_policy=redacted"),
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    let body = String::from_utf8_lossy(&bytes);
    assert!(
        !body.contains("_harvest_codec_envelope") && !body.contains("pii-alpha"),
        "flag-off redacted export must carry neither envelope nor plaintext: {body}"
    );

    let audit = decode_audit_rows(&mut conn).await;
    assert!(
        audit.is_empty(),
        "flag-off exports must not write payload.decode_read audit rows: {audit:?}"
    );
}

/// PR #936: the decode audit row is written through the caller's held
/// connection. With a one-connection pool, a *second* connection for the audit
/// would stall until the pool timeout and skip the row. So this pins the
/// prompt 200 and the audit row under a size-1 pool.
#[tokio::test]
async fn decode_audit_reuses_callers_connection_under_single_connection_pool() {
    let (url, _container) = setup_database().await;
    let manager = AsyncDieselConnectionManager::<AsyncPgConnection>::new(&url);
    let pool: DbPool = deadpool::managed::Pool::builder(manager)
        .max_size(1)
        .build()
        .expect("pool should build");
    let app = build_decode_app(&pool);
    let mut conn = AsyncPgConnection::establish(&url).await.unwrap();

    let exec_id = seed_running(&mut conn, "single-conn-pool", json!({})).await;
    append_events(
        &mut conn,
        exec_id,
        &[WorkflowEvent::WorkflowCompleted {
            output: envelope_for(&json!({"pii": "pii-alpha"})),
        }],
    )
    .await;
    mark_completed(
        &mut conn,
        exec_id,
        envelope_for(&json!({"pii": "pii-alpha"})),
    )
    .await;

    // Exercise every surface whose handler holds its read connection across
    // the decode-audit await (describe, /history, /history/export, /stack).
    let deadline = std::time::Duration::from_secs(10);
    for uri in [
        format!("/workflows/{exec_id}"),
        format!("/workflows/{exec_id}/history"),
        format!("/workflows/{exec_id}/history/export?payload_policy=full"),
        format!("/workflows/{exec_id}/stack"),
    ] {
        let (status, bytes) = tokio::time::timeout(deadline, get_raw(&app, &uri))
            .await
            .unwrap_or_else(|_| {
                panic!("decoded read of {uri} stalled — audit must reuse the caller's connection")
            });
        assert_eq!(status, StatusCode::OK, "read {uri}");
        let body = String::from_utf8_lossy(&bytes);
        assert!(
            !body.contains("_harvest_codec_envelope"),
            "decoded read of {uri} must not leak the envelope: {body}"
        );
    }

    // The audit rows landed (they were not silently skipped on a pool stall):
    // describe, /history, and the export each decoded ≥1 envelope. (/stack
    // found none for this fixture — its predicate keeps it audit-silent.)
    let audit = decode_audit_rows(&mut conn).await;
    assert_eq!(
        audit.len(),
        3,
        "one decode-audit row per decoding read must land: {audit:?}"
    );
}

// ── issue #1979: envelopes the engine itself writes into the codec columns ──

const COLUMN_SECRET: &str = "pii-column-gamma";

/// An AES-256-GCM registry with column encoding on (issue #1979).
fn column_codecs() -> PayloadCodecs {
    let codecs = PayloadCodecs::default();
    let key = autumn_harvest::aead_codec::DataKey::from_bytes(&[0x6b; 32]).expect("data key");
    autumn_harvest::aead_codec::AeadCodec::new("col-k1", &key)
        .expect("aead codec")
        .register_with(&codecs)
        .expect("register");
    codecs.set_column_encoding(true);
    codecs
}

fn build_column_app(pool: &DbPool, codecs: &PayloadCodecs, admin: bool) -> HarvestApiApp {
    let api_state = HarvestApiState::new();
    if admin {
        api_state.set_admin_auth_boundary(true);
    }
    api_state.set_payload_codecs(codecs.clone());
    api_state.set_decode_payloads_on_read(true);
    api_state.install_storage_pool(HarvestDbPool::from(pool.clone()));
    api_state.install(HarvestApiRuntime::new(
        Arc::new(HandlerRegistry::new(vec![], vec![]).with_payload_codecs(codecs.clone())),
        Arc::new(DagCatalog::default()),
        Arc::new(Vec::new()),
        Some("column-decode-test".to_string()),
        vec!["default".to_string()],
        SchedulerMonitor::offline(),
        HarvestRetentionRuntime::disabled(autumn_harvest::RetentionConfig::default()),
        ShardRouter::default(),
    ));
    harvest_api_router(api_state)
}

#[tokio::test]
async fn engine_written_column_envelopes_decode_on_operator_reads() {
    let (url, _container) = setup_database().await;
    let pool = build_pool(&url);
    let codecs = column_codecs();
    let mut conn = AsyncPgConnection::establish(&url).await.unwrap();

    // The engine start path writes input and memo.
    let exec_id = ExecutionId::new_for_shard(ShardId::new(0));
    let params = StartWorkflowParams {
        memo: Some(json!({"note": COLUMN_SECRET})),
        ..StartWorkflowParams::new(
            "decode-wf",
            "column-decoded",
            exec_id,
            json!({"user": COLUMN_SECRET}),
            "default",
        )
    };
    autumn_harvest::execution::start_or_load_workflow_execution_with_codecs(
        &mut conn, params, None, &codecs,
    )
    .await
    .expect("start");
    // The completion write stores the output in the same encoded form.
    mark_completed(
        &mut conn,
        exec_id,
        codecs
            .encode_column(&json!({"answer": COLUMN_SECRET}))
            .expect("encode output"),
    )
    .await;
    autumn_harvest::dlq::dead_letter_with_codecs(
        &mut conn,
        &autumn_harvest::dlq::NewDeadLetterEntry {
            original_task_id: uuid::Uuid::new_v4(),
            queue_name: "default".to_string(),
            task_type: "ACTIVITY".to_string(),
            workflow_exec_id: Some(exec_id.as_uuid()),
            activity_name: Some("charge_card".to_string()),
            input: json!({"card": COLUMN_SECRET}),
            error: "card declined".to_string(),
            attempts: 1,
            owner: None,
            severity: None,
        },
        &codecs,
    )
    .await
    .expect("dead letter");

    // At rest: every codec column holds AES-256-GCM ciphertext.
    let (input, output, memo): (Value, Option<Value>, Option<Value>) =
        harvest_workflow_executions::table
            .find(exec_id.as_uuid())
            .select((
                harvest_workflow_executions::input,
                harvest_workflow_executions::output,
                harvest_workflow_executions_ext::memo,
            ))
            .first(&mut conn)
            .await
            .unwrap();
    for stored in [input, output.unwrap(), memo.unwrap()] {
        assert_eq!(stored["codec_id"], "aes-256-gcm", "stored: {stored}");
        assert!(!stored.to_string().contains(COLUMN_SECRET));
    }

    // An admin with decode on sees plaintext on every operator surface.
    let admin = build_column_app(&pool, &codecs, true);
    for uri in [
        format!("/workflows/{exec_id}"),
        format!("/workflows/{exec_id}/result"),
        "/dead-letters".to_string(),
    ] {
        let (status, body) = get_json(&admin, &uri).await;
        assert_eq!(status, StatusCode::OK, "{uri}: {body}");
        let text = serde_json::to_string(&body).unwrap();
        assert!(text.contains(COLUMN_SECRET), "{uri} decodes: {text}");
        assert!(
            !text.contains("_harvest_codec_envelope"),
            "{uri} leaks no envelope: {text}"
        );
    }

    // Any other caller sees the stored envelope, never the plaintext.
    let other = build_column_app(&pool, &codecs, false);
    let (status, body) = get_json(&other, &format!("/workflows/{exec_id}/result")).await;
    assert_eq!(status, StatusCode::OK, "body: {body}");
    let text = serde_json::to_string(&body).unwrap();
    assert!(!text.contains(COLUMN_SECRET), "a non-admin read: {text}");
    assert!(
        text.contains("_harvest_codec_envelope"),
        "a non-admin read: {text}"
    );
}
