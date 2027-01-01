#![cfg(feature = "db")]
#![allow(clippy::unwrap_used, clippy::expect_used, clippy::too_many_lines)]

//! DB-backed integration tests for payload-codec key rotation and the lazy
//! re-encryption sweep — issue #948.
//!
//! # AC coverage map
//!
//! - **AC1** (`kid` in the envelope; kid-less rows resolve to the legacy key
//!   id) — [`a_kidless_pre_upgrade_row_is_swept_onto_the_active_key`] proves the
//!   stored-bytes half end to end. The unit tests in `payload_codec.rs` pin the
//!   envelope shape.
//! - **AC2** (a flip takes effect for all new writes, no restart window) —
//!   [`new_writes_land_under_the_new_key_immediately_after_a_flip`].
//! - **AC3** (decode resolves any registered key; mixed histories replay) —
//!   [`a_mixed_key_history_loads_transparently`].
//! - **AC4** (batched, rate-limitable, idempotent, resumable via a durable
//!   per-shard cursor) — [`the_sweep_is_batched_and_resumes_from_its_cursor`],
//!   [`a_zero_batch_size_disables_the_sweep`],
//!   [`re_running_the_sweep_rewrites_nothing`],
//!   [`flipping_the_active_key_starts_a_fresh_pass`].
//! - **AC5** (replay fidelity across the in-place mutation) —
//!   [`replay_fidelity_is_byte_identical_across_a_sweep`], plus
//!   [`a_stale_read_can_never_overwrite_a_committed_erasure`] for the CAS guard
//!   that keeps exception #3 from resurrecting what exception #2 destroyed.
//! - **AC6** (fail-closed retirement gate) —
//!   [`retirement_is_refused_while_rows_remain_and_succeeds_at_zero`] and
//!   [`retirement_fails_closed_on_an_unreachable_shard`].
//! - **AC7** (per-shard rows-remaining per key id; the sweep metric) —
//!   [`rotation_progress_reports_rows_per_key_id_and_the_cursor`] and
//!   [`the_sweep_records_the_reencrypted_metric`]. The HTTP route itself is
//!   covered in the plugin crate's `codec_rotation_admin_integration.rs`.
//! - **AC8** (composition with offload / erasure) —
//!   [`offload_envelopes_and_tombstones_survive_a_sweep_untouched`].
//! - **Issue #1825** (the production AES-256-GCM codec rotates and replays
//!   byte-identically) — [`replay_fidelity_is_byte_identical_across_a_sweep`]
//!   runs once with the XOR fixture codec and once with `AeadCodec`.
//! - **Issue #1251** (a sweep batch cannot commit a row under a key retired
//!   mid-batch) —
//!   [`a_batch_pinned_to_a_key_blocks_its_retirement_through_a_double_rotation`].
//! - **Issue #1257** (`write_cursor` is a compare-and-swap; DR fencing on the
//!   cursor writers) — [`a_stale_cursor_write_cannot_overwrite_newer_progress`],
//!   [`a_stale_rewind_cannot_decrease_rows_reencrypted`],
//!   [`a_deliberate_rewind_to_zero_always_applies`], and
//!   [`a_new_active_key_always_starts_a_fresh_pass`] cover the CAS guard.
//!   `cross_region_dr_tests.rs`'s `a_fenced_worker_cannot_advance_the_rotation_cursor`
//!   and `a_fenced_sweep_that_converts_nothing_still_fails_closed` cover the
//!   fencing.
//! - **Issue #1258** (the revalidation deadline is its own column, not
//!   `updated_at`) —
//!   [`an_ordinary_advancing_write_does_not_reset_the_revalidation_deadline`],
//!   [`a_busy_shard_still_revalidates_once_the_deadline_is_due`],
//!   [`a_fresh_pass_under_a_different_key_arms_its_own_deadline`], and
//!   [`a_claimed_idle_revalidation_still_bumps_updated_at`].
//!
//! # Issue #1244: the two structural fleet-wide preconditions
//!
//! - **Durable write fence, replacing operator attestation** —
//!   [`retirement_waits_for_the_staleness_window_even_at_a_zero_census`],
//!   [`retirement_via_the_structural_gate_refuses_a_purely_local_flip`]
//!   (the "another live writer" hazard), and
//!   [`retirement_recheck_catches_a_row_that_commits_after_the_first_zero_census`]
//!   (the "uncommitted append" hazard).
//! - **Reader-capability handshake before activation** —
//!   [`activation_is_refused_while_a_live_worker_cannot_read_the_keyed_envelope`],
//!   [`activation_succeeds_once_every_live_worker_advertises_the_keyed_envelope`],
//!   [`activation_ignores_a_worker_whose_heartbeat_is_stale`].
//! - **Bounded staleness** —
//!   [`refresh_active_codec_key_picks_up_a_fleet_wide_activation_from_another_process`].
//!
//! Runs against `HARVEST_TEST_DATABASE_URL` when set, otherwise against a
//! per-test Postgres container. Each test gets its own throwaway database,
//! because the rotation census is shard-wide by design.

use jiff_diesel::ToDiesel;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use autumn_harvest::aead_codec::{AeadCodec, DataKey};
use autumn_harvest::append_only::with_guard_off;
use autumn_harvest::codec_rotation::{
    FleetWriteFence, activate_codec_key, load_shard_rotation_progress,
    load_shard_rotation_progress_against, refresh_active_codec_key, retire_codec_key,
    sweep_codec_reencryption_once, write_cursor,
};
use autumn_harvest::erase::erasure_tombstone;
use autumn_harvest::error::HarvestError;
use autumn_harvest::event::WorkflowEvent;
use autumn_harvest::models::NewWorkflowExecution;
use autumn_harvest::payload_codec::{
    CODEC_ENVELOPE_KEY, CODEC_ENVELOPE_KID_KEY, CODEC_LEGACY_KEY_ID, CodecError, IdentityCodec,
    PayloadCodec, PayloadCodecs,
};
use autumn_harvest::shard::ShardedDbPool;
use autumn_harvest::store;
use autumn_harvest::telemetry::{MetricsRecorder, NoOpMetrics};
use autumn_harvest::testing::{ReplayStatus, WorkflowReplayer};
use autumn_harvest::types::{ExecutionId, ShardId};

use diesel::prelude::*;
use diesel_async::{AsyncConnection, AsyncPgConnection, RunQueryDsl, SimpleAsyncConnection};
use jiff::Timestamp;
use serde_json::{Value, json};
use testcontainers::{ContainerAsync, ImageExt};
use testcontainers_modules::postgres::Postgres;
use testcontainers_modules::testcontainers::runners::AsyncRunner;
use uuid::Uuid;

/// Commit `data` over row `row_id` as PII erasure does: under the `erase`
/// sanction, which the append-only guard requires (issue #1817).
async fn commit_as_erasure(conn: &mut AsyncPgConnection, row_id: i64, data: &Value) {
    use autumn_harvest::schema::harvest_events;
    conn.transaction::<_, diesel::result::Error, _>(async |c| {
        diesel::sql_query("SELECT set_config('harvest.sanctioned_event_rewrite', 'erase', true)")
            .execute(c)
            .await?;
        diesel::update(harvest_events::table.find(row_id))
            .set(harvest_events::event_data.eq(data))
            .execute(c)
            .await
    })
    .await
    .expect("an erasure commits under its sanction");
}

// ── codecs ───────────────────────────────────────────────────────────────────

/// Two instances differ only in key material. Rotation must cope with that
/// shape, so a key id cannot live in `codec_id`.
#[derive(Debug)]
struct XorCodec(u8);

impl PayloadCodec for XorCodec {
    fn codec_id(&self) -> &'static str {
        "xor"
    }
    fn encode(&self, raw: &[u8]) -> Result<Vec<u8>, CodecError> {
        Ok(raw.iter().map(|b| b ^ self.0).collect())
    }
    fn decode(&self, encoded: &[u8]) -> Result<Vec<u8>, CodecError> {
        Ok(encoded.iter().map(|b| b ^ self.0).collect())
    }
}

/// Counts `record_codec_reencrypted` calls so AC7's metric can be asserted
/// without a Prometheus scrape.
#[derive(Default)]
struct CountingMetrics {
    reencrypted: Mutex<Vec<(String, u64)>>,
}

impl MetricsRecorder for CountingMetrics {
    fn record_codec_reencrypted(&self, shard: &str, count: u64) {
        self.reencrypted
            .lock()
            .unwrap()
            .push((shard.to_string(), count));
    }
}

// ── harness ──────────────────────────────────────────────────────────────────

/// A migrated Postgres that no other test shares.
///
/// The rotation census counts every `harvest_events` row on the shard. So these
/// tests cannot share a database with anything else.
async fn setup_isolated_db() -> (String, Option<ContainerAsync<Postgres>>) {
    if let Ok(admin_url) = std::env::var("HARVEST_TEST_DATABASE_URL") {
        let db_name = format!("harvest_codec_rot_{}", Uuid::new_v4().simple());
        let mut admin = <AsyncPgConnection as AsyncConnection>::establish(&admin_url)
            .await
            .expect("HARVEST_TEST_DATABASE_URL must be reachable");
        admin
            .batch_execute(&format!("CREATE DATABASE \"{db_name}\""))
            .await
            .expect("create throwaway database");
        let url = swap_database(&admin_url, &db_name);
        let mut conn = <AsyncPgConnection as AsyncConnection>::establish(&url)
            .await
            .expect("connect to throwaway database");
        conn.batch_execute(autumn_harvest::full_migrations_sql())
            .await
            .expect("apply migrations");
        return (url, None);
    }
    let container = Postgres::default()
        .with_init_sql(autumn_harvest::full_migrations_sql().as_bytes().to_vec())
        .with_tag("16")
        .start()
        .await
        .expect("failed to start Postgres container");
    let host = container.get_host().await.expect("get host");
    let port = container.get_host_port_ipv4(5432).await.expect("get port");
    (
        format!("postgres://postgres:postgres@{host}:{port}/postgres"),
        Some(container),
    )
}

/// Replace the database component of a `postgres://` URL.
fn swap_database(url: &str, db_name: &str) -> String {
    let (base, _) = url.split_once('?').unwrap_or((url, ""));
    let cut = base.rfind('/').expect("a postgres URL has a database path");
    format!("{}/{db_name}", &base[..cut])
}

fn build_pool(url: &str) -> autumn_harvest::worker::DbPool {
    let manager =
        diesel_async::pooled_connection::AsyncDieselConnectionManager::<AsyncPgConnection>::new(
            url,
        );
    deadpool::managed::Pool::builder(manager)
        .max_size(4)
        .build()
        .expect("build pool")
}

async fn connect(url: &str) -> AsyncPgConnection {
    <AsyncPgConnection as AsyncConnection>::establish(url)
        .await
        .expect("connect")
}

async fn insert_execution(conn: &mut AsyncPgConnection, name: &str) -> ExecutionId {
    use autumn_harvest::schema::harvest_workflow_executions;
    let exec_id = ExecutionId::new();
    let row = NewWorkflowExecution {
        quota_key: None,
        continued_from_exec_id: None,
        first_exec_id: None,
        id: exec_id.as_uuid(),
        workflow_name: name,
        workflow_id: &Uuid::new_v4().to_string(),
        run_id: Uuid::new_v4(),
        shard_id: 0,
        input: json!({}).into(),
        parent_id: None,
        queue_name: "default",
        execution_timeout: None,
        deadline_at: None,
        chain_execution_timeout: None,
        chain_deadline_at: None,
        memo: None,
        search_attrs: None,
        assigned_build_id: None,
        parent_close_policy: None,
        owner: None,
        runbook_url: None,
        severity: None,
        context_headers: None,
        sla: None,
        sla_deadline_at: None,
        schedule_id: None,
        scheduled_for: None,
        workflow_attempt: 1,
        workflow_retry_policy: None,
        retry_of_exec_id: None,
        origin: None,
        completion_callbacks: None,
        start_source: None,
        start_source_ref: None,
        started_by: None,
        tenant: None,
    };
    diesel::insert_into(harvest_workflow_executions::table)
        .values(&row)
        .execute(conn)
        .await
        .expect("insert execution");
    exec_id
}

/// Append `events` encoded under `key_id`, restoring the previously active key
/// so a test can compose a genuinely mixed-key history.
async fn append_under_key(
    conn: &mut AsyncPgConnection,
    codecs: &PayloadCodecs,
    exec_id: ExecutionId,
    key_id: &str,
    start_id: i32,
    events: &[WorkflowEvent],
) {
    let restore = codecs.active_key_id();
    codecs.set_active_key(key_id).expect("activate for fixture");
    store::append_events_with_codecs(conn, exec_id, events, start_id, codecs)
        .await
        .expect("append events");
    codecs.set_active_key(&restore).expect("restore active key");
}

fn started(input: Value) -> WorkflowEvent {
    WorkflowEvent::WorkflowStarted {
        input,
        timestamp: Timestamp::now(),
        last_completion_result: None,
        last_error: None,
        scheduled_time: None,
    }
}

const fn completed(output: Value) -> WorkflowEvent {
    WorkflowEvent::WorkflowCompleted { output }
}

/// A registry holding `k1` (outgoing) and `k2` (incoming), active on `k1`.
fn two_key_registry() -> PayloadCodecs {
    let codecs = PayloadCodecs::default();
    codecs
        .register_key("k1", Arc::new(XorCodec(0x11)))
        .expect("register k1");
    codecs
        .register_key("k2", Arc::new(XorCodec(0x22)))
        .expect("register k2");
    codecs.set_active_key("k1").expect("activate k1");
    codecs
}

/// As [`two_key_registry`], with AES-256-GCM codecs (issue #1825).
fn two_aead_key_registry() -> PayloadCodecs {
    let codecs = PayloadCodecs::default();
    for (key_id, byte) in [("k1", 0x11), ("k2", 0x22)] {
        let key = DataKey::from_bytes(&[byte; 32]).expect("data key");
        AeadCodec::new(key_id, &key)
            .expect("aead codec")
            .register_with(&codecs)
            .expect("register");
    }
    codecs.set_active_key("k1").expect("activate k1");
    codecs
}

async fn raw_event_data(conn: &mut AsyncPgConnection, exec_id: ExecutionId) -> Vec<Value> {
    use autumn_harvest::schema::harvest_events;
    harvest_events::table
        .filter(harvest_events::workflow_exec_id.eq(exec_id.as_uuid()))
        .order(harvest_events::event_id.asc())
        .select(harvest_events::event_data)
        .load::<Value>(conn)
        .await
        .expect("load raw events")
}

async fn cursor_row_count(conn: &mut AsyncPgConnection) -> i64 {
    #[derive(diesel::QueryableByName)]
    struct Count {
        #[diesel(sql_type = diesel::sql_types::BigInt)]
        n: i64,
    }
    let row: Count =
        diesel::sql_query("SELECT COUNT(*)::BIGINT AS n FROM harvest_codec_rotation_cursor")
            .get_result(conn)
            .await
            .expect("count cursor rows");
    row.n
}

/// A shard's raw cursor row, unfiltered by active key.
///
/// [`load_shard_rotation_progress`] only reports a cursor that matches the
/// caller's active key. A CAS test needs the stored row regardless of which
/// key it names, so it reads the table directly instead.
struct CursorSnapshot {
    active_key_id: String,
    last_event_id: i64,
    rows_reencrypted: i64,
    unresolved_rows: i64,
}

async fn cursor_row(conn: &mut AsyncPgConnection, shard_id: i32) -> Option<CursorSnapshot> {
    #[derive(diesel::QueryableByName)]
    struct Row {
        #[diesel(sql_type = diesel::sql_types::Text)]
        active_key_id: String,
        #[diesel(sql_type = diesel::sql_types::BigInt)]
        last_event_id: i64,
        #[diesel(sql_type = diesel::sql_types::BigInt)]
        rows_reencrypted: i64,
        #[diesel(sql_type = diesel::sql_types::BigInt)]
        unresolved_rows: i64,
    }
    let rows: Vec<Row> = diesel::sql_query(
        "SELECT active_key_id, last_event_id, rows_reencrypted, unresolved_rows \
         FROM harvest_codec_rotation_cursor WHERE shard_id = $1",
    )
    .bind::<diesel::sql_types::Integer, _>(shard_id)
    .load(conn)
    .await
    .expect("load cursor row");
    rows.into_iter().next().map(|r| CursorSnapshot {
        active_key_id: r.active_key_id,
        last_event_id: r.last_event_id,
        rows_reencrypted: r.rows_reencrypted,
        unresolved_rows: r.unresolved_rows,
    })
}

/// `harvest_codec_key_state.state` for `key_id`, or `None` when no row exists.
async fn key_state(conn: &mut AsyncPgConnection, key_id: &str) -> Option<String> {
    #[derive(diesel::QueryableByName)]
    struct State {
        #[diesel(sql_type = diesel::sql_types::Text)]
        state: String,
    }
    let rows: Vec<State> =
        diesel::sql_query("SELECT state FROM harvest_codec_key_state WHERE key_id = $1")
            .bind::<diesel::sql_types::Text, _>(key_id)
            .load(conn)
            .await
            .expect("load key state");
    rows.into_iter().next().map(|r| r.state)
}

fn kid_of(event_data: &Value, field: &str) -> Option<String> {
    event_data["data"][field][CODEC_ENVELOPE_KID_KEY]
        .as_str()
        .map(str::to_string)
}

// ── AC1 / AC4: the sweep converts stored history ─────────────────────────────

#[tokio::test]
async fn a_kidless_pre_upgrade_row_is_swept_onto_the_active_key() {
    let (url, _c) = setup_isolated_db().await;
    let mut conn = connect(&url).await;

    // A pre-#948 deployment: one codec, registered under the legacy key id, so
    // its envelopes carry no `kid` at all.
    let codecs = PayloadCodecs::default();
    codecs
        .register_key(CODEC_LEGACY_KEY_ID, Arc::new(XorCodec(0x11)))
        .expect("register legacy");
    let exec_id = insert_execution(&mut conn, "rotate_me").await;
    append_under_key(
        &mut conn,
        &codecs,
        exec_id,
        CODEC_LEGACY_KEY_ID,
        0,
        &[started(json!({"user": "alice"}))],
    )
    .await;
    let before = raw_event_data(&mut conn, exec_id).await;
    assert_eq!(
        kid_of(&before[0], "input"),
        None,
        "the fixture really is a kid-less pre-upgrade row"
    );

    codecs
        .register_key("k2", Arc::new(XorCodec(0x22)))
        .expect("register k2");
    codecs.set_active_key("k2").expect("activate k2");
    let swept = sweep_codec_reencryption_once(&mut conn, 0, &codecs, 100, &NoOpMetrics)
        .await
        .expect("sweep");

    assert_eq!(swept, 1);
    let after = raw_event_data(&mut conn, exec_id).await;
    assert_eq!(kid_of(&after[0], "input"), Some("k2".to_string()));
    // And the plaintext survived the trip.
    let history = store::load_history_with_codecs(&mut conn, exec_id, &codecs)
        .await
        .expect("load history");
    match &history.events[0] {
        WorkflowEvent::WorkflowStarted { input, .. } => {
            assert_eq!(*input, json!({"user": "alice"}));
        }
        other => panic!("unexpected event: {other:?}"),
    }
}

#[tokio::test]
async fn new_writes_land_under_the_new_key_immediately_after_a_flip() {
    // AC2: no restart-ordering window. The registry clone handed to the write
    // path was taken BEFORE the flip.
    let (url, _c) = setup_isolated_db().await;
    let mut conn = connect(&url).await;
    let codecs = two_key_registry();
    let captured_at_boot = codecs.clone();

    let exec_id = insert_execution(&mut conn, "flip").await;
    store::append_events_with_codecs(
        &mut conn,
        exec_id,
        &[started(json!({"n": 1}))],
        0,
        &captured_at_boot,
    )
    .await
    .expect("append pre-flip");

    codecs.set_active_key("k2").expect("flip to k2");

    store::append_events_with_codecs(
        &mut conn,
        exec_id,
        &[completed(json!({"n": 2}))],
        1,
        &captured_at_boot,
    )
    .await
    .expect("append post-flip");

    let rows = raw_event_data(&mut conn, exec_id).await;
    assert_eq!(kid_of(&rows[0], "input"), Some("k1".to_string()));
    assert_eq!(
        kid_of(&rows[1], "output"),
        Some("k2".to_string()),
        "a write through a pre-flip clone must still use the new key"
    );
}

#[tokio::test]
async fn a_mixed_key_history_loads_transparently() {
    // AC3.
    let (url, _c) = setup_isolated_db().await;
    let mut conn = connect(&url).await;
    let codecs = two_key_registry();
    let exec_id = insert_execution(&mut conn, "mixed").await;

    append_under_key(
        &mut conn,
        &codecs,
        exec_id,
        "k1",
        0,
        &[started(json!({"first": true}))],
    )
    .await;
    append_under_key(
        &mut conn,
        &codecs,
        exec_id,
        "k2",
        1,
        &[completed(json!({"second": true}))],
    )
    .await;

    let history = store::load_history_with_codecs(&mut conn, exec_id, &codecs)
        .await
        .expect("mixed-key history must load");
    assert_eq!(history.events.len(), 2);
    match (&history.events[0], &history.events[1]) {
        (
            WorkflowEvent::WorkflowStarted { input, .. },
            WorkflowEvent::WorkflowCompleted { output, .. },
        ) => {
            assert_eq!(*input, json!({"first": true}));
            assert_eq!(*output, json!({"second": true}));
        }
        other => panic!("unexpected history: {other:?}"),
    }
}

#[tokio::test]
async fn the_sweep_is_batched_and_resumes_from_its_cursor() {
    // AC4: bounded per call, and the durable cursor makes the next call pick up
    // exactly where the last one stopped.
    let (url, _c) = setup_isolated_db().await;
    let mut conn = connect(&url).await;
    let codecs = two_key_registry();
    let exec_id = insert_execution(&mut conn, "batched").await;
    let events: Vec<WorkflowEvent> = (0..5).map(|i| started(json!({ "i": i }))).collect();
    append_under_key(&mut conn, &codecs, exec_id, "k1", 0, &events).await;
    codecs.set_active_key("k2").expect("flip");

    let first = sweep_codec_reencryption_once(&mut conn, 0, &codecs, 2, &NoOpMetrics)
        .await
        .expect("batch 1");
    assert_eq!(first, 2, "the batch limit really bounds the work");

    let progress = load_shard_rotation_progress(&mut conn, 0, &codecs)
        .await
        .expect("progress");
    let cursor = progress.cursor.expect("a cursor row exists after a batch");
    assert!(cursor.last_event_id > 0);
    assert_eq!(cursor.rows_reencrypted, 2);
    assert_eq!(progress.rows_by_key_id.get("k1"), Some(&3));
    assert_eq!(progress.rows_by_key_id.get("k2"), Some(&2));

    let second = sweep_codec_reencryption_once(&mut conn, 0, &codecs, 2, &NoOpMetrics)
        .await
        .expect("batch 2");
    let third = sweep_codec_reencryption_once(&mut conn, 0, &codecs, 2, &NoOpMetrics)
        .await
        .expect("batch 3");
    assert_eq!(
        second + third,
        3,
        "the remaining rows convert across batches"
    );

    let done = load_shard_rotation_progress(&mut conn, 0, &codecs)
        .await
        .expect("progress");
    assert_eq!(done.rows_remaining(), 0);
    assert_eq!(done.rows_by_key_id.get("k2"), Some(&5));
}

#[tokio::test]
async fn a_zero_batch_size_disables_the_sweep() {
    // AC4: rate-limitable, down to "off", with no redeploy.
    let (url, _c) = setup_isolated_db().await;
    let mut conn = connect(&url).await;
    let codecs = two_key_registry();
    let exec_id = insert_execution(&mut conn, "throttled").await;
    append_under_key(
        &mut conn,
        &codecs,
        exec_id,
        "k1",
        0,
        &[started(json!({"a": 1}))],
    )
    .await;
    codecs.set_active_key("k2").expect("flip");

    let swept = sweep_codec_reencryption_once(&mut conn, 0, &codecs, 0, &NoOpMetrics)
        .await
        .expect("sweep");

    assert_eq!(swept, 0);
    let rows = raw_event_data(&mut conn, exec_id).await;
    assert_eq!(kid_of(&rows[0], "input"), Some("k1".to_string()));
}

#[tokio::test]
async fn a_converted_shard_stops_rewriting_its_cursor_every_tick() {
    // On a fully-converted shard the batch query returns nothing. The pass is
    // already stamped complete, and the computed cursor equals the stored one.
    // The sweep still upserted it on every scanner tick. A deployment that
    // keeps a keyed codec configured then gets unbounded WAL and dead tuples
    // per shard. Its `updated_at` also reads as active while no work happens.
    //
    // `updated_at` moves only when the row is written, so the test pins it.
    let (url, _c) = setup_isolated_db().await;
    let mut conn = connect(&url).await;
    let codecs = two_key_registry();
    let exec_id = insert_execution(&mut conn, "cursor_churn").await;
    append_under_key(
        &mut conn,
        &codecs,
        exec_id,
        "k1",
        0,
        &[started(json!({"a": 1}))],
    )
    .await;
    codecs.set_active_key("k2").expect("flip");

    // First pass converts the row and completes.
    sweep_codec_reencryption_once(&mut conn, 0, &codecs, 100, &NoOpMetrics)
        .await
        .expect("first sweep");
    let first = load_shard_rotation_progress(&mut conn, 0, &codecs)
        .await
        .expect("progress")
        .cursor
        .expect("cursor written");
    assert!(
        first.completed_at.is_some(),
        "a pass that converted everything must be stamped complete"
    );

    // A later tick over a converted shard must not touch the row at all.
    sweep_codec_reencryption_once(&mut conn, 0, &codecs, 100, &NoOpMetrics)
        .await
        .expect("idle sweep");
    let second = load_shard_rotation_progress(&mut conn, 0, &codecs)
        .await
        .expect("progress")
        .cursor
        .expect("cursor still there");

    assert_eq!(
        first.updated_at, second.updated_at,
        "an idle tick on a converted shard must not rewrite the cursor; \
         updated_at moving means the row was upserted for nothing"
    );
    assert_eq!(first.last_event_id, second.last_event_id);
    assert_eq!(first.rows_reencrypted, second.rows_reencrypted);
}

#[tokio::test]
async fn re_running_the_sweep_rewrites_nothing() {
    // AC4: idempotent.
    let (url, _c) = setup_isolated_db().await;
    let mut conn = connect(&url).await;
    let codecs = two_key_registry();
    let exec_id = insert_execution(&mut conn, "idempotent").await;
    append_under_key(
        &mut conn,
        &codecs,
        exec_id,
        "k1",
        0,
        &[started(json!({"a": 1}))],
    )
    .await;
    codecs.set_active_key("k2").expect("flip");

    assert_eq!(
        sweep_codec_reencryption_once(&mut conn, 0, &codecs, 100, &NoOpMetrics)
            .await
            .expect("sweep 1"),
        1
    );
    let after_first = raw_event_data(&mut conn, exec_id).await;

    assert_eq!(
        sweep_codec_reencryption_once(&mut conn, 0, &codecs, 100, &NoOpMetrics)
            .await
            .expect("sweep 2"),
        0
    );
    assert_eq!(
        raw_event_data(&mut conn, exec_id).await,
        after_first,
        "a re-run leaves the stored bytes byte-identical"
    );
}

#[tokio::test]
async fn flipping_the_active_key_starts_a_fresh_pass() {
    // AC4: the cursor is keyed on (shard, active_key_id), so a second rotation
    // rescans from the start with no reset step to forget.
    let (url, _c) = setup_isolated_db().await;
    let mut conn = connect(&url).await;
    let codecs = two_key_registry();
    codecs
        .register_key("k3", Arc::new(XorCodec(0x33)))
        .expect("register k3");
    let exec_id = insert_execution(&mut conn, "twice").await;
    append_under_key(
        &mut conn,
        &codecs,
        exec_id,
        "k1",
        0,
        &[started(json!({"a": 1}))],
    )
    .await;

    codecs.set_active_key("k2").expect("flip to k2");
    assert_eq!(
        sweep_codec_reencryption_once(&mut conn, 0, &codecs, 100, &NoOpMetrics)
            .await
            .expect("sweep onto k2"),
        1
    );

    codecs.set_active_key("k3").expect("flip to k3");
    assert_eq!(
        sweep_codec_reencryption_once(&mut conn, 0, &codecs, 100, &NoOpMetrics)
            .await
            .expect("sweep onto k3"),
        1,
        "the second rotation must rescan from the start of the shard"
    );
    let rows = raw_event_data(&mut conn, exec_id).await;
    assert_eq!(kid_of(&rows[0], "input"), Some("k3".to_string()));
}

// ── AC5: the fidelity proof behind sanctioned exception #3 ───────────────────

/// Runs the fidelity proof with the XOR fixture codec and with the
/// production AES-256-GCM codec (issue #1825).
#[tokio::test]
async fn replay_fidelity_is_byte_identical_across_a_sweep() {
    assert_replay_fidelity_across_a_sweep("xor", two_key_registry()).await;
    assert_replay_fidelity_across_a_sweep("aes-256-gcm", two_aead_key_registry()).await;
}

/// Replay a fixture history, sweep it from `k1` onto `k2`, and replay again.
///
/// `codec_id` names the codec that `codecs` holds. The stored rows must carry
/// it, so the run cannot pass on another codec.
async fn assert_replay_fidelity_across_a_sweep(codec_id: &str, codecs: PayloadCodecs) {
    let (url, _c) = setup_isolated_db().await;
    let mut conn = connect(&url).await;
    let exec_id = insert_execution(&mut conn, "fidelity_workflow").await;
    append_under_key(
        &mut conn,
        &codecs,
        exec_id,
        "k1",
        0,
        &[
            started(json!({"user": "alice", "amounts": [1, 2, 3]})),
            completed(json!({"ok": true, "nested": {"k": null}})),
        ],
    )
    .await;
    // Issue #1979: the execution row's codec columns ride the same sweep.
    let column_plaintext = [
        json!({"user": "alice", "amounts": [1, 2, 3]}),
        json!({"ok": true, "nested": {"k": null}}),
        json!({"note": "memo"}),
    ];
    diesel::sql_query(
        "UPDATE harvest_workflow_executions SET input = $1, output = $2, memo = $3 WHERE id = $4",
    )
    .bind::<diesel::sql_types::Jsonb, _>(encode_under(&codecs, "k1", &column_plaintext[0]))
    .bind::<diesel::sql_types::Jsonb, _>(encode_under(&codecs, "k1", &column_plaintext[1]))
    .bind::<diesel::sql_types::Jsonb, _>(encode_under(&codecs, "k1", &column_plaintext[2]))
    .bind::<diesel::sql_types::Uuid, _>(exec_id.as_uuid())
    .execute(&mut conn)
    .await
    .expect("encode execution columns");

    let before = store::load_history_with_codecs(&mut conn, exec_id, &codecs)
        .await
        .expect("history before");
    let before_json = serde_json::to_string(&before.events).expect("serialize before");
    let report_before = WorkflowReplayer::new()
        .register_fn("fidelity_workflow", |_ctx, input| {
            Box::pin(async move { Ok(json!({"ok": true, "nested": {"k": null}, "echo": input})) })
        })
        .replay_from_events(before.events.clone())
        .await;
    assert!(
        matches!(report_before.status, ReplayStatus::ReplaySucceeded),
        "{codec_id}: pre-sweep replay must succeed:\n{report_before}"
    );
    assert_stored_fields(&mut conn, exec_id, codec_id, "k1").await;

    codecs.set_active_key("k2").expect("flip");
    assert_eq!(
        sweep_codec_reencryption_once(&mut conn, 0, &codecs, 100, &NoOpMetrics)
            .await
            .expect("sweep"),
        5,
        "{codec_id}: the sweep rewrote two events and three execution columns"
    );
    assert_stored_fields(&mut conn, exec_id, codec_id, "k2").await;
    let cells = codec_cells(&mut conn).await;
    assert_eq!(cells.len(), 3, "{codec_id}: input, output and memo");
    for ((column, value), plaintext) in cells.iter().zip(&column_plaintext) {
        assert_eq!(value["codec_id"], codec_id, "{codec_id}: {column}");
        assert_eq!(
            autumn_harvest::payload_codec::codec_envelope_key_id(value),
            Some("k2"),
            "{codec_id}: {column}"
        );
        assert_eq!(
            &codecs.decode_column(value).expect("decode column"),
            plaintext,
            "{codec_id}: {column} plaintext is byte-identical"
        );
    }

    let after = store::load_history_with_codecs(&mut conn, exec_id, &codecs)
        .await
        .expect("history after");
    let after_json = serde_json::to_string(&after.events).expect("serialize after");
    assert_eq!(
        before_json, after_json,
        "{codec_id}: the DECODED history must be byte-identical across the in-place mutation"
    );

    let report_after = WorkflowReplayer::new()
        .register_fn("fidelity_workflow", |_ctx, input| {
            Box::pin(async move { Ok(json!({"ok": true, "nested": {"k": null}, "echo": input})) })
        })
        .replay_from_events(after.events)
        .await;
    assert!(
        matches!(report_after.status, ReplayStatus::ReplaySucceeded),
        "{codec_id}: post-sweep replay must succeed:\n{report_after}"
    );
}

/// Assert that both stored payload fields use `codec_id` under `kid`.
async fn assert_stored_fields(
    conn: &mut AsyncPgConnection,
    exec_id: ExecutionId,
    codec_id: &str,
    kid: &str,
) {
    let rows = raw_event_data(conn, exec_id).await;
    for (row, field) in rows.iter().zip(["input", "output"]) {
        assert_eq!(
            row["data"][field]["codec_id"], codec_id,
            "{codec_id}: {field}"
        );
        assert_eq!(
            kid_of(row, field).as_deref(),
            Some(kid),
            "{codec_id}: {field}"
        );
    }
}

// ── issue #1243: the production start path must honor a builder-configured
// codec, not the identity default ────────────────────────────────────────────

#[tokio::test]
async fn a_builder_configured_codec_encrypts_the_start_input_and_replay_round_trips_it() {
    // Drives the real production start entry point
    // (`execution::start_or_load_workflow_execution_collect_with_codecs`).
    // The codec is configured the way an embedder actually configures one,
    // via `HarvestBuilder::payload_codec_key`. Other tests in this file call
    // `store::append_events_with_codecs` directly instead.
    // `WorkflowStarted.input` is the first event of every execution; before
    // issue #1243 it always went through the identity registry.
    let (url, _c) = setup_isolated_db().await;
    let mut conn = connect(&url).await;

    let builder = autumn_harvest::HarvestBuilder::new().payload_codec_key("k1", XorCodec(0x11));
    let codecs = builder.payload_codecs().clone();

    let exec_id = ExecutionId::new();
    let params = autumn_harvest::execution::StartWorkflowParams {
        workflow_name: "codec_boundary_wf",
        workflow_id: "codec-boundary-1",
        exec_id,
        input: json!({"ssn": "111-22-3333"}).into(),
        parent_id: None,
        queue_name: "default",
        execution_timeout: None,
        memo: None,
        search_attrs: None,
        reuse_policy: autumn_harvest::types::WorkflowIdReusePolicy::AllowDuplicate,
        conflict_policy: autumn_harvest::types::WorkflowIdConflictPolicy::Unspecified,
        trace_context: None,
        max_execution_timeout_ceiling: None,
        chain_execution_timeout: None,
        max_workflow_chain_timeout_ceiling: None,
        inherited_chain_deadline_at: None,
        concurrency_key: None,
        concurrency_limit: None,
        concurrency_on_conflict: autumn_harvest::concurrency::ConcurrencyOnConflict::Defer,
        priority: autumn_harvest::types::Priority::default(),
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
    };

    autumn_harvest::execution::start_or_load_workflow_execution_collect_with_codecs(
        &mut conn, params, false, false, None, None, &codecs,
    )
    .await
    .expect("start with a configured codec");

    // Ciphertext on disk: the raw row must carry a keyed envelope, not plaintext.
    let raw = raw_event_data(&mut conn, exec_id).await;
    assert_eq!(
        kid_of(&raw[0], "input"),
        Some("k1".to_string()),
        "WorkflowStarted.input must be a keyed codec envelope on disk: {:?}",
        raw[0]
    );

    // Replay round-trips: decoding through the same registry recovers the input.
    let history = store::load_history_with_codecs(&mut conn, exec_id, &codecs)
        .await
        .expect("load history");
    match &history.events[0] {
        WorkflowEvent::WorkflowStarted { input, .. } => {
            assert_eq!(*input, json!({"ssn": "111-22-3333"}));
        }
        other => panic!("unexpected event: {other:?}"),
    }
    let report = WorkflowReplayer::new()
        .register_fn("codec_boundary_wf", |_ctx, input| {
            Box::pin(async move { Ok(input) })
        })
        .replay_from_events(history.events)
        .await;
    assert!(
        matches!(report.status, ReplayStatus::ReplaySucceeded),
        "replay must succeed decoding through the configured registry:\n{report}"
    );
}

// ── issue #1243 review: continue-as-new must not double-encode a carried
// `last_completion_result` ──────────────────────────────────────────────────

#[tokio::test]
#[allow(clippy::significant_drop_tightening)] // The persist borrows `persistence`.
async fn continue_as_new_decodes_the_carried_codec_envelope_before_reencoding_it() {
    // `persist_workflow_continue_as_new` forwards the predecessor's STORED
    // `last_completion_result` verbatim (issue #524), to preserve scheduled
    // carryover across a fork without re-resolving it. Under a real codec that
    // stored value is already a ciphertext envelope. Encoding it again on the
    // successor's write would wrap ciphertext in ciphertext. Replay would
    // then decode only the outer layer and hand workflow code a codec
    // envelope instead of the real prior output.
    use std::time::Duration;

    use autumn_harvest::models::TaskQueueItem;
    use autumn_harvest::queue::{self, EnqueueParams, TaskType};
    use autumn_harvest::schema::{harvest_task_queue, harvest_workflow_executions};
    use autumn_harvest::worker::{
        HandlerRegistry, WorkflowTaskPersistence, persist_workflow_continue_as_new,
    };

    let (url, _c) = setup_isolated_db().await;
    let mut conn = connect(&url).await;

    let codecs = PayloadCodecs::default();
    codecs
        .register_key("k1", Arc::new(XorCodec(0x11)))
        .expect("register k1");
    codecs.set_active_key("k1").expect("activate k1");

    let secret_output = json!({"secret": "prior-output"});
    let exec_id = insert_execution(&mut conn, "cx1243_continue_as_new").await;
    store::append_events_with_codecs(
        &mut conn,
        exec_id,
        &[WorkflowEvent::WorkflowStarted {
            input: json!({}),
            timestamp: Timestamp::now(),
            last_completion_result: Some(secret_output.clone()),
            last_error: None,
            scheduled_time: None,
        }],
        0,
        &codecs,
    )
    .await
    .expect("append predecessor WorkflowStarted");

    let mut enqueue = EnqueueParams::new("default", TaskType::Workflow, json!({}));
    enqueue.workflow_exec_id = Some(exec_id.as_uuid());
    enqueue.scheduled_at = Timestamp::now() - jiff::SignedDuration::from_secs(5);
    queue::enqueue(&mut conn, &enqueue)
        .await
        .expect("enqueue task");
    diesel::update(
        harvest_task_queue::table
            .filter(harvest_task_queue::workflow_exec_id.eq(Some(exec_id.as_uuid()))),
    )
    .set((
        harvest_task_queue::state.eq("RUNNING"),
        harvest_task_queue::worker_id.eq(Some("worker-a")),
        harvest_task_queue::started_at.eq(Some(Timestamp::now()).to_diesel()),
    ))
    .execute(&mut conn)
    .await
    .expect("claim task");
    let task = harvest_task_queue::table
        .filter(harvest_task_queue::workflow_exec_id.eq(Some(exec_id.as_uuid())))
        .select(TaskQueueItem::as_select())
        .first(&mut conn)
        .await
        .expect("load claimed task");
    let execution = harvest_workflow_executions::table
        .find(exec_id.as_uuid())
        .select(autumn_harvest::models::WorkflowExecution::as_select())
        .first(&mut conn)
        .await
        .expect("reload execution");

    let registry = HandlerRegistry::new(Vec::new(), Vec::new()).with_payload_codecs(codecs.clone());
    // `carryover_result: None` forces the raw-carryover path under test --
    // the decoded fallback is not exercised here.
    let persistence = WorkflowTaskPersistence::new_for_test(
        &task,
        "worker-a",
        exec_id,
        1,
        Duration::ZERO,
        None,
        None,
        None,
    );
    let redirected_to_failure = persist_workflow_continue_as_new(
        &mut conn,
        &registry,
        persistence,
        &execution,
        json!({}),
        None,
    )
    .await
    .expect("continue-as-new persists");
    assert!(
        !redirected_to_failure,
        "a same-type continuation with no target constraints must create a successor, \
         not redirect to a terminal failure"
    );

    let predecessor_history = store::load_history_with_codecs(&mut conn, exec_id, &codecs)
        .await
        .expect("load predecessor history");
    let new_exec_id = predecessor_history
        .events
        .iter()
        .find_map(|e| match e {
            WorkflowEvent::WorkflowContinuedAsNew { new_exec_id, .. } => Some(*new_exec_id),
            _ => None,
        })
        .expect("predecessor must carry a WorkflowContinuedAsNew marker");

    let successor_history = store::load_history_with_codecs(&mut conn, new_exec_id, &codecs)
        .await
        .expect("load successor history");
    match &successor_history.events[0] {
        WorkflowEvent::WorkflowStarted {
            last_completion_result,
            ..
        } => {
            assert_eq!(
                *last_completion_result,
                Some(secret_output),
                "the successor must see the real prior output, not a codec envelope"
            );
        }
        other => panic!("unexpected successor event: {other:?}"),
    }
}

#[tokio::test]
async fn an_erasure_tombstone_committed_before_the_sweep_is_never_overwritten() {
    // The ordinary (non-racing) half: a row already tombstoned carries no
    // ciphertext, so the sweep skips it outright. The racing half — a sweep
    // that read the row BEFORE the tombstone committed — is
    // [`a_stale_read_can_never_overwrite_a_committed_erasure`] below.
    use autumn_harvest::schema::harvest_events;

    let (url, _c) = setup_isolated_db().await;
    let mut conn = connect(&url).await;
    let codecs = two_key_registry();
    let exec_id = insert_execution(&mut conn, "raced").await;
    append_under_key(
        &mut conn,
        &codecs,
        exec_id,
        "k1",
        0,
        &[started(json!({"ssn": "123-45-6789"}))],
    )
    .await;
    codecs.set_active_key("k2").expect("flip");

    // Simulate the interleaving: the row changes under the sweep between its
    // read and its write. Tombstoning it directly is exactly what erase.rs does.
    let row_id: i64 = harvest_events::table
        .filter(harvest_events::workflow_exec_id.eq(exec_id.as_uuid()))
        .select(harvest_events::id)
        .first(&mut conn)
        .await
        .expect("row id");
    let mut tombstoned: Value = harvest_events::table
        .find(row_id)
        .select(harvest_events::event_data)
        .first(&mut conn)
        .await
        .expect("row");
    tombstoned["data"]["input"] = erasure_tombstone();
    commit_as_erasure(&mut conn, row_id, &tombstoned).await;

    let swept = sweep_codec_reencryption_once(&mut conn, 0, &codecs, 100, &NoOpMetrics)
        .await
        .expect("sweep");

    assert_eq!(swept, 0, "there is nothing left to rotate on a tombstone");
    let after = raw_event_data(&mut conn, exec_id).await;
    assert_eq!(
        after[0]["data"]["input"],
        erasure_tombstone(),
        "the erasure tombstone must survive the sweep"
    );
}

#[tokio::test]
async fn a_stale_read_can_never_overwrite_a_committed_erasure() {
    // The compare-and-swap guard itself, exercised directly. The batch sweep
    // entry point cannot express this interleaving. The sweep reads a row. A
    // PII erasure (#495) tombstones it and COMMITS. Only then does the sweep
    // try to write its re-encrypted copy back. Without the CAS, that write
    // resurrects payload data that the erasure just destroyed. The CAS exists
    // to prevent exactly that.
    use autumn_harvest::codec_rotation::{compare_and_swap_event, reencrypt_event_payload_fields};
    use autumn_harvest::schema::harvest_events;

    let (url, _c) = setup_isolated_db().await;
    let mut conn = connect(&url).await;
    let codecs = two_key_registry();
    let exec_id = insert_execution(&mut conn, "cas").await;
    append_under_key(
        &mut conn,
        &codecs,
        exec_id,
        "k1",
        0,
        &[started(json!({"ssn": "123-45-6789"}))],
    )
    .await;
    codecs.set_active_key("k2").expect("flip");

    let row_id: i64 = harvest_events::table
        .filter(harvest_events::workflow_exec_id.eq(exec_id.as_uuid()))
        .select(harvest_events::id)
        .first(&mut conn)
        .await
        .expect("row id");

    // 1. The sweep reads the row and prepares its re-encrypted copy.
    let stale: Value = harvest_events::table
        .find(row_id)
        .select(harvest_events::event_data)
        .first(&mut conn)
        .await
        .expect("stale read");
    let mut candidate = stale.clone();
    let outcome = reencrypt_event_payload_fields(&codecs, &mut candidate).expect("reencrypt");
    assert!(outcome.changed(), "the sweep really did produce a rewrite");

    // 2. An erasure tombstones the row and commits, under the sweep.
    let mut tombstoned = stale.clone();
    tombstoned["data"]["input"] = erasure_tombstone();
    commit_as_erasure(&mut conn, row_id, &tombstoned).await;

    // 3. The sweep's write must lose.
    let swapped = compare_and_swap_event(
        &mut conn,
        autumn_harvest::types::ShardId::new(0),
        row_id,
        &stale,
        &candidate,
    )
    .await
    .expect("cas");

    assert!(!swapped, "a stale compare-and-swap must not take effect");
    let after = raw_event_data(&mut conn, exec_id).await;
    assert_eq!(
        after[0]["data"]["input"],
        erasure_tombstone(),
        "the erasure must survive; ciphertext must never be resurrected"
    );
}

// ── AC8: composition with offload and erasure ────────────────────────────────

#[tokio::test]
async fn offload_envelopes_and_tombstones_survive_a_sweep_untouched() {
    use autumn_harvest::schema::harvest_events;

    let (url, _c) = setup_isolated_db().await;
    let mut conn = connect(&url).await;
    let codecs = two_key_registry();
    let exec_id = insert_execution(&mut conn, "composed").await;
    append_under_key(
        &mut conn,
        &codecs,
        exec_id,
        "k1",
        0,
        &[started(json!({"a": 1})), completed(json!({"b": 2}))],
    )
    .await;

    let ids: Vec<i64> = harvest_events::table
        .filter(harvest_events::workflow_exec_id.eq(exec_id.as_uuid()))
        .order(harvest_events::event_id.asc())
        .select(harvest_events::id)
        .load(&mut conn)
        .await
        .expect("ids");

    // Row 0's payload becomes an offload reference envelope; row 1's becomes an
    // erasure tombstone.
    let offload_envelope = json!({
        "_harvest_offload_envelope": 1,
        "store_id": "mem",
        "key": "blob/abc",
        "len": 4096,
        "checksum": "deadbeef",
    });
    for (row_id, field, replacement) in [
        (ids[0], "input", offload_envelope.clone()),
        (ids[1], "output", erasure_tombstone()),
    ] {
        let mut data: Value = harvest_events::table
            .find(row_id)
            .select(harvest_events::event_data)
            .first(&mut conn)
            .await
            .expect("row");
        data["data"][field] = replacement;
        with_guard_off(&mut conn, async |c| {
            diesel::update(harvest_events::table.find(row_id))
                .set(harvest_events::event_data.eq(&data))
                .execute(c)
                .await
        })
        .await
        .expect("update");
    }

    codecs.set_active_key("k2").expect("flip");
    let swept = sweep_codec_reencryption_once(&mut conn, 0, &codecs, 100, &NoOpMetrics)
        .await
        .expect("sweep");

    assert_eq!(swept, 0, "neither field carries rotatable ciphertext");
    let after = raw_event_data(&mut conn, exec_id).await;
    assert_eq!(
        after[0]["data"]["input"], offload_envelope,
        "the offload reference envelope is passed through, never double-encrypted"
    );
    assert_eq!(after[1]["data"]["output"], erasure_tombstone());
    let progress = load_shard_rotation_progress(&mut conn, 0, &codecs)
        .await
        .expect("progress");
    assert_eq!(
        progress.rows_remaining(),
        0,
        "rows with no ciphertext must not block retirement forever"
    );
}

// ── AC6: the fail-closed retirement gate ─────────────────────────────────────

#[tokio::test]
async fn retirement_is_refused_while_rows_remain_and_succeeds_at_zero() {
    let (url, _c) = setup_isolated_db().await;
    let mut conn = connect(&url).await;
    let codecs = two_key_registry();
    let exec_id = insert_execution(&mut conn, "retire").await;
    append_under_key(
        &mut conn,
        &codecs,
        exec_id,
        "k1",
        0,
        &[started(json!({"a": 1}))],
    )
    .await;
    codecs.set_active_key("k2").expect("flip");

    let pool = build_pool(&url);
    let sharded = ShardedDbPool::single(pool);
    let shards = [ShardId::new(0)];

    let err = retire_codec_key(
        &sharded,
        &shards,
        &codecs,
        "k1",
        FleetWriteFence::ConfirmedByOperator,
        std::time::Duration::ZERO,
        std::time::Duration::ZERO,
    )
    .await
    .expect_err("retirement must be refused while a row remains");
    match err {
        HarvestError::CodecKeyRetirementBlocked { key_id, remaining } => {
            assert_eq!(key_id, "k1");
            assert_eq!(remaining.len(), 1);
            assert_eq!(remaining[0].shard_id, 0);
            assert_eq!(remaining[0].rows, 1, "the error names the remaining count");
            assert!(remaining[0].reachable);
        }
        other => panic!("expected CodecKeyRetirementBlocked, got {other:?}"),
    }
    assert!(
        codecs.codec_for_key("k1").is_some(),
        "a refused retirement must not drop the key"
    );

    sweep_codec_reencryption_once(&mut conn, 0, &codecs, 100, &NoOpMetrics)
        .await
        .expect("sweep");

    retire_codec_key(
        &sharded,
        &shards,
        &codecs,
        "k1",
        FleetWriteFence::ConfirmedByOperator,
        std::time::Duration::ZERO,
        std::time::Duration::ZERO,
    )
    .await
    .expect("retirement must succeed at exactly zero remaining rows");
    assert!(codecs.codec_for_key("k1").is_none());
}

// ── issue #1244: the structural write fence ──────────────────────────────────

/// `activate_codec_key` is what durably marks the superseded key "retiring".
/// `retire_codec_key`'s default (structural) path refuses until that has held
/// for `staleness_window` -- even though the census is a genuine zero. That
/// is exactly the case the old boolean `FleetWriteFence` could not
/// distinguish from "another worker has not rolled forward yet".
#[tokio::test]
async fn retirement_waits_for_the_staleness_window_even_at_a_zero_census() {
    let (url, _c) = setup_isolated_db().await;
    let codecs = two_key_registry();
    let pool = build_pool(&url);
    let sharded = ShardedDbPool::single(pool);
    let shards = [ShardId::new(0)];

    // `two_key_registry` bootstraps k1 active only in this process's local
    // memory (mirroring `register_key`'s "first key becomes active"
    // convenience). An operator durably activates it too, so it has a
    // `harvest_codec_key_state` row to demote when a newer key supersedes it.
    activate_codec_key(&sharded, &shards, &codecs, "k1", 60)
        .await
        .expect("no live workers to block activation");
    activate_codec_key(&sharded, &shards, &codecs, "k2", 60)
        .await
        .expect("no live workers to block activation");
    assert_eq!(codecs.active_key_id(), "k2");

    let window = Duration::from_millis(200);
    let err = retire_codec_key(
        &sharded,
        &shards,
        &codecs,
        "k1",
        FleetWriteFence::NotConfirmed,
        window,
        Duration::ZERO,
    )
    .await
    .expect_err("the staleness window has not elapsed yet");
    match err {
        HarvestError::CodecKeyRetirementBlocked { remaining, .. } => {
            assert!(
                remaining
                    .iter()
                    .all(|r| r.reason.as_deref().is_some_and(|r| r.contains("staleness"))),
                "{remaining:?}"
            );
        }
        other => panic!("expected CodecKeyRetirementBlocked, got {other:?}"),
    }
    assert!(codecs.codec_for_key("k1").is_some());

    tokio::time::sleep(window + Duration::from_millis(100)).await;
    retire_codec_key(
        &sharded,
        &shards,
        &codecs,
        "k1",
        FleetWriteFence::NotConfirmed,
        window,
        Duration::ZERO,
    )
    .await
    .expect("the window has now elapsed and the census is zero");
    assert!(codecs.codec_for_key("k1").is_none());
}

/// A **local-only** flip (the old #948 behaviour, `PayloadCodecs::set_active_key`
/// called directly rather than through `activate_codec_key`) never durably
/// marks the superseded key "retiring". The structural gate refuses on
/// exactly that basis. This is the regression test for the hazard #1244
/// exists to close: a per-process flip must never be mistaken for a
/// fleet-wide one.
#[tokio::test]
async fn retirement_via_the_structural_gate_refuses_a_purely_local_flip() {
    let (url, _c) = setup_isolated_db().await;
    let codecs = two_key_registry();
    codecs.set_active_key("k2").expect("local-only flip");

    let pool = build_pool(&url);
    let sharded = ShardedDbPool::single(pool);
    let shards = [ShardId::new(0)];

    let err = retire_codec_key(
        &sharded,
        &shards,
        &codecs,
        "k1",
        FleetWriteFence::NotConfirmed,
        Duration::ZERO,
        Duration::ZERO,
    )
    .await
    .expect_err("no durable key state was ever written for k1");
    match err {
        HarvestError::CodecKeyRetirementBlocked { remaining, .. } => {
            assert!(
                remaining
                    .iter()
                    .all(|r| r.reason.as_deref().is_some_and(|r| r.contains("durable"))),
                "{remaining:?}"
            );
        }
        other => panic!("expected CodecKeyRetirementBlocked, got {other:?}"),
    }
    assert!(codecs.codec_for_key("k1").is_some());

    // The escape hatch is unaffected: an operator who has confirmed the fence
    // out of band still bypasses the durable-state requirement entirely.
    retire_codec_key(
        &sharded,
        &shards,
        &codecs,
        "k1",
        FleetWriteFence::ConfirmedByOperator,
        Duration::ZERO,
        Duration::ZERO,
    )
    .await
    .expect("the escape hatch skips the structural gate");
    assert!(codecs.codec_for_key("k1").is_none());
}

// ── issue #1251: retirement racing a pinned in-flight sweep batch ───────────

#[tokio::test]
async fn a_batch_pinned_to_a_key_blocks_its_retirement_through_a_double_rotation() {
    // Issue #1251. A batch resolves its target key once and pins it before
    // writing any row. Without the pin, this exact interleaving lets a row
    // land under a key that retirement already dropped:
    //
    //   1. A batch starts, targets k2 (the active key), and pins it.
    //   2. The active key rotates AWAY from k2 twice (k2 -> k1 -> k3), so k2
    //      is no longer active and looks retirable.
    //   3. `retire_codec_key("k2")` census reads zero rows -- the batch has
    //      not committed anything yet -- and WOULD succeed without the pin.
    //   4. The batch's write lands under k2, a key that retirement just
    //      dropped: silent, permanent data loss.
    //
    // The pin closes step 3: retirement is refused for as long as the batch
    // holds it, by construction, not by timing.
    use autumn_harvest::codec_rotation::{
        compare_and_swap_event, reencrypt_event_payload_fields_under,
    };
    use autumn_harvest::schema::harvest_events;

    let (url, _c) = setup_isolated_db().await;
    let mut conn = connect(&url).await;
    let codecs = two_key_registry();
    let exec_id = insert_execution(&mut conn, "pinned_retire").await;
    append_under_key(
        &mut conn,
        &codecs,
        exec_id,
        "k1",
        0,
        &[started(json!({"ssn": "123-45-6789"}))],
    )
    .await;
    codecs.set_active_key("k2").expect("flip to k2");

    let pool = build_pool(&url);
    let sharded = ShardedDbPool::single(pool);
    let shards = [ShardId::new(0)];

    // 1. A batch starts: it resolves k2 as its target and pins it, before
    // reading or writing a single row.
    let pin = codecs.pin_key_for_sweep("k2");

    // 2. A double rotation moves the active key away from k2.
    codecs.set_active_key("k1").expect("rotation 1");
    codecs
        .register_key("k3", Arc::new(XorCodec(0x33)))
        .expect("register k3");
    codecs.set_active_key("k3").expect("rotation 2");

    // 3. The census would read zero rows under k2 -- the batch has not
    // written anything yet -- but the pin refuses the retirement outright.
    let err = retire_codec_key(
        &sharded,
        &shards,
        &codecs,
        "k2",
        FleetWriteFence::ConfirmedByOperator,
        Duration::ZERO,
        Duration::ZERO,
    )
    .await
    .expect_err("a pinned key must not be retirable, even at a zero census");
    match err {
        HarvestError::Config(msg) => {
            assert!(
                msg.contains("pinned"),
                "the refusal must name the pin, got {msg:?}"
            );
        }
        other => panic!("expected Config, got {other:?}"),
    }
    assert!(
        codecs.codec_for_key("k2").is_some(),
        "the refused retirement must not have dropped the decoder"
    );

    // 4. The batch continues and commits its row under its pinned target,
    // k2 -- exactly the write the bug let land under an already-retired key.
    let row_id: i64 = harvest_events::table
        .filter(harvest_events::workflow_exec_id.eq(exec_id.as_uuid()))
        .select(harvest_events::id)
        .first(&mut conn)
        .await
        .expect("row id");
    let original: Value = harvest_events::table
        .find(row_id)
        .select(harvest_events::event_data)
        .first(&mut conn)
        .await
        .expect("read row");
    let mut candidate = original.clone();
    reencrypt_event_payload_fields_under(&codecs, "k2", &mut candidate)
        .expect("the pinned target is still registered, so this succeeds");
    let swapped = compare_and_swap_event(&mut conn, ShardId::new(0), row_id, &original, &candidate)
        .await
        .expect("cas");
    assert!(swapped, "the batch's write must land");

    let rows = raw_event_data(&mut conn, exec_id).await;
    assert_eq!(
        kid_of(&rows[0], "input"),
        Some("k2".to_string()),
        "the row committed under its pinned target, not a retired key"
    );

    // History must still be fully decodable: k2 was never actually retired.
    let history = store::load_history_with_codecs(&mut conn, exec_id, &codecs)
        .await
        .expect("history must decode: k2 is still registered");
    match &history.events[0] {
        WorkflowEvent::WorkflowStarted { input, .. } => {
            assert_eq!(input, &json!({"ssn": "123-45-6789"}));
        }
        other => panic!("unexpected event: {other:?}"),
    }

    // While the pin is still held, retirement of k2 stays refused for the
    // same reason, even though a row now genuinely exists under it too.
    assert!(
        retire_codec_key(
            &sharded,
            &shards,
            &codecs,
            "k2",
            FleetWriteFence::ConfirmedByOperator,
            Duration::ZERO,
            Duration::ZERO,
        )
        .await
        .is_err()
    );

    // Once the batch finishes and releases its pin, the ordinary census-based
    // gate takes back over. It correctly refuses for the ordinary reason,
    // because a row genuinely references k2 now.
    drop(pin);
    assert!(!codecs.is_pinned_by_sweep("k2"));
    let err = retire_codec_key(
        &sharded,
        &shards,
        &codecs,
        "k2",
        FleetWriteFence::ConfirmedByOperator,
        Duration::ZERO,
        Duration::ZERO,
    )
    .await
    .expect_err("k2 genuinely has a row now; retirement must still refuse it");
    assert!(
        matches!(err, HarvestError::CodecKeyRetirementBlocked { .. }),
        "the refusal reason must now be the ordinary census, not the pin: {err:?}"
    );

    // A later pass converges the row onto the current active key. Only
    // then does retirement of k2 succeed -- the fix does not deadlock it.
    sweep_codec_reencryption_once(&mut conn, 0, &codecs, 100, &NoOpMetrics)
        .await
        .expect("sweep onto k3");
    retire_codec_key(
        &sharded,
        &shards,
        &codecs,
        "k2",
        FleetWriteFence::ConfirmedByOperator,
        Duration::ZERO,
        Duration::ZERO,
    )
    .await
    .expect("k2 is retirable once no row references it and no pin holds it");
    assert!(codecs.codec_for_key("k2").is_none());
}

/// The escape hatch skips only the staleness-window *wait* (see
/// `FleetWriteFence`'s doc). It must not also skip durably recording the
/// retirement, or `harvest_codec_key_state` would claim a destroyed key is
/// still merely "retiring" forever.
#[tokio::test]
async fn retirement_via_the_escape_hatch_still_records_the_durable_retirement() {
    let (url, _c) = setup_isolated_db().await;
    let mut conn = connect(&url).await;
    let codecs = two_key_registry();
    let pool = build_pool(&url);
    let sharded = ShardedDbPool::single(pool);
    let shards = [ShardId::new(0)];

    activate_codec_key(&sharded, &shards, &codecs, "k1", 60)
        .await
        .expect("no live workers to block activation");
    activate_codec_key(&sharded, &shards, &codecs, "k2", 60)
        .await
        .expect("no live workers to block activation");
    assert_eq!(
        key_state(&mut conn, "k1").await.as_deref(),
        Some("retiring")
    );

    retire_codec_key(
        &sharded,
        &shards,
        &codecs,
        "k1",
        FleetWriteFence::ConfirmedByOperator,
        Duration::ZERO,
        Duration::ZERO,
    )
    .await
    .expect("zero rows and the escape hatch retire the key");

    assert_eq!(
        key_state(&mut conn, "k1").await.as_deref(),
        Some("retired"),
        "the escape hatch must not leave the durable row stuck at \"retiring\" \
         after the key is actually gone"
    );
}

/// The very first `activate_codec_key` call an embedder ever makes finds an
/// empty `harvest_codec_key_state`. Nothing is there to demote. So the key
/// this process is rotating *away from* must be seeded as `"retiring"`
/// directly -- otherwise it would never be retirable.
#[tokio::test]
async fn first_activation_ever_seeds_the_outgoing_key_as_retiring() {
    let (url, _c) = setup_isolated_db().await;
    let mut conn = connect(&url).await;
    let codecs = two_key_registry();
    let pool = build_pool(&url);
    let sharded = ShardedDbPool::single(pool);
    let shards = [ShardId::new(0)];

    assert_eq!(
        key_state(&mut conn, "k1").await,
        None,
        "harvest_codec_key_state starts empty -- \"k1\" was never durable"
    );

    // The first-ever call, activating "k2" directly -- never a prior call
    // activating the already-active "k1" first.
    activate_codec_key(&sharded, &shards, &codecs, "k2", 60)
        .await
        .expect("no live workers to block activation");

    assert_eq!(
        key_state(&mut conn, "k1").await.as_deref(),
        Some("retiring"),
        "the outgoing key must be seeded as retiring even though it was \
         never durably active"
    );

    retire_codec_key(
        &sharded,
        &shards,
        &codecs,
        "k1",
        FleetWriteFence::NotConfirmed,
        Duration::ZERO,
        Duration::ZERO,
    )
    .await
    .expect(
        "the seeded row must satisfy the real structural staleness gate, not just the \
         escape hatch",
    );
    assert_eq!(key_state(&mut conn, "k1").await.as_deref(), Some("retired"));
}

/// AC5's second required interleaving: a row that was not even written at the
/// first census commits **during** the recheck delay. `retire_codec_key` must
/// catch it on the second pass rather than finalizing on the first zero.
#[tokio::test]
async fn retirement_recheck_catches_a_row_that_commits_after_the_first_zero_census() {
    let (url, _c) = setup_isolated_db().await;
    let codecs = two_key_registry();
    let exec_id = insert_execution(&mut connect(&url).await, "race").await;
    let pool = build_pool(&url);
    let sharded = ShardedDbPool::single(pool);
    let shards = [ShardId::new(0)];

    activate_codec_key(&sharded, &shards, &codecs, "k1", 60)
        .await
        .expect("no live workers to block activation");
    activate_codec_key(&sharded, &shards, &codecs, "k2", 60)
        .await
        .expect("no live workers to block activation");
    tokio::time::sleep(Duration::from_millis(50)).await;

    let write_url = url.clone();
    let writer_codecs = two_key_registry();
    writer_codecs
        .set_active_key("k2")
        .expect("mirror the fleet's active key");
    let writer = tokio::spawn(async move {
        // Lands after the first (zero) census but well inside the recheck
        // delay below -- the straggling write AC5 asks for.
        tokio::time::sleep(Duration::from_millis(75)).await;
        let mut conn = connect(&write_url).await;
        append_under_key(
            &mut conn,
            &writer_codecs,
            exec_id,
            "k1",
            0,
            &[started(json!({"straggler": true}))],
        )
        .await;
    });

    let err = retire_codec_key(
        &sharded,
        &shards,
        &codecs,
        "k1",
        FleetWriteFence::NotConfirmed,
        Duration::ZERO,
        Duration::from_secs(3),
    )
    .await
    .expect_err("the recheck must observe the row that committed mid-delay");
    match err {
        HarvestError::CodecKeyRetirementBlocked { remaining, .. } => {
            assert_eq!(remaining.len(), 1);
            assert_eq!(remaining[0].rows, 1);
        }
        other => panic!("expected CodecKeyRetirementBlocked, got {other:?}"),
    }
    writer.await.expect("writer task");
}

#[tokio::test]
async fn retirement_fails_closed_on_an_unreachable_shard() {
    // AC6: an unreachable shard blocks retirement — it is never read as zero.
    let (url, _c) = setup_isolated_db().await;
    let codecs = two_key_registry();
    codecs.set_active_key("k2").expect("flip");

    let pool = build_pool(&url);
    let sharded = ShardedDbPool::single(pool);
    // Shard 0 is reachable and empty; shard 7 has no pool in this process.
    let shards = [ShardId::new(0), ShardId::new(7)];

    let err = retire_codec_key(
        &sharded,
        &shards,
        &codecs,
        "k1",
        FleetWriteFence::ConfirmedByOperator,
        std::time::Duration::ZERO,
        std::time::Duration::ZERO,
    )
    .await
    .expect_err("an unreadable shard must block retirement");
    match err {
        HarvestError::CodecKeyRetirementBlocked { remaining, .. } => {
            assert_eq!(remaining.len(), 1);
            assert_eq!(remaining[0].shard_id, 7);
            assert!(!remaining[0].reachable);
            assert_eq!(
                remaining[0].rows, 0,
                "unknown is reported as 0-but-unreachable"
            );
        }
        other => panic!("expected CodecKeyRetirementBlocked, got {other:?}"),
    }
    assert!(codecs.codec_for_key("k1").is_some());
}

#[tokio::test]
async fn retirement_with_no_shards_to_inspect_is_refused() {
    let (url, _c) = setup_isolated_db().await;
    let codecs = two_key_registry();
    codecs.set_active_key("k2").expect("flip");
    let pool = build_pool(&url);
    let sharded = ShardedDbPool::single(pool);

    let err = retire_codec_key(
        &sharded,
        &[],
        &codecs,
        "k1",
        FleetWriteFence::ConfirmedByOperator,
        std::time::Duration::ZERO,
        std::time::Duration::ZERO,
    )
    .await
    .expect_err("proving nothing must not be treated as proving zero");
    assert!(matches!(err, HarvestError::Config(_)), "{err:?}");
}

#[tokio::test]
async fn the_active_key_can_never_be_retired() {
    let (url, _c) = setup_isolated_db().await;
    let codecs = two_key_registry();
    let pool = build_pool(&url);
    let sharded = ShardedDbPool::single(pool);

    let err = retire_codec_key(
        &sharded,
        &[ShardId::new(0)],
        &codecs,
        "k1",
        FleetWriteFence::ConfirmedByOperator,
        std::time::Duration::ZERO,
        std::time::Duration::ZERO,
    )
    .await
    .expect_err("k1 is active");
    assert!(matches!(err, HarvestError::Config(_)), "{err:?}");
}

// ── issue #1244: the reader-capability handshake ──────────────────────────────

/// Insert a minimal `harvest_workers` row directly, bypassing `register_worker`,
/// so the test controls `last_heartbeat_at` and `labels` precisely.
#[allow(clippy::cast_precision_loss)] // a heartbeat age in seconds never approaches 2^53
async fn insert_worker_row(
    conn: &mut AsyncPgConnection,
    worker_id: &str,
    heartbeat_age_secs: i64,
    labels: &Value,
) {
    diesel::sql_query(
        "INSERT INTO harvest_workers \
             (worker_id, last_heartbeat_at, max_concurrency, host, build_id, labels) \
         VALUES ($1, NOW() - make_interval(secs => $2::float8), 1, 'test-host', 'test-build', $3)",
    )
    .bind::<diesel::sql_types::Text, _>(worker_id)
    .bind::<diesel::sql_types::Double, _>(heartbeat_age_secs as f64)
    .bind::<diesel::sql_types::Jsonb, _>(labels)
    .execute(conn)
    .await
    .expect("insert worker row");
}

#[tokio::test]
async fn activation_is_refused_while_a_live_worker_cannot_read_the_keyed_envelope() {
    let (url, _c) = setup_isolated_db().await;
    let mut conn = connect(&url).await;
    // No `codec_envelope_version` label at all -- exactly what a pre-#948
    // binary's row looks like.
    insert_worker_row(&mut conn, "worker-old", 0, &json!({})).await;

    let codecs = two_key_registry();
    let pool = build_pool(&url);
    let sharded = ShardedDbPool::single(pool);

    let err = activate_codec_key(&sharded, &[ShardId::new(0)], &codecs, "k2", 60)
        .await
        .expect_err("a live worker cannot read a version-2 envelope");
    match err {
        HarvestError::CodecKeyActivationBlocked { key_id, blockers } => {
            assert_eq!(key_id, "k2");
            assert_eq!(blockers.len(), 1);
            assert_eq!(blockers[0].worker_id.as_deref(), Some("worker-old"));
            assert!(blockers[0].reachable);
        }
        other => panic!("expected CodecKeyActivationBlocked, got {other:?}"),
    }
    assert_eq!(
        codecs.active_key_id(),
        "k1",
        "a refused activation must not flip the local registry"
    );
}

#[tokio::test]
async fn activation_succeeds_once_every_live_worker_advertises_the_keyed_envelope() {
    let (url, _c) = setup_isolated_db().await;
    let mut conn = connect(&url).await;
    insert_worker_row(
        &mut conn,
        "worker-new",
        0,
        &json!({"codec_envelope_version": 2, "codec_registered_key_ids": ["k2"]}),
    )
    .await;

    let codecs = two_key_registry();
    let pool = build_pool(&url);
    let sharded = ShardedDbPool::single(pool);

    activate_codec_key(&sharded, &[ShardId::new(0)], &codecs, "k2", 60)
        .await
        .expect("every live worker advertises version 2 and has k2 registered");
    assert_eq!(codecs.active_key_id(), "k2");
}

/// A worker's binary can support the version-2 envelope's syntax fleet-wide
/// before the target key's material reaches every worker's config.
/// Envelope support alone must not be read as proof this worker can decode
/// payloads written under the specific key being activated.
#[tokio::test]
async fn activation_is_refused_while_a_live_worker_lacks_the_target_key() {
    let (url, _c) = setup_isolated_db().await;
    let mut conn = connect(&url).await;
    // Envelope v2 capable, but only "k1" ever reached this worker's config --
    // "k2" is the key this test activates.
    insert_worker_row(
        &mut conn,
        "worker-partial",
        0,
        &json!({"codec_envelope_version": 2, "codec_registered_key_ids": ["k1"]}),
    )
    .await;

    let codecs = two_key_registry();
    let pool = build_pool(&url);
    let sharded = ShardedDbPool::single(pool);

    let err = activate_codec_key(&sharded, &[ShardId::new(0)], &codecs, "k2", 60)
        .await
        .expect_err("a live worker without k2 registered cannot decode payloads written under it");
    match err {
        HarvestError::CodecKeyActivationBlocked { key_id, blockers } => {
            assert_eq!(key_id, "k2");
            assert_eq!(blockers.len(), 1);
            assert_eq!(blockers[0].worker_id.as_deref(), Some("worker-partial"));
            assert!(blockers[0].reachable);
            assert!(
                blockers[0]
                    .reason
                    .as_deref()
                    .is_some_and(|r| r.contains("k2") && r.contains("not registered")),
                "{:?}",
                blockers[0].reason
            );
        }
        other => panic!("expected CodecKeyActivationBlocked, got {other:?}"),
    }
    assert_eq!(
        codecs.active_key_id(),
        "k1",
        "a refused activation must not flip the local registry"
    );
}

#[tokio::test]
async fn activation_ignores_a_worker_whose_heartbeat_is_stale() {
    let (url, _c) = setup_isolated_db().await;
    let mut conn = connect(&url).await;
    // Version-1-only, but its heartbeat is far older than the 60s liveness
    // window below -- a dead worker cannot silently mis-decode anything.
    insert_worker_row(&mut conn, "worker-dead", 999, &json!({})).await;

    let codecs = two_key_registry();
    let pool = build_pool(&url);
    let sharded = ShardedDbPool::single(pool);

    activate_codec_key(&sharded, &[ShardId::new(0)], &codecs, "k2", 60)
        .await
        .expect("a stale worker must not block activation");
    assert_eq!(codecs.active_key_id(), "k2");
}

// ── issue #1244: bounded-staleness refresh ────────────────────────────────────

/// `refresh_active_codec_key` is the mechanism that turns a durable
/// `activate_codec_key` write into a fact another process's `PayloadCodecs`
/// observes. Simulated here as two independent registries sharing a
/// database: one calls `activate_codec_key`, the other only refreshes.
#[tokio::test]
async fn refresh_active_codec_key_picks_up_a_fleet_wide_activation_from_another_process() {
    let (url, _c) = setup_isolated_db().await;
    let activator = two_key_registry();
    let observer = two_key_registry();
    let pool = build_pool(&url);
    let sharded = ShardedDbPool::single(pool);

    activate_codec_key(&sharded, &[ShardId::new(0)], &activator, "k2", 60)
        .await
        .expect("no live workers to block activation");
    assert_eq!(observer.active_key_id(), "k1", "unaffected until refreshed");

    let mut conn = connect(&url).await;
    let flipped = refresh_active_codec_key(&mut conn, &observer)
        .await
        .expect("refresh");
    assert!(flipped);
    assert_eq!(observer.active_key_id(), "k2");

    // Idempotent: refreshing again with nothing new to observe is a no-op.
    let flipped_again = refresh_active_codec_key(&mut conn, &observer)
        .await
        .expect("refresh");
    assert!(!flipped_again);
}

// ── AC7: progress reporting and the metric ───────────────────────────────────

#[tokio::test]
async fn rotation_progress_reports_rows_per_key_id_and_the_cursor() {
    let (url, _c) = setup_isolated_db().await;
    let mut conn = connect(&url).await;
    let codecs = two_key_registry();
    let exec_id = insert_execution(&mut conn, "progress").await;
    append_under_key(
        &mut conn,
        &codecs,
        exec_id,
        "k1",
        0,
        &[started(json!({"a": 1})), completed(json!({"b": 2}))],
    )
    .await;
    append_under_key(
        &mut conn,
        &codecs,
        exec_id,
        "k2",
        2,
        &[WorkflowEvent::SideEffectRecorded {
            kind: autumn_harvest::event::SideEffectKind::Custom,
            name: Some("x".to_string()),
            value: json!({"c": 3}),
        }],
    )
    .await;
    codecs.set_active_key("k2").expect("flip");

    let progress = load_shard_rotation_progress(&mut conn, 0, &codecs)
        .await
        .expect("progress");

    assert_eq!(progress.active_key_id, "k2");
    assert_eq!(progress.rows_by_key_id.get("k1"), Some(&2));
    assert_eq!(progress.rows_by_key_id.get("k2"), Some(&1));
    assert_eq!(progress.rows_remaining(), 2);
    assert!(
        progress.cursor.is_none(),
        "no cursor row exists before the first batch"
    );
}

#[tokio::test]
async fn the_sweep_records_the_reencrypted_metric() {
    let (url, _c) = setup_isolated_db().await;
    let mut conn = connect(&url).await;
    let codecs = two_key_registry();
    let exec_id = insert_execution(&mut conn, "metered").await;
    append_under_key(
        &mut conn,
        &codecs,
        exec_id,
        "k1",
        0,
        &[started(json!({"a": 1})), completed(json!({"b": 2}))],
    )
    .await;
    codecs.set_active_key("k2").expect("flip");

    let metrics = CountingMetrics::default();
    sweep_codec_reencryption_once(&mut conn, 3, &codecs, 100, &metrics)
        .await
        .expect("sweep");

    let recorded = metrics.reencrypted.lock().unwrap().clone();
    assert_eq!(
        recorded,
        vec![("3".to_string(), 2u64)],
        "harvest.codec.reencrypted is labelled by shard and counts swept rows"
    );
}

#[tokio::test]
async fn a_near_envelope_is_neither_counted_nor_swept() {
    // The census SQL mirrors `codec_envelope_parts` exactly. A four-key object
    // whose fourth key is not a string `kid` is not an envelope, in Postgres
    // and in Rust. If the two drifted, the retirement gate would either block
    // forever or open early.
    use autumn_harvest::schema::harvest_events;

    let (url, _c) = setup_isolated_db().await;
    let mut conn = connect(&url).await;
    let codecs = two_key_registry();
    let exec_id = insert_execution(&mut conn, "near").await;
    append_under_key(
        &mut conn,
        &codecs,
        exec_id,
        "k1",
        0,
        &[started(json!({"a": 1}))],
    )
    .await;

    let row_id: i64 = harvest_events::table
        .filter(harvest_events::workflow_exec_id.eq(exec_id.as_uuid()))
        .select(harvest_events::id)
        .first(&mut conn)
        .await
        .expect("row id");
    let mut data: Value = harvest_events::table
        .find(row_id)
        .select(harvest_events::event_data)
        .first(&mut conn)
        .await
        .expect("row");
    // Business data that merely *looks* like an envelope.
    data["data"]["input"] = json!({
        "_harvest_codec_envelope": 2,
        "codec_id": "xor",
        "data": "AAAA",
        "something_else": true,
    });
    with_guard_off(&mut conn, async |c| {
        diesel::update(harvest_events::table.find(row_id))
            .set(harvest_events::event_data.eq(&data))
            .execute(c)
            .await
    })
    .await
    .expect("update");

    codecs.set_active_key("k2").expect("flip");
    let progress = load_shard_rotation_progress(&mut conn, 0, &codecs)
        .await
        .expect("progress");
    assert_eq!(
        progress.rows_remaining(),
        0,
        "a near-envelope must not be counted by the census"
    );
    assert_eq!(
        sweep_codec_reencryption_once(&mut conn, 0, &codecs, 100, &NoOpMetrics)
            .await
            .expect("sweep"),
        0,
        "and must not be swept either"
    );
}

/// The SQL census must agree with Rust that a four-key **version 1** value is
/// plaintext, not an envelope. Otherwise it counts business data that the sweep
/// can never convert, and blocks retirement forever.
#[tokio::test]
async fn a_four_key_version_1_payload_is_not_counted_by_the_census() {
    use autumn_harvest::schema::harvest_events;

    let (url, _c) = setup_isolated_db().await;
    let mut conn = connect(&url).await;
    let codecs = two_key_registry();
    let exec_id = insert_execution(&mut conn, "v1_business").await;
    append_under_key(
        &mut conn,
        &codecs,
        exec_id,
        "k1",
        0,
        &[started(json!({"a": 1}))],
    )
    .await;

    let row_id: i64 = harvest_events::table
        .filter(harvest_events::workflow_exec_id.eq(exec_id.as_uuid()))
        .select(harvest_events::id)
        .first(&mut conn)
        .await
        .expect("row id");
    let mut data: Value = harvest_events::table
        .find(row_id)
        .select(harvest_events::event_data)
        .first(&mut conn)
        .await
        .expect("row");
    // Exactly what a pre-#948 identity deployment could legitimately have
    // stored as business plaintext.
    data["data"]["input"] = json!({
        "_harvest_codec_envelope": 1,
        "codec_id": "xor",
        "data": "AAAA",
        "kid": "k1",
    });
    with_guard_off(&mut conn, async |c| {
        diesel::update(harvest_events::table.find(row_id))
            .set(harvest_events::event_data.eq(&data))
            .execute(c)
            .await
    })
    .await
    .expect("update");

    codecs.set_active_key("k2").expect("flip");
    let progress = load_shard_rotation_progress(&mut conn, 0, &codecs)
        .await
        .expect("progress");
    assert_eq!(
        progress.rows_remaining(),
        0,
        "four-key version-1 plaintext must not be counted: {:?}",
        progress.rows_by_key_id
    );
    assert_eq!(
        sweep_codec_reencryption_once(&mut conn, 0, &codecs, 100, &NoOpMetrics)
            .await
            .expect("sweep"),
        0,
        "and must not be rewritten"
    );
}

/// Issue #1253: the census SQL must recognize the current nested envelope
/// shape too, not just the two legacy flat ones.
///
/// A genuinely rotated real codec stays flat — see
/// `PayloadCodecs::encode_payload`'s doc for why. The only producer of a
/// nested row is the collision-escape guard, which fires only when the
/// active codec is identity.
///
/// Register identity under a named key to exercise the escape path WITH a
/// `kid`. This mirrors an embedder using identity as a deliberate "store
/// in the clear" rotation key — `codec_rotation`'s own doc on
/// `active_key_would_decrypt` describes this as supported.
///
/// This proves the SQL predicate's new branch against a real row. It also
/// proves an emergent property: a value the escape guard protected gets
/// properly re-encrypted once real rotation converts it onto an actual key.
#[tokio::test]
async fn a_nested_envelope_is_counted_and_swept() {
    let (url, _c) = setup_isolated_db().await;
    let mut conn = connect(&url).await;
    let codecs = PayloadCodecs::default();
    codecs
        .register_key("k1", Arc::new(IdentityCodec))
        .expect("register k1");
    codecs
        .register_key("k2", Arc::new(XorCodec(0x22)))
        .expect("register k2");
    codecs.set_active_key("k1").expect("activate k1");

    let exec_id = insert_execution(&mut conn, "nested").await;
    // Envelope-shaped business data: the exact collision this fix escapes.
    let colliding = json!({
        "_harvest_codec_envelope": 2,
        "codec_id": "xor",
        "data": "AAAA",
        "kid": "k9",
    });
    store::append_events_with_codecs(
        &mut conn,
        exec_id,
        &[started(colliding.clone())],
        0,
        &codecs,
    )
    .await
    .expect("append events");

    let rows = raw_event_data(&mut conn, exec_id).await;
    let field = &rows[0]["data"]["input"];
    assert_eq!(
        field.as_object().map(serde_json::Map::len),
        Some(1),
        "the escaped row is nested, one top-level key: {field}"
    );
    assert_eq!(field[CODEC_ENVELOPE_KEY]["codec_id"], "identity");
    assert_eq!(field[CODEC_ENVELOPE_KEY][CODEC_ENVELOPE_KID_KEY], "k1");

    codecs.set_active_key("k2").expect("flip");
    let progress = load_shard_rotation_progress(&mut conn, 0, &codecs)
        .await
        .expect("progress");
    assert_eq!(
        progress.rows_remaining(),
        1,
        "the nested row under the now-outgoing key k1 must be counted: {:?}",
        progress.rows_by_key_id
    );
    assert_eq!(
        sweep_codec_reencryption_once(&mut conn, 0, &codecs, 100, &NoOpMetrics)
            .await
            .expect("sweep"),
        1,
        "and must be converted onto k2 -- the escaped plaintext is now genuinely encrypted"
    );

    let converted = raw_event_data(&mut conn, exec_id).await;
    match codecs
        .decode_event(converted[0].clone())
        .expect("decode after sweep")
    {
        WorkflowEvent::WorkflowStarted { input, .. } => {
            assert_eq!(
                input, colliding,
                "the original business value survives escape, census, and re-encryption \
                 byte-identical"
            );
        }
        other => panic!("unexpected event: {other:?}"),
    }
}

/// The nested-shape sibling of `a_near_envelope_is_neither_counted_nor_swept`.
/// Business data shaped almost, but not quite, like a nested envelope must
/// not be counted -- here, a sibling key breaking the one-key guarantee.
#[tokio::test]
async fn a_nested_near_envelope_is_neither_counted_nor_swept() {
    use autumn_harvest::schema::harvest_events;

    let (url, _c) = setup_isolated_db().await;
    let mut conn = connect(&url).await;
    let codecs = two_key_registry();
    let exec_id = insert_execution(&mut conn, "nested_near").await;
    append_under_key(
        &mut conn,
        &codecs,
        exec_id,
        "k1",
        0,
        &[started(json!({"a": 1}))],
    )
    .await;

    let row_id: i64 = harvest_events::table
        .filter(harvest_events::workflow_exec_id.eq(exec_id.as_uuid()))
        .select(harvest_events::id)
        .first(&mut conn)
        .await
        .expect("row id");
    let mut data: Value = harvest_events::table
        .find(row_id)
        .select(harvest_events::event_data)
        .first(&mut conn)
        .await
        .expect("row");
    // Business data shaped almost like a nested envelope: a sibling key
    // alongside the discriminator breaks the one-key guarantee the nested
    // shape's safety depends on.
    data["data"]["input"] = json!({
        "_harvest_codec_envelope": {"codec_id": "xor", "data": "AAAA"},
        "something_else": true,
    });
    with_guard_off(&mut conn, async |c| {
        diesel::update(harvest_events::table.find(row_id))
            .set(harvest_events::event_data.eq(&data))
            .execute(c)
            .await
    })
    .await
    .expect("update");

    codecs.set_active_key("k2").expect("flip");
    let progress = load_shard_rotation_progress(&mut conn, 0, &codecs)
        .await
        .expect("progress");
    assert_eq!(
        progress.rows_remaining(),
        0,
        "a nested near-envelope must not be counted: {:?}",
        progress.rows_by_key_id
    );
    assert_eq!(
        sweep_codec_reencryption_once(&mut conn, 0, &codecs, 100, &NoOpMetrics)
            .await
            .expect("sweep"),
        0,
        "and must not be swept either"
    );
}

#[tokio::test]
async fn a_registry_with_no_keyed_codecs_sweeps_nothing_and_writes_no_cursor() {
    // The zero-overhead default: an un-rotated deployment pays nothing.
    let (url, _c) = setup_isolated_db().await;
    let mut conn = connect(&url).await;
    let mut codecs = PayloadCodecs::default();
    codecs.set_default(Arc::new(XorCodec(0x11)));
    let exec_id = insert_execution(&mut conn, "unrotated").await;
    store::append_events_with_codecs(&mut conn, exec_id, &[started(json!({"a": 1}))], 0, &codecs)
        .await
        .expect("append");
    let before = raw_event_data(&mut conn, exec_id).await;

    assert_eq!(
        sweep_codec_reencryption_once(&mut conn, 0, &codecs, 100, &NoOpMetrics)
            .await
            .expect("sweep"),
        0
    );
    assert_eq!(raw_event_data(&mut conn, exec_id).await, before);
    // The early return happens before any bookkeeping, so the sweep leaves no
    // trace at all — the observable half of "not one statement issued".
    assert_eq!(
        cursor_row_count(&mut conn).await,
        0,
        "an un-rotated deployment must not even create a cursor row"
    );
    let progress = load_shard_rotation_progress(&mut conn, 0, &codecs)
        .await
        .expect("progress");
    assert!(
        progress.rows_by_key_id.is_empty(),
        "the admin read must not run the census when rotation was never adopted"
    );
}

/// A rotation that is later ROLLED BACK must rescan the shard.
///
/// The cursor carries the target key id as a column, not as part of its key.
/// Resuming the completed pass of the rolled-back-to key would skip every row
/// written under the key being rolled back FROM. That key would then stay
/// unretirable forever.
#[tokio::test]
async fn rolling_back_to_a_previous_key_rescans_the_shard() {
    let (url, _c) = setup_isolated_db().await;
    let mut conn = connect(&url).await;
    let codecs = two_key_registry();
    let exec_id = insert_execution(&mut conn, "rollback").await;
    append_under_key(
        &mut conn,
        &codecs,
        exec_id,
        "k1",
        0,
        &[started(json!({"a": 1}))],
    )
    .await;

    // Forward: k1 -> k2, pass completes.
    codecs.set_active_key("k2").expect("flip to k2");
    assert_eq!(
        sweep_codec_reencryption_once(&mut conn, 0, &codecs, 100, &NoOpMetrics)
            .await
            .expect("forward sweep"),
        1
    );
    assert!(
        load_shard_rotation_progress(&mut conn, 0, &codecs)
            .await
            .expect("progress")
            .cursor
            .expect("cursor")
            .completed_at
            .is_some(),
        "the forward pass completed"
    );

    // Roll back: k2 -> k1. The k1 pass must start over, not resume.
    codecs.set_active_key("k1").expect("roll back to k1");
    assert_eq!(
        sweep_codec_reencryption_once(&mut conn, 0, &codecs, 100, &NoOpMetrics)
            .await
            .expect("rollback sweep"),
        1,
        "a rollback must rescan the shard, not resume the old k1 cursor"
    );
    let rows = raw_event_data(&mut conn, exec_id).await;
    assert_eq!(kid_of(&rows[0], "input"), Some("k1".to_string()));
    assert_eq!(
        load_shard_rotation_progress(&mut conn, 0, &codecs)
            .await
            .expect("progress")
            .rows_remaining(),
        0
    );
}

/// A row the pass could not convert must not be abandoned behind the cursor.
///
/// The failure is a two-phase rollout that activates the new key before every
/// process has the outgoing key registered. Without the unresolved-row
/// accounting, the pass logs each undecodable row and moves the cursor to the
/// end of the shard. It then stamps itself complete and leaves those rows on
/// the retired key forever. A manual `DELETE` on the cursor table is then the
/// only recovery.
#[tokio::test]
async fn an_unconvertible_row_is_retried_once_its_key_comes_back() {
    let (url, _c) = setup_isolated_db().await;
    let mut conn = connect(&url).await;

    // Written under a key the sweeping process does not (yet) know.
    let writer = PayloadCodecs::default();
    writer
        .register_key("k0", Arc::new(XorCodec(0x00)))
        .expect("register k0");
    let exec_id = insert_execution(&mut conn, "late_key").await;
    append_under_key(
        &mut conn,
        &writer,
        exec_id,
        "k0",
        0,
        &[started(json!({"a": 1}))],
    )
    .await;

    let codecs = PayloadCodecs::default();
    codecs
        .register_key("k2", Arc::new(XorCodec(0x22)))
        .expect("register k2");

    assert_eq!(
        sweep_codec_reencryption_once(&mut conn, 0, &codecs, 100, &NoOpMetrics)
            .await
            .expect("sweep with the key missing"),
        0
    );
    let stalled = load_shard_rotation_progress(&mut conn, 0, &codecs)
        .await
        .expect("progress")
        .cursor
        .expect("cursor");
    assert!(
        stalled.completed_at.is_none(),
        "a pass that left a row unconverted must NOT report itself complete"
    );
    assert_eq!(
        stalled.last_event_id, 0,
        "and must rewind so the row gets another attempt"
    );

    // The operator puts the key back, exactly as the runbook says.
    codecs
        .register_key("k0", Arc::new(XorCodec(0x00)))
        .expect("re-register k0");
    assert_eq!(
        sweep_codec_reencryption_once(&mut conn, 0, &codecs, 100, &NoOpMetrics)
            .await
            .expect("sweep after re-registering"),
        1,
        "the previously-unconvertible row must be picked up with no manual intervention"
    );
    let done = load_shard_rotation_progress(&mut conn, 0, &codecs)
        .await
        .expect("progress");
    assert_eq!(done.rows_remaining(), 0);
    assert!(done.cursor.expect("cursor").completed_at.is_some());
}

/// The third documented fail-closed path: the shard is reachable but its census
/// errors. An unreadable shard is a blocker, never a zero.
#[tokio::test]
async fn retirement_fails_closed_when_a_shards_census_errors() {
    let (url, _c) = setup_isolated_db().await;
    let mut conn = connect(&url).await;
    let codecs = two_key_registry();
    codecs.set_active_key("k2").expect("flip");

    // Make the census fail on an otherwise-reachable shard.
    conn.batch_execute("DROP TABLE harvest_events CASCADE")
        .await
        .expect("drop events table");

    let pool = build_pool(&url);
    let sharded = ShardedDbPool::single(pool);
    let err = retire_codec_key(
        &sharded,
        &[ShardId::new(0)],
        &codecs,
        "k1",
        FleetWriteFence::ConfirmedByOperator,
        std::time::Duration::ZERO,
        std::time::Duration::ZERO,
    )
    .await
    .expect_err("a failed census must block retirement");
    match err {
        HarvestError::CodecKeyRetirementBlocked { remaining, .. } => {
            assert_eq!(remaining.len(), 1);
            assert!(!remaining[0].reachable);
            assert!(
                remaining[0]
                    .reason
                    .as_deref()
                    .is_some_and(|r| r.contains("census")),
                "the error must say why: {:?}",
                remaining[0].reason
            );
        }
        other => panic!("expected CodecKeyRetirementBlocked, got {other:?}"),
    }
    assert!(codecs.codec_for_key("k1").is_some());
}

/// Retirement must refuse a shard list that omits a shard this process can see.
/// An omitted shard is never censused, so `Ok` for it would be vacuous.
#[tokio::test]
async fn retirement_refuses_a_shard_list_that_omits_a_known_shard() {
    let (url, _c) = setup_isolated_db().await;
    let codecs = two_key_registry();
    codecs.set_active_key("k2").expect("flip");
    let pool = build_pool(&url);
    let sharded = ShardedDbPool::single(pool);

    // Shard 0 exists in the pool but is not in the supplied list.
    let err = retire_codec_key(
        &sharded,
        &[ShardId::new(9)],
        &codecs,
        "k1",
        FleetWriteFence::ConfirmedByOperator,
        std::time::Duration::ZERO,
        std::time::Duration::ZERO,
    )
    .await
    .expect_err("an incomplete shard list must block retirement");
    assert!(
        matches!(err, HarvestError::CodecKeyRetirementBlocked { .. }),
        "{err:?}"
    );
}

/// Retiring a key that was never registered must not report a vacuous success.
#[tokio::test]
async fn retirement_refuses_an_unregistered_key_id() {
    let (url, _c) = setup_isolated_db().await;
    let codecs = two_key_registry();
    let pool = build_pool(&url);
    let sharded = ShardedDbPool::single(pool);

    let err = retire_codec_key(
        &sharded,
        &[ShardId::new(0)],
        &codecs,
        "never-registered",
        FleetWriteFence::ConfirmedByOperator,
        std::time::Duration::ZERO,
        std::time::Duration::ZERO,
    )
    .await
    .expect_err("an unregistered key proves nothing");
    assert!(matches!(err, HarvestError::Config(_)), "{err:?}");
}

/// AC4's "resident of the existing scanner cadence" half: the sweep must
/// actually run from `enforce_timeouts_once`, not only when called directly.
#[tokio::test]
async fn a_failing_sweep_does_not_strand_the_later_timeout_residents() {
    // The sweep runs before `reclaim_expired_leases_and_wake` in
    // `enforce_timeouts_once`. Propagating its error would return from the
    // pass early. Take a PERSISTENT rotation failure, such as missing grants on
    // the cursor table or on `UPDATE harvest_events`. It repeats identically
    // every tick. It would stop the reclaim of expired durable-mutex leases on
    // that shard and strand the workflows waiting on them. Rotation is new and
    // optional; mutex reclamation is neither, and a new feature must not be
    // able to break an old one by failing.
    //
    // The test breaks the SCHEMA of the cursor table instead of dropping it.
    // That targets the sweep alone. `cursor_table_present` still reports true,
    // so the sweep proceeds and fails on the column. Every other resident of
    // the pass is untouched.
    let (url, _c) = setup_isolated_db().await;
    let mut conn = connect(&url).await;
    let codecs = two_key_registry();
    let exec_id = insert_execution(&mut conn, "sweep_failure_isolation").await;
    append_under_key(
        &mut conn,
        &codecs,
        exec_id,
        "k1",
        0,
        &[started(json!({"a": 1}))],
    )
    .await;
    codecs.set_active_key("k2").expect("flip");

    diesel::sql_query("ALTER TABLE harvest_codec_rotation_cursor DROP COLUMN rows_reencrypted")
        .execute(&mut conn)
        .await
        .expect("break the cursor table for the sweep only");

    // The pass must still succeed: the sweep's failure is logged and skipped.
    autumn_harvest::timeout::enforce_timeouts_once(
        &mut conn,
        &NoOpMetrics,
        std::time::Duration::from_secs(5),
        &None,
        &[],
        None,
        None,
        60,
        &codecs,
        100,
    )
    .await
    .expect("a failing rotation sweep must not fail the whole timeout pass");

    // And the row is genuinely unconverted -- proving the sweep really did
    // fail, so the Ok above is isolation and not an accidental no-op.
    let rows = raw_event_data(&mut conn, exec_id).await;
    assert_eq!(
        kid_of(&rows[0], "input"),
        Some("k1".to_string()),
        "the sweep must have failed, leaving the row on the old key"
    );
}

#[tokio::test]
async fn the_sweep_runs_as_a_resident_of_the_timeout_scanner() {
    let (url, _c) = setup_isolated_db().await;
    let mut conn = connect(&url).await;
    let codecs = two_key_registry();
    let exec_id = insert_execution(&mut conn, "scanner_resident").await;
    append_under_key(
        &mut conn,
        &codecs,
        exec_id,
        "k1",
        0,
        &[started(json!({"a": 1}))],
    )
    .await;
    codecs.set_active_key("k2").expect("flip");

    autumn_harvest::timeout::enforce_timeouts_once(
        &mut conn,
        &NoOpMetrics,
        std::time::Duration::from_secs(5),
        &None,
        &[],
        None,
        None,
        60,
        &codecs,
        100,
    )
    .await
    .expect("timeout tick");

    let rows = raw_event_data(&mut conn, exec_id).await;
    assert_eq!(
        kid_of(&rows[0], "input"),
        Some("k2".to_string()),
        "the scanner tick must drive the sweep"
    );
}

/// A `kid` read back out of STORAGE is untrusted input.
///
/// On a deployment with no non-identity codec, a caller's workflow input is
/// stored verbatim. Envelope-shaped input with an arbitrary `kid` could then
/// inject an attacker-chosen, unbounded key into the rotation census. That
/// keeps `rows_remaining` non-zero forever and blocks the retirement procedure.
#[tokio::test]
async fn a_crafted_key_id_in_stored_input_is_not_counted() {
    use autumn_harvest::schema::harvest_events;

    let (url, _c) = setup_isolated_db().await;
    let mut conn = connect(&url).await;
    let codecs = two_key_registry();
    let exec_id = insert_execution(&mut conn, "crafted").await;
    append_under_key(
        &mut conn,
        &codecs,
        exec_id,
        "k1",
        0,
        &[started(json!({"a": 1}))],
    )
    .await;

    let row_id: i64 = harvest_events::table
        .filter(harvest_events::workflow_exec_id.eq(exec_id.as_uuid()))
        .select(harvest_events::id)
        .first(&mut conn)
        .await
        .expect("row id");
    let mut data: Value = harvest_events::table
        .find(row_id)
        .select(harvest_events::event_data)
        .first(&mut conn)
        .await
        .expect("row");
    data["data"]["input"] = json!({
        "_harvest_codec_envelope": 2,
        "codec_id": "xor",
        "data": "AAAA",
        "kid": "A".repeat(4096),
    });
    with_guard_off(&mut conn, async |c| {
        diesel::update(harvest_events::table.find(row_id))
            .set(harvest_events::event_data.eq(&data))
            .execute(c)
            .await
    })
    .await
    .expect("update");

    codecs.set_active_key("k2").expect("flip");
    let progress = load_shard_rotation_progress(&mut conn, 0, &codecs)
        .await
        .expect("progress");
    assert!(
        progress.rows_by_key_id.keys().all(|k| k.len() <= 64),
        "an over-long crafted key id must never reach the census: {:?}",
        progress.rows_by_key_id
    );
    assert_eq!(
        progress.rows_remaining(),
        0,
        "crafted input must not be able to hold the retirement gate open"
    );
}

/// Every shard in one fan-out must classify against the **same** active key.
///
/// `GET /admin/codec/rotation` reads each shard on its own connection. A
/// `set_active_key` mid-fan-out could make some shards classify their rows
/// against the outgoing key, as converted. Later shards then classify against
/// the incoming key, as remaining. The response advertises the key that was
/// active when the aggregate was assembled. It can show
/// `rows_remaining_total: 0` under the *new* key while old-key rows remain.
/// The runbook tells an operator to treat that reading as "safe to retire".
///
/// This pins the mechanism the endpoint relies on: classification is against a
/// caller-supplied key, so the caller can pin one for the whole fan-out.
#[tokio::test]
async fn shard_progress_classifies_against_the_pinned_key_not_the_live_one() {
    let (url, _c) = setup_isolated_db().await;
    let mut conn = connect(&url).await;
    let codecs = two_key_registry();
    let exec_id = insert_execution(&mut conn, "pinned_key").await;
    append_under_key(
        &mut conn,
        &codecs,
        exec_id,
        "k1",
        0,
        &[started(json!({"a": 1}))],
    )
    .await;

    // The live registry has moved on to k2, so an unpinned read reports the k1
    // row as still requiring rotation.
    codecs.set_active_key("k2").expect("flip");
    let live = load_shard_rotation_progress(&mut conn, 0, &codecs)
        .await
        .expect("live progress");
    assert_eq!(live.active_key_id, "k2");
    assert_eq!(
        live.rows_remaining(),
        1,
        "against the live key, the k1 row is outstanding"
    );

    // Pinned to k1, the key that was active for an earlier shard in the same
    // fan-out, the same row classifies as already converted.
    let pinned = load_shard_rotation_progress_against(&mut conn, 0, &codecs, "k1")
        .await
        .expect("pinned progress");
    assert_eq!(
        pinned.active_key_id, "k1",
        "the pinned key must be what the shard reports, so the aggregate cannot \
         mix classifications from either side of a flip"
    );
    assert_eq!(
        pinned.rows_remaining(),
        0,
        "against the pinned key, the k1 row is converted"
    );
}

/// Encode `value` under `key_id` using the registry's real encoder, without
/// disturbing which key is active.
fn encode_under(codecs: &PayloadCodecs, key_id: &str, value: &Value) -> Value {
    let restore = codecs.active_key_id();
    codecs.set_active_key(key_id).expect("activate for fixture");
    let encoded = codecs.encode_payload(value).expect("encode");
    codecs.set_active_key(&restore).expect("restore active key");
    encoded
}

/// Insert one `WorkflowStarted` row at an explicit `harvest_events.id`.
///
/// Explicit ids are what let this file construct the id *gap* a late-committing
/// `BIGSERIAL` insert leaves behind; the sequence alone never yields one.
async fn insert_event_at_id(
    conn: &mut AsyncPgConnection,
    exec_id: ExecutionId,
    row_id: i64,
    event_id: i32,
    encoded_input: &Value,
) {
    diesel::sql_query(
        "INSERT INTO harvest_events (id, workflow_exec_id, event_id, event_type, event_data) \
         VALUES ($1, $2, $3, 'WorkflowStarted', $4)",
    )
    .bind::<diesel::sql_types::BigInt, _>(row_id)
    .bind::<diesel::sql_types::Uuid, _>(exec_id.as_uuid())
    .bind::<diesel::sql_types::Integer, _>(event_id)
    .bind::<diesel::sql_types::Jsonb, _>(json!({
        "type": "WorkflowStarted",
        "data": {"input": encoded_input, "timestamp": "2026-08-31T00:00:00Z"}
    }))
    .execute(conn)
    .await
    .expect("insert event at explicit id");
}

/// A row that commits *below* the cursor must still be converted.
///
/// `harvest_events.id` is a `BIGSERIAL`, so an INSERT allocates its id before it
/// commits. A concurrent sweep can scan past an id that is not yet visible and
/// mark the pass complete. Once that row commits, it is behind the cursor, where
/// `WHERE id > resume_from` never looks again.
///
/// The existing reset covers rows a pass *saw and failed to convert*
/// (`unresolved_rows`). It cannot cover a row the pass never saw: nothing
/// counted it, so the pass looked clean and recorded `completed_at`.
///
/// The consequence is a deadlock of the procedure, not data loss. The census
/// keeps reporting the outgoing key, and `retire_codec_key` keeps refusing.
/// Rotation cannot finish until someone resets the cursor by hand.
///
/// This builds the end state directly: a committed old-key row below a
/// completed cursor. Racing an uncommitted INSERT against the sweep would be
/// timing-dependent and flaky in both directions.
#[tokio::test]
async fn a_row_committing_below_the_cursor_is_still_converted() {
    let (url, _c) = setup_isolated_db().await;
    let mut conn = connect(&url).await;
    let codecs = two_key_registry();
    let exec_id = insert_execution(&mut conn, "late_commit").await;

    // Push the cursor high with an explicit id, so an id well below it is
    // guaranteed free for the late arrival.
    let encoded = encode_under(&codecs, "k1", &json!({"early": true}));
    insert_event_at_id(&mut conn, exec_id, 10_000, 0, &encoded).await;

    codecs.set_active_key("k2").expect("flip");
    sweep_codec_reencryption_once(&mut conn, 0, &codecs, 100, &NoOpMetrics)
        .await
        .expect("first pass");

    let cursor = load_shard_rotation_progress(&mut conn, 0, &codecs)
        .await
        .expect("progress")
        .cursor
        .expect("a cursor exists");
    assert_eq!(cursor.last_event_id, 10_000);
    assert!(
        cursor.completed_at.is_some(),
        "the first pass must complete, or this test is not exercising the hazard"
    );

    // The late arrival: below the cursor, still on the outgoing key.
    let late = encode_under(&codecs, "k1", &json!({"late": true}));
    insert_event_at_id(&mut conn, exec_id, 5_000, 1, &late).await;

    // A converged shard must NOT re-census on every tick -- that is a full scan
    // of `harvest_events` at the scanner's interval, forever. So immediately
    // after completion the late row is expected to still be there: the
    // revalidation clock has not come round.
    for _ in 0..3 {
        sweep_codec_reencryption_once(&mut conn, 0, &codecs, 100, &NoOpMetrics)
            .await
            .expect("tick inside the revalidation window");
    }
    let throttled = load_shard_rotation_progress(&mut conn, 0, &codecs)
        .await
        .expect("progress")
        .rows_remaining();
    assert_eq!(
        throttled, 1,
        "inside the revalidation window the sweep must not re-census; if this \
         is 0 the throttle is gone and every tick is scanning the table"
    );

    // Wind the revalidation deadline back past the interval (issue #1258:
    // this is its own column, not `updated_at`). That is the only thing
    // standing between the stranded row and recovery.
    diesel::sql_query(
        "UPDATE harvest_codec_rotation_cursor \
         SET next_revalidation_at = now() - interval '1 minute' WHERE shard_id = 0",
    )
    .execute(&mut conn)
    .await
    .expect("age the cursor");

    // One tick to revalidate and re-open the pass, another to walk it.
    for _ in 0..3 {
        sweep_codec_reencryption_once(&mut conn, 0, &codecs, 100, &NoOpMetrics)
            .await
            .expect("tick after the revalidation window");
    }

    let remaining = load_shard_rotation_progress(&mut conn, 0, &codecs)
        .await
        .expect("progress")
        .rows_remaining();
    assert_eq!(
        remaining, 0,
        "once the revalidation clock comes round, a row that committed below \
         the cursor must still be swept; leaving it there deadlocks retirement \
         forever"
    );
}

/// A cursor belonging to a *different* key must not be reported as the active
/// key's.
///
/// `ShardRotationProgress::cursor` is the resume cursor for the pass of the
/// active key. The sweep filters a stored cursor by `active_key_id` before it
/// resumes. So a rollback cannot resume a pass that the rolled-back-to key
/// finished long ago.
///
/// The reporting path did not apply the same filter. Between a key flip and
/// the next sweep tick of that shard, `GET /admin/codec/rotation` returned the
/// completed cursor of the *previous* key beside the new `active_key_id`. Any
/// consumer reads that as "the new rotation is already done". That includes
/// the operator whom the runbook sends there.
#[tokio::test]
async fn a_cursor_from_another_key_is_not_reported_as_the_active_keys() {
    let (url, _c) = setup_isolated_db().await;
    let mut conn = connect(&url).await;
    let codecs = two_key_registry();
    let exec_id = insert_execution(&mut conn, "cursor_key_scope").await;
    append_under_key(
        &mut conn,
        &codecs,
        exec_id,
        "k1",
        0,
        &[started(json!({"a": 1}))],
    )
    .await;

    // Complete a pass under k2, leaving a k2 cursor with `completed_at` set.
    codecs.set_active_key("k2").expect("flip to k2");
    sweep_codec_reencryption_once(&mut conn, 0, &codecs, 100, &NoOpMetrics)
        .await
        .expect("k2 pass");
    let k2_view = load_shard_rotation_progress(&mut conn, 0, &codecs)
        .await
        .expect("progress under k2");
    let k2_cursor = k2_view.cursor.expect("k2 pass wrote a cursor");
    assert_eq!(k2_cursor.active_key_id, "k2");
    assert!(k2_cursor.completed_at.is_some());

    // Roll forward to k1 -- a different key. The k2 cursor is still the only
    // row in the table, and this read happens before k1's first tick.
    codecs.set_active_key("k1").expect("flip to k1");
    let k1_view = load_shard_rotation_progress(&mut conn, 0, &codecs)
        .await
        .expect("progress under k1");

    assert_eq!(k1_view.active_key_id, "k1");
    assert!(
        k1_view.cursor.is_none(),
        "a cursor recorded for a different key must not be reported as this \
         key's; a completed k2 cursor beside active_key_id=k1 reads as a \
         finished rotation that never ran"
    );
}

/// A completed cursor must still advance over rows it has just examined.
///
/// A converged shard keeps receiving new events. They arrive already under the
/// active key, so there is nothing to convert -- but the sweep still reads and
/// deserializes them. If the cursor does not advance past them, the next tick
/// re-reads the same rows. Each later tick re-reads them plus all new arrivals.
/// That stops only when the batch limit or the five-minute revalidation clock
/// moves the cursor. On an active shard at a 500 ms tick, only `batch_limit`
/// bounds that read amplification.
///
/// `highest_id` is correct in both cases by construction. It is the max id
/// examined, and it falls back to the resume point when the batch is empty.
/// So it costs nothing in the steady state and fixes the active one.
#[tokio::test]
async fn a_completed_cursor_advances_over_rows_it_has_examined() {
    let (url, _c) = setup_isolated_db().await;
    let mut conn = connect(&url).await;
    let codecs = two_key_registry();
    let exec_id = insert_execution(&mut conn, "advance_after_complete").await;
    append_under_key(
        &mut conn,
        &codecs,
        exec_id,
        "k1",
        0,
        &[started(json!({"a": 1}))],
    )
    .await;

    codecs.set_active_key("k2").expect("flip");
    sweep_codec_reencryption_once(&mut conn, 0, &codecs, 100, &NoOpMetrics)
        .await
        .expect("first pass");
    let first_pass = load_shard_rotation_progress(&mut conn, 0, &codecs)
        .await
        .expect("progress")
        .cursor
        .expect("cursor");
    assert!(first_pass.completed_at.is_some());
    let settled_at = first_pass.last_event_id;

    // New traffic on a converged shard: already under the active key, so
    // nothing to convert -- but the sweep reads them all the same. Fewer than
    // `batch_limit`, so the batch is underfilled and `reached_end` is true.
    append_under_key(
        &mut conn,
        &codecs,
        exec_id,
        "k2",
        1,
        &[completed(json!({"b": 2}))],
    )
    .await;

    sweep_codec_reencryption_once(&mut conn, 0, &codecs, 100, &NoOpMetrics)
        .await
        .expect("tick over the new rows");

    let after = load_shard_rotation_progress(&mut conn, 0, &codecs)
        .await
        .expect("progress")
        .cursor
        .expect("cursor");
    assert!(
        after.last_event_id > settled_at,
        "the cursor must advance over rows the tick already examined ({} -> {}); \
         standing still re-reads them on every tick until the batch limit or the \
         revalidation clock moves it",
        settled_at,
        after.last_event_id
    );
    assert!(
        after.completed_at.is_some(),
        "advancing over already-converted rows must not un-complete the pass"
    );
}

// ── issue #1257: the cursor write is a compare-and-swap ──────────────────────

#[tokio::test]
async fn a_stale_cursor_write_cannot_overwrite_newer_progress() {
    // Two sweepers can read the same cursor row and each compute their own
    // next state from it. Without a guard, whichever write commits last wins
    // outright, even when it started from an older read. The cursor then
    // moves backward and `rows_reencrypted` can decrease -- the race issue
    // #1257 reports.
    //
    // Exercised directly against `write_cursor`, the same way
    // `a_stale_read_can_never_overwrite_a_committed_erasure` exercises
    // `compare_and_swap_event` directly. The batch-oriented sweep entry
    // point runs single-threaded on one connection. It cannot express two
    // writers racing the same read.
    let (url, _c) = setup_isolated_db().await;
    let mut conn = connect(&url).await;
    let shard = ShardId::new(0);

    // The baseline both sweepers read: last_event_id 100, 50 rows converted.
    let applied = write_cursor(&mut conn, shard, "k2", 100, 50, 0, None)
        .await
        .expect("baseline write");
    assert!(applied, "an insert with no prior row must always apply");

    // The winner commits progress computed from that baseline first.
    let applied = write_cursor(&mut conn, shard, "k2", 200, 60, 0, None)
        .await
        .expect("winner write");
    assert!(applied, "a forward write over the row it read must apply");

    // The loser also read the 100 / 50 baseline, and only now commits its
    // own, smaller, progress.
    let applied = write_cursor(&mut conn, shard, "k2", 150, 55, 0, None)
        .await
        .expect("stale write");
    assert!(
        !applied,
        "a write computed from a stale read must be dropped, not applied"
    );

    let cursor = cursor_row(&mut conn, 0).await.expect("cursor row");
    assert_eq!(
        cursor.last_event_id, 200,
        "the cursor must not move backward"
    );
    assert_eq!(
        cursor.rows_reencrypted, 60,
        "the rewrite total must not decrease"
    );
}

#[tokio::test]
async fn a_deliberate_rewind_to_zero_always_applies() {
    // `last_event_id = 0` is the deliberate reset a pass takes when it
    // leaves rows unresolved (see `sweep_codec_reencryption_once`). The CAS
    // guard must not mistake that reset for a stale write and drop it.
    // That holds even over a stored `last_event_id` that is higher, as
    // long as `rows_reencrypted` still holds or grows (held equal here).
    let (url, _c) = setup_isolated_db().await;
    let mut conn = connect(&url).await;
    let shard = ShardId::new(0);

    let applied = write_cursor(&mut conn, shard, "k2", 500, 40, 0, None)
        .await
        .expect("baseline write");
    assert!(applied, "the baseline write must apply");

    let applied = write_cursor(&mut conn, shard, "k2", 0, 40, 3, None)
        .await
        .expect("rewind write");
    assert!(applied, "a rewind to last_event_id = 0 must always apply");

    let cursor = cursor_row(&mut conn, 0).await.expect("cursor row");
    assert_eq!(cursor.last_event_id, 0);
    assert_eq!(cursor.unresolved_rows, 3);
}

#[tokio::test]
async fn a_stale_rewind_cannot_decrease_rows_reencrypted() {
    // A rewind resets `last_event_id` to 0 unconditionally, but the row it
    // writes is still one write. The `WHERE` guard must not let that
    // exemption carry `rows_reencrypted` down with it.
    //
    // Two sweepers can each read the same baseline. Each loses some of
    // its own rows to the other's `compare_and_swap_event`. Each then
    // lands in the `unresolved_total > 0` rewind branch with a different
    // `rows_reencrypted_total`, computed from that one shared read.
    let (url, _c) = setup_isolated_db().await;
    let mut conn = connect(&url).await;
    let shard = ShardId::new(0);

    // The baseline both sweepers read: 100 rows already converted.
    let applied = write_cursor(&mut conn, shard, "k2", 500, 100, 0, None)
        .await
        .expect("baseline write");
    assert!(applied, "the baseline write must apply");

    // The winner converts 30 more of its own rows, then loses the rest of
    // its batch to the other sweeper. It rewinds at 100 + 30 = 130.
    let applied = write_cursor(&mut conn, shard, "k2", 0, 130, 20, None)
        .await
        .expect("winner rewind");
    assert!(applied, "the winner's rewind must apply");

    // The loser read the SAME 100-row baseline. It converted only 20 of
    // its own rows, and also rewinds at 100 + 20 = 120. That is lower than
    // what is now stored, even though its own `last_event_id` write is
    // the deliberate reset that always applies.
    let applied = write_cursor(&mut conn, shard, "k2", 0, 120, 30, None)
        .await
        .expect("stale rewind");
    assert!(
        !applied,
        "a rewind computed from a stale read must not decrease rows_reencrypted"
    );

    let cursor = cursor_row(&mut conn, 0).await.expect("cursor row");
    assert_eq!(
        cursor.rows_reencrypted, 130,
        "the winner's higher count must survive the loser's rewind"
    );
}

#[tokio::test]
async fn a_new_active_key_always_starts_a_fresh_pass() {
    // A cursor recorded against a different key belongs to a different pass
    // entirely. Its `last_event_id` and `rows_reencrypted` are not
    // comparable to the new key's. A fresh pass must apply even when both
    // read lower than the old key's.
    let (url, _c) = setup_isolated_db().await;
    let mut conn = connect(&url).await;
    let shard = ShardId::new(0);

    write_cursor(&mut conn, shard, "k1", 900, 80, 0, None)
        .await
        .expect("k1 pass write");

    let applied = write_cursor(&mut conn, shard, "k2", 10, 1, 0, None)
        .await
        .expect("k2 pass write");
    assert!(
        applied,
        "a cursor write for a different active key must always apply"
    );

    let cursor = cursor_row(&mut conn, 0).await.expect("cursor row");
    assert_eq!(cursor.active_key_id, "k2");
    assert_eq!(cursor.last_event_id, 10);
    assert_eq!(
        cursor.rows_reencrypted, 1,
        "the fresh pass's own count must land, not a value carried over"
    );
}

// ── issue #1258: the revalidation deadline is its own column ────────────────

/// An ordinary write to an already-completed cursor must not reset the
/// revalidation deadline.
///
/// Before this fix, `updated_at` did two jobs: cursor liveness, and the
/// revalidation throttle's deadline. A batch that converts nothing but still
/// advances `last_event_id` — the steady state on a busy, already-converged
/// shard — reset both at once. This pins the fix: the two jobs now live on
/// separate columns, and only one of them moves here.
#[tokio::test]
async fn an_ordinary_advancing_write_does_not_reset_the_revalidation_deadline() {
    let (url, _c) = setup_isolated_db().await;
    let mut conn = connect(&url).await;
    let codecs = two_key_registry();
    let exec_id = insert_execution(&mut conn, "deadline_survives_advance").await;
    append_under_key(
        &mut conn,
        &codecs,
        exec_id,
        "k1",
        0,
        &[started(json!({"a": 1}))],
    )
    .await;

    codecs.set_active_key("k2").expect("flip");
    sweep_codec_reencryption_once(&mut conn, 0, &codecs, 100, &NoOpMetrics)
        .await
        .expect("first pass");
    let first = load_shard_rotation_progress(&mut conn, 0, &codecs)
        .await
        .expect("progress")
        .cursor
        .expect("cursor written");
    assert!(
        first.completed_at.is_some(),
        "the pass must converge, or this test does not exercise the hazard"
    );
    let armed_at = first
        .next_revalidation_at
        .expect("a completed pass must arm the revalidation deadline");

    // Ordinary busy traffic: already under the active key, nothing to
    // convert, but the batch is non-empty and the cursor advances over it.
    append_under_key(
        &mut conn,
        &codecs,
        exec_id,
        "k2",
        1,
        &[completed(json!({"b": 2}))],
    )
    .await;
    sweep_codec_reencryption_once(&mut conn, 0, &codecs, 100, &NoOpMetrics)
        .await
        .expect("busy tick");
    let second = load_shard_rotation_progress(&mut conn, 0, &codecs)
        .await
        .expect("progress")
        .cursor
        .expect("cursor still there");

    assert!(
        second.last_event_id > first.last_event_id,
        "the tick must be an ordinary advancing write, or this test proves \
         nothing"
    );
    assert!(
        second.completed_at.is_some(),
        "advancing over already-converted rows must not un-complete the pass"
    );
    assert_eq!(
        second.next_revalidation_at,
        Some(armed_at),
        "an ordinary advancing write must not move the revalidation deadline; \
         a busy shard that never idles would starve revalidation forever"
    );
    assert!(
        second.updated_at > first.updated_at,
        "updated_at still means last write, so the advancing write must move it"
    );
}

/// A converged shard that keeps receiving ordinary traffic must still
/// revalidate once the deadline comes due.
///
/// This is the scenario issue #1258 reports. On the single-column design, an
/// ordinary advancing write reset the same timestamp the claim throttled on.
/// So a shard receiving traffic within every interval never saw the claim's
/// predicate hold. A row committed below the cursor was never found again.
#[tokio::test]
async fn a_busy_shard_still_revalidates_once_the_deadline_is_due() {
    let (url, _c) = setup_isolated_db().await;
    let mut conn = connect(&url).await;
    let codecs = two_key_registry();
    let exec_id = insert_execution(&mut conn, "busy_revalidation").await;

    // Push the cursor high with an explicit id, so an id well below it is
    // guaranteed free for the late arrival.
    let encoded = encode_under(&codecs, "k1", &json!({"early": true}));
    insert_event_at_id(&mut conn, exec_id, 10_000, 0, &encoded).await;

    codecs.set_active_key("k2").expect("flip");
    sweep_codec_reencryption_once(&mut conn, 0, &codecs, 100, &NoOpMetrics)
        .await
        .expect("first pass");
    let first_pass = load_shard_rotation_progress(&mut conn, 0, &codecs)
        .await
        .expect("progress")
        .cursor
        .expect("cursor exists");
    assert!(
        first_pass.completed_at.is_some(),
        "the pass must converge, or this test does not exercise the hazard"
    );

    // The late arrival: below the cursor, still on the outgoing key.
    let late = encode_under(&codecs, "k1", &json!({"late": true}));
    insert_event_at_id(&mut conn, exec_id, 5_000, 1, &late).await;

    // Ordinary busy traffic, well before the deadline is due. Each row
    // already carries the active key, so there is nothing to convert. The
    // batch is still non-empty, so the cursor advances over it every tick.
    for (i, row_id) in (10_001..10_004).enumerate() {
        let busy = encode_under(&codecs, "k2", &json!({"busy": i}));
        let event_id = 2 + i32::try_from(i).expect("small loop index");
        insert_event_at_id(&mut conn, exec_id, row_id, event_id, &busy).await;
        sweep_codec_reencryption_once(&mut conn, 0, &codecs, 100, &NoOpMetrics)
            .await
            .expect("busy tick before the deadline");
    }
    assert_eq!(
        load_shard_rotation_progress(&mut conn, 0, &codecs)
            .await
            .expect("progress")
            .rows_remaining(),
        1,
        "ordinary busy traffic before the deadline must not trigger an early \
         re-census"
    );

    // Simulate the interval elapsing.
    diesel::sql_query(
        "UPDATE harvest_codec_rotation_cursor \
         SET next_revalidation_at = now() - interval '1 minute' WHERE shard_id = 0",
    )
    .execute(&mut conn)
    .await
    .expect("age the deadline");

    // More busy traffic lands right at the due deadline. It must not stop
    // the claim from firing.
    for (i, row_id) in (10_004..10_007).enumerate() {
        let busy = encode_under(&codecs, "k2", &json!({"busy": i}));
        let event_id = 5 + i32::try_from(i).expect("small loop index");
        insert_event_at_id(&mut conn, exec_id, row_id, event_id, &busy).await;
        sweep_codec_reencryption_once(&mut conn, 0, &codecs, 100, &NoOpMetrics)
            .await
            .expect("busy tick at the due deadline");
    }

    assert_eq!(
        load_shard_rotation_progress(&mut conn, 0, &codecs)
            .await
            .expect("progress")
            .rows_remaining(),
        0,
        "once due, revalidation must still run and convert the stranded row, \
         even on a shard that never goes idle"
    );
}

/// A fresh pass under a different key must arm its own deadline, not
/// inherit the previous key's.
///
/// `write_cursor`'s `next_revalidation_at` CASE only checked whether
/// `completed_at` transitioned away from `NULL`. A key rotation followed by
/// a rollback can complete a fresh pass while the STORED `completed_at` is
/// already non-`NULL`. That value belongs to the previous key's pass, not
/// this one. So that check alone would carry the old deadline forward
/// instead of arming a new one.
#[tokio::test]
async fn a_fresh_pass_under_a_different_key_arms_its_own_deadline() {
    let (url, _c) = setup_isolated_db().await;
    let mut conn = connect(&url).await;
    let codecs = two_key_registry();
    let exec_id = insert_execution(&mut conn, "rollback_deadline").await;
    append_under_key(
        &mut conn,
        &codecs,
        exec_id,
        "k1",
        0,
        &[started(json!({"a": 1}))],
    )
    .await;

    // Forward: k1 -> k2, pass completes and arms a deadline.
    codecs.set_active_key("k2").expect("flip to k2");
    sweep_codec_reencryption_once(&mut conn, 0, &codecs, 100, &NoOpMetrics)
        .await
        .expect("forward sweep");
    assert!(
        load_shard_rotation_progress(&mut conn, 0, &codecs)
            .await
            .expect("progress")
            .cursor
            .expect("cursor")
            .completed_at
            .is_some(),
        "the forward pass must complete, or this test does not exercise the \
         hazard"
    );

    // Push that deadline far into the past, so a stale inherited value is
    // unmistakably different from a freshly armed one.
    diesel::sql_query(
        "UPDATE harvest_codec_rotation_cursor \
         SET next_revalidation_at = now() - interval '1 hour' WHERE shard_id = 0",
    )
    .execute(&mut conn)
    .await
    .expect("age the k2 deadline");

    // Roll back to k1. The row converts back in one tick, so this pass
    // completes immediately. The k2 row's stale `completed_at` and
    // deadline are still sitting in the table when the write happens.
    codecs.set_active_key("k1").expect("roll back to k1");
    sweep_codec_reencryption_once(&mut conn, 0, &codecs, 100, &NoOpMetrics)
        .await
        .expect("rollback sweep");

    let cursor = load_shard_rotation_progress(&mut conn, 0, &codecs)
        .await
        .expect("progress")
        .cursor
        .expect("k1's fresh pass wrote a cursor");
    assert_eq!(cursor.active_key_id, "k1");
    assert!(
        cursor.completed_at.is_some(),
        "the rollback pass must also complete"
    );
    let deadline = cursor
        .next_revalidation_at
        .expect("a completed pass must have an armed deadline");
    assert!(
        deadline > Timestamp::now(),
        "a fresh pass under a different key must arm its own deadline, not \
         inherit the previous key's stale one; got {deadline:?}"
    );
}

/// A claimed revalidation on an idle shard must still refresh `updated_at`.
///
/// The churn guard skips [`write_cursor`] whenever a tick changes nothing
/// the cursor tracks. On an idle, fully-converged shard whose deadline just
/// came due, the claim is the ONLY write that tick makes.
///
/// If the claim did not also touch `updated_at`, a healthy, periodically
/// re-censused shard would read wrong. Its cursor would look as though it
/// had never been written since the original pass completed.
#[tokio::test]
async fn a_claimed_idle_revalidation_still_bumps_updated_at() {
    let (url, _c) = setup_isolated_db().await;
    let mut conn = connect(&url).await;
    let codecs = two_key_registry();
    let exec_id = insert_execution(&mut conn, "idle_claim_updated_at").await;
    append_under_key(
        &mut conn,
        &codecs,
        exec_id,
        "k1",
        0,
        &[started(json!({"a": 1}))],
    )
    .await;

    codecs.set_active_key("k2").expect("flip");
    sweep_codec_reencryption_once(&mut conn, 0, &codecs, 100, &NoOpMetrics)
        .await
        .expect("first pass");
    let first = load_shard_rotation_progress(&mut conn, 0, &codecs)
        .await
        .expect("progress")
        .cursor
        .expect("cursor written");
    assert!(
        first.completed_at.is_some(),
        "the pass must converge, or this test does not exercise the hazard"
    );

    // Simulate the interval elapsing, with no traffic at all in between.
    diesel::sql_query(
        "UPDATE harvest_codec_rotation_cursor \
         SET next_revalidation_at = now() - interval '1 minute' WHERE shard_id = 0",
    )
    .execute(&mut conn)
    .await
    .expect("age the deadline");

    // Idle tick: no new rows, so the batch is empty and the churn guard
    // would skip `write_cursor` entirely if the claim did not fire.
    sweep_codec_reencryption_once(&mut conn, 0, &codecs, 100, &NoOpMetrics)
        .await
        .expect("idle tick at the due deadline");

    let second = load_shard_rotation_progress(&mut conn, 0, &codecs)
        .await
        .expect("progress")
        .cursor
        .expect("cursor still there");
    assert!(
        second.next_revalidation_at > first.next_revalidation_at,
        "the deadline must have been claimed and rearmed"
    );
    assert!(
        second.updated_at > first.updated_at,
        "the claim is the only write this idle tick makes, so it must be \
         the one that keeps updated_at from reading as stale forever on a \
         healthy, periodically-revalidated shard"
    );
}

// ── issue #1979: the sweep and the census cover the codec columns ───────────

/// The ids of the rows [`seed_codec_columns`] wrote.
struct SeededColumns {
    exec_id: ExecutionId,
    signal_id: Uuid,
}

const COLUMN_INPUT: &str = "column-input-ssn";
const COLUMN_OUTPUT: &str = "column-output-card";
const COLUMN_MEMO: &str = "column-memo-note";
const COLUMN_SIGNAL: &str = "column-signal-pin";
const COLUMN_DLQ: &str = "column-dlq-email";
const COLUMN_SUMMARY: &str = "column-summary-result";
const COLUMN_TASK_INPUT: &str = "column-task-input";
const COLUMN_TASK_OUTPUT: &str = "column-task-output";
const COLUMN_ACTIVITY_INPUT: &str = "column-activity-input";
const COLUMN_ACTIVITY_OUTPUT: &str = "column-activity-output";
const COLUMN_HEARTBEAT: &str = "column-heartbeat";
const COLUMN_DELIVERY: &str = "column-delivery";
const COLUMN_DEBOUNCE: &str = "column-debounce";
const COLUMN_THROTTLE: &str = "column-throttle";
const COLUMN_OUTBOX: &str = "column-outbox";
const COLUMN_BATCH: &str = "column-batch";
const COLUMN_BATCH_BUFFER: &str = "column-batch-buffer";
const COLUMN_CHILD_SPEC: &str = "column-child-spec";
const COLUMN_SCHEDULE: &str = "column-schedule";
const COLUMN_EXEC_HEADERS: &str = "column-exec-headers";
const COLUMN_START_HEADERS: &str = "column-start-headers";
const COLUMN_START_MEMO: &str = "column-start-memo";
const COLUMN_TASK_HEADERS: &str = "column-task-headers";
const COLUMN_ENTITY_STATE: &str = "column-entity-state";
const COLUMN_SCHEDULE_OVERRIDE: &str = "column-schedule-override";
const COLUMN_KEPT_LOCAL: &str = "column-kept-local";

/// The cells one [`seed_codec_columns`] call writes. A workflow task row and
/// an activity task row each hold an input and an output. The activity row
/// also holds a heartbeat. The event batch buffer holds one element, and the
/// census counts its row once. Every other swept column holds one cell.
/// `the_seed_covers_every_codec_column` pins this to `CODEC_COLUMNS`.
const CELLS_PER_SEED: usize = 30;

/// Write one envelope under `key_id` into every swept codec column.
async fn seed_codec_columns(
    conn: &mut AsyncPgConnection,
    codecs: &PayloadCodecs,
    key_id: &str,
) -> SeededColumns {
    let exec_id = insert_execution(conn, "column_rotation").await;
    diesel::sql_query(
        "UPDATE harvest_workflow_executions \
         SET input = $1, output = $2, memo = $3, context_headers = $5 WHERE id = $4",
    )
    .bind::<diesel::sql_types::Jsonb, _>(encode_under(codecs, key_id, &json!(COLUMN_INPUT)))
    .bind::<diesel::sql_types::Jsonb, _>(encode_under(codecs, key_id, &json!(COLUMN_OUTPUT)))
    .bind::<diesel::sql_types::Jsonb, _>(encode_under(codecs, key_id, &json!(COLUMN_MEMO)))
    .bind::<diesel::sql_types::Uuid, _>(exec_id.as_uuid())
    .bind::<diesel::sql_types::Jsonb, _>(encode_under(codecs, key_id, &json!(COLUMN_EXEC_HEADERS)))
    .execute(conn)
    .await
    .expect("encode execution columns");

    let signal_id = Uuid::new_v4();
    diesel::sql_query(
        "INSERT INTO harvest_signals (id, workflow_exec_id, signal_name, payload) \
         VALUES ($1, $2, 'go', $3)",
    )
    .bind::<diesel::sql_types::Uuid, _>(signal_id)
    .bind::<diesel::sql_types::Uuid, _>(exec_id.as_uuid())
    .bind::<diesel::sql_types::Jsonb, _>(encode_under(codecs, key_id, &json!(COLUMN_SIGNAL)))
    .execute(conn)
    .await
    .expect("insert signal");

    diesel::sql_query(
        "INSERT INTO harvest_dead_letters \
         (id, original_task_id, queue_name, task_type, workflow_exec_id, input, error, attempts) \
         VALUES ($1, $2, 'default', 'ACTIVITY', $3, $4, 'boom', 1)",
    )
    .bind::<diesel::sql_types::Uuid, _>(Uuid::new_v4())
    .bind::<diesel::sql_types::Uuid, _>(Uuid::new_v4())
    .bind::<diesel::sql_types::Uuid, _>(exec_id.as_uuid())
    .bind::<diesel::sql_types::Jsonb, _>(encode_under(codecs, key_id, &json!(COLUMN_DLQ)))
    .execute(conn)
    .await
    .expect("insert dead letter");

    diesel::sql_query(
        "INSERT INTO harvest_execution_summaries \
         (execution_id, workflow_name, workflow_id, state, started_at, completed_at, shard_id, result) \
         VALUES ($1, 'column_rotation', $2, 'COMPLETED', now(), now(), 0, $3)",
    )
    .bind::<diesel::sql_types::Uuid, _>(Uuid::new_v4())
    .bind::<diesel::sql_types::Text, _>(Uuid::new_v4().to_string())
    .bind::<diesel::sql_types::Jsonb, _>(encode_under(codecs, key_id, &json!(COLUMN_SUMMARY)))
    .execute(conn)
    .await
    .expect("insert summary");

    diesel::sql_query(
        "INSERT INTO harvest_task_queue \
         (id, queue_name, task_type, workflow_exec_id, input, output, state) \
         VALUES ($1, 'default', 'workflow', $2, $3, $4, 'COMPLETED')",
    )
    .bind::<diesel::sql_types::Uuid, _>(Uuid::new_v4())
    .bind::<diesel::sql_types::Uuid, _>(exec_id.as_uuid())
    .bind::<diesel::sql_types::Jsonb, _>(encode_under(codecs, key_id, &json!(COLUMN_TASK_INPUT)))
    .bind::<diesel::sql_types::Jsonb, _>(encode_under(codecs, key_id, &json!(COLUMN_TASK_OUTPUT)))
    .execute(conn)
    .await
    .expect("insert workflow task");

    seed_short_lived_columns(conn, codecs, key_id, exec_id).await;

    SeededColumns { exec_id, signal_id }
}

/// Write one envelope into each short-lived copy (issue #2043).
async fn seed_short_lived_columns(
    conn: &mut AsyncPgConnection,
    codecs: &PayloadCodecs,
    key_id: &str,
    exec_id: ExecutionId,
) {
    use diesel::sql_types::{Jsonb, Text, Uuid as SqlUuid};
    let cell = |plain: &str| encode_under(codecs, key_id, &json!(plain));
    // The start options of a buffered start. Two keys hold an envelope, and
    // the third is configuration that the sweep must leave as it is.
    let start_options = || {
        json!({
            "context_headers": cell(COLUMN_START_HEADERS),
            "memo": cell(COLUMN_START_MEMO),
            "reuse_policy": "reject_duplicate",
        })
    };

    diesel::sql_query(
        "INSERT INTO harvest_task_queue \
         (id, queue_name, task_type, workflow_exec_id, input, output, heartbeat_details, \
          context_headers, state) \
         VALUES ($1, 'default', 'activity', $2, $3, $4, $5, $6, 'COMPLETED')",
    )
    .bind::<SqlUuid, _>(Uuid::new_v4())
    .bind::<SqlUuid, _>(exec_id.as_uuid())
    .bind::<Jsonb, _>(cell(COLUMN_ACTIVITY_INPUT))
    .bind::<Jsonb, _>(cell(COLUMN_ACTIVITY_OUTPUT))
    .bind::<Jsonb, _>(cell(COLUMN_HEARTBEAT))
    .bind::<Jsonb, _>(cell(COLUMN_TASK_HEADERS))
    .execute(conn)
    .await
    .expect("insert activity task");

    diesel::sql_query(
        "INSERT INTO harvest_completion_deliveries \
         (id, workflow_exec_id, callback_index, workflow_name, workflow_id, target_url, \
          event_filter, terminal_state, payload, max_attempts, retry_policy) \
         VALUES ($1, $2, 0, 'column_rotation', 'wf', 'https://api.example.com/hook', \
                 '{}'::jsonb, 'COMPLETED', $3, 3, '{}'::jsonb)",
    )
    .bind::<SqlUuid, _>(Uuid::new_v4())
    .bind::<SqlUuid, _>(exec_id.as_uuid())
    .bind::<Jsonb, _>(cell(COLUMN_DELIVERY))
    .execute(conn)
    .await
    .expect("insert delivery");

    diesel::sql_query(
        "INSERT INTO harvest_debounce \
         (id, workflow_name, debounce_key, workflow_id, queue_name, last_input, start_options, \
          effective_fire_at, max_fire_at) \
         VALUES ($1, 'column_rotation', $2, 'wf', 'default', $3, $4, now(), now())",
    )
    .bind::<SqlUuid, _>(Uuid::new_v4())
    .bind::<Text, _>(Uuid::new_v4().to_string())
    .bind::<Jsonb, _>(cell(COLUMN_DEBOUNCE))
    .bind::<Jsonb, _>(start_options())
    .execute(conn)
    .await
    .expect("insert debounce row");

    diesel::sql_query(
        "INSERT INTO harvest_start_throttle \
         (id, workflow_name, throttle_key, bucket_key, workflow_id, queue_name, input, \
          start_options) \
         VALUES ($1, 'column_rotation', $2, 'bucket', $3, 'default', $4, $5)",
    )
    .bind::<SqlUuid, _>(Uuid::new_v4())
    .bind::<Text, _>(Uuid::new_v4().to_string())
    .bind::<Text, _>(Uuid::new_v4().to_string())
    .bind::<Jsonb, _>(cell(COLUMN_THROTTLE))
    .bind::<Jsonb, _>(start_options())
    .execute(conn)
    .await
    .expect("insert throttle row");

    diesel::sql_query(
        "INSERT INTO harvest_completion_trigger_outbox \
         (id, source_exec_id, trigger_id, target_shard, target_workflow_name, \
          target_workflow_id, target_input, priority, max_workflow_input_bytes) \
         VALUES ($1, $2, $3, 0, 'column_rotation', $4, $5, '0'::jsonb, 1000000)",
    )
    .bind::<SqlUuid, _>(Uuid::new_v4())
    .bind::<SqlUuid, _>(Uuid::new_v4())
    .bind::<SqlUuid, _>(Uuid::new_v4())
    .bind::<Text, _>(Uuid::new_v4().to_string())
    .bind::<Jsonb, _>(cell(COLUMN_OUTBOX))
    .execute(conn)
    .await
    .expect("insert outbox row");

    diesel::sql_query(
        "INSERT INTO harvest_batch_jobs (id, action, filter, signal_name, signal_payload) \
         VALUES ($1, 'Signal', '{}'::jsonb, 'go', $2)",
    )
    .bind::<SqlUuid, _>(Uuid::new_v4())
    .bind::<Jsonb, _>(cell(COLUMN_BATCH))
    .execute(conn)
    .await
    .expect("insert batch job");

    insert_batch_buffer(conn, &[cell(COLUMN_BATCH_BUFFER)], &start_options()).await;

    diesel::sql_query(
        "INSERT INTO harvest_cross_shard_children \
         (child_exec_id, parent_exec_id, target_shard, workflow_name, child_spec) \
         VALUES ($1, $2, 1, 'column_rotation', $3)",
    )
    .bind::<SqlUuid, _>(Uuid::new_v4())
    .bind::<SqlUuid, _>(exec_id.as_uuid())
    .bind::<Jsonb, _>(cell(COLUMN_CHILD_SPEC))
    .execute(conn)
    .await
    .expect("insert child spec");

    diesel::sql_query(
        "INSERT INTO harvest_schedules (id, workflow_name, workflow_input) \
         VALUES ($1, $2, $3)",
    )
    .bind::<SqlUuid, _>(Uuid::new_v4())
    .bind::<Text, _>(format!("column_rotation_{}", Uuid::new_v4().simple()))
    .bind::<Jsonb, _>(cell(COLUMN_SCHEDULE))
    .execute(conn)
    .await
    .expect("insert schedule");

    // The entity state projection (issue #2259). A trigger writes it in
    // production. The seed writes the cell directly.
    diesel::sql_query(
        "INSERT INTO harvest_entity_state \
         (workflow_name, workflow_id, execution_id, event_id, event_row_id, snapshot) \
         VALUES ('column_rotation', $1, $2, 0, 0, $3)",
    )
    .bind::<Text, _>(Uuid::new_v4().to_string())
    .bind::<SqlUuid, _>(exec_id.as_uuid())
    .bind::<Jsonb, _>(cell(COLUMN_ENTITY_STATE))
    .execute(conn)
    .await
    .expect("insert entity state");

    // The input of a schedule override.
    diesel::sql_query(
        "INSERT INTO harvest_schedule_overrides (kind, name, workflow_input, updated_by) \
         VALUES ('workflow', $1, $2, 'test')",
    )
    .bind::<Text, _>(format!("column_rotation_{}", Uuid::new_v4().simple()))
    .bind::<Jsonb, _>(cell(COLUMN_SCHEDULE_OVERRIDE))
    .execute(conn)
    .await
    .expect("insert schedule override");

    // The output of a local body whose attempt did not commit.
    diesel::sql_query(
        "INSERT INTO harvest_kept_local_results \
         (workflow_exec_id, activity_id, attempt, activity_name, succeeded, output) \
         VALUES ($1, $2, 1, 'column_rotation', TRUE, $3)",
    )
    .bind::<SqlUuid, _>(exec_id.as_uuid())
    .bind::<SqlUuid, _>(Uuid::new_v4())
    .bind::<Jsonb, _>(cell(COLUMN_KEPT_LOCAL))
    .execute(conn)
    .await
    .expect("insert kept local result");
}

/// Insert one event batch row that buffers `elements` (issue #2043).
async fn insert_batch_buffer(
    conn: &mut AsyncPgConnection,
    elements: &[Value],
    start_options: &Value,
) {
    use diesel::sql_types::{Jsonb, Text, Uuid as SqlUuid};
    diesel::sql_query(
        "INSERT INTO harvest_event_batches \
         (id, workflow_name, batch_key, workflow_id, queue_name, buffered_payloads, \
          start_options, fire_at, max_size, shard_id, created_at, updated_at) \
         VALUES ($1, 'column_rotation', $2, 'wf', 'default', $3, $4, \
                 now() + interval '1 day', 100, 0, now(), now())",
    )
    .bind::<SqlUuid, _>(Uuid::new_v4())
    .bind::<Text, _>(Uuid::new_v4().to_string())
    .bind::<Jsonb, _>(Value::Array(elements.to_vec()))
    .bind::<Jsonb, _>(start_options.clone())
    .execute(conn)
    .await
    .expect("insert batch buffer");
}

/// Every swept codec cell on the shard, as `(column, stored value)`, in
/// `CODEC_COLUMNS` order, then by primary key.
async fn codec_cells(conn: &mut AsyncPgConnection) -> Vec<(String, Value)> {
    #[derive(diesel::QueryableByName)]
    struct Cell {
        #[diesel(sql_type = diesel::sql_types::Text)]
        column_name: String,
        #[diesel(sql_type = diesel::sql_types::Jsonb)]
        value: Value,
    }
    let cells: Vec<Cell> = diesel::sql_query(
        "SELECT column_name, value FROM ( \
           SELECT 1 AS ord, id::TEXT AS row_id, 'input' AS column_name, input AS value \
             FROM harvest_workflow_executions \
           UNION ALL SELECT 2, id::TEXT, 'output', output FROM harvest_workflow_executions \
             WHERE output IS NOT NULL \
           UNION ALL SELECT 3, id::TEXT, 'memo', memo FROM harvest_workflow_executions \
             WHERE memo IS NOT NULL \
           UNION ALL SELECT 4, id::TEXT, 'payload', payload FROM harvest_signals \
           UNION ALL SELECT 5, id::TEXT, 'dlq_input', input FROM harvest_dead_letters \
           UNION ALL SELECT 6, execution_id::TEXT, 'result', result FROM harvest_execution_summaries \
             WHERE result IS NOT NULL \
           UNION ALL SELECT 7, id::TEXT, 'task_input', input FROM harvest_task_queue \
           UNION ALL SELECT 8, id::TEXT, 'task_output', output FROM harvest_task_queue \
             WHERE output IS NOT NULL \
           UNION ALL SELECT 9, id::TEXT, 'heartbeat', heartbeat_details FROM harvest_task_queue \
             WHERE heartbeat_details IS NOT NULL \
           UNION ALL SELECT 10, id::TEXT, 'delivery', payload FROM harvest_completion_deliveries \
           UNION ALL SELECT 11, id::TEXT, 'debounce', last_input FROM harvest_debounce \
           UNION ALL SELECT 12, id::TEXT, 'throttle', input FROM harvest_start_throttle \
           UNION ALL SELECT 13, id::TEXT, 'outbox', target_input \
             FROM harvest_completion_trigger_outbox \
           UNION ALL SELECT 14, id::TEXT, 'batch', signal_payload FROM harvest_batch_jobs \
             WHERE signal_payload IS NOT NULL \
           UNION ALL SELECT 15, b.id::TEXT, 'batch_buffer', e.value \
             FROM harvest_event_batches b \
             CROSS JOIN LATERAL jsonb_array_elements(b.buffered_payloads) e(value) \
           UNION ALL SELECT 16, child_exec_id::TEXT, 'child_spec', child_spec \
             FROM harvest_cross_shard_children \
           UNION ALL SELECT 17, id::TEXT, 'schedule', workflow_input \
             FROM harvest_schedules WHERE workflow_input IS NOT NULL \
           UNION ALL SELECT 18, id::TEXT, 'exec_headers', context_headers \
             FROM harvest_workflow_executions WHERE context_headers IS NOT NULL \
           UNION ALL SELECT 19, id::TEXT, 'task_headers', context_headers \
             FROM harvest_task_queue WHERE context_headers IS NOT NULL \
           UNION ALL SELECT 20, id::TEXT, 'debounce_headers', start_options -> 'context_headers' \
             FROM harvest_debounce WHERE start_options -> 'context_headers' IS NOT NULL \
           UNION ALL SELECT 21, id::TEXT, 'debounce_memo', start_options -> 'memo' \
             FROM harvest_debounce WHERE start_options -> 'memo' IS NOT NULL \
           UNION ALL SELECT 22, id::TEXT, 'throttle_headers', start_options -> 'context_headers' \
             FROM harvest_start_throttle WHERE start_options -> 'context_headers' IS NOT NULL \
           UNION ALL SELECT 23, id::TEXT, 'throttle_memo', start_options -> 'memo' \
             FROM harvest_start_throttle WHERE start_options -> 'memo' IS NOT NULL \
           UNION ALL SELECT 24, id::TEXT, 'batch_headers', start_options -> 'context_headers' \
             FROM harvest_event_batches WHERE start_options -> 'context_headers' IS NOT NULL \
           UNION ALL SELECT 25, id::TEXT, 'batch_memo', start_options -> 'memo' \
             FROM harvest_event_batches WHERE start_options -> 'memo' IS NOT NULL \
           UNION ALL SELECT 26, id::TEXT, 'entity_state', snapshot FROM harvest_entity_state \
           UNION ALL SELECT 27, id::TEXT, 'schedule_override', workflow_input \
             FROM harvest_schedule_overrides WHERE workflow_input IS NOT NULL \
           UNION ALL SELECT 28, id::TEXT, 'kept_local', output \
             FROM harvest_kept_local_results WHERE output IS NOT NULL \
         ) c ORDER BY ord, row_id",
    )
    .load(conn)
    .await
    .expect("load codec cells");
    cells
        .into_iter()
        .filter(|cell| autumn_harvest::payload_codec::is_codec_envelope(&cell.value))
        .map(|cell| (cell.column_name, cell.value))
        .collect()
}

#[tokio::test]
async fn the_census_counts_every_codec_column() {
    let (url, _c) = setup_isolated_db().await;
    let mut conn = connect(&url).await;
    let codecs = two_aead_key_registry();
    seed_codec_columns(&mut conn, &codecs, "k1").await;

    let by_key = autumn_harvest::codec_rotation::count_rows_by_key_id(&mut conn)
        .await
        .expect("census");
    assert_eq!(
        by_key.get("k1").copied(),
        Some(i64::try_from(CELLS_PER_SEED).unwrap()),
        "one cell for each swept column, on each task row type"
    );
}

#[tokio::test]
async fn the_sweep_re_encrypts_every_codec_column_without_changing_plaintext() {
    let (url, _c) = setup_isolated_db().await;
    let mut conn = connect(&url).await;
    let codecs = two_aead_key_registry();
    let seeded = seed_codec_columns(&mut conn, &codecs, "k1").await;
    let before: Vec<(String, Value)> = codec_cells(&mut conn)
        .await
        .into_iter()
        .map(|(column, value)| (column, codecs.decode_column(&value).expect("decode before")))
        .collect();
    assert_eq!(before.len(), CELLS_PER_SEED);

    codecs.set_active_key("k2").expect("flip");
    let rewritten = sweep_codec_reencryption_once(&mut conn, 0, &codecs, 100, &NoOpMetrics)
        .await
        .expect("sweep");
    assert_eq!(
        rewritten, CELLS_PER_SEED,
        "the sweep rewrote one cell per column"
    );

    let after = codec_cells(&mut conn).await;
    for (column, value) in &after {
        assert_eq!(
            autumn_harvest::payload_codec::codec_envelope_key_id(value),
            Some("k2"),
            "{column} is on the active key"
        );
    }
    let decoded: Vec<(String, Value)> = after
        .into_iter()
        .map(|(column, value)| (column, codecs.decode_column(&value).expect("decode after")))
        .collect();
    assert_eq!(
        before, decoded,
        "the plaintext is byte-identical across the sweep"
    );

    let by_key = autumn_harvest::codec_rotation::count_rows_by_key_id(&mut conn)
        .await
        .expect("census");
    assert_eq!(by_key.get("k1").copied().unwrap_or(0), 0);

    // The engine read path still sees the original execution plaintext.
    let mut execution: autumn_harvest::models::WorkflowExecution = {
        use autumn_harvest::schema::harvest_workflow_executions;
        harvest_workflow_executions::table
            .find(seeded.exec_id.as_uuid())
            .select(autumn_harvest::models::WorkflowExecution::as_select())
            .first(&mut conn)
            .await
            .expect("load execution")
    };
    execution.decode_columns(&codecs).expect("decode columns");
    assert_eq!(execution.input, json!(COLUMN_INPUT));
    assert_eq!(execution.output, Some(json!(COLUMN_OUTPUT)));
    assert_eq!(execution.memo, Some(json!(COLUMN_MEMO)));
}

#[tokio::test]
async fn retirement_is_refused_while_a_codec_column_holds_the_key() {
    let (url, _c) = setup_isolated_db().await;
    let mut conn = connect(&url).await;
    let codecs = two_key_registry();
    seed_codec_columns(&mut conn, &codecs, "k1").await;
    codecs.set_active_key("k2").expect("flip");

    let sharded = ShardedDbPool::single(build_pool(&url));
    let shards = [ShardId::new(0)];
    let err = retire_codec_key(
        &sharded,
        &shards,
        &codecs,
        "k1",
        FleetWriteFence::ConfirmedByOperator,
        std::time::Duration::ZERO,
        std::time::Duration::ZERO,
    )
    .await
    .expect_err("a column still holds k1 ciphertext");
    assert!(
        matches!(err, HarvestError::CodecKeyRetirementBlocked { .. }),
        "{err:?}"
    );

    sweep_codec_reencryption_once(&mut conn, 0, &codecs, 100, &NoOpMetrics)
        .await
        .expect("sweep");
    retire_codec_key(
        &sharded,
        &shards,
        &codecs,
        "k1",
        FleetWriteFence::ConfirmedByOperator,
        std::time::Duration::ZERO,
        std::time::Duration::ZERO,
    )
    .await
    .expect("retirement succeeds once every column is converted");
}

#[tokio::test]
async fn the_column_sweep_loses_to_an_erasure() {
    let (url, _c) = setup_isolated_db().await;
    let mut conn = connect(&url).await;
    let codecs = two_key_registry();
    let seeded = seed_codec_columns(&mut conn, &codecs, "k1").await;
    let original: Value = {
        use autumn_harvest::schema::harvest_signals;
        harvest_signals::table
            .find(seeded.signal_id)
            .select(harvest_signals::payload)
            .first(&mut conn)
            .await
            .expect("load signal")
    };
    diesel::sql_query("UPDATE harvest_signals SET payload = $1 WHERE id = $2")
        .bind::<diesel::sql_types::Jsonb, _>(erasure_tombstone())
        .bind::<diesel::sql_types::Uuid, _>(seeded.signal_id)
        .execute(&mut conn)
        .await
        .expect("erase");

    let column = autumn_harvest::codec_rotation::CODEC_COLUMNS
        .iter()
        .find(|c| c.table() == "harvest_signals")
        .expect("signals are swept");
    let candidate = encode_under(&codecs, "k2", &json!(COLUMN_SIGNAL));
    let swapped = autumn_harvest::codec_rotation::compare_and_swap_column(
        &mut conn,
        ShardId::new(0),
        column,
        seeded.signal_id,
        &original,
        &candidate,
    )
    .await
    .expect("swap");
    assert!(!swapped, "a stale original must lose");
    let stored: Value = {
        use autumn_harvest::schema::harvest_signals;
        harvest_signals::table
            .find(seeded.signal_id)
            .select(harvest_signals::payload)
            .first(&mut conn)
            .await
            .expect("load signal")
    };
    assert_eq!(stored, erasure_tombstone(), "the tombstone survives");
}

#[tokio::test]
async fn an_undecodable_column_cell_blocks_completion_but_not_its_neighbours() {
    let (url, _c) = setup_isolated_db().await;
    let mut conn = connect(&url).await;
    let codecs = two_key_registry();
    seed_codec_columns(&mut conn, &codecs, "k1").await;
    // A cell under a key this registry never held.
    diesel::sql_query("UPDATE harvest_signals SET payload = $1")
        .bind::<diesel::sql_types::Jsonb, _>(json!({
            CODEC_ENVELOPE_KEY: {"codec_id": "xor", "kid": "gone", "data": "AAAA"}
        }))
        .execute(&mut conn)
        .await
        .expect("plant an orphan cell");
    codecs.set_active_key("k2").expect("flip");

    let rewritten = sweep_codec_reencryption_once(&mut conn, 0, &codecs, 100, &NoOpMetrics)
        .await
        .expect("a per-cell failure is not an error");
    assert_eq!(
        rewritten,
        CELLS_PER_SEED - 1,
        "every other column still converts"
    );
    let progress = load_shard_rotation_progress(&mut conn, 0, &codecs)
        .await
        .expect("progress");
    assert_eq!(progress.rows_by_key_id.get("gone").copied(), Some(1));
    assert!(
        progress.cursor.and_then(|c| c.completed_at).is_none(),
        "the pass must not complete over an unconverted cell"
    );
}

#[tokio::test]
async fn the_column_sweep_keeps_to_its_budget_and_finishes_over_several_ticks() {
    let (url, _c) = setup_isolated_db().await;
    let mut conn = connect(&url).await;
    let codecs = two_key_registry();
    // Two rows per table, so one column page can hold more cells than the
    // budget has left.
    seed_codec_columns(&mut conn, &codecs, "k1").await;
    seed_codec_columns(&mut conn, &codecs, "k1").await;
    codecs.set_active_key("k2").expect("flip");

    let mut total = 0;
    for _ in 0..24 {
        let rewritten = sweep_codec_reencryption_once(&mut conn, 0, &codecs, 3, &NoOpMetrics)
            .await
            .expect("sweep");
        assert!(
            rewritten <= 3,
            "a tick rewrote {rewritten} cells, over its budget of 3"
        );
        total += rewritten;
        if rewritten == 0 {
            break;
        }
    }
    assert_eq!(
        total,
        2 * CELLS_PER_SEED,
        "every cell converts across ticks"
    );
    let by_key = autumn_harvest::codec_rotation::count_rows_by_key_id(&mut conn)
        .await
        .expect("census");
    assert_eq!(by_key.get("k1").copied().unwrap_or(0), 0);
    let progress = load_shard_rotation_progress(&mut conn, 0, &codecs)
        .await
        .expect("progress");
    assert!(
        progress.cursor.and_then(|c| c.completed_at).is_some(),
        "the pass completes once the columns are clean"
    );
}

/// An activity task row holds envelopes too (issue #2043). The sweep converts
/// its input, output and heartbeat, and the plaintext stays the same.
#[tokio::test]
async fn the_column_sweep_converts_activity_task_rows() {
    #[derive(diesel::QueryableByName)]
    struct TaskCells {
        #[diesel(sql_type = diesel::sql_types::Jsonb)]
        input: Value,
        #[diesel(sql_type = diesel::sql_types::Nullable<diesel::sql_types::Jsonb>)]
        output: Option<Value>,
        #[diesel(sql_type = diesel::sql_types::Nullable<diesel::sql_types::Jsonb>)]
        heartbeat_details: Option<Value>,
    }

    let (url, _c) = setup_isolated_db().await;
    let mut conn = connect(&url).await;
    let codecs = two_key_registry();
    seed_codec_columns(&mut conn, &codecs, "k1").await;
    codecs.set_active_key("k2").expect("flip");

    for _ in 0..24 {
        let rewritten = sweep_codec_reencryption_once(&mut conn, 0, &codecs, 100, &NoOpMetrics)
            .await
            .expect("sweep");
        if rewritten == 0 {
            break;
        }
    }
    let stored: TaskCells = diesel::sql_query(
        "SELECT input, output, heartbeat_details FROM harvest_task_queue \
         WHERE task_type = 'activity'",
    )
    .get_result(&mut conn)
    .await
    .expect("load activity task");
    let cells = [
        (Some(stored.input), COLUMN_ACTIVITY_INPUT),
        (stored.output, COLUMN_ACTIVITY_OUTPUT),
        (stored.heartbeat_details, COLUMN_HEARTBEAT),
    ];
    for (cell, plain) in cells {
        let cell = cell.expect("the cell is set");
        assert_eq!(
            autumn_harvest::payload_codec::codec_envelope_key_id(&cell),
            Some("k2"),
            "{plain} is on the active key"
        );
        assert_eq!(codecs.decode_column(&cell).expect("decode"), json!(plain));
    }
    let by_key = autumn_harvest::codec_rotation::count_rows_by_key_id(&mut conn)
        .await
        .expect("census");
    assert_eq!(by_key.get("k1").copied().unwrap_or(0), 0);
}

/// One batch row holds several elements, each under its own key. The census
/// counts the row once per key, and the sweep converts every envelope element
/// in one swap. A clear element stays clear (issue #2043).
#[tokio::test]
async fn the_sweep_re_encrypts_each_element_of_a_batch_buffer() {
    let (url, _c) = setup_isolated_db().await;
    let mut conn = connect(&url).await;
    let codecs = two_aead_key_registry();
    let elements = vec![
        encode_under(&codecs, "k1", &json!("buffer-a")),
        encode_under(&codecs, "k1", &json!("buffer-b")),
        json!("buffer-clear"),
    ];
    insert_batch_buffer(&mut conn, &elements, &json!({})).await;

    let by_key = autumn_harvest::codec_rotation::count_rows_by_key_id(&mut conn)
        .await
        .expect("census");
    assert_eq!(by_key.get("k1").copied(), Some(1), "one row, counted once");

    codecs.set_active_key("k2").expect("flip");
    let rewritten = sweep_codec_reencryption_once(&mut conn, 0, &codecs, 100, &NoOpMetrics)
        .await
        .expect("sweep");
    assert_eq!(rewritten, 1, "one swap converts the whole buffer");

    let cells = codec_cells(&mut conn).await;
    assert_eq!(cells.len(), 2, "two envelope elements, one clear");
    for (column, value) in &cells {
        assert_eq!(column, "batch_buffer");
        assert_eq!(
            autumn_harvest::payload_codec::codec_envelope_key_id(value),
            Some("k2"),
            "each envelope element is on the active key"
        );
    }
    let decoded: Vec<Value> = cells
        .iter()
        .map(|(_, value)| codecs.decode_column(value).expect("decode"))
        .collect();
    assert_eq!(decoded, vec![json!("buffer-a"), json!("buffer-b")]);
    let by_key = autumn_harvest::codec_rotation::count_rows_by_key_id(&mut conn)
        .await
        .expect("census");
    assert_eq!(by_key.get("k1").copied().unwrap_or(0), 0);
    assert_eq!(by_key.get("k2").copied(), Some(1));
}

/// An element under a key this registry never held blocks completion. The
/// other elements of that buffer stay as they were (issue #2043).
#[tokio::test]
async fn an_undecodable_batch_element_blocks_completion() {
    let (url, _c) = setup_isolated_db().await;
    let mut conn = connect(&url).await;
    let codecs = two_aead_key_registry();
    let orphan = json!({
        CODEC_ENVELOPE_KEY: {"codec_id": "xor", "kid": "gone", "data": "AAAA"}
    });
    insert_batch_buffer(
        &mut conn,
        &[encode_under(&codecs, "k1", &json!("buffer-a")), orphan],
        &json!({}),
    )
    .await;
    codecs.set_active_key("k2").expect("flip");

    let rewritten = sweep_codec_reencryption_once(&mut conn, 0, &codecs, 100, &NoOpMetrics)
        .await
        .expect("a per-cell failure is not an error");
    assert_eq!(rewritten, 0, "the buffer is left whole");
    let progress = load_shard_rotation_progress(&mut conn, 0, &codecs)
        .await
        .expect("progress");
    assert_eq!(progress.rows_by_key_id.get("gone").copied(), Some(1));
    assert!(
        progress.cursor.and_then(|c| c.completed_at).is_none(),
        "the pass must not complete over an unconverted element"
    );
}

/// The start options of a debounce, throttle or batch row hold two payload
/// keys. The sweep moves both to the active key and leaves the configuration
/// keys as they are (issue #2043).
#[tokio::test]
async fn the_sweep_re_encrypts_the_payload_keys_of_start_options_and_nothing_else() {
    #[derive(diesel::QueryableByName)]
    struct Options {
        #[diesel(sql_type = diesel::sql_types::Jsonb)]
        value: Value,
    }
    let (url, _c) = setup_isolated_db().await;
    let mut conn = connect(&url).await;
    let codecs = two_aead_key_registry();
    seed_codec_columns(&mut conn, &codecs, "k1").await;
    codecs.set_active_key("k2").expect("flip");

    for _ in 0..24 {
        let rewritten = sweep_codec_reencryption_once(&mut conn, 0, &codecs, 100, &NoOpMetrics)
            .await
            .expect("sweep");
        if rewritten == 0 {
            break;
        }
    }
    for table in [
        "harvest_debounce",
        "harvest_start_throttle",
        "harvest_event_batches",
    ] {
        let options: Options = diesel::sql_query(format!(
            "SELECT start_options AS value FROM {table} WHERE workflow_name = 'column_rotation'"
        ))
        .get_result(&mut conn)
        .await
        .expect("load start options");
        for (key, plain) in [
            ("context_headers", COLUMN_START_HEADERS),
            ("memo", COLUMN_START_MEMO),
        ] {
            let cell = &options.value[key];
            assert_eq!(
                autumn_harvest::payload_codec::codec_envelope_key_id(cell),
                Some("k2"),
                "{table}.{key} is on the active key"
            );
            assert_eq!(codecs.decode_column(cell).expect("decode"), json!(plain));
        }
        assert_eq!(
            options.value["reuse_policy"],
            json!("reject_duplicate"),
            "{table}: the sweep leaves a configuration key as it is"
        );
    }
    let by_key = autumn_harvest::codec_rotation::count_rows_by_key_id(&mut conn)
        .await
        .expect("census");
    assert_eq!(by_key.get("k1").copied().unwrap_or(0), 0);
}

/// The seed must reach every swept column. A new `CODEC_COLUMNS` entry then
/// fails here until the seed, and so the sweep tests, cover it.
#[tokio::test]
async fn the_seed_covers_every_codec_column() {
    #[derive(diesel::QueryableByName)]
    struct Count {
        #[diesel(sql_type = diesel::sql_types::BigInt)]
        n: i64,
    }
    let (url, _c) = setup_isolated_db().await;
    let mut conn = connect(&url).await;
    let codecs = two_key_registry();
    seed_codec_columns(&mut conn, &codecs, "k1").await;
    for column in autumn_harvest::codec_rotation::CODEC_COLUMNS {
        // The identifiers come from the compile-time `CODEC_COLUMNS` list.
        let present = match column.shape() {
            autumn_harvest::codec_rotation::CellShape::Field(key) => {
                format!("t.{} -> '{key}' IS NOT NULL", column.column())
            }
            _ => format!("t.{} IS NOT NULL", column.column()),
        };
        let sql = format!(
            "SELECT COUNT(*)::BIGINT AS n FROM {table} t WHERE {rows} AND {present}",
            table = column.table(),
            rows = column.rows(),
        );
        let count: Count = diesel::sql_query(sql)
            .get_result(&mut conn)
            .await
            .expect("count");
        assert!(
            count.n >= 1,
            "the seed writes no cell for {}.{}",
            column.table(),
            column.column()
        );
    }
}

/// The event pass and the column pass share one tick budget. A short event
/// tail must leave the column pass only the rest of it.
#[tokio::test]
async fn the_event_and_column_passes_share_one_tick_budget() {
    let (url, _c) = setup_isolated_db().await;
    let mut conn = connect(&url).await;
    let codecs = two_key_registry();
    seed_codec_columns(&mut conn, &codecs, "k1").await;
    seed_codec_columns(&mut conn, &codecs, "k1").await;
    let exec_id = insert_execution(&mut conn, "budget-tail").await;
    append_under_key(
        &mut conn,
        &codecs,
        exec_id,
        "k1",
        1,
        &[started(json!({"n": 1})), completed(json!({"n": 2}))],
    )
    .await;
    codecs.set_active_key("k2").expect("flip");

    // The first tick reads the 2 events and reaches the end of the log. At a
    // budget of 3, the column pass may then rewrite only 1 cell.
    let mut total = 0;
    for _ in 0..24 {
        let rewritten = sweep_codec_reencryption_once(&mut conn, 0, &codecs, 3, &NoOpMetrics)
            .await
            .expect("sweep");
        assert!(
            rewritten <= 3,
            "a tick rewrote {rewritten} rows and cells, over its budget of 3"
        );
        total += rewritten;
        if rewritten == 0 {
            break;
        }
    }
    assert_eq!(
        total,
        2 * CELLS_PER_SEED + 2,
        "every event and cell converts across ticks"
    );
}

#[tokio::test]
async fn a_column_swap_lost_to_another_writer_is_not_counted_as_a_rewrite() {
    #[derive(diesel::QueryableByName)]
    struct Input {
        #[diesel(sql_type = diesel::sql_types::Jsonb)]
        input: Value,
    }
    #[derive(diesel::QueryableByName)]
    struct Waiting {
        #[diesel(sql_type = diesel::sql_types::BigInt)]
        n: i64,
    }

    let (url, _c) = setup_isolated_db().await;
    let mut seed = connect(&url).await;
    let codecs = two_key_registry();
    seed_codec_columns(&mut seed, &codecs, "k1").await;
    codecs.set_active_key("k2").expect("flip");

    // Another writer converts the execution input and holds the row lock.
    let mut rival = connect(&url).await;
    let stored: Input = diesel::sql_query("SELECT input FROM harvest_workflow_executions")
        .get_result(&mut rival)
        .await
        .expect("load input");
    let converted =
        autumn_harvest::codec_rotation::reencrypt_column_value_under(&codecs, "k2", &stored.input)
            .expect("re-encode")
            .expect("an old-key cell");
    rival.batch_execute("BEGIN").await.expect("begin");
    diesel::sql_query("UPDATE harvest_workflow_executions SET input = $1")
        .bind::<diesel::sql_types::Jsonb, _>(&converted)
        .execute(&mut rival)
        .await
        .expect("rival update");

    // The sweep reads the old bytes, then blocks on the rival's row lock.
    let sweep_codecs = codecs.clone();
    let mut sweeper = connect(&url).await;
    let sweep = tokio::spawn(async move {
        sweep_codec_reencryption_once(&mut sweeper, 0, &sweep_codecs, 100, &NoOpMetrics).await
    });
    let mut watcher = connect(&url).await;
    let deadline = std::time::Instant::now() + Duration::from_secs(30);
    loop {
        let waiting: Waiting = diesel::sql_query(
            "SELECT count(*) AS n FROM pg_stat_activity \
             WHERE datname = current_database() AND wait_event_type = 'Lock'",
        )
        .get_result(&mut watcher)
        .await
        .expect("pg_stat_activity");
        if waiting.n > 0 {
            break;
        }
        assert!(
            std::time::Instant::now() < deadline,
            "the sweep never blocked on the rival's row lock"
        );
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    rival.batch_execute("COMMIT").await.expect("commit");

    let rewritten = sweep.await.expect("join").expect("sweep");
    assert_eq!(
        rewritten,
        CELLS_PER_SEED - 1,
        "the rival wrote the execution input, so the sweep rewrote every other cell"
    );
    let by_key = autumn_harvest::codec_rotation::count_rows_by_key_id(&mut seed)
        .await
        .expect("census");
    assert_eq!(
        by_key.get("k1").copied().unwrap_or(0),
        0,
        "no cell is left on k1"
    );
}

#[tokio::test]
async fn two_databases_in_one_process_keep_separate_column_cursors() {
    let (url_a, _a) = setup_isolated_db().await;
    let (url_b, _b) = setup_isolated_db().await;
    let mut conn_a = connect(&url_a).await;
    let mut conn_b = connect(&url_b).await;
    // Each runtime owns its registry, so each owns its cursor (issue #2054).
    let codecs_a = two_key_registry();
    let codecs_b = two_key_registry();
    for (conn, codecs) in [(&mut conn_a, &codecs_a), (&mut conn_b, &codecs_b)] {
        seed_codec_columns(conn, codecs, "k1").await;
        seed_codec_columns(conn, codecs, "k1").await;
    }
    codecs_a.set_active_key("k2").expect("flip a");
    codecs_b.set_active_key("k2").expect("flip b");

    // Alternate the two shard-0 sweeps, as two runtimes in one process do.
    // Each converts its cells at 3 per tick, so this many ticks each suffice
    // when neither reuses the other's cursor.
    let (mut total_a, mut total_b) = (0, 0);
    for _ in 0..(2 * CELLS_PER_SEED).div_ceil(3) {
        total_a += sweep_codec_reencryption_once(&mut conn_a, 0, &codecs_a, 3, &NoOpMetrics)
            .await
            .expect("sweep a");
        total_b += sweep_codec_reencryption_once(&mut conn_b, 0, &codecs_b, 3, &NoOpMetrics)
            .await
            .expect("sweep b");
    }
    assert_eq!(
        total_a,
        2 * CELLS_PER_SEED,
        "database a converts every cell"
    );
    assert_eq!(
        total_b,
        2 * CELLS_PER_SEED,
        "database b converts every cell"
    );
}

/// Two runtimes can share one database and select different schemas through
/// `search_path`. Their column cursors must stay separate too.
#[tokio::test]
async fn two_schemas_in_one_database_keep_separate_column_cursors() {
    let (url, _container) = setup_isolated_db().await;
    let mut admin = connect(&url).await;
    admin
        .batch_execute(&format!(
            "CREATE SCHEMA tenant_b; SET search_path = tenant_b; {} RESET search_path;",
            autumn_harvest::full_migrations_sql()
        ))
        .await
        .expect("migrate the second schema");
    let sep = if url.contains('?') { '&' } else { '?' };
    let url_b = format!("{url}{sep}options=-c%20search_path%3Dtenant_b");
    let mut conn_a = connect(&url).await;
    let mut conn_b = connect(&url_b).await;
    // Each runtime owns its registry, so each owns its cursor (issue #2054).
    let codecs_a = two_key_registry();
    let codecs_b = two_key_registry();
    for (conn, codecs) in [(&mut conn_a, &codecs_a), (&mut conn_b, &codecs_b)] {
        seed_codec_columns(conn, codecs, "k1").await;
        seed_codec_columns(conn, codecs, "k1").await;
    }
    codecs_a.set_active_key("k2").expect("flip a");
    codecs_b.set_active_key("k2").expect("flip b");

    // At 3 per tick, this many ticks each convert every cell when neither
    // sweep reuses the cursor of the other.
    let (mut total_a, mut total_b) = (0, 0);
    for _ in 0..(2 * CELLS_PER_SEED).div_ceil(3) {
        total_a += sweep_codec_reencryption_once(&mut conn_a, 0, &codecs_a, 3, &NoOpMetrics)
            .await
            .expect("sweep a");
        total_b += sweep_codec_reencryption_once(&mut conn_b, 0, &codecs_b, 3, &NoOpMetrics)
            .await
            .expect("sweep b");
    }
    assert_eq!(
        total_a,
        2 * CELLS_PER_SEED,
        "schema public converts every cell"
    );
    assert_eq!(
        total_b,
        2 * CELLS_PER_SEED,
        "schema tenant_b converts every cell"
    );
}

/// AC2 of the schedule input override: a rotation moves the stored override
/// input onto the active key. The plaintext stays the same, and the next fire
/// still starts on it.
#[tokio::test]
async fn a_rotated_schedule_override_input_keeps_its_plaintext() {
    use autumn_harvest::scheduler::{
        WorkflowOverrideRequest, WorkflowSchedulePatch, update_code_declared_workflow_schedule,
    };

    #[derive(diesel::QueryableByName)]
    struct Cell {
        #[diesel(sql_type = diesel::sql_types::Jsonb)]
        value: Value,
    }
    #[derive(diesel::QueryableByName)]
    struct Id {
        #[diesel(sql_type = diesel::sql_types::Uuid)]
        id: Uuid,
    }

    let (url, _c) = setup_isolated_db().await;
    let mut conn = connect(&url).await;
    let codecs = two_aead_key_registry();
    codecs.set_column_encoding(true);
    let name = "rotated_override";
    let mut code = autumn_harvest::WorkflowSchedule::new(
        name,
        autumn_harvest::Schedule::Interval(Duration::from_secs(3600)),
    );
    code.input = json!({"env": "A"});
    autumn_harvest::register_workflow_schedules_with_codecs(
        &mut conn,
        std::slice::from_ref(&code),
        &codecs,
    )
    .await
    .expect("register");
    let id: Id = diesel::sql_query("SELECT id FROM harvest_schedules WHERE workflow_name = $1")
        .bind::<diesel::sql_types::Text, _>(name)
        .get_result(&mut conn)
        .await
        .expect("schedule id");
    let plaintext = json!({"env": "B"});
    let patch = WorkflowSchedulePatch {
        input: Some(plaintext.clone()),
        ..WorkflowSchedulePatch::default()
    };
    let request = WorkflowOverrideRequest {
        schedule_id: id.id,
        code: &code,
        patch: &patch,
        clear: false,
        actor: "ops",
        reason: None,
    };
    update_code_declared_workflow_schedule(&mut conn, &request, &codecs)
        .await
        .expect("an input override is accepted");
    let override_cell = async |conn: &mut AsyncPgConnection| -> Value {
        let cell: Cell = diesel::sql_query(
            "SELECT workflow_input AS value FROM harvest_schedule_overrides WHERE name = $1",
        )
        .bind::<diesel::sql_types::Text, _>(name)
        .get_result(conn)
        .await
        .expect("override cell");
        cell.value
    };
    let before = override_cell(&mut conn).await;
    assert_eq!(
        autumn_harvest::payload_codec::codec_envelope_key_id(&before),
        Some("k1")
    );

    codecs.set_active_key("k2").expect("flip");
    sweep_codec_reencryption_once(&mut conn, 0, &codecs, 100, &NoOpMetrics)
        .await
        .expect("sweep");
    let after = override_cell(&mut conn).await;
    assert_eq!(
        autumn_harvest::payload_codec::codec_envelope_key_id(&after),
        Some("k2"),
        "the sweep moves the override input onto the active key"
    );
    assert_eq!(codecs.decode_column(&after).expect("decode"), plaintext);

    diesel::sql_query(
        "UPDATE harvest_schedules SET next_run_at = now() - interval '1 minute' \
         WHERE workflow_name = $1",
    )
    .bind::<diesel::sql_types::Text, _>(name)
    .execute(&mut conn)
    .await
    .expect("make it due");
    let pool = deadpool::managed::Pool::builder(
        diesel_async::pooled_connection::AsyncDieselConnectionManager::<AsyncPgConnection>::new(
            &url,
        ),
    )
    .max_size(4)
    .build()
    .expect("pool");
    autumn_harvest::scheduler::tick_once(
        pool,
        Arc::new(
            autumn_harvest::worker::HandlerRegistry::new(vec![], vec![])
                .with_payload_codecs(codecs.clone()),
        ),
        Arc::new(autumn_harvest::DagCatalog::new()),
        Arc::new(vec![code]),
        autumn_harvest::SchedulerMonitor::offline(),
    )
    .await
    .expect("tick");
    let run: Cell = diesel::sql_query(
        "SELECT input AS value FROM harvest_workflow_executions WHERE workflow_name = $1",
    )
    .bind::<diesel::sql_types::Text, _>(name)
    .get_result(&mut conn)
    .await
    .expect("the tick started a run");
    assert_eq!(
        codecs.decode_column(&run.value).expect("decode"),
        plaintext,
        "the next fire starts on the rotated override input"
    );
}

/// The append path binds encoded JSON text, not a `Value` (issue #2804).
///
/// Each row must still hold what `encode_event` gives. A plain payload takes
/// the fast path. An envelope shape and the envelope key in a string take the
/// slow path. Each event also loads back unchanged.
#[tokio::test]
async fn the_text_append_stores_what_encode_event_gives() {
    let (url, _c) = setup_isolated_db().await;
    let mut conn = connect(&url).await;
    let envelope = json!({
        autumn_harvest::payload_codec::CODEC_ENVELOPE_KEY: 1,
        "codec_id": "identity",
        "data": "e30=",
    });
    let events = [
        started(json!({"order": {"id": 7, "lines": [1, 2.5, "x", null]}})),
        WorkflowEvent::SignalReceived {
            signal_name: "s".to_string(),
            payload: json!({"nested": envelope}),
        },
        completed(json!(autumn_harvest::payload_codec::CODEC_ENVELOPE_KEY)),
    ];
    for codecs in [PayloadCodecs::default(), two_key_registry()] {
        let exec_id = insert_execution(&mut conn, "text-append").await;
        store::append_events_with_codecs(&mut conn, exec_id, &events, 0, &codecs)
            .await
            .expect("append events");

        let rows = raw_event_data(&mut conn, exec_id).await;
        let expected: Vec<Value> = events
            .iter()
            .map(|event| codecs.encode_event(event).expect("encode"))
            .collect();
        assert_eq!(rows, expected);

        let loaded = store::load_history_with_codecs(&mut conn, exec_id, &codecs)
            .await
            .expect("load history");
        assert_eq!(
            serde_json::to_value(&loaded.events).unwrap(),
            serde_json::to_value(&events).unwrap()
        );
    }
}
