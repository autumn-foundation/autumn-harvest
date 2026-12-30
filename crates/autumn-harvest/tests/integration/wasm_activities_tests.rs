#![cfg(feature = "wasm-activities")]
//! Postgres content-hash storage + worker dispatch seam for sandboxed WASM
//! activities — issue #965, milestone 2.
//!
//! Storage layer (this milestone's core): publish/resolve/fetch/list round-trips,
//! the hot-swap + single-active invariant, composite-PK independence, the
//! concurrent-publish race, the oversized-module reject, and startup-publish.
//!
//! Worker seam (AC1/AC2/AC4/AC5):
//! - A published WASM activity dispatched through the real worker loop reaches
//!   COMPLETED with only ordinary `ActivityScheduled`/`ActivityCompleted` events.
//! - A sandbox denial fails the workflow terminally as an ordinary
//!   `ActivityFailed` with `error_type == SandboxDenied`.
//! - An in-flight attempt stays pinned to the loaded module version across a
//!   mid-flight republish.
//! - A fuel-exhausting guest is retried.
//!
//! Execution: set `HARVEST_TEST_DATABASE_URL` to a migrated Postgres to run
//! against it directly. Each test scrubs first, so run single-threaded.
//! Otherwise a fresh testcontainers Postgres boots with the full migration
//! bundle (`autumn_harvest::test_init_sql()`).

use autumn_harvest::HarvestBuilder;
use autumn_harvest::event::WorkflowEvent;
use autumn_harvest::failure::{
    ERROR_TYPE_RESOURCE_EXHAUSTED, ERROR_TYPE_SANDBOX_DENIED, ERROR_TYPE_WASM_MODULE_INVALID,
    ERROR_TYPE_WASM_MODULE_LOOKUP_FAILED, ERROR_TYPE_WASM_MODULE_UNAVAILABLE, ERROR_TYPE_WASM_TRAP,
};
use autumn_harvest::info::{ActivityInfo, WorkflowInfo};
use autumn_harvest::models::{NewWorkflowExecution, WorkflowExecution};
use autumn_harvest::policy::{CircuitBreakerPolicy, RetryPolicy};
use autumn_harvest::queue::{self, EnqueueParams, TaskType};
use autumn_harvest::schema::{harvest_task_queue, harvest_workflow_executions};
use autumn_harvest::shard::ShardedDbPool;
use autumn_harvest::telemetry::{MetricsRecorder, TelemetryConfig};
use autumn_harvest::types::{ExecutionId, ShardId};
use autumn_harvest::wasm_activities::{
    WasmCapabilities, WasmLimits, WasmModuleStore, invoke_wasm_activity,
};
use autumn_harvest::wasm_signing::{
    SignatureRequirement, WasmTrustConfig, WasmTrustPolicy, sign_wasm_module,
    sign_wasm_module_composite, sign_wasm_module_ml_dsa,
};
use autumn_harvest::wasm_store::{
    MAX_WASM_MODULE_BYTES, WasmActivityRegistration, WasmBinding, WasmDispatch,
    fetch_wasm_module_bytes, list_wasm_modules, publish_signed_wasm_module, publish_wasm_module,
    resolve_active_wasm_hash, resolve_active_wasm_module, resolve_wasm_dispatch,
    seed_registered_wasm_modules, seed_wasm_module,
};
use autumn_harvest::worker::{DbPool, HandlerRegistry, Worker, WorkerRuntimeConfig};
use autumn_harvest::{WorkflowContext, store};
use diesel::prelude::*;
use diesel::sql_types::BigInt;
use diesel_async::pooled_connection::AsyncDieselConnectionManager;
use diesel_async::{AsyncConnection, AsyncPgConnection, RunQueryDsl};
use jiff::Timestamp;
use std::collections::{BTreeMap, HashMap};
use std::sync::{Arc, Mutex};
use std::time::Duration;
use testcontainers::ContainerAsync;
use testcontainers::ImageExt;
use testcontainers_modules::postgres::Postgres;
use testcontainers_modules::testcontainers::runners::AsyncRunner;
use uuid::Uuid;

fn init_sql() -> Vec<u8> {
    autumn_harvest::test_init_sql().as_bytes().to_vec()
}

async fn setup_db() -> (String, Option<ContainerAsync<Postgres>>) {
    if let Ok(url) = std::env::var("HARVEST_TEST_DATABASE_URL") {
        return (url, None);
    }
    let container = Postgres::default()
        .with_init_sql(init_sql())
        .with_tag("16")
        .start()
        .await
        .expect("failed to start Postgres container");
    let host = container.get_host().await.expect("host");
    let port = container.get_host_port_ipv4(5432).await.expect("port");
    let url = format!("postgres://postgres:postgres@{host}:{port}/postgres");
    (url, Some(container))
}

fn build_pool(url: &str) -> DbPool {
    let manager = AsyncDieselConnectionManager::<AsyncPgConnection>::new(url);
    deadpool::managed::Pool::builder(manager)
        .max_size(8)
        .build()
        .expect("pool build failed")
}

/// Scrub the module table so a shared migrated DB stays isolated per test.
async fn scrub(conn: &mut AsyncPgConnection) {
    diesel::sql_query("DELETE FROM harvest_wasm_modules")
        .execute(conn)
        .await
        .expect("scrub harvest_wasm_modules");
}

/// A correct bump-allocator echo guest (mirrors the M1 `ECHO_WAT`): `run`
/// returns `packed(in_ptr, in_len)`, so the host reads back the exact input.
/// The echo guest comes from the shared guests directory (issue #965). So the
/// tests and the `wasm_activity` example run the SAME bytes the docs point at.
/// An inline copy per site would let `examples/wasm-guests/echo.wat` drift from
/// what CI runs.
const ECHO_WAT: &str = include_str!("../../examples/wasm-guests/echo.wat");

const ECHO_WAT_V2: &str = r#"
    (module
      (memory (export "memory") 1)
      (global $bump (mut i32) (i32.const 1024))
      (global $unused (mut i32) (i32.const 7))
      (func (export "alloc") (param $len i32) (result i32)
        (local $ptr i32)
        (local.set $ptr (global.get $bump))
        (global.set $bump (i32.add (global.get $bump) (local.get $len)))
        (local.get $ptr))
      (func (export "run") (param $in_ptr i32) (param $in_len i32) (result i64)
        (i64.or
          (i64.shl (i64.extend_i32_u (local.get $in_ptr)) (i64.const 32))
          (i64.extend_i32_u (local.get $in_len)))))
"#;

fn echo_bytes() -> Vec<u8> {
    wat::parse_str(ECHO_WAT).expect("echo wat assembles")
}

fn echo_bytes_v2() -> Vec<u8> {
    wat::parse_str(ECHO_WAT_V2).expect("echo v2 wat assembles")
}

async fn conn_and_pool() -> (DbPool, Option<ContainerAsync<Postgres>>) {
    let (url, container) = setup_db().await;
    (build_pool(&url), container)
}

// ── pure: error-type constants ──────────────────────────────────────────────

#[test]
fn wasm_error_type_constants_are_stable() {
    assert_eq!(ERROR_TYPE_SANDBOX_DENIED, "SandboxDenied");
    assert_eq!(ERROR_TYPE_RESOURCE_EXHAUSTED, "ResourceExhausted");
    assert_eq!(ERROR_TYPE_WASM_TRAP, "WasmTrap");
    assert_eq!(ERROR_TYPE_WASM_MODULE_UNAVAILABLE, "WasmModuleUnavailable");
    assert_eq!(ERROR_TYPE_WASM_MODULE_INVALID, "WasmModuleInvalid");
    assert_eq!(
        ERROR_TYPE_WASM_MODULE_LOOKUP_FAILED,
        "WasmModuleLookupFailed"
    );
}

// ── storage: publish/resolve/fetch round-trip ───────────────────────────────

#[tokio::test]
async fn publish_resolves_and_fetches_round_trip() {
    let (pool, _c) = conn_and_pool().await;
    let mut conn = pool.get().await.expect("conn");
    scrub(&mut conn).await;

    let bytes = echo_bytes();
    let expected = WasmModuleStore::compute_hash(&bytes);
    let hash = publish_wasm_module(&mut conn, "echo", &bytes)
        .await
        .expect("publish");
    assert_eq!(hash, expected);

    // hash-only resolve
    let active = resolve_active_wasm_hash(&mut conn, "echo")
        .await
        .expect("resolve hash");
    assert_eq!(active.as_deref(), Some(expected.as_str()));

    // hash+bytes resolve
    let (rhash, rbytes) = resolve_active_wasm_module(&mut conn, "echo")
        .await
        .expect("resolve module")
        .expect("some");
    assert_eq!(rhash, expected);
    assert_eq!(rbytes, bytes);

    // fetch by hash
    let fetched = fetch_wasm_module_bytes(&mut conn, &expected)
        .await
        .expect("fetch")
        .expect("bytes present");
    assert_eq!(fetched, bytes);

    // unknown activity resolves to None
    assert!(
        resolve_active_wasm_hash(&mut conn, "nope")
            .await
            .expect("resolve")
            .is_none()
    );
}

// ── storage: hot-swap flips the active version ──────────────────────────────

#[tokio::test]
async fn hot_swap_flips_active_and_keeps_old_version_fetchable() {
    let (pool, _c) = conn_and_pool().await;
    let mut conn = pool.get().await.expect("conn");
    scrub(&mut conn).await;

    let v1 = echo_bytes();
    let v2 = echo_bytes_v2();
    let h1 = WasmModuleStore::compute_hash(&v1);
    let h2 = WasmModuleStore::compute_hash(&v2);
    assert_ne!(h1, h2, "the two versions must have distinct hashes");

    publish_wasm_module(&mut conn, "echo", &v1)
        .await
        .expect("publish v1");
    publish_wasm_module(&mut conn, "echo", &v2)
        .await
        .expect("publish v2");

    // active flips to v2
    assert_eq!(
        resolve_active_wasm_hash(&mut conn, "echo")
            .await
            .expect("resolve")
            .as_deref(),
        Some(h2.as_str())
    );
    // v1 bytes are still fetchable by hash (deactivated, not deleted)
    assert_eq!(
        fetch_wasm_module_bytes(&mut conn, &h1)
            .await
            .expect("fetch v1")
            .as_deref(),
        Some(v1.as_slice())
    );
    // exactly one active row for the name
    assert_eq!(active_count(&mut conn, "echo").await, 1);
}

// ── storage: republish identical bytes is idempotent ────────────────────────

#[tokio::test]
async fn republish_identical_bytes_is_idempotent() {
    let (pool, _c) = conn_and_pool().await;
    let mut conn = pool.get().await.expect("conn");
    scrub(&mut conn).await;

    let bytes = echo_bytes();
    let h1 = publish_wasm_module(&mut conn, "echo", &bytes)
        .await
        .expect("publish 1");
    let h2 = publish_wasm_module(&mut conn, "echo", &bytes)
        .await
        .expect("publish 2");
    assert_eq!(h1, h2);
    assert_eq!(total_rows(&mut conn, "echo").await, 1);
    assert_eq!(active_count(&mut conn, "echo").await, 1);
}

// ── storage: composite PK — same bytes, two names, independent active ───────

#[tokio::test]
async fn identical_bytes_bound_to_two_names_resolve_independently() {
    let (pool, _c) = conn_and_pool().await;
    let mut conn = pool.get().await.expect("conn");
    scrub(&mut conn).await;

    let bytes = echo_bytes();
    let hash = WasmModuleStore::compute_hash(&bytes);
    publish_wasm_module(&mut conn, "alpha", &bytes)
        .await
        .expect("publish alpha");
    publish_wasm_module(&mut conn, "beta", &bytes)
        .await
        .expect("publish beta");

    // Both resolve their own active module (same hash, distinct rows).
    assert_eq!(
        resolve_active_wasm_hash(&mut conn, "alpha")
            .await
            .expect("alpha")
            .as_deref(),
        Some(hash.as_str())
    );
    assert_eq!(
        resolve_active_wasm_hash(&mut conn, "beta")
            .await
            .expect("beta")
            .as_deref(),
        Some(hash.as_str())
    );
    assert_eq!(active_count(&mut conn, "alpha").await, 1);
    assert_eq!(active_count(&mut conn, "beta").await, 1);
    // Two rows total (one per (hash, name) pair).
    assert_eq!(total_rows_all(&mut conn).await, 2);
}

// ── storage: concurrent different-hash publishes → exactly one active ───────

#[tokio::test]
async fn concurrent_publishes_leave_exactly_one_active_row() {
    let (pool, _c) = conn_and_pool().await;
    {
        let mut conn = pool.get().await.expect("conn");
        scrub(&mut conn).await;
    }

    let v1 = echo_bytes();
    let v2 = echo_bytes_v2();

    let mut c1 = pool.get().await.expect("conn1");
    let mut c2 = pool.get().await.expect("conn2");
    let (r1, r2) = tokio::join!(
        publish_wasm_module(&mut c1, "echo", &v1),
        publish_wasm_module(&mut c2, "echo", &v2),
    );
    r1.expect("publish v1");
    r2.expect("publish v2");

    let mut conn = pool.get().await.expect("conn");
    // The single-active invariant holds under concurrency: exactly one active
    // row (whichever publish committed second wins the active flag).
    assert_eq!(active_count(&mut conn, "echo").await, 1);
    assert_eq!(total_rows(&mut conn, "echo").await, 2);
}

// ── storage: oversized module rejected before insert ────────────────────────

#[tokio::test]
async fn oversized_module_is_rejected_before_insert() {
    let (pool, _c) = conn_and_pool().await;
    let mut conn = pool.get().await.expect("conn");
    scrub(&mut conn).await;

    let too_big = vec![0u8; MAX_WASM_MODULE_BYTES + 1];
    let err = publish_wasm_module(&mut conn, "echo", &too_big)
        .await
        .expect_err("oversized module must be rejected");
    assert!(
        matches!(err, autumn_harvest::error::HarvestError::Config(_)),
        "got {err:?}"
    );
    // Nothing was inserted.
    assert_eq!(total_rows_all(&mut conn).await, 0);
}

// ── storage: startup-seed batch helper resolves ─────────────────────────────

#[tokio::test]
async fn seed_registered_modules_are_resolvable() {
    // On an empty shard the startup batch helper activates each seeded module
    // (activate-only-if-absent → absent → activate). A worker restart re-run is
    // idempotent.
    let (pool, _c) = conn_and_pool().await;
    let mut conn = pool.get().await.expect("conn");
    scrub(&mut conn).await;

    let regs = vec![
        ("echo".to_string(), echo_bytes(), None),
        ("beta".to_string(), echo_bytes_v2(), None),
    ];
    seed_registered_wasm_modules(&mut conn, &regs, None)
        .await
        .expect("batch seed");
    // idempotent re-run
    seed_registered_wasm_modules(&mut conn, &regs, None)
        .await
        .expect("batch seed again");

    assert!(
        resolve_active_wasm_hash(&mut conn, "echo")
            .await
            .expect("echo")
            .is_some()
    );
    assert!(
        resolve_active_wasm_hash(&mut conn, "beta")
            .await
            .expect("beta")
            .is_some()
    );
    assert_eq!(active_count(&mut conn, "echo").await, 1);
    assert_eq!(active_count(&mut conn, "beta").await, 1);

    let listed = list_wasm_modules(&mut conn).await.expect("list");
    assert_eq!(listed.len(), 2);
    assert!(listed.iter().all(|r| r.active));
}

#[tokio::test]
async fn seed_registered_batch_helper_does_not_clobber_an_active_version() {
    // Issue #965: the ONE exported startup batch helper
    // (`seed_registered_wasm_modules`, wired into `Worker::run`) must use SEED
    // (not-clobber) semantics. The single `seed_wasm_module` closes the same
    // rolling-deploy hazard; this test drives the batch entry point. The DB is
    // already hot-swapped to v2. A restarted OLDER worker that registered v1
    // seeds it at startup. v2 must STAY active (no flip-back to v1). v1 must be
    // present and fetchable by hash, but NOT activated.
    let (pool, _c) = conn_and_pool().await;
    let mut conn = pool.get().await.expect("conn");
    scrub(&mut conn).await;

    let v1 = echo_bytes();
    let v2 = echo_bytes_v2();
    let h1 = WasmModuleStore::compute_hash(&v1);
    let h2 = WasmModuleStore::compute_hash(&v2);

    // DB is hot-swapped to v2 (an operator publish).
    publish_wasm_module(&mut conn, "echo", &v2)
        .await
        .expect("publish v2");

    // Old worker restarts; its builder-registered v1 flows through the batch
    // startup helper.
    let regs = vec![("echo".to_string(), v1.clone(), None)];
    seed_registered_wasm_modules(&mut conn, &regs, None)
        .await
        .expect("batch seed v1");

    // v2 stays the ACTIVE version — the batch helper did NOT flip the shard back.
    assert_eq!(
        resolve_active_wasm_hash(&mut conn, "echo")
            .await
            .expect("resolve")
            .as_deref(),
        Some(h2.as_str()),
        "the batch startup helper must not clobber the already-active v2"
    );
    assert_eq!(active_count(&mut conn, "echo").await, 1);
    // v1 row is present + fetchable by hash, just inactive.
    assert_eq!(
        fetch_wasm_module_bytes(&mut conn, &h1)
            .await
            .expect("fetch v1")
            .as_deref(),
        Some(v1.as_slice()),
        "the seeded v1 bytes are still fetchable by hash"
    );
    assert_eq!(total_rows(&mut conn, "echo").await, 2);
}

// ── resolve_wasm_dispatch: unavailable / invalid / invoke ───────────────────

#[tokio::test]
async fn resolve_dispatch_unavailable_when_nothing_published() {
    let (pool, _c) = conn_and_pool().await;
    let mut conn = pool.get().await.expect("conn");
    scrub(&mut conn).await;

    let store = Arc::new(WasmModuleStore::new());
    let binding = WasmBinding {
        capabilities: WasmCapabilities::default(),
        limits: WasmLimits::default(),
    };
    let dispatch = resolve_wasm_dispatch(
        &mut conn,
        &store,
        &binding,
        "echo",
        None,
        None,
        std::time::Instant::now(),
    )
    .await;
    match dispatch {
        WasmDispatch::Fail(payload) => {
            assert!(
                payload.contains(ERROR_TYPE_WASM_MODULE_UNAVAILABLE),
                "expected unavailable, got: {payload}"
            );
        }
        WasmDispatch::Invoke(_) => panic!("must be unavailable"),
    }
}

#[tokio::test]
async fn resolve_dispatch_invokes_a_published_echo() {
    let (pool, _c) = conn_and_pool().await;
    let mut conn = pool.get().await.expect("conn");
    scrub(&mut conn).await;

    publish_wasm_module(&mut conn, "echo", &echo_bytes())
        .await
        .expect("publish");

    let store = Arc::new(WasmModuleStore::new());
    let binding = WasmBinding {
        capabilities: WasmCapabilities::default(),
        limits: WasmLimits::default(),
    };
    let dispatch = resolve_wasm_dispatch(
        &mut conn,
        &store,
        &binding,
        "echo",
        Some(Duration::from_secs(5)),
        None,
        std::time::Instant::now(),
    )
    .await;
    let prepared = match dispatch {
        WasmDispatch::Invoke(prepared) => prepared,
        WasmDispatch::Fail(payload) => panic!("expected invoke, got: {payload}"),
    };
    let input = serde_json::json!({"hello": "world", "n": 42});
    let out = prepared.invoke(&input).expect("echo runs");
    assert_eq!(out, input);

    // Second resolution serves the cached compiled module (no bytes fetch).
    assert!(
        store
            .cached(&WasmModuleStore::compute_hash(&echo_bytes()))
            .is_some()
    );
}

#[tokio::test]
async fn resolve_dispatch_invalid_surfaces_at_invoke_not_resolve() {
    // Issue #965: compilation is deferred off the async resolve path. So garbage
    // bytes resolve to `Invoke`. The integrity/compile failure (still
    // non-retryable `WasmModuleInvalid`) surfaces only from `invoke`. The worker
    // runs `invoke` on the blocking pool.
    let (pool, _c) = conn_and_pool().await;
    let mut conn = pool.get().await.expect("conn");
    scrub(&mut conn).await;

    publish_wasm_module(&mut conn, "bad", b"not a wasm module")
        .await
        .expect("publish garbage");

    let store = Arc::new(WasmModuleStore::new());
    let binding = WasmBinding {
        capabilities: WasmCapabilities::default(),
        limits: WasmLimits::default(),
    };
    // Resolve does NOT compile — garbage still yields a dispatchable Invoke.
    let dispatch = resolve_wasm_dispatch(
        &mut conn,
        &store,
        &binding,
        "bad",
        None,
        None,
        std::time::Instant::now(),
    )
    .await;
    let prepared = match dispatch {
        WasmDispatch::Invoke(prepared) => prepared,
        WasmDispatch::Fail(payload) => {
            panic!("resolve must defer the compile, got Fail: {payload}")
        }
    };
    // The invalid-bytes failure surfaces from the (blocking-pool) invoke.
    let failure = prepared
        .invoke(&serde_json::json!(null))
        .expect_err("garbage bytes must fail to compile at invoke");
    assert_eq!(failure.error_type, ERROR_TYPE_WASM_MODULE_INVALID);
    assert!(
        failure.non_retryable,
        "a compile/integrity failure is non-retryable"
    );
}

// ── Issue #965: cache-miss compilation is deferred off the async path ────────

#[tokio::test]
async fn resolve_dispatch_defers_compile_to_invoke_on_cache_miss() {
    // The async resolve must NOT call `get_or_compile` on a miss. It returns an
    // `Invoke` with the raw bytes. Compilation happens inside `invoke`, on the
    // blocking pool of the worker. The store cache shows it: empty right after
    // resolve, populated only after invoke.
    let (pool, _c) = conn_and_pool().await;
    let mut conn = pool.get().await.expect("conn");
    scrub(&mut conn).await;

    let bytes = echo_bytes();
    let hash = WasmModuleStore::compute_hash(&bytes);
    publish_wasm_module(&mut conn, "echo", &bytes)
        .await
        .expect("publish");

    let store = Arc::new(WasmModuleStore::new());
    let binding = WasmBinding {
        capabilities: WasmCapabilities::default(),
        limits: WasmLimits::default(),
    };
    let prepared = match resolve_wasm_dispatch(
        &mut conn,
        &store,
        &binding,
        "echo",
        None,
        None,
        std::time::Instant::now(),
    )
    .await
    {
        WasmDispatch::Invoke(prepared) => prepared,
        WasmDispatch::Fail(payload) => panic!("expected invoke, got: {payload}"),
    };
    // A cache miss must not have compiled during the async resolve.
    assert!(
        store.cached(&hash).is_none(),
        "resolve must defer compilation off the async path (cache still empty)"
    );
    // The (blocking-pool) invoke compiles + caches, and runs correctly.
    let input = serde_json::json!({"deferred": true});
    let out = prepared
        .invoke(&input)
        .expect("deferred-compile invoke runs");
    assert_eq!(out, input);
    assert!(
        store.cached(&hash).is_some(),
        "invoke compiled and cached the module"
    );
}

// ── Issue #965: startup seed activates only when no active version exists ─────

#[tokio::test]
async fn seed_activates_only_when_no_active_version_exists() {
    // (a) Empty table: seeding activates the seeded module.
    let (pool, _c) = conn_and_pool().await;
    let mut conn = pool.get().await.expect("conn");
    scrub(&mut conn).await;

    let v1 = echo_bytes();
    let h1 = WasmModuleStore::compute_hash(&v1);
    seed_wasm_module(&mut conn, "echo", &v1)
        .await
        .expect("seed v1 into empty table");
    assert_eq!(
        resolve_active_wasm_hash(&mut conn, "echo")
            .await
            .expect("resolve")
            .as_deref(),
        Some(h1.as_str()),
        "seeding into an empty table activates the seeded version"
    );
    assert_eq!(active_count(&mut conn, "echo").await, 1);
}

#[tokio::test]
async fn seed_does_not_clobber_an_existing_active_version() {
    // (b) The rolling-deploy hazard: the DB is already on v2 (active). A
    // restarted OLDER worker that embeds v1 seeds it. v2 must STAY active. v1
    // must be present and fetchable by hash, but NOT activated (no flip-back).
    // In-flight pinned v1 attempts and this worker can then still run v1.
    let (pool, _c) = conn_and_pool().await;
    let mut conn = pool.get().await.expect("conn");
    scrub(&mut conn).await;

    let v1 = echo_bytes();
    let v2 = echo_bytes_v2();
    let h1 = WasmModuleStore::compute_hash(&v1);
    let h2 = WasmModuleStore::compute_hash(&v2);

    // DB is hot-swapped to v2 (an operator publish).
    publish_wasm_module(&mut conn, "echo", &v2)
        .await
        .expect("publish v2");
    // Old worker restarts and seeds its embedded v1.
    seed_wasm_module(&mut conn, "echo", &v1)
        .await
        .expect("seed v1");

    // v2 stays the active version — the shard is NOT flipped back to v1.
    assert_eq!(
        resolve_active_wasm_hash(&mut conn, "echo")
            .await
            .expect("resolve")
            .as_deref(),
        Some(h2.as_str()),
        "seeding must not clobber the already-active v2"
    );
    assert_eq!(active_count(&mut conn, "echo").await, 1);
    // v1 row is present + fetchable by hash, just inactive.
    assert_eq!(
        fetch_wasm_module_bytes(&mut conn, &h1)
            .await
            .expect("fetch v1")
            .as_deref(),
        Some(v1.as_slice()),
        "the seeded v1 bytes are still fetchable by hash"
    );
    assert_eq!(total_rows(&mut conn, "echo").await, 2);
}

#[tokio::test]
async fn duplicate_registration_seeds_the_later_bytes() {
    // Issue #965: one activity name registered twice with DIFFERENT bytes must
    // keep only the LATER blob in the registration vector of the builder. A
    // clean-shard seed then activates the module that matches the last
    // binding/retry/queue metadata, not the stale first blob.
    let v1 = echo_bytes();
    let v2 = echo_bytes_v2();
    assert_ne!(v1, v2, "the two versions must differ for this test");
    let h2 = WasmModuleStore::compute_hash(&v2);

    let built = HarvestBuilder::new()
        .wasm_activity(WasmActivityRegistration::new("echo", v1).with_queue("first"))
        .wasm_activity(WasmActivityRegistration::new("echo", v2).with_queue("second"))
        .build();

    // Exactly one registration entry survives, carrying the later bytes.
    let regs: Vec<&(String, Vec<u8>, Option<String>)> = built
        .wasm_module_registrations()
        .iter()
        .filter(|(n, _, _)| n == "echo")
        .collect();
    assert_eq!(regs.len(), 1, "duplicate name must not keep both blobs");
    assert_eq!(regs[0].1, echo_bytes_v2(), "must retain the later bytes");

    // Seeding those registrations into a clean shard activates the later module.
    let (pool, _c) = conn_and_pool().await;
    let mut conn = pool.get().await.expect("conn");
    scrub(&mut conn).await;

    seed_registered_wasm_modules(&mut conn, built.wasm_module_registrations(), None)
        .await
        .expect("seed registered modules");

    assert_eq!(
        resolve_active_wasm_hash(&mut conn, "echo")
            .await
            .expect("resolve")
            .as_deref(),
        Some(h2.as_str()),
        "the ACTIVE module must be the later (second) registration's bytes"
    );
    assert_eq!(active_count(&mut conn, "echo").await, 1);
    assert_eq!(
        total_rows(&mut conn, "echo").await,
        1,
        "only one row (the later bytes) is seeded, not the stale first blob"
    );
}

// ── small query helpers ─────────────────────────────────────────────────────

#[derive(diesel::QueryableByName)]
struct CountRow {
    #[diesel(sql_type = BigInt)]
    n: i64,
}

async fn active_count(conn: &mut AsyncPgConnection, name: &str) -> i64 {
    diesel::sql_query(
        "SELECT COUNT(*) AS n FROM harvest_wasm_modules WHERE activity_name = $1 AND active",
    )
    .bind::<diesel::sql_types::Text, _>(name)
    .get_result::<CountRow>(conn)
    .await
    .expect("count active")
    .n
}

async fn total_rows(conn: &mut AsyncPgConnection, name: &str) -> i64 {
    diesel::sql_query("SELECT COUNT(*) AS n FROM harvest_wasm_modules WHERE activity_name = $1")
        .bind::<diesel::sql_types::Text, _>(name)
        .get_result::<CountRow>(conn)
        .await
        .expect("count rows")
        .n
}

async fn total_rows_all(conn: &mut AsyncPgConnection) -> i64 {
    diesel::sql_query("SELECT COUNT(*) AS n FROM harvest_wasm_modules")
        .get_result::<CountRow>(conn)
        .await
        .expect("count all")
        .n
}

// ═══════════════════════════════════════════════════════════════════════════
// Worker dispatch seam (AC1/AC2/AC4/AC5): a published WASM activity dispatched
// through the real worker poll loop. Harness modelled on
// activity_interceptor_tests.rs. Each test uses a unique task queue so a shared
// HARVEST_TEST_DATABASE_URL run cannot cross-claim tasks.
// ═══════════════════════════════════════════════════════════════════════════

async fn connect(url: &str) -> AsyncPgConnection {
    <AsyncPgConnection as AsyncConnection>::establish(url)
        .await
        .expect("connect")
}

/// Guest returning a fixed JSON literal `{"version":1}` (13 bytes), so callers
/// can tell which module version actually ran (AC4 pinning).
const VERSION1_WAT: &str = r#"
    (module
      (memory (export "memory") 1)
      (data (i32.const 100) "{\"version\":1}")
      (func (export "alloc") (param i32) (result i32) (i32.const 4096))
      (func (export "run") (param i32 i32) (result i64)
        (i64.or (i64.shl (i64.const 100) (i64.const 32)) (i64.const 13))))
"#;

const VERSION2_WAT: &str = r#"
    (module
      (memory (export "memory") 1)
      (data (i32.const 100) "{\"version\":2}")
      (func (export "alloc") (param i32) (result i32) (i32.const 4096))
      (func (export "run") (param i32 i32) (result i64)
        (i64.or (i64.shl (i64.const 100) (i64.const 32)) (i64.const 13))))
"#;

/// Guest that imports an ungranted host function (`fs_read`) → denied at
/// instantiation → non-retryable `SandboxDenied`.
const DENY_WAT: &str = r#"
    (module
      (import "env" "fs_read" (func $imported (param i32) (result i32)))
      (memory (export "memory") 1)
      (func (export "alloc") (param i32) (result i32) (i32.const 1024))
      (func (export "run") (param i32 i32) (result i64) (i64.const 0)))
"#;

/// Guest that spins forever → exhausts CPU fuel → retryable `ResourceExhausted`.
const FUEL_WAT: &str = r#"
    (module
      (memory (export "memory") 1)
      (func (export "alloc") (param i32) (result i32) (i32.const 1024))
      (func (export "run") (param i32 i32) (result i64)
        (loop $l (br $l))
        (i64.const 0)))
"#;

fn assemble(wat: &str) -> Vec<u8> {
    wat::parse_str(wat).expect("wat assembles")
}

/// Capturing metrics recorder for the retry assertion (AC5).
#[derive(Default)]
struct RecordingMetrics {
    retried: Mutex<Vec<String>>,
    failed: Mutex<Vec<String>>,
}
impl MetricsRecorder for RecordingMetrics {
    fn record_activity_retried(&self, activity_name: &str, _queue: &str) {
        self.retried.lock().unwrap().push(activity_name.to_string());
    }
    fn record_activity_failed(
        &self,
        activity_name: &str,
        _workflow_type: &str,
        _error_type: &str,
        _non_retryable: bool,
    ) {
        self.failed.lock().unwrap().push(activity_name.to_string());
    }
}

/// One WASM activity to register on a worker registry.
struct WasmActivitySpec {
    name: &'static str,
    bytes: Vec<u8>,
    caps: WasmCapabilities,
    limits: WasmLimits,
    retry: Option<RetryPolicy>,
    /// Cross-retry deadline (issue #378). `None` = unbounded, the default.
    schedule_to_close: Option<Duration>,
}

/// Build a `HandlerRegistry` wired with WASM activities (bindings, shared store,
/// and startup-publish registrations), so `worker.run()` publishes the modules
/// to the DB before polling.
fn build_wasm_registry(
    workflows: Vec<WorkflowInfo>,
    wasm: Vec<WasmActivitySpec>,
    metrics: Arc<dyn MetricsRecorder>,
) -> Arc<HandlerRegistry> {
    build_wasm_registry_with(workflows, wasm, metrics, |_| {})
}

/// [`build_wasm_registry`], with `tweak` applied to each activity.
fn build_wasm_registry_with(
    workflows: Vec<WorkflowInfo>,
    wasm: Vec<WasmActivitySpec>,
    metrics: Arc<dyn MetricsRecorder>,
    tweak: impl Fn(&mut ActivityInfo),
) -> Arc<HandlerRegistry> {
    let mut activities = Vec::new();
    let mut bindings = HashMap::new();
    let mut registrations = Vec::new();
    for spec in wasm {
        let mut activity = ActivityInfo::wasm(
            spec.name,
            None,
            spec.retry.clone(),
            Some(Duration::from_secs(5)),
            spec.schedule_to_close,
        );
        tweak(&mut activity);
        activities.push(activity);
        bindings.insert(
            spec.name.to_string(),
            WasmBinding {
                capabilities: spec.caps,
                limits: spec.limits,
            },
        );
        registrations.push((spec.name.to_string(), spec.bytes, None));
    }
    let telemetry = Arc::new(TelemetryConfig::builder().metrics(metrics).build());
    let store = Arc::new(WasmModuleStore::new());
    Arc::new(
        HandlerRegistry::with_state_and_telemetry(
            workflows,
            activities,
            autumn_harvest::context::empty_shared_state(),
            telemetry,
        )
        .with_wasm_activities(store, bindings, registrations),
    )
}

fn build_worker(worker_id: &str, queue: &str, registry: Arc<HandlerRegistry>) -> Arc<Worker> {
    build_worker_with_shards(worker_id, queue, registry, vec![ShardId::new(0)], None)
}

fn build_worker_with_shards(
    worker_id: &str,
    queue: &str,
    registry: Arc<HandlerRegistry>,
    shard_assignments: Vec<ShardId>,
    sharded_pool: Option<ShardedDbPool>,
) -> Arc<Worker> {
    Arc::new(
        Worker::new(
            WorkerRuntimeConfig {
                gauge_sample_interval: autumn_harvest::worker::DEFAULT_GAUGE_SAMPLE_INTERVAL,
                codec_rotation_batch_size: 0,
                scanner: autumn_harvest::scanner_lease::ScannerConfig::default(),
                dr: autumn_harvest::replication::DrConfig::default(),
                worker_id: worker_id.to_string(),
                fairness_keys: false,
                queues: vec![queue.to_string()],
                notification_database_url: None,
                max_concurrent_workflows: 1,
                max_concurrent_activities: 1,
                max_concurrent_claims: autumn_harvest::worker::DEFAULT_MAX_CONCURRENT_CLAIMS,
                claim_slots_per_shard: None,
                claim_batch_max: None,
                claim_lean: true,
                eager_activity_start: true,
                poll_interval: Duration::from_millis(25),
                shutdown_timeout: Duration::from_secs(1),
                cancellation_grace_period: Duration::from_secs(1),
                sticky_timeout: Duration::from_secs(5),
                max_local_activity_start_to_close: Duration::from_secs(60),
                shard_assignments,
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
                workflow_task_timeout: Duration::from_secs(30),
                workflow_panic_max_attempts: 3,
                labels: HashMap::new(),
                queue_weights: HashMap::new(),
                max_workflow_pause_duration: Duration::from_hours(24),
                max_workflow_history_events: None,
                shard_notification_database_urls: Vec::new(),
                sharded_pool,
                slot_tuner: None,
                max_concurrent_sessions: 0,
            },
            registry,
        )
        .expect("worker builds"),
    )
}

async fn seed_workflow(
    conn: &mut AsyncPgConnection,
    workflow_name: &'static str,
    input: serde_json::Value,
    queue: &str,
) -> ExecutionId {
    let exec_id = ExecutionId::new_for_shard(ShardId::new(0));
    let row = NewWorkflowExecution {
        quota_key: None,
        id: exec_id.as_uuid(),
        workflow_name,
        workflow_id: &format!("wf-{}", exec_id.as_uuid()),
        run_id: Uuid::new_v4(),
        shard_id: 0,
        input: input.clone().into(),
        parent_id: None,
        queue_name: queue,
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
        continued_from_exec_id: None,
        first_exec_id: None,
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
    store::append_events(
        conn,
        exec_id,
        &[WorkflowEvent::workflow_started(
            input.clone(),
            Timestamp::now(),
        )],
        0,
    )
    .await
    .expect("append WorkflowStarted");
    let mut params = EnqueueParams::new(queue, TaskType::Workflow, input);
    params.workflow_exec_id = Some(exec_id.as_uuid());
    params.scheduled_at = Timestamp::now() - jiff::SignedDuration::from_secs(5);
    queue::enqueue(conn, &params)
        .await
        .expect("enqueue workflow");
    exec_id
}

async fn load_execution(url: &str, exec_id: ExecutionId) -> WorkflowExecution {
    let mut conn = connect(url).await;
    harvest_workflow_executions::table
        .find(exec_id.as_uuid())
        .select(WorkflowExecution::as_select())
        .first(&mut conn)
        .await
        .expect("reload execution")
}

async fn load_history(url: &str, exec_id: ExecutionId) -> Vec<WorkflowEvent> {
    let mut conn = connect(url).await;
    store::load_history(&mut conn, exec_id)
        .await
        .expect("load_history")
        .events
}

async fn wait_for_state(
    url: &str,
    exec_id: ExecutionId,
    want: &str,
    timeout: Duration,
) -> WorkflowExecution {
    tokio::time::timeout(timeout, async {
        loop {
            let e = load_execution(url, exec_id).await;
            if e.state == want {
                break e;
            }
            tokio::time::sleep(Duration::from_millis(25)).await;
        }
    })
    .await
    .unwrap_or_else(|_| panic!("execution did not reach {want} within {timeout:?}"))
}

async fn run_to_state(
    url: &str,
    pool: &DbPool,
    worker: Arc<Worker>,
    exec_id: ExecutionId,
    want: &str,
    timeout: Duration,
) -> WorkflowExecution {
    let runner = Arc::clone(&worker);
    let pool_for_run = pool.clone();
    let handle = tokio::spawn(async move { runner.run(&pool_for_run).await });
    let execution = wait_for_state(url, exec_id, want, timeout).await;
    worker.shutdown();
    handle.await.expect("worker joins cleanly");
    execution
}

fn wf_info(name: &'static str, handler: autumn_harvest::info::WorkflowHandlerFn) -> WorkflowInfo {
    WorkflowInfo {
        mcp_hints: autumn_harvest::McpHints::DEFAULT,
        quota: None,
        declared_activities: None,
        declared_children: None,
        mcp: false,
        name,
        module: "wasm_activities_tests",
        handler,
        execution_timeout: None,
        chain_execution_timeout: None,
        sla: None,
        concurrency: None,
        debounce: None,
        batch: None,
        throttle: None,
        max_input_bytes: None,
        owner: None,
        runbook_url: None,
        severity: None,
        description: None,
        input_schema: None,
        output_schema: None,
        error_schema: None,
        retry_policy: None,
    }
}

type BoxFut<'a> = std::pin::Pin<
    Box<dyn std::future::Future<Output = Result<serde_json::Value, String>> + Send + 'a>,
>;

/// Workflow that dispatches the single WASM activity `echo_wasm` and returns it.
fn wf_run_wasm(ctx: &WorkflowContext, input: serde_json::Value) -> BoxFut<'_> {
    Box::pin(async move {
        let queue = ctx.queue_name().to_string();
        ctx.execute_activity_raw("echo_wasm", input, &queue)
            .await
            .map_err(|e| e.to_string())
    })
}

fn find_activity_completed(history: &[WorkflowEvent]) -> Option<serde_json::Value> {
    history.iter().find_map(|e| match e {
        WorkflowEvent::ActivityCompleted { output, .. } => Some(output.clone()),
        _ => None,
    })
}

fn find_activity_failed(history: &[WorkflowEvent]) -> Option<(String, String, bool)> {
    history.iter().find_map(|e| match e {
        WorkflowEvent::ActivityFailed {
            error,
            error_type,
            non_retryable,
            ..
        } => Some((error.clone(), error_type.clone(), *non_retryable)),
        _ => None,
    })
}

// ── AC1/AC6: worker-e2e echo → COMPLETED with only ordinary events ──────────

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn worker_runs_wasm_echo_to_completion_with_ordinary_events() {
    let (url, _c) = setup_db().await;
    let queue = "q-wasm-echo";
    let mut conn = connect(&url).await;
    // Isolate the module table. On a shared `HARVEST_TEST_DATABASE_URL` run, a
    // prior test's `echo_wasm` can still be active. Startup-SEED
    // (activate-only-if-absent) then keeps it. A no-op on the per-test DB of CI.
    scrub(&mut conn).await;
    let input = serde_json::json!({"hello": "wasm", "n": 7});
    let exec_id = seed_workflow(&mut conn, "wf_run_wasm", input.clone(), queue).await;

    // Register a WASM echo activity (deny-all caps). Startup-publish seeds it.
    let echo = assemble(ECHO_WAT);
    let registry = build_wasm_registry(
        vec![wf_info("wf_run_wasm", wf_run_wasm)],
        vec![WasmActivitySpec {
            name: "echo_wasm",
            bytes: echo,
            caps: WasmCapabilities::default(),
            limits: WasmLimits::default(),
            retry: None,
            schedule_to_close: None,
        }],
        Arc::new(RecordingMetrics::default()),
    );
    let worker = build_worker("w-wasm-echo", queue, Arc::clone(&registry));
    let pool = build_pool(&url);
    run_to_state(
        &url,
        &pool,
        worker,
        exec_id,
        "COMPLETED",
        Duration::from_secs(30),
    )
    .await;

    let history = load_history(&url, exec_id).await;
    // Echoed output matches the input.
    assert_eq!(find_activity_completed(&history), Some(input.clone()));
    // History carries ordinary ActivityScheduled + ActivityCompleted; NO
    // wasm-specific event type exists.
    let types: Vec<&str> = history.iter().map(WorkflowEvent::type_name).collect();
    assert!(types.contains(&"ActivityScheduled"), "types: {types:?}");
    assert!(types.contains(&"ActivityCompleted"), "types: {types:?}");
    assert!(
        !types.iter().any(|t| t.to_lowercase().contains("wasm")),
        "no wasm-specific event variant may appear: {types:?}"
    );

    // The guest's start marker is written once its module resolves, not in
    // the `ActivityStarted` transaction (issue #1809).
    let markers: Vec<(Option<i32>, i32)> = harvest_task_queue::table
        .filter(harvest_task_queue::workflow_exec_id.eq(Some(exec_id.as_uuid())))
        .filter(harvest_task_queue::task_type.eq("activity"))
        .select((
            harvest_task_queue::handler_started_attempt,
            harvest_task_queue::attempt,
        ))
        .load(&mut conn)
        .await
        .expect("load the activity task");
    assert_eq!(markers.len(), 1, "one activity task: {markers:?}");
    assert_eq!(
        markers[0].0,
        Some(markers[0].1),
        "the guest that ran marks its attempt started"
    );
}

/// Make the WASM start-marker write on `queue` behave as `action` (issue
/// #1809), run the echo guest, and return its history. The trigger is gone
/// when this returns.
async fn run_echo_with_start_marker_trigger(
    queue: &str,
    worker_id: &str,
    action: &str,
) -> Vec<WorkflowEvent> {
    run_echo_with_start_marker_trigger_and_bucket(queue, worker_id, action, None)
        .await
        .0
}

/// [`run_echo_with_start_marker_trigger`]. With `bucket`, the activity is
/// rate-limited on that key and tracked by a circuit breaker, so it debits
/// at dispatch. The bucket holds one token, has room for two, and never
/// refills. Returns the history and the tokens left at the end.
async fn run_echo_with_start_marker_trigger_and_bucket(
    queue: &str,
    worker_id: &str,
    action: &str,
    bucket: Option<&'static str>,
) -> (Vec<WorkflowEvent>, Option<f64>) {
    run_echo_with_start_marker_trigger_and_debit(queue, worker_id, action, bucket, true).await
}

/// [`run_echo_with_start_marker_trigger_and_bucket`]. Without `tracked`, no
/// circuit breaker tracks the activity, so its claim debits the token.
async fn run_echo_with_start_marker_trigger_and_debit(
    queue: &str,
    worker_id: &str,
    action: &str,
    bucket: Option<&'static str>,
    tracked: bool,
) -> (Vec<WorkflowEvent>, Option<f64>) {
    use diesel_async::SimpleAsyncConnection as _;
    let (url, _c) = setup_db().await;
    let mut conn = connect(&url).await;
    scrub(&mut conn).await;
    conn.batch_execute(&format!(
        "CREATE OR REPLACE FUNCTION t1809_start_marker() RETURNS trigger AS $$ \
         BEGIN \
           IF NEW.queue_name = '{queue}' \
              AND NEW.handler_started_attempt IS DISTINCT FROM OLD.handler_started_attempt THEN \
             {action}; \
           END IF; \
           RETURN NEW; \
         END $$ LANGUAGE plpgsql; \
         DROP TRIGGER IF EXISTS t1809_start_marker ON harvest_task_queue; \
         CREATE TRIGGER t1809_start_marker BEFORE UPDATE ON harvest_task_queue \
           FOR EACH ROW EXECUTE FUNCTION t1809_start_marker();"
    ))
    .await
    .expect("install the trigger");
    if let Some(key) = bucket {
        conn.batch_execute(&format!(
            "INSERT INTO harvest_rate_limit_buckets (key, refill_rate, burst, tokens, last_refilled_at) \
             VALUES ('{key}', 0.0, 2.0, 1.0, NOW()) \
             ON CONFLICT (key) DO UPDATE SET refill_rate = 0.0, burst = 2.0, tokens = 1.0"
        ))
        .await
        .expect("seed the rate-limit bucket");
    }

    let exec_id = seed_workflow(
        &mut conn,
        "wf_run_wasm",
        serde_json::json!({"hello": "unrecorded"}),
        queue,
    )
    .await;
    let registry = build_wasm_registry_with(
        vec![wf_info("wf_run_wasm", wf_run_wasm)],
        vec![WasmActivitySpec {
            name: "echo_wasm",
            bytes: assemble(ECHO_WAT),
            caps: WasmCapabilities::default(),
            limits: WasmLimits::default(),
            // One attempt, so no retry debits again.
            retry: bucket.map(|_| RetryPolicy::fixed(1, Duration::from_millis(1))),
            schedule_to_close: None,
        }],
        Arc::new(RecordingMetrics::default()),
        |activity| {
            if let Some(key) = bucket {
                activity.rate_limit_rps = Some(1.0);
                activity.rate_limit_burst = Some(2.0);
                activity.rate_limit_key = Some(key);
                activity.circuit_breaker = tracked.then(|| {
                    CircuitBreakerPolicy::new(100, Duration::from_secs(60), Duration::from_secs(60))
                });
            }
        },
    );
    let worker = build_worker(worker_id, queue, Arc::clone(&registry));
    let pool = build_pool(&url);
    let runner = Arc::clone(&worker);
    let pool_for_run = pool.clone();
    let handle = tokio::spawn(async move { runner.run(&pool_for_run).await });

    // Wait until the attempt started, then give the guest time to finish.
    tokio::time::timeout(Duration::from_secs(20), async {
        loop {
            let history = load_history(&url, exec_id).await;
            if history
                .iter()
                .any(|e| matches!(e, WorkflowEvent::ActivityStarted { .. }))
            {
                break;
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    })
    .await
    .expect("the activity starts");
    tokio::time::sleep(Duration::from_secs(2)).await;
    worker.shutdown();
    handle.await.expect("worker joins cleanly");
    conn.batch_execute("DROP TRIGGER IF EXISTS t1809_start_marker ON harvest_task_queue")
        .await
        .expect("drop the trigger");
    let tokens = match bucket {
        Some(key) => Some(bucket_tokens(&mut conn, key).await),
        None => None,
    };
    (load_history(&url, exec_id).await, tokens)
}

/// The tokens left in the rate-limit bucket `key`.
async fn bucket_tokens(conn: &mut AsyncPgConnection, key: &str) -> f64 {
    #[derive(diesel::QueryableByName)]
    struct Tokens {
        #[diesel(sql_type = diesel::sql_types::Double)]
        tokens: f64,
    }
    diesel::sql_query("SELECT tokens FROM harvest_rate_limit_buckets WHERE key = $1")
        .bind::<diesel::sql_types::Text, _>(key)
        .get_result::<Tokens>(conn)
        .await
        .expect("read the rate-limit bucket")
        .tokens
}

/// A WASM guest must not start after its claim is lost (issue #1809). The
/// start marker is the last claim-fenced write before the guest runs. The
/// trigger makes that write match no row, as a timeout committed in between
/// would.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn wasm_guest_does_not_start_after_a_lost_claim() {
    let history =
        run_echo_with_start_marker_trigger("q-wasm-lost-claim", "w-wasm-lost-claim", "RETURN NULL")
            .await;
    assert_eq!(
        find_activity_completed(&history),
        None,
        "a guest whose claim was lost must not run: {history:?}"
    );
}

/// A tracked WASM activity debits its token at dispatch, before its module
/// resolves (issue #1809). When the claim is lost before the guest starts,
/// the worker gives that token back. The enforcer cannot see this debit.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn wasm_dispatch_debit_comes_back_when_the_guest_never_starts() {
    let (history, tokens) = run_echo_with_start_marker_trigger_and_bucket(
        "q-wasm-lost-debit",
        "w-wasm-lost-debit",
        "RETURN NULL",
        Some("t1809-wasm-dispatch-bucket"),
    )
    .await;
    assert_eq!(
        find_activity_completed(&history),
        None,
        "the guest must not run: {history:?}"
    );
    let tokens = tokens.expect("a bucket");
    assert!(
        (tokens - 1.0).abs() < 0.01,
        "the dispatch debit comes back, so the bucket holds its one token: {tokens}"
    );
}

/// An untracked WASM activity debits its token at the claim. When the claim
/// is lost before the guest starts, the worker refunds that debit itself.
/// Only the dispatch that made a debit refunds it (issue #1809).
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn wasm_claim_debit_comes_back_when_the_guest_never_starts() {
    let (history, tokens) = run_echo_with_start_marker_trigger_and_debit(
        "q-wasm-lost-claim-debit",
        "w-wasm-lost-claim-debit",
        "RETURN NULL",
        Some("t1809-wasm-claim-bucket"),
        false,
    )
    .await;
    assert_eq!(
        find_activity_completed(&history),
        None,
        "the guest must not run: {history:?}"
    );
    let tokens = tokens.expect("a bucket");
    assert!(
        (tokens - 1.0).abs() < 0.01,
        "the claim debit comes back, so the bucket holds its one token: {tokens}"
    );
}

/// A WASM guest must not start when its start marker cannot be written
/// (issue #1809). A later timeout of an unrecorded start would feed no
/// breaker. The attempt fails as a retry instead.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn wasm_guest_does_not_start_when_its_start_is_not_recorded() {
    let history = run_echo_with_start_marker_trigger(
        "q-wasm-unrecorded-start",
        "w-wasm-unrecorded-start",
        "RAISE EXCEPTION 'start marker refused'",
    )
    .await;
    assert_eq!(
        find_activity_completed(&history),
        None,
        "a guest whose start was not recorded must not run: {history:?}"
    );
}

// ── Issue #965: default single-shard worker (empty shard_assignments) seeds ─
//    builder-registered WASM modules on the default pool ──────────────────────

/// A worker started with EMPTY `shard_assignments`. That is the supported
/// default, legacy single-shard shape. The poll loop treats `[] => pool` (the
/// default pool of the caller). The startup-seeding loop must handle that shape
/// and seed the default pool. Otherwise the embedded module bytes are never
/// inserted. The WASM activity then resolves to a non-retryable
/// `WasmModuleUnavailable` forever (issue #965).
///
/// This test FAILS against the pre-fix code. That seeding loop iterates an
/// empty `shard_targets` and seeds nothing. The workflow then reaches FAILED
/// with a `WasmModuleUnavailable` `ActivityFailed`, not COMPLETED. The test
/// PASSES once seeding mirrors the `[] => pool` normalization of the poll loop.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn worker_with_empty_shard_assignments_seeds_wasm_on_default_pool() {
    let (url, _c) = setup_db().await;
    let queue = "q-wasm-default-shard";
    let mut conn = connect(&url).await;
    // Isolate the module table. On a shared `HARVEST_TEST_DATABASE_URL` run, a
    // prior test's `echo_wasm` can still be active, and that would MASK the bug.
    // The scrub makes the module absent unless *this* worker seeds it. A no-op
    // on the per-test DB of CI.
    scrub(&mut conn).await;
    let input = serde_json::json!({"hello": "default-shard", "n": 24});
    let exec_id = seed_workflow(&mut conn, "wf_run_wasm", input.clone(), queue).await;

    let echo = assemble(ECHO_WAT);
    let registry = build_wasm_registry(
        vec![wf_info("wf_run_wasm", wf_run_wasm)],
        vec![WasmActivitySpec {
            name: "echo_wasm",
            bytes: echo,
            caps: WasmCapabilities::default(),
            limits: WasmLimits::default(),
            retry: None,
            schedule_to_close: None,
        }],
        Arc::new(RecordingMetrics::default()),
    );
    // The one load-bearing difference from the passing echo test: EMPTY
    // shard_assignments (the default single-shard shape).
    let worker = build_worker_with_shards(
        "w-wasm-default-shard",
        queue,
        Arc::clone(&registry),
        vec![],
        None,
    );
    let pool = build_pool(&url);
    run_to_state(
        &url,
        &pool,
        worker,
        exec_id,
        "COMPLETED",
        Duration::from_secs(30),
    )
    .await;

    let history = load_history(&url, exec_id).await;
    // The module was seeded on the default pool and resolved: the activity
    // COMPLETED with the echoed output — NOT a WasmModuleUnavailable failure.
    assert_eq!(
        find_activity_completed(&history),
        Some(input),
        "empty-shard worker must seed WASM on the default pool and complete; \
         history: {:?}",
        history
            .iter()
            .map(WorkflowEvent::type_name)
            .collect::<Vec<_>>()
    );
    assert!(
        find_activity_failed(&history).is_none(),
        "no ActivityFailed (e.g. WasmModuleUnavailable) may appear: {:?}",
        find_activity_failed(&history)
    );
}

// ── fail-closed on seed failure (issue #965) ────────────────────────────────

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn worker_fails_closed_when_seeding_wasm_modules_fails() {
    // A worker that cannot seed its advertised WASM modules on startup must
    // refuse to start. Otherwise it polls and advertises activities that resolve
    // to a non-retryable `WasmModuleUnavailable` forever. An oversized module
    // forces a seed failure before any DB work. `run()` must then return ON ITS
    // OWN, without any `shutdown()`. That proves the fail-closed `return` fired.
    // A worker that did NOT fail closed would poll forever, and the join would
    // time out.
    let (url, _c) = setup_db().await;
    let queue = "q-wasm-failclosed";
    let mut conn = connect(&url).await;
    scrub(&mut conn).await;
    let exec_id = seed_workflow(&mut conn, "wf_run_wasm", serde_json::json!(null), queue).await;

    let oversized = vec![0u8; MAX_WASM_MODULE_BYTES + 1];
    let registry = build_wasm_registry(
        vec![wf_info("wf_run_wasm", wf_run_wasm)],
        vec![WasmActivitySpec {
            name: "echo_wasm",
            bytes: oversized,
            caps: WasmCapabilities::default(),
            limits: WasmLimits::default(),
            retry: None,
            schedule_to_close: None,
        }],
        Arc::new(RecordingMetrics::default()),
    );
    let worker = build_worker("w-wasm-failclosed", queue, Arc::clone(&registry));
    let pool = build_pool(&url);

    let runner = Arc::clone(&worker);
    let pool_for_run = pool.clone();
    let handle = tokio::spawn(async move { runner.run(&pool_for_run).await });

    // run() must return on its own (fail closed) — never call shutdown().
    tokio::time::timeout(Duration::from_secs(10), handle)
        .await
        .expect("worker must fail closed and return on its own, not poll forever")
        .expect("worker task joins cleanly");

    // The seeded workflow was never dispatched — it stays un-completed.
    let execution = load_execution(&url, exec_id).await;
    assert_ne!(
        execution.state, "COMPLETED",
        "a fail-closed worker must not have processed any work"
    );
}

// ── bounded seed acquisition on multi-shard (issue #1212) ──────────────────

/// A single exhausted shard pool must not park the seed loop forever. It
/// still fails closed, but within a bound, on the multi-shard path.
///
/// Shard 0 gets a one-connection pool. This test holds its only connection
/// for the whole run, so every acquisition against shard 0 blocks. Shard 1
/// is healthy. Both point at the same database: this test checks pool
/// acquisition timing, not cross-shard routing.
///
/// This test fails against the pre-fix code: the seed loop's bare
/// `shard_pool.get().await` blocks forever on shard 0. It passes once
/// seeding routes through `acquire_shard_conn`, the same bounded
/// acquisition the multi-shard poll loop already uses.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn worker_fails_closed_within_a_bound_when_a_shard_pool_is_exhausted_during_seed() {
    let (url, _c) = setup_db().await;
    let queue = "q-wasm-seed-exhausted";
    let mut conn = connect(&url).await;
    scrub(&mut conn).await;
    let exec_id = seed_workflow(&mut conn, "wf_run_wasm", serde_json::json!(null), queue).await;

    let echo = assemble(ECHO_WAT);
    let registry = build_wasm_registry(
        vec![wf_info("wf_run_wasm", wf_run_wasm)],
        vec![WasmActivitySpec {
            name: "echo_wasm",
            bytes: echo,
            caps: WasmCapabilities::default(),
            limits: WasmLimits::default(),
            retry: None,
            schedule_to_close: None,
        }],
        Arc::new(RecordingMetrics::default()),
    );

    let manager = AsyncDieselConnectionManager::<AsyncPgConnection>::new(url.as_str());
    let saturated_pool = deadpool::managed::Pool::builder(manager)
        .max_size(1)
        .build()
        .expect("build saturated pool");
    let saturating_conn = saturated_pool
        .get()
        .await
        .expect("hold shard 0's only connection");
    let healthy_pool = build_pool(&url);
    let sharded = ShardedDbPool::from_map(
        BTreeMap::from([
            (ShardId::new(0), saturated_pool),
            (ShardId::new(1), healthy_pool),
        ]),
        ShardId::new(0),
    );

    let worker = build_worker_with_shards(
        "w-wasm-seed-exhausted",
        queue,
        Arc::clone(&registry),
        vec![ShardId::new(0), ShardId::new(1)],
        Some(sharded),
    );
    let default_pool = build_pool(&url);

    let runner = Arc::clone(&worker);
    let handle = tokio::spawn(async move { runner.run(&default_pool).await });

    // run() must return on its own (fail closed), within a bound — never
    // call shutdown(). Pre-fix this join never returns.
    tokio::time::timeout(Duration::from_secs(30), handle)
        .await
        .expect(
            "worker must fail closed within a bound while shard 0's pool is exhausted \
             during seed, not park forever (issue #1212 Finding 2)",
        )
        .expect("worker task joins cleanly");

    drop(saturating_conn);

    // The seeded workflow was never dispatched — it stays un-completed.
    let execution = load_execution(&url, exec_id).await;
    assert_ne!(
        execution.state, "COMPLETED",
        "a fail-closed worker must not have processed any work"
    );
}

// ── AC2: sandbox denial in the worker → SandboxDenied terminal FAILED ───────

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn worker_wasm_sandbox_denial_fails_workflow_terminally() {
    let (url, _c) = setup_db().await;
    let queue = "q-wasm-deny";
    let mut conn = connect(&url).await;
    // Isolate the module table under startup-SEED semantics (see the echo test).
    scrub(&mut conn).await;
    let exec_id = seed_workflow(&mut conn, "wf_run_wasm", serde_json::json!(null), queue).await;

    let deny = assemble(DENY_WAT);
    let metrics = Arc::new(RecordingMetrics::default());
    let registry = build_wasm_registry(
        vec![wf_info("wf_run_wasm", wf_run_wasm)],
        vec![WasmActivitySpec {
            name: "echo_wasm",
            bytes: deny,
            caps: WasmCapabilities::default(), // deny-all: fs_read is never granted
            limits: WasmLimits::default(),
            retry: Some(RetryPolicy::fixed(3, Duration::from_millis(50))),
            schedule_to_close: None,
        }],
        metrics.clone(),
    );
    let worker = build_worker("w-wasm-deny", queue, Arc::clone(&registry));
    let pool = build_pool(&url);
    // Non-retryable → terminal FAILED without exhausting the retry curve.
    run_to_state(
        &url,
        &pool,
        worker,
        exec_id,
        "FAILED",
        Duration::from_secs(30),
    )
    .await;

    let history = load_history(&url, exec_id).await;
    let (error, error_type, non_retryable) =
        find_activity_failed(&history).expect("an ActivityFailed event must exist");
    assert_eq!(error_type, ERROR_TYPE_SANDBOX_DENIED, "error was: {error}");
    assert!(non_retryable, "sandbox denial is non-retryable");
    // Non-retryable → not retried.
    assert!(
        metrics.retried.lock().unwrap().is_empty(),
        "a non-retryable sandbox denial must not be retried"
    );
}

// ── AC4: an in-flight attempt is pinned to the loaded module version ────────
//
// Deterministic (no wall-clock race): the worker resolves and compiles a module
// ONCE per attempt at dispatch. It holds the `Arc<Module>` for the whole
// attempt. This test proves that invariant at the dispatch primitive. A
// `PreparedWasmActivity` resolved for v1 keeps running v1 after v2 becomes the
// active version. A fresh resolution sees v2.

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn in_flight_dispatch_is_pinned_across_a_mid_flight_republish() {
    let (url, _c) = setup_db().await;
    let pool = build_pool(&url);
    let mut conn = pool.get().await.expect("conn");
    scrub(&mut conn).await;

    publish_wasm_module(&mut conn, "pin", &assemble(VERSION1_WAT))
        .await
        .expect("publish v1");

    let store = Arc::new(WasmModuleStore::new());
    let binding = WasmBinding {
        capabilities: WasmCapabilities::default(),
        limits: WasmLimits::default(),
    };
    // Resolve while v1 is active → prepared is pinned to v1's compiled module.
    let prepared = match resolve_wasm_dispatch(
        &mut conn,
        &store,
        &binding,
        "pin",
        None,
        None,
        std::time::Instant::now(),
    )
    .await
    {
        WasmDispatch::Invoke(prepared) => prepared,
        WasmDispatch::Fail(p) => panic!("expected invoke: {p}"),
    };

    // A concurrent operator publishes v2 as the new active version.
    publish_wasm_module(&mut conn, "pin", &assemble(VERSION2_WAT))
        .await
        .expect("publish v2");

    // The already-resolved (in-flight) dispatch still runs v1.
    let out = prepared.invoke(&serde_json::json!(null)).expect("invoke");
    assert_eq!(
        out,
        serde_json::json!({"version": 1}),
        "in-flight is pinned to v1"
    );

    // A FRESH resolution now sees v2.
    let fresh = match resolve_wasm_dispatch(
        &mut conn,
        &store,
        &binding,
        "pin",
        None,
        None,
        std::time::Instant::now(),
    )
    .await
    {
        WasmDispatch::Invoke(prepared) => prepared,
        WasmDispatch::Fail(p) => panic!("expected invoke: {p}"),
    };
    let out2 = fresh.invoke(&serde_json::json!(null)).expect("invoke v2");
    assert_eq!(
        out2,
        serde_json::json!({"version": 2}),
        "a fresh dispatch sees v2"
    );
}

// ── AC5: a retryable resource exhaustion is retried, then terminal ──────────

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn worker_wasm_fuel_exhaustion_is_retried_then_terminal() {
    let (url, _c) = setup_db().await;
    let queue = "q-wasm-fuel";
    let mut conn = connect(&url).await;
    // Isolate the module table under startup-SEED semantics (see the echo test).
    scrub(&mut conn).await;
    let exec_id = seed_workflow(&mut conn, "wf_run_wasm", serde_json::json!(null), queue).await;

    // Small fuel budget → the spin loop always exhausts it → ResourceExhausted
    // (retryable). Retry policy allows one retry (max_attempts = 2).
    let limits = WasmLimits {
        fuel: 10_000,
        ..WasmLimits::default()
    };
    let metrics = Arc::new(RecordingMetrics::default());
    let registry = build_wasm_registry(
        vec![wf_info("wf_run_wasm", wf_run_wasm)],
        vec![WasmActivitySpec {
            name: "echo_wasm",
            bytes: assemble(FUEL_WAT),
            caps: WasmCapabilities::default(),
            limits,
            retry: Some(RetryPolicy::fixed(2, Duration::from_millis(50))),
            schedule_to_close: None,
        }],
        metrics.clone(),
    );
    let worker = build_worker("w-wasm-fuel", queue, Arc::clone(&registry));
    let pool = build_pool(&url);
    // Retries exhaust → the workflow fails terminally.
    run_to_state(
        &url,
        &pool,
        worker,
        exec_id,
        "FAILED",
        Duration::from_secs(30),
    )
    .await;

    let history = load_history(&url, exec_id).await;
    let (error, error_type, non_retryable) =
        find_activity_failed(&history).expect("an ActivityFailed event must exist");
    assert_eq!(
        error_type, ERROR_TYPE_RESOURCE_EXHAUSTED,
        "error was: {error}"
    );
    assert!(!non_retryable, "resource exhaustion is retryable");
    // The activity was retried at least once before exhausting the budget.
    assert!(
        !metrics.retried.lock().unwrap().is_empty(),
        "a retryable resource exhaustion must be retried"
    );

    // AC5 requires that a runaway module must NOT trip the poison-pill
    // quarantine (#367). That mechanism stays defence-in-depth for a worker that
    // actually dies. A guest burning its fuel returns a clean `Err` from a live
    // worker, so no crash strike is recorded and nothing is quarantined. Assert
    // it, do not infer it. The structural argument (poison-pill keys on a
    // MISSING worker heartbeat) is sound but silent. A refactor that routed
    // guest failures through the crash path would otherwise go unnoticed.
    let crash_strikes: i64 = diesel::sql_query(
        "SELECT COALESCE(MAX(crash_strikes), 0)::int8 AS n FROM harvest_task_queue \
         WHERE workflow_exec_id = $1",
    )
    .bind::<diesel::sql_types::Uuid, _>(exec_id.as_uuid())
    .get_result::<CountRow>(&mut conn)
    .await
    .expect("crash strike query")
    .n;
    assert_eq!(
        crash_strikes, 0,
        "a fuel-exhausted guest must not accrue poison-pill crash strikes"
    );

    let dlq_rows: i64 = diesel::sql_query(
        "SELECT COUNT(*)::int8 AS n FROM harvest_dead_letters WHERE workflow_exec_id = $1",
    )
    .bind::<diesel::sql_types::Uuid, _>(exec_id.as_uuid())
    .get_result::<CountRow>(&mut conn)
    .await
    .expect("dlq query")
    .n;
    assert_eq!(
        dlq_rows, 0,
        "a fuel-exhausted guest must not be quarantined to the dead-letter queue"
    );
}

// ═══════════════════════════════════════════════════════════════════════════
// SUCCESS METRIC (AC1 headline): one workflow runs 1 NATIVE + 1 WASM activity
// to completion through the standard dispatch path. The recorded history is
// indistinguishable from an all-native run (AC6). It has only ordinary
// ActivityScheduled/ActivityCompleted events, no wasm-specific variant.
// ═══════════════════════════════════════════════════════════════════════════

type ActFut<'a> = std::pin::Pin<
    Box<dyn std::future::Future<Output = Result<serde_json::Value, String>> + Send + 'a>,
>;

/// Native `#[activity]`-shaped handler: doubles the input's `"n"` field. Proves
/// a plain Rust activity and a WASM activity coexist on the same worker/queue.
fn native_double(
    _ctx: &autumn_harvest::context::ActivityContext,
    input: serde_json::Value,
) -> ActFut<'_> {
    Box::pin(async move {
        let n = input
            .get("n")
            .and_then(serde_json::Value::as_i64)
            .unwrap_or(0);
        Ok(serde_json::json!({ "doubled": n * 2 }))
    })
}

/// Workflow: run the native activity `native_double` AND the WASM activity
/// `echo_wasm`, then return both outputs combined.
fn wf_native_and_wasm(ctx: &WorkflowContext, input: serde_json::Value) -> BoxFut<'_> {
    Box::pin(async move {
        let queue = ctx.queue_name().to_string();
        let native = ctx
            .execute_activity_raw("native_double", input.clone(), &queue)
            .await
            .map_err(|e| e.to_string())?;
        let wasm = ctx
            .execute_activity_raw("echo_wasm", input, &queue)
            .await
            .map_err(|e| e.to_string())?;
        Ok(serde_json::json!({ "native": native, "wasm": wasm }))
    })
}

/// A native `ActivityInfo` literal (mirrors the `act_info` helper in
/// `activity_interceptor_tests.rs`) so a real Rust handler is registered.
fn native_act_info(
    name: &'static str,
    handler: autumn_harvest::info::ActivityHandlerFn,
) -> ActivityInfo {
    ActivityInfo {
        name,
        module: "wasm_activities_tests",
        default_retry_policy: None,
        default_start_to_close: Some(Duration::from_secs(5)),
        default_heartbeat_timeout: None,
        default_schedule_to_start: None,
        default_schedule_to_close: None,
        default_queue: None,
        max_concurrent: None,
        concurrency_key: None,
        rate_limit_rps: None,
        rate_limit_burst: None,
        rate_limit_key: None,
        rate_limit_key_expr: None,
        circuit_breaker: None,
        is_local: false,
        max_input_bytes: None,
        max_result_bytes: None,
        requires: None,
        handler,
        input_schema: None,
        output_schema: None,
    }
}

/// Build a registry with BOTH native `ActivityInfo`s (with real handlers) and
/// WASM activities (bindings, shared store, startup-publish registrations).
/// `worker.run()` then publishes the WASM modules before polling. It
/// dispatches native and WASM activities side by side.
fn build_mixed_registry(
    workflows: Vec<WorkflowInfo>,
    native: Vec<ActivityInfo>,
    wasm: Vec<WasmActivitySpec>,
    metrics: Arc<dyn MetricsRecorder>,
) -> Arc<HandlerRegistry> {
    let mut activities = native;
    let mut bindings = HashMap::new();
    let mut registrations = Vec::new();
    for spec in wasm {
        activities.push(ActivityInfo::wasm(
            spec.name,
            None,
            spec.retry.clone(),
            Some(Duration::from_secs(5)),
            spec.schedule_to_close,
        ));
        bindings.insert(
            spec.name.to_string(),
            WasmBinding {
                capabilities: spec.caps,
                limits: spec.limits,
            },
        );
        registrations.push((spec.name.to_string(), spec.bytes, None));
    }
    let telemetry = Arc::new(TelemetryConfig::builder().metrics(metrics).build());
    let store = Arc::new(WasmModuleStore::new());
    Arc::new(
        HandlerRegistry::with_state_and_telemetry(
            workflows,
            activities,
            autumn_harvest::context::empty_shared_state(),
            telemetry,
        )
        .with_wasm_activities(store, bindings, registrations),
    )
}

/// Correlate `ActivityScheduled { name, result_cap: None }` → its `ActivityCompleted { output }`
/// via the shared `activity_id`, so a caller can read a named activity's output.
fn completed_output_for(
    history: &[WorkflowEvent],
    activity_name: &str,
) -> Option<serde_json::Value> {
    let id = history.iter().find_map(|e| match e {
        WorkflowEvent::ActivityScheduled {
            activity_id, name, ..
        } if name == activity_name => Some(*activity_id),
        _ => None,
    })?;
    history.iter().find_map(|e| match e {
        WorkflowEvent::ActivityCompleted {
            activity_id,
            output,
        } if *activity_id == id => Some(output.clone()),
        _ => None,
    })
}

fn workflow_completed_output(history: &[WorkflowEvent]) -> Option<serde_json::Value> {
    history.iter().find_map(|e| match e {
        WorkflowEvent::WorkflowCompleted { output, .. } => Some(output.clone()),
        _ => None,
    })
}

/// AC4 + success metric: a module swap reaches the next attempt on a **live**
/// worker, with **zero restarts**, in well under 5 s.
///
/// The pinning test proves the two halves at the dispatch primitive. This test
/// proves them where the AC makes its claim: one worker process that keeps
/// running across the publish. The worker starts ONCE and shuts down ONCE. So
/// "0 worker restarts" is a property of the test structure, not an assertion
/// that could quietly become vacuous.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn hot_swap_reaches_the_next_attempt_on_a_live_worker_without_restart() {
    let (url, _c) = setup_db().await;
    let queue = "q-wasm-live-swap";
    let mut conn = connect(&url).await;
    scrub(&mut conn).await;

    // v1 is the active version before the worker starts.
    publish_wasm_module(&mut conn, "echo_wasm", &assemble(VERSION1_WAT))
        .await
        .expect("publish v1");

    let registry = build_wasm_registry(
        vec![wf_info("wf_run_wasm", wf_run_wasm)],
        vec![WasmActivitySpec {
            name: "echo_wasm",
            // Startup SEED must not clobber the already-active v1.
            bytes: assemble(VERSION1_WAT),
            caps: WasmCapabilities::default(),
            limits: WasmLimits::default(),
            retry: None,
            schedule_to_close: None,
        }],
        Arc::new(RecordingMetrics::default()),
    );
    let worker = build_worker("w-wasm-live-swap", queue, Arc::clone(&registry));
    let pool = build_pool(&url);

    // ONE worker, started once and never restarted for the whole test.
    let runner = Arc::clone(&worker);
    let pool_for_run = pool.clone();
    let handle = tokio::spawn(async move { runner.run(&pool_for_run).await });

    // First run observes v1.
    let first = seed_workflow(&mut conn, "wf_run_wasm", serde_json::json!(null), queue).await;
    wait_for_state(&url, first, "COMPLETED", Duration::from_secs(30)).await;
    assert_eq!(
        completed_output_for(&load_history(&url, first).await, "echo_wasm"),
        Some(serde_json::json!({"version": 1})),
        "the first run must observe the active v1 module"
    );

    // Hot swap while that same worker keeps polling.
    let swap_at = std::time::Instant::now();
    publish_wasm_module(&mut conn, "echo_wasm", &assemble(VERSION2_WAT))
        .await
        .expect("publish v2");

    // The NEXT attempt picks it up — no restart, no redeploy.
    let second = seed_workflow(&mut conn, "wf_run_wasm", serde_json::json!(null), queue).await;
    wait_for_state(&url, second, "COMPLETED", Duration::from_secs(30)).await;
    let propagation = swap_at.elapsed();

    worker.shutdown();
    handle.await.expect("worker joins cleanly");

    assert_eq!(
        completed_output_for(&load_history(&url, second).await, "echo_wasm"),
        Some(serde_json::json!({"version": 2})),
        "the next attempt after the swap must run v2 on the SAME worker process"
    );
    // Success metric: "a module swap propagates to the next attempt in < 5 s".
    // Measured from publish to the dependent run reaching COMPLETED, so it
    // includes claim + resolve + compile, not just the DB write.
    assert!(
        propagation < Duration::from_secs(5),
        "hot swap must reach the next attempt within 5s, took {propagation:?}"
    );
}

/// The **`AssemblyScript`** guest, compiled to wasm with `asc` and committed.
///
/// AC1 asks for a guest "compiled from at least one non-Rust language".
/// `echo.wat` does not satisfy that on its own. WebAssembly Text is the textual
/// encoding of the wasm binary format itself. `wat::parse_str` is an assembler,
/// not a compiler from a distinct source language. It exercises no real
/// toolchain codegen, allocator or memory layout. These bytes come from the
/// `AssemblyScript` compiler, so they do.
///
/// Committed rather than built in CI so the suite needs no npm toolchain and the
/// bytes are deterministic. Regenerate with the `asc` command in
/// `examples/wasm-guests/README.md`.
const ECHO_ASSEMBLYSCRIPT_WASM: &[u8] = include_bytes!("../../examples/wasm-guests/echo.wasm");

/// AC1 (non-Rust guest): a module compiled by the **`AssemblyScript`** toolchain
/// runs end-to-end through the standard dispatch path.
///
/// Deliberately exercises the whole seam, not just the runtime: startup
/// publish, task-queue claim, `resolve_wasm_dispatch`, sandboxed invoke and an
/// ordinary `ActivityCompleted`. So this proves polyglot reach, not merely that
/// wasmtime can run a foreign module.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn worker_runs_an_assemblyscript_compiled_guest_to_completion() {
    let (url, _c) = setup_db().await;
    let queue = "q-wasm-assemblyscript";
    let mut conn = connect(&url).await;
    scrub(&mut conn).await;
    let input = serde_json::json!({ "guest": "assemblyscript", "payload": [1, 2, 3] });
    let exec_id = seed_workflow(&mut conn, "wf_run_wasm", input.clone(), queue).await;

    // Check that the committed artifact is a wasm binary. A truncated or
    // mis-copied file then fails loudly here, not as an opaque "module invalid"
    // deep inside dispatch.
    assert_eq!(
        &ECHO_ASSEMBLYSCRIPT_WASM[..4],
        b"\0asm",
        "the committed AssemblyScript guest must be a wasm binary"
    );

    let registry = build_wasm_registry(
        vec![wf_info("wf_run_wasm", wf_run_wasm)],
        vec![WasmActivitySpec {
            name: "echo_wasm",
            bytes: ECHO_ASSEMBLYSCRIPT_WASM.to_vec(),
            // Deny-all: the AssemblyScript guest imports nothing.
            caps: WasmCapabilities::default(),
            limits: WasmLimits::default(),
            retry: None,
            schedule_to_close: None,
        }],
        Arc::new(RecordingMetrics::default()),
    );
    let worker = build_worker("w-wasm-as", queue, Arc::clone(&registry));
    let pool = build_pool(&url);
    run_to_state(
        &url,
        &pool,
        worker,
        exec_id,
        "COMPLETED",
        Duration::from_secs(30),
    )
    .await;

    let history = load_history(&url, exec_id).await;
    assert_eq!(
        completed_output_for(&history, "echo_wasm"),
        Some(input),
        "the AssemblyScript-compiled guest must echo its JSON input"
    );
    // Indistinguishable from a native activity in history (AC6).
    assert!(
        history
            .iter()
            .all(|e| !e.type_name().to_ascii_lowercase().contains("wasm")),
        "a WASM activity must record only ordinary activity events"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn runs_one_native_and_one_wasm_activity_to_completion() {
    let (url, _c) = setup_db().await;
    let queue = "q-native-and-wasm";
    let mut conn = connect(&url).await;
    // Isolate the module table under startup-SEED semantics (see the echo test).
    scrub(&mut conn).await;
    let input = serde_json::json!({ "n": 21 });
    let exec_id = seed_workflow(&mut conn, "wf_native_and_wasm", input.clone(), queue).await;

    // One native activity (real Rust handler) + one WASM activity (deny-all
    // caps, startup-published). Both bound to the same worker/queue.
    let registry = build_mixed_registry(
        vec![wf_info("wf_native_and_wasm", wf_native_and_wasm)],
        vec![native_act_info("native_double", native_double)],
        vec![WasmActivitySpec {
            name: "echo_wasm",
            bytes: assemble(ECHO_WAT),
            caps: WasmCapabilities::default(),
            limits: WasmLimits::default(),
            retry: None,
            schedule_to_close: None,
        }],
        Arc::new(RecordingMetrics::default()),
    );
    let worker = build_worker("w-native-and-wasm", queue, Arc::clone(&registry));
    let pool = build_pool(&url);
    run_to_state(
        &url,
        &pool,
        worker,
        exec_id,
        "COMPLETED",
        Duration::from_secs(30),
    )
    .await;

    let history = load_history(&url, exec_id).await;

    // BOTH activities produced the correct output.
    assert_eq!(
        completed_output_for(&history, "native_double"),
        Some(serde_json::json!({ "doubled": 42 })),
        "the native activity must double n=21 to 42"
    );
    assert_eq!(
        completed_output_for(&history, "echo_wasm"),
        Some(input.clone()),
        "the WASM activity must echo its input"
    );
    // The workflow's terminal output combines both — proving both ran to
    // completion through the standard dispatch path.
    assert_eq!(
        workflow_completed_output(&history),
        Some(serde_json::json!({
            "native": { "doubled": 42 },
            "wasm": input,
        })),
        "the workflow output combines the native and WASM results"
    );

    // AC6: the WASM activity is INDISTINGUISHABLE from the native one in
    // history. Exactly two ordinary `ActivityScheduled` and two
    // `ActivityCompleted`, and NO wasm-specific event variant of any kind.
    let types: Vec<&str> = history.iter().map(WorkflowEvent::type_name).collect();
    assert_eq!(
        types.iter().filter(|t| **t == "ActivityScheduled").count(),
        2,
        "exactly two ActivityScheduled (one native, one WASM): {types:?}"
    );
    assert_eq!(
        types.iter().filter(|t| **t == "ActivityCompleted").count(),
        2,
        "exactly two ActivityCompleted (one native, one WASM): {types:?}"
    );
    assert!(
        !types.iter().any(|t| t.to_lowercase().contains("wasm")),
        "no wasm-specific event variant may appear in history: {types:?}"
    );
}

// ═══════════════════════════════════════════════════════════════════════════
// Dispatch-overhead measurement (Success Metric: "< 10 ms p99 vs native").
//
// #[ignore]d — a percentile-timing microbenchmark is inherently flaky under CI
// scheduling and is NOT a gate. Run explicitly with:
//   cargo test -p autumn-harvest --features wasm-activities --test integration \
//     -- --ignored dispatch_overhead --nocapture
//
// Measures the PER-INVOCATION overhead of a trivial cached WASM echo against a
// native Rust closure baseline. That is instantiate + call. The module is
// compiled and cached ONCE up front, so compilation is excluded. This uses the
// pure invocation primitive (`invoke_wasm_activity`), not the worker
// round-trip. So the number isolates WASM instantiation cost from task-queue
// and DB latency, which native and WASM activities share equally.
// ═══════════════════════════════════════════════════════════════════════════

#[test]
#[ignore = "percentile microbenchmark; run with --ignored --nocapture, not a CI gate"]
fn dispatch_overhead_wasm_echo_vs_native() {
    use std::time::Instant;

    const N: usize = 500;
    const WARMUP: usize = 50;

    let store = WasmModuleStore::new();
    let bytes = echo_bytes();
    let hash = WasmModuleStore::compute_hash(&bytes);
    // Compile + cache ONCE up front so the measured loop excludes compilation.
    let module = store.get_or_compile(&hash, &bytes).expect("compile echo");
    let caps = WasmCapabilities::default();
    let limits = WasmLimits::default();
    let input = serde_json::json!({ "hello": "world", "n": 42 });

    // Native baseline: a trivial echo closure returning the same JSON.
    let native = |v: &serde_json::Value| -> serde_json::Value { v.clone() };

    // Nearest-rank percentile via integer math (no float casts): for a sorted
    // slice of length L, idx = round(p * (L-1) / 100).
    let pct = |sorted: &[Duration], p: usize| -> Duration {
        if sorted.is_empty() {
            return Duration::ZERO;
        }
        let idx = (p * (sorted.len() - 1) + 50) / 100;
        sorted[idx.min(sorted.len() - 1)]
    };

    // Warm up both paths (JIT/page faults/allocator).
    for _ in 0..WARMUP {
        let _ = invoke_wasm_activity(&store, &module, &input, &caps, &limits, None).unwrap();
        std::hint::black_box(native(&input));
    }

    let mut wasm_samples = Vec::with_capacity(N);
    let mut native_samples = Vec::with_capacity(N);
    for _ in 0..N {
        let t0 = Instant::now();
        let out = invoke_wasm_activity(&store, &module, &input, &caps, &limits, None).unwrap();
        wasm_samples.push(t0.elapsed());
        assert_eq!(out, input);

        let t1 = Instant::now();
        std::hint::black_box(native(&input));
        native_samples.push(t1.elapsed());
    }

    wasm_samples.sort_unstable();
    native_samples.sort_unstable();

    let w50 = pct(&wasm_samples, 50);
    let w99 = pct(&wasm_samples, 99);
    let n50 = pct(&native_samples, 50);
    let n99 = pct(&native_samples, 99);
    let d50 = w50.saturating_sub(n50);
    let d99 = w99.saturating_sub(n99);

    println!("\n=== WASM cached-echo dispatch overhead (N={N}) ===");
    println!("  wasm   p50={w50:?}  p99={w99:?}");
    println!("  native p50={n50:?}  p99={n99:?}");
    println!("  overhead (wasm - native)  p50={d50:?}  p99={d99:?}");
    println!("  success-metric target: p99 overhead < 10ms");

    // ASSERT the success metric, do not only report it (issue #965). A printed
    // "MET"/"NOT MET" cannot fail on the one number this test exists to
    // establish. A regression that doubled dispatch cost would still run green.
    // It stays `#[ignore]`d, because a percentile microbenchmark is not a
    // per-PR gate. When it IS run, it enforces.
    assert!(
        d99 < Duration::from_millis(10),
        "WASM dispatch overhead must stay under the 10ms p99 success metric, but measured \
         p99={d99:?} (wasm p99={w99:?}, native p99={n99:?}). The dominant cost is per-invocation \
         instantiation; the mitigation on file is instance pooling."
    );
}

// ── publisher signatures (issue #1838) ──────────────────────────────────────

fn publisher() -> autumn_harvest::wasm_signing::SigningKey {
    autumn_harvest::wasm_signing::SigningKey::from_bytes(&[5; 32])
}

fn trust_policy() -> WasmTrustPolicy {
    WasmTrustPolicy::from_public_keys(&[publisher().verifying_key().to_bytes()]).expect("valid key")
}

fn trusting_store() -> Arc<WasmModuleStore> {
    let store = Arc::new(WasmModuleStore::new());
    store.set_trust_policy(Some(trust_policy()));
    store
}

async fn dispatch_echo(conn: &mut AsyncPgConnection, store: &Arc<WasmModuleStore>) -> WasmDispatch {
    let binding = WasmBinding {
        capabilities: WasmCapabilities::default(),
        limits: WasmLimits::default(),
    };
    resolve_wasm_dispatch(
        conn,
        store,
        &binding,
        "echo",
        Some(Duration::from_secs(5)),
        None,
        std::time::Instant::now(),
    )
    .await
}

fn assert_refused(dispatch: WasmDispatch) {
    match dispatch {
        WasmDispatch::Fail(payload) => assert!(
            payload.contains(ERROR_TYPE_WASM_MODULE_INVALID) && payload.contains("signature"),
            "expected a non-retryable signature refusal, got: {payload}"
        ),
        WasmDispatch::Invoke(_) => panic!("an untrusted module must not run"),
    }
}

async fn stored_signature(conn: &mut AsyncPgConnection, name: &str) -> Option<String> {
    use autumn_harvest::schema::harvest_wasm_modules::dsl as m;
    m::harvest_wasm_modules
        .filter(m::activity_name.eq(name))
        .filter(m::active.eq(true))
        .select(m::signature)
        .first::<Option<String>>(conn)
        .await
        .expect("active row")
}

#[tokio::test]
async fn a_signed_publish_stores_the_signature_and_runs() {
    let (pool, _c) = conn_and_pool().await;
    let mut conn = pool.get().await.expect("conn");
    scrub(&mut conn).await;

    let signature = sign_wasm_module(&publisher(), "echo", &echo_bytes());
    let policy = trust_policy();
    publish_signed_wasm_module(
        &mut conn,
        "echo",
        &echo_bytes(),
        Some(&signature),
        Some(&policy),
    )
    .await
    .expect("signed publish");
    assert_eq!(stored_signature(&mut conn, "echo").await, Some(signature));

    let store = trusting_store();
    match dispatch_echo(&mut conn, &store).await {
        WasmDispatch::Invoke(prepared) => {
            let input = serde_json::json!({"signed": true});
            assert_eq!(prepared.invoke(&input).expect("runs"), input);
        }
        WasmDispatch::Fail(payload) => panic!("a signed module must run, got: {payload}"),
    }
}

#[tokio::test]
async fn a_signed_publish_refuses_a_bad_signature_before_any_write() {
    let (pool, _c) = conn_and_pool().await;
    let mut conn = pool.get().await.expect("conn");
    scrub(&mut conn).await;

    let wrong = sign_wasm_module(&publisher(), "other", &echo_bytes());
    let malformed = "zz".repeat(64);
    let policy = trust_policy();
    for signature in [None, Some(wrong.as_str()), Some(malformed.as_str())] {
        let result =
            publish_signed_wasm_module(&mut conn, "echo", &echo_bytes(), signature, Some(&policy))
                .await;
        assert!(
            matches!(
                &result,
                Err(autumn_harvest::HarvestError::Config(message)) if message.contains("refused")
            ),
            "{signature:?} must be refused, got {result:?}"
        );
    }
    assert_eq!(list_wasm_modules(&mut conn).await.expect("list").len(), 0);

    // A refused republish leaves the signed, active row as it was.
    let good = sign_wasm_module(&publisher(), "echo", &echo_bytes());
    publish_signed_wasm_module(&mut conn, "echo", &echo_bytes(), Some(&good), Some(&policy))
        .await
        .expect("signed publish");
    let refused = publish_signed_wasm_module(
        &mut conn,
        "echo",
        &echo_bytes(),
        Some(&wrong),
        Some(&policy),
    )
    .await;
    assert!(refused.is_err());
    assert_eq!(stored_signature(&mut conn, "echo").await, Some(good));
}

#[tokio::test]
async fn dispatch_refuses_an_unsigned_module_under_a_trust_policy() {
    let (pool, _c) = conn_and_pool().await;
    let mut conn = pool.get().await.expect("conn");
    scrub(&mut conn).await;

    // A plain publish, or a direct SQL write, stores no signature.
    publish_wasm_module(&mut conn, "echo", &echo_bytes())
        .await
        .expect("publish");
    assert_refused(dispatch_echo(&mut conn, &trusting_store()).await);
}

#[tokio::test]
async fn dispatch_refuses_a_signature_made_for_another_activity() {
    let (pool, _c) = conn_and_pool().await;
    let mut conn = pool.get().await.expect("conn");
    scrub(&mut conn).await;

    publish_wasm_module(&mut conn, "echo", &echo_bytes())
        .await
        .expect("publish");
    let moved = sign_wasm_module(&publisher(), "other", &echo_bytes());
    diesel::sql_query(
        "UPDATE harvest_wasm_modules SET signature = $1 WHERE activity_name = 'echo'",
    )
    .bind::<diesel::sql_types::Text, _>(&moved)
    .execute(&mut conn)
    .await
    .expect("plant a signature");
    assert_refused(dispatch_echo(&mut conn, &trusting_store()).await);
}

#[tokio::test]
async fn dispatch_refuses_a_cached_module_once_its_signature_is_gone() {
    let (pool, _c) = conn_and_pool().await;
    let mut conn = pool.get().await.expect("conn");
    scrub(&mut conn).await;

    let signature = sign_wasm_module(&publisher(), "echo", &echo_bytes());
    publish_signed_wasm_module(&mut conn, "echo", &echo_bytes(), Some(&signature), None)
        .await
        .expect("publish");
    let store = trusting_store();
    match dispatch_echo(&mut conn, &store).await {
        WasmDispatch::Invoke(prepared) => {
            prepared.invoke(&serde_json::json!(1)).expect("runs");
        }
        WasmDispatch::Fail(payload) => panic!("expected invoke, got: {payload}"),
    }
    // The compiled module is now cached. The check must still run.
    diesel::sql_query(
        "UPDATE harvest_wasm_modules SET signature = NULL WHERE activity_name = 'echo'",
    )
    .execute(&mut conn)
    .await
    .expect("strip");
    assert_refused(dispatch_echo(&mut conn, &store).await);
}

#[tokio::test]
async fn a_seeded_registration_keeps_its_signature() {
    let (pool, _c) = conn_and_pool().await;
    let mut conn = pool.get().await.expect("conn");
    scrub(&mut conn).await;

    let signature = sign_wasm_module(&publisher(), "echo", &echo_bytes());
    let regs = vec![("echo".to_string(), echo_bytes(), Some(signature.clone()))];
    seed_registered_wasm_modules(&mut conn, &regs, None)
        .await
        .expect("seed");
    assert_eq!(stored_signature(&mut conn, "echo").await, Some(signature));
    assert!(matches!(
        dispatch_echo(&mut conn, &trusting_store()).await,
        WasmDispatch::Invoke(_)
    ));
}

#[tokio::test]
async fn an_unsigned_republish_keeps_the_stored_signature() {
    let (pool, _c) = conn_and_pool().await;
    let mut conn = pool.get().await.expect("conn");
    scrub(&mut conn).await;

    let signature = sign_wasm_module(&publisher(), "echo", &echo_bytes());
    publish_signed_wasm_module(&mut conn, "echo", &echo_bytes(), Some(&signature), None)
        .await
        .expect("signed publish");
    publish_wasm_module(&mut conn, "echo", &echo_bytes())
        .await
        .expect("identical republish");
    assert_eq!(stored_signature(&mut conn, "echo").await, Some(signature));
}

#[tokio::test]
async fn without_a_trust_policy_an_unsigned_module_still_runs() {
    let (pool, _c) = conn_and_pool().await;
    let mut conn = pool.get().await.expect("conn");
    scrub(&mut conn).await;

    publish_wasm_module(&mut conn, "echo", &echo_bytes())
        .await
        .expect("publish");
    assert!(matches!(
        dispatch_echo(&mut conn, &Arc::new(WasmModuleStore::new())).await,
        WasmDispatch::Invoke(_)
    ));
}

#[tokio::test]
async fn an_unverified_signature_never_replaces_a_stored_one() {
    let (pool, _c) = conn_and_pool().await;
    let mut conn = pool.get().await.expect("conn");
    scrub(&mut conn).await;

    let good = sign_wasm_module(&publisher(), "echo", &echo_bytes());
    publish_signed_wasm_module(&mut conn, "echo", &echo_bytes(), Some(&good), None)
        .await
        .expect("signed publish");
    publish_signed_wasm_module(&mut conn, "echo", &echo_bytes(), Some("garbage"), None)
        .await
        .expect("an unverified republish succeeds");
    assert_eq!(
        stored_signature(&mut conn, "echo").await,
        Some(good.clone())
    );

    let regs = vec![(
        "echo".to_string(),
        echo_bytes(),
        Some("garbage".to_string()),
    )];
    seed_registered_wasm_modules(&mut conn, &regs, None)
        .await
        .expect("seed");
    assert_eq!(stored_signature(&mut conn, "echo").await, Some(good));
}

#[tokio::test]
async fn a_signed_seed_fills_an_unsigned_row() {
    let (pool, _c) = conn_and_pool().await;
    let mut conn = pool.get().await.expect("conn");
    scrub(&mut conn).await;

    seed_registered_wasm_modules(&mut conn, &[("echo".to_string(), echo_bytes(), None)], None)
        .await
        .expect("unsigned seed");
    assert_eq!(stored_signature(&mut conn, "echo").await, None);

    let signature = sign_wasm_module(&publisher(), "echo", &echo_bytes());
    let regs = vec![("echo".to_string(), echo_bytes(), Some(signature.clone()))];
    seed_registered_wasm_modules(&mut conn, &regs, None)
        .await
        .expect("signed seed");
    assert_eq!(stored_signature(&mut conn, "echo").await, Some(signature));
}

#[tokio::test]
async fn a_seed_after_a_key_rotation_stores_the_new_signature() {
    let (pool, _c) = conn_and_pool().await;
    let mut conn = pool.get().await.expect("conn");
    scrub(&mut conn).await;

    let old_signature = sign_wasm_module(&publisher(), "echo", &echo_bytes());
    let old_regs = vec![("echo".to_string(), echo_bytes(), Some(old_signature))];
    seed_registered_wasm_modules(&mut conn, &old_regs, Some(&trust_policy()))
        .await
        .expect("seed under the old key");

    // The operator replaces the old key with a new one and re-signs.
    let new_key = autumn_harvest::wasm_signing::SigningKey::from_bytes(&[6; 32]);
    let new_policy =
        WasmTrustPolicy::from_public_keys(&[new_key.verifying_key().to_bytes()]).expect("key");
    let new_signature = sign_wasm_module(&new_key, "echo", &echo_bytes());
    let new_regs = vec![(
        "echo".to_string(),
        echo_bytes(),
        Some(new_signature.clone()),
    )];
    seed_registered_wasm_modules(&mut conn, &new_regs, Some(&new_policy))
        .await
        .expect("seed under the new key");
    assert_eq!(
        stored_signature(&mut conn, "echo").await,
        Some(new_signature)
    );

    let store = Arc::new(WasmModuleStore::new());
    store.set_trust_policy(Some(new_policy));
    assert!(matches!(
        dispatch_echo(&mut conn, &store).await,
        WasmDispatch::Invoke(_)
    ));
}

// ── ML-DSA-87 publisher signatures (issue #2867) ────────────────────────────

fn ml_publisher() -> autumn_harvest::wasm_signing::MlDsaSigningKey {
    autumn_harvest::wasm_signing::MlDsaSigningKey::from_seed(&[5; 32]).expect("valid seed")
}

fn pq_policy(requirement: SignatureRequirement) -> WasmTrustPolicy {
    WasmTrustPolicy::from_config(&WasmTrustConfig {
        ed25519_keys: vec![publisher().verifying_key().to_bytes()],
        ml_dsa_keys: vec![ml_publisher().public_key_bytes()],
        requirement,
    })
    .expect("valid config")
}

#[tokio::test]
async fn an_ml_dsa_signed_module_publishes_and_runs_under_an_ml_dsa_policy() {
    let (pool, _c) = conn_and_pool().await;
    let mut conn = pool.get().await.expect("conn");
    scrub(&mut conn).await;

    let signature = sign_wasm_module_ml_dsa(&ml_publisher(), "echo", &echo_bytes()).expect("sign");
    let policy = pq_policy(SignatureRequirement::MlDsa);
    publish_signed_wasm_module(
        &mut conn,
        "echo",
        &echo_bytes(),
        Some(&signature),
        Some(&policy),
    )
    .await
    .expect("an ML-DSA signed publish");
    assert_eq!(stored_signature(&mut conn, "echo").await, Some(signature));

    let store = Arc::new(WasmModuleStore::new());
    store.set_trust_policy(Some(policy));
    match dispatch_echo(&mut conn, &store).await {
        WasmDispatch::Invoke(prepared) => {
            let input = serde_json::json!({"ml_dsa": true});
            assert_eq!(prepared.invoke(&input).expect("runs"), input);
        }
        WasmDispatch::Fail(payload) => panic!("an ML-DSA signed module must run, got: {payload}"),
    }
}

#[tokio::test]
async fn an_ml_dsa_policy_refuses_an_ed25519_only_module() {
    let (pool, _c) = conn_and_pool().await;
    let mut conn = pool.get().await.expect("conn");
    scrub(&mut conn).await;

    let signature = sign_wasm_module(&publisher(), "echo", &echo_bytes());
    let strict = pq_policy(SignatureRequirement::MlDsa);
    let refused = publish_signed_wasm_module(
        &mut conn,
        "echo",
        &echo_bytes(),
        Some(&signature),
        Some(&strict),
    )
    .await;
    assert!(
        matches!(
            &refused,
            Err(autumn_harvest::HarvestError::Config(message)) if message.contains("requires ml-dsa")
        ),
        "got {refused:?}"
    );
    assert_eq!(list_wasm_modules(&mut conn).await.expect("list").len(), 0);

    // A module stored under the default policy stops running once the
    // worker requires ML-DSA.
    publish_signed_wasm_module(
        &mut conn,
        "echo",
        &echo_bytes(),
        Some(&signature),
        Some(&pq_policy(SignatureRequirement::Any)),
    )
    .await
    .expect("the default policy accepts Ed25519");
    let store = Arc::new(WasmModuleStore::new());
    store.set_trust_policy(Some(strict));
    assert_refused(dispatch_echo(&mut conn, &store).await);
}

#[tokio::test]
async fn a_seed_rotates_an_ed25519_module_to_a_composite_signature() {
    let (pool, _c) = conn_and_pool().await;
    let mut conn = pool.get().await.expect("conn");
    scrub(&mut conn).await;

    let old_signature = sign_wasm_module(&publisher(), "echo", &echo_bytes());
    let old_regs = vec![("echo".to_string(), echo_bytes(), Some(old_signature))];
    seed_registered_wasm_modules(&mut conn, &old_regs, Some(&trust_policy()))
        .await
        .expect("seed under Ed25519");

    // The operator adds an ML-DSA key, re-signs with both keys, then
    // requires the composite scheme.
    let composite = pq_policy(SignatureRequirement::Composite);
    let new_signature =
        sign_wasm_module_composite(&publisher(), &ml_publisher(), "echo", &echo_bytes())
            .expect("sign");
    let new_regs = vec![(
        "echo".to_string(),
        echo_bytes(),
        Some(new_signature.clone()),
    )];
    seed_registered_wasm_modules(&mut conn, &new_regs, Some(&composite))
        .await
        .expect("seed under the composite requirement");
    assert_eq!(
        stored_signature(&mut conn, "echo").await,
        Some(new_signature)
    );

    let store = Arc::new(WasmModuleStore::new());
    store.set_trust_policy(Some(composite));
    assert!(matches!(
        dispatch_echo(&mut conn, &store).await,
        WasmDispatch::Invoke(_)
    ));
}
