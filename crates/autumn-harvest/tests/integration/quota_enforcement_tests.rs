//! Per-tenant resource quota admission tests — issue #946.
//!
//! # AC coverage map
//!
//! - **AC1** (dot-path key resolver reuse, no second resolver) — every test
//!   below resolves its tenant key via a plain `"tenant_id"` expression. It
//!   goes through the SAME [`autumn_harvest::quota::resolve_quota_key`] that
//!   the admission path calls. That function is a one-line delegate to
//!   [`autumn_harvest::concurrency::resolve_concurrency_key`]. No test
//!   constructs a key any other way.
//! - **AC2** (≥3 independent optional caps) —
//!   [`active_executions_cap_admits_exactly_n_then_rejects_the_next`] (money
//!   test), [`history_bytes_cap_rejects_once_exceeded`],
//!   [`dead_letters_cap_rejects_once_reached`] and
//!   [`policy_with_no_caps_declared_is_a_noop`] each exercise ONE resource in
//!   isolation. Each policy declares only that resource's `with_max_*`. So
//!   the three caps are independent, not a single combined budget.
//! - **AC3** (enforcement at admission, before `WorkflowStarted`, on every
//!   registry-aware start path) — the direct-admission tests below drive the
//!   real [`start_or_load_workflow_execution`] entry point. The
//!   `continue_as_new_*` tests drive a genuine worker end to end. They prove
//!   that the SAME `quota_key` resolution that governs a fresh start also
//!   governs the successor row of an in-flight continuation. Issue #946
//!   Task 7 tracks the coverage of batch-start, schedule tick/backfill and
//!   debounce/throttle scanner fires. Each of those paths funnels through the
//!   `start_or_load_workflow_execution_collect` choke point that this file
//!   exercises directly. So enforcement there is structural, not
//!   per-call-site.
//! - **AC4** (typed error, never silent, never a `500`) — every rejection
//!   test destructures the exact
//!   [`autumn_harvest::error::HarvestError::QuotaExceeded`] shape
//!   (`workflow_name`/`key`/`resource`/`limit`/`current`).
//!   [`rejected_start_creates_no_execution_or_task_row`] proves that the
//!   rejection rolls back atomically. No phantom execution or task row
//!   survives a rejected attempt.
//! - **AC7** ("cheap by construction… never a full-table scan per
//!   admission") — exercised transitively. Every admission attempt here
//!   drives the real, single-round-trip `QUOTA_USAGE_SQL` query. The unit
//!   tests in `quota.rs` assert the query shape itself.
//! - **AC8** (shard-local scope) — out of scope for a single-shard suite;
//!   documented in `docs/sharding.md`.
//! - **AC9** (no-policy workflow byte-for-byte unchanged, zero default
//!   overhead) — [`no_policy_workflow_is_unaffected`].
//!
//! Issue #946 splits its own scope, so this file deliberately does **not**
//! cover two groups. Task 6 (plugin layer) covers the HTTP `429` mapping,
//! the `harvest.quota.rejected` metric and `GET /admin/quotas`. Task 7
//! covers the literal 10,000-start success-metric load test. It also covers
//! the path-by-path coverage sweep of batch, schedule, debounce and throttle.

#![cfg(feature = "db")]
#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::too_many_lines,
    clippy::missing_panics_doc,
    clippy::missing_errors_doc,
    // Diesel `#[derive(QueryableByName)] struct XxxRow { .. }` helpers are
    // conventionally defined right where they are used, mid-function. Every
    // integration-test file in this repo that reads a raw column via
    // `sql_query` does so (see e.g. `child_policy_tests.rs`, `pause_tests.rs`).
    clippy::items_after_statements
)]

use autumn_harvest::schema::harvest_workflow_executions_ext;
use autumn_harvest::table_split::SetExt;
use jiff_diesel::ToDiesel;
use std::collections::HashMap;
use std::pin::Pin;
use std::sync::{Arc, LazyLock};

use autumn_harvest::completion_trigger::{
    GLOBAL_WORKFLOW_METADATA, WorkflowMetadata, enforce_completion_triggers_outbox,
};
use autumn_harvest::debounce::DebounceStartOptions;
use autumn_harvest::dlq::{NewDeadLetterEntry, dead_letter};
use autumn_harvest::error::{HarvestError, HarvestResult, PayloadKind};
use autumn_harvest::event::WorkflowEvent;
use autumn_harvest::event_batch::{AdmitBatchParams, admit_batched_start};
use autumn_harvest::execution::{StartWorkflowParams, start_or_load_workflow_execution};
use autumn_harvest::info::{ActivityHandlerFn, ActivityInfo, WorkflowHandlerFn};
use autumn_harvest::models::{
    CompletionTriggerOutboxDb, NewCompletionTriggerOutboxDb, WorkflowExecution,
};
use autumn_harvest::queue;
use autumn_harvest::quota::{MAX_QUOTA_KEY_BYTES, QuotaPolicy, QuotaResource};
use autumn_harvest::schema::{harvest_completion_trigger_outbox, harvest_workflow_executions};
use autumn_harvest::shard::{ShardRouter, ShardedDbPool, install_global_router};
use autumn_harvest::telemetry::NoOpMetrics;
use autumn_harvest::types::{
    ExecutionId, ParentClosePolicy, Priority, ShardId, StartSource, WorkflowIdConflictPolicy,
    WorkflowIdReusePolicy,
};
use autumn_harvest::worker::{HandlerRegistry, Worker};
use autumn_harvest::{ActivityContext, WorkflowContext, WorkflowInfo};
use diesel::prelude::*;
use diesel_async::{AsyncConnection, AsyncPgConnection, RunQueryDsl};
use uuid::Uuid;

use crate::integration_e2e::{
    build_runtime_worker, build_test_pool, load_history_from_url, runtime_config,
    setup_test_database_url_or_env, spawn_test_worker, wait_for_execution_state,
    wait_for_execution_state_with_timeout,
};

// ---------------------------------------------------------------------------
// Shared harness
// ---------------------------------------------------------------------------

pub async fn connect(url: &str) -> AsyncPgConnection {
    AsyncPgConnection::establish(url)
        .await
        .expect("connect to test database")
}

/// A unique workflow-type name per test — the registry and
/// [`GLOBAL_WORKFLOW_METADATA`] are process-global, so every test needs its
/// own namespace to avoid cross-test interference.
pub fn leaked(prefix: &str) -> &'static str {
    Box::leak(format!("{prefix}_{}", Uuid::new_v4().simple()).into_boxed_str())
}

pub fn wf_meta(quota: QuotaPolicy) -> WorkflowMetadata {
    WorkflowMetadata {
        concurrency: None,
        max_input_bytes: None,
        owner: None,
        runbook_url: None,
        severity: None,
        input_schema: None,
        execution_timeout: None,
        chain_execution_timeout: None,
        sla: None,
        retry_policy: None,
        quota: Some(quota),
    }
}

/// Serializes access to the process-global [`GLOBAL_WORKFLOW_METADATA`]
/// mirror across this file's tests. CI runs `linux` integration suites with
/// `--test-threads=1` (see `.github/ci/integration-suites.txt`), so this is
/// primarily a local-`cargo test`-without-that-flag safeguard, mirroring the
/// `TEST_SERIAL` convention already used by `completion_callback_tests.rs`.
///
/// Every test takes it for its whole body through [`serial`], not only while
/// a [`MetadataGuard`] is alive. Building a `HandlerRegistry` rebuilds the
/// global from that registry's own `WorkflowInfo`s. Many tests here build one
/// with no guard, and several drop their guard before they build a worker. A
/// lock scoped to the guard left both cases unserialized. Under parallel
/// `cargo test`, a concurrent test then erased another test's quota policy.
/// The victim then admitted past its cap or resolved no quota key.
static TEST_SERIAL: LazyLock<tokio::sync::Mutex<()>> =
    LazyLock::new(|| tokio::sync::Mutex::new(()));

/// Take [`TEST_SERIAL`] for the rest of the calling test. Call it first.
pub async fn serial() -> tokio::sync::MutexGuard<'static, ()> {
    TEST_SERIAL.lock().await
}

/// RAII installer for [`GLOBAL_WORKFLOW_METADATA`].
///
/// It installs the given map and restores the previous one on drop. Unlike a
/// bare manual take/restore pair, it also restores on a mid-test panic.
///
/// It does not lock [`TEST_SERIAL`] itself. The calling test already holds
/// that lock through [`serial`], and a `tokio` mutex is not re-entrant.
pub struct MetadataGuard {
    previous: Option<HashMap<String, WorkflowMetadata>>,
}

impl MetadataGuard {
    pub fn install(map: HashMap<String, WorkflowMetadata>) -> Self {
        let previous = {
            let mut lock = GLOBAL_WORKFLOW_METADATA.write().expect("metadata lock");
            lock.take()
        };
        {
            let mut lock = GLOBAL_WORKFLOW_METADATA.write().expect("metadata lock");
            *lock = Some(map);
        }
        Self { previous }
    }

    /// Convenience for the common single-workflow-type case.
    pub fn install_one(workflow_name: &'static str, quota: QuotaPolicy) -> Self {
        let mut map = HashMap::new();
        map.insert(workflow_name.to_string(), wf_meta(quota));
        Self::install(map)
    }
}

impl Drop for MetadataGuard {
    fn drop(&mut self) {
        if let Ok(mut lock) = GLOBAL_WORKFLOW_METADATA.write() {
            *lock = self.previous.take();
        }
    }
}

/// Build a [`StartWorkflowParams`] with every non-essential field at its
/// production default.
///
/// It mirrors the `start_root` literal of `cross_type_continue_as_new_tests.rs`
/// exactly. So this stays a faithful production shape, not a hand-trimmed one.
pub fn params<'a>(
    workflow_name: &'a str,
    workflow_id: &'a str,
    exec_id: ExecutionId,
    input: serde_json::Value,
) -> StartWorkflowParams<'a> {
    StartWorkflowParams {
        workflow_name,
        workflow_id,
        exec_id,
        input: input.into(),
        parent_id: None,
        queue_name: "default",
        execution_timeout: None,
        memo: None,
        search_attrs: None,
        reuse_policy: WorkflowIdReusePolicy::AllowDuplicate,
        conflict_policy: WorkflowIdConflictPolicy::Unspecified,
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
        start_source: StartSource::Api,
        start_source_ref: None,
        started_by: None,
        fairness_key: None,
        tenant: None,
    }
}

/// Attempt a start through the real production entry point.
///
/// Returns the pre-generated candidate `exec_id` with the outcome. So a
/// REJECTED attempt can still be checked for "no row exists under this id".
/// The `Err` variant itself carries no `exec_id`.
pub async fn try_start(
    conn: &mut AsyncPgConnection,
    workflow_name: &str,
    workflow_id: &str,
    input: serde_json::Value,
) -> (
    ExecutionId,
    HarvestResult<autumn_harvest::execution::StartedWorkflowExecution>,
) {
    let exec_id = ExecutionId::new();
    let outcome = start_or_load_workflow_execution(
        conn,
        params(workflow_name, workflow_id, exec_id, input),
        None,
    )
    .await;
    (exec_id, outcome)
}

/// A fresh, uniquely-`workflow_id`'d start that must succeed — the common
/// case in every test below.
pub async fn start_ok(
    conn: &mut AsyncPgConnection,
    workflow_name: &str,
    input: serde_json::Value,
) -> ExecutionId {
    let workflow_id = format!("wid-{}", Uuid::new_v4().simple());
    let (exec_id, outcome) = try_start(conn, workflow_name, &workflow_id, input).await;
    outcome.unwrap_or_else(|e| panic!("expected a successful start, got {e:?}"));
    exec_id
}

pub async fn count_rows(conn: &mut AsyncPgConnection, sql: &str, binds: &[&str]) -> i64 {
    #[derive(diesel::QueryableByName)]
    struct Count {
        #[diesel(sql_type = diesel::sql_types::BigInt)]
        n: i64,
    }
    let mut query = diesel::sql_query(sql).into_boxed();
    for b in binds {
        query = query.bind::<diesel::sql_types::Text, _>((*b).to_string());
    }
    let row: Count = query.get_result(conn).await.expect("count rows");
    row.n
}

#[derive(diesel::QueryableByName)]
struct TaskQueueStateRow {
    #[diesel(sql_type = diesel::sql_types::Text)]
    state: String,
    #[diesel(sql_type = diesel::sql_types::Timestamptz)]
    #[diesel(deserialize_as = autumn_harvest::time::sql::SqlTimestamp)]
    scheduled_at: jiff::Timestamp,
}

async fn task_queue_state(conn: &mut AsyncPgConnection, exec_id: ExecutionId) -> TaskQueueStateRow {
    diesel::sql_query(
        "SELECT state, scheduled_at FROM harvest_task_queue WHERE workflow_exec_id = $1",
    )
    .bind::<diesel::sql_types::Uuid, _>(exec_id.as_uuid())
    .get_result(conn)
    .await
    .expect("parent task row must exist")
}

/// Wait for the parent's task row to complete at least one `QuotaExceeded`
/// retry cycle after `since`. Return that new `scheduled_at` (issue #1227,
/// Findings 1 & 2). `since` is its `scheduled_at` at or before the
/// cycle started. The read happens while the row is `PENDING`, that is,
/// between cycles and not mid-claim.
///
/// A `QuotaExceeded` catch that re-implements `park_workflow_task` + an
/// unconditional `wake_workflow_task` never touches this column. A retry
/// cycle then leaves it unchanged from `since`, or advances it only to
/// approximately now. The row is immediately reclaimable, which makes a
/// zero-delay retry loop. Routing through `recover_from_child_quota_exceeded` instead
/// calls `queue::requeue_for_retry`, which stamps `scheduled_at = now() +
/// backoff` (`QUOTA_RETRY_BACKOFF_MIN..MAX`, 500ms-3s) every single cycle it
/// re-hits the same still-exhausted quota. So once a cycle has actually run,
/// its resulting `scheduled_at` must be in the future -- the hot-spin bug's
/// exact opposite.
///
/// Requiring `scheduled_at != since`, not just the next `PENDING` sample,
/// rules out trivially observing the row's PRE-worker value. The test's own
/// poll can run before the worker's first claim. Without this check, that
/// poll would flakily read a stale, never-retried timestamp instead of one
/// that an actual retry cycle produced. Sampling only while `PENDING` additionally
/// avoids a read landing mid-cycle, between a backoff elapsing and the retry's
/// own `QuotaExceeded` catch re-stamping a fresh one.
///
/// Returns `(scheduled_at, observed_now)`. The function captures
/// `observed_now` immediately after the qualifying read, in the same call.
/// So nothing that happens between this function returning and the caller's
/// own `Timestamp::now()` call stretches the caller's "is this in the future"
/// comparison. That gap is immaterial given the backoff's 500ms floor, but
/// closing it costs nothing.
async fn task_scheduled_at_after_a_retry_cycle(
    conn: &mut AsyncPgConnection,
    exec_id: ExecutionId,
    since: jiff::Timestamp,
) -> (jiff::Timestamp, jiff::Timestamp) {
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(10);
    loop {
        let row = task_queue_state(conn, exec_id).await;
        if row.state == "PENDING" && row.scheduled_at != since {
            return (row.scheduled_at, jiff::Timestamp::now());
        }
        assert!(
            std::time::Instant::now() < deadline,
            "parent task row never completed a retry cycle (scheduled_at \
             never moved off its pre-worker value {since:?})"
        );
        tokio::time::sleep(std::time::Duration::from_millis(10)).await;
    }
}

pub async fn active_count(
    conn: &mut AsyncPgConnection,
    workflow_name: &str,
    quota_key: &str,
) -> i64 {
    count_rows(
        conn,
        "SELECT COUNT(*)::BIGINT AS n FROM harvest_workflow_executions \
         WHERE workflow_name = $1 AND quota_key = $2 AND state IN ('RUNNING', 'PAUSED')",
        &[workflow_name, quota_key],
    )
    .await
}

/// Read the persisted `state` column of a single execution row.
///
/// The `replace_execution` regression tests below (issue #946) use it. They
/// prove that a REJECTED replace rolls back the whole transaction. That
/// includes the seal of the replaced row. It must still read its
/// pre-replace state, never half-sealed.
pub async fn row_state(conn: &mut AsyncPgConnection, exec_id: ExecutionId) -> String {
    #[derive(diesel::QueryableByName)]
    struct State {
        #[diesel(sql_type = diesel::sql_types::Text)]
        state: String,
    }
    let row: State =
        diesel::sql_query("SELECT state FROM harvest_workflow_executions WHERE id = $1")
            .bind::<diesel::sql_types::Uuid, _>(exec_id.as_uuid())
            .get_result(conn)
            .await
            .expect("row must exist");
    row.state
}

async fn assert_no_execution_row(conn: &mut AsyncPgConnection, exec_id: ExecutionId) {
    #[derive(diesel::QueryableByName)]
    struct Count {
        #[diesel(sql_type = diesel::sql_types::BigInt)]
        n: i64,
    }
    let row: Count = diesel::sql_query(
        "SELECT COUNT(*)::BIGINT AS n FROM harvest_workflow_executions WHERE id = $1",
    )
    .bind::<diesel::sql_types::Uuid, _>(exec_id.as_uuid())
    .get_result(conn)
    .await
    .expect("count execution rows");
    assert_eq!(
        row.n, 0,
        "a rejected quota admission must roll back atomically -- no phantom execution row"
    );
}

async fn assert_no_task_row(conn: &mut AsyncPgConnection, exec_id: ExecutionId) {
    #[derive(diesel::QueryableByName)]
    struct Count {
        #[diesel(sql_type = diesel::sql_types::BigInt)]
        n: i64,
    }
    let row: Count = diesel::sql_query(
        "SELECT COUNT(*)::BIGINT AS n FROM harvest_task_queue WHERE workflow_exec_id = $1",
    )
    .bind::<diesel::sql_types::Uuid, _>(exec_id.as_uuid())
    .get_result(conn)
    .await
    .expect("count task-queue rows");
    assert_eq!(
        row.n, 0,
        "a rejected quota admission must roll back atomically -- no phantom task-queue row"
    );
}

pub async fn mark_terminal(conn: &mut AsyncPgConnection, exec_id: ExecutionId, state: &str) {
    diesel::sql_query(
        "UPDATE harvest_workflow_executions SET state = $1, completed_at = NOW() WHERE id = $2",
    )
    .bind::<diesel::sql_types::Text, _>(state)
    .bind::<diesel::sql_types::Uuid, _>(exec_id.as_uuid())
    .execute(conn)
    .await
    .expect("mark terminal");
    diesel::sql_query(
        "UPDATE harvest_task_queue SET state = 'COMPLETED' WHERE workflow_exec_id = $1",
    )
    .bind::<diesel::sql_types::Uuid, _>(exec_id.as_uuid())
    .execute(conn)
    .await
    .expect("close tasks");
}

/// Assert a rejection carries the exact expected [`HarvestError::QuotaExceeded`]
/// shape. `current` is checked via a caller-supplied predicate rather than
/// exact equality where the value is implementation-detail-fragile (e.g.
/// `pg_column_size` byte counts).
pub fn assert_quota_exceeded(
    err: &HarvestError,
    expected_workflow_name: &str,
    expected_key: &str,
    expected_resource: QuotaResource,
    expected_limit: u64,
    current_ok: impl FnOnce(u64) -> bool,
) {
    match err {
        HarvestError::QuotaExceeded {
            workflow_name,
            key,
            resource,
            limit,
            current,
        } => {
            assert_eq!(workflow_name, expected_workflow_name);
            assert_eq!(key, expected_key);
            assert_eq!(*resource, expected_resource);
            assert_eq!(*limit, expected_limit);
            assert!(
                current_ok(*current),
                "current={current} failed the caller's predicate for resource {resource:?}"
            );
        }
        other => panic!("expected HarvestError::QuotaExceeded, got {other:?}"),
    }
}

// ---------------------------------------------------------------------------
// AC2 / AC4 -- max_active_executions, the headline success-metric shape
// ---------------------------------------------------------------------------

/// The money test: a `max_active_executions = 5` policy admits exactly 5
/// concurrent starts for one key.
///
/// The 6th is rejected with the exact typed error. This is the small-N
/// analogue of the issue's "10,000 starts capped at exactly 100" success
/// metric. The full-scale load test is Task 7.
#[tokio::test]
async fn active_executions_cap_admits_exactly_n_then_rejects_the_next() {
    let _serial = serial().await;
    let (url, _c) = setup_test_database_url_or_env().await;
    let mut conn = connect(&url).await;

    let wf = leaked("quota_active_cap");
    let policy = QuotaPolicy::new("tenant_id").with_max_active_executions(5);
    let _guard = MetadataGuard::install_one(wf, policy);

    for i in 0..5 {
        start_ok(&mut conn, wf, serde_json::json!({"tenant_id": "acme"})).await;
        assert_eq!(
            active_count(&mut conn, wf, "acme").await,
            i64::from(i) + 1,
            "admission {i} must bring the active count to exactly {}",
            i + 1
        );
    }
    assert_eq!(active_count(&mut conn, wf, "acme").await, 5);

    let (rejected_id, outcome) = try_start(
        &mut conn,
        wf,
        &format!("wid-{}", Uuid::new_v4().simple()),
        serde_json::json!({"tenant_id": "acme"}),
    )
    .await;
    let err = outcome.expect_err("the 6th admission for a cap of 5 must be rejected");
    assert_quota_exceeded(&err, wf, "acme", QuotaResource::ActiveExecutions, 5, |c| {
        c == 5
    });

    // Capped, not merely slowed: still exactly 5, and the rejected attempt
    // left no trace of itself.
    assert_eq!(active_count(&mut conn, wf, "acme").await, 5);
    assert_no_execution_row(&mut conn, rejected_id).await;
}

/// AC4: the rejection rolls back atomically -- no phantom execution row and
/// no phantom task-queue row survive a rejected attempt.
#[tokio::test]
async fn rejected_start_creates_no_execution_or_task_row() {
    let _serial = serial().await;
    let (url, _c) = setup_test_database_url_or_env().await;
    let mut conn = connect(&url).await;

    let wf = leaked("quota_no_phantom_rows");
    let policy = QuotaPolicy::new("tenant_id").with_max_active_executions(1);
    let _guard = MetadataGuard::install_one(wf, policy);

    start_ok(&mut conn, wf, serde_json::json!({"tenant_id": "acme"})).await;

    let (rejected_id, outcome) = try_start(
        &mut conn,
        wf,
        &format!("wid-{}", Uuid::new_v4().simple()),
        serde_json::json!({"tenant_id": "acme"}),
    )
    .await;
    outcome.expect_err("the 2nd admission for a cap of 1 must be rejected");
    assert_no_execution_row(&mut conn, rejected_id).await;
    assert_no_task_row(&mut conn, rejected_id).await;
}

/// Two distinct resolved keys under one policy are independently capped.
#[tokio::test]
async fn active_executions_cap_isolates_per_key() {
    let _serial = serial().await;
    let (url, _c) = setup_test_database_url_or_env().await;
    let mut conn = connect(&url).await;

    let wf = leaked("quota_isolate_per_key");
    let policy = QuotaPolicy::new("tenant_id").with_max_active_executions(1);
    let _guard = MetadataGuard::install_one(wf, policy);

    start_ok(&mut conn, wf, serde_json::json!({"tenant_id": "acme"})).await;
    // A different key is unaffected by "acme" being at its cap.
    start_ok(&mut conn, wf, serde_json::json!({"tenant_id": "beta"})).await;

    let (_, acme_second) = try_start(
        &mut conn,
        wf,
        &format!("wid-{}", Uuid::new_v4().simple()),
        serde_json::json!({"tenant_id": "acme"}),
    )
    .await;
    acme_second.expect_err("acme is already at its cap of 1");

    let (_, beta_second) = try_start(
        &mut conn,
        wf,
        &format!("wid-{}", Uuid::new_v4().simple()),
        serde_json::json!({"tenant_id": "beta"}),
    )
    .await;
    beta_second.expect_err("beta is already at its cap of 1");
}

/// Two different workflow TYPES resolving the same key value are
/// independently capped: accounting is keyed on `(workflow_name, quota_key)`,
/// never `quota_key` alone.
#[tokio::test]
async fn active_executions_cap_isolates_per_workflow_type() {
    let _serial = serial().await;
    let (url, _c) = setup_test_database_url_or_env().await;
    let mut conn = connect(&url).await;

    let wf_a = leaked("quota_type_a");
    let wf_b = leaked("quota_type_b");
    let policy = QuotaPolicy::new("tenant_id").with_max_active_executions(1);
    let mut map = HashMap::new();
    map.insert(wf_a.to_string(), wf_meta(policy));
    map.insert(wf_b.to_string(), wf_meta(policy));
    let _guard = MetadataGuard::install(map);

    start_ok(&mut conn, wf_a, serde_json::json!({"tenant_id": "acme"})).await;
    // Type B, same resolved key "acme", is a DIFFERENT (workflow_name, key)
    // pair and so is unaffected by type A being at its cap.
    start_ok(&mut conn, wf_b, serde_json::json!({"tenant_id": "acme"})).await;

    let (_, a_second) = try_start(
        &mut conn,
        wf_a,
        &format!("wid-{}", Uuid::new_v4().simple()),
        serde_json::json!({"tenant_id": "acme"}),
    )
    .await;
    a_second.expect_err("type A/acme is already at its cap of 1");
}

// ---------------------------------------------------------------------------
// AC9 -- no policy, or a policy with no caps, is a byte-for-byte no-op
// ---------------------------------------------------------------------------

#[tokio::test]
async fn no_policy_workflow_is_unaffected() {
    let _serial = serial().await;
    let (url, _c) = setup_test_database_url_or_env().await;
    let mut conn = connect(&url).await;

    // No `GLOBAL_WORKFLOW_METADATA` entry at all for this type. The
    // process-global map may be `None`, or `Some` without this key. Either
    // way `quota_policy` resolves to `None` and enforcement is skipped.
    let wf = leaked("quota_no_policy");
    for _ in 0..20 {
        start_ok(&mut conn, wf, serde_json::json!({"tenant_id": "acme"})).await;
    }
    assert_eq!(
        active_count(&mut conn, wf, "acme").await,
        0,
        "no policy means no quota_key is ever stamped"
    );
}

#[tokio::test]
async fn policy_with_no_caps_declared_is_a_noop() {
    let _serial = serial().await;
    let (url, _c) = setup_test_database_url_or_env().await;
    let mut conn = connect(&url).await;

    let wf = leaked("quota_no_caps");
    // `QuotaPolicy::new(key)` with zero `with_max_*` calls -- resolves a
    // key but `has_any_cap() == false`, so `check_quota` is never even
    // reached.
    let policy = QuotaPolicy::new("tenant_id");
    assert!(!policy.has_any_cap());
    let _guard = MetadataGuard::install_one(wf, policy);

    for _ in 0..20 {
        start_ok(&mut conn, wf, serde_json::json!({"tenant_id": "acme"})).await;
    }
    assert_eq!(active_count(&mut conn, wf, "acme").await, 20);
}

// ---------------------------------------------------------------------------
// Unresolvable key -- fail open, mirroring `concurrency_key IS NULL`
// ---------------------------------------------------------------------------

#[tokio::test]
async fn unresolvable_key_fails_open() {
    let _serial = serial().await;
    let (url, _c) = setup_test_database_url_or_env().await;
    let mut conn = connect(&url).await;

    let wf = leaked("quota_unresolvable_key");
    let policy = QuotaPolicy::new("tenant_id").with_max_active_executions(1);
    let _guard = MetadataGuard::install_one(wf, policy);

    // The input has no `tenant_id` field at all. So `resolve_quota_key`
    // returns `None`, and enforcement is skipped for every one of these
    // starts despite the declared cap of 1.
    for _ in 0..5 {
        start_ok(&mut conn, wf, serde_json::json!({"other_field": 1})).await;
    }
}

// ---------------------------------------------------------------------------
// Batched-start quota key resolution (issue #1230 Finding 1)
// ---------------------------------------------------------------------------

/// Admit one payload into a batch, sharing `batch_key` and `workflow_id`
/// across calls so repeated admissions collapse into one pending row.
async fn admit_batch(
    conn: &mut AsyncPgConnection,
    workflow_name: &str,
    batch_key: &str,
    workflow_id: &str,
    payload: serde_json::Value,
    max_size: usize,
) -> autumn_harvest::event_batch::BatchAdmitOutcome {
    let params = AdmitBatchParams {
        workflow_name: workflow_name.to_string(),
        batch_key: batch_key.to_string(),
        workflow_id: workflow_id.to_string(),
        queue_name: "default".to_string(),
        payload,
        start_options: DebounceStartOptions::default(),
        max_wait: std::time::Duration::from_secs(3600),
        max_size,
        shard_id: 0,
    };
    admit_batched_start(conn, params, None)
        .await
        .expect("admission must not error")
        .expect("admission must return an outcome")
        .0
}

#[tokio::test]
async fn batched_start_at_max_size_stamps_quota_key_from_first_admission() {
    let _serial = serial().await;
    let (url, _c) = setup_test_database_url_or_env().await;
    let mut conn = connect(&url).await;

    let wf = leaked("quota_batched_start");
    let policy = QuotaPolicy::new("tenant_id").with_max_active_executions(100);
    let _guard = MetadataGuard::install_one(wf, policy);

    let batch_key = format!("batch-{}", Uuid::new_v4().simple());
    let workflow_id = format!("wid-{}", Uuid::new_v4().simple());

    // Admission 1 of 2: below `max_size`, buffered but not fired.
    let first = admit_batch(
        &mut conn,
        wf,
        &batch_key,
        &workflow_id,
        serde_json::json!({"tenant_id": "acme"}),
        2,
    )
    .await;
    assert!(!first.is_flushed);

    // Admission 2 of 2 reaches `max_size` and fires SYNCHRONOUSLY inside
    // this call. `event_batch.rs` merges both admissions' payloads into
    // one JSON ARRAY. It passes that array as the fired execution's
    // `input` -- the exact shape issue #1230 Finding 1 describes.
    let second = admit_batch(
        &mut conn,
        wf,
        &batch_key,
        &workflow_id,
        serde_json::json!({"tenant_id": "someone_else"}),
        2,
    )
    .await;
    assert!(second.is_flushed);

    // Before the fix, `resolve_quota_key` required an object at the first
    // path segment. It returned `None` for this array `input` -- silently
    // bypassing all three quota dimensions and leaving `quota_key = NULL`
    // on the fired row. `active_count` below reads 0 regardless of tenant
    // in that case. The fix resolves against the FIRST admission's
    // payload, so the batch's charge lands on "acme".
    assert_eq!(
        active_count(&mut conn, wf, "acme").await,
        1,
        "the first-admitted payload's tenant_id must be the fired batch's \
         resolved quota key (issue #1230 Finding 1)"
    );
    assert_eq!(
        active_count(&mut conn, wf, "someone_else").await,
        0,
        "the second admission's tenant_id must NOT be picked up -- \
         first-admission-wins, matching harvest_event_batches' own rule for \
         every other captured start option"
    );
}

#[tokio::test]
async fn batched_start_over_cap_is_rejected_at_fire_time() {
    let _serial = serial().await;
    let (url, _c) = setup_test_database_url_or_env().await;
    let mut conn = connect(&url).await;

    let wf = leaked("quota_batched_start_over_cap");
    let policy = QuotaPolicy::new("tenant_id").with_max_active_executions(1);
    let _guard = MetadataGuard::install_one(wf, policy);

    // Fill the cap of 1 with a direct (non-batched) start for the same key.
    start_ok(&mut conn, wf, serde_json::json!({"tenant_id": "acme"})).await;
    assert_eq!(active_count(&mut conn, wf, "acme").await, 1);

    // A batched start for the SAME tenant, flushed at max_size, must now
    // observe the cap. Before the fix this was unreachable. The fired
    // batch's `quota_key` always resolved to `None`, so
    // `enforce_quota_admission` returned `Ok(())` unconditionally. The
    // batch fired regardless of the tenant's already-exhausted cap.
    let batch_key = format!("batch-{}", Uuid::new_v4().simple());
    let workflow_id = format!("wid-{}", Uuid::new_v4().simple());
    admit_batch(
        &mut conn,
        wf,
        &batch_key,
        &workflow_id,
        serde_json::json!({"tenant_id": "acme"}),
        2,
    )
    .await;

    // The second admission reaches `max_size` and attempts the SYNCHRONOUS
    // in-request flush. `admit_batched_start` has no dedicated
    // `QuotaExceeded` catch, unlike the scanner's `fire_claimed_batch_row`,
    // which re-defers. It propagates the rejection as an `Err` instead,
    // rolling back the whole admission transaction, batch row included.
    // That transactional propagation is pre-existing, correct behavior: an
    // in-request caller gets an authoritative rejection, not a silent
    // buffer into a batch that can never fire. This test's job is only to
    // prove the cap is observed at all. It could not be observed before
    // the fix, since `quota_key` always resolved to `None` for a batched
    // fire.
    let params = AdmitBatchParams {
        workflow_name: wf.to_string(),
        batch_key: batch_key.clone(),
        workflow_id: workflow_id.clone(),
        queue_name: "default".to_string(),
        payload: serde_json::json!({"tenant_id": "acme"}),
        start_options: DebounceStartOptions::default(),
        max_wait: std::time::Duration::from_secs(3600),
        max_size: 2,
        shard_id: 0,
    };
    let err = admit_batched_start(&mut conn, params, None)
        .await
        .expect_err("the tenant's cap of 1 is already exhausted");
    assert!(
        matches!(
            err,
            HarvestError::QuotaExceeded {
                resource: QuotaResource::ActiveExecutions,
                ..
            }
        ),
        "expected QuotaExceeded, got {err:?}"
    );
    assert_eq!(
        active_count(&mut conn, wf, "acme").await,
        1,
        "the batch must not be admitted on top of an already-exhausted cap"
    );
}

// ---------------------------------------------------------------------------
// AC2 -- max_history_bytes, isolated from the other two caps
// ---------------------------------------------------------------------------

#[tokio::test]
async fn history_bytes_cap_rejects_once_exceeded() {
    let _serial = serial().await;
    let (url, _c) = setup_test_database_url_or_env().await;
    let mut conn = connect(&url).await;

    let wf = leaked("quota_history_bytes");
    // A tiny cap: the first execution's own `WorkflowStarted` event already
    // exceeds 1 byte. So the SECOND start for the same key must be rejected
    // on `HistoryBytes` alone. This policy leaves active_executions and
    // dead_letters uncapped.
    let policy = QuotaPolicy::new("tenant_id").with_max_history_bytes(1);
    let _guard = MetadataGuard::install_one(wf, policy);

    start_ok(&mut conn, wf, serde_json::json!({"tenant_id": "acme"})).await;

    let (_, second) = try_start(
        &mut conn,
        wf,
        &format!("wid-{}", Uuid::new_v4().simple()),
        serde_json::json!({"tenant_id": "acme"}),
    )
    .await;
    let err = second.expect_err("the 2nd start must be rejected on history_bytes");
    assert_quota_exceeded(&err, wf, "acme", QuotaResource::HistoryBytes, 1, |c| c >= 1);
}

// ---------------------------------------------------------------------------
// AC2 -- max_dead_letters, isolated from the other two caps
// ---------------------------------------------------------------------------

#[tokio::test]
async fn dead_letters_cap_rejects_once_reached() {
    let _serial = serial().await;
    let (url, _c) = setup_test_database_url_or_env().await;
    let mut conn = connect(&url).await;

    let wf = leaked("quota_dead_letters");
    let policy = QuotaPolicy::new("tenant_id").with_max_dead_letters(3);
    let _guard = MetadataGuard::install_one(wf, policy);

    // A seed execution to hang the DLQ rows off. The `dead_letter()` call
    // resolves `workflow_name`/`quota_key` from this exec_id's OWN row. So
    // the seed must have the SAME workflow type and the SAME resolved key as
    // the admission attempt below.
    let seed_id = start_ok(&mut conn, wf, serde_json::json!({"tenant_id": "acme"})).await;

    for i in 0..3 {
        dead_letter(
            &mut conn,
            &NewDeadLetterEntry {
                original_task_id: Uuid::new_v4(),
                queue_name: "default".to_string(),
                task_type: "activity".to_string(),
                workflow_exec_id: Some(seed_id.as_uuid()),
                activity_name: Some("do_thing".to_string()),
                input: serde_json::json!({"i": i}),
                error: "boom".to_string(),
                attempts: 3,
                owner: None,
                severity: None,
            },
        )
        .await
        .expect("insert dead letter");
    }

    // Rejected on the FIRST attempt -- no active-execution starts needed to
    // reach the cap, unlike the active_executions test above.
    let (_, outcome) = try_start(
        &mut conn,
        wf,
        &format!("wid-{}", Uuid::new_v4().simple()),
        serde_json::json!({"tenant_id": "acme"}),
    )
    .await;
    let err = outcome.expect_err("3 dead letters already meets a cap of 3");
    assert_quota_exceeded(&err, wf, "acme", QuotaResource::DeadLetters, 3, |c| c == 3);
}

// ---------------------------------------------------------------------------
// A completed run frees its slot for a later start
// ---------------------------------------------------------------------------

#[tokio::test]
async fn active_executions_cap_frees_up_when_a_run_completes() {
    let _serial = serial().await;
    let (url, _c) = setup_test_database_url_or_env().await;
    let mut conn = connect(&url).await;

    let wf = leaked("quota_frees_on_completion");
    let policy = QuotaPolicy::new("tenant_id").with_max_active_executions(1);
    let _guard = MetadataGuard::install_one(wf, policy);

    let first = start_ok(&mut conn, wf, serde_json::json!({"tenant_id": "acme"})).await;

    let (_, blocked) = try_start(
        &mut conn,
        wf,
        &format!("wid-{}", Uuid::new_v4().simple()),
        serde_json::json!({"tenant_id": "acme"}),
    )
    .await;
    blocked.expect_err("acme is at its cap of 1 while the first run is RUNNING");

    // `RUNNING` -> `COMPLETED` excludes it from the active-count filter
    // (`state IN ('RUNNING', 'PAUSED')`), freeing the slot.
    mark_terminal(&mut conn, first, "COMPLETED").await;
    assert_eq!(active_count(&mut conn, wf, "acme").await, 0);

    start_ok(&mut conn, wf, serde_json::json!({"tenant_id": "acme"})).await;
    assert_eq!(active_count(&mut conn, wf, "acme").await, 1);
}

// ---------------------------------------------------------------------------
// AC3 -- continue-as-new (in-flight continuation, not a fresh admission):
// `quota_key` propagation on the successor row. Worker-driven, mirroring
// `cross_type_continue_as_new_tests.rs`'s harness pattern exactly.
// ---------------------------------------------------------------------------

fn phase_one<'a>(
    ctx: &'a WorkflowContext,
    input: serde_json::Value,
) -> Pin<Box<dyn std::future::Future<Output = Result<serde_json::Value, String>> + Send + 'a>> {
    Box::pin(async move {
        let target = input["next_type"].as_str().map(str::to_string);
        if let Some(target) = target {
            let target: &'static str = Box::leak(target.into_boxed_str());
            ctx.continue_as_new_as_type(target, serde_json::json!({"phase": "two"}))
                .await
                .map_err(|e| e.to_string())?;
            unreachable!("continue_as_new_as_type suspends the run and never resolves");
        }
        ctx.continue_as_new(serde_json::json!({"phase": "two"}))
            .await
            .map_err(|e| e.to_string())?;
        unreachable!("continue_as_new suspends the run and never resolves");
    })
}

fn phase_two<'a>(
    _ctx: &'a WorkflowContext,
    input: serde_json::Value,
) -> Pin<Box<dyn std::future::Future<Output = Result<serde_json::Value, String>> + Send + 'a>> {
    Box::pin(async move { Ok(serde_json::json!({"ran": "phase_two", "input": input})) })
}

pub fn wf_info(name: &'static str, handler: WorkflowHandlerFn) -> WorkflowInfo {
    WorkflowInfo {
        mcp_hints: autumn_harvest::McpHints::DEFAULT,
        quota: None,
        declared_activities: None,
        declared_children: None,
        mcp: false,
        name,
        module: "quota_enforcement_tests",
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

fn act_info(name: &'static str, handler: ActivityHandlerFn) -> ActivityInfo {
    ActivityInfo {
        name,
        module: "quota_enforcement_tests",
        default_retry_policy: None,
        default_start_to_close: None,
        default_heartbeat_timeout: None,
        default_schedule_to_start: None,
        default_schedule_to_close: None,
        default_queue: Some("default"),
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

pub fn registry(infos: Vec<WorkflowInfo>) -> Arc<HandlerRegistry> {
    Arc::new(HandlerRegistry::new(infos, vec![]))
}

pub async fn load_execution(
    conn: &mut AsyncPgConnection,
    exec_id: ExecutionId,
) -> WorkflowExecution {
    harvest_workflow_executions::table
        .find(exec_id.as_uuid())
        .select(WorkflowExecution::as_select())
        .first(conn)
        .await
        .expect("load execution")
}

async fn recorded_transition(url: &str, predecessor: ExecutionId) -> (ExecutionId, Option<String>) {
    load_history_from_url(url, predecessor)
        .await
        .events
        .iter()
        .find_map(|e| match e {
            WorkflowEvent::WorkflowContinuedAsNew {
                new_exec_id,
                new_workflow_type,
                ..
            } => Some((*new_exec_id, new_workflow_type.clone())),
            _ => None,
        })
        .expect("predecessor history must contain WorkflowContinuedAsNew")
}

/// Run a worker until `predecessor` seals, then return the successor id and
/// the recorded target type.
async fn drive_transition(
    url: &str,
    predecessor: ExecutionId,
    reg: Arc<HandlerRegistry>,
    worker_id: &str,
) -> (ExecutionId, Option<String>) {
    let worker = build_runtime_worker(worker_id, 2, 1, reg);
    let handle = spawn_test_worker(Arc::clone(&worker), build_test_pool(url));
    let _sealed = wait_for_execution_state(url, predecessor, "CONTINUED_AS_NEW").await;
    let transition = recorded_transition(url, predecessor).await;
    worker.shutdown();
    handle.await.expect("worker join");
    transition
}

/// Start a root execution through the real start path.
///
/// The worker needs a genuinely dispatchable task, so the direct
/// `try_start`/`params` helpers above do not fit. The `quota_key` resolution
/// is identical either way.
pub async fn start_root(
    conn: &mut AsyncPgConnection,
    workflow_name: &str,
    workflow_id: &str,
    input: serde_json::Value,
) -> ExecutionId {
    start_or_load_workflow_execution(
        conn,
        params(workflow_name, workflow_id, ExecutionId::new(), input),
        None,
    )
    .await
    .expect("start root execution")
    .exec_id
}

/// Same-type `continue_as_new`: the successor carries the predecessor's
/// `quota_key` verbatim -- in-flight continuation of an already-admitted
/// run, not a fresh admission, so it never re-runs `check_quota`.
#[tokio::test]
async fn continue_as_new_same_type_propagates_quota_key() {
    let _serial = serial().await;
    let (url, _c) = setup_test_database_url_or_env().await;
    let mut conn = connect(&url).await;

    let name = leaked("quota_can_same_type");
    let workflow_id = format!("loop-{}", Uuid::new_v4().simple());

    let predecessor = start_root(
        &mut conn,
        name,
        &workflow_id,
        serde_json::json!({"phase": "one"}),
    )
    .await;

    // No `GLOBAL_WORKFLOW_METADATA` entry is installed at all for this run.
    // So `start_root` above stamps `quota_key = NULL`. Stamp a key directly
    // on the predecessor's row instead. This mirrors how
    // `same_type_continue_as_new_is_unchanged` stamps a per-start override
    // that the type never declared. It proves that the same-type path
    // carries whatever is ALREADY on the row verbatim, regardless of any
    // live policy.
    diesel::update(harvest_workflow_executions::table.find(predecessor.as_uuid()))
        .set(SetExt(
            harvest_workflow_executions_ext::quota_key.eq(Some("acme")),
        ))
        .execute(&mut conn)
        .await
        .expect("stamp predecessor quota_key");

    let reg = registry(vec![wf_info(name, phase_one)]);
    let (successor, recorded_type) =
        drive_transition(&url, predecessor, reg, "w-946-same-type").await;

    assert!(
        recorded_type.is_none(),
        "a same-type continuation records no target type"
    );
    let after = load_execution(&mut conn, successor).await;
    assert_eq!(
        after.quota_key.as_deref(),
        Some("acme"),
        "same-type continuation must carry the predecessor's quota_key verbatim"
    );
}

/// Cross-type `continue_as_new_as_type`: `quota_key` is RE-RESOLVED against
/// the TARGET type's own declared policy and the new input.
///
/// This exercises the `worker.rs` fix that reads `registry` directly, as
/// `resolve_workflow_concurrency` does. It does not read the process-global
/// `GLOBAL_WORKFLOW_METADATA` mirror. This test's `registry()` helper never
/// populates that mirror, since it uses the raw `HandlerRegistry::new`
/// constructor.
#[tokio::test]
async fn continue_as_new_cross_type_re_resolves_quota_key() {
    let _serial = serial().await;
    let (url, _c) = setup_test_database_url_or_env().await;
    let mut conn = connect(&url).await;

    let phase1 = leaked("quota_can_cross_from");
    let phase2 = leaked("quota_can_cross_to");
    let workflow_id = format!("sub-{}", Uuid::new_v4().simple());

    let predecessor = start_root(
        &mut conn,
        phase1,
        &workflow_id,
        serde_json::json!({"next_type": phase2, "tenant_id": "acme"}),
    )
    .await;
    // Predecessor's row carries an unrelated key from a different policy --
    // this must NOT survive the cross-type transition.
    diesel::update(harvest_workflow_executions::table.find(predecessor.as_uuid()))
        .set(SetExt(
            harvest_workflow_executions_ext::quota_key.eq(Some("stale-key")),
        ))
        .execute(&mut conn)
        .await
        .expect("stamp predecessor quota_key");

    // Phase 2 declares its OWN quota policy directly on the `WorkflowInfo`,
    // not via `GLOBAL_WORKFLOW_METADATA`, which this registry never
    // populates. The successor's own input `{"phase": "two"}` has no
    // `tenant_id`. So the policy resolves against a field that IS present.
    let mut target = wf_info(phase2, phase_two);
    target.quota = Some(QuotaPolicy::new("phase").with_max_active_executions(9));

    let reg = registry(vec![wf_info(phase1, phase_one), target]);
    let (successor, _) = drive_transition(&url, predecessor, reg, "w-946-cross-type").await;

    let after = load_execution(&mut conn, successor).await;
    assert_eq!(
        after.quota_key.as_deref(),
        Some("two"),
        "the key must be re-resolved from the NEW type's policy against the new \
         input (\"phase\": \"two\" -> resolved key \"two\"), not carried from \
         the predecessor's stale row value"
    );
}

/// Cross-type transition into a type with NO declared quota policy clears
/// the key -- "presence decides", not "inherit unless overridden".
#[tokio::test]
async fn continue_as_new_cross_type_to_no_quota_workflow_clears_quota_key() {
    let _serial = serial().await;
    let (url, _c) = setup_test_database_url_or_env().await;
    let mut conn = connect(&url).await;

    let phase1 = leaked("quota_can_clears_from");
    let phase2 = leaked("quota_can_clears_to");
    let workflow_id = format!("sub-{}", Uuid::new_v4().simple());

    let predecessor = start_root(
        &mut conn,
        phase1,
        &workflow_id,
        serde_json::json!({"next_type": phase2}),
    )
    .await;
    diesel::update(harvest_workflow_executions::table.find(predecessor.as_uuid()))
        .set(SetExt(
            harvest_workflow_executions_ext::quota_key.eq(Some("acme")),
        ))
        .execute(&mut conn)
        .await
        .expect("stamp predecessor quota_key");

    // Phase 2's `WorkflowInfo.quota` is `None` (the `wf_info` default).
    let reg = registry(vec![wf_info(phase1, phase_one), wf_info(phase2, phase_two)]);
    let (successor, _) = drive_transition(&url, predecessor, reg, "w-946-cross-clear").await;

    let after = load_execution(&mut conn, successor).await;
    assert_eq!(
        after.quota_key, None,
        "a target type with no declared quota policy must clear the key, \
         never inherit the predecessor's"
    );
}

// ---------------------------------------------------------------------------
// Issue #946 — a `SpawnDetachedChildWorkflow` command (issue #347) resolves
// and enforces the declared quota of the TARGET workflow type. It does so
// exactly like a fresh admission, worker-driven end to end.
// `ParentClosePolicy` governs the detached child's *lifecycle*; the target
// type's tenant-quota footprint is an orthogonal concern this exercises.
// ---------------------------------------------------------------------------

pub fn detached_quota_parent<'a>(
    ctx: &'a WorkflowContext,
    input: serde_json::Value,
) -> Pin<Box<dyn std::future::Future<Output = Result<serde_json::Value, String>> + Send + 'a>> {
    Box::pin(async move {
        let child_type = input["child_type"]
            .as_str()
            .expect("input.child_type must be present")
            .to_string();
        // Leaking once per invocation is fine. This handler runs only once
        // per test: a detached spawn is a fire-and-forget command, not a
        // suspend point that the workflow re-enters.
        let child_type: &'static str = Box::leak(child_type.into_boxed_str());
        ctx.spawn_child_workflow_detached_raw(
            child_type,
            serde_json::json!({"tenant_id": "acme"}),
            ParentClosePolicy::Abandon,
        )
        .map_err(|e| e.to_string())?;
        Ok(serde_json::json!("parent_done"))
    })
}

pub fn detached_quota_child<'a>(
    _ctx: &'a WorkflowContext,
    _input: serde_json::Value,
) -> Pin<Box<dyn std::future::Future<Output = Result<serde_json::Value, String>> + Send + 'a>> {
    Box::pin(async move { Ok(serde_json::json!("child_done")) })
}

/// A detached child spawn (issue #347) whose target type's quota is at cap
/// must not terminally fail the PARENT.
///
/// That would seal a healthy execution over an UNRELATED tenant's capacity
/// signal. Instead the parent's own workflow task is parked and woken
/// (`worker.rs`'s `recover_from_child_quota_exceeded`). A later poll then
/// re-drives the identical decision cycle. Once the blocking execution frees
/// its slot, the retry succeeds. The detached child is then created with the
/// resolved `quota_key` stamped on its own row. That is the exact
/// `create_detached_child_executions` code path (issue #946).
#[tokio::test]
async fn detached_child_spawn_honors_target_quota_parks_parent_then_succeeds() {
    let _serial = serial().await;
    let (url, _c) = setup_test_database_url_or_env().await;
    let mut conn = connect(&url).await;

    let parent_wf_name = leaked("quota_detached_parent");
    let child_wf_name = leaked("quota_detached_child");

    let child_quota_policy = QuotaPolicy::new("tenant_id").with_max_active_executions(1);
    let mut child_info = wf_info(child_wf_name, detached_quota_child);
    child_info.quota = Some(child_quota_policy);

    // Occupy the ONE `max_active_executions` slot for key "acme" with a
    // blocker execution of the SAME target type. It starts directly, not via
    // the parent, so the quota is saturated before the parent ever runs.
    // The `start_root` helper drives the BARE admission path
    // (`start_or_load_workflow_execution`). That path resolves its quota
    // policy from the process-global `GLOBAL_WORKFLOW_METADATA` mirror, NOT
    // from any `HandlerRegistry`. So the blocker's `quota_key` is stamped
    // correctly only while this guard is installed. The pre-existing
    // `concurrent_runaway_tenant_is_capped_...` test uses the same pattern.
    let blocker_guard = MetadataGuard::install_one(child_wf_name, child_quota_policy);
    let blocker = start_root(
        &mut conn,
        child_wf_name,
        &format!("blocker-{}", Uuid::new_v4().simple()),
        serde_json::json!({"tenant_id": "acme"}),
    )
    .await;
    drop(blocker_guard);

    // The worker below must never claim the blocker's own
    // `harvest_task_queue` row. That worker has the handler of
    // `detached_quota_child` registered, so it CAN run the blocker to
    // completion. That would free the quota slot almost at once and defeat
    // the whole test. Delete the row so the blocker stays stuck `RUNNING`
    // until `mark_terminal` explicitly seals it further down.
    diesel::sql_query("DELETE FROM harvest_task_queue WHERE workflow_exec_id = $1")
        .bind::<diesel::sql_types::Uuid, _>(blocker.as_uuid())
        .execute(&mut conn)
        .await
        .expect("delete blocker task row");

    let parent = start_root(
        &mut conn,
        parent_wf_name,
        &format!("parent-{}", Uuid::new_v4().simple()),
        serde_json::json!({"child_type": child_wf_name}),
    )
    .await;

    let reg = registry(vec![
        wf_info(parent_wf_name, detached_quota_parent),
        child_info,
    ]);
    let worker = build_runtime_worker("w-946-detached-quota", 2, 1, reg);
    let handle = spawn_test_worker(Arc::clone(&worker), build_test_pool(&url));

    // While the blocker still holds the quota slot, the parent's spawn
    // attempt is rejected with `QuotaExceeded`. The
    // `recover_from_child_quota_exceeded` helper catches it. The parent's own
    // workflow task is parked, never terminally failed, so a later poll
    // retries. The worker polls every 25ms (the test default of
    // `runtime_config`). So a 600ms window is dozens of retry cycles. That is
    // ample time for the negative assertions below, with no explicit
    // "parked" detection.
    tokio::time::sleep(std::time::Duration::from_millis(600)).await;

    let child_row_count_sql =
        "SELECT COUNT(*)::BIGINT AS n FROM harvest_workflow_executions WHERE workflow_name = $1";

    assert_eq!(
        load_execution(&mut conn, parent).await.state,
        "RUNNING",
        "parent must stay RUNNING (parked/retrying) rather than terminally \
         failing over the child target's quota"
    );
    assert_eq!(
        count_rows(&mut conn, child_row_count_sql, &[child_wf_name]).await,
        1, // only the blocker
        "no detached child row should exist while the target quota is at cap"
    );

    // Free the quota slot. The blocker execution goes terminal, so the next
    // reclaim of the parent's parked task succeeds.
    mark_terminal(&mut conn, blocker, "CANCELLED").await;

    wait_for_execution_state(&url, parent, "COMPLETED").await;
    worker.shutdown();
    handle.await.expect("worker join");

    // The retried spawn resolved and stamped the tenant key on the child's
    // own row -- the exact code path this test exercises: `quota_key:
    // child_quota_key.as_deref()` in `create_detached_child_executions`.
    #[derive(diesel::QueryableByName)]
    struct ChildRow {
        #[diesel(sql_type = diesel::sql_types::Nullable<diesel::sql_types::Text>)]
        quota_key: Option<String>,
    }
    let child_row: ChildRow = diesel::sql_query(
        "SELECT quota_key FROM harvest_workflow_executions \
         WHERE workflow_name = $1 AND id != $2",
    )
    .bind::<diesel::sql_types::Text, _>(child_wf_name)
    .bind::<diesel::sql_types::Uuid, _>(blocker.as_uuid())
    .get_result(&mut conn)
    .await
    .expect("detached child row must exist");

    assert_eq!(
        child_row.quota_key.as_deref(),
        Some("acme"),
        "detached child row must carry the tenant key resolved from its OWN \
         declared policy"
    );
    assert_eq!(
        count_rows(&mut conn, child_row_count_sql, &[child_wf_name]).await,
        2, // the (now-cancelled) blocker + the newly-created detached child
        "exactly one detached child should exist once quota capacity freed up"
    );
}

fn detached_quota_mixed_parent<'a>(
    ctx: &'a WorkflowContext,
    input: serde_json::Value,
) -> Pin<Box<dyn std::future::Future<Output = Result<serde_json::Value, String>> + Send + 'a>> {
    Box::pin(async move {
        let child_type = input["child_type"]
            .as_str()
            .expect("input.child_type must be present")
            .to_string();
        let child_type: &'static str = Box::leak(child_type.into_boxed_str());
        ctx.spawn_child_workflow_detached_raw(
            child_type,
            serde_json::json!({"tenant_id": "acme"}),
            ParentClosePolicy::Abandon,
        )
        .map_err(|e| e.to_string())?;
        // Unlike `detached_quota_parent` above, this handler does NOT return
        // right after the synchronous, non-suspending detached-spawn command.
        // It also durably suspends on a timer in the SAME decision cycle. So
        // this cycle's pending-commands buffer carries BOTH a
        // `SpawnDetachedChildWorkflow` command and a `StartTimer` command.
        // That MIXED suspension batch persists through the
        // `persist_started_timer` branch of `handle_suspended_workflow`. The
        // sibling test above exercises the terminal-with-commands path
        // instead. The `persist_started_timer` branch itself calls
        // `DetachedSpawnPersistence::persist` for the co-batched detached
        // spawn. A `QuotaExceeded` from THAT call reaches the OTHER call site
        // of `recover_from_child_quota_exceeded`: the dispatch tail of
        // `handle_suspended_workflow` (issue #946).
        ctx.timer("mixed-batch-tick", 1)
            .await
            .map_err(|e| e.to_string())?;
        Ok(serde_json::json!("parent_done"))
    })
}

/// A detached child spawn that shares a decision cycle with another
/// suspending command must ALSO park and wake the parent at cap.
///
/// In this mixed batch, a detached spawn precedes an awaited durable timer,
/// and then the workflow suspends. The batch persists via the dispatch tail
/// of `handle_suspended_workflow`. That is a DIFFERENT
/// `recover_from_child_quota_exceeded` call site from the
/// terminal-with-commands one that
/// [`detached_child_spawn_honors_target_quota_parks_parent_then_succeeds`]
/// exercises above. When the detached child's target quota is at cap, this
/// path must not terminally fail the parent (issue #946).
#[tokio::test]
async fn detached_child_spawn_in_mixed_batch_honors_target_quota_parks_parent_then_succeeds() {
    let _serial = serial().await;
    let (url, _c) = setup_test_database_url_or_env().await;
    let mut conn = connect(&url).await;

    let parent_wf_name = leaked("quota_detached_mixed_parent");
    let child_wf_name = leaked("quota_detached_mixed_child");

    let child_quota_policy = QuotaPolicy::new("tenant_id").with_max_active_executions(1);
    let mut child_info = wf_info(child_wf_name, detached_quota_child);
    child_info.quota = Some(child_quota_policy);

    let blocker_guard = MetadataGuard::install_one(child_wf_name, child_quota_policy);
    let blocker = start_root(
        &mut conn,
        child_wf_name,
        &format!("blocker-{}", Uuid::new_v4().simple()),
        serde_json::json!({"tenant_id": "acme"}),
    )
    .await;
    drop(blocker_guard);

    diesel::sql_query("DELETE FROM harvest_task_queue WHERE workflow_exec_id = $1")
        .bind::<diesel::sql_types::Uuid, _>(blocker.as_uuid())
        .execute(&mut conn)
        .await
        .expect("delete blocker task row");

    let parent = start_root(
        &mut conn,
        parent_wf_name,
        &format!("parent-{}", Uuid::new_v4().simple()),
        serde_json::json!({"child_type": child_wf_name}),
    )
    .await;

    let reg = registry(vec![
        wf_info(parent_wf_name, detached_quota_mixed_parent),
        child_info,
    ]);
    let worker = build_runtime_worker("w-946-detached-mixed-quota", 2, 1, reg);
    let handle = spawn_test_worker(Arc::clone(&worker), build_test_pool(&url));

    // While the blocker still holds the quota slot, the parent's mixed-batch
    // spawn attempt is rejected with `QuotaExceeded`. The dispatch-tail call
    // site of `recover_from_child_quota_exceeded` in
    // `handle_suspended_workflow` catches it. The parent's own workflow task
    // is parked, never terminally failed, so a later poll retries.
    tokio::time::sleep(std::time::Duration::from_millis(600)).await;

    let child_row_count_sql =
        "SELECT COUNT(*)::BIGINT AS n FROM harvest_workflow_executions WHERE workflow_name = $1";

    assert_eq!(
        load_execution(&mut conn, parent).await.state,
        "RUNNING",
        "parent must stay RUNNING (parked/retrying) rather than terminally \
         failing over the child target's quota"
    );
    assert_eq!(
        count_rows(&mut conn, child_row_count_sql, &[child_wf_name]).await,
        1, // only the blocker
        "no detached child row should exist while the target quota is at cap"
    );

    // Free the quota slot. The blocker execution goes terminal, so the next
    // reclaim of the parent's parked task succeeds. It re-drives the SAME
    // mixed-batch decision cycle from the unchanged recorded history.
    mark_terminal(&mut conn, blocker, "CANCELLED").await;

    wait_for_execution_state(&url, parent, "COMPLETED").await;
    worker.shutdown();
    handle.await.expect("worker join");

    assert_eq!(
        count_rows(&mut conn, child_row_count_sql, &[child_wf_name]).await,
        2, // the (now-cancelled) blocker + the newly-created detached child
        "exactly one detached child should exist once quota capacity freed up"
    );
}

// ---------------------------------------------------------------------------
// Issue #946 — `enforce_quota_admission` documents a contract: "the
// just-inserted row has appended no events yet". All three child-spawn call
// sites violated it. Each appended the child's own
// `WorkflowStarted`/`ChildWorkflowStarted` event BEFORE calling
// `enforce_quota_admission`. So the `history_bytes` SUM of `load_quota_usage`
// counted that just-appended event against the very admission deciding
// whether to allow it. That off-by-one could wrongly REJECT a child spawn
// that should have succeeded (usage BEFORE this admission was truly zero).
// The fix reorders each site to insert-the-row -> enforce-quota -> THEN
// append the event. That matches the established order of the plain start
// path: in `start_or_load_workflow_execution_collect`,
// `enforce_quota_admission` runs before `WorkflowStarted` is appended.
//
// A `max_history_bytes(1)` cap makes this deterministic. The
// `pg_column_size` of ANY single `WorkflowStarted`/`ChildWorkflowStarted`
// event is comfortably over 1 byte. So the pre-fix order rejects the spawn
// on EVERY attempt. The parent never completes, and the test hangs until
// the 10s bound of `wait_for_execution_state` trips. The fix admits it on
// the first attempt: a never-before-seen key has zero prior usage, and no
// blocker execution is needed.
// ---------------------------------------------------------------------------

/// A detached child spawn (`create_detached_child_executions`) must not be
/// wrongly rejected by its OWN just-appended `WorkflowStarted` event.
///
/// That event must not count toward the `history_bytes` admission that the
/// spawn is part of.
#[tokio::test]
async fn detached_child_spawn_quota_check_excludes_its_own_just_appended_history_bytes() {
    let _serial = serial().await;
    let (url, _c) = setup_test_database_url_or_env().await;
    let mut conn = connect(&url).await;

    let parent_wf_name = leaked("quota_detached_hb_parent");
    let child_wf_name = leaked("quota_detached_hb_child");

    let child_quota_policy = QuotaPolicy::new("tenant_id").with_max_history_bytes(1);
    let mut child_info = wf_info(child_wf_name, detached_quota_child);
    child_info.quota = Some(child_quota_policy);

    let parent = start_root(
        &mut conn,
        parent_wf_name,
        &format!("parent-{}", Uuid::new_v4().simple()),
        serde_json::json!({"child_type": child_wf_name}),
    )
    .await;

    let reg = registry(vec![
        wf_info(parent_wf_name, detached_quota_parent),
        child_info,
    ]);
    let worker = build_runtime_worker("w-946-detached-hb", 2, 1, reg);
    let handle = spawn_test_worker(Arc::clone(&worker), build_test_pool(&url));

    // No blocker: with zero prior executions for this never-before-seen
    // key, admission must succeed on the FIRST attempt. Before the fix,
    // `history_bytes` counted the just-appended event and rejected every
    // retry forever, hanging here until the 10s bound trips.
    wait_for_execution_state(&url, parent, "COMPLETED").await;
    worker.shutdown();
    handle.await.expect("worker join");

    let child_row_count_sql =
        "SELECT COUNT(*)::BIGINT AS n FROM harvest_workflow_executions WHERE workflow_name = $1";
    assert_eq!(
        count_rows(&mut conn, child_row_count_sql, &[child_wf_name]).await,
        1,
        "the detached child must be created on the first attempt despite \
         max_history_bytes(1) -- its own start event must not count against \
         the admission deciding whether to allow it"
    );
}

fn detached_quota_multi_key_parent<'a>(
    ctx: &'a WorkflowContext,
    input: serde_json::Value,
) -> Pin<Box<dyn std::future::Future<Output = Result<serde_json::Value, String>> + Send + 'a>> {
    Box::pin(async move {
        let child_a = input["child_a"]
            .as_str()
            .expect("input.child_a")
            .to_string();
        let child_b = input["child_b"]
            .as_str()
            .expect("input.child_b")
            .to_string();
        let child_a: &'static str = Box::leak(child_a.into_boxed_str());
        let child_b: &'static str = Box::leak(child_b.into_boxed_str());
        // Four detached-spawn commands run in ONE decision cycle, across
        // TWO workflow types and TWO tenant keys. `(child_a, "acme")` and
        // `(child_b, "acme")` share a key STRING. They are still distinct
        // `(workflow_name, quota_key)` pairs. `(child_a, "acme")` and
        // `(child_a, "beta")` share a workflow type but differ by key.
        // Both dimensions must dedup and sort correctly in the
        // pre-acquisition `BTreeSet`. A lone spawn degenerates to a single
        // pair and never exercises this.
        for (child_type, tenant) in [
            (child_a, "acme"),
            (child_a, "beta"),
            (child_b, "acme"),
            (child_b, "beta"),
        ] {
            ctx.spawn_child_workflow_detached_raw(
                child_type,
                serde_json::json!({"tenant_id": tenant}),
                ParentClosePolicy::Abandon,
            )
            .map_err(|e| e.to_string())?;
        }
        Ok(serde_json::json!("parent_done"))
    })
}

/// Issue #1228, Finding 2 regression: a batch with MULTIPLE detached-spawn
/// commands, across two workflow types and two tenant keys. It must lock
/// every distinct `(workflow_name, quota_key)` pair in the new
/// pre-acquisition pass. It must still admit every child.
///
/// The pre-existing detached-quota tests above each spawn exactly one
/// child. Their pre-acquisition `BTreeSet` degenerates to a single pair.
/// This test exercises its dedup and sort over several pairs instead.
#[tokio::test]
async fn detached_child_multi_spawn_batch_locks_every_distinct_key_and_admits_all() {
    let _serial = serial().await;
    let (url, _c) = setup_test_database_url_or_env().await;
    let mut conn = connect(&url).await;

    let parent_wf_name = leaked("quota_detached_multikey_parent");
    let child_alpha_name = leaked("quota_detached_multikey_child_a");
    let child_beta_name = leaked("quota_detached_multikey_child_b");

    // Generous caps -- this test is about lock coverage, not rejection.
    let quota_policy = QuotaPolicy::new("tenant_id").with_max_active_executions(10);
    let mut child_alpha_info = wf_info(child_alpha_name, detached_quota_child);
    child_alpha_info.quota = Some(quota_policy);
    let mut child_beta_info = wf_info(child_beta_name, detached_quota_child);
    child_beta_info.quota = Some(quota_policy);

    let parent = start_root(
        &mut conn,
        parent_wf_name,
        &format!("parent-{}", Uuid::new_v4().simple()),
        serde_json::json!({"child_a": child_alpha_name, "child_b": child_beta_name}),
    )
    .await;

    let reg = registry(vec![
        wf_info(parent_wf_name, detached_quota_multi_key_parent),
        child_alpha_info,
        child_beta_info,
    ]);
    let worker = build_runtime_worker("w-1228-detached-multikey", 2, 1, reg);
    let handle = spawn_test_worker(Arc::clone(&worker), build_test_pool(&url));

    // A longer bound than the usual 10s default. This decision cycle does
    // FOUR lock acquisitions and four inserts, not one. It needs more
    // margin under a busy CI runner. This mirrors
    // `wait_for_execution_state_with_timeout`'s own documented reason for
    // existing.
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(30);
    loop {
        if load_execution(&mut conn, parent).await.state == "COMPLETED" {
            break;
        }
        assert!(
            std::time::Instant::now() < deadline,
            "parent must reach COMPLETED within 30s"
        );
        tokio::time::sleep(std::time::Duration::from_millis(50)).await;
    }
    worker.shutdown();
    handle.await.expect("worker join");

    #[derive(diesel::QueryableByName, Debug, PartialEq, Eq)]
    struct ChildRow {
        #[diesel(sql_type = diesel::sql_types::Text)]
        workflow_name: String,
        #[diesel(sql_type = diesel::sql_types::Nullable<diesel::sql_types::Text>)]
        quota_key: Option<String>,
    }
    let rows: Vec<ChildRow> = diesel::sql_query(
        "SELECT workflow_name, quota_key FROM harvest_workflow_executions \
         WHERE workflow_name = $1 OR workflow_name = $2",
    )
    .bind::<diesel::sql_types::Text, _>(child_alpha_name)
    .bind::<diesel::sql_types::Text, _>(child_beta_name)
    .load(&mut conn)
    .await
    .expect("load children");

    assert_eq!(
        rows.len(),
        4,
        "all four detached children, across two types and two keys, must be \
         created -- got {rows:?}"
    );
    for (name, key) in [
        (child_alpha_name, "acme"),
        (child_alpha_name, "beta"),
        (child_beta_name, "acme"),
        (child_beta_name, "beta"),
    ] {
        assert!(
            rows.contains(&ChildRow {
                workflow_name: name.to_string(),
                quota_key: Some(key.to_string()),
            }),
            "expected a child of type {name} keyed {key} -- got {rows:?}"
        );
    }
}

// ---------------------------------------------------------------------------
// Issue #946 — an AWAITED child spawn (`ctx.spawn_child_workflow_raw`)
// resolves and enforces the declared quota of the TARGET workflow type. A lone
// spawn and one of a genuine fan-out both dispatch through the same
// `persist_all_started_child_workflows` suspension-batch handler. The test
// runs exactly like the detached-spawn path above, worker-driven end to end.
// ---------------------------------------------------------------------------

fn awaited_quota_parent<'a>(
    ctx: &'a WorkflowContext,
    input: serde_json::Value,
) -> Pin<Box<dyn std::future::Future<Output = Result<serde_json::Value, String>> + Send + 'a>> {
    Box::pin(async move {
        let child_type = input["child_type"]
            .as_str()
            .expect("input.child_type must be present")
            .to_string();
        let output = ctx
            .spawn_child_workflow_raw(&child_type, serde_json::json!({"tenant_id": "acme"}))
            .await
            .map_err(|e| e.to_string())?;
        Ok(output)
    })
}

fn awaited_quota_child<'a>(
    _ctx: &'a WorkflowContext,
    _input: serde_json::Value,
) -> Pin<Box<dyn std::future::Future<Output = Result<serde_json::Value, String>> + Send + 'a>> {
    Box::pin(async move { Ok(serde_json::json!("awaited_child_done")) })
}

/// An awaited child spawn (`persist_all_started_child_workflows`) whose
/// target type's quota is at cap must not terminally fail the PARENT.
///
/// It mirrors [`detached_child_spawn_honors_target_quota_parks_parent_then_succeeds`]
/// exactly. But it exercises the DIFFERENT dispatch function that handles a
/// `StartChildWorkflow` suspension batch. That is the local `match` arm
/// inline in `persist_all_started_child_workflows`, not the shared
/// `recover_from_child_quota_exceeded` helper.
#[tokio::test]
async fn awaited_child_spawn_honors_target_quota_parks_parent_then_succeeds() {
    let _serial = serial().await;
    let (url, _c) = setup_test_database_url_or_env().await;
    let mut conn = connect(&url).await;

    let parent_wf_name = leaked("quota_awaited_parent");
    let child_wf_name = leaked("quota_awaited_child");

    let child_quota_policy = QuotaPolicy::new("tenant_id").with_max_active_executions(1);
    let mut child_info = wf_info(child_wf_name, awaited_quota_child);
    child_info.quota = Some(child_quota_policy);

    // Occupy the ONE `max_active_executions` slot for key "acme" with a
    // blocker of the SAME target type. The detached-spawn test above explains
    // why a correct blocker needs both the `MetadataGuard` install and the
    // task-row deletion.
    let blocker_guard = MetadataGuard::install_one(child_wf_name, child_quota_policy);
    let blocker = start_root(
        &mut conn,
        child_wf_name,
        &format!("blocker-{}", Uuid::new_v4().simple()),
        serde_json::json!({"tenant_id": "acme"}),
    )
    .await;
    drop(blocker_guard);
    diesel::sql_query("DELETE FROM harvest_task_queue WHERE workflow_exec_id = $1")
        .bind::<diesel::sql_types::Uuid, _>(blocker.as_uuid())
        .execute(&mut conn)
        .await
        .expect("delete blocker task row");

    let parent = start_root(
        &mut conn,
        parent_wf_name,
        &format!("parent-{}", Uuid::new_v4().simple()),
        serde_json::json!({"child_type": child_wf_name}),
    )
    .await;
    // Captured before the worker starts, so a retry cycle's own stamp is
    // provably distinguishable from this pre-worker value (Finding 1 check
    // below).
    let parent_pre_worker_scheduled_at = task_queue_state(&mut conn, parent).await.scheduled_at;

    let reg = registry(vec![
        wf_info(parent_wf_name, awaited_quota_parent),
        child_info,
    ]);
    let worker = build_runtime_worker("w-946-awaited-quota", 2, 1, reg);
    let handle = spawn_test_worker(Arc::clone(&worker), build_test_pool(&url));

    // While the blocker still holds the quota slot, the parent's spawn
    // attempt inside `persist_all_started_child_workflows` is rejected with
    // `QuotaExceeded`. The WHOLE transaction rolls back, including the
    // parent's own `ChildWorkflowStarted` append. So the parent never even
    // reaches a parked-on-child-completion state. It stays exactly where it
    // started, and every subsequent poll retries the decision cycle.
    tokio::time::sleep(std::time::Duration::from_millis(600)).await;

    let child_row_count_sql =
        "SELECT COUNT(*)::BIGINT AS n FROM harvest_workflow_executions WHERE workflow_name = $1";

    assert_eq!(
        load_execution(&mut conn, parent).await.state,
        "RUNNING",
        "parent must stay RUNNING (parked/retrying) rather than terminally \
         failing over the child target's quota"
    );
    assert_eq!(
        count_rows(&mut conn, child_row_count_sql, &[child_wf_name]).await,
        1, // only the blocker
        "no child row should exist while the target quota is at cap"
    );

    // Issue #1227 Finding 1: the local `QuotaExceeded` catch in
    // `persist_all_started_child_workflows` used to park + immediately wake
    // the parent's task -- a zero-delay retry loop. The catch now routes
    // through `recover_from_child_quota_exceeded`'s bounded jittered backoff.
    // So while the blocker still holds the slot, a completed retry cycle's
    // `scheduled_at` must sit in the future, not be immediately claimable.
    let (retried_scheduled_at, observed_now) =
        task_scheduled_at_after_a_retry_cycle(&mut conn, parent, parent_pre_worker_scheduled_at)
            .await;
    assert!(
        retried_scheduled_at > observed_now,
        "a QuotaExceeded catch that hot-spins (park + immediate wake) never \
         advances scheduled_at into the future; the bounded-backoff requeue \
         must"
    );

    // Free the quota slot.
    mark_terminal(&mut conn, blocker, "CANCELLED").await;

    wait_for_execution_state(&url, parent, "COMPLETED").await;
    worker.shutdown();
    handle.await.expect("worker join");

    let final_state = load_execution(&mut conn, parent).await;
    assert_eq!(
        final_state.output,
        Some(serde_json::json!("awaited_child_done")),
        "parent's spawn_child_workflow_raw().await must resolve to the \
         child's real completed output once the retry succeeds"
    );

    #[derive(diesel::QueryableByName)]
    struct ChildRow {
        #[diesel(sql_type = diesel::sql_types::Nullable<diesel::sql_types::Text>)]
        quota_key: Option<String>,
    }
    let child_row: ChildRow = diesel::sql_query(
        "SELECT quota_key FROM harvest_workflow_executions \
         WHERE workflow_name = $1 AND id != $2",
    )
    .bind::<diesel::sql_types::Text, _>(child_wf_name)
    .bind::<diesel::sql_types::Uuid, _>(blocker.as_uuid())
    .get_result(&mut conn)
    .await
    .expect("awaited child row must exist");

    assert_eq!(
        child_row.quota_key.as_deref(),
        Some("acme"),
        "awaited child row must carry the tenant key resolved from its OWN \
         declared policy"
    );
    assert_eq!(
        count_rows(&mut conn, child_row_count_sql, &[child_wf_name]).await,
        2, // the (now-cancelled) blocker + the newly-created awaited child
        "exactly one child should exist once quota capacity freed up"
    );
}

/// An awaited child spawn (`persist_all_started_child_workflows`) must not
/// be wrongly rejected by its OWN just-appended `WorkflowStarted` event.
/// That event must not count toward the `history_bytes` admission the spawn
/// is part of (issue #946). See the section comment above
/// [`detached_child_spawn_quota_check_excludes_its_own_just_appended_history_bytes`]
/// for the full rationale.
#[tokio::test]
async fn awaited_child_spawn_quota_check_excludes_its_own_just_appended_history_bytes() {
    let _serial = serial().await;
    let (url, _c) = setup_test_database_url_or_env().await;
    let mut conn = connect(&url).await;

    let parent_wf_name = leaked("quota_awaited_hb_parent");
    let child_wf_name = leaked("quota_awaited_hb_child");

    let child_quota_policy = QuotaPolicy::new("tenant_id").with_max_history_bytes(1);
    let mut child_info = wf_info(child_wf_name, awaited_quota_child);
    child_info.quota = Some(child_quota_policy);

    let parent = start_root(
        &mut conn,
        parent_wf_name,
        &format!("parent-{}", Uuid::new_v4().simple()),
        serde_json::json!({"child_type": child_wf_name}),
    )
    .await;

    let reg = registry(vec![
        wf_info(parent_wf_name, awaited_quota_parent),
        child_info,
    ]);
    let worker = build_runtime_worker("w-946-awaited-hb", 2, 1, reg);
    let handle = spawn_test_worker(Arc::clone(&worker), build_test_pool(&url));

    // No blocker: with zero prior executions for this never-before-seen
    // key, admission must succeed on the FIRST attempt.
    let final_state = wait_for_execution_state(&url, parent, "COMPLETED").await;
    worker.shutdown();
    handle.await.expect("worker join");

    assert_eq!(
        final_state.output,
        Some(serde_json::json!("awaited_child_done")),
        "the parent's spawn_child_workflow_raw().await must resolve to the \
         child's real completed output on the first attempt"
    );
    let child_row_count_sql =
        "SELECT COUNT(*)::BIGINT AS n FROM harvest_workflow_executions WHERE workflow_name = $1";
    assert_eq!(
        count_rows(&mut conn, child_row_count_sql, &[child_wf_name]).await,
        1,
        "the awaited child must be created on the first attempt despite \
         max_history_bytes(1) -- its own start event must not count against \
         the admission deciding whether to allow it"
    );
}

// ---------------------------------------------------------------------------
// Issue #1589: `persist_all_started_child_workflows`'s local-child loop
// batches children into one multi-row INSERT per table when their OWN
// `enforce_quota_admission` call is a proven no-op. That no-op case is:
// no declared policy, no active cap, or no resolved key. A child with an
// active cap keeps the original sequential insert-then-admit path
// instead. These tests are the
// direct proof that the split preserves `enforce_quota_admission`'s
// graduated admission property, and its all-or-nothing rollback, when a
// SINGLE decision mixes both groups. That mix is exactly the scenario the
// split's own safety argument depends on.
// ---------------------------------------------------------------------------

fn mixed_fan_out_parent<'a>(
    ctx: &'a WorkflowContext,
    input: serde_json::Value,
) -> Pin<Box<dyn std::future::Future<Output = Result<serde_json::Value, String>> + Send + 'a>> {
    Box::pin(async move {
        let uncapped_type = input["uncapped_type"]
            .as_str()
            .expect("input.uncapped_type must be present")
            .to_string();
        let capped_type = input["capped_type"]
            .as_str()
            .expect("input.capped_type must be present")
            .to_string();
        let capped_count = input["capped_count"].as_u64().unwrap_or(0);

        // Three uncapped (batchable) children, then N capped (sequential)
        // children sharing one quota key -- one decision, two groups.
        let mut children: Vec<(String, serde_json::Value)> = (0..3)
            .map(|i| (uncapped_type.clone(), serde_json::json!({"i": i})))
            .collect();
        for _ in 0..capped_count {
            children.push((
                capped_type.clone(),
                serde_json::json!({"tenant_id": "acme"}),
            ));
        }

        let results = ctx
            .spawn_child_workflow_fan_out_raw(children)
            .await
            .map_err(|e| e.to_string())?;
        Ok(serde_json::json!({ "results": results }))
    })
}

fn mixed_fan_out_leaf<'a>(
    _ctx: &'a WorkflowContext,
    _input: serde_json::Value,
) -> Pin<Box<dyn std::future::Future<Output = Result<serde_json::Value, String>> + Send + 'a>> {
    Box::pin(async move { Ok(serde_json::json!("leaf_done")) })
}

/// Within the cap: 3 uncapped children (batched) plus exactly 2 capped
/// children sharing one key against a cap of 2 (sequential, admitted at
/// the boundary). Both groups must be fully admitted -- the batched
/// group's existence must not depend on, or interfere with, the
/// sequential group's admission.
#[tokio::test]
async fn mixed_fan_out_admits_the_batched_group_and_exactly_caps_the_sequential_group() {
    let _serial = serial().await;
    let (url, _c) = setup_test_database_url_or_env().await;
    let mut conn = connect(&url).await;

    let parent_wf = leaked("mixed_fanout_parent_ok");
    let uncapped_wf = leaked("mixed_fanout_uncapped_ok");
    let capped_wf = leaked("mixed_fanout_capped_ok");

    let mut capped_info = wf_info(capped_wf, mixed_fan_out_leaf);
    capped_info.quota = Some(QuotaPolicy::new("tenant_id").with_max_active_executions(2));

    let reg = registry(vec![
        wf_info(parent_wf, mixed_fan_out_parent),
        wf_info(uncapped_wf, mixed_fan_out_leaf),
        capped_info,
    ]);

    let parent = start_root(
        &mut conn,
        parent_wf,
        &format!("parent-{}", Uuid::new_v4().simple()),
        serde_json::json!({
            "uncapped_type": uncapped_wf,
            "capped_type": capped_wf,
            "capped_count": 2u64,
        }),
    )
    .await;

    let worker = build_runtime_worker("w-1589-mixed-ok", 2, 1, reg);
    let handle = spawn_test_worker(Arc::clone(&worker), build_test_pool(&url));
    wait_for_execution_state(&url, parent, "COMPLETED").await;
    worker.shutdown();
    handle.await.expect("worker join");

    let count_sql =
        "SELECT COUNT(*)::BIGINT AS n FROM harvest_workflow_executions WHERE workflow_name = $1";
    assert_eq!(
        count_rows(&mut conn, count_sql, &[uncapped_wf]).await,
        3,
        "all 3 batched (uncapped) children must exist regardless of the capped group \
         sharing the same decision"
    );
    assert_eq!(
        count_rows(&mut conn, count_sql, &[capped_wf]).await,
        2,
        "both capped children must be admitted -- exactly at the cap, none over"
    );
}

/// Over the cap: 3 uncapped children (batched) plus 3 capped children
/// sharing one key against a cap of 2. The 3rd capped child's admission
/// must fail. That failure must roll back the WHOLE decision, including
/// the already-batched uncapped group, since both groups persist inside
/// the same outer transaction. The parent parks and retries rather than
/// completing with a partial fan-out.
#[tokio::test]
async fn mixed_fan_out_rolls_back_the_whole_decision_when_the_sequential_group_exceeds_cap() {
    let _serial = serial().await;
    let (url, _c) = setup_test_database_url_or_env().await;
    let mut conn = connect(&url).await;

    let parent_wf = leaked("mixed_fanout_parent_reject");
    let uncapped_wf = leaked("mixed_fanout_uncapped_reject");
    let capped_wf = leaked("mixed_fanout_capped_reject");

    let mut capped_info = wf_info(capped_wf, mixed_fan_out_leaf);
    capped_info.quota = Some(QuotaPolicy::new("tenant_id").with_max_active_executions(2));

    let reg = registry(vec![
        wf_info(parent_wf, mixed_fan_out_parent),
        wf_info(uncapped_wf, mixed_fan_out_leaf),
        capped_info,
    ]);

    let parent = start_root(
        &mut conn,
        parent_wf,
        &format!("parent-{}", Uuid::new_v4().simple()),
        serde_json::json!({
            "uncapped_type": uncapped_wf,
            "capped_type": capped_wf,
            "capped_count": 3u64, // exceeds the cap of 2 WITHIN this one decision
        }),
    )
    .await;

    let worker = build_runtime_worker("w-1589-mixed-reject", 2, 1, reg);
    let handle = spawn_test_worker(Arc::clone(&worker), build_test_pool(&url));

    // The rejection parks + backoff-retries the parent. It never
    // completes, since every retry hits the identical over-cap decision.
    // Give the worker a few cycles, then assert nothing from either group
    // ever committed.
    tokio::time::sleep(std::time::Duration::from_millis(600)).await;

    assert_eq!(
        load_execution(&mut conn, parent).await.state,
        "RUNNING",
        "the parent must stay RUNNING (parked/retrying), never completing on a \
         decision whose capped group can never be fully admitted"
    );
    let count_sql =
        "SELECT COUNT(*)::BIGINT AS n FROM harvest_workflow_executions WHERE workflow_name = $1";
    assert_eq!(
        count_rows(&mut conn, count_sql, &[uncapped_wf]).await,
        0,
        "the batched (uncapped) group's inserts must roll back too -- the whole \
         decision is one transaction"
    );
    assert_eq!(
        count_rows(&mut conn, count_sql, &[capped_wf]).await,
        0,
        "none of the over-cap capped group's children may survive a rolled-back decision"
    );

    worker.shutdown();
    handle.await.expect("worker join");
}

// ---------------------------------------------------------------------------
// Issue #946 — the child-timeout-race primitive
// (`ctx.spawn_child_workflow_timeout`, issue #779) dispatches through
// `persist_child_timeout_race` -> `insert_awaited_child_execution`. That is a
// THIRD child-spawn code path, distinct from the two above (fan-out and
// detached).
// Its own local `QuotaExceeded` catch must likewise park rather than fail
// the parent.
// ---------------------------------------------------------------------------

fn child_timeout_race_quota_parent<'a>(
    ctx: &'a WorkflowContext,
    input: serde_json::Value,
) -> Pin<Box<dyn std::future::Future<Output = Result<serde_json::Value, String>> + Send + 'a>> {
    Box::pin(async move {
        let child_type = input["child_type"]
            .as_str()
            .expect("input.child_type must be present")
            .to_string();
        // A generous 600s deadline: this test only needs to prove the CHILD
        // branch wins once quota capacity frees up, never the timeout branch.
        let outcome = ctx
            .spawn_child_workflow_timeout(
                &child_type,
                serde_json::json!({"tenant_id": "acme"}),
                std::time::Duration::from_secs(600),
            )
            .await
            .map_err(|e| e.to_string())?;
        Ok(serde_json::json!({"child_won": outcome.is_some(), "value": outcome}))
    })
}

fn child_timeout_race_quota_child<'a>(
    _ctx: &'a WorkflowContext,
    _input: serde_json::Value,
) -> Pin<Box<dyn std::future::Future<Output = Result<serde_json::Value, String>> + Send + 'a>> {
    Box::pin(async move { Ok(serde_json::json!("race_child_done")) })
}

/// A child-timeout-race child spawn (`persist_child_timeout_race` ->
/// `insert_awaited_child_execution`) whose target type's quota is at cap
/// must not terminally fail the PARENT. Same shape as the two tests above,
/// exercising the third and last distinct dispatch function that can create
/// a child execution row.
#[tokio::test]
async fn child_timeout_race_spawn_honors_target_quota_parks_parent_then_succeeds() {
    let _serial = serial().await;
    let (url, _c) = setup_test_database_url_or_env().await;
    let mut conn = connect(&url).await;

    let parent_wf_name = leaked("quota_race_parent");
    let child_wf_name = leaked("quota_race_child");

    let child_quota_policy = QuotaPolicy::new("tenant_id").with_max_active_executions(1);
    let mut child_info = wf_info(child_wf_name, child_timeout_race_quota_child);
    child_info.quota = Some(child_quota_policy);

    let blocker_guard = MetadataGuard::install_one(child_wf_name, child_quota_policy);
    let blocker = start_root(
        &mut conn,
        child_wf_name,
        &format!("blocker-{}", Uuid::new_v4().simple()),
        serde_json::json!({"tenant_id": "acme"}),
    )
    .await;
    drop(blocker_guard);
    diesel::sql_query("DELETE FROM harvest_task_queue WHERE workflow_exec_id = $1")
        .bind::<diesel::sql_types::Uuid, _>(blocker.as_uuid())
        .execute(&mut conn)
        .await
        .expect("delete blocker task row");

    let parent = start_root(
        &mut conn,
        parent_wf_name,
        &format!("parent-{}", Uuid::new_v4().simple()),
        serde_json::json!({"child_type": child_wf_name}),
    )
    .await;
    // Captured before the worker starts -- see Finding 1's identical comment
    // above.
    let parent_pre_worker_scheduled_at = task_queue_state(&mut conn, parent).await.scheduled_at;

    let reg = registry(vec![
        wf_info(parent_wf_name, child_timeout_race_quota_parent),
        child_info,
    ]);
    let worker = build_runtime_worker("w-946-race-quota", 2, 1, reg);
    let handle = spawn_test_worker(Arc::clone(&worker), build_test_pool(&url));

    // While the blocker holds the quota slot, `insert_awaited_child_execution`
    // rejects with `QuotaExceeded` inside the transaction of
    // `persist_child_timeout_race`. The whole transaction rolls back: child
    // row, timer row and parent event appends. The parent's task is parked,
    // never terminally failed.
    tokio::time::sleep(std::time::Duration::from_millis(600)).await;

    let child_row_count_sql =
        "SELECT COUNT(*)::BIGINT AS n FROM harvest_workflow_executions WHERE workflow_name = $1";

    assert_eq!(
        load_execution(&mut conn, parent).await.state,
        "RUNNING",
        "parent must stay RUNNING (parked/retrying) rather than terminally \
         failing over the child target's quota"
    );
    assert_eq!(
        count_rows(&mut conn, child_row_count_sql, &[child_wf_name]).await,
        1, // only the blocker
        "no child row should exist while the target quota is at cap"
    );

    // Issue #1227 Finding 2: same hot-spin bug as Finding 1, in the
    // child-timeout-race spawn path's local `QuotaExceeded` catch. Now routed
    // through the same bounded-backoff helper, so a completed retry cycle's
    // `scheduled_at` must sit in the future while the blocker still holds the
    // slot.
    let (retried_scheduled_at, observed_now) =
        task_scheduled_at_after_a_retry_cycle(&mut conn, parent, parent_pre_worker_scheduled_at)
            .await;
    assert!(
        retried_scheduled_at > observed_now,
        "a QuotaExceeded catch that hot-spins (park + immediate wake) never \
         advances scheduled_at into the future; the bounded-backoff requeue \
         must"
    );

    // Free the quota slot.
    mark_terminal(&mut conn, blocker, "CANCELLED").await;

    wait_for_execution_state(&url, parent, "COMPLETED").await;
    worker.shutdown();
    handle.await.expect("worker join");

    let final_state = load_execution(&mut conn, parent).await;
    assert_eq!(
        final_state.output,
        Some(serde_json::json!({"child_won": true, "value": "race_child_done"})),
        "parent's spawn_child_workflow_timeout().await must resolve on the \
         CHILD branch (not the 600s deadline) once the retry succeeds"
    );

    #[derive(diesel::QueryableByName)]
    struct ChildRow {
        #[diesel(sql_type = diesel::sql_types::Nullable<diesel::sql_types::Text>)]
        quota_key: Option<String>,
    }
    let child_row: ChildRow = diesel::sql_query(
        "SELECT quota_key FROM harvest_workflow_executions \
         WHERE workflow_name = $1 AND id != $2",
    )
    .bind::<diesel::sql_types::Text, _>(child_wf_name)
    .bind::<diesel::sql_types::Uuid, _>(blocker.as_uuid())
    .get_result(&mut conn)
    .await
    .expect("race child row must exist");

    assert_eq!(
        child_row.quota_key.as_deref(),
        Some("acme"),
        "race child row must carry the tenant key resolved from its OWN \
         declared policy"
    );
    assert_eq!(
        count_rows(&mut conn, child_row_count_sql, &[child_wf_name]).await,
        2, // the (now-cancelled) blocker + the newly-created race child
        "exactly one child should exist once quota capacity freed up"
    );
}

/// A child-timeout-race child spawn (`persist_child_timeout_race` ->
/// `insert_awaited_child_execution`) must not be wrongly rejected by its OWN
/// just-appended `ChildWorkflowStarted`/`WorkflowStarted` events. Those events
/// must not count toward the `history_bytes` admission the spawn is part of
/// (issue #946). See the section comment above
/// [`detached_child_spawn_quota_check_excludes_its_own_just_appended_history_bytes`]
/// for the full rationale.
#[tokio::test]
async fn child_timeout_race_spawn_quota_check_excludes_its_own_just_appended_history_bytes() {
    let _serial = serial().await;
    let (url, _c) = setup_test_database_url_or_env().await;
    let mut conn = connect(&url).await;

    let parent_wf_name = leaked("quota_race_hb_parent");
    let child_wf_name = leaked("quota_race_hb_child");

    let child_quota_policy = QuotaPolicy::new("tenant_id").with_max_history_bytes(1);
    let mut child_info = wf_info(child_wf_name, child_timeout_race_quota_child);
    child_info.quota = Some(child_quota_policy);

    let parent = start_root(
        &mut conn,
        parent_wf_name,
        &format!("parent-{}", Uuid::new_v4().simple()),
        serde_json::json!({"child_type": child_wf_name}),
    )
    .await;

    let reg = registry(vec![
        wf_info(parent_wf_name, child_timeout_race_quota_parent),
        child_info,
    ]);
    let worker = build_runtime_worker("w-946-race-hb", 2, 1, reg);
    let handle = spawn_test_worker(Arc::clone(&worker), build_test_pool(&url));

    // No blocker: with zero prior executions for this never-before-seen
    // key, admission must succeed on the FIRST attempt.
    let final_state = wait_for_execution_state(&url, parent, "COMPLETED").await;
    worker.shutdown();
    handle.await.expect("worker join");

    assert_eq!(
        final_state.output,
        Some(serde_json::json!({"child_won": true, "value": "race_child_done"})),
        "parent's spawn_child_workflow_timeout().await must resolve on the \
         CHILD branch on the first attempt"
    );
    let child_row_count_sql =
        "SELECT COUNT(*)::BIGINT AS n FROM harvest_workflow_executions WHERE workflow_name = $1";
    assert_eq!(
        count_rows(&mut conn, child_row_count_sql, &[child_wf_name]).await,
        1,
        "the race child must be created on the first attempt despite \
         max_history_bytes(1) -- its own start events must not count \
         against the admission deciding whether to allow it"
    );
}

fn mixed_batch_quota_noop_activity(
    _ctx: &ActivityContext,
    _input: serde_json::Value,
) -> Pin<Box<dyn std::future::Future<Output = Result<serde_json::Value, String>> + Send>> {
    Box::pin(async move { Ok(serde_json::json!({"noop": true})) })
}

fn mixed_batch_quota_parent<'a>(
    ctx: &'a WorkflowContext,
    input: serde_json::Value,
) -> Pin<Box<dyn std::future::Future<Output = Result<serde_json::Value, String>> + Send + 'a>> {
    Box::pin(async move {
        let child_type = input["child_type"]
            .as_str()
            .expect("input.child_type must be present")
            .to_string();
        // "activity x child" -- neither `extract_child_timeout_race` (child +
        // TIMER only) nor `extract_all_started_child_workflows` (every
        // command must be a child start) matches this shape. So it falls
        // through to `extract_mixed_suspension_batch` ->
        // `persist_mixed_suspension_batch` (issue #950). That is the third
        // `QuotaExceeded` catch site, which issue #1227's initial fix missed.
        let winner = ctx
            .race()
            .activity_raw(
                "mixed_batch_quota_noop_activity",
                serde_json::json!({}),
                "default",
            )
            .label("work")
            .child_workflow_raw(&child_type, serde_json::json!({"tenant_id": "acme"}))
            .label("child")
            .run()
            .await
            .map_err(|e| e.to_string())?;
        Ok(serde_json::json!({"label": winner.label}))
    })
}

fn mixed_batch_quota_child<'a>(
    _ctx: &'a WorkflowContext,
    _input: serde_json::Value,
) -> Pin<Box<dyn std::future::Future<Output = Result<serde_json::Value, String>> + Send + 'a>> {
    Box::pin(async move { Ok(serde_json::json!("mixed_child_done")) })
}

/// Issue #1227 follow-up sweep: a THIRD `worker.rs` `QuotaExceeded` catch
/// site had the identical park-then-immediately-wake hot-spin bug as the two
/// sites the issue itself named. That site is `persist_mixed_suspension_batch`,
/// reached for a heterogeneous "activity x child" suspension batch (issue
/// #950). The initial fix missed it because its own comment called it a
/// "mirror" of those two sites. Nobody checked that it actually routed
/// through the shared backoff helper.
#[tokio::test]
async fn mixed_batch_child_spawn_honors_target_quota_parks_parent_then_succeeds() {
    let _serial = serial().await;
    let (url, _c) = setup_test_database_url_or_env().await;
    let mut conn = connect(&url).await;

    let parent_wf_name = leaked("quota_mixed_batch_parent");
    let child_wf_name = leaked("quota_mixed_batch_child");

    let child_quota_policy = QuotaPolicy::new("tenant_id").with_max_active_executions(1);
    let mut child_info = wf_info(child_wf_name, mixed_batch_quota_child);
    child_info.quota = Some(child_quota_policy);

    // Occupy the ONE `max_active_executions` slot for key "acme". The
    // detached-spawn test above explains why a correct blocker needs both the
    // `MetadataGuard` install and the task-row deletion.
    let blocker_guard = MetadataGuard::install_one(child_wf_name, child_quota_policy);
    let blocker = start_root(
        &mut conn,
        child_wf_name,
        &format!("blocker-{}", Uuid::new_v4().simple()),
        serde_json::json!({"tenant_id": "acme"}),
    )
    .await;
    drop(blocker_guard);
    diesel::sql_query("DELETE FROM harvest_task_queue WHERE workflow_exec_id = $1")
        .bind::<diesel::sql_types::Uuid, _>(blocker.as_uuid())
        .execute(&mut conn)
        .await
        .expect("delete blocker task row");

    let parent = start_root(
        &mut conn,
        parent_wf_name,
        &format!("parent-{}", Uuid::new_v4().simple()),
        serde_json::json!({"child_type": child_wf_name}),
    )
    .await;
    let parent_pre_worker_scheduled_at = task_queue_state(&mut conn, parent).await.scheduled_at;

    let reg = Arc::new(HandlerRegistry::new(
        vec![
            wf_info(parent_wf_name, mixed_batch_quota_parent),
            child_info,
        ],
        vec![act_info(
            "mixed_batch_quota_noop_activity",
            mixed_batch_quota_noop_activity,
        )],
    ));
    let worker = build_runtime_worker("w-1227-mixed-batch-quota", 2, 1, reg);
    let handle = spawn_test_worker(Arc::clone(&worker), build_test_pool(&url));

    // While the blocker still holds the quota slot, `persist_mixed_suspension_batch`'s
    // attempt to start the child fails with `QuotaExceeded`. The WHOLE
    // transaction rolls back, including the co-batched activity dispatch. So
    // the parent never even reaches a parked-on-branch-completion state. It
    // stays exactly where it started, and every subsequent poll retries the
    // decision cycle.
    tokio::time::sleep(std::time::Duration::from_millis(600)).await;

    let child_row_count_sql =
        "SELECT COUNT(*)::BIGINT AS n FROM harvest_workflow_executions WHERE workflow_name = $1";

    assert_eq!(
        load_execution(&mut conn, parent).await.state,
        "RUNNING",
        "parent must stay RUNNING (parked/retrying) rather than terminally \
         failing over the child target's quota"
    );
    assert_eq!(
        count_rows(&mut conn, child_row_count_sql, &[child_wf_name]).await,
        1, // only the blocker
        "no child row should exist while the target quota is at cap"
    );

    // The regression check: a completed retry cycle's `scheduled_at` must sit
    // in the future, not be immediately claimable -- the hot-spin bug's exact
    // opposite.
    let (retried_scheduled_at, observed_now) =
        task_scheduled_at_after_a_retry_cycle(&mut conn, parent, parent_pre_worker_scheduled_at)
            .await;
    assert!(
        retried_scheduled_at > observed_now,
        "a QuotaExceeded catch that hot-spins (park + immediate wake) never \
         advances scheduled_at into the future; the bounded-backoff requeue \
         must"
    );

    // Free the quota slot.
    mark_terminal(&mut conn, blocker, "CANCELLED").await;

    wait_for_execution_state(&url, parent, "COMPLETED").await;
    worker.shutdown();
    handle.await.expect("worker join");

    assert_eq!(
        count_rows(&mut conn, child_row_count_sql, &[child_wf_name]).await,
        2, // the (now-cancelled) blocker + the newly-created child
        "exactly one child should exist once quota capacity freed up"
    );
}

/// Issue #1391: an old `mixed_signal_suspension` sentinel must not survive
/// the quota-retry backoff.
///
/// `queue::requeue_for_retry` never touched `activity_name`. A sentinel from
/// an earlier, unrelated cycle then kept matching the wake-forward arm of
/// `primary_repend_workflow_task_query`. Any unrelated wake during the
/// backoff window reset `scheduled_at` to now. This defeated the exact
/// backoff that
/// [`mixed_batch_child_spawn_honors_target_quota_parks_parent_then_succeeds`]
/// proves lands in the future.
#[tokio::test]
async fn quota_retry_backoff_survives_stale_mixed_signal_suspension_sentinel() {
    let _serial = serial().await;
    let (url, _c) = setup_test_database_url_or_env().await;
    let mut conn = connect(&url).await;

    let parent_wf_name = leaked("quota_sentinel_parent");
    let child_wf_name = leaked("quota_sentinel_child");

    let child_quota_policy = QuotaPolicy::new("tenant_id").with_max_active_executions(1);
    let mut child_info = wf_info(child_wf_name, mixed_batch_quota_child);
    child_info.quota = Some(child_quota_policy);

    // Occupy the ONE `max_active_executions` slot for key "acme". See the
    // detached-spawn test above for why this needs both the `MetadataGuard`
    // install and the task-row deletion below.
    let blocker_guard = MetadataGuard::install_one(child_wf_name, child_quota_policy);
    let blocker = start_root(
        &mut conn,
        child_wf_name,
        &format!("blocker-{}", Uuid::new_v4().simple()),
        serde_json::json!({"tenant_id": "acme"}),
    )
    .await;
    drop(blocker_guard);
    diesel::sql_query("DELETE FROM harvest_task_queue WHERE workflow_exec_id = $1")
        .bind::<diesel::sql_types::Uuid, _>(blocker.as_uuid())
        .execute(&mut conn)
        .await
        .expect("delete blocker task row");

    let parent = start_root(
        &mut conn,
        parent_wf_name,
        &format!("parent-{}", Uuid::new_v4().simple()),
        serde_json::json!({"child_type": child_wf_name}),
    )
    .await;
    let parent_pre_worker_scheduled_at = task_queue_state(&mut conn, parent).await.scheduled_at;

    // Simulate a stale sentinel from an earlier, unrelated timer+signal race
    // (issue #476/#600). This is the pre-existing-row shape issue #1391
    // describes, not one this cycle stamps itself.
    diesel::sql_query(
        "UPDATE harvest_task_queue SET activity_name = 'mixed_signal_suspension' \
         WHERE workflow_exec_id = $1 AND task_type = 'workflow'",
    )
    .bind::<diesel::sql_types::Uuid, _>(parent.as_uuid())
    .execute(&mut conn)
    .await
    .expect("stamp stale mixed_signal_suspension sentinel");

    let reg = Arc::new(HandlerRegistry::new(
        vec![
            wf_info(parent_wf_name, mixed_batch_quota_parent),
            child_info,
        ],
        vec![act_info(
            "mixed_batch_quota_noop_activity",
            mixed_batch_quota_noop_activity,
        )],
    ));
    let worker = build_runtime_worker("w-1391-sentinel-quota", 2, 1, reg);
    let handle = spawn_test_worker(Arc::clone(&worker), build_test_pool(&url));

    // While the blocker still holds the quota slot, `persist_mixed_suspension_batch`
    // rejects with `QuotaExceeded`. The whole transaction rolls back. This
    // includes any sentinel clear its own success path would have done. So
    // the pre-stamped sentinel above survives into the backoff requeue.
    tokio::time::sleep(std::time::Duration::from_millis(600)).await;

    let (retried_scheduled_at, observed_now) =
        task_scheduled_at_after_a_retry_cycle(&mut conn, parent, parent_pre_worker_scheduled_at)
            .await;
    assert!(
        retried_scheduled_at > observed_now,
        "the backoff requeue must land in the future before the wake below \
         can prove it survives"
    );

    // The regression check: an unrelated wake during the backoff window must
    // never pull `scheduled_at` backward. Before the fix, the surviving
    // sentinel matched `primary_repend_workflow_task_query`'s wake-forward
    // arm and reset `scheduled_at` to now, defeating the backoff entirely.
    //
    // This asserts `>=`, not `==`. The backoff may nearly have elapsed when
    // the wake fires. Then the worker's own poll can reclaim the row first.
    // A correct, unrelated retry cycle then moves `scheduled_at` further
    // into the future. That case must not fail this test. Only a wake
    // pulling the schedule earlier is the bug (issue #1391).
    queue::wake_workflow_task(&mut conn, parent)
        .await
        .expect("simulated unrelated wake");
    let after_wake = task_queue_state(&mut conn, parent).await;
    assert!(
        after_wake.scheduled_at >= retried_scheduled_at,
        "an unrelated wake must not pull a quota-backoff's scheduled_at \
         backward via a stale mixed_signal_suspension sentinel: before \
         wake {retried_scheduled_at}, after wake {}",
        after_wake.scheduled_at
    );

    // Free the quota slot and let the parent finish normally.
    mark_terminal(&mut conn, blocker, "CANCELLED").await;

    // This test's own sentinel stamp, polling wait, and wake round trip run
    // before this point. That is on top of the shared setup every sibling
    // quota test also pays for. That extra time can push the 10s default
    // past its budget under a resource-constrained runner. So give this
    // step a wider timeout, the same way
    // `wait_for_execution_state_with_timeout`'s own doc comment describes.
    wait_for_execution_state_with_timeout(
        &url,
        parent,
        "COMPLETED",
        std::time::Duration::from_secs(20),
    )
    .await;
    worker.shutdown();
    handle.await.expect("worker join");
}

// ---------------------------------------------------------------------------
// Success metric — the issue's own runaway-tenant scenario, driven with
// genuine concurrency (not the sequential admission loop
// `active_executions_cap_admits_exactly_n_then_rejects_the_next` already
// covers above).
// ---------------------------------------------------------------------------

/// Issue #946's success metric: tenant A bursts starts against
/// `max_active_executions=N` while tenant B operates normally.
///
/// Tenant A is capped at exactly N active executions. 100% of its overflow
/// starts receive a typed 429. Here that is the typed `QuotaExceeded` `Err`
/// that the HTTP layer maps to 429. The start success rate of tenant B stays
/// unchanged.
///
/// The test scales the issue's literal 10,000/100 down for CI runtime.
/// Admission behaviour under concurrency does not change with scale. The
/// SQL-level advisory lock and indexed count that this test exercises are
/// the same code path at any burst size. But the test drives GENUINE
/// concurrency: every attempt races every other attempt on its own
/// connection via `tokio::spawn`, not in a sequential loop.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
// `tenant_a_*`/`tenant_b_*` are parallel-named on purpose. The test is a
// side-by-side comparison of the two tenants' outcomes. Renaming them to
// satisfy the Levenshtein-distance heuristic of clippy would make the
// assertions below harder to read, not clearer.
#[allow(clippy::similar_names)]
async fn concurrent_runaway_tenant_is_capped_while_a_second_tenant_is_unaffected() {
    let _serial = serial().await;
    const CAP: usize = 20;
    const OVERFLOW_ATTEMPTS: usize = 60; // total burst >> cap, guarantees rejections
    const TENANT_B_ATTEMPTS: usize = 15; // a well-behaved sibling tenant, unaffected

    let (url, _c) = setup_test_database_url_or_env().await;
    let mut conn = connect(&url).await;

    let wf = leaked("quota_runaway");

    let policy = QuotaPolicy::new("tenant_id")
        .with_max_active_executions(u32::try_from(CAP).expect("CAP fits in u32"));
    let _guard = MetadataGuard::install_one(wf, policy);

    // Tenant A: a burst of concurrent starts, all sharing one quota key.
    let mut tasks = Vec::with_capacity(OVERFLOW_ATTEMPTS + TENANT_B_ATTEMPTS);
    for _ in 0..OVERFLOW_ATTEMPTS {
        let url = url.clone();
        tasks.push(tokio::spawn(async move {
            let mut conn = connect(&url).await;
            let workflow_id = format!("wid-{}", Uuid::new_v4().simple());
            try_start(
                &mut conn,
                wf,
                &workflow_id,
                serde_json::json!({"tenant_id": "runaway-tenant"}),
            )
            .await
            .1
        }));
    }
    // Tenant B: a small, well-behaved concurrent burst on a DIFFERENT quota
    // key of the SAME workflow type. It interleaves with tenant A's storm.
    // So it genuinely races the saturated key rather than running before or
    // after it.
    for _ in 0..TENANT_B_ATTEMPTS {
        let url = url.clone();
        tasks.push(tokio::spawn(async move {
            let mut conn = connect(&url).await;
            let workflow_id = format!("wid-{}", Uuid::new_v4().simple());
            try_start(
                &mut conn,
                wf,
                &workflow_id,
                serde_json::json!({"tenant_id": "well-behaved-tenant"}),
            )
            .await
            .1
        }));
    }

    let mut tenant_a_ok = 0usize;
    let mut tenant_a_rejected = 0usize;
    let mut tenant_b_ok = 0usize;
    let mut tenant_b_rejected = 0usize;
    for (i, task) in tasks.into_iter().enumerate() {
        let outcome = task.await.expect("spawned start task must not panic");
        let is_tenant_a = i < OVERFLOW_ATTEMPTS;
        match outcome {
            Ok(_) => {
                if is_tenant_a {
                    tenant_a_ok += 1;
                } else {
                    tenant_b_ok += 1;
                }
            }
            Err(HarvestError::QuotaExceeded {
                key,
                resource,
                limit,
                ..
            }) => {
                assert_eq!(
                    resource,
                    QuotaResource::ActiveExecutions,
                    "the only declared cap is active_executions"
                );
                assert_eq!(limit, u64::try_from(CAP).expect("CAP fits in u64"));
                if is_tenant_a {
                    assert_eq!(key, "runaway-tenant");
                    tenant_a_rejected += 1;
                } else {
                    // Tenant B never has its own key's policy saturated. A
                    // rejection here would prove cross-tenant bleed. The
                    // assertions below rule that out independently via
                    // `tenant_b_ok == TENANT_B_ATTEMPTS`.
                    tenant_b_rejected += 1;
                }
            }
            Err(e) => panic!("unexpected error kind: {e:?}"),
        }
    }

    // 100% of tenant A's overflow burst was either admitted (up to the cap)
    // or received the typed rejection. Nothing was silently dropped or got a
    // generic 500-class error.
    assert_eq!(
        tenant_a_ok + tenant_a_rejected,
        OVERFLOW_ATTEMPTS,
        "every tenant-A attempt must resolve to exactly one of admitted/rejected"
    );
    assert_eq!(
        tenant_a_ok, CAP,
        "tenant A must be capped at EXACTLY the declared limit, not fewer \
         (a false rejection under contention) and not more (a lost-update \
         race past the advisory-lock admission check)"
    );
    assert_eq!(
        tenant_a_rejected,
        OVERFLOW_ATTEMPTS - CAP,
        "every overflow start beyond the cap must receive the typed 429-mapped rejection"
    );

    // Tenant A's concurrent saturation leaves tenant B's success rate
    // completely unaffected. The issue's success metric requires this
    // isolation. Tenant B uses a different key on the same workflow type, not
    // merely a different workflow type. So this proves key-level isolation
    // under real contention, not just type-level isolation.
    assert_eq!(
        tenant_b_ok, TENANT_B_ATTEMPTS,
        "tenant B (a different quota key) must see a 100% success rate \
         while tenant A's key is saturated by a concurrent burst"
    );
    assert_eq!(tenant_b_rejected, 0);

    // The persisted state agrees with the in-flight admission decisions:
    // "capped, not merely slowed". This is the sequential test's own
    // invariant, now proven under genuine concurrent contention.
    assert_eq!(
        active_count(&mut conn, wf, "runaway-tenant").await,
        i64::try_from(CAP).expect("CAP fits in i64")
    );
    assert_eq!(
        active_count(&mut conn, wf, "well-behaved-tenant").await,
        i64::try_from(TENANT_B_ATTEMPTS).expect("TENANT_B_ATTEMPTS fits in i64")
    );
}

// ---------------------------------------------------------------------------
// Issue #946 regression: `replace_execution` is a SECOND row-creation branch
// inside the transaction of `start_or_load_workflow_execution_collect`.
// `AllowDuplicateFailedOnly`, `TerminateIfRunning` or a conflict-driven
// `Terminate` reach it. It originally bypassed quota enforcement entirely.
// Every test above exercises only the `on_conflict_do_nothing()`
// fresh-insert branch (via `AllowDuplicate`, the default reuse policy).
// None of them would have caught this. Each test below targets exactly one
// of the three `replace_execution` call sites. Each would have FAILED
// before the fix: the replace silently succeeded instead of being rejected.
// ---------------------------------------------------------------------------

/// Site 2: `AllowDuplicateFailedOnly` over a FAILED prior.
///
/// Resurrecting a terminal row into a fresh ACTIVE execution is a pure net
/// **+1** to the key's active population. The terminal prior contributed
/// zero before the replace, so nothing offsets the new row. Loop this across
/// N distinct `workflow_id`s, each with its own already-failed prior. That
/// is the concrete vector to "accumulate unbounded active executions well
/// past the declared cap".
#[tokio::test]
async fn replace_execution_allow_duplicate_failed_only_enforces_quota_on_resurrection() {
    let _serial = serial().await;
    let (url, _c) = setup_test_database_url_or_env().await;
    let mut conn = connect(&url).await;
    let wf = leaked("quota_replace_afo");

    // 1. No quota policy installed yet -- an unconstrained start, then a
    //    terminal failure (an ordinary completed-with-failure run).
    let workflow_id = format!("wid-{}", Uuid::new_v4().simple());
    let (exec_id, outcome) = try_start(
        &mut conn,
        wf,
        &workflow_id,
        serde_json::json!({"tenant_id": "t1"}),
    )
    .await;
    outcome.expect("initial start (no policy yet) must succeed");
    mark_terminal(&mut conn, exec_id, "FAILED").await;

    // 2. NOW install a quota policy whose cap is ALREADY saturated by an
    //    unrelated execution with a distinct `workflow_id`. So any further
    //    active admission for key "t1" must be rejected. That includes a
    //    resurrection of the just-failed row above.
    let policy = QuotaPolicy::new("tenant_id").with_max_active_executions(1);
    let _guard = MetadataGuard::install_one(wf, policy);
    start_ok(&mut conn, wf, serde_json::json!({"tenant_id": "t1"})).await;
    assert_eq!(active_count(&mut conn, wf, "t1").await, 1);

    // 3. Before the quota fix, `replace_execution` (reached here via
    //    `AllowDuplicateFailedOnly` over a FAILED prior) never called
    //    `enforce_quota_admission` at all. This would have silently
    //    resurrected the failed row into a fresh ACTIVE execution.
    let exec_id2 = ExecutionId::new();
    let mut p = params(
        wf,
        &workflow_id,
        exec_id2,
        serde_json::json!({"tenant_id": "t1"}),
    );
    p.reuse_policy = WorkflowIdReusePolicy::AllowDuplicateFailedOnly;
    let outcome2 = start_or_load_workflow_execution(&mut conn, p, None).await;

    let err = outcome2.expect_err(
        "resurrecting a FAILED row into a fresh active execution must still \
         be quota-checked, exactly like any other admission",
    );
    assert_quota_exceeded(&err, wf, "t1", QuotaResource::ActiveExecutions, 1, |c| {
        c == 1
    });

    // Rolled back atomically: no phantom row for the rejected attempt, the
    // original row is STILL FAILED (never resurrected), and the key's
    // active population is untouched.
    assert_no_execution_row(&mut conn, exec_id2).await;
    assert_eq!(row_state(&mut conn, exec_id).await, "FAILED");
    assert_eq!(active_count(&mut conn, wf, "t1").await, 1);
}

/// Site 3: `TerminateIfRunning` over a genuinely TERMINAL prior, e.g.
/// COMPLETED.
///
/// This is the identical bypass shape as Site 2 above. Here the OTHER reuse
/// policy routes a terminal existing row into `replace_execution`.
#[tokio::test]
async fn replace_execution_terminate_if_running_enforces_quota_over_a_terminal_prior() {
    let _serial = serial().await;
    let (url, _c) = setup_test_database_url_or_env().await;
    let mut conn = connect(&url).await;
    let wf = leaked("quota_replace_tir_terminal");

    let workflow_id = format!("wid-{}", Uuid::new_v4().simple());
    let (exec_id, outcome) = try_start(
        &mut conn,
        wf,
        &workflow_id,
        serde_json::json!({"tenant_id": "t1"}),
    )
    .await;
    outcome.expect("initial start (no policy yet) must succeed");
    mark_terminal(&mut conn, exec_id, "COMPLETED").await;

    let policy = QuotaPolicy::new("tenant_id").with_max_active_executions(1);
    let _guard = MetadataGuard::install_one(wf, policy);
    start_ok(&mut conn, wf, serde_json::json!({"tenant_id": "t1"})).await;
    assert_eq!(active_count(&mut conn, wf, "t1").await, 1);

    // Before the quota fix, `replace_execution` (reached here via
    // `TerminateIfRunning` over a terminal COMPLETED prior) never called
    // `enforce_quota_admission`.
    let exec_id2 = ExecutionId::new();
    let mut p = params(
        wf,
        &workflow_id,
        exec_id2,
        serde_json::json!({"tenant_id": "t1"}),
    );
    p.reuse_policy = WorkflowIdReusePolicy::TerminateIfRunning;
    let outcome2 = start_or_load_workflow_execution(&mut conn, p, None).await;

    let err = outcome2.expect_err(
        "TerminateIfRunning over a terminal (COMPLETED) prior must still be \
         quota-checked when it creates a fresh active execution",
    );
    assert_quota_exceeded(&err, wf, "t1", QuotaResource::ActiveExecutions, 1, |c| {
        c == 1
    });

    assert_no_execution_row(&mut conn, exec_id2).await;
    assert_eq!(row_state(&mut conn, exec_id).await, "COMPLETED");
    assert_eq!(active_count(&mut conn, wf, "t1").await, 1);
}

/// Site 1: `ActiveConflictBehavior::Terminate` over an existing
/// RUNNING/PAUSED row.
///
/// Unlike Sites 2/3, replacing an ALREADY-active row is a quota-**neutral**
/// swap for the SAME key: the old row's -1 offsets the new row's +1. So the
/// real bypass here is not a loop against one stable `workflow_id`. It is
/// the request's resolved key CHANGING between the original start and the
/// `TerminateIfRunning` replace call. Before the fix, a caller could grow an
/// ALREADY-SATURATED key's population this way. It retargeted an unrelated,
/// still-running execution at that key via `TerminateIfRunning`. No quota
/// check ran anywhere in the path.
#[tokio::test]
async fn replace_execution_terminate_if_running_enforces_the_new_requests_resolved_key() {
    let _serial = serial().await;
    let (url, _c) = setup_test_database_url_or_env().await;
    let mut conn = connect(&url).await;
    let wf = leaked("quota_replace_tir_crosskey");

    let policy = QuotaPolicy::new("tenant_id").with_max_active_executions(1);
    let _guard = MetadataGuard::install_one(wf, policy);

    // Saturate "victim-tenant"'s cap of 1 via an unrelated, distinct
    // `workflow_id`.
    start_ok(
        &mut conn,
        wf,
        serde_json::json!({"tenant_id": "victim-tenant"}),
    )
    .await;
    assert_eq!(active_count(&mut conn, wf, "victim-tenant").await, 1);

    // A SEPARATE, still-RUNNING execution E, originally started under a
    // DIFFERENT key ("attacker-tenant") that is itself exactly at its own
    // (unrelated) cap of 1.
    let workflow_id_e = format!("wid-{}", Uuid::new_v4().simple());
    let (exec_id_e, outcome_e) = try_start(
        &mut conn,
        wf,
        &workflow_id_e,
        serde_json::json!({"tenant_id": "attacker-tenant"}),
    )
    .await;
    outcome_e.expect("E must start under its own, unsaturated key");
    assert_eq!(active_count(&mut conn, wf, "attacker-tenant").await, 1);

    // Now re-target E's SAME `workflow_id` with `TerminateIfRunning`, but
    // this request body resolves to "victim-tenant" -- the
    // ALREADY-SATURATED key. Before the quota fix, `replace_execution`
    // (`ActiveConflictBehavior::Terminate`) never called
    // `enforce_quota_admission`. So E would have been silently sealed and
    // replaced by a fresh execution counted against "victim-tenant". That
    // grows the population of that key to 2, past its declared cap of 1.
    let exec_id_e2 = ExecutionId::new();
    let mut p = params(
        wf,
        &workflow_id_e,
        exec_id_e2,
        serde_json::json!({"tenant_id": "victim-tenant"}),
    );
    p.reuse_policy = WorkflowIdReusePolicy::TerminateIfRunning;
    let outcome2 = start_or_load_workflow_execution(&mut conn, p, None).await;

    let err = outcome2.expect_err(
        "a TerminateIfRunning replace that resolves to an ALREADY-saturated \
         key must be rejected, exactly like a fresh admission would be",
    );
    assert_quota_exceeded(
        &err,
        wf,
        "victim-tenant",
        QuotaResource::ActiveExecutions,
        1,
        |c| c == 1,
    );

    // The rejection rolled back atomically. No phantom row exists for the
    // failed attempt. E is STILL RUNNING under its original key and was
    // never sealed. The whole `replace_execution` call, seal step included,
    // rolled back with the failed quota check. Both keys' active populations
    // are untouched.
    assert_no_execution_row(&mut conn, exec_id_e2).await;
    assert_eq!(row_state(&mut conn, exec_id_e).await, "RUNNING");
    assert_eq!(active_count(&mut conn, wf, "victim-tenant").await, 1);
    assert_eq!(active_count(&mut conn, wf, "attacker-tenant").await, 1);
}

/// The fix must not over-reject.
///
/// A `replace_execution` admission still succeeds normally when the resolved
/// key is well under its cap (Site 2). A quota-**neutral** same-key refresh
/// (Site 1) succeeds even when the key is already exactly at its cap, since
/// it is a net-zero swap.
#[tokio::test]
async fn replace_execution_paths_still_succeed_when_not_over_cap() {
    let _serial = serial().await;
    let (url, _c) = setup_test_database_url_or_env().await;
    let mut conn = connect(&url).await;
    let wf = leaked("quota_replace_under_cap");

    let policy = QuotaPolicy::new("tenant_id").with_max_active_executions(2);
    let _guard = MetadataGuard::install_one(wf, policy);

    // AllowDuplicateFailedOnly over a FAILED prior, well under cap.
    let wid1 = format!("wid-{}", Uuid::new_v4().simple());
    let (exec1, o1) = try_start(
        &mut conn,
        wf,
        &wid1,
        serde_json::json!({"tenant_id": "roomy"}),
    )
    .await;
    o1.expect("initial start");
    mark_terminal(&mut conn, exec1, "FAILED").await;

    let exec1b = ExecutionId::new();
    let mut p1 = params(wf, &wid1, exec1b, serde_json::json!({"tenant_id": "roomy"}));
    p1.reuse_policy = WorkflowIdReusePolicy::AllowDuplicateFailedOnly;
    start_or_load_workflow_execution(&mut conn, p1, None)
        .await
        .expect("a replace well under cap must still succeed -- the fix must not over-reject");
    assert_eq!(active_count(&mut conn, wf, "roomy").await, 1);

    // TerminateIfRunning over a RUNNING existing row. First bring the key to
    // EXACTLY its cap. Then a same-key refresh at the cap boundary must still
    // succeed, since it is net-zero on the active count.
    let wid2 = format!("wid-{}", Uuid::new_v4().simple());
    let (_exec2, o2) = try_start(
        &mut conn,
        wf,
        &wid2,
        serde_json::json!({"tenant_id": "roomy"}),
    )
    .await;
    o2.expect("initial start");
    assert_eq!(active_count(&mut conn, wf, "roomy").await, 2);

    let exec2b = ExecutionId::new();
    let mut p2 = params(wf, &wid2, exec2b, serde_json::json!({"tenant_id": "roomy"}));
    p2.reuse_policy = WorkflowIdReusePolicy::TerminateIfRunning;
    start_or_load_workflow_execution(&mut conn, p2, None)
        .await
        .expect("a same-key refresh replace must succeed -- it is net-zero on active count");
    assert_eq!(active_count(&mut conn, wf, "roomy").await, 2);
}

/// Issue #946: `history_bytes`, not just `active_executions`, must be
/// exempted for the row a `TerminateIfRunning` replace is about to seal. This
/// applies specifically on Site 1: the `ActiveConflictBehavior::Terminate`
/// path over a RUNNING/PAUSED existing row. Before the fix, that path went
/// through the pre-check-cancel shortcut. After it, the path is the atomic
/// `inline_cancel` + `replace_execution` fallthrough.
///
/// Before the fix, `enforce_quota_before_terminate_pre_check` subtracted the
/// existing row's own contribution from `usage.active_executions` only,
/// never from `usage.history_bytes`. So a same-key refresh under a tight
/// `max_history_bytes` cap would be WRONGLY REJECTED once the replaced row
/// had ANY history of its own. Yet that row is about to be sealed out of
/// existence and adds nothing to the key's population going forward. The
/// fix routes quota-governed keys through the atomic `inline_cancel` +
/// `replace_execution` path instead, which closes this for free. That path
/// seals the existing row to CANCELLED *before* `enforce_quota_admission`
/// runs. So the `active` CTE of `QUOTA_USAGE_SQL` excludes the row from
/// EVERY resource it scopes by state, `active_executions` and
/// `history_bytes` alike. Neither needs special-cased exemption logic.
#[tokio::test]
async fn replace_execution_terminate_if_running_exempts_the_replaced_runs_own_history_bytes() {
    let _serial = serial().await;
    let (url, _c) = setup_test_database_url_or_env().await;
    let mut conn = connect(&url).await;
    let wf = leaked("quota_replace_tir_history_bytes");

    // A 1-byte cap: any single row's own `WorkflowStarted` event already
    // exceeds it, as in `history_bytes_cap_rejects_once_exceeded`. So this
    // key is "under cap" only while it has zero RUNNING/PAUSED rows of its
    // own.
    let policy = QuotaPolicy::new("tenant_id").with_max_history_bytes(1);
    let _guard = MetadataGuard::install_one(wf, policy);

    let workflow_id = format!("wid-{}", Uuid::new_v4().simple());
    let (exec_id, outcome) = try_start(
        &mut conn,
        wf,
        &workflow_id,
        serde_json::json!({"tenant_id": "acme"}),
    )
    .await;
    outcome.expect("the FIRST start for a key must succeed: usage is zero before it exists");
    assert_eq!(active_count(&mut conn, wf, "acme").await, 1);

    // Sanity check that the trap is real. A FRESH, unrelated `workflow_id`
    // under the SAME key is rejected on `history_bytes` alone. So the first
    // row's own recorded history genuinely breaches the cap. The same-key
    // replace below is then not vacuously "under cap the whole time".
    let (_unrelated_exec, unrelated_outcome) = try_start(
        &mut conn,
        wf,
        &format!("wid-{}", Uuid::new_v4().simple()),
        serde_json::json!({"tenant_id": "acme"}),
    )
    .await;
    let unrelated_err = unrelated_outcome.expect_err(
        "an UNRELATED fresh start under the same key must be rejected on history_bytes",
    );
    assert_quota_exceeded(
        &unrelated_err,
        wf,
        "acme",
        QuotaResource::HistoryBytes,
        1,
        |c| c >= 1,
    );

    // Now replace the SAME row via `TerminateIfRunning` (Site 1 -- the
    // existing row is still RUNNING at this point). Before the fix,
    // this would ALSO have been wrongly rejected on `history_bytes`, since
    // the pre-check helper only exempted `active_executions`. After the
    // fix, the existing row is sealed to CANCELLED before the quota check
    // runs, so it (and its history) is excluded entirely.
    let exec_id2 = ExecutionId::new();
    let mut p = params(
        wf,
        &workflow_id,
        exec_id2,
        serde_json::json!({"tenant_id": "acme"}),
    );
    p.reuse_policy = WorkflowIdReusePolicy::TerminateIfRunning;
    let outcome2 = start_or_load_workflow_execution(&mut conn, p, None).await;

    outcome2.expect(
        "a same-key TerminateIfRunning replace must succeed: the row being \
         replaced -- and its own history -- must be excluded from the \
         history_bytes check, not just active_executions",
    );
    // The `inline_cancel` step appends a `WorkflowCancelled` event and sets
    // CANCELLED first. Then `replace_execution` unconditionally seals the
    // SAME row to CONTINUED_AS_NEW. Its own doc comment says: "existing is
    // already sealed above (CONTINUED_AS_NEW) by the time this runs". That
    // is the final observable state of the atomic `inline_cancel` +
    // `replace_execution` sequence, pre-existing and unrelated to this fix.
    // Either state excludes the row from `state IN ('RUNNING', 'PAUSED')`.
    // That is all that matters for the quota exemption this test proves.
    assert_eq!(row_state(&mut conn, exec_id).await, "CONTINUED_AS_NEW");
    assert_eq!(row_state(&mut conn, exec_id2).await, "RUNNING");
    assert_eq!(active_count(&mut conn, wf, "acme").await, 1);
}

/// A workflow-level retry (issue #523) continuation must NOT be silently
/// dropped by a per-tenant quota that has since filled up (issue #946).
///
/// The `start_or_load_workflow_execution_collect` function already exempts a
/// retry continuation from the admission gate (`gate: None`). It also
/// exempts it from concurrency-supersede (`concurrency_on_conflict: Defer`).
/// The explicit rationale is "in-flight continuation, not a fresh
/// admission". Quota enforcement must follow the same rule. Otherwise a
/// legitimate retry with attempts remaining can be permanently, silently
/// skipped once the tenant's quota is at cap. That defeats the workflow's
/// configured retry policy with no error surfaced anywhere. The retry
/// driver in `worker.rs` only `tracing::warn!`s and gives up on any `Err`.
///
/// This test also proves that the exemption is scoped correctly. A genuinely
/// FRESH start for the SAME over-cap key is still rejected, so the retry
/// exemption is not a blanket bypass. The retry's row is still tagged with
/// `quota_key` for future usage accounting. Only this one admission skips
/// the check against it.
#[tokio::test]
async fn active_executions_cap_does_not_block_a_workflow_level_retry_continuation() {
    let _serial = serial().await;
    let (url, _c) = setup_test_database_url_or_env().await;
    let mut conn = connect(&url).await;
    let wf = leaked("quota_retry_exemption");

    let policy = QuotaPolicy::new("tenant_id").with_max_active_executions(1);
    let _guard = MetadataGuard::install_one(wf, policy);

    let input = serde_json::json!({"tenant_id": "acme"});

    // Fill the cap: one active execution for tenant "acme".
    start_ok(&mut conn, wf, input.clone()).await;
    assert_eq!(active_count(&mut conn, wf, "acme").await, 1);

    // A genuinely FRESH start for the same over-cap key is still rejected --
    // the retry exemption below must not become a blanket bypass.
    let (_fresh_id, fresh_outcome) = try_start(
        &mut conn,
        wf,
        &format!("wid-fresh-{}", Uuid::new_v4().simple()),
        input.clone(),
    )
    .await;
    let fresh_err =
        fresh_outcome.expect_err("a genuinely fresh start over the cap must still be rejected");
    assert_quota_exceeded(
        &fresh_err,
        wf,
        "acme",
        QuotaResource::ActiveExecutions,
        1,
        |c| c == 1,
    );

    // A workflow-level retry continuation for the SAME over-cap tenant key
    // must succeed despite the cap. Only one call site in the whole engine
    // sets `retry_of_exec_id` to `Some`: the retry driver in `worker.rs`. So
    // setting it here is a faithful stand-in for a real retry.
    let retry_exec_id = ExecutionId::new();
    let retry_workflow_id = format!("wid-retry-{}", Uuid::new_v4().simple());
    let mut retry_params = params(wf, &retry_workflow_id, retry_exec_id, input);
    retry_params.retry_of_exec_id = Some(Uuid::new_v4());
    retry_params.workflow_attempt = 2;

    let retry_outcome = start_or_load_workflow_execution(&mut conn, retry_params, None).await;
    retry_outcome.unwrap_or_else(|e| {
        panic!(
            "a workflow-level retry continuation must not be blocked by a \
             quota at cap for its tenant key, got {e:?}"
        )
    });

    // The retry's own row is still tagged for FUTURE usage accounting. Only
    // this one admission was exempt from enforcement, not the key
    // resolution and tagging.
    let retry_row = load_execution(&mut conn, retry_exec_id).await;
    assert_eq!(
        retry_row.quota_key.as_deref(),
        Some("acme"),
        "a retry-exempt admission must still stamp quota_key for later accounting"
    );

    // The key's active population is now 2 (the original + the retry). That
    // is genuinely over the declared cap of 1. The exemption let this
    // in-flight continuation exceed the cap, exactly as intended.
    assert_eq!(active_count(&mut conn, wf, "acme").await, 2);
}

// ---------------------------------------------------------------------------
// Resolved quota-key length bound (issue #946: "bound resolved quota keys
// before indexing them")
// ---------------------------------------------------------------------------
//
// `key_expr` is an author-declared, trusted dot-path. But the VALUE it
// resolves to comes straight from caller-controlled workflow input. Nothing
// else bounds it before it reaches the INDEXED `quota_key` column on
// `harvest_workflow_executions`. So admission must reject an oversized
// resolved key cleanly, before any DB write. Otherwise a raw Postgres "index
// row size exceeds maximum for index" error could surface as an unhandled
// `500`.

/// The money test: a resolved key longer than [`MAX_QUOTA_KEY_BYTES`] is
/// rejected with a typed [`HarvestError::PayloadTooLarge`].
///
/// It is never an uncontrolled database error. The rejection rolls back
/// atomically, exactly like a resource-cap rejection (AC4). No phantom
/// execution or task-queue row survives it.
#[tokio::test]
async fn oversized_resolved_quota_key_is_rejected_before_any_db_write() {
    let _serial = serial().await;
    let (url, _c) = setup_test_database_url_or_env().await;
    let mut conn = connect(&url).await;
    let wf = leaked("quota_key_length_oversized");

    // A generous resource cap -- the rejection below must be attributable to
    // the KEY LENGTH bound, not the active-executions count.
    let policy = QuotaPolicy::new("tenant_id").with_max_active_executions(1000);
    let _guard = MetadataGuard::install_one(wf, policy);

    let oversized_tenant_id = "x".repeat(usize::try_from(MAX_QUOTA_KEY_BYTES).expect("small") + 1);
    let (rejected_id, outcome) = try_start(
        &mut conn,
        wf,
        &format!("wid-{}", Uuid::new_v4().simple()),
        serde_json::json!({"tenant_id": oversized_tenant_id}),
    )
    .await;

    let err = outcome.expect_err(
        "a resolved quota key over the length bound must be rejected, not silently indexed",
    );
    match &err {
        HarvestError::PayloadTooLarge {
            kind,
            observed_bytes,
            cap_bytes,
            workflow_type,
            activity_name,
        } => {
            assert_eq!(*kind, PayloadKind::QuotaKey);
            assert_eq!(*observed_bytes, MAX_QUOTA_KEY_BYTES + 1);
            assert_eq!(*cap_bytes, MAX_QUOTA_KEY_BYTES);
            assert_eq!(workflow_type, wf);
            assert_eq!(*activity_name, None);
        }
        other => {
            panic!("expected HarvestError::PayloadTooLarge{{kind: QuotaKey, ..}}, got {other:?}")
        }
    }

    // Never a silent aliasing/truncation -- and never a phantom row either.
    assert_no_execution_row(&mut conn, rejected_id).await;
    assert_no_task_row(&mut conn, rejected_id).await;
}

/// The bound itself must be admissible end to end through the real admission
/// path.
///
/// The unit tests in `quota.rs` already cover the pure `quota_key_over_cap`
/// helper in isolation. Only a key STRICTLY over [`MAX_QUOTA_KEY_BYTES`] is
/// rejected.
#[tokio::test]
async fn quota_key_exactly_at_the_length_bound_is_admitted() {
    let _serial = serial().await;
    let (url, _c) = setup_test_database_url_or_env().await;
    let mut conn = connect(&url).await;
    let wf = leaked("quota_key_length_at_bound");

    let policy = QuotaPolicy::new("tenant_id").with_max_active_executions(1000);
    let _guard = MetadataGuard::install_one(wf, policy);

    let exact_tenant_id = "x".repeat(usize::try_from(MAX_QUOTA_KEY_BYTES).expect("small"));
    assert_eq!(exact_tenant_id.len() as u64, MAX_QUOTA_KEY_BYTES);

    let exec_id = start_ok(
        &mut conn,
        wf,
        serde_json::json!({"tenant_id": exact_tenant_id.clone()}),
    )
    .await;

    let row = load_execution(&mut conn, exec_id).await;
    assert_eq!(row.quota_key.as_deref(), Some(exact_tenant_id.as_str()));
}

// ---------------------------------------------------------------------------
// Issue #946 — "Validate cross-type continuation quota keys before
// insertion". This mirrors
// `oversized_resolved_quota_key_is_rejected_before_any_db_write` above for
// the CROSS-TYPE `continue_as_new_as_type` path. That path is the
// successor-key bound check of `persist_workflow_continue_as_new`. It
// resolves the key against the TARGET type's own declared policy and the
// FRESH successor input. The other oversized-key test in this file drives
// the fresh-admission path directly instead.
// ---------------------------------------------------------------------------

fn oversized_key_phase_one<'a>(
    ctx: &'a WorkflowContext,
    input: serde_json::Value,
) -> Pin<Box<dyn std::future::Future<Output = Result<serde_json::Value, String>> + Send + 'a>> {
    Box::pin(async move {
        let target = input["next_type"]
            .as_str()
            .expect("input.next_type must be present")
            .to_string();
        let oversized_tenant_id = input["oversized_tenant_id"]
            .as_str()
            .expect("input.oversized_tenant_id must be present")
            .to_string();
        let target: &'static str = Box::leak(target.into_boxed_str());
        ctx.continue_as_new_as_type(
            target,
            serde_json::json!({"tenant_id": oversized_tenant_id}),
        )
        .await
        .map_err(|e| e.to_string())?;
        unreachable!("continue_as_new_as_type suspends the run and never resolves");
    })
}

/// A cross-type continuation with an oversized successor quota key must be
/// rejected before the successor row is ever inserted.
///
/// The key resolves against the TARGET type's own declared policy and the
/// FRESH successor input, and exceeds [`MAX_QUOTA_KEY_BYTES`]. The
/// PREDECESSOR then fails terminally with the exact typed
/// <code>[HarvestError::PayloadTooLarge]{kind: QuotaKey, ..}</code> shape.
/// It is never a silent truncation/aliasing. It is never a raw Postgres
/// index-size error that surfaces as an unhandled worker crash. The test is
/// worker-driven end to end, like the harness of
/// `continue_as_new_cross_type_re_resolves_quota_key`.
#[tokio::test]
async fn continue_as_new_cross_type_oversized_quota_key_is_rejected() {
    let _serial = serial().await;
    let (url, _c) = setup_test_database_url_or_env().await;
    let mut conn = connect(&url).await;

    let phase1 = leaked("quota_can_oversized_from");
    let phase2 = leaked("quota_can_oversized_to");
    let workflow_id = format!("sub-{}", Uuid::new_v4().simple());

    let oversized_tenant_id = "x".repeat(usize::try_from(MAX_QUOTA_KEY_BYTES).expect("small") + 1);

    let predecessor = start_root(
        &mut conn,
        phase1,
        &workflow_id,
        serde_json::json!({
            "next_type": phase2,
            "oversized_tenant_id": oversized_tenant_id,
        }),
    )
    .await;

    // A generous resource cap on the TARGET type. The rejection below must
    // come from the KEY LENGTH bound, not any active-executions count. This
    // mirrors `oversized_resolved_quota_key_is_rejected_before_any_db_write`.
    let mut target = wf_info(phase2, phase_two);
    target.quota = Some(QuotaPolicy::new("tenant_id").with_max_active_executions(1000));

    let reg = registry(vec![wf_info(phase1, oversized_key_phase_one), target]);
    let worker = build_runtime_worker("w-946-cross-type-oversized", 2, 1, reg);
    let handle = spawn_test_worker(Arc::clone(&worker), build_test_pool(&url));
    let failed = wait_for_execution_state(&url, predecessor, "FAILED").await;
    worker.shutdown();
    handle.await.expect("worker join");

    let error = failed
        .error
        .expect("a terminal failure must carry an error");
    assert!(
        error.contains(phase2) && error.contains("QuotaKey"),
        "the failure must name the target type and the QuotaKey payload kind, got {error}"
    );

    // No continue-as-new was ever recorded on the predecessor -- the bound
    // check runs BEFORE any event/row is persisted.
    let history = load_history_from_url(&url, predecessor).await;
    assert!(
        !history
            .events
            .iter()
            .any(|e| matches!(e, WorkflowEvent::WorkflowContinuedAsNew { .. })),
        "a rejected cross-type transition must record no WorkflowContinuedAsNew"
    );

    // No successor row of the target type exists at all.
    let successor_count_sql =
        "SELECT COUNT(*)::BIGINT AS n FROM harvest_workflow_executions WHERE workflow_name = $1";
    assert_eq!(
        count_rows(&mut conn, successor_count_sql, &[phase2]).await,
        0,
        "a rejected cross-type transition must create no successor row"
    );
}

/// Spawns an awaited child of `input.child_type` with the oversized tenant
/// of `input.oversized_tenant_id`.
fn oversized_key_child_parent<'a>(
    ctx: &'a WorkflowContext,
    input: serde_json::Value,
) -> Pin<Box<dyn std::future::Future<Output = Result<serde_json::Value, String>> + Send + 'a>> {
    Box::pin(async move {
        let child_type = input["child_type"]
            .as_str()
            .expect("input.child_type must be present")
            .to_string();
        let oversized_tenant_id = input["oversized_tenant_id"]
            .as_str()
            .expect("input.oversized_tenant_id must be present")
            .to_string();
        ctx.spawn_child_workflow_raw(
            &child_type,
            serde_json::json!({ "tenant_id": oversized_tenant_id }),
        )
        .await
        .map_err(|e| e.to_string())
    })
}

/// A child whose quota key is over its cap fails its parent.
///
/// The key resolves against the declared policy of the child type. The
/// persist of the spawn refuses it with the typed `PayloadTooLarge` error
/// before any child row exists. The worker then fails the parent terminally
/// with that error, once, and the parent history records no child start. SQLite twins:
/// `an_inline_child_with_an_oversized_quota_key_fails_the_parent` and
/// `a_child_of_a_decider_only_type_with_an_oversized_quota_key_fails_as_inline`.
#[tokio::test]
async fn a_child_with_an_oversized_quota_key_fails_the_parent() {
    let _serial = serial().await;
    let (url, _c) = setup_test_database_url_or_env().await;
    let mut conn = connect(&url).await;

    let parent_wf_name = leaked("quota_child_oversized_parent");
    let child_wf_name = leaked("quota_child_oversized_child");
    let oversized_tenant_id = "x".repeat(usize::try_from(MAX_QUOTA_KEY_BYTES).expect("small") + 1);

    let parent = start_root(
        &mut conn,
        parent_wf_name,
        &format!("parent-{}", Uuid::new_v4().simple()),
        serde_json::json!({
            "child_type": child_wf_name,
            "oversized_tenant_id": oversized_tenant_id,
        }),
    )
    .await;

    // A generous resource cap, so only the key length bound refuses.
    let mut child_info = wf_info(child_wf_name, awaited_quota_child);
    child_info.quota = Some(QuotaPolicy::new("tenant_id").with_max_active_executions(1000));
    let reg = registry(vec![
        wf_info(parent_wf_name, oversized_key_child_parent),
        child_info,
    ]);
    let worker = build_runtime_worker("w-child-oversized-key", 2, 1, reg);
    let handle = spawn_test_worker(Arc::clone(&worker), build_test_pool(&url));
    let failed = wait_for_execution_state(&url, parent, "FAILED").await;
    worker.shutdown();
    handle.await.expect("worker join");

    let error = failed
        .error
        .expect("a terminal failure must carry an error");
    assert!(
        error.contains(child_wf_name) && error.contains("QuotaKey"),
        "the failure must name the child type and the QuotaKey payload kind, got {error}"
    );
    let history = load_history_from_url(&url, parent).await;
    assert!(
        !history
            .events
            .iter()
            .any(|e| matches!(e, WorkflowEvent::ChildWorkflowStarted { .. })),
        "a refused child start records no ChildWorkflowStarted: {:?}",
        history.events
    );
    let child_count_sql =
        "SELECT COUNT(*)::BIGINT AS n FROM harvest_workflow_executions WHERE workflow_name = $1";
    assert_eq!(
        count_rows(&mut conn, child_count_sql, &[child_wf_name]).await,
        0,
        "a refused child start creates no child row"
    );
}

/// The child type and the oversized tenant of `input`.
fn oversized_child_target(input: &serde_json::Value) -> (String, serde_json::Value) {
    let child_type = input["child_type"]
        .as_str()
        .expect("input.child_type must be present")
        .to_string();
    let oversized_tenant_id = input["oversized_tenant_id"]
        .as_str()
        .expect("input.oversized_tenant_id must be present");
    (
        child_type,
        serde_json::json!({ "tenant_id": oversized_tenant_id }),
    )
}

/// Spawns a detached child with an oversized tenant, then waits on a long
/// timer. The spawn persists through the suspended path.
fn oversized_key_detached_parent<'a>(
    ctx: &'a WorkflowContext,
    input: serde_json::Value,
) -> Pin<Box<dyn std::future::Future<Output = Result<serde_json::Value, String>> + Send + 'a>> {
    Box::pin(async move {
        let (child_type, child_input) = oversized_child_target(&input);
        ctx.spawn_child_workflow_detached_raw(&child_type, child_input, ParentClosePolicy::Abandon)
            .map_err(|e| e.to_string())?;
        ctx.timer("after_spawn", 600)
            .await
            .map_err(|e| e.to_string())?;
        Ok(serde_json::json!("parent_done"))
    })
}

/// Spawns a detached child with an oversized tenant, and completes in the
/// same cycle. The spawn persists with the terminal outcome.
fn oversized_key_detached_last_cycle_parent<'a>(
    ctx: &'a WorkflowContext,
    input: serde_json::Value,
) -> Pin<Box<dyn std::future::Future<Output = Result<serde_json::Value, String>> + Send + 'a>> {
    Box::pin(async move {
        let (child_type, child_input) = oversized_child_target(&input);
        ctx.spawn_child_workflow_detached_raw(&child_type, child_input, ParentClosePolicy::Abandon)
            .map_err(|e| e.to_string())?;
        Ok(serde_json::json!("parent_done"))
    })
}

/// Races a child with an oversized tenant against a long timeout.
fn oversized_key_race_parent<'a>(
    ctx: &'a WorkflowContext,
    input: serde_json::Value,
) -> Pin<Box<dyn std::future::Future<Output = Result<serde_json::Value, String>> + Send + 'a>> {
    Box::pin(async move {
        let (child_type, child_input) = oversized_child_target(&input);
        let outcome = ctx
            .spawn_child_workflow_timeout(
                &child_type,
                child_input,
                std::time::Duration::from_secs(600),
            )
            .await
            .map_err(|e| e.to_string())?;
        Ok(serde_json::json!({ "value": outcome }))
    })
}

/// Drive the parent handler `parent_handler` with an oversized child key.
/// Assert that the parent fails once with the refusal of the key, and that
/// no child start and no child row exist.
async fn assert_an_oversized_child_key_fails_the_parent_once(
    prefix: &str,
    parent_handler: WorkflowHandlerFn,
) {
    let _serial = serial().await;
    let (url, _c) = setup_test_database_url_or_env().await;
    let mut conn = connect(&url).await;

    let parent_wf_name = leaked(&format!("{prefix}_parent"));
    let child_wf_name = leaked(&format!("{prefix}_child"));
    let oversized_tenant_id = "x".repeat(usize::try_from(MAX_QUOTA_KEY_BYTES).expect("small") + 1);

    let parent = start_root(
        &mut conn,
        parent_wf_name,
        &format!("parent-{}", Uuid::new_v4().simple()),
        serde_json::json!({
            "child_type": child_wf_name,
            "oversized_tenant_id": oversized_tenant_id,
        }),
    )
    .await;

    // A generous resource cap, so only the key length bound refuses.
    let mut child_info = wf_info(child_wf_name, awaited_quota_child);
    child_info.quota = Some(QuotaPolicy::new("tenant_id").with_max_active_executions(1000));
    let reg = registry(vec![wf_info(parent_wf_name, parent_handler), child_info]);
    let worker = build_runtime_worker(&format!("w-{prefix}"), 2, 1, reg);
    let handle = spawn_test_worker(Arc::clone(&worker), build_test_pool(&url));
    let failed = wait_for_execution_state(&url, parent, "FAILED").await;
    // More poll cycles run here. A refusal that loops would reset the task
    // and add events.
    tokio::time::sleep(std::time::Duration::from_secs(2)).await;
    worker.shutdown();
    handle.await.expect("worker join");

    let error = failed
        .error
        .expect("a terminal failure must carry an error");
    let expected = HarvestError::PayloadTooLarge {
        kind: PayloadKind::QuotaKey,
        observed_bytes: MAX_QUOTA_KEY_BYTES + 1,
        cap_bytes: MAX_QUOTA_KEY_BYTES,
        workflow_type: child_wf_name.to_string(),
        activity_name: None,
    }
    .to_string();
    assert!(
        error.contains(&expected),
        "the failure must carry the core refusal {expected:?}, got {error}"
    );
    let history = load_history_from_url(&url, parent).await;
    let failures = history
        .events
        .iter()
        .filter(|e| matches!(e, WorkflowEvent::WorkflowFailed { .. }))
        .count();
    assert_eq!(failures, 1, "the parent fails once: {:?}", history.events);
    assert!(
        !history.events.iter().any(|e| matches!(
            e,
            WorkflowEvent::ChildWorkflowStarted { .. }
                | WorkflowEvent::ChildWorkflowSpawnedDetached { .. }
        )),
        "a refused child start records no child event: {:?}",
        history.events
    );
    assert_eq!(row_state(&mut conn, parent).await, "FAILED");
    let child_count_sql =
        "SELECT COUNT(*)::BIGINT AS n FROM harvest_workflow_executions WHERE workflow_name = $1";
    assert_eq!(
        count_rows(&mut conn, child_count_sql, &[child_wf_name]).await,
        0,
        "a refused child start creates no child row"
    );
}

/// A detached child whose quota key is over its cap fails its parent once.
///
/// The parent waits on a timer after the spawn, so the spawn persists
/// through `DetachedSpawnPersistence` in the suspended path. SQLite twins:
/// `an_inline_detached_child_with_an_oversized_quota_key_fails_the_parent`
/// and
/// `a_detached_child_of_a_remote_verdict_with_an_oversized_quota_key_fails_as_inline`.
#[tokio::test]
async fn a_detached_child_with_an_oversized_quota_key_fails_the_parent() {
    assert_an_oversized_child_key_fails_the_parent_once(
        "quota_detached_oversized",
        oversized_key_detached_parent,
    )
    .await;
}

/// A detached child whose quota key is over its cap fails its parent once,
/// when the parent completes in the same cycle.
///
/// The spawn persists with the terminal outcome. SQLite twins:
/// `an_inline_detached_child_in_the_last_cycle_with_an_oversized_quota_key_fails_the_parent`
/// and
/// `a_detached_child_in_the_last_cycle_of_a_remote_verdict_with_an_oversized_quota_key_fails_as_inline`.
#[tokio::test]
async fn a_detached_child_in_the_last_cycle_with_an_oversized_quota_key_fails_the_parent() {
    assert_an_oversized_child_key_fails_the_parent_once(
        "quota_detached_last_oversized",
        oversized_key_detached_last_cycle_parent,
    )
    .await;
}

/// A child that races a timeout, with a quota key over its cap, fails its
/// parent once.
///
/// The spawn persists through the child timeout race path. SQLite twins:
/// `an_inline_timeout_race_child_with_an_oversized_quota_key_fails_the_parent`
/// and
/// `a_timeout_race_child_of_a_remote_verdict_with_an_oversized_quota_key_fails_as_inline`.
#[tokio::test]
async fn a_timeout_race_child_with_an_oversized_quota_key_fails_the_parent() {
    assert_an_oversized_child_key_fails_the_parent_once(
        "quota_race_oversized",
        oversized_key_race_parent,
    )
    .await;
}

// ---------------------------------------------------------------------------
// Issue #1409 — a continue-as-new redirected to a terminal failure by the
// quota-key cap must still record the cycle's abandoned dispatches. That
// is the same treatment as any other failing cycle (issue #952's synthetic
// terminal pair).
// ---------------------------------------------------------------------------

const ISSUE_1409_ABANDONED_ACTIVITY_NAME: &str = "issue_1409_quota_abandoned_activity";

/// Never actually runs -- the dispatch is abandoned in the same cycle it is
/// pushed. Still must be a REGISTERED activity: the fleet capability-miss
/// guard (issue #804) inspects every command in a decision cycle's batch.
/// It checks abandoned dispatches too, before the cycle is allowed to run
/// at all.
fn issue_1409_noop_activity(
    _ctx: &ActivityContext,
    _input: serde_json::Value,
) -> Pin<Box<dyn std::future::Future<Output = Result<serde_json::Value, String>> + Send>> {
    Box::pin(async move { Ok(serde_json::json!({"noop": true})) })
}

/// [`oversized_key_phase_one`] plus an activity dispatched in the SAME
/// decision cycle as the transition, abandoned when the cycle exits via
/// continue-as-new.
fn oversized_key_phase_one_with_abandoned_activity<'a>(
    ctx: &'a WorkflowContext,
    input: serde_json::Value,
) -> Pin<Box<dyn std::future::Future<Output = Result<serde_json::Value, String>> + Send + 'a>> {
    Box::pin(async move {
        let target = input["next_type"]
            .as_str()
            .expect("input.next_type must be present")
            .to_string();
        let oversized_tenant_id = input["oversized_tenant_id"]
            .as_str()
            .expect("input.oversized_tenant_id must be present")
            .to_string();
        let target: &'static str = Box::leak(target.into_boxed_str());
        let dispatch = ctx.execute_activity_raw(
            ISSUE_1409_ABANDONED_ACTIVITY_NAME,
            serde_json::json!({}),
            "default",
        );
        let transition = ctx.continue_as_new_as_type(
            target,
            serde_json::json!({ "tenant_id": oversized_tenant_id }),
        );
        let _ = futures::join!(dispatch, transition);
        unreachable!("neither branch resolves within a live decision cycle");
    })
}

/// A cross-type transition redirected to a terminal failure by the
/// oversized-quota-key bound must still record the abandoned activity
/// dispatch from the SAME cycle. Mirrors
/// `continue_as_new_cross_type_oversized_quota_key_is_rejected` above, plus
/// the abandoned dispatch.
#[tokio::test]
async fn continue_as_new_cross_type_oversized_quota_key_still_records_its_abandoned_dispatch() {
    let _serial = serial().await;
    let (url, _c) = setup_test_database_url_or_env().await;
    let mut conn = connect(&url).await;

    let phase1 = leaked("quota_can_oversized_abandoned_from");
    let phase2 = leaked("quota_can_oversized_abandoned_to");
    let workflow_id = format!("sub-{}", Uuid::new_v4().simple());

    let oversized_tenant_id = "x".repeat(usize::try_from(MAX_QUOTA_KEY_BYTES).expect("small") + 1);

    let predecessor = start_root(
        &mut conn,
        phase1,
        &workflow_id,
        serde_json::json!({
            "next_type": phase2,
            "oversized_tenant_id": oversized_tenant_id,
        }),
    )
    .await;

    // A generous resource cap on the TARGET type -- the rejection below must
    // be attributable to the KEY LENGTH bound, not any active-executions
    // count.
    let mut target = wf_info(phase2, phase_two);
    target.quota = Some(QuotaPolicy::new("tenant_id").with_max_active_executions(1000));

    let reg = Arc::new(HandlerRegistry::new(
        vec![
            wf_info(phase1, oversized_key_phase_one_with_abandoned_activity),
            target,
        ],
        vec![act_info(
            ISSUE_1409_ABANDONED_ACTIVITY_NAME,
            issue_1409_noop_activity,
        )],
    ));
    let worker = build_runtime_worker("w-1409-quota-abandoned", 2, 1, reg);
    let handle = spawn_test_worker(Arc::clone(&worker), build_test_pool(&url));
    let failed = wait_for_execution_state(&url, predecessor, "FAILED").await;
    worker.shutdown();
    handle.await.expect("worker join");

    let error = failed
        .error
        .expect("a terminal failure must carry an error");
    assert!(
        error.contains(phase2) && error.contains("QuotaKey"),
        "the failure must name the target type and the QuotaKey payload kind, got {error}"
    );

    let history = load_history_from_url(&url, predecessor).await;
    assert!(
        !history
            .events
            .iter()
            .any(|e| matches!(e, WorkflowEvent::WorkflowContinuedAsNew { .. })),
        "a rejected cross-type transition must record no WorkflowContinuedAsNew"
    );
    assert!(
        history.events.iter().any(|e| matches!(
            e,
            WorkflowEvent::ActivityScheduled { name, .. } if name == ISSUE_1409_ABANDONED_ACTIVITY_NAME
        )),
        "issue #1409: a continue-as-new redirected to a terminal failure by the quota-key cap \
         must still record the cycle's abandoned activity dispatch; got {:?}",
        history.events
    );
    assert!(
        history.events.iter().any(|e| matches!(
            e,
            WorkflowEvent::ActivityFailed {
                non_retryable: true,
                ..
            }
        )),
        "the abandoned dispatch must carry its synthetic terminal half of the pair; got {:?}",
        history.events
    );
    assert!(
        matches!(
            history.events.last(),
            Some(WorkflowEvent::WorkflowFailed { .. })
        ),
        "the abandoned-dispatch pair must be appended BEFORE the terminal event, not after \
         (issue #1409's event-id ordering guarantee); got {:?}",
        history.events
    );
}

// ---------------------------------------------------------------------------
// Issue #946 — a SAME-SHARD completion trigger can find the per-tenant quota
// of its TARGET exhausted at fire time. It must defer the start to the
// durable outbox for retry. It must NOT propagate `Err` out of
// `evaluate_triggers_for_execution`, which would roll back the terminal
// commit of the SOURCE execution with it. Worker-driven end to end.
// ---------------------------------------------------------------------------

fn quota_trigger_source<'a>(
    _ctx: &'a WorkflowContext,
    _input: serde_json::Value,
) -> Pin<Box<dyn std::future::Future<Output = Result<serde_json::Value, String>> + Send + 'a>> {
    Box::pin(async move { Ok(serde_json::json!({"source": "done"})) })
}

fn quota_trigger_target<'a>(
    _ctx: &'a WorkflowContext,
    _input: serde_json::Value,
) -> Pin<Box<dyn std::future::Future<Output = Result<serde_json::Value, String>> + Send + 'a>> {
    Box::pin(async move { Ok(serde_json::json!("target_done")) })
}

/// A same-shard completion trigger whose TARGET type's per-tenant quota is
/// exhausted must not roll back the source's own terminal commit.
///
/// The `QuotaExceeded` arm of `evaluate_triggers_for_execution` falls back to
/// the SAME durable outbox + `DeferredTriggerStart` retry machinery that the
/// cross-shard branch already uses (`target_shard == source_shard` here). It
/// does not return `Err` and let it propagate out of the whole
/// terminal-sealing transaction.
#[tokio::test]
async fn completion_trigger_defers_to_outbox_when_target_quota_exceeded() {
    let _serial = serial().await;
    let (url, _c) = setup_test_database_url_or_env().await;
    let mut conn = connect(&url).await;

    // `evaluate_triggers_for_execution` (the completion-trigger machinery of
    // issue #605) resolves shard routing via the process-global
    // `GLOBAL_SHARD_ROUTER`/`GLOBAL_SHARDED_POOL` statics. The direct
    // `start_or_load_workflow_execution` and child-spawn paths of the other
    // tests need no router at all. Install a clean single-shard topology so
    // `target_shard == source_shard`. Then the SAME-SHARD inline-start branch
    // runs, which carries the fix under test. This mirrors the convention in
    // `workflow_id_targeted_tests.rs`/`transactional_start_tests.rs`.
    autumn_harvest::shard::install_global_router(autumn_harvest::shard::ShardRouter::single());
    let sharded_pool = autumn_harvest::shard::ShardedDbPool::single(build_test_pool(&url));

    let source_wf = leaked("quota_trigger_source");
    let target_wf = leaked("quota_trigger_target");

    let target_quota_policy = QuotaPolicy::new("tenant_id").with_max_active_executions(1);
    let mut target_info = wf_info(target_wf, quota_trigger_target);
    target_info.quota = Some(target_quota_policy);

    // `evaluate_triggers_for_execution` resolves the target's declared quota
    // policy from `GLOBAL_WORKFLOW_METADATA`, like every other worker-driven
    // admit path (awaited, detached and timeout-race child spawns). But
    // `HandlerRegistry::with_state*` UNCONDITIONALLY REBUILDS that global from
    // the registry's own `WorkflowInfo.quota` fields. See `worker.rs`, which
    // seeds `concurrency`/`sla`/`retry_policy` the same way. So a
    // `MetadataGuard` held across `build_runtime_worker` below would be
    // silently clobbered the instant the worker's registry is constructed.
    // The guard therefore ONLY seeds the blocker's own admission via
    // `start_root`. That bare, fresh path reads the SAME global directly,
    // with no registry in the loop. The guard is dropped right after, exactly
    // like the passing
    // `awaited_child_spawn_honors_target_quota_parks_parent_then_succeeds`
    // test above. Once the worker runs, `target_info.quota` is what makes the
    // trigger's own admission see the policy.
    let guard = MetadataGuard::install_one(target_wf, target_quota_policy);

    // Occupy the ONE `max_active_executions` slot for key "acme", then
    // delete its task row so it can never complete/free the slot on its own.
    let blocker = start_root(
        &mut conn,
        target_wf,
        &format!("blocker-{}", Uuid::new_v4().simple()),
        serde_json::json!({"tenant_id": "acme"}),
    )
    .await;
    drop(guard);
    diesel::sql_query("DELETE FROM harvest_task_queue WHERE workflow_exec_id = $1")
        .bind::<diesel::sql_types::Uuid, _>(blocker.as_uuid())
        .execute(&mut conn)
        .await
        .expect("delete blocker task row");

    // Registered before the source starts, mirroring production order
    // (`sync_completion_triggers` runs at startup, well before any source
    // completes).
    autumn_harvest::completion_trigger::sync_completion_triggers(
        &mut conn,
        &[
            autumn_harvest::completion_trigger::CompletionTrigger::new(source_wf, target_wf)
                .with_input_mapping(autumn_harvest::completion_trigger::InputMapping::Static(
                    serde_json::json!({"tenant_id": "acme"}),
                ))
                .with_queue_name("default"),
        ],
    )
    .await
    .expect("register completion trigger");

    let source = start_root(
        &mut conn,
        source_wf,
        &format!("source-{}", Uuid::new_v4().simple()),
        serde_json::json!({}),
    )
    .await;

    let reg = registry(vec![wf_info(source_wf, quota_trigger_source), target_info]);
    // `build_runtime_worker` leaves `WorkerRuntimeConfig::sharded_pool`
    // unset (`None`). That is fine for every OTHER test in this file. None
    // of them depend on the worker's own background outbox scanner
    // resolving a target shard's pool.
    //
    // This test does. Its "money" mechanism is the SAME-SHARD outbox
    // retry. `enforce_completion_triggers_outbox` needs `sharded_pool`, not
    // just `shard_assignments`, to look up shard 0's connection pool at
    // all. With it `None`, every scanner tick hits the early "missing
    // pool" branch and backs off without ever attempting the retry.
    //
    // A one-shot "immediate relay" spawn fires inline when the row is
    // deferred. It reads the separate `GLOBAL_SHARDED_POOL` static
    // instead, so it can still succeed. But that depends on WHEN it runs.
    // It only sees the freed slot if it happens to run AFTER
    // `mark_terminal` below -- a scheduling order, not a guarantee.
    //
    // Wiring the same `sharded_pool` into the worker's own config gives
    // the scanner the retry path its own doc comment above describes.
    // That replaces the test's reliance on that race (issue #1685's
    // Semaphore health-report series).
    let mut worker_cfg = runtime_config(
        "w-946-trigger-quota",
        2,
        1,
        std::time::Duration::from_secs(10),
    );
    worker_cfg.sharded_pool = Some(sharded_pool);
    let worker = Arc::new(Worker::new(worker_cfg, reg).expect("worker should build"));
    let handle = spawn_test_worker(Arc::clone(&worker), build_test_pool(&url));

    // The money assertion: the source reaches COMPLETED even though its
    // trigger's target is at quota cap. Before the fix, `Err(QuotaExceeded)`
    // propagated out of `evaluate_triggers_for_execution`. That rolled back
    // the WHOLE persist transaction, including the source's own
    // `WorkflowCompleted` append. The source stayed stuck RUNNING forever,
    // with no error ever recorded.
    //
    // One decision cycle resolves the target quota, writes the outbox row and
    // completes the source. The 30 s bound absorbs a loaded CI runner.
    //
    // Issue #1693: an earlier stall here was not a slow claim. The hand-kept
    // test schema lacked a migration. The completion transaction failed on
    // every retry and rolled back the source. The shared schema now comes from
    // `autumn_harvest::test_init_sql()`. A guard test in `integration_e2e.rs`
    // compares it with the migrations.
    wait_for_execution_state_with_timeout(
        &url,
        source,
        "COMPLETED",
        std::time::Duration::from_secs(30),
    )
    .await;

    #[derive(diesel::QueryableByName)]
    struct OutboxCount {
        #[diesel(sql_type = diesel::sql_types::BigInt)]
        n: i64,
    }
    let outbox_count = async |conn: &mut AsyncPgConnection| -> i64 {
        diesel::sql_query(
            "SELECT COUNT(*)::BIGINT AS n FROM harvest_completion_trigger_outbox \
             WHERE source_exec_id = $1",
        )
        .bind::<diesel::sql_types::Uuid, _>(source.as_uuid())
        .get_result::<OutboxCount>(conn)
        .await
        .expect("count outbox rows")
        .n
    };
    assert_eq!(
        outbox_count(&mut conn).await,
        1,
        "a same-shard trigger blocked by the target's quota must be deferred \
         to the durable outbox for retry"
    );

    let target_row_count_sql =
        "SELECT COUNT(*)::BIGINT AS n FROM harvest_workflow_executions WHERE workflow_name = $1";
    assert_eq!(
        count_rows(&mut conn, target_row_count_sql, &[target_wf]).await,
        1, // only the blocker
        "no target execution should exist while the target's quota is at cap"
    );

    // Free the quota slot. The outbox sweep should now retry the deferred row
    // and start the target. That sweep is `enforce_completion_triggers_outbox`,
    // folded into the background timeout-checker loop of the worker, which
    // ticks every `poll_interval`.
    mark_terminal(&mut conn, blocker, "CANCELLED").await;

    // A wider bound than the usual 10s default (issue #1685's Semaphore
    // health-report series, tracked as this test's recurring "outbox-retry
    // timeout" flake). The sweep runs on the worker's background
    // timeout-checker loop, not on a dedicated fast path, so it shares CPU
    // with every other in-flight decision cycle. That leaves the 10s
    // default too tight under a busy CI runner, the same margin problem
    // `wait_for_execution_state_with_timeout`'s own doc comment describes.
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(30);
    loop {
        let n = count_rows(&mut conn, target_row_count_sql, &[target_wf]).await;
        if n == 2 {
            break;
        }
        assert!(
            std::time::Instant::now() < deadline,
            "target row was never created by the outbox retry; last count was {n}"
        );
        tokio::time::sleep(std::time::Duration::from_millis(50)).await;
    }

    worker.shutdown();
    handle.await.expect("worker join");

    #[derive(diesel::QueryableByName)]
    struct TargetRow {
        #[diesel(sql_type = diesel::sql_types::Nullable<diesel::sql_types::Text>)]
        quota_key: Option<String>,
    }
    let target_row: TargetRow = diesel::sql_query(
        "SELECT quota_key FROM harvest_workflow_executions \
         WHERE workflow_name = $1 AND id != $2",
    )
    .bind::<diesel::sql_types::Text, _>(target_wf)
    .bind::<diesel::sql_types::Uuid, _>(blocker.as_uuid())
    .get_result(&mut conn)
    .await
    .expect("retried target row must exist");
    assert_eq!(
        target_row.quota_key.as_deref(),
        Some("acme"),
        "the deferred target must still carry the tenant key resolved at \
         trigger-fire time"
    );

    assert_eq!(
        outbox_count(&mut conn).await,
        0,
        "the outbox row must be consumed once the deferred start succeeds"
    );
}

// ── Outbox backoff/starvation test helpers (issue #1227 Finding 4) ─────────

async fn insert_outbox_row(
    conn: &mut AsyncPgConnection,
    workflow_name: &str,
    input: serde_json::Value,
) -> Uuid {
    diesel::insert_into(harvest_completion_trigger_outbox::table)
        .values(&NewCompletionTriggerOutboxDb {
            source_exec_id: Uuid::new_v4(),
            trigger_id: Uuid::new_v4(),
            target_shard: 0,
            target_workflow_name: workflow_name.to_string(),
            target_workflow_id: format!("target-{}", Uuid::new_v4().simple()),
            target_input: input,
            queue_name: None,
            concurrency_key: None,
            concurrency_limit: None,
            priority: serde_json::to_value(Priority::default()).unwrap(),
            max_workflow_input_bytes: 1_000_000,
            tenant: None,
        })
        .get_result::<CompletionTriggerOutboxDb>(conn)
        .await
        .expect("insert outbox row")
        .id
}

async fn outbox_next_attempt_at(conn: &mut AsyncPgConnection, id: Uuid) -> Option<jiff::Timestamp> {
    #[derive(diesel::QueryableByName)]
    struct Row {
        #[diesel(sql_type = diesel::sql_types::Nullable<diesel::sql_types::Timestamptz>)]
        #[diesel(deserialize_as = autumn_harvest::time::sql::NullableTimestamp)]
        next_attempt_at: Option<jiff::Timestamp>,
    }
    diesel::sql_query("SELECT next_attempt_at FROM harvest_completion_trigger_outbox WHERE id = $1")
        .bind::<diesel::sql_types::Uuid, _>(id)
        .get_result::<Row>(conn)
        .await
        .expect("row must still exist")
        .next_attempt_at
}

async fn outbox_row_exists(conn: &mut AsyncPgConnection, id: Uuid) -> bool {
    #[derive(diesel::QueryableByName)]
    struct IdRow {
        #[diesel(sql_type = diesel::sql_types::Uuid)]
        #[allow(dead_code)]
        id: Uuid,
    }
    diesel::sql_query("SELECT id FROM harvest_completion_trigger_outbox WHERE id = $1")
        .bind::<diesel::sql_types::Uuid, _>(id)
        .get_result::<IdRow>(conn)
        .await
        .is_ok()
}

// `created_at` defaults to `now()` at insertion. That is NOT a reliable
// ordering signal for these tests. Several inserts issued back-to-back on the
// same connection can land in the same microsecond. This is more likely still
// under a loaded CI host running the rest of this suite concurrently. A
// `created_at` tie makes `ORDER BY created_at ASC` pick an unspecified order
// among the tied rows. That silently breaks a test's ordering assumption.
// Stamp `created_at` explicitly instead.
async fn set_outbox_created_at(
    conn: &mut AsyncPgConnection,
    id: Uuid,
    created_at: jiff::Timestamp,
) {
    diesel::sql_query("UPDATE harvest_completion_trigger_outbox SET created_at = $2 WHERE id = $1")
        .bind::<diesel::sql_types::Uuid, _>(id)
        .bind::<diesel::sql_types::Timestamptz, _>(created_at.to_diesel())
        .execute(conn)
        .await
        .expect("stamp created_at");
}

/// Issue #1227 Finding 4: pre-fix, `enforce_completion_triggers_outbox`'s
/// claim query had no `ORDER BY` and no per-row backoff tracking at all. A
/// `QuotaBlocked` outcome left the outbox row completely untouched, neither
/// deleted nor timestamped. A row blocked against a durably exhausted quota
/// could then dominate every unordered `LIMIT 50` claim batch on every
/// scanner tick. That starved any OTHER, unrelated relay sharing the batch.
///
/// This inserts outbox rows directly (bypassing
/// `evaluate_triggers_for_execution`, whose own quota-block-to-outbox path is
/// covered by `completion_trigger_defers_to_outbox_when_target_quota_exceeded`
/// above) so it isolates `enforce_completion_triggers_outbox`'s own
/// claim/backoff mechanics.
///
/// Proving "does not starve a sibling row" needs genuine batch pressure. The
/// claim query is `LIMIT 50`. Even the PRE-fix code moved on to the next row
/// in an already-loaded batch on a `QuotaBlocked` outcome, because nothing
/// aborted the loop. So two rows sharing one small batch would pass
/// identically before and after this fix. This test inserts 60 quota-blocked
/// rows, all against the SAME durably-exhausted target/tenant, which exceeds
/// the LIMIT-50 window. One free-target row follows them. So the first scan's
/// batch is entirely blocked rows, and the free row is provably NOT reached.
/// The test then shows that the backoff filter is what lets the free row
/// surface on a LATER scan instead of being starved forever.
#[tokio::test]
async fn quota_blocked_outbox_row_gets_backoff_and_does_not_starve_a_sibling_row() {
    let _serial = serial().await;
    let (url, _c) = setup_test_database_url_or_env().await;
    let mut conn = connect(&url).await;

    install_global_router(ShardRouter::single());
    let sharded_pool = Some(ShardedDbPool::single(build_test_pool(&url)));

    let blocked_wf = leaked("outbox_backoff_blocked");
    let free_wf = leaked("outbox_backoff_free");

    let quota_policy = QuotaPolicy::new("tenant_id").with_max_active_executions(1);
    let guard = MetadataGuard::install_one(blocked_wf, quota_policy);

    // Occupy the one slot for tenant "acme" so any fresh admission of
    // `blocked_wf` under that key is rejected with `QuotaExceeded`.
    let blocker = start_root(
        &mut conn,
        blocked_wf,
        &format!("blocker-{}", Uuid::new_v4().simple()),
        serde_json::json!({"tenant_id": "acme"}),
    )
    .await;

    // This is the claim query's `LIMIT`, kept in lockstep with
    // `enforce_completion_triggers_outbox`'s hardcoded `.limit(50)`. If that
    // constant ever changes, this test fails loudly instead of silently
    // under-provisioning the batch.
    const CLAIM_BATCH_LIMIT: usize = 50;
    const BLOCKED_ROW_COUNT: usize = CLAIM_BATCH_LIMIT + 10;

    // `created_at` defaults to `now()` at insertion. That is NOT a reliable
    // ordering signal here. Several inserts issued back-to-back on the same
    // connection can land in the same microsecond. This is more likely still
    // under a loaded CI host running the rest of this suite concurrently. A
    // `created_at` tie makes `ORDER BY created_at ASC` pick an unspecified
    // order among the tied rows. That silently breaks the "free row sorts
    // last" assumption this test depends on. Stamp `created_at` explicitly,
    // strictly increasing by a whole second per row, so the intended order is
    // exact regardless of real wall-clock resolution.
    let base_created_at = jiff::Timestamp::now() - jiff::SignedDuration::from_hours(1);

    let mut blocked_outbox_ids = Vec::with_capacity(BLOCKED_ROW_COUNT);
    for i in 0..BLOCKED_ROW_COUNT {
        let id = insert_outbox_row(
            &mut conn,
            blocked_wf,
            serde_json::json!({"tenant_id": "acme"}),
        )
        .await;
        set_outbox_created_at(
            &mut conn,
            id,
            base_created_at
                + jiff::SignedDuration::from_secs(i64::try_from(i).expect("small index")),
        )
        .await;
        blocked_outbox_ids.push(id);
    }
    let oldest_blocked_outbox_id = blocked_outbox_ids[0];
    let free_outbox_id = insert_outbox_row(&mut conn, free_wf, serde_json::json!({})).await;
    set_outbox_created_at(
        &mut conn,
        free_outbox_id,
        base_created_at
            + jiff::SignedDuration::from_secs(
                i64::try_from(BLOCKED_ROW_COUNT).expect("small count"),
            ),
    )
    .await;

    // First scan: the batch (`ORDER BY created_at ASC LIMIT 50`) is entirely
    // the 50 OLDEST blocked rows -- the free row (youngest of all 61) is
    // provably NOT in it. This is the starvation this fix addresses: without
    // it, every future scan would reload this exact same dominant batch
    // forever.
    enforce_completion_triggers_outbox(&mut conn, &NoOpMetrics, &sharded_pool, &[ShardId::new(0)])
        .await
        .expect("first outbox scan");

    assert!(
        outbox_row_exists(&mut conn, free_outbox_id).await,
        "the free row sorts after 60 blocked rows, so a LIMIT-50 batch \
         cannot reach it on the first scan -- confirms the batch really is \
         dominated, the precondition for the starvation this test proves is \
         fixed"
    );

    let first_backoff = outbox_next_attempt_at(&mut conn, oldest_blocked_outbox_id)
        .await
        .expect(
            "a QuotaBlocked outcome must stamp next_attempt_at into the future, \
             not leave the row untouched (issue #1227 Finding 4)",
        );
    assert!(
        first_backoff > jiff::Timestamp::now(),
        "next_attempt_at must be in the future immediately after a quota block"
    );

    // Second scan: the backoff filter now excludes the 50 rows stamped above,
    // because their backoff has not elapsed. So the batch is the remaining 10
    // blocked rows plus the free row. That is well under the limit, so the
    // scan finally reaches and delivers the free row. This is the actual
    // non-starvation proof. The backoff filter is what lets a sibling row
    // surface on a LATER scan. Without it, the same dominant batch would crowd
    // the sibling out forever.
    enforce_completion_triggers_outbox(&mut conn, &NoOpMetrics, &sharded_pool, &[ShardId::new(0)])
        .await
        .expect("second outbox scan");

    assert!(
        !outbox_row_exists(&mut conn, free_outbox_id).await,
        "once the backoff filter excludes the first batch's blocked rows, \
         the free row must be delivered on the very next scan -- proving the \
         fix stops the blocked rows from starving it indefinitely"
    );
    let second_backoff = outbox_next_attempt_at(&mut conn, oldest_blocked_outbox_id)
        .await
        .expect("still blocked, still stamped");
    assert_eq!(
        second_backoff, first_backoff,
        "a row whose backoff has not elapsed must be excluded from the claim \
         query, not reclaimed and re-stamped on every tick"
    );

    // Free the quota slot and force the backoff to have already elapsed,
    // which avoids a real sleep in the test. The next scan must now deliver
    // the row.
    mark_terminal(&mut conn, blocker, "CANCELLED").await;
    diesel::sql_query(
        "UPDATE harvest_completion_trigger_outbox SET next_attempt_at = $2 WHERE id = $1",
    )
    .bind::<diesel::sql_types::Uuid, _>(oldest_blocked_outbox_id)
    .bind::<diesel::sql_types::Timestamptz, _>(
        (jiff::Timestamp::now() - jiff::SignedDuration::from_secs(1)).to_diesel(),
    )
    .execute(&mut conn)
    .await
    .expect("force backoff elapsed");

    enforce_completion_triggers_outbox(&mut conn, &NoOpMetrics, &sharded_pool, &[ShardId::new(0)])
        .await
        .expect("third outbox scan");
    assert!(
        !outbox_row_exists(&mut conn, oldest_blocked_outbox_id).await,
        "once the backoff has elapsed and the quota has freed up, the row \
         must be reclaimed and delivered"
    );

    drop(guard);
}

/// Issue #1392: a `QuotaBlocked` outcome must stamp `next_attempt_at` from
/// Postgres's own clock, not the scanning replica's host clock.
///
/// A host-computed deadline can already be due by the time a peer replica
/// checks it, when that replica's clock runs ahead. This test compares the
/// written deadline against the database's own `NOW()`, never this test
/// process's `jiff::Timestamp::now()`. It then catches a regression back to the
/// host clock, regardless of which replica's clock the regression favors.
#[tokio::test]
async fn quota_blocked_outbox_backoff_lands_on_the_database_clock() {
    let _serial = serial().await;
    let (url, _c) = setup_test_database_url_or_env().await;
    let mut conn = connect(&url).await;

    install_global_router(ShardRouter::single());
    let sharded_pool = Some(ShardedDbPool::single(build_test_pool(&url)));

    let blocked_wf = leaked("outbox_backoff_clock");
    let quota_policy = QuotaPolicy::new("tenant_id").with_max_active_executions(1);
    let guard = MetadataGuard::install_one(blocked_wf, quota_policy);

    // Occupy the one slot so the outbox relay's admission attempt below
    // hits `QuotaExceeded`.
    let blocker = start_root(
        &mut conn,
        blocked_wf,
        &format!("blocker-{}", Uuid::new_v4().simple()),
        serde_json::json!({"tenant_id": "acme"}),
    )
    .await;

    let outbox_id = insert_outbox_row(
        &mut conn,
        blocked_wf,
        serde_json::json!({"tenant_id": "acme"}),
    )
    .await;

    // Bracket the write with DB-clock reads taken just before and just
    // after (issue #1392). The actual `clock_timestamp()`
    // write happens somewhere inside this call, at a point this test never
    // observes directly. A single `db_clock_now()` sampled only afterward
    // would be a fixed race instead. Any scheduling delay between the
    // write and that later probe reads as a shrunken backoff, and fails
    // the test even on correct code.
    let before = queue::db_clock_now(&mut conn)
        .await
        .expect("probe database clock before");
    enforce_completion_triggers_outbox(&mut conn, &NoOpMetrics, &sharded_pool, &[ShardId::new(0)])
        .await
        .expect("outbox scan hits the quota-blocked target");
    let after = queue::db_clock_now(&mut conn)
        .await
        .expect("probe database clock after");

    let deadline = outbox_next_attempt_at(&mut conn, outbox_id)
        .await
        .expect("a QuotaBlocked outcome must stamp next_attempt_at");

    // Mirrors `QUOTA_REDEFER_BACKOFF` (5 seconds). This tracks that
    // production constant the same way `CLAIM_BATCH_LIMIT` above does, so
    // a changed backoff value fails this test loudly.
    assert_next_attempt_at_matches_backoff_on_db_clock(
        deadline,
        before,
        after,
        jiff::SignedDuration::from_secs(5),
    );

    mark_terminal(&mut conn, blocker, "CANCELLED").await;
    drop(guard);
}

/// Assert `deadline` lands within a tight tolerance of `expected_backoff`
/// past the database's own clock (issue #1392 review).
///
/// `before` and `after` bracket the write. Both are read from the
/// database's own clock, taken just before and just after the operation
/// that performs the write. The write's own `clock_timestamp()` reading
/// falls somewhere between the two. So `deadline` must land in
/// `[before + expected_backoff, after + expected_backoff]`, widened by a
/// small tolerance for cross-request rounding. This never depends on how
/// long the bracketed operation itself takes. It does not race a slow or
/// loaded test run the way a single post-hoc clock probe would.
fn assert_next_attempt_at_matches_backoff_on_db_clock(
    deadline: jiff::Timestamp,
    before: jiff::Timestamp,
    after: jiff::Timestamp,
    expected_backoff: jiff::SignedDuration,
) {
    const TOLERANCE_MS: i64 = 750;
    let tolerance = jiff::SignedDuration::from_millis(TOLERANCE_MS);
    let lower = before + expected_backoff - tolerance;
    let upper = after + expected_backoff + tolerance;
    assert!(
        deadline >= lower && deadline <= upper,
        "expected next_attempt_at ({deadline}) to land within \
         {TOLERANCE_MS}ms of {expected_backoff} past the database's own \
         clock, bracketed between before={before} and after={after} \
         (window [{lower}, {upper}])"
    );
}

/// Issue #1392: a scan that cannot even ATTEMPT a relay must also stamp
/// `next_attempt_at` from Postgres's own clock, via
/// `stamp_outbox_relay_backoff`. Here, the target shard has no configured
/// pool.
///
/// Distinct from `quota_blocked_outbox_backoff_lands_on_the_database_clock`
/// above: that test drives `relay_gate_checked_start`'s `QuotaExceeded` arm.
/// This one drives the separate missing-pool arm in
/// `enforce_completion_triggers_outbox_with_codecs` itself.
#[tokio::test]
async fn outbox_relay_missing_pool_backoff_lands_on_the_database_clock() {
    let _serial = serial().await;
    let (url, _c) = setup_test_database_url_or_env().await;
    let mut conn = connect(&url).await;

    install_global_router(ShardRouter::single());

    // Shard 7 is never registered with a pool. The per-row lookup inside
    // the scanner then finds no target pool, and takes the missing-pool
    // backoff path instead of attempting a relay.
    let unreachable_shard = ShardId::new(7);
    let mut pools = std::collections::BTreeMap::new();
    pools.insert(ShardId::new(0), build_test_pool(&url));
    let sharded_pool = Some(ShardedDbPool::from_map(pools, ShardId::new(0)));

    let outbox_id = diesel::insert_into(harvest_completion_trigger_outbox::table)
        .values(&NewCompletionTriggerOutboxDb {
            source_exec_id: Uuid::new_v4(),
            trigger_id: Uuid::new_v4(),
            target_shard: unreachable_shard.as_i32(),
            target_workflow_name: leaked("outbox_missing_pool").to_string(),
            target_workflow_id: format!("target-{}", Uuid::new_v4().simple()),
            target_input: serde_json::json!({}),
            // A named queue skips the default-shard queue-name lookup this
            // scan would otherwise attempt, keeping the test focused on the
            // missing-pool backoff path alone.
            queue_name: Some("outbox-missing-pool-queue".to_string()),
            concurrency_key: None,
            concurrency_limit: None,
            priority: serde_json::to_value(Priority::default()).unwrap(),
            max_workflow_input_bytes: 1_000_000,
            tenant: None,
        })
        .get_result::<CompletionTriggerOutboxDb>(&mut conn)
        .await
        .expect("insert outbox row")
        .id;

    // Bracket the write with DB-clock reads taken just before and just
    // after (issue #1392). See
    // `assert_next_attempt_at_matches_backoff_on_db_clock`'s doc comment
    // for why a single post-hoc clock probe races a loaded test run.
    let before = queue::db_clock_now(&mut conn)
        .await
        .expect("probe database clock before");
    enforce_completion_triggers_outbox(
        &mut conn,
        &NoOpMetrics,
        &sharded_pool,
        &[unreachable_shard],
    )
    .await
    .expect("outbox scan hits the missing-pool target");
    let after = queue::db_clock_now(&mut conn)
        .await
        .expect("probe database clock after");

    let deadline = outbox_next_attempt_at(&mut conn, outbox_id)
        .await
        .expect("a missing-pool scan must stamp next_attempt_at");

    // Mirrors `OUTBOX_RELAY_FAILURE_BACKOFF` (5 seconds), the same value as
    // `QUOTA_REDEFER_BACKOFF` above but a separate production constant.
    assert_next_attempt_at_matches_backoff_on_db_clock(
        deadline,
        before,
        after,
        jiff::SignedDuration::from_secs(5),
    );
}

/// Issue #1227 Finding 4 (PR #1386): ordering the claim batch by
/// `created_at` ALONE (the initial fix above) is not enough. Once
/// `WorkerRuntimeConfig::poll_interval` is at or above `QUOTA_REDEFER_BACKOFF`
/// (5s), a persistently-blocked row's stamped backoff has always re-elapsed
/// by the NEXT scan. So the row goes right back to being one of the 50 OLDEST
/// eligible rows. The exact same batch reloads forever, and a newer, healthy
/// row still never gets a turn. This test reproduces exactly that. It uses a
/// large batch of blocked rows whose backoff has ALREADY expired, which
/// simulates "the next scan after a slow poll interval". Every one of them is
/// older by `created_at` than one never-before-attempted fresh row. The test
/// proves that the very next scan still reaches the fresh row. The fresh row
/// does not wait behind the re-eligible backlog.
#[tokio::test]
async fn quota_blocked_outbox_never_attempted_rows_outrank_expired_quota_retries() {
    let _serial = serial().await;
    let (url, _c) = setup_test_database_url_or_env().await;
    let mut conn = connect(&url).await;

    install_global_router(ShardRouter::single());
    let sharded_pool = Some(ShardedDbPool::single(build_test_pool(&url)));

    let blocked_wf = leaked("outbox_fairness_blocked");
    let free_wf = leaked("outbox_fairness_free");

    // A live blocker still occupies the ONE `max_active_executions` slot for
    // tenant "acme" throughout this test. So once reclaimed, every one of the
    // 60 rows below is a GENUINE re-attempt against a still-exhausted quota.
    // This simulates a batch that already had one failed attempt and is now
    // due for another. That is a slow poll interval's steady state, not a
    // one-off block that clears on its own.
    let quota_policy = QuotaPolicy::new("tenant_id").with_max_active_executions(1);
    let _guard = MetadataGuard::install_one(blocked_wf, quota_policy);
    start_root(
        &mut conn,
        blocked_wf,
        &format!("blocker-{}", Uuid::new_v4().simple()),
        serde_json::json!({"tenant_id": "acme"}),
    )
    .await;

    const CLAIM_BATCH_LIMIT: usize = 50;
    const EXPIRED_RETRY_ROW_COUNT: usize = CLAIM_BATCH_LIMIT + 10;

    let base_created_at = jiff::Timestamp::now() - jiff::SignedDuration::from_hours(1);
    let expired_next_attempt_at = jiff::Timestamp::now() - jiff::SignedDuration::from_secs(1);

    let mut expired_retry_ids = Vec::with_capacity(EXPIRED_RETRY_ROW_COUNT);
    for i in 0..EXPIRED_RETRY_ROW_COUNT {
        let id = insert_outbox_row(
            &mut conn,
            blocked_wf,
            serde_json::json!({"tenant_id": "acme"}),
        )
        .await;
        set_outbox_created_at(
            &mut conn,
            id,
            base_created_at
                + jiff::SignedDuration::from_secs(i64::try_from(i).expect("small index")),
        )
        .await;
        diesel::sql_query(
            "UPDATE harvest_completion_trigger_outbox SET next_attempt_at = $2 WHERE id = $1",
        )
        .bind::<diesel::sql_types::Uuid, _>(id)
        .bind::<diesel::sql_types::Timestamptz, _>(expired_next_attempt_at.to_diesel())
        .execute(&mut conn)
        .await
        .expect("stamp an already-expired backoff");
        expired_retry_ids.push(id);
    }

    // This row is older than every expired-retry row by `created_at`, but
    // NEVER attempted (`next_attempt_at IS NULL`). Under `created_at`-only
    // ordering, this row would still lose to all 60 of them. Under the fixed
    // `next_attempt_at NULLS FIRST` ordering, it must win regardless.
    let fresh_outbox_id = insert_outbox_row(&mut conn, free_wf, serde_json::json!({})).await;
    set_outbox_created_at(
        &mut conn,
        fresh_outbox_id,
        base_created_at - jiff::SignedDuration::from_hours(1),
    )
    .await;

    enforce_completion_triggers_outbox(&mut conn, &NoOpMetrics, &sharded_pool, &[ShardId::new(0)])
        .await
        .expect("single outbox scan");

    assert!(
        !outbox_row_exists(&mut conn, fresh_outbox_id).await,
        "a never-before-attempted row must outrank a backlog of \
         already-expired quota retries in the claim batch, even when it is \
         younger by created_at -- otherwise a persistently re-eligible \
         backlog starves every healthy row behind it forever once the poll \
         interval is at or above the quota backoff (issue #1227 Finding 4, \
         Codex round-1 P1)"
    );

    // A representative sample of the expired-retry rows must still have been
    // reclaimed, that is, re-stamped with a fresh backoff. This holds even
    // though they lost the race for the fresh row's slot. The fairness fix
    // must not starve them either.
    for id in expired_retry_ids.iter().take(5) {
        let next = outbox_next_attempt_at(&mut conn, *id).await;
        assert!(
            next.is_some_and(|t| t > expired_next_attempt_at),
            "an expired-retry row filling the rest of the batch must still \
             be reclaimed and re-stamped, not starved by the fresh row's \
             new priority"
        );
    }
}

/// Issue #1227 Finding 4 (PR #1386): the `NULLS FIRST` fix above traded one
/// starvation direction for the other. It put never-attempted rows strictly
/// ahead of every retry. With no reserved floor for retries, a batch full of
/// fresh rows (`next_attempt_at IS NULL`) can fill every one of the 50 slots.
/// Then the scan never reclaims a previously-blocked row again, even after
/// its target's quota frees up. This lasts indefinitely, for as long as fresh
/// work keeps arriving. This test proves the fix, a reserved minimum of retry
/// slots per batch. A single scan with far more fresh rows than the batch
/// limit must still reclaim a lone retry-eligible row. The fresh flood must
/// not claim the whole batch.
#[tokio::test]
async fn quota_blocked_outbox_retry_row_is_not_starved_by_a_flood_of_fresh_rows() {
    let _serial = serial().await;
    let (url, _c) = setup_test_database_url_or_env().await;
    let mut conn = connect(&url).await;

    install_global_router(ShardRouter::single());
    let sharded_pool = Some(ShardedDbPool::single(build_test_pool(&url)));

    let flood_wf = leaked("outbox_fairness_flood");
    let retry_wf = leaked("outbox_fairness_retry");

    // 55 never-attempted rows, with no quota policy on `flood_wf` at all.
    // Each succeeds (Delivered) the instant it is claimed. But there are
    // enough of them to fill the ENTIRE 50-row batch limit on their own, let
    // alone the 40 non-reserved slots.
    const FLOOD_ROW_COUNT: usize = 55;
    for _ in 0..FLOOD_ROW_COUNT {
        insert_outbox_row(&mut conn, flood_wf, serde_json::json!({})).await;
    }

    // One row whose quota WAS blocking it, but has since freed up -- an
    // already-past `next_attempt_at` and no live blocker. Under the
    // NULLS-FIRST-only ordering of the earlier fix, 55 fresh rows would fill
    // every one of the 50 slots. This row would then never be reached, no
    // matter how long its quota has been free.
    let retry_outbox_id = insert_outbox_row(&mut conn, retry_wf, serde_json::json!({})).await;
    diesel::sql_query(
        "UPDATE harvest_completion_trigger_outbox SET next_attempt_at = $2 WHERE id = $1",
    )
    .bind::<diesel::sql_types::Uuid, _>(retry_outbox_id)
    .bind::<diesel::sql_types::Timestamptz, _>(
        (jiff::Timestamp::now() - jiff::SignedDuration::from_secs(1)).to_diesel(),
    )
    .execute(&mut conn)
    .await
    .expect("stamp an already-expired, now-eligible backoff");

    enforce_completion_triggers_outbox(&mut conn, &NoOpMetrics, &sharded_pool, &[ShardId::new(0)])
        .await
        .expect("single outbox scan");

    assert!(
        !outbox_row_exists(&mut conn, retry_outbox_id).await,
        "a retry-eligible row whose quota has freed up must be reclaimed \
         within a bounded number of scans even when it is vastly \
         outnumbered by never-attempted rows in the same batch -- a floor \
         reserved for retries must survive a fresh-row flood, not just the \
         reverse (issue #1227 Finding 4, Codex round-2 P2)"
    );
}

/// Issue #1227 Finding 4 (PR #1386): the retry-slot reservation from the fix
/// above is a FLOOR for retries, not a fixed carve-out. The retry backlog is
/// usually smaller than `OUTBOX_RETRY_RESERVED_SLOTS`, since most scans have
/// no quota-blocked backlog at all. In that case the unused reservation must
/// go back to fresh work. Otherwise it silently caps every scan at 40 of the
/// configured 50. That permanently cuts outbox throughput by up to 20%. This
/// proves 45 fresh rows (no retry-eligible rows at all) are
/// ALL delivered in a single scan, not just the first 40.
#[tokio::test]
async fn quota_blocked_outbox_backfills_unused_retry_capacity_with_fresh_rows() {
    let _serial = serial().await;
    let (url, _c) = setup_test_database_url_or_env().await;
    let mut conn = connect(&url).await;

    install_global_router(ShardRouter::single());
    let sharded_pool = Some(ShardedDbPool::single(build_test_pool(&url)));

    let fresh_wf = leaked("outbox_backfill_fresh");

    // More than the 40-slot fresh reservation, but fewer than the full
    // 50-row batch limit. There are no retry-eligible rows at all. So if the
    // scan correctly backfills the unused retry reservation, all 45 must still
    // be reachable in one scan.
    const FRESH_ROW_COUNT: usize = 45;
    let mut fresh_ids = Vec::with_capacity(FRESH_ROW_COUNT);
    for _ in 0..FRESH_ROW_COUNT {
        fresh_ids.push(insert_outbox_row(&mut conn, fresh_wf, serde_json::json!({})).await);
    }

    enforce_completion_triggers_outbox(&mut conn, &NoOpMetrics, &sharded_pool, &[ShardId::new(0)])
        .await
        .expect("single outbox scan");

    for id in &fresh_ids {
        assert!(
            !outbox_row_exists(&mut conn, *id).await,
            "with no retry-eligible rows competing for the batch, all 45 \
             fresh rows must be delivered in a single scan -- capping at the \
             40-slot fresh reservation would silently waste the other 10 \
             slots the empty retry tier never needed (issue #1227 Finding 4, \
             Codex round-3 P2)"
        );
    }
}

/// Issue #1227 Finding 4 (PR #1386): the `QuotaExceeded` backoff stamp lives
/// inside `relay_gate_checked_start`. So it never covers a row that fails
/// BEFORE that point. Examples are a target shard with no configured pool, or
/// a connection-acquisition failure. Pre-fix, those `continue` branches left
/// the row untouched, with `next_attempt_at` still `NULL`. So the row stayed
/// in the "fresh" tier forever. Being older, it would keep winning the
/// deterministic `created_at` ordering every single scan. That permanently
/// starved a newer row targeting a healthy shard. It is the exact same
/// failure mode Finding 4 fixes for quota, just for a different failure
/// class.
///
/// This test reproduces it with 55 rows targeting a shard with NO configured
/// pool, more than the claim batch limit. One healthy row on a reachable
/// shard follows them. Without a backoff stamp on the unreachable rows, EVERY
/// scan would reselect the identical oldest 50 unreachable rows forever. The
/// healthy row would then never be reached.
#[tokio::test]
async fn quota_blocked_outbox_backs_off_rows_targeting_an_unconfigured_shard() {
    let _serial = serial().await;
    let (url, _c) = setup_test_database_url_or_env().await;
    let mut conn = connect(&url).await;

    install_global_router(ShardRouter::single());
    // Deliberately configures ONLY shard 0's pool. Shard 1 is a valid
    // claim-eligible target, included in `shard_assignments` below. But it
    // has no pool to relay through, which reproduces "target shard
    // unreachable".
    let sharded_pool = Some(ShardedDbPool::single(build_test_pool(&url)));

    let unreachable_wf = leaked("outbox_backoff_unreachable_shard");
    let healthy_wf = leaked("outbox_backoff_healthy_shard");

    const UNREACHABLE_SHARD: i32 = 1;
    const UNREACHABLE_ROW_COUNT: usize = 55;

    let base_created_at = jiff::Timestamp::now() - jiff::SignedDuration::from_hours(1);
    let mut unreachable_ids = Vec::with_capacity(UNREACHABLE_ROW_COUNT);
    for i in 0..UNREACHABLE_ROW_COUNT {
        let id = diesel::insert_into(harvest_completion_trigger_outbox::table)
            .values(&NewCompletionTriggerOutboxDb {
                source_exec_id: Uuid::new_v4(),
                trigger_id: Uuid::new_v4(),
                target_shard: UNREACHABLE_SHARD,
                target_workflow_name: unreachable_wf.to_string(),
                target_workflow_id: format!("target-{}", Uuid::new_v4().simple()),
                target_input: serde_json::json!({}),
                queue_name: None,
                concurrency_key: None,
                concurrency_limit: None,
                priority: serde_json::to_value(Priority::default()).unwrap(),
                max_workflow_input_bytes: 1_000_000,
                tenant: None,
            })
            .get_result::<CompletionTriggerOutboxDb>(&mut conn)
            .await
            .expect("insert unreachable-shard outbox row")
            .id;
        set_outbox_created_at(
            &mut conn,
            id,
            base_created_at
                + jiff::SignedDuration::from_secs(i64::try_from(i).expect("small index")),
        )
        .await;
        unreachable_ids.push(id);
    }

    let healthy_id = insert_outbox_row(&mut conn, healthy_wf, serde_json::json!({})).await;
    set_outbox_created_at(
        &mut conn,
        healthy_id,
        base_created_at
            + jiff::SignedDuration::from_secs(
                i64::try_from(UNREACHABLE_ROW_COUNT).expect("small count"),
            ),
    )
    .await;

    let shards = [ShardId::new(0), ShardId::new(UNREACHABLE_SHARD)];

    // First scan: the batch is entirely the 50 oldest unreachable-shard rows.
    // None can be relayed (no pool), and each must be backed off rather than
    // left fresh.
    enforce_completion_triggers_outbox(&mut conn, &NoOpMetrics, &sharded_pool, &shards)
        .await
        .expect("first outbox scan");

    assert!(
        outbox_row_exists(&mut conn, healthy_id).await,
        "the healthy row sorts after 55 unreachable-shard rows, so a \
         LIMIT-50 batch cannot reach it on the first scan -- confirms the \
         batch really is dominated, the precondition for the starvation \
         this test proves is fixed"
    );
    let backed_off = outbox_next_attempt_at(&mut conn, unreachable_ids[0]).await;
    assert!(
        backed_off.is_some_and(|t| t > jiff::Timestamp::now()),
        "a row that could not even be attempted (no pool for its target \
         shard) must still be stamped with a future next_attempt_at -- \
         otherwise it stays 'fresh' forever and keeps winning the \
         deterministic claim-batch ordering on every scan (issue #1227 \
         Finding 4, Codex round-4 P1)"
    );

    // Second scan: the backoff now excludes the 50 rows backed off above. So
    // the batch is the remaining 5 unreachable rows plus the healthy row,
    // well under the limit. The scan finally reaches and delivers the healthy
    // row. This happens even though its target is on an entirely different
    // shard from the still-stuck backlog.
    enforce_completion_triggers_outbox(&mut conn, &NoOpMetrics, &sharded_pool, &shards)
        .await
        .expect("second outbox scan");

    assert!(
        !outbox_row_exists(&mut conn, healthy_id).await,
        "once the backoff excludes the first batch's unreachable-shard rows, \
         the healthy row on a DIFFERENT shard must be delivered on the very \
         next scan -- proving an unreachable-shard backlog cannot starve a \
         newer row on a healthy shard indefinitely"
    );
}

/// Issue #1227 Finding 4 (PR #1386): the test above covers the backoff stamp
/// for a row that a scan could not even attempt. The causes are a missing
/// target-shard pool or a connection-acquisition failure. That stamp used a
/// plain `UPDATE ... WHERE id = $1`. The batch `SELECT` that loads a scan's
/// candidate rows takes no lock by design (issue #1227 Finding 4). So the
/// SAME row can simultaneously be the one that a PEER replica's
/// `relay_gate_checked_start` holds under `FOR UPDATE SKIP LOCKED`. The peer
/// holds it for the entire relay (issue #618 F-round19). That relay is a
/// bounded operation. But it spans a cross-shard target start, so it is not
/// instantaneous. A plain `UPDATE` has no "skip" option. It simply blocks
/// until the peer's claim transaction commits or rolls back. That stalls this
/// replica's ENTIRE scan, and every scanner duty behind it, on someone else's
/// in-flight relay. It defeats the exact non-blocking guarantee that
/// `SKIP LOCKED` exists to provide.
///
/// This test reproduces the row-lock contention directly. It does not try to
/// land a real peer inside `relay_gate_checked_start` mid-relay. That would
/// need the peer's own cross-shard target start to be paused at a precise
/// instant. Instead, a second connection takes the identical `FOR UPDATE`
/// lock that `relay_gate_checked_start` would hold. A scan that must back the
/// same row off, via the missing-pool branch, runs concurrently under a
/// timeout. Pre-fix, the plain `UPDATE` blocks on that lock, and the scan
/// never returns within the timeout. Fixed, the `SKIP LOCKED` stamp is
/// skipped (0 rows affected) and the scan returns immediately. The row's
/// `next_attempt_at` stays exactly as the lock holder will decide it. A stale
/// reader waiting behind the lock does not clobber it.
#[tokio::test]
async fn quota_blocked_outbox_relay_backoff_stamp_skips_a_concurrently_claimed_row() {
    let _serial = serial().await;
    let (url, _c) = setup_test_database_url_or_env().await;
    let mut conn = connect(&url).await;
    let mut locker_conn = connect(&url).await;

    install_global_router(ShardRouter::single());
    // No pool configured for shard 1 -- the row targets it, so the scan hits
    // the missing-pool `continue` branch that calls the backoff stamp.
    let sharded_pool = Some(ShardedDbPool::single(build_test_pool(&url)));

    const UNREACHABLE_SHARD: i32 = 1;
    let unreachable_wf = leaked("outbox_backoff_lock_contention");
    let id = diesel::insert_into(harvest_completion_trigger_outbox::table)
        .values(&NewCompletionTriggerOutboxDb {
            source_exec_id: Uuid::new_v4(),
            trigger_id: Uuid::new_v4(),
            target_shard: UNREACHABLE_SHARD,
            target_workflow_name: unreachable_wf.to_string(),
            target_workflow_id: format!("target-{}", Uuid::new_v4().simple()),
            target_input: serde_json::json!({}),
            queue_name: None,
            concurrency_key: None,
            concurrency_limit: None,
            priority: serde_json::to_value(Priority::default()).unwrap(),
            max_workflow_input_bytes: 1_000_000,
            tenant: None,
        })
        .get_result::<CompletionTriggerOutboxDb>(&mut conn)
        .await
        .expect("insert outbox row")
        .id;

    let shards = [ShardId::new(UNREACHABLE_SHARD)];

    // Hold the same row-level lock that `relay_gate_checked_start` would hold
    // for an entire in-flight relay. This simulates a peer replica mid-relay
    // on this row when this scan reaches its missing-pool branch.
    diesel::sql_query("BEGIN")
        .execute(&mut locker_conn)
        .await
        .expect("begin locker transaction");
    #[derive(diesel::QueryableByName)]
    struct LockedId {
        #[diesel(sql_type = diesel::sql_types::Uuid)]
        #[allow(dead_code)]
        id: Uuid,
    }
    diesel::sql_query("SELECT id FROM harvest_completion_trigger_outbox WHERE id = $1 FOR UPDATE")
        .bind::<diesel::sql_types::Uuid, _>(id)
        .get_result::<LockedId>(&mut locker_conn)
        .await
        .expect("locker holds the row");

    let scan = tokio::time::timeout(
        std::time::Duration::from_secs(5),
        enforce_completion_triggers_outbox(&mut conn, &NoOpMetrics, &sharded_pool, &shards),
    )
    .await;

    // Release the lock before asserting -- a failing assertion must not leave
    // the locker's transaction open across the rest of the test binary.
    diesel::sql_query("ROLLBACK")
        .execute(&mut locker_conn)
        .await
        .expect("rollback locker transaction");

    scan.expect(
        "the scan must not block waiting on a row a peer replica's relay \
         holds under FOR UPDATE -- a plain (non-SKIP-LOCKED) backoff stamp \
         would stall this entire scan, and every scanner duty behind it, on \
         someone else's in-flight relay (issue #1227 Finding 4, Codex \
         round-5 P2)",
    )
    .expect("outbox scan");

    assert_eq!(
        outbox_next_attempt_at(&mut conn, id).await,
        None,
        "the scan's SKIP LOCKED stamp must be skipped while a peer holds the \
         row's lock, not silently overwrite whatever next_attempt_at the \
         lock holder is about to decide"
    );

    // With the lock released, a fresh scan can now claim and back the row
    // off normally.
    enforce_completion_triggers_outbox(&mut conn, &NoOpMetrics, &sharded_pool, &shards)
        .await
        .expect("outbox scan after lock release");
    assert!(
        outbox_next_attempt_at(&mut conn, id)
            .await
            .is_some_and(|t| t > jiff::Timestamp::now()),
        "once the lock is released, the row must still receive its backoff \
         stamp normally"
    );
}

/// A failed source fires its trigger with the error that the run stores.
/// The input of the target is the outcome envelope, so its quota key is
/// that error. A history cap failure stores the cap reason, so the target
/// takes the key of the reason. SQLite twin:
/// `remote_frozen_triggers::a_history_cap_failure_of_a_failed_remote_cycle_reads_no_frozen_target`.
#[tokio::test]
async fn a_failed_source_starts_its_target_with_the_key_of_its_stored_error() {
    let _serial = serial().await;
    let (url, _c) = setup_test_database_url_or_env().await;
    let mut conn = connect(&url).await;
    autumn_harvest::shard::install_global_router(autumn_harvest::shard::ShardRouter::single());

    let source_wf = leaked("failed_key_source");
    let target_wf = leaked("failed_key_target");
    let trigger = autumn_harvest::completion_trigger::CompletionTrigger::new(source_wf, target_wf)
        .with_terminal_states(vec![
            autumn_harvest::completion_trigger::TerminalState::Failed,
        ])
        .with_input_mapping(autumn_harvest::completion_trigger::InputMapping::Outcome {
            projection: None,
        })
        .with_queue_name("default");
    let trigger_id = trigger.id;
    autumn_harvest::completion_trigger::sync_completion_triggers(&mut conn, &[trigger])
        .await
        .expect("register completion trigger");

    let source = start_root(
        &mut conn,
        source_wf,
        &format!("source-{}", Uuid::new_v4().simple()),
        serde_json::json!({}),
    )
    .await;
    let reason = format!(
        "{{\"type\":\"HistoryCapExceeded\",\"count\":1,\"cap\":1,\"workflow_type\":\"{source_wf}\"}}"
    );
    diesel::sql_query(
        "UPDATE harvest_workflow_executions SET state = 'FAILED', error = $2 WHERE id = $1",
    )
    .bind::<diesel::sql_types::Uuid, _>(source.as_uuid())
    .bind::<diesel::sql_types::Text, _>(&reason)
    .execute(&mut conn)
    .await
    .expect("fail the source");

    let guard = MetadataGuard::install_one(
        target_wf,
        QuotaPolicy::new("input.error").with_max_active_executions(100),
    );
    autumn_harvest::completion_trigger::evaluate_triggers_for_execution(
        &mut conn,
        source,
        autumn_harvest::completion_trigger::TerminalState::Failed,
        None,
    )
    .await
    .expect("evaluate the triggers");
    drop(guard);

    #[derive(diesel::QueryableByName)]
    struct KeyRow {
        #[diesel(sql_type = diesel::sql_types::Nullable<diesel::sql_types::Text>)]
        quota_key: Option<String>,
    }
    let row: KeyRow = diesel::sql_query(
        "SELECT quota_key FROM harvest_workflow_executions WHERE workflow_id = $1",
    )
    .bind::<diesel::sql_types::Text, _>(format!("completion-trigger-{trigger_id}-{source}"))
    .get_result(&mut conn)
    .await
    .expect("the target started");
    assert_eq!(
        row.quota_key.as_deref(),
        Some(reason.as_str()),
        "the key comes from the stored error"
    );
}
