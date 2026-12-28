//! Request-scoped start idempotency keys on the `SQLite` backend.
//!
//! Each test mirrors a Postgres test of `start_idempotency_tests.rs`. Two
//! starts with one key converge on one run for the retention window. The
//! key holds whatever the workflow id and the reuse policy of the second
//! start. A start that fails writes no claim, so a retry starts fresh.

// The `#[workflow]` macro references its input param through expansion.
#![allow(clippy::used_underscore_binding)]
// A `#[workflow]` must be `async`, even with no `.await`.
#![allow(clippy::unused_async)]

use std::path::PathBuf;
use std::sync::Arc;
use std::sync::atomic::{AtomicI64, Ordering};
use std::time::Duration;

use autumn_harvest::WorkflowIdReusePolicy;
use autumn_harvest::prelude::*;
use autumn_harvest::testing::{ReplayStatus, WorkflowReplayer};
use autumn_harvest_sqlite::{
    Admission, RunState, SqliteError, SqliteRuntime, StartOptions, StartOutcome,
};
use jiff::Timestamp;
use serde_json::{Value, json};

/// 2026-01-01T00:00:00Z in epoch milliseconds.
const T0: i64 = 1_767_225_600_000;

/// One day in milliseconds, the default window.
const DAY_MS: i64 = 86_400_000;

/// Completes with its input.
#[workflow]
async fn si_order(_ctx: &WorkflowContext, n: i64) -> Result<i64, String> {
    Ok(n)
}

/// A start that a two-second debounce holds.
#[workflow(debounce(key = "input.k", window = "2s"))]
async fn si_debounced(_ctx: &WorkflowContext, input: Value) -> Result<Value, String> {
    Ok(input)
}

/// Completes with its input. A test raises and lowers its input cap.
#[workflow]
async fn si_doc(_ctx: &WorkflowContext, input: Value) -> Result<Value, String> {
    Ok(input)
}

/// The size of a [`si_doc`] input: over the global cap, under the raised cap.
const WIDE_BYTES: usize = 3 * 1024 * 1024;

/// A `si_doc` input of [`WIDE_BYTES`] whose debounce key is `k`.
fn wide_input() -> Value {
    json!({ "k": "a", "blob": "x".repeat(WIDE_BYTES) })
}

/// The first `si_doc` deployment: a raised input cap and no admission option.
fn loose_doc() -> WorkflowInfo {
    WorkflowInfo {
        max_input_bytes: Some(4 * 1024 * 1024),
        ..si_doc_info()
    }
}

/// The later `si_doc` deployment. The cap falls to the global cap, a
/// debounce holds each start of `k`, and a schema requires `email`.
fn tight_doc() -> WorkflowInfo {
    WorkflowInfo {
        debounce: si_debounced_info().debounce,
        input_schema: Some(|| json!({ "type": "object", "required": ["email"] })),
        ..si_doc_info()
    }
}

/// A runtime on a file, with its clock in epoch milliseconds.
struct Fixture {
    _dir: tempfile::TempDir,
    path: PathBuf,
    clock: Arc<AtomicI64>,
    rt: SqliteRuntime,
}

impl Fixture {
    fn new() -> Self {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("si.db");
        let clock = Arc::new(AtomicI64::new(T0));
        let mut rt = SqliteRuntime::open(&path).unwrap();
        rt.register_workflow(&si_order_info());
        rt.register_workflow(&si_debounced_info());
        let ticks = clock.clone();
        rt.set_clock(move || Timestamp::from_millisecond(ticks.load(Ordering::SeqCst)).unwrap());
        Self {
            _dir: dir,
            path,
            clock,
            rt,
        }
    }

    fn advance(&self, ms: i64) {
        self.clock.fetch_add(ms, Ordering::SeqCst);
    }

    /// A keyed start of `si_order` under `workflow_id` and `policy`.
    fn start(
        &mut self,
        workflow_id: &str,
        key: &str,
        policy: WorkflowIdReusePolicy,
    ) -> Result<StartOutcome, SqliteError> {
        self.rt.start_workflow_with_options(
            "si_order",
            json!(1),
            StartOptions::new()
                .workflow_id(workflow_id)
                .reuse_policy(policy)
                .idempotency_key(key),
        )
    }

    fn raw(&self) -> rusqlite::Connection {
        rusqlite::Connection::open(&self.path).unwrap()
    }

    fn count(&self, sql: &str, param: &str) -> i64 {
        self.raw()
            .query_row(sql, [param], |row| row.get(0))
            .unwrap()
    }

    /// The runs of `workflow_name`.
    fn runs(&self, workflow_name: &str) -> i64 {
        self.count(
            "SELECT COUNT(*) FROM harvest_executions WHERE workflow_name = ?1",
            workflow_name,
        )
    }

    /// The `WorkflowStarted` events in the file.
    fn started_events(&self) -> i64 {
        self.count(
            "SELECT COUNT(*) FROM harvest_events WHERE json_extract(event_json, '$.type') = ?1",
            "WorkflowStarted",
        )
    }

    /// The claim rows of `key` on `si_order`.
    fn claims(&self, key: &str) -> i64 {
        self.count(
            "SELECT COUNT(*) FROM harvest_start_idempotency \
             WHERE workflow_name = 'si_order' AND idempotency_key = ?1",
            key,
        )
    }

    /// The run that the claim of `key` on `si_order` names.
    fn pointer(&self, key: &str) -> ExecutionId {
        self.raw()
            .query_row(
                "SELECT exec_id FROM harvest_start_idempotency \
                 WHERE workflow_name = 'si_order' AND idempotency_key = ?1",
                [key],
                |row| row.get::<_, String>(0),
            )
            .unwrap()
            .parse()
            .unwrap()
    }
}

fn created(outcome: &StartOutcome) -> ExecutionId {
    assert!(outcome.created, "the start creates the run: {outcome:?}");
    assert!(!outcome.deduplicated, "{outcome:?}");
    outcome.exec_id
}

/// Drives `exec` to its end and checks that its history replays.
async fn assert_replays(rt: &mut SqliteRuntime, exec: ExecutionId) {
    let state = rt.run_until_blocked(exec).await.unwrap();
    assert!(matches!(state, RunState::Completed(_)), "{state:?}");
    let report = WorkflowReplayer::new()
        .register_fn("si_order", si_order_info().handler)
        .replay_from_events(rt.load_history(exec).unwrap())
        .await;
    assert!(
        matches!(report.status, ReplayStatus::ReplaySucceeded),
        "{report}"
    );
}

/// Twin of `same_key_dedups_to_the_same_execution`. A second start with
/// the same key and another workflow id returns the first run. The file
/// holds one run and one `WorkflowStarted` event.
#[tokio::test]
async fn same_key_dedups_to_the_same_execution() {
    let mut f = Fixture::new();
    let first = f
        .start("wid-a", "delivery-1", WorkflowIdReusePolicy::AllowDuplicate)
        .unwrap();
    let exec = created(&first);

    let second = f
        .start("wid-b", "delivery-1", WorkflowIdReusePolicy::AllowDuplicate)
        .unwrap();
    assert_eq!(second.exec_id, exec, "the dedup returns the first run");
    assert!(!second.created, "{second:?}");
    assert!(second.deduplicated, "{second:?}");

    assert_eq!(f.runs("si_order"), 1, "exactly one run");
    assert_eq!(f.started_events(), 1, "exactly one WorkflowStarted");
    assert_replays(&mut f.rt, exec).await;
}

/// Twin of `distinct_keys_start_distinct_runs`.
#[tokio::test]
async fn distinct_keys_start_distinct_runs() {
    let mut f = Fixture::new();
    for (i, key) in ["k1", "k2"].iter().enumerate() {
        let outcome = f
            .start(
                &format!("wid-{i}"),
                key,
                WorkflowIdReusePolicy::AllowDuplicate,
            )
            .unwrap();
        created(&outcome);
    }
    assert_eq!(f.runs("si_order"), 2, "two runs");
    assert_eq!(f.started_events(), 2);
}

/// Twin of `hundred_same_key_reserves_yield_one_execution`. One hundred
/// starts of one key converge on one run.
#[tokio::test]
async fn hundred_same_key_reserves_yield_one_execution() {
    let mut f = Fixture::new();
    let mut first: Option<ExecutionId> = None;
    let mut dedups = 0;
    for i in 0..100 {
        let outcome = f
            .start(
                &format!("wid-{i}"),
                "same",
                WorkflowIdReusePolicy::AllowDuplicate,
            )
            .unwrap();
        if outcome.deduplicated {
            assert_eq!(
                Some(outcome.exec_id),
                first,
                "each dedup names the first run"
            );
            dedups += 1;
        } else {
            assert!(first.is_none(), "only the first call creates");
            first = Some(created(&outcome));
        }
    }
    assert_eq!(dedups, 99);
    assert_eq!(f.runs("si_order"), 1);
    assert_eq!(f.started_events(), 1);
}

/// Twin of `key_is_reusable_after_the_window_elapses`. Past the window the
/// key starts a new run.
#[tokio::test]
async fn key_is_reusable_after_the_window_elapses() {
    let mut f = Fixture::new();
    let first = f
        .start("wid-1", "daily", WorkflowIdReusePolicy::AllowDuplicate)
        .unwrap();
    created(&first);

    f.advance(2 * DAY_MS);
    let second = f
        .start("wid-2", "daily", WorkflowIdReusePolicy::AllowDuplicate)
        .unwrap();
    let exec = created(&second);
    assert_ne!(exec, first.exec_id, "an expired key starts a new run");
    assert_eq!(f.pointer("daily"), exec, "the claim names the new run");
    assert_eq!(f.runs("si_order"), 2, "two runs");
}

/// The window comes from the runtime. A one-second window expires a key
/// after one second, and not before.
#[tokio::test]
async fn the_window_of_the_runtime_bounds_the_key() {
    let mut f = Fixture::new();
    f.rt.set_start_idempotency_window(Duration::from_secs(1));
    let first = f
        .start("wid-1", "short", WorkflowIdReusePolicy::AllowDuplicate)
        .unwrap();
    created(&first);

    f.advance(999);
    let inside = f
        .start("wid-2", "short", WorkflowIdReusePolicy::AllowDuplicate)
        .unwrap();
    assert!(inside.deduplicated, "{inside:?}");

    f.advance(1);
    let outside = f
        .start("wid-3", "short", WorkflowIdReusePolicy::AllowDuplicate)
        .unwrap();
    created(&outside);
}

/// Twin of `reserve_rolls_back_when_the_start_fails`. A start that the
/// reuse policy refuses leaves no claim, so a retry can start fresh.
#[tokio::test]
async fn reserve_rolls_back_when_the_start_fails() {
    let mut f = Fixture::new();
    let seeded = f
        .start("collide", "seed-key", WorkflowIdReusePolicy::AllowDuplicate)
        .unwrap();
    created(&seeded);

    let refused = f.start("collide", "k-fail", WorkflowIdReusePolicy::RejectDuplicate);
    assert!(
        matches!(refused, Err(SqliteError::AlreadyExists { .. })),
        "{refused:?}"
    );
    assert_eq!(f.claims("k-fail"), 0, "the refused start leaves no claim");
}

/// Twin of `dangling_claim_is_reclaimed`. A claim whose run retention
/// deleted gives a fresh run, and the claim names that run.
#[tokio::test]
async fn dangling_claim_is_reclaimed() {
    let mut f = Fixture::new();
    let first = f
        .start("wid-1", "orphan", WorkflowIdReusePolicy::AllowDuplicate)
        .unwrap();
    let orig = created(&first);

    let raw = f.raw();
    raw.execute(
        "DELETE FROM harvest_events WHERE exec_id = ?1",
        [orig.to_string()],
    )
    .unwrap();
    raw.execute(
        "DELETE FROM harvest_executions WHERE exec_id = ?1",
        [orig.to_string()],
    )
    .unwrap();
    drop(raw);

    let second = f
        .start("wid-2", "orphan", WorkflowIdReusePolicy::AllowDuplicate)
        .unwrap();
    let exec = created(&second);
    assert_ne!(exec, orig);
    assert_eq!(f.pointer("orphan"), exec, "the claim names the new run");
    assert_eq!(f.claims("orphan"), 1);
}

/// Twin of `fresh_key_attaching_to_existing_run_repoints_claim`. A fresh
/// key whose workflow id attaches to a live run names that run. A retry of
/// the key then dedups onto it with no churn.
#[tokio::test]
async fn fresh_key_attaching_to_existing_run_repoints_claim() {
    let mut f = Fixture::new();
    let seeded = f
        .start(
            "wid-shared",
            "seed-key",
            WorkflowIdReusePolicy::AllowDuplicate,
        )
        .unwrap();
    let existing = created(&seeded);

    let attached = f
        .start(
            "wid-shared",
            "fresh-key",
            WorkflowIdReusePolicy::AllowDuplicate,
        )
        .unwrap();
    assert_eq!(attached.exec_id, existing, "{attached:?}");
    assert!(!attached.created, "{attached:?}");
    assert!(
        !attached.deduplicated,
        "a fresh key reports no dedup: {attached:?}"
    );
    assert_eq!(f.pointer("fresh-key"), existing);

    let retry = f
        .start(
            "wid-shared",
            "fresh-key",
            WorkflowIdReusePolicy::AllowDuplicate,
        )
        .unwrap();
    assert_eq!(retry.exec_id, existing);
    assert!(retry.deduplicated, "{retry:?}");
    assert_eq!(f.claims("fresh-key"), 1, "one claim row");
    assert_eq!(f.pointer("fresh-key"), existing);
}

/// Twin of `dedup_hit_short_circuits_reject_duplicate`. A hit of the key
/// skips the reuse matrix, so `RejectDuplicate` returns the run.
#[tokio::test]
async fn dedup_hit_short_circuits_reject_duplicate() {
    let mut f = Fixture::new();
    let first = f
        .start("wid-a", "k-reject", WorkflowIdReusePolicy::AllowDuplicate)
        .unwrap();
    let exec = created(&first);

    let second = f
        .start("wid-a", "k-reject", WorkflowIdReusePolicy::RejectDuplicate)
        .unwrap();
    assert_eq!(second.exec_id, exec);
    assert!(second.deduplicated, "{second:?}");
    assert_eq!(f.runs("si_order"), 1);
}

/// Twin of `purge_deletes_only_expired_rows`. The sweep deletes only the
/// claims past the window.
#[tokio::test]
async fn purge_deletes_only_expired_rows() {
    let mut f = Fixture::new();
    f.start("wid-old", "expired", WorkflowIdReusePolicy::AllowDuplicate)
        .unwrap();
    f.advance(2 * DAY_MS);
    f.start("wid-fresh", "fresh", WorkflowIdReusePolicy::AllowDuplicate)
        .unwrap();

    let deleted = f.rt.sweep_expired_start_idempotency().unwrap();
    assert_eq!(deleted, 1, "exactly the expired row");
    assert_eq!(f.claims("fresh"), 1, "the fresh claim survives");
    assert_eq!(f.claims("expired"), 0, "the expired claim is gone");
}

/// A key of a run of another tenant is a conflict, never a replay of that
/// run. Twin of the tenant check of the Postgres dedup branch.
#[tokio::test]
async fn a_tenant_start_does_not_replay_another_tenants_key() {
    let mut f = Fixture::new();
    let first =
        f.rt.start_workflow_with_options(
            "si_order",
            json!(1),
            StartOptions::new().tenant("acme").idempotency_key("shared"),
        )
        .unwrap();
    created(&first);

    let other = f.rt.start_workflow_with_options(
        "si_order",
        json!(1),
        StartOptions::new()
            .tenant("globex")
            .idempotency_key("shared"),
    );
    assert!(
        matches!(other, Err(SqliteError::TenantConflict { .. })),
        "{other:?}"
    );
    assert_eq!(f.runs("si_order"), 1);
}

/// A keyed admission dedups as a plain keyed start does. A key on a type
/// that a debounce holds is refused with the Postgres text.
#[tokio::test]
async fn a_keyed_admission_dedups_and_a_keyed_deferral_is_refused() {
    let mut f = Fixture::new();
    let first =
        f.rt.admit_start(
            "si_order",
            json!(1),
            StartOptions::new().idempotency_key("adm"),
        )
        .unwrap();
    let Admission::Started(first) = first else {
        panic!("a plain type starts: {first:?}");
    };
    let exec = created(&first);
    let second =
        f.rt.admit_start(
            "si_order",
            json!(1),
            StartOptions::new().idempotency_key("adm"),
        )
        .unwrap();
    assert!(
        matches!(second, Admission::Started(outcome) if outcome.deduplicated && outcome.exec_id == exec),
        "{second:?}"
    );

    let deferred = f.rt.admit_start(
        "si_debounced",
        json!({ "k": "a" }),
        StartOptions::new().idempotency_key("held"),
    );
    match deferred {
        Err(SqliteError::InvalidAdmission(message)) => assert_eq!(
            message,
            "idempotency_key cannot be combined with throttle/debounce/batch start"
        ),
        other => panic!("a keyed deferral is refused: {other:?}"),
    }
}

/// Twin of `fairness_key_on_a_throttled_start_is_a_400`. A held start fires
/// later with the quota key of its run, so an explicit fairness key is
/// refused before the start is held.
#[tokio::test]
async fn a_fairness_key_on_a_deferred_start_is_refused() {
    let mut f = Fixture::new();
    let deferred = f.rt.admit_start(
        "si_debounced",
        json!({ "k": "a" }),
        StartOptions::new().fairness_key("acme"),
    );
    match deferred {
        Err(SqliteError::InvalidAdmission(message)) => assert_eq!(
            message,
            "fairness_key cannot be combined with throttle/debounce/batch start"
        ),
        other => panic!("a keyed deferral is refused: {other:?}"),
    }
    assert_eq!(f.rt.pending_starts().unwrap().len(), 0);
}

/// A committed key replays its run after the type tightens. A lower input
/// cap, a new debounce and a new schema govern a fresh start only. So each
/// keyed entry returns the first run, as the Postgres committed-replay
/// probe does, and a fresh key still meets the cap.
#[tokio::test]
async fn a_committed_key_replays_after_its_type_tightens() {
    let mut f = Fixture::new();
    f.rt.register_workflow(&loose_doc());
    let first =
        f.rt.start_workflow_with_options(
            "si_doc",
            wide_input(),
            StartOptions::new().idempotency_key("tight"),
        )
        .unwrap();
    let exec = created(&first);

    f.rt.register_workflow(&tight_doc());
    let keyed = || StartOptions::new().idempotency_key("tight");
    let started =
        f.rt.start_workflow_with_options("si_doc", wide_input(), keyed());
    assert!(
        matches!(&started, Ok(o) if o.exec_id == exec && o.deduplicated && !o.created),
        "{started:?}"
    );
    let admitted = f.rt.admit_start("si_doc", wide_input(), keyed());
    assert!(
        matches!(&admitted, Ok(Admission::Started(o)) if o.exec_id == exec && o.deduplicated),
        "{admitted:?}"
    );
    let relayed =
        f.rt.start_workflow_undeferred("si_doc", wide_input(), keyed());
    assert!(
        matches!(&relayed, Ok(o) if o.exec_id == exec && o.deduplicated),
        "{relayed:?}"
    );

    let fresh = f.rt.start_workflow_with_options(
        "si_doc",
        wide_input(),
        StartOptions::new().idempotency_key("fresh"),
    );
    assert!(
        matches!(fresh, Err(SqliteError::PayloadTooLarge { .. })),
        "a fresh key meets the lower cap: {fresh:?}"
    );
    assert_eq!(f.runs("si_doc"), 1);
}

/// A key of a run of another tenant never replays, also after the type
/// tightens. The retry falls through to the fresh-start checks, and the
/// start then refuses the crossed tenant.
#[tokio::test]
async fn a_crossed_tenant_retry_is_refused_after_its_type_tightens() {
    let mut f = Fixture::new();
    f.rt.register_workflow(&loose_doc());
    let first =
        f.rt.start_workflow_with_options(
            "si_doc",
            wide_input(),
            StartOptions::new().tenant("acme").idempotency_key("shared"),
        )
        .unwrap();
    created(&first);

    f.rt.register_workflow(&tight_doc());
    let globex = || {
        StartOptions::new()
            .tenant("globex")
            .idempotency_key("shared")
    };
    let wide =
        f.rt.start_workflow_with_options("si_doc", wide_input(), globex());
    assert!(
        matches!(wide, Err(SqliteError::PayloadTooLarge { .. })),
        "the crossed retry meets the fresh-start checks: {wide:?}"
    );
    let small =
        f.rt.start_workflow_undeferred("si_doc", json!({ "n": 1 }), globex());
    assert!(
        matches!(small, Err(SqliteError::TenantConflict { .. })),
        "{small:?}"
    );
    assert_eq!(f.runs("si_doc"), 1);
}

/// A key past its window holds no live claim. Its retry is a fresh start,
/// so the tightened type refuses it.
#[tokio::test]
async fn a_key_past_its_window_meets_the_tightened_type() {
    let mut f = Fixture::new();
    f.rt.register_workflow(&loose_doc());
    let first =
        f.rt.start_workflow_with_options(
            "si_doc",
            wide_input(),
            StartOptions::new().idempotency_key("stale"),
        )
        .unwrap();
    created(&first);

    f.advance(DAY_MS + 1);
    f.rt.register_workflow(&tight_doc());
    let retry = f.rt.start_workflow_with_options(
        "si_doc",
        wide_input(),
        StartOptions::new().idempotency_key("stale"),
    );
    assert!(
        matches!(retry, Err(SqliteError::PayloadTooLarge { .. })),
        "{retry:?}"
    );
    assert_eq!(f.runs("si_doc"), 1);
}
