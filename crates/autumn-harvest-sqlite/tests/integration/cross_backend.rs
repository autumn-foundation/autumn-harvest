//! Cross-backend replay guarantee (AC5).
//!
//! A history written by the `SQLite` backend replays cleanly on the core engine's
//! own (Postgres-oriented) [`WorkflowReplayer`]. Both backends serialize the *same*
//! [`WorkflowEvent`] with `serde_json` in the shared adjacently-tagged form. The
//! claim is **per-event encoding byte-identity + replay-equivalent event SETS**,
//! not identical event streams. The Postgres engine also appends an
//! `ActivityStarted` on claim, which this backend never writes. The two replay the
//! same because `HistoryMatcher::scan_activity_terminal` skips `ActivityStarted`.
//! The PG-shaped-history test below exercises that.

// The `#[workflow]` macro references the workflow's input parameter, so a
// deliberately-unused param reads as a "used underscore binding" through the
// expansion.
#![allow(clippy::used_underscore_binding)]
// The terminal-failure workflow fixtures return immediately (no `.await`).
#![allow(clippy::unused_async)]

use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

use autumn_harvest::failure::ERROR_TYPE_HANDLER_PANIC;
use autumn_harvest::policy::RetryPolicy;
use autumn_harvest::prelude::*;
use autumn_harvest::testing::{ReplayStatus, WorkflowReplayer};
use autumn_harvest::{ActivityExecId, WorkerId};
use autumn_harvest_sqlite::{ActivitySpec, ExecutionOutcome, RunState, SqliteRuntime};
use serde_json::json;

#[workflow]
async fn single_activity(ctx: &WorkflowContext, n: i64) -> Result<i64, String> {
    let out = ctx
        .execute_activity_raw("work", json!(n), "default")
        .await
        .map_err(|e| e.to_string())?;
    Ok(out.as_i64().ok_or("bad activity output")? * 2)
}

/// Mints a deterministic UUID (a frozen side effect) BEFORE its first suspension,
/// then runs an activity. The frozen value must survive to history so replay
/// reproduces it byte-identically rather than re-minting a different UUID.
#[workflow]
async fn side_effect_then_activity(
    ctx: &WorkflowContext,
    n: i64,
) -> Result<serde_json::Value, String> {
    let id = ctx.new_uuid().to_string();
    let out = ctx
        .execute_activity_raw("work", json!(n), "default")
        .await
        .map_err(|e| e.to_string())?;
    Ok(json!({ "id": id, "doubled": out.as_i64().unwrap_or_default() * 2 }))
}

async fn run_to_completion_on_sqlite() -> Vec<WorkflowEvent> {
    let mut rt = SqliteRuntime::open_in_memory().unwrap();
    rt.register_workflow(&single_activity_info());
    rt.register_activity_raw(
        "work",
        ActivitySpec::new(1, |input: serde_json::Value| {
            Ok(json!(input.as_i64().unwrap()))
        }),
    );
    let exec = rt.start_workflow("single_activity", json!(3)).unwrap();

    let state = rt.run_until_blocked(exec).await.unwrap();
    assert!(matches!(state, RunState::Completed(ref v) if v.as_i64() == Some(6)));
    rt.load_history(exec).unwrap()
}

// ── AC5: the `SQLite` history replays cleanly on the core replayer ─────────────

#[tokio::test]
async fn sqlite_history_replays_on_core_replayer() {
    let history = run_to_completion_on_sqlite().await;

    let report = WorkflowReplayer::new()
        .register_fn("single_activity", single_activity_info().handler)
        .replay_from_events(history)
        .await;

    assert!(
        matches!(report.status, ReplayStatus::ReplaySucceeded),
        "`SQLite`-written history must replay cleanly on the core engine:\n{report}"
    );
}

// ── AC5: every event's JSON encoding is canonical (byte-stable round-trip) ───

#[tokio::test]
async fn each_event_json_roundtrips_byte_identically() {
    let history = run_to_completion_on_sqlite().await;
    assert!(!history.is_empty());

    for event in &history {
        let once = serde_json::to_string(event).unwrap();
        // Re-parse with the SAME adjacently-tagged `WorkflowEvent` derive that
        // Postgres uses, and re-serialize. A canonical encoding round-trips
        // byte-identically. That is a *necessary condition* for cross-backend
        // byte-identity, not a proof against a PG-written stream. The golden
        // assertion below pins one concrete encoding.
        let parsed: WorkflowEvent = serde_json::from_str(&once).unwrap();
        let twice = serde_json::to_string(&parsed).unwrap();
        assert_eq!(once, twice, "event JSON must be byte-stable: {once}");
        assert!(
            once.contains("\"type\":"),
            "adjacently-tagged encoding must carry a `type` tag: {once}"
        );
    }
}

// ── AC5: a concrete GOLDEN encoding — makes "byte-identical to the core" real ──
//
// `single_activity(3)` completes with output `6`. The SQLite backend must STORE its
// terminal `WorkflowCompleted` event as this exact byte string. The shared
// `WorkflowEvent` serde derive of the Postgres backend produces the same bytes.
// It is a tripwire for an accidental core encoding change that a self-round-trip
// test would not catch.

#[tokio::test]
async fn stored_event_matches_golden_encoding() {
    const GOLDEN_WORKFLOW_COMPLETED: &str = r#"{"type":"WorkflowCompleted","data":{"output":6}}"#;

    let history = run_to_completion_on_sqlite().await;
    let completed = history
        .iter()
        .find(|e| matches!(e, WorkflowEvent::WorkflowCompleted { .. }))
        .expect("a completed run has a WorkflowCompleted event");

    let stored = serde_json::to_string(completed).unwrap();
    assert_eq!(
        stored, GOLDEN_WORKFLOW_COMPLETED,
        "the stored event must be byte-identical to the shared core encoding"
    );
}

// ── AC5: event-SET equivalence — a genuinely PG-shaped history replays ───────
//
// The Postgres engine appends an `ActivityStarted` on claim that this backend
// never writes, so the two backends' event *streams* differ. They are
// replay-equivalent because `HistoryMatcher::scan_activity_terminal` skips
// `ActivityStarted`. The test proves it directly on the in-memory core
// `WorkflowReplayer`. A PG-shaped history replays cleanly, including the
// `ActivityStarted` that this backend omits.

#[tokio::test]
async fn pg_shaped_history_with_activity_started_is_replay_equivalent() {
    let activity_id = ActivityExecId::new();
    let pg_history = vec![
        WorkflowEvent::workflow_started(json!(4), jiff::Timestamp::now()),
        WorkflowEvent::ActivityScheduled {
            activity_id,
            name: "work".to_string(),
            input: json!(4),
            queue: "default".to_string(),
        },
        WorkflowEvent::ActivityStarted {
            activity_id,
            worker_id: WorkerId::new("pg-worker-1"),
        },
        WorkflowEvent::ActivityCompleted {
            activity_id,
            output: json!(4),
        },
    ];

    let report = WorkflowReplayer::new()
        .register_fn("single_activity", single_activity_info().handler)
        .replay_from_events(pg_history)
        .await;

    assert!(
        matches!(report.status, ReplayStatus::ReplaySucceeded),
        "a PG-shaped history (with the ActivityStarted this backend omits) must be \
         replay-equivalent:\n{report}"
    );
}

// ── Deterministic side effect: the frozen value persists across a reopen and is
//    NOT re-minted on replay ────────────────────────────────────────────────────

#[tokio::test]
async fn deterministic_side_effect_persists_and_replays_byte_identically() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("harvest.sqlite3");

    // Run to completion on the SQLite backend, then "crash" (drop).
    let (exec, recorded_id) = {
        let mut rt = SqliteRuntime::open(&path).unwrap();
        rt.register_workflow(&side_effect_then_activity_info());
        rt.register_activity_raw(
            "work",
            ActivitySpec::new(1, |input: serde_json::Value| {
                Ok(json!(input.as_i64().unwrap()))
            }),
        );
        let exec = rt
            .start_workflow("side_effect_then_activity", json!(4))
            .unwrap();
        let state = rt.run_until_blocked(exec).await.unwrap();
        let RunState::Completed(out) = state else {
            panic!("expected completion, got {state:?}");
        };
        let id = out["id"].as_str().unwrap().to_string();
        (exec, id)
    };

    // Reopen the file and read back the durable history: the frozen side effect
    // MUST be present (it rode the same suspending batch as the activity).
    let rt2 = SqliteRuntime::open(&path).unwrap();
    let events = rt2.load_history(exec).unwrap();
    assert!(
        events
            .iter()
            .any(|e| matches!(e, WorkflowEvent::SideEffectRecorded { .. })),
        "the deterministic side effect must be persisted, not dropped"
    );

    // Replay via the core engine: the frozen UUID is matched from history, never
    // re-minted, so replay succeeds and reproduces the same id byte-for-byte.
    let report = WorkflowReplayer::new()
        .register_fn(
            "side_effect_then_activity",
            side_effect_then_activity_info().handler,
        )
        .replay_from_events(events)
        .await;
    assert!(
        matches!(report.status, ReplayStatus::ReplaySucceeded),
        "a history with a frozen side effect must replay byte-identically:\n{report}"
    );
    assert_eq!(recorded_id.len(), 36, "the recorded UUID is a real v7 UUID");
}

// ── The real workflow_name reaches ctx.info() (issue #1069) ────────────────────
//
// A workflow that reads the replay-safe `ctx.info().workflow_type` (issue #698) must
// see the REAL registered handler name. The Postgres worker injects it the same way.
// The lighter core entry point hard-codes an EMPTY workflow_name. The caps-carrying
// entry point passes the real name into `ctx.info().workflow_type`. This matters for
// cross-backend byte-identity. An activity input records the value, so an empty name
// would break the shared-history guarantee.

#[workflow]
async fn records_workflow_type(ctx: &WorkflowContext, _n: i64) -> Result<String, String> {
    // Read the run's own type and route it through an activity input (so the
    // value is recorded in history and must replay byte-identically).
    let wf_type = ctx.info().workflow_type;
    let echoed = ctx
        .execute_activity_raw("echo_str", json!(wf_type), "default")
        .await
        .map_err(|e| e.to_string())?;
    Ok(echoed.as_str().unwrap_or_default().to_string())
}

#[tokio::test]
async fn workflow_type_reaches_ctx_info_and_replays_on_core() {
    let mut rt = SqliteRuntime::open_in_memory().unwrap();
    rt.register_workflow(&records_workflow_type_info());
    rt.register_activity_raw(
        "echo_str",
        ActivitySpec::new(1, |input: serde_json::Value| Ok(input)),
    );
    let exec = rt
        .start_workflow("records_workflow_type", json!(0))
        .unwrap();

    let state = rt.run_until_blocked(exec).await.unwrap();
    // The workflow observed its REAL registered type, NOT "".
    assert!(
        matches!(state, RunState::Completed(ref v) if v == "records_workflow_type"),
        "ctx.info().workflow_type must be the real registered name, not empty, got {state:?}"
    );

    // The activity input recorded the real name into history.
    let history = rt.load_history(exec).unwrap();
    assert!(
        history.iter().any(|e| matches!(
            e,
            WorkflowEvent::ActivityScheduled { input, .. }
                if input.as_str() == Some("records_workflow_type")
        )),
        "the recorded activity input must carry the real workflow type:\n{history:?}"
    );

    // Cross-backend guarantee: the history replays byte-identically on the core.
    let report = WorkflowReplayer::new()
        .register_fn(
            "records_workflow_type",
            records_workflow_type_info().handler,
        )
        .replay_from_events(history)
        .await;
    assert!(
        matches!(report.status, ReplayStatus::ReplaySucceeded),
        "a history recording ctx.info().workflow_type must replay on the core:\n{report}"
    );
}

// ── The real workflow_id reaches ctx.info() (issue #1069) ──────────────────────────
//
// `ctx.info().workflow_id` is the replay-safe, run-scoped BUSINESS id (issue #698).
// Its documented use is minting idempotency keys. A workflow must see a NON-EMPTY,
// per-run-DISTINCT value, as on Postgres, which injects
// `StartWorkflowParams.workflow_id`. The drive path once passed `span_meta = None`.
// The core then set `ctx.info().workflow_id` to `""` for EVERY execution. All runs
// collapsed onto one empty id, which silently diverged from Postgres. An activity
// input carries the value, so history records it and it must replay byte-identically.

#[workflow]
async fn records_workflow_id(ctx: &WorkflowContext, _n: i64) -> Result<String, String> {
    // Read the run's own business id and route it through an activity input (so the
    // value is recorded in history and must replay byte-identically).
    let wf_id = ctx.info().workflow_id;
    let echoed = ctx
        .execute_activity_raw("echo_str", json!(wf_id), "default")
        .await
        .map_err(|e| e.to_string())?;
    Ok(echoed.as_str().unwrap_or_default().to_string())
}

#[tokio::test]
async fn workflow_id_is_never_empty_and_distinct_across_executions() {
    let mut rt = SqliteRuntime::open_in_memory().unwrap();
    rt.register_workflow(&records_workflow_id_info());
    rt.register_activity_raw(
        "echo_str",
        ActivitySpec::new(1, |input: serde_json::Value| Ok(input)),
    );

    // Two DISTINCT executions of the same workflow, neither given a business id.
    let e1 = rt.start_workflow("records_workflow_id", json!(0)).unwrap();
    let e2 = rt.start_workflow("records_workflow_id", json!(0)).unwrap();

    let s1 = rt.run_until_blocked(e1).await.unwrap();
    let s2 = rt.run_until_blocked(e2).await.unwrap();

    let RunState::Completed(v1) = s1 else {
        panic!("e1 did not complete: {s1:?}");
    };
    let RunState::Completed(v2) = s2 else {
        panic!("e2 did not complete: {s2:?}");
    };
    let id1 = v1.as_str().unwrap_or_default().to_string();
    let id2 = v2.as_str().unwrap_or_default().to_string();

    // (a) never empty. The regression made both `""`.
    assert!(
        !id1.is_empty(),
        "workflow_id must never be empty, got e1={id1:?}"
    );
    assert!(
        !id2.is_empty(),
        "workflow_id must never be empty, got e2={id2:?}"
    );
    // (c) distinct across distinct executions. Otherwise ALL runs collapse onto one
    // idempotency key.
    assert_ne!(
        id1, id2,
        "distinct executions must observe distinct workflow_id (no collapse)"
    );
    // Default parity: when no business id is supplied the default is the execution
    // id's string form, guaranteeing (a) never-empty and (c) distinct by construction.
    assert_eq!(
        id1,
        e1.to_string(),
        "default workflow_id must be the exec id's string form"
    );
    assert_eq!(
        id2,
        e2.to_string(),
        "default workflow_id must be the exec id's string form"
    );
}

#[tokio::test]
async fn caller_supplied_workflow_id_is_observed_exactly_and_replays() {
    let mut rt = SqliteRuntime::open_in_memory().unwrap();
    rt.register_workflow(&records_workflow_id_info());
    rt.register_activity_raw(
        "echo_str",
        ActivitySpec::new(1, |input: serde_json::Value| Ok(input)),
    );

    // (d) A caller-supplied business id must be observed EXACTLY (cross-backend
    // parity with Postgres `StartWorkflowParams.workflow_id`).
    let exec = rt
        .start_workflow_with_id("records_workflow_id", "subscription-42", json!(0))
        .unwrap();
    let state = rt.run_until_blocked(exec).await.unwrap();
    assert!(
        matches!(state, RunState::Completed(ref v) if v == "subscription-42"),
        "ctx.info().workflow_id must equal the caller-supplied business id, got {state:?}"
    );

    // The activity input recorded the business id into history.
    let history = rt.load_history(exec).unwrap();
    assert!(
        history.iter().any(|e| matches!(
            e,
            WorkflowEvent::ActivityScheduled { input, .. }
                if input.as_str() == Some("subscription-42")
        )),
        "the recorded activity input must carry the business workflow_id:\n{history:?}"
    );

    // (b) Replay-stability: a core replay re-drives the recorded history in every
    // cycle with the same business id. A workflow_id that varies per cycle would
    // change the recorded activity input and fail replay. The replayer reads
    // `workflow_id` from the execution row (issue #698). So pass it explicitly, as
    // the Postgres worker injects it.
    let report = WorkflowReplayer::new()
        .register_fn("records_workflow_id", records_workflow_id_info().handler)
        .with_workflow_id("subscription-42")
        .replay_from_events(history)
        .await;
    assert!(
        matches!(report.status, ReplayStatus::ReplaySucceeded),
        "a history recording ctx.info().workflow_id must replay on the core:\n{report}"
    );
}

// ── A NON-BLANK workflow_id is stored VERBATIM (issue #1069) ─────────────────────────
//
// The rustdoc promises that the workflow sees EXACTLY the caller-supplied id. The
// Postgres start path carries `workflow_id` verbatim. The SQLite start path once
// TRIMMED a non-blank id before it persisted it. So `"  tenant  "` read as `"tenant"`.
// That diverged from Postgres and collapsed distinct ids such as `"tenant"` and
// `"  tenant  "` onto one value. Trimming is ONLY for the is-blank check. A
// whitespace-only id still defaults to the exec-id string.
#[tokio::test]
async fn nonblank_workflow_id_is_stored_verbatim_not_trimmed() {
    let mut rt = SqliteRuntime::open_in_memory().unwrap();
    rt.register_workflow(&records_workflow_id_info());
    rt.register_activity_raw(
        "echo_str",
        ActivitySpec::new(1, |input: serde_json::Value| Ok(input)),
    );

    // A non-blank id with surrounding whitespace must be observed VERBATIM, not
    // trimmed to `"tenant"`.
    let padded = rt
        .start_workflow_with_id("records_workflow_id", "  tenant  ", json!(0))
        .unwrap();
    let padded_state = rt.run_until_blocked(padded).await.unwrap();
    let RunState::Completed(padded_v) = padded_state else {
        panic!("padded run did not complete: {padded_state:?}");
    };
    assert_eq!(
        padded_v.as_str(),
        Some("  tenant  "),
        "a non-blank workflow_id must be observed verbatim, spaces preserved"
    );

    // The padded id must NOT collapse onto the trimmed id — distinct external ids
    // stay distinct.
    let trimmed = rt
        .start_workflow_with_id("records_workflow_id", "tenant", json!(0))
        .unwrap();
    let trimmed_state = rt.run_until_blocked(trimmed).await.unwrap();
    let RunState::Completed(trimmed_v) = trimmed_state else {
        panic!("trimmed run did not complete: {trimmed_state:?}");
    };
    assert_ne!(
        padded_v.as_str(),
        trimmed_v.as_str(),
        "a padded workflow_id must not collapse onto its trimmed form"
    );

    // A whitespace-only id still defaults to the exec-id string form (blank-default
    // behavior preserved).
    let blank = rt
        .start_workflow_with_id("records_workflow_id", "   ", json!(0))
        .unwrap();
    let blank_state = rt.run_until_blocked(blank).await.unwrap();
    let RunState::Completed(blank_v) = blank_state else {
        panic!("blank run did not complete: {blank_state:?}");
    };
    let blank_id = blank_v.as_str().unwrap_or_default().to_string();
    assert!(
        !blank_id.is_empty(),
        "a whitespace-only workflow_id must default to a non-empty value"
    );
    assert_eq!(
        blank_id,
        blank.to_string(),
        "a whitespace-only workflow_id must default to the exec id's string form"
    );
}

// ── Typed workflow failures preserve metadata and stay byte-equivalent to the
//    Postgres path (issue #1069) ─────────────────────────────────────────────────
//
// When a `#[workflow]` returns a typed `WorkflowFailure`, the macro shim encodes it
// into a `harvest_workflow_failure_v1` envelope on the failure string. The Postgres
// path DECODES that envelope. It writes `WorkflowFailed` with `error_type`, `details`
// and the human message. It stores the human message in the execution `error` column.
// This backend once stored the RAW envelope and an all-`None` untyped `WorkflowFailed`.
// That lost the typed metadata and broke the cross-backend byte-identity guarantee
// (AC5).

#[workflow]
async fn typed_failure_workflow(ctx: &WorkflowContext, _n: i64) -> Result<i64, WorkflowFailure> {
    // Read `ctx` so the macro's expansion does not warn on an unused binding.
    let _ = ctx.info();
    Err(
        WorkflowFailure::new("BudgetExceeded", "over the monthly budget")
            .with_details(json!({ "limit": 1000, "spent": 1500 })),
    )
}

#[tokio::test]
async fn typed_workflow_failure_preserves_metadata_and_replays_on_core() {
    let mut rt = SqliteRuntime::open_in_memory().unwrap();
    rt.register_workflow(&typed_failure_workflow_info());
    let exec = rt
        .start_workflow("typed_failure_workflow", json!(0))
        .unwrap();

    // The run fails, and the SURFACED failure is the HUMAN message, not the raw wire
    // envelope.
    let state = rt.run_until_blocked(exec).await.unwrap();
    let RunState::Failed(msg) = state else {
        panic!("expected a Failed terminal state, got {state:?}");
    };
    assert_eq!(
        msg, "over the monthly budget",
        "the surfaced failure must be the decoded human message, not the raw envelope"
    );

    // The stored execution `error` column is the human message, never the raw
    // envelope (mirrors the Postgres `update_workflow_execution_failed(&decoded.message)`).
    match rt.outcome(exec).unwrap() {
        ExecutionOutcome::Failed(e) => {
            assert_eq!(e, "over the monthly budget");
            assert!(
                !e.contains("harvest_workflow_failure_v1"),
                "the error column must not store the raw wire envelope: {e}"
            );
        }
        other => panic!("expected a Failed outcome, got {other:?}"),
    }

    // The stored `WorkflowFailed` event carries the DECODED typed fields, as the
    // Postgres `workflow_failed_typed` does. It is NOT an all-`None` untyped event
    // with the raw envelope as `error`.
    let history = rt.load_history(exec).unwrap();
    let (error, error_type, details, non_retryable) = history
        .iter()
        .find_map(|e| match e {
            WorkflowEvent::WorkflowFailed {
                error,
                error_type,
                details,
                non_retryable,
            } => Some((
                error.clone(),
                error_type.clone(),
                details.clone(),
                *non_retryable,
            )),
            _ => None,
        })
        .expect("a failed run records a WorkflowFailed event");
    assert_eq!(
        error, "over the monthly budget",
        "the WorkflowFailed event's `error` must be the human message"
    );
    assert_eq!(
        error_type.as_deref(),
        Some("BudgetExceeded"),
        "the typed error_type must be preserved (RED pre-fix: None)"
    );
    assert_eq!(
        details,
        Some(json!({ "limit": 1000, "spent": 1500 })),
        "the typed details must be preserved (RED pre-fix: None)"
    );
    assert_eq!(
        non_retryable,
        Some(false),
        "the typed non_retryable flag must be preserved (RED pre-fix: None)"
    );

    // AC5: the typed-failure history replays cleanly on the core engine. The
    // handler re-fails deterministically with `WorkflowFailed`, the replayer's clean
    // terminal for a failing workflow. There is NO non-determinism divergence. The
    // stored typed `WorkflowFailed` event matches a re-run of the handler.
    let report = WorkflowReplayer::new()
        .register_fn(
            "typed_failure_workflow",
            typed_failure_workflow_info().handler,
        )
        .replay_from_events(history)
        .await;
    // Issue #952: a history that ends in `WorkflowFailed` and replays to the same
    // failure is a CLEAN replay (`ReplaySucceeded`). `failure_message()` reads the
    // reproduced error. The property under test: no non-determinism divergence, and
    // the typed failure is reproduced.
    assert!(
        !matches!(report.status, ReplayStatus::NonDeterminismDetected { .. }),
        "a typed-workflow-failure history must replay without drift on the core \
         engine:\n{report}"
    );
    assert!(
        report.failure_message().is_some(),
        "the typed workflow failure must be reproduced:\n{report}"
    );
}

// A legacy untyped `Err(String)` still stores its message unchanged, with all typed
// fields `None`. That is the back-compat path of the decode. It shows that the fix
// does not regress the common untyped failure.
#[workflow]
async fn untyped_failure_workflow(ctx: &WorkflowContext, _n: i64) -> Result<i64, String> {
    let _ = ctx.info();
    Err("plain author error".to_string())
}

#[tokio::test]
async fn untyped_workflow_failure_is_unchanged() {
    let mut rt = SqliteRuntime::open_in_memory().unwrap();
    rt.register_workflow(&untyped_failure_workflow_info());
    let exec = rt
        .start_workflow("untyped_failure_workflow", json!(0))
        .unwrap();

    let state = rt.run_until_blocked(exec).await.unwrap();
    assert!(matches!(state, RunState::Failed(ref m) if m == "plain author error"));

    let history = rt.load_history(exec).unwrap();
    let event = history
        .iter()
        .find(|e| matches!(e, WorkflowEvent::WorkflowFailed { .. }))
        .expect("a failed run records a WorkflowFailed event");
    let WorkflowEvent::WorkflowFailed {
        error,
        error_type,
        details,
        non_retryable,
    } = event
    else {
        unreachable!()
    };
    assert_eq!(error, "plain author error");
    assert_eq!(
        *error_type, None,
        "an untyped failure records no error_type"
    );
    assert_eq!(*details, None);
    assert_eq!(*non_retryable, None);
}

// ── Caught activity panics carry the typed `HandlerPanic` envelope, not a plain ─────
//    string (issue #1069) ───────────────────────────────────────────────────────────
//
// A registered activity that `panic!()`s is contained (as in issue #782). It goes
// through the crate's NORMAL retryable-failure path. The panic was once a PLAIN
// string `"activity panicked: …"`. It skipped the typed envelope of the ordinary
// `Err(String)` path. So the terminal `ActivityFailed` recorded `error_type = "Error"`
// (test `(a)`). A retry policy that marks `HandlerPanic` non-retryable never matched,
// and the panic retried to exhaustion (test `(b)`). The caught panic is now the typed
// `harvest_activity_failure_v1` envelope with `error_type = "HandlerPanic"`. That
// matches the caught-panic path of the Postgres worker byte for byte.

// A workflow that CATCHES the activity failure and completes. The run and its core
// replay both reach a clean terminal `WorkflowCompleted` (`ReplaySucceeded`).
#[workflow]
async fn catches_activity_panic(ctx: &WorkflowContext, _n: i64) -> Result<String, String> {
    match ctx
        .execute_activity_raw("panicky", json!(0), "default")
        .await
    {
        Ok(_) => Ok("unexpected_ok".to_string()),
        Err(e) => Ok(format!("caught: {e}")),
    }
}

// Regression: the terminal `ActivityFailed` recorded `error_type = "Error"` and the
// raw `"activity panicked: …"` string. That lost the `HandlerPanic` class that the
// Postgres worker records, and broke cross-backend byte-identity.
#[tokio::test]
async fn caught_activity_panic_records_handler_panic_error_type_and_replays() {
    let mut rt = SqliteRuntime::open_in_memory().unwrap();
    rt.register_workflow(&catches_activity_panic_info());
    // `max_attempts = 1` → terminal on the first strike; the panic is the exhausting
    // (terminal) failure whose recorded `error_type` is under test.
    rt.register_activity_raw(
        "panicky",
        ActivitySpec::new(
            1,
            |_input: serde_json::Value| -> Result<serde_json::Value, String> {
                panic!("activity boom")
            },
        ),
    );
    let exec = rt
        .start_workflow("catches_activity_panic", json!(0))
        .unwrap();

    let state = rt.run_until_blocked(exec).await.unwrap();
    assert!(
        matches!(state, RunState::Completed(_)),
        "the workflow catches the activity failure and completes, got {state:?}"
    );

    // The terminal `ActivityFailed` carries the DECODED `HandlerPanic` class, not
    // `"Error"`. The raw panic message stays, and no raw envelope leaks into the
    // human message.
    let history = rt.load_history(exec).unwrap();
    let mut failed = history.iter().filter_map(|e| match e {
        WorkflowEvent::ActivityFailed {
            error,
            error_type,
            non_retryable,
            attempt,
            ..
        } => Some((error.clone(), error_type.clone(), *non_retryable, *attempt)),
        _ => None,
    });
    let (error, error_type, non_retryable, attempt) =
        failed.next().expect("one terminal ActivityFailed");
    assert!(failed.next().is_none(), "exactly one ActivityFailed");
    assert_eq!(
        error_type, ERROR_TYPE_HANDLER_PANIC,
        "a caught panic records error_type = HandlerPanic (RED pre-fix: \"Error\")"
    );
    assert_ne!(error_type, "Error");
    assert!(
        error.contains("activity boom"),
        "the raw panic message is preserved in the failure: {error:?}"
    );
    assert!(
        !error.contains("harvest_activity_failure_v1"),
        "the human message must not leak the raw wire envelope: {error:?}"
    );
    assert!(!non_retryable, "a caught panic is a retryable class");
    assert_eq!(
        attempt, 1,
        "terminal on the first strike (max_attempts = 1)"
    );

    // AC5: the history replays cleanly (no non-determinism drift) — the catching
    // workflow re-runs to a clean terminal `WorkflowCompleted` (`ReplaySucceeded`).
    let report = WorkflowReplayer::new()
        .register_fn(
            "catches_activity_panic",
            catches_activity_panic_info().handler,
        )
        .replay_from_events(history)
        .await;
    assert!(
        matches!(report.status, ReplayStatus::ReplaySucceeded),
        "a caught-panic history must replay to ReplaySucceeded on the core engine:\n{report}"
    );
}

// A retry policy that marks the engine-reserved `HandlerPanic` class non-retryable.
fn handler_panic_non_retryable_policy() -> RetryPolicy {
    RetryPolicy {
        non_retryable_errors: vec![ERROR_TYPE_HANDLER_PANIC.to_string()],
        ..RetryPolicy::exponential(3, Duration::from_millis(1))
    }
}

// The typed `execute_activity(&info, ...)` command carries the per-call retry policy
// (`retry_policy_override`). The task row persists it for the failure classifier.
#[activity(retry = handler_panic_non_retryable_policy())]
async fn panicky_typed(_ctx: &ActivityContext, n: i64) -> Result<i64, String> {
    Ok(n)
}

#[workflow]
async fn calls_panicky_typed(ctx: &WorkflowContext, n: i64) -> Result<i64, String> {
    let out: i64 = ctx
        .execute_activity(&panicky_typed_info(), n)
        .await
        .map_err(|e| e.to_string())?;
    Ok(out)
}

// Regression: a caught panic was a plain string with no typed `error_type`. So
// `non_retryable_errors = ["HandlerPanic"]` never matched. It compares against
// `error_type` OR the raw string. The panic retried to `max_attempts` (3 body runs),
// and the terminal event recorded `error_type = "Error"`. Now the envelope carries
// `error_type = "HandlerPanic"`, the policy matches, and ONE attempt fails terminally.
#[tokio::test]
async fn caught_activity_panic_honors_handler_panic_non_retryable_policy() {
    let mut rt = SqliteRuntime::open_in_memory().unwrap();
    let calls = Arc::new(AtomicUsize::new(0));
    let body_calls = calls.clone();

    rt.register_workflow(&calls_panicky_typed_info());
    // The registered spec allows 3 attempts. Only the policy's non-retryable
    // classification stops the retries. Without a typed error_type, the body ran
    // 3 times.
    rt.register_activity_raw(
        "panicky_typed",
        ActivitySpec::new(3, move |_input: serde_json::Value| {
            body_calls.fetch_add(1, Ordering::SeqCst);
            panic!("activity boom");
        }),
    );

    let exec = rt.start_workflow("calls_panicky_typed", json!(1)).unwrap();
    let state = rt.run_until_blocked(exec).await.unwrap();

    assert!(
        matches!(state, RunState::Failed(_)),
        "the non-retryable panic fails the run terminally, got {state:?}"
    );
    assert_eq!(
        calls.load(Ordering::SeqCst),
        1,
        "a HandlerPanic marked non-retryable must run the body exactly ONCE \
         (RED pre-fix: retried to max_attempts = 3)"
    );

    let history = rt.load_history(exec).unwrap();
    let (error_type, attempt) = history
        .iter()
        .find_map(|e| match e {
            WorkflowEvent::ActivityFailed {
                error_type,
                attempt,
                ..
            } => Some((error_type.clone(), *attempt)),
            _ => None,
        })
        .expect("one terminal ActivityFailed");
    assert_eq!(
        error_type, ERROR_TYPE_HANDLER_PANIC,
        "the terminal event records the HandlerPanic class (RED pre-fix: \"Error\")"
    );
    assert_eq!(attempt, 1, "terminal after the first attempt (not retried)");
}

// ── Each dispatched attempt appends one `ActivityStarted`, as on Postgres ────

/// An activity fails twice, then succeeds on its third attempt. Each attempt
/// appends one `ActivityStarted` with the activity id and the worker id of the
/// runtime, before the terminal event. Postgres writes the same rows, and the
/// usage read counts them. The history still replays on the core.
#[tokio::test]
async fn each_activity_attempt_appends_activity_started() {
    let mut rt = SqliteRuntime::open_in_memory().unwrap();
    let calls = Arc::new(AtomicUsize::new(0));
    let body_calls = calls.clone();
    rt.register_workflow(&single_activity_info());
    rt.register_activity_raw(
        "work",
        ActivitySpec::new(3, move |input: serde_json::Value| {
            if body_calls.fetch_add(1, Ordering::SeqCst) < 2 {
                Err("transient".to_string())
            } else {
                Ok(input)
            }
        }),
    );
    let exec = rt.start_workflow("single_activity", json!(3)).unwrap();
    let mut at = jiff::Timestamp::now();
    let mut state = rt.run_until_blocked_as_of(exec, at).await.unwrap();
    for _ in 0..10 {
        if !matches!(state, RunState::WaitingTimer) {
            break;
        }
        at += jiff::SignedDuration::from_mins(5);
        state = rt.run_until_blocked_as_of(exec, at).await.unwrap();
    }
    assert!(
        matches!(state, RunState::Completed(ref v) if v.as_i64() == Some(6)),
        "{state:?}"
    );
    assert_eq!(calls.load(Ordering::SeqCst), 3, "three attempts ran");

    let history = rt.load_history(exec).unwrap();
    let scheduled = history
        .iter()
        .find_map(|e| match e {
            WorkflowEvent::ActivityScheduled { activity_id, .. } => Some(*activity_id),
            _ => None,
        })
        .expect("one ActivityScheduled");
    let starts: Vec<(usize, ActivityExecId, String)> = history
        .iter()
        .enumerate()
        .filter_map(|(index, e)| match e {
            WorkflowEvent::ActivityStarted {
                activity_id,
                worker_id,
            } => Some((index, *activity_id, worker_id.to_string())),
            _ => None,
        })
        .collect();
    assert_eq!(starts.len(), 3, "one start for each attempt: {history:?}");
    for (_, activity_id, worker_id) in &starts {
        assert_eq!(*activity_id, scheduled, "{history:?}");
        assert_eq!(worker_id, rt.worker_id(), "{history:?}");
    }
    let completed = history
        .iter()
        .position(|e| matches!(e, WorkflowEvent::ActivityCompleted { .. }))
        .expect("one ActivityCompleted");
    assert!(
        starts.iter().all(|(index, _, _)| *index < completed),
        "each start comes before the terminal event: {history:?}"
    );

    let report = WorkflowReplayer::new()
        .register_fn("single_activity", single_activity_info().handler)
        .replay_from_events(history)
        .await;
    assert!(
        matches!(report.status, ReplayStatus::ReplaySucceeded),
        "a history with one start for each attempt replays on the core:\n{report}"
    );
}
