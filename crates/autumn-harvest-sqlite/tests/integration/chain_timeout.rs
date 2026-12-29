//! The chain lifetime cap and the fleet run ceilings on the `SQLite` backend.
//!
//! A start stores `chain_execution_timeout_ms` and the absolute
//! `chain_deadline_at`. A retry and each continue-as-new carry both values
//! verbatim. A reset and a fork start a new origin with no ceiling. A rerun
//! applies the ceilings again. An awaited child gets its declared cap, capped
//! by the ceiling. A detached child gets no execution timeout and no chain
//! cap. The Postgres suite is `chain_timeout_tests.rs` in the core crate. Each
//! history here replays on the core `WorkflowReplayer`.

// The `#[workflow]` macro references its input param through expansion.
#![allow(clippy::used_underscore_binding)]
// A `#[workflow]` must be `async`, even with no `.await`.
#![allow(clippy::unused_async)]

use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicI64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use autumn_harvest::WorkflowInfo;
use autumn_harvest::fork_plan::WorkflowForkRequest;
use autumn_harvest::policy::{JitterPolicy, RetryPolicy, Schedule, WorkflowSchedule};
use autumn_harvest::prelude::*;
use autumn_harvest::reset_plan::{ResetSignalReapplyPolicy, WorkflowResetRequest};
use autumn_harvest::telemetry::{MetricsRecorder, WorkflowStatus};
use autumn_harvest::testing::{ReplayStatus, WorkflowReplayer};
use autumn_harvest::{HarvestError, ParentClosePolicy, TimeoutType, WorkflowIdReusePolicy};
use autumn_harvest_sqlite::{
    RunCeilings, RunState, SignalWithStart, SqliteError, SqliteRerunRequest, SqliteRuntime,
};
use jiff::Timestamp;
use serde_json::{Value, json};

/// 2026-01-01T00:00:00Z in epoch milliseconds.
const T0: i64 = 1_767_225_600_000;
const MINUTE: i64 = 60_000;
const HOUR: i64 = 60 * MINUTE;
const DAY: i64 = 24 * HOUR;

// ── Workflows ───────────────────────────────────────────────────────────────

/// Waits for `go` under a seven-day chain cap.
#[workflow(chain_execution_timeout = "7d")]
async fn chained(ctx: &WorkflowContext, n: i64) -> Result<i64, String> {
    ctx.wait_for_signal("go").await.map_err(|e| e.to_string())?;
    Ok(n)
}

/// Waits for `go` with no timeout and no chain cap.
#[workflow]
async fn plain(ctx: &WorkflowContext, n: i64) -> Result<i64, String> {
    ctx.wait_for_signal("go").await.map_err(|e| e.to_string())?;
    Ok(n)
}

/// Waits for `go` under a thirty-day chain cap.
#[workflow(chain_execution_timeout = "30d")]
async fn long_chain(ctx: &WorkflowContext, n: i64) -> Result<i64, String> {
    ctx.wait_for_signal("go").await.map_err(|e| e.to_string())?;
    Ok(n)
}

/// Waits for `go` with a run timeout, a chain cap and an SLA.
#[workflow(execution_timeout = "2h", chain_execution_timeout = "7d", sla = "3h")]
async fn timed(ctx: &WorkflowContext, n: i64) -> Result<i64, String> {
    ctx.wait_for_signal("go").await.map_err(|e| e.to_string())?;
    Ok(n)
}

/// Waits for `go`, then continues as new until `hops` reaches zero.
#[workflow(chain_execution_timeout = "7d")]
async fn chain_looper(ctx: &WorkflowContext, hops: i64) -> Result<i64, String> {
    ctx.wait_for_signal("go").await.map_err(|e| e.to_string())?;
    if hops > 0 {
        ctx.continue_as_new(json!(hops - 1))
            .await
            .map_err(|e| e.to_string())?;
    }
    Ok(hops)
}

/// Waits for `go`, then continues as `other_type`.
#[workflow(chain_execution_timeout = "7d")]
async fn into_other(ctx: &WorkflowContext, _n: i64) -> Result<(), String> {
    ctx.wait_for_signal("go").await.map_err(|e| e.to_string())?;
    ctx.continue_as_new_as_type("other_type", json!(0))
        .await
        .map_err(|e| e.to_string())
}

/// The target type of `into_other`, with its own run timeout and chain cap.
#[workflow(execution_timeout = "1h", chain_execution_timeout = "1d")]
async fn other_type(ctx: &WorkflowContext, n: i64) -> Result<i64, String> {
    ctx.wait_for_signal("go").await.map_err(|e| e.to_string())?;
    Ok(n)
}

/// Fails at once. Its workflow retry waits one minute.
#[workflow(chain_execution_timeout = "7d", retry = RetryPolicy {
    max_attempts: 2,
    initial_interval: Duration::from_secs(60),
    backoff_coefficient: 1.0,
    max_interval: Duration::from_secs(60),
    non_retryable_errors: Vec::new(),
    jitter: JitterPolicy::None,
})]
async fn chain_flaky(_ctx: &WorkflowContext, _n: i64) -> Result<(), String> {
    Err("boom".to_owned())
}

/// Waits for `go`, then fails. Its workflow retry waits one minute.
#[workflow(chain_execution_timeout = "7d", retry = RetryPolicy {
    max_attempts: 2,
    initial_interval: Duration::from_secs(60),
    backoff_coefficient: 1.0,
    max_interval: Duration::from_secs(60),
    non_retryable_errors: Vec::new(),
    jitter: JitterPolicy::None,
})]
async fn flaky_waiter(ctx: &WorkflowContext, _n: i64) -> Result<(), String> {
    ctx.wait_for_signal("go").await.map_err(|e| e.to_string())?;
    Err("boom".to_owned())
}

/// Awaits a child of the type that its input names.
#[workflow]
async fn awaits_child(ctx: &WorkflowContext, child: String) -> Result<Value, String> {
    ctx.spawn_child_workflow_raw(&child, json!(0))
        .await
        .map_err(|e| e.to_string())
}

/// Waits for `go`, then continues as new until `hops` reaches zero. Each
/// hop takes a new one-day run timeout, but the one-day chain cap stays.
#[workflow(execution_timeout = "1d", chain_execution_timeout = "1d")]
async fn capped_looper(ctx: &WorkflowContext, hops: i64) -> Result<i64, String> {
    ctx.wait_for_signal("go").await.map_err(|e| e.to_string())?;
    if hops > 0 {
        ctx.continue_as_new(json!(hops - 1))
            .await
            .map_err(|e| e.to_string())?;
    }
    Ok(hops)
}

/// Spawns a detached `timed` child, then waits for `go`.
#[workflow]
async fn spawns_detached(ctx: &WorkflowContext, _n: i64) -> Result<Value, String> {
    ctx.spawn_child_workflow_detached_raw("timed", json!(0), ParentClosePolicy::Abandon)
        .map_err(|e| e.to_string())?;
    ctx.wait_for_signal("go").await.map_err(|e| e.to_string())
}

fn infos() -> Vec<WorkflowInfo> {
    vec![
        chained_info(),
        plain_info(),
        long_chain_info(),
        timed_info(),
        chain_looper_info(),
        into_other_info(),
        other_type_info(),
        chain_flaky_info(),
        awaits_child_info(),
        spawns_detached_info(),
        capped_looper_info(),
        flaky_waiter_info(),
    ]
}

// ── Fixture ─────────────────────────────────────────────────────────────────

/// A runtime on a file, with its clock in epoch milliseconds.
struct Fixture {
    _dir: tempfile::TempDir,
    path: PathBuf,
    clock: Arc<AtomicI64>,
    rt: SqliteRuntime,
}

impl Fixture {
    /// A fixture whose clock reads `T0`, with no ceiling.
    fn new() -> Self {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("h.db");
        let mut rt = SqliteRuntime::open(&path).unwrap();
        for info in infos() {
            rt.register_workflow(&info);
        }
        let clock = Arc::new(AtomicI64::new(T0));
        let read = clock.clone();
        rt.set_clock(move || Timestamp::from_millisecond(read.load(Ordering::SeqCst)).unwrap());
        Self {
            _dir: dir,
            path,
            clock,
            rt,
        }
    }

    /// A fixture whose runtime has `ceilings`.
    fn with_ceilings(ceilings: RunCeilings) -> Self {
        let mut fixture = Self::new();
        fixture.rt.set_run_ceilings(ceilings);
        fixture
    }

    fn set_ms(&self, ms: i64) {
        self.clock.store(ms, Ordering::SeqCst);
    }

    fn chain(&self, exec: ExecutionId) -> Chain {
        chain_of(&self.path, exec)
    }

    fn column(&self, exec: ExecutionId, name: &str) -> Option<i64> {
        raw(&self.path)
            .query_row(
                &format!("SELECT {name} FROM harvest_executions WHERE exec_id = ?1"),
                rusqlite::params![exec.to_string()],
                |r| r.get(0),
            )
            .unwrap()
    }

    /// The run whose `column` names `exec`, such as a retry or a child.
    fn linked(&self, column: &str, exec: ExecutionId) -> ExecutionId {
        let id: String = raw(&self.path)
            .query_row(
                &format!("SELECT exec_id FROM harvest_executions WHERE {column} = ?1"),
                rusqlite::params![exec.to_string()],
                |r| r.get(0),
            )
            .unwrap();
        id.parse().unwrap()
    }

    /// Start `name` and drive it until it blocks.
    async fn start_blocked(&mut self, name: &str, input: Value) -> ExecutionId {
        let exec = self.rt.start_workflow(name, input).unwrap();
        let state = self.rt.run_until_blocked(exec).await.unwrap();
        assert!(
            matches!(
                state,
                RunState::WaitingSignal(_) | RunState::WaitingWorkflow(_)
            ),
            "{state:?}"
        );
        exec
    }

    /// Send `go` to `exec` and drive it to its end.
    async fn finish(&mut self, exec: ExecutionId) -> RunState {
        self.rt.send_signal(exec, "go", json!(null)).unwrap();
        self.rt.run_until_blocked(exec).await.unwrap()
    }
}

/// The stored chain columns of one run.
#[derive(Debug, PartialEq, Eq)]
struct Chain {
    timeout_ms: Option<i64>,
    deadline_at: Option<i64>,
}

fn raw(path: &Path) -> rusqlite::Connection {
    rusqlite::Connection::open(path).unwrap()
}

fn chain_of(path: &Path, exec: ExecutionId) -> Chain {
    raw(path)
        .query_row(
            "SELECT chain_execution_timeout_ms, chain_deadline_at \
             FROM harvest_executions WHERE exec_id = ?1",
            rusqlite::params![exec.to_string()],
            |r| {
                Ok(Chain {
                    timeout_ms: r.get(0)?,
                    deadline_at: r.get(1)?,
                })
            },
        )
        .unwrap()
}

async fn assert_replays(info: &WorkflowInfo, history: Vec<WorkflowEvent>) {
    let report = WorkflowReplayer::new()
        .register_fn(info.name, info.handler)
        .replay_from_events(history)
        .await;
    assert!(
        matches!(report.status, ReplayStatus::ReplaySucceeded),
        "the history must replay on the core engine:\n{report}"
    );
}

fn chain_ceiling(ms: i64) -> RunCeilings {
    RunCeilings {
        max_workflow_chain_timeout: Some(Duration::from_millis(ms.unsigned_abs())),
        ..RunCeilings::default()
    }
}

// ── Start ───────────────────────────────────────────────────────────────────

/// A start anchors the chain deadline at its own start.
#[tokio::test]
async fn origin_start_anchors_chain_deadline() {
    let mut f = Fixture::new();
    let exec = f.start_blocked("chained", json!(1)).await;
    assert_eq!(
        f.chain(exec),
        Chain {
            timeout_ms: Some(7 * DAY),
            deadline_at: Some(T0 + 7 * DAY),
        }
    );
    f.set_ms(T0 + HOUR);
    assert!(matches!(f.finish(exec).await, RunState::Completed(_)));
    assert_replays(&chained_info(), f.rt.load_history(exec).unwrap()).await;
}

/// A type with no chain cap takes the fleet chain ceiling as its cap.
#[tokio::test]
async fn ceiling_acts_as_fleet_wide_default() {
    let mut f = Fixture::with_ceilings(chain_ceiling(3 * DAY));
    let exec = f.start_blocked("plain", json!(1)).await;
    assert_eq!(
        f.chain(exec),
        Chain {
            timeout_ms: Some(3 * DAY),
            deadline_at: Some(T0 + 3 * DAY),
        }
    );
    f.finish(exec).await;
    assert_replays(&plain_info(), f.rt.load_history(exec).unwrap()).await;
}

/// The fleet chain ceiling caps a larger declared chain cap.
#[tokio::test]
async fn ceiling_caps_a_larger_workflow_declared_chain_timeout() {
    let mut f = Fixture::with_ceilings(chain_ceiling(7 * DAY));
    let exec = f.start_blocked("long_chain", json!(1)).await;
    assert_eq!(
        f.chain(exec),
        Chain {
            timeout_ms: Some(7 * DAY),
            deadline_at: Some(T0 + 7 * DAY),
        }
    );
    f.finish(exec).await;
    assert_replays(&long_chain_info(), f.rt.load_history(exec).unwrap()).await;
}

/// With no cap and no ceiling, a run has no chain deadline.
#[tokio::test]
async fn no_cap_and_no_ceiling_stores_no_chain_deadline() {
    let mut f = Fixture::new();
    let exec = f.start_blocked("plain", json!(1)).await;
    assert_eq!(
        f.chain(exec),
        Chain {
            timeout_ms: None,
            deadline_at: None,
        }
    );
    f.finish(exec).await;
    assert_replays(&plain_info(), f.rt.load_history(exec).unwrap()).await;
}

/// A chain deadline past the range of a Postgres timestamp is no deadline,
/// as on Postgres. One past the jiff range but inside it saturates.
#[tokio::test]
async fn an_unrepresentable_chain_deadline_is_stored_as_null() {
    let past_chrono = Duration::from_hours(2_500_000_000);
    let mut f = Fixture::with_ceilings(RunCeilings {
        max_workflow_chain_timeout: Some(past_chrono),
        ..RunCeilings::default()
    });
    let exec = f.start_blocked("plain", json!(1)).await;
    assert_eq!(
        f.chain(exec),
        Chain {
            timeout_ms: Some(9_000_000_000_000_000),
            deadline_at: None,
        }
    );
    let twenty_thousand_years = Duration::from_hours(175_320_000);
    f.rt.set_run_ceilings(RunCeilings {
        max_workflow_chain_timeout: Some(twenty_thousand_years),
        ..RunCeilings::default()
    });
    let saturated = f.start_blocked("plain", json!(2)).await;
    assert_eq!(
        f.chain(saturated).deadline_at,
        Some(Timestamp::MAX.as_millisecond())
    );
    for run in [exec, saturated] {
        f.finish(run).await;
        assert_replays(&plain_info(), f.rt.load_history(run).unwrap()).await;
    }
}

/// The execution ceiling caps a declared run timeout, and the SLA clamps to
/// the capped timeout. It is never a default.
#[tokio::test]
async fn the_execution_ceiling_caps_a_start() {
    let mut f = Fixture::with_ceilings(RunCeilings {
        max_workflow_execution_timeout: Some(Duration::from_hours(1)),
        ..RunCeilings::default()
    });
    let exec = f.start_blocked("timed", json!(1)).await;
    assert_eq!(f.column(exec, "execution_timeout_ms"), Some(HOUR));
    assert_eq!(f.column(exec, "deadline_at"), Some(T0 + HOUR));
    assert_eq!(f.column(exec, "sla_ms"), Some(HOUR));
    let open = f.start_blocked("plain", json!(1)).await;
    assert_eq!(f.column(open, "execution_timeout_ms"), None);
    assert_eq!(f.column(open, "deadline_at"), None);
    for (run, info) in [(exec, timed_info()), (open, plain_info())] {
        f.finish(run).await;
        assert_replays(&info, f.rt.load_history(run).unwrap()).await;
    }
}

/// A signal-with-start applies the fleet chain ceiling.
#[tokio::test]
async fn signal_with_start_applies_fleet_wide_chain_ceiling() {
    let mut f = Fixture::with_ceilings(chain_ceiling(3 * DAY));
    let outcome =
        f.rt.signal_with_start(SignalWithStart {
            workflow_name: "plain",
            workflow_id: "sws-chain",
            input: json!(0),
            reuse_policy: WorkflowIdReusePolicy::AllowDuplicate,
            signal_name: "go",
            signal_payload: json!({ "v": 1 }),
            idempotency_key: None,
            tenant: None,
            queue: None,
            load_shed: false,
        })
        .unwrap();
    assert!(outcome.started_fresh);
    assert_eq!(
        f.chain(outcome.exec_id),
        Chain {
            timeout_ms: Some(3 * DAY),
            deadline_at: Some(T0 + 3 * DAY),
        }
    );
    let state = f.rt.run_until_blocked(outcome.exec_id).await.unwrap();
    assert!(matches!(state, RunState::Completed(_)), "{state:?}");
    assert_replays(&plain_info(), f.rt.load_history(outcome.exec_id).unwrap()).await;
}

/// A schedule fire applies the fleet chain ceiling.
#[tokio::test]
async fn scheduler_tick_applies_fleet_wide_chain_ceiling() {
    let mut f = Fixture::with_ceilings(chain_ceiling(3 * DAY));
    let schedule = WorkflowSchedule::new("plain", Schedule::Interval(Duration::from_secs(60)))
        .with_input(json!(0));
    f.rt.upsert_schedule(&schedule).unwrap();
    f.set_ms(T0 + MINUTE);
    f.rt.poll_once().await.unwrap();
    let fired: String = raw(&f.path)
        .query_row(
            "SELECT exec_id FROM harvest_executions WHERE workflow_name = 'plain'",
            [],
            |r| r.get(0),
        )
        .unwrap();
    let fired: ExecutionId = fired.parse().unwrap();
    assert_eq!(
        f.chain(fired),
        Chain {
            timeout_ms: Some(3 * DAY),
            deadline_at: Some(T0 + MINUTE + 3 * DAY),
        }
    );
    f.finish(fired).await;
    assert_replays(&plain_info(), f.rt.load_history(fired).unwrap()).await;
}

// ── Successors ──────────────────────────────────────────────────────────────

/// A workflow retry is the same logical run. It keeps the chain deadline of
/// the failed run verbatim, and it does not count it from its own start.
#[tokio::test]
async fn inherited_chain_deadline_is_used_verbatim() {
    let mut f = Fixture::new();
    let exec = f.rt.start_workflow("chain_flaky", json!(0)).unwrap();
    f.rt.poll_once().await.unwrap();
    let retry = f.linked("retry_of_exec_id", exec);
    assert_eq!(
        f.chain(retry),
        Chain {
            timeout_ms: Some(7 * DAY),
            deadline_at: Some(T0 + 7 * DAY),
        }
    );
    f.set_ms(T0 + 2 * MINUTE);
    f.rt.run_until_idle().await.unwrap();
    assert_eq!(f.chain(retry).deadline_at, Some(T0 + 7 * DAY));
    let info = chain_flaky_info();
    assert_replays(&info, f.rt.load_history(exec).unwrap()).await;
    assert_replays(&info, f.rt.load_history(retry).unwrap()).await;
}

/// A continue-as-new successor carries both chain columns verbatim.
#[tokio::test]
async fn continue_as_new_carries_chain_deadline_verbatim() {
    let mut f = Fixture::new();
    let exec = f.start_blocked("chain_looper", json!(1)).await;
    f.set_ms(T0 + HOUR);
    let RunState::ContinuedAsNew(successor) = f.finish(exec).await else {
        panic!("the run continues as new");
    };
    assert_eq!(f.chain(successor), f.chain(exec));
    assert_eq!(f.chain(successor).deadline_at, Some(T0 + 7 * DAY));
    let info = chain_looper_info();
    assert_replays(&info, f.rt.load_history(exec).unwrap()).await;
    f.rt.run_until_blocked(successor).await.unwrap();
    f.finish(successor).await;
    assert_replays(&info, f.rt.load_history(successor).unwrap()).await;
}

/// Three continue-as-new hops keep the deadline of the first run.
#[tokio::test]
async fn three_hop_continue_as_new_carries_chain_deadline_verbatim() {
    let mut f = Fixture::new();
    let info = chain_looper_info();
    let mut run = f.start_blocked("chain_looper", json!(3)).await;
    for hop in 1..=3 {
        f.set_ms(T0 + hop * HOUR);
        let RunState::ContinuedAsNew(successor) = f.finish(run).await else {
            panic!("hop {hop} continues as new");
        };
        assert_replays(&info, f.rt.load_history(run).unwrap()).await;
        let state = f.rt.run_until_blocked(successor).await.unwrap();
        assert!(matches!(state, RunState::WaitingSignal(_)), "{state:?}");
        assert_eq!(
            f.chain(successor),
            Chain {
                timeout_ms: Some(7 * DAY),
                deadline_at: Some(T0 + 7 * DAY),
            },
            "hop {hop}"
        );
        run = successor;
    }
    assert!(matches!(f.finish(run).await, RunState::Completed(_)));
    assert_replays(&info, f.rt.load_history(run).unwrap()).await;
}

/// A cross-type successor keeps the chain columns of its chain, not the
/// chain cap of its new type. Its run timeout comes from its new type.
#[tokio::test]
async fn cross_type_continue_as_new_carries_the_chain_verbatim() {
    let mut f = Fixture::new();
    let exec = f.start_blocked("into_other", json!(0)).await;
    f.set_ms(T0 + MINUTE);
    let RunState::ContinuedAsNew(successor) = f.finish(exec).await else {
        panic!("the run continues as new");
    };
    assert_eq!(
        f.chain(successor),
        Chain {
            timeout_ms: Some(7 * DAY),
            deadline_at: Some(T0 + 7 * DAY),
        }
    );
    assert_eq!(f.column(successor, "execution_timeout_ms"), Some(HOUR));
    assert_eq!(f.column(successor, "deadline_at"), Some(T0 + MINUTE + HOUR));
    assert_replays(&into_other_info(), f.rt.load_history(exec).unwrap()).await;
    f.rt.run_until_blocked(successor).await.unwrap();
    f.finish(successor).await;
    assert_replays(&other_type_info(), f.rt.load_history(successor).unwrap()).await;
}

// ── Pause, reset, fork and rerun ────────────────────────────────────────────

/// A resume moves the run deadline by the pause span. The chain deadline is
/// absolute, so it stays.
#[tokio::test]
async fn pause_resume_shifts_run_deadline_but_not_chain_deadline() {
    let mut f = Fixture::new();
    let exec = f.start_blocked("timed", json!(0)).await;
    f.set_ms(T0 + HOUR);
    f.rt.pause_workflow(exec, Some("hold"), "oncall").unwrap();
    f.set_ms(T0 + HOUR + 30 * MINUTE);
    f.rt.resume_workflow(exec, "oncall").unwrap();
    assert_eq!(
        f.column(exec, "deadline_at"),
        Some(T0 + 2 * HOUR + 30 * MINUTE)
    );
    assert_eq!(
        f.chain(exec),
        Chain {
            timeout_ms: Some(7 * DAY),
            deadline_at: Some(T0 + 7 * DAY),
        }
    );
    f.finish(exec).await;
    assert_replays(&timed_info(), f.rt.load_history(exec).unwrap()).await;
}

/// A reset starts a new chain origin. The chain deadline counts from the
/// reset, with the cap of the source and no ceiling.
#[tokio::test]
async fn reset_re_anchors_chain_deadline_to_the_fork_start() {
    let mut f = Fixture::new();
    let exec = f.start_blocked("chained", json!(0)).await;
    f.rt.set_run_ceilings(chain_ceiling(DAY));
    f.set_ms(T0 + 3 * HOUR);
    let request = WorkflowResetRequest {
        reset_to_event_id: Some(0),
        reset_point: None,
        reason: "operator reset".to_owned(),
        operator_id: "oncall".to_owned(),
        signal_reapply: ResetSignalReapplyPolicy::Drop,
        allow_terminal_source: false,
    };
    let new_exec = f.rt.reset(exec, request).unwrap().new_exec_id;
    assert_eq!(
        f.chain(new_exec),
        Chain {
            timeout_ms: Some(7 * DAY),
            deadline_at: Some(T0 + 3 * HOUR + 7 * DAY),
        }
    );
    f.rt.run_until_blocked(new_exec).await.unwrap();
    f.finish(new_exec).await;
    assert_replays(&chained_info(), f.rt.load_history(new_exec).unwrap()).await;
}

/// A fork starts a new chain origin from its own start, with no ceiling.
#[tokio::test]
async fn a_fork_re_anchors_the_chain_with_no_ceiling() {
    let mut f = Fixture::new();
    let source = f.start_blocked("chained", json!(0)).await;
    f.finish(source).await;
    f.rt.set_run_ceilings(chain_ceiling(DAY));
    f.set_ms(T0 + 3 * HOUR);
    let request = WorkflowForkRequest {
        reason: "what-if".to_owned(),
        operator_id: "oncall".to_owned(),
        ..WorkflowForkRequest::default()
    };
    let forked = f.rt.fork(source, request).unwrap().new_exec_id;
    assert_eq!(
        f.chain(forked),
        Chain {
            timeout_ms: Some(7 * DAY),
            deadline_at: Some(T0 + 3 * HOUR + 7 * DAY),
        }
    );
    f.rt.run_until_blocked(forked).await.unwrap();
    f.finish(forked).await;
    assert_replays(&chained_info(), f.rt.load_history(forked).unwrap()).await;
}

/// A rerun is a fresh origin that applies the ceilings again. The chain
/// ceiling caps the cap of the source, and it is the default of a source
/// with none. The execution ceiling caps the run timeout of the source.
#[tokio::test]
async fn a_rerun_applies_the_ceilings_again() {
    let mut f = Fixture::new();
    let capped = f.start_blocked("timed", json!(0)).await;
    f.finish(capped).await;
    let open = f.start_blocked("plain", json!(0)).await;
    f.finish(open).await;
    f.rt.set_run_ceilings(RunCeilings {
        max_workflow_execution_timeout: Some(Duration::from_hours(1)),
        max_workflow_chain_timeout: Some(Duration::from_hours(24)),
        ..RunCeilings::default()
    });
    f.set_ms(T0 + 3 * HOUR);
    let rerun =
        f.rt.rerun(capped, SqliteRerunRequest::default())
            .unwrap()
            .exec_id;
    assert_eq!(
        f.chain(rerun),
        Chain {
            timeout_ms: Some(DAY),
            deadline_at: Some(T0 + 3 * HOUR + DAY),
        }
    );
    assert_eq!(f.column(rerun, "execution_timeout_ms"), Some(HOUR));
    assert_eq!(f.column(rerun, "deadline_at"), Some(T0 + 4 * HOUR));
    let defaulted =
        f.rt.rerun(open, SqliteRerunRequest::default())
            .unwrap()
            .exec_id;
    assert_eq!(
        f.chain(defaulted),
        Chain {
            timeout_ms: Some(DAY),
            deadline_at: Some(T0 + 3 * HOUR + DAY),
        }
    );
    for (run, info) in [(rerun, timed_info()), (defaulted, plain_info())] {
        f.rt.run_until_blocked(run).await.unwrap();
        f.finish(run).await;
        assert_replays(&info, f.rt.load_history(run).unwrap()).await;
    }
}

// ── Children ────────────────────────────────────────────────────────────────

/// The fleet chain ceiling caps the declared chain cap of an awaited child.
/// A child type with no cap stays uncapped: the ceiling is no default here.
#[tokio::test]
async fn the_fleet_chain_ceiling_caps_a_child_but_is_no_default() {
    let mut f = Fixture::with_ceilings(chain_ceiling(2 * HOUR));
    let capped_parent = f.start_blocked("awaits_child", json!("long_chain")).await;
    let open_parent = f.start_blocked("awaits_child", json!("plain")).await;
    f.rt.run_until_idle().await.unwrap();
    let capped = f.linked("parent_exec_id", capped_parent);
    let open = f.linked("parent_exec_id", open_parent);
    assert_eq!(
        f.chain(capped),
        Chain {
            timeout_ms: Some(2 * HOUR),
            deadline_at: Some(T0 + 2 * HOUR),
        }
    );
    assert_eq!(
        f.chain(open),
        Chain {
            timeout_ms: None,
            deadline_at: None,
        }
    );
    for child in [capped, open] {
        f.rt.send_signal(child, "go", json!(null)).unwrap();
    }
    f.rt.run_until_idle().await.unwrap();
    for (run, info) in [
        (capped_parent, awaits_child_info()),
        (open_parent, awaits_child_info()),
        (capped, long_chain_info()),
        (open, plain_info()),
    ] {
        assert_replays(&info, f.rt.load_history(run).unwrap()).await;
    }
}

/// An awaited child keeps the run timeout of its type. The execution ceiling
/// caps only a start, as on the Postgres child path.
#[tokio::test]
async fn an_awaited_child_keeps_the_run_timeout_of_its_type() {
    let mut f = Fixture::with_ceilings(RunCeilings {
        max_workflow_execution_timeout: Some(Duration::from_mins(30)),
        ..RunCeilings::default()
    });
    let parent = f.start_blocked("awaits_child", json!("timed")).await;
    f.rt.run_until_idle().await.unwrap();
    let child = f.linked("parent_exec_id", parent);
    assert_eq!(f.column(child, "execution_timeout_ms"), Some(2 * HOUR));
    assert_eq!(f.column(child, "deadline_at"), Some(T0 + 2 * HOUR));
    assert_eq!(
        f.chain(child),
        Chain {
            timeout_ms: Some(7 * DAY),
            deadline_at: Some(T0 + 7 * DAY),
        }
    );
    f.rt.send_signal(child, "go", json!(null)).unwrap();
    f.rt.run_until_idle().await.unwrap();
    for (run, info) in [(parent, awaits_child_info()), (child, timed_info())] {
        assert_replays(&info, f.rt.load_history(run).unwrap()).await;
    }
}

/// A detached child gets no run timeout and no chain cap, whatever its type
/// declares, as on Postgres. Its SLA stays, with no timeout to clamp it.
#[tokio::test]
async fn a_detached_child_gets_no_run_timeout_and_no_chain_cap() {
    let mut f = Fixture::with_ceilings(chain_ceiling(DAY));
    let parent = f.start_blocked("spawns_detached", json!(0)).await;
    f.rt.run_until_idle().await.unwrap();
    let child = f.linked("parent_exec_id", parent);
    assert_eq!(f.column(child, "execution_timeout_ms"), None);
    assert_eq!(f.column(child, "deadline_at"), None);
    assert_eq!(
        f.chain(child),
        Chain {
            timeout_ms: None,
            deadline_at: None,
        }
    );
    assert_eq!(f.column(child, "sla_ms"), Some(3 * HOUR));
    f.rt.send_signal(child, "go", json!(null)).unwrap();
    f.finish(parent).await;
    f.rt.run_until_idle().await.unwrap();
    for (run, info) in [(parent, spawns_detached_info()), (child, timed_info())] {
        assert_replays(&info, f.rt.load_history(run).unwrap()).await;
    }
}

// ── Enforcement ─────────────────────────────────────────────────────────────

/// Records the two timeout counters and the terminal counter.
#[derive(Default)]
struct TimeoutSpy {
    chain: Mutex<Vec<(String, String)>>,
    run: Mutex<Vec<(String, String)>>,
    terminal: Mutex<Vec<(String, WorkflowStatus)>>,
}

impl TimeoutSpy {
    fn chain_count_for(&self, name: &str) -> usize {
        self.chain
            .lock()
            .unwrap()
            .iter()
            .filter(|(n, _)| n == name)
            .count()
    }

    fn run_count_for(&self, name: &str) -> usize {
        self.run
            .lock()
            .unwrap()
            .iter()
            .filter(|(n, _)| n == name)
            .count()
    }

    fn timed_out_terminals_for(&self, name: &str) -> usize {
        self.terminal
            .lock()
            .unwrap()
            .iter()
            .filter(|(n, status)| n == name && *status == WorkflowStatus::TimedOut)
            .count()
    }

    fn queues(&self) -> Vec<String> {
        let chain = self.chain.lock().unwrap().clone();
        let run = self.run.lock().unwrap().clone();
        chain.into_iter().chain(run).map(|(_, q)| q).collect()
    }
}

impl MetricsRecorder for TimeoutSpy {
    fn record_workflow_chain_timeout(&self, workflow_name: &str, queue: &str) {
        self.chain
            .lock()
            .unwrap()
            .push((workflow_name.to_owned(), queue.to_owned()));
    }

    fn record_workflow_timeout(&self, workflow_name: &str, queue: &str) {
        self.run
            .lock()
            .unwrap()
            .push((workflow_name.to_owned(), queue.to_owned()));
    }

    fn record_workflow_terminal(&self, workflow_name: &str, _queue: &str, outcome: WorkflowStatus) {
        self.terminal
            .lock()
            .unwrap()
            .push((workflow_name.to_owned(), outcome));
    }
}

impl Fixture {
    /// Record the metrics of the runtime on a new spy.
    fn spy(&mut self) -> Arc<TimeoutSpy> {
        let spy = Arc::new(TimeoutSpy::default());
        self.rt.set_metrics(spy.clone());
        spy
    }

    fn error(&self, exec: ExecutionId) -> Option<String> {
        raw(&self.path)
            .query_row(
                "SELECT error FROM harvest_executions WHERE exec_id = ?1",
                rusqlite::params![exec.to_string()],
                |r| r.get(0),
            )
            .unwrap()
    }

    fn state(&self, exec: ExecutionId) -> String {
        raw(&self.path)
            .query_row(
                "SELECT state FROM harvest_executions WHERE exec_id = ?1",
                rusqlite::params![exec.to_string()],
                |r| r.get(0),
            )
            .unwrap()
    }
}

/// The Postgres error text of a timeout of `kind` on `workflow_name`.
fn timeout_text(kind: TimeoutType, workflow_name: &str) -> String {
    HarvestError::Timeout {
        timeout_type: kind,
        task_name: workflow_name.to_owned(),
    }
    .to_string()
}

/// Assert that `state` is a timeout with the stored error `expected`.
fn assert_timed_out(state: &RunState, expected: &str) {
    assert!(
        matches!(state, RunState::TimedOut(error) if error == expected),
        "expected the timeout {expected:?}, got {state:?}"
    );
}

/// The last event of `history`, which must be `WorkflowExecutionTimedOut`.
/// Returns its deadline and its time, in epoch milliseconds.
fn timed_out_at(history: &[WorkflowEvent]) -> (i64, i64) {
    match history.last() {
        Some(WorkflowEvent::WorkflowExecutionTimedOut {
            deadline,
            timed_out_at,
        }) => (deadline.as_millisecond(), timed_out_at.as_millisecond()),
        other => panic!("the history must end with the timeout, not {other:?}"),
    }
}

/// The drive at the chain deadline ends the run as a chain timeout. The run
/// deadline is still in the future, so a run cap alone would not fire.
#[tokio::test]
async fn chain_cap_fires_via_scanner_when_per_run_cap_would_not() {
    let mut f = Fixture::with_ceilings(chain_ceiling(HOUR));
    let spy = f.spy();
    let exec = f.start_blocked("timed", json!(0)).await;
    assert_eq!(f.column(exec, "deadline_at"), Some(T0 + 2 * HOUR));
    assert_eq!(f.chain(exec).deadline_at, Some(T0 + HOUR));

    f.set_ms(T0 + HOUR);
    let state = f.rt.run_until_blocked(exec).await.unwrap();
    assert_timed_out(&state, &timeout_text(TimeoutType::WorkflowChain, "timed"));
    assert_eq!(f.state(exec), "TIMED_OUT");
    let history = f.rt.load_history(exec).unwrap();
    assert_eq!(timed_out_at(&history), (T0 + HOUR, T0 + HOUR));
    assert_eq!(spy.chain_count_for("timed"), 1, "the chain counter fires");
    assert_eq!(spy.run_count_for("timed"), 0, "the run counter does not");
    assert_eq!(spy.timed_out_terminals_for("timed"), 1);
    assert_eq!(spy.queues(), vec!["default".to_owned()]);
    assert_replays(&timed_info(), history).await;
}

/// A late signal seals an overdue run outside its cycle. The seal records
/// the chain counter and the `timed_out` terminal, as the Postgres scan does.
/// A later drive reads the stored outcome and counts neither again.
#[tokio::test]
async fn a_signal_seal_records_the_chain_counter_and_the_terminal_once() {
    let mut f = Fixture::with_ceilings(chain_ceiling(HOUR));
    let spy = f.spy();
    let exec = f.start_blocked("timed", json!(0)).await;

    f.set_ms(T0 + HOUR);
    let refused = f.rt.send_signal(exec, "go", json!(null));
    assert!(
        matches!(
            refused,
            Err(SqliteError::WorkflowNotRunning { ref state, .. }) if state == "TIMED_OUT"
        ),
        "{refused:?}"
    );
    assert_eq!(
        spy.chain_count_for("timed"),
        1,
        "the seal fires the chain counter"
    );
    assert_eq!(
        spy.run_count_for("timed"),
        0,
        "the run counter does not fire"
    );
    assert_eq!(
        spy.timed_out_terminals_for("timed"),
        1,
        "the seal records the terminal"
    );

    let state = f.rt.run_until_blocked(exec).await.unwrap();
    assert_timed_out(&state, &timeout_text(TimeoutType::WorkflowChain, "timed"));
    assert_eq!(
        spy.chain_count_for("timed"),
        1,
        "the drive counts no second timeout"
    );
    assert_eq!(
        spy.timed_out_terminals_for("timed"),
        1,
        "the drive counts no second terminal"
    );
    assert_replays(&timed_info(), f.rt.load_history(exec).unwrap()).await;
}

/// A run with a chain cap and no run timeout ends at its chain deadline.
#[tokio::test]
async fn chain_only_expiry_times_out_without_panicking() {
    let mut f = Fixture::new();
    let spy = f.spy();
    let exec = f.start_blocked("chained", json!(0)).await;
    assert_eq!(f.column(exec, "deadline_at"), None);

    f.set_ms(T0 + 7 * DAY);
    let state = f.rt.run_until_blocked(exec).await.unwrap();
    assert_timed_out(&state, &timeout_text(TimeoutType::WorkflowChain, "chained"));
    let history = f.rt.load_history(exec).unwrap();
    assert_eq!(timed_out_at(&history).0, T0 + 7 * DAY);
    assert_eq!(spy.chain_count_for("chained"), 1);
    assert_replays(&chained_info(), history).await;
}

/// A drive before the chain deadline leaves the run open.
#[tokio::test]
async fn a_drive_before_the_chain_deadline_keeps_the_run() {
    let mut f = Fixture::new();
    let spy = f.spy();
    let exec = f.start_blocked("chained", json!(0)).await;
    f.set_ms(T0 + 7 * DAY - 1);
    let state = f.rt.run_until_blocked(exec).await.unwrap();
    assert!(matches!(state, RunState::WaitingSignal(_)), "{state:?}");
    assert_eq!(spy.chain_count_for("chained"), 0);
    assert!(matches!(f.finish(exec).await, RunState::Completed(_)));
}

/// A run timeout records the run counter, not the chain counter.
#[tokio::test]
async fn per_run_timeout_increments_run_counter_not_chain() {
    let mut f = Fixture::new();
    let spy = f.spy();
    let exec = f.start_blocked("timed", json!(0)).await;

    f.set_ms(T0 + 2 * HOUR);
    let state = f.rt.run_until_blocked(exec).await.unwrap();
    assert_timed_out(
        &state,
        &timeout_text(TimeoutType::WorkflowExecution, "timed"),
    );
    let history = f.rt.load_history(exec).unwrap();
    assert_eq!(timed_out_at(&history).0, T0 + 2 * HOUR);
    assert_eq!(spy.run_count_for("timed"), 1, "the run counter fires");
    assert_eq!(
        spy.chain_count_for("timed"),
        0,
        "the chain counter does not"
    );
    assert_eq!(spy.timed_out_terminals_for("timed"), 1);
    assert_replays(&timed_info(), history).await;
}

/// When both deadlines have passed, the chain deadline wins, as in the
/// Postgres scan. The event names the chain deadline.
#[tokio::test]
async fn the_chain_wins_when_both_deadlines_have_passed() {
    let mut f = Fixture::with_ceilings(chain_ceiling(HOUR));
    let spy = f.spy();
    let exec = f.start_blocked("timed", json!(0)).await;

    f.set_ms(T0 + 3 * HOUR);
    let state = f.rt.run_until_blocked(exec).await.unwrap();
    assert_timed_out(&state, &timeout_text(TimeoutType::WorkflowChain, "timed"));
    let history = f.rt.load_history(exec).unwrap();
    assert_eq!(timed_out_at(&history), (T0 + HOUR, T0 + 3 * HOUR));
    assert_eq!(spy.chain_count_for("timed"), 1);
    assert_eq!(spy.run_count_for("timed"), 0);
    assert_replays(&timed_info(), history).await;
}

/// Each hop takes a new run deadline, but the chain deadline stays. The
/// current successor ends as a chain timeout, and the origin stays
/// `CONTINUED_AS_NEW`.
#[tokio::test]
async fn chain_cap_fires_on_a_can_successor_not_the_origin() {
    let mut f = Fixture::new();
    let spy = f.spy();
    let info = capped_looper_info();
    let origin = f.start_blocked("capped_looper", json!(3)).await;
    let mut run = origin;
    for hop in 1..=3 {
        f.set_ms(T0 + hop * HOUR);
        let RunState::ContinuedAsNew(successor) = f.finish(run).await else {
            panic!("hop {hop} continues as new");
        };
        let state = f.rt.run_until_blocked(successor).await.unwrap();
        assert!(matches!(state, RunState::WaitingSignal(_)), "{state:?}");
        run = successor;
    }
    assert_eq!(f.column(run, "deadline_at"), Some(T0 + 3 * HOUR + DAY));
    assert_eq!(f.chain(run).deadline_at, Some(T0 + DAY));

    f.set_ms(T0 + DAY);
    let state = f.rt.run_until_blocked(run).await.unwrap();
    assert_timed_out(
        &state,
        &timeout_text(TimeoutType::WorkflowChain, "capped_looper"),
    );
    assert_eq!(f.state(run), "TIMED_OUT");
    assert_eq!(f.state(origin), "CONTINUED_AS_NEW");
    assert_eq!(spy.chain_count_for("capped_looper"), 1);
    assert_eq!(spy.run_count_for("capped_looper"), 0);
    assert_replays(&info, f.rt.load_history(origin).unwrap()).await;
    assert_replays(&info, f.rt.load_history(run).unwrap()).await;
}

/// A signal at the chain deadline finds the run timed out. The seal that
/// the signal makes is a chain timeout too.
#[tokio::test]
async fn a_signal_after_the_chain_deadline_finds_the_run_timed_out() {
    let mut f = Fixture::new();
    let spy = f.spy();
    let exec = f.start_blocked("chained", json!(0)).await;

    f.set_ms(T0 + 7 * DAY);
    let refused = f.rt.send_signal(exec, "go", json!(null));
    assert!(
        matches!(
            refused,
            Err(SqliteError::WorkflowNotRunning { ref state, .. }) if state == "TIMED_OUT"
        ),
        "{refused:?}"
    );
    let history = f.rt.load_history(exec).unwrap();
    assert_eq!(timed_out_at(&history).0, T0 + 7 * DAY);
    let state = f.rt.run_until_blocked(exec).await.unwrap();
    assert_timed_out(&state, &timeout_text(TimeoutType::WorkflowChain, "chained"));
    assert_eq!(spy.chain_count_for("chained"), 1);
    assert_replays(&chained_info(), history).await;
}

/// A signal-with-start after the chain deadline ends the overdue run as a
/// chain timeout and starts a new chain. The replace then seals the prior,
/// as it seals any terminal prior on this backend.
#[tokio::test]
async fn signal_with_start_replaces_a_run_past_its_chain_deadline() {
    let mut f = Fixture::new();
    let old =
        f.rt.start_workflow_with_id("chained", "sws-over", json!(0))
            .unwrap();
    f.rt.run_until_blocked(old).await.unwrap();

    f.set_ms(T0 + 7 * DAY);
    let outcome =
        f.rt.signal_with_start(SignalWithStart {
            workflow_name: "chained",
            workflow_id: "sws-over",
            input: json!(1),
            reuse_policy: WorkflowIdReusePolicy::AllowDuplicate,
            signal_name: "go",
            signal_payload: json!(null),
            idempotency_key: None,
            tenant: None,
            queue: None,
            load_shed: false,
        })
        .unwrap();
    assert_ne!(outcome.exec_id, old);
    assert!(outcome.started_fresh && outcome.signal_delivered);
    assert_eq!(
        f.error(old),
        Some(timeout_text(TimeoutType::WorkflowChain, "chained"))
    );
    let history = f.rt.load_history(old).unwrap();
    assert_eq!(timed_out_at(&history).0, T0 + 7 * DAY);
    assert_replays(&chained_info(), history).await;
    assert_eq!(f.chain(outcome.exec_id).deadline_at, Some(T0 + 14 * DAY));
    let state = f.rt.run_until_blocked(outcome.exec_id).await.unwrap();
    assert!(matches!(state, RunState::Completed(_)), "{state:?}");
}

/// A workflow retry carries the chain deadline verbatim. A chain deadline
/// that passes in the retry backoff ends the retry at that deadline, as the
/// Postgres scan does. The retry does not wait for its backoff.
#[tokio::test]
async fn a_chain_deadline_in_a_retry_backoff_ends_the_retry() {
    let mut f = Fixture::with_ceilings(chain_ceiling(30_000));
    let spy = f.spy();
    let exec = f.start_blocked("flaky_waiter", json!(0)).await;
    f.set_ms(T0 + 1_000);
    let failed = f.finish(exec).await;
    assert!(matches!(failed, RunState::Failed(_)), "{failed:?}");
    let retry = f.linked("retry_of_exec_id", exec);
    assert_eq!(f.column(retry, "start_at"), Some(T0 + 1_000 + MINUTE));
    assert_eq!(f.chain(retry).deadline_at, Some(T0 + 30_000));

    f.set_ms(T0 + 30_000);
    let state = f.rt.run_until_blocked(retry).await.unwrap();
    assert_timed_out(
        &state,
        &timeout_text(TimeoutType::WorkflowChain, "flaky_waiter"),
    );
    let history = f.rt.load_history(retry).unwrap();
    assert_eq!(timed_out_at(&history).0, T0 + 30_000);
    assert_eq!(spy.chain_count_for("flaky_waiter"), 1);
    let info = flaky_waiter_info();
    assert_replays(&info, f.rt.load_history(exec).unwrap()).await;
    assert_replays(&info, history).await;
}

/// An awaited child that passes its chain deadline fails its parent with
/// the chain timeout text, as the Postgres scan wakes the parent.
#[tokio::test]
async fn an_awaited_child_chain_timeout_fails_the_parent_with_its_text() {
    let mut f = Fixture::new();
    let parent = f.start_blocked("awaits_child", json!("chained")).await;
    f.rt.run_until_idle().await.unwrap();
    let child = f.linked("parent_exec_id", parent);
    assert_eq!(f.chain(child).deadline_at, Some(T0 + 7 * DAY));

    f.set_ms(T0 + 7 * DAY);
    f.rt.run_until_idle().await.unwrap();
    let expected = timeout_text(TimeoutType::WorkflowChain, "chained");
    assert_eq!(f.state(child), "TIMED_OUT");
    let parent_history = f.rt.load_history(parent).unwrap();
    assert!(
        parent_history.iter().any(|e| matches!(
            e,
            WorkflowEvent::ChildWorkflowFailed { error, .. } if *error == expected
        )),
        "the parent must see the chain timeout text:\n{parent_history:?}"
    );
    assert_replays(&chained_info(), f.rt.load_history(child).unwrap()).await;
    assert_replays(&awaits_child_info(), parent_history).await;
}

// ── The chain deadline bounds the work of a drive ───────────────────────────

/// A regular activity that never returns.
#[activity]
async fn never_returns(_ctx: &ActivityContext, _n: i64) -> Result<i64, String> {
    std::future::pending::<()>().await;
    Ok(0)
}

/// A local activity that never returns. Its own budget is the 60-second cap.
#[activity(local = true)]
async fn never_returns_locally(_ctx: &ActivityContext, _n: i64) -> Result<i64, String> {
    std::future::pending::<()>().await;
    Ok(0)
}

/// Awaits a hung activity under a one-second chain cap and no run timeout.
#[workflow(chain_execution_timeout = "1s")]
async fn chain_hung_remote(ctx: &WorkflowContext, n: i64) -> Result<i64, String> {
    ctx.execute_activity(&never_returns_info(), n)
        .await
        .map_err(|e| e.to_string())
}

/// Awaits a hung activity. The chain cap ends before the run timeout.
#[workflow(execution_timeout = "1h", chain_execution_timeout = "1s")]
async fn chain_first_remote(ctx: &WorkflowContext, n: i64) -> Result<i64, String> {
    ctx.execute_activity(&never_returns_info(), n)
        .await
        .map_err(|e| e.to_string())
}

/// Awaits a hung local activity under a one-second chain cap and no run
/// timeout.
#[workflow(chain_execution_timeout = "1s")]
async fn chain_hung_local(ctx: &WorkflowContext, n: i64) -> Result<i64, String> {
    ctx.execute_local_activity(&never_returns_locally_info(), n)
        .await
        .map_err(|e| e.to_string())
}

/// Awaits a hung local activity. The chain cap ends before the run timeout.
#[workflow(execution_timeout = "1h", chain_execution_timeout = "1s")]
async fn chain_first_local(ctx: &WorkflowContext, n: i64) -> Result<i64, String> {
    ctx.execute_local_activity(&never_returns_locally_info(), n)
        .await
        .map_err(|e| e.to_string())
}

/// Drive `info` on the real clock until it blocks. Assert that the drive
/// ends the run as a chain timeout at its stored chain deadline.
///
/// The test bound is shorter than the run timeout and the local cap. So a
/// drive that ignores the chain deadline fails here and does not hang.
async fn assert_the_chain_deadline_ends_the_drive(info: &WorkflowInfo) {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("h.db");
    let mut rt = SqliteRuntime::open(&path).unwrap();
    rt.register_workflow(info);
    rt.register_activity(&never_returns_info());
    rt.register_activity(&never_returns_locally_info());
    let exec = rt.start_workflow(info.name, json!(1)).unwrap();
    let chain = chain_of(&path, exec);
    assert_eq!(chain.timeout_ms, Some(1_000));

    let state = tokio::time::timeout(Duration::from_secs(10), rt.run_until_blocked(exec))
        .await
        .expect("the chain deadline must end the drive")
        .unwrap();
    assert_timed_out(&state, &timeout_text(TimeoutType::WorkflowChain, info.name));
    let history = rt.load_history(exec).unwrap();
    let (deadline, at) = timed_out_at(&history);
    assert_eq!(
        Some(deadline),
        chain.deadline_at,
        "the event names the chain"
    );
    assert!(
        at >= deadline,
        "the run ends at or after its chain deadline"
    );
    assert!(
        !history.iter().any(|e| matches!(
            e,
            WorkflowEvent::LocalActivityFailed { .. }
                | WorkflowEvent::LocalActivityCompleted { .. }
                | WorkflowEvent::ActivityCompleted { .. }
                | WorkflowEvent::ActivityFailed { .. }
        )),
        "a late attempt records no result:\n{history:?}"
    );
    assert_replays(info, history).await;
}

/// The chain deadline bounds the activity drain of a run with no run
/// timeout. A hung activity does not hold the drive past it.
#[tokio::test]
async fn the_chain_deadline_bounds_a_regular_activity() {
    assert_the_chain_deadline_ends_the_drive(&chain_hung_remote_info()).await;
}

/// An earlier chain deadline bounds the drain, not the later run deadline.
#[tokio::test]
async fn an_earlier_chain_deadline_bounds_the_drain_before_the_run_deadline() {
    assert_the_chain_deadline_ends_the_drive(&chain_first_remote_info()).await;
}

/// The chain deadline bounds a local attempt of a run with no run timeout.
#[tokio::test]
async fn the_chain_deadline_bounds_a_local_activity_attempt() {
    assert_the_chain_deadline_ends_the_drive(&chain_hung_local_info()).await;
}

/// An earlier chain deadline bounds a local attempt, not the later run
/// deadline.
#[tokio::test]
async fn an_earlier_chain_deadline_bounds_a_local_attempt() {
    assert_the_chain_deadline_ends_the_drive(&chain_first_local_info()).await;
}
