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
use std::sync::Arc;
use std::sync::atomic::{AtomicI64, Ordering};
use std::time::Duration;

use autumn_harvest::fork_plan::WorkflowForkRequest;
use autumn_harvest::policy::{JitterPolicy, RetryPolicy, Schedule, WorkflowSchedule};
use autumn_harvest::prelude::*;
use autumn_harvest::reset_plan::{ResetSignalReapplyPolicy, WorkflowResetRequest};
use autumn_harvest::testing::{ReplayStatus, WorkflowReplayer};
use autumn_harvest::{ParentClosePolicy, WorkflowIdReusePolicy};
use autumn_harvest::{WorkflowHandlerFn, WorkflowInfo};
use autumn_harvest_sqlite::{
    RunCeilings, RunState, SignalWithStart, SqliteRerunRequest, SqliteRuntime,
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

/// Awaits a child of the type that its input names.
#[workflow]
async fn awaits_child(ctx: &WorkflowContext, child: String) -> Result<Value, String> {
    ctx.spawn_child_workflow_raw(&child, json!(0))
        .await
        .map_err(|e| e.to_string())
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
    assert_replays_with(&[(info.name, info.handler)], history).await;
}

async fn assert_replays_with(
    handlers: &[(&'static str, WorkflowHandlerFn)],
    history: Vec<WorkflowEvent>,
) {
    let mut replayer = WorkflowReplayer::new();
    for (name, handler) in handlers {
        replayer = replayer.register_fn(*name, *handler);
    }
    let report = replayer.replay_from_events(history).await;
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
            signal_name: "kick",
            signal_payload: json!({ "v": 1 }),
            idempotency_key: None,
            tenant: None,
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
    f.rt.run_until_blocked(outcome.exec_id).await.unwrap();
    f.finish(outcome.exec_id).await;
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
    let handlers = [
        ("awaits_child", awaits_child_info().handler),
        ("long_chain", long_chain_info().handler),
        ("plain", plain_info().handler),
    ];
    for run in [capped_parent, open_parent, capped, open] {
        assert_replays_with(&handlers, f.rt.load_history(run).unwrap()).await;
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
    let handlers = [
        ("awaits_child", awaits_child_info().handler),
        ("timed", timed_info().handler),
    ];
    for run in [parent, child] {
        assert_replays_with(&handlers, f.rt.load_history(run).unwrap()).await;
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
    let handlers = [
        ("spawns_detached", spawns_detached_info().handler),
        ("timed", timed_info().handler),
    ];
    for run in [parent, child] {
        assert_replays_with(&handlers, f.rt.load_history(run).unwrap()).await;
    }
}
