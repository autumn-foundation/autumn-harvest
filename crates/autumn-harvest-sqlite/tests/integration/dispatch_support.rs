//! Shared helpers of the activity dispatch option tests.

use std::path::Path;
use std::sync::Arc;
use std::sync::atomic::{AtomicI64, Ordering};
use std::time::Instant;

use autumn_harvest::circuit_breaker::DispatchDecision;
use autumn_harvest::testing::{ReplayStatus, WorkflowReplayer};
use autumn_harvest::{ExecutionId, WorkflowEvent, WorkflowHandlerFn};
use autumn_harvest_sqlite::SqliteRuntime;
use jiff::Timestamp;

/// A clock that a test moves by hand.
#[derive(Clone)]
pub struct TestClock(Arc<AtomicI64>);

impl TestClock {
    /// Install a clock at `start_ms` on `rt`.
    pub fn install(rt: &mut SqliteRuntime, start_ms: i64) -> Self {
        let clock = Self(Arc::new(AtomicI64::new(start_ms)));
        let shared = Arc::clone(&clock.0);
        rt.set_clock(move || Timestamp::from_millisecond(shared.load(Ordering::SeqCst)).unwrap());
        clock
    }

    /// Put `rt` on this clock too, so that two runtimes read one time.
    pub fn share(&self, rt: &mut SqliteRuntime) {
        let shared = Arc::clone(&self.0);
        rt.set_clock(move || Timestamp::from_millisecond(shared.load(Ordering::SeqCst)).unwrap());
    }

    /// The current time in epoch milliseconds.
    pub fn now(&self) -> i64 {
        self.0.load(Ordering::SeqCst)
    }

    /// Move the clock forward by `ms`.
    pub fn advance(&self, ms: i64) {
        self.0.fetch_add(ms, Ordering::SeqCst);
    }
}

/// End the cooldown of the open breaker of `activity`, with no wait.
///
/// The breaker reads the monotonic clock, not the clock of the runtime. A
/// test that waits for a short cooldown races it: a slow disk can use up the
/// cooldown before the test sees a deferral. So a test declares a long
/// cooldown and ends it here. The next dispatch still makes the real check
/// of the elapsed time, and it is still the probe.
pub fn end_breaker_cooldown(rt: &SqliteRuntime, activity: &str) {
    let breakers = rt.circuit_breakers();
    let cooldown = breakers.policy(activity).expect("a breaker").cooldown;
    let now = Instant::now();
    let DispatchDecision::Allow { token } = breakers.on_dispatch(activity, now + cooldown) else {
        panic!("the breaker admits a probe after its cooldown");
    };
    // The cancelled probe opens the breaker again, one cooldown ago.
    let opened = now.checked_sub(cooldown).expect("the host is up longer");
    breakers.on_cancelled(activity, token, opened);
}

/// The epoch millisecond that the tests start at.
pub const T0: i64 = 1_700_000_000_000;

/// Assert that `history` replays with `ReplaySucceeded` on the core.
pub async fn assert_replays(name: &str, handler: WorkflowHandlerFn, history: Vec<WorkflowEvent>) {
    let report = WorkflowReplayer::new()
        .register_fn(name, handler)
        .replay_from_events(history)
        .await;
    assert!(
        matches!(report.status, ReplayStatus::ReplaySucceeded),
        "the history of {name} must replay on the core:\n{report}"
    );
}

/// The count of `pred` matches in `history`.
pub fn count(history: &[WorkflowEvent], pred: impl Fn(&WorkflowEvent) -> bool) -> usize {
    history.iter().filter(|e| pred(e)).count()
}

/// One column of the task rows of `exec`, in `seq` order.
pub fn task_column(path: &Path, exec: ExecutionId, column: &str) -> Vec<Option<String>> {
    let raw = rusqlite::Connection::open(path).unwrap();
    let sql =
        format!("SELECT CAST({column} AS TEXT) FROM harvest_tasks WHERE exec_id = ?1 ORDER BY seq");
    let mut stmt = raw.prepare(&sql).unwrap();
    stmt.query_map([exec.to_string()], |row| row.get(0))
        .unwrap()
        .collect::<Result<_, _>>()
        .unwrap()
}

/// The state of each task of `exec`, in `seq` order.
pub fn task_states(path: &Path, exec: ExecutionId) -> Vec<String> {
    task_column(path, exec, "state")
        .into_iter()
        .map(Option::unwrap_or_default)
        .collect()
}

/// A runtime on a fresh file in `dir`, with its path.
pub fn file_runtime(dir: &tempfile::TempDir) -> (SqliteRuntime, std::path::PathBuf) {
    let path = dir.path().join("dispatch.db");
    (SqliteRuntime::open(&path).unwrap(), path)
}

/// Make each insert of an event of type `kind` into the file `path` fail,
/// until [`heal`] drops the trigger. The trigger stands for a transient
/// failure of a settle.
pub fn fail_inserts_of(path: &Path, kind: &str) {
    rusqlite::Connection::open(path)
        .unwrap()
        .execute_batch(&format!(
            "CREATE TRIGGER transient_fault BEFORE INSERT ON harvest_events \
             WHEN json_extract(NEW.event_json, '$.type') = '{kind}' \
             BEGIN SELECT RAISE(ABORT, 'transient fault'); END;"
        ))
        .unwrap();
}

/// End the failure of [`fail_inserts_of`].
pub fn heal(path: &Path) {
    rusqlite::Connection::open(path)
        .unwrap()
        .execute_batch("DROP TRIGGER transient_fault;")
        .unwrap();
}

/// Assert that `state` waits for a time.
#[track_caller]
pub fn assert_waiting(state: &autumn_harvest_sqlite::RunState, why: &str) {
    assert!(
        matches!(state, autumn_harvest_sqlite::RunState::WaitingTimer),
        "{why}: {state:?}"
    );
}

/// Assert that `state` completed with `value`.
#[track_caller]
pub fn assert_completed(
    state: &autumn_harvest_sqlite::RunState,
    value: &serde_json::Value,
    why: &str,
) {
    assert!(
        matches!(state, autumn_harvest_sqlite::RunState::Completed(v) if v == value),
        "{why}: expected Completed({value}), got {state:?}"
    );
}
