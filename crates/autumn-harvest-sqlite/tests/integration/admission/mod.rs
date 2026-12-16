//! The workflow admission options on the `SQLite` backend.
//!
//! Each file mirrors one Postgres test file of the core crate. Each history
//! that a test makes replays with `ReplaySucceeded` on `WorkflowReplayer`.

// A `#[workflow]` must be `async`, even when its body has no `.await`.
#![allow(clippy::unused_async)]

mod batch;
mod concurrency;
mod debounce;
mod gates;
mod llm_budget;
mod max_input;
mod quota;
mod status;
mod throttle;

use std::sync::Arc;
use std::sync::atomic::{AtomicI64, Ordering};

use autumn_harvest::testing::{ReplayStatus, WorkflowReplayer};
use autumn_harvest::{ExecutionId, WorkflowInfo};
use autumn_harvest_sqlite::SqliteRuntime;
use jiff::Timestamp;

/// The start of each test clock, in epoch milliseconds.
pub const T0: i64 = 1_700_000_000_000;

/// A settable test clock in epoch milliseconds.
#[derive(Clone)]
pub struct Clock(Arc<AtomicI64>);

impl Clock {
    /// Move the clock to `T0 + ms`.
    pub fn set(&self, ms: i64) {
        self.0.store(T0 + ms, Ordering::SeqCst);
    }

    /// Install this clock on `rt`.
    pub fn install(&self, rt: &mut SqliteRuntime) {
        let read = self.clone();
        rt.set_clock(move || Timestamp::from_millisecond(read.0.load(Ordering::SeqCst)).unwrap());
    }
}

/// An in-memory runtime with `infos` registered and a clock at `T0`.
pub fn runtime(infos: &[WorkflowInfo]) -> (SqliteRuntime, Clock) {
    let mut rt = SqliteRuntime::open_in_memory().unwrap();
    for info in infos {
        rt.register_workflow(info);
    }
    let clock = Clock(Arc::new(AtomicI64::new(T0)));
    clock.install(&mut rt);
    (rt, clock)
}

/// A runtime on a file in `dir`, with `infos` registered and a clock at
/// `T0`. The reader of the operator views opens the same file.
pub fn file_runtime(
    dir: &std::path::Path,
    infos: &[WorkflowInfo],
) -> (SqliteRuntime, Clock, autumn_harvest_sqlite::SqliteReader) {
    let path = dir.join("harvest.db");
    let mut rt = SqliteRuntime::open(&path).unwrap();
    for info in infos {
        rt.register_workflow(info);
    }
    let clock = Clock(Arc::new(AtomicI64::new(T0)));
    clock.install(&mut rt);
    let reader = autumn_harvest_sqlite::SqliteReader::open(&path).unwrap();
    (rt, clock, reader)
}

/// Assert that the stored history of `exec` replays on the core replayer.
/// The replayer gets the one info of `infos` that names the type of `exec`.
///
/// The function reads the store before it returns the future, so the future
/// holds no reference to the runtime.
pub fn assert_replays(
    rt: &SqliteRuntime,
    exec: ExecutionId,
    infos: &[WorkflowInfo],
) -> impl Future<Output = ()> + Send + use<> {
    let summary = rt.describe(exec).unwrap().summary;
    let name = summary.workflow_name.value().expect("a stored type");
    let info = infos
        .iter()
        .find(|info| info.name == name.as_str())
        .expect("an info for the type of the run")
        .clone();
    let history = rt.load_history(exec).unwrap();
    async move {
        let report = WorkflowReplayer::new()
            .register(vec![info])
            .replay_from_events(history)
            .await;
        assert!(
            matches!(report.status, ReplayStatus::ReplaySucceeded),
            "the history must replay:\n{report}"
        );
    }
}
