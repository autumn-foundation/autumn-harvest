//! The eager activity start of the inline drain.
//!
//! A cycle that schedules an activity commits a `PENDING` row. The drain
//! after the commit then claims the row in a second transaction and records
//! `ActivityStarted` in a third one. An eager start does the claim and the
//! start in the cycle transaction, and the drain runs the body at once.
//!
//! # One rule with the claim
//!
//! [`start_first`] runs as the last write of the cycle transaction. It reads
//! the next ready task with the statement of the claim itself. So it takes
//! only the row that the claim would take first, with the same view of
//! holds, served queues and builds. It starts that row only when this cycle
//! scheduled it, so an older task never waits behind a newer one.
//!
//! It then asks the shared rule of both backends,
//! [`StartNeeds`](autumn_harvest::eager_start::StartNeeds). A row that needs
//! a gate stays `PENDING`, and the claim applies the gate. A cycle
//! starts at most one row, and the claim starts the others.
//!
//! # Crash model
//!
//! The row is `RUNNING` with a start from its first commit. A crash before
//! the body is thus a crash after a start. The next open puts the row back,
//! adds 1 to `reclaims`, and the next claim records its own start. A drive
//! that ends before the body leaves the row to the reclaim of the next drive.
//!
//! See `docs/design/DESIGN-eager-activity-start.md`.

use std::collections::HashMap;
use std::time::Duration;

use autumn_harvest::eager_start::{Refusal, StartNeeds};
use autumn_harvest::{ActivityExecId, ExecutionId};
use rusqlite::Connection;

use crate::error::SqliteResult;
use crate::queue::{self, ClaimedTask};
use crate::runtime::{ActivitySpec, activity_spec};
use crate::worker::{self, RunOwner};
use crate::{dispatch, store};

/// The activity that a cycle transaction claimed and started.
///
/// The drain after the commit runs its body with no claim and no start
/// transaction.
pub struct EagerTask {
    /// The row as the claim reads it.
    pub task: ClaimedTask,
    /// `true` when the run had no `PENDING` task beside this one. The drain
    /// then needs no last claim to learn that nothing is left.
    pub alone: bool,
}

/// The facts of a cycle that can start one of its rows.
pub struct Cycle<'a, 'o> {
    /// The run of the cycle.
    pub exec: ExecutionId,
    /// The start of the cycle. A task due at it is ready.
    pub now: i64,
    /// The clock after the workflow body returned. The deadlines of the row
    /// are read against it, as a claim reads them against its own clock.
    pub decided_at: i64,
    /// The activities that this cycle scheduled.
    pub scheduled: &'a [ActivityExecId],
    /// The owner of the drain that follows the commit.
    pub owner: &'a RunOwner<'o>,
    /// The registered activities of the runtime.
    pub activities: &'a HashMap<String, ActivitySpec>,
}

/// Claim and start the first ready task of the run in the cycle transaction
/// `tx`, or say why it goes to the queue.
///
/// It appends `ActivityStarted` after every event of the cycle. A claim
/// after the commit appends it at the same place, so the history is the same
/// with and without an eager start.
///
/// # Errors
///
/// Returns a persistence error of a write. The caller then rolls the cycle
/// back.
pub fn start_first(
    tx: &Connection,
    cycle: &Cycle<'_, '_>,
) -> SqliteResult<Result<EagerTask, Refusal>> {
    let owner = cycle.owner;
    // A command of the cycle can seal the run, for example through a cascade.
    // The drain then runs nothing.
    if store::execution_state(tx, cycle.exec)? != "RUNNING" {
        return Ok(Err(Refusal::Held));
    }
    // A damaged older row fails this read. The claim after the commit reads
    // the same row and reports the error, so the cycle still commits.
    let next = |served| {
        queue::next_ready_task(
            tx,
            cycle.exec,
            cycle.now,
            -1,
            served,
            owner.worker_build,
            None,
        )
        .unwrap_or(None)
    };
    let Some((_, mut task)) = next(owner.served_queues) else {
        // A second read with every queue tells an unserved queue from a hold.
        let unserved = owner.served_queues.is_some() && next(None).is_some();
        return Ok(Err(if unserved {
            Refusal::OtherQueue
        } else {
            Refusal::Held
        }));
    };
    if !cycle.scheduled.contains(&task.activity_id) {
        return Ok(Err(Refusal::NoCapacity));
    }
    let spec = activity_spec(cycle.activities, &task.name);
    if let Some(refusal) = refusal(&task, spec, cycle) {
        return Ok(Err(refusal));
    }
    // The finalize applies the result cap of the registry, as after a claim.
    task.dispatch = task
        .dispatch
        .with_result_cap_of(spec.map(|spec| &spec.dispatch));
    queue::mark_running(tx, &task.task_id)?;
    worker::append_start(tx, cycle.exec, &task, owner.sessions.worker_id)?;
    let alone = !queue::has_pending_activity(tx, cycle.exec)?;
    Ok(Ok(EagerTask { task, alone }))
}

/// Why `task`, the next ready task of the run, must wait for its claim.
fn refusal(
    task: &ClaimedTask,
    spec: Option<&ActivitySpec>,
    cycle: &Cycle<'_, '_>,
) -> Option<Refusal> {
    let owner = cycle.owner;
    let reserved = autumn_harvest::is_reserved_session_activity_name(&task.name);
    let decided_at = cycle.decided_at.max(cycle.now);
    let needs = StartNeeds {
        concurrency_key: task.dispatch.concurrency_key.is_some(),
        rate_limit: task.dispatch.rate_limit_key.is_some(),
        fairness_key: owner.fairness_key.is_some(),
        session: reserved || task.session_id.is_some() || task.session_worker_id.is_some(),
        capabilities: task.dispatch.required_capabilities.is_some(),
        circuit_breaker: owner.breakers.has_policy(&task.name),
        // This backend has no WASM guest. The claim read applied the build
        // and the served queues.
        sandboxed: false,
        other_build: false,
        other_queue: false,
        // The first claim of a late registration freezes its defaults.
        not_registered: !reserved && (spec.is_none() || !task.defaults_frozen),
        start_to_close: task
            .start_to_close_ms
            .map(|ms| Duration::from_millis(u64::try_from(ms).unwrap_or(0))),
        heartbeat_timeout: task.dispatch.heartbeat_timeout(),
        schedule_to_close: task.schedule_to_close_at.map(|at| {
            let left = at.saturating_sub(decided_at);
            Duration::from_millis(u64::try_from(left).unwrap_or(0))
        }),
    };
    needs.refusal().or_else(|| {
        if task.held || dispatch::cost_holds(owner.cost_hold, &task.name) {
            return Some(Refusal::Held);
        }
        // A row past a deadline runs no body. The drain times it out.
        worker::passed_bound(task, decided_at).map(|_| Refusal::ShortTimeout)
    })
}
