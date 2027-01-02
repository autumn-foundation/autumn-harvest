//! How one drain runs the bodies of several activity tasks at once.
//!
//! One writer owns the file, so the decision cycles and the commits stay
//! serial. A body awaits outside any transaction. So while one body waits,
//! for example on an HTTP call, the drain can run another one.
//!
//! # Lanes
//!
//! A lane is a loop that claims a task, runs its body and finalizes it. A
//! drain runs the lanes of its runs on one task, the task of the driver. It
//! spawns nothing. So each body keeps the task locals of the driver, and a
//! dropped drive drops each body, as before.
//!
//! A lane takes one slot before its claim and holds it to the end of the
//! finalize. So at most [`DrainSetup::slots`] bodies run at once, and a task
//! with no slot stays `PENDING`.
//!
//! One lane serves a run in these cases, so its bodies run one by one:
//!
//! - The run has an unsettled activity race. The first terminal event must
//!   settle the race before a loser runs.
//! - The run has a session task ready. The session orders its members.
//! - Only one slot exists. This is the default of a bare runtime.
//!
//! # The connection
//!
//! [`ConnCell`] lends the connection for one synchronous step at a time. Its
//! guard never crosses an `.await`, because the guard is not `Send` and the
//! drive is. So a claim, a heartbeat and a finalize of different bodies
//! interleave only between transactions.
//!
//! # Blocking bodies
//!
//! A body that blocks its thread blocks each other body, as on any Tokio
//! task. A lane yields after each body, so such a body delays the others by
//! at most one body of each lane.

use std::collections::HashMap;
use std::future::Future;
use std::pin::Pin;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::task::Poll;

use autumn_harvest::ExecutionId;
use rusqlite::Connection;
use tokio::sync::{Notify, Semaphore, SemaphorePermit};

use super::stall::DrainTime;
use super::{ClaimSync, RunOwner, drain_lane, within_budget};
use crate::commit_sync::CommitSync;
use crate::eager_start::EagerTask;
use crate::error::SqliteResult;
use crate::runtime::ActivitySpec;
use crate::{queue, store};

/// The connection of a drain, lent for one synchronous step at a time.
pub struct ConnCell<'c> {
    conn: Mutex<&'c mut Connection>,
}

impl<'c> ConnCell<'c> {
    /// Lend `conn` to the steps of a drain.
    pub const fn new(conn: &'c mut Connection) -> Self {
        Self {
            conn: Mutex::new(conn),
        }
    }

    /// Run one synchronous step on the connection.
    ///
    /// A panic in a step rolls back its transaction. So the connection of a
    /// poisoned lock is safe to use.
    pub fn with<T>(&self, step: impl FnOnce(&mut Connection) -> T) -> T {
        let mut conn = self.conn.lock().unwrap_or_else(PoisonError::into_inner);
        step(&mut conn)
    }
}

/// What each run of one drain shares.
#[derive(Clone, Copy)]
pub struct DrainSetup<'a> {
    /// The clock of a finalize. It is read after each body.
    pub failure_now: &'a (dyn Fn() -> i64 + Send + Sync),
    /// The registered activities of the runtime.
    pub activities: &'a HashMap<String, ActivitySpec>,
    /// How a claim commit reaches the disk.
    pub claim_sync: ClaimSync,
    /// The most bodies that run at once, at least 1.
    pub slots: usize,
    /// The sync state of the connection.
    pub sync: &'a CommitSync,
}

/// One run whose ready tasks a drain runs.
pub struct RunDrain<'a> {
    /// The run.
    pub exec_id: ExecutionId,
    /// The owner that each body reports.
    pub owner: &'a RunOwner<'a>,
    /// The start of the cycle. A task due at it is ready.
    pub now: i64,
    /// Stop at the first terminal event. See [`drain_runs`].
    pub settle_after_first_terminal: bool,
    /// The task that the cycle transaction started.
    pub eager: Option<Box<EagerTask>>,
    /// The first deadline of the run, in epoch milliseconds.
    pub deadline_at: Option<i64>,
    /// Read the state of the run again before its first body. Set it when
    /// another run decided after this one, because that decision can end
    /// this run.
    pub recheck: bool,
}

/// The drain of one run.
pub struct Drained {
    /// How it ended.
    pub end: DrainEnd,
    /// The time from its first claim to its end.
    pub elapsed: std::time::Duration,
}

impl Drained {
    /// The drain of a run with no ready task.
    pub const fn idle() -> Self {
        Self {
            end: DrainEnd::Ended(Ok(false)),
            elapsed: std::time::Duration::ZERO,
        }
    }
}

/// How the drain of one run ended.
pub enum DrainEnd {
    /// No task is ready. The value tells whether a terminal event was
    /// appended.
    Ended(SqliteResult<bool>),
    /// The deadline of the run passed, and its bodies were dropped.
    PastDeadline,
}

/// What the lanes of one drain share.
pub struct Floor<'a, 'c> {
    pub(super) cell: &'a ConnCell<'c>,
    pub(super) setup: DrainSetup<'a>,
    slots: Semaphore,
    /// The lanes that have not ended.
    lanes: AtomicUsize,
    /// The bodies between their claim and the end of their finalize.
    bodies: AtomicUsize,
    /// Wakes the lanes that wait for a concurrency key.
    body_ended: Notify,
    /// The lanes that gave up their turn and continue at the next poll.
    yielding: AtomicUsize,
    /// The time that the drain held its thread, for the timeouts of a body.
    pub(super) time: DrainTime,
}

/// One run on a [`Floor`]. Its lanes share it.
///
/// # A wait for a concurrency key
///
/// A wide fan-out on one key leaves most lanes with nothing to claim. One of
/// them, the scout, waits for each body that ends and asks whether a key of
/// the run has room. The others sleep. A scout that claims a task wakes the
/// next lane, which becomes the scout. So the end of a body costs one look
/// for each run, whatever the number of its lanes and its tasks.
///
/// A sleeping lane needs another lane to wake it. So each lane wakes the next
/// one when it claims a task and when it ends, for any reason.
pub struct LaneRun<'a> {
    pub(super) exec_id: ExecutionId,
    pub(super) owner: &'a RunOwner<'a>,
    pub(super) now: i64,
    pub(super) settle_after_first_terminal: bool,
    /// Set when a lane fails. The other lanes then claim nothing more.
    failed: AtomicBool,
    /// The full keys of the last claim that found no task. `None` when the
    /// run can have a new ready task since, so a claim must look.
    blocked: Mutex<Option<Arc<queue::FullKeys>>>,
    /// Whether a lane is the scout.
    scouted: AtomicBool,
    /// Wakes the next scout.
    next_scout: Notify,
}

impl LaneRun<'_> {
    /// Whether another lane of the run failed.
    pub(super) fn has_failed(&self) -> bool {
        self.failed.load(Ordering::Acquire)
    }

    fn blocked(&self) -> MutexGuard<'_, Option<Arc<queue::FullKeys>>> {
        self.blocked.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// Wake one lane that waits for the turn of the scout.
    pub(super) fn wake_next(&self) {
        self.next_scout.notify_one();
    }

    /// Record that no task is ready but the tasks of the keys in `full`.
    pub(super) fn block_on(&self, full: queue::FullKeys) {
        *self.blocked() = Some(Arc::new(full));
    }
}

/// The lane that holds this is the scout of its run.
pub struct Scout<'a>(&'a LaneRun<'a>);

impl Drop for Scout<'_> {
    fn drop(&mut self) {
        self.0.scouted.store(false, Ordering::Release);
        self.0.wake_next();
    }
}

/// Subtracts 1 from a counter when it drops.
struct Leave<'a>(&'a AtomicUsize);

impl<'a> Leave<'a> {
    fn enter(counter: &'a AtomicUsize) -> Self {
        counter.fetch_add(1, Ordering::AcqRel);
        Self(counter)
    }
}

impl Drop for Leave<'_> {
    fn drop(&mut self) {
        self.0.fetch_sub(1, Ordering::AcqRel);
    }
}

/// One claimed task until the end of its finalize.
pub struct Busy<'a> {
    bodies: &'a AtomicUsize,
    body_ended: &'a Notify,
    run: &'a LaneRun<'a>,
    /// The task has its terminal event.
    ended: bool,
}

impl Busy<'_> {
    /// The task has its terminal event, so the run has no new ready task.
    pub(super) const fn ended(&mut self) {
        self.ended = true;
    }
}

impl Drop for Busy<'_> {
    /// The finalize freed the concurrency key of the task, so a lane that
    /// waits for the key claims again.
    fn drop(&mut self) {
        // A retry can be ready at once.
        if !self.ended {
            *self.run.blocked() = None;
        }
        self.bodies.fetch_sub(1, Ordering::AcqRel);
        self.body_ended.notify_waiters();
    }
}

impl Floor<'_, '_> {
    /// Wait for a free slot. `None` never happens, because nothing closes
    /// the slots.
    pub(super) async fn slot(&self) -> Option<SemaphorePermit<'_>> {
        self.slots.acquire().await.ok()
    }

    /// Count one claimed task of `run` as busy.
    pub(super) fn busy<'a>(&'a self, run: &'a LaneRun<'a>) -> Busy<'a> {
        self.bodies.fetch_add(1, Ordering::AcqRel);
        Busy {
            bodies: &self.bodies,
            body_ended: &self.body_ended,
            run,
            ended: false,
        }
    }

    /// Whether `run` has no task that a claim could take now.
    pub(super) fn is_blocked(&self, run: &LaneRun<'_>) -> SqliteResult<bool> {
        let full = run.blocked().clone();
        full.map_or(Ok(false), |full| {
            self.cell
                .with(|conn| full.have_room(conn).map(|room| !room))
        })
    }

    /// Wait until another lane frees a concurrency key that a ready task of
    /// `run` needs. `false` when nothing can free one.
    ///
    /// The claim of `run` found no task. A serial drain claimed a keyed task
    /// of a later run once the body before it ended. So this lane waits for
    /// that end too. Else the first run could win the key in each pass.
    ///
    /// `scout` keeps the turn of this lane until its next claim. See
    /// [`LaneRun`].
    pub(super) async fn wait_for_key<'a>(
        &self,
        run: &'a LaneRun<'a>,
        scout: &mut Option<Scout<'a>>,
    ) -> SqliteResult<bool> {
        loop {
            if run.has_failed() {
                return Ok(true);
            }
            match run.blocked().as_ref() {
                // A body failed, and its retry can be ready.
                None => return Ok(true),
                Some(full) if full.is_empty() => return Ok(false),
                Some(_) => {}
            }
            if scout.is_none() {
                if run.scouted.swap(true, Ordering::AcqRel) {
                    run.next_scout.notified().await;
                    continue;
                }
                *scout = Some(Scout(run));
            }
            // The last body can have freed the key, so look before the count.
            if !self.is_blocked(run)? {
                return Ok(true);
            }
            if self.bodies.load(Ordering::Acquire) == 0 {
                return Ok(false);
            }
            self.body_ended.notified().await;
        }
    }

    /// Let each other lane run before this one goes on.
    pub(super) async fn breathe(&self) {
        if self.lanes.load(Ordering::Acquire) > 1 {
            self.give_turn().await;
        }
    }

    /// Give up one turn. The task polls this lane again at once.
    async fn give_turn(&self) {
        let _yielding = Leave::enter(&self.yielding);
        let mut yielded = false;
        std::future::poll_fn(|cx| {
            if std::mem::replace(&mut yielded, true) {
                return Poll::Ready(());
            }
            cx.waker().wake_by_ref();
            Poll::Pending
        })
        .await;
    }
}

/// Run the ready activity tasks of each run in `runs`, with at most
/// [`DrainSetup::slots`] bodies at once.
///
/// It runs bodies and retries. A task requeued with an immediate `run_at` is
/// claimed again in the same drain, so a retry sequence converges in one
/// drain. The drain fires no timer.
///
/// [`DrainSetup::failure_now`] reads the crate clock seam at *finalize* time,
/// when a body returns (#1069). A policy retry's backoff thus anchors to the
/// failure time, not to the cycle-start `now`. With the stale `now`, a slow
/// body would make its retry ready too early, or at once if the body outran
/// the delay. The Postgres path also computes the delay after it handles the
/// result. In `_as_of` simulation the seam returns the fixed epoch, so
/// `failure_now() == now` and behavior does not change.
///
/// # Race settling: drain ONE branch at a time (issue #600, #1069)
///
/// An activity `ctx.race()` schedules all N branches in one suspension batch.
/// A drain-all pass would finish each branch before the workflow re-polls.
/// Then, when `settle_race` picks a winner and emits `CancelRaceLosers`, each
/// loser is already `DONE`. Its body already ran, for example a second
/// provider charge. That breaks the race contract: only the winner runs, and
/// pending losers are cancelled. It also diverges from Postgres. There, each
/// completion wakes the workflow (one NOTIFY, one poll), so the race settles
/// while the siblings are still pending.
///
/// The caller sets [`RunDrain::settle_after_first_terminal`] when an activity
/// race is in flight, see
/// [`activity_race_in_flight`](super::activity_race_in_flight). The drain of
/// that run then stops at the first terminal event. The next cycle re-polls
/// the workflow before the siblings drain. `settle_race` picks that branch as
/// the winner and emits `CancelRaceLosers`. That cancels the `PENDING` losers
/// with a synthetic `ActivityFailed`, and their bodies never run. A retry
/// requeue appends no terminal event, so it does not stop the drain. Fan-out
/// (wait-all) and single or sequential activities never set the flag.
///
/// # The eager task
///
/// [`RunDrain::eager`] is the task that the cycle transaction started. It is
/// the first task that a claim would take, so its body runs first. See
/// [`eager_start`](crate::eager_start).
///
/// # Errors
///
/// The error of one run is in its [`DrainEnd`], and each other run goes on.
/// The call itself fails only when the connection is closed to each later
/// write, as after a failed sync. It then drops each body.
pub async fn drain_runs(
    conn: &mut Connection,
    setup: DrainSetup<'_>,
    runs: Vec<RunDrain<'_>>,
) -> SqliteResult<Vec<Drained>> {
    let cell = ConnCell::new(conn);
    let floor = Floor {
        cell: &cell,
        setup,
        slots: Semaphore::new(setup.slots.max(1)),
        lanes: AtomicUsize::new(0),
        bodies: AtomicUsize::new(0),
        body_ended: Notify::new(),
        yielding: AtomicUsize::new(0),
        time: DrainTime::default(),
    };
    let mut ending = SyncOnDrop {
        cell: &cell,
        sync: setup.sync,
        armed: true,
    };
    // An eager task is `RUNNING` already, so its body gets its slot before
    // any claim can take it.
    let runs = runs
        .into_iter()
        .map(|run| {
            let slot = run
                .eager
                .as_ref()
                .and_then(|_| floor.slots.try_acquire().ok());
            (run, slot)
        })
        .collect::<Vec<_>>();
    let drains = runs.into_iter().map(|(run, slot)| {
        Box::pin(async {
            let began = std::time::Instant::now();
            let end = drain_run(&floor, run, slot).await;
            let elapsed = began.elapsed();
            Drained { end, elapsed }
        })
    });
    let mut drains = futures::future::join_all(drains);
    let mut retry: Option<Pin<Box<tokio::time::Sleep>>> = None;
    let mut turn = |cx: &mut std::task::Context<'_>| {
        if let Poll::Ready(drained) = Pin::new(&mut drains).poll(cx) {
            return Poll::Ready(Ok(drained));
        }
        // Each lane waits for a body now. So no result stays unsynced while
        // the drive waits. A lane that only yielded continues at once.
        let waits = floor.yielding.load(Ordering::Acquire) == 0;
        let due = (waits && setup.sync.is_unsynced()) || setup.sync.is_overdue();
        if !due {
            retry = None;
        } else if retry
            .as_mut()
            .is_none_or(|at| at.as_mut().poll(cx).is_ready())
        {
            retry = None;
            match cell.with(|conn| setup.sync.try_barrier(conn)) {
                Ok(true) => {}
                // Another writer holds the file, so the bodies go on.
                Ok(false) => retry = later(cx),
                Err(error) => return Poll::Ready(Err(error)),
            }
        }
        Poll::Pending
    };
    let drained = std::future::poll_fn(|cx| floor.time.poll(|| turn(cx))).await;
    // The results can share the sync of the next decision.
    ending.armed = false;
    drained
}

/// The time between two tries of a barrier that another writer blocks.
const BARRIER_RETRY: std::time::Duration = std::time::Duration::from_secs(1);

/// A timer that wakes the drain for its next barrier. `None` with no Tokio
/// timer. The next turn of a body then tries again.
fn later(cx: &mut std::task::Context<'_>) -> Option<Pin<Box<tokio::time::Sleep>>> {
    tokio::runtime::Handle::try_current().ok()?;
    let sleep = std::panic::catch_unwind(|| tokio::time::sleep(BARRIER_RETRY)).ok()?;
    let mut sleep = Box::pin(sleep);
    // The first poll registers the waker.
    let _ = sleep.as_mut().poll(cx);
    Some(sleep)
}

/// Syncs the file when a drain is dropped.
///
/// The caller of a drive can drop it, for example in a `select!`. It can then
/// read a result through the same runtime. So the result must be durable.
struct SyncOnDrop<'a, 'c> {
    cell: &'a ConnCell<'c>,
    sync: &'a CommitSync,
    armed: bool,
}

impl Drop for SyncOnDrop<'_, '_> {
    fn drop(&mut self) {
        if self.armed
            && let Err(error) = self.cell.with(|conn| self.sync.barrier(conn))
        {
            tracing::warn!(%error, "the results of a dropped drive were not synced");
        }
    }
}

/// Run the lanes of one run until no task is ready, or its deadline passes.
async fn drain_run(
    floor: &Floor<'_, '_>,
    run: RunDrain<'_>,
    slot: Option<SemaphorePermit<'_>>,
) -> DrainEnd {
    let RunDrain {
        exec_id,
        owner,
        now,
        settle_after_first_terminal,
        eager,
        deadline_at,
        recheck,
    } = run;
    let lanes = match floor.cell.with(|conn| {
        if recheck && store::execution_state(conn, exec_id)? != "RUNNING" {
            return Ok(0);
        }
        let alone = eager.as_ref().is_some_and(|eager| eager.alone);
        if floor.setup.slots < 2 || settle_after_first_terminal || alone {
            return Ok(1);
        }
        let ready = queue::ready_lanes(conn, exec_id, now, floor.setup.slots)?;
        Ok(ready.map_or(1, |ready| {
            (ready + usize::from(eager.is_some())).clamp(1, floor.setup.slots)
        }))
    }) {
        Ok(0) => return DrainEnd::Ended(Ok(false)),
        Ok(lanes) => lanes,
        Err(error) => return DrainEnd::Ended(Err(error)),
    };
    let run = LaneRun {
        exec_id,
        owner,
        now,
        settle_after_first_terminal,
        failed: AtomicBool::new(false),
        blocked: Mutex::new(None),
        scouted: AtomicBool::new(false),
        next_scout: Notify::new(),
    };
    let drain = run_lanes(floor, &run, lanes, (eager, slot));
    let Some(at) = deadline_at else {
        return DrainEnd::Ended(drain.await);
    };
    // A deadline that passed in the apply leaves no budget.
    let left = at
        .saturating_sub((floor.setup.failure_now)())
        .max(0)
        .unsigned_abs();
    within_budget(drain, std::time::Duration::from_millis(left))
        .await
        .map_or(DrainEnd::PastDeadline, DrainEnd::Ended)
}

/// Run `lanes` lanes of `run`. The first one takes the eager task.
async fn run_lanes(
    floor: &Floor<'_, '_>,
    run: &LaneRun<'_>,
    lanes: usize,
    (eager, slot): (Option<Box<EagerTask>>, Option<SemaphorePermit<'_>>),
) -> SqliteResult<bool> {
    let first = lane(floor, run, (eager, slot), false);
    if lanes == 1 {
        return first.await;
    }
    let first: Pin<Box<dyn Future<Output = SqliteResult<bool>> + Send + '_>> = Box::pin(first);
    let others = (1..lanes).map(|_| {
        // The first lane of each run asks for a slot before the second lane
        // of any run. So one wide fan-out does not take every slot.
        Box::pin(lane(floor, run, (None, None), true)) as _
    });
    let ended = futures::future::join_all(std::iter::once(first).chain(others)).await;
    ended
        .into_iter()
        .try_fold(false, |produced, lane| Ok(lane? || produced))
}

/// One lane of `run`. `late` gives up the first turn.
async fn lane(
    floor: &Floor<'_, '_>,
    run: &LaneRun<'_>,
    (eager, slot): (Option<Box<EagerTask>>, Option<SemaphorePermit<'_>>),
    late: bool,
) -> SqliteResult<bool> {
    let _lane = Leave::enter(&floor.lanes);
    if late {
        // This lane counts only from its first poll, so the yield is not
        // conditional on another lane here.
        floor.give_turn().await;
    }
    let produced = drain_lane(floor, run, eager, slot).await;
    if produced.is_err() {
        run.failed.store(true, Ordering::Release);
        // The scout of the run must see it.
        floor.body_ended.notify_waiters();
    }
    run.wake_next();
    produced
}
