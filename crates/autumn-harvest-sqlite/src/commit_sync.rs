//! When a commit of the drive reaches the disk.
//!
//! A commit at `synchronous = FULL` waits for an fsync. On a local disk that
//! wait is most of the time of a short run. The drive does not need each
//! commit on the disk at once. It needs each commit on the disk before
//! something outside the file can depend on it.
//!
//! # The rule
//!
//! The drive leaves two kinds of commit unsynced. Each other commit stays at
//! `FULL`.
//!
//! - [`Relaxed::Result`]: the result of an activity, a fired timer, and the
//!   first-cycle marker of a run. A power loss runs the body again, or fires
//!   the timer again. Bodies are at-least-once already. The marker guards
//!   only a counter of this process.
//! - [`Relaxed::Decision`]: the commands of a cycle that suspends, while
//!   another run of the same pass decides after it.
//!
//! The WAL is one sequence. So a later sync makes each earlier commit
//! durable, and a power loss drops only the newest commits. The order inside
//! the file never changes. These are the points that need a sync:
//!
//! 1. Before an activity body runs, each decision is durable. Else the run
//!    could decide again after a power loss. The body would then run under an
//!    activity id, and so an idempotency key, that no history holds.
//! 2. Before the drive waits for a body, each result is durable. So a long
//!    body never keeps the result of another body at risk.
//! 3. Before a public drive call returns, each commit is durable. So no
//!    caller acts on a commit that a power loss can drop.
//!
//! The end of a run, a start, a signal and each other command stay at
//! `FULL`. So does a decision that another party can see, see
//! [`stays_in_the_run`]. So an observer never sees the end of a run that can
//! vanish. It can see the progress of a live run before it is durable, for up
//! to [`MAX_UNSYNCED`], or for one body that blocks its thread.
//!
//! # The barrier
//!
//! [`CommitSync::barrier`] writes one row at `FULL`. An empty transaction is
//! no barrier, because `SQLite` syncs only a commit that wrote a page. The
//! write also passes the commit hook, so a closed write fence refuses the
//! barrier, and the body behind it never runs. Most barriers cost nothing:
//! any `FULL` commit that wrote a page already did the work.
//!
//! # A failed sync
//!
//! A failed sync of one `FULL` commit rolls that commit back. It cannot roll
//! back the unsynced commits before it. The kernel can also report such a
//! failure once and then report success. So a failure while a commit is
//! unsynced is final: [`Refusal`] refuses each later commit of the runtime.
//!
//! No call site has to report a failure. Each `SQLite` error of the crate
//! becomes a [`SqliteError`] through one conversion, and that conversion
//! counts the failed writes and syncs of the process. The commit hook
//! compares the count with its value at the first unsynced commit. So an
//! error that only a log line names closes the file too. The count does not
//! name a file. A failure on another file of the process can thus close this
//! one, which is the safe side.
//!
//! A claim is unsynced too. No barrier covers it, because an open undoes it.
//! But a failed sync can drop its pages, and each later commit would then
//! follow a hole in the WAL. So the count guards a claim as well.
//!
//! After a failed sync the page cache can still hold commits that the disk
//! does not. So [`CommitSync::group`] first moves the WAL into the database
//! file. That writes and syncs each page again, so a new open does not build
//! on a commit that only the cache holds.
//!
//! # Where it applies
//!
//! Only a WAL file that `SQLite` itself checkpoints groups its syncs. A
//! replicated file, a file under an ownership epoch, an in-memory database
//! and another journal mode sync each commit, as
//! [`ClaimSync`](crate::worker::ClaimSync) describes.

use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU8, AtomicU64, Ordering};
use std::time::{Duration, Instant};

use autumn_harvest::WorkflowCommand;
use rusqlite::{Connection, ErrorCode, ffi};

use crate::error::{SqliteError, SqliteResult};

/// The longest time that a commit stays unsynced while the drive has work.
///
/// A run of short bodies shares one sync for this time. A sync takes from
/// 0.1 ms to a few milliseconds, so the span holds many bodies and few syncs.
pub const MAX_UNSYNCED: Duration = Duration::from_millis(20);

/// The WAL frames that start a checkpoint, as `SQLite` sets by default.
const CHECKPOINT_FRAMES: i32 = 1000;

/// Write the barrier row. The value always changes, so the commit always
/// writes a page.
const BARRIER_SQL: &str = "INSERT INTO harvest_sync_barrier (id, n) VALUES (1, 1) \
     ON CONFLICT (id) DO UPDATE SET n = n + 1";

/// What an unsynced commit holds.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Relaxed {
    /// A claim. An open undoes it, so it never needs a sync of its own. See
    /// [`ClaimSync`](crate::worker::ClaimSync).
    Claim,
    /// The result of an activity, a fired timer, or a first-cycle marker.
    Result,
    /// The commands of a cycle that suspends.
    Decision,
}

/// The level of the next commit, as the WAL hook reads it.
const LEVEL_FULL: u8 = 0;
const LEVEL_CLAIM: u8 = 1;
const LEVEL_RESULT: u8 = 2;
const LEVEL_DECISION: u8 = 3;

impl Relaxed {
    const fn level(self) -> u8 {
        match self {
            Self::Claim => LEVEL_CLAIM,
            Self::Result => LEVEL_RESULT,
            Self::Decision => LEVEL_DECISION,
        }
    }
}

/// Whether a decision with `commands` changes only its own run.
///
/// A reader, another run or another file can act on any other command at
/// once. Examples are a progress chunk, a child start and the cancel of a
/// race loser. Such a decision keeps its own sync. A new command does too,
/// until this list names it.
pub fn stays_in_the_run(commands: &[WorkflowCommand]) -> bool {
    commands.iter().all(|command| {
        matches!(
            command,
            WorkflowCommand::ScheduleActivity { .. }
                | WorkflowCommand::WaitForActivity { .. }
                | WorkflowCommand::RunLocalActivity { .. }
                | WorkflowCommand::StartTimer { .. }
                | WorkflowCommand::ArmTimer { .. }
                | WorkflowCommand::CancelTimer { .. }
                | WorkflowCommand::WaitForSignal { .. }
                | WorkflowCommand::RecordMarker { .. }
                | WorkflowCommand::RecordSideEffect { .. }
                | WorkflowCommand::RecordLog { .. }
                | WorkflowCommand::SetCurrentDetails { .. }
                | WorkflowCommand::UpsertSearchAttributes { .. }
        )
    })
}

/// Read or change the count of the failed writes and syncs of the process.
#[cfg(not(test))]
fn with_io_faults<T>(read: impl FnOnce(&AtomicU64) -> T) -> T {
    static FAULTS: AtomicU64 = AtomicU64::new(0);
    read(&FAULTS)
}

/// As above, for one thread. Tests share a process, so a fault that one test
/// makes must not close the file of another one.
#[cfg(test)]
fn with_io_faults<T>(read: impl FnOnce(&AtomicU64) -> T) -> T {
    thread_local! {
        static FAULTS: AtomicU64 = const { AtomicU64::new(0) };
    }
    FAULTS.with(read)
}

/// The failed writes and syncs of the process so far.
fn io_faults() -> u64 {
    with_io_faults(|faults| faults.load(Ordering::Acquire))
}

/// Count `error` when it is a failed write or a failed sync.
///
/// The conversion into [`SqliteError`] calls it, see the module docs.
pub fn count_io_fault(error: &rusqlite::Error) {
    if let rusqlite::Error::SqliteFailure(failure, _) = error
        && matches!(
            failure.extended_code,
            ffi::SQLITE_IOERR_FSYNC | ffi::SQLITE_IOERR_DIR_FSYNC | ffi::SQLITE_IOERR_WRITE
        )
    {
        with_io_faults(|faults| faults.fetch_add(1, Ordering::AcqRel));
    }
}

/// What runs after each synced commit. Only a test sets it.
#[cfg(not(test))]
#[derive(Default)]
struct SyncedHook {}

#[cfg(not(test))]
impl SyncedHook {
    #[allow(clippy::unused_self)] // the test twin reads itself
    const fn run(&self) {}
}

#[cfg(test)]
#[derive(Default)]
struct SyncedHook(std::sync::Mutex<Option<Box<dyn FnMut() + Send>>>);

#[cfg(test)]
impl SyncedHook {
    fn run(&self) {
        if let Some(run) = self.0.lock().expect("the test hook").as_mut() {
            run();
        }
    }
}

/// Whether a connection refuses each later commit. Its commit hook asks it.
#[derive(Debug, Default)]
pub struct Refusal {
    /// Set at the first refusal. It never clears.
    refused: AtomicBool,
    /// 0 when each commit is synced, a claim too. Else 1 more than the count
    /// of [`io_faults`] at the first unsynced commit.
    at_risk: AtomicU64,
}

impl Refusal {
    /// Refuse each commit from now on.
    pub fn close(&self) {
        self.refused.store(true, Ordering::Release);
    }

    /// Whether the connection refuses a commit now. A write or a sync that
    /// failed over an unsynced commit closes it.
    pub fn refuses(&self) -> bool {
        if self.refused.load(Ordering::Acquire) {
            return true;
        }
        let at_risk = self.at_risk.load(Ordering::Acquire);
        if at_risk == 0 || at_risk == io_faults() + 1 {
            return false;
        }
        self.close();
        tracing::error!(
            "a write or a sync failed while a commit of the Harvest file was not synced; \
             the runtime refuses each later write, so open the file again"
        );
        true
    }
}

/// The sync state of one runtime connection. A clone shares the state.
#[derive(Clone)]
pub struct CommitSync {
    inner: Arc<Inner>,
}

struct Inner {
    /// Whether the file groups its syncs.
    grouped: bool,
    /// The level of the commits that run now.
    level: AtomicU8,
    /// Set by an unsynced result and by an unsynced decision. A claim never
    /// needs its sync, so it does not set it. A synced commit clears it.
    waits: AtomicBool,
    /// Set by an unsynced decision. A synced commit clears it.
    decision: AtomicBool,
    /// The time of the oldest unsynced commit, in microseconds after `base`.
    since: AtomicU64,
    base: Instant,
    /// What the commit hook of the connection asks. It also holds whether a
    /// commit is unsynced.
    refusal: Arc<Refusal>,
    on_synced: SyncedHook,
}

impl CommitSync {
    /// The state of a connection that syncs each commit.
    pub fn each_commit() -> &'static Self {
        static EACH_COMMIT: std::sync::LazyLock<CommitSync> =
            std::sync::LazyLock::new(|| CommitSync::new(false, Arc::default()));
        &EACH_COMMIT
    }

    fn new(grouped: bool, refusal: Arc<Refusal>) -> Self {
        Self {
            inner: Arc::new(Inner {
                grouped,
                level: AtomicU8::new(LEVEL_FULL),
                waits: AtomicBool::new(false),
                decision: AtomicBool::new(false),
                since: AtomicU64::new(0),
                base: Instant::now(),
                refusal,
                on_synced: SyncedHook::default(),
            }),
        }
    }

    /// Group the syncs of `conn` from now on.
    ///
    /// The WAL hook runs after each commit that wrote a page. It records what
    /// that commit left unsynced. It takes the place of the default hook of
    /// `SQLite`, so it also starts the checkpoint. The default hook drops the
    /// error of a checkpoint, and that error can be the only report of a lost
    /// commit.
    ///
    /// It first runs a checkpoint, because the WAL can hold commits that an
    /// earlier process failed to sync. A reader with an old snapshot can keep
    /// a part of the WAL. A later checkpoint then moves that part.
    ///
    /// `refusal` is what the commit hook of `conn` asks.
    ///
    /// # Errors
    ///
    /// Returns an error when the checkpoint fails, or `SQLite` refuses the
    /// hook.
    pub fn group(conn: &mut Connection, refusal: Arc<Refusal>) -> SqliteResult<Self> {
        conn.query_row("PRAGMA wal_checkpoint(PASSIVE)", [], |_| Ok(()))?;
        let sync = Self::new(true, refusal);
        let state = sync.clone();
        conn.wal_hook(Some(move |wal: &mut rusqlite::hooks::Wal, frames| {
            state.committed();
            if frames >= CHECKPOINT_FRAMES
                && let Err(error) = wal.checkpoint()
            {
                Self::checkpoint_failed(&error);
            }
            // An error here would report a commit that landed as failed.
            Ok(())
        }))?;
        Ok(sync)
    }

    /// Whether the file groups its syncs.
    #[cfg(test)]
    pub fn grouped(&self) -> bool {
        self.inner.grouped
    }

    /// Record a commit that wrote a page at the level of now.
    fn committed(&self) {
        let inner = &self.inner;
        let level = inner.level.load(Ordering::Acquire);
        if level == LEVEL_FULL {
            inner.refusal.at_risk.store(0, Ordering::Release);
            inner.waits.store(false, Ordering::Release);
            inner.decision.store(false, Ordering::Release);
            inner.on_synced.run();
            return;
        }
        // A failed sync drops the pages of a claim too. Each later commit
        // would then follow a hole in the WAL.
        if inner.refusal.at_risk.load(Ordering::Acquire) == 0 {
            let at_risk = io_faults() + 1;
            inner.refusal.at_risk.store(at_risk, Ordering::Release);
        }
        if level == LEVEL_CLAIM {
            return;
        }
        if !inner.waits.swap(true, Ordering::AcqRel) {
            inner.since.store(self.elapsed(), Ordering::Release);
        }
        if level == LEVEL_DECISION {
            inner.decision.store(true, Ordering::Release);
        }
    }

    fn elapsed(&self) -> u64 {
        u64::try_from(self.inner.base.elapsed().as_micros()).unwrap_or(u64::MAX)
    }

    /// Whether a result or a decision waits for its sync.
    pub fn is_unsynced(&self) -> bool {
        self.inner.waits.load(Ordering::Acquire)
    }

    /// Whether a commit waits for its sync for longer than
    /// [`MAX_UNSYNCED`].
    pub fn is_overdue(&self) -> bool {
        let limit = u64::try_from(MAX_UNSYNCED.as_micros()).unwrap_or(u64::MAX);
        self.is_unsynced()
            && self
                .elapsed()
                .saturating_sub(self.inner.since.load(Ordering::Acquire))
                >= limit
    }

    /// Whether a failed sync, or the write fence, closed the connection to
    /// each later write.
    pub fn is_closed(&self) -> bool {
        self.inner.refusal.refuses()
    }

    /// Leave the commits of `conn` unsynced until the guard ends.
    ///
    /// A file that does not group its syncs keeps `FULL` for a result and
    /// for a decision. Call it only with no transaction open, because
    /// `SQLite` refuses a level change inside one.
    ///
    /// # Errors
    ///
    /// Returns an error when `SQLite` refuses the level.
    pub fn relax<'c>(
        &'c self,
        conn: &'c mut Connection,
        kind: Relaxed,
    ) -> SqliteResult<RelaxedSync<'c>> {
        let relaxed = self.inner.grouped || kind == Relaxed::Claim;
        if relaxed {
            conn.execute_batch("PRAGMA synchronous = NORMAL")?;
            self.inner.level.store(kind.level(), Ordering::Release);
        }
        Ok(RelaxedSync {
            sync: self,
            conn,
            restored: !relaxed,
        })
    }

    /// Make each earlier commit of the file durable.
    ///
    /// It writes only when a commit waits for its sync. So an idle drive
    /// writes nothing.
    ///
    /// # Errors
    ///
    /// Returns an error when the sync failed or the write fence refused it.
    /// A failed sync is final, see the module docs.
    pub fn barrier(&self, conn: &Connection) -> SqliteResult<()> {
        if !self.is_unsynced() {
            return Ok(());
        }
        conn.prepare_cached(BARRIER_SQL)?.execute([])?;
        Ok(())
    }

    /// As [`barrier`](Self::barrier), for a commit that can wait longer.
    ///
    /// Another writer can hold the file, or the disk can be full. Nothing is
    /// lost then, so the commits stay unsynced and a later barrier covers
    /// them. Returns whether each commit is durable.
    ///
    /// # Errors
    ///
    /// Returns an error when the connection is closed to each later write.
    pub fn try_barrier(&self, conn: &Connection) -> SqliteResult<bool> {
        match self.barrier(conn) {
            Ok(()) => Ok(true),
            Err(SqliteError::Sqlite(error))
                if matches!(
                    error.sqlite_error_code(),
                    Some(ErrorCode::DatabaseBusy | ErrorCode::DatabaseLocked | ErrorCode::DiskFull)
                ) =>
            {
                tracing::warn!(%error, "the last commits of a Harvest file wait for their sync");
                Ok(false)
            }
            Err(error) => Err(error),
        }
    }

    /// The barrier that an activity body needs before it starts.
    ///
    /// Each decision must be durable first. A result may wait, but for no
    /// longer than [`MAX_UNSYNCED`].
    ///
    /// # Errors
    ///
    /// As [`barrier`](Self::barrier).
    pub fn before_body(&self, conn: &Connection) -> SqliteResult<()> {
        if self.inner.decision.load(Ordering::Acquire) || self.is_overdue() {
            return self.barrier(conn);
        }
        Ok(())
    }

    /// A checkpoint that another connection blocks is retried at the next
    /// commit. A failed sync of the WAL is a failed barrier.
    fn checkpoint_failed(error: &rusqlite::Error) {
        count_io_fault(error);
        if error.sqlite_error_code() != Some(ErrorCode::DatabaseBusy) {
            tracing::warn!(%error, "a checkpoint of the Harvest file failed");
        }
    }

    /// Run `run` after each synced commit, before the commit returns.
    #[cfg(test)]
    pub fn on_synced(&self, run: impl FnMut() + Send + 'static) {
        *self.inner.on_synced.0.lock().expect("the test hook") = Some(Box::new(run));
    }
}

/// A connection whose commits are not synced until [`restore`](Self::restore).
///
/// `PRAGMA synchronous` takes effect when it compiles, so each change is a
/// new statement and never a cached one.
pub struct RelaxedSync<'c> {
    sync: &'c CommitSync,
    /// The connection. Run the transaction on it.
    pub conn: &'c mut Connection,
    restored: bool,
}

impl<'c> RelaxedSync<'c> {
    /// A guard that changes nothing: each commit of `conn` stays synced.
    pub const fn synced(sync: &'c CommitSync, conn: &'c mut Connection) -> Self {
        Self {
            sync,
            conn,
            restored: true,
        }
    }

    /// Sync each later commit again.
    ///
    /// # Errors
    ///
    /// Returns an error when `SQLite` refuses the level.
    pub fn restore(mut self) -> SqliteResult<()> {
        self.restore_level()
    }

    fn restore_level(&mut self) -> SqliteResult<()> {
        if !self.restored {
            self.conn.execute_batch("PRAGMA synchronous = FULL")?;
            self.sync.inner.level.store(LEVEL_FULL, Ordering::Release);
            self.restored = true;
        }
        Ok(())
    }
}

impl Drop for RelaxedSync<'_> {
    /// An unwind or a failed [`restore`](Self::restore) must not leave later
    /// commits without a sync.
    fn drop(&mut self) {
        if let Err(error) = self.restore_level() {
            tracing::error!(%error, "the commit sync level was not restored");
        }
    }
}
