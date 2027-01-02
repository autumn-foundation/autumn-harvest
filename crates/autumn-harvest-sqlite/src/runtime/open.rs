//! Opening the database and the runtime knobs.

use std::collections::{BTreeMap, HashMap, HashSet};
use std::path::Path;
use std::sync::Arc;

use autumn_harvest::WorkflowHistoryPolicy;
use autumn_harvest::builder::DEFAULT_MAX_WORKFLOW_PAUSE_DURATION;
use autumn_harvest::context::{SharedState, empty_shared_state};
use jiff::Timestamp;
use rusqlite::Connection;
use rusqlite::config::DbConfig;

use crate::commit_sync::CommitSync;
use crate::error::SqliteResult;
use crate::history_cache::{DEFAULT_HISTORY_CACHE_BYTES, HistoryCache};
use crate::lock::WriterLock;
use crate::query::DEFAULT_QUERY_TIMEOUT;
use crate::worker::ClaimSync;
use crate::{lock, queue, schema};

use super::outcome::{STATEMENT_CACHE_CAPACITY, UPDATE_TIMEOUT};
use super::{Checkpointer, SqliteRuntime};

/// How often a slot file with a pending external request wakes for its
/// relay, in milliseconds. The Postgres outbox sweeps on each tick of its
/// timeout scanner, which follows the poll interval of the worker.
const OUTBOX_RECHECK_MS: i64 = 1_000;

impl SqliteRuntime {
    /// Open (creating if absent) the `SQLite` database at `path`.
    ///
    /// The open applies the schema idempotently. It reclaims any orphaned
    /// `RUNNING` task from a previous process (crash recovery; makes activities
    /// at-least-once).
    ///
    /// The open first takes the single-writer lock, `<path>.lock` (issue
    /// #1834). It fails fast when another runtime holds that lock. It fails
    /// before any pragma, schema step or reclaim, so it changes nothing.
    ///
    /// # Errors
    ///
    /// Returns [`SqliteError::DatabaseLocked`](crate::SqliteError::DatabaseLocked) if another process or runtime
    /// has the file open. Returns [`SqliteError::Io`](crate::SqliteError::Io) if the lock file cannot
    /// be opened. Returns [`SqliteError::Sqlite`](crate::SqliteError::Sqlite) if the file cannot be
    /// opened, the schema cannot be applied, or the orphan reclaim fails.
    pub fn open(path: impl AsRef<Path>) -> SqliteResult<Self> {
        let conn = Connection::open(path.as_ref())?;
        let writer_lock = lock::acquire(&conn, path.as_ref())?;
        Self::from_connection(conn, writer_lock, Checkpointer::Sqlite, None)
    }

    /// As [`open`](Self::open), for a file that an external replicator ships.
    ///
    /// The connection sets `wal_autocheckpoint = 0` before any other
    /// statement, so the runtime never checkpoints the file. The replicator
    /// copies the main file as a base for the shipped WAL frames. A second
    /// checkpointer would change that file behind it. `SQLite` still
    /// checkpoints when the last connection closes, so the replicator keeps
    /// a connection open while it ships.
    ///
    /// # Errors
    ///
    /// As [`open`](Self::open).
    pub fn open_replicated(path: impl AsRef<Path>) -> SqliteResult<Self> {
        let conn = Connection::open(path.as_ref())?;
        let writer_lock = lock::acquire(&conn, path.as_ref())?;
        Self::from_connection(conn, writer_lock, Checkpointer::External, None)
    }

    /// As [`open`](Self::open), behind a write fence. See
    /// [`fence`](crate::fence).
    ///
    /// The commit hook goes in before the first write, so the schema step,
    /// the migration and the open reclaim pass through it. When the fence
    /// names an epoch, the open refuses a file that records a newer one,
    /// before any write. It then records its own epoch in the file. It
    /// never lowers the recorded epoch.
    ///
    /// ```rust,ignore
    /// let fence: Arc<dyn WriteFence> = Arc::new(MyLease::new(epoch));
    /// let mut rt = SqliteRuntime::open_fenced(&path, fence)?;
    /// ```
    ///
    /// # Errors
    ///
    /// As [`open`](Self::open). Returns
    /// [`SqliteError::Fenced`](crate::SqliteError::Fenced) when the fence is
    /// closed, or when the file records a newer epoch.
    pub fn open_fenced(
        path: impl AsRef<Path>,
        fence: Arc<dyn crate::fence::WriteFence>,
    ) -> SqliteResult<Self> {
        Self::open_fenced_with(path.as_ref(), fence, Checkpointer::Sqlite)
    }

    /// As [`open_fenced`](Self::open_fenced), for a file that an external
    /// replicator ships. See [`open_replicated`](Self::open_replicated).
    ///
    /// # Errors
    ///
    /// As [`open_fenced`](Self::open_fenced).
    pub fn open_replicated_fenced(
        path: impl AsRef<Path>,
        fence: Arc<dyn crate::fence::WriteFence>,
    ) -> SqliteResult<Self> {
        Self::open_fenced_with(path.as_ref(), fence, Checkpointer::External)
    }

    fn open_fenced_with(
        path: &Path,
        fence: Arc<dyn crate::fence::WriteFence>,
        checkpointer: Checkpointer,
    ) -> SqliteResult<Self> {
        let mut conn = Connection::open(path)?;
        let writer_lock = lock::acquire(&conn, path)?;
        // The checks before the runtime exists release the lock on a refusal.
        let checked = crate::fence::install(&mut conn, fence).and_then(|state| {
            if let Some(epoch) = state.epoch() {
                let stamped = crate::fleet_epoch::read_on(&conn)?;
                if stamped > epoch {
                    return Err(crate::fence::newer_epoch(stamped, epoch));
                }
            }
            Ok(state)
        });
        let state = match checked {
            Ok(state) => state,
            Err(error) => {
                if let Some(lock) = &writer_lock {
                    lock.release(&conn);
                }
                return Err(error);
            }
        };
        let epoch = state.epoch();
        let runtime = Self::from_connection(conn, writer_lock, checkpointer, Some(state))?;
        if let Some(epoch) = epoch {
            runtime.raise_fleet_epoch(epoch)?;
        }
        crate::fleet_epoch::clear_unfenced_on(&runtime.conn)?;
        Ok(runtime)
    }

    /// Whether the write fence has refused a commit of this runtime.
    ///
    /// A refusal is final. The runtime then refuses each write with
    /// [`SqliteError::Fenced`](crate::SqliteError::Fenced). Reads still
    /// serve.
    ///
    /// A failed sync closes the runtime in the same way, with a fence or
    /// without one. The sync can lose commits that it was the barrier of, so
    /// no later commit may land on top of them. Open the file again.
    #[must_use]
    pub fn is_fenced(&self) -> bool {
        self.fence
            .as_ref()
            .is_some_and(crate::fence::FenceState::refused)
            || self.commit_sync.is_closed()
    }

    /// Whether a commit of this runtime waits for its sync.
    ///
    /// Each drive syncs its commits before it returns. That sync can fail,
    /// for example on a full disk, and the drive then returns an error. Do
    /// not copy the state of the file to another system while this is `true`,
    /// because a power loss can still drop it. The next commit syncs the file.
    #[must_use]
    pub fn has_unsynced_commits(&self) -> bool {
        self.commit_sync.is_unsynced()
    }

    /// Calls `observe` after each statement that the connection of this
    /// runtime finishes, so an embedder can profile the engine's SQL. A
    /// second call replaces the observer. See
    /// [`statement_trace`](crate::statement_trace).
    ///
    /// # Errors
    ///
    /// Returns [`SqliteError::Sqlite`](crate::SqliteError::Sqlite) when
    /// `SQLite` refuses the trace callback.
    pub fn observe_statements<F>(&mut self, observe: F) -> SqliteResult<()>
    where
        F: FnMut(&crate::StatementTrace<'_>) + Send + 'static,
    {
        crate::statement_trace::observe(&mut self.conn, observe)
    }

    /// Removes the observer of
    /// [`observe_statements`](Self::observe_statements).
    ///
    /// # Errors
    ///
    /// Returns [`SqliteError::Sqlite`](crate::SqliteError::Sqlite) when
    /// `SQLite` refuses the change.
    pub fn stop_observing_statements(&mut self) -> SqliteResult<()> {
        crate::statement_trace::stop(&mut self.conn)
    }

    /// Claim the file for the fleet slot `slot` under the key name
    /// `key_name`.
    ///
    /// The first claim stores the identity in the file. A later claim of the
    /// same identity changes nothing, and so does a reopen. From the claim
    /// on, each id that the file mints encodes `slot`. Runs that the file
    /// started before keep their ids. See
    /// [`shard_identity`](crate::shard_identity).
    ///
    /// # Errors
    ///
    /// - [`SqliteError::InvalidShardSlot`](crate::SqliteError::InvalidShardSlot)
    ///   for a slot outside 0 to 65534.
    /// - [`SqliteError::ShardMismatch`](crate::SqliteError::ShardMismatch)
    ///   when the file belongs to another slot or key name. The claim
    ///   changes nothing.
    pub fn claim_shard(
        &mut self,
        slot: autumn_harvest::types::ShardId,
        key_name: &str,
    ) -> SqliteResult<()> {
        let identity = crate::shard_identity::claim(&self.conn, slot, key_name)?;
        self.shard_identity = Some(identity);
        Ok(())
    }

    /// The slot identity of the file, or `None` for an unclaimed file.
    #[must_use]
    pub const fn shard_identity(&self) -> Option<&crate::shard_identity::ShardIdentity> {
        self.shard_identity.as_ref()
    }

    /// Set the shard router that plans the workflow id of a start with no
    /// business id. `None` removes it.
    ///
    /// In a claimed file, such a start takes an id that the router hashes to
    /// the slot of the file. A later start that names the id then routes to
    /// this file. The router also reaches the workflow context and each
    /// update handler. So a `Distributed`, `Shard` or `ResidencyKey` child
    /// resolves to a slot, as on a Postgres worker. A child of another slot
    /// gets a row of `harvest_cross_shard_children` in this file, and the
    /// relay of the fleet creates it in its own file. Without a fleet, the
    /// cycle of such a child fails closed and waits.
    pub fn set_shard_router(&mut self, router: Option<autumn_harvest::shard::ShardRouter>) {
        self.shard_router = router;
    }

    /// Set the probe that reads the other files of a slot fleet. `None`
    /// removes it.
    ///
    /// A cross-type continue-as-new asks the probe who holds the target key
    /// in the other files of the fleet. The router of the probe names the
    /// slot of that key, and it does not change how this runtime mints ids.
    /// So the control file of a slot fleet takes a probe too. With a router
    /// and no probe, a continuation into a key of another slot fails closed,
    /// as a Postgres worker with no sharded pool does. See
    /// [`fleet_occupancy`](crate::fleet_occupancy).
    pub fn set_fleet_occupancy(
        &mut self,
        probe: Option<std::sync::Arc<dyn crate::fleet_occupancy::FleetOccupancy>>,
    ) {
        self.fleet_occupancy = probe;
    }

    /// How a start of this runtime mints the ids of a new run.
    pub(super) fn id_mint(&self) -> crate::shard_identity::IdMint<'_> {
        crate::shard_identity::IdMint::new(self.shard_identity.as_ref(), self.shard_router.as_ref())
    }

    /// Record that a fleet host opens this file under `epoch`. It never
    /// lowers the recorded epoch. See [`fleet_epoch`](crate::fleet_epoch).
    ///
    /// # Errors
    ///
    /// Returns [`SqliteError::Sqlite`](crate::SqliteError::Sqlite) when the write fails.
    pub fn raise_fleet_epoch(&self, epoch: u64) -> SqliteResult<()> {
        crate::fleet_epoch::raise_on(&self.conn, epoch)
    }

    /// Mark that an unfenced runtime opens this file after a fenced open.
    /// A file with no epoch gets no mark. The next fenced open removes the
    /// mark. See [`fleet_epoch::opened_unfenced`](crate::fleet_epoch::opened_unfenced).
    ///
    /// # Errors
    ///
    /// Returns [`SqliteError::Sqlite`](crate::SqliteError::Sqlite) when the write fails.
    pub fn mark_unfenced_open(&self) -> SqliteResult<()> {
        crate::fleet_epoch::mark_unfenced_on(&self.conn)
    }

    /// Open a private, in-memory database (each call is a fresh, empty database —
    /// not reopen-safe; use [`open`](Self::open) with a file path for restart
    /// semantics).
    ///
    /// # Errors
    ///
    /// Returns [`SqliteError::Sqlite`](crate::SqliteError::Sqlite) if the in-memory database cannot be
    /// created or the schema cannot be applied.
    pub fn open_in_memory() -> SqliteResult<Self> {
        let conn = Connection::open_in_memory()?;
        let writer_lock = lock::acquire(&conn, Path::new(":memory:"))?;
        Self::from_connection(conn, writer_lock, Checkpointer::Sqlite, None)
    }

    /// Apply the pragmas and the schema, and reclaim orphaned tasks. Returns
    /// how a claim commit reaches the disk.
    fn prepare(conn: &Connection, checkpointer: Checkpointer) -> SqliteResult<ClaimSync> {
        if checkpointer == Checkpointer::External {
            // First, so no later statement of this connection checkpoints.
            conn.execute_batch("PRAGMA wal_autocheckpoint = 0;")?;
        }
        // The drive sends each statement through `prepare_cached`. The default
        // cache holds 16 statements, and one decision cycle uses more. An
        // evicted statement is compiled again, which costs more than its run.
        conn.set_prepared_statement_cache_capacity(STATEMENT_CACHE_CAPACITY);
        // Keep one plan for each cached statement. Without this guarantee
        // `SQLite` reads a bound value while it plans an index range. It then
        // compiles the statement again each time a parameter is bound, even to
        // the same value. A drive binds a run id to each statement, so each
        // cached statement was compiled on each use. The guarantee turns off
        // only the plans that depend on a bound value. This schema has no
        // `ANALYZE` data and binds no `LIKE` pattern, so it has no such plan.
        conn.set_db_config(DbConfig::SQLITE_DBCONFIG_ENABLE_QPSG, true)?;
        // Durability & concurrency posture (issue #1068). This backend claims
        // that a committed transaction survives a crash or power loss. The
        // crash-then-reopen tests depend on it, so set it explicitly instead of
        // leaning on driver defaults:
        // - `synchronous = FULL`: fsync on each COMMIT. A claim that only sets
        //   a task `RUNNING` never needs its sync, see [`ClaimSync`]. Some
        //   commits of a drive share a later sync. The drive syncs them before
        //   an effect depends on them, see
        //   [`commit_sync`](crate::commit_sync).
        // - `journal_mode = WAL`: the idiomatic embedded choice for a single
        //   writer plus an occasional external reader (a monitoring/inspector
        //   connection coexists with the writer without an immediate
        //   `SQLITE_BUSY`). Persisted in the file header; a harmless no-op on an
        //   in-memory database (always "memory"-journalled). The busy handler
        //   does not cover the switch, so [`crate::wal_mode::enter`] retries it.
        // - `busy_timeout = 5000` (ms): a second connection that races the
        //   writer's `BEGIN IMMEDIATE` claim lock retries briefly instead of
        //   failing instantly with `SQLITE_BUSY`.
        conn.execute_batch("PRAGMA busy_timeout = 5000;")?;
        crate::wal_mode::enter(conn)?;
        conn.execute_batch("PRAGMA synchronous = FULL;")?;
        conn.execute_batch(schema::SCHEMA)?;
        conn.execute_batch(schema::APPEND_ONLY_GUARD)?;
        // A sanction row that a crash left would open the guard.
        crate::append_only::clear_leaked(conn)?;
        // The entity state projection (issue #2259), as on Postgres.
        crate::entity_state::install(conn)?;
        // Bring an existing file up to the current shape (issue #1068). The
        // `CREATE TABLE IF NOT EXISTS` above leaves a pre-existing table with its
        // ORIGINAL columns. This additive, idempotent step adds each column
        // introduced since the file was created (e.g. `harvest_tasks`'s freeze
        // columns) before any read or insert touches it. A no-op on a fresh file.
        schema::migrate(conn)?;
        // The outbox of the pending external requests, as on Postgres. Its
        // trigger reads `recorded_at`, so it follows the migration.
        crate::outbox::install(conn)?;
        // Record each run that this connection seals, so the history cache
        // can drop it. The objects are `TEMP`, so the file never holds them.
        conn.execute_batch(super::sealed_runs::INSTALL)?;
        // Record each run that a start supersedes, so the runtime counts it
        // after the commit.
        conn.execute_batch(super::superseded_runs::INSTALL)?;
        // Record each child that a parent-close cascade closes, so the
        // runtime counts it after the commit.
        conn.execute_batch(super::cascade_closed::INSTALL)?;
        // Each append and each replay load goes through the codec functions.
        crate::codec::install_identity(conn)?;
        // Single-server crash recovery. A process that exited without finalizing
        // claimed each task left `RUNNING`. Flip it back to `PENDING` so its body
        // re-runs (at-least-once).
        queue::reclaim_orphaned_running(conn)?;
        // A claim commit can skip its sync only in WAL mode. Another journal
        // mode needs each sync to keep the file consistent. An in-memory
        // database reports `memory` and syncs nothing. A replicator ships
        // WAL frames, and a frame that the file can lose must not reach a
        // replica, so a replicated file keeps each sync.
        let journal_mode: String = conn.query_row("PRAGMA journal_mode", [], |row| row.get(0))?;
        let wal = journal_mode.eq_ignore_ascii_case("wal");
        Ok(if wal && checkpointer == Checkpointer::Sqlite {
            ClaimSync::Deferred
        } else {
            ClaimSync::Full
        })
    }

    /// Group the syncs of `conn` when its file allows it. See
    /// [`commit_sync`](crate::commit_sync).
    ///
    /// The file must defer its claim syncs too, because both need the same
    /// journal. A file under an ownership epoch syncs each commit. Its next
    /// owner can open it on another host, and that host reads only what the
    /// disk holds.
    fn group_syncs(
        conn: &mut Connection,
        claim_sync: ClaimSync,
        fence: Option<&crate::fence::FenceState>,
    ) -> SqliteResult<CommitSync> {
        let owned = fence.is_some_and(|fence| fence.epoch().is_some());
        if claim_sync == ClaimSync::Full || owned {
            return Ok(CommitSync::each_commit().clone());
        }
        let refusal = match fence {
            Some(fence) => fence.refusal(),
            None => crate::fence::install_refusal(conn)?,
        };
        CommitSync::group(conn, refusal)
    }

    fn from_connection(
        mut conn: Connection,
        writer_lock: Option<WriterLock>,
        checkpointer: Checkpointer,
        fence: Option<crate::fence::FenceState>,
    ) -> SqliteResult<Self> {
        // Each transaction takes the write lock when it begins (issue #2469).
        // A second writer, such as the auth store, can share the file. A
        // deferred transaction that reads and then writes would fail at once
        // with `SQLITE_BUSY` or `SQLITE_BUSY_SNAPSHOT` after a write of that
        // writer. An immediate one waits on the busy timeout instead.
        conn.set_transaction_behavior(rusqlite::TransactionBehavior::Immediate);
        // A failed setup builds no runtime, so `Drop` never runs. Release the
        // lock here, or an in-memory owner row would outlive the failed open.
        let prepared = Self::prepare(&conn, checkpointer).and_then(|claim_sync| {
            let identity = crate::shard_identity::read(&conn)?;
            let sync = Self::group_syncs(&mut conn, claim_sync, fence.as_ref())?;
            Ok((claim_sync, sync, identity))
        });
        let (claim_sync, commit_sync, shard_identity) = match prepared {
            Ok(prepared) => prepared,
            Err(err) => {
                if let Some(lock) = &writer_lock {
                    lock.release(&conn);
                }
                return Err(err);
            }
        };
        Ok(Self {
            conn,
            workflows: autumn_harvest::workflow_table::WorkflowTable::new(),
            workflow_policies: super::WorkflowPolicies::default(),
            activities: HashMap::new(),
            update_handlers: HashMap::new(),
            query_handlers: HashMap::new(),
            log_policy: None,
            update_timeout: UPDATE_TIMEOUT,
            workflow_panic_strikes: HashMap::new(),
            workflow_task_timeout:
                autumn_harvest::workflow_task_timeout::DEFAULT_WORKFLOW_TASK_TIMEOUT,
            poison_pill_threshold:
                autumn_harvest::workflow_task_timeout::DEFAULT_POISON_PILL_THRESHOLD,
            workflow_task_timeout_strikes: HashMap::new(),
            quarantined_run: None,
            cycle_watch: None,
            now_fn: Arc::new(Timestamp::now),
            writer_lock,
            fence,
            history_policy: WorkflowHistoryPolicy::default(),
            drive_blocked: HashSet::new(),
            query_timeout: DEFAULT_QUERY_TIMEOUT,
            shared_state: empty_shared_state(),
            workflow_infos: autumn_harvest::workflow_table::WorkflowTable::new(),
            signal_handlers: HashMap::new(),
            schedules_enabled: true,
            dags: BTreeMap::new(),
            local_activities: HashSet::new(),
            claim_sync,
            commit_sync,
            activity_slots: 1,
            drive_slots: 1,
            cycle_mode: super::drains::CycleMode::Whole,
            open_drain: None,
            open_pass: super::drains::OpenPass::default(),
            history_cache: HistoryCache::new(DEFAULT_HISTORY_CACHE_BYTES),
            resident_workflows: true,
            metrics: std::sync::Arc::new(autumn_harvest::telemetry::NoOpMetrics),
            worker_id: uuid::Uuid::new_v4().to_string(),
            max_sessions: u32::MAX,
            worker_labels: std::sync::Arc::default(),
            write_ledger: None,
            write_ledger_stream: autumn_harvest::write_ledger::LEDGER_STREAM,
            eager_activity_start: true,
            cost_hold: None,
            breaker_policies: HashMap::new(),
            breakers: std::sync::Arc::default(),
            activity_input_caps: HashMap::new(),
            max_workflow_pause_duration: DEFAULT_MAX_WORKFLOW_PAUSE_DURATION,
            run_ceilings: super::RunCeilings::default(),
            start_idempotency_window_ms: super::start::window_ms(
                autumn_harvest::start_idempotency::DEFAULT_START_IDEMPOTENCY_WINDOW,
            ),
            payload_offloader: None,
            payload_ref_scope: None,
            payload_scope_off_logged: false,
            payload_codecs: autumn_harvest::payload_codec::PayloadCodecs::default(),
            codec_column_cursor: crate::codec_rotation::ColumnCursor::default(),
            codec_rotation_batch_size: autumn_harvest::codec_rotation::CODEC_ROTATION_DEFAULT_BATCH,
            relay_cursor: std::cell::Cell::new(None),
            cross_slot_cursor: std::cell::RefCell::new(None),
            shard_identity,
            shard_router: None,
            fleet_occupancy: None,
            gate_store: None,
            load_shedder: None,
            gates_gauge_at: None,
            dlq_gauge_at: None,
            rate_gauge_at: None,
            rate_gauge_seat: super::rate_gauges::GaugeSeat::alone(),
            progress_sink: None,
            change_notes: crate::change_notes::Recording::Off,
            callback_config: None,
            served_queues: None,
            worker_build: String::new(),
            task_outcomes: None,
            remote_decisions: super::remote_decisions::Decisions::default(),
        })
    }

    /// Install a controllable wall-clock source for the public drivers
    /// ([`run_until_blocked`](Self::run_until_blocked) /
    /// [`poll_once`](Self::poll_once) / [`run_until_idle`](Self::run_until_idle)),
    /// which read it **once per decision cycle**. A deterministic-test seam only;
    /// production uses the [`Timestamp::now`] default. Prefer the `_as_of` drivers for
    /// a caller-fixed single timestamp. Use this to assert that the *public* path
    /// re-reads the clock per cycle. For example, an advancing clock proves that a
    /// post-activity timer arms at its true, later instant.
    #[doc(hidden)]
    pub fn set_clock(&mut self, now_fn: impl Fn() -> Timestamp + Send + Sync + 'static) {
        self.now_fn = std::sync::Arc::new(now_fn);
    }

    /// Turn the firing of schedules on or off (issue #2471). It is on by
    /// default.
    ///
    /// While it is off, no drive fires a due slot. The rows stay, and a due
    /// slot stays due. So the next drive after a switch on fires it once.
    /// The schedule admin calls still work, and a trigger still starts a run.
    /// The SQLite plugin sets it from `harvest.scheduler_enabled`.
    pub const fn set_schedules_enabled(&mut self, enabled: bool) {
        self.schedules_enabled = enabled;
    }

    /// The earliest time, in epoch milliseconds, at which a drive has due
    /// work. `None` when nothing is due at a known time.
    ///
    /// A fleet host opens a closed tenant at this time. These are the
    /// sources:
    ///
    /// - the unfired timers and pending activity retries of running runs;
    /// - the deadlines and backoffs of running runs;
    /// - the end of the pause ceiling of each paused run;
    /// - the slots of unpaused schedules;
    /// - the recheck of a cost hold, while it holds a ready task.
    ///
    /// A slot counts only while schedules are on. A backoff counts only
    /// while it is in the future. See
    /// [`next_wake_since`](Self::next_wake_since) for a backoff that ended
    /// after the last drive.
    ///
    /// ```rust,ignore
    /// let mut rt = SqliteRuntime::open(&path)?;
    /// rt.start_workflow("nap_then_mail", json!(5))?;
    /// rt.poll_once().await?;
    /// assert!(rt.next_wake_at()?.is_some());
    /// ```
    ///
    /// # Errors
    ///
    /// Returns [`SqliteError::Sqlite`](crate::SqliteError::Sqlite) when the read fails.
    pub fn next_wake_at(&self) -> SqliteResult<Option<i64>> {
        self.next_wake_since((self.now_fn)().as_millisecond())
    }

    /// As [`next_wake_at`](Self::next_wake_at), for a caller that knows
    /// when the last drive started, in epoch milliseconds.
    ///
    /// A backoff that ended after `consumed` still counts: no drive has
    /// started its run yet. A driver that stops between two drives passes
    /// the start of the last one, so it keeps such a deadline.
    ///
    /// # Errors
    ///
    /// Returns [`SqliteError::Sqlite`](crate::SqliteError::Sqlite) when the read fails.
    pub fn next_wake_since(&self, consumed: i64) -> SqliteResult<Option<i64>> {
        let now = (self.now_fn)().as_millisecond();
        let wake = crate::wake::Wake {
            consumed,
            schedules: self.schedules_enabled,
            after: i64::MIN,
            now,
            pause_ceiling_ms: self.pause_ceiling_ms(),
            cost_held: self.cost_held_now(),
        };
        let deadline =
            self.with_cost_hold_wake(crate::wake::next_wake_after(&self.conn, &wake)?, &wake)?;
        self.with_outbox_wake(deadline, &wake)
    }

    /// As [`next_wake_since`](Self::next_wake_since), but only the deadlines
    /// after `after`, in epoch milliseconds. `after` is also the start of
    /// the last drive.
    ///
    /// A deadline that a drive cannot clear stays in the past. This read
    /// then still finds the next healthy deadline.
    ///
    /// # Errors
    ///
    /// Returns [`SqliteError::Sqlite`](crate::SqliteError::Sqlite) when the read fails.
    pub fn next_wake_after(&self, after: i64) -> SqliteResult<Option<i64>> {
        let now = (self.now_fn)().as_millisecond();
        let wake = crate::wake::Wake {
            consumed: after,
            schedules: self.schedules_enabled,
            after,
            now,
            pause_ceiling_ms: self.pause_ceiling_ms(),
            cost_held: self.cost_held_now(),
        };
        let deadline =
            self.with_cost_hold_wake(crate::wake::next_wake_after(&self.conn, &wake)?, &wake)?;
        self.with_outbox_wake(deadline, &wake)
    }

    /// `deadline`, or the recheck of a pending external request when that
    /// comes first.
    ///
    /// In slot mode, a request to a run in another file waits in the outbox
    /// for the relay of the plugin. The relay runs after each drive. So a
    /// pending request of a running caller is due at the recheck time, as
    /// each sweep of the Postgres outbox is. A row of a child in another
    /// slot file is due at the same time. A single file never relays, so
    /// its pending await adds no deadline.
    fn with_outbox_wake(
        &self,
        deadline: Option<i64>,
        wake: &crate::wake::Wake<'_>,
    ) -> SqliteResult<Option<i64>> {
        if self.fleet_occupancy.is_none()
            || (crate::outbox::pending(&self.conn, 1)?.is_empty()
                && !crate::cross_slot_child::any(&self.conn)?)
        {
            return Ok(deadline);
        }
        let recheck = wake.now.saturating_add(OUTBOX_RECHECK_MS);
        if recheck <= wake.after {
            return Ok(deadline);
        }
        Ok(Some(deadline.map_or(recheck, |at| at.min(recheck))))
    }

    /// The activity types that the cost hold holds now. The last claim
    /// read the signal, as on Postgres. Empty with no hold, or with a low
    /// signal.
    fn cost_held_now(&self) -> &[String] {
        self.cost_hold
            .as_ref()
            .filter(|hold| hold.last_state() == Some(true))
            .map_or(&[], autumn_harvest::cost_hold::CostHold::activities)
    }

    /// `deadline`, or the recheck of the cost hold when that comes first.
    ///
    /// The hold lives in memory, so the wake read cannot see it. A ready
    /// task of a held type is due work while the signal is high. It is due
    /// at the recheck time, not at once. So a host neither spins on it nor
    /// sleeps past a fall of the signal.
    fn with_cost_hold_wake(
        &self,
        deadline: Option<i64>,
        wake: &crate::wake::Wake<'_>,
    ) -> SqliteResult<Option<i64>> {
        let Some(hold) = self.cost_hold.as_ref() else {
            return Ok(deadline);
        };
        if !crate::wake::has_ready_task_of(&self.conn, wake.cost_held, wake.now)? {
            return Ok(deadline);
        }
        let recheck = wake
            .now
            .saturating_add(super::duration_to_millis_saturating(hold.recheck()));
        if recheck <= wake.after {
            return Ok(deadline);
        }
        Ok(Some(deadline.map_or(recheck, |at| at.min(recheck))))
    }

    /// Set the app state that `ctx.state::<T>()` returns (issue #2467).
    ///
    /// Workflows, activities, local activities, update replays and query
    /// replays all read this one map. The Postgres worker gives them the
    /// `HarvestBuilder::state` values in the same way. The default map is
    /// empty, so `ctx.state::<T>()` returns `None`.
    pub fn set_shared_state(&mut self, state: SharedState) {
        // A parked context holds the old map.
        self.history_cache.drop_residents();
        self.shared_state = state;
    }

    /// Set the payload codecs of this runtime.
    ///
    /// Each append then encodes the payload fields of its event, and each
    /// replay load decodes them, as the Postgres store does with
    /// `HarvestBuilder::payload_codec`. The default codecs are the identity
    /// codecs, which store each payload as it is.
    ///
    /// With column encoding on, as `HarvestBuilder::encode_payload_columns`
    /// sets it, each write of a codec column encodes too. The codec columns
    /// are the input, the output and the memo of a run, each signal payload
    /// and the completion and outbox payloads. Each engine read decodes them.
    ///
    /// # Errors
    ///
    /// Returns [`SqliteError::Sqlite`](crate::SqliteError::Sqlite) when
    /// `SQLite` refuses the codec functions.
    pub fn set_payload_codecs(
        &mut self,
        codecs: autumn_harvest::payload_codec::PayloadCodecs,
    ) -> SqliteResult<()> {
        crate::codec::install_with_store(
            &self.conn,
            codecs.clone(),
            self.payload_offloader.clone(),
        )?;
        self.payload_codecs = codecs;
        Ok(())
    }

    /// Set the metrics recorder of workflow code (issue #3009).
    ///
    /// `ctx.metrics()` in a workflow and the engine counters that workflow
    /// code emits, such as `harvest.agent.reversibility.*`, go to it. Both
    /// skip a replayed cycle. The default recorder drops every sample.
    /// Queries and update replays still record nothing.
    ///
    /// The engine lifecycle counters go to it too, as on Postgres. A run
    /// records its start, its end, each activity attempt and each timer.
    /// Each quota refusal records `harvest.quota.rejected`. The context of
    /// each activity attempt gets the recorder, so `ctx.metrics()` in an
    /// activity records on it.
    /// A schedule records each run that it creates. Call it before the
    /// first drive, so that no start goes to the old recorder. A cost hold
    /// reports its gauge to the new recorder too. So does the payload
    /// offloader, for `harvest.payload.offloaded`.
    pub fn set_metrics(
        &mut self,
        metrics: std::sync::Arc<dyn autumn_harvest::telemetry::MetricsRecorder>,
    ) {
        // A parked context holds the old recorder.
        self.history_cache.drop_residents();
        self.cost_hold = self
            .cost_hold
            .take()
            .map(|hold| hold.with_metrics(std::sync::Arc::clone(&metrics)));
        self.metrics = metrics;
        // The offloader records each offload on the recorder of the runtime.
        // A failed install keeps the old functions, which still offload.
        if let Some(offloader) = self.payload_offloader.clone()
            && let Err(error) = self.set_payload_offloader(Some(offloader))
        {
            tracing::warn!(%error, "the payload offloader keeps its old recorder");
        }
    }

    /// The metrics recorder of this runtime. A host that runs a pass beside
    /// the runtime, such as retention, records through it.
    #[must_use]
    pub fn metrics(&self) -> std::sync::Arc<dyn autumn_harvest::telemetry::MetricsRecorder> {
        std::sync::Arc::clone(&self.metrics)
    }

    /// Add `value` to the app state that `ctx.state::<T>()` returns (issue
    /// #2997). It keeps every other value and replaces a value of type `T`.
    ///
    /// A library that registers against a runtime uses it, so it never
    /// drops the state of the app. A later
    /// [`set_shared_state`](Self::set_shared_state) replaces the whole map.
    ///
    /// # Errors
    ///
    /// Gives `value` back when another owner still holds the map, for
    /// example a clone that the app kept after `set_shared_state`. The map
    /// then cannot change.
    pub fn insert_shared_state<T: std::any::Any + Send + Sync>(
        &mut self,
        value: T,
    ) -> Result<(), T> {
        // A parked context holds a clone of the map, so the map is shared
        // until the parked contexts go.
        self.history_cache.drop_residents();
        let Some(map) = std::sync::Arc::get_mut(&mut self.shared_state) else {
            return Err(value);
        };
        map.insert(std::any::TypeId::of::<T>(), Box::new(value));
        Ok(())
    }

    /// The event cap per run (issue #2023). `None` is unlimited.
    #[must_use]
    pub const fn history_event_hard_cap(&self) -> Option<u64> {
        self.history_policy.event_hard_cap()
    }

    /// Set the event cap per run (issue #2023). `None` removes the cap.
    ///
    /// The default is
    /// [`DEFAULT_HISTORY_EVENT_HARD_CAP`](autumn_harvest::DEFAULT_HISTORY_EVENT_HARD_CAP).
    /// A run that reaches the cap fails with
    /// [`HistoryCapReason::HistoryCapExceeded`](crate::HistoryCapReason::HistoryCapExceeded).
    /// The Postgres builder spells this `history_event_hard_cap(n)` and
    /// `history_event_hard_cap_unlimited()`.
    ///
    /// A cap at or below the soft threshold of `should_continue_as_new` logs a
    /// warning. A run that waits for that advice then fails before it gets it.
    pub fn set_history_event_hard_cap(&mut self, cap: Option<u64>) {
        // A parked context holds the old policy.
        self.history_cache.drop_residents();
        self.history_policy = match cap {
            Some(cap) => self.history_policy.with_event_hard_cap(cap),
            None => self.history_policy.without_event_hard_cap(),
        };
        let threshold = self.history_policy.continue_as_new_threshold();
        if let Some(cap) = cap
            && cap <= threshold
        {
            tracing::warn!(
                cap,
                threshold,
                "the history event cap is at or below the continue-as-new threshold; \
                 should_continue_as_new() fires only after the cap fails the run"
            );
        }
    }

    /// The stored-history byte cap per run (issue #2023). `None` is unlimited.
    #[must_use]
    pub const fn history_byte_hard_cap(&self) -> Option<u64> {
        self.history_policy.byte_hard_cap()
    }

    /// Set how many bytes of stored history the runtime keeps warm between
    /// decision cycles. Zero turns the cache off.
    ///
    /// The default is [`DEFAULT_HISTORY_CACHE_BYTES`]. A warm run costs one
    /// cycle only the events that the last cycle added. A run outside the
    /// cache reads its whole history on each cycle. The budget counts stored
    /// JSON, and the parsed events take a few times that in memory. A lower
    /// budget drops the least recently driven runs at once.
    pub fn set_history_cache_bytes(&mut self, bytes: u64) {
        self.history_cache.set_budget(bytes);
    }

    /// Whether a parked workflow stays resident between decision cycles.
    #[must_use]
    pub const fn resident_workflows(&self) -> bool {
        self.resident_workflows
    }

    /// Keep a parked workflow resident between decision cycles, or not.
    ///
    /// On by default. A resident workflow resumes with the events that its
    /// last cycle did not see, so a decision does not run the body again.
    /// It needs the history cache, so a zero
    /// [`set_history_cache_bytes`](Self::set_history_cache_bytes) keeps none.
    /// Each parked workflow charges an allowance against that budget. A
    /// delta that the resume rules decline replays cold, as with this off.
    pub fn set_resident_workflows(&mut self, enabled: bool) {
        if !enabled {
            self.history_cache.drop_residents();
        }
        self.resident_workflows = enabled;
    }

    /// Whether a cycle can start its first task in its own transaction.
    #[must_use]
    pub const fn eager_activity_start(&self) -> bool {
        self.eager_activity_start
    }

    /// Start the first task of a cycle in the transaction of the cycle, or
    /// not. `WorkerConfig::with_eager_activity_start` sets it on Postgres.
    ///
    /// On by default. The cycle writes the task `RUNNING` and appends its
    /// `ActivityStarted`. The drain of the same drive then runs the body with
    /// no claim and no start transaction. The history is the same either way.
    ///
    /// A cycle starts at most one task, and only the one that the next claim
    /// would take. A task that needs a gate of the claim goes to the queue.
    /// `autumn_harvest::eager_start` names those gates. They are a
    /// concurrency key, a rate limit, a fairness key, a session, `requires`,
    /// a circuit breaker and an attempt timeout under one second. A held
    /// task, a fork and a decision of another process use the queue too.
    pub const fn set_eager_activity_start(&mut self, on: bool) {
        self.eager_activity_start = on;
    }

    /// Set the stored-history byte cap per run (issue #2023). `None` removes
    /// the cap.
    ///
    /// The default is
    /// [`DEFAULT_HISTORY_BYTE_HARD_CAP`](autumn_harvest::DEFAULT_HISTORY_BYTE_HARD_CAP).
    /// A run that reaches the cap fails with
    /// [`HistoryCapReason::HistoryBytesCapExceeded`](crate::HistoryCapReason::HistoryBytesCapExceeded).
    /// The Postgres builder spells this `history_byte_hard_cap(n)` and
    /// `history_byte_hard_cap_unlimited()`.
    pub fn set_history_byte_hard_cap(&mut self, cap: Option<u64>) {
        // A parked context holds the old policy.
        self.history_cache.drop_residents();
        self.history_policy = match cap {
            Some(cap) => self.history_policy.with_byte_hard_cap(cap),
            None => self.history_policy.without_byte_hard_cap(),
        };
    }
}
