//! The operator admission gates.
//!
//! The rules follow the Postgres `admission_gate` module:
//!
//! - A gate is one row in `harvest_admission_gates` of the Harvest file. So
//!   a gate survives a reopen, and each process on the file sees it.
//! - Postgres keeps its gates in one store on the default shard, and a start
//!   on any shard reads that store. A fleet of files keeps them in one store
//!   too. With a control database, that store is the table
//!   `harvest_fleet_admission_gates` of the control database, which each host
//!   of the fleet shares. See [`FleetGateStore`]. Without one, it is the
//!   control file. Each file of the fleet reads that store through a
//!   [`GateStore`], and the gates of its own file.
//! - Each start producer reads the active gates in its start transaction.
//!   So a create or a lift binds on the next start. A [`GateStore`] keeps
//!   the gates of its last good read, for a read that fails.
//! - The match is [`check_admission`], the Postgres rule. The queue is the
//!   task queue of the new run, as each producer stores it. A run with no
//!   queue has the queue `default`. The shard is the slot of a slot file,
//!   else 0. The owner is the `owner` of the registered type.
//! - The expiry uses the wall clock, as `check_admission` does. A lift
//!   keeps the row, so the row stays as an audit of the gate.
//! - The active gates have a cap of [`MAX_ACTIVE_GATES`]. One write
//!   transaction counts and adds, so two creates cannot pass the cap.
//! - A store that does not answer fails closed as Postgres does. See
//!   [`OnUnread`].

use std::path::{Path, PathBuf};
use std::sync::{Mutex, PoisonError};
use std::time::Instant;

use autumn_harvest::admission_gate::{
    AdmissionGate, AdmissionGateId, GateScope, MAX_ACTIVE_GATES, ProducerContractEntry,
    StartProducer, check_admission, reason_label, sentinel_gate_id,
};
use autumn_harvest::load_shed::LoadShedder;
use autumn_harvest::shard::ShardRouter;
use autumn_harvest::telemetry::MetricsRecorder;
use jiff::Timestamp;
use rusqlite::{Connection, Row, TransactionBehavior, params};

use crate::error::{SqliteError, SqliteResult};

use super::super::SqliteRuntime;

/// The shard of each run of a file that is not a slot file.
const SHARD: i32 = 0;

/// The actor of the lift of a gate that moved to the control database.
const MOVED_BY: &str = "harvest:moved-to-control-database";

/// The reason of the gate that blocks a fresh start when the gate store does
/// not answer. Its id is [`sentinel_gate_id`], as on Postgres.
pub const UNREAD_GATE_REASON: &str = "admission gate store unreadable (fail-closed)";

/// The start producers of this backend, in the Postgres contract.
///
/// A completion trigger checks the gate in the terminal transaction of its
/// source. The outbox relay of a deferred trigger start checks it again at
/// relay time. A transactional start on a caller connection is a Postgres
/// feature, so the list leaves out that producer.
#[must_use]
pub fn producer_contract() -> Vec<ProducerContractEntry> {
    let served = [
        StartProducer::Api,
        StartProducer::BatchStart,
        StartProducer::CompletionTrigger,
        StartProducer::WebhookDelegate,
        StartProducer::Scheduler,
        StartProducer::Debounce,
        StartProducer::Throttle,
        StartProducer::EventBatch,
        StartProducer::CompletionTriggerOutbox,
        StartProducer::Outbox,
    ]
    .map(StartProducer::as_str);
    autumn_harvest::admission_gate::producer_contract()
        .into_iter()
        .filter(|entry| served.contains(&entry.producer))
        .collect()
}

/// The timestamp of stored epoch microseconds.
fn timestamp_of(micros: i64, field: &str) -> SqliteResult<Timestamp> {
    Timestamp::from_microsecond(micros).map_err(|_| SqliteError::corrupt(field))
}

/// `at` cut to whole microseconds, the precision of a stored time. So a
/// returned gate equals the gate that a later read builds.
fn stored(at: Timestamp, field: &str) -> SqliteResult<Timestamp> {
    timestamp_of(at.as_microsecond(), field)
}

/// The gate of one row of [`read_gates`], or `None` for a scope kind
/// that this build does not know. Postgres skips such a row too.
fn gate_of(row: &Row<'_>) -> SqliteResult<Option<AdmissionGate>> {
    let id: String = row.get(0)?;
    let kind: String = row.get(1)?;
    let value: Option<String> = row.get(2)?;
    let Some(scope) = GateScope::from_db(&kind, value.as_deref()) else {
        return Ok(None);
    };
    let expires_at: Option<i64> = row.get(7)?;
    Ok(Some(AdmissionGate {
        id: AdmissionGateId(
            uuid::Uuid::parse_str(&id).map_err(|_| SqliteError::corrupt("gate id"))?,
        ),
        scope,
        reason: row.get(3)?,
        message: row.get(4)?,
        created_by: row.get(5)?,
        created_at: timestamp_of(row.get(6)?, "gate created_at")?,
        expires_at: expires_at
            .map(|micros| timestamp_of(micros, "gate expires_at"))
            .transpose()?,
    }))
}

/// The table that keeps the gates of a store.
///
/// A Harvest file keeps its gates in `harvest_admission_gates`. The control
/// database of a fleet keeps the gates of every file in
/// `harvest_fleet_admission_gates`. Both tables have the same columns.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum GateTable {
    /// `harvest_admission_gates` of a Harvest file.
    File,
    /// `harvest_fleet_admission_gates` of the control database.
    Fleet,
}

/// The gates that are not lifted, of a Harvest file.
const SELECT_FILE_SQL: &str = "SELECT id, scope_kind, scope_value, reason, message, created_by, \
     created_at, expires_at FROM harvest_admission_gates \
     WHERE lifted_at IS NULL AND (?1 IS NULL OR expires_at IS NULL OR expires_at > ?1) \
     ORDER BY created_at, rowid";

/// The gates that are not lifted, of the control database.
const SELECT_FLEET_SQL: &str = "SELECT id, scope_kind, scope_value, reason, message, created_by, \
     created_at, expires_at FROM harvest_fleet_admission_gates \
     WHERE lifted_at IS NULL AND (?1 IS NULL OR expires_at IS NULL OR expires_at > ?1) \
     ORDER BY created_at, rowid";

/// Add a gate to a Harvest file.
const INSERT_FILE_SQL: &str = "INSERT INTO harvest_admission_gates \
     (id, scope_kind, scope_value, reason, message, created_at, created_by, expires_at) \
     VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8)";

/// Add a gate to the control database. A gate that moves from a control
/// file keeps its id, so a second move of the same gate adds nothing.
const INSERT_FLEET_SQL: &str = "INSERT INTO harvest_fleet_admission_gates \
     (id, scope_kind, scope_value, reason, message, created_at, created_by, expires_at) \
     VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8) ON CONFLICT (id) DO NOTHING";

/// Lift a gate of a Harvest file.
const LIFT_FILE_SQL: &str = "UPDATE harvest_admission_gates SET lifted_at = ?2, lifted_by = ?3 \
     WHERE id = ?1 AND lifted_at IS NULL";

/// Lift a gate of the control database.
const LIFT_FLEET_SQL: &str = "UPDATE harvest_fleet_admission_gates \
     SET lifted_at = ?2, lifted_by = ?3 WHERE id = ?1 AND lifted_at IS NULL";

/// The gates of `table` that are not lifted, oldest first. With
/// `active_at`, the read also leaves out each gate that expires at or
/// before that time.
pub(super) fn read_gates(
    conn: &Connection,
    table: GateTable,
    active_at: Option<i64>,
) -> SqliteResult<Vec<AdmissionGate>> {
    let sql = match table {
        GateTable::File => SELECT_FILE_SQL,
        GateTable::Fleet => SELECT_FLEET_SQL,
    };
    let mut stmt = conn.prepare_cached(sql)?;
    let mut rows = stmt.query(params![active_at])?;
    let mut gates = Vec::new();
    while let Some(row) = rows.next()? {
        gates.extend(gate_of(row)?);
    }
    Ok(gates)
}

/// Add `gate` to `table` in `conn`. A gate of the control database with
/// the same id stays, and the add changes nothing.
pub(super) fn insert_gate(
    conn: &Connection,
    table: GateTable,
    gate: &AdmissionGate,
) -> SqliteResult<usize> {
    let sql = match table {
        GateTable::File => INSERT_FILE_SQL,
        GateTable::Fleet => INSERT_FLEET_SQL,
    };
    Ok(conn.execute(
        sql,
        params![
            gate.id.0.to_string(),
            gate.scope.kind_str(),
            gate.scope.value_str(),
            gate.reason,
            gate.message,
            gate.created_at.as_microsecond(),
            gate.created_by,
            gate.expires_at.map(Timestamp::as_microsecond),
        ],
    )?)
}

/// Create a gate in `table`, as the Postgres `create_gate` does.
///
/// One immediate transaction counts the active gates and adds the new one.
/// So two creates cannot pass [`MAX_ACTIVE_GATES`].
///
/// # Errors
///
/// - [`SqliteError::InvalidGate`] for a blank reason.
/// - [`SqliteError::GateLimitReached`] when the cap is full.
/// - A persistence error if the gate cannot be written.
pub(super) fn create_gate(
    conn: &mut Connection,
    table: GateTable,
    scope: &GateScope,
    reason: &str,
    message: Option<&str>,
    actor: &str,
    expires_at: Option<Timestamp>,
) -> SqliteResult<AdmissionGate> {
    if reason.trim().is_empty() {
        return Err(SqliteError::InvalidGate(
            "admission gate reason must not be empty".to_string(),
        ));
    }
    let now = stored(Timestamp::now(), "gate created_at")?;
    let gate = AdmissionGate {
        id: AdmissionGateId(uuid::Uuid::new_v4()),
        scope: scope.clone(),
        reason: reason.to_string(),
        message: message.map(str::to_string),
        created_by: actor.to_string(),
        created_at: now,
        expires_at: expires_at
            .map(|at| stored(at, "gate expires_at"))
            .transpose()?,
    };
    let tx = conn.transaction_with_behavior(TransactionBehavior::Immediate)?;
    if read_gates(&tx, table, Some(now.as_microsecond()))?.len() >= MAX_ACTIVE_GATES {
        return Err(SqliteError::GateLimitReached {
            limit: MAX_ACTIVE_GATES,
        });
    }
    insert_gate(&tx, table, &gate)?;
    tx.commit()?;
    Ok(gate)
}

/// Lift the gate `id` of `table`. Returns `false` for an unknown gate and
/// for a gate that is already lifted.
///
/// # Errors
///
/// Returns a persistence error if the lift cannot be written.
pub(super) fn lift_gate(
    conn: &Connection,
    table: GateTable,
    id: uuid::Uuid,
    actor: &str,
) -> SqliteResult<bool> {
    let sql = match table {
        GateTable::File => LIFT_FILE_SQL,
        GateTable::Fleet => LIFT_FLEET_SQL,
    };
    let lifted = conn.execute(
        sql,
        params![id.to_string(), Timestamp::now().as_microsecond(), actor],
    )?;
    Ok(lifted > 0)
}

/// Reads the gates of the one gate store of a fleet of Harvest files.
///
/// Postgres keeps its gates in one store on the default shard. A fleet of
/// files keeps them in its control database, or in its control file when it
/// has no control database. Each file reads them here, so a gate binds a run
/// in any file. Do not copy a gate into each file.
///
/// ```rust,ignore
/// let store = Arc::new(FileGateStore::new(control_path));
/// slot_runtime.set_gate_store(Some(store));
/// ```
pub trait GateStore: Send + Sync {
    /// The gates that are not lifted and that do not expire at or before
    /// `at_micros`, oldest first.
    ///
    /// # Errors
    ///
    /// Returns an error when the store does not answer. The producer then
    /// fails closed. See [`OnUnread`].
    fn active_gates(&self, at_micros: i64) -> SqliteResult<Vec<AdmissionGate>>;

    /// The gates of the last call of [`active_gates`](Self::active_gates)
    /// that answered, oldest first. Empty before the first such call.
    ///
    /// A producer with [`OnUnread::Proceed`] matches these gates when the
    /// store does not answer. The Postgres `check_cached` matches the last
    /// cached gates the same way. The match checks the expiry again, so a
    /// gate that expires after the read does not match.
    fn last_gates(&self) -> Vec<AdmissionGate>;
}

/// A [`GateStore`] that reads the gates of another Harvest file, read only.
///
/// It keeps one reader and opens it again after a failed read. A missing
/// file does not answer, so each producer fails closed until the file is
/// back. The store also keeps the gates of its last read that answered,
/// for [`GateStore::last_gates`]. The runtime reads the store on its driver
/// thread, so the read is synchronous.
pub struct FileGateStore {
    path: PathBuf,
    table: GateTable,
    state: Mutex<FileGateState>,
}

/// The reader of a [`FileGateStore`] and the gates of its last good read.
/// One lock holds both, so an older read never replaces a newer one.
#[derive(Default)]
struct FileGateState {
    reader: Option<crate::SqliteReader>,
    last: Vec<AdmissionGate>,
}

impl std::fmt::Debug for FileGateStore {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("FileGateStore")
            .field("path", &self.path)
            .field("table", &self.table)
            .finish_non_exhaustive()
    }
}

impl FileGateStore {
    /// A store over the Harvest file at `path`. The file opens at the first
    /// read.
    pub fn new(path: impl AsRef<Path>) -> Self {
        Self::of_table(path, GateTable::File)
    }

    /// A store over the gates of `table` in the database at `path`.
    pub(super) fn of_table(path: impl AsRef<Path>, table: GateTable) -> Self {
        Self {
            path: path.as_ref().to_path_buf(),
            table,
            state: Mutex::new(FileGateState::default()),
        }
    }
}

impl GateStore for FileGateStore {
    fn active_gates(&self, at_micros: i64) -> SqliteResult<Vec<AdmissionGate>> {
        let mut state = self.state.lock().unwrap_or_else(PoisonError::into_inner);
        let reader = match state.reader.take() {
            Some(reader) => reader,
            None => crate::SqliteReader::open(&self.path)?,
        };
        let gates = read_gates(&reader.conn, self.table, Some(at_micros))?;
        // A failed read drops the reader above, so the next read opens again.
        // It also keeps the last gates, so a producer can still match them.
        state.reader = Some(reader);
        state.last.clone_from(&gates);
        drop(state);
        Ok(gates)
    }

    fn last_gates(&self) -> Vec<AdmissionGate> {
        self.state
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .last
            .clone()
    }
}

/// What a producer does when its [`GateStore`] does not answer.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(in crate::runtime) enum OnUnread {
    /// Refuse the start with the sentinel gate, so the caller retries. A
    /// fresh admission does this, as Postgres `GateMode::Check` does.
    Refuse,
    /// Match the gates of the own file and the [`GateStore::last_gates`] of
    /// the store, and go on. Admitted work that cannot retry does this. The
    /// Postgres `GateMode::CheckCached` matches its cached gates the same way.
    Proceed,
    /// Fail the pass, so its work stays due for the next pass. The schedule
    /// tick does this, as the Postgres tick skips itself.
    Fail,
}

/// Where a producer reads its gates beside its own file.
///
/// Build it with `gate_source!`. It borrows single fields of the runtime, so
/// a caller can hold a transaction on the connection at the same time.
#[derive(Clone, Copy)]
pub struct GateSource<'a> {
    /// The gate store of the fleet. `None` reads the own file only.
    pub(in crate::runtime) store: Option<&'a dyn GateStore>,
    /// The shard that a new run of this file has.
    pub(in crate::runtime) shard: i32,
}

/// The shard of a new run of a file: the slot of a slot file, else 0. A
/// slot file has a router and an identity. A tenant file has no router.
pub(in crate::runtime) const fn file_shard(
    router: Option<&ShardRouter>,
    identity: Option<&crate::shard_identity::ShardIdentity>,
) -> i32 {
    match (router, identity) {
        (Some(_), Some(identity)) => identity.slot.as_i32(),
        _ => SHARD,
    }
}

/// Build the [`GateSource`] of the runtime `$rt`.
///
/// A macro, not a method: it borrows single fields. So the caller can hold
/// a transaction on `$rt.conn` at the same time.
macro_rules! gate_source {
    ($rt:ident) => {
        $crate::runtime::admission::gate::GateSource {
            store: $rt.gate_store.as_deref(),
            shard: $crate::runtime::admission::gate::file_shard(
                $rt.shard_router.as_ref(),
                $rt.shard_identity.as_ref(),
            ),
        }
    };
}
pub(in crate::runtime) use gate_source;

/// [`check`] a new run of `$name` on the queue `$queue` on `$conn`, with
/// the gate store and the recorder of the runtime `$rt`.
///
/// A macro, not a method: it borrows single fields. So the caller can hold
/// a transaction on `$rt.conn` at the same time.
macro_rules! check_in {
    ($rt:ident, $conn:expr, $name:expr, $queue:expr, $owner:expr) => {
        $crate::runtime::admission::gate::check(
            $conn,
            $crate::runtime::admission::gate::gate_source!($rt),
            &*$rt.metrics,
            $crate::runtime::admission::gate::NewRun {
                workflow_name: $name,
                queue: $queue,
                owner: $owner,
            },
        )
    };
}
pub(in crate::runtime) use check_in;

/// The gate that holds a due schedule of `$name` on the queue `$queue` on
/// `$conn`, with the gate store of the runtime `$rt`.
///
/// A gate store that does not answer fails the fire with
/// [`OnUnread::Fail`]. So the slot stays due, as the Postgres tick skips
/// itself.
macro_rules! due_gate {
    ($rt:ident, $conn:expr, $name:expr, $queue:expr, $owner:expr) => {
        $crate::runtime::admission::gate::blocking_gate(
            $conn,
            $crate::runtime::admission::gate::gate_source!($rt),
            $crate::runtime::admission::gate::NewRun {
                workflow_name: $name,
                queue: $queue,
                owner: $owner,
            },
            $crate::runtime::admission::gate::OnUnread::Fail,
        )
    };
}
pub(in crate::runtime) use due_gate;

/// The gate that blocks a fresh start when the gate store does not answer.
fn unread_gate() -> AdmissionGate {
    AdmissionGate {
        id: AdmissionGateId(sentinel_gate_id()),
        scope: GateScope::Fleet,
        reason: UNREAD_GATE_REASON.to_string(),
        message: None,
        created_by: "harvest".to_string(),
        created_at: Timestamp::now(),
        expires_at: None,
    }
}

/// The new run that a gate check matches.
///
/// The queue is the task queue that the run gets, as the producer stores
/// it. Postgres matches the resolved queue of each producer the same way.
/// [`run_queue`] gives `default` to a run with no queue.
#[derive(Debug, Clone, Copy)]
pub(in crate::runtime) struct NewRun<'a> {
    /// The registered type of the run.
    pub(in crate::runtime) workflow_name: &'a str,
    /// The task queue of the run.
    pub(in crate::runtime) queue: &'a str,
    /// The owner of the registered type, if it has one.
    pub(in crate::runtime) owner: Option<&'a str>,
}

/// The task queue of a run with the queue `queue`. A run with no queue runs
/// on `default`, the Postgres column default.
#[must_use]
pub(in crate::runtime) const fn run_queue(queue: Option<&str>) -> &str {
    match queue {
        Some(queue) => queue,
        None => crate::store::DEFAULT_QUEUE,
    }
}

/// The first active gate that matches `run`, or `None`. It reads the own
/// file on `conn`, then the store of `source`. A producer that answers a
/// block with no error, such as the schedule tick, reads the gate here.
///
/// # Errors
///
/// - A persistence error if the own file cannot be read.
/// - The error of the store, with [`OnUnread::Fail`].
pub(in crate::runtime) fn blocking_gate(
    conn: &Connection,
    source: GateSource<'_>,
    run: NewRun<'_>,
    on_unread: OnUnread,
) -> SqliteResult<Option<AdmissionGate>> {
    let NewRun {
        workflow_name,
        queue,
        owner,
    } = run;
    let now = Timestamp::now().as_microsecond();
    let mut gates = read_gates(conn, GateTable::File, Some(now))?;
    if let Some(store) = source.store {
        match store.active_gates(now) {
            Ok(shared) => gates.extend(shared),
            Err(error) => {
                tracing::warn!(
                    %error,
                    workflow_name,
                    ?on_unread,
                    "harvest: could not read the admission gate store (fail-closed)"
                );
                match on_unread {
                    OnUnread::Refuse => return Ok(Some(unread_gate())),
                    OnUnread::Proceed => gates.extend(store.last_gates()),
                    OnUnread::Fail => return Err(error),
                }
            }
        }
    }
    Ok(check_admission(&gates, workflow_name, queue, source.shard, owner).cloned())
}

/// Refuse a new run that an active gate matches.
///
/// Each fresh start producer calls this inside its start transaction,
/// before it writes the run. A path that attaches to a live run admits no
/// run, so it does not call this. A refusal counts one
/// `harvest.admission.blocked` on `metrics`, as the Postgres start
/// primitive does. A store that does not answer refuses the start with the
/// sentinel gate.
///
/// # Errors
///
/// - [`SqliteError::AdmissionBlocked`] with the first matching gate.
/// - A persistence error if the own file cannot be read.
pub(in crate::runtime) fn check(
    conn: &Connection,
    source: GateSource<'_>,
    metrics: &dyn MetricsRecorder,
    run: NewRun<'_>,
) -> SqliteResult<()> {
    blocking_gate(conn, source, run, OnUnread::Refuse)?.map_or(Ok(()), |gate| {
        count_block(metrics, &gate);
        Err(SqliteError::AdmissionBlocked {
            gate_id: gate.id.0,
            reason: gate.reason,
        })
    })
}

/// Refuse a fresh start on `queue` that `shedder` sheds now.
///
/// A caller runs it after the admission gates, so a start that both refuse
/// gets the gate error, as on Postgres. Only a caller that can act on
/// `Retry-After` passes a shedder. A refusal counts one
/// `harvest.load_shed.rejected` on `metrics`. `None` sheds nothing.
///
/// # Errors
///
/// [`SqliteError::LoadShed`] with the decision of the shedder.
pub(in crate::runtime) fn shed(
    shedder: Option<&LoadShedder>,
    metrics: &dyn MetricsRecorder,
    queue: &str,
) -> SqliteResult<()> {
    let Some(decision) = shedder.and_then(|shedder| shedder.check(queue, Instant::now())) else {
        return Ok(());
    };
    metrics.record_load_shed_rejected(&decision.queue);
    Err(SqliteError::LoadShed {
        queue: decision.queue,
        oldest_pending_age_secs: decision.oldest_pending_age_secs,
        retry_after_secs: decision.retry_after_secs,
    })
}

/// How often a pass records `harvest.admission.gates_active`, in
/// milliseconds of the runtime clock. The Postgres gate refresh runs once a
/// second.
const GAUGE_REFRESH_MS: i64 = 1_000;

/// The count of the active gates that bind a new run of the file on `conn`.
/// It counts the gates of the own file and those of the store of `source`.
///
/// # Errors
///
/// Returns the error of the own file or of the store.
fn active_gate_count(conn: &Connection, source: GateSource<'_>) -> SqliteResult<i64> {
    let now = Timestamp::now().as_microsecond();
    let mut count = read_gates(conn, GateTable::File, Some(now))?.len();
    if let Some(store) = source.store {
        count += store.active_gates(now)?.len();
    }
    Ok(i64::try_from(count).unwrap_or(i64::MAX))
}

/// Record the count of the active gates of `table` on `conn` as
/// `harvest.admission.gates_active`. A read that fails records nothing, as
/// the Postgres routes record nothing when their reload fails.
pub(super) fn record_table_count(
    conn: &Connection,
    table: GateTable,
    metrics: &dyn MetricsRecorder,
) {
    let now = Timestamp::now().as_microsecond();
    match read_gates(conn, table, Some(now)) {
        Ok(gates) => {
            metrics.record_admission_gates_active(i64::try_from(gates.len()).unwrap_or(i64::MAX));
        }
        Err(error) => {
            tracing::warn!(%error, "harvest: could not count the active admission gates");
        }
    }
}

/// Count one `harvest.admission.blocked` for `gate`, with its scope kind and
/// the shared reason label. A producer that answers a block with no error,
/// such as the schedule tick, calls it after [`blocking_gate`].
pub(in crate::runtime) fn count_block(metrics: &dyn MetricsRecorder, gate: &AdmissionGate) {
    metrics.record_admission_blocked(gate.scope.kind_str(), reason_label(&gate.reason));
}

impl SqliteRuntime {
    /// The owner of the registered type `workflow_name`, for [`check`].
    pub(in crate::runtime) fn gate_owner(&self, workflow_name: &str) -> Option<&'static str> {
        self.workflow_policies
            .get(workflow_name)
            .and_then(|policy| policy.admission().owner)
    }

    /// [`check`] a new run of `workflow_name` on the task queue `queue`.
    /// The check uses the owner of its policy, and the file, the gate store
    /// and the recorder of this runtime.
    ///
    /// # Errors
    ///
    /// The errors of [`check`].
    pub(in crate::runtime) fn check_gate(
        &self,
        workflow_name: &str,
        queue: Option<&str>,
    ) -> SqliteResult<()> {
        let owner = self.gate_owner(workflow_name);
        check_in!(self, &self.conn, workflow_name, run_queue(queue), owner)
    }

    /// [`shed`] a fresh start on the task queue `queue` with the shedder and
    /// the recorder of this runtime. A run with no queue runs on `default`.
    ///
    /// # Errors
    ///
    /// The errors of [`shed`].
    pub(in crate::runtime) fn check_shed(&self, queue: Option<&str>) -> SqliteResult<()> {
        shed(
            self.load_shedder.as_deref(),
            &*self.metrics,
            run_queue(queue),
        )
    }

    /// Set the load shedder of the process. `None` sheds no start.
    ///
    /// A fresh start of a caller that can act on `Retry-After` meets it
    /// after the admission gates. The plugin shares one shedder over each
    /// file of the process, and its sampler feeds it. See
    /// `docs/operations/load-shedding.md`.
    pub fn set_load_shedder(&mut self, shedder: Option<std::sync::Arc<LoadShedder>>) {
        self.load_shedder = shedder;
    }

    /// Set the gate store of the fleet of this file. `None` removes it.
    ///
    /// Each start producer then reads the gates of the store beside the
    /// gates of this file. A slot file or a tenant file reads the control
    /// file so, as a Postgres shard reads the one gate store.
    pub fn set_gate_store(&mut self, store: Option<std::sync::Arc<dyn GateStore>>) {
        self.gate_store = store;
    }

    /// Record `harvest.admission.gates_active` with the count of the active
    /// gates that bind a new run of this file. A read that fails records
    /// nothing, as a failed Postgres reload records nothing.
    pub(in crate::runtime) fn record_gates_active(&self) {
        match active_gate_count(&self.conn, gate_source!(self)) {
            Ok(count) => self.metrics.record_admission_gates_active(count),
            Err(error) => {
                tracing::warn!(%error, "harvest: could not count the active admission gates");
            }
        }
    }

    /// Record `harvest.admission.gates_active` at most once a second of the
    /// runtime clock. Each pass calls it, as the Postgres gate refresh
    /// records the count once a second. A pass at `now_ms` within a second
    /// of the last record records nothing.
    pub(in crate::runtime) fn refresh_gates_active(&mut self, now_ms: i64) {
        if self
            .gates_gauge_at
            .is_some_and(|at| now_ms.saturating_sub(at) < GAUGE_REFRESH_MS)
        {
            return;
        }
        self.gates_gauge_at = Some(now_ms);
        self.record_gates_active();
    }

    /// Create an admission gate, as the Postgres `create_gate` does.
    ///
    /// A gate blocks each new run that its scope matches until a lift or
    /// its expiry. A start that attaches to a live run is not blocked.
    /// After the write it records `harvest.admission.gates_active`, as the
    /// Postgres route does.
    ///
    /// # Errors
    ///
    /// - [`SqliteError::InvalidGate`] for a blank reason.
    /// - [`SqliteError::GateLimitReached`] when [`MAX_ACTIVE_GATES`] gates
    ///   are active.
    /// - A persistence error if the gate cannot be written.
    pub fn create_admission_gate(
        &mut self,
        scope: &GateScope,
        reason: &str,
        message: Option<&str>,
        actor: &str,
        expires_at: Option<Timestamp>,
    ) -> SqliteResult<AdmissionGate> {
        let gate = create_gate(
            &mut self.conn,
            GateTable::File,
            scope,
            reason,
            message,
            actor,
            expires_at,
        )?;
        self.record_gates_active();
        Ok(gate)
    }

    /// Lift an admission gate, as the Postgres `lift_gate` does.
    ///
    /// Returns `false` for an unknown gate and for a gate that is already
    /// lifted. So a repeat lift changes nothing. A lift that lifts a gate
    /// records `harvest.admission.gates_active`, as the Postgres route does.
    ///
    /// # Errors
    ///
    /// Returns a persistence error if the lift cannot be written.
    pub fn lift_admission_gate(&mut self, id: uuid::Uuid, actor: &str) -> SqliteResult<bool> {
        let lifted = lift_gate(&self.conn, GateTable::File, id, actor)?;
        if lifted {
            self.record_gates_active();
        }
        Ok(lifted)
    }

    /// Move the gates of this file to the gate store on the control
    /// database, with their ids. Returns the count of gates that moved.
    ///
    /// The store adds each gate, then this file lifts it. A crash between
    /// the two steps leaves a gate in both. The next move adds nothing for
    /// it and lifts it here. So a gate never stops binding, and it binds
    /// through the store after the move.
    ///
    /// # Errors
    ///
    /// Returns a persistence error of this file or of the store.
    pub fn move_gates_to(
        &mut self,
        store: &super::fleet_gates::FleetGateStore,
    ) -> SqliteResult<usize> {
        let gates = read_gates(&self.conn, GateTable::File, None)?;
        store.adopt(&gates)?;
        for gate in &gates {
            lift_gate(&self.conn, GateTable::File, gate.id.0, MOVED_BY)?;
        }
        Ok(gates.len())
    }

    /// The gates that are not lifted, oldest first, as the Postgres
    /// `list_gates` reads them. The list keeps an expired gate.
    ///
    /// # Errors
    ///
    /// Returns a persistence error if the gates cannot be read.
    pub fn admission_gates(&self) -> SqliteResult<Vec<AdmissionGate>> {
        read_gates(&self.conn, GateTable::File, None)
    }
}

impl crate::SqliteReader {
    /// The gates that are not lifted, oldest first, as
    /// [`SqliteRuntime::admission_gates`](crate::SqliteRuntime::admission_gates)
    /// reads them. A process that does not drive the file reads them here.
    ///
    /// # Errors
    ///
    /// Returns a persistence error if the gates cannot be read.
    pub fn admission_gates(&self) -> SqliteResult<Vec<AdmissionGate>> {
        read_gates(&self.conn, GateTable::File, None)
    }
}
