//! The gate store of a fleet on its control database.
//!
//! Postgres keeps its admission gates in one store on the default shard.
//! Each shard reads that store, so a gate binds every shard, whatever
//! process created it. A fleet of Harvest files spreads its runs over many
//! files, and with `[database.fleet.ownership]` over many hosts. Each host
//! drives the control file of its own volume. So a control file cannot be
//! the one store of a fleet of many hosts.
//!
//! The control database is the app database that each host of the fleet
//! shares. The slot leases, the wake rows and the inbox live there. So the
//! gates live there too, in `harvest_fleet_admission_gates`:
//!
//! ```text
//! create, lift ──► one write on the control database ──► one id, one row
//! start on any file of any host ──► read the table in the start tx
//!                                  └─► no answer ──► the OnUnread mode
//! ```
//!
//! - A create or a lift is one write. It needs no answer from each host,
//!   as a Postgres create needs no answer from each shard. A host that is
//!   down reads the gate at its next start.
//! - A write that the control database refuses fails. The caller retries,
//!   and no host applies half of it.
//! - Each file reads the table at each start, as a [`FileGateStore`] reads
//!   a control file. A host that cannot read it follows the `OnUnread` mode
//!   of each producer.
//! - The table has the columns of `harvest_admission_gates`, so the read,
//!   the create and the lift share their code with a Harvest file.

use std::path::{Path, PathBuf};
use std::sync::Arc;

use autumn_harvest::admission_gate::{AdmissionGate, GateScope, MAX_ACTIVE_GATES};
use autumn_harvest::telemetry::{MetricsRecorder, NoOpMetrics};
use jiff::Timestamp;
use rusqlite::Connection;

use crate::error::SqliteResult;

use super::gate::{
    FileGateStore, GateStore, GateTable, create_gate, lift_gate, read_gates, record_table_count,
};

/// The DDL of the gate table on the control database. Its columns are those
/// of `harvest_admission_gates` in a Harvest file. Times hold epoch
/// microseconds.
pub const FLEET_GATES_DDL: &str = "\
CREATE TABLE IF NOT EXISTS harvest_fleet_admission_gates (
    id          TEXT    PRIMARY KEY,
    scope_kind  TEXT    NOT NULL,
    scope_value TEXT,
    reason      TEXT    NOT NULL,
    message     TEXT,
    created_at  INTEGER NOT NULL,
    created_by  TEXT    NOT NULL,
    expires_at  INTEGER,
    lifted_at   INTEGER,
    lifted_by   TEXT
);
CREATE INDEX IF NOT EXISTS idx_harvest_fleet_admission_gates_open
    ON harvest_fleet_admission_gates (created_at) WHERE lifted_at IS NULL;";

/// How long a write waits for another writer of the control database.
const BUSY_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(5);

/// The admission gates of a fleet, on its control database.
///
/// Each file of the fleet reads it as its [`GateStore`]. The admin routes
/// create, lift and list the gates through it.
///
/// ```rust,ignore
/// let store = Arc::new(FleetGateStore::open(control_db_path)?);
/// slot_runtime.set_gate_store(Some(store.clone()));
/// store.create_gate(&GateScope::Fleet, "incident", None, "ops", None)?;
/// ```
pub struct FleetGateStore {
    path: PathBuf,
    reads: FileGateStore,
    /// The recorder of `harvest.admission.gates_active`.
    metrics: Arc<dyn MetricsRecorder>,
}

impl std::fmt::Debug for FleetGateStore {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("FleetGateStore")
            .field("path", &self.path)
            .field("reads", &self.reads)
            .finish_non_exhaustive()
    }
}

impl FleetGateStore {
    /// The gate store on the control database at `path`. The open adds the
    /// gate table if it is missing.
    ///
    /// # Errors
    ///
    /// Returns a persistence error when the database cannot be opened or
    /// the table cannot be added.
    pub fn open(path: impl AsRef<Path>) -> SqliteResult<Self> {
        let path = path.as_ref().to_path_buf();
        writer(&path)?.execute_batch(FLEET_GATES_DDL)?;
        Ok(Self {
            reads: FileGateStore::of_table(&path, GateTable::Fleet),
            path,
            metrics: Arc::new(NoOpMetrics),
        })
    }

    /// This store with `metrics` as the recorder of the gate count.
    #[must_use]
    pub fn with_metrics(mut self, metrics: Arc<dyn MetricsRecorder>) -> Self {
        self.metrics = metrics;
        self
    }

    /// Create a gate for every file of the fleet, as the Postgres
    /// `create_gate` does. After the write it records
    /// `harvest.admission.gates_active` on the recorder of
    /// [`with_metrics`](Self::with_metrics), as the Postgres route does.
    ///
    /// # Errors
    ///
    /// - [`SqliteError::InvalidGate`](crate::SqliteError::InvalidGate) for
    ///   a blank reason.
    /// - [`SqliteError::GateLimitReached`](crate::SqliteError::GateLimitReached)
    ///   when the cap is full.
    /// - A persistence error when the control database refuses the write.
    pub fn create_gate(
        &self,
        scope: &GateScope,
        reason: &str,
        message: Option<&str>,
        actor: &str,
        expires_at: Option<Timestamp>,
    ) -> SqliteResult<AdmissionGate> {
        let mut conn = writer(&self.path)?;
        let gate = create_gate(
            &mut conn,
            GateTable::Fleet,
            scope,
            reason,
            message,
            actor,
            expires_at,
        )?;
        record_table_count(&conn, GateTable::Fleet, self.metrics.as_ref());
        Ok(gate)
    }

    /// Lift the gate `id` for every file of the fleet. Returns `false` for
    /// an unknown gate and for a gate that is already lifted. A lift that
    /// lifts a gate records `harvest.admission.gates_active`.
    ///
    /// # Errors
    ///
    /// Returns a persistence error when the control database refuses the
    /// write.
    pub fn lift_gate(&self, id: uuid::Uuid, actor: &str) -> SqliteResult<bool> {
        let conn = writer(&self.path)?;
        let lifted = lift_gate(&conn, GateTable::Fleet, id, actor)?;
        if lifted {
            record_table_count(&conn, GateTable::Fleet, self.metrics.as_ref());
        }
        Ok(lifted)
    }

    /// The gates that are not lifted, oldest first. The list keeps an
    /// expired gate, as the Postgres `list_gates` does.
    ///
    /// # Errors
    ///
    /// Returns a persistence error when the control database cannot be
    /// read.
    pub fn gates(&self) -> SqliteResult<Vec<AdmissionGate>> {
        let reader = crate::SqliteReader::open(&self.path)?;
        read_gates(&reader.conn, GateTable::Fleet, None)
    }

    /// Add each of `gates` with its id, in one transaction. A gate with an
    /// id that the table holds stays as it is.
    ///
    /// The move keeps each gate, also past [`MAX_ACTIVE_GATES`]. Each host
    /// of an older build had a cap of its own. So the gates of many hosts
    /// can pass the cap of the one store. A gate that the move drops would
    /// admit the starts that an operator blocked. So the move keeps the
    /// block, and a create answers `GateLimitReached` until an operator
    /// lifts gates under the cap. A warning names the count.
    ///
    /// # Errors
    ///
    /// Returns a persistence error when the control database refuses the
    /// write.
    pub(super) fn adopt(&self, gates: &[AdmissionGate]) -> SqliteResult<()> {
        if gates.is_empty() {
            return Ok(());
        }
        let mut conn = writer(&self.path)?;
        let tx = conn.transaction()?;
        for gate in gates {
            super::gate::insert_gate(&tx, GateTable::Fleet, gate)?;
        }
        let active = read_gates(
            &tx,
            GateTable::Fleet,
            Some(Timestamp::now().as_microsecond()),
        )?
        .len();
        tx.commit()?;
        if active > MAX_ACTIVE_GATES {
            tracing::warn!(
                active,
                limit = MAX_ACTIVE_GATES,
                "harvest: the moved admission gates pass the cap; a create answers GateLimitReached until gates are lifted"
            );
        }
        Ok(())
    }
}

impl GateStore for FleetGateStore {
    fn active_gates(&self, at_micros: i64) -> SqliteResult<Vec<AdmissionGate>> {
        self.reads.active_gates(at_micros)
    }

    fn last_gates(&self) -> Vec<AdmissionGate> {
        self.reads.last_gates()
    }
}

/// A write connection to the control database at `path`.
fn writer(path: &Path) -> SqliteResult<Connection> {
    let conn = Connection::open(path)?;
    conn.busy_timeout(BUSY_TIMEOUT)?;
    Ok(conn)
}
