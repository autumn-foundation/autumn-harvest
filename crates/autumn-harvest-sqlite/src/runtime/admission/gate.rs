//! The operator admission gates.
//!
//! The rules follow the Postgres `admission_gate` module:
//!
//! - A gate is one row in `harvest_admission_gates` of the Harvest file. So
//!   a gate survives a reopen, and each process on the file sees it.
//! - Each start producer reads the active gates in its start transaction.
//!   This backend keeps no gate cache, so a create or a lift binds on the
//!   next start.
//! - The match is [`check_admission`], the Postgres rule. A run on this
//!   backend has the queue `default` and the shard 0. The owner is the
//!   `owner` of the registered type.
//! - The expiry uses the wall clock, as `check_admission` does. A lift
//!   keeps the row, so the row stays as an audit of the gate.
//! - The active gates have a cap of [`MAX_ACTIVE_GATES`]. One write
//!   transaction counts and adds, so two creates cannot pass the cap.

use autumn_harvest::admission_gate::{
    AdmissionGate, AdmissionGateId, GateScope, MAX_ACTIVE_GATES, ProducerContractEntry,
    StartProducer, check_admission, reason_label,
};
use autumn_harvest::telemetry::MetricsRecorder;
use jiff::Timestamp;
use rusqlite::{Connection, Row, TransactionBehavior, params};

use crate::error::{SqliteError, SqliteResult};

use super::super::SqliteRuntime;

/// The queue of each run on this backend, the Postgres default queue.
const QUEUE: &str = "default";

/// The shard of each run on this backend.
const SHARD: i32 = 0;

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

/// The gates that are not lifted, oldest first. With `active_at`, the read
/// also leaves out each gate that expires at or before that time.
fn read_gates(conn: &Connection, active_at: Option<i64>) -> SqliteResult<Vec<AdmissionGate>> {
    let mut stmt = conn.prepare_cached(
        "SELECT id, scope_kind, scope_value, reason, message, created_by, created_at, \
         expires_at FROM harvest_admission_gates \
         WHERE lifted_at IS NULL AND (?1 IS NULL OR expires_at IS NULL OR expires_at > ?1) \
         ORDER BY created_at, rowid",
    )?;
    let mut rows = stmt.query(params![active_at])?;
    let mut gates = Vec::new();
    while let Some(row) = rows.next()? {
        gates.extend(gate_of(row)?);
    }
    Ok(gates)
}

/// The first active gate that matches a new run of `workflow_name`, or
/// `None`. A producer that answers a block with no error, such as the
/// schedule tick, reads the gate here.
///
/// # Errors
///
/// Returns a persistence error if the gates cannot be read.
pub(in crate::runtime) fn blocking_gate(
    conn: &Connection,
    workflow_name: &str,
    owner: Option<&str>,
) -> SqliteResult<Option<AdmissionGate>> {
    let gates = read_gates(conn, Some(Timestamp::now().as_microsecond()))?;
    Ok(check_admission(&gates, workflow_name, QUEUE, SHARD, owner).cloned())
}

/// Refuse a new run of `workflow_name` that an active gate matches.
///
/// Each start producer calls this inside its start transaction, before it
/// writes the run. A path that attaches to a live run admits no run, so it
/// does not call this. A refusal counts one `harvest.admission.blocked` on
/// `metrics`, as the Postgres start primitive does.
///
/// # Errors
///
/// - [`SqliteError::AdmissionBlocked`] with the first matching gate.
/// - A persistence error if the gates cannot be read.
pub(in crate::runtime) fn check(
    conn: &Connection,
    metrics: &dyn MetricsRecorder,
    workflow_name: &str,
    owner: Option<&str>,
) -> SqliteResult<()> {
    blocking_gate(conn, workflow_name, owner)?.map_or(Ok(()), |gate| {
        count_block(metrics, &gate);
        Err(SqliteError::AdmissionBlocked {
            gate_id: gate.id.0,
            reason: gate.reason,
        })
    })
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

    /// [`check`] a new run of `workflow_name` with the owner of its policy,
    /// on the file and the recorder of this runtime.
    ///
    /// # Errors
    ///
    /// The errors of [`check`].
    pub(in crate::runtime) fn check_gate(&self, workflow_name: &str) -> SqliteResult<()> {
        let owner = self.gate_owner(workflow_name);
        check(&self.conn, &*self.metrics, workflow_name, owner)
    }

    /// Create an admission gate, as the Postgres `create_gate` does.
    ///
    /// A gate blocks each new run that its scope matches until a lift or
    /// its expiry. A start that attaches to a live run is not blocked.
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
        let tx = self
            .conn
            .transaction_with_behavior(TransactionBehavior::Immediate)?;
        if read_gates(&tx, Some(now.as_microsecond()))?.len() >= MAX_ACTIVE_GATES {
            return Err(SqliteError::GateLimitReached {
                limit: MAX_ACTIVE_GATES,
            });
        }
        tx.execute(
            "INSERT INTO harvest_admission_gates \
             (id, scope_kind, scope_value, reason, message, created_at, created_by, expires_at) \
             VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8)",
            params![
                gate.id.0.to_string(),
                scope.kind_str(),
                scope.value_str(),
                gate.reason,
                gate.message,
                now.as_microsecond(),
                gate.created_by,
                gate.expires_at.map(Timestamp::as_microsecond),
            ],
        )?;
        tx.commit()?;
        Ok(gate)
    }

    /// Lift an admission gate, as the Postgres `lift_gate` does.
    ///
    /// Returns `false` for an unknown gate and for a gate that is already
    /// lifted. So a repeat lift changes nothing.
    ///
    /// # Errors
    ///
    /// Returns a persistence error if the lift cannot be written.
    pub fn lift_admission_gate(&mut self, id: uuid::Uuid, actor: &str) -> SqliteResult<bool> {
        let lifted = self.conn.execute(
            "UPDATE harvest_admission_gates SET lifted_at = ?2, lifted_by = ?3 \
             WHERE id = ?1 AND lifted_at IS NULL",
            params![id.to_string(), Timestamp::now().as_microsecond(), actor],
        )?;
        Ok(lifted > 0)
    }

    /// The gates that are not lifted, oldest first, as the Postgres
    /// `list_gates` reads them. The list keeps an expired gate.
    ///
    /// # Errors
    ///
    /// Returns a persistence error if the gates cannot be read.
    pub fn admission_gates(&self) -> SqliteResult<Vec<AdmissionGate>> {
        read_gates(&self.conn, None)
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
        read_gates(&self.conn, None)
    }
}
