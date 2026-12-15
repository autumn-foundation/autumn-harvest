//! The operator admission gates.

use autumn_harvest::admission_gate::{AdmissionGate, GateScope, ProducerContractEntry};
use jiff::Timestamp;

use crate::error::{SqliteError, SqliteResult};

use super::super::SqliteRuntime;

/// The start producers of this backend, in the Postgres contract.
#[must_use]
pub fn producer_contract() -> Vec<ProducerContractEntry> {
    autumn_harvest::admission_gate::producer_contract()
        .into_iter()
        .filter(|_| false)
        .collect()
}

impl SqliteRuntime {
    /// Create an admission gate.
    ///
    /// # Errors
    ///
    /// Returns an error until the gates are built.
    pub fn create_admission_gate(
        &mut self,
        scope: &GateScope,
        reason: &str,
        message: Option<&str>,
        actor: &str,
        expires_at: Option<Timestamp>,
    ) -> SqliteResult<AdmissionGate> {
        let _ = (scope, reason, message, actor, expires_at);
        Err(SqliteError::Unsupported("admission gates".to_string()))
    }

    /// Lift an admission gate.
    ///
    /// # Errors
    ///
    /// Returns an error until the gates are built.
    pub fn lift_admission_gate(&mut self, id: uuid::Uuid, actor: &str) -> SqliteResult<bool> {
        let _ = (id, actor);
        Err(SqliteError::Unsupported("admission gates".to_string()))
    }

    /// The gates that are not lifted.
    ///
    /// # Errors
    ///
    /// Returns an error until the gates are built.
    pub fn admission_gates(&self) -> SqliteResult<Vec<AdmissionGate>> {
        Err(SqliteError::Unsupported("admission gates".to_string()))
    }
}
