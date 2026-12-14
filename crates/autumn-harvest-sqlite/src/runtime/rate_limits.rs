//! The operator controls of the circuit breakers and the token buckets.

use std::sync::Arc;

use autumn_harvest::circuit_breaker::{CircuitBreakerRegistry, CircuitSnapshot};

use crate::error::{SqliteError, SqliteResult};
use crate::rate_limit_admin::RatePacing;

impl super::SqliteRuntime {
    /// The circuit breakers of this runtime.
    #[must_use]
    pub fn circuit_breakers(&self) -> Arc<CircuitBreakerRegistry> {
        Arc::clone(&self.breakers)
    }

    /// Force the breaker of `activity` open or closed.
    #[allow(clippy::missing_const_for_fn, reason = "a stub until the port lands")]
    #[must_use]
    pub fn force_circuit(&self, activity: &str, open: bool) -> Option<CircuitSnapshot> {
        let _ = (activity, open);
        None
    }

    /// Set the permanent baseline of the bucket `key`.
    ///
    /// # Errors
    ///
    /// Not built yet.
    pub fn set_rate_limit(&mut self, key: &str, refill_rate: f64, burst: f64) -> SqliteResult<()> {
        let _ = (key, refill_rate, burst);
        Err(SqliteError::InvalidAdmission("not built".into()))
    }

    /// Set the operator override of the bucket `key`.
    ///
    /// # Errors
    ///
    /// Not built yet.
    pub fn set_rate_limit_override(
        &mut self,
        key: &str,
        declared: (f64, f64),
        pacing: RatePacing,
    ) -> SqliteResult<(f64, f64)> {
        let _ = (key, declared, pacing);
        Err(SqliteError::InvalidAdmission("not built".into()))
    }

    /// Clear the operator override of the bucket `key`.
    ///
    /// # Errors
    ///
    /// Not built yet.
    pub fn clear_rate_limit_override(&mut self, key: &str) -> SqliteResult<Option<(f64, f64)>> {
        let _ = key;
        Err(SqliteError::InvalidAdmission("not built".into()))
    }
}
