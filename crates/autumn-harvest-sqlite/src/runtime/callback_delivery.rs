//! The completion-callback delivery pump of a runtime.

// The stubs send nothing yet.
#![allow(
    clippy::unused_async,
    clippy::unused_async_trait_impl,
    clippy::missing_const_for_fn
)]

use autumn_harvest::completion_callback::DeliveryAttempt;

use super::SqliteRuntime;
use crate::error::SqliteResult;

/// A batch of claimed deliveries.
pub struct DeliveryClaim {
    _private: (),
}

impl DeliveryClaim {
    /// Send each claimed delivery.
    pub async fn deliver(self) -> DeliveryReport {
        DeliveryReport {
            _claim: self,
            _attempts: Vec::new(),
        }
    }
}

/// A delivered batch.
pub struct DeliveryReport {
    _claim: DeliveryClaim,
    _attempts: Vec<DeliveryAttempt>,
}

impl SqliteRuntime {
    /// Claim the due deliveries.
    ///
    /// # Errors
    ///
    /// Returns a persistence error.
    pub fn claim_completion_deliveries(&self) -> SqliteResult<Option<DeliveryClaim>> {
        Ok(None)
    }

    /// Apply a delivered batch.
    ///
    /// # Errors
    ///
    /// Returns a persistence error.
    pub fn apply_completion_deliveries(&self, _report: DeliveryReport) -> SqliteResult<usize> {
        Ok(0)
    }

    /// Claim, send and apply one batch.
    ///
    /// # Errors
    ///
    /// Returns a persistence error.
    pub async fn fire_due_completion_deliveries(&mut self) -> SqliteResult<usize> {
        Ok(0)
    }

    /// When a delivery is next due.
    ///
    /// # Errors
    ///
    /// Returns a persistence error.
    pub fn completion_delivery_due_at(&self) -> SqliteResult<Option<i64>> {
        Ok(None)
    }
}
