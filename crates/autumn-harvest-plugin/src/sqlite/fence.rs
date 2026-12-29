//! The write fence of a tenant Harvest file.
//!
//! A fleet tenant opens its Harvest file under the ownership epoch of its
//! database. The fleet checks that epoch at the open and at the replica. The
//! commit hook of `autumn_harvest_sqlite::fence` checks it inside each
//! `COMMIT` too, with [`FleetWriteFence`].
//!
//! ```text
//! commit ──► hook ──► admits()? ── yes ──► the commit lands
//!                         │
//!                         no ──► ROLLBACK, SqliteError::Fenced (421)
//!                                the driver stops, its slot clears,
//!                                the plugin closes the tenant
//! ```
//!
//! The fence reads memory only, so it is safe inside the hook. The local
//! lease of the fleet ownership ends a third of its time before another
//! host can claim the slot. So this host stops its commits first.

use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};

use autumn_harvest_sqlite::fence::WriteFence;
use autumn_web::db::fleet::{DatabaseFleet, FleetDatabase};
use autumn_web::db::fleet_ownership::FleetOwnership;
use autumn_web::lock::FencingToken;
use tokio_util::sync::CancellationToken;

/// Admits a commit while this host holds the slot of the tenant at the
/// epoch of its open. A tenant that the fleet closes admits no commit.
pub struct FleetWriteFence {
    /// The ownership of the fleet. `None` with no ownership.
    ownership: Option<Arc<FleetOwnership>>,
    /// The routing slot of the tenant.
    slot: u16,
    /// The epoch that the tenant database opened under.
    epoch: Option<FencingToken>,
    /// Cancelled when the fleet begins to close the tenant.
    closed: CancellationToken,
    /// Set when the fence refuses a commit. It never clears.
    tripped: AtomicBool,
}

impl std::fmt::Debug for FleetWriteFence {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("FleetWriteFence")
            .field("slot", &self.slot)
            .field("epoch", &self.epoch)
            .field("tripped", &self.tripped())
            .finish_non_exhaustive()
    }
}

impl FleetWriteFence {
    /// The fence of the open tenant database `db` of `fleet`.
    pub fn of(fleet: &DatabaseFleet, db: &FleetDatabase) -> Self {
        Self {
            ownership: fleet.ownership().cloned(),
            slot: db.key().routing_slot(),
            epoch: db.epoch(),
            closed: db.closed().clone(),
            tripped: AtomicBool::new(false),
        }
    }

    /// The fence of the shared control file. It admits a commit while this
    /// host holds the control slot `slot` at `epoch`.
    pub fn of_slot(ownership: Arc<FleetOwnership>, slot: u16, epoch: FencingToken) -> Self {
        Self {
            ownership: Some(ownership),
            slot,
            epoch: Some(epoch),
            closed: CancellationToken::new(),
            tripped: AtomicBool::new(false),
        }
    }

    /// Whether this host may commit to the file now. It never trips the
    /// fence, so a caller can ask before it starts a driver.
    pub fn holds(&self) -> bool {
        !self.closed.is_cancelled()
            && self
                .ownership
                .as_ref()
                .is_none_or(|ownership| ownership.epoch_for(self.slot) == self.epoch)
    }

    /// Whether the fence has refused a commit. A driver behind a tripped
    /// fence has stopped, or stops after its current step.
    pub fn tripped(&self) -> bool {
        self.tripped.load(Ordering::Acquire)
    }
}

/// The refusal of a call to a tenant whose fence refuses writes.
pub fn fenced(detail: impl Into<String>) -> super::HarvestSqliteError {
    super::HarvestSqliteError::Sqlite(autumn_harvest_sqlite::SqliteError::Fenced {
        detail: detail.into(),
    })
}

impl WriteFence for FleetWriteFence {
    fn admits(&self) -> bool {
        let holds = self.holds();
        if !holds {
            self.tripped.store(true, Ordering::Release);
        }
        holds
    }

    fn epoch(&self) -> Option<u64> {
        self.epoch.map(FencingToken::get)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn fence(closed: &CancellationToken) -> FleetWriteFence {
        FleetWriteFence {
            ownership: None,
            slot: 7,
            epoch: None,
            closed: closed.clone(),
            tripped: AtomicBool::new(false),
        }
    }

    /// With no ownership, the fence follows the close of the tenant. Only a
    /// refused commit trips it.
    #[test]
    fn a_close_trips_the_fence_at_the_next_commit() {
        let closed = CancellationToken::new();
        let fence = fence(&closed);
        assert!(fence.admits());
        assert_eq!(WriteFence::epoch(&fence), None);
        closed.cancel();
        assert!(!fence.holds());
        assert!(!fence.tripped(), "a question never trips the fence");
        assert!(!fence.admits());
        assert!(fence.tripped());
    }
}
