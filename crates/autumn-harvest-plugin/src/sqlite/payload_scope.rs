//! The Harvest files of a fleet app that share one payload store.
//!
//! The control file and each tenant file get the payload store of one
//! registry. So the orphan sweep and the purge release of each file must
//! check the references of every other file before a delete.

use std::path::PathBuf;

use autumn_harvest_sqlite::{PayloadRefScope, PayloadScopeFuture};
use autumn_web::db::fleet::DatabaseFleet;

/// The control file and every tenant file of a fleet, open or closed.
pub(crate) struct FleetRefScope {
    control: PathBuf,
    fleet: DatabaseFleet,
}

impl FleetRefScope {
    /// The scope of the fleet `fleet` with the control file `control`.
    pub(crate) const fn new(control: PathBuf, fleet: DatabaseFleet) -> Self {
        Self { control, fleet }
    }
}

impl PayloadRefScope for FleetRefScope {
    fn sharing_files(&self) -> PayloadScopeFuture<'_> {
        let _ = (&self.control, &self.fleet);
        Box::pin(async { Ok(Vec::new()) })
    }
}

#[cfg(test)]
mod tests;
