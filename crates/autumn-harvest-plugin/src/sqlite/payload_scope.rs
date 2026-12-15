//! The Harvest files of a fleet app that share one payload store.
//!
//! The control file and each tenant file get the payload store of one
//! registry. So the orphan sweep and the purge release of each file must
//! check the references of every other file before a delete. A fleet that
//! can hold a tenant file away from this disk has no complete set, so its
//! deletes stay off.

use std::path::{Path, PathBuf};
use std::sync::Arc;

use autumn_harvest_sqlite::{PayloadRefScope, PayloadScopeError, PayloadScopeFuture};
use autumn_web::db::fleet::DatabaseFleet;

use super::fleet::tenant_harvest_file;

/// The control file and every tenant file of a fleet, open or closed.
pub struct FleetRefScope {
    control: PathBuf,
    fleet: DatabaseFleet,
}

impl FleetRefScope {
    /// The scope of the fleet `fleet` with the control file `control`.
    pub const fn new(control: PathBuf, fleet: DatabaseFleet) -> Self {
        Self { control, fleet }
    }

    /// The shared scope of `fleet` with the control file `control`.
    ///
    /// Each file of a fleet app gets the one payload store, so a delete
    /// checks the control file and every tenant file.
    pub fn shared(control: &Path, fleet: &DatabaseFleet) -> Arc<dyn PayloadRefScope> {
        Arc::new(Self::new(control.to_path_buf(), fleet.clone()))
    }
}

impl PayloadRefScope for FleetRefScope {
    /// The control file and the Harvest file of each tenant database.
    ///
    /// The listing finds each database on disk, open or closed. The open
    /// keys add an open tenant that the listing skips, such as a link. A
    /// fleet with ownership keeps the files of other slots on other hosts.
    /// So it cannot name every file, and the scope reports it incomplete.
    ///
    /// A fleet that restores a missing tenant is incomplete too. Such a
    /// tenant can exist only in its replica, for example on a new host.
    /// Its Harvest file comes back at its next open, with its references.
    /// The disk cannot show that tenant, so a delete stays off.
    fn sharing_files(&self) -> PayloadScopeFuture<'_> {
        Box::pin(async move {
            if self.fleet.ownership().is_some() {
                return Err(PayloadScopeError::Incomplete(
                    "the fleet has ownership, so other hosts hold some tenant files".to_owned(),
                ));
            }
            if self
                .fleet
                .replication()
                .is_some_and(|replication| replication.restores_missing())
            {
                return Err(PayloadScopeError::Incomplete(
                    "the fleet restores missing tenants, so a replica can hold a tenant file \
                     that is not on disk"
                        .to_owned(),
                ));
            }
            let mut keys = self
                .fleet
                .list()
                .await
                .map_err(|error| PayloadScopeError::Unreadable(error.to_string()))?;
            keys.extend(self.fleet.open_keys());
            keys.sort();
            keys.dedup();
            let mut files = Vec::with_capacity(keys.len() + 1);
            files.push(self.control.clone());
            files.extend(
                keys.iter()
                    .map(|key| tenant_harvest_file(&self.fleet.path_of(key))),
            );
            Ok(files)
        })
    }
}

#[cfg(test)]
mod tests;
