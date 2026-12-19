//! The run tenant reader of the tenant binding layer on SQLite (issue
//! #1977).
//!
//! The binding layer checks that a run belongs to the verified tenant. On
//! Postgres it reads the run row through the storage pool. On SQLite it
//! reads the row through [`RunTenants`].
//!
//! A tenant run lives in the Harvest file of its tenant. With
//! `sqlite_per_tenant`, that is the fleet file of the tenant: the tenant
//! file in a `tenant` fleet, and the slot file in a `slot` fleet. Without a
//! fleet, it is the control file. A run with no tenant stays in the control
//! file.
//!
//! On a `/tenants/{key}` route, the binding layer refuses each key that is
//! not the verified tenant. So the file of the route is the file of the
//! tenant, and the reader needs no route key.

use std::sync::{Arc, OnceLock};

use autumn_harvest::ExecutionId;
use autumn_harvest_sqlite::SqliteError;

use super::{HarvestFleet, HarvestSqlite, HarvestSqliteError};
use crate::tenant::StoreUnavailable;

/// Reads the tenant of a run from the Harvest file of a verified tenant.
#[derive(Clone)]
pub struct RunTenants {
    /// The control Harvest. The startup hook fills it.
    control: Arc<OnceLock<HarvestSqlite>>,
    /// The per-tenant Harvests, when `sqlite_per_tenant` is on.
    fleet: Arc<OnceLock<HarvestFleet>>,
}

impl RunTenants {
    pub(super) const fn new(
        control: Arc<OnceLock<HarvestSqlite>>,
        fleet: Arc<OnceLock<HarvestFleet>>,
    ) -> Self {
        Self { control, fleet }
    }

    /// The Harvest that keeps the runs of `tenant`.
    ///
    /// `Ok(None)` means that the tenant has no file, so it has no run. The
    /// reader never creates a tenant.
    async fn harvest_of(&self, tenant: &str) -> Result<Option<HarvestSqlite>, StoreUnavailable> {
        let Some(fleet) = self.fleet.get() else {
            return self
                .control
                .get()
                .cloned()
                .map(Some)
                .ok_or(StoreUnavailable);
        };
        match fleet.open_existing_for(tenant).await {
            Ok(handle) => Ok(Some(handle)),
            // A key that the fleet refuses, a missing tenant and a tenant in
            // a delete hold no run.
            Err(HarvestSqliteError::Fleet(error)) if error.http_status().is_client_error() => {
                Ok(None)
            }
            Err(error) => {
                tracing::warn!(%error, "harvest: tenant binding could not open the tenant file");
                Err(StoreUnavailable)
            }
        }
    }

    /// The stored tenant of the run `exec` in the file of `tenant`.
    ///
    /// `Ok(None)` means no such run. `Ok(Some(None))` means a run with no
    /// tenant. `Err` means the store is unavailable.
    pub async fn stored_tenant(
        &self,
        tenant: &str,
        exec: ExecutionId,
    ) -> Result<Option<Option<String>>, StoreUnavailable> {
        let Some(harvest) = self.harvest_of(tenant).await? else {
            return Ok(None);
        };
        match harvest.run_tenant(exec).await {
            Ok(owner) => Ok(Some(owner)),
            Err(HarvestSqliteError::Sqlite(SqliteError::ExecutionNotFound(_))) => Ok(None),
            Err(error) => {
                tracing::warn!(%error, "harvest: tenant binding could not read run");
                Err(StoreUnavailable)
            }
        }
    }
}
