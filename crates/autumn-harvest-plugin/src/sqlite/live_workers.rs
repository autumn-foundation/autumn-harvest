//! The live workers of the SQLite worker registry, for a codec key
//! activation.
//!
//! [`CodecKeyFiles::activate_codec_key`](autumn_harvest_sqlite::codec_keys::CodecKeyFiles::activate_codec_key)
//! asks a [`LiveWorkers`] source for the workers that can read each file.
//! The plugin installs a [`RegistryLiveWorkers`] as an app extension once
//! its worker registry opens. An embedder passes it to the activation:
//!
//! ```text
//! state.extension::<RegistryLiveWorkers>() ──► activate_codec_key(.., &source)
//!   each pass, each file ──► read harvest_fleet_workers on the control database
//! ```
//!
//! Any process of the app can open any file, so each file has the same live
//! workers.

use autumn_harvest::codec_key_state::WorkerCapability;
use autumn_harvest_sqlite::codec_keys::{CodecKeyFile, LiveWorkers};
use serde_json::{Value, json};

use super::registry::{Stored, WorkerRegistry};

/// The live workers of the worker registry of the app.
#[derive(Clone)]
pub struct RegistryLiveWorkers {
    registry: WorkerRegistry,
    worker_stale_secs: i64,
}

impl std::fmt::Debug for RegistryLiveWorkers {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("RegistryLiveWorkers")
            .field("worker_stale_secs", &self.worker_stale_secs)
            .finish_non_exhaustive()
    }
}

impl RegistryLiveWorkers {
    /// The source over `registry`, with the liveness window of the app.
    pub(super) const fn new(registry: WorkerRegistry, worker_stale_secs: i64) -> Self {
        Self {
            registry,
            worker_stale_secs,
        }
    }

    /// The liveness window in seconds: twice the heartbeat interval of the
    /// app, as on Postgres.
    #[must_use]
    pub const fn worker_stale_secs(&self) -> i64 {
        self.worker_stale_secs
    }

    /// Each row of the registry. The call blocks until the read ends.
    fn rows(&self) -> Result<Vec<Stored>, String> {
        let registry = self.registry.clone();
        let read = move || {
            std::thread::scope(|scope| {
                scope
                    .spawn(move || {
                        tokio::runtime::Builder::new_current_thread()
                            .enable_all()
                            .build()
                            .map_err(|error| format!("worker registry: no runtime: {error}"))?
                            .block_on(registry.rows())
                    })
                    .join()
                    .map_err(|_| "worker registry: the read panicked".to_owned())?
            })
        };
        match tokio::runtime::Handle::try_current() {
            Ok(handle) if handle.runtime_flavor() == tokio::runtime::RuntimeFlavor::MultiThread => {
                tokio::task::block_in_place(read)
            }
            _ => read(),
        }
    }
}

impl LiveWorkers for RegistryLiveWorkers {
    fn live_workers(&self, _file: &CodecKeyFile) -> Result<Vec<WorkerCapability>, String> {
        Ok(self.rows()?.iter().map(capability).collect())
    }
}

/// The capability of one row. Labels that do not parse read as no labels,
/// so the row blocks as a version-1 worker.
fn capability(row: &Stored) -> WorkerCapability {
    WorkerCapability {
        worker_id: row.worker_id.clone(),
        host: row.host.clone(),
        labels: serde_json::from_str::<Value>(&row.labels).unwrap_or_else(|_| json!({})),
    }
}
