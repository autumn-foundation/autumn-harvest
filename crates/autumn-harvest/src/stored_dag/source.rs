//! Runs by name: the active version of a stored DAG, read when a run starts.
//!
//! A schedule fires the workflow type `harvest_stored_dag@<name>` with only
//! the DAG input. The run then reads the active version of `<name>` through
//! the activity [`RESOLVE_ACTIVITY`]. `ActivityCompleted` records the
//! document, so the run keeps that version for its whole life and a replay
//! reads no store. The next fire reads the store again, so a new activation
//! needs no restart and no schedule change.

use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;

use serde::{Deserialize, Serialize};
use serde_json::Value;

use crate::context::ActivityContext;
use crate::failure::{ActivityFailure, IntoActivityErrorString};
use crate::info::ActivityInfo;

use super::StoredDagError;
use super::store::StoredDagRow;
use super::workflow::StoredDagPin;

/// The activity that reads the active version of a stored DAG name.
pub const RESOLVE_ACTIVITY: &str = "harvest_stored_dag_resolve";

/// The future of [`ActiveDagSource::active`].
pub type ActiveFuture<'a> =
    Pin<Box<dyn Future<Output = Result<Option<StoredDagRow>, String>> + Send + 'a>>;

/// A store that gives the active version of a stored DAG name.
///
/// [`PgDagSource`] reads the Postgres store. `autumn-harvest-sqlite` has one
/// for its `SQLite` store.
pub trait ActiveDagSource: Send + Sync {
    /// The active version of `name`, or `None` when the name has none.
    fn active<'a>(&'a self, name: &'a str) -> ActiveFuture<'a>;
}

/// The store that [`RESOLVE_ACTIVITY`] reads. Put one in the shared state of
/// each worker that runs stored DAGs by name.
#[derive(Clone)]
pub struct StoredDagSource(Arc<dyn ActiveDagSource>);

impl StoredDagSource {
    /// A source over `store`.
    pub fn new(store: impl ActiveDagSource + 'static) -> Self {
        Self(Arc::new(store))
    }

    /// The active version of `name`.
    ///
    /// # Errors
    ///
    /// The text of a failed read.
    pub async fn active(&self, name: &str) -> Result<Option<StoredDagRow>, String> {
        self.0.active(name).await
    }
}

impl std::fmt::Debug for StoredDagSource {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("StoredDagSource")
    }
}

/// The input of [`RESOLVE_ACTIVITY`].
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ResolveRequest {
    /// The stored DAG name.
    pub name: String,
}

/// The [`ActivityInfo`] of [`RESOLVE_ACTIVITY`]. Register it next to
/// [`super::workflow_info`] on each worker that runs stored DAGs by name.
#[must_use]
pub fn resolve_activity_info() -> ActivityInfo {
    ActivityInfo {
        name: RESOLVE_ACTIVITY,
        module: module_path!(),
        default_retry_policy: Some(crate::policy::RetryPolicy::exponential(
            5,
            std::time::Duration::from_secs(1),
        )),
        default_start_to_close: Some(std::time::Duration::from_secs(30)),
        default_heartbeat_timeout: None,
        default_schedule_to_start: None,
        default_queue: None,
        max_concurrent: None,
        concurrency_key: None,
        default_schedule_to_close: None,
        is_local: false,
        max_input_bytes: Some(4096),
        max_result_bytes: None,
        rate_limit_rps: None,
        rate_limit_burst: None,
        rate_limit_key: None,
        rate_limit_key_expr: None,
        circuit_breaker: None,
        requires: None,
        handler: handle,
        input_schema: None,
        output_schema: None,
    }
}

fn handle(
    ctx: &ActivityContext,
    input: Value,
) -> Pin<Box<dyn Future<Output = Result<Value, String>> + Send + '_>> {
    Box::pin(async move {
        let Some(source) = ctx.state::<StoredDagSource>() else {
            return Err(permanent(
                "StoredDagSourceMissing",
                "this worker has no StoredDagSource in its shared state",
            ));
        };
        resolve(source, input).await
    })
}

/// Read the active version for one [`RESOLVE_ACTIVITY`] input.
///
/// A missing name, a damaged row or a bad input fails permanently. A failed
/// read can retry.
///
/// # Errors
///
/// The error payload of the activity.
pub async fn resolve(source: &StoredDagSource, input: Value) -> Result<Value, String> {
    let request: ResolveRequest = serde_json::from_value(input)
        .map_err(|e| permanent("BadResolveInput", format!("bad resolve input: {e}")))?;
    let row = source
        .active(&request.name)
        .await
        .map_err(|e| ActivityFailure::retryable("StoredDagReadFailed", e).into_error_payload())?
        .ok_or_else(|| {
            permanent(
                "NoActiveVersion",
                format!("the stored DAG `{}` has no active version", request.name),
            )
        })?;
    let document = row
        .parse_document()
        .map_err(|e| permanent("DamagedVersion", e.to_string()))?;
    serde_json::to_value(StoredDagPin {
        hash: row.hash,
        document,
    })
    .map_err(|e| permanent("DamagedVersion", e.to_string()))
}

fn permanent(error_type: &str, message: impl Into<String>) -> String {
    ActivityFailure::non_retryable(error_type, message).into_error_payload()
}

/// The pin that [`RESOLVE_ACTIVITY`] returned.
pub(super) fn pin_from_output(output: Value) -> Result<StoredDagPin, StoredDagError> {
    serde_json::from_value(output)
        .map_err(|e| StoredDagError::Parse(format!("stored DAG resolve output: {e}")))
}

/// The active versions of the Postgres store.
#[cfg(feature = "db")]
#[derive(Clone)]
pub struct PgDagSource {
    pool: crate::worker::DbPool,
}

#[cfg(feature = "db")]
impl PgDagSource {
    /// A source over the Harvest pool that holds the store.
    #[must_use]
    pub const fn new(pool: crate::worker::DbPool) -> Self {
        Self { pool }
    }

    /// The pool of the store.
    #[must_use]
    pub const fn pool(&self) -> &crate::worker::DbPool {
        &self.pool
    }
}

#[cfg(feature = "db")]
impl ActiveDagSource for PgDagSource {
    fn active<'a>(&'a self, name: &'a str) -> ActiveFuture<'a> {
        Box::pin(async move {
            let mut conn = self.pool.get().await.map_err(|e| e.to_string())?;
            super::store::active_dag_definition(&mut conn, name)
                .await
                .map_err(|e| e.to_string())
        })
    }
}
