//! Built-in steps: SQL and HTTP activities that need no compiled code.
//!
//! A stored DAG names its activities in data. Before these steps, each
//! activity was still a compiled `#[activity]`, so a new job with new I/O
//! needed a build and a deploy. A worker that registers [`activities`] and a
//! [`BuiltinSteps`] value runs two generic activities instead:
//!
//! - [`SQL_ACTIVITY`] runs one statement on a database that the worker names.
//! - [`HTTP_ACTIVITY`] sends one request to an endpoint that the worker names.
//!
//! The worker owns every connection string, base URL and credential. A DAG
//! only names a database or an endpoint. So a person who can publish a DAG
//! cannot point a step at a new host or read a secret.
//!
//! ```rust,no_run
//! # #[cfg(feature = "db")]
//! # {
//! use autumn_harvest::builtin_steps::{BuiltinSteps, PostgresTarget};
//!
//! let steps = BuiltinSteps::new()
//!     .sql("warehouse", PostgresTarget::new("postgres://reader@db/warehouse"));
//! let activities = autumn_harvest::builtin_steps::activities();
//! # let _ = (steps, activities);
//! # }
//! ```
//!
//! A node calls a step with its `with:` input:
//!
//! ```json
//! { "activity": "harvest_sql", "id": "stale",
//!   "with": { "database": "warehouse",
//!             "statement": "select id from carts where updated_at < now() - $1::interval",
//!             "params": ["{{ input.age }}"] } }
//! ```

mod failure;
pub mod http;
pub mod sql;

#[cfg(test)]
mod tests;

use std::collections::BTreeMap;
use std::sync::Arc;

use crate::info::ActivityInfo;

pub use failure::StepFailure;
#[cfg(feature = "builtin-http")]
pub use http::ReqwestTransport;
pub use http::{
    HttpEndpoint, HttpMethod, HttpRequest, HttpResponse, HttpTransport, OutboundRequest,
    TransportError,
};
#[cfg(feature = "db")]
pub use sql::PostgresTarget;
pub use sql::{SqlMode, SqlOutput, SqlRequest, SqlTarget};

/// The activity name of the built-in SQL step.
pub const SQL_ACTIVITY: &str = "harvest_sql";

/// The activity name of the built-in HTTP step.
pub const HTTP_ACTIVITY: &str = "harvest_http";

/// The databases and endpoints that the built-in steps can reach.
///
/// Put one value in the shared state of each worker that registers
/// [`activities`]. A step that names a database or an endpoint that is not
/// here fails with a permanent error.
#[derive(Clone, Default)]
pub struct BuiltinSteps {
    sql: BTreeMap<String, Arc<dyn SqlTarget>>,
    http: BTreeMap<String, Arc<HttpEndpoint>>,
}

impl BuiltinSteps {
    /// An empty set. Add databases with [`sql`](Self::sql) and endpoints
    /// with [`http`](Self::http).
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    /// Add the database `name`. A later call with the same name replaces it.
    #[must_use]
    pub fn sql(mut self, name: impl Into<String>, target: impl SqlTarget) -> Self {
        self.sql.insert(name.into(), Arc::new(target));
        self
    }

    /// Add the endpoint `name`. A later call with the same name replaces it.
    #[must_use]
    pub fn http(mut self, name: impl Into<String>, endpoint: HttpEndpoint) -> Self {
        self.http.insert(name.into(), Arc::new(endpoint));
        self
    }

    /// The database names, in order.
    pub fn databases(&self) -> impl Iterator<Item = &str> {
        self.sql.keys().map(String::as_str)
    }

    /// The endpoint names, in order.
    pub fn endpoints(&self) -> impl Iterator<Item = &str> {
        self.http.keys().map(String::as_str)
    }

    pub(crate) fn sql_target(&self, name: &str) -> Option<&Arc<dyn SqlTarget>> {
        self.sql.get(name)
    }

    pub(crate) fn http_endpoint(&self, name: &str) -> Option<&Arc<HttpEndpoint>> {
        self.http.get(name)
    }
}

impl std::fmt::Debug for BuiltinSteps {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("BuiltinSteps")
            .field("databases", &self.sql.keys().collect::<Vec<_>>())
            .field("endpoints", &self.http.keys().collect::<Vec<_>>())
            .finish()
    }
}

/// The [`ActivityInfo`] values of both built-in steps.
///
/// Register them next to [`crate::stored_dag::workflow_info`], and put a
/// [`BuiltinSteps`] value in the shared state of the worker.
#[must_use]
pub fn activities() -> Vec<ActivityInfo> {
    vec![sql::activity_info(), http::activity_info()]
}

/// The info of one built-in step. Each attempt has a deadline of
/// `start_to_close`. The step itself decides which failures can retry, so the
/// policy here only sets the attempt count and the backoff.
fn step_info(name: &'static str, handler: crate::info::ActivityHandlerFn) -> ActivityInfo {
    ActivityInfo {
        name,
        module: module_path!(),
        default_retry_policy: Some(crate::policy::RetryPolicy::exponential(
            3,
            std::time::Duration::from_secs(1),
        )),
        default_start_to_close: Some(std::time::Duration::from_secs(60)),
        default_heartbeat_timeout: None,
        default_schedule_to_start: None,
        default_queue: None,
        max_concurrent: None,
        concurrency_key: None,
        default_schedule_to_close: None,
        is_local: false,
        max_input_bytes: Some(MAX_INPUT_BYTES),
        max_result_bytes: None,
        rate_limit_rps: None,
        rate_limit_burst: None,
        rate_limit_key: None,
        rate_limit_key_expr: None,
        circuit_breaker: None,
        requires: None,
        handler,
        input_schema: None,
        output_schema: None,
    }
}

/// The largest step input, in bytes.
pub const MAX_INPUT_BYTES: u64 = 256 * 1024;

/// The time that a step keeps free before the attempt deadline.
///
/// A step must classify its own failure before the worker times out the
/// attempt. A worker timeout can retry, and a retry of a write that already
/// landed writes twice.
pub const DEADLINE_RESERVE: std::time::Duration = std::time::Duration::from_secs(2);

/// The time that a step can use: the attempt time left, less
/// [`DEADLINE_RESERVE`]. `None` means no attempt deadline.
///
/// # Errors
///
/// A retryable `StepNoTime` failure when less than the reserve is left. The
/// step sends nothing in that case.
pub fn step_budget(
    remaining: Option<std::time::Duration>,
) -> Result<Option<std::time::Duration>, StepFailure> {
    match remaining {
        None => Ok(None),
        Some(left) if left > DEADLINE_RESERVE => Ok(left.checked_sub(DEADLINE_RESERVE)),
        Some(_) => Err(StepFailure::retryable(
            "StepNoTime",
            "too little attempt time is left to start the step",
        )),
    }
}

/// The shorter of a configured timeout and the step budget.
#[must_use]
pub fn bounded(
    timeout: std::time::Duration,
    budget: Option<std::time::Duration>,
) -> std::time::Duration {
    budget.map_or(timeout, |b| timeout.min(b))
}

/// The [`BuiltinSteps`] of the worker, or a permanent failure.
fn steps(ctx: &crate::context::ActivityContext) -> Result<&BuiltinSteps, StepFailure> {
    ctx.state::<BuiltinSteps>().ok_or_else(|| {
        StepFailure::permanent(
            "BuiltinStepsMissing",
            "this worker has no BuiltinSteps in its shared state",
        )
    })
}
