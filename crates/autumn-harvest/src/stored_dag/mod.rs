//! Stored DAG definitions: run a new DAG without a compile (issue #3202).
//!
//! A `#[dag]` function builds a [`DagDefinition`] at registration, and the
//! engine walks that data with [`crate::dag::run_unified_dag`]. A stored DAG
//! is the same data in a JSON document, so a new pipeline needs no new
//! worker build. Its activities stay compiled; the document only wires them.
//!
//! # The parts
//!
//! - [`StoredDagDocument`]: the format, its canonical JSON form and its
//!   SHA-256 content hash. [`StoredDagDocument::compile`] runs every check of
//!   [`DagBuilder::build`](crate::dag::DagBuilder::build).
//! - [`crate::dag_expr`]: the condition language of the `when` field. It
//!   replaces the Rust closure of [`crate::dag::DagTaskRef::condition`].
//! - [`check_document`]: the upload check. It adds the activity catalog and
//!   the DAG linter to the build checks.
//! - [`workflow_info`]: one statically linked workflow,
//!   [`STORED_DAG_WORKFLOW`], that runs every stored DAG. The start input
//!   ([`StoredDagStart`]) carries the whole document and its hash.
//! - [`store`]: the definition store on Postgres. `autumn-harvest-sqlite`
//!   has the same store on `SQLite`. Versions are immutable and keyed by
//!   hash; one active pointer for each name moves by compare-and-swap.
//!
//! # Why a run carries its document
//!
//! A run must keep the definition that it started with, or replay breaks.
//! `WorkflowStarted` records the start input, so a document in the input is
//! pinned by the history itself. An activation changes only new starts, and
//! a worker needs no store lookup and no cache to run or replay.
//!
//! # A start
//!
//! ```rust,no_run
//! use autumn_harvest::stored_dag::{StoredDagDocument, StoredDagStart, STORED_DAG_WORKFLOW};
//!
//! # fn main() -> Result<(), Box<dyn std::error::Error>> {
//! let document = StoredDagDocument::from_json(r#"{
//!     "harvest_dag": 1,
//!     "name": "hello",
//!     "tasks": [{"activity": "say_hello"}]
//! }"#)?;
//! let input = StoredDagStart::new(document, serde_json::json!({"who": "world"}))?.to_value()?;
//! // Start `STORED_DAG_WORKFLOW` with `input` through any start path.
//! # let _ = (STORED_DAG_WORKFLOW, input);
//! # Ok(())
//! # }
//! ```

mod cache;
mod catalog;
mod check;
mod compile;
mod document;
mod source;
pub mod store;
mod workflow;

#[cfg(test)]
mod tests;

pub use crate::workflow_table::{stored_dag_name, stored_dag_workflow_type};
pub use catalog::{DagVersionStore, ExpectedActive, StoreFuture, rollback_target};
pub use check::{ActivityCatalog, CheckedDag, check_document, default_linter};
pub use document::{
    DEFAULT_BACKOFF, DEFAULT_MAX_INTERVAL, DocDuration, MAX_DOCUMENT_BYTES, MAX_NAME_BYTES,
    MAX_TASKS, SCHEMA_VERSION, StoredDagDocument, StoredGate, StoredGateTimeout, StoredInput,
    StoredJitter, StoredRetry, StoredSchedule, StoredTask, StoredTriggerRule, hash_text,
};
#[cfg(feature = "db")]
pub use source::PgDagSource;
pub use source::{
    ActiveDagSource, ActiveFuture, RESOLVE_ACTIVITY, ResolveRequest, StoredDagSource, resolve,
    resolve_activity_info,
};
pub use workflow::{STORED_DAG_WORKFLOW, StoredDagPin, StoredDagStart, workflow_info};

use crate::dag::DagBuildError;

/// Why a stored DAG document is refused.
#[derive(Debug, Clone, PartialEq, thiserror::Error)]
#[non_exhaustive]
pub enum StoredDagError {
    /// The text is not a valid document.
    #[error("the document does not parse: {0}")]
    Parse(String),
    /// The document has a schema version that this build cannot read.
    #[error("the document has schema version {found}; this build reads version {supported}")]
    UnsupportedSchema {
        /// The version in the document.
        found: u32,
        /// The version that this build reads.
        supported: u32,
    },
    /// The canonical form is over [`MAX_DOCUMENT_BYTES`].
    #[error("the document is {bytes} bytes; the limit is {MAX_DOCUMENT_BYTES}")]
    TooLarge {
        /// The size.
        bytes: usize,
    },
    /// The document has no node.
    #[error("the document has no tasks")]
    NoTasks,
    /// The document has more than [`MAX_TASKS`] nodes.
    #[error("the document has {count} tasks; the limit is {MAX_TASKS}")]
    TooManyTasks {
        /// The count.
        count: usize,
    },
    /// A name is empty, too long, or has a control character or an outer
    /// space.
    #[error(
        "the {kind} name {name:?} is not valid; use 1 to {MAX_NAME_BYTES} bytes, no control characters and no outer spaces"
    )]
    InvalidName {
        /// What the name names.
        kind: &'static str,
        /// The name.
        name: String,
    },
    /// A node sets neither or both of `activity` and `signal_gate`.
    #[error("task {index} must set exactly one of `activity` and `signal_gate`")]
    NodeKind {
        /// The position of the node.
        index: usize,
    },
    /// Two nodes have the same name.
    #[error("two tasks are named {node:?}; each node name is unique")]
    DuplicateNode {
        /// The name.
        node: String,
    },
    /// A reference names no node.
    #[error("task {node:?} refers to {reference:?}, which is not a task of this DAG")]
    UnknownNode {
        /// The node that has the reference.
        node: String,
        /// The unknown name.
        reference: String,
    },
    /// A gate sets a field that only an activity has.
    #[error("signal gate {node:?} cannot set `{field}`")]
    GateField {
        /// The gate.
        node: String,
        /// The field.
        field: &'static str,
    },
    /// `map_failure` is set on a node that maps over nothing.
    #[error("task {node:?} sets `map_failure` but has no `map_over`")]
    MapFailureWithoutMap {
        /// The node.
        node: String,
    },
    /// A timeout of zero.
    #[error("task {node:?} has a timeout of zero")]
    ZeroTimeout {
        /// The node.
        node: String,
    },
    /// A retry policy is not valid.
    #[error("task {node:?} has an invalid retry: {message}")]
    InvalidRetry {
        /// The node.
        node: String,
        /// What is wrong.
        message: String,
    },
    /// The `schedule` of the document is not valid.
    #[error("the schedule is not valid: {message}")]
    InvalidSchedule {
        /// What is wrong.
        message: String,
    },
    /// The build checks refused the DAG.
    #[error("the DAG does not build: {0}")]
    Build(DagBuildError),
    /// The activity catalog has no activity of this name.
    #[error("task {node:?} names activity {activity:?}, which no worker in the catalog serves")]
    UnknownActivity {
        /// The node.
        node: String,
        /// The activity name.
        activity: String,
    },
    /// A compiled DAG has a part that a document cannot hold.
    #[error("task {node:?} cannot be stored: {message}")]
    Unrepresentable {
        /// The node.
        node: String,
        /// What is wrong.
        message: String,
    },
    /// A compiled DAG has a condition closure, which a document cannot hold.
    #[error("task {node:?} has a condition closure; use `.when(\"…\")` to store it")]
    ClosureCondition {
        /// The node.
        node: String,
    },
    /// The hash in a start input does not match its document.
    #[error("the stored DAG hash is {expected}, but the document hashes to {actual}")]
    HashMismatch {
        /// The hash in the input.
        expected: String,
        /// The hash of the document.
        actual: String,
    },
    /// A run of `harvest_stored_dag@<name>` holds a document with another name.
    #[error(
        "the workflow type names the stored DAG `{workflow}`, but the document is `{document}`"
    )]
    NameMismatch {
        /// The name in the workflow type.
        workflow: String,
        /// The name in the document.
        document: String,
    },
}
