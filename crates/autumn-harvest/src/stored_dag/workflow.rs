//! The one workflow that runs every stored DAG.

use std::future::Future;
use std::pin::Pin;

use serde::{Deserialize, Serialize};
use serde_json::Value;

use crate::context::WorkflowContext;
use crate::info::WorkflowInfo;

use super::StoredDagError;
use super::document::StoredDagDocument;

/// The workflow name of every stored DAG run.
pub const STORED_DAG_WORKFLOW: &str = "harvest_stored_dag";

/// The start input of a stored DAG run.
///
/// The run carries its whole document. `WorkflowStarted` records the input,
/// so the definition of a run is in its history. A later activation cannot
/// change it, and a replay needs no lookup.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct StoredDagStart {
    /// The pinned definition.
    pub harvest_stored_dag: StoredDagPin,
    /// The DAG input. Activity nodes without `input_from` get it.
    #[serde(default)]
    pub input: Value,
}

/// The definition that a run is pinned to.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct StoredDagPin {
    /// The content hash of `document`. The workflow checks it on each run.
    pub hash: String,
    /// The document.
    pub document: StoredDagDocument,
}

impl StoredDagStart {
    /// The start input for a run of `document` with `input`.
    ///
    /// # Errors
    ///
    /// Returns the error of [`StoredDagDocument::content_hash`].
    pub fn new(document: StoredDagDocument, input: Value) -> Result<Self, StoredDagError> {
        Ok(Self {
            harvest_stored_dag: StoredDagPin {
                hash: document.content_hash()?,
                document,
            },
            input,
        })
    }

    /// The JSON value to pass as the workflow input.
    ///
    /// # Errors
    ///
    /// Returns [`StoredDagError::Parse`] when a number is not finite.
    pub fn to_value(&self) -> Result<Value, StoredDagError> {
        serde_json::to_value(self).map_err(|e| StoredDagError::Parse(e.to_string()))
    }
}

/// The [`WorkflowInfo`] of [`STORED_DAG_WORKFLOW`]. Register it on each
/// worker that runs stored DAGs, next to the activities that the DAGs name.
///
/// ```rust,no_run
/// let workflows = vec![autumn_harvest::stored_dag::workflow_info()];
/// ```
///
/// The handler is one statically linked function. It reads the document
/// from the start input, checks its hash, builds it, and hands it to the
/// same level walker as a `#[dag]`, [`crate::dag::run_unified_dag`]. So a
/// stored DAG adds no new history shape and no new event.
#[must_use]
pub fn workflow_info() -> WorkflowInfo {
    WorkflowInfo {
        mcp_hints: crate::McpHints::DEFAULT,
        name: STORED_DAG_WORKFLOW,
        module: module_path!(),
        handler: handle,
        execution_timeout: None,
        chain_execution_timeout: None,
        sla: None,
        concurrency: None,
        debounce: None,
        batch: None,
        throttle: None,
        quota: None,
        max_input_bytes: None,
        owner: None,
        runbook_url: None,
        severity: None,
        description: Some("Runs a stored DAG definition from its start input."),
        input_schema: None,
        output_schema: None,
        error_schema: None,
        retry_policy: None,
        mcp: false,
        // A stored DAG names its activities in data. The upload checks them
        // against the activity catalog (see `check_document`).
        declared_activities: None,
        declared_children: None,
    }
}

fn handle(
    ctx: &WorkflowContext,
    input: Value,
) -> Pin<Box<dyn Future<Output = Result<Value, String>> + Send + '_>> {
    Box::pin(async move {
        let (levels, tasks, input) = load(input).map_err(|e| e.to_string())?;
        crate::dag::run_unified_dag(ctx, input, levels, tasks).await
    })
}

/// Read, check and build the pinned document of a start input.
///
/// The build is synchronous, so the non-`Send` builder drops before the
/// walk awaits.
type Loaded = (Vec<Vec<usize>>, Vec<crate::dag::DagTask>, Value);

pub(super) fn load(input: Value) -> Result<Loaded, StoredDagError> {
    let start: StoredDagStart = serde_json::from_value(input)
        .map_err(|e| StoredDagError::Parse(format!("stored DAG start input: {e}")))?;
    let pin = start.harvest_stored_dag;
    let actual = pin.document.content_hash()?;
    if actual != pin.hash {
        return Err(StoredDagError::HashMismatch {
            expected: pin.hash,
            actual,
        });
    }
    let definition = pin.document.compile()?;
    Ok((
        definition.execution_levels().to_vec(),
        definition.tasks().to_vec(),
        start.input,
    ))
}
