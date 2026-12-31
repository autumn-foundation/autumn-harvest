//! The one workflow that runs every stored DAG.

use std::future::Future;
use std::pin::Pin;
use std::sync::{Arc, Mutex, PoisonError};

use serde::{Deserialize, Serialize};
use serde_json::Value;

use crate::context::WorkflowContext;
use crate::dag::DagDefinition;
use crate::info::WorkflowInfo;

use super::StoredDagError;
use super::cache::{self, DagCache};
use super::document::{StoredDagDocument, hash_text};

/// The workflow name of every stored DAG run.
pub use crate::workflow_table::STORED_DAG_WORKFLOW;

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
        let name = crate::workflow_table::stored_dag_name(ctx.workflow_type());
        let (dag, input) = match name {
            Some(name) if !is_pinned(&input) => (resolve_by_name(ctx, name).await?, input),
            name => load(name, input).map_err(|e| e.to_string())?,
        };
        crate::dag::walk_dag(ctx, input, dag.execution_levels(), dag.tasks()).await
    })
}

/// Whether a start input carries its own document.
fn is_pinned(input: &Value) -> bool {
    input.get("harvest_stored_dag").is_some()
}

/// Read the active version of `name` and build it.
///
/// The read is an activity on the queue of the run, so history records the
/// version. A replay gets the recorded output and reads no store.
async fn resolve_by_name(ctx: &WorkflowContext, name: &str) -> Result<Arc<DagDefinition>, String> {
    let request = serde_json::json!({ "name": name });
    let output = ctx
        .execute_activity_raw(super::RESOLVE_ACTIVITY, request, ctx.queue_name())
        .await
        .map_err(|e| e.to_string())?;
    check_name(Some(name), &output)
        .and_then(|()| build_pin(cache::shared(), output, "resolve output"))
        .map_err(|e| e.to_string())
}

/// A run of the type `harvest_stored_dag@<name>` must pin a document named
/// `<name>`. So the run list of a name holds only its runs.
fn check_name(name: Option<&str>, pin: &Value) -> Result<(), StoredDagError> {
    let Some(name) = name else {
        return Ok(());
    };
    let document = pin
        .get("document")
        .and_then(|doc| doc.get("name"))
        .and_then(Value::as_str);
    match document {
        Some(document) if document != name => Err(StoredDagError::NameMismatch {
            workflow: name.to_owned(),
            document: document.to_owned(),
        }),
        _ => Ok(()),
    }
}

/// [`StoredDagStart`] with the pin still in JSON.
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct RawStart {
    harvest_stored_dag: Value,
    #[serde(default)]
    input: Value,
}

/// Read, check and build the pinned document of a start input. `name` is the
/// DAG name in the workflow type, if any.
pub(super) fn load(
    name: Option<&str>,
    input: Value,
) -> Result<(Arc<DagDefinition>, Value), StoredDagError> {
    let start: RawStart = serde_json::from_value(input)
        .map_err(|e| StoredDagError::Parse(format!("stored DAG start input: {e}")))?;
    check_name(name, &start.harvest_stored_dag)?;
    let dag = build_pin(cache::shared(), start.harvest_stored_dag, "start input")?;
    Ok((dag, start.input))
}

/// Check and build a [`StoredDagPin`] in JSON, or take the DAG that this
/// process built from an equal pin. `origin` names the pin in a parse error.
pub(super) fn build_pin(
    cache: &Mutex<DagCache>,
    raw: Value,
    origin: &str,
) -> Result<Arc<DagDefinition>, StoredDagError> {
    if let Some(dag) = cache::lookup(cache, &raw) {
        return Ok(dag);
    }
    let pin = StoredDagPin::deserialize(&raw)
        .map_err(|e| StoredDagError::Parse(format!("stored DAG {origin}: {e}")))?;
    let canonical = pin.document.canonical_json()?;
    let actual = hash_text(&canonical);
    if actual != pin.hash {
        return Err(StoredDagError::HashMismatch {
            expected: pin.hash,
            actual,
        });
    }
    let dag = Arc::new(pin.document.compile()?);
    cache.lock().unwrap_or_else(PoisonError::into_inner).put(
        pin.hash,
        raw,
        Arc::clone(&dag),
        canonical.len(),
    );
    Ok(dag)
}
