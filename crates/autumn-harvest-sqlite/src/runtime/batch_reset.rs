//! Batch reset of a cohort of workflow runs.
//!
//! The rules follow the Postgres `POST /workflows/batch_reset`:
//!
//! - The filter must name at least one state, a workflow type or a search
//!   attribute predicate. With no state, the cohort is every run that a
//!   reset can seal: `RUNNING`, `PAUSED`, `FAILED`, `CANCELLED` and
//!   `TIMED_OUT`.
//! - A cohort over [`BATCH_RESET_MAX_COHORT`] runs is refused before any
//!   run is reset.
//! - Each run of the cohort is resolved first. A run that the batch cannot
//!   reset is skipped with a typed reason. A preview stops there.
//! - Otherwise each resolved run is reset with the terminal opt-in. The
//!   reset resolves the point again, so the report holds the event id that
//!   the reset used.
//!
//! Every run of the cohort is in the report, so the batch never drops a run.

use autumn_harvest::ExecutionId;
use autumn_harvest::batch::BatchFilter;
use autumn_harvest::reset_plan::{
    BatchResetItem, BatchResetOutcome, ResetPoint, ResetSignalReapplyPolicy, ResetSkipReason,
    WorkflowResetRequest, batch_skip_reason,
};
use serde::{Deserialize, Serialize};

use crate::batch::{self, States};
use crate::error::{SqliteError, SqliteResult};

use super::SqliteRuntime;
use super::reset::resolve_batch_one;

/// The largest cohort of a batch reset. Postgres has the same bound.
pub const BATCH_RESET_MAX_COHORT: usize = 1000;

/// The states of the cohort when the filter names none.
const RESET_ADMISSIBLE: &[&str] = &["RUNNING", "PAUSED", "FAILED", "CANCELLED", "TIMED_OUT"];

/// The refusal of an empty filter. It is the Postgres text.
const EMPTY_FILTER: &str =
    "filter must not be empty — specify at least one of states, workflow_name, or search_attrs";

/// A batch reset request, with the fields of the Postgres request body.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct BatchResetRequest {
    /// The filter that picks the cohort.
    pub filter: BatchFilter,
    /// The logical point. Each run resolves it against its own history.
    pub reset_point: ResetPoint,
    /// The reason that each new run and each sealed run record.
    pub reason: String,
    /// The operator who asked for the reset.
    pub operator_id: String,
    /// What the new runs do with the undelivered signals of their sources.
    #[serde(default)]
    pub signal_reapply: ResetSignalReapplyPolicy,
    /// `true` resolves each point and resets nothing.
    #[serde(default)]
    pub preview: bool,
}

/// The report of a batch reset, with the fields of the Postgres response.
///
/// The management API adds its `status`. A single `SQLite` file has no
/// unavailable shard, so that status is always `complete`.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct BatchResetReport {
    /// Whether the request was a preview.
    pub preview: bool,
    /// The number of runs in the cohort.
    pub total: usize,
    /// The number of runs that the batch reset.
    pub reset_count: usize,
    /// The number of runs that the batch skipped.
    pub skipped_count: usize,
    /// One item for each run of the cohort.
    pub items: Vec<BatchResetItem>,
}

/// A skipped item of `exec`.
fn skipped(exec: ExecutionId, resolved: Option<i64>, reason: ResetSkipReason) -> BatchResetItem {
    BatchResetItem {
        exec_id: exec.to_string(),
        outcome: BatchResetOutcome::Skipped,
        resolved_event_id: resolved,
        new_exec_id: None,
        skip_reason: Some(reason),
    }
}

impl SqliteRuntime {
    /// Reset each run that `request.filter` matches.
    ///
    /// The module documentation gives the rules. A storage error on one run
    /// skips that run with an `infrastructure_error` reason, as on
    /// Postgres. The other runs go on.
    ///
    /// # Errors
    ///
    /// Returns [`SqliteError::InvalidBatch`] for an empty filter or a cohort
    /// over [`BATCH_RESET_MAX_COHORT`], or a persistence error when the
    /// cohort cannot be read.
    pub fn batch_reset(&mut self, request: &BatchResetRequest) -> SqliteResult<BatchResetReport> {
        if request.filter.is_empty() {
            return Err(SqliteError::InvalidBatch(EMPTY_FILTER.to_string()));
        }
        let filter = &request.filter;
        let defaults: Vec<String>;
        let states = if filter.states.is_empty() {
            defaults = RESET_ADMISSIBLE.iter().map(|s| (*s).to_string()).collect();
            &defaults
        } else {
            &filter.states
        };
        let cohort = batch::targets(
            &self.conn,
            States::Only(states),
            filter.workflow_name.as_deref(),
            &filter.search_attrs,
            Some(BATCH_RESET_MAX_COHORT + 1),
        )?;
        if cohort.len() > BATCH_RESET_MAX_COHORT {
            return Err(SqliteError::InvalidBatch(format!(
                "cohort size ({}) exceeds DEFAULT_BATCH_RESET_MAX_COHORT \
                 ({BATCH_RESET_MAX_COHORT}); narrow the filter or use a streaming API",
                cohort.len()
            )));
        }
        let mut items = Vec::with_capacity(cohort.len());
        for target in cohort {
            items.push(self.batch_reset_one(target.exec, request));
        }
        let reset_count = items
            .iter()
            .filter(|item| item.outcome == BatchResetOutcome::Reset)
            .count();
        let skipped_count = items
            .iter()
            .filter(|item| item.outcome == BatchResetOutcome::Skipped)
            .count();
        Ok(BatchResetReport {
            preview: request.preview,
            total: items.len(),
            reset_count,
            skipped_count,
            items,
        })
    }

    /// The item of one run of a batch reset.
    fn batch_reset_one(
        &mut self,
        exec: ExecutionId,
        request: &BatchResetRequest,
    ) -> BatchResetItem {
        let resolved = match resolve_batch_one(
            &self.conn,
            exec,
            &request.reset_point,
            request.signal_reapply,
        ) {
            Err(error) => {
                return skipped(
                    exec,
                    None,
                    ResetSkipReason::InfrastructureError {
                        message: format!("resolve failed: {error}"),
                    },
                );
            }
            Ok(Err(reason)) => return skipped(exec, None, reason),
            Ok(Ok((resolved, _plan))) => resolved,
        };
        if request.preview {
            return BatchResetItem {
                exec_id: exec.to_string(),
                outcome: BatchResetOutcome::Previewed,
                resolved_event_id: Some(resolved),
                new_exec_id: None,
                skip_reason: None,
            };
        }
        let reset = WorkflowResetRequest {
            reset_to_event_id: None,
            reset_point: Some(request.reset_point.clone()),
            reason: request.reason.clone(),
            operator_id: request.operator_id.clone(),
            signal_reapply: request.signal_reapply,
            allow_terminal_source: true,
        };
        match self.reset(exec, reset) {
            Ok(result) => BatchResetItem {
                exec_id: exec.to_string(),
                outcome: BatchResetOutcome::Reset,
                resolved_event_id: Some(result.reset_to_event_id),
                new_exec_id: Some(result.new_exec_id.to_string()),
                skip_reason: None,
            },
            Err(SqliteError::Reset(refusal)) => {
                skipped(exec, Some(resolved), batch_skip_reason(&refusal))
            }
            Err(error) => skipped(
                exec,
                Some(resolved),
                ResetSkipReason::InfrastructureError {
                    message: format!("reset failed: {error}"),
                },
            ),
        }
    }
}
