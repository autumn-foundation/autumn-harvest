//! The audit rows of the start, signal and with-start routes on SQLite.
//!
//! Each row keeps the Postgres action, status, target, route, summary,
//! shard and key. The Postgres handlers of `api/start.rs`,
//! `api/signal_query.rs`, `api/by_id.rs`, `api/signal_with_start.rs` and
//! `api/update_with_start.rs` write them. Each file is one shard, so a
//! Postgres row on a shard names the shard of the request file here.
//!
//! Each row is best effort, as the other rows of this backend are. A
//! failed write logs a warning and leaves the answer of the route as it
//! is. Postgres answers an error when the succeeded row of a start or a
//! signal fails to write.

use autumn_harvest::ExecutionId;
use autumn_harvest::audit::{STATUS_FAILED, STATUS_SUCCEEDED, TARGET_WORKFLOW};
use autumn_harvest_sqlite::{
    Admission, SignalWithStartOutcome, SqliteError, UpdateWithStartOutcome,
};
use autumn_web::error::AutumnError;
use autumn_web::reexports::axum::http::HeaderMap;

use super::api::ApiState;
use super::driver::{Admitted, Started};
use super::ops::{Audit, AuditOutcome, audit_outcome};
use super::{HarvestSqlite, HarvestSqliteError};

/// A row that Postgres writes on the shard of the run. The write names the
/// shard of the request file, which is the file of the run.
const ON_SHARD: bool = true;

/// The operation, the route and the key of each row of one request.
#[derive(Clone, Copy)]
pub(super) struct WriteAudit<'a> {
    /// The audit operation, such as `workflow.start`.
    pub(super) operation: &'a str,
    /// The route template, without a tenant.
    pub(super) route: &'a str,
    /// The idempotency key of the request, if the row records one.
    pub(super) key: Option<&'a str>,
}

/// The fields of one row that the outcome of a write decides.
#[derive(Debug, PartialEq, Eq)]
pub(super) struct Row {
    /// `succeeded` or `failed`.
    pub(super) status: &'static str,
    /// The target id, if the row names one.
    pub(super) target: Option<String>,
    /// The error summary of a failed row.
    pub(super) summary: Option<String>,
    /// `true` when the row names the shard of its run, as Postgres does.
    pub(super) on_shard: bool,
    /// `false` when the row records no key, as the Postgres gate rows do.
    pub(super) keyed: bool,
}

impl Row {
    /// A failed row with `summary` on `target`.
    pub(super) fn failed(target: Option<String>, summary: &str, on_shard: bool) -> Self {
        Self {
            status: STATUS_FAILED,
            target,
            summary: Some(summary.to_owned()),
            on_shard,
            keyed: true,
        }
    }

    /// A succeeded row on `target`.
    pub(super) const fn succeeded(target: String, on_shard: bool) -> Self {
        Self {
            status: STATUS_SUCCEEDED,
            target: Some(target),
            summary: None,
            on_shard,
            keyed: true,
        }
    }

    /// The failed row of an admission gate. Postgres records no key and no
    /// shard on it.
    fn gate_blocked(workflow_name: &str) -> Self {
        Self {
            keyed: false,
            ..Self::failed(
                Some(workflow_name.to_owned()),
                "admission blocked by gate",
                false,
            )
        }
    }
}

impl WriteAudit<'_> {
    /// Write `row`, best effort.
    pub(super) async fn write(&self, state: &ApiState, headers: &HeaderMap, row: &Row) {
        let audit = Audit {
            operation: self.operation,
            target_type: TARGET_WORKFLOW,
            target_id: row.target.as_deref(),
            route: self.route,
        };
        let outcome = AuditOutcome {
            status: row.status,
            summary: row.summary.as_deref(),
            shard_id: row.on_shard.then(|| super::fanout::request_shard(state)),
            idempotency_key: if row.keyed { self.key } else { None },
            actor: None,
            source: None,
        };
        audit_outcome(state, headers, &audit, &outcome).await;
    }

    /// Write one failed row with `summary` on `target`, best effort.
    pub(super) async fn refuse(
        &self,
        state: &ApiState,
        headers: &HeaderMap,
        target: &str,
        summary: &str,
    ) {
        let row = Row::failed(Some(target.to_owned()), summary, false);
        self.write(state, headers, &row).await;
    }
}

/// The verb of a with-start call in the Postgres DAG refusal.
#[derive(Clone, Copy)]
pub(super) enum PlainVerb {
    /// `POST /workflows/{workflow_name}/start`.
    Start,
    /// `POST /workflows/{workflow_name}/signal-with-start`.
    SignalWithStart,
    /// `POST /workflows/{workflow_name}/update-with-start`.
    UpdateWithStart,
}

/// The Postgres refusal of a call on a type that is not a plain registered
/// workflow: its audit summary and its answer.
///
/// An unknown type is `404`. A registered DAG is `400`, because a DAG
/// starts through `POST /dags/{name}/trigger`.
pub(super) fn plain_workflow_refusal(
    handle: &HarvestSqlite,
    workflow_name: &str,
    verb: PlainVerb,
) -> Option<(&'static str, AutumnError)> {
    let is_dag = handle
        .catalog()
        .dags
        .iter()
        .any(|dag| dag.name == workflow_name);
    if !is_dag && !handle.workflow_names().iter().any(|n| n == workflow_name) {
        let error = AutumnError::not_found_msg(format!("workflow '{workflow_name}'"));
        return Some(("workflow not registered", error));
    }
    if !is_dag {
        return None;
    }
    let (summary, message) = match verb {
        PlainVerb::Start => (
            "registered DAG cannot be started via workflow route",
            format!(
                "workflow '{workflow_name}' is a registered DAG; use POST /dags/{workflow_name}/trigger"
            ),
        ),
        PlainVerb::SignalWithStart => (
            "registered DAG cannot receive signal-with-start via workflow route",
            format!(
                "workflow '{workflow_name}' is a registered DAG; signal-with-start applies to plain workflows"
            ),
        ),
        PlainVerb::UpdateWithStart => (
            "registered DAG cannot receive update-with-start via workflow route",
            format!(
                "workflow '{workflow_name}' is a registered DAG; update-with-start applies to plain workflows"
            ),
        ),
    };
    Some((summary, AutumnError::bad_request_msg(message)))
}

/// The row of a start, as `start_workflow` writes it.
///
/// A held start names its business id, and a flushed batch its run. A
/// refusal that Postgres answers before any write records no row.
pub(super) fn start_row(
    workflow_name: &str,
    result: &Result<Admitted, HarvestSqliteError>,
) -> Option<Row> {
    let admitted = match result {
        Ok(admitted) => admitted,
        Err(HarvestSqliteError::InvalidInput(_)) => {
            let target = Some(workflow_name.to_owned());
            return Some(Row::failed(target, "input schema validation failed", false));
        }
        Err(HarvestSqliteError::Sqlite(SqliteError::InvalidAdmission(_))) => return None,
        // The Postgres start route names the workflow and the short text.
        Err(HarvestSqliteError::Sqlite(SqliteError::LoadShed { .. })) => {
            let target = Some(workflow_name.to_owned());
            return Some(Row::failed(target, "load shed", ON_SHARD));
        }
        Err(error) => return Some(shared_failure(workflow_name, error)),
    };
    let target = match (&admitted.admission, &admitted.started) {
        (Admission::Debounced(held), _) => held.workflow_id.clone(),
        (Admission::Batched(_), Some(started)) => started.outcome.to_string(),
        (Admission::Batched(batch), None) => batch.workflow_id.clone(),
        (Admission::Throttled(held), _) => held.workflow_id.clone(),
        (Admission::Started(outcome), _) => outcome.exec_id.to_string(),
        (_, _) => return None,
    };
    Some(Row::succeeded(target, ON_SHARD))
}

/// The row of a signal-with-start, as `signal_with_start_checked` writes
/// it. A signal payload that fails its schema records no row.
pub(super) fn signal_with_start_row(
    workflow_name: &str,
    result: &Result<Started<SignalWithStartOutcome>, HarvestSqliteError>,
) -> Option<Row> {
    match result {
        Ok(started) => Some(Row::succeeded(
            started.outcome.exec_id.to_string(),
            ON_SHARD,
        )),
        Err(HarvestSqliteError::InvalidSignal(_)) => None,
        Err(HarvestSqliteError::InvalidInput(_)) => {
            Some(Row::failed(None, "input validation failed", ON_SHARD))
        }
        Err(error) => Some(shared_failure(workflow_name, error)),
    }
}

/// The row of an update-with-start, as `update_with_start_workflow` writes
/// it.
///
/// Postgres admits an update with no handler and an update that times out,
/// so each of those writes a succeeded row on the run.
pub(super) fn update_with_start_row(
    workflow_name: &str,
    result: &Result<UpdateWithStartOutcome, HarvestSqliteError>,
) -> Row {
    let error = match result {
        Ok(outcome) => return Row::succeeded(outcome.exec_id.to_string(), ON_SHARD),
        Err(HarvestSqliteError::InvalidInput(_)) => {
            return Row::failed(None, "input validation failed", ON_SHARD);
        }
        Err(error) => error,
    };
    match error {
        HarvestSqliteError::Sqlite(
            SqliteError::UpdateHandlerNotFound { execution_id, .. }
            | SqliteError::UpdateTimedOut { execution_id, .. },
        ) => Row::succeeded(execution_id.to_string(), ON_SHARD),
        HarvestSqliteError::Sqlite(SqliteError::UpdateInputInvalid { .. }) => {
            Row::failed(None, "update payload validation failed", ON_SHARD)
        }
        HarvestSqliteError::Sqlite(SqliteError::UpdateRejected { .. }) => {
            Row::failed(None, "update validator rejected", ON_SHARD)
        }
        HarvestSqliteError::Sqlite(SqliteError::WorkflowPaused { execution_id }) => Row::failed(
            Some(execution_id.to_string()),
            "workflow is paused",
            ON_SHARD,
        ),
        other => shared_failure(workflow_name, other),
    }
}

/// The failed row of a start or a with-start call that each route writes
/// alike.
fn shared_failure(workflow_name: &str, error: &HarvestSqliteError) -> Row {
    let name = Some(workflow_name.to_owned());
    match error {
        HarvestSqliteError::Sqlite(SqliteError::AlreadyExists {
            existing_exec_id, ..
        }) => Row::failed(
            Some(existing_exec_id.to_string()),
            "workflow already exists",
            ON_SHARD,
        ),
        HarvestSqliteError::Sqlite(SqliteError::QuotaExceeded { .. }) => {
            Row::failed(name, "quota exceeded", ON_SHARD)
        }
        HarvestSqliteError::Sqlite(SqliteError::AdmissionBlocked { .. }) => {
            Row::gate_blocked(workflow_name)
        }
        HarvestSqliteError::Sqlite(SqliteError::DeferrableStart {
            feature: "debounce",
            ..
        }) => Row::failed(name, "debounced workflow: fresh start rejected", ON_SHARD),
        other => Row::failed(None, &other.to_string(), ON_SHARD),
    }
}

/// The summary of a signal that its payload schema refuses, as Postgres
/// records it.
pub(super) const SIGNAL_SCHEMA_FAILED: &str = "signal payload validation failed";

/// The run that a signal row names, and the text of a refused delivery.
pub(super) struct Delivered {
    /// The answer of the delivery.
    pub(super) response: autumn_web::reexports::axum::response::Response,
    /// The error summary of a refused delivery.
    pub(super) error: Option<String>,
    /// The run that took the signal, or that refused it. `None` when a
    /// business key resolved no run.
    pub(super) run: Option<ExecutionId>,
}

impl Delivered {
    /// The row of the delivery on its run, as `deliver_signal` writes it.
    /// `None` when a business key resolved no run.
    pub(super) fn row(&self) -> Option<Row> {
        let run = self.run?.to_string();
        Some(match &self.error {
            None => Row::succeeded(run, false),
            Some(error) => Row::failed(Some(run), error, false),
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_gate_row_records_no_key_and_no_shard() {
        let row = Row::gate_blocked("flow");
        assert!(!row.keyed);
        assert!(!row.on_shard);
        assert_eq!(row.target.as_deref(), Some("flow"));
    }

    #[test]
    fn a_conflict_names_the_existing_run_on_its_shard() {
        let existing = ExecutionId::new();
        let error = HarvestSqliteError::Sqlite(SqliteError::AlreadyExists {
            existing_exec_id: existing,
            existing_state: "RUNNING".to_owned(),
        });
        let row = shared_failure("flow", &error);
        assert_eq!(row.target, Some(existing.to_string()));
        assert_eq!(row.summary.as_deref(), Some("workflow already exists"));
        assert!(row.on_shard);
    }

    #[test]
    fn a_refused_signal_payload_writes_no_signal_with_start_row() {
        let error = HarvestSqliteError::InvalidSignal(Vec::new());
        assert_eq!(signal_with_start_row("flow", &Err(error)), None);
    }
}
