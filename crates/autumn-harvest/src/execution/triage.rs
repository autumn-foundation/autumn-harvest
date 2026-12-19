//! Operator-mutable triage tags (issue #759).

use crate::schema::harvest_workflow_executions_ext;
use crate::table_split::SetExt;
use diesel::ExpressionMethods;
use diesel::OptionalExtension;
use diesel::QueryDsl;
use diesel_async::AsyncConnection;
use diesel_async::AsyncPgConnection;
use diesel_async::RunQueryDsl;

use crate::error::HarvestError;
use crate::error::HarvestResult;
use crate::error::database_error;
use crate::schema::harvest_workflow_executions;
use crate::types::ExecutionId;

use crate::triage_patch::{TriageFieldChange, TriageOutcome, TriagePatch, resolve_triage_field};

type TriageColumns = (Option<String>, Option<String>, Option<String>);

async fn load_triage_for_update(
    conn: &mut AsyncPgConnection,
    exec_id: ExecutionId,
) -> HarvestResult<TriageColumns> {
    harvest_workflow_executions::table
        .find(exec_id.as_uuid())
        .select((
            harvest_workflow_executions::owner,
            harvest_workflow_executions::severity,
            harvest_workflow_executions_ext::triage_note,
        ))
        .for_update()
        .first::<TriageColumns>(conn)
        .await
        .optional()
        .map_err(database_error)?
        .ok_or_else(|| HarvestError::NotFound(format!("workflow execution {exec_id}")))
}

/// Set, update, or clear an execution's operator-mutable triage tags --
/// `owner`, `severity`, and a free-text `note` -- at any point in its life
/// (issue #759).
///
/// A plain metadata update on `harvest_workflow_executions`. It appends **no**
/// [`WorkflowEvent`], the workflow function never reads it, and it has zero
/// replay-determinism impact (AC2). These columns are operator metadata, not
/// event-sourced workflow state, and differ from author-controlled
/// `search_attrs`. Works on any non-purged execution in any lifecycle state
/// (AC6). A `RUNNING`, `PAUSED`, `FAILED`, or `COMPLETED` execution is
/// annotated identically.
///
/// Idempotent by construction (AC4): the same patch applied twice yields the
/// same final row. Each field is set unconditionally from the locked, resolved
/// value, not modified incrementally. An empty patch (every field absent) writes nothing
/// and reports no changed fields. It only locks and re-reads the row.
///
/// Shard-local: the caller routes `conn` to the execution's own shard via
/// [`ExecutionId::shard`].
///
/// # Errors
///
/// - [`HarvestError::NotFound`] when the execution does not exist (-> 404).
/// - [`HarvestError::Database`] for persistence failures.
pub async fn annotate_workflow_execution(
    conn: &mut AsyncPgConnection,
    exec_id: ExecutionId,
    patch: TriagePatch,
) -> HarvestResult<TriageOutcome> {
    // The read + update share one transaction. So the `FOR UPDATE` lock in
    // `load_triage_for_update` serializes the read-modify-write against a
    // concurrent annotate call. In autocommit mode it would release at
    // statement end (mirrors `set_legal_hold`, issue #747).
    Box::pin(
        conn.transaction::<TriageOutcome, HarvestError, _>(async |conn| {
            let (cur_owner, cur_severity, cur_note) = load_triage_for_update(conn, exec_id).await?;

            let any_field_present =
                patch.owner.is_some() || patch.severity.is_some() || patch.note.is_some();

            let (new_owner, owner_change) = resolve_triage_field("owner", patch.owner, cur_owner);
            let (new_severity, severity_change) =
                resolve_triage_field("severity", patch.severity, cur_severity);
            let (new_note, note_change) = resolve_triage_field("note", patch.note, cur_note);

            let changed_fields: Vec<TriageFieldChange> =
                [owner_change, severity_change, note_change]
                    .into_iter()
                    .flatten()
                    .collect();

            if any_field_present {
                diesel::update(harvest_workflow_executions::table.find(exec_id.as_uuid()))
                    .set((
                        harvest_workflow_executions::owner.eq(new_owner.clone()),
                        harvest_workflow_executions::severity.eq(new_severity.clone()),
                        SetExt(harvest_workflow_executions_ext::triage_note.eq(new_note.clone())),
                    ))
                    .execute(conn)
                    .await
                    .map_err(database_error)?;
            }
            // A triage update appends no event, but `owner` and `severity`
            // are list filters (issue #1982). A zero-count wake on the
            // events channel tells live list views to fetch again.
            if !changed_fields.is_empty() {
                crate::notify::notify_workflow_events_appended(
                    conn,
                    exec_id.as_uuid(),
                    0,
                    "WorkflowTriaged",
                )
                .await?;
            }

            Ok(TriageOutcome {
                execution_id: exec_id.to_string(),
                owner: new_owner,
                severity: new_severity,
                triage_note: new_note,
                changed_fields,
            })
        }),
    )
    .await
}
