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

// ── Operator-mutable triage tags (issue #759) ─────────────────────────────────

/// A partial, tri-state update to an execution's operator-mutable triage
/// metadata (issue #759): `owner`, `severity`, and a free-text `note`.
///
/// Each field has three states, like the `WorkflowSchedulePatch` (issue #771)
/// PATCH contract. `None` (absent from the request) leaves the field
/// unchanged. `Some(None)` (explicit JSON `null`) clears it to NULL.
/// `Some(Some(v))` sets it to `v`.
#[allow(clippy::option_option)]
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct TriagePatch {
    pub owner: Option<Option<String>>,
    pub severity: Option<Option<String>>,
    pub note: Option<Option<String>>,
}

/// A single triage-field mutation captured for the audit trail (issue #759, AC5).
///
/// Deliberately **not** part of the public shape of [`TriageOutcome`]. The
/// management API handler uses it to build a compact old->new audit summary.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TriageFieldChange {
    pub field: &'static str,
    pub old: Option<String>,
    pub new: Option<String>,
}

/// Result of an [`annotate_workflow_execution`] call: the execution's current
/// triage view (issue #759, AC4/AC7) plus the set of fields this call
/// actually changed.
#[derive(Debug, Clone, serde::Serialize, serde::Deserialize)]
pub struct TriageOutcome {
    pub execution_id: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub owner: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub severity: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub triage_note: Option<String>,
    /// Fields this call actually changed (old -> new). Never serialized into
    /// the public HTTP response (issue #759 AC5) -- `Vec<TriageFieldChange>`
    /// implements `Default`, which is all `#[serde(skip)]` requires to still
    /// round-trip `Deserialize`.
    #[serde(skip)]
    pub changed_fields: Vec<TriageFieldChange>,
}

/// Resolve a single tri-state triage field against its current stored value
/// (issue #759). Pure -- no I/O, fully unit-testable without a database.
///
/// Returns the resolved (post-patch) value. It also returns a
/// [`TriageFieldChange`] when the request has the field (`incoming.is_some()`)
/// *and* its new value differs from the current one. A field absent from the
/// request always resolves to the unchanged current value with no change.
#[allow(clippy::option_option)]
fn resolve_triage_field(
    field: &'static str,
    incoming: Option<Option<String>>,
    current: Option<String>,
) -> (Option<String>, Option<TriageFieldChange>) {
    match incoming {
        None => (current, None),
        Some(new_val) => {
            let change = (new_val != current).then(|| TriageFieldChange {
                field,
                old: current.clone(),
                new: new_val.clone(),
            });
            (new_val, change)
        }
    }
}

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

#[cfg(test)]
mod triage_tests {
    use super::{TriageFieldChange, TriagePatch, resolve_triage_field};

    #[test]
    fn absent_field_leaves_current_unchanged_and_reports_no_change() {
        let (resolved, change) = resolve_triage_field("owner", None, Some("alice".to_string()));
        assert_eq!(resolved, Some("alice".to_string()));
        assert!(
            change.is_none(),
            "an omitted field must not be reported as changed"
        );
    }

    #[test]
    fn setting_a_new_value_resolves_and_reports_the_change() {
        let (resolved, change) = resolve_triage_field(
            "owner",
            Some(Some("bob".to_string())),
            Some("alice".to_string()),
        );
        assert_eq!(resolved, Some("bob".to_string()));
        assert_eq!(
            change,
            Some(TriageFieldChange {
                field: "owner",
                old: Some("alice".to_string()),
                new: Some("bob".to_string()),
            })
        );
    }

    #[test]
    fn explicit_null_clears_and_reports_the_change() {
        let (resolved, change) =
            resolve_triage_field("note", Some(None), Some("investigating".to_string()));
        assert_eq!(resolved, None);
        assert_eq!(
            change,
            Some(TriageFieldChange {
                field: "note",
                old: Some("investigating".to_string()),
                new: None,
            })
        );
    }

    #[test]
    fn setting_the_same_value_is_idempotent_with_no_reported_change() {
        let (resolved, change) = resolve_triage_field(
            "severity",
            Some(Some("P1".to_string())),
            Some("P1".to_string()),
        );
        assert_eq!(resolved, Some("P1".to_string()));
        assert!(
            change.is_none(),
            "re-setting the identical value must not be reported as a change \
             -- proves idempotency at the pure-logic level (issue #759 AC4)"
        );
    }

    #[test]
    fn clearing_an_already_null_field_is_idempotent_with_no_reported_change() {
        let (resolved, change) = resolve_triage_field("severity", Some(None), None);
        assert_eq!(resolved, None);
        assert!(change.is_none());
    }

    #[test]
    fn setting_a_value_when_current_is_none_reports_old_as_none() {
        let (resolved, change) =
            resolve_triage_field("owner", Some(Some("alice".to_string())), None);
        assert_eq!(resolved, Some("alice".to_string()));
        assert_eq!(
            change,
            Some(TriageFieldChange {
                field: "owner",
                old: None,
                new: Some("alice".to_string()),
            })
        );
    }

    #[test]
    fn default_patch_touches_no_fields() {
        let patch = TriagePatch::default();
        assert_eq!(patch.owner, None);
        assert_eq!(patch.severity, None);
        assert_eq!(patch.note, None);
    }
}
