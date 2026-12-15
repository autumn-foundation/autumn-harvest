//! The triage patch and its merge rule (issue #759).
//!
//! The patch, the outcome and the per-field rule have no database code. So
//! both backends share them, and the two cannot drift on a changed field.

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

/// Result of an `annotate_workflow_execution` call: the execution's current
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
#[must_use]
pub fn resolve_triage_field(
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
