//! Synthetic liveness canary (issue #796).
//!
//! A built-in, throwaway workflow that continuously probes the *live*
//! `start → dispatch → activity → durable-timer → complete` execution path. It
//! detects a wedged pipeline within one probe interval, before any customer
//! workflow misses its SLA. Examples are workers that poll but never complete, a
//! stalled scheduler tick, or a write-blocked shard. It needs no
//! operator-authored workflow code.
//!
//! **Distinct from the #512 replay canary.** The replay canary (`run_workflow_canary`,
//! `canary_mode`, `/admin/workflows/replay-canary`) validates *code changes* by
//! replaying in-flight histories against new workflow code. This synthetic
//! liveness canary validates *the running pipeline* by actively executing a real
//! throwaway workflow end to end. The two share only the word "canary".
//!
//! This module owns the reserved-name constants and the name-matching
//! predicates. The engine (terminal-metric emission, fleet-count exclusion) and
//! the plugin (schedule registration, `GET /admin/canary`) both key on them. The
//! canary is an ordinary `#[workflow]`/`#[activity]` on the standard execution
//! path. So it adds no new `WorkflowEvent` variant, no migration, and no
//! replay-determinism change.

/// The literal of [`CANARY_WORKFLOW_NAME_PREFIX`], for SQL built with `concat!`.
macro_rules! canary_workflow_name_prefix {
    () => {
        "__harvest_canary_probe"
    };
}

/// Name prefix shared by every built-in synthetic-liveness-canary workflow
/// (issue #796).
///
/// The plugin registers one canary workflow per configured probe queue. Each
/// is named `{CANARY_WORKFLOW_NAME_PREFIX}__{queue}` (double underscore + queue
/// name). So a single wedged worker pool is distinguishable from "some queue
/// is draining".
/// All such names share this prefix, so [`is_canary_workflow`] matches them with
/// a single `starts_with` check.
pub const CANARY_WORKFLOW_NAME_PREFIX: &str = canary_workflow_name_prefix!();

/// The newest canary executions of one shard, for `GET /admin/canary`.
///
/// `$1` caps the rows. The prefix is a literal, not a bind. A generic plan
/// can then use the partial index `idx_harvest_we_canary_completed`, whose
/// predicate names the same literal (issue #2424). The index holds canary
/// runs only, in this order, so the read stops after `$1` rows.
///
/// The query uses `starts_with`, not `LIKE`. Each `_` of the prefix is a
/// `LIKE` wildcard, so a `LIKE` form would match more names.
pub const CANARY_ROWS_SQL: &str = concat!(
    "SELECT queue_name, state, started_at, completed_at \
     FROM harvest_workflow_executions \
     WHERE starts_with(workflow_name, '",
    canary_workflow_name_prefix!(),
    "') \
     ORDER BY completed_at DESC NULLS LAST \
     LIMIT $1"
);

/// Reserved name of the built-in synthetic-liveness-canary activity (issue #796).
///
/// The handlers of the two reserved worker-session internal activities (issue
/// #606) never run. This activity has a *real* working handler. The canary must
/// dispatch and complete a non-local activity to prove the dispatch path end to
/// end.
pub const CANARY_ACTIVITY_NAME: &str = "__harvest_canary_probe_activity";

/// Returns `true` when `name` is a built-in synthetic-liveness-canary workflow
/// (issue #796).
///
/// Matches the per-queue naming scheme `{CANARY_WORKFLOW_NAME_PREFIX}__{queue}`
/// via a prefix check, so `__harvest_canary_probe__default` and
/// `__harvest_canary_probe__email` both match while an ordinary user workflow
/// does not.
///
/// The workflow-terminal metric-emission sites use it to route a canary run to
/// the `harvest.canary.*` metrics and *skip* `harvest.workflow.terminal`. The
/// fleet-count exclusion uses it, so canary runs never pollute success-rate
/// dashboards.
#[must_use]
pub fn is_canary_workflow(name: &str) -> bool {
    name.starts_with(CANARY_WORKFLOW_NAME_PREFIX)
}

/// Returns `true` when `name` is any reserved synthetic-liveness-canary name — a
/// canary workflow (any probe queue) or the canary activity (issue #796).
///
/// Distinct from [`crate::context::is_reserved_session_activity_name`], which
/// guards the worker-session internal activities (issue #606).
#[must_use]
pub fn is_reserved_canary_name(name: &str) -> bool {
    is_canary_workflow(name) || name == CANARY_ACTIVITY_NAME
}

/// The probe queue of the canary workflow `name`, or `None` when `name`
/// does not follow the naming scheme of a probe.
///
/// The plugin names each probe `{CANARY_WORKFLOW_NAME_PREFIX}__{queue}`.
/// This function returns the part after the double underscore. A backend
/// that stores no queue on a run reads the probe queue from the name.
#[must_use]
pub fn probe_queue(name: &str) -> Option<&str> {
    name.strip_prefix(CANARY_WORKFLOW_NAME_PREFIX)?
        .strip_prefix("__")
}

/// Whether a run list hides the canary runs, for the `workflow_name` filter
/// of the request.
///
/// A list hides the canary runs by default. A filter that names a canary
/// workflow opts back in, so the caller sees the runs of that probe. Each
/// backend calls this one rule.
#[must_use]
pub fn exclude_canary_from_list(workflow_name: Option<&str>) -> bool {
    !workflow_name.is_some_and(is_canary_workflow)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn constants_have_expected_values() {
        assert_eq!(CANARY_WORKFLOW_NAME_PREFIX, "__harvest_canary_probe");
        assert_eq!(CANARY_ACTIVITY_NAME, "__harvest_canary_probe_activity");
    }

    #[test]
    fn is_canary_workflow_matches_the_bare_prefix() {
        assert!(is_canary_workflow(CANARY_WORKFLOW_NAME_PREFIX));
    }

    #[test]
    fn is_canary_workflow_matches_the_per_queue_naming_scheme() {
        // The plugin registers one canary workflow per configured queue as
        // `{PREFIX}__{queue}` (double underscore + queue name).
        assert!(is_canary_workflow("__harvest_canary_probe__default"));
        assert!(is_canary_workflow("__harvest_canary_probe__email"));
        assert!(is_canary_workflow("__harvest_canary_probe__priority-email"));
    }

    #[test]
    fn is_canary_workflow_rejects_user_and_other_reserved_names() {
        assert!(!is_canary_workflow("my_workflow"));
        assert!(!is_canary_workflow("onboarding"));
        // A worker-session reserved name is NOT a canary name.
        assert!(!is_canary_workflow("__harvest_session_acquire"));
        assert!(!is_canary_workflow("__harvest_session_release"));
        // A name that merely contains the prefix later on does not match.
        assert!(!is_canary_workflow("not__harvest_canary_probe"));
        // NOTE: the canary activity name shares the workflow prefix
        // (`__harvest_canary_probe_activity` starts with `__harvest_canary_probe`),
        // so `is_canary_workflow` returns `true` for it. That is harmless. Its
        // only callers pass *workflow* names: the terminal-metric sites and the
        // fleet-count SQL. Activities have no `harvest_workflow_executions` rows. Use
        // `is_reserved_canary_name` when both kinds must be recognised.
    }

    #[test]
    fn is_reserved_canary_name_covers_workflows_and_the_activity() {
        assert!(is_reserved_canary_name(CANARY_WORKFLOW_NAME_PREFIX));
        assert!(is_reserved_canary_name("__harvest_canary_probe__default"));
        assert!(is_reserved_canary_name(CANARY_ACTIVITY_NAME));
    }

    #[test]
    fn is_reserved_canary_name_rejects_unrelated_names() {
        assert!(!is_reserved_canary_name("my_workflow"));
        assert!(!is_reserved_canary_name("deliver_webhook"));
        assert!(!is_reserved_canary_name("__harvest_session_acquire"));
    }

    /// The terminal-metric choke point is `telemetry::emit_workflow_terminal`.
    /// `worker.rs::process_workflow_task` and
    /// `timeout.rs::enforce_workflow_execution_timeouts` exercise it end to end.
    /// It routes a run to the `harvest.canary.*` metrics exactly when
    /// [`is_canary_workflow`] returns `true` for the `workflow_name`. Such a run
    /// SKIPS `harvest.workflow.terminal` and the other business SLO counters
    /// (issue #796, AC8). This pins the *predicate* for the per-queue naming
    /// scheme a real probe registration uses, and confirms an ordinary workflow
    /// still takes the business-metric path. The choke point's own
    /// record-vs-skip behavior is unit-tested at
    /// `telemetry::tests::emit_workflow_terminal_skips_canary_and_records_business_workflows`.
    #[test]
    fn is_canary_workflow_gate_predicate_selects_canary_names() {
        // Probe runs (per-queue naming) → canary metrics, no terminal counter.
        for probe in [
            CANARY_WORKFLOW_NAME_PREFIX,
            "__harvest_canary_probe__default",
            "__harvest_canary_probe__email",
        ] {
            assert!(
                is_canary_workflow(probe),
                "`{probe}` must route to harvest.canary.* and skip harvest.workflow.terminal"
            );
        }
        // Ordinary customer workflows → business terminal/SLO counters.
        for business in ["onboarding", "nightly_report", "checkout"] {
            assert!(
                !is_canary_workflow(business),
                "`{business}` must keep incrementing harvest.workflow.terminal"
            );
        }
    }

    #[test]
    fn probe_queue_reads_the_queue_after_the_double_underscore() {
        assert_eq!(
            probe_queue("__harvest_canary_probe__default"),
            Some("default")
        );
        assert_eq!(probe_queue("__harvest_canary_probe__email"), Some("email"));
        assert_eq!(
            probe_queue("__harvest_canary_probe__priority__email"),
            Some("priority__email")
        );
    }

    #[test]
    fn probe_queue_is_none_for_a_name_outside_the_scheme() {
        assert_eq!(probe_queue(CANARY_WORKFLOW_NAME_PREFIX), None);
        assert_eq!(probe_queue(CANARY_ACTIVITY_NAME), None);
        assert_eq!(probe_queue("onboarding"), None);
        assert_eq!(probe_queue("x__harvest_canary_probe__default"), None);
    }

    #[test]
    fn exclude_canary_from_list_hides_canaries_by_default() {
        assert!(exclude_canary_from_list(None));
        assert!(exclude_canary_from_list(Some("onboarding")));
    }

    #[test]
    fn exclude_canary_from_list_includes_canaries_when_explicitly_filtered() {
        assert!(!exclude_canary_from_list(Some(
            "__harvest_canary_probe__default"
        )));
        assert!(!exclude_canary_from_list(Some(CANARY_WORKFLOW_NAME_PREFIX)));
    }
}
