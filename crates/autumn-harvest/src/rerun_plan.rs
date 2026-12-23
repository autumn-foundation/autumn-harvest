//! Pure rules of an operator rerun of a terminal run (issue #777).
//!
//! A rerun starts a new run from the recorded start parameters of a finished
//! run. These rules read no storage, so every backend shares them. The
//! Postgres `execution::rerun` and the SQLite runtime both call them, so the
//! two backends refuse the same sources with the same texts.

use crate::types::{ExecutionId, ShardId};

/// The execution states a re-run SOURCE may be in (issue #777, AC2).
///
/// Deliberately NOT the set of [`crate::erase::is_terminal_state`]. That set
/// includes `CONTINUED_AS_NEW`. A re-run of a chain predecessor would
/// duplicate the work its successor does or did. The LATEST run of the chain
/// is the re-runnable one.
pub const RERUNNABLE_SOURCE_STATES: &[&str] = &[
    "COMPLETED",
    "FAILED",
    "CANCELLED",
    "TIMED_OUT",
    "TERMINATED",
];

/// The search attribute keys of a replay divergence diagnostic (issue #603).
///
/// The worker stamps them on a blocked run and clears them on recovery. A
/// rerun has never diverged, so it drops them from the cloned attributes.
pub const DIVERGENCE_SEARCH_ATTRS: [&str; 6] = [
    "failure_cause",
    "event_index",
    "expected",
    "actual",
    "workflow_type",
    "build_id",
];

/// Outcome of a successful rerun (issue #777).
#[derive(Debug, Clone, serde::Serialize, serde::Deserialize)]
pub struct RerunOutcome {
    /// The brand-new execution started by the re-run.
    pub exec_id: ExecutionId,
    /// Workflow type (always the source's — a re-run never changes it).
    pub workflow_name: String,
    /// Business key the new run was started under.
    pub workflow_id: String,
    /// State of the new run (normally `RUNNING`).
    pub state: String,
    /// The source execution this run was re-run from.
    pub reran_from: ExecutionId,
    /// The terminal state of the source as observed BEFORE any sealing. After
    /// the seal to `CONTINUED_AS_NEW`, this and the `workflow.rerun` audit row
    /// that carries it are the only ROW-level record of how the source
    /// finished. The `harvest_events` history of the source survives the seal
    /// untouched. So the terminal event is still the authoritative forensic
    /// record.
    pub source_prior_state: String,
    /// Whether the source row was sealed to `CONTINUED_AS_NEW` to free its
    /// business key for the new run.
    pub source_sealed: bool,
}

/// The refusal of a source in `state`, when `state` is not in
/// [`RERUNNABLE_SOURCE_STATES`]. `None` for a source that can rerun.
///
/// A `CONTINUED_AS_NEW` source points at the latest run of its chain. Any
/// other state is a live run, which a cancel, a terminate or a reset serves.
#[must_use]
pub fn state_refusal(source_exec_id: ExecutionId, state: &str) -> Option<String> {
    if RERUNNABLE_SOURCE_STATES.contains(&state) {
        return None;
    }
    Some(if state == "CONTINUED_AS_NEW" {
        format!(
            "workflow execution {source_exec_id} continued-as-new; \
                         re-run the chain's latest run instead"
        )
    } else {
        format!(
            "workflow execution {source_exec_id} is not terminal (state {state}); \
                         re-run is for finished work — cancel or terminate it first, \
                         or use reset to fork a live run"
        )
    })
}

/// The refusal of a `FAILED` source that already has a workflow retry
/// successor (issue #523).
#[must_use]
pub fn retry_successor_refusal(source_exec_id: ExecutionId) -> String {
    format!(
        "workflow execution {source_exec_id} already has an automatic retry \
                         successor (issue #523); re-run the chain's latest attempt instead"
    )
}

/// The refusal of a source whose input is erased (issue #495), when the
/// caller gives no input.
#[must_use]
pub fn erased_input_refusal(source_exec_id: ExecutionId) -> String {
    format!(
        "workflow execution {source_exec_id} has had its input erased (issue #495); \
                     supply an explicit `input` to re-run"
    )
}

/// The refusal of a source whose stored retry policy does not decode, so a
/// rerun cannot clone it.
#[must_use]
pub fn unparseable_retry_policy_refusal(source_exec_id: ExecutionId) -> String {
    format!(
        "source execution {source_exec_id} has an unparseable stored \
         `workflow_retry_policy` value; re-run cannot faithfully clone it"
    )
}

/// The refusal of a rerun under the source key while another run `other`
/// in `other_state` holds that key.
#[must_use]
pub fn key_holder_refusal(target_wf_id: &str, other: ExecutionId, other_state: &str) -> String {
    format!(
        "workflow_id '{target_wf_id}' is now held by a different execution \
                             {other} (state {other_state}); re-run that execution instead, or supply a \
                             workflow_id override"
    )
}

/// The refusal of a rerun override key that a live run on `shard` holds.
///
/// The new run lands on the shard of its source. A run of the key on
/// another shard would then share the key.
#[must_use]
pub fn override_held_refusal(target_wf_id: &str, shard: ShardId) -> String {
    format!(
        "workflow_id override '{target_wf_id}' is already held by a \
         live run on shard {shard}; re-run without an override, or \
         start a fresh execution directly under the target \
         workflow_id"
    )
}

/// The refusal of a rerun override key that the fan-out could not check on
/// each shard. `uninspected` names the shards that it could not read.
#[must_use]
pub fn override_unchecked_refusal(
    target_wf_id: &str,
    expected: ShardId,
    uninspected: &str,
) -> String {
    format!(
        "workflow_id override '{target_wf_id}' routes to shard \
         {expected}, but the fan-out could not check every expected \
         shard for a live run of the key: {uninspected}. Refusing to \
         risk two live runs sharing one business key — retry the re-run"
    )
}

/// The refusal of a seal of a schedule-attributed source (issues #488 and
/// #534). `schedule` names the schedule and `slot` is its slot, or `?`.
#[must_use]
pub fn schedule_seal_refusal(source_exec_id: ExecutionId, schedule: &str, slot: &str) -> String {
    format!(
        "source execution {source_exec_id} is schedule-attributed (schedule {schedule}, \
                     slot {slot}); sealing it would break the schedule's carryover and \
                     run-history lineage — re-run with an explicit workflow_id override \
                     instead"
    )
}

#[cfg(test)]
mod rerun_tests {
    use super::RERUNNABLE_SOURCE_STATES;

    /// Issue #777 AC2: the re-runnable source-state set must EXCLUDE
    /// `CONTINUED_AS_NEW`. It is deliberately NOT `erase::TERMINAL_STATES`,
    /// which includes it. A re-run of a chain predecessor would duplicate the
    /// work its successor does or did.
    #[test]
    fn rerunnable_source_states_exclude_continued_as_new() {
        assert!(
            !RERUNNABLE_SOURCE_STATES.contains(&"CONTINUED_AS_NEW"),
            "a continued-as-new source must not be re-runnable (issue #777)"
        );
        assert_eq!(
            RERUNNABLE_SOURCE_STATES.len(),
            5,
            "exactly the five genuinely-finished terminal states are re-runnable"
        );
        for state in [
            "COMPLETED",
            "FAILED",
            "CANCELLED",
            "TIMED_OUT",
            "TERMINATED",
        ] {
            assert!(
                RERUNNABLE_SOURCE_STATES.contains(&state),
                "{state} must be re-runnable"
            );
        }
        // Non-terminal states are never re-runnable.
        for state in ["RUNNING", "PAUSED"] {
            assert!(
                !RERUNNABLE_SOURCE_STATES.contains(&state),
                "{state} must not be re-runnable"
            );
        }
    }
}
