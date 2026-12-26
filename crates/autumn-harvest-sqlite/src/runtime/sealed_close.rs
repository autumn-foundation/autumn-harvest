//! The close that the settle of a cycle seals, and the rules that decide it.
//!
//! The inline settle and the decider of a remote cycle both read these
//! rules. The settle can seal another state than the body returned. A
//! pending cancel seals `CANCELLED` over a body that completed or failed in
//! its cleanup. A result past the depth cap fails the run. A child that
//! continues as new fails. A deadline that passes seals `TIMED_OUT` over any
//! outcome. The decider freezes the target of each completion trigger for
//! the close that the settle seals, so the rule lives here once.

use autumn_harvest::completion_trigger::TerminalState;
use autumn_harvest::failure::{IntoWorkflowErrorString, WorkflowFailure, decode_workflow_failure};
use autumn_harvest::payload_depth::{
    MAX_PAYLOAD_DEPTH, PAYLOAD_TOO_DEEP_ERROR_TYPE, nests_past_cap,
};
use autumn_harvest::timeout_rules::TimeoutKind;
use autumn_harvest::{TimeoutType, WorkflowOutcome};
use serde_json::Value;

use super::cancel_seal::CHILD_CONTINUE_AS_NEW_ERROR;

/// A close of a run, as its completion triggers read it.
#[derive(Debug, Clone, PartialEq)]
pub(super) struct SealedClose<'a> {
    /// The terminal state of the close.
    pub(super) state: TerminalState,
    /// The error text that the run stores. `None` for a completed run.
    pub(super) error: Option<String>,
    /// The output that the run stores. Only a completed run has one.
    pub(super) output: Option<&'a Value>,
}

impl SealedClose<'_> {
    /// A failed close with the decoded message of the failure `error`. The
    /// run stores that message, never the raw envelope.
    fn failed(error: &str) -> Self {
        Self {
            state: TerminalState::Failed,
            error: Some(decode_workflow_failure(error).message),
            output: None,
        }
    }
}

/// How a pending cancel seals a cycle that returned.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum CancelSeal {
    /// The bookkeeping commands of the cycle persist before the seal.
    KeepBatch,
    /// No command of the cycle persists: a divergent or a failed task.
    DropBatch,
}

/// How a pending cancel seals a cycle with `outcome`. `None` for a cycle
/// that suspends: it keeps its cleanup.
///
/// A body that returns has done its cleanup, so its commands persist. A
/// body that diverges or whose task fails persists none. A body that
/// continues as new has returned too, and the cancel wins over the
/// successor.
pub(super) const fn cancel_seal(outcome: &WorkflowOutcome) -> Option<CancelSeal> {
    match outcome {
        WorkflowOutcome::Completed { .. }
        | WorkflowOutcome::ContinuedAsNew { .. }
        | WorkflowOutcome::Failed {
            non_deterministic_details: None,
            ..
        } => Some(CancelSeal::KeepBatch),
        WorkflowOutcome::Failed { .. } | WorkflowOutcome::TaskFailed { .. } => {
            Some(CancelSeal::DropBatch)
        }
        WorkflowOutcome::Suspended { .. } => None,
    }
}

/// The failure payload of a result that nests past the depth cap.
fn too_deep_error() -> String {
    WorkflowFailure::new(
        PAYLOAD_TOO_DEEP_ERROR_TYPE,
        format!("workflow result nests more than {MAX_PAYLOAD_DEPTH} levels"),
    )
    .non_retryable()
    .into_workflow_error_payload()
}

/// `outcome` with a result past the depth cap turned into a typed failure.
///
/// The body has already returned, so it cannot handle the error. A result
/// nested past the cap cannot be read back, so the run fails instead of
/// storing it. Every other outcome stays as it is.
pub(super) fn depth_capped(outcome: WorkflowOutcome) -> WorkflowOutcome {
    match outcome {
        WorkflowOutcome::Completed {
            output,
            unhandled_signals,
        } if nests_past_cap(&output) => WorkflowOutcome::Failed {
            error: too_deep_error(),
            non_deterministic_details: None,
            handler_panic: false,
            unhandled_signals,
        },
        other => other,
    }
}

/// The close that the settle of `outcome` seals, before any check of the
/// stored run. `None` when the outcome leaves the run open, or when only
/// the stored run decides the close.
///
/// The order is the order of the settle:
///
/// - A contained panic fails the run at the end of its budget. A pending
///   cancel does not change that close.
/// - A pending cancel seals `CANCELLED` with its reason for each other
///   outcome. A suspended cycle can reach that seal in the same settle, at
///   the cleanup budget or after its drain.
/// - A result past the depth cap fails the run.
/// - A child that continues as new fails.
/// - A divergent cycle blocks the run, and a failed task or a successor
///   leaves it open. The successor check reads the stored run, so it has
///   no close here.
///
/// A deadline seals `TIMED_OUT` before all of these, see [`timeout_closes`].
/// A history cap fails the run with the counts of the stored history, so it
/// has no close here either.
pub(super) fn sealed_close<'a>(
    outcome: &'a WorkflowOutcome,
    cancel_reason: Option<&str>,
    child: bool,
) -> Option<SealedClose<'a>> {
    if let WorkflowOutcome::Failed {
        handler_panic: true,
        error,
        ..
    } = outcome
    {
        return Some(SealedClose::failed(error));
    }
    if let Some(reason) = cancel_reason {
        return Some(SealedClose {
            state: TerminalState::Cancelled,
            error: Some(reason.to_owned()),
            output: None,
        });
    }
    match outcome {
        WorkflowOutcome::Completed { output, .. } if nests_past_cap(output) => {
            Some(SealedClose::failed(&too_deep_error()))
        }
        WorkflowOutcome::Completed { output, .. } => Some(SealedClose {
            state: TerminalState::Completed,
            error: None,
            output: Some(output),
        }),
        WorkflowOutcome::Failed {
            non_deterministic_details: None,
            error,
            ..
        } => Some(SealedClose::failed(error)),
        WorkflowOutcome::ContinuedAsNew { .. } if child => Some(SealedClose {
            state: TerminalState::Failed,
            error: Some(CHILD_CONTINUE_AS_NEW_ERROR.to_owned()),
            output: None,
        }),
        WorkflowOutcome::Failed { .. }
        | WorkflowOutcome::ContinuedAsNew { .. }
        | WorkflowOutcome::TaskFailed { .. }
        | WorkflowOutcome::Suspended { .. } => None,
    }
}

/// The error text that a timeout of `kind` stores on a run of
/// `workflow_name`. It matches the Postgres timeout scan.
pub(super) fn timeout_error(workflow_name: &str, kind: TimeoutKind) -> String {
    let timeout_type = match kind {
        TimeoutKind::Chain => TimeoutType::WorkflowChain,
        TimeoutKind::Run => TimeoutType::WorkflowExecution,
    };
    autumn_harvest::HarvestError::Timeout {
        timeout_type,
        task_name: workflow_name.to_owned(),
    }
    .to_string()
}

/// The timeout closes that a settle of a run of `workflow_name` can seal.
///
/// `deadline_at` is the run deadline and `first_deadline_at` is the first
/// deadline of the run, both in epoch milliseconds. The chain deadline wins
/// when both have fired. So a run with both deadlines can seal either kind,
/// and only a chain deadline before the run deadline fixes the kind. A run
/// with no deadline seals no timeout. A publish from an older process
/// carries no first deadline, so a chain deadline stays possible.
pub(super) fn timeout_closes(
    workflow_name: &str,
    deadline_at: Option<i64>,
    first_deadline_at: Option<i64>,
) -> Vec<SealedClose<'static>> {
    let kinds: &[TimeoutKind] = match (deadline_at, first_deadline_at) {
        (None, None) => &[],
        (None, Some(_)) => &[TimeoutKind::Chain],
        (Some(run), Some(first)) if first < run => &[TimeoutKind::Chain],
        (Some(_), _) => &[TimeoutKind::Chain, TimeoutKind::Run],
    };
    kinds
        .iter()
        .map(|kind| SealedClose {
            state: TerminalState::TimedOut,
            error: Some(timeout_error(workflow_name, *kind)),
            output: None,
        })
        .collect()
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeMap;

    use autumn_harvest::WorkflowOutcome;
    use autumn_harvest::completion_trigger::TerminalState;
    use autumn_harvest::timeout_rules::TimeoutKind;
    use serde_json::{Value, json};

    use super::{
        CancelSeal, cancel_seal, depth_capped, sealed_close, timeout_closes, timeout_error,
    };

    fn completed(output: Value) -> WorkflowOutcome {
        WorkflowOutcome::Completed {
            output,
            unhandled_signals: BTreeMap::new(),
        }
    }

    fn failed(error: &str, panic: bool) -> WorkflowOutcome {
        WorkflowOutcome::Failed {
            error: error.to_owned(),
            non_deterministic_details: None,
            handler_panic: panic,
            unhandled_signals: BTreeMap::new(),
        }
    }

    fn deep() -> Value {
        let mut value = json!(0);
        for _ in 0..=autumn_harvest::payload_depth::MAX_PAYLOAD_DEPTH {
            value = json!([value]);
        }
        value
    }

    #[test]
    fn a_pending_cancel_seals_each_returned_outcome_cancelled() {
        for outcome in [
            completed(json!(1)),
            failed("boom", false),
            WorkflowOutcome::TaskFailed {
                error: "lost".to_owned(),
            },
            WorkflowOutcome::Suspended { commands: vec![] },
            completed(deep()),
        ] {
            let close =
                sealed_close(&outcome, Some("stop"), false).expect("a cancel seals the run");
            assert_eq!(close.state, TerminalState::Cancelled, "{outcome:?}");
            assert_eq!(close.error.as_deref(), Some("stop"));
            assert_eq!(close.output, None);
        }
    }

    #[test]
    fn a_contained_panic_fails_the_run_under_a_pending_cancel() {
        let outcome = failed("boom", true);
        let close = sealed_close(&outcome, Some("stop"), false).expect("a panic close");
        assert_eq!(close.state, TerminalState::Failed);
        assert_eq!(close.error.as_deref(), Some("boom"));
    }

    #[test]
    fn a_result_past_the_depth_cap_fails_the_run() {
        let outcome = completed(deep());
        let close = sealed_close(&outcome, None, false).expect("a depth close");
        assert_eq!(close.state, TerminalState::Failed);
        let WorkflowOutcome::Failed { error, .. } = depth_capped(completed(deep())) else {
            panic!("the settle fails a result past the cap");
        };
        assert_eq!(
            close.error,
            Some(super::decode_workflow_failure(&error).message)
        );
    }

    #[test]
    fn a_child_that_continues_as_new_fails_and_a_root_keeps_no_close() {
        let outcome = WorkflowOutcome::ContinuedAsNew {
            input: json!(null),
            new_workflow_type: None,
        };
        assert_eq!(
            sealed_close(&outcome, None, true).map(|close| close.state),
            Some(TerminalState::Failed)
        );
        assert_eq!(sealed_close(&outcome, None, false), None);
    }

    #[test]
    fn an_open_outcome_keeps_no_close() {
        assert_eq!(
            sealed_close(
                &WorkflowOutcome::Suspended { commands: vec![] },
                None,
                false
            ),
            None
        );
        let task = WorkflowOutcome::TaskFailed {
            error: "lost".to_owned(),
        };
        assert_eq!(sealed_close(&task, None, false), None);
    }

    #[test]
    fn the_cancel_seal_keeps_the_batch_only_of_a_body_that_returned() {
        assert_eq!(
            cancel_seal(&completed(json!(1))),
            Some(CancelSeal::KeepBatch)
        );
        assert_eq!(
            cancel_seal(&WorkflowOutcome::TaskFailed {
                error: "lost".to_owned()
            }),
            Some(CancelSeal::DropBatch)
        );
        assert_eq!(
            cancel_seal(&WorkflowOutcome::Suspended { commands: vec![] }),
            None
        );
    }

    #[test]
    fn a_run_with_both_deadlines_can_time_out_with_either_kind() {
        let errors = |run, first| {
            timeout_closes("wf", run, first)
                .into_iter()
                .map(|close| close.error.unwrap())
                .collect::<Vec<_>>()
        };
        let chain = timeout_error("wf", TimeoutKind::Chain);
        let run = timeout_error("wf", TimeoutKind::Run);
        assert_eq!(errors(None, None), [] as [String; 0]);
        assert_eq!(errors(None, Some(5)), std::slice::from_ref(&chain));
        assert_eq!(errors(Some(9), Some(5)), std::slice::from_ref(&chain));
        assert_eq!(errors(Some(5), Some(5)), [chain.clone(), run.clone()]);
        assert_eq!(errors(Some(5), None), [chain, run]);
    }
}
