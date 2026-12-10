//! The landing of a call before `OutcomeKind` exists (issue #2995).
//!
//! Section 5.3 of `docs/design/DESIGN-2972-1-shadow.md` holds the table.
//! Phase 1 sets and reads no `ToolOutcome.kind`. So the workflow derives
//! the landing of a call from the path that the call took and from its
//! outcome. A workflow refusal and a tool error look the same on the wire,
//! so the path is needed.
//!
//! The fold calls the proved kernel unchanged, so it owes no Verus copy.
//! Issue #3022 replaces [`landed_v1`] with a read of the recorded kind
//! behind the `agent_reversibility_unknown` patch.

use super::kernel::{self, Cell, Landed};
use super::{CallClass, Reversibility, Role};
use crate::types::ToolOutcome;

/// How far a call got. The workflow knows the path, and the outcome alone
/// does not tell it.
#[derive(Debug, Clone, Copy)]
pub enum Reached<'a> {
    /// The workflow did not dispatch the call. A policy Deny, a reject, an
    /// unreadable or timed-out approval, an interrupted approval wait, a
    /// round placeholder and a refused peer send each end here.
    ///
    /// The workflow skips the fold of a call that it never started. A
    /// started `delegate` that the workflow refuses before any child runs
    /// or any message goes out folds here (issue #3007).
    NotRun,
    /// The call ended on an authorization ask: an outcome with
    /// `authorization`, a refused connect or an interrupted connect wait.
    /// A tool asks before it acts, so the ask changes nothing.
    Asked,
    /// An interrupt won the race against the started call.
    Interrupted,
    /// The tool-call activity ran the call and returned this outcome.
    Ran(&'a ToolOutcome),
    /// The workflow ran a tool of its own and returned this outcome. The
    /// class of the tool is its bound and its outcome class.
    Own(&'a ToolOutcome),
    /// The workflow sent the message of a durable-peer Ask (issue #3007).
    /// The send is the effect, so the call lands at its bound. Its reply,
    /// a timeout included, folds as not run.
    Sent,
}

/// The landing of a call from its path and its outcome (section 5.3 of
/// the phase 1 record).
///
/// - A call that did not run or that asked for an authorization lands
///   [`Landed::Nothing`].
/// - An interrupted call lands [`Landed::Unknown`].
/// - A sent durable-peer Ask lands [`Landed::Effect`]. The receiver runs
///   its own op, so the caller reads no outcome class.
/// - An outcome that is not an error lands [`Landed::Effect`] when its
///   class is set. A workflow-run tool always has its class.
/// - An error lands [`Landed::Unknown`]. Phase 1 cannot tell a refusal
///   from a failure after the effect, and `Nothing` would let a second
///   pivot through.
/// - An outcome with no class lands [`Landed::Unknown`] (R11). `Effect`
///   means that the harness read the execution class.
pub const fn landed_v1(reached: &Reached<'_>) -> Landed {
    match reached {
        Reached::NotRun | Reached::Asked => Landed::Nothing,
        Reached::Interrupted => Landed::Unknown,
        Reached::Sent => Landed::Effect,
        Reached::Ran(outcome) => {
            if !outcome.is_error && outcome.class.is_some() {
                Landed::Effect
            } else {
                Landed::Unknown
            }
        }
        Reached::Own(outcome) => {
            if outcome.is_error {
                Landed::Unknown
            } else {
                Landed::Effect
            }
        }
    }
}

/// Fold one call as a step of the V5 model. Returns the role that the
/// call took and whether it broke its bound.
///
/// - `bound` is the class that the gate read. `None` is an unknown tool,
///   or a turn with no classes, so its role is P.
/// - `exec` is the role of the outcome class, or of `bound` when the
///   outcome has no class. A workflow-run tool takes its bound.
/// - `verified` reads the basis of the latest class: the outcome class when
///   set, else the bound. `token` is false until phase 3, so `undo` is
///   `verified`.
/// - The actual role given to [`kernel::violated`] is the answer of
///   [`kernel::outcome_role`]. The proof of V5 depends on it.
/// - A call that did not land changes no phase. It breaks its bound only
///   when `unapproved` holds.
/// - A live class above the bound breaks it, as the activity re-check
///   reads it with [`kernel::exceeds`]. Under `Shadow` the call ran
///   anyway (issue #3005).
pub fn fold_v1(
    bound: Option<&CallClass>,
    reached: &Reached<'_>,
    unapproved: bool,
) -> (Option<Role>, bool) {
    let latest = match reached {
        Reached::Ran(outcome) => outcome.class.as_ref().or(bound),
        Reached::NotRun
        | Reached::Asked
        | Reached::Interrupted
        | Reached::Own(_)
        | Reached::Sent => bound,
    };
    let verified = latest.is_some_and(|class| kernel::verified(&class.basis));
    let bound_role = kernel::role_of(bound);
    let role = kernel::outcome_role(
        landed_v1(reached),
        bound_role,
        kernel::role_of(latest),
        false,
        verified,
    );
    let Some(actual) = role else {
        return (None, unapproved);
    };
    let bound_class = bound.map_or(Reversibility::Unknown, |class| {
        kernel::clamp(class.class, kernel::verified(&class.basis))
    });
    let class = latest.map_or(Reversibility::Unknown, |class| {
        kernel::clamp(class.class, verified)
    });
    let violation = kernel::violated(bound_role, actual, bound_class, class, verified, unapproved)
        || excess(bound, reached);
    (role, violation)
}

/// Whether the live class of a call that ran exceeds its bound (issue
/// #3005).
///
/// It is the re-check of the tool-call activity, read again from the
/// recorded outcome. So a scope above the bound scope breaks the bound,
/// also when the role stays. A live call without the R eligibility of its
/// bound breaks it too. A call with no bound or no live class has nothing
/// to compare. A workflow-run tool takes its bound as its live class.
const fn excess(bound: Option<&CallClass>, reached: &Reached<'_>) -> bool {
    let Reached::Ran(outcome) = reached else {
        return false;
    };
    let (Some(bound), Some(live)) = (bound, outcome.class.as_ref()) else {
        return false;
    };
    kernel::exceeds(
        Cell {
            scope: live.scope,
            class: live.class,
        },
        live.retriable,
        Cell {
            scope: bound.scope,
            class: bound.class,
        },
        bound.retriable,
    )
}

#[cfg(test)]
mod tests {
    use super::{Reached, fold_v1, landed_v1};
    use crate::reversibility::kernel::{Landed, settle};
    use crate::reversibility::{Basis, CallClass, Phase, Reversibility, Role};
    use crate::tool::ToolEffect;
    use crate::types::ToolOutcome;

    /// A shared call of role P: an app `External` call.
    fn pivot() -> CallClass {
        CallClass::new(
            ToolEffect::External,
            Reversibility::Irreversible,
            Basis::Declared,
        )
    }

    /// A shared call of role R: a trusted retriable built-in.
    fn retriable() -> CallClass {
        CallClass {
            retriable: true,
            ..CallClass::new(
                ToolEffect::Internal,
                Reversibility::Irreversible,
                Basis::Declared,
            )
        }
    }

    /// A shared call of role C: a `HarnessVerified` write.
    fn compensable() -> CallClass {
        CallClass::new(
            ToolEffect::Write,
            Reversibility::Clean,
            Basis::HarnessVerified,
        )
    }

    /// A Local call: a `HarnessVerified` `Internal` call.
    fn local() -> CallClass {
        CallClass::new(
            ToolEffect::Internal,
            Reversibility::Clean,
            Basis::HarnessVerified,
        )
    }

    fn ran(class: Option<CallClass>, is_error: bool) -> ToolOutcome {
        let mut outcome = if is_error {
            ToolOutcome::error("failed")
        } else {
            ToolOutcome::ok("done")
        };
        outcome.class = class;
        outcome
    }

    /// The table of the record: each path and outcome maps to its landing.
    #[test]
    fn each_path_lands_as_the_record_says() {
        let effect = ran(Some(pivot()), false);
        let error = ran(Some(pivot()), true);
        let dropped = ran(None, false);
        let cases = [
            (Reached::NotRun, Landed::Nothing),
            (Reached::Asked, Landed::Nothing),
            (Reached::Interrupted, Landed::Unknown),
            (Reached::Ran(&effect), Landed::Effect),
            (Reached::Ran(&error), Landed::Unknown),
            (Reached::Ran(&dropped), Landed::Unknown),
            (Reached::Own(&ran(None, false)), Landed::Effect),
            (Reached::Own(&ran(None, true)), Landed::Unknown),
            (Reached::Sent, Landed::Effect),
        ];
        for (reached, landed) in cases {
            assert_eq!(landed_v1(&reached), landed, "{reached:?}");
        }
    }

    /// R11. An old worker drops `rev`, so the outcome has no class and
    /// lands `Unknown`. A shared call counts as P. A Local call stays
    /// Local, and a `HarnessVerified` C keeps C. A call with bound R breaks
    /// its bound and moves an open unit to `Breached`. A call with bound P
    /// commits the unit.
    #[test]
    fn an_outcome_with_no_class_lands_unknown() {
        let dropped = ran(None, false);
        let cases = [
            (pivot(), Some(Role::P), false, Phase::Committed),
            (retriable(), Some(Role::P), true, Phase::Breached),
            (local(), Some(Role::Local), false, Phase::Open),
            (compensable(), Some(Role::C), false, Phase::Open),
        ];
        for (bound, role, violation, phase) in cases {
            let folded = fold_v1(Some(&bound), &Reached::Ran(&dropped), false);
            assert_eq!(folded, (role, violation), "{bound:?}");
            assert_eq!(settle(Phase::Open, folded.0, folded.1), phase, "{bound:?}");
        }
    }

    /// A call that changed nothing keeps the phase. It breaks its bound
    /// only when it ran without a needed approval, which a call that did
    /// not run cannot do.
    #[test]
    fn a_call_that_did_not_land_changes_nothing() {
        for reached in [Reached::NotRun, Reached::Asked] {
            assert_eq!(fold_v1(Some(&pivot()), &reached, false), (None, false));
            assert_eq!(fold_v1(Some(&pivot()), &reached, true), (None, true));
        }
    }

    /// An effect takes the role of the live class, and an error lands
    /// `Unknown`. V5: the actual role is the answer of `outcome_role`, so
    /// a live class above the bound breaks it.
    #[test]
    fn an_effect_takes_the_role_of_its_live_class() {
        let at_bound = ran(Some(compensable()), false);
        assert_eq!(
            fold_v1(Some(&compensable()), &Reached::Ran(&at_bound), false),
            (Some(Role::C), false)
        );
        let excess = ran(Some(pivot()), false);
        assert_eq!(
            fold_v1(Some(&compensable()), &Reached::Ran(&excess), false),
            (Some(Role::P), true),
            "a P effect under a C bound breaks it"
        );
        let error = ran(Some(compensable()), true);
        assert_eq!(
            fold_v1(Some(&compensable()), &Reached::Ran(&error), false),
            (Some(Role::C), false),
            "a verified C keeps C when it lands Unknown"
        );
        let error = ran(Some(retriable()), true);
        assert_eq!(
            fold_v1(Some(&retriable()), &Reached::Ran(&error), false),
            (Some(Role::P), true),
            "an R error lands Unknown, which is P"
        );
        assert_eq!(
            fold_v1(Some(&pivot()), &Reached::Interrupted, false),
            (Some(Role::P), false)
        );
        let unapproved = ran(Some(pivot()), false);
        assert_eq!(
            fold_v1(Some(&pivot()), &Reached::Ran(&unapproved), true),
            (Some(Role::P), true)
        );
    }

    /// A live class above its bound breaks it on each axis, also when the
    /// role stays (issue #3005). The re-check of the activity reads the
    /// same excess. An error and an `Enforce` refusal record the live class
    /// too, so each counts.
    #[test]
    fn a_live_class_above_its_bound_breaks_it_on_each_axis() {
        let write = CallClass::new(
            ToolEffect::Write,
            Reversibility::Irreversible,
            Basis::Declared,
        );
        let external = CallClass::new(
            ToolEffect::External,
            Reversibility::Irreversible,
            Basis::Declared,
        );
        for is_error in [false, true] {
            let outcome = ran(Some(external.clone()), is_error);
            assert_eq!(
                fold_v1(Some(&write), &Reached::Ran(&outcome), false),
                (Some(Role::P), true),
                "a scope excess, error {is_error}"
            );
        }
        let at_bound = ran(Some(write.clone()), false);
        assert_eq!(
            fold_v1(Some(&write), &Reached::Ran(&at_bound), false),
            (Some(Role::P), false)
        );
        let below = ran(Some(write), false);
        assert_eq!(
            fold_v1(Some(&external), &Reached::Ran(&below), false),
            (Some(Role::P), false),
            "a live class below its bound breaks nothing"
        );
        let read = CallClass::new(
            ToolEffect::ReadOnly,
            Reversibility::Clean,
            Basis::HarnessVerified,
        );
        let wider = ran(Some(local()), false);
        let folded = fold_v1(Some(&read), &Reached::Ran(&wider), false);
        assert_eq!(
            folded,
            (Some(Role::Local), true),
            "a Local call stays Local"
        );
        assert_eq!(settle(Phase::Open, folded.0, folded.1), Phase::Committed);
        let mut lost = retriable();
        lost.retriable = false;
        let lost = ran(Some(lost), false);
        assert_eq!(
            fold_v1(Some(&retriable()), &Reached::Ran(&lost), false),
            (Some(Role::P), true),
            "a call that lost its R eligibility is P"
        );
    }

    /// A workflow-run tool takes its class as its bound and its outcome
    /// class. A call with no bound is an unknown tool, so P.
    #[test]
    fn a_workflow_run_call_lands_at_its_bound() {
        let done = ran(None, false);
        assert_eq!(
            fold_v1(Some(&local()), &Reached::Own(&done), false),
            (Some(Role::Local), false)
        );
        assert_eq!(
            fold_v1(Some(&pivot()), &Reached::Own(&done), false),
            (Some(Role::P), false)
        );
        assert_eq!(
            fold_v1(None, &Reached::Ran(&done), false),
            (Some(Role::P), false)
        );
    }

    /// Issue #3007. A sent durable-peer Ask lands as P at its send, with no
    /// violation, so it commits an `Open` unit. A refused send lands
    /// nothing and keeps the phase.
    #[test]
    fn a_sent_ask_commits_and_a_refused_send_lands_nothing() {
        use crate::reversibility::{RevMode, WorkflowRun, workflow_run::Case};
        let ask = WorkflowRun::DurableDelegate.class(Case {
            mode: RevMode::Shadow,
            read_only_mandate: true,
            draw_effects: None,
        });
        let (role, violation) = fold_v1(Some(&ask), &Reached::Sent, false);
        assert_eq!((role, violation), (Some(Role::P), false));
        assert_eq!(settle(Phase::Open, role, violation), Phase::Committed);
        let (role, violation) = fold_v1(Some(&ask), &Reached::NotRun, false);
        assert_eq!((role, violation), (None, false));
        assert_eq!(settle(Phase::Open, role, violation), Phase::Open);
    }
}
