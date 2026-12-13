//! The landing of a call: how far it got and what its outcome says.
//!
//! Section 5.3 of `docs/design/DESIGN-2972-1-shadow.md` holds the table of
//! phase 1. Phase 1 sets and reads no `ToolOutcome.kind`. So the workflow
//! derives the landing of a call from the path that the call took and from
//! its outcome. A workflow refusal and a tool error look the same on the
//! wire, so the path is needed. [`landed_v1`] holds that rule (issue #2995).
//!
//! Phase 2 reads the recorded kind instead, behind the
//! `agent_reversibility_unknown` patch (issue #3022). [`read_kind`] is the
//! one read of a recorded kind, and [`landed`] maps it.
//!
//! - A run or op that read its mode before the patch keeps [`landed_v1`] to
//!   its end, also when a phase 2 activity serves it.
//! - An outcome with no kind maps by the rule of #2995 (hub section 2.3).
//! - A catch-all kind or cause fails the workflow task through the
//!   contained-panic path (hub M7).
//!
//! The fold calls the proved kernel unchanged, so it owes no Verus copy.

use super::kernel::{self, Cell, Landed};
use super::{
    CallClass, OutcomeKind, RevRun, Reversibility, Role, UnknownCause, UnknownOutcome, Violation,
};
use crate::tool::ToolEffect;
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
    /// An interrupt won the race against the started call. The outcome is
    /// the one that the workflow made for it (P4, issue #3027).
    Interrupted(&'a ToolOutcome),
    /// The tool-call activity ran the call and returned this outcome.
    Ran(&'a ToolOutcome),
    /// The workflow ran a tool of its own and returned this outcome. The
    /// class of the tool is its bound and its outcome class.
    Own(&'a ToolOutcome),
    /// The workflow sent the message of a durable-peer Ask (issue #3007),
    /// or a sweep started its child (issue #3008). The send is the effect,
    /// so the call lands at its bound. Its reply, a timeout included, folds
    /// as not run. The outcome is the one that the workflow made for the
    /// call. Under the phase 2 patch a failed sweep reads `Unknown`.
    Sent(&'a ToolOutcome),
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
        Reached::Interrupted(_) => Landed::Unknown,
        Reached::Sent(_) => Landed::Effect,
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

/// The kind of an outcome as the workflow reads it (issue #3022).
///
/// [`read_kind`] builds it. Its kind is never [`OutcomeKind::Other`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ReadKind {
    /// The kind of the outcome.
    pub kind: OutcomeKind,
    /// The recorded facts of an [`OutcomeKind::Unknown`] kind. `None` for
    /// any other kind, and for a kind that the workflow derived. Only these
    /// facts can make a call reconcilable, so a derived `Unknown` never is.
    pub unknown: Option<UnknownOutcome>,
    /// The outcome had no kind, so the workflow derived it (K3). The read
    /// writes no kind back. Under `Shadow` such a kind moves counters only.
    pub derived: bool,
}

/// Read the recorded kind of `outcome` in a run of `run` (issue #3022).
///
/// This is the one read of `ToolOutcome.kind` in workflow code.
///
/// - `None` when the mode is `Off`, or when the run did not pass the
///   `agent_reversibility_unknown` patch. The caller then keeps the rule
///   of phase 1, so a run from before the patch replays as before.
/// - An outcome with no kind comes from an old worker or from a result
///   cap that dropped the kind. It maps to `Unknown` when `is_error`, and
///   to `Effect` otherwise (K3, hub section 2.3). The facts stay `None`,
///   so the derived kind is not reconcilable.
/// - A recorded kind reads as recorded. Only an `Unknown` kind keeps its
///   facts.
///
/// Every known kind and cause has the vocab index 1, so each run holds it.
///
/// # Panics
///
/// Panics on the catch-all [`OutcomeKind::Other`], and on an `Unknown` kind
/// whose cause is the catch-all [`UnknownCause::Other`]. The engine contains
/// the panic and dispatches the task again, so a newer worker can run it
/// (hub M7). Reading the value as a known kind could diverge later.
#[must_use]
pub const fn read_kind(run: RevRun, outcome: &ToolOutcome) -> Option<ReadKind> {
    if !run.is_on() || !run.unknown_outcome {
        return None;
    }
    let Some(kind) = outcome.kind else {
        let kind = if outcome.is_error {
            OutcomeKind::Unknown
        } else {
            OutcomeKind::Effect
        };
        return Some(ReadKind {
            kind,
            unknown: None,
            derived: true,
        });
    };
    let unknown = match kind {
        OutcomeKind::Other => unknown_kind(),
        OutcomeKind::Unknown => {
            if let Some(UnknownOutcome {
                cause: UnknownCause::Other,
                ..
            }) = outcome.unknown
            {
                unknown_cause();
            }
            outcome.unknown
        }
        OutcomeKind::NoEffect | OutcomeKind::Effect | OutcomeKind::AwaitingAuthorization => None,
    };
    Some(ReadKind {
        kind,
        unknown,
        derived: false,
    })
}

/// Fail the workflow task on a recorded kind that this binary does not
/// know. See [`read_kind`].
#[cold]
const fn unknown_kind() -> ! {
    super::mode::contained_panic(
        "history recorded an outcome kind that this binary does not know; a newer worker must run it",
    )
}

/// Fail the workflow task on a recorded cause that this binary does not
/// know. See [`read_kind`].
#[cold]
const fn unknown_cause() -> ! {
    super::mode::contained_panic(
        "history recorded an unknown-outcome cause that this binary does not know; a newer worker must run it",
    )
}

/// The landing of a call in a run of `run` (issue #3022).
///
/// Under the patch a ran outcome lands by its kind, as [`read_kind`] reads
/// it:
///
/// - `NoEffect` and `AwaitingAuthorization` land [`Landed::Nothing`].
/// - `Effect` lands [`Landed::Effect`] when the outcome has a class, and
///   [`Landed::Unknown`] when it has none. `Effect` means that the harness
///   read the execution class.
/// - `Unknown` lands [`Landed::Unknown`], so the unit fold reads it as P.
///
/// A workflow-run tool takes its bound as its class, so its `Effect` always
/// lands. An interrupted call lands by the kind that the workflow made for
/// it (P4, issue #3027). `Unknown` is P for a shared call, and `NoEffect`
/// lands nothing. A sent call lands [`Landed::Unknown`] when its kind reads
/// `Unknown`: a failed sweep. Any other path, and any call of a run without the patch,
/// keeps [`landed_v1`]. A missing kind maps by the rule of #2995, which
/// equals [`landed_v1`] on the same outcome.
///
/// # Panics
///
/// Panics on a catch-all kind or cause, as [`read_kind`] does.
#[must_use]
pub fn landed(reached: &Reached<'_>, run: RevRun) -> Landed {
    let (outcome, classed) = match reached {
        Reached::Ran(outcome) => (*outcome, outcome.class.is_some()),
        // An interrupted call never reads `Effect`, so its class does not
        // matter.
        Reached::Own(outcome) | Reached::Interrupted(outcome) => (*outcome, true),
        // A sent call lands at its bound. Only a kind that reads `Unknown`
        // changes that: a failed sweep (issue #3027).
        Reached::Sent(outcome) => {
            return if sent_unknown(run, outcome) {
                Landed::Unknown
            } else {
                landed_v1(reached)
            };
        }
        Reached::NotRun | Reached::Asked => {
            return landed_v1(reached);
        }
    };
    read_kind(run, outcome).map_or_else(|| landed_v1(reached), |read| landing(read.kind, classed))
}

/// Whether a sent call reads `Unknown` in a run of `run`: a failed sweep
/// (issue #3027).
///
/// A sent call reads only a recorded kind. A missing kind keeps the rule
/// of phase 1, so the send lands at its bound.
///
/// # Panics
///
/// Panics on a catch-all kind or cause, as [`read_kind`] does.
#[must_use]
pub fn sent_unknown(run: RevRun, outcome: &ToolOutcome) -> bool {
    outcome.kind.is_some()
        && read_kind(run, outcome).is_some_and(|read| read.kind == OutcomeKind::Unknown)
}

/// The landing of a known kind. `classed` is true when the call has its
/// execution class.
const fn landing(kind: OutcomeKind, classed: bool) -> Landed {
    match kind {
        OutcomeKind::NoEffect | OutcomeKind::AwaitingAuthorization => Landed::Nothing,
        OutcomeKind::Effect => {
            if classed {
                Landed::Effect
            } else {
                Landed::Unknown
            }
        }
        // `read_kind` fails the task on `Other` first. The strict reading
        // keeps the match total.
        OutcomeKind::Unknown | OutcomeKind::Other => Landed::Unknown,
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
/// - The landing comes from [`landed`] in a run of `run`. Under the phase
///   2 patch the `Enforce` refusal of that excess is `NoEffect`, so it
///   lands nothing and breaks no bound (issue #3022).
/// - A violation that the activity reported on the outcome breaks it too,
///   also when the call landed nothing (issue #3037).
///
/// It is [`fold_accepted`] with no capture. Only the tests call it.
///
/// # Panics
///
/// Panics on a catch-all kind or cause, as [`read_kind`] does, and on a
/// catch-all violation.
#[cfg(test)]
pub fn fold(
    bound: Option<&CallClass>,
    reached: &Reached<'_>,
    unapproved: bool,
    run: RevRun,
) -> (Option<Role>, bool) {
    fold_accepted(bound, reached, unapproved, run, None, false)
}

/// [`fold`] for a call whose capture gave the class `accepted` (V23, issue
/// #3052).
///
/// A run where phase 3 acts (`RevRun::acts`) reads its classes under the
/// lift:
///
/// - Each recorded class is the bound that the recorder kept, so the fold
///   reads it with no second clamp.
/// - A ran outcome with a token keeps the C role. With no token, a class
///   below `Irreversible` on a basis other than `HarnessVerified` is a
///   violation (R19), and the call lands as P.
/// - `accepted` is the class that [`kernel::accepted_class`] gave the
///   capture. It is at most the bound, so it never breaks the bound. It
///   replaces the class of a ran outcome for the role.
/// - `compensates` holds when the turn listed the tool as one that
///   compensates. Its recorded `Irreversible` comes from a worker with a
///   window of zero, which keeps the clamp, so R19 does not apply.
///
/// Any other run folds as before: the clamp holds, and no token counts.
///
/// # Panics
///
/// Panics as [`fold`] does.
pub fn fold_accepted(
    bound: Option<&CallClass>,
    reached: &Reached<'_>,
    unapproved: bool,
    run: RevRun,
    accepted: Option<Reversibility>,
    compensates: bool,
) -> (Option<Role>, bool) {
    let lifted = run.acts();
    let ran = match reached {
        Reached::Ran(outcome) => Some(*outcome),
        Reached::NotRun
        | Reached::Asked
        | Reached::Interrupted(_)
        | Reached::Own(_)
        | Reached::Sent(_) => None,
    };
    let mut latest = ran
        .and_then(|outcome| outcome.class.as_ref())
        .or(bound)
        .cloned();
    if let (Some(class), Some(accepted), true) = (latest.as_mut(), accepted, ran.is_some()) {
        class.class = accepted;
    }
    // A report of the tool holds after the accepted class too. An enforced
    // precondition proves the prior state, not that nothing escaped it.
    if let Some(outcome) = ran {
        latest = latest.map(|class| reported_class(class, outcome));
    }
    let latest = latest.as_ref();
    let token = lifted && ran.is_some_and(|outcome| outcome.undo.is_some());
    let verified = latest.is_some_and(|class| kernel::verified(&class.basis));
    let bound_role = kernel::role_in(bound, lifted);
    let role = kernel::outcome_role(
        landed(reached, run),
        bound_role,
        kernel::role_in(latest, lifted),
        token,
        verified,
    );
    let Some(actual) = role else {
        return (None, unapproved || reported(reached));
    };
    let bound_class = bound.map_or(Reversibility::Unknown, |class| {
        kernel::clamp(class.class, kernel::verified(&class.basis) || lifted)
    });
    let class = latest.map_or(Reversibility::Unknown, |class| {
        kernel::clamp(class.class, verified || lifted)
    });
    let undo = verified || token;
    let violation = kernel::violated(bound_role, actual, bound_class, class, undo, unapproved)
        || (lifted && claims_undo(ran, latest, compensates) && !undo)
        || excess(bound, reached)
        || reported(reached);
    (role, violation)
}

/// The class `class` raised by the report of `outcome` (review fix of
/// issue #3052).
///
/// A reported irreversible effect survives each compensation, so the class
/// is at least `Irreversible`. A reported residue makes it at least
/// `Residue`. The raise never lowers a class, and `Unknown` stays top.
///
/// The activity raises the live class before the result cap. The fold
/// raises the accepted class again, because an enforced precondition may
/// lower it. Each reads only whether a report is there, never a code.
#[must_use]
pub const fn reported_class(mut class: CallClass, outcome: &ToolOutcome) -> CallClass {
    let floor = if !outcome.irreversible.is_empty() {
        Reversibility::Irreversible
    } else if !outcome.residue.is_empty() {
        Reversibility::Residue
    } else {
        return class;
    };
    if class.class.rank() < floor.rank() {
        class.class = floor;
    }
    class
}

/// Whether a call that ran declared a class below `Irreversible` that the
/// lift did not keep (R19, issue #3052). `compensates` holds when the turn
/// listed the tool as one that compensates.
///
/// The recorder keeps such a class only for a held undo or a tool that
/// compensates. Any other tool reads as `Irreversible`, and `declared`
/// keeps its declaration. So the declaration claims an undo that the tool
/// cannot return, which is a violation when the call returned no token.
/// A failed call claims nothing. A read changes nothing, so it needs no
/// undo. A trusted R call holds its role by retry, not by a token, so it
/// claims nothing either. The memory store tool on a store that does not
/// compensate is such a call.
fn claims_undo(ran: Option<&ToolOutcome>, latest: Option<&CallClass>, compensates: bool) -> bool {
    // Under the lift, a tool that compensates keeps its declared class, a
    // fence cap aside. A recorded `Irreversible` then comes from a worker
    // with a window of zero, which keeps the clamp (issue #3033). That
    // record claims no undo.
    let clamped = latest.is_some_and(|class| class.class == Reversibility::Irreversible);
    if compensates && clamped {
        return false;
    }
    let landed = ran.is_some_and(|outcome| !outcome.is_error);
    let declared = latest
        .filter(|class| !class.retriable && class.scope != ToolEffect::ReadOnly)
        .and_then(|class| class.declared);
    landed && declared.is_some_and(|class| class.rank() < Reversibility::Irreversible.rank())
}

/// Whether the activity reported a violation on the outcome of a call that
/// ran (issue #3037).
///
/// Only `agent_tool_effect` reports one, such as a missing echo of the
/// precondition.
///
/// # Panics
///
/// Panics on an entry that this binary does not know, through the
/// contained-panic path (hub M7). A newer worker then runs the task.
fn reported(reached: &Reached<'_>) -> bool {
    let Reached::Ran(outcome) = reached else {
        return false;
    };
    for found in &outcome.violations {
        match found {
            Violation::PreconditionEcho | Violation::LateExpiry | Violation::TokenRefused => {}
            Violation::Unknown => unknown_violation(),
        }
    }
    !outcome.violations.is_empty()
}

/// Fail the workflow task on a recorded violation that this binary does not
/// know. See [`reported`].
#[cold]
const fn unknown_violation() -> ! {
    super::mode::contained_panic(
        "history recorded a violation that this binary does not know; a newer worker must run it",
    )
}

/// [`fold`] in a run without the phase 2 patch: the fold of phase 1.
#[cfg(test)]
pub fn fold_v1(
    bound: Option<&CallClass>,
    reached: &Reached<'_>,
    unapproved: bool,
) -> (Option<Role>, bool) {
    fold(bound, reached, unapproved, RevRun::OFF)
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
    use super::{Reached, ReadKind, fold, fold_v1, landed, landed_v1, read_kind};
    use crate::reversibility::kernel::{Landed, settle};
    use crate::reversibility::{
        Basis, CallClass, OutcomeKind, Phase, RevMode, RevRun, Reversibility, Role, UnknownCause,
        UnknownOutcome,
    };
    use crate::tool::ToolEffect;
    use crate::types::ToolOutcome;

    /// A run under `mode` that passed the phase 2 patch when `patched`.
    const fn run(mode: RevMode, patched: bool) -> RevRun {
        RevRun {
            mode,
            vocab: 1,
            unknown_outcome: patched,
            compensation: false,
        }
    }

    /// A ran outcome of `kind` with the class of a pivot.
    fn kinded(kind: OutcomeKind, is_error: bool) -> ToolOutcome {
        let mut outcome = ran(Some(pivot()), is_error);
        outcome.kind = Some(kind);
        outcome
    }

    /// The facts of an unknown outcome with `cause`.
    const fn facts(cause: UnknownCause, reconcilable: bool) -> UnknownOutcome {
        UnknownOutcome {
            cause,
            reconcilable,
            attempt: 1,
        }
    }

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

    /// Issue #3037. A violation that the effect activity reports counts,
    /// also when the class stays at the bound. Only a call that ran carries
    /// one. An unknown entry takes the contained-panic path (hub M7).
    #[test]
    fn a_reported_violation_counts_at_the_bound_class() {
        use crate::reversibility::Violation;
        for mode in [RevMode::Shadow, RevMode::Enforce] {
            for bound in [pivot(), compensable(), retriable()] {
                let plain = ran(Some(bound.clone()), false);
                let (_, clean) = fold(Some(&bound), &Reached::Ran(&plain), false, run(mode, true));
                assert!(!clean, "{bound:?}");
                let mut breached = plain.clone();
                breached.kind = Some(OutcomeKind::Effect);
                breached.violations.push(Violation::PreconditionEcho);
                let (_, violation) = fold(
                    Some(&bound),
                    &Reached::Ran(&breached),
                    false,
                    run(mode, true),
                );
                assert!(violation, "{bound:?}");
                breached.violations.push(Violation::Unknown);
                let caught = std::panic::catch_unwind(|| {
                    fold(
                        Some(&bound),
                        &Reached::Ran(&breached),
                        false,
                        run(mode, true),
                    )
                });
                assert!(caught.is_err(), "{bound:?}");
            }
        }
        assert!(!super::reported(&Reached::NotRun));
    }

    /// The table of the record: each path and outcome maps to its landing.
    #[test]
    fn each_path_lands_as_the_record_says() {
        let effect = ran(Some(pivot()), false);
        let error = ran(Some(pivot()), true);
        let dropped = ran(None, false);
        let interrupted = ran(None, true);
        let cases = [
            (Reached::NotRun, Landed::Nothing),
            (Reached::Asked, Landed::Nothing),
            (Reached::Interrupted(&interrupted), Landed::Unknown),
            (Reached::Ran(&effect), Landed::Effect),
            (Reached::Ran(&error), Landed::Unknown),
            (Reached::Ran(&dropped), Landed::Unknown),
            (Reached::Own(&ran(None, false)), Landed::Effect),
            (Reached::Own(&ran(None, true)), Landed::Unknown),
            (Reached::Sent(&ran(None, true)), Landed::Effect),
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
        let interrupted = ran(None, true);
        assert_eq!(
            fold_v1(Some(&pivot()), &Reached::Interrupted(&interrupted), false),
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
        let sent = ran(None, false);
        let (role, violation) = fold_v1(Some(&ask), &Reached::Sent(&sent), false);
        assert_eq!((role, violation), (Some(Role::P), false));
        assert_eq!(settle(Phase::Open, role, violation), Phase::Committed);
        let (role, violation) = fold_v1(Some(&ask), &Reached::NotRun, false);
        assert_eq!((role, violation), (None, false));
        assert_eq!(settle(Phase::Open, role, violation), Phase::Open);
    }

    /// Issue #3022, K3. An outcome with no kind is read only under the
    /// phase 2 patch and a mode other than `Off`. Under `Shadow` and
    /// `Enforce` it maps to `Unknown`, not reconcilable, when `is_error`,
    /// and to `Effect` otherwise. The read writes no kind.
    #[test]
    fn a_missing_kind_reads_by_mode() {
        let effect = ran(Some(pivot()), false);
        let error = ran(Some(pivot()), true);
        let dropped = ran(None, false);
        for outcome in [&effect, &error, &dropped] {
            assert_eq!(read_kind(RevRun::OFF, outcome), None, "Off reads no kind");
            assert_eq!(
                read_kind(run(RevMode::Off, true), outcome),
                None,
                "Off reads no kind, even with the patch"
            );
            for mode in [RevMode::Shadow, RevMode::Enforce] {
                assert_eq!(
                    read_kind(run(mode, false), outcome),
                    None,
                    "a run from before the patch keeps the phase 1 mapping"
                );
                let read = read_kind(run(mode, true), outcome).unwrap();
                let kind = if outcome.is_error {
                    OutcomeKind::Unknown
                } else {
                    OutcomeKind::Effect
                };
                assert_eq!(
                    read,
                    ReadKind {
                        kind,
                        unknown: None,
                        derived: true,
                    },
                    "{mode:?} {outcome:?}"
                );
            }
        }
    }

    /// Issue #3022. A recorded kind is read as it is. Only an `Unknown`
    /// kind keeps its facts.
    #[test]
    fn a_recorded_kind_reads_as_recorded() {
        let shadow = run(RevMode::Shadow, true);
        for kind in [
            OutcomeKind::NoEffect,
            OutcomeKind::Effect,
            OutcomeKind::AwaitingAuthorization,
        ] {
            let read = read_kind(shadow, &kinded(kind, true)).unwrap();
            assert_eq!((read.kind, read.unknown, read.derived), (kind, None, false));
        }
        let mut timeout = kinded(OutcomeKind::Unknown, true);
        timeout.unknown = Some(facts(UnknownCause::Timeout, true));
        let read = read_kind(run(RevMode::Enforce, true), &timeout).unwrap();
        assert_eq!(
            (read.kind, read.unknown, read.derived),
            (OutcomeKind::Unknown, timeout.unknown, false)
        );
        timeout.unknown = None;
        assert_eq!(read_kind(shadow, &timeout).unwrap().unknown, None);
        let mut stray = kinded(OutcomeKind::Effect, false);
        stray.unknown = Some(facts(UnknownCause::Timeout, true));
        assert_eq!(
            read_kind(shadow, &stray).unwrap().unknown,
            None,
            "facts on another kind are not read"
        );
    }

    /// Hub M7. A recorded catch-all kind fails the workflow task. It never
    /// reads as a known kind.
    #[test]
    #[should_panic(expected = "does not know")]
    fn a_catch_all_kind_fails_the_task() {
        let _ = read_kind(
            run(RevMode::Shadow, true),
            &kinded(OutcomeKind::Other, false),
        );
    }

    /// Hub M7, for a cause that this binary does not know.
    #[test]
    #[should_panic(expected = "does not know")]
    fn a_catch_all_cause_fails_the_task() {
        let mut outcome = kinded(OutcomeKind::Unknown, true);
        outcome.unknown = Some(facts(UnknownCause::Other, true));
        let _ = read_kind(run(RevMode::Enforce, true), &outcome);
    }

    /// Issue #3022. Without the patch a catch-all is never read, so a run
    /// from before the patch replays on as before.
    #[test]
    fn a_catch_all_before_the_patch_is_not_read() {
        let mut outcome = kinded(OutcomeKind::Other, true);
        outcome.unknown = Some(facts(UnknownCause::Other, true));
        let reached = Reached::Ran(&outcome);
        assert_eq!(
            landed(&reached, run(RevMode::Shadow, false)),
            Landed::Unknown
        );
    }

    /// Issue #3022, section 5.3 of the phase 1 record. Under the patch the
    /// landing reads the recorded kind. `NoEffect` and
    /// `AwaitingAuthorization` land nothing. `Effect` lands `Effect` with a
    /// class, and `Unknown` with none. `Unknown` lands `Unknown`. A missing
    /// kind keeps the landing of phase 1.
    #[test]
    fn a_recorded_kind_lands_as_the_record_says() {
        let on = run(RevMode::Shadow, true);
        let mut classless = kinded(OutcomeKind::Effect, false);
        classless.class = None;
        let cases = [
            (kinded(OutcomeKind::NoEffect, true), Landed::Nothing),
            (
                kinded(OutcomeKind::AwaitingAuthorization, true),
                Landed::Nothing,
            ),
            (kinded(OutcomeKind::Effect, false), Landed::Effect),
            (kinded(OutcomeKind::Effect, true), Landed::Effect),
            (classless, Landed::Unknown),
            (kinded(OutcomeKind::Unknown, true), Landed::Unknown),
            (ran(Some(pivot()), true), Landed::Unknown),
            (ran(Some(pivot()), false), Landed::Effect),
            (ran(None, false), Landed::Unknown),
        ];
        for (outcome, expected) in &cases {
            let reached = Reached::Ran(outcome);
            assert_eq!(landed(&reached, on), *expected, "{outcome:?}");
            assert_eq!(
                landed(&reached, run(RevMode::Shadow, false)),
                landed_v1(&reached),
                "without the patch the phase 1 landing stays: {outcome:?}"
            );
        }
        // A workflow-run tool with no kind maps by the rule of #2995,
        // which equals its landing of phase 1.
        for is_error in [false, true] {
            let own = ran(None, is_error);
            let reached = Reached::Own(&own);
            assert_eq!(landed(&reached, on), landed_v1(&reached));
        }
        let interrupted = ran(None, true);
        for reached in [
            Reached::NotRun,
            Reached::Asked,
            Reached::Interrupted(&interrupted),
            Reached::Sent(&interrupted),
        ] {
            assert_eq!(landed(&reached, on), landed_v1(&reached), "{reached:?}");
        }
    }

    /// Record row of issue #3022. An app tool with `uses_workspace()` that
    /// declares `Clean` meets an `Unknown` outcome. Its basis is
    /// `Declared`, so its role is P, and it commits an open unit. The
    /// same tool with a `NoEffect` refusal lands nothing.
    #[test]
    fn an_unknown_outcome_of_a_clean_workspace_tool_is_p() {
        let workspace = CallClass::new(ToolEffect::Write, Reversibility::Clean, Basis::Declared);
        let on = run(RevMode::Enforce, true);
        let mut unknown = ran(Some(workspace.clone()), true);
        unknown.kind = Some(OutcomeKind::Unknown);
        unknown.unknown = Some(facts(UnknownCause::ToolError, false));
        let folded = fold(Some(&workspace), &Reached::Ran(&unknown), false, on);
        assert_eq!(folded, (Some(Role::P), false));
        assert_eq!(settle(Phase::Open, folded.0, folded.1), Phase::Committed);
        let mut refused = ran(Some(workspace.clone()), true);
        refused.kind = Some(OutcomeKind::NoEffect);
        let folded = fold(Some(&workspace), &Reached::Ran(&refused), false, on);
        assert_eq!(folded, (None, false));
        assert_eq!(settle(Phase::Open, folded.0, folded.1), Phase::Open);
    }

    /// Section 5.3 of the phase 1 record. Under the patch the activity
    /// refusal of a live class above the bound is `NoEffect`. It lands
    /// nothing, so it is no violation. Without the patch it lands
    /// `Unknown` and breaks the bound, as in phase 1.
    #[test]
    fn a_refusal_above_the_bound_lands_nothing_under_the_patch() {
        let write = CallClass::new(
            ToolEffect::Write,
            Reversibility::Irreversible,
            Basis::Declared,
        );
        let mut refused = ran(Some(pivot()), true);
        refused.kind = Some(OutcomeKind::NoEffect);
        let reached = Reached::Ran(&refused);
        assert_eq!(
            fold(Some(&write), &reached, false, run(RevMode::Enforce, true)),
            (None, false)
        );
        assert_eq!(
            fold(Some(&write), &reached, false, run(RevMode::Enforce, false)),
            (Some(Role::P), true)
        );
    }

    /// P4 (issue #3027). Under the patch an interrupted call lands by the
    /// kind that the workflow made for it. `Unknown{Interrupted}` is P for
    /// a shared call, and a Local bound stays Local. A call that the turn
    /// recorded as confined or as a trusted read is `NoEffect`, so it
    /// lands nothing. Without the patch the call lands `Unknown`, as in
    /// phase 1.
    #[test]
    fn an_interrupted_call_lands_by_its_kind() {
        let on = run(RevMode::Enforce, true);
        let mut unknown = ran(None, true);
        unknown.kind = Some(OutcomeKind::Unknown);
        unknown.unknown = Some(facts(UnknownCause::Interrupted, false));
        let mut no_effect = ran(None, true);
        no_effect.kind = Some(OutcomeKind::NoEffect);
        let shared = CallClass::new(ToolEffect::Write, Reversibility::Clean, Basis::Declared);
        for (bound, role, phase) in [
            (pivot(), Some(Role::P), Phase::Committed),
            (shared, Some(Role::P), Phase::Committed),
            (local(), Some(Role::Local), Phase::Open),
        ] {
            let folded = fold(Some(&bound), &Reached::Interrupted(&unknown), false, on);
            assert_eq!(folded, (role, false), "{bound:?}");
            assert_eq!(settle(Phase::Open, folded.0, folded.1), phase, "{bound:?}");
        }
        assert_eq!(
            fold(Some(&pivot()), &Reached::Interrupted(&no_effect), false, on),
            (None, false),
            "a confined call or a trusted read lands nothing"
        );
        assert_eq!(
            fold(
                Some(&pivot()),
                &Reached::Interrupted(&no_effect),
                false,
                run(RevMode::Enforce, false)
            ),
            (Some(Role::P), false),
            "without the patch an interrupted call lands Unknown"
        );
    }

    /// Issue #3027. Under the patch a workflow-run tool lands by the kind
    /// that the workflow made for it. A refusal lands nothing, so a failed
    /// plan of a follow-up keeps the phase. A failed child lands `Unknown`.
    #[test]
    fn a_workflow_run_tool_lands_by_its_kind() {
        let on = run(RevMode::Shadow, true);
        let mut refused = ran(None, true);
        refused.kind = Some(OutcomeKind::NoEffect);
        let mut acted = ran(None, false);
        acted.kind = Some(OutcomeKind::Effect);
        let mut in_doubt = ran(None, true);
        in_doubt.kind = Some(OutcomeKind::Unknown);
        in_doubt.unknown = Some(facts(UnknownCause::ToolError, false));
        for (outcome, landing) in [
            (&refused, Landed::Nothing),
            (&acted, Landed::Effect),
            (&in_doubt, Landed::Unknown),
        ] {
            assert_eq!(landed(&Reached::Own(outcome), on), landing, "{outcome:?}");
        }
        assert_eq!(
            fold(Some(&pivot()), &Reached::Own(&refused), false, on),
            (None, false)
        );
        assert_eq!(
            landed(&Reached::Own(&refused), run(RevMode::Shadow, false)),
            Landed::Unknown,
            "without the patch an error of a workflow-run tool lands Unknown"
        );
    }

    /// A `Residue` write of an app tool that compensates, as a lifted run
    /// records it: kept below `Irreversible`, with no R eligibility.
    fn held() -> CallClass {
        CallClass::new(ToolEffect::Write, Reversibility::Residue, Basis::Declared)
    }

    /// A live undo token for the lift tests.
    fn undo() -> Box<crate::reversibility::UndoToken> {
        use crate::reversibility::kernel::KeyPurpose;
        use crate::reversibility::{Inverse, TargetRef, UndoToken, effect_key};
        let key = effect_key(KeyPurpose::Forward, "run-1", 1, "c1");
        let target = TargetRef::new("x").expect("a short target");
        Box::new(UndoToken::new(key, target, Inverse::Restore))
    }

    /// Issue #3052, phase 1 record row 7. In a lifted run a `Residue` bound
    /// reads as C. A call that ran with a token keeps its class and is no
    /// violation. With no token the class has no undo, so the call is a
    /// violation (R19).
    #[test]
    fn a_lifted_c_step_is_a_violation_only_without_a_token() {
        use super::fold_accepted;
        let lifted = RevRun {
            compensation: true,
            ..run(RevMode::Enforce, true)
        };
        let mut with = ran(Some(held()), false);
        with.undo = Some(undo());
        let bare = ran(Some(held()), false);
        let fold = |outcome: &ToolOutcome, run: RevRun| {
            fold_accepted(
                Some(&held()),
                &Reached::Ran(outcome),
                false,
                run,
                None,
                false,
            )
        };
        assert_eq!(fold(&with, lifted), (Some(Role::C), false));
        let (_, violation) = fold(&bare, lifted);
        assert!(violation, "a C step with no token violates R19");

        // A run without the patch keeps the clamp: the class reads as
        // `Irreversible`, so the token counts for nothing.
        let clamped = run(RevMode::Enforce, true);
        assert_eq!(fold(&with, clamped).0, Some(Role::P));
    }

    /// Issue #3052, V23. An enforced precondition lowers the class of a call
    /// that ran to its captured class. The fold then reads the accepted
    /// class in place of the recorded one.
    #[test]
    fn an_accepted_class_replaces_the_recorded_class_of_a_ran_call() {
        use super::fold_accepted;
        let lifted = RevRun {
            compensation: true,
            ..run(RevMode::Enforce, true)
        };
        let mut outcome = ran(Some(held()), false);
        outcome.undo = Some(undo());
        let reached = Reached::Ran(&outcome);
        let fold =
            |accepted| fold_accepted(Some(&held()), &reached, false, lifted, accepted, false);
        assert_eq!(fold(None), (Some(Role::C), false));
        assert_eq!(fold(Some(Reversibility::Clean)), (Some(Role::C), false));
        let (_, violation) = fold(Some(Reversibility::Irreversible));
        assert!(violation, "a class above the bound violates");
    }

    /// Review fix of issue #3052. A reported irreversible effect keeps the
    /// class of a call that ran at `Irreversible`. An accepted class from an
    /// enforced precondition never lowers it, so the call reads as P, token
    /// or not. Above a lower bound it is also a violation. A cap that drops
    /// the class keeps the floor of the report.
    #[test]
    fn a_reported_irreversible_effect_keeps_the_call_a_pivot() {
        use super::fold_accepted;
        use crate::reversibility::IrreversibleEffect;
        let lifted = RevRun {
            compensation: true,
            ..run(RevMode::Enforce, true)
        };
        let top = CallClass::new(
            ToolEffect::Write,
            Reversibility::Irreversible,
            Basis::Declared,
        );
        let mut outcome = ran(Some(held()), false);
        outcome.undo = Some(undo());
        outcome.irreversible.push(IrreversibleEffect::Delivered {
            code: "mail_sent".into(),
        });
        let clean = Some(Reversibility::Clean);
        let fold = |bound: &CallClass, outcome: &ToolOutcome| {
            fold_accepted(
                Some(bound),
                &Reached::Ran(outcome),
                false,
                lifted,
                clean,
                false,
            )
        };
        assert_eq!(fold(&top, &outcome), (Some(Role::P), false));
        let (role, violation) = fold(&held(), &outcome);
        assert_eq!(role, Some(Role::P));
        assert!(violation, "an effect above the bound violates");
        outcome.class = None;
        assert_eq!(fold(&held(), &outcome).0, Some(Role::P));

        // A reported residue alone keeps a C step.
        outcome.irreversible.clear();
        outcome.class = Some(held());
        outcome
            .residue
            .push(crate::reversibility::Residue::SideChannel {
                code: "audit_log".into(),
            });
        assert_eq!(fold(&held(), &outcome), (Some(Role::C), false));
    }

    /// Issue #3052, R19. In a lifted run, a call that ran with no token is
    /// a violation when the lift did not keep its declared class. A read, a trusted R call, a failed call and a run with
    /// no lift claim no undo.
    #[test]
    fn an_unkept_declaration_with_no_token_is_a_violation_only_under_the_lift() {
        use super::fold_accepted;
        let lifted = RevRun {
            compensation: true,
            ..run(RevMode::Enforce, true)
        };
        let clamped = |scope, retriable| CallClass {
            retriable,
            declared: Some(Reversibility::Residue),
            ..CallClass::new(scope, Reversibility::Irreversible, Basis::Declared)
        };
        let fold = |class: CallClass, is_error: bool, run: RevRun| {
            let outcome = ran(Some(class.clone()), is_error);
            fold_accepted(
                Some(&class),
                &Reached::Ran(&outcome),
                false,
                run,
                None,
                false,
            )
            .1
        };
        assert!(fold(clamped(ToolEffect::Write, false), false, lifted));
        assert!(!fold(clamped(ToolEffect::ReadOnly, false), false, lifted));
        assert!(!fold(clamped(ToolEffect::Internal, true), false, lifted));
        assert!(!fold(clamped(ToolEffect::Write, false), true, lifted));
        let unlifted = run(RevMode::Enforce, true);
        assert!(!fold(clamped(ToolEffect::Write, false), false, unlifted));
    }

    /// Issue #3033. A worker with an undo window of zero keeps the class
    /// clamp, so it records a compensating tool as `Irreversible` with its
    /// declaration. That record claims no undo, so it is no violation (R19).
    /// The call still lands as P, as under the clamp.
    #[test]
    fn a_zero_window_clamp_of_a_compensating_tool_is_no_violation() {
        use super::fold_accepted;
        let lifted = RevRun {
            compensation: true,
            ..run(RevMode::Enforce, true)
        };
        let class = CallClass {
            declared: Some(Reversibility::Residue),
            ..CallClass::new(
                ToolEffect::Write,
                Reversibility::Irreversible,
                Basis::Declared,
            )
        };
        let outcome = ran(Some(class.clone()), false);
        let fold = |compensates| {
            fold_accepted(
                Some(&class),
                &Reached::Ran(&outcome),
                false,
                lifted,
                None,
                compensates,
            )
        };
        assert_eq!(fold(true), (Some(Role::P), false));
        assert!(
            fold(false).1,
            "a tool that does not compensate claims an undo"
        );
    }
}
