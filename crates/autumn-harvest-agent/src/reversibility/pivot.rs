//! The unit state of a run tree under the pivot rule (issue #3002).
//!
//! Section 1.5 of `docs/design/DESIGN-2972.md` defines a unit, its roles
//! and its phase machine. Section 5.3 of `docs/design/DESIGN-2972-1-shadow.md`
//! holds the state that phase 1 adds to the run tree.
//!
//! - A run, or a durable op, opens its first unit with [`UnitState::first`].
//!   Inline children share the run tree, so each child call is a step of
//!   the parent unit.
//! - [`UnitState::gate`] reads the bound role of a call and answers it by
//!   the phase. [`UnitState::dispatch`] opens the next unit when a person
//!   approves a pivot-rule Ask. Under `Shadow` the run treats each such Ask
//!   as approved.
//! - [`UnitState::settle`] moves the phase on the outcome role and the
//!   violation that [`fold_v1`](super::landing::fold_v1) gives.
//!
//! Nothing here is recorded. The workflow rebuilds the state from the
//! recorded classes and outcomes on replay. A run with the mode `Off`
//! never reads it.

use super::kernel::{self, Gate};
use super::{CallClass, Phase, RevCounters, RevMode, RevRun, Role};

/// The state of the current unit of a run tree.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct UnitState {
    /// The sequence number of the unit. The first unit is 1.
    pub seq: u32,
    /// The phase of the unit.
    pub phase: Phase,
    /// The shared steps of the unit: the calls that landed with a role
    /// other than Local.
    pub shared_steps: u32,
    /// The violations of the unit. A boundary resets the count.
    pub violations: u32,
    /// The run treats a pivot-rule Ask as approved, so no call parks for
    /// the rule. It holds under each mode but `Enforce`.
    pub shadow: bool,
}

/// The answer of the pivot rule to one call.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct PivotGate {
    /// The bound role of the call.
    pub role: Role,
    /// Term 4 of the final rule: the answer of the phase machine.
    pub pivot: Gate,
}

impl UnitState {
    /// The first unit of a run or a durable op. It counts in `units` when
    /// the mode is on.
    pub const fn first(run: RevRun, rev: &mut RevCounters) -> Self {
        if run.is_on() {
            rev.units = rev.units.saturating_add(1);
        }
        Self {
            seq: 1,
            phase: Phase::Open,
            shared_steps: 0,
            violations: 0,
            shadow: !matches!(run.mode, RevMode::Enforce),
        }
    }

    /// The pivot rule for a call of class `bound`. `None` is an unknown
    /// tool or a turn with no classes, so its role is P.
    pub const fn gate(&self, bound: Option<&CallClass>) -> PivotGate {
        let role = kernel::role_of(bound);
        PivotGate {
            role,
            pivot: kernel::pivot_gate(self.phase, role),
        }
    }

    /// Start a call that the decision lets run. Returns whether the call
    /// runs without a needed approval.
    ///
    /// A pivot-rule Ask that a person approved opens the next unit, and so
    /// does each such Ask under `Shadow`. The approved call is the first
    /// step of the new unit, at the phase that [`kernel::opened`] gives.
    /// Under `Enforce` a call that passes the Ask with no approval breaks
    /// its bound. Issue #3003 parks that call instead.
    pub const fn dispatch(
        &mut self,
        gate: PivotGate,
        approved: bool,
        rev: &mut RevCounters,
    ) -> bool {
        if !matches!(gate.pivot, Gate::Ask) {
            return false;
        }
        if approved || self.shadow {
            self.seq = kernel::strike(self.seq, true);
            self.phase = kernel::opened(gate.role);
            self.shared_steps = 0;
            self.violations = 0;
            rev.units = rev.units.saturating_add(1);
            false
        } else {
            true
        }
    }

    /// Move the unit on the outcome of a call.
    ///
    /// `role` and `violation` come from `fold_v1`. The phase moves by
    /// [`kernel::settle`], so it never goes down. A shared role adds a
    /// step. A violation adds one to the count of the unit and to the
    /// observational `rev.violations`, which no gate reads.
    pub const fn settle(&mut self, role: Option<Role>, violation: bool, rev: &mut RevCounters) {
        self.phase = kernel::settle(self.phase, role, violation);
        if matches!(role, Some(Role::C | Role::R | Role::P)) {
            self.shared_steps = self.shared_steps.saturating_add(1);
        }
        self.violations = kernel::strike(self.violations, violation);
        if violation {
            rev.violations = rev.violations.saturating_add(1);
        }
    }
}

/// Whether a pivot-rule Ask is added load: `pivot_asks` (hub section 1.3).
///
/// It counts only when term 4 asks and the table term and the recorded
/// decision both allow. A call adds to at most one added-load count, so a
/// call that the table or the app layers already gate does not count.
/// The speculative rule and the receiver rule come with later tickets.
pub const fn pivot_load(pivot: Gate, table: Gate, recorded: Gate) -> bool {
    matches!(pivot, Gate::Ask) && matches!(table, Gate::Allow) && matches!(recorded, Gate::Allow)
}

#[cfg(test)]
mod tests {
    use super::{UnitState, pivot_load};
    use crate::reversibility::kernel::Gate;
    use crate::reversibility::landing::{Reached, fold_v1};
    use crate::reversibility::{
        Basis, CallClass, Phase, RevCounters, RevMode, RevRun, Reversibility, Role,
    };
    use crate::tool::ToolEffect;
    use crate::types::ToolOutcome;

    const SHADOW: RevRun = RevRun {
        mode: RevMode::Shadow,
        vocab: 1,
    };

    const ENFORCE: RevRun = RevRun {
        mode: RevMode::Enforce,
        vocab: 1,
    };

    fn class(scope: ToolEffect, class: Reversibility, basis: Basis) -> CallClass {
        CallClass::new(scope, class, basis)
    }

    /// An app email: P.
    fn email() -> CallClass {
        class(
            ToolEffect::External,
            Reversibility::Irreversible,
            Basis::Declared,
        )
    }

    /// An app tool that declares `retriable()`. The harness records no
    /// trusted R, so it is P.
    fn app_retriable() -> CallClass {
        email()
    }

    /// The memory store tool: a trusted R.
    fn memory() -> CallClass {
        CallClass {
            retriable: true,
            declared: Some(Reversibility::Residue),
            ..class(
                ToolEffect::Internal,
                Reversibility::Irreversible,
                Basis::Declared,
            )
        }
    }

    /// A `HarnessVerified` write: C.
    fn compensable() -> CallClass {
        class(
            ToolEffect::Write,
            Reversibility::Clean,
            Basis::HarnessVerified,
        )
    }

    /// Run one call of `bound` that the app layers and the table allow, to
    /// an effect at the bound. Returns whether the pivot rule asked.
    fn step(unit: &mut UnitState, bound: &CallClass, rev: &mut RevCounters) -> bool {
        let gate = unit.gate(Some(bound));
        let asked = gate.pivot == Gate::Ask;
        if pivot_load(gate.pivot, Gate::Allow, Gate::Allow) {
            rev.pivot_asks = rev.pivot_asks.saturating_add(1);
        }
        let unapproved = unit.dispatch(gate, false, rev);
        let mut outcome = ToolOutcome::ok("done");
        outcome.class = Some(bound.clone());
        let (role, violation) = fold_v1(Some(bound), &Reached::Ran(&outcome), unapproved);
        unit.settle(role, violation, rev);
        asked
    }

    /// The first unit of a run is open, and counts as one unit only when
    /// the mode is on.
    #[test]
    fn a_run_opens_one_unit() {
        let mut rev = RevCounters::default();
        let unit = UnitState::first(SHADOW, &mut rev);
        assert_eq!((unit.seq, unit.phase, unit.shadow), (1, Phase::Open, true));
        assert_eq!(rev.units, 1);
        let mut rev = RevCounters::default();
        let unit = UnitState::first(RevRun::OFF, &mut rev);
        assert_eq!(unit.phase, Phase::Open);
        assert!(rev.is_empty());
        assert!(!UnitState::first(ENFORCE, &mut rev).shadow);
    }

    /// The `Shadow` analog of record row 3. An email commits unit 1. A post
    /// then asks under the pivot rule, and the approval that `Shadow`
    /// assumes opens unit 2 as `Committed`. The second email asks too.
    #[test]
    fn shadow_treats_a_pivot_ask_as_approved_and_opens_the_next_unit() {
        let mut rev = RevCounters::default();
        let mut unit = UnitState::first(SHADOW, &mut rev);
        assert!(!step(&mut unit, &email(), &mut rev));
        assert_eq!(
            (unit.seq, unit.phase, unit.shared_steps),
            (1, Phase::Committed, 1)
        );
        assert!(step(&mut unit, &email(), &mut rev));
        assert_eq!(
            (unit.seq, unit.phase, unit.shared_steps),
            (2, Phase::Committed, 1)
        );
        assert!(step(&mut unit, &email(), &mut rev));
        assert_eq!(unit.seq, 3);
        assert_eq!((rev.units, rev.pivot_asks, rev.violations), (3, 2, 0));
    }

    /// Record row 4. An app tool that declares `retriable()` records no
    /// trusted R. So after a pivot its call still asks.
    #[test]
    fn an_app_retriable_call_after_a_pivot_asks() {
        assert_eq!(
            crate::reversibility::kernel::role_of(Some(&app_retriable())),
            Role::P
        );
        let mut rev = RevCounters::default();
        let mut unit = UnitState::first(SHADOW, &mut rev);
        step(&mut unit, &email(), &mut rev);
        assert!(step(&mut unit, &app_retriable(), &mut rev));
        // A trusted R runs in a committed unit with no Ask.
        assert!(!step(&mut unit, &memory(), &mut rev));
        assert_eq!(rev.pivot_asks, 1);
    }

    /// Record row 5, the commit half. A memory write after a C step
    /// commits the unit. #3041 owns the `unit_committed` refusal.
    #[test]
    fn a_memory_write_after_a_c_step_commits_the_unit() {
        let mut rev = RevCounters::default();
        let mut unit = UnitState::first(SHADOW, &mut rev);
        assert!(!step(&mut unit, &compensable(), &mut rev));
        assert_eq!((unit.phase, unit.shared_steps), (Phase::Open, 1));
        assert!(!step(&mut unit, &memory(), &mut rev));
        assert_eq!((unit.phase, unit.shared_steps), (Phase::Committed, 2));
        // A C step in the committed unit asks.
        assert!(step(&mut unit, &compensable(), &mut rev));
        assert_eq!((unit.seq, unit.phase), (2, Phase::Open));
    }

    /// A Local call is outside the pivot rule, and leaves the phase.
    #[test]
    fn a_local_call_never_asks_and_never_moves_the_phase() {
        let local = class(
            ToolEffect::Internal,
            Reversibility::Clean,
            Basis::HarnessVerified,
        );
        let mut rev = RevCounters::default();
        let mut unit = UnitState::first(SHADOW, &mut rev);
        step(&mut unit, &email(), &mut rev);
        assert!(!step(&mut unit, &local, &mut rev));
        assert_eq!(
            (unit.seq, unit.phase, unit.shared_steps),
            (1, Phase::Committed, 1)
        );
    }

    /// The `Enforce` path, unit-tested only: phase 1 refuses an `Enforce`
    /// ceiling. A pivot Ask that a person approves opens the next unit. A
    /// call that runs past the Ask without an approval breaks its bound.
    /// #3003 parks that call instead.
    #[test]
    fn under_enforce_only_an_approval_opens_the_next_unit() {
        let mut rev = RevCounters::default();
        let mut unit = UnitState::first(ENFORCE, &mut rev);
        step(&mut unit, &email(), &mut rev);
        let gate = unit.gate(Some(&email()));
        assert_eq!(gate.pivot, Gate::Ask);
        assert!(!unit.dispatch(gate, true, &mut rev));
        assert_eq!(
            (unit.seq, unit.phase, unit.shared_steps),
            (2, Phase::Committed, 0)
        );

        let gate = unit.gate(Some(&email()));
        assert!(
            unit.dispatch(gate, false, &mut rev),
            "the call is unapproved"
        );
        assert_eq!(unit.seq, 2, "no approval, no boundary");
        let (role, violation) = fold_v1(Some(&email()), &Reached::NotRun, true);
        unit.settle(role, violation, &mut rev);
        assert_eq!(
            (unit.phase, unit.violations, rev.violations),
            (Phase::Breached, 1, 1)
        );
    }

    /// R11. A call with bound R whose outcome has no class breaks its
    /// bound, so the unit goes to `Breached`. Each later shared step asks.
    #[test]
    fn a_retriable_call_that_lands_unknown_breaches_the_unit() {
        let mut rev = RevCounters::default();
        let mut unit = UnitState::first(SHADOW, &mut rev);
        let gate = unit.gate(Some(&memory()));
        assert!(!unit.dispatch(gate, false, &mut rev));
        let dropped = ToolOutcome::ok("done");
        let (role, violation) = fold_v1(Some(&memory()), &Reached::Ran(&dropped), false);
        unit.settle(role, violation, &mut rev);
        assert_eq!(
            (unit.phase, unit.violations, rev.violations),
            (Phase::Breached, 1, 1)
        );
        assert!(
            step(&mut unit, &memory(), &mut rev),
            "an R asks in Breached"
        );
        assert_eq!(
            (unit.seq, unit.phase, unit.violations),
            (2, Phase::Committed, 0)
        );
    }

    /// The added load of the pivot rule counts only when the table and the
    /// app layers allow (hub section 1.3).
    #[test]
    fn a_pivot_ask_is_load_only_when_every_other_term_allows() {
        assert!(pivot_load(Gate::Ask, Gate::Allow, Gate::Allow));
        assert!(!pivot_load(Gate::Allow, Gate::Allow, Gate::Allow));
        assert!(!pivot_load(Gate::Ask, Gate::Ask, Gate::Allow));
        assert!(!pivot_load(Gate::Ask, Gate::Allow, Gate::Ask));
        assert!(!pivot_load(Gate::Ask, Gate::Allow, Gate::Deny));
    }
}
