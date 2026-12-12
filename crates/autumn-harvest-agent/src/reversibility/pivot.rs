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
//!   the phase. Under `Enforce` [`UnitState::park`] turns a pivot-rule Ask
//!   into an approval wait with the [`boundary_text`] (issue #3003).
//!   [`UnitState::dispatch`] opens the next unit when a person approves
//!   that Ask. Under `Shadow` the run treats each such Ask as approved.
//! - [`UnitState::settle`] moves the phase on the outcome role and the
//!   violation that [`fold`](super::landing::fold) gives.
//!
//! Nothing here is recorded. The workflow rebuilds the state from the
//! recorded classes and outcomes on replay. A run with the mode `Off`
//! never reads it.

use super::kernel::{self, Gate};
use super::{CallClass, Phase, RevCounters, RevMode, RevRun, Role, SeedPhase, UnitSeed};
use crate::policy::ToolDecision;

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
    /// The run passed the phase 3 patch, so the gate reads each recorded
    /// class as the lifted bound (issue #3052).
    pub lifted: bool,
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
            lifted: run.compensation,
        }
    }

    /// The unit that a follow-up op continues: the unit of its seed
    /// (issue #3004).
    ///
    /// The op opens no unit, so it counts none. The seed phase reads by
    /// the vocab of the op, so a value that the op cannot read starts
    /// `Breached`. A missing seed starts `Committed` ([`kernel::resumed`]).
    /// The steps and the violations of the earlier op stay with it. With
    /// the mode `Off` the op reads no seed.
    pub const fn resume(run: RevRun, seed: Option<&UnitSeed>) -> Self {
        let shadow = !matches!(run.mode, RevMode::Enforce);
        let (seq, phase) = match seed {
            _ if !run.is_on() => (1, Some(Phase::Open)),
            Some(seed) => (seed.seq, Some(seed.phase.to_phase(run.vocab))),
            None => (1, None),
        };
        // A seed with no sequence number is malformed. Its unit is unit 1.
        let seq = if seq == 0 { 1 } else { seq };
        Self {
            seq,
            phase: kernel::resumed(phase),
            shared_steps: 0,
            violations: 0,
            shadow,
            lifted: run.compensation,
        }
    }

    /// The seed that a booking writes (issue #3004).
    ///
    /// An op end freezes the registry, so the seed phase comes from
    /// [`kernel::frozen`]. A writer never writes `SeedPhase::Unknown`.
    pub fn seed(&self) -> UnitSeed {
        UnitSeed {
            seq: self.seq,
            phase: SeedPhase::from(kernel::frozen(self.phase, self.shared_steps)),
        }
    }

    /// The pivot rule for a call of class `bound`. `None` is an unknown
    /// tool or a turn with no classes, so its role is P.
    pub const fn gate(&self, bound: Option<&CallClass>) -> PivotGate {
        let role = kernel::role_in(bound, self.lifted);
        PivotGate {
            role,
            pivot: kernel::pivot_gate(self.phase, role),
        }
    }

    /// The decision of a call under the pivot rule (issue #3003).
    ///
    /// Under `Enforce` a pivot-rule Ask parks the call with the
    /// [`boundary_text`]. An Allow becomes an Ask. The text leads the
    /// reason of an app Ask, so the reason cut keeps it. A Deny stays a
    /// Deny. Under each other mode, and when the rule allows, the decision
    /// stays as it is.
    pub fn park(&self, gate: PivotGate, decision: ToolDecision) -> ToolDecision {
        if self.shadow || !matches!(gate.pivot, Gate::Ask) {
            return decision;
        }
        let text = boundary_text(self);
        match decision {
            ToolDecision::Allow => ToolDecision::RequireApproval { reason: text },
            ToolDecision::RequireApproval { reason } => ToolDecision::RequireApproval {
                reason: format!("{text}; {reason}"),
            },
            deny @ ToolDecision::Deny { .. } => deny,
        }
    }

    /// Start a call that the decision lets run. Returns whether the call
    /// runs without a needed approval.
    ///
    /// A person's approval of a pivot-rule Ask opens the next unit, an
    /// `Edit` included. So does each such Ask under `Shadow`. The approved
    /// call is the first step of the new unit, at the phase that
    /// [`kernel::opened`] gives. [`kernel::boundary`] decides it. Under
    /// `Enforce` [`UnitState::park`] parks the call first. A call that
    /// still passes the Ask with no approval breaks its bound.
    pub const fn dispatch(
        &mut self,
        gate: PivotGate,
        approved: bool,
        rev: &mut RevCounters,
    ) -> bool {
        let approved = approved || self.shadow;
        if kernel::boundary(self.phase, gate.role, approved) {
            self.seq = kernel::strike(self.seq, true);
            self.phase = kernel::opened(gate.role);
            self.shared_steps = 0;
            self.violations = 0;
            rev.units = rev.units.saturating_add(1);
            false
        } else {
            !approved && matches!(gate.pivot, Gate::Ask)
        }
    }

    /// Move the unit on the outcome of a call.
    ///
    /// `role` and `violation` come from `fold`. The phase moves by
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

    /// Count one opaque step: a fan-out sibling under `Shadow` (issue
    /// #3006).
    ///
    /// A sibling runs in its own child history, so the parent cannot see
    /// its calls. Its role is P, as for an unknown tool. A read-only
    /// sibling is P too, because it can still run app `ReadOnly` tools,
    /// and those are not Local (#2994). The step takes the pivot rule
    /// like a call:
    ///
    /// - A pivot-rule Ask counts in `pivot_asks` when `table` allows. The
    ///   recorded decision of a batched delegation is always Allow.
    /// - Under `Shadow` that Ask opens the next unit.
    /// - Under `Enforce` the fan-out bound is 1, so no sibling runs. A step
    ///   that passed the Ask there would break its bound.
    ///
    /// The step lands as an effect, so it commits an open unit.
    pub const fn opaque(&mut self, table: Gate, rev: &mut RevCounters) {
        let gate = self.gate(None);
        if pivot_load(gate.pivot, table, Gate::Allow) {
            rev.pivot_asks = rev.pivot_asks.saturating_add(1);
        }
        let unapproved = self.dispatch(gate, false, rev);
        self.settle(Some(Role::P), unapproved, rev);
        rev.opaque_steps = rev.opaque_steps.saturating_add(1);
    }
}

/// The boundary text of a parked call (hub section 1.5).
///
/// It tells the person what an approval costs. The approval ends the
/// unit, and the shared steps of the unit can no longer be undone.
pub fn boundary_text(unit: &UnitState) -> String {
    let steps = match unit.shared_steps {
        1 => "1 earlier step".to_owned(),
        n => format!("{n} earlier steps"),
    };
    match unit.phase {
        Phase::Breached => format!(
            "point of no return: unit {} broke its bound, so approving ends it, \
             and its {steps} can no longer be undone",
            unit.seq
        ),
        Phase::Open | Phase::Committed => format!(
            "point of no return: approving ends unit {}, and its {steps} can no longer be undone",
            unit.seq
        ),
    }
}

/// Whether a pivot-rule Ask is added load: `pivot_asks` (hub section 1.3).
///
/// It counts only when term 4 asks and the table term and the recorded
/// decision both allow. A call adds to at most one added-load count, so a
/// call that the table or the app layers already gate does not count.
/// A call that a run rule refused counted there, so the caller skips it
/// (issues #3007 and #3008).
pub const fn pivot_load(pivot: Gate, table: Gate, recorded: Gate) -> bool {
    matches!(pivot, Gate::Ask) && matches!(table, Gate::Allow) && matches!(recorded, Gate::Allow)
}

#[cfg(test)]
mod tests {
    use super::{UnitState, boundary_text, pivot_load};
    use crate::policy::ToolDecision;
    use crate::reversibility::kernel::Gate;
    use crate::reversibility::landing::{Reached, fold_v1};
    use crate::reversibility::{
        Basis, CallClass, Phase, RevCounters, RevMode, RevRun, Reversibility, Role, SeedPhase,
        UnitSeed,
    };
    use crate::tool::ToolEffect;
    use crate::types::ToolOutcome;

    const SHADOW: RevRun = RevRun {
        mode: RevMode::Shadow,
        vocab: 1,
        unknown_outcome: false,
        compensation: false,
    };

    const ENFORCE: RevRun = RevRun {
        mode: RevMode::Enforce,
        vocab: 1,
        unknown_outcome: false,
        compensation: false,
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

    /// The `Enforce` path of the fold. The end-to-end rows run in
    /// `tests/agent_reversibility.rs`, module `units` (issue #3030). A
    /// pivot Ask that a person approves opens the next unit. A call that
    /// runs past the Ask without an approval breaks its bound.
    /// The workflow parks that call first with `park` (issue #3003).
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

    /// Issue #3003, the failing-first case. Under `Enforce` an email
    /// commits unit 1. A second email then parks with the boundary text,
    /// and its approval opens unit 2.
    #[test]
    fn under_enforce_a_second_pivot_parks_with_the_boundary_text() {
        let mut rev = RevCounters::default();
        let mut unit = UnitState::first(ENFORCE, &mut rev);
        let gate = unit.gate(Some(&email()));
        assert_eq!(unit.park(gate, ToolDecision::Allow), ToolDecision::Allow);
        step(&mut unit, &email(), &mut rev);
        assert_eq!((unit.seq, unit.phase), (1, Phase::Committed));

        let gate = unit.gate(Some(&email()));
        let text = "point of no return: approving ends unit 1, \
                    and its 1 earlier step can no longer be undone";
        assert_eq!(boundary_text(&unit), text);
        assert_eq!(
            unit.park(gate, ToolDecision::Allow),
            ToolDecision::RequireApproval {
                reason: text.to_owned()
            }
        );
        assert!(!unit.dispatch(gate, true, &mut rev), "a person approved");
        assert_eq!(
            (unit.seq, unit.phase, unit.shared_steps),
            (2, Phase::Committed, 0)
        );
        assert_eq!((rev.units, rev.violations), (2, 0));
    }

    /// The boundary text leads the reason of an app Ask, so the reason cut
    /// keeps it. A Deny stays as it is. A `Breached` unit names its breach.
    #[test]
    fn the_boundary_text_leads_an_app_ask_and_leaves_a_deny() {
        let mut rev = RevCounters::default();
        let mut unit = UnitState::first(ENFORCE, &mut rev);
        step(&mut unit, &compensable(), &mut rev);
        step(&mut unit, &email(), &mut rev);
        let gate = unit.gate(Some(&compensable()));
        let asked = unit.park(
            gate,
            ToolDecision::RequireApproval {
                reason: "the app asks".to_owned(),
            },
        );
        assert_eq!(
            asked,
            ToolDecision::RequireApproval {
                reason: "point of no return: approving ends unit 1, and its 2 \
                         earlier steps can no longer be undone; the app asks"
                    .to_owned()
            }
        );
        let deny = ToolDecision::Deny {
            reason: "no".to_owned(),
        };
        assert_eq!(unit.park(gate, deny.clone()), deny);

        unit.settle(Some(Role::P), true, &mut rev);
        assert_eq!(unit.phase, Phase::Breached);
        let gate = unit.gate(Some(&memory()));
        assert_eq!(
            unit.park(gate, ToolDecision::Allow),
            ToolDecision::RequireApproval {
                reason: "point of no return: unit 1 broke its bound, so approving \
                         ends it, and its 3 earlier steps can no longer be undone"
                    .to_owned()
            }
        );
    }

    /// No call parks for the pivot rule under `Shadow`, and a Local call or
    /// a call in an open unit never parks.
    #[test]
    fn only_an_enforced_pivot_ask_parks() {
        let local = class(
            ToolEffect::Internal,
            Reversibility::Clean,
            Basis::HarnessVerified,
        );
        let mut rev = RevCounters::default();
        let mut shadow = UnitState::first(SHADOW, &mut rev);
        step(&mut shadow, &email(), &mut rev);
        let gate = shadow.gate(Some(&email()));
        assert_eq!(gate.pivot, Gate::Ask);
        assert_eq!(shadow.park(gate, ToolDecision::Allow), ToolDecision::Allow);

        let mut unit = UnitState::first(ENFORCE, &mut rev);
        step(&mut unit, &email(), &mut rev);
        let gate = unit.gate(Some(&local));
        assert_eq!(unit.park(gate, ToolDecision::Allow), ToolDecision::Allow);
        // A person edits an asked Local call. That approval is no boundary.
        assert!(!unit.dispatch(gate, true, &mut rev));
        assert_eq!((unit.seq, unit.phase), (1, Phase::Committed));
    }

    fn seed(seq: u32, phase: SeedPhase) -> UnitSeed {
        UnitSeed { seq, phase }
    }

    /// Issue #3004. A booking writes the unit with its phase frozen. An op
    /// end freezes the registry, so a shared step makes the seed at least
    /// `Committed`. `Breached` stays.
    #[test]
    fn a_booking_freezes_the_phase_of_its_seed() {
        let mut rev = RevCounters::default();
        let mut unit = UnitState::first(SHADOW, &mut rev);
        assert_eq!(unit.seed(), seed(1, SeedPhase::Open));
        step(&mut unit, &compensable(), &mut rev);
        assert_eq!(unit.phase, Phase::Open, "a C step keeps the unit open");
        assert_eq!(unit.seed(), seed(1, SeedPhase::Committed));
        step(&mut unit, &email(), &mut rev);
        step(&mut unit, &email(), &mut rev);
        assert_eq!(unit.seed(), seed(2, SeedPhase::Committed));
        unit.settle(Some(Role::P), true, &mut rev);
        assert_eq!(unit.seed(), seed(2, SeedPhase::Breached));
    }

    /// Issue #3004 and R15, R16. A follow-up op continues the unit of its
    /// seed and counts no new unit. A missing seed starts `Committed`. A
    /// seed phase that the op cannot read starts `Breached`.
    #[test]
    fn a_followup_continues_the_unit_of_its_seed() {
        let mut rev = RevCounters::default();
        let unit = UnitState::resume(SHADOW, Some(&seed(3, SeedPhase::Committed)));
        assert_eq!(
            (
                unit.seq,
                unit.phase,
                unit.shared_steps,
                unit.violations,
                unit.shadow
            ),
            (3, Phase::Committed, 0, 0, true)
        );
        assert!(rev.is_empty(), "a follow-up opens no unit");
        let missing = UnitState::resume(SHADOW, None);
        assert_eq!((missing.seq, missing.phase), (1, Phase::Committed));
        let unknown = UnitState::resume(SHADOW, Some(&seed(2, SeedPhase::Unknown)));
        assert_eq!((unknown.seq, unknown.phase), (2, Phase::Breached));
        let malformed = UnitState::resume(SHADOW, Some(&seed(0, SeedPhase::Open)));
        assert_eq!((malformed.seq, malformed.phase), (1, Phase::Open));
        assert!(rev.is_empty());
        let enforce = UnitState::resume(ENFORCE, None);
        assert!(!enforce.shadow);

        // With the mode `Off` the op reads no seed.
        let off = UnitState::resume(RevRun::OFF, Some(&seed(4, SeedPhase::Breached)));
        assert_eq!(off, UnitState::first(RevRun::OFF, &mut rev));
        assert!(rev.is_empty());
    }

    /// Criterion 8.2. A follow-up after a pivot gets no fresh pivot budget:
    /// its first email asks.
    #[test]
    fn a_followup_after_a_pivot_asks_for_its_first_pivot() {
        let mut rev = RevCounters::default();
        let mut booker = UnitState::first(SHADOW, &mut rev);
        step(&mut booker, &email(), &mut rev);
        let mut followup = UnitState::resume(SHADOW, Some(&booker.seed()));
        assert!(step(&mut followup, &email(), &mut rev));
        assert_eq!((followup.seq, rev.units, rev.pivot_asks), (2, 2, 1));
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

    /// Issue #3006. Under `Shadow` each fan-out sibling is one opaque P
    /// step of the parent unit. The first sibling commits an open unit.
    /// The second is a would-be pivot Ask, which opens unit 2. A table
    /// term that already asks adds no pivot load.
    #[test]
    fn each_shadow_sibling_is_one_opaque_p_step() {
        let mut rev = RevCounters::default();
        let mut unit = UnitState::first(SHADOW, &mut rev);
        unit.opaque(Gate::Allow, &mut rev);
        assert_eq!(
            (unit.seq, unit.phase, unit.shared_steps),
            (1, Phase::Committed, 1)
        );
        unit.opaque(Gate::Allow, &mut rev);
        assert_eq!(
            (unit.seq, unit.phase, unit.shared_steps),
            (2, Phase::Committed, 1)
        );
        assert_eq!(
            (rev.opaque_steps, rev.pivot_asks, rev.units, rev.violations),
            (2, 1, 2, 0)
        );

        unit.opaque(Gate::Ask, &mut rev);
        assert_eq!(unit.seq, 3, "the Ask still opens the next unit");
        assert_eq!((rev.opaque_steps, rev.pivot_asks, rev.units), (3, 1, 3));
    }

    /// Under `Enforce` a sibling never runs as a child run, because the
    /// fan-out bound is 1. An opaque step that passes a pivot Ask with no
    /// approval would break its bound, so it counts as a violation.
    #[test]
    fn an_enforced_opaque_step_past_a_pivot_ask_breaks_its_bound() {
        let mut rev = RevCounters::default();
        let mut unit = UnitState::first(ENFORCE, &mut rev);
        unit.opaque(Gate::Allow, &mut rev);
        assert_eq!((unit.phase, rev.violations), (Phase::Committed, 0));
        unit.opaque(Gate::Allow, &mut rev);
        assert_eq!((unit.seq, unit.phase), (1, Phase::Breached));
        assert_eq!((rev.opaque_steps, rev.violations, rev.units), (2, 1, 1));
    }
}
