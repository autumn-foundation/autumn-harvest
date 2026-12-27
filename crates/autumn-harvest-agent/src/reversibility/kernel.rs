//! The pure kernel of the reversibility axis: the gate (issue #2986) and the
//! unit rules (issue #2987).
//!
//! Section 1.4 of `docs/design/DESIGN-2972.md` holds the policy table and
//! its modifiers. Section 1.5 holds the roles, the phase machine and the
//! violations. Section 7 of `docs/design/DESIGN-2972-0-types.md` states V1
//! to V6. `formal/verus/src/agent_reversibility.rs` proves them for every
//! input. Issue #2999 wires the gate into `decide_calls`, as its own
//! `Strictest` layer, and adds the vocab clamp [`emit`]. Issue #3000 adds
//! [`exceeds`], the re-check of the live class in the tool-call activity.
//! Issue #3008 adds [`speculative_refuses`], the rule of a draw or a probe,
//! and section 7 of `docs/design/DESIGN-2972-1-shadow.md` states it as V10.
//!
//! The kernel reads a call in three steps:
//!
//! 1. [`gated`] reads the gated cell. It clamps the class, folds a
//!    `ReadOnly` scope above `Clean` to `Internal`, and reads an unknown
//!    tool or an `Unknown` class as [`Gated::Top`].
//! 2. [`cell_gate`] reads the [`table`] at that cell and applies the
//!    modifiers. A waiver and `attended` only lower Ask to Allow. An
//!    operator Deny is absolute.
//! 3. [`final_gate`] takes the strictest of the cell and the other terms.
//!
//! The unit rules give the pivot term of the final rule:
//!
//! 1. [`role`] reads the role of a call from its class. [`role_of`] reads a
//!    recorded `CallClass`, and an unknown tool is P.
//! 2. [`pivot_gate`] answers the call from the phase of its unit. A person's
//!    approval of the Ask opens the next unit at [`opened`]. [`boundary`]
//!    tells whether an approval ends the unit (issue #3003).
//! 3. [`outcome_role`] reads the role of the merged outcome, and
//!    [`violated`] tells whether the call broke its bound. The caller
//!    passes the outcome role as the actual role.
//! 4. [`settle`] moves the phase on the outcome, then on the violation.
//!    [`record`] and [`open_unit`] move a [`Ledger`] that carries the
//!    cumulative violation count across units.
//! 5. [`frozen`] gives the phase of a follow-up seed at an op end, and
//!    [`resumed`] gives the phase that the follow-up op starts with
//!    (issue #3004).
//!
//! [`fan_out_bound`] caps the fan-out of a round at 1 under `Enforce`
//! (issue #3006). The children then run inline, so the pivot rule sees
//! each child call.
//!
//! [`receiver_refuses`] is the receiver rule of a run with a read-only
//! mandate (issue #3007). It refuses each `Internal` call that is not
//! Local, so a read-only receiver cannot pivot through such a call.
//!
//! The gate reads the bound role, but the phase moves on the outcome role.
//! That role can sit below the bound, so the bound roles of a unit need not
//! match `C* P? R*`. V5 holds in this form. A step of a unit can land as P
//! or R, or break its bound. After it, each later shared step of that unit
//! has bound R. So at most one step of a unit lands as P with no violation.
//! A violation only raises the phase.
//!
//! Issue #3013 adds the unknown outcome of phase 2. Section 7 of
//! `docs/design/DESIGN-2972-2-unknown-outcome.md` states V11 to V16:
//!
//! 1. [`may_execute`] is the re-run guard of a claim whose handler may
//!    have started before.
//! 2. [`classify_outcome`] reads the outcome kind from the [`CallPath`] of
//!    a call. Only five bases give `NoEffect`.
//! 3. [`merge`] reads the kind after a reconcile from its [`Verdict`].
//! 4. [`gate`] is the pending gate. A pending tool asks, and in a probe it
//!    refuses.
//! 5. [`fold_pending`] moves the [`PendingTool`] state of a tool, and
//!    [`gates`] tells whether the next call of the tool asks.
//!
//! Issue #3035 adds [`key_preimage`], the preimage of an effect key.
//! Section 7 of `docs/design/DESIGN-2972-3-compensation.md` states V17: the
//! preimage is injective, and a forward key never equals an undo key.
//!
//! Issue #3038 adds the at-most-once rule of a compensation (V20).
//! [`fold_token`] folds the recorded statuses of a token into its
//! [`TokenState`], and a settled token never opens again.
//! [`may_compensate`] admits a compensate only for an open token, and a
//! re-run only for an idempotent inverse. [`count_attempt`] counts the
//! attempts of earlier runs with no recorded result (issue #2975). [`after_failure`] gives
//! `InDoubt` for each failure that a retry could repeat.
//!
//! Issue #3039 adds the fence branch of `VersionCas` and `KeyedCreate` (O16,
//! V18). [`fence_step`] reads the branch from what the target holds, and
//! [`fence_guard`] guards its write. [`fence_status`] reads the status once
//! that write landed or not. [`fenced_class`] keeps a target outside the
//! workspace `Clean` only with a [`remote_fence`].
//!
//! Issue #3052 lifts the class clamp (V23, V24). [`lift`] keeps a class
//! whose undo exists, and [`lifted_role`] reads a lifted class as recorded.
//! [`accepted_class`] lowers a class only on an enforced precondition, and
//! [`harness_verified`] gives no unconfined workspace tool the basis
//! `HarnessVerified`. [`rev_at`] reads a class as `Irreversible` from its
//! undo bound on.
//!
//! Each function does no I/O. Each is `const` except [`fold_pending`],
//! [`key_preimage`] and the helpers of the preimage, which move a `Vec`. A Verus copy of each function that reads no
//! [`Basis`] must equal its body, so edit both together.

use crate::tool::ToolEffect;

use super::{Basis, CallClass, Fence, OutcomeKind, Phase, RevMode, Reversibility, Role};

/// The answer of a gate for one call, and the value of a table cell.
///
/// The order is `Allow < Ask < Deny`. [`Gate::rank`] gives it.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum Gate {
    /// Run the call.
    Allow,
    /// Wait for a person to decide.
    Ask,
    /// Do not run the call.
    Deny,
}

impl Gate {
    /// Every answer, from the most lax to the most strict.
    pub const ALL: [Self; 3] = [Self::Allow, Self::Ask, Self::Deny];

    /// The place of the answer in the order. A higher rank is stricter.
    /// `formal/verus/src/agent_reversibility.rs` proves the function.
    #[must_use]
    pub const fn rank(self) -> u8 {
        match self {
            Self::Allow => 0,
            Self::Ask => 1,
            Self::Deny => 2,
        }
    }
}

/// One cell of the policy table: a point of the product order.
///
/// The order is the product of the scope ladder and the class chain.
/// [`leq`] gives it, and [`join`] gives the least upper bound.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct Cell {
    /// Who can see the change.
    pub scope: ToolEffect,
    /// Whether the harness can take the change back.
    pub class: Reversibility,
}

/// The cell that gates a call, after the clamp and the `ReadOnly` fold.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum Gated {
    /// A registered tool with a known class gates at this cell.
    Known(Cell),
    /// An unknown tool or an `Unknown` class. It gates as the top cell
    /// `(External, Irreversible)`, and no waiver matches it.
    Top,
}

/// The place of a scope in the ladder `ReadOnly < Internal < Write <
/// External`. A higher rank is a wider scope.
/// `formal/verus/src/agent_reversibility.rs` proves the function.
#[must_use]
pub const fn scope_rank(scope: ToolEffect) -> u8 {
    match scope {
        ToolEffect::ReadOnly => 0,
        ToolEffect::Internal => 1,
        ToolEffect::Write => 2,
        ToolEffect::External => 3,
    }
}

/// True when cell `a` is at or below cell `b` in the product order.
///
/// Each axis must be at or below its peer. So the order is not total:
/// `(ReadOnly, Irreversible)` and `(External, Clean)` do not compare.
/// `formal/verus/src/agent_reversibility.rs` proves that it is a lattice.
#[must_use]
pub const fn leq(a: Cell, b: Cell) -> bool {
    scope_rank(a.scope) <= scope_rank(b.scope) && a.class.rank() <= b.class.rank()
}

/// The least upper bound of two cells: the wider scope and the more severe
/// class. `formal/verus/src/agent_reversibility.rs` proves the function.
#[must_use]
pub const fn join(a: Cell, b: Cell) -> Cell {
    let scope = if scope_rank(a.scope) >= scope_rank(b.scope) {
        a.scope
    } else {
        b.scope
    };
    let class = if a.class.rank() >= b.class.rank() {
        a.class
    } else {
        b.class
    };
    Cell { scope, class }
}

/// True when the basis is `HarnessVerified`.
///
/// Only this basis escapes the clamp of [`clamp`]. Every other basis, an
/// unknown basis included, is less trusted.
#[must_use]
pub const fn verified(basis: &Basis) -> bool {
    match basis {
        Basis::HarnessVerified => true,
        Basis::CapabilityDerived | Basis::Probed { .. } | Basis::Declared | Basis::Unknown => false,
    }
}

/// The class that the gate reads in a run without the phase 3 patch.
///
/// A class on a basis other than `HarnessVerified` reads as
/// `Irreversible`, because no token or compensation exists before phase 3.
/// The clamp never lowers a class, so an `Unknown` class stays `Unknown`.
/// A run that passed the phase 3 patch records its classes through
/// [`lift`] instead (issue #3052).
/// `formal/verus/src/agent_reversibility.rs` proves the function.
#[must_use]
pub const fn clamp(class: Reversibility, verified: bool) -> Reversibility {
    if verified {
        class
    } else {
        match class {
            Reversibility::Unknown => Reversibility::Unknown,
            Reversibility::Clean | Reversibility::Residue | Reversibility::Irreversible => {
                Reversibility::Irreversible
            }
        }
    }
}

/// The class that the recorder keeps from phase 3 on (V23, issue #3052).
///
/// Phase 3 lifts the clamp of [`clamp`] for a class whose undo exists.
/// `verified` holds for a `HarnessVerified` basis: the harness holds the
/// undo. `compensable` holds for a tool with `compensates()` on a worker
/// with an undo window above zero. Any other class below `Irreversible`
/// still reads as `Irreversible`, and the startup lint lists its tool. The
/// lift never lowers a class, so only a capture with an enforced
/// precondition lowers one ([`accepted_class`]).
/// `formal/verus/src/agent_reversibility.rs` proves the function.
#[must_use]
pub const fn lift(class: Reversibility, verified: bool, compensable: bool) -> Reversibility {
    clamp(class, verified || compensable)
}

/// The class that pivot accounting accepts for a captured call (V23,
/// issue #3052).
///
/// `bound` is the class that the turn recorded. `captured` is the class of
/// the capture. `enforced` holds when the capture bound a precondition
/// that the target enforced: an `IfMatch` or an `IfAbsent` that the call
/// echoed. The accepted class is at most the bound. Only an enforced
/// precondition lowers it, and an `Unknown` bound stays top.
/// `formal/verus/src/agent_reversibility.rs` proves the function.
#[must_use]
pub const fn accepted_class(
    bound: Reversibility,
    captured: Reversibility,
    enforced: bool,
) -> Reversibility {
    let known = !matches!(bound, Reversibility::Unknown);
    if enforced && known && captured.rank() < bound.rank() {
        captured
    } else {
        bound
    }
}

/// Whether a tool gets the basis `HarnessVerified` (V23, issue #3052).
///
/// `listed` holds for a built-in on the fixed list of the phase 0 record.
/// `confined` holds for a tool with a `Confined` value of its own.
/// `workspace` holds for a tool that uses the workspace. A workspace tool
/// that is not confined can also reach a remote target, and the harness
/// holds the undo of its files only. So it never gets the basis.
/// `formal/verus/src/agent_reversibility.rs` proves the function.
#[must_use]
pub const fn harness_verified(listed: bool, confined: bool, workspace: bool) -> bool {
    confined || (listed && !workspace)
}

/// The class of a call with an undo bound at the time `t` (V24, issue
/// #3052).
///
/// `valid_until` is the bound of the token, in the time unit of `t`. Before it the call reads as
/// `class`. From it on, and with no bound at all, a known class reads as
/// `Irreversible`, because no compensation runs any more. An `Unknown`
/// class stays top. So the class never falls as time passes.
/// `formal/verus/src/agent_reversibility.rs` proves the function.
#[must_use]
pub const fn rev_at(class: Reversibility, valid_until: Option<i64>, t: i64) -> Reversibility {
    match valid_until {
        Some(until) if t < until => class,
        Some(_) | None => match class {
            Reversibility::Unknown => Reversibility::Unknown,
            Reversibility::Clean | Reversibility::Residue | Reversibility::Irreversible => {
                Reversibility::Irreversible
            }
        },
    }
}

/// The gated cell of a call.
///
/// An unregistered tool and an `Unknown` class read as [`Gated::Top`]. The
/// class goes through [`clamp`]. A `ReadOnly` scope with a class above
/// `Clean` is a contradiction, so it reads as `Internal`.
/// `formal/verus/src/agent_reversibility.rs` proves the function.
#[must_use]
pub const fn gated(
    scope: ToolEffect,
    class: Reversibility,
    verified: bool,
    registered: bool,
) -> Gated {
    if registered {
        let class = clamp(class, verified);
        match class {
            Reversibility::Unknown => Gated::Top,
            Reversibility::Clean => Gated::Known(Cell { scope, class }),
            Reversibility::Residue | Reversibility::Irreversible => match scope {
                ToolEffect::ReadOnly => Gated::Known(Cell {
                    scope: ToolEffect::Internal,
                    class,
                }),
                ToolEffect::Internal | ToolEffect::Write | ToolEffect::External => {
                    Gated::Known(Cell { scope, class })
                }
            },
        }
    } else {
        Gated::Top
    }
}

/// The gated cell of a recorded call class. `None` is an unknown tool.
///
/// An unknown basis is not top. The clamp reads it as `Declared` reads, and
/// the scope is known. So the gated cell bounds the call, and a waiver on
/// that cell matches it.
#[must_use]
pub const fn gated_class(class: Option<&CallClass>) -> Gated {
    match class {
        Some(call) => gated(call.scope, call.class, verified(&call.basis), true),
        None => Gated::Top,
    }
}

/// The policy table of section 1.4 of `docs/design/DESIGN-2972.md`.
///
/// The two n/a cells of the `ReadOnly` column read as the `Internal`
/// column. An `Unknown` class reads as the `Irreversible` row. So the
/// table is total and monotone.
/// `formal/verus/src/agent_reversibility.rs` proves the function.
#[must_use]
pub const fn table(cell: Cell) -> Gate {
    match cell.class {
        Reversibility::Clean => match cell.scope {
            ToolEffect::ReadOnly | ToolEffect::Internal | ToolEffect::Write => Gate::Allow,
            ToolEffect::External => Gate::Ask,
        },
        Reversibility::Residue => match cell.scope {
            ToolEffect::ReadOnly | ToolEffect::Internal => Gate::Allow,
            ToolEffect::Write | ToolEffect::External => Gate::Ask,
        },
        Reversibility::Irreversible | Reversibility::Unknown => Gate::Ask,
    }
}

/// The gate of a gated cell after the modifiers: term 1 of the final rule.
///
/// - `denied` is an operator Deny on the cell. It is absolute.
/// - `unwaived` is false when a live waiver matches the gated cell. The
///   waiver lowers Ask to Allow. No waiver matches [`Gated::Top`].
/// - `unattended` is false when a person attends the task. That lowers Ask
///   to Allow in the `Clean` and `Residue` rows only.
///
/// No modifier lowers Deny.
/// `formal/verus/src/agent_reversibility.rs` proves the function.
#[must_use]
pub const fn cell_gate(gated: Gated, unwaived: bool, unattended: bool, denied: bool) -> Gate {
    if denied {
        Gate::Deny
    } else {
        match gated {
            Gated::Top => Gate::Ask,
            Gated::Known(cell) => match table(cell) {
                Gate::Allow => Gate::Allow,
                Gate::Deny => Gate::Deny,
                Gate::Ask => {
                    let lowered = match cell.class {
                        Reversibility::Clean | Reversibility::Residue => !unwaived || !unattended,
                        Reversibility::Irreversible | Reversibility::Unknown => !unwaived,
                    };
                    if lowered { Gate::Allow } else { Gate::Ask }
                }
            },
        }
    }
}

/// The stricter of two answers.
/// `formal/verus/src/agent_reversibility.rs` proves the function.
#[must_use]
pub const fn stricter(a: Gate, b: Gate) -> Gate {
    if a.rank() >= b.rank() { a } else { b }
}

/// The final rule: the strictest of the five terms.
///
/// `cell` is the answer of [`cell_gate`]. `app` is the app policy with its
/// effect, read-only and flow layers. `speculative` is the speculative
/// rule. `pivot` is the pivot rule, and `pending` is the pending gate. The
/// answer is never laxer than any term.
/// `formal/verus/src/agent_reversibility.rs` proves the function.
#[must_use]
pub const fn final_gate(
    cell: Gate,
    app: Gate,
    speculative: Gate,
    pivot: Gate,
    pending: Gate,
) -> Gate {
    let strict = stricter(stricter(cell, app), speculative);
    stricter(stricter(strict, pivot), pending)
}

/// Whether `class` is inside the vocab `vocab` (hub section 1.3).
///
/// Each phase 0 class has vocab index 1. `Irreversible` is inside every
/// vocab, vocab 0 included, so [`emit`] always finds a value. `Unknown` is
/// inside no vocab.
/// `formal/verus/src/agent_reversibility.rs` proves the function.
#[must_use]
pub const fn inside(class: Reversibility, vocab: u32) -> bool {
    match class {
        Reversibility::Clean | Reversibility::Residue => vocab >= 1,
        Reversibility::Irreversible => true,
        Reversibility::Unknown => false,
    }
}

/// The class that an activity records in a run of vocab `vocab`: the vocab
/// clamp of hub section 1.3 (issue #2999).
///
/// A known class inside the vocab stays. Any other class becomes the least
/// known class above it inside the vocab. So `Unknown` becomes
/// `Irreversible`, and an activity never records `Unknown` or lowers a
/// class. A new value that phase 2 adds gets its own row here.
/// `formal/verus/src/agent_reversibility.rs` proves the function.
#[must_use]
pub const fn emit(class: Reversibility, vocab: u32) -> Reversibility {
    if inside(class, vocab) {
        class
    } else {
        match class {
            Reversibility::Clean => {
                if inside(Reversibility::Residue, vocab) {
                    Reversibility::Residue
                } else {
                    Reversibility::Irreversible
                }
            }
            Reversibility::Residue | Reversibility::Irreversible | Reversibility::Unknown => {
                Reversibility::Irreversible
            }
        }
    }
}

/// True when the live class of a call exceeds the bound that the gate read
/// (issue #3000).
///
/// The decision and the call can run on workers with different tools. So
/// the tool-call activity reads the class again and compares the two:
///
/// - The live cell must be at or below the bound cell in the product order.
///   Each cell holds its scope before the `ReadOnly` fold, and its class
///   after the clamp.
/// - A bound with R eligibility needs a live call with R eligibility. A
///   call that lost it is P, a stronger role than its bound.
///
/// Under `Enforce` the activity refuses a call that exceeds its bound.
/// `formal/verus/src/agent_reversibility.rs` proves the function.
#[must_use]
pub const fn exceeds(live: Cell, live_retriable: bool, bound: Cell, bound_retriable: bool) -> bool {
    !leq(live, bound) || (bound_retriable && !live_retriable)
}

/// What the merged outcome of a call says about its effect.
///
/// The unit kernel reads only these three cases. The outcome kinds of the
/// wire map onto them:
///
/// - `NoEffect` and `AwaitingAuthorization` are [`Landed::Nothing`].
/// - `Effect` is [`Landed::Effect`].
/// - `Unknown` and an interrupted shared call are [`Landed::Unknown`]. The
///   workflow fails its task on the catch-all kind before it lands.
/// - A run without the phase 2 patch reads no kind, so `landing::landed_v1`
///   reads the path of the call. It maps an error, or a ran outcome with no
///   class, to [`Landed::Unknown`]. A ran outcome with a class is
///   [`Landed::Effect`]. `landing::landed` reads the kind (issue #3022).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum Landed {
    /// The call changed nothing.
    Nothing,
    /// The call took effect, and the harness read its execution class.
    Effect,
    /// The harness does not know whether the call took effect.
    Unknown,
}

/// The pivot state that a run carries from step to step.
///
/// A unit boundary resets the phase only. The cumulative violation count
/// crosses units, ops and continue-as-new, because [`open_unit`] keeps it.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct Ledger {
    /// The sequence number of the current unit.
    pub seq: u32,
    /// The phase of the current unit.
    pub phase: Phase,
    /// The cumulative violation count of the run. It saturates.
    pub violations: u32,
}

/// The place of a role in the order `Local < C < R < P`.
///
/// A violation compares an actual role with its bound in this order.
/// `formal/verus/src/agent_reversibility.rs` proves the function.
#[must_use]
pub const fn role_rank(role: Role) -> u8 {
    match role {
        Role::Local => 0,
        Role::C => 1,
        Role::R => 2,
        Role::P => 3,
    }
}

/// The place of a phase in the order `Open < Committed < Breached`.
///
/// A violation only raises the phase in this order.
/// `formal/verus/src/agent_reversibility.rs` proves the function.
#[must_use]
pub const fn phase_rank(phase: Phase) -> u8 {
    match phase {
        Phase::Open => 0,
        Phase::Committed => 1,
        Phase::Breached => 2,
    }
}

/// The value that the harness records as `CallClass.retriable`.
///
/// `listed` is true only for a sealed built-in on the trusted R list, or
/// for an imported MCP tool whose operator entry applies (issue #3056).
/// `declared` is what the tool declares, as `declared_retriable` reads it.
/// So an app tool records false, whatever it declares.
/// `formal/verus/src/agent_reversibility.rs` proves the function.
#[must_use]
pub const fn trusted_retriable(listed: bool, declared: bool) -> bool {
    listed && declared
}

/// The role of a call in its unit, from the fields of its class.
///
/// - Local: a scope at or below `Internal` with a `Confined` value or a
///   `HarnessVerified` basis. A `ReadOnly` scope on that basis is a
///   trusted read.
/// - C: any other call whose clamped class is `Clean` or `Residue`.
/// - R: a clamped class `Irreversible` with `retriable` set. Only
///   [`trusted_retriable`] sets it, so an app tool is never R.
/// - P: any other call, an `Unknown` class included.
///
/// The class goes through [`clamp`] first, as in [`gated`]. An unknown
/// tool is P, which [`role_of`] gives.
/// `formal/verus/src/agent_reversibility.rs` proves the function.
#[must_use]
pub const fn role(
    scope: ToolEffect,
    class: Reversibility,
    verified: bool,
    confined: bool,
    retriable: bool,
) -> Role {
    let local = scope_rank(scope) <= 1 && (confined || verified);
    match clamp(class, verified) {
        Reversibility::Unknown => Role::P,
        Reversibility::Clean | Reversibility::Residue => {
            if local {
                Role::Local
            } else {
                Role::C
            }
        }
        Reversibility::Irreversible => {
            if local {
                Role::Local
            } else if retriable {
                Role::R
            } else {
                Role::P
            }
        }
    }
}

#[allow(
    clippy::fn_params_excessive_bools,
    reason = "the Verus mirror takes each fact of the role as a plain bool"
)]
/// The role of a call from its class, in a run that read its classes
/// under the lift or not (V23, issue #3052).
///
/// `lifted` holds in a run that passed the phase 3 patch. Its recorder
/// already applied [`lift`], so the recorded class is the bound, and the
/// reader keeps it. Any other run reads the class through [`clamp`], as
/// [`role`] does. Only `verified` and `confined` give Local, whatever
/// `lifted` holds.
/// `formal/verus/src/agent_reversibility.rs` proves the function.
#[must_use]
pub const fn lifted_role(
    scope: ToolEffect,
    class: Reversibility,
    verified: bool,
    lifted: bool,
    confined: bool,
    retriable: bool,
) -> Role {
    let local = scope_rank(scope) <= 1 && (confined || verified);
    match clamp(class, verified || lifted) {
        Reversibility::Unknown => Role::P,
        Reversibility::Clean | Reversibility::Residue => {
            if local {
                Role::Local
            } else {
                Role::C
            }
        }
        Reversibility::Irreversible => {
            if local {
                Role::Local
            } else if retriable {
                Role::R
            } else {
                Role::P
            }
        }
    }
}

/// The role of a recorded call class in a run that read it under the lift
/// or not. `None` is an unknown tool, so P (issue #3052).
#[must_use]
pub const fn role_in(class: Option<&CallClass>, lifted: bool) -> Role {
    match class {
        Some(call) => lifted_role(
            call.scope,
            call.class,
            verified(&call.basis),
            lifted,
            call.confined,
            call.retriable,
        ),
        None => Role::P,
    }
}

/// The gated cell of a recorded call class in a run that read it under the
/// lift or not. `None` is an unknown tool (issue #3052).
///
/// [`gated`] reads its flag for the clamp only. A lifted run passes it
/// set, so the recorded bound stays as recorded.
#[must_use]
pub const fn gated_in(class: Option<&CallClass>, lifted: bool) -> Gated {
    match class {
        Some(call) => gated(
            call.scope,
            call.class,
            verified(&call.basis) || lifted,
            true,
        ),
        None => Gated::Top,
    }
}

/// The role of a recorded call class. `None` is an unknown tool, so P.
#[must_use]
pub const fn role_of(class: Option<&CallClass>) -> Role {
    match class {
        Some(call) => role(
            call.scope,
            call.class,
            verified(&call.basis),
            call.confined,
            call.retriable,
        ),
        None => Role::P,
    }
}

/// The pivot rule: the answer of the phase machine to one call.
///
/// A Local call is outside the rule. An `Open` unit allows every role. A
/// `Committed` unit allows R only. A `Breached` unit asks for every shared
/// role. A person's approval of the Ask opens the next unit.
/// `formal/verus/src/agent_reversibility.rs` proves the function.
#[must_use]
pub const fn pivot_gate(phase: Phase, role: Role) -> Gate {
    match role {
        Role::Local => Gate::Allow,
        Role::C | Role::P => match phase {
            Phase::Open => Gate::Allow,
            Phase::Committed | Phase::Breached => Gate::Ask,
        },
        Role::R => match phase {
            Phase::Open | Phase::Committed => Gate::Allow,
            Phase::Breached => Gate::Ask,
        },
    }
}

/// Whether an approval of this call ends its unit: the boundary decision
/// (issue #3003).
///
/// A person's approval is a boundary only where [`pivot_gate`] asks: a C
/// or a P call in `Committed`, and each shared call in `Breached`. Any
/// approval counts, an `Edit` included. A Local call is outside the rule,
/// so its approval is never a boundary. With no approval no unit ends.
/// `formal/verus/src/agent_reversibility.rs` proves the function.
#[must_use]
pub const fn boundary(phase: Phase, role: Role, approved: bool) -> bool {
    approved && pivot_gate(phase, role).rank() == Gate::Ask.rank()
}

/// The phase after a step of this role takes effect in the unit.
///
/// A P or an R step commits an `Open` unit, because neither step can be
/// rolled back. A Local or a C step keeps the phase. No step lowers it.
/// `formal/verus/src/agent_reversibility.rs` proves the function.
#[must_use]
pub const fn advance(phase: Phase, role: Role) -> Phase {
    match role {
        Role::Local | Role::C => phase,
        Role::P | Role::R => match phase {
            Phase::Open | Phase::Committed => Phase::Committed,
            Phase::Breached => Phase::Breached,
        },
    }
}

/// The phase of the unit that a person's approval opens.
///
/// The approved call is the first step of the new unit. Its phase is
/// `Open` for C and `Committed` for P or R.
/// `formal/verus/src/agent_reversibility.rs` proves the function.
#[must_use]
pub const fn opened(role: Role) -> Phase {
    match role {
        Role::Local | Role::C => Phase::Open,
        Role::P | Role::R => Phase::Committed,
    }
}

/// The role that a call takes on its merged outcome, after any reconcile.
///
/// - [`Landed::Nothing`] changes nothing, so the answer is `None`.
/// - [`Landed::Effect`] takes `exec`, the role of the execution class. C
///   needs a `token` or a `verified` basis, or it reads as P.
/// - [`Landed::Unknown`] is P. A Local call keeps its role. A `verified`
///   C keeps its role too, because the harness captured its undo before
///   dispatch.
///
/// `bound` is the role that the gate read at decision time.
/// `formal/verus/src/agent_reversibility.rs` proves the function.
#[must_use]
pub const fn outcome_role(
    landed: Landed,
    bound: Role,
    exec: Role,
    token: bool,
    verified: bool,
) -> Option<Role> {
    match landed {
        Landed::Nothing => None,
        Landed::Effect => match exec {
            Role::C => {
                if token || verified {
                    Some(Role::C)
                } else {
                    Some(Role::P)
                }
            }
            Role::Local | Role::R | Role::P => Some(exec),
        },
        Landed::Unknown => match bound {
            Role::Local => Some(Role::Local),
            Role::C => {
                if verified {
                    Some(Role::C)
                } else {
                    Some(Role::P)
                }
            }
            Role::R | Role::P => Some(Role::P),
        },
    }
}

/// True when a call broke its bound: a violation of section 1.5 of
/// `docs/design/DESIGN-2972.md`.
///
/// A violation is one of these:
///
/// - the actual role is above the bound role;
/// - the actual class is above the bound class;
/// - the actual class is below `Irreversible` with no `undo`;
/// - the call ran without a needed approval: `unapproved`.
///
/// `actual` is the answer of [`outcome_role`]. V5 needs that role, because
/// a later P then breaks its bound in a committed unit. `undo` is true when
/// the call returned a token or its basis is `HarnessVerified`.
/// `formal/verus/src/agent_reversibility.rs` proves the function.
#[must_use]
pub const fn violated(
    bound: Role,
    actual: Role,
    bound_class: Reversibility,
    class: Reversibility,
    undo: bool,
    unapproved: bool,
) -> bool {
    role_rank(actual) > role_rank(bound)
        || class.rank() > bound_class.rank()
        || (class.rank() < 2 && !undo)
        || unapproved
}

/// The violation step of the phase: `Open` to `Committed`, and
/// `Committed` to `Breached`. `Breached` stays.
/// `formal/verus/src/agent_reversibility.rs` proves the function.
#[must_use]
pub const fn violate(phase: Phase) -> Phase {
    match phase {
        Phase::Open => Phase::Committed,
        Phase::Committed | Phase::Breached => Phase::Breached,
    }
}

/// The phase after the outcome of a call: the outcome step, then the
/// violation step.
///
/// `role` is the answer of [`outcome_role`]. `None` keeps the phase, but a
/// violation still raises it. No input lowers the phase.
/// `formal/verus/src/agent_reversibility.rs` proves the function.
#[must_use]
pub const fn settle(phase: Phase, role: Option<Role>, violation: bool) -> Phase {
    let moved = match role {
        Some(role) => advance(phase, role),
        None => phase,
    };
    if violation { violate(moved) } else { moved }
}

/// A count plus one, or the count itself when a violation did not occur.
///
/// The count saturates at `u32::MAX`. It serves the cumulative count and
/// the count of one demoted tool.
/// `formal/verus/src/agent_reversibility.rs` proves the function.
#[must_use]
pub const fn strike(count: u32, violation: bool) -> u32 {
    if violation && count < u32::MAX {
        count + 1
    } else {
        count
    }
}

/// The ledger after the outcome of a call in the current unit.
///
/// The phase moves by [`settle`], and a violation adds one to the count.
/// `formal/verus/src/agent_reversibility.rs` proves the function.
#[must_use]
pub const fn record(ledger: Ledger, role: Option<Role>, violation: bool) -> Ledger {
    Ledger {
        seq: ledger.seq,
        phase: settle(ledger.phase, role, violation),
        violations: strike(ledger.violations, violation),
    }
}

/// The ledger at a unit boundary.
///
/// An approval passes [`opened`]. A fresh op passes `Open`, and a follow-up
/// op passes the phase of its seed. The count is kept, and the sequence
/// number saturates.
/// `formal/verus/src/agent_reversibility.rs` proves the function.
#[must_use]
pub const fn open_unit(ledger: Ledger, phase: Phase) -> Ledger {
    Ledger {
        seq: strike(ledger.seq, true),
        phase,
        violations: ledger.violations,
    }
}

/// The phase that a follow-up seed records at an op end (V8, issue #3004).
///
/// An op end freezes the registry of the unit. So a shared step of the op
/// can no longer be undone, and the seed is at least `Committed` after one.
/// `Breached` stays `Breached`. With no shared step the phase stays.
/// `formal/verus/src/agent_reversibility.rs` proves the function.
#[must_use]
pub const fn frozen(phase: Phase, shared_steps: u32) -> Phase {
    match phase {
        Phase::Open if shared_steps > 0 => Phase::Committed,
        Phase::Open | Phase::Committed | Phase::Breached => phase,
    }
}

/// The phase that a follow-up op starts with (V8, issue #3004).
///
/// `seed` is the phase of the seed, as the op reads it. A missing or
/// dropped seed gives `Committed`, because an old worker can drop the seed
/// after a pivot. A seed that the op cannot read is `Breached` already.
/// `formal/verus/src/agent_reversibility.rs` proves the function.
#[must_use]
pub const fn resumed(seed: Option<Phase>) -> Phase {
    match seed {
        Some(phase) => phase,
        None => Phase::Committed,
    }
}

/// The receiver rule of a run with a read-only mandate (V9, issues #2994
/// and #3007).
///
/// `read_only_mandate` is the `read_only` flag of the mandate of the task.
/// `scope` is the recorded scope before the `ReadOnly` fold, and `role` is
/// the role of the recorded class. The rule refuses each `Internal` call
/// that is not Local. Today a read-only run refuses `Write` and `External`
/// calls already, so the rule covers the scope that it leaves open.
/// `formal/verus/src/agent_reversibility.rs` proves the function.
#[must_use]
pub const fn receiver_refuses(read_only_mandate: bool, scope: ToolEffect, role: Role) -> bool {
    read_only_mandate && scope_rank(scope) == 1 && role_rank(role) > 0
}

/// The speculative rule of a draw or a probe (V10, issue #3008).
///
/// `speculative` is true for a run with a draw or a probe. Such a run may
/// dispatch a call only when the harness discards its change. So the call
/// needs a `HarnessVerified` basis, the class `Clean` and a scope at or
/// below `Internal`. That covers a trusted read and a `Clean` call of the
/// harness, such as a confined sandbox.
///
/// - An app tool records `Declared`, so the rule refuses it. An app read
///   is no trusted source, and an app workspace tool that declares `Clean`
///   is not confined.
/// - A `ReadOnly` scope above `Clean` is a contradiction, which the gate
///   reads as `Internal`. The rule refuses it.
/// - `verified` is the basis of the recorded class, as in [`role`].
///
/// `formal/verus/src/agent_reversibility.rs` proves the function.
#[must_use]
pub const fn speculative_refuses(
    speculative: bool,
    scope: ToolEffect,
    class: Reversibility,
    verified: bool,
) -> bool {
    speculative && !(verified && scope_rank(scope) <= 1 && class.rank() == 0)
}

/// The fan-out bound of a round under `mode` (issue #3006).
///
/// `bound` is the `parallel_children` bound of the task. Under `Enforce`
/// the bound is at most 1. The fan-out plan then gives each delegation
/// its own step, so it runs inline on the shared run tree. Each child call
/// is then a step of the parent unit, and the pivot rule gates it. A
/// recorded `Unknown` mode fails closed the same way. `Off` and `Shadow`
/// keep the bound of the task, so a run with no opt-in plans each round
/// as before.
///
/// `formal/verus/src/agent_reversibility.rs` proves that the bound is at
/// most 1 under `Enforce` and `Unknown`. Edit its copy with this body.
#[must_use]
pub const fn fan_out_bound(mode: RevMode, bound: u32) -> u32 {
    match mode {
        RevMode::Off | RevMode::Shadow => bound,
        RevMode::Enforce | RevMode::Unknown => {
            if bound < 1 {
                bound
            } else {
                1
            }
        }
    }
}

/// Whether a call may run on this claim of its activity (V11, issue
/// #3013).
///
/// `earlier_starts` counts the earlier claims of the activity whose handler
/// may have started. The first start always runs. A re-run runs only when
/// a repeat is safe: the tool is confined, it is a trusted read, or it is
/// idempotent. Otherwise the earlier start may have acted, and the call
/// ends as an unknown outcome with the cause `Rerun`.
///
/// An authorization re-run is a new activity, so its `earlier_starts` is 0
/// and it runs (V13).
/// `formal/verus/src/agent_reversibility.rs` proves the function.
#[must_use]
pub const fn may_execute(
    earlier_starts: u32,
    confined: bool,
    read_only_trusted: bool,
    idempotent: bool,
) -> bool {
    earlier_starts == 0 || confined || read_only_trusted || idempotent
}

/// The path of a call that a check of the harness refused before it ran
/// (V11 and V12).
///
/// A refusal on a first start is basis 1: the call did not act. A
/// re-dispatch is different. Its earlier start may have acted, for example
/// on a worker with another build. So a refusal after an earlier start is
/// [`CallPath::Rerun`], unless the harness holds each change of the tool:
/// it is `confined` or a trusted read. `earlier_starts` is 0 when the guard
/// is off.
/// `formal/verus/src/agent_reversibility.rs` proves the function.
#[must_use]
pub const fn refused_path(
    earlier_starts: u32,
    confined: bool,
    read_only_trusted: bool,
) -> CallPath {
    if earlier_starts == 0 || confined || read_only_trusted {
        CallPath::Refused
    } else {
        CallPath::Rerun
    }
}

/// How one tool call ended, as the tool-call activity or the workflow saw
/// it (issue #3013).
///
/// [`classify_outcome`] reads the outcome kind from it. Section 5.4 of
/// `docs/design/DESIGN-2972-2-unknown-outcome.md` names the bases.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum CallPath {
    /// A check of the harness or the workflow refused the call before
    /// dispatch. The check is the mandate, an unknown tool, a probe, the
    /// read-only rule, the effect set, the labels, the skill or a gate.
    Refused,
    /// The harness refused an authorization that the tool asked for. The
    /// tool asks before it acts, by contract.
    AuthorizationRefused,
    /// The tool returned a result, and the harness kept it.
    Succeeded,
    /// The tool returned a result, but the harness then discarded its
    /// workspace change: the read-only refusal after execute, or the save
    /// cap. This is the post-execute discard. A failed save of a tool that
    /// is not confined ends here too (P2, issue #3019).
    Discarded,
    /// The tool asked for an authorization.
    Authorization,
    /// The tool returned `ErrorKind::Refused`.
    ToolRefused,
    /// The tool returned another error.
    ToolError,
    /// The in-activity deadline ended the call.
    Timeout,
    /// The re-run guard did not run the call, because [`may_execute`] was
    /// false.
    Rerun,
    /// An interrupt cancelled the call while it ran.
    Interrupted,
}

/// The outcome kind of a call from its path (V12, issue #3013).
///
/// Only these bases give `NoEffect`. The fifth basis, a reconcile result
/// of `NotLanded`, comes from [`merge`].
///
/// 1. A refusal before dispatch, or a refused authorization.
/// 2. Any failure of a `confined` tool, because only a recorded result
///    moves the head.
/// 3. Any failure of a trusted `ReadOnly` tool: `read_only_trusted`.
/// 4. `ErrorKind::Refused` when `refusal_trusted` holds: a compiled-in
///    tool. An imported tool passes false.
///
/// A failure is each path except a refusal, a success and an
/// authorization. Any other failure is `Unknown`. The authorization arm is
/// `AwaitingAuthorization`, never `Unknown`. The post-execute discard is
/// `Effect` for a tool that the harness does not hold, because the tool
/// returned a result.
/// `formal/verus/src/agent_reversibility.rs` proves the function.
#[must_use]
pub const fn classify_outcome(
    path: CallPath,
    confined: bool,
    read_only_trusted: bool,
    refusal_trusted: bool,
) -> OutcomeKind {
    let held = confined || read_only_trusted;
    match path {
        CallPath::Refused | CallPath::AuthorizationRefused => OutcomeKind::NoEffect,
        CallPath::Succeeded => OutcomeKind::Effect,
        CallPath::Authorization => OutcomeKind::AwaitingAuthorization,
        CallPath::Discarded => {
            if held {
                OutcomeKind::NoEffect
            } else {
                OutcomeKind::Effect
            }
        }
        CallPath::ToolRefused => {
            if held || refusal_trusted {
                OutcomeKind::NoEffect
            } else {
                OutcomeKind::Unknown
            }
        }
        CallPath::ToolError | CallPath::Timeout | CallPath::Rerun | CallPath::Interrupted => {
            if held {
                OutcomeKind::NoEffect
            } else {
                OutcomeKind::Unknown
            }
        }
    }
}

/// The result of a reconcile, as the kernel reads it (issue #3013).
///
/// The tool returns a richer value. The activity maps it to one of these
/// three, so the opaque undo token never reaches the kernel. The workflow
/// reads a missing result, an activity error or a timeout as
/// [`Verdict::Unknowable`].
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum Verdict {
    /// A lookup found the effect.
    Landed,
    /// A strongly consistent lookup by key found nothing, and the
    /// reconcile applied a fence. The forward call cannot land later.
    NotLanded,
    /// The reconcile cannot tell.
    Unknowable,
}

/// The kind of an outcome after its reconcile (V15, issue #3013).
///
/// Only an `Unknown` kind changes. `Landed` gives `Effect`, `NotLanded`
/// gives `NoEffect`, and `Unknowable` keeps `Unknown`. Every other kind
/// stays, because no reconcile runs for it.
/// `formal/verus/src/agent_reversibility.rs` proves the function.
#[must_use]
pub const fn merge(kind: OutcomeKind, verdict: Verdict) -> OutcomeKind {
    match kind {
        OutcomeKind::Unknown => match verdict {
            Verdict::Landed => OutcomeKind::Effect,
            Verdict::NotLanded => OutcomeKind::NoEffect,
            Verdict::Unknowable => OutcomeKind::Unknown,
        },
        OutcomeKind::NoEffect
        | OutcomeKind::Effect
        | OutcomeKind::AwaitingAuthorization
        | OutcomeKind::Other => kind,
    }
}

/// The pending gate of a call (V14, issue #3013).
///
/// `decision` is the answer of the other rules. `pending` is true when the
/// tool of the call [`gates`]. `probe` is true in a probe run.
///
/// - With nothing pending, the decision stays.
/// - A probe cannot wait for a person, so a pending tool refuses at once.
/// - Elsewhere Deny stays Deny. Allow and Ask become Ask, so the call
///   parks like any Ask.
///
/// The answer equals the stricter of `decision` and `gate(Allow, pending,
/// probe)`, so the pending term of [`final_gate`] gives the same answer.
/// `formal/verus/src/agent_reversibility.rs` proves the function.
#[must_use]
pub const fn gate(decision: Gate, pending: bool, probe: bool) -> Gate {
    if pending {
        if probe {
            Gate::Deny
        } else {
            stricter(decision, Gate::Ask)
        }
    } else {
        decision
    }
}

/// The most stored entries of one tool. A further unknown outcome sets the
/// sticky overflow flag of [`PendingTool`] instead.
pub const MAX_PENDING: usize = 4;

/// The pending state of one tool: its unresolved outcomes (issue #3013).
///
/// `E` is the entry of one call. It holds the signal that answers the call.
/// [`fold_pending`] moves the state, and [`gates`] tells whether the next
/// call of the tool asks. Section 5.5 of
/// `docs/design/DESIGN-2972-2-unknown-outcome.md` holds the rules.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PendingTool<E> {
    /// The unresolved calls, oldest first. At most [`MAX_PENDING`].
    pub entries: Vec<E>,
    /// True after an unknown outcome found no free entry. Only a
    /// `ClearAll` clears it, so the gate stays after each stored entry is
    /// answered.
    pub overflowed: bool,
    /// The entry of the first call that overflowed. The workflow drains its
    /// signal, so an operator can send a `ClearAll` there.
    pub overflow_signal: Option<E>,
    /// True after an answer that applied no fence. The next call of the
    /// tool then asks once, and an approval clears it.
    pub ask_once: bool,
}

impl<E> Default for PendingTool<E> {
    fn default() -> Self {
        Self {
            entries: Vec::new(),
            overflowed: false,
            overflow_signal: None,
            ask_once: false,
        }
    }
}

/// One step of the pending fold of a tool (issue #3013).
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum PendingEvent<E> {
    /// The merged outcome of a call of the tool under the effective mode.
    Outcome {
        /// The kind of the outcome after any reconcile.
        kind: OutcomeKind,
        /// The effective mode of the run.
        mode: RevMode,
        /// The entry of the call.
        entry: E,
    },
    /// A reconcile result for the entry at `at`.
    Reconciled {
        /// The place of the entry in [`PendingTool::entries`].
        at: usize,
        /// The result.
        verdict: Verdict,
    },
    /// A readable answer of a person for the entry at `at`.
    Answered {
        /// The place of the entry in [`PendingTool::entries`].
        at: usize,
        /// True for `Landed`, false for `NotLanded`.
        landed: bool,
    },
    /// An answer that the workflow cannot read.
    Unreadable,
    /// An operator `ClearAll` for the tool.
    ClearAll,
    /// A person approved one call of the tool.
    Approved,
}

/// True when the unknown outcome of a call adds a pending entry: the kind
/// is `Unknown` and the effective mode is `Enforce` (V16).
/// `formal/verus/src/agent_reversibility.rs` proves the function.
#[must_use]
pub const fn pends(kind: OutcomeKind, mode: RevMode) -> bool {
    matches!((kind, mode), (OutcomeKind::Unknown, RevMode::Enforce))
}

/// True when the next call of the tool needs a person (V14, V16).
///
/// That is so when an entry remains, the overflow flag is set, or an answer
/// asks once. `formal/verus/src/agent_reversibility.rs` proves the function.
#[must_use]
pub const fn gates<E>(tool: &PendingTool<E>) -> bool {
    !tool.entries.is_empty() || tool.overflowed || tool.ask_once
}

/// The pending state after one event (V16, issue #3013).
///
/// - An outcome adds an entry only when [`pends`] holds. With
///   [`MAX_PENDING`] entries it sets the overflow flag instead, and keeps
///   the entry of the first overflow.
/// - A reconcile result of `Landed` or `NotLanded` removes its entry. A
///   fenced readback needs no person, so it sets no `ask_once`.
/// - A person's answer removes its entry. A `NotLanded` answer sets
///   `ask_once`, because a person applies no fence.
/// - `ClearAll` removes each entry and the overflow flag, and sets
///   `ask_once` for the same reason.
/// - An approval releases one call: it clears `ask_once` only.
/// - An unreadable answer, an `Unknowable` result and an answer for no
///   entry change nothing.
///
/// `formal/verus/src/agent_reversibility.rs` proves the function.
#[must_use]
pub fn fold_pending<E>(mut tool: PendingTool<E>, event: PendingEvent<E>) -> PendingTool<E> {
    match event {
        PendingEvent::Outcome { kind, mode, entry } => {
            if pends(kind, mode) {
                if tool.entries.len() < MAX_PENDING {
                    tool.entries.push(entry);
                } else if !tool.overflowed {
                    tool.overflowed = true;
                    tool.overflow_signal = Some(entry);
                }
            }
        }
        PendingEvent::Reconciled { at, verdict } => match verdict {
            Verdict::Landed | Verdict::NotLanded => {
                if at < tool.entries.len() {
                    tool.entries.remove(at);
                }
            }
            Verdict::Unknowable => {}
        },
        PendingEvent::Answered { at, landed } => {
            if at < tool.entries.len() {
                tool.entries.remove(at);
                if !landed {
                    tool.ask_once = true;
                }
            }
        }
        PendingEvent::ClearAll => {
            tool.entries.clear();
            tool.overflowed = false;
            tool.overflow_signal = None;
            tool.ask_once = true;
        }
        PendingEvent::Approved => {
            tool.ask_once = false;
        }
        PendingEvent::Unreadable => {}
    }
    tool
}

/// The purpose of an effect key (issue #3035).
///
/// The purpose is one byte of the key preimage. So a forward key never
/// equals the undo key or the fence key of any call (V17).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum KeyPurpose {
    /// The key of the forward call.
    Forward,
    /// The key of the compensation of a call.
    Undo,
    /// The key of a fencing write for a call.
    Fence,
}

/// The preimage byte of `purpose`. `formal/verus/src/agent_reversibility.rs`
/// proves the function.
#[must_use]
pub const fn purpose_byte(purpose: KeyPurpose) -> u8 {
    match purpose {
        KeyPurpose::Forward => 0,
        KeyPurpose::Undo => 1,
        KeyPurpose::Fence => 2,
    }
}

/// Append `value` as eight big-endian bytes.
/// `formal/verus/src/agent_reversibility.rs` proves the function.
#[allow(clippy::cast_possible_truncation)]
fn push_u64(out: &mut Vec<u8>, value: u64) {
    out.push((value >> 56) as u8);
    out.push((value >> 48) as u8);
    out.push((value >> 40) as u8);
    out.push((value >> 32) as u8);
    out.push((value >> 24) as u8);
    out.push((value >> 16) as u8);
    out.push((value >> 8) as u8);
    out.push(value as u8);
}

/// Append `value` as four big-endian bytes.
/// `formal/verus/src/agent_reversibility.rs` proves the function.
#[allow(clippy::cast_possible_truncation)]
fn push_u32(out: &mut Vec<u8>, value: u32) {
    out.push((value >> 24) as u8);
    out.push((value >> 16) as u8);
    out.push((value >> 8) as u8);
    out.push(value as u8);
}

/// Append each byte of `bytes`, in order.
///
/// The loop is plain, so the Verus copy can state each step.
/// `formal/verus/src/agent_reversibility.rs` proves the function.
fn push_bytes(out: &mut Vec<u8>, bytes: &[u8]) {
    let mut i = 0;
    while i < bytes.len() {
        out.push(bytes[i]);
        i += 1;
    }
}

/// The preimage of the effect key of one call (V17, issue #3035).
///
/// The bytes are `"AH"`, the version 1 and the [`purpose_byte`]. Then come
/// the length of `run_id` as a big-endian `u64`, `run_id`, `step` as a
/// big-endian `u32`, the length of `call_id` as a `u64` and `call_id`.
///
/// Each variable part carries its length, so the preimage is injective over
/// `(purpose, run_id, step, call_id)`. A key joined with `:` is not,
/// because a child run id holds a colon. The hash of
/// [`effect_key`](crate::reversibility::effect_key) adds collision
/// resistance only. `formal/verus/src/agent_reversibility.rs` proves the
/// function.
///
/// Each byte goes in with its own `push`, because the Verus copy states the
/// sequence after each step. So the body keeps `Vec::new` and the pushes.
#[must_use]
#[allow(clippy::vec_init_then_push)]
pub fn key_preimage(purpose: KeyPurpose, run_id: &[u8], step: u32, call_id: &[u8]) -> Vec<u8> {
    let mut out = Vec::new();
    out.push(0x41);
    out.push(0x48);
    out.push(1);
    out.push(purpose_byte(purpose));
    push_u64(&mut out, run_id.len() as u64);
    push_bytes(&mut out, run_id);
    push_u32(&mut out, step);
    push_u64(&mut out, call_id.len() as u64);
    push_bytes(&mut out, call_id);
    out
}

/// A compensation status as the kernel reads it (V20, issue #3038).
///
/// [`CompensationStatus`](crate::reversibility::CompensationStatus) maps to
/// it. A refusal splits in two by its fixed code. `RefusedOpen` is a source
/// that no reader could read, so the inverse never ran. `Unknown` is the
/// catch-all of the wire.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum Compensation {
    /// The before-image is back.
    Restored,
    /// The target was already at the before-image.
    AlreadyRestored,
    /// The forward never landed, and a fencing write keeps it out.
    Fenced,
    /// The forward did not land.
    NotLanded,
    /// The undo window closed, or the source is gone.
    Expired,
    /// Another writer changed the target.
    Conflict,
    /// The source run was erased.
    Erased,
    /// The tool asked for an authorization before it acted.
    NeedsAuthorization,
    /// The harness or the tool refused the compensation for good.
    Refused,
    /// The harness could not read the source. The inverse did not run.
    RefusedOpen,
    /// The tool cannot compensate the token.
    Unsupported,
    /// The inverse may have landed.
    InDoubt,
    /// A status of a newer binary.
    Unknown,
}

/// The state of one undo token in the compensation fold (V20, issue
/// #3038).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum TokenState {
    /// No recorded status settles the token. A compensate may run.
    Open,
    /// A recorded status settles the token. No compensate runs again.
    Settled,
}

/// Whether a recorded `status` settles its token (V20, issue #3038).
///
/// Each status settles, except two. A source that no reader could read
/// leaves the token open, because the inverse did not run. An authorization
/// ask leaves it open too, because a tool asks before it acts, by contract.
/// So `InDoubt` and an unknown status settle: the inverse may have landed.
/// `formal/verus/src/agent_reversibility.rs` proves the function.
#[must_use]
pub const fn settles(status: Compensation) -> bool {
    match status {
        Compensation::NeedsAuthorization | Compensation::RefusedOpen => false,
        Compensation::Restored
        | Compensation::AlreadyRestored
        | Compensation::Fenced
        | Compensation::NotLanded
        | Compensation::Expired
        | Compensation::Conflict
        | Compensation::Erased
        | Compensation::Refused
        | Compensation::Unsupported
        | Compensation::InDoubt
        | Compensation::Unknown => true,
    }
}

/// The state of a token after one more recorded `status` (V20, issue
/// #3038).
///
/// The fold never goes back. A settled token stays settled, whatever status
/// follows. So a fold over the statuses of every earlier run gives the same
/// answer as a fold that a continue-as-new input carries. A run that lost
/// a recorded status, for example by a reset, cannot reopen a token that
/// another run settled.
/// `formal/verus/src/agent_reversibility.rs` proves the function.
#[must_use]
pub const fn fold_token(state: TokenState, status: Compensation) -> TokenState {
    match state {
        TokenState::Settled => TokenState::Settled,
        TokenState::Open => {
            if settles(status) {
                TokenState::Settled
            } else {
                TokenState::Open
            }
        }
    }
}

/// Whether a compensate of a token may run on this claim (V20, issue
/// #3038).
///
/// A settled token never runs again. An open token runs on the first start
/// of its activity. A re-run runs only for an inverse that is idempotent
/// under the undo key. The inverse writes outside the harness, so it is
/// never confined and never a trusted read.
/// `formal/verus/src/agent_reversibility.rs` proves the function.
#[must_use]
pub const fn may_compensate(
    state: TokenState,
    earlier_starts: u32,
    inverse_idempotent: bool,
) -> bool {
    match state {
        TokenState::Open => may_execute(earlier_starts, false, false, inverse_idempotent),
        TokenState::Settled => false,
    }
}

/// The unfinished attempts of a token after one more recorded attempt
/// (V20, issue #2975).
///
/// An attempt is one scheduled compensate of an earlier run. `finished`
/// says that the history holds a result for it: a completion, a failure or
/// a timeout. An attempt with no result may have run its inverse, so it
/// counts. The count never goes down.
/// `formal/verus/src/agent_reversibility.rs` proves the function.
#[must_use]
pub const fn count_attempt(unfinished: u32, finished: bool) -> u32 {
    if finished {
        unfinished
    } else {
        unfinished.saturating_add(1)
    }
}

/// What a compensate does after its inverse failed or timed out (issue
/// #3038).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum AfterFailure {
    /// The activity fails with a retryable error, and its retry policy runs
    /// the inverse again.
    Retry,
    /// The inverse may have landed. The status is `InDoubt`, and no retry
    /// runs.
    InDoubt,
}

/// What a compensate does after its inverse failed (V20, issue #3038).
///
/// Only a transient failure of an idempotent inverse retries. Any other
/// failure may come after the inverse landed, so it gives `InDoubt`.
/// `formal/verus/src/agent_reversibility.rs` proves the function.
#[must_use]
pub const fn after_failure(retryable: bool, inverse_idempotent: bool) -> AfterFailure {
    if retryable && inverse_idempotent {
        AfterFailure::Retry
    } else {
        AfterFailure::InDoubt
    }
}

/// Whether a recorded `status` is a success of a compensation pass (V22,
/// issue #3041).
///
/// A success leaves the effect of its call gone or fenced out: `Restored`,
/// `AlreadyRestored`, `Fenced` and `NotLanded`. Each other status is not a
/// success, `InDoubt` and an unknown status included. The newest-first
/// pass stops at such a status, so no older step compensates after it.
/// `formal/verus/src/agent_reversibility.rs` proves the function.
#[must_use]
pub const fn compensated(status: Compensation) -> bool {
    match status {
        Compensation::Restored
        | Compensation::AlreadyRestored
        | Compensation::Fenced
        | Compensation::NotLanded => true,
        Compensation::Expired
        | Compensation::Conflict
        | Compensation::Erased
        | Compensation::NeedsAuthorization
        | Compensation::Refused
        | Compensation::RefusedOpen
        | Compensation::Unsupported
        | Compensation::InDoubt
        | Compensation::Unknown => false,
    }
}

/// The state of one newest-first compensation pass (V22, issue #3041).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum Pass {
    /// Each status so far is a success. The next older step compensates.
    Running,
    /// A status that is not a success stopped the pass. No older step
    /// compensates.
    Stopped,
}

/// The state of a pass after the status of one more step (V22, issue
/// #3041).
///
/// The pass reads the steps of its suffix newest first. It stops at the
/// first status that is not a success, and it never runs again after that.
/// `formal/verus/src/agent_reversibility.rs` proves the function.
#[must_use]
pub const fn pass_step(pass: Pass, status: Compensation) -> Pass {
    match pass {
        Pass::Stopped => Pass::Stopped,
        Pass::Running => {
            if compensated(status) {
                Pass::Running
            } else {
                Pass::Stopped
            }
        }
    }
}

/// Whether a pass in state `pass` compensates its next older step (V22,
/// issue #3041).
/// `formal/verus/src/agent_reversibility.rs` proves the function.
#[must_use]
pub const fn pass_runs(pass: Pass) -> bool {
    match pass {
        Pass::Running => true,
        Pass::Stopped => false,
    }
}

/// Whether a backward undo back to a step of unit `step_unit` is admitted
/// in the current unit `unit` at `phase` (V22, issue #3041).
///
/// Only an open unit takes a backward undo, and only for its own steps. A
/// pivot commits the unit, and a later unit has a higher number. So no
/// backward compensation follows a pivot. The workflow then refuses the
/// undo with `unit_committed`.
/// `formal/verus/src/agent_reversibility.rs` proves the function.
#[must_use]
pub const fn undo_allowed(step_unit: u32, unit: u32, phase: Phase) -> bool {
    step_unit == unit
        && match phase {
            Phase::Open => true,
            Phase::Committed | Phase::Breached => false,
        }
}

#[allow(
    clippy::fn_params_excessive_bools,
    reason = "the Verus mirror takes the four facts as plain bools"
)]
/// Whether a post-terminal undo may act on the tree of a root (V21, issue
/// #3048).
///
/// `terminal` says that the stored state of the root is terminal.
/// `continued` and `migrated` name the two terminal states that a later run
/// continues: `CONTINUED_AS_NEW`, and a rebalance seal. `durable` says that
/// the root is a durable agent. A durable agent takes its undo through its
/// live `tool_undo` signal only. So only a root that ended for good, and
/// that no live run continues, admits a post-terminal undo (R27).
/// `formal/verus/src/agent_reversibility.rs` proves the function.
#[must_use]
pub const fn root_undoable(terminal: bool, continued: bool, migrated: bool, durable: bool) -> bool {
    terminal && !continued && !migrated && !durable
}

/// Whether a post-terminal undo admits one token (V21, issue #3048).
///
/// `unit_open` says that the unit of the call stayed open to the end of its
/// run. `state` is the fold of every recorded status of the token, over
/// each earlier run of the tree. `valid_until_ms` is the bound of the
/// token, and `now_ms` is the clock of the admission activity. A token with
/// no bound, or a past one, is not admitted, and neither is a settled one.
///
/// `unfinished` counts the attempts of the earlier runs with no recorded
/// result (issue #2975). Such an attempt may have run the inverse, so it
/// counts as an earlier start of [`may_compensate`]. Then only an inverse
/// that is idempotent under the undo key is admitted (V20).
/// `formal/verus/src/agent_reversibility.rs` proves the function.
#[must_use]
pub const fn token_undoable(
    unit_open: bool,
    state: TokenState,
    unfinished: u32,
    inverse_idempotent: bool,
    valid_until_ms: Option<i64>,
    now_ms: i64,
) -> bool {
    unit_open
        && may_compensate(state, unfinished, inverse_idempotent)
        && match valid_until_ms {
            Some(until) => until > now_ms,
            None => false,
        }
}

/// Whether `fence` is a remote fence (O16, issue #3039).
///
/// Only `VersionCas` and `KeyedCreate` fence a target outside the harness.
/// Each makes the target enforce a predicate P on the forward atomically,
/// and each compensation branch leaves P false for good. `HarnessHistory`
/// fences only the workspace, where a recorded result moves the head. These
/// are no fence: a key dedupe with no pre-emption, a content-hash `ETag`, a
/// delete by id, a harness-side tombstone and any MCP server claim. None of
/// them is a [`Fence`] kind, so a tool cannot name one.
/// `formal/verus/src/agent_reversibility.rs` proves the function.
#[must_use]
pub const fn remote_fence(fence: Fence) -> bool {
    match fence {
        Fence::VersionCas | Fence::KeyedCreate => true,
        Fence::None | Fence::HarnessHistory | Fence::Unknown => false,
    }
}

/// The class of a target outside the workspace under `fence` (V18, issue
/// #3039).
///
/// Such a target is `Clean` only with a remote fence. Otherwise its class
/// is `Residue` at most, because a late forward can land after the
/// compensation. The function never raises a class.
/// `formal/verus/src/agent_reversibility.rs` proves the function.
#[must_use]
pub const fn fenced_class(class: Reversibility, fence: Fence) -> Reversibility {
    match class {
        Reversibility::Clean => {
            if remote_fence(fence) {
                Reversibility::Clean
            } else {
                Reversibility::Residue
            }
        }
        Reversibility::Residue => Reversibility::Residue,
        Reversibility::Irreversible => Reversibility::Irreversible,
        Reversibility::Unknown => Reversibility::Unknown,
    }
}

/// The branch of a fenced compensation (O16, issue #3039).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum FenceStep {
    /// The target is at the post-call version. The tool restores the
    /// before-image, or deletes what the call made, guarded by that version.
    Undo,
    /// The target is at the pre-call state, so the forward has not landed.
    /// The tool makes a fencing write guarded by that state: a no-op write
    /// for `VersionCas`, a tombstone for `KeyedCreate`.
    Bump,
    /// Another writer changed the target. The tool writes nothing.
    Conflict,
}

/// The guard of the write of a [`FenceStep`] (issue #3039).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum FenceGuard {
    /// The write lands only while the target is at the post-call version.
    Post,
    /// The write lands only while the target is at the pre-call state: at
    /// `v0` for `VersionCas`, or absent at the key name for `KeyedCreate`.
    Before,
}

/// The branch of a fenced compensation, from what the target holds now
/// (V18, issue #3039).
///
/// `at_post` tells whether the target is at the post-call version, and
/// `at_before` whether it is at the pre-call state. The target compares a
/// write counter that only goes up, so the post-call version differs from
/// the pre-call state. A target where both hold breaks that rule, so it
/// gives `Conflict`, as does a target where neither holds.
/// `formal/verus/src/agent_reversibility.rs` proves the function.
#[must_use]
pub const fn fence_step(at_post: bool, at_before: bool) -> FenceStep {
    if at_post && !at_before {
        FenceStep::Undo
    } else if at_before && !at_post {
        FenceStep::Bump
    } else {
        FenceStep::Conflict
    }
}

/// The guard of the write of `step` (V18, issue #3039).
///
/// The restore or delete is guarded by the post-call version, and the
/// fencing write by the pre-call state. A conflict writes nothing. So no
/// branch ever overwrites a concurrent write (R25).
/// `formal/verus/src/agent_reversibility.rs` proves the function.
#[must_use]
pub const fn fence_guard(step: FenceStep) -> Option<FenceGuard> {
    match step {
        FenceStep::Undo => Some(FenceGuard::Post),
        FenceStep::Bump => Some(FenceGuard::Before),
        FenceStep::Conflict => None,
    }
}

/// The status of `step` once its guarded write `landed` or not (issue
/// #3039).
///
/// A landed undo is `Restored`, and a landed fencing write is `Fenced`. A
/// guard that failed means that another writer moved the target between the
/// read and the write. Nothing was written, so the status is `Conflict`.
/// `formal/verus/src/agent_reversibility.rs` proves the function.
#[must_use]
pub const fn fence_status(step: FenceStep, landed: bool) -> Compensation {
    match step {
        FenceStep::Undo => {
            if landed {
                Compensation::Restored
            } else {
                Compensation::Conflict
            }
        }
        FenceStep::Bump => {
            if landed {
                Compensation::Fenced
            } else {
                Compensation::Conflict
            }
        }
        FenceStep::Conflict => Compensation::Conflict,
    }
}

/// How a tool finds a call by its effect key, as the kernel reads it (V19,
/// issue #3042).
///
/// `KeyPlacement` maps to it. A client-assigned name, a remote lookup by key
/// and strongly consistent metadata are [`Lookup::Strong`]. Eventually
/// consistent metadata is [`Lookup::Eventual`]. No placement, and a
/// placement of a newer binary, are [`Lookup::None`].
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum Lookup {
    /// The tool declares no placement of the key.
    None,
    /// A lookup by key can miss a write that landed.
    Eventual,
    /// A lookup by key sees each write that landed.
    Strong,
}

/// The proof of presence that a reconcile reports, as the kernel reads it
/// (V19, issue #3042).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum Provenance {
    /// The reconcile names no proof by key.
    None,
    /// The object is at a name that holds the forward key.
    KeyName,
    /// The atomic write that gave the post-call version stamped the key.
    KeyStamp,
}

/// Whether `lookup` sees each write that landed (V19, issue #3042).
/// `formal/verus/src/agent_reversibility.rs` proves the function.
#[must_use]
pub const fn strong_lookup(lookup: Lookup) -> bool {
    match lookup {
        Lookup::Strong => true,
        Lookup::None | Lookup::Eventual => false,
    }
}

/// Whether a reconcile proved presence by key (V19, issue #3042).
///
/// `name_keyed` tells whether the name of the object holds the forward key.
/// `stamp_at_post` tells whether the stamp holds the forward key at the
/// post-call version of the token. Similar content and an id from the
/// untrusted result prove nothing, so no other input counts.
/// `formal/verus/src/agent_reversibility.rs` proves the function.
#[must_use]
pub const fn key_proved(provenance: Provenance, name_keyed: bool, stamp_at_post: bool) -> bool {
    match provenance {
        Provenance::KeyName => name_keyed,
        Provenance::KeyStamp => stamp_at_post,
        Provenance::None => false,
    }
}

/// The verdict that the harness keeps for the reconcile of a compensable
/// call (V19, issue #3042).
///
/// `NotLanded` stays only with a strong lookup, and only when the reconcile
/// read the target at its pre-call state: `version == v0`, or the key name
/// absent. Each other `NotLanded` gives `Unknowable`, so an eventually
/// consistent placement never gives `NotLanded`. No input lifts a verdict
/// to `Landed`.
/// `formal/verus/src/agent_reversibility.rs` proves the function.
#[must_use]
pub const fn kept_verdict(lookup: Lookup, verdict: Verdict, at_v0: bool) -> Verdict {
    match verdict {
        Verdict::Landed => Verdict::Landed,
        Verdict::NotLanded => {
            if strong_lookup(lookup) && at_v0 {
                Verdict::NotLanded
            } else {
                Verdict::Unknowable
            }
        }
        Verdict::Unknowable => Verdict::Unknowable,
    }
}

/// The `IfPresent` rule: whether the token of a reconcile may compensate
/// (V19, issue #3042).
///
/// It holds only for a kept `Landed`, a strong lookup and a proof by key.
/// Any other reconcile keeps no token. The call then has no undo, so its
/// outcome role is P, and an unknown outcome stays pending for a person.
/// `formal/verus/src/agent_reversibility.rs` proves the function.
#[must_use]
pub const fn if_present(lookup: Lookup, verdict: Verdict, proved: bool) -> bool {
    strong_lookup(lookup)
        && proved
        && match verdict {
            Verdict::Landed => true,
            Verdict::NotLanded | Verdict::Unknowable => false,
        }
}

/// Whether a compensation `status` schedules a readback (issue #3042).
///
/// A `NotLanded` of a token with no remote fence proves nothing for good. A
/// late forward can still land, because a tool can spawn a detached task.
/// So the workflow reads the target again later. A fenced token gives
/// `Fenced`, so it needs no readback.
/// `formal/verus/src/agent_reversibility.rs` proves the function.
#[must_use]
pub const fn readback_due(status: Compensation, fenced: bool) -> bool {
    !fenced
        && match status {
            Compensation::NotLanded => true,
            Compensation::Restored
            | Compensation::AlreadyRestored
            | Compensation::Fenced
            | Compensation::Expired
            | Compensation::Conflict
            | Compensation::Erased
            | Compensation::NeedsAuthorization
            | Compensation::Refused
            | Compensation::RefusedOpen
            | Compensation::Unsupported
            | Compensation::InDoubt
            | Compensation::Unknown => false,
        }
}

/// The bound of a token that the harness keeps, in milliseconds (V24,
/// issues #3033 and #3047).
///
/// `tool` is the bound that the tool set, if any. `anchor` is the clock
/// of the activity that checks the token, and `window` is the undo window
/// of the worker. The bound is the lower of the tool bound and `anchor +
/// window`, so the clamp never raises a tool bound. A window of zero or
/// less keeps no token. A sum past the range saturates.
/// `formal/verus/src/agent_reversibility.rs` proves the function.
#[must_use]
pub const fn undo_valid_until(tool: Option<i64>, anchor: i64, window: i64) -> Option<i64> {
    if window <= 0 {
        return None;
    }
    let horizon = if anchor > i64::MAX - window {
        i64::MAX
    } else {
        anchor + window
    };
    match tool {
        Some(bound) if bound < horizon => Some(bound),
        Some(_) | None => Some(horizon),
    }
}

/// Whether a token keeps a `Remote` copy that expires at `expiry`, under its
/// bound `valid_until`, in milliseconds (V24, issue #3047).
///
/// A copy with no expiry, or one that outlives the token, is not kept. The
/// target would hold it past the time at which the token can use it.
/// `formal/verus/src/agent_reversibility.rs` proves the function.
#[must_use]
pub const fn remote_expiry_kept(expiry: Option<i64>, valid_until: i64) -> bool {
    match expiry {
        Some(at) => at <= valid_until,
        None => false,
    }
}

#[cfg(test)]
mod tests {
    use super::{
        Cell, Gate, Gated, KeyPurpose, Landed, Ledger, advance, boundary, cell_gate, clamp, emit,
        exceeds, fan_out_bound, final_gate, frozen, gated, gated_class, inside, join, key_preimage,
        leq, open_unit, opened, outcome_role, phase_rank, pivot_gate, receiver_refuses, record,
        resumed, role, role_of, role_rank, scope_rank, settle, speculative_refuses, stricter,
        strike, table, trusted_retriable, verified, violate, violated,
    };
    use crate::reversibility::{Basis, CallClass, Phase, RevMode, Reversibility, Role};
    use crate::tool::ToolEffect;

    /// Issue #3035 (K6). Two tuples that join to the same text with `:`
    /// give different preimages, so their keys differ.
    #[test]
    fn two_tuples_that_join_alike_give_different_preimages() {
        let naive = |run: &str, step: u32, call: &str| format!("{run}:{step}:{call}");
        assert_eq!(naive("r", 2, "3:c"), naive("r:2", 3, "c"));
        assert_ne!(
            key_preimage(KeyPurpose::Forward, b"r", 2, b"3:c"),
            key_preimage(KeyPurpose::Forward, b"r:2", 3, b"c")
        );
    }

    /// Issue #3006. `Enforce` caps the fan-out bound at 1, so each
    /// delegation runs inline on the shared tree. A recorded `Unknown` mode
    /// fails closed the same way. `Off` and `Shadow` keep the bound of the
    /// task, so a run with no opt-in plans the same round.
    #[test]
    fn the_fan_out_bound_is_one_under_enforce_and_the_task_bound_otherwise() {
        for bound in [0, 1, 2, 3, 8, u32::MAX] {
            assert_eq!(fan_out_bound(RevMode::Off, bound), bound);
            assert_eq!(fan_out_bound(RevMode::Shadow, bound), bound);
            assert_eq!(fan_out_bound(RevMode::Enforce, bound), bound.min(1));
            assert_eq!(fan_out_bound(RevMode::Unknown, bound), bound.min(1));
        }
    }

    /// V10 (issue #3008). A speculative run dispatches only a `HarnessVerified`
    /// `Clean` call at or below `Internal`. That covers a trusted read and a
    /// discarded `Clean` call. An app tool records `Declared`, so a draw
    /// refuses it, a workspace tool that declares `Clean` included. A run
    /// that is not speculative refuses nothing.
    #[test]
    fn a_speculative_run_admits_only_a_verified_clean_call() {
        for scope in ToolEffect::ALL {
            for class in [Reversibility::KNOWN.as_slice(), &[Reversibility::Unknown]].concat() {
                for verified in [false, true] {
                    assert!(!speculative_refuses(false, scope, class, verified));
                    let admitted = verified
                        && matches!(scope, ToolEffect::ReadOnly | ToolEffect::Internal)
                        && class == Reversibility::Clean;
                    assert_eq!(
                        speculative_refuses(true, scope, class, verified),
                        !admitted,
                        "{scope:?} {class:?} {verified}"
                    );
                    if admitted {
                        let local = role(scope, class, verified, false, false);
                        assert_eq!(local, Role::Local, "an admitted call is Local");
                    }
                }
            }
        }
        let workspace = declared_class_of(ToolEffect::Internal, Basis::Declared);
        assert!(speculative_refuses(
            true,
            workspace.scope,
            workspace.class,
            verified(&workspace.basis)
        ));
    }

    /// The recorded class of an app tool that declares `Clean` at `scope`.
    fn declared_class_of(scope: ToolEffect, basis: Basis) -> CallClass {
        let mut class = CallClass::new(scope, Reversibility::Clean, basis);
        class.class = clamp(class.class, verified(&class.basis));
        class
    }

    /// V9 (issue #3007). The receiver rule refuses exactly a shared
    /// `Internal` call of a run with a read-only mandate. A durable-peer
    /// Ask is P, so it commits an `Open` unit in every mode.
    #[test]
    fn the_receiver_rule_refuses_exactly_a_shared_internal_call_of_a_read_only_run() {
        let scopes = [
            ToolEffect::ReadOnly,
            ToolEffect::Internal,
            ToolEffect::Write,
            ToolEffect::External,
        ];
        for read_only in BOOLS {
            for scope in scopes {
                for role in [Role::Local, Role::C, Role::R, Role::P] {
                    let want = read_only && scope == ToolEffect::Internal && role != Role::Local;
                    assert_eq!(receiver_refuses(read_only, scope, role), want);
                }
            }
        }
        // An `Internal` call that is not confined and not verified is never
        // Local, so a read-only receiver refuses it.
        for class in CLASSES {
            for retriable in BOOLS {
                let role = role(ToolEffect::Internal, class, false, false, retriable);
                assert_ne!(role, Role::Local);
                assert!(receiver_refuses(true, ToolEffect::Internal, role));
            }
        }
        // The durable-peer Ask: `(Internal, Irreversible)`, declared.
        let ask = role(
            ToolEffect::Internal,
            Reversibility::Irreversible,
            false,
            false,
            false,
        );
        assert_eq!(ask, Role::P);
        assert_eq!(settle(Phase::Open, Some(ask), false), Phase::Committed);
    }

    const CLASSES: [Reversibility; 4] = [
        Reversibility::Clean,
        Reversibility::Residue,
        Reversibility::Irreversible,
        Reversibility::Unknown,
    ];

    const BOOLS: [bool; 2] = [false, true];

    /// The table of section 1.4 of the hub, as data. Rows are the known
    /// classes and columns are the scopes. `None` marks an n/a cell.
    const HUB_TABLE: [[Option<Gate>; 4]; 3] = [
        [
            Some(Gate::Allow),
            Some(Gate::Allow),
            Some(Gate::Allow),
            Some(Gate::Ask),
        ],
        [None, Some(Gate::Allow), Some(Gate::Ask), Some(Gate::Ask)],
        [None, Some(Gate::Ask), Some(Gate::Ask), Some(Gate::Ask)],
    ];

    /// One input of the whole gate: [`gated`] and then [`cell_gate`].
    #[allow(clippy::struct_excessive_bools)]
    #[derive(Debug, Clone, Copy)]
    struct Input {
        scope: ToolEffect,
        class: Reversibility,
        verified: bool,
        registered: bool,
        unwaived: bool,
        unattended: bool,
        denied: bool,
    }

    impl Input {
        fn gated(self) -> Gated {
            gated(self.scope, self.class, self.verified, self.registered)
        }

        fn gate(self) -> Gate {
            cell_gate(self.gated(), self.unwaived, self.unattended, self.denied)
        }

        /// True when each input of `self` is at or below its peer in
        /// `other`. A less trusted basis, an unknown tool, a missing waiver,
        /// an unattended task and an operator Deny each sit higher.
        fn below(self, other: Self) -> bool {
            self.scope <= other.scope
                && self.class.rank() <= other.class.rank()
                && (self.verified || !other.verified)
                && (self.registered || !other.registered)
                && (!self.unwaived || other.unwaived)
                && (!self.unattended || other.unattended)
                && (!self.denied || other.denied)
        }
    }

    /// Every input of the gate: 512 of them.
    fn every_input() -> Vec<Input> {
        let mut out = Vec::new();
        for scope in ToolEffect::ALL {
            for class in CLASSES {
                for verified in BOOLS {
                    for registered in BOOLS {
                        for unwaived in BOOLS {
                            for unattended in BOOLS {
                                for denied in BOOLS {
                                    out.push(Input {
                                        scope,
                                        class,
                                        verified,
                                        registered,
                                        unwaived,
                                        unattended,
                                        denied,
                                    });
                                }
                            }
                        }
                    }
                }
            }
        }
        out
    }

    /// Every cell of the product order, `Unknown` class included.
    fn every_cell() -> Vec<Cell> {
        ToolEffect::ALL
            .into_iter()
            .flat_map(|scope| CLASSES.map(|class| Cell { scope, class }))
            .collect()
    }

    fn column(scope: ToolEffect) -> usize {
        ToolEffect::ALL
            .iter()
            .position(|s| *s == scope)
            .expect("each scope is in ALL")
    }

    fn row(class: Reversibility) -> Option<usize> {
        Reversibility::KNOWN.iter().position(|c| *c == class)
    }

    /// The gate of one input, read from the hub rules as plain data.
    fn expected(input: Input) -> Gate {
        if input.denied {
            return Gate::Deny;
        }
        let Some(known) = row(input.class) else {
            return Gate::Ask;
        };
        if !input.registered {
            return Gate::Ask;
        }
        let row = if input.verified { known } else { 2 };
        let column = match column(input.scope) {
            0 if row > 0 => 1,
            other => other,
        };
        let cell = HUB_TABLE[row][column].expect("the fold leaves no n/a cell");
        let lowered = !input.unwaived || (!input.unattended && row < 2);
        if cell == Gate::Ask && lowered {
            Gate::Allow
        } else {
            cell
        }
    }

    #[test]
    fn gate_functions_over_their_full_input_space() {
        for (i, scope) in ToolEffect::ALL.into_iter().enumerate() {
            assert_eq!(usize::from(scope_rank(scope)), i, "{scope}");
        }
        for (i, gate) in Gate::ALL.into_iter().enumerate() {
            assert_eq!(usize::from(gate.rank()), i, "{gate:?}");
        }
        for class in CLASSES {
            assert_eq!(clamp(class, true), class);
            let raised = if class == Reversibility::Unknown {
                Reversibility::Unknown
            } else {
                Reversibility::Irreversible
            };
            assert_eq!(clamp(class, false), raised, "{class}");
        }
        for cell in every_cell() {
            let row = row(cell.class).unwrap_or(2);
            let column = column(cell.scope);
            let want = HUB_TABLE[row][column]
                .or(HUB_TABLE[row][1])
                .expect("the Internal column has no n/a cell");
            assert_eq!(table(cell), want, "{cell:?}");
        }
        let inputs = every_input();
        assert_eq!(inputs.len(), 512);
        for input in inputs {
            assert_eq!(input.gate(), expected(input), "{input:?}");
        }
    }

    #[test]
    fn the_product_order_is_a_lattice_and_not_total() {
        let cells = every_cell();
        let top = Cell {
            scope: ToolEffect::External,
            class: Reversibility::Irreversible,
        };
        for &a in &cells {
            assert!(leq(a, a), "{a:?}");
            if a.class != Reversibility::Unknown {
                assert!(leq(a, top), "{a:?}");
            }
            for &b in &cells {
                let both =
                    scope_rank(a.scope) <= scope_rank(b.scope) && a.class.rank() <= b.class.rank();
                assert_eq!(leq(a, b), both, "{a:?} {b:?}");
                if leq(a, b) && leq(b, a) {
                    assert_eq!(a, b);
                }
                let up = join(a, b);
                assert_eq!(up, join(b, a));
                assert!(leq(a, up) && leq(b, up), "{a:?} {b:?}");
                for &c in &cells {
                    if leq(a, b) && leq(b, c) {
                        assert!(leq(a, c), "{a:?} {b:?} {c:?}");
                    }
                    if leq(a, c) && leq(b, c) {
                        assert!(leq(up, c), "{a:?} {b:?} {c:?}");
                    }
                }
            }
        }
        let narrow_irreversible = Cell {
            scope: ToolEffect::ReadOnly,
            class: Reversibility::Irreversible,
        };
        let wide_clean = Cell {
            scope: ToolEffect::External,
            class: Reversibility::Clean,
        };
        assert!(!leq(narrow_irreversible, wide_clean));
        assert!(!leq(wide_clean, narrow_irreversible));
    }

    #[test]
    fn the_gate_is_monotone_in_every_input() {
        let inputs = every_input();
        for &a in &inputs {
            for &b in &inputs {
                if a.below(b) {
                    assert!(a.gate().rank() <= b.gate().rank(), "{a:?} {b:?}");
                }
            }
        }
        for cell in every_cell() {
            for other in every_cell() {
                if leq(cell, other) {
                    assert!(table(cell).rank() <= table(other).rank());
                }
            }
        }
    }

    #[test]
    fn a_modifier_lowers_only_ask_to_allow() {
        for input in every_input() {
            let gate = input.gate();
            let waived = Input {
                unwaived: false,
                ..input
            }
            .gate();
            if waived != gate {
                assert_eq!((gate, waived), (Gate::Ask, Gate::Allow), "{input:?}");
                assert!(matches!(input.gated(), Gated::Known(_)), "{input:?}");
            }
            let attended = Input {
                unattended: false,
                ..input
            }
            .gate();
            if attended != gate {
                assert_eq!((gate, attended), (Gate::Ask, Gate::Allow), "{input:?}");
                let Gated::Known(cell) = input.gated() else {
                    panic!("attended lowered the top cell: {input:?}");
                };
                assert!(
                    matches!(cell.class, Reversibility::Clean | Reversibility::Residue),
                    "{input:?}"
                );
            }
            if input.denied {
                assert_eq!(gate, Gate::Deny, "{input:?}");
            }
        }
    }

    #[test]
    fn read_only_above_clean_gates_as_internal_and_unknown_as_top() {
        for input in every_input() {
            let gated = input.gated();
            if input.scope == ToolEffect::ReadOnly
                && clamp(input.class, input.verified) != Reversibility::Clean
            {
                let internal = Input {
                    scope: ToolEffect::Internal,
                    ..input
                };
                assert_eq!(gated, internal.gated(), "{input:?}");
            }
            if !input.registered || input.class == Reversibility::Unknown {
                assert_eq!(gated, Gated::Top, "{input:?}");
                let top = Gate::Ask
                    .rank()
                    .max(Gate::Deny.rank() * u8::from(input.denied));
                assert_eq!(input.gate().rank(), top, "{input:?}");
                for other in every_input() {
                    if other.denied == input.denied {
                        assert!(other.gate().rank() <= input.gate().rank(), "{other:?}");
                    }
                }
            }
            if let Gated::Known(cell) = gated {
                assert_ne!(cell.class, Reversibility::Unknown);
                let folded =
                    cell.scope == ToolEffect::ReadOnly && cell.class != Reversibility::Clean;
                assert!(!folded, "{input:?}");
            }
        }
    }

    #[test]
    fn the_final_rule_is_never_laxer_than_a_term() {
        for a in Gate::ALL {
            for b in Gate::ALL {
                let max = stricter(a, b);
                assert_eq!(max.rank(), a.rank().max(b.rank()));
                for c in Gate::ALL {
                    for d in Gate::ALL {
                        for e in Gate::ALL {
                            let terms = [a, b, c, d, e];
                            let gate = final_gate(a, b, c, d, e);
                            assert!(terms.contains(&gate));
                            for term in terms {
                                assert!(term.rank() <= gate.rank(), "{terms:?}");
                            }
                        }
                    }
                }
            }
        }
    }

    #[test]
    fn only_harness_verified_escapes_the_clamp() {
        let bases = [
            Basis::HarnessVerified,
            Basis::CapabilityDerived,
            Basis::Probed {
                evidence: "probe.v1".to_owned(),
            },
            Basis::Declared,
            Basis::Unknown,
        ];
        for basis in &bases {
            assert_eq!(verified(basis), *basis == Basis::HarnessVerified);
            for other in &bases {
                if basis.trust_rank() <= other.trust_rank() && verified(other) {
                    assert!(verified(basis), "{basis:?} {other:?}");
                }
            }
        }
    }

    #[test]
    fn a_recorded_class_gates_as_its_fields() {
        assert_eq!(gated_class(None), Gated::Top);
        for scope in ToolEffect::ALL {
            for class in CLASSES {
                for basis in [Basis::HarnessVerified, Basis::Declared, Basis::Unknown] {
                    let want = gated(scope, class, verified(&basis), true);
                    let recorded = CallClass {
                        scope,
                        class,
                        basis,
                        retriable: false,
                        confined: false,
                        declared: None,
                    };
                    assert_eq!(gated_class(Some(&recorded)), want, "{recorded:?}");
                }
            }
        }
    }

    #[test]
    fn an_unknown_basis_gates_as_declared() {
        for scope in ToolEffect::ALL {
            for class in CLASSES {
                let unknown = CallClass::new(scope, class, Basis::Unknown);
                let declared = CallClass::new(scope, class, Basis::Declared);
                let gated = gated_class(Some(&unknown));
                assert_eq!(gated, gated_class(Some(&declared)), "{scope} {class}");
                let known = class != Reversibility::Unknown;
                assert_eq!(matches!(gated, Gated::Known(_)), known, "{scope} {class}");
                for unattended in BOOLS {
                    for denied in BOOLS {
                        // A live waiver lowers the clamped cell of a known class.
                        let waived = cell_gate(gated, false, unattended, denied);
                        let want = if denied {
                            Gate::Deny
                        } else if known {
                            Gate::Allow
                        } else {
                            Gate::Ask
                        };
                        assert_eq!(waived, want, "{scope} {class}");
                    }
                }
            }
        }
    }

    const ROLES: [Role; 4] = [Role::Local, Role::C, Role::R, Role::P];

    const PHASES: [Phase; 3] = [Phase::Open, Phase::Committed, Phase::Breached];

    const LANDINGS: [Landed; 3] = [Landed::Nothing, Landed::Effect, Landed::Unknown];

    /// The phase machine of section 1.5 of the hub, as data. Rows are the
    /// phases and columns are the roles `Local, C, R, P`. Each entry holds
    /// the answer and the phase after the step takes effect.
    const PHASE_TABLE: [[(Gate, Phase); 4]; 3] = [
        [
            (Gate::Allow, Phase::Open),
            (Gate::Allow, Phase::Open),
            (Gate::Allow, Phase::Committed),
            (Gate::Allow, Phase::Committed),
        ],
        [
            (Gate::Allow, Phase::Committed),
            (Gate::Ask, Phase::Committed),
            (Gate::Allow, Phase::Committed),
            (Gate::Ask, Phase::Committed),
        ],
        [
            (Gate::Allow, Phase::Breached),
            (Gate::Ask, Phase::Breached),
            (Gate::Ask, Phase::Breached),
            (Gate::Ask, Phase::Breached),
        ],
    ];

    fn at<T: PartialEq + std::fmt::Debug>(all: &[T], value: &T) -> usize {
        all.iter()
            .position(|v| v == value)
            .expect("the value is in its list")
    }

    /// The role of a call, read from the roles table of the hub as data.
    fn expected_role(
        scope: ToolEffect,
        class: Reversibility,
        verified: bool,
        confined: bool,
        retriable: bool,
    ) -> Role {
        if class == Reversibility::Unknown {
            return Role::P;
        }
        let trusted_read = scope == ToolEffect::ReadOnly && verified;
        let internal = scope == ToolEffect::Internal && (confined || verified);
        // A confined `ReadOnly` call is Local too, so the role stays
        // monotone in the scope.
        let confined_read = scope == ToolEffect::ReadOnly && confined;
        let clamped = if verified {
            class
        } else {
            Reversibility::Irreversible
        };
        if trusted_read || internal || confined_read {
            Role::Local
        } else if clamped != Reversibility::Irreversible {
            Role::C
        } else if retriable {
            Role::R
        } else {
            Role::P
        }
    }

    /// The role on a merged outcome, read from the hub rules as data.
    fn expected_outcome(
        landed: Landed,
        bound: Role,
        exec: Role,
        token: bool,
        verified: bool,
    ) -> Option<Role> {
        match landed {
            Landed::Nothing => None,
            Landed::Effect if exec == Role::C && !token && !verified => Some(Role::P),
            Landed::Effect => Some(exec),
            Landed::Unknown if bound == Role::Local => Some(Role::Local),
            Landed::Unknown if bound == Role::C && verified => Some(Role::C),
            Landed::Unknown => Some(Role::P),
        }
    }

    /// True when the shared roles match `C* P? R*`. A Local role is outside
    /// the rule, so the check skips it.
    fn shape(roles: &[Role]) -> bool {
        let mut rest = roles.iter().filter(|r| **r != Role::Local).peekable();
        while rest.next_if(|r| **r == Role::C).is_some() {}
        let _ = rest.next_if(|r| **r == Role::P);
        rest.all(|r| *r == Role::R)
    }

    /// One step of a unit as the kernel composes it. The gate reads
    /// `bound`. The phase moves on `role`, the answer of [`outcome_role`],
    /// and on `violation`.
    #[derive(Debug, Clone, Copy, PartialEq, Eq)]
    struct Step {
        bound: Role,
        role: Option<Role>,
        violation: bool,
    }

    impl Step {
        /// A step that lands at its bound role and breaks nothing.
        const fn honest(bound: Role) -> Self {
            Self {
                bound,
                role: Some(bound),
                violation: false,
            }
        }

        /// True when the step lands as P or R, or breaks its bound. Either
        /// one moves an `Open` unit past `Open`.
        fn commits(self) -> bool {
            self.violation || matches!(self.role, Some(Role::P | Role::R))
        }
    }

    /// Every distinct step that [`outcome_role`] and [`violated`] give.
    ///
    /// A violation takes the outcome role as the actual role, and a token
    /// or a verified basis as the undo. A step with no effect breaks its
    /// bound only when it ran without a needed approval. `flagged` adds
    /// any other violation that a caller finds.
    fn composed_steps() -> Vec<Step> {
        let mut out: Vec<Step> = Vec::new();
        for bound in ROLES {
            for landed in LANDINGS {
                for exec in ROLES {
                    for token in BOOLS {
                        for verified in BOOLS {
                            let role = outcome_role(landed, bound, exec, token, verified);
                            for (bound_class, class) in
                                CLASSES.into_iter().flat_map(|b| CLASSES.map(|c| (b, c)))
                            {
                                for (unapproved, flagged) in
                                    [(false, false), (false, true), (true, false), (true, true)]
                                {
                                    let broke = role.map_or(unapproved, |actual| {
                                        let undo = token || verified;
                                        violated(
                                            bound,
                                            actual,
                                            bound_class,
                                            class,
                                            undo,
                                            unapproved,
                                        )
                                    });
                                    let step = Step {
                                        bound,
                                        role,
                                        violation: broke || flagged,
                                    };
                                    if !out.contains(&step) {
                                        out.push(step);
                                    }
                                }
                            }
                        }
                    }
                }
            }
        }
        out
    }

    /// The units that a run of steps makes, with approval as the only
    /// boundary. Each unit lists its steps.
    fn units(steps: &[Step]) -> Vec<Vec<Step>> {
        let mut ledger = Ledger {
            seq: 0,
            phase: Phase::Open,
            violations: 0,
        };
        let mut units = vec![Vec::new()];
        for step in steps {
            if pivot_gate(ledger.phase, step.bound) != Gate::Allow {
                ledger = open_unit(ledger, opened(step.bound));
                units.push(Vec::new());
            }
            units.last_mut().expect("a unit is open").push(*step);
            ledger = record(ledger, step.role, step.violation);
        }
        assert_eq!(units.len(), ledger.seq as usize + 1);
        units
    }

    /// V5 over the composed steps of one unit. After a step that lands as P
    /// or R, or breaks its bound, each later shared step has bound R. Each
    /// later step that lands as P breaks its bound.
    fn keeps_the_shape(unit: &[Step]) -> bool {
        let mut committed = false;
        for step in unit {
            if committed && !matches!(step.bound, Role::Local | Role::R) {
                return false;
            }
            if committed && step.role == Some(Role::P) && !step.violation {
                return false;
            }
            committed |= step.commits();
        }
        true
    }

    /// The roles of the steps of a unit that took effect. Each one reads
    /// at its outcome role until the unit commits, and at its bound role
    /// after it.
    fn word(unit: &[Step]) -> Vec<Role> {
        let mut committed = false;
        let mut out = Vec::new();
        for step in unit {
            if let Some(role) = step.role {
                out.push(if committed { step.bound } else { role });
            }
            committed |= step.commits();
        }
        out
    }

    /// Every sequence of `len` items drawn from `alphabet`.
    fn sequences<T: Copy>(alphabet: &[T], len: usize) -> Vec<Vec<T>> {
        let mut out = vec![Vec::new()];
        for _ in 0..len {
            out = out
                .into_iter()
                .flat_map(|prefix| {
                    alphabet.iter().map(move |item| {
                        let mut next = prefix.clone();
                        next.push(*item);
                        next
                    })
                })
                .collect();
        }
        out
    }

    #[test]
    fn unit_functions_over_their_full_input_space() {
        for (i, role) in ROLES.into_iter().enumerate() {
            assert_eq!(usize::from(role_rank(role)), i, "{role:?}");
            let opens = if matches!(role, Role::P | Role::R) {
                Phase::Committed
            } else {
                Phase::Open
            };
            assert_eq!(opened(role), opens, "{role:?}");
        }
        for (i, phase) in PHASES.into_iter().enumerate() {
            assert_eq!(usize::from(phase_rank(phase)), i, "{phase:?}");
            let raised = PHASES[(i + 1).min(2)];
            assert_eq!(violate(phase), raised, "{phase:?}");
        }
        for listed in BOOLS {
            for declared in BOOLS {
                assert_eq!(trusted_retriable(listed, declared), listed && declared);
            }
        }
        for scope in ToolEffect::ALL {
            for class in CLASSES {
                for verified in BOOLS {
                    for confined in BOOLS {
                        for retriable in BOOLS {
                            let want = expected_role(scope, class, verified, confined, retriable);
                            let got = role(scope, class, verified, confined, retriable);
                            assert_eq!(
                                got, want,
                                "{scope} {class} {verified} {confined} {retriable}"
                            );
                        }
                    }
                }
            }
        }
        for phase in PHASES {
            for role in ROLES {
                let (gate, next) = PHASE_TABLE[at(&PHASES, &phase)][at(&ROLES, &role)];
                assert_eq!(pivot_gate(phase, role), gate, "{phase:?} {role:?}");
                assert_eq!(advance(phase, role), next, "{phase:?} {role:?}");
            }
            for role in ROLES.map(Some).into_iter().chain([None]) {
                for violation in BOOLS {
                    let moved = role.map_or(phase, |r| advance(phase, r));
                    let want = if violation { violate(moved) } else { moved };
                    assert_eq!(settle(phase, role, violation), want);
                }
            }
        }
        for landed in LANDINGS {
            for bound in ROLES {
                for exec in ROLES {
                    for token in BOOLS {
                        for verified in BOOLS {
                            let want = expected_outcome(landed, bound, exec, token, verified);
                            let got = outcome_role(landed, bound, exec, token, verified);
                            assert_eq!(
                                got, want,
                                "{landed:?} {bound:?} {exec:?} {token} {verified}"
                            );
                        }
                    }
                }
            }
        }
        for bound in ROLES {
            for actual in ROLES {
                for bound_class in CLASSES {
                    for class in CLASSES {
                        for undo in BOOLS {
                            for unapproved in BOOLS {
                                let above = at(&ROLES, &actual) > at(&ROLES, &bound)
                                    || at(&CLASSES, &class) > at(&CLASSES, &bound_class);
                                let no_undo = !undo
                                    && matches!(
                                        class,
                                        Reversibility::Clean | Reversibility::Residue
                                    );
                                let want = above || no_undo || unapproved;
                                let got =
                                    violated(bound, actual, bound_class, class, undo, unapproved);
                                assert_eq!(got, want, "{bound:?} {actual:?} {bound_class} {class}");
                            }
                        }
                    }
                }
            }
        }
        for (count, violation, want) in [
            (0, false, 0),
            (0, true, 1),
            (7, false, 7),
            (u32::MAX - 1, true, u32::MAX),
            (u32::MAX, true, u32::MAX),
        ] {
            assert_eq!(strike(count, violation), want);
        }
    }

    /// Issue #3003. An approval opens the next unit only where the pivot
    /// rule asks. That is a C or a P call in `Committed`, and each shared
    /// call in `Breached`. A Local call is never a boundary, also when
    /// edited.
    #[test]
    fn an_approval_is_a_boundary_only_where_the_pivot_rule_asks() {
        for phase in PHASES {
            for role in ROLES {
                let asks = match role {
                    Role::Local => false,
                    Role::C | Role::P => phase != Phase::Open,
                    Role::R => phase == Phase::Breached,
                };
                assert_eq!(boundary(phase, role, true), asks, "{phase:?} {role:?}");
                assert!(!boundary(phase, role, false), "{phase:?} {role:?}");
            }
        }
    }

    /// V8 (issue #3004). A missing or dropped seed gives `Committed`. An op
    /// end with a shared step gives at least `Committed`, and no op end
    /// lowers the phase.
    #[test]
    fn a_seed_is_committed_after_a_shared_step_and_when_it_is_missing() {
        assert_eq!(resumed(None), Phase::Committed);
        for phase in PHASES {
            assert_eq!(resumed(Some(phase)), phase, "{phase:?}");
            assert_eq!(frozen(phase, 0), phase, "{phase:?}");
            for steps in [1, 2, u32::MAX] {
                let seed = frozen(phase, steps);
                assert!(
                    phase_rank(seed) >= phase_rank(Phase::Committed),
                    "{phase:?}"
                );
                assert!(phase_rank(seed) >= phase_rank(phase), "{phase:?}");
            }
        }
        assert_eq!(frozen(Phase::Open, 1), Phase::Committed);
        assert_eq!(frozen(Phase::Breached, 3), Phase::Breached);
    }

    #[test]
    fn every_admitted_unit_matches_c_star_p_opt_r_star() {
        let honest = ROLES.map(Step::honest);
        for len in 0..=7 {
            for steps in sequences(&honest, len) {
                let units = units(&steps);
                for unit in &units {
                    let bound: Vec<Role> = unit.iter().map(|s| s.bound).collect();
                    assert!(shape(&bound), "{steps:?} {units:?}");
                }
                // With honest steps, each boundary is needed: the step that
                // opens a unit does not fit the unit before it.
                let mut ledger_phase = Phase::Open;
                let mut current: Vec<Role> = Vec::new();
                for step in &steps {
                    let mut grown = current.clone();
                    grown.push(step.bound);
                    let asks = pivot_gate(ledger_phase, step.bound) != Gate::Allow;
                    assert_eq!(asks, !shape(&grown), "{steps:?}");
                    if asks {
                        ledger_phase = opened(step.bound);
                        current.clear();
                    }
                    current.push(step.bound);
                    ledger_phase = settle(ledger_phase, step.role, false);
                }
            }
        }
        // The phase moves on the outcome role, which can sit below the
        // bound. So the composed steps keep the shape only as V5 reads it.
        let every = composed_steps();
        for len in 0..=3 {
            for steps in sequences(&every, len) {
                for unit in units(&steps) {
                    assert!(keeps_the_shape(&unit), "{steps:?}");
                    assert!(shape(&word(&unit)), "{steps:?}");
                    let pivots = unit
                        .iter()
                        .filter(|s| s.role == Some(Role::P) && !s.violation)
                        .count();
                    assert!(pivots <= 1, "{steps:?}");
                }
            }
        }
    }

    #[test]
    fn a_step_that_lands_below_its_bound_moves_the_phase_on_its_outcome() {
        // A bound P that lands as C with a token keeps the unit open, so a
        // second bound P runs. Only one of the two lands as P.
        let soft = outcome_role(Landed::Effect, Role::P, Role::C, true, false);
        assert_eq!(soft, Some(Role::C));
        let broke = violated(
            Role::P,
            Role::C,
            Reversibility::Irreversible,
            Reversibility::Clean,
            true,
            false,
        );
        assert!(!broke);
        let open = settle(Phase::Open, soft, broke);
        assert_eq!(open, Phase::Open);
        assert_eq!(pivot_gate(open, Role::P), Gate::Allow);
        let unit = [
            Step {
                bound: Role::P,
                role: soft,
                violation: broke,
            },
            Step::honest(Role::P),
        ];
        assert!(keeps_the_shape(&unit));
        assert_eq!(word(&unit), [Role::C, Role::P]);
        // A bound R after a pivot that lands as C with a token is no
        // violation. The unit stays `Committed`.
        let late = outcome_role(Landed::Effect, Role::R, Role::C, true, false);
        assert_eq!(late, Some(Role::C));
        assert_eq!(settle(Phase::Committed, late, false), Phase::Committed);
        // A step that lands above its bound breaks it.
        for bound in ROLES {
            for actual in ROLES {
                let above = role_rank(actual) > role_rank(bound);
                let class = Reversibility::Irreversible;
                assert_eq!(violated(bound, actual, class, class, false, false), above);
            }
        }
    }

    #[test]
    fn an_app_retriable_irreversible_call_is_a_pivot() {
        use crate::tool::{FnTool, declared_retriable};

        let tool = FnTool::new(
            "send_email",
            "Send an email.",
            serde_json::json!({}),
            |v| async { Ok(v) },
        )
        .reversibility(Reversibility::Irreversible)
        .idempotent()
        .retriable();
        let declared = declared_retriable(&tool);
        assert!(declared, "the app declares retriable and idempotent");
        // An app tool is not on the trusted R list, has no sealed
        // confinement and never gets a `HarnessVerified` basis.
        let recorded = trusted_retriable(false, declared);
        for scope in ToolEffect::ALL {
            for class in CLASSES {
                assert_eq!(
                    role(scope, class, false, false, recorded),
                    Role::P,
                    "{scope} {class}"
                );
            }
            // The same declaration on a listed built-in is R.
            let listed = trusted_retriable(true, declared);
            let builtin = role(scope, Reversibility::Irreversible, false, false, listed);
            assert_eq!(builtin, Role::R, "{scope}");
        }
    }

    #[test]
    fn a_waived_external_call_after_a_pivot_still_asks() {
        for class in CLASSES {
            for verified in BOOLS {
                for confined in BOOLS {
                    let role = role(ToolEffect::External, class, verified, confined, false);
                    assert_ne!(role, Role::Local, "an External call is shared");
                    let gated = gated(ToolEffect::External, class, verified, true);
                    for unattended in BOOLS {
                        // A live waiver: `unwaived` is false.
                        let cell = cell_gate(gated, false, unattended, false);
                        for phase in [Phase::Committed, Phase::Breached] {
                            let pivot = pivot_gate(phase, role);
                            for app in Gate::ALL {
                                for speculative in Gate::ALL {
                                    for pending in Gate::ALL {
                                        let gate =
                                            final_gate(cell, app, speculative, pivot, pending);
                                        assert!(
                                            gate.rank() >= Gate::Ask.rank(),
                                            "{class} {phase:?}"
                                        );
                                    }
                                }
                            }
                        }
                    }
                }
            }
        }
        // Before the pivot, the same waived call runs.
        let gated = gated(
            ToolEffect::External,
            Reversibility::Irreversible,
            false,
            true,
        );
        let cell = cell_gate(gated, false, true, false);
        let role = role(
            ToolEffect::External,
            Reversibility::Irreversible,
            false,
            false,
            false,
        );
        let pivot = pivot_gate(Phase::Open, role);
        assert_eq!(
            final_gate(cell, Gate::Allow, Gate::Allow, pivot, Gate::Allow),
            Gate::Allow
        );
    }

    #[test]
    fn a_violation_only_raises_the_phase() {
        for phase in PHASES {
            assert!(phase_rank(violate(phase)) >= phase_rank(phase));
            if phase != Phase::Breached {
                assert!(phase_rank(violate(phase)) > phase_rank(phase), "{phase:?}");
            }
            for role in ROLES.map(Some).into_iter().chain([None]) {
                let still = settle(phase, role, false);
                let broken = settle(phase, role, true);
                assert!(phase_rank(still) >= phase_rank(phase), "{phase:?} {role:?}");
                assert!(
                    phase_rank(broken) >= phase_rank(violate(phase)),
                    "{phase:?} {role:?}"
                );
                if phase == Phase::Breached {
                    assert_eq!(broken, Phase::Breached);
                    assert_eq!(still, Phase::Breached);
                }
            }
            for other in PHASES {
                if phase_rank(phase) <= phase_rank(other) {
                    for role in ROLES {
                        let low = pivot_gate(phase, role).rank();
                        assert!(low <= pivot_gate(other, role).rank(), "{phase:?} {other:?}");
                    }
                }
            }
        }
        // `Breached` asks for each shared step until a boundary.
        for role in [Role::C, Role::R, Role::P] {
            assert_eq!(pivot_gate(Phase::Breached, role), Gate::Ask);
        }
    }

    #[test]
    fn the_count_crosses_every_boundary() {
        #[derive(Debug, Clone, Copy)]
        enum Event {
            Step(Option<Role>, bool),
            Boundary(Phase),
        }
        let alphabet: Vec<Event> = [None, Some(Role::C), Some(Role::P)]
            .into_iter()
            .flat_map(|role| [Event::Step(role, false), Event::Step(role, true)])
            .chain(PHASES.map(Event::Boundary))
            .collect();
        for start in [0, 3, u32::MAX - 2] {
            for events in sequences(&alphabet, 5) {
                let mut ledger = Ledger {
                    seq: 0,
                    phase: Phase::Open,
                    violations: start,
                };
                let mut strikes = 0_u64;
                for event in &events {
                    let before = ledger;
                    match *event {
                        Event::Step(role, violation) => {
                            ledger = record(ledger, role, violation);
                            strikes += u64::from(violation);
                            assert_eq!(ledger.seq, before.seq);
                        }
                        Event::Boundary(phase) => {
                            ledger = open_unit(ledger, phase);
                            assert_eq!(ledger.phase, phase);
                            assert_eq!(ledger.seq, before.seq + 1);
                        }
                    }
                    assert!(ledger.violations >= before.violations, "{events:?}");
                }
                let want = (u64::from(start) + strikes).min(u64::from(u32::MAX));
                assert_eq!(u64::from(ledger.violations), want, "{events:?}");
            }
        }
    }

    #[test]
    fn a_recorded_class_takes_its_role() {
        assert_eq!(role_of(None), Role::P);
        for scope in ToolEffect::ALL {
            for class in CLASSES {
                for basis in [Basis::HarnessVerified, Basis::Declared, Basis::Unknown] {
                    for confined in BOOLS {
                        for retriable in BOOLS {
                            let want = role(scope, class, verified(&basis), confined, retriable);
                            let recorded = CallClass {
                                scope,
                                class,
                                basis: basis.clone(),
                                retriable,
                                confined,
                                declared: None,
                            };
                            assert_eq!(role_of(Some(&recorded)), want, "{recorded:?}");
                        }
                    }
                }
            }
        }
    }

    /// The vocabs that the emit test reads: below, at and far above the
    /// phase 0 index.
    const VOCABS: [u32; 4] = [0, 1, 2, u32::MAX];

    /// V7. An emitted class is known and inside the vocab. It is never
    /// below a known input class, and it equals a class that is already
    /// inside. `Unknown` emits as `Irreversible`.
    #[test]
    fn an_emitted_class_is_inside_the_vocab_and_at_least_the_true_class() {
        for vocab in VOCABS {
            assert!(inside(Reversibility::Irreversible, vocab), "vocab {vocab}");
            assert!(!inside(Reversibility::Unknown, vocab), "vocab {vocab}");
            for class in [Reversibility::Clean, Reversibility::Residue] {
                assert_eq!(inside(class, vocab), vocab >= 1, "{class:?} in {vocab}");
            }
            for class in CLASSES {
                let out = emit(class, vocab);
                assert_ne!(out, Reversibility::Unknown, "{class:?} in {vocab}");
                assert!(inside(out, vocab), "{class:?} in {vocab}");
                if class != Reversibility::Unknown {
                    assert!(out.rank() >= class.rank(), "{class:?} in {vocab}");
                }
                if inside(class, vocab) {
                    assert_eq!(out, class, "{class:?} in {vocab}");
                }
                assert_eq!(emit(out, vocab), out, "emit is idempotent");
            }
            assert_eq!(
                emit(Reversibility::Unknown, vocab),
                Reversibility::Irreversible
            );
        }
        assert_eq!(emit(Reversibility::Clean, 0), Reversibility::Irreversible);
        assert_eq!(emit(Reversibility::Residue, 0), Reversibility::Irreversible);
    }

    /// `emit` is monotone, so the clamp keeps the order of two classes.
    #[test]
    fn emit_is_monotone_in_the_class() {
        for vocab in VOCABS {
            for a in CLASSES {
                for b in CLASSES {
                    if a.rank() <= b.rank() {
                        assert!(
                            emit(a, vocab).rank() <= emit(b, vocab).rank(),
                            "{a:?} {b:?} in {vocab}"
                        );
                    }
                }
            }
        }
    }

    /// Every cell of the product order, `Unknown` class included.
    fn cells() -> Vec<Cell> {
        ToolEffect::ALL
            .into_iter()
            .flat_map(|scope| CLASSES.map(|class| Cell { scope, class }))
            .collect()
    }

    /// The re-check of issue #3000. A live cell above its bound, or a live
    /// call that lost the R eligibility of its bound, exceeds it. So the
    /// activity refuses it under `Enforce`. A call at or below its bound
    /// passes.
    #[test]
    fn a_live_class_above_its_bound_exceeds_it() {
        let cell = |scope, class| Cell { scope, class };
        let email = cell(ToolEffect::External, Reversibility::Irreversible);
        let read = cell(ToolEffect::ReadOnly, Reversibility::Clean);
        assert!(exceeds(email, false, read, false));
        assert!(!exceeds(read, false, email, false));
        assert!(exceeds(
            email,
            false,
            cell(ToolEffect::External, Reversibility::Clean),
            false
        ));
        assert!(exceeds(
            email,
            false,
            cell(ToolEffect::Write, Reversibility::Irreversible),
            false
        ));
        // A bound of R needs a live R call. A live R call passes any bound.
        assert!(exceeds(email, false, email, true));
        assert!(!exceeds(email, true, email, false));
        for live in cells() {
            for bound in cells() {
                for live_retriable in BOOLS {
                    for bound_retriable in BOOLS {
                        let out = exceeds(live, live_retriable, bound, bound_retriable);
                        let want = !leq(live, bound) || (bound_retriable && !live_retriable);
                        assert_eq!(out, want, "{live:?} {bound:?}");
                        if live == bound && live_retriable == bound_retriable {
                            assert!(!out, "a call at its bound passes: {live:?}");
                        }
                    }
                }
            }
        }
    }
}

/// The unknown-outcome kernel of phase 2 (issue #3013). Section 7 of
/// `docs/design/DESIGN-2972-2-unknown-outcome.md` states V11 to V16.
#[cfg(test)]
mod unknown_tests {
    use super::{
        CallPath, Gate, MAX_PENDING, PendingEvent, PendingTool, Verdict, classify_outcome,
        fold_pending, gate, gates, may_execute, merge, stricter,
    };
    use crate::reversibility::{OutcomeKind, RevMode};

    const BOOLS: [bool; 2] = [false, true];

    /// Each path of a call, in the order of the enum.
    const PATHS: [CallPath; 10] = [
        CallPath::Refused,
        CallPath::AuthorizationRefused,
        CallPath::Succeeded,
        CallPath::Discarded,
        CallPath::Authorization,
        CallPath::ToolRefused,
        CallPath::ToolError,
        CallPath::Timeout,
        CallPath::Rerun,
        CallPath::Interrupted,
    ];

    const KINDS: [OutcomeKind; 5] = [
        OutcomeKind::NoEffect,
        OutcomeKind::Effect,
        OutcomeKind::Unknown,
        OutcomeKind::AwaitingAuthorization,
        OutcomeKind::Other,
    ];

    const VERDICTS: [Verdict; 3] = [Verdict::Landed, Verdict::NotLanded, Verdict::Unknowable];

    const MODES: [RevMode; 4] = [
        RevMode::Off,
        RevMode::Shadow,
        RevMode::Enforce,
        RevMode::Unknown,
    ];

    /// The kind of a plain `Write` call: not confined, not a trusted read,
    /// and an app tool whose refusal no manifest trusts.
    fn plain(path: CallPath) -> OutcomeKind {
        classify_outcome(path, false, false, false)
    }

    /// V11. A plain `Write` tool that started before does not run again,
    /// whatever the count of earlier starts.
    #[test]
    fn may_execute_refuses_a_rerun_of_a_plain_write() {
        for earlier in [1, 2, 7, u32::MAX] {
            assert!(!may_execute(earlier, false, false, false), "{earlier}");
        }
    }

    /// V11 and V13. A first start always runs, an authorization re-run
    /// included. A re-run runs only for a confined tool, a trusted read or
    /// an idempotent tool.
    #[test]
    fn may_execute_runs_a_first_start_and_each_safe_rerun() {
        for confined in BOOLS {
            for read in BOOLS {
                for idempotent in BOOLS {
                    assert!(may_execute(0, confined, read, idempotent));
                    for earlier in [1, 3, u32::MAX] {
                        assert_eq!(
                            may_execute(earlier, confined, read, idempotent),
                            confined || read || idempotent,
                        );
                    }
                }
            }
        }
    }

    /// Basis 1. A refusal of the harness before dispatch changes nothing,
    /// for every tool. So does a refused authorization: the tool asked
    /// before it acted.
    #[test]
    fn no_effect_basis_1_a_harness_refusal() {
        for confined in BOOLS {
            for read in BOOLS {
                for trusted in BOOLS {
                    for path in [CallPath::Refused, CallPath::AuthorizationRefused] {
                        assert_eq!(
                            classify_outcome(path, confined, read, trusted),
                            OutcomeKind::NoEffect,
                        );
                    }
                }
            }
        }
    }

    /// Basis 2. Any failure of a confined tool changes nothing, because
    /// only a recorded result moves the head.
    #[test]
    fn no_effect_basis_2_a_failure_of_a_confined_tool() {
        for path in [
            CallPath::Discarded,
            CallPath::ToolRefused,
            CallPath::ToolError,
            CallPath::Timeout,
            CallPath::Rerun,
            CallPath::Interrupted,
        ] {
            assert_eq!(
                classify_outcome(path, true, false, false),
                OutcomeKind::NoEffect,
                "{path:?}"
            );
            assert_ne!(plain(path), OutcomeKind::NoEffect, "{path:?}");
        }
    }

    /// Basis 3. Any failure of a trusted `ReadOnly` tool changes nothing.
    #[test]
    fn no_effect_basis_3_a_failure_of_a_trusted_read() {
        for path in [
            CallPath::Discarded,
            CallPath::ToolRefused,
            CallPath::ToolError,
            CallPath::Timeout,
            CallPath::Rerun,
            CallPath::Interrupted,
        ] {
            assert_eq!(
                classify_outcome(path, false, true, false),
                OutcomeKind::NoEffect,
                "{path:?}"
            );
        }
    }

    /// Basis 4. `ErrorKind::Refused` from a compiled-in tool changes
    /// nothing. The same error from an imported tool is unknown.
    #[test]
    fn no_effect_basis_4_a_trusted_refusal() {
        assert_eq!(
            classify_outcome(CallPath::ToolRefused, false, false, true),
            OutcomeKind::NoEffect
        );
        assert_eq!(plain(CallPath::ToolRefused), OutcomeKind::Unknown);
        // A trusted refusal says nothing about another error.
        assert_eq!(
            classify_outcome(CallPath::ToolError, false, false, true),
            OutcomeKind::Unknown
        );
    }

    /// Basis 5. Only a reconcile result of `NotLanded` turns an unknown
    /// outcome into `NoEffect`.
    #[test]
    fn no_effect_basis_5_a_not_landed_reconcile() {
        assert_eq!(
            merge(OutcomeKind::Unknown, Verdict::NotLanded),
            OutcomeKind::NoEffect
        );
        assert_eq!(
            merge(OutcomeKind::Unknown, Verdict::Landed),
            OutcomeKind::Effect
        );
        assert_eq!(
            merge(OutcomeKind::Unknown, Verdict::Unknowable),
            OutcomeKind::Unknown
        );
    }

    /// V12 over the whole input space. `NoEffect` comes only from bases 1
    /// to 4. The authorization arm is never unknown. A timeout or an error
    /// that is not a trusted refusal is unknown for a plain tool. The
    /// post-execute discard is an effect unless the harness holds every
    /// change of the tool.
    #[test]
    fn classify_outcome_reads_no_effect_only_from_a_basis() {
        for path in PATHS {
            for confined in BOOLS {
                for read in BOOLS {
                    for trusted in BOOLS {
                        let kind = classify_outcome(path, confined, read, trusted);
                        let failure = !matches!(
                            path,
                            CallPath::Refused
                                | CallPath::AuthorizationRefused
                                | CallPath::Succeeded
                                | CallPath::Authorization
                        );
                        let basis =
                            matches!(path, CallPath::Refused | CallPath::AuthorizationRefused)
                                || (failure && (confined || read))
                                || (path == CallPath::ToolRefused && trusted);
                        assert_eq!(kind == OutcomeKind::NoEffect, basis, "{path:?}");
                        assert_eq!(
                            kind == OutcomeKind::AwaitingAuthorization,
                            path == CallPath::Authorization,
                            "{path:?}"
                        );
                        assert_ne!(kind, OutcomeKind::Other, "{path:?}");
                        let in_doubt = matches!(
                            path,
                            CallPath::ToolError
                                | CallPath::Timeout
                                | CallPath::Rerun
                                | CallPath::Interrupted
                        ) || (path == CallPath::ToolRefused && !trusted);
                        assert_eq!(
                            kind == OutcomeKind::Unknown,
                            in_doubt && !confined && !read,
                            "{path:?}"
                        );
                    }
                }
            }
        }
        assert_eq!(plain(CallPath::Succeeded), OutcomeKind::Effect);
        assert_eq!(plain(CallPath::Discarded), OutcomeKind::Effect);
        assert_eq!(plain(CallPath::Timeout), OutcomeKind::Unknown);
    }

    /// V15. The merge is total. `NoEffect` comes only from `NotLanded`, and
    /// `Effect` only from `Landed`. A kind that is not unknown stays.
    #[test]
    fn merge_reads_a_kind_only_from_its_verdict() {
        for kind in KINDS {
            for verdict in VERDICTS {
                let merged = merge(kind, verdict);
                if kind == OutcomeKind::Unknown {
                    assert_eq!(
                        merged == OutcomeKind::NoEffect,
                        verdict == Verdict::NotLanded
                    );
                    assert_eq!(merged == OutcomeKind::Effect, verdict == Verdict::Landed);
                    assert_eq!(
                        merged == OutcomeKind::Unknown,
                        verdict == Verdict::Unknowable
                    );
                } else {
                    assert_eq!(merged, kind, "{kind:?} {verdict:?}");
                }
            }
        }
    }

    /// V14. The pending gate is monotone in each input. Deny stays Deny. A
    /// pending entry in a probe refuses, and elsewhere asks at least.
    #[test]
    fn the_pending_gate_is_monotone_and_never_lowers_a_decision() {
        for decision in Gate::ALL {
            for pending in BOOLS {
                for probe in BOOLS {
                    let out = gate(decision, pending, probe);
                    assert!(out.rank() >= decision.rank());
                    assert_eq!(out, stricter(decision, gate(Gate::Allow, pending, probe)));
                    if !pending {
                        assert_eq!(out, decision);
                    } else if probe {
                        assert_eq!(out, Gate::Deny);
                    } else {
                        assert_eq!(out, stricter(decision, Gate::Ask));
                    }
                    for higher in Gate::ALL {
                        if higher.rank() >= decision.rank() {
                            assert!(gate(higher, pending, probe).rank() >= out.rank());
                        }
                    }
                    assert!(gate(decision, true, probe).rank() >= out.rank());
                    assert!(gate(decision, pending, true).rank() >= out.rank());
                }
            }
            assert_eq!(gate(Gate::Deny, true, false), Gate::Deny);
        }
    }

    fn unknown(entry: u32) -> PendingEvent<u32> {
        PendingEvent::Outcome {
            kind: OutcomeKind::Unknown,
            mode: RevMode::Enforce,
            entry,
        }
    }

    fn fold_all(events: impl IntoIterator<Item = PendingEvent<u32>>) -> PendingTool<u32> {
        events
            .into_iter()
            .fold(PendingTool::default(), fold_pending)
    }

    /// V16. Only an unknown outcome under `Enforce` adds an entry.
    #[test]
    fn the_fold_adds_an_entry_only_for_an_unknown_outcome_under_enforce() {
        for kind in KINDS {
            for mode in MODES {
                let tool = fold_pending(
                    PendingTool::default(),
                    PendingEvent::Outcome {
                        kind,
                        mode,
                        entry: 7,
                    },
                );
                let adds = kind == OutcomeKind::Unknown && mode == RevMode::Enforce;
                assert_eq!(tool.entries.len(), usize::from(adds), "{kind:?} {mode:?}");
                assert_eq!(gates(&tool), adds, "{kind:?} {mode:?}");
            }
        }
    }

    /// V16. A readable answer and a reconcile result remove the entry. An
    /// `Unknowable` result, an unreadable answer and an approval keep it.
    #[test]
    fn only_an_answer_or_a_result_removes_an_entry() {
        let one = fold_all([unknown(1)]);
        for keep in [
            PendingEvent::Reconciled {
                at: 0,
                verdict: Verdict::Unknowable,
            },
            PendingEvent::Unreadable,
            PendingEvent::Approved,
            PendingEvent::Answered {
                at: 1,
                landed: true,
            },
        ] {
            let kept = fold_pending(one.clone(), keep.clone());
            assert_eq!(kept.entries, vec![1], "{keep:?}");
            assert!(gates(&kept), "{keep:?}");
        }
        for verdict in [Verdict::Landed, Verdict::NotLanded] {
            let done = fold_pending(one.clone(), PendingEvent::Reconciled { at: 0, verdict });
            assert_eq!(done, PendingTool::default(), "{verdict:?}");
            assert!(!gates(&done));
        }
        let landed = fold_pending(
            one,
            PendingEvent::Answered {
                at: 0,
                landed: true,
            },
        );
        assert_eq!(landed, PendingTool::default());
    }

    /// V16 and the `ask_once` rule. A person's `NotLanded` lifts the entry,
    /// but the next call still asks once. Only an approval clears it.
    #[test]
    fn a_persons_not_landed_asks_once() {
        let answered = fold_all([
            unknown(1),
            PendingEvent::Answered {
                at: 0,
                landed: false,
            },
        ]);
        assert_eq!(answered.entries, Vec::<u32>::new());
        assert!(answered.ask_once);
        assert!(gates(&answered));
        assert_eq!(gate(Gate::Allow, gates(&answered), false), Gate::Ask);
        let unreadable = fold_pending(answered.clone(), PendingEvent::Unreadable);
        assert!(unreadable.ask_once);
        let released = fold_pending(answered, PendingEvent::Approved);
        assert!(!released.ask_once);
        assert!(!gates(&released));
    }

    /// V16. Five unknown outcomes, then four answers: the gate stays. The
    /// overflow flag is sticky, and only `ClearAll` lifts it.
    #[test]
    fn an_overflow_keeps_the_gate_until_clear_all() {
        let full = fold_all((1..=5).map(unknown));
        assert_eq!(full.entries, vec![1, 2, 3, 4]);
        assert_eq!(full.entries.len(), MAX_PENDING);
        assert!(full.overflowed);
        assert_eq!(full.overflow_signal, Some(5));
        // A later overflow keeps the first signal.
        let later = fold_pending(full.clone(), unknown(6));
        assert_eq!(later, full);
        let mut answered = full;
        for _ in 0..4 {
            answered = fold_pending(
                answered,
                PendingEvent::Answered {
                    at: 0,
                    landed: true,
                },
            );
        }
        assert_eq!(answered.entries, Vec::<u32>::new());
        assert!(answered.overflowed);
        assert!(gates(&answered));
        let approved = fold_pending(answered.clone(), PendingEvent::Approved);
        assert!(approved.overflowed);
        assert!(gates(&approved));
        let cleared = fold_pending(answered, PendingEvent::ClearAll);
        assert_eq!(cleared.entries, Vec::<u32>::new());
        assert!(!cleared.overflowed);
        assert_eq!(cleared.overflow_signal, None);
        // A person applies no fence, so the next call still asks once.
        assert!(cleared.ask_once);
        let released = fold_pending(cleared, PendingEvent::Approved);
        assert!(!gates(&released));
    }
}

/// The pass kernel of a live undo (V22, issue #3041). Section 7 of
/// `docs/design/DESIGN-2972-3-compensation.md` states V22.
#[cfg(test)]
mod pass_tests {
    use super::{Compensation, Pass, compensated, pass_runs, pass_step, undo_allowed};
    use crate::reversibility::Phase;

    /// Each status, in the order of the enum.
    const STATUSES: [Compensation; 13] = [
        Compensation::Restored,
        Compensation::AlreadyRestored,
        Compensation::Fenced,
        Compensation::NotLanded,
        Compensation::Expired,
        Compensation::Conflict,
        Compensation::Erased,
        Compensation::NeedsAuthorization,
        Compensation::Refused,
        Compensation::RefusedOpen,
        Compensation::Unsupported,
        Compensation::InDoubt,
        Compensation::Unknown,
    ];

    /// Only the four statuses that leave the effect gone or fenced out are
    /// a success. `InDoubt` and an unknown status are not.
    #[test]
    fn only_a_gone_or_fenced_effect_is_a_success() {
        let successes: Vec<Compensation> = STATUSES
            .into_iter()
            .filter(|status| compensated(*status))
            .collect();
        assert_eq!(
            successes,
            [
                Compensation::Restored,
                Compensation::AlreadyRestored,
                Compensation::Fenced,
                Compensation::NotLanded,
            ]
        );
    }

    /// The pass runs while each status is a success, stops at the first
    /// other status, and never runs again after it.
    #[test]
    fn the_pass_stops_at_the_first_failure_for_good() {
        for first in STATUSES {
            for second in STATUSES {
                let pass = pass_step(pass_step(Pass::Running, first), second);
                assert_eq!(
                    pass_runs(pass),
                    compensated(first) && compensated(second),
                    "{first:?} {second:?}"
                );
                assert_eq!(pass_step(Pass::Stopped, first), Pass::Stopped);
            }
        }
        assert!(pass_runs(Pass::Running));
        assert!(!pass_runs(Pass::Stopped));
    }

    /// Only an open unit admits a backward undo, and only of its own steps.
    #[test]
    fn no_backward_undo_follows_a_pivot() {
        for phase in [Phase::Open, Phase::Committed, Phase::Breached] {
            for step_unit in 0..3 {
                for unit in 0..3 {
                    assert_eq!(
                        undo_allowed(step_unit, unit, phase),
                        step_unit == unit && phase == Phase::Open,
                        "{step_unit} {unit} {phase:?}"
                    );
                }
            }
        }
    }
}

/// The undo window kernel (V24, issues #3033 and #3047).
#[cfg(test)]
mod window_tests {
    use super::{remote_expiry_kept, undo_valid_until};

    /// The clamp keeps the lower bound and never raises the tool bound.
    #[test]
    fn the_clamp_never_raises_a_tool_bound() {
        assert_eq!(undo_valid_until(None, 100, 50), Some(150));
        assert_eq!(undo_valid_until(Some(120), 100, 50), Some(120));
        assert_eq!(undo_valid_until(Some(200), 100, 50), Some(150));
        assert_eq!(undo_valid_until(Some(200), 100, 0), None);
        assert_eq!(undo_valid_until(None, 100, -1), None);
        assert_eq!(undo_valid_until(None, i64::MAX - 1, 50), Some(i64::MAX));
        assert_eq!(undo_valid_until(None, i64::MIN, 1), Some(i64::MIN + 1));
        for tool in [None, Some(-5), Some(0), Some(149), Some(151)] {
            let kept = undo_valid_until(tool, 100, 50).expect("a positive window");
            assert!(kept <= 150);
            assert!(tool.is_none_or(|bound| kept <= bound));
        }
    }

    /// A remote copy is kept only with an expiry at or before the bound.
    #[test]
    fn a_kept_copy_never_outlives_its_token() {
        assert!(remote_expiry_kept(Some(10), 10));
        assert!(remote_expiry_kept(Some(9), 10));
        assert!(!remote_expiry_kept(Some(11), 10));
        assert!(!remote_expiry_kept(None, 10));
    }
}

#[cfg(test)]
mod lift_tests {
    use super::{
        Role, accepted_class, clamp, harness_verified, lift, lifted_role, rev_at, role, verified,
    };
    use crate::reversibility::{Basis, Reversibility};
    use crate::tool::ToolEffect;

    const CLASSES: [Reversibility; 4] = [
        Reversibility::Clean,
        Reversibility::Residue,
        Reversibility::Irreversible,
        Reversibility::Unknown,
    ];

    /// Issue #3052. The lift keeps a class below `Irreversible` for a held
    /// undo or a tool that compensates. Without either it is the clamp.
    #[test]
    fn the_lift_is_the_clamp_without_a_held_undo() {
        for class in CLASSES {
            assert_eq!(lift(class, false, false), clamp(class, false));
            assert_eq!(lift(class, true, false), class);
            assert_eq!(lift(class, false, true), class);
        }
        assert_eq!(
            lift(Reversibility::Residue, false, false),
            Reversibility::Irreversible
        );
    }

    /// V23. Only an enforced precondition lowers a class, never below what
    /// the capture saw, and never from `Unknown`.
    #[test]
    fn only_an_enforced_precondition_lowers_a_class() {
        for bound in CLASSES {
            for captured in CLASSES {
                assert_eq!(accepted_class(bound, captured, false), bound);
                let accepted = accepted_class(bound, captured, true);
                if matches!(bound, Reversibility::Unknown) {
                    assert_eq!(accepted, bound);
                } else {
                    assert!(accepted.rank() <= bound.rank());
                    assert!(accepted == bound || accepted == captured);
                }
            }
        }
        assert_eq!(
            accepted_class(Reversibility::Residue, Reversibility::Clean, true),
            Reversibility::Clean
        );
    }

    /// V23. A workspace tool is `HarnessVerified` only when confined. A
    /// listed tool outside the workspace is verified by its list entry.
    #[test]
    fn an_unconfined_workspace_tool_is_not_harness_verified() {
        assert!(!harness_verified(true, false, true));
        assert!(!harness_verified(false, false, true));
        assert!(!harness_verified(false, false, false));
        assert!(harness_verified(true, false, false));
        assert!(harness_verified(false, true, true));
        assert!(verified(&Basis::HarnessVerified));
    }

    /// The lifted role is the clamped role when the run is not lifted.
    #[test]
    fn the_lifted_role_is_the_role_of_an_unlifted_run() {
        for scope in [ToolEffect::Internal, ToolEffect::Write] {
            for class in CLASSES {
                for flags in 0..8_u8 {
                    let (verified, confined, retriable) =
                        (flags & 1 != 0, flags & 2 != 0, flags & 4 != 0);
                    assert_eq!(
                        lifted_role(scope, class, verified, false, confined, retriable),
                        role(scope, class, verified, confined, retriable),
                    );
                }
            }
        }
        let held = lifted_role(
            ToolEffect::Write,
            Reversibility::Residue,
            false,
            true,
            false,
            false,
        );
        assert_eq!(held, Role::C);
    }

    /// V24. The class of a token is its own until `valid_until`, then
    /// `Irreversible`. It never falls as time passes.
    #[test]
    fn the_class_at_a_time_never_falls() {
        for class in CLASSES {
            assert_eq!(rev_at(class, Some(10), 9), class);
            let late = rev_at(class, Some(10), 10);
            assert_eq!(late, clamp(class, false));
            assert_eq!(rev_at(class, None, 0), clamp(class, false));
            for t in -2..12 {
                assert!(rev_at(class, Some(10), t).rank() <= rev_at(class, Some(10), t + 1).rank());
            }
        }
    }
}
