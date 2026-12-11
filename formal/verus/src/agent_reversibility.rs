//! The gate of the reversibility axis is a monotone lattice rule
//! (issue #2986). Every unit matches `C* P? R*`, and a violation only
//! raises the phase (issue #2987).
//!
//! The copies below prove the kernel in
//! `crates/autumn-harvest-agent/src/reversibility/kernel.rs` and the class
//! rank in `crates/autumn-harvest-agent/src/reversibility/class.rs`. Each
//! copy equals its spec. The theorems state V1 to V6 of section 7 of
//! `docs/design/DESIGN-2972-0-types.md`, and V7 to V10 of section 7 of
//! `docs/design/DESIGN-2972-1-shadow.md`:
//!
//! - V1. The product of the scope ladder and the class chain is a lattice.
//!   Its order is antisymmetric and not total.
//! - V2. The gate is monotone in the scope, the class, the basis, an
//!   unknown tool, a missing waiver, an unattended task and an operator
//!   Deny. A waiver and `attended` lower only Ask to Allow, and `attended`
//!   only in the `Clean` and `Residue` rows. No modifier lowers Deny.
//! - V3. A `ReadOnly` scope above `Clean` gates as `Internal`. An unknown
//!   tool and an `Unknown` class gate as top, and no waiver lowers them.
//! - V4. The final rule is never laxer than any of its five terms.
//! - V5. Approval is the only boundary. After a step of a unit lands as P
//!   or R, or breaks its bound, each later shared step of that unit has
//!   bound R. A later step that lands as P breaks its bound. So a unit
//!   reads as `C* P? R*` at its outcome roles until it commits, and at its
//!   bound roles after. An app `retriable()` call is P. A waived
//!   `External` call that is not trusted R still asks after a pivot.
//! - V6. A violation only raises the phase. `Breached` asks for each
//!   shared step until a boundary. The cumulative count crosses every
//!   boundary, and a strike never lowers a count. The demotion clause of
//!   V6 moves to phase 1, which first stores a demotion.
//! - V7. The vocab clamp `emit` gives a known class inside the vocab. It
//!   is the least such class at or above a known true class. So an
//!   activity never records `Unknown` and never lowers a class
//!   (issue #2999, section 7 of `docs/design/DESIGN-2972-1-shadow.md`).
//! - The re-check `exceeds` of the tool-call activity passes a call at its
//!   bound. A call that passes stays at or below its bound cell. A wider
//!   live class never clears a refusal (issue #3000).
//! - The boundary decision `boundary`: an approval ends a unit exactly
//!   where the pivot rule asks. An `Edit` of a Local call ends none
//!   (issue #3003).
//! - V8. A missing or dropped follow-up seed gives `Committed`. An op end
//!   with a shared step gives at least `Committed` (`frozen`, `resumed`,
//!   issue #3004).
//! - V9. A durable-peer Ask is P and commits an `Open` unit, also with a
//!   read-only mandate. An `Internal` call that is not confined and not
//!   `HarnessVerified` is never Local. The receiver rule `receiver_refuses`
//!   holds exactly for a shared `Internal` call under a read-only mandate
//!   (issues #2994 and #3007).
//! - V10. A draw or a probe is speculative. It admits a call only with a
//!   `HarnessVerified` basis, the class `Clean` and a scope at or below
//!   `Internal`. Each admitted call is Local. The rule refuses each app
//!   tool, and it is monotone (`speculative_refuses`, issue #3008).
//! - The fan-out bound `fan_out_bound` is at most 1 under `Enforce` and
//!   under an `Unknown` mode. `Off` and `Shadow` keep the bound of the
//!   task (issue #3006).
//!
//! A unit is a run of `UnitStep` values with no boundary inside it. Each
//! step holds the inputs of `outcome_role` and `violated`, so the model
//! moves the phase as the kernel composes it. The model of a run is a
//! sequence of `UnitEvent` values. Continue-as-new carries the ledger as
//! it is, so it is no event.
//!
//! The kernel takes the basis as one bool: true for `HarnessVerified`. The
//! engine helpers `verified` and `role_of` read a `Basis`, which holds a
//! string, so they have no copy here. Their unit tests cover every basis.

use vstd::prelude::*;

verus! {

/// `crate::tool::ToolEffect`: who can see a change.
pub enum ToolEffect {
    ReadOnly,
    Internal,
    Write,
    External,
}

// The engine type is `Copy`. The guard bans `#[derive]`, so these impls say so.
impl Clone for ToolEffect {
    fn clone(&self) -> (r: Self)
        ensures
            r == *self,
    {
        *self
    }
}

impl Copy for ToolEffect {}

/// `crate::reversibility::Reversibility`: whether the harness can take a
/// change back. `Unknown` is the catch-all of the wire.
pub enum Reversibility {
    Clean,
    Residue,
    Irreversible,
    Unknown,
}

impl Clone for Reversibility {
    fn clone(&self) -> (r: Self)
        ensures
            r == *self,
    {
        *self
    }
}

impl Copy for Reversibility {}

/// `crate::reversibility::kernel::Gate`: the answer of a gate.
pub enum Gate {
    Allow,
    Ask,
    Deny,
}

impl Clone for Gate {
    fn clone(&self) -> (r: Self)
        ensures
            r == *self,
    {
        *self
    }
}

impl Copy for Gate {}

/// `crate::reversibility::kernel::Cell`: one cell of the policy table.
pub struct Cell {
    pub scope: ToolEffect,
    pub class: Reversibility,
}

impl Clone for Cell {
    fn clone(&self) -> (r: Self)
        ensures
            r == *self,
    {
        *self
    }
}

impl Copy for Cell {}

/// `crate::reversibility::kernel::Gated`: the cell that gates a call.
pub enum Gated {
    Known(Cell),
    Top,
}

impl Clone for Gated {
    fn clone(&self) -> (r: Self)
        ensures
            r == *self,
    {
        *self
    }
}

impl Copy for Gated {}

/// The rank of a class. `Unknown` is top.
pub open spec fn spec_class_rank(class: Reversibility) -> u8 {
    match class {
        Reversibility::Clean => 0,
        Reversibility::Residue => 1,
        Reversibility::Irreversible => 2,
        Reversibility::Unknown => 3,
    }
}

/// The rank of an answer: `Allow < Ask < Deny`.
pub open spec fn spec_gate_rank(gate: Gate) -> u8 {
    match gate {
        Gate::Allow => 0,
        Gate::Ask => 1,
        Gate::Deny => 2,
    }
}

/// The rank of a scope: `ReadOnly < Internal < Write < External`.
pub open spec fn spec_scope_rank(scope: ToolEffect) -> u8 {
    match scope {
        ToolEffect::ReadOnly => 0,
        ToolEffect::Internal => 1,
        ToolEffect::Write => 2,
        ToolEffect::External => 3,
    }
}

impl Reversibility {
    // mirror: crates/autumn-harvest-agent/src/reversibility/class.rs rank
    pub fn rank(self) -> (r: u8)
        ensures
            r == spec_class_rank(self),
    {
        match self {
            Self::Clean => 0,
            Self::Residue => 1,
            Self::Irreversible => 2,
            Self::Unknown => 3,
        }
    }
}

impl Gate {
    // mirror: crates/autumn-harvest-agent/src/reversibility/kernel.rs rank
    pub fn rank(self) -> (r: u8)
        ensures
            r == spec_gate_rank(self),
    {
        match self {
            Self::Allow => 0,
            Self::Ask => 1,
            Self::Deny => 2,
        }
    }
}

// mirror: crates/autumn-harvest-agent/src/reversibility/kernel.rs scope_rank
pub fn scope_rank(scope: ToolEffect) -> (r: u8)
    ensures
        r == spec_scope_rank(scope),
{
    match scope {
        ToolEffect::ReadOnly => 0,
        ToolEffect::Internal => 1,
        ToolEffect::Write => 2,
        ToolEffect::External => 3,
    }
}

/// The product order: each axis at or below its peer.
pub open spec fn spec_leq(a: Cell, b: Cell) -> bool {
    spec_scope_rank(a.scope) <= spec_scope_rank(b.scope) && spec_class_rank(a.class)
        <= spec_class_rank(b.class)
}

/// The wider scope and the more severe class.
pub open spec fn spec_join(a: Cell, b: Cell) -> Cell {
    Cell {
        scope: if spec_scope_rank(a.scope) >= spec_scope_rank(b.scope) {
            a.scope
        } else {
            b.scope
        },
        class: if spec_class_rank(a.class) >= spec_class_rank(b.class) {
            a.class
        } else {
            b.class
        },
    }
}

// mirror: crates/autumn-harvest-agent/src/reversibility/kernel.rs leq
pub fn leq(a: Cell, b: Cell) -> (r: bool)
    ensures
        r == spec_leq(a, b),
{
    scope_rank(a.scope) <= scope_rank(b.scope) && a.class.rank() <= b.class.rank()
}

// mirror: crates/autumn-harvest-agent/src/reversibility/kernel.rs join
pub fn join(a: Cell, b: Cell) -> (r: Cell)
    ensures
        r == spec_join(a, b),
{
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

/// The clamp until phase 3: a basis other than `HarnessVerified` raises a
/// known class to `Irreversible`. `Unknown` stays, because it is top.
pub open spec fn spec_clamp(class: Reversibility, verified: bool) -> Reversibility {
    if verified || class == Reversibility::Unknown {
        class
    } else {
        Reversibility::Irreversible
    }
}

// mirror: crates/autumn-harvest-agent/src/reversibility/kernel.rs clamp
pub fn clamp(class: Reversibility, verified: bool) -> (r: Reversibility)
    ensures
        r == spec_clamp(class, verified),
{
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

/// The gated cell: an unknown tool or class is top, and a `ReadOnly` scope
/// above `Clean` reads as `Internal`.
pub open spec fn spec_gated(
    scope: ToolEffect,
    class: Reversibility,
    verified: bool,
    registered: bool,
) -> Gated {
    let c = spec_clamp(class, verified);
    if !registered || c == Reversibility::Unknown {
        Gated::Top
    } else if scope == ToolEffect::ReadOnly && c != Reversibility::Clean {
        Gated::Known(Cell { scope: ToolEffect::Internal, class: c })
    } else {
        Gated::Known(Cell { scope, class: c })
    }
}

// mirror: crates/autumn-harvest-agent/src/reversibility/kernel.rs gated
pub fn gated(scope: ToolEffect, class: Reversibility, verified: bool, registered: bool) -> (r:
    Gated)
    ensures
        r == spec_gated(scope, class, verified, registered),
{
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

/// The policy table of section 1.4 of the hub. The n/a cells read as the
/// `Internal` column, and `Unknown` reads as the `Irreversible` row.
pub open spec fn spec_table(cell: Cell) -> Gate {
    match cell.class {
        Reversibility::Clean => if cell.scope == ToolEffect::External {
            Gate::Ask
        } else {
            Gate::Allow
        },
        Reversibility::Residue => if spec_scope_rank(cell.scope) <= 1 {
            Gate::Allow
        } else {
            Gate::Ask
        },
        Reversibility::Irreversible => Gate::Ask,
        Reversibility::Unknown => Gate::Ask,
    }
}

// mirror: crates/autumn-harvest-agent/src/reversibility/kernel.rs table
pub fn table(cell: Cell) -> (r: Gate)
    ensures
        r == spec_table(cell),
{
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

/// True when the gated cell is known and in the `Clean` or `Residue` row.
pub open spec fn spec_attendable(gated: Gated) -> bool {
    match gated {
        Gated::Known(cell) => cell.class == Reversibility::Clean || cell.class
            == Reversibility::Residue,
        Gated::Top => false,
    }
}

/// True when the gated cell is known, so a waiver can match it.
pub open spec fn spec_known(gated: Gated) -> bool {
    match gated {
        Gated::Known(_) => true,
        Gated::Top => false,
    }
}

/// Term 1 of the final rule: the table cell after the modifiers.
pub open spec fn spec_cell_gate(gated: Gated, unwaived: bool, unattended: bool, denied: bool) -> Gate {
    if denied {
        Gate::Deny
    } else {
        match gated {
            Gated::Top => Gate::Ask,
            Gated::Known(cell) => if spec_table(cell) == Gate::Ask && (!unwaived || (!unattended
                && spec_attendable(gated))) {
                Gate::Allow
            } else {
                spec_table(cell)
            },
        }
    }
}

// mirror: crates/autumn-harvest-agent/src/reversibility/kernel.rs cell_gate
pub fn cell_gate(gated: Gated, unwaived: bool, unattended: bool, denied: bool) -> (r: Gate)
    ensures
        r == spec_cell_gate(gated, unwaived, unattended, denied),
{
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
                    if lowered {
                        Gate::Allow
                    } else {
                        Gate::Ask
                    }
                }
            },
        }
    }
}

/// The stricter of two answers.
pub open spec fn spec_stricter(a: Gate, b: Gate) -> Gate {
    if spec_gate_rank(a) >= spec_gate_rank(b) {
        a
    } else {
        b
    }
}

// mirror: crates/autumn-harvest-agent/src/reversibility/kernel.rs stricter
pub fn stricter(a: Gate, b: Gate) -> (r: Gate)
    ensures
        r == spec_stricter(a, b),
{
    if a.rank() >= b.rank() {
        a
    } else {
        b
    }
}

/// The final rule: the strictest of the five terms.
pub open spec fn spec_final_gate(cell: Gate, app: Gate, speculative: Gate, pivot: Gate, pending: Gate) -> Gate {
    spec_stricter(
        spec_stricter(spec_stricter(spec_stricter(cell, app), speculative), pivot),
        pending,
    )
}

// mirror: crates/autumn-harvest-agent/src/reversibility/kernel.rs final_gate
pub fn final_gate(cell: Gate, app: Gate, speculative: Gate, pivot: Gate, pending: Gate) -> (r: Gate)
    ensures
        r == spec_final_gate(cell, app, speculative, pivot, pending),
{
    let strict = stricter(stricter(cell, app), speculative);
    stricter(stricter(strict, pivot), pending)
}

/// The whole gate of one call: the gated cell, then the modifiers.
pub open spec fn spec_gate(
    scope: ToolEffect,
    class: Reversibility,
    verified: bool,
    registered: bool,
    unwaived: bool,
    unattended: bool,
    denied: bool,
) -> Gate {
    spec_cell_gate(spec_gated(scope, class, verified, registered), unwaived, unattended, denied)
}

/// V1. The product order is a partial order: reflexive, antisymmetric and
/// transitive.
pub proof fn theorem_the_product_order_is_a_partial_order(a: Cell, b: Cell, c: Cell)
    ensures
        spec_leq(a, a),
        spec_leq(a, b) && spec_leq(b, a) ==> a == b,
        spec_leq(a, b) && spec_leq(b, c) ==> spec_leq(a, c),
{
}

/// V1. The join is the least upper bound, so the order is a lattice.
pub proof fn theorem_the_join_is_the_least_upper_bound(a: Cell, b: Cell, c: Cell)
    ensures
        spec_leq(a, spec_join(a, b)),
        spec_leq(b, spec_join(a, b)),
        spec_leq(a, c) && spec_leq(b, c) ==> spec_leq(spec_join(a, b), c),
        spec_join(a, b) == spec_join(b, a),
{
}

/// V1. The order is not total: a narrow irreversible cell and a wide clean
/// cell do not compare.
pub proof fn theorem_the_product_order_is_not_total()
    ensures
        !spec_leq(
            Cell { scope: ToolEffect::ReadOnly, class: Reversibility::Irreversible },
            Cell { scope: ToolEffect::External, class: Reversibility::Clean },
        ),
        !spec_leq(
            Cell { scope: ToolEffect::External, class: Reversibility::Clean },
            Cell { scope: ToolEffect::ReadOnly, class: Reversibility::Irreversible },
        ),
{
}

/// V1. `(External, Irreversible)` is above each cell with a known class.
pub proof fn theorem_the_top_cell_bounds_every_known_cell(a: Cell)
    requires
        a.class != Reversibility::Unknown,
    ensures
        spec_leq(a, Cell { scope: ToolEffect::External, class: Reversibility::Irreversible }),
{
}

/// V2. A wider or more severe cell never gets a laxer table answer.
pub proof fn theorem_the_table_is_monotone(a: Cell, b: Cell)
    requires
        spec_leq(a, b),
    ensures
        spec_gate_rank(spec_table(a)) <= spec_gate_rank(spec_table(b)),
{
}

/// V2. The gate is monotone in every input. A wider scope, a more severe
/// class and a less trusted basis never give a laxer answer. An unknown
/// tool, a missing waiver, an unattended task and an operator Deny never
/// give one either.
pub proof fn theorem_the_gate_is_monotone(
    s1: ToolEffect,
    c1: Reversibility,
    v1: bool,
    r1: bool,
    u1: bool,
    a1: bool,
    d1: bool,
    s2: ToolEffect,
    c2: Reversibility,
    v2: bool,
    r2: bool,
    u2: bool,
    a2: bool,
    d2: bool,
)
    requires
        spec_scope_rank(s1) <= spec_scope_rank(s2),
        spec_class_rank(c1) <= spec_class_rank(c2),
        v2 ==> v1,
        r2 ==> r1,
        u1 ==> u2,
        a1 ==> a2,
        d1 ==> d2,
    ensures
        spec_gate_rank(spec_gate(s1, c1, v1, r1, u1, a1, d1)) <= spec_gate_rank(
            spec_gate(s2, c2, v2, r2, u2, a2, d2),
        ),
{
}

/// V2. A waiver changes an answer only from Ask to Allow, and only on a
/// known cell. So it lowers its own gated cell and nothing else.
pub proof fn theorem_a_waiver_lowers_only_ask_to_allow(
    gated: Gated,
    unattended: bool,
    denied: bool,
)
    ensures
        spec_cell_gate(gated, false, unattended, denied) == spec_cell_gate(
            gated,
            true,
            unattended,
            denied,
        ) || (spec_cell_gate(gated, true, unattended, denied) == Gate::Ask && spec_cell_gate(
            gated,
            false,
            unattended,
            denied,
        ) == Gate::Allow && spec_known(gated)),
{
}

/// V2. `attended` changes an answer only from Ask to Allow, and only in the
/// `Clean` and `Residue` rows.
pub proof fn theorem_attended_lowers_only_ask_to_allow_in_two_rows(
    gated: Gated,
    unwaived: bool,
    denied: bool,
)
    ensures
        spec_cell_gate(gated, unwaived, false, denied) == spec_cell_gate(
            gated,
            unwaived,
            true,
            denied,
        ) || (spec_cell_gate(gated, unwaived, true, denied) == Gate::Ask && spec_cell_gate(
            gated,
            unwaived,
            false,
            denied,
        ) == Gate::Allow && spec_attendable(gated)),
{
}

/// V2. No modifier lowers Deny. An operator Deny is absolute, and a Deny
/// with no waiver and no attendance stays Deny under both.
pub proof fn theorem_no_modifier_lowers_deny(
    gated: Gated,
    unwaived: bool,
    unattended: bool,
    denied: bool,
)
    ensures
        spec_cell_gate(gated, unwaived, unattended, true) == Gate::Deny,
        spec_cell_gate(gated, true, true, denied) == Gate::Deny ==> spec_cell_gate(
            gated,
            unwaived,
            unattended,
            denied,
        ) == Gate::Deny,
{
}

/// V3. A `ReadOnly` scope above `Clean`, after the clamp, gates as
/// `Internal`. No known gated cell holds that contradiction or an
/// `Unknown` class.
pub proof fn theorem_read_only_above_clean_gates_as_internal(
    scope: ToolEffect,
    class: Reversibility,
    verified: bool,
    registered: bool,
)
    ensures
        spec_clamp(class, verified) != Reversibility::Clean ==> spec_gated(
            ToolEffect::ReadOnly,
            class,
            verified,
            registered,
        ) == spec_gated(ToolEffect::Internal, class, verified, registered),
        (match spec_gated(scope, class, verified, registered) {
            Gated::Known(cell) => cell.class != Reversibility::Unknown && (cell.scope
                != ToolEffect::ReadOnly || cell.class == Reversibility::Clean),
            Gated::Top => true,
        }),
{
}

/// V3. An unknown tool and an `Unknown` class gate as top. Top answers as
/// the unmodified top cell, so no waiver and no attendance lowers it.
pub proof fn theorem_unknown_gates_as_top(
    scope: ToolEffect,
    class: Reversibility,
    verified: bool,
    registered: bool,
    unwaived: bool,
    unattended: bool,
    denied: bool,
)
    requires
        !registered || class == Reversibility::Unknown,
    ensures
        spec_gated(scope, class, verified, registered) == Gated::Top,
        spec_cell_gate(Gated::Top, unwaived, unattended, denied) == spec_cell_gate(
            Gated::Known(Cell { scope: ToolEffect::External, class: Reversibility::Irreversible }),
            true,
            true,
            denied,
        ),
{
}

/// V3. Top is at or above the answer of every gated cell under the same
/// operator Deny, whatever the waivers and the attendance of either.
pub proof fn theorem_top_bounds_every_gate(
    gated: Gated,
    unwaived: bool,
    unattended: bool,
    top_unwaived: bool,
    top_unattended: bool,
    denied: bool,
)
    ensures
        spec_gate_rank(spec_cell_gate(gated, unwaived, unattended, denied)) <= spec_gate_rank(
            spec_cell_gate(Gated::Top, top_unwaived, top_unattended, denied),
        ),
{
}

/// V4. The final rule is never laxer than any term, and it is one of them.
pub proof fn theorem_the_final_rule_is_never_laxer_than_a_term(
    cell: Gate,
    app: Gate,
    speculative: Gate,
    pivot: Gate,
    pending: Gate,
)
    ensures
        spec_gate_rank(cell) <= spec_gate_rank(spec_final_gate(cell, app, speculative, pivot, pending)),
        spec_gate_rank(app) <= spec_gate_rank(spec_final_gate(cell, app, speculative, pivot, pending)),
        spec_gate_rank(speculative) <= spec_gate_rank(
            spec_final_gate(cell, app, speculative, pivot, pending),
        ),
        spec_gate_rank(pivot) <= spec_gate_rank(spec_final_gate(cell, app, speculative, pivot, pending)),
        spec_gate_rank(pending) <= spec_gate_rank(
            spec_final_gate(cell, app, speculative, pivot, pending),
        ),
        ({
            let r = spec_final_gate(cell, app, speculative, pivot, pending);
            r == cell || r == app || r == speculative || r == pivot || r == pending
        }),
{
}


/// The vocab of a class. Each phase 0 class has vocab index 1.
/// `Irreversible` is inside every vocab, and `Unknown` is inside none.
pub open spec fn spec_inside(class: Reversibility, vocab: u32) -> bool {
    match class {
        Reversibility::Clean | Reversibility::Residue => vocab >= 1,
        Reversibility::Irreversible => true,
        Reversibility::Unknown => false,
    }
}

// mirror: crates/autumn-harvest-agent/src/reversibility/kernel.rs inside
pub fn inside(class: Reversibility, vocab: u32) -> (r: bool)
    ensures
        r == spec_inside(class, vocab),
{
    match class {
        Reversibility::Clean | Reversibility::Residue => vocab >= 1,
        Reversibility::Irreversible => true,
        Reversibility::Unknown => false,
    }
}

/// The vocab clamp: a class inside the vocab stays, and any other class
/// becomes the least known class above it inside the vocab.
pub open spec fn spec_emit(class: Reversibility, vocab: u32) -> Reversibility {
    if spec_inside(class, vocab) {
        class
    } else if class == Reversibility::Clean && spec_inside(Reversibility::Residue, vocab) {
        Reversibility::Residue
    } else {
        Reversibility::Irreversible
    }
}

// mirror: crates/autumn-harvest-agent/src/reversibility/kernel.rs emit
pub fn emit(class: Reversibility, vocab: u32) -> (r: Reversibility)
    ensures
        r == spec_emit(class, vocab),
{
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

/// V7. An emitted class is known and inside the vocab. It is at least a
/// known true class, and a class inside the vocab stays as it is. `Unknown`
/// emits as `Irreversible`, and a second clamp changes nothing.
pub proof fn theorem_an_emitted_class_is_inside_the_vocab_and_at_least_the_true_class(
    class: Reversibility,
    vocab: u32,
)
    ensures
        spec_emit(class, vocab) != Reversibility::Unknown,
        spec_inside(spec_emit(class, vocab), vocab),
        class != Reversibility::Unknown ==> spec_class_rank(class) <= spec_class_rank(
            spec_emit(class, vocab),
        ),
        spec_inside(class, vocab) ==> spec_emit(class, vocab) == class,
        class == Reversibility::Unknown ==> spec_emit(class, vocab) == Reversibility::Irreversible,
        spec_emit(spec_emit(class, vocab), vocab) == spec_emit(class, vocab),
{
}

/// V7. The clamp gives the least known class above the true class inside
/// the vocab. So it raises a class no further than it must.
pub proof fn theorem_emit_raises_a_class_no_further_than_it_must(
    class: Reversibility,
    other: Reversibility,
    vocab: u32,
)
    requires
        class != Reversibility::Unknown,
        other != Reversibility::Unknown,
        spec_inside(other, vocab),
        spec_class_rank(class) <= spec_class_rank(other),
    ensures
        spec_class_rank(spec_emit(class, vocab)) <= spec_class_rank(other),
{
}

/// V7. The clamp is monotone, so it keeps the order of two classes.
pub proof fn theorem_emit_is_monotone(a: Reversibility, b: Reversibility, vocab: u32)
    requires
        spec_class_rank(a) <= spec_class_rank(b),
    ensures
        spec_class_rank(spec_emit(a, vocab)) <= spec_class_rank(spec_emit(b, vocab)),
{
}

/// The re-check of the tool-call activity (issue #3000). The live cell
/// must be at or below the bound cell. A bound with R eligibility needs a
/// live call with it.
pub open spec fn spec_exceeds(
    live: Cell,
    live_retriable: bool,
    bound: Cell,
    bound_retriable: bool,
) -> bool {
    !spec_leq(live, bound) || (bound_retriable && !live_retriable)
}

// mirror: crates/autumn-harvest-agent/src/reversibility/kernel.rs exceeds
pub fn exceeds(live: Cell, live_retriable: bool, bound: Cell, bound_retriable: bool) -> (r: bool)
    ensures
        r == spec_exceeds(live, live_retriable, bound, bound_retriable),
{
    !leq(live, bound) || (bound_retriable && !live_retriable)
}

/// The re-check passes a call at its bound. A call that passes runs at or
/// below its bound cell, and keeps the R eligibility of its bound.
pub proof fn theorem_a_call_that_passes_the_recheck_stays_within_its_bound(
    live: Cell,
    live_retriable: bool,
    bound: Cell,
    bound_retriable: bool,
)
    ensures
        !spec_exceeds(live, live_retriable, live, live_retriable),
        !spec_exceeds(live, live_retriable, bound, bound_retriable) ==> spec_leq(live, bound),
        !spec_exceeds(live, live_retriable, bound, bound_retriable) && bound_retriable
            ==> live_retriable,
{
}

/// A wider live cell, or a live call that lost its R eligibility, never
/// clears a refusal of the re-check.
pub proof fn theorem_the_recheck_is_monotone_in_the_live_class(
    a: Cell,
    a_retriable: bool,
    b: Cell,
    b_retriable: bool,
    bound: Cell,
    bound_retriable: bool,
)
    requires
        spec_leq(a, b),
        b_retriable ==> a_retriable,
        spec_exceeds(a, a_retriable, bound, bound_retriable),
    ensures
        spec_exceeds(b, b_retriable, bound, bound_retriable),
{
}

/// `crate::reversibility::Role`: the role of a call in its unit.
pub enum Role {
    Local,
    C,
    R,
    P,
}

impl Clone for Role {
    fn clone(&self) -> (r: Self)
        ensures
            r == *self,
    {
        *self
    }
}

impl Copy for Role {}

/// `crate::reversibility::Phase`: the phase of a unit.
pub enum Phase {
    Open,
    Committed,
    Breached,
}

impl Clone for Phase {
    fn clone(&self) -> (r: Self)
        ensures
            r == *self,
    {
        *self
    }
}

impl Copy for Phase {}

/// `crate::reversibility::kernel::Landed`: what an outcome says about an
/// effect.
pub enum Landed {
    Nothing,
    Effect,
    Unknown,
}

impl Clone for Landed {
    fn clone(&self) -> (r: Self)
        ensures
            r == *self,
    {
        *self
    }
}

impl Copy for Landed {}

/// `crate::reversibility::kernel::Ledger`: the pivot state of a run.
pub struct Ledger {
    pub seq: u32,
    pub phase: Phase,
    pub violations: u32,
}

impl Clone for Ledger {
    fn clone(&self) -> (r: Self)
        ensures
            r == *self,
    {
        *self
    }
}

impl Copy for Ledger {}

/// The rank of a role: `Local < C < R < P`.
pub open spec fn spec_role_rank(role: Role) -> u8 {
    match role {
        Role::Local => 0,
        Role::C => 1,
        Role::R => 2,
        Role::P => 3,
    }
}

/// The rank of a phase: `Open < Committed < Breached`.
pub open spec fn spec_phase_rank(phase: Phase) -> u8 {
    match phase {
        Phase::Open => 0,
        Phase::Committed => 1,
        Phase::Breached => 2,
    }
}

// mirror: crates/autumn-harvest-agent/src/reversibility/kernel.rs role_rank
pub fn role_rank(role: Role) -> (r: u8)
    ensures
        r == spec_role_rank(role),
{
    match role {
        Role::Local => 0,
        Role::C => 1,
        Role::R => 2,
        Role::P => 3,
    }
}

// mirror: crates/autumn-harvest-agent/src/reversibility/kernel.rs phase_rank
pub fn phase_rank(phase: Phase) -> (r: u8)
    ensures
        r == spec_phase_rank(phase),
{
    match phase {
        Phase::Open => 0,
        Phase::Committed => 1,
        Phase::Breached => 2,
    }
}

/// The recorded R flag: a listed built-in that declares it.
pub open spec fn spec_trusted_retriable(listed: bool, declared: bool) -> bool {
    listed && declared
}

// mirror: crates/autumn-harvest-agent/src/reversibility/kernel.rs trusted_retriable
pub fn trusted_retriable(listed: bool, declared: bool) -> (r: bool)
    ensures
        r == spec_trusted_retriable(listed, declared),
{
    listed && declared
}

/// True when a scope at or below `Internal` is confined or verified.
pub open spec fn spec_local(scope: ToolEffect, verified: bool, confined: bool) -> bool {
    spec_scope_rank(scope) <= 1 && (confined || verified)
}

/// The roles table of section 1.5 of the hub, after the clamp.
pub open spec fn spec_role(
    scope: ToolEffect,
    class: Reversibility,
    verified: bool,
    confined: bool,
    retriable: bool,
) -> Role {
    let c = spec_clamp(class, verified);
    if c == Reversibility::Unknown {
        Role::P
    } else if spec_local(scope, verified, confined) {
        Role::Local
    } else if c == Reversibility::Clean || c == Reversibility::Residue {
        Role::C
    } else if retriable {
        Role::R
    } else {
        Role::P
    }
}

// mirror: crates/autumn-harvest-agent/src/reversibility/kernel.rs role
pub fn role(
    scope: ToolEffect,
    class: Reversibility,
    verified: bool,
    confined: bool,
    retriable: bool,
) -> (r: Role)
    ensures
        r == spec_role(scope, class, verified, confined, retriable),
{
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

/// True for a role under the pivot rule.
pub open spec fn spec_shared(role: Role) -> bool {
    role != Role::Local
}

/// True for a role that commits an open unit.
pub open spec fn spec_pivotal(role: Role) -> bool {
    role == Role::P || role == Role::R
}

/// The phase machine of section 1.5 of the hub.
pub open spec fn spec_pivot_gate(phase: Phase, role: Role) -> Gate {
    if !spec_shared(role) || phase == Phase::Open {
        Gate::Allow
    } else if phase == Phase::Committed && role == Role::R {
        Gate::Allow
    } else {
        Gate::Ask
    }
}

// mirror: crates/autumn-harvest-agent/src/reversibility/kernel.rs pivot_gate
pub fn pivot_gate(phase: Phase, role: Role) -> (r: Gate)
    ensures
        r == spec_pivot_gate(phase, role),
{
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

/// An approval ends its unit only where the pivot rule asks (issue #3003).
pub open spec fn spec_boundary(phase: Phase, role: Role, approved: bool) -> bool {
    approved && spec_pivot_gate(phase, role) == Gate::Ask
}

// mirror: crates/autumn-harvest-agent/src/reversibility/kernel.rs boundary
pub fn boundary(phase: Phase, role: Role, approved: bool) -> (r: bool)
    ensures
        r == spec_boundary(phase, role, approved),
{
    approved && pivot_gate(phase, role).rank() == Gate::Ask.rank()
}

/// The boundary decision. A person's approval, an `Edit` included, ends a
/// unit for a C or a P call in `Committed` and for each shared call in
/// `Breached`. It never ends one for a Local call or in an `Open` unit.
/// With no approval no unit ends.
pub proof fn theorem_an_approval_is_a_boundary_exactly_where_the_pivot_rule_asks(
    phase: Phase,
    role: Role,
    approved: bool,
)
    ensures
        spec_boundary(phase, role, approved) <==> (approved && spec_pivot_gate(phase, role)
            == Gate::Ask),
        !spec_boundary(phase, role, false),
        !spec_boundary(phase, Role::Local, approved),
        !spec_boundary(Phase::Open, role, approved),
        spec_boundary(Phase::Committed, Role::C, true),
        spec_boundary(Phase::Committed, Role::P, true),
        !spec_boundary(Phase::Committed, Role::R, approved),
        spec_shared(role) ==> spec_boundary(Phase::Breached, role, true),
{
}

/// A P or an R step commits an open unit. No step lowers the phase.
pub open spec fn spec_advance(phase: Phase, role: Role) -> Phase {
    if spec_pivotal(role) && phase == Phase::Open {
        Phase::Committed
    } else {
        phase
    }
}

// mirror: crates/autumn-harvest-agent/src/reversibility/kernel.rs advance
pub fn advance(phase: Phase, role: Role) -> (r: Phase)
    ensures
        r == spec_advance(phase, role),
{
    match role {
        Role::Local | Role::C => phase,
        Role::P | Role::R => match phase {
            Phase::Open | Phase::Committed => Phase::Committed,
            Phase::Breached => Phase::Breached,
        },
    }
}

/// The phase of the unit that an approved step opens.
pub open spec fn spec_opened(role: Role) -> Phase {
    if spec_pivotal(role) {
        Phase::Committed
    } else {
        Phase::Open
    }
}

// mirror: crates/autumn-harvest-agent/src/reversibility/kernel.rs opened
pub fn opened(role: Role) -> (r: Phase)
    ensures
        r == spec_opened(role),
{
    match role {
        Role::Local | Role::C => Phase::Open,
        Role::P | Role::R => Phase::Committed,
    }
}

/// The role of a call on its merged outcome.
pub open spec fn spec_outcome_role(
    landed: Landed,
    bound: Role,
    exec: Role,
    token: bool,
    verified: bool,
) -> Option<Role> {
    match landed {
        Landed::Nothing => None,
        Landed::Effect => if exec == Role::C && !token && !verified {
            Some(Role::P)
        } else {
            Some(exec)
        },
        Landed::Unknown => if bound == Role::Local {
            Some(Role::Local)
        } else if bound == Role::C && verified {
            Some(Role::C)
        } else {
            Some(Role::P)
        },
    }
}

// mirror: crates/autumn-harvest-agent/src/reversibility/kernel.rs outcome_role
pub fn outcome_role(landed: Landed, bound: Role, exec: Role, token: bool, verified: bool) -> (r:
    Option<Role>)
    ensures
        r == spec_outcome_role(landed, bound, exec, token, verified),
{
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

/// A violation: a role or a class above its bound, a class below
/// `Irreversible` with no undo, or a missing approval.
pub open spec fn spec_violated(
    bound: Role,
    actual: Role,
    bound_class: Reversibility,
    class: Reversibility,
    undo: bool,
    unapproved: bool,
) -> bool {
    spec_role_rank(actual) > spec_role_rank(bound) || spec_class_rank(class) > spec_class_rank(
        bound_class,
    ) || (spec_class_rank(class) < 2 && !undo) || unapproved
}

// mirror: crates/autumn-harvest-agent/src/reversibility/kernel.rs violated
pub fn violated(
    bound: Role,
    actual: Role,
    bound_class: Reversibility,
    class: Reversibility,
    undo: bool,
    unapproved: bool,
) -> (r: bool)
    ensures
        r == spec_violated(bound, actual, bound_class, class, undo, unapproved),
{
    role_rank(actual) > role_rank(bound)
        || class.rank() > bound_class.rank()
        || (class.rank() < 2 && !undo)
        || unapproved
}

/// The violation step: `Open` to `Committed`, and any other phase to
/// `Breached`.
pub open spec fn spec_violate(phase: Phase) -> Phase {
    if phase == Phase::Open {
        Phase::Committed
    } else {
        Phase::Breached
    }
}

// mirror: crates/autumn-harvest-agent/src/reversibility/kernel.rs violate
pub fn violate(phase: Phase) -> (r: Phase)
    ensures
        r == spec_violate(phase),
{
    match phase {
        Phase::Open => Phase::Committed,
        Phase::Committed | Phase::Breached => Phase::Breached,
    }
}

/// The outcome step, then the violation step.
pub open spec fn spec_settle(phase: Phase, role: Option<Role>, violation: bool) -> Phase {
    let moved = match role {
        Some(r) => spec_advance(phase, r),
        None => phase,
    };
    if violation {
        spec_violate(moved)
    } else {
        moved
    }
}

// mirror: crates/autumn-harvest-agent/src/reversibility/kernel.rs settle
pub fn settle(phase: Phase, role: Option<Role>, violation: bool) -> (r: Phase)
    ensures
        r == spec_settle(phase, role, violation),
{
    let moved = match role {
        Some(role) => advance(phase, role),
        None => phase,
    };
    if violation {
        violate(moved)
    } else {
        moved
    }
}

/// A saturating count of violations.
pub open spec fn spec_strike(count: u32, violation: bool) -> u32 {
    if violation && count < u32::MAX {
        (count + 1) as u32
    } else {
        count
    }
}

// mirror: crates/autumn-harvest-agent/src/reversibility/kernel.rs strike
pub fn strike(count: u32, violation: bool) -> (r: u32)
    ensures
        r == spec_strike(count, violation),
{
    if violation && count < u32::MAX {
        count + 1
    } else {
        count
    }
}

/// The ledger after the outcome of a call.
pub open spec fn spec_record(ledger: Ledger, role: Option<Role>, violation: bool) -> Ledger {
    Ledger {
        seq: ledger.seq,
        phase: spec_settle(ledger.phase, role, violation),
        violations: spec_strike(ledger.violations, violation),
    }
}

// mirror: crates/autumn-harvest-agent/src/reversibility/kernel.rs record
pub fn record(ledger: Ledger, role: Option<Role>, violation: bool) -> (r: Ledger)
    ensures
        r == spec_record(ledger, role, violation),
{
    Ledger {
        seq: ledger.seq,
        phase: settle(ledger.phase, role, violation),
        violations: strike(ledger.violations, violation),
    }
}

/// The ledger at a unit boundary. Only the phase and the sequence number
/// change.
pub open spec fn spec_open_unit(ledger: Ledger, phase: Phase) -> Ledger {
    Ledger { seq: spec_strike(ledger.seq, true), phase, violations: ledger.violations }
}

// mirror: crates/autumn-harvest-agent/src/reversibility/kernel.rs open_unit
pub fn open_unit(ledger: Ledger, phase: Phase) -> (r: Ledger)
    ensures
        r == spec_open_unit(ledger, phase),
{
    Ledger {
        seq: strike(ledger.seq, true),
        phase,
        violations: ledger.violations,
    }
}

/// The phase of a follow-up seed at an op end. A shared step makes an
/// open unit committed. No op end lowers the phase.
pub open spec fn spec_frozen(phase: Phase, shared_steps: u32) -> Phase {
    if phase == Phase::Open && shared_steps > 0 {
        Phase::Committed
    } else {
        phase
    }
}

// mirror: crates/autumn-harvest-agent/src/reversibility/kernel.rs frozen
pub fn frozen(phase: Phase, shared_steps: u32) -> (r: Phase)
    ensures
        r == spec_frozen(phase, shared_steps),
{
    match phase {
        Phase::Open if shared_steps > 0 => Phase::Committed,
        Phase::Open | Phase::Committed | Phase::Breached => phase,
    }
}

/// The phase that a follow-up op starts with. A missing seed is
/// committed.
pub open spec fn spec_resumed(seed: Option<Phase>) -> Phase {
    match seed {
        Some(phase) => phase,
        None => Phase::Committed,
    }
}

// mirror: crates/autumn-harvest-agent/src/reversibility/kernel.rs resumed
pub fn resumed(seed: Option<Phase>) -> (r: Phase)
    ensures
        r == spec_resumed(seed),
{
    match seed {
        Some(phase) => phase,
        None => Phase::Committed,
    }
}

/// V8. A missing or dropped seed gives `Committed`. An op end with a
/// shared step gives at least `Committed`, and no op end lowers the phase.
/// So a follow-up after a pivot gets no fresh pivot budget. Its first C or
/// P step asks, as the same step would ask in the unit that booked it.
pub proof fn theorem_a_followup_after_a_pivot_starts_committed(
    phase: Phase,
    shared_steps: u32,
    role: Role,
)
    ensures
        spec_resumed(None) == Phase::Committed,
        spec_resumed(Some(phase)) == phase,
        spec_phase_rank(spec_frozen(phase, shared_steps)) >= spec_phase_rank(phase),
        shared_steps > 0 ==> spec_phase_rank(spec_frozen(phase, shared_steps)) >= spec_phase_rank(
            Phase::Committed,
        ),
        shared_steps == 0 ==> spec_frozen(phase, shared_steps) == phase,
        spec_gate_rank(spec_pivot_gate(phase, role)) <= spec_gate_rank(
            spec_pivot_gate(spec_resumed(Some(spec_frozen(phase, shared_steps))), role),
        ),
        phase != Phase::Breached ==> spec_gate_rank(spec_pivot_gate(phase, role))
            <= spec_gate_rank(spec_pivot_gate(spec_resumed(None), role)),
        shared_steps > 0 && spec_shared(role) && role != Role::R ==> spec_pivot_gate(
            spec_resumed(Some(spec_frozen(phase, shared_steps))),
            role,
        ) == Gate::Ask,
{
}

/// The receiver rule: a read-only mandate refuses each shared `Internal`
/// call.
pub open spec fn spec_receiver_refuses(read_only_mandate: bool, scope: ToolEffect, role: Role) -> bool {
    read_only_mandate && scope == ToolEffect::Internal && role != Role::Local
}

// mirror: crates/autumn-harvest-agent/src/reversibility/kernel.rs receiver_refuses
pub fn receiver_refuses(read_only_mandate: bool, scope: ToolEffect, role: Role) -> (r: bool)
    ensures
        r == spec_receiver_refuses(read_only_mandate, scope, role),
{
    read_only_mandate && scope_rank(scope) == 1 && role_rank(role) > 0
}

/// V9. A durable-peer Ask is the declared call `(Internal, Irreversible)`
/// with no trusted R flag. So its role is P, also with a read-only mandate.
/// It commits an `Open` unit whether its send lands an effect or an
/// unknown outcome, and it breaks no bound of its own.
pub proof fn theorem_a_durable_peer_ask_commits_its_unit(landed: Landed)
    requires
        landed != Landed::Nothing,
    ensures
        spec_role(ToolEffect::Internal, Reversibility::Irreversible, false, false, false)
            == Role::P,
        spec_outcome_role(landed, Role::P, Role::P, false, false) == Some(Role::P),
        !spec_violated(
            Role::P,
            Role::P,
            Reversibility::Irreversible,
            Reversibility::Irreversible,
            false,
            false,
        ),
        spec_settle(Phase::Open, Some(Role::P), false) == Phase::Committed,
        spec_pivot_gate(Phase::Committed, Role::P) == Gate::Ask,
{
}

/// V9. An `Internal` call that is not confined and not `HarnessVerified` is
/// never Local, whatever its class and its retriable flag.
pub proof fn theorem_an_unverified_internal_call_is_never_local(
    class: Reversibility,
    retriable: bool,
)
    ensures
        spec_role(ToolEffect::Internal, class, false, false, retriable) != Role::Local,
{
}

/// V9. The receiver rule holds exactly when the mandate is read-only, the
/// recorded scope is `Internal` and the role is not Local (issue #2994).
/// So it refuses no Local call and no call of a run without a read-only
/// mandate. It refuses each unverified `Internal` call, and a durable-peer
/// Ask that a read-only receiver would forward.
pub proof fn theorem_the_receiver_rule_refuses_exactly_a_shared_internal_call(
    read_only_mandate: bool,
    scope: ToolEffect,
    role: Role,
    class: Reversibility,
    retriable: bool,
)
    ensures
        spec_receiver_refuses(read_only_mandate, scope, role) == (read_only_mandate && scope
            == ToolEffect::Internal && role != Role::Local),
        !spec_receiver_refuses(read_only_mandate, scope, Role::Local),
        !spec_receiver_refuses(false, scope, role),
        spec_receiver_refuses(
            true,
            ToolEffect::Internal,
            spec_role(ToolEffect::Internal, class, false, false, retriable),
        ),
        spec_receiver_refuses(
            true,
            ToolEffect::Internal,
            spec_role(ToolEffect::Internal, Reversibility::Irreversible, false, false, false),
        ),
{
}

/// The speculative rule of a draw or a probe (V10): a speculative run
/// refuses each call that the harness does not discard.
pub open spec fn spec_speculative_refuses(
    speculative: bool,
    scope: ToolEffect,
    class: Reversibility,
    verified: bool,
) -> bool {
    speculative && !(verified && spec_scope_rank(scope) <= 1 && class == Reversibility::Clean)
}

// mirror: crates/autumn-harvest-agent/src/reversibility/kernel.rs speculative_refuses
pub fn speculative_refuses(
    speculative: bool,
    scope: ToolEffect,
    class: Reversibility,
    verified: bool,
) -> (r: bool)
    ensures
        r == spec_speculative_refuses(speculative, scope, class, verified),
{
    speculative && !(verified && scope_rank(scope) <= 1 && class.rank() == 0)
}

/// V10. A speculative run admits a call only when its basis is
/// `HarnessVerified`, its class is `Clean` and its scope is at or below
/// `Internal`. Each admitted call is Local, so the harness discards it.
/// A run that is not speculative refuses no call (issue #3008).
pub proof fn theorem_a_speculative_run_passes_only_a_discarded_call(
    scope: ToolEffect,
    class: Reversibility,
    verified: bool,
    confined: bool,
    retriable: bool,
)
    ensures
        !spec_speculative_refuses(true, scope, class, verified) ==> (verified && class
            == Reversibility::Clean && spec_scope_rank(scope) <= 1 && spec_role(
            scope,
            class,
            verified,
            confined,
            retriable,
        ) == Role::Local),
        !spec_speculative_refuses(false, scope, class, verified),
{
}

/// V10. A speculative run refuses each call that is not `HarnessVerified`.
/// So it refuses each app tool: an app read, and an app workspace tool
/// that declares `Clean`. It also refuses a `ReadOnly` scope above `Clean`
/// and each scope above `Internal`, whatever the basis.
pub proof fn theorem_a_speculative_run_refuses_each_call_it_cannot_discard(
    scope: ToolEffect,
    class: Reversibility,
)
    ensures
        spec_speculative_refuses(true, scope, class, false),
        spec_speculative_refuses(true, ToolEffect::ReadOnly, Reversibility::Clean, false),
        spec_speculative_refuses(true, ToolEffect::Internal, Reversibility::Clean, false),
        class != Reversibility::Clean ==> spec_speculative_refuses(
            true,
            ToolEffect::ReadOnly,
            class,
            true,
        ),
        spec_speculative_refuses(true, ToolEffect::Write, class, true),
        spec_speculative_refuses(true, ToolEffect::External, class, true),
{
}

/// V10. The speculative rule is monotone. A wider scope, a higher class or
/// a basis that is not `HarnessVerified` never clears a refusal.
pub proof fn theorem_the_speculative_rule_is_monotone(
    speculative: bool,
    a_scope: ToolEffect,
    a_class: Reversibility,
    a_verified: bool,
    b_scope: ToolEffect,
    b_class: Reversibility,
    b_verified: bool,
)
    requires
        spec_speculative_refuses(speculative, a_scope, a_class, a_verified),
        spec_scope_rank(a_scope) <= spec_scope_rank(b_scope),
        spec_class_rank(a_class) <= spec_class_rank(b_class),
        b_verified ==> a_verified,
    ensures
        spec_speculative_refuses(speculative, b_scope, b_class, b_verified),
{
}

/// `crate::reversibility::RevMode`: the reversibility mode of a run.
/// `Unknown` is a mode of a newer release.
pub enum RevMode {
    Off,
    Shadow,
    Enforce,
    Unknown,
}

impl Clone for RevMode {
    fn clone(&self) -> (r: Self)
        ensures
            r == *self,
    {
        *self
    }
}

impl Copy for RevMode {}

/// The fan-out bound of a round under `mode`. `bound` is the
/// `parallel_children` bound of the task.
pub open spec fn spec_fan_out_bound(mode: RevMode, bound: u32) -> u32 {
    match mode {
        RevMode::Off | RevMode::Shadow => bound,
        RevMode::Enforce | RevMode::Unknown => if bound < 1 {
            bound
        } else {
            1
        },
    }
}

// mirror: crates/autumn-harvest-agent/src/reversibility/kernel.rs fan_out_bound
pub fn fan_out_bound(mode: RevMode, bound: u32) -> (r: u32)
    ensures
        r == spec_fan_out_bound(mode, bound),
{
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

/// Under `Enforce`, and under a mode of a newer release, a round fans out
/// to one child at most. Each delegation then runs inline on the shared
/// run tree, so the pivot rule gates each child call. The bound never
/// rises above the bound of the task. `Off` and `Shadow` keep the bound of
/// the task, so a run with no opt-in plans each round as before
/// (issue #3006).
pub proof fn theorem_enforce_fans_out_to_one_child_at_most(bound: u32)
    ensures
        spec_fan_out_bound(RevMode::Enforce, bound) <= 1,
        spec_fan_out_bound(RevMode::Unknown, bound) <= 1,
        spec_fan_out_bound(RevMode::Enforce, bound) <= bound,
        spec_fan_out_bound(RevMode::Unknown, bound) <= bound,
        spec_fan_out_bound(RevMode::Off, bound) == bound,
        spec_fan_out_bound(RevMode::Shadow, bound) == bound,
{
}

/// One step of a unit in the model, with the inputs of the kernel.
///
/// The gate reads `bound`. `executed` is the role of the execution class.
/// The phase moves on the outcome role that `spec_outcome_role` gives, so
/// it can sit below `bound`. `flagged` adds any other violation that a
/// caller finds.
pub struct UnitStep {
    pub bound: Role,
    pub landed: Landed,
    pub executed: Role,
    pub token: bool,
    pub verified: bool,
    pub bound_class: Reversibility,
    pub class: Reversibility,
    pub unapproved: bool,
    pub flagged: bool,
}

/// The role that a step takes on its outcome, or `None` with no effect.
pub open spec fn spec_step_role(step: UnitStep) -> Option<Role> {
    spec_outcome_role(step.landed, step.bound, step.executed, step.token, step.verified)
}

/// True when a step breaks its bound. The actual role is the outcome
/// role, and a token or a verified basis is the undo. A step with no
/// effect breaks its bound only when it ran without a needed approval.
pub open spec fn spec_step_violation(step: UnitStep) -> bool {
    step.flagged || match spec_step_role(step) {
        Some(actual) => spec_violated(
            step.bound,
            actual,
            step.bound_class,
            step.class,
            step.token || step.verified,
            step.unapproved,
        ),
        None => step.unapproved,
    }
}

/// True when a step lands as P or R, or breaks its bound.
pub open spec fn spec_commits(step: UnitStep) -> bool {
    spec_step_violation(step) || match spec_step_role(step) {
        Some(r) => spec_pivotal(r),
        None => false,
    }
}

/// The phase after one step: the kernel moves it on the outcome role and
/// the violation of the step.
pub open spec fn spec_after(phase: Phase, step: UnitStep) -> Phase {
    spec_settle(phase, spec_step_role(step), spec_step_violation(step))
}

/// The pivot rule allows each step in order, from `phase`, with no
/// boundary between them. The rule reads the bound role.
pub open spec fn spec_allows(phase: Phase, steps: Seq<UnitStep>) -> bool
    decreases steps.len(),
{
    if steps.len() == 0 {
        true
    } else {
        spec_pivot_gate(phase, steps[0].bound) == Gate::Allow && spec_allows(
            spec_after(phase, steps[0]),
            steps.drop_first(),
        )
    }
}

/// `C* P? R*`: after a step that lands as P or R, or breaks its bound,
/// each later shared step has bound R. So a unit reads as `C* P? R*` at
/// the outcome roles until it commits, and at the bound roles after.
pub open spec fn spec_unit_shape(steps: Seq<UnitStep>) -> bool {
    forall|i: int, j: int|
        #![trigger steps[i], steps[j]]
        0 <= i < j < steps.len() && spec_commits(steps[i]) && spec_shared(steps[j].bound)
            ==> steps[j].bound == Role::R
}

/// One pivot: after a step that lands as P or R, or breaks its bound, a
/// later step that lands as P breaks its bound.
pub open spec fn spec_one_pivot(steps: Seq<UnitStep>) -> bool {
    forall|i: int, j: int|
        #![trigger steps[i], steps[j]]
        0 <= i < j < steps.len() && spec_commits(steps[i]) && spec_step_role(steps[j]) == Some(
            Role::P,
        ) ==> spec_step_violation(steps[j])
}

/// Each shared step has bound R.
pub open spec fn spec_only_r(steps: Seq<UnitStep>) -> bool {
    forall|j: int|
        #![trigger steps[j]]
        0 <= j < steps.len() && spec_shared(steps[j].bound) ==> steps[j].bound == Role::R
}

/// Each step that lands as P breaks its bound.
pub open spec fn spec_p_breaks(steps: Seq<UnitStep>) -> bool {
    forall|j: int|
        #![trigger steps[j]]
        0 <= j < steps.len() && spec_step_role(steps[j]) == Some(Role::P) ==> spec_step_violation(
            steps[j],
        )
}

/// V5. A step that lands above its bound role breaks its bound.
pub proof fn theorem_a_step_above_its_bound_breaks_it(step: UnitStep, actual: Role)
    requires
        spec_step_role(step) == Some(actual),
        spec_role_rank(actual) > spec_role_rank(step.bound),
    ensures
        spec_step_violation(step),
{
}

/// The settle step never returns to `Open` from another phase, and a step
/// that commits leaves `Open`.
pub proof fn lemma_a_settled_phase_stays_past_open(phase: Phase, step: UnitStep)
    ensures
        phase != Phase::Open ==> spec_after(phase, step) != Phase::Open,
        spec_commits(step) ==> spec_after(phase, step) != Phase::Open,
{
}

/// Past `Open`, the pivot rule admits only a Local or an R bound. So a
/// step that it admits there and that lands as P breaks its bound.
pub proof fn lemma_a_late_p_breaks_its_bound(phase: Phase, step: UnitStep)
    requires
        phase != Phase::Open,
        spec_pivot_gate(phase, step.bound) == Gate::Allow,
    ensures
        step.bound == Role::Local || step.bound == Role::R,
        spec_step_role(step) == Some(Role::P) ==> spec_step_violation(step),
{
}

/// The steps that the pivot rule admits keep the shape and the one pivot.
/// From a phase past `Open`, each admitted shared step has bound R, and
/// each one that lands as P breaks its bound.
pub proof fn lemma_allowed_steps_keep_the_shape(phase: Phase, steps: Seq<UnitStep>)
    requires
        spec_allows(phase, steps),
    ensures
        spec_unit_shape(steps),
        spec_one_pivot(steps),
        phase != Phase::Open ==> spec_only_r(steps),
        phase != Phase::Open ==> spec_p_breaks(steps),
    decreases steps.len(),
{
    if steps.len() > 0 {
        let first = steps[0];
        let rest = steps.drop_first();
        let next = spec_after(phase, first);
        lemma_allowed_steps_keep_the_shape(next, rest);
        lemma_a_settled_phase_stays_past_open(phase, first);
        if phase != Phase::Open {
            lemma_a_late_p_breaks_its_bound(phase, first);
        }
        assert forall|i: int, j: int|
            #![trigger steps[i], steps[j]]
            0 <= i < j < steps.len() && spec_commits(steps[i]) && spec_shared(
                steps[j].bound,
            ) implies steps[j].bound == Role::R by {
            assert(steps[j] == rest[j - 1]);
            if i > 0 {
                assert(steps[i] == rest[i - 1]);
            }
        }
        assert forall|i: int, j: int|
            #![trigger steps[i], steps[j]]
            0 <= i < j < steps.len() && spec_commits(steps[i]) && spec_step_role(steps[j]) == Some(
                Role::P,
            ) implies spec_step_violation(steps[j]) by {
            assert(steps[j] == rest[j - 1]);
            if i > 0 {
                assert(steps[i] == rest[i - 1]);
            }
        }
        if phase != Phase::Open {
            assert forall|j: int|
                #![trigger steps[j]]
                0 <= j < steps.len() && spec_shared(steps[j].bound) implies steps[j].bound
                    == Role::R by {
                if j > 0 {
                    assert(steps[j] == rest[j - 1]);
                }
            }
            assert forall|j: int|
                #![trigger steps[j]]
                0 <= j < steps.len() && spec_step_role(steps[j]) == Some(Role::P) implies
                spec_step_violation(steps[j]) by {
                if j > 0 {
                    assert(steps[j] == rest[j - 1]);
                }
            }
        }
    }
}

/// V5. A unit that a fresh op opens starts `Open`. It keeps the shape and
/// the one pivot, whatever the outcomes and the violations of its steps.
pub proof fn theorem_a_fresh_unit_matches_the_shape(steps: Seq<UnitStep>)
    requires
        spec_allows(Phase::Open, steps),
    ensures
        spec_unit_shape(steps),
        spec_one_pivot(steps),
{
    lemma_allowed_steps_keep_the_shape(Phase::Open, steps);
}

/// V5. An approval opens a unit with the approved step first. That unit
/// also keeps the shape and the one pivot, so approval is the only
/// boundary needed.
pub proof fn theorem_an_approved_unit_matches_the_shape(first: UnitStep, rest: Seq<UnitStep>)
    requires
        spec_allows(spec_after(spec_opened(first.bound), first), rest),
    ensures
        spec_unit_shape(seq![first] + rest),
        spec_one_pivot(seq![first] + rest),
{
    let steps = seq![first] + rest;
    let next = spec_after(spec_opened(first.bound), first);
    lemma_allowed_steps_keep_the_shape(next, rest);
    lemma_a_settled_phase_stays_past_open(spec_opened(first.bound), first);
    assert(steps[0] == first);
    assert forall|i: int, j: int|
        #![trigger steps[i], steps[j]]
        0 <= i < j < steps.len() && spec_commits(steps[i]) && spec_shared(steps[j].bound)
            implies steps[j].bound == Role::R by {
        assert(steps[j] == rest[j - 1]);
        if i > 0 {
            assert(steps[i] == rest[i - 1]);
        }
    }
    assert forall|i: int, j: int|
        #![trigger steps[i], steps[j]]
        0 <= i < j < steps.len() && spec_commits(steps[i]) && spec_step_role(steps[j]) == Some(
            Role::P,
        ) implies spec_step_violation(steps[j]) by {
        assert(steps[j] == rest[j - 1]);
        if i > 0 {
            assert(steps[i] == rest[i - 1]);
        }
    }
}

/// V5. The pivot rule allows every role in an `Open` unit, and the
/// approved step starts its unit as a fresh step would.
pub proof fn theorem_an_approval_opens_a_unit_like_a_fresh_step(role: Role)
    ensures
        spec_pivot_gate(Phase::Open, role) == Gate::Allow,
        spec_opened(role) == spec_advance(Phase::Open, role),
{
}

/// V5. An app tool records no trusted R flag, no confinement and no
/// verified basis. So it is P, whatever it declares, `retriable()`
/// included.
pub proof fn theorem_an_app_retriable_call_is_a_pivot(
    scope: ToolEffect,
    class: Reversibility,
    declared: bool,
)
    ensures
        spec_role(scope, class, false, false, spec_trusted_retriable(false, declared)) == Role::P,
        spec_role(scope, Reversibility::Irreversible, false, false, spec_trusted_retriable(
            false,
            declared,
        )) == Role::P,
{
}

/// V5. An `External` call is never Local, so the pivot rule binds it.
pub proof fn theorem_a_call_of_the_widest_scope_is_shared(
    class: Reversibility,
    verified: bool,
    confined: bool,
    retriable: bool,
)
    ensures
        spec_shared(spec_role(ToolEffect::External, class, verified, confined, retriable)),
{
}

/// V5. A waived `External` call that is not trusted R still asks after a
/// pivot. The waiver lowers only the cell, and the final rule keeps the
/// pivot term.
pub proof fn theorem_a_waived_wide_call_after_a_pivot_asks(
    class: Reversibility,
    verified: bool,
    confined: bool,
    registered: bool,
    unattended: bool,
    denied: bool,
    app: Gate,
    speculative: Gate,
    pending: Gate,
    phase: Phase,
)
    requires
        phase != Phase::Open,
    ensures
        spec_gate_rank(
            spec_final_gate(
                spec_cell_gate(
                    spec_gated(ToolEffect::External, class, verified, registered),
                    false,
                    unattended,
                    denied,
                ),
                app,
                speculative,
                spec_pivot_gate(
                    phase,
                    spec_role(ToolEffect::External, class, verified, confined, false),
                ),
                pending,
            ),
        ) >= 1,
{
    let cell = spec_cell_gate(
        spec_gated(ToolEffect::External, class, verified, registered),
        false,
        unattended,
        denied,
    );
    let pivot = spec_pivot_gate(phase, spec_role(ToolEffect::External, class, verified, confined, false));
    assert(pivot == Gate::Ask);
    theorem_the_final_rule_is_never_laxer_than_a_term(cell, app, speculative, pivot, pending);
}

/// V6. A violation only raises the phase. The outcome step never lowers
/// it either.
pub proof fn theorem_a_violation_only_raises_the_phase(
    phase: Phase,
    role: Option<Role>,
    violation: bool,
)
    ensures
        spec_phase_rank(spec_violate(phase)) >= spec_phase_rank(phase),
        phase != Phase::Breached ==> spec_phase_rank(spec_violate(phase)) > spec_phase_rank(phase),
        spec_phase_rank(spec_settle(phase, role, violation)) >= spec_phase_rank(phase),
        violation ==> spec_phase_rank(spec_settle(phase, role, violation)) >= spec_phase_rank(
            spec_violate(phase),
        ),
{
}

/// V6. A higher phase never gives a laxer pivot rule.
pub proof fn theorem_the_pivot_rule_is_monotone_in_the_phase(a: Phase, b: Phase, role: Role)
    requires
        spec_phase_rank(a) <= spec_phase_rank(b),
    ensures
        spec_gate_rank(spec_pivot_gate(a, role)) <= spec_gate_rank(spec_pivot_gate(b, role)),
{
}

/// V6. `Breached` asks for each shared step, and no step leaves it. So
/// each step that runs before a boundary is Local.
pub proof fn theorem_breached_asks_until_a_boundary(steps: Seq<UnitStep>)
    requires
        spec_allows(Phase::Breached, steps),
    ensures
        forall|j: int| #![trigger steps[j]] 0 <= j < steps.len() ==> !spec_shared(steps[j].bound),
    decreases steps.len(),
{
    if steps.len() > 0 {
        let rest = steps.drop_first();
        assert(spec_after(Phase::Breached, steps[0]) == Phase::Breached);
        theorem_breached_asks_until_a_boundary(rest);
        assert forall|j: int| #![trigger steps[j]] 0 <= j < steps.len() implies !spec_shared(
            steps[j].bound,
        ) by {
            if j > 0 {
                assert(steps[j] == rest[j - 1]);
            }
        }
    }
}

/// One event of a run in the model: the outcome of a call, or a unit
/// boundary. A boundary is an approval, a new op or a follow-up op.
pub enum UnitEvent {
    Step { role: Option<Role>, violation: bool },
    Boundary { phase: Phase },
}

/// The ledger after one event.
pub open spec fn spec_apply(ledger: Ledger, event: UnitEvent) -> Ledger {
    match event {
        UnitEvent::Step { role, violation } => spec_record(ledger, role, violation),
        UnitEvent::Boundary { phase } => spec_open_unit(ledger, phase),
    }
}

/// The ledger after each event in order. Continue-as-new carries the
/// ledger as it is, so it is no event.
pub open spec fn spec_replay(ledger: Ledger, events: Seq<UnitEvent>) -> Ledger
    decreases events.len(),
{
    if events.len() == 0 {
        ledger
    } else {
        spec_replay(spec_apply(ledger, events[0]), events.drop_first())
    }
}

/// The number of violations in the events.
pub open spec fn spec_strikes(events: Seq<UnitEvent>) -> int
    decreases events.len(),
{
    if events.len() == 0 {
        0
    } else {
        let here = match events[0] {
            UnitEvent::Step { role: _, violation } => if violation {
                1int
            } else {
                0int
            },
            UnitEvent::Boundary { phase: _ } => 0int,
        };
        here + spec_strikes(events.drop_first())
    }
}

/// The capped sum of a count and the violations after it.
pub open spec fn spec_capped(count: int, strikes: int) -> int {
    if count + strikes >= u32::MAX as int {
        u32::MAX as int
    } else {
        count + strikes
    }
}

/// V6. A strike never lowers a count, and it adds one below the cap. The
/// cumulative count and the count of each demoted tool use it.
pub proof fn theorem_a_strike_never_lowers_a_count(count: u32, violation: bool)
    ensures
        spec_strike(count, violation) >= count,
        spec_strike(count, violation) as int == spec_capped(
            count as int,
            if violation {
                1int
            } else {
                0int
            },
        ),
{
}

/// V6. The cumulative count crosses every unit boundary and every op. After
/// any run of events it holds each violation, capped at `u32::MAX`.
pub proof fn theorem_the_count_crosses_every_boundary(ledger: Ledger, events: Seq<UnitEvent>)
    ensures
        spec_strikes(events) >= 0,
        spec_replay(ledger, events).violations as int == spec_capped(
            ledger.violations as int,
            spec_strikes(events),
        ),
        spec_replay(ledger, events).violations >= ledger.violations,
    decreases events.len(),
{
    if events.len() > 0 {
        let next = spec_apply(ledger, events[0]);
        theorem_the_count_crosses_every_boundary(next, events.drop_first());
    }
}

} // verus!
