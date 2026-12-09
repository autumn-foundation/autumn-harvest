//! The gate of the reversibility axis is a monotone lattice rule
//! (issue #2986).
//!
//! The copies below prove the kernel in
//! `crates/autumn-harvest-agent/src/reversibility/kernel.rs` and the class
//! rank in `crates/autumn-harvest-agent/src/reversibility/class.rs`. Each
//! copy equals its spec. The theorems state V1 to V4 of section 7 of
//! `docs/design/DESIGN-2972-0-types.md`:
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
//!
//! The kernel takes the basis as one bool: true for `HarnessVerified`. The
//! engine helper `verified` reads it from a `Basis`, which holds a string,
//! so it has no copy here. Its unit test covers every basis.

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

} // verus!
