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
//! The unknown outcome of phase 2 adds V11 to V16 of section 7 of
//! `docs/design/DESIGN-2972-2-unknown-outcome.md` (issue #3013):
//!
//! - V11. The re-run guard `may_execute` never runs a plain write again
//!   after an earlier start. A plain write is not confined, not a trusted
//!   read and not idempotent. A first start always runs.
//! - V12. `classify_outcome` gives `NoEffect` exactly from bases 1 to 4.
//!   A refusal after an earlier start is `Unknown` (`refused_path`).
//!   The authorization arm is never `Unknown`. A call in doubt of a tool
//!   that the harness does not hold is `Unknown`. The post-execute discard
//!   is never `Unknown`.
//! - V13. The authorization theorems of `agent_authorization.rs` still
//!   hold. An authorization re-run has no earlier start, so it runs, and it
//!   is never `Unknown`.
//! - V14. The pending gate `gate` is monotone and never lowers a decision.
//!   Deny stays Deny. A pending tool refuses in a probe and asks elsewhere.
//! - V15. `merge` is total. After it, `NoEffect` comes only from
//!   `NotLanded` and `Effect` only from `Landed`. With V12, a merged
//!   `NoEffect` comes only from bases 1 to 5.
//! - V16. The fold `fold_pending` adds an entry only for `Unknown` under
//!   `Enforce`. Only a readable answer or a reconcile result removes one,
//!   and an approval never does. The overflow flag is sticky until
//!   `ClearAll`. A person's `NotLanded` sets `ask_once`, which only an
//!   approval clears. The fold keeps at most four entries.
//!
//! Phase 3 adds V17, V18, V20, V22, V23 and V24 of section 7 of
//! `docs/design/DESIGN-2972-3-compensation.md` (issue #3035):
//!
//! - V17. The effect key preimage `key_preimage` is injective over
//!   `(purpose, run_id, step, call_id)`. A forward preimage never equals
//!   an undo preimage. The engine hashes the preimage with SHA-256, which
//!   adds collision resistance only.
//! - V18. The fence branch of `VersionCas` and `KeyedCreate` (issue
//!   #3039). Under a write counter that only goes up, `fence_step`
//!   restores or deletes only at the post-call version and bumps only at
//!   `v0`. `fence_guard` guards each write by that state, so the branch
//!   never overwrites a concurrent write. In every branch the counter ends
//!   above `v0`, so a late forward never lands. `fenced_class` keeps a
//!   remote target `Clean` only with a remote fence.
//! - V20. A token compensates at most once (issues #3038 and #2975). `fold_token` never goes back, so one settling status of any
//!   earlier run settles the whole fold. A continue-as-new that carries
//!   the fold reads the same state. `may_compensate` refuses a settled
//!   token, and a re-run of an inverse that is not idempotent.
//!   `after_failure` retries only a transient failure of an idempotent
//!   inverse. `count_attempt` counts each attempt of an earlier run with
//!   no recorded result, and the count never goes down. So one such
//!   attempt in any earlier run refuses an inverse that is not idempotent.
//! - V22. A compensation pass is newest first and stops at the first
//!   status that is not a success (issue #3041). `pass_step` never runs
//!   again after a stop, so a step runs only after a success of each newer
//!   step. `undo_allowed` admits a backward undo only in an open unit and
//!   only for its own steps, so no backward compensation follows a pivot.
//! - V23. The lift `lift` is the clamp without a held undo and without a
//!   tool that compensates. `accepted_class` accepts a class at most at
//!   the bound, and only an enforced precondition lowers it.
//!   `harness_verified` never verifies an unconfined workspace tool.
//!   `lifted_role` reads each role as before phase 3 in a run that is not
//!   lifted (issue #3052).
//! - V24. The clamp `undo_valid_until` never raises a tool bound and never
//!   passes `anchor + window` (issue #3033). `remote_expiry_kept` keeps a
//!   copy only at or before the bound, so the window bounds the life of
//!   each kept remote copy (issue #3047). From the bound of its token on,
//!   `rev_at` reads a known class as `Irreversible`. So the class of a call
//!   never falls as time passes (issue #3052).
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


/// `crate::reversibility::OutcomeKind`: whether a call took effect.
/// `Other` is the catch-all of the wire.
pub enum OutcomeKind {
    NoEffect,
    Effect,
    Unknown,
    AwaitingAuthorization,
    Other,
}

impl Clone for OutcomeKind {
    fn clone(&self) -> (r: Self)
        ensures
            r == *self,
    {
        *self
    }
}

impl Copy for OutcomeKind {}

/// The re-run guard of a claim (V11, issue #3013).
pub open spec fn spec_may_execute(
    earlier_starts: u32,
    confined: bool,
    read_only_trusted: bool,
    idempotent: bool,
) -> bool {
    earlier_starts == 0 || confined || read_only_trusted || idempotent
}

// mirror: crates/autumn-harvest-agent/src/reversibility/kernel.rs may_execute
pub fn may_execute(
    earlier_starts: u32,
    confined: bool,
    read_only_trusted: bool,
    idempotent: bool,
) -> (r: bool)
    ensures
        r == spec_may_execute(earlier_starts, confined, read_only_trusted, idempotent),
{
    earlier_starts == 0 || confined || read_only_trusted || idempotent
}

/// V11. A tool that is not confined, not a trusted read and not idempotent
/// never runs again after an earlier start. A first start always runs.
pub proof fn theorem_a_plain_write_never_runs_again(
    earlier_starts: u32,
    confined: bool,
    read_only_trusted: bool,
    idempotent: bool,
)
    ensures
        earlier_starts > 0 ==> !spec_may_execute(earlier_starts, false, false, false),
        spec_may_execute(0, confined, read_only_trusted, idempotent),
        spec_may_execute(earlier_starts, confined, read_only_trusted, idempotent) ==> (
        earlier_starts == 0 || confined || read_only_trusted || idempotent),
{
}

/// `crate::reversibility::kernel::CallPath`: how one tool call ended.
pub enum CallPath {
    Refused,
    AuthorizationRefused,
    Succeeded,
    Discarded,
    Authorization,
    ToolRefused,
    ToolError,
    Timeout,
    Rerun,
    Interrupted,
}

impl Clone for CallPath {
    fn clone(&self) -> (r: Self)
        ensures
            r == *self,
    {
        *self
    }
}

impl Copy for CallPath {}

/// The outcome kind of a call from its path (V12).
pub open spec fn spec_classify_outcome(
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
        CallPath::Discarded => if held {
            OutcomeKind::NoEffect
        } else {
            OutcomeKind::Effect
        },
        CallPath::ToolRefused => if held || refusal_trusted {
            OutcomeKind::NoEffect
        } else {
            OutcomeKind::Unknown
        },
        CallPath::ToolError | CallPath::Timeout | CallPath::Rerun | CallPath::Interrupted => if held {
            OutcomeKind::NoEffect
        } else {
            OutcomeKind::Unknown
        },
    }
}

// mirror: crates/autumn-harvest-agent/src/reversibility/kernel.rs classify_outcome
pub fn classify_outcome(
    path: CallPath,
    confined: bool,
    read_only_trusted: bool,
    refusal_trusted: bool,
) -> (r: OutcomeKind)
    ensures
        r == spec_classify_outcome(path, confined, read_only_trusted, refusal_trusted),
{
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

/// A failure: each path except a refusal, a success and an authorization.
pub open spec fn spec_failure(path: CallPath) -> bool {
    !(path is Refused || path is AuthorizationRefused || path is Succeeded
        || path is Authorization)
}

/// Bases 1 to 4 of section 5.4 of the phase 2 record. Basis 5 is a
/// reconcile result, which `spec_merge` reads.
pub open spec fn spec_basis(
    path: CallPath,
    confined: bool,
    read_only_trusted: bool,
    refusal_trusted: bool,
) -> bool {
    path is Refused || path is AuthorizationRefused || (spec_failure(path) && confined) || (
    spec_failure(path) && read_only_trusted) || (path is ToolRefused && refusal_trusted)
}

/// A call in doubt: a timeout, a re-run, an interrupt, or an error that is
/// not a trusted refusal.
pub open spec fn spec_in_doubt(path: CallPath, refusal_trusted: bool) -> bool {
    path is ToolError || path is Timeout || path is Rerun || path is Interrupted || (
    path is ToolRefused && !refusal_trusted)
}

/// V12. `NoEffect` comes exactly from bases 1 to 4. The fifth basis comes
/// from the merge of a reconcile.
pub proof fn theorem_no_effect_comes_only_from_a_basis(
    path: CallPath,
    confined: bool,
    read_only_trusted: bool,
    refusal_trusted: bool,
)
    ensures
        (spec_classify_outcome(path, confined, read_only_trusted, refusal_trusted)
            == OutcomeKind::NoEffect) <==> spec_basis(
            path,
            confined,
            read_only_trusted,
            refusal_trusted,
        ),
{
}

/// V12. The authorization arm is `AwaitingAuthorization` and never
/// `Unknown`. No other path gives it, and no path gives the catch-all.
pub proof fn theorem_the_authorization_arm_is_never_unknown(
    path: CallPath,
    confined: bool,
    read_only_trusted: bool,
    refusal_trusted: bool,
)
    ensures
        spec_classify_outcome(CallPath::Authorization, confined, read_only_trusted, refusal_trusted)
            == OutcomeKind::AwaitingAuthorization,
        (spec_classify_outcome(path, confined, read_only_trusted, refusal_trusted)
            == OutcomeKind::AwaitingAuthorization) <==> (path is Authorization),
        spec_classify_outcome(path, confined, read_only_trusted, refusal_trusted)
            != OutcomeKind::Other,
{
}

/// V12. A call in doubt of a tool that is not confined and not a trusted
/// read is `Unknown`. A call in doubt is a timeout, a re-run, an interrupt,
/// or an error that is not a trusted refusal. No other call is `Unknown`. A
/// success and the post-execute discard never are.
pub proof fn theorem_a_call_in_doubt_is_unknown(
    path: CallPath,
    confined: bool,
    read_only_trusted: bool,
    refusal_trusted: bool,
)
    ensures
        (spec_classify_outcome(path, confined, read_only_trusted, refusal_trusted)
            == OutcomeKind::Unknown) <==> (spec_in_doubt(path, refusal_trusted) && !confined
            && !read_only_trusted),
        spec_classify_outcome(CallPath::Timeout, false, false, refusal_trusted)
            == OutcomeKind::Unknown,
        spec_classify_outcome(CallPath::ToolError, false, false, refusal_trusted)
            == OutcomeKind::Unknown,
{
}

/// V12. The post-execute discard is `NoEffect` when the harness holds each
/// change of the tool, and `Effect` otherwise, because the tool returned a
/// result.
pub proof fn theorem_the_post_execute_discard_is_never_unknown(
    confined: bool,
    read_only_trusted: bool,
    refusal_trusted: bool,
)
    ensures
        spec_classify_outcome(CallPath::Discarded, confined, read_only_trusted, refusal_trusted)
            == (if confined || read_only_trusted {
            OutcomeKind::NoEffect
        } else {
            OutcomeKind::Effect
        }),
{
}

/// The path of a call that a check of the harness refused (V11, V12).
pub open spec fn spec_refused_path(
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

// mirror: crates/autumn-harvest-agent/src/reversibility/kernel.rs refused_path
pub fn refused_path(earlier_starts: u32, confined: bool, read_only_trusted: bool) -> (r: CallPath)
    ensures
        r == spec_refused_path(earlier_starts, confined, read_only_trusted),
{
    if earlier_starts == 0 || confined || read_only_trusted {
        CallPath::Refused
    } else {
        CallPath::Rerun
    }
}

/// V11 and V12. A refusal after an earlier start is never `NoEffect`,
/// unless the harness holds each change of the tool. It is `Unknown`, as a
/// refused re-run is. A refusal on a first start keeps basis 1.
pub proof fn theorem_a_refusal_after_an_earlier_start_is_never_no_effect(
    earlier_starts: u32,
    confined: bool,
    read_only_trusted: bool,
    refusal_trusted: bool,
)
    ensures
        (spec_classify_outcome(
            spec_refused_path(earlier_starts, confined, read_only_trusted),
            confined,
            read_only_trusted,
            refusal_trusted,
        ) == OutcomeKind::NoEffect) <==> (earlier_starts == 0 || confined || read_only_trusted),
        earlier_starts > 0 && !confined && !read_only_trusted ==> spec_classify_outcome(
            spec_refused_path(earlier_starts, confined, read_only_trusted),
            confined,
            read_only_trusted,
            refusal_trusted,
        ) == OutcomeKind::Unknown,
        spec_refused_path(earlier_starts, confined, read_only_trusted) is Rerun
            <==> !spec_may_execute(earlier_starts, confined, read_only_trusted, false),
{
}

/// V13. The authorization theorems still hold: a call runs at most
/// `MAX_AUTHORIZATION_WAITS` + 1 times. Each authorization re-run is a new
/// activity, so it has no earlier start, and the re-run guard runs it. Its
/// outcome is never `Unknown`, and a refused authorization is `NoEffect`.
pub proof fn theorem_an_authorization_rerun_runs_and_is_never_unknown(
    can_wait: bool,
    ends: Seq<crate::agent_authorization::WaitEnd>,
    confined: bool,
    read_only_trusted: bool,
    idempotent: bool,
    refusal_trusted: bool,
)
    ensures
        1 <= crate::agent_authorization::runs(0, can_wait, ends)
            <= crate::agent_authorization::MAX_AUTHORIZATION_WAITS as int + 1,
        spec_may_execute(0, confined, read_only_trusted, idempotent),
        spec_classify_outcome(CallPath::Authorization, confined, read_only_trusted, refusal_trusted)
            != OutcomeKind::Unknown,
        spec_classify_outcome(
            CallPath::AuthorizationRefused,
            confined,
            read_only_trusted,
            refusal_trusted,
        ) == OutcomeKind::NoEffect,
{
    crate::agent_authorization::theorem_a_call_runs_a_bounded_number_of_times(can_wait, ends);
}

/// `crate::reversibility::kernel::Verdict`: the result of a reconcile.
pub enum Verdict {
    Landed,
    NotLanded,
    Unknowable,
}

impl Clone for Verdict {
    fn clone(&self) -> (r: Self)
        ensures
            r == *self,
    {
        *self
    }
}

impl Copy for Verdict {}

/// The kind of an outcome after its reconcile (V15).
pub open spec fn spec_merge(kind: OutcomeKind, verdict: Verdict) -> OutcomeKind {
    match kind {
        OutcomeKind::Unknown => match verdict {
            Verdict::Landed => OutcomeKind::Effect,
            Verdict::NotLanded => OutcomeKind::NoEffect,
            Verdict::Unknowable => OutcomeKind::Unknown,
        },
        _ => kind,
    }
}

// mirror: crates/autumn-harvest-agent/src/reversibility/kernel.rs merge
pub fn merge(kind: OutcomeKind, verdict: Verdict) -> (r: OutcomeKind)
    ensures
        r == spec_merge(kind, verdict),
{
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

/// V15. The merge of an unknown outcome is total. `NoEffect` comes only
/// from `NotLanded`, `Effect` only from `Landed`, and `Unknown` stays only
/// on `Unknowable`. Every other kind stays as it is.
pub proof fn theorem_the_merge_reads_a_kind_only_from_its_verdict(
    kind: OutcomeKind,
    verdict: Verdict,
)
    ensures
        (spec_merge(OutcomeKind::Unknown, verdict) == OutcomeKind::NoEffect) <==> (verdict
            == Verdict::NotLanded),
        (spec_merge(OutcomeKind::Unknown, verdict) == OutcomeKind::Effect) <==> (verdict
            == Verdict::Landed),
        (spec_merge(OutcomeKind::Unknown, verdict) == OutcomeKind::Unknown) <==> (verdict
            == Verdict::Unknowable),
        kind != OutcomeKind::Unknown ==> spec_merge(kind, verdict) == kind,
{
}

/// V12 and V15. After any reconcile, `NoEffect` comes only from bases 1
/// to 5: a basis of the call, or a `NotLanded` result of an unknown one.
pub proof fn theorem_a_merged_no_effect_comes_only_from_a_basis(
    path: CallPath,
    confined: bool,
    read_only_trusted: bool,
    refusal_trusted: bool,
    verdict: Verdict,
)
    ensures
        spec_merge(
            spec_classify_outcome(path, confined, read_only_trusted, refusal_trusted),
            verdict,
        ) == OutcomeKind::NoEffect ==> (spec_basis(
            path,
            confined,
            read_only_trusted,
            refusal_trusted,
        ) || (spec_classify_outcome(path, confined, read_only_trusted, refusal_trusted)
            == OutcomeKind::Unknown && verdict == Verdict::NotLanded)),
{
}

/// The pending gate of a call (V14).
pub open spec fn spec_pending_gate(decision: Gate, pending: bool, probe: bool) -> Gate {
    if pending {
        if probe {
            Gate::Deny
        } else {
            spec_stricter(decision, Gate::Ask)
        }
    } else {
        decision
    }
}

// mirror: crates/autumn-harvest-agent/src/reversibility/kernel.rs gate
pub fn gate(decision: Gate, pending: bool, probe: bool) -> (r: Gate)
    ensures
        r == spec_pending_gate(decision, pending, probe),
{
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

/// V14. The pending gate is monotone in the decision, in `pending` and in
/// `probe`, and it never lowers the decision.
pub proof fn theorem_the_pending_gate_is_monotone(
    a: Gate,
    b: Gate,
    a_pending: bool,
    b_pending: bool,
    a_probe: bool,
    b_probe: bool,
)
    requires
        spec_gate_rank(a) <= spec_gate_rank(b),
        a_pending ==> b_pending,
        a_probe ==> b_probe,
    ensures
        spec_gate_rank(spec_pending_gate(a, a_pending, a_probe)) <= spec_gate_rank(
            spec_pending_gate(b, b_pending, b_probe),
        ),
        spec_gate_rank(a) <= spec_gate_rank(spec_pending_gate(a, a_pending, a_probe)),
{
}

/// V14. Deny stays Deny. A pending tool in a probe refuses at once, and
/// elsewhere it asks at least. With nothing pending the decision stays.
pub proof fn theorem_a_pending_tool_asks_and_a_probe_refuses(
    decision: Gate,
    pending: bool,
    probe: bool,
)
    ensures
        spec_pending_gate(Gate::Deny, pending, probe) == Gate::Deny,
        spec_pending_gate(decision, true, true) == Gate::Deny,
        spec_gate_rank(spec_pending_gate(decision, true, false)) >= 1,
        decision != Gate::Deny ==> spec_pending_gate(decision, true, false) == Gate::Ask,
        spec_pending_gate(decision, false, probe) == decision,
{
}

/// V14 and V4. The pending gate is the stricter of the decision and its
/// own answer for `Allow`. So the pending term of the final rule gives the
/// same answer, and V4 bounds it.
pub proof fn theorem_the_pending_gate_is_the_pending_term_of_the_final_rule(
    decision: Gate,
    pending: bool,
    probe: bool,
)
    ensures
        spec_pending_gate(decision, pending, probe) == spec_stricter(
            decision,
            spec_pending_gate(Gate::Allow, pending, probe),
        ),
{
}

/// The most stored entries of one tool.
pub const MAX_PENDING: usize = 4;

/// `crate::reversibility::kernel::PendingTool`: the pending state of one
/// tool.
pub struct PendingTool<E> {
    pub entries: Vec<E>,
    pub overflowed: bool,
    pub overflow_signal: Option<E>,
    pub ask_once: bool,
}

/// `crate::reversibility::kernel::PendingEvent`: one step of the fold.
pub enum PendingEvent<E> {
    Outcome { kind: OutcomeKind, mode: RevMode, entry: E },
    Reconciled { at: usize, verdict: Verdict },
    Answered { at: usize, landed: bool },
    Unreadable,
    ClearAll,
    Approved,
}

/// The pending state as a value: its entries are a sequence.
pub struct PendingView<E> {
    pub entries: Seq<E>,
    pub overflowed: bool,
    pub overflow_signal: Option<E>,
    pub ask_once: bool,
}

/// The view of a pending state.
pub open spec fn spec_pending_view<E>(tool: PendingTool<E>) -> PendingView<E> {
    PendingView {
        entries: tool.entries@,
        overflowed: tool.overflowed,
        overflow_signal: tool.overflow_signal,
        ask_once: tool.ask_once,
    }
}

/// An outcome adds an entry: an unknown kind under `Enforce` (V16).
pub open spec fn spec_pends(kind: OutcomeKind, mode: RevMode) -> bool {
    kind == OutcomeKind::Unknown && mode == RevMode::Enforce
}

// mirror: crates/autumn-harvest-agent/src/reversibility/kernel.rs pends
pub fn pends(kind: OutcomeKind, mode: RevMode) -> (r: bool)
    ensures
        r == spec_pends(kind, mode),
{
    matches!((kind, mode), (OutcomeKind::Unknown, RevMode::Enforce))
}

/// The next call of the tool needs a person.
pub open spec fn spec_gates<E>(tool: PendingView<E>) -> bool {
    tool.entries.len() > 0 || tool.overflowed || tool.ask_once
}

// mirror: crates/autumn-harvest-agent/src/reversibility/kernel.rs gates
pub fn gates<E>(tool: &PendingTool<E>) -> (r: bool)
    ensures
        r == spec_gates(spec_pending_view(*tool)),
{
    !tool.entries.is_empty() || tool.overflowed || tool.ask_once
}

/// The pending state after one event (V16).
pub open spec fn spec_fold<E>(tool: PendingView<E>, event: PendingEvent<E>) -> PendingView<E> {
    match event {
        PendingEvent::Outcome { kind, mode, entry } => if spec_pends(kind, mode) {
            if tool.entries.len() < MAX_PENDING {
                PendingView { entries: tool.entries.push(entry), ..tool }
            } else if !tool.overflowed {
                PendingView { overflowed: true, overflow_signal: Some(entry), ..tool }
            } else {
                tool
            }
        } else {
            tool
        },
        PendingEvent::Reconciled { at, verdict } => if verdict != Verdict::Unknowable && at
            < tool.entries.len() {
            PendingView { entries: tool.entries.remove(at as int), ..tool }
        } else {
            tool
        },
        PendingEvent::Answered { at, landed } => if at < tool.entries.len() {
            PendingView {
                entries: tool.entries.remove(at as int),
                ask_once: tool.ask_once || !landed,
                ..tool
            }
        } else {
            tool
        },
        PendingEvent::ClearAll => PendingView {
            entries: Seq::empty(),
            overflowed: false,
            overflow_signal: None,
            ask_once: true,
        },
        PendingEvent::Approved => PendingView { ask_once: false, ..tool },
        PendingEvent::Unreadable => tool,
    }
}

// mirror: crates/autumn-harvest-agent/src/reversibility/kernel.rs fold_pending
pub fn fold_pending<E>(mut tool: PendingTool<E>, event: PendingEvent<E>) -> (r: PendingTool<E>)
    ensures
        spec_pending_view(r) == spec_fold(spec_pending_view(tool), event),
{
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

/// An event that resolves an entry: a readable answer, or a reconcile
/// result of `Landed` or `NotLanded`.
pub open spec fn spec_resolves<E>(event: PendingEvent<E>) -> bool {
    match event {
        PendingEvent::Reconciled { verdict, .. } => verdict != Verdict::Unknowable,
        PendingEvent::Answered { .. } => true,
        PendingEvent::ClearAll => true,
        _ => false,
    }
}

/// An outcome event that adds an entry.
pub open spec fn spec_adds<E>(event: PendingEvent<E>) -> bool {
    match event {
        PendingEvent::Outcome { kind, mode, .. } => spec_pends(kind, mode),
        _ => false,
    }
}

/// V16. Only an unknown outcome under `Enforce` adds an entry or sets the
/// overflow flag. Such an outcome always gates the tool.
pub proof fn theorem_the_fold_adds_only_for_an_unknown_outcome_under_enforce<E>(
    tool: PendingView<E>,
    event: PendingEvent<E>,
    entry: E,
)
    ensures
        (spec_fold(tool, event).entries.len() > tool.entries.len() || (spec_fold(
            tool,
            event,
        ).overflowed && !tool.overflowed)) ==> spec_adds(event),
        spec_gates(
            spec_fold(
                tool,
                PendingEvent::Outcome {
                    kind: OutcomeKind::Unknown,
                    mode: RevMode::Enforce,
                    entry,
                },
            ),
        ),
{
}

/// V16. An entry leaves only on a readable answer or a reconcile result.
/// Any other event keeps each stored entry in its place.
pub proof fn theorem_only_an_answer_or_a_result_removes_an_entry<E>(
    tool: PendingView<E>,
    event: PendingEvent<E>,
)
    ensures
        !spec_resolves(event) ==> (spec_fold(tool, event).entries.len() >= tool.entries.len()
            && forall|i: int|
            0 <= i < tool.entries.len() ==> #[trigger] spec_fold(tool, event).entries[i]
                == tool.entries[i]),
{
}

/// V16. An approval never removes an entry or the overflow flag. It only
/// clears `ask_once`. An unreadable answer changes nothing.
pub proof fn theorem_an_approval_never_removes_an_entry<E>(tool: PendingView<E>)
    ensures
        spec_fold(tool, PendingEvent::Approved).entries == tool.entries,
        spec_fold(tool, PendingEvent::Approved).overflowed == tool.overflowed,
        spec_fold(tool, PendingEvent::Approved).overflow_signal == tool.overflow_signal,
        !spec_fold(tool, PendingEvent::Approved).ask_once,
        spec_fold(tool, PendingEvent::Unreadable) == tool,
{
}

/// V16. A person's `NotLanded` lifts its entry but sets `ask_once`, so the
/// next call still asks. Only an approval clears `ask_once`.
pub proof fn theorem_a_persons_not_landed_asks_once<E>(
    tool: PendingView<E>,
    event: PendingEvent<E>,
    at: usize,
)
    ensures
        at < tool.entries.len() ==> spec_fold(
            tool,
            PendingEvent::Answered { at, landed: false },
        ).ask_once,
        at < tool.entries.len() ==> spec_pending_gate(
            Gate::Allow,
            spec_gates(spec_fold(tool, PendingEvent::Answered { at, landed: false })),
            false,
        ) == Gate::Ask,
        (tool.ask_once && !(event is Approved)) ==> spec_fold(tool, event).ask_once,
{
}

/// V16. The overflow flag is sticky. Only `ClearAll` clears it.
pub proof fn theorem_only_clear_all_clears_the_overflow_flag<E>(
    tool: PendingView<E>,
    event: PendingEvent<E>,
)
    ensures
        (tool.overflowed && !(event is ClearAll)) ==> spec_fold(tool, event).overflowed,
        !spec_fold(tool, PendingEvent::ClearAll).overflowed,
        spec_fold(tool, PendingEvent::ClearAll).entries.len() == 0,
{
}

/// V16. Each event keeps at most `MAX_PENDING` entries.
pub proof fn theorem_the_fold_keeps_at_most_four_entries<E>(
    tool: PendingView<E>,
    event: PendingEvent<E>,
)
    requires
        tool.entries.len() <= MAX_PENDING,
    ensures
        spec_fold(tool, event).entries.len() <= MAX_PENDING,
{
}

/// The pending state after a run of events.
pub open spec fn spec_fold_all<E>(tool: PendingView<E>, events: Seq<PendingEvent<E>>) -> PendingView<
    E,
>
    decreases events.len(),
{
    if events.len() == 0 {
        tool
    } else {
        spec_fold_all(spec_fold(tool, events[0]), events.drop_first())
    }
}

/// V16. After an overflow, no run of events without a `ClearAll` lifts the
/// gate, however many entries it answers. Every run keeps at most
/// `MAX_PENDING` entries.
pub proof fn theorem_an_overflow_gates_until_clear_all<E>(
    tool: PendingView<E>,
    events: Seq<PendingEvent<E>>,
)
    ensures
        (tool.overflowed && forall|i: int| 0 <= i < events.len() ==> !(#[trigger] events[i] is ClearAll))
            ==> (spec_fold_all(tool, events).overflowed && spec_gates(
            spec_fold_all(tool, events),
        )),
        tool.entries.len() <= MAX_PENDING ==> spec_fold_all(tool, events).entries.len()
            <= MAX_PENDING,
    decreases events.len(),
{
    if events.len() > 0 {
        let rest = events.drop_first();
        assert forall|i: int| 0 <= i < rest.len() implies rest[i] == events[i + 1] by {}
        theorem_an_overflow_gates_until_clear_all(spec_fold(tool, events[0]), rest);
    }
}

/// `crate::reversibility::kernel::KeyPurpose`: the purpose of an effect
/// key (issue #3035).
pub enum KeyPurpose {
    Forward,
    Undo,
    Fence,
}

impl Clone for KeyPurpose {
    fn clone(&self) -> (r: Self)
        ensures
            r == *self,
    {
        *self
    }
}

impl Copy for KeyPurpose {}

/// The preimage byte of a purpose.
pub open spec fn spec_purpose_byte(purpose: KeyPurpose) -> u8 {
    match purpose {
        KeyPurpose::Forward => 0,
        KeyPurpose::Undo => 1,
        KeyPurpose::Fence => 2,
    }
}

// mirror: crates/autumn-harvest-agent/src/reversibility/kernel.rs purpose_byte
pub fn purpose_byte(purpose: KeyPurpose) -> (r: u8)
    ensures
        r == spec_purpose_byte(purpose),
{
    match purpose {
        KeyPurpose::Forward => 0,
        KeyPurpose::Undo => 1,
        KeyPurpose::Fence => 2,
    }
}

/// Eight big-endian bytes of a `u64`.
pub open spec fn spec_be64(value: u64) -> Seq<u8> {
    seq![
        (value >> 56u64) as u8,
        (value >> 48u64) as u8,
        (value >> 40u64) as u8,
        (value >> 32u64) as u8,
        (value >> 24u64) as u8,
        (value >> 16u64) as u8,
        (value >> 8u64) as u8,
        value as u8,
    ]
}

/// Four big-endian bytes of a `u32`.
pub open spec fn spec_be32(value: u32) -> Seq<u8> {
    seq![
        (value >> 24u32) as u8,
        (value >> 16u32) as u8,
        (value >> 8u32) as u8,
        value as u8,
    ]
}

/// The preimage of an effect key (V17).
pub open spec fn spec_preimage(purpose: KeyPurpose, run_id: Seq<u8>, step: u32, call_id: Seq<u8>) -> Seq<u8> {
    seq![0x41u8, 0x48u8, 1u8, spec_purpose_byte(purpose)]
        + spec_be64(run_id.len() as u64)
        + run_id
        + spec_be32(step)
        + spec_be64(call_id.len() as u64)
        + call_id
}

// mirror: crates/autumn-harvest-agent/src/reversibility/kernel.rs push_u64
fn push_u64(out: &mut Vec<u8>, value: u64)
    ensures
        final(out)@ == old(out)@ + spec_be64(value),
{
    out.push((value >> 56) as u8);
    out.push((value >> 48) as u8);
    out.push((value >> 40) as u8);
    out.push((value >> 32) as u8);
    out.push((value >> 24) as u8);
    out.push((value >> 16) as u8);
    out.push((value >> 8) as u8);
    out.push(value as u8);
    proof {
        assert(out@ =~= old(out)@ + spec_be64(value));
    }
}

// mirror: crates/autumn-harvest-agent/src/reversibility/kernel.rs push_u32
fn push_u32(out: &mut Vec<u8>, value: u32)
    ensures
        final(out)@ == old(out)@ + spec_be32(value),
{
    out.push((value >> 24) as u8);
    out.push((value >> 16) as u8);
    out.push((value >> 8) as u8);
    out.push(value as u8);
    proof {
        assert(out@ =~= old(out)@ + spec_be32(value));
    }
}

// mirror: crates/autumn-harvest-agent/src/reversibility/kernel.rs push_bytes
fn push_bytes(out: &mut Vec<u8>, bytes: &[u8])
    ensures
        final(out)@ == old(out)@ + bytes@,
{
    let mut i = 0;
    while i < bytes.len()
        invariant
            i <= bytes.len(),
            out@ == old(out)@ + bytes@.subrange(0, i as int),
        decreases bytes.len() - i,
    {
        out.push(bytes[i]);
        proof {
            assert(bytes@.subrange(0, i + 1) =~= bytes@.subrange(0, i as int).push(bytes@[i as int]));
        }
        i += 1;
    }
    proof {
        assert(bytes@.subrange(0, bytes@.len() as int) =~= bytes@);
    }
}

// mirror: crates/autumn-harvest-agent/src/reversibility/kernel.rs key_preimage
pub fn key_preimage(purpose: KeyPurpose, run_id: &[u8], step: u32, call_id: &[u8]) -> (r: Vec<u8>)
    ensures
        r@ == spec_preimage(purpose, run_id@, step, call_id@),
{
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
    proof {
        assert(out@ =~= spec_preimage(purpose, run_id@, step, call_id@));
    }
    out
}

/// Eight big-endian bytes give back their `u64`.
proof fn lemma_be64_injective(a: u64, b: u64)
    requires
        spec_be64(a) == spec_be64(b),
    ensures
        a == b,
{
    assert(spec_be64(a)[0] == spec_be64(b)[0]);
    assert(spec_be64(a)[1] == spec_be64(b)[1]);
    assert(spec_be64(a)[2] == spec_be64(b)[2]);
    assert(spec_be64(a)[3] == spec_be64(b)[3]);
    assert(spec_be64(a)[4] == spec_be64(b)[4]);
    assert(spec_be64(a)[5] == spec_be64(b)[5]);
    assert(spec_be64(a)[6] == spec_be64(b)[6]);
    assert(spec_be64(a)[7] == spec_be64(b)[7]);
    assert(a == b) by (bit_vector)
        requires
            (a >> 56u64) as u8 == (b >> 56u64) as u8,
            (a >> 48u64) as u8 == (b >> 48u64) as u8,
            (a >> 40u64) as u8 == (b >> 40u64) as u8,
            (a >> 32u64) as u8 == (b >> 32u64) as u8,
            (a >> 24u64) as u8 == (b >> 24u64) as u8,
            (a >> 16u64) as u8 == (b >> 16u64) as u8,
            (a >> 8u64) as u8 == (b >> 8u64) as u8,
            a as u8 == b as u8,
    ;
}

/// Four big-endian bytes give back their `u32`.
proof fn lemma_be32_injective(a: u32, b: u32)
    requires
        spec_be32(a) == spec_be32(b),
    ensures
        a == b,
{
    assert(spec_be32(a)[0] == spec_be32(b)[0]);
    assert(spec_be32(a)[1] == spec_be32(b)[1]);
    assert(spec_be32(a)[2] == spec_be32(b)[2]);
    assert(spec_be32(a)[3] == spec_be32(b)[3]);
    assert(a == b) by (bit_vector)
        requires
            (a >> 24u32) as u8 == (b >> 24u32) as u8,
            (a >> 16u32) as u8 == (b >> 16u32) as u8,
            (a >> 8u32) as u8 == (b >> 8u32) as u8,
            a as u8 == b as u8,
    ;
}

/// V17. The preimage is injective over `(purpose, run_id, step, call_id)`.
/// Each variable part carries its length, so two tuples that join alike
/// with `:` still differ.
pub proof fn theorem_the_key_preimage_is_injective(
    p1: KeyPurpose, r1: Seq<u8>, s1: u32, c1: Seq<u8>,
    p2: KeyPurpose, r2: Seq<u8>, s2: u32, c2: Seq<u8>,
)
    requires
        r1.len() <= u64::MAX,
        c1.len() <= u64::MAX,
        r2.len() <= u64::MAX,
        c2.len() <= u64::MAX,
        spec_preimage(p1, r1, s1, c1) == spec_preimage(p2, r2, s2, c2),
    ensures
        p1 == p2,
        r1 == r2,
        s1 == s2,
        c1 == c2,
{
    let a = spec_preimage(p1, r1, s1, c1);
    let b = spec_preimage(p2, r2, s2, c2);
    assert(a[3] == spec_purpose_byte(p1));
    assert(b[3] == spec_purpose_byte(p2));
    assert(a.subrange(4, 12) =~= spec_be64(r1.len() as u64));
    assert(b.subrange(4, 12) =~= spec_be64(r2.len() as u64));
    lemma_be64_injective(r1.len() as u64, r2.len() as u64);
    let n = r1.len() as int;
    assert(a.subrange(12, 12 + n) =~= r1);
    assert(b.subrange(12, 12 + n) =~= r2);
    assert(a.subrange(12 + n, 16 + n) =~= spec_be32(s1));
    assert(b.subrange(12 + n, 16 + n) =~= spec_be32(s2));
    lemma_be32_injective(s1, s2);
    assert(a.subrange(16 + n, 24 + n) =~= spec_be64(c1.len() as u64));
    assert(b.subrange(16 + n, 24 + n) =~= spec_be64(c2.len() as u64));
    lemma_be64_injective(c1.len() as u64, c2.len() as u64);
    let m = c1.len() as int;
    assert(a.subrange(24 + n, 24 + n + m) =~= c1);
    assert(b.subrange(24 + n, 24 + n + m) =~= c2);
}

/// V17. A forward preimage never equals an undo preimage, whatever the two
/// tuples are.
pub proof fn theorem_a_forward_key_never_equals_an_undo_key(
    r1: Seq<u8>, s1: u32, c1: Seq<u8>, r2: Seq<u8>, s2: u32, c2: Seq<u8>,
)
    ensures
        spec_preimage(KeyPurpose::Forward, r1, s1, c1) != spec_preimage(KeyPurpose::Undo, r2, s2, c2),
{
    assert(spec_preimage(KeyPurpose::Forward, r1, s1, c1)[3] != spec_preimage(KeyPurpose::Undo, r2, s2, c2)[3]);
}

/// `crate::reversibility::kernel::Compensation`: a recorded compensation
/// status. `RefusedOpen` is a source that no reader could read. `Unknown`
/// is the catch-all of the wire.
pub enum Compensation {
    Restored,
    AlreadyRestored,
    Fenced,
    NotLanded,
    Expired,
    Conflict,
    Erased,
    NeedsAuthorization,
    Refused,
    RefusedOpen,
    Unsupported,
    InDoubt,
    Unknown,
}

impl Clone for Compensation {
    fn clone(&self) -> (r: Self)
        ensures
            r == *self,
    {
        *self
    }
}

impl Copy for Compensation {}

/// `crate::reversibility::kernel::TokenState`: the state of one undo token
/// in the compensation fold.
pub enum TokenState {
    Open,
    Settled,
}

impl Clone for TokenState {
    fn clone(&self) -> (r: Self)
        ensures
            r == *self,
    {
        *self
    }
}

impl Copy for TokenState {}

/// `crate::reversibility::kernel::AfterFailure`: what a compensate does
/// after its inverse failed.
pub enum AfterFailure {
    Retry,
    InDoubt,
}

impl Clone for AfterFailure {
    fn clone(&self) -> (r: Self)
        ensures
            r == *self,
    {
        *self
    }
}

impl Copy for AfterFailure {}

/// A recorded status settles its token (V20): every status but a source
/// read failure and an authorization ask.
pub open spec fn spec_settles(status: Compensation) -> bool {
    !(status == Compensation::NeedsAuthorization || status == Compensation::RefusedOpen)
}

// mirror: crates/autumn-harvest-agent/src/reversibility/kernel.rs settles
pub fn settles(status: Compensation) -> (r: bool)
    ensures
        r == spec_settles(status),
{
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

/// The state of a token after one more recorded status (V20).
pub open spec fn spec_fold_token(state: TokenState, status: Compensation) -> TokenState {
    if state == TokenState::Settled || spec_settles(status) {
        TokenState::Settled
    } else {
        TokenState::Open
    }
}

// mirror: crates/autumn-harvest-agent/src/reversibility/kernel.rs fold_token
pub fn fold_token(state: TokenState, status: Compensation) -> (r: TokenState)
    ensures
        r == spec_fold_token(state, status),
{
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

/// A compensate of a token may run on this claim (V20).
pub open spec fn spec_may_compensate(
    state: TokenState,
    earlier_starts: u32,
    inverse_idempotent: bool,
) -> bool {
    state == TokenState::Open && spec_may_execute(earlier_starts, false, false, inverse_idempotent)
}

// mirror: crates/autumn-harvest-agent/src/reversibility/kernel.rs may_compensate
pub fn may_compensate(state: TokenState, earlier_starts: u32, inverse_idempotent: bool) -> (r:
    bool)
    ensures
        r == spec_may_compensate(state, earlier_starts, inverse_idempotent),
{
    match state {
        TokenState::Open => may_execute(earlier_starts, false, false, inverse_idempotent),
        TokenState::Settled => false,
    }
}

/// The unfinished attempts of a token after one more recorded attempt
/// (V20, issue #2975).
pub open spec fn spec_count_attempt(unfinished: u32, finished: bool) -> u32 {
    if finished || unfinished == u32::MAX {
        unfinished
    } else {
        (unfinished + 1) as u32
    }
}

// mirror: crates/autumn-harvest-agent/src/reversibility/kernel.rs count_attempt
pub fn count_attempt(unfinished: u32, finished: bool) -> (r: u32)
    ensures
        r == spec_count_attempt(unfinished, finished),
{
    if finished {
        unfinished
    } else {
        unfinished.saturating_add(1)
    }
}

/// What a compensate does after its inverse failed (V20).
pub open spec fn spec_after_failure(retryable: bool, inverse_idempotent: bool) -> AfterFailure {
    if retryable && inverse_idempotent {
        AfterFailure::Retry
    } else {
        AfterFailure::InDoubt
    }
}

// mirror: crates/autumn-harvest-agent/src/reversibility/kernel.rs after_failure
pub fn after_failure(retryable: bool, inverse_idempotent: bool) -> (r: AfterFailure)
    ensures
        r == spec_after_failure(retryable, inverse_idempotent),
{
    if retryable && inverse_idempotent {
        AfterFailure::Retry
    } else {
        AfterFailure::InDoubt
    }
}

/// The state of a token after each recorded status in order. The statuses
/// of every earlier run of a tree come first, then those of this run.
pub open spec fn spec_fold_tokens(state: TokenState, statuses: Seq<Compensation>) -> TokenState
    decreases statuses.len(),
{
    if statuses.len() == 0 {
        state
    } else {
        spec_fold_tokens(spec_fold_token(state, statuses[0]), statuses.drop_first())
    }
}

/// The rank of a token state. The fold never lowers it.
pub open spec fn spec_token_rank(state: TokenState) -> int {
    match state {
        TokenState::Open => 0,
        TokenState::Settled => 1,
    }
}

/// V20. `InDoubt`, an unknown status and every terminal status settle
/// their token. Only a source read failure and an authorization ask leave
/// it open.
pub proof fn theorem_in_doubt_and_each_terminal_status_settle(status: Compensation)
    ensures
        spec_settles(Compensation::InDoubt),
        spec_settles(Compensation::Unknown),
        spec_settles(Compensation::Restored),
        spec_settles(Compensation::Expired),
        spec_settles(Compensation::Erased),
        spec_settles(Compensation::Refused),
        !spec_settles(Compensation::RefusedOpen),
        !spec_settles(Compensation::NeedsAuthorization),
        spec_settles(status) ==> spec_fold_token(TokenState::Open, status) == TokenState::Settled,
{
}

/// V20. A settled token never schedules a second compensate, on any claim
/// and for any inverse.
pub proof fn theorem_a_settled_token_never_compensates_again(
    earlier_starts: u32,
    inverse_idempotent: bool,
)
    ensures
        !spec_may_compensate(TokenState::Settled, earlier_starts, inverse_idempotent),
{
}

/// V20. The fold never goes back: one step never lowers the rank, and a
/// settled token stays settled whatever status follows.
pub proof fn theorem_the_fold_never_goes_back(state: TokenState, status: Compensation)
    ensures
        spec_token_rank(spec_fold_token(state, status)) >= spec_token_rank(state),
        spec_fold_token(TokenState::Settled, status) == TokenState::Settled,
{
}

/// V20. A settled token stays settled after any run of statuses.
pub proof fn lemma_a_settled_fold_stays_settled(statuses: Seq<Compensation>)
    ensures
        spec_fold_tokens(TokenState::Settled, statuses) == TokenState::Settled,
    decreases statuses.len(),
{
    if statuses.len() > 0 {
        lemma_a_settled_fold_stays_settled(statuses.drop_first());
    }
}

/// V20, across a restart of `agent_compensation`. When any recorded status
/// of any earlier run settles the token, the fold over all of them is
/// settled. A later status, a reset or a continue-as-new cannot reopen it.
pub proof fn theorem_one_settling_status_settles_the_whole_fold(
    state: TokenState,
    statuses: Seq<Compensation>,
    i: int,
)
    requires
        0 <= i < statuses.len(),
        spec_settles(statuses[i]),
    ensures
        spec_fold_tokens(state, statuses) == TokenState::Settled,
        !spec_may_compensate(spec_fold_tokens(state, statuses), 0, true),
    decreases statuses.len(),
{
    let next = spec_fold_token(state, statuses[0]);
    if i == 0 {
        lemma_a_settled_fold_stays_settled(statuses.drop_first());
    } else {
        assert(statuses.drop_first()[i - 1] == statuses[i]);
        theorem_one_settling_status_settles_the_whole_fold(next, statuses.drop_first(), i - 1);
    }
}

/// V20, across a continue-as-new. A run that carries the folded state of
/// the earlier statuses reads the same state as a fold over all of them.
pub proof fn theorem_a_carried_fold_equals_the_whole_fold(
    state: TokenState,
    earlier: Seq<Compensation>,
    later: Seq<Compensation>,
)
    ensures
        spec_fold_tokens(spec_fold_tokens(state, earlier), later) == spec_fold_tokens(state, earlier + later),
    decreases earlier.len(),
{
    if earlier.len() == 0 {
        assert(earlier + later =~= later);
    } else {
        let next = spec_fold_token(state, earlier[0]);
        assert((earlier + later).drop_first() =~= earlier.drop_first() + later);
        theorem_a_carried_fold_equals_the_whole_fold(next, earlier.drop_first(), later);
    }
}

/// V20, across a re-dispatch and a retry after the inverse landed. An
/// inverse that is not idempotent never runs again after an earlier start,
/// and none of its failures retries. The first start of an open token runs.
pub proof fn theorem_a_plain_inverse_runs_at_most_once(earlier_starts: u32, retryable: bool)
    ensures
        earlier_starts > 0 ==> !spec_may_compensate(TokenState::Open, earlier_starts, false),
        spec_may_compensate(TokenState::Open, 0, false),
        spec_after_failure(retryable, false) == AfterFailure::InDoubt,
        spec_after_failure(retryable, true) == AfterFailure::Retry ==> retryable,
{
}


/// `crate::reversibility::kernel::Pass`: the state of one newest-first
/// compensation pass.
pub enum Pass {
    Running,
    Stopped,
}

impl Clone for Pass {
    fn clone(&self) -> (r: Self)
        ensures
            r == *self,
    {
        *self
    }
}

impl Copy for Pass {}

/// A status is a success of a pass (V22): the effect of its call is gone
/// or fenced out.
pub open spec fn spec_compensated(status: Compensation) -> bool {
    status == Compensation::Restored || status == Compensation::AlreadyRestored
        || status == Compensation::Fenced || status == Compensation::NotLanded
}

// mirror: crates/autumn-harvest-agent/src/reversibility/kernel.rs compensated
pub fn compensated(status: Compensation) -> (r: bool)
    ensures
        r == spec_compensated(status),
{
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

/// The state of a pass after the status of one more step (V22).
pub open spec fn spec_pass_step(pass: Pass, status: Compensation) -> Pass {
    if pass == Pass::Running && spec_compensated(status) {
        Pass::Running
    } else {
        Pass::Stopped
    }
}

// mirror: crates/autumn-harvest-agent/src/reversibility/kernel.rs pass_step
pub fn pass_step(pass: Pass, status: Compensation) -> (r: Pass)
    ensures
        r == spec_pass_step(pass, status),
{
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

/// A pass in this state compensates its next older step (V22).
pub open spec fn spec_pass_runs(pass: Pass) -> bool {
    pass == Pass::Running
}

// mirror: crates/autumn-harvest-agent/src/reversibility/kernel.rs pass_runs
pub fn pass_runs(pass: Pass) -> (r: bool)
    ensures
        r == spec_pass_runs(pass),
{
    match pass {
        Pass::Running => true,
        Pass::Stopped => false,
    }
}

/// A backward undo back to a step of `step_unit` is admitted in the
/// current unit (V22).
pub open spec fn spec_undo_allowed(step_unit: u32, unit: u32, phase: Phase) -> bool {
    step_unit == unit && phase == Phase::Open
}

// mirror: crates/autumn-harvest-agent/src/reversibility/kernel.rs undo_allowed
pub fn undo_allowed(step_unit: u32, unit: u32, phase: Phase) -> (r: bool)
    ensures
        r == spec_undo_allowed(step_unit, unit, phase),
{
    step_unit == unit && match phase {
        Phase::Open => true,
        Phase::Committed | Phase::Breached => false,
    }
}

/// The state of a pass after the statuses of its steps, newest first.
pub open spec fn spec_pass(pass: Pass, statuses: Seq<Compensation>) -> Pass
    decreases statuses.len(),
{
    if statuses.len() == 0 {
        pass
    } else {
        spec_pass(spec_pass_step(pass, statuses[0]), statuses.drop_first())
    }
}

/// V22. A stopped pass stays stopped after any run of statuses.
pub proof fn lemma_a_stopped_pass_stays_stopped(statuses: Seq<Compensation>)
    ensures
        spec_pass(Pass::Stopped, statuses) == Pass::Stopped,
    decreases statuses.len(),
{
    if statuses.len() > 0 {
        lemma_a_stopped_pass_stays_stopped(statuses.drop_first());
    }
}

/// V22. Only the four statuses that leave the effect gone or fenced out
/// are a success. `InDoubt`, a source failure and an unknown status are
/// not.
pub proof fn theorem_only_a_gone_or_fenced_effect_is_a_success()
    ensures
        spec_compensated(Compensation::Restored),
        spec_compensated(Compensation::NotLanded),
        !spec_compensated(Compensation::InDoubt),
        !spec_compensated(Compensation::Conflict),
        !spec_compensated(Compensation::Expired),
        !spec_compensated(Compensation::RefusedOpen),
        !spec_compensated(Compensation::NeedsAuthorization),
        !spec_compensated(Compensation::Unknown),
{
}

/// V22. The pass reaches the step at index `i` of its newest-first suffix
/// only when every newer step gave a success.
pub proof fn theorem_a_step_runs_only_after_newer_successes(
    statuses: Seq<Compensation>,
    i: int,
    j: int,
)
    requires
        0 <= j < i <= statuses.len(),
        spec_pass_runs(spec_pass(Pass::Running, statuses.take(i))),
    ensures
        spec_compensated(statuses[j]),
    decreases i,
{
    let rest = statuses.drop_first();
    assert(statuses.take(i).drop_first() =~= rest.take(i - 1));
    if !spec_compensated(statuses[0]) {
        lemma_a_stopped_pass_stays_stopped(rest.take(i - 1));
    } else if j > 0 {
        assert(rest[j - 1] == statuses[j]);
        theorem_a_step_runs_only_after_newer_successes(rest, i - 1, j - 1);
    }
}

/// V22. After the first status that is not a success, no older step of the
/// suffix compensates.
pub proof fn theorem_no_step_runs_after_a_failure(statuses: Seq<Compensation>, j: int, i: int)
    requires
        0 <= j < i <= statuses.len(),
        !spec_compensated(statuses[j]),
    ensures
        !spec_pass_runs(spec_pass(Pass::Running, statuses.take(i))),
{
    if spec_pass_runs(spec_pass(Pass::Running, statuses.take(i))) {
        theorem_a_step_runs_only_after_newer_successes(statuses, i, j);
    }
}

/// V22. No backward compensation follows a pivot. A P or an R step commits
/// an open unit, and an approved boundary opens a unit with a higher
/// number. Either one refuses the undo of an earlier step.
pub proof fn theorem_no_backward_undo_follows_a_pivot(
    seq: u32,
    pivot: Role,
    violation: bool,
)
    requires
        pivot == Role::P || pivot == Role::R,
        seq < u32::MAX,
    ensures
        !spec_undo_allowed(seq, seq, spec_settle(Phase::Open, Some(pivot), violation)),
        !spec_undo_allowed(seq, spec_strike(seq, true), Phase::Open),
        spec_undo_allowed(seq, seq, Phase::Open),
        !spec_undo_allowed(seq, seq, Phase::Committed),
        !spec_undo_allowed(seq, seq, Phase::Breached),
{
}

/// `crate::reversibility::Fence`: the fence of a target. `Unknown` is the
/// catch-all of the wire.
pub enum Fence {
    None,
    VersionCas,
    KeyedCreate,
    HarnessHistory,
    Unknown,
}

impl Clone for Fence {
    fn clone(&self) -> (r: Self)
        ensures
            r == *self,
    {
        *self
    }
}

impl Copy for Fence {}

/// `crate::reversibility::kernel::FenceStep`: the branch of a fenced
/// compensation.
pub enum FenceStep {
    Undo,
    Bump,
    Conflict,
}

impl Clone for FenceStep {
    fn clone(&self) -> (r: Self)
        ensures
            r == *self,
    {
        *self
    }
}

impl Copy for FenceStep {}

/// `crate::reversibility::kernel::FenceGuard`: the guard of the write of a
/// fence step.
pub enum FenceGuard {
    Post,
    Before,
}

impl Clone for FenceGuard {
    fn clone(&self) -> (r: Self)
        ensures
            r == *self,
    {
        *self
    }
}

impl Copy for FenceGuard {}

/// Only `VersionCas` and `KeyedCreate` fence a remote target (O16).
pub open spec fn spec_remote_fence(fence: Fence) -> bool {
    fence == Fence::VersionCas || fence == Fence::KeyedCreate
}

// mirror: crates/autumn-harvest-agent/src/reversibility/kernel.rs remote_fence
pub fn remote_fence(fence: Fence) -> (r: bool)
    ensures
        r == spec_remote_fence(fence),
{
    match fence {
        Fence::VersionCas | Fence::KeyedCreate => true,
        Fence::None | Fence::HarnessHistory | Fence::Unknown => false,
    }
}

/// A remote target is `Clean` only with a remote fence, else `Residue`
/// (V18).
pub open spec fn spec_fenced_class(class: Reversibility, fence: Fence) -> Reversibility {
    if class == Reversibility::Clean && !spec_remote_fence(fence) {
        Reversibility::Residue
    } else {
        class
    }
}

// mirror: crates/autumn-harvest-agent/src/reversibility/kernel.rs fenced_class
pub fn fenced_class(class: Reversibility, fence: Fence) -> (r: Reversibility)
    ensures
        r == spec_fenced_class(class, fence),
{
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

/// The branch of a fenced compensation from what the target holds (V18).
pub open spec fn spec_fence_step(at_post: bool, at_before: bool) -> FenceStep {
    if at_post && !at_before {
        FenceStep::Undo
    } else if at_before && !at_post {
        FenceStep::Bump
    } else {
        FenceStep::Conflict
    }
}

// mirror: crates/autumn-harvest-agent/src/reversibility/kernel.rs fence_step
pub fn fence_step(at_post: bool, at_before: bool) -> (r: FenceStep)
    ensures
        r == spec_fence_step(at_post, at_before),
{
    if at_post && !at_before {
        FenceStep::Undo
    } else if at_before && !at_post {
        FenceStep::Bump
    } else {
        FenceStep::Conflict
    }
}

/// The guard of the write of a fence step (V18).
pub open spec fn spec_fence_guard(step: FenceStep) -> Option<FenceGuard> {
    match step {
        FenceStep::Undo => Some(FenceGuard::Post),
        FenceStep::Bump => Some(FenceGuard::Before),
        FenceStep::Conflict => None,
    }
}

// mirror: crates/autumn-harvest-agent/src/reversibility/kernel.rs fence_guard
pub fn fence_guard(step: FenceStep) -> (r: Option<FenceGuard>)
    ensures
        r == spec_fence_guard(step),
{
    match step {
        FenceStep::Undo => Some(FenceGuard::Post),
        FenceStep::Bump => Some(FenceGuard::Before),
        FenceStep::Conflict => None,
    }
}

/// The status of a fence step once its guarded write landed or not.
pub open spec fn spec_fence_status(step: FenceStep, landed: bool) -> Compensation {
    if step == FenceStep::Undo && landed {
        Compensation::Restored
    } else if step == FenceStep::Bump && landed {
        Compensation::Fenced
    } else {
        Compensation::Conflict
    }
}

// mirror: crates/autumn-harvest-agent/src/reversibility/kernel.rs fence_status
pub fn fence_status(step: FenceStep, landed: bool) -> (r: Compensation)
    ensures
        r == spec_fence_status(step, landed),
{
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

/// The write counter of a target after one write under `guard`. The
/// target is at `ver`. A write that lands bumps the counter, and a failed
/// guard changes nothing. `v0` is the pre-call state and `post` the
/// post-call version. For `KeyedCreate`, `v0` is the absent name, and a
/// delete or a tombstone leaves the name taken, at a higher version.
pub open spec fn spec_guarded_write(ver: nat, guard: Option<FenceGuard>, v0: nat, post: nat) -> nat {
    match guard {
        Some(FenceGuard::Post) => if ver == post { ver + 1 } else { ver },
        Some(FenceGuard::Before) => if ver == v0 { ver + 1 } else { ver },
        None => ver,
    }
}

/// The step that the compensation takes on a read of `read`.
pub open spec fn spec_step_at(read: nat, v0: nat, post: nat) -> FenceStep {
    spec_fence_step(read == post, read == v0)
}

/// The counter after the compensation: it read `read`, and its guarded
/// write met `write`.
pub open spec fn spec_after_compensation(read: nat, write: nat, v0: nat, post: nat) -> nat {
    spec_guarded_write(write, spec_fence_guard(spec_step_at(read, v0, post)), v0, post)
}

/// V18. Under a monotonic counter, the fence branch restores or deletes
/// only at the post-call version and bumps only at `v0`. Its write lands
/// only where its read branched. Another writer may move the counter
/// between the read and the write, and the branch still never overwrites
/// that write. The counter after it is above `v0`, so the forward
/// precondition is false. This holds for `VersionCas` and `KeyedCreate`.
pub proof fn theorem_the_fence_branch_leaves_the_forward_precondition_false(
    read: nat,
    write: nat,
    v0: nat,
    post: nat,
)
    requires
        v0 < post,
        v0 <= read,
        read <= write,
    ensures
        spec_step_at(read, v0, post) == FenceStep::Undo ==> read == post,
        spec_step_at(read, v0, post) == FenceStep::Bump ==> read == v0,
        spec_after_compensation(read, write, v0, post) != write ==> write == read,
        spec_after_compensation(read, write, v0, post) != write ==> spec_step_at(read, v0, post)
            != FenceStep::Conflict,
        spec_after_compensation(read, write, v0, post) >= write,
        spec_after_compensation(read, write, v0, post) > v0,
{
}

/// V18. The status of the branch is `Restored` or `Fenced` only when its
/// guarded write landed where the read branched. Each other case is
/// `Conflict`, and then nothing was written.
pub proof fn theorem_a_fence_status_reports_only_a_landed_write(
    read: nat,
    write: nat,
    v0: nat,
    post: nat,
)
    requires
        v0 < post,
        v0 <= read,
        read <= write,
    ensures
        spec_fence_status(
            spec_step_at(read, v0, post),
            spec_after_compensation(read, write, v0, post) != write,
        ) == Compensation::Restored ==> write == post,
        spec_fence_status(
            spec_step_at(read, v0, post),
            spec_after_compensation(read, write, v0, post) != write,
        ) == Compensation::Fenced ==> write == v0,
        spec_fence_status(
            spec_step_at(read, v0, post),
            spec_after_compensation(read, write, v0, post) != write,
        ) == Compensation::Conflict ==> spec_after_compensation(read, write, v0, post) == write,
{
}

/// V18, for good. Each later write only raises the counter, so it stays
/// above `v0`. A late forward guarded by the pre-call state then never
/// lands, at any later version.
pub proof fn theorem_a_late_forward_never_lands_after_a_compensation(
    read: nat,
    write: nat,
    later: nat,
    v0: nat,
    post: nat,
)
    requires
        v0 < post,
        v0 <= read,
        read <= write,
        spec_after_compensation(read, write, v0, post) <= later,
    ensures
        later != v0,
        spec_guarded_write(later, Some(FenceGuard::Before), v0, post) == later,
{
}

/// V18. A remote target is `Clean` only with a remote fence. The cap never
/// raises a class, and it leaves each class but `Clean` as it is.
pub proof fn theorem_a_remote_target_is_clean_only_with_a_fence(class: Reversibility, fence: Fence)
    ensures
        spec_fenced_class(class, fence) == Reversibility::Clean ==> spec_remote_fence(fence),
        spec_class_rank(spec_fenced_class(class, fence)) >= spec_class_rank(class),
        class != Reversibility::Clean ==> spec_fenced_class(class, fence) == class,
        !spec_remote_fence(Fence::None),
        !spec_remote_fence(Fence::HarnessHistory),
        !spec_remote_fence(Fence::Unknown),
{
}

/// `crate::reversibility::kernel::Lookup`: how a tool finds a call by its
/// effect key.
pub enum Lookup {
    None,
    Eventual,
    Strong,
}

impl Clone for Lookup {
    fn clone(&self) -> (r: Self)
        ensures
            r == *self,
    {
        *self
    }
}

impl Copy for Lookup {}

/// `crate::reversibility::kernel::Provenance`: the proof of presence that a
/// reconcile reports.
pub enum Provenance {
    None,
    KeyName,
    KeyStamp,
}

impl Clone for Provenance {
    fn clone(&self) -> (r: Self)
        ensures
            r == *self,
    {
        *self
    }
}

impl Copy for Provenance {}

/// A lookup sees each write that landed (V19).
pub open spec fn spec_strong_lookup(lookup: Lookup) -> bool {
    lookup == Lookup::Strong
}

// mirror: crates/autumn-harvest-agent/src/reversibility/kernel.rs strong_lookup
pub fn strong_lookup(lookup: Lookup) -> (r: bool)
    ensures
        r == spec_strong_lookup(lookup),
{
    match lookup {
        Lookup::Strong => true,
        Lookup::None | Lookup::Eventual => false,
    }
}

/// A reconcile proved presence by key (V19): the object is at a key name,
/// or the write that gave the post-call version stamped the key.
pub open spec fn spec_key_proved(provenance: Provenance, name_keyed: bool, stamp_at_post: bool) -> bool {
    (provenance == Provenance::KeyName && name_keyed) || (provenance == Provenance::KeyStamp
        && stamp_at_post)
}

// mirror: crates/autumn-harvest-agent/src/reversibility/kernel.rs key_proved
pub fn key_proved(provenance: Provenance, name_keyed: bool, stamp_at_post: bool) -> (r: bool)
    ensures
        r == spec_key_proved(provenance, name_keyed, stamp_at_post),
{
    match provenance {
        Provenance::KeyName => name_keyed,
        Provenance::KeyStamp => stamp_at_post,
        Provenance::None => false,
    }
}

/// The verdict that the harness keeps for the reconcile of a compensable
/// call (V19).
pub open spec fn spec_kept_verdict(lookup: Lookup, verdict: Verdict, at_v0: bool) -> Verdict {
    if verdict == Verdict::Landed {
        Verdict::Landed
    } else if verdict == Verdict::NotLanded && spec_strong_lookup(lookup) && at_v0 {
        Verdict::NotLanded
    } else {
        Verdict::Unknowable
    }
}

// mirror: crates/autumn-harvest-agent/src/reversibility/kernel.rs kept_verdict
pub fn kept_verdict(lookup: Lookup, verdict: Verdict, at_v0: bool) -> (r: Verdict)
    ensures
        r == spec_kept_verdict(lookup, verdict, at_v0),
{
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

/// The `IfPresent` rule (V19): the token of a reconcile compensates only on
/// a kept `Landed`, a strong lookup and a proof by key.
pub open spec fn spec_if_present(lookup: Lookup, verdict: Verdict, proved: bool) -> bool {
    spec_strong_lookup(lookup) && proved && verdict == Verdict::Landed
}

// mirror: crates/autumn-harvest-agent/src/reversibility/kernel.rs if_present
pub fn if_present(lookup: Lookup, verdict: Verdict, proved: bool) -> (r: bool)
    ensures
        r == spec_if_present(lookup, verdict, proved),
{
    strong_lookup(lookup) && proved && match verdict {
        Verdict::Landed => true,
        Verdict::NotLanded | Verdict::Unknowable => false,
    }
}

/// A compensation status schedules a readback: a `NotLanded` of a token
/// with no remote fence.
pub open spec fn spec_readback_due(status: Compensation, fenced: bool) -> bool {
    !fenced && status == Compensation::NotLanded
}

// mirror: crates/autumn-harvest-agent/src/reversibility/kernel.rs readback_due
pub fn readback_due(status: Compensation, fenced: bool) -> (r: bool)
    ensures
        r == spec_readback_due(status, fenced),
{
    !fenced && match status {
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

/// V19. `IfPresent` lets a token compensate only on a key-provenance
/// predicate. Similar content or an id from the result is no provenance, so
/// a reconcile with no proof by key keeps no token.
pub proof fn theorem_if_present_needs_a_proof_by_key(
    lookup: Lookup,
    verdict: Verdict,
    provenance: Provenance,
    name_keyed: bool,
    stamp_at_post: bool,
)
    ensures
        spec_if_present(lookup, verdict, spec_key_proved(provenance, name_keyed, stamp_at_post))
            ==> spec_strong_lookup(lookup) && verdict == Verdict::Landed && (
        (provenance == Provenance::KeyName && name_keyed) || (provenance == Provenance::KeyStamp
            && stamp_at_post)),
        !spec_if_present(lookup, verdict, spec_key_proved(Provenance::None, name_keyed, stamp_at_post)),
        !spec_if_present(Lookup::Eventual, verdict, true),
        !spec_if_present(Lookup::None, verdict, true),
{
}

/// V19. A kept `NotLanded` needs a strong lookup at the pre-call state. An
/// eventually consistent lookup never gives `NotLanded`, and no input lifts
/// a verdict to `Landed`.
pub proof fn theorem_a_kept_not_landed_needs_a_strong_lookup_at_v0(
    lookup: Lookup,
    verdict: Verdict,
    at_v0: bool,
)
    ensures
        spec_kept_verdict(lookup, verdict, at_v0) == Verdict::NotLanded ==> verdict
            == Verdict::NotLanded && spec_strong_lookup(lookup) && at_v0,
        spec_kept_verdict(Lookup::Eventual, verdict, at_v0) != Verdict::NotLanded,
        spec_kept_verdict(lookup, verdict, at_v0) == Verdict::Landed ==> verdict
            == Verdict::Landed,
{
}

/// V19. An unknown reconcile gives P and escalation. The merge keeps the
/// kind `Unknown`, which pends under `Enforce`. With no `HarnessVerified`
/// basis, a shared call then takes the role P.
pub proof fn theorem_an_unknown_reconcile_gives_p_and_escalation(
    lookup: Lookup,
    at_v0: bool,
    bound: Role,
    exec: Role,
    token: bool,
)
    requires
        bound != Role::Local,
    ensures
        spec_merge(OutcomeKind::Unknown, spec_kept_verdict(lookup, Verdict::Unknowable, at_v0))
            == OutcomeKind::Unknown,
        spec_pends(OutcomeKind::Unknown, RevMode::Enforce),
        spec_outcome_role(Landed::Unknown, bound, exec, token, false) == Some(Role::P),
{
}

/// V19. A landed reconcile that the `IfPresent` rule refuses keeps no
/// token. With no `HarnessVerified` basis, its C execution role reads as P.
pub proof fn theorem_a_landed_reconcile_without_a_proof_is_p(lookup: Lookup, bound: Role)
    ensures
        spec_outcome_role(
            Landed::Effect,
            bound,
            Role::C,
            spec_if_present(lookup, Verdict::Landed, false),
            false,
        ) == Some(Role::P),
{
}

/// Issue #3042. Only a `NotLanded` of an unfenced token schedules a
/// readback. A fenced token gives `Fenced`, so it needs none.
pub proof fn theorem_only_an_unfenced_not_landed_schedules_a_readback(
    status: Compensation,
    fenced: bool,
)
    ensures
        spec_readback_due(status, fenced) ==> status == Compensation::NotLanded && !fenced,
        !spec_readback_due(status, true),
{
}

/// V24. The bound of a token that the harness keeps (issues #3033 and
/// #3047). It is the lower of the tool bound and `anchor + window`, and
/// the sum saturates. A window of zero or less keeps no token.
pub open spec fn spec_undo_valid_until(tool: Option<i64>, anchor: i64, window: i64) -> Option<i64> {
    if window <= 0 {
        None
    } else {
        let horizon: i64 = if anchor as int + window as int > i64::MAX as int {
            i64::MAX
        } else {
            (anchor + window) as i64
        };
        match tool {
            Some(bound) => if bound < horizon {
                Some(bound)
            } else {
                Some(horizon)
            },
            None => Some(horizon),
        }
    }
}

// mirror: crates/autumn-harvest-agent/src/reversibility/kernel.rs undo_valid_until
pub fn undo_valid_until(tool: Option<i64>, anchor: i64, window: i64) -> (r: Option<i64>)
    ensures
        r == spec_undo_valid_until(tool, anchor, window),
{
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

/// V24. A token keeps a `Remote` copy only with an expiry at or before its
/// bound (issue #3047).
pub open spec fn spec_remote_expiry_kept(expiry: Option<i64>, valid_until: i64) -> bool {
    match expiry {
        Some(at) => at <= valid_until,
        None => false,
    }
}

// mirror: crates/autumn-harvest-agent/src/reversibility/kernel.rs remote_expiry_kept
pub fn remote_expiry_kept(expiry: Option<i64>, valid_until: i64) -> (r: bool)
    ensures
        r == spec_remote_expiry_kept(expiry, valid_until),
{
    match expiry {
        Some(at) => at <= valid_until,
        None => false,
    }
}

/// V24. The clamp never raises a tool bound, and never passes `anchor +
/// window`. A window of zero or less keeps no token (issue #3033).
pub proof fn theorem_the_clamp_never_raises_a_tool_bound(
    tool: Option<i64>,
    anchor: i64,
    window: i64,
)
    ensures
        window <= 0 ==> spec_undo_valid_until(tool, anchor, window) == None::<i64>,
        window > 0 ==> spec_undo_valid_until(tool, anchor, window) is Some,
        spec_undo_valid_until(tool, anchor, window) matches Some(kept) ==> kept as int
            <= anchor as int + window as int,
        spec_undo_valid_until(tool, anchor, window) matches Some(kept) ==> (tool matches Some(
            bound,
        ) ==> kept <= bound),
        spec_undo_valid_until(tool, anchor, window) matches Some(kept) ==> (tool == Some(kept)
            || kept == i64::MAX || kept as int == anchor as int + window as int),
{
}

/// V24. A kept copy never outlives its token, and a copy with no expiry is
/// never kept (issue #3047).
pub proof fn theorem_a_kept_copy_never_outlives_its_token(expiry: Option<i64>, valid_until: i64)
    ensures
        spec_remote_expiry_kept(expiry, valid_until) ==> (expiry matches Some(at) && at
            <= valid_until),
        !spec_remote_expiry_kept(None, valid_until),
{
}

/// V24. A copy that the clamped token keeps expires no later than `anchor +
/// window`. So the undo window bounds the life of each remote copy. An
/// erasure that cannot reach the copy waits at most that long (issues
/// #3033 and #3047).
pub proof fn theorem_the_window_bounds_each_kept_copy(
    tool: Option<i64>,
    anchor: i64,
    window: i64,
    expiry: Option<i64>,
)
    ensures
        spec_undo_valid_until(tool, anchor, window) matches Some(kept) ==> (
        spec_remote_expiry_kept(expiry, kept) ==> (expiry matches Some(at) && at as int
            <= anchor as int + window as int)),
{
}

/// A post-terminal undo may act on the tree of this root (V21, issue
/// #3048).
pub open spec fn spec_root_undoable(
    terminal: bool,
    continued: bool,
    migrated: bool,
    durable: bool,
) -> bool {
    terminal && !continued && !migrated && !durable
}

// mirror: crates/autumn-harvest-agent/src/reversibility/kernel.rs root_undoable
pub fn root_undoable(terminal: bool, continued: bool, migrated: bool, durable: bool) -> (r: bool)
    ensures
        r == spec_root_undoable(terminal, continued, migrated, durable),
{
    terminal && !continued && !migrated && !durable
}

/// A post-terminal undo admits this token (V21, issue #3048).
pub open spec fn spec_token_undoable(
    unit_open: bool,
    state: TokenState,
    unfinished: u32,
    inverse_idempotent: bool,
    valid_until: Option<i64>,
    now: i64,
) -> bool {
    unit_open && spec_may_compensate(state, unfinished, inverse_idempotent) && (
    valid_until matches Some(until) && until > now)
}

// mirror: crates/autumn-harvest-agent/src/reversibility/kernel.rs token_undoable
pub fn token_undoable(
    unit_open: bool,
    state: TokenState,
    unfinished: u32,
    inverse_idempotent: bool,
    valid_until_ms: Option<i64>,
    now_ms: i64,
) -> (r: bool)
    ensures
        r == spec_token_undoable(
            unit_open,
            state,
            unfinished,
            inverse_idempotent,
            valid_until_ms,
            now_ms,
        ),
{
    unit_open && may_compensate(state, unfinished, inverse_idempotent) && match valid_until_ms {
        Some(until) => until > now_ms,
        None => false,
    }
}

/// V21. Admission refuses a root that is not terminal, a root that
/// continued as new or moved shards, and a durable agent. Only a root that
/// ended for good admits.
pub proof fn theorem_admission_refuses_a_live_continued_or_durable_root(
    terminal: bool,
    continued: bool,
    migrated: bool,
    durable: bool,
)
    ensures
        !spec_root_undoable(false, continued, migrated, durable),
        !spec_root_undoable(terminal, true, migrated, durable),
        !spec_root_undoable(terminal, continued, true, durable),
        !spec_root_undoable(terminal, continued, migrated, true),
        spec_root_undoable(true, false, false, false),
{
}

/// V21. Admission refuses a token of a committed unit, a token whose bound
/// is absent or past, and a token that an earlier status settled.
pub proof fn theorem_admission_refuses_a_committed_unbounded_or_settled_token(
    unit_open: bool,
    state: TokenState,
    unfinished: u32,
    idempotent: bool,
    valid_until: Option<i64>,
    now: i64,
)
    ensures
        !spec_token_undoable(false, state, unfinished, idempotent, valid_until, now),
        !spec_token_undoable(unit_open, state, unfinished, idempotent, None, now),
        !spec_token_undoable(
            unit_open,
            TokenState::Settled,
            unfinished,
            idempotent,
            valid_until,
            now,
        ),
        valid_until matches Some(until) && until <= now ==> !spec_token_undoable(
            unit_open,
            state,
            unfinished,
            idempotent,
            valid_until,
            now,
        ),
        spec_token_undoable(unit_open, state, unfinished, idempotent, valid_until, now) ==> (
        valid_until matches Some(until) && until > now),
{
}

/// V20 and V21. A token that admission takes after the fold of every
/// earlier run is open in that fold. A token that any earlier status
/// settled is never admitted again, so a restart of the compensation run
/// compensates no token twice.
pub proof fn theorem_a_restart_takes_no_settled_token(
    earlier: Seq<Compensation>,
    i: int,
    unfinished: u32,
    idempotent: bool,
    valid_until: Option<i64>,
    now: i64,
)
    requires
        0 <= i < earlier.len(),
        spec_settles(earlier[i]),
    ensures
        !spec_token_undoable(
            true,
            spec_fold_tokens(TokenState::Open, earlier),
            unfinished,
            idempotent,
            valid_until,
            now,
        ),
{
    theorem_one_settling_status_settles_the_whole_fold(TokenState::Open, earlier, i);
}

/// The unfinished attempts after each recorded attempt in order. Each entry
/// says whether the history holds a result for the attempt.
pub open spec fn spec_count_attempts(unfinished: u32, finished: Seq<bool>) -> u32
    decreases finished.len(),
{
    if finished.len() == 0 {
        unfinished
    } else {
        spec_count_attempts(spec_count_attempt(unfinished, finished[0]), finished.drop_first())
    }
}

/// V20. The count of unfinished attempts never goes down.
pub proof fn lemma_the_attempt_count_never_goes_down(unfinished: u32, finished: Seq<bool>)
    ensures
        spec_count_attempts(unfinished, finished) >= unfinished,
    decreases finished.len(),
{
    if finished.len() > 0 {
        lemma_the_attempt_count_never_goes_down(
            spec_count_attempt(unfinished, finished[0]),
            finished.drop_first(),
        );
    }
}

/// V20, across a restart after a lost result (issue #2975). When any
/// attempt of any earlier run has no recorded result, admission never takes
/// the token of an inverse that is not idempotent. No recorded status and
/// no finished attempt changes that.
pub proof fn theorem_an_unfinished_attempt_refuses_a_plain_inverse(
    unfinished: u32,
    finished: Seq<bool>,
    i: int,
    unit_open: bool,
    state: TokenState,
    valid_until: Option<i64>,
    now: i64,
)
    requires
        0 <= i < finished.len(),
        !finished[i],
    ensures
        spec_count_attempts(unfinished, finished) > 0,
        !spec_token_undoable(
            unit_open,
            state,
            spec_count_attempts(unfinished, finished),
            false,
            valid_until,
            now,
        ),
    decreases finished.len(),
{
    let next = spec_count_attempt(unfinished, finished[0]);
    if i == 0 {
        lemma_the_attempt_count_never_goes_down(next, finished.drop_first());
    } else {
        assert(finished.drop_first()[i - 1] == finished[i]);
        theorem_an_unfinished_attempt_refuses_a_plain_inverse(
            next,
            finished.drop_first(),
            i - 1,
            unit_open,
            state,
            valid_until,
            now,
        );
    }
}

/// The class that the recorder keeps from phase 3 on (V23, issue #3052).
/// A held undo or a tool that compensates keeps a class below
/// `Irreversible`. Without either it is the clamp.
pub open spec fn spec_lift(class: Reversibility, verified: bool, compensable: bool) -> Reversibility {
    spec_clamp(class, verified || compensable)
}

// mirror: crates/autumn-harvest-agent/src/reversibility/kernel.rs lift
pub fn lift(class: Reversibility, verified: bool, compensable: bool) -> (r: Reversibility)
    ensures
        r == spec_lift(class, verified, compensable),
{
    clamp(class, verified || compensable)
}

/// The class that pivot accounting accepts for a captured call (V23,
/// issue #3052). Only an enforced precondition lowers the bound, and
/// only to the captured class.
pub open spec fn spec_accepted_class(
    bound: Reversibility,
    captured: Reversibility,
    enforced: bool,
) -> Reversibility {
    if enforced && bound != Reversibility::Unknown && spec_class_rank(captured)
        < spec_class_rank(bound) {
        captured
    } else {
        bound
    }
}

// mirror: crates/autumn-harvest-agent/src/reversibility/kernel.rs accepted_class
pub fn accepted_class(bound: Reversibility, captured: Reversibility, enforced: bool) -> (r:
    Reversibility)
    ensures
        r == spec_accepted_class(bound, captured, enforced),
{
    let known = !matches!(bound, Reversibility::Unknown);
    if enforced && known && captured.rank() < bound.rank() {
        captured
    } else {
        bound
    }
}

/// Whether a tool gets the basis `HarnessVerified` (V23, issue #3052).
pub open spec fn spec_harness_verified(listed: bool, confined: bool, workspace: bool) -> bool {
    confined || (listed && !workspace)
}

// mirror: crates/autumn-harvest-agent/src/reversibility/kernel.rs harness_verified
pub fn harness_verified(listed: bool, confined: bool, workspace: bool) -> (r: bool)
    ensures
        r == spec_harness_verified(listed, confined, workspace),
{
    confined || (listed && !workspace)
}

/// The class of a call with an undo bound at the time `t` (V24, issue
/// #3052). From the bound on, and with no bound, a known class reads as
/// `Irreversible`.
pub open spec fn spec_rev_at(class: Reversibility, valid_until: Option<i64>, t: i64) -> Reversibility {
    match valid_until {
        Some(until) => if t < until {
            class
        } else {
            spec_clamp(class, false)
        },
        None => spec_clamp(class, false),
    }
}

// mirror: crates/autumn-harvest-agent/src/reversibility/kernel.rs rev_at
pub fn rev_at(class: Reversibility, valid_until: Option<i64>, t: i64) -> (r: Reversibility)
    ensures
        r == spec_rev_at(class, valid_until, t),
{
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

/// The role of a recorded class in a run that read it under the lift or
/// not (issue #3052). A lifted run reads the recorded bound with no second
/// clamp. Local still needs a confined or a verified call.
pub open spec fn spec_lifted_role(
    scope: ToolEffect,
    class: Reversibility,
    verified: bool,
    lifted: bool,
    confined: bool,
    retriable: bool,
) -> Role {
    let c = spec_clamp(class, verified || lifted);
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

// mirror: crates/autumn-harvest-agent/src/reversibility/kernel.rs lifted_role
pub fn lifted_role(
    scope: ToolEffect,
    class: Reversibility,
    verified: bool,
    lifted: bool,
    confined: bool,
    retriable: bool,
) -> (r: Role)
    ensures
        r == spec_lifted_role(scope, class, verified, lifted, confined, retriable),
{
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

/// V23. The lift is the clamp without a held undo and without a tool that
/// compensates. With either, it keeps the class as declared.
pub proof fn theorem_the_lift_is_the_clamp_without_a_held_undo(
    class: Reversibility,
    verified: bool,
    compensable: bool,
)
    ensures
        spec_lift(class, verified, false) == spec_clamp(class, verified),
        verified || compensable ==> spec_lift(class, verified, compensable) == class,
        spec_class_rank(spec_lift(class, verified, compensable)) <= spec_class_rank(
            spec_clamp(class, verified),
        ),
        spec_class_rank(class) <= spec_class_rank(spec_lift(class, verified, compensable)),
{
}

/// V23. Pivot accounting accepts a class at most at the bound. Only an
/// enforced precondition lowers it, only to the captured class, and never
/// from `Unknown`.
pub proof fn theorem_only_an_enforced_precondition_lowers_a_class(
    bound: Reversibility,
    captured: Reversibility,
    enforced: bool,
)
    ensures
        spec_class_rank(spec_accepted_class(bound, captured, enforced)) <= spec_class_rank(bound),
        !enforced ==> spec_accepted_class(bound, captured, enforced) == bound,
        spec_accepted_class(Reversibility::Unknown, captured, enforced) == Reversibility::Unknown,
        spec_accepted_class(bound, captured, enforced) == bound || spec_accepted_class(
            bound,
            captured,
            enforced,
        ) == captured,
{
}

/// V23. An unconfined workspace tool never gets `HarnessVerified`, so its
/// class below `Irreversible` counts only through `compensates()`. A
/// confined tool always gets it.
pub proof fn theorem_an_unconfined_workspace_tool_is_not_harness_verified(listed: bool)
    ensures
        !spec_harness_verified(listed, false, true),
        spec_harness_verified(listed, true, true),
        spec_harness_verified(true, false, false),
        !spec_harness_verified(false, false, false),
{
}

/// V23. A run that is not lifted reads each role as before phase 3. In a
/// lifted run, a C role needs a class below `Irreversible`. Without a held
/// undo or `compensates()` the recorder raised that class, so the call
/// reads as R or P.
pub proof fn theorem_the_lift_changes_no_unlifted_role(
    scope: ToolEffect,
    class: Reversibility,
    verified: bool,
    compensable: bool,
    confined: bool,
    retriable: bool,
)
    ensures
        spec_lifted_role(scope, class, verified, false, confined, retriable) == spec_role(
            scope,
            class,
            verified,
            confined,
            retriable,
        ),
        spec_lifted_role(
            scope,
            spec_lift(class, verified, compensable),
            verified,
            true,
            confined,
            retriable,
        ) == Role::C ==> (verified || compensable) && class != Reversibility::Unknown
            && class != Reversibility::Irreversible,
{
}

/// V24. The class of a token never falls as time passes. Before its bound
/// it is its own class. From the bound on, and with no bound, a known
/// class is `Irreversible`.
pub proof fn theorem_the_class_at_a_time_never_falls(
    class: Reversibility,
    valid_until: Option<i64>,
    t: i64,
    u: i64,
)
    requires
        t <= u,
    ensures
        spec_class_rank(spec_rev_at(class, valid_until, t)) <= spec_class_rank(
            spec_rev_at(class, valid_until, u),
        ),
        valid_until matches Some(until) && t < until ==> spec_rev_at(class, valid_until, t)
            == class,
        valid_until matches Some(until) && until <= t ==> spec_rev_at(class, valid_until, t)
            == spec_clamp(class, false),
        spec_rev_at(class, None, t) == spec_clamp(class, false),
{
}

} // verus!
