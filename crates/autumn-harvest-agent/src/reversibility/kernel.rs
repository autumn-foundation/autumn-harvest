//! The pure gate kernel of the reversibility axis (issue #2986).
//!
//! Section 1.4 of `docs/design/DESIGN-2972.md` holds the policy table and
//! its modifiers. Section 7 of `docs/design/DESIGN-2972-0-types.md` states
//! V1 to V4. `formal/verus/src/agent_reversibility.rs` proves them for every
//! input. No runtime path calls the kernel yet. Issue #2999 wires it into
//! `decide_calls`.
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
//! Each function is `const` and does no I/O. A Verus copy of each function
//! that reads no [`Basis`] must equal its body, so edit both together.

use crate::tool::ToolEffect;

use super::{Basis, CallClass, Reversibility};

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

/// The class that the gate reads until phase 3.
///
/// A class on a basis other than `HarnessVerified` reads as
/// `Irreversible`, because no token or compensation exists before phase 3.
/// The clamp never lowers a class, so an `Unknown` class stays `Unknown`.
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

#[cfg(test)]
mod tests {
    use super::{
        Cell, Gate, Gated, cell_gate, clamp, final_gate, gated, gated_class, join, leq, scope_rank,
        stricter, table, verified,
    };
    use crate::reversibility::{Basis, CallClass, Reversibility};
    use crate::tool::ToolEffect;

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
}
