//! The role of a call and the phase of a unit.
//!
//! Section 1.5 of `docs/design/DESIGN-2972.md` holds the pivot rule. These
//! types stay free of serde, so the kernel and its Verus copy match.

/// The role of one call in a unit.
///
/// With approval as the only boundary, the shared roles of each unit match
/// `C* P? R*`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum Role {
    /// A call outside the pivot rule. The table still gates its cell.
    Local,
    /// A shared call that the harness can compensate: class `Clean` or
    /// `Residue`.
    C,
    /// An `Irreversible` call that is retriable on a trusted basis.
    R,
    /// A pivot: any other call.
    P,
}

/// The phase of a unit.
///
/// A violation only raises the phase.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum Phase {
    /// No pivot ran yet. A C call keeps the unit open.
    Open,
    /// A P or an R call ran. Only an R call runs without an approval.
    Committed,
    /// A violation broke the unit. Each shared step asks until a boundary.
    Breached,
}
