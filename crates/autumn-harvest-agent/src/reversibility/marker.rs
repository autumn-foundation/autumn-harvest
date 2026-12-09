//! The sealed markers `Confined` and `Builtin`.
//!
//! Each marker has a private field, so code outside this crate cannot build
//! one. An app tool therefore cannot claim confinement or a built-in trust.
//! Issue #2990 adds the crate-private constructors.

/// Proof that every effect of a tool lands in the workspace of the run, or
/// dies with a microVM that has no network.
///
/// Today only a sandbox tool with isolation of at least a microVM and a
/// denied network qualifies. Outside code can name the type:
///
/// ```
/// use autumn_harvest_agent::reversibility::Confined;
///
/// let none: Option<Confined> = None;
/// assert!(none.is_none());
/// ```
///
/// Outside code cannot build a value:
///
/// ```compile_fail
/// use autumn_harvest_agent::reversibility::Confined;
///
/// let _ = Confined { sealed: () };
/// ```
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct Confined {
    sealed: (),
}

/// Proof that a tool is a harness built-in.
///
/// The fixed lists of trusted built-ins match a name only together with this
/// marker. So an app tool that copies a built-in name gains no trust.
/// Outside code can name the type:
///
/// ```
/// use autumn_harvest_agent::reversibility::Builtin;
///
/// let none: Option<Builtin> = None;
/// assert!(none.is_none());
/// ```
///
/// Outside code cannot build a value:
///
/// ```compile_fail
/// use autumn_harvest_agent::reversibility::Builtin;
///
/// let _ = Builtin { sealed: () };
/// ```
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct Builtin {
    sealed: (),
}
