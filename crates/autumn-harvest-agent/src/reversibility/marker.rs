//! The sealed markers `Confined` and `Builtin`.
//!
//! Each marker has private fields, so code outside this crate cannot build
//! one. An app tool therefore cannot claim confinement or a built-in trust.
//!
//! Each marker also names the concrete type of the tool that built it
//! (issue #2990). An app tool can hold a built-in and forward its marker.
//! The type then differs from the type of the app tool, so the marker does
//! not bind, and the app tool gains no trust.

use std::any::{Any, TypeId};

use crate::tool::Tool;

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
/// let _ = Confined::of::<String>();
/// ```
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct Confined {
    /// The concrete type of the tool that built the value.
    owner: TypeId,
}

impl Confined {
    /// The value for the tool type `T`. Only the sandbox tool builds one.
    /// A unit test also builds one, for a confined test tool.
    #[cfg(any(test, feature = "sandbox"))]
    pub(crate) const fn of<T: Any>() -> Self {
        Self {
            owner: TypeId::of::<T>(),
        }
    }

    /// Whether the value belongs to `tool`, and not to a tool that `tool`
    /// wraps.
    pub(crate) fn binds(self, tool: &dyn Tool) -> bool {
        self.owner == owner(tool)
    }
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
/// let _ = Builtin::entry::<String>("load_skill");
/// ```
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct Builtin {
    /// The concrete type of the tool that built the marker.
    owner: TypeId,
    /// What the marker grants.
    grant: Grant,
}

/// What a [`Builtin`] marker grants.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum Grant {
    /// A fixed list may name the tool under this exact name.
    Entry(&'static str),
    /// The class of the tool derives from the capability of its runtime. No
    /// fixed list names the tool.
    Capability,
}

impl Builtin {
    /// The marker of the built-in tool type `T` under its fixed `name`.
    pub(crate) const fn entry<T: Any>(name: &'static str) -> Self {
        Self {
            owner: TypeId::of::<T>(),
            grant: Grant::Entry(name),
        }
    }

    /// The marker of the built-in tool type `T` whose class derives from the
    /// capability of its runtime. The marker names no list entry, so a
    /// renamed tool gains none.
    #[cfg(feature = "sandbox")]
    pub(crate) const fn capability<T: Any>() -> Self {
        Self {
            owner: TypeId::of::<T>(),
            grant: Grant::Capability,
        }
    }

    /// What the marker grants to `tool`, or `None` when it does not bind.
    ///
    /// A marker binds only to the tool type that built it. An entry grant
    /// also needs the name of `tool` to equal the entry.
    pub(crate) fn grant(self, tool: &dyn Tool) -> Option<Grant> {
        let bound = self.owner == owner(tool)
            && match self.grant {
                Grant::Entry(name) => name == tool.name(),
                Grant::Capability => true,
            };
        bound.then_some(self.grant)
    }
}

/// The concrete type of `tool`. The upcast keeps the vtable of the concrete
/// type, so a wrapper reads as its own type.
fn owner(tool: &dyn Tool) -> TypeId {
    let any: &dyn Any = tool;
    any.type_id()
}
