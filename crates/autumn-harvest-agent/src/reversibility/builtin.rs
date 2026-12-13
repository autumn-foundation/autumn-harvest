//! The fixed lists of trusted built-ins and the derivation of a declared
//! call class (issue #2990).
//!
//! Section 5.4 of `docs/design/DESIGN-2972-0-types.md` holds the table that
//! the lists come from. A list entry needs two things: the sealed
//! [`Builtin`](super::Builtin) marker that binds to the tool, and the name
//! of the tool. A name alone never matches, so an app tool that copies a
//! built-in name gains no trust. A marker alone never matches either, so a
//! renamed built-in gains no entry.
//!
//! Issue #2991 adds the rows of the workflow-run tools to
//! [`HARNESS_VERIFIED`]. A workflow-run tool has no marker, so its entry
//! names the tool by its [`WorkflowRun`] value, which also holds its task
//! setting.

use super::class::{Basis, CallClass, Reversibility};
use super::kernel::trusted_retriable;
use super::marker::Grant;
use super::workflow_run::WorkflowRun;
use crate::memory::MEMORY_TOOL;
use crate::skill::LOAD_SKILL_TOOL;
use crate::swarm::{BOARD_TOOL, RELEASE_TOOL, RENEW_TOOL};
use crate::tool::{Tool, declared_retriable};

/// One entry of [`HARNESS_VERIFIED`].
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum Entry {
    /// A native built-in, by the name that its sealed marker binds.
    Builtin(&'static str),
    /// A tool that the workflow runs itself under its task setting.
    Workflow(WorkflowRun),
}

/// The built-ins whose class has the basis `HarnessVerified`.
///
/// The first two entries are the trusted reads. Their `HarnessVerified`
/// basis keeps the clamp from raising their `Clean` class, so the gate reads
/// each call as `(ReadOnly, Clean)`.
///
/// The other entries are the workflow-run tools (issue #2991). The class of
/// a `sweep` depends on its case. Its entry gives `HarnessVerified` only in
/// its Local cases, as [`WorkflowRun::class`] decides. A native marker never
/// matches a workflow entry, so the memory store tool gains nothing from
/// state memory.
///
/// A durable `delegate` has no entry, because it has no Local case (issue
/// #2994). Each entry declares `Clean` in each case that gives it the
/// basis. A verified `Irreversible` Local call would keep its bound on a
/// worker that lost the basis, so such an entry reopens that decision.
pub const HARNESS_VERIFIED: [Entry; 7] = [
    Entry::Builtin(LOAD_SKILL_TOOL),
    Entry::Builtin(BOARD_TOOL),
    Entry::Workflow(WorkflowRun::Followup),
    Entry::Workflow(WorkflowRun::SaveProgress),
    Entry::Workflow(WorkflowRun::StateMemory),
    Entry::Workflow(WorkflowRun::InlineDelegate),
    Entry::Workflow(WorkflowRun::Sweep),
];

/// The built-ins on the trusted R list.
///
/// The harness records `CallClass::retriable` as `true` only for these
/// entries, and only when the tool declares both `retriable` and
/// `idempotent`. The memory store tool leaves the list in phase 3, when its
/// class becomes compensable.
pub const TRUSTED_RETRIABLE: [&str; 2] = [RELEASE_TOOL, MEMORY_TOOL];

/// The built-ins that the record names Local by name.
///
/// `swarm_renew` only moves the lease end of a claim that the member holds.
/// The derivation never grants the role from this list. Until question 30
/// of the hub closes, the workflow grants it only from a recorded fact.
pub const LOCAL_BY_NAME: [&str; 1] = [RENEW_TOOL];

/// The list name that the marker of `tool` binds, or `None`.
///
/// It is `None` for an app tool and for a built-in whose marker names no
/// entry. It is also `None` for a wrapper that forwards the marker of
/// another tool.
fn entry(tool: &dyn Tool) -> Option<&'static str> {
    match tool.builtin()?.grant(tool)? {
        Grant::Entry(name) => Some(name),
        Grant::Capability => None,
    }
}

/// Whether `list` names the built-in `tool`.
fn listed(tool: &dyn Tool, list: &[&str]) -> bool {
    entry(tool).is_some_and(|name| list.contains(&name))
}

/// Whether `tool` rests on one of the two trusted bases for R (hub section
/// 1.5).
///
/// One is a built-in on [`TRUSTED_RETRIABLE`]. The other is an imported
/// MCP tool whose operator entry applies (issue #3056). Both are sealed
/// values of this crate, so an app tool and a wrapper match neither.
fn trusted_r(tool: &dyn Tool) -> bool {
    listed(tool, &TRUSTED_RETRIABLE) || crate::mcp_import::pinned(tool)
}

/// Whether `tool` is a built-in on [`LOCAL_BY_NAME`].
///
/// An app tool of the same name is not, and neither is a tool that wraps
/// the built-in. The answer is a fact for the workflow, not a role.
#[must_use]
pub fn local_by_name(tool: &dyn Tool) -> bool {
    listed(tool, &LOCAL_BY_NAME)
}

/// Whether `tool` holds a [`Confined`](super::Confined) value of its own.
///
/// A wrapper that forwards the value of a tool that it holds is not
/// confined.
#[must_use]
pub fn confined(tool: &dyn Tool) -> bool {
    tool.confinement()
        .is_some_and(|confined| confined.binds(tool))
}

/// The ground of the class that `tool` declares, before the workspace cap.
///
/// [`kernel::harness_verified`](super::kernel::harness_verified) decides
/// `HarnessVerified`: a confined tool, or a built-in on [`HARNESS_VERIFIED`]
/// outside the workspace (V23, issue #3052). A listed workspace tool that is
/// not confined gets `Declared`, as the cap below gives it. A built-in whose
/// class derives from the capability of its runtime gets
/// `CapabilityDerived`. Every other tool gets `Declared`.
fn ground(tool: &dyn Tool, confined: bool) -> Basis {
    let listed = entry(tool).is_some_and(|name| HARNESS_VERIFIED.contains(&Entry::Builtin(name)));
    if super::kernel::harness_verified(listed, confined, tool.uses_workspace()) {
        return Basis::HarnessVerified;
    }
    if listed {
        return Basis::Declared;
    }
    let capability = tool
        .builtin()
        .and_then(|marker| marker.grant(tool))
        .is_some_and(|grant| grant == Grant::Capability);
    if capability {
        Basis::CapabilityDerived
    } else {
        Basis::Declared
    }
}

/// The call class that `tool` declares, before the clamp (issue #2990).
///
/// - The scope is [`Tool::effect`], and the class is
///   [`Tool::reversibility`]. The kernel applies the clamp, so the class
///   stays as declared.
/// - The basis follows the fixed lists and the sealed markers.
/// - `retriable` holds only for a built-in on [`TRUSTED_RETRIABLE`], or an
///   imported MCP tool whose operator entry applies, that declares both
///   `retriable` and `idempotent`. An app tool records `false`.
/// - `confined` holds only for a tool with a `Confined` value of its own.
/// - `declared` is `None`, because the class equals the declaration.
///
/// The result is not yet the bound that [`CallClass::class`] holds. The
/// recorder of phase 1 applies [`clamp`](super::kernel::clamp) and any
/// demotion to `class`. When that changes the class, it sets `declared` to
/// the class here. So the recorded `declared` keeps the declaration, and
/// `class` holds the bound that the gate reads.
///
/// A workspace tool that is not confined can also reach a remote target.
/// Its class is the maximum of `Clean` for its files and its declared class
/// for any other target, which is its declared class. The harness holds the
/// undo of its files only, not of the remote part. So it never gets
/// `HarnessVerified`, and a class below `Irreversible` gets at best
/// `Declared`. The record gives the sandbox in a host process
/// `CapabilityDerived` with an `Irreversible` class, so that case keeps its
/// basis.
#[must_use]
pub fn declared_class(tool: &dyn Tool) -> CallClass {
    let confined = confined(tool);
    let class = tool.reversibility();
    let mut basis = ground(tool, confined);
    let below = class.rank() < Reversibility::Irreversible.rank();
    let capped = tool.uses_workspace() && !confined && (below || basis == Basis::HarnessVerified);
    if capped && basis.trust_rank() < Basis::Declared.trust_rank() {
        basis = Basis::Declared;
    }
    CallClass {
        scope: tool.effect(),
        class,
        basis,
        retriable: trusted_retriable(trusted_r(tool), declared_retriable(tool)),
        confined,
        declared: None,
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use serde_json::Value;

    use super::{Entry, HARNESS_VERIFIED, declared_class};
    use crate::error::AgentError;
    use crate::model::BoxFuture;
    use crate::reversibility::{Basis, Builtin, Reversibility};
    use crate::skill::LOAD_SKILL_TOOL;
    use crate::tool::{Tool, ToolContext, ToolEffect};

    /// A built-in on [`HARNESS_VERIFIED`] that also uses the workspace.
    #[derive(Debug)]
    struct WorkspaceBuiltin {
        class: Reversibility,
    }

    impl Tool for WorkspaceBuiltin {
        fn name(&self) -> &'static str {
            LOAD_SKILL_TOOL
        }

        fn description(&self) -> &'static str {
            "A test built-in."
        }

        fn input_schema(&self) -> Value {
            Value::Null
        }

        fn execute<'a>(
            &'a self,
            _input: Value,
            _ctx: &'a ToolContext,
        ) -> BoxFuture<'a, Result<Value, AgentError>> {
            Box::pin(std::future::ready(Ok(Value::Null)))
        }

        fn effect(&self) -> ToolEffect {
            ToolEffect::Internal
        }

        fn uses_workspace(&self) -> bool {
            true
        }

        fn reversibility(&self) -> Reversibility {
            self.class
        }

        fn builtin(&self) -> Option<Builtin> {
            Some(Builtin::entry::<Self>(LOAD_SKILL_TOOL))
        }
    }

    #[test]
    fn an_unconfined_workspace_builtin_gets_at_best_declared() {
        assert!(HARNESS_VERIFIED.contains(&Entry::Builtin(LOAD_SKILL_TOOL)));
        for class in [Reversibility::Clean, Reversibility::Residue] {
            let tool = WorkspaceBuiltin { class };
            let call = declared_class(&tool);
            assert_eq!(call.class, class);
            assert_eq!(call.basis, Basis::Declared);
        }
        let tool: Arc<dyn Tool> = Arc::new(WorkspaceBuiltin {
            class: Reversibility::Irreversible,
        });
        let call = declared_class(tool.as_ref());
        assert_eq!(call.basis, Basis::Declared);
    }

    #[test]
    fn a_marker_binds_only_its_own_type_and_name() {
        let tool = WorkspaceBuiltin {
            class: Reversibility::Clean,
        };
        let marker = Builtin::entry::<WorkspaceBuiltin>(LOAD_SKILL_TOOL);
        assert!(marker.grant(&tool).is_some());
        let other = Builtin::entry::<String>(LOAD_SKILL_TOOL);
        assert!(other.grant(&tool).is_none());
        let renamed = Builtin::entry::<WorkspaceBuiltin>("swarm_release");
        assert!(renamed.grant(&tool).is_none());
    }
}
