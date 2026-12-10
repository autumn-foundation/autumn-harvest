//! The declared class of each workflow-run tool (issue #2991).
//!
//! The workflow runs five tool names itself, each only under its task
//! setting (`workflow.rs`, `run_tool`). The harness sees each one through
//! `WorkflowTool`, a generic `Internal` stand-in with no marker. So the
//! harness cannot tell these tools apart from an app tool of the same name.
//! This static table gives their class instead. Section 5.4 of
//! `docs/design/DESIGN-2972-0-types.md` holds its rows.
//!
//! - [`WORKFLOW_TOOLS`] keys each tool by its name and its [`TaskSetting`].
//!   A name without its setting is not a workflow-run tool. The call then
//!   reaches the harness as an app tool and gets no trust.
//! - [`WorkflowRun`] names one tool. A `delegate` call is inline or
//!   durable by its peer, so it has two values.
//! - [`WorkflowRun::class`] and [`WorkflowRun::role`] read a [`Case`]: the
//!   mode, the outbound mandate and the draw effects. Phase 1 passes them.
//!
//! The workflow reads the table for each call of an opted-in turn (issue
//! #2999). The activity skips such a call in its table layer.

use std::collections::BTreeSet;

use super::builtin::{Entry, HARNESS_VERIFIED};
use super::class::{Basis, CallClass, Reversibility};
use super::kernel;
use super::unit::Role;
use super::wire::RevMode;
use crate::context_reset::SAVE_PROGRESS_TOOL;
use crate::followup::FOLLOWUP_TOOL;
use crate::memory::MEMORY_TOOL;
use crate::mesh::DELEGATE_TOOL;
use crate::sweep_tool::SWEEP_TOOL;
use crate::tool::ToolEffect;
use crate::types::AgentTask;

/// A task setting under which the workflow runs a tool name itself.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub enum TaskSetting {
    /// [`AgentTask::followups`] is set.
    Followups,
    /// [`AgentTask::context_reset`] is set.
    ContextReset,
    /// [`AgentTask::sweep`] is set.
    Sweep,
    /// [`AgentTask::memory_in_state`] is true.
    MemoryInState,
    /// [`AgentTask::mandate`] is set.
    Mandate,
}

impl TaskSetting {
    /// Whether `task` holds this setting.
    #[must_use]
    pub const fn holds(self, task: &AgentTask) -> bool {
        match self {
            Self::Followups => task.followups.is_some(),
            Self::ContextReset => task.context_reset.is_some(),
            Self::Sweep => task.sweep.is_some(),
            Self::MemoryInState => task.memory_in_state,
            Self::Mandate => task.mandate.is_some(),
        }
    }
}

/// The tool names that the workflow runs itself, each with its setting.
///
/// The order is the order in which the workflow tests the names. The name
/// `memory` is also the name of the memory store tool. Only the setting
/// tells state memory apart from that tool.
pub const WORKFLOW_TOOLS: [(&str, TaskSetting); 5] = [
    (FOLLOWUP_TOOL, TaskSetting::Followups),
    (SAVE_PROGRESS_TOOL, TaskSetting::ContextReset),
    (SWEEP_TOOL, TaskSetting::Sweep),
    (MEMORY_TOOL, TaskSetting::MemoryInState),
    (DELEGATE_TOOL, TaskSetting::Mandate),
];

/// One tool that the workflow runs itself.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum WorkflowRun {
    /// `schedule_followup` books a follow-up segment of the run.
    Followup,
    /// `save_progress` writes the progress notes of a context reset.
    SaveProgress,
    /// `memory` edits the memory blocks in the state of a durable agent.
    StateMemory,
    /// `delegate` to an inline peer. The child shares the run tree.
    InlineDelegate,
    /// `delegate` to a durable peer. The receiver runs in its own workflow.
    DurableDelegate,
    /// `sweep` runs one sweep child over a list of sources.
    Sweep,
}

/// The facts that the class of a durable `delegate` or a `sweep` reads.
///
/// The class of the other workflow-run tools reads none of them.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Case<'a> {
    /// The effective mode of the run.
    pub mode: RevMode,
    /// Whether the outbound mandate of a durable delegation is read-only.
    /// No row reads it after issue #2994. Question 18 of the phase 1
    /// record keeps it for a recorded fact that could change the row.
    pub read_only_mandate: bool,
    /// The tool effects of each sweep draw. `None` means that the caller
    /// does not know them, which reads as effects wider than `ReadOnly`.
    pub draw_effects: Option<&'a BTreeSet<ToolEffect>>,
}

impl Case<'_> {
    /// Whether every draw effect is `ReadOnly`. See [`read_only_draws`].
    fn read_only_draws(self) -> bool {
        read_only_draws(self.draw_effects)
    }
}

/// Whether every effect of `draw_effects` is `ReadOnly`.
///
/// An empty set allows no tool, so it counts. Unknown draw effects do not.
/// A sweep and a batch of draws with effects wider than `ReadOnly` are one
/// opaque P step under `Shadow` (issue #3008).
#[must_use]
pub fn read_only_draws(draw_effects: Option<&BTreeSet<ToolEffect>>) -> bool {
    draw_effects.is_some_and(|effects| effects.iter().all(|effect| *effect == ToolEffect::ReadOnly))
}

impl WorkflowRun {
    /// Every workflow-run tool.
    pub const ALL: [Self; 6] = [
        Self::Followup,
        Self::SaveProgress,
        Self::StateMemory,
        Self::InlineDelegate,
        Self::DurableDelegate,
        Self::Sweep,
    ];

    /// The tool name that the model calls.
    #[must_use]
    pub const fn name(self) -> &'static str {
        match self {
            Self::Followup => FOLLOWUP_TOOL,
            Self::SaveProgress => SAVE_PROGRESS_TOOL,
            Self::StateMemory => MEMORY_TOOL,
            Self::InlineDelegate | Self::DurableDelegate => DELEGATE_TOOL,
            Self::Sweep => SWEEP_TOOL,
        }
    }

    /// The task setting under which the workflow runs the tool.
    #[must_use]
    pub const fn setting(self) -> TaskSetting {
        match self {
            Self::Followup => TaskSetting::Followups,
            Self::SaveProgress => TaskSetting::ContextReset,
            Self::StateMemory => TaskSetting::MemoryInState,
            Self::InlineDelegate | Self::DurableDelegate => TaskSetting::Mandate,
            Self::Sweep => TaskSetting::Sweep,
        }
    }

    /// Whether the tool declares itself idempotent.
    ///
    /// Only `schedule_followup` is. A segment books one follow-up at most,
    /// so a repeat in the same segment is refused and books no second one.
    /// The other tools do not read the call key:
    ///
    /// - `save_progress` writes the notes again with the labels of the
    ///   moment, so the last call wins.
    /// - State memory applies its edit again, because it takes no edit key.
    /// - An inline `delegate` runs the peer again under a new run id, and
    ///   uses one more fan-out slot.
    /// - A durable `delegate` and a `sweep` start a child.
    #[must_use]
    pub const fn idempotent(self) -> bool {
        matches!(self, Self::Followup)
    }

    /// Whether the tool declares itself retriable.
    ///
    /// The value equals [`idempotent`](Self::idempotent). No workflow-run
    /// tool is on the trusted R list, so its call class never records it.
    #[must_use]
    pub const fn retriable(self) -> bool {
        self.idempotent()
    }

    /// The class of the tool in `case`, and whether the case is Local.
    ///
    /// - The four tools that only change the run are `Clean` and Local in
    ///   every case.
    /// - A durable `delegate` is `Irreversible` and not Local in every
    ///   case (issue #2994). The receiver keeps its effects, and the
    ///   caller cannot see the mode of the receiver. A read-only receiver
    ///   also runs app `ReadOnly` tools, which are not Local.
    /// - A `sweep` is Local under `Enforce`, which gates each draw. Under
    ///   `Shadow` it is Local only when each draw is read-only. An
    ///   `Internal` draw can run an unconfined app tool.
    /// - Any other case is `Irreversible` and not Local. So `Off` and an
    ///   `Unknown` mode fail closed.
    fn row(self, case: Case<'_>) -> (Reversibility, bool) {
        match self {
            Self::Followup | Self::SaveProgress | Self::StateMemory | Self::InlineDelegate => {
                (Reversibility::Clean, true)
            }
            Self::DurableDelegate => (Reversibility::Irreversible, false),
            Self::Sweep => match case.mode {
                RevMode::Enforce => (Reversibility::Clean, true),
                RevMode::Shadow if case.read_only_draws() => (Reversibility::Clean, true),
                RevMode::Off | RevMode::Shadow | RevMode::Unknown => {
                    (Reversibility::Irreversible, false)
                }
            },
        }
    }

    /// The call class of the tool in `case`.
    ///
    /// A Local case gets `HarnessVerified` only through the entry of the
    /// tool on [`HARNESS_VERIFIED`]. Every other case gets `Declared` and
    /// the class `Irreversible`, so its role is P. The scope is always
    /// `Internal`, as `WorkflowTool` gives it. The call class records
    /// neither `retriable` nor `confined`.
    #[must_use]
    pub fn class(self, case: Case<'_>) -> CallClass {
        let (class, local) = self.row(case);
        let verified = local && HARNESS_VERIFIED.contains(&Entry::Workflow(self));
        let (class, basis) = if verified {
            (class, Basis::HarnessVerified)
        } else {
            (Reversibility::Irreversible, Basis::Declared)
        };
        CallClass {
            scope: ToolEffect::Internal,
            class,
            basis,
            retriable: kernel::trusted_retriable(false, self.retriable()),
            confined: false,
            declared: None,
        }
    }

    /// The role of the call class of the tool in `case`.
    #[must_use]
    pub fn role(self, case: Case<'_>) -> Role {
        kernel::role_of(Some(&self.class(case)))
    }
}

/// The workflow-run tool that a call of `name` in `task` names, or `None`.
///
/// `durable_peer` tells whether a `delegate` call names a durable peer. No
/// other tool reads it.
#[must_use]
pub fn workflow_run(task: &AgentTask, name: &str, durable_peer: bool) -> Option<WorkflowRun> {
    let (_, setting) = WORKFLOW_TOOLS
        .into_iter()
        .find(|(tool, setting)| *tool == name && setting.holds(task))?;
    Some(match setting {
        TaskSetting::Followups => WorkflowRun::Followup,
        TaskSetting::ContextReset => WorkflowRun::SaveProgress,
        TaskSetting::Sweep => WorkflowRun::Sweep,
        TaskSetting::MemoryInState => WorkflowRun::StateMemory,
        TaskSetting::Mandate if durable_peer => WorkflowRun::DurableDelegate,
        TaskSetting::Mandate => WorkflowRun::InlineDelegate,
    })
}
