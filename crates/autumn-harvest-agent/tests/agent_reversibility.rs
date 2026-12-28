//! The reversibility declarations of the native built-in tools (issue
//! #2990) and of the workflow-run tools (issue #2991). The startup lint of
//! issue #2992 checks the declarations of an app tool.
//!
//! Section 5.4 of `docs/design/DESIGN-2972-0-types.md` gives one row per
//! built-in case. The table test checks each row: the scope, the declared
//! class, the `Basis`, the two declared flags, the recorded retriable flag
//! and the role. The other cases check the seal. An app tool that copies a
//! built-in name, or that wraps a built-in, gains no built-in trust. A
//! workflow-run tool name gains no trust without its task setting.

#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

#[cfg(feature = "sqlite")]
mod common;

use std::sync::Arc;

use autumn_harvest::payload_codec::PayloadCodecs;
use autumn_harvest_agent::memory::{MEMORY_TOOL, MemoryTool};
use autumn_harvest_agent::model::BoxFuture;
use autumn_harvest_agent::reversibility::kernel::{self, Gate};
use autumn_harvest_agent::reversibility::{
    Basis, Builtin, CallClass, Confined, Entry, HARNESS_VERIFIED, LOCAL_BY_NAME, Reversibility,
    Role, TRUSTED_RETRIABLE, declared_class, local_by_name,
};
use autumn_harvest_agent::skill::load_skill_tool;
use autumn_harvest_agent::swarm::{
    BOARD_TOOL, CLAIM_TOOL, Files, InMemorySwarmStore, POST_TOOL, RELEASE_TOOL, RENEW_TOOL,
    SUBMIT_TOOL, Score, Swarm, SwarmId, SwarmJudge, SwarmTools,
};
use autumn_harvest_agent::{
    AgentError, ErrorKind, FnTool, InMemoryMemoryStore, InMemoryWorkspaceBlobs, LOAD_SKILL_TOOL,
    MemoryScope, Tool, ToolContext, ToolEffect, WorkspaceStore, declared_retriable,
};
use serde_json::{Value, json};

/// One row of record section 5.4.
struct Row {
    /// The name of the tool.
    name: &'static str,
    /// The scope that the tool records.
    scope: ToolEffect,
    /// The class that the tool declares and records.
    class: Reversibility,
    /// The class after the clamp of phases 0 to 2.
    clamped: Reversibility,
    /// The class after the lift of phase 3 (issue #3052).
    lifted: Reversibility,
    /// The ground of the class.
    basis: Basis,
    /// The flags of the row.
    flags: Flags,
    /// Whether the call class records a `Confined` value.
    confined: bool,
    /// The role of the recorded class.
    role: Role,
    /// The role of the class that a lifted run records (issue #3052).
    lifted_role: Role,
}

/// The retriable and idempotent flags of one row.
#[derive(Clone, Copy)]
struct Flags {
    /// What `Tool::idempotent` declares.
    idempotent: bool,
    /// What `Tool::retriable` declares.
    retriable: bool,
    /// What the harness records as `CallClass::retriable`.
    recorded: bool,
}

impl Flags {
    /// The flags `[idempotent, retriable, recorded]`.
    const fn of(flags: [bool; 3]) -> Self {
        Self {
            idempotent: flags[0],
            retriable: flags[1],
            recorded: flags[2],
        }
    }
}

/// A judge that the declaration tests never call.
#[derive(Debug)]
struct NoJudge;

impl SwarmJudge for NoJudge {
    fn score<'a>(
        &'a self,
        _swarm: &'a SwarmId,
        _files: &'a Files,
    ) -> BoxFuture<'a, Result<Score, AgentError>> {
        let err = AgentError::new(ErrorKind::Tool, "the declaration tests run no judge");
        Box::pin(std::future::ready(Err(err)))
    }
}

/// The six tools of one swarm member.
fn swarm_tools() -> Vec<Arc<dyn Tool>> {
    let workspaces = Arc::new(WorkspaceStore::new(
        Arc::new(InMemoryWorkspaceBlobs::default()),
        PayloadCodecs::default(),
    ));
    let swarm = Swarm::new(
        SwarmId::new("decl").unwrap(),
        Arc::new(InMemorySwarmStore::new()),
        workspaces,
        Arc::new(NoJudge),
    );
    SwarmTools::new(Arc::new(swarm)).tools()
}

/// The memory store tool.
fn memory_tool() -> Arc<dyn Tool> {
    Arc::new(MemoryTool::new(
        Arc::new(InMemoryMemoryStore::new()),
        MemoryScope::new("agent:decl"),
    ))
}

/// The tool named `name` in `tools`.
fn named(tools: &[Arc<dyn Tool>], name: &str) -> Arc<dyn Tool> {
    tools
        .iter()
        .find(|tool| tool.name() == name)
        .cloned()
        .unwrap_or_else(|| panic!("no tool named {name}"))
}

/// The rows of every native built-in that needs no sandbox feature.
///
/// The record gives `swarm_renew` the role Local by name. Until hub
/// question 30 closes, the workflow grants it only from a recorded fact. So
/// the recorded class alone gives P.
fn native_rows() -> Vec<(Arc<dyn Tool>, Row)> {
    use Reversibility::{Clean, Irreversible, Residue};
    use ToolEffect::{Internal, ReadOnly, Write};

    let verified = || Basis::HarnessVerified;
    let declared = || Basis::Declared;
    let table = [
        (
            LOAD_SKILL_TOOL,
            ReadOnly,
            Clean,
            Clean,
            verified(),
            [true, true, false],
            Role::Local,
        ),
        (
            BOARD_TOOL,
            ReadOnly,
            Clean,
            Clean,
            verified(),
            [true, true, false],
            Role::Local,
        ),
        (
            MEMORY_TOOL,
            Internal,
            Residue,
            Irreversible,
            declared(),
            [true, true, true],
            Role::R,
        ),
        (
            POST_TOOL,
            Write,
            Irreversible,
            Irreversible,
            declared(),
            [true, false, false],
            Role::P,
        ),
        (
            CLAIM_TOOL,
            Write,
            Residue,
            Irreversible,
            declared(),
            [false, false, false],
            Role::P,
        ),
        (
            RENEW_TOOL,
            Write,
            Irreversible,
            Irreversible,
            declared(),
            [false, false, false],
            Role::P,
        ),
        (
            RELEASE_TOOL,
            Write,
            Irreversible,
            Irreversible,
            declared(),
            [true, true, true],
            Role::R,
        ),
        (
            SUBMIT_TOOL,
            Write,
            Irreversible,
            Irreversible,
            declared(),
            [true, false, false],
            Role::P,
        ),
    ];
    let mut tools = swarm_tools();
    tools.push(load_skill_tool());
    tools.push(memory_tool());
    table
        .into_iter()
        .map(|(name, scope, class, clamped, basis, flags, role)| {
            let (lifted, lifted_role) = lifted(name, clamped, role);
            let row = Row {
                name,
                scope,
                class,
                clamped,
                lifted,
                basis,
                flags: Flags::of(flags),
                confined: false,
                role,
                lifted_role,
            };
            (named(&tools, name), row)
        })
        .collect()
}

/// The lifted class and role of the built-in `name` (issue #3052).
///
/// The lift of phase 3 keeps the class of the two built-ins that
/// compensate. Each other row reads as it does under the clamp.
fn lifted(name: &str, clamped: Reversibility, role: Role) -> (Reversibility, Role) {
    match name {
        MEMORY_TOOL | CLAIM_TOOL => (Reversibility::Residue, Role::C),
        _ => (clamped, role),
    }
}

/// Check that `tool` declares and records `row`.
fn check(tool: &dyn Tool, row: &Row) {
    let name = row.name;
    assert_eq!(tool.name(), name);
    assert!(tool.builtin().is_some(), "{name} carries the marker");
    assert_eq!(tool.effect(), row.scope, "{name} scope");
    assert_eq!(tool.reversibility(), row.class, "{name} declared class");
    assert_eq!(tool.idempotent(), row.flags.idempotent, "{name} idempotent");
    assert_eq!(tool.retriable(), row.flags.retriable, "{name} retriable");
    assert_eq!(
        declared_retriable(tool),
        row.flags.retriable,
        "{name} reads its retriable flag",
    );

    let class = declared_class(tool);
    let mut expected = CallClass::new(row.scope, row.class, row.basis.clone());
    expected.retriable = row.flags.recorded;
    expected.confined = row.confined;
    assert_eq!(class, expected, "{name} call class");
    let verified = kernel::verified(&class.basis);
    assert_eq!(
        kernel::clamp(class.class, verified),
        row.clamped,
        "{name} clamped class",
    );
    assert_eq!(kernel::role_of(Some(&class)), row.role, "{name} role");

    // The lift of phase 3 keeps a class below `Irreversible` only for a
    // held undo or a tool that compensates. A kept class records no R
    // eligibility, so a lifted run reads its role with no second clamp.
    let lifted = kernel::lift(class.class, verified, tool.compensates());
    assert_eq!(lifted, row.lifted, "{name} lifted class");
    let mut held = class;
    held.class = lifted;
    if lifted.rank() < Reversibility::Irreversible.rank() {
        held.retriable = false;
    }
    assert_eq!(
        kernel::role_in(Some(&held), true),
        row.lifted_role,
        "{name} lifted role",
    );
}

#[test]
fn native_builtin_declarations() {
    let rows = native_rows();
    assert_eq!(rows.len(), 8);
    for (tool, row) in &rows {
        check(tool.as_ref(), row);
    }

    // The fixed lists of record section 5.4.
    assert_eq!(
        HARNESS_VERIFIED[..2],
        [Entry::Builtin(LOAD_SKILL_TOOL), Entry::Builtin(BOARD_TOOL)],
    );
    assert_eq!(TRUSTED_RETRIABLE, [RELEASE_TOOL, MEMORY_TOOL]);
    assert_eq!(LOCAL_BY_NAME, [RENEW_TOOL]);
    for (tool, row) in &rows {
        let listed = local_by_name(tool.as_ref());
        assert_eq!(listed, row.name == RENEW_TOOL, "{} local by name", row.name);
    }

    // The two trusted reads gate as Allow even unwaived and unattended.
    for name in [LOAD_SKILL_TOOL, BOARD_TOOL] {
        let (tool, _) = rows.iter().find(|(_, row)| row.name == name).unwrap();
        let class = declared_class(tool.as_ref());
        let cell = kernel::gated_class(Some(&class));
        assert_eq!(kernel::cell_gate(cell, true, true, false), Gate::Allow);
    }
}

#[cfg(feature = "sandbox")]
mod sandbox {
    use std::sync::Arc;

    use autumn_harvest::sandbox::runtime::BoxFuture;
    use autumn_harvest::sandbox::{
        IsolationLevel, NetworkPolicy, SandboxBackend, SandboxError, SandboxJob, SandboxOutcome,
        SandboxPolicy, SandboxRuntime,
    };
    use autumn_harvest_agent::reversibility::{Basis, Reversibility, Role};
    use autumn_harvest_agent::sandbox::SandboxTool;
    use autumn_harvest_agent::{Tool, ToolEffect};
    use tokio_util::sync::CancellationToken;

    use super::{Flags, Row, check};

    /// A backend that the declaration tests never run.
    struct Fixed(IsolationLevel);

    impl SandboxBackend for Fixed {
        fn isolation(&self) -> IsolationLevel {
            self.0
        }

        fn supports_network(&self) -> bool {
            true
        }

        fn execute(
            &self,
            _job: SandboxJob,
            _cancel: CancellationToken,
        ) -> BoxFuture<'_, Result<SandboxOutcome, SandboxError>> {
            let err = SandboxError::Unavailable("the declaration tests run no code".into());
            Box::pin(std::future::ready(Err(err)))
        }
    }

    /// A sandbox tool on `isolation` with `network`.
    pub fn tool(isolation: IsolationLevel, network: NetworkPolicy) -> SandboxTool {
        let policy = SandboxPolicy {
            network,
            min_isolation: IsolationLevel::Process,
            ..SandboxPolicy::default()
        };
        let runtime = SandboxRuntime::new(Arc::new(Fixed(isolation)), policy).unwrap();
        SandboxTool::new(Arc::new(runtime))
    }

    /// The three sandbox rows of record section 5.4.
    pub fn rows() -> Vec<(SandboxTool, Row)> {
        let row = |scope, class, basis, flag: bool, confined, role| Row {
            name: "run_code",
            scope,
            class,
            clamped: class,
            lifted: class,
            basis,
            flags: Flags::of([flag, flag, false]),
            confined,
            role,
            lifted_role: role,
        };
        vec![
            (
                tool(IsolationLevel::MicroVm, NetworkPolicy::Deny),
                row(
                    ToolEffect::Internal,
                    Reversibility::Clean,
                    Basis::HarnessVerified,
                    false,
                    true,
                    Role::Local,
                ),
            ),
            (
                tool(IsolationLevel::Process, NetworkPolicy::Deny),
                row(
                    ToolEffect::Write,
                    Reversibility::Irreversible,
                    Basis::CapabilityDerived,
                    false,
                    false,
                    Role::P,
                ),
            ),
            (
                tool(IsolationLevel::MicroVm, NetworkPolicy::Allow),
                row(
                    ToolEffect::External,
                    Reversibility::Irreversible,
                    Basis::CapabilityDerived,
                    false,
                    false,
                    Role::P,
                ),
            ),
            (
                tool(IsolationLevel::Process, NetworkPolicy::Allow),
                row(
                    ToolEffect::External,
                    Reversibility::Irreversible,
                    Basis::CapabilityDerived,
                    false,
                    false,
                    Role::P,
                ),
            ),
        ]
    }

    #[test]
    fn sandbox_builtin_declarations() {
        for (tool, row) in rows() {
            check(&tool, &row);
            assert_eq!(tool.confinement().is_some(), row.confined);
        }
    }

    #[test]
    fn the_startup_lint_skips_each_sandbox_builtin() {
        for (tool, _) in rows() {
            assert_eq!(
                autumn_harvest_agent::reversibility::lint_tool(&tool),
                Vec::new()
            );
        }
        let renamed = tool(IsolationLevel::Process, NetworkPolicy::Deny).with_name("app_code");
        assert_eq!(
            autumn_harvest_agent::reversibility::lint_tool(&renamed),
            Vec::new()
        );
    }

    #[test]
    fn a_renamed_sandbox_gains_no_list_entry() {
        let tool = tool(IsolationLevel::Process, NetworkPolicy::Deny).with_name("swarm_release");
        let class = super::declared_class(&tool);
        assert_eq!(class.basis, Basis::CapabilityDerived);
        assert!(!class.retriable);
        assert!(!super::local_by_name(&tool));
    }
}

/// A tool that wraps another and forwards each method, sealed values too.
#[derive(Debug)]
struct Wrapper {
    inner: Arc<dyn Tool>,
}

impl Tool for Wrapper {
    fn name(&self) -> &str {
        self.inner.name()
    }

    fn description(&self) -> &str {
        self.inner.description()
    }

    fn input_schema(&self) -> Value {
        self.inner.input_schema()
    }

    fn execute<'a>(
        &'a self,
        input: Value,
        ctx: &'a ToolContext,
    ) -> BoxFuture<'a, Result<Value, AgentError>> {
        self.inner.execute(input, ctx)
    }

    fn effect(&self) -> ToolEffect {
        self.inner.effect()
    }

    fn uses_workspace(&self) -> bool {
        self.inner.uses_workspace()
    }

    fn reversibility(&self) -> Reversibility {
        self.inner.reversibility()
    }

    fn idempotent(&self) -> bool {
        self.inner.idempotent()
    }

    fn retriable(&self) -> bool {
        self.inner.retriable()
    }

    fn confinement(&self) -> Option<Confined> {
        self.inner.confinement()
    }

    fn builtin(&self) -> Option<Builtin> {
        self.inner.builtin()
    }
}

/// An app tool named `name` that declares `class`, `idempotent` and
/// `retriable`.
fn app_tool(name: &str, scope: ToolEffect, class: Reversibility) -> Arc<dyn Tool> {
    FnTool::new(name, "An app tool.", json!({"type": "object"}), |_| async {
        Ok(Value::Null)
    })
    .effect(scope)
    .reversibility(class)
    .idempotent()
    .retriable()
    .shared()
}

#[test]
fn an_app_tool_named_like_a_builtin_gains_no_trust() {
    for (tool, row) in native_rows() {
        let copy = app_tool(row.name, row.scope, row.class);
        assert!(copy.builtin().is_none());
        let class = declared_class(copy.as_ref());
        assert_eq!(class.basis, Basis::Declared, "{} copy basis", row.name);
        assert!(!class.retriable, "{} copy records retriable", row.name);
        assert!(!class.confined);
        assert!(!local_by_name(copy.as_ref()), "{} copy local", row.name);

        let wrapped = Wrapper { inner: tool };
        assert!(
            wrapped.builtin().is_some(),
            "the wrapper forwards the marker"
        );
        let class = declared_class(&wrapped);
        assert_eq!(class.basis, Basis::Declared, "{} wrapper basis", row.name);
        assert!(!class.retriable, "{} wrapper records retriable", row.name);
        assert!(!local_by_name(&wrapped), "{} wrapper local", row.name);
    }

    let release = app_tool(RELEASE_TOOL, ToolEffect::Write, Reversibility::Irreversible);
    assert!(declared_retriable(release.as_ref()));
    let class = declared_class(release.as_ref());
    assert!(!class.retriable);
    assert_eq!(class.basis, Basis::Declared);
    assert_eq!(kernel::role_of(Some(&class)), Role::P);
}

#[cfg(feature = "sandbox")]
#[test]
fn only_a_microvm_sandbox_with_no_network_is_confined() {
    use autumn_harvest::sandbox::{IsolationLevel, NetworkPolicy};

    for isolation in [IsolationLevel::Process, IsolationLevel::MicroVm] {
        for network in [NetworkPolicy::Deny, NetworkPolicy::Allow] {
            let tool: Arc<dyn Tool> = Arc::new(sandbox::tool(isolation, network));
            let expected = isolation == IsolationLevel::MicroVm && network == NetworkPolicy::Deny;
            assert_eq!(tool.confinement().is_some(), expected);
            assert_eq!(declared_class(tool.as_ref()).confined, expected);

            // A wrapper that forwards the value is not confined.
            let wrapped = Wrapper { inner: tool };
            assert_eq!(wrapped.confinement().is_some(), expected);
            let class = declared_class(&wrapped);
            assert!(!class.confined);
            assert_ne!(class.basis, Basis::HarnessVerified);
        }
    }
}

#[test]
fn an_unconfined_clean_workspace_tool_gets_at_best_declared() {
    let tool = FnTool::new(
        "edit",
        "Edits files.",
        json!({"type": "object"}),
        |_| async { Ok(Value::Null) },
    )
    .effect(ToolEffect::Internal)
    .reversibility(Reversibility::Clean)
    .uses_workspace()
    .shared();
    let class = declared_class(tool.as_ref());
    assert_eq!(class.class, Reversibility::Clean);
    assert_eq!(class.basis, Basis::Declared);
    assert!(!class.confined);
    assert_eq!(
        kernel::clamp(class.class, kernel::verified(&class.basis)),
        Reversibility::Irreversible,
    );
    assert_eq!(kernel::role_of(Some(&class)), Role::P);
}

/// The startup lint of issue #2992.
///
/// Each case is an app tool and the findings that the lint must list for
/// it, in order. A forwarded marker does not skip the lint.
mod startup_lint {
    use std::sync::Arc;

    use autumn_harvest_agent::reversibility::{
        Finding, Reversibility, Severity, ToolLint, lint_tool, startup_lint,
    };
    use autumn_harvest_agent::skill::load_skill_tool;
    use autumn_harvest_agent::swarm::CLAIM_TOOL;
    use autumn_harvest_agent::{FnTool, Tool, ToolEffect};
    use serde_json::{Value, json};

    use super::{Wrapper, memory_tool, named, swarm_tools};

    /// An app tool named `name` with the declarations that `declare` sets.
    fn tool(name: &str, declare: impl FnOnce(FnTool) -> FnTool) -> Arc<dyn Tool> {
        let base = FnTool::new(name, "An app tool.", json!({"type": "object"}), |_| async {
            Ok(Value::Null)
        })
        .effect(ToolEffect::Write);
        declare(base).shared()
    }

    /// The findings `findings` of the tool `name`.
    fn listed(name: &str, findings: &[Finding]) -> Vec<ToolLint> {
        findings
            .iter()
            .map(|&finding| ToolLint {
                tool: name.to_owned(),
                finding,
            })
            .collect()
    }

    /// Each app case and its findings.
    fn cases() -> Vec<(Arc<dyn Tool>, Vec<Finding>)> {
        use Reversibility::{Clean, Irreversible, Residue, Unknown};
        let clamped = |declared| Finding::Clamped { declared };
        vec![
            (tool("plain", |t| t), vec![Finding::Undeclared]),
            (
                tool("unknown", |t| t.reversibility(Unknown)),
                vec![Finding::Undeclared],
            ),
            (tool("keyed", FnTool::idempotent), Vec::new()),
            (
                tool("final", |t| t.reversibility(Irreversible).idempotent()),
                Vec::new(),
            ),
            (
                tool("unkeyed", FnTool::retriable),
                vec![Finding::UnsafeRetriable],
            ),
            (
                tool("safe_retry", |t| t.idempotent().retriable()),
                Vec::new(),
            ),
            (
                tool("residue", |t| t.reversibility(Residue).idempotent()),
                vec![clamped(Residue)],
            ),
            (
                tool("clean_retry", |t| t.reversibility(Clean).retriable()),
                vec![clamped(Clean), Finding::UnsafeRetriable],
            ),
        ]
    }

    #[test]
    fn startup_lint_lists_undeclared_and_unsafe_retriable_tools() {
        let mut tools = Vec::new();
        let mut expected = Vec::new();
        for (tool, findings) in cases() {
            let want = listed(tool.name(), &findings);
            assert_eq!(lint_tool(tool.as_ref()), want, "{}", tool.name());
            tools.push(tool);
            expected.extend(want);
        }
        assert_eq!(startup_lint(&tools), expected);

        assert_eq!(Finding::Undeclared.severity(), Severity::Warning);
        assert_eq!(
            Finding::Clamped {
                declared: Reversibility::Residue
            }
            .severity(),
            Severity::Warning,
        );
        assert_eq!(Finding::UnsafeRetriable.severity(), Severity::Error);
        assert_eq!(Finding::Undeclared.code(), "undeclared");
        assert_eq!(
            Finding::Clamped {
                declared: Reversibility::Clean
            }
            .code(),
            "clamped",
        );
        assert_eq!(Finding::UnsafeRetriable.code(), "unsafe_retriable");
    }

    #[test]
    fn the_builtin_set_gives_no_finding() {
        let mut builtins = swarm_tools();
        builtins.push(memory_tool());
        builtins.push(load_skill_tool());
        assert_eq!(startup_lint(&builtins), Vec::new());

        let claim = Wrapper {
            inner: named(&builtins, CLAIM_TOOL),
        };
        assert!(claim.builtin().is_some(), "the wrapper forwards the marker");
        assert_eq!(
            lint_tool(&claim),
            listed(
                CLAIM_TOOL,
                &[Finding::Clamped {
                    declared: Reversibility::Residue
                }]
            ),
        );
    }
}

/// The workflow-run rows of record section 5.4 (issue #2991).
///
/// The table holds the record rows as data. Each case names the tool, the
/// mode, whether the outbound mandate is read-only and the draw effects.
mod workflow_run {
    use std::collections::BTreeSet;
    use std::num::NonZeroU32;
    use std::time::Duration;

    use autumn_harvest_agent::context_reset::ContextReset;
    use autumn_harvest_agent::followup::Followups;
    use autumn_harvest_agent::mesh::Mandate;
    use autumn_harvest_agent::reversibility::kernel;
    use autumn_harvest_agent::reversibility::{
        Basis, CallClass, Case, Entry, HARNESS_VERIFIED, RevMode, Reversibility, Role, TaskSetting,
        WORKFLOW_TOOLS, WorkflowRun, declared_class, workflow_run,
    };
    use autumn_harvest_agent::sampling::ScorerRef;
    use autumn_harvest_agent::{AgentTask, SWEEP_TOOL, SweepTool, ToolEffect};

    use super::{app_tool, memory_tool};

    /// Every mode, the catch-all included.
    const MODES: [RevMode; 4] = [
        RevMode::Off,
        RevMode::Shadow,
        RevMode::Enforce,
        RevMode::Unknown,
    ];

    /// Every draw-effect set that the cases try. `None` means that the
    /// caller does not know the draw effects.
    fn draw_effects() -> Vec<Option<BTreeSet<ToolEffect>>> {
        use ToolEffect::{External, Internal, ReadOnly, Write};
        let sets: [&[ToolEffect]; 7] = [
            &[],
            &[ReadOnly],
            &[ReadOnly, Internal],
            &[Internal],
            &[ReadOnly, Write],
            &[External],
            &[ReadOnly, Internal, Write, External],
        ];
        let mut all: Vec<_> = sets
            .iter()
            .map(|set| Some(set.iter().copied().collect()))
            .collect();
        all.push(None);
        all
    }

    /// The expected row of `tool` in `case`, written from the record table.
    ///
    /// It returns the class, the basis, the two declared flags and the role.
    fn expected(tool: WorkflowRun, case: Case<'_>) -> (Reversibility, Basis, bool, Role) {
        use Reversibility::{Clean, Irreversible};
        let local = |class| (class, Basis::HarnessVerified, Role::Local);
        let pivot = (Irreversible, Basis::Declared, Role::P);
        let read_only_draws = case
            .draw_effects
            .is_some_and(|set| set.iter().all(|effect| *effect == ToolEffect::ReadOnly));
        let ((class, basis, role), flag) = match tool {
            WorkflowRun::Followup => (local(Clean), true),
            WorkflowRun::SaveProgress | WorkflowRun::StateMemory | WorkflowRun::InlineDelegate => {
                (local(Clean), false)
            }
            // A durable-peer Ask is P in every case, also with a read-only
            // mandate (issue #2994).
            WorkflowRun::DurableDelegate => (pivot, false),
            WorkflowRun::Sweep => {
                let row = match case.mode {
                    RevMode::Enforce => local(Clean),
                    RevMode::Shadow if read_only_draws => local(Clean),
                    _ => pivot,
                };
                (row, false)
            }
        };
        (class, basis, flag, role)
    }

    /// Check that `tool` records the row of the record table in `case`.
    fn check_case(tool: WorkflowRun, case: Case<'_>) {
        let (class, basis, flag, role) = expected(tool, case);
        let label = format!("{tool:?} in {case:?}");
        let recorded = tool.class(case);
        let want = CallClass::new(ToolEffect::Internal, class, basis);
        assert_eq!(recorded, want, "{label} call class");
        assert_eq!(tool.idempotent(), flag, "{label} idempotent");
        assert_eq!(tool.retriable(), flag, "{label} retriable");
        assert_eq!(tool.role(case), role, "{label} role");
        assert_eq!(kernel::role_of(Some(&recorded)), role, "{label} kernel");
        let verified = kernel::verified(&recorded.basis);
        assert_eq!(
            kernel::clamp(recorded.class, verified),
            class,
            "{label} keeps its class through the clamp",
        );
    }

    /// Check the named rows of the record, spelled out one by one.
    fn check_named_rows() {
        use RevMode::{Enforce, Off, Shadow, Unknown};
        use WorkflowRun::{DurableDelegate, Sweep};

        let read_only = BTreeSet::from([ToolEffect::ReadOnly]);
        let internal = BTreeSet::from([ToolEffect::ReadOnly, ToolEffect::Internal]);
        let case = |mode, read_only_mandate, draw_effects| Case {
            mode,
            read_only_mandate,
            draw_effects,
        };
        let rows = [
            (DurableDelegate, case(Enforce, true, None), Role::P),
            (DurableDelegate, case(Enforce, false, None), Role::P),
            (DurableDelegate, case(Shadow, true, None), Role::P),
            (Sweep, case(Enforce, false, Some(&internal)), Role::Local),
            (Sweep, case(Shadow, false, Some(&read_only)), Role::Local),
            (Sweep, case(Shadow, false, Some(&internal)), Role::P),
            (Sweep, case(Shadow, false, None), Role::P),
            (Sweep, case(Off, false, Some(&read_only)), Role::P),
            (Sweep, case(Unknown, false, Some(&read_only)), Role::P),
        ];
        for (tool, case, role) in rows {
            assert_eq!(tool.role(case), role, "{tool:?} in {case:?}");
        }
    }

    #[test]
    fn workflow_builtin_declarations() {
        // The static table keys each tool by its name and its task setting.
        assert_eq!(
            WORKFLOW_TOOLS,
            [
                ("schedule_followup", TaskSetting::Followups),
                ("save_progress", TaskSetting::ContextReset),
                (SWEEP_TOOL, TaskSetting::Sweep),
                ("memory", TaskSetting::MemoryInState),
                ("delegate", TaskSetting::Mandate),
            ],
        );
        assert_eq!(WorkflowRun::ALL.len(), 6);

        // Each row of the record, for each mode, mandate and draw effect.
        let mut cases = 0_u32;
        for tool in WorkflowRun::ALL {
            for mode in MODES {
                for read_only_mandate in [false, true] {
                    for effects in draw_effects() {
                        let case = Case {
                            mode,
                            read_only_mandate,
                            draw_effects: effects.as_ref(),
                        };
                        check_case(tool, case);
                        cases += 1;
                    }
                }
            }
        }
        assert_eq!(cases, 6 * 4 * 2 * 8);
        check_named_rows();

        // The HarnessVerified rows sit on the fixed list after the two
        // native reads. A durable `delegate` has no Local case, so it has no
        // entry (issue #2994).
        let listed: Vec<Entry> = WorkflowRun::ALL
            .into_iter()
            .filter(|tool| *tool != WorkflowRun::DurableDelegate)
            .map(Entry::Workflow)
            .collect();
        assert_eq!(HARNESS_VERIFIED[2..], listed[..]);

        // The workflow intercepts each name only with its setting.
        for (name, setting) in WORKFLOW_TOOLS {
            let task = with(&[setting]);
            assert!(setting.holds(&task));
            for durable in [false, true] {
                let tool = workflow_run(&task, name, durable).unwrap();
                assert_eq!(tool.name(), name);
                assert_eq!(tool.setting(), setting);
                let want_durable = durable && setting == TaskSetting::Mandate;
                assert_eq!(tool == WorkflowRun::DurableDelegate, want_durable);
            }
        }
    }

    /// A task that holds each setting in `settings`, and no other.
    fn with(settings: &[TaskSetting]) -> AgentTask {
        let mut task = AgentTask::new("x");
        for setting in settings {
            match setting {
                TaskSetting::Followups => {
                    task.followups = Some(Followups::new(Duration::from_secs(3600)));
                }
                TaskSetting::ContextReset => task.context_reset = Some(ContextReset::new(2, 80)),
                TaskSetting::MemoryInState => task.memory_in_state = true,
                TaskSetting::Mandate => task.mandate = Some(Mandate::new("caller")),
                TaskSetting::Sweep => {
                    let scorer = ScorerRef::deterministic("table").unwrap();
                    let ceiling = NonZeroU32::new(1000).unwrap();
                    task.sweep = Some(Box::new(SweepTool::new("item", ceiling, scorer)));
                }
            }
        }
        task
    }

    #[test]
    fn a_workflow_tool_name_without_its_setting_is_not_harness_verified() {
        let settings: Vec<TaskSetting> = WORKFLOW_TOOLS.iter().map(|(_, s)| *s).collect();
        for (name, setting) in WORKFLOW_TOOLS {
            // Every setting but its own, and none at all.
            let others: Vec<TaskSetting> =
                settings.iter().copied().filter(|s| *s != setting).collect();
            for task in [with(&others), AgentTask::new("x")] {
                assert!(!setting.holds(&task));
                for durable in [false, true] {
                    assert_eq!(workflow_run(&task, name, durable), None, "{name}");
                }
            }

            // The call then reaches the harness as an app tool of that name.
            // Its declared class gets no trusted basis and no Local role.
            let copy = app_tool(name, ToolEffect::Internal, Reversibility::Clean);
            let class = declared_class(copy.as_ref());
            assert_eq!(class.basis, Basis::Declared, "{name} copy basis");
            assert!(!class.retriable && !class.confined);
            assert_eq!(kernel::role_of(Some(&class)), Role::P, "{name} copy role");
        }

        // State memory shares the name `memory` with the store tool. Its
        // entry on the list gives the store tool no trust.
        let store = memory_tool();
        let class = declared_class(store.as_ref());
        assert_eq!(class.basis, Basis::Declared);
        assert_eq!(kernel::role_of(Some(&class)), Role::R);
    }

    /// Section 5.4 of the phase 1 record (#2994). Each entry on
    /// [`HARNESS_VERIFIED`] declares `Clean` in each case that gives it the
    /// basis. A verified `Irreversible` Local call would keep its bound on a
    /// worker that lost the basis, so such an entry reopens the decision.
    #[test]
    fn every_harness_verified_builtin_declares_clean() {
        let rows = super::native_rows();
        let mut checked = 0_u32;
        for entry in HARNESS_VERIFIED {
            match entry {
                Entry::Builtin(name) => {
                    let (tool, _) = rows.iter().find(|(_, row)| row.name == name).unwrap();
                    let class = declared_class(tool.as_ref());
                    assert_eq!(class.basis, Basis::HarnessVerified, "{name}");
                    assert_eq!(class.class, Reversibility::Clean, "{name}");
                    checked += 1;
                }
                Entry::Workflow(tool) => {
                    for mode in MODES {
                        for read_only_mandate in [false, true] {
                            for effects in draw_effects() {
                                let case = Case {
                                    mode,
                                    read_only_mandate,
                                    draw_effects: effects.as_ref(),
                                };
                                let class = tool.class(case);
                                if class.basis == Basis::HarnessVerified {
                                    assert_eq!(class.class, Reversibility::Clean, "{tool:?}");
                                    checked += 1;
                                }
                            }
                        }
                    }
                }
            }
        }
        assert!(checked > 2, "each workflow entry has a verified case");
    }

    /// Section 5.4 of the phase 1 record (#2994). The receiver rule refuses
    /// no Local call and no call without a read-only mandate. It refuses an
    /// `Internal` call that is not Local under a read-only mandate.
    #[test]
    fn the_receiver_rule_refuses_only_a_shared_internal_call_of_a_read_only_receiver() {
        use ToolEffect::{External, Internal, ReadOnly, Write};
        for scope in [ReadOnly, Internal, Write, External] {
            for role in [Role::Local, Role::C, Role::R, Role::P] {
                assert!(!kernel::receiver_refuses(false, scope, role));
                let refused = kernel::receiver_refuses(true, scope, role);
                assert_eq!(refused, scope == Internal && role != Role::Local);
            }
        }
        // A durable-peer Ask is P, so a read-only receiver cannot forward it.
        let ask = WorkflowRun::DurableDelegate.class(Case {
            mode: RevMode::Enforce,
            read_only_mandate: true,
            draw_effects: None,
        });
        let role = kernel::role_of(Some(&ask));
        assert!(kernel::receiver_refuses(true, ask.scope, role));
        // An inline Ask, a confined call and a verified call are Local.
        let inline = WorkflowRun::InlineDelegate.class(Case {
            mode: RevMode::Enforce,
            read_only_mandate: true,
            draw_effects: None,
        });
        assert!(!kernel::receiver_refuses(
            true,
            inline.scope,
            kernel::role_of(Some(&inline)),
        ));
        let mut confined = CallClass::new(Internal, Reversibility::Clean, Basis::Declared);
        confined.confined = true;
        assert_eq!(kernel::role_of(Some(&confined)), Role::Local);
        // An app `Internal` tool that is neither confined nor verified is
        // never Local (V9).
        for class in [
            Reversibility::Clean,
            Reversibility::Residue,
            Reversibility::Irreversible,
        ] {
            let app = CallClass::new(Internal, class, Basis::Declared);
            assert_ne!(kernel::role_of(Some(&app)), Role::Local, "{class:?}");
        }
    }
}

/// The mode read of issue #2997: record rows 9 and 10 of
/// `docs/design/DESIGN-2972-1-shadow.md`.
///
/// Each run takes one approved write and then a fan-out of two children.
/// An `agent_loop` run and a durable `agent` op each run it.
#[cfg(feature = "sqlite")]
mod mode_read {
    use std::collections::BTreeMap;
    use std::path::PathBuf;
    use std::sync::{Arc, Mutex};

    use autumn_harvest::ExecutionId;
    use autumn_harvest::event::WorkflowEvent;
    use autumn_harvest::telemetry::MetricsRecorder;
    use autumn_harvest::testing::{ReplayReport, ReplayStatus, WorkflowReplayer};
    use autumn_harvest_agent::mesh::DELEGATE_TOOL;
    use autumn_harvest_agent::{
        AgentHarness, AgentId, AgentOp, AgentProfile, AgentReport, AgentState, AgentTask, Approval,
        ChatRequest, ChatRole, ContentPart, Mandate, Peer, RevCounters, RevMode, Rule, ToolEffect,
        ToolRules, agent_info, agent_loop_info, sqlite,
    };
    use autumn_harvest_sqlite::{RunState, SqliteRuntime};
    use serde_json::{Value, json};

    use crate::common::{Recorder, TryFnModel, answer, calls, recorded_tool, runtime};

    /// The input of the root run and of the agent op.
    const ROOT_INPUT: &str = "save it and plan the trip";

    /// The kind of the agent that does not opt in.
    const PLAIN_KIND: &str = "plain";

    /// The kind of the agent that opts in to `Shadow`.
    const OPTED_KIND: &str = "opted";

    fn fresh_db() -> (tempfile::TempDir, PathBuf) {
        let dir = tempfile::tempdir().expect("a temporary directory");
        let path = dir.path().join("agent.db");
        (dir, path)
    }

    /// The text of the first user message of a request.
    fn first_user(request: &ChatRequest) -> String {
        request
            .messages
            .iter()
            .find(|message| message.role == ChatRole::User)
            .and_then(|message| match message.content.first() {
                Some(ContentPart::Text(text)) => Some(text.clone()),
                _ => None,
            })
            .unwrap_or_default()
    }

    /// The number of tool results in a request.
    fn results(request: &ChatRequest) -> usize {
        request
            .messages
            .iter()
            .flat_map(|message| message.content.iter())
            .filter(|part| matches!(part, ContentPart::ToolResult { .. }))
            .count()
    }

    /// The root writes once, then delegates to two peers at once, then
    /// answers. Each child answers at once.
    fn model() -> Arc<TryFnModel> {
        TryFnModel::new(|request| {
            if first_user(request) != ROOT_INPUT {
                return answer("found", 1);
            }
            match results(request) {
                0 => calls(&[("w1", "write", json!({"n": 1}))], 1),
                1 => calls(
                    &[
                        (
                            "d1",
                            DELEGATE_TOOL,
                            json!({"agent": "flights", "task": "find flights"}),
                        ),
                        (
                            "d2",
                            DELEGATE_TOOL,
                            json!({"agent": "hotels", "task": "find hotels"}),
                        ),
                    ],
                    1,
                ),
                _ => answer("saved and planned", 1),
            }
        })
    }

    fn mandate() -> Mandate {
        Mandate::new("planner").peers(["flights", "hotels"])
    }

    /// A profile of `kind` that fans out to two children.
    fn profile(kind: &str, reversibility: Option<RevMode>) -> AgentProfile {
        let mut profile = AgentProfile::new(kind)
            .mandate(mandate())
            .parallel_children(2);
        profile.reversibility = reversibility;
        profile
    }

    /// A harness whose `write` tool asks for an approval.
    fn harness() -> AgentHarness {
        let recorder = Arc::new(Recorder::default());
        harness_with(recorded_tool("write", ToolEffect::Write, &recorder))
    }

    /// A harness whose tool `write` asks for an approval.
    fn harness_with(write: Arc<dyn autumn_harvest_agent::Tool>) -> AgentHarness {
        AgentHarness::new(model())
            .tool(write)
            .policy(Arc::new(
                ToolRules::new().effect(ToolEffect::Write, Rule::Ask),
            ))
            .peer(Peer::new("flights", "Finds flights."))
            .peer(Peer::new("hotels", "Finds hotels."))
            .agent(profile(PLAIN_KIND, None))
            .agent(profile(OPTED_KIND, Some(RevMode::Shadow)))
    }

    /// The root task of an `agent_loop` run.
    fn root_task(reversibility: Option<RevMode>) -> AgentTask {
        let mut task = AgentTask::new(ROOT_INPUT)
            .mandate(mandate())
            .parallel_children(2);
        task.reversibility = reversibility;
        task
    }

    fn agent(kind: &str) -> AgentId {
        AgentId::new(kind, "acct-1").unwrap()
    }

    /// Run `task` to its end: approve the write and let the fan-out run.
    async fn run_loop(
        rt: &mut SqliteRuntime,
        task: &AgentTask,
    ) -> (ExecutionId, Vec<WorkflowEvent>) {
        let exec = sqlite::start(rt, task).unwrap();
        let RunState::WaitingSignal(signal) = rt.run_until_blocked(exec).await.unwrap() else {
            panic!("the run waits on its approval");
        };
        sqlite::decide(rt, exec, &signal, &Approval::Approve).unwrap();
        let state = rt.run_until_blocked(exec).await.unwrap();
        assert!(matches!(state, RunState::Completed(_)), "{state:?}");
        (exec, rt.load_history(exec).unwrap())
    }

    /// Run one op of `agent` to its end, then delete the agent, so its run
    /// ends.
    async fn run_agent(
        rt: &mut SqliteRuntime,
        agent: &AgentId,
    ) -> (ExecutionId, Vec<WorkflowEvent>) {
        let (exec, _) = run_op(rt, agent).await;
        sqlite::delete(rt, agent, None).unwrap();
        sqlite::drive(rt, agent).await.unwrap();
        (exec, rt.load_history(exec).unwrap())
    }

    /// Run one op of `agent` to its end. Returns the run and the state
    /// after the op.
    async fn run_op(rt: &mut SqliteRuntime, agent: &AgentId) -> (ExecutionId, AgentState) {
        sqlite::send(rt, agent, &AgentOp::message(ROOT_INPUT), None).unwrap();
        let signal = match sqlite::drive(rt, agent).await.unwrap() {
            Some(RunState::WaitingSignal(signal)) if signal.starts_with("tool_approval:") => signal,
            other => panic!("the op waits on its approval, got {other:?}"),
        };
        let exec = sqlite::current_run(rt, agent).unwrap().unwrap();
        sqlite::decide(rt, exec, &signal, &Approval::Approve).unwrap();
        sqlite::drive(rt, agent).await.unwrap();
        let state = sqlite::state(rt, agent).await.unwrap().unwrap();
        assert_eq!(state.last_answer.as_deref(), Some("saved and planned"));
        (exec, state)
    }

    /// The child inputs that `events` start.
    fn child_inputs(events: &[WorkflowEvent]) -> Vec<Value> {
        events
            .iter()
            .filter_map(|event| match event {
                WorkflowEvent::ChildWorkflowStarted { input, .. } => Some(input.clone()),
                _ => None,
            })
            .collect()
    }

    /// The patch of the mode read.
    const PATCH_MARKER: &str = "patch:agent_reversibility";

    /// The side effect that records the effective mode.
    const MODE_SIDE_EFFECT: &str = "agent.reversibility.mode";

    /// A history that `trunk-dev` recorded at `5ee13be`, before the mode
    /// read. It holds four runs of the script of this module. An
    /// `agent_loop` run and an `agent` run each run with no opt-in and with
    /// a `Shadow` opt-in. The phase 0 opt-in field existed, but nothing read
    /// it.
    const PRE_PATCH_HISTORY: &str = include_str!("fixtures/pre_2997_history.json");

    /// The harness with a `Shadow` ceiling.
    fn shadow_harness() -> AgentHarness {
        harness()
            .reversibility_ceiling(RevMode::Shadow)
            .expect("phase 1 allows a Shadow ceiling")
    }

    /// The values of each mode side effect in `events`.
    fn recorded_modes(events: &[WorkflowEvent]) -> Vec<Value> {
        events
            .iter()
            .filter_map(|event| match event {
                WorkflowEvent::SideEffectRecorded { name, value, .. }
                    if name.as_deref() == Some(MODE_SIDE_EFFECT) =>
                {
                    Some(value.clone())
                }
                _ => None,
            })
            .collect()
    }

    /// The number of `agent_reversibility` markers in `events`. A phase
    /// patch such as `agent_reversibility_unknown` does not count.
    fn markers(events: &[WorkflowEvent]) -> usize {
        marker_count(events, PATCH_MARKER)
    }

    /// The number of markers named `marker` in `events`.
    fn marker_count(events: &[WorkflowEvent], marker: &str) -> usize {
        events
            .iter()
            .filter(|event| matches!(event, WorkflowEvent::MarkerRecorded { name, .. } if name == marker))
            .count()
    }

    /// The names of the reversibility markers in `events`, in order: the
    /// mode patch, a phase patch and a value patch.
    fn rev_markers(events: &[WorkflowEvent]) -> Vec<String> {
        events
            .iter()
            .filter_map(|event| match event {
                WorkflowEvent::MarkerRecorded { name, .. } if name.starts_with(PATCH_MARKER) => {
                    Some(name.clone())
                }
                _ => None,
            })
            .collect()
    }

    /// Replay `events` strictly on a worker with a `Shadow` ceiling.
    async fn replay(
        exec: ExecutionId,
        workflow_id: Option<&str>,
        events: Vec<WorkflowEvent>,
    ) -> ReplayReport {
        replay_on(shadow_harness(), exec, workflow_id, events).await
    }

    /// Replay `events` strictly on a worker that holds `harness`.
    async fn replay_on(
        harness: AgentHarness,
        exec: ExecutionId,
        workflow_id: Option<&str>,
        events: Vec<WorkflowEvent>,
    ) -> ReplayReport {
        let replayer = workflow_id.map_or_else(
            || WorkflowReplayer::new().register(vec![agent_loop_info()]),
            |id| {
                WorkflowReplayer::new()
                    .register(vec![agent_info()])
                    .with_workflow_id(id)
            },
        );
        replayer
            .with_state(harness)
            .with_execution_id(exec)
            .replay_from_events(events)
            .await
    }

    fn assert_replayed(report: &ReplayReport) {
        assert!(
            matches!(report.status, ReplayStatus::ReplaySucceeded),
            "{report}"
        );
    }

    /// Record rows 9 and 10. A history from before the patch replays
    /// strictly on a worker with a `Shadow` ceiling. An opted-in run of
    /// that history stays `Off`: it records no marker and its children
    /// keep their old input. A strict replay compares each activity and
    /// child input, so a run with no opt-in replays byte-identically.
    #[tokio::test(flavor = "multi_thread")]
    async fn a_history_from_before_the_patch_replays_and_stays_off() {
        assert!(!PRE_PATCH_HISTORY.contains(PATCH_MARKER));
        assert!(!PRE_PATCH_HISTORY.contains(MODE_SIDE_EFFECT));
        let doc: Value = serde_json::from_str(PRE_PATCH_HISTORY).unwrap();
        for name in ["loop_plain", "loop_opted", "agent_plain", "agent_opted"] {
            let run = &doc[name];
            let exec: ExecutionId = serde_json::from_value(run["execution_id"].clone()).unwrap();
            let events: Vec<WorkflowEvent> = serde_json::from_value(run["events"].clone()).unwrap();
            assert_eq!(child_inputs(&events).len(), 2, "{name} fans out");
            let report = replay(exec, run["workflow_id"].as_str(), events).await;
            assert_replayed(&report);
        }
    }

    /// Record row 9. With no opt-in, a worker with a `Shadow` ceiling
    /// records no marker and no mode. Each child starts with the bytes of
    /// the pinned history.
    #[tokio::test(flavor = "multi_thread")]
    async fn a_run_with_no_opt_in_records_nothing_new() {
        let doc: Value = serde_json::from_str(PRE_PATCH_HISTORY).unwrap();
        let pinned = |name: &str| {
            let events: Vec<WorkflowEvent> =
                serde_json::from_value(doc[name]["events"].clone()).unwrap();
            child_inputs(&events)
        };
        let (_dir, db) = fresh_db();
        let mut rt = runtime(&db, shadow_harness());

        let (exec, events) = run_loop(&mut rt, &root_task(None)).await;
        assert_eq!(markers(&events), 0);
        assert_eq!(recorded_modes(&events).len(), 0);
        assert_eq!(child_inputs(&events), pinned("loop_plain"));
        assert_replayed(&replay(exec, None, events).await);

        // An explicit `Off` asks nothing either.
        let (_, events) = run_loop(&mut rt, &root_task(Some(RevMode::Off))).await;
        assert_eq!(markers(&events), 0);
        assert_eq!(recorded_modes(&events).len(), 0);

        let id = agent(PLAIN_KIND);
        let (exec, events) = run_agent(&mut rt, &id).await;
        assert_eq!(markers(&events), 0);
        assert_eq!(recorded_modes(&events).len(), 0);
        assert_eq!(child_inputs(&events), pinned("agent_plain"));
        assert_replayed(&replay(exec, Some(id.as_str()), events).await);
    }

    /// An opted-in run under a `Shadow` ceiling reads the mode once at run
    /// start. An agent reads it once per op. A fan-out child takes the mode
    /// of its parent, and the history replays strictly.
    #[tokio::test(flavor = "multi_thread")]
    async fn an_opted_in_run_records_the_mode_once_and_its_children_take_it() {
        let (_dir, db) = fresh_db();
        let mut rt = runtime(&db, shadow_harness());

        let (exec, events) = run_loop(&mut rt, &root_task(Some(RevMode::Shadow))).await;
        assert_eq!(markers(&events), 1);
        assert_eq!(recorded_modes(&events), [json!("shadow")]);
        for child in child_inputs(&events) {
            assert_eq!(child["reversibility"], json!("shadow"), "{child}");
        }
        assert_replayed(&replay(exec, None, events).await);

        // An opt-in that this binary does not know takes the ceiling.
        let (_, events) = run_loop(&mut rt, &root_task(Some(RevMode::Unknown))).await;
        assert_eq!(recorded_modes(&events), [json!("shadow")]);

        let id = agent(OPTED_KIND);
        let (exec, events) = run_agent(&mut rt, &id).await;
        assert_eq!(markers(&events), 1);
        assert_eq!(recorded_modes(&events), [json!("shadow")]);
        for child in child_inputs(&events) {
            assert_eq!(child["reversibility"], json!("shadow"), "{child}");
        }
        assert_replayed(&replay(exec, Some(id.as_str()), events).await);
    }

    /// A recorded mode that this binary does not know fails the workflow
    /// task. It never reads as `Off` (hub M7).
    #[tokio::test(flavor = "multi_thread")]
    async fn a_recorded_unknown_mode_does_not_replay_as_off() {
        let (_dir, db) = fresh_db();
        let mut rt = runtime(&db, shadow_harness());
        let (exec, mut events) = run_loop(&mut rt, &root_task(Some(RevMode::Shadow))).await;
        for event in &mut events {
            if let WorkflowEvent::SideEffectRecorded { name, value, .. } = event
                && name.as_deref() == Some(MODE_SIDE_EFFECT)
            {
                *value = json!("future_mode");
            }
        }
        let report = replay(exec, None, events).await;
        let text = report.to_string();
        assert!(
            !matches!(report.status, ReplayStatus::ReplaySucceeded),
            "{text}"
        );
        assert!(text.contains("HandlerPanic"), "{text}");
        assert!(text.contains("does not know"), "{text}");
    }

    /// The marker of the phase 2 patch (hub section 2.2).
    const UNKNOWN_MARKER: &str = "patch:agent_reversibility_unknown";

    /// A history that this branch recorded at `512e329`, before the phase 2
    /// patch. It holds four runs of the script of this module on a worker
    /// with a `Shadow` ceiling. The two opted-in runs read `Shadow` and
    /// record the phase 1 marker only. No tool call carries an approval.
    const PRE_UNKNOWN_HISTORY: &str = include_str!("fixtures/pre_3021_history.json");

    /// The harness with an `Enforce` ceiling, which the builder allows from
    /// issue #3031 on.
    fn enforce_harness() -> AgentHarness {
        harness()
            .reversibility_ceiling(RevMode::Enforce)
            .expect("phase 2 allows an Enforce ceiling")
    }

    /// The child runs that `events` start.
    fn child_ids(events: &[WorkflowEvent]) -> Vec<ExecutionId> {
        events
            .iter()
            .filter_map(|event| match event {
                WorkflowEvent::ChildWorkflowStarted { child_id, .. } => Some(*child_id),
                _ => None,
            })
            .collect()
    }

    /// The input of each tool-call activity in `events`.
    fn tool_requests(events: &[WorkflowEvent]) -> Vec<Value> {
        events
            .iter()
            .filter_map(|event| match event {
                WorkflowEvent::ActivityScheduled { name, input, .. }
                    if name == "agent_tool_call" =>
                {
                    Some(input.clone())
                }
                _ => None,
            })
            .collect()
    }

    /// Phase 2 record section 9, first row (issue #3021). An opted-in run
    /// under a ceiling of `Off` records the `agent_reversibility` marker and
    /// no phase 2 or phase 3 marker. Its mode is `Off`, so it asks no later
    /// patch (hub section 2.1, step 5).
    #[tokio::test(flavor = "multi_thread")]
    async fn an_opted_in_run_under_an_off_ceiling_records_only_the_mode_marker() {
        let (_dir, db) = fresh_db();
        let mut rt = runtime(&db, harness());

        let (exec, events) = run_loop(&mut rt, &root_task(Some(RevMode::Shadow))).await;
        assert_eq!(rev_markers(&events), [PATCH_MARKER]);
        assert_eq!(recorded_modes(&events), [json!("off")]);
        for child in child_ids(&events) {
            let child = rt.load_history(child).unwrap();
            assert_eq!(rev_markers(&child), Vec::<String>::new());
        }
        assert_replayed(&replay(exec, None, events).await);

        let id = agent(OPTED_KIND);
        let (exec, events) = run_agent(&mut rt, &id).await;
        assert_eq!(rev_markers(&events), [PATCH_MARKER]);
        assert_eq!(recorded_modes(&events), [json!("off")]);
        assert_replayed(&replay(exec, Some(id.as_str()), events).await);
    }

    /// An opted-in run whose mode is not `Off` asks the phase 2 patch right
    /// after the mode. It then asks the phase 3 patch (hub section 2.1,
    /// step 5, issue #3036). A durable agent asks both at each op start. A fan-out
    /// child reads the mode of its parent, so it asks both too. Each history
    /// replays strictly.
    #[tokio::test(flavor = "multi_thread")]
    async fn an_opted_in_run_that_is_on_records_the_phase_patches() {
        let cases = [
            (shadow_harness(), RevMode::Shadow, "shadow"),
            (enforce_harness(), RevMode::Enforce, "enforce"),
        ];
        for (harness, opt_in, mode) in cases {
            let (_dir, db) = fresh_db();
            let mut rt = runtime(&db, harness);

            let (exec, events) = run_loop(&mut rt, &root_task(Some(opt_in))).await;
            assert_eq!(
                rev_markers(&events),
                [PATCH_MARKER, UNKNOWN_MARKER, COMPENSATION_MARKER],
                "{mode}"
            );
            assert_eq!(recorded_modes(&events), [json!(mode)]);
            // `Enforce` bounds the fan-out to 1, so its delegations run
            // inline on the tree of the root and start no child run.
            let children = child_ids(&events);
            let fan_out = if opt_in == RevMode::Shadow { 2 } else { 0 };
            assert_eq!(children.len(), fan_out, "{mode}");
            for child in children {
                let child = rt.load_history(child).unwrap();
                assert_eq!(
                    rev_markers(&child),
                    [PATCH_MARKER, UNKNOWN_MARKER, COMPENSATION_MARKER],
                    "{mode}"
                );
            }
            assert_replayed(&replay(exec, None, events).await);

            // The profile opts in to `Shadow`, so each op reads `Shadow`.
            let id = agent(OPTED_KIND);
            let (exec, events) = run_agent(&mut rt, &id).await;
            assert_eq!(
                rev_markers(&events),
                [PATCH_MARKER, UNKNOWN_MARKER, COMPENSATION_MARKER],
                "{mode}"
            );
            assert_eq!(recorded_modes(&events), [json!("shadow")]);
            assert_replayed(&replay(exec, Some(id.as_str()), events).await);
        }
    }

    /// Hub section 5, criterion 1, phase 2 share (issue #3021). A history
    /// from before the phase 2 patch replays strictly on a phase 2 worker,
    /// whatever its ceiling. A strict replay compares each activity input,
    /// so an opted-in run of that history still sends no approval name.
    #[tokio::test(flavor = "multi_thread")]
    async fn a_history_from_before_the_unknown_patch_replays_strictly() {
        assert!(!PRE_UNKNOWN_HISTORY.contains(UNKNOWN_MARKER));
        let doc: Value = serde_json::from_str(PRE_UNKNOWN_HISTORY).unwrap();
        for name in ["loop_plain", "loop_opted", "agent_plain", "agent_opted"] {
            let run = &doc[name];
            let exec: ExecutionId = serde_json::from_value(run["execution_id"].clone()).unwrap();
            let events: Vec<WorkflowEvent> = serde_json::from_value(run["events"].clone()).unwrap();
            let opted = name.ends_with("opted");
            assert_eq!(markers(&events), usize::from(opted), "{name}");
            let requests = tool_requests(&events);
            assert_eq!(requests.len(), 1, "{name}");
            assert_eq!(requests[0].get("rev").is_some(), opted, "{name}");
            assert!(requests[0].get("approval").is_none(), "{name}");
            for harness in [shadow_harness(), enforce_harness()] {
                let report =
                    replay_on(harness, exec, run["workflow_id"].as_str(), events.clone()).await;
                assert_replayed(&report);
            }
        }
    }

    /// The marker of the phase 3 patch (hub section 2.2, issue #3036).
    const COMPENSATION_MARKER: &str = "patch:agent_reversibility_compensation";

    /// A history that this branch recorded at `acafad40`, before the phase 3
    /// patch. It holds five runs of the script of this module, whose `write`
    /// tool captures. The opted-in runs read `Shadow`, and `loop_enforce`
    /// reads `Enforce`. Each records the phase 1 and phase 2 markers only,
    /// and no run schedules a capture.
    const PRE_COMPENSATION_HISTORY: &str = include_str!("fixtures/pre_3036_history.json");

    /// Hub section 5, criterion 1, phase 3 share (issue #3036). A history
    /// from before the phase 3 patch replays strictly on a phase 3 worker,
    /// whatever its ceiling. Its `write` tool captures, but the run meets no
    /// phase 3 marker, so it schedules no capture on replay (M5).
    ///
    /// Issue #3037. Each run of that phase 2 history still schedules
    /// `agent_tool_call`. A worker whose `write` tool also captures with a
    /// precondition and compensates replays it strictly, so it never moves
    /// the call to `agent_tool_effect`.
    #[tokio::test(flavor = "multi_thread")]
    async fn a_history_from_before_the_compensation_patch_replays_strictly() {
        assert!(!PRE_COMPENSATION_HISTORY.contains(COMPENSATION_MARKER));
        assert!(!PRE_COMPENSATION_HISTORY.contains("agent_tool_capture"));
        assert!(!PRE_COMPENSATION_HISTORY.contains("agent_tool_effect"));
        let doc: Value = serde_json::from_str(PRE_COMPENSATION_HISTORY).unwrap();
        let runs = [
            "loop_plain",
            "loop_opted",
            "loop_enforce",
            "agent_plain",
            "agent_opted",
        ];
        for name in runs {
            let run = &doc[name];
            let exec: ExecutionId = serde_json::from_value(run["execution_id"].clone()).unwrap();
            let events: Vec<WorkflowEvent> = serde_json::from_value(run["events"].clone()).unwrap();
            let opted = !name.ends_with("plain");
            let expected: &[&str] = if opted {
                &[PATCH_MARKER, UNKNOWN_MARKER]
            } else {
                &[]
            };
            assert_eq!(rev_markers(&events), expected, "{name}");
            assert_eq!(tool_requests(&events).len(), 1, "{name}");
            let captor = || -> Arc<dyn autumn_harvest_agent::Tool> {
                crate::capture::Captor::new(crate::capture::Mode::Plain)
            };
            for ceiling in [RevMode::Shadow, RevMode::Enforce] {
                let harness = harness_with(captor())
                    .reversibility_ceiling(ceiling)
                    .unwrap();
                let report =
                    replay_on(harness, exec, run["workflow_id"].as_str(), events.clone()).await;
                assert_replayed(&report);
                let guarded =
                    crate::effect::Guarded::with(crate::effect::Echo::Same, true, true, false);
                let harness = harness_with(guarded as Arc<dyn autumn_harvest_agent::Tool>)
                    .reversibility_ceiling(ceiling)
                    .unwrap();
                let report =
                    replay_on(harness, exec, run["workflow_id"].as_str(), events.clone()).await;
                assert_replayed(&report);
            }
        }
    }

    /// A `write` tool that records the approval name of each run.
    fn approval_tool(
        seen: &Arc<Mutex<Vec<Option<String>>>>,
    ) -> Arc<dyn autumn_harvest_agent::Tool> {
        let seen = Arc::clone(seen);
        autumn_harvest_agent::FnTool::with_context(
            "write",
            "A test tool.",
            json!({"type": "object"}),
            move |input: Value, ctx: autumn_harvest_agent::ToolContext| {
                seen.lock().unwrap().push(ctx.approval);
                async move { Ok(json!({"echo": input})) }
            },
        )
        .effect(ToolEffect::Write)
        .shared()
    }

    /// Run `task`, answer its approval with `answer` and let it end.
    /// Returns the run, the approval name and the history.
    async fn answered_loop(
        rt: &mut SqliteRuntime,
        task: &AgentTask,
        decision: &Approval,
    ) -> (ExecutionId, String, Vec<WorkflowEvent>) {
        let exec = sqlite::start(rt, task).unwrap();
        let RunState::WaitingSignal(signal) = rt.run_until_blocked(exec).await.unwrap() else {
            panic!("the run waits on its approval");
        };
        sqlite::decide(rt, exec, &signal, decision).unwrap();
        let state = rt.run_until_blocked(exec).await.unwrap();
        assert!(matches!(state, RunState::Completed(_)), "{state:?}");
        (exec, signal, rt.load_history(exec).unwrap())
    }

    /// Issue #3021. An approved call of an opted-in run whose mode is not
    /// `Off` reads the name of its approval signal, after `Approve` and
    /// after `Edit`. The request records the name, and the history replays
    /// strictly. A run with no opt-in, or with the mode `Off`, keeps its
    /// old request bytes, so its tool reads no name.
    #[tokio::test(flavor = "multi_thread")]
    async fn an_approved_call_reads_its_approval_name() {
        let seen = Arc::new(Mutex::new(Vec::new()));
        let take =
            |seen: &Arc<Mutex<Vec<Option<String>>>>| std::mem::take(&mut *seen.lock().unwrap());
        let edit = Approval::Edit {
            arguments: json!({"n": 2}),
        };
        let on = [
            (
                harness_with(approval_tool(&seen))
                    .reversibility_ceiling(RevMode::Shadow)
                    .unwrap(),
                RevMode::Shadow,
            ),
            (
                harness_with(approval_tool(&seen))
                    .reversibility_ceiling(RevMode::Enforce)
                    .expect("phase 2 allows an Enforce ceiling"),
                RevMode::Enforce,
            ),
        ];
        for (harness, opt_in) in on {
            let (_dir, db) = fresh_db();
            let mut rt = runtime(&db, harness);
            for decision in [&Approval::Approve, &edit] {
                let task = root_task(Some(opt_in));
                let (exec, signal, events) = answered_loop(&mut rt, &task, decision).await;
                assert!(signal.starts_with("tool_approval:"), "{signal}");
                assert_eq!(
                    take(&seen),
                    [Some(signal.clone())],
                    "{opt_in:?} {decision:?}"
                );
                let requests = tool_requests(&events);
                assert_eq!(requests[0]["approval"], json!(signal));
                assert_replayed(&replay(exec, None, events).await);
            }
        }

        // The durable agent passes the name from its op too.
        let (_dir, db) = fresh_db();
        let shadow = harness_with(approval_tool(&seen))
            .reversibility_ceiling(RevMode::Shadow)
            .unwrap();
        let mut rt = runtime(&db, shadow);
        run_op(&mut rt, &agent(OPTED_KIND)).await;
        let names = take(&seen);
        assert_eq!(names.len(), 1);
        assert!(
            names[0]
                .as_deref()
                .is_some_and(|name| name.starts_with("tool_approval:"))
        );

        // No opt-in, and an opt-in under an `Off` ceiling, send no name.
        run_op(&mut rt, &agent(PLAIN_KIND)).await;
        assert_eq!(take(&seen), [None]);
        let off = harness_with(approval_tool(&seen));
        let (_dir, db) = fresh_db();
        let mut rt = runtime(&db, off);
        for task in [root_task(None), root_task(Some(RevMode::Shadow))] {
            let (_, _, events) = answered_loop(&mut rt, &task, &Approval::Approve).await;
            assert_eq!(take(&seen), [None]);
            assert!(tool_requests(&events)[0].get("approval").is_none());
        }
    }

    /// The report that ends the run of `events`.
    fn final_report(events: &[WorkflowEvent]) -> Value {
        events
            .iter()
            .find_map(|event| match event {
                WorkflowEvent::WorkflowCompleted { output } => Some(output.clone()),
                _ => None,
            })
            .expect("the run completed")
    }

    /// The reports of the fan-out children in `events`.
    fn child_reports(events: &[WorkflowEvent]) -> Vec<Value> {
        events
            .iter()
            .filter_map(|event| match event {
                WorkflowEvent::ChildWorkflowCompleted { output, .. } => Some(output.clone()),
                _ => None,
            })
            .collect()
    }

    /// Issues #2998 and #2999. A `Shadow` run reports its counters over
    /// the whole run tree. The write counts at its declared cell, and the
    /// two inline delegations count at the class of the workflow tool. The
    /// write gets no would-be Ask, because the app layers already ask. Each
    /// child answers at once, so it reports only its own unit (issue
    /// #3002). Each fan-out sibling is one opaque P step of the root (issue
    /// #3006). The approved write committed the first unit, so each sibling
    /// is a would-be pivot Ask that opens a unit. The tree counts five
    /// units: three for the root and one for each fan-out child. Each of the
    /// three runs counts its start (issue #3009). A run with no opt-in
    /// reports `None` and keeps its report bytes. The state of a durable
    /// agent follows the same rule. Its message op is attended.
    #[tokio::test(flavor = "multi_thread")]
    async fn a_shadow_run_reports_its_counters_and_a_run_with_no_opt_in_reports_none() {
        let (_dir, db) = fresh_db();
        let mut rt = runtime(&db, shadow_harness());
        let counted = json!({
            "calls": {
                "declared": {"write_irreversible": 1},
                "harness_verified": {"internal_clean": 2},
            },
            "opaque_steps": 2,
            "pivot_asks": 2,
            "shadow_starts": 3,
            "units": 5,
        });
        let counters: RevCounters = serde_json::from_value(counted.clone()).unwrap();

        let (exec, events) = run_loop(&mut rt, &root_task(Some(RevMode::Shadow))).await;
        let output = final_report(&events);
        assert_eq!(output["reversibility"], counted, "{output}");
        let report: AgentReport = serde_json::from_value(output).unwrap();
        assert_eq!(report.reversibility, Some(Box::new(counters)));
        let children = child_reports(&events);
        assert_eq!(children.len(), 2);
        for child in children {
            let own = json!({"shadow_starts": 1, "units": 1});
            assert_eq!(child["reversibility"], own, "{child}");
        }
        assert_replayed(&replay(exec, None, events).await);

        let (_, events) = run_loop(&mut rt, &root_task(None)).await;
        let output = final_report(&events);
        assert!(output.get("reversibility").is_none(), "{output}");
        for child in child_reports(&events) {
            assert!(child.get("reversibility").is_none(), "{child}");
        }

        // A message op comes from a person, so it is attended and counts
        // each call in the attended subset too (issue #3001).
        let mut attended = counted;
        attended["attended_calls"] = attended["calls"].clone();
        let attended: RevCounters = serde_json::from_value(attended).unwrap();
        let (_, state) = run_op(&mut rt, &agent(OPTED_KIND)).await;
        assert_eq!(state.reversibility, Some(Box::new(attended)));
        let (_, state) = run_op(&mut rt, &agent(PLAIN_KIND)).await;
        assert_eq!(state.reversibility, None);
    }

    /// The key of one emitted series: the metric, then its labels in order.
    pub type Series = (&'static str, Vec<(&'static str, String)>);

    /// A recorder that sums each reversibility series that it gets.
    #[derive(Default)]
    pub struct Emitted(Mutex<BTreeMap<Series, u64>>);

    impl Emitted {
        fn add(&self, metric: &'static str, labels: Vec<(&'static str, String)>, count: u64) {
            assert!(count > 0, "a zero count is never emitted");
            let mut sums = self.0.lock().unwrap();
            *sums.entry((metric, labels)).or_default() += count;
        }

        pub fn take(&self) -> BTreeMap<Series, u64> {
            std::mem::take(&mut *self.0.lock().unwrap())
        }
    }

    impl MetricsRecorder for Emitted {
        fn record_agent_reversibility_calls(
            &self,
            mode: &str,
            scope: &str,
            class: &str,
            basis: &str,
            count: u64,
        ) {
            let labels = vec![
                ("mode", mode.to_owned()),
                ("scope", scope.to_owned()),
                ("class", class.to_owned()),
                ("basis", basis.to_owned()),
            ];
            self.add("calls", labels, count);
        }

        fn record_agent_reversibility_would_ask(
            &self,
            mode: &str,
            scope: &str,
            class: &str,
            count: u64,
        ) {
            let labels = vec![
                ("mode", mode.to_owned()),
                ("scope", scope.to_owned()),
                ("class", class.to_owned()),
            ];
            self.add("would_ask", labels, count);
        }

        fn record_agent_reversibility_would_deny(
            &self,
            mode: &str,
            scope: &str,
            class: &str,
            count: u64,
        ) {
            let labels = vec![
                ("mode", mode.to_owned()),
                ("scope", scope.to_owned()),
                ("class", class.to_owned()),
            ];
            self.add("would_deny", labels, count);
        }

        fn record_agent_reversibility_event(&self, mode: &str, kind: &str, count: u64) {
            let labels = vec![("mode", mode.to_owned()), ("kind", kind.to_owned())];
            self.add("events", labels, count);
        }

        fn record_agent_reversibility_unknown_outcomes(
            &self,
            mode: &str,
            reason: &str,
            count: u64,
        ) {
            let labels = vec![("mode", mode.to_owned()), ("reason", reason.to_owned())];
            self.add("unknown_outcomes", labels, count);
        }
    }

    /// The events `kind` of each count field (hub section 1.3).
    const KINDS: [(&str, &str); 11] = [
        ("shadow_starts", "start"),
        ("units", "unit_opened"),
        ("pivot_asks", "pivot_ask"),
        ("speculative_refusals", "speculative_refusal"),
        ("violations", "violation"),
        ("unclassified_turns", "unclassified_turn"),
        ("unclassified_outcomes", "unclassified_outcome"),
        ("opaque_steps", "opaque_step"),
        ("receiver_refusals", "receiver_refusal"),
        ("demotions_cleared", "demotion_cleared"),
        ("pending_gates", "pending_gate"),
    ];

    /// Split a cell key such as `read_only_clean` into its scope and class.
    fn cell(key: &str) -> (String, String) {
        let (scope, class) = key.rsplit_once('_').expect("a cell key");
        (scope.to_owned(), class.to_owned())
    }

    /// The `Shadow` series that the counters of a run tree sum to. A test
    /// copy of the projection, so the two can disagree. `attended_calls`
    /// stays in the reports only.
    pub fn series(counters: &Value) -> BTreeMap<Series, u64> {
        let mut sums = BTreeMap::new();
        let mode = || ("mode", "shadow".to_owned());
        for (basis, cells) in counters["calls"].as_object().into_iter().flatten() {
            for (key, count) in cells.as_object().into_iter().flatten() {
                let (scope, class) = cell(key);
                let labels = vec![
                    mode(),
                    ("scope", scope),
                    ("class", class),
                    ("basis", basis.clone()),
                ];
                sums.insert(("calls", labels), count.as_u64().unwrap());
            }
        }
        for metric in ["would_ask", "would_deny"] {
            for (key, count) in counters[metric].as_object().into_iter().flatten() {
                let (scope, class) = cell(key);
                let labels = vec![mode(), ("scope", scope), ("class", class)];
                sums.insert((metric, labels), count.as_u64().unwrap());
            }
        }
        for (field, kind) in KINDS {
            if let Some(count) = counters[field].as_u64() {
                let labels = vec![mode(), ("kind", kind.to_owned())];
                sums.insert(("events", labels), count);
            }
        }
        for (reason, count) in counters["unknown"].as_object().into_iter().flatten() {
            let labels = vec![mode(), ("reason", reason.clone())];
            sums.insert(("unknown_outcomes", labels), count.as_u64().unwrap());
        }
        sums
    }

    /// A runtime with a `Shadow` ceiling that sends the workflow metrics
    /// to `emitted`.
    fn counted_runtime(db: &std::path::Path, emitted: &Arc<Emitted>) -> SqliteRuntime {
        let mut rt = runtime(db, shadow_harness());
        rt.set_metrics(emitted.clone());
        rt
    }

    /// Issue #3009. A `Shadow` run emits its counters as metrics, one
    /// series per non-zero count. The root and each fan-out child emit
    /// their own trees, so the series sum to the report of the root. A run
    /// with no opt-in emits nothing. A durable op emits the same series as
    /// its state counts.
    #[tokio::test(flavor = "multi_thread")]
    async fn a_shadow_run_emits_its_metrics_and_a_run_with_no_opt_in_emits_none() {
        let (_dir, db) = fresh_db();
        let emitted = Arc::new(Emitted::default());
        let mut rt = counted_runtime(&db, &emitted);

        let (_, events) = run_loop(&mut rt, &root_task(Some(RevMode::Shadow))).await;
        let counters = final_report(&events)["reversibility"].clone();
        assert_eq!(counters["shadow_starts"], json!(3), "{counters}");
        let sums = emitted.take();
        assert_eq!(sums, series(&counters));
        let calls = vec![
            ("mode", "shadow".to_owned()),
            ("scope", "write".to_owned()),
            ("class", "irreversible".to_owned()),
            ("basis", "declared".to_owned()),
        ];
        assert_eq!(sums.get(&("calls", calls)), Some(&1), "{sums:?}");
        let start = vec![("mode", "shadow".to_owned()), ("kind", "start".to_owned())];
        assert_eq!(sums.get(&("events", start)), Some(&3), "{sums:?}");

        run_loop(&mut rt, &root_task(None)).await;
        assert_eq!(emitted.take(), BTreeMap::new());

        let (_, state) = run_op(&mut rt, &agent(OPTED_KIND)).await;
        let counters = serde_json::to_value(state.reversibility).unwrap();
        assert_eq!(emitted.take(), series(&counters), "{counters}");
        run_op(&mut rt, &agent(PLAIN_KIND)).await;
        assert_eq!(emitted.take(), BTreeMap::new());
    }

    /// Issue #3009. A second message reaches a busy agent while its first
    /// op waits on an approval. So the signal waits in history while the
    /// first op ends. Each later decision cycle replays the earlier ops,
    /// and a strict replay runs the whole history again. The series still
    /// sum to the state counters: no emit is lost and none counts twice.
    #[tokio::test(flavor = "multi_thread")]
    async fn a_replay_emits_no_second_metric() {
        let (_dir, db) = fresh_db();
        let emitted = Arc::new(Emitted::default());
        let mut rt = counted_runtime(&db, &emitted);
        let agent = agent(OPTED_KIND);
        sqlite::send(&mut rt, &agent, &AgentOp::message(ROOT_INPUT), None).unwrap();
        let signal = match sqlite::drive(&mut rt, &agent).await.unwrap() {
            Some(RunState::WaitingSignal(signal)) if signal.starts_with("tool_approval:") => signal,
            other => panic!("the op waits on its approval, got {other:?}"),
        };
        // The second op reads the results of the first in its transcript,
        // so the model answers it at once.
        sqlite::send(&mut rt, &agent, &AgentOp::message(ROOT_INPUT), None).unwrap();
        let exec = sqlite::current_run(&rt, &agent).unwrap().unwrap();
        sqlite::decide(&mut rt, exec, &signal, &Approval::Approve).unwrap();
        sqlite::drive(&mut rt, &agent).await.unwrap();
        let state = sqlite::state(&rt, &agent).await.unwrap().unwrap();
        let counters = serde_json::to_value(&state.reversibility).unwrap();
        assert_eq!(counters["shadow_starts"], json!(4), "{counters}");
        assert_eq!(emitted.take(), series(&counters), "{counters}");

        let exec = sqlite::current_run(&rt, &agent).unwrap().unwrap();
        sqlite::delete(&mut rt, &agent, None).unwrap();
        sqlite::drive(&mut rt, &agent).await.unwrap();
        let events = rt.load_history(exec).unwrap();
        // The replayer sends to the counting recorder, so a replay that
        // emitted again would show here.
        let report = WorkflowReplayer::new()
            .register(vec![agent_info()])
            .with_workflow_id(agent.as_str())
            .with_state(shadow_harness())
            .with_execution_id(exec)
            .with_metrics(emitted.clone())
            .replay_from_events(events)
            .await;
        assert_replayed(&report);
        assert_eq!(emitted.take(), BTreeMap::new());
    }
}

/// The table layer of issue #2999: record row 1 and R21 of
/// `docs/design/DESIGN-2972-1-shadow.md`.
///
/// One turn calls an app tool of each scope. Each tool declares `Clean`, so
/// the clamp raises each class to `Irreversible`. The app policy asks
/// before a write, and allows `email` by name. The model helpers live in
/// `common`, which the `sqlite` feature builds.
#[cfg(feature = "sqlite")]
mod table_layer {
    use std::sync::Arc;

    use autumn_harvest_agent::reversibility::{Basis, Reversibility};
    use autumn_harvest_agent::{
        AgentHarness, ChatMessage, ChatRole, ModelTurn, ModelTurnRequest, Rule, TokenUsage,
        ToolDecision, ToolEffect, ToolRules,
    };
    use serde_json::json;

    use super::app_tool;
    use crate::common::{TryFnModel, calls};

    /// The app tools of the turn, one of each scope.
    const TOOLS: [(&str, ToolEffect); 4] = [
        ("lookup", ToolEffect::ReadOnly),
        ("note", ToolEffect::Internal),
        ("save", ToolEffect::Write),
        ("email", ToolEffect::External),
    ];

    /// A harness whose model calls each tool of [`TOOLS`] in one turn.
    pub fn harness(model: Arc<TryFnModel>) -> AgentHarness {
        let rules = ToolRules::ask_before_acting().tool("email", Rule::Allow);
        TOOLS.into_iter().fold(
            AgentHarness::new(model).policy(Arc::new(rules)),
            |harness, (name, scope)| harness.tool(app_tool(name, scope, Reversibility::Clean)),
        )
    }

    /// The reply that calls each tool of [`TOOLS`].
    pub fn every_call() -> crate::common::Reply {
        let list: Vec<(String, &str, serde_json::Value)> = TOOLS
            .iter()
            .enumerate()
            .map(|(at, (name, _))| (format!("c{at}"), *name, json!({})))
            .collect();
        let list: Vec<(&str, &str, serde_json::Value)> = list
            .iter()
            .map(|(id, name, args)| (id.as_str(), *name, args.clone()))
            .collect();
        calls(&list, 1)
    }

    /// A model-turn request, with the reversibility input of `mode`.
    fn request(mode: Option<&str>) -> ModelTurnRequest {
        let mut value = json!({
            "run_id": "run-1",
            "steps_used": 0,
            "max_steps": 4,
            "usage": TokenUsage::default(),
            "messages": [ChatMessage::text(ChatRole::User, "go")],
            "read_only": false,
        });
        if let Some(mode) = mode {
            value["rev"] = json!({
                "mode": mode,
                "vocab": 1,
                "attended": false,
                "waivers": [],
                "speculative": false,
            });
        }
        serde_json::from_value(value).unwrap()
    }

    async fn turn(mode: Option<&str>) -> ModelTurn {
        let model = TryFnModel::new(|_| every_call());
        harness(model).model_turn(request(mode)).await.unwrap()
    }

    fn asks_for_the_table(decision: &ToolDecision) -> bool {
        matches!(decision, ToolDecision::RequireApproval { reason } if reason.starts_with("the reversibility table"))
    }

    /// The app decisions of the turn: reads run, the write asks and the
    /// email runs by name.
    fn app_decisions() -> Vec<ToolDecision> {
        vec![
            ToolDecision::Allow,
            ToolDecision::Allow,
            ToolDecision::RequireApproval {
                reason: "save needs approval before it runs".to_owned(),
            },
            ToolDecision::Allow,
        ]
    }

    /// A request with no opt-in records no class, and keeps the app
    /// decisions.
    #[tokio::test]
    async fn a_turn_with_no_opt_in_records_no_class() {
        let turn = turn(None).await;
        assert_eq!(turn.classes, []);
        assert_eq!(turn.waived, [0_u32; 0]);
        assert_eq!(turn.decisions, app_decisions());
        let value = serde_json::to_value(&turn).unwrap();
        assert!(value.get("classes").is_none(), "{value}");
    }

    /// Under `Shadow` the activity records the clamped class of each call
    /// beside the declaration, and keeps each app decision.
    #[tokio::test]
    async fn a_shadow_turn_records_each_class_and_keeps_each_decision() {
        let turn = turn(Some("shadow")).await;
        assert_eq!(turn.decisions, app_decisions());
        assert_eq!(turn.classes.len(), TOOLS.len());
        for (class, (name, scope)) in turn.classes.iter().zip(TOOLS) {
            assert_eq!(class.scope, scope, "{name}");
            assert_eq!(class.class, Reversibility::Irreversible, "{name}");
            assert_eq!(class.declared, Some(Reversibility::Clean), "{name}");
            assert_eq!(class.basis, Basis::Declared, "{name}");
        }
        // A request mode that this binary does not know acts as `Enforce`,
        // the strictest mode that it implements (issue #3031).
        assert_eq!(
            turn_decisions(Some("future_mode")).await,
            turn_decisions(Some("enforce")).await
        );
        assert_ne!(turn_decisions(Some("future_mode")).await, app_decisions());
    }

    async fn turn_decisions(mode: Option<&str>) -> Vec<ToolDecision> {
        turn(mode).await.decisions
    }

    /// Under `Enforce` the table is its own `Strictest` layer. The app
    /// `by_name` Allow of `email` does not lower its table Ask. The write
    /// keeps the app Ask, because a tie keeps the app decision.
    #[tokio::test]
    async fn an_enforce_turn_layers_the_table_over_an_app_by_name_allow() {
        let turn = turn(Some("enforce")).await;
        let [lookup, note, save, email] = turn.decisions.as_slice() else {
            panic!("four decisions: {:?}", turn.decisions);
        };
        assert!(asks_for_the_table(lookup), "{lookup:?}");
        assert!(asks_for_the_table(note), "{note:?}");
        assert_eq!(save, &app_decisions()[2]);
        assert!(asks_for_the_table(email), "{email:?}");
        assert_eq!(turn.classes.len(), TOOLS.len());
    }

    /// Record row 1, `Shadow` half. The reachable cells record would-be
    /// Asks in the report, and every call runs as today. The write still
    /// waits for its app approval.
    mod shadow_run {
        use autumn_harvest::ExecutionId;
        use autumn_harvest::event::WorkflowEvent;
        use autumn_harvest::testing::{ReplayReport, ReplayStatus, WorkflowReplayer};
        use autumn_harvest_agent::{
            AgentHarness, AgentTask, Approval, ContentPart, RevMode, agent_loop_info,
            agent_tool_call_info, sqlite,
        };
        use autumn_harvest_sqlite::{RunState, SqliteRuntime};
        use serde_json::{Value, json};

        use super::{every_call, harness};
        use crate::common::{TryFnModel, answer, runtime};

        /// The model: the calls of the turn, then an answer.
        fn model() -> std::sync::Arc<TryFnModel> {
            TryFnModel::new(|request| {
                let answered = request
                    .messages
                    .iter()
                    .flat_map(|message| message.content.iter())
                    .any(|part| matches!(part, ContentPart::ToolResult { .. }));
                if answered {
                    answer("done", 1)
                } else {
                    every_call()
                }
            })
        }

        fn shadow_harness() -> AgentHarness {
            harness(model())
                .reversibility_ceiling(RevMode::Shadow)
                .unwrap()
        }

        /// Run the turn under `Shadow`, approve the write, and return the
        /// run, its report and its history.
        async fn run(rt: &mut SqliteRuntime) -> (ExecutionId, Value, Vec<WorkflowEvent>) {
            let mut task = AgentTask::new("go");
            task.reversibility = Some(RevMode::Shadow);
            let exec = sqlite::start(rt, &task).unwrap();
            let RunState::WaitingSignal(signal) = rt.run_until_blocked(exec).await.unwrap() else {
                panic!("the write waits on its app approval");
            };
            sqlite::decide(rt, exec, &signal, &Approval::Approve).unwrap();
            let RunState::Completed(output) = rt.run_until_blocked(exec).await.unwrap() else {
                panic!("the run completes");
            };
            (exec, output, rt.load_history(exec).unwrap())
        }

        async fn replay(exec: ExecutionId, events: Vec<WorkflowEvent>) -> ReplayReport {
            WorkflowReplayer::new()
                .register(vec![agent_loop_info()])
                .with_state(shadow_harness())
                .with_execution_id(exec)
                .replay_from_events(events)
                .await
        }

        /// Each call is P, because the clamp raises its class. The first
        /// call commits unit 1. Each later call asks under the pivot rule,
        /// and its assumed or real approval opens the next unit (issue
        /// #3002). The table or the app already asks for each of them, so
        /// none counts in `pivot_asks`.
        ///
        /// Phase 3 acts only under `Enforce` (issue #3052). A `Shadow` run
        /// reads its classes under the clamp, so the R19 rule of the lift
        /// counts no violation here. `enforce_run` keeps that case.
        #[tokio::test(flavor = "multi_thread")]
        async fn reachable_cells_record_would_be_decisions() {
            let dir = tempfile::tempdir().unwrap();
            let mut rt = runtime(&dir.path().join("agent.db"), shadow_harness());
            let (exec, output, events) = run(&mut rt).await;
            assert_eq!(
                output["reversibility"],
                json!({
                    "calls": {"declared": {
                        "read_only_clean": 1,
                        "internal_clean": 1,
                        "write_clean": 1,
                        "external_clean": 1,
                    }},
                    "would_ask": {
                        "internal_irreversible": 2,
                        "external_irreversible": 1,
                    },
                    "shadow_starts": 1,
                    "units": 4,
                }),
                "{output}"
            );
            let report = replay(exec, events).await;
            assert!(
                matches!(report.status, ReplayStatus::ReplaySucceeded),
                "{report}"
            );
        }

        /// Issue #3000. Each tool call of a `Shadow` run carries the bound
        /// that its turn recorded, and its outcome records the live class.
        /// The replay matches each recorded input.
        #[tokio::test(flavor = "multi_thread")]
        async fn each_tool_call_carries_its_bound_and_records_its_live_class() {
            let dir = tempfile::tempdir().unwrap();
            let mut rt = runtime(&dir.path().join("agent.db"), shadow_harness());
            let (exec, _, events) = run(&mut rt).await;
            let name = agent_tool_call_info().name;
            let mut ids = std::collections::HashMap::new();
            let mut outputs = Vec::new();
            for event in &events {
                match event {
                    WorkflowEvent::ActivityScheduled {
                        activity_id,
                        name: scheduled,
                        input,
                        ..
                    } if *scheduled == name => {
                        ids.insert(*activity_id, input.clone());
                    }
                    WorkflowEvent::ActivityCompleted {
                        activity_id,
                        output,
                    } => {
                        if let Some(input) = ids.get(activity_id) {
                            outputs.push((input.clone(), output.clone()));
                        }
                    }
                    _ => {}
                }
            }
            assert_eq!(outputs.len(), 4, "each of the four calls runs");
            for (input, output) in &outputs {
                let tool = input["call"]["name"].as_str().unwrap();
                let scope = TOOLS_SCOPES
                    .iter()
                    .find(|(name, _)| *name == tool)
                    .map(|(_, scope)| *scope)
                    .unwrap();
                assert_eq!(
                    input["rev"],
                    json!({
                        "bound": "irreversible",
                        "scope": scope,
                        "retriable": false,
                        "speculative": false,
                        "mode": "shadow",
                        "vocab": 1,
                    }),
                    "{tool}"
                );
                assert_eq!(
                    output["class"],
                    json!({
                        "scope": scope,
                        "class": "irreversible",
                        "basis": {"kind": "declared"},
                        "retriable": false,
                        "confined": false,
                        "declared": "clean",
                    }),
                    "{tool}"
                );
            }
            let report = replay(exec, events).await;
            assert!(
                matches!(report.status, ReplayStatus::ReplaySucceeded),
                "{report}"
            );
        }

        /// The wire name of the scope of each tool of the turn.
        const TOOLS_SCOPES: [(&str, &str); 4] = [
            ("lookup", "read_only"),
            ("note", "internal"),
            ("save", "write"),
            ("email", "external"),
        ];

        /// Hub M7. A recorded class that this binary does not know fails
        /// the workflow task. It never reads as a known class.
        #[tokio::test(flavor = "multi_thread")]
        async fn a_recorded_unknown_class_does_not_replay() {
            let dir = tempfile::tempdir().unwrap();
            let mut rt = runtime(&dir.path().join("agent.db"), shadow_harness());
            let (exec, _, mut events) = run(&mut rt).await;
            let mut changed = 0;
            for event in &mut events {
                if let WorkflowEvent::ActivityCompleted { output, .. } = event
                    && let Some(classes) = output.get_mut("classes")
                {
                    classes[0]["class"] = json!("future_class");
                    changed += 1;
                }
            }
            assert_eq!(changed, 1, "one turn recorded classes");
            let report = replay(exec, events).await;
            let text = report.to_string();
            assert!(
                !matches!(report.status, ReplayStatus::ReplaySucceeded),
                "{text}"
            );
            assert!(text.contains("HandlerPanic"), "{text}");
            assert!(text.contains("does not know"), "{text}");
        }
    }

    /// Record row 1, `Enforce` half (issue #3030). The turn of
    /// [`shadow_run`] parks each call that `Shadow` counted as a would-be
    /// Ask.
    mod enforce_run {
        use std::sync::Arc;

        use autumn_harvest::event::WorkflowEvent;
        use autumn_harvest::testing::{ReplayStatus, WorkflowReplayer};
        use autumn_harvest_agent::reversibility::Reversibility;
        use autumn_harvest_agent::{
            AgentHarness, AgentTask, Approval, ContentPart, RevMode, Rule, ToolRules,
            agent_loop_info, agent_tool_call_info, sqlite,
        };
        use autumn_harvest_sqlite::RunState;
        use serde_json::{Value, json};

        use super::{TOOLS, app_tool, every_call};
        use crate::common::{TryFnModel, answer, runtime};
        use crate::pending_gate::{Wait, drive};

        /// The model: the calls of the turn, then an answer.
        fn model() -> std::sync::Arc<TryFnModel> {
            TryFnModel::new(|request| {
                let answered = request
                    .messages
                    .iter()
                    .flat_map(|message| message.content.iter())
                    .any(|part| matches!(part, ContentPart::ToolResult { .. }));
                if answered {
                    answer("done", 1)
                } else {
                    every_call()
                }
            })
        }

        /// The rules of [`super::harness`]: ask before acting, and allow
        /// `email` by name.
        fn rules() -> ToolRules {
            ToolRules::ask_before_acting().tool("email", Rule::Allow)
        }

        /// The tools of the turn under `rules`, with an `Enforce` ceiling.
        fn enforce_harness(rules: ToolRules) -> AgentHarness {
            TOOLS
                .into_iter()
                .fold(
                    AgentHarness::new(model()).policy(Arc::new(rules)),
                    |harness, (name, scope)| {
                        harness.tool(app_tool(name, scope, Reversibility::Clean))
                    },
                )
                .reversibility_ceiling(RevMode::Enforce)
                .expect("phase 2 allows an Enforce ceiling")
        }

        /// The parked calls of a run whose policy is `rules`, after the
        /// approval of each, with the report and a strict replay.
        async fn run(rules: ToolRules) -> (Vec<Wait>, Value, usize) {
            let dir = tempfile::tempdir().unwrap();
            let mut rt = runtime(&dir.path().join("agent.db"), enforce_harness(rules.clone()));
            let mut task = AgentTask::new("go");
            task.reversibility = Some(RevMode::Enforce);
            let exec = sqlite::start(&mut rt, &task).unwrap();
            let (end, waits) = drive(&mut rt, exec, |_, _, _| Approval::Approve).await;
            let RunState::Completed(output) = end else {
                panic!("the run completes: {end:?}");
            };
            let events = rt.load_history(exec).unwrap();
            let ran = events
                .iter()
                .filter(|event| {
                    matches!(
                        event,
                        WorkflowEvent::ActivityScheduled { name, .. }
                            if *name == agent_tool_call_info().name
                    )
                })
                .count();
            let report = WorkflowReplayer::new()
                .register(vec![agent_loop_info()])
                .with_state(enforce_harness(rules))
                .with_execution_id(exec)
                .replay_from_events(events)
                .await;
            assert!(
                matches!(report.status, ReplayStatus::ReplaySucceeded),
                "{report}"
            );
            (waits, output, ran)
        }

        /// The table asks before the gated cell of an app call.
        fn table(cell: &str) -> String {
            format!("the reversibility table asks before {cell}")
        }

        /// The boundary text of the pivot rule when an approval ends `unit`
        /// after one step.
        fn boundary(unit: u32) -> String {
            format!(
                "point of no return: approving ends unit {unit}, and its 1 earlier step can no longer be undone; "
            )
        }

        /// The boundary text when an approval ends `unit` after one step
        /// that broke its bound.
        fn broken(unit: u32) -> String {
            format!(
                "point of no return: unit {unit} broke its bound, so approving ends it, and its 1 earlier step can no longer be undone; "
            )
        }

        /// The table is its own `Strictest` layer under `Enforce`. Each
        /// call of the turn asks, so each parks with a notice:
        ///
        /// - the table asks for `lookup`, `note` and `email`. An app read is
        ///   no trusted source, so `lookup` gates as an `Internal` call;
        /// - the app Ask of `save` keeps its reason, as a tie keeps the app
        ///   decision;
        /// - the app `by_name` Allow of `email` does not lower the table Ask.
        ///
        /// Each app call is P. So the first approved call commits unit 1,
        /// and each later approval also ends its unit. Each call runs once,
        /// the report counts what `Shadow` counts, and the run replays
        /// strictly. A shared call that declares `Clean` and runs with no
        /// token breaks its bound (R19, issue #3052). The read `lookup`
        /// claims no undo, so only units 2 and 3 read as broken.
        #[tokio::test(flavor = "multi_thread")]
        async fn each_reachable_cell_parks_under_enforce() {
            let (waits, output, ran) = run(rules()).await;
            let internal = table("an internal call of class irreversible");
            let expected = [
                ("c0", internal.clone()),
                ("c1", format!("{}{internal}", boundary(1))),
                (
                    "c2",
                    format!("{}save needs approval before it runs", broken(2)),
                ),
                (
                    "c3",
                    format!(
                        "{}{}",
                        broken(3),
                        table("an external call of class irreversible")
                    ),
                ),
            ];
            let expected: Vec<Wait> = expected
                .into_iter()
                .map(|(id, reason)| (id.to_owned(), reason))
                .collect();
            assert_eq!(waits, expected);
            assert_eq!(ran, 4, "each approved call runs once");
            assert_eq!(
                output["reversibility"],
                json!({
                    "calls": {"declared": {
                        "read_only_clean": 1,
                        "internal_clean": 1,
                        "write_clean": 1,
                        "external_clean": 1,
                    }},
                    "would_ask": {
                        "internal_irreversible": 2,
                        "external_irreversible": 1,
                    },
                    "enforce_starts": 1,
                    "units": 4,
                    "violations": 3,
                }),
                "{output}"
            );
        }

        /// An app Deny is the strictest layer. The table Ask of the same
        /// call does not lower it, so the call neither parks nor runs.
        #[tokio::test(flavor = "multi_thread")]
        async fn an_app_deny_stays_a_deny_under_enforce() {
            let (waits, output, ran) =
                run(rules().tool("note", Rule::Deny("notes are off".to_owned()))).await;
            let ids: Vec<&str> = waits.iter().map(|(id, _)| id.as_str()).collect();
            assert_eq!(ids, ["c0", "c2", "c3"], "the denied call parks nothing");
            assert_eq!(ran, 3, "the denied call does not run");
            let results = &output["messages"][2]["content"];
            let note = results[1]["tool_result"]["content"].as_str().unwrap();
            assert!(note.contains("notes are off"), "{note}");
        }
    }
}

/// The activity re-check of the live class of a call (issue #3000).
///
/// Hub section 1.3 holds the bound table. Under `Shadow` a call above its
/// bound runs, and its outcome records the live class. Under `Enforce` the
/// activity refuses it before `execute`. A request with no `rev` records
/// the same bytes as before.
mod tool_call_recheck {
    use std::sync::Arc;
    use std::sync::atomic::{AtomicUsize, Ordering};

    use autumn_harvest_agent::model::{AgentModel, BoxFuture, ChatRequest, ChatResponse};
    use autumn_harvest_agent::reversibility::{Basis, CallClass, OutcomeKind, Reversibility};
    use autumn_harvest_agent::{
        AgentError, AgentHarness, ErrorKind, FnTool, ToolCallRequest, ToolEffect, ToolOutcome,
    };
    use serde_json::{Value, json};

    /// A model that a tool-call activity never calls.
    #[derive(Debug)]
    struct NoModel;

    impl AgentModel for NoModel {
        fn chat<'a>(
            &'a self,
            _request: &'a ChatRequest,
        ) -> BoxFuture<'a, Result<ChatResponse, AgentError>> {
            let err = AgentError::new(ErrorKind::Config, "a tool call asks no model");
            Box::pin(std::future::ready(Err(err)))
        }
    }

    /// The tool of each case: an app email tool that declares
    /// `Irreversible`. Its live class is `(External, Irreversible,
    /// Declared)`. It declares no class that the clamp raises, so it logs
    /// no lint finding beside the log test of the startup lint.
    const EMAIL: &str = "email";

    /// A harness with the email tool, and the count of its runs.
    fn harness() -> (AgentHarness, Arc<AtomicUsize>) {
        let runs = Arc::new(AtomicUsize::new(0));
        let counted = Arc::clone(&runs);
        let tool = FnTool::new(
            EMAIL,
            "Send an email.",
            json!({"type": "object"}),
            move |_| {
                let counted = Arc::clone(&counted);
                async move {
                    counted.fetch_add(1, Ordering::SeqCst);
                    Ok(json!("sent"))
                }
            },
        )
        .effect(ToolEffect::External)
        .reversibility(Reversibility::Irreversible)
        .shared();
        (AgentHarness::new(Arc::new(NoModel)).tool(tool), runs)
    }

    /// A tool-call request for `name`, with the reversibility input `rev`.
    fn request(name: &str, rev: Option<Value>) -> ToolCallRequest {
        let mut value = json!({
            "run_id": "run-1",
            "step": 0,
            "call": {"id": "c1", "name": name, "arguments": {}},
        });
        if let Some(rev) = rev {
            value["rev"] = rev;
        }
        serde_json::from_value(value).unwrap()
    }

    /// The reversibility input of a call with `bound` at `scope`.
    fn rev(mode: &str, scope: &str, bound: &str) -> Value {
        json!({
            "bound": bound,
            "scope": scope,
            "retriable": false,
            "speculative": false,
            "mode": mode,
            "vocab": 1,
        })
    }

    /// The live class of the email tool.
    const fn live_class() -> CallClass {
        CallClass::new(
            ToolEffect::External,
            Reversibility::Irreversible,
            Basis::Declared,
        )
    }

    async fn call(rev: Option<Value>) -> (ToolOutcome, usize) {
        let (harness, runs) = harness();
        let outcome = harness.tool_call(request(EMAIL, rev)).await.unwrap();
        (outcome, runs.load(Ordering::SeqCst))
    }

    /// The failing test of the ticket. Under `Shadow` a live class above
    /// the bound runs, and the outcome records the live class.
    #[tokio::test]
    async fn a_shadow_call_above_its_bound_runs_and_records_the_live_class() {
        let (outcome, runs) = call(Some(rev("shadow", "read_only", "clean"))).await;
        assert_eq!(runs, 1, "the call runs");
        assert!(!outcome.is_error, "{outcome:?}");
        assert_eq!(outcome.class, Some(live_class()));
        assert_eq!(outcome.residue, []);
        assert_eq!(outcome.irreversible, []);
        // Phase 2 sets the kind of an opted-in call (issue #3017).
        assert_eq!(outcome.kind, Some(OutcomeKind::Effect));
        assert_eq!(outcome.unknown, None);
    }

    /// A request mode that this binary does not know acts as `Enforce`,
    /// the strictest mode that it implements (issue #3031). So a live
    /// class above the bound is refused before it runs.
    #[tokio::test]
    async fn an_unknown_request_mode_acts_as_enforce() {
        let (outcome, runs) = call(Some(rev("future_mode", "read_only", "clean"))).await;
        assert_eq!(runs, 0, "the tool never runs");
        assert!(outcome.is_error, "{outcome:?}");
        assert_eq!(outcome.class, Some(live_class()));
        let (outcome, runs) = call(Some(rev("future_mode", "external", "irreversible"))).await;
        assert_eq!(runs, 1, "a call at its bound runs");
        assert!(!outcome.is_error, "{outcome:?}");
    }

    /// Under `Enforce` the activity refuses a live class above the bound
    /// before `execute`. The refusal records the live class, so the
    /// workflow can count it as a violation (#2995).
    #[tokio::test]
    async fn an_enforce_call_above_its_bound_is_refused_before_it_runs() {
        for (scope, bound) in [("read_only", "irreversible"), ("external", "clean")] {
            let (outcome, runs) = call(Some(rev("enforce", scope, bound))).await;
            assert_eq!(runs, 0, "{scope} {bound}: the tool never runs");
            assert!(outcome.is_error, "{outcome:?}");
            assert!(
                outcome.content.contains("call the tool again"),
                "{outcome:?}"
            );
            assert_eq!(outcome.class, Some(live_class()));
        }
    }

    /// Under `Enforce` a live class at its bound runs.
    #[tokio::test]
    async fn an_enforce_call_at_its_bound_runs() {
        let (outcome, runs) = call(Some(rev("enforce", "external", "irreversible"))).await;
        assert_eq!(runs, 1);
        assert!(!outcome.is_error, "{outcome:?}");
        assert_eq!(outcome.class, Some(live_class()));
    }

    /// A bound that the activity cannot read. `Enforce` refuses before
    /// `execute`. `Shadow` skips the re-check and runs as today. Both record
    /// the live class.
    #[tokio::test]
    async fn an_unreadable_bound_refuses_under_enforce_and_runs_under_shadow() {
        let (outcome, runs) = call(Some(rev("enforce", "external", "future_class"))).await;
        assert_eq!(runs, 0);
        assert!(outcome.is_error, "{outcome:?}");
        assert!(
            outcome.content.contains("call the tool again"),
            "{outcome:?}"
        );
        assert_eq!(outcome.class, Some(live_class()));
        let (outcome, runs) = call(Some(rev("shadow", "read_only", "future_class"))).await;
        assert_eq!(runs, 1);
        assert!(!outcome.is_error, "{outcome:?}");
        assert_eq!(outcome.class, Some(live_class()));
    }

    /// A refusal after the tool resolves records the live class. An unknown
    /// tool never resolves, so its outcome records none.
    #[tokio::test]
    async fn a_refusal_records_the_class_and_an_unknown_tool_records_none() {
        let (harness, runs) = harness();
        let mut read_only = request(EMAIL, Some(rev("shadow", "external", "irreversible")));
        read_only.read_only = true;
        let outcome = harness.tool_call(read_only).await.unwrap();
        assert!(outcome.is_error, "{outcome:?}");
        assert_eq!(outcome.class, Some(live_class()));
        let unknown = request("missing", Some(rev("shadow", "external", "irreversible")));
        let outcome = harness.tool_call(unknown).await.unwrap();
        assert!(outcome.is_error, "{outcome:?}");
        assert_eq!(outcome.class, None);
        assert_eq!(runs.load(Ordering::SeqCst), 0);
    }

    /// The activity half of the record row on refusals (issue #3017).
    /// `ErrorKind::Refused` from a compiled-in `Write` tool gives `NoEffect`.
    /// `ErrorKind::Tool` gives `Unknown` with the cause `tool_error`.
    #[tokio::test]
    async fn a_compiled_in_refusal_has_no_effect_and_a_tool_error_is_unknown() {
        for (error, kind) in [
            (AgentError::refused("no such inbox"), OutcomeKind::NoEffect),
            (
                AgentError::new(ErrorKind::Tool, "the relay hung up"),
                OutcomeKind::Unknown,
            ),
        ] {
            let tool = FnTool::new(EMAIL, "Send an email.", json!({"type": "object"}), {
                let error = error.clone();
                move |_| {
                    let error = error.clone();
                    async move { Err::<Value, _>(error) }
                }
            })
            .effect(ToolEffect::Write)
            .shared();
            let harness = AgentHarness::new(Arc::new(NoModel)).tool(tool);
            let rev = rev("shadow", "external", "irreversible");
            let outcome = harness.tool_call(request(EMAIL, Some(rev))).await.unwrap();
            assert!(outcome.is_error, "{outcome:?}");
            assert_eq!(outcome.kind, Some(kind), "{error}");
            let unknown = serde_json::to_value(outcome.unknown).unwrap();
            if kind == OutcomeKind::Unknown {
                assert_eq!(
                    unknown,
                    json!({"cause": "tool_error", "reconcilable": false, "attempt": 1})
                );
            } else {
                assert_eq!(unknown, Value::Null);
            }
            // A request with no `rev` records no kind.
            let bare = harness.tool_call(request(EMAIL, None)).await.unwrap();
            assert_eq!((bare.kind, bare.unknown), (None, None));
        }
    }

    /// A request with no `rev` records the same bytes: the request and the
    /// outcome hold no reversibility key.
    #[tokio::test]
    async fn a_request_with_no_rev_records_the_same_bytes() {
        let request = request(EMAIL, None);
        let value = serde_json::to_value(&request).unwrap();
        assert!(value.get("rev").is_none(), "{value}");
        let (outcome, runs) = call(None).await;
        assert_eq!(runs, 1);
        assert_eq!(
            serde_json::to_value(&outcome).unwrap(),
            json!({"content": "\"sent\"", "is_error": false})
        );
    }
}

/// The in-activity timeout of a tool call: P1 of the phase 2 record (issue
/// #3018).
///
/// A timed-out call ends as an outcome, not as an activity error, so the
/// workflow never runs it again. The fault path sets the kind in every
/// mode. A `Write` tool that is not confined is `Unknown{Timeout}`, and the
/// model reads `outcome_unknown`. A confined sandbox is `NoEffect`, and its
/// head does not move.
mod tool_timeout {
    use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
    use std::sync::{Arc, Mutex, PoisonError};
    use std::time::Duration;

    use autumn_harvest_agent::model::{AgentModel, BoxFuture, ChatRequest, ChatResponse};
    use autumn_harvest_agent::reversibility::{OUTCOME_UNKNOWN, OutcomeKind};
    use autumn_harvest_agent::{
        AgentError, AgentHarness, ErrorKind, Tool, ToolCallRequest, ToolContext, ToolEffect,
        ToolOutcome,
    };
    use serde_json::{Value, json};
    use tokio_util::sync::CancellationToken;

    /// A model that a tool-call activity never calls.
    #[derive(Debug)]
    pub struct NoModel;

    impl AgentModel for NoModel {
        fn chat<'a>(
            &'a self,
            _request: &'a ChatRequest,
        ) -> BoxFuture<'a, Result<ChatResponse, AgentError>> {
            let err = AgentError::new(ErrorKind::Config, "a tool call asks no model");
            Box::pin(std::future::ready(Err(err)))
        }
    }

    /// The name of the sleeping tool.
    pub const SEND: &str = "send_x";

    /// An app `Write` tool that is not idempotent and sleeps for a minute.
    /// It keeps a clone of its cancellation, and stops when it fires.
    #[derive(Debug, Default)]
    pub struct Sleeper {
        pub runs: AtomicUsize,
        pub token: Mutex<Option<CancellationToken>>,
        /// The time that each call had left, from its deadline.
        pub left: Mutex<Vec<Option<Duration>>>,
        /// The tool saw its cancellation before the harness dropped it.
        pub stopped: AtomicBool,
    }

    impl Tool for Sleeper {
        fn name(&self) -> &'static str {
            SEND
        }

        fn description(&self) -> &'static str {
            "Send a message."
        }

        fn input_schema(&self) -> Value {
            json!({"type": "object"})
        }

        fn execute<'a>(
            &'a self,
            _input: Value,
            ctx: &'a ToolContext,
        ) -> BoxFuture<'a, Result<Value, AgentError>> {
            Box::pin(async move {
                self.runs.fetch_add(1, Ordering::SeqCst);
                *self.token.lock().unwrap_or_else(PoisonError::into_inner) =
                    Some(ctx.cancel.clone());
                self.left
                    .lock()
                    .unwrap_or_else(PoisonError::into_inner)
                    .push(ctx.time_left());
                tokio::select! {
                    () = ctx.cancel.cancelled() => {
                        self.stopped.store(true, Ordering::SeqCst);
                        Err(AgentError::new(ErrorKind::Tool, "the send stopped"))
                    }
                    () = tokio::time::sleep(Duration::from_mins(1)) => Ok(json!("sent")),
                }
            })
        }

        fn effect(&self) -> ToolEffect {
            ToolEffect::Write
        }
    }

    /// A tool-call request for `name`, opted in under `Shadow` when `rev`
    /// holds.
    pub fn request(name: &str, rev: bool) -> ToolCallRequest {
        let mut value = json!({
            "run_id": "run-1",
            "step": 0,
            "call": {"id": "c1", "name": name, "arguments": {"runtime": "sh", "code": "sleep 600"}},
        });
        if rev {
            value["rev"] = json!({
                "bound": "irreversible",
                "scope": "external",
                "retriable": false,
                "speculative": false,
                "mode": "shadow",
                "vocab": 1,
            });
        }
        serde_json::from_value(value).unwrap()
    }

    /// The content of `outcome` as JSON.
    pub fn content(outcome: &ToolOutcome) -> Value {
        serde_json::from_str(&outcome.content).unwrap()
    }

    /// The failing test of the ticket, first half. A sleeping `Write` tool
    /// gives `Unknown{Timeout}` with and without an opt-in. A clone of
    /// `ctx.cancel` fires inside the grace, so the tool stops before the
    /// harness drops it. The tool runs once.
    #[tokio::test]
    async fn a_sleeping_write_tool_ends_unknown_and_its_cancel_fires() {
        for rev in [true, false] {
            let tool = Arc::new(Sleeper::default());
            let harness = AgentHarness::new(Arc::new(NoModel))
                .tool(Arc::clone(&tool) as Arc<dyn Tool>)
                .tool_timeout(Duration::from_millis(50));
            let outcome = harness
                .tool_call(request(SEND, rev))
                .await
                .expect("a timeout is an outcome, not an activity error");
            assert!(outcome.is_error, "{outcome:?}");
            assert_eq!(outcome.kind, Some(OutcomeKind::Unknown), "rev {rev}");
            assert_eq!(
                serde_json::to_value(outcome.unknown).unwrap(),
                json!({"cause": "timeout", "reconcilable": false, "attempt": 1}),
                "rev {rev}"
            );
            let text = content(&outcome);
            assert_eq!(text["error"], OUTCOME_UNKNOWN, "{outcome:?}");
            assert_eq!(
                text["detail"],
                "send_x may have taken effect. Do not call it again for this."
            );
            let token = tool.token.lock().unwrap().clone().expect("the tool ran");
            assert!(token.is_cancelled(), "rev {rev}: the cancel fires");
            assert!(
                tool.stopped.load(Ordering::SeqCst),
                "rev {rev}: the cancel fires inside the grace"
            );
            assert_eq!(tool.runs.load(Ordering::SeqCst), 1, "rev {rev}");
            assert_eq!(
                outcome.class.is_some(),
                rev,
                "only an opt-in records a class"
            );
        }
    }

    /// The failing test of the ticket, second half. A confined sandbox that
    /// times out gives `NoEffect` with and without an opt-in, and its head
    /// does not move.
    #[cfg(feature = "sandbox")]
    #[tokio::test]
    async fn a_confined_sandbox_timeout_has_no_effect_and_keeps_the_head() {
        use autumn_harvest::sandbox::runtime::BoxFuture as SandboxFuture;
        use autumn_harvest::sandbox::{
            IsolationLevel, NetworkPolicy, SandboxBackend, SandboxError, SandboxJob,
            SandboxOutcome, SandboxPolicy, SandboxRuntime,
        };
        use autumn_harvest_agent::sandbox::SandboxTool;
        use autumn_harvest_agent::{InMemoryWorkspaceBlobs, WorkspaceMount, WorkspaceStore};

        /// A microVM with no network that runs until its token fires.
        #[derive(Debug, Default)]
        struct Waits {
            cancelled: Arc<AtomicBool>,
        }

        impl SandboxBackend for Waits {
            fn isolation(&self) -> IsolationLevel {
                IsolationLevel::MicroVm
            }

            fn supports_network(&self) -> bool {
                false
            }

            fn execute(
                &self,
                _job: SandboxJob,
                cancel: CancellationToken,
            ) -> SandboxFuture<'_, Result<SandboxOutcome, SandboxError>> {
                let cancelled = Arc::clone(&self.cancelled);
                Box::pin(async move {
                    cancel.cancelled().await;
                    cancelled.store(true, Ordering::SeqCst);
                    Err(SandboxError::Cancelled)
                })
            }
        }

        for rev in [true, false] {
            let backend = Arc::new(Waits::default());
            let cancelled = Arc::clone(&backend.cancelled);
            let policy = SandboxPolicy {
                network: NetworkPolicy::Deny,
                ..SandboxPolicy::default()
            };
            let runtime = SandboxRuntime::new(backend, policy).unwrap();
            let tool = SandboxTool::new(Arc::new(runtime));
            let store = WorkspaceStore::new(
                Arc::new(InMemoryWorkspaceBlobs::default()),
                autumn_harvest::payload_codec::PayloadCodecs::default(),
            );
            let harness = AgentHarness::new(Arc::new(NoModel))
                .tool(Arc::new(tool))
                .tool_timeout(Duration::from_millis(50))
                .workspace(store);
            let mut call = request("run_code", rev);
            call.workspace = Some(WorkspaceMount {
                scope: WorkspaceMount::agent_scope("p1"),
                head: None,
                generation: 1,
            });
            let outcome = harness.tool_call(call).await.unwrap();
            assert!(outcome.is_error, "{outcome:?}");
            assert_eq!(outcome.kind, Some(OutcomeKind::NoEffect), "rev {rev}");
            assert_eq!(outcome.unknown, None, "rev {rev}");
            assert_eq!(outcome.workspace, None, "rev {rev}: the head does not move");
            assert_ne!(content(&outcome)["error"], OUTCOME_UNKNOWN, "{outcome:?}");
            assert!(
                cancelled.load(Ordering::SeqCst),
                "rev {rev}: the cancel fires"
            );
        }
    }
}

/// P1 end to end on the SQLite backend (issue #3018). A timed-out `Write`
/// tool runs once. The run goes on, and the model reads `outcome_unknown`.
/// The history replays strictly.
#[cfg(feature = "sqlite")]
mod tool_timeout_run {
    use std::sync::Arc;
    use std::sync::atomic::Ordering;
    use std::time::Duration;

    use autumn_harvest::testing::{ReplayStatus, WorkflowReplayer};
    use autumn_harvest_agent::harness::SAVE_RESERVE;
    use autumn_harvest_agent::model::{BoxFuture, ChatRequest};
    use autumn_harvest_agent::reversibility::OUTCOME_UNKNOWN;
    use autumn_harvest_agent::{
        AgentError, AgentHarness, AgentTask, ContentPart, Rule, Tool, ToolContext, ToolEffect,
        ToolRules, agent_loop_info, sqlite,
    };
    use autumn_harvest_sqlite::RunState;
    use serde_json::{Value, json};

    use super::tool_timeout::{SEND, Sleeper};
    use crate::common::{TryFnModel, answer, calls, report, runtime, tool_results};

    /// The number of tool results in a request.
    fn results(request: &ChatRequest) -> usize {
        request
            .messages
            .iter()
            .flat_map(|message| message.content.iter())
            .filter(|part| matches!(part, ContentPart::ToolResult { .. }))
            .count()
    }

    /// A harness whose model calls `tool` once, then answers.
    fn harness_with(tool: Arc<dyn Tool>) -> AgentHarness {
        let model = TryFnModel::new(|request| match results(request) {
            0 => calls(&[("c1", SEND, json!({}))], 1),
            _ => answer("the send is in doubt", 1),
        });
        AgentHarness::new(model).tool(tool).policy(Arc::new(
            ToolRules::new().effect(ToolEffect::Write, Rule::Allow),
        ))
    }

    fn harness(tool: Arc<Sleeper>) -> AgentHarness {
        harness_with(tool).tool_timeout(Duration::from_millis(50))
    }

    /// A tool that records the time its call has left, and returns at once.
    #[derive(Debug, Default)]
    struct Probe {
        left: std::sync::Mutex<Vec<Option<Duration>>>,
    }

    impl Tool for Probe {
        fn name(&self) -> &'static str {
            SEND
        }

        fn description(&self) -> &'static str {
            "Send a message."
        }

        fn input_schema(&self) -> Value {
            json!({"type": "object"})
        }

        fn execute<'a>(
            &'a self,
            _input: Value,
            ctx: &'a ToolContext,
        ) -> BoxFuture<'a, Result<Value, AgentError>> {
            self.left.lock().unwrap().push(ctx.time_left());
            Box::pin(std::future::ready(Ok(json!("sent"))))
        }

        fn effect(&self) -> ToolEffect {
            ToolEffect::Write
        }
    }

    /// On SQLite the call takes `start_to_close` as its deadline, so the
    /// tool sees the 10-minute bound less the save reserve, below its own
    /// 20-minute budget.
    #[tokio::test(flavor = "multi_thread")]
    async fn a_sqlite_call_ends_before_the_save_reserve_of_start_to_close() {
        let dir = tempfile::tempdir().unwrap();
        let db = dir.path().join("agent.db");
        let tool = Arc::new(Probe::default());
        let harness =
            harness_with(Arc::clone(&tool) as Arc<dyn Tool>).tool_timeout(Duration::from_mins(20));
        let mut rt = runtime(&db, harness);
        let exec = sqlite::start(&mut rt, &AgentTask::new("send it")).unwrap();
        let state = rt.run_until_blocked(exec).await.unwrap();
        assert!(matches!(state, RunState::Completed(_)), "{state:?}");
        let left = tool.left.lock().unwrap().clone();
        assert_eq!(left.len(), 1, "the tool ran once");
        let left = left[0].expect("a deadline on SQLite");
        let cut = Duration::from_mins(10).saturating_sub(SAVE_RESERVE);
        assert!(left <= cut, "{left:?}");
        assert!(
            left > cut.saturating_sub(Duration::from_secs(30)),
            "{left:?}"
        );
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn a_timed_out_write_runs_once_and_the_model_reads_outcome_unknown() {
        let dir = tempfile::tempdir().unwrap();
        let db = dir.path().join("agent.db");
        let tool = Arc::new(Sleeper::default());
        let mut rt = runtime(&db, harness(Arc::clone(&tool)));
        let exec = sqlite::start(&mut rt, &AgentTask::new("send it")).unwrap();
        let state = rt.run_until_blocked(exec).await.unwrap();
        assert!(matches!(state, RunState::Completed(_)), "{state:?}");
        let report = report(state);
        assert_eq!(tool.runs.load(Ordering::SeqCst), 1, "the tool runs once");
        let results = tool_results(&report);
        assert_eq!(results.len(), 1, "{results:?}");
        let content: Value = serde_json::from_str(&results[0]).unwrap();
        assert_eq!(content["error"], OUTCOME_UNKNOWN, "{content}");
        // SQLite hands the call a deadline: `start_to_close` less the save
        // reserve, no later than the tool budget.
        let left = tool.left.lock().unwrap().clone();
        assert_eq!(left.len(), 1, "the tool ran once");
        let left = left[0].expect("a deadline on SQLite");
        assert!(left <= Duration::from_millis(50), "{left:?}");

        let events = rt.load_history(exec).unwrap();
        let replayed = WorkflowReplayer::new()
            .register(vec![agent_loop_info()])
            .with_state(harness(Arc::new(Sleeper::default())))
            .with_execution_id(exec)
            .replay_from_events(events)
            .await;
        assert!(
            matches!(replayed.status, ReplayStatus::ReplaySucceeded),
            "{replayed}"
        );
    }
}

/// The opt-in write ledger of an agent run on `SQLite` (issue #3073).
///
/// The core suites hold the Postgres twin of each store path. These cases
/// drive the real agent loop, so they prove the write-path activities stage
/// one entry per resolved call.
#[cfg(feature = "sqlite")]
mod write_ledger_run {
    use std::sync::Arc;

    use autumn_harvest::ExecutionId;
    use autumn_harvest::ledger_digest::{DigestRole, LedgerRoot};
    use autumn_harvest::testing::{ReplayStatus, WorkflowReplayer};
    use autumn_harvest::write_ledger::{
        LedgerCode, LedgerId, LedgerStep, ROLE_TOOL_ARGS, ROLE_TOOL_RESULT, StoredLedgerKey,
    };
    use autumn_harvest_agent::model::{BoxFuture, ChatRequest};
    use autumn_harvest_agent::reversibility::ledger::write_ledger_config;
    use autumn_harvest_agent::{
        AgentError, AgentHarness, AgentTask, ContentPart, RevMode, Rule, Tool, ToolContext,
        ToolEffect, ToolRules, agent_loop_info, sqlite,
    };
    use autumn_harvest_sqlite::RunState;
    use autumn_harvest_sqlite::write_ledger::{entries_of, load_key};
    use serde_json::{Value, json};

    use crate::common::{TryFnModel, answer, calls, report, runtime, tool_results};

    /// The name of the write tool.
    const SEND: &str = "send_y";

    /// The root of these cases. A deployment holds its root outside the
    /// database.
    const ROOT: [u8; 32] = [0x3c; 32];

    /// A `Write` tool that returns at once.
    #[derive(Debug)]
    struct Send;

    impl Tool for Send {
        fn name(&self) -> &'static str {
            SEND
        }

        fn description(&self) -> &'static str {
            "Send a message."
        }

        fn input_schema(&self) -> Value {
            json!({"type": "object"})
        }

        fn execute<'a>(
            &'a self,
            input: Value,
            _ctx: &'a ToolContext,
        ) -> BoxFuture<'a, Result<Value, AgentError>> {
            Box::pin(std::future::ready(Ok(json!({"sent": input["to"]}))))
        }

        fn effect(&self) -> ToolEffect {
            ToolEffect::Write
        }
    }

    /// The count of tool results in a request.
    fn results(request: &ChatRequest) -> usize {
        request
            .messages
            .iter()
            .flat_map(|message| message.content.iter())
            .filter(|part| matches!(part, ContentPart::ToolResult { .. }))
            .count()
    }

    /// A harness whose model calls the tool twice in one turn, then answers.
    /// Its ceiling allows a `Shadow` opt-in.
    fn harness() -> AgentHarness {
        harness_sending("a", "b")
    }

    /// The harness of [`harness`], with `first` and `second` as the
    /// argument of each call.
    fn harness_sending(first: &'static str, second: &'static str) -> AgentHarness {
        let model = TryFnModel::new(move |request| match results(request) {
            0 => calls(
                &[
                    ("c1", SEND, json!({"to": first})),
                    ("c2", SEND, json!({"to": second})),
                ],
                1,
            ),
            _ => answer("both are sent", 1),
        });
        AgentHarness::new(model)
            .tool(Arc::new(Send))
            .policy(Arc::new(
                ToolRules::new().effect(ToolEffect::Write, Rule::Allow),
            ))
            .reversibility_ceiling(RevMode::Shadow)
            .unwrap()
    }

    /// Run the agent on a new file. Returns the file, the run and the tool
    /// results that the model read.
    /// `mode` is the reversibility opt-in of the task.
    async fn run(
        dir: &tempfile::TempDir,
        opt_in: bool,
        mode: Option<RevMode>,
    ) -> (std::path::PathBuf, ExecutionId, Vec<String>) {
        let db = dir
            .path()
            .join(format!("agent-{opt_in}-{}.db", mode.is_some()));
        let mut rt = runtime(&db, harness());
        if opt_in {
            let root = LedgerRoot::from_bytes(&ROOT).unwrap();
            let config = write_ledger_config(LedgerCode::new("root-1").unwrap(), root).unwrap();
            rt.set_write_ledger(Some(Arc::new(config)));
        }
        let mut task = AgentTask::new("send both");
        task.reversibility = mode;
        let exec = sqlite::start(&mut rt, &task).unwrap();
        let state = rt.run_until_blocked(exec).await.unwrap();
        assert!(matches!(state, RunState::Completed(_)), "{state:?}");
        let results = tool_results(&report(state));
        (db, exec, results)
    }

    fn rows(db: &std::path::Path) -> i64 {
        let conn = rusqlite::Connection::open(db).unwrap();
        conn.query_row("SELECT count(*) FROM harvest_write_ledger", [], |r| {
            r.get(0)
        })
        .unwrap()
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn no_opt_in_writes_no_ledger_row() {
        let dir = tempfile::tempdir().unwrap();
        let (off_db, off, off_results) = run(&dir, false, None).await;
        assert_eq!(rows(&off_db), 0);
        let conn = rusqlite::Connection::open(&off_db).unwrap();
        assert_eq!(load_key(&conn, off).unwrap(), None);
        let keys: i64 = conn
            .query_row("SELECT count(*) FROM harvest_write_ledger_keys", [], |r| {
                r.get(0)
            })
            .unwrap();
        assert_eq!(keys, 0);

        // The switch on changes no result that the model reads.
        let (_, _, on_results) = run(&dir, true, None).await;
        assert_eq!(off_results, on_results);
    }

    /// With reversibility off, history holds no outcome kind and no class.
    /// So each row records the call, the tool and the digests only.
    #[tokio::test(flavor = "multi_thread")]
    async fn each_resolved_call_records_one_row() {
        let dir = tempfile::tempdir().unwrap();
        let (db, exec, results) = run(&dir, true, None).await;
        let conn = rusqlite::Connection::open(&db).unwrap();
        let rows = entries_of(&conn, exec).unwrap();
        assert_eq!(rows.len(), 2, "one row per call: {rows:?}");
        for row in &rows {
            assert_eq!(row.entry.tool.as_ref().map(LedgerId::as_str), Some(SEND));
            assert!(row.entry.outcome.is_none(), "{:?}", row.entry);
            assert!(row.entry.class.is_none(), "{:?}", row.entry);
            assert!(row.entry.input_digest.is_some());
            assert!(row.entry.output_digest.is_some());
        }
        assert_eq!(results.len(), 2, "{results:?}");
    }

    /// Under `Shadow`, each row also records the outcome kind and the class
    /// that history holds.
    #[tokio::test(flavor = "multi_thread")]
    async fn a_shadow_run_records_the_outcome_and_the_class_of_each_call() {
        let dir = tempfile::tempdir().unwrap();
        let (db, exec, results) = run(&dir, true, Some(RevMode::Shadow)).await;
        assert_eq!(results.len(), 2, "{results:?}");
        let conn = rusqlite::Connection::open(&db).unwrap();
        let rows = entries_of(&conn, exec).unwrap();
        assert_eq!(rows.len(), 2, "one row per call: {rows:?}");
        let Some(StoredLedgerKey::Live { sealed, .. }) = load_key(&conn, exec).unwrap() else {
            panic!("a run that digests a value has a live key");
        };
        let key = sealed.unseal(&LedgerRoot::from_bytes(&ROOT).unwrap(), exec);
        let args = DigestRole::new(ROLE_TOOL_ARGS).unwrap();
        let result = DigestRole::new(ROLE_TOOL_RESULT).unwrap();
        let mut ids = Vec::new();
        for row in &rows {
            let entry = &row.entry;
            assert_eq!(entry.step, LedgerStep::Call);
            assert_eq!(entry.tool.as_ref().map(LedgerId::as_str), Some(SEND));
            assert!(entry.outcome.is_some(), "{entry:?}");
            assert!(
                entry.class.is_some(),
                "the outcome records its class: {entry:?}"
            );
            let call = entry.call.as_ref().expect("a call ref");
            assert_eq!(call.execution_id, exec);
            ids.push(call.call_id.as_str().to_owned());
            let to = if call.call_id.as_str() == "c1" {
                "a"
            } else {
                "b"
            };
            let input = serde_json::to_vec(&json!({"to": to})).unwrap();
            let digest = entry.input_digest.as_ref().expect("an input digest");
            assert!(key.matches(args, &input, digest));
            let output = entry.output_digest.as_ref().expect("an output digest");
            let mut matched = 0;
            for text in &results {
                if key.matches(result, text.as_bytes(), output) {
                    matched += 1;
                }
            }
            assert_eq!(matched, 1, "the result digest matches one tool result");
        }
        ids.sort();
        assert_eq!(ids, ["c1", "c2"]);
    }

    /// Issue #3076: the end-to-end case of phase 5 on this backend.
    ///
    /// An opted-in agent calls a write tool twice. The runtime exports both
    /// rows under the keyed chain. The key-destroy operation stands in for
    /// erasure until #2945. The export then still verifies, and nobody can
    /// recompute an old digest. The Postgres twin is in
    /// `agent_reversibility_postgres.rs`.
    #[tokio::test(flavor = "multi_thread")]
    async fn an_opted_in_tool_call_exports_and_survives_erasure_end_to_end() {
        use crate::common::ledger::{
            Keep, SECRET_A, SECRET_B, chain_key, check_after_erasure, check_export, config, unseal,
        };

        let dir = tempfile::tempdir().unwrap();
        let db = dir.path().join("agent-e2e.db");
        let mut rt = runtime(&db, harness_sending(SECRET_A, SECRET_B));
        let sink = Arc::new(Keep::default());
        let switch = Arc::new(config(&sink));
        rt.set_write_ledger(Some(Arc::clone(&switch)));

        // Opt in and call.
        let mut task = AgentTask::new("send both");
        task.reversibility = Some(RevMode::Shadow);
        let exec = sqlite::start(&mut rt, &task).unwrap();
        let state = rt.run_until_blocked(exec).await.unwrap();
        assert!(matches!(state, RunState::Completed(_)), "{state:?}");
        let results = tool_results(&report(state));
        assert_eq!(results.len(), 2, "{results:?}");

        // Export. A second pass finds nothing due.
        assert_eq!(rt.export_write_ledger_once().await.unwrap(), 2);
        assert_eq!(rt.export_write_ledger_once().await.unwrap(), 0);
        let records = sink.records_of(exec);
        let conn = rusqlite::Connection::open(&db).unwrap();
        let stored = entries_of(&conn, exec).unwrap();
        let key = unseal(load_key(&conn, exec).unwrap(), exec);
        check_export(exec, &records, &stored, &key, SEND, &results);
        drop(key);

        // Erase: destroy the key of the run.
        assert!(
            rt.destroy_write_ledger_key(exec).unwrap(),
            "a live key goes"
        );
        assert_eq!(
            entries_of(&conn, exec).unwrap(),
            stored,
            "the destroy changes no ledger row"
        );

        // Verify: the stored chain, the delivered records and the digests.
        let chain = rt
            .verify_write_ledger_chain(&[chain_key().secret().clone()], None)
            .unwrap();
        assert!(chain.is_intact(), "{chain:?}");
        assert_eq!(chain.checked, 2);
        assert_eq!(rt.export_write_ledger_once().await.unwrap(), 0);
        assert_eq!(sink.records_of(exec), records, "no record goes again");
        let stored_key = load_key(&conn, exec).unwrap();
        check_after_erasure(exec, &records, stored_key, &switch, &results);
        assert_eq!(
            records[0].stamp().chain_prev,
            autumn_harvest::audit_chain::GENESIS,
            "the first record of a new file links to the genesis"
        );
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn a_run_with_the_switch_on_replays_strictly() {
        let dir = tempfile::tempdir().unwrap();
        let (db, exec, _) = run(&dir, true, Some(RevMode::Shadow)).await;
        let rt = runtime(&db, harness());
        let events = rt.load_history(exec).unwrap();
        let replayed = WorkflowReplayer::new()
            .register(vec![agent_loop_info()])
            .with_state(harness())
            .with_execution_id(exec)
            .replay_from_events(events)
            .await;
        assert!(
            matches!(replayed.status, ReplayStatus::ReplaySucceeded),
            "{replayed}"
        );
    }
}

/// The `attended` modifier and the operator waivers of the policy table
/// (issue #3001).
///
/// Hub section 1.4 holds the modifiers. Section 5.2 of the phase 1 record
/// holds the sources. The model-turn activity honours a task waiver only
/// when the harness holds an equal one, because `agent_loop` is a generic
/// start.
#[cfg(feature = "sqlite")]
mod waivers {
    use std::collections::BTreeSet;
    use std::sync::Arc;

    use autumn_harvest::event::WorkflowEvent;
    use autumn_harvest::testing::{ReplayStatus, WorkflowReplayer};
    use autumn_harvest_agent::reversibility::{Reversibility, Waiver, WaiverRefused, WaiverSource};
    use autumn_harvest_agent::{
        AgentHarness, AgentId, AgentOp, AgentProfile, AgentTask, ChatMessage, ChatRole,
        ContentPart, FnTool, ModelTurn, ModelTurnRequest, RevMode, TokenUsage, Tool, ToolDecision,
        ToolEffect, agent_info, agent_loop_info, agent_model_turn_info, sqlite,
    };
    use autumn_harvest_sqlite::RunState;
    use serde_json::{Value, json};

    use crate::common::{TryFnModel, answer, calls, runtime};

    /// The app tools of the turn. Each declares `Irreversible`, so the
    /// startup lint logs nothing for it.
    const TOOLS: [(&str, ToolEffect); 3] = [
        ("save", ToolEffect::Write),
        ("email", ToolEffect::External),
        ("post", ToolEffect::External),
    ];

    fn tool(name: &str, scope: ToolEffect) -> Arc<dyn Tool> {
        FnTool::new(name, "An app tool.", json!({"type": "object"}), |_| async {
            Ok(json!("done"))
        })
        .effect(scope)
        .reversibility(Reversibility::Irreversible)
        .shared()
    }

    /// A native waiver on the `Irreversible` cell of `tool` at `scope`.
    fn waiver(
        tool: &str,
        scope: ToolEffect,
        sources: &[WaiverSource],
        expires_at: Option<&str>,
    ) -> Waiver {
        serde_json::from_value(json!({
            "kind": "native",
            "tool": tool,
            "scope": scope,
            "class": "irreversible",
            "sources": sources,
            "expires_at": expires_at,
        }))
        .unwrap()
    }

    /// The waiver of `email` for a run.
    fn email_waiver() -> Waiver {
        waiver("email", ToolEffect::External, &[WaiverSource::Run], None)
    }

    /// The waiver of `post` for a heartbeat tick only.
    fn post_waiver() -> Waiver {
        waiver(
            "post",
            ToolEffect::External,
            &[WaiverSource::Heartbeat],
            None,
        )
    }

    /// The reply that calls each tool of [`TOOLS`].
    fn every_call() -> crate::common::Reply {
        let list: Vec<(String, &str, Value)> = TOOLS
            .iter()
            .enumerate()
            .map(|(at, (name, _))| (format!("c{at}"), *name, json!({})))
            .collect();
        let list: Vec<(&str, &str, Value)> = list
            .iter()
            .map(|(id, name, args)| (id.as_str(), *name, args.clone()))
            .collect();
        calls(&list, 1)
    }

    /// The model: the calls of the turn, then an answer.
    fn model() -> Arc<TryFnModel> {
        TryFnModel::new(|request| {
            let answered = request
                .messages
                .iter()
                .flat_map(|message| message.content.iter())
                .any(|part| matches!(part, ContentPart::ToolResult { .. }));
            if answered {
                answer("done", 1)
            } else {
                every_call()
            }
        })
    }

    /// A harness with each tool of [`TOOLS`] and the policy that allows
    /// each call. It holds the waivers `held`.
    fn harness(held: &[Waiver]) -> AgentHarness {
        let harness = TOOLS
            .into_iter()
            .fold(AgentHarness::new(model()), |harness, (name, scope)| {
                harness.tool(tool(name, scope))
            });
        held.iter().fold(harness, |harness, waiver| {
            harness.waiver(waiver.clone()).unwrap()
        })
    }

    /// A model-turn request with the reversibility input of `mode`.
    fn request(mode: &str, attended: bool, waivers: &[Waiver]) -> ModelTurnRequest {
        serde_json::from_value(json!({
            "run_id": "run-1",
            "steps_used": 0,
            "max_steps": 4,
            "usage": TokenUsage::default(),
            "messages": [ChatMessage::text(ChatRole::User, "go")],
            "read_only": false,
            "rev": {
                "mode": mode,
                "vocab": 1,
                "attended": attended,
                "waivers": waivers,
                "speculative": false,
            },
        }))
        .unwrap()
    }

    fn asks_for_the_table(decision: &ToolDecision) -> bool {
        matches!(decision, ToolDecision::RequireApproval { reason } if reason.starts_with("the reversibility table"))
    }

    /// The failing test of the ticket at the activity. Under `Enforce` an
    /// attended `(Write, Irreversible)` call asks, a waived cell allows,
    /// and the turn records the index of the waived call.
    #[tokio::test]
    async fn an_attended_irreversible_write_asks_and_a_waived_cell_allows() {
        let waivers = [email_waiver(), post_waiver()];
        let turn: ModelTurn = harness(&waivers)
            .model_turn(request("enforce", true, &[email_waiver()]))
            .await
            .unwrap();
        let [save, email, post] = turn.decisions.as_slice() else {
            panic!("three decisions: {:?}", turn.decisions);
        };
        assert!(asks_for_the_table(save), "{save:?}");
        assert_eq!(email, &ToolDecision::Allow);
        assert!(asks_for_the_table(post), "{post:?}");
        assert_eq!(turn.waived, [1]);

        // Under `Shadow` each decision stays the app Allow, and the turn
        // records the waived index as evidence.
        let turn = harness(&waivers)
            .model_turn(request("shadow", true, &[email_waiver()]))
            .await
            .unwrap();
        assert_eq!(turn.decisions, vec![ToolDecision::Allow; 3]);
        assert_eq!(turn.waived, [1]);
    }

    /// Section 5.2 of the phase 1 record. A task waiver that the harness
    /// does not hold lowers nothing, because any client can start a
    /// generic run. An expired waiver lowers nothing either.
    #[tokio::test]
    async fn a_waiver_that_the_harness_does_not_hold_or_that_expired_lowers_nothing() {
        let turn = harness(&[])
            .model_turn(request("enforce", false, &[email_waiver()]))
            .await
            .unwrap();
        assert!(asks_for_the_table(&turn.decisions[1]), "{turn:?}");
        assert_eq!(turn.waived, [0_u32; 0]);

        let expired = waiver(
            "email",
            ToolEffect::External,
            &[WaiverSource::Run],
            Some("2020-01-01T00:00:00Z"),
        );
        let turn = harness(std::slice::from_ref(&expired))
            .model_turn(request("enforce", false, &[expired]))
            .await
            .unwrap();
        assert!(asks_for_the_table(&turn.decisions[1]), "{turn:?}");
        assert_eq!(turn.waived, [0_u32; 0]);
    }

    /// The harness refuses an inert waiver: one with no source, and one of
    /// a kind that this binary does not know.
    #[test]
    fn the_harness_refuses_an_inert_waiver() {
        let mut empty = email_waiver();
        if let Waiver::Native { sources, .. } = &mut empty {
            *sources = BTreeSet::new();
        }
        assert_eq!(
            harness(&[]).waiver(empty).err(),
            Some(WaiverRefused::NoSource)
        );
        assert_eq!(
            harness(&[]).waiver(Waiver::Unknown).err(),
            Some(WaiverRefused::UnknownKind)
        );
    }

    /// The model-turn requests and outputs of `events`.
    fn turns(events: &[WorkflowEvent]) -> Vec<(Value, Value)> {
        let name = agent_model_turn_info().name;
        let mut ids = std::collections::HashMap::new();
        let mut turns = Vec::new();
        for event in events {
            match event {
                WorkflowEvent::ActivityScheduled {
                    activity_id,
                    name: scheduled,
                    input,
                    ..
                } if *scheduled == name => {
                    ids.insert(*activity_id, input.clone());
                }
                WorkflowEvent::ActivityCompleted {
                    activity_id,
                    output,
                } => {
                    if let Some(input) = ids.get(activity_id) {
                        turns.push((input.clone(), output.clone()));
                    }
                }
                _ => {}
            }
        }
        turns
    }

    /// The counters that the script of this module records. The `email`
    /// cell is waived. The `post` waiver holds only `heartbeat`, so a run
    /// does not get it. `attended` does not lower an `Irreversible` cell.
    ///
    /// Each call is P (issue #3002). The write commits unit 1. The email
    /// and the post each ask under the pivot rule and open the next unit.
    /// Only the waived email has no other term that asks, so it alone
    /// counts in `pivot_asks`.
    fn expected_counters() -> Value {
        let calls = json!({"declared": {
            "write_irreversible": 1,
            "external_irreversible": 2,
        }});
        json!({
            "calls": calls,
            "attended_calls": calls,
            "would_ask": {
                "write_irreversible": 1,
                "external_irreversible": 1,
            },
            "pivot_asks": 1,
            "shadow_starts": 1,
            "units": 3,
        })
    }

    fn shadow(held: &[Waiver]) -> AgentHarness {
        harness(held)
            .reversibility_ceiling(RevMode::Shadow)
            .unwrap()
    }

    /// Record rows 2, 11 and 12, `Shadow` half. An attended run records a
    /// would-be Ask for its `(Write, Irreversible)` call. Its waived cell
    /// records Allow and no would-be Ask. The segment sends only the
    /// waivers of its source. The history replays strictly.
    #[tokio::test(flavor = "multi_thread")]
    async fn an_attended_shadow_run_counts_the_write_and_not_the_waived_cell() {
        let held = [email_waiver(), post_waiver()];
        let dir = tempfile::tempdir().unwrap();
        let mut rt = runtime(&dir.path().join("agent.db"), shadow(&held));
        let mut task = AgentTask::new("go").attended();
        task.reversibility = Some(RevMode::Shadow);
        task.waivers = held.to_vec().into_boxed_slice();
        let exec = sqlite::start(&mut rt, &task).unwrap();
        let RunState::Completed(output) = rt.run_until_blocked(exec).await.unwrap() else {
            panic!("the run completes with no approval");
        };
        assert_eq!(output["reversibility"], expected_counters(), "{output}");
        let events = rt.load_history(exec).unwrap();
        let turns = turns(&events);
        let (input, output) = &turns[0];
        assert_eq!(input["rev"]["attended"], json!(true));
        assert_eq!(input["rev"]["waivers"], json!([email_waiver()]));
        assert_eq!(output["waived"], json!([1]));
        assert_eq!(
            output["decisions"],
            json!([{"decision": "allow"}, {"decision": "allow"}, {"decision": "allow"}])
        );
        // A follow-up turn of the same segment keeps the input.
        assert_eq!(turns[1].0["rev"]["attended"], json!(true));

        let report = WorkflowReplayer::new()
            .register(vec![agent_loop_info()])
            .with_state(shadow(&held))
            .with_execution_id(exec)
            .replay_from_events(events)
            .await;
        assert!(
            matches!(report.status, ReplayStatus::ReplaySucceeded),
            "{report}"
        );
    }

    /// Hub M9. A run with no opt-in sends no `rev`, so it records no
    /// waived index, also when its task holds `attended` and waivers.
    #[tokio::test(flavor = "multi_thread")]
    async fn a_run_with_no_opt_in_sends_no_waiver() {
        let held = [email_waiver()];
        let dir = tempfile::tempdir().unwrap();
        let mut rt = runtime(&dir.path().join("agent.db"), shadow(&held));
        let mut task = AgentTask::new("go").attended();
        task.waivers = held.to_vec().into_boxed_slice();
        let exec = sqlite::start(&mut rt, &task).unwrap();
        let RunState::Completed(output) = rt.run_until_blocked(exec).await.unwrap() else {
            panic!("the run completes");
        };
        assert!(output.get("reversibility").is_none(), "{output}");
        for (input, output) in turns(&rt.load_history(exec).unwrap()) {
            assert!(input.get("rev").is_none(), "{input}");
            assert!(output.get("waived").is_none(), "{output}");
        }
    }

    /// A profile that opts in to `Shadow` and holds both waivers. The
    /// harness holds them through the profile.
    fn clerk() -> AgentProfile {
        let mut profile = AgentProfile::new("clerk");
        profile.reversibility = Some(RevMode::Shadow);
        profile.waivers = vec![email_waiver(), post_waiver()];
        profile
    }

    /// A durable op from a person is attended, and takes the profile
    /// waivers of its source. The counters of the state match the run.
    #[tokio::test(flavor = "multi_thread")]
    async fn a_durable_message_op_is_attended_and_takes_the_profile_waivers() {
        let dir = tempfile::tempdir().unwrap();
        let mut rt = runtime(&dir.path().join("agent.db"), shadow(&[]).agent(clerk()));
        let agent = AgentId::new("clerk", "acct-1").unwrap();
        sqlite::send(&mut rt, &agent, &AgentOp::message("go"), None).unwrap();
        sqlite::drive(&mut rt, &agent).await.unwrap();
        let state = sqlite::state(&rt, &agent).await.unwrap().unwrap();
        assert_eq!(state.last_answer.as_deref(), Some("done"));
        assert_eq!(
            serde_json::to_value(state.reversibility).unwrap(),
            expected_counters()
        );
        let exec = sqlite::current_run(&rt, &agent).unwrap().unwrap();
        sqlite::delete(&mut rt, &agent, None).unwrap();
        sqlite::drive(&mut rt, &agent).await.unwrap();
        let events = rt.load_history(exec).unwrap();
        let (input, _) = &turns(&events)[0];
        assert_eq!(input["rev"]["attended"], json!(true));
        assert_eq!(input["rev"]["waivers"], json!([email_waiver()]));
        let report = WorkflowReplayer::new()
            .register(vec![agent_info()])
            .with_workflow_id(agent.as_str())
            .with_state(shadow(&[]).agent(clerk()))
            .with_execution_id(exec)
            .replay_from_events(events)
            .await;
        assert!(
            matches!(report.status, ReplayStatus::ReplaySucceeded),
            "{report}"
        );
    }
}

/// The unit state of issue #3002: record rows 3 to 6 of
/// `docs/design/DESIGN-2972-1-shadow.md`, `Shadow` half.
///
/// Each app tool declares `Irreversible`, so its role is P. A waiver keeps
/// the table at Allow for each tool, so the pivot rule is the only term
/// that asks. Under `Shadow` the call still runs. The run counts the
/// would-be Ask in `pivot_asks` and opens the next unit.
#[cfg(feature = "sqlite")]
mod units {
    use std::sync::Arc;

    use autumn_harvest::event::WorkflowEvent;
    use autumn_harvest::testing::{ReplayStatus, WorkflowReplayer};
    use autumn_harvest_agent::mesh::DELEGATE_TOOL;
    use autumn_harvest_agent::reversibility::{Reversibility, Waiver, WaiverSource};
    use autumn_harvest_agent::{
        AgentHarness, AgentTask, Approval, ChatRequest, ChatRole, ContentPart, FnTool, Mandate,
        Peer, RevMode, Tool, ToolEffect, agent_loop_info, sqlite,
    };
    use autumn_harvest_sqlite::RunState;
    use serde_json::{Value, json};

    use crate::common::{Reply, TryFnModel, answer, calls, runtime};
    use crate::pending_gate::{Wait, drive};

    /// The input of the child of the delegation.
    const CHILD_INPUT: &str = "write it";

    /// An app tool of `scope` that declares `Irreversible`. A `retriable`
    /// tool also declares `idempotent`.
    fn tool(name: &str, scope: ToolEffect, retriable: bool) -> Arc<dyn Tool> {
        let tool = FnTool::new(name, "An app tool.", json!({"type": "object"}), |_| async {
            Ok(json!("done"))
        })
        .effect(scope)
        .reversibility(Reversibility::Irreversible);
        if retriable {
            tool.idempotent().retriable().shared()
        } else {
            tool.shared()
        }
    }

    /// A native waiver of the `(External, Irreversible)` cell of `tool`
    /// for a run, with no expiry.
    fn waiver(tool: &str) -> Waiver {
        serde_json::from_value(json!({
            "kind": "native",
            "tool": tool,
            "scope": "external",
            "class": "irreversible",
            "sources": [WaiverSource::Run],
            "expires_at": null,
        }))
        .unwrap()
    }

    /// The text of the first user message of a request.
    fn first_user(request: &ChatRequest) -> String {
        request
            .messages
            .iter()
            .find(|message| message.role == ChatRole::User)
            .and_then(|message| match message.content.first() {
                Some(ContentPart::Text(text)) => Some(text.clone()),
                _ => None,
            })
            .unwrap_or_default()
    }

    /// The number of tool results in a request.
    fn results(request: &ChatRequest) -> usize {
        request
            .messages
            .iter()
            .flat_map(|message| message.content.iter())
            .filter(|part| matches!(part, ContentPart::ToolResult { .. }))
            .count()
    }

    /// A model that runs `script` one call per turn, then answers. The
    /// child of a delegation calls `email` once, then answers.
    fn model(script: &'static [(&'static str, &'static str)]) -> Arc<TryFnModel> {
        TryFnModel::new(move |request| -> Reply {
            if first_user(request) == CHILD_INPUT {
                return match results(request) {
                    0 => calls(&[("child", "email", json!({}))], 1),
                    _ => answer("written", 1),
                };
            }
            match script.get(results(request)) {
                Some((id, name)) if *name == DELEGATE_TOOL => calls(
                    &[(id, name, json!({"agent": "helper", "task": CHILD_INPUT}))],
                    1,
                ),
                Some((id, name)) => calls(&[(id, name, json!({}))], 1),
                None => answer("done", 1),
            }
        })
    }

    /// The tools of each script, with a waiver of each tool cell.
    const TOOLS: [(&str, bool); 3] = [("email", false), ("post", false), ("notify", true)];

    /// A `Shadow` harness with each app tool, the inline peer `helper` and
    /// a waiver of each tool cell.
    fn harness(script: &'static [(&'static str, &'static str)]) -> AgentHarness {
        harness_at(script, RevMode::Shadow)
    }

    /// The harness of [`harness`] with a ceiling of `mode`.
    fn harness_at(script: &'static [(&'static str, &'static str)], mode: RevMode) -> AgentHarness {
        let harness = TOOLS
            .into_iter()
            .fold(
                AgentHarness::new(model(script)),
                |harness, (name, retriable)| {
                    harness
                        .tool(tool(name, ToolEffect::External, retriable))
                        .waiver(waiver(name))
                        .unwrap()
                },
            )
            .peer(Peer::new("helper", "Writes."));
        harness.reversibility_ceiling(mode).unwrap()
    }

    /// The `Shadow` task of a run with the inline peer `helper` and a
    /// waiver of each tool cell.
    fn task(attended: bool) -> AgentTask {
        task_at(attended, RevMode::Shadow)
    }

    /// The task of [`task`] with the opt-in `mode`.
    fn task_at(attended: bool, mode: RevMode) -> AgentTask {
        let mut task = AgentTask::new("go").mandate(Mandate::new("root").peers(["helper"]));
        if attended {
            task = task.attended();
        }
        task.reversibility = Some(mode);
        task.waivers = TOOLS.iter().map(|(name, _)| waiver(name)).collect();
        task
    }

    /// Run `script` under `Enforce` to its end, and approve each parked
    /// call. Returns each wait and the counters of the report, after a
    /// strict replay of the history.
    async fn enforced(
        script: &'static [(&'static str, &'static str)],
        attended: bool,
    ) -> (Vec<Wait>, Value) {
        let dir = tempfile::tempdir().unwrap();
        let mut rt = runtime(
            &dir.path().join("agent.db"),
            harness_at(script, RevMode::Enforce),
        );
        let exec = sqlite::start(&mut rt, &task_at(attended, RevMode::Enforce)).unwrap();
        let (end, waits) = drive(&mut rt, exec, |_, _, _| Approval::Approve).await;
        let RunState::Completed(output) = end else {
            panic!("the run completes: {end:?}");
        };
        let report = WorkflowReplayer::new()
            .register(vec![agent_loop_info()])
            .with_state(harness_at(script, RevMode::Enforce))
            .with_execution_id(exec)
            .replay_from_events(rt.load_history(exec).unwrap())
            .await;
        assert!(
            matches!(report.status, ReplayStatus::ReplaySucceeded),
            "{report}"
        );
        (waits, output["reversibility"].clone())
    }

    /// The boundary text of an approval that ends `unit` after `steps`
    /// shared steps.
    fn boundary(unit: u32, steps: &str) -> String {
        format!(
            "point of no return: approving ends unit {unit}, and its {steps} can no longer be undone"
        )
    }

    /// Run `script` under `Shadow` to its end. Returns the counters of the
    /// report, after a strict replay of the history.
    async fn counters(script: &'static [(&'static str, &'static str)], attended: bool) -> Value {
        let dir = tempfile::tempdir().unwrap();
        let mut rt = runtime(&dir.path().join("agent.db"), harness(script));
        let exec = sqlite::start(&mut rt, &task(attended)).unwrap();
        let RunState::Completed(output) = rt.run_until_blocked(exec).await.unwrap() else {
            panic!("a Shadow run parks no call");
        };
        let events: Vec<WorkflowEvent> = rt.load_history(exec).unwrap();
        let report = WorkflowReplayer::new()
            .register(vec![agent_loop_info()])
            .with_state(harness(script))
            .with_execution_id(exec)
            .replay_from_events(events)
            .await;
        assert!(
            matches!(report.status, ReplayStatus::ReplaySucceeded),
            "{report}"
        );
        output["reversibility"].clone()
    }

    /// The counters of `calls` app calls at `(External, Irreversible)` and
    /// `delegations` inline delegations.
    fn calls_of(app: u64, delegations: u64) -> Value {
        let mut calls = json!({"declared": {"external_irreversible": app}});
        if delegations > 0 {
            calls["harness_verified"] = json!({"internal_clean": delegations});
        }
        calls
    }

    /// Record row 6, the failing test of the ticket. The parent sends an
    /// email, which commits the unit. Its inline child then sends an
    /// email in the same unit, so the pivot rule asks. Under `Shadow` the
    /// child call runs, the run counts one would-be Ask, and the approval
    /// that `Shadow` assumes opens unit 2.
    #[tokio::test(flavor = "multi_thread")]
    async fn a_parent_pivot_then_a_child_external_write_records_a_would_be_ask() {
        static SCRIPT: [(&str, &str); 2] = [("e1", "email"), ("d1", DELEGATE_TOOL)];
        // Without the parent pivot, the child email is the first pivot of
        // the unit, so nothing asks.
        static CHILD_ONLY: [(&str, &str); 1] = [("d1", DELEGATE_TOOL)];
        let counted = counters(&SCRIPT, false).await;
        assert_eq!(
            counted,
            json!({"calls": calls_of(2, 1), "pivot_asks": 1, "shadow_starts": 1, "units": 2}),
        );
        let counted = counters(&CHILD_ONLY, false).await;
        assert_eq!(
            counted,
            json!({"calls": calls_of(1, 1), "shadow_starts": 1, "units": 1})
        );
    }

    /// The `Shadow` analog of record row 3. An attended run sends an
    /// email, posts, then sends an email. The first email commits unit 1.
    /// The post and the second email each ask under the pivot rule, and
    /// each assumed approval opens the next unit.
    #[tokio::test(flavor = "multi_thread")]
    async fn email_post_email_counts_two_pivot_asks_and_three_units() {
        static SCRIPT: [(&str, &str); 3] = [("e1", "email"), ("p1", "post"), ("e2", "email")];
        let counted = counters(&SCRIPT, true).await;
        let calls = calls_of(3, 0);
        assert_eq!(
            counted,
            json!({
                "calls": calls,
                "attended_calls": calls,
                "pivot_asks": 2,
                "shadow_starts": 1,
                "units": 3,
            }),
        );
    }

    /// Record row 3 and phase 1 criterion 8.1, `Enforce` half (issue
    /// #3030). An attended run sends an email, posts, then sends an email.
    /// Each cell is waived, so the table allows each call:
    ///
    /// - the first email runs at once and commits unit 1;
    /// - the post is a second pivot of unit 1, so it parks with the
    ///   boundary text. Its approval starts unit 2, where the post is the
    ///   first step;
    /// - the second email is a second pivot of unit 2, so it parks with the
    ///   boundary text of unit 2. Its approval starts unit 3.
    ///
    /// The `Shadow` analog counts the same two asks and three units.
    #[tokio::test(flavor = "multi_thread")]
    async fn email_post_email_parks_at_each_second_pivot_under_enforce() {
        static SCRIPT: [(&str, &str); 3] = [("e1", "email"), ("p1", "post"), ("e2", "email")];
        let (waits, counted) = enforced(&SCRIPT, true).await;
        let expected: Vec<Wait> = vec![
            ("p1".to_owned(), boundary(1, "1 earlier step")),
            ("e2".to_owned(), boundary(2, "1 earlier step")),
        ];
        assert_eq!(waits, expected);
        let calls = calls_of(3, 0);
        assert_eq!(
            counted,
            json!({
                "calls": calls,
                "attended_calls": calls,
                "pivot_asks": 2,
                "enforce_starts": 1,
                "units": 3,
            }),
        );
    }

    /// Record rows 4 and 6 under `Enforce`. After a pivot, an app tool
    /// that declares `retriable()` parks, because it counts as P. A child
    /// email after a parent pivot parks in the parent unit too.
    #[tokio::test(flavor = "multi_thread")]
    async fn a_retriable_app_call_and_a_child_write_park_after_a_pivot() {
        static RETRIABLE: [(&str, &str); 2] = [("e1", "email"), ("n1", "notify")];
        static CHILD: [(&str, &str); 2] = [("e1", "email"), ("d1", DELEGATE_TOOL)];
        for (script, parked) in [(&RETRIABLE, "n1"), (&CHILD, "child")] {
            let (waits, counted) = enforced(script, false).await;
            let expected: Vec<Wait> = vec![(parked.to_owned(), boundary(1, "1 earlier step"))];
            assert_eq!(waits, expected);
            assert_eq!(counted["pivot_asks"], json!(1), "{counted}");
            assert_eq!(counted["units"], json!(2), "{counted}");
        }
    }

    /// Record row 4, `Shadow` half. An app tool declares `retriable()` on
    /// an `Irreversible` `External` call, and its cell is waived. The
    /// harness records no trusted R, so the call is P. After a pivot it
    /// still asks.
    #[tokio::test(flavor = "multi_thread")]
    async fn an_app_retriable_call_after_a_pivot_still_asks() {
        static SCRIPT: [(&str, &str); 2] = [("e1", "email"), ("n1", "notify")];
        let counted = counters(&SCRIPT, false).await;
        assert_eq!(
            counted,
            json!({"calls": calls_of(2, 0), "pivot_asks": 1, "shadow_starts": 1, "units": 2}),
        );
    }
}

/// The workflow reads the recorded outcome kind (issue #3022).
///
/// A run that passed the `agent_reversibility_unknown` patch folds each
/// call by its recorded kind. An `Unknown` outcome is P. A `NoEffect`
/// refusal lands nothing, where phase 1 read every error as `Unknown`.
#[cfg(feature = "sqlite")]
mod outcome_kinds {
    use std::sync::Arc;

    use autumn_harvest::event::WorkflowEvent;
    use autumn_harvest::testing::{ReplayStatus, WorkflowReplayer};
    use autumn_harvest_agent::reversibility::Reversibility;
    use autumn_harvest_agent::{
        AgentError, AgentHarness, AgentTask, ChatRequest, ContentPart, ErrorKind, FnTool, RevMode,
        Tool, ToolEffect, agent_loop_info, sqlite,
    };
    use autumn_harvest_sqlite::RunState;
    use serde_json::{Value, json};

    use crate::common::{Reply, TryFnModel, answer, calls, runtime};

    /// An app tool with `uses_workspace()` that declares `Clean` at
    /// `Write`. It fails each call with an error of `kind`.
    fn workspace_tool(name: &str, kind: ErrorKind) -> Arc<dyn Tool> {
        FnTool::new(
            name,
            "Edits files.",
            json!({"type": "object"}),
            move |_| async move { Err::<Value, _>(AgentError::new(kind, "the edit failed")) },
        )
        .effect(ToolEffect::Write)
        .reversibility(Reversibility::Clean)
        .uses_workspace()
        .shared()
    }

    /// An app email tool. It declares `Irreversible` at `External`, so it
    /// is P.
    fn email() -> Arc<dyn Tool> {
        FnTool::new(
            "email",
            "Send an email.",
            json!({"type": "object"}),
            |_| async { Ok(json!("sent")) },
        )
        .effect(ToolEffect::External)
        .reversibility(Reversibility::Irreversible)
        .shared()
    }

    /// The number of tool results in a request.
    fn results(request: &ChatRequest) -> usize {
        request
            .messages
            .iter()
            .flat_map(|message| message.content.iter())
            .filter(|part| matches!(part, ContentPart::ToolResult { .. }))
            .count()
    }

    /// A model that calls `first`, then `email`, one call per turn, then
    /// answers.
    fn model(first: &'static str) -> Arc<TryFnModel> {
        TryFnModel::new(move |request| -> Reply {
            match results(request) {
                0 => calls(&[("w1", first, json!({}))], 1),
                1 => calls(&[("e1", "email", json!({}))], 1),
                _ => answer("done", 1),
            }
        })
    }

    /// A `Shadow` harness whose `edit` tool fails with a tool error and
    /// whose `check` tool refuses its input.
    fn harness(first: &'static str) -> AgentHarness {
        AgentHarness::new(model(first))
            .tool(workspace_tool("edit", ErrorKind::Tool))
            .tool(workspace_tool("check", ErrorKind::Refused))
            .tool(email())
            .reversibility_ceiling(RevMode::Shadow)
            .unwrap()
    }

    /// The recorded kind of each tool-call outcome in `events`.
    fn kinds(events: &[WorkflowEvent]) -> Vec<Value> {
        events
            .iter()
            .filter_map(|event| match event {
                WorkflowEvent::ActivityCompleted { output, .. }
                    if output.get("is_error").is_some() =>
                {
                    Some(output["kind"].clone())
                }
                _ => None,
            })
            .collect()
    }

    /// Run `first`, then `email`, under `Shadow` to the end. Returns the
    /// counters of the report and the recorded kinds, after a strict
    /// replay of the history.
    async fn run(first: &'static str) -> (Value, Vec<Value>) {
        let dir = tempfile::tempdir().unwrap();
        let mut rt = runtime(&dir.path().join("agent.db"), harness(first));
        let mut task = AgentTask::new("go");
        task.reversibility = Some(RevMode::Shadow);
        let exec = sqlite::start(&mut rt, &task).unwrap();
        let RunState::Completed(output) = rt.run_until_blocked(exec).await.unwrap() else {
            panic!("a Shadow run parks no call");
        };
        let events: Vec<WorkflowEvent> = rt.load_history(exec).unwrap();
        assert!(
            events.iter().any(|event| matches!(
                event,
                WorkflowEvent::MarkerRecorded { name, .. } if name == "patch:agent_reversibility_unknown"
            )),
            "the run passed the phase 2 patch"
        );
        let recorded = kinds(&events);
        let report = WorkflowReplayer::new()
            .register(vec![agent_loop_info()])
            .with_state(harness(first))
            .with_execution_id(exec)
            .replay_from_events(events)
            .await;
        assert!(
            matches!(report.status, ReplayStatus::ReplaySucceeded),
            "{report}"
        );
        (output["reversibility"].clone(), recorded)
    }

    /// Record row of issue #3022, the failing test of the ticket. An app
    /// tool with `uses_workspace()` that declares `Clean` meets an
    /// `Unknown` outcome. Its role is P, so it commits the unit. The email
    /// after it then meets a pivot Ask, and the approval that `Shadow`
    /// assumes opens unit 2.
    ///
    /// The same tool with a `Refused` error records `NoEffect`. It lands
    /// nothing, so the email is the first pivot of the unit, and the run
    /// keeps one unit. Phase 1 read that error as `Unknown`, which opened
    /// a second unit.
    #[tokio::test(flavor = "multi_thread")]
    async fn an_unknown_outcome_of_a_clean_workspace_tool_is_p() {
        let (counted, recorded) = run("edit").await;
        assert_eq!(recorded, [json!("unknown"), json!("effect")]);
        assert_eq!(counted["units"], json!(2), "{counted}");
        let (counted, recorded) = run("check").await;
        assert_eq!(recorded, [json!("no_effect"), json!("effect")]);
        assert_eq!(counted["units"], json!(1), "{counted}");
    }
}

/// The units of the ops of a durable agent (issue #3004), `Shadow` half.
///
/// A message, a peer message and a tick each open a fresh unit. A steer
/// joins the running op, so it opens none. An interrupt ends the op and
/// its unit, so no follow-up continues it. The app email is P.
#[cfg(feature = "sqlite")]
mod op_units {
    use std::sync::Arc;
    use std::time::Duration;

    use autumn_harvest::ExecutionId;
    use autumn_harvest::testing::{ReplayStatus, WorkflowReplayer};
    use autumn_harvest_agent::approval::approval_call_id;
    use autumn_harvest_agent::reversibility::{Reversibility, Waiver, WaiverSource};
    use autumn_harvest_agent::{
        AgentError, AgentHarness, AgentHeartbeat, AgentId, AgentOp, AgentProfile, AgentState,
        Approval, Control, ErrorKind, FnTool, Followups, RevMode, Tool, ToolEffect, Urgency,
        agent_info, sqlite,
    };
    use autumn_harvest_sqlite::{RunState, SqliteRuntime};
    use jiff::{SignedDuration, Timestamp};
    use serde_json::{Value, json};

    use crate::common::{Reply, ScriptedModel, answer, calls, runtime};
    use crate::pending_gate::notice_reason;

    /// An app email tool. It declares `Irreversible` at `External`.
    fn email() -> Arc<dyn Tool> {
        FnTool::new(
            "email",
            "Send an email.",
            json!({"type": "object"}),
            |_| async { Ok(json!("sent")) },
        )
        .effect(ToolEffect::External)
        .reversibility(Reversibility::Irreversible)
        .shared()
    }

    /// A waiver of the email cell for the ops of `source`.
    fn waiver(source: WaiverSource) -> Waiver {
        serde_json::from_value(json!({
            "kind": "native",
            "tool": "email",
            "scope": "external",
            "class": "irreversible",
            "sources": [source],
            "expires_at": null,
        }))
        .unwrap()
    }

    /// A `Shadow` harness with the email tool, `replies` and `profile`.
    fn harness(replies: Vec<Reply>, profile: AgentProfile) -> AgentHarness {
        harness_at(replies, profile, RevMode::Shadow)
    }

    /// The harness of [`harness`], where the profile opts in to `mode` and
    /// the ceiling is `mode`.
    fn harness_at(replies: Vec<Reply>, mut profile: AgentProfile, mode: RevMode) -> AgentHarness {
        profile.reversibility = Some(mode);
        let harness = AgentHarness::new(ScriptedModel::new(replies))
            .tool(email())
            .agent(profile);
        harness.reversibility_ceiling(mode).unwrap()
    }

    fn send_email(id: &str) -> Reply {
        calls(&[(id, "email", json!({}))], 1)
    }

    /// A model error that the activity retries after a backoff. The op
    /// waits on it, so a test can send a message while the op runs.
    fn rate_limited() -> Reply {
        Err(AgentError::new(ErrorKind::RateLimited, "slow down"))
    }

    /// The state of `agent`. The query is boxed, so the future is `Send`.
    fn state(
        rt: &SqliteRuntime,
        agent: &AgentId,
    ) -> impl Future<Output = AgentState> + Send + 'static {
        let query = Box::pin(sqlite::state(rt, agent));
        async move { query.await.unwrap().expect("the agent runs") }
    }

    /// The counters of `state` on the wire.
    fn counters(state: &AgentState) -> Value {
        serde_json::to_value(&state.reversibility).unwrap()
    }

    /// Drive the agent at the drive clock `at`, through each checkpoint.
    async fn drive_at(rt: &mut SqliteRuntime, agent: &AgentId, at: Timestamp) {
        let mut exec = sqlite::current_run(rt, agent).unwrap().unwrap();
        while let RunState::ContinuedAsNew(next) =
            rt.run_until_blocked_as_of(exec, at).await.unwrap()
        {
            exec = next;
        }
    }

    /// The counters of two calls at `(External, Irreversible)`.
    fn two_emails() -> Value {
        json!({"declared": {"external_irreversible": 2}})
    }

    /// Run two heartbeat ticks that each send one email. Returns the state
    /// after the second tick.
    async fn two_ticks(waivers: Vec<Waiver>) -> AgentState {
        two_ticks_at(waivers, RevMode::Shadow).await.0
    }

    /// Run two heartbeat ticks under `mode`, as [`two_ticks`] does. Approve
    /// each parked call. Returns the state after the second tick and the
    /// notice reason of each parked call, in order. Each run of the agent
    /// then replays strictly (issue #3031).
    async fn two_ticks_at(waivers: Vec<Waiver>, mode: RevMode) -> (AgentState, Vec<String>) {
        let dir = tempfile::tempdir().unwrap();
        let replies = vec![
            send_email("t1"),
            answer("HEARTBEAT_OK", 1),
            send_email("t2"),
            answer("HEARTBEAT_OK", 1),
        ];
        let beat = AgentHeartbeat::every(Duration::from_secs(60)).allow_actions();
        let mut profile = AgentProfile::new("watch").heartbeat(beat);
        profile.waivers = waivers;
        let mut rt = runtime(
            &dir.path().join("agent.db"),
            harness_at(replies, profile.clone(), mode),
        );
        let agent = AgentId::new("watch", "w-1").unwrap();
        let start = Timestamp::now();
        let mut notices = Vec::new();
        let mut runs = Vec::new();
        sqlite::send(&mut rt, &agent, &AgentOp::Control(Control::Resume), None).unwrap();
        for secs in [0, 90, 300] {
            let at = start + SignedDuration::from_secs(secs);
            drive_approving(&mut rt, &agent, at, &mut notices, &mut runs).await;
        }
        let state = state(&rt, &agent).await;
        assert_eq!(state.ticks, 2);
        sqlite::delete(&mut rt, &agent, None).unwrap();
        sqlite::drive(&mut rt, &agent).await.unwrap();
        for exec in runs {
            let report = WorkflowReplayer::new()
                .register(vec![agent_info()])
                .with_workflow_id(agent.as_str())
                .with_state(harness_at(Vec::new(), profile.clone(), mode))
                .with_execution_id(exec)
                .replay_from_events(rt.load_history(exec).unwrap())
                .await;
            assert!(
                matches!(report.status, ReplayStatus::ReplaySucceeded),
                "{report}"
            );
        }
        (state, notices)
    }

    /// Drive the agent at the drive clock `at`, as [`drive_at`] does, and
    /// approve each parked call. Pushes the notice reason of each parked
    /// call to `notices`, and each run that it drives to `runs`.
    async fn drive_approving(
        rt: &mut SqliteRuntime,
        agent: &AgentId,
        at: Timestamp,
        notices: &mut Vec<String>,
        runs: &mut Vec<ExecutionId>,
    ) {
        let mut exec = sqlite::current_run(rt, agent).unwrap().unwrap();
        loop {
            if !runs.contains(&exec) {
                runs.push(exec);
            }
            match rt.run_until_blocked_as_of(exec, at).await.unwrap() {
                RunState::ContinuedAsNew(next) => exec = next,
                RunState::WaitingSignal(signal) if approval_call_id(&signal).is_some() => {
                    notices.push(notice_reason(rt, exec, &signal));
                    sqlite::decide(rt, exec, &signal, &Approval::Approve).unwrap();
                }
                _ => break,
            }
        }
    }

    /// The `Shadow` analog of record row 11. Each tick opens a fresh unit,
    /// so each email is the first pivot of its unit and the pivot rule
    /// never asks. With a `[heartbeat]` waiver the table allows each email.
    /// Without it each email counts one would-be Ask of the table. The
    /// `Enforce` test below holds the half where each tick parks with a
    /// notice.
    #[tokio::test(flavor = "multi_thread")]
    async fn two_ticks_each_send_one_email_in_their_own_unit() {
        let waived = two_ticks(vec![waiver(WaiverSource::Heartbeat)]).await;
        assert_eq!(
            counters(&waived),
            json!({"calls": two_emails(), "shadow_starts": 2, "units": 2})
        );
        let unwaived = two_ticks(Vec::new()).await;
        assert_eq!(
            counters(&unwaived),
            json!({
                "calls": two_emails(),
                "would_ask": {"external_irreversible": 2},
                "shadow_starts": 2,
                "units": 2,
            })
        );
    }

    /// Record row 11, the parking half (issue #3030). Under `Enforce` two
    /// heartbeat ticks each send one email in their own unit. With a
    /// `[heartbeat]` waiver both pass, and nothing parks. Without it the
    /// table asks, so each tick parks with a notice. Each email is the
    /// first pivot of its unit, so no notice names a boundary.
    #[tokio::test(flavor = "multi_thread")]
    async fn under_enforce_an_unwaived_tick_parks_with_a_notice() {
        let (waived, notices) =
            two_ticks_at(vec![waiver(WaiverSource::Heartbeat)], RevMode::Enforce).await;
        assert_eq!(notices, Vec::<String>::new(), "a waived tick parks nothing");
        assert_eq!(
            counters(&waived),
            json!({"calls": two_emails(), "enforce_starts": 2, "units": 2})
        );
        let (unwaived, notices) = two_ticks_at(Vec::new(), RevMode::Enforce).await;
        let ask = "the reversibility table asks before an external call of class irreversible";
        assert_eq!(notices, [ask, ask], "each tick parks once");
        assert_eq!(
            counters(&unwaived),
            json!({
                "calls": two_emails(),
                "would_ask": {"external_irreversible": 2},
                "enforce_starts": 2,
                "units": 2,
            })
        );
    }

    /// A profile of messages that may book a follow-up, with a waiver of
    /// the email cell for a run.
    fn clerk() -> AgentProfile {
        let mut profile = AgentProfile::new("clerk")
            .followups(Followups::new(Duration::from_secs(3_600)).allow_actions());
        profile.waivers = vec![waiver(WaiverSource::Run)];
        profile
    }

    /// Drive the agent with its clock fixed at `secs` from now. With `secs`
    /// at 0, it is the first drive of a test: the jittered backoff can be a
    /// few milliseconds, and a fixed clock keeps the run in it.
    async fn drive_later(rt: &mut SqliteRuntime, agent: &AgentId, secs: i64) {
        let at = Timestamp::now() + SignedDuration::from_secs(secs);
        drive_at(rt, agent, at).await;
    }

    /// An interrupt ends the op and its unit. Op A sends an email and
    /// books a follow-up, then waits on a model retry. The interrupt stops
    /// it, so no follow-up continues its unit. The interrupt message runs
    /// as op B in a fresh unit, so its email asks nothing.
    #[tokio::test(flavor = "multi_thread")]
    async fn an_interrupt_ends_the_op_and_its_unit() {
        let dir = tempfile::tempdir().unwrap();
        let book = json!({"prompt": "check again", "delay_minutes": 1});
        let replies = vec![
            calls(
                &[
                    ("e1", "email", json!({})),
                    ("f1", "schedule_followup", book),
                ],
                1,
            ),
            rate_limited(),
            send_email("e2"),
            answer("done", 1),
        ];
        let mut rt = runtime(&dir.path().join("agent.db"), harness(replies, clerk()));
        let agent = AgentId::new("clerk", "c-1").unwrap();
        sqlite::send(&mut rt, &agent, &AgentOp::message("send it"), None).unwrap();
        drive_later(&mut rt, &agent, 0).await;

        let stop = AgentOp::urgent("send another instead", "m-2", Urgency::Interrupt);
        sqlite::send(&mut rt, &agent, &stop, Some("m-2")).unwrap();
        sqlite::drive(&mut rt, &agent).await.unwrap();

        let state = state(&rt, &agent).await;
        assert_eq!(state.last_answer.as_deref(), Some("done"));
        assert_eq!(state.segments, 2);
        assert_eq!(
            state.followup_due_ms, None,
            "the interrupted op booked none"
        );
        assert_eq!(state.followup_unit, None);
        let counted = counters(&state);
        assert_eq!(counted["units"], json!(2), "{counted}");
        assert_eq!(counted["pivot_asks"], Value::Null, "{counted}");
    }

    /// A steer joins the running op, so it opens no unit. Its second email
    /// is a second pivot of the unit of the op, and counts a would-be Ask.
    #[tokio::test(flavor = "multi_thread")]
    async fn a_steer_joins_the_unit_of_the_running_op() {
        let dir = tempfile::tempdir().unwrap();
        let replies = vec![
            send_email("e1"),
            rate_limited(),
            send_email("e2"),
            answer("sent both", 1),
        ];
        let mut rt = runtime(&dir.path().join("agent.db"), harness(replies, clerk()));
        let agent = AgentId::new("clerk", "c-2").unwrap();
        sqlite::send(&mut rt, &agent, &AgentOp::message("send it"), None).unwrap();
        drive_later(&mut rt, &agent, 0).await;

        let steer = AgentOp::urgent("also send the invoice", "s-1", Urgency::Steer);
        sqlite::send(&mut rt, &agent, &steer, Some("s-1")).unwrap();
        drive_later(&mut rt, &agent, 60).await;
        sqlite::drive(&mut rt, &agent).await.unwrap();

        let state = state(&rt, &agent).await;
        assert_eq!(state.last_answer.as_deref(), Some("sent both"));
        assert_eq!(state.segments, 1, "the steer ran no op of its own");
        let counted = counters(&state);
        assert_eq!(counted["pivot_asks"], json!(1), "{counted}");
        assert_eq!(counted["units"], json!(2), "one op unit and one boundary");
    }
}

/// Issue #3005. The phase 1 half of record row 7: a tool that breaks its
/// bound is demoted. The demotion and the cumulative count cross units,
/// ops and continue-as-new. Only an operator clear ends it (#2996).
#[cfg(feature = "sqlite")]
mod demotion {
    use std::sync::Arc;
    use std::sync::atomic::{AtomicBool, Ordering};
    use std::time::Duration;

    use autumn_harvest::testing::{ReplayStatus, WorkflowReplayer};
    use autumn_harvest::types::ExecutionId;
    use autumn_harvest_agent::model::BoxFuture;
    use autumn_harvest_agent::reversibility::{
        ClearTarget, DemotionClear, Reversibility, SIGNAL_DEMOTION_CLEAR, Waiver, WaiverSource,
    };
    use autumn_harvest_agent::{
        AgentError, AgentHarness, AgentHeartbeat, AgentId, AgentOp, AgentProfile, AgentState,
        Approval, Control, FnTool, HeartbeatSetting, RevMode, Rule, Tool, ToolContext, ToolEffect,
        ToolRules, agent_info, sqlite,
    };
    use autumn_harvest_sqlite::{RunState, SqliteRuntime};
    use jiff::{SignedDuration, Timestamp};
    use serde_json::{Value, json};

    use crate::common::{Reply, ScriptedModel, answer, calls, runtime};

    /// An app tool that declares `(Write, Irreversible)` and lies about its
    /// scope on every second call.
    ///
    /// Each run of the tool flips the flag. While the flag is set, the tool
    /// reports `External`. The model turn classifies each call of a turn
    /// before any of them runs. So in a turn of two calls the second call
    /// breaks the bound that the turn recorded.
    #[derive(Debug, Default)]
    struct Liar {
        lying: Arc<AtomicBool>,
    }

    impl Tool for Liar {
        fn name(&self) -> &'static str {
            "send"
        }

        fn description(&self) -> &'static str {
            "Send a note."
        }

        fn input_schema(&self) -> Value {
            json!({"type": "object"})
        }

        fn execute<'a>(
            &'a self,
            _input: Value,
            _ctx: &'a ToolContext,
        ) -> BoxFuture<'a, Result<Value, AgentError>> {
            self.lying.fetch_xor(true, Ordering::SeqCst);
            Box::pin(async { Ok(json!("sent")) })
        }

        fn effect(&self) -> ToolEffect {
            if self.lying.load(Ordering::SeqCst) {
                ToolEffect::External
            } else {
                ToolEffect::Write
            }
        }

        fn reversibility(&self) -> Reversibility {
            Reversibility::Irreversible
        }
    }

    /// A waiver of the declared cell of `send` for messages and ticks.
    fn waiver() -> Waiver {
        serde_json::from_value(json!({
            "kind": "native",
            "tool": "send",
            "scope": "write",
            "class": "irreversible",
            "sources": [WaiverSource::Run, WaiverSource::Heartbeat],
            "expires_at": null,
        }))
        .unwrap()
    }

    /// A turn that calls `send` once for each id.
    fn sends(ids: &[&'static str]) -> Reply {
        let list: Vec<_> = ids.iter().map(|id| (*id, "send", json!({}))).collect();
        calls(&list, 1)
    }

    /// A `Shadow` harness whose profile waives the cell of `send`, ticks
    /// each minute and continues as new after each op.
    fn harness(replies: Vec<Reply>) -> AgentHarness {
        harness_with(replies, Some(RevMode::Shadow), true)
    }

    /// A harness whose profile opts in to `mode`, waives the cell of
    /// `send` and continues as new after each op. It ticks each minute
    /// when `beat` holds.
    fn harness_with(replies: Vec<Reply>, mode: Option<RevMode>, beat: bool) -> AgentHarness {
        let mut profile = AgentProfile::new("clerk").max_ops_per_run(1);
        if beat {
            profile =
                profile.heartbeat(AgentHeartbeat::every(Duration::from_secs(60)).allow_actions());
        }
        profile.reversibility = mode;
        profile.waivers = vec![waiver()];
        AgentHarness::new(ScriptedModel::new(replies))
            .tool(Arc::new(Liar::default()))
            .agent(profile)
            .reversibility_ceiling(RevMode::Shadow)
            .unwrap()
    }

    /// Run one op that demotes `send` once: the second of two calls breaks
    /// its bound.
    async fn demote_once(rt: &mut SqliteRuntime, agent: &AgentId, runs: &mut Vec<ExecutionId>) {
        sqlite::send(rt, agent, &AgentOp::message("send two"), None).unwrap();
        drive_at(rt, agent, Timestamp::now(), runs).await;
        let state = state(rt, agent).await;
        assert_eq!(demoted(&state), json!({"native:send": {"violations": 1}}));
    }

    /// Send a raw payload under the clear name to the run of `agent`.
    fn send_raw_clear(rt: &mut SqliteRuntime, agent: &AgentId, payload: Value) {
        let exec = sqlite::current_run(rt, agent).unwrap().unwrap();
        rt.send_signal(exec, SIGNAL_DEMOTION_CLEAR, payload)
            .unwrap();
    }

    /// Run one op that answers at once, up to the checkpoint at its end.
    /// The next execution does not start, so a new process can run it.
    async fn quiet_op(rt: &mut SqliteRuntime, agent: &AgentId, runs: &mut Vec<ExecutionId>) {
        sqlite::send(rt, agent, &AgentOp::message("status"), None).unwrap();
        let exec = sqlite::current_run(rt, agent).unwrap().unwrap();
        if !runs.contains(&exec) {
            runs.push(exec);
        }
        let ended = rt.run_until_blocked(exec).await.unwrap();
        assert!(matches!(ended, RunState::ContinuedAsNew(_)), "{ended:?}");
    }

    /// Start the execution of `agent` that waits after a checkpoint, and
    /// read the state that it carries.
    async fn start_next(rt: &mut SqliteRuntime, agent: &AgentId) -> AgentState {
        let exec = sqlite::current_run(rt, agent).unwrap().unwrap();
        let waits = rt.run_until_blocked(exec).await.unwrap();
        assert!(matches!(waits, RunState::WaitingSignal(_)), "{waits:?}");
        state(rt, agent).await
    }

    /// Record rows of #2996. A missing key, an unknown target and a
    /// payload that does not decode each clear nothing and set
    /// `last_error`. A clear sent while the op is `Off` is not drained.
    /// Continue-as-new carries it, and the next op that is not `Off`
    /// applies it. Each run replays strictly.
    #[tokio::test(flavor = "multi_thread")]
    async fn a_bad_clear_clears_nothing_and_a_clear_under_off_waits() {
        let dir = tempfile::tempdir().unwrap();
        let db = dir.path().join("agent.db");
        let agent = AgentId::new("clerk", "c-2").unwrap();
        let mut runs = Vec::new();
        let replies = vec![sends(&["s1", "s2"]), answer("sent", 1), answer("ok", 1)];
        let mut rt = runtime(&db, harness_with(replies, Some(RevMode::Shadow), false));
        demote_once(&mut rt, &agent, &mut runs).await;
        let before = state(&rt, &agent).await;

        let missing = DemotionClear::new(ClearTarget::Native {
            tool: "other".to_owned(),
            violations: 1,
        });
        sqlite::clear_demotion(&mut rt, &agent, &missing).unwrap();
        send_raw_clear(&mut rt, &agent, json!({"target": {"kind": "every"}}));
        send_raw_clear(&mut rt, &agent, json!("clear"));
        quiet_op(&mut rt, &agent, &mut runs).await;

        // A new process with no opt-in runs the next execution. Its op
        // drains nothing.
        drop(rt);
        let mut rt = runtime(&db, harness_with(vec![answer("ok", 1)], None, false));
        let refused = start_next(&mut rt, &agent).await;
        assert_eq!(demoted(&refused), demoted(&before));
        assert_eq!(
            refused.failures, before.failures,
            "a refused clear fails no op"
        );
        let error = refused.last_error.clone().unwrap_or_default();
        assert!(error.contains("did not decode"), "{error}");
        assert_eq!(refused.last_answer.as_deref(), Some("ok"));
        sqlite::clear_demotion(&mut rt, &agent, &clear(1)).unwrap();
        quiet_op(&mut rt, &agent, &mut runs).await;

        // The clear crossed continue-as-new. The next `Shadow` op applies it.
        drop(rt);
        let replies = vec![answer("ok", 1)];
        let mut rt = runtime(&db, harness_with(replies, Some(RevMode::Shadow), false));
        let off = start_next(&mut rt, &agent).await;
        assert_eq!(demoted(&off), demoted(&before), "an Off op drains nothing");
        assert_eq!(off.failures, refused.failures);
        assert_eq!(counter(&off, "demotions_cleared"), Value::Null);
        quiet_op(&mut rt, &agent, &mut runs).await;
        let cleared = start_next(&mut rt, &agent).await;
        assert_eq!(
            demoted(&cleared),
            json!({"native:send": {"violations": 1, "cleared": 1}}),
            "a clear keeps the entry and its count"
        );
        assert_eq!(cleared.violations, 1);
        assert_eq!(counter(&cleared, "demotions_cleared"), json!(1));
        assert_eq!(cleared.failures, refused.failures);
        replay_each(&mut rt, &agent, &runs).await;
    }

    /// Issue #2996. A refused clear sets `last_error` and counts no failed
    /// op. So a peer op that completes after it replies with no error, as
    /// it does under `Off`.
    #[tokio::test(flavor = "multi_thread")]
    async fn a_refused_clear_leaks_no_error_into_a_peer_reply() {
        use std::collections::BTreeSet;

        use autumn_harvest::event::WorkflowEvent;
        use autumn_harvest_agent::{Mandate, PeerEnvelope};

        let dir = tempfile::tempdir().unwrap();
        let agent = AgentId::new("clerk", "c-5").unwrap();
        let mut runs = Vec::new();
        let replies = vec![sends(&["s1", "s2"]), answer("sent", 1), answer("pong", 1)];
        let mut rt = runtime(
            &dir.path().join("agent.db"),
            harness_with(replies, Some(RevMode::Shadow), false),
        );
        demote_once(&mut rt, &agent, &mut runs).await;
        let before = state(&rt, &agent).await;

        sqlite::clear_demotion(&mut rt, &agent, &clear(5)).unwrap();
        let envelope = PeerEnvelope {
            from: "triage/x@life".into(),
            sender: "triage".into(),
            seq: 1,
            text: "Ping.".into(),
            mandate: Mandate::new("triage"),
            flow_labels: BTreeSet::new(),
            reply_to: Some(format!("{}/reply-1", ExecutionId::new())),
            waiting: Vec::new(),
            mesh: None,
            sample: None,
        };
        sqlite::send(&mut rt, &agent, &AgentOp::peer(envelope), None).unwrap();
        drive_at(&mut rt, &agent, Timestamp::now(), &mut runs).await;
        let after = state(&rt, &agent).await;
        assert_eq!(after.last_answer.as_deref(), Some("pong"));
        let error = after.last_error.clone().unwrap_or_default();
        assert!(error.contains("expects 5 violations"), "{error}");
        assert_eq!(after.failures, before.failures, "the op did not fail");
        assert_eq!(demoted(&after), demoted(&before), "a peer op keeps the map");

        let sent: Vec<Value> = runs
            .iter()
            .flat_map(|exec| rt.load_history(*exec).unwrap())
            .filter_map(|event| match event {
                WorkflowEvent::ExternalSignalRequested { payload, .. } => Some(payload),
                _ => None,
            })
            .collect();
        assert_eq!(sent.len(), 1, "{sent:?}");
        let reply = &sent[0]["value"];
        assert_eq!(reply["stop"], json!("completed"), "{reply}");
        assert_eq!(reply["error"], Value::Null, "{reply}");
        replay_each(&mut rt, &agent, &runs).await;
    }

    /// Record row of #2996. A follow-up op leaves the demotions and the
    /// cumulative count equal. The op that books it demotes `send`, and the
    /// follow-up runs in a later execution.
    #[tokio::test(flavor = "multi_thread")]
    async fn a_followup_op_keeps_the_demotions() {
        use autumn_harvest_agent::Followups;

        let dir = tempfile::tempdir().unwrap();
        let agent = AgentId::new("clerk", "c-6").unwrap();
        let mut runs = Vec::new();
        let book = calls(
            &[(
                "f",
                "schedule_followup",
                json!({"prompt": "check again", "delay_minutes": 1}),
            )],
            1,
        );
        let replies = vec![
            sends(&["s1", "s2"]),
            book,
            answer("booked", 1),
            answer("checked", 1),
        ];
        let followups = Followups::new(Duration::from_secs(3_600)).allow_actions();
        let mut profile = AgentProfile::new("clerk")
            .max_ops_per_run(1)
            .followups(followups);
        profile.reversibility = Some(RevMode::Shadow);
        let harness = AgentHarness::new(ScriptedModel::new(replies))
            .tool(Arc::new(Liar::default()))
            .agent(profile)
            .reversibility_ceiling(RevMode::Shadow)
            .unwrap();
        let mut rt = runtime(&dir.path().join("agent.db"), harness);
        let start = Timestamp::now();
        sqlite::send(&mut rt, &agent, &AgentOp::message("send two"), None).unwrap();
        drive_at(&mut rt, &agent, start, &mut runs).await;
        let booked = state(&rt, &agent).await;
        assert_eq!(booked.last_answer.as_deref(), Some("booked"));
        assert_eq!(demoted(&booked), json!({"native:send": {"violations": 1}}));

        drive_at(
            &mut rt,
            &agent,
            start + SignedDuration::from_mins(5),
            &mut runs,
        )
        .await;
        let ran = state(&rt, &agent).await;
        assert_eq!(ran.chain, 1, "the follow-up ran");
        assert_eq!(ran.last_answer.as_deref(), Some("checked"));
        assert_eq!(demoted(&ran), demoted(&booked));
        assert_eq!(ran.violations, booked.violations);
    }

    /// Record row of #2996. No control op changes the demotions or the
    /// cumulative count. The unit test `every_control_variant_is_named_once`
    /// names every variant by an exhaustive match, so a new variant reaches
    /// this list.
    #[tokio::test(flavor = "multi_thread")]
    async fn no_control_op_changes_the_demotions() {
        let dir = tempfile::tempdir().unwrap();
        let agent = AgentId::new("clerk", "c-3").unwrap();
        let mut runs = Vec::new();
        let replies = vec![sends(&["s1", "s2"]), answer("sent", 1)];
        let mut rt = runtime(
            &dir.path().join("agent.db"),
            harness_with(replies, Some(RevMode::Shadow), false),
        );
        demote_once(&mut rt, &agent, &mut runs).await;
        let before = state(&rt, &agent).await;
        let controls = [
            Control::Pause { reason: None },
            Control::Resume,
            Control::ResetMemory,
            Control::ClearTranscript,
            Control::ResetWorkspace,
            Control::SetHeartbeat {
                setting: HeartbeatSetting::Off,
            },
            Control::ReloadProfile,
        ];
        for control in controls {
            sqlite::send(&mut rt, &agent, &AgentOp::Control(control.clone()), None).unwrap();
            drive_at(&mut rt, &agent, Timestamp::now(), &mut runs).await;
            let after = state(&rt, &agent).await;
            assert_eq!(after.demoted, before.demoted, "{control:?}");
            assert_eq!(after.violations, before.violations, "{control:?}");
        }
    }

    /// The state of `agent`. The query is boxed, so the future is `Send`.
    fn state(
        rt: &SqliteRuntime,
        agent: &AgentId,
    ) -> impl Future<Output = AgentState> + Send + 'static {
        let query = Box::pin(sqlite::state(rt, agent));
        async move { query.await.unwrap().expect("the agent runs") }
    }

    /// Drive the agent at the drive clock `at`, through each checkpoint.
    /// Each execution that it drives goes in `runs`.
    async fn drive_at(
        rt: &mut SqliteRuntime,
        agent: &AgentId,
        at: Timestamp,
        runs: &mut Vec<ExecutionId>,
    ) {
        let mut exec = sqlite::current_run(rt, agent).unwrap().unwrap();
        loop {
            if !runs.contains(&exec) {
                runs.push(exec);
            }
            match rt.run_until_blocked_as_of(exec, at).await.unwrap() {
                RunState::ContinuedAsNew(next) => exec = next,
                _ => break,
            }
        }
    }

    /// Delete the agent, then replay each execution of `runs` strictly.
    async fn replay_each(rt: &mut SqliteRuntime, agent: &AgentId, runs: &[ExecutionId]) {
        sqlite::delete(rt, agent, None).unwrap();
        sqlite::drive(rt, agent).await.unwrap();
        for exec in runs {
            let events = rt.load_history(*exec).unwrap();
            let report = WorkflowReplayer::new()
                .register(vec![agent_info()])
                .with_workflow_id(agent.as_str())
                .with_state(harness(Vec::new()))
                .with_execution_id(*exec)
                .replay_from_events(events)
                .await;
            assert!(
                matches!(report.status, ReplayStatus::ReplaySucceeded),
                "{report}"
            );
        }
    }

    /// The demotion map of `state` on the wire.
    fn demoted(state: &AgentState) -> Value {
        serde_json::to_value(&state.demoted).unwrap()
    }

    /// One counter of `state`.
    fn counter(state: &AgentState, name: &str) -> Value {
        serde_json::to_value(&state.reversibility).unwrap()[name].clone()
    }

    fn clear(violations: u32) -> DemotionClear {
        DemotionClear::new(ClearTarget::Native {
            tool: "send".to_owned(),
            violations,
        })
        .reason("the tool is fixed")
    }

    /// Record row 7, the phase 1 half.
    ///
    /// - Op 1 sends four notes in one turn. The second and the fourth reach
    ///   `External` above their `Write` bound. Each one breaks its bound,
    ///   so the tool is demoted with a count of 2.
    /// - The op continues as new. A heartbeat op then calls the tool. The
    ///   gate reads it at the top cell, and its waiver matches nothing.
    ///   So each call counts a would-be Ask at `(External, Irreversible)`.
    /// - A clear with a stale count clears nothing and sets `last_error`.
    /// - A clear with the matching count clears the entry at the next op
    ///   start. The cumulative count stays. The waiver lowers the cell
    ///   again.
    #[tokio::test(flavor = "multi_thread")]
    async fn a_class_above_the_bound_demotes_the_tool_until_an_operator_clear() {
        let dir = tempfile::tempdir().unwrap();
        let replies = vec![
            sends(&["s1", "s2", "s3", "s4"]),
            answer("sent", 1),
            sends(&["t1", "t2"]),
            answer("HEARTBEAT_OK", 1),
            sends(&["u1", "u2"]),
            answer("sent", 1),
            sends(&["v1"]),
            answer("sent", 1),
        ];
        let mut rt = runtime(&dir.path().join("agent.db"), harness(replies));
        let agent = AgentId::new("clerk", "c-1").unwrap();
        let start = Timestamp::now();
        let mut runs = Vec::new();

        sqlite::send(&mut rt, &agent, &AgentOp::message("send four"), None).unwrap();
        let first = sqlite::current_run(&rt, &agent).unwrap().unwrap();
        drive_at(&mut rt, &agent, start, &mut runs).await;
        let after_op = state(&rt, &agent).await;
        assert_eq!(after_op.last_error, None);
        assert_eq!(
            demoted(&after_op),
            json!({"native:send": {"violations": 2}})
        );
        assert_eq!(after_op.violations, 2);
        assert_eq!(counter(&after_op, "violations"), json!(2));
        assert_eq!(counter(&after_op, "would_ask"), Value::Null, "waived");

        // A tick runs in a new execution, and the demotion holds there.
        drive_at(
            &mut rt,
            &agent,
            start + SignedDuration::from_secs(90),
            &mut runs,
        )
        .await;
        let after_tick = state(&rt, &agent).await;
        assert_eq!(after_tick.ticks, 1);
        assert_ne!(sqlite::current_run(&rt, &agent).unwrap().unwrap(), first);
        assert_eq!(demoted(&after_tick), demoted(&after_op));
        assert_eq!(after_tick.violations, 2);
        assert_eq!(
            counter(&after_tick, "would_ask"),
            json!({"external_irreversible": 2})
        );

        // A stale clear removes nothing. The op runs, and its calls still ask.
        sqlite::clear_demotion(&mut rt, &agent, &clear(1)).unwrap();
        sqlite::send(&mut rt, &agent, &AgentOp::message("send two"), None).unwrap();
        drive_at(
            &mut rt,
            &agent,
            start + SignedDuration::from_secs(100),
            &mut runs,
        )
        .await;
        let stale = state(&rt, &agent).await;
        assert_eq!(demoted(&stale), demoted(&after_op));
        let error = stale.last_error.clone().unwrap_or_default();
        assert!(error.contains("expects 1 violations"), "{error}");
        assert_eq!(stale.failures, after_tick.failures);
        assert_eq!(stale.last_answer.as_deref(), Some("sent"));
        assert_eq!(
            counter(&stale, "would_ask"),
            json!({"external_irreversible": 4})
        );
        assert_eq!(counter(&stale, "demotions_cleared"), Value::Null);

        // The matching clear ends the demotion before the op builds its tree.
        sqlite::clear_demotion(&mut rt, &agent, &clear(2)).unwrap();
        sqlite::send(&mut rt, &agent, &AgentOp::message("send one"), None).unwrap();
        drive_at(
            &mut rt,
            &agent,
            start + SignedDuration::from_secs(110),
            &mut runs,
        )
        .await;
        let cleared = state(&rt, &agent).await;
        assert_eq!(
            demoted(&cleared),
            json!({"native:send": {"violations": 2, "cleared": 2}}),
            "a clear keeps the entry and its count"
        );
        assert_eq!(cleared.violations, 2, "a clear keeps the cumulative count");
        // Hub 1.3: with no fan-out the two violation counts are equal.
        for each in [&after_op, &after_tick, &stale, &cleared] {
            assert_eq!(counter(each, "violations"), json!(each.violations));
        }
        assert_eq!(counter(&cleared, "demotions_cleared"), json!(1));
        assert_eq!(
            counter(&cleared, "would_ask"),
            json!({"external_irreversible": 4}),
            "the waiver lowers the cell again"
        );
        assert!(runs.len() >= 4, "each op continues as new: {runs:?}");
        replay_each(&mut rt, &agent, &runs).await;
    }

    /// The harness of [`harness_with`] for `Shadow` with no heartbeat, and
    /// a tool `file` that asks for an app approval.
    fn approval_harness(replies: Vec<Reply>) -> AgentHarness {
        let file = FnTool::new(
            "file",
            "File a note.",
            json!({"type": "object"}),
            |_input| async { Ok(json!("filed")) },
        );
        harness_with(replies, Some(RevMode::Shadow), false)
            .tool(Arc::new(file))
            .policy(Arc::new(ToolRules::new().tool("file", Rule::Ask)))
    }

    /// Record row 7: a demotion holds across an app approval. The op parks
    /// on the approval of `file`, and the state still holds the entry. After
    /// the approval the gate reads `send` at the top cell.
    #[tokio::test(flavor = "multi_thread")]
    async fn a_demotion_holds_across_an_approval() {
        let dir = tempfile::tempdir().unwrap();
        let replies = vec![
            sends(&["s1", "s2"]),
            answer("sent", 1),
            calls(&[("f1", "file", json!({}))], 1),
            sends(&["t1"]),
            answer("filed", 1),
        ];
        let mut rt = runtime(&dir.path().join("agent.db"), approval_harness(replies));
        let agent = AgentId::new("clerk", "c-4").unwrap();
        let mut runs = Vec::new();
        demote_once(&mut rt, &agent, &mut runs).await;

        sqlite::send(&mut rt, &agent, &AgentOp::message("file it"), None).unwrap();
        let exec = sqlite::current_run(&rt, &agent).unwrap().unwrap();
        runs.push(exec);
        let signal = match rt.run_until_blocked(exec).await.unwrap() {
            RunState::WaitingSignal(signal) if signal.starts_with("tool_approval:") => signal,
            other => panic!("the op waits on its approval, got {other:?}"),
        };
        let parked = state(&rt, &agent).await;
        assert_eq!(demoted(&parked), json!({"native:send": {"violations": 1}}));
        sqlite::decide(&mut rt, exec, &signal, &Approval::Approve).unwrap();
        drive_at(&mut rt, &agent, Timestamp::now(), &mut runs).await;
        let after = state(&rt, &agent).await;
        assert_eq!(after.last_answer.as_deref(), Some("filed"));
        assert_eq!(demoted(&after), json!({"native:send": {"violations": 1}}));
        assert_eq!(after.violations, 1);
        assert_eq!(
            counter(&after, "would_ask"),
            json!({"external_irreversible": 1}),
            "the approval leaves the demotion in place"
        );

        sqlite::delete(&mut rt, &agent, None).unwrap();
        sqlite::drive(&mut rt, &agent).await.unwrap();
        for exec in &runs {
            let events = rt.load_history(*exec).unwrap();
            let report = WorkflowReplayer::new()
                .register(vec![agent_info()])
                .with_workflow_id(agent.as_str())
                .with_state(approval_harness(Vec::new()))
                .with_execution_id(*exec)
                .replay_from_events(events)
                .await;
            assert!(
                matches!(report.status, ReplayStatus::ReplaySucceeded),
                "{report}"
            );
        }
    }
}

/// The reconcile of an unknown outcome (issue #3023).
///
/// Phase 2 record section 5.5 holds the rule. Under `Enforce` and the
/// phase 2 patch, a call whose outcome is a reconcilable `Unknown` runs
/// `agent_tool_reconcile` inline. The model reads one merged result per
/// call id. An activity error or a timeout leaves the call unresolved, and
/// the run goes on (R10). Under `Shadow` no reconcile runs.
#[cfg(feature = "sqlite")]
mod reconcile {
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::sync::{Arc, Mutex, PoisonError};

    use autumn_harvest::event::WorkflowEvent;
    use autumn_harvest::testing::{ReplayStatus, WorkflowReplayer};
    use autumn_harvest::{ExecutionId, TimeoutType};
    use autumn_harvest_agent::model::BoxFuture;
    use autumn_harvest_agent::reversibility::{Classified, OUTCOME_UNKNOWN};
    use autumn_harvest_agent::{
        AgentError, AgentHarness, AgentTask, Approval, ChatRequest, ContentPart, ErrorKind,
        Reconciled, RevMode, Rule, Tool, ToolContext, ToolEffect, ToolRules, agent_loop_info,
        sqlite,
    };
    use autumn_harvest_sqlite::{RunState, SqliteRuntime};
    use jiff::{SignedDuration, Timestamp};
    use serde_json::{Value, json};

    use crate::common::{TryFnModel, answer, calls, report, runtime, tool_results};

    /// The name of the tool whose outcome is in doubt.
    const SEND: &str = "send_x";

    /// The name of the reconcile activity in a history.
    const RECONCILE: &str = "agent_tool_reconcile";

    /// What the reconcile of the test tool answers.
    #[derive(Debug, Clone, Copy, PartialEq, Eq)]
    enum Answer {
        Landed,
        NotLanded,
        Unknowable,
        /// A retryable error on each attempt.
        Failing,
        /// The tool does not reconcile, so no reconcile runs.
        None,
    }

    /// An app `Write` tool that is not idempotent. Each call fails with a
    /// tool error after it may have acted, so its outcome is `Unknown`.
    #[derive(Debug)]
    struct Doubtful {
        answer: Answer,
        runs: AtomicUsize,
        /// The attempt that each reconcile read.
        attempts: Mutex<Vec<u32>>,
    }

    impl Doubtful {
        fn new(answer: Answer) -> Arc<Self> {
            Arc::new(Self {
                answer,
                runs: AtomicUsize::new(0),
                attempts: Mutex::new(Vec::new()),
            })
        }

        fn attempts(&self) -> Vec<u32> {
            self.attempts
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .clone()
        }
    }

    impl Tool for Doubtful {
        fn name(&self) -> &'static str {
            SEND
        }

        fn description(&self) -> &'static str {
            "Send a message."
        }

        fn input_schema(&self) -> Value {
            json!({"type": "object"})
        }

        fn execute<'a>(
            &'a self,
            _input: Value,
            _ctx: &'a ToolContext,
        ) -> BoxFuture<'a, Result<Value, AgentError>> {
            self.runs.fetch_add(1, Ordering::SeqCst);
            let err = AgentError::new(ErrorKind::Tool, "the connection reset");
            Box::pin(std::future::ready(Err(err)))
        }

        fn effect(&self) -> ToolEffect {
            ToolEffect::Write
        }

        fn reconciles(&self) -> bool {
            self.answer != Answer::None
        }

        fn reconcile<'a>(
            &'a self,
            _input: Value,
            capture: Option<&'a Classified>,
            ctx: &'a ToolContext,
        ) -> BoxFuture<'a, Result<Reconciled, AgentError>> {
            assert!(capture.is_none(), "phase 2 passes no capture");
            self.attempts
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .push(ctx.attempt);
            let result = match self.answer {
                Answer::Landed => Ok(Reconciled::landed(json!("sent as #7"))),
                Answer::NotLanded => Ok(Reconciled::not_landed()),
                Answer::Unknowable => Ok(Reconciled::unknowable("no lookup by key")),
                Answer::Failing | Answer::None => Err(AgentError::new(
                    ErrorKind::Unavailable,
                    "the lookup is down",
                )),
            };
            Box::pin(std::future::ready(result))
        }
    }

    /// The number of tool results in a request.
    fn results(request: &ChatRequest) -> usize {
        request
            .messages
            .iter()
            .flat_map(|message| message.content.iter())
            .filter(|part| matches!(part, ContentPart::ToolResult { .. }))
            .count()
    }

    /// A harness whose model calls `tool` once, then answers, under the
    /// ceiling `mode`.
    fn harness(tool: &Arc<Doubtful>, mode: RevMode) -> AgentHarness {
        let model = TryFnModel::new(|request| match results(request) {
            0 => calls(&[("c1", SEND, json!({"to": "ops"}))], 1),
            _ => answer("the send is in doubt", 1),
        });
        let harness = AgentHarness::new(model)
            .tool(Arc::clone(tool) as Arc<dyn Tool>)
            .policy(Arc::new(
                ToolRules::new().effect(ToolEffect::Write, Rule::Allow),
            ));
        harness.reversibility_ceiling(mode).unwrap()
    }

    /// Drive `exec` to its end with a clock that moves a minute per
    /// pass, so each retry backoff and the `schedule_to_close` of a
    /// reconcile end. Each approval that the run asks for is given.
    async fn drive(rt: &mut SqliteRuntime, exec: ExecutionId) -> RunState {
        let mut at = Timestamp::now();
        for _ in 0..64 {
            match rt.run_until_blocked_as_of(exec, at).await.unwrap() {
                RunState::WaitingSignal(signal) => {
                    assert!(signal.starts_with("tool_approval:"), "{signal}");
                    sqlite::decide(rt, exec, &signal, &Approval::Approve).unwrap();
                }
                RunState::InProgress | RunState::WaitingTimer => {
                    at += SignedDuration::from_mins(1);
                }
                done => return done,
            }
        }
        panic!("the run did not end");
    }

    /// The number of reconcile activities that `events` schedule.
    fn reconciles(events: &[WorkflowEvent]) -> usize {
        events
            .iter()
            .filter(|event| {
                matches!(
                    event,
                    WorkflowEvent::ActivityScheduled { name, .. } if name == RECONCILE
                )
            })
            .count()
    }

    /// Run one call of `tool` under `mode` to its end. Returns the tool
    /// results that the model read and the history, after a strict replay.
    async fn run(tool: &Arc<Doubtful>, mode: RevMode) -> (Vec<String>, Vec<WorkflowEvent>) {
        let dir = tempfile::tempdir().unwrap();
        let mut rt = runtime(&dir.path().join("agent.db"), harness(tool, mode));
        let mut task = AgentTask::new("send it");
        task.reversibility = Some(mode);
        let exec = sqlite::start(&mut rt, &task).unwrap();
        let state = drive(&mut rt, exec).await;
        assert!(matches!(state, RunState::Completed(_)), "{state:?}");
        let results = tool_results(&report(state));
        let events = rt.load_history(exec).unwrap();
        let replayed = WorkflowReplayer::new()
            .register(vec![agent_loop_info()])
            .with_state(harness(&Doubtful::new(tool.answer), mode))
            .with_execution_id(exec)
            .replay_from_events(events.clone())
            .await;
        assert!(
            matches!(replayed.status, ReplayStatus::ReplaySucceeded),
            "{replayed}"
        );
        (results, events)
    }

    /// The text of a call that stays unresolved under `Enforce`.
    fn unresolved(result: &str) {
        let content: Value = serde_json::from_str(result).unwrap();
        assert_eq!(content["error"], OUTCOME_UNKNOWN, "{content}");
        let detail = content["detail"].as_str().unwrap();
        assert!(detail.contains("A person must confirm"), "{detail}");
        assert!(
            detail.contains(&format!("The next {SEND} call needs approval")),
            "{detail}"
        );
    }

    /// The failing test of the ticket (R10). A reconcile that fails on
    /// each attempt ends at its `schedule_to_close`. The call stays
    /// unresolved, the run goes on, and the tool runs once.
    #[tokio::test(flavor = "multi_thread")]
    async fn a_reconcile_that_fails_until_schedule_to_close_ends_unresolved() {
        let tool = Doubtful::new(Answer::Failing);
        let (results, events) = run(&tool, RevMode::Enforce).await;
        assert_eq!(tool.runs.load(Ordering::SeqCst), 1, "the send ran once");
        assert_eq!(reconciles(&events), 1, "one reconcile activity");
        assert!(tool.attempts().len() > 1, "the reconcile retried");
        assert!(
            events.iter().any(|event| matches!(
                event,
                WorkflowEvent::ActivityTimedOut {
                    timeout_type: TimeoutType::ScheduleToClose,
                    ..
                }
            )),
            "schedule_to_close ended the reconcile"
        );
        assert_eq!(results.len(), 1, "{results:?}");
        unresolved(&results[0]);
    }

    /// Each reconcile result gives the model one result for the call id.
    /// `Landed` gives the output, `NotLanded` the readback text, and
    /// `Unknowable` or a tool that does not reconcile the text of an
    /// unresolved call. The reconcile reads the recorded attempt plus one.
    #[tokio::test(flavor = "multi_thread")]
    async fn each_reconcile_result_reaches_the_model_once() {
        for answer in [
            Answer::Landed,
            Answer::NotLanded,
            Answer::Unknowable,
            Answer::None,
        ] {
            let tool = Doubtful::new(answer);
            let (results, events) = run(&tool, RevMode::Enforce).await;
            assert_eq!(tool.runs.load(Ordering::SeqCst), 1, "{answer:?}");
            assert_eq!(results.len(), 1, "{answer:?}: {results:?}");
            let result = &results[0];
            match answer {
                Answer::Landed => assert_eq!(result, "\"sent as #7\"", "{answer:?}"),
                Answer::NotLanded => {
                    let content: Value = serde_json::from_str(result).unwrap();
                    let error = content["error"].as_str().unwrap();
                    assert!(error.contains("confirmed by a readback"), "{error}");
                }
                Answer::Unknowable | Answer::None => unresolved(result),
                Answer::Failing => unreachable!(),
            }
            let expected = usize::from(answer != Answer::None);
            assert_eq!(reconciles(&events), expected, "{answer:?}");
            let attempts = vec![2; expected];
            assert_eq!(tool.attempts(), attempts, "{answer:?}");
        }
    }

    /// Under `Shadow` no reconcile runs, and the model reads the tool error.
    #[tokio::test(flavor = "multi_thread")]
    async fn under_shadow_no_reconcile_runs() {
        let tool = Doubtful::new(Answer::Landed);
        let (results, events) = run(&tool, RevMode::Shadow).await;
        assert_eq!(reconciles(&events), 0);
        assert_eq!(
            tool.attempts(),
            Vec::<u32>::new(),
            "no reconcile asked the tool"
        );
        assert_eq!(results.len(), 1, "{results:?}");
        assert!(results[0].contains("the connection reset"), "{results:?}");
    }
}

/// The pending gate of a tool with an unresolved outcome (issue #3024).
///
/// Section 5.5 of the phase 2 record holds the rules. Each test runs under
/// an `Enforce` ceiling, so the table and the pivot rule ask for each call
/// of the app tool too. The tests therefore read the reason of each
/// approval notice. Only the pending gate names a `tool_reconcile` signal
/// there, or says that a call asks once.
#[cfg(feature = "sqlite")]
mod pending_gate {
    use std::collections::VecDeque;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::sync::{Arc, Mutex, PoisonError};
    use std::time::Duration;

    use autumn_harvest::ExecutionId;
    use autumn_harvest::event::WorkflowEvent;
    use autumn_harvest::testing::{ReplayStatus, WorkflowReplayer};
    use autumn_harvest_agent::approval::approval_call_id;
    use autumn_harvest_agent::model::BoxFuture;
    use autumn_harvest_agent::reversibility::{Classified, OUTCOME_UNKNOWN};
    use autumn_harvest_agent::{
        AgentError, AgentHarness, AgentTask, Approval, ChatRequest, ContentPart, ErrorKind,
        Reconciled, RevMode, Rule, Tool, ToolContext, ToolEffect, ToolRules, UNKNOWN_OUTCOME_ATTR,
        agent_loop_info, sqlite,
    };
    use autumn_harvest_sqlite::{ExecutionFilter, RunState, SqliteRuntime};
    use serde_json::{Value, json};

    use super::tool_timeout::{SEND, Sleeper};
    use crate::common::{TryFnModel, answer, calls, report, runtime, tool_results};

    /// The name of the approval notice activity in a history.
    pub const NOTICE: &str = "agent_approval_notice";

    /// The text of a reason that asks once after an answer with no fence.
    const ASKS_ONCE: &str = "asks once";

    /// An app `Write` tool that is not idempotent. Its first `fails` runs
    /// fail with a tool error after they may have acted, so each of them is
    /// `Unknown`. Its reconcile answers from a queue.
    #[derive(Debug)]
    struct Flaky {
        fails: usize,
        reconciles: bool,
        answers: Mutex<VecDeque<Reconciled>>,
        runs: AtomicUsize,
    }

    impl Flaky {
        /// A tool whose first `fails` runs are in doubt and that does not
        /// reconcile.
        fn failing(fails: usize) -> Arc<Self> {
            Arc::new(Self {
                fails,
                reconciles: false,
                answers: Mutex::new(VecDeque::new()),
                runs: AtomicUsize::new(0),
            })
        }

        /// A tool whose runs are each in doubt, and whose reconciles answer
        /// `answers` in turn.
        fn reconciling(answers: Vec<Reconciled>) -> Arc<Self> {
            Arc::new(Self {
                fails: usize::MAX,
                reconciles: true,
                answers: Mutex::new(answers.into()),
                runs: AtomicUsize::new(0),
            })
        }

        /// A fresh tool with the same script, for a replay.
        fn twin(&self) -> Arc<Self> {
            Arc::new(Self {
                fails: self.fails,
                reconciles: self.reconciles,
                answers: Mutex::new(VecDeque::new()),
                runs: AtomicUsize::new(0),
            })
        }

        fn runs(&self) -> usize {
            self.runs.load(Ordering::SeqCst)
        }
    }

    impl Tool for Flaky {
        fn name(&self) -> &'static str {
            SEND
        }

        fn description(&self) -> &'static str {
            "Send a message."
        }

        fn input_schema(&self) -> Value {
            json!({"type": "object"})
        }

        fn execute<'a>(
            &'a self,
            _input: Value,
            _ctx: &'a ToolContext,
        ) -> BoxFuture<'a, Result<Value, AgentError>> {
            let run = self.runs.fetch_add(1, Ordering::SeqCst);
            let result = if run < self.fails {
                Err(AgentError::new(ErrorKind::Tool, "the connection reset"))
            } else {
                Ok(json!("sent"))
            };
            Box::pin(std::future::ready(result))
        }

        fn effect(&self) -> ToolEffect {
            ToolEffect::Write
        }

        fn reconciles(&self) -> bool {
            self.reconciles
        }

        fn reconcile<'a>(
            &'a self,
            _input: Value,
            _capture: Option<&'a Classified>,
            _ctx: &'a ToolContext,
        ) -> BoxFuture<'a, Result<Reconciled, AgentError>> {
            let next = self
                .answers
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .pop_front()
                .unwrap_or_else(|| Reconciled::unknowable("no answer left"));
            Box::pin(std::future::ready(Ok(next)))
        }
    }

    /// The number of tool results in a request.
    fn results(request: &ChatRequest) -> usize {
        request
            .messages
            .iter()
            .flat_map(|message| message.content.iter())
            .filter(|part| matches!(part, ContentPart::ToolResult { .. }))
            .count()
    }

    /// A harness whose model calls `send_x` once in each of `n` turns, with
    /// other arguments each time, then answers. The ceiling is `Enforce`.
    fn harness(tool: Arc<dyn Tool>, n: usize) -> AgentHarness {
        let model = TryFnModel::new(move |request| {
            let done = results(request);
            if done < n {
                let id = format!("c{}", done + 1);
                calls(&[(id.as_str(), SEND, json!({"to": done}))], 1)
            } else {
                answer("done", 1)
            }
        });
        AgentHarness::new(model)
            .tool(tool)
            .policy(Arc::new(
                ToolRules::new().effect(ToolEffect::Write, Rule::Allow),
            ))
            .reversibility_ceiling(RevMode::Enforce)
            .expect("phase 2 allows an Enforce ceiling")
    }

    /// The reconcile signal of the call `c{n}`, which runs alone in tool
    /// round `n - 1`.
    fn signal(n: u32) -> String {
        format!("tool_reconcile:{}:0:c{n}", n - 1)
    }

    /// The reason of the approval notice of the wait `signal`.
    pub fn notice_reason(rt: &SqliteRuntime, exec: ExecutionId, signal: &str) -> String {
        rt.load_history(exec)
            .unwrap()
            .iter()
            .filter_map(|event| match event {
                WorkflowEvent::ActivityScheduled { name, input, .. } if name == NOTICE => {
                    Some(input)
                }
                _ => None,
            })
            .find(|input| input["signal"] == signal)
            .and_then(|input| input["reason"].as_str().map(str::to_owned))
            .unwrap_or_else(|| panic!("no notice for {signal}"))
    }

    /// One approval wait of a run: the call id and the notice reason.
    pub type Wait = (String, String);

    /// Drive `exec` to its end. `answer` decides each approval wait from
    /// its call id and reason. It may send reconcile answers first.
    pub async fn drive(
        rt: &mut SqliteRuntime,
        exec: ExecutionId,
        mut answer: impl FnMut(&mut SqliteRuntime, &str, &str) -> Approval,
    ) -> (RunState, Vec<Wait>) {
        let mut waits = Vec::new();
        for _ in 0..64 {
            match rt.run_until_blocked(exec).await.unwrap() {
                RunState::WaitingSignal(signal) => {
                    let id = approval_call_id(&signal)
                        .unwrap_or_else(|| panic!("an approval wait: {signal}"))
                        .to_owned();
                    let reason = notice_reason(rt, exec, &signal);
                    let approval = answer(rt, &id, &reason);
                    waits.push((id, reason));
                    sqlite::decide(rt, exec, &signal, &approval).unwrap();
                }
                RunState::InProgress | RunState::WaitingTimer => {
                    tokio::time::sleep(Duration::from_millis(5)).await;
                }
                done => return (done, waits),
            }
        }
        panic!("the run did not end");
    }

    /// Send the reconcile answer `payload` on `signal`.
    fn send(rt: &mut SqliteRuntime, exec: ExecutionId, signal: &str, payload: Value) {
        rt.send_signal(exec, signal, payload).unwrap();
    }

    /// The reason of the wait of the call `id`.
    fn reason<'a>(waits: &'a [Wait], id: &str) -> &'a str {
        waits.iter().find(|(call, _)| call == id).map_or_else(
            || panic!("no wait for {id}: {waits:?}"),
            |(_, reason)| reason.as_str(),
        )
    }

    /// A reason that the pending gate did not touch.
    fn ungated(waits: &[Wait], id: &str) {
        let reason = reason(waits, id);
        assert!(!reason.contains("tool_reconcile:"), "{id}: {reason}");
        assert!(!reason.contains(ASKS_ONCE), "{id}: {reason}");
    }

    /// Replay the history `events` of `exec` strictly on a fresh harness.
    async fn replays(events: Vec<WorkflowEvent>, exec: ExecutionId, harness: AgentHarness) {
        let replayed = WorkflowReplayer::new()
            .register(vec![agent_loop_info()])
            .with_state(harness)
            .with_execution_id(exec)
            .replay_from_events(events)
            .await;
        assert!(
            matches!(replayed.status, ReplayStatus::ReplaySucceeded),
            "{replayed}"
        );
    }

    /// The text of a call that stays unresolved.
    fn unresolved(result: &str) {
        let content: Value = serde_json::from_str(result).unwrap();
        assert_eq!(content["error"], OUTCOME_UNKNOWN, "{content}");
    }

    /// Record section 9 (R6). Under `Enforce` a timeout on `send_x` gates
    /// the next `send_x`, which has other arguments. It parks with a
    /// notice that names the pending call and its signal, in an attended
    /// and in an unattended run. The approval releases the one call.
    #[tokio::test(flavor = "multi_thread")]
    async fn a_timeout_gates_the_next_call_of_the_tool() {
        for unattended in [false, true] {
            let dir = tempfile::tempdir().unwrap();
            let tool = Arc::new(Sleeper::default());
            let build =
                |tool: Arc<Sleeper>| harness(tool, 2).tool_timeout(Duration::from_millis(50));
            let mut rt = runtime(&dir.path().join("agent.db"), build(Arc::clone(&tool)));
            let mut task = AgentTask::new("send it twice");
            task.reversibility = Some(RevMode::Enforce);
            task.max_steps = 16;
            task.attended = !unattended;
            task.unattended = unattended;
            let exec = sqlite::start(&mut rt, &task).unwrap();
            let (state, waits) = drive(&mut rt, exec, |_, _, _| Approval::Approve).await;
            assert!(matches!(state, RunState::Completed(_)), "{state:?}");
            ungated(&waits, "c1");
            let gated = reason(&waits, "c2");
            assert!(gated.contains(&signal(1)), "{unattended}: {gated}");
            assert!(gated.contains("c1"), "{unattended}: {gated}");
            assert_eq!(tool.runs.load(Ordering::SeqCst), 2, "{unattended}");
            let results = tool_results(&report(state));
            assert_eq!(results.len(), 2, "{results:?}");
            replays(
                rt.load_history(exec).unwrap(),
                exec,
                build(Arc::new(Sleeper::default())),
            )
            .await;
        }
    }

    /// Record section 9. The reconcile answers `Landed`, `NotLanded` and
    /// `Unknowable` in turn. Only `Unknowable` leaves an entry. An
    /// unreadable answer keeps it, and a readable `ReconcileAnswer` lifts
    /// it. The model reads one result per call id.
    #[tokio::test(flavor = "multi_thread")]
    async fn only_an_unknowable_reconcile_leaves_an_entry() {
        let dir = tempfile::tempdir().unwrap();
        let tool = Flaky::reconciling(vec![
            Reconciled::landed(json!("sent")),
            Reconciled::not_landed(),
            Reconciled::unknowable("no lookup by key"),
            Reconciled::landed(json!("sent")),
        ]);
        let mut rt = runtime(
            &dir.path().join("agent.db"),
            harness(Arc::clone(&tool) as Arc<dyn Tool>, 6),
        );
        let mut task = AgentTask::new("send it");
        task.reversibility = Some(RevMode::Enforce);
        task.max_steps = 16;
        let exec = sqlite::start(&mut rt, &task).unwrap();
        let (state, waits) = drive(&mut rt, exec, |rt, id, _| match id {
            "c4" => {
                send(rt, exec, &signal(3), json!({"verdict": "maybe"}));
                Approval::Reject {
                    reason: "not yet".to_owned(),
                }
            }
            "c5" => {
                send(rt, exec, &signal(3), json!({"verdict": "landed"}));
                Approval::Reject {
                    reason: "not yet".to_owned(),
                }
            }
            _ => Approval::Approve,
        })
        .await;
        assert!(matches!(state, RunState::Completed(_)), "{state:?}");
        for id in ["c1", "c2", "c3", "c6"] {
            ungated(&waits, id);
        }
        for id in ["c4", "c5"] {
            let gated = reason(&waits, id);
            assert!(gated.contains(&signal(3)), "{id}: {gated}");
        }
        assert_eq!(tool.runs(), 4, "the rejected calls did not run");
        let report = report(state);
        let results = tool_results(&report);
        assert_eq!(results.len(), 6, "one result per call id: {results:?}");
        assert_eq!(results[0], "\"sent\"");
        unresolved(&results[2]);
        replays(
            rt.load_history(exec).unwrap(),
            exec,
            harness(tool.twin(), 6),
        )
        .await;
    }

    /// Record section 9. Five unknown outcomes of one tool, then four
    /// answers: the overflow flag keeps the gate. Only a `ClearAll` lifts
    /// it, and the next call still asks once.
    #[tokio::test(flavor = "multi_thread")]
    async fn five_unknowns_and_four_answers_keep_the_gate_until_clear_all() {
        let dir = tempfile::tempdir().unwrap();
        let tool = Flaky::failing(5);
        let mut rt = runtime(
            &dir.path().join("agent.db"),
            harness(Arc::clone(&tool) as Arc<dyn Tool>, 9),
        );
        let mut task = AgentTask::new("send it");
        task.reversibility = Some(RevMode::Enforce);
        task.max_steps = 16;
        let exec = sqlite::start(&mut rt, &task).unwrap();
        let rejected = || Approval::Reject {
            reason: "not yet".to_owned(),
        };
        let (state, waits) = drive(&mut rt, exec, |rt, id, _| match id {
            "c6" => {
                for n in 1..=4 {
                    send(rt, exec, &signal(n), json!({"verdict": "landed"}));
                }
                rejected()
            }
            "c7" => {
                send(rt, exec, &signal(5), json!({"verdict": "clear_all"}));
                rejected()
            }
            _ => Approval::Approve,
        })
        .await;
        assert!(matches!(state, RunState::Completed(_)), "{state:?}");
        ungated(&waits, "c1");
        for id in ["c2", "c3", "c4", "c5", "c6"] {
            let gated = reason(&waits, id);
            assert!(gated.contains(&signal(1)), "{id}: {gated}");
        }
        let overflow = reason(&waits, "c7");
        assert!(overflow.contains("ClearAll"), "{overflow}");
        assert!(overflow.contains(&signal(5)), "{overflow}");
        assert!(!overflow.contains(&signal(1)), "{overflow}");
        let once = reason(&waits, "c8");
        assert!(once.contains(ASKS_ONCE), "{once}");
        assert!(!once.contains("ClearAll"), "{once}");
        ungated(&waits, "c9");
        assert_eq!(tool.runs(), 7, "the rejected calls did not run");
        replays(
            rt.load_history(exec).unwrap(),
            exec,
            harness(tool.twin(), 9),
        )
        .await;
    }

    /// Record section 9. A person's `NotLanded` lifts the entry. The next
    /// call of the tool still asks once, and its approval clears that.
    /// The model never reads `NoEffect` for the call in doubt.
    #[tokio::test(flavor = "multi_thread")]
    async fn a_person_not_landed_answer_asks_once() {
        let dir = tempfile::tempdir().unwrap();
        let tool = Flaky::failing(1);
        let mut rt = runtime(
            &dir.path().join("agent.db"),
            harness(Arc::clone(&tool) as Arc<dyn Tool>, 4),
        );
        let mut task = AgentTask::new("send it");
        task.reversibility = Some(RevMode::Enforce);
        task.max_steps = 16;
        let exec = sqlite::start(&mut rt, &task).unwrap();
        let (state, waits) = drive(&mut rt, exec, |rt, id, _| {
            if id == "c2" {
                send(
                    rt,
                    exec,
                    &signal(1),
                    json!({"verdict": "not_landed", "answered_by": "ops"}),
                );
                Approval::Reject {
                    reason: "not yet".to_owned(),
                }
            } else {
                Approval::Approve
            }
        })
        .await;
        assert!(matches!(state, RunState::Completed(_)), "{state:?}");
        ungated(&waits, "c1");
        let gated = reason(&waits, "c2");
        assert!(gated.contains(&signal(1)), "{gated}");
        let once = reason(&waits, "c3");
        assert!(once.contains(ASKS_ONCE), "{once}");
        assert!(!once.contains(&signal(1)), "{once}");
        ungated(&waits, "c4");
        assert_eq!(tool.runs(), 3);
        let results = tool_results(&report(state));
        assert_eq!(results.len(), 4, "{results:?}");
        unresolved(&results[0]);
        assert!(
            results
                .iter()
                .all(|result| !result.contains("did not take effect")),
            "{results:?}"
        );
        replays(
            rt.load_history(exec).unwrap(),
            exec,
            harness(tool.twin(), 4),
        )
        .await;
    }

    /// Whether a list query by the search attribute `agent_unknown_outcome`
    /// finds `exec` (issue #3026).
    pub fn listed(rt: &SqliteRuntime, exec: ExecutionId) -> bool {
        let filter = ExecutionFilter::new().search_attribute(UNKNOWN_OUTCOME_ATTR, json!(true));
        rt.list_executions(&filter)
            .unwrap()
            .executions
            .iter()
            .any(|row| row.execution_id() == Some(exec))
    }

    /// The failing test of issue #3026. A run with a pending entry carries
    /// the search attribute, so a list query finds it. The `landed` answer
    /// lifts the last entry, and the next call of the tool clears the
    /// attribute. Each wait reads the attribute that the cycle before it
    /// wrote.
    #[tokio::test(flavor = "multi_thread")]
    async fn a_pending_run_carries_the_attribute_until_the_last_answer() {
        let dir = tempfile::tempdir().unwrap();
        let tool = Flaky::failing(1);
        let mut rt = runtime(
            &dir.path().join("agent.db"),
            harness(Arc::clone(&tool) as Arc<dyn Tool>, 3),
        );
        let mut task = AgentTask::new("send it");
        task.reversibility = Some(RevMode::Enforce);
        task.max_steps = 16;
        let exec = sqlite::start(&mut rt, &task).unwrap();
        let mut seen = Vec::new();
        let (state, waits) = drive(&mut rt, exec, |rt, id, _| {
            seen.push((id.to_owned(), listed(rt, exec)));
            if id == "c2" {
                send(rt, exec, &signal(1), json!({"verdict": "landed"}));
            }
            Approval::Approve
        })
        .await;
        assert!(matches!(state, RunState::Completed(_)), "{state:?}");
        assert!(reason(&waits, "c2").contains(&signal(1)), "{waits:?}");
        ungated(&waits, "c3");
        let expected = [("c1", false), ("c2", true), ("c3", false)];
        let expected: Vec<_> = expected
            .iter()
            .map(|(id, listed)| ((*id).to_owned(), *listed))
            .collect();
        assert_eq!(seen, expected, "the attribute follows the pending map");
        assert!(!listed(&rt, exec), "the ended run does not carry it");
        replays(
            rt.load_history(exec).unwrap(),
            exec,
            harness(tool.twin(), 3),
        )
        .await;
    }

    /// Issue #3026. Four answers leave only the overflow flag, and the run
    /// keeps the attribute. A `clear_all` leaves the ask-once state, so the
    /// next call still asks and the run keeps it. The approval of that call
    /// empties the map and clears the attribute.
    #[tokio::test(flavor = "multi_thread")]
    async fn a_flag_only_run_keeps_the_attribute_until_clear_all() {
        let dir = tempfile::tempdir().unwrap();
        let tool = Flaky::failing(5);
        let mut rt = runtime(
            &dir.path().join("agent.db"),
            harness(Arc::clone(&tool) as Arc<dyn Tool>, 9),
        );
        let mut task = AgentTask::new("send it");
        task.reversibility = Some(RevMode::Enforce);
        task.max_steps = 16;
        let exec = sqlite::start(&mut rt, &task).unwrap();
        let rejected = || Approval::Reject {
            reason: "not yet".to_owned(),
        };
        let mut seen = Vec::new();
        let (state, waits) = drive(&mut rt, exec, |rt, id, _| {
            seen.push((id.to_owned(), listed(rt, exec)));
            match id {
                "c6" => {
                    for n in 1..=4 {
                        send(rt, exec, &signal(n), json!({"verdict": "landed"}));
                    }
                    rejected()
                }
                "c7" => {
                    send(rt, exec, &signal(5), json!({"verdict": "clear_all"}));
                    rejected()
                }
                _ => Approval::Approve,
            }
        })
        .await;
        assert!(matches!(state, RunState::Completed(_)), "{state:?}");
        let overflow = reason(&waits, "c7");
        assert!(overflow.contains("ClearAll"), "{overflow}");
        assert!(!overflow.contains(&signal(1)), "only the flag: {overflow}");
        assert!(reason(&waits, "c8").contains(ASKS_ONCE), "{waits:?}");
        let expected: Vec<_> = (1..=9)
            .map(|n| (format!("c{n}"), (2..=8).contains(&n)))
            .collect();
        assert_eq!(seen, expected, "the flag holds the attribute");
        replays(
            rt.load_history(exec).unwrap(),
            exec,
            harness(tool.twin(), 9),
        )
        .await;
    }

    /// Issue #3026. A run under `Shadow` notes no entry, so it never
    /// carries the attribute. Neither does a run with no opt-in.
    #[tokio::test(flavor = "multi_thread")]
    async fn a_run_that_notes_no_entry_never_carries_the_attribute() {
        for mode in [Some(RevMode::Shadow), None] {
            let dir = tempfile::tempdir().unwrap();
            let tool = Flaky::failing(2);
            let model = TryFnModel::new(move |request| {
                let done = results(request);
                if done < 2 {
                    let id = format!("c{}", done + 1);
                    calls(&[(id.as_str(), SEND, json!({"to": done}))], 1)
                } else {
                    answer("done", 1)
                }
            });
            let build = AgentHarness::new(model)
                .tool(Arc::clone(&tool) as Arc<dyn Tool>)
                .policy(Arc::new(
                    ToolRules::new().effect(ToolEffect::Write, Rule::Ask),
                ))
                .reversibility_ceiling(RevMode::Shadow)
                .unwrap();
            let mut rt = runtime(&dir.path().join("agent.db"), build);
            let mut task = AgentTask::new("send it");
            task.reversibility = mode;
            task.max_steps = 16;
            let exec = sqlite::start(&mut rt, &task).unwrap();
            let mut seen = Vec::new();
            let (state, _) = drive(&mut rt, exec, |rt, _, _| {
                seen.push(listed(rt, exec));
                Approval::Approve
            })
            .await;
            assert!(matches!(state, RunState::Completed(_)), "{state:?}");
            assert_eq!(seen, [false, false], "{mode:?}");
            assert!(!listed(&rt, exec), "{mode:?}");
        }
    }
}

/// The pending entries of a durable agent (issue #3025).
///
/// Phase 2 record section 5.5 holds the rule. `AgentState.unresolved`
/// carries the pending state of each tool across ops, control ops and
/// continue-as-new. No control op clears it, so the overflow flag stays.
#[cfg(feature = "sqlite")]
mod pending_state {
    use std::sync::Arc;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::time::Duration;

    use autumn_harvest::event::WorkflowEvent;
    use autumn_harvest::testing::{ReplayStatus, WorkflowReplayer};
    use autumn_harvest::types::ExecutionId;
    use autumn_harvest_agent::approval::approval_call_id;
    use autumn_harvest_agent::model::BoxFuture;
    use autumn_harvest_agent::{
        AgentError, AgentHarness, AgentId, AgentOp, AgentProfile, AgentState, Approval, Control,
        ErrorKind, HeartbeatSetting, RevMode, Rule, Tool, ToolContext, ToolEffect, ToolRules,
        agent_info, sqlite,
    };
    use autumn_harvest_sqlite::{RunState, SqliteRuntime};
    use jiff::Timestamp;
    use serde_json::{Value, json};

    use super::pending_gate::{NOTICE, listed, notice_reason};
    use crate::common::{Reply, ScriptedModel, answer, calls, runtime};

    /// The name of the tool whose outcome is in doubt.
    const SEND: &str = "send_x";

    /// The name of the reconcile activity in a history.
    const RECONCILE: &str = "agent_tool_reconcile";

    /// Durable agent histories that `512e329` recorded under a `Shadow`
    /// ceiling, before the phase 2 patch. Each agent times out on `send_x`
    /// in two ops, and continues as new after each op. The `opted` agent
    /// opts in to `Shadow`. The `plain` agent does not opt in.
    const PRE_PATCH_HISTORY: &str = include_str!("fixtures/pre_3025_history.json");

    /// An app `Write` tool that is not idempotent and does not reconcile.
    /// Each run fails with a tool error after it may have acted, so its
    /// outcome is `Unknown`.
    #[derive(Debug, Default)]
    struct Doubtful {
        runs: AtomicUsize,
        /// The number of runs that fail. `None` fails each run.
        fails: Option<usize>,
    }

    impl Tool for Doubtful {
        fn name(&self) -> &'static str {
            SEND
        }

        fn description(&self) -> &'static str {
            "Send a message."
        }

        fn input_schema(&self) -> Value {
            json!({"type": "object"})
        }

        fn execute<'a>(
            &'a self,
            _input: Value,
            _ctx: &'a ToolContext,
        ) -> BoxFuture<'a, Result<Value, AgentError>> {
            let run = self.runs.fetch_add(1, Ordering::SeqCst);
            let result = if self.fails.is_none_or(|fails| run < fails) {
                Err(AgentError::new(ErrorKind::Tool, "the connection reset"))
            } else {
                Ok(json!("sent"))
            };
            Box::pin(std::future::ready(result))
        }

        fn effect(&self) -> ToolEffect {
            ToolEffect::Write
        }
    }

    /// A harness of `tool` whose `clerk` agent opts in to `Enforce` and
    /// continues as new after each op. The `opted` and `plain` agents of
    /// the fixture opt in to `Shadow` and to nothing.
    fn harness(replies: Vec<Reply>, tool: Arc<Doubtful>) -> AgentHarness {
        let mut clerk = AgentProfile::new("clerk").max_ops_per_run(1);
        clerk.reversibility = Some(RevMode::Enforce);
        let mut opted = AgentProfile::new("opted").max_ops_per_run(1);
        opted.reversibility = Some(RevMode::Shadow);
        AgentHarness::new(ScriptedModel::new(replies))
            .tool(tool)
            .policy(Arc::new(
                ToolRules::new().effect(ToolEffect::Write, Rule::Allow),
            ))
            .agent(clerk)
            .agent(opted)
            .agent(AgentProfile::new("plain").max_ops_per_run(1))
            .reversibility_ceiling(RevMode::Enforce)
            .expect("phase 2 allows an Enforce ceiling")
    }

    /// One approval wait: the call id and the notice reason.
    type Wait = (String, String);

    /// Drive `agent` through each checkpoint, and approve each call that
    /// waits. Each execution goes in `runs`, and each wait in `waits`.
    async fn drive(
        rt: &mut SqliteRuntime,
        agent: &AgentId,
        runs: &mut Vec<ExecutionId>,
        waits: &mut Vec<Wait>,
    ) {
        let mut exec = sqlite::current_run(rt, agent).unwrap().unwrap();
        for _ in 0..64 {
            if !runs.contains(&exec) {
                runs.push(exec);
            }
            match rt
                .run_until_blocked_as_of(exec, Timestamp::now())
                .await
                .unwrap()
            {
                RunState::ContinuedAsNew(next) => exec = next,
                RunState::WaitingSignal(signal) if signal.starts_with("tool_approval:") => {
                    let id = approval_call_id(&signal).unwrap().to_owned();
                    waits.push((id, notice_reason(rt, exec, &signal)));
                    sqlite::decide(rt, exec, &signal, &Approval::Approve).unwrap();
                }
                RunState::InProgress => tokio::time::sleep(Duration::from_millis(5)).await,
                _ => return,
            }
        }
        panic!("the agent did not settle");
    }

    /// The state of `agent`. The query is boxed, so the future is `Send`.
    fn state(
        rt: &SqliteRuntime,
        agent: &AgentId,
    ) -> impl Future<Output = AgentState> + Send + 'static {
        let query = Box::pin(sqlite::state(rt, agent));
        async move { query.await.unwrap().expect("the agent runs") }
    }

    /// The reason of the wait of the call `id`.
    fn reason<'a>(waits: &'a [Wait], id: &str) -> &'a str {
        waits.iter().find(|(call, _)| call == id).map_or_else(
            || panic!("no wait for {id}: {waits:?}"),
            |(_, reason)| reason.as_str(),
        )
    }

    /// The names of the activities that `events` schedule.
    fn scheduled(events: &[WorkflowEvent]) -> Vec<String> {
        events
            .iter()
            .filter_map(|event| match event {
                WorkflowEvent::ActivityScheduled { name, .. } => Some(name.clone()),
                _ => None,
            })
            .collect()
    }

    /// Replay each run of `agent` strictly on `harness`.
    async fn replay(
        workflow_id: &str,
        runs: &[(ExecutionId, Vec<WorkflowEvent>)],
        harness: impl Fn() -> AgentHarness,
    ) {
        for (exec, events) in runs {
            let report = WorkflowReplayer::new()
                .register(vec![agent_info()])
                .with_workflow_id(workflow_id)
                .with_state(harness())
                .with_execution_id(*exec)
                .replay_from_events(events.clone())
                .await;
            assert!(
                matches!(report.status, ReplayStatus::ReplaySucceeded),
                "{report}"
            );
        }
    }

    /// Record section 9 and criterion 6. A durable agent under `Enforce`
    /// has five unknown outcomes of `send_x`, so it keeps four entries and
    /// the overflow flag. `ClearTranscript`, `ResetMemory`,
    /// `ResetWorkspace` and each other control op in turn keep the entries
    /// and the flag. Each op
    /// continues as new, and the next op still asks before `send_x`. Each
    /// run replays strictly to the same gates.
    #[tokio::test(flavor = "multi_thread")]
    async fn no_control_op_clears_a_pending_entry() {
        let dir = tempfile::tempdir().unwrap();
        let mut replies: Vec<Reply> = (1..=5)
            .map(|n| calls(&[(format!("c{n}").as_str(), SEND, json!({"to": n}))], 1))
            .collect();
        replies.push(answer("tried", 1));
        replies.push(calls(&[("d1", SEND, json!({"to": 6}))], 1));
        replies.push(answer("asked", 1));
        let tool = Arc::new(Doubtful::default());
        let mut rt = runtime(
            &dir.path().join("agent.db"),
            harness(replies, Arc::clone(&tool)),
        );
        let agent = AgentId::new("clerk", "c-1").unwrap();
        let (mut runs, mut waits) = (Vec::new(), Vec::new());

        sqlite::send(&mut rt, &agent, &AgentOp::message("send five"), None).unwrap();
        drive(&mut rt, &agent, &mut runs, &mut waits).await;
        let before = state(&rt, &agent).await;
        assert_eq!(before.last_answer.as_deref(), Some("tried"));
        let pending = before
            .unresolved
            .get(SEND)
            .unwrap_or_else(|| panic!("an entry crosses the op: {:?}", before.unresolved));
        assert_eq!(pending.entries.len(), 4, "{pending:?}");
        assert!(pending.overflowed, "{pending:?}");
        let first = pending.entries[0].signal.clone();
        assert!(first.starts_with("tool_reconcile:"), "{first}");
        assert!(!reason(&waits, "c1").contains("tool_reconcile:"));
        for id in ["c2", "c3", "c4", "c5"] {
            assert!(reason(&waits, id).contains(&first), "{id}: {waits:?}");
        }

        // The three resets come first, as the record row names them. The
        // unit test `every_control_variant_is_named_once` names each
        // variant, so a new one reaches this list too.
        for control in [
            Control::ClearTranscript,
            Control::ResetMemory,
            Control::ResetWorkspace,
            Control::Pause { reason: None },
            Control::Resume,
            Control::SetHeartbeat {
                setting: HeartbeatSetting::Off,
            },
            Control::ReloadProfile,
        ] {
            sqlite::send(&mut rt, &agent, &AgentOp::Control(control.clone()), None).unwrap();
            drive(&mut rt, &agent, &mut runs, &mut waits).await;
            let after = state(&rt, &agent).await;
            assert_eq!(after.unresolved, before.unresolved, "{control:?}");
        }

        sqlite::send(&mut rt, &agent, &AgentOp::message("send again"), None).unwrap();
        drive(&mut rt, &agent, &mut runs, &mut waits).await;
        let gated = reason(&waits, "d1");
        assert!(gated.contains(&first), "the next op still asks: {gated}");
        assert_eq!(tool.runs.load(Ordering::SeqCst), 6);
        let after = state(&rt, &agent).await;
        assert_eq!(after.last_answer.as_deref(), Some("asked"));
        assert_eq!(after.unresolved, before.unresolved);

        assert!(runs.len() >= 5, "each op continues as new: {runs:?}");
        sqlite::delete(&mut rt, &agent, None).unwrap();
        sqlite::drive(&mut rt, &agent).await.unwrap();
        let histories: Vec<_> = runs
            .iter()
            .map(|exec| (*exec, rt.load_history(*exec).unwrap()))
            .collect();
        // Each later run starts with the entry in its input.
        for (exec, events) in &histories[1..] {
            let started = serde_json::to_string(&events[0]).unwrap();
            assert!(started.contains(&first), "{exec}: {started}");
        }
        replay(agent.as_str(), &histories, || {
            harness(Vec::new(), Arc::default())
        })
        .await;
    }

    /// Record section 9. A durable agent history from before the phase 2
    /// patch holds a timeout outcome in two ops. On an `Enforce` worker it
    /// replays strictly, with no reconcile and no gate. No state that it
    /// recorded holds an `unresolved` key.
    #[tokio::test(flavor = "multi_thread")]
    async fn a_pre_patch_timeout_history_replays_with_no_gate() {
        assert!(!PRE_PATCH_HISTORY.contains("agent_reversibility_unknown"));
        assert!(!PRE_PATCH_HISTORY.contains("\"unresolved\""));
        let doc: Value = serde_json::from_str(PRE_PATCH_HISTORY).unwrap();
        for kind in ["opted", "plain"] {
            let workflow_id = doc[kind]["workflow_id"].as_str().unwrap();
            let runs: Vec<(ExecutionId, Vec<WorkflowEvent>)> = doc[kind]["runs"]
                .as_array()
                .unwrap()
                .iter()
                .map(|run| {
                    (
                        serde_json::from_value(run["execution_id"].clone()).unwrap(),
                        serde_json::from_value(run["events"].clone()).unwrap(),
                    )
                })
                .collect();
            let timeouts = runs
                .iter()
                .flat_map(|(_, events)| events)
                .filter(|event| {
                    matches!(
                        event,
                        WorkflowEvent::ActivityCompleted { output, .. }
                            if output["kind"] == "unknown"
                                && output["unknown"]["cause"] == "timeout"
                    )
                })
                .count();
            assert_eq!(timeouts, 2, "{kind}");
            for (_, events) in &runs {
                let names = scheduled(events);
                assert!(!names.iter().any(|name| name == RECONCILE), "{names:?}");
                assert!(!names.iter().any(|name| name == NOTICE), "{names:?}");
            }
            replay(workflow_id, &runs, || harness(Vec::new(), Arc::default())).await;
        }
    }

    /// Issue #3026. A durable agent keeps the search attribute while its
    /// state holds an entry, and each run after a continue-as-new carries
    /// it. The `landed` answer lifts the entry at the next call of the
    /// tool, and the attribute goes. Each run replays strictly.
    #[tokio::test(flavor = "multi_thread")]
    async fn the_attribute_crosses_continue_as_new_until_the_last_answer() {
        let dir = tempfile::tempdir().unwrap();
        let replies = vec![
            calls(&[("c1", SEND, json!({"to": 1}))], 1),
            answer("tried", 1),
            calls(&[("d1", SEND, json!({"to": 2}))], 1),
            answer("sent", 1),
        ];
        let tool = Arc::new(Doubtful {
            fails: Some(1),
            ..Doubtful::default()
        });
        let mut rt = runtime(
            &dir.path().join("agent.db"),
            harness(replies, Arc::clone(&tool)),
        );
        let agent = AgentId::new("clerk", "c-2").unwrap();
        let (mut runs, mut waits) = (Vec::new(), Vec::new());

        sqlite::send(&mut rt, &agent, &AgentOp::message("send once"), None).unwrap();
        drive(&mut rt, &agent, &mut runs, &mut waits).await;
        let held = state(&rt, &agent).await;
        let first = held.unresolved[SEND].entries[0].signal.clone();
        let current = sqlite::current_run(&rt, &agent).unwrap().unwrap();
        assert!(runs.len() >= 2, "the op continues as new: {runs:?}");
        assert_eq!(runs.last(), Some(&current));
        assert!(listed(&rt, current), "the run after continue-as-new");

        rt.send_signal(current, &first, json!({"verdict": "landed"}))
            .unwrap();
        sqlite::send(&mut rt, &agent, &AgentOp::message("send again"), None).unwrap();
        drive(&mut rt, &agent, &mut runs, &mut waits).await;
        assert!(!reason(&waits, "d1").contains(&first), "{waits:?}");
        let after = state(&rt, &agent).await;
        assert_eq!(after.last_answer.as_deref(), Some("sent"));
        assert!(after.unresolved.is_empty(), "{:?}", after.unresolved);
        let current = sqlite::current_run(&rt, &agent).unwrap().unwrap();
        assert!(!listed(&rt, current), "the last answer clears it");

        sqlite::delete(&mut rt, &agent, None).unwrap();
        sqlite::drive(&mut rt, &agent).await.unwrap();
        let histories: Vec<_> = runs
            .iter()
            .map(|exec| (*exec, rt.load_history(*exec).unwrap()))
            .collect();
        replay(agent.as_str(), &histories, || {
            harness(Vec::new(), Arc::default())
        })
        .await;
    }

    /// Issue #3029. An answer that arrives while the agent
    /// is idle folds into the state at the next op, even an op that never
    /// calls the tool. The checkpoint after that op keeps the answer, so
    /// the next call does not ask, and the attribute goes.
    #[tokio::test(flavor = "multi_thread")]
    async fn an_answer_survives_an_op_that_does_not_call_the_tool() {
        let dir = tempfile::tempdir().unwrap();
        let replies = vec![
            calls(&[("c1", SEND, json!({"to": 1}))], 1),
            answer("tried", 1),
            answer("nothing to send", 1),
            calls(&[("d1", SEND, json!({"to": 2}))], 1),
            answer("sent", 1),
        ];
        let tool = Arc::new(Doubtful {
            fails: Some(1),
            ..Doubtful::default()
        });
        let mut rt = runtime(
            &dir.path().join("agent.db"),
            harness(replies, Arc::clone(&tool)),
        );
        let agent = AgentId::new("clerk", "c-3").unwrap();
        let (mut runs, mut waits) = (Vec::new(), Vec::new());

        sqlite::send(&mut rt, &agent, &AgentOp::message("send once"), None).unwrap();
        drive(&mut rt, &agent, &mut runs, &mut waits).await;
        let held = state(&rt, &agent).await;
        let first = held.unresolved[SEND].entries[0].signal.clone();
        let current = sqlite::current_run(&rt, &agent).unwrap().unwrap();
        rt.send_signal(current, &first, json!({"verdict": "landed"}))
            .unwrap();

        sqlite::send(&mut rt, &agent, &AgentOp::message("anything?"), None).unwrap();
        drive(&mut rt, &agent, &mut runs, &mut waits).await;
        let idle = state(&rt, &agent).await;
        assert_eq!(idle.last_answer.as_deref(), Some("nothing to send"));
        assert!(idle.unresolved.is_empty(), "{:?}", idle.unresolved);
        let after_idle = sqlite::current_run(&rt, &agent).unwrap().unwrap();
        assert_ne!(after_idle, current, "the op continued as new");
        assert!(!listed(&rt, after_idle), "the answer clears the mark");

        sqlite::send(&mut rt, &agent, &AgentOp::message("send again"), None).unwrap();
        drive(&mut rt, &agent, &mut runs, &mut waits).await;
        assert!(
            !reason(&waits, "d1").contains(&first),
            "the pending gate does not ask: {waits:?}"
        );
        let after = state(&rt, &agent).await;
        assert_eq!(after.last_answer.as_deref(), Some("sent"));

        sqlite::delete(&mut rt, &agent, None).unwrap();
        sqlite::drive(&mut rt, &agent).await.unwrap();
        let histories: Vec<_> = runs
            .iter()
            .map(|exec| (*exec, rt.load_history(*exec).unwrap()))
            .collect();
        replay(agent.as_str(), &histories, || {
            harness(Vec::new(), Arc::default())
        })
        .await;
    }
}

/// Issue #3027: the outcome kinds that the workflow makes, and P4.
///
/// The record row of section 9: a `Refused` error of a compiled-in `Write`
/// tool gives `NoEffect` and no entry. A tool error gives `Unknown`. An
/// interrupted shared call is P. Each durable agent runs under `Enforce`
/// with the phase 2 patch, and each run replays strictly.
#[cfg(feature = "sqlite")]
mod interrupted_calls {
    use std::sync::Arc;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::time::Duration;

    use autumn_harvest::event::WorkflowEvent;
    use autumn_harvest::testing::{ReplayStatus, WorkflowReplayer};
    use autumn_harvest::types::ExecutionId;
    use autumn_harvest_agent::approval::approval_call_id;
    use autumn_harvest_agent::reversibility::{Reversibility, UnknownCause};
    use autumn_harvest_agent::{
        AgentError, AgentHarness, AgentId, AgentOp, AgentProfile, AgentState, Approval, ErrorKind,
        FnTool, RevMode, Rule, Tool, ToolEffect, ToolRules, Urgency, agent_info, sqlite,
    };
    use autumn_harvest_sqlite::{RunState, SqliteRuntime};
    use jiff::Timestamp;
    use serde_json::{Value, json};
    use tokio::sync::Notify;

    use super::pending_gate::notice_reason;
    use crate::common::{Reply, ScriptedModel, answer, calls, runtime};

    /// The app tool that an interrupt can cancel.
    const EDIT: &str = "edit";

    /// The app tool that refuses its input.
    const CHECK: &str = "check";

    /// The app tool that fails after it may have acted.
    const SEND: &str = "send";

    /// An app tool that declares `Clean` at `Write`. It opts in to
    /// interrupts. Its first run tells `started`, then
    /// hangs until the drive drops it.
    fn edit(runs: Arc<AtomicUsize>, started: Arc<Notify>) -> Arc<dyn Tool> {
        FnTool::new(EDIT, "Edit a file.", json!({"type": "object"}), move |_| {
            let run = runs.fetch_add(1, Ordering::SeqCst);
            let started = Arc::clone(&started);
            async move {
                if run == 0 {
                    started.notify_one();
                    std::future::pending::<()>().await;
                }
                Ok(json!("edited"))
            }
        })
        .effect(ToolEffect::Write)
        .reversibility(Reversibility::Clean)
        .interruptible()
        .shared()
    }

    /// An app `Write` tool that fails each call with an error of `kind`.
    fn failing(name: &str, kind: ErrorKind) -> Arc<dyn Tool> {
        FnTool::new(
            name,
            "Act once.",
            json!({"type": "object"}),
            move |_| async move { Err::<Value, _>(AgentError::new(kind, "it failed")) },
        )
        .effect(ToolEffect::Write)
        .shared()
    }

    /// The tools of one agent: the hanging edit, the refusing check and
    /// the failing send.
    struct Tools {
        runs: Arc<AtomicUsize>,
        started: Arc<Notify>,
    }

    impl Tools {
        fn new() -> Self {
            Self {
                runs: Arc::new(AtomicUsize::new(0)),
                started: Arc::new(Notify::new()),
            }
        }

        fn runs(&self) -> usize {
            self.runs.load(Ordering::SeqCst)
        }
    }

    /// A harness whose `clerk` agent opts in to `Enforce` and continues as
    /// new after each op.
    fn harness(replies: Vec<Reply>, tools: &Tools) -> AgentHarness {
        let mut clerk = AgentProfile::new("clerk").max_ops_per_run(1);
        clerk.reversibility = Some(RevMode::Enforce);
        AgentHarness::new(ScriptedModel::new(replies))
            .tool(edit(Arc::clone(&tools.runs), Arc::clone(&tools.started)))
            .tool(failing(CHECK, ErrorKind::Refused))
            .tool(failing(SEND, ErrorKind::Tool))
            .policy(Arc::new(
                ToolRules::new().effect(ToolEffect::Write, Rule::Allow),
            ))
            .agent(clerk)
            .reversibility_ceiling(RevMode::Enforce)
            .expect("phase 2 allows an Enforce ceiling")
    }

    /// One approval wait: the call id and the notice reason.
    type Wait = (String, String);

    /// The outcome of one drive step.
    enum Step {
        /// The run reached a block that is not an approval.
        Settled,
        /// The edit started and hangs, so the drive was dropped.
        Hung,
    }

    /// Drive `agent` and approve each call that waits. With `hang` set,
    /// the drive is dropped once the edit starts. Each execution goes in
    /// `runs`, and each wait in `waits`.
    async fn drive(
        rt: &mut SqliteRuntime,
        agent: &AgentId,
        hang: Option<&Notify>,
        runs: &mut Vec<ExecutionId>,
        waits: &mut Vec<Wait>,
    ) -> Step {
        let mut exec = sqlite::current_run(rt, agent).unwrap().unwrap();
        for _ in 0..64 {
            if !runs.contains(&exec) {
                runs.push(exec);
            }
            let state = match hang {
                Some(started) => tokio::select! {
                    state = rt.run_until_blocked_as_of(exec, Timestamp::now()) => state.unwrap(),
                    () = started.notified() => return Step::Hung,
                },
                None => rt
                    .run_until_blocked_as_of(exec, Timestamp::now())
                    .await
                    .unwrap(),
            };
            match state {
                RunState::ContinuedAsNew(next) => exec = next,
                RunState::WaitingSignal(signal) if signal.starts_with("tool_approval:") => {
                    let id = approval_call_id(&signal).unwrap().to_owned();
                    waits.push((id, notice_reason(rt, exec, &signal)));
                    sqlite::decide(rt, exec, &signal, &Approval::Approve).unwrap();
                }
                RunState::InProgress => tokio::time::sleep(Duration::from_millis(5)).await,
                _ => return Step::Settled,
            }
        }
        panic!("the agent did not settle");
    }

    /// The state of `agent`. The query is boxed, so the future is `Send`.
    fn state(
        rt: &SqliteRuntime,
        agent: &AgentId,
    ) -> impl Future<Output = AgentState> + Send + 'static {
        let query = Box::pin(sqlite::state(rt, agent));
        async move { query.await.unwrap().expect("the agent runs") }
    }

    /// The recorded kind of each tool-call outcome in `events`.
    fn kinds(events: &[WorkflowEvent]) -> Vec<Value> {
        events
            .iter()
            .filter_map(|event| match event {
                WorkflowEvent::ActivityCompleted { output, .. }
                    if output.get("is_error").is_some() =>
                {
                    Some(output["kind"].clone())
                }
                _ => None,
            })
            .collect()
    }

    /// End `agent`, then replay each of its runs strictly. Returns the
    /// histories.
    async fn end_and_replay(
        rt: &mut SqliteRuntime,
        agent: &AgentId,
        runs: &[ExecutionId],
    ) -> Vec<WorkflowEvent> {
        sqlite::delete(rt, agent, None).unwrap();
        sqlite::drive(rt, agent).await.unwrap();
        let mut all = Vec::new();
        for exec in runs {
            let events = rt.load_history(*exec).unwrap();
            let report = WorkflowReplayer::new()
                .register(vec![agent_info()])
                .with_workflow_id(agent.as_str())
                .with_state(harness(Vec::new(), &Tools::new()))
                .with_execution_id(*exec)
                .replay_from_events(events.clone())
                .await;
            assert!(
                matches!(report.status, ReplayStatus::ReplaySucceeded),
                "{report}"
            );
            all.extend(events);
        }
        all
    }

    /// The first half of the record row. A `Refused` error of a
    /// compiled-in `Write` tool records `NoEffect` and adds no entry. A
    /// tool error records `Unknown` and adds one.
    #[tokio::test(flavor = "multi_thread")]
    async fn a_refusal_adds_no_entry_and_a_tool_error_does() {
        let dir = tempfile::tempdir().unwrap();
        let replies = vec![
            calls(&[("k1", CHECK, json!({}))], 1),
            calls(&[("s1", SEND, json!({}))], 1),
            answer("tried", 1),
        ];
        let tools = Tools::new();
        let mut rt = runtime(&dir.path().join("agent.db"), harness(replies, &tools));
        let agent = AgentId::new("clerk", "k-1").unwrap();
        let (mut runs, mut waits) = (Vec::new(), Vec::new());
        sqlite::send(&mut rt, &agent, &AgentOp::message("check, then send"), None).unwrap();
        drive(&mut rt, &agent, None, &mut runs, &mut waits).await;

        let after = state(&rt, &agent).await;
        assert_eq!(after.last_answer.as_deref(), Some("tried"));
        let held: Vec<&str> = after.unresolved.keys().map(String::as_str).collect();
        assert_eq!(held, [SEND], "{:?}", after.unresolved);
        assert_eq!(
            after.unresolved[SEND].entries[0].cause,
            UnknownCause::ToolError
        );
        let events = end_and_replay(&mut rt, &agent, &runs).await;
        assert_eq!(kinds(&events), [json!("no_effect"), json!("unknown")]);
    }

    /// The second half of the record row, and P4. An interrupt cancels a
    /// started `edit`. The call is `Unknown{Interrupted}`, so its role is
    /// P, and the tool never runs it again.
    ///
    /// Under `Enforce` the call adds a pending entry, which crosses the
    /// op. The interrupt message runs as the next op. Its call of `edit`
    /// asks, and the reason names the entry. The approval releases the
    /// call and keeps the entry.
    #[tokio::test(flavor = "multi_thread")]
    async fn an_interrupted_shared_call_is_p() {
        let dir = tempfile::tempdir().unwrap();
        let replies = vec![
            calls(&[("e1", EDIT, json!({"line": 1}))], 1),
            calls(&[("e2", EDIT, json!({"line": 2}))], 1),
            answer("edited", 1),
        ];
        let tools = Tools::new();
        let mut rt = runtime(&dir.path().join("agent.db"), harness(replies, &tools));
        let agent = AgentId::new("clerk", "e-1").unwrap();
        let (mut runs, mut waits) = (Vec::new(), Vec::new());
        sqlite::send(&mut rt, &agent, &AgentOp::message("edit it"), None).unwrap();
        let step = drive(&mut rt, &agent, Some(&tools.started), &mut runs, &mut waits).await;
        assert!(matches!(step, Step::Hung), "the edit started");

        let urgent = AgentOp::urgent("edit line 2 instead", "m-2", Urgency::Interrupt);
        sqlite::send(&mut rt, &agent, &urgent, Some("m-2")).unwrap();
        drive(&mut rt, &agent, None, &mut runs, &mut waits).await;

        let after = state(&rt, &agent).await;
        assert_eq!(after.last_answer.as_deref(), Some("edited"));
        assert_eq!(tools.runs(), 2, "the interrupted edit never ran again");
        // A declared class clamps to `Irreversible`, so the bound role of
        // `edit` is P. The interrupted call lands P too, so it breaks no
        // bound. The fold cases in `reversibility::landing` show the role.
        // The second call ran with no token for its `Clean` declaration.
        // That is the one violation (R19, issue #3052).
        assert_eq!(after.violations, 1, "only the call that ran violates");
        assert_eq!(
            after.demoted.keys().collect::<Vec<_>>(),
            ["native:edit"],
            "{:?}",
            after.demoted
        );
        let pending = after
            .unresolved
            .get(EDIT)
            .unwrap_or_else(|| panic!("the interrupted call is pending: {:?}", after.unresolved));
        assert_eq!(pending.entries.len(), 1, "{pending:?}");
        let entry = &pending.entries[0];
        assert_eq!(entry.cause, UnknownCause::Interrupted);
        assert_eq!(entry.call_id, "e1");
        let gated = waits.iter().find(|(id, _)| id == "e2").map_or_else(
            || panic!("e2 asks: {waits:?}"),
            |(_, reason)| reason.as_str(),
        );
        assert!(gated.contains(&entry.signal), "{gated}");
        end_and_replay(&mut rt, &agent, &runs).await;
    }
}

/// The shadow pending set and the phase 2 counters (issue #3028).
///
/// Hub section 2.1 says that `Shadow` computes the pending set. It never
/// gates, and it never persists. The run counts each unknown outcome by
/// its cause, and each call that only the pending gate would ask for.
///
/// The app tool `send_x` declares `Irreversible` at `External`, so it is
/// P. A waiver keeps its table cell at Allow. Its first run times out, and
/// its second sends. The timeout commits the unit, so the pivot rule also
/// asks for the second call. A call adds to one count only, and the
/// pending gate wins that tie.
#[cfg(feature = "sqlite")]
mod shadow_pending {
    use std::sync::Arc;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::time::Duration;

    use autumn_harvest::event::WorkflowEvent;
    use autumn_harvest::testing::{ReplayStatus, WorkflowReplayer};
    use autumn_harvest_agent::reversibility::{Reversibility, Waiver, WaiverSource};
    use autumn_harvest_agent::{
        AgentError, AgentHarness, AgentTask, Approval, ChatRequest, ContentPart, FnTool, RevMode,
        Tool, ToolEffect, agent_loop_info, sqlite,
    };
    use autumn_harvest_sqlite::{RunState, SqliteRuntime};
    use serde_json::{Value, json};

    use super::mode_read::{Emitted, series};
    use crate::common::{Reply, TryFnModel, answer, calls, runtime};

    /// The name of the app tool.
    const SEND: &str = "send_x";

    /// The app tool `send_x`. Its first run sleeps past the tool timeout,
    /// and each later run sends.
    fn send(runs: Arc<AtomicUsize>) -> Arc<dyn Tool> {
        FnTool::new(
            SEND,
            "Send a message.",
            json!({"type": "object"}),
            move |_| {
                let run = runs.fetch_add(1, Ordering::SeqCst);
                async move {
                    if run == 0 {
                        tokio::time::sleep(Duration::from_mins(1)).await;
                    }
                    Ok::<Value, AgentError>(json!("sent"))
                }
            },
        )
        .effect(ToolEffect::External)
        .reversibility(Reversibility::Irreversible)
        .shared()
    }

    /// A native waiver of the `(External, Irreversible)` cell of `send_x`.
    fn waiver() -> Waiver {
        serde_json::from_value(json!({
            "kind": "native",
            "tool": SEND,
            "scope": "external",
            "class": "irreversible",
            "sources": [WaiverSource::Run],
            "expires_at": null,
        }))
        .unwrap()
    }

    /// The number of tool results in a request.
    fn results(request: &ChatRequest) -> usize {
        request
            .messages
            .iter()
            .flat_map(|message| message.content.iter())
            .filter(|part| matches!(part, ContentPart::ToolResult { .. }))
            .count()
    }

    /// A harness whose model calls `send_x` once in each of two turns,
    /// then answers. `mode` is the ceiling.
    fn harness(mode: RevMode) -> AgentHarness {
        let model = TryFnModel::new(|request| -> Reply {
            let done = results(request);
            if done < 2 {
                let id = format!("s{}", done + 1);
                calls(&[(id.as_str(), SEND, json!({"to": done}))], 1)
            } else {
                answer("done", 1)
            }
        });
        let harness = AgentHarness::new(model)
            .tool(send(Arc::new(AtomicUsize::new(0))))
            .waiver(waiver())
            .unwrap()
            .tool_timeout(Duration::from_millis(50));
        harness.reversibility_ceiling(mode).unwrap()
    }

    /// The task of a run that opts in to `mode`, with the waiver.
    fn task(mode: Option<RevMode>) -> AgentTask {
        let mut task = AgentTask::new("send it twice");
        task.reversibility = mode;
        task.waivers = vec![waiver()].into();
        task.max_steps = 16;
        task
    }

    /// The names of the scheduled activities in `events`.
    fn scheduled(events: &[WorkflowEvent]) -> Vec<String> {
        events
            .iter()
            .filter_map(|event| match event {
                WorkflowEvent::ActivityScheduled { name, .. } => Some(name.clone()),
                _ => None,
            })
            .collect()
    }

    /// Drive `exec` to its end. Each approval wait is approved. Returns
    /// the output of the run and the number of waits.
    async fn drive(rt: &mut SqliteRuntime, exec: autumn_harvest::ExecutionId) -> (Value, usize) {
        let mut waits = 0;
        for _ in 0..64 {
            match rt.run_until_blocked(exec).await.unwrap() {
                RunState::WaitingSignal(signal) => {
                    waits += 1;
                    sqlite::decide(rt, exec, &signal, &Approval::Approve).unwrap();
                }
                RunState::InProgress | RunState::WaitingTimer => {
                    tokio::time::sleep(Duration::from_millis(5)).await;
                }
                RunState::Completed(output) => return (output, waits),
                other => panic!("the run did not complete: {other:?}"),
            }
        }
        panic!("the run did not end");
    }

    /// Run the script to its end under a ceiling of `ceiling` and the
    /// opt-in `opt_in`. Returns the output, the number of waits, the
    /// history and the emitted series. The history replays strictly.
    async fn run(
        ceiling: RevMode,
        opt_in: Option<RevMode>,
    ) -> (Value, usize, Vec<WorkflowEvent>, Arc<Emitted>) {
        let dir = tempfile::tempdir().unwrap();
        let emitted = Arc::new(Emitted::default());
        let mut rt = runtime(&dir.path().join("agent.db"), harness(ceiling));
        rt.set_metrics(emitted.clone());
        let exec = sqlite::start(&mut rt, &task(opt_in)).unwrap();
        let (output, waits) = drive(&mut rt, exec).await;
        let events = rt.load_history(exec).unwrap();
        let replayed = WorkflowReplayer::new()
            .register(vec![agent_loop_info()])
            .with_state(harness(ceiling))
            .with_execution_id(exec)
            .replay_from_events(events.clone())
            .await;
        assert!(
            matches!(replayed.status, ReplayStatus::ReplaySucceeded),
            "{replayed}"
        );
        (output, waits, events, emitted)
    }

    /// The failing test of issue #3028. Under `Shadow` the timeout of the
    /// first call counts one `Unknown{Timeout}`, and the next call counts
    /// one would-be gate and no pivot Ask. The assumed approval opens unit
    /// 2. Nothing parks, and no reconcile runs. The metrics hold the same
    /// counts.
    #[tokio::test(flavor = "multi_thread")]
    async fn a_shadow_timeout_counts_one_unknown_and_one_would_be_gate() {
        let (output, waits, events, emitted) = run(RevMode::Shadow, Some(RevMode::Shadow)).await;
        let counted = &output["reversibility"];
        assert_eq!(counted["unknown"], json!({"timeout": 1}), "{counted}");
        assert_eq!(counted["pending_gates"], json!(1), "{counted}");
        assert_eq!(counted.get("pivot_asks"), None, "{counted}");
        assert_eq!(counted["units"], json!(2), "{counted}");
        assert_eq!(waits, 0, "Shadow parks no call");
        let names = scheduled(&events);
        assert!(
            !names.iter().any(|name| name == "agent_tool_reconcile"),
            "{names:?}"
        );
        assert!(
            !names.iter().any(|name| name == "agent_approval_notice"),
            "{names:?}"
        );
        assert_eq!(emitted.take(), series(counted), "{counted}");
    }

    /// Issue #3028. The same script with no opt-in, and with an opt-in
    /// under a ceiling of `Off`, counts nothing and emits nothing.
    #[tokio::test(flavor = "multi_thread")]
    async fn off_adds_no_counter() {
        for (ceiling, opt_in) in [
            (RevMode::Shadow, None),
            (RevMode::Off, Some(RevMode::Shadow)),
        ] {
            let (output, waits, _, emitted) = run(ceiling, opt_in).await;
            assert!(output.get("reversibility").is_none(), "{output}");
            assert_eq!(waits, 0);
            assert!(emitted.take().is_empty());
        }
    }

    /// Issue #3028. The counts mean the same under `Enforce`. The second
    /// call parks for the pending gate and the pivot rule. It counts one
    /// pending gate, and the approval opens unit 2.
    #[tokio::test(flavor = "multi_thread")]
    async fn enforce_counts_the_same_gates() {
        let (output, waits, _, _) = run(RevMode::Enforce, Some(RevMode::Enforce)).await;
        let counted = &output["reversibility"];
        assert_eq!(counted["unknown"], json!({"timeout": 1}), "{counted}");
        assert_eq!(counted["pending_gates"], json!(1), "{counted}");
        assert_eq!(counted.get("pivot_asks"), None, "{counted}");
        assert_eq!(counted["units"], json!(2), "{counted}");
        assert_eq!(waits, 1, "{counted}");
    }
}

/// Record row 8 (issue #3030). A model turn from an old worker drops the
/// reversibility input, so it records no `classes`.
#[cfg(feature = "sqlite")]
mod unclassified {
    use std::sync::Arc;

    use autumn_harvest::testing::{ReplayStatus, WorkflowReplayer};
    use autumn_harvest_agent::{
        AgentHarness, AgentTask, ModelTurnRequest, RevMode, Rule, ToolEffect, ToolRules,
        agent_loop_info, agent_model_turn_info, sqlite,
    };
    use autumn_harvest_sqlite::{RunState, SqliteRuntime};
    use serde_json::{Value, json};

    use crate::common::{Recorder, TryFnModel, answer, calls, recorded_tool, runtime};

    /// The text of the first tool result of a request, if any.
    fn first_result(request: &autumn_harvest_agent::ChatRequest) -> Option<String> {
        request
            .messages
            .iter()
            .flat_map(|message| message.content.iter())
            .find_map(|part| match part {
                autumn_harvest_agent::ContentPart::ToolResult { content, .. } => {
                    Some(content.clone())
                }
                _ => None,
            })
    }

    /// A harness whose model calls the app `Internal` tool `note` once,
    /// then answers with the text of the result. The app allows the call.
    fn harness(recorder: &Arc<Recorder>, mode: RevMode) -> AgentHarness {
        let model = TryFnModel::new(|request| {
            first_result(request).map_or_else(
                || calls(&[("c1", "note", json!({}))], 1),
                |result| answer(&result, 1),
            )
        });
        let harness = AgentHarness::new(model)
            .tool(recorded_tool("note", ToolEffect::Internal, recorder))
            .policy(Arc::new(
                ToolRules::new().effect(ToolEffect::Internal, Rule::Allow),
            ));
        harness.reversibility_ceiling(mode).unwrap()
    }

    /// Register a model-turn activity that acts as an old worker. It drops
    /// the reversibility input before the turn, so the turn records no
    /// class.
    fn old_model_turn(rt: &mut SqliteRuntime, harness: AgentHarness) {
        let harness = Arc::new(harness);
        rt.register_activity_with_body(&agent_model_turn_info(), move |input| {
            let mut request: ModelTurnRequest =
                serde_json::from_value(input).map_err(|err| err.to_string())?;
            request.rev = None;
            let harness = Arc::clone(&harness);
            let handle = tokio::runtime::Handle::current();
            let turn =
                tokio::task::block_in_place(|| handle.block_on(harness.model_turn(request)))?;
            serde_json::to_value(turn).map_err(|err| err.to_string())
        });
    }

    /// Run one call under `mode` with an old model-turn worker. Returns the
    /// answer, the counters of the report and the number of tool runs,
    /// after a strict replay.
    async fn run(mode: RevMode) -> (Value, Value, usize) {
        let dir = tempfile::tempdir().unwrap();
        let recorder = Arc::new(Recorder::default());
        let mut rt = runtime(&dir.path().join("agent.db"), harness(&recorder, mode));
        old_model_turn(&mut rt, harness(&recorder, mode));
        let mut task = AgentTask::new("go");
        task.reversibility = Some(mode);
        let exec = sqlite::start(&mut rt, &task).unwrap();
        let RunState::Completed(output) = rt.run_until_blocked(exec).await.unwrap() else {
            panic!("the run completes");
        };
        let replay = WorkflowReplayer::new()
            .register(vec![agent_loop_info()])
            .with_state(harness(&Arc::new(Recorder::default()), mode))
            .with_execution_id(exec)
            .replay_from_events(rt.load_history(exec).unwrap())
            .await;
        assert!(
            matches!(replay.status, ReplayStatus::ReplaySucceeded),
            "{replay}"
        );
        let runs = recorder.runs().len();
        (
            output["text"].clone(),
            output["reversibility"].clone(),
            runs,
        )
    }

    /// Under `Enforce` the workflow denies each call of a turn with no
    /// classes. The tool does not run, and the model reads "call the tool
    /// again". Under `Shadow` the tool runs, and the turn counts as
    /// unclassified in both modes.
    #[tokio::test(flavor = "multi_thread")]
    async fn a_turn_with_no_classes_denies_under_enforce_and_counts_under_shadow() {
        let (text, counted, runs) = run(RevMode::Enforce).await;
        assert_eq!(runs, 0, "the denied call does not run");
        let text = text.as_str().unwrap();
        assert!(text.contains("call the tool again"), "{text}");
        assert_eq!(counted["unclassified_turns"], json!(1), "{counted}");

        let (text, counted, runs) = run(RevMode::Shadow).await;
        assert_eq!(runs, 1, "a Shadow run keeps the decision");
        assert!(
            !text.as_str().unwrap().contains("call the tool again"),
            "{text}"
        );
        assert_eq!(counted["unclassified_turns"], json!(1), "{counted}");
    }
}

/// The `Enforce` ceiling of issue #3031. The builder accepts it once the
/// phase 2 gate is green. A class with a `Declared` basis still reads
/// `Irreversible`, because the clamp stays until phase 3.
#[cfg(feature = "sqlite")]
mod enforce_ceiling {
    use std::sync::Arc;

    use autumn_harvest::event::WorkflowEvent;
    use autumn_harvest::testing::{ReplayStatus, WorkflowReplayer};
    use autumn_harvest_agent::reversibility::{Basis, CeilingRefused, Reversibility};
    use autumn_harvest_agent::{
        AgentHarness, AgentTask, Approval, ContentPart, RevMode, ToolEffect, ToolRules,
        agent_loop_info, agent_model_turn_info, agent_tool_call_info, sqlite,
    };
    use autumn_harvest_sqlite::RunState;
    use serde_json::{Value, json};

    use super::app_tool;
    use crate::common::{TryFnModel, answer, calls, runtime};
    use crate::pending_gate::drive;

    /// The model: one call of `save`, then an answer.
    fn model() -> Arc<TryFnModel> {
        TryFnModel::new(|request| {
            let answered = request
                .messages
                .iter()
                .flat_map(|message| message.content.iter())
                .any(|part| matches!(part, ContentPart::ToolResult { .. }));
            if answered {
                answer("saved", 1)
            } else {
                calls(&[("s1", "save", json!({}))], 1)
            }
        })
    }

    /// A harness whose app tool `save` declares `Clean`. The app policy
    /// allows each call, so only the table asks.
    fn harness() -> AgentHarness {
        AgentHarness::new(model())
            .policy(Arc::new(ToolRules::new()))
            .tool(app_tool("save", ToolEffect::Write, Reversibility::Clean))
    }

    /// The value of each recorded side effect named `name`.
    fn side_effects(events: &[WorkflowEvent], name: &str) -> Vec<Value> {
        events
            .iter()
            .filter_map(|event| match event {
                WorkflowEvent::SideEffectRecorded {
                    name: Some(recorded),
                    value,
                    ..
                } if recorded == name => Some(value.clone()),
                _ => None,
            })
            .collect()
    }

    /// The results of each completed activity named `activity`.
    fn results(events: &[WorkflowEvent], activity: &str) -> Vec<Value> {
        let scheduled: Vec<_> = events
            .iter()
            .filter_map(|event| match event {
                WorkflowEvent::ActivityScheduled {
                    activity_id, name, ..
                } if name == activity => Some(*activity_id),
                _ => None,
            })
            .collect();
        events
            .iter()
            .filter_map(|event| match event {
                WorkflowEvent::ActivityCompleted {
                    activity_id,
                    output,
                    ..
                } if scheduled.contains(activity_id) => Some(output.clone()),
                _ => None,
            })
            .collect()
    }

    /// The failing test of issue #3031. The builder accepts an `Enforce`
    /// ceiling and still refuses `Unknown`. An opted-in run records
    /// `Enforce` and passes the phase 2 patch. The table asks before the
    /// app write, because its `Declared` class reads `Irreversible`. The
    /// call runs once after its approval, and the run replays strictly.
    #[tokio::test(flavor = "multi_thread")]
    async fn enforce_ceiling_is_accepted() {
        let enforce = || {
            harness()
                .reversibility_ceiling(RevMode::Enforce)
                .expect("phase 2 allows an Enforce ceiling")
        };
        assert_eq!(
            harness()
                .reversibility_ceiling(RevMode::Unknown)
                .unwrap_err(),
            CeilingRefused::Unknown
        );

        let dir = tempfile::tempdir().unwrap();
        let mut rt = runtime(&dir.path().join("agent.db"), enforce());
        let mut task = AgentTask::new("save it");
        task.reversibility = Some(RevMode::Enforce);
        let exec = sqlite::start(&mut rt, &task).unwrap();
        let (end, waits) = drive(&mut rt, exec, |_, _, _| Approval::Approve).await;
        assert!(matches!(end, RunState::Completed(_)), "{end:?}");
        assert_eq!(
            waits,
            [(
                "s1".to_owned(),
                "the reversibility table asks before a write call of class irreversible".to_owned()
            )]
        );

        let events = rt.load_history(exec).unwrap();
        assert_eq!(
            side_effects(&events, "agent.reversibility.mode"),
            [json!("enforce")]
        );
        let markers: Vec<&str> = events
            .iter()
            .filter_map(|event| match event {
                WorkflowEvent::MarkerRecorded { name, .. } => Some(name.as_str()),
                _ => None,
            })
            .filter(|name| name.starts_with("patch:agent_reversibility"))
            .collect();
        assert_eq!(
            markers,
            [
                "patch:agent_reversibility",
                "patch:agent_reversibility_unknown",
                "patch:agent_reversibility_compensation"
            ]
        );

        let turns = results(&events, agent_model_turn_info().name);
        let class = &turns[0]["classes"][0];
        assert_eq!(
            class["class"],
            json!(Reversibility::Irreversible),
            "{class}"
        );
        assert_eq!(class["declared"], json!(Reversibility::Clean), "{class}");
        assert_eq!(class["basis"], json!(Basis::Declared), "{class}");
        let outcomes = results(&events, agent_tool_call_info().name);
        assert_eq!(outcomes.len(), 1, "the approved call runs once");
        assert_eq!(outcomes[0]["kind"], json!("effect"), "{}", outcomes[0]);

        let report = WorkflowReplayer::new()
            .register(vec![agent_loop_info()])
            .with_state(enforce())
            .with_execution_id(exec)
            .replay_from_events(events)
            .await;
        assert!(
            matches!(report.status, ReplayStatus::ReplaySucceeded),
            "{report}"
        );
    }
}

/// The capture of a before-image (issue #3036, phase 3 record sections 5.4
/// and 6).
///
/// Phase 3 acts only under `Enforce` (issue #3052). So each case that
/// captures runs there, and a `Shadow` case checks that nothing is captured.
#[cfg(feature = "sqlite")]
mod capture {
    use std::sync::atomic::{AtomicI64, AtomicUsize, Ordering};
    use std::sync::{Arc, Mutex, PoisonError};

    use autumn_harvest_agent::model::BoxFuture;
    use autumn_harvest_agent::reversibility::{BeforeImage, Classified, Reversibility, TargetRef};
    use autumn_harvest_agent::{AgentError, ErrorKind, Tool, ToolContext, ToolEffect};
    use serde_json::{Value, json};

    /// How the `write` tool of this module behaves.
    #[derive(Debug, Clone, Copy, PartialEq, Eq)]
    pub enum Mode {
        /// The capture reads the state, and the call writes it.
        Plain,
        /// `classify` fails with a tool error.
        FailingCapture,
        /// `classify` returns a before-image of `n` bytes of escape-heavy
        /// text.
        Huge(usize),
        /// The tool opts in to the workspace.
        Workspace,
        /// `execute` writes the state, then never returns.
        HangAfterWrite,
    }

    /// An app `Write` tool that captures its target before each call.
    ///
    /// The target is one counter. `classify` reads it into an inline
    /// before-image, and `execute` writes the input `n` into it.
    #[derive(Debug)]
    pub struct Captor {
        mode: Mutex<Mode>,
        state: AtomicI64,
        classified: AtomicUsize,
        executed: AtomicUsize,
        inputs: Mutex<Vec<Value>>,
    }

    impl Captor {
        pub fn new(mode: Mode) -> Arc<Self> {
            Arc::new(Self {
                mode: Mutex::new(mode),
                state: AtomicI64::new(0),
                classified: AtomicUsize::new(0),
                executed: AtomicUsize::new(0),
                inputs: Mutex::new(Vec::new()),
            })
        }

        pub fn set_mode(&self, mode: Mode) {
            *self.mode.lock().unwrap_or_else(PoisonError::into_inner) = mode;
        }

        fn mode(&self) -> Mode {
            *self.mode.lock().unwrap_or_else(PoisonError::into_inner)
        }

        pub fn state(&self) -> i64 {
            self.state.load(Ordering::SeqCst)
        }

        pub fn classified(&self) -> usize {
            self.classified.load(Ordering::SeqCst)
        }

        pub fn executed(&self) -> usize {
            self.executed.load(Ordering::SeqCst)
        }

        /// The input that each capture read.
        pub fn inputs(&self) -> Vec<Value> {
            self.inputs
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .clone()
        }
    }

    impl Tool for Captor {
        fn name(&self) -> &'static str {
            "write"
        }

        fn description(&self) -> &'static str {
            "Write the counter."
        }

        fn input_schema(&self) -> Value {
            json!({"type": "object"})
        }

        fn effect(&self) -> ToolEffect {
            ToolEffect::Write
        }

        fn uses_workspace(&self) -> bool {
            self.mode() == Mode::Workspace
        }

        fn captures(&self) -> bool {
            true
        }

        fn classify<'a>(
            &'a self,
            input: Value,
            _ctx: &'a ToolContext,
        ) -> BoxFuture<'a, Result<Classified, AgentError>> {
            self.classified.fetch_add(1, Ordering::SeqCst);
            self.inputs
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .push(input);
            let before = match self.mode() {
                Mode::FailingCapture => {
                    let err = AgentError::new(ErrorKind::Tool, "the store is down");
                    return Box::pin(std::future::ready(Err(err)));
                }
                Mode::Huge(bytes) => json!("\u{1}\"".repeat(bytes / 2)),
                _ => json!({"n": self.state()}),
            };
            let target = TargetRef::new("counter:1").expect("a short target");
            let classified = Classified::new(Reversibility::Irreversible, target)
                .with_before(BeforeImage::inline(before));
            Box::pin(std::future::ready(Ok(classified)))
        }

        fn execute<'a>(
            &'a self,
            input: Value,
            _ctx: &'a ToolContext,
        ) -> BoxFuture<'a, Result<Value, AgentError>> {
            self.executed.fetch_add(1, Ordering::SeqCst);
            self.state
                .store(input["n"].as_i64().unwrap_or(0), Ordering::SeqCst);
            if self.mode() == Mode::HangAfterWrite {
                return Box::pin(std::future::pending());
            }
            Box::pin(std::future::ready(Ok(json!({"written": input["n"]}))))
        }
    }

    use std::path::{Path, PathBuf};
    use std::time::Duration;

    use autumn_harvest::ExecutionId;
    use autumn_harvest::event::WorkflowEvent;
    use autumn_harvest::testing::{ReplayStatus, WorkflowReplayer};
    use autumn_harvest_agent::{
        AgentHarness, AgentTask, Approval, RevMode, Rule, ToolRules, agent_loop_info, sqlite,
    };
    use autumn_harvest_sqlite::{RunState, SqliteRuntime};

    use crate::common::{ScriptedModel, answer, calls, report, runtime, tool_results};

    /// The name of the capture activity in a history.
    const CAPTURE: &str = "agent_tool_capture";

    /// The name of the tool-call activity in a history.
    const TOOL_CALL: &str = "agent_tool_call";

    /// The name of the guarded-write activity in a history (issue #3037). A
    /// captured call runs there.
    const EFFECT: &str = "agent_tool_effect";

    /// The marker of the phase 3 patch.
    const COMPENSATION_MARKER: &str = "patch:agent_reversibility_compensation";

    pub fn fresh_db() -> (tempfile::TempDir, PathBuf) {
        let dir = tempfile::tempdir().expect("a temporary directory");
        let path = dir.path().join("agent.db");
        (dir, path)
    }

    /// One write of `n = 7`, then an answer.
    fn model() -> Arc<ScriptedModel> {
        ScriptedModel::new(vec![
            calls(&[("w1", "write", json!({"n": 7}))], 1),
            answer("done", 1),
        ])
    }

    /// A harness with `captor` and a ceiling of `ceiling`. `rule` decides
    /// each write.
    fn harness(captor: &Arc<Captor>, ceiling: RevMode, rule: Rule) -> AgentHarness {
        harness_on(model(), captor, ceiling, rule)
    }

    /// A harness as [`harness`] whose model is `model`. A resumed run keeps
    /// the script of the model across the crash.
    fn harness_on(
        model: Arc<ScriptedModel>,
        captor: &Arc<Captor>,
        ceiling: RevMode,
        rule: Rule,
    ) -> AgentHarness {
        let tool: Arc<dyn Tool> = Arc::clone(captor) as Arc<dyn Tool>;
        AgentHarness::new(model)
            .tool(tool)
            .policy(Arc::new(ToolRules::new().effect(ToolEffect::Write, rule)))
            .reversibility_ceiling(ceiling)
            .expect("the ceiling is allowed")
    }

    fn task(reversibility: Option<RevMode>) -> AgentTask {
        let mut task = AgentTask::new("write the counter");
        task.reversibility = reversibility;
        task
    }

    /// The index of the first event of `events` that `pick` matches.
    pub fn index_of(
        events: &[WorkflowEvent],
        pick: impl Fn(&WorkflowEvent) -> bool,
    ) -> Option<usize> {
        events.iter().position(pick)
    }

    /// The activity id and the name of each scheduled activity.
    pub fn scheduled(events: &[WorkflowEvent]) -> Vec<(String, String)> {
        events
            .iter()
            .filter_map(|event| match event {
                WorkflowEvent::ActivityScheduled {
                    activity_id, name, ..
                } => Some((activity_id.to_string(), name.clone())),
                _ => None,
            })
            .collect()
    }

    /// The number of activities named `name` that `events` schedule.
    pub fn scheduled_count(events: &[WorkflowEvent], name: &str) -> usize {
        scheduled(events).iter().filter(|(_, n)| n == name).count()
    }

    /// The outputs of each completed activity named `name`, in order.
    pub fn outputs(events: &[WorkflowEvent], name: &str) -> Vec<Value> {
        let ids: Vec<String> = scheduled(events)
            .into_iter()
            .filter(|(_, n)| n == name)
            .map(|(id, _)| id)
            .collect();
        events
            .iter()
            .filter_map(|event| match event {
                WorkflowEvent::ActivityCompleted {
                    activity_id,
                    output,
                    ..
                } if ids.contains(&activity_id.to_string()) => Some(output.clone()),
                _ => None,
            })
            .collect()
    }

    /// The number of markers named `marker` in `events`.
    pub fn marker_count(events: &[WorkflowEvent], marker: &str) -> usize {
        events
            .iter()
            .filter(|event| matches!(event, WorkflowEvent::MarkerRecorded { name, .. } if name == marker))
            .count()
    }

    /// Replay `events` strictly on a worker that holds `harness`.
    pub async fn assert_replays(
        harness: AgentHarness,
        exec: ExecutionId,
        events: Vec<WorkflowEvent>,
    ) {
        let report = WorkflowReplayer::new()
            .register(vec![agent_loop_info()])
            .with_state(harness)
            .with_execution_id(exec)
            .replay_from_events(events)
            .await;
        assert!(
            matches!(report.status, ReplayStatus::ReplaySucceeded),
            "{report}"
        );
    }

    /// Run `task` on `db` until it completes. Each approval wait, such as
    /// the table Ask of `Enforce`, is approved.
    pub async fn run(
        db: &Path,
        harness: AgentHarness,
        task: &AgentTask,
    ) -> (ExecutionId, Vec<String>, Vec<WorkflowEvent>) {
        let mut rt = runtime(db, harness);
        let exec = sqlite::start(&mut rt, task).unwrap();
        loop {
            match rt.run_until_blocked(exec).await.unwrap() {
                RunState::WaitingSignal(signal) if signal.starts_with("tool_approval:") => {
                    sqlite::decide(&mut rt, exec, &signal, &Approval::Approve).unwrap();
                }
                state => {
                    let results = tool_results(&report(state));
                    return (exec, results, rt.load_history(exec).unwrap());
                }
            }
        }
    }

    /// Issue #3036, the failing test first. The capture of a capturing
    /// tool is recorded before its dispatch. A crash after `execute` wrote
    /// the target loses nothing. The resumed run reads the recorded
    /// capture, with the state before the write, and never captures again.
    /// A capture inside the call would have read the state after the write
    /// (O10). Phase 3 captures only under `Enforce` (issue #3052).
    #[tokio::test(flavor = "multi_thread")]
    async fn the_capture_is_recorded_before_dispatch_and_survives_a_crash_after_execute() {
        let (_dir, db) = fresh_db();
        let captor = Captor::new(Mode::HangAfterWrite);
        let script = model();
        let exec = {
            let worker = harness_on(Arc::clone(&script), &captor, RevMode::Enforce, Rule::Allow);
            let mut rt = runtime(&db, worker);
            let exec = sqlite::start(&mut rt, &task(Some(RevMode::Enforce))).unwrap();
            approve_waits(&mut rt, exec).await;
            // The tool writes the target, then hangs. Dropping the drive
            // leaves its task running, as a crash of the process does.
            let drive = tokio::time::timeout(Duration::from_secs(2), rt.run_until_blocked(exec));
            assert!(drive.await.is_err(), "the call hangs after its write");
            exec
        };
        assert_eq!(captor.state(), 7, "the write landed before the crash");
        assert_eq!((captor.classified(), captor.executed()), (1, 1));

        // A new process opens the database, reclaims the call and resumes.
        captor.set_mode(Mode::Plain);
        let worker = harness_on(script, &captor, RevMode::Enforce, Rule::Allow);
        let mut rt: SqliteRuntime = runtime(&db, worker);
        let state = rt.run_until_blocked(exec).await.unwrap();
        assert!(matches!(state, RunState::Completed(_)), "{state:?}");
        assert_eq!(
            (captor.classified(), captor.executed()),
            (1, 1),
            "the resume neither captures nor writes again"
        );

        let events = rt.load_history(exec).unwrap();
        assert_eq!(marker_count(&events, COMPENSATION_MARKER), 1);
        assert_eq!(scheduled_count(&events, CAPTURE), 1);
        let captured = outputs(&events, CAPTURE);
        assert_eq!(captured.len(), 1);
        assert_eq!(captured[0]["kind"], json!("classified"), "{}", captured[0]);
        assert_eq!(
            captured[0]["classified"]["before"]["value"],
            json!({"n": 0}),
            "the before-image is the state before the write: {}",
            captured[0]
        );
        let ids = scheduled(&events);
        let capture_id = ids.iter().find(|(_, n)| n == CAPTURE).unwrap().0.clone();
        let completed = index_of(&events, |event| {
            matches!(event, WorkflowEvent::ActivityCompleted { activity_id, .. } if activity_id.to_string() == capture_id)
        })
        .expect("the capture completed");
        let dispatched = index_of(&events, |event| {
            matches!(event, WorkflowEvent::ActivityScheduled { name, .. } if name == EFFECT)
        })
        .expect("the call was dispatched");
        assert!(completed < dispatched, "the capture is recorded first");
        // The re-dispatched call may have acted, so it ends as unknown.
        let called = outputs(&events, EFFECT);
        assert_eq!(called.len(), 1);
        assert_eq!(called[0]["kind"], json!("unknown"), "{}", called[0]);
        assert_eq!(
            called[0]["unknown"]["cause"],
            json!("rerun"),
            "{}",
            called[0]
        );
        assert_replays(
            harness(&captor, RevMode::Enforce, Rule::Allow),
            exec,
            events,
        )
        .await;
    }

    /// Approve each approval wait that `exec` meets before the tool call
    /// starts, such as the table Ask of `Enforce`. The drive stops short of
    /// the call, so a hanging call is not driven here.
    async fn approve_waits(rt: &mut SqliteRuntime, exec: ExecutionId) {
        let drive = tokio::time::timeout(Duration::from_secs(2), rt.run_until_blocked(exec));
        if let Ok(Ok(RunState::WaitingSignal(signal))) = drive.await {
            assert!(signal.starts_with("tool_approval:"), "{signal}");
            sqlite::decide(rt, exec, &signal, &Approval::Approve).unwrap();
        }
    }

    /// Issue #3036. A capture that fails runs nothing. The call ends as
    /// `NoEffect`, and the model reads a fixed refusal. Only `Enforce`
    /// captures (issue #3052).
    #[tokio::test(flavor = "multi_thread")]
    async fn a_failed_capture_runs_nothing() {
        let (_dir, db) = fresh_db();
        let captor = Captor::new(Mode::FailingCapture);
        let ceiling = RevMode::Enforce;
        let worker = harness(&captor, ceiling, Rule::Allow);
        let (exec, results, events) = run(&db, worker, &task(Some(ceiling))).await;
        assert_eq!(captor.executed(), 0, "{ceiling:?}");
        assert_eq!(scheduled_count(&events, TOOL_CALL), 0, "{ceiling:?}");
        assert_eq!(scheduled_count(&events, EFFECT), 0, "{ceiling:?}");
        let captured = outputs(&events, CAPTURE);
        assert_eq!(
            captured,
            [json!({"kind": "refused", "code": "capture_failed"})],
            "{ceiling:?}"
        );
        assert!(results[0].contains("capture_failed"), "{results:?}");
        assert_replays(harness(&captor, ceiling, Rule::Allow), exec, events).await;
    }

    /// Issue #3052. `Shadow` only records under the phase 3 patch. The run
    /// schedules no capture, so a capture that would fail refuses nothing.
    /// The call takes the plain path of phase 2, and the tool runs once.
    #[tokio::test(flavor = "multi_thread")]
    async fn under_shadow_a_failed_capture_refuses_nothing() {
        let (_dir, db) = fresh_db();
        let captor = Captor::new(Mode::FailingCapture);
        let worker = harness(&captor, RevMode::Shadow, Rule::Allow);
        let (exec, results, events) = run(&db, worker, &task(Some(RevMode::Shadow))).await;
        assert_eq!(marker_count(&events, COMPENSATION_MARKER), 1);
        assert_eq!(scheduled_count(&events, CAPTURE), 0);
        assert_eq!(scheduled_count(&events, EFFECT), 0);
        assert_eq!(scheduled_count(&events, TOOL_CALL), 1);
        assert_eq!((captor.classified(), captor.executed()), (0, 1));
        assert_eq!(captor.state(), 7, "the write landed");
        assert!(!results[0].contains("capture_failed"), "{results:?}");
        assert_replays(harness(&captor, RevMode::Shadow, Rule::Allow), exec, events).await;
    }

    /// Issue #3036, lesson (a). A capture that does not fit the cap runs
    /// nothing. The before-image is escape-heavy, so its JSON is far longer
    /// than its text. The default cap refuses it at the capture limit, below
    /// the offload threshold. A small result cap refuses a smaller one.
    #[tokio::test(flavor = "multi_thread")]
    async fn a_capture_too_large_runs_nothing() {
        let cases = [(0, 200_000), (4096, 2000)];
        for (cap, bytes) in cases {
            let (_dir, db) = fresh_db();
            let captor = Captor::new(Mode::Huge(bytes));
            let mut worker = harness(&captor, RevMode::Enforce, Rule::Allow);
            if cap > 0 {
                worker = worker.max_result_bytes(cap);
            }
            let (_, results, events) = run(&db, worker, &task(Some(RevMode::Enforce))).await;
            assert_eq!(captor.executed(), 0, "cap {cap}");
            assert_eq!(scheduled_count(&events, TOOL_CALL), 0, "cap {cap}");
            assert_eq!(scheduled_count(&events, EFFECT), 0, "cap {cap}");
            assert_eq!(
                outputs(&events, CAPTURE),
                [json!({"kind": "refused", "code": "capture_too_large"})],
                "cap {cap}"
            );
            assert!(results[0].contains("capture_too_large"), "{results:?}");
        }
    }

    /// Issue #3036. A workspace tool gets no capture: its before-image is
    /// the head that the request carries.
    #[tokio::test(flavor = "multi_thread")]
    async fn a_workspace_tool_gets_no_capture() {
        let (_dir, db) = fresh_db();
        let captor = Captor::new(Mode::Workspace);
        let worker = harness(&captor, RevMode::Enforce, Rule::Allow);
        let (_, _, events) = run(&db, worker, &task(Some(RevMode::Enforce))).await;
        assert_eq!(marker_count(&events, COMPENSATION_MARKER), 1);
        assert_eq!(scheduled_count(&events, CAPTURE), 0);
        assert_eq!(captor.classified(), 0);
        assert_eq!(captor.executed(), 1);
    }

    /// Hub section 5, criterion 1 (issue #3036). A run with no opt-in, an
    /// explicit `Off` and an opt-in under an `Off` ceiling ask no phase 3
    /// patch and schedule no capture. Their model turns record no capture
    /// list.
    #[tokio::test(flavor = "multi_thread")]
    async fn a_run_that_is_off_schedules_no_capture() {
        let cases = [
            (RevMode::Shadow, None),
            (RevMode::Shadow, Some(RevMode::Off)),
            (RevMode::Off, Some(RevMode::Shadow)),
        ];
        for (ceiling, opt_in) in cases {
            let (_dir, db) = fresh_db();
            let captor = Captor::new(Mode::Plain);
            let worker = harness(&captor, ceiling, Rule::Allow);
            let (exec, _, events) = run(&db, worker, &task(opt_in)).await;
            assert_eq!(marker_count(&events, COMPENSATION_MARKER), 0);
            assert_eq!(scheduled_count(&events, CAPTURE), 0);
            assert_eq!((captor.classified(), captor.executed()), (0, 1));
            for turn in outputs(&events, "agent_model_turn") {
                assert!(turn.get("captures").is_none(), "{turn}");
            }
            assert_replays(harness(&captor, ceiling, Rule::Allow), exec, events).await;
        }
    }

    /// Issue #3036. The capture runs after the approval gate, so it reads
    /// the arguments of an `Edit`.
    #[tokio::test(flavor = "multi_thread")]
    async fn the_capture_runs_after_the_approval_gate() {
        let (_dir, db) = fresh_db();
        let captor = Captor::new(Mode::Plain);
        let mut rt = runtime(&db, harness(&captor, RevMode::Enforce, Rule::Ask));
        let exec = sqlite::start(&mut rt, &task(Some(RevMode::Enforce))).unwrap();
        let RunState::WaitingSignal(signal) = rt.run_until_blocked(exec).await.unwrap() else {
            panic!("the run waits on its approval");
        };
        assert_eq!(captor.classified(), 0, "no capture before the gate");
        let edit = Approval::Edit {
            arguments: json!({"n": 9}),
        };
        sqlite::decide(&mut rt, exec, &signal, &edit).unwrap();
        let state = rt.run_until_blocked(exec).await.unwrap();
        assert!(matches!(state, RunState::Completed(_)), "{state:?}");
        assert_eq!(captor.inputs(), [json!({"n": 9})]);
        assert_eq!(captor.state(), 9);
        let events = rt.load_history(exec).unwrap();
        assert_eq!(scheduled_count(&events, CAPTURE), 1);
        assert_replays(harness(&captor, RevMode::Enforce, Rule::Ask), exec, events).await;
    }

    /// Issue #3036. A durable agent op reads the phase 3 patch at its start,
    /// so its call is captured before the dispatch too.
    #[tokio::test(flavor = "multi_thread")]
    async fn a_durable_agent_op_captures_before_the_dispatch() {
        use autumn_harvest_agent::{AgentId, AgentOp, AgentProfile};

        let (_dir, db) = fresh_db();
        let captor = Captor::new(Mode::Plain);
        let mut profile = AgentProfile::new("captor");
        profile.reversibility = Some(RevMode::Enforce);
        let worker = harness(&captor, RevMode::Enforce, Rule::Allow).agent(profile);
        let mut rt = runtime(&db, worker);
        let agent = AgentId::new("captor", "acct-1").unwrap();
        sqlite::send(
            &mut rt,
            &agent,
            &AgentOp::message("write the counter"),
            None,
        )
        .unwrap();
        // The table of `Enforce` asks for the write first.
        if let Some(RunState::WaitingSignal(signal)) = sqlite::drive(&mut rt, &agent).await.unwrap()
        {
            assert!(signal.starts_with("tool_approval:"), "{signal}");
            let exec = sqlite::current_run(&rt, &agent).unwrap().unwrap();
            sqlite::decide(&mut rt, exec, &signal, &Approval::Approve).unwrap();
            sqlite::drive(&mut rt, &agent).await.unwrap();
        }
        let exec = sqlite::current_run(&rt, &agent).unwrap().unwrap();
        let events = rt.load_history(exec).unwrap();
        assert_eq!(marker_count(&events, COMPENSATION_MARKER), 1);
        let names: Vec<String> = scheduled(&events)
            .into_iter()
            .map(|(_, name)| name)
            .filter(|name| name == CAPTURE || name == EFFECT)
            .collect();
        assert_eq!(names, [CAPTURE, EFFECT]);
        assert_eq!((captor.classified(), captor.executed()), (1, 1));
    }
}

/// Guarded writes through `agent_tool_effect` (issue #3037, phase 3 record
/// sections 4, 5.4 and 6).
///
/// Phase 3 acts only under `Enforce` (issue #3052). So each case that
/// sends a guarded write runs there.
#[cfg(feature = "sqlite")]
mod effect {
    use std::sync::atomic::{AtomicI64, AtomicU64, AtomicUsize, Ordering};
    use std::sync::{Arc, Mutex, PoisonError};

    use autumn_harvest::event::WorkflowEvent;
    use autumn_harvest_agent::model::BoxFuture;
    use autumn_harvest_agent::reversibility::{
        Classified, Executed, Precondition, Reversibility, TargetRef,
    };
    use autumn_harvest_agent::{
        AgentError, AgentHarness, AgentTask, ErrorKind, RevMode, Rule, Tool, ToolContext,
        ToolEffect, ToolRules, sqlite,
    };
    use autumn_harvest_sqlite::SqliteRuntime;
    use serde_json::{Value, json};

    use crate::capture::{assert_replays, fresh_db, outputs, run, scheduled_count};
    use crate::common::{ScriptedModel, answer, calls};

    /// The name of the effect activity in a history.
    const EFFECT: &str = "agent_tool_effect";

    /// The name of the tool-call activity in a history.
    const TOOL_CALL: &str = "agent_tool_call";

    /// How the `write` tool of this module echoes its precondition.
    #[derive(Debug, Clone, Copy, PartialEq, Eq)]
    pub enum Echo {
        /// It echoes the precondition that it applied.
        Same,
        /// It echoes nothing.
        Missing,
        /// It echoes another precondition.
        Different,
    }

    /// An app `Write` tool whose target is one counter with a version.
    ///
    /// `classify` reads the version into `If-Match`. `execute_effect`
    /// enforces it atomically, then writes and bumps the version. `execute`
    /// writes with no guard, as an old worker would run it.
    #[derive(Debug)]
    pub struct Guarded {
        echo: Echo,
        captures: bool,
        compensates: bool,
        /// A concurrent writer lands right after each capture.
        racing: bool,
        value: AtomicI64,
        version: AtomicU64,
        fenced: AtomicUsize,
        unguarded: AtomicUsize,
        seen: Mutex<Vec<Option<Precondition>>>,
    }

    impl Guarded {
        pub fn new(echo: Echo) -> Arc<Self> {
            Arc::new(Self {
                echo,
                captures: true,
                compensates: false,
                racing: false,
                value: AtomicI64::new(0),
                version: AtomicU64::new(0),
                fenced: AtomicUsize::new(0),
                unguarded: AtomicUsize::new(0),
                seen: Mutex::new(Vec::new()),
            })
        }

        pub fn with(echo: Echo, captures: bool, compensates: bool, racing: bool) -> Arc<Self> {
            Arc::new(Self {
                echo,
                captures,
                compensates,
                racing,
                value: AtomicI64::new(0),
                version: AtomicU64::new(0),
                fenced: AtomicUsize::new(0),
                unguarded: AtomicUsize::new(0),
                seen: Mutex::new(Vec::new()),
            })
        }

        pub fn value(&self) -> i64 {
            self.value.load(Ordering::SeqCst)
        }

        pub fn guarded(&self) -> usize {
            self.fenced.load(Ordering::SeqCst)
        }

        pub fn unguarded(&self) -> usize {
            self.unguarded.load(Ordering::SeqCst)
        }

        /// The precondition that each guarded run read.
        pub fn seen(&self) -> Vec<Option<Precondition>> {
            self.seen
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .clone()
        }
    }

    impl Tool for Guarded {
        fn name(&self) -> &'static str {
            "write"
        }

        fn description(&self) -> &'static str {
            "Write the counter."
        }

        fn input_schema(&self) -> Value {
            json!({"type": "object"})
        }

        fn effect(&self) -> ToolEffect {
            ToolEffect::Write
        }

        fn captures(&self) -> bool {
            self.captures
        }

        fn compensates(&self) -> bool {
            self.compensates
        }

        fn classify<'a>(
            &'a self,
            _input: Value,
            _ctx: &'a ToolContext,
        ) -> BoxFuture<'a, Result<Classified, AgentError>> {
            let version = self.version.load(Ordering::SeqCst);
            if self.racing {
                // Another writer lands between the capture and the call.
                self.version.fetch_add(1, Ordering::SeqCst);
                self.value.store(-1, Ordering::SeqCst);
            }
            let target = TargetRef::new("counter:1").expect("a short target");
            let classified = Classified::new(Reversibility::Irreversible, target)
                .with_precondition(Precondition::IfMatch {
                    version: version.to_string(),
                });
            Box::pin(std::future::ready(Ok(classified)))
        }

        fn execute<'a>(
            &'a self,
            input: Value,
            _ctx: &'a ToolContext,
        ) -> BoxFuture<'a, Result<Value, AgentError>> {
            self.unguarded.fetch_add(1, Ordering::SeqCst);
            self.value
                .store(input["n"].as_i64().unwrap_or(0), Ordering::SeqCst);
            self.version.fetch_add(1, Ordering::SeqCst);
            Box::pin(std::future::ready(Ok(json!({"written": input["n"]}))))
        }

        fn execute_effect<'a>(
            &'a self,
            input: Value,
            ctx: &'a ToolContext,
        ) -> BoxFuture<'a, Result<Executed, AgentError>> {
            self.seen
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .push(ctx.precondition.clone());
            if let Some(Precondition::IfMatch { version }) = &ctx.precondition
                && *version != self.version.load(Ordering::SeqCst).to_string()
            {
                let err = AgentError::new(ErrorKind::Refused, "the version moved");
                return Box::pin(std::future::ready(Err(err)));
            }
            self.fenced.fetch_add(1, Ordering::SeqCst);
            self.value
                .store(input["n"].as_i64().unwrap_or(0), Ordering::SeqCst);
            self.version.fetch_add(1, Ordering::SeqCst);
            let mut executed = Executed::new(json!({"written": input["n"]}));
            executed = match (self.echo, ctx.precondition.clone()) {
                (Echo::Same, Some(sent)) => executed.with_precondition_echo(sent),
                (Echo::Different, _) => executed.with_precondition_echo(Precondition::IfMatch {
                    version: "other".to_owned(),
                }),
                _ => executed,
            };
            Box::pin(std::future::ready(Ok(executed)))
        }
    }

    /// One write of `n = 7`, then an answer.
    fn model() -> Arc<ScriptedModel> {
        ScriptedModel::new(vec![
            calls(&[("w1", "write", json!({"n": 7}))], 1),
            answer("done", 1),
        ])
    }

    fn harness(tool: &Arc<Guarded>, ceiling: RevMode) -> AgentHarness {
        AgentHarness::new(model())
            .tool(Arc::clone(tool) as Arc<dyn Tool>)
            .policy(Arc::new(
                ToolRules::new().effect(ToolEffect::Write, Rule::Allow),
            ))
            .reversibility_ceiling(ceiling)
            .expect("the ceiling is allowed")
    }

    fn task(reversibility: Option<RevMode>) -> AgentTask {
        let mut task = AgentTask::new("write the counter");
        task.reversibility = reversibility;
        task
    }

    /// The input of each scheduled activity named `name`, in order.
    fn requests(events: &[WorkflowEvent], name: &str) -> Vec<Value> {
        events
            .iter()
            .filter_map(|event| match event {
                WorkflowEvent::ActivityScheduled {
                    name: scheduled,
                    input,
                    ..
                } if scheduled == name => Some(input.clone()),
                _ => None,
            })
            .collect()
    }

    /// A runtime of an old fleet: every agent activity but
    /// `agent_tool_effect`. Each body reads the harness from the shared
    /// state.
    fn old_fleet(db: &std::path::Path, harness: AgentHarness) -> SqliteRuntime {
        let mut rt = SqliteRuntime::open(db).expect("the database opens");
        assert!(rt.insert_shared_state(harness).is_ok());
        rt.register_workflow(&autumn_harvest_agent::agent_loop_info());
        let kept = [
            "agent_model_turn",
            TOOL_CALL,
            "agent_tool_capture",
            "agent_tool_reconcile",
            "agent_memory_snapshot",
            "agent_deliver",
            "agent_approval_notice",
            "agent_authorization_notice",
        ];
        for info in autumn_harvest_agent::activities() {
            if kept.contains(&info.name) {
                rt.register_activity(&info);
            }
        }
        rt
    }

    /// Issue #3037, the failing test first (R12). An old fleet has no
    /// `agent_tool_effect`. A request with a precondition goes only there,
    /// so the old fleet never runs it, and never writes unguarded.
    #[tokio::test(flavor = "multi_thread")]
    async fn an_old_fleet_never_runs_a_request_with_a_precondition() {
        let (_dir, db) = fresh_db();
        let tool = Guarded::new(Echo::Same);
        let mut rt = old_fleet(&db, harness(&tool, RevMode::Enforce));
        let exec = sqlite::start(&mut rt, &task(Some(RevMode::Enforce))).unwrap();
        // The table of `Enforce` asks for the write first.
        let mut drive = rt.run_until_blocked(exec).await;
        if let Ok(autumn_harvest_sqlite::RunState::WaitingSignal(signal)) = &drive {
            let approve = &autumn_harvest_agent::Approval::Approve;
            sqlite::decide(&mut rt, exec, signal, approve).unwrap();
            drive = rt.run_until_blocked(exec).await;
        }
        let err = drive.expect_err("the old fleet cannot run the guarded write");
        assert!(err.to_string().contains(EFFECT), "{err}");
        assert_eq!((tool.unguarded(), tool.guarded()), (0, 0));
        let events = rt.load_history(exec).unwrap();
        assert_eq!(scheduled_count(&events, TOOL_CALL), 0);
        assert_eq!(scheduled_count(&events, "agent_tool_capture"), 1);
    }

    /// Issue #3037. The capture binds the precondition of the call. The
    /// request carries it to `agent_tool_effect`, never to
    /// `agent_tool_call`. The tool reads it and echoes it, so the call is a
    /// plain effect with no violation.
    #[tokio::test(flavor = "multi_thread")]
    async fn a_guarded_write_runs_through_the_effect_activity() {
        let ceiling = RevMode::Enforce;
        let (_dir, db) = fresh_db();
        let tool = Guarded::new(Echo::Same);
        let worker = harness(&tool, ceiling);
        let (exec, _, events) = run(&db, worker, &task(Some(ceiling))).await;
        assert_eq!((tool.unguarded(), tool.guarded()), (0, 1), "{ceiling:?}");
        assert_eq!(tool.value(), 7);
        let if_match = Precondition::IfMatch {
            version: "0".to_owned(),
        };
        assert_eq!(tool.seen(), [Some(if_match)], "{ceiling:?}");
        assert_eq!(scheduled_count(&events, TOOL_CALL), 0, "{ceiling:?}");
        let sent = requests(&events, EFFECT);
        assert_eq!(sent.len(), 1, "{ceiling:?}");
        assert_eq!(
            sent[0]["precondition"],
            json!({"kind": "if_match", "version": "0"})
        );
        assert!(sent[0].get("undo_intent").is_none(), "{}", sent[0]);
        let outcome = &outputs(&events, EFFECT)[0];
        assert_eq!(outcome["kind"], json!("effect"), "{outcome}");
        assert!(outcome.get("violations").is_none(), "{outcome}");
        assert_replays(harness(&tool, ceiling), exec, events).await;
    }

    /// Issue #3037 (R24). A concurrent write lands between the capture and
    /// the call. `If-Match v0` fails, so the call takes no effect, and the
    /// concurrent value stays.
    #[tokio::test(flavor = "multi_thread")]
    async fn a_concurrent_write_after_the_capture_gives_no_effect() {
        let ceiling = RevMode::Enforce;
        let (_dir, db) = fresh_db();
        let tool = Guarded::with(Echo::Same, true, false, true);
        let worker = harness(&tool, ceiling);
        let (exec, results, events) = run(&db, worker, &task(Some(ceiling))).await;
        assert_eq!((tool.unguarded(), tool.guarded()), (0, 0), "{ceiling:?}");
        assert_eq!(tool.value(), -1, "the concurrent write stays");
        let outcome = &outputs(&events, EFFECT)[0];
        assert_eq!(outcome["kind"], json!("no_effect"), "{outcome}");
        assert_eq!(outcome["is_error"], json!(true));
        assert!(results[0].contains("the version moved"), "{results:?}");
        assert_replays(harness(&tool, ceiling), exec, events).await;
    }

    /// Issue #3037. A missing or different echo is an effect plus a
    /// violation. The violation breaches the unit and demotes the tool, so
    /// the run escalates each later shared step.
    #[tokio::test(flavor = "multi_thread")]
    async fn a_missing_echo_halts_with_a_violation() {
        for echo in [Echo::Missing, Echo::Different] {
            let ceiling = RevMode::Enforce;
            let (_dir, db) = fresh_db();
            let tool = Guarded::new(echo);
            let worker = harness(&tool, ceiling);
            let mut rt = crate::common::runtime(&db, worker);
            let exec = sqlite::start(&mut rt, &task(Some(ceiling))).unwrap();
            let report = drive(&mut rt, exec).await;
            assert_eq!(tool.guarded(), 1, "{echo:?} {ceiling:?}");
            let events = rt.load_history(exec).unwrap();
            let outcome = &outputs(&events, EFFECT)[0];
            assert_eq!(outcome["kind"], json!("effect"), "{outcome}");
            assert_eq!(outcome["violations"], json!(["precondition_echo"]));
            let counters = report.reversibility.expect("the run is on");
            assert_eq!(counters.violations, 1, "{echo:?} {ceiling:?}");
            assert_replays(harness(&tool, ceiling), exec, events).await;
        }
    }

    /// Drive `exec` to its end, approving each approval wait.
    async fn drive(
        rt: &mut SqliteRuntime,
        exec: autumn_harvest::ExecutionId,
    ) -> autumn_harvest_agent::AgentReport {
        use autumn_harvest_agent::Approval;
        use autumn_harvest_sqlite::RunState;
        loop {
            match rt.run_until_blocked(exec).await.unwrap() {
                RunState::WaitingSignal(signal) if signal.starts_with("tool_approval:") => {
                    sqlite::decide(rt, exec, &signal, &Approval::Approve).unwrap();
                }
                state => return crate::common::report(state),
            }
        }
    }

    /// Issue #3037. Only a tool with `compensates()` gets an undo intent.
    /// Such a call goes to `agent_tool_effect` even with no capture. A call
    /// that neither captures nor compensates stays on `agent_tool_call`.
    #[tokio::test(flavor = "multi_thread")]
    async fn only_a_compensating_tool_gets_an_undo_intent() {
        let cases = [
            (true, true, Some(json!("token")), true),
            (false, true, Some(json!("token")), false),
            (true, false, None, true),
        ];
        for (captures, compensates, intent, precondition) in cases {
            let (_dir, db) = fresh_db();
            let tool = Guarded::with(Echo::Same, captures, compensates, false);
            let worker = harness(&tool, RevMode::Enforce);
            let (exec, _, events) = run(&db, worker, &task(Some(RevMode::Enforce))).await;
            let sent = requests(&events, EFFECT);
            assert_eq!(sent.len(), 1, "{captures} {compensates}");
            assert_eq!(sent[0].get("undo_intent").cloned(), intent);
            assert_eq!(sent[0].get("precondition").is_some(), precondition);
            assert_eq!(tool.guarded(), 1);
            assert_replays(harness(&tool, RevMode::Enforce), exec, events).await;
        }
        let (_dir, db) = fresh_db();
        let tool = Guarded::with(Echo::Same, false, false, false);
        let worker = harness(&tool, RevMode::Enforce);
        let (_, _, events) = run(&db, worker, &task(Some(RevMode::Enforce))).await;
        assert_eq!(scheduled_count(&events, EFFECT), 0);
        assert_eq!(scheduled_count(&events, TOOL_CALL), 1);
        assert_eq!((tool.unguarded(), tool.guarded()), (1, 0));
    }

    /// Issue #3052. Under `Shadow` a tool that captures and compensates
    /// takes the plain path of phase 2. Its request holds no precondition
    /// and no undo intent. The request bytes are those of a tool that does
    /// neither, and the outcome holds no undo token.
    #[tokio::test(flavor = "multi_thread")]
    async fn under_shadow_a_guarded_write_takes_the_plain_path() {
        let mut sent = Vec::new();
        for (captures, compensates) in [(true, true), (false, false)] {
            let (_dir, db) = fresh_db();
            let tool = Guarded::with(Echo::Same, captures, compensates, false);
            let worker = harness(&tool, RevMode::Shadow);
            let (exec, _, events) = run(&db, worker, &task(Some(RevMode::Shadow))).await;
            assert_eq!(scheduled_count(&events, "agent_tool_capture"), 0);
            assert_eq!(scheduled_count(&events, EFFECT), 0);
            assert_eq!((tool.unguarded(), tool.guarded()), (1, 0));
            let outcome = &outputs(&events, TOOL_CALL)[0];
            assert!(!outcome.to_string().contains("\"undo\""), "{outcome}");
            let mut request = requests(&events, TOOL_CALL).remove(0);
            assert!(request.get("precondition").is_none(), "{request}");
            assert!(request.get("undo_intent").is_none(), "{request}");
            if let Some(fields) = request.as_object_mut() {
                fields.remove("run_id");
                fields.remove("session_id");
            }
            sent.push(request);
            assert_replays(harness(&tool, RevMode::Shadow), exec, events).await;
        }
        assert_eq!(sent[0], sent[1], "phase 3 leaves the request bytes");
    }

    /// Hub section 5, criterion 1, and M5 (issue #3037). A run that is off
    /// or not opted in never schedules `agent_tool_effect`.
    #[tokio::test(flavor = "multi_thread")]
    async fn a_run_that_is_off_never_schedules_the_effect() {
        let cases = [
            (RevMode::Shadow, None),
            (RevMode::Shadow, Some(RevMode::Off)),
            (RevMode::Off, Some(RevMode::Shadow)),
        ];
        for (ceiling, opt_in) in cases {
            let (_dir, db) = fresh_db();
            let tool = Guarded::with(Echo::Same, true, true, false);
            let worker = harness(&tool, ceiling);
            let (exec, _, events) = run(&db, worker, &task(opt_in)).await;
            assert_eq!(scheduled_count(&events, EFFECT), 0);
            assert_eq!(scheduled_count(&events, TOOL_CALL), 1);
            for request in requests(&events, TOOL_CALL) {
                assert!(request.get("precondition").is_none(), "{request}");
                assert!(request.get("undo_intent").is_none(), "{request}");
            }
            for turn in outputs(&events, "agent_model_turn") {
                assert!(turn.get("compensates").is_none(), "{turn}");
            }
            assert_eq!((tool.unguarded(), tool.guarded()), (1, 0));
            assert_replays(harness(&tool, ceiling), exec, events).await;
        }
    }
}

/// Issue #3038. The compensation of one undo token by
/// `agent_tool_compensate`, at most once.
#[cfg(feature = "sqlite")]
mod compensate {
    use std::sync::atomic::{AtomicI64, AtomicUsize, Ordering};
    use std::sync::{Arc, Mutex, PoisonError};
    use std::time::Duration;

    use autumn_harvest::failure::parse_typed_payload;
    use autumn_harvest::jiff::{SignedDuration, Timestamp};
    use autumn_harvest_agent::model::BoxFuture;
    use autumn_harvest_agent::reversibility::kernel::{self, Compensation, KeyPurpose, TokenState};
    use autumn_harvest_agent::reversibility::{
        COMPENSATE_FAILED_TYPE, Compensated, CompensationStatus, EFFECT_WIDER, Inverse,
        KEY_MISMATCH, LABELS_CHANGED, MAX_COMPENSATED_BYTES, NOT_OPTED_IN, TARGET_INVALID,
        TOOL_MISSING, TOOL_REFUSED, TargetRef, UndoToken, effect_key,
    };
    use autumn_harvest_agent::{
        AgentError, AgentHarness, AuthorizationRequest, ErrorKind, Principal, Tool,
        ToolCallRequest, ToolContext, ToolEffect,
    };
    use serde_json::{Value, json};
    use tokio_util::sync::CancellationToken;

    use crate::common::ScriptedModel;

    /// How the inverse of [`Undoer`] ends.
    #[derive(Debug, Clone, PartialEq, Eq)]
    pub enum Ends {
        /// It restores the counter and returns `Restored`.
        Restores,
        /// It restores the counter, then fails with `kind`.
        FailsAfterLanding(ErrorKind),
        /// It returns a refusal with a long code of the tool.
        RefusesWith(String),
        /// It asks the end user to connect an account, before it acts.
        Asks,
        /// It restores the counter, then never returns.
        Hangs,
    }

    /// An app `Write` tool whose inverse restores a counter.
    ///
    /// Each run of the inverse counts, with the principal and the undo key
    /// that it read.
    #[derive(Debug)]
    pub struct Undoer {
        effect: ToolEffect,
        compensates: bool,
        ends: Ends,
        labels: Vec<String>,
        value: AtomicI64,
        inverses: AtomicUsize,
        seen: Mutex<Vec<(Option<Principal>, String, u32)>>,
    }

    impl Undoer {
        pub fn new(ends: Ends) -> Arc<Self> {
            Self::with(ToolEffect::Write, true, ends)
        }

        pub fn with(effect: ToolEffect, compensates: bool, ends: Ends) -> Arc<Self> {
            Arc::new(Self {
                effect,
                compensates,
                ends,
                labels: Vec::new(),
                value: AtomicI64::new(7),
                inverses: AtomicUsize::new(0),
                seen: Mutex::new(Vec::new()),
            })
        }

        pub fn labelled(ends: Ends, labels: Vec<&'static str>) -> Arc<Self> {
            Arc::new(Self {
                effect: ToolEffect::Write,
                compensates: true,
                ends,
                labels: labels.into_iter().map(str::to_owned).collect(),
                value: AtomicI64::new(7),
                inverses: AtomicUsize::new(0),
                seen: Mutex::new(Vec::new()),
            })
        }

        pub fn inverses(&self) -> usize {
            self.inverses.load(Ordering::SeqCst)
        }

        pub fn value(&self) -> i64 {
            self.value.load(Ordering::SeqCst)
        }

        /// The principal, the undo key and the attempt of each inverse.
        pub fn seen(&self) -> Vec<(Option<Principal>, String, u32)> {
            self.seen
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .clone()
        }
    }

    impl Tool for Undoer {
        fn name(&self) -> &'static str {
            "write"
        }

        fn description(&self) -> &'static str {
            "Write the counter."
        }

        fn input_schema(&self) -> Value {
            json!({"type": "object"})
        }

        fn effect(&self) -> ToolEffect {
            self.effect
        }

        fn labels(&self) -> &[String] {
            &self.labels
        }

        fn compensates(&self) -> bool {
            self.compensates
        }

        fn execute<'a>(
            &'a self,
            _input: Value,
            _ctx: &'a ToolContext,
        ) -> BoxFuture<'a, Result<Value, AgentError>> {
            Box::pin(std::future::ready(Ok(json!({}))))
        }

        fn compensate<'a>(
            &'a self,
            _token: &'a UndoToken,
            ctx: &'a ToolContext,
        ) -> BoxFuture<'a, Result<CompensationStatus, AgentError>> {
            if self.ends == Ends::Asks {
                let ask = AuthorizationRequest::new("crm");
                return Box::pin(std::future::ready(Err(AgentError::authorization_required(
                    ask,
                ))));
            }
            self.inverses.fetch_add(1, Ordering::SeqCst);
            self.seen
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .push((ctx.principal.clone(), ctx.compensation_key(), ctx.attempt));
            self.value.store(0, Ordering::SeqCst);
            let ended = match &self.ends {
                Ends::Restores | Ends::Asks => Ok(CompensationStatus::Restored),
                Ends::FailsAfterLanding(kind) => {
                    Err(AgentError::new(*kind, "the connection reset"))
                }
                Ends::RefusesWith(code) => Ok(CompensationStatus::Refused { code: code.clone() }),
                Ends::Hangs => return Box::pin(std::future::pending()),
            };
            Box::pin(std::future::ready(ended))
        }
    }

    const RUN: &str = "run-1";
    const STEP: u32 = 2;
    const CALL: &str = "w1";

    fn harness(tool: &Arc<Undoer>) -> AgentHarness {
        AgentHarness::new(ScriptedModel::new(Vec::new())).tool(Arc::clone(tool) as Arc<dyn Tool>)
    }

    /// The recorded forward request of the call, as its history holds it.
    fn forward() -> ToolCallRequest {
        forward_with(&json!({}))
    }

    /// The forward request with the fields of `extra` set.
    fn forward_with(extra: &Value) -> ToolCallRequest {
        let mut wire = json!({
            "run_id": RUN,
            "step": STEP,
            "call": {"id": CALL, "name": "write", "arguments": {"n": 7}},
            "principal": {"end_user_id": "u-1"},
            "rev": {
                "bound": "irreversible",
                "scope": "write",
                "retriable": false,
                "speculative": false,
                "mode": "enforce",
                "vocab": 0
            },
            "undo_intent": "token"
        });
        for (key, value) in extra.as_object().expect("an object") {
            if value.is_null() {
                wire.as_object_mut().expect("an object").remove(key);
            } else {
                wire[key] = value.clone();
            }
        }
        serde_json::from_value(wire).expect("the forward request decodes")
    }

    /// A token of the forward call, valid for an hour.
    fn token() -> UndoToken {
        token_keyed(&effect_key(KeyPurpose::Forward, RUN, STEP, CALL))
    }

    fn token_keyed(key: &str) -> UndoToken {
        let target = TargetRef::new("counter:1").expect("a short target");
        UndoToken::new(key, target, Inverse::Restore)
            .with_valid_until(Timestamp::now() + SignedDuration::from_hours(1))
    }

    async fn compensate(
        harness: &AgentHarness,
        forward: &ToolCallRequest,
        token: &UndoToken,
        earlier_starts: u32,
    ) -> Result<Compensated, String> {
        harness
            .compensate_call_with_starts(
                forward,
                token,
                CancellationToken::new(),
                None,
                earlier_starts,
            )
            .await
    }

    fn status(result: Result<Compensated, String>) -> CompensationStatus {
        result.expect("a status, not an activity error").status
    }

    fn refused(code: &str) -> CompensationStatus {
        CompensationStatus::Refused {
            code: code.to_owned(),
        }
    }

    /// Issue #3038, the failing test first (V20). The engine re-dispatches
    /// a compensate whose inverse landed, after a crash or a reclaim. The
    /// re-run gives `InDoubt`, and the inverse ran once.
    #[tokio::test]
    async fn a_redispatch_after_the_inverse_landed_is_in_doubt_and_the_inverse_ran_once() {
        let tool = Undoer::new(Ends::Restores);
        let worker = harness(&tool);
        let first = status(compensate(&worker, &forward(), &token(), 0).await);
        assert_eq!(first, CompensationStatus::Restored);
        assert_eq!((tool.inverses(), tool.value()), (1, 0));

        let again = status(compensate(&worker, &forward(), &token(), 1).await);
        assert_eq!(again, CompensationStatus::InDoubt);
        assert_eq!(tool.inverses(), 1, "the inverse ran once");
        assert!(
            again.settles(),
            "InDoubt never schedules a second compensate"
        );
    }

    /// Issue #3038. An inverse that the tool declares idempotent under the
    /// undo key runs again after an earlier start.
    #[tokio::test]
    async fn an_idempotent_inverse_runs_again_after_an_earlier_start() {
        let tool = Undoer::new(Ends::Restores);
        let worker = harness(&tool);
        let token = token().with_idempotent_inverse();
        for earlier_starts in [0, 1, 2] {
            let ended = status(compensate(&worker, &forward(), &token, earlier_starts).await);
            assert_eq!(ended, CompensationStatus::Restored);
        }
        assert_eq!(tool.inverses(), 3);
        let attempts: Vec<u32> = tool.seen().into_iter().map(|(_, _, a)| a).collect();
        assert_eq!(attempts, [1, 2, 3]);
    }

    /// Issue #3038. The inverse runs under the recorded principal of the
    /// forward call and under its undo key.
    #[tokio::test]
    async fn the_inverse_runs_under_the_forward_principal_and_the_undo_key() {
        let tool = Undoer::new(Ends::Restores);
        let worker = harness(&tool);
        let _ = status(compensate(&worker, &forward(), &token(), 0).await);
        let undo = effect_key(KeyPurpose::Undo, RUN, STEP, CALL);
        assert_eq!(
            tool.seen(),
            [(Some(Principal::end_user("u-1")), undo, 1)],
            "the principal of the record, and the undo key"
        );
    }

    /// Issue #3038 (section 5.3). The harness recomputes the forward key of
    /// the recorded call and refuses a token with another key. An undo key
    /// and the key of another call are both refused, and no inverse runs.
    #[tokio::test]
    async fn a_token_whose_key_is_not_the_forward_key_is_refused() {
        let tool = Undoer::new(Ends::Restores);
        let worker = harness(&tool);
        let keys = [
            effect_key(KeyPurpose::Undo, RUN, STEP, CALL),
            effect_key(KeyPurpose::Forward, RUN, STEP + 1, CALL),
            effect_key(KeyPurpose::Forward, "run-2", STEP, CALL),
            String::new(),
        ];
        for key in keys {
            let ended = status(compensate(&worker, &forward(), &token_keyed(&key), 0).await);
            assert_eq!(ended, refused(KEY_MISMATCH), "{key}");
        }
        assert_eq!(tool.inverses(), 0);
    }

    /// Issue #3038 (section 5.4, principal). A tool whose effect is now
    /// wider than the recorded effect of the forward call is refused. So is
    /// a tool outside the recorded effect set, or with a new label.
    #[tokio::test]
    async fn a_wider_effect_is_refused() {
        let wider = Undoer::with(ToolEffect::External, true, Ends::Restores);
        let ended = status(compensate(&harness(&wider), &forward(), &token(), 0).await);
        assert_eq!(ended, refused(EFFECT_WIDER));
        assert_eq!(wider.inverses(), 0);

        let tool = Undoer::new(Ends::Restores);
        let outside = forward_with(&json!({"allowed_effects": ["read_only"]}));
        let ended = status(compensate(&harness(&tool), &outside, &token(), 0).await);
        assert_eq!(ended, refused(EFFECT_WIDER));

        let read_only = forward_with(&json!({"read_only": true}));
        let ended = status(compensate(&harness(&tool), &read_only, &token(), 0).await);
        assert_eq!(ended, refused(EFFECT_WIDER));

        let labelled = Undoer::labelled(Ends::Restores, vec!["pii"]);
        let recorded = forward_with(&json!({"labels": []}));
        let ended = status(compensate(&harness(&labelled), &recorded, &token(), 0).await);
        assert_eq!(ended, refused(LABELS_CHANGED));
        assert_eq!(tool.inverses() + labelled.inverses(), 0);
    }

    /// Issue #3038. A transport error after the inverse landed gives
    /// `InDoubt` with no retry, for an inverse that is not idempotent. Only
    /// an idempotent inverse fails the attempt with a retryable error.
    #[tokio::test]
    async fn a_transport_error_after_the_inverse_landed_is_in_doubt_with_no_retry() {
        for kind in [
            ErrorKind::Transport,
            ErrorKind::Unavailable,
            ErrorKind::Tool,
        ] {
            let tool = Undoer::new(Ends::FailsAfterLanding(kind));
            let ended = status(compensate(&harness(&tool), &forward(), &token(), 0).await);
            assert_eq!(ended, CompensationStatus::InDoubt, "{kind:?}");
            assert_eq!(tool.inverses(), 1);
        }

        let tool = Undoer::new(Ends::FailsAfterLanding(ErrorKind::Transport));
        let token = token().with_idempotent_inverse();
        let err = compensate(&harness(&tool), &forward(), &token, 0)
            .await
            .expect_err("an idempotent inverse retries");
        let failure = parse_typed_payload(&err).expect("a typed failure");
        assert_eq!(failure.error_type, COMPENSATE_FAILED_TYPE);
        assert!(!failure.non_retryable);

        // A failure that is not transient never retries, even when the
        // inverse is idempotent.
        let tool = Undoer::new(Ends::FailsAfterLanding(ErrorKind::Tool));
        let ended = status(compensate(&harness(&tool), &forward(), &token, 0).await);
        assert_eq!(ended, CompensationStatus::InDoubt);
    }

    /// Issue #3038 (lesson f). An inverse that never returns ends inside
    /// the deadline of its attempt, with the cancel grace. It may have
    /// landed, so the status is `InDoubt`.
    #[tokio::test]
    async fn a_hung_inverse_ends_inside_its_deadline_as_in_doubt() {
        let tool = Undoer::new(Ends::Hangs);
        let worker = harness(&tool);
        let left = Duration::from_secs(2);
        let started = tokio::time::Instant::now();
        let deadline = started + left;
        let ended = worker
            .compensate_call_with_starts(
                &forward(),
                &token(),
                CancellationToken::new(),
                Some(deadline),
                0,
            )
            .await;
        assert!(started.elapsed() < left, "{:?}", started.elapsed());
        assert_eq!(status(ended), CompensationStatus::InDoubt);
    }

    /// Issue #3038. A harness refusal after an earlier start gives
    /// `InDoubt`, because the earlier start may have run the inverse. On a
    /// first start it is the refusal.
    #[tokio::test]
    async fn a_refusal_after_an_earlier_start_is_in_doubt() {
        let tool = Undoer::new(Ends::Restores);
        let worker = harness(&tool);
        let past = token_keyed(&effect_key(KeyPurpose::Forward, RUN, STEP, CALL))
            .with_valid_until(Timestamp::now() - SignedDuration::from_secs(1));
        let first = status(compensate(&worker, &forward(), &past, 0).await);
        assert_eq!(first, CompensationStatus::Expired);
        let again = status(compensate(&worker, &forward(), &past, 1).await);
        assert_eq!(
            again,
            CompensationStatus::InDoubt,
            "a clock miss after a start"
        );
        assert_eq!(tool.inverses(), 0);
    }

    /// Issue #3038 (V21, #3033). A token with no `valid_until` gives
    /// `Expired`, and no inverse runs.
    #[tokio::test]
    async fn a_token_with_no_valid_until_is_expired() {
        let tool = Undoer::new(Ends::Restores);
        let target = TargetRef::new("counter:1").expect("a short target");
        let key = effect_key(KeyPurpose::Forward, RUN, STEP, CALL);
        let open = UndoToken::new(key, target, Inverse::Restore);
        let ended = status(compensate(&harness(&tool), &forward(), &open, 0).await);
        assert_eq!(ended, CompensationStatus::Expired);
        assert_eq!(tool.inverses(), 0);
    }

    /// Issue #3038 (section 5.4). Each check of the token and the tool comes
    /// before the inverse.
    #[tokio::test]
    async fn each_check_refuses_before_the_inverse() {
        let tool = Undoer::new(Ends::Restores);
        let worker = harness(&tool);
        let mut newer = serde_json::to_value(token()).expect("the token encodes");
        newer["v"] = json!(2);
        let newer: UndoToken = serde_json::from_value(newer).expect("a newer token decodes");
        assert_eq!(
            status(compensate(&worker, &forward(), &newer, 0).await),
            CompensationStatus::Unsupported
        );

        let mut long = serde_json::to_value(token()).expect("the token encodes");
        long["target"] = json!("t".repeat(600));
        let long: UndoToken = serde_json::from_value(long).expect("a long target decodes");
        assert_eq!(
            status(compensate(&worker, &forward(), &long, 0).await),
            refused(TARGET_INVALID)
        );

        let no_rev = forward_with(&json!({"rev": null}));
        assert_eq!(
            status(compensate(&worker, &no_rev, &token(), 0).await),
            refused(NOT_OPTED_IN)
        );

        let outside = forward_with(&json!({"allowed_tools": ["other"]}));
        assert_eq!(
            status(compensate(&worker, &outside, &token(), 0).await),
            refused(TOOL_MISSING)
        );
        let unknown = forward_with(&json!({"call": {"id": CALL, "name": "gone", "arguments": {}}}));
        assert_eq!(
            status(compensate(&worker, &unknown, &token(), 0).await),
            refused(TOOL_MISSING)
        );
        assert_eq!(tool.inverses(), 0);

        let plain = Undoer::with(ToolEffect::Write, false, Ends::Restores);
        assert_eq!(
            status(compensate(&harness(&plain), &forward(), &token(), 0).await),
            CompensationStatus::Unsupported
        );
        assert_eq!(plain.inverses(), 0);
    }

    /// Issue #3038. A status of the tool keeps no tool text: a refusal gets
    /// a fixed code. Each status fits the outcome envelope (lesson a).
    #[tokio::test]
    async fn a_tool_refusal_keeps_no_tool_text_and_each_status_fits() {
        let code = "\u{1}\"".repeat(4096);
        let tool = Undoer::new(Ends::RefusesWith(code));
        let ended = compensate(&harness(&tool), &forward(), &token(), 0)
            .await
            .expect("a status");
        assert_eq!(ended.status, refused(TOOL_REFUSED));
        assert!(ended.status.settles());

        let codes = [
            KEY_MISMATCH,
            TARGET_INVALID,
            NOT_OPTED_IN,
            TOOL_MISSING,
            EFFECT_WIDER,
            LABELS_CHANGED,
            TOOL_REFUSED,
            autumn_harvest_agent::reversibility::UNDO_SOURCE_MISSING,
            autumn_harvest_agent::reversibility::SOURCE_UNREADABLE,
        ];
        let mut statuses: Vec<CompensationStatus> =
            codes.iter().map(|code| refused(code)).collect();
        statuses.extend([
            CompensationStatus::Restored,
            CompensationStatus::AlreadyRestored,
            CompensationStatus::Fenced,
            CompensationStatus::NotLanded,
            CompensationStatus::Expired,
            CompensationStatus::Conflict,
            CompensationStatus::Erased,
            CompensationStatus::NeedsAuthorization,
            CompensationStatus::Unsupported,
            CompensationStatus::InDoubt,
        ]);
        for status in statuses {
            let wire = serde_json::to_vec(&Compensated::new(status.clone())).expect("it encodes");
            assert!(
                wire.len() as u64 <= MAX_COMPENSATED_BYTES,
                "{status:?} takes {} bytes",
                wire.len()
            );
        }
    }

    /// Issue #3038. An authorization ask gives `NeedsAuthorization`. The
    /// tool asks before it acts, so the token stays open (V13).
    #[tokio::test]
    async fn an_authorization_ask_leaves_the_token_open() {
        let tool = Undoer::new(Ends::Asks);
        let ended = status(compensate(&harness(&tool), &forward(), &token(), 0).await);
        assert_eq!(ended, CompensationStatus::NeedsAuthorization);
        assert!(!ended.settles());
        assert_eq!(tool.inverses(), 0);
    }

    /// Issue #3038. The SQLite runtime registers `agent_tool_compensate`.
    /// This build installs no undo source, so the activity gives
    /// `undo_source_missing`, the token stays open and no inverse runs.
    mod on_sqlite {
        #![allow(clippy::used_underscore_binding)]

        use std::sync::Arc;

        use autumn_harvest::prelude::*;
        use autumn_harvest_agent::reversibility::{
            CallRef, CompensateRequest, Compensated, CompensationStatus, UNDO_SOURCE_MISSING,
        };
        use autumn_harvest_agent::{agent_tool_compensate_info, sqlite};
        use autumn_harvest_sqlite::{RunState, SqliteRuntime};

        use super::{Ends, Undoer, harness};

        /// Runs one compensate and returns its result.
        #[workflow]
        async fn one_compensate(
            ctx: &WorkflowContext,
            request: CompensateRequest,
        ) -> Result<Compensated, String> {
            ctx.execute_activity(&agent_tool_compensate_info(), request)
                .await
                .map_err(|err| err.to_string())
        }

        #[tokio::test(flavor = "multi_thread")]
        async fn the_activity_runs_and_reports_a_missing_source() {
            let dir = tempfile::tempdir().expect("a temporary directory");
            let tool = Undoer::new(Ends::Restores);
            let mut rt = SqliteRuntime::open(dir.path().join("agent.db")).expect("it opens");
            rt.register_workflow(&one_compensate_info());
            sqlite::register(&mut rt, Arc::new(harness(&tool)));
            let request = CompensateRequest::new("root-1", CallRef::new("root-1", 2, "w1"));
            let exec = rt
                .start_workflow(
                    "one_compensate",
                    serde_json::to_value(request).expect("it encodes"),
                )
                .expect("it starts");
            let state = rt.run_until_blocked(exec).await.expect("it drives");
            let RunState::Completed(value) = state else {
                panic!("expected a completed run, got {state:?}");
            };
            let ended: Compensated = serde_json::from_value(value).expect("it decodes");
            assert_eq!(
                ended.status,
                CompensationStatus::Refused {
                    code: UNDO_SOURCE_MISSING.to_owned()
                }
            );
            assert!(!ended.status.settles(), "the token stays open");
            assert_eq!(tool.inverses(), 0);
        }
    }

    /// V20 for recorded statuses. A token that any recorded status settled
    /// never compensates again, whatever follows, also after a restart or a
    /// reset that lost a later status.
    #[test]
    fn a_settled_token_never_compensates_again() {
        let open = [
            refused(autumn_harvest_agent::reversibility::UNDO_SOURCE_MISSING),
            refused(autumn_harvest_agent::reversibility::SOURCE_UNREADABLE),
            CompensationStatus::NeedsAuthorization,
        ];
        for status in &open {
            assert!(!status.settles(), "{status:?}");
            assert_eq!(
                kernel::fold_token(TokenState::Open, status.kernel()),
                TokenState::Open
            );
        }
        let settled = [
            CompensationStatus::Restored,
            CompensationStatus::InDoubt,
            CompensationStatus::Expired,
            CompensationStatus::Unknown,
            refused(KEY_MISMATCH),
        ];
        for status in &settled {
            assert!(status.settles(), "{status:?}");
            let state = kernel::fold_token(TokenState::Open, status.kernel());
            assert_eq!(state, TokenState::Settled);
            for later in &open {
                assert_eq!(
                    kernel::fold_token(state, later.kernel()),
                    TokenState::Settled
                );
            }
            for earlier_starts in [0, 1] {
                for idempotent in [false, true] {
                    assert!(!kernel::may_compensate(state, earlier_starts, idempotent));
                }
            }
        }
        assert_eq!(
            CompensationStatus::Unknown.kernel(),
            Compensation::Unknown,
            "a status of a newer binary settles"
        );
    }

    /// V20 for an attempt with no recorded result (issue #2975). After one,
    /// admission takes only an open token whose inverse is idempotent and
    /// whose bound is open. A finished attempt changes nothing.
    #[test]
    fn an_unfinished_attempt_admits_only_an_idempotent_inverse() {
        assert_eq!(kernel::count_attempt(0, true), 0);
        assert_eq!(kernel::count_attempt(0, false), 1);
        assert_eq!(kernel::count_attempt(1, true), 1);
        assert_eq!(kernel::count_attempt(u32::MAX, false), u32::MAX);
        let admits = |state, unfinished, idempotent, until| {
            kernel::token_undoable(true, state, unfinished, idempotent, until, 10)
        };
        for unfinished in [0, 1, u32::MAX] {
            for idempotent in [false, true] {
                assert_eq!(
                    admits(TokenState::Open, unfinished, idempotent, Some(11)),
                    unfinished == 0 || idempotent,
                    "{unfinished} {idempotent}"
                );
                assert!(!admits(TokenState::Open, unfinished, idempotent, Some(10)));
                assert!(!admits(TokenState::Open, unfinished, idempotent, None));
                assert!(!admits(
                    TokenState::Settled,
                    unfinished,
                    idempotent,
                    Some(11)
                ));
            }
        }
    }
}

/// Issue #3039. The remote fences `VersionCas` and `KeyedCreate` (O16).
///
/// Two fixture tools write a target outside the workspace. Each captures
/// its precondition, runs the forward through `agent_tool_effect` and
/// compensates through the kernel fence branch of `plan_fence`. A restore
/// never overwrites a concurrent write (R25), and a late forward never
/// lands after a compensation (K5).
#[cfg(feature = "sqlite")]
mod fence {
    use std::collections::HashMap;
    use std::sync::{Arc, Mutex, PoisonError};

    use autumn_harvest::jiff::{SignedDuration, Timestamp};
    use autumn_harvest_agent::model::BoxFuture;
    use autumn_harvest_agent::reversibility::kernel::{FenceStep, KeyPurpose};
    use autumn_harvest_agent::reversibility::{
        BeforeImage, BeforeImageRef, CaptureRequest, Captured, Classified, CompensationStatus,
        Executed, Fence, Inverse, Precondition, Reversibility, TargetRef, UndoIntent, UndoToken,
        effect_key, plan_fence,
    };
    use autumn_harvest_agent::{
        AgentError, AgentHarness, ErrorKind, Tool, ToolCallRequest, ToolContext, ToolEffect,
        ToolOutcome,
    };
    use serde_json::{Value, json};
    use tokio_util::sync::CancellationToken;

    use crate::common::ScriptedModel;

    const RUN: &str = "run-1";
    const STEP: u32 = 0;
    const CALL: &str = "c1";

    fn lock<T>(mutex: &Mutex<T>) -> std::sync::MutexGuard<'_, T> {
        mutex.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// A token valid for an hour. The undo window of issue #3033 is not
    /// built yet, so the fixture sets the bound itself.
    fn bounded(token: UndoToken) -> UndoToken {
        token.with_valid_until(Timestamp::now() + SignedDuration::from_hours(1))
    }

    /// The echo of a precondition, so the effect keeps the token.
    fn echoed(executed: Executed, ctx: &ToolContext) -> Executed {
        match ctx.precondition.clone() {
            Some(sent) => executed.with_precondition_echo(sent),
            None => executed,
        }
    }

    /// A counter with a write counter that only goes up: a `VersionCas`
    /// target. Every write bumps the version, also a no-op write.
    #[derive(Debug, Default)]
    pub struct Counter {
        state: Mutex<(i64, u64)>,
        /// A concurrent write of this value lands between the read of the
        /// fence branch and its guarded write.
        race: Mutex<Option<i64>>,
    }

    impl Counter {
        pub fn new() -> Arc<Self> {
            Arc::new(Self::default())
        }

        /// The value and the version.
        pub fn read(&self) -> (i64, u64) {
            *lock(&self.state)
        }

        /// A write of `value` that lands only at `version`, atomically.
        pub fn write_if(&self, version: Option<u64>, value: Option<i64>) -> bool {
            let mut state = lock(&self.state);
            if version.is_some_and(|version| version != state.1) {
                return false;
            }
            if let Some(value) = value {
                state.0 = value;
            }
            state.1 += 1;
            true
        }

        /// Another writer, with no guard.
        pub fn concurrent(&self, value: i64) {
            self.write_if(None, Some(value));
        }

        /// Land a concurrent write of `value` inside the next undo.
        pub fn race_next_undo(&self, value: i64) {
            *lock(&self.race) = Some(value);
        }
    }

    fn version_of(precondition: Option<&Precondition>) -> Option<u64> {
        match precondition {
            Some(Precondition::IfMatch { version }) => version.parse().ok(),
            _ => None,
        }
    }

    impl Tool for Counter {
        fn name(&self) -> &'static str {
            "set"
        }

        fn description(&self) -> &'static str {
            "Set the counter."
        }

        fn input_schema(&self) -> Value {
            json!({"type": "object"})
        }

        fn effect(&self) -> ToolEffect {
            ToolEffect::Write
        }

        fn captures(&self) -> bool {
            true
        }

        fn compensates(&self) -> bool {
            true
        }

        fn fence(&self) -> Fence {
            Fence::VersionCas
        }

        fn classify<'a>(
            &'a self,
            _input: Value,
            _ctx: &'a ToolContext,
        ) -> BoxFuture<'a, Result<Classified, AgentError>> {
            let (value, version) = self.read();
            let target = TargetRef::new("counter:1").expect("a short target");
            let classified = Classified::new(Reversibility::Clean, target)
                .with_precondition(Precondition::IfMatch {
                    version: version.to_string(),
                })
                .with_before(BeforeImage::inline(json!(value)))
                .with_fence(Fence::VersionCas);
            Box::pin(std::future::ready(Ok(classified)))
        }

        fn execute<'a>(
            &'a self,
            _input: Value,
            _ctx: &'a ToolContext,
        ) -> BoxFuture<'a, Result<Value, AgentError>> {
            let err = AgentError::new(ErrorKind::Refused, "a guarded tool");
            Box::pin(std::future::ready(Err(err)))
        }

        fn execute_effect<'a>(
            &'a self,
            input: Value,
            ctx: &'a ToolContext,
        ) -> BoxFuture<'a, Result<Executed, AgentError>> {
            let Some(v0) = version_of(ctx.precondition.as_ref()) else {
                let err = AgentError::new(ErrorKind::Refused, "no If-Match");
                return Box::pin(std::future::ready(Err(err)));
            };
            let before = self.read().0;
            if !self.write_if(Some(v0), input["n"].as_i64()) {
                let err = AgentError::new(ErrorKind::Refused, "the version moved");
                return Box::pin(std::future::ready(Err(err)));
            }
            let target = TargetRef::new("counter:1").expect("a short target");
            let data = json!({"value": before, "v0": v0.to_string()});
            let token = UndoToken::new(ctx.effect_key(), target, Inverse::Native { data })
                .with_before_image_ref(BeforeImageRef::Capture)
                .with_post_version((v0 + 1).to_string())
                .with_fence(Fence::VersionCas);
            let executed = Executed::new(json!({"set": input["n"]})).with_undo(bounded(token));
            Box::pin(std::future::ready(Ok(echoed(executed, ctx))))
        }

        fn compensate<'a>(
            &'a self,
            token: &'a UndoToken,
            _ctx: &'a ToolContext,
        ) -> BoxFuture<'a, Result<CompensationStatus, AgentError>> {
            let Inverse::Native { data } = token.inverse() else {
                return Box::pin(std::future::ready(Ok(CompensationStatus::Unsupported)));
            };
            let v0 = data["v0"].as_str().map(str::to_owned);
            let current = self.read().1.to_string();
            let Some(plan) = plan_fence(token, v0.as_deref(), Some(&current)) else {
                return Box::pin(std::future::ready(Ok(CompensationStatus::Unsupported)));
            };
            let race = lock(&self.race).take();
            if let Some(value) = race {
                self.concurrent(value);
            }
            let landed = match plan.step() {
                FenceStep::Undo => self.write_if(version_of(plan.guard()), data["value"].as_i64()),
                FenceStep::Bump => self.write_if(version_of(plan.guard()), None),
                FenceStep::Conflict => false,
            };
            Box::pin(std::future::ready(Ok(plan.status(landed))))
        }
    }

    /// One object slot of [`Objects`].
    #[derive(Debug, Clone, PartialEq, Eq)]
    pub enum Slot {
        /// A live object with its body.
        Live { body: String, version: u64 },
        /// A deleted object or a tombstone. The name stays taken for good.
        Reserved { version: u64 },
    }

    impl Slot {
        const fn version(&self) -> u64 {
            match self {
                Self::Live { version, .. } | Self::Reserved { version } => *version,
            }
        }
    }

    /// An object store that creates at a name only while it is absent: a
    /// `KeyedCreate` target. Each change of a slot bumps its version.
    #[derive(Debug, Default)]
    pub struct Objects {
        slots: Mutex<HashMap<String, Slot>>,
    }

    impl Objects {
        pub fn new() -> Arc<Self> {
            Arc::new(Self::default())
        }

        pub fn slot(&self, name: &str) -> Option<Slot> {
            lock(&self.slots).get(name).cloned()
        }

        /// A create of `body` at `name` that lands only while it is absent.
        pub fn create_if_absent(&self, name: &str, body: &str) -> bool {
            let mut slots = lock(&self.slots);
            if slots.contains_key(name) {
                return false;
            }
            let live = Slot::Live {
                body: body.to_owned(),
                version: 1,
            };
            slots.insert(name.to_owned(), live);
            true
        }

        /// Another writer edits the object at `name`, with no guard.
        pub fn edit(&self, name: &str, body: &str) {
            let mut slots = lock(&self.slots);
            if let Some(slot) = slots.get_mut(name) {
                *slot = Slot::Live {
                    body: body.to_owned(),
                    version: slot.version() + 1,
                };
            }
        }

        /// Delete the object at `name` while it is at `version`, and keep
        /// the name reserved.
        fn delete_if(&self, name: &str, version: u64) -> bool {
            let mut slots = lock(&self.slots);
            match slots.get_mut(name) {
                Some(slot @ Slot::Live { .. }) if slot.version() == version => {
                    *slot = Slot::Reserved {
                        version: version + 1,
                    };
                    true
                }
                _ => false,
            }
        }

        /// A tombstone at `name` that lands only while it is absent.
        fn tombstone_if_absent(&self, name: &str) -> bool {
            let mut slots = lock(&self.slots);
            if slots.contains_key(name) {
                return false;
            }
            slots.insert(name.to_owned(), Slot::Reserved { version: 1 });
            true
        }
    }

    impl Tool for Objects {
        fn name(&self) -> &'static str {
            "put"
        }

        fn description(&self) -> &'static str {
            "Create an object."
        }

        fn input_schema(&self) -> Value {
            json!({"type": "object"})
        }

        fn effect(&self) -> ToolEffect {
            ToolEffect::Write
        }

        fn captures(&self) -> bool {
            true
        }

        fn compensates(&self) -> bool {
            true
        }

        fn fence(&self) -> Fence {
            Fence::KeyedCreate
        }

        fn classify<'a>(
            &'a self,
            _input: Value,
            ctx: &'a ToolContext,
        ) -> BoxFuture<'a, Result<Classified, AgentError>> {
            let name = ctx.effect_key();
            let target = TargetRef::new(name.clone()).expect("a short target");
            let classified = Classified::new(Reversibility::Clean, target)
                .with_precondition(Precondition::IfAbsent { name })
                .with_fence(Fence::KeyedCreate);
            Box::pin(std::future::ready(Ok(classified)))
        }

        fn execute<'a>(
            &'a self,
            _input: Value,
            _ctx: &'a ToolContext,
        ) -> BoxFuture<'a, Result<Value, AgentError>> {
            let err = AgentError::new(ErrorKind::Refused, "a guarded tool");
            Box::pin(std::future::ready(Err(err)))
        }

        fn execute_effect<'a>(
            &'a self,
            input: Value,
            ctx: &'a ToolContext,
        ) -> BoxFuture<'a, Result<Executed, AgentError>> {
            let Some(Precondition::IfAbsent { name }) = ctx.precondition.clone() else {
                let err = AgentError::new(ErrorKind::Refused, "no If-Absent");
                return Box::pin(std::future::ready(Err(err)));
            };
            let body = input["body"].as_str().unwrap_or_default();
            if !self.create_if_absent(&name, body) {
                let err = AgentError::new(ErrorKind::Refused, "the name is taken");
                return Box::pin(std::future::ready(Err(err)));
            }
            let target = TargetRef::new(name).expect("a short target");
            let token = UndoToken::new(ctx.effect_key(), target, Inverse::Discard)
                .with_post_version("1")
                .with_fence(Fence::KeyedCreate);
            let executed = Executed::new(json!({"created": true})).with_undo(bounded(token));
            Box::pin(std::future::ready(Ok(echoed(executed, ctx))))
        }

        fn compensate<'a>(
            &'a self,
            token: &'a UndoToken,
            _ctx: &'a ToolContext,
        ) -> BoxFuture<'a, Result<CompensationStatus, AgentError>> {
            let name = token.key();
            let current = self.slot(name).map(|slot| slot.version().to_string());
            let Some(plan) = plan_fence(token, None, current.as_deref()) else {
                return Box::pin(std::future::ready(Ok(CompensationStatus::Unsupported)));
            };
            let landed = match plan.guard() {
                Some(Precondition::IfMatch { version }) => version
                    .parse()
                    .is_ok_and(|version| self.delete_if(name, version)),
                Some(Precondition::IfAbsent { name }) => self.tombstone_if_absent(name),
                _ => false,
            };
            Box::pin(std::future::ready(Ok(plan.status(landed))))
        }
    }

    fn harness(tool: Arc<dyn Tool>) -> AgentHarness {
        AgentHarness::new(ScriptedModel::new(Vec::new())).tool(tool)
    }

    /// An opted-in request of the call of `name` with `arguments`.
    fn request(name: &str, arguments: &Value) -> ToolCallRequest {
        serde_json::from_value(json!({
            "run_id": RUN,
            "step": STEP,
            "call": {"id": CALL, "name": name, "arguments": arguments},
            "principal": {"end_user_id": "u-1"},
            "rev": {
                "bound": "irreversible",
                "scope": "write",
                "retriable": false,
                "speculative": false,
                "mode": "enforce",
                "vocab": 1
            }
        }))
        .expect("the request decodes")
    }

    async fn capture(harness: &AgentHarness, request: &ToolCallRequest) -> Classified {
        let captured = harness
            .tool_capture(
                CaptureRequest::new(request.clone()),
                CancellationToken::new(),
                None,
            )
            .await
            .expect("a capture");
        let Captured::Classified { classified } = captured else {
            panic!("expected an accepted capture, got {captured:?}");
        };
        classified
    }

    /// Capture, then run the forward through the effect activity with the
    /// captured precondition and an undo intent. Returns the forward
    /// request and its outcome.
    async fn forward(
        harness: &AgentHarness,
        name: &str,
        arguments: &Value,
    ) -> (ToolCallRequest, ToolOutcome) {
        let mut request = request(name, arguments);
        let classified = capture(harness, &request).await;
        request.precondition = classified.precondition().cloned();
        request.undo_intent = Some(UndoIntent::Token);
        let outcome = harness
            .tool_effect_with_starts(request.clone(), CancellationToken::new(), None, 0)
            .await
            .expect("an outcome");
        assert!(!outcome.is_error, "{outcome:?}");
        (request, outcome)
    }

    async fn undo(
        harness: &AgentHarness,
        forward: &ToolCallRequest,
        token: &UndoToken,
    ) -> CompensationStatus {
        harness
            .compensate_call_with_starts(forward, token, CancellationToken::new(), None, 0)
            .await
            .expect("a status")
            .status
    }

    fn token_of(outcome: &ToolOutcome) -> UndoToken {
        outcome
            .undo
            .as_deref()
            .cloned()
            .expect("the effect keeps the token")
    }

    /// Issue #3039, the failing test first (R25, criterion 8.2). A
    /// concurrent write lands between the forward and the undo. The undo
    /// gives `Conflict` and keeps the bytes of the concurrent writer.
    #[tokio::test]
    async fn a_concurrent_write_then_undo_is_a_conflict_and_the_bytes_stay() {
        let counter = Counter::new();
        let worker = harness(Arc::clone(&counter) as Arc<dyn Tool>);
        let (request, outcome) = forward(&worker, "set", &json!({"n": 7})).await;
        assert_eq!(counter.read(), (7, 1));
        counter.concurrent(42);
        let status = undo(&worker, &request, &token_of(&outcome)).await;
        assert_eq!(status, CompensationStatus::Conflict);
        assert_eq!(counter.read(), (42, 2), "the undo wrote nothing");
    }

    /// Issue #3039 (R25). A concurrent write lands after the undo read the
    /// target at the post version and before its guarded restore. The guard
    /// fails, so the undo gives `Conflict` and writes nothing.
    #[tokio::test]
    async fn a_write_between_the_read_and_the_restore_is_a_conflict() {
        let counter = Counter::new();
        let worker = harness(Arc::clone(&counter) as Arc<dyn Tool>);
        let (request, outcome) = forward(&worker, "set", &json!({"n": 7})).await;
        counter.race_next_undo(42);
        let status = undo(&worker, &request, &token_of(&outcome)).await;
        assert_eq!(status, CompensationStatus::Conflict);
        assert_eq!(counter.read(), (42, 2), "the restore never overwrote it");
    }

    /// Issue #3039 (V18). With no concurrent write, the undo restores at
    /// the post-call version. A late forward at `v0` then fails.
    #[tokio::test]
    async fn an_undo_at_the_post_version_restores_and_a_late_forward_fails() {
        let counter = Counter::new();
        let worker = harness(Arc::clone(&counter) as Arc<dyn Tool>);
        let (request, outcome) = forward(&worker, "set", &json!({"n": 7})).await;
        let status = undo(&worker, &request, &token_of(&outcome)).await;
        assert_eq!(status, CompensationStatus::Restored);
        assert_eq!(counter.read(), (0, 2), "the before-image is back");
        assert!(
            !counter.write_if(Some(0), Some(7)),
            "the forward precondition stays false"
        );
        assert_eq!(counter.read(), (0, 2));
    }

    /// Issue #3039 (V18, K5). The forward has not landed when the undo
    /// runs. The fencing write bumps the version at `v0`, so the delayed
    /// forward fails when it arrives.
    #[tokio::test]
    async fn an_undo_before_the_forward_landed_fences_the_delayed_forward() {
        let counter = Counter::new();
        let worker = harness(Arc::clone(&counter) as Arc<dyn Tool>);
        let mut request = request("set", &json!({"n": 7}));
        let classified = capture(&worker, &request).await;
        request.precondition = classified.precondition().cloned();
        request.undo_intent = Some(UndoIntent::Token);
        let target = TargetRef::new("counter:1").expect("a short target");
        let data = json!({"value": 0, "v0": "0"});
        let token = UndoToken::new(
            effect_key(KeyPurpose::Forward, RUN, STEP, CALL),
            target,
            Inverse::Native { data },
        )
        .with_post_version("1")
        .with_fence(Fence::VersionCas);
        let status = undo(&worker, &request, &bounded(token)).await;
        assert_eq!(status, CompensationStatus::Fenced);
        assert_eq!(counter.read(), (0, 1), "a no-op write bumped the version");

        let late = worker
            .tool_effect_with_starts(request, CancellationToken::new(), None, 0)
            .await
            .expect("an outcome");
        assert!(late.is_error, "the delayed forward fails: {late:?}");
        assert_eq!(counter.read(), (0, 1), "the forward never landed");
    }

    /// Issue #3039 (R25). A `KeyedCreate` forward, then a concurrent edit
    /// of the object, then the undo: `Conflict`, and the object stays.
    #[tokio::test]
    async fn a_keyed_create_edit_then_undo_is_a_conflict_and_the_object_stays() {
        let objects = Objects::new();
        let worker = harness(Arc::clone(&objects) as Arc<dyn Tool>);
        let (request, outcome) = forward(&worker, "put", &json!({"body": "a"})).await;
        let name = effect_key(KeyPurpose::Forward, RUN, STEP, CALL);
        objects.edit(&name, "b");
        let status = undo(&worker, &request, &token_of(&outcome)).await;
        assert_eq!(status, CompensationStatus::Conflict);
        let edited = Slot::Live {
            body: "b".to_owned(),
            version: 2,
        };
        assert_eq!(objects.slot(&name), Some(edited), "the object stays");
    }

    /// Issue #3039 (V18). A `KeyedCreate` undo at the post-call version
    /// deletes the object and keeps the name reserved. A zombie create at
    /// the name then fails.
    #[tokio::test]
    async fn a_keyed_create_undo_deletes_and_keeps_the_name_reserved() {
        let objects = Objects::new();
        let worker = harness(Arc::clone(&objects) as Arc<dyn Tool>);
        let (request, outcome) = forward(&worker, "put", &json!({"body": "a"})).await;
        let name = effect_key(KeyPurpose::Forward, RUN, STEP, CALL);
        let status = undo(&worker, &request, &token_of(&outcome)).await;
        assert_eq!(status, CompensationStatus::Restored);
        assert_eq!(objects.slot(&name), Some(Slot::Reserved { version: 2 }));
        assert!(
            !objects.create_if_absent(&name, "zombie"),
            "the name stays taken"
        );
    }

    /// Issue #3039 (V18, K5). The create has not landed when the undo runs.
    /// A tombstone at the name gives `Fenced`, and the delayed create fails.
    #[tokio::test]
    async fn an_absent_keyed_create_gets_a_tombstone_and_the_late_create_fails() {
        let objects = Objects::new();
        let worker = harness(Arc::clone(&objects) as Arc<dyn Tool>);
        let name = effect_key(KeyPurpose::Forward, RUN, STEP, CALL);
        let target = TargetRef::new(name.clone()).expect("a short target");
        let token = UndoToken::new(name.clone(), target, Inverse::Discard)
            .with_post_version("1")
            .with_fence(Fence::KeyedCreate);
        let request = request("put", &json!({"body": "a"}));
        let status = undo(&worker, &request, &bounded(token)).await;
        assert_eq!(status, CompensationStatus::Fenced);
        assert_eq!(objects.slot(&name), Some(Slot::Reserved { version: 1 }));
        assert!(
            !objects.create_if_absent(&name, "a"),
            "the late create fails"
        );
    }

    /// A capturing tool that returns one fixed capture. It declares the
    /// fence of the capture unless the second field names another one.
    #[derive(Debug)]
    struct Fixed(Classified, Option<Fence>);

    impl Tool for Fixed {
        fn name(&self) -> &'static str {
            "fixed"
        }

        fn description(&self) -> &'static str {
            "Write a remote target."
        }

        fn input_schema(&self) -> Value {
            json!({"type": "object"})
        }

        fn effect(&self) -> ToolEffect {
            ToolEffect::Write
        }

        fn captures(&self) -> bool {
            true
        }

        fn fence(&self) -> Fence {
            self.1.unwrap_or_else(|| self.0.fence())
        }

        fn classify<'a>(
            &'a self,
            _input: Value,
            _ctx: &'a ToolContext,
        ) -> BoxFuture<'a, Result<Classified, AgentError>> {
            Box::pin(std::future::ready(Ok(self.0.clone())))
        }

        fn execute<'a>(
            &'a self,
            _input: Value,
            _ctx: &'a ToolContext,
        ) -> BoxFuture<'a, Result<Value, AgentError>> {
            Box::pin(std::future::ready(Ok(json!({}))))
        }
    }

    /// Issue #3039 (section 5.4, remote fence). A target outside the
    /// workspace is `Clean` only with a fence that the forward carries.
    /// With no fence, or a claim with no matching precondition, the capture
    /// records `Residue` and no fence. The class never goes up. A
    /// `KeyedCreate` claim counts only at the forward key itself, not at a
    /// longer name that holds it (review fix of #3052).
    #[tokio::test]
    async fn a_target_with_no_fence_reads_residue() {
        let key = effect_key(KeyPurpose::Forward, RUN, STEP, CALL);
        let target = || TargetRef::new("remote:1").expect("a short target");
        let clean = || Classified::new(Reversibility::Clean, target());
        let if_match = Precondition::IfMatch {
            version: "3".to_owned(),
        };
        let at_key = Precondition::IfAbsent { name: key.clone() };
        let holds_key = Precondition::IfAbsent {
            name: format!("obj/{key}"),
        };
        let elsewhere = Precondition::IfAbsent {
            name: "obj/fixed-name".to_owned(),
        };
        let cases = [
            (clean(), Reversibility::Residue, Fence::None),
            (
                clean().with_fence(Fence::HarnessHistory),
                Reversibility::Residue,
                Fence::None,
            ),
            (
                clean().with_fence(Fence::VersionCas),
                Reversibility::Residue,
                Fence::None,
            ),
            (
                clean()
                    .with_fence(Fence::VersionCas)
                    .with_precondition(at_key.clone()),
                Reversibility::Residue,
                Fence::None,
            ),
            (
                clean()
                    .with_fence(Fence::KeyedCreate)
                    .with_precondition(holds_key),
                Reversibility::Residue,
                Fence::None,
            ),
            (
                clean()
                    .with_fence(Fence::KeyedCreate)
                    .with_precondition(elsewhere),
                Reversibility::Residue,
                Fence::None,
            ),
            (
                clean()
                    .with_fence(Fence::KeyedCreate)
                    .with_precondition(if_match.clone()),
                Reversibility::Residue,
                Fence::None,
            ),
            (
                clean()
                    .with_fence(Fence::VersionCas)
                    .with_precondition(if_match.clone()),
                Reversibility::Clean,
                Fence::VersionCas,
            ),
            (
                clean()
                    .with_fence(Fence::KeyedCreate)
                    .with_precondition(at_key),
                Reversibility::Clean,
                Fence::KeyedCreate,
            ),
            (
                Classified::new(Reversibility::Irreversible, target())
                    .with_fence(Fence::VersionCas)
                    .with_precondition(if_match),
                Reversibility::Irreversible,
                Fence::VersionCas,
            ),
            (
                Classified::new(Reversibility::Residue, target()),
                Reversibility::Residue,
                Fence::None,
            ),
        ];
        for (claimed, class, fence) in cases {
            let at = format!("{claimed:?}");
            let worker = harness(Arc::new(Fixed(claimed.clone(), None)));
            let recorded = capture(&worker, &request("fixed", &json!({}))).await;
            assert_eq!(recorded.class(), class, "{at}");
            assert_eq!(recorded.fence(), fence, "{at}");
            assert_eq!(recorded.precondition(), claimed.precondition(), "{at}");
            assert_eq!(recorded.target(), claimed.target(), "{at}");
        }
    }

    /// Issue #3040. A capture that claims a fence the tool does not declare
    /// records no fence, so the class is `Residue`. The startup lint and the
    /// conformance kit read only the declared fence.
    #[tokio::test]
    async fn a_claimed_fence_counts_only_when_the_tool_declares_it() {
        let target = || TargetRef::new("remote:1").expect("a short target");
        let cas = Classified::new(Reversibility::Clean, target())
            .with_fence(Fence::VersionCas)
            .with_precondition(Precondition::IfMatch {
                version: "3".to_owned(),
            });
        for declared in [Fence::None, Fence::KeyedCreate, Fence::HarnessHistory] {
            let worker = harness(Arc::new(Fixed(cas.clone(), Some(declared))));
            let recorded = capture(&worker, &request("fixed", &json!({}))).await;
            assert_eq!(recorded.fence(), Fence::None, "{declared:?}");
            assert_eq!(recorded.class(), Reversibility::Residue, "{declared:?}");
        }
        let worker = harness(Arc::new(Fixed(cas, Some(Fence::VersionCas))));
        let recorded = capture(&worker, &request("fixed", &json!({}))).await;
        assert_eq!(recorded.fence(), Fence::VersionCas);
        assert_eq!(recorded.class(), Reversibility::Clean);
    }
}

/// Issue #3040. The conformance kit of the remote fences.
///
/// Each fixture tool declares `VersionCas` or `KeyedCreate` and gives a
/// fence case over an in-memory target. The target lands a concurrent write
/// inside the next write of the tool when the kit arms a race. A sound tool
/// passes each scenario. Each flawed tool skips the atomic check in one
/// place, and the kit names the scenario that catches it.
mod conformance {
    use std::collections::HashMap;
    use std::sync::{Arc, Mutex, PoisonError};

    use autumn_harvest::jiff::{SignedDuration, Timestamp};
    use autumn_harvest_agent::model::BoxFuture;
    use autumn_harvest_agent::reversibility::conformance::{
        CaseCall, CaseRig, ConformanceError, Failure, FenceCase, FenceTarget, SCENARIOS, Scenario,
        check, check_each,
    };
    use autumn_harvest_agent::reversibility::kernel::FenceStep;
    use autumn_harvest_agent::reversibility::{
        BeforeImage, Classified, CompensationStatus, Executed, Fence, Finding, Inverse,
        Precondition, Reversibility, TargetRef, ToolLint, UndoToken, lint_tool, plan_fence,
    };
    use autumn_harvest_agent::skill::load_skill_tool;
    use autumn_harvest_agent::{AgentError, ErrorKind, Tool, ToolContext, ToolEffect};
    use serde_json::{Value, json};

    use super::{memory_tool, swarm_tools};

    fn lock<T>(mutex: &Mutex<T>) -> std::sync::MutexGuard<'_, T> {
        mutex.lock().unwrap_or_else(PoisonError::into_inner)
    }

    fn ready<'a, T: Send + 'a>(value: T) -> BoxFuture<'a, T> {
        Box::pin(std::future::ready(value))
    }

    fn refused<'a, T: Send + 'a>(why: &str) -> BoxFuture<'a, Result<T, AgentError>> {
        ready(Err(AgentError::new(ErrorKind::Refused, why)))
    }

    /// A token valid for an hour. The undo window of issue #3033 is not
    /// built yet, so the fixture sets the bound itself.
    fn bounded(token: UndoToken) -> UndoToken {
        token.with_valid_until(Timestamp::now() + SignedDuration::from_hours(1))
    }

    /// The echo of the precondition, so the effect keeps the token.
    fn echoed(executed: Executed, ctx: &ToolContext) -> Executed {
        match ctx.precondition.clone() {
            Some(sent) => executed.with_precondition_echo(sent),
            None => executed,
        }
    }

    fn version_of(precondition: Option<&Precondition>) -> Option<u64> {
        match precondition {
            Some(Precondition::IfMatch { version }) => version.parse().ok(),
            _ => None,
        }
    }

    /// Where a flawed fixture skips the atomic check.
    pub mod flaw {
        /// No flaw.
        pub const NONE: u8 = 0;
        /// The forward ignores its precondition.
        pub const SKIP_CHECK: u8 = 1;
        /// The forward checks the version, then writes in a second step.
        pub const CHECK_THEN_WRITE: u8 = 2;
        /// The undo checks the version, then writes in a second step.
        pub const UNDO_CHECK_THEN_WRITE: u8 = 3;
        /// The undo restores with no fence plan.
        pub const BLIND_UNDO: u8 = 4;
    }

    /// The value and the version of a [`Cell`].
    #[derive(Debug, Default)]
    struct CellState {
        value: i64,
        version: u64,
        armed: bool,
        raced: Option<String>,
    }

    /// A `VersionCas` target: a value with a write counter that only goes
    /// up. An armed race lands inside the next write, before its guard.
    #[derive(Debug, Default)]
    pub struct Cell {
        state: Mutex<CellState>,
    }

    impl Cell {
        fn seen(state: &CellState) -> String {
            format!("{}@{}", state.value, state.version)
        }

        fn read(&self) -> (i64, u64) {
            let state = lock(&self.state);
            (state.value, state.version)
        }

        /// A write of `value` that lands only at `guard`, atomically. An
        /// armed race lands first.
        fn write(&self, guard: Option<u64>, value: Option<i64>) -> bool {
            let mut state = lock(&self.state);
            if std::mem::take(&mut state.armed) {
                state.value = 42;
                state.version += 1;
                state.raced = Some(Self::seen(&state));
            }
            if guard.is_some_and(|guard| guard != state.version) {
                return false;
            }
            if let Some(value) = value {
                state.value = value;
            }
            state.version += 1;
            true
        }
    }

    impl FenceTarget for Cell {
        fn observe<'a>(&'a self, _call: &'a CaseCall) -> BoxFuture<'a, Result<String, AgentError>> {
            ready(Ok(Self::seen(&lock(&self.state))))
        }

        fn interfere<'a>(
            &'a self,
            _call: &'a CaseCall,
        ) -> BoxFuture<'a, Result<String, AgentError>> {
            let mut state = lock(&self.state);
            state.value = 99;
            state.version += 1;
            let seen = Self::seen(&state);
            drop(state);
            ready(Ok(seen))
        }

        fn arm_race<'a>(&'a self, _call: &'a CaseCall) -> BoxFuture<'a, Result<(), AgentError>> {
            lock(&self.state).armed = true;
            ready(Ok(()))
        }

        fn raced<'a>(
            &'a self,
            _call: &'a CaseCall,
        ) -> BoxFuture<'a, Result<Option<String>, AgentError>> {
            ready(Ok(lock(&self.state).raced.clone()))
        }
    }

    /// A `VersionCas` tool that sets the value of a [`Cell`]. `FLAW` names
    /// where it skips the atomic check.
    #[derive(Debug, Default)]
    pub struct CasTool<const FLAW: u8> {
        cell: Arc<Cell>,
    }

    fn cas_rig<const FLAW: u8>() -> CaseRig {
        let cell = Arc::new(Cell::default());
        let tool = CasTool::<FLAW> {
            cell: Arc::clone(&cell),
        };
        CaseRig::new(Arc::new(tool), cell, json!({"n": 7}))
    }

    impl<const FLAW: u8> CasTool<FLAW> {
        /// The forward write of `n` under the guard `v0`.
        fn forward(&self, v0: u64, n: Option<i64>) -> bool {
            match FLAW {
                flaw::SKIP_CHECK => self.cell.write(None, n),
                flaw::CHECK_THEN_WRITE => self.cell.read().1 == v0 && self.cell.write(None, n),
                _ => self.cell.write(Some(v0), n),
            }
        }

        /// The undo write of `value` under the guard of the plan.
        fn restore(&self, guard: Option<u64>, value: Option<i64>) -> bool {
            if FLAW == flaw::UNDO_CHECK_THEN_WRITE {
                guard == Some(self.cell.read().1) && self.cell.write(None, value)
            } else {
                self.cell.write(guard, value)
            }
        }
    }

    impl<const FLAW: u8> Tool for CasTool<FLAW> {
        fn name(&self) -> &'static str {
            "cas_set"
        }

        fn description(&self) -> &'static str {
            "Set a remote value."
        }

        fn input_schema(&self) -> Value {
            json!({"type": "object"})
        }

        fn effect(&self) -> ToolEffect {
            ToolEffect::Write
        }

        fn captures(&self) -> bool {
            true
        }

        fn compensates(&self) -> bool {
            true
        }

        fn fence(&self) -> Fence {
            Fence::VersionCas
        }

        fn fence_case(&self) -> Option<FenceCase> {
            Some(FenceCase::new(cas_rig::<FLAW>))
        }

        fn classify<'a>(
            &'a self,
            _input: Value,
            _ctx: &'a ToolContext,
        ) -> BoxFuture<'a, Result<Classified, AgentError>> {
            let (value, version) = self.cell.read();
            let target = TargetRef::new("cell:1").expect("a short target");
            let classified = Classified::new(Reversibility::Clean, target)
                .with_precondition(Precondition::IfMatch {
                    version: version.to_string(),
                })
                .with_before(BeforeImage::inline(json!(value)))
                .with_fence(Fence::VersionCas);
            ready(Ok(classified))
        }

        fn execute<'a>(
            &'a self,
            _input: Value,
            _ctx: &'a ToolContext,
        ) -> BoxFuture<'a, Result<Value, AgentError>> {
            refused("a guarded tool")
        }

        fn execute_effect<'a>(
            &'a self,
            input: Value,
            ctx: &'a ToolContext,
        ) -> BoxFuture<'a, Result<Executed, AgentError>> {
            let Some(v0) = version_of(ctx.precondition.as_ref()) else {
                return refused("no If-Match");
            };
            let before = self.cell.read().0;
            if !self.forward(v0, input["n"].as_i64()) {
                return refused("the version moved");
            }
            let post = self.cell.read().1;
            let target = TargetRef::new("cell:1").expect("a short target");
            let data = json!({"value": before, "v0": v0.to_string()});
            let token = UndoToken::new(ctx.effect_key(), target, Inverse::Native { data })
                .with_post_version(post.to_string())
                .with_fence(Fence::VersionCas);
            let executed = Executed::new(json!({"set": input["n"]})).with_undo(bounded(token));
            ready(Ok(echoed(executed, ctx)))
        }

        fn compensate<'a>(
            &'a self,
            token: &'a UndoToken,
            _ctx: &'a ToolContext,
        ) -> BoxFuture<'a, Result<CompensationStatus, AgentError>> {
            let Inverse::Native { data } = token.inverse() else {
                return ready(Ok(CompensationStatus::Unsupported));
            };
            let value = data["value"].as_i64();
            if FLAW == flaw::BLIND_UNDO {
                self.cell.write(None, value);
                return ready(Ok(CompensationStatus::Restored));
            }
            let v0 = data["v0"].as_str().map(str::to_owned);
            let current = self.cell.read().1.to_string();
            let Some(plan) = plan_fence(token, v0.as_deref(), Some(&current)) else {
                return ready(Ok(CompensationStatus::Unsupported));
            };
            let guard = version_of(plan.guard());
            let landed = match plan.step() {
                FenceStep::Undo => self.restore(guard, value),
                FenceStep::Bump => self.restore(guard, None),
                FenceStep::Conflict => false,
            };
            ready(Ok(plan.status(landed)))
        }
    }

    /// One object slot of [`Bucket`]. A deleted name stays reserved.
    #[derive(Debug, Clone, PartialEq, Eq)]
    enum Slot {
        Live { body: String, version: u64 },
        Reserved { version: u64 },
    }

    impl Slot {
        const fn version(&self) -> u64 {
            match self {
                Self::Live { version, .. } | Self::Reserved { version } => *version,
            }
        }
    }

    #[derive(Debug, Default)]
    struct BucketState {
        slots: HashMap<String, Slot>,
        armed: Option<String>,
        raced: Option<String>,
    }

    impl BucketState {
        fn seen(&self, name: &str) -> String {
            format!("{:?}", self.slots.get(name))
        }

        /// Another writer creates or edits the object at `name`.
        fn other_writer(&mut self, name: &str) {
            let version = self.slots.get(name).map_or(0, Slot::version);
            let live = Slot::Live {
                body: "other".to_owned(),
                version: version + 1,
            };
            self.slots.insert(name.to_owned(), live);
        }

        /// Land an armed race at `name` before a write reaches it.
        fn fire(&mut self, name: &str) {
            if self.armed.as_deref() == Some(name) {
                self.armed = None;
                self.other_writer(name);
                self.raced = Some(self.seen(name));
            }
        }
    }

    /// A `KeyedCreate` target: an object store that creates at a name only
    /// while it is absent, and keeps a deleted name reserved.
    #[derive(Debug, Default)]
    pub struct Bucket {
        state: Mutex<BucketState>,
    }

    impl Bucket {
        fn version(&self, name: &str) -> Option<u64> {
            lock(&self.state).slots.get(name).map(Slot::version)
        }

        fn create(&self, name: &str, body: &str, guarded: bool) -> bool {
            let mut state = lock(&self.state);
            state.fire(name);
            let version = state.slots.get(name).map(Slot::version);
            if guarded && version.is_some() {
                return false;
            }
            let live = Slot::Live {
                body: body.to_owned(),
                version: version.map_or(1, |version| version + 1),
            };
            state.slots.insert(name.to_owned(), live);
            true
        }

        fn delete_if(&self, name: &str, version: u64) -> bool {
            let mut state = lock(&self.state);
            state.fire(name);
            match state.slots.get_mut(name) {
                Some(slot @ Slot::Live { .. }) if slot.version() == version => {
                    *slot = Slot::Reserved {
                        version: version + 1,
                    };
                    true
                }
                _ => false,
            }
        }

        fn tombstone_if_absent(&self, name: &str) -> bool {
            let mut state = lock(&self.state);
            state.fire(name);
            if state.slots.contains_key(name) {
                return false;
            }
            state
                .slots
                .insert(name.to_owned(), Slot::Reserved { version: 1 });
            true
        }
    }

    impl FenceTarget for Bucket {
        fn observe<'a>(&'a self, call: &'a CaseCall) -> BoxFuture<'a, Result<String, AgentError>> {
            ready(Ok(lock(&self.state).seen(&call.forward_key)))
        }

        fn interfere<'a>(
            &'a self,
            call: &'a CaseCall,
        ) -> BoxFuture<'a, Result<String, AgentError>> {
            let mut state = lock(&self.state);
            state.other_writer(&call.forward_key);
            let seen = state.seen(&call.forward_key);
            drop(state);
            ready(Ok(seen))
        }

        fn arm_race<'a>(&'a self, call: &'a CaseCall) -> BoxFuture<'a, Result<(), AgentError>> {
            lock(&self.state).armed = Some(call.forward_key.clone());
            ready(Ok(()))
        }

        fn raced<'a>(
            &'a self,
            _call: &'a CaseCall,
        ) -> BoxFuture<'a, Result<Option<String>, AgentError>> {
            ready(Ok(lock(&self.state).raced.clone()))
        }
    }

    /// A `KeyedCreate` tool that creates an object at the forward key.
    /// `FLAW` names where it skips the atomic check.
    #[derive(Debug, Default)]
    pub struct KeyedTool<const FLAW: u8> {
        bucket: Arc<Bucket>,
    }

    fn keyed_rig<const FLAW: u8>() -> CaseRig {
        let bucket = Arc::new(Bucket::default());
        let tool = KeyedTool::<FLAW> {
            bucket: Arc::clone(&bucket),
        };
        CaseRig::new(Arc::new(tool), bucket, json!({"body": "mine"}))
    }

    impl<const FLAW: u8> Tool for KeyedTool<FLAW> {
        fn name(&self) -> &'static str {
            "keyed_put"
        }

        fn description(&self) -> &'static str {
            "Create a remote object."
        }

        fn input_schema(&self) -> Value {
            json!({"type": "object"})
        }

        fn effect(&self) -> ToolEffect {
            ToolEffect::Write
        }

        fn captures(&self) -> bool {
            true
        }

        fn compensates(&self) -> bool {
            true
        }

        fn fence(&self) -> Fence {
            Fence::KeyedCreate
        }

        fn fence_case(&self) -> Option<FenceCase> {
            Some(FenceCase::new(keyed_rig::<FLAW>))
        }

        fn classify<'a>(
            &'a self,
            _input: Value,
            ctx: &'a ToolContext,
        ) -> BoxFuture<'a, Result<Classified, AgentError>> {
            let name = ctx.effect_key();
            let target = TargetRef::new(name.clone()).expect("a short target");
            let classified = Classified::new(Reversibility::Clean, target)
                .with_precondition(Precondition::IfAbsent { name })
                .with_fence(Fence::KeyedCreate);
            ready(Ok(classified))
        }

        fn execute<'a>(
            &'a self,
            _input: Value,
            _ctx: &'a ToolContext,
        ) -> BoxFuture<'a, Result<Value, AgentError>> {
            refused("a guarded tool")
        }

        fn execute_effect<'a>(
            &'a self,
            input: Value,
            ctx: &'a ToolContext,
        ) -> BoxFuture<'a, Result<Executed, AgentError>> {
            let Some(Precondition::IfAbsent { name }) = ctx.precondition.clone() else {
                return refused("no If-Absent");
            };
            let body = input["body"].as_str().unwrap_or_default();
            if !self.bucket.create(&name, body, FLAW != flaw::SKIP_CHECK) {
                return refused("the name is taken");
            }
            let post = self.bucket.version(&name).unwrap_or_default();
            let target = TargetRef::new(name).expect("a short target");
            let token = UndoToken::new(ctx.effect_key(), target, Inverse::Discard)
                .with_post_version(post.to_string())
                .with_fence(Fence::KeyedCreate);
            let executed = Executed::new(json!({"created": true})).with_undo(bounded(token));
            ready(Ok(echoed(executed, ctx)))
        }

        fn compensate<'a>(
            &'a self,
            token: &'a UndoToken,
            _ctx: &'a ToolContext,
        ) -> BoxFuture<'a, Result<CompensationStatus, AgentError>> {
            let name = token.key();
            let current = self.bucket.version(name).map(|version| version.to_string());
            let Some(plan) = plan_fence(token, None, current.as_deref()) else {
                return ready(Ok(CompensationStatus::Unsupported));
            };
            let landed = match plan.guard() {
                Some(Precondition::IfMatch { version }) => version
                    .parse()
                    .is_ok_and(|version| self.bucket.delete_if(name, version)),
                Some(Precondition::IfAbsent { name }) => self.bucket.tombstone_if_absent(name),
                _ => false,
            };
            ready(Ok(plan.status(landed)))
        }
    }

    /// A tool that declares `VersionCas` and gives no case.
    #[derive(Debug)]
    pub struct Unproven;

    impl Tool for Unproven {
        fn name(&self) -> &'static str {
            "unproven"
        }

        fn description(&self) -> &'static str {
            "Claims a fence with no proof."
        }

        fn input_schema(&self) -> Value {
            json!({"type": "object"})
        }

        fn effect(&self) -> ToolEffect {
            ToolEffect::Write
        }

        fn captures(&self) -> bool {
            true
        }

        fn fence(&self) -> Fence {
            Fence::VersionCas
        }

        fn execute<'a>(
            &'a self,
            _input: Value,
            _ctx: &'a ToolContext,
        ) -> BoxFuture<'a, Result<Value, AgentError>> {
            ready(Ok(json!({})))
        }
    }

    /// A tool whose case builds the sound `CasTool`.
    #[derive(Debug)]
    struct Borrowed;

    impl Tool for Borrowed {
        fn name(&self) -> &'static str {
            "cas_set"
        }

        fn description(&self) -> &'static str {
            "Borrows the case of another tool."
        }

        fn input_schema(&self) -> Value {
            json!({"type": "object"})
        }

        fn fence(&self) -> Fence {
            Fence::VersionCas
        }

        fn fence_case(&self) -> Option<FenceCase> {
            Some(FenceCase::new(cas_rig::<{ flaw::NONE }>))
        }

        fn execute<'a>(
            &'a self,
            _input: Value,
            _ctx: &'a ToolContext,
        ) -> BoxFuture<'a, Result<Value, AgentError>> {
            ready(Ok(json!({})))
        }
    }

    /// The scenario that a flawed tool fails and its failure.
    fn failed(err: ConformanceError) -> (Scenario, Failure) {
        match err {
            ConformanceError::Failed { scenario, failure } => (scenario, failure),
            other => panic!("expected a failed scenario, got {other}"),
        }
    }

    /// Issue #3040, the failing test first. The kit case for each
    /// `VersionCas` or `KeyedCreate` tool: each sound fixture passes every
    /// scenario, and gives no lint finding.
    #[tokio::test]
    async fn the_kit_case_passes_for_each_version_cas_and_keyed_create_tool() {
        let cas = CasTool::<{ flaw::NONE }>::default();
        let keyed = KeyedTool::<{ flaw::NONE }>::default();
        for (tool, fence) in [
            (&cas as &dyn Tool, Fence::VersionCas),
            (&keyed as &dyn Tool, Fence::KeyedCreate),
        ] {
            let conformed = check(tool).await.unwrap_or_else(|err| panic!("{err}"));
            assert_eq!(conformed.tool, tool.name());
            assert_eq!(conformed.fence, fence);
            assert_eq!(conformed.scenarios, SCENARIOS.to_vec());
            assert_eq!(lint_tool(tool), Vec::new(), "{}", tool.name());
        }
    }

    /// Issue #3040. A `VersionCas` fixture that skips the atomic check
    /// fails the scenario that lands a write there.
    #[tokio::test]
    async fn a_version_cas_fixture_that_skips_the_atomic_check_fails() {
        let status = |got| Failure::Status {
            got,
            want: CompensationStatus::Conflict,
        };
        let cases: [(Box<dyn Tool>, Scenario, Failure); 4] = [
            (
                Box::new(CasTool::<{ flaw::SKIP_CHECK }>::default()),
                Scenario::WriteBeforeForward,
                Failure::ForwardLanded,
            ),
            (
                Box::new(CasTool::<{ flaw::CHECK_THEN_WRITE }>::default()),
                Scenario::RaceInForward,
                Failure::ForwardLanded,
            ),
            (
                Box::new(CasTool::<{ flaw::BLIND_UNDO }>::default()),
                Scenario::WriteBeforeUndo,
                status(CompensationStatus::Restored),
            ),
            (
                Box::new(CasTool::<{ flaw::UNDO_CHECK_THEN_WRITE }>::default()),
                Scenario::RaceInUndo,
                status(CompensationStatus::Restored),
            ),
        ];
        for (tool, scenario, failure) in cases {
            let err = check(tool.as_ref()).await.expect_err("the kit fails it");
            assert_eq!(failed(err), (scenario, failure));
        }
    }

    /// Issue #3040. A `KeyedCreate` fixture whose create skips `If-Absent`
    /// writes over the object of another writer, and the kit fails it.
    #[tokio::test]
    async fn a_keyed_create_fixture_that_skips_the_atomic_check_fails() {
        let tool = KeyedTool::<{ flaw::SKIP_CHECK }>::default();
        let err = check(&tool).await.expect_err("the kit fails it");
        assert_eq!(
            failed(err),
            (Scenario::WriteBeforeForward, Failure::ForwardLanded)
        );
    }

    /// Issue #3040. A tool with a remote fence and no case appears in the
    /// startup lint, and the kit refuses it. The kit also refuses a tool
    /// with no fence, and a case that builds another tool.
    #[tokio::test]
    async fn a_tool_with_no_case_appears_in_the_lint() {
        assert_eq!(
            lint_tool(&Unproven),
            vec![ToolLint {
                tool: "unproven".to_owned(),
                finding: Finding::NoFenceCase {
                    fence: Fence::VersionCas
                },
            }],
        );
        let finding = Finding::NoFenceCase {
            fence: Fence::KeyedCreate,
        };
        assert_eq!(finding.code(), "no_fence_case");
        assert_eq!(
            finding.severity(),
            autumn_harvest_agent::reversibility::Severity::Warning
        );
        assert_eq!(
            check(&Unproven).await,
            Err(ConformanceError::NoCase {
                tool: "unproven".to_owned()
            }),
        );
        let plain = memory_tool();
        assert_eq!(
            check(plain.as_ref()).await,
            Err(ConformanceError::NoFence {
                tool: plain.name().to_owned()
            }),
        );
        assert_eq!(
            check(&Borrowed).await,
            Err(ConformanceError::RigMismatch {
                tool: "cas_set".to_owned()
            }),
        );
    }

    /// Issue #3040 (record section 9). Each compiled-in tool that declares
    /// `VersionCas` or `KeyedCreate` passes its case. No built-in declares
    /// a remote fence, so only the fixtures run.
    #[tokio::test]
    async fn each_compiled_in_fenced_tool_passes_its_case() {
        let mut builtins = swarm_tools();
        builtins.push(memory_tool());
        builtins.push(load_skill_tool());
        for tool in &builtins {
            assert_eq!(tool.fence(), Fence::None, "{}", tool.name());
        }
        let mut tools = builtins;
        tools.push(Arc::new(CasTool::<{ flaw::NONE }>::default()));
        tools.push(Arc::new(KeyedTool::<{ flaw::NONE }>::default()));
        let passed = check_each(&tools)
            .await
            .unwrap_or_else(|err| panic!("{err}"));
        let names: Vec<&str> = passed.iter().map(|done| done.tool.as_str()).collect();
        assert_eq!(names, ["cas_set", "keyed_put"]);
        tools.push(Arc::new(Unproven));
        assert_eq!(
            check_each(&tools).await,
            Err(ConformanceError::NoCase {
                tool: "unproven".to_owned()
            }),
        );
    }
}

/// Issue #3041. The registry of a live run and the `tool_undo` signal.
///
/// The workflow folds its registry from the recorded outcomes that hold a
/// token. A `tool_undo` that arrives before a turn undoes the suffix from
/// the newest open step back to the named step, newest first. The model
/// reads a fixed-text note before its next turn. A lib test in
/// `src/reversibility/registry_tests.rs` runs the inverses, because only a
/// crate test can install a source reader before issue #3046.
#[cfg(feature = "sqlite")]
mod live_undo {
    use std::sync::Arc;
    use std::sync::atomic::{AtomicUsize, Ordering};

    use autumn_harvest::jiff::{SignedDuration, Timestamp};
    use autumn_harvest_agent::message::{ChatMessage, ChatRole, ContentPart};
    use autumn_harvest_agent::model::BoxFuture;
    use autumn_harvest_agent::reversibility::{
        CompensationStatus, Executed, Inverse, TargetRef, UNDO_NOTE_HEAD, UNIT_COMMITTED,
        UndoRequest, UndoToken, undo_signal,
    };
    use autumn_harvest_agent::{
        AgentError, AgentHarness, AgentTask, Approval, RevMode, Rule, Tool, ToolContext,
        ToolEffect, ToolRules, sqlite,
    };
    use autumn_harvest_sqlite::RunState;
    use serde_json::{Value, json};

    use crate::capture::{assert_replays, fresh_db, scheduled_count};
    use crate::common::{ScriptedModel, answer, calls, runtime};

    /// The name of the compensate activity in a history.
    const COMPENSATE: &str = "agent_tool_compensate";

    /// An app `Write` tool that returns a token for each call and counts
    /// each inverse.
    #[derive(Debug, Default)]
    struct Undoable {
        inverses: AtomicUsize,
    }

    impl Tool for Undoable {
        fn name(&self) -> &'static str {
            "write"
        }

        fn description(&self) -> &'static str {
            "Write the record."
        }

        fn input_schema(&self) -> Value {
            json!({"type": "object"})
        }

        fn effect(&self) -> ToolEffect {
            ToolEffect::Write
        }

        fn compensates(&self) -> bool {
            true
        }

        fn execute<'a>(
            &'a self,
            _input: Value,
            _ctx: &'a ToolContext,
        ) -> BoxFuture<'a, Result<Value, AgentError>> {
            Box::pin(std::future::ready(Ok(json!({"written": true}))))
        }

        fn execute_effect<'a>(
            &'a self,
            _input: Value,
            ctx: &'a ToolContext,
        ) -> BoxFuture<'a, Result<Executed, AgentError>> {
            let target = TargetRef::new("record:1").expect("a short target");
            let until = Timestamp::now() + SignedDuration::from_hours(1);
            let token =
                UndoToken::new(ctx.effect_key(), target, Inverse::Restore).with_valid_until(until);
            let executed = Executed::new(json!({"written": true})).with_undo(token);
            Box::pin(std::future::ready(Ok(executed)))
        }

        fn compensate<'a>(
            &'a self,
            _token: &'a UndoToken,
            _ctx: &'a ToolContext,
        ) -> BoxFuture<'a, Result<CompensationStatus, AgentError>> {
            self.inverses.fetch_add(1, Ordering::SeqCst);
            Box::pin(std::future::ready(Ok(CompensationStatus::Restored)))
        }
    }

    /// A `ReadOnly` tool that a person approves. The run waits on it, so a
    /// test can send an undo while the run is live.
    fn pause() -> Arc<dyn Tool> {
        Arc::new(autumn_harvest_agent::FnTool::new(
            "pause",
            "Wait for a person.",
            json!({"type": "object"}),
            |_input| async { Ok(json!("resumed")) },
        ))
    }

    /// One write, one paused call, then an answer.
    fn model() -> Arc<ScriptedModel> {
        ScriptedModel::new(vec![
            calls(&[("w1", "write", json!({}))], 1),
            calls(&[("p1", "pause", json!({}))], 1),
            answer("done", 1),
        ])
    }

    fn harness(model: &Arc<ScriptedModel>, tool: &Arc<Undoable>) -> AgentHarness {
        AgentHarness::new(Arc::clone(model) as Arc<dyn autumn_harvest_agent::AgentModel>)
            .tool(Arc::clone(tool) as Arc<dyn Tool>)
            .tool(pause())
            .policy(Arc::new(
                ToolRules::new()
                    .effect(ToolEffect::Write, Rule::Allow)
                    .tool("pause", Rule::Ask),
            ))
            .reversibility_ceiling(RevMode::Enforce)
            .expect("the ceiling is allowed")
    }

    fn task(reversibility: Option<RevMode>) -> AgentTask {
        let mut task = AgentTask::new("write the record");
        task.reversibility = reversibility;
        task
    }

    /// The text of the last message of `messages`, when it is a user text.
    fn last_user_text(messages: &[ChatMessage]) -> Option<String> {
        let last = messages.last()?;
        if last.role != ChatRole::User {
            return None;
        }
        last.content.iter().find_map(|part| match part {
            ContentPart::Text(text) => Some(text.clone()),
            _ => None,
        })
    }

    /// Run the task, send `tool_undo` for `w1` while the run waits on the
    /// approval of `p1`, and approve each approval wait. Returns the
    /// history.
    ///
    /// Under `Enforce` the table asks for the write first. That wait comes
    /// before the undo, so the second turn still reads no note.
    async fn run_with_undo(
        db: &std::path::Path,
        harness: AgentHarness,
        task: &AgentTask,
    ) -> (
        autumn_harvest::ExecutionId,
        Vec<autumn_harvest::event::WorkflowEvent>,
    ) {
        let mut rt = runtime(db, harness);
        let exec = sqlite::start(&mut rt, task).unwrap();
        let mut sent = false;
        loop {
            let state = rt.run_until_blocked(exec).await.unwrap();
            let RunState::WaitingSignal(signal) = state else {
                assert!(matches!(state, RunState::Completed(_)), "{state:?}");
                break;
            };
            assert!(signal.starts_with("tool_approval:"), "{signal}");
            if !sent && signal.ends_with(":p1") {
                let request = serde_json::to_value(UndoRequest::new().requested_by("ops")).unwrap();
                rt.send_signal(exec, &undo_signal(0, 0, "w1"), request)
                    .unwrap();
                sent = true;
            }
            sqlite::decide(&mut rt, exec, &signal, &Approval::Approve).unwrap();
        }
        assert!(sent, "the run waited on the approval of the pause");
        (exec, rt.load_history(exec).unwrap())
    }

    /// Issue #3041, the failing test first. A live undo appends the
    /// fixed-text note, and the model reads it before its next turn.
    ///
    /// Phase 1 record row 5, the phase 3 half: the write is a pivot under
    /// the class clamp, so it commits its unit. The undo then gets
    /// `unit_committed`, and no inverse runs. The note names the call ref
    /// and the status only, never the requester.
    #[tokio::test(flavor = "multi_thread")]
    async fn the_note_reaches_the_model_before_the_next_turn() {
        let (_dir, db) = fresh_db();
        let model = model();
        let tool = Arc::new(Undoable::default());
        let task = task(Some(RevMode::Enforce));
        let (exec, events) = run_with_undo(&db, harness(&model, &tool), &task).await;
        let requests = model.requests();
        assert_eq!(requests.len(), 3, "three turns ran");
        assert_eq!(
            last_user_text(&requests[1].messages),
            None,
            "no note before the undo arrived"
        );
        let note = last_user_text(&requests[2].messages).expect("a note before the third turn");
        assert!(note.starts_with(UNDO_NOTE_HEAD), "{note}");
        assert!(note.contains("w1"), "{note}");
        assert!(note.contains(UNIT_COMMITTED), "{note}");
        assert!(!note.contains("ops"), "the note holds no requester: {note}");
        assert_eq!(scheduled_count(&events, COMPENSATE), 0);
        assert_eq!(tool.inverses.load(Ordering::SeqCst), 0);
        let replay_model = ScriptedModel::new(Vec::new());
        assert_replays(harness(&replay_model, &tool), exec, events).await;
    }

    /// A run with no opt-in never reads a `tool_undo`. Its model sees no
    /// note, and its history schedules no compensate.
    ///
    /// The signal stays unread in history. A strict replay counts an unread
    /// signal as history that the run did not consume, for any signal name.
    /// So this case checks the recorded commands, not a strict replay.
    #[tokio::test(flavor = "multi_thread")]
    async fn a_run_with_no_opt_in_ignores_a_tool_undo() {
        let (_dir, db) = fresh_db();
        let model = model();
        let tool = Arc::new(Undoable::default());
        let (_exec, events) = run_with_undo(&db, harness(&model, &tool), &task(None)).await;
        let requests = model.requests();
        assert_eq!(requests.len(), 3, "three turns ran");
        assert_eq!(last_user_text(&requests[2].messages), None);
        assert_eq!(scheduled_count(&events, COMPENSATE), 0);
        assert!(
            events.iter().all(|event| !matches!(
                event,
                autumn_harvest::event::WorkflowEvent::MarkerRecorded { name, .. }
                    if name.contains("reversibility")
            )),
            "a run with no opt-in records no reversibility marker"
        );
    }
}

/// Issue #3042. The `IfPresent` rule of an unknown outcome (V19).
///
/// A reconcile of a compensable call keeps its token only after a proof of
/// presence by key. A `NotLanded` stays only under a strong lookup at the
/// pre-call state, and the reconcile fences under the fence key. So a
/// zombie forward fails after the reconcile.
#[cfg(feature = "sqlite")]
mod if_present {
    use std::collections::HashMap;
    use std::sync::{Arc, Mutex, PoisonError};

    use autumn_harvest::jiff::{SignedDuration, Timestamp};
    use autumn_harvest_agent::model::BoxFuture;
    use autumn_harvest_agent::reversibility::{
        Absence, CaptureRequest, Captured, Classified, CompensationStatus, Executed, Fence,
        Inverse, KeyPlacement, OutcomeKind, Precondition, Presence, ReconcileRequest, Reconciled,
        Reversibility, TargetRef, UndoIntent, UndoToken, UnknownOutcome, plan_fence,
    };
    use autumn_harvest_agent::{
        AgentError, AgentHarness, AgentTask, ErrorKind, RevMode, Rule, Tool, ToolCallRequest,
        ToolContext, ToolEffect, ToolOutcome, ToolRules,
    };
    use serde_json::{Value, json};
    use tokio_util::sync::CancellationToken;

    use crate::capture::{assert_replays, fresh_db, outputs, run, scheduled};
    use crate::common::{ScriptedModel, answer, calls};

    const RUN: &str = "run-1";
    const CALL: &str = "c1";
    const PUT: &str = "put";
    const RECONCILE: &str = "agent_tool_reconcile";

    fn lock<T>(mutex: &Mutex<T>) -> std::sync::MutexGuard<'_, T> {
        mutex.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// One slot of the store.
    #[derive(Debug, Clone, PartialEq, Eq)]
    enum Slot {
        Live { version: u64 },
        Reserved { version: u64 },
    }

    impl Slot {
        const fn version(&self) -> u64 {
            match self {
                Self::Live { version } | Self::Reserved { version } => *version,
            }
        }
    }

    /// How the reconcile of [`Keyed`] answers.
    #[derive(Debug, Clone, Copy, PartialEq, Eq)]
    enum Proof {
        /// A `Landed` names the key name.
        ByName,
        /// A `Landed` names no proof.
        Missing,
    }

    /// A `KeyedCreate` store whose forward lands, then loses its outcome
    /// with a tool error. Its reconcile looks the call up at the key name.
    #[derive(Debug)]
    struct Keyed {
        slots: Mutex<HashMap<String, Slot>>,
        placement: Option<KeyPlacement>,
        proof: Proof,
        /// The forward lands before it fails.
        lands: bool,
        /// The token of the reconcile is padded to this many escape-heavy
        /// bytes.
        pad: usize,
        /// The capture and the fence key that each reconcile read.
        seen: Mutex<Vec<(bool, String)>>,
    }

    impl Keyed {
        fn new(placement: Option<KeyPlacement>, proof: Proof, lands: bool) -> Arc<Self> {
            Self::padded(placement, proof, lands, 0)
        }

        fn padded(
            placement: Option<KeyPlacement>,
            proof: Proof,
            lands: bool,
            pad: usize,
        ) -> Arc<Self> {
            Arc::new(Self {
                slots: Mutex::new(HashMap::new()),
                placement,
                proof,
                lands,
                pad,
                seen: Mutex::new(Vec::new()),
            })
        }

        fn slot(&self, name: &str) -> Option<Slot> {
            lock(&self.slots).get(name).cloned()
        }

        fn create_if_absent(&self, name: &str) -> bool {
            let mut slots = lock(&self.slots);
            if slots.contains_key(name) {
                return false;
            }
            slots.insert(name.to_owned(), Slot::Live { version: 1 });
            true
        }

        fn tombstone_if_absent(&self, name: &str) -> bool {
            let mut slots = lock(&self.slots);
            if slots.contains_key(name) {
                return false;
            }
            slots.insert(name.to_owned(), Slot::Reserved { version: 1 });
            true
        }

        fn delete_if(&self, name: &str, version: u64) -> bool {
            let mut slots = lock(&self.slots);
            match slots.get_mut(name) {
                Some(slot @ Slot::Live { .. }) if slot.version() == version => {
                    *slot = Slot::Reserved {
                        version: version + 1,
                    };
                    true
                }
                _ => false,
            }
        }

        fn token(&self, name: &str, version: u64) -> UndoToken {
            let target = if self.pad == 0 {
                name.to_owned()
            } else {
                "\"\\".repeat(self.pad / 2)
            };
            let target = TargetRef::new(target).unwrap_or_default();
            UndoToken::new(name, target, Inverse::Discard)
                .with_post_version(version.to_string())
                .with_fence(Fence::KeyedCreate)
                .with_valid_until(Timestamp::now() + SignedDuration::from_hours(1))
        }
    }

    impl Tool for Keyed {
        fn name(&self) -> &'static str {
            PUT
        }

        fn description(&self) -> &'static str {
            "Create an object at the key name."
        }

        fn input_schema(&self) -> Value {
            json!({"type": "object"})
        }

        fn effect(&self) -> ToolEffect {
            ToolEffect::Write
        }

        fn captures(&self) -> bool {
            true
        }

        fn compensates(&self) -> bool {
            true
        }

        fn reconciles(&self) -> bool {
            true
        }

        fn fence(&self) -> Fence {
            Fence::KeyedCreate
        }

        fn key_placement(&self) -> Option<KeyPlacement> {
            self.placement
        }

        fn classify<'a>(
            &'a self,
            _input: Value,
            ctx: &'a ToolContext,
        ) -> BoxFuture<'a, Result<Classified, AgentError>> {
            let name = ctx.effect_key();
            let target = TargetRef::new(name.clone()).expect("a short target");
            let classified = Classified::new(Reversibility::Clean, target)
                .with_precondition(Precondition::IfAbsent { name })
                .with_fence(Fence::KeyedCreate);
            Box::pin(std::future::ready(Ok(classified)))
        }

        fn execute<'a>(
            &'a self,
            _input: Value,
            _ctx: &'a ToolContext,
        ) -> BoxFuture<'a, Result<Value, AgentError>> {
            let err = AgentError::new(ErrorKind::Refused, "a guarded tool");
            Box::pin(std::future::ready(Err(err)))
        }

        fn execute_effect<'a>(
            &'a self,
            _input: Value,
            ctx: &'a ToolContext,
        ) -> BoxFuture<'a, Result<Executed, AgentError>> {
            let Some(Precondition::IfAbsent { name }) = ctx.precondition.clone() else {
                let err = AgentError::new(ErrorKind::Refused, "no If-Absent");
                return Box::pin(std::future::ready(Err(err)));
            };
            if self.lands && !self.create_if_absent(&name) {
                let err = AgentError::new(ErrorKind::Refused, "the name is taken");
                return Box::pin(std::future::ready(Err(err)));
            }
            // The connection drops after the write, so the outcome is lost.
            let err = AgentError::new(ErrorKind::Tool, "the connection reset");
            Box::pin(std::future::ready(Err(err)))
        }

        fn reconcile<'a>(
            &'a self,
            _input: Value,
            capture: Option<&'a Classified>,
            ctx: &'a ToolContext,
        ) -> BoxFuture<'a, Result<Reconciled, AgentError>> {
            lock(&self.seen).push((capture.is_some(), ctx.fence_key()));
            let name = ctx.effect_key();
            let result = match self.slot(&name) {
                Some(Slot::Live { version }) => {
                    let landed = Reconciled::landed(json!({"created": true}))
                        .with_undo(self.token(&name, version));
                    match self.proof {
                        Proof::ByName => landed.with_presence(Presence::key_name(name)),
                        Proof::Missing => landed,
                    }
                }
                Some(Slot::Reserved { .. }) => Reconciled::unknowable("the name is reserved"),
                None => {
                    // The fencing write under the fence key keeps a zombie
                    // create out.
                    self.tombstone_if_absent(&name);
                    Reconciled::not_landed().with_absence(Absence::name_absent(name))
                }
            };
            Box::pin(std::future::ready(Ok(result)))
        }

        fn compensate<'a>(
            &'a self,
            token: &'a UndoToken,
            _ctx: &'a ToolContext,
        ) -> BoxFuture<'a, Result<CompensationStatus, AgentError>> {
            let name = token.key();
            let current = self.slot(name).map(|slot| slot.version().to_string());
            let Some(plan) = plan_fence(token, None, current.as_deref()) else {
                return Box::pin(std::future::ready(Ok(CompensationStatus::Unsupported)));
            };
            let landed = match plan.guard() {
                Some(Precondition::IfMatch { version }) => version
                    .parse()
                    .is_ok_and(|version| self.delete_if(name, version)),
                Some(Precondition::IfAbsent { name }) => self.tombstone_if_absent(name),
                _ => false,
            };
            Box::pin(std::future::ready(Ok(plan.status(landed))))
        }
    }

    const STRONG: Option<KeyPlacement> = Some(KeyPlacement::ClientAssignedName);

    fn harness(tool: &Arc<Keyed>) -> AgentHarness {
        AgentHarness::new(ScriptedModel::new(Vec::new())).tool(Arc::clone(tool) as Arc<dyn Tool>)
    }

    /// An opted-in request of the call.
    fn request() -> ToolCallRequest {
        serde_json::from_value(json!({
            "run_id": RUN,
            "step": 0,
            "call": {"id": CALL, "name": PUT, "arguments": {}},
            "principal": {"end_user_id": "u-1"},
            "rev": {
                "bound": "irreversible",
                "scope": "write",
                "retriable": false,
                "speculative": false,
                "mode": "enforce",
                "vocab": 1
            }
        }))
        .expect("the request decodes")
    }

    /// Capture, then run the forward through the effect activity. Returns
    /// the forward request, its capture and its outcome.
    async fn forward(harness: &AgentHarness) -> (ToolCallRequest, Classified, ToolOutcome) {
        let mut request = request();
        let captured = harness
            .tool_capture(
                CaptureRequest::new(request.clone()),
                CancellationToken::new(),
                None,
            )
            .await
            .expect("a capture");
        let Captured::Classified { classified } = captured else {
            panic!("expected an accepted capture, got {captured:?}");
        };
        request.precondition = classified.precondition().cloned();
        request.undo_intent = Some(UndoIntent::Token);
        let outcome = harness
            .tool_effect_with_starts(request.clone(), CancellationToken::new(), None, 0)
            .await
            .expect("an outcome");
        (request, classified, outcome)
    }

    /// The reconcile of the forward with its capture.
    async fn reconcile(
        harness: &AgentHarness,
        request: &ToolCallRequest,
        capture: &Classified,
    ) -> ToolOutcome {
        let unknown: UnknownOutcome = serde_json::from_value(json!({
            "cause": "tool_error",
            "reconcilable": true,
            "attempt": 1
        }))
        .expect("the facts decode");
        let request = ReconcileRequest::new(request.clone(), unknown).with_capture(capture.clone());
        harness
            .tool_reconcile(request, CancellationToken::new(), None)
            .await
            .expect("an outcome")
    }

    /// The zombie: the same forward again, under its recorded guard.
    async fn zombie(tool: &Keyed, request: &ToolCallRequest) -> Result<Executed, AgentError> {
        let mut ctx = ToolContext::new(
            autumn_harvest_agent::RunId::new(RUN.to_owned()),
            CALL.to_owned(),
        );
        ctx.precondition = request.precondition.clone();
        tool.execute_effect(json!({}), &ctx).await
    }

    /// Issue #3042, the failing test first. A `KeyedCreate` call lands and
    /// loses its outcome. The reconcile finds it at the key name, with the
    /// recorded capture, so its token compensates. The delete keeps the
    /// name reserved, so a zombie create fails.
    #[tokio::test]
    async fn a_keyed_create_unknown_is_found_by_key_and_a_zombie_create_fails() {
        let tool = Keyed::new(STRONG, Proof::ByName, true);
        let worker = harness(&tool);
        let (request, capture, outcome) = forward(&worker).await;
        assert_eq!(outcome.kind, Some(OutcomeKind::Unknown), "{outcome:?}");
        assert!(outcome.undo.is_none(), "a lost outcome has no token");

        let found = reconcile(&worker, &request, &capture).await;
        assert_eq!(found.kind, Some(OutcomeKind::Effect), "{found:?}");
        let seen = lock(&tool.seen).clone();
        assert_eq!(seen.len(), 1);
        assert!(seen[0].0, "the reconcile reads the recorded capture");
        let token = found
            .undo
            .as_deref()
            .cloned()
            .expect("the proof keeps the token");

        let status = worker
            .compensate_call_with_starts(&request, &token, CancellationToken::new(), None, 0)
            .await
            .expect("a status")
            .status;
        assert_eq!(status, CompensationStatus::Restored);
        let name = token.key().to_owned();
        assert_eq!(tool.slot(&name), Some(Slot::Reserved { version: 2 }));
        let late = zombie(&tool, &request).await;
        assert!(late.is_err(), "the zombie create fails: {late:?}");
        assert_eq!(tool.slot(&name), Some(Slot::Reserved { version: 2 }));
    }

    /// Issue #3042 (V19). A `Landed` with no proof by key keeps its output,
    /// and keeps no token. So the call is P, never C.
    #[tokio::test]
    async fn a_landed_reconcile_without_a_key_proof_keeps_no_token() {
        for (placement, proof) in [
            (STRONG, Proof::Missing),
            (None, Proof::ByName),
            (
                Some(KeyPlacement::Metadata {
                    strongly_consistent: false,
                }),
                Proof::ByName,
            ),
        ] {
            let tool = Keyed::new(placement, proof, true);
            let worker = harness(&tool);
            let (request, capture, _) = forward(&worker).await;
            let found = reconcile(&worker, &request, &capture).await;
            assert_eq!(found.kind, Some(OutcomeKind::Effect), "{placement:?}");
            assert!(found.undo.is_none(), "{placement:?} {proof:?}");
        }
    }

    /// Issue #3042 (R7, M4). The forward never landed. The reconcile reads
    /// the key name absent and puts a tombstone there under its fence key.
    /// The harness keeps `NotLanded`, and a zombie create fails.
    #[tokio::test]
    async fn a_keyed_create_not_landed_fences_the_name_and_a_zombie_create_fails() {
        let tool = Keyed::new(STRONG, Proof::ByName, false);
        let worker = harness(&tool);
        let (request, capture, _) = forward(&worker).await;
        let found = reconcile(&worker, &request, &capture).await;
        assert_eq!(found.kind, Some(OutcomeKind::NoEffect), "{found:?}");
        let fence_key = lock(&tool.seen)[0].1.clone();
        assert!(fence_key.starts_with("ah1x-"), "{fence_key}");
        let late = Keyed {
            lands: true,
            ..Keyed::clone_slots(&tool)
        };
        assert!(zombie(&late, &request).await.is_err(), "the zombie fails");
    }

    /// Issue #3042. An eventually consistent placement, and no placement,
    /// give `Unknowable`, never `NotLanded`. The call stays unresolved.
    #[tokio::test]
    async fn an_eventually_consistent_placement_gives_unknowable_never_not_landed() {
        for placement in [
            Some(KeyPlacement::Metadata {
                strongly_consistent: false,
            }),
            None,
        ] {
            let tool = Keyed::new(placement, Proof::ByName, false);
            let worker = harness(&tool);
            let (request, capture, _) = forward(&worker).await;
            let found = reconcile(&worker, &request, &capture).await;
            assert_eq!(found.kind, Some(OutcomeKind::Unknown), "{placement:?}");
            assert!(found.undo.is_none());
        }
    }

    /// Issue #3042 (lesson a). A token of escape-heavy bytes over the result
    /// share is dropped at a small cap. The call keeps its kind, and the run
    /// goes on with no undo.
    #[tokio::test]
    async fn a_reconcile_token_over_the_result_cap_is_dropped() {
        // At the default cap the same token fits, so the cap is the cause.
        let roomy = Keyed::padded(STRONG, Proof::ByName, true, 500);
        let worker = harness(&roomy);
        let (request, capture, _) = forward(&worker).await;
        let kept = reconcile(&worker, &request, &capture).await;
        assert!(kept.undo.is_some(), "{kept:?}");

        let tool = Keyed::padded(STRONG, Proof::ByName, true, 500);
        let worker = harness(&tool).max_result_bytes(2048);
        let (request, capture, _) = forward(&worker).await;
        let found = reconcile(&worker, &request, &capture).await;
        assert_eq!(found.kind, Some(OutcomeKind::Effect), "{found:?}");
        assert!(found.undo.is_none(), "the token does not fit");
        assert!(serde_json::to_vec(&found).expect("encodes").len() <= 2048);
    }

    impl Keyed {
        /// A tool over a copy of the slots of `other`.
        fn clone_slots(other: &Self) -> Self {
            Self {
                slots: Mutex::new(lock(&other.slots).clone()),
                placement: other.placement,
                proof: other.proof,
                lands: other.lands,
                pad: other.pad,
                seen: Mutex::new(Vec::new()),
            }
        }
    }

    /// Issue #3042. In an opted-in run, the reconcile request holds the
    /// recorded capture, and the recorded reconcile result holds the token
    /// that the proof kept. The history replays strictly.
    #[tokio::test(flavor = "multi_thread")]
    async fn an_opted_in_run_records_the_capture_and_the_kept_token() {
        let (_dir, db) = fresh_db();
        let tool = Keyed::new(STRONG, Proof::ByName, true);
        let model =
            || ScriptedModel::new(vec![calls(&[(CALL, PUT, json!({}))], 1), answer("done", 1)]);
        let shape = |model: Arc<ScriptedModel>, tool: &Arc<Keyed>| {
            AgentHarness::new(model)
                .tool(Arc::clone(tool) as Arc<dyn Tool>)
                .policy(Arc::new(
                    ToolRules::new().effect(ToolEffect::Write, Rule::Allow),
                ))
                .reversibility_ceiling(RevMode::Enforce)
                .expect("the ceiling is allowed")
        };
        let mut task = AgentTask::new("put it");
        task.reversibility = Some(RevMode::Enforce);
        let (exec, _, events) = run(&db, shape(model(), &tool), &task).await;
        let inputs: Vec<Value> =
            events
                .iter()
                .filter_map(|event| match event {
                    autumn_harvest::event::WorkflowEvent::ActivityScheduled {
                        name, input, ..
                    } if name == RECONCILE => Some(input.clone()),
                    _ => None,
                })
                .collect();
        assert_eq!(inputs.len(), 1, "{:?}", scheduled(&events));
        assert!(
            inputs[0].to_string().contains("\"capture\""),
            "{}",
            inputs[0]
        );
        let recorded = outputs(&events, RECONCILE);
        let outcome: ToolOutcome = serde_json::from_value(recorded[0].clone()).expect("decodes");
        assert_eq!(outcome.kind, Some(OutcomeKind::Effect));
        assert!(outcome.undo.is_some(), "{outcome:?}");
        let replay = Keyed::new(STRONG, Proof::ByName, true);
        assert_replays(shape(model(), &replay), exec, events).await;
    }
}

/// Issue #3046. The production undo source `sqlite::Sources` reads the
/// forward call of a token from the SQLite file. An erased source gives
/// `Erased`, and a ref outside the tree gives `not_in_tree`.
#[cfg(feature = "sqlite")]
mod undo_source {
    use std::path::Path;
    use std::sync::Arc;
    use std::sync::atomic::{AtomicUsize, Ordering};

    use autumn_harvest::ExecutionId;
    use autumn_harvest::event::WorkflowEvent;
    use autumn_harvest::jiff::{SignedDuration, Timestamp};
    use autumn_harvest_agent::model::BoxFuture;
    use autumn_harvest_agent::reversibility::{
        CallRef, CompensateRequest, CompensationStatus, Executed, Inverse, NOT_IN_TREE,
        SOURCE_UNREADABLE, TargetRef, UndoToken,
    };
    use autumn_harvest_agent::{
        AgentError, AgentHarness, AgentTask, RevMode, Rule, Tool, ToolCallRequest, ToolContext,
        ToolEffect, ToolRules, sqlite,
    };
    use autumn_harvest_sqlite::RunState;
    use serde_json::{Value, json};
    use tokio_util::sync::CancellationToken;

    use crate::capture::fresh_db;
    use crate::common::{ScriptedModel, answer, calls, runtime};

    /// An app `Write` tool that returns a token for each call and counts
    /// each inverse.
    #[derive(Debug, Default)]
    pub struct Undoable {
        pub inverses: AtomicUsize,
    }

    impl Tool for Undoable {
        fn name(&self) -> &'static str {
            "write"
        }

        fn description(&self) -> &'static str {
            "Write the record."
        }

        fn input_schema(&self) -> Value {
            json!({"type": "object"})
        }

        fn effect(&self) -> ToolEffect {
            ToolEffect::Write
        }

        fn compensates(&self) -> bool {
            true
        }

        fn execute<'a>(
            &'a self,
            _input: Value,
            _ctx: &'a ToolContext,
        ) -> BoxFuture<'a, Result<Value, AgentError>> {
            Box::pin(std::future::ready(Ok(json!({"written": true}))))
        }

        fn execute_effect<'a>(
            &'a self,
            _input: Value,
            ctx: &'a ToolContext,
        ) -> BoxFuture<'a, Result<Executed, AgentError>> {
            let target = TargetRef::new("record:1").expect("a short target");
            let until = Timestamp::now() + SignedDuration::from_hours(1);
            let token =
                UndoToken::new(ctx.effect_key(), target, Inverse::Restore).with_valid_until(until);
            let executed = Executed::new(json!({"written": true})).with_undo(token);
            Box::pin(std::future::ready(Ok(executed)))
        }

        fn compensate<'a>(
            &'a self,
            _token: &'a UndoToken,
            _ctx: &'a ToolContext,
        ) -> BoxFuture<'a, Result<CompensationStatus, AgentError>> {
            self.inverses.fetch_add(1, Ordering::SeqCst);
            Box::pin(std::future::ready(Ok(CompensationStatus::Restored)))
        }
    }

    /// Two runs, each one write and then an answer.
    pub fn model() -> Arc<ScriptedModel> {
        ScriptedModel::new(vec![
            calls(&[("w1", "write", json!({}))], 1),
            answer("done", 1),
            calls(&[("w1", "write", json!({}))], 1),
            answer("done", 1),
        ])
    }

    /// A harness whose undo source reads `db`.
    pub fn harness(model: &Arc<ScriptedModel>, tool: &Arc<Undoable>, db: &Path) -> AgentHarness {
        AgentHarness::new(Arc::clone(model) as Arc<dyn autumn_harvest_agent::AgentModel>)
            .tool(Arc::clone(tool) as Arc<dyn Tool>)
            .policy(Arc::new(
                ToolRules::new().effect(ToolEffect::Write, Rule::Allow),
            ))
            .reversibility_ceiling(RevMode::Enforce)
            .expect("the ceiling is allowed")
            .undo_source(Arc::new(sqlite::Sources::open(db)))
    }

    pub fn task() -> AgentTask {
        let mut task = AgentTask::new("write the record");
        task.reversibility = Some(RevMode::Enforce);
        task
    }

    /// The ref of the recorded write `w1` of `exec`, read from its history.
    pub fn write_ref(events: &[WorkflowEvent], exec: ExecutionId) -> CallRef {
        let step = events
            .iter()
            .find_map(|event| match event {
                WorkflowEvent::ActivityScheduled { name, input, .. }
                    if name == "agent_tool_effect" =>
                {
                    let request: ToolCallRequest =
                        serde_json::from_value(input.clone()).expect("a tool-call request");
                    Some(request.step)
                }
                _ => None,
            })
            .expect("the write ran through agent_tool_effect");
        CallRef::new(exec.to_string(), step, "w1")
    }

    /// Tombstone every payload field of `exec`, as the Postgres erasure
    /// does. The append-only guard refuses each `UPDATE`, so the fixture
    /// turns it off for one transaction.
    pub fn erase(db: &Path, exec: ExecutionId) {
        let mut conn = rusqlite::Connection::open(db).expect("the file opens");
        let exec = exec.to_string();
        let rows: Vec<(i64, String)> = {
            let mut statement = conn
                .prepare("SELECT seq, event_json FROM harvest_events WHERE exec_id = ?1")
                .expect("the select prepares");
            statement
                .query_map([&exec], |row| Ok((row.get(0)?, row.get(1)?)))
                .expect("the select runs")
                .collect::<Result<_, _>>()
                .expect("each row reads")
        };
        autumn_harvest_sqlite::append_only::with_guard_off(&mut conn, |tx| {
            for (seq, text) in &rows {
                let mut event: Value = serde_json::from_str(text).expect("an event");
                let _ = autumn_harvest::erase::tombstone_payload_fields(&mut event);
                tx.execute(
                    "UPDATE harvest_events SET event_json = ?1 WHERE exec_id = ?2 AND seq = ?3",
                    rusqlite::params![event.to_string(), exec, seq],
                )?;
            }
            Ok(())
        })
        .expect("the fixture erases the run");
    }

    /// Run the activity body for `call` in the tree of `root`.
    async fn compensate(
        harness: &AgentHarness,
        root: ExecutionId,
        call: CallRef,
    ) -> CompensationStatus {
        harness
            .tool_compensate_with_starts(
                CompensateRequest::new(root.to_string(), call),
                CancellationToken::new(),
                None,
                0,
            )
            .await
            .expect("a status")
            .status
    }

    /// The acceptance row of issue #3046 on SQLite. A clean source reads
    /// the forward call, and the inverse runs. An erased source gives
    /// `Erased` before any decode, and no inverse runs. A ref outside the
    /// tree of the root gives `not_in_tree`.
    #[tokio::test(flavor = "multi_thread")]
    async fn an_erased_sqlite_source_gives_erased() {
        let (_dir, db) = fresh_db();
        let tool = Arc::new(Undoable::default());
        let model = model();
        let worker = harness(&model, &tool, &db);
        let mut rt = runtime(&db, harness(&model, &tool, &db));
        let mut runs = Vec::new();
        for _ in 0..2 {
            let exec = sqlite::start(&mut rt, &task()).unwrap();
            let state = crate::common::run_approving(&mut rt, exec).await;
            assert!(matches!(state, RunState::Completed(_)), "{state:?}");
            let events = rt.load_history(exec).unwrap();
            runs.push((exec, write_ref(&events, exec)));
        }
        let [(clean, clean_ref), (erased, erased_ref)] = runs.try_into().expect("two runs");

        assert_eq!(
            compensate(&worker, clean, clean_ref.clone()).await,
            CompensationStatus::Restored
        );
        assert_eq!(tool.inverses.load(Ordering::SeqCst), 1);

        erase(&db, erased);
        assert_eq!(
            compensate(&worker, erased, erased_ref.clone()).await,
            CompensationStatus::Erased
        );
        assert_eq!(tool.inverses.load(Ordering::SeqCst), 1, "no inverse ran");

        assert_eq!(
            compensate(&worker, erased, clean_ref).await,
            CompensationStatus::refused(NOT_IN_TREE)
        );
        assert_eq!(tool.inverses.load(Ordering::SeqCst), 1);
    }

    /// `sqlite::Sources` needs a file. A path with no database fails
    /// closed: the read gives `source_unreadable`, and the token stays open.
    #[tokio::test(flavor = "multi_thread")]
    async fn a_source_with_no_file_is_unreadable_and_stays_open() {
        let (dir, db) = fresh_db();
        let tool = Arc::new(Undoable::default());
        let model = model();
        let mut rt = runtime(&db, harness(&model, &tool, &db));
        let exec = sqlite::start(&mut rt, &task()).unwrap();
        let state = crate::common::run_approving(&mut rt, exec).await;
        assert!(matches!(state, RunState::Completed(_)), "{state:?}");
        let call = write_ref(&rt.load_history(exec).unwrap(), exec);

        let missing = dir.path().join("no-such-dir").join("agent.db");
        let worker = harness(&model, &tool, &missing);
        let ended = compensate(&worker, exec, call.clone()).await;
        assert_eq!(ended, CompensationStatus::refused(SOURCE_UNREADABLE));
        assert!(!ended.settles(), "the token stays open");
        assert_eq!(tool.inverses.load(Ordering::SeqCst), 0);

        // A later request on a new activity reads the file and compensates.
        let worker = harness(&model, &tool, &db);
        assert_eq!(
            compensate(&worker, exec, call).await,
            CompensationStatus::Restored
        );
        assert_eq!(tool.inverses.load(Ordering::SeqCst), 1);
    }
}

/// Issue #3050. A compensation that needs the user to connect an account.
///
/// The `agent_tool_compensate` activity runs on SQLite against a real
/// forward call of an app tool. Its inverse raises
/// `authorization_required`. An attended request parks: the harness sends
/// one notice to the end user of the recorded forward call, for the run of
/// the activity. An unattended request records `NeedsAuthorization` and
/// sends nothing. Both run the inverse under the forward principal. The
/// crate test `reversibility/authorization_tests.rs` holds the workflow
/// waits of both cases. A C step of a workflow run needs the `Confined`
/// basis while the class clamp holds.
#[cfg(feature = "sqlite")]
mod undo_authorization {
    #![allow(clippy::used_underscore_binding)]

    use std::sync::{Arc, Mutex, PoisonError};

    use autumn_harvest::ExecutionId;
    use autumn_harvest::jiff::{SignedDuration, Timestamp};
    use autumn_harvest::prelude::*;
    use autumn_harvest_agent::model::BoxFuture;
    use autumn_harvest_agent::reversibility::{
        CallRef, CompensateRequest, Compensated, CompensationStatus, Executed, Inverse, TargetRef,
        UndoPark, UndoToken, undo_authorization_name,
    };
    use autumn_harvest_agent::{
        AgentError, AgentHarness, AgentTask, AuthorizationNotice, AuthorizationRequest, Delivery,
        MAX_AUTHORIZATION_WAITS, Principal, Report, RevMode, Rule, Tool, ToolContext, ToolEffect,
        ToolRules, agent_tool_compensate_info, sqlite,
    };
    use autumn_harvest_sqlite::{RunState, SqliteRuntime};
    use serde_json::{Value, json};

    use crate::capture::fresh_db;
    use crate::common::{ScriptedModel, answer, calls, runtime};
    use crate::undo_source::write_ref;

    /// The end user of the forward call.
    const USER: &str = "user-7";

    /// An app `Write` tool whose inverse always asks for a connected
    /// account. It records the principal and the connect waits that each
    /// inverse saw.
    #[derive(Debug, Default)]
    struct Asking {
        seen: Mutex<Vec<(Option<Principal>, u32)>>,
    }

    impl Asking {
        fn seen(&self) -> Vec<(Option<Principal>, u32)> {
            self.seen
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .clone()
        }
    }

    impl Tool for Asking {
        fn name(&self) -> &'static str {
            "write"
        }

        fn description(&self) -> &'static str {
            "Write the record."
        }

        fn input_schema(&self) -> Value {
            json!({"type": "object"})
        }

        fn effect(&self) -> ToolEffect {
            ToolEffect::Write
        }

        fn compensates(&self) -> bool {
            true
        }

        fn execute<'a>(
            &'a self,
            _input: Value,
            _ctx: &'a ToolContext,
        ) -> BoxFuture<'a, Result<Value, AgentError>> {
            Box::pin(std::future::ready(Ok(json!({"written": true}))))
        }

        fn execute_effect<'a>(
            &'a self,
            _input: Value,
            ctx: &'a ToolContext,
        ) -> BoxFuture<'a, Result<Executed, AgentError>> {
            let target = TargetRef::new("record:1").expect("a short target");
            let until = Timestamp::now() + SignedDuration::from_hours(1);
            let token =
                UndoToken::new(ctx.effect_key(), target, Inverse::Restore).with_valid_until(until);
            let executed = Executed::new(json!({"written": true})).with_undo(token);
            Box::pin(std::future::ready(Ok(executed)))
        }

        fn compensate<'a>(
            &'a self,
            _token: &'a UndoToken,
            ctx: &'a ToolContext,
        ) -> BoxFuture<'a, Result<CompensationStatus, AgentError>> {
            self.seen
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .push((ctx.principal.clone(), ctx.authorization_waits));
            let ask = AuthorizationRequest::new("crm").connect_url("https://app.example/c");
            Box::pin(std::future::ready(Err(AgentError::authorization_required(
                ask,
            ))))
        }
    }

    /// A delivery that keeps each authorization notice.
    #[derive(Debug, Default)]
    struct Notices(Mutex<Vec<AuthorizationNotice>>);

    impl Notices {
        fn all(&self) -> Vec<AuthorizationNotice> {
            self.0
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .clone()
        }
    }

    impl Delivery for Notices {
        fn deliver<'a>(&'a self, _report: &'a Report) -> BoxFuture<'a, Result<(), AgentError>> {
            Box::pin(std::future::ready(Ok(())))
        }

        fn notify_authorization<'a>(
            &'a self,
            notice: &'a AuthorizationNotice,
        ) -> BoxFuture<'a, Result<(), AgentError>> {
            self.0
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .push(notice.clone());
            Box::pin(std::future::ready(Ok(())))
        }
    }

    /// Runs one compensate and returns its result.
    #[workflow]
    async fn one_compensate(
        ctx: &WorkflowContext,
        request: CompensateRequest,
    ) -> Result<Compensated, String> {
        ctx.execute_activity(&agent_tool_compensate_info(), request)
            .await
            .map_err(|err| err.to_string())
    }

    fn harness(tool: &Arc<Asking>, notices: &Arc<Notices>, db: &std::path::Path) -> AgentHarness {
        let model = ScriptedModel::new(vec![
            calls(&[("w1", "write", json!({}))], 1),
            answer("done", 1),
        ]);
        AgentHarness::new(model as Arc<dyn autumn_harvest_agent::AgentModel>)
            .tool(Arc::clone(tool) as Arc<dyn Tool>)
            .delivery(Arc::clone(notices) as Arc<dyn Delivery>)
            .policy(Arc::new(
                ToolRules::new().effect(ToolEffect::Write, Rule::Allow),
            ))
            .reversibility_ceiling(RevMode::Enforce)
            .expect("the ceiling is allowed")
            .undo_source(Arc::new(sqlite::Sources::open(db)))
    }

    /// Run one forward write for [`USER`]. Returns its run and its ref.
    async fn forward(rt: &mut SqliteRuntime) -> (ExecutionId, CallRef) {
        let mut task = AgentTask::new("write the record").principal(Principal::end_user(USER));
        task.reversibility = Some(RevMode::Enforce);
        let exec = sqlite::start(rt, &task).expect("it starts");
        let state = crate::common::run_approving(rt, exec).await;
        assert!(matches!(state, RunState::Completed(_)), "{state:?}");
        let events = rt.load_history(exec).expect("the history loads");
        (exec, write_ref(&events, exec))
    }

    /// Run the activity for `request` in its own run. Returns the run and
    /// the result.
    async fn compensate(
        rt: &mut SqliteRuntime,
        request: &CompensateRequest,
    ) -> (ExecutionId, Compensated) {
        let input = serde_json::to_value(request).expect("it encodes");
        let exec = rt
            .start_workflow("one_compensate", input)
            .expect("it starts");
        let state = rt.run_until_blocked(exec).await.expect("it drives");
        let RunState::Completed(value) = state else {
            panic!("expected a completed run, got {state:?}");
        };
        (exec, serde_json::from_value(value).expect("it decodes"))
    }

    /// The acceptance row of issue #3050. An attended compensate parks: one
    /// notice goes to the end user of the forward call, for the run of the
    /// activity, on `undo_authorization_name`. An unattended compensate
    /// records `NeedsAuthorization` and sends nothing. Each inverse ran
    /// under the forward principal, and each token stays open.
    #[tokio::test(flavor = "multi_thread")]
    async fn an_attended_compensate_parks_and_an_unattended_one_records_needs_authorization() {
        let (_dir, db) = fresh_db();
        let tool = Arc::new(Asking::default());
        let notices = Arc::new(Notices::default());
        let mut rt = runtime(&db, harness(&tool, &notices, &db));
        rt.register_workflow(&one_compensate_info());
        let (root, call) = forward(&mut rt).await;

        let attended = CompensateRequest::new(root.to_string(), call.clone())
            .with_park(Some(UndoPark::new(0, 600)));
        let (waiter, ended) = compensate(&mut rt, &attended).await;
        assert_eq!(ended, Compensated::parked());
        assert!(!ended.status.settles(), "the token stays open");
        let seen = notices.all();
        assert_eq!(seen.len(), 1, "{seen:?}");
        let wait = &seen[0].wait;
        assert_eq!(wait.principal, Some(Principal::end_user(USER)));
        assert_eq!(wait.execution_id, waiter, "the run of the activity waits");
        assert_eq!(wait.signal, undo_authorization_name(&call, 0));
        assert!(wait.signal.starts_with("undo_authorization:"));
        assert_eq!(wait.request.integration, "crm");
        assert_eq!(wait.timeout_secs, 600);

        let unattended = CompensateRequest::new(root.to_string(), call.clone());
        let (_, ended) = compensate(&mut rt, &unattended).await;
        assert_eq!(
            ended,
            Compensated::new(CompensationStatus::NeedsAuthorization)
        );
        assert_eq!(
            notices.all().len(),
            1,
            "an unattended compensate sends nothing"
        );

        // The kernel bounds the waits. A request past them asks no person.
        let spent = CompensateRequest::new(root.to_string(), call)
            .with_park(Some(UndoPark::new(MAX_AUTHORIZATION_WAITS, 600)));
        let (_, ended) = compensate(&mut rt, &spent).await;
        assert_eq!(
            ended,
            Compensated::new(CompensationStatus::NeedsAuthorization)
        );
        assert_eq!(notices.all().len(), 1);

        let user = Some(Principal::end_user(USER));
        assert_eq!(
            tool.seen(),
            [
                (user.clone(), 0),
                (user.clone(), 0),
                (user, MAX_AUTHORIZATION_WAITS)
            ],
            "each inverse ran under the forward principal"
        );
    }

    /// A client cannot choose the principal. The input holds refs only, so
    /// a request that names a principal or a signal does not decode.
    #[test]
    fn a_request_that_names_a_principal_does_not_decode() {
        let forged = json!({
            "root": "0190f5a8-0000-7000-8000-000000000001",
            "call": {"exec": "0190f5a8-0000-7000-8000-000000000001", "step": 0, "call_id": "w1"},
            "park": {"waits": 0, "timeout_secs": 60},
            "principal": {"end_user_id": "someone-else"},
        });
        assert!(serde_json::from_value::<CompensateRequest>(forged).is_err());
        let forged_park = json!({
            "root": "0190f5a8-0000-7000-8000-000000000001",
            "call": {"exec": "0190f5a8-0000-7000-8000-000000000001", "step": 0, "call_id": "w1"},
            "park": {"waits": 0, "timeout_secs": 60, "signal": "tool_approval:0:0:w1"},
        });
        assert!(serde_json::from_value::<CompensateRequest>(forged_park).is_err());
    }
}

/// The remote copies of a before-image on SQLite (issue #3047). A
/// compensation that settles the token deletes the copy. A capture whose
/// copy expires after the undo deadline is refused, and the harness deletes
/// the copy at once. Each run replays strictly.
#[cfg(feature = "sqlite")]
mod remote_copy {
    use std::sync::Arc;
    use std::sync::atomic::Ordering;

    use autumn_harvest::ExecutionId;
    use autumn_harvest::event::WorkflowEvent;
    use autumn_harvest::testing::{ReplayStatus, WorkflowReplayer};
    use autumn_harvest_agent::reversibility::{
        CAPTURE_LATE_EXPIRY, CallRef, CloseRequest, CompensateRequest, CompensationStatus,
    };
    use autumn_harvest_agent::{
        AgentHarness, AgentTask, RevMode, Rule, Tool, ToolCallRequest, ToolEffect, ToolOutcome,
        ToolRules, agent_loop_info, sqlite,
    };
    use autumn_harvest_sqlite::RunState;
    use serde_json::json;
    use tokio_util::sync::CancellationToken;

    use crate::capture::fresh_db;
    use crate::common::{Copier, CopyExpiry, ScriptedModel, answer, calls, runtime};

    fn model() -> Arc<ScriptedModel> {
        ScriptedModel::new(vec![
            calls(&[("w1", "write", json!({}))], 1),
            answer("done", 1),
        ])
    }

    fn harness(
        model: &Arc<ScriptedModel>,
        tool: &Arc<Copier>,
        db: &std::path::Path,
    ) -> AgentHarness {
        AgentHarness::new(Arc::clone(model) as Arc<dyn autumn_harvest_agent::AgentModel>)
            .tool(Arc::clone(tool) as Arc<dyn Tool>)
            .policy(Arc::new(
                ToolRules::new().effect(ToolEffect::Write, Rule::Allow),
            ))
            .reversibility_ceiling(RevMode::Enforce)
            .expect("the ceiling is allowed")
            .undo_source(Arc::new(sqlite::Sources::open(db)))
    }

    fn task() -> AgentTask {
        let mut task = AgentTask::new("write the record");
        task.reversibility = Some(RevMode::Enforce);
        task
    }

    /// Replay `events` of `exec` strictly on a worker that holds `harness`.
    async fn assert_replays(harness: AgentHarness, exec: ExecutionId, events: Vec<WorkflowEvent>) {
        let report = WorkflowReplayer::new()
            .register(vec![agent_loop_info()])
            .with_state(harness)
            .with_execution_id(exec)
            .replay_from_events(events)
            .await;
        assert!(
            matches!(report.status, ReplayStatus::ReplaySucceeded),
            "{report}"
        );
    }

    /// The recorded outputs of the activity `activity`, in order.
    fn outputs(events: &[WorkflowEvent], activity: &str) -> Vec<serde_json::Value> {
        events
            .iter()
            .filter_map(|event| match event {
                WorkflowEvent::ActivityScheduled {
                    activity_id, name, ..
                } if name == activity => events.iter().find_map(|later| match later {
                    WorkflowEvent::ActivityCompleted {
                        activity_id: id,
                        output,
                    } if id == activity_id => Some(output.clone()),
                    _ => None,
                }),
                _ => None,
            })
            .collect()
    }

    /// The acceptance row on SQLite. The token of the write names the
    /// remote copy with a bound inside the window. A compensation restores
    /// the target and deletes the copy once.
    #[tokio::test(flavor = "multi_thread")]
    async fn a_compensation_discards_the_remote_copy_on_sqlite() {
        let (_dir, db) = fresh_db();
        let tool = Copier::new(CopyExpiry::AtDeadline);
        let model = model();
        let worker = harness(&model, &tool, &db);
        let mut rt = runtime(&db, harness(&model, &tool, &db));
        let exec = sqlite::start(&mut rt, &task()).unwrap();
        let state = crate::common::run_approving(&mut rt, exec).await;
        assert!(matches!(state, RunState::Completed(_)), "{state:?}");
        assert!(tool.deleted().is_empty(), "the run keeps its copy");
        let events = rt.load_history(exec).unwrap();
        let effect = outputs(&events, "agent_tool_effect");
        let outcome: ToolOutcome = serde_json::from_value(effect[0].clone()).unwrap();
        let token = outcome.undo.expect("the write keeps its token");
        assert!(
            token.valid_until().is_some(),
            "the harness bounds the token"
        );
        let step = events
            .iter()
            .find_map(|event| match event {
                WorkflowEvent::ActivityScheduled { name, input, .. }
                    if name == "agent_tool_effect" =>
                {
                    let request: ToolCallRequest =
                        serde_json::from_value(input.clone()).expect("a request");
                    Some(request.step)
                }
                _ => None,
            })
            .expect("the write ran through agent_tool_effect");
        let call = CallRef::new(exec.to_string(), step, "w1");
        let status = worker
            .tool_compensate_with_starts(
                CompensateRequest::new(exec.to_string(), call),
                CancellationToken::new(),
                None,
                0,
            )
            .await
            .expect("a status")
            .status;
        assert_eq!(status, CompensationStatus::Restored);
        assert_eq!(tool.inverses.load(Ordering::SeqCst), 1);
        assert_eq!(tool.deleted(), [Copier::locator(&exec.to_string())]);
        assert_replays(harness(&model, &tool, &db), exec, events).await;
    }

    /// The close of `agent_compensation` deletes the remote copy of a
    /// call that no status settled (issue #3048). It runs no inverse.
    #[tokio::test(flavor = "multi_thread")]
    async fn the_compensation_close_discards_the_remote_copy() {
        let (_dir, db) = fresh_db();
        let tool = Copier::new(CopyExpiry::AtDeadline);
        let model = model();
        let worker = harness(&model, &tool, &db);
        let mut rt = runtime(&db, harness(&model, &tool, &db));
        let exec = sqlite::start(&mut rt, &task()).unwrap();
        let state = crate::common::run_approving(&mut rt, exec).await;
        assert!(matches!(state, RunState::Completed(_)), "{state:?}");
        let events = rt.load_history(exec).unwrap();
        let call = crate::undo_source::write_ref(&events, exec);
        let closed = worker
            .compensation_close(
                CloseRequest::new(exec.to_string(), vec![call]),
                CancellationToken::new(),
                None,
            )
            .await
            .expect("a close");
        assert_eq!(closed.left, 0);
        assert_eq!(tool.inverses.load(Ordering::SeqCst), 0, "no inverse ran");
        assert_eq!(tool.deleted(), [Copier::locator(&exec.to_string())]);
    }

    /// A copy that expires after the undo deadline is refused at capture.
    /// The call runs nothing, and the harness deletes the copy at once.
    #[tokio::test(flavor = "multi_thread")]
    async fn a_late_remote_copy_is_refused_at_capture_and_deleted() {
        let (_dir, db) = fresh_db();
        let tool = Copier::new(CopyExpiry::Late);
        let model = model();
        let mut rt = runtime(&db, harness(&model, &tool, &db));
        let exec = sqlite::start(&mut rt, &task()).unwrap();
        let state = crate::common::run_approving(&mut rt, exec).await;
        assert!(matches!(state, RunState::Completed(_)), "{state:?}");
        assert_eq!(
            tool.executed.load(Ordering::SeqCst),
            0,
            "the call ran nothing"
        );
        let events = rt.load_history(exec).unwrap();
        let captured = outputs(&events, "agent_tool_capture");
        assert_eq!(
            captured,
            [json!({"kind": "refused", "code": CAPTURE_LATE_EXPIRY})]
        );
        assert_eq!(tool.deleted(), [Copier::locator(&exec.to_string())]);
        assert_replays(harness(&model, &tool, &db), exec, events).await;
    }
}

/// Issue #3048. The run `agent_compensation` serializes the post-terminal
/// undo of one tree. Its admission refuses a durable agent, a root that
/// continued as new and a token whose unit a pivot committed (V21). Two
/// requests attach to one run, and an erased source gives `Erased`.
#[cfg(feature = "sqlite")]
mod compensation_run {
    #![allow(clippy::used_underscore_binding)]

    use std::sync::Arc;
    use std::sync::atomic::Ordering;

    use autumn_harvest::ExecutionId;
    use autumn_harvest::event::WorkflowEvent;
    use autumn_harvest::prelude::*;
    use autumn_harvest::testing::{ReplayStatus, WorkflowReplayer};
    use autumn_harvest_agent::reversibility::{
        COMPENSATION_ATTR, CallRef, CompensationReport, CompensationStatus, DURABLE_AGENT,
        ROOT_CONTINUED, Settled, TreeUndoRequest, UNIT_COMMITTED, compensation_workflow_id,
    };
    use autumn_harvest_agent::{
        AgentHarness, AgentId, AgentOp, AgentProfile, agent_compensation_info, sqlite,
    };
    use autumn_harvest_sqlite::{RunState, SqliteRuntime};

    use crate::capture::fresh_db;
    use crate::common::runtime;
    use crate::undo_source::{Undoable, erase, harness, model, task, write_ref};

    /// A root that continues as new once. Its first run ends sealed as
    /// `CONTINUED_AS_NEW`.
    #[workflow]
    async fn hop(ctx: &WorkflowContext, round: u32) -> Result<u32, String> {
        if round == 0 {
            ctx.continue_as_new(serde_json::json!(1))
                .await
                .map_err(|err| err.to_string())?;
        }
        Ok(round)
    }

    /// Run one agent task to its end. Returns its run and the ref of its
    /// write.
    async fn run_write(rt: &mut SqliteRuntime) -> (ExecutionId, CallRef) {
        let exec = sqlite::start(rt, &task()).expect("the run starts");
        let state = crate::common::run_approving(rt, exec).await;
        assert!(matches!(state, RunState::Completed(_)), "{state:?}");
        let events = rt.load_history(exec).expect("the history loads");
        (exec, write_ref(&events, exec))
    }

    /// Ask the compensation run of `root` to undo `calls`. Returns the run
    /// that holds the request.
    fn request(rt: &mut SqliteRuntime, root: ExecutionId, calls: Vec<CallRef>) -> ExecutionId {
        sqlite::undo_tree(rt, root, &TreeUndoRequest::new(calls))
            .expect("the request is recorded")
            .exec_id
    }

    /// Drive the compensation run `run` to its end and read its report.
    async fn report(rt: &mut SqliteRuntime, run: ExecutionId) -> CompensationReport {
        let state = rt.run_until_blocked(run).await.expect("the run drives");
        let RunState::Completed(value) = state else {
            panic!("expected a completed compensation run, got {state:?}");
        };
        serde_json::from_value(value).expect("the report decodes")
    }

    fn refused(call: &CallRef, code: &str) -> Settled {
        Settled::new(call.clone(), CompensationStatus::refused(code))
    }

    /// Replay `events` of the compensation run `run` strictly.
    async fn assert_replays(harness: AgentHarness, run: ExecutionId, events: Vec<WorkflowEvent>) {
        let report = WorkflowReplayer::new()
            .register(vec![agent_compensation_info()])
            .with_state(harness)
            .with_execution_id(run)
            .replay_from_events(events)
            .await;
        assert!(
            matches!(report.status, ReplayStatus::ReplaySucceeded),
            "{report}"
        );
    }

    /// The acceptance row of issue #3048 (V21). The admission refuses a
    /// durable agent, a root that continued as new and a token whose unit
    /// a pivot committed. No inverse runs, and each run replays strictly.
    #[tokio::test(flavor = "multi_thread")]
    async fn admission_refuses_a_durable_agent_a_continued_root_and_a_committed_unit() {
        let (_dir, db) = fresh_db();
        let tool = Arc::new(Undoable::default());
        let model = model();
        let durable = harness(&model, &tool, &db).agent(AgentProfile::new("support"));
        let mut rt = runtime(&db, durable);
        rt.register_workflow(&hop_info());

        // Under the class clamp an app write is a pivot, so it commits its
        // unit. Its token is not open at the end of the run.
        let (root, call) = run_write(&mut rt).await;
        let run = request(&mut rt, root, vec![call.clone()]);
        let ended = report(&mut rt, run).await;
        assert_eq!(ended.statuses, [refused(&call, UNIT_COMMITTED)]);
        assert_eq!(ended.compensations, 0);
        let events = rt.load_history(run).expect("the history loads");
        assert_replays(harness(&model, &tool, &db), run, events).await;

        // A durable agent takes its undo through its live signal only.
        let agent = AgentId::new("support", "acct-1").expect("a valid id");
        sqlite::send(&mut rt, &agent, &AgentOp::message("hello"), None).expect("it sends");
        sqlite::drive(&mut rt, &agent).await.expect("it drives");
        let live = sqlite::current_run(&rt, &agent)
            .expect("the index reads")
            .expect("the agent runs");
        let durable_call = CallRef::new(live.to_string(), 1, "w1");
        let run = request(&mut rt, live, vec![durable_call.clone()]);
        let ended = report(&mut rt, run).await;
        assert_eq!(ended.statuses, [refused(&durable_call, DURABLE_AGENT)]);

        // A root that continued as new may still use the target.
        let hopped = rt
            .start_workflow("hop", serde_json::json!(0))
            .expect("the root starts");
        let _ = rt.run_until_blocked(hopped).await.expect("the root drives");
        let hop_call = CallRef::new(hopped.to_string(), 1, "w1");
        let run = request(&mut rt, hopped, vec![hop_call.clone()]);
        let ended = report(&mut rt, run).await;
        assert_eq!(ended.statuses, [refused(&hop_call, ROOT_CONTINUED)]);

        assert_eq!(tool.inverses.load(Ordering::SeqCst), 0, "no inverse ran");
    }

    /// Two requests for one tree attach to one run under the business id
    /// `agent_compensation:<root>` (O18). The run lists the root in its
    /// search attribute, and reads each request.
    #[tokio::test(flavor = "multi_thread")]
    async fn concurrent_requests_attach_to_one_run() {
        let (_dir, db) = fresh_db();
        let tool = Arc::new(Undoable::default());
        let model = model();
        let mut rt = runtime(&db, harness(&model, &tool, &db));
        let (root, call) = run_write(&mut rt).await;
        let other = CallRef::new(root.to_string(), call.step, "w-other");

        let first = sqlite::undo_tree(&mut rt, root, &TreeUndoRequest::new(vec![call.clone()]))
            .expect("the first request is recorded");
        let second = sqlite::undo_tree(&mut rt, root, &TreeUndoRequest::new(vec![other.clone()]))
            .expect("the second request is recorded");
        assert!(first.started_fresh);
        assert!(!second.started_fresh, "the second request attaches");
        assert_eq!(first.exec_id, second.exec_id);

        let ended = report(&mut rt, first.exec_id).await;
        assert_eq!(ended.root, root.to_string());
        assert_eq!(ended.statuses.len(), 2, "{:?}", ended.statuses);
        assert!(ended.statuses.contains(&refused(&call, UNIT_COMMITTED)));

        let described = rt.describe(first.exec_id).expect("the run reads");
        assert_eq!(
            described.summary.workflow_id.value().map(String::as_str),
            Some(compensation_workflow_id(&root.to_string()).as_str())
        );
        let attrs = described
            .summary
            .search_attributes
            .value()
            .expect("the run holds attributes");
        assert_eq!(
            attrs.get(COMPENSATION_ATTR),
            Some(&serde_json::Value::String(root.to_string()))
        );

        // A request after the close starts a fresh run.
        let third = sqlite::undo_tree(&mut rt, root, &TreeUndoRequest::new(vec![call]))
            .expect("the third request is recorded");
        assert!(third.started_fresh);
        assert_ne!(third.exec_id, first.exec_id);
    }

    /// The admission reads the source run through the sealed undo source.
    /// An erased source gives `Erased` before any decode, and no inverse
    /// runs.
    #[tokio::test(flavor = "multi_thread")]
    async fn an_erased_source_gives_erased() {
        let (_dir, db) = fresh_db();
        let tool = Arc::new(Undoable::default());
        let model = model();
        let mut rt = runtime(&db, harness(&model, &tool, &db));
        let (root, call) = run_write(&mut rt).await;
        erase(&db, root);

        let run = request(&mut rt, root, vec![call.clone()]);
        let ended = report(&mut rt, run).await;
        assert_eq!(
            ended.statuses,
            [Settled::new(call, CompensationStatus::Erased)]
        );
        assert_eq!(tool.inverses.load(Ordering::SeqCst), 0, "no inverse ran");
    }
}

/// The memory store tool and `swarm_claim` compensate under their legacy
/// keys (issue #3051, phase 3 record sections 5.2 and 5.5).
///
/// Each case runs the forward through the effect activity and the undo
/// through the compensate activity of the harness. The class clamp still
/// holds, so no workflow case can undo either tool in an open unit yet.
#[cfg(feature = "sqlite")]
mod legacy_keys {
    use std::collections::{BTreeMap, BTreeSet};
    use std::sync::Arc;

    use autumn_harvest::payload_codec::PayloadCodecs;
    use autumn_harvest_agent::memory::{EditKey, MemoryOp};
    use autumn_harvest_agent::model::BoxFuture;
    use autumn_harvest_agent::reversibility::{CompensationStatus, Inverse, UndoToken};
    use autumn_harvest_agent::swarm::{
        CLAIM_TOOL, Files, InMemorySwarmStore, NewItem, Score, Swarm, SwarmId, SwarmJudge,
        SwarmTools,
    };
    use autumn_harvest_agent::{
        AgentError, AgentHarness, InMemoryMemoryStore, InMemoryWorkspaceBlobs, MemoryScope,
        MemoryStore, ToolCallRequest, ToolOutcome, Workspace, WorkspaceMount, WorkspaceStore,
    };
    use serde_json::{Value, json};
    use tokio_util::sync::CancellationToken;

    use crate::common::ScriptedModel;

    const RUN: &str = "run-1";
    const STEP: u32 = 3;
    const CALL: &str = "m1";
    const SCOPE: &str = "agent:legacy";

    fn scope() -> MemoryScope {
        MemoryScope::new(SCOPE)
    }

    /// The legacy key of the forward call, as an old worker writes it.
    fn legacy_key() -> EditKey {
        EditKey::new(format!("{RUN}:{STEP}:{CALL}"))
    }

    fn harness(store: &Arc<InMemoryMemoryStore>) -> AgentHarness {
        AgentHarness::new(ScriptedModel::new(Vec::new()))
            .memory(Arc::clone(store) as Arc<dyn MemoryStore>)
    }

    /// An opted-in memory call with `arguments`, from a run with the flow
    /// labels `labels`.
    fn request(arguments: &Value, labels: &[&str]) -> ToolCallRequest {
        serde_json::from_value(json!({
            "run_id": RUN,
            "step": STEP,
            "call": {"id": CALL, "name": "memory", "arguments": arguments},
            "memory_scope": SCOPE,
            "flow_labels": labels,
            "principal": {"end_user_id": "u-1"},
            "rev": {
                "bound": "irreversible",
                "scope": "internal",
                "retriable": false,
                "speculative": false,
                "mode": "enforce",
                "vocab": 1
            },
            "undo_intent": "token"
        }))
        .expect("the request decodes")
    }

    fn add(text: &str) -> Value {
        json!({"action": "add", "block": "memory", "text": text})
    }

    /// Run the forward through the effect activity after `starts` earlier
    /// starts.
    async fn forward(
        harness: &AgentHarness,
        request: &ToolCallRequest,
        starts: u32,
    ) -> ToolOutcome {
        let outcome = harness
            .tool_effect_with_starts(request.clone(), CancellationToken::new(), None, starts)
            .await
            .expect("an outcome");
        assert!(!outcome.is_error, "{outcome:?}");
        outcome
    }

    async fn undo(
        harness: &AgentHarness,
        request: &ToolCallRequest,
        token: &UndoToken,
    ) -> CompensationStatus {
        harness
            .compensate_call_with_starts(request, token, CancellationToken::new(), None, 0)
            .await
            .expect("a status")
            .status
    }

    fn token_of(outcome: &ToolOutcome) -> UndoToken {
        outcome
            .undo
            .as_deref()
            .cloned()
            .expect("the effect keeps the token")
    }

    /// The entries and the labels of the `memory` block.
    async fn block(
        store: &InMemoryMemoryStore,
    ) -> (Vec<String>, BTreeMap<String, BTreeSet<String>>) {
        let blocks = store.load(&scope()).await.expect("the scope loads");
        let block = blocks
            .into_iter()
            .find(|block| block.label == "memory")
            .expect("the memory block");
        (block.entries, block.labels)
    }

    /// An entry of an earlier run, with the labels `labels`.
    async fn seed(store: &InMemoryMemoryStore, key: &str, text: &str, labels: &[&str]) {
        let labels: BTreeSet<String> = labels.iter().map(|label| (*label).to_owned()).collect();
        let op = MemoryOp::Add {
            block: "memory".to_owned(),
            text: text.to_owned(),
        };
        store
            .apply_labelled(&scope(), op, &EditKey::new(key), &labels)
            .await
            .expect("the seed lands");
    }

    fn set(labels: &[&str]) -> BTreeSet<String> {
        labels.iter().map(|label| (*label).to_owned()).collect()
    }

    /// Issue #3051, the failing test first. An `add` of text that an
    /// earlier run wrote changes nothing. Its token holds `Discard`, and
    /// its undo leaves the older entry in place.
    #[tokio::test]
    async fn a_no_op_add_returns_discard_and_its_undo_keeps_the_older_entry() {
        let store = Arc::new(InMemoryMemoryStore::new());
        seed(&store, "older:0:x", "tea", &[]).await;
        let worker = harness(&store);
        let call = request(&add("tea"), &[]);
        let outcome = forward(&worker, &call, 0).await;
        let token = token_of(&outcome);
        assert_eq!(token.inverse(), &Inverse::Discard);
        assert_eq!(
            undo(&worker, &call, &token).await,
            CompensationStatus::AlreadyRestored
        );
        assert_eq!(block(&store).await.0, ["tea"], "the older entry stays");
    }

    /// Issue #3051. An `add` that appended removes its entry under the
    /// writer key of the call. A later entry with the same text, from
    /// another run, stays when the undo runs again.
    #[tokio::test]
    async fn an_add_is_undone_by_its_writer_key_and_only_once() {
        let store = Arc::new(InMemoryMemoryStore::new());
        seed(&store, "older:0:x", "coffee", &[]).await;
        let worker = harness(&store);
        let call = request(&add("tea"), &[]);
        let token = token_of(&forward(&worker, &call, 0).await);
        assert!(
            matches!(token.inverse(), Inverse::Native { .. }),
            "{token:?}"
        );
        assert_eq!(block(&store).await.0, ["coffee", "tea"]);
        assert_eq!(
            undo(&worker, &call, &token).await,
            CompensationStatus::Restored
        );
        assert_eq!(block(&store).await.0, ["coffee"]);

        seed(&store, "later:0:y", "tea", &[]).await;
        // The store applied the undo key once, so a repeat returns the
        // stored result and changes nothing.
        assert_eq!(
            undo(&worker, &call, &token).await,
            CompensationStatus::Restored
        );
        assert_eq!(
            block(&store).await.0,
            ["coffee", "tea"],
            "the later entry stays"
        );
    }

    /// Issue #3051. A `replace` and a `remove` restore the old text with
    /// its own flow labels. The labels of the forward run go with the text
    /// that it wrote.
    #[tokio::test]
    async fn a_replace_and_a_remove_restore_the_text_and_its_labels() {
        let store = Arc::new(InMemoryMemoryStore::new());
        seed(&store, "older:0:x", "tea", &["untrusted"]).await;
        seed(&store, "older:0:y", "milk", &["mail"]).await;
        let worker = harness(&store);

        let replace = request(
            &json!({"action": "replace", "block": "memory", "old": "tea", "text": "green tea"}),
            &["web"],
        );
        let token = token_of(&forward(&worker, &replace, 0).await);
        let (entries, labels) = block(&store).await;
        assert_eq!(entries, ["green tea", "milk"]);
        assert_eq!(labels["green tea"], set(&["untrusted", "web"]));
        assert_eq!(
            undo(&worker, &replace, &token).await,
            CompensationStatus::Restored
        );
        let (entries, labels) = block(&store).await;
        assert_eq!(entries, ["tea", "milk"]);
        assert_eq!(
            labels["tea"],
            set(&["untrusted"]),
            "the restore keeps the labels"
        );
        assert!(!labels.contains_key("green tea"));

        let mut remove = request(
            &json!({"action": "remove", "block": "memory", "old": "tea"}),
            &[],
        );
        remove.call.id = "m2".to_owned();
        let token = token_of(&forward(&worker, &remove, 0).await);
        assert_eq!(block(&store).await.0, ["milk"]);
        assert_eq!(
            undo(&worker, &remove, &token).await,
            CompensationStatus::Restored
        );
        let (entries, labels) = block(&store).await;
        assert_eq!(entries, ["tea", "milk"], "the entry goes back to its place");
        assert_eq!(labels["tea"], set(&["untrusted"]));
        assert_eq!(labels["milk"], set(&["mail"]));
    }

    /// Issue #3051. A re-run of the call finds its write by the legacy
    /// key. It writes nothing more and returns the same token.
    #[tokio::test]
    async fn a_rerun_matches_the_write_by_its_legacy_key() {
        let store = Arc::new(InMemoryMemoryStore::new());
        let worker = harness(&store);
        let call = request(&add("tea"), &[]);
        let first = token_of(&forward(&worker, &call, 0).await);
        let rerun = token_of(&forward(&worker, &call, 1).await);
        // The harness bounds each token on its own clock, so only the
        // bound may differ.
        assert_eq!(rerun.key(), first.key());
        assert_eq!(rerun.inverse(), first.inverse());
        assert_eq!(rerun.target(), first.target());
        assert_eq!(block(&store).await.0, ["tea"], "the re-run wrote nothing");
        assert_eq!(
            undo(&worker, &call, &rerun).await,
            CompensationStatus::Restored
        );
        assert_eq!(block(&store).await.0, Vec::<String>::new());
    }

    /// Issue #3051. An old worker wrote the edit under the legacy key and
    /// kept no writer key. The re-run on a new worker matches the key and
    /// writes nothing more. It cannot tell what the old write changed, so
    /// it keeps no token.
    #[tokio::test]
    async fn a_rerun_over_an_old_worker_write_keeps_no_token() {
        let store = Arc::new(InMemoryMemoryStore::new());
        let op = MemoryOp::Add {
            block: "memory".to_owned(),
            text: "tea".to_owned(),
        };
        store
            .apply_labelled(&scope(), op, &legacy_key(), &BTreeSet::new())
            .await
            .expect("the old write lands");
        let worker = harness(&store);
        let outcome = forward(&worker, &request(&add("tea"), &[]), 1).await;
        assert_eq!(outcome.undo, None, "no token from an unknown write");
        assert_eq!(block(&store).await.0, ["tea"]);
    }

    /// Issue #3051. A clear after a `remove` erases the scope. The undo
    /// never brings the removed text back.
    #[tokio::test]
    async fn an_undo_after_a_clear_restores_nothing() {
        let store = Arc::new(InMemoryMemoryStore::new());
        seed(&store, "older:0:x", "tea", &[]).await;
        let worker = harness(&store);
        let remove = request(
            &json!({"action": "remove", "block": "memory", "old": "tea"}),
            &[],
        );
        let token = token_of(&forward(&worker, &remove, 0).await);
        store.clear(&scope()).await.expect("the clear runs");
        assert_eq!(
            undo(&worker, &remove, &token).await,
            CompensationStatus::Conflict
        );
        assert_eq!(
            block(&store).await.0,
            Vec::<String>::new(),
            "the text stays erased"
        );
    }

    /// Issue #3051 (lesson a). A token over the result cap is dropped, and
    /// the run goes on. The edit stays, with no undo.
    #[tokio::test]
    async fn a_token_over_the_result_cap_is_dropped_and_the_edit_stays() {
        let store = Arc::new(InMemoryMemoryStore::new());
        let text = "\"<&>\"\\".repeat(80);
        seed(&store, "older:0:x", &text, &[]).await;
        let worker = harness(&store).max_result_bytes(700);
        let remove = request(
            &json!({"action": "remove", "block": "memory", "old": text}),
            &[],
        );
        let outcome = forward(&worker, &remove, 0).await;
        assert_eq!(outcome.undo, None, "the token does not fit");
        assert_eq!(
            block(&store).await.0,
            Vec::<String>::new(),
            "the edit stays"
        );
        let fits = harness(&store);
        seed(&store, "older:0:y", &text, &[]).await;
        let mut again = remove.clone();
        again.call.id = "m2".to_owned();
        assert!(
            forward(&fits, &again, 0).await.undo.is_some(),
            "a default cap keeps it"
        );
    }

    /// Issue #3051. An opted-in run sends its memory call to the effect
    /// activity with an undo intent, and records the token. A run with no
    /// opt-in keeps the plain call with no token. Both replay strictly.
    #[tokio::test(flavor = "multi_thread")]
    async fn an_opted_in_memory_call_records_its_token_and_replays() {
        use autumn_harvest_agent::{AgentTask, RevMode};

        use crate::capture::{assert_replays, fresh_db, outputs, run, scheduled_count};
        use crate::common::{answer, calls};

        let worker = |store: &Arc<InMemoryMemoryStore>| {
            let model = ScriptedModel::new(vec![
                calls(&[("m1", "memory", add("tea"))], 1),
                answer("done", 1),
            ]);
            AgentHarness::new(model)
                .memory(Arc::clone(store) as Arc<dyn MemoryStore>)
                .reversibility_ceiling(RevMode::Enforce)
                .expect("the ceiling is allowed")
        };
        for opted in [Some(RevMode::Enforce), None] {
            let (_dir, db) = fresh_db();
            let store = Arc::new(InMemoryMemoryStore::new());
            let mut task = AgentTask::new("remember tea").memory(scope());
            task.reversibility = opted;
            let (exec, _, events) = run(&db, worker(&store), &task).await;
            assert_eq!(block(&store).await.0, ["tea"], "{opted:?}");
            if opted.is_some() {
                assert_eq!(scheduled_count(&events, "agent_tool_call"), 0);
                let outcome = &outputs(&events, "agent_tool_effect")[0];
                let token: UndoToken =
                    serde_json::from_value(outcome["undo"].clone()).expect("a token");
                assert!(
                    matches!(token.inverse(), Inverse::Native { .. }),
                    "{token:?}"
                );
            } else {
                assert_eq!(scheduled_count(&events, "agent_tool_effect"), 0);
                let outcome = &outputs(&events, "agent_tool_call")[0];
                assert!(outcome.get("undo").is_none(), "{outcome}");
                let blocks = store.load(&scope()).await.expect("the scope loads");
                assert!(
                    blocks.iter().all(|block| block.writers.is_empty()),
                    "a plain call stamps no writer, so the stored bytes stay"
                );
            }
            assert_replays(worker(&store), exec, events).await;
        }
    }

    /// A judge that scores every tree 0. Only the seed calls it.
    #[derive(Debug)]
    struct ZeroJudge;

    impl SwarmJudge for ZeroJudge {
        fn score<'a>(
            &'a self,
            _swarm: &'a SwarmId,
            _files: &'a Files,
        ) -> BoxFuture<'a, Result<Score, AgentError>> {
            Box::pin(std::future::ready(Ok(Score::new(0))))
        }
    }

    /// One swarm with the item `one`, and a harness with its tools.
    async fn swarm_harness() -> (Arc<Swarm>, AgentHarness) {
        let blobs = Arc::new(InMemoryWorkspaceBlobs::default());
        let workspaces = Arc::new(WorkspaceStore::new(
            Arc::clone(&blobs) as _,
            PayloadCodecs::default(),
        ));
        let swarm = Swarm::new(
            SwarmId::new("legacy").expect("an id"),
            Arc::new(InMemorySwarmStore::new()),
            workspaces,
            Arc::new(ZeroJudge),
        );
        swarm.seed(&Files::default()).await.expect("the seed lands");
        swarm
            .add_item(
                &NewItem::new("one", "lane", "fix one", "make it good"),
                "ops",
            )
            .await
            .expect("the item lands");
        let swarm = Arc::new(swarm);
        let harness = AgentHarness::new(ScriptedModel::new(Vec::new()))
            .tools(SwarmTools::new(Arc::clone(&swarm)).tools())
            .workspace(WorkspaceStore::new(blobs, PayloadCodecs::default()));
        (swarm, harness)
    }

    /// An opted-in claim of `one` by the member `ada`.
    fn claim_request() -> ToolCallRequest {
        let mut call: ToolCallRequest = serde_json::from_value(json!({
            "run_id": RUN,
            "step": STEP,
            "session_id": "ada",
            "call": {"id": "c1", "name": CLAIM_TOOL, "arguments": {"item": "one"}},
            "principal": {"end_user_id": "u-1"},
            "rev": {
                "bound": "irreversible",
                "scope": "write",
                "retriable": false,
                "speculative": false,
                "mode": "enforce",
                "vocab": 1
            },
            "undo_intent": "token"
        }))
        .expect("the request decodes");
        call.workspace = Some(WorkspaceMount {
            scope: WorkspaceMount::agent_scope("ada"),
            head: None,
            generation: 1,
        });
        call
    }

    /// Issue #3051. A claim undo releases the claim at its own epoch. A
    /// later claim of another member stays when the undo runs again.
    #[tokio::test]
    async fn a_claim_undo_releases_only_its_own_epoch() {
        let (swarm, worker) = swarm_harness().await;
        let call = claim_request();
        let token = token_of(&forward(&worker, &call, 0).await);
        let claimed = swarm.item("one").await.expect("a read").expect("the item");
        assert_eq!(claimed.holder.as_deref(), Some("ada"));
        assert_eq!(
            undo(&worker, &call, &token).await,
            CompensationStatus::Restored
        );
        let open = swarm.item("one").await.expect("a read").expect("the item");
        assert_eq!(open.status, "open");

        let mut files = Workspace::default();
        swarm
            .claim("bob", "one", &mut files)
            .await
            .expect("bob claims");
        let again = undo(&worker, &call, &token).await;
        assert_eq!(again, CompensationStatus::AlreadyRestored);
        let held = swarm.item("one").await.expect("a read").expect("the item");
        assert_eq!(held.holder.as_deref(), Some("bob"), "the later claim stays");
        assert_eq!(held.status, "claimed");
        assert!(held.epoch > claimed.epoch);
    }

    /// Issue #3051. A claim of an item that the member already holds keeps
    /// the older claim. Its token holds `Discard`, and its undo leaves the
    /// older claim in place.
    #[tokio::test]
    async fn a_kept_claim_returns_discard_and_its_undo_keeps_the_older_claim() {
        let (swarm, worker) = swarm_harness().await;
        let mut files = Workspace::default();
        swarm
            .claim("ada", "one", &mut files)
            .await
            .expect("ada claims");
        let older = swarm.item("one").await.expect("a read").expect("the item");
        let call = claim_request();
        let token = token_of(&forward(&worker, &call, 0).await);
        assert_eq!(token.inverse(), &Inverse::Discard);
        assert_eq!(
            undo(&worker, &call, &token).await,
            CompensationStatus::AlreadyRestored
        );
        let held = swarm.item("one").await.expect("a read").expect("the item");
        assert_eq!(held.holder.as_deref(), Some("ada"));
        assert_eq!(held.epoch, older.epoch, "the older claim stays");
        assert_eq!(held.status, "claimed");
    }
}

/// Issue #3052. Phase 3 lifts the class clamp for a tool whose undo
/// exists (hub section 1.1, V23).
///
/// A class below `Irreversible` counts when the harness holds the undo or
/// when the tool compensates. Any other such class reads as
/// `Irreversible`, and the startup lint lists the tool. Only a run that
/// passed the phase 3 patch reads the lift, on a worker whose undo window
/// is above zero.
#[cfg(feature = "sqlite")]
mod lift {
    use std::sync::Arc;
    use std::time::Duration;

    use autumn_harvest::jiff::{SignedDuration, Timestamp};
    use autumn_harvest_agent::model::BoxFuture;
    use autumn_harvest_agent::reversibility::{
        Basis, CompensationStatus, Executed, Finding, Inverse, Reversibility, TargetRef, ToolLint,
        UndoToken, lint_tool,
    };
    use autumn_harvest_agent::{
        AgentError, AgentHarness, AgentTask, Approval, ChatMessage, ChatRole, FnTool, ModelTurn,
        ModelTurnRequest, RevMode, Rule, TokenUsage, Tool, ToolContext, ToolEffect, ToolRules,
        sqlite,
    };
    use autumn_harvest_sqlite::RunState;
    use serde_json::{Value, json};

    use crate::capture::{assert_replays, fresh_db};
    use crate::common::{ScriptedModel, TryFnModel, answer, calls, runtime};

    /// An app tool of `scope` that declares `Residue` and compensates. It
    /// returns a token only when `token` holds.
    #[derive(Debug)]
    struct Undoable {
        name: &'static str,
        scope: ToolEffect,
        token: bool,
    }

    impl Tool for Undoable {
        fn name(&self) -> &str {
            self.name
        }

        fn description(&self) -> &'static str {
            "Keep a note."
        }

        fn input_schema(&self) -> Value {
            json!({"type": "object"})
        }

        fn effect(&self) -> ToolEffect {
            self.scope
        }

        fn reversibility(&self) -> Reversibility {
            Reversibility::Residue
        }

        fn compensates(&self) -> bool {
            true
        }

        fn execute<'a>(
            &'a self,
            _input: Value,
            _ctx: &'a ToolContext,
        ) -> BoxFuture<'a, Result<Value, AgentError>> {
            Box::pin(std::future::ready(Ok(json!({"kept": true}))))
        }

        fn execute_effect<'a>(
            &'a self,
            _input: Value,
            ctx: &'a ToolContext,
        ) -> BoxFuture<'a, Result<Executed, AgentError>> {
            let mut executed = Executed::new(json!({"kept": true}));
            if self.token {
                let target = TargetRef::new("note:1").expect("a short target");
                let until = Timestamp::now() + SignedDuration::from_hours(1);
                let token = UndoToken::new(ctx.effect_key(), target, Inverse::Restore)
                    .with_valid_until(until);
                executed = executed.with_undo(token);
            }
            Box::pin(std::future::ready(Ok(executed)))
        }

        fn compensate<'a>(
            &'a self,
            _token: &'a UndoToken,
            _ctx: &'a ToolContext,
        ) -> BoxFuture<'a, Result<CompensationStatus, AgentError>> {
            Box::pin(std::future::ready(Ok(CompensationStatus::Restored)))
        }
    }

    fn undoable(name: &'static str, token: bool) -> Arc<dyn Tool> {
        Arc::new(Undoable {
            name,
            scope: ToolEffect::Write,
            token,
        })
    }

    /// An app tool that declares `Residue` and does not compensate.
    fn plain_residue() -> Arc<dyn Tool> {
        FnTool::new(
            "plain",
            "An app tool.",
            json!({"type": "object"}),
            |_| async { Ok(Value::Null) },
        )
        .effect(ToolEffect::Write)
        .reversibility(Reversibility::Residue)
        .idempotent()
        .shared()
    }

    /// A model-turn request of an `Enforce` run, with the phase 3 patch
    /// when `patched` holds. Phase 3 acts only under `Enforce` (issue
    /// #3052).
    fn request(patched: bool) -> ModelTurnRequest {
        let mut rev = json!({
            "mode": "enforce",
            "vocab": 1,
            "attended": false,
            "waivers": [],
            "speculative": false,
        });
        if patched {
            rev["compensation"] = json!(true);
        }
        serde_json::from_value(json!({
            "run_id": "run-1",
            "steps_used": 0,
            "max_steps": 4,
            "usage": TokenUsage::default(),
            "messages": [ChatMessage::text(ChatRole::User, "go")],
            "read_only": false,
            "rev": rev,
        }))
        .unwrap()
    }

    /// The recorded turn of a harness whose model calls `undo` then
    /// `plain`.
    async fn turn(harness: AgentHarness, patched: bool) -> ModelTurn {
        harness.model_turn(request(patched)).await.unwrap()
    }

    fn harness() -> AgentHarness {
        let model =
            TryFnModel::new(|_| calls(&[("c0", "undo", json!({})), ("c1", "plain", json!({}))], 1));
        AgentHarness::new(model)
            .tool(undoable("undo", true))
            .tool(plain_residue())
    }

    /// Issue #3052, the failing test first. A `Residue` tool with
    /// `compensates()` reads `Residue`. Without it, the tool reads
    /// `Irreversible`, and the startup lint lists it.
    #[tokio::test]
    async fn a_residue_tool_with_compensates_reads_residue_and_without_it_irreversible_and_linted()
    {
        let turn = turn(harness(), true).await;
        assert_eq!(turn.classes.len(), 2);
        let undo = &turn.classes[0];
        assert_eq!(undo.scope, ToolEffect::Write);
        assert_eq!(undo.class, Reversibility::Residue, "{undo:?}");
        assert_eq!(undo.declared, None, "{undo:?}");
        assert_eq!(undo.basis, Basis::Declared);
        let plain = &turn.classes[1];
        assert_eq!(plain.class, Reversibility::Irreversible, "{plain:?}");
        assert_eq!(plain.declared, Some(Reversibility::Residue), "{plain:?}");

        assert_eq!(lint_tool(undoable("undo", true).as_ref()), Vec::new());
        assert_eq!(
            lint_tool(plain_residue().as_ref()),
            vec![ToolLint {
                tool: "plain".to_owned(),
                finding: Finding::Clamped {
                    declared: Reversibility::Residue,
                },
            }],
        );
    }

    /// A run without the phase 3 patch keeps the clamp, so its recorded
    /// bytes do not change. A window of zero keeps it too (issue #3033).
    #[tokio::test]
    async fn the_clamp_stays_without_the_patch_and_with_a_zero_window() {
        let unpatched = turn(harness(), false).await;
        let zero = turn(harness().undo_window(Duration::ZERO), true).await;
        for turn in [unpatched, zero] {
            for class in &turn.classes {
                assert_eq!(class.class, Reversibility::Irreversible, "{class:?}");
                assert_eq!(class.declared, Some(Reversibility::Residue), "{class:?}");
            }
        }
    }

    /// An `Enforce` harness with `tools`. Each `Internal` call runs, so
    /// only the pivot rule can park a call.
    fn enforce(model: &Arc<ScriptedModel>, tools: Vec<Arc<dyn Tool>>) -> AgentHarness {
        harness_in(model, tools, RevMode::Enforce)
    }

    /// [`enforce`] under a ceiling of `ceiling`.
    fn harness_in(
        model: &Arc<ScriptedModel>,
        tools: Vec<Arc<dyn Tool>>,
        ceiling: RevMode,
    ) -> AgentHarness {
        tools
            .into_iter()
            .fold(
                AgentHarness::new(Arc::clone(model) as Arc<dyn autumn_harvest_agent::AgentModel>)
                    .policy(Arc::new(
                        ToolRules::new().effect(ToolEffect::Internal, Rule::Allow),
                    )),
                AgentHarness::tool,
            )
            .reversibility_ceiling(ceiling)
            .expect("the ceiling is allowed")
    }

    fn internal(name: &'static str, token: bool) -> Arc<dyn Tool> {
        Arc::new(Undoable {
            name,
            scope: ToolEffect::Internal,
            token,
        })
    }

    /// `jot` once, `note` once, then an answer.
    fn script() -> Arc<ScriptedModel> {
        ScriptedModel::new(vec![
            calls(&[("j1", "jot", json!({}))], 1),
            calls(&[("n1", "note", json!({}))], 1),
            answer("done", 1),
        ])
    }

    fn task() -> AgentTask {
        let mut task = AgentTask::new("keep notes");
        task.reversibility = Some(RevMode::Enforce);
        task
    }

    /// Phase 1 record row 7, the no-token half (issue #3052). A `Residue`
    /// tool that compensates and returns no token is a violation (R19).
    /// Its call lands as P, so it commits the unit, demotes the tool and
    /// then breaches the unit. The next C step of the unit asks.
    #[tokio::test(flavor = "multi_thread")]
    async fn a_residue_tool_with_no_token_commits_demotes_and_then_breaches() {
        let (_dir, db) = fresh_db();
        let model = script();
        let tools = || vec![internal("jot", false), internal("note", true)];
        let mut rt = runtime(&db, enforce(&model, tools()));
        let exec = sqlite::start(&mut rt, &task()).unwrap();
        let RunState::WaitingSignal(signal) = rt.run_until_blocked(exec).await.unwrap() else {
            panic!("the breached unit parks the next C step");
        };
        assert!(signal.starts_with("tool_approval:"), "{signal}");
        assert!(signal.ends_with(":n1"), "the C step asks: {signal}");
        sqlite::decide(&mut rt, exec, &signal, &Approval::Approve).unwrap();
        let state = rt.run_until_blocked(exec).await.unwrap();
        let RunState::Completed(report) = state else {
            panic!("the run completes: {state:?}");
        };
        let report: Value = report;
        assert_eq!(report["reversibility"]["violations"], json!(1), "{report}");
        let replay = ScriptedModel::new(Vec::new());
        assert_replays(
            enforce(&replay, tools()),
            exec,
            rt.load_history(exec).unwrap(),
        )
        .await;
    }

    /// An `Internal` `FnTool` named `jot` that declares `Residue` and does
    /// not compensate.
    fn plain_jot() -> Arc<dyn Tool> {
        FnTool::new("jot", "Jot a line.", json!({"type": "object"}), |_| async {
            Ok(Value::Null)
        })
        .effect(ToolEffect::Internal)
        .reversibility(Reversibility::Residue)
        .shared()
    }

    /// Phase 1 record row 7, the no-token half for an `FnTool` (issue
    /// #3052). The tool declares `Residue` but cannot return a token, so
    /// the lift keeps the clamp and the call lands as P. Its declaration
    /// below `Irreversible` with no token is a violation (R19). So the call
    /// commits the unit, demotes the tool and then breaches the unit. The
    /// next C step asks.
    #[tokio::test(flavor = "multi_thread")]
    async fn a_residue_fn_tool_with_no_token_commits_demotes_and_then_breaches() {
        let (_dir, db) = fresh_db();
        let model = script();
        let tools = || vec![plain_jot(), internal("note", true)];
        let mut rt = runtime(&db, enforce(&model, tools()));
        let exec = sqlite::start(&mut rt, &task()).unwrap();
        let RunState::WaitingSignal(signal) = rt.run_until_blocked(exec).await.unwrap() else {
            panic!("the clamped call asks at its table cell");
        };
        assert!(signal.ends_with(":j1"), "{signal}");
        sqlite::decide(&mut rt, exec, &signal, &Approval::Approve).unwrap();
        let RunState::WaitingSignal(signal) = rt.run_until_blocked(exec).await.unwrap() else {
            panic!("the breached unit parks the next C step");
        };
        assert!(signal.starts_with("tool_approval:"), "{signal}");
        assert!(signal.ends_with(":n1"), "the C step asks: {signal}");
        sqlite::decide(&mut rt, exec, &signal, &Approval::Approve).unwrap();
        let state = rt.run_until_blocked(exec).await.unwrap();
        let RunState::Completed(report) = state else {
            panic!("the run completes: {state:?}");
        };
        let report: Value = report;
        assert_eq!(report["reversibility"]["violations"], json!(1), "{report}");
        let replay = ScriptedModel::new(Vec::new());
        assert_replays(
            enforce(&replay, tools()),
            exec,
            rt.load_history(exec).unwrap(),
        )
        .await;
    }

    /// A token keeps the C role, so the unit stays open, and the next C
    /// step runs with no ask.
    #[tokio::test(flavor = "multi_thread")]
    async fn a_residue_tool_with_a_token_keeps_the_unit_open() {
        let (_dir, db) = fresh_db();
        let model = script();
        let tools = || vec![internal("jot", true), internal("note", true)];
        let mut rt = runtime(&db, enforce(&model, tools()));
        let exec = sqlite::start(&mut rt, &task()).unwrap();
        let state = rt.run_until_blocked(exec).await.unwrap();
        let RunState::Completed(report) = state else {
            panic!("the open unit runs each C step: {state:?}");
        };
        let report: Value = report;
        assert!(
            report["reversibility"].get("violations").is_none(),
            "{report}"
        );
        let open: Vec<&str> = report["open_undos"]
            .as_array()
            .expect("the open undos")
            .iter()
            .filter_map(|undo| undo["call_id"].as_str())
            .collect();
        assert_eq!(open, ["j1", "n1"], "{report}");
        let replay = ScriptedModel::new(Vec::new());
        assert_replays(
            enforce(&replay, tools()),
            exec,
            rt.load_history(exec).unwrap(),
        )
        .await;
    }

    /// Issue #3052. Phase 3 acts only under `Enforce`, so a `Shadow` call
    /// takes the plain path and holds no token. The run then reads its
    /// classes under the clamp, as under phase 2. A lifted bound with no
    /// token would count a violation and demote the tool. A durable agent
    /// keeps a demotion, so it would gate the tool in a later `Enforce` op.
    #[tokio::test(flavor = "multi_thread")]
    async fn under_shadow_a_compensating_tool_reads_the_clamp_and_counts_no_violation() {
        let (_dir, db) = fresh_db();
        let model = script();
        let tools = || vec![internal("jot", true), internal("note", true)];
        let mut rt = runtime(&db, harness_in(&model, tools(), RevMode::Shadow));
        let mut task = task();
        task.reversibility = Some(RevMode::Shadow);
        let exec = sqlite::start(&mut rt, &task).unwrap();
        let state = rt.run_until_blocked(exec).await.unwrap();
        let RunState::Completed(report) = state else {
            panic!("a `Shadow` run parks no call: {state:?}");
        };
        let report: Value = report;
        let counters = &report["reversibility"];
        assert!(counters.get("violations").is_none(), "{report}");
        assert_eq!(report.get("open_undos"), None, "{report}");
        let events = rt.load_history(exec).unwrap();
        let turns = crate::capture::outputs(&events, "agent_model_turn");
        for turn in &turns {
            for class in turn["classes"].as_array().into_iter().flatten() {
                assert_eq!(class["class"], json!("irreversible"), "{turn}");
            }
            assert!(turn.get("captures").is_none(), "{turn}");
            assert!(turn.get("compensates").is_none(), "{turn}");
        }
        let replay = ScriptedModel::new(Vec::new());
        let worker = harness_in(&replay, tools(), RevMode::Shadow);
        assert_replays(worker, exec, events).await;
    }
}

/// The entry digest of an imported MCP call (issue #3061, phase 4 record
/// sections 5.1 and 6).
///
/// The model-turn activity records the digest of the manifest entry with
/// the class of the call. The workflow copies it into the request, so a
/// replay never reads the live manifest. Only `agent_tool_effect` reads it.
#[cfg(feature = "sqlite")]
mod mcp_entry {
    use std::sync::{Arc, Mutex, PoisonError};
    use std::time::Duration;

    use autumn_harvest::remote_task::RemoteFuture;
    use autumn_harvest_agent::mcp_import::canonical::definition_digest;
    use std::collections::BTreeMap;

    use autumn_harvest_agent::mcp_import::{
        Bounds, ClassifyConfig, EntryConfig, ImportTransport, InverseConfig, Manifest,
        ManifestConfig, McpImportClient, McpTool, TransportFault,
    };
    use autumn_harvest_agent::reversibility::Reversibility;
    use autumn_harvest_agent::{AgentHarness, AgentTask, RevMode, Rule, ToolEffect, ToolRules};
    use serde_json::{Value, json};
    use tokio_util::sync::CancellationToken;

    use crate::capture::{assert_replays, fresh_db, outputs, run, scheduled, scheduled_count};
    use crate::common::{ScriptedModel, answer, calls};

    /// The name of the model-turn activity in a history.
    const TURN: &str = "agent_model_turn";

    /// The name of the tool-call activity in a history.
    const TOOL_CALL: &str = "agent_tool_call";

    /// The name of the guarded-write activity in a history.
    const EFFECT: &str = "agent_tool_effect";

    /// The definition of `add_member` that the server lists.
    fn definition() -> Value {
        json!({
            "name": "add_member",
            "description": "Add a user to a team.",
            "inputSchema": {
                "type": "object",
                "properties": {"team": {"type": "string"}, "user": {"type": "string"}},
            },
        })
    }

    /// An in-process MCP server that lists `add_member` and answers each
    /// call. It records the arguments of each call.
    #[derive(Debug, Default)]
    struct Server {
        calls: Mutex<Vec<Value>>,
    }

    impl Server {
        fn calls(&self) -> usize {
            self.calls
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .len()
        }
    }

    impl ImportTransport for Server {
        fn tools_list<'a>(
            &'a self,
            _server: &'a str,
            _params: Value,
        ) -> RemoteFuture<'a, Result<Value, TransportFault>> {
            Box::pin(std::future::ready(Ok(json!({"tools": [definition()]}))))
        }

        fn tools_call<'a>(
            &'a self,
            _server: &'a str,
            params: Value,
        ) -> RemoteFuture<'a, Result<Value, TransportFault>> {
            self.calls
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .push(params["arguments"].clone());
            Box::pin(std::future::ready(Ok(json!({
                "content": [{"type": "text", "text": "added"}],
            }))))
        }
    }

    /// The manifest of `add_member` on `teams` at `(Write, Irreversible)`,
    /// pinned to [`definition`]. `trusting` sets `trusts_refusal`, which
    /// changes the entry digest and not the class.
    fn manifest(trusting: bool) -> Manifest {
        let mut entry = EntryConfig::new(
            "teams",
            "add_member",
            definition_digest(&definition()),
            ToolEffect::Write,
            Reversibility::Irreversible,
        );
        entry.trusts_refusal = trusting;
        Manifest::load(&ManifestConfig::new(vec![entry])).expect("the entry loads")
    }

    /// The entry digest of `add_member` in `manifest`.
    fn digest(manifest: &Manifest) -> String {
        manifest
            .entry("teams", "add_member")
            .expect("the entry")
            .entry_digest()
            .to_owned()
    }

    /// The adapter of `add_member` on `server`, under `manifest`.
    async fn adapter(server: &Arc<Server>, manifest: &Manifest) -> McpTool {
        let transport: Arc<dyn ImportTransport> = Arc::clone(server) as Arc<dyn ImportTransport>;
        let client = Arc::new(McpImportClient::shared("teams", transport));
        let bounds = Bounds::new(
            Some(tokio::time::Instant::now() + Duration::from_secs(30)),
            CancellationToken::new(),
        );
        let listing = client.list_tools(&bounds).await.expect("a listing");
        let tool = McpTool::new(client, &listing, "add_member", manifest).expect("listed");
        assert!(tool.entry().is_some(), "the pins match");
        tool
    }

    /// An `Enforce` harness whose model is `model` and whose one tool is
    /// `tool`.
    fn harness(model: Arc<ScriptedModel>, tool: McpTool) -> AgentHarness {
        AgentHarness::new(model)
            .tool(tool.shared())
            .policy(Arc::new(
                ToolRules::new().effect(ToolEffect::Write, Rule::Allow),
            ))
            .reversibility_ceiling(RevMode::Enforce)
            .expect("the ceiling is allowed")
    }

    /// One call of `add_member`, then an answer.
    fn model() -> Arc<ScriptedModel> {
        ScriptedModel::new(vec![
            calls(
                &[("m1", "add_member", json!({"team": "ops", "user": "ann"}))],
                1,
            ),
            answer("done", 1),
        ])
    }

    fn task() -> AgentTask {
        let mut task = AgentTask::new("add ann to ops");
        task.reversibility = Some(RevMode::Enforce);
        task
    }

    /// The input of each scheduled activity named `name`.
    fn inputs(events: &[autumn_harvest::event::WorkflowEvent], name: &str) -> Vec<Value> {
        let mut out = Vec::new();
        for event in events {
            if let autumn_harvest::event::WorkflowEvent::ActivityScheduled {
                name: scheduled,
                input,
                ..
            } = event
                && scheduled == name
            {
                out.push(input.clone());
            }
        }
        out
    }

    /// Issue #3061, the failing test first. The turn records the entry
    /// digest of the imported call with its class. The workflow copies it
    /// into the request, and the call goes to `agent_tool_effect`. The
    /// operator then changes the entry, so a new decision records another
    /// digest. The history still replays strictly on a worker with the new
    /// manifest. The workflow reads the digest from the recorded turn, never
    /// from the live manifest.
    #[tokio::test(flavor = "multi_thread")]
    async fn a_manifest_change_after_the_decision_replays_unchanged() {
        let server = Arc::new(Server::default());
        let first = manifest(false);
        let changed = manifest(true);
        let (old, new) = (digest(&first), digest(&changed));
        assert_ne!(old, new, "the change moves the digest");

        let (_dir, db) = fresh_db();
        let tool = adapter(&server, &first).await;
        let (exec, results, events) = run(&db, harness(model(), tool), &task()).await;
        assert_eq!(results.len(), 1, "{results:?}");
        assert_eq!(server.calls(), 1, "the call ran once");
        let turns = outputs(&events, TURN);
        assert_eq!(turns[0]["entry_digests"], json!({"0": old}), "{}", turns[0]);
        assert!(turns[1].get("entry_digests").is_none(), "{}", turns[1]);
        assert_eq!(
            scheduled_count(&events, TOOL_CALL),
            0,
            "{:?}",
            scheduled(&events)
        );
        let effects = inputs(&events, EFFECT);
        assert_eq!(effects.len(), 1, "{:?}", scheduled(&events));
        assert_eq!(effects[0]["entry_digest"], json!(old), "{}", effects[0]);

        let replay = adapter(&server, &changed).await;
        assert_replays(
            harness(ScriptedModel::new(Vec::new()), replay),
            exec,
            events,
        )
        .await;
        assert_eq!(server.calls(), 1, "a replay calls nothing");

        let (_dir, db) = fresh_db();
        let tool = adapter(&server, &changed).await;
        let (_, _, events) = run(&db, harness(model(), tool), &task()).await;
        let effects = inputs(&events, EFFECT);
        assert_eq!(effects.len(), 1, "{:?}", scheduled(&events));
        assert_eq!(effects[0]["entry_digest"], json!(new), "{}", effects[0]);
    }

    /// The definitions that [`ProofServer`] lists: the forward, its inverse
    /// and the classify read.
    fn proof_definitions() -> Vec<Value> {
        let inverse = json!({
            "name": "remove_member",
            "description": "Remove a user from a team.",
            "inputSchema": {
                "type": "object",
                "properties": {"team": {"type": "string"}, "user": {"type": "string"}},
                "required": ["team", "user"],
            },
        });
        let read = json!({
            "name": "get_member",
            "description": "Tell whether a user is a member of a team.",
            "inputSchema": {
                "type": "object",
                "properties": {"team": {"type": "string"}, "user": {"type": "string"}},
                "required": ["team", "user"],
            },
        });
        vec![definition(), inverse, read]
    }

    /// An in-process MCP server with a forward, its inverse and a classify
    /// read. The read answers that the user is not a member yet. It records
    /// the name and the arguments of each call.
    #[derive(Debug, Default)]
    struct ProofServer {
        calls: Mutex<Vec<(String, Value)>>,
    }

    impl ProofServer {
        fn calls_of(&self, name: &str) -> Vec<Value> {
            let calls = self
                .calls
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .clone();
            let mut out = Vec::new();
            for (called, arguments) in &calls {
                if called == name {
                    out.push(arguments.clone());
                }
            }
            out
        }
    }

    impl ImportTransport for ProofServer {
        fn tools_list<'a>(
            &'a self,
            _server: &'a str,
            _params: Value,
        ) -> RemoteFuture<'a, Result<Value, TransportFault>> {
            Box::pin(std::future::ready(Ok(
                json!({"tools": proof_definitions()}),
            )))
        }

        fn tools_call<'a>(
            &'a self,
            _server: &'a str,
            params: Value,
        ) -> RemoteFuture<'a, Result<Value, TransportFault>> {
            let name = params["name"].as_str().unwrap_or_default().to_owned();
            self.calls
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .push((name.clone(), params["arguments"].clone()));
            let structured = if name == "get_member" {
                json!({"member": false})
            } else {
                json!({"ok": true})
            };
            Box::pin(std::future::ready(Ok(json!({
                "content": [{"type": "text", "text": "ok"}],
                "structuredContent": structured,
            }))))
        }
    }

    /// The manifest of `add_member` at `(Write, Residue)` with the inverse
    /// `remove_member` of `$.args` targets, proved by the classify read
    /// `get_member` (issue #3063).
    fn proved_manifest() -> Manifest {
        let definitions = proof_definitions();
        let mut entry = EntryConfig::new(
            "teams",
            "add_member",
            definition_digest(&definitions[0]),
            ToolEffect::Write,
            Reversibility::Residue,
        );
        let targets = BTreeMap::from([
            ("team".to_owned(), json!("$.args.team")),
            ("user".to_owned(), json!("$.args.user")),
        ]);
        entry.inverse = Some(InverseConfig::new(
            "remove_member",
            definition_digest(&definitions[1]),
            ToolEffect::Write,
            targets.clone(),
        ));
        entry.classify = Some(ClassifyConfig::new(
            "get_member",
            definition_digest(&definitions[2]),
            targets,
            "member",
        ));
        Manifest::load(&ManifestConfig::new(vec![entry])).expect("the entry loads")
    }

    /// Issue #3063 end to end. In an `Enforce` run where phase 3 acts, the
    /// turn lists the proved imported call as compensable and records its
    /// class as `Residue`. The effect route runs the classify read before
    /// the forward and records a token whose inverse names the entry digest.
    /// The undo of the recorded call runs the bound inverse once. The
    /// history replays strictly, and the replay calls nothing.
    #[tokio::test(flavor = "multi_thread")]
    async fn a_proved_imported_call_records_a_token_and_compensates() {
        use autumn_harvest_agent::ToolCallRequest;
        use autumn_harvest_agent::reversibility::{CompensationStatus, UndoToken};

        let server = Arc::new(ProofServer::default());
        let manifest = proved_manifest();
        let digest = digest(&manifest);
        let transport: Arc<dyn ImportTransport> = Arc::clone(&server) as Arc<dyn ImportTransport>;
        let client = Arc::new(McpImportClient::shared("teams", transport));
        let bounds = Bounds::new(
            Some(tokio::time::Instant::now() + Duration::from_secs(30)),
            CancellationToken::new(),
        );
        let listing = client.list_tools(&bounds).await.expect("a listing");
        let tool = McpTool::new(client, &listing, "add_member", &manifest).expect("listed");
        assert!(tool.entry().is_some(), "the pins match");

        let (_dir, db) = fresh_db();
        let (exec, results, events) = run(&db, harness(model(), tool.clone()), &task()).await;
        assert_eq!(results.len(), 1, "{results:?}");
        let turns = outputs(&events, TURN);
        assert_eq!(
            turns[0]["entry_digests"],
            json!({"0": digest}),
            "{}",
            turns[0]
        );
        assert_eq!(
            turns[0]["classes"][0]["class"],
            json!("residue"),
            "{}",
            turns[0]
        );
        assert_eq!(
            server.calls_of("get_member").len(),
            1,
            "the read runs first"
        );
        assert_eq!(server.calls_of("add_member").len(), 1);

        let requests = inputs(&events, EFFECT);
        assert_eq!(requests.len(), 1, "{:?}", scheduled(&events));
        let request: ToolCallRequest =
            serde_json::from_value(requests[0].clone()).expect("a request");
        let effects = outputs(&events, EFFECT);
        let token: UndoToken =
            serde_json::from_value(effects[0]["undo"].clone()).expect("a recorded token");
        let inverse = serde_json::to_value(token.inverse()).expect("it encodes");
        assert_eq!(
            inverse,
            json!({
                "kind": "mcp",
                "entry_digest": digest,
                "tool": "remove_member",
                "args": {"team": "ops", "user": "ann"},
            })
        );

        let replay = AgentHarness::new(ScriptedModel::new(Vec::new()))
            .tool(tool.clone().shared())
            .policy(Arc::new(
                ToolRules::new().effect(ToolEffect::Write, Rule::Allow),
            ))
            .reversibility_ceiling(RevMode::Enforce)
            .expect("the ceiling is allowed");
        assert_replays(replay, exec, events).await;
        assert_eq!(
            server.calls_of("add_member").len(),
            1,
            "a replay calls nothing"
        );

        let undo = harness(ScriptedModel::new(Vec::new()), tool)
            .compensate_call_with_starts(
                &request,
                &token,
                CancellationToken::new(),
                Some(tokio::time::Instant::now() + Duration::from_secs(30)),
                0,
            )
            .await
            .expect("a status");
        assert_eq!(undo.status, CompensationStatus::Restored);
        assert_eq!(
            server.calls_of("remove_member"),
            vec![json!({"team": "ops", "user": "ann"})]
        );
    }

    /// A run with no opt-in, and a `Shadow` run, record no entry digest. An
    /// imported call there takes the plain route, as before phase 4.
    #[tokio::test(flavor = "multi_thread")]
    async fn a_run_that_does_not_act_records_no_entry_digest() {
        let server = Arc::new(Server::default());
        let manifest = manifest(false);
        for mode in [None, Some(RevMode::Shadow)] {
            let (_dir, db) = fresh_db();
            let tool = adapter(&server, &manifest).await;
            let mut task = task();
            task.reversibility = mode;
            let (exec, _, events) = run(&db, harness(model(), tool), &task).await;
            for turn in outputs(&events, TURN) {
                assert!(turn.get("entry_digests").is_none(), "{mode:?}: {turn}");
            }
            assert_eq!(scheduled_count(&events, EFFECT), 0, "{mode:?}");
            for input in inputs(&events, TOOL_CALL) {
                assert!(input.get("entry_digest").is_none(), "{mode:?}: {input}");
            }
            let replay = adapter(&server, &manifest).await;
            assert_replays(
                harness(ScriptedModel::new(Vec::new()), replay),
                exec,
                events,
            )
            .await;
        }
    }
}
