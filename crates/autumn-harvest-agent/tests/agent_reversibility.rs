//! The reversibility declarations of the native built-in tools (issue
//! #2990).
//!
//! Section 5.4 of `docs/design/DESIGN-2972-0-types.md` gives one row per
//! built-in case. The table test checks each row: the scope, the declared
//! class, the `Basis`, the two declared flags, the recorded retriable flag
//! and the role. The other cases check the seal. An app tool that copies a
//! built-in name, or that wraps a built-in, gains no built-in trust.

#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

use std::sync::Arc;

use autumn_harvest::payload_codec::PayloadCodecs;
use autumn_harvest_agent::memory::{MEMORY_TOOL, MemoryTool};
use autumn_harvest_agent::model::BoxFuture;
use autumn_harvest_agent::reversibility::kernel::{self, Gate};
use autumn_harvest_agent::reversibility::{
    Basis, Builtin, CallClass, Confined, HARNESS_VERIFIED, LOCAL_BY_NAME, Reversibility, Role,
    TRUSTED_RETRIABLE, declared_class, local_by_name,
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
    /// The ground of the class.
    basis: Basis,
    /// The flags of the row.
    flags: Flags,
    /// Whether the call class records a `Confined` value.
    confined: bool,
    /// The role of the recorded class.
    role: Role,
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
            [true, true, false],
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
            let row = Row {
                name,
                scope,
                class,
                clamped,
                basis,
                flags: Flags::of(flags),
                confined: false,
                role,
            };
            (named(&tools, name), row)
        })
        .collect()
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
    let expected = CallClass {
        scope: row.scope,
        class: row.class,
        basis: row.basis.clone(),
        retriable: row.flags.recorded,
        confined: row.confined,
        declared: None,
    };
    assert_eq!(class, expected, "{name} call class");
    let verified = kernel::verified(&class.basis);
    assert_eq!(
        kernel::clamp(class.class, verified),
        row.clamped,
        "{name} clamped class",
    );
    assert_eq!(kernel::role_of(Some(&class)), row.role, "{name} role");
}

#[test]
fn native_builtin_declarations() {
    let rows = native_rows();
    assert_eq!(rows.len(), 8);
    for (tool, row) in &rows {
        check(tool.as_ref(), row);
    }

    // The fixed lists of record section 5.4.
    assert_eq!(HARNESS_VERIFIED, [LOAD_SKILL_TOOL, BOARD_TOOL]);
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
            basis,
            flags: Flags::of([flag, flag, false]),
            confined,
            role,
        };
        vec![
            (
                tool(IsolationLevel::MicroVm, NetworkPolicy::Deny),
                row(
                    ToolEffect::Internal,
                    Reversibility::Clean,
                    Basis::HarnessVerified,
                    true,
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
